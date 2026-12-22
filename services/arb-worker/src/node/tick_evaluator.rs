//! 脏币对分片增量撮合评估、原子事前风控预扣（`InflightLegsGuard` + `PortfolioInflightReservationGuard`）、64 槽有界背压丢弃、全策略 L2 VWAP 穿透复核与损益归因引擎。

use super::*;
use arb_oms::positions::PositionEntryContext;
use arb_oms::risk::{InflightLegsGuard, LeaseRiskValidationContext};
use arb_state::portfolio::PortfolioInflightReservationGuard;
use arb_strategy::{MarketSpecProvider, StrategyMarketSpec};

const SHADOW_CORE_SCAN_INTERVAL_MS: i64 = 1_000;
const SHADOW_OUTBOX_THROTTLE_MS: i64 = 2_000;

/// 零分配交易对规格只读适配器：将工作节点本地 `InstrumentCatalog` 桥接至 `arb-strategy` 的 `MarketSpecProvider` SSOT。
struct CatalogMarketSpecAdapter<'a>(&'a InstrumentCatalog);

impl MarketSpecProvider for CatalogMarketSpecAdapter<'_> {
    fn market_spec(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<StrategyMarketSpec> {
        let sp = self
            .0
            .get_or_micro_fallback(exchange, symbol, instrument)?;
        Some(StrategyMarketSpec::new(
            sp.price_tick,
            sp.qty_step,
            sp.min_qty,
            sp.min_notional_usd,
            sp.contract_multiplier,
        ))
    }
}

/// 已匹配实盘/金丝雀策略租约的执行配额上下文。
#[derive(Debug, Clone)]
pub(super) struct MatchedLeaseExecContext {
    pub instance_id: String,
    pub allocated_capital_usd: Decimal,
    pub confirmed_instance_exposure_usd: Decimal,
    pub target_leverage: Decimal,
}

/// 单笔已原子完成事前风控预扣、移交 64 槽有界常驻执行 Actor 池的执行计划（RAII 守卫贯穿排队与双腿执行全周期！）。
pub(crate) struct PreparedExecutionPlan {
    opp: ArbitrageOpportunity,
    matched_lease: Option<MatchedLeaseExecContext>,
    is_lifecycle_pos: bool,
    _dispatcher_guard: ExecutionReservationGuard,
    _risk_inflight_guard: Option<InflightLegsGuard>,
    _portfolio_inflight_guard: PortfolioInflightReservationGuard,
    done_tx: Option<oneshot::Sender<()>>,
}

impl WorkerExecutionNode {
    /// 评估单个分片脏币对批次并等待所有已入队执行任务收敛完成（供确定性集成单测与同步调用方使用）。
    pub async fn evaluate_dirty_batch(&self, dirty_symbols: &[String]) {
        let _ = self.ensure_resident_actor_pool();
        let waiters = self.prepare_and_dispatch_plans(dirty_symbols, true);
        for rx in waiters {
            let _ = rx.await;
        }
    }

    /// 实盘热分片零 `tokio::spawn` 派发路径：通过 `ArcSwap` 无锁读取活跃租约，原子预扣风控额度后非阻塞推入 64 槽常驻执行队列；满队列立即背压丢弃！
    pub fn dispatch_dirty_batch_to_resident_pool(&self, dirty_symbols: &[String]) {
        let _ = self.prepare_and_dispatch_plans(dirty_symbols, false);
    }

    /// 兼容需要返回 `JoinHandle` 的异步调用方（底层仍严格通过 64 槽有界常驻 Actor 池执行，零无界溢出任务派生）。
    pub fn dispatch_dirty_batch_async(&self, dirty_symbols: &[String]) -> Vec<JoinHandle<()>> {
        let _ = self.ensure_resident_actor_pool();
        let waiters = self.prepare_and_dispatch_plans(dirty_symbols, true);
        waiters
            .into_iter()
            .map(|rx| {
                tokio::spawn(async move {
                    let _ = rx.await;
                })
            })
            .collect()
    }

    fn prepare_and_dispatch_plans(
        &self,
        dirty_symbols: &[String],
        track_completion: bool,
    ) -> Vec<oneshot::Receiver<()>> {
        if dirty_symbols.is_empty() {
            return Vec::new();
        }
        let eval_started = Instant::now();
        let now_ms = Utc::now().timestamp_millis();
        let active_leases_arc = self.leased_instances.load_full();
        let opps = self.collect_candidate_opportunities(
            dirty_symbols,
            active_leases_arc.as_deref(),
            now_ms,
        );
        self.cluster
            .latency_histograms
            .record_duration(LatencyStage::StrategyEval, eval_started.elapsed());
        if opps.is_empty() {
            return Vec::new();
        }

        self.enqueue_detected_opportunities(&opps, active_leases_arc.as_deref(), now_ms);
        let entries_paused = self.is_new_entries_paused();
        if entries_paused && !self.are_escape_exits_allowed() {
            return Vec::new();
        }

        let Some(resident_tx) = self.ensure_resident_actor_pool() else {
            return Vec::new();
        };
        let mut completion_waiters = Vec::with_capacity(MAX_LIVE_EXECUTIONS_PER_BATCH);
        let mut dispatched = 0usize;
        for mut opp in opps {
            if dispatched >= MAX_LIVE_EXECUTIONS_PER_BATCH {
                break;
            }
            if entries_paused && !opp.is_reduce_only_exit() {
                continue;
            }
            let Ok(matched_lease) =
                self.resolve_live_lease_and_scale(&mut opp, active_leases_arc.as_deref())
            else {
                continue;
            };
            if self
                .prepare_and_admit_live_entry(&mut opp, active_leases_arc.as_deref(), now_ms)
                .is_err()
            {
                continue;
            }
            let risk_started = Instant::now();
            let live_tag = matched_lease
                .as_ref()
                .map(|m| m.instance_id.as_str())
                .unwrap_or("unleased");
            if !opp.is_reduce_only_exit()
                && self.is_in_directional_stop_loss_cooldown(live_tag, &opp, now_ms)
            {
                continue;
            }
            let is_lifecycle_pos = Self::is_lifecycle_opportunity(&opp);
            let Some((risk_guard, pf_guard)) = self.validate_and_reserve_fast_memory_gates(
                &opp,
                live_tag,
                matched_lease.as_ref(),
                is_lifecycle_pos,
                now_ms,
            ) else {
                self.cluster
                    .latency_histograms
                    .record_duration(LatencyStage::RiskGate, risk_started.elapsed());
                continue;
            };
            self.cluster
                .latency_histograms
                .record_duration(LatencyStage::RiskGate, risk_started.elapsed());

            let Some(dispatcher_guard) = self.exec_dispatcher.try_reserve(&opp) else {
                continue;
            };
            let (done_tx, done_rx) = if track_completion {
                let (tx, rx) = oneshot::channel();
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };
            let dedup_route_key = opp.route_key.clone();
            let dedup_score_bps = opp.effective_ranking_bps();
            let dedup_is_exit = opp.is_reduce_only_exit();
            let plan = PreparedExecutionPlan {
                opp,
                matched_lease,
                is_lifecycle_pos,
                _dispatcher_guard: dispatcher_guard,
                _risk_inflight_guard: risk_guard,
                _portfolio_inflight_guard: pf_guard,
                done_tx,
            };
            match resident_tx.try_send(plan) {
                Ok(()) => {
                    // 仅在原子事前风控预扣、互斥锁与 64 槽队列全部接纳后提交去重表，防止风控拒单反向污染去重窗口（P0 #9）
                    if !dedup_is_exit {
                        self.commit_signal_dedup_key(&dedup_route_key, dedup_score_bps, now_ms);
                    }
                    dispatched += 1;
                    if let Some(rx) = done_rx {
                        completion_waiters.push(rx);
                    }
                }
                Err(mpsc::error::TrySendError::Full(shed_plan))
                | Err(mpsc::error::TrySendError::Closed(shed_plan)) => {
                    // 64 槽有界背压铁律：绝不在热分片回退执行无界 `tokio::spawn`！立即丢弃并由 RAII 自动归还全部预扣敞口与互斥锁。
                    self.queue_shed_total.fetch_add(1, Ordering::Relaxed);
                    let shed_tag = shed_plan
                        .matched_lease
                        .as_ref()
                        .map(|m| m.instance_id.as_str())
                        .unwrap_or("unleased");
                    self.record_instance_gate_notice(
                        shed_tag,
                        "exec_queue_backpressure_shed",
                        format!(
                            "{} 64 槽执行队列已满，背压安全丢弃防止无界任务风暴",
                            shed_plan.opp.route_key
                        ),
                        now_ms,
                    );
                    drop(shed_plan);
                }
            }
        }
        completion_waiters
    }

    /// 在常驻执行 Actor 中完成步长对齐、发单前零跳边际存活复测、`redb` 崩溃恢复 WAL 落盘与双腿并发协调。
    pub(super) async fn execute_prepared_plan(&self, plan: PreparedExecutionPlan) {
        let PreparedExecutionPlan {
            mut opp,
            matched_lease,
            is_lifecycle_pos,
            _dispatcher_guard,
            _risk_inflight_guard,
            _portfolio_inflight_guard,
            done_tx,
        } = plan;
        let _notify_guard = scopeguard_oneshot(done_tx);
        let matched_live_id = matched_lease.as_ref().map(|m| m.instance_id.clone());
        let target_leverage = matched_lease
            .as_ref()
            .map(|m| m.target_leverage)
            .unwrap_or(Decimal::ONE);
        let live_tag = matched_live_id.as_deref().unwrap_or("unleased");
        let is_live = self.config_mgr.get_arc().execution_mode == ExecutionMode::Live;

        if is_live && !self.live_executor.align_live_opportunity_lots(&mut opp).await {
            let now_ms = Utc::now().timestamp_millis();
            self.record_instance_gate_notice(
                live_tag,
                "lot_align_failed",
                format!("{} 双边最小步长或最小名义金额对齐未通过", opp.route_key),
                now_ms,
            );
            warn!(instance = live_tag, route = %opp.route_key, "实盘信号被拦截：双边最小步长或名义金额对齐失败");
            return;
        }

        let dispatch_ms = Utc::now().timestamp_millis();
        if self.is_new_entries_paused() && (!opp.is_reduce_only_exit() || !self.are_escape_exits_allowed()) {
            return;
        }
        if is_live && !opp.is_reduce_only_exit() && !self.permits_order_entry(live_tag, &opp, dispatch_ms) {
            self.record_instance_gate_notice(
                live_tag,
                "lease_or_leverage_unverified",
                format!(
                    "{} 租约围栏未激活、永续合约未授权或独占校验未通过",
                    opp.route_key
                ),
                dispatch_ms,
            );
            warn!(instance = live_tag, route = %opp.route_key, "实盘信号被拦截：租约围栏失效或合约独占/杠杆未核验");
            return;
        }

        if is_live
            && dispatch_ms.saturating_sub(opp.detected_at_ms) >= PREFLIGHT_SURVIVAL_RECHECK_MS
            && !self.verify_preflight_edge_survival(&opp, live_tag, dispatch_ms)
        {
            return;
        }

        info!(
            instance = live_tag,
            route = %opp.route_key,
            factor_score_bps = %opp.effective_ranking_bps(),
            notional_usd = %opp.notional_usd,
            "实盘信号通过全部原子预扣门禁，常驻执行 Actor 开始下发订单"
        );
        let scoped_accounts = self.resolve_scoped_accounts_for_opp(live_tag, &opp);
        let scoped_btree: BTreeMap<ExchangeId, String> = scoped_accounts
            .iter()
            .map(|(&ex, acct)| (ex, acct.clone()))
            .collect();
        assign_deterministic_client_order_ids(&mut opp);
        let venue_ack_started = Instant::now();
        let exec_fut = self
            .coordinator
            .execute_opportunity_pre_reserved(&opp, matched_live_id.clone());
        let report = if scoped_accounts.is_empty() {
            exec_fut.await
        } else {
            self.credential_vault
                .with_scoped_accounts(scoped_accounts, exec_fut)
                .await
        };
        let venue_ack_dur = venue_ack_started.elapsed();
        self.cluster
            .latency_histograms
            .record_duration(LatencyStage::VenueOrderAck, venue_ack_dur);
        let tick_to_trade_ms = Utc::now()
            .timestamp_millis()
            .saturating_sub(opp.detected_at_ms)
            .max(0) as u64;
        self.cluster.latency_histograms.record_us(
            LatencyStage::TickToTradeTotal,
            (tick_to_trade_ms * 1_000).max(venue_ack_dur.as_micros() as u64),
        );
        self.record_executed_opportunity_outcome(
            &opp,
            report,
            matched_live_id.as_deref(),
            is_lifecycle_pos,
            PositionEntryContext {
                target_leverage,
                scoped_accounts: scoped_btree,
            },
        );
    }

    /// 评估单笔来自冷平面 K 线实盘调度器的闭环开仓机会（完整走租约缩放、封条准入、`RiskEngine` 预扣与 64 槽常驻 Actor）。
    pub async fn dispatch_kline_live_entry_opportunity(&self, mut opp: ArbitrageOpportunity) {
        let _ = self.ensure_resident_actor_pool();
        let Some(resident_tx) = self.ensure_resident_actor_pool() else {
            return;
        };
        let now_ms = Utc::now().timestamp_millis();
        let active_leases_arc = self.leased_instances.load_full();
        let Ok(matched_lease) =
            self.resolve_live_lease_and_scale(&mut opp, active_leases_arc.as_deref())
        else {
            return;
        };
        if self
            .prepare_and_admit_live_entry(&mut opp, active_leases_arc.as_deref(), now_ms)
            .is_err()
        {
            return;
        }
        let live_tag = matched_lease
            .as_ref()
            .map(|m| m.instance_id.as_str())
            .unwrap_or("unleased");
        let is_lifecycle_pos = Self::is_lifecycle_opportunity(&opp);
        let Some((risk_guard, pf_guard)) = self.validate_and_reserve_fast_memory_gates(
            &opp,
            live_tag,
            matched_lease.as_ref(),
            is_lifecycle_pos,
            now_ms,
        ) else {
            return;
        };
        let Some(dispatcher_guard) = self.exec_dispatcher.try_reserve(&opp) else {
            return;
        };
        let (done_tx, done_rx) = oneshot::channel();
        let plan = PreparedExecutionPlan {
            opp,
            matched_lease,
            is_lifecycle_pos,
            _dispatcher_guard: dispatcher_guard,
            _risk_inflight_guard: risk_guard,
            _portfolio_inflight_guard: pf_guard,
            done_tx: Some(done_tx),
        };
        if resident_tx.try_send(plan).is_ok() {
            let _ = done_rx.await;
        }
    }

    /// 校验 K 线闭环实盘租约的服务端 HMAC 封条、代码指纹、参数指纹、单腿标的匹配、名义金额与阶段门禁。
    pub(crate) fn verify_kline_live_lease_admission(
        &self,
        opp: &ArbitrageOpportunity,
        lease: &StrategyAssignmentLease,
        data_health: &arb_types::DataHealth,
        now_ms: i64,
    ) -> Result<arb_types::KlineLiveAdmissionSeal, arb_types::DenyReason> {
        use arb_types::{DenyReason, OpportunityIntentKind};
        if opp.intent_kind != OpportunityIntentKind::Entry {
            return Err(DenyReason::NotAnEntryIntent);
        }
        if !lease.enabled || lease.pause_new_orders {
            return Err(DenyReason::PausedNewOrders);
        }
        if !matches!(lease.stage_key.as_str(), "canary_live" | "production_live") {
            return Err(DenyReason::StageNotPermitted);
        }
        if !data_health.all_books_fresh
            || !data_health.fx_rates_valid
            || data_health.max_observed_book_age_ms > data_health.max_allowed_book_age_ms
        {
            return Err(DenyReason::StaleData);
        }
        let seal = lease
            .kline_live_seal
            .as_ref()
            .ok_or(DenyReason::NoCalibration)?;
        let sig_ok = seal.server_seal_hmac.starts_with("hmac-sha256:")
            && seal.server_seal_hmac.len() == 76
            && seal.server_seal_hmac[12..].bytes().all(|b| b.is_ascii_hexdigit());
        if !sig_ok {
            return Err(DenyReason::NoCalibration);
        }
        if seal.valid_until_ms <= now_ms {
            return Err(DenyReason::StaleModel);
        }
        if seal.kline_code_sha256 != arb_strategy::screening_lab::kline_screening_code_fingerprint()
        {
            return Err(DenyReason::ModelMismatch);
        }
        let cand: arb_strategy::screening_lab::KlineStrategyCandidate =
            serde_json::from_str(&seal.candidate_json).map_err(|_| DenyReason::ModelMismatch)?;
        if cand.compute_params_sha256() != seal.kline_params_sha256 {
            return Err(DenyReason::ModelMismatch);
        }
        if opp.legs.len() != 1
            || opp.legs[0].exchange != seal.venue
            || !opp.legs[0].symbol.eq_ignore_ascii_case(&seal.symbol)
            || opp.legs[0].instrument != InstrumentType::Perp
        {
            return Err(DenyReason::TargetMismatch);
        }
        if lease.stage_key == "canary_live" {
            if seal.gates_passed < 5 || opp.notional_usd <= Decimal::ZERO || opp.notional_usd > dec!(250) {
                return Err(DenyReason::NotionalOutOfCalibration);
            }
        } else if !seal.passed_all_six {
            return Err(DenyReason::StageNotPermitted);
        }
        if opp.notional_usd <= Decimal::ZERO || opp.notional_usd > seal.max_notional_usd {
            return Err(DenyReason::NotionalOutOfCalibration);
        }
        Ok(seal.clone())
    }

    /// 当前置异步准备耗时超过 25ms 时，在报文发出前最后一微秒基于本地实时盘口零跳复测剩余净边际；盘口缺失或净边际衰减时严格 Fail-Closed 拦截！
    pub fn verify_preflight_edge_survival(
        &self,
        opp: &ArbitrageOpportunity,
        live_tag: &str,
        now_ms: i64,
    ) -> bool {
        if opp.route_key.starts_with(arb_types::KLINE_OMS_ROUTE_PREFIX) && opp.legs.len() == 1 {
            let leg = &opp.legs[0];
            let max_age_ms = self.config_mgr.get_arc().risk.max_book_staleness_ms.max(1_000) as i64;
            let Some(book) = self.store.get_book(leg.exchange, &leg.symbol, leg.instrument) else {
                self.record_instance_gate_notice(
                    live_tag,
                    "preflight_book_missing",
                    format!("{} 发单前 K 线目标盘口缺失，Fail-Closed 拦截", opp.route_key),
                    now_ms,
                );
                return false;
            };
            if now_ms.saturating_sub(book.timestamp_ms) > max_age_ms {
                return false;
            }
            let (Some(bid), Some(ask)) = (book.best_bid(), book.best_ask()) else {
                return false;
            };
            if bid.price <= Decimal::ZERO || ask.price < bid.price {
                return false;
            }
            let mid = (bid.price + ask.price) / dec!(2);
            let spread_bps = (ask.price - bid.price) / mid * dec!(10_000);
            let fill_px = match leg.side {
                arb_types::Side::Buy => ask.price,
                arb_types::Side::Sell => bid.price,
            };
            let adverse_drift_bps = if leg.expected_price > Decimal::ZERO {
                match leg.side {
                    arb_types::Side::Buy => (fill_px - leg.expected_price) / leg.expected_price * dec!(10_000),
                    arb_types::Side::Sell => (leg.expected_price - fill_px) / leg.expected_price * dec!(10_000),
                }
            } else {
                Decimal::ZERO
            };
            return spread_bps <= dec!(25) && adverse_drift_bps <= dec!(30);
        }
        let Some(live_net_bps) = measure_opportunity_current_net_bps(&self.store, opp) else {
            self.record_instance_gate_notice(
                live_tag,
                "preflight_book_missing",
                format!("{} 发单前目标盘口缺失或过期，Fail-Closed 拦截发单", opp.route_key),
                now_ms,
            );
            return false;
        };
        if live_net_bps > Decimal::ZERO {
            return true;
        }
        self.record_instance_gate_notice(
            live_tag,
            "preflight_edge_decayed",
            format!(
                "{} 发单前盘口净边际已衰减至 {} bps，主动放弃网络发单防滑点亏损",
                opp.route_key,
                live_net_bps.round_dp(2)
            ),
            now_ms,
        );
        warn!(
            instance = live_tag,
            route = %opp.route_key,
            live_net_bps = %live_net_bps.round_dp(2),
            "高延迟保护：发单前零跳复测发现净边际已转负，取消本次无效发单"
        );
        false
    }

    /// 扫描分片套利与量化信号，并按当前租约范围与策略时间窗口完成过滤去重。
    pub(super) fn collect_candidate_opportunities(
        &self,
        dirty_symbols: &[String],
        active_leases_opt: Option<&Vec<StrategyAssignmentLease>>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cfg = self.config_mgr.get_arc();
        let is_live_mode = cfg.execution_mode == crate::config::ExecutionMode::Live;
        let run_core_scan = match active_leases_opt {
            Some(leases) if is_live_mode && !leases.is_empty() => {
                let has_live_core = leases.iter().any(|l| {
                    l.enabled
                        && matches!(l.stage_key.as_str(), "canary_live" | "production_live")
                        && !l.archetype_key.starts_with("quant_")
                });
                let has_any_core = leases
                    .iter()
                    .any(|l| l.enabled && !l.archetype_key.starts_with("quant_"));
                if has_live_core {
                    true
                } else if has_any_core {
                    let prev = self.last_shadow_core_scan_ms.load(Ordering::Relaxed);
                    if now_ms.saturating_sub(prev) >= SHADOW_CORE_SCAN_INTERVAL_MS {
                        self.last_shadow_core_scan_ms.store(now_ms, Ordering::Relaxed);
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            }
            _ => true,
        };
        let spec_adapter = CatalogMarketSpecAdapter(&self.catalog);
        let core_spec_provider: Option<&dyn MarketSpecProvider> =
            is_live_mode.then_some(&spec_adapter as &dyn MarketSpecProvider);
        let mut opps = if run_core_scan {
            let (core_opps, _panics) = self.strategy_engine.scan_dirty_batch_with_specs_sandboxed(
                dirty_symbols,
                &self.cluster,
                &cfg.strategies.triangular.cycles,
                &self.store,
                Some(&self.portfolio),
                None,
                core_spec_provider,
                now_ms,
            );
            core_opps
        } else {
            Vec::new()
        };
        let quant_universe = self.build_quant_universe(active_leases_opt, &cfg.symbols);
        if let Some((_feature_snaps, quant_signals)) = self.quant_engine.poll_cycle_with_specs(
            &quant_universe,
            &self.store,
            &cfg.exchanges,
            &self.portfolio,
            Some(&spec_adapter),
            now_ms,
        ) {
            opps.extend(quant_signals);
        }
        if let Some(leases) = active_leases_opt {
            opps.retain(|o| leases.iter().any(|l| lease_matches_opportunity(l, o)));
            opps.retain(|o| !self.is_suppressed_by_signal_dedup(o, now_ms));
        }
        // 若 ValidationStore 已登记有效经验成本表，为候选机会原地绑定 T2 `cost_estimate` 并重算净排序边际。
        let vs = self.validation_store.load();
        let active_cost_tables = vs.list_cost_tables();
        if !active_cost_tables.is_empty() {
            let latest_table = active_cost_tables
                .iter()
                .filter(|t| t.valid_until_ms > now_ms)
                .max_by_key(|t| t.valid_until_ms);
            for opp in &mut opps {
                let lease_table = active_leases_opt.and_then(|leases| {
                    leases
                        .iter()
                        .find(|l| lease_matches_opportunity(l, opp))
                        .and_then(|l| l.approved_cost_model_version.as_deref())
                        .and_then(|v| vs.get_cost_table(v))
                });
                if let Some(tbl) = lease_table.or(latest_table) {
                    let _ = tbl.apply_to_opportunity(opp, now_ms);
                }
            }
        }
        opps
    }

    /// 构造量化因子扫描的 `USDT` / `USDC` 计价币对集合，优先收敛到当前激活租约绑定的币对。
    pub(super) fn build_quant_universe(
        &self,
        active_leases_opt: Option<&Vec<StrategyAssignmentLease>>,
        fallback_symbols: &[String],
    ) -> Vec<String> {
        let Some(leases) = active_leases_opt.filter(|l| !l.is_empty()) else {
            return fallback_symbols.to_vec();
        };
        let mut syms = Vec::new();
        let mut has_quant_lease = false;
        for lease in leases.iter().filter(|l| l.enabled) {
            if lease.archetype_key.starts_with("quant_") {
                has_quant_lease = true;
            }
            for sym in &lease.symbols {
                let is_usd_stable = sym.ends_with("/USDT") || sym.ends_with("/USDC");
                if is_usd_stable && !syms.contains(sym) {
                    syms.push(sym.clone());
                }
            }
        }
        // 量化因子扫描自动纳入 BTC/USDT 作为大盘动量参考基准（仅读取特征，受租约白名单约束绝不下单）。
        if has_quant_lease && !syms.iter().any(|s| s == "BTC/USDT") {
            syms.push("BTC/USDT".to_string());
        }
        syms
    }

    /// 只读判定候选机会是否处于去重抑制窗口内（复用 `AlgorithmId::dedup_policy()` 唯一事实源，移除 `max(60s)` 扭曲，且绝不在风控前写入去重表；`ReduceOnlyExit` 永不被抑制，P0 #9）。
    pub(super) fn is_suppressed_by_signal_dedup(
        &self,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
    ) -> bool {
        if opp.is_reduce_only_exit() {
            return false;
        }
        let Some(prev_ref) = self.signal_dedup.get(&opp.route_key) else {
            return false;
        };
        let (prev_ms, prev_bps) = *prev_ref.value();
        crate::types::is_signal_suppressed_by_dedup(
            opp.resolved_algorithm(),
            opp.is_reduce_only_exit(),
            prev_ms,
            prev_bps,
            now_ms,
            opp.effective_ranking_bps(),
        )
    }

    /// 采样机会关联盘口与计价币种汇率健康度快照及 SHA-256 盘口输入（供 T0 `entry_admission` 与 `CalibratedEdgeProducer` 共用）。
    pub(super) fn build_entry_data_health(
        &self,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
        max_allowed_book_age_ms: i64,
    ) -> (arb_types::DataHealth, Vec<arb_types::LegBookHashInput>) {
        let mut all_books_fresh = !opp.legs.is_empty();
        let mut max_observed_book_age_ms = 0i64;
        let mut latest_recv_ts_ms = 0i64;
        let mut fx_rates_valid = !opp.legs.is_empty();
        let mut hash_inputs = Vec::with_capacity(opp.legs.len());

        for leg in &opp.legs {
            match self.store.get_book(leg.exchange, &leg.symbol, leg.instrument) {
                Some(book) => {
                    let age = now_ms.saturating_sub(book.timestamp_ms);
                    if age > max_observed_book_age_ms {
                        max_observed_book_age_ms = age;
                    }
                    if age < 0 || age > max_allowed_book_age_ms {
                        all_books_fresh = false;
                    }
                    if book.timestamp_ms > latest_recv_ts_ms {
                        latest_recv_ts_ms = book.timestamp_ms;
                    }
                    if let (Some(bid), Some(ask)) = (book.best_bid(), book.best_ask()) {
                        hash_inputs.push(arb_types::LegBookHashInput {
                            exchange: leg.exchange,
                            symbol: leg.symbol.clone(),
                            instrument: leg.instrument,
                            best_bid: bid.price,
                            best_ask: ask.price,
                            sequence: book.sequence,
                            book_ts_ms: book.timestamp_ms,
                        });
                    } else {
                        all_books_fresh = false;
                    }
                }
                None => {
                    all_books_fresh = false;
                    max_observed_book_age_ms = max_allowed_book_age_ms.saturating_add(1);
                }
            }
            if self
                .store
                .try_venue_quote_to_usdt_rate_at(leg.exchange, &leg.symbol, now_ms)
                .is_none()
            {
                fx_rates_valid = false;
            }
        }
        let active_regime = arb_types::classify_live_book_regime(&hash_inputs);
        let expected_snapshot_hash = all_books_fresh
            .then(|| arb_types::compute_opportunity_snapshot_hash(opp, &hash_inputs));
        let health = arb_types::DataHealth {
            all_books_fresh,
            max_observed_book_age_ms,
            max_allowed_book_age_ms,
            latest_recv_ts_ms,
            fx_rates_valid,
            active_regime,
            expected_snapshot_hash,
            active_strategy_code_sha256: Some(arb_strategy::strategy_code_fingerprint(
                opp.resolved_algorithm(),
            )),
            active_runtime_strategy_cfg_sha256: Some(
                self.config_mgr
                    .get_arc()
                    .strategies
                    .runtime_decision_fingerprint(opp.resolved_algorithm()),
            ),
        };
        (health, hash_inputs)
    }

    /// 实盘新开仓唯一准入总闸（位于租约缩放之后、风控预扣之前）：
    /// 按缩放后的真实名义金额原地回写 `opp.cost_estimate` 与 `opp.edge_estimate`，随后执行 `entry_admission`；
    /// `ReduceOnlyExit` 独立绕过开仓准入。
    pub fn prepare_and_admit_live_entry(
        &self,
        opp: &mut ArbitrageOpportunity,
        active_leases_opt: Option<&Vec<StrategyAssignmentLease>>,
        now_ms: i64,
    ) -> Result<Option<arb_types::EntryTicket>, arb_types::DenyReason> {
        if opp.is_reduce_only_exit() {
            return Ok(None);
        }
        let cfg = self.config_mgr.get_arc();
        let is_live = cfg.execution_mode == ExecutionMode::Live;
        let matching_live_lease = active_leases_opt.and_then(|leases| {
            leases.iter().find(|l| {
                lease_matches_opportunity(l, opp)
                    && matches!(l.stage_key.as_str(), "canary_live" | "production_live")
            })
        });
        let requires_gate = is_live
            || matching_live_lease.is_some_and(|l| l.approved_model_hash.is_some());
        if !requires_gate {
            return Ok(None);
        }
        let Some(lease) = matching_live_lease else {
            let reason = arb_types::DenyReason::NoCalibration;
            if self
                .admission_rejections
                .lock()
                .record("unleased", reason, &opp.route_key, now_ms)
            {
                warn!(
                    instance = "unleased",
                    route = %opp.route_key,
                    reason = %reason,
                    "T0 实盘准入总闸拦截未绑定有效实盘租约的新开仓请求"
                );
            }
            return Err(reason);
        };
        let mut eff_lease = lease.clone();
        if self.is_lease_new_orders_paused(&lease.instance_id) {
            eff_lease.pause_new_orders = true;
        }
        let max_age_ms = cfg.risk.max_book_staleness_ms.max(1_000) as i64;
        let (data_health, book_hash_inputs) =
            self.build_entry_data_health(opp, now_ms, max_age_ms);
        if eff_lease.kline_live_seal.is_some() {
            return match self.verify_kline_live_lease_admission(opp, &eff_lease, &data_health, now_ms) {
                Ok(_) => Ok(None),
                Err(reason) => {
                    if self
                        .admission_rejections
                        .lock()
                        .record(&lease.instance_id, reason, &opp.route_key, now_ms)
                    {
                        warn!(
                            instance = %lease.instance_id,
                            route = %opp.route_key,
                            reason = %reason,
                            "K 线实盘封条准入拒绝新开仓"
                        );
                    }
                    self.record_instance_gate_notice(
                        &lease.instance_id,
                        reason.code(),
                        format!("{} K线实盘准入拒绝: {}", opp.route_key, reason.code()),
                        now_ms,
                    );
                    Err(reason)
                }
            };
        }
        let validation_store = self.validation_store.load();
        if opp.edge_estimate.is_none() && data_health.all_books_fresh {
            if let Some((edge_est, cost_est)) = arb_types::CalibratedEdgeProducer::produce_edge_and_cost(
                opp,
                &eff_lease,
                &book_hash_inputs,
                &validation_store,
                now_ms,
            ) {
                opp.estimated_cost_bps = cost_est.p90_bps;
                opp.factor_score_bps = (opp.raw_spread_bps - cost_est.p90_bps).round_dp(4);
                opp.cost_estimate = Some(cost_est);
                opp.edge_estimate = Some(edge_est);
            }
        }
        match arb_types::entry_admission(opp, now_ms, &eff_lease, &validation_store, &data_health) {
            Ok(ticket) => Ok(Some(ticket)),
            Err(reason) => {
                if self
                    .admission_rejections
                    .lock()
                    .record(&lease.instance_id, reason, &opp.route_key, now_ms)
                {
                    warn!(
                        instance = %lease.instance_id,
                        route = %opp.route_key,
                        reason = %reason,
                        "T0 实盘准入总闸拒绝新开仓（同类原因 60 秒内已聚合）"
                    );
                }
                self.record_instance_gate_notice(
                    &lease.instance_id,
                    reason.code(),
                    format!("{} T0 实盘准入拒绝: {}", opp.route_key, reason.code()),
                    now_ms,
                );
                Err(reason)
            }
        }
    }

    /// 只读准入核验便捷封装（供单测与诊断路径复用同一 `prepare_and_admit_live_entry` 逻辑）。
    pub fn check_live_entry_admission(
        &self,
        opp: &ArbitrageOpportunity,
        active_leases_opt: Option<&Vec<StrategyAssignmentLease>>,
        now_ms: i64,
    ) -> Result<Option<arb_types::EntryTicket>, arb_types::DenyReason> {
        let mut cloned = opp.clone();
        self.prepare_and_admit_live_entry(&mut cloned, active_leases_opt, now_ms)
    }

    /// 仅在风控与执行队列接纳（或纯影子观测入队）后提交去重记录，避免被风控拒绝的信号污染去重表（P0 #9）。
    pub(super) fn commit_signal_dedup_key(
        &self,
        route_key: &str,
        ranking_score_bps: Decimal,
        now_ms: i64,
    ) {
        if self.signal_dedup.len() >= SIGNAL_DEDUP_PRUNE_WATERMARK {
            self.signal_dedup
                .retain(|_, (ts, _)| now_ms.saturating_sub(*ts) <= SIGNAL_DEDUP_RETENTION_MS);
        }
        self.signal_dedup
            .insert(route_key.to_string(), (now_ms, ranking_score_bps));
    }

    /// 记录捕获到的候选机会计数并非阻塞移交遥测发件箱；实盘模式下对纯观测（`shadow_paper`）机会做 2s 节流以防拥堵跨洋 Snappy 流（严禁在风控/暂停前预记 Paper 信号，P0 #6）。
    pub(super) fn enqueue_detected_opportunities(
        &self,
        opps: &[ArbitrageOpportunity],
        active_leases_opt: Option<&Vec<StrategyAssignmentLease>>,
        now_ms: i64,
    ) {
        self.opportunities_detected
            .fetch_add(opps.len() as u64, Ordering::Relaxed);
        let is_live_mode = self.config_mgr.get().execution_mode == crate::config::ExecutionMode::Live;
        let mut logged_shadow_this_batch = false;
        for opp in opps.iter().take(MAX_OUTBOX_LOGGED_OPPS_PER_BATCH) {
            let is_live_opp = match active_leases_opt {
                Some(leases) if is_live_mode => leases.iter().any(|l| {
                    l.enabled
                        && matches!(l.stage_key.as_str(), "canary_live" | "production_live")
                        && lease_matches_opportunity(l, opp)
                }),
                _ => true,
            };
            if !is_live_opp {
                if logged_shadow_this_batch {
                    continue;
                }
                let prev = self.last_shadow_outbox_ms.load(Ordering::Relaxed);
                if now_ms.saturating_sub(prev) < SHADOW_OUTBOX_THROTTLE_MS {
                    continue;
                }
                self.last_shadow_outbox_ms.store(now_ms, Ordering::Relaxed);
                logged_shadow_this_batch = true;
                if !opp.is_reduce_only_exit() {
                    self.commit_signal_dedup_key(
                        &opp.route_key,
                        opp.effective_ranking_bps(),
                        now_ms,
                    );
                }
            }
            let _ = self
                .outbox
                .try_enqueue_opportunity_with_probe(opp.clone(), self.store.clone());
        }
    }

    /// 匹配全量 18 策略实盘租约、强制校验 `allocated_capital_usd` 配额与亏损预算，按租约名义金额缩放并执行全策略 L2 VWAP 净边际复核！
    /// 在已通过 T0 准入校验后按租约资金上限缩放名义金额并复核 L2 深度与 `EdgeEstimate` 规模桶上限（供集成测试直调）。
    pub fn resolve_live_lease_and_scale_checked(
        &self,
        opp: &mut ArbitrageOpportunity,
        active_leases_opt: Option<&Vec<StrategyAssignmentLease>>,
    ) -> Result<bool, ()> {
        self.resolve_live_lease_and_scale(opp, active_leases_opt)
            .map(|opt| opt.is_some())
    }

    pub(super) fn resolve_live_lease_and_scale(
        &self,
        opp: &mut ArbitrageOpportunity,
        active_leases_opt: Option<&Vec<StrategyAssignmentLease>>,
    ) -> Result<Option<MatchedLeaseExecContext>, ()> {
        let Some(leases) = active_leases_opt else {
            return Ok(None);
        };
        // 只减仓退场意图（如负费率 flip_exit）绕过暂停新单、亏损预算、资金配额与最低开仓净边际门禁（P0 #7）
        if opp.is_reduce_only_exit() {
            let Some(lease) = leases.iter().find(|l| {
                lease_matches_opportunity(l, opp)
                    && matches!(l.stage_key.as_str(), "canary_live" | "production_live")
            }) else {
                return Err(());
            };
            return Ok(Some(MatchedLeaseExecContext {
                instance_id: lease.instance_id.clone(),
                allocated_capital_usd: self.resolved_lease_allocated_capital(lease),
                confirmed_instance_exposure_usd: self.confirmed_instance_exposure_usd(lease),
                target_leverage: lease.target_leverage,
            }));
        }
        let Some(lease) = leases.iter().find(|l| {
            !self.is_lease_new_orders_paused(&l.instance_id)
                && lease_matches_opportunity(l, opp)
                && matches!(l.stage_key.as_str(), "canary_live" | "production_live")
        }) else {
            if let Some(paused_lease) = leases.iter().find(|l| {
                self.is_lease_new_orders_paused(&l.instance_id)
                    && lease_matches_opportunity(l, opp)
                    && matches!(l.stage_key.as_str(), "canary_live" | "production_live")
            }) {
                if self
                    .instance_gate_notices
                    .read()
                    .get(&paused_lease.instance_id)
                    .is_none()
                {
                    self.record_instance_gate_notice(
                        &paused_lease.instance_id,
                        "new_orders_paused",
                        "策略处于暂停接收新单状态（仅维护存量仓位与挂单）",
                        opp.detected_at_ms,
                    );
                }
            }
            return Err(());
        };
        if self.is_lease_loss_budget_exhausted(&lease.instance_id) {
            self.record_instance_gate_notice(
                &lease.instance_id,
                "loss_budget_exhausted",
                "单策略窗口剩余亏损保护额度已耗尽，等待停机收敛",
                opp.detected_at_ms,
            );
            return Err(());
        }
        let allocated_cap = self.resolved_lease_allocated_capital(lease);
        if allocated_cap <= Decimal::ZERO {
            self.record_instance_gate_notice(
                &lease.instance_id,
                "zero_allocated_capital",
                "策略分配本金 allocated_capital_usd <= 0，Fail-Closed 拒绝发单",
                opp.detected_at_ms,
            );
            return Err(());
        }

        let canary_cap = Decimal::new(CANARY_LIVE_MAX_NOTIONAL_USD, 0);
        let base_target_usd = if lease.stage_key == "canary_live" {
            if lease.order_notional_usd > Decimal::ZERO {
                lease.order_notional_usd.min(canary_cap)
            } else {
                canary_cap
            }
        } else if lease.order_notional_usd > Decimal::ZERO {
            lease.order_notional_usd
        } else {
            opp.notional_usd
        };

        let target_usd = if opp.route_key.starts_with(arb_types::KLINE_OMS_ROUTE_PREFIX)
            && opp.notional_usd > Decimal::ZERO
            && opp.notional_usd < base_target_usd
        {
            opp.notional_usd
        } else {
            self.apply_live_notional_micro_jitter(lease, opp, base_target_usd)
        };
        if target_usd <= Decimal::ZERO {
            self.record_instance_gate_notice(
                &lease.instance_id,
                "capital_cap_full",
                format!(
                    "策略分配资金配额 ${} 已满或剩余额度不足以开仓",
                    allocated_cap
                ),
                opp.detected_at_ms,
            );
            return Err(());
        }
        if let Some((used_usd, cap_usd)) = self.check_lease_capital_overflow(lease, target_usd) {
            self.record_instance_gate_notice(
                &lease.instance_id,
                "capital_cap_full",
                format!(
                    "在途与实仓占用 ${} 叠加本笔 ${} 超出策略分配资金上限 ${}",
                    used_usd, target_usd, cap_usd
                ),
                opp.detected_at_ms,
            );
            return Err(());
        }

        if opp.notional_usd > Decimal::ZERO {
            let scale = target_usd / opp.notional_usd;
            let pre_scale_legs = opp.legs.clone();
            opp.notional_usd = target_usd.round_dp(2);
            for leg in &mut opp.legs {
                leg.quantity = (leg.quantity * scale).round_dp(8);
            }
            if let Some(ref est) = opp.edge_estimate {
                if !est.matches_opportunity_target(opp) || !est.supports_notional(opp.notional_usd)
                {
                    let now_ms = Utc::now().timestamp_millis();
                    let reason = arb_types::DenyReason::NotionalOutOfCalibration;
                    let _ = self.admission_rejections.lock().record(
                        &lease.instance_id,
                        reason,
                        &opp.route_key,
                        now_ms,
                    );
                    self.record_instance_gate_notice(
                        &lease.instance_id,
                        reason.code(),
                        format!(
                            "{} 租约缩放后名义金额 ${} 超出 EdgeEstimate 校准规模上限 ${}",
                            opp.route_key, opp.notional_usd, est.max_notional_usd
                        ),
                        opp.detected_at_ms,
                    );
                    return Err(());
                }
            }
            if !self.verify_scaled_l2_vwap_depth_with_baseline(opp, lease, Some(&pre_scale_legs)) {
                self.record_instance_gate_notice(
                    &lease.instance_id,
                    "l2_vwap_depth_insufficient",
                    format!(
                        "{} 缩放至 ${} 后 L2 订单簿穿透滑点吃穿净边际或深度不足",
                        opp.route_key, opp.notional_usd
                    ),
                    opp.detected_at_ms,
                );
                return Err(());
            }
        }

        Ok(Some(MatchedLeaseExecContext {
            instance_id: lease.instance_id.clone(),
            allocated_capital_usd: allocated_cap,
            confirmed_instance_exposure_usd: self.confirmed_instance_exposure_usd(lease),
            target_leverage: lease.target_leverage,
        }))
    }

    /// 校验缩放后的各腿真实 L2 订单簿深度与全策略（`Spatial` / `basis_mr` / `FundingRate` / `Triangular` / `Dislocation` / `Quant`）穿透后净边际！
    pub fn verify_scaled_l2_vwap_depth(
        &self,
        opp: &mut ArbitrageOpportunity,
        lease: &StrategyAssignmentLease,
    ) -> bool {
        self.verify_scaled_l2_vwap_depth_with_baseline(opp, lease, None)
    }

    fn verify_scaled_l2_vwap_depth_with_baseline(
        &self,
        opp: &mut ArbitrageOpportunity,
        lease: &StrategyAssignmentLease,
        pre_scale_legs: Option<&[ crate::types::PlannedLeg ]>,
    ) -> bool {
        if opp.legs.is_empty() {
            return false;
        }
        let now_ms = Utc::now().timestamp_millis();
        let mut leg_avg_prices: Vec<Decimal> = Vec::with_capacity(opp.legs.len());
        let mut buy_avg_usd_opt: Option<Decimal> = None;
        let mut sell_avg_usd_opt: Option<Decimal> = None;
        let mut total_incremental_drag_bps = Decimal::ZERO;

        let algo = opp.resolved_algorithm();
        let is_maker_first_algo = algo.is_maker_first_hedge();
        let is_single_passive_maker = algo.is_single_leg_passive_maker();
        let scoped_accounts = self.resolve_scoped_accounts_for_opp(&lease.instance_id, opp);
        // 同币对双腿缩放后统一经由 `realign_same_symbol_dual_leg_sizing` 重算步长与现货买腿本币手续费毛量（SSOT，P0 #2）
        if !opp.is_reduce_only_exit()
            && opp.legs.len() == 2
            && opp.legs[0].symbol.eq_ignore_ascii_case(&opp.legs[1].symbol)
            && opp.legs[0].side != opp.legs[1].side
        {
            let buy_idx = if opp.legs[0].side == crate::types::Side::Buy {
                0
            } else {
                1
            };
            let sell_idx = 1 - buy_idx;
            if let (Some(b_cat), Some(s_cat)) = (
                self.catalog.get(
                    opp.legs[buy_idx].exchange,
                    &opp.legs[buy_idx].symbol,
                    opp.legs[buy_idx].instrument,
                ),
                self.catalog.get(
                    opp.legs[sell_idx].exchange,
                    &opp.legs[sell_idx].symbol,
                    opp.legs[sell_idx].instrument,
                ),
            ) {
                let (Some(b_fx), Some(s_fx)) = (
                    self.store
                        .try_venue_quote_to_usdt_rate_at(
                            opp.legs[buy_idx].exchange,
                            &opp.legs[buy_idx].symbol,
                            now_ms,
                        )
                        .filter(|r| *r > Decimal::ZERO),
                    self.store
                        .try_venue_quote_to_usdt_rate_at(
                            opp.legs[sell_idx].exchange,
                            &opp.legs[sell_idx].symbol,
                            now_ms,
                        )
                        .filter(|r| *r > Decimal::ZERO),
                ) else {
                    return false;
                };
                let buy_acc = scoped_accounts
                    .get(&opp.legs[buy_idx].exchange)
                    .map(String::as_str);
                let buy_is_passive_maker =
                    buy_idx == 0 && (is_maker_first_algo || is_single_passive_maker);
                let spot_buy_fee_rate = if opp.legs[buy_idx].instrument == InstrumentType::Spot {
                    (self.effective_leg_fee_bps(
                        buy_acc,
                        opp.legs[buy_idx].exchange,
                        &opp.legs[buy_idx].symbol,
                        InstrumentType::Spot,
                        buy_is_passive_maker,
                    ) / dec!(10000))
                    .max(Decimal::ZERO)
                } else {
                    Decimal::ZERO
                };
                let buy_spec = StrategyMarketSpec::new(
                    b_cat.price_tick,
                    b_cat.qty_step,
                    b_cat.min_qty,
                    b_cat.min_notional_usd,
                    b_cat.contract_multiplier,
                );
                let sell_spec = StrategyMarketSpec::new(
                    s_cat.price_tick,
                    s_cat.qty_step,
                    s_cat.min_qty,
                    s_cat.min_notional_usd,
                    s_cat.contract_multiplier,
                );
                let Some(aligned) = arb_types::realign_same_symbol_dual_leg_sizing(
                    arb_types::DualLegRealignInput {
                        buy_qty: opp.legs[buy_idx].quantity,
                        sell_qty: opp.legs[sell_idx].quantity,
                        buy_instrument: opp.legs[buy_idx].instrument,
                        spot_buy_fee_rate,
                        buy_price_usd: opp.legs[buy_idx].expected_price * b_fx,
                        sell_price_usd: opp.legs[sell_idx].expected_price * s_fx,
                        buy_spec,
                        sell_spec,
                    },
                ) else {
                    return false;
                };
                opp.legs[buy_idx].quantity = aligned.buy_order_qty;
                opp.legs[sell_idx].quantity = aligned.sell_order_qty;
            }
        }
        let mut fresh_entry_fee_bps = Decimal::ZERO;
        let mut fresh_exit_fee_bps = Decimal::ZERO;
        let mut fresh_entry_impact_bps = Decimal::ZERO;
        let mut fresh_exit_impact_bps = Decimal::ZERO;
        let mut fresh_spread_bps = Decimal::ZERO;

        for (idx, leg) in opp.legs.iter_mut().enumerate() {
            if leg.quantity <= Decimal::ZERO {
                return false;
            }
            let Some(book) = self.store.get_book(leg.exchange, &leg.symbol, leg.instrument) else {
                return false;
            };
            if algo.requires_multi_level_l2() && book.is_bbo_only() {
                return false;
            }
            let Some(fx) = self
                .store
                .try_venue_quote_to_usdt_rate_at(leg.exchange, &leg.symbol, now_ms)
                .filter(|r| *r > Decimal::ZERO)
            else {
                return false;
            };
            let is_passive_maker = idx == 0 && (is_maker_first_algo || is_single_passive_maker);
            let leg_acc = scoped_accounts.get(&leg.exchange).map(String::as_str);
            let leg_entry_fee = self.effective_leg_fee_bps(
                leg_acc,
                leg.exchange,
                &leg.symbol,
                leg.instrument,
                is_passive_maker,
            );
            let leg_exit_fee = self.effective_leg_fee_bps(
                leg_acc,
                leg.exchange,
                &leg.symbol,
                leg.instrument,
                false,
            );
            fresh_entry_fee_bps += leg_entry_fee;
            fresh_exit_fee_bps += leg_exit_fee;
            if let Some(sp) = book.spread_bps().filter(|v| *v > Decimal::ZERO) {
                fresh_spread_bps += sp * dec!(0.5);
            }

            if is_passive_maker {
                if leg.expected_price <= Decimal::ZERO {
                    return false;
                }
                if let Some(cat_sp) = self.catalog.get(leg.exchange, &leg.symbol, leg.instrument) {
                    let m_spec = StrategyMarketSpec::new(
                        cat_sp.price_tick,
                        cat_sp.qty_step,
                        cat_sp.min_qty,
                        cat_sp.min_notional_usd,
                        cat_sp.contract_multiplier,
                    );
                    let q_floor = m_spec.floor_base_qty(leg.quantity);
                    if q_floor <= Decimal::ZERO
                        || !m_spec.meets_min_notional(q_floor * leg.expected_price * fx)
                    {
                        return false;
                    }
                    leg.quantity = q_floor;
                }
                leg_avg_prices.push(leg.expected_price);
                match leg.side {
                    crate::types::Side::Buy => buy_avg_usd_opt = Some(leg.expected_price * fx),
                    crate::types::Side::Sell => sell_avg_usd_opt = Some(leg.expected_price * fx),
                }
                continue;
            }

            if let Some(cat_sp) = self.catalog.get(leg.exchange, &leg.symbol, leg.instrument) {
                let m_spec = StrategyMarketSpec::new(
                    cat_sp.price_tick,
                    cat_sp.qty_step,
                    cat_sp.min_qty,
                    cat_sp.min_notional_usd,
                    cat_sp.contract_multiplier,
                );
                let q_floor = m_spec.floor_base_qty(leg.quantity);
                if q_floor <= Decimal::ZERO {
                    return false;
                }
                leg.quantity = q_floor;
            }
            let Some((vwap, entry_impact_bps)) = book.quote_executable_base(
                leg.side,
                leg.quantity,
                arb_types::DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
            ) else {
                return false;
            };
            let exit_impact_bps = book
                .quote_executable_base(
                    leg.side.opposite(),
                    leg.quantity,
                    arb_types::DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
                )
                .map(|(_, imp)| imp)
                .unwrap_or(entry_impact_bps);
            fresh_entry_impact_bps += entry_impact_bps;
            fresh_exit_impact_bps += exit_impact_bps;
            if let Some(cat_sp) = self.catalog.get(leg.exchange, &leg.symbol, leg.instrument) {
                if cat_sp.min_notional_usd > Decimal::ZERO
                    && (leg.quantity * vwap.avg_price * fx) < cat_sp.min_notional_usd
                {
                    return false;
                }
            }
            let baseline_avg = pre_scale_legs
                .and_then(|legs| legs.get(idx))
                .and_then(|orig| match orig.side {
                    crate::types::Side::Buy => book.vwap_buy_base(orig.quantity).map(|v| v.avg_price),
                    crate::types::Side::Sell => {
                        book.vwap_sell_base(orig.quantity).map(|v| v.avg_price)
                    }
                })
                .or_else(|| match leg.side {
                    crate::types::Side::Buy => book.best_ask().map(|l| l.price),
                    crate::types::Side::Sell => book.best_bid().map(|l| l.price),
                })
                .unwrap_or(vwap.avg_price);
            if baseline_avg > Decimal::ZERO {
                let leg_drag_bps = match leg.side {
                    crate::types::Side::Buy => {
                        ((vwap.avg_price - baseline_avg) / baseline_avg).max(Decimal::ZERO)
                            * dec!(10000)
                    }
                    crate::types::Side::Sell => {
                        ((baseline_avg - vwap.avg_price) / baseline_avg).max(Decimal::ZERO)
                            * dec!(10000)
                    }
                };
                total_incremental_drag_bps += leg_drag_bps;
            }

            leg.expected_price = vwap.worst_price;
            leg_avg_prices.push(vwap.avg_price);
            match leg.side {
                crate::types::Side::Buy => buy_avg_usd_opt = Some(vwap.avg_price * fx),
                crate::types::Side::Sell => sell_avg_usd_opt = Some(vwap.avg_price * fx),
            }
        }

        let prev_cost = opp.cost_breakdown.unwrap_or_default();
        let fresh_cost = arb_types::RoundTripCost {
            entry_vwap_impact_bps: fresh_entry_impact_bps.round_dp(4),
            exit_vwap_impact_bps: fresh_exit_impact_bps.round_dp(4),
            entry_fee_bps: fresh_entry_fee_bps.round_dp(4),
            exit_fee_bps: if opp.effective_position_lifecycle() == arb_types::PositionLifecycle::None
            {
                Decimal::ZERO
            } else {
                fresh_exit_fee_bps.round_dp(4)
            },
            spread_crossing_bps: fresh_spread_bps.round_dp(4),
            tick_lot_drag_bps: prev_cost.tick_lot_drag_bps,
            fx_cushion_bps: prev_cost.fx_cushion_bps,
            funding_or_carry_drag_bps: prev_cost.funding_or_carry_drag_bps,
            adverse_selection_bps: prev_cost.adverse_selection_bps,
        };

        Self::evaluate_post_scale_net_edge(
            opp,
            lease,
            &leg_avg_prices,
            (buy_avg_usd_opt, sell_avg_usd_opt),
            total_incremental_drag_bps,
            fresh_cost,
        )
    }

    fn evaluate_post_scale_net_edge(
        opp: &mut ArbitrageOpportunity,
        lease: &StrategyAssignmentLease,
        leg_avg_prices: &[Decimal],
        (buy_avg_usd_opt, sell_avg_usd_opt): (Option<Decimal>, Option<Decimal>),
        total_incremental_drag_bps: Decimal,
        fresh_cost: arb_types::RoundTripCost,
    ) -> bool {
        let min_req = lease.min_net_spread_bps.max(Decimal::ZERO);
        let algo = opp.resolved_algorithm();
        let is_basis_or_pair = opp.route_key.starts_with("basis_mr:")
            || opp.route_key.starts_with("lead_basis_mr:")
            || algo.is_pair_stat_arb();
        let fresh_total_cost = fresh_cost.total_bps();

        let (scaled_gross_bps, scaled_net_bps) = match opp.strategy {
            StrategyKind::Spatial | StrategyKind::Dislocation
                if opp.legs.len() == 2 && !is_basis_or_pair =>
            {
                let (Some(b_avg), Some(s_avg)) = (buy_avg_usd_opt, sell_avg_usd_opt) else {
                    return false;
                };
                if b_avg <= Decimal::ZERO {
                    return false;
                }
                let gross = ((s_avg - b_avg) / b_avg) * dec!(10000);
                (gross, gross - fresh_total_cost)
            }
            StrategyKind::Triangular if opp.legs.len() == 3 && leg_avg_prices.len() == 3 => {
                let mut cycle_ratio = Decimal::ONE;
                for (leg, &avg_px) in opp.legs.iter().zip(leg_avg_prices.iter()) {
                    if avg_px <= Decimal::ZERO {
                        return false;
                    }
                    match leg.side {
                        crate::types::Side::Buy => cycle_ratio /= avg_px,
                        crate::types::Side::Sell => cycle_ratio *= avg_px,
                    }
                }
                let gross = (cycle_ratio - Decimal::ONE) * dec!(10000);
                (gross, gross - fresh_total_cost)
            }
            StrategyKind::FundingRate => {
                let gross = opp.raw_spread_bps - total_incremental_drag_bps;
                let net = gross - fresh_total_cost;
                if let Some(prev_apr) = opp.annualized_yield_pct {
                    let prev_score = opp.effective_ranking_bps();
                    if prev_score > Decimal::ZERO {
                        opp.annualized_yield_pct =
                            Some((prev_apr * (net / prev_score)).round_dp(2));
                    }
                }
                (gross, net)
            }
            _ => {
                let gross = opp.raw_spread_bps - total_incremental_drag_bps;
                let net = gross - fresh_total_cost;
                (gross, net)
            }
        };

        let enforce_two_x = matches!(
            algo,
            arb_types::AlgorithmId::DerivativesFundingLifecycle
                | arb_types::AlgorithmId::CrossPerpFundingArb
                | arb_types::AlgorithmId::QuantPairMeanReversion
                | arb_types::AlgorithmId::QuantXsMomentum
        );
        if enforce_two_x && !fresh_cost.passes_conservative_net_edge_gate(scaled_net_bps) {
            return false;
        }
        if scaled_net_bps <= Decimal::ZERO || scaled_net_bps < min_req {
            return false;
        }
        opp.cost_breakdown = Some(fresh_cost);
        opp.estimated_cost_bps = fresh_total_cost.round_dp(2);
        opp.raw_spread_bps = scaled_gross_bps.round_dp(2);
        opp.factor_score_bps = scaled_net_bps.round_dp(2);
        true
    }

    /// 计算候选机会在各腿目标交易所满足最小下单名义金额（`min_notional_usd`）所需的最低可行金额下限。
    fn resolve_min_viable_notional_floor(
        &self,
        opp: &ArbitrageOpportunity,
        base_target_usd: Decimal,
        is_live: bool,
    ) -> Decimal {
        let mut floor = if is_live {
            Decimal::new(LIVE_MIN_JITTERED_NOTIONAL_USD, 0).min(base_target_usd)
        } else {
            dec!(5).min(base_target_usd)
        };
        if let Some(cat) = self.live_executor.catalog_snapshot() {
            for leg in &opp.legs {
                if let Some(spec) = cat.get(leg.exchange, &leg.symbol, leg.instrument) {
                    let leg_min = if leg.exchange == ExchangeId::Hyperliquid {
                        spec.min_notional_usd.max(dec!(10.5))
                    } else {
                        spec.min_notional_usd
                    };
                    floor = floor.max(leg_min);
                }
            }
        }
        floor
    }

    /// 在实盘模式下对单笔目标名义金额施加 `±3%` 同比例微抖动，严格夹紧在剩余配额内，并在剩余配额不足交易所最小下单金额时返回 `0` 阻断碎单拒单熔断！
    pub(super) fn apply_live_notional_micro_jitter(
        &self,
        lease: &StrategyAssignmentLease,
        opp: &ArbitrageOpportunity,
        base_target_usd: Decimal,
    ) -> Decimal {
        if base_target_usd <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let is_live = self.config_mgr.get_arc().execution_mode == ExecutionMode::Live;
        let min_floor = self.resolve_min_viable_notional_floor(opp, base_target_usd, is_live);
        let mut candidate = if is_live {
            let seed = (opp.id.as_u128() as u64) ^ (opp.detected_at_ms as u64);
            let span = (LIVE_NOTIONAL_JITTER_MAX_BPS * 2 + 1) as u64;
            let offset_bps = (seed % span) as i64 - LIVE_NOTIONAL_JITTER_MAX_BPS;
            let factor = Decimal::ONE + Decimal::new(offset_bps, 4);
            let jitter_floor = Decimal::new(LIVE_MIN_JITTERED_NOTIONAL_USD, 0).min(base_target_usd);
            let mut jittered = (base_target_usd * factor).round_dp(2).max(jitter_floor);
            if lease.stage_key == "canary_live" {
                jittered = jittered.min(Decimal::new(CANARY_LIVE_MAX_NOTIONAL_USD, 0));
            }
            jittered
        } else {
            base_target_usd
        };

        if let Some((used_usd, cap_usd)) = self.check_lease_capital_overflow(lease, candidate) {
            let remaining = (cap_usd - used_usd).max(Decimal::ZERO);
            candidate = remaining.min(base_target_usd).round_dp(2);
        }
        if candidate < min_floor {
            return Decimal::ZERO;
        }
        candidate
    }

    /// 在分片热路径执行零网络阻塞的纯内存门禁与**原子事前风控预扣**（`validate_and_reserve_opportunity_with_context`），消除入队前后的并发超卖竞态！
    pub(super) fn validate_and_reserve_fast_memory_gates(
        &self,
        opp: &ArbitrageOpportunity,
        live_tag: &str,
        matched_lease: Option<&MatchedLeaseExecContext>,
        is_lifecycle_pos: bool,
        now_ms: i64,
    ) -> Option<(Option<InflightLegsGuard>, PortfolioInflightReservationGuard)> {
        let exec_mode = self.config_mgr.get_arc().execution_mode;
        let algo = opp.resolved_algorithm();
        let is_hl_maker = exec_mode == ExecutionMode::Live
            && !opp.is_reduce_only_exit()
            && (algo.is_maker_first_hedge() || algo.is_single_leg_passive_maker())
            && opp
                .legs
                .first()
                .is_some_and(|l| l.exchange == ExchangeId::Hyperliquid);
        if is_hl_maker {
            warn!(
                instance = live_tag,
                route = %opp.route_key,
                "实盘信号被拦截：Hyperliquid 链上回报延迟高，禁止作为 Maker 被动挂单腿防逆向选择亏损"
            );
            return None;
        }
        if !opp.is_reduce_only_exit() {
            if exec_mode == ExecutionMode::Live && !self.permits_order_entry(live_tag, opp, now_ms)
            {
                self.record_instance_gate_notice(
                    live_tag,
                    "lease_or_leverage_unverified",
                    format!(
                        "{} 租约围栏未激活、永续合约未授权或独占校验未通过",
                        opp.route_key
                    ),
                    now_ms,
                );
                return None;
            }
            if opp.strategy == StrategyKind::FundingRate {
                let max_open = self
                    .config_mgr
                    .get_arc()
                    .strategies
                    .funding
                    .max_open_positions;
                if self.position_mgr.funding_open_count() >= max_open {
                    self.record_instance_gate_notice(
                        live_tag,
                        "funding_max_open_positions",
                        format!("资金费率同时持仓数已达上限 {}", max_open),
                        now_ms,
                    );
                    return None;
                }
            }
            let has_live_exchange_pos = exec_mode == ExecutionMode::Live
                && opp.legs.iter().any(|l| {
                    l.instrument == InstrumentType::Perp
                        && !self.portfolio.perp_position(l.exchange, &l.symbol).is_zero()
                });
            if is_lifecycle_pos
                && (self.position_mgr.has_open_opportunity_position(opp) || has_live_exchange_pos)
            {
                return None;
            }
            if self.quant_engine.is_adverse_for_arbitrage(opp, now_ms) {
                self.record_instance_gate_notice(
                    live_tag,
                    "toxic_flow_guarded",
                    "GBDT 毒流保护判定当前盘口处于逆向急变行情，暂缓吃单",
                    now_ms,
                );
                return None;
            }
        }

        let scoped_accounts = self.resolve_scoped_accounts_for_opp(live_tag, opp);
        let ctx = match matched_lease {
            Some(m) => LeaseRiskValidationContext {
                instance_id: Some(m.instance_id.as_str()),
                allocated_capital_usd: m.allocated_capital_usd,
                current_instance_exposure_usd: m.confirmed_instance_exposure_usd,
                target_leverage: (m.target_leverage > Decimal::ZERO).then_some(m.target_leverage),
                scoped_accounts: (!scoped_accounts.is_empty()).then_some(&scoped_accounts),
            },
            None => LeaseRiskValidationContext {
                instance_id: None,
                allocated_capital_usd: Decimal::ZERO,
                current_instance_exposure_usd: Decimal::ZERO,
                target_leverage: None,
                scoped_accounts: (!scoped_accounts.is_empty()).then_some(&scoped_accounts),
            },
        };
        match self.risk_engine.validate_and_reserve_opportunity_with_context(
            opp,
            &self.store,
            &self.portfolio,
            ctx,
            now_ms,
        ) {
            Ok(guards) => Some(guards),
            Err(reason) => {
                self.record_risk_rejection_notice(live_tag, &reason, now_ms);
                warn!(instance = live_tag, route = %opp.route_key, reason = %reason, "实盘信号被原子事前风控门禁拦截");
                None
            }
        }
    }

    /// 将风控引擎拒绝原因分类记录为策略门禁诊断。
    pub(super) fn record_risk_rejection_notice(
        &self,
        live_tag: &str,
        reason: &crate::risk::RiskRejectionReason,
        now_ms: i64,
    ) {
        use crate::risk::RiskRejectionReason;
        match reason {
            RiskRejectionReason::RouteInCooldown(_) => {}
            RiskRejectionReason::ExchangeAntiBanShield {
                exchange,
                symbol,
                rule,
                detail,
            } => {
                self.record_instance_gate_notice(
                    live_tag,
                    "anti_ban_shield",
                    format!("防封号风控保护 [{}] {} {}: {}", rule, exchange, symbol, detail),
                    now_ms,
                );
            }
            RiskRejectionReason::VenueIsolated(msg) => {
                self.record_instance_gate_notice(
                    live_tag,
                    "venue_isolated",
                    format!("关联交易所处于风控隔离或鉴权冷却: {}", msg),
                    now_ms,
                );
            }
            RiskRejectionReason::CircuitBreakerTripped(msg) => {
                self.record_instance_gate_notice(
                    live_tag,
                    "circuit_breaker",
                    format!("节点风控熔断已触发: {}", msg),
                    now_ms,
                );
            }
            other => {
                self.record_instance_gate_notice(
                    live_tag,
                    "risk_rejected",
                    other.to_string(),
                    now_ms,
                );
            }
        }
    }

    /// 汇总实盘执行回报，处理 `[PAUSE_STRATEGY_ALERT]` 紧急策略熔断暂停、登记真实杠杆与子账户持仓并入队遥测发件箱。
    pub(super) fn record_executed_opportunity_outcome(
        &self,
        opp: &ArbitrageOpportunity,
        mut report: ExecutionReport,
        matched_live_id: Option<&str>,
        is_lifecycle_pos: bool,
        entry_ctx: PositionEntryContext,
    ) {
        if report.execution_instance_id.is_none() {
            report.execution_instance_id = matched_live_id.map(str::to_string);
        }
        if report.notes.contains("[PAUSE_STRATEGY_ALERT]") {
            if let Some(inst_id) = matched_live_id {
                self.pause_instance_new_orders(inst_id);
                self.record_instance_gate_notice(
                    inst_id,
                    "emergency_collar_unfilled_paused",
                    report.notes.clone(),
                    report.timestamp_ms,
                );
            }
        }
        match report.status {
            ExecutionStatus::Filled => {
                self.fills_total.fetch_add(1, Ordering::Relaxed);
                *self.realized_pnl_usd.write() += report.realized_pnl_usd;
                if let Some(inst_id) = matched_live_id {
                    self.record_lease_window_pnl(inst_id, report.realized_pnl_usd);
                    if !report.notes.contains("[PAUSE_STRATEGY_ALERT]") {
                        self.instance_gate_notices.write().remove(inst_id);
                    }
                }
                if opp.is_reduce_only_exit() {
                    self.position_mgr
                        .apply_worker_funding_close(&report, &self.store);
                } else {
                    let filled_legs: Vec<crate::types::PlannedLeg> = report
                        .leg_results
                        .iter()
                        .filter(|l| l.success && !l.is_rollback && l.filled_qty > Decimal::ZERO)
                        .map(|l| crate::types::PlannedLeg {
                            leg_index: l.leg_index,
                            exchange: l.exchange,
                            symbol: l.symbol.clone(),
                            instrument: l.instrument,
                            side: l.side,
                            expected_price: l.avg_fill_price,
                            quantity: l.filled_qty,
                            client_order_id: None,
                            reduce_only: false,
                        })
                        .collect();
                    let rt_fees_bps = opp
                        .cost_breakdown
                        .map(|c| c.explicit_fee_bps())
                        .or_else(|| {
                            (report.notional_usd > Decimal::ZERO).then(|| {
                                (report.total_fees_usd / report.notional_usd) * dec!(20000)
                            })
                        })
                        .unwrap_or(opp.estimated_cost_bps);
                    self.quant_engine.record_filled_execution_for_paper(
                        opp,
                        filled_legs,
                        rust_decimal::prelude::ToPrimitive::to_f64(&rt_fees_bps).unwrap_or(8.0),
                        report.timestamp_ms,
                    );
                    if is_lifecycle_pos {
                        self.position_mgr.record_hedged_opportunity_entry_with_context(
                            opp,
                            &report,
                            &self.store,
                            entry_ctx,
                        );
                    }
                }
            }
            ExecutionStatus::RolledBack | ExecutionStatus::RollbackFailed => {
                self.rollbacks_total.fetch_add(1, Ordering::Relaxed);
                *self.realized_pnl_usd.write() += report.realized_pnl_usd;
                if let Some(inst_id) = matched_live_id {
                    self.record_lease_window_pnl(inst_id, report.realized_pnl_usd);
                }
            }
            ExecutionStatus::RejectedByRisk => {}
        }
        if report.status != ExecutionStatus::RejectedByRisk {
            self.oms.record_execution_attribution(&report);
            self.outbox.enqueue_execution(report, matched_live_id);
        }
    }

    /// 基于 `AlgorithmId` 穷尽生命周期映射判断候选机会是否属于需要纳入 `PositionManager` 自动退出的头寸型策略（P0 #1）。
    pub(super) fn is_lifecycle_opportunity(opp: &ArbitrageOpportunity) -> bool {
        !opp.is_reduce_only_exit()
            && opp.effective_position_lifecycle() != crate::types::PositionLifecycle::None
    }

    /// 汇总对冲持仓自动平仓回报。
    pub fn record_closed_position_outcome(
        &self,
        closed: &crate::positions::HedgedPosition,
        mut report: ExecutionReport,
    ) {
        let matched_id = report
            .execution_instance_id
            .clone()
            .or_else(|| self.resolve_hedged_position_instance_id(closed));
        report.execution_instance_id = matched_id.clone();
        self.fills_total.fetch_add(1, Ordering::Relaxed);
        *self.realized_pnl_usd.write() += report.realized_pnl_usd;
        if let Some(inst_id) = matched_id.as_deref() {
            self.record_lease_window_pnl(inst_id, report.realized_pnl_usd);
            if report.summary.contains("[STOP_LOSS]") {
                let until_ms = report.timestamp_ms.saturating_add(DIRECTIONAL_STOP_LOSS_COOLDOWN_MS);
                if self.directional_stop_cooldowns.len() >= 256 {
                    self.directional_stop_cooldowns
                        .retain(|_, v| *v > report.timestamp_ms);
                }
                for leg in &report.leg_results {
                    self.directional_stop_cooldowns.insert(
                        (inst_id.to_string(), leg.symbol.to_ascii_uppercase()),
                        until_ms,
                    );
                }
            }
        }
        self.oms.record_execution_attribution(&report);
        self.outbox.enqueue_execution(report, matched_id.as_deref());
    }

    /// 汇总单腿方向型量化实盘持仓三屏障自动平仓回报。
    pub fn record_closed_directional_outcome(&self, report: ExecutionReport) {
        let matched_id = report.execution_instance_id.clone();
        self.fills_total.fetch_add(1, Ordering::Relaxed);
        *self.realized_pnl_usd.write() += report.realized_pnl_usd;
        if let Some(inst_id) = matched_id.as_deref() {
            self.record_lease_window_pnl(inst_id, report.realized_pnl_usd);
            if report.summary.contains("[STOP_LOSS]") {
                let until_ms = report.timestamp_ms.saturating_add(DIRECTIONAL_STOP_LOSS_COOLDOWN_MS);
                if self.directional_stop_cooldowns.len() >= 256 {
                    self.directional_stop_cooldowns
                        .retain(|_, v| *v > report.timestamp_ms);
                }
                for leg in &report.leg_results {
                    self.directional_stop_cooldowns.insert(
                        (inst_id.to_string(), leg.symbol.to_ascii_uppercase()),
                        until_ms,
                    );
                }
            }
        }
        self.oms.record_execution_attribution(&report);
        self.outbox.enqueue_execution(report, matched_id.as_deref());
    }

    /// 校验该策略实例的任一交易对是否仍处于 `[STOP_LOSS]` 止损后冷却期（仅作用于新开仓入口，不阻断逃生平仓）。
    pub(super) fn is_in_directional_stop_loss_cooldown(
        &self,
        instance_id: &str,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
    ) -> bool {
        if instance_id == "unleased" || self.directional_stop_cooldowns.is_empty() {
            return false;
        }
        opp.legs.iter().any(|leg| {
            let key = (instance_id.to_string(), leg.symbol.to_ascii_uppercase());
            self.directional_stop_cooldowns
                .get(&key)
                .is_some_and(|until| *until.value() > now_ms)
        })
    }

    /// 为重启后从交易所实仓恢复的对冲持仓匹配本节点承载的对应实盘策略实例 ID。
    pub(super) fn resolve_hedged_position_instance_id(
        &self,
        closed: &crate::positions::HedgedPosition,
    ) -> Option<String> {
        let expected_archetype = match closed.position_archetype.as_str() {
            "cross_perp_funding" => "cross_perp_funding_arb",
            "spot_perp_funding" => "spot_perp_funding",
            "perp_basis_mr" => "perp_basis_mean_reversion",
            "lead_basis_mr" => "lead_lag_maker_basis_mr",
            "perp_spatial_taker" => "perp_spatial_taker",
            "spatial_maker_taker" => "spatial_maker_taker",
            "dislocation_hedged" => "dislocation_wick_sniper",
            _ => return None,
        };
        let short_ex = closed.short_venue();
        let guard = self.leased_instances.load();
        let leases = guard.as_ref()?;
        leases
            .iter()
            .find(|l| {
                let is_live = l.stage_key == "production_live" || l.stage_key == "canary_live";
                let ex_ok = l.allowed_exchanges.is_empty()
                    || (l.allowed_exchanges.contains(&closed.exchange)
                        && l.allowed_exchanges.contains(&short_ex));
                let sym_ok = l.symbols.is_empty()
                    || l.symbols
                        .iter()
                        .any(|s| s.eq_ignore_ascii_case(&closed.symbol));
                is_live && l.archetype_key == expected_archetype && ex_ok && sym_ok
            })
            .map(|l| l.instance_id.clone())
    }
}

struct CompletionDropGuard(Option<oneshot::Sender<()>>);

impl Drop for CompletionDropGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

fn scopeguard_oneshot(tx: Option<oneshot::Sender<()>>) -> CompletionDropGuard {
    CompletionDropGuard(tx)
}

/// 生成全平台（含 OKX 纯 ASCII 字母数字 `<= 32` 字符硬规范）兼容的幂等 `client_order_id`。
fn assign_deterministic_client_order_ids(opp: &mut ArbitrageOpportunity) {
    let short_id = &opp.id.simple().to_string()[..18];
    for (idx, leg) in opp.legs.iter_mut().enumerate() {
        if leg.client_order_id.is_none() {
            leg.client_order_id = Some(format!("arb{}{}", idx % 10, short_id));
        }
    }
}

#[cfg(test)]
mod stop_loss_cooldown_tests {
    use super::*;
    use crate::types::{
        ExecutionReport, ExecutionStatus, InstrumentType, LegExecutionResult, PlannedLeg, Side,
        StrategyKind,
    };

    #[test]
    fn stop_loss_close_blocks_same_instance_symbol_reentry_for_300s_only() {
        let node = WorkerExecutionNode::new(ConfigManager::new(
            crate::config::SystemConfig::default(),
            None,
        ));
        let close_ts = 1_760_000_000_000i64;
        let stop_report = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            opportunity_id: Uuid::new_v4(),
            round_trip_id: Uuid::new_v4(),
            execution_role: arb_types::ExecutionRole::Exit,
            cost_model_version: None,
            strategy: StrategyKind::Dislocation,
            status: ExecutionStatus::Filled,
            summary: "ARB/USDT Directional Unwind [STOP_LOSS] Sell Binance".to_string(),
            notional_usd: dec!(25),
            calibrated_ev_usd: None,
            realized_pnl_usd: dec!(-0.05),
            total_fees_usd: dec!(0.01),
            leg_results: vec![LegExecutionResult {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "ARB/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                requested_qty: dec!(250),
                filled_qty: dec!(250),
                avg_fill_price: dec!(0.1),
                fee_usd: dec!(0.01),
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: false,
                certainty: crate::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("ord-sl".to_string()),
                error: None,
                latency_us: 1000,
                execution_microstructure: None,
            }],
            rollback_results: vec![],
            total_latency_us: 1000,
            timestamp_ms: close_ts,
            notes: String::new(),
            execution_instance_id: Some("live-bb-fade".to_string()),
        };
        node.record_closed_directional_outcome(stop_report);

        let mk_opp = |sym: &str| ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            detected_at_ms: close_ts + 30_000,
            strategy: StrategyKind::Dislocation,
            algorithm: crate::types::AlgorithmId::QuantBollingerLimitFade,
            route_key: format!("quant_bb_fade:{sym}:long:binance"),
            summary: String::new(),
            raw_spread_bps: dec!(12),
            estimated_cost_bps: dec!(4),
            factor_score_bps: dec!(8),
            edge_estimate: None,
            notional_usd: dec!(25),
            annualized_yield_pct: None,
            legs: vec![PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: sym.to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(0.1),
                quantity: dec!(250),
                client_order_id: None,
                reduce_only: false,
            }],
            intent_kind: crate::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };

        let arb_opp = mk_opp("ARB/USDT");
        let sol_opp = mk_opp("SOL/USDT");
        assert!(node.is_in_directional_stop_loss_cooldown(
            "live-bb-fade",
            &arb_opp,
            close_ts + 30_000
        ));
        assert!(!node.is_in_directional_stop_loss_cooldown(
            "live-bb-fade",
            &sol_opp,
            close_ts + 30_000
        ));
        assert!(!node.is_in_directional_stop_loss_cooldown(
            "other-inst",
            &arb_opp,
            close_ts + 30_000
        ));
        assert!(!node.is_in_directional_stop_loss_cooldown(
            "live-bb-fade",
            &arb_opp,
            close_ts + DIRECTIONAL_STOP_LOSS_COOLDOWN_MS + 1
        ));
    }
}
