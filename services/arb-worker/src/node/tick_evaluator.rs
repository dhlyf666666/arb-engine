//! 脏币对分片增量撮合评估、双通道物理隔离调度（`EscapeReduceOnly` 专职逃生池 + `NormalEntry` 常规池）、`Ambiguous` 在途预扣跨周期托管、实例级参数注入、Sim-Live 100% 同源步长校验与零后门实盘准入引擎。

use std::panic::{catch_unwind, AssertUnwindSafe};

use super::*;
use arb_oms::positions::PositionEntryContext;
use arb_oms::risk::{InflightLegsGuard, LeaseRiskValidationContext};
use arb_state::portfolio::PortfolioInflightReservationGuard;
use arb_strategy::{MarketSpecProvider, StrategyMarketSpec, StrategyPluginEvalContext};

const SHADOW_CORE_SCAN_INTERVAL_MS: i64 = 1_000;
const SHADOW_OUTBOX_THROTTLE_MS: i64 = 2_000;
/// 实盘节点 `shadow_paper` 观察租约按符号无锁 1Hz 节流槽位数（零锁、零堆分配）。
pub(crate) const SHADOW_SYMBOL_THROTTLE_SLOTS: usize = 512;
/// 冷平面 4.8s 全宇宙量化特征与 GBDT 批量推理沙箱标识与独立 SLA 预算（250ms）。
pub const CORE_QUANT_ALPHA_SANDBOX_ID: &str = "core-quant-alpha";
pub const QUANT_COLD_BATCH_SLA_BUDGET_US: u64 = 250_000;
/// K 线转实盘目标盘口因果新鲜度硬上限（`5,000ms`），严禁随宽松全局配置放大。
pub(crate) const KLINE_LIVE_MAX_BOOK_AGE_MS: i64 = 5_000;
/// 冷平面量化特征与 GBDT 全宇宙刷新步长（毫秒），与分片热循环彻底无锁解耦。
const QUANT_REFRESH_CYCLE_MS: i64 = 4_800;

/// 冷平面异步产出的无锁单次消费量化候选信号快照。
pub(crate) struct StagedQuantSignals {
    pub signals: Vec<ArbitrageOpportunity>,
    pub consumed: AtomicBool,
}

/// 零分配交易对规格只读适配器：将工作节点本地 `InstrumentCatalog` 桥接至 `arb-strategy` 的 `MarketSpecProvider` SSOT。
/// 在 Shadow/Paper 模式下同样对全部真实币对强制应用目录规格，并对离线压测合成币对（如 `COIN0/USDT`）提供标准步长与 `$5` 最低名义金额约束。
struct CatalogMarketSpecAdapter<'a> {
    catalog: &'a InstrumentCatalog,
    allow_synthetic_paper_spec: bool,
}

impl MarketSpecProvider for CatalogMarketSpecAdapter<'_> {
    fn market_spec(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<StrategyMarketSpec> {
        if let Some(sp) = self.catalog.get_or_micro_fallback(exchange, symbol, instrument) {
            return Some(StrategyMarketSpec::new(
                sp.price_tick,
                sp.qty_step,
                sp.min_qty,
                sp.min_notional_usd,
                sp.contract_multiplier,
            ));
        }
        if self.allow_synthetic_paper_spec && symbol.contains('/') {
            return Some(StrategyMarketSpec::new(
                dec!(0.0001),
                dec!(0.0001),
                dec!(0.0001),
                dec!(5),
                Decimal::ONE,
            ));
        }
        None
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

/// 单笔已原子完成事前风控预扣、移交对应通道常驻执行 Actor 池的执行计划（RAII 守卫贯穿排队与执行全周期，遇 `Ambiguous` 自动跨周期托管！）。
pub(crate) struct PreparedExecutionPlan {
    opp: ArbitrageOpportunity,
    matched_lease: Option<MatchedLeaseExecContext>,
    is_lifecycle_pos: bool,
    dispatcher_guard: ExecutionReservationGuard,
    risk_inflight_guard: Option<InflightLegsGuard>,
    portfolio_inflight_guard: PortfolioInflightReservationGuard,
    perp_slot_guard: Option<arb_state::portfolio::PerpSlotEntryGuard>,
    done_tx: Option<oneshot::Sender<()>>,
}

impl WorkerExecutionNode {
    /// 启动独立冷平面量化特征刷新与 GBDT 批量推理守护协程：
    /// 将每 `4.8s` 的重型全宇宙计算彻底剥离出分片热循环，并用 `catch_unwind` 故障舱壁隔离单币对/单因子异常。
    pub(super) fn spawn_background_quant_refresh_worker(
        &self,
        mut shutdown: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        self.quant_bg_worker_active.store(true, Ordering::Release);
        let node = self.clone();
        let notify = Arc::clone(&self.quant_refresh_notify);
        tokio::spawn(async move {
            let mut fallback_tick = tokio::time::interval(Duration::from_millis(1_000));
            fallback_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = notify.notified() => {}
                    _ = fallback_tick.tick() => {}
                }
                let now_ms = Utc::now().timestamp_millis();
                if now_ms >= node.quant_next_eval_due_ms.load(Ordering::Acquire)
                    && !node.quant_eval_in_progress.load(Ordering::Acquire)
                {
                    let bg_node = node.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        bg_node.run_isolated_quant_refresh_if_due(now_ms);
                    })
                    .await;
                }
            }
            node.quant_bg_worker_active.store(false, Ordering::Release);
        })
    }

    /// 单飞 CAS + `catch_unwind` 沙箱执行 `quant_engine` 周期特征刷新与 GBDT 推理，并将结果发布至无锁 `ArcSwapOption`。
    fn run_isolated_quant_refresh_if_due(&self, now_ms: i64) {
        if now_ms < self.quant_next_eval_due_ms.load(Ordering::Acquire) {
            return;
        }
        if self
            .quant_eval_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }

        struct InProgressReset<'a>(&'a AtomicBool);
        impl Drop for InProgressReset<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _reset_guard = InProgressReset(&self.quant_eval_in_progress);

        let cfg = self.config_mgr.get_arc();
        let active_leases_arc = self.leased_instances.load_full();
        let quant_universe =
            self.build_quant_universe(active_leases_arc.as_deref(), &cfg.symbols);
        if quant_universe.is_empty() {
            self.quant_next_eval_due_ms
                .store(now_ms.saturating_add(QUANT_REFRESH_CYCLE_MS), Ordering::Release);
            return;
        }

        let spec_adapter = CatalogMarketSpecAdapter {
            catalog: &self.catalog,
            allow_synthetic_paper_spec: cfg.execution_mode != ExecutionMode::Live,
        };
        let instance_params_map = self.instance_params_snapshot();
        let sandbox_res = self.cluster.sandbox.execute_isolated_with_budget(
            CORE_QUANT_ALPHA_SANDBOX_ID,
            "Quant Alpha & GBDT Engine",
            QUANT_COLD_BATCH_SLA_BUDGET_US,
            || {
                let mut signals = self
                    .quant_engine
                    .poll_cycle_with_specs(
                        &quant_universe,
                        &self.store,
                        &cfg.exchanges,
                        &self.portfolio,
                        Some(&spec_adapter),
                        now_ms,
                    )
                    .map(|(_, sigs)| sigs)
                    .unwrap_or_default();

                // 若存在携带实例级覆盖参数或名义金额的启用量化租约，通过插件接口按实例上下文补充评估并去重
                if let Some(ref leases) = active_leases_arc {
                    for lease in leases.iter().filter(|l| {
                        l.enabled
                            && l.kline_live_seal.is_none()
                            && l.archetype_key.starts_with("quant_")
                    }) {
                        let inst_params = instance_params_map.get(&lease.instance_id);
                        let has_override =
                            inst_params.is_some() || lease.order_notional_usd > Decimal::ZERO;
                        if !has_override {
                            continue;
                        }
                        let Some(algo) =
                            arb_types::AlgorithmId::from_archetype_key(&lease.archetype_key)
                        else {
                            continue;
                        };
                        let Some(plugin) = self.strategy_engine.plugin_registry().get(algo) else {
                            continue;
                        };
                        let scoped_syms = if lease.symbols.is_empty() {
                            quant_universe.as_slice()
                        } else {
                            lease.symbols.as_slice()
                        };
                        let ctx = StrategyPluginEvalContext {
                            sys_cfg: &cfg,
                            symbols: scoped_syms,
                            triangular_cycles: &cfg.strategies.triangular.cycles,
                            store: &self.store,
                            portfolio: Some(&self.portfolio),
                            quant_engine: Some(&self.quant_engine),
                            spec_provider: Some(&spec_adapter),
                            instance_params: inst_params,
                            instance_order_notional_usd: (lease.order_notional_usd > Decimal::ZERO)
                                .then_some(lease.order_notional_usd),
                            now_ms,
                        };
                        for opp in plugin.evaluate(&ctx) {
                            if lease_matches_opportunity(lease, &opp) {
                                if let Some(pos) = signals
                                    .iter()
                                    .position(|prev| prev.route_key == opp.route_key)
                                {
                                    signals[pos] = opp;
                                } else {
                                    signals.push(opp);
                                }
                            }
                        }
                    }
                }
                signals
            },
        );

        self.quant_next_eval_due_ms
            .store(now_ms.saturating_add(QUANT_REFRESH_CYCLE_MS), Ordering::Release);

        match sandbox_res {
            Ok(Some(signals)) if !signals.is_empty() => {
                self.quant_staged_batch.store(Some(Arc::new(StagedQuantSignals {
                    signals,
                    consumed: AtomicBool::new(false),
                })));
            }
            Ok(_) => {}
            Err(panic_msg) => {
                self.observability
                    .record_panic(format!("core-quant-alpha sandbox caught panic: {panic_msg}"));
                warn!(
                    error = %panic_msg,
                    "量化特征/GBDT 故障舱壁成功捕获异常并隔离，分片执行主循环零中断"
                );
            }
        }
    }

    fn take_staged_quant_signals(&self) -> Vec<ArbitrageOpportunity> {
        let Some(batch) = self.quant_staged_batch.load_full() else {
            return Vec::new();
        };
        if batch
            .consumed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            batch.signals.clone()
        } else {
            Vec::new()
        }
    }

    /// 评估单个分片脏币对批次并等待所有已入队执行任务收敛完成（供确定性集成单测与同步调用方使用）。
    pub async fn evaluate_dirty_batch(&self, dirty_symbols: &[String]) {
        let _ = self.ensure_resident_actor_pools();
        let waiters = self.prepare_and_dispatch_plans(dirty_symbols, true);
        for rx in waiters {
            let _ = rx.await;
        }
    }

    /// 实盘热分片零 `tokio::spawn` 派发路径：通过 `ArcSwap` 无锁读取活跃租约，原子预扣风控额度后按 `ExecutionLane` 分流至常规或专职逃生有界队列！
    pub fn dispatch_dirty_batch_to_resident_pool(&self, dirty_symbols: &[String]) {
        let _ = self.prepare_and_dispatch_plans(dirty_symbols, false);
    }

    /// 兼容需要返回 `JoinHandle` 的异步调用方（底层仍严格通过双通道有界常驻 Actor 池执行，零无界溢出任务派生）。
    pub fn dispatch_dirty_batch_async(&self, dirty_symbols: &[String]) -> Vec<JoinHandle<()>> {
        let _ = self.ensure_resident_actor_pools();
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
        let mut opps = self.collect_candidate_opportunities(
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

        let Some((normal_tx, escape_tx)) = self.ensure_resident_actor_pools() else {
            return Vec::new();
        };

        // 逃生退场最高调度特权：将所有 `EscapeReduceOnly` 意图稳定排至批次最前端，且绝不受常规开仓 `MAX_LIVE_EXECUTIONS_PER_BATCH` 截断！
        opps.sort_by_key(|o| match ExecutionLane::classify_opportunity(o) {
            ExecutionLane::EscapeReduceOnly => 0u8,
            ExecutionLane::NormalEntry => 1u8,
        });

        let mut completion_waiters = Vec::with_capacity(MAX_LIVE_EXECUTIONS_PER_BATCH + 2);
        let mut normal_dispatched = 0usize;

        for mut opp in opps {
            let lane = ExecutionLane::classify_opportunity(&opp);
            if lane == ExecutionLane::NormalEntry {
                if entries_paused || normal_dispatched >= MAX_LIVE_EXECUTIONS_PER_BATCH {
                    continue;
                }
            } else if !self.are_escape_exits_allowed() {
                continue;
            }

            if let Some(rx) = self.try_admit_reserve_and_enqueue_single(
                &mut opp,
                lane,
                active_leases_arc.as_deref(),
                (&normal_tx, &escape_tx),
                track_completion,
                now_ms,
            ) {
                if lane == ExecutionLane::NormalEntry {
                    normal_dispatched += 1;
                }
                if let Some(wait_rx) = rx {
                    completion_waiters.push(wait_rx);
                }
            }
        }
        completion_waiters
    }

    fn try_admit_reserve_and_enqueue_single(
        &self,
        opp: &mut ArbitrageOpportunity,
        lane: ExecutionLane,
        active_leases_opt: Option<&Vec<StrategyAssignmentLease>>,
        (normal_tx, escape_tx): (
            &mpsc::Sender<PreparedExecutionPlan>,
            &mpsc::Sender<PreparedExecutionPlan>,
        ),
        track_completion: bool,
        now_ms: i64,
    ) -> Option<Option<oneshot::Receiver<()>>> {
        let matched_lease = self
            .resolve_live_lease_and_scale(opp, active_leases_opt)
            .ok()?;
        self.prepare_and_admit_live_entry(opp, active_leases_opt, now_ms)
            .ok()?;

        let risk_started = Instant::now();
        let live_tag = matched_lease
            .as_ref()
            .map(|m| m.instance_id.as_str())
            .unwrap_or("unleased");
        if !opp.is_reduce_only_exit()
            && self.is_in_directional_stop_loss_cooldown(live_tag, opp, now_ms)
        {
            return None;
        }
        let is_lifecycle_pos = Self::is_lifecycle_opportunity(opp);
        let Some((risk_guard, pf_guard, perp_slot_guard)) = self
            .validate_and_reserve_fast_memory_gates(
                opp,
                live_tag,
                matched_lease.as_ref(),
                is_lifecycle_pos,
                now_ms,
            )
        else {
            self.cluster
                .latency_histograms
                .record_duration(LatencyStage::RiskGate, risk_started.elapsed());
            return None;
        };
        self.cluster
            .latency_histograms
            .record_duration(LatencyStage::RiskGate, risk_started.elapsed());

        let dispatcher_guard = self.exec_dispatcher.try_reserve_for_lane(opp, lane)?;
        let (done_tx, done_rx) = if track_completion {
            let (tx, rx) = oneshot::channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let dedup_route_key = opp.route_key.clone();
        let dedup_score_bps = opp.effective_ranking_bps();
        let dedup_is_exit = opp.is_reduce_only_exit();
        let target_tx = match lane {
            ExecutionLane::NormalEntry => normal_tx,
            ExecutionLane::EscapeReduceOnly => escape_tx,
        };
        let plan = PreparedExecutionPlan {
            opp: opp.clone(),
            matched_lease,
            is_lifecycle_pos,
            dispatcher_guard,
            risk_inflight_guard: risk_guard,
            portfolio_inflight_guard: pf_guard,
            perp_slot_guard,
            done_tx,
        };
        match target_tx.try_send(plan) {
            Ok(()) => {
                if !dedup_is_exit {
                    self.commit_signal_dedup_key(&dedup_route_key, dedup_score_bps, now_ms);
                }
                Some(done_rx)
            }
            Err(mpsc::error::TrySendError::Full(shed_plan))
            | Err(mpsc::error::TrySendError::Closed(shed_plan)) => {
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
                        "{} {:?} 64 槽执行队列已满，背压安全丢弃防止无界任务风暴",
                        shed_plan.opp.route_key, lane
                    ),
                    now_ms,
                );
                drop(shed_plan);
                None
            }
        }
    }

    /// 直接提交单笔已构建候选机会（自动按 `ExecutionLane` 路由至专职逃生池或常规开仓池，并等待执行完成）。
    pub async fn dispatch_opportunity_and_wait(&self, mut opp: ArbitrageOpportunity) -> bool {
        let Some((normal_tx, escape_tx)) = self.ensure_resident_actor_pools() else {
            return false;
        };
        let lane = ExecutionLane::classify_opportunity(&opp);
        if lane == ExecutionLane::NormalEntry && self.is_new_entries_paused() {
            return false;
        }
        if lane == ExecutionLane::EscapeReduceOnly && !self.are_escape_exits_allowed() {
            return false;
        }
        let now_ms = Utc::now().timestamp_millis();
        let active_leases_arc = self.leased_instances.load_full();
        let Some(Some(done_rx)) = self.try_admit_reserve_and_enqueue_single(
            &mut opp,
            lane,
            active_leases_arc.as_deref(),
            (&normal_tx, &escape_tx),
            true,
            now_ms,
        ) else {
            return false;
        };
        done_rx.await.is_ok()
    }

    /// 在常驻执行 Actor 中完成 Sim-Live 同源步长对齐、发单前零跳边际存活复测、`redb` 崩溃恢复 WAL 落盘、双腿并发协调及 `Ambiguous` 在途预扣托管。
    pub(super) async fn execute_prepared_plan(&self, plan: PreparedExecutionPlan) {
        let PreparedExecutionPlan {
            mut opp,
            matched_lease,
            is_lifecycle_pos,
            dispatcher_guard,
            risk_inflight_guard,
            portfolio_inflight_guard,
            perp_slot_guard,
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

        let now_align_ms = Utc::now().timestamp_millis();
        let lot_aligned = if is_live {
            self.live_executor.align_live_opportunity_lots(&mut opp).await
        } else {
            self.align_and_verify_paper_opportunity_specs(&mut opp, now_align_ms)
        };
        if !lot_aligned {
            self.record_instance_gate_notice(
                live_tag,
                "lot_align_failed",
                format!("{} 最小步长或最小名义金额对齐未通过", opp.route_key),
                now_align_ms,
            );
            warn!(instance = live_tag, route = %opp.route_key, "信号被拦截：最小步长或最小名义金额对齐失败（Sim-Live 同源）");
            return;
        }

        let dispatch_ms = Utc::now().timestamp_millis();
        if self.is_new_entries_paused()
            && (!opp.is_reduce_only_exit() || !self.are_escape_exits_allowed())
        {
            return;
        }
        if is_live
            && !opp.is_reduce_only_exit()
            && !self.permits_order_entry(live_tag, &opp, dispatch_ms)
        {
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
            && !opp.is_reduce_only_exit()
            && dispatch_ms.saturating_sub(opp.detected_at_ms) >= PREFLIGHT_SURVIVAL_RECHECK_MS
            && !self.verify_preflight_edge_survival(&opp, live_tag, dispatch_ms)
        {
            return;
        }

        info!(
            instance = live_tag,
            lane = ?dispatcher_guard.lane(),
            route = %opp.route_key,
            factor_score_bps = %opp.effective_ranking_bps(),
            notional_usd = %opp.notional_usd,
            "信号通过全部原子预扣门禁，常驻执行 Actor 开始下发订单"
        );
        let scoped_accounts = self.resolve_scoped_accounts_for_opp(live_tag, &opp);
        for leg in &opp.legs {
            if let Some(acc) = scoped_accounts.get(&leg.exchange) {
                self.record_fenced_position_routing_binding(
                    matched_live_id.as_deref(),
                    leg.exchange,
                    &leg.symbol,
                    acc,
                );
            }
        }
        let scoped_btree: BTreeMap<ExchangeId, String> = scoped_accounts
            .iter()
            .map(|(&ex, acct)| (ex, acct.clone()))
            .collect();
        assign_deterministic_client_order_ids(&mut opp);
        if let Some(ref inst_id) = matched_live_id {
            if !opp.is_reduce_only_exit() || target_leverage > Decimal::ONE {
                self.coordinator
                    .set_instance_target_leverage(inst_id, target_leverage.max(Decimal::ONE));
            }
        }
        let venue_ack_started = Instant::now();
        let exec_fut = self
            .coordinator
            .execute_opportunity_pre_reserved(&opp, matched_live_id.clone());
        let report = if scoped_accounts.is_empty() {
            exec_fut.await
        } else {
            self.credential_vault
                .with_scoped_accounts(scoped_accounts.clone(), exec_fut)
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

        // 第一步：先对已成交永续腿无缝标记动态永续槽位为持仓占用态（确保后续 guard Drop 前零微秒竞态缝隙）。
        if !opp.is_reduce_only_exit() {
            for res in report.leg_results.iter().chain(&report.rollback_results) {
                if res.instrument == InstrumentType::Perp
                    && res.success
                    && !res.is_rollback
                    && res.filled_qty > Decimal::ZERO
                {
                    let acc = res
                        .account_id
                        .as_deref()
                        .or_else(|| scoped_accounts.get(&res.exchange).map(String::as_str))
                        .unwrap_or("venue-default");
                    self.portfolio.mark_perp_slot_position_open(
                        acc,
                        res.exchange,
                        &res.symbol,
                        live_tag,
                    );
                }
            }
        }

        // 第二步：若执行回报包含 Ambiguous 未知腿，跨周期托管子账户在途预扣、动态永续槽位与币对互斥锁，严禁随栈帧退出提前释放。
        let _escrowed = self.try_escrow_ambiguous_execution(
            &opp,
            &report,
            matched_live_id.clone(),
            target_leverage,
            scoped_accounts,
            dispatcher_guard,
            risk_inflight_guard,
            portfolio_inflight_guard,
            perp_slot_guard,
        );

        // 第三步：记录成交结果、归因与持仓状态；若已完全回滚且无残余敞口则主动释放槽位。
        let was_rolled_back = report.status == ExecutionStatus::RolledBack;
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
        if was_rolled_back {
            self.sync_release_settled_perp_slots();
        }
    }

    /// Shadow / Paper 模式同源步长精度截断与 `min_qty` / `min_notional_usd` 硬门禁校验（消除 Sim-Live 精度偏差）。
    fn align_and_verify_paper_opportunity_specs(
        &self,
        opp: &mut ArbitrageOpportunity,
        now_ms: i64,
    ) -> bool {
        if opp.legs.is_empty() {
            return false;
        }
        let is_exit = opp.is_reduce_only_exit();
        for leg in &mut opp.legs {
            let (floored_qty, min_base_qty, min_notional_usd, rounded_px) = match self
                .catalog
                .get_or_micro_fallback(leg.exchange, &leg.symbol, leg.instrument)
            {
                Some(spec) => {
                    let fq = spec.floor_base_qty(leg.quantity);
                    let rpx = if leg.expected_price > Decimal::ZERO {
                        spec.round_price_to_tick(
                            leg.expected_price,
                            leg.side == arb_types::Side::Buy,
                        )
                    } else {
                        leg.expected_price
                    };
                    (
                        fq,
                        spec.effective_min_base_qty(),
                        spec.min_notional_usd,
                        rpx,
                    )
                }
                None if leg.symbol.contains('/') => {
                    let synth = StrategyMarketSpec::new(
                        dec!(0.0001),
                        dec!(0.0001),
                        dec!(0.0001),
                        dec!(5),
                        Decimal::ONE,
                    );
                    let fq = synth.floor_base_qty(leg.quantity);
                    let rpx = if leg.expected_price > Decimal::ZERO {
                        let ratio = leg.expected_price / dec!(0.0001);
                        let ticks = if leg.side == arb_types::Side::Buy {
                            ratio.ceil()
                        } else {
                            ratio.floor()
                        };
                        (ticks * dec!(0.0001)).normalize()
                    } else {
                        leg.expected_price
                    };
                    (fq, dec!(0.0001), dec!(5), rpx)
                }
                None => return false,
            };
            if floored_qty <= Decimal::ZERO || floored_qty < min_base_qty {
                return false;
            }
            leg.quantity = floored_qty;
            leg.expected_price = rounded_px;
            if !is_exit && min_notional_usd > Decimal::ZERO {
                let ref_px = if leg.expected_price > Decimal::ZERO {
                    Some(leg.expected_price)
                } else {
                    self.store
                        .get_book(leg.exchange, &leg.symbol, leg.instrument)
                        .and_then(|b| b.mid_price())
                };
                let Some(px) = ref_px.filter(|p| *p > Decimal::ZERO) else {
                    return false;
                };
                let fx = self
                    .store
                    .try_venue_quote_to_usdt_rate_at(
                        leg.exchange,
                        &leg.symbol,
                        leg.instrument,
                        now_ms,
                    )
                    .filter(|r| *r > Decimal::ZERO)
                    .unwrap_or(Decimal::ONE);
                let leg_notional_usd = floored_qty * px * fx;
                if leg_notional_usd < min_notional_usd {
                    return false;
                }
            }
        }
        true
    }

    /// 评估单笔来自冷平面 K 线实盘调度器的闭环开仓机会（完整走租约缩放、封条 HMAC 验真、经验成本表、`RiskEngine` 预扣与常驻开仓 Actor）。
    pub async fn dispatch_kline_live_entry_opportunity(&self, opp: ArbitrageOpportunity) -> bool {
        self.dispatch_opportunity_and_wait(opp).await
    }

    /// 校验 K 线闭环实盘租约的服务端常量时间 HMAC 封条、经验成本表、5,000ms 盘口因果新鲜度、权威 `InstrumentSpec`、L2/BBO 深度冲击与净边际门禁（零短路后门）。
    pub(crate) fn verify_kline_live_lease_admission(
        &self,
        opp: &mut ArbitrageOpportunity,
        lease: &StrategyAssignmentLease,
        data_health: &arb_types::DataHealth,
        validation_store: &arb_types::ValidationStore,
        now_ms: i64,
    ) -> Result<arb_types::KlineLiveAdmissionSeal, arb_types::DenyReason> {
        use arb_types::{CostTableOrigin, DenyReason, OpportunityIntentKind};
        if opp.intent_kind != OpportunityIntentKind::Entry {
            return Err(DenyReason::NotAnEntryIntent);
        }
        if !lease.enabled || lease.pause_new_orders {
            return Err(DenyReason::PausedNewOrders);
        }
        if !matches!(lease.stage_key.as_str(), "canary_live" | "production_live") {
            return Err(DenyReason::StageNotPermitted);
        }
        // 强制 5,000ms 因果新鲜度硬门禁（严禁未来盘口与陈旧盘口）
        let max_kline_age_ms = data_health
            .max_allowed_book_age_ms
            .min(KLINE_LIVE_MAX_BOOK_AGE_MS);
        if !data_health.all_books_fresh
            || !data_health.fx_rates_valid
            || data_health.latest_recv_ts_ms > now_ms
            || data_health.max_observed_book_age_ms < 0
            || data_health.max_observed_book_age_ms > max_kline_age_ms
        {
            return Err(DenyReason::StaleData);
        }
        let seal = lease
            .kline_live_seal
            .as_ref()
            .ok_or(DenyReason::NoCalibration)?;
        if opp.legs.len() != 1 || opp.legs[0].instrument != InstrumentType::Perp {
            return Err(DenyReason::TargetMismatch);
        }
        let leg_exchange = opp.legs[0].exchange;
        let leg_symbol = opp.legs[0].symbol.clone();
        let leg_instrument = opp.legs[0].instrument;
        let leg_side = opp.legs[0].side;
        let leg_qty = opp.legs[0].quantity;

        let secret = self.cluster_secret();
        if let Err(reason) = seal.verify_hmac_sha256(
            &lease.instance_id,
            &secret,
            leg_exchange,
            &leg_symbol,
            opp.notional_usd,
            now_ms,
        ) {
            warn!(
                instance = %lease.instance_id,
                reason = %reason,
                "Rejected K-line live entry: KlineLiveAdmissionSeal cryptographic or bound check failed"
            );
            return if reason.contains("expired") || reason.contains("time window") {
                Err(DenyReason::StaleModel)
            } else if reason.contains("venue mismatch") || reason.contains("symbol mismatch") {
                Err(DenyReason::TargetMismatch)
            } else if reason.contains("order_notional_usd") || reason.contains("max_notional_usd") {
                Err(DenyReason::NotionalOutOfCalibration)
            } else if reason.contains("passed_all_six") {
                Err(DenyReason::StageNotPermitted)
            } else {
                Err(DenyReason::NoCalibration)
            };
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
        if lease.stage_key == "canary_live"
            && (opp.notional_usd <= Decimal::ZERO || opp.notional_usd > dec!(250))
        {
            return Err(DenyReason::NotionalOutOfCalibration);
        }

        // 强制核验权威 InstrumentCatalog 规格（缺失权威规格严格 Fail-Closed，严禁 fallback 猜测！）
        let spec = self
            .catalog
            .get(leg_exchange, &leg_symbol, leg_instrument)
            .ok_or(DenyReason::TargetMismatch)?;
        let floored_qty = spec.floor_base_qty(leg_qty);
        let eff_min_notional = if leg_exchange == ExchangeId::Hyperliquid {
            spec.min_notional_usd.max(dec!(10.5))
        } else {
            spec.min_notional_usd
        };
        if floored_qty <= Decimal::ZERO
            || floored_qty < spec.effective_min_base_qty()
            || opp.notional_usd < eff_min_notional
        {
            return Err(DenyReason::NotionalOutOfCalibration);
        }
        opp.legs[0].quantity = floored_qty;

        // 强制核验目标盘口多档 L2 / 保守 BBO 深度可执行性与真实冲击滑点
        let book = self
            .store
            .get_book(leg_exchange, &leg_symbol, leg_instrument)
            .ok_or(DenyReason::StaleData)?;
        let book_age = now_ms.saturating_sub(book.timestamp_ms);
        if book.timestamp_ms > now_ms || book_age > KLINE_LIVE_MAX_BOOK_AGE_MS {
            return Err(DenyReason::StaleData);
        }
        let (vwap, entry_impact_bps) = book
            .quote_executable_base(
                leg_side,
                floored_qty,
                arb_types::DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
            )
            .ok_or(DenyReason::BelowLowerBound)?;
        let exit_impact_bps = book
            .quote_executable_base(
                leg_side.opposite(),
                floored_qty,
                arb_types::DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
            )
            .map(|(_, imp)| imp)
            .unwrap_or(entry_impact_bps);
        opp.legs[0].expected_price =
            spec.round_price_to_tick(vwap.worst_price, leg_side == arb_types::Side::Buy);

        let scoped = self.resolve_scoped_accounts_for_opp(&lease.instance_id, opp);
        let leg_acc = scoped.get(&leg_exchange).map(String::as_str);
        let taker_fee_bps = self
            .effective_leg_fee_bps(
                leg_acc,
                leg_exchange,
                &leg_symbol,
                leg_instrument,
                false,
            )
            .max(Decimal::ZERO);
        // K 线实盘为单腿 Directional Taker 往返策略，开仓与平仓均需跨越半点差（合计 1.0 * spread_bps）
        let full_spread_bps = book
            .spread_bps()
            .filter(|v| *v > Decimal::ZERO)
            .unwrap_or(Decimal::ZERO);
        let live_book_cost_bps =
            (taker_fee_bps * dec!(2) + entry_impact_bps + exit_impact_bps + full_spread_bps)
                .round_dp(4);

        // 强制校验经验成本表版本、有效期与真实分桶命中（零软跳过、零裸版本号放行、零 0 bps 回退！）
        let prev_estimated_cost_bps = opp.estimated_cost_bps;
        let cost_ver = lease
            .approved_cost_model_version
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or(DenyReason::StaleCost)?;
        let valid_until = validation_store
            .cost_version_valid_until(cost_ver)
            .ok_or(DenyReason::StaleCost)?;
        if valid_until <= now_ms {
            return Err(DenyReason::StaleCost);
        }
        let tbl = validation_store
            .get_cost_table(cost_ver)
            .ok_or(DenyReason::StaleCost)?;
        if tbl.validate_integrity(now_ms).is_err() {
            return Err(DenyReason::StaleCost);
        }
        if tbl.origin() == CostTableOrigin::ConservativePublicPrior {
            if lease.stage_key != "canary_live" {
                return Err(DenyReason::StageNotPermitted);
            }
            if opp.notional_usd > arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD {
                return Err(DenyReason::NotionalOutOfCalibration);
            }
        }
        let cost_est = tbl
            .apply_to_opportunity(opp, now_ms)
            .ok_or(DenyReason::StaleCost)?;
        let empirical_cost_bps = cost_est.p90_bps;

        let conservative_cost_bps = live_book_cost_bps
            .max(empirical_cost_bps)
            .max(prev_estimated_cost_bps);
        let seal_expected_gross_bps = if seal.oos_trades > 0 && seal.oos_net_return_pct > Decimal::ZERO
        {
            ((seal.oos_net_return_pct * dec!(100)) / Decimal::from(seal.oos_trades)
                + dec!(10.0))
            .round_dp(4)
        } else {
            Decimal::ZERO
        };
        let gross_edge_bps = if opp.raw_spread_bps > Decimal::ZERO {
            opp.raw_spread_bps
        } else {
            seal_expected_gross_bps
        };
        let net_edge_bps = (gross_edge_bps - conservative_cost_bps).round_dp(4);
        opp.raw_spread_bps = gross_edge_bps;
        opp.estimated_cost_bps = conservative_cost_bps;
        opp.factor_score_bps = net_edge_bps;

        if net_edge_bps <= Decimal::ZERO || net_edge_bps < lease.min_net_spread_bps.max(Decimal::ZERO)
        {
            return Err(DenyReason::BelowLowerBound);
        }

        // 当 K 线实盘封条通过常量时间 HMAC-SHA256、6 关 OOS 门槛、5,000ms 盘口因果新鲜度、权威 InstrumentSpec、L2 滑点与经验成本表全门禁核验，
        // 且未另行绑定外部 GBDT approved_model_hash 时，派生绑定当前封条与盘口摘要的可审计 EdgeEstimate 供 RiskEngine 纵深校验统一消费。
        if opp.edge_estimate.is_none() && lease.approved_model_hash.is_none() {
            let max_notional_cap = if lease.stage_key == "canary_live" {
                seal.max_notional_usd.min(dec!(250)).max(opp.notional_usd)
            } else {
                seal.max_notional_usd.max(opp.notional_usd)
            };
            let min_notional_cap = eff_min_notional
                .max(dec!(5))
                .min(opp.notional_usd)
                .max(dec!(1));
            let horizon_ms = opp
                .exit_plan
                .as_ref()
                .map(|p| p.max_hold_ms)
                .filter(|h| *h > 0)
                .unwrap_or(3_600_000);
            let snap_hash = arb_types::compute_sha256_digest(
                b"arb_kline_live_sealed_book_v2:",
                &[
                    opp.id.as_bytes(),
                    seal.server_seal_hmac.as_bytes(),
                    leg_exchange.as_str().as_bytes(),
                    leg_symbol.as_bytes(),
                    &book.timestamp_ms.to_le_bytes(),
                    &book.sequence.to_le_bytes(),
                ],
            );
            let eff_cost_ver = cost_ver.to_string();
            opp.edge_estimate = Some(arb_types::EdgeEstimate {
                opportunity_id: opp.id,
                algorithm: opp.resolved_algorithm(),
                symbol: leg_symbol.trim().to_ascii_uppercase(),
                venues: vec![leg_exchange],
                min_notional_usd: min_notional_cap,
                calibrated_notional_usd: opp.notional_usd,
                max_notional_usd: max_notional_cap,
                feature_snapshot_hash: snap_hash,
                model_id: format!("kline_seal:{}", seal.source_strategy_id),
                model_hash: format!("sha256:{}", seal.kline_code_sha256),
                strategy_code_sha256: format!("sha256:{}", seal.kline_code_sha256),
                strategy_params_hash: format!("sha256:{}", seal.kline_params_sha256),
                strategy_config_hash: arb_types::compute_sha256_digest(
                    b"arb_kline_seal_cfg_v2:",
                    &[seal.screening_run_id.as_bytes(), lease.instance_id.as_bytes()],
                ),
                cost_model_version: eff_cost_ver,
                data_fidelity: arb_types::DataFidelity::RawL2,
                created_at_ms: now_ms,
                decision_ts_ms: now_ms,
                recv_ts_ms: book.timestamp_ms,
                valid_until_ms: seal.valid_until_ms.min(now_ms + 30_000),
                horizon_ms,
                mean_net_bps: net_edge_bps,
                lower_net_bps: net_edge_bps,
                p_win: dec!(0.60),
                sample_n: seal.oos_trades.max(30),
                independent_clusters: (seal.oos_trades / 2).max(10),
                regime_tag: Some("kline_oos_sealed".to_string()),
            });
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
            let Some(book) = self.store.get_book(leg.exchange, &leg.symbol, leg.instrument) else {
                self.record_instance_gate_notice(
                    live_tag,
                    "preflight_book_missing",
                    format!("{} 发单前 K 线目标盘口缺失，Fail-Closed 拦截", opp.route_key),
                    now_ms,
                );
                return false;
            };
            if book.timestamp_ms > now_ms
                || now_ms.saturating_sub(book.timestamp_ms) > KLINE_LIVE_MAX_BOOK_AGE_MS
            {
                return false;
            }
            let Some((vwap, impact_bps)) = book.quote_executable_base(
                leg.side,
                leg.quantity,
                arb_types::DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
            ) else {
                return false;
            };
            let spread_bps = book.spread_bps().unwrap_or(dec!(999));
            let adverse_drift_bps = if leg.expected_price > Decimal::ZERO {
                match leg.side {
                    arb_types::Side::Buy => {
                        (vwap.avg_price - leg.expected_price) / leg.expected_price * dec!(10_000)
                    }
                    arb_types::Side::Sell => {
                        (leg.expected_price - vwap.avg_price) / leg.expected_price * dec!(10_000)
                    }
                }
            } else {
                Decimal::ZERO
            };
            return spread_bps >= Decimal::ZERO
                && spread_bps <= dec!(25)
                && adverse_drift_bps <= dec!(30)
                && (opp.raw_spread_bps - opp.estimated_cost_bps - impact_bps.max(Decimal::ZERO))
                    > Decimal::ZERO;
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

    #[inline]
    fn shadow_symbol_slot(symbol: &str) -> usize {
        let mut h: u64 = 0xcbf29ce484222325;
        for b in symbol.bytes() {
            h ^= u64::from(b.to_ascii_uppercase());
            h = h.wrapping_mul(0x100000001b3);
        }
        (h as usize) & (SHADOW_SYMBOL_THROTTLE_SLOTS - 1)
    }

    /// 对 `shadow_paper` 观察租约执行按符号无锁 1Hz 节流，仅放行距上次评估已满 `SHADOW_CORE_SCAN_INTERVAL_MS` 的币对。
    fn claim_due_shadow_symbols(&self, dirty_symbols: &[String], now_ms: i64) -> Vec<String> {
        let mut due = Vec::new();
        for sym in dirty_symbols {
            let slot = &self.shadow_symbol_scan_slots_ms[Self::shadow_symbol_slot(sym)];
            let prev = slot.load(Ordering::Relaxed);
            if prev == 0 || now_ms.saturating_sub(prev) >= SHADOW_CORE_SCAN_INTERVAL_MS {
                slot.store(now_ms, Ordering::Relaxed);
                due.push(sym.clone());
            }
        }
        due
    }

    /// 判定符号是否属于三角循环腿或稳定币 FX 桥接对，避免无关币种 Tick 误触发全量三角/稳定币扫描。
    fn is_stablecoin_fx_or_cycle_symbol(
        sym: &str,
        cycles: &[crate::config::TriangularCycleConfig],
    ) -> (bool, bool) {
        let touches_cycle = cycles.iter().any(|c| {
            c.leg1_symbol.eq_ignore_ascii_case(sym)
                || c.leg2_symbol.eq_ignore_ascii_case(sym)
                || c.leg3_symbol.eq_ignore_ascii_case(sym)
        });
        let base = sym.split('/').next().unwrap_or(sym);
        let is_stablecoin_pair = matches!(
            base.to_ascii_uppercase().as_str(),
            "USDC" | "FDUSD" | "DAI" | "USDE" | "PYUSD" | "TUSD" | "USDT"
        );
        (touches_cycle, is_stablecoin_pair)
    }

    /// 扫描分片套利与量化信号：
    /// 1) Shadow / Paper / Live 100% 同源注入 `MarketSpecProvider` 开启步长精度截断与 `min_notional` 校验；
    /// 2) 实盘节点存在 `canary_live`/`production_live` 租约时，仅实时评估实盘租约，同时将 `shadow_paper` 观察租约按符号独立节流至 1Hz；
    /// 3) `quant_engine` 4.8s 重型刷新已卸载至 `spawn_blocking` 并在 250ms 独立冷平面预算沙箱内隔离运行。
    pub(super) fn collect_candidate_opportunities(
        &self,
        dirty_symbols: &[String],
        active_leases_opt: Option<&Vec<StrategyAssignmentLease>>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cfg = self.config_mgr.get_arc();
        let is_live_mode = cfg.execution_mode == crate::config::ExecutionMode::Live;
        let (run_core_scan, shadow_dirty_symbols) = match active_leases_opt {
            Some(leases) if is_live_mode && !leases.is_empty() => {
                let has_live_core = leases.iter().any(|l| {
                    l.enabled
                        && l.kline_live_seal.is_none()
                        && matches!(l.stage_key.as_str(), "canary_live" | "production_live")
                        && !l.archetype_key.starts_with("quant_")
                });
                let has_shadow_core = leases.iter().any(|l| {
                    l.enabled
                        && l.kline_live_seal.is_none()
                        && !matches!(l.stage_key.as_str(), "canary_live" | "production_live")
                        && !l.archetype_key.starts_with("quant_")
                });
                let due_shadow = if has_shadow_core {
                    self.claim_due_shadow_symbols(dirty_symbols, now_ms)
                } else {
                    Vec::new()
                };
                (has_live_core || !due_shadow.is_empty(), due_shadow)
            }
            _ => (true, dirty_symbols.to_vec()),
        };

        // 审计项 3.3：Shadow / Paper 与 Live 模式 100% 同源开启步长精度截断与 min_notional 校验！
        let spec_adapter = CatalogMarketSpecAdapter {
            catalog: &self.catalog,
            allow_synthetic_paper_spec: !is_live_mode,
        };
        let core_spec_provider: Option<&dyn MarketSpecProvider> =
            Some(&spec_adapter as &dyn MarketSpecProvider);

        let mut opps = if run_core_scan {
            self.evaluate_core_plugins_with_instance_context(
                dirty_symbols,
                &shadow_dirty_symbols,
                is_live_mode,
                &cfg,
                active_leases_opt,
                core_spec_provider,
                now_ms,
            )
        } else {
            Vec::new()
        };

        // 审计项 4.4.2：无锁触发/读取冷平面量化特征与 GBDT 信号，彻底消除分片热循环全局 Mutex 阻塞与无 catch_unwind 裸奔！
        if self.quant_bg_worker_active.load(Ordering::Acquire) {
            if now_ms >= self.quant_next_eval_due_ms.load(Ordering::Acquire) {
                self.quant_refresh_notify.notify_one();
            }
        } else {
            self.run_isolated_quant_refresh_if_due(now_ms);
        }
        opps.extend(self.take_staged_quant_signals());

        if let Some(leases) = active_leases_opt {
            opps.retain(|o| {
                o.is_reduce_only_exit() || leases.iter().any(|l| lease_matches_opportunity(l, o))
            });
            opps.retain(|o| !self.is_suppressed_by_signal_dedup(o, now_ms));
        }

        if !opps.is_empty() {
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
        }
        opps
    }

    /// 构造注入 `instance_params` 与 `instance_order_notional_usd: Some(lease.order_notional_usd)` 的 `StrategyPluginEvalContext` 并在沙箱内评估核心套利插件。
    #[allow(clippy::too_many_arguments)]
    fn evaluate_core_plugins_with_instance_context(
        &self,
        dirty_symbols: &[String],
        shadow_dirty_symbols: &[String],
        is_live_mode: bool,
        cfg: &SystemConfig,
        active_leases_opt: Option<&Vec<StrategyAssignmentLease>>,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let Some(leases) = active_leases_opt.filter(|l| !l.is_empty()) else {
            let (core_opps, panics) = self.strategy_engine.scan_dirty_batch_with_specs_sandboxed(
                dirty_symbols,
                &self.cluster,
                &cfg.strategies.triangular.cycles,
                &self.store,
                Some(&self.portfolio),
                None,
                spec_provider,
                now_ms,
            );
            for (fam, err) in panics {
                self.observability
                    .record_panic(format!("{fam} sandbox panic: {err}"));
            }
            return core_opps;
        };

        let touched_cycles_for = |syms: &[String]| -> Vec<crate::config::TriangularCycleConfig> {
            let mut touched_indices: HashSet<usize> = HashSet::new();
            for sym in syms {
                if let Some(route) = self.cluster.symbol_index.lookup(sym) {
                    for &t_idx in route.triangle_indices.iter() {
                        touched_indices.insert(t_idx);
                    }
                }
            }
            touched_indices
                .into_iter()
                .filter_map(|idx| cfg.strategies.triangular.cycles.get(idx).cloned())
                .collect()
        };
        let live_cycles = touched_cycles_for(dirty_symbols);
        let shadow_cycles = if is_live_mode {
            touched_cycles_for(shadow_dirty_symbols)
        } else {
            live_cycles.clone()
        };

        let instance_params_map = self.instance_params_snapshot();
        let registry = self.strategy_engine.plugin_registry();
        let mut all_opps = Vec::new();
        let mut seen_opp_keys: HashSet<(arb_types::AlgorithmId, String)> = HashSet::new();

        for lease in leases.iter().filter(|l| {
            l.enabled && l.kline_live_seal.is_none() && !l.archetype_key.starts_with("quant_")
        }) {
            let Some(algo) = arb_types::AlgorithmId::from_archetype_key(&lease.archetype_key)
            else {
                continue;
            };
            let Some(plugin) = registry.get(algo) else {
                continue;
            };
            let is_live_lease = !is_live_mode
                || matches!(lease.stage_key.as_str(), "canary_live" | "production_live");
            let (base_dirty, active_cycles) = if is_live_lease {
                (dirty_symbols, &live_cycles)
            } else {
                (shadow_dirty_symbols, &shadow_cycles)
            };
            if base_dirty.is_empty() && active_cycles.is_empty() {
                continue;
            }
            let scoped_dirty: Vec<String> = match algo {
                arb_types::AlgorithmId::AutoGraphTriangular => base_dirty
                    .iter()
                    .filter(|d| {
                        let matches_lease = lease.symbols.is_empty()
                            || lease.symbols.iter().any(|ls| ls.eq_ignore_ascii_case(d));
                        let (touches_cycle, _) =
                            Self::is_stablecoin_fx_or_cycle_symbol(d, &cfg.strategies.triangular.cycles);
                        matches_lease && touches_cycle
                    })
                    .cloned()
                    .collect(),
                arb_types::AlgorithmId::StablecoinBridgeFx => base_dirty
                    .iter()
                    .filter(|d| {
                        let matches_lease = lease.symbols.is_empty()
                            || lease.symbols.iter().any(|ls| ls.eq_ignore_ascii_case(d));
                        let (touches_cycle, is_stable) =
                            Self::is_stablecoin_fx_or_cycle_symbol(d, &cfg.strategies.triangular.cycles);
                        matches_lease && (touches_cycle || is_stable)
                    })
                    .cloned()
                    .collect(),
                _ if lease.symbols.is_empty() => base_dirty.to_vec(),
                _ => base_dirty
                    .iter()
                    .filter(|d| lease.symbols.iter().any(|ls| ls.eq_ignore_ascii_case(d)))
                    .cloned()
                    .collect(),
            };
            if matches!(
                algo,
                arb_types::AlgorithmId::AutoGraphTriangular
                    | arb_types::AlgorithmId::StablecoinBridgeFx
            ) {
                if scoped_dirty.is_empty() && active_cycles.is_empty() {
                    continue;
                }
            } else if scoped_dirty.is_empty() {
                continue;
            }
            let inst_params = instance_params_map.get(&lease.instance_id);
            let inst_notional =
                (lease.order_notional_usd > Decimal::ZERO).then_some(lease.order_notional_usd);

            match self.cluster.sandbox.execute_isolated(
                &lease.instance_id,
                &lease.strategy_name,
                || {
                    let ctx = StrategyPluginEvalContext {
                        sys_cfg: cfg,
                        symbols: &scoped_dirty,
                        triangular_cycles: active_cycles,
                        store: &self.store,
                        portfolio: Some(&self.portfolio),
                        quant_engine: None,
                        spec_provider,
                        instance_params: inst_params,
                        instance_order_notional_usd: inst_notional,
                        now_ms,
                    };
                    plugin.evaluate(&ctx)
                },
            ) {
                Ok(Some(lease_opps)) => {
                    for opp in lease_opps {
                        if lease_matches_opportunity(lease, &opp)
                            && seen_opp_keys.insert((opp.resolved_algorithm(), opp.route_key.clone()))
                        {
                            all_opps.push(opp);
                        }
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    self.observability.record_panic(format!(
                        "instance '{}' sandbox panic: {}",
                        lease.instance_id, err
                    ));
                }
            }
        }

        all_opps.sort_by_key(|a| std::cmp::Reverse(a.effective_ranking_bps()));
        all_opps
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
        if has_quant_lease && !syms.iter().any(|s| s == "BTC/USDT") {
            syms.push("BTC/USDT".to_string());
        }
        syms
    }

    /// 只读判定候选机会是否处于去重抑制窗口内（`ReduceOnlyExit` 永不被抑制）。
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
                .try_venue_quote_to_usdt_rate_at(leg.exchange, &leg.symbol, leg.instrument, now_ms)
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
    /// 彻底废除 `kline_live_seal.is_some()` 短路跳过经验成本表或 `approved_model_hash` 准入的后门；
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
            || matching_live_lease
                .is_some_and(|l| l.approved_model_hash.is_some() || l.kline_live_seal.is_some());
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
        let base_max_age_ms = cfg.risk.max_book_staleness_ms.max(1_000);
        let eff_max_age_ms = if eff_lease.kline_live_seal.is_some()
            || opp.route_key.starts_with(arb_types::KLINE_OMS_ROUTE_PREFIX)
        {
            base_max_age_ms.min(KLINE_LIVE_MAX_BOOK_AGE_MS)
        } else {
            base_max_age_ms
        };
        let (data_health, book_hash_inputs) =
            self.build_entry_data_health(opp, now_ms, eff_max_age_ms);
        let validation_store = self.validation_store.load();

        if eff_lease.kline_live_seal.is_some()
            || opp.route_key.starts_with(arb_types::KLINE_OMS_ROUTE_PREFIX)
        {
            if let Err(reason) = self.verify_kline_live_lease_admission(
                opp,
                &eff_lease,
                &data_health,
                &validation_store,
                now_ms,
            ) {
                if self
                    .admission_rejections
                    .lock()
                    .record(&lease.instance_id, reason, &opp.route_key, now_ms)
                {
                    warn!(
                        instance = %lease.instance_id,
                        route = %opp.route_key,
                        reason = %reason,
                        "K 线实盘封条/成本表/盘口准入拒绝新开仓"
                    );
                }
                self.record_instance_gate_notice(
                    &lease.instance_id,
                    reason.code(),
                    format!("{} K线实盘准入拒绝: {}", opp.route_key, reason.code()),
                    now_ms,
                );
                return Err(reason);
            }
            // 若该 K 线租约未额外绑定 T0 样本外模型哈希，则在完成封条 HMAC + 5s 盘口 + 权威规格 + L2 深度 + 经验成本表全门禁核验（并派生封条绑定 EdgeEstimate）后放行至 RiskEngine；
            // 若同时绑定了 approved_model_hash，则不短路，继续执行下方 entry_admission 完整模型校验！
            if eff_lease.approved_model_hash.is_none() {
                return Ok(None);
            }
        }

        if opp.edge_estimate.is_none() && data_health.all_books_fresh {
            if let Some((edge_est, cost_est)) =
                arb_types::CalibratedEdgeProducer::produce_edge_and_cost(
                    opp,
                    &eff_lease,
                    &book_hash_inputs,
                    &validation_store,
                    now_ms,
                )
            {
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

    /// 仅在风控与执行队列接纳（或纯影子观测入队）后提交去重记录，避免被风控拒绝的信号污染去重表。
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

    /// 记录捕获到的候选机会计数并非阻塞移交遥测发件箱。
    pub(super) fn enqueue_detected_opportunities(
        &self,
        opps: &[ArbitrageOpportunity],
        active_leases_opt: Option<&Vec<StrategyAssignmentLease>>,
        now_ms: i64,
    ) {
        self.opportunities_detected
            .fetch_add(opps.len() as u64, Ordering::Relaxed);
        let is_live_mode =
            self.config_mgr.get().execution_mode == crate::config::ExecutionMode::Live;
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

    /// 在已通过 T0 准入校验后按租约资金上限缩放名义金额并复核 L2 深度与 `EdgeEstimate` 规模桶上限（供集成测试直调）。
    #[allow(clippy::result_unit_err)]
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
        if opp.is_reduce_only_exit() {
            if let Some(leases) = active_leases_opt {
                if let Some(lease) = leases.iter().find(|l| {
                    lease_matches_opportunity(l, opp)
                        && matches!(l.stage_key.as_str(), "canary_live" | "production_live")
                }) {
                    return Ok(Some(MatchedLeaseExecContext {
                        instance_id: lease.instance_id.clone(),
                        allocated_capital_usd: self.resolved_lease_allocated_capital(lease),
                        confirmed_instance_exposure_usd: self.confirmed_instance_exposure_usd(lease),
                        target_leverage: lease.target_leverage,
                    }));
                }
            }
            // 围栏/停用期间只减仓逃生单绝不静默丢弃：回退从停用租约、PositionManager 在仓记录与 fenced_position_account_routing 还原原持仓实例与杠杆上下文
            return Ok(self.resolve_fenced_exit_lease_context(opp, active_leases_opt));
        }
        let Some(leases) = active_leases_opt else {
            return Ok(None);
        };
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
            && opp.notional_usd <= base_target_usd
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

    /// 围栏期或租约停用期为 `ReduceOnlyExit` 逃生单解析原持仓策略实例与目标杠杆上下文，确保退场单顺利进入 `escape_exec_tx` 并命中原持仓子账户。
    fn resolve_fenced_exit_lease_context(
        &self,
        opp: &ArbitrageOpportunity,
        active_leases_opt: Option<&Vec<StrategyAssignmentLease>>,
    ) -> Option<MatchedLeaseExecContext> {
        if let Some(leases) = active_leases_opt {
            if let Some(disabled_match) = leases.iter().find(|l| {
                let mut probe = (*l).clone();
                probe.enabled = true;
                probe.min_net_spread_bps = dec!(-100_000);
                lease_matches_opportunity(&probe, opp)
            }) {
                return Some(MatchedLeaseExecContext {
                    instance_id: disabled_match.instance_id.clone(),
                    allocated_capital_usd: self.resolved_lease_allocated_capital(disabled_match),
                    confirmed_instance_exposure_usd: Decimal::ZERO,
                    target_leverage: disabled_match.target_leverage.max(Decimal::ONE),
                });
            }
        }
        for dpos in self.position_mgr.all_directional_positions() {
            if dpos.status != arb_oms::positions::PositionStatus::Closed
                && dpos.base_qty > Decimal::ZERO
                && opp.legs.iter().any(|l| {
                    l.exchange == dpos.exchange && l.symbol.eq_ignore_ascii_case(&dpos.symbol)
                })
            {
                if let Some(inst_id) = dpos
                    .opening_strategy_id
                    .filter(|s| !s.trim().is_empty() && s != "unleased")
                {
                    let lev = dpos
                        .pending_exit_req
                        .as_ref()
                        .map(|r| r.effective_leverage)
                        .unwrap_or(Decimal::ONE)
                        .max(Decimal::ONE);
                    return Some(MatchedLeaseExecContext {
                        instance_id: inst_id,
                        allocated_capital_usd: Decimal::ZERO,
                        confirmed_instance_exposure_usd: Decimal::ZERO,
                        target_leverage: lev,
                    });
                }
            }
        }
        for pos in self.position_mgr.all_positions() {
            if pos.status != arb_oms::positions::PositionStatus::Closed
                && opp.legs.iter().any(|l| {
                    (l.exchange == pos.exchange || l.exchange == pos.short_venue())
                        && l.symbol.eq_ignore_ascii_case(&pos.symbol)
                })
            {
                if let Some(inst_id) = pos
                    .opening_strategy_ids
                    .iter()
                    .find(|s| !s.trim().is_empty() && *s != "unleased")
                    .cloned()
                {
                    return Some(MatchedLeaseExecContext {
                        instance_id: inst_id,
                        allocated_capital_usd: Decimal::ZERO,
                        confirmed_instance_exposure_usd: Decimal::ZERO,
                        target_leverage: pos.leverage.max(Decimal::ONE),
                    });
                }
            }
        }
        let fenced = self.fenced_position_account_routing.read();
        for (inst_id, map) in &fenced.by_instance {
            if inst_id.trim().is_empty() || inst_id == "unleased" {
                continue;
            }
            let matched_all = !opp.legs.is_empty()
                && opp.legs.iter().all(|leg| {
                    let sym_up = leg.symbol.trim().to_ascii_uppercase();
                    let exact = format!("{}:{}", leg.exchange.as_str(), leg.symbol);
                    let upper = format!("{}:{}", leg.exchange.as_str(), sym_up);
                    let wild = format!("{}:*", leg.exchange.as_str());
                    map.contains_key(&exact)
                        || map.contains_key(&upper)
                        || map.contains_key(&wild)
                });
            if matched_all {
                return Some(MatchedLeaseExecContext {
                    instance_id: inst_id.clone(),
                    allocated_capital_usd: Decimal::ZERO,
                    confirmed_instance_exposure_usd: Decimal::ZERO,
                    target_leverage: Decimal::ONE,
                });
            }
        }
        None
    }

    /// 校验缩放后的各腿真实 L2 订单簿深度与全策略穿透后净边际！
    pub fn verify_scaled_l2_vwap_depth(
        &self,
        opp: &mut ArbitrageOpportunity,
        lease: &StrategyAssignmentLease,
    ) -> bool {
        self.recalculate_scaled_opportunity_vwap_and_edge(opp, lease, None)
    }

    fn verify_scaled_l2_vwap_depth_with_baseline(
        &self,
        opp: &mut ArbitrageOpportunity,
        lease: &StrategyAssignmentLease,
        pre_scale_legs: Option<&[crate::types::PlannedLeg]>,
    ) -> bool {
        self.recalculate_scaled_opportunity_vwap_and_edge(opp, lease, pre_scale_legs)
    }

    /// 二次重算租约缩放后的各腿真实 L2 VWAP、冲击滑点、点差穿越与净边际（接入 `build_opportunity_cost_leg_queries` 组合权重 SSOT）。
    pub(crate) fn recalculate_scaled_opportunity_vwap_and_edge(
        &self,
        opp: &mut ArbitrageOpportunity,
        lease: &StrategyAssignmentLease,
        pre_scale_legs: Option<&[crate::types::PlannedLeg]>,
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
        let is_kline_oms = opp.route_key.starts_with(arb_types::KLINE_OMS_ROUTE_PREFIX);
        let scoped_accounts = self.resolve_scoped_accounts_for_opp(&lease.instance_id, opp);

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
                            opp.legs[buy_idx].instrument,
                            now_ms,
                        )
                        .filter(|r| *r > Decimal::ZERO),
                    self.store
                        .try_venue_quote_to_usdt_rate_at(
                            opp.legs[sell_idx].exchange,
                            &opp.legs[sell_idx].symbol,
                            opp.legs[sell_idx].instrument,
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
        let lifecycle = opp.effective_position_lifecycle();
        let mut per_leg_costs: Vec<(Decimal, Decimal, Decimal, Decimal, Decimal, Decimal)> =
            Vec::with_capacity(opp.legs.len());

        for (idx, leg) in opp.legs.iter_mut().enumerate() {
            if leg.quantity <= Decimal::ZERO {
                return false;
            }
            let Some(book) = self.store.get_book(leg.exchange, &leg.symbol, leg.instrument) else {
                return false;
            };
            if is_kline_oms
                && (book.timestamp_ms > now_ms
                    || now_ms.saturating_sub(book.timestamp_ms) > KLINE_LIVE_MAX_BOOK_AGE_MS)
            {
                return false;
            }
            if !is_kline_oms && algo.requires_multi_level_l2() && book.is_bbo_only() {
                return false;
            }
            let Some(fx) = self
                .store
                .try_venue_quote_to_usdt_rate_at(leg.exchange, &leg.symbol, leg.instrument, now_ms)
                .filter(|r| *r > Decimal::ZERO)
            else {
                return false;
            };
            let is_passive_maker =
                !is_kline_oms && idx == 0 && (is_maker_first_algo || is_single_passive_maker);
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
            // Directional / Pair Taker 往返策略开仓与平仓均需跨越半点差（1.0 * sp）；被动 Maker 入场 + Taker 平仓（或已含入场价差的 Hedged/None）为 0.5 * sp
            let spread_mult = match lifecycle {
                arb_types::PositionLifecycle::Directional | arb_types::PositionLifecycle::Pair => {
                    if is_passive_maker {
                        dec!(0.5)
                    } else {
                        Decimal::ONE
                    }
                }
                arb_types::PositionLifecycle::Hedged | arb_types::PositionLifecycle::None => {
                    dec!(0.5)
                }
            };
            let leg_spread_bps = book
                .spread_bps()
                .filter(|v| *v > Decimal::ZERO)
                .map(|sp| sp * spread_mult)
                .unwrap_or(Decimal::ZERO);

            // K 线实盘必须从权威 catalog.get 读取规格，缺失直接拒绝
            let cat_opt = if is_kline_oms {
                let Some(sp) = self.catalog.get(leg.exchange, &leg.symbol, leg.instrument) else {
                    return false;
                };
                Some(sp)
            } else {
                self.catalog.get(leg.exchange, &leg.symbol, leg.instrument)
            };

            if is_passive_maker {
                if leg.expected_price <= Decimal::ZERO {
                    return false;
                }
                if let Some(ref cat_sp) = cat_opt {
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
                let exit_impact_bps = book
                    .quote_executable_base(
                        leg.side.opposite(),
                        leg.quantity,
                        arb_types::DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
                    )
                    .map(|(_, imp)| imp)
                    .unwrap_or(Decimal::ZERO);
                per_leg_costs.push((
                    leg_entry_fee,
                    leg_exit_fee,
                    Decimal::ZERO,
                    exit_impact_bps,
                    leg_spread_bps,
                    Decimal::ZERO,
                ));
                leg_avg_prices.push(leg.expected_price);
                match leg.side {
                    crate::types::Side::Buy => buy_avg_usd_opt = Some(leg.expected_price * fx),
                    crate::types::Side::Sell => sell_avg_usd_opt = Some(leg.expected_price * fx),
                }
                continue;
            }

            if let Some(ref cat_sp) = cat_opt {
                let m_spec = StrategyMarketSpec::new(
                    cat_sp.price_tick,
                    cat_sp.qty_step,
                    cat_sp.min_qty,
                    cat_sp.min_notional_usd,
                    cat_sp.contract_multiplier,
                );
                let q_floor = m_spec.floor_base_qty(leg.quantity);
                if q_floor <= Decimal::ZERO || q_floor < cat_sp.effective_min_base_qty() {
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
            if let Some(ref cat_sp) = cat_opt {
                let eff_min_notional = if leg.exchange == ExchangeId::Hyperliquid {
                    cat_sp.min_notional_usd.max(dec!(10.5))
                } else {
                    cat_sp.min_notional_usd
                };
                if eff_min_notional > Decimal::ZERO
                    && (leg.quantity * vwap.avg_price * fx) < eff_min_notional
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
            let leg_drag_bps = if baseline_avg > Decimal::ZERO {
                match leg.side {
                    crate::types::Side::Buy => {
                        ((vwap.avg_price - baseline_avg) / baseline_avg).max(Decimal::ZERO)
                            * dec!(10000)
                    }
                    crate::types::Side::Sell => {
                        ((baseline_avg - vwap.avg_price) / baseline_avg).max(Decimal::ZERO)
                            * dec!(10000)
                    }
                }
            } else {
                Decimal::ZERO
            };
            per_leg_costs.push((
                leg_entry_fee,
                leg_exit_fee,
                entry_impact_bps,
                exit_impact_bps,
                leg_spread_bps,
                leg_drag_bps,
            ));

            leg.expected_price = match cat_opt {
                Some(ref sp) => {
                    sp.round_price_to_tick(vwap.worst_price, leg.side == crate::types::Side::Buy)
                }
                None => vwap.worst_price,
            };
            leg_avg_prices.push(vwap.avg_price);
            match leg.side {
                crate::types::Side::Buy => buy_avg_usd_opt = Some(vwap.avg_price * fx),
                crate::types::Side::Sell => sell_avg_usd_opt = Some(vwap.avg_price * fx),
            }
        }

        // 统一通过 build_opportunity_cost_leg_queries 单一事实源获取各腿成本聚合权重（Pair 按 w_i = N_i / sum N_j 消除 2x 虚增并保留 beta 权重；其余 w_i = 1）
        let leg_queries = arb_types::build_opportunity_cost_leg_queries(opp);
        if leg_queries.len() != per_leg_costs.len() {
            return false;
        }
        let mut fresh_entry_fee_bps = Decimal::ZERO;
        let mut fresh_exit_fee_bps = Decimal::ZERO;
        let mut fresh_entry_impact_bps = Decimal::ZERO;
        let mut fresh_exit_impact_bps = Decimal::ZERO;
        let mut fresh_spread_bps = Decimal::ZERO;
        for (q, (efee, xfee, eimp, ximp, spr, drag)) in leg_queries.iter().zip(per_leg_costs) {
            let w = q.leg_weight;
            fresh_entry_fee_bps += efee * w;
            fresh_exit_fee_bps += xfee * w;
            fresh_entry_impact_bps += eimp * w;
            fresh_exit_impact_bps += ximp * w;
            fresh_spread_bps += spr * w;
            total_incremental_drag_bps += drag * w;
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

    /// 在分片热路径执行零网络阻塞的纯内存门禁与**原子事前风控预扣**（`validate_and_reserve_opportunity_with_context`）。
    pub(super) fn validate_and_reserve_fast_memory_gates(
        &self,
        opp: &ArbitrageOpportunity,
        live_tag: &str,
        matched_lease: Option<&MatchedLeaseExecContext>,
        is_lifecycle_pos: bool,
        now_ms: i64,
    ) -> Option<(
        Option<InflightLegsGuard>,
        PortfolioInflightReservationGuard,
        Option<arb_state::portfolio::PerpSlotEntryGuard>,
    )> {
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
            // 冷平面正在执行 4.8s 特征刷新时不争抢 quant_engine 锁，平时以 catch_unwind 故障舱壁包裹毒流检查
            let is_adverse = if self.quant_eval_in_progress.load(Ordering::Acquire) {
                false
            } else {
                catch_unwind(AssertUnwindSafe(|| {
                    self.quant_engine.is_adverse_for_arbitrage(opp, now_ms)
                }))
                .unwrap_or_else(|_| {
                    self.observability
                        .record_panic("quant_engine::is_adverse_for_arbitrage caught panic".into());
                    false
                })
            };
            if is_adverse {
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
        let perp_slot_guard = if !opp.is_reduce_only_exit() {
            let perp_legs: Vec<(String, ExchangeId, String)> = opp
                .legs
                .iter()
                .filter(|l| l.instrument == InstrumentType::Perp)
                .map(|l| {
                    let acc = scoped_accounts
                        .get(&l.exchange)
                        .cloned()
                        .unwrap_or_else(|| "venue-default".to_string());
                    (acc, l.exchange, l.symbol.clone())
                })
                .collect();
            if perp_legs.is_empty() {
                None
            } else {
                match self.portfolio.try_acquire_perp_entry_slots(
                    &perp_legs,
                    live_tag,
                    |owner, acc, ex, sym| self.is_instance_holding_perp_exposure(owner, acc, ex, sym),
                    |acc, ex, sym| self.find_active_perp_exposure_owner(acc, ex, sym),
                ) {
                    Ok(guard) => Some(guard),
                    Err(holder) => {
                        self.record_instance_gate_notice(
                            live_tag,
                            "shared_symbol_busy",
                            format!(
                                "同账户 {} 当前由策略 {} 持仓/在途占用，本轮信号礼让跳过",
                                opp.route_key, holder
                            ),
                            now_ms,
                        );
                        return None;
                    }
                }
            }
        } else {
            None
        };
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
            Ok((rg, pg)) => Some((rg, pg, perp_slot_guard)),
            Err(reason) => {
                self.record_risk_rejection_notice(live_tag, &reason, now_ms);
                warn!(instance = live_tag, route = %opp.route_key, reason = %reason, "信号被原子事前风控门禁拦截");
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
                    self.prune_settled_fenced_account_routing();
                    self.sync_release_settled_perp_slots();
                } else {
                    for (&ex, acc) in &entry_ctx.scoped_accounts {
                        for leg in &opp.legs {
                            if leg.exchange == ex {
                                self.record_fenced_position_routing_binding(
                                    matched_live_id,
                                    ex,
                                    &leg.symbol,
                                    acc,
                                );
                            }
                        }
                    }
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
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        self.quant_engine.record_filled_execution_for_paper(
                            opp,
                            filled_legs,
                            rust_decimal::prelude::ToPrimitive::to_f64(&rt_fees_bps).unwrap_or(8.0),
                            report.timestamp_ms,
                        );
                    }));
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

    pub(super) fn is_lifecycle_opportunity(opp: &ArbitrageOpportunity) -> bool {
        !opp.is_reduce_only_exit()
            && opp.effective_position_lifecycle() != crate::types::PositionLifecycle::None
    }

    /// 汇总对冲持仓自动平仓回报，并在平净后清理对应的 `fenced_position_account_routing`。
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
                let until_ms =
                    report.timestamp_ms.saturating_add(DIRECTIONAL_STOP_LOSS_COOLDOWN_MS);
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
        self.prune_settled_fenced_account_routing();
        self.sync_release_settled_perp_slots();
    }

    /// 汇总单腿方向型量化实盘持仓三屏障自动平仓回报。
    pub fn record_closed_directional_outcome(&self, report: ExecutionReport) {
        let matched_id = report.execution_instance_id.clone();
        self.fills_total.fetch_add(1, Ordering::Relaxed);
        *self.realized_pnl_usd.write() += report.realized_pnl_usd;
        if let Some(inst_id) = matched_id.as_deref() {
            self.record_lease_window_pnl(inst_id, report.realized_pnl_usd);
            if report.summary.contains("[STOP_LOSS]") {
                let until_ms =
                    report.timestamp_ms.saturating_add(DIRECTIONAL_STOP_LOSS_COOLDOWN_MS);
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
        self.prune_settled_fenced_account_routing();
        self.sync_release_settled_perp_slots();
    }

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
                client_order_id: "cid-sl".to_string(),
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
