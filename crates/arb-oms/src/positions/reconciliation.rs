//! 交易所实仓账本与内存对冲持仓双向对账器：同步真实收付资金费、工作节点平仓回报及外部手动平仓归档。

use super::*;

impl PositionManager {
    /// 接收工作节点上报的资金费率或基差均值回归双腿平仓回报，更新退出均价、已实现基差损益并归档持仓。
    pub fn apply_worker_funding_close(&self, report: &ExecutionReport, store: &MarketStore) {
        let is_close_report = report.notes.contains("[CLOSE_POSITION")
            || report.leg_results.iter().all(|l| l.is_rollback);
        if report.leg_results.len() < 2 || !is_close_report {
            return;
        }
        let (long_exit, short_exit) = if report.leg_results[0].side == Side::Sell {
            (&report.leg_results[0], &report.leg_results[1])
        } else {
            (&report.leg_results[1], &report.leg_results[0])
        };
        if !long_exit.success || !short_exit.success {
            return;
        }
        let mut updated = None;
        {
            let mut guard = self.positions.write();
            if let Some(pos) = guard.iter_mut().find(|p| {
                p.status == PositionStatus::Open
                    && (p.is_funding() || p.position_archetype == "perp_basis_mr")
                    && p.symbol == long_exit.symbol
                    && p.exchange == long_exit.exchange
                    && p.short_venue() == short_exit.exchange
            }) {
                let exit_fees = long_exit.fee_usd + short_exit.fee_usd;
                let final_basis_pnl =
                    Self::compute_closed_basis_pnl_usd(pos, long_exit, short_exit, Some(store));
                pos.current_spot_price = long_exit.avg_fill_price;
                pos.current_perp_price = short_exit.avg_fill_price;
                pos.unrealized_basis_pnl_usd = final_basis_pnl.round_dp(4);
                pos.total_fees_usd = (pos.total_fees_usd + exit_fees).round_dp(4);
                pos.net_pnl_usd = (pos.unrealized_basis_pnl_usd + pos.accrued_funding_usd
                    - pos.total_fees_usd)
                    .round_dp(4);
                pos.status = PositionStatus::Closed;
                pos.closed_at_ms = Some(report.timestamp_ms);
                pos.close_reason = Some(report.notes.clone());
                updated = Some(pos.clone());
            }
            if updated.is_some() {
                Self::prune_closed_hedged_positions_locked(&mut guard);
            }
        }
        if let Some(saved) = updated {
            self.persist_position_logged(&saved, "apply_worker_funding_close");
            self.clear_hedged_reduce_only_freezes_if_no_degraded(&saved);
        }
    }

    /// 从交易所实仓账本同步在途资金费率组合的真实累计收付资金费，返回产生变动的 `(开仓策略列表, 增量美元)`。
    pub fn sync_funding_cashflows_from_ledger(
        &self,
        ledger: &ExchangeLedgerSnapshot,
        store: Option<&MarketStore>,
    ) -> Vec<(Vec<String>, Decimal)> {
        let mut deltas = Vec::new();
        let mut persisted = Vec::new();
        {
            let mut guard = self.positions.write();
            for pos in guard.iter_mut() {
                if pos.status != PositionStatus::Open || !pos.is_funding() {
                    continue;
                }
                let Some((live_funding, live_lev)) =
                    Self::resolve_position_ledger_funding(pos, ledger)
                else {
                    continue;
                };
                if let Some(lev) = live_lev {
                    pos.leverage = lev;
                }
                let delta = (live_funding - pos.accrued_funding_usd).round_dp(4);
                if delta.is_zero() {
                    continue;
                }
                pos.accrued_funding_usd = live_funding;
                Self::refresh_position_risk_and_pnl(pos, store);
                deltas.push((pos.opening_strategy_ids.clone(), delta));
                persisted.push(pos.clone());
            }
        }
        for pos in &persisted {
            self.persist_position_logged(pos, "sync_funding_cashflows_from_ledger");
        }
        deltas
    }

    pub(super) fn resolve_position_ledger_funding(
        pos: &HedgedPosition,
        ledger: &ExchangeLedgerSnapshot,
    ) -> Option<(Decimal, Option<Decimal>)> {
        let (short_funding, short_lev) = Self::lookup_leg_ledger_funding(
            ledger,
            pos.short_venue(),
            &pos.symbol,
            "SHORT",
            pos.opened_at_ms,
        )?;
        if pos.long_instrument != InstrumentType::Perp {
            return Some((short_funding.round_dp(4), short_lev));
        }
        let (long_funding, long_lev) = Self::lookup_leg_ledger_funding(
            ledger,
            pos.exchange,
            &pos.symbol,
            "LONG",
            pos.opened_at_ms,
        )?;
        let merged_lev = match (long_lev, short_lev) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        Some(((long_funding + short_funding).round_dp(4), merged_lev))
    }

    pub(super) fn lookup_leg_ledger_funding(
        ledger: &ExchangeLedgerSnapshot,
        exchange: ExchangeId,
        symbol: &str,
        direction: &str,
        opened_at_ms: i64,
    ) -> Option<(Decimal, Option<Decimal>)> {
        let mut active = ledger.positions.iter().filter(|p| {
            p.exchange == exchange
                && p.symbol == symbol
                && p.instrument == InstrumentType::Perp
                && p.direction.eq_ignore_ascii_case(direction)
        });
        if let Some(p) = active.next() {
            if active.next().is_some() {
                return None;
            }
            let synced = ledger.account_statuses.iter().any(|s| {
                s.sync_ok
                    && s.last_synced_at_ms >= opened_at_ms
                    && s.exchange == p.exchange
                    && s.account_id == p.account_id
            });
            return synced.then_some((p.cumulative_funding_usd, Some(p.leverage)));
        }
        ledger
            .closed_positions
            .iter()
            .filter(|c| {
                c.exchange == exchange
                    && c.symbol == symbol
                    && c.instrument == InstrumentType::Perp
                    && c.direction.eq_ignore_ascii_case(direction)
                    && c.closed_at_ms >= opened_at_ms
            })
            .max_by_key(|c| c.closed_at_ms)
            .map(|c| (c.cumulative_funding_usd, None))
    }

    /// 对齐交易所真实合约持仓与本地对冲记录，归档已在交易所双边平空的仓位，并检测单腿强平/ADL 非对称裸露立即报警。
    pub fn reconcile_with_live_portfolio(&self, portfolio: &AccountPortfolio) {
        let now_ms = Utc::now().timestamp_millis();
        let mut updated = Vec::new();
        let mut new_alerts = Vec::new();
        {
            let mut guard = self.positions.write();
            for pos in guard.iter_mut() {
                if pos.status != PositionStatus::Open {
                    continue;
                }
                if pos.short_exchange.is_none() && pos.position_archetype == "spot_perp_funding" {
                    let mut long_venue = None;
                    let mut short_venue = None;
                    for ex in ExchangeId::ALL {
                        let q = portfolio.perp_position(ex, &pos.symbol);
                        if q > Decimal::ZERO {
                            long_venue = Some(ex);
                        } else if q < Decimal::ZERO {
                            short_venue = Some(ex);
                        }
                    }
                    if let (Some(lex), Some(sex)) = (long_venue, short_venue) {
                        if lex != sex {
                            pos.exchange = lex;
                            pos.short_exchange = Some(sex);
                            pos.long_instrument = InstrumentType::Perp;
                            pos.position_archetype = "cross_perp_funding".to_string();
                            updated.push(pos.clone());
                        }
                    }
                }
                if pos.long_instrument == InstrumentType::Perp {
                    let lq = portfolio.perp_position(pos.exchange, &pos.symbol);
                    let sq = portfolio.perp_position(pos.short_venue(), &pos.symbol);
                    let has_long = lq > Decimal::ZERO;
                    let has_short = sq < Decimal::ZERO;
                    if !has_long && !has_short {
                        pos.status = PositionStatus::Closed;
                        pos.closed_at_ms = Some(now_ms);
                        pos.close_reason = Some("Position closed on exchange".to_string());
                        updated.push(pos.clone());
                    } else if has_long != has_short {
                        let alert = Self::lock_position_on_asymmetric_leg(
                            pos,
                            has_long.then_some(lq),
                            has_short.then_some(sq.abs()),
                            now_ms,
                        );
                        new_alerts.push(alert);
                        updated.push(pos.clone());
                    }
                } else {
                    let sq = portfolio.perp_position(pos.short_venue(), &pos.symbol);
                    if sq >= Decimal::ZERO {
                        let spot_held = crate::types::split_symbol(&pos.symbol)
                            .map(|(base, _)| portfolio.spot_balance(pos.exchange, base))
                            .unwrap_or(Decimal::ZERO);
                        if spot_held >= pos.base_qty * dec!(0.5) {
                            let alert = Self::lock_position_on_asymmetric_leg(
                                pos,
                                Some(spot_held.min(pos.base_qty)),
                                None,
                                now_ms,
                            );
                            new_alerts.push(alert);
                            updated.push(pos.clone());
                        }
                    }
                }
            }
            Self::prune_closed_hedged_positions_locked(&mut guard);
        }
        if !new_alerts.is_empty() {
            self.enqueue_asymmetric_alerts(new_alerts);
        }
        for pos in &updated {
            self.persist_position_logged(pos, "reconcile_with_live_portfolio");
            if pos.status == PositionStatus::Closed {
                self.clear_hedged_reduce_only_freezes_if_no_degraded(pos);
            }
        }
    }

    /// 将当前内存与持久化层中所有 `Open` 状态的对冲持仓批量标记为已平仓。
    pub fn mark_all_open_positions_closed(&self, reason: &str) -> usize {
        let now_ms = Utc::now().timestamp_millis();
        let mut closed_batch = Vec::new();
        {
            let mut guard = self.positions.write();
            for pos in guard.iter_mut() {
                if pos.status == PositionStatus::Open {
                    pos.status = PositionStatus::Closed;
                    pos.closed_at_ms = Some(now_ms);
                    pos.close_reason = Some(reason.to_string());
                    closed_batch.push(pos.clone());
                }
            }
            if !closed_batch.is_empty() {
                Self::prune_closed_hedged_positions_locked(&mut guard);
            }
        }
        for pos in &closed_batch {
            self.persist_position_logged(pos, "mark_all_open_positions_closed");
            self.clear_hedged_reduce_only_freezes_if_no_degraded(pos);
        }
        closed_batch.len()
    }


    /// 根据控制面同步的交易所真实合约持仓自动重建重启前的跨所对冲持仓、归档双边已平持仓，并对单腿强平/ADL 非对称消失立即发出暂停与残腿平仓警报！
    pub fn reconcile_from_live_perp_positions(
        &self,
        positions: &[(ExchangeId, String, Decimal)],
        store: &MarketStore,
        funding_pairs: &[(String, ExchangeId, ExchangeId, Decimal)],
    ) {
        let now_ms = Utc::now().timestamp_millis();
        let mut by_sym: HashMap<String, Vec<(ExchangeId, Decimal)>> = HashMap::new();
        for (ex, sym, qty) in positions {
            if !qty.is_zero() {
                by_sym.entry(sym.clone()).or_default().push((*ex, *qty));
            }
        }

        let mut persisted_hedged = Vec::new();
        let mut new_alerts = Vec::new();
        {
            let mut guard = self.positions.write();
            Self::archive_or_alert_perp_positions(
                &mut guard,
                &by_sym,
                now_ms,
                &mut persisted_hedged,
                &mut new_alerts,
            );

            for (sym, long, short, qty) in funding_pairs {
                let Some(legs) = by_sym.get(sym) else {
                    continue;
                };
                let confirmed = legs.len() == 2
                    && legs.contains(&(*long, *qty))
                    && legs.contains(&(*short, -*qty));
                if !confirmed {
                    continue;
                }
                let already_tracked = guard
                    .iter()
                    .any(|p| p.status.is_active_exposure() && &p.symbol == sym);
                if already_tracked {
                    continue;
                }
                if let Some(rebuilt) =
                    Self::build_reconciled_hedged_position(sym, legs, store, now_ms)
                {
                    persisted_hedged.push(rebuilt.clone());
                    guard.insert(0, rebuilt);
                }
            }
            Self::prune_closed_hedged_positions_locked(&mut guard);
        }

        let mut removed_dirs: Vec<DirectionalLivePosition> = Vec::new();
        let mut sighted_updates = Vec::new();
        {
            const DIRECTIONAL_RECONCILE_SIGHTING_GRACE_MS: i64 = 60_000;
            let mut dir_guard = self.directional_positions.write();
            dir_guard.retain_mut(|d| {
                if d.instrument != InstrumentType::Perp {
                    return true;
                }
                let still_open = by_sym.get(&d.symbol).is_some_and(|v| {
                    v.iter().any(|(e, q)| {
                        *e == d.exchange
                            && match d.side {
                                Side::Buy => *q > Decimal::ZERO,
                                Side::Sell => *q < Decimal::ZERO,
                            }
                    })
                });
                if still_open {
                    if !d.exchange_sighted {
                        d.exchange_sighted = true;
                        sighted_updates.push(d.clone());
                    }
                    return true;
                }
                if !d.exchange_sighted
                    && now_ms.saturating_sub(d.opened_at_ms)
                        < DIRECTIONAL_RECONCILE_SIGHTING_GRACE_MS
                {
                    return true;
                }
                removed_dirs.push(d.clone());
                false
            });
        }

        if !new_alerts.is_empty() {
            self.enqueue_asymmetric_alerts(new_alerts);
        }
        for pos in &persisted_hedged {
            self.persist_position_logged(pos, "reconcile_from_live_perp_positions");
            if pos.status == PositionStatus::Closed {
                self.clear_hedged_reduce_only_freezes_if_no_degraded(pos);
            }
        }
        for pos in &sighted_updates {
            self.persist_directional_logged(pos, "reconcile_directional_sighted");
        }
        for evicted in removed_dirs {
            self.delete_directional_logged(evicted.id, "reconcile_directional_evict");
            self.clear_reduce_only_freeze_if_no_degraded(
                &evicted.scoped_accounts,
                evicted.exchange,
                &evicted.symbol,
            );
        }
    }

    /// 扫描永续对冲持仓：双腿同时归零归档为 `Closed`；单腿强平或 ADL 非对称消失（`has_long != has_short`）立即锁定并生成紧急残腿平仓警报！
    pub(super) fn archive_or_alert_perp_positions(
        positions: &mut [HedgedPosition],
        by_sym: &HashMap<String, Vec<(ExchangeId, Decimal)>>,
        now_ms: i64,
        persisted: &mut Vec<HedgedPosition>,
        alerts: &mut Vec<AsymmetricLegAlert>,
    ) {
        for pos in positions.iter_mut() {
            if pos.status != PositionStatus::Open || pos.long_instrument != InstrumentType::Perp {
                continue;
            }
            let legs = by_sym.get(&pos.symbol);
            let live_long_qty = legs.and_then(|v| {
                v.iter()
                    .find(|(e, q)| *e == pos.exchange && *q > Decimal::ZERO)
                    .map(|(_, q)| *q)
            });
            let live_short_qty = legs.and_then(|v| {
                v.iter()
                    .find(|(e, q)| *e == pos.short_venue() && *q < Decimal::ZERO)
                    .map(|(_, q)| q.abs())
            });
            match (live_long_qty, live_short_qty) {
                (None, None) => {
                    pos.status = PositionStatus::Closed;
                    pos.closed_at_ms = Some(now_ms);
                    pos.close_reason = Some("Position closed externally on exchange".to_string());
                    persisted.push(pos.clone());
                }
                (Some(_), None) | (None, Some(_)) => {
                    let alert = Self::lock_position_on_asymmetric_leg(
                        pos,
                        live_long_qty,
                        live_short_qty,
                        now_ms,
                    );
                    alerts.push(alert);
                    persisted.push(pos.clone());
                }
                (Some(_), Some(_)) => {}
            }
        }
    }

    fn lock_position_on_asymmetric_leg(
        pos: &mut HedgedPosition,
        surviving_long_qty: Option<Decimal>,
        surviving_short_qty: Option<Decimal>,
        now_ms: i64,
    ) -> AsymmetricLegAlert {
        let short_venue = pos.short_venue();
        let (missing_ex, surviving_ex, surviving_inst, unwind_side, live_qty) =
            if let Some(lq) = surviving_long_qty {
                (
                    short_venue,
                    pos.exchange,
                    pos.long_instrument,
                    Side::Sell,
                    lq.min(pos.base_qty),
                )
            } else {
                let sq = surviving_short_qty.unwrap_or(pos.base_qty);
                (
                    pos.exchange,
                    short_venue,
                    InstrumentType::Perp,
                    Side::Buy,
                    sq.min(pos.base_qty),
                )
            };
        pos.status = PositionStatus::ManualInterventionRequired;
        pos.base_qty = live_qty.normalize();
        pos.close_reason = Some(format!(
            "ASYMMETRIC_SINGLE_LEG_LIQ_OR_ADL: missing={}, surviving={} ({} {})",
            missing_ex, surviving_ex, unwind_side, live_qty
        ));
        AsymmetricLegAlert {
            position_id: pos.id,
            opening_strategy_ids: pos.opening_strategy_ids.clone(),
            scoped_accounts: pos.scoped_accounts.clone(),
            symbol: pos.symbol.clone(),
            missing_exchange: missing_ex,
            surviving_exchange: surviving_ex,
            surviving_instrument: surviving_inst,
            unwind_side,
            unwind_qty: live_qty.normalize(),
            detected_at_ms: now_ms,
        }
    }

    fn enqueue_asymmetric_alerts(&self, alerts: Vec<AsymmetricLegAlert>) {
        let mut guard = self.asymmetric_alerts.write();
        for alert in alerts {
            if !guard.iter().any(|a| a.position_id == alert.position_id) {
                guard.push(alert);
            }
        }
    }

    /// 针对单腿被强平或 ADL 后残存的裸露腿执行有界 `±150 bps` `IocLimit` 紧急平仓（包裹子账户作用域与 `Ambiguous` 对账），并产出带 `[PAUSE_STRATEGY_ALERT]` 标记的执行回报。
    pub async fn unwind_asymmetric_surviving_leg(
        &self,
        alert: &AsymmetricLegAlert,
        store: &MarketStore,
        executor: Arc<dyn ExchangeExecutor>,
        vault: Option<&CredentialVault>,
    ) -> ExecutionReport {
        let now_ms = Utc::now().timestamp_millis();
        let ref_px_opt = store
            .get_book(
                alert.surviving_exchange,
                &alert.symbol,
                alert.surviving_instrument,
            )
            .and_then(|b| match alert.unwind_side {
                Side::Buy => b.best_ask().map(|l| l.price),
                Side::Sell => b.best_bid().map(|l| l.price),
            })
            .filter(|p| *p > Decimal::ZERO)
            .or_else(|| {
                self.positions
                    .read()
                    .iter()
                    .find(|p| p.id == alert.position_id)
                    .map(|p| p.current_perp_price.max(p.entry_perp_price))
                    .filter(|p| *p > Decimal::ZERO)
            });
        let Some(ref_px) = ref_px_opt else {
            return ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_id: Uuid::new_v4(),
                execution_instance_id: alert.opening_strategy_ids.first().cloned(),
                opportunity_id: alert.position_id,
                round_trip_id: alert.position_id,
                execution_role: crate::types::ExecutionRole::Rollback,
                cost_model_version: None,
                strategy: StrategyKind::FundingRate,
                summary: format!(
                    "{} Asymmetric ADL Unwind Aborted (missing valid market/entry price on {})",
                    alert.symbol, alert.surviving_exchange
                ),
                status: ExecutionStatus::RollbackFailed,
                notional_usd: Decimal::ZERO,
                calibrated_ev_usd: None,
                realized_pnl_usd: Decimal::ZERO,
                total_fees_usd: Decimal::ZERO,
                leg_results: Vec::new(),
                rollback_results: Vec::new(),
                total_latency_us: 0,
                timestamp_ms: now_ms,
                notes: format!(
                    "[PAUSE_STRATEGY_ALERT][ASYMMETRIC_ADL_NO_PRICE:{}] missing={} surviving={}",
                    alert.position_id, alert.missing_exchange, alert.surviving_exchange
                ),
            };
        };
        let target_qty = if let Some(ref cat) = *self.catalog.read() {
            cat.get(
                alert.surviving_exchange,
                &alert.symbol,
                alert.surviving_instrument,
            )
            .map(|spec| spec.floor_base_qty(alert.unwind_qty))
            .filter(|q| *q > Decimal::ZERO)
            .unwrap_or(alert.unwind_qty)
        } else {
            alert.unwind_qty
        };
        let collar_px = self.compute_bounded_exit_limit_price(
            alert.surviving_exchange,
            &alert.symbol,
            alert.surviving_instrument,
            alert.unwind_side,
            ref_px,
        );
        let req = OrderRequest {
            client_order_id: crate::execution::next_neutral_client_order_id('a'),
            exchange: alert.surviving_exchange,
            symbol: alert.symbol.clone(),
            instrument: alert.surviving_instrument,
            side: alert.unwind_side,
            order_type: OrderType::IocLimit,
            quantity: target_qty,
            limit_price: Some(collar_px),
            decision_expected_price: None,
            is_rollback: true,
            reduce_only: alert.surviving_instrument == InstrumentType::Perp,
            effective_leverage: Decimal::ONE,
        };
        let res = Self::execute_scoped_exit_leg(
            &executor,
            Some(store),
            vault,
            &alert.scoped_accounts,
            0,
            req,
        )
        .await;
        let fully_unwound = res.success
            && !res.is_ambiguous()
            && (res.filled_qty + EXIT_FILL_EPSILON >= target_qty);
        let mut persisted_opt = None;
        let mut convert_candidate: Option<(HedgedPosition, Decimal, Decimal)> = None;
        {
            let mut guard = self.positions.write();
            if let Some(pos) = guard.iter_mut().find(|p| p.id == alert.position_id) {
                pos.total_fees_usd = (pos.total_fees_usd + res.fee_usd).round_dp(4);
                if fully_unwound {
                    pos.status = PositionStatus::Closed;
                    pos.closed_at_ms = Some(now_ms);
                    pos.close_reason = Some(format!(
                        "ASYMMETRIC_SINGLE_LEG_UNWOUND: missing={}, unwound={} qty={}",
                        alert.missing_exchange, alert.surviving_exchange, res.filled_qty
                    ));
                    persisted_opt = Some(pos.clone());
                } else {
                    let rem = (pos.base_qty - res.filled_qty).max(Decimal::ZERO).normalize();
                    pos.base_qty = rem;
                    if !res.is_ambiguous() && rem > EXIT_FILL_EPSILON {
                        let (rem_long, rem_short) = if alert.unwind_side == Side::Sell {
                            (rem, Decimal::ZERO)
                        } else {
                            (Decimal::ZERO, rem)
                        };
                        convert_candidate = Some((pos.clone(), rem_long, rem_short));
                    } else {
                        persisted_opt = Some(pos.clone());
                    }
                }
            }
            if persisted_opt.is_some() {
                Self::prune_closed_hedged_positions_locked(&mut guard);
            }
        }
        if let Some((cand_pos, rem_long, rem_short)) = convert_candidate {
            let _ = self.convert_hedged_residual_legs_to_degraded_directional(
                cand_pos,
                rem_long,
                rem_short,
                format!(
                    "CONVERTED_TO_DEGRADED_DIRECTIONAL_ESCAPE: ADL surviving leg partial unwind transferred to escape channel (surviving={})",
                    alert.surviving_exchange
                ),
            );
        } else if let Some(ref saved) = persisted_opt {
            self.persist_position_logged(saved, "unwind_asymmetric_surviving_leg");
            if saved.status == PositionStatus::Closed {
                self.clear_hedged_reduce_only_freezes_if_no_degraded(saved);
            }
        }
        let fx = store
            .try_venue_quote_to_usdt_rate_at(
                alert.surviving_exchange,
                &alert.symbol,
                InstrumentType::Perp,
                now_ms,
            )
            .filter(|r| *r > Decimal::ZERO);
        let notional = fx
            .map(|rate| (res.filled_qty.max(target_qty) * ref_px * rate).round_dp(2))
            .unwrap_or(Decimal::ZERO);
        ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            execution_instance_id: alert.opening_strategy_ids.first().cloned(),
            opportunity_id: alert.position_id,
            round_trip_id: alert.position_id,
            execution_role: crate::types::ExecutionRole::Exit,
            cost_model_version: None,
            strategy: StrategyKind::FundingRate,
            summary: format!(
                "{} Asymmetric ADL Surviving-Leg Unwind ({:?} {} qty={}, ok={})",
                alert.symbol,
                alert.unwind_side,
                alert.surviving_exchange,
                res.filled_qty,
                fully_unwound
            ),
            status: if fully_unwound {
                ExecutionStatus::Filled
            } else {
                ExecutionStatus::RollbackFailed
            },
            notional_usd: notional,
            calibrated_ev_usd: None,
            realized_pnl_usd: (-res.fee_usd).round_dp(4),
            total_fees_usd: res.fee_usd.round_dp(4),
            leg_results: vec![res],
            rollback_results: Vec::new(),
            total_latency_us: 0,
            timestamp_ms: now_ms,
            notes: format!(
                "[PAUSE_STRATEGY_ALERT][ASYMMETRIC_ADL_UNWIND:{}] missing={} surviving={}",
                alert.position_id, alert.missing_exchange, alert.surviving_exchange
            ),
        }
    }

    /// 在双腿盘口均已就绪时，从交易所实盘对冲净头寸重建本地跨所双永续持仓对象。
    pub(super) fn build_reconciled_hedged_position(
        sym: &str,
        legs: &[(ExchangeId, Decimal)],
        store: &MarketStore,
        now_ms: i64,
    ) -> Option<HedgedPosition> {
        let &(long_ex, long_qty) = legs.iter().find(|(_, q)| *q > Decimal::ZERO)?;
        let &(short_ex, short_qty) = legs
            .iter()
            .find(|(e, q)| *e != long_ex && *q < Decimal::ZERO)?;
        let hedged_qty = long_qty.min(short_qty.abs()).round_dp(6);
        if hedged_qty <= Decimal::ZERO {
            return None;
        }
        let long_px = store
            .get_book(long_ex, sym, InstrumentType::Perp)
            .and_then(|b| b.mid_price())
            .filter(|px| *px > Decimal::ZERO)?;
        let short_px = store
            .get_book(short_ex, sym, InstrumentType::Perp)
            .and_then(|b| b.mid_price())
            .filter(|px| *px > Decimal::ZERO)?;
        let long_hrs = store.funding_interval_hours(long_ex, sym).max(1);
        let short_hrs = store.funding_interval_hours(short_ex, sym).max(1);
        let init_apr = match (
            store.get_funding(long_ex, sym),
            store.get_funding(short_ex, sym),
        ) {
            (Some(lft), Some(sft)) => (sft.annualized_yield_pct_for_interval(short_hrs)
                - lft.annualized_yield_pct_for_interval(long_hrs))
            .round_dp(2),
            _ => Decimal::ZERO,
        };
        let long_fx = store
            .try_venue_quote_to_usdt_rate_at(long_ex, sym, InstrumentType::Perp, now_ms)
            .filter(|r| *r > Decimal::ZERO)?;
        let short_fx = store
            .try_venue_quote_to_usdt_rate_at(short_ex, sym, InstrumentType::Perp, now_ms)
            .filter(|r| *r > Decimal::ZERO)?;
        let long_px_usdt = long_px * long_fx;
        let short_px_usdt = short_px * short_fx;
        let init_basis_bps = if long_px_usdt > Decimal::ZERO {
            (((short_px_usdt - long_px_usdt) / long_px_usdt) * dec!(10000)).round_dp(2)
        } else {
            Decimal::ZERO
        };
        let mut rebuilt = HedgedPosition {
            opening_strategy_ids: Vec::new(),
            scoped_accounts: BTreeMap::new(),
            id: Uuid::new_v4(),
            exchange: long_ex,
            short_exchange: Some(short_ex),
            long_instrument: InstrumentType::Perp,
            position_archetype: "cross_perp_funding".to_string(),
            algorithm: AlgorithmId::CrossPerpFundingArb,
            exit_plan: None,
            target_exit_basis_bps: None,
            symbol: sym.to_string(),
            status: PositionStatus::Open,
            base_qty: hedged_qty,
            notional_usd: (hedged_qty * long_px).round_dp(2),
            entry_spot_price: long_px,
            entry_perp_price: short_px,
            entry_basis_bps: init_basis_bps,
            current_spot_price: long_px,
            current_perp_price: short_px,
            current_basis_bps: init_basis_bps,
            current_apr_pct: init_apr,
            leverage: Decimal::ONE,
            margin_ratio_pct: dec!(18.5),
            distance_to_liq_pct: dec!(98.2),
            adl_lights: 2,
            breakeven_days: dec!(1.5),
            funding_interval_hours: long_hrs.min(short_hrs),
            unrealized_basis_pnl_usd: Decimal::ZERO,
            accrued_funding_usd: Decimal::ZERO,
            funding_settlements_count: 0,
            last_settled_funding_ts_by_venue: BTreeMap::new(),
            last_authoritative_cum_funding_usd: None,
            pending_exit_legs: Vec::new(),
            pending_exit_sent_at_ms: None,
            total_fees_usd: Decimal::ZERO,
            net_pnl_usd: Decimal::ZERO,
            pnl_attribution: arb_types::PnlAttributionBreakdown::default(),
            opened_at_ms: now_ms,
            closed_at_ms: None,
            close_reason: None,
        };
        Self::refresh_position_risk_and_pnl(&mut rebuilt, Some(store));
        Some(rebuilt)
    }

}
