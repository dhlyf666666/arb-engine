//! 从盘 Post-Only 做市优先对冲状态机（含驻留期增量部分成交即时对冲、`client_order_id` 无 `exchange_order_id` 保底撤单、`>= 250ms` 低频 REST 轮询及有界 `±150 bps` `IocLimit` 领口）与三腿单所三角套利序列执行器（前置扣除 `+25 bps` 限价冻结缓冲）。

use super::*;
use crate::types::split_symbol;

struct RestingMakerMonitorOutcome {
    maker_res: LegExecutionResult,
    incremental_hedges: Vec<LegExecutionResult>,
    incremental_hedge_reqs: Vec<OrderRequest>,
    hedged_maker_base_qty: Decimal,
    hedge_aborted: bool,
}

impl ExecutionCoordinator {
    pub(super) async fn execute_maker_first_hedge(
        &self,
        opp: &ArbitrageOpportunity,
        instance_id: Option<&str>,
    ) -> ExecutionReport {
        let ctx = ExecCycleContext::new(opp, instance_id);
        let maker_leg = &opp.legs[0];
        let anchor_leg = &opp.legs[1];

        let mut maker_req = Self::build_post_only_request(maker_leg);
        self.stamp_instance_effective_leverage(ctx.instance_id, &mut maker_req);
        // 发单前强制持久化 `expected_legs_count = 2` 与真实 `instance_id`；若此时崩溃，WAL 恢复必将其识别为未配平双腿首腿平掉！
        if let Err(err) = self.persist_wal_intent(&ctx, vec![maker_req.clone()]).await {
            return self.fail_closed_on_wal_error(&ctx, err);
        }

        let raw_res0 = self
            .dispatch_tracked_order(ctx.instance_id, 0, maker_req.clone(), ctx.now_ms)
            .await;
        let init_res0 = self
            .resolve_ambiguous_leg_outcome(&maker_req, raw_res0, ctx.now_ms)
            .await;
        self.observe_live_leg_latency(&init_res0);
        if init_res0.is_ambiguous() {
            self.risk
                .trip_circuit_breaker("Post-Only maker order state unconfirmed after timeout");
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                opp.notional_usd,
                Decimal::ZERO,
                Decimal::ZERO,
                vec![init_res0],
                Vec::new(),
                "Ambiguous Post-Only maker order unconfirmed; halted to prevent naked resting fill",
            );
        }
        if !init_res0.success {
            self.record_leg_outcome(&init_res0, Utc::now().timestamp_millis());
            return ctx.report(
                ExecutionStatus::RejectedByRisk,
                opp.notional_usd,
                Decimal::ZERO,
                Decimal::ZERO,
                vec![init_res0],
                Vec::new(),
                "Post-Only passive order skipped/GTX-rejected before fill; zero fee & zero delta",
            );
        }

        let monitor = self
            .await_or_cancel_resting_maker(&ctx, &maker_req, init_res0, anchor_leg)
            .await;
        let res0 = monitor.maker_res;
        self.record_leg_outcome(&res0, Utc::now().timestamp_millis());

        if res0.is_ambiguous() {
            self.risk.trip_circuit_breaker(
                "Post-Only maker cancel and final state query both failed; order exposure unknown",
            );
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                opp.notional_usd,
                -res0.fee_usd,
                res0.fee_usd,
                vec![res0],
                Vec::new(),
                "CRITICAL: Maker cancel-vs-fill race unconfirmed (both cancel and query failed); circuit breaker engaged",
            );
        }
        if res0.filled_qty <= Decimal::ZERO {
            return ctx.report(
                ExecutionStatus::RejectedByRisk,
                opp.notional_usd,
                Decimal::ZERO,
                Decimal::ZERO,
                vec![res0],
                Vec::new(),
                "Post-Only passive order canceled on anchor move/timeout before fill; zero fee",
            );
        }

        self.settle_filled_maker_with_incremental_hedges(
            &ctx,
            &maker_req,
            res0,
            (maker_leg, anchor_leg),
            (
                monitor.incremental_hedges,
                monitor.incremental_hedge_reqs,
                monitor.hedged_maker_base_qty,
                monitor.hedge_aborted,
            ),
        )
        .await
    }

    /// 执行单腿震荡/被动做市 `Post-Only` 挂单入场：写 WAL 后挂单驻留，监听私有流成交通知并在检测到毒流跳变或逆向跑单时毫秒级撤单；零成交撤单或 `GTX` 拒单属于正常做市行为，返回 `RejectedByRisk` 且绝不计入连续失败熔断。
    pub(super) async fn execute_single_leg_passive_maker(
        &self,
        opp: &ArbitrageOpportunity,
        instance_id: Option<&str>,
    ) -> ExecutionReport {
        let ctx = ExecCycleContext::new(opp, instance_id);
        let maker_leg = &opp.legs[0];
        let mut maker_req = Self::build_post_only_request(maker_leg);
        self.stamp_instance_effective_leverage(ctx.instance_id, &mut maker_req);
        if let Some(raw_px) = maker_req.limit_price {
            let aligned = self.quantize_passive_maker_price(maker_leg, raw_px);
            if aligned > Decimal::ZERO {
                maker_req.limit_price = Some(aligned);
            }
        }
        if let Err(err) = self.persist_wal_intent(&ctx, vec![maker_req.clone()]).await {
            return self.fail_closed_on_wal_error(&ctx, err);
        }

        let raw_res0 = self
            .dispatch_tracked_order(ctx.instance_id, 0, maker_req.clone(), ctx.now_ms)
            .await;
        let init_res0 = self
            .resolve_ambiguous_leg_outcome(&maker_req, raw_res0, ctx.now_ms)
            .await;
        self.observe_live_leg_latency(&init_res0);
        if init_res0.is_ambiguous() {
            self.risk.trip_circuit_breaker(
                "Single-leg Post-Only maker order remained ambiguous after reconciliation",
            );
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                opp.notional_usd,
                Decimal::ZERO,
                Decimal::ZERO,
                vec![init_res0],
                Vec::new(),
                "Ambiguous single-leg Post-Only maker order unconfirmed; circuit breaker engaged",
            );
        }
        if !init_res0.success {
            self.record_leg_outcome(&init_res0, Utc::now().timestamp_millis());
            return ctx.report(
                ExecutionStatus::RejectedByRisk,
                opp.notional_usd,
                Decimal::ZERO,
                Decimal::ZERO,
                vec![init_res0],
                Vec::new(),
                "Single-leg Post-Only passive quote skipped/GTX-rejected before fill; zero delta",
            );
        }

        let res0 = self
            .await_or_cancel_single_passive_maker(&ctx, &maker_req, maker_leg, init_res0)
            .await;
        self.record_leg_outcome(&res0, Utc::now().timestamp_millis());
        self.finalize_single_passive_maker_report(&ctx, maker_leg, res0)
    }

    async fn await_or_cancel_single_passive_maker(
        &self,
        ctx: &ExecCycleContext<'_>,
        maker_req: &OrderRequest,
        maker_leg: &PlannedLeg,
        mut res0: LegExecutionResult,
    ) -> LegExecutionResult {
        if res0.filled_qty >= maker_req.quantity {
            return res0;
        }
        let mut ord_id = res0.exchange_order_id.clone().unwrap_or_default();
        let is_live = self.config_mgr.get_arc().execution_mode == ExecutionMode::Live;
        let max_rest_ms = Self::resolve_maker_max_rest_ms(ctx.opp, is_live);
        let fill_notifier = self.executor.fill_notifier();
        let rest_start = Instant::now();
        let mut last_rest_poll = Instant::now();

        loop {
            let rested_ms = rest_start.elapsed().as_millis() as u64;
            if !self.is_single_passive_quote_viable(maker_leg, maker_req)
                || rested_ms >= max_rest_ms
            {
                self.cancel_and_finalize_resting_maker(maker_req, &ord_id, &mut res0)
                    .await;
                break;
            }
            let woke_by_ws = match fill_notifier.as_ref() {
                Some(notify) => {
                    tokio::select! {
                        biased;
                        _ = notify.notified() => true,
                        _ = tokio::time::sleep(Duration::from_millis(MAKER_GUARD_POLL_MS)) => false,
                    }
                }
                None => {
                    tokio::time::sleep(Duration::from_millis(MAKER_GUARD_POLL_MS)).await;
                    false
                }
            };
            let poll_due =
                last_rest_poll.elapsed() >= Duration::from_millis(MIN_MAKER_REST_POLL_INTERVAL_MS);
            if woke_by_ws || poll_due {
                last_rest_poll = Instant::now();
                if let Some(prog) = self.poll_tracked_maker_order(maker_req, &ord_id).await {
                    if ord_id.is_empty() && !prog.exchange_order_id.is_empty() {
                        ord_id = prog.exchange_order_id.clone();
                        res0.exchange_order_id = Some(ord_id.clone());
                    }
                    self.apply_maker_progress_to_result(&mut res0, maker_req, &prog);
                    if prog.is_terminal || res0.filled_qty >= maker_req.quantity {
                        break;
                    }
                }
            }
        }
        if res0.filled_qty > Decimal::ZERO {
            if let Some(ref mut micro) = res0.execution_microstructure {
                if let Some(book) = self.store.get_book(
                    maker_req.exchange,
                    &maker_req.symbol,
                    maker_req.instrument,
                ) {
                    micro.fill_best_bid = book.best_bid().map(|l| l.price);
                    micro.fill_best_ask = book.best_ask().map(|l| l.price);
                }
            }
        }
        res0
    }

    fn is_single_passive_quote_viable(&self, leg: &PlannedLeg, req: &OrderRequest) -> bool {
        const MAX_RUNAWAY_DRIFT_BPS: Decimal = dec!(12.0);
        let now_ms = Utc::now().timestamp_millis();
        if self
            .store
            .detect_adverse_toxic_jump(leg.exchange, &leg.symbol, leg.side.opposite(), now_ms)
            .is_some()
        {
            return false;
        }
        let Some(limit_px) = req.limit_price.filter(|p| *p > Decimal::ZERO) else {
            return false;
        };
        let Some(book) = self.store.get_book(leg.exchange, &leg.symbol, leg.instrument) else {
            return false;
        };
        let runaway_bps = match leg.side {
            Side::Buy => book
                .best_bid()
                .map(|b| ((b.price - limit_px) / limit_px) * dec!(10000)),
            Side::Sell => book
                .best_ask()
                .map(|a| ((limit_px - a.price) / limit_px) * dec!(10000)),
        };
        runaway_bps.is_some_and(|d| d <= MAX_RUNAWAY_DRIFT_BPS)
    }

    fn quantize_passive_maker_price(&self, leg: &PlannedLeg, raw_px: Decimal) -> Decimal {
        if let Some(ref cat) = *self.catalog.read() {
            if let Some(spec) = cat.get(leg.exchange, &leg.symbol, leg.instrument) {
                let tick = spec.price_tick;
                if tick > Decimal::ZERO && raw_px > Decimal::ZERO {
                    let steps = match leg.side {
                        Side::Buy => (raw_px / tick).floor(),
                        Side::Sell => (raw_px / tick).ceil(),
                    };
                    let aligned = (steps * tick).normalize();
                    if aligned > Decimal::ZERO {
                        return aligned;
                    }
                }
            }
        }
        raw_px.normalize()
    }

    fn finalize_single_passive_maker_report(
        &self,
        ctx: &ExecCycleContext<'_>,
        maker_leg: &PlannedLeg,
        res0: LegExecutionResult,
    ) -> ExecutionReport {
        if res0.is_ambiguous() {
            self.risk.trip_circuit_breaker(
                "Single-leg Post-Only maker cancel and state query both failed",
            );
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                ctx.opp.notional_usd,
                -res0.fee_usd,
                res0.fee_usd,
                vec![res0],
                Vec::new(),
                "Ambiguous single-leg Post-Only cancel race; circuit breaker engaged",
            );
        }
        if res0.filled_qty <= Decimal::ZERO {
            return ctx.report(
                ExecutionStatus::RejectedByRisk,
                ctx.opp.notional_usd,
                Decimal::ZERO,
                Decimal::ZERO,
                vec![res0],
                Vec::new(),
                "Single-leg Post-Only passive quote canceled on drift/timeout before fill; zero fee",
            );
        }
        self.risk.record_execution_success();
        let now_ms = Utc::now().timestamp_millis();
        let filled_notional_usd = self
            .quote_notional_to_usd(
                maker_leg.exchange,
                &maker_leg.symbol,
                maker_leg.instrument,
                res0.filled_qty * res0.avg_fill_price,
                now_ms,
            )
            .unwrap_or(ctx.opp.notional_usd)
            .round_dp(2);
        let fees = res0.fee_usd.round_dp(4);
        ctx.report(
            ExecutionStatus::Filled,
            filled_notional_usd,
            -fees,
            fees,
            vec![res0],
            Vec::new(),
            "Single-leg Post-Only passive Maker Perp order filled",
        )
    }

    async fn await_or_cancel_resting_maker(
        &self,
        ctx: &ExecCycleContext<'_>,
        maker_req: &OrderRequest,
        mut res0: LegExecutionResult,
        anchor_leg: &PlannedLeg,
    ) -> RestingMakerMonitorOutcome {
        let mut incremental_hedges = Vec::new();
        let mut incremental_hedge_reqs = Vec::new();
        let mut hedged_maker_base_qty = Decimal::ZERO;
        let mut hedge_aborted = false;

        if res0.filled_qty >= maker_req.quantity {
            return RestingMakerMonitorOutcome {
                maker_res: res0,
                incremental_hedges,
                incremental_hedge_reqs,
                hedged_maker_base_qty,
                hedge_aborted,
            };
        }

        // 即使回执未携带 `exchange_order_id`（为空字符串），也绝不弃单！后续查单与撤单统一凭 `maker_req.client_order_id` 驱动！
        let mut ord_id = res0.exchange_order_id.clone().unwrap_or_default();
        let is_live = self.config_mgr.get_arc().execution_mode == ExecutionMode::Live;
        let max_rest_ms = Self::resolve_maker_max_rest_ms(ctx.opp, is_live);
        let fill_notifier = self.executor.fill_notifier();
        let rest_start = Instant::now();
        let mut last_rest_poll = Instant::now();

        loop {
            if let Some(aborted) = self
                .try_hedge_maker_partial_fill_incrementally(
                    ctx,
                    maker_req,
                    &res0,
                    anchor_leg,
                    &mut hedged_maker_base_qty,
                    &mut incremental_hedges,
                    &mut incremental_hedge_reqs,
                )
                .await
            {
                if aborted {
                    hedge_aborted = true;
                    self.cancel_and_finalize_resting_maker(maker_req, &ord_id, &mut res0)
                        .await;
                    break;
                }
            }

            let rested_ms = rest_start.elapsed().as_millis() as u64;
            if !self.is_anchor_hedge_still_viable(ctx.opp, is_live, rested_ms)
                || rested_ms >= max_rest_ms
            {
                self.cancel_and_finalize_resting_maker(maker_req, &ord_id, &mut res0)
                    .await;
                break;
            }

            let woke_by_ws_fill = match fill_notifier.as_ref() {
                Some(notify) => {
                    tokio::select! {
                        biased;
                        _ = notify.notified() => true,
                        _ = tokio::time::sleep(Duration::from_millis(MAKER_GUARD_POLL_MS)) => false,
                    }
                }
                None => {
                    tokio::time::sleep(Duration::from_millis(MAKER_GUARD_POLL_MS)).await;
                    false
                }
            };

            let rest_poll_due =
                last_rest_poll.elapsed() >= Duration::from_millis(MIN_MAKER_REST_POLL_INTERVAL_MS);
            if woke_by_ws_fill || rest_poll_due {
                last_rest_poll = Instant::now();
                if let Some(prog) = self.poll_tracked_maker_order(maker_req, &ord_id).await {
                    if ord_id.is_empty() && !prog.exchange_order_id.is_empty() {
                        ord_id = prog.exchange_order_id.clone();
                        res0.exchange_order_id = Some(ord_id.clone());
                    }
                    self.apply_maker_progress_to_result(&mut res0, maker_req, &prog);
                    if prog.is_terminal || res0.filled_qty >= maker_req.quantity {
                        break;
                    }
                }
            }
        }

        RestingMakerMonitorOutcome {
            maker_res: res0,
            incremental_hedges,
            incremental_hedge_reqs,
            hedged_maker_base_qty,
            hedge_aborted,
        }
    }

    /// 当被动 Maker 挂单在驻留期已产生超过交易所 `min_qty` 与 `min_notional` 的部分成交时，立即发射增量 Anchor 对冲单消除长达 3.5 秒的裸敞口。
    #[allow(clippy::too_many_arguments)]
    async fn try_hedge_maker_partial_fill_incrementally(
        &self,
        ctx: &ExecCycleContext<'_>,
        maker_req: &OrderRequest,
        res0: &LegExecutionResult,
        anchor_leg: &PlannedLeg,
        hedged_maker_base_qty: &mut Decimal,
        incremental_hedges: &mut Vec<LegExecutionResult>,
        incremental_hedge_reqs: &mut Vec<OrderRequest>,
    ) -> Option<bool> {
        let net_filled = self.effective_unwindable_qty(res0);
        let unhedged_raw = (net_filled - *hedged_maker_base_qty).max(Decimal::ZERO);
        if unhedged_raw <= RESIDUAL_DELTA_TOLERANCE_QTY || res0.filled_qty >= maker_req.quantity {
            return None;
        }
        let step_qty = self.quantize_qty_for_venue(
            anchor_leg.exchange,
            &anchor_leg.symbol,
            anchor_leg.instrument,
            unhedged_raw,
        );
        let (min_qty, min_notional) = self.venue_min_order_thresholds(
            anchor_leg.exchange,
            &anchor_leg.symbol,
            anchor_leg.instrument,
        );
        if step_qty <= Decimal::ZERO || step_qty < min_qty {
            return None;
        }
        let ref_px = self
            .store
            .get_book(anchor_leg.exchange, &anchor_leg.symbol, anchor_leg.instrument)
            .and_then(|b| match anchor_leg.side {
                Side::Buy => b.best_ask().map(|l| l.price),
                Side::Sell => b.best_bid().map(|l| l.price),
            })
            .unwrap_or(anchor_leg.expected_price);
        let step_notional_usd = self
            .quote_notional_to_usd(
                anchor_leg.exchange,
                &anchor_leg.symbol,
                anchor_leg.instrument,
                step_qty * ref_px,
                Utc::now().timestamp_millis(),
            )
            .unwrap_or(Decimal::ZERO);
        if step_notional_usd < min_notional {
            return None;
        }

        let is_live = self.config_mgr.get_arc().execution_mode == ExecutionMode::Live;
        let mut inc_req = self.build_adaptive_taker_request(anchor_leg, step_qty, false, is_live);
        self.stamp_instance_effective_leverage(ctx.instance_id, &mut inc_req);
        let mut wal_legs = vec![maker_req.clone()];
        wal_legs.extend(incremental_hedge_reqs.iter().cloned());
        wal_legs.push(inc_req.clone());
        if self.persist_wal_intent(ctx, wal_legs).await.is_err() {
            return Some(true);
        }

        let sent_ms = Utc::now().timestamp_millis();
        let raw_inc = self
            .dispatch_tracked_order(ctx.instance_id, 1, inc_req.clone(), sent_ms)
            .await;
        let inc_res = self
            .resolve_ambiguous_leg_outcome(&inc_req, raw_inc, sent_ms)
            .await;
        self.observe_live_leg_latency(&inc_res);
        self.record_leg_outcome(&inc_res, Utc::now().timestamp_millis());
        incremental_hedge_reqs.push(inc_req);

        if inc_res.is_ambiguous() || !inc_res.success {
            incremental_hedges.push(inc_res);
            return Some(true);
        }
        *hedged_maker_base_qty += inc_res.filled_qty;
        incremental_hedges.push(inc_res);
        Some(false)
    }

    async fn cancel_and_finalize_resting_maker(
        &self,
        maker_req: &OrderRequest,
        ord_id: &str,
        res0: &mut LegExecutionResult,
    ) {
        let cancel_opt = self.cancel_tracked_maker_order(maker_req, ord_id).await;
        match cancel_opt {
            Some(prog) if prog.is_terminal => {
                self.apply_maker_progress_to_result(res0, maker_req, &prog);
            }
            Some(partial_prog) => {
                self.apply_maker_progress_to_result(res0, maker_req, &partial_prog);
                self.recover_post_cancel_maker_state(maker_req, ord_id, res0)
                    .await;
            }
            None => {
                self.recover_post_cancel_maker_state(maker_req, ord_id, res0)
                    .await;
            }
        }
    }

    async fn recover_post_cancel_maker_state(
        &self,
        maker_req: &OrderRequest,
        ord_id: &str,
        res0: &mut LegExecutionResult,
    ) {
        if let Some(final_prog) = self
            .query_final_maker_state_after_cancel_race(maker_req, ord_id)
            .await
        {
            self.apply_maker_progress_to_result(res0, maker_req, &final_prog);
            if !final_prog.is_terminal && res0.filled_qty < maker_req.quantity {
                res0.certainty = OrderDeliveryCertainty::AmbiguousTimeout;
                let _ = self
                    .order_fsm
                    .mark_ambiguous(&maker_req.client_order_id, Utc::now().timestamp_millis());
            }
        } else {
            res0.certainty = OrderDeliveryCertainty::AmbiguousTimeout;
            let _ = self
                .order_fsm
                .mark_ambiguous(&maker_req.client_order_id, Utc::now().timestamp_millis());
        }
    }

    pub(super) fn resolve_maker_max_rest_ms(opp: &ArbitrageOpportunity, is_live: bool) -> u64 {
        if !is_live {
            return PAPER_MAKER_MAX_REST_MS;
        }
        let jitter = (opp.id.as_u128() as u64) % LIVE_MAKER_REST_JITTER_SPAN_MS;
        LIVE_MAKER_BASE_MAX_REST_MS + jitter
    }

    async fn query_final_maker_state_after_cancel_race(
        &self,
        maker_req: &OrderRequest,
        ord_id: &str,
    ) -> Option<crate::types::MakerOrderProgress> {
        if let Some(q) = self.poll_tracked_maker_order(maker_req, ord_id).await {
            return Some(q);
        }
        let rec = self
            .executor
            .reconcile_ambiguous_order(maker_req, Utc::now().timestamp_millis())
            .await?;
        self.sync_maker_progress_to_fsm(maker_req, &rec);
        Some(rec)
    }

    pub(super) fn apply_maker_progress_to_result(
        &self,
        res0: &mut LegExecutionResult,
        maker_req: &OrderRequest,
        prog: &crate::types::MakerOrderProgress,
    ) {
        res0.filled_qty = prog.filled_qty.normalize();
        if prog.avg_fill_price > Decimal::ZERO {
            res0.avg_fill_price = prog.avg_fill_price.normalize();
        } else if prog.filled_qty > Decimal::ZERO && maker_req.order_type == OrderType::PostOnly {
            if let Some(lim_px) = maker_req.limit_price.filter(|&p| p > Decimal::ZERO) {
                res0.avg_fill_price = lim_px.normalize();
            }
        }
        if !prog.exchange_order_id.is_empty() && res0.exchange_order_id.is_none() {
            res0.exchange_order_id = Some(prog.exchange_order_id.clone());
        }
        let fee_rate = self
            .config_mgr
            .get_arc()
            .exchanges
            .maker_fee_rate_for(maker_req.exchange, &maker_req.symbol, maker_req.instrument);
        let now_ms = Utc::now().timestamp_millis();
        let notional_usd = self
            .quote_notional_to_usd(
                maker_req.exchange,
                &maker_req.symbol,
                maker_req.instrument,
                res0.filled_qty * res0.avg_fill_price,
                now_ms,
            )
            .unwrap_or(Decimal::ZERO);
        res0.fee_usd = (notional_usd * fee_rate).round_dp(6);
        res0.authoritative_fee_usd = if res0.filled_qty <= Decimal::ZERO {
            None
        } else {
            self.store
                .resolve_reported_fee_usd(crate::market::store::ReportedFillFeeInput {
                    exchange: maker_req.exchange,
                    symbol: &maker_req.symbol,
                    instrument: maker_req.instrument,
                    filled_qty: res0.filled_qty,
                    avg_fill_price: res0.avg_fill_price,
                    reported_fee: prog.reported_fee,
                    reported_fee_asset: prog.reported_fee_asset.as_deref(),
                    now_ms,
                })
                .or(res0.authoritative_fee_usd)
        };
        res0.fee_in_base_qty =
            Self::compute_reconciled_spot_buy_fee_in_base(maker_req, res0.filled_qty, fee_rate, prog);
    }

    pub(super) fn is_anchor_hedge_still_viable(
        &self,
        opp: &ArbitrageOpportunity,
        is_live: bool,
        rested_ms: u64,
    ) -> bool {
        let (Some(maker_leg), Some(anchor_leg)) = (opp.legs.first(), opp.legs.get(1)) else {
            return false;
        };
        let now_ms = Utc::now().timestamp_millis();
        if self
            .store
            .detect_adverse_toxic_jump(
                anchor_leg.exchange,
                &anchor_leg.symbol,
                anchor_leg.side,
                now_ms,
            )
            .is_some()
        {
            return false;
        }
        let Some(anchor_book) =
            self.store
                .get_book(anchor_leg.exchange, &anchor_leg.symbol, anchor_leg.instrument)
        else {
            return false;
        };
        let Some(gross_bps) =
            self.compute_maker_anchor_gross_bps(maker_leg, anchor_leg, &anchor_book, now_ms)
        else {
            return false;
        };
        if opp.strategy == StrategyKind::FundingRate {
            return gross_bps >= dec!(-5.0);
        }
        let floor_bps =
            self.compute_maker_cancel_floor_bps(maker_leg.exchange, is_live, rested_ms);
        if opp.resolved_algorithm() == AlgorithmId::LeadLagMakerBasisMr {
            return Self::check_lead_lag_anchor_drift(opp, anchor_leg, &anchor_book, floor_bps);
        }
        (gross_bps - opp.estimated_cost_bps) >= floor_bps
    }

    pub(super) fn compute_maker_anchor_gross_bps(
        &self,
        maker_leg: &PlannedLeg,
        anchor_leg: &PlannedLeg,
        anchor_book: &crate::types::OrderBookSnapshot,
        now_ms: i64,
    ) -> Option<Decimal> {
        let maker_px_usdt = self.quote_notional_to_usd(
            maker_leg.exchange,
            &maker_leg.symbol,
            maker_leg.instrument,
            maker_leg.expected_price,
            now_ms,
        )?;
        if maker_px_usdt <= Decimal::ZERO {
            return None;
        }
        match maker_leg.side {
            Side::Buy => {
                let anchor_bid_usdt = self.quote_notional_to_usd(
                    anchor_leg.exchange,
                    &anchor_leg.symbol,
                    anchor_leg.instrument,
                    anchor_book.best_bid()?.price,
                    now_ms,
                )?;
                Some(((anchor_bid_usdt - maker_px_usdt) / maker_px_usdt) * dec!(10000))
            }
            Side::Sell => {
                let anchor_ask_usdt = self.quote_notional_to_usd(
                    anchor_leg.exchange,
                    &anchor_leg.symbol,
                    anchor_leg.instrument,
                    anchor_book.best_ask()?.price,
                    now_ms,
                )?;
                (anchor_ask_usdt > Decimal::ZERO)
                    .then(|| ((maker_px_usdt - anchor_ask_usdt) / anchor_ask_usdt) * dec!(10000))
            }
        }
    }

    pub(super) fn compute_maker_cancel_floor_bps(
        &self,
        maker_exchange: ExchangeId,
        is_live: bool,
        rested_ms: u64,
    ) -> Decimal {
        let maker_rtt_ms = self.venue_rtt_ms(maker_exchange);
        let rtt_lead_cushion = if is_live && maker_rtt_ms > HIGH_RTT_ADAPTIVE_THRESHOLD_MS {
            let excess_ms = Decimal::from(maker_rtt_ms - HIGH_RTT_ADAPTIVE_THRESHOLD_MS);
            (excess_ms * dec!(0.004)).min(MAX_RTT_CANCEL_LEAD_CUSHION_BPS)
        } else {
            Decimal::ZERO
        };
        if is_live && rested_ms < LIVE_MAKER_MIN_SOFT_CANCEL_REST_MS {
            LIVE_MAKER_EMERGENCY_TOXIC_FLOOR_BPS + (rtt_lead_cushion * dec!(0.5))
        } else {
            MAKER_CANCEL_FLOOR_NET_BPS + rtt_lead_cushion
        }
    }

    pub(super) fn check_lead_lag_anchor_drift(
        opp: &ArbitrageOpportunity,
        anchor_leg: &PlannedLeg,
        anchor_book: &crate::types::OrderBookSnapshot,
        floor_bps: Decimal,
    ) -> bool {
        let anchor_exp = anchor_leg.expected_price;
        if anchor_exp <= Decimal::ZERO {
            return false;
        }
        let drift_opt = match anchor_leg.side {
            Side::Sell => anchor_book
                .best_bid()
                .map(|b| ((b.price - anchor_exp) / anchor_exp) * dec!(10000)),
            Side::Buy => anchor_book
                .best_ask()
                .map(|a| ((anchor_exp - a.price) / anchor_exp) * dec!(10000)),
        };
        drift_opt.is_some_and(|drift| (opp.effective_ranking_bps() + drift) >= floor_bps)
    }

    async fn settle_filled_maker_with_incremental_hedges(
        &self,
        ctx: &ExecCycleContext<'_>,
        maker_req: &OrderRequest,
        res0: LegExecutionResult,
        legs: (&PlannedLeg, &PlannedLeg),
        inc_state: (
            Vec<LegExecutionResult>,
            Vec<OrderRequest>,
            Decimal,
            bool,
        ),
    ) -> ExecutionReport {
        let (maker_leg, anchor_leg) = legs;
        let (mut inc_hedges, mut inc_reqs, hedged_qty, hedge_aborted) = inc_state;

        if inc_hedges.is_empty() {
            return self
                .hedge_filled_maker_leg(ctx, maker_req, res0, (maker_leg, anchor_leg))
                .await;
        }

        if let Some(ambig) = inc_hedges.iter().find(|r| r.is_ambiguous()).cloned() {
            self.risk.trip_circuit_breaker(
                "Incremental Anchor hedge order state ambiguous after reconciliation",
            );
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                (res0.filled_qty * res0.avg_fill_price).round_dp(2),
                -res0.fee_usd,
                res0.fee_usd,
                vec![res0, ambig],
                Vec::new(),
                "Ambiguous incremental Anchor hedge unconfirmed; halted blind unwind",
            );
        }

        let total_net_maker = self.effective_unwindable_qty(&res0);
        let remaining_unhedged = (total_net_maker - hedged_qty).max(Decimal::ZERO);
        let rem_hedge_qty = self.quantize_qty_for_venue(
            anchor_leg.exchange,
            &anchor_leg.symbol,
            anchor_leg.instrument,
            remaining_unhedged,
        );
        let (min_qty, _) = self.venue_min_order_thresholds(
            anchor_leg.exchange,
            &anchor_leg.symbol,
            anchor_leg.instrument,
        );

        if !hedge_aborted && rem_hedge_qty >= min_qty && rem_hedge_qty > Decimal::ZERO {
            let is_live = self.config_mgr.get_arc().execution_mode == ExecutionMode::Live;
            let mut rem_req =
                self.build_adaptive_taker_request(anchor_leg, rem_hedge_qty, false, is_live);
            self.stamp_instance_effective_leverage(ctx.instance_id, &mut rem_req);
            let mut wal_legs = vec![maker_req.clone()];
            wal_legs.extend(inc_reqs.iter().cloned());
            wal_legs.push(rem_req.clone());
            if let Err(err) = self.persist_wal_intent(ctx, wal_legs).await {
                return self.fail_closed_on_wal_error(ctx, err);
            }
            let sent_ms = Utc::now().timestamp_millis();
            let raw_rem = self
                .dispatch_tracked_order(ctx.instance_id, 1, rem_req.clone(), sent_ms)
                .await;
            let rem_res = self
                .resolve_ambiguous_leg_outcome(&rem_req, raw_rem, sent_ms)
                .await;
            self.observe_live_leg_latency(&rem_res);
            self.record_leg_outcome(&rem_res, Utc::now().timestamp_millis());
            inc_reqs.push(rem_req);
            inc_hedges.push(rem_res);
        }

        let merged_res1 = Self::merge_anchor_hedge_results(anchor_leg, &inc_hedges);
        if merged_res1.is_ambiguous() {
            self.risk.trip_circuit_breaker(
                "Final incremental Anchor hedge ambiguous after reconciliation",
            );
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                (res0.filled_qty * res0.avg_fill_price).round_dp(2),
                -res0.fee_usd,
                res0.fee_usd,
                vec![res0, merged_res1],
                Vec::new(),
                "Ambiguous incremental Anchor hedge unconfirmed; halted blind unwind",
            );
        }
        if merged_res1.filled_qty > Decimal::ZERO {
            return self
                .finalize_two_leg_success(
                    ctx,
                    res0,
                    merged_res1,
                    (total_net_maker * maker_leg.expected_price).round_dp(2),
                    "Passive Maker partial fills hedged incrementally -> final residual reconciled",
                )
                .await;
        }

        self.rollback_unhedged_maker_leg(ctx, res0, merged_res1, maker_leg)
            .await
    }

    fn merge_anchor_hedge_results(
        anchor_leg: &PlannedLeg,
        hedges: &[LegExecutionResult],
    ) -> LegExecutionResult {
        if let Some(ambig) = hedges.iter().find(|h| h.is_ambiguous()) {
            return ambig.clone();
        }
        let mut total_qty = Decimal::ZERO;
        let mut weighted_px_sum = Decimal::ZERO;
        let mut total_fee = Decimal::ZERO;
        let mut total_base_fee = Decimal::ZERO;
        let mut max_latency = 0u64;
        let mut last_oid = None;
        let mut last_err = None;

        for h in hedges {
            max_latency = max_latency.max(h.latency_us);
            if h.filled_qty > Decimal::ZERO {
                total_qty += h.filled_qty;
                weighted_px_sum += h.filled_qty * h.avg_fill_price;
                total_fee += h.fee_usd;
                total_base_fee += h.fee_in_base_qty;
                if h.exchange_order_id.is_some() {
                    last_oid = h.exchange_order_id.clone();
                }
            } else if h.error.is_some() {
                last_err = h.error.clone();
            }
        }
        let avg_px = if total_qty > Decimal::ZERO {
            (weighted_px_sum / total_qty).normalize()
        } else {
            Decimal::ZERO
        };
        let quote_to_usd_fx = if total_qty > Decimal::ZERO
            && hedges
                .iter()
                .filter(|h| h.filled_qty > Decimal::ZERO)
                .all(|h| h.quote_to_usd_fx.is_some_and(|r| r > Decimal::ZERO))
        {
            hedges.iter().find_map(|h| {
                (h.filled_qty > Decimal::ZERO)
                    .then_some(h.quote_to_usd_fx)
                    .flatten()
                    .filter(|r| *r > Decimal::ZERO)
            })
        } else {
            None
        };
        let authoritative_fee_usd = if total_qty > Decimal::ZERO
            && hedges
                .iter()
                .filter(|h| h.filled_qty > Decimal::ZERO)
                .all(|h| h.authoritative_fee_usd.is_some())
        {
            Some(
                hedges
                    .iter()
                    .filter(|h| h.filled_qty > Decimal::ZERO)
                    .filter_map(|h| h.authoritative_fee_usd)
                    .sum(),
            )
        } else {
            None
        };
        LegExecutionResult {
            leg_index: 1,
            client_order_id: hedges
                .iter()
                .rev()
                .find_map(|h| (!h.client_order_id.is_empty()).then(|| h.client_order_id.clone()))
                .unwrap_or_default(),
            exchange: anchor_leg.exchange,
            account_id: hedges.iter().find_map(|h| h.account_id.clone()),
            symbol: anchor_leg.symbol.clone(),
            instrument: anchor_leg.instrument,
            side: anchor_leg.side,
            requested_qty: anchor_leg.quantity,
            filled_qty: total_qty.normalize(),
            avg_fill_price: avg_px,
            fee_usd: total_fee,
            authoritative_fee_usd,
            fee_in_base_qty: total_base_fee,
            quote_to_usd_fx,
            success: total_qty > Decimal::ZERO,
            is_rollback: false,
            certainty: if total_qty > Decimal::ZERO {
                OrderDeliveryCertainty::Confirmed
            } else {
                OrderDeliveryCertainty::RejectedZeroExposure
            },
            exchange_order_id: last_oid,
            error: (total_qty <= Decimal::ZERO).then_some(last_err).flatten(),
            latency_us: max_latency,
            execution_microstructure: hedges.iter().find_map(|h| h.execution_microstructure.clone()),
        }
    }

    pub(super) async fn hedge_filled_maker_leg(
        &self,
        ctx: &ExecCycleContext<'_>,
        maker_req: &OrderRequest,
        res0: LegExecutionResult,
        legs: (&PlannedLeg, &PlannedLeg),
    ) -> ExecutionReport {
        let (maker_leg, anchor_leg) = legs;
        let hedge_qty = self.quantize_qty_for_venue(
            anchor_leg.exchange,
            &anchor_leg.symbol,
            anchor_leg.instrument,
            self.effective_unwindable_qty(&res0),
        );
        let is_live = self.config_mgr.get_arc().execution_mode == ExecutionMode::Live;
        let hedge_sent_ms = Utc::now().timestamp_millis();
        let mut hedge_req =
            self.build_adaptive_taker_request(anchor_leg, hedge_qty, false, is_live);
        self.stamp_instance_effective_leverage(ctx.instance_id, &mut hedge_req);
        if let Err(err) = self
            .persist_wal_intent(ctx, vec![maker_req.clone(), hedge_req.clone()])
            .await
        {
            return self.fail_closed_on_wal_error(ctx, err);
        }
        let raw_res1 = self
            .dispatch_tracked_order(ctx.instance_id, 1, hedge_req.clone(), hedge_sent_ms)
            .await;
        let mut res1 = self
            .resolve_ambiguous_leg_outcome(&hedge_req, raw_res1, hedge_sent_ms)
            .await;
        self.observe_live_leg_latency(&res1);

        // 零仿真字符串特判！仅当第一笔对冲单确认零敞口、且实时盘口确实跳出首单 `25..50 bps` 限价但仍处于 `±150 bps` 紧急保护领口内时，才发射有界 `±150 bps` `OrderType::IocLimit` 补打对冲（严禁无上限裸 `OrderType::Market` 扫空盘口！）
        if !res1.success && res1.is_confirmed_zero_exposure() {
            if let Some(mut collar_req) =
                self.try_build_bounded_anchor_collar_hedge(anchor_leg, &hedge_req, hedge_qty)
            {
                self.stamp_instance_effective_leverage(ctx.instance_id, &mut collar_req);
                if self
                    .persist_wal_intent(ctx, vec![maker_req.clone(), collar_req.clone()])
                    .await
                    .is_ok()
                {
                    let fb_sent_ms = Utc::now().timestamp_millis();
                    let raw_fb = self
                        .dispatch_tracked_order(
                            ctx.instance_id,
                            1,
                            collar_req.clone(),
                            fb_sent_ms,
                        )
                        .await;
                    res1 = self
                        .resolve_ambiguous_leg_outcome(&collar_req, raw_fb, fb_sent_ms)
                        .await;
                    self.observe_live_leg_latency(&res1);
                }
            }
        }
        self.record_leg_outcome(&res1, Utc::now().timestamp_millis());

        if res1.is_ambiguous() {
            error!(
                "CRITICAL: Anchor hedge order state ambiguous after reconciliation; halting blind Maker unwind!"
            );
            self.risk.trip_circuit_breaker(
                "Anchor hedge order state unconfirmed after client_order_id reconciliation",
            );
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                (hedge_qty * res0.avg_fill_price).round_dp(2),
                -res0.fee_usd,
                res0.fee_usd,
                vec![res0, res1],
                Vec::new(),
                "Ambiguous Anchor hedge unconfirmed; halted blind Maker unwind to prevent double exposure",
            );
        }

        if res1.success {
            return self
                .finalize_two_leg_success(
                    ctx,
                    res0,
                    res1,
                    (hedge_qty * maker_leg.expected_price).round_dp(2),
                    "Passive Post-Only Maker filled -> instant Anchor hedge completed",
                )
                .await;
        }

        self.rollback_unhedged_maker_leg(ctx, res0, res1, maker_leg)
            .await
    }

    /// 检查锚定盘最新 BBO 是否因超出首单限价（`25..50 bps`）导致 IOC 漏单，且最新 BBO 仍在 `±150 bps` 安全领口内；满足时构造有界 `OrderType::IocLimit` 对冲单，若盘口闪崩超过 `150 bps` 或为空则返回 `None` 拒绝扫穿空簿。
    fn try_build_bounded_anchor_collar_hedge(
        &self,
        anchor_leg: &PlannedLeg,
        first_hedge_req: &OrderRequest,
        hedge_qty: Decimal,
    ) -> Option<OrderRequest> {
        let first_limit = first_hedge_req.limit_price?;
        let book = self
            .store
            .get_book(anchor_leg.exchange, &anchor_leg.symbol, anchor_leg.instrument)?;
        let fresh_bbo = match anchor_leg.side {
            Side::Buy => book.best_ask().map(|l| l.price)?,
            Side::Sell => book.best_bid().map(|l| l.price)?,
        };
        if fresh_bbo <= Decimal::ZERO {
            return None;
        }
        let moved_past_first_limit = match anchor_leg.side {
            Side::Buy => fresh_bbo > first_limit,
            Side::Sell => fresh_bbo < first_limit,
        };
        if !moved_past_first_limit {
            return None;
        }
        let base_ref = if anchor_leg.expected_price > Decimal::ZERO {
            anchor_leg.expected_price
        } else {
            fresh_bbo
        };
        let collar = EMERGENCY_COLLAR_SLIPPAGE_BPS / dec!(10000);
        let collar_cap = match anchor_leg.side {
            Side::Buy => base_ref * (Decimal::ONE + collar),
            Side::Sell => base_ref * (Decimal::ONE - collar),
        };
        let within_collar = match anchor_leg.side {
            Side::Buy => fresh_bbo <= collar_cap,
            Side::Sell => fresh_bbo >= collar_cap,
        };
        if !within_collar {
            warn!(
                exchange = %anchor_leg.exchange,
                symbol = %anchor_leg.symbol,
                fresh_bbo = %fresh_bbo,
                collar_cap = %collar_cap,
                "Anchor BBO moved beyond ±150bps emergency collar — refusing to sweep empty/crashed book!"
            );
            return None;
        }
        let limit_px = self.quantize_limit_price_for_venue(
            anchor_leg.exchange,
            &anchor_leg.symbol,
            anchor_leg.instrument,
            anchor_leg.side,
            collar_cap,
        );
        Some(OrderRequest {
            client_order_id: crate::execution::next_neutral_client_order_id('r'),
            exchange: anchor_leg.exchange,
            symbol: anchor_leg.symbol.clone(),
            instrument: anchor_leg.instrument,
            side: anchor_leg.side,
            order_type: OrderType::IocLimit,
            quantity: hedge_qty,
            limit_price: Some(limit_px),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: anchor_leg.instrument == InstrumentType::Perp && anchor_leg.reduce_only,
            effective_leverage: first_hedge_req.effective_leverage,
        })
    }

    pub(super) async fn rollback_unhedged_maker_leg(
        &self,
        ctx: &ExecCycleContext<'_>,
        res0: LegExecutionResult,
        res1: LegExecutionResult,
        maker_leg: &PlannedLeg,
    ) -> ExecutionReport {
        let target_unwind_qty = self.effective_unwindable_qty(&res0);
        let ref_px = if res0.avg_fill_price > Decimal::ZERO {
            res0.avg_fill_price
        } else {
            maker_leg.expected_price
        };
        let unwind_usd = self
            .quote_notional_to_usd(
                res0.exchange,
                &res0.symbol,
                res0.instrument,
                target_unwind_qty * ref_px,
                ctx.now_ms,
            )
            .unwrap_or(Decimal::ZERO);
        let (min_qty, min_notional) =
            self.venue_min_order_thresholds(res0.exchange, &res0.symbol, res0.instrument);

        if target_unwind_qty <= Decimal::ZERO
            || target_unwind_qty < min_qty
            || (unwind_usd > Decimal::ZERO && unwind_usd < min_notional)
        {
            let _ = self.route_untradeable_residual(
                &res0,
                (res0.filled_qty - res0.fee_in_base_qty).max(Decimal::ZERO),
                unwind_usd,
                min_notional,
            );
            return ctx.report(
                ExecutionStatus::RolledBack,
                (res0.filled_qty * res0.avg_fill_price).round_dp(2),
                -res0.fee_usd,
                res0.fee_usd,
                vec![res0, res1],
                Vec::new(),
                "[SUB_MIN_NOTIONAL_RESIDUAL_DEFERRED] Maker partial fill below venue min_notional/step; skipped 0-qty rollback",
            );
        }

        let unwind = self
            .execute_stepped_emergency_unwind(ctx, 0, maker_leg, &res0, target_unwind_qty, ref_px)
            .await;

        if let Some(err) = unwind.wal_error {
            return self.fail_closed_on_wal_error(ctx, err);
        }
        if unwind.missing_collar_price && unwind.rollback_results.is_empty() {
            self.register_unhedged_degraded_residual(ctx, maker_leg, &res0, target_unwind_qty);
            self.risk
                .trip_circuit_breaker("Maker emergency rollback reference price unavailable");
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                (res0.filled_qty * res0.avg_fill_price).round_dp(2),
                -res0.fee_usd,
                res0.fee_usd,
                vec![res0, res1],
                Vec::new(),
                "[PAUSE_STRATEGY_ALERT] Maker emergency rollback collar unavailable; registered Degraded orphan leg",
            );
        }

        let rb_ok = !unwind.encountered_ambiguous
            && unwind.remaining_qty <= RESIDUAL_DELTA_TOLERANCE_QTY;
        let total_fees = res0.fee_usd + unwind.total_unwind_fees_usd;
        let realized_pnl = unwind.total_spread_pnl_usd - total_fees;
        let (status, note) = if rb_ok {
            self.risk
                .record_execution_failure("Anchor hedge failed after Maker fill; rolled back");
            (
                ExecutionStatus::RolledBack,
                "Anchor hedge failed; stepped bounded ±150bps IocLimit unwind on Maker venue completed",
            )
        } else {
            if !unwind.encountered_ambiguous {
                self.register_unhedged_degraded_residual(
                    ctx,
                    maker_leg,
                    &res0,
                    unwind.remaining_qty,
                );
            }
            self.risk
                .trip_circuit_breaker("Maker-Taker stepped bounded ±150bps emergency unwind failed");
            (
                ExecutionStatus::RollbackFailed,
                "[PAUSE_STRATEGY_ALERT] CRITICAL: Anchor hedge and stepped ±150bps Maker unwind incomplete; registered Degraded orphan leg & frozen Reduce-Only",
            )
        };
        let maker_notional = (res0.filled_qty * res0.avg_fill_price).round_dp(2);
        ctx.report(
            status,
            maker_notional,
            realized_pnl,
            total_fees,
            vec![res0, res1],
            unwind.rollback_results,
            note,
        )
    }

    pub(super) async fn execute_sequential_triangular(
        &self,
        opp: &ArbitrageOpportunity,
        instance_id: Option<&str>,
    ) -> ExecutionReport {
        let ctx = ExecCycleContext::new(opp, instance_id);
        let leg0 = &opp.legs[0];
        let leg1 = &opp.legs[1];
        let leg2 = &opp.legs[2];
        let fee_rate = self
            .config_mgr
            .get_arc()
            .exchanges
            .taker_fee_rate_for(leg0.exchange, &leg0.symbol, leg0.instrument);
        let leg0_qty = self.quantize_qty_for_venue(
            leg0.exchange,
            &leg0.symbol,
            leg0.instrument,
            leg0.quantity,
        );
        let (req0, res0) = match self
            .execute_reconciled_triangular_leg(&ctx, Vec::new(), 0, leg0, leg0_qty)
            .await
        {
            Ok(pair) => pair,
            Err(err) => return self.fail_closed_on_wal_error(&ctx, err),
        };
        if res0.is_ambiguous() {
            self.risk
                .trip_circuit_breaker("Triangular Leg 0 ambiguous after reconciliation");
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                opp.notional_usd,
                Decimal::ZERO,
                Decimal::ZERO,
                vec![res0],
                Vec::new(),
                "Ambiguous Triangular Leg 0 state unconfirmed; circuit breaker engaged",
            );
        }
        if !res0.success {
            self.risk
                .record_execution_failure("Triangular leg 0 failed");
            return ctx.report(
                ExecutionStatus::RolledBack,
                opp.notional_usd,
                Decimal::ZERO,
                Decimal::ZERO,
                vec![res0],
                Vec::new(),
                "Leg 0 rejected cleanly; no capital committed",
            );
        }

        let initial_committed = Self::compute_initial_triangular_spend(leg0, &res0);
        let (held_asset0, held_qty0) =
            Self::compute_post_fee_hop_output(&leg0.symbol, leg0.side, &res0, fee_rate);

        let (leg1_qty, unspent_asset0) =
            self.compute_triangular_next_hop_qty(leg1, &held_asset0, held_qty0, false);
        let (req1, res1) = match self
            .execute_reconciled_triangular_leg(&ctx, vec![req0.clone()], 1, leg1, leg1_qty)
            .await
        {
            Ok(pair) => pair,
            Err(err) => return self.fail_closed_on_wal_error(&ctx, err),
        };

        if !res1.success {
            return self
                .unwind_triangular_after_leg1_failure(
                    &ctx,
                    leg0,
                    (res0, res1),
                    (&held_asset0, held_qty0, initial_committed),
                )
                .await;
        }

        let (held_asset1, held_qty1) =
            Self::compute_post_fee_hop_output(&leg1.symbol, leg1.side, &res1, fee_rate);
        let (leg2_qty, _) =
            self.compute_triangular_next_hop_qty(leg2, &held_asset1, held_qty1, false);
        let (_, res2) = match self
            .execute_reconciled_triangular_leg(&ctx, vec![req0, req1], 2, leg2, leg2_qty)
            .await
        {
            Ok(pair) => pair,
            Err(err) => return self.fail_closed_on_wal_error(&ctx, err),
        };
        if !res2.success {
            return self
                .unwind_triangular_after_leg2_failure(
                    &ctx,
                    (leg0, leg1),
                    (res0, res1, res2),
                    (&held_asset1, held_qty1, unspent_asset0, initial_committed),
                )
                .await;
        }

        self.risk.record_execution_success();
        let (final_asset, final_net_qty) =
            Self::compute_post_fee_hop_output(&leg2.symbol, leg2.side, &res2, fee_rate);
        let total_fees = res0.fee_usd + res1.fee_usd + res2.fee_usd;
        let net_delta = final_net_qty - initial_committed;
        let realized_pnl = self.convert_asset_amount_to_usd(&final_asset, net_delta);
        ctx.report(
            ExecutionStatus::Filled,
            opp.notional_usd,
            realized_pnl,
            total_fees,
            vec![res0, res1, res2],
            Vec::new(),
            "3-leg triangular cycle completed",
        )
    }

    fn compute_initial_triangular_spend(leg0: &PlannedLeg, res0: &LegExecutionResult) -> Decimal {
        match leg0.side {
            Side::Buy => (res0.filled_qty * res0.avg_fill_price).normalize(),
            Side::Sell => res0.filled_qty.normalize(),
        }
    }

    fn compute_post_fee_hop_output(
        symbol: &str,
        side: Side,
        res: &LegExecutionResult,
        fee_rate: Decimal,
    ) -> (String, Decimal) {
        let (base, quote) = split_symbol(symbol).unwrap_or(("BASE", "USDT"));
        match side {
            Side::Buy => {
                let fee_base = if res.fee_in_base_qty > Decimal::ZERO {
                    res.fee_in_base_qty
                } else {
                    res.filled_qty * fee_rate
                };
                (
                    base.to_string(),
                    (res.filled_qty - fee_base).max(Decimal::ZERO).normalize(),
                )
            }
            Side::Sell => {
                let gross_quote = res.filled_qty * res.avg_fill_price;
                let net_quote = (gross_quote * (Decimal::ONE - fee_rate)).max(Decimal::ZERO);
                (quote.to_string(), net_quote.normalize())
            }
        }
    }

    /// 根据上一跳实际持有的币种与扣费后净数量，在计算 `Buy` 跳下单量前**前置扣除 `+25 bps`（或紧急回滚 `+150 bps`）`IocLimit` 限价冻结溢价缓冲**，彻底根除 `qty * limit_price = 100.25%` 触发 `-2010 Insufficient Balance`！
    pub(super) fn compute_triangular_next_hop_qty(
        &self,
        next_leg: &PlannedLeg,
        held_asset: &str,
        held_qty: Decimal,
        is_emergency_unwind: bool,
    ) -> (Decimal, Decimal) {
        if held_qty <= Decimal::ZERO {
            return (Decimal::ZERO, Decimal::ZERO);
        }
        let (next_base, next_quote) = split_symbol(&next_leg.symbol).unwrap_or(("", ""));
        match next_leg.side {
            Side::Sell => {
                let raw_base = if held_asset.eq_ignore_ascii_case(next_base) || next_base.is_empty()
                {
                    held_qty
                } else if next_leg.expected_price > Decimal::ZERO {
                    held_qty / next_leg.expected_price
                } else {
                    Decimal::ZERO
                };
                let q = self.quantize_qty_for_venue(
                    next_leg.exchange,
                    &next_leg.symbol,
                    next_leg.instrument,
                    raw_base,
                );
                let unspent = (raw_base - q).max(Decimal::ZERO);
                (q, unspent)
            }
            Side::Buy => {
                let quote_budget =
                    if held_asset.eq_ignore_ascii_case(next_quote) || next_quote.is_empty() {
                        held_qty
                    } else {
                        held_qty * next_leg.expected_price
                    };
                let slip_bps = if is_emergency_unwind {
                    EMERGENCY_COLLAR_SLIPPAGE_BPS
                } else {
                    self.effective_taker_slip_bps(next_leg.exchange)
                };
                let limit_cushion = Decimal::ONE + (slip_bps / dec!(10000));
                let freeze_safe_budget = quote_budget / limit_cushion;

                let (raw_base, ref_px) = self
                    .store
                    .get_book(next_leg.exchange, &next_leg.symbol, next_leg.instrument)
                    .and_then(|b| {
                        if let Some(fill) = b.vwap_buy_by_quote(freeze_safe_budget) {
                            Some((fill.base_qty, fill.avg_price))
                        } else {
                            b.best_ask()
                                .filter(|a| a.price > Decimal::ZERO)
                                .map(|a| (freeze_safe_budget / a.price, a.price))
                        }
                    })
                    .unwrap_or_else(|| {
                        if next_leg.expected_price > Decimal::ZERO {
                            (
                                freeze_safe_budget / next_leg.expected_price,
                                next_leg.expected_price,
                            )
                        } else {
                            (Decimal::ZERO, Decimal::ONE)
                        }
                    });
                let mut q = self.quantize_qty_for_venue(
                    next_leg.exchange,
                    &next_leg.symbol,
                    next_leg.instrument,
                    raw_base,
                );
                let preview_req =
                    self.build_adaptive_taker_request(next_leg, q, is_emergency_unwind, false);
                if let Some(order_limit_px) = preview_req.limit_price.filter(|p| *p > Decimal::ZERO)
                {
                    if q * order_limit_px > quote_budget {
                        q = self.quantize_qty_for_venue(
                            next_leg.exchange,
                            &next_leg.symbol,
                            next_leg.instrument,
                            quote_budget / order_limit_px,
                        );
                    }
                }
                let spent_est = (q * ref_px).min(quote_budget);
                let unspent_quote = (quote_budget - spent_est).max(Decimal::ZERO);
                (q, unspent_quote)
            }
        }
    }

    fn convert_asset_amount_to_usd(&self, asset: &str, amount: Decimal) -> Decimal {
        if matches!(asset.to_ascii_uppercase().as_str(), "USDT" | "USD") {
            return amount;
        }
        let px = self
            .store
            .estimate_usd_price(asset)
            .unwrap_or(Decimal::ZERO);
        amount * px
    }

    pub(super) async fn execute_reconciled_triangular_leg(
        &self,
        ctx: &ExecCycleContext<'_>,
        mut prior_reqs: Vec<OrderRequest>,
        leg_idx: usize,
        leg: &PlannedLeg,
        qty: Decimal,
    ) -> anyhow::Result<(OrderRequest, LegExecutionResult)> {
        let mut req = self.build_adaptive_taker_request(leg, qty, false, false);
        self.stamp_instance_effective_leverage(ctx.instance_id, &mut req);
        if qty <= Decimal::ZERO {
            return Ok((
                req,
                Self::build_aborted_fast_leg_result(
                    leg_idx,
                    leg,
                    "Triangular hop quantized quantity fell to zero",
                ),
            ));
        }
        prior_reqs.push(req.clone());
        self.persist_wal_intent(ctx, prior_reqs).await?;
        let sent_ms = Utc::now().timestamp_millis();
        let raw = self
            .dispatch_tracked_order(ctx.instance_id, leg_idx, req.clone(), sent_ms)
            .await;
        let res = self.resolve_ambiguous_leg_outcome(&req, raw, sent_ms).await;
        self.record_leg_outcome(&res, Utc::now().timestamp_millis());
        Ok((req, res))
    }

    fn build_reverse_hop_unwind_request(
        &self,
        leg: &PlannedLeg,
        held_asset: &str,
        held_qty: Decimal,
    ) -> Option<(OrderRequest, Decimal)> {
        let mut reverse_plan = leg.clone();
        reverse_plan.side = leg.side.opposite();
        let (unwind_base_qty, _) =
            self.compute_triangular_next_hop_qty(&reverse_plan, held_asset, held_qty, true);
        let req = self.build_bounded_emergency_rollback_request(
            leg,
            unwind_base_qty,
            leg.expected_price,
        )?;
        Some((req, unwind_base_qty))
    }

    pub(super) async fn unwind_triangular_after_leg1_failure(
        &self,
        ctx: &ExecCycleContext<'_>,
        leg0: &PlannedLeg,
        results: (LegExecutionResult, LegExecutionResult),
        holding: (&str, Decimal, Decimal),
    ) -> ExecutionReport {
        let (res0, res1) = results;
        let (held_asset0, held_qty0, initial_committed) = holding;
        if res1.is_ambiguous() {
            self.risk.trip_circuit_breaker(
                "Triangular Leg 1 ambiguous after reconciliation; halted blind Leg 0 unwind",
            );
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                ctx.opp.notional_usd,
                -res0.fee_usd,
                res0.fee_usd,
                vec![res0, res1],
                Vec::new(),
                "Ambiguous Triangular Leg 1 state unconfirmed; halted blind unwind",
            );
        }
        let fee_rate = self
            .config_mgr
            .get_arc()
            .exchanges
            .taker_fee_rate_for(leg0.exchange, &leg0.symbol, leg0.instrument);
        let Some((mut rb0_req, rb0_target_qty)) =
            self.build_reverse_hop_unwind_request(leg0, held_asset0, held_qty0)
        else {
            self.risk
                .trip_circuit_breaker("Triangular Leg 0 reverse collar price missing");
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                ctx.opp.notional_usd,
                -res0.fee_usd,
                res0.fee_usd,
                vec![res0, res1],
                Vec::new(),
                "CRITICAL: Triangular Leg 0 unwind collar unavailable",
            );
        };
        self.stamp_instance_effective_leverage(ctx.instance_id, &mut rb0_req);
        let sent_ms = Utc::now().timestamp_millis();
        if let Err(err) = self.persist_wal_rollback(ctx.opp.id, &rb0_req, sent_ms).await {
            return self.fail_closed_on_wal_error(ctx, err);
        }
        let raw_rb0 = self
            .dispatch_tracked_order(ctx.instance_id, 0, rb0_req.clone(), sent_ms)
            .await;
        let rb0 = self
            .resolve_ambiguous_leg_outcome(&rb0_req, raw_rb0, sent_ms)
            .await;
        self.record_leg_outcome(&rb0, Utc::now().timestamp_millis());
        let rb_ok = rb0.success
            && !rb0.is_ambiguous()
            && rb0_target_qty > Decimal::ZERO
            && (rb0.filled_qty + RESIDUAL_DELTA_TOLERANCE_QTY >= rb0_target_qty);
        let total_fees = res0.fee_usd + rb0.fee_usd;
        let (rec_asset, rec_net_qty) =
            Self::compute_post_fee_hop_output(&leg0.symbol, rb0_req.side, &rb0, fee_rate);
        let pnl = self.convert_asset_amount_to_usd(&rec_asset, rec_net_qty - initial_committed);

        if rb_ok {
            self.risk
                .record_execution_failure("Triangular leg 1 rolled back");
            return ctx.report(
                ExecutionStatus::RolledBack,
                ctx.opp.notional_usd,
                pnl,
                total_fees,
                vec![res0, res1],
                vec![rb0],
                "Leg 1 failed; Leg 0 post-fee position unwound cleanly via bounded ±150bps IocLimit",
            );
        }
        self.risk
            .trip_circuit_breaker("Triangular rollback unwind failed");
        ctx.report(
            ExecutionStatus::RollbackFailed,
            ctx.opp.notional_usd,
            -total_fees,
            total_fees,
            vec![res0, res1],
            vec![rb0],
            "CRITICAL: Triangular Leg 0 bounded unwind failed",
        )
    }

    pub(super) async fn unwind_triangular_after_leg2_failure(
        &self,
        ctx: &ExecCycleContext<'_>,
        legs: (&PlannedLeg, &PlannedLeg),
        results: (LegExecutionResult, LegExecutionResult, LegExecutionResult),
        holding: (&str, Decimal, Decimal, Decimal),
    ) -> ExecutionReport {
        let (leg0, leg1) = legs;
        let (res0, res1, res2) = results;
        let (held_asset1, held_qty1, unspent_asset0, initial_committed) = holding;
        if res2.is_ambiguous() {
            self.risk.trip_circuit_breaker(
                "Triangular Leg 2 ambiguous after reconciliation; halted blind multi-hop unwind",
            );
            let fees = res0.fee_usd + res1.fee_usd;
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                ctx.opp.notional_usd,
                -fees,
                fees,
                vec![res0, res1, res2],
                Vec::new(),
                "Ambiguous Triangular Leg 2 state unconfirmed; halted blind unwind",
            );
        }

        let fee_rate = self
            .config_mgr
            .get_arc()
            .exchanges
            .taker_fee_rate_for(leg1.exchange, &leg1.symbol, leg1.instrument);
        let Some((mut rb1_req, rb1_target_qty)) =
            self.build_reverse_hop_unwind_request(leg1, held_asset1, held_qty1)
        else {
            let fees = res0.fee_usd + res1.fee_usd;
            self.risk
                .trip_circuit_breaker("Triangular Leg 1 reverse collar price missing");
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                ctx.opp.notional_usd,
                -fees,
                fees,
                vec![res0, res1, res2],
                Vec::new(),
                "CRITICAL: Triangular Leg 1 unwind collar unavailable",
            );
        };
        self.stamp_instance_effective_leverage(ctx.instance_id, &mut rb1_req);
        let sent_ms1 = Utc::now().timestamp_millis();
        if let Err(err) = self.persist_wal_rollback(ctx.opp.id, &rb1_req, sent_ms1).await {
            return self.fail_closed_on_wal_error(ctx, err);
        }
        let raw_rb1 = self
            .dispatch_tracked_order(ctx.instance_id, 1, rb1_req.clone(), sent_ms1)
            .await;
        let rb1 = self
            .resolve_ambiguous_leg_outcome(&rb1_req, raw_rb1, sent_ms1)
            .await;
        self.record_leg_outcome(&rb1, Utc::now().timestamp_millis());
        let rb1_ok = rb1.success
            && !rb1.is_ambiguous()
            && rb1_target_qty > Decimal::ZERO
            && (rb1.filled_qty + RESIDUAL_DELTA_TOLERANCE_QTY >= rb1_target_qty);

        if !rb1_ok {
            let total_fees = res0.fee_usd + res1.fee_usd + rb1.fee_usd;
            self.risk
                .trip_circuit_breaker("Triangular Leg 1 reverse unwind failed");
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                ctx.opp.notional_usd,
                -total_fees,
                total_fees,
                vec![res0, res1, res2],
                vec![rb1],
                "CRITICAL: Triangular Leg 1 reverse unwind failed before Leg 0 unwind",
            );
        }

        let (mid_asset, recovered_asset0) =
            Self::compute_post_fee_hop_output(&leg1.symbol, rb1_req.side, &rb1, fee_rate);
        let total_asset0 = recovered_asset0 + unspent_asset0;
        let Some((mut rb0_req, rb0_target_qty)) =
            self.build_reverse_hop_unwind_request(leg0, &mid_asset, total_asset0)
        else {
            let total_fees = res0.fee_usd + res1.fee_usd + rb1.fee_usd;
            self.risk
                .trip_circuit_breaker("Triangular Leg 0 reverse collar price missing");
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                ctx.opp.notional_usd,
                -total_fees,
                total_fees,
                vec![res0, res1, res2],
                vec![rb1],
                "CRITICAL: Triangular Leg 0 unwind collar unavailable",
            );
        };
        self.stamp_instance_effective_leverage(ctx.instance_id, &mut rb0_req);
        let sent_ms0 = Utc::now().timestamp_millis();
        if let Err(err) = self.persist_wal_rollback(ctx.opp.id, &rb0_req, sent_ms0).await {
            return self.fail_closed_on_wal_error(ctx, err);
        }
        let raw_rb0 = self
            .dispatch_tracked_order(ctx.instance_id, 0, rb0_req.clone(), sent_ms0)
            .await;
        let rb0 = self
            .resolve_ambiguous_leg_outcome(&rb0_req, raw_rb0, sent_ms0)
            .await;
        self.record_leg_outcome(&rb0, Utc::now().timestamp_millis());
        let rb0_ok = rb0.success
            && !rb0.is_ambiguous()
            && rb0_target_qty > Decimal::ZERO
            && (rb0.filled_qty + RESIDUAL_DELTA_TOLERANCE_QTY >= rb0_target_qty);

        let total_fees = res0.fee_usd + res1.fee_usd + rb1.fee_usd + rb0.fee_usd;
        let (rec_asset, rec_net_qty) =
            Self::compute_post_fee_hop_output(&leg0.symbol, rb0_req.side, &rb0, fee_rate);
        let pnl = self.convert_asset_amount_to_usd(&rec_asset, rec_net_qty - initial_committed);

        if rb0_ok {
            self.risk
                .record_execution_failure("Triangular leg 2 rolled back");
            return ctx.report(
                ExecutionStatus::RolledBack,
                ctx.opp.notional_usd,
                pnl,
                total_fees,
                vec![res0, res1, res2],
                vec![rb1, rb0],
                "Leg 2 failed; sequential post-fee reverse unwind across Leg 1 & Leg 0 completed",
            );
        }
        self.risk
            .trip_circuit_breaker("Triangular multi-hop rollback failed");
        ctx.report(
            ExecutionStatus::RollbackFailed,
            ctx.opp.notional_usd,
            -total_fees,
            total_fees,
            vec![res0, res1, res2],
            vec![rb1, rb0],
            "CRITICAL: Triangular multi-hop rollback failed on Leg 0",
        )
    }
}
