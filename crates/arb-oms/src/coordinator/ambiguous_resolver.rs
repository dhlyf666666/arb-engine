//! 超时未知单幂等对账（`AmbiguousOrderResolver`）、跨计价币双腿残差自动配平（`ResidualDeltaReconciler`）及双腿并发吃单协调器。

use super::*;
use crate::types::split_symbol;

pub(super) enum AsymmetricDeltaOutcome {
    Balanced,
    MicroDustRouted(String),
    SubLotResidualAlert(String),
    Trimmed {
        result: LegExecutionResult,
        spread_pnl_usd: Decimal,
        fully_trimmed: bool,
    },
}

impl ExecutionCoordinator {
    /// 针对网络超时或网关 5xx 返回的 `AmbiguousTimeout` 订单执行带首轮强制退避（`>= 80ms`）与连续双次终态零成交防读写延迟保护的幂等对账，并全程推进 `OrderFsmRegistry`。
    pub(super) async fn resolve_ambiguous_leg_outcome(
        &self,
        req: &OrderRequest,
        mut res: LegExecutionResult,
        sent_at_ms: i64,
    ) -> LegExecutionResult {
        if !res.is_ambiguous() {
            return res;
        }
        let mut consecutive_terminal_zero_probes = 0u8;

        for &backoff_ms in &AMBIGUOUS_RECONCILE_BACKOFF_MS {
            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;

            let Some(mut prog) = self.executor.reconcile_ambiguous_order(req, sent_at_ms).await
            else {
                consecutive_terminal_zero_probes = 0;
                continue;
            };

            if !prog.is_terminal {
                consecutive_terminal_zero_probes = 0;
                if let Some(canceled) = self
                    .cancel_tracked_maker_order(req, &prog.exchange_order_id)
                    .await
                {
                    prog = canceled;
                }
                if !prog.is_terminal {
                    continue;
                }
            }

            if prog.filled_qty > Decimal::ZERO {
                if self.stamp_reconciled_fill(req, &mut res, prog) {
                    return res;
                }
                // 无任何合法价格来源时保持 AmbiguousTimeout Fail-Closed，严禁伪造 $1.00 成交价！
                break;
            }

            if prog.is_terminal {
                consecutive_terminal_zero_probes += 1;
                if consecutive_terminal_zero_probes >= 2 {
                    res.certainty = OrderDeliveryCertainty::RejectedZeroExposure;
                    let _ = self.order_fsm.apply_update_input(
                        &req.client_order_id,
                        OrderFsmUpdateInput {
                            exchange_order_id: (!prog.exchange_order_id.is_empty())
                                .then_some(prog.exchange_order_id.as_str()),
                            next_state: OrderLifecycleState::Canceled,
                            reported_cum_filled: Decimal::ZERO,
                            reported_avg_px: Decimal::ZERO,
                            reported_cum_fee_usd: Decimal::ZERO,
                            event_ts_ms: Utc::now().timestamp_millis(),
                        },
                    );
                    info!(
                        "[OMS RECONCILED ZERO EXPOSURE] {} {} client_order_id={} confirmed 0 fill across {} consecutive probes",
                        req.exchange, req.symbol, req.client_order_id, consecutive_terminal_zero_probes
                    );
                    return res;
                }
            }
        }
        warn!(
            "[OMS AMBIGUOUS UNRESOLVED] {} {} client_order_id={} remains unconfirmed after {} probes",
            req.exchange,
            req.symbol,
            req.client_order_id,
            AMBIGUOUS_RECONCILE_BACKOFF_MS.len()
        );
        res
    }

    /// 将对账确认的成交事实回填至 `LegExecutionResult` 与 `OrderFsmRegistry`；若完全缺失有效成交价、限价与盘口参考价，严格返回 `false`（Fail-Closed，绝不伪造 `Decimal::ONE` `$1.00`！）。
    fn stamp_reconciled_fill(
        &self,
        req: &OrderRequest,
        res: &mut LegExecutionResult,
        prog: crate::types::MakerOrderProgress,
    ) -> bool {
        let resolved_px_opt = if prog.avg_fill_price > Decimal::ZERO {
            Some(prog.avg_fill_price)
        } else {
            req.limit_price
                .filter(|p| *p > Decimal::ZERO)
                .or_else(|| {
                    self.store
                        .get_book(req.exchange, &req.symbol, req.instrument)
                        .and_then(|b| b.mid_price())
                        .filter(|p| *p > Decimal::ZERO)
                })
        };
        let Some(fill_px) = resolved_px_opt else {
            error!(
                "[OMS FAIL-CLOSED] Reconciled fill on {} {} client_order_id={} has 0 avg_fill_price, None limit_price, and missing MarketStore book — refusing to fabricate $1.00 price!",
                req.exchange, req.symbol, req.client_order_id
            );
            return false;
        };

        let sys_cfg = self.config_mgr.get_arc();
        let fee_rate = if req.order_type == OrderType::PostOnly {
            sys_cfg.exchanges.maker_fee_rate_for(req.exchange, &req.symbol, req.instrument)
        } else {
            sys_cfg.exchanges.taker_fee_rate_for(req.exchange, &req.symbol, req.instrument)
        };
        let now_ms = Utc::now().timestamp_millis();
        let notional_usd = self
            .quote_notional_to_usd(req.exchange, &req.symbol, prog.filled_qty * fill_px, now_ms)
            .unwrap_or(Decimal::ZERO);
        res.filled_qty = prog.filled_qty.normalize();
        res.avg_fill_price = fill_px.normalize();
        res.fee_usd = (notional_usd * fee_rate).round_dp(6);
        if res.quote_to_usd_fx.is_none() {
            res.quote_to_usd_fx = self
                .store
                .try_venue_quote_to_usdt_rate_at(req.exchange, &req.symbol, now_ms)
                .filter(|r| *r > Decimal::ZERO);
        }
        res.authoritative_fee_usd =
            self.store
                .resolve_reported_fee_usd(crate::market::store::ReportedFillFeeInput {
                    exchange: req.exchange,
                    symbol: &req.symbol,
                    filled_qty: res.filled_qty,
                    avg_fill_price: res.avg_fill_price,
                    reported_fee: prog.reported_fee,
                    reported_fee_asset: prog.reported_fee_asset.as_deref(),
                    now_ms,
                });
        res.fee_in_base_qty = if req.instrument == InstrumentType::Spot
            && req.side == Side::Buy
            && fee_rate > Decimal::ZERO
        {
            (prog.filled_qty * fee_rate).normalize()
        } else {
            Decimal::ZERO
        };
        res.success = true;
        res.certainty = OrderDeliveryCertainty::Confirmed;
        res.exchange_order_id = Some(prog.exchange_order_id.clone());
        res.error = None;

        let next_state = if req.quantity > Decimal::ZERO && res.filled_qty >= req.quantity {
            OrderLifecycleState::Filled
        } else {
            OrderLifecycleState::Canceled
        };
        let _ = self.order_fsm.apply_update_input(
            &req.client_order_id,
            OrderFsmUpdateInput {
                exchange_order_id: (!prog.exchange_order_id.is_empty())
                    .then_some(prog.exchange_order_id.as_str()),
                next_state,
                reported_cum_filled: res.filled_qty,
                reported_avg_px: res.avg_fill_price,
                reported_cum_fee_usd: res.fee_usd,
                event_ts_ms: now_ms,
            },
        );
        info!(
            "[OMS RECONCILED FILL] {} {} client_order_id={} confirmed filled {} @ {}",
            req.exchange, req.symbol, req.client_order_id, res.filled_qty, res.avg_fill_price
        );
        true
    }

    /// 检测双腿相同基础资产（含跨稳定币计价对如 `BTC/USDT` vs `BTC/USDC`）成交后的净数量残差并执行安全收敛：
    /// - 亚步长或低于 `MIN_NOTIONAL` 的微残差绝不发 `0` 数量废单或拉闸全局熔断；
    /// - 严格仅在 `Spot + Side::Buy` 多买残差时记入 `oms.record_dust` 正向待卖碎股池（`Spot + Side::Sell` 卖超严禁记为正向碎股再卖一次！）；
    /// - 可交易残差在发单前先落盘 `rollback_legs` WAL，并以有界 `±150 bps` `OrderType::IocLimit` 领口削平。
    pub(super) async fn reconcile_asymmetric_fill_delta(
        &self,
        ctx: &ExecCycleContext<'_>,
        res0: &LegExecutionResult,
        res1: &LegExecutionResult,
    ) -> AsymmetricDeltaOutcome {
        let same_base_opposite = ctx.opp.legs.len() == 2
            && ctx.opp.legs[0].side != ctx.opp.legs[1].side
            && split_symbol(&ctx.opp.legs[0].symbol).map(|(b, _)| b.to_ascii_uppercase())
                == split_symbol(&ctx.opp.legs[1].symbol).map(|(b, _)| b.to_ascii_uppercase());
        if !same_base_opposite {
            return AsymmetricDeltaOutcome::Balanced;
        }

        let net0 = self.effective_unwindable_qty(res0);
        let net1 = self.effective_unwindable_qty(res1);
        let residual_qty = (net0 - net1).abs();
        if residual_qty <= RESIDUAL_DELTA_TOLERANCE_QTY {
            return AsymmetricDeltaOutcome::Balanced;
        }
        let (over_idx, over_leg, over_res) = if net0 > net1 {
            (0usize, &ctx.opp.legs[0], res0)
        } else {
            (1usize, &ctx.opp.legs[1], res1)
        };
        let ref_px = if over_res.avg_fill_price > Decimal::ZERO {
            over_res.avg_fill_price
        } else {
            over_leg.expected_price
        };
        let raw_residual_usd = self
            .quote_notional_to_usd(
                over_res.exchange,
                &over_res.symbol,
                residual_qty * ref_px,
                ctx.now_ms,
            )
            .unwrap_or(Decimal::ZERO);
        let target_trim_qty = self.quantize_qty_for_venue(
            over_res.exchange,
            &over_res.symbol,
            over_res.instrument,
            residual_qty,
        );
        let trim_notional_usd = self
            .quote_notional_to_usd(
                over_res.exchange,
                &over_res.symbol,
                target_trim_qty * ref_px,
                ctx.now_ms,
            )
            .unwrap_or(Decimal::ZERO);
        let (min_qty, min_notional_usd) =
            self.venue_min_order_thresholds(over_res.exchange, &over_res.symbol, over_res.instrument);

        if target_trim_qty <= Decimal::ZERO
            || target_trim_qty < min_qty
            || (raw_residual_usd > Decimal::ZERO && raw_residual_usd < min_notional_usd)
            || (trim_notional_usd > Decimal::ZERO && trim_notional_usd < min_notional_usd)
        {
            return self.route_untradeable_residual(
                over_res,
                residual_qty,
                raw_residual_usd,
                min_notional_usd,
            );
        }

        let Some(trim_req) =
            self.build_bounded_emergency_rollback_request(over_leg, target_trim_qty, ref_px)
        else {
            return AsymmetricDeltaOutcome::SubLotResidualAlert(format!(
                "[COLLAR_PRICE_UNAVAILABLE: {} {} residual {} halted without blind market sweep]",
                over_res.exchange, over_res.symbol, target_trim_qty
            ));
        };

        let trim_sent_ms = Utc::now().timestamp_millis();
        if let Err(err) = self.persist_wal_rollback(ctx.opp.id, &trim_req, trim_sent_ms) {
            error!(error = %err, "Failed to persist residual trim order in Crash-WAL before dispatch");
            return AsymmetricDeltaOutcome::SubLotResidualAlert(format!(
                "[WAL_WRITE_FAILED_BEFORE_TRIM: {err}]"
            ));
        }

        warn!(
            "[ASYMMETRIC PARTIAL FILL] Leg 0 net {} vs Leg 1 net {}; trimming excess {} on {} via bounded IocLimit {:?}",
            net0, net1, target_trim_qty, over_res.exchange, trim_req.limit_price
        );
        let raw_trim = self
            .dispatch_tracked_order(ctx.instance_id, over_idx, trim_req.clone(), trim_sent_ms)
            .await;
        let trim_res = self
            .resolve_ambiguous_leg_outcome(&trim_req, raw_trim, trim_sent_ms)
            .await;
        self.record_leg_outcome(&trim_res, Utc::now().timestamp_millis());
        let fully_trimmed = trim_res.success
            && !trim_res.is_ambiguous()
            && (trim_res.filled_qty + RESIDUAL_DELTA_TOLERANCE_QTY >= target_trim_qty);
        let spread_pnl_usd = if trim_res.success && trim_res.filled_qty > Decimal::ZERO {
            self.compute_unwind_spread_usd(over_res, &trim_res, trim_res.filled_qty, ctx.now_ms)
        } else {
            Decimal::ZERO
        };
        AsymmetricDeltaOutcome::Trimmed {
            result: trim_res,
            spread_pnl_usd,
            fully_trimmed,
        }
    }

    pub(super) fn route_untradeable_residual(
        &self,
        over_res: &LegExecutionResult,
        residual_qty: Decimal,
        residual_notional_usd: Decimal,
        min_notional_usd: Decimal,
    ) -> AsymmetricDeltaOutcome {
        // 严格仅当现货买单多成交（账户确实持有正向多余基础资产）时才允许登记到待卖碎股清扫器！
        if over_res.instrument == InstrumentType::Spot && over_res.side == Side::Buy {
            if let Some(ref oms) = *self.oms_engine.read() {
                if let Some((base, _)) = split_symbol(&over_res.symbol) {
                    oms.record_dust(over_res.exchange, base, residual_qty);
                }
            }
            let dust_note = format!(
                "[MICRO_RESIDUAL_DUST: +{} {} (${:.2} < ${}) on {} deferred to dust sweeper]",
                residual_qty.normalize(),
                over_res.symbol,
                residual_notional_usd,
                min_notional_usd,
                over_res.exchange
            );
            info!("{}", dust_note);
            return AsymmetricDeltaOutcome::MicroDustRouted(dust_note);
        }

        if over_res.instrument == InstrumentType::Spot && over_res.side == Side::Sell {
            let note = format!(
                "[SPOT_SELL_OVERFILL_SUB_LOT_DEFICIT: -{} {} (${:.2}) on {} skipped (not positive dust)]",
                residual_qty.normalize(),
                over_res.symbol,
                residual_notional_usd,
                over_res.exchange
            );
            warn!("{}", note);
            return AsymmetricDeltaOutcome::MicroDustRouted(note);
        }

        let perp_note = format!(
            "[PERP_SUB_LOT_RESIDUAL: {} {} (${:.2}) on {} below venue step/min_notional; skipped 0-qty order]",
            residual_qty.normalize(),
            over_res.symbol,
            residual_notional_usd,
            over_res.exchange
        );
        warn!("{}", perp_note);
        if residual_notional_usd >= min_notional_usd {
            AsymmetricDeltaOutcome::SubLotResidualAlert(perp_note)
        } else {
            AsymmetricDeltaOutcome::MicroDustRouted(perp_note)
        }
    }

    pub(super) fn compute_unwind_spread_usd(
        &self,
        entry_res: &LegExecutionResult,
        unwind_res: &LegExecutionResult,
        qty: Decimal,
        now_ms: i64,
    ) -> Decimal {
        let raw_diff = match entry_res.side {
            Side::Buy => (unwind_res.avg_fill_price - entry_res.avg_fill_price) * qty,
            Side::Sell => (entry_res.avg_fill_price - unwind_res.avg_fill_price) * qty,
        };
        self.quote_notional_to_usd(entry_res.exchange, &entry_res.symbol, raw_diff, now_ms)
            .unwrap_or(Decimal::ZERO)
    }

    pub(super) async fn execute_live_funding_maker_hedge(
        &self,
        opp: &ArbitrageOpportunity,
        instance_id: Option<&str>,
    ) -> ExecutionReport {
        let mut reordered = opp.clone();
        if reordered.legs[0].exchange == ExchangeId::Hyperliquid
            && reordered.legs[1].exchange != ExchangeId::Hyperliquid
        {
            reordered.legs.swap(0, 1);
            reordered.legs[0].leg_index = 0;
            reordered.legs[1].leg_index = 1;
        }
        let maker_leg = &mut reordered.legs[0];
        if let Some(book) =
            self.store
                .get_book(maker_leg.exchange, &maker_leg.symbol, maker_leg.instrument)
        {
            let passive_px = match maker_leg.side {
                Side::Buy => book.best_bid().map(|l| l.price),
                Side::Sell => book.best_ask().map(|l| l.price),
            };
            if let Some(px) = passive_px.filter(|p| *p > Decimal::ZERO) {
                maker_leg.expected_price = px;
            }
        }
        self.execute_maker_first_hedge(&reordered, instance_id)
            .await
    }

    pub(super) async fn dispatch_dual_taker_legs(
        &self,
        ctx: &ExecCycleContext<'_>,
        leg0: &PlannedLeg,
        leg1: &PlannedLeg,
    ) -> anyhow::Result<(
        (OrderRequest, LegExecutionResult),
        (OrderRequest, LegExecutionResult),
    )> {
        let is_live = self.config_mgr.get_arc().execution_mode == ExecutionMode::Live;
        let rtt0 = self.venue_rtt_ms(leg0.exchange);
        let rtt1 = self.venue_rtt_ms(leg1.exchange);
        let rtt_diff = rtt0.abs_diff(rtt1);

        if !is_live || rtt_diff < HIGH_LATENCY_ASYMMETRY_THRESHOLD_MS {
            let req0 = self.build_edge_bounded_taker_request(
                leg0,
                leg0.quantity,
                ctx.opp.effective_ranking_bps(),
                false,
            );
            let req1 = self.build_edge_bounded_taker_request(
                leg1,
                leg1.quantity,
                ctx.opp.effective_ranking_bps(),
                false,
            );
            self.persist_wal_intent(ctx, vec![req0.clone(), req1.clone()])?;
            let (res0, res1) = tokio::join!(
                self.dispatch_tracked_order(ctx.instance_id, 0, req0.clone(), ctx.now_ms),
                self.dispatch_tracked_order(ctx.instance_id, 1, req1.clone(), ctx.now_ms),
            );
            return Ok(((req0, res0), (req1, res1)));
        }

        self.dispatch_staggered_taker_legs(ctx, (leg0, leg1), (rtt0, rtt1, rtt_diff))
            .await
    }

    pub(super) async fn dispatch_staggered_taker_legs(
        &self,
        ctx: &ExecCycleContext<'_>,
        legs: (&PlannedLeg, &PlannedLeg),
        rtts: (u64, u64, u64),
    ) -> anyhow::Result<(
        (OrderRequest, LegExecutionResult),
        (OrderRequest, LegExecutionResult),
    )> {
        let (leg0, leg1) = legs;
        let (rtt0, rtt1, rtt_diff) = rtts;
        let lead_ms = (rtt_diff / 2).clamp(1, MAX_RTT_LEAD_STAGGER_MS);
        let leg0_is_slower = rtt0 >= rtt1;
        let (slow_idx, slow_leg, fast_idx, fast_leg) = if leg0_is_slower {
            (0usize, leg0, 1usize, leg1)
        } else {
            (1usize, leg1, 0usize, leg0)
        };

        let slow_req = self.build_edge_bounded_taker_request(
            slow_leg,
            slow_leg.quantity,
            ctx.opp.effective_ranking_bps(),
            true,
        );
        let pre_fast_req = self.build_edge_bounded_taker_request(
            fast_leg,
            fast_leg.quantity,
            ctx.opp.effective_ranking_bps(),
            false,
        );
        let fast_cid = pre_fast_req.client_order_id.clone();
        let wal_legs = if leg0_is_slower {
            vec![slow_req.clone(), pre_fast_req]
        } else {
            vec![pre_fast_req, slow_req.clone()]
        };
        self.persist_wal_intent(ctx, wal_legs)?;

        let slow_req_exec = slow_req.clone();
        let slow_fut =
            self.dispatch_tracked_order(ctx.instance_id, slow_idx, slow_req_exec, ctx.now_ms);
        tokio::pin!(slow_fut);

        let early_slow_res = tokio::select! {
            res = &mut slow_fut => Some(res),
            _ = tokio::time::sleep(Duration::from_millis(lead_ms)) => None,
        };

        if let Some(slow_done) = early_slow_res {
            let mut fast_req =
                self.build_adaptive_taker_request(fast_leg, fast_leg.quantity, false, true);
            fast_req.client_order_id = fast_cid;
            let fast_done = if !slow_done.success && slow_done.is_confirmed_zero_exposure() {
                Self::build_aborted_fast_leg_result(
                    fast_idx,
                    fast_leg,
                    "Skipped fast leg after high-latency slow leg rejected during lead window",
                )
            } else {
                self.dispatch_tracked_order(
                    ctx.instance_id,
                    fast_idx,
                    fast_req.clone(),
                    Utc::now().timestamp_millis(),
                )
                .await
            };
            return Ok(if leg0_is_slower {
                ((slow_req, slow_done), (fast_req, fast_done))
            } else {
                ((fast_req, fast_done), (slow_req, slow_done))
            });
        }

        let mut fast_req =
            self.build_adaptive_taker_request(fast_leg, fast_leg.quantity, false, true);
        fast_req.client_order_id = fast_cid;
        let fast_sent_ms = Utc::now().timestamp_millis();
        let (slow_done, fast_done) = tokio::join!(
            slow_fut,
            self.dispatch_tracked_order(ctx.instance_id, fast_idx, fast_req.clone(), fast_sent_ms)
        );
        Ok(if leg0_is_slower {
            ((slow_req, slow_done), (fast_req, fast_done))
        } else {
            ((fast_req, fast_done), (slow_req, slow_done))
        })
    }

    pub(super) fn build_aborted_fast_leg_result(
        leg_index: usize,
        leg: &PlannedLeg,
        reason: &str,
    ) -> LegExecutionResult {
        LegExecutionResult {
            leg_index,
            exchange: leg.exchange,
            account_id: None,
            symbol: leg.symbol.clone(),
            instrument: leg.instrument,
            side: leg.side,
            requested_qty: leg.quantity,
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            fee_usd: Decimal::ZERO,
            authoritative_fee_usd: None,
            fee_in_base_qty: Decimal::ZERO,
            quote_to_usd_fx: None,
            success: false,
            is_rollback: false,
            certainty: OrderDeliveryCertainty::RejectedZeroExposure,
            exchange_order_id: None,
            error: Some(reason.to_string()),
            latency_us: 0,
            execution_microstructure: None,
        }
    }

    pub(super) async fn execute_concurrent_two_leg(
        &self,
        opp: &ArbitrageOpportunity,
        instance_id: Option<&str>,
    ) -> ExecutionReport {
        let ctx = ExecCycleContext::new(opp, instance_id);
        let leg0 = &opp.legs[0];
        let leg1 = &opp.legs[1];

        let ((req0, raw0), (req1, raw1)) = match self.dispatch_dual_taker_legs(&ctx, leg0, leg1).await
        {
            Ok(pair) => pair,
            Err(err) => return self.fail_closed_on_wal_error(&ctx, err),
        };
        let (res0, res1) = tokio::join!(
            self.resolve_ambiguous_leg_outcome(&req0, raw0, ctx.now_ms),
            self.resolve_ambiguous_leg_outcome(&req1, raw1, ctx.now_ms),
        );
        self.observe_live_leg_latency(&res0);
        self.observe_live_leg_latency(&res1);
        let done_ms = Utc::now().timestamp_millis();
        if res0.latency_us > 0 || res0.success {
            self.record_leg_outcome(&res0, done_ms);
        }
        if res1.latency_us > 0 || res1.success {
            self.record_leg_outcome(&res1, done_ms);
        }

        if res0.is_ambiguous() || res1.is_ambiguous() {
            return self.abort_on_unconfirmed_ambiguous_leg(&ctx, res0, res1);
        }
        if res0.success && res1.success {
            return self
                .finalize_two_leg_success(
                    &ctx,
                    res0,
                    res1,
                    opp.notional_usd,
                    "All legs filled concurrently",
                )
                .await;
        }
        if res0.success != res1.success {
            return self.unwind_confirmed_single_leg_fill(&ctx, res0, res1).await;
        }

        self.risk.record_execution_failure("Both legs rejected");
        ctx.report(
            ExecutionStatus::RolledBack,
            opp.notional_usd,
            Decimal::ZERO,
            Decimal::ZERO,
            vec![res0, res1],
            Vec::new(),
            "Both legs rejected cleanly; zero delta exposure",
        )
    }

    pub(super) fn abort_on_unconfirmed_ambiguous_leg(
        &self,
        ctx: &ExecCycleContext<'_>,
        res0: LegExecutionResult,
        res1: LegExecutionResult,
    ) -> ExecutionReport {
        error!(
            "CRITICAL: Ambiguous order state persisted after client_order_id reconciliation (leg0={:?}, leg1={:?}); halting blind rollback!",
            res0.certainty, res1.certainty
        );
        self.risk.trip_circuit_breaker(
            "Ambiguous order state unconfirmed after client_order_id reconciliation; halted blind rollback",
        );
        let fees = res0.fee_usd + res1.fee_usd;
        ctx.report(
            ExecutionStatus::RollbackFailed,
            ctx.opp.notional_usd,
            -fees,
            fees,
            vec![res0, res1],
            Vec::new(),
            "Ambiguous order state unconfirmed after client_order_id reconciliation; halted blind rollback to prevent double exposure",
        )
    }

    pub(super) async fn finalize_two_leg_success(
        &self,
        ctx: &ExecCycleContext<'_>,
        res0: LegExecutionResult,
        res1: LegExecutionResult,
        base_notional_usd: Decimal,
        default_note: &str,
    ) -> ExecutionReport {
        let mut total_fees = res0.fee_usd + res1.fee_usd;
        let mut realized_pnl = self.compute_two_leg_pnl(ctx.opp, &res0, &res1, total_fees);
        let mut rollback_results = Vec::new();
        let mut note = default_note.to_string();

        match self.reconcile_asymmetric_fill_delta(ctx, &res0, &res1).await {
            AsymmetricDeltaOutcome::Balanced => {}
            AsymmetricDeltaOutcome::MicroDustRouted(dust_note) => {
                note = format!("{} {}", note, dust_note);
            }
            AsymmetricDeltaOutcome::SubLotResidualAlert(alert_note) => {
                // 亚步长残差绝不发 0 数量单或拉闸全局节点熔断器，仅在报告备注标记以便暂停该单策略实例告警！
                note = format!("{} [PAUSE_STRATEGY_ALERT] {}", note, alert_note);
            }
            AsymmetricDeltaOutcome::Trimmed {
                result: trim_res,
                spread_pnl_usd: trim_spread_usd,
                fully_trimmed,
            } => {
                total_fees += trim_res.fee_usd;
                realized_pnl += trim_spread_usd - trim_res.fee_usd;
                let is_ambig = trim_res.is_ambiguous();
                rollback_results.push(trim_res);
                if !fully_trimmed {
                    if is_ambig {
                        self.risk.trip_circuit_breaker(
                            "Residual partial-fill delta trim ambiguous after reconciliation",
                        );
                    } else {
                        self.risk.record_execution_failure(
                            "Bounded ±150bps IocLimit residual delta trim unfillable",
                        );
                    }
                    return ctx.report(
                        ExecutionStatus::RollbackFailed,
                        base_notional_usd,
                        realized_pnl,
                        total_fees,
                        vec![res0, res1],
                        rollback_results,
                        "[PAUSE_STRATEGY_ALERT] Asymmetric partial fill residual trim incomplete within ±150bps IocLimit collar",
                    );
                }
                note =
                    "Asymmetric partial fills hedged; residual delta auto-trimmed within bounded IocLimit collar"
                        .to_string();
            }
        }

        self.risk.record_execution_success();
        info!(
            "[FILLED] {} | PnL: ${:.4} | Latency: {}us",
            ctx.opp.summary,
            realized_pnl,
            ctx.start.elapsed().as_micros()
        );
        ctx.report(
            ExecutionStatus::Filled,
            base_notional_usd,
            realized_pnl,
            total_fees,
            vec![res0, res1],
            rollback_results,
            note,
        )
    }

    pub(super) async fn unwind_confirmed_single_leg_fill(
        &self,
        ctx: &ExecCycleContext<'_>,
        res0: LegExecutionResult,
        res1: LegExecutionResult,
    ) -> ExecutionReport {
        let (filled_leg, filled_res, failed_res) = if res0.success {
            (&ctx.opp.legs[0], &res0, &res1)
        } else {
            (&ctx.opp.legs[1], &res1, &res0)
        };
        warn!(
            "[LEG FAILURE] Leg {} on {} confirmed 0-exposure reject ({:?}) while Leg {} on {} filled {} {}. Unwinding!",
            failed_res.leg_index,
            failed_res.exchange,
            failed_res.error,
            filled_res.leg_index,
            filled_res.exchange,
            filled_res.filled_qty,
            filled_res.symbol
        );
        let target_unwind_qty = self.effective_unwindable_qty(filled_res);
        let ref_px = if filled_res.avg_fill_price > Decimal::ZERO {
            filled_res.avg_fill_price
        } else {
            filled_leg.expected_price
        };
        let unwind_notional_usd = self
            .quote_notional_to_usd(
                filled_res.exchange,
                &filled_res.symbol,
                target_unwind_qty * ref_px,
                ctx.now_ms,
            )
            .unwrap_or(Decimal::ZERO);
        let (min_qty, min_notional_usd) = self.venue_min_order_thresholds(
            filled_res.exchange,
            &filled_res.symbol,
            filled_res.instrument,
        );

        // 亚步长或低于交易所 MIN_NOTIONAL 的微单腿部分成交：严禁发 0 数量或必拒微单误拉闸全局熔断！
        if target_unwind_qty <= Decimal::ZERO
            || target_unwind_qty < min_qty
            || (unwind_notional_usd > Decimal::ZERO && unwind_notional_usd < min_notional_usd)
        {
            let _ = self.route_untradeable_residual(
                filled_res,
                (filled_res.filled_qty - filled_res.fee_in_base_qty).max(Decimal::ZERO),
                unwind_notional_usd,
                min_notional_usd,
            );
            let total_fees = filled_res.fee_usd;
            let defer_note = format!(
                "[SUB_MIN_NOTIONAL_RESIDUAL_DEFERRED] Single-leg partial fill {} {} (${:.2} < ${}) below venue step/min_notional; skipped 0-qty rollback",
                filled_res.filled_qty, filled_res.symbol, unwind_notional_usd, min_notional_usd
            );
            return ctx.report(
                ExecutionStatus::RolledBack,
                ctx.opp.notional_usd,
                -total_fees,
                total_fees,
                vec![res0, res1],
                Vec::new(),
                defer_note,
            );
        }

        let Some(rb_req) =
            self.build_bounded_emergency_rollback_request(filled_leg, target_unwind_qty, ref_px)
        else {
            self.risk
                .trip_circuit_breaker("Emergency rollback reference price missing");
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                ctx.opp.notional_usd,
                -filled_res.fee_usd,
                filled_res.fee_usd,
                vec![res0, res1],
                Vec::new(),
                "[PAUSE_STRATEGY_ALERT] Missing reference BBO for bounded rollback collar",
            );
        };

        let rb_sent_ms = Utc::now().timestamp_millis();
        if let Err(err) = self.persist_wal_rollback(ctx.opp.id, &rb_req, rb_sent_ms) {
            return self.fail_closed_on_wal_error(ctx, err);
        }

        let raw_rb = self
            .dispatch_tracked_order(
                ctx.instance_id,
                filled_res.leg_index,
                rb_req.clone(),
                rb_sent_ms,
            )
            .await;
        let rb_res = self
            .resolve_ambiguous_leg_outcome(&rb_req, raw_rb, rb_sent_ms)
            .await;
        self.record_leg_outcome(&rb_res, Utc::now().timestamp_millis());
        let rb_ok = rb_res.success
            && !rb_res.is_ambiguous()
            && (rb_res.filled_qty + RESIDUAL_DELTA_TOLERANCE_QTY >= target_unwind_qty);
        let total_fees = filled_res.fee_usd + rb_res.fee_usd;
        let realized_pnl = if rb_res.success && rb_res.filled_qty > Decimal::ZERO {
            self.compute_unwind_spread_usd(filled_res, &rb_res, rb_res.filled_qty, ctx.now_ms)
                - total_fees
        } else {
            -total_fees
        };
        let failed_idx = failed_res.leg_index;
        let failed_err = failed_res
            .error
            .as_deref()
            .unwrap_or("unknown")
            .to_string();
        let filled_ex = filled_res.exchange;

        if rb_ok {
            self.risk
                .record_execution_failure("Single-leg failure rolled back");
            return ctx.report(
                ExecutionStatus::RolledBack,
                ctx.opp.notional_usd,
                realized_pnl,
                total_fees,
                vec![res0, res1],
                vec![rb_res],
                format!(
                    "Leg {} failed ({}); bounded ±150bps IocLimit unwind on {} completed to neutralize delta",
                    failed_idx, failed_err, filled_ex
                ),
            );
        }

        error!("CRITICAL: Bounded ±150bps emergency rollback order failed or incomplete!");
        self.risk
            .trip_circuit_breaker("Bounded ±150bps emergency rollback unwind failed");
        ctx.report(
            ExecutionStatus::RollbackFailed,
            ctx.opp.notional_usd,
            realized_pnl,
            total_fees,
            vec![res0, res1],
            vec![rb_res],
            "[PAUSE_STRATEGY_ALERT] CRITICAL: Both leg and bounded ±150bps IocLimit rollback failed; strategy paused & circuit breaker engaged",
        )
    }

    /// 精确计算双腿成交净盈亏（单次折算至 USD，彻底根除 `venue_quote_to_usdt_rate` 与 `quote_to_usd` 二次重复乘算汇率 Bug！）。
    pub(super) fn compute_two_leg_pnl(
        &self,
        opp: &ArbitrageOpportunity,
        res0: &LegExecutionResult,
        res1: &LegExecutionResult,
        total_fees: Decimal,
    ) -> Decimal {
        let same_base = split_symbol(&res0.symbol).map(|(b, _)| b.to_ascii_uppercase())
            == split_symbol(&res1.symbol).map(|(b, _)| b.to_ascii_uppercase());
        if opp.resolved_algorithm().is_lifecycle_position() || !same_base {
            return -total_fees;
        }
        if opp.strategy == StrategyKind::Triangular {
            return Decimal::ZERO;
        }
        let now_ms = Utc::now().timestamp_millis();
        let (buy_res, sell_res) = if res0.side == Side::Buy {
            (res0, res1)
        } else {
            (res1, res0)
        };
        let qty = buy_res.filled_qty.min(sell_res.filled_qty);
        let Some(buy_cost_usd) = self.quote_notional_to_usd(
            buy_res.exchange,
            &buy_res.symbol,
            buy_res.avg_fill_price * qty,
            now_ms,
        ) else {
            return -total_fees;
        };
        let Some(sell_proceeds_usd) = self.quote_notional_to_usd(
            sell_res.exchange,
            &sell_res.symbol,
            sell_res.avg_fill_price * qty,
            now_ms,
        ) else {
            return -total_fees;
        };
        (sell_proceeds_usd - buy_cost_usd) - total_fees
    }
}
