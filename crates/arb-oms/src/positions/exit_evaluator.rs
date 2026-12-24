//! 对冲持仓逐笔盯市（Mark-to-Market）、强平距离风险估值、资金费率周期结算与双腿联动退场执行器。

use super::*;

impl PositionManager {
    /// 刷新全部在途对冲持仓的实时盘口价差、强平距离与年化费率，返回满足风控减仓或真实费率收敛退出的持仓 ID。
    pub fn mark_to_market(&self, store: &MarketStore, auto_exit_apr_pct: Decimal) -> Vec<Uuid> {
        let mut to_close = Vec::new();
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.positions.write();

        for pos in guard.iter_mut() {
            if pos.status != PositionStatus::Open {
                continue;
            }
            let use_ema = self.exit_policy == PositionExitPolicy::LiveWorker;
            let has_live_apr = Self::refresh_position_quotes_and_apr(pos, store, use_ema);
            Self::refresh_position_risk_and_pnl(pos, Some(store));
            let both_books_fresh = Self::are_hedged_books_fresh(pos, store, now_ms);
            let trigger = match self.exit_policy {
                PositionExitPolicy::LiveWorker => Self::should_trigger_auto_exit(
                    pos,
                    now_ms,
                    auto_exit_apr_pct,
                    has_live_apr,
                    both_books_fresh,
                ),
                PositionExitPolicy::ControlPlane => {
                    if !pos.is_funding() {
                        false
                    } else {
                        let yield_collapsed = has_live_apr
                            && (now_ms - pos.opened_at_ms)
                                > CONTROL_PLANE_MIN_HOLD_BEFORE_YIELD_EXIT_MS
                            && pos.current_apr_pct < auto_exit_apr_pct;
                        pos.distance_to_liq_pct < MIN_SAFE_LIQ_DISTANCE_PCT || yield_collapsed
                    }
                }
            };
            if trigger {
                to_close.push(pos.id);
            }
        }

        to_close
    }

    /// 校验对冲组合多空双腿盘口是否同时处于新鲜有效窗口内，杜绝单所断流造成虚跳价差触发误止损。
    pub(super) fn are_hedged_books_fresh(
        pos: &HedgedPosition,
        store: &MarketStore,
        now_ms: i64,
    ) -> bool {
        let is_funding = pos.is_funding();
        store
            .validate_leg_freshness(
                pos.exchange,
                &pos.symbol,
                pos.long_instrument,
                now_ms,
                is_funding,
                EXIT_SPREAD_BOOK_MAX_AGE_MS,
            )
            .is_ok()
            && store
                .validate_leg_freshness(
                    pos.short_venue(),
                    &pos.symbol,
                    InstrumentType::Perp,
                    now_ms,
                    is_funding,
                    EXIT_SPREAD_BOOK_MAX_AGE_MS,
                )
                .is_ok()
    }

    pub(super) fn resolve_leg_funding_rate(
        store: &MarketStore,
        exchange: ExchangeId,
        symbol: &str,
        use_ema: bool,
    ) -> Option<Decimal> {
        let tick = store.get_funding(exchange, symbol)?;
        if use_ema && tick.source == crate::types::FeedSource::LiveWs {
            store
                .smoothed_funding_rate(exchange, symbol)
                .or(Some(tick.funding_rate))
        } else {
            Some(tick.funding_rate)
        }
    }

    /// 用最新盘口与资金费率行情刷新持仓报价与年化收益率；仅当所需费率腿均已在行情库就绪时返回 `true`。
    pub(super) fn refresh_position_quotes_and_apr(
        pos: &mut HedgedPosition,
        store: &MarketStore,
        use_ema: bool,
    ) -> bool {
        let short_venue = pos.short_venue();
        if let Some(long_book) = store.get_book(pos.exchange, &pos.symbol, pos.long_instrument) {
            if let Some(bid) = long_book.best_bid() {
                pos.current_spot_price = bid.price;
            }
        }
        if let Some(perp_book) = store.get_book(short_venue, &pos.symbol, InstrumentType::Perp) {
            if let Some(ask) = perp_book.best_ask() {
                pos.current_perp_price = ask.price;
            }
        }
        let long_fx =
            store.venue_quote_to_usdt_rate(pos.exchange, &pos.symbol, pos.long_instrument);
        let short_fx =
            store.venue_quote_to_usdt_rate(short_venue, &pos.symbol, InstrumentType::Perp);
        let cur_long_usdt = pos.current_spot_price * long_fx;
        let cur_short_usdt = pos.current_perp_price * short_fx;
        if cur_long_usdt > Decimal::ZERO {
            pos.current_basis_bps =
                (((cur_short_usdt - cur_long_usdt) / cur_long_usdt) * dec!(10000)).round_dp(2);
        }

        if pos.position_archetype == "cross_perp_funding" {
            let long_hrs = store.funding_interval_hours(pos.exchange, &pos.symbol).max(1);
            let short_hrs = store.funding_interval_hours(short_venue, &pos.symbol).max(1);
            pos.funding_interval_hours = long_hrs.min(short_hrs);
            if let (Some(long_rate), Some(short_rate)) = (
                Self::resolve_leg_funding_rate(store, pos.exchange, &pos.symbol, use_ema),
                Self::resolve_leg_funding_rate(store, short_venue, &pos.symbol, use_ema),
            ) {
                let short_apr =
                    short_rate * dec!(100) * (Decimal::from(24) / Decimal::from(short_hrs)) * dec!(365);
                let long_apr =
                    long_rate * dec!(100) * (Decimal::from(24) / Decimal::from(long_hrs)) * dec!(365);
                pos.current_apr_pct = (short_apr - long_apr).round_dp(2);
                return true;
            }
            return false;
        }
        if !pos.is_basis_reversion() {
            if let Some(short_rate) =
                Self::resolve_leg_funding_rate(store, short_venue, &pos.symbol, use_ema)
            {
                let dyn_hrs = store
                    .funding_interval_hours(short_venue, &pos.symbol)
                    .min(pos.funding_interval_hours.max(1))
                    .max(1);
                pos.funding_interval_hours = dyn_hrs;
                let apr =
                    short_rate * dec!(100) * (Decimal::from(24) / Decimal::from(dyn_hrs)) * dec!(365);
                pos.current_apr_pct = apr.round_dp(2);
                return true;
            }
            return false;
        }
        false
    }

    /// 计算双腿距强平百分比、保证金占用率、ADL 档位与按结算稳定币汇率折算的未实现净盈亏。
    pub(super) fn refresh_position_risk_and_pnl(pos: &mut HedgedPosition, store: Option<&MarketStore>) {
        if pos.current_perp_price > Decimal::ZERO && pos.leverage > Decimal::ZERO {
            let short_liq_px = pos.entry_perp_price
                * (dec!(1) + (dec!(1) / pos.leverage) - PERP_MAINT_MARGIN_BUFFER);
            let short_dist =
                ((short_liq_px - pos.current_perp_price) / pos.current_perp_price) * dec!(100);
            let min_dist = if pos.long_instrument == InstrumentType::Perp
                && pos.current_spot_price > Decimal::ZERO
            {
                let long_liq_px = pos.entry_spot_price
                    * (dec!(1) - (dec!(1) / pos.leverage) + PERP_MAINT_MARGIN_BUFFER);
                let long_dist =
                    ((pos.current_spot_price - long_liq_px) / pos.current_spot_price) * dec!(100);
                short_dist.min(long_dist)
            } else {
                short_dist
            };
            pos.distance_to_liq_pct = min_dist.max(Decimal::ZERO).round_dp(2);
            pos.margin_ratio_pct = (dec!(100)
                / (pos.leverage * (dec!(1) + min_dist / dec!(100)).max(dec!(0.2))))
            .min(dec!(99.9))
            .round_dp(1);
        }

        pos.adl_lights = if pos.current_apr_pct >= dec!(80) {
            4
        } else if pos.current_apr_pct >= dec!(50) {
            3
        } else if pos.current_apr_pct >= dec!(20) {
            2
        } else {
            1
        };

        if let Some((long_fx, short_fx)) = Self::resolve_leg_fx_rates(pos, store) {
            let long_leg_pnl = (pos.current_spot_price - pos.entry_spot_price) * pos.base_qty * long_fx;
            let short_leg_pnl =
                (pos.entry_perp_price - pos.current_perp_price) * pos.base_qty * short_fx;
            let basis_pnl_usd = long_leg_pnl + short_leg_pnl;
            pos.unrealized_basis_pnl_usd = basis_pnl_usd.round_dp(4);
        }
        pos.net_pnl_usd =
            (pos.unrealized_basis_pnl_usd + pos.accrued_funding_usd - pos.total_fees_usd)
                .round_dp(4);
        pos.pnl_attribution.explicit_fees_usd = pos.total_fees_usd.round_dp(4);
        pos.pnl_attribution.funding_cashflow_usd = pos.accrued_funding_usd.round_dp(4);
        if pos.status == PositionStatus::Closed {
            pos.pnl_attribution.price_spread_pnl_usd = pos.unrealized_basis_pnl_usd;
            pos.pnl_attribution.unrealized_mtm_usd = Decimal::ZERO;
        } else {
            pos.pnl_attribution.price_spread_pnl_usd = Decimal::ZERO;
            pos.pnl_attribution.unrealized_mtm_usd = pos.unrealized_basis_pnl_usd;
        }
    }

    /// 解析多空双腿各自交易所原始计价币一次精确折算为 USD（`USDT`）的汇率乘数；任一腿汇率缺失或脱锚时严格返回 `None`（Fail-Closed，严禁回退 `0` 或 `1`）。
    pub(super) fn resolve_leg_fx_rates(
        pos: &HedgedPosition,
        store: Option<&MarketStore>,
    ) -> Option<(Decimal, Decimal)> {
        let Some(s) = store else {
            return Some((Decimal::ONE, Decimal::ONE));
        };
        let now_ms = Utc::now().timestamp_millis();
        let long_fx = s
            .try_venue_quote_to_usdt_rate_at(pos.exchange, &pos.symbol, pos.long_instrument, now_ms)
            .filter(|v| *v > Decimal::ZERO)?;
        let short_fx = s
            .try_venue_quote_to_usdt_rate_at(
                pos.short_venue(),
                &pos.symbol,
                InstrumentType::Perp,
                now_ms,
            )
            .filter(|v| *v > Decimal::ZERO)?;
        Some((long_fx, short_fx))
    }

    /// 判断持仓是否触发强平保护、基差回归止盈/逆向止损（强制双腿盘口新鲜度校验）或已核验实时费率跌破退出线。
    pub(super) fn should_trigger_auto_exit(
        pos: &HedgedPosition,
        now_ms: i64,
        auto_exit_apr_pct: Decimal,
        has_live_apr: bool,
        both_books_fresh: bool,
    ) -> bool {
        if pos.distance_to_liq_pct < MIN_SAFE_LIQ_DISTANCE_PCT {
            return true;
        }
        if pos.is_basis_reversion() {
            let held_ms = now_ms.saturating_sub(pos.opened_at_ms);
            if let Some(ref plan) = pos.exit_plan {
                return plan
                    .evaluate_hedged_spread_barrier(
                        pos.entry_basis_bps,
                        pos.current_basis_bps,
                        held_ms,
                        both_books_fresh,
                    )
                    .is_some();
            }
            let timed_out = held_ms > MAX_BASIS_MR_HOLD_MS;
            if !both_books_fresh {
                return timed_out;
            }
            let converged = pos
                .target_exit_basis_bps
                .is_some_and(|target| pos.current_basis_bps <= target);
            let adverse_stop_loss = (pos.current_basis_bps - pos.entry_basis_bps)
                >= MAX_BASIS_MR_ADVERSE_STOP_LOSS_BPS;
            return converged || adverse_stop_loss || timed_out;
        }
        let hold_elapsed_ms = now_ms - pos.opened_at_ms;
        if both_books_fresh
            && pos
                .exit_plan
                .as_ref()
                .and_then(|p| p.max_adverse_basis_widening_bps)
                .is_some_and(|max_adv| (pos.current_basis_bps - pos.entry_basis_bps) >= max_adv)
        {
            return true;
        }
        if !has_live_apr {
            return false;
        }
        if pos.current_apr_pct <= NEGATIVE_BLEED_EXIT_APR_PCT
            && hold_elapsed_ms >= MIN_HOLD_BEFORE_NEGATIVE_BLEED_EXIT_MS
        {
            return true;
        }
        hold_elapsed_ms >= MIN_HOLD_BEFORE_ZERO_YIELD_EXIT_MS
            && pos.current_apr_pct <= auto_exit_apr_pct
    }

    /// 幂等结算一次资金费率周期：严格按各合约腿离散结算边界时间戳（`(venue, boundary_ms)`）去重，
    /// 即使 45 秒定时器在 8 小时内触发数百次，每个真实结算周期最多只计息 1 次！
    pub fn settle_funding_interval(
        &self,
        store: &MarketStore,
        portfolio: &AccountPortfolio,
    ) -> Decimal {
        self.settle_funding_interval_at(store, portfolio, Utc::now().timestamp_millis())
    }

    /// 带显式时间戳的幂等资金费率周期结算（供 Paper 定时器与确定性单测共享）。
    pub fn settle_funding_interval_at(
        &self,
        store: &MarketStore,
        portfolio: &AccountPortfolio,
        now_ms: i64,
    ) -> Decimal {
        let mut total_collected = Decimal::ZERO;
        let mut guard = self.positions.write();

        for pos in guard.iter_mut() {
            if pos.status != PositionStatus::Open || !pos.is_funding() {
                continue;
            }
            let short_venue = pos.short_venue();
            let Some(short_tick) = store.get_funding(short_venue, &pos.symbol) else {
                continue;
            };
            let short_interval_ms =
                (store.funding_interval_hours(short_venue, &pos.symbol).max(1) as i64) * 3_600_000;
            let short_boundary = Self::resolve_due_funding_boundary(
                short_tick.next_funding_time_ms,
                short_interval_ms,
                pos.opened_at_ms,
                now_ms,
                pos.last_settled_funding_ts_by_venue
                    .get(&short_venue)
                    .copied()
                    .unwrap_or(0),
            );
            let long_due = if pos.long_instrument == InstrumentType::Perp {
                let Some(long_tick) = store.get_funding(pos.exchange, &pos.symbol) else {
                    continue;
                };
                let long_interval_ms = (store
                    .funding_interval_hours(pos.exchange, &pos.symbol)
                    .max(1) as i64)
                    * 3_600_000;
                Self::resolve_due_funding_boundary(
                    long_tick.next_funding_time_ms,
                    long_interval_ms,
                    pos.opened_at_ms,
                    now_ms,
                    pos.last_settled_funding_ts_by_venue
                        .get(&pos.exchange)
                        .copied()
                        .unwrap_or(0),
                )
                .map(|b| (b, long_tick.funding_rate))
            } else {
                None
            };
            if short_boundary.is_none() && long_due.is_none() {
                continue;
            }

            let mut payout = Decimal::ZERO;
            if let Some(boundary_ms) = short_boundary {
                let short_mark = Self::latest_short_price(pos);
                let short_payout =
                    (pos.base_qty * short_mark * short_tick.funding_rate).round_dp(4);
                pos.last_settled_funding_ts_by_venue
                    .insert(short_venue, boundary_ms);
                payout += short_payout;
                let short_collat = if short_venue == ExchangeId::Hyperliquid {
                    "USDC"
                } else {
                    "USDT"
                };
                let cur_short_bal = portfolio.spot_balance(short_venue, short_collat);
                portfolio.set_spot_balance(
                    short_venue,
                    short_collat,
                    (cur_short_bal + short_payout).max(Decimal::ZERO),
                );
            }

            if let Some((boundary_ms, long_rate)) = long_due {
                let long_mark = Self::latest_long_price(pos);
                let long_payout = -(pos.base_qty * long_mark * long_rate).round_dp(4);
                pos.last_settled_funding_ts_by_venue
                    .insert(pos.exchange, boundary_ms);
                payout += long_payout;
                let long_collat = if pos.exchange == ExchangeId::Hyperliquid {
                    "USDC"
                } else {
                    "USDT"
                };
                let cur_long_bal = portfolio.spot_balance(pos.exchange, long_collat);
                portfolio.set_spot_balance(
                    pos.exchange,
                    long_collat,
                    (cur_long_bal + long_payout).max(Decimal::ZERO),
                );
            }

            payout = payout.round_dp(4);
            pos.accrued_funding_usd = (pos.accrued_funding_usd + payout).round_dp(4);
            pos.funding_settlements_count += 1;
            pos.net_pnl_usd = (pos.unrealized_basis_pnl_usd + pos.accrued_funding_usd
                - pos.total_fees_usd)
                .round_dp(4);
            total_collected += payout;
            self.persist_position_logged(pos, "settle_funding_interval");
        }

        total_collected.round_dp(4)
    }

    /// 实盘模式资金费率权威现金流同步：按交易所同步的真实 `cumulative_funding_usd` 幂等覆盖活跃对冲持仓的累计资金费（绝不盲目定时累加）。
    pub fn sync_authoritative_funding_from_ledger(&self, ledger: &ExchangeLedgerSnapshot) {
        let mut guard = self.positions.write();
        for pos in guard.iter_mut() {
            if pos.status != PositionStatus::Open || !pos.is_funding() {
                continue;
            }
            let short_venue = pos.short_venue();
            let short_funding = ledger
                .positions
                .iter()
                .find(|p| {
                    p.exchange == short_venue
                        && p.symbol.eq_ignore_ascii_case(&pos.symbol)
                        && p.instrument == InstrumentType::Perp
                        && p.direction.eq_ignore_ascii_case("SHORT")
                })
                .map(|p| p.cumulative_funding_usd);
            let long_funding = if pos.long_instrument == InstrumentType::Perp {
                ledger
                    .positions
                    .iter()
                    .find(|p| {
                        p.exchange == pos.exchange
                            && p.symbol.eq_ignore_ascii_case(&pos.symbol)
                            && p.instrument == InstrumentType::Perp
                            && p.direction.eq_ignore_ascii_case("LONG")
                    })
                    .map(|p| p.cumulative_funding_usd)
            } else {
                Some(Decimal::ZERO)
            };
            if let (Some(sf), Some(lf)) = (short_funding, long_funding) {
                let total_auth = (sf + lf).round_dp(4);
                if pos.last_authoritative_cum_funding_usd != Some(total_auth) {
                    pos.last_authoritative_cum_funding_usd = Some(total_auth);
                    pos.accrued_funding_usd = total_auth;
                    pos.net_pnl_usd = (pos.unrealized_basis_pnl_usd + pos.accrued_funding_usd
                        - pos.total_fees_usd)
                        .round_dp(4);
                    self.persist_position_logged(pos, "sync_authoritative_funding_from_ledger");
                }
            }
        }
    }

    fn resolve_due_funding_boundary(
        next_funding_time_ms: i64,
        interval_ms: i64,
        opened_at_ms: i64,
        now_ms: i64,
        last_settled_ms: i64,
    ) -> Option<i64> {
        let step = interval_ms.max(3_600_000);
        let candidate = if next_funding_time_ms > 0 {
            if now_ms >= next_funding_time_ms {
                next_funding_time_ms
            } else {
                next_funding_time_ms.saturating_sub(step)
            }
        } else {
            (now_ms / step) * step
        };
        if candidate > opened_at_ms && candidate <= now_ms && candidate > last_settled_ms {
            Some(candidate)
        } else {
            None
        }
    }

    /// 原子平掉在途对冲持仓并返回更新后的已平仓对象。
    pub async fn close_position(
        &self,
        position_id: Uuid,
        executor: Arc<dyn ExchangeExecutor>,
        reason: impl Into<String>,
    ) -> anyhow::Result<HedgedPosition> {
        let (closed, _) = self
            .close_position_with_report(position_id, executor, None, reason)
            .await?;
        Ok(closed)
    }

    /// 原子执行双腿平仓（`Sell Long + Buy Short`），按双所结算稳定币汇率折算平仓实现基差损益并生成可上报归因的平仓 `ExecutionReport`。
    pub async fn close_position_with_report(
        &self,
        position_id: Uuid,
        executor: Arc<dyn ExchangeExecutor>,
        store: Option<&MarketStore>,
        reason: impl Into<String>,
    ) -> anyhow::Result<(HedgedPosition, ExecutionReport)> {
        let attached_pf = self.portfolio.read().clone();
        self.close_position_with_portfolio(
            position_id,
            executor,
            store,
            attached_pf.as_ref(),
            reason,
        )
        .await
    }

    /// 原子加锁 `Open -> Closing` 后执行双腿有界限价平仓（支持 `Ambiguous` 权威反查、单边部分成交/拒单紧急回补中性化及 `ManualInterventionRequired` 锁止）。
    pub async fn close_position_with_portfolio(
        &self,
        position_id: Uuid,
        executor: Arc<dyn ExchangeExecutor>,
        store: Option<&MarketStore>,
        portfolio_opt: Option<&AccountPortfolio>,
        reason: impl Into<String>,
    ) -> anyhow::Result<(HedgedPosition, ExecutionReport)> {
        self.close_position_with_vault(
            position_id,
            executor,
            store,
            portfolio_opt,
            None,
            reason,
        )
        .await
    }

    /// 在可选 `CredentialVault` 子账户作用域下执行双腿有界 `±150 bps` `IocLimit` 平仓；任何不确定态必须先对账核实，任何非对称成交立即反向回补中性化！
    pub async fn close_position_with_vault(
        &self,
        position_id: Uuid,
        executor: Arc<dyn ExchangeExecutor>,
        store: Option<&MarketStore>,
        portfolio_opt: Option<&AccountPortfolio>,
        vault: Option<&CredentialVault>,
        reason: impl Into<String>,
    ) -> anyhow::Result<(HedgedPosition, ExecutionReport)> {
        let mut pos = self.acquire_closing_lock(position_id)?;
        let now_ms = Utc::now().timestamp_millis();
        if let Some(ref risk) = *self.risk_engine.read() {
            let long_scope = pos.scoped_accounts.get(&pos.exchange).map(String::as_str);
            let short_scope = pos
                .scoped_accounts
                .get(&pos.short_venue())
                .map(String::as_str);
            if let Err(err) = risk
                .check_and_consume_escape_quota(long_scope, pos.exchange, &pos.symbol, now_ms)
                .and_then(|_| {
                    risk.check_and_consume_escape_quota(
                        short_scope,
                        pos.short_venue(),
                        &pos.symbol,
                        now_ms,
                    )
                })
            {
                self.restore_hedged_closing_to_open(position_id);
                return Err(anyhow::anyhow!("Escape quota saturated for hedged exit: {}", err));
            }
        }
        let long_unwind_qty = self.resolve_long_unwind_qty(&pos, portfolio_opt);
        let (sell_long_req, cover_perp_req) =
            self.build_hedged_exit_requests(&pos, long_unwind_qty, store);
        if let Err(err) = self
            .persist_exit_wal_record_async(
                position_id,
                pos.opening_strategy_ids.first().cloned(),
                if pos.is_funding() {
                    StrategyKind::FundingRate
                } else {
                    StrategyKind::Spatial
                },
                pos.algorithm,
                &pos.position_archetype,
                pos.scoped_accounts.clone(),
                vec![sell_long_req.clone(), cover_perp_req.clone()],
                now_ms,
            )
            .await
        {
            self.restore_hedged_closing_to_open(position_id);
            return Err(err);
        }
        let long_scope = pos
            .scoped_accounts
            .get(&pos.exchange)
            .map(String::as_str)
            .unwrap_or("venue-default");
        let short_scope = pos
            .scoped_accounts
            .get(&pos.short_venue())
            .map(String::as_str)
            .unwrap_or("venue-default");
        let inst_ref = pos.opening_strategy_ids.first().map(String::as_str);
        self.register_exit_in_fsm(long_scope, inst_ref, &sell_long_req, now_ms);
        self.register_exit_in_fsm(short_scope, inst_ref, &cover_perp_req, now_ms);

        let (spot_res, perp_res) = tokio::join!(
            Self::execute_scoped_exit_leg(
                &executor,
                store,
                vault,
                &pos.scoped_accounts,
                0,
                sell_long_req.clone()
            ),
            Self::execute_scoped_exit_leg(
                &executor,
                store,
                vault,
                &pos.scoped_accounts,
                1,
                cover_perp_req.clone()
            ),
        );
        self.update_exit_in_fsm(&sell_long_req, &spot_res);
        self.update_exit_in_fsm(&cover_perp_req, &perp_res);
        let long_full = spot_res.success
            && !spot_res.is_ambiguous()
            && (spot_res.filled_qty + EXIT_FILL_EPSILON >= long_unwind_qty);
        let short_full = perp_res.success
            && !perp_res.is_ambiguous()
            && (perp_res.filled_qty + EXIT_FILL_EPSILON >= pos.base_qty);
        if !long_full || !short_full {
            let rehedge_opt = self
                .try_neutralize_asymmetric_unwind(
                    &pos,
                    long_unwind_qty,
                    &spot_res,
                    &perp_res,
                    &executor,
                    vault,
                    store,
                )
                .await;
            let any_ambiguous = spot_res.is_ambiguous()
                || perp_res.is_ambiguous()
                || rehedge_opt
                    .as_ref()
                    .is_some_and(LegExecutionResult::is_ambiguous);
            let err = self.transition_failed_unwind_state(
                position_id,
                pos,
                long_unwind_qty,
                &spot_res,
                &perp_res,
                rehedge_opt.as_ref(),
                any_ambiguous,
            );
            if !any_ambiguous {
                self.complete_exit_wal_clean_async(position_id).await;
            }
            return Err(err);
        }

        let close_reason = reason.into();
        let closed_at_ms = Utc::now().timestamp_millis();
        let exit_fees = spot_res.fee_usd + perp_res.fee_usd;
        let final_basis_pnl =
            Self::compute_closed_basis_pnl_usd(&pos, &spot_res, &perp_res, store);

        pos.current_spot_price = spot_res.avg_fill_price;
        pos.current_perp_price = perp_res.avg_fill_price;
        pos.unrealized_basis_pnl_usd = final_basis_pnl.round_dp(4);
        pos.total_fees_usd = (pos.total_fees_usd + exit_fees).round_dp(4);
        pos.net_pnl_usd = (pos.unrealized_basis_pnl_usd + pos.accrued_funding_usd
            - pos.total_fees_usd)
            .round_dp(4);
        pos.status = PositionStatus::Closed;
        pos.closed_at_ms = Some(closed_at_ms);
        pos.close_reason = Some(close_reason.clone());

        {
            let mut guard = self.positions.write();
            if let Some(slot) = guard.iter_mut().find(|p| p.id == position_id) {
                *slot = pos.clone();
            }
            Self::prune_closed_hedged_positions_locked(&mut guard);
        }
        self.persist_position_logged(&pos, "close_position_with_vault_closed");
        self.clear_hedged_reduce_only_freezes_if_no_degraded(&pos);
        self.complete_exit_wal_clean_async(position_id).await;
        let close_report = Self::build_close_execution_report(
            &pos,
            spot_res,
            perp_res,
            final_basis_pnl,
            &close_reason,
        );
        Ok((pos, close_report))
    }

    #[inline]
    pub(super) fn latest_long_price(pos: &HedgedPosition) -> Decimal {
        if pos.current_spot_price > Decimal::ZERO {
            pos.current_spot_price
        } else {
            pos.entry_spot_price
        }
    }

    #[inline]
    pub(super) fn latest_short_price(pos: &HedgedPosition) -> Decimal {
        if pos.current_perp_price > Decimal::ZERO {
            pos.current_perp_price
        } else {
            pos.entry_perp_price
        }
    }

    fn restore_hedged_closing_to_open(&self, position_id: Uuid) {
        let updated = {
            let mut guard = self.positions.write();
            guard.iter_mut().find(|p| p.id == position_id).map(|slot| {
                slot.status = PositionStatus::Open;
                slot.clone()
            })
        };
        if let Some(p) = updated {
            self.persist_position_logged(&p, "restore_hedged_closing_to_open");
        }
    }

    fn build_hedged_exit_requests(
        &self,
        pos: &HedgedPosition,
        long_unwind_qty: Decimal,
        store: Option<&MarketStore>,
    ) -> (OrderRequest, OrderRequest) {
        let short_venue = pos.short_venue();
        let long_ref_px = store
            .and_then(|s| s.get_book(pos.exchange, &pos.symbol, pos.long_instrument))
            .and_then(|b| b.best_bid().map(|l| l.price))
            .filter(|p| *p > Decimal::ZERO)
            .unwrap_or_else(|| Self::latest_long_price(pos));
        let short_ref_px = store
            .and_then(|s| s.get_book(short_venue, &pos.symbol, InstrumentType::Perp))
            .and_then(|b| b.best_ask().map(|l| l.price))
            .filter(|p| *p > Decimal::ZERO)
            .unwrap_or_else(|| Self::latest_short_price(pos));
        let is_emergency = pos.distance_to_liq_pct < MIN_SAFE_LIQ_DISTANCE_PCT;
        let collar_bps = if is_emergency {
            EXIT_COLLAR_BPS
        } else {
            pos.exit_plan
                .as_ref()
                .map(|p| p.normal_exit_collar_bps)
                .unwrap_or(EXIT_COLLAR_BPS)
        };
        let sell_collar = self.compute_bounded_exit_limit_price_with_bps(
            pos.exchange,
            &pos.symbol,
            pos.long_instrument,
            Side::Sell,
            long_ref_px,
            collar_bps,
        );
        let buy_collar = self.compute_bounded_exit_limit_price_with_bps(
            short_venue,
            &pos.symbol,
            InstrumentType::Perp,
            Side::Buy,
            short_ref_px,
            collar_bps,
        );
        let eff_lev = pos.leverage.max(Decimal::ONE);
        let sell_long_req = OrderRequest {
            client_order_id: crate::execution::next_neutral_client_order_id('x'),
            exchange: pos.exchange,
            symbol: pos.symbol.clone(),
            instrument: pos.long_instrument,
            side: Side::Sell,
            order_type: OrderType::IocLimit,
            quantity: long_unwind_qty,
            limit_price: Some(sell_collar),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: pos.long_instrument == InstrumentType::Perp,
            effective_leverage: eff_lev,
        };
        let cover_perp_req = OrderRequest {
            client_order_id: crate::execution::next_neutral_client_order_id('x'),
            exchange: short_venue,
            symbol: pos.symbol.clone(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::IocLimit,
            quantity: pos.base_qty,
            limit_price: Some(buy_collar),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: true,
            effective_leverage: eff_lev,
        };
        (sell_long_req, cover_perp_req)
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_neutralize_asymmetric_unwind(
        &self,
        pos: &HedgedPosition,
        long_unwind_qty: Decimal,
        spot_res: &LegExecutionResult,
        perp_res: &LegExecutionResult,
        executor: &Arc<dyn ExchangeExecutor>,
        vault: Option<&CredentialVault>,
        store: Option<&MarketStore>,
    ) -> Option<LegExecutionResult> {
        // 任一腿仍处于不确定态时严禁盲目反向对冲，必须等待人工或账本权威核实。
        if spot_res.is_ambiguous() || perp_res.is_ambiguous() {
            return None;
        }
        let long_full = spot_res.success && (spot_res.filled_qty + EXIT_FILL_EPSILON >= long_unwind_qty);
        let eff_long_closed = if long_full {
            pos.base_qty
        } else {
            spot_res.filled_qty.max(Decimal::ZERO)
        };
        let short_closed = perp_res.filled_qty.max(Decimal::ZERO);
        let short_venue = pos.short_venue();

        let (rehedge_ex, rehedge_inst, rehedge_side, raw_delta, ref_px) =
            if short_closed > eff_long_closed + EXIT_FILL_EPSILON {
                let px = store
                    .and_then(|s| s.get_book(short_venue, &pos.symbol, InstrumentType::Perp))
                    .and_then(|b| b.best_bid().map(|l| l.price))
                    .filter(|p| *p > Decimal::ZERO)
                    .unwrap_or_else(|| Self::latest_short_price(pos));
                (
                    short_venue,
                    InstrumentType::Perp,
                    Side::Sell,
                    short_closed - eff_long_closed,
                    px,
                )
            } else if eff_long_closed > short_closed + EXIT_FILL_EPSILON {
                let px = store
                    .and_then(|s| s.get_book(pos.exchange, &pos.symbol, pos.long_instrument))
                    .and_then(|b| b.best_ask().map(|l| l.price))
                    .filter(|p| *p > Decimal::ZERO)
                    .unwrap_or_else(|| Self::latest_long_price(pos));
                (
                    pos.exchange,
                    pos.long_instrument,
                    Side::Buy,
                    eff_long_closed - short_closed,
                    px,
                )
            } else {
                return None;
            };

        let qty = if let Some(ref cat) = *self.catalog.read() {
            cat.get(rehedge_ex, &pos.symbol, rehedge_inst)
                .map(|spec| spec.floor_base_qty(raw_delta))
                .unwrap_or_else(|| raw_delta.normalize())
        } else {
            raw_delta.normalize()
        };
        if qty <= Decimal::ZERO {
            return None;
        }
        let collar_px = self.compute_bounded_exit_limit_price(
            rehedge_ex,
            &pos.symbol,
            rehedge_inst,
            rehedge_side,
            ref_px,
        );
        let rehedge_req = OrderRequest {
            client_order_id: crate::execution::next_neutral_client_order_id('r'),
            exchange: rehedge_ex,
            symbol: pos.symbol.clone(),
            instrument: rehedge_inst,
            side: rehedge_side,
            order_type: OrderType::IocLimit,
            quantity: qty,
            limit_price: Some(collar_px),
            decision_expected_price: None,
            is_rollback: true,
            reduce_only: false,
            effective_leverage: pos.leverage.max(Decimal::ONE),
        };
        let sent_ms = Utc::now().timestamp_millis();
        // 发包前必须先将重对冲单落盘至 Exit Crash-WAL `rollback_legs`，防止进程崩溃重启后在不知已重对冲的情况下误卖另一腿留下裸敞口！
        if let Err(err) = self
            .persist_exit_wal_rollback_async(pos.id, &rehedge_req, sent_ms)
            .await
        {
            error!(
                position_id = %pos.id,
                error = %err,
                "Fail-Closed: failed to persist rehedge rollback leg to Crash-WAL before dispatch"
            );
            return None;
        }
        let rehedge_scope = pos
            .scoped_accounts
            .get(&rehedge_ex)
            .map(String::as_str)
            .unwrap_or("venue-default");
        let inst_ref = pos.opening_strategy_ids.first().map(String::as_str);
        self.register_exit_in_fsm(rehedge_scope, inst_ref, &rehedge_req, sent_ms);
        let res = Self::execute_scoped_exit_leg(
            executor,
            store,
            vault,
            &pos.scoped_accounts,
            2,
            rehedge_req.clone(),
        )
        .await;
        self.update_exit_in_fsm(&rehedge_req, &res);
        Some(res)
    }

    fn acquire_closing_lock(&self, position_id: Uuid) -> anyhow::Result<HedgedPosition> {
        let locked = {
            let mut guard = self.positions.write();
            let Some(slot) = guard.iter_mut().find(|p| p.id == position_id) else {
                anyhow::bail!("Hedged position {} not found", position_id);
            };
            match slot.status {
                PositionStatus::Open => {
                    slot.status = PositionStatus::Closing;
                    slot.clone()
                }
                PositionStatus::Closing => {
                    anyhow::bail!(
                        "Hedged position {} is already Closing in flight; duplicate unwind blocked",
                        position_id
                    );
                }
                PositionStatus::Degraded => {
                    anyhow::bail!(
                        "Hedged position {} is in Degraded single-leg residual state; dual-leg unwind blocked to prevent opening naked counter-leg",
                        position_id
                    );
                }
                PositionStatus::ManualInterventionRequired => {
                    anyhow::bail!(
                        "Hedged position {} is locked in ManualInterventionRequired; automatic re-close blocked",
                        position_id
                    );
                }
                PositionStatus::Closed => {
                    anyhow::bail!("Hedged position {} is already Closed", position_id);
                }
            }
        };
        if let Err(err) = self.persist_position(&locked) {
            self.persist_error_count.fetch_add(1, Ordering::Relaxed);
            error!(
                position_id = %position_id,
                error = %err,
                "Failed to persist Closing lock for HedgedPosition; rolling back to Open"
            );
            let mut guard = self.positions.write();
            if let Some(slot) = guard.iter_mut().find(|p| p.id == position_id) {
                slot.status = PositionStatus::Open;
            }
            return Err(err);
        }
        Ok(locked)
    }

    /// 按仓位绑定的显式子账户作用域精确读取扣除在途卖单冻结后的真实可用现货余额并向下对齐步长，彻底根除误读全所汇总余额触发 `-2010` 拒单。
    pub(super) fn resolve_spot_sell_unwind_qty(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        scoped_accounts: &BTreeMap<ExchangeId, String>,
        nominal_base_qty: Decimal,
        portfolio_opt: Option<&AccountPortfolio>,
    ) -> Decimal {
        let mut target_qty = nominal_base_qty;
        if let (Some(pf), Some((base, _))) = (portfolio_opt, crate::types::split_symbol(symbol)) {
            let raw_acc = scoped_accounts
                .get(&exchange)
                .map(String::as_str)
                .unwrap_or("");
            let eff_acc = if raw_acc.trim().is_empty()
                || CredentialVault::is_default_account_sentinel(exchange, raw_acc)
            {
                ""
            } else {
                raw_acc.trim()
            };
            let avail = pf.available_spot_balance_for_account(eff_acc, exchange, base);
            let is_hydrated_sub =
                !eff_acc.is_empty() && pf.is_subaccount_hydrated(eff_acc, exchange);
            let fee_floor = nominal_base_qty * SPOT_FEE_CLAMP_FLOOR_RATIO;
            if avail > Decimal::ZERO
                && avail < nominal_base_qty
                && (is_hydrated_sub || avail >= fee_floor)
            {
                target_qty = avail;
            }
        }
        if let Some(ref cat) = *self.catalog.read() {
            if let Some(spec) = cat.get(exchange, symbol, InstrumentType::Spot) {
                let floored = spec.floor_base_qty(target_qty);
                if floored > Decimal::ZERO {
                    return floored;
                }
            }
        }
        target_qty.normalize()
    }

    /// 解析对冲组合多头腿退场数量（现货多头按绑定子账户真实可用余额步长向下截断，永续多头按合约步长对齐）。
    fn resolve_long_unwind_qty(
        &self,
        pos: &HedgedPosition,
        portfolio_opt: Option<&AccountPortfolio>,
    ) -> Decimal {
        if pos.long_instrument == InstrumentType::Spot {
            return self.resolve_spot_sell_unwind_qty(
                pos.exchange,
                &pos.symbol,
                &pos.scoped_accounts,
                pos.base_qty,
                portfolio_opt,
            );
        }
        if let Some(ref cat) = *self.catalog.read() {
            if let Some(spec) = cat.get(pos.exchange, &pos.symbol, pos.long_instrument) {
                let floored = spec.floor_base_qty(pos.base_qty);
                if floored > Decimal::ZERO {
                    return floored;
                }
            }
        }
        pos.base_qty.normalize()
    }

    #[allow(clippy::too_many_arguments)]
    fn transition_failed_unwind_state(
        &self,
        position_id: Uuid,
        mut pos: HedgedPosition,
        long_unwind_qty: Decimal,
        spot_res: &LegExecutionResult,
        perp_res: &LegExecutionResult,
        rehedge_res: Option<&LegExecutionResult>,
        any_ambiguous: bool,
    ) -> anyhow::Error {
        let both_confirmed_zero = !spot_res.success
            && !perp_res.success
            && spot_res.is_confirmed_zero_exposure()
            && perp_res.is_confirmed_zero_exposure()
            && spot_res.filled_qty <= Decimal::ZERO
            && perp_res.filled_qty <= Decimal::ZERO;

        if both_confirmed_zero {
            pos.status = PositionStatus::ManualInterventionRequired;
            pos.close_reason = Some(format!(
                "MANUAL_INTERVENTION_REQUIRED: both unwind legs rejected with zero fill (long_err={:?}, short_err={:?})",
                spot_res.error, perp_res.error
            ));
        } else {
            let long_full =
                spot_res.success && (spot_res.filled_qty + EXIT_FILL_EPSILON >= long_unwind_qty);
            let eff_long_closed = if long_full {
                pos.base_qty
            } else {
                spot_res.filled_qty.max(Decimal::ZERO)
            };
            let short_closed = perp_res.filled_qty.max(Decimal::ZERO);
            let rehedged_long = rehedge_res
                .filter(|r| r.success && r.side == Side::Buy)
                .map(|r| r.filled_qty)
                .unwrap_or(Decimal::ZERO);
            let rehedged_short = rehedge_res
                .filter(|r| r.success && r.side == Side::Sell)
                .map(|r| r.filled_qty)
                .unwrap_or(Decimal::ZERO);
            let unclosed_long =
                (pos.base_qty - eff_long_closed + rehedged_long).max(Decimal::ZERO);
            let unclosed_short =
                (pos.base_qty - short_closed + rehedged_short).max(Decimal::ZERO);
            let rehedge_fee = rehedge_res.map(|r| r.fee_usd).unwrap_or(Decimal::ZERO);
            pos.total_fees_usd =
                (pos.total_fees_usd + spot_res.fee_usd + perp_res.fee_usd + rehedge_fee)
                    .round_dp(4);

            // 若无任何未决未知单且重对冲未能配平（残留单边或不对称敞口），立即将残余腿转换为 `DirectionalLivePosition(Degraded)` 交由后台逃生通道持续减仓，原 `HedgedPosition` 闭合归档！
            if !any_ambiguous && (unclosed_long - unclosed_short).abs() > EXIT_FILL_EPSILON {
                let reason = format!(
                    "CONVERTED_TO_DEGRADED_DIRECTIONAL_ESCAPE: asymmetric unwind residual transferred to escape channel (unclosed_long={}, unclosed_short={})",
                    unclosed_long, unclosed_short
                );
                let _ = self.convert_hedged_residual_legs_to_degraded_directional(
                    pos,
                    unclosed_long,
                    unclosed_short,
                    reason,
                );
                return anyhow::anyhow!(
                    "Asymmetric unwind residual converted to Degraded DirectionalLivePosition for escape unwind (unclosed_long={}, unclosed_short={})",
                    unclosed_long,
                    unclosed_short
                );
            }

            pos.base_qty = unclosed_long.max(unclosed_short).normalize();
            pos.status = PositionStatus::ManualInterventionRequired;
            pos.close_reason = Some(format!(
                "MANUAL_INTERVENTION_REQUIRED: asymmetric unwind halted (long_filled={}, unclosed_long={}, short_filled={}, unclosed_short={}, rehedged={})",
                spot_res.filled_qty,
                unclosed_long,
                perp_res.filled_qty,
                unclosed_short,
                rehedged_long + rehedged_short
            ));
        }

        {
            let mut guard = self.positions.write();
            if let Some(slot) = guard.iter_mut().find(|p| p.id == position_id) {
                *slot = pos.clone();
            }
        }
        self.persist_position_logged(&pos, "transition_failed_unwind_state");
        anyhow::anyhow!(
            "Dual-leg position unwind failed and locked to ManualInterventionRequired (spot_ok={}, perp_ok={})",
            spot_res.success,
            perp_res.success
        )
    }

    /// 按多空双腿各自交易所的结算稳定币汇率一次精确计算平仓最终落袋的美元基差损益；若汇率缺失则保留上次已核实基差估值（严禁乘 `0` 归零）。
    pub(super) fn compute_closed_basis_pnl_usd(
        pos: &HedgedPosition,
        long_exit: &LegExecutionResult,
        short_exit: &LegExecutionResult,
        store: Option<&MarketStore>,
    ) -> Decimal {
        let Some((long_fx, short_fx)) = Self::resolve_leg_fx_rates(pos, store) else {
            return pos.unrealized_basis_pnl_usd;
        };
        ((long_exit.avg_fill_price - pos.entry_spot_price) * long_fx
            + (pos.entry_perp_price - short_exit.avg_fill_price) * short_fx)
            * pos.base_qty
    }

    /// 组装对冲持仓双腿平仓的 `ExecutionReport`，仅确认本次平仓实现的基差回归损益与平仓手续费（建仓手续费已在建仓回报中计入）。
    pub(super) fn build_close_execution_report(
        pos: &HedgedPosition,
        long_exit: LegExecutionResult,
        short_exit: LegExecutionResult,
        final_basis_pnl_usd: Decimal,
        close_reason: &str,
    ) -> ExecutionReport {
        let exit_fees = long_exit.fee_usd + short_exit.fee_usd;
        let close_realized_pnl = (final_basis_pnl_usd - exit_fees).round_dp(4);
        let strategy = if pos.is_basis_reversion() {
            StrategyKind::Spatial
        } else {
            StrategyKind::FundingRate
        };
        let latency_us = long_exit.latency_us.max(short_exit.latency_us);
        ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            execution_instance_id: pos.opening_strategy_ids.first().cloned(),
            opportunity_id: pos.id,
            round_trip_id: pos.id,
            execution_role: crate::types::ExecutionRole::Exit,
            cost_model_version: None,
            strategy,
            summary: format!(
                "{} Dual-Leg Unwind: Sell {} @ {} / Buy {} @ {} (Basis PnL {:+.4} USD)",
                pos.symbol,
                pos.exchange,
                long_exit.avg_fill_price.round_dp(4),
                pos.short_venue(),
                short_exit.avg_fill_price.round_dp(4),
                final_basis_pnl_usd
            ),
            status: ExecutionStatus::Filled,
            notional_usd: pos.notional_usd,
            calibrated_ev_usd: None,
            realized_pnl_usd: close_realized_pnl,
            total_fees_usd: exit_fees.round_dp(4),
            leg_results: vec![long_exit, short_exit],
            rollback_results: Vec::new(),
            total_latency_us: latency_us,
            timestamp_ms: pos.closed_at_ms.unwrap_or_else(|| Utc::now().timestamp_millis()),
            notes: format!("[CLOSE_POSITION:{}] {}", pos.id, close_reason),
        }
    }

}
