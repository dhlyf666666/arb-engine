//! 36 家族 6 关回测筛选实验室与前向模拟试跑共享确定性内核（`KlineScreeningEngine`）。
//! 回测与前向模拟试跑共用同一套指标计算、信号状态机、资金费率计提与止盈止损规则（Sim-Live 零分叉）。

use std::collections::HashMap;

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use super::models::{
    CandidateScreeningResult, EquityCurvePoint, FamilyScreeningSummary, HourlyFundingSample,
    KlineStrategyCandidate, KlineTimeframe, KlineTrialLedgerState, LabStrategyFamily, OhlcvCandle,
    ScreeningLabReport, ScreeningRunConfig, StrategyParamSpec, TrialTradeRecord,
    TrialVirtualPosition,
};
use super::signals::{
    compute_strategy_bar_signals, evaluate_signal_at_bar, BarSignalDecision, IndicatorBundle,
};

const BPS_DIVISOR: Decimal = dec!(10_000);
const MAX_EQUITY_CURVE_POINTS: usize = 96;
const MAX_RECENT_TRADES: usize = 80;
const CURVE_KEEP_TOP_N: usize = 64;

/// 前向模拟试跑单轮同步上下文（同时提供 `1h`/`4h` 已闭合 K 线与实时价，保障多周期共振与跨币种家族同源执行）。
pub struct ForwardTrialMarketContext<'a> {
    pub candles_by_key: &'a HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
    pub funding_by_symbol: &'a HashMap<String, Vec<HourlyFundingSample>>,
    pub live_prices: &'a HashMap<String, Decimal>,
    pub now_ms: i64,
}

/// 单次策略回测内部的单腿模拟持仓与资金账本。
struct SimBook {
    equity: Decimal,
    peak_equity: Decimal,
    full_max_dd_pct: Decimal,
    oos_peak_equity: Decimal,
    oos_max_dd_pct: Decimal,
    oos_start_equity: Decimal,
    total_fees: Decimal,
    funding_net: Decimal,
    full_trades: usize,
    oos_trades: usize,
    oos_gross_wins: Decimal,
    oos_max_win: Decimal,
    pos_dir: i8,
    pos_qty: Decimal,
    pos_entry_px: Decimal,
    pos_stop_px: Option<Decimal>,
    pos_tp_px: Option<Decimal>,
    pos_trail_atr: Option<Decimal>,
    pos_atr: Decimal,
    pos_peak_fav: Decimal,
    ladder_pending: Vec<(Decimal, Decimal)>,
    oos_bar_returns: Vec<f64>,
    prev_bar_equity: Decimal,
    curve: Vec<EquityCurvePoint>,
}

impl SimBook {
    fn new(initial_capital: Decimal) -> Self {
        Self {
            equity: initial_capital,
            peak_equity: initial_capital,
            full_max_dd_pct: Decimal::ZERO,
            oos_peak_equity: initial_capital,
            oos_max_dd_pct: Decimal::ZERO,
            oos_start_equity: initial_capital,
            total_fees: Decimal::ZERO,
            funding_net: Decimal::ZERO,
            full_trades: 0,
            oos_trades: 0,
            oos_gross_wins: Decimal::ZERO,
            oos_max_win: Decimal::ZERO,
            pos_dir: 0,
            pos_qty: Decimal::ZERO,
            pos_entry_px: Decimal::ZERO,
            pos_stop_px: None,
            pos_tp_px: None,
            pos_trail_atr: None,
            pos_atr: Decimal::ZERO,
            pos_peak_fav: Decimal::ZERO,
            ladder_pending: Vec::new(),
            oos_bar_returns: Vec::new(),
            prev_bar_equity: initial_capital,
            curve: Vec::new(),
        }
    }

    fn apply_fee(&mut self, notional: Decimal, fee_bps: Decimal) -> Decimal {
        let fee = (notional.abs() * fee_bps / BPS_DIVISOR).round_dp(8);
        self.equity -= fee;
        self.total_fees += fee;
        fee
    }

    fn close_position(&mut self, exit_px: Decimal, fee_bps: Decimal, is_oos: bool) {
        if self.pos_dir == 0 || self.pos_qty <= Decimal::ZERO {
            self.ladder_pending.clear();
            return;
        }
        let dir_dec = Decimal::from(self.pos_dir);
        let gross = (exit_px - self.pos_entry_px) * self.pos_qty * dir_dec;
        let fee = (exit_px * self.pos_qty * fee_bps / BPS_DIVISOR).round_dp(8);
        self.equity += gross - fee;
        self.total_fees += fee;
        let net_trade = gross - fee;
        self.full_trades += 1;
        if is_oos {
            self.oos_trades += 1;
            if net_trade > Decimal::ZERO {
                self.oos_gross_wins += net_trade;
                if net_trade > self.oos_max_win {
                    self.oos_max_win = net_trade;
                }
            }
        }
        self.pos_dir = 0;
        self.pos_qty = Decimal::ZERO;
        self.pos_entry_px = Decimal::ZERO;
        self.pos_stop_px = None;
        self.pos_tp_px = None;
        self.pos_trail_atr = None;
        self.pos_atr = Decimal::ZERO;
        self.ladder_pending.clear();
    }

    fn mark_bar_end(&mut self, close_px: Decimal, is_oos: bool) {
        let mtm_unreal = if self.pos_dir != 0 && self.pos_qty > Decimal::ZERO {
            (close_px - self.pos_entry_px) * self.pos_qty * Decimal::from(self.pos_dir)
        } else {
            Decimal::ZERO
        };
        let cur_eq = (self.equity + mtm_unreal).max(Decimal::ZERO);
        if cur_eq > self.peak_equity {
            self.peak_equity = cur_eq;
        }
        if self.peak_equity > Decimal::ZERO {
            let dd = ((self.peak_equity - cur_eq) / self.peak_equity) * dec!(100);
            if dd > self.full_max_dd_pct {
                self.full_max_dd_pct = dd;
            }
        }
        if is_oos {
            if cur_eq > self.oos_peak_equity {
                self.oos_peak_equity = cur_eq;
            }
            if self.oos_peak_equity > Decimal::ZERO {
                let dd = ((self.oos_peak_equity - cur_eq) / self.oos_peak_equity) * dec!(100);
                if dd > self.oos_max_dd_pct {
                    self.oos_max_dd_pct = dd;
                }
            }
            if self.prev_bar_equity > Decimal::ZERO {
                let r = (cur_eq - self.prev_bar_equity) / self.prev_bar_equity;
                self.oos_bar_returns.push(r.to_f64().unwrap_or(0.0));
            }
        }
        self.prev_bar_equity = cur_eq;
    }

    fn current_mtm_equity(&self, close_px: Decimal) -> Decimal {
        let mtm_unreal = if self.pos_dir != 0 && self.pos_qty > Decimal::ZERO {
            (close_px - self.pos_entry_px) * self.pos_qty * Decimal::from(self.pos_dir)
        } else {
            Decimal::ZERO
        };
        (self.equity + mtm_unreal).max(Decimal::ZERO)
    }
}

/// 36 家族 6 关回测筛选实验室与前向模拟试跑统一执行引擎。
pub struct KlineScreeningEngine;

impl KlineScreeningEngine {
    /// 执行批量候选策略回测并输出 6 道门槛漏斗、36 家族对比表及排行榜。
    pub fn run_screening(
        candidates: &[KlineStrategyCandidate],
        candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
        funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
        cfg: &ScreeningRunConfig,
        now_ms: i64,
    ) -> ScreeningLabReport {
        let split_ts = cfg
            .split_timestamp_ms
            .unwrap_or_else(|| infer_is_split_timestamp(candles_by_key, cfg.gates.is_ratio_pct));
        let mut bundles: HashMap<(String, KlineTimeframe), IndicatorBundle> = HashMap::new();
        for (k, bars) in candles_by_key {
            bundles.insert(k.clone(), IndicatorBundle::build(bars));
        }

        let mut results = Vec::with_capacity(candidates.len());
        for cand in candidates {
            let res = match cand.family {
                LabStrategyFamily::CrossSectionalPair => {
                    Self::evaluate_pair_candidate(cand, candles_by_key, funding_by_symbol, cfg, split_ts)
                }
                LabStrategyFamily::MultiAssetRotation => {
                    Self::evaluate_rotation_candidate(cand, candles_by_key, funding_by_symbol, cfg, split_ts)
                }
                _ => {
                    let Some(sym) = cand.symbols.first() else { continue; };
                    let key = (sym.clone(), cand.timeframe);
                    let (Some(bars), Some(bundle)) = (candles_by_key.get(&key), bundles.get(&key)) else {
                        continue;
                    };
                    let htf_4h = candles_by_key
                        .get(&(sym.clone(), KlineTimeframe::H4))
                        .map(Vec::as_slice);
                    let funding = funding_by_symbol.get(sym).map(Vec::as_slice).unwrap_or(&[]);
                    Self::evaluate_single_candidate(cand, (bars, bundle, funding, htf_4h), cfg, split_ts)
                }
            };
            results.push(res);
        }

        results.sort_by(|a, b| {
            b.gates_passed
                .cmp(&a.gates_passed)
                .then_with(|| b.oos_sharpe.cmp(&a.oos_sharpe))
                .then_with(|| b.oos_return_pct.cmp(&a.oos_return_pct))
        });

        // 保留前 64 名及所有过 5 关及以上候选的完整资金曲线，其余尾部清空以控制报告体积。
        for (idx, item) in results.iter_mut().enumerate() {
            if idx >= CURVE_KEEP_TOP_N && item.gates_passed < 5 {
                item.equity_curve.clear();
            }
        }

        let funnel_counts = compute_funnel_counts(&results);
        let family_summaries = compute_family_summaries(&results);
        let lookback_days = estimate_lookback_days(candles_by_key);

        ScreeningLabReport {
            run_id: format!("lab_{}", Uuid::new_v4().simple()),
            venue: cfg.venue,
            lookback_days,
            created_at_ms: now_ms,
            is_split_timestamp_ms: split_ts,
            total_candidates: results.len(),
            funnel_counts,
            family_summaries,
            leaderboard: results,
            config: cfg.clone(),
        }
    }

    /// 评估单币种候选策略在已闭合 K 线切片上最新一根 Bar 的确定性信号与实时指标摘要。
    pub fn evaluate_latest_single_signal(
        candidate: &KlineStrategyCandidate,
        candles: &[OhlcvCandle],
        funding: &[HourlyFundingSample],
        htf_4h_bars: Option<&[OhlcvCandle]>,
        pos_dir: i8,
    ) -> (i64, Decimal, String, Option<BarSignalDecision>) {
        if candles.len() < 30 {
            let last_ts = candles.last().map(|c| c.close_ts_ms).unwrap_or(0);
            let last_px = candles.last().map(|c| c.close).unwrap_or(Decimal::ZERO);
            return (last_ts, last_px, "K线样本不足(等待预热)".to_string(), None);
        }
        let bundle = IndicatorBundle::build(candles);
        let signals = compute_strategy_bar_signals(candidate, candles, &bundle, funding, htf_4h_bars);
        let t = candles.len() - 1;
        let last_bar = &candles[t];
        let mut decision = evaluate_signal_at_bar(&candidate.params, &signals, candles, &bundle, t, pos_dir);
        if decision.atr_val <= Decimal::ZERO && bundle.atr14[t].is_finite() {
            decision.atr_val = super::signals::dec_from_f64(bundle.atr14[t]);
        }
        let summary = decision.indicator_summary.clone();
        (last_bar.close_ts_ms, last_bar.close, summary, Some(decision))
    }

    /// 在实时前向模拟试跑中刷新开仓腿浮动盈亏、权益与 `>= 15%` 回撤自动熔断。
    pub fn refresh_trial_mtm(
        ledger: &mut KlineTrialLedgerState,
        latest_prices: &HashMap<String, Decimal>,
        now_ms: i64,
    ) -> bool {
        let mut dirty = false;
        for pos in &mut ledger.positions {
            let Some(&px) = latest_prices.get(&pos.symbol) else { continue; };
            if px <= Decimal::ZERO { continue; }
            pos.last_price = px;
            pos.unrealized_pnl_usd = ((px - pos.entry_price) * pos.quantity * Decimal::from(pos.direction)).round_dp(6);
            dirty = true;
        }
        ledger.last_synced_at_ms = now_ms;
        ledger.recompute_equity_and_drawdown();
        if ledger.enabled
            && !ledger.circuit_broken
            && ledger.current_drawdown_pct >= ledger.max_drawdown_circuit_breaker_pct
        {
            Self::force_flatten_trial(
                ledger,
                latest_prices,
                now_ms,
                &format!("回撤达 {:.2}% >= {:.2}% 自动强平并熔断", ledger.current_drawdown_pct, ledger.max_drawdown_circuit_breaker_pct),
            );
            ledger.circuit_broken = true;
            ledger.enabled = false;
            ledger.circuit_break_reason = Some(format!(
                "最大回撤触发硬熔断 ({:.2}% >= {:.2}%)",
                ledger.current_drawdown_pct, ledger.max_drawdown_circuit_breaker_pct
            ));
            ledger.circuit_broken_at_ms = Some(now_ms);
            return true;
        }
        dirty
    }

    /// 立即平掉模拟试跑账本的全部虚拟持仓（扣除 `taker_fee_bps` 手续费）。
    pub fn force_flatten_trial(
        ledger: &mut KlineTrialLedgerState,
        latest_prices: &HashMap<String, Decimal>,
        now_ms: i64,
        reason: &str,
    ) -> usize {
        let old_positions = std::mem::take(&mut ledger.positions);
        let closed_count = old_positions.len();
        for pos in old_positions {
            let exit_px = latest_prices.get(&pos.symbol).copied().filter(|p| *p > Decimal::ZERO).unwrap_or(pos.last_price);
            record_closed_trial_trade(ledger, pos, exit_px, now_ms, reason);
        }
        ledger.recompute_equity_and_drawdown();
        closed_count
    }

    /// 前向模拟试跑增量推进：按新闭合 K线执行与回测 100% 同源的信号、止盈止损、资金费率结算与熔断。
    pub fn step_forward_trial_on_closed_bar(
        ledger: &mut KlineTrialLedgerState,
        ctx: &ForwardTrialMarketContext<'_>,
    ) {
        if ledger.circuit_broken {
            ledger.last_synced_at_ms = ctx.now_ms;
            return;
        }
        accrue_trial_funding(ledger, ctx.funding_by_symbol, ctx.now_ms);
        check_trial_intra_bar_exits(ledger, ctx.live_prices, ctx.now_ms);

        match ledger.family {
            LabStrategyFamily::CrossSectionalPair => {
                step_pair_forward_trial(ledger, ctx);
                Self::refresh_trial_mtm(ledger, ctx.live_prices, ctx.now_ms);
                return;
            }
            LabStrategyFamily::MultiAssetRotation => {
                step_rotation_forward_trial(ledger, ctx);
                Self::refresh_trial_mtm(ledger, ctx.live_prices, ctx.now_ms);
                return;
            }
            _ => {}
        }

        let Some(sym) = ledger.symbols.first().cloned() else { return; };
        let Some(bars) = ctx.candles_by_key.get(&(sym.clone(), ledger.timeframe)) else { return; };
        let htf_4h = ctx.candles_by_key.get(&(sym.clone(), KlineTimeframe::H4)).map(Vec::as_slice);
        let funding = ctx.funding_by_symbol.get(&sym).map(Vec::as_slice).unwrap_or(&[]);
        let cur_dir = ledger.positions.first().map(|p| p.direction).unwrap_or(0);
        let (close_ts, close_px, summary, dec_opt) =
            Self::evaluate_latest_single_signal(&ledger.candidate, bars, funding, htf_4h, cur_dir);
        ledger.latest_indicator_summary = summary;
        ledger.last_synced_at_ms = ctx.now_ms;

        if ledger.last_evaluated_bar_close_ms == 0 {
            ledger.last_evaluated_bar_close_ms = close_ts;
            Self::refresh_trial_mtm(ledger, ctx.live_prices, ctx.now_ms);
            return;
        }
        if !ledger.enabled || close_ts <= ledger.last_evaluated_bar_close_ms {
            Self::refresh_trial_mtm(ledger, ctx.live_prices, ctx.now_ms);
            return;
        }
        ledger.last_evaluated_bar_close_ms = close_ts;
        let Some(decision) = dec_opt else { return; };
        let exec_px = ctx.live_prices.get(&sym).copied().filter(|p| *p > Decimal::ZERO).unwrap_or(close_px);

        if decision.force_exit && cur_dir != 0 {
            Self::force_flatten_trial(ledger, ctx.live_prices, ctx.now_ms, "策略信号平仓");
        }
        if decision.entry_dir != 0 && decision.entry_dir != cur_dir {
            if cur_dir != 0 {
                Self::force_flatten_trial(ledger, ctx.live_prices, ctx.now_ms, "策略反手平仓");
            }
            if !ledger.pause_new_orders {
                open_trial_virtual_position(ledger, &sym, exec_px, &decision, (ctx.now_ms, close_ts));
            }
        }
        Self::refresh_trial_mtm(ledger, ctx.live_prices, ctx.now_ms);
    }

    fn evaluate_single_candidate(
        cand: &KlineStrategyCandidate,
        data: (&[OhlcvCandle], &IndicatorBundle, &[HourlyFundingSample], Option<&[OhlcvCandle]>),
        cfg: &ScreeningRunConfig,
        split_ts: i64,
    ) -> CandidateScreeningResult {
        let (bars, bundle, funding, htf_4h) = data;
        let mut book = SimBook::new(cfg.initial_capital_usd);
        let signals = compute_strategy_bar_signals(cand, bars, bundle, funding, htf_4h);
        let mut f_idx = 0usize;
        let mut oos_entered = false;
        let mut oos_start_bench = Decimal::ZERO;
        let first_open = bars.first().map(|c| c.open).unwrap_or(Decimal::ONE).max(dec!(0.00000001));
        let slip_frac = cfg.slippage_bps / BPS_DIVISOR;
        let sample_step = (bars.len() / MAX_EQUITY_CURVE_POINTS).max(1);
        let mut pending_entry: Option<(i8, BarSignalDecision)> = None;
        let mut pending_exit = false;

        for t in 0..bars.len() {
            let bar = &bars[t];
            let is_oos = bar.close_ts_ms >= split_ts;
            if is_oos && !oos_entered {
                oos_entered = true;
                book.oos_start_equity = book.current_mtm_equity(bar.open);
                book.oos_peak_equity = book.oos_start_equity;
                book.prev_bar_equity = book.oos_start_equity;
                oos_start_bench = bar.open.max(dec!(0.00000001));
            }
            if pending_exit {
                let slip_px = adverse_fill_px(bar.open, -book.pos_dir, slip_frac);
                book.close_position(slip_px, cfg.taker_fee_bps, is_oos);
                pending_exit = false;
            }
            if let Some((dir, dec)) = pending_entry.take() {
                if book.pos_dir != 0 && book.pos_dir != dir {
                    let slip_px = adverse_fill_px(bar.open, -book.pos_dir, slip_frac);
                    book.close_position(slip_px, cfg.taker_fee_bps, is_oos);
                }
                if book.pos_dir == 0 {
                    open_sim_position_on_bar_open(&mut book, &cand.params, bar, dir, &dec, cfg);
                }
            }
            resolve_sim_intrabar(&mut book, bar, cfg, is_oos);
            while f_idx < funding.len() && funding[f_idx].timestamp_ms <= bar.close_ts_ms {
                if funding[f_idx].timestamp_ms > bar.open_ts_ms && book.pos_dir != 0 {
                    let notional = book.pos_qty * bar.close;
                    let cf = -(notional * funding[f_idx].hourly_rate * Decimal::from(book.pos_dir));
                    book.equity += cf;
                    book.funding_net += cf;
                }
                f_idx += 1;
            }
            let eval = evaluate_signal_at_bar(&cand.params, &signals, bars, bundle, t, book.pos_dir);
            if eval.force_exit && book.pos_dir != 0 { pending_exit = true; }
            if eval.entry_dir != 0 && eval.entry_dir != book.pos_dir { pending_entry = Some((eval.entry_dir, eval)); }

            book.mark_bar_end(bar.close, is_oos);
            if t % sample_step == 0 || t + 1 == bars.len() {
                let bench_eq = (cfg.initial_capital_usd * bar.close / first_open).round_dp(4);
                book.curve.push(EquityCurvePoint {
                    timestamp_ms: bar.close_ts_ms,
                    equity_usd: book.current_mtm_equity(bar.close).round_dp(4),
                    benchmark_usd: bench_eq,
                });
            }
        }
        let last_close = bars.last().map(|c| c.close).unwrap_or(Decimal::ONE);
        let final_eq = book.current_mtm_equity(last_close);
        let oos_bench_ret = if oos_start_bench > Decimal::ZERO {
            ((last_close - oos_start_bench) / oos_start_bench) * dec!(100)
        } else {
            Decimal::ZERO
        };
        finalize_screening_result(cand, &book, final_eq, oos_bench_ret, cfg)
    }

    fn evaluate_pair_candidate(
        cand: &KlineStrategyCandidate,
        candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
        funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
        cfg: &ScreeningRunConfig,
        split_ts: i64,
    ) -> CandidateScreeningResult {
        let (lookback, rebalance, side_weight) = match cand.params {
            StrategyParamSpec::CrossSectionalPair { lookback_bars, rebalance_bars, side_weight } => (lookback_bars, rebalance_bars.max(1), side_weight),
            _ => (168, 24, dec!(0.5)),
        };
        let series_vec = collect_basket_series(cand, candles_by_key);
        let min_len = series_vec.iter().map(|(_, b)| b.len()).min().unwrap_or(0);
        let mut book = SimBook::new(cfg.initial_capital_usd);
        if series_vec.len() < 2 || min_len <= lookback + 2 {
            return finalize_screening_result(cand, &book, cfg.initial_capital_usd, Decimal::ZERO, cfg);
        }
        let mut active_legs: Option<(usize, usize, Decimal, Decimal, Decimal, Decimal, Decimal, Decimal)> = None;
        let mut pending_rebalance: Option<(usize, usize)> = None;
        let mut oos_start_bench = Decimal::ZERO;
        let mut oos_entered = false;
        let mut f_cursors = vec![0usize; series_vec.len()];
        let sample_step = (min_len / MAX_EQUITY_CURVE_POINTS).max(1);
        let slip_frac = cfg.slippage_bps / BPS_DIVISOR;
        let first_avg = basket_avg_px(&series_vec, 0, true);

        for t in (lookback + 1)..min_len {
            let ts = series_vec[0].1[t].close_ts_ms;
            let is_oos = ts >= split_ts;
            if is_oos && !oos_entered {
                oos_entered = true;
                let init_mtm = pair_holdings_unrealized(&series_vec, active_legs, t, true);
                let start_eq = (book.equity + init_mtm).max(Decimal::ZERO);
                book.oos_start_equity = start_eq;
                book.oos_peak_equity = start_eq;
                book.prev_bar_equity = start_eq;
                oos_start_bench = basket_avg_px(&series_vec, t, true).max(dec!(0.00000001));
            }
            if let Some((new_l, new_s)) = pending_rebalance.take() {
                if let Some((li, si, ql, qs, le, se, ef, af)) = active_legs.take() {
                    let l_exit = adverse_fill_px(series_vec[li].1[t].open, -1, slip_frac);
                    let s_exit = adverse_fill_px(series_vec[si].1[t].open, 1, slip_frac);
                    let gross = (l_exit - le) * ql + (se - s_exit) * qs;
                    let exit_fee = (l_exit * ql + s_exit * qs) * cfg.taker_fee_bps / BPS_DIVISOR;
                    book.equity += gross - exit_fee;
                    book.total_fees += exit_fee;
                    book.full_trades += 1;
                    let rt_net = gross - ef - exit_fee + af;
                    if is_oos {
                        book.oos_trades += 1;
                        if rt_net > Decimal::ZERO {
                            book.oos_gross_wins += rt_net;
                            book.oos_max_win = book.oos_max_win.max(rt_net);
                        }
                    }
                }
                let leg_notional = book.equity * side_weight;
                if leg_notional >= cfg.min_notional_usd && new_l != new_s {
                    let l_entry = adverse_fill_px(series_vec[new_l].1[t].open, 1, slip_frac);
                    let s_entry = adverse_fill_px(series_vec[new_s].1[t].open, -1, slip_frac);
                    let ql = leg_notional / l_entry.max(dec!(0.00000001));
                    let qs = leg_notional / s_entry.max(dec!(0.00000001));
                    let entry_fees = (leg_notional * dec!(2)) * cfg.taker_fee_bps / BPS_DIVISOR;
                    book.equity -= entry_fees;
                    book.total_fees += entry_fees;
                    active_legs = Some((new_l, new_s, ql, qs, l_entry, s_entry, entry_fees, Decimal::ZERO));
                }
            }
            if let Some((li, si, ql, qs, _, _, _, ref mut af)) = active_legs {
                for (i, (sym, bars)) in series_vec.iter().enumerate() {
                    if i != li && i != si { continue; }
                    let (dir, qty) = if i == li { (dec!(1), ql) } else { (dec!(-1), qs) };
                    if let Some(f_list) = funding_by_symbol.get(*sym) {
                        while f_cursors[i] < f_list.len() && f_list[f_cursors[i]].timestamp_ms <= ts {
                            if f_list[f_cursors[i]].timestamp_ms > bars[t].open_ts_ms {
                                let cf = -(qty * bars[t].close * f_list[f_cursors[i]].hourly_rate * dir);
                                book.equity += cf;
                                book.funding_net += cf;
                                *af += cf;
                            }
                            f_cursors[i] += 1;
                        }
                    }
                }
            }
            if t + 1 < min_len && (t - lookback - 1) % rebalance == 0 {
                let scored = rank_basket_momentum(&series_vec, t, lookback);
                pending_rebalance = Some((scored[0].0, scored[scored.len() - 1].0));
            }
            book.equity = book.equity.max(Decimal::ZERO);
            let close_unreal = pair_holdings_unrealized(&series_vec, active_legs, t, false);
            let saved_eq = book.equity;
            book.equity = (saved_eq + close_unreal).max(Decimal::ZERO);
            book.mark_bar_end(Decimal::ZERO, is_oos);
            let mtm_eq = book.equity;
            book.equity = saved_eq;
            if t % sample_step == 0 || t + 1 == min_len {
                let bench_eq = (cfg.initial_capital_usd * basket_avg_px(&series_vec, t, false) / first_avg.max(dec!(0.00000001))).round_dp(4);
                book.curve.push(EquityCurvePoint { timestamp_ms: ts, equity_usd: mtm_eq.round_dp(4), benchmark_usd: bench_eq });
            }
        }
        let final_eq = (book.equity + pair_holdings_unrealized(&series_vec, active_legs, min_len - 1, false)).max(Decimal::ZERO);
        let oos_bench = if oos_start_bench > Decimal::ZERO {
            ((basket_avg_px(&series_vec, min_len - 1, false) - oos_start_bench) / oos_start_bench) * dec!(100)
        } else {
            Decimal::ZERO
        };
        finalize_screening_result(cand, &book, final_eq, oos_bench, cfg)
    }

    fn evaluate_rotation_candidate(
        cand: &KlineStrategyCandidate,
        candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
        funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
        cfg: &ScreeningRunConfig,
        split_ts: i64,
    ) -> CandidateScreeningResult {
        let (lookback, rebalance, floor_pct, alloc_w) = match cand.params {
            StrategyParamSpec::MultiAssetRotation { lookback_bars, rebalance_bars, momentum_floor_pct, alloc_weight } => {
                (lookback_bars, rebalance_bars.max(1), momentum_floor_pct.to_f64().unwrap_or(0.0), alloc_weight)
            }
            _ => (168, 24, 0.0, dec!(0.85)),
        };
        let series_vec = collect_basket_series(cand, candles_by_key);
        let min_len = series_vec.iter().map(|(_, b)| b.len()).min().unwrap_or(0);
        let mut book = SimBook::new(cfg.initial_capital_usd);
        if series_vec.len() < 2 || min_len <= lookback + 2 {
            return finalize_screening_result(cand, &book, cfg.initial_capital_usd, Decimal::ZERO, cfg);
        }
        let mut holding: Option<(usize, Decimal, Decimal, Decimal, Decimal)> = None;
        let mut pending: Option<Option<usize>> = None;
        let mut oos_entered = false;
        let mut oos_start_bench = Decimal::ZERO;
        let mut f_cursors = vec![0usize; series_vec.len()];
        let sample_step = (min_len / MAX_EQUITY_CURVE_POINTS).max(1);
        let slip_frac = cfg.slippage_bps / BPS_DIVISOR;
        let first_avg = basket_avg_px(&series_vec, 0, true);

        for t in (lookback + 1)..min_len {
            let ts = series_vec[0].1[t].close_ts_ms;
            let is_oos = ts >= split_ts;
            if is_oos && !oos_entered {
                oos_entered = true;
                let init_mtm = holding.map_or(Decimal::ZERO, |(i, q, ep, _, _)| (series_vec[i].1[t].open - ep) * q);
                let start_eq = (book.equity + init_mtm).max(Decimal::ZERO);
                book.oos_start_equity = start_eq;
                book.oos_peak_equity = start_eq;
                book.prev_bar_equity = start_eq;
                oos_start_bench = basket_avg_px(&series_vec, t, true).max(dec!(0.00000001));
            }
            if let Some(target_opt) = pending.take() {
                if let Some((hi, q, ep, ef, af)) = holding.take() {
                    if target_opt == Some(hi) {
                        holding = Some((hi, q, ep, ef, af));
                    } else {
                        let ex_px = adverse_fill_px(series_vec[hi].1[t].open, -1, slip_frac);
                        let gross = (ex_px - ep) * q;
                        let ex_fee = ex_px * q * cfg.taker_fee_bps / BPS_DIVISOR;
                        book.equity += gross - ex_fee;
                        book.total_fees += ex_fee;
                        book.full_trades += 1;
                        let rt_net = gross - ef - ex_fee + af;
                        if is_oos {
                            book.oos_trades += 1;
                            if rt_net > Decimal::ZERO {
                                book.oos_gross_wins += rt_net;
                                book.oos_max_win = book.oos_max_win.max(rt_net);
                            }
                        }
                    }
                }
                if holding.is_none() {
                    if let Some(ni) = target_opt {
                        let notional = book.equity * alloc_w;
                        if notional >= cfg.min_notional_usd {
                            let en_px = adverse_fill_px(series_vec[ni].1[t].open, 1, slip_frac);
                            let q = notional / en_px.max(dec!(0.00000001));
                            let en_fee = notional * cfg.taker_fee_bps / BPS_DIVISOR;
                            book.equity -= en_fee;
                            book.total_fees += en_fee;
                            holding = Some((ni, q, en_px, en_fee, Decimal::ZERO));
                        }
                    }
                }
            }
            if let Some((hi, q, _, _, ref mut af)) = holding {
                let (sym, bars) = series_vec[hi];
                if let Some(f_list) = funding_by_symbol.get(sym) {
                    while f_cursors[hi] < f_list.len() && f_list[f_cursors[hi]].timestamp_ms <= ts {
                        if f_list[f_cursors[hi]].timestamp_ms > bars[t].open_ts_ms {
                            let cf = -(q * bars[t].close * f_list[f_cursors[hi]].hourly_rate);
                            book.equity += cf;
                            book.funding_net += cf;
                            *af += cf;
                        }
                        f_cursors[hi] += 1;
                    }
                }
            }
            if t + 1 < min_len && (t - lookback - 1) % rebalance == 0 {
                let scored = rank_basket_momentum(&series_vec, t, lookback);
                pending = Some(if scored[0].1 >= floor_pct { Some(scored[0].0) } else { None });
            }
            book.equity = book.equity.max(Decimal::ZERO);
            let close_unreal = holding.map_or(Decimal::ZERO, |(i, q, ep, _, _)| (series_vec[i].1[t].close - ep) * q);
            let saved_eq = book.equity;
            book.equity = (saved_eq + close_unreal).max(Decimal::ZERO);
            book.mark_bar_end(Decimal::ZERO, is_oos);
            let mtm_eq = book.equity;
            book.equity = saved_eq;
            if t % sample_step == 0 || t + 1 == min_len {
                let bench_eq = (cfg.initial_capital_usd * basket_avg_px(&series_vec, t, false) / first_avg.max(dec!(0.00000001))).round_dp(4);
                book.curve.push(EquityCurvePoint { timestamp_ms: ts, equity_usd: mtm_eq.round_dp(4), benchmark_usd: bench_eq });
            }
        }
        let end_unreal = holding.map_or(Decimal::ZERO, |(i, q, ep, _, _)| (series_vec[i].1[min_len - 1].close - ep) * q);
        let final_eq = (book.equity + end_unreal).max(Decimal::ZERO);
        let oos_bench = if oos_start_bench > Decimal::ZERO {
            ((basket_avg_px(&series_vec, min_len - 1, false) - oos_start_bench) / oos_start_bench) * dec!(100)
        } else {
            Decimal::ZERO
        };
        finalize_screening_result(cand, &book, final_eq, oos_bench, cfg)
    }
}

fn collect_basket_series<'a>(
    cand: &KlineStrategyCandidate,
    candles_by_key: &'a HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
) -> Vec<(&'a str, &'a [OhlcvCandle])> {
    let mut out = Vec::new();
    for sym in &cand.symbols {
        if let Some((k, v)) = candles_by_key.get_key_value(&(sym.clone(), cand.timeframe)) {
            out.push((k.0.as_str(), v.as_slice()));
        }
    }
    out
}

fn basket_avg_px(series_vec: &[(&str, &[OhlcvCandle])], t: usize, use_open: bool) -> Decimal {
    if series_vec.is_empty() { return Decimal::ONE; }
    let sum: Decimal = series_vec.iter().map(|(_, b)| if use_open { b[t].open } else { b[t].close }).sum();
    sum / Decimal::from(series_vec.len() as u64)
}

fn rank_basket_momentum(series_vec: &[(&str, &[OhlcvCandle])], t: usize, lookback: usize) -> Vec<(usize, f64)> {
    let mut scored: Vec<(usize, f64)> = series_vec
        .iter()
        .enumerate()
        .map(|(idx, (_, b))| {
            let p0 = b[t - lookback].close.to_f64().unwrap_or(1.0).max(1e-9);
            let p1 = b[t].close.to_f64().unwrap_or(p0);
            (idx, (p1 - p0) / p0 * 100.0)
        })
        .collect();
    scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    scored
}

fn pair_holdings_unrealized(
    series_vec: &[(&str, &[OhlcvCandle])],
    active_legs: Option<(usize, usize, Decimal, Decimal, Decimal, Decimal, Decimal, Decimal)>,
    t: usize,
    use_open: bool,
) -> Decimal {
    let Some((li, si, ql, qs, le, se, _, _)) = active_legs else { return Decimal::ZERO; };
    let l_px = if use_open { series_vec[li].1[t].open } else { series_vec[li].1[t].close };
    let s_px = if use_open { series_vec[si].1[t].open } else { series_vec[si].1[t].close };
    (l_px - le) * ql + (se - s_px) * qs
}

fn open_sim_position_on_bar_open(
    book: &mut SimBook,
    params: &StrategyParamSpec,
    bar: &OhlcvCandle,
    dir: i8,
    dec: &BarSignalDecision,
    cfg: &ScreeningRunConfig,
) {
    let slip_frac = cfg.slippage_bps / BPS_DIVISOR;
    let entry_px = adverse_fill_px(bar.open, dir, slip_frac);
    let total_notional = (book.equity * dec.leverage_frac).max(Decimal::ZERO);
    if total_notional < cfg.min_notional_usd || entry_px <= Decimal::ZERO { return; }
    let (rungs, step_atr) = match params {
        StrategyParamSpec::Signal1OscillationLadder { ladder_rungs, ladder_step_atr, .. } if *ladder_rungs > 1 => (*ladder_rungs, *ladder_step_atr),
        _ => (1u8, Decimal::ZERO),
    };
    let first_notional = total_notional / Decimal::from(rungs);
    book.apply_fee(first_notional, cfg.taker_fee_bps);
    book.pos_dir = dir;
    book.pos_qty = first_notional / entry_px;
    book.pos_entry_px = entry_px;
    book.pos_stop_px = dec.stop_price;
    book.pos_tp_px = dec.take_profit_price;
    book.pos_trail_atr = dec.trailing_atr_mult;
    book.pos_atr = dec.atr_val;
    book.pos_peak_fav = entry_px;
    book.ladder_pending.clear();
    if rungs > 1 && dec.atr_val > Decimal::ZERO {
        for i in 1..rungs {
            let offset = step_atr * dec.atr_val * Decimal::from(i);
            let rung_px = if dir > 0 { (entry_px - offset).max(dec!(0.00000001)) } else { entry_px + offset };
            book.ladder_pending.push((rung_px, first_notional / rung_px));
        }
    }
}

fn resolve_sim_intrabar(book: &mut SimBook, bar: &OhlcvCandle, cfg: &ScreeningRunConfig, is_oos: bool) {
    if book.pos_dir == 0 { return; }
    if let Some(sl) = book.pos_stop_px {
        let hit_sl = (book.pos_dir > 0 && bar.low <= sl) || (book.pos_dir < 0 && bar.high >= sl);
        if hit_sl {
            let fill = if book.pos_dir > 0 { sl.min(bar.open) } else { sl.max(bar.open) };
            book.close_position(fill, cfg.taker_fee_bps, is_oos);
            return;
        }
    }
    if !book.ladder_pending.is_empty() {
        let mut remaining = Vec::new();
        for (r_px, r_qty) in std::mem::take(&mut book.ladder_pending) {
            let filled = (book.pos_dir > 0 && bar.low <= r_px) || (book.pos_dir < 0 && bar.high >= r_px);
            if filled {
                let total_qty = book.pos_qty + r_qty;
                book.pos_entry_px = (book.pos_entry_px * book.pos_qty + r_px * r_qty) / total_qty;
                book.pos_qty = total_qty;
                book.apply_fee(r_px * r_qty, cfg.maker_fee_bps);
            } else {
                remaining.push((r_px, r_qty));
            }
        }
        book.ladder_pending = remaining;
    }
    if let Some(trail_mult) = book.pos_trail_atr {
        let unit_atr = if book.pos_atr > Decimal::ZERO { book.pos_atr } else { book.pos_entry_px * dec!(0.01) };
        let dist = unit_atr * trail_mult;
        if book.pos_dir > 0 && bar.high > book.pos_peak_fav {
            book.pos_peak_fav = bar.high;
            let next_sl = (book.pos_peak_fav - dist).max(dec!(0.00000001));
            book.pos_stop_px = Some(book.pos_stop_px.map_or(next_sl, |old| old.max(next_sl)));
        } else if book.pos_dir < 0 && bar.low < book.pos_peak_fav {
            book.pos_peak_fav = bar.low;
            let next_sl = book.pos_peak_fav + dist;
            book.pos_stop_px = Some(book.pos_stop_px.map_or(next_sl, |old| old.min(next_sl)));
        }
    }
    if let Some(tp) = book.pos_tp_px {
        let hit_tp = (book.pos_dir > 0 && bar.high >= tp) || (book.pos_dir < 0 && bar.low <= tp);
        if hit_tp {
            book.close_position(tp, cfg.taker_fee_bps, is_oos);
        }
    }
}

fn finalize_screening_result(
    cand: &KlineStrategyCandidate,
    book: &SimBook,
    final_eq: Decimal,
    oos_bench_ret: Decimal,
    cfg: &ScreeningRunConfig,
) -> CandidateScreeningResult {
    let is_ret = if cfg.initial_capital_usd > Decimal::ZERO {
        ((book.oos_start_equity - cfg.initial_capital_usd) / cfg.initial_capital_usd) * dec!(100)
    } else { Decimal::ZERO };
    let oos_ret = if book.oos_start_equity > Decimal::ZERO {
        ((final_eq - book.oos_start_equity) / book.oos_start_equity) * dec!(100)
    } else { Decimal::ZERO };
    let oos_sharpe = compute_annualized_sharpe(&book.oos_bar_returns, cand.timeframe.bars_per_year());
    let win_share = if book.oos_gross_wins > Decimal::ZERO {
        Some(((book.oos_max_win / book.oos_gross_wins) * dec!(100)).round_dp(2))
    } else { None };
    let g = &cfg.gates;
    let g1 = oos_ret > Decimal::ZERO;
    let g2 = book.oos_max_dd_pct <= g.max_oos_drawdown_pct && book.full_max_dd_pct <= g.max_full_drawdown_pct;
    let g3 = book.full_trades >= g.min_full_trades && book.oos_trades >= g.min_oos_trades;
    let g4 = oos_ret > oos_bench_ret && oos_sharpe > g.min_oos_sharpe;
    let g5 = is_ret >= Decimal::ZERO;
    let g6 = win_share.is_some_and(|pct| pct <= g.max_oos_single_win_share_pct);
    let gate_results = [g1, g2, g3, g4, g5, g6];
    let gates_passed = gate_results.iter().filter(|&&b| b).count() as u8;
    CandidateScreeningResult {
        strategy_id: cand.strategy_id.clone(),
        title_zh: cand.title_zh.clone(),
        family: cand.family,
        symbols: cand.symbols.clone(),
        timeframe: cand.timeframe,
        param_summary_zh: cand.param_summary_zh(),
        is_return_pct: is_ret.round_dp(2),
        oos_return_pct: oos_ret.round_dp(2),
        oos_benchmark_return_pct: oos_bench_ret.round_dp(2),
        oos_sharpe: oos_sharpe.round_dp(2),
        oos_max_drawdown_pct: book.oos_max_dd_pct.round_dp(2),
        full_max_drawdown_pct: book.full_max_dd_pct.round_dp(2),
        full_trades: book.full_trades,
        oos_trades: book.oos_trades,
        oos_max_single_win_share_pct: win_share,
        gate_results,
        gates_passed,
        passed_first_four: g1 && g2 && g3 && g4,
        passed_all_six: gates_passed == 6,
        total_fees_usd: book.total_fees.round_dp(4),
        funding_net_usd: book.funding_net.round_dp(4),
        equity_curve: book.curve.clone(),
        candidate: cand.clone(),
    }
}

fn compute_funnel_counts(results: &[CandidateScreeningResult]) -> [usize; 7] {
    let mut counts = [0usize; 7];
    counts[0] = results.len();
    for r in results {
        for g in 0..6 {
            if r.gate_results[..=g].iter().all(|&ok| ok) {
                counts[g + 1] += 1;
            }
        }
    }
    counts
}

fn compute_family_summaries(results: &[CandidateScreeningResult]) -> Vec<FamilyScreeningSummary> {
    let mut out = Vec::with_capacity(LabStrategyFamily::ALL.len());
    for fam in LabStrategyFamily::ALL {
        let rows: Vec<&CandidateScreeningResult> = results.iter().filter(|r| r.family == fam).collect();
        let mut is_vals: Vec<Decimal> = rows.iter().map(|r| r.is_return_pct).collect();
        let mut oos_vals: Vec<Decimal> = rows.iter().map(|r| r.oos_return_pct).collect();
        is_vals.sort();
        oos_vals.sort();
        let median = |vals: &[Decimal]| if vals.is_empty() { Decimal::ZERO } else { vals[vals.len() / 2] };
        out.push(FamilyScreeningSummary {
            family: fam,
            label_zh: fam.label_zh().to_string(),
            round: fam.round(),
            tested_count: rows.len(),
            passed_first_four: rows.iter().filter(|r| r.passed_first_four).count(),
            passed_all_six: rows.iter().filter(|r| r.passed_all_six).count(),
            median_is_return_pct: median(&is_vals),
            median_oos_return_pct: median(&oos_vals),
        });
    }
    out.sort_by(|a, b| {
        b.passed_all_six
            .cmp(&a.passed_all_six)
            .then_with(|| b.passed_first_four.cmp(&a.passed_first_four))
            .then_with(|| b.median_oos_return_pct.cmp(&a.median_oos_return_pct))
            .then_with(|| b.median_is_return_pct.cmp(&a.median_is_return_pct))
            .then_with(|| a.round.cmp(&b.round))
    });
    out
}

fn compute_annualized_sharpe(bar_returns: &[f64], bars_per_year: f64) -> Decimal {
    if bar_returns.len() < 4 { return Decimal::ZERO; }
    let mean = bar_returns.iter().sum::<f64>() / bar_returns.len() as f64;
    let var = bar_returns.iter().map(|r| (r - mean) * (r - mean)).sum::<f64>() / bar_returns.len() as f64;
    let std = var.sqrt();
    if !std.is_finite() || std <= 1e-12 { return Decimal::ZERO; }
    super::signals::dec_from_f64((mean / std) * bars_per_year.sqrt())
}

fn infer_is_split_timestamp(candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>, is_ratio_pct: usize) -> i64 {
    let Some(bars) = candles_by_key.values().max_by_key(|v| v.len()) else { return 0; };
    if bars.is_empty() { return 0; }
    bars[(bars.len() * is_ratio_pct.clamp(10, 90) / 100).min(bars.len() - 1)].close_ts_ms
}

fn estimate_lookback_days(candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>) -> u32 {
    let Some(bars) = candles_by_key.values().max_by_key(|v| v.len()) else { return 0; };
    let (Some(first), Some(last)) = (bars.first(), bars.last()) else { return 0; };
    (last.close_ts_ms.saturating_sub(first.open_ts_ms).max(0) / 86_400_000) as u32
}

fn accrue_trial_funding(ledger: &mut KlineTrialLedgerState, funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>, now_ms: i64) {
    if ledger.positions.is_empty() {
        ledger.last_funding_accrued_ms = now_ms;
        return;
    }
    let since_ms = ledger.last_funding_accrued_ms;
    for pos in &ledger.positions {
        let Some(samples) = funding_by_symbol.get(&pos.symbol) else { continue; };
        for s in samples {
            if s.timestamp_ms > since_ms && s.timestamp_ms <= now_ms {
                let cf = -(pos.quantity * pos.last_price * s.hourly_rate * Decimal::from(pos.direction));
                ledger.funding_net_usd += cf.round_dp(6);
            }
        }
    }
    ledger.last_funding_accrued_ms = now_ms;
}

fn check_trial_intra_bar_exits(ledger: &mut KlineTrialLedgerState, live_prices: &HashMap<String, Decimal>, now_ms: i64) {
    let mut keep = Vec::with_capacity(ledger.positions.len());
    for mut pos in std::mem::take(&mut ledger.positions) {
        let px = live_prices.get(&pos.symbol).copied().filter(|p| *p > Decimal::ZERO).unwrap_or(pos.last_price);
        pos.last_price = px;
        if let Some(trail_mult) = pos.trailing_atr_mult {
            let unit_atr = if pos.entry_atr > Decimal::ZERO { pos.entry_atr } else { pos.entry_price * dec!(0.01) };
            let dist = unit_atr * trail_mult;
            if pos.direction > 0 && px > pos.peak_fav_price {
                pos.peak_fav_price = px;
                let next = (px - dist).max(dec!(0.00000001)).round_dp(6);
                pos.stop_price = Some(pos.stop_price.map_or(next, |o| o.max(next)));
            } else if pos.direction < 0 && px < pos.peak_fav_price {
                pos.peak_fav_price = px;
                let next = (px + dist).round_dp(6);
                pos.stop_price = Some(pos.stop_price.map_or(next, |o| o.min(next)));
            }
        }
        if pos.stop_price.is_some_and(|sl| (pos.direction > 0 && px <= sl) || (pos.direction < 0 && px >= sl)) {
            record_closed_trial_trade(ledger, pos, px, now_ms, "硬止损触发");
            continue;
        }
        if pos.take_profit_price.is_some_and(|tp| (pos.direction > 0 && px >= tp) || (pos.direction < 0 && px <= tp)) {
            record_closed_trial_trade(ledger, pos, px, now_ms, "限价止盈触发");
            continue;
        }
        keep.push(pos);
    }
    ledger.positions = keep;
}

fn open_trial_virtual_position(ledger: &mut KlineTrialLedgerState, symbol: &str, exec_px: Decimal, decision: &BarSignalDecision, timestamps: (i64, i64)) {
    let (now_ms, bar_close_ms) = timestamps;
    let notional = (ledger.equity_usd * decision.leverage_frac).max(Decimal::ZERO);
    if notional < dec!(10) || exec_px <= Decimal::ZERO { return; }
    let qty = (notional / exec_px).round_dp(8);
    ledger.fees_paid_usd += (notional * ledger.taker_fee_bps / BPS_DIVISOR).round_dp(6);
    ledger.positions.push(TrialVirtualPosition {
        symbol: symbol.to_string(),
        direction: decision.entry_dir,
        quantity: qty,
        entry_price: exec_px,
        last_price: exec_px,
        notional_usd: notional.round_dp(4),
        stop_price: decision.stop_price.map(|p| p.round_dp(6)),
        take_profit_price: decision.take_profit_price.map(|p| p.round_dp(6)),
        trailing_atr_mult: decision.trailing_atr_mult,
        entry_atr: decision.atr_val.round_dp(8),
        peak_fav_price: exec_px,
        opened_at_ms: now_ms,
        opened_bar_close_ms: bar_close_ms,
        ladder_filled_rungs: 1,
        unrealized_pnl_usd: Decimal::ZERO,
    });
}

fn step_pair_forward_trial(ledger: &mut KlineTrialLedgerState, ctx: &ForwardTrialMarketContext<'_>) {
    let (lookback, rebalance, side_weight) = match ledger.candidate.params {
        StrategyParamSpec::CrossSectionalPair { lookback_bars, rebalance_bars, side_weight } => (lookback_bars, rebalance_bars.max(1) as i64, side_weight),
        _ => (168, 24, dec!(0.5)),
    };
    let Some((scored, latest_ts)) = score_live_basket(ledger, ctx, lookback) else { return; };
    ledger.latest_indicator_summary = format!("强 {} ({:+.2}%) / 弱 {} ({:+.2}%)", scored[0].0.replace("/USDT", ""), scored[0].1, scored[scored.len() - 1].0.replace("/USDT", ""), scored[scored.len() - 1].1);
    if ledger.last_evaluated_bar_close_ms == 0 {
        ledger.last_evaluated_bar_close_ms = latest_ts;
        return;
    }
    if !ledger.enabled || latest_ts.saturating_sub(ledger.last_evaluated_bar_close_ms) < rebalance * ledger.timeframe.duration_ms() {
        return;
    }
    ledger.last_evaluated_bar_close_ms = latest_ts;
    KlineScreeningEngine::force_flatten_trial(ledger, ctx.live_prices, ctx.now_ms, "定期强弱调仓");
    if ledger.pause_new_orders || ledger.equity_usd * side_weight < dec!(10) { return; }
    for (idx, dir) in [(0usize, 1i8), (scored.len() - 1, -1i8)] {
        let sym = &scored[idx].0;
        let px = ctx.live_prices.get(sym).copied().filter(|p| *p > Decimal::ZERO).unwrap_or(scored[idx].3);
        let mut dec = BarSignalDecision::flat(String::new());
        dec.entry_dir = dir;
        dec.leverage_frac = side_weight;
        open_trial_virtual_position(ledger, sym, px, &dec, (ctx.now_ms, latest_ts));
    }
}

fn step_rotation_forward_trial(ledger: &mut KlineTrialLedgerState, ctx: &ForwardTrialMarketContext<'_>) {
    let (lookback, rebalance, floor_pct, alloc_w) = match ledger.candidate.params {
        StrategyParamSpec::MultiAssetRotation { lookback_bars, rebalance_bars, momentum_floor_pct, alloc_weight } => {
            (lookback_bars, rebalance_bars.max(1) as i64, momentum_floor_pct.to_f64().unwrap_or(0.0), alloc_weight)
        }
        _ => (168, 24, 0.0, dec!(0.85)),
    };
    let Some((scored, latest_ts)) = score_live_basket(ledger, ctx, lookback) else { return; };
    ledger.latest_indicator_summary = format!("轮动领涨 {} ({:+.2}%)", scored[0].0.replace("/USDT", ""), scored[0].1);
    if ledger.last_evaluated_bar_close_ms == 0 {
        ledger.last_evaluated_bar_close_ms = latest_ts;
        return;
    }
    if !ledger.enabled || latest_ts.saturating_sub(ledger.last_evaluated_bar_close_ms) < rebalance * ledger.timeframe.duration_ms() {
        return;
    }
    ledger.last_evaluated_bar_close_ms = latest_ts;
    let target_sym = if scored[0].1 >= floor_pct { Some(scored[0].0.clone()) } else { None };
    if ledger.positions.first().map(|p| &p.symbol) == target_sym.as_ref() {
        return;
    }
    KlineScreeningEngine::force_flatten_trial(ledger, ctx.live_prices, ctx.now_ms, "多币种动态轮动调仓");
    if ledger.pause_new_orders {
        return;
    }
    if let Some(sym) = target_sym {
        let px = ctx.live_prices.get(&sym).copied().filter(|p| *p > Decimal::ZERO).unwrap_or(scored[0].3);
        let mut dec = BarSignalDecision::flat(String::new());
        dec.entry_dir = 1;
        dec.leverage_frac = alloc_w;
        open_trial_virtual_position(ledger, &sym, px, &dec, (ctx.now_ms, latest_ts));
    }
}

fn score_live_basket(
    ledger: &mut KlineTrialLedgerState,
    ctx: &ForwardTrialMarketContext<'_>,
    lookback: usize,
) -> Option<(Vec<(String, f64, i64, Decimal)>, i64)> {
    let mut scored = Vec::new();
    for sym in &ledger.symbols {
        let bars = ctx.candles_by_key.get(&(sym.clone(), ledger.timeframe))?;
        if bars.len() <= lookback + 1 {
            ledger.latest_indicator_summary = format!("{sym} 回看 {lookback}h 数据预热中");
            return None;
        }
        let last = &bars[bars.len() - 1];
        let prev = &bars[bars.len() - 1 - lookback];
        let p0 = prev.close.to_f64().unwrap_or(1.0).max(1e-9);
        let p1 = last.close.to_f64().unwrap_or(p0);
        scored.push((sym.clone(), (p1 - p0) / p0 * 100.0, last.close_ts_ms, last.close));
    }
    scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    let latest_ts = scored.iter().map(|r| r.2).min().unwrap_or(0);
    Some((scored, latest_ts))
}

fn record_closed_trial_trade(ledger: &mut KlineTrialLedgerState, pos: TrialVirtualPosition, exit_px: Decimal, now_ms: i64, reason: &str) {
    let gross = ((exit_px - pos.entry_price) * pos.quantity * Decimal::from(pos.direction)).round_dp(6);
    let exit_fee = (exit_px * pos.quantity * ledger.taker_fee_bps / BPS_DIVISOR).round_dp(6);
    let net = gross - exit_fee;
    ledger.realized_pnl_usd += gross;
    ledger.fees_paid_usd += exit_fee;
    ledger.trades_count += 1;
    if net > Decimal::ZERO { ledger.winning_trades_count += 1; }
    ledger.recent_trades.insert(
        0,
        TrialTradeRecord {
            trade_id: Uuid::new_v4().simple().to_string(),
            symbol: pos.symbol,
            direction: pos.direction,
            entry_price: pos.entry_price,
            exit_price: exit_px,
            quantity: pos.quantity,
            notional_usd: pos.notional_usd,
            gross_pnl_usd: gross,
            fee_usd: exit_fee,
            net_pnl_usd: net,
            opened_at_ms: pos.opened_at_ms,
            closed_at_ms: now_ms,
            exit_reason: reason.to_string(),
            exchange_order_id: None,
        },
    );
    ledger.recent_trades.truncate(MAX_RECENT_TRADES);
}

fn adverse_fill_px(base_px: Decimal, dir: i8, slip_frac: Decimal) -> Decimal {
    if dir >= 0 { base_px * (Decimal::ONE + slip_frac) } else { (base_px * (Decimal::ONE - slip_frac)).max(dec!(0.00000001)) }
}
