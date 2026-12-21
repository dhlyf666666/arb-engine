//! 13 家族 6 关回测筛选实验室与前向模拟试跑共享确定性内核（`KlineScreeningEngine`）。
//! 回测与前向模拟试跑共用同一套指标计算、信号状态机、资金费率计提与止盈止损规则（Sim-Live 零分叉）。

use std::collections::HashMap;

use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use super::indicators::{
    adx, atr, bollinger_bands, confirmed_pivot_at, donchian_prev, ema, is_below_rolling_quantile,
    keltner_channel, macd_histogram, roc_pct, rolling_return_vol, rsi, sma, stoch_rsi,
    supertrend, CandleSeries,
};
use super::models::{
    CandidateScreeningResult, EquityCurvePoint, FamilyScreeningSummary, FundingMomentumMode,
    HourlyFundingSample, KlineStrategyCandidate, KlineTimeframe, KlineTrialLedgerState,
    LabStrategyFamily, OhlcvCandle, ScreeningLabReport, ScreeningRunConfig, Signal1TpMode,
    StrategyParamSpec, TrialTradeRecord, TrialVirtualPosition,
};

const BPS_DIVISOR: Decimal = dec!(10_000);
const MAX_EQUITY_CURVE_POINTS: usize = 96;
const MAX_RECENT_TRADES: usize = 80;

/// 单根已收盘 K 线在某组策略参数下产生的确定性意图。
#[derive(Debug, Clone)]
pub struct BarSignalDecision {
    /// `+1` 开多 / 反手多，`-1` 开空 / 反手空，`0` 无新入场。
    pub(crate) entry_dir: i8,
    /// `true` 表示当前仓位应按信号主动平仓。
    pub(crate) force_exit: bool,
    /// 建议杠杆仓位比例（`0.1..=1.0`，用于反波动率控仓）。
    pub(crate) leverage_frac: Decimal,
    /// 硬止损参考价（基于收盘时刻 `ATR`）。
    pub(crate) stop_price: Option<Decimal>,
    /// 限价止盈参考价。
    pub(crate) take_profit_price: Option<Decimal>,
    /// 移动止损 ATR 倍数（非空时随有利极值单向棘轮推进）。
    pub(crate) trailing_atr_mult: Option<Decimal>,
    /// 信号触发时的 `ATR` 绝对值（用于多档铺单间距）。
    pub(crate) atr_val: Decimal,
    /// 面向监控台展示的中文实时指标摘要。
    pub(crate) indicator_summary: String,
}

impl BarSignalDecision {
    fn flat(summary: String) -> Self {
        Self {
            entry_dir: 0,
            force_exit: false,
            leverage_frac: Decimal::ONE,
            stop_price: None,
            take_profit_price: None,
            trailing_atr_mult: None,
            atr_val: Decimal::ZERO,
            indicator_summary: summary,
        }
    }
}

/// 预计算的单个单币种多指标缓存（避免同一候选网格反复重算 `ATR`/`RSI`/`BB`/`ADX`）。
struct IndicatorBundle {
    series: CandleSeries,
    atr14: Vec<f64>,
    rsi14: Vec<f64>,
    stoch_k: Vec<f64>,
    stoch_d: Vec<f64>,
    adx14: Vec<f64>,
    bb20_2: super::indicators::BollingerBands,
    macd_hist: Vec<f64>,
    vol_sma20: Vec<f64>,
}

impl IndicatorBundle {
    fn build(candles: &[OhlcvCandle]) -> Self {
        let series = CandleSeries::from_candles(candles);
        let atr14 = atr(&series, 14);
        let rsi14 = rsi(&series.close, 14);
        let (stoch_k, stoch_d) = stoch_rsi(&series.close, 14, 14, 3, 3);
        let adx14 = adx(&series, 14);
        let bb20_2 = bollinger_bands(&series.close, 20, 2.0);
        let macd_hist = macd_histogram(&series.close, 12, 26, 9);
        let vol_sma20 = sma(&series.volume, 20);
        Self {
            series,
            atr14,
            rsi14,
            stoch_k,
            stoch_d,
            adx14,
            bb20_2,
            macd_hist,
            vol_sma20,
        }
    }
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
    pos_peak_fav: Decimal,
    ladder_pending: Vec<(Decimal, Decimal)>,
    ladder_entry_filled_count: u8,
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
            pos_peak_fav: Decimal::ZERO,
            ladder_pending: Vec::new(),
            ladder_entry_filled_count: 0,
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
        self.ladder_pending.clear();
        self.ladder_entry_filled_count = 0;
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

/// 13 家族 6 关回测筛选实验室与前向模拟试跑统一执行引擎。
pub struct KlineScreeningEngine;

impl KlineScreeningEngine {
    /// 执行批量候选策略回测并输出 6 道门槛漏斗、13 家族对比表及排行榜。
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
            let res = if cand.family == LabStrategyFamily::CrossSectionalPair {
                Self::evaluate_pair_candidate(cand, candles_by_key, funding_by_symbol, cfg, split_ts)
            } else {
                let sym = match cand.symbols.first() {
                    Some(s) => s,
                    None => continue,
                };
                let key = (sym.clone(), cand.timeframe);
                let (Some(bars), Some(bundle)) = (candles_by_key.get(&key), bundles.get(&key)) else {
                    continue;
                };
                let funding = funding_by_symbol.get(sym).map(Vec::as_slice).unwrap_or(&[]);
                Self::evaluate_single_candidate(cand, (bars, bundle, funding), cfg, split_ts)
            };
            results.push(res);
        }

        results.sort_by(|a, b| {
            b.gates_passed
                .cmp(&a.gates_passed)
                .then_with(|| b.oos_sharpe.cmp(&a.oos_sharpe))
                .then_with(|| b.oos_return_pct.cmp(&a.oos_return_pct))
        });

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
        pos_dir: i8,
    ) -> (i64, Decimal, String, Option<BarSignalDecision>) {
        if candles.len() < 30 {
            let last_ts = candles.last().map(|c| c.close_ts_ms).unwrap_or(0);
            let last_px = candles.last().map(|c| c.close).unwrap_or(Decimal::ZERO);
            return (last_ts, last_px, "K线样本不足(等待预热)".to_string(), None);
        }
        let bundle = IndicatorBundle::build(candles);
        let signals = compute_strategy_bar_signals(candidate, candles, &bundle, funding);
        let t = candles.len() - 1;
        let last_bar = &candles[t];
        let mut decision = evaluate_signal_at_bar(&candidate.params, &signals, candles, &bundle, t, pos_dir);
        let last_atr = if bundle.atr14[t].is_finite() {
            dec_from_f64(bundle.atr14[t])
        } else {
            Decimal::ZERO
        };
        if decision.atr_val <= Decimal::ZERO {
            decision.atr_val = last_atr;
        }
        let summary = decision.indicator_summary.clone();
        (last_bar.close_ts_ms, last_bar.close, summary, Some(decision))
    }

    /// 在实时前向模拟试跑中刷新开仓腿浮动盈亏、权益与 `>= 15%` 回撤自动熔断（每次行情刷新调用）。
    pub fn refresh_trial_mtm(
        ledger: &mut KlineTrialLedgerState,
        latest_prices: &HashMap<String, Decimal>,
        now_ms: i64,
    ) -> bool {
        let mut dirty = false;
        for pos in &mut ledger.positions {
            let Some(&px) = latest_prices.get(&pos.symbol) else {
                continue;
            };
            if px <= Decimal::ZERO {
                continue;
            }
            pos.last_price = px;
            pos.unrealized_pnl_usd = ((px - pos.entry_price)
                * pos.quantity
                * Decimal::from(pos.direction))
            .round_dp(6);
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
                &format!(
                    "回撤达 {:.2}% >= {:.2}% 自动强平并熔断",
                    ledger.current_drawdown_pct, ledger.max_drawdown_circuit_breaker_pct
                ),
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
            let exit_px = latest_prices
                .get(&pos.symbol)
                .copied()
                .filter(|p| *p > Decimal::ZERO)
                .unwrap_or(pos.last_price);
            record_closed_trial_trade(ledger, pos, exit_px, now_ms, reason);
        }
        ledger.recompute_equity_and_drawdown();
        closed_count
    }

    /// 前向模拟试跑增量推进：按新闭合 K线执行与回测 100% 同源的信号、止盈止损、资金费率结算与熔断。
    pub fn step_forward_trial_on_closed_bar(
        ledger: &mut KlineTrialLedgerState,
        candles_by_symbol: &HashMap<String, Vec<OhlcvCandle>>,
        funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
        live_prices: &HashMap<String, Decimal>,
        now_ms: i64,
    ) {
        if ledger.circuit_broken {
            ledger.last_synced_at_ms = now_ms;
            return;
        }
        // 1. 计提真实逐小时资金费率
        accrue_trial_funding(ledger, funding_by_symbol, now_ms);

        // 2. 按实时价格检查盘中止损 / 止盈 / 移动止损
        check_trial_intra_bar_exits(ledger, live_prices, now_ms);

        // 3. 跨币种强弱配对家族走专用组合调仓逻辑
        if ledger.family == LabStrategyFamily::CrossSectionalPair {
            step_pair_forward_trial(ledger, candles_by_symbol, live_prices, now_ms);
            Self::refresh_trial_mtm(ledger, live_prices, now_ms);
            return;
        }

        // 4. 单币种策略：提取最新已闭合 K 线与确定性指标摘要
        let Some(sym) = ledger.symbols.first().cloned() else {
            return;
        };
        let Some(bars) = candles_by_symbol.get(&sym) else {
            return;
        };
        let funding = funding_by_symbol.get(&sym).map(Vec::as_slice).unwrap_or(&[]);
        let cur_dir = ledger.positions.first().map(|p| p.direction).unwrap_or(0);
        let (close_ts, close_px, summary, dec_opt) =
            Self::evaluate_latest_single_signal(&ledger.candidate, bars, funding, cur_dir);
        ledger.latest_indicator_summary = summary;
        ledger.last_synced_at_ms = now_ms;

        // 首次部署或停用态仅预热并锚定最新已闭合 K 线，绝不追溯伪造历史成交
        if ledger.last_evaluated_bar_close_ms == 0 {
            ledger.last_evaluated_bar_close_ms = close_ts;
            Self::refresh_trial_mtm(ledger, live_prices, now_ms);
            return;
        }
        if !ledger.enabled || close_ts <= ledger.last_evaluated_bar_close_ms {
            Self::refresh_trial_mtm(ledger, live_prices, now_ms);
            return;
        }
        ledger.last_evaluated_bar_close_ms = close_ts;
        let Some(decision) = dec_opt else {
            return;
        };
        let exec_px = live_prices
            .get(&sym)
            .copied()
            .filter(|p| *p > Decimal::ZERO)
            .unwrap_or(close_px);

        if decision.force_exit && cur_dir != 0 {
            Self::force_flatten_trial(ledger, live_prices, now_ms, "策略信号平仓");
        }
        if decision.entry_dir != 0 && decision.entry_dir != cur_dir {
            if cur_dir != 0 {
                Self::force_flatten_trial(ledger, live_prices, now_ms, "策略反手平仓");
            }
            open_trial_virtual_position(ledger, &sym, exec_px, &decision, (now_ms, close_ts));
        }
        Self::refresh_trial_mtm(ledger, live_prices, now_ms);
    }

    fn evaluate_single_candidate(
        cand: &KlineStrategyCandidate,
        data: (&[OhlcvCandle], &IndicatorBundle, &[HourlyFundingSample]),
        cfg: &ScreeningRunConfig,
        split_ts: i64,
    ) -> CandidateScreeningResult {
        let (bars, bundle, funding) = data;
        let mut book = SimBook::new(cfg.initial_capital_usd);
        let signals = compute_strategy_bar_signals(cand, bars, bundle, funding);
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

            // 1. 第 t 根开盘撮合上一根收盘发出的平仓/开仓意图（零前视）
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

            // 2. 盘中悲观撮合：先查硬止损（取止损价与开盘价更不利者），再查多档限价铺单成交，最后查止盈
            resolve_sim_intrabar(&mut book, bar, cfg, is_oos);

            // 3. 逐小时资金费率结算
            while f_idx < funding.len() && funding[f_idx].timestamp_ms <= bar.close_ts_ms {
                if funding[f_idx].timestamp_ms > bar.open_ts_ms && book.pos_dir != 0 {
                    let notional = book.pos_qty * bar.close;
                    let cashflow = -(notional * funding[f_idx].hourly_rate * Decimal::from(book.pos_dir));
                    book.equity += cashflow;
                    book.funding_net += cashflow;
                }
                f_idx += 1;
            }

            // 4. 在第 t 根收盘计算信号，留给第 t+1 根开盘成交
            let eval = evaluate_signal_at_bar(&cand.params, &signals, bars, bundle, t, book.pos_dir);
            if eval.force_exit && book.pos_dir != 0 {
                pending_exit = true;
            }
            if eval.entry_dir != 0 && eval.entry_dir != book.pos_dir {
                pending_entry = Some((eval.entry_dir, eval));
            }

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
            StrategyParamSpec::CrossSectionalPair {
                lookback_bars,
                rebalance_bars,
                side_weight,
            } => (lookback_bars, rebalance_bars.max(1), side_weight),
            _ => (168, 24, dec!(0.5)),
        };
        let mut series_vec: Vec<(&str, &[OhlcvCandle])> = Vec::new();
        for sym in &cand.symbols {
            if let Some(bars) = candles_by_key.get(&(sym.clone(), cand.timeframe)) {
                series_vec.push((sym.as_str(), bars.as_slice()));
            }
        }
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
        let first_avg: Decimal = series_vec.iter().map(|(_, b)| b[0].open).sum::<Decimal>()
            / Decimal::from(series_vec.len() as u64);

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
                let cur_avg: Decimal = series_vec.iter().map(|(_, b)| b[t].open).sum::<Decimal>()
                    / Decimal::from(series_vec.len() as u64);
                oos_start_bench = cur_avg.max(dec!(0.00000001));
            }

            // 1. 第 t 根开盘撮合上一根收盘发出的调仓意图（严格零前视 + 计入真实滑点与全量往返盈亏）
            if let Some((new_long_i, new_short_i)) = pending_rebalance.take() {
                if let Some((long_i, short_i, qty_l, qty_s, l_entry, s_entry, entry_fees, accrued_fund)) =
                    active_legs.take()
                {
                    let l_exit = adverse_fill_px(series_vec[long_i].1[t].open, -1, slip_frac);
                    let s_exit = adverse_fill_px(series_vec[short_i].1[t].open, 1, slip_frac);
                    let gross = (l_exit - l_entry) * qty_l + (s_entry - s_exit) * qty_s;
                    let exit_fee = (l_exit * qty_l + s_exit * qty_s) * cfg.taker_fee_bps / BPS_DIVISOR;
                    book.equity += gross - exit_fee;
                    book.total_fees += exit_fee;
                    book.full_trades += 1;
                    let rt_net = gross - entry_fees - exit_fee + accrued_fund;
                    if is_oos {
                        book.oos_trades += 1;
                        if rt_net > Decimal::ZERO {
                            book.oos_gross_wins += rt_net;
                            if rt_net > book.oos_max_win {
                                book.oos_max_win = rt_net;
                            }
                        }
                    }
                }
                let leg_notional = book.equity * side_weight;
                if leg_notional >= cfg.min_notional_usd && new_long_i != new_short_i {
                    let l_entry = adverse_fill_px(series_vec[new_long_i].1[t].open, 1, slip_frac);
                    let s_entry = adverse_fill_px(series_vec[new_short_i].1[t].open, -1, slip_frac);
                    let qty_l = leg_notional / l_entry.max(dec!(0.00000001));
                    let qty_s = leg_notional / s_entry.max(dec!(0.00000001));
                    let entry_fees = (leg_notional * dec!(2)) * cfg.taker_fee_bps / BPS_DIVISOR;
                    book.equity -= entry_fees;
                    book.total_fees += entry_fees;
                    active_legs = Some((
                        new_long_i,
                        new_short_i,
                        qty_l,
                        qty_s,
                        l_entry,
                        s_entry,
                        entry_fees,
                        Decimal::ZERO,
                    ));
                }
            }

            // 2. 计提真实逐小时资金费率
            if let Some((long_i, short_i, qty_l, qty_s, _, _, _, ref mut accrued_fund)) = active_legs {
                for (i, (sym, bars)) in series_vec.iter().enumerate() {
                    if i != long_i && i != short_i {
                        continue;
                    }
                    let dir = if i == long_i { dec!(1) } else { dec!(-1) };
                    let qty = if i == long_i { qty_l } else { qty_s };
                    if let Some(f_list) = funding_by_symbol.get(*sym) {
                        while f_cursors[i] < f_list.len() && f_list[f_cursors[i]].timestamp_ms <= ts {
                            if f_list[f_cursors[i]].timestamp_ms > bars[t].open_ts_ms {
                                let cf = -(qty * bars[t].close * f_list[f_cursors[i]].hourly_rate * dir);
                                book.equity += cf;
                                book.funding_net += cf;
                                *accrued_fund += cf;
                            }
                            f_cursors[i] += 1;
                        }
                    }
                }
            }

            // 3. 第 t 根收盘计算调仓排序，交由第 t+1 根开盘成交
            if t + 1 < min_len && (t - lookback - 1) % rebalance == 0 {
                let mut scored: Vec<(usize, f64)> = series_vec
                    .iter()
                    .enumerate()
                    .map(|(idx, (_, b))| {
                        let p0 = b[t - lookback].close.to_f64().unwrap_or(1.0).max(1e-9);
                        let p1 = b[t].close.to_f64().unwrap_or(p0);
                        (idx, (p1 - p0) / p0)
                    })
                    .collect();
                scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
                pending_rebalance = Some((scored[0].0, scored[scored.len() - 1].0));
            }

            // 4. 以收盘价严格盯市计算权益与回撤
            book.equity = book.equity.max(Decimal::ZERO);
            let close_unreal = pair_holdings_unrealized(&series_vec, active_legs, t, false);
            let saved_eq = book.equity;
            book.equity = (saved_eq + close_unreal).max(Decimal::ZERO);
            book.mark_bar_end(Decimal::ZERO, is_oos);
            let mtm_eq = book.equity;
            book.equity = saved_eq;

            if t % sample_step == 0 || t + 1 == min_len {
                let cur_avg: Decimal = series_vec.iter().map(|(_, b)| b[t].close).sum::<Decimal>()
                    / Decimal::from(series_vec.len() as u64);
                let bench_eq = (cfg.initial_capital_usd * cur_avg / first_avg.max(dec!(0.00000001))).round_dp(4);
                book.curve.push(EquityCurvePoint {
                    timestamp_ms: ts,
                    equity_usd: mtm_eq.round_dp(4),
                    benchmark_usd: bench_eq,
                });
            }
        }
        let end_unreal = pair_holdings_unrealized(&series_vec, active_legs, min_len - 1, false);
        let final_eq = (book.equity + end_unreal).max(Decimal::ZERO);
        let end_avg: Decimal = series_vec.iter().map(|(_, b)| b[min_len - 1].close).sum::<Decimal>()
            / Decimal::from(series_vec.len() as u64);
        let oos_bench = if oos_start_bench > Decimal::ZERO {
            ((end_avg - oos_start_bench) / oos_start_bench) * dec!(100)
        } else {
            Decimal::ZERO
        };
        finalize_screening_result(cand, &book, final_eq, oos_bench, cfg)
    }
}

fn pair_holdings_unrealized(
    series_vec: &[(&str, &[OhlcvCandle])],
    active_legs: Option<(usize, usize, Decimal, Decimal, Decimal, Decimal, Decimal, Decimal)>,
    t: usize,
    use_open: bool,
) -> Decimal {
    let Some((long_i, short_i, qty_l, qty_s, l_entry, s_entry, _, _)) = active_legs else {
        return Decimal::ZERO;
    };
    let l_px = if use_open {
        series_vec[long_i].1[t].open
    } else {
        series_vec[long_i].1[t].close
    };
    let s_px = if use_open {
        series_vec[short_i].1[t].open
    } else {
        series_vec[short_i].1[t].close
    };
    (l_px - l_entry) * qty_l + (s_entry - s_px) * qty_s
}

/// 跨候选预计算的额外策略专属指标向量。
enum PrecomputedSignals {
    Ema {
        fast: Vec<f64>,
        slow: Vec<f64>,
    },
    Donchian {
        entry_hi: Vec<f64>,
        entry_lo: Vec<f64>,
        exit_hi: Vec<f64>,
        exit_lo: Vec<f64>,
    },
    RsiBb {
        rsi: Vec<f64>,
        bb: super::indicators::BollingerBands,
    },
    AdxSwitch {
        entry_hi: Vec<f64>,
        entry_lo: Vec<f64>,
        exit_hi: Vec<f64>,
        exit_lo: Vec<f64>,
    },
    FundingMom {
        funding_ma: Vec<f64>,
        roc: Vec<f64>,
        vol: Vec<f64>,
    },
    Squeeze {
        bb_up: Vec<f64>,
        bb_lo: Vec<f64>,
        kc_up: Vec<f64>,
        kc_lo: Vec<f64>,
    },
    Supertrend {
        line: Vec<f64>,
        trend: Vec<i8>,
        atr: Vec<f64>,
    },
    RangeGrid {
        hi: Vec<f64>,
        lo: Vec<f64>,
    },
    Signal2 {
        st_trend: Vec<i8>,
        kc_up: Vec<f64>,
        kc_lo: Vec<f64>,
    },
    None,
}

fn compute_strategy_bar_signals(
    cand: &KlineStrategyCandidate,
    bars: &[OhlcvCandle],
    bundle: &IndicatorBundle,
    funding: &[HourlyFundingSample],
) -> PrecomputedSignals {
    let close = &bundle.series.close;
    match &cand.params {
        StrategyParamSpec::EmaTrend { fast, slow, .. } => PrecomputedSignals::Ema {
            fast: ema(close, *fast),
            slow: ema(close, *slow),
        },
        StrategyParamSpec::DonchianBreakout {
            entry_len,
            exit_len,
            ..
        } => {
            let (entry_hi, entry_lo) = donchian_prev(&bundle.series, *entry_len);
            let (exit_hi, exit_lo) = donchian_prev(&bundle.series, *exit_len);
            PrecomputedSignals::Donchian {
                entry_hi,
                entry_lo,
                exit_hi,
                exit_lo,
            }
        }
        StrategyParamSpec::RsiBollingerRevert {
            rsi_period,
            bb_period,
            bb_std,
            ..
        } => PrecomputedSignals::RsiBb {
            rsi: rsi(close, *rsi_period),
            bb: bollinger_bands(close, *bb_period, *bb_std),
        },
        StrategyParamSpec::AdxRegimeSwitch {
            donchian_entry,
            donchian_exit,
            ..
        } => {
            let (entry_hi, entry_lo) = donchian_prev(&bundle.series, *donchian_entry);
            let (exit_hi, exit_lo) = donchian_prev(&bundle.series, *donchian_exit);
            PrecomputedSignals::AdxSwitch {
                entry_hi,
                entry_lo,
                exit_hi,
                exit_lo,
            }
        }
        StrategyParamSpec::FundingMomentum(FundingMomentumMode::ExtremeFundingRevert {
            ma_bars,
            ..
        }) => {
            let mut per_bar = vec![f64::NAN; bars.len()];
            let mut f_idx = 0usize;
            for (i, bar) in bars.iter().enumerate() {
                while f_idx + 1 < funding.len() && funding[f_idx + 1].timestamp_ms <= bar.close_ts_ms {
                    f_idx += 1;
                }
                if f_idx < funding.len() && funding[f_idx].timestamp_ms <= bar.close_ts_ms {
                    per_bar[i] = funding[f_idx].hourly_rate.to_f64().unwrap_or(0.0);
                }
            }
            PrecomputedSignals::FundingMom {
                funding_ma: sma(&per_bar, *ma_bars),
                roc: Vec::new(),
                vol: Vec::new(),
            }
        }
        StrategyParamSpec::FundingMomentum(FundingMomentumMode::RocVolFilter {
            roc_lookback,
            vol_window,
            ..
        }) => PrecomputedSignals::FundingMom {
            funding_ma: Vec::new(),
            roc: roc_pct(close, *roc_lookback),
            vol: rolling_return_vol(close, *vol_window),
        },
        StrategyParamSpec::SqueezeBreakout {
            bb_period,
            bb_std,
            kc_period,
            kc_mult,
            ..
        } => {
            let bb = bollinger_bands(close, *bb_period, *bb_std);
            let (kc_up, kc_lo) = keltner_channel(&bundle.series, *kc_period, *kc_mult);
            PrecomputedSignals::Squeeze {
                bb_up: bb.upper,
                bb_lo: bb.lower,
                kc_up,
                kc_lo,
            }
        }
        StrategyParamSpec::SupertrendAtr {
            atr_period,
            multiplier,
            ..
        } => {
            let (line, trend) = supertrend(&bundle.series, *atr_period, *multiplier);
            PrecomputedSignals::Supertrend {
                line,
                trend,
                atr: atr(&bundle.series, *atr_period),
            }
        }
        StrategyParamSpec::RangeGrid { range_bars, .. } => {
            let (hi, lo) = donchian_prev(&bundle.series, *range_bars);
            PrecomputedSignals::RangeGrid { hi, lo }
        }
        StrategyParamSpec::Signal2SqueezeTrend {
            st_period, st_mult, ..
        } => {
            let (_, st_trend) = supertrend(&bundle.series, *st_period, *st_mult);
            let (kc_up, kc_lo) = keltner_channel(&bundle.series, 20, 1.5);
            PrecomputedSignals::Signal2 {
                st_trend,
                kc_up,
                kc_lo,
            }
        }
        StrategyParamSpec::Signal1OscillationLadder { .. }
        | StrategyParamSpec::Signal3DivergenceSniper { .. }
        | StrategyParamSpec::CrossSectionalPair { .. } => PrecomputedSignals::None,
    }
}

fn evaluate_signal_at_bar(
    params: &StrategyParamSpec,
    sig: &PrecomputedSignals,
    bars: &[OhlcvCandle],
    bundle: &IndicatorBundle,
    t: usize,
    pos_dir: i8,
) -> BarSignalDecision {
    if t < 2 {
        return BarSignalDecision::flat("指标预热中".to_string());
    }
    let close = bundle.series.close[t];
    let atr_f = if bundle.atr14[t].is_finite() {
        bundle.atr14[t]
    } else {
        close * 0.01
    };
    let atr_d = dec_from_f64(atr_f);
    let close_d = bars[t].close;

    match (params, sig) {
        (
            StrategyParamSpec::SupertrendAtr {
                target_atr_pct,
                min_lev,
                max_lev,
                sl_atr,
                ..
            },
            PrecomputedSignals::Supertrend { line, trend, atr },
        ) => {
            let tr_now = trend[t];
            let tr_prev = trend[t - 1];
            let a_now = if atr[t].is_finite() { atr[t] } else { atr_f };
            let atr_pct = (a_now / close.max(1e-9)) * 100.0;
            let raw_lev = target_atr_pct.to_f64().unwrap_or(1.0) / atr_pct.max(0.05);
            let lev = dec_from_f64(raw_lev).clamp(*min_lev, *max_lev);
            let st_val = if line[t].is_finite() { line[t] } else { close };
            let mut out = BarSignalDecision::flat(format!(
                "ST={} ({:.2}) · ATR%={:.2}% · 目标仓位 {:.2}x",
                if tr_now > 0 { "多" } else { "空" },
                st_val,
                atr_pct,
                lev
            ));
            out.leverage_frac = lev;
            out.atr_val = dec_from_f64(a_now);
            if tr_now > 0 && tr_prev < 0 {
                out.entry_dir = 1;
                out.stop_price = Some((close_d - *sl_atr * out.atr_val).max(dec!(0.00000001)));
            } else if tr_now < 0 && tr_prev > 0 {
                out.entry_dir = -1;
                out.stop_price = Some(close_d + *sl_atr * out.atr_val);
            }
            out
        }
        (
            StrategyParamSpec::Signal1OscillationLadder {
                oversold,
                overbought,
                touch_lookback,
                adx_max,
                tp_mode,
                sl_atr,
                ..
            },
            _,
        ) => {
            let adx_v = bundle.adx14[t];
            let k_now = bundle.stoch_k[t];
            let k_prev = bundle.stoch_k[t - 1];
            let d_now = bundle.stoch_d[t];
            let d_prev = bundle.stoch_d[t - 1];
            let mid = bundle.bb20_2.mid[t];
            let up = bundle.bb20_2.upper[t];
            let lo = bundle.bb20_2.lower[t];
            if ![adx_v, k_now, k_prev, d_now, d_prev, mid, up, lo]
                .iter()
                .all(|v| v.is_finite())
            {
                return BarSignalDecision::flat("BB/StochRSI/ADX 预热中".to_string());
            }
            let lb_start = t.saturating_sub(touch_lookback.saturating_sub(1));
            let touched_lo = (lb_start..=t).any(|i| bundle.series.low[i] <= bundle.bb20_2.lower[i]);
            let touched_hi = (lb_start..=t).any(|i| bundle.series.high[i] >= bundle.bb20_2.upper[i]);
            let mut out = BarSignalDecision::flat(format!(
                "BB[{:.1} / {:.1}] · StochRSI K={:.1} D={:.1} · ADX={:.1}",
                lo, up, k_now, d_now, adx_v
            ));
            out.atr_val = atr_d;
            if pos_dir == 1 && (close >= mid && matches!(tp_mode, Signal1TpMode::Mid) || close >= up) {
                out.force_exit = true;
            } else if pos_dir == -1 && (close <= mid && matches!(tp_mode, Signal1TpMode::Mid) || close <= lo) {
                out.force_exit = true;
            }
            if adx_v < *adx_max {
                if touched_lo && k_prev <= d_prev && k_now > d_now && k_now < *oversold {
                    out.entry_dir = 1;
                    out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001)));
                    out.take_profit_price = Some(dec_from_f64(match tp_mode {
                        Signal1TpMode::Mid => mid,
                        Signal1TpMode::Opposite => up,
                    }));
                } else if touched_hi && k_prev >= d_prev && k_now < d_now && k_now > *overbought {
                    out.entry_dir = -1;
                    out.stop_price = Some(close_d + *sl_atr * atr_d);
                    out.take_profit_price = Some(dec_from_f64(match tp_mode {
                        Signal1TpMode::Mid => mid,
                        Signal1TpMode::Opposite => lo,
                    }));
                }
            }
            out
        }
        (StrategyParamSpec::EmaTrend { sl_atr, .. }, PrecomputedSignals::Ema { fast, slow }) => {
            let (fn_, fp, sn, sp) = (fast[t], fast[t - 1], slow[t], slow[t - 1]);
            if ![fn_, fp, sn, sp].iter().all(|v| v.is_finite()) {
                return BarSignalDecision::flat("EMA 快慢线预热中".to_string());
            }
            let mut out = BarSignalDecision::flat(format!("EMA 快={:.2} / 慢={:.2}", fn_, sn));
            out.atr_val = atr_d;
            if fp <= sp && fn_ > sn {
                out.entry_dir = 1;
                out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001)));
            } else if fp >= sp && fn_ < sn {
                out.entry_dir = -1;
                out.stop_price = Some(close_d + *sl_atr * atr_d);
            }
            out
        }
        (
            StrategyParamSpec::DonchianBreakout { trailing_sl_atr, .. },
            PrecomputedSignals::Donchian {
                entry_hi,
                entry_lo,
                exit_hi,
                exit_lo,
            },
        ) => {
            let (eh, el, xh, xl) = (entry_hi[t], entry_lo[t], exit_hi[t], exit_lo[t]);
            if ![eh, el, xh, xl].iter().all(|v| v.is_finite()) {
                return BarSignalDecision::flat("Donchian 通道预热中".to_string());
            }
            let mut out = BarSignalDecision::flat(format!("Donchian [{:.2}, {:.2}]", el, eh));
            out.atr_val = atr_d;
            out.trailing_atr_mult = Some(*trailing_sl_atr);
            if pos_dir == 1 && close < xl {
                out.force_exit = true;
            } else if pos_dir == -1 && close > xh {
                out.force_exit = true;
            }
            if close > eh {
                out.entry_dir = 1;
                out.stop_price = Some((close_d - *trailing_sl_atr * atr_d).max(dec!(0.00000001)));
            } else if close < el {
                out.entry_dir = -1;
                out.stop_price = Some(close_d + *trailing_sl_atr * atr_d);
            }
            out
        }
        (
            StrategyParamSpec::RsiBollingerRevert {
                rsi_low,
                rsi_high,
                sl_atr,
                ..
            },
            PrecomputedSignals::RsiBb { rsi, bb },
        ) => {
            let (r, mid, up, lo) = (rsi[t], bb.mid[t], bb.upper[t], bb.lower[t]);
            if ![r, mid, up, lo].iter().all(|v| v.is_finite()) {
                return BarSignalDecision::flat("RSI/BB 预热中".to_string());
            }
            let mut out = BarSignalDecision::flat(format!("RSI={:.1} · BB[{:.1}/{:.1}]", r, lo, up));
            out.atr_val = atr_d;
            if (pos_dir == 1 && close >= mid) || (pos_dir == -1 && close <= mid) {
                out.force_exit = true;
            }
            if r < *rsi_low && close <= lo {
                out.entry_dir = 1;
                out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001)));
                out.take_profit_price = Some(dec_from_f64(mid));
            } else if r > *rsi_high && close >= up {
                out.entry_dir = -1;
                out.stop_price = Some(close_d + *sl_atr * atr_d);
                out.take_profit_price = Some(dec_from_f64(mid));
            }
            out
        }
        (
            StrategyParamSpec::AdxRegimeSwitch { adx_threshold, .. },
            PrecomputedSignals::AdxSwitch {
                entry_hi,
                entry_lo,
                exit_hi,
                exit_lo,
            },
        ) => {
            let adx_v = bundle.adx14[t];
            let r = bundle.rsi14[t];
            let (mid, up, lo) = (bundle.bb20_2.mid[t], bundle.bb20_2.upper[t], bundle.bb20_2.lower[t]);
            if ![adx_v, r, mid, up, lo].iter().all(|v| v.is_finite()) {
                return BarSignalDecision::flat("ADX 状态预热中".to_string());
            }
            let mut out = BarSignalDecision::flat(format!(
                "ADX={:.1}({}) · RSI={:.1}",
                adx_v,
                if adx_v >= *adx_threshold { "趋势" } else { "震荡" },
                r
            ));
            out.atr_val = atr_d;
            if adx_v >= *adx_threshold {
                if pos_dir == 1 && exit_lo[t].is_finite() && close < exit_lo[t] {
                    out.force_exit = true;
                } else if pos_dir == -1 && exit_hi[t].is_finite() && close > exit_hi[t] {
                    out.force_exit = true;
                }
                if entry_hi[t].is_finite() && close > entry_hi[t] {
                    out.entry_dir = 1;
                    out.stop_price = Some((close_d - dec!(3) * atr_d).max(dec!(0.00000001)));
                } else if entry_lo[t].is_finite() && close < entry_lo[t] {
                    out.entry_dir = -1;
                    out.stop_price = Some(close_d + dec!(3) * atr_d);
                }
            } else if r < 30.0 && close <= lo {
                out.entry_dir = 1;
                out.take_profit_price = Some(dec_from_f64(mid));
                out.stop_price = Some((close_d - dec!(2) * atr_d).max(dec!(0.00000001)));
            } else if r > 70.0 && close >= up {
                out.entry_dir = -1;
                out.take_profit_price = Some(dec_from_f64(mid));
                out.stop_price = Some(close_d + dec!(2) * atr_d);
            }
            out
        }
        (
            StrategyParamSpec::FundingMomentum(FundingMomentumMode::ExtremeFundingRevert {
                short_above_hourly_rate,
                long_below_hourly_rate,
                ..
            }),
            PrecomputedSignals::FundingMom { funding_ma, .. },
        ) => {
            let f_ma = funding_ma[t];
            if !f_ma.is_finite() {
                return BarSignalDecision::flat("资金费率均值预热中".to_string());
            }
            let hi = short_above_hourly_rate.to_f64().unwrap_or(0.000013);
            let lo = long_below_hourly_rate.to_f64().unwrap_or(0.0);
            let mut out = BarSignalDecision::flat(format!("资金费均值={:.5}%/h", f_ma * 100.0));
            out.atr_val = atr_d;
            if f_ma > hi {
                out.entry_dir = -1;
                out.stop_price = Some(close_d + dec!(3) * atr_d);
            } else if f_ma < lo {
                out.entry_dir = 1;
                out.stop_price = Some((close_d - dec!(3) * atr_d).max(dec!(0.00000001)));
            }
            out
        }
        (
            StrategyParamSpec::FundingMomentum(FundingMomentumMode::RocVolFilter {
                threshold_pct,
                sl_atr,
                ..
            }),
            PrecomputedSignals::FundingMom { roc, vol, .. },
        ) => {
            let (r, v) = (roc[t], vol[t]);
            if !r.is_finite() || !v.is_finite() {
                return BarSignalDecision::flat("ROC/波动率预热中".to_string());
            }
            let th = threshold_pct.to_f64().unwrap_or(4.0);
            let mut out = BarSignalDecision::flat(format!("ROC={:+.2}% · σ={:.2}%", r, v * 100.0));
            out.atr_val = atr_d;
            if v < 0.03 {
                if r >= th {
                    out.entry_dir = 1;
                    out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001)));
                } else if r <= -th {
                    out.entry_dir = -1;
                    out.stop_price = Some(close_d + *sl_atr * atr_d);
                }
            }
            out
        }
        (
            StrategyParamSpec::SqueezeBreakout { sl_atr, .. },
            PrecomputedSignals::Squeeze {
                bb_up,
                bb_lo,
                kc_up,
                kc_lo,
            },
        ) => {
            if ![bb_up[t - 1], bb_lo[t - 1], kc_up[t - 1], kc_lo[t - 1], bb_up[t], bb_lo[t]]
                .iter()
                .all(|v| v.is_finite())
            {
                return BarSignalDecision::flat("挤压通道预热中".to_string());
            }
            let was_sqz = bb_up[t - 1] < kc_up[t - 1] && bb_lo[t - 1] > kc_lo[t - 1];
            let released = bb_up[t] >= kc_up[t] || bb_lo[t] <= kc_lo[t];
            let mut out = BarSignalDecision::flat(format!(
                "挤压态={}",
                if was_sqz { "蓄力中" } else { "常态" }
            ));
            out.atr_val = atr_d;
            if was_sqz && released {
                let mom = bundle.macd_hist[t];
                if mom.is_finite() && mom > 0.0 {
                    out.entry_dir = 1;
                    out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001)));
                } else if mom.is_finite() && mom < 0.0 {
                    out.entry_dir = -1;
                    out.stop_price = Some(close_d + *sl_atr * atr_d);
                }
            }
            out
        }
        (
            StrategyParamSpec::RangeGrid {
                edge_pct,
                break_sl_atr,
                ..
            },
            PrecomputedSignals::RangeGrid { hi, lo },
        ) => {
            let (h, l) = (hi[t], lo[t]);
            if !h.is_finite() || !l.is_finite() || h <= l {
                return BarSignalDecision::flat("区间边界预热中".to_string());
            }
            let mid = 0.5 * (h + l);
            let zone = (h - l) * *edge_pct;
            let mut out = BarSignalDecision::flat(format!("区间 [{:.1}, {:.1}]", l, h));
            out.atr_val = atr_d;
            if (pos_dir == 1 && close >= mid) || (pos_dir == -1 && close <= mid) {
                out.force_exit = true;
            }
            if close <= l + zone {
                out.entry_dir = 1;
                out.take_profit_price = Some(dec_from_f64(mid));
                out.stop_price = Some((dec_from_f64(l) - *break_sl_atr * atr_d).max(dec!(0.00000001)));
            } else if close >= h - zone {
                out.entry_dir = -1;
                out.take_profit_price = Some(dec_from_f64(mid));
                out.stop_price = Some(dec_from_f64(h) + *break_sl_atr * atr_d);
            }
            out
        }
        (
            StrategyParamSpec::Signal2SqueezeTrend {
                squeeze_kc,
                bw_pctile,
                vol_mult,
                trailing_sl_atr,
                ..
            },
            PrecomputedSignals::Signal2 {
                st_trend,
                kc_up,
                kc_lo,
            },
        ) => {
            let (up, lo, vol_ma) = (bundle.bb20_2.upper[t], bundle.bb20_2.lower[t], bundle.vol_sma20[t]);
            if ![up, lo, vol_ma, kc_up[t - 1], kc_lo[t - 1], bundle.bb20_2.upper[t - 1]]
                .iter()
                .all(|v| v.is_finite())
            {
                return BarSignalDecision::flat("缩口爆发指标预热中".to_string());
            }
            let prev_sqz = if *squeeze_kc {
                bundle.bb20_2.upper[t - 1] <= kc_up[t - 1] && bundle.bb20_2.lower[t - 1] >= kc_lo[t - 1]
            } else {
                is_below_rolling_quantile(&bundle.bb20_2.width, t - 1, 120, *bw_pctile as f64)
            };
            let vol_ok = bundle.series.volume[t] > vol_ma * *vol_mult;
            let st_dir = st_trend[t];
            let mut out = BarSignalDecision::flat(format!(
                "挤压={} · ST={} · 量比={:.2}x",
                if prev_sqz { "是" } else { "否" },
                if st_dir > 0 { "多" } else { "空" },
                bundle.series.volume[t] / vol_ma.max(1e-9)
            ));
            out.atr_val = atr_d;
            out.trailing_atr_mult = Some(*trailing_sl_atr);
            if pos_dir != 0 && st_dir == -pos_dir {
                out.force_exit = true;
            }
            if prev_sqz && vol_ok {
                if close > up && st_dir > 0 {
                    out.entry_dir = 1;
                    out.stop_price = Some((close_d - *trailing_sl_atr * atr_d).max(dec!(0.00000001)));
                } else if close < lo && st_dir < 0 {
                    out.entry_dir = -1;
                    out.stop_price = Some(close_d + *trailing_sl_atr * atr_d);
                }
            }
            out
        }
        (
            StrategyParamSpec::Signal3DivergenceSniper {
                pivot_k,
                max_span,
                rsi_low,
                rsi_high,
                exit_rsi50,
                sl_atr,
            },
            _,
        ) => {
            let r_now = bundle.rsi14[t];
            let h_now = bundle.macd_hist[t];
            let h_prev = bundle.macd_hist[t - 1];
            if ![r_now, h_now, h_prev].iter().all(|v| v.is_finite()) {
                return BarSignalDecision::flat("背离指标预热中".to_string());
            }
            let mut out = BarSignalDecision::flat(format!(
                "RSI={:.1} · MACD柱={:+.3} (k={})",
                r_now, h_now, pivot_k
            ));
            out.atr_val = atr_d;
            if *exit_rsi50 && ((pos_dir == 1 && r_now >= 50.0) || (pos_dir == -1 && r_now <= 50.0)) {
                out.force_exit = true;
            }
            let bull_div = detect_causal_divergence(&bundle.series.low, &bundle.rsi14, t, (*pivot_k, *max_span), true, *rsi_low);
            let bear_div = detect_causal_divergence(&bundle.series.high, &bundle.rsi14, t, (*pivot_k, *max_span), false, *rsi_high);
            if bull_div && h_now < 0.0 && h_now > h_prev {
                out.entry_dir = 1;
                out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001)));
                if !exit_rsi50 {
                    out.force_exit = pos_dir == -1;
                }
            } else if bear_div && h_now > 0.0 && h_now < h_prev {
                out.entry_dir = -1;
                out.stop_price = Some(close_d + *sl_atr * atr_d);
                if !exit_rsi50 {
                    out.force_exit = pos_dir == 1;
                }
            }
            out
        }
        _ => BarSignalDecision::flat("参数未匹配".to_string()),
    }
}

fn detect_causal_divergence(
    prices: &[f64],
    rsi_vals: &[f64],
    t: usize,
    bounds: (usize, usize),
    is_bull: bool,
    rsi_gate: f64,
) -> bool {
    let (k, max_span) = bounds;
    let Some((cur_p, cur_px)) = confirmed_pivot_at(prices, t, k, is_bull) else {
        return false;
    };
    let cur_rsi = rsi_vals[cur_p];
    if !cur_rsi.is_finite() || (is_bull && cur_rsi > rsi_gate) || (!is_bull && cur_rsi < rsi_gate) {
        return false;
    }
    let min_t = t.saturating_sub(max_span).max(2 * k);
    for prev_t in (min_t..t).rev() {
        let Some((prev_p, prev_px)) = confirmed_pivot_at(prices, prev_t, k, is_bull) else {
            continue;
        };
        let prev_rsi = rsi_vals[prev_p];
        if !prev_rsi.is_finite() || cur_p <= prev_p + k {
            continue;
        }
        if is_bull && cur_px < prev_px && cur_rsi > prev_rsi + 2.0 {
            return true;
        }
        if !is_bull && cur_px > prev_px && cur_rsi < prev_rsi - 2.0 {
            return true;
        }
    }
    false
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
    if total_notional < cfg.min_notional_usd || entry_px <= Decimal::ZERO {
        return;
    }
    let (rungs, step_atr) = match params {
        StrategyParamSpec::Signal1OscillationLadder {
            ladder_rungs,
            ladder_step_atr,
            ..
        } if *ladder_rungs > 1 => (*ladder_rungs, *ladder_step_atr),
        _ => (1u8, Decimal::ZERO),
    };
    let first_notional = total_notional / Decimal::from(rungs);
    let first_qty = first_notional / entry_px;
    book.apply_fee(first_notional, cfg.taker_fee_bps);
    book.pos_dir = dir;
    book.pos_qty = first_qty;
    book.pos_entry_px = entry_px;
    book.pos_stop_px = dec.stop_price;
    book.pos_tp_px = dec.take_profit_price;
    book.pos_trail_atr = dec.trailing_atr_mult;
    book.pos_peak_fav = entry_px;
    book.ladder_entry_filled_count = 1;
    book.ladder_pending.clear();
    if rungs > 1 && dec.atr_val > Decimal::ZERO {
        for i in 1..rungs {
            let offset = step_atr * dec.atr_val * Decimal::from(i);
            let rung_px = if dir > 0 {
                (entry_px - offset).max(dec!(0.00000001))
            } else {
                entry_px + offset
            };
            let rung_qty = first_notional / rung_px;
            book.ladder_pending.push((rung_px, rung_qty));
        }
    }
}

fn resolve_sim_intrabar(
    book: &mut SimBook,
    bar: &OhlcvCandle,
    cfg: &ScreeningRunConfig,
    is_oos: bool,
) {
    if book.pos_dir == 0 {
        return;
    }
    // 1. 悲观优先检查硬止损（取止损价与开盘价中更不利者）
    if let Some(sl) = book.pos_stop_px {
        let hit_sl = (book.pos_dir > 0 && bar.low <= sl) || (book.pos_dir < 0 && bar.high >= sl);
        if hit_sl {
            let fill = if book.pos_dir > 0 {
                sl.min(bar.open)
            } else {
                sl.max(bar.open)
            };
            book.close_position(fill, cfg.taker_fee_bps, is_oos);
            return;
        }
    }
    // 2. 检查多档 Maker 限价铺单成交并实时重算持仓均价
    if !book.ladder_pending.is_empty() {
        let mut remaining = Vec::new();
        for (r_px, r_qty) in std::mem::take(&mut book.ladder_pending) {
            let filled = (book.pos_dir > 0 && bar.low <= r_px) || (book.pos_dir < 0 && bar.high >= r_px);
            if filled {
                let total_qty = book.pos_qty + r_qty;
                let total_cost = book.pos_entry_px * book.pos_qty + r_px * r_qty;
                book.pos_entry_px = total_cost / total_qty;
                book.pos_qty = total_qty;
                book.ladder_entry_filled_count = book.ladder_entry_filled_count.saturating_add(1);
                book.apply_fee(r_px * r_qty, cfg.maker_fee_bps);
            } else {
                remaining.push((r_px, r_qty));
            }
        }
        book.ladder_pending = remaining;
    }
    // 3. 更新移动止损棘轮
    if let Some(trail_mult) = book.pos_trail_atr {
        if book.pos_dir > 0 && bar.high > book.pos_peak_fav {
            book.pos_peak_fav = bar.high;
            let cur_dist = (book.pos_entry_px * dec!(0.01)) * trail_mult;
            let next_sl = (book.pos_peak_fav - cur_dist).max(dec!(0.00000001));
            book.pos_stop_px = Some(book.pos_stop_px.map_or(next_sl, |old| old.max(next_sl)));
        } else if book.pos_dir < 0 && bar.low < book.pos_peak_fav {
            book.pos_peak_fav = bar.low;
            let cur_dist = (book.pos_entry_px * dec!(0.01)) * trail_mult;
            let next_sl = book.pos_peak_fav + cur_dist;
            book.pos_stop_px = Some(book.pos_stop_px.map_or(next_sl, |old| old.min(next_sl)));
        }
    }
    // 4. 检查止盈触发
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
    } else {
        Decimal::ZERO
    };
    let oos_ret = if book.oos_start_equity > Decimal::ZERO {
        ((final_eq - book.oos_start_equity) / book.oos_start_equity) * dec!(100)
    } else {
        Decimal::ZERO
    };
    let oos_sharpe = compute_annualized_sharpe(&book.oos_bar_returns, cand.timeframe.bars_per_year());
    let win_share = if book.oos_gross_wins > Decimal::ZERO {
        Some(((book.oos_max_win / book.oos_gross_wins) * dec!(100)).round_dp(2))
    } else {
        None
    };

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
        let rows: Vec<&CandidateScreeningResult> =
            results.iter().filter(|r| r.family == fam).collect();
        let mut is_vals: Vec<Decimal> = rows.iter().map(|r| r.is_return_pct).collect();
        let mut oos_vals: Vec<Decimal> = rows.iter().map(|r| r.oos_return_pct).collect();
        is_vals.sort();
        oos_vals.sort();
        let median = |vals: &[Decimal]| -> Decimal {
            if vals.is_empty() {
                return Decimal::ZERO;
            }
            vals[vals.len() / 2]
        };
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
    out
}

fn compute_annualized_sharpe(bar_returns: &[f64], bars_per_year: f64) -> Decimal {
    if bar_returns.len() < 4 {
        return Decimal::ZERO;
    }
    let mean = bar_returns.iter().sum::<f64>() / bar_returns.len() as f64;
    let var = bar_returns
        .iter()
        .map(|r| (r - mean) * (r - mean))
        .sum::<f64>()
        / bar_returns.len() as f64;
    let std = var.sqrt();
    if !std.is_finite() || std <= 1e-12 {
        return Decimal::ZERO;
    }
    dec_from_f64((mean / std) * bars_per_year.sqrt())
}

fn infer_is_split_timestamp(
    candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
    is_ratio_pct: usize,
) -> i64 {
    let Some(bars) = candles_by_key.values().max_by_key(|v| v.len()) else {
        return 0;
    };
    if bars.is_empty() {
        return 0;
    }
    let idx = (bars.len() * is_ratio_pct.clamp(10, 90) / 100).min(bars.len() - 1);
    bars[idx].close_ts_ms
}

fn estimate_lookback_days(candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>) -> u32 {
    let Some(bars) = candles_by_key.values().max_by_key(|v| v.len()) else {
        return 0;
    };
    let (Some(first), Some(last)) = (bars.first(), bars.last()) else {
        return 0;
    };
    let span_ms = last.close_ts_ms.saturating_sub(first.open_ts_ms).max(0);
    (span_ms / 86_400_000) as u32
}

fn accrue_trial_funding(
    ledger: &mut KlineTrialLedgerState,
    funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
    now_ms: i64,
) {
    if ledger.positions.is_empty() {
        ledger.last_funding_accrued_ms = now_ms;
        return;
    }
    let since_ms = ledger.last_funding_accrued_ms;
    for pos in &ledger.positions {
        let Some(samples) = funding_by_symbol.get(&pos.symbol) else {
            continue;
        };
        for s in samples {
            if s.timestamp_ms > since_ms && s.timestamp_ms <= now_ms {
                let cf = -(pos.quantity * pos.last_price * s.hourly_rate * Decimal::from(pos.direction));
                ledger.funding_net_usd += cf.round_dp(6);
            }
        }
    }
    ledger.last_funding_accrued_ms = now_ms;
}

fn check_trial_intra_bar_exits(
    ledger: &mut KlineTrialLedgerState,
    live_prices: &HashMap<String, Decimal>,
    now_ms: i64,
) {
    let mut keep = Vec::with_capacity(ledger.positions.len());
    let old = std::mem::take(&mut ledger.positions);
    for mut pos in old {
        let px = live_prices
            .get(&pos.symbol)
            .copied()
            .filter(|p| *p > Decimal::ZERO)
            .unwrap_or(pos.last_price);
        pos.last_price = px;
        let hit_sl = pos
            .stop_price
            .is_some_and(|sl| (pos.direction > 0 && px <= sl) || (pos.direction < 0 && px >= sl));
        if hit_sl {
            record_closed_trial_trade(ledger, pos, px, now_ms, "硬止损触发");
            continue;
        }
        let hit_tp = pos
            .take_profit_price
            .is_some_and(|tp| (pos.direction > 0 && px >= tp) || (pos.direction < 0 && px <= tp));
        if hit_tp {
            record_closed_trial_trade(ledger, pos, px, now_ms, "限价止盈触发");
            continue;
        }
        keep.push(pos);
    }
    ledger.positions = keep;
}

fn open_trial_virtual_position(
    ledger: &mut KlineTrialLedgerState,
    symbol: &str,
    exec_px: Decimal,
    decision: &BarSignalDecision,
    timestamps: (i64, i64),
) {
    let (now_ms, bar_close_ms) = timestamps;
    let notional = (ledger.equity_usd * decision.leverage_frac).max(Decimal::ZERO);
    if notional < dec!(10) || exec_px <= Decimal::ZERO {
        return;
    }
    let qty = (notional / exec_px).round_dp(8);
    let fee = (notional * ledger.taker_fee_bps / BPS_DIVISOR).round_dp(6);
    ledger.fees_paid_usd += fee;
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
        peak_fav_price: exec_px,
        opened_at_ms: now_ms,
        opened_bar_close_ms: bar_close_ms,
        ladder_filled_rungs: 1,
        unrealized_pnl_usd: Decimal::ZERO,
    });
}

fn step_pair_forward_trial(
    ledger: &mut KlineTrialLedgerState,
    candles_by_symbol: &HashMap<String, Vec<OhlcvCandle>>,
    live_prices: &HashMap<String, Decimal>,
    now_ms: i64,
) {
    let (lookback, rebalance, side_weight) = match ledger.candidate.params {
        StrategyParamSpec::CrossSectionalPair {
            lookback_bars,
            rebalance_bars,
            side_weight,
        } => (lookback_bars, rebalance_bars.max(1) as i64, side_weight),
        _ => (168, 24, dec!(0.5)),
    };
    let mut scored: Vec<(String, f64, i64, Decimal)> = Vec::new();
    for sym in &ledger.symbols {
        let Some(bars) = candles_by_symbol.get(sym) else {
            return;
        };
        if bars.len() <= lookback + 1 {
            ledger.latest_indicator_summary = format!("{sym} 回看 {lookback}h 数据预热中");
            return;
        }
        let last = &bars[bars.len() - 1];
        let prev = &bars[bars.len() - 1 - lookback];
        let p0 = prev.close.to_f64().unwrap_or(1.0).max(1e-9);
        let p1 = last.close.to_f64().unwrap_or(p0);
        scored.push((sym.clone(), (p1 - p0) / p0 * 100.0, last.close_ts_ms, last.close));
    }
    scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    let latest_ts = scored.iter().map(|r| r.2).min().unwrap_or(0);
    ledger.latest_indicator_summary = format!(
        "强 {} ({:+.2}%) / 弱 {} ({:+.2}%)",
        scored[0].0.replace("/USDT", ""),
        scored[0].1,
        scored[scored.len() - 1].0.replace("/USDT", ""),
        scored[scored.len() - 1].1
    );
    if ledger.last_evaluated_bar_close_ms == 0 {
        ledger.last_evaluated_bar_close_ms = latest_ts;
        return;
    }
    let rebalance_ms = rebalance * ledger.timeframe.duration_ms();
    if !ledger.enabled || latest_ts.saturating_sub(ledger.last_evaluated_bar_close_ms) < rebalance_ms {
        return;
    }
    ledger.last_evaluated_bar_close_ms = latest_ts;
    KlineScreeningEngine::force_flatten_trial(ledger, live_prices, now_ms, "定期强弱调仓");
    let leg_notional = ledger.equity_usd * side_weight;
    if leg_notional < dec!(10) {
        return;
    }
    for (idx, dir) in [(0usize, 1i8), (scored.len() - 1, -1i8)] {
        let sym = &scored[idx].0;
        let px = live_prices
            .get(sym)
            .copied()
            .filter(|p| *p > Decimal::ZERO)
            .unwrap_or(scored[idx].3);
        let dec = BarSignalDecision {
            entry_dir: dir,
            force_exit: false,
            leverage_frac: side_weight,
            stop_price: None,
            take_profit_price: None,
            trailing_atr_mult: None,
            atr_val: Decimal::ZERO,
            indicator_summary: String::new(),
        };
        open_trial_virtual_position(ledger, sym, px, &dec, (now_ms, latest_ts));
    }
}

fn record_closed_trial_trade(
    ledger: &mut KlineTrialLedgerState,
    pos: TrialVirtualPosition,
    exit_px: Decimal,
    now_ms: i64,
    reason: &str,
) {
    let gross = ((exit_px - pos.entry_price) * pos.quantity * Decimal::from(pos.direction)).round_dp(6);
    let exit_fee = (exit_px * pos.quantity * ledger.taker_fee_bps / BPS_DIVISOR).round_dp(6);
    let net = gross - exit_fee;
    ledger.realized_pnl_usd += gross;
    ledger.fees_paid_usd += exit_fee;
    ledger.trades_count += 1;
    if net > Decimal::ZERO {
        ledger.winning_trades_count += 1;
    }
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
        },
    );
    ledger.recent_trades.truncate(MAX_RECENT_TRADES);
}

fn adverse_fill_px(base_px: Decimal, dir: i8, slip_frac: Decimal) -> Decimal {
    if dir >= 0 {
        base_px * (Decimal::ONE + slip_frac)
    } else {
        (base_px * (Decimal::ONE - slip_frac)).max(dec!(0.00000001))
    }
}

fn dec_from_f64(v: f64) -> Decimal {
    if !v.is_finite() {
        return Decimal::ZERO;
    }
    Decimal::from_f64(v).unwrap_or(Decimal::ZERO).round_dp(8)
}
