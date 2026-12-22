//! 36 家族研究初筛实验室与前向模拟试跑共享确定性内核（`KlineScreeningEngine`）。
//! 回测与前向模拟试跑共用同一套 `KlineTrialLedgerState` 逐 K 线状态转移函数、指标计算、
//! 资金费率计提、阶梯限价挂单、止盈止损与 `15%` 回撤硬熔断规则（物理级 Sim-Live 零分叉）。

use std::collections::HashMap;

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use super::models::{
    CandidateScreeningResult, EquityCurvePoint, FamilyScreeningSummary, HourlyFundingSample,
    KlineStrategyCandidate, KlineTimeframe, KlineTrialLedgerState, LabStrategyFamily, OhlcvCandle,
    PendingTrialEntry, ScreeningLabReport, ScreeningRunConfig, StrategyParamSpec,
    TrialTradeRecord, TrialVirtualPosition,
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

/// 回测统计观测器：直接观测共享 `KlineTrialLedgerState` 逐 bar 演进，记录 IS/OOS 指标与完整逐笔成交明细（不做任何独立撮合计算）。
struct BacktestMetricsObserver {
    split_ts: i64,
    oos_entered: bool,
    oos_start_equity: Decimal,
    oos_peak_equity: Decimal,
    oos_max_dd_pct: Decimal,
    full_max_dd_pct: Decimal,
    prev_bar_equity: Decimal,
    oos_start_bench: Decimal,
    oos_trades: usize,
    oos_gross_wins: Decimal,
    oos_max_win: Decimal,
    oos_bar_returns: Vec<f64>,
    curve: Vec<EquityCurvePoint>,
    all_closed_trades: Vec<TrialTradeRecord>,
    current_bar_is_oos: bool,
    sample_step: usize,
    total_bars: usize,
    first_bench_px: Decimal,
    initial_capital_usd: Decimal,
}

impl BacktestMetricsObserver {
    fn new(
        initial_capital_usd: Decimal,
        split_ts: i64,
        total_bars: usize,
        first_bench_px: Decimal,
    ) -> Self {
        Self {
            split_ts,
            oos_entered: false,
            oos_start_equity: initial_capital_usd,
            oos_peak_equity: initial_capital_usd,
            oos_max_dd_pct: Decimal::ZERO,
            full_max_dd_pct: Decimal::ZERO,
            prev_bar_equity: initial_capital_usd,
            oos_start_bench: Decimal::ZERO,
            oos_trades: 0,
            oos_gross_wins: Decimal::ZERO,
            oos_max_win: Decimal::ZERO,
            oos_bar_returns: Vec::new(),
            curve: Vec::new(),
            all_closed_trades: Vec::new(),
            current_bar_is_oos: false,
            sample_step: (total_bars / MAX_EQUITY_CURVE_POINTS).max(1),
            total_bars,
            first_bench_px: first_bench_px.max(dec!(0.00000001)),
            initial_capital_usd,
        }
    }

    fn on_bar_open(
        &mut self,
        ledger: &KlineTrialLedgerState,
        bar_close_ts_ms: i64,
        open_px_map: &HashMap<String, Decimal>,
        bench_open_px: Decimal,
    ) {
        let is_oos = bar_close_ts_ms >= self.split_ts;
        self.current_bar_is_oos = is_oos;
        if is_oos && !self.oos_entered {
            self.oos_entered = true;
            let open_eq = ledger_mtm_equity_at_prices(ledger, open_px_map);
            self.oos_start_equity = open_eq;
            self.oos_peak_equity = open_eq;
            self.prev_bar_equity = open_eq;
            self.oos_start_bench = bench_open_px.max(dec!(0.00000001));
        }
    }

    fn on_trade_closed(&mut self, rec: &TrialTradeRecord) {
        if self.current_bar_is_oos {
            self.oos_trades += 1;
            if rec.net_pnl_usd > Decimal::ZERO {
                self.oos_gross_wins += rec.net_pnl_usd;
                if rec.net_pnl_usd > self.oos_max_win {
                    self.oos_max_win = rec.net_pnl_usd;
                }
            }
        }
        self.all_closed_trades.push(rec.clone());
    }

    fn on_bar_close(
        &mut self,
        ledger: &KlineTrialLedgerState,
        bar_idx: usize,
        bar_close_ts_ms: i64,
        bench_close_px: Decimal,
    ) {
        let cur_eq = ledger.equity_usd;
        if ledger.max_drawdown_pct > self.full_max_dd_pct {
            self.full_max_dd_pct = ledger.max_drawdown_pct;
        }
        if self.current_bar_is_oos {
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
        if bar_idx % self.sample_step == 0 || bar_idx + 1 == self.total_bars {
            let bench_eq =
                (self.initial_capital_usd * bench_close_px / self.first_bench_px).round_dp(4);
            self.curve.push(EquityCurvePoint {
                timestamp_ms: bar_close_ts_ms,
                equity_usd: cur_eq.round_dp(4),
                benchmark_usd: bench_eq,
            });
        }
    }
}

/// 36 家族研究初筛实验室与前向模拟试跑统一执行引擎。
pub struct KlineScreeningEngine;

impl KlineScreeningEngine {
    /// 执行批量候选策略回测并输出 6 道初筛门槛漏斗、36 家族对比表及排行榜。
    pub fn run_screening(
        candidates: &[KlineStrategyCandidate],
        candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
        funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
        cfg: &ScreeningRunConfig,
        now_ms: i64,
    ) -> ScreeningLabReport {
        let mut enforced_cfg = cfg.clone();
        enforced_cfg.enforce_anti_gaming_floors();
        let n_trials_planned = candidates.len();
        let bonferroni_sharpe = if n_trials_planned > 1 {
            let v = (2.0 * (n_trials_planned as f64).ln()).sqrt();
            Decimal::from_f64_retain(v)
                .unwrap_or(dec!(0.5))
                .round_dp(2)
        } else {
            dec!(0.5)
        };
        enforced_cfg.gates.min_oos_sharpe =
            enforced_cfg.gates.min_oos_sharpe.max(bonferroni_sharpe);
        let split_ts = resolve_clamped_is_split_timestamp(
            candles_by_key,
            enforced_cfg.split_timestamp_ms,
            enforced_cfg.gates.is_ratio_pct,
        );
        enforced_cfg.split_timestamp_ms = Some(split_ts);
        let cfg = &enforced_cfg;
        let mut bundles: HashMap<(String, KlineTimeframe), IndicatorBundle> = HashMap::new();
        for (k, bars) in candles_by_key {
            bundles.insert(k.clone(), IndicatorBundle::build(bars));
        }

        let mut results = Vec::with_capacity(candidates.len());
        for cand in candidates {
            let (res, _ledger, _trades) = Self::simulate_candidate_internal(
                cand,
                candles_by_key,
                &bundles,
                funding_by_symbol,
                cfg,
                split_ts,
            );
            results.push(res);
        }

        results.sort_by(|a, b| {
            b.oos_return_pct
                .cmp(&a.oos_return_pct)
                .then_with(|| b.is_return_pct.cmp(&a.is_return_pct))
                .then_with(|| b.gates_passed.cmp(&a.gates_passed))
                .then_with(|| b.oos_sharpe.cmp(&a.oos_sharpe))
                .then_with(|| a.strategy_id.cmp(&b.strategy_id))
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
        let n_trials = results.len();

        ScreeningLabReport {
            run_id: format!("lab_{}", Uuid::new_v4().simple()),
            venue: cfg.venue,
            lookback_days,
            created_at_ms: now_ms,
            is_split_timestamp_ms: split_ts,
            total_candidates: n_trials,
            funnel_counts,
            family_summaries,
            leaderboard: results,
            config: cfg.clone(),
            screening_tier: "preliminary_research_only".to_string(),
            multiple_testing_trials: n_trials_planned,
            bonferroni_min_oos_sharpe: bonferroni_sharpe,
        }
    }

    /// 以完全相同的共享内核回放单个候选策略，并返回筛选结果、终态账本与未截断的逐笔成交列表（供等价性测试逐笔对账）。
    pub fn simulate_candidate_with_ledger(
        cand: &KlineStrategyCandidate,
        candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
        funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
        cfg: &ScreeningRunConfig,
    ) -> (CandidateScreeningResult, KlineTrialLedgerState, Vec<TrialTradeRecord>) {
        let mut enforced_cfg = cfg.clone();
        enforced_cfg.enforce_anti_gaming_floors();
        let split_ts = resolve_clamped_is_split_timestamp(
            candles_by_key,
            enforced_cfg.split_timestamp_ms,
            enforced_cfg.gates.is_ratio_pct,
        );
        enforced_cfg.split_timestamp_ms = Some(split_ts);
        let mut bundles: HashMap<(String, KlineTimeframe), IndicatorBundle> = HashMap::new();
        for (k, bars) in candles_by_key {
            bundles.insert(k.clone(), IndicatorBundle::build(bars));
        }
        Self::simulate_candidate_internal(
            cand,
            candles_by_key,
            &bundles,
            funding_by_symbol,
            &enforced_cfg,
            split_ts,
        )
    }

    fn simulate_candidate_internal(
        cand: &KlineStrategyCandidate,
        candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
        bundles: &HashMap<(String, KlineTimeframe), IndicatorBundle>,
        funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
        cfg: &ScreeningRunConfig,
        split_ts: i64,
    ) -> (CandidateScreeningResult, KlineTrialLedgerState, Vec<TrialTradeRecord>) {
        match cand.family {
            LabStrategyFamily::CrossSectionalPair => {
                Self::evaluate_pair_candidate(cand, candles_by_key, funding_by_symbol, cfg, split_ts)
            }
            LabStrategyFamily::MultiAssetRotation => {
                Self::evaluate_rotation_candidate(cand, candles_by_key, funding_by_symbol, cfg, split_ts)
            }
            _ => {
                let mut ledger = init_ledger_from_run_config(cand, cfg);
                let Some(sym) = cand.symbols.first() else {
                    let obs = BacktestMetricsObserver::new(cfg.initial_capital_usd, split_ts, 0, Decimal::ONE);
                    return (finalize_screening_result(cand, &ledger, &obs, Decimal::ZERO, cfg), ledger, Vec::new());
                };
                let key = (sym.clone(), cand.timeframe);
                let (Some(bars), Some(bundle)) = (candles_by_key.get(&key), bundles.get(&key)) else {
                    let obs = BacktestMetricsObserver::new(cfg.initial_capital_usd, split_ts, 0, Decimal::ONE);
                    return (finalize_screening_result(cand, &ledger, &obs, Decimal::ZERO, cfg), ledger, Vec::new());
                };
                let htf_4h = candles_by_key
                    .get(&(sym.clone(), KlineTimeframe::H4))
                    .map(Vec::as_slice);
                let funding = funding_by_symbol.get(sym).map(Vec::as_slice).unwrap_or(&[]);
                Self::evaluate_single_candidate(cand, &mut ledger, (bars, bundle, funding, htf_4h), cfg, split_ts)
            }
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
        if candles.is_empty() {
            return (0, Decimal::ZERO, "K线样本为空(等待数据)".to_string(), None);
        }
        let bundle = IndicatorBundle::build(candles);
        let signals = compute_strategy_bar_signals(candidate, candles, &bundle, funding, htf_4h_bars);
        let t = candles.len() - 1;
        let last_bar = &candles[t];
        let mut decision =
            evaluate_signal_at_bar(&candidate.params, &signals, candles, &bundle, t, pos_dir);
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
        ledger.enforce_paper_cost_floors();
        let mut dirty = false;
        for pos in &mut ledger.positions {
            let Some(&px) = latest_prices.get(&pos.symbol) else {
                continue;
            };
            if px <= Decimal::ZERO {
                continue;
            }
            pos.last_price = px;
            pos.unrealized_pnl_usd =
                ((px - pos.entry_price) * pos.quantity * Decimal::from(pos.direction)).round_dp(8);
            dirty = true;
        }
        ledger.last_synced_at_ms = now_ms;
        ledger.recompute_equity_and_drawdown();
        if enforce_trial_drawdown_circuit_breaker(ledger, latest_prices, now_ms, None) {
            return true;
        }
        dirty
    }

    /// 立即平掉模拟试跑账本的全部虚拟持仓（施加不利滑点并扣除 `taker_fee_bps` 手续费）。
    pub fn force_flatten_trial(
        ledger: &mut KlineTrialLedgerState,
        latest_prices: &HashMap<String, Decimal>,
        now_ms: i64,
        reason: &str,
    ) -> usize {
        force_flatten_trial_with_sink(ledger, latest_prices, now_ms, reason, None)
    }

    /// 前向模拟试跑增量推进：与回测严格共用同一套 `KlineTrialLedgerState` 逐 bar 转移函数，
    /// 覆盖单腿、跨币种配对与多币种轮动三大执行模型，支持任意多 bar 跳空补推进。
    pub fn step_forward_trial_on_closed_bar(
        ledger: &mut KlineTrialLedgerState,
        ctx: &ForwardTrialMarketContext<'_>,
    ) {
        ledger.enforce_paper_cost_floors();
        if ledger.circuit_broken {
            ledger.last_synced_at_ms = ctx.now_ms;
            return;
        }

        match ledger.family {
            LabStrategyFamily::CrossSectionalPair => {
                step_pair_forward_trial(ledger, ctx);
                return;
            }
            LabStrategyFamily::MultiAssetRotation => {
                step_rotation_forward_trial(ledger, ctx);
                return;
            }
            _ => {}
        }

        let Some(sym) = ledger.symbols.first().cloned() else {
            return;
        };
        let Some(bars) = ctx.candles_by_key.get(&(sym.clone(), ledger.timeframe)) else {
            return;
        };
        if bars.is_empty() {
            return;
        }
        let htf_4h = ctx
            .candles_by_key
            .get(&(sym.clone(), KlineTimeframe::H4))
            .map(Vec::as_slice);
        let funding = ctx.funding_by_symbol.get(&sym).map(Vec::as_slice).unwrap_or(&[]);
        ledger.last_synced_at_ms = ctx.now_ms;

        if ledger.last_evaluated_bar_close_ms == 0 {
            let cur_dir = ledger.positions.first().map(|p| p.direction).unwrap_or(0);
            let (close_ts, _close_px, summary, dec_opt) =
                Self::evaluate_latest_single_signal(&ledger.candidate, bars, funding, htf_4h, cur_dir);
            ledger.latest_indicator_summary = summary;
            ledger.last_evaluated_bar_close_ms = close_ts;
            ledger.last_funding_accrued_ms = close_ts;
            ledger.bars_processed_count = ledger.bars_processed_count.saturating_add(1);
            if let Some(decision) = dec_opt {
                apply_signal_decision_to_pending(ledger, cur_dir, &decision);
            }
            return;
        }

        let prev_eval_ts = ledger.last_evaluated_bar_close_ms;
        let last_close_ts = bars.last().map(|b| b.close_ts_ms).unwrap_or(0);
        if last_close_ts <= prev_eval_ts {
            return;
        }

        let bundle = IndicatorBundle::build(bars);
        let signals = compute_strategy_bar_signals(&ledger.candidate, bars, &bundle, funding, htf_4h);
        let mut f_idx = 0usize;

        for (t, bar) in bars.iter().enumerate() {
            if bar.close_ts_ms <= prev_eval_ts {
                continue;
            }
            step_single_closed_bar(
                ledger,
                &sym,
                bar,
                &signals,
                bars,
                &bundle,
                funding,
                &mut f_idx,
                t,
                None,
            );
        }
    }

    fn evaluate_single_candidate(
        cand: &KlineStrategyCandidate,
        ledger: &mut KlineTrialLedgerState,
        data: (&[OhlcvCandle], &IndicatorBundle, &[HourlyFundingSample], Option<&[OhlcvCandle]>),
        cfg: &ScreeningRunConfig,
        split_ts: i64,
    ) -> (CandidateScreeningResult, KlineTrialLedgerState, Vec<TrialTradeRecord>) {
        let (bars, bundle, funding, htf_4h) = data;
        let sym = cand.symbols.first().cloned().unwrap_or_default();
        let first_open = bars
            .first()
            .map(|c| c.open)
            .unwrap_or(Decimal::ONE)
            .max(dec!(0.00000001));
        let mut obs = BacktestMetricsObserver::new(cfg.initial_capital_usd, split_ts, bars.len(), first_open);
        let signals = compute_strategy_bar_signals(cand, bars, bundle, funding, htf_4h);
        let mut f_idx = 0usize;

        for t in 0..bars.len() {
            step_single_closed_bar(
                ledger,
                &sym,
                &bars[t],
                &signals,
                bars,
                bundle,
                funding,
                &mut f_idx,
                t,
                Some(&mut obs),
            );
        }
        let last_close = bars.last().map(|c| c.close).unwrap_or(Decimal::ONE);
        let oos_bench_ret = if obs.oos_start_bench > Decimal::ZERO {
            ((last_close - obs.oos_start_bench) / obs.oos_start_bench) * dec!(100)
        } else {
            Decimal::ZERO
        };
        let res = finalize_screening_result(cand, ledger, &obs, oos_bench_ret, cfg);
        (res, ledger.clone(), obs.all_closed_trades)
    }

    fn evaluate_pair_candidate(
        cand: &KlineStrategyCandidate,
        candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
        funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
        cfg: &ScreeningRunConfig,
        split_ts: i64,
    ) -> (CandidateScreeningResult, KlineTrialLedgerState, Vec<TrialTradeRecord>) {
        let (lookback, rebalance, side_weight) = match cand.params {
            StrategyParamSpec::CrossSectionalPair {
                lookback_bars,
                rebalance_bars,
                side_weight,
            } => (lookback_bars, rebalance_bars.max(1), side_weight),
            _ => (168, 24, dec!(0.5)),
        };
        let mut ledger = init_ledger_from_run_config(cand, cfg);
        let series_vec = collect_basket_series(cand, candles_by_key);
        let min_len = series_vec.iter().map(|(_, b)| b.len()).min().unwrap_or(0);
        if series_vec.len() < 2 || min_len <= lookback + 2 {
            let obs = BacktestMetricsObserver::new(cfg.initial_capital_usd, split_ts, 0, Decimal::ONE);
            return (finalize_screening_result(cand, &ledger, &obs, Decimal::ZERO, cfg), ledger, Vec::new());
        }
        let first_avg = basket_avg_px(&series_vec, 0, true);
        let mut obs = BacktestMetricsObserver::new(cfg.initial_capital_usd, split_ts, min_len, first_avg);
        let mut f_cursors = vec![0usize; series_vec.len()];
        ledger.last_funding_accrued_ms = series_vec[0].1[lookback].close_ts_ms;
        ledger.bars_processed_count = 0;

        for t in (lookback + 1)..min_len {
            step_pair_closed_bar(
                &mut ledger,
                &series_vec,
                funding_by_symbol,
                &mut f_cursors,
                t,
                lookback,
                rebalance,
                side_weight,
                Some(&mut obs),
            );
        }
        let oos_bench = if obs.oos_start_bench > Decimal::ZERO {
            ((basket_avg_px(&series_vec, min_len - 1, false) - obs.oos_start_bench)
                / obs.oos_start_bench)
                * dec!(100)
        } else {
            Decimal::ZERO
        };
        let res = finalize_screening_result(cand, &ledger, &obs, oos_bench, cfg);
        (res, ledger, obs.all_closed_trades)
    }

    fn evaluate_rotation_candidate(
        cand: &KlineStrategyCandidate,
        candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
        funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
        cfg: &ScreeningRunConfig,
        split_ts: i64,
    ) -> (CandidateScreeningResult, KlineTrialLedgerState, Vec<TrialTradeRecord>) {
        let (lookback, rebalance, floor_pct, alloc_w) = match cand.params {
            StrategyParamSpec::MultiAssetRotation {
                lookback_bars,
                rebalance_bars,
                momentum_floor_pct,
                alloc_weight,
            } => (
                lookback_bars,
                rebalance_bars.max(1),
                momentum_floor_pct.to_f64().unwrap_or(0.0),
                alloc_weight,
            ),
            _ => (168, 24, 0.0, dec!(0.85)),
        };
        let mut ledger = init_ledger_from_run_config(cand, cfg);
        let series_vec = collect_basket_series(cand, candles_by_key);
        let min_len = series_vec.iter().map(|(_, b)| b.len()).min().unwrap_or(0);
        if series_vec.len() < 2 || min_len <= lookback + 2 {
            let obs = BacktestMetricsObserver::new(cfg.initial_capital_usd, split_ts, 0, Decimal::ONE);
            return (finalize_screening_result(cand, &ledger, &obs, Decimal::ZERO, cfg), ledger, Vec::new());
        }
        let first_avg = basket_avg_px(&series_vec, 0, true);
        let mut obs = BacktestMetricsObserver::new(cfg.initial_capital_usd, split_ts, min_len, first_avg);
        let mut f_cursors = vec![0usize; series_vec.len()];
        ledger.last_funding_accrued_ms = series_vec[0].1[lookback].close_ts_ms;
        ledger.bars_processed_count = 0;

        for t in (lookback + 1)..min_len {
            step_rotation_closed_bar(
                &mut ledger,
                &series_vec,
                funding_by_symbol,
                &mut f_cursors,
                t,
                lookback,
                rebalance,
                floor_pct,
                alloc_w,
                Some(&mut obs),
            );
        }
        let oos_bench = if obs.oos_start_bench > Decimal::ZERO {
            ((basket_avg_px(&series_vec, min_len - 1, false) - obs.oos_start_bench)
                / obs.oos_start_bench)
                * dec!(100)
        } else {
            Decimal::ZERO
        };
        let res = finalize_screening_result(cand, &ledger, &obs, oos_bench, cfg);
        (res, ledger, obs.all_closed_trades)
    }
}

fn init_ledger_from_run_config(
    cand: &KlineStrategyCandidate,
    cfg: &ScreeningRunConfig,
) -> KlineTrialLedgerState {
    let mut ledger = KlineTrialLedgerState::new_paper_ledger(
        cand.clone(),
        "preliminary_research_only",
        cfg.venue,
        0,
    );
    ledger.initial_capital_usd = cfg.initial_capital_usd;
    ledger.equity_usd = cfg.initial_capital_usd;
    ledger.peak_equity_usd = cfg.initial_capital_usd;
    ledger.taker_fee_bps = cfg.taker_fee_bps;
    ledger.maker_fee_bps = cfg.maker_fee_bps;
    ledger.slippage_bps = cfg.slippage_bps;
    ledger.min_notional_usd = cfg.min_notional_usd;
    ledger.max_drawdown_circuit_breaker_pct = cfg.max_drawdown_circuit_breaker_pct;
    ledger.last_funding_accrued_ms = 0;
    ledger.enforce_paper_cost_floors();
    ledger
}

fn apply_signal_decision_to_pending(
    ledger: &mut KlineTrialLedgerState,
    cur_dir: i8,
    decision: &BarSignalDecision,
) {
    if decision.force_exit && cur_dir != 0 {
        ledger.pending_exit = true;
    }
    if decision.entry_dir != 0 && decision.entry_dir != cur_dir {
        ledger.pending_entry = Some(PendingTrialEntry {
            entry_dir: decision.entry_dir,
            leverage_frac: decision.leverage_frac,
            stop_price: decision.stop_price,
            take_profit_price: decision.take_profit_price,
            trailing_atr_mult: decision.trailing_atr_mult,
            atr_val: decision.atr_val,
        });
    }
}

fn ledger_mtm_equity_at_prices(
    ledger: &KlineTrialLedgerState,
    px_map: &HashMap<String, Decimal>,
) -> Decimal {
    let unreal = ledger
        .positions
        .iter()
        .map(|pos| {
            let px = px_map.get(&pos.symbol).copied().unwrap_or(pos.last_price);
            ((px - pos.entry_price) * pos.quantity * Decimal::from(pos.direction)).round_dp(8)
        })
        .fold(Decimal::ZERO, |acc, v| acc + v)
        .round_dp(8);
    (ledger.initial_capital_usd + ledger.realized_pnl_usd - ledger.fees_paid_usd
        + ledger.funding_net_usd
        + unreal)
        .max(Decimal::ZERO)
        .round_dp(8)
}

fn enforce_trial_drawdown_circuit_breaker(
    ledger: &mut KlineTrialLedgerState,
    close_px_map: &HashMap<String, Decimal>,
    ts_ms: i64,
    mut obs: Option<&mut BacktestMetricsObserver>,
) -> bool {
    if !ledger.enabled
        || ledger.circuit_broken
        || ledger.current_drawdown_pct < ledger.max_drawdown_circuit_breaker_pct
    {
        return false;
    }
    let reason = format!(
        "回撤达 {:.2}% >= {:.2}% 自动强平并熔断",
        ledger.current_drawdown_pct, ledger.max_drawdown_circuit_breaker_pct
    );
    force_flatten_trial_with_sink(ledger, close_px_map, ts_ms, &reason, obs.as_deref_mut());
    ledger.pending_exit = false;
    ledger.pending_entry = None;
    ledger.pending_pair_rebalance = None;
    ledger.pending_rotation_target = None;
    ledger.circuit_broken = true;
    ledger.enabled = false;
    ledger.circuit_break_reason = Some(format!(
        "最大回撤触发硬熔断 ({:.2}% >= {:.2}%)",
        ledger.current_drawdown_pct, ledger.max_drawdown_circuit_breaker_pct
    ));
    ledger.circuit_broken_at_ms = Some(ts_ms);
    true
}

#[allow(clippy::too_many_arguments)]
fn step_single_closed_bar(
    ledger: &mut KlineTrialLedgerState,
    sym: &str,
    bar: &OhlcvCandle,
    signals: &super::signals::PrecomputedSignals,
    bars: &[OhlcvCandle],
    bundle: &IndicatorBundle,
    funding: &[HourlyFundingSample],
    f_idx: &mut usize,
    t: usize,
    mut obs: Option<&mut BacktestMetricsObserver>,
) {
    let open_px_map = HashMap::from([(sym.to_string(), bar.open)]);
    if let Some(o) = obs.as_deref_mut() {
        o.on_bar_open(ledger, bar.close_ts_ms, &open_px_map, bar.open);
    }

    if ledger.enabled && !ledger.circuit_broken {
        let slip_frac = ledger.slippage_bps / BPS_DIVISOR;
        // 1. t 开盘执行 t-1 收盘挂起的平仓 / 反手 / 开仓意图
        if ledger.pending_exit {
            force_flatten_trial_with_sink(
                ledger,
                &open_px_map,
                bar.open_ts_ms,
                "策略信号平仓",
                obs.as_deref_mut(),
            );
            ledger.pending_exit = false;
        }
        if let Some(pe) = ledger.pending_entry.take() {
            let cur_dir = ledger.positions.first().map(|p| p.direction).unwrap_or(0);
            if cur_dir != 0 && cur_dir != pe.entry_dir {
                force_flatten_trial_with_sink(
                    ledger,
                    &open_px_map,
                    bar.open_ts_ms,
                    "策略反手平仓",
                    obs.as_deref_mut(),
                );
            }
            if ledger.positions.is_empty() && !ledger.pause_new_orders {
                let entry_px = adverse_fill_px(bar.open, pe.entry_dir, slip_frac);
                let dec = BarSignalDecision {
                    entry_dir: pe.entry_dir,
                    force_exit: false,
                    leverage_frac: pe.leverage_frac,
                    stop_price: pe.stop_price,
                    take_profit_price: pe.take_profit_price,
                    trailing_atr_mult: pe.trailing_atr_mult,
                    atr_val: pe.atr_val,
                    indicator_summary: String::new(),
                };
                open_trial_virtual_position(
                    ledger,
                    sym,
                    entry_px,
                    &dec,
                    (bar.open_ts_ms, bar.open_ts_ms),
                );
            }
        }
        // 2. 盘中 OHLC 顺序执行 SL -> Ladder(Maker) -> Trailing -> TP
        resolve_trial_intrabar_on_closed_bar(ledger, sym, bar, obs.as_deref_mut());
        // 3. 结算该根 K 线区间 (open_ts, close_ts] 内资金费率
        while *f_idx < funding.len() && funding[*f_idx].timestamp_ms <= bar.close_ts_ms {
            if funding[*f_idx].timestamp_ms > bar.open_ts_ms
                && funding[*f_idx].timestamp_ms > ledger.last_funding_accrued_ms
            {
                if let Some(pos) = ledger.positions.first() {
                    let notional = pos.quantity * bar.close;
                    let cf =
                        -(notional * funding[*f_idx].hourly_rate * Decimal::from(pos.direction));
                    ledger.funding_net_usd += cf.round_dp(8);
                }
            }
            *f_idx += 1;
        }
        ledger.last_funding_accrued_ms = ledger.last_funding_accrued_ms.max(bar.close_ts_ms);
        // 4. 收盘价计算 t 根信号并挂起至 t+1 开盘执行
        let cur_dir_after = ledger.positions.first().map(|p| p.direction).unwrap_or(0);
        let eval =
            evaluate_signal_at_bar(&ledger.candidate.params, signals, bars, bundle, t, cur_dir_after);
        ledger.latest_indicator_summary = eval.indicator_summary.clone();
        apply_signal_decision_to_pending(ledger, cur_dir_after, &eval);
        // 5. 收盘价 MTM 权益刷新与回撤硬熔断检查
        let close_px_map = HashMap::from([(sym.to_string(), bar.close)]);
        for pos in &mut ledger.positions {
            pos.last_price = bar.close;
            pos.unrealized_pnl_usd =
                ((bar.close - pos.entry_price) * pos.quantity * Decimal::from(pos.direction))
                    .round_dp(8);
        }
        ledger.recompute_equity_and_drawdown();
        enforce_trial_drawdown_circuit_breaker(ledger, &close_px_map, bar.close_ts_ms, obs.as_deref_mut());
    }

    ledger.last_evaluated_bar_close_ms = bar.close_ts_ms;
    ledger.bars_processed_count = ledger.bars_processed_count.saturating_add(1);
    if let Some(o) = obs {
        o.on_bar_close(ledger, t, bar.close_ts_ms, bar.close);
    }
}

#[allow(clippy::too_many_arguments)]
fn step_pair_closed_bar(
    ledger: &mut KlineTrialLedgerState,
    series_vec: &[(&str, &[OhlcvCandle])],
    funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
    f_cursors: &mut [usize],
    t: usize,
    lookback: usize,
    rebalance: usize,
    side_weight: Decimal,
    mut obs: Option<&mut BacktestMetricsObserver>,
) {
    let open_ts = series_vec[0].1[t].open_ts_ms;
    let close_ts = series_vec[0].1[t].close_ts_ms;
    let mut open_px_map = HashMap::with_capacity(series_vec.len());
    let mut close_px_map = HashMap::with_capacity(series_vec.len());
    for (sym, bars) in series_vec {
        open_px_map.insert((*sym).to_string(), bars[t].open);
        close_px_map.insert((*sym).to_string(), bars[t].close);
    }
    if let Some(o) = obs.as_deref_mut() {
        let bench_open = basket_avg_px(series_vec, t, true);
        o.on_bar_open(ledger, close_ts, &open_px_map, bench_open);
    }

    if ledger.enabled && !ledger.circuit_broken {
        let slip_frac = ledger.slippage_bps / BPS_DIVISOR;
        // 1. t 开盘执行挂起的配对强弱调仓（平旧双腿 + 开新双腿）
        if let Some((long_sym, short_sym)) = ledger.pending_pair_rebalance.take() {
            force_flatten_trial_with_sink(
                ledger,
                &open_px_map,
                open_ts,
                "定期强弱调仓",
                obs.as_deref_mut(),
            );
            let leg_notional = (ledger.equity_usd * side_weight).max(Decimal::ZERO);
            if !ledger.pause_new_orders
                && leg_notional >= ledger.min_notional_usd
                && long_sym != short_sym
            {
                for (sym, dir) in [(&long_sym, 1i8), (&short_sym, -1i8)] {
                    if let Some(&open_px) = open_px_map.get(sym) {
                        let px = adverse_fill_px(open_px, dir, slip_frac);
                        let mut dec = BarSignalDecision::flat(String::new());
                        dec.entry_dir = dir;
                        dec.leverage_frac = side_weight;
                        open_trial_virtual_position(ledger, sym, px, &dec, (open_ts, open_ts));
                    }
                }
            }
        }
        // 2. 结算 (open_ts, close_ts] 内各持仓腿资金费率（按 bar.close 计价，8 位小数）
        accrue_basket_funding(ledger, series_vec, funding_by_symbol, f_cursors, t, close_ts);
        // 3. 收盘价计算调仓周期排名并挂起至 t+1 开盘执行
        let scored = rank_basket_momentum(series_vec, t, lookback);
        ledger.latest_indicator_summary = format!(
            "强 {} ({:+.2}%) / 弱 {} ({:+.2}%)",
            series_vec[scored[0].0].0.replace("/USDT", ""),
            scored[0].1,
            series_vec[scored[scored.len() - 1].0].0.replace("/USDT", ""),
            scored[scored.len() - 1].1
        );
        let seq = ledger.bars_processed_count;
        if seq % rebalance == 0 {
            ledger.pending_pair_rebalance = Some((
                series_vec[scored[0].0].0.to_string(),
                series_vec[scored[scored.len() - 1].0].0.to_string(),
            ));
        }
        // 4. 收盘价 MTM 与回撤硬熔断
        for pos in &mut ledger.positions {
            if let Some(&px) = close_px_map.get(&pos.symbol) {
                pos.last_price = px;
                pos.unrealized_pnl_usd =
                    ((px - pos.entry_price) * pos.quantity * Decimal::from(pos.direction))
                        .round_dp(8);
            }
        }
        ledger.recompute_equity_and_drawdown();
        enforce_trial_drawdown_circuit_breaker(ledger, &close_px_map, close_ts, obs.as_deref_mut());
    }

    ledger.last_evaluated_bar_close_ms = close_ts;
    ledger.bars_processed_count = ledger.bars_processed_count.saturating_add(1);
    if let Some(o) = obs {
        let bench_close = basket_avg_px(series_vec, t, false);
        o.on_bar_close(ledger, t, close_ts, bench_close);
    }
}

#[allow(clippy::too_many_arguments)]
fn step_rotation_closed_bar(
    ledger: &mut KlineTrialLedgerState,
    series_vec: &[(&str, &[OhlcvCandle])],
    funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
    f_cursors: &mut [usize],
    t: usize,
    lookback: usize,
    rebalance: usize,
    floor_pct: f64,
    alloc_w: Decimal,
    mut obs: Option<&mut BacktestMetricsObserver>,
) {
    let open_ts = series_vec[0].1[t].open_ts_ms;
    let close_ts = series_vec[0].1[t].close_ts_ms;
    let mut open_px_map = HashMap::with_capacity(series_vec.len());
    let mut close_px_map = HashMap::with_capacity(series_vec.len());
    for (sym, bars) in series_vec {
        open_px_map.insert((*sym).to_string(), bars[t].open);
        close_px_map.insert((*sym).to_string(), bars[t].close);
    }
    if let Some(o) = obs.as_deref_mut() {
        let bench_open = basket_avg_px(series_vec, t, true);
        o.on_bar_open(ledger, close_ts, &open_px_map, bench_open);
    }

    if ledger.enabled && !ledger.circuit_broken {
        let slip_frac = ledger.slippage_bps / BPS_DIVISOR;
        // 1. t 开盘执行挂起的多币种轮动目标
        if let Some(pending_target) = ledger.pending_rotation_target.take() {
            if ledger.positions.first().map(|p| &p.symbol) != pending_target.as_ref() {
                force_flatten_trial_with_sink(
                    ledger,
                    &open_px_map,
                    open_ts,
                    "多币种动态轮动调仓",
                    obs.as_deref_mut(),
                );
                if !ledger.pause_new_orders {
                    if let Some(sym) = pending_target {
                        if let Some(&open_px) = open_px_map.get(&sym) {
                            let px = adverse_fill_px(open_px, 1, slip_frac);
                            let mut dec = BarSignalDecision::flat(String::new());
                            dec.entry_dir = 1;
                            dec.leverage_frac = alloc_w;
                            open_trial_virtual_position(ledger, &sym, px, &dec, (open_ts, open_ts));
                        }
                    }
                }
            }
        }
        // 2. 结算资金费率（按 bar.close 计价，8 位小数）
        accrue_basket_funding(ledger, series_vec, funding_by_symbol, f_cursors, t, close_ts);
        // 3. 收盘价计算轮动领涨标的并挂起至 t+1 开盘执行
        let scored = rank_basket_momentum(series_vec, t, lookback);
        let top_sym = series_vec[scored[0].0].0;
        ledger.latest_indicator_summary =
            format!("轮动领涨 {} ({:+.2}%)", top_sym.replace("/USDT", ""), scored[0].1);
        let seq = ledger.bars_processed_count;
        if seq % rebalance == 0 {
            let target_sym = if scored[0].1 >= floor_pct {
                Some(top_sym.to_string())
            } else {
                None
            };
            ledger.pending_rotation_target = Some(target_sym);
        }
        // 4. 收盘价 MTM 与回撤硬熔断
        for pos in &mut ledger.positions {
            if let Some(&px) = close_px_map.get(&pos.symbol) {
                pos.last_price = px;
                pos.unrealized_pnl_usd =
                    ((px - pos.entry_price) * pos.quantity * Decimal::from(pos.direction))
                        .round_dp(8);
            }
        }
        ledger.recompute_equity_and_drawdown();
        enforce_trial_drawdown_circuit_breaker(ledger, &close_px_map, close_ts, obs.as_deref_mut());
    }

    ledger.last_evaluated_bar_close_ms = close_ts;
    ledger.bars_processed_count = ledger.bars_processed_count.saturating_add(1);
    if let Some(o) = obs {
        let bench_close = basket_avg_px(series_vec, t, false);
        o.on_bar_close(ledger, t, close_ts, bench_close);
    }
}

fn accrue_basket_funding(
    ledger: &mut KlineTrialLedgerState,
    series_vec: &[(&str, &[OhlcvCandle])],
    funding_by_symbol: &HashMap<String, Vec<HourlyFundingSample>>,
    f_cursors: &mut [usize],
    t: usize,
    close_ts: i64,
) {
    for (i, (sym, bars)) in series_vec.iter().enumerate() {
        let Some(pos) = ledger.positions.iter().find(|p| p.symbol == *sym) else {
            continue;
        };
        let qty = pos.quantity;
        let dir = Decimal::from(pos.direction);
        let Some(f_list) = funding_by_symbol.get(*sym) else {
            continue;
        };
        while f_cursors[i] < f_list.len() && f_list[f_cursors[i]].timestamp_ms <= close_ts {
            let s = &f_list[f_cursors[i]];
            if s.timestamp_ms > bars[t].open_ts_ms && s.timestamp_ms > ledger.last_funding_accrued_ms
            {
                let cf = -(qty * bars[t].close * s.hourly_rate * dir);
                ledger.funding_net_usd += cf.round_dp(8);
            }
            f_cursors[i] += 1;
        }
    }
    ledger.last_funding_accrued_ms = ledger.last_funding_accrued_ms.max(close_ts);
}

fn step_pair_forward_trial(ledger: &mut KlineTrialLedgerState, ctx: &ForwardTrialMarketContext<'_>) {
    let (lookback, rebalance, side_weight) = match ledger.candidate.params {
        StrategyParamSpec::CrossSectionalPair {
            lookback_bars,
            rebalance_bars,
            side_weight,
        } => (lookback_bars, rebalance_bars.max(1), side_weight),
        _ => (168, 24, dec!(0.5)),
    };
    let symbols = ledger.symbols.clone();
    let series_vec = collect_basket_series_by_symbols(&symbols, ledger.timeframe, ctx.candles_by_key);
    let min_len = series_vec.iter().map(|(_, b)| b.len()).min().unwrap_or(0);
    if series_vec.len() < 2 || min_len == 0 {
        return;
    }
    ledger.last_synced_at_ms = ctx.now_ms;
    if min_len <= lookback + 1 {
        let last_ts = series_vec[0].1[min_len - 1].close_ts_ms;
        ledger.last_evaluated_bar_close_ms = last_ts;
        ledger.last_funding_accrued_ms = last_ts;
        ledger.latest_indicator_summary = format!("回看 {lookback}h 数据预热中 ({min_len}/{})", lookback + 2);
        return;
    }
    let prev_eval_ts = ledger.last_evaluated_bar_close_ms;
    let latest_close_ts = series_vec[0].1[min_len - 1].close_ts_ms;
    if prev_eval_ts > 0 && latest_close_ts <= prev_eval_ts {
        return;
    }
    let start_t = if prev_eval_ts == 0 {
        // 实盘/模拟盘在历史样本已完整时新部署，仅锚定最新闭合 bar 不回填历史。
        let last_t = min_len - 1;
        ledger.last_funding_accrued_ms = series_vec[0].1[last_t.saturating_sub(1)].close_ts_ms;
        last_t
    } else {
        lookback + 1
    };
    let mut f_cursors = vec![0usize; series_vec.len()];
    for t in start_t..min_len {
        let ts = series_vec[0].1[t].close_ts_ms;
        if prev_eval_ts > 0 && ts <= prev_eval_ts {
            continue;
        }
        step_pair_closed_bar(
            ledger,
            &series_vec,
            ctx.funding_by_symbol,
            &mut f_cursors,
            t,
            lookback,
            rebalance,
            side_weight,
            None,
        );
    }
}

fn step_rotation_forward_trial(
    ledger: &mut KlineTrialLedgerState,
    ctx: &ForwardTrialMarketContext<'_>,
) {
    let (lookback, rebalance, floor_pct, alloc_w) = match ledger.candidate.params {
        StrategyParamSpec::MultiAssetRotation {
            lookback_bars,
            rebalance_bars,
            momentum_floor_pct,
            alloc_weight,
        } => (
            lookback_bars,
            rebalance_bars.max(1),
            momentum_floor_pct.to_f64().unwrap_or(0.0),
            alloc_weight,
        ),
        _ => (168, 24, 0.0, dec!(0.85)),
    };
    let symbols = ledger.symbols.clone();
    let series_vec = collect_basket_series_by_symbols(&symbols, ledger.timeframe, ctx.candles_by_key);
    let min_len = series_vec.iter().map(|(_, b)| b.len()).min().unwrap_or(0);
    if series_vec.len() < 2 || min_len == 0 {
        return;
    }
    ledger.last_synced_at_ms = ctx.now_ms;
    if min_len <= lookback + 1 {
        let last_ts = series_vec[0].1[min_len - 1].close_ts_ms;
        ledger.last_evaluated_bar_close_ms = last_ts;
        ledger.last_funding_accrued_ms = last_ts;
        ledger.latest_indicator_summary = format!("回看 {lookback}h 数据预热中 ({min_len}/{})", lookback + 2);
        return;
    }
    let prev_eval_ts = ledger.last_evaluated_bar_close_ms;
    let latest_close_ts = series_vec[0].1[min_len - 1].close_ts_ms;
    if prev_eval_ts > 0 && latest_close_ts <= prev_eval_ts {
        return;
    }
    let start_t = if prev_eval_ts == 0 {
        let last_t = min_len - 1;
        ledger.last_funding_accrued_ms = series_vec[0].1[last_t.saturating_sub(1)].close_ts_ms;
        last_t
    } else {
        lookback + 1
    };
    let mut f_cursors = vec![0usize; series_vec.len()];
    for t in start_t..min_len {
        let ts = series_vec[0].1[t].close_ts_ms;
        if prev_eval_ts > 0 && ts <= prev_eval_ts {
            continue;
        }
        step_rotation_closed_bar(
            ledger,
            &series_vec,
            ctx.funding_by_symbol,
            &mut f_cursors,
            t,
            lookback,
            rebalance,
            floor_pct,
            alloc_w,
            None,
        );
    }
}

fn collect_basket_series<'a>(
    cand: &KlineStrategyCandidate,
    candles_by_key: &'a HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
) -> Vec<(&'a str, &'a [OhlcvCandle])> {
    collect_basket_series_by_symbols(&cand.symbols, cand.timeframe, candles_by_key)
}

fn collect_basket_series_by_symbols<'a>(
    symbols: &[String],
    timeframe: KlineTimeframe,
    candles_by_key: &'a HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
) -> Vec<(&'a str, &'a [OhlcvCandle])> {
    let mut out = Vec::new();
    for sym in symbols {
        if let Some((k, v)) = candles_by_key.get_key_value(&(sym.clone(), timeframe)) {
            out.push((k.0.as_str(), v.as_slice()));
        }
    }
    out
}

fn basket_avg_px(series_vec: &[(&str, &[OhlcvCandle])], t: usize, use_open: bool) -> Decimal {
    if series_vec.is_empty() {
        return Decimal::ONE;
    }
    let sum: Decimal = series_vec
        .iter()
        .map(|(_, b)| if use_open { b[t].open } else { b[t].close })
        .sum();
    sum / Decimal::from(series_vec.len() as u64)
}

fn rank_basket_momentum(
    series_vec: &[(&str, &[OhlcvCandle])],
    t: usize,
    lookback: usize,
) -> Vec<(usize, f64)> {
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

fn finalize_screening_result(
    cand: &KlineStrategyCandidate,
    ledger: &KlineTrialLedgerState,
    obs: &BacktestMetricsObserver,
    oos_bench_ret: Decimal,
    cfg: &ScreeningRunConfig,
) -> CandidateScreeningResult {
    let final_eq = ledger.equity_usd;
    let is_ret = if cfg.initial_capital_usd > Decimal::ZERO {
        ((obs.oos_start_equity - cfg.initial_capital_usd) / cfg.initial_capital_usd) * dec!(100)
    } else {
        Decimal::ZERO
    };
    let oos_ret = if obs.oos_start_equity > Decimal::ZERO {
        ((final_eq - obs.oos_start_equity) / obs.oos_start_equity) * dec!(100)
    } else {
        Decimal::ZERO
    };
    let oos_sharpe = compute_annualized_sharpe(&obs.oos_bar_returns, cand.timeframe.bars_per_year());
    let win_share = if obs.oos_gross_wins > Decimal::ZERO {
        Some(((obs.oos_max_win / obs.oos_gross_wins) * dec!(100)).round_dp(2))
    } else {
        None
    };
    let full_trades = ledger.trades_count as usize;
    let g = &cfg.gates;
    let g1 = oos_ret > Decimal::ZERO;
    let g2 = obs.oos_max_dd_pct <= g.max_oos_drawdown_pct && obs.full_max_dd_pct <= g.max_full_drawdown_pct;
    let g3 = full_trades >= g.min_full_trades && obs.oos_trades >= g.min_oos_trades;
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
        oos_max_drawdown_pct: obs.oos_max_dd_pct.round_dp(2),
        full_max_drawdown_pct: obs.full_max_dd_pct.round_dp(2),
        full_trades,
        oos_trades: obs.oos_trades,
        oos_max_single_win_share_pct: win_share,
        gate_results,
        gates_passed,
        passed_first_four: g1 && g2 && g3 && g4,
        passed_all_six: gates_passed == 6,
        total_fees_usd: ledger.fees_paid_usd.round_dp(4),
        funding_net_usd: ledger.funding_net_usd.round_dp(4),
        equity_curve: obs.curve.clone(),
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
        let median = |vals: &[Decimal]| {
            if vals.is_empty() {
                Decimal::ZERO
            } else {
                vals[vals.len() / 2]
            }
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
    out.sort_by(|a, b| {
        b.median_oos_return_pct
            .cmp(&a.median_oos_return_pct)
            .then_with(|| b.median_is_return_pct.cmp(&a.median_is_return_pct))
            .then_with(|| b.passed_all_six.cmp(&a.passed_all_six))
            .then_with(|| b.passed_first_four.cmp(&a.passed_first_four))
            .then_with(|| a.round.cmp(&b.round))
            .then_with(|| a.family.as_key().cmp(b.family.as_key()))
    });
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
    super::signals::dec_from_f64((mean / std) * bars_per_year.sqrt())
}

fn resolve_clamped_is_split_timestamp(
    candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
    requested_split_ms: Option<i64>,
    is_ratio_pct: usize,
) -> i64 {
    let Some(bars) = candles_by_key.values().max_by_key(|v| v.len()) else {
        return requested_split_ms.unwrap_or(0);
    };
    if bars.is_empty() {
        return requested_split_ms.unwrap_or(0);
    }
    let last_idx = bars.len() - 1;
    let default_idx = (bars.len() * is_ratio_pct.clamp(60, 80) / 100).min(last_idx);
    let min_idx = (bars.len() * 60 / 100).min(last_idx);
    let max_idx = (bars.len() * 80 / 100).min(last_idx);
    let min_ts = bars[min_idx].close_ts_ms;
    let max_ts = bars[max_idx].close_ts_ms;
    let fallback = bars[default_idx].close_ts_ms;
    requested_split_ms.unwrap_or(fallback).clamp(min_ts, max_ts)
}

fn estimate_lookback_days(
    candles_by_key: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
) -> u32 {
    let Some(bars) = candles_by_key.values().max_by_key(|v| v.len()) else {
        return 0;
    };
    let (Some(first), Some(last)) = (bars.first(), bars.last()) else {
        return 0;
    };
    (last.close_ts_ms.saturating_sub(first.open_ts_ms).max(0) / 86_400_000) as u32
}

fn resolve_trial_intrabar_on_closed_bar(
    ledger: &mut KlineTrialLedgerState,
    symbol: &str,
    bar: &OhlcvCandle,
    mut obs: Option<&mut BacktestMetricsObserver>,
) {
    let mut keep = Vec::with_capacity(ledger.positions.len());
    for mut pos in std::mem::take(&mut ledger.positions) {
        if pos.symbol != symbol {
            keep.push(pos);
            continue;
        }
        pos.last_price = bar.close;
        // 1. 硬止损优先（SL -> Ladder(Maker) -> Trailing -> TP）
        if let Some(sl) = pos.stop_price {
            let hit_sl =
                (pos.direction > 0 && bar.low <= sl) || (pos.direction < 0 && bar.high >= sl);
            if hit_sl {
                let fill = if pos.direction > 0 {
                    sl.min(bar.open)
                } else {
                    sl.max(bar.open)
                };
                record_closed_trial_trade_with_sink(
                    ledger,
                    pos,
                    fill,
                    bar.close_ts_ms,
                    "硬止损触发",
                    obs.as_deref_mut(),
                );
                continue;
            }
        }
        // 2. 阶梯限价加仓（按 maker_fee_bps 计费）
        if !pos.ladder_pending.is_empty() {
            let mut remaining = Vec::new();
            for (rung_px, rung_qty) in std::mem::take(&mut pos.ladder_pending) {
                let hit = (pos.direction > 0 && bar.low <= rung_px)
                    || (pos.direction < 0 && bar.high >= rung_px);
                if hit && rung_qty > Decimal::ZERO {
                    let new_qty = pos.quantity + rung_qty;
                    pos.entry_price =
                        ((pos.entry_price * pos.quantity) + (rung_px * rung_qty)) / new_qty;
                    pos.quantity = new_qty;
                    pos.notional_usd = (new_qty * pos.entry_price).round_dp(4);
                    pos.ladder_filled_rungs = pos.ladder_filled_rungs.saturating_add(1);
                    ledger.fees_paid_usd +=
                        (rung_px * rung_qty * ledger.maker_fee_bps / BPS_DIVISOR).round_dp(8);
                } else {
                    remaining.push((rung_px, rung_qty));
                }
            }
            pos.ladder_pending = remaining;
        }
        // 3. 移动止损棘轮（按 K 线高低点更新，保持完整 Decimal 精度）
        if let Some(trail_mult) = pos.trailing_atr_mult {
            let unit_atr = if pos.entry_atr > Decimal::ZERO {
                pos.entry_atr
            } else {
                pos.entry_price * dec!(0.01)
            };
            let dist = unit_atr * trail_mult;
            if pos.direction > 0 && bar.high > pos.peak_fav_price {
                pos.peak_fav_price = bar.high;
                let next = (bar.high - dist).max(dec!(0.00000001));
                pos.stop_price = Some(pos.stop_price.map_or(next, |o| o.max(next)));
            } else if pos.direction < 0 && bar.low < pos.peak_fav_price {
                pos.peak_fav_price = bar.low;
                let next = bar.low + dist;
                pos.stop_price = Some(pos.stop_price.map_or(next, |o| o.min(next)));
            }
        }
        // 4. 限价止盈
        if let Some(tp) = pos.take_profit_price {
            let hit_tp =
                (pos.direction > 0 && bar.high >= tp) || (pos.direction < 0 && bar.low <= tp);
            if hit_tp {
                record_closed_trial_trade_with_sink(
                    ledger,
                    pos,
                    tp,
                    bar.close_ts_ms,
                    "限价止盈触发",
                    obs.as_deref_mut(),
                );
                continue;
            }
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
    let total_notional = (ledger.equity_usd * decision.leverage_frac).max(Decimal::ZERO);
    if total_notional < ledger.min_notional_usd || exec_px <= Decimal::ZERO {
        return;
    }
    let (rungs, step_atr) = match ledger.candidate.params {
        StrategyParamSpec::Signal1OscillationLadder {
            ladder_rungs,
            ladder_step_atr,
            ..
        } if ladder_rungs > 1 => (ladder_rungs, ladder_step_atr),
        _ => (1u8, Decimal::ZERO),
    };
    let first_notional = total_notional / Decimal::from(rungs);
    let qty = first_notional / exec_px;
    ledger.fees_paid_usd += (first_notional * ledger.taker_fee_bps / BPS_DIVISOR).round_dp(8);
    let mut ladder_pending = Vec::new();
    if rungs > 1 && decision.atr_val > Decimal::ZERO {
        for i in 1..rungs {
            let offset = step_atr * decision.atr_val * Decimal::from(i);
            let rung_px = if decision.entry_dir > 0 {
                (exec_px - offset).max(dec!(0.00000001))
            } else {
                exec_px + offset
            };
            let rung_qty = first_notional / rung_px;
            ladder_pending.push((rung_px, rung_qty));
        }
    }
    ledger.positions.push(TrialVirtualPosition {
        symbol: symbol.to_string(),
        direction: decision.entry_dir,
        quantity: qty,
        entry_price: exec_px,
        last_price: exec_px,
        notional_usd: first_notional.round_dp(4),
        stop_price: decision.stop_price,
        take_profit_price: decision.take_profit_price,
        trailing_atr_mult: decision.trailing_atr_mult,
        entry_atr: decision.atr_val,
        peak_fav_price: exec_px,
        opened_at_ms: now_ms,
        opened_bar_close_ms: bar_close_ms,
        ladder_filled_rungs: 1,
        ladder_pending,
        unrealized_pnl_usd: Decimal::ZERO,
    });
}

fn force_flatten_trial_with_sink(
    ledger: &mut KlineTrialLedgerState,
    latest_prices: &HashMap<String, Decimal>,
    now_ms: i64,
    reason: &str,
    mut obs: Option<&mut BacktestMetricsObserver>,
) -> usize {
    ledger.enforce_paper_cost_floors();
    let slip_frac = ledger.slippage_bps / BPS_DIVISOR;
    let old_positions = std::mem::take(&mut ledger.positions);
    let closed_count = old_positions.len();
    for pos in old_positions {
        let raw_px = latest_prices
            .get(&pos.symbol)
            .copied()
            .filter(|p| *p > Decimal::ZERO)
            .unwrap_or(pos.last_price);
        let exit_px = adverse_fill_px(raw_px, -pos.direction, slip_frac);
        record_closed_trial_trade_with_sink(ledger, pos, exit_px, now_ms, reason, obs.as_deref_mut());
    }
    ledger.recompute_equity_and_drawdown();
    closed_count
}

fn record_closed_trial_trade_with_sink(
    ledger: &mut KlineTrialLedgerState,
    pos: TrialVirtualPosition,
    exit_px: Decimal,
    now_ms: i64,
    reason: &str,
    obs: Option<&mut BacktestMetricsObserver>,
) {
    let gross = (exit_px - pos.entry_price) * pos.quantity * Decimal::from(pos.direction);
    let exit_fee = (exit_px * pos.quantity * ledger.taker_fee_bps / BPS_DIVISOR).round_dp(8);
    let net = gross - exit_fee;
    ledger.realized_pnl_usd += gross;
    ledger.fees_paid_usd += exit_fee;
    ledger.trades_count += 1;
    if net > Decimal::ZERO {
        ledger.winning_trades_count += 1;
    }
    let rec = TrialTradeRecord {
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
    };
    if let Some(o) = obs {
        o.on_trade_closed(&rec);
    }
    ledger.recent_trades.insert(0, rec);
    ledger.recent_trades.truncate(MAX_RECENT_TRADES);
}

fn adverse_fill_px(base_px: Decimal, dir: i8, slip_frac: Decimal) -> Decimal {
    if dir >= 0 {
        base_px * (Decimal::ONE + slip_frac)
    } else {
        (base_px * (Decimal::ONE - slip_frac)).max(dec!(0.00000001))
    }
}
