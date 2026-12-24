//! 36 家族严格因果信号预计算与单 Bar 决策状态机（Sim-Live 100% 同源）。

use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use super::indicators::{
    adx, atr, bollinger_bands, confirmed_pivot_at, donchian_prev, ema, is_below_rolling_quantile,
    keltner_channel, macd_histogram, macd_lines, roc_pct, rolling_return_vol, rsi, sma, stoch_rsi,
    supertrend, BollingerBands, CandleSeries,
};
use super::indicators_ext::{
    aroon, causal_funding_per_bar, causal_htf_closed_indices, cci, chandelier_exit, cmf, halftrend,
    ichimoku, kama, mfi, obv, parabolic_sar, rolling_prev_minmax, rolling_vwap_bands,
    rolling_zscore, vortex, williams_r, IchimokuLines,
};
use super::models::{
    FundingMomentumMode, HourlyFundingSample, KlineStrategyCandidate, OhlcvCandle, Signal1TpMode,
    StrategyParamSpec,
};

/// 单根已收盘 K 线在某组策略参数下产生的确定性意图。
#[derive(Debug, Clone)]
pub struct BarSignalDecision {
    /// `+1` 开多 / 反手多，`-1` 开空 / 反手空，`0` 无新入场。
    pub entry_dir: i8,
    /// `true` 表示当前仓位应按信号主动平仓。
    pub force_exit: bool,
    /// 建议杠杆仓位比例（`0.1..=1.0`，用于反波动率控仓）。
    pub leverage_frac: Decimal,
    /// 硬止损参考价（基于收盘时刻 `ATR`）。
    pub stop_price: Option<Decimal>,
    /// 限价止盈参考价。
    pub take_profit_price: Option<Decimal>,
    /// 移动止损 ATR 倍数（非空时随有利极值单向棘轮推进）。
    pub trailing_atr_mult: Option<Decimal>,
    /// 信号触发时的 `ATR` 绝对值（用于多档铺单间距与精确移动止损）。
    pub atr_val: Decimal,
    /// 面向监控台展示的中文实时指标摘要。
    pub indicator_summary: String,
}

impl BarSignalDecision {
    pub(crate) fn flat(summary: String) -> Self {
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

/// 预计算的单个单币种多指标缓存（避免同一候选网格反复重算共享指标）。
pub(crate) struct IndicatorBundle {
    pub(crate) series: CandleSeries,
    pub(crate) atr14: Vec<f64>,
    pub(crate) rsi14: Vec<f64>,
    pub(crate) rsi2: Vec<f64>,
    pub(crate) stoch_k: Vec<f64>,
    pub(crate) stoch_d: Vec<f64>,
    pub(crate) adx14: Vec<f64>,
    pub(crate) bb20_2: BollingerBands,
    pub(crate) macd_hist: Vec<f64>,
    pub(crate) vol_sma20: Vec<f64>,
    pub(crate) obv: Vec<f64>,
}

impl IndicatorBundle {
    /// 构建单币种共享基础指标缓存。
    pub(crate) fn build(candles: &[OhlcvCandle]) -> Self {
        let series = CandleSeries::from_candles(candles);
        let atr14 = atr(&series, 14);
        let rsi14 = rsi(&series.close, 14);
        let rsi2 = rsi(&series.close, 2);
        let (stoch_k, stoch_d) = stoch_rsi(&series.close, 14, 14, 3, 3);
        let adx14 = adx(&series, 14);
        let bb20_2 = bollinger_bands(&series.close, 20, 2.0);
        let macd_hist = macd_histogram(&series.close, 12, 26, 9);
        let vol_sma20 = sma(&series.volume, 20);
        let obv = obv(&series);
        Self {
            series,
            atr14,
            rsi14,
            rsi2,
            stoch_k,
            stoch_d,
            adx14,
            bb20_2,
            macd_hist,
            vol_sma20,
            obv,
        }
    }
}

/// 跨候选预计算的策略专属指标向量（全部与 `bars.len()` 对齐）。
pub(crate) enum PrecomputedSignals {
    Ema { fast: Vec<f64>, slow: Vec<f64> },
    Donchian { entry_hi: Vec<f64>, entry_lo: Vec<f64>, exit_hi: Vec<f64>, exit_lo: Vec<f64> },
    RsiBb { rsi: Vec<f64>, bb: BollingerBands },
    AdxSwitch { entry_hi: Vec<f64>, entry_lo: Vec<f64>, exit_hi: Vec<f64>, exit_lo: Vec<f64> },
    FundingMom { funding_ma: Vec<f64>, roc: Vec<f64>, vol: Vec<f64> },
    Squeeze { bb_up: Vec<f64>, bb_lo: Vec<f64>, kc_up: Vec<f64>, kc_lo: Vec<f64> },
    Supertrend { line: Vec<f64>, trend: Vec<i8>, atr: Vec<f64> },
    RangeGrid { hi: Vec<f64>, lo: Vec<f64> },
    Signal2 { st_trend: Vec<i8>, kc_up: Vec<f64>, kc_lo: Vec<f64> },
    FundingExtreme { zscore: Vec<f64>, ma: Vec<f64> },
    Mtf { htf_dir: Vec<i8>, ltf_fast: Vec<f64>, ltf_slow: Vec<f64> },
    VwapBand { vwap: Vec<f64>, upper: Vec<f64>, lower: Vec<f64> },
    Keltner { upper: Vec<f64>, lower: Vec<f64>, mid: Vec<f64> },
    Ichimoku(IchimokuLines),
    MacdAccel { hist: Vec<f64>, macd_line: Vec<f64>, trend: Vec<f64> },
    BbTrend { bb: BollingerBands, trend: Vec<f64> },
    Cci { vals: Vec<f64> },
    WilliamsR { vals: Vec<f64> },
    ObvBreak { obv_hi: Vec<f64>, obv_lo: Vec<f64>, px_hi: Vec<f64>, px_lo: Vec<f64> },
    Turtle { entry_hi: Vec<f64>, entry_lo: Vec<f64>, exit_hi: Vec<f64>, exit_lo: Vec<f64>, atr: Vec<f64> },
    Chandelier { stop: Vec<f64>, trend: Vec<i8>, ema: Vec<f64> },
    ParabolicSar { sar: Vec<f64>, trend: Vec<i8> },
    Kama { line: Vec<f64>, er: Vec<f64> },
    HalfTrend { line: Vec<f64>, trend: Vec<i8> },
    Mfi { vals: Vec<f64> },
    CmfVwap { cmf: Vec<f64>, vwap: Vec<f64> },
    ZScore { z: Vec<f64> },
    Rsi2Pullback { trend: Vec<f64>, exit_ema: Vec<f64> },
    Aroon { up: Vec<f64>, down: Vec<f64> },
    Vortex { vi_p: Vec<f64>, vi_m: Vec<f64> },
    FundingCarry { trend: Vec<f64>, funding_ma: Vec<f64> },
    None,
}

/// 统一反波动率仓位系数（全局 SSOT，限制在 `[min_lev, max_lev]`）。
pub(crate) fn inverse_vol_leverage(
    atr_val: f64,
    close: f64,
    target_atr_pct: Decimal,
    min_lev: Decimal,
    max_lev: Decimal,
) -> Decimal {
    let atr_pct = (atr_val / close.max(1e-9)) * 100.0;
    let raw = target_atr_pct.to_f64().unwrap_or(1.0) / atr_pct.max(0.05);
    dec_from_f64(raw).clamp(min_lev, max_lev)
}

/// 将 `f64` 安全收敛为 8 位小数 `Decimal`（非有限值统一闭合为 `0`）。
pub(crate) fn dec_from_f64(v: f64) -> Decimal {
    if !v.is_finite() {
        return Decimal::ZERO;
    }
    Decimal::from_f64(v).unwrap_or(Decimal::ZERO).round_dp(8)
}

/// 预计算单个候选策略所需的全部辅助指标序列。
pub(crate) fn compute_strategy_bar_signals(
    cand: &KlineStrategyCandidate,
    bars: &[OhlcvCandle],
    bundle: &IndicatorBundle,
    funding: &[HourlyFundingSample],
    htf_4h_bars: Option<&[OhlcvCandle]>,
) -> PrecomputedSignals {
    let close = &bundle.series.close;
    match &cand.params {
        StrategyParamSpec::EmaTrend { fast, slow, .. } => {
            PrecomputedSignals::Ema { fast: ema(close, *fast), slow: ema(close, *slow) }
        }
        StrategyParamSpec::DonchianBreakout { entry_len, exit_len, .. } => {
            let (entry_hi, entry_lo) = donchian_prev(&bundle.series, *entry_len);
            let (exit_hi, exit_lo) = donchian_prev(&bundle.series, *exit_len);
            PrecomputedSignals::Donchian { entry_hi, entry_lo, exit_hi, exit_lo }
        }
        StrategyParamSpec::RsiBollingerRevert { rsi_period, bb_period, bb_std, .. } => {
            PrecomputedSignals::RsiBb { rsi: rsi(close, *rsi_period), bb: bollinger_bands(close, *bb_period, *bb_std) }
        }
        StrategyParamSpec::AdxRegimeSwitch { donchian_entry, donchian_exit, .. } => {
            let (entry_hi, entry_lo) = donchian_prev(&bundle.series, *donchian_entry);
            let (exit_hi, exit_lo) = donchian_prev(&bundle.series, *donchian_exit);
            PrecomputedSignals::AdxSwitch { entry_hi, entry_lo, exit_hi, exit_lo }
        }
        StrategyParamSpec::FundingMomentum(FundingMomentumMode::ExtremeFundingRevert { ma_bars, .. }) => {
            let per_bar = causal_funding_per_bar(bars, funding);
            PrecomputedSignals::FundingMom { funding_ma: sma(&per_bar, *ma_bars), roc: Vec::new(), vol: Vec::new() }
        }
        StrategyParamSpec::FundingMomentum(FundingMomentumMode::RocVolFilter { roc_lookback, vol_window, .. }) => {
            PrecomputedSignals::FundingMom { funding_ma: Vec::new(), roc: roc_pct(close, *roc_lookback), vol: rolling_return_vol(close, *vol_window) }
        }
        StrategyParamSpec::SqueezeBreakout { bb_period, bb_std, kc_period, kc_mult, .. } => {
            let bb = bollinger_bands(close, *bb_period, *bb_std);
            let (kc_up, kc_lo) = keltner_channel(&bundle.series, *kc_period, *kc_mult);
            PrecomputedSignals::Squeeze { bb_up: bb.upper, bb_lo: bb.lower, kc_up, kc_lo }
        }
        StrategyParamSpec::SupertrendAtr { atr_period, multiplier, .. } => {
            let (line, trend) = supertrend(&bundle.series, *atr_period, *multiplier);
            PrecomputedSignals::Supertrend { line, trend, atr: atr(&bundle.series, *atr_period) }
        }
        StrategyParamSpec::RangeGrid { range_bars, .. } => {
            let (hi, lo) = donchian_prev(&bundle.series, *range_bars);
            PrecomputedSignals::RangeGrid { hi, lo }
        }
        StrategyParamSpec::Signal2SqueezeTrend { st_period, st_mult, .. } => {
            let (_, st_trend) = supertrend(&bundle.series, *st_period, *st_mult);
            let (kc_up, kc_lo) = keltner_channel(&bundle.series, 20, 1.5);
            PrecomputedSignals::Signal2 { st_trend, kc_up, kc_lo }
        }
        StrategyParamSpec::Signal1OscillationLadder { .. }
        | StrategyParamSpec::Signal3DivergenceSniper { .. }
        | StrategyParamSpec::CrossSectionalPair { .. }
        | StrategyParamSpec::MultiAssetRotation { .. } => PrecomputedSignals::None,
        other => compute_extended_signals(other, bars, bundle, funding, htf_4h_bars),
    }
}

fn compute_extended_signals(
    params: &StrategyParamSpec,
    bars: &[OhlcvCandle],
    bundle: &IndicatorBundle,
    funding: &[HourlyFundingSample],
    htf_4h_bars: Option<&[OhlcvCandle]>,
) -> PrecomputedSignals {
    let close = &bundle.series.close;
    match params {
        StrategyParamSpec::FundingExtremeRevert { ma_bars, .. } => {
            let per_bar = causal_funding_per_bar(bars, funding);
            let ma = sma(&per_bar, *ma_bars);
            let zscore = rolling_zscore(&per_bar, (*ma_bars).max(24).max(48));
            PrecomputedSignals::FundingExtreme { zscore, ma }
        }
        StrategyParamSpec::MtfResonance4h1h { htf_fast, htf_slow, ltf_fast, ltf_slow, .. } => {
            let htf_src = htf_4h_bars.unwrap_or(&[]);
            let htf_close: Vec<f64> = htf_src.iter().map(|c| c.close.to_f64().unwrap_or(f64::NAN)).collect();
            let hf = ema(&htf_close, *htf_fast);
            let hs = ema(&htf_close, *htf_slow);
            let idx_map = causal_htf_closed_indices(bars, htf_src);
            let htf_dir = idx_map
                .into_iter()
                .map(|opt| {
                    let Some(j) = opt else { return 0i8; };
                    if hf[j].is_finite() && hs[j].is_finite() {
                        if hf[j] > hs[j] { 1 } else if hf[j] < hs[j] { -1 } else { 0 }
                    } else { 0 }
                })
                .collect();
            PrecomputedSignals::Mtf { htf_dir, ltf_fast: ema(close, *ltf_fast), ltf_slow: ema(close, *ltf_slow) }
        }
        StrategyParamSpec::RollingVwapBand { window, band_mult, .. } => {
            let (vwap, upper, lower) = rolling_vwap_bands(&bundle.series, *window, *band_mult);
            PrecomputedSignals::VwapBand { vwap, upper, lower }
        }
        StrategyParamSpec::KeltnerBreakout { kc_period, kc_mult, .. } => {
            let (upper, lower) = keltner_channel(&bundle.series, *kc_period, *kc_mult);
            PrecomputedSignals::Keltner { upper, lower, mid: ema(close, *kc_period) }
        }
        StrategyParamSpec::IchimokuCloud { tenkan, kijun, senkou_b, .. } => {
            PrecomputedSignals::Ichimoku(ichimoku(&bundle.series, *tenkan, *kijun, *senkou_b, *kijun))
        }
        StrategyParamSpec::MacdMomentumAccel { fast, slow, signal, trend_ema, .. } => {
            let (macd_line, _, hist) = macd_lines(close, *fast, *slow, *signal);
            PrecomputedSignals::MacdAccel { hist, macd_line, trend: ema(close, *trend_ema) }
        }
        StrategyParamSpec::BollingerTrendBreakout { bb_period, bb_std, trend_ema, .. } => {
            PrecomputedSignals::BbTrend { bb: bollinger_bands(close, *bb_period, *bb_std), trend: ema(close, *trend_ema) }
        }
        StrategyParamSpec::CciExtremeRevert { cci_period, .. } => {
            PrecomputedSignals::Cci { vals: cci(&bundle.series, *cci_period) }
        }
        StrategyParamSpec::WilliamsRReversal { period, .. } => {
            PrecomputedSignals::WilliamsR { vals: williams_r(&bundle.series, *period) }
        }
        StrategyParamSpec::ObvVolumeBreakout { obv_lookback, price_lookback, .. } => {
            let (obv_hi, obv_lo) = rolling_prev_minmax(&bundle.obv, *obv_lookback);
            let (px_hi, px_lo) = donchian_prev(&bundle.series, *price_lookback);
            PrecomputedSignals::ObvBreak { obv_hi, obv_lo, px_hi, px_lo }
        }
        StrategyParamSpec::TurtleAtrBreakout { entry_len, exit_len, atr_period, .. } => {
            let (entry_hi, entry_lo) = donchian_prev(&bundle.series, *entry_len);
            let (exit_hi, exit_lo) = donchian_prev(&bundle.series, *exit_len);
            PrecomputedSignals::Turtle { entry_hi, entry_lo, exit_hi, exit_lo, atr: atr(&bundle.series, *atr_period) }
        }
        StrategyParamSpec::ChandelierAtrTrail { period, atr_mult, trend_ema } => {
            let (stop, trend) = chandelier_exit(&bundle.series, *period, *atr_mult);
            PrecomputedSignals::Chandelier { stop, trend, ema: ema(close, *trend_ema) }
        }
        StrategyParamSpec::ParabolicSarAdx { af_start, af_step, af_max, .. } => {
            let (sar, trend) = parabolic_sar(&bundle.series, *af_start, *af_step, *af_max);
            PrecomputedSignals::ParabolicSar { sar, trend }
        }
        StrategyParamSpec::KamaAdaptiveTrend { er_period, .. } => {
            let (line, er) = kama(close, *er_period, 2, 30);
            PrecomputedSignals::Kama { line, er }
        }
        StrategyParamSpec::HalfTrendAtr { amplitude, channel_dev, .. } => {
            let (line, trend) = halftrend(&bundle.series, *amplitude, *channel_dev);
            PrecomputedSignals::HalfTrend { line, trend }
        }
        StrategyParamSpec::MfiVolumeRevert { mfi_period, .. } => {
            PrecomputedSignals::Mfi { vals: mfi(&bundle.series, *mfi_period) }
        }
        StrategyParamSpec::CmfVwapTrend { cmf_period, vwap_window, .. } => {
            let cmf_v = cmf(&bundle.series, *cmf_period);
            let (vwap, _, _) = rolling_vwap_bands(&bundle.series, *vwap_window, 2.0);
            PrecomputedSignals::CmfVwap { cmf: cmf_v, vwap }
        }
        StrategyParamSpec::ZScoreMeanRevert { window, .. } => {
            PrecomputedSignals::ZScore { z: rolling_zscore(close, *window) }
        }
        StrategyParamSpec::ConnorsRsi2Pullback { trend_ema, exit_ema, .. } => {
            PrecomputedSignals::Rsi2Pullback { trend: ema(close, *trend_ema), exit_ema: ema(close, *exit_ema) }
        }
        StrategyParamSpec::AroonTrendBreakout { period, .. } => {
            let (up, down) = aroon(&bundle.series, *period);
            PrecomputedSignals::Aroon { up, down }
        }
        StrategyParamSpec::VortexTrendCross { period, .. } => {
            let (vi_p, vi_m) = vortex(&bundle.series, *period);
            PrecomputedSignals::Vortex { vi_p, vi_m }
        }
        StrategyParamSpec::FundingCarryTrend { ma_bars, trend_ema, .. } => {
            let per_bar = causal_funding_per_bar(bars, funding);
            PrecomputedSignals::FundingCarry { trend: ema(close, *trend_ema), funding_ma: sma(&per_bar, *ma_bars) }
        }
        _ => PrecomputedSignals::None,
    }
}

/// 在第 `t` 根已闭合 K 线上计算确定性交易意图（严禁读取 `t+1` 及以后数据）。
pub(crate) fn evaluate_signal_at_bar(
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
    let atr_f = if bundle.atr14[t].is_finite() { bundle.atr14[t] } else { close * 0.01 };
    let atr_d = dec_from_f64(atr_f);
    let close_d = bars[t].close;

    match (params, sig) {
        (StrategyParamSpec::SupertrendAtr { .. }, PrecomputedSignals::Supertrend { .. })
        | (StrategyParamSpec::Signal1OscillationLadder { .. }, _)
        | (StrategyParamSpec::EmaTrend { .. }, PrecomputedSignals::Ema { .. })
        | (StrategyParamSpec::DonchianBreakout { .. }, PrecomputedSignals::Donchian { .. })
        | (StrategyParamSpec::RsiBollingerRevert { .. }, PrecomputedSignals::RsiBb { .. })
        | (StrategyParamSpec::AdxRegimeSwitch { .. }, PrecomputedSignals::AdxSwitch { .. })
        | (StrategyParamSpec::FundingMomentum(_), PrecomputedSignals::FundingMom { .. })
        | (StrategyParamSpec::SqueezeBreakout { .. }, PrecomputedSignals::Squeeze { .. })
        | (StrategyParamSpec::RangeGrid { .. }, PrecomputedSignals::RangeGrid { .. })
        | (StrategyParamSpec::Signal2SqueezeTrend { .. }, PrecomputedSignals::Signal2 { .. })
        | (StrategyParamSpec::Signal3DivergenceSniper { .. }, _) => {
            eval_core_r1_r3(params, sig, bundle, t, pos_dir, (close, close_d, atr_f, atr_d))
        }
        _ => eval_extended_r4_r5(params, sig, bundle, t, pos_dir, (close, close_d, atr_f, atr_d)),
    }
}

fn eval_core_r1_r3(
    params: &StrategyParamSpec,
    sig: &PrecomputedSignals,
    bundle: &IndicatorBundle,
    t: usize,
    pos_dir: i8,
    px: (f64, Decimal, f64, Decimal),
) -> BarSignalDecision {
    let (close, close_d, atr_f, atr_d) = px;
    match (params, sig) {
        (StrategyParamSpec::SupertrendAtr { target_atr_pct, min_lev, max_lev, sl_atr, .. }, PrecomputedSignals::Supertrend { line, trend, atr }) => {
            let (tr_now, tr_prev) = (trend[t], trend[t - 1]);
            let a_now = if atr[t].is_finite() { atr[t] } else { atr_f };
            let lev = inverse_vol_leverage(a_now, close, *target_atr_pct, *min_lev, *max_lev);
            let mut out = BarSignalDecision::flat(format!("ST={} ({:.2}) · 目标仓位 {:.2}x", if tr_now > 0 { "多" } else { "空" }, line[t], lev));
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
        (StrategyParamSpec::Signal1OscillationLadder { oversold, overbought, touch_lookback, adx_max, tp_mode, sl_atr, .. }, _) => {
            let (adx_v, k_now, k_prev, d_now, d_prev) = (bundle.adx14[t], bundle.stoch_k[t], bundle.stoch_k[t - 1], bundle.stoch_d[t], bundle.stoch_d[t - 1]);
            let (mid, up, lo) = (bundle.bb20_2.mid[t], bundle.bb20_2.upper[t], bundle.bb20_2.lower[t]);
            if ![adx_v, k_now, k_prev, d_now, d_prev, mid, up, lo].iter().all(|v| v.is_finite()) {
                return BarSignalDecision::flat("BB/StochRSI/ADX 预热中".to_string());
            }
            let lb_start = t.saturating_sub(touch_lookback.saturating_sub(1));
            let touched_lo = (lb_start..=t).any(|i| bundle.series.low[i] <= bundle.bb20_2.lower[i]);
            let touched_hi = (lb_start..=t).any(|i| bundle.series.high[i] >= bundle.bb20_2.upper[i]);
            let mut out = BarSignalDecision::flat(format!("BB[{lo:.1}/{up:.1}] · K={k_now:.1} D={d_now:.1} · ADX={adx_v:.1}"));
            out.atr_val = atr_d;
            let hit_long_tp = pos_dir == 1
                && ((close >= mid && matches!(tp_mode, Signal1TpMode::Mid)) || close >= up);
            let hit_short_tp = pos_dir == -1
                && ((close <= mid && matches!(tp_mode, Signal1TpMode::Mid)) || close <= lo);
            if hit_long_tp || hit_short_tp {
                out.force_exit = true;
            }
            if adx_v < *adx_max {
                if touched_lo && k_prev <= d_prev && k_now > d_now && k_now < *oversold {
                    out.entry_dir = 1;
                    out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001)));
                    out.take_profit_price = Some(dec_from_f64(if matches!(tp_mode, Signal1TpMode::Mid) { mid } else { up }));
                } else if touched_hi && k_prev >= d_prev && k_now < d_now && k_now > *overbought {
                    out.entry_dir = -1;
                    out.stop_price = Some(close_d + *sl_atr * atr_d);
                    out.take_profit_price = Some(dec_from_f64(if matches!(tp_mode, Signal1TpMode::Mid) { mid } else { lo }));
                }
            }
            out
        }
        (StrategyParamSpec::EmaTrend { sl_atr, .. }, PrecomputedSignals::Ema { fast, slow }) => {
            let (fn_, fp, sn, sp) = (fast[t], fast[t - 1], slow[t], slow[t - 1]);
            if ![fn_, fp, sn, sp].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("EMA 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("EMA 快={fn_:.2} / 慢={sn:.2}"));
            out.atr_val = atr_d;
            if fp <= sp && fn_ > sn { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
            else if fp >= sp && fn_ < sn { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            out
        }
        (StrategyParamSpec::DonchianBreakout { trailing_sl_atr, .. }, PrecomputedSignals::Donchian { entry_hi, entry_lo, exit_hi, exit_lo }) => {
            let (eh, el, xh, xl) = (entry_hi[t], entry_lo[t], exit_hi[t], exit_lo[t]);
            if ![eh, el, xh, xl].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("Donchian 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("Donchian [{el:.2}, {eh:.2}]"));
            out.atr_val = atr_d;
            out.trailing_atr_mult = Some(*trailing_sl_atr);
            if (pos_dir == 1 && close < xl) || (pos_dir == -1 && close > xh) { out.force_exit = true; }
            if close > eh { out.entry_dir = 1; out.stop_price = Some((close_d - *trailing_sl_atr * atr_d).max(dec!(0.00000001))); }
            else if close < el { out.entry_dir = -1; out.stop_price = Some(close_d + *trailing_sl_atr * atr_d); }
            out
        }
        (StrategyParamSpec::RsiBollingerRevert { rsi_low, rsi_high, sl_atr, .. }, PrecomputedSignals::RsiBb { rsi, bb }) => {
            let (r, mid, up, lo) = (rsi[t], bb.mid[t], bb.upper[t], bb.lower[t]);
            if ![r, mid, up, lo].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("RSI/BB 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("RSI={r:.1} · BB[{lo:.1}/{up:.1}]"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && close >= mid) || (pos_dir == -1 && close <= mid) { out.force_exit = true; }
            if r < *rsi_low && close <= lo {
                out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); out.take_profit_price = Some(dec_from_f64(mid));
            } else if r > *rsi_high && close >= up {
                out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); out.take_profit_price = Some(dec_from_f64(mid));
            }
            out
        }
        (StrategyParamSpec::AdxRegimeSwitch { adx_threshold, .. }, PrecomputedSignals::AdxSwitch { entry_hi, entry_lo, exit_hi, exit_lo }) => {
            let (adx_v, r, mid, up, lo) = (bundle.adx14[t], bundle.rsi14[t], bundle.bb20_2.mid[t], bundle.bb20_2.upper[t], bundle.bb20_2.lower[t]);
            if ![adx_v, r, mid, up, lo].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("ADX 状态预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("ADX={adx_v:.1} · RSI={r:.1}"));
            out.atr_val = atr_d;
            if adx_v >= *adx_threshold {
                if (pos_dir == 1 && exit_lo[t].is_finite() && close < exit_lo[t]) || (pos_dir == -1 && exit_hi[t].is_finite() && close > exit_hi[t]) { out.force_exit = true; }
                if entry_hi[t].is_finite() && close > entry_hi[t] { out.entry_dir = 1; out.stop_price = Some((close_d - dec!(3) * atr_d).max(dec!(0.00000001))); }
                else if entry_lo[t].is_finite() && close < entry_lo[t] { out.entry_dir = -1; out.stop_price = Some(close_d + dec!(3) * atr_d); }
            } else if r < 30.0 && close <= lo {
                out.entry_dir = 1; out.take_profit_price = Some(dec_from_f64(mid)); out.stop_price = Some((close_d - dec!(2) * atr_d).max(dec!(0.00000001)));
            } else if r > 70.0 && close >= up {
                out.entry_dir = -1; out.take_profit_price = Some(dec_from_f64(mid)); out.stop_price = Some(close_d + dec!(2) * atr_d);
            }
            out
        }
        (StrategyParamSpec::FundingMomentum(FundingMomentumMode::ExtremeFundingRevert { short_above_hourly_rate, long_below_hourly_rate, .. }), PrecomputedSignals::FundingMom { funding_ma, .. }) => {
            let f_ma = funding_ma[t];
            if !f_ma.is_finite() { return BarSignalDecision::flat("资金费率均值预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("资金费均值={:.5}%/h", f_ma * 100.0));
            out.atr_val = atr_d;
            if f_ma > short_above_hourly_rate.to_f64().unwrap_or(0.000013) { out.entry_dir = -1; out.stop_price = Some(close_d + dec!(3) * atr_d); }
            else if f_ma < long_below_hourly_rate.to_f64().unwrap_or(0.0) { out.entry_dir = 1; out.stop_price = Some((close_d - dec!(3) * atr_d).max(dec!(0.00000001))); }
            out
        }
        (StrategyParamSpec::FundingMomentum(FundingMomentumMode::RocVolFilter { threshold_pct, sl_atr, .. }), PrecomputedSignals::FundingMom { roc, vol, .. }) => {
            let (r, v) = (roc[t], vol[t]);
            if !r.is_finite() || !v.is_finite() { return BarSignalDecision::flat("ROC/波动率预热中".to_string()); }
            let th = threshold_pct.to_f64().unwrap_or(4.0);
            let mut out = BarSignalDecision::flat(format!("ROC={r:+.2}% · σ={:.2}%", v * 100.0));
            out.atr_val = atr_d;
            if v < 0.03 {
                if r >= th { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
                else if r <= -th { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            }
            out
        }
        (StrategyParamSpec::SqueezeBreakout { sl_atr, .. }, PrecomputedSignals::Squeeze { bb_up, bb_lo, kc_up, kc_lo }) => {
            if ![bb_up[t - 1], bb_lo[t - 1], kc_up[t - 1], kc_lo[t - 1], bb_up[t], bb_lo[t]].iter().all(|v| v.is_finite()) {
                return BarSignalDecision::flat("挤压通道预热中".to_string());
            }
            let was_sqz = bb_up[t - 1] < kc_up[t - 1] && bb_lo[t - 1] > kc_lo[t - 1];
            let released = bb_up[t] >= kc_up[t] || bb_lo[t] <= kc_lo[t];
            let mut out = BarSignalDecision::flat(format!("挤压态={}", if was_sqz { "蓄力" } else { "常态" }));
            out.atr_val = atr_d;
            if was_sqz && released && bundle.macd_hist[t].is_finite() {
                if bundle.macd_hist[t] > 0.0 { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
                else if bundle.macd_hist[t] < 0.0 { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            }
            out
        }
        (StrategyParamSpec::RangeGrid { edge_pct, break_sl_atr, .. }, PrecomputedSignals::RangeGrid { hi, lo }) => {
            let (h, l) = (hi[t], lo[t]);
            if !h.is_finite() || !l.is_finite() || h <= l { return BarSignalDecision::flat("区间边界预热中".to_string()); }
            let (mid, zone) = (0.5 * (h + l), (h - l) * *edge_pct);
            let mut out = BarSignalDecision::flat(format!("区间 [{l:.1}, {h:.1}]"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && close >= mid) || (pos_dir == -1 && close <= mid) { out.force_exit = true; }
            if close <= l + zone {
                out.entry_dir = 1; out.take_profit_price = Some(dec_from_f64(mid)); out.stop_price = Some((dec_from_f64(l) - *break_sl_atr * atr_d).max(dec!(0.00000001)));
            } else if close >= h - zone {
                out.entry_dir = -1; out.take_profit_price = Some(dec_from_f64(mid)); out.stop_price = Some(dec_from_f64(h) + *break_sl_atr * atr_d);
            }
            out
        }
        (StrategyParamSpec::Signal2SqueezeTrend { squeeze_kc, bw_pctile, vol_mult, trailing_sl_atr, .. }, PrecomputedSignals::Signal2 { st_trend, kc_up, kc_lo }) => {
            let (up, lo, vol_ma) = (bundle.bb20_2.upper[t], bundle.bb20_2.lower[t], bundle.vol_sma20[t]);
            if ![up, lo, vol_ma, kc_up[t - 1], kc_lo[t - 1], bundle.bb20_2.upper[t - 1]].iter().all(|v| v.is_finite()) {
                return BarSignalDecision::flat("缩口爆发预热中".to_string());
            }
            let prev_sqz = if *squeeze_kc {
                bundle.bb20_2.upper[t - 1] <= kc_up[t - 1] && bundle.bb20_2.lower[t - 1] >= kc_lo[t - 1]
            } else {
                is_below_rolling_quantile(&bundle.bb20_2.width, t - 1, 120, *bw_pctile as f64)
            };
            let st_dir = st_trend[t];
            let mut out = BarSignalDecision::flat(format!("挤压={} · ST={}", if prev_sqz { "是" } else { "否" }, if st_dir > 0 { "多" } else { "空" }));
            out.atr_val = atr_d;
            out.trailing_atr_mult = Some(*trailing_sl_atr);
            if pos_dir != 0 && st_dir == -pos_dir { out.force_exit = true; }
            if prev_sqz && bundle.series.volume[t] > vol_ma * *vol_mult {
                if close > up && st_dir > 0 { out.entry_dir = 1; out.stop_price = Some((close_d - *trailing_sl_atr * atr_d).max(dec!(0.00000001))); }
                else if close < lo && st_dir < 0 { out.entry_dir = -1; out.stop_price = Some(close_d + *trailing_sl_atr * atr_d); }
            }
            out
        }
        (StrategyParamSpec::Signal3DivergenceSniper { pivot_k, max_span, rsi_low, rsi_high, exit_rsi50, sl_atr }, _) => {
            let (r_now, h_now, h_prev) = (bundle.rsi14[t], bundle.macd_hist[t], bundle.macd_hist[t - 1]);
            if ![r_now, h_now, h_prev].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("背离指标预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("RSI={r_now:.1} · MACD柱={h_now:+.3}"));
            out.atr_val = atr_d;
            if *exit_rsi50 && ((pos_dir == 1 && r_now >= 50.0) || (pos_dir == -1 && r_now <= 50.0)) { out.force_exit = true; }
            let bull = detect_causal_divergence(&bundle.series.low, &bundle.rsi14, t, (*pivot_k, *max_span), true, *rsi_low);
            let bear = detect_causal_divergence(&bundle.series.high, &bundle.rsi14, t, (*pivot_k, *max_span), false, *rsi_high);
            if bull && h_now < 0.0 && h_now > h_prev {
                out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); if !exit_rsi50 { out.force_exit = pos_dir == -1; }
            } else if bear && h_now > 0.0 && h_now < h_prev {
                out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); if !exit_rsi50 { out.force_exit = pos_dir == 1; }
            }
            out
        }
        _ => BarSignalDecision::flat("参数未匹配".to_string()),
    }
}

fn eval_extended_r4_r5(
    params: &StrategyParamSpec,
    sig: &PrecomputedSignals,
    bundle: &IndicatorBundle,
    t: usize,
    pos_dir: i8,
    px: (f64, Decimal, f64, Decimal),
) -> BarSignalDecision {
    match (params, sig) {
        (StrategyParamSpec::FundingExtremeRevert { .. }, PrecomputedSignals::FundingExtreme { .. })
        | (StrategyParamSpec::MtfResonance4h1h { .. }, PrecomputedSignals::Mtf { .. })
        | (StrategyParamSpec::RollingVwapBand { .. }, PrecomputedSignals::VwapBand { .. })
        | (StrategyParamSpec::KeltnerBreakout { .. }, PrecomputedSignals::Keltner { .. })
        | (StrategyParamSpec::IchimokuCloud { .. }, PrecomputedSignals::Ichimoku(_))
        | (StrategyParamSpec::MacdMomentumAccel { .. }, PrecomputedSignals::MacdAccel { .. })
        | (StrategyParamSpec::BollingerTrendBreakout { .. }, PrecomputedSignals::BbTrend { .. })
        | (StrategyParamSpec::CciExtremeRevert { .. }, PrecomputedSignals::Cci { .. })
        | (StrategyParamSpec::WilliamsRReversal { .. }, PrecomputedSignals::WilliamsR { .. })
        | (StrategyParamSpec::ObvVolumeBreakout { .. }, PrecomputedSignals::ObvBreak { .. })
        | (StrategyParamSpec::TurtleAtrBreakout { .. }, PrecomputedSignals::Turtle { .. }) => {
            eval_r4_families(params, sig, bundle, t, pos_dir, px)
        }
        _ => eval_r5_families(params, sig, bundle, t, pos_dir, px),
    }
}

fn eval_r4_families(
    params: &StrategyParamSpec,
    sig: &PrecomputedSignals,
    bundle: &IndicatorBundle,
    t: usize,
    pos_dir: i8,
    px: (f64, Decimal, f64, Decimal),
) -> BarSignalDecision {
    let (close, close_d, atr_f, atr_d) = px;
    match (params, sig) {
        (StrategyParamSpec::FundingExtremeRevert { zscore_entry, sl_atr, tp_atr, .. }, PrecomputedSignals::FundingExtreme { zscore, ma }) => {
            let (z, m) = (zscore[t], ma[t]);
            if !z.is_finite() || !m.is_finite() { return BarSignalDecision::flat("费率 Z-Score 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("费率Z={z:+.2} · 均值={:.5}%/h", m * 100.0));
            out.atr_val = atr_d;
            if (pos_dir == 1 && z >= 0.0) || (pos_dir == -1 && z <= 0.0) { out.force_exit = true; }
            if z <= -*zscore_entry {
                out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); out.take_profit_price = Some(close_d + *tp_atr * atr_d);
            } else if z >= *zscore_entry {
                out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); out.take_profit_price = Some((close_d - *tp_atr * atr_d).max(dec!(0.00000001)));
            }
            out
        }
        (StrategyParamSpec::MtfResonance4h1h { adx_min, sl_atr, .. }, PrecomputedSignals::Mtf { htf_dir, ltf_fast, ltf_slow }) => {
            let (hd, fn_, fp, sn, sp, adx_v) = (htf_dir[t], ltf_fast[t], ltf_fast[t - 1], ltf_slow[t], ltf_slow[t - 1], bundle.adx14[t]);
            if ![fn_, fp, sn, sp, adx_v].iter().all(|v| v.is_finite()) || hd == 0 {
                return BarSignalDecision::flat("4h/1h 多周期预热中".to_string());
            }
            let mut out = BarSignalDecision::flat(format!("4h={} · 1hEMA={fn_:.1}/{sn:.1} · ADX={adx_v:.1}", if hd > 0 { "多" } else { "空" }));
            out.atr_val = atr_d;
            if (pos_dir == 1 && hd < 0) || (pos_dir == -1 && hd > 0) { out.force_exit = true; }
            if adx_v >= *adx_min {
                if hd > 0 && fp <= sp && fn_ > sn { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
                else if hd < 0 && fp >= sp && fn_ < sn { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            }
            out
        }
        (StrategyParamSpec::RollingVwapBand { adx_max, sl_atr, .. }, PrecomputedSignals::VwapBand { vwap, upper, lower }) => {
            let (vw, up, lo, adx_v) = (vwap[t], upper[t], lower[t], bundle.adx14[t]);
            if ![vw, up, lo, adx_v].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("VWAP 通道预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("VWAP={vw:.2} [{lo:.1}/{up:.1}] · ADX={adx_v:.1}"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && close >= vw) || (pos_dir == -1 && close <= vw) { out.force_exit = true; }
            if adx_v < *adx_max {
                if close <= lo { out.entry_dir = 1; out.take_profit_price = Some(dec_from_f64(vw)); out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
                else if close >= up { out.entry_dir = -1; out.take_profit_price = Some(dec_from_f64(vw)); out.stop_price = Some(close_d + *sl_atr * atr_d); }
            }
            out
        }
        (StrategyParamSpec::KeltnerBreakout { trailing_sl_atr, .. }, PrecomputedSignals::Keltner { upper, lower, mid }) => {
            let (up, lo, m) = (upper[t], lower[t], mid[t]);
            if ![up, lo, m].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("Keltner 通道预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("KC[{lo:.1}/{up:.1}]"));
            out.atr_val = atr_d;
            out.trailing_atr_mult = Some(*trailing_sl_atr);
            if (pos_dir == 1 && close < m) || (pos_dir == -1 && close > m) { out.force_exit = true; }
            if close > up { out.entry_dir = 1; out.stop_price = Some((close_d - *trailing_sl_atr * atr_d).max(dec!(0.00000001))); }
            else if close < lo { out.entry_dir = -1; out.stop_price = Some(close_d + *trailing_sl_atr * atr_d); }
            out
        }
        (StrategyParamSpec::IchimokuCloud { sl_atr, .. }, PrecomputedSignals::Ichimoku(ich)) => {
            let (tk, kj, sa, sb) = (ich.tenkan[t], ich.kijun[t], ich.span_a[t], ich.span_b[t]);
            if ![tk, kj, sa, sb].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("一目均衡表预热中".to_string()); }
            let (cloud_hi, cloud_lo) = (sa.max(sb), sa.min(sb));
            let mut out = BarSignalDecision::flat(format!("TK={tk:.1}/KJ={kj:.1} · 云[{cloud_lo:.1},{cloud_hi:.1}]"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && close < kj) || (pos_dir == -1 && close > kj) { out.force_exit = true; }
            if close > cloud_hi && tk > kj && ich.tenkan[t - 1] <= ich.kijun[t - 1] {
                out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001)));
            } else if close < cloud_lo && tk < kj && ich.tenkan[t - 1] >= ich.kijun[t - 1] {
                out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d);
            }
            out
        }
        (StrategyParamSpec::MacdMomentumAccel { sl_atr, .. }, PrecomputedSignals::MacdAccel { hist, macd_line, trend }) => {
            let (h0, h1, h2, ml, tr) = (hist[t], hist[t - 1], hist[t - 2], macd_line[t], trend[t]);
            if ![h0, h1, h2, ml, tr].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("MACD 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("MACD柱={h0:+.3} · EMA={tr:.1}"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && h0 < 0.0) || (pos_dir == -1 && h0 > 0.0) { out.force_exit = true; }
            if close > tr && h0 > 0.0 && h0 > h1 && h1 > h2 {
                out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001)));
            } else if close < tr && h0 < 0.0 && h0 < h1 && h1 < h2 {
                out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d);
            }
            out
        }
        (StrategyParamSpec::BollingerTrendBreakout { trailing_sl_atr, .. }, PrecomputedSignals::BbTrend { bb, trend }) => {
            let (up, lo, m, tr) = (bb.upper[t], bb.lower[t], bb.mid[t], trend[t]);
            if ![up, lo, m, tr].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("布林突破预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("BB[{lo:.1}/{up:.1}] · EMA={tr:.1}"));
            out.atr_val = atr_d;
            out.trailing_atr_mult = Some(*trailing_sl_atr);
            if (pos_dir == 1 && close < m) || (pos_dir == -1 && close > m) { out.force_exit = true; }
            if close > up && close > tr { out.entry_dir = 1; out.stop_price = Some((close_d - *trailing_sl_atr * atr_d).max(dec!(0.00000001))); }
            else if close < lo && close < tr { out.entry_dir = -1; out.stop_price = Some(close_d + *trailing_sl_atr * atr_d); }
            out
        }
        (StrategyParamSpec::CciExtremeRevert { threshold, adx_max, sl_atr, .. }, PrecomputedSignals::Cci { vals }) => {
            let (c0, c1, adx_v) = (vals[t], vals[t - 1], bundle.adx14[t]);
            if ![c0, c1, adx_v].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("CCI 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("CCI={c0:+.1} · ADX={adx_v:.1}"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && c0 >= 0.0) || (pos_dir == -1 && c0 <= 0.0) { out.force_exit = true; }
            if adx_v < *adx_max {
                if c1 <= -*threshold && c0 > -*threshold { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
                else if c1 >= *threshold && c0 < *threshold { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            }
            out
        }
        (StrategyParamSpec::WilliamsRReversal { oversold, overbought, sl_atr, .. }, PrecomputedSignals::WilliamsR { vals }) => {
            let (w0, w1) = (vals[t], vals[t - 1]);
            if !w0.is_finite() || !w1.is_finite() { return BarSignalDecision::flat("Williams %R 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("%R={w0:.1}"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && w0 >= -50.0) || (pos_dir == -1 && w0 <= -50.0) { out.force_exit = true; }
            if w1 <= *oversold && w0 > *oversold { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
            else if w1 >= *overbought && w0 < *overbought { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            out
        }
        (StrategyParamSpec::ObvVolumeBreakout { sl_atr, .. }, PrecomputedSignals::ObvBreak { obv_hi, obv_lo, px_hi, px_lo }) => {
            let (oh, ol, ph, pl, o_now) = (obv_hi[t], obv_lo[t], px_hi[t], px_lo[t], bundle.obv[t]);
            if ![oh, ol, ph, pl, o_now].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("OBV 突破预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("OBV={o_now:.0} · 通道[{pl:.1},{ph:.1}]"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && o_now < ol) || (pos_dir == -1 && o_now > oh) { out.force_exit = true; }
            if o_now > oh && close > ph { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
            else if o_now < ol && close < pl { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            out
        }
        (StrategyParamSpec::TurtleAtrBreakout { sl_atr, max_lev, .. }, PrecomputedSignals::Turtle { entry_hi, entry_lo, exit_hi, exit_lo, atr }) => {
            let (eh, el, xh, xl) = (entry_hi[t], entry_lo[t], exit_hi[t], exit_lo[t]);
            let a_now = if atr[t].is_finite() { atr[t] } else { atr_f };
            if ![eh, el, xh, xl].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("海龟通道预热中".to_string()); }
            let lev = inverse_vol_leverage(a_now, close, dec!(1.0), dec!(0.15), *max_lev);
            let mut out = BarSignalDecision::flat(format!("海龟[{el:.1},{eh:.1}] · 控仓 {lev:.2}x"));
            out.leverage_frac = lev;
            out.atr_val = dec_from_f64(a_now);
            out.trailing_atr_mult = Some(*sl_atr);
            if (pos_dir == 1 && close < xl) || (pos_dir == -1 && close > xh) { out.force_exit = true; }
            if close > eh { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * out.atr_val).max(dec!(0.00000001))); }
            else if close < el { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * out.atr_val); }
            out
        }
        _ => BarSignalDecision::flat("参数未匹配".to_string()),
    }
}

fn eval_r5_families(
    params: &StrategyParamSpec,
    sig: &PrecomputedSignals,
    bundle: &IndicatorBundle,
    t: usize,
    pos_dir: i8,
    px: (f64, Decimal, f64, Decimal),
) -> BarSignalDecision {
    let (close, close_d, _atr_f, atr_d) = px;
    match (params, sig) {
        (StrategyParamSpec::ChandelierAtrTrail { .. }, PrecomputedSignals::Chandelier { stop, trend, ema }) => {
            let (tr_now, tr_prev, em) = (trend[t], trend[t - 1], ema[t]);
            if !stop[t].is_finite() || !em.is_finite() || tr_now == 0 { return BarSignalDecision::flat("吊灯通道预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("吊灯={} ({:.2})", if tr_now > 0 { "多" } else { "空" }, stop[t]));
            out.atr_val = atr_d;
            if pos_dir != 0 && tr_now == -pos_dir { out.force_exit = true; }
            if tr_now > 0 && tr_prev < 0 && close > em { out.entry_dir = 1; out.stop_price = Some(dec_from_f64(stop[t]).max(dec!(0.00000001))); }
            else if tr_now < 0 && tr_prev > 0 && close < em { out.entry_dir = -1; out.stop_price = Some(dec_from_f64(stop[t])); }
            out
        }
        (StrategyParamSpec::ParabolicSarAdx { adx_min, sl_atr, .. }, PrecomputedSignals::ParabolicSar { sar, trend }) => {
            let (tr_now, tr_prev, adx_v) = (trend[t], trend[t - 1], bundle.adx14[t]);
            if !sar[t].is_finite() || !adx_v.is_finite() || tr_now == 0 { return BarSignalDecision::flat("SAR/ADX 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("SAR={:.2} · ADX={adx_v:.1}", sar[t]));
            out.atr_val = atr_d;
            if pos_dir != 0 && tr_now == -pos_dir { out.force_exit = true; }
            if adx_v >= *adx_min {
                if tr_now > 0 && tr_prev < 0 { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
                else if tr_now < 0 && tr_prev > 0 { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            }
            out
        }
        (StrategyParamSpec::KamaAdaptiveTrend { er_min, sl_atr, .. }, PrecomputedSignals::Kama { line, er }) => {
            let (k0, k1, e0) = (line[t], line[t - 1], er[t]);
            if ![k0, k1, e0].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("KAMA 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("KAMA={k0:.2} · ER={e0:.2}"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && close < k0) || (pos_dir == -1 && close > k0) { out.force_exit = true; }
            if e0 >= *er_min {
                if close > k0 && k0 > k1 && bundle.series.close[t - 1] <= k1 { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
                else if close < k0 && k0 < k1 && bundle.series.close[t - 1] >= k1 { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            }
            out
        }
        (StrategyParamSpec::HalfTrendAtr { sl_atr, .. }, PrecomputedSignals::HalfTrend { line, trend }) => {
            let (tr_now, tr_prev) = (trend[t], trend[t - 1]);
            if !line[t].is_finite() || tr_now == 0 { return BarSignalDecision::flat("HalfTrend 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("HalfTrend={} ({:.2})", if tr_now > 0 { "多" } else { "空" }, line[t]));
            out.atr_val = atr_d;
            if pos_dir != 0 && tr_now == -pos_dir { out.force_exit = true; }
            if tr_now > 0 && tr_prev < 0 { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
            else if tr_now < 0 && tr_prev > 0 { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            out
        }
        (StrategyParamSpec::MfiVolumeRevert { oversold, overbought, sl_atr, .. }, PrecomputedSignals::Mfi { vals }) => {
            let (m0, m1) = (vals[t], vals[t - 1]);
            if !m0.is_finite() || !m1.is_finite() { return BarSignalDecision::flat("MFI 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("MFI={m0:.1}"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && m0 >= 50.0) || (pos_dir == -1 && m0 <= 50.0) { out.force_exit = true; }
            if m1 <= *oversold && m0 > *oversold { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
            else if m1 >= *overbought && m0 < *overbought { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            out
        }
        (StrategyParamSpec::CmfVwapTrend { cmf_threshold, sl_atr, .. }, PrecomputedSignals::CmfVwap { cmf, vwap }) => {
            let (c0, vw) = (cmf[t], vwap[t]);
            if !c0.is_finite() || !vw.is_finite() { return BarSignalDecision::flat("CMF/VWAP 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("CMF={c0:+.2} · VWAP={vw:.2}"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && (close < vw || c0 < 0.0)) || (pos_dir == -1 && (close > vw || c0 > 0.0)) { out.force_exit = true; }
            if close > vw && c0 >= *cmf_threshold { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
            else if close < vw && c0 <= -*cmf_threshold { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            out
        }
        (StrategyParamSpec::ZScoreMeanRevert { entry_z, exit_z, sl_atr, .. }, PrecomputedSignals::ZScore { z }) => {
            let z0 = z[t];
            if !z0.is_finite() { return BarSignalDecision::flat("Z-Score 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("Z-Score={z0:+.2}"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && z0 >= -*exit_z) || (pos_dir == -1 && z0 <= *exit_z) { out.force_exit = true; }
            if z0 <= -*entry_z { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
            else if z0 >= *entry_z { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            out
        }
        (StrategyParamSpec::ConnorsRsi2Pullback { rsi_low, rsi_high, sl_atr, .. }, PrecomputedSignals::Rsi2Pullback { trend, exit_ema }) => {
            let (r2, tr, ex) = (bundle.rsi2[t], trend[t], exit_ema[t]);
            if ![r2, tr, ex].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("RSI(2) 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("RSI2={r2:.1} · EMA={tr:.1}"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && close >= ex) || (pos_dir == -1 && close <= ex) { out.force_exit = true; }
            if close > tr && r2 <= *rsi_low { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
            else if close < tr && r2 >= *rsi_high { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            out
        }
        (StrategyParamSpec::AroonTrendBreakout { min_level, sl_atr, .. }, PrecomputedSignals::Aroon { up, down }) => {
            let (u0, u1, d0, d1) = (up[t], up[t - 1], down[t], down[t - 1]);
            if ![u0, u1, d0, d1].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("Aroon 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("Aroon↑={u0:.0} ↓={d0:.0}"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && d0 > u0) || (pos_dir == -1 && u0 > d0) { out.force_exit = true; }
            if u1 <= d1 && u0 > d0 && u0 >= *min_level { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
            else if d1 <= u1 && d0 > u0 && d0 >= *min_level { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            out
        }
        (StrategyParamSpec::VortexTrendCross { adx_min, sl_atr, .. }, PrecomputedSignals::Vortex { vi_p, vi_m }) => {
            let (vp0, vp1, vm0, vm1, adx_v) = (vi_p[t], vi_p[t - 1], vi_m[t], vi_m[t - 1], bundle.adx14[t]);
            if ![vp0, vp1, vm0, vm1, adx_v].iter().all(|v| v.is_finite()) { return BarSignalDecision::flat("Vortex 预热中".to_string()); }
            let mut out = BarSignalDecision::flat(format!("VI+={vp0:.2} VI-={vm0:.2} · ADX={adx_v:.1}"));
            out.atr_val = atr_d;
            if (pos_dir == 1 && vp0 < vm0) || (pos_dir == -1 && vp0 > vm0) { out.force_exit = true; }
            if adx_v >= *adx_min {
                if vp1 <= vm1 && vp0 > vm0 { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
                else if vp1 >= vm1 && vp0 < vm0 { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
            }
            out
        }
        (StrategyParamSpec::FundingCarryTrend { max_abs_hourly_rate, sl_atr, .. }, PrecomputedSignals::FundingCarry { trend, funding_ma }) => {
            let (tr, f_ma) = (trend[t], funding_ma[t]);
            if !tr.is_finite() || !f_ma.is_finite() { return BarSignalDecision::flat("套息顺势预热中".to_string()); }
            let cap = max_abs_hourly_rate.to_f64().unwrap_or(0.00002);
            let mut out = BarSignalDecision::flat(format!("EMA={tr:.1} · 费率={:.5}%/h", f_ma * 100.0));
            out.atr_val = atr_d;
            if (pos_dir == 1 && (close < tr || f_ma > cap)) || (pos_dir == -1 && (close > tr || f_ma < -cap)) { out.force_exit = true; }
            if close > tr && f_ma <= cap && f_ma >= -cap { out.entry_dir = 1; out.stop_price = Some((close_d - *sl_atr * atr_d).max(dec!(0.00000001))); }
            else if close < tr && f_ma >= -cap && f_ma <= cap { out.entry_dir = -1; out.stop_price = Some(close_d + *sl_atr * atr_d); }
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
        if is_bull && cur_px < prev_px && cur_rsi > prev_rsi + 2.0 { return true; }
        if !is_bull && cur_px > prev_px && cur_rsi < prev_rsi - 2.0 { return true; }
    }
    false
}
