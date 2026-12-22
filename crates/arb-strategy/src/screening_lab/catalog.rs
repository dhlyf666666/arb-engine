//! 36 个正交策略家族完整候选参数矩阵生成器与 24 组已验证 Binance 100U 模拟盘种子规格。

use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use super::models::{
    FundingMomentumMode, KlineStrategyCandidate, KlineTimeframe, LabStrategyFamily, Signal1TpMode,
    StrategyParamSpec,
};

fn sym(base: &str) -> Vec<String> {
    vec![format!("{base}/USDT")]
}

fn pair_basket() -> Vec<String> {
    vec!["BTC/USDT".to_string(), "ETH/USDT".to_string(), "SOL/USDT".to_string()]
}

fn sig1_spec(adx_max: f64, tp_mode: Signal1TpMode) -> StrategyParamSpec {
    StrategyParamSpec::Signal1OscillationLadder {
        bb_period: 20,
        bb_std: 2.0,
        oversold: 20.0,
        overbought: 80.0,
        touch_lookback: 3,
        adx_max,
        tp_mode,
        sl_atr: dec!(1.5),
        ladder_rungs: 1,
        ladder_step_atr: dec!(0.8),
    }
}

fn st_spec(atr_period: usize, multiplier: f64, target_atr_pct: Decimal, min_lev: Decimal, max_lev: Decimal) -> StrategyParamSpec {
    StrategyParamSpec::SupertrendAtr { atr_period, multiplier, target_atr_pct, min_lev, max_lev, sl_atr: dec!(3.0) }
}

/// 返回 **24 组**研究初筛模拟模板（7 组初筛 A 组 + 17 组初筛 B 组；仅限研究与模拟试跑，不可作为实盘准入依据）。
pub fn verified_24_paper_trial_specs() -> Vec<(KlineStrategyCandidate, &'static str)> {
    const T6: &str = "preliminary_tier_a";
    const T5: &str = "preliminary_tier_b";
    vec![
        (KlineStrategyCandidate { strategy_id: "ETH_1h_st_half_193".into(), title_zh: "ETH 1h｜Supertrend 半仓".into(), family: LabStrategyFamily::SupertrendAtrHalf, symbols: sym("ETH"), timeframe: KlineTimeframe::H1, params: st_spec(14, 2.0, dec!(1.0), dec!(0.1), dec!(0.5)) }, T6),
        (KlineStrategyCandidate { strategy_id: "ETH_4h_sig1_142".into(), title_zh: "ETH 4h｜信号一：主力震荡铺单".into(), family: LabStrategyFamily::Signal1OscillationLadder, symbols: sym("ETH"), timeframe: KlineTimeframe::H4, params: sig1_spec(20.0, Signal1TpMode::Mid) }, T6),
        (KlineStrategyCandidate { strategy_id: "BTC_4h_sig1_144".into(), title_zh: "BTC 4h｜信号一：主力震荡铺单".into(), family: LabStrategyFamily::Signal1OscillationLadder, symbols: sym("BTC"), timeframe: KlineTimeframe::H4, params: sig1_spec(25.0, Signal1TpMode::Opposite) }, T6),
        (KlineStrategyCandidate { strategy_id: "BTC_4h_sig1_138".into(), title_zh: "BTC 4h｜信号一：主力震荡铺单".into(), family: LabStrategyFamily::Signal1OscillationLadder, symbols: sym("BTC"), timeframe: KlineTimeframe::H4, params: sig1_spec(25.0, Signal1TpMode::Mid) }, T6),
        (KlineStrategyCandidate { strategy_id: "BTC_4h_sig1_141".into(), title_zh: "BTC 4h｜信号一：主力震荡铺单".into(), family: LabStrategyFamily::Signal1OscillationLadder, symbols: sym("BTC"), timeframe: KlineTimeframe::H4, params: sig1_spec(20.0, Signal1TpMode::Mid) }, T6),
        (KlineStrategyCandidate { strategy_id: "SOL_1h_st_half_194".into(), title_zh: "SOL 1h｜Supertrend 半仓".into(), family: LabStrategyFamily::SupertrendAtrHalf, symbols: sym("SOL"), timeframe: KlineTimeframe::H1, params: st_spec(14, 2.0, dec!(1.0), dec!(0.1), dec!(0.5)) }, T6),
        (KlineStrategyCandidate { strategy_id: "SOL_4h_sig1_143".into(), title_zh: "SOL 4h｜信号一：主力震荡铺单".into(), family: LabStrategyFamily::Signal1OscillationLadder, symbols: sym("SOL"), timeframe: KlineTimeframe::H4, params: sig1_spec(20.0, Signal1TpMode::Mid) }, T6),
        (KlineStrategyCandidate { strategy_id: "BTC_1h_ema_3".into(), title_zh: "BTC 1h｜EMA 趋势".into(), family: LabStrategyFamily::EmaTrend, symbols: sym("BTC"), timeframe: KlineTimeframe::H1, params: StrategyParamSpec::EmaTrend { fast: 50, slow: 200, sl_atr: dec!(3.0) } }, T5),
        (KlineStrategyCandidate { strategy_id: "BTC_1h_funding_mom_51".into(), title_zh: "BTC 1h｜动量 + 波动过滤".into(), family: LabStrategyFamily::FundingMomentum, symbols: sym("BTC"), timeframe: KlineTimeframe::H1, params: StrategyParamSpec::FundingMomentum(FundingMomentumMode::RocVolFilter { roc_lookback: 72, threshold_pct: dec!(4.0), vol_window: 100, sl_atr: dec!(3.0) }) }, T5),
        (KlineStrategyCandidate { strategy_id: "ETH_1h_ema_4".into(), title_zh: "ETH 1h｜EMA 趋势".into(), family: LabStrategyFamily::EmaTrend, symbols: sym("ETH"), timeframe: KlineTimeframe::H1, params: StrategyParamSpec::EmaTrend { fast: 50, slow: 200, sl_atr: dec!(3.0) } }, T5),
        (KlineStrategyCandidate { strategy_id: "SOL_4h_ema_11".into(), title_zh: "SOL 4h｜EMA 趋势".into(), family: LabStrategyFamily::EmaTrend, symbols: sym("SOL"), timeframe: KlineTimeframe::H4, params: StrategyParamSpec::EmaTrend { fast: 20, slow: 50, sl_atr: dec!(3.0) } }, T5),
        (KlineStrategyCandidate { strategy_id: "SOL_1h_donchian_20".into(), title_zh: "SOL 1h｜Donchian 突破".into(), family: LabStrategyFamily::DonchianBreakout, symbols: sym("SOL"), timeframe: KlineTimeframe::H1, params: StrategyParamSpec::DonchianBreakout { entry_len: 96, exit_len: 48, trailing_sl_atr: dec!(3.0) } }, T5),
        (KlineStrategyCandidate { strategy_id: "SOL_4h_ema_14".into(), title_zh: "SOL 4h｜EMA 趋势".into(), family: LabStrategyFamily::EmaTrend, symbols: sym("SOL"), timeframe: KlineTimeframe::H4, params: StrategyParamSpec::EmaTrend { fast: 20, slow: 50, sl_atr: dec!(4.0) } }, T5),
        (KlineStrategyCandidate { strategy_id: "PAIR_1h_pair_63".into(), title_zh: "BTC/ETH/SOL 1h｜跨币种强弱配对".into(), family: LabStrategyFamily::CrossSectionalPair, symbols: pair_basket(), timeframe: KlineTimeframe::H1, params: StrategyParamSpec::CrossSectionalPair { lookback_bars: 168, rebalance_bars: 24, side_weight: dec!(0.5) } }, T5),
        (KlineStrategyCandidate { strategy_id: "BTC_1h_st_half_192".into(), title_zh: "BTC 1h｜Supertrend 半仓".into(), family: LabStrategyFamily::SupertrendAtrHalf, symbols: sym("BTC"), timeframe: KlineTimeframe::H1, params: st_spec(14, 2.0, dec!(1.0), dec!(0.1), dec!(0.5)) }, T5),
        (KlineStrategyCandidate { strategy_id: "ETH_1h_sig3_172".into(), title_zh: "ETH 1h｜信号三：波段拐点狙击".into(), family: LabStrategyFamily::Signal3DivergenceSniper, symbols: sym("ETH"), timeframe: KlineTimeframe::H1, params: StrategyParamSpec::Signal3DivergenceSniper { pivot_k: 3, max_span: 60, rsi_low: 45.0, rsi_high: 55.0, exit_rsi50: true, sl_atr: dec!(1.5) } }, T5),
        (KlineStrategyCandidate { strategy_id: "ETH_1h_sig2_157".into(), title_zh: "ETH 1h｜信号二：缩口爆发顺势".into(), family: LabStrategyFamily::Signal2SqueezeTrend, symbols: sym("ETH"), timeframe: KlineTimeframe::H1, params: StrategyParamSpec::Signal2SqueezeTrend { squeeze_kc: true, bw_pctile: 0, st_period: 10, st_mult: 3.0, vol_mult: 1.2, trailing_sl_atr: dec!(3.0) } }, T5),
        (KlineStrategyCandidate { strategy_id: "SOL_4h_supertrend_104".into(), title_zh: "SOL 4h｜Supertrend 1x".into(), family: LabStrategyFamily::SupertrendAtr1x, symbols: sym("SOL"), timeframe: KlineTimeframe::H4, params: st_spec(10, 3.0, dec!(1.0), dec!(0.2), dec!(1.0)) }, T5),
        (KlineStrategyCandidate { strategy_id: "SOL_4h_st_half_203".into(), title_zh: "SOL 4h｜Supertrend 半仓".into(), family: LabStrategyFamily::SupertrendAtrHalf, symbols: sym("SOL"), timeframe: KlineTimeframe::H4, params: st_spec(14, 2.0, dec!(1.0), dec!(0.1), dec!(0.5)) }, T5),
        (KlineStrategyCandidate { strategy_id: "SOL_4h_supertrend_110".into(), title_zh: "SOL 4h｜Supertrend 1x".into(), family: LabStrategyFamily::SupertrendAtr1x, symbols: sym("SOL"), timeframe: KlineTimeframe::H4, params: st_spec(10, 3.0, dec!(0.6), dec!(0.2), dec!(1.0)) }, T5),
        (KlineStrategyCandidate { strategy_id: "SOL_4h_st_half_206".into(), title_zh: "SOL 4h｜Supertrend 半仓".into(), family: LabStrategyFamily::SupertrendAtrHalf, symbols: sym("SOL"), timeframe: KlineTimeframe::H4, params: st_spec(10, 3.0, dec!(0.6), dec!(0.1), dec!(0.5)) }, T5),
        (KlineStrategyCandidate { strategy_id: "SOL_4h_st_half_200".into(), title_zh: "SOL 4h｜Supertrend 半仓".into(), family: LabStrategyFamily::SupertrendAtrHalf, symbols: sym("SOL"), timeframe: KlineTimeframe::H4, params: st_spec(10, 3.0, dec!(1.0), dec!(0.1), dec!(0.5)) }, T5),
        (KlineStrategyCandidate { strategy_id: "SOL_4h_supertrend_107".into(), title_zh: "SOL 4h｜Supertrend 1x".into(), family: LabStrategyFamily::SupertrendAtr1x, symbols: sym("SOL"), timeframe: KlineTimeframe::H4, params: st_spec(14, 2.0, dec!(1.0), dec!(0.2), dec!(1.0)) }, T5),
        (KlineStrategyCandidate { strategy_id: "PAIR_1h_pair_64".into(), title_zh: "BTC/ETH/SOL 1h｜跨币种强弱配对".into(), family: LabStrategyFamily::CrossSectionalPair, symbols: pair_basket(), timeframe: KlineTimeframe::H1, params: StrategyParamSpec::CrossSectionalPair { lookback_bars: 168, rebalance_bars: 72, side_weight: dec!(0.5) } }, T5),
    ]
}

/// 生成覆盖全部 **36 个正交策略家族**、BTC/ETH/SOL `1h`/`4h` 与多币种篮子的完整候选参数矩阵（含全部 24 组已验证 ID）。
pub fn generate_full_candidate_grid() -> Vec<KlineStrategyCandidate> {
    let mut out: Vec<KlineStrategyCandidate> = verified_24_paper_trial_specs().into_iter().map(|(c, _)| c).collect();
    let mut seq = 1000u32;
    for coin in ["BTC", "ETH", "SOL"] {
        for tf in [KlineTimeframe::H1, KlineTimeframe::H4] {
            append_core_r1_r3_candidates(&mut out, &mut seq, coin, tf);
            append_r4_candidates(&mut out, &mut seq, coin, tf);
            append_r5_candidates(&mut out, &mut seq, coin, tf);
        }
    }
    append_multi_asset_candidates(&mut out, &mut seq);
    out
}

fn push_unique(out: &mut Vec<KlineStrategyCandidate>, cand: KlineStrategyCandidate) {
    if !out.iter().any(|e| e.strategy_id == cand.strategy_id) {
        out.push(cand);
    }
}

fn append_core_r1_r3_candidates(out: &mut Vec<KlineStrategyCandidate>, seq: &mut u32, coin: &str, tf: KlineTimeframe) {
    let tf_s = tf.as_str();
    for (fast, slow, sl) in [(10, 30, dec!(3)), (20, 50, dec!(3)), (20, 50, dec!(4)), (50, 200, dec!(3))] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_ema_{seq}"), title_zh: format!("{coin} {tf_s}｜EMA {fast}/{slow}"), family: LabStrategyFamily::EmaTrend, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::EmaTrend { fast, slow, sl_atr: sl } });
    }
    for (e, x) in [(20, 10), (48, 24), (55, 20), (96, 48)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_don_{seq}"), title_zh: format!("{coin} {tf_s}｜Donchian {e}/{x}"), family: LabStrategyFamily::DonchianBreakout, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::DonchianBreakout { entry_len: e, exit_len: x, trailing_sl_atr: dec!(3.0) } });
    }
    if tf == KlineTimeframe::H1 {
        for (lo, hi, std) in [(30.0, 70.0, 2.0), (25.0, 75.0, 2.5)] {
            *seq += 1;
            push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_rsibb_{seq}"), title_zh: format!("{coin} {tf_s}｜RSI{lo:.0}/{hi:.0}+BB{std:.1}"), family: LabStrategyFamily::RsiBollingerRevert, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::RsiBollingerRevert { rsi_period: 14, rsi_low: lo, rsi_high: hi, bb_period: 20, bb_std: std, sl_atr: dec!(2.0) } });
        }
        for (adx, de, dx) in [(20.0, 20, 10), (25.0, 20, 10), (25.0, 96, 48)] {
            *seq += 1;
            push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_adx_{seq}"), title_zh: format!("{coin} {tf_s}｜ADX{adx:.0} 状态切换"), family: LabStrategyFamily::AdxRegimeSwitch, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::AdxRegimeSwitch { adx_threshold: adx, donchian_entry: de, donchian_exit: dx } });
        }
        for ma in [6usize, 24] {
            *seq += 1;
            push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_fund_{seq}"), title_zh: format!("{coin} {tf_s}｜资金费率反向({ma}h)"), family: LabStrategyFamily::FundingMomentum, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::FundingMomentum(FundingMomentumMode::ExtremeFundingRevert { ma_bars: ma, short_above_hourly_rate: dec!(0.000013), long_below_hourly_rate: Decimal::ZERO }) });
        }
        for (lb, th) in [(30usize, dec!(6.0)), (72, dec!(4.0))] {
            *seq += 1;
            push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_roc_{seq}"), title_zh: format!("{coin} {tf_s}｜ROC{lb} 动量"), family: LabStrategyFamily::FundingMomentum, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::FundingMomentum(FundingMomentumMode::RocVolFilter { roc_lookback: lb, threshold_pct: th, vol_window: 100, sl_atr: dec!(3.0) }) });
        }
        for (bp, kp, km, sl) in [(20, 20, 1.5, dec!(2.0)), (20, 20, 2.0, dec!(2.0)), (30, 30, 1.5, dec!(3.0))] {
            *seq += 1;
            push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_sqz_{seq}"), title_zh: format!("{coin} {tf_s}｜挤压 BB{bp}/KC{km:.1}"), family: LabStrategyFamily::SqueezeBreakout, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::SqueezeBreakout { bb_period: bp, bb_std: 2.0, kc_period: kp, kc_mult: km, sl_atr: sl } });
        }
        for (rb, edge) in [(30usize, 0.20), (48, 0.20), (60, 0.25), (90, 0.20), (96, 0.25), (168, 0.20)] {
            *seq += 1;
            push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_grid_{seq}"), title_zh: format!("{coin} {tf_s}｜区间网格({rb}根)"), family: LabStrategyFamily::RangeGrid, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::RangeGrid { range_bars: rb, edge_pct: edge, break_sl_atr: dec!(1.5) } });
        }
        for (sq_kc, pct, vm) in [(false, 20u8, 1.2), (false, 20, 1.5), (false, 35, 1.2), (true, 0, 1.2)] {
            *seq += 1;
            push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_sig2_{seq}"), title_zh: format!("{coin} {tf_s}｜信号二 挤压突破"), family: LabStrategyFamily::Signal2SqueezeTrend, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::Signal2SqueezeTrend { squeeze_kc: sq_kc, bw_pctile: pct, st_period: 10, st_mult: 3.0, vol_mult: vm, trailing_sl_atr: dec!(3.0) } });
        }
        for (k, ex_r50, sl) in [(3usize, true, dec!(1.5)), (3, false, dec!(1.5)), (5, true, dec!(2.0))] {
            *seq += 1;
            push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_sig3_{seq}"), title_zh: format!("{coin} {tf_s}｜信号三 背离 k={k}"), family: LabStrategyFamily::Signal3DivergenceSniper, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::Signal3DivergenceSniper { pivot_k: k, max_span: 60, rsi_low: 45.0, rsi_high: 55.0, exit_rsi50: ex_r50, sl_atr: sl } });
        }
    }
    for (ap, mul, tgt) in [(10usize, 3.0, dec!(1.0)), (10, 3.0, dec!(0.6)), (14, 2.0, dec!(1.0))] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_st1x_{seq}"), title_zh: format!("{coin} {tf_s}｜Supertrend({ap},{mul:.0}) 1x"), family: LabStrategyFamily::SupertrendAtr1x, symbols: sym(coin), timeframe: tf, params: st_spec(ap, mul, tgt, dec!(0.2), dec!(1.0)) });
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_sthalf_{seq}"), title_zh: format!("{coin} {tf_s}｜Supertrend({ap},{mul:.0}) 0.5x"), family: LabStrategyFamily::SupertrendAtrHalf, symbols: sym(coin), timeframe: tf, params: st_spec(ap, mul, tgt, dec!(0.1), dec!(0.5)) });
    }
    for (adx_max, tp_mode) in [(20.0, Signal1TpMode::Mid), (25.0, Signal1TpMode::Mid), (25.0, Signal1TpMode::Opposite)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_sig1_{seq}"), title_zh: format!("{coin} {tf_s}｜信号一 ADX<{adx_max:.0}"), family: LabStrategyFamily::Signal1OscillationLadder, symbols: sym(coin), timeframe: tf, params: sig1_spec(adx_max, tp_mode) });
    }
    if tf == KlineTimeframe::H4 {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_sig1_ladder3_{seq}"), title_zh: format!("{coin} {tf_s}｜信号一 3档铺单(Maker)"), family: LabStrategyFamily::Signal1OscillationLadder, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::Signal1OscillationLadder { bb_period: 20, bb_std: 2.0, oversold: 20.0, overbought: 80.0, touch_lookback: 3, adx_max: 25.0, tp_mode: Signal1TpMode::Opposite, sl_atr: dec!(1.8), ladder_rungs: 3, ladder_step_atr: dec!(0.7) } });
    }
}

fn append_r4_candidates(out: &mut Vec<KlineStrategyCandidate>, seq: &mut u32, coin: &str, tf: KlineTimeframe) {
    let tf_s = tf.as_str();
    if tf == KlineTimeframe::H1 {
        for (ma, z, sl, tp) in [(8usize, 1.5, dec!(2.0), dec!(2.5)), (16, 2.0, dec!(2.0), dec!(3.0)), (24, 1.8, dec!(2.5), dec!(3.0))] {
            *seq += 1;
            push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_fext_{seq}"), title_zh: format!("{coin} {tf_s}｜资金费率极值反转 Z>{z:.1}"), family: LabStrategyFamily::FundingExtremeRevert, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::FundingExtremeRevert { ma_bars: ma, zscore_entry: z, sl_atr: sl, tp_atr: tp } });
        }
        for (hf, hs, lf, ls, am) in [(12usize, 36usize, 10usize, 30usize, 18.0), (20, 50, 12, 36, 20.0), (20, 60, 20, 50, 22.0)] {
            *seq += 1;
            push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_mtf_{seq}"), title_zh: format!("{coin} {tf_s}｜多周期共振 4h+1h"), family: LabStrategyFamily::MtfResonance4h1h, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::MtfResonance4h1h { htf_fast: hf, htf_slow: hs, ltf_fast: lf, ltf_slow: ls, adx_min: am, sl_atr: dec!(2.5) } });
        }
    }
    for (w, bm, am) in [(24usize, 1.8, 25.0), (48, 2.0, 22.0), (72, 2.2, 25.0)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_vwap_{seq}"), title_zh: format!("{coin} {tf_s}｜滚动 VWAP({w}) ±{bm:.1}σ"), family: LabStrategyFamily::RollingVwapBand, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::RollingVwapBand { window: w, band_mult: bm, adx_max: am, sl_atr: dec!(2.0) } });
    }
    for (kp, km, sl) in [(20usize, 1.5, dec!(2.5)), (20, 2.0, dec!(3.0)), (30, 1.8, dec!(3.0))] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_kc_{seq}"), title_zh: format!("{coin} {tf_s}｜Keltner({kp},{km:.1}) 突破"), family: LabStrategyFamily::KeltnerBreakout, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::KeltnerBreakout { kc_period: kp, kc_mult: km, trailing_sl_atr: sl } });
    }
    for (tk, kj, sb) in [(9usize, 26usize, 52usize), (10, 30, 60), (20, 60, 120)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_ichi_{seq}"), title_zh: format!("{coin} {tf_s}｜一目均衡表 {tk}/{kj}/{sb}"), family: LabStrategyFamily::IchimokuCloud, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::IchimokuCloud { tenkan: tk, kijun: kj, senkou_b: sb, sl_atr: dec!(2.5) } });
    }
    for (f, s, sg, te) in [(12usize, 26usize, 9usize, 100usize), (8, 21, 5, 50), (16, 40, 9, 200)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_macd_{seq}"), title_zh: format!("{coin} {tf_s}｜MACD({f},{s},{sg}) 加速"), family: LabStrategyFamily::MacdMomentumAccel, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::MacdMomentumAccel { fast: f, slow: s, signal: sg, trend_ema: te, sl_atr: dec!(2.5) } });
    }
    for (bp, bs, te) in [(20usize, 2.0, 50usize), (20, 2.2, 100), (30, 2.0, 100)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_bbt_{seq}"), title_zh: format!("{coin} {tf_s}｜布林顺势突破 BB({bp},{bs:.1})"), family: LabStrategyFamily::BollingerTrendBreakout, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::BollingerTrendBreakout { bb_period: bp, bb_std: bs, trend_ema: te, trailing_sl_atr: dec!(2.5) } });
    }
    for (cp, th, am) in [(20usize, 100.0, 25.0), (20, 150.0, 22.0), (14, 120.0, 25.0)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_cci_{seq}"), title_zh: format!("{coin} {tf_s}｜CCI({cp}) ±{th:.0} 回归"), family: LabStrategyFamily::CciExtremeRevert, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::CciExtremeRevert { cci_period: cp, threshold: th, adx_max: am, sl_atr: dec!(2.0) } });
    }
    for (p, os, ob) in [(14usize, -80.0, -20.0), (21, -85.0, -15.0), (10, -80.0, -20.0)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_wpr_{seq}"), title_zh: format!("{coin} {tf_s}｜Williams %R({p}) 反转"), family: LabStrategyFamily::WilliamsRReversal, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::WilliamsRReversal { period: p, oversold: os, overbought: ob, sl_atr: dec!(2.0) } });
    }
    for (ol, pl) in [(20usize, 20usize), (48, 36), (72, 48)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_obv_{seq}"), title_zh: format!("{coin} {tf_s}｜OBV({ol}) 量能突破"), family: LabStrategyFamily::ObvVolumeBreakout, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::ObvVolumeBreakout { obv_lookback: ol, price_lookback: pl, sl_atr: dec!(2.5) } });
    }
    for (el, xl, ap, ml) in [(20usize, 10usize, 20usize, dec!(0.6)), (55, 20, 20, dec!(0.8)), (40, 15, 14, dec!(0.5))] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_turtle_{seq}"), title_zh: format!("{coin} {tf_s}｜海龟 {el}/{xl} ATR 突破"), family: LabStrategyFamily::TurtleAtrBreakout, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::TurtleAtrBreakout { entry_len: el, exit_len: xl, atr_period: ap, sl_atr: dec!(2.0), max_lev: ml } });
    }
}

fn append_r5_candidates(out: &mut Vec<KlineStrategyCandidate>, seq: &mut u32, coin: &str, tf: KlineTimeframe) {
    let tf_s = tf.as_str();
    for (p, m, te) in [(22usize, 3.0, 50usize), (14, 2.5, 100), (22, 2.5, 100)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_chan_{seq}"), title_zh: format!("{coin} {tf_s}｜吊灯 ATR({p},{m:.1})"), family: LabStrategyFamily::ChandelierAtrTrail, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::ChandelierAtrTrail { period: p, atr_mult: m, trend_ema: te } });
    }
    for (afs, am, adx_min) in [(0.02, 0.2, 20.0), (0.015, 0.15, 22.0), (0.02, 0.2, 25.0)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_sar_{seq}"), title_zh: format!("{coin} {tf_s}｜SAR + ADX>{adx_min:.0}"), family: LabStrategyFamily::ParabolicSarAdx, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::ParabolicSarAdx { af_start: afs, af_step: afs, af_max: am, adx_min, sl_atr: dec!(2.5) } });
    }
    for (er_p, er_m) in [(10usize, 0.30), (20, 0.25), (14, 0.35)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_kama_{seq}"), title_zh: format!("{coin} {tf_s}｜KAMA({er_p}) 自适应"), family: LabStrategyFamily::KamaAdaptiveTrend, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::KamaAdaptiveTrend { er_period: er_p, er_min: er_m, sl_atr: dec!(2.5) } });
    }
    for (amp, dev) in [(2usize, 2.0), (3, 2.0), (4, 2.5)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_ht_{seq}"), title_zh: format!("{coin} {tf_s}｜HalfTrend(amp={amp})"), family: LabStrategyFamily::HalfTrendAtr, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::HalfTrendAtr { amplitude: amp, channel_dev: dev, sl_atr: dec!(2.5) } });
    }
    for (mp, os, ob) in [(14usize, 20.0, 80.0), (14, 15.0, 85.0), (21, 20.0, 80.0)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_mfi_{seq}"), title_zh: format!("{coin} {tf_s}｜MFI({mp}) 资金流回归"), family: LabStrategyFamily::MfiVolumeRevert, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::MfiVolumeRevert { mfi_period: mp, oversold: os, overbought: ob, sl_atr: dec!(2.0) } });
    }
    for (cp, vw, th) in [(20usize, 24usize, 0.05), (20, 48, 0.10), (14, 24, 0.08)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_cmf_{seq}"), title_zh: format!("{coin} {tf_s}｜CMF({cp})+VWAP({vw})"), family: LabStrategyFamily::CmfVwapTrend, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::CmfVwapTrend { cmf_period: cp, vwap_window: vw, cmf_threshold: th, sl_atr: dec!(2.5) } });
    }
    for (w, ez, xz) in [(30usize, 2.0, 0.2), (60, 2.2, 0.0), (48, 1.8, 0.0)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_zsc_{seq}"), title_zh: format!("{coin} {tf_s}｜Z-Score({w}) ±{ez:.1}"), family: LabStrategyFamily::ZScoreMeanRevert, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::ZScoreMeanRevert { window: w, entry_z: ez, exit_z: xz, sl_atr: dec!(2.0) } });
    }
    for (te, lo, hi, ex) in [(100usize, 10.0, 90.0, 5usize), (200, 15.0, 85.0, 10), (50, 10.0, 90.0, 5)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_rsi2_{seq}"), title_zh: format!("{coin} {tf_s}｜RSI(2) 回调 EMA{te}"), family: LabStrategyFamily::ConnorsRsi2Pullback, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::ConnorsRsi2Pullback { trend_ema: te, rsi_low: lo, rsi_high: hi, exit_ema: ex, sl_atr: dec!(2.0) } });
    }
    for (p, ml) in [(14usize, 70.0), (25, 75.0), (20, 80.0)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_aroon_{seq}"), title_zh: format!("{coin} {tf_s}｜Aroon({p}) 爆发"), family: LabStrategyFamily::AroonTrendBreakout, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::AroonTrendBreakout { period: p, min_level: ml, sl_atr: dec!(2.5) } });
    }
    for (p, am) in [(14usize, 18.0), (21, 20.0), (14, 25.0)] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_vtx_{seq}"), title_zh: format!("{coin} {tf_s}｜Vortex({p}) 交叉"), family: LabStrategyFamily::VortexTrendCross, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::VortexTrendCross { period: p, adx_min: am, sl_atr: dec!(2.5) } });
    }
    if tf == KlineTimeframe::H1 {
        for (ma, te, cap) in [(24usize, 50usize, dec!(0.000015)), (48, 100, dec!(0.000025)), (12, 200, dec!(0.000010))] {
            *seq += 1;
            push_unique(out, KlineStrategyCandidate { strategy_id: format!("{coin}_{tf_s}_carry_{seq}"), title_zh: format!("{coin} {tf_s}｜套息顺势 EMA{te}"), family: LabStrategyFamily::FundingCarryTrend, symbols: sym(coin), timeframe: tf, params: StrategyParamSpec::FundingCarryTrend { ma_bars: ma, trend_ema: te, max_abs_hourly_rate: cap, sl_atr: dec!(2.5) } });
        }
    }
}

fn append_multi_asset_candidates(out: &mut Vec<KlineStrategyCandidate>, seq: &mut u32) {
    for lb in [24usize, 72, 168] {
        for rb in [24usize, 72, 168] {
            *seq += 1;
            push_unique(out, KlineStrategyCandidate { strategy_id: format!("PAIR_1h_pair_{seq}"), title_zh: format!("BTC/ETH/SOL 1h｜强弱配对 {lb}h/{rb}h"), family: LabStrategyFamily::CrossSectionalPair, symbols: pair_basket(), timeframe: KlineTimeframe::H1, params: StrategyParamSpec::CrossSectionalPair { lookback_bars: lb, rebalance_bars: rb, side_weight: dec!(0.5) } });
        }
    }
    for (lb, rb, floor) in [(24usize, 12usize, dec!(0.0)), (48, 24, dec!(1.0)), (72, 24, dec!(0.0)), (72, 48, dec!(2.0)), (120, 24, dec!(0.0)), (168, 24, dec!(0.0)), (168, 48, dec!(1.5)), (168, 72, dec!(0.0)), (240, 72, dec!(0.0))] {
        *seq += 1;
        push_unique(out, KlineStrategyCandidate { strategy_id: format!("ROT_1h_rot_{seq}"), title_zh: format!("BTC/ETH/SOL 1h｜动态轮动 {lb}h/{rb}h"), family: LabStrategyFamily::MultiAssetRotation, symbols: pair_basket(), timeframe: KlineTimeframe::H1, params: StrategyParamSpec::MultiAssetRotation { lookback_bars: lb, rebalance_bars: rb, momentum_floor_pct: floor, alloc_weight: dec!(0.85) } });
    }
}
