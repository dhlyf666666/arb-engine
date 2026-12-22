//! 36 个正交策略家族 TradingView Pine Script v5 源码导出器。

use super::models::{KlineStrategyCandidate, Signal1TpMode, StrategyParamSpec};

/// 为任意候选策略生成可直接粘贴到 TradingView 的 Pine Script v5 策略源码。
pub fn export_pine_script_v5(candidate: &KlineStrategyCandidate) -> String {
    let header = format!(
        "//@version=5\nstrategy(\"{}\", overlay=true, initial_capital=100, commission_type=strategy.commission.percent, commission_value=0.045, slippage=1)\n",
        candidate.strategy_id
    );
    let body = pine_body_core(candidate).unwrap_or_else(|| pine_body_extended(candidate));
    format!("{header}{body}")
}

fn pine_body_core(candidate: &KlineStrategyCandidate) -> Option<String> {
    let s = match &candidate.params {
        StrategyParamSpec::SupertrendAtr { atr_period, multiplier, target_atr_pct, min_lev, max_lev, sl_atr } => format!(
            "[st, dir] = ta.supertrend({multiplier}, {atr_period})\natr = ta.atr({atr_period})\natrPct = atr / close * 100.0\nlev = math.max({min_lev}, math.min({max_lev}, {target_atr_pct} / math.max(atrPct, 0.0001)))\nqty = strategy.equity * lev / close\nif dir < 0 and dir[1] > 0\n    strategy.entry(\"L\", strategy.long, qty=qty)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif dir > 0 and dir[1] < 0\n    strategy.entry(\"S\", strategy.short, qty=qty)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\nplot(st, color=dir < 0 ? color.green : color.red)\n"
        ),
        StrategyParamSpec::Signal1OscillationLadder { bb_period, bb_std, oversold, overbought, touch_lookback, adx_max, tp_mode, sl_atr, .. } => {
            let (tp_l, tp_s) = match tp_mode {
                Signal1TpMode::Mid => ("mid", "mid"),
                Signal1TpMode::Opposite => ("upper", "lower"),
            };
            format!("[mid, upper, lower] = ta.bb(close, {bb_period}, {bb_std})\nrsi = ta.rsi(close, 14)\nk = ta.sma(ta.stoch(rsi, rsi, rsi, 14), 3)\nd = ta.sma(k, 3)\n[_, _, adx] = ta.dmi(14, 14)\natr = ta.atr(14)\ntouchedLow = ta.lowest(low, {touch_lookback}) <= lower\ntouchedHigh = ta.highest(high, {touch_lookback}) >= upper\nif adx < {adx_max} and touchedLow and ta.crossover(k, d) and k < {oversold}\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", limit={tp_l}, stop=close - {sl_atr} * atr)\nif adx < {adx_max} and touchedHigh and ta.crossunder(k, d) and k > {overbought}\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", limit={tp_s}, stop=close + {sl_atr} * atr)\nplot(mid, color=color.blue)\n")
        }
        StrategyParamSpec::EmaTrend { fast, slow, sl_atr } => format!(
            "ef = ta.ema(close, {fast})\nes = ta.ema(close, {slow})\natr = ta.atr(14)\nif ta.crossover(ef, es)\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif ta.crossunder(ef, es)\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\nplot(ef, color=color.orange)\nplot(es, color=color.blue)\n"
        ),
        StrategyParamSpec::DonchianBreakout { entry_len, exit_len, trailing_sl_atr } => format!(
            "hi = ta.highest(high[1], {entry_len})\nlo = ta.lowest(low[1], {entry_len})\nexLo = ta.lowest(low[1], {exit_len})\nexHi = ta.highest(high[1], {exit_len})\natr = ta.atr(14)\nif close > hi\n    strategy.entry(\"L\", strategy.long)\nif close < lo\n    strategy.entry(\"S\", strategy.short)\nif strategy.position_size > 0 and close < exLo\n    strategy.close(\"L\")\nif strategy.position_size < 0 and close > exHi\n    strategy.close(\"S\")\nstrategy.exit(\"T\", stop=strategy.position_size > 0 ? close - {trailing_sl_atr} * atr : close + {trailing_sl_atr} * atr)\n"
        ),
        StrategyParamSpec::RsiBollingerRevert { rsi_period, rsi_low, rsi_high, bb_period, bb_std, sl_atr } => format!(
            "[mid, upper, lower] = ta.bb(close, {bb_period}, {bb_std})\nr = ta.rsi(close, {rsi_period})\natr = ta.atr(14)\nif r < {rsi_low} and close <= lower\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", limit=mid, stop=close - {sl_atr} * atr)\nif r > {rsi_high} and close >= upper\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", limit=mid, stop=close + {sl_atr} * atr)\n"
        ),
        StrategyParamSpec::KeltnerBreakout { kc_period, kc_mult, trailing_sl_atr } => format!(
            "[mid, upper, lower] = ta.kc(close, {kc_period}, {kc_mult})\natr = ta.atr(14)\nif close > upper\n    strategy.entry(\"L\", strategy.long)\nif close < lower\n    strategy.entry(\"S\", strategy.short)\nif strategy.position_size > 0 and close < mid\n    strategy.close(\"L\")\nif strategy.position_size < 0 and close > mid\n    strategy.close(\"S\")\nstrategy.exit(\"TK\", stop=strategy.position_size > 0 ? close - {trailing_sl_atr} * atr : close + {trailing_sl_atr} * atr)\n"
        ),
        StrategyParamSpec::RollingVwapBand { window, band_mult, adx_max, sl_atr } => format!(
            "tp = hlc3\npv = math.sum(tp * volume, {window})\nvv = math.sum(volume, {window})\nvw = pv / vv\nsd = ta.stdev(tp, {window})\n[_, _, adx] = ta.dmi(14, 14)\natr = ta.atr(14)\nif adx < {adx_max} and close <= vw - {band_mult} * sd\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", limit=vw, stop=close - {sl_atr} * atr)\nif adx < {adx_max} and close >= vw + {band_mult} * sd\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", limit=vw, stop=close + {sl_atr} * atr)\nplot(vw, color=color.purple)\n"
        ),
        StrategyParamSpec::IchimokuCloud { tenkan, kijun, senkou_b, sl_atr } => format!(
            "tk = math.avg(ta.lowest({tenkan}), ta.highest({tenkan}))\nkj = math.avg(ta.lowest({kijun}), ta.highest({kijun}))\nsa = math.avg(tk, kj)[{kijun}]\nsb = math.avg(ta.lowest({senkou_b}), ta.highest({senkou_b}))[{kijun}]\natr = ta.atr(14)\nif close > math.max(sa, sb) and ta.crossover(tk, kj)\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif close < math.min(sa, sb) and ta.crossunder(tk, kj)\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\n"
        ),
        StrategyParamSpec::MacdMomentumAccel { fast, slow, signal, trend_ema, sl_atr } => format!(
            "[macdL, sigL, hist] = ta.macd(close, {fast}, {slow}, {signal})\ntr = ta.ema(close, {trend_ema})\natr = ta.atr(14)\nif close > tr and hist > 0 and hist > hist[1] and hist[1] > hist[2]\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif close < tr and hist < 0 and hist < hist[1] and hist[1] < hist[2]\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\n"
        ),
        StrategyParamSpec::BollingerTrendBreakout { bb_period, bb_std, trend_ema, trailing_sl_atr } => format!(
            "[mid, upper, lower] = ta.bb(close, {bb_period}, {bb_std})\ntr = ta.ema(close, {trend_ema})\natr = ta.atr(14)\nif close > upper and close > tr\n    strategy.entry(\"L\", strategy.long)\nif close < lower and close < tr\n    strategy.entry(\"S\", strategy.short)\nstrategy.exit(\"T\", stop=strategy.position_size > 0 ? close - {trailing_sl_atr} * atr : close + {trailing_sl_atr} * atr)\n"
        ),
        _ => return None,
    };
    Some(s)
}

fn pine_body_extended(candidate: &KlineStrategyCandidate) -> String {
    match &candidate.params {
        StrategyParamSpec::CciExtremeRevert { cci_period, threshold, adx_max, sl_atr } => format!(
            "c = ta.cci(hlc3, {cci_period})\n[_, _, adx] = ta.dmi(14, 14)\natr = ta.atr(14)\nif adx < {adx_max} and ta.crossover(c, -{threshold})\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif adx < {adx_max} and ta.crossunder(c, {threshold})\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\n"
        ),
        StrategyParamSpec::WilliamsRReversal { period, oversold, overbought, sl_atr } => format!(
            "wr = ta.wpr({period})\natr = ta.atr(14)\nif ta.crossover(wr, {oversold})\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif ta.crossunder(wr, {overbought})\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\n"
        ),
        StrategyParamSpec::ObvVolumeBreakout { obv_lookback, price_lookback, sl_atr } => format!(
            "o = ta.obv\natr = ta.atr(14)\nif o > ta.highest(o[1], {obv_lookback}) and close > ta.highest(high[1], {price_lookback})\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif o < ta.lowest(o[1], {obv_lookback}) and close < ta.lowest(low[1], {price_lookback})\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\n"
        ),
        StrategyParamSpec::TurtleAtrBreakout { entry_len, exit_len, atr_period, sl_atr, .. } => format!(
            "hi = ta.highest(high[1], {entry_len})\nlo = ta.lowest(low[1], {entry_len})\nexLo = ta.lowest(low[1], {exit_len})\nexHi = ta.highest(high[1], {exit_len})\natr = ta.atr({atr_period})\nif close > hi\n    strategy.entry(\"L\", strategy.long)\nif close < lo\n    strategy.entry(\"S\", strategy.short)\nif strategy.position_size > 0 and close < exLo\n    strategy.close(\"L\")\nif strategy.position_size < 0 and close > exHi\n    strategy.close(\"S\")\nstrategy.exit(\"T\", stop=strategy.position_size > 0 ? close - {sl_atr} * atr : close + {sl_atr} * atr)\n"
        ),
        StrategyParamSpec::ParabolicSarAdx { af_start, af_step, af_max, adx_min, sl_atr } => format!(
            "s = ta.sar({af_start}, {af_step}, {af_max})\n[_, _, adx] = ta.dmi(14, 14)\natr = ta.atr(14)\nif adx >= {adx_min} and ta.crossover(close, s)\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif adx >= {adx_min} and ta.crossunder(close, s)\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\nplot(s, style=plot.style_cross)\n"
        ),
        StrategyParamSpec::MfiVolumeRevert { mfi_period, oversold, overbought, sl_atr } => format!(
            "m = ta.mfi(hlc3, {mfi_period})\natr = ta.atr(14)\nif ta.crossover(m, {oversold})\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif ta.crossunder(m, {overbought})\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\n"
        ),
        StrategyParamSpec::ConnorsRsi2Pullback { trend_ema, rsi_low, rsi_high, exit_ema, sl_atr } => format!(
            "tr = ta.ema(close, {trend_ema})\nex = ta.ema(close, {exit_ema})\nr2 = ta.rsi(close, 2)\natr = ta.atr(14)\nif close > tr and r2 <= {rsi_low}\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif close < tr and r2 >= {rsi_high}\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\nif (strategy.position_size > 0 and close >= ex) or (strategy.position_size < 0 and close <= ex)\n    strategy.close_all()\n"
        ),
        StrategyParamSpec::ZScoreMeanRevert { window, entry_z, exit_z, sl_atr } => format!(
            "z = (close - ta.sma(close, {window})) / math.max(ta.stdev(close, {window}), 1e-9)\natr = ta.atr(14)\nif z <= -{entry_z}\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif z >= {entry_z}\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\nif (strategy.position_size > 0 and z >= -{exit_z}) or (strategy.position_size < 0 and z <= {exit_z})\n    strategy.close_all()\n"
        ),
        _ => format!(
            "// Strategy Family: {}\n// Title: {}\n// Rule: {}\n// Strictly causal closed-bar evaluation (t close signal -> t+1 open fill).\n// Note: Cross-asset, MTF 4h+1h, funding-rate and custom adaptive families execute natively in ArbitrageOS KlineScreeningEngine.\n",
            candidate.family.label_zh(),
            candidate.title_zh,
            candidate.param_summary_zh()
        ),
    }
}
