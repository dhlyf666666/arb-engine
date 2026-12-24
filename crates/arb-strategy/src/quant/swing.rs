//! 三套中周期波段信号与追踪止盈（Medium-Horizon Swing Signal + Chandelier ATR Trailing Stop）策略引擎：
//! 1. `QuantMtfTrendTrailing` (`quant_mtf_cta:`): 多周期（15m/1h/4h）EMA 同向共振 + Kaufman 效率比 + 30m Donchian 突破追踪止盈；
//! 2. `QuantOiFundingSqueeze` (`quant_oi_squeeze:`): 中周期持仓量（OI）异动 + 资金费率/预言机溢价拥挤度双向逼空/踩踏；
//! 3. `QuantCvdAbsorptionDivergence` (`quant_cvd_div:`): 主动成交量差（CVD）吸收背离 + 十档挂单墙共振被动 `Post-Only` 反转。

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::quant::ranging::{
    build_single_leg_passive_opportunity, fx_cushion_for, is_same_side_inventory_saturated,
    quote_passive_maker_perp_leg, PassiveSignalSpec, RangingEvalContext,
};
use crate::quant::strategy::{
    build_quant_leg, build_taker_round_trip_cost, compute_risk_budget_notional_usd, f64_to_dec,
    quote_venue_perp_leg_strict, QuantExecVenueQuote,
};
use crate::quant::{
    HourlyMtfBreakoutStats, RollingFeatureTracker, SwingHorizonSnapshot, SymbolFeatureSnapshot,
};
use crate::types::{
    AlgorithmId, ArbitrageOpportunity, ExchangeId, ExitPlan, OpportunityIntentKind, RoundTripCost,
    Side,
};

const MTF_MAX_SPREAD_BPS: f32 = 9.5;
/// 宏观多头通道：BTC 30d 为正时要求 72h 温和上行强度下限（σ）。
const MTF_BULL_MIN_BTC_Z72: f64 = 0.85;
/// 宏观多头通道：BTC 30d 为正时要求 168h 趋势确认强度下限（σ）。
const MTF_BULL_MIN_BTC_Z168: f64 = 0.30;
/// 个币独立多头通道：允许 BTC 30d 为负但短期企稳（z72 >= +0.25）时放行独立强势山寨币。
const MTF_COIN_BULL_MIN_BTC_Z72: f64 = 0.25;
/// 个币独立多头通道：个币自身 72h 趋势确认强度下限（σ）。
const MTF_COIN_BULL_MIN_COIN_Z72: f64 = 1.35;
/// 个币独立多头通道：个币自身 168h 趋势确认强度下限（σ）。
const MTF_COIN_BULL_MIN_COIN_Z168: f64 = 0.80;
/// 熊市负费率轧空通道：BTC 30d 为负且 72h 回落至 -0.55σ 以下时解锁恐慌超跌反弹。
const MTF_BEAR_MAX_BTC_Z72: f64 = -0.55;
const MTF_MIN_COIN_Z12: f64 = 2.00;
/// 12h 突破动量上限（防高潮透支追高）：超过 2.55σ 的急拉极易引发短线均值回归，拒绝 Taker 追单。
const MTF_MAX_COIN_Z12: f64 = 2.55;
/// 熊市恐慌清算超跌反弹 12h 跌幅上限（防归零/脱锚黑天鹅）：跌破 -3.50σ 视为结构性崩盘，严格 Fail-Closed 拒接。
const MTF_MAX_BEAR_WASHOUT_Z12: f64 = 3.50;
const MTF_MAX_CROWDED_FUNDING_BPS: f32 = 2.5;
const MTF_MIN_NET_BPS_DEC: Decimal = dec!(12.0);

const OI_SQUEEZE_MAX_SPREAD_BPS: f32 = 9.0;
const OI_SQUEEZE_MIN_DEPTH5_LOG: f32 = 8.0;
const OI_SQUEEZE_MIN_ER_30M: f32 = 0.28;
const OI_SQUEEZE_MIN_15M_MOVE_BPS: f32 = 24.0;
const OI_SQUEEZE_MIN_5M_CONFIRM_BPS: f32 = 8.0;
const OI_SQUEEZE_MIN_15M_OI_BUILD_PCT: f32 = 0.75;
const OI_SQUEEZE_MIN_1H_OI_BUILD_PCT: f32 = 1.40;
const OI_SQUEEZE_FLUSH_OI_DROP_PCT: f32 = -1.80;
const OI_SQUEEZE_FLUSH_MIN_MOVE_BPS: f32 = 52.0;
const OI_SQUEEZE_MIN_NET_BPS_DEC: Decimal = dec!(12.0);

const CVD_DIV_MAX_SPREAD_BPS: f32 = 8.5;
const CVD_DIV_MIN_DEPTH5_LOG: f32 = 8.2;
const CVD_DIV_MIN_HALF_DIVERGENCE: f32 = 0.24;
const CVD_DIV_MIN_15M_EXTENSION_BPS: f32 = 20.0;
const CVD_DIV_MIN_OBI10_WALL: f32 = 0.16;
const CVD_DIV_MAX_1H_RUNAWAY_BPS: f32 = 70.0;
const CVD_DIV_MAX_TREND_ER: f32 = 0.42;
const CVD_DIV_ADVERSE_SELECTION_BPS_DEC: Decimal = dec!(3.20);
const CVD_DIV_MIN_NET_BPS_DEC: Decimal = dec!(8.0);

/// 波段策略流动性交易所优选顺序（优先低 Taker 费率合约主所）。
const SWING_TAKER_VENUES: [ExchangeId; 6] = [
    ExchangeId::Hyperliquid,
    ExchangeId::Binance,
    ExchangeId::Okx,
    ExchangeId::Bybit,
    ExchangeId::Hotcoin,
    ExchangeId::Astralx,
];

/// 将熊市 12h 超跌强度 `abs_down_z12 ∈ [2.00, 3.50]` 线性映射至与多头通道同量纲的 `[70.00, 89.25] bps` 毛收益校准区间。
/// 入参为取正后的 12h 跌幅 Z-Score；返回归一化毛边际评分（bps），无副作用。
fn map_bear_washout_gross_bps(abs_down_z12: f64) -> f32 {
    let bull_span = MTF_MAX_COIN_Z12 - MTF_MIN_COIN_Z12;
    let bear_span = MTF_MAX_BEAR_WASHOUT_Z12 - MTF_MIN_COIN_Z12;
    let scaled_offset =
        ((abs_down_z12 - MTF_MIN_COIN_Z12) * (bull_span / bear_span)).clamp(0.0, bull_span);
    let normalized_z = MTF_MIN_COIN_Z12 + scaled_offset;
    (normalized_z * 35.0).clamp(55.0, 300.0) as f32
}

/// 判定 `1h` 内置中频三通道波段策略所处的市场共振态并输出归一化毛边际评分：
/// 1. 大盘温和多头突破态：BTC 30d 涨幅 `> 0` 且 72h/168h 温热共振（`z72 >= 0.85`, `z168 >= 0.30`）；
/// 2. 个币独立多周期突破态：BTC 短期企稳（`z72 >= 0.25`）且个币自身 30d `> 0`、72h `>= 1.35`、168h `>= 0.80`；
/// 3. 熊市负费率轧空反弹态：BTC 30d `< 0` 且 72h `<= -0.55`，个币 12h 超跌 `[-3.50, -2.00]` 且 8h 资金费 `<= -2.5 bps`。
///
/// 入参为当前币种特征快照 `s` 与严格已闭合 1h 统计 `stats`；命中时返回 `(路由后缀, 中文标签, 预估毛收益bps)`，无副作用。
fn classify_mtf_regime_signal(
    s: &SymbolFeatureSnapshot,
    stats: &HourlyMtfBreakoutStats,
) -> Option<(&'static str, &'static str, f32)> {
    let is_coin_breakout =
        stats.coin_z12 >= MTF_MIN_COIN_Z12 && stats.coin_z12 <= MTF_MAX_COIN_Z12;
    let is_long_funding_safe =
        !s.has_funding() || s.funding_rate_bps <= MTF_MAX_CROWDED_FUNDING_BPS;
    let breakout_gross_bps = (stats.coin_z12 * 35.0).clamp(55.0, 300.0) as f32;

    let is_macro_bull = stats.btc_ret720_bps > 0.0
        && stats.btc_z72 >= MTF_BULL_MIN_BTC_Z72
        && stats.btc_z168 >= MTF_BULL_MIN_BTC_Z168;
    if is_macro_bull && is_coin_breakout && is_long_funding_safe {
        return Some(("long", "1h大盘温和多头突破", breakout_gross_bps));
    }

    let is_coin_independent_bull = stats.btc_z72 >= MTF_COIN_BULL_MIN_BTC_Z72
        && stats.coin_ret720_bps > 0.0
        && stats.coin_z72 >= MTF_COIN_BULL_MIN_COIN_Z72
        && stats.coin_z168 >= MTF_COIN_BULL_MIN_COIN_Z168;
    if is_coin_independent_bull && is_coin_breakout && is_long_funding_safe {
        return Some(("coin_bull_long", "1h个币独立多周期突破", breakout_gross_bps));
    }

    let is_macro_bear_dip =
        stats.btc_ret720_bps < 0.0 && stats.btc_z72 <= MTF_BEAR_MAX_BTC_Z72;
    let abs_down_z12 = -stats.coin_z12;
    let is_coin_washout =
        (MTF_MIN_COIN_Z12..=MTF_MAX_BEAR_WASHOUT_Z12).contains(&abs_down_z12);
    let is_short_crowded_backwardation = s.has_funding()
        && s.funding_rate_bps.is_finite()
        && s.funding_rate_bps <= -MTF_MAX_CROWDED_FUNDING_BPS;
    if is_macro_bear_dip && is_coin_washout && is_short_crowded_backwardation {
        return Some((
            "bear_rebound_long",
            "1h熊市负费率轧空反弹",
            map_bear_washout_gross_bps(abs_down_z12),
        ));
    }
    None
}

/// 波段策略 1 (`quant_mtf_cta:`): 严格已闭合 `1h` K 线内置中频三通道波段引擎（大盘温和多头突破 + 个币独立多周期突破 + 熊市负费率轧空反弹；纯 BBO 兼容，零 L2 硬依赖）。
/// 入参为当前币种快照 `s`、滚动特征追踪器 `tracker` 与评估上下文 `ctx`；满足流动性、仓位与三通道共振条件时返回做多机会，无副作用。
pub(crate) fn evaluate_mtf_trend_trailing(
    s: &SymbolFeatureSnapshot,
    tracker: &RollingFeatureTracker,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    if !s.spread_bps.is_finite()
        || s.spread_bps > MTF_MAX_SPREAD_BPS
        || s.best_bid <= 0.0
        || s.best_ask <= s.best_bid
    {
        return None;
    }
    if is_same_side_inventory_saturated(ctx.portfolio, &s.symbol, Side::Buy, s.mid_price_usd) {
        return None;
    }
    let stats = tracker.compute_hourly_mtf_breakout_stats(&s.symbol, ctx.now_ms)?;
    let (route_suffix, regime_label, gross_bps) = classify_mtf_regime_signal(s, &stats)?;
    let notional_usd = ctx.resolve_notional_usd(compute_risk_budget_notional_usd(45.0));
    let quote = select_best_swing_taker_quote(&s.symbol, Side::Buy, notional_usd, ctx)?;
    let fx_cushion = fx_cushion_for(quote.exchange, &s.symbol);
    let cost = build_taker_round_trip_cost(&quote, fx_cushion, Decimal::ZERO);
    let gross_dec = f64_to_dec(gross_bps as f64, 4);
    let net_dec = (gross_dec - cost.total_bps()).round_dp(4);
    if net_dec < ctx.resolve_min_net_bps(MTF_MIN_NET_BPS_DEC) {
        return None;
    }
    Some(build_swing_taker_opportunity(
        AlgorithmId::QuantMtfTrendTrailing,
        format!("quant_mtf_cta:{}:{}:{}", s.symbol, quote.exchange.as_str(), route_suffix),
        format!(
            "[{}] {} Buy {} (btc_z72={:+.2}, btc_z168={:+.2}, coin_z72={:+.2}, coin_z168={:+.2}, z12={:+.2}, fund8h={:+.2}bps => 净+{:.2}bps)",
            regime_label, s.symbol, quote.exchange, stats.btc_z72, stats.btc_z168, stats.coin_z72, stats.coin_z168, stats.coin_z12, s.funding_rate_bps, net_dec
        ),
        &s.symbol,
        Side::Buy,
        gross_dec,
        cost,
        net_dec,
        &quote,
        ctx.now_ms,
    ))
}

/// 波段策略 2 (`quant_oi_squeeze:`): 中周期持仓量（OI）异动 + 资金费率/预言机溢价拥挤度逼空/踩踏。
pub(crate) fn evaluate_oi_funding_squeeze(
    s: &SymbolFeatureSnapshot,
    tracker: &RollingFeatureTracker,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    if !is_liquid_for_swing(s, OI_SQUEEZE_MAX_SPREAD_BPS, OI_SQUEEZE_MIN_DEPTH5_LOG) {
        return None;
    }
    let cur_mid = 0.5 * (s.best_bid + s.best_ask) * s.quote_to_usdt_fx;
    let sw = tracker.compute_swing_horizon_snapshot(&s.symbol, cur_mid, ctx.now_ms)?;

    let (side, dir_key, reason_zh, raw_gross_bps) = select_oi_squeeze_side(s, &sw, cur_mid)?;
    let notional_usd = ctx.resolve_notional_usd(compute_risk_budget_notional_usd(45.0));
    let quote = select_best_swing_taker_quote(&s.symbol, side, notional_usd, ctx)?;
    let fx_cushion = fx_cushion_for(quote.exchange, &s.symbol);
    let cost = build_taker_round_trip_cost(&quote, fx_cushion, Decimal::ZERO);
    let gross_dec = f64_to_dec(raw_gross_bps as f64, 4);
    let net_dec = (gross_dec - cost.total_bps()).round_dp(4);
    if net_dec < ctx.resolve_min_net_bps(OI_SQUEEZE_MIN_NET_BPS_DEC) {
        return None;
    }

    Some(build_swing_taker_opportunity(
        AlgorithmId::QuantOiFundingSqueeze,
        format!("quant_oi_squeeze:{}:{}:{}", s.symbol, quote.exchange.as_str(), dir_key),
        format!(
            "[OI费率逼空波段] {} {:?} {} ({} | OI15m={:+.2}%, 费率={:+.2}bps, 15m={:+.1}bps => 净+{:.2}bps)",
            s.symbol, side, quote.exchange, reason_zh, sw.oi_change_15m_pct, s.hl_hourly_funding_bps, sw.ret_15m_bps, net_dec
        ),
        &s.symbol,
        side,
        gross_dec,
        cost,
        net_dec,
        &quote,
        ctx.now_ms,
    ))
}

fn select_oi_squeeze_side(
    s: &SymbolFeatureSnapshot,
    sw: &SwingHorizonSnapshot,
    cur_mid: f64,
) -> Option<(Side, &'static str, &'static str, f32)> {
    let oi_15m_ok =
        sw.oi_change_15m_pct.is_finite() && sw.oi_change_15m_pct >= OI_SQUEEZE_MIN_15M_OI_BUILD_PCT;
    let oi_1h_ok =
        sw.oi_change_1h_pct.is_finite() && sw.oi_change_1h_pct >= OI_SQUEEZE_MIN_1H_OI_BUILD_PCT;
    let oi_expanding = oi_15m_ok || oi_1h_ok || s.hl_oi_change_5m_pct >= 0.70;
    let crowded_shorts = s.hl_hourly_funding_bps <= -0.40
        || s.funding_rate_bps <= -3.0
        || s.hl_oracle_premium_bps <= -8.0;
    let crowded_longs = s.hl_hourly_funding_bps >= 0.45
        || s.funding_rate_bps >= 3.2
        || s.hl_oracle_premium_bps >= 8.5;

    // 站上/跌破 1h 均线与 30m 效率比门禁严格要求样本真实覆盖完整 30m 与 1h 时间跨度
    if sw.has_30m_span()
        && sw.has_1h_span()
        && sw.efficiency_ratio_30m.is_finite()
        && sw.ema_1h.is_finite()
        && sw.efficiency_ratio_30m >= OI_SQUEEZE_MIN_ER_30M
        && oi_expanding
    {
        let oi_15m_abs = if sw.oi_change_15m_pct.is_finite() {
            sw.oi_change_15m_pct.abs()
        } else {
            0.0
        };
        if crowded_shorts
            && cur_mid >= sw.ema_1h
            && sw.ret_15m_bps >= OI_SQUEEZE_MIN_15M_MOVE_BPS
            && s.ret_5m_bps >= OI_SQUEEZE_MIN_5M_CONFIRM_BPS
            && (sw.cvd_5m_norm >= 0.10 || s.obi_top5 >= 0.14)
        {
            let gross = (sw.ret_15m_bps.abs() * 0.75
                + oi_15m_abs * 14.0
                + s.hl_oracle_premium_bps.abs() * 1.6
                + sw.atr_15m_bps * 1.4)
                .clamp(0.0, 170.0);
            return Some((Side::Buy, "long", "负费率增仓站上1h均线空头逼空", gross));
        }

        if crowded_longs
            && cur_mid <= sw.ema_1h
            && sw.ret_15m_bps <= -OI_SQUEEZE_MIN_15M_MOVE_BPS
            && s.ret_5m_bps <= -OI_SQUEEZE_MIN_5M_CONFIRM_BPS
            && (sw.cvd_5m_norm <= -0.10 || s.obi_top5 <= -0.14)
        {
            let gross = (sw.ret_15m_bps.abs() * 0.75
                + oi_15m_abs * 14.0
                + s.hl_oracle_premium_bps.abs() * 1.6
                + sw.atr_15m_bps * 1.4)
                .clamp(0.0, 170.0);
            return Some((Side::Sell, "short", "正费率增仓跌破1h均线多头踩踏", gross));
        }
    }

    select_oi_flush_exhaustion_side(s, sw)
}

fn select_oi_flush_exhaustion_side(
    s: &SymbolFeatureSnapshot,
    sw: &SwingHorizonSnapshot,
) -> Option<(Side, &'static str, &'static str, f32)> {
    if !sw.oi_change_15m_pct.is_finite()
        || !sw.ret_15m_bps.is_finite()
        || sw.oi_change_15m_pct > OI_SQUEEZE_FLUSH_OI_DROP_PCT
    {
        return None;
    }
    if sw.ret_15m_bps <= -OI_SQUEEZE_FLUSH_MIN_MOVE_BPS
        && s.ret_1m_bps >= 2.0
        && sw.cvd_5m_norm >= 0.18
        && s.obi_top10 >= 0.20
    {
        let gross = (sw.ret_15m_bps.abs() * 0.60 + sw.oi_change_15m_pct.abs() * 12.0).clamp(0.0, 150.0);
        return Some((Side::Buy, "long", "15m深度去杠杆企稳吸收反抽", gross));
    }
    if sw.ret_15m_bps >= OI_SQUEEZE_FLUSH_MIN_MOVE_BPS
        && s.ret_1m_bps <= -2.0
        && sw.cvd_5m_norm <= -0.18
        && s.obi_top10 <= -0.20
    {
        let gross = (sw.ret_15m_bps.abs() * 0.60 + sw.oi_change_15m_pct.abs() * 12.0).clamp(0.0, 150.0);
        return Some((Side::Sell, "short", "15m空头强平拉升衰竭回吐", gross));
    }
    None
}

/// 波段策略 3 (`quant_cvd_div:`): 主动成交量差（CVD）吸收背离 + 十档挂单墙共振被动 `Post-Only` 反转。
pub(crate) fn evaluate_cvd_absorption_divergence(
    s: &SymbolFeatureSnapshot,
    tracker: &RollingFeatureTracker,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    // 必须具备真实多档 L2 深度与逐笔主动成交流（`@aggTrade` / `trades`），禁止在纯 BBO 或无主动成交流的交易所冒充 CVD 吸收背离。
    if !s.has_l2_depth()
        || !s.has_true_taker_cvd()
        || !is_liquid_for_swing(s, CVD_DIV_MAX_SPREAD_BPS, CVD_DIV_MIN_DEPTH5_LOG)
    {
        return None;
    }
    let cur_mid = 0.5 * (s.best_bid + s.best_ask) * s.quote_to_usdt_fx;
    let sw = tracker.compute_swing_horizon_snapshot(&s.symbol, cur_mid, ctx.now_ms)?;

    let (side, dir_key, reason_zh) = select_cvd_divergence_side(s, &sw, cur_mid)?;
    if ctx
        .store
        .detect_adverse_toxic_jump(s.primary_exchange, &s.symbol, side.opposite(), ctx.now_ms)
        .is_some()
    {
        return None;
    }

    let notional_usd = ctx.resolve_notional_usd(compute_risk_budget_notional_usd(36.0));
    let quote = quote_passive_maker_perp_leg(s.primary_exchange, &s.symbol, side, notional_usd, ctx)?;
    if is_same_side_inventory_saturated(ctx.portfolio, &s.symbol, side, s.mid_price_usd) {
        return None;
    }
    let fx_cushion = fx_cushion_for(quote.exchange, &s.symbol);
    // 实盘 ExitPlan 通过 Taker IocLimit 平仓：严格采用 Maker 开仓费 + 100% Taker 平仓费 + 半点差 + 平仓端 L2 VWAP 冲击滑点
    let cost = RoundTripCost {
        entry_fee_bps: quote.maker_fee_bps,
        exit_fee_bps: quote.taker_fee_bps,
        entry_vwap_impact_bps: Decimal::ZERO,
        exit_vwap_impact_bps: quote.exit_vwap_impact_bps,
        spread_crossing_bps: (quote.spread_bps * dec!(0.5)).round_dp(4),
        funding_or_carry_drag_bps: Decimal::ZERO,
        fx_cushion_bps: fx_cushion,
        tick_lot_drag_bps: quote.tick_drag_bps,
        adverse_selection_bps: CVD_DIV_ADVERSE_SELECTION_BPS_DEC,
    };
    let base_gross_dec = f64_to_dec(
        ((sw.ret_15m_bps.abs() * 0.62 + sw.cvd_half_divergence.abs() * 34.0 + s.obi_top10.abs() * 14.0)
            as f64)
            .clamp(0.0, 140.0),
        4,
    );
    let gross_dec = (base_gross_dec + quote.spread_bps * dec!(0.45))
        .min(dec!(140.0))
        .round_dp(4);
    let net_dec = (gross_dec - cost.total_bps()).round_dp(4);
    if net_dec < ctx.resolve_min_net_bps(CVD_DIV_MIN_NET_BPS_DEC) {
        return None;
    }

    Some(build_single_leg_passive_opportunity(
        PassiveSignalSpec {
            algo: AlgorithmId::QuantCvdAbsorptionDivergence,
            route_key: format!("quant_cvd_div:{}:{}:{}", s.symbol, dir_key, quote.exchange.as_str()),
            summary: format!(
                "[CVD背离吸收] {} {:?} {} ({} | div={:+.2}, 15m={:+.1}bps, OBI10={:+.2} => 净+{:.2}bps)",
                s.symbol, side, quote.exchange, reason_zh, sw.cvd_half_divergence, sw.ret_15m_bps, s.obi_top10, net_dec
            ),
            symbol: &s.symbol,
            side,
            gross_bps: gross_dec,
            cost,
            net_bps: net_dec,
            now_ms: ctx.now_ms,
        },
        &quote,
    ))
}

fn select_cvd_divergence_side(
    s: &SymbolFeatureSnapshot,
    sw: &SwingHorizonSnapshot,
    cur_mid: f64,
) -> Option<(Side, &'static str, &'static str)> {
    if !sw.ret_15m_bps.is_finite() {
        return None;
    }
    let macro_downtrend = (sw.has_1h_span() && sw.ret_1h_bps <= -CVD_DIV_MAX_1H_RUNAWAY_BPS)
        || (sw.has_1h_span()
            && sw.has_4h_span()
            && sw.has_30m_span()
            && cur_mid < sw.ema_1h
            && sw.ema_1h < sw.ema_4h
            && sw.efficiency_ratio_30m > CVD_DIV_MAX_TREND_ER);
    let bullish_div = !macro_downtrend
        && sw.cvd_half_divergence >= CVD_DIV_MIN_HALF_DIVERGENCE
        && sw.ret_15m_bps <= -CVD_DIV_MIN_15M_EXTENSION_BPS
        && sw.cvd_5m_norm >= 0.06
        && s.obi_top10 >= CVD_DIV_MIN_OBI10_WALL
        && s.ret_1m_bps >= -6.0;
    if bullish_div {
        return Some((Side::Buy, "long", "价格新低但主动买盘CVD底背离被动吸筹"));
    }

    let macro_uptrend = (sw.has_1h_span() && sw.ret_1h_bps >= CVD_DIV_MAX_1H_RUNAWAY_BPS)
        || (sw.has_1h_span()
            && sw.has_4h_span()
            && sw.has_30m_span()
            && cur_mid > sw.ema_1h
            && sw.ema_1h > sw.ema_4h
            && sw.efficiency_ratio_30m > CVD_DIV_MAX_TREND_ER);
    let bearish_div = !macro_uptrend
        && sw.cvd_half_divergence <= -CVD_DIV_MIN_HALF_DIVERGENCE
        && sw.ret_15m_bps >= CVD_DIV_MIN_15M_EXTENSION_BPS
        && sw.cvd_5m_norm <= -0.06
        && s.obi_top10 <= -CVD_DIV_MIN_OBI10_WALL
        && s.ret_1m_bps <= 6.0;
    if bearish_div {
        return Some((Side::Sell, "short", "价格新高但主动卖盘CVD顶背离被动派发"));
    }
    None
}

fn is_liquid_for_swing(s: &SymbolFeatureSnapshot, max_spread_bps: f32, min_depth5_log: f32) -> bool {
    s.best_ask > 0.0
        && s.spread_bps <= max_spread_bps
        && s.depth_top5_usd_log >= min_depth5_log
}

/// 综合 `双边手续费 + 实际盘口点差 + 多档 L2 开平仓 VWAP 冲击成本 + Tick 损耗 + 汇率缓冲` 挑选往返总摩擦最低的净边际最优交易所（杜绝盲选低费率劣质薄盘口）。
pub(crate) fn select_best_swing_taker_quote(
    symbol: &str,
    side: Side,
    notional_usd: f64,
    ctx: &RangingEvalContext<'_>,
) -> Option<QuantExecVenueQuote> {
    let mut best: Option<(Decimal, QuantExecVenueQuote)> = None;
    for ex in SWING_TAKER_VENUES {
        let cfg = ctx.exchanges.get(ex);
        if !cfg.enabled {
            continue;
        }
        let fee_bps = ctx
            .exchanges
            .fee_bps_for(ex, symbol, crate::types::InstrumentType::Perp, false);
        let Some(q) = quote_venue_perp_leg_strict(
            ex,
            symbol,
            side,
            notional_usd,
            fee_bps,
            ctx.store,
            ctx.spec_provider,
            ctx.now_ms,
        ) else {
            continue;
        };
        let total_friction = q.round_trip_friction_bps(fx_cushion_for(ex, symbol));
        if best.as_ref().is_none_or(|(cur_cost, _)| total_friction < *cur_cost) {
            best = Some((total_friction, q));
        }
    }
    best.map(|(_, q)| q)
}

#[allow(clippy::too_many_arguments)]
fn build_swing_taker_opportunity(
    algo: AlgorithmId,
    route_key: String,
    summary: String,
    symbol: &str,
    side: Side,
    gross_dec: Decimal,
    cost: RoundTripCost,
    net_dec: Decimal,
    quote: &QuantExecVenueQuote,
    now_ms: i64,
) -> ArbitrageOpportunity {
    let notional_usd = (quote.qty_dec * quote.avg_px_dec * quote.quote_fx_dec).round_dp(2);
    let gross_out = gross_dec.round_dp(4);
    let net_out = net_dec.round_dp(4);
    let exit_plan = ExitPlan::derive_for_opportunity(
        algo,
        net_out,
        None,
        cost.explicit_fee_bps(),
    );
    ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: algo.strategy_kind(),
        algorithm: algo,
        route_key,
        summary,
        raw_spread_bps: gross_out,
        estimated_cost_bps: cost.total_bps(),
        factor_score_bps: net_out,
        edge_estimate: None,
        notional_usd,
        annualized_yield_pct: None,
        legs: vec![build_quant_leg(
            0,
            quote.exchange,
            symbol,
            side,
            quote.limit_px_dec,
            quote.qty_dec,
        )],
        detected_at_ms: now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan,
        cost_breakdown: Some(cost),
        cost_estimate: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backtest::{BacktestAndDecayLab, BacktestRequest};
    use crate::config::SystemConfig;
    use crate::market::store::MarketStore;
    use crate::types::{
        FeedSource, FundingRateTick, InstrumentType, OnchainPerpTelemetry, OrderBookSnapshot,
        PriceLevel,
    };
    use rust_decimal::prelude::FromPrimitive;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn make_book(
        ex: ExchangeId,
        sym: &str,
        mid: f64,
        bid_mult: f64,
        ask_mult: f64,
        ts: i64,
    ) -> OrderBookSnapshot {
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        for lvl in 0..10 {
            let offset = 0.0001 + (lvl as f64) * 0.00012;
            let b_px = Decimal::from_f64((mid * (1.0 - offset)).max(0.01))
                .unwrap()
                .round_dp(4);
            let a_px = Decimal::from_f64(mid * (1.0 + offset)).unwrap().round_dp(4);
            let b_qty = Decimal::from_f64((3_000.0 * bid_mult) / mid)
                .unwrap()
                .round_dp(3);
            let a_qty = Decimal::from_f64((3_000.0 * ask_mult) / mid)
                .unwrap()
                .round_dp(3);
            bids.push(PriceLevel { price: b_px, quantity: b_qty });
            asks.push(PriceLevel { price: a_px, quantity: a_qty });
        }
        OrderBookSnapshot {
            exchange: ex,
            symbol: sym.to_string(),
            instrument: InstrumentType::Perp,
            bids,
            asks,
            timestamp_ms: ts,
            sequence: ts as u64,
            source: FeedSource::LiveWs,
        }
    }

    #[test]
    fn swing_horizon_fails_closed_before_warmup_and_emits_mtf_oi_cvd_signals() {
        let cfg = SystemConfig::default();
        let store = MarketStore::default();
        let mut tracker = RollingFeatureTracker::default();
        let sym = "SOL/USDT";
        let t0 = 1_750_000_000_000_i64;

        // 1. 仅 3 分钟预热 => 严格 Fail-Closed 返回 None
        for m in 0..3 {
            let ts = t0 + m * 60_000;
            store.update_book(make_book(ExchangeId::Binance, sym, 150.0, 1.0, 1.0, ts));
            store.update_book(make_book(ExchangeId::Hyperliquid, sym, 150.0, 1.0, 1.0, ts));
            let _ = tracker.sample_universe(&[sym.to_string()], &store, &cfg.exchanges, ts);
        }
        assert!(
            tracker
                .compute_swing_horizon_snapshot(sym, 150.0, t0 + 180_000)
                .is_none(),
            "预热不足 12 分钟必须严格 Fail-Closed"
        );

        // 2. 构造 65 分钟负费率 OI 增仓逼空，校验 OI Squeeze；另用 180 根已闭合 1h 桶验证 MTF 趋势突破
        let mut oi_hits = 0usize;
        for m in 3..68 {
            let ts = t0 + m * 60_000;
            let mid = 150.0 + ((m - 3) as f64) * 0.16;
            store.update_book(make_book(ExchangeId::Binance, sym, mid, 2.2, 0.7, ts));
            store.update_book(make_book(ExchangeId::Hyperliquid, sym, mid, 2.2, 0.7, ts));
            store.record_taker_trade(ExchangeId::Binance, sym, Side::Buy, Decimal::from_f64(mid).unwrap(), dec!(800), Decimal::ONE, ts);
            store.record_taker_trade(ExchangeId::Binance, sym, Side::Sell, Decimal::from_f64(mid).unwrap(), dec!(230), Decimal::ONE, ts);
            store.update_onchain_telemetry(OnchainPerpTelemetry {
                exchange: ExchangeId::Hyperliquid,
                symbol: sym.to_string(),
                open_interest_base: Decimal::from_f64(10_000.0 + (m as f64) * 18.0).unwrap(),
                day_notional_volume_usd: dec!(50_000_000),
                oracle_price: Decimal::from_f64(mid * 1.0008).unwrap().round_dp(4),
                mark_price: Decimal::from_f64(mid).unwrap().round_dp(4),
                oracle_premium_bps: dec!(-8.0),
                impact_bid_price: Decimal::from_f64(mid * 0.9997).unwrap().round_dp(4),
                impact_ask_price: Decimal::from_f64(mid * 1.0003).unwrap().round_dp(4),
                hourly_funding_bps: dec!(-0.65),
                funding_interval_hours: 1,
                timestamp_ms: ts,
            });
            store.update_funding(FundingRateTick {
                exchange: ExchangeId::Binance,
                symbol: sym.to_string(),
                funding_rate: dec!(-0.00035),
                mark_price: Decimal::from_f64(mid).unwrap().round_dp(4),
                index_price: Decimal::from_f64(mid).unwrap().round_dp(4),
                next_funding_time_ms: ts + 3_600_000,
                timestamp_ms: ts,
                source: FeedSource::LiveWs,
            });
            let snaps = tracker.sample_universe(&[sym.to_string()], &store, &cfg.exchanges, ts);
            let enabled = cfg.exchanges.enabled_exchanges();
            let pf = crate::execution::portfolio::AccountPortfolio::new_paper(&cfg.paper, &enabled);
            let ctx = RangingEvalContext {
                store: &store,
                exchanges: &cfg.exchanges,
                portfolio: &pf,
                spec_provider: None,
                instance_order_notional_usd: None,
                instance_min_net_spread_bps: None,
                now_ms: ts,
            };
            if let Some(s) = snaps.iter().find(|x| x.symbol == sym) {
                assert!(
                    evaluate_mtf_trend_trailing(s, &tracker, &ctx).is_none(),
                    "MTF CTA 在 BTC 170h 闭合桶预热不足时必须 Fail-Closed"
                );
                if evaluate_oi_funding_squeeze(s, &tracker, &ctx).is_some() {
                    oi_hits += 1;
                }
            }
        }
        assert!(oi_hits > 0, "负费率增仓逼空段必须触发 QuantOiFundingSqueeze");

        // 注入 730 根已闭合 1h 桶：使用独立 store/tracker 避免推进 Step 3 时间戳；BTC 30d 宏观牛市且双周期强趋势上行，SOL 最近 12h 突破上行，验证触发 MTF CTA
        let mtf_store = MarketStore::default();
        let mut mtf_tracker = RollingFeatureTracker::default();
        let eval_h = (t0 - t0.rem_euclid(3_600_000)) + 750 * 3_600_000;
        let hour_ms = 3_600_000_i64;
        let base_h = eval_h - 730 * hour_ms;
        for i in 0..730_i64 {
            let b_ts = base_h + i * hour_ms;
            let wave = if i % 2 == 0 { 0.002 } else { -0.001 };
            let btc_px = 60_000.0 * (1.0 + wave + (i as f64) * 0.0008);
            let sol_px = if i < 718 {
                150.0 * (1.0 + wave)
            } else {
                150.0 * (1.0 + wave + ((i - 717) as f64) * 0.0022)
            };
            mtf_tracker.hydrate_external_hourly_bar("BTC/USDT", b_ts, btc_px, 20_000_000.0, 0.5);
            mtf_tracker.hydrate_external_hourly_bar(sym, b_ts, sol_px, 5_000_000.0, 0.5);
        }
        mtf_store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "USDC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel { price: dec!(0.9999), quantity: dec!(50000) }],
            asks: vec![PriceLevel { price: dec!(1.0001), quantity: dec!(50000) }],
            timestamp_ms: eval_h,
            sequence: eval_h as u64,
            source: FeedSource::LiveWs,
        });
        mtf_store.update_book(make_book(ExchangeId::Binance, sym, 153.81, 1.5, 1.0, eval_h));
        mtf_store.update_book(make_book(ExchangeId::Hyperliquid, sym, 153.81, 1.5, 1.0, eval_h));
        mtf_store.update_book(make_book(ExchangeId::Binance, "BTC/USDT", 68_640.0, 1.5, 1.0, eval_h));
        mtf_store.update_funding(FundingRateTick {
            exchange: ExchangeId::Binance,
            symbol: sym.to_string(),
            funding_rate: dec!(-0.0001),
            mark_price: dec!(153.81),
            index_price: dec!(153.81),
            next_funding_time_ms: eval_h + 3_600_000,
            timestamp_ms: eval_h,
            source: FeedSource::LiveWs,
        });
        let snaps_h = mtf_tracker.sample_universe(
            &[sym.to_string(), "BTC/USDT".to_string()],
            &mtf_store,
            &cfg.exchanges,
            eval_h,
        );
        let enabled = cfg.exchanges.enabled_exchanges();
        let pf = crate::execution::portfolio::AccountPortfolio::new_paper(&cfg.paper, &enabled);
        let ctx_h = RangingEvalContext {
            store: &mtf_store,
            exchanges: &cfg.exchanges,
            portfolio: &pf,
            spec_provider: None,
            instance_order_notional_usd: None,
            instance_min_net_spread_bps: None,
            now_ms: eval_h,
        };
        let sol_snap = snaps_h.iter().find(|x| x.symbol == sym).unwrap();
        assert!(
            evaluate_mtf_trend_trailing(sol_snap, &mtf_tracker, &ctx_h).is_some(),
            "BTC 72h/168h 多头共振且个币 12h 动量突破在 [2.00, 2.55] 窗口内时必须触发 QuantMtfTrendTrailing"
        );

        // 验证高潮过冲（0.012 斜率 => z12 > 2.55）必须 Fail-Closed 拦截追高
        let mut climax_tracker = RollingFeatureTracker::default();
        for i in 0..730_i64 {
            let b_ts = base_h + i * hour_ms;
            let wave = if i % 2 == 0 { 0.002 } else { -0.001 };
            let btc_px = 60_000.0 * (1.0 + wave + (i as f64) * 0.0008);
            let sol_px = if i < 718 {
                150.0 * (1.0 + wave)
            } else {
                150.0 * (1.0 + wave + ((i - 717) as f64) * 0.012)
            };
            climax_tracker.hydrate_external_hourly_bar("BTC/USDT", b_ts, btc_px, 20_000_000.0, 0.5);
            climax_tracker.hydrate_external_hourly_bar(sym, b_ts, sol_px, 5_000_000.0, 0.5);
        }
        assert!(
            evaluate_mtf_trend_trailing(sol_snap, &climax_tracker, &ctx_h).is_none(),
            "12h 动量过冲（z12 > 2.55）必须被防高潮上限拦截"
        );

        // 3. 构造 18 分钟下跌但后半段主动买盘 CVD 吸收 + 十档买墙，触发 QuantCvdAbsorptionDivergence
        let mut cvd_hits = 0usize;
        for step in 0..18 {
            let ts = t0 + (68 + step) * 60_000;
            let mid = 160.4 - (step as f64) * 0.065;
            let is_second_half = step >= 9;
            let (bm, am) = if is_second_half { (2.4, 0.8) } else { (0.8, 1.8) };
            store.update_book(make_book(ExchangeId::Binance, sym, mid, bm, am, ts));
            store.update_book(make_book(ExchangeId::Hyperliquid, sym, mid, bm, am, ts));
            if is_second_half {
                store.record_taker_trade(ExchangeId::Binance, sym, Side::Buy, Decimal::from_f64(mid).unwrap(), dec!(1050), Decimal::ONE, ts);
                store.record_taker_trade(ExchangeId::Binance, sym, Side::Sell, Decimal::from_f64(mid).unwrap(), dec!(300), Decimal::ONE, ts);
            } else {
                store.record_taker_trade(ExchangeId::Binance, sym, Side::Buy, Decimal::from_f64(mid).unwrap(), dec!(260), Decimal::ONE, ts);
                store.record_taker_trade(ExchangeId::Binance, sym, Side::Sell, Decimal::from_f64(mid).unwrap(), dec!(1000), Decimal::ONE, ts);
            }
            let snaps = tracker.sample_universe(&[sym.to_string()], &store, &cfg.exchanges, ts);
            let enabled = cfg.exchanges.enabled_exchanges();
            let pf = crate::execution::portfolio::AccountPortfolio::new_paper(&cfg.paper, &enabled);
            let ctx = RangingEvalContext {
                store: &store,
                exchanges: &cfg.exchanges,
                portfolio: &pf,
                spec_provider: None,
                instance_order_notional_usd: None,
                instance_min_net_spread_bps: None,
                now_ms: ts,
            };
            if let Some(s) = snaps.iter().find(|x| x.symbol == sym) {
                if let Some(opp) = evaluate_cvd_absorption_divergence(s, &tracker, &ctx) {
                    assert_eq!(opp.legs[0].side, Side::Buy);
                    cvd_hits += 1;
                }
            }
        }
        assert!(cvd_hits > 0, "价格新低但买盘CVD底背离段必须触发 QuantCvdAbsorptionDivergence");
    }

    /// 验证熊市深度负费率恐慌清算反弹分支：
    /// 1. 深度负费率（-3.5 bps/8h）+ BTC 熊市急跌 + 个币超跌在 [-3.50, -2.00] 时正常发出 `bear_rebound_long`；
    /// 2. 浅负费率（-1.0 bps/8h > -2.5 bps）必须被拦截；
    /// 3. 极端黑天鹅暴跌（z12 < -3.50）即使负费率更深也必须 Fail-Closed 拒接。
    #[test]
    fn mtf_cta_emits_bear_negative_funding_washout_and_vetoes_mild_funding_or_black_swan() {
        let cfg = SystemConfig::default();
        let sym = "SOL/USDT";
        let t0 = 1_750_000_000_000_i64;
        let hour_ms = 3_600_000_i64;
        let eval_h = (t0 - t0.rem_euclid(hour_ms)) + 750 * hour_ms;
        let base_h = eval_h - 730 * hour_ms;

        let store = MarketStore::default();
        let mut tracker = RollingFeatureTracker::default();
        let mut black_swan_tracker = RollingFeatureTracker::default();
        for i in 0..730_i64 {
            let b_ts = base_h + i * hour_ms;
            let wave = if i % 2 == 0 { 0.002 } else { -0.001 };
            let btc_px = 60_000.0 * (1.0 + wave - (i as f64) * 0.00065);
            let sol_px = if i < 718 {
                150.0 * (1.0 + wave)
            } else {
                150.0 * (1.0 + wave - ((i - 717) as f64) * 0.0024)
            };
            let swan_px = if i < 718 {
                150.0 * (1.0 + wave)
            } else {
                150.0 * (1.0 + wave - ((i - 717) as f64) * 0.015)
            };
            tracker.hydrate_external_hourly_bar("BTC/USDT", b_ts, btc_px, 20_000_000.0, -0.5);
            tracker.hydrate_external_hourly_bar(sym, b_ts, sol_px, 5_000_000.0, -3.5);
            black_swan_tracker.hydrate_external_hourly_bar("BTC/USDT", b_ts, btc_px, 20_000_000.0, -0.5);
            black_swan_tracker.hydrate_external_hourly_bar(sym, b_ts, swan_px, 5_000_000.0, -4.5);
        }

        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "USDC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel { price: dec!(0.9999), quantity: dec!(50000) }],
            asks: vec![PriceLevel { price: dec!(1.0001), quantity: dec!(50000) }],
            timestamp_ms: eval_h,
            sequence: eval_h as u64,
            source: FeedSource::LiveWs,
        });
        store.update_book(make_book(ExchangeId::Binance, sym, 145.6, 1.5, 1.0, eval_h));
        store.update_book(make_book(ExchangeId::Hyperliquid, sym, 145.6, 1.5, 1.0, eval_h));
        store.update_book(make_book(ExchangeId::Binance, "BTC/USDT", 31_600.0, 1.5, 1.0, eval_h));
        store.update_funding(FundingRateTick {
            exchange: ExchangeId::Binance,
            symbol: sym.to_string(),
            funding_rate: dec!(-0.00035),
            mark_price: dec!(145.6),
            index_price: dec!(145.6),
            next_funding_time_ms: eval_h + hour_ms,
            timestamp_ms: eval_h,
            source: FeedSource::LiveWs,
        });
        let enabled = cfg.exchanges.enabled_exchanges();
        let pf = crate::execution::portfolio::AccountPortfolio::new_paper(&cfg.paper, &enabled);
        let ctx = RangingEvalContext {
            store: &store,
            exchanges: &cfg.exchanges,
            portfolio: &pf,
            spec_provider: None,
            instance_order_notional_usd: None,
            instance_min_net_spread_bps: None,
            now_ms: eval_h,
        };

        let snaps = tracker.sample_universe(&[sym.to_string(), "BTC/USDT".to_string()], &store, &cfg.exchanges, eval_h);
        let sol_snap = snaps.iter().find(|x| x.symbol == sym).unwrap();
        let opp = evaluate_mtf_trend_trailing(sol_snap, &tracker, &ctx)
            .expect("熊市深度负费率超跌必须在 [-3.50, -2.00] 窗口触发 bear_rebound_long");
        assert_eq!(opp.legs[0].side, Side::Buy);
        assert!(opp.route_key.ends_with(":bear_rebound_long"));
        assert!(opp.raw_spread_bps >= dec!(70.0) && opp.raw_spread_bps <= dec!(89.25));

        store.update_funding(FundingRateTick {
            exchange: ExchangeId::Binance,
            symbol: sym.to_string(),
            funding_rate: dec!(-0.00010),
            mark_price: dec!(145.6),
            index_price: dec!(145.6),
            next_funding_time_ms: eval_h + hour_ms,
            timestamp_ms: eval_h,
            source: FeedSource::LiveWs,
        });
        let mild_snaps = tracker.sample_universe(&[sym.to_string(), "BTC/USDT".to_string()], &store, &cfg.exchanges, eval_h);
        let mild_sol_snap = mild_snaps.iter().find(|x| x.symbol == sym).unwrap();
        assert!(
            evaluate_mtf_trend_trailing(mild_sol_snap, &tracker, &ctx).is_none(),
            "浅负费率（-1.0bps/8h > -2.5bps）不得触发熊市清算反弹"
        );

        store.update_funding(FundingRateTick {
            exchange: ExchangeId::Binance,
            symbol: sym.to_string(),
            funding_rate: dec!(-0.00045),
            mark_price: dec!(123.0),
            index_price: dec!(123.0),
            next_funding_time_ms: eval_h + hour_ms,
            timestamp_ms: eval_h,
            source: FeedSource::LiveWs,
        });
        let swan_snaps = black_swan_tracker.sample_universe(&[sym.to_string(), "BTC/USDT".to_string()], &store, &cfg.exchanges, eval_h);
        let swan_sol_snap = swan_snaps.iter().find(|x| x.symbol == sym).unwrap();
        assert!(
            evaluate_mtf_trend_trailing(swan_sol_snap, &black_swan_tracker, &ctx).is_none(),
            "黑天鹅暴跌（z12 < -3.50）必须被防归零上限严格拦截"
        );
    }

    /// 验证内置中频三通道中的「个币独立多周期突破」分支与 BTC 急跌拦截逻辑：
    /// 1. BTC 30d 为负但近 72h 温和企稳（`btc_z72 >= 0.25`），个币 30d 为正且 72h/168h/12h 同步强势突破时，正常发出 `:coin_bull_long`；
    /// 2. BTC 30d 为负且近 72h 仍在下行（`btc_z72 < 0.25`）时，即使个币独立强势也必须 Fail-Closed 拦截 `:coin_bull_long`。
    #[test]
    fn mtf_cta_emits_independent_coin_bull_when_btc_30d_negative_and_vetoes_btc_dump() {
        let cfg = SystemConfig::default();
        let sym = "SOL/USDT";
        let t0 = 1_750_000_000_000_i64;
        let hour_ms = 3_600_000_i64;
        let eval_h = (t0 - t0.rem_euclid(hour_ms)) + 750 * hour_ms;
        let base_h = eval_h - 730 * hour_ms;

        let mut stable_btc_tracker = RollingFeatureTracker::default();
        let mut dumping_btc_tracker = RollingFeatureTracker::default();
        for i in 0..730_i64 {
            let b_ts = base_h + i * hour_ms;
            let wave = if i % 2 == 0 { 0.002 } else { -0.001 };
            let btc_stable = if i < 657 {
                60_000.0 * (1.0 + wave - (i as f64) * 0.0005)
            } else {
                60_000.0 * (1.0 + wave - (657.0 * 0.0005) + ((i - 657) as f64) * 0.0003)
            };
            let btc_dump = 60_000.0 * (1.0 + wave - (i as f64) * 0.0005);
            let sol_px = if i < 561 {
                150.0 * (1.0 + wave + (i as f64) * 0.0001)
            } else if i < 717 {
                150.0 * (1.0 + wave + 561.0 * 0.0001 + ((i - 561) as f64) * 0.00045)
            } else {
                150.0
                    * (1.0
                        + wave
                        + 561.0 * 0.0001
                        + (717.0 - 561.0) * 0.00045
                        + ((i - 717) as f64) * 0.0021)
            };
            stable_btc_tracker.hydrate_external_hourly_bar("BTC/USDT", b_ts, btc_stable, 20_000_000.0, 0.2);
            stable_btc_tracker.hydrate_external_hourly_bar(sym, b_ts, sol_px, 5_000_000.0, 0.4);
            dumping_btc_tracker.hydrate_external_hourly_bar("BTC/USDT", b_ts, btc_dump, 20_000_000.0, 0.2);
            dumping_btc_tracker.hydrate_external_hourly_bar(sym, b_ts, sol_px, 5_000_000.0, 0.4);
        }

        let store = MarketStore::default();
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "USDC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel { price: dec!(0.9999), quantity: dec!(50000) }],
            asks: vec![PriceLevel { price: dec!(1.0001), quantity: dec!(50000) }],
            timestamp_ms: eval_h,
            sequence: eval_h as u64,
            source: FeedSource::LiveWs,
        });
        store.update_book(make_book(ExchangeId::Binance, sym, 173.4, 1.5, 1.0, eval_h));
        store.update_book(make_book(ExchangeId::Hyperliquid, sym, 173.4, 1.5, 1.0, eval_h));
        store.update_book(make_book(ExchangeId::Binance, "BTC/USDT", 41_600.0, 1.5, 1.0, eval_h));
        store.update_funding(FundingRateTick {
            exchange: ExchangeId::Binance,
            symbol: sym.to_string(),
            funding_rate: dec!(0.00005),
            mark_price: dec!(173.4),
            index_price: dec!(173.4),
            next_funding_time_ms: eval_h + hour_ms,
            timestamp_ms: eval_h,
            source: FeedSource::LiveWs,
        });
        let enabled = cfg.exchanges.enabled_exchanges();
        let pf = crate::execution::portfolio::AccountPortfolio::new_paper(&cfg.paper, &enabled);
        let ctx = RangingEvalContext {
            store: &store,
            exchanges: &cfg.exchanges,
            portfolio: &pf,
            spec_provider: None,
            instance_order_notional_usd: None,
            instance_min_net_spread_bps: None,
            now_ms: eval_h,
        };

        let stable_snaps = stable_btc_tracker.sample_universe(
            &[sym.to_string(), "BTC/USDT".to_string()],
            &store,
            &cfg.exchanges,
            eval_h,
        );
        let sol_stable = stable_snaps.iter().find(|x| x.symbol == sym).unwrap();
        let opp = evaluate_mtf_trend_trailing(sol_stable, &stable_btc_tracker, &ctx)
            .expect("BTC 30d 为负但 72h 企稳时，独立多周期强势个币必须触发 coin_bull_long");
        assert_eq!(opp.legs[0].side, Side::Buy);
        assert!(opp.route_key.ends_with(":coin_bull_long"));
        assert!(opp.raw_spread_bps >= dec!(70.0) && opp.raw_spread_bps <= dec!(89.25));

        let dump_snaps = dumping_btc_tracker.sample_universe(
            &[sym.to_string(), "BTC/USDT".to_string()],
            &store,
            &cfg.exchanges,
            eval_h,
        );
        let sol_dump = dump_snaps.iter().find(|x| x.symbol == sym).unwrap();
        assert!(
            evaluate_mtf_trend_trailing(sol_dump, &dumping_btc_tracker, &ctx).is_none(),
            "BTC 72h 仍在下行（z72 < 0.25）且正费率时不得触发 coin_bull_long"
        );
    }

    #[test]
    fn mtf_cta_stays_flat_during_sideways_chop() {
        let cfg = SystemConfig::default();
        let store = MarketStore::new();
        let mut tracker = RollingFeatureTracker::default();
        let sym = "ETH/USDT";
        let t0 = 1_750_200_000_000_i64;
        let mut chop_hits = 0usize;
        // 构造 80 分钟 ±35bps 锯齿震荡横盘，验证严格 EMA 排列与 ER>=0.46 过滤掉全部假突破
        for m in 0..80i64 {
            let ts = t0 + m * 60_000;
            let wave = match m % 6 {
                0 => 0.0,
                1 => 0.0022,
                2 => 0.0035,
                3 => 0.0005,
                4 => -0.0028,
                _ => -0.0012,
            };
            let mid = 3000.0 * (1.0 + wave);
            store.update_book(make_book(ExchangeId::Binance, sym, mid, 1.5, 1.0, ts));
            store.update_book(make_book(ExchangeId::Hyperliquid, sym, mid, 1.5, 1.0, ts));
            let snaps = tracker.sample_universe(&[sym.to_string()], &store, &cfg.exchanges, ts);
            let enabled = cfg.exchanges.enabled_exchanges();
            let pf = crate::execution::portfolio::AccountPortfolio::new_paper(&cfg.paper, &enabled);
            let ctx = RangingEvalContext {
                store: &store,
                exchanges: &cfg.exchanges,
                portfolio: &pf,
                spec_provider: None,
                instance_order_notional_usd: None,
                instance_min_net_spread_bps: None,
                now_ms: ts,
            };
            if let Some(s) = snaps.iter().find(|x| x.symbol == sym) {
                if evaluate_mtf_trend_trailing(s, &tracker, &ctx).is_some() {
                    chop_hits += 1;
                }
            }
        }
        assert_eq!(chop_hits, 0, "锯齿震荡横盘期 QuantMtfTrendTrailing 必须零假突破开仓");
    }

    #[test]
    fn optional_live_parquet_oos_benchmark_for_three_swing_strategies() {
        let Ok(dir) = std::env::var("ARB_LIVE_PARQUET_VERIFY_DIR") else {
            return;
        };
        let lab = BacktestAndDecayLab::new();
        let req_algos = [
            AlgorithmId::QuantMtfTrendTrailing,
            AlgorithmId::QuantOiFundingSqueeze,
            AlgorithmId::QuantCvdAbsorptionDivergence,
            AlgorithmId::QuantBollingerLimitFade,
        ];
        for algo in req_algos {
            let min_edge = if algo.is_single_leg_passive_maker() {
                dec!(6.0)
            } else {
                dec!(12.0)
            };
            let report = lab.run_parquet_replay_backtest(
                BacktestRequest {
                    symbol: String::new(),
                    archetype: algo.archetype_key().to_string(),
                    initial_capital_usd: dec!(100),
                    order_notional_usd: dec!(25),
                    min_net_spread_bps: min_edge,
                    network_latency_ms: 80,
                    fee_bps_per_leg: dec!(4.0),
                    ticks_count: 150_000,
                },
                std::path::Path::new(&dir),
            );
            println!(
                "[SWING_PARQUET_OOS] algo={} ticks={} signals={} trades={} win_rate={:.1}% gross=${:.2} fees=${:.2} net=${:.2} sharpe={:.2} max_dd=${:.2}",
                algo.archetype_key(),
                report.ticks_replayed,
                report.total_signals,
                report.executed_trades,
                report.win_rate_pct,
                report.gross_pnl_usd,
                report.total_fees_usd,
                report.net_pnl_usd,
                report.sharpe_ratio,
                report.max_drawdown_usd,
            );
        }
    }
}
