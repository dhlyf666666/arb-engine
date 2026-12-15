//! 三套中周期波段信号与追踪止盈（Medium-Horizon Swing Signal + Chandelier ATR Trailing Stop）策略引擎：
//! 1. `QuantMtfTrendTrailing` (`quant_mtf_cta:`): 多周期（15m/1h/4h）EMA 同向共振 + Kaufman 效率比 + 30m Donchian 突破追踪止盈；
//! 2. `QuantOiFundingSqueeze` (`quant_oi_squeeze:`): 中周期持仓量（OI）异动 + 资金费率/预言机溢价拥挤度双向逼空/踩踏；
//! 3. `QuantCvdAbsorptionDivergence` (`quant_cvd_div:`): 主动成交量差（CVD）吸收背离 + 十档挂单墙共振被动 `Post-Only` 反转。

use rust_decimal::prelude::ToPrimitive;
use uuid::Uuid;

use crate::quant::ranging::{
    build_single_leg_passive_opportunity, fx_cushion_for, is_same_side_inventory_saturated,
    select_best_passive_maker_perp_quote, PassiveSignalSpec, RangingEvalContext,
};
use crate::quant::strategy::{
    build_quant_leg, f64_to_dec, quote_venue_perp_leg_strict, QuantExecVenueQuote, BPS_SCALE_F64,
    DEFAULT_QUANT_NOTIONAL_USD,
};
use crate::quant::{RollingFeatureTracker, SwingHorizonSnapshot, SymbolFeatureSnapshot};
use crate::types::{AlgorithmId, ArbitrageOpportunity, ExchangeId, Side};

const MTF_MIN_WARM_MINUTES: usize = 60;
const MTF_MIN_1H_TREND_BPS: f32 = 32.0;
const MTF_MAX_EMA15_EXTENSION_BPS: f32 = 82.0;
const MTF_MIN_ER_30M: f32 = 0.46;
const MTF_MIN_ATR_15M_BPS: f32 = 8.0;
const MTF_MAX_SPREAD_BPS: f32 = 8.5;
const MTF_MIN_DEPTH5_LOG: f32 = 9.0;
const MTF_MIN_30M_MOVE_BPS: f32 = 30.0;
const MTF_MIN_15M_CONFIRM_BPS: f32 = 18.0;
const MTF_MIN_5M_CONFIRM_BPS: f32 = 4.0;
const MTF_MAX_CROWDED_FUNDING_BPS: f32 = 12.0;
const MTF_MAX_CROWDED_HOURLY_FUNDING_BPS: f32 = 2.0;
const MTF_MIN_NET_BPS: f32 = 12.0;

const OI_SQUEEZE_MAX_SPREAD_BPS: f32 = 9.0;
const OI_SQUEEZE_MIN_DEPTH5_LOG: f32 = 8.0;
const OI_SQUEEZE_MIN_ER_30M: f32 = 0.28;
const OI_SQUEEZE_MIN_15M_MOVE_BPS: f32 = 24.0;
const OI_SQUEEZE_MIN_5M_CONFIRM_BPS: f32 = 8.0;
const OI_SQUEEZE_MIN_15M_OI_BUILD_PCT: f32 = 0.75;
const OI_SQUEEZE_MIN_1H_OI_BUILD_PCT: f32 = 1.40;
const OI_SQUEEZE_FLUSH_OI_DROP_PCT: f32 = -1.80;
const OI_SQUEEZE_FLUSH_MIN_MOVE_BPS: f32 = 52.0;
const OI_SQUEEZE_MIN_NET_BPS: f32 = 12.0;

const CVD_DIV_MAX_SPREAD_BPS: f32 = 8.5;
const CVD_DIV_MIN_DEPTH5_LOG: f32 = 8.2;
const CVD_DIV_MIN_HALF_DIVERGENCE: f32 = 0.24;
const CVD_DIV_MIN_15M_EXTENSION_BPS: f32 = 20.0;
const CVD_DIV_MIN_OBI10_WALL: f32 = 0.16;
const CVD_DIV_MAX_1H_RUNAWAY_BPS: f32 = 70.0;
const CVD_DIV_MAX_TREND_ER: f32 = 0.42;
const CVD_DIV_ADVERSE_SELECTION_BPS: f32 = 3.2;
const CVD_DIV_MIN_NET_BPS: f32 = 8.0;

/// 波段策略流动性交易所优选顺序（优先低 Taker 费率合约主所）。
const SWING_TAKER_VENUES: [ExchangeId; 6] = [
    ExchangeId::Hyperliquid,
    ExchangeId::Binance,
    ExchangeId::Okx,
    ExchangeId::Bybit,
    ExchangeId::Hotcoin,
    ExchangeId::Astralx,
];

/// 波段策略 1 (`quant_mtf_cta:`): 多周期（15m/1h/4h）EMA 共振 + Kaufman 效率比 + 30m Donchian 突破顺势追踪。
pub(crate) fn evaluate_mtf_trend_trailing(
    s: &SymbolFeatureSnapshot,
    tracker: &RollingFeatureTracker,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    if !is_liquid_for_swing(s, MTF_MAX_SPREAD_BPS, MTF_MIN_DEPTH5_LOG) {
        return None;
    }
    let cur_mid = 0.5 * (s.best_bid + s.best_ask) * s.quote_to_usdt_fx;
    let sw = tracker.compute_swing_horizon_snapshot(&s.symbol, cur_mid, ctx.now_ms)?;
    if sw.warm_minutes < MTF_MIN_WARM_MINUTES
        || sw.efficiency_ratio_30m < MTF_MIN_ER_30M
        || sw.atr_15m_bps < MTF_MIN_ATR_15M_BPS
    {
        return None;
    }

    let (side, dir_key, reason_zh) = select_mtf_trend_side(s, &sw, cur_mid)?;
    let quote = select_best_swing_taker_quote(&s.symbol, side, DEFAULT_QUANT_NOTIONAL_USD, ctx)?;
    let fx_cushion = fx_cushion_for(quote.exchange, &s.symbol);
    let cost_bps = 2.0 * quote.fee_bps + quote.spread_bps + fx_cushion + quote.tick_drag_bps;
    let gross_bps = (sw.atr_15m_bps * 2.4
        + sw.ret_30m_bps.abs() * 0.45
        + sw.efficiency_ratio_30m * 28.0)
        .clamp(0.0, 180.0);
    let net_bps = gross_bps - cost_bps;
    if net_bps < MTF_MIN_NET_BPS {
        return None;
    }

    Some(build_swing_taker_opportunity(
        AlgorithmId::QuantMtfTrendTrailing,
        format!("quant_mtf_cta:{}:{}:{}", s.symbol, quote.exchange.as_str(), dir_key),
        format!(
            "[多周期波段CTA] {} {:?} {} ({} | ER={:.2}, ATR15m={:.1}bps, 30m={:+.1}bps => 净+{:.1}bps)",
            s.symbol, side, quote.exchange, reason_zh, sw.efficiency_ratio_30m, sw.atr_15m_bps, sw.ret_30m_bps, net_bps
        ),
        &s.symbol,
        side,
        gross_bps,
        cost_bps,
        net_bps,
        &quote,
        ctx.now_ms,
    ))
}

fn select_mtf_trend_side(
    s: &SymbolFeatureSnapshot,
    sw: &SwingHorizonSnapshot,
    cur_mid: f64,
) -> Option<(Side, &'static str, &'static str)> {
    let ema15_ext_bps =
        (((cur_mid - sw.ema_15m).abs() / sw.ema_15m.max(1e-12)) * 10_000.0) as f32;
    if ema15_ext_bps > MTF_MAX_EMA15_EXTENSION_BPS {
        return None;
    }
    let long_aligned = cur_mid > sw.ema_15m
        && sw.ema_15m > sw.ema_1h
        && sw.ema_1h >= sw.ema_4h
        && sw.ret_1h_bps >= MTF_MIN_1H_TREND_BPS
        && sw.ret_30m_bps >= MTF_MIN_30M_MOVE_BPS
        && cur_mid >= sw.donchian_high_30m * 0.9998
        && sw.ret_15m_bps >= MTF_MIN_15M_CONFIRM_BPS
        && s.ret_5m_bps >= MTF_MIN_5M_CONFIRM_BPS
        && (sw.cvd_5m_norm >= 0.08 || s.obi_top5 >= 0.12)
        && s.funding_rate_bps <= MTF_MAX_CROWDED_FUNDING_BPS
        && s.hl_hourly_funding_bps <= MTF_MAX_CROWDED_HOURLY_FUNDING_BPS;
    if long_aligned {
        return Some((Side::Buy, "long", "15m/1h/4h多头共振+30m通道上破"));
    }

    let short_aligned = cur_mid < sw.ema_15m
        && sw.ema_15m < sw.ema_1h
        && sw.ema_1h <= sw.ema_4h
        && sw.ret_1h_bps <= -MTF_MIN_1H_TREND_BPS
        && sw.ret_30m_bps <= -MTF_MIN_30M_MOVE_BPS
        && cur_mid <= sw.donchian_low_30m * 1.0002
        && sw.ret_15m_bps <= -MTF_MIN_15M_CONFIRM_BPS
        && s.ret_5m_bps <= -MTF_MIN_5M_CONFIRM_BPS
        && (sw.cvd_5m_norm <= -0.08 || s.obi_top5 <= -0.12)
        && s.funding_rate_bps >= -MTF_MAX_CROWDED_FUNDING_BPS
        && s.hl_hourly_funding_bps >= -MTF_MAX_CROWDED_HOURLY_FUNDING_BPS;
    if short_aligned {
        return Some((Side::Sell, "short", "15m/1h/4h空头共振+30m通道下破"));
    }
    None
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
    let quote = select_best_swing_taker_quote(&s.symbol, side, DEFAULT_QUANT_NOTIONAL_USD, ctx)?;
    let fx_cushion = fx_cushion_for(quote.exchange, &s.symbol);
    let cost_bps = 2.0 * quote.fee_bps + quote.spread_bps + fx_cushion + quote.tick_drag_bps;
    let net_bps = raw_gross_bps - cost_bps;
    if net_bps < OI_SQUEEZE_MIN_NET_BPS {
        return None;
    }

    Some(build_swing_taker_opportunity(
        AlgorithmId::QuantOiFundingSqueeze,
        format!("quant_oi_squeeze:{}:{}:{}", s.symbol, quote.exchange.as_str(), dir_key),
        format!(
            "[OI费率逼空波段] {} {:?} {} ({} | OI15m={:+.2}%, 费率={:+.2}bps, 15m={:+.1}bps => 净+{:.1}bps)",
            s.symbol, side, quote.exchange, reason_zh, sw.oi_change_15m_pct, s.hl_hourly_funding_bps, sw.ret_15m_bps, net_bps
        ),
        &s.symbol,
        side,
        raw_gross_bps,
        cost_bps,
        net_bps,
        &quote,
        ctx.now_ms,
    ))
}

fn select_oi_squeeze_side(
    s: &SymbolFeatureSnapshot,
    sw: &SwingHorizonSnapshot,
    cur_mid: f64,
) -> Option<(Side, &'static str, &'static str, f32)> {
    let oi_expanding = sw.oi_change_15m_pct >= OI_SQUEEZE_MIN_15M_OI_BUILD_PCT
        || sw.oi_change_1h_pct >= OI_SQUEEZE_MIN_1H_OI_BUILD_PCT
        || s.hl_oi_change_5m_pct >= 0.70;
    let crowded_shorts = s.hl_hourly_funding_bps <= -0.40
        || s.funding_rate_bps <= -3.0
        || s.hl_oracle_premium_bps <= -8.0;
    let crowded_longs = s.hl_hourly_funding_bps >= 0.45
        || s.funding_rate_bps >= 3.2
        || s.hl_oracle_premium_bps >= 8.5;

    if sw.efficiency_ratio_30m >= OI_SQUEEZE_MIN_ER_30M
        && oi_expanding
        && crowded_shorts
        && cur_mid >= sw.ema_1h
        && sw.ret_15m_bps >= OI_SQUEEZE_MIN_15M_MOVE_BPS
        && s.ret_5m_bps >= OI_SQUEEZE_MIN_5M_CONFIRM_BPS
        && (sw.cvd_5m_norm >= 0.10 || s.obi_top5 >= 0.14)
    {
        let gross = (sw.ret_15m_bps.abs() * 0.75
            + sw.oi_change_15m_pct.abs() * 14.0
            + s.hl_oracle_premium_bps.abs() * 1.6
            + sw.atr_15m_bps * 1.4)
            .clamp(0.0, 170.0);
        return Some((Side::Buy, "long", "负费率增仓站上1h均线空头逼空", gross));
    }

    if sw.efficiency_ratio_30m >= OI_SQUEEZE_MIN_ER_30M
        && oi_expanding
        && crowded_longs
        && cur_mid <= sw.ema_1h
        && sw.ret_15m_bps <= -OI_SQUEEZE_MIN_15M_MOVE_BPS
        && s.ret_5m_bps <= -OI_SQUEEZE_MIN_5M_CONFIRM_BPS
        && (sw.cvd_5m_norm <= -0.10 || s.obi_top5 <= -0.14)
    {
        let gross = (sw.ret_15m_bps.abs() * 0.75
            + sw.oi_change_15m_pct.abs() * 14.0
            + s.hl_oracle_premium_bps.abs() * 1.6
            + sw.atr_15m_bps * 1.4)
            .clamp(0.0, 170.0);
        return Some((Side::Sell, "short", "正费率增仓跌破1h均线多头踩踏", gross));
    }

    select_oi_flush_exhaustion_side(s, sw)
}

fn select_oi_flush_exhaustion_side(
    s: &SymbolFeatureSnapshot,
    sw: &SwingHorizonSnapshot,
) -> Option<(Side, &'static str, &'static str, f32)> {
    if sw.oi_change_15m_pct > OI_SQUEEZE_FLUSH_OI_DROP_PCT {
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
    if !is_liquid_for_swing(s, CVD_DIV_MAX_SPREAD_BPS, CVD_DIV_MIN_DEPTH5_LOG) {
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

    let quote = select_best_passive_maker_perp_quote(&s.symbol, side, DEFAULT_QUANT_NOTIONAL_USD, ctx)?;
    if is_same_side_inventory_saturated(ctx.portfolio, quote.exchange, &s.symbol, side, s.mid_price_usd) {
        return None;
    }
    let fx_cushion = fx_cushion_for(quote.exchange, &s.symbol);
    let expected_exit_fee = 0.50 * quote.maker_fee_bps + 0.50 * quote.taker_fee_bps;
    let cost_bps = quote.maker_fee_bps
        + expected_exit_fee
        + CVD_DIV_ADVERSE_SELECTION_BPS
        + quote.tick_drag_bps
        + fx_cushion;
    let gross_bps = (sw.ret_15m_bps.abs() * 0.62
        + sw.cvd_half_divergence.abs() * 34.0
        + s.obi_top10.abs() * 14.0
        + quote.spread_bps * 0.45)
        .clamp(0.0, 140.0);
    let net_bps = gross_bps - cost_bps;
    if net_bps < CVD_DIV_MIN_NET_BPS {
        return None;
    }

    Some(build_single_leg_passive_opportunity(
        PassiveSignalSpec {
            algo: AlgorithmId::QuantCvdAbsorptionDivergence,
            route_key: format!("quant_cvd_div:{}:{}:{}", s.symbol, dir_key, quote.exchange.as_str()),
            summary: format!(
                "[CVD背离吸收] {} {:?} {} ({} | div={:+.2}, 15m={:+.1}bps, OBI10={:+.2} => 净+{:.1}bps)",
                s.symbol, side, quote.exchange, reason_zh, sw.cvd_half_divergence, sw.ret_15m_bps, s.obi_top10, net_bps
            ),
            symbol: &s.symbol,
            side,
            gross_bps,
            cost_bps,
            net_bps,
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
    let macro_downtrend = sw.ret_1h_bps <= -CVD_DIV_MAX_1H_RUNAWAY_BPS
        || (cur_mid < sw.ema_1h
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

    let macro_uptrend = sw.ret_1h_bps >= CVD_DIV_MAX_1H_RUNAWAY_BPS
        || (cur_mid > sw.ema_1h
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

fn select_best_swing_taker_quote(
    symbol: &str,
    side: Side,
    notional_usd: f64,
    ctx: &RangingEvalContext<'_>,
) -> Option<QuantExecVenueQuote> {
    let mut best: Option<QuantExecVenueQuote> = None;
    for ex in SWING_TAKER_VENUES {
        let cfg = ctx.exchanges.get(ex);
        if !cfg.enabled {
            continue;
        }
        let fee_bps = cfg.perp_taker_fee_bps.to_f32().unwrap_or(5.0);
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
        if best.as_ref().is_none_or(|cur| q.fee_bps < cur.fee_bps) {
            best = Some(q);
        }
    }
    best
}

#[allow(clippy::too_many_arguments)]
fn build_swing_taker_opportunity(
    algo: AlgorithmId,
    route_key: String,
    summary: String,
    symbol: &str,
    side: Side,
    gross_bps: f32,
    cost_bps: f32,
    net_bps: f32,
    quote: &QuantExecVenueQuote,
    now_ms: i64,
) -> ArbitrageOpportunity {
    let notional_usd = (quote.qty_dec * quote.avg_px_dec * quote.quote_fx_dec).round_dp(2);
    let profit_usd = (notional_usd * f64_to_dec((net_bps as f64) / BPS_SCALE_F64, 8)).round_dp(4);
    ArbitrageOpportunity {
        id: Uuid::new_v4(),
        strategy: algo.strategy_kind(),
        algorithm: Some(algo),
        route_key,
        summary,
        gross_edge_bps: f64_to_dec(gross_bps as f64, 2),
        estimated_fees_bps: f64_to_dec(cost_bps as f64, 2),
        net_edge_bps: f64_to_dec(net_bps as f64, 2),
        notional_usd,
        expected_profit_usd: profit_usd,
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backtest::{BacktestAndDecayLab, BacktestRequest, HistoricalMarketTick};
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

        // 2. 构造 65 分钟多头趋势 + 负费率 OI 增仓逼空，校验 <60m 预热不误发 MTF CTA，>=60m 触发 MTF CTA 与 OI Squeeze
        let mut mtf_hits = 0usize;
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
            let ctx = RangingEvalContext {
                store: &store,
                exchanges: &cfg.exchanges,
                portfolio: None,
                spec_provider: None,
                now_ms: ts,
            };
            if let Some(s) = snaps.iter().find(|x| x.symbol == sym) {
                if m < 59 {
                    assert!(
                        evaluate_mtf_trend_trailing(s, &tracker, &ctx).is_none(),
                        "MTF CTA 在真实预热不足 60 分钟时必须 Fail-Closed"
                    );
                } else if evaluate_mtf_trend_trailing(s, &tracker, &ctx).is_some() {
                    mtf_hits += 1;
                }
                if evaluate_oi_funding_squeeze(s, &tracker, &ctx).is_some() {
                    oi_hits += 1;
                }
            }
        }
        assert!(mtf_hits > 0, "多周期顺势段必须触发 QuantMtfTrendTrailing");
        assert!(oi_hits > 0, "负费率增仓逼空段必须触发 QuantOiFundingSqueeze");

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
            let ctx = RangingEvalContext {
                store: &store,
                exchanges: &cfg.exchanges,
                portfolio: None,
                spec_provider: None,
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

    #[test]
    fn swing_strategies_generate_positive_net_backtest_pnl_with_trailing_stop() {
        let lab = BacktestAndDecayLab::new();
        let sym = "SOL/USDT";
        let t0 = 1_750_100_000_000_i64;
        let mut ticks = Vec::new();
        // 构造 200 分钟波段行情：60m 真实预热盘整 -> 45m 单边主升浪 (+4.8%) -> 35m 回撤 (-2.0%) -> 60m 企稳反弹
        for m in 0..200i64 {
            let ts = t0 + m * 60_000;
            let (mid_f, bm, am, oi, hr_fund, prem) = if m < 60 {
                (150.0 + ((m % 3) as f64 - 1.0) * 0.08, 1.0, 1.0, 10_000.0, 0.0, 0.0)
            } else if m < 105 {
                let k = (m - 60) as f64;
                (150.0 + k * 0.16, 2.2, 0.7, 10_000.0 + k * 25.0, -0.55, -7.5)
            } else if m < 140 {
                let k = (m - 105) as f64;
                (157.20 - k * 0.09, 0.8, 1.7, 11_125.0 - k * 10.0, 0.15, 2.0)
            } else {
                let k = (m - 140) as f64;
                (154.05 + k * 0.12, 2.0, 0.8, 10_800.0 + k * 10.0, -0.20, -3.0)
            };
            let mid = Decimal::from_f64(mid_f).unwrap().round_dp(4);
            let hs = (mid * dec!(0.0001)).round_dp(4);
            let bq = Decimal::from_f64(400.0 * bm).unwrap().round_dp(2);
            let aq = Decimal::from_f64(400.0 * am).unwrap().round_dp(2);
            ticks.push(HistoricalMarketTick {
                timestamp_ms: ts,
                symbol: sym.to_string(),
                buy_exchange: ExchangeId::Hyperliquid,
                buy_instrument: InstrumentType::Perp,
                buy_bid: mid - hs,
                buy_ask: mid + hs,
                buy_bid_qty: bq,
                buy_ask_qty: aq,
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Perp,
                sell_bid: mid - hs,
                sell_ask: mid + hs,
                sell_bid_qty: bq,
                sell_ask_qty: aq,
                funding_rate_bps: Decimal::from_f64(hr_fund * 8.0).unwrap().round_dp(3),
                open_interest_base: Some(Decimal::from_f64(oi).unwrap().round_dp(2)),
                hl_oracle_premium_bps: Some(Decimal::from_f64(prem).unwrap().round_dp(2)),
                hl_hourly_funding_bps: Some(Decimal::from_f64(hr_fund).unwrap().round_dp(3)),
                ..Default::default()
            });
        }

        let report = lab.run_historical_tick_replay(
            BacktestRequest {
                symbol: sym.to_string(),
                archetype: AlgorithmId::QuantMtfTrendTrailing.archetype_key().to_string(),
                initial_capital_usd: dec!(10000),
                order_notional_usd: dec!(500),
                min_net_spread_bps: dec!(12.0),
                network_latency_ms: 80,
                fee_bps_per_leg: dec!(4.0),
                ticks_count: ticks.len(),
            },
            &ticks,
        );
        assert!(report.executed_trades > 0, "MTF 波段回测应触发真实开仓");
        assert!(
            report.net_pnl_usd > Decimal::ZERO,
            "单边趋势段经追踪止盈后净收益应为正，实际 pnl={}",
            report.net_pnl_usd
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
            let ctx = RangingEvalContext {
                store: &store,
                exchanges: &cfg.exchanges,
                portfolio: None,
                spec_provider: None,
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
