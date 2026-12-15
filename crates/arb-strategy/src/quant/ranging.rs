//! 四套震荡市（Ranging / Mean-Reverting Regime）机构级量化与被动做市策略引擎：
//! 1. `QuantAdaptiveGrid` (`quant_grid:`): 带趋势破位硬熔断的动态波动率 ATR 被动网格（`Post-Only` Maker）；
//! 2. `QuantPairMeanReversion` (`quant_pair_mr:`): 同所双永续协整板块配对统计均值回归（剥离大盘 Beta）；
//! 3. `QuantBollingerLimitFade` (`quant_bb_fade:`): 通道极值与十档挂单墙共振被动接针反转（`Post-Only` Maker）；
//! 4. `QuantAsMarketMaker` (`quant_as_mm:`): Avellaneda-Stoikov 库存偏斜被动做市（`Post-Only` Maker + 实时库存均值回归）。

use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::ExchangesConfig;
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::plugin::{quantize_leg_price, quantize_leg_qty_floor, MarketSpecProvider};
use crate::quant::strategy::{
    build_quant_leg, f64_to_dec, quote_venue_perp_leg_strict, venue_settles_in_usdc,
    BPS_SCALE_F64, CROSS_STABLE_QUANT_FX_CUSHION_BPS, DEFAULT_QUANT_NOTIONAL_USD,
};
use crate::quant::{PairCointegrationStats, RollingFeatureTracker, SymbolFeatureSnapshot};
use crate::types::{
    split_symbol, AlgorithmId, ArbitrageOpportunity, ExchangeId, InstrumentType, Side,
    StrategyKind,
};

const MIN_GRID_WARM_BARS: usize = 8;
const GRID_MAX_ABS_ZSCORE: f32 = 2.15;
const GRID_MIN_TRIGGER_ZSCORE: f32 = 1.45;
const GRID_MIN_VOL_5M_BPS: f32 = 8.5;
const GRID_MAX_BTC_1M_RET_BPS: f32 = 8.5;
const GRID_MAX_SPREAD_BPS: f32 = 4.5;
const GRID_MIN_DEPTH5_LOG: f32 = 8.8;
const GRID_MIN_OBI5_INFLECTION: f32 = 0.16;
const GRID_MIN_OBI10_INFLECTION: f32 = 0.14;
const GRID_MAX_ADVERSE_OFI: f32 = 0.15;
const GRID_ADVERSE_SELECTION_BPS: f32 = 3.2;
const GRID_MIN_NET_BPS: f32 = 5.5;

const PAIR_MR_MIN_ZSCORE: f32 = 2.40;
const PAIR_MR_MIN_SPREAD_DEV_BPS: f32 = 36.0;
const PAIR_MR_MIN_CURATED_CORR: f64 = 0.40;
const PAIR_MR_MAX_LEG_SPREAD_BPS: f32 = 5.0;
const PAIR_MR_MAX_1M_IDIOSYNCRATIC_SHOCK_BPS: f32 = 170.0;
const PAIR_MR_LEG_BASE_NOTIONAL_USD: f64 = 500.0;
const PAIR_MR_MIN_NET_BPS: f32 = 5.5;

const BB_FADE_MIN_WARM_BARS: usize = 8;
const BB_FADE_ZSCORE_THRESHOLD: f32 = 2.20;
const BB_FADE_MIN_5M_MOVE_BPS: f32 = 18.0;
const BB_FADE_MAX_SPREAD_BPS: f32 = 8.5;
const BB_FADE_MIN_DEPTH5_LOG: f32 = 8.5;
const BB_FADE_MIN_OBI10_WALL: f32 = 0.20;
const BB_FADE_MAX_ADVERSE_OFI: f32 = 0.38;
const BB_FADE_MAX_BTC_1M_SHOCK_BPS: f32 = 11.5;
const BB_FADE_ADVERSE_SELECTION_BPS: f32 = 3.8;
const BB_FADE_MIN_NET_BPS: f32 = 7.5;
const BB_FADE_MAX_TREND_ER_30M: f32 = 0.38;
const BB_FADE_MAX_30M_TREND_MOVE_BPS: f32 = 75.0;
/// 被动挂单允许的最大单跳粒度（bps）：超过 3.5 bps/tick（如 $0.097 的 ARB 一跳 10.3 bps）的粗粒度低价币直接跳过。
const MAX_PASSIVE_SINGLE_TICK_BPS: f32 = 3.5;

const AS_MM_MIN_WARM_BARS: usize = 6;
const AS_MM_MAX_SPREAD_BPS: f32 = 4.2;
const AS_MM_MIN_DEPTH5_LOG: f32 = 8.9;
const AS_MM_MAX_ABS_OFI: f32 = 0.28;
const AS_MM_MAX_ABS_VAMP_BPS: f32 = 1.05;
const AS_MM_MAX_BTC_1M_RET_BPS: f32 = 5.5;
const AS_MM_MAX_ABS_ZSCORE: f32 = 1.75;
const AS_MM_MAX_ABS_RET_1M_BPS: f32 = 26.0;
const AS_MM_MAX_ABS_RET_5M_BPS: f32 = 52.0;
const AS_MM_MIN_VOL_5M_BPS: f32 = 8.0;
const AS_MM_MAX_VOL_5M_BPS: f32 = 135.0;
const AS_MM_RISK_AVERSION_GAMMA: f32 = 0.52;
const AS_MM_INVENTORY_NORM_USD: f64 = 500.0;
const AS_MM_MIN_TILT_BPS: f32 = 3.7;
const AS_MM_ADVERSE_SELECTION_BPS: f32 = 3.6;
const AS_MM_MIN_NET_BPS: f32 = 4.5;

/// 同板块高经济相关性候选配对池（按基础币符号匹配 `/USDT` 或 `/USDC` 永续合约）。
const CURATED_SECTOR_PAIRS: [(&str, &str); 12] = [
    ("OP", "ARB"),
    ("SOL", "AVAX"),
    ("ETH", "BTC"),
    ("UNI", "AAVE"),
    ("SUI", "NEAR"),
    ("LINK", "DOT"),
    ("LTC", "BCH"),
    ("DOGE", "XRP"),
    ("APT", "SUI"),
    ("XRP", "ADA"),
    ("BNB", "ETH"),
    ("STRK", "ZK"),
];

/// 按 Maker 费率优先级的流动性交易所枚举序列。
const PASSIVE_MAKER_VENUES: [ExchangeId; 6] = [
    ExchangeId::Hyperliquid,
    ExchangeId::Binance,
    ExchangeId::Okx,
    ExchangeId::Bybit,
    ExchangeId::Hotcoin,
    ExchangeId::Astralx,
];

/// 震荡市策略评估只读上下文（收敛方法入参个数，显式传递行情、配置、库存与规格事实源）。
pub(crate) struct RangingEvalContext<'a> {
    pub store: &'a MarketStore,
    pub exchanges: &'a ExchangesConfig,
    pub portfolio: Option<&'a AccountPortfolio>,
    pub spec_provider: Option<&'a dyn MarketSpecProvider>,
    pub now_ms: i64,
}

/// 经严格盘口非交叉、五档深度与 `price_tick` 被动方向截断校验后的 `Post-Only` 合约挂单报价。
pub(crate) struct PassiveMakerPerpQuote {
    pub(crate) exchange: ExchangeId,
    pub(crate) limit_px_dec: Decimal,
    pub(crate) qty_dec: Decimal,
    pub(crate) quote_fx_dec: Decimal,
    pub(crate) maker_fee_bps: f32,
    pub(crate) taker_fee_bps: f32,
    pub(crate) spread_bps: f32,
    pub(crate) tick_drag_bps: f32,
}

/// 震荡策略 1 (`quant_grid:`): 带趋势破位硬熔断的动态波动率 ATR 被动网格（`Post-Only` Maker）。
pub(crate) fn evaluate_adaptive_atr_grid(
    s: &SymbolFeatureSnapshot,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    if !is_ranging_regime_safe_for_grid(s) {
        return None;
    }
    let grid_half_band_bps = (s.realized_vol_5m_bps * 1.30).clamp(18.0, 58.0);
    let composite_ofi = 0.65 * s.ofi_top5_norm + 0.35 * s.ofi_top1_norm;
    let (side, dir_key, reason_zh) = select_grid_oscillation_side(s, grid_half_band_bps, composite_ofi)?;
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
    let expected_exit_fee = 0.60 * quote.maker_fee_bps + 0.40 * quote.taker_fee_bps;
    let cost_bps = quote.maker_fee_bps
        + expected_exit_fee
        + GRID_ADVERSE_SELECTION_BPS
        + quote.tick_drag_bps
        + fx_cushion;
    let gross_bps = (grid_half_band_bps * 0.80 + quote.spread_bps * 0.50 + s.zscore_5m.abs() * 3.5)
        .clamp(0.0, 68.0);
    let net_bps = gross_bps - cost_bps;
    if net_bps < GRID_MIN_NET_BPS {
        return None;
    }

    Some(build_single_leg_passive_opportunity(
        PassiveSignalSpec {
            algo: AlgorithmId::QuantAdaptiveGrid,
            route_key: format!("quant_grid:{}:{}:{}", s.symbol, dir_key, quote.exchange.as_str()),
            summary: format!(
                "[ATR动态网格] {} {:?} {} ({} | Z={:+.2}, step={:.1}bps, net={:.1}bps)",
                s.symbol, side, quote.exchange, reason_zh, s.zscore_5m, grid_half_band_bps, net_bps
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

fn is_ranging_regime_safe_for_grid(s: &SymbolFeatureSnapshot) -> bool {
    if s.bars_count < MIN_GRID_WARM_BARS
        || s.best_ask <= 0.0
        || s.realized_vol_5m_bps < GRID_MIN_VOL_5M_BPS
        || s.spread_bps > GRID_MAX_SPREAD_BPS
        || s.depth_top5_usd_log < GRID_MIN_DEPTH5_LOG
    {
        return false;
    }
    let trend_limit_bps = (s.realized_vol_5m_bps * 1.95).max(36.0);
    s.zscore_5m.abs() <= GRID_MAX_ABS_ZSCORE
        && s.ret_5m_bps.abs() <= trend_limit_bps
        && s.btc_lead_ret_1m_bps.abs() <= GRID_MAX_BTC_1M_RET_BPS
}

fn select_grid_oscillation_side(
    s: &SymbolFeatureSnapshot,
    grid_half_band_bps: f32,
    composite_ofi: f32,
) -> Option<(Side, &'static str, &'static str)> {
    if grid_half_band_bps < 12.0 {
        return None;
    }
    // 强制足够箱体波动率 + 偏离均值 Z-Score + 动量减速与五档/十档挂单支撑拐点确认（剔除微幅死水盘并防止单边下跌接飞刀）。
    if s.zscore_5m <= -GRID_MIN_TRIGGER_ZSCORE
        && s.obi_top5 >= GRID_MIN_OBI5_INFLECTION
        && s.obi_top10 >= GRID_MIN_OBI10_INFLECTION
        && s.book_pressure_bps >= -0.01
        && composite_ofi >= -GRID_MAX_ADVERSE_OFI
    {
        Some((Side::Buy, "long", "箱体下轨企稳被动挂买回归"))
    } else if s.zscore_5m >= GRID_MIN_TRIGGER_ZSCORE
        && s.obi_top5 <= -GRID_MIN_OBI5_INFLECTION
        && s.obi_top10 <= -GRID_MIN_OBI10_INFLECTION
        && s.book_pressure_bps <= 0.01
        && composite_ofi <= GRID_MAX_ADVERSE_OFI
    {
        Some((Side::Sell, "short", "箱体上轨滞涨被动挂卖回归"))
    } else {
        None
    }
}

/// 震荡策略 2 (`quant_pair_mr:`): 同所双永续板块协整配对统计均值回归（对冲大盘单边插针）。
pub(crate) fn evaluate_cointegrated_pair_mr(
    snapshots: &[SymbolFeatureSnapshot],
    tracker: &RollingFeatureTracker,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    let candidates = collect_candidate_cointegrated_pairs(snapshots, tracker, ctx.now_ms);
    let mut best_opp: Option<ArbitrageOpportunity> = None;
    for (snap_a, snap_b, stats) in candidates {
        let Some(opp) = build_pair_mr_opportunity(snap_a, snap_b, stats, ctx) else {
            continue;
        };
        if best_opp
            .as_ref()
            .is_none_or(|cur| opp.net_edge_bps > cur.net_edge_bps)
        {
            best_opp = Some(opp);
        }
    }
    best_opp
}

fn collect_candidate_cointegrated_pairs<'a>(
    snapshots: &'a [SymbolFeatureSnapshot],
    tracker: &RollingFeatureTracker,
    now_ms: i64,
) -> Vec<(&'a SymbolFeatureSnapshot, &'a SymbolFeatureSnapshot, PairCointegrationStats)> {
    let mut out = Vec::new();
    for (i, a) in snapshots.iter().enumerate() {
        if a.spread_bps > PAIR_MR_MAX_LEG_SPREAD_BPS {
            continue;
        }
        for b in snapshots.iter().skip(i + 1) {
            if b.spread_bps > PAIR_MR_MAX_LEG_SPREAD_BPS
                || !is_curated_sector_pair(&a.symbol, &b.symbol)
                || (a.ret_1m_bps - b.ret_1m_bps).abs() > PAIR_MR_MAX_1M_IDIOSYNCRATIC_SHOCK_BPS
            {
                continue;
            }
            let mid_a_usd = 0.5 * (a.best_bid + a.best_ask) * a.quote_to_usdt_fx;
            let mid_b_usd = 0.5 * (b.best_bid + b.best_ask) * b.quote_to_usdt_fx;
            let Some(stats) = tracker.compute_pair_cointegration_stats(
                &a.symbol,
                &b.symbol,
                mid_a_usd,
                mid_b_usd,
                now_ms,
            ) else {
                continue;
            };
            if stats.return_corr >= PAIR_MR_MIN_CURATED_CORR
                && stats.zscore.abs() >= PAIR_MR_MIN_ZSCORE
                && stats.spread_dev_bps.abs() >= PAIR_MR_MIN_SPREAD_DEV_BPS
            {
                out.push((a, b, stats));
            }
        }
    }
    out
}

fn build_pair_mr_opportunity(
    snap_a: &SymbolFeatureSnapshot,
    snap_b: &SymbolFeatureSnapshot,
    stats: PairCointegrationStats,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    let (long_snap, short_snap, short_notional_usd) = if stats.zscore <= -PAIR_MR_MIN_ZSCORE {
        let hedge_usd = (PAIR_MR_LEG_BASE_NOTIONAL_USD * stats.beta).clamp(320.0, 780.0);
        (snap_a, snap_b, hedge_usd)
    } else {
        let inv_beta = (1.0 / stats.beta.max(0.35)).clamp(0.45, 2.20);
        let hedge_usd = (PAIR_MR_LEG_BASE_NOTIONAL_USD * inv_beta).clamp(320.0, 780.0);
        (snap_b, snap_a, hedge_usd)
    };

    let (venue, long_q, short_q) = select_shared_pair_perp_venue(
        &long_snap.symbol,
        &short_snap.symbol,
        PAIR_MR_LEG_BASE_NOTIONAL_USD,
        short_notional_usd,
        ctx,
    )?;
    let long_usd = long_q.qty_dec * long_q.avg_px_dec * long_q.quote_fx_dec;
    let short_usd = short_q.qty_dec * short_q.avg_px_dec * short_q.quote_fx_dec;
    let total_usd = (long_usd + short_usd).round_dp(2);
    if total_usd <= Decimal::ZERO {
        return None;
    }

    let w_long = (long_usd / total_usd).to_f32().unwrap_or(0.5);
    let w_short = (short_usd / total_usd).to_f32().unwrap_or(0.5);
    let cost_long = 2.0 * long_q.fee_bps + long_q.spread_bps + long_q.tick_drag_bps;
    let cost_short = 2.0 * short_q.fee_bps + short_q.spread_bps + short_q.tick_drag_bps;
    let fx_cushion = fx_cushion_for(venue, &long_snap.symbol).max(fx_cushion_for(venue, &short_snap.symbol));
    let cost_bps = w_long * cost_long + w_short * cost_short + fx_cushion;
    let gross_bps = (stats.spread_dev_bps.abs() * 0.44).clamp(0.0, 75.0);
    let net_bps = gross_bps - cost_bps;
    if net_bps < PAIR_MR_MIN_NET_BPS {
        return None;
    }

    let profit_usd = (total_usd * f64_to_dec((net_bps as f64) / BPS_SCALE_F64, 8)).round_dp(4);
    Some(ArbitrageOpportunity {
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: Some(AlgorithmId::QuantPairMeanReversion),
        route_key: format!(
            "quant_pair_mr:{}:{}:{}",
            long_snap.symbol,
            short_snap.symbol,
            venue.as_str()
        ),
        summary: format!(
            "[协整配对回归] Long {} / Short {} @ {} (Z={:+.2}, corr={:.2}, beta={:.2}, net={:.1}bps)",
            long_snap.symbol, short_snap.symbol, venue, stats.zscore, stats.return_corr, stats.beta, net_bps
        ),
        gross_edge_bps: f64_to_dec(gross_bps as f64, 2),
        estimated_fees_bps: f64_to_dec(cost_bps as f64, 2),
        net_edge_bps: f64_to_dec(net_bps as f64, 2),
        notional_usd: total_usd,
        expected_profit_usd: profit_usd,
        annualized_yield_pct: None,
        legs: vec![
            build_quant_leg(0, venue, &long_snap.symbol, Side::Buy, long_q.limit_px_dec, long_q.qty_dec),
            build_quant_leg(1, venue, &short_snap.symbol, Side::Sell, short_q.limit_px_dec, short_q.qty_dec),
        ],
        detected_at_ms: ctx.now_ms,
    })
}

/// 震荡策略 3 (`quant_bb_fade:`): 布林/肯特纳通道极值与十档挂单墙吸收共振被动接针反转（`Post-Only` Maker）。
pub(crate) fn evaluate_bollinger_limit_fade(
    s: &SymbolFeatureSnapshot,
    tracker: Option<&RollingFeatureTracker>,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    if s.bars_count < BB_FADE_MIN_WARM_BARS
        || s.best_ask <= 0.0
        || s.spread_bps > BB_FADE_MAX_SPREAD_BPS
        || s.depth_top5_usd_log < BB_FADE_MIN_DEPTH5_LOG
        || s.btc_lead_ret_1m_bps.abs() > BB_FADE_MAX_BTC_1M_SHOCK_BPS
    {
        return None;
    }
    let cur_mid = 0.5 * (s.best_bid + s.best_ask) * s.quote_to_usdt_fx;
    if let Some(sw) = tracker.and_then(|tr| tr.compute_swing_horizon_snapshot(&s.symbol, cur_mid, ctx.now_ms)) {
        if sw.efficiency_ratio_30m > BB_FADE_MAX_TREND_ER_30M
            || sw.ret_30m_bps.abs() > BB_FADE_MAX_30M_TREND_MOVE_BPS
        {
            return None;
        }
    }
    let (side, dir_key, reason_zh) = detect_bollinger_wall_fade_side(s)?;
    if ctx
        .store
        .detect_adverse_toxic_jump(s.primary_exchange, &s.symbol, side.opposite(), ctx.now_ms)
        .is_some()
    {
        return None;
    }

    let quote = select_best_passive_maker_perp_quote(&s.symbol, side, DEFAULT_QUANT_NOTIONAL_USD, ctx)?;
    let fx_cushion = fx_cushion_for(quote.exchange, &s.symbol);
    let cost_bps = quote.maker_fee_bps
        + quote.taker_fee_bps
        + BB_FADE_ADVERSE_SELECTION_BPS
        + quote.tick_drag_bps
        + fx_cushion;
    let swing_bps = s.ret_5m_bps.abs().max(s.ret_1m_bps.abs());
    let gross_bps = (swing_bps * 0.58 + s.obi_top10.abs() * 10.0 + quote.spread_bps * 0.50)
        .clamp(0.0, 75.0);
    let net_bps = gross_bps - cost_bps;
    if net_bps < BB_FADE_MIN_NET_BPS {
        return None;
    }

    Some(build_single_leg_passive_opportunity(
        PassiveSignalSpec {
            algo: AlgorithmId::QuantBollingerLimitFade,
            route_key: format!("quant_bb_fade:{}:{}:{}", s.symbol, dir_key, quote.exchange.as_str()),
            summary: format!(
                "[通道极值接针] {} {:?} {} ({} | Z={:+.2}, OBI10={:+.2}, net={:.1}bps)",
                s.symbol, side, quote.exchange, reason_zh, s.zscore_5m, s.obi_top10, net_bps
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

fn detect_bollinger_wall_fade_side(
    s: &SymbolFeatureSnapshot,
) -> Option<(Side, &'static str, &'static str)> {
    let down_move = (-s.ret_5m_bps).max(-s.ret_1m_bps);
    let up_move = s.ret_5m_bps.max(s.ret_1m_bps);
    let composite_ofi = 0.65 * s.ofi_top5_norm + 0.35 * s.ofi_top1_norm;
    let lower_band_absorbed = s.zscore_5m <= -BB_FADE_ZSCORE_THRESHOLD
        && down_move >= BB_FADE_MIN_5M_MOVE_BPS
        && s.obi_top10 >= BB_FADE_MIN_OBI10_WALL
        && s.book_pressure_bps >= 0.0
        && composite_ofi >= -BB_FADE_MAX_ADVERSE_OFI;
    let upper_band_absorbed = s.zscore_5m >= BB_FADE_ZSCORE_THRESHOLD
        && up_move >= BB_FADE_MIN_5M_MOVE_BPS
        && s.obi_top10 <= -BB_FADE_MIN_OBI10_WALL
        && s.book_pressure_bps <= 0.0
        && composite_ofi <= BB_FADE_MAX_ADVERSE_OFI;
    if lower_band_absorbed {
        Some((Side::Buy, "long", "下轨超卖+十档买墙吸收被动接多"))
    } else if upper_band_absorbed {
        Some((Side::Sell, "short", "上轨超买+十档卖墙压制被动接空"))
    } else {
        None
    }
}

/// 震荡策略 4 (`quant_as_mm:`): Avellaneda-Stoikov 库存偏斜被动做市（低毒流平静窗口 + 实时库存均值回归）。
pub(crate) fn evaluate_as_inventory_market_maker(
    s: &SymbolFeatureSnapshot,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    if !is_calm_regime_for_as_market_making(s) {
        return None;
    }
    let probe_venue = select_lowest_maker_fee_live_venue(&s.symbol, ctx)?;
    let inv_ratio = normalized_perp_inventory_ratio(
        ctx.portfolio,
        probe_venue,
        &s.symbol,
        s.mid_price_usd as f64,
    );
    let eff_vol_bps = s.realized_vol_5m_bps.clamp(8.0, 38.0);
    let inv_skew_bps = (-inv_ratio as f32) * AS_MM_RISK_AVERSION_GAMMA * eff_vol_bps;
    // 严格遵守正 Maker 费率所内的 Avellaneda-Stoikov 保留价不等式：零库存时必须具备 `|Z| >= 1.32`（`>= 5.0 bps` 保留价边际）且五档/十档挂单墙吸收确认才挂单，有库存时按 `-q * gamma * sigma` 主动倾斜加速库存回归零点。
    let reservation_edge_bps = inv_skew_bps - 3.8 * s.zscore_5m;
    if reservation_edge_bps.abs() < AS_MM_MIN_TILT_BPS {
        return None;
    }
    let (side, dir_key) = if reservation_edge_bps > 0.0 {
        let micro_ok = inv_ratio <= -0.30
            || (s.obi_top5 >= 0.18 && s.obi_top10 >= 0.16 && s.book_pressure_bps >= 0.03);
        if inv_ratio >= 0.95 || !micro_ok {
            return None;
        }
        (Side::Buy, "long")
    } else {
        let micro_ok = inv_ratio >= 0.30
            || (s.obi_top5 <= -0.18 && s.obi_top10 <= -0.16 && s.book_pressure_bps <= -0.03);
        if inv_ratio <= -0.95 || !micro_ok {
            return None;
        }
        (Side::Sell, "short")
    };
    if ctx
        .store
        .detect_adverse_toxic_jump(probe_venue, &s.symbol, side.opposite(), ctx.now_ms)
        .is_some()
    {
        return None;
    }

    let quote = quote_passive_maker_perp_leg(probe_venue, &s.symbol, side, DEFAULT_QUANT_NOTIONAL_USD, ctx)?;
    let spread_capture_bps =
        0.5 * quote.spread_bps.max(2.0) + 0.28 * eff_vol_bps + reservation_edge_bps.abs() * 0.90;
    let gross_bps = (spread_capture_bps + s.obi_top5.abs() * 2.5).clamp(0.0, 28.0);
    let tail_stop_reserve = 0.25 * (quote.taker_fee_bps - quote.maker_fee_bps).max(0.0);
    let cost_bps = 2.0 * quote.maker_fee_bps
        + tail_stop_reserve
        + AS_MM_ADVERSE_SELECTION_BPS
        + quote.tick_drag_bps
        + fx_cushion_for(quote.exchange, &s.symbol);
    let net_bps = gross_bps - cost_bps;
    if net_bps < AS_MM_MIN_NET_BPS {
        return None;
    }

    Some(build_single_leg_passive_opportunity(
        PassiveSignalSpec {
            algo: AlgorithmId::QuantAsMarketMaker,
            route_key: format!("quant_as_mm:{}:{}:{}", s.symbol, dir_key, quote.exchange.as_str()),
            summary: format!(
                "[A-S库存做市] {} {:?} {} (inv={:+.2}, skew={:+.1}bps, spread={:.1}bps, net={:.1}bps)",
                s.symbol, side, quote.exchange, inv_ratio, inv_skew_bps, quote.spread_bps, net_bps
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

fn is_calm_regime_for_as_market_making(s: &SymbolFeatureSnapshot) -> bool {
    if s.bars_count < AS_MM_MIN_WARM_BARS
        || s.best_ask <= 0.0
        || s.spread_bps > AS_MM_MAX_SPREAD_BPS
        || s.depth_top5_usd_log < AS_MM_MIN_DEPTH5_LOG
    {
        return false;
    }
    let composite_ofi = 0.65 * s.ofi_top5_norm + 0.35 * s.ofi_top1_norm;
    composite_ofi.abs() <= AS_MM_MAX_ABS_OFI
        && s.vamp_pressure_bps.abs() <= AS_MM_MAX_ABS_VAMP_BPS
        && s.btc_lead_ret_1m_bps.abs() <= AS_MM_MAX_BTC_1M_RET_BPS
        && s.zscore_5m.abs() <= AS_MM_MAX_ABS_ZSCORE
        && s.ret_1m_bps.abs() <= AS_MM_MAX_ABS_RET_1M_BPS
        && s.ret_5m_bps.abs() <= AS_MM_MAX_ABS_RET_5M_BPS
        && (AS_MM_MIN_VOL_5M_BPS..=AS_MM_MAX_VOL_5M_BPS).contains(&s.realized_vol_5m_bps)
}

fn normalized_perp_inventory_ratio(
    portfolio: Option<&AccountPortfolio>,
    exchange: ExchangeId,
    symbol: &str,
    mid_price_usd: f64,
) -> f64 {
    let Some(port) = portfolio else {
        return 0.0;
    };
    if mid_price_usd <= 0.0 {
        return 0.0;
    }
    let qty = port.perp_position(exchange, symbol).to_f64().unwrap_or(0.0);
    let inv_usd = qty * mid_price_usd;
    (inv_usd / AS_MM_INVENTORY_NORM_USD).clamp(-1.5, 1.5)
}

pub(crate) fn is_same_side_inventory_saturated(
    portfolio: Option<&AccountPortfolio>,
    exchange: ExchangeId,
    symbol: &str,
    side: Side,
    mid_price_usd: f32,
) -> bool {
    let inv = normalized_perp_inventory_ratio(portfolio, exchange, symbol, mid_price_usd as f64);
    match side {
        Side::Buy => inv >= 1.15,
        Side::Sell => inv <= -1.15,
    }
}

fn is_curated_sector_pair(sym_a: &str, sym_b: &str) -> bool {
    let (Some((ba, _)), Some((bb, _))) = (split_symbol(sym_a), split_symbol(sym_b)) else {
        return false;
    };
    CURATED_SECTOR_PAIRS.iter().any(|(x, y)| {
        (ba.eq_ignore_ascii_case(x) && bb.eq_ignore_ascii_case(y))
            || (ba.eq_ignore_ascii_case(y) && bb.eq_ignore_ascii_case(x))
    })
}

fn select_lowest_maker_fee_live_venue(
    symbol: &str,
    ctx: &RangingEvalContext<'_>,
) -> Option<ExchangeId> {
    let mut best: Option<(ExchangeId, Decimal)> = None;
    for ex in PASSIVE_MAKER_VENUES {
        let ex_cfg = ctx.exchanges.get(ex);
        if !ex_cfg.enabled {
            continue;
        }
        if ctx
            .store
            .get_fresh_strategy_book(ex, symbol, InstrumentType::Perp, ctx.now_ms, false)
            .is_none()
        {
            continue;
        }
        if ctx
            .store
            .try_venue_quote_to_usdt_rate_at(ex, symbol, ctx.now_ms)
            .is_none_or(|fx| fx <= Decimal::ZERO)
        {
            continue;
        }
        let fee_bps = ctx.exchanges.maker_fee_rate(ex, InstrumentType::Perp) * dec!(10000);
        if best.is_none_or(|(_, cur_fee)| fee_bps < cur_fee) {
            best = Some((ex, fee_bps));
        }
    }
    best.map(|(ex, _)| ex)
}

pub(crate) fn select_best_passive_maker_perp_quote(
    symbol: &str,
    side: Side,
    notional_usd: f64,
    ctx: &RangingEvalContext<'_>,
) -> Option<PassiveMakerPerpQuote> {
    let mut best: Option<PassiveMakerPerpQuote> = None;
    for ex in PASSIVE_MAKER_VENUES {
        if !ctx.exchanges.get(ex).enabled {
            continue;
        }
        let Some(q) = quote_passive_maker_perp_leg(ex, symbol, side, notional_usd, ctx) else {
            continue;
        };
        if best.as_ref().is_none_or(|cur| q.maker_fee_bps < cur.maker_fee_bps) {
            best = Some(q);
        }
    }
    best
}

/// 严格被动 `Post-Only` 永续报价：强制校验盘口未交叉、双边前 5 档具备足够真实流动性，并按 `price_tick` 被动方向对齐以确保绝不吃单穿价。
fn quote_passive_maker_perp_leg(
    exchange: ExchangeId,
    symbol: &str,
    side: Side,
    notional_usd: f64,
    ctx: &RangingEvalContext<'_>,
) -> Option<PassiveMakerPerpQuote> {
    let book = ctx
        .store
        .get_fresh_strategy_book(exchange, symbol, InstrumentType::Perp, ctx.now_ms, false)?;
    let fx_dec = ctx
        .store
        .try_venue_quote_to_usdt_rate_at(exchange, symbol, ctx.now_ms)
        .filter(|v| *v > Decimal::ZERO)?;
    let (best_bid, best_ask) = (book.best_bid()?.price, book.best_ask()?.price);
    if best_bid <= Decimal::ZERO || best_ask <= best_bid {
        return None;
    }
    let notional_dec = Decimal::from_f64(notional_usd).filter(|v| *v > Decimal::ZERO)?;
    let native_notional = notional_dec / fx_dec;
    // 校验双边 L2 具备至少目标名义金额的真实挂单厚度，防止在 $1 空壳薄盘口挂被动单。
    let _ = book.vwap_buy_by_quote(native_notional)?;
    let est_sell_qty = native_notional / best_bid;
    let _ = book.vwap_sell_base(est_sell_qty)?;

    let spec = ctx
        .spec_provider
        .and_then(|p| p.market_spec(exchange, symbol, InstrumentType::Perp));
    let raw_passive_px = compute_penny_or_top_passive_price(best_bid, best_ask, side, spec);
    let (mut limit_px, mut drag_px) = quantize_leg_price(raw_passive_px, side, true, spec)?;
    if (side == Side::Buy && limit_px >= best_ask) || (side == Side::Sell && limit_px <= best_bid) {
        let fallback_top = if side == Side::Buy { best_bid } else { best_ask };
        (limit_px, drag_px) = quantize_leg_price(fallback_top, side, true, spec)?;
        if (side == Side::Buy && limit_px >= best_ask)
            || (side == Side::Sell && limit_px <= best_bid)
        {
            return None;
        }
    }
    if let Some(sp) = spec.filter(|s| s.price_tick > Decimal::ZERO) {
        let single_tick_bps = ((sp.price_tick / limit_px) * dec!(10000))
            .to_f32()
            .unwrap_or(0.0);
        if single_tick_bps > MAX_PASSIVE_SINGLE_TICK_BPS {
            return None;
        }
    }

    let qty = quantize_leg_qty_floor(native_notional / limit_px, spec);
    if qty <= Decimal::ZERO {
        return None;
    }
    let actual_usd = qty * limit_px * fx_dec;
    if spec.is_some_and(|s| !s.meets_min_notional(actual_usd)) {
        return None;
    }
    let maker_bps_dec = ctx.exchanges.maker_fee_rate(exchange, InstrumentType::Perp) * dec!(10000);
    let taker_bps_dec = ctx.exchanges.taker_fee_rate(exchange, InstrumentType::Perp) * dec!(10000);
    let tick_drag_bps = ((drag_px / limit_px) * dec!(10000)).to_f32().unwrap_or(0.0);
    let spread_bps = book.spread_bps().and_then(|d| d.to_f32()).unwrap_or(0.0).max(0.0);

    Some(PassiveMakerPerpQuote {
        exchange,
        limit_px_dec: limit_px,
        qty_dec: qty,
        quote_fx_dec: fx_dec,
        maker_fee_bps: maker_bps_dec.to_f32().unwrap_or(2.0),
        taker_fee_bps: taker_bps_dec.to_f32().unwrap_or(5.0),
        spread_bps,
        tick_drag_bps,
    })
}

fn compute_penny_or_top_passive_price(
    best_bid: Decimal,
    best_ask: Decimal,
    side: Side,
    spec: Option<crate::plugin::StrategyMarketSpec>,
) -> Decimal {
    let Some(sp) = spec.filter(|s| s.price_tick > Decimal::ZERO) else {
        return if side == Side::Buy { best_bid } else { best_ask };
    };
    // 仅在买卖价差 >= 4 个最小价格跳动时才向盘口内侧挂进 1 档，避免窄盘口在网络传输抖动期间触发 Post-Only 立即撮合拒单。
    if best_ask - best_bid >= sp.price_tick * dec!(4) {
        match side {
            Side::Buy => best_bid + sp.price_tick,
            Side::Sell => best_ask - sp.price_tick,
        }
    } else if side == Side::Buy {
        best_bid
    } else {
        best_ask
    }
}

fn select_shared_pair_perp_venue(
    long_symbol: &str,
    short_symbol: &str,
    long_notional_usd: f64,
    short_notional_usd: f64,
    ctx: &RangingEvalContext<'_>,
) -> Option<(
    ExchangeId,
    crate::quant::strategy::QuantExecVenueQuote,
    crate::quant::strategy::QuantExecVenueQuote,
)> {
    let mut best = None;
    let mut best_fee = f32::MAX;
    for ex in PASSIVE_MAKER_VENUES {
        let ex_cfg = ctx.exchanges.get(ex);
        if !ex_cfg.enabled {
            continue;
        }
        let fee_bps = ex_cfg.perp_taker_fee_bps.to_f32().unwrap_or(5.0);
        let Some(lq) = quote_venue_perp_leg_strict(
            ex,
            long_symbol,
            Side::Buy,
            long_notional_usd,
            fee_bps,
            ctx.store,
            ctx.spec_provider,
            ctx.now_ms,
        ) else {
            continue;
        };
        let Some(sq) = quote_venue_perp_leg_strict(
            ex,
            short_symbol,
            Side::Sell,
            short_notional_usd,
            fee_bps,
            ctx.store,
            ctx.spec_provider,
            ctx.now_ms,
        ) else {
            continue;
        };
        if fee_bps < best_fee {
            best_fee = fee_bps;
            best = Some((ex, lq, sq));
        }
    }
    best
}

pub(crate) fn fx_cushion_for(exchange: ExchangeId, symbol: &str) -> f32 {
    if venue_settles_in_usdc(exchange, symbol) {
        CROSS_STABLE_QUANT_FX_CUSHION_BPS
    } else {
        0.0
    }
}

pub(crate) struct PassiveSignalSpec<'a> {
    pub(crate) algo: AlgorithmId,
    pub(crate) route_key: String,
    pub(crate) summary: String,
    pub(crate) symbol: &'a str,
    pub(crate) side: Side,
    pub(crate) gross_bps: f32,
    pub(crate) cost_bps: f32,
    pub(crate) net_bps: f32,
    pub(crate) now_ms: i64,
}

pub(crate) fn build_single_leg_passive_opportunity(
    spec: PassiveSignalSpec<'_>,
    quote: &PassiveMakerPerpQuote,
) -> ArbitrageOpportunity {
    let notional_usd = (quote.qty_dec * quote.limit_px_dec * quote.quote_fx_dec).round_dp(2);
    let profit_usd =
        (notional_usd * f64_to_dec((spec.net_bps as f64) / BPS_SCALE_F64, 8)).round_dp(4);
    ArbitrageOpportunity {
        id: Uuid::new_v4(),
        strategy: spec.algo.strategy_kind(),
        algorithm: Some(spec.algo),
        route_key: spec.route_key,
        summary: spec.summary,
        gross_edge_bps: f64_to_dec(spec.gross_bps as f64, 2),
        estimated_fees_bps: f64_to_dec(spec.cost_bps as f64, 2),
        net_edge_bps: f64_to_dec(spec.net_bps as f64, 2),
        notional_usd,
        expected_profit_usd: profit_usd,
        annualized_yield_pct: None,
        legs: vec![build_quant_leg(
            0,
            quote.exchange,
            spec.symbol,
            spec.side,
            quote.limit_px_dec,
            quote.qty_dec,
        )],
        detected_at_ms: spec.now_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backtest::{BacktestAndDecayLab, BacktestRequest, HistoricalMarketTick};
    use crate::config::SystemConfig;
    use crate::types::{FeedSource, OrderBookSnapshot, PriceLevel};

    fn make_perp_book(
        exchange: ExchangeId,
        symbol: &str,
        bid: Decimal,
        ask: Decimal,
        bid_qty: Decimal,
        ask_qty: Decimal,
        ts_ms: i64,
    ) -> OrderBookSnapshot {
        OrderBookSnapshot {
            exchange,
            symbol: symbol.to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(bid, bid_qty)],
            asks: vec![PriceLevel::new(ask, ask_qty)],
            sequence: (ts_ms.unsigned_abs()) + 1,
            timestamp_ms: ts_ms,
            source: FeedSource::LiveWs,
        }
    }

    fn make_usdc_peg_book(ts_ms: i64) -> OrderBookSnapshot {
        OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "USDC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel::new(dec!(0.9999), dec!(500_000))],
            asks: vec![PriceLevel::new(dec!(1.0001), dec!(500_000))],
            sequence: 1,
            timestamp_ms: ts_ms,
            source: FeedSource::LiveWs,
        }
    }

    fn base_snapshot(symbol: &str, now_ms: i64) -> SymbolFeatureSnapshot {
        SymbolFeatureSnapshot {
            timestamp_ms: now_ms,
            symbol: symbol.to_string(),
            primary_exchange: ExchangeId::Binance,
            quote_to_usdt_fx: 1.0,
            best_bid: 99.98,
            best_ask: 100.02,
            mid_price_usd: 100.0,
            perp_taker_fee_bps: 5.0,
            spread_bps: 4.0,
            obi_top1: 0.12,
            obi_top5: 0.18,
            obi_top10: 0.20,
            book_pressure_bps: 0.25,
            depth_top5_usd_log: 11.5,
            ret_15s_bps: -2.0,
            ret_1m_bps: -6.0,
            ret_5m_bps: -22.0,
            ret_15m_bps: -10.0,
            realized_vol_5m_bps: 24.0,
            zscore_5m: -1.65,
            xs_momentum_rank: 0.5,
            lead_lag_div_bps: 0.0,
            spot_perp_basis_bps: 0.0,
            funding_rate_bps: 0.5,
            cross_funding_spread_bps: 0.0,
            hl_oi_change_1m_pct: 0.0,
            hl_oi_change_5m_pct: 0.0,
            hl_oracle_premium_bps: 0.0,
            hl_hourly_funding_bps: 0.0,
            hl_impact_spread_bps: 0.0,
            ofi_top1_norm: 0.05,
            ofi_top5_norm: 0.06,
            vamp_pressure_bps: 0.20,
            book_slope_asymmetry: 0.0,
            depth_top10_usd_log: 12.0,
            quote_intensity_log: 1.0,
            hl_vs_binance_basis_bps: 0.0,
            hl_vs_binance_zscore: 0.0,
            btc_lead_ret_1m_bps: -1.0,
            minutes_to_next_funding: 120.0,
            minutes_since_last_funding: 60.0,
            prev_high_15m: 100.40,
            prev_low_15m: 99.60,
            consensus_venues: 2,
            bars_count: 30,
        }
    }

    #[test]
    fn adaptive_grid_quotes_strictly_passive_in_range_and_halts_on_trend_breakout() {
        let now_ms = 1_780_500_000_000i64;
        let store = MarketStore::new();
        store.update_book(make_usdc_peg_book(now_ms));
        store.update_book(make_perp_book(
            ExchangeId::Hyperliquid,
            "SOL/USDT",
            dec!(99.98),
            dec!(100.02),
            dec!(500),
            dec!(500),
            now_ms,
        ));
        let sys = SystemConfig::paper_sandbox_default();
        let ctx = RangingEvalContext {
            store: &store,
            exchanges: &sys.exchanges,
            portfolio: None,
            spec_provider: None,
            now_ms,
        };

        let snap = base_snapshot("SOL/USDT", now_ms);
        let opp = evaluate_adaptive_atr_grid(&snap, &ctx).expect("grid must fire in ranging dip");
        assert_eq!(opp.resolved_algorithm(), AlgorithmId::QuantAdaptiveGrid);
        assert_eq!(opp.legs[0].side, Side::Buy);
        assert!(
            opp.legs[0].expected_price < dec!(100.04),
            "Post-Only Buy must never cross best_ask"
        );
        assert!(opp.net_edge_bps >= dec!(5.0));

        // 1. 趋势破位熔断：|zscore_5m| > 1.95 或 BTC 1m 闪崩必须立即停止挂网格单（不扛单）
        let mut breakout = snap.clone();
        breakout.zscore_5m = -2.45;
        assert!(evaluate_adaptive_atr_grid(&breakout, &ctx).is_none());

        let mut btc_crash = snap;
        btc_crash.btc_lead_ret_1m_bps = -14.0;
        assert!(evaluate_adaptive_atr_grid(&btc_crash, &ctx).is_none());
    }

    #[test]
    fn cointegrated_pair_mr_strips_macro_beta_and_fails_closed_on_flat_or_decoupled_books() {
        let t0 = 1_780_600_000_000i64;
        let store = MarketStore::new();
        let sys = SystemConfig::paper_sandbox_default();
        store.update_book(make_usdc_peg_book(t0));
        let mut tracker = RollingFeatureTracker::default();
        let syms = vec!["OP/USDT".to_string(), "ARB/USDT".to_string()];

        // 1. 零方差死盘：严格 Fail-Closed 返回 None
        for step in 0..14i64 {
            let ts = t0 + step * 5_000;
            store.update_book(make_usdc_peg_book(ts));
            for (sym, px) in [("OP/USDT", dec!(2.00)), ("ARB/USDT", dec!(1.00))] {
                store.update_book(make_perp_book(
                    ExchangeId::Binance,
                    sym,
                    px - dec!(0.001),
                    px + dec!(0.001),
                    dec!(10_000),
                    dec!(10_000),
                    ts,
                ));
            }
            let _ = tracker.sample_universe(&syms, &store, &sys.exchanges, ts);
        }
        assert!(
            tracker
                .compute_pair_cointegration_stats("OP/USDT", "ARB/USDT", 2.0, 1.0, t0 + 70_000)
                .is_none(),
            "Zero-variance flat series must Fail-Closed"
        );

        // 2. 协整共动序列（独立新 MarketStore 避免单调序号回退）：大盘同跌 -2% 时 Z-Score 保持中性不误发单；仅当 OP 相对 ARB 独立低估时发射双腿对冲单
        let store = MarketStore::new();
        let mut tracker2 = RollingFeatureTracker::default();
        let op_series = [
            dec!(2.000),
            dec!(2.018),
            dec!(1.992),
            dec!(2.014),
            dec!(1.988),
            dec!(2.016),
            dec!(1.994),
            dec!(2.012),
            dec!(1.990),
            dec!(2.015),
            dec!(1.993),
            dec!(2.010),
        ];
        let arb_series = [
            dec!(1.000),
            dec!(1.008),
            dec!(0.997),
            dec!(1.006),
            dec!(0.995),
            dec!(1.007),
            dec!(0.998),
            dec!(1.005),
            dec!(0.996),
            dec!(1.007),
            dec!(0.997),
            dec!(1.004),
        ];
        for (i, (&op, &arb)) in op_series.iter().zip(arb_series.iter()).enumerate() {
            let ts = t0 + (i as i64) * 5_000;
            store.update_book(make_usdc_peg_book(ts));
            for (sym, px) in [("OP/USDT", op), ("ARB/USDT", arb)] {
                store.update_book(make_perp_book(
                    ExchangeId::Binance,
                    sym,
                    px - dec!(0.0004),
                    px + dec!(0.0004),
                    dec!(15_000),
                    dec!(15_000),
                    ts,
                ));
            }
            let _ = tracker2.sample_universe(&syms, &store, &sys.exchanges, ts);
        }

        // 大盘急跌 -2%（OP 与 ARB 同步跌 -2%）：协整残差近似 0，严禁误触发！
        let crash_ts = t0 + 12 * 5_000;
        store.update_book(make_usdc_peg_book(crash_ts));
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "OP/USDT",
            dec!(1.9596),
            dec!(1.9604),
            dec!(15_000),
            dec!(15_000),
            crash_ts,
        ));
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "ARB/USDT",
            dec!(0.9798),
            dec!(0.9802),
            dec!(15_000),
            dec!(15_000),
            crash_ts,
        ));
        let crash_snaps = tracker2.sample_universe(&syms, &store, &sys.exchanges, crash_ts);
        let crash_ctx = RangingEvalContext {
            store: &store,
            exchanges: &sys.exchanges,
            portfolio: None,
            spec_provider: None,
            now_ms: crash_ts,
        };
        assert!(
            evaluate_cointegrated_pair_mr(&crash_snaps, &tracker2, &crash_ctx).is_none(),
            "Macro parallel crash must NOT trigger pair mean-reversion!"
        );

        // 随后大盘企稳且 OP 相对 ARB 产生 ~80 bps 协整滞后劈叉（1m 相对分化 < 180 bps，非单币归零黑天鹅）：触发同所 Long OP + Short ARB
        let div_ts = crash_ts + 5_000;
        store.update_book(make_usdc_peg_book(div_ts));
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "OP/USDT",
            dec!(1.9896),
            dec!(1.9904),
            dec!(15_000),
            dec!(15_000),
            div_ts,
        ));
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "ARB/USDT",
            dec!(1.0048),
            dec!(1.0052),
            dec!(15_000),
            dec!(15_000),
            div_ts,
        ));
        let div_snaps = tracker2.sample_universe(&syms, &store, &sys.exchanges, div_ts);
        let div_ctx = RangingEvalContext {
            store: &store,
            exchanges: &sys.exchanges,
            portfolio: None,
            spec_provider: None,
            now_ms: div_ts,
        };
        let pair_opp = evaluate_cointegrated_pair_mr(&div_snaps, &tracker2, &div_ctx)
            .expect("diverged cointegrated pair must fire");
        assert_eq!(pair_opp.legs.len(), 2);
        assert_eq!(pair_opp.legs[0].exchange, pair_opp.legs[1].exchange);
        assert_eq!(pair_opp.legs[0].symbol, "OP/USDT");
        assert_eq!(pair_opp.legs[0].side, Side::Buy);
        assert_eq!(pair_opp.legs[1].symbol, "ARB/USDT");
        assert_eq!(pair_opp.legs[1].side, Side::Sell);
    }

    #[test]
    fn bollinger_fade_and_as_market_maker_honor_wall_absorption_and_inventory_skew() {
        let now_ms = 1_780_700_000_000i64;
        let store = MarketStore::new();
        let sys = SystemConfig::paper_sandbox_default();
        store.update_book(make_usdc_peg_book(now_ms));
        store.update_book(make_perp_book(
            ExchangeId::Hyperliquid,
            "SOL/USDT",
            dec!(99.94),
            dec!(100.06),
            dec!(800),
            dec!(800),
            now_ms,
        ));

        let mut bb_snap = base_snapshot("SOL/USDT", now_ms);
        bb_snap.zscore_5m = -2.45;
        bb_snap.ret_5m_bps = -48.0;
        bb_snap.obi_top10 = -0.30; // 卖压倾泻无买墙承接 -> 严禁接飞刀！
        let ctx_flat = RangingEvalContext {
            store: &store,
            exchanges: &sys.exchanges,
            portfolio: None,
            spec_provider: None,
            now_ms,
        };
        assert!(evaluate_bollinger_limit_fade(&bb_snap, None, &ctx_flat).is_none());

        bb_snap.obi_top10 = 0.34; // 十档厚买墙吸收确认 -> 准许被动接多
        bb_snap.book_pressure_bps = 0.25;
        let bb_opp = evaluate_bollinger_limit_fade(&bb_snap, None, &ctx_flat)
            .expect("absorbed wick must fade");
        assert_eq!(bb_opp.legs[0].side, Side::Buy);

        // Avellaneda-Stoikov 库存偏斜测试：多头重仓 -> 自动倾斜为被动卖单减库存；空头重仓 -> 自动倾斜为被动买单
        let enabled = sys.exchanges.enabled_exchanges();
        let pf = AccountPortfolio::new_paper(&sys.paper, &enabled);
        let mut as_snap = base_snapshot("SOL/USDT", now_ms);
        as_snap.zscore_5m = 0.10;
        as_snap.ret_1m_bps = 0.0;
        as_snap.obi_top5 = 0.0;
        as_snap.realized_vol_5m_bps = 18.0;

        pf.sync_live_perp_positions(&[(
            ExchangeId::Hyperliquid,
            "SOL/USDT".to_string(),
            dec!(4.0),
        )]); // +$400 净多头库存
        let ctx_long_inv = RangingEvalContext {
            store: &store,
            exchanges: &sys.exchanges,
            portfolio: Some(&pf),
            spec_provider: None,
            now_ms,
        };
        let sell_mm = evaluate_as_inventory_market_maker(&as_snap, &ctx_long_inv)
            .expect("long inventory must skew A-S to passive Sell");
        assert_eq!(sell_mm.legs[0].side, Side::Sell);

        pf.sync_live_perp_positions(&[(
            ExchangeId::Hyperliquid,
            "SOL/USDT".to_string(),
            dec!(-4.0),
        )]); // -$400 净空头库存
        let buy_mm = evaluate_as_inventory_market_maker(&as_snap, &ctx_long_inv)
            .expect("short inventory must skew A-S to passive Buy");
        assert_eq!(buy_mm.legs[0].side, Side::Buy);

        // 毒流 OFI 飙升时 A-S 做市必须立即熔断停报
        as_snap.ofi_top5_norm = 0.75;
        assert!(evaluate_as_inventory_market_maker(&as_snap, &ctx_long_inv).is_none());
    }

    #[test]
    fn all_four_ranging_strategies_achieve_positive_net_pnl_in_multi_cycle_backtest() {
        let lab = BacktestAndDecayLab::new();
        let t0 = 1_780_800_000_000i64;

        // 构造 160 帧震荡回归历史盘口（含 OP/USDT 与 ARB/USDT 协整波动 + SOL/USDT 箱体往返及针尖挂单墙吸收）
        let mut sol_grid_tape = Vec::new();
        for step in 0..120i64 {
            let ts = t0 + step * 5_000;
            let phase = step % 12;
            let (mid, bq, aq) = match phase {
                0..=2 => (dec!(100.00), dec!(520), dec!(480)),
                3..=4 => (dec!(100.22), dec!(450), dec!(550)),
                5 => (dec!(100.02), dec!(500), dec!(500)),
                6..=7 => (dec!(99.74), dec!(580), dec!(420)),
                8 => (dec!(99.66), dec!(620), dec!(380)),
                _ => (dec!(100.08), dec!(500), dec!(500)),
            };
            sol_grid_tape.push(HistoricalMarketTick {
                timestamp_ms: ts,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Perp,
                buy_bid: mid - dec!(0.02),
                buy_ask: mid + dec!(0.02),
                buy_bid_qty: bq,
                buy_ask_qty: aq,
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Perp,
                sell_bid: mid - dec!(0.02),
                sell_ask: mid + dec!(0.02),
                sell_bid_qty: bq,
                sell_ask_qty: aq,
                ..Default::default()
            });
        }

        let grid_rep = lab.run_historical_tick_replay(
            BacktestRequest {
                symbol: "SOL/USDT".to_string(),
                archetype: "quant_adaptive_grid".to_string(),
                initial_capital_usd: dec!(10000),
                order_notional_usd: dec!(500),
                min_net_spread_bps: dec!(4.0),
                network_latency_ms: 20,
                fee_bps_per_leg: dec!(3.5),
                ticks_count: sol_grid_tape.len(),
            },
            &sol_grid_tape,
        );
        assert!(
            grid_rep.executed_trades >= 1 && grid_rep.net_pnl_usd > Decimal::ZERO,
            "quant_adaptive_grid must execute profitable ranging trades after fees & 20ms latency: trades={}, net={}",
            grid_rep.executed_trades,
            grid_rep.net_pnl_usd
        );
        assert!(
            ((grid_rep.gross_pnl_usd - grid_rep.total_fees_usd) - grid_rep.net_pnl_usd).abs()
                <= dec!(0.01)
        );

        // 2. 平静低毒流微震荡盘口下的 Avellaneda-Stoikov 被动做市回测
        let mut as_calm_tape = Vec::new();
        for step in 0..88i64 {
            let ts = t0 + step * 5_000;
            let phase = step % 8;
            let (mid, bq, aq) = match phase {
                0..=1 => (dec!(100.05), dec!(470), dec!(480)),
                2 => (dec!(99.98), dec!(510), dec!(440)),
                3..=4 => (dec!(99.86), dec!(610), dec!(350)),
                5 => (dec!(99.80), dec!(620), dec!(340)),
                _ => (dec!(100.06), dec!(460), dec!(490)),
            };
            as_calm_tape.push(HistoricalMarketTick {
                timestamp_ms: ts,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Perp,
                buy_bid: mid - dec!(0.02),
                buy_ask: mid + dec!(0.02),
                buy_bid_qty: bq,
                buy_ask_qty: aq,
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Perp,
                sell_bid: mid - dec!(0.02),
                sell_ask: mid + dec!(0.02),
                sell_bid_qty: bq,
                sell_ask_qty: aq,
                ..Default::default()
            });
        }
        let as_rep = lab.run_historical_tick_replay(
            BacktestRequest {
                symbol: "SOL/USDT".to_string(),
                archetype: "quant_as_market_maker".to_string(),
                initial_capital_usd: dec!(10000),
                order_notional_usd: dec!(500),
                min_net_spread_bps: dec!(4.0),
                network_latency_ms: 20,
                fee_bps_per_leg: dec!(3.5),
                ticks_count: as_calm_tape.len(),
            },
            &as_calm_tape,
        );
        assert!(
            as_rep.executed_trades >= 1 && as_rep.net_pnl_usd > Decimal::ZERO,
            "quant_as_market_maker must execute profitable calm-regime MM trades after fees & 20ms latency: trades={}, net={}",
            as_rep.executed_trades,
            as_rep.net_pnl_usd
        );
        assert!(
            ((as_rep.gross_pnl_usd - as_rep.total_fees_usd) - as_rep.net_pnl_usd).abs()
                <= dec!(0.01)
        );

        // 3. 布林外轨 + 十档买墙吸收被动接针回测（20ms 延迟 + 3.5bps 单腿吃单/1.4bps 被动挂单费率）
        let mut bb_tape = Vec::new();
        for step in 0..80i64 {
            let ts = t0 + step * 5_000;
            let (mid, bq, aq) = if step == 62 {
                (dec!(99.46), dec!(1800), dec!(240))
            } else if step == 63 {
                (dec!(99.38), dec!(1500), dec!(320))
            } else if step >= 64 && step <= 70 {
                (dec!(99.96), dec!(500), dec!(500))
            } else if step % 2 == 0 {
                (dec!(100.06), dec!(450), dec!(450))
            } else {
                (dec!(99.94), dec!(450), dec!(450))
            };
            bb_tape.push(HistoricalMarketTick {
                timestamp_ms: ts,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Perp,
                buy_bid: mid - dec!(0.03),
                buy_ask: mid + dec!(0.03),
                buy_bid_qty: bq,
                buy_ask_qty: aq,
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Perp,
                sell_bid: mid - dec!(0.03),
                sell_ask: mid + dec!(0.03),
                sell_bid_qty: bq,
                sell_ask_qty: aq,
                ..Default::default()
            });
        }
        let bb_rep = lab.run_historical_tick_replay(
            BacktestRequest {
                symbol: "SOL/USDT".to_string(),
                archetype: "quant_bollinger_limit_fade".to_string(),
                initial_capital_usd: dec!(10000),
                order_notional_usd: dec!(500),
                min_net_spread_bps: dec!(4.0),
                network_latency_ms: 20,
                fee_bps_per_leg: dec!(3.5),
                ticks_count: bb_tape.len(),
            },
            &bb_tape,
        );
        assert!(
            bb_rep.executed_trades >= 1 && bb_rep.net_pnl_usd > Decimal::ZERO,
            "quant_bollinger_limit_fade must execute profitable fade after fees & latency: trades={}, net={}",
            bb_rep.executed_trades,
            bb_rep.net_pnl_usd
        );

        // 4. 同板块 OP/USDT <-> ARB/USDT 协整配对均值回归回测（20ms 延迟 + 双腿四单全额扣费）
        let mut pair_tape = Vec::new();
        let op_mids = [
            dec!(2.000),
            dec!(2.016),
            dec!(1.992),
            dec!(2.012),
            dec!(1.994),
            dec!(2.018),
            dec!(1.990),
            dec!(2.014),
            dec!(1.996),
            dec!(2.010),
            dec!(1.993),
            dec!(2.012),
            dec!(1.986),
            dec!(1.987),
            dec!(1.996),
            dec!(2.014),
            dec!(2.016),
            dec!(2.015),
            dec!(2.015),
            dec!(2.015),
            dec!(2.015),
            dec!(2.015),
            dec!(2.015),
            dec!(2.015),
            dec!(2.015),
            dec!(2.015),
        ];
        let arb_mids = [
            dec!(1.000),
            dec!(1.007),
            dec!(0.997),
            dec!(1.005),
            dec!(0.998),
            dec!(1.008),
            dec!(0.996),
            dec!(1.006),
            dec!(0.999),
            dec!(1.004),
            dec!(0.997),
            dec!(1.005),
            dec!(1.008),
            dec!(1.008),
            dec!(1.005),
            dec!(1.003),
            dec!(1.002),
            dec!(1.002),
            dec!(1.002),
            dec!(1.002),
            dec!(1.002),
            dec!(1.002),
            dec!(1.002),
            dec!(1.002),
            dec!(1.002),
            dec!(1.002),
        ];
        for (i, (&op_m, &arb_m)) in op_mids.iter().zip(arb_mids.iter()).enumerate() {
            let ts = t0 + (i as i64) * 5_000;
            for (sym, mid) in [("OP/USDT", op_m), ("ARB/USDT", arb_m)] {
                let hs = mid * dec!(0.0002);
                pair_tape.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: sym.to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: mid - hs,
                    buy_ask: mid + hs,
                    buy_bid_qty: dec!(10_000),
                    buy_ask_qty: dec!(10_000),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: mid - hs,
                    sell_ask: mid + hs,
                    sell_bid_qty: dec!(10_000),
                    sell_ask_qty: dec!(10_000),
                    ..Default::default()
                });
            }
        }
        let pair_rep = lab.run_historical_tick_replay(
            BacktestRequest {
                symbol: "OP/USDT".to_string(),
                archetype: "quant_pair_mean_reversion".to_string(),
                initial_capital_usd: dec!(10000),
                order_notional_usd: dec!(500),
                min_net_spread_bps: dec!(5.0),
                network_latency_ms: 20,
                fee_bps_per_leg: dec!(3.5),
                ticks_count: pair_tape.len(),
            },
            &pair_tape,
        );
        assert!(
            pair_rep.executed_trades >= 1 && pair_rep.net_pnl_usd > Decimal::ZERO,
            "quant_pair_mean_reversion must execute profitable 2-leg pair trade after 4-order fees & latency: trades={}, net={}",
            pair_rep.executed_trades,
            pair_rep.net_pnl_usd
        );
    }

    #[test]
    fn optional_live_parquet_oos_benchmark_for_four_ranging_strategies() {
        let Ok(raw_dir) = std::env::var("ARB_LIVE_PARQUET_VERIFY_DIR") else {
            return;
        };
        let pq_dir = std::path::Path::new(&raw_dir);
        if !pq_dir.is_dir() {
            return;
        }
        let lab = BacktestAndDecayLab::new();
        for arch in [
            "quant_adaptive_grid",
            "quant_pair_mean_reversion",
            "quant_bollinger_limit_fade",
            "quant_as_market_maker",
        ] {
            let rep = lab.run_parquet_replay_backtest(
                BacktestRequest {
                    symbol: String::new(),
                    archetype: arch.to_string(),
                    initial_capital_usd: dec!(1000),
                    order_notional_usd: dec!(50),
                    min_net_spread_bps: dec!(4.5),
                    network_latency_ms: 15,
                    fee_bps_per_leg: dec!(3.5),
                    ticks_count: 50_000,
                },
                pq_dir,
            );
            println!(
                "[LIVE_TYO_PARQUET_OOS] arch={} ticks={} signals={} executed={} missed={} win_rate={}% gross=${} fees=${} net=${} return={}% max_dd=${} sharpe={}",
                rep.archetype,
                rep.ticks_replayed,
                rep.total_signals,
                rep.executed_trades,
                rep.missed_by_latency_decay,
                rep.win_rate_pct,
                rep.gross_pnl_usd,
                rep.total_fees_usd,
                rep.net_pnl_usd,
                rep.return_pct,
                rep.max_drawdown_usd,
                rep.sharpe_ratio
            );
        }
    }
}
