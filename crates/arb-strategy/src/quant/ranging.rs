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
    build_quant_leg, compute_risk_budget_notional_usd, f64_to_dec, quote_venue_perp_leg_strict,
    venue_settles_in_usdc, BPS_SCALE_F64, CROSS_STABLE_QUANT_FX_CUSHION_BPS,
};
use crate::quant::{PairCointegrationStats, RollingFeatureTracker, SymbolFeatureSnapshot};
use crate::types::{
    split_symbol, AlgorithmId, ArbitrageOpportunity, ExchangeId, ExitPlan, InstrumentType,
    OpportunityIntentKind, RoundTripCost, Side, StrategyKind,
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

const BB_FADE_MIN_WARM_BARS: usize = 8;
const BB_FADE_ZSCORE_THRESHOLD: f32 = 2.30;
const BB_FADE_MIN_5M_MOVE_BPS: f32 = 18.0;
const BB_FADE_MAX_SPREAD_BPS: f32 = 8.5;
const BB_FADE_MIN_DEPTH5_LOG: f32 = 9.2;
const BB_FADE_MIN_OBI10_WALL: f32 = 0.22;
const BB_FADE_MAX_ADVERSE_OFI: f32 = 0.38;
const BB_FADE_MAX_BTC_1M_SHOCK_BPS: f32 = 11.5;
const BB_FADE_ADVERSE_SELECTION_BPS: f32 = 3.8;
const BB_FADE_MIN_NET_BPS: f32 = 7.5;
const BB_FADE_MAX_TREND_ER_30M: f32 = 0.38;
const BB_FADE_MAX_30M_TREND_MOVE_BPS: f32 = 75.0;
/// 被动挂单允许的最大单跳粒度（bps）：超过 2.5 bps/tick 的粗粒度低价币直接跳过，避免单跳磨损吞噬 Maker 边际。
const MAX_PASSIVE_SINGLE_TICK_BPS: f32 = 2.5;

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

/// 震荡市策略评估只读上下文（强制注入实时 `AccountPortfolio` 投影，杜绝生产路径 `portfolio: None` 导致库存偏斜与饱和门失效）。
pub(crate) struct RangingEvalContext<'a> {
    pub store: &'a MarketStore,
    pub exchanges: &'a ExchangesConfig,
    pub portfolio: &'a AccountPortfolio,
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

/// 震荡策略 1 (`quant_grid:`): 带趋势破位硬熔断的真正多层动态波动率 ATR 被动网格阶梯（`L1` / `L2` 双档 `Post-Only` Maker）。
/// 严格执行信号所 == 成交所（仅在 `s.primary_exchange` 挂单，禁止跨所错配至 Hyperliquid），按风险预算拆分每层名义本金。
pub(crate) fn evaluate_adaptive_atr_grid_ladder(
    s: &SymbolFeatureSnapshot,
    ctx: &RangingEvalContext<'_>,
) -> Vec<ArbitrageOpportunity> {
    if !is_ranging_regime_safe_for_grid(s) {
        return Vec::new();
    }
    let grid_half_band_bps = (s.realized_vol_5m_bps * 1.30).clamp(18.0, 58.0);
    let composite_ofi = 0.65 * s.ofi_top5_norm + 0.35 * s.ofi_top1_norm;
    let Some((side, dir_key, reason_zh)) =
        select_grid_oscillation_side(s, grid_half_band_bps, composite_ofi)
    else {
        return Vec::new();
    };
    if ctx
        .store
        .detect_adverse_toxic_jump(s.primary_exchange, &s.symbol, side.opposite(), ctx.now_ms)
        .is_some()
    {
        return Vec::new();
    }
    if is_same_side_inventory_saturated(ctx.portfolio, &s.symbol, side, s.mid_price_usd) {
        return Vec::new();
    }

    let total_notional = compute_risk_budget_notional_usd(28.0);
    let rung_notional = (total_notional * 0.5).max(100.0);
    let rung_step_bps = (grid_half_band_bps * 0.35).clamp(3.0, 18.0);
    let rung_offsets = [(1u8, 0.0_f32), (2u8, rung_step_bps)];
    let mut out = Vec::with_capacity(rung_offsets.len());

    for (level, offset_bps) in rung_offsets {
        let Some(quote) = quote_passive_maker_perp_leg_at_offset(
            s.primary_exchange,
            &s.symbol,
            side,
            rung_notional,
            offset_bps,
            ctx,
        ) else {
            continue;
        };
        let fx_cushion = fx_cushion_for(quote.exchange, &s.symbol);
        let expected_exit_fee = 0.60 * quote.maker_fee_bps + 0.40 * quote.taker_fee_bps;
        let cost = RoundTripCost {
            entry_fee_bps: f64_to_dec(quote.maker_fee_bps as f64, 2),
            exit_fee_bps: f64_to_dec(expected_exit_fee as f64, 2),
            entry_vwap_impact_bps: Decimal::ZERO,
            exit_vwap_impact_bps: Decimal::ZERO,
            spread_crossing_bps: f64_to_dec((quote.spread_bps * 0.5) as f64, 2),
            funding_or_carry_drag_bps: Decimal::ZERO,
            fx_cushion_bps: f64_to_dec(fx_cushion as f64, 2),
            tick_lot_drag_bps: f64_to_dec(quote.tick_drag_bps as f64, 2),
            adverse_selection_bps: f64_to_dec(GRID_ADVERSE_SELECTION_BPS as f64, 2),
        };
        let cost_bps = cost.total_bps().to_f32().unwrap_or(10.0);
        let gross_bps = (grid_half_band_bps * 0.80
            + offset_bps
            + quote.spread_bps * 0.50
            + s.zscore_5m.abs() * 3.5)
            .clamp(0.0, 75.0);
        let net_bps = gross_bps - cost_bps;
        if net_bps < GRID_MIN_NET_BPS {
            continue;
        }
        out.push(build_single_leg_passive_opportunity(
            PassiveSignalSpec {
                algo: AlgorithmId::QuantAdaptiveGrid,
                route_key: format!(
                    "quant_grid:{}:{}:L{}:{}",
                    s.symbol,
                    dir_key,
                    level,
                    quote.exchange.as_str()
                ),
                summary: format!(
                    "[ATR动态网格L{}] {} {:?} {} ({} | Z={:+.2}, step={:.1}bps, off={:.1}bps, net={:.1}bps)",
                    level,
                    s.symbol,
                    side,
                    quote.exchange,
                    reason_zh,
                    s.zscore_5m,
                    grid_half_band_bps,
                    offset_bps,
                    net_bps
                ),
                symbol: &s.symbol,
                side,
                gross_bps,
                cost,
                net_bps,
                now_ms: ctx.now_ms,
            },
            &quote,
        ));
    }
    out
}

fn is_ranging_regime_safe_for_grid(s: &SymbolFeatureSnapshot) -> bool {
    if !s.has_l2_depth()
        || !s.has_full_5m_bars()
        || !s.has_btc_lead_1m()
        || s.bars_count < MIN_GRID_WARM_BARS
        || s.best_ask <= 0.0
        || !s.realized_vol_5m_bps.is_finite()
        || !s.zscore_5m.is_finite()
        || !s.ret_5m_bps.is_finite()
        || !s.btc_lead_ret_1m_bps.is_finite()
        || !s.depth_top5_usd_log.is_finite()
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
            .is_none_or(|cur| opp.effective_ranking_bps() > cur.effective_ranking_bps())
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
            {
                continue;
            }
            if a.has_full_1m_bars()
                && b.has_full_1m_bars()
                && a.ret_1m_bps.is_finite()
                && b.ret_1m_bps.is_finite()
                && (a.ret_1m_bps - b.ret_1m_bps).abs() > PAIR_MR_MAX_1M_IDIOSYNCRATIC_SHOCK_BPS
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
    let stop_bps_dec = f64_to_dec((stats.spread_std_bps as f64 * 2.0).clamp(40.0, 220.0), 2);
    let base_leg_usd = crate::types::compute_risk_budget_notional(
        crate::types::RiskBudgetSizingInput {
            equity_usd: dec!(20000),
            risk_fraction: crate::types::DEFAULT_PER_TRADE_RISK_FRACTION,
            stop_distance_bps: stop_bps_dec,
            realized_vol_bps: Some(f64_to_dec(stats.spread_std_bps as f64, 2)),
            max_notional_usd: dec!(800),
        },
    )?
    .to_f64()?
    .max(100.0);

    let (long_snap, short_snap, short_notional_usd) = if stats.zscore <= -PAIR_MR_MIN_ZSCORE {
        let hedge_usd = (base_leg_usd * stats.beta).clamp(100.0, 1200.0);
        (snap_a, snap_b, hedge_usd)
    } else {
        let inv_beta = (1.0 / stats.beta.max(0.35)).clamp(0.45, 2.20);
        let hedge_usd = (base_leg_usd * inv_beta).clamp(100.0, 1200.0);
        (snap_b, snap_a, hedge_usd)
    };

    let (venue, long_q, short_q) = select_shared_pair_perp_venue(
        &long_snap.symbol,
        &short_snap.symbol,
        base_leg_usd,
        short_notional_usd,
        ctx,
    )?;
    let long_usd = long_q.qty_dec * long_q.avg_px_dec * long_q.quote_fx_dec;
    let short_usd = short_q.qty_dec * short_q.avg_px_dec * short_q.quote_fx_dec;
    let total_usd = (long_usd + short_usd).round_dp(2);
    if total_usd <= Decimal::ZERO {
        return None;
    }

    let hold_hrs = (stats.ou_half_life_hours * 2.0).clamp(4.0, 120.0);
    let long_fund_8h = if long_snap.funding_rate_bps.is_finite() {
        long_snap.funding_rate_bps as f64
    } else {
        0.0
    };
    let short_fund_8h = if short_snap.funding_rate_bps.is_finite() {
        short_snap.funding_rate_bps as f64
    } else {
        0.0
    };
    let funding_drag_bps = ((long_fund_8h - short_fund_8h) * (hold_hrs / 8.0)).max(0.0);
    let capital_drag_bps = (800.0 * hold_hrs) / 8760.0;

    let entry_fee_bps = long_q.fee_bps + short_q.fee_bps;
    let spread_cross = long_q.spread_bps + short_q.spread_bps;
    let entry_impact = long_q.entry_vwap_impact_bps + short_q.entry_vwap_impact_bps;
    let exit_impact = long_q.exit_vwap_impact_bps + short_q.exit_vwap_impact_bps;
    let tick_drag = long_q.tick_drag_bps + short_q.tick_drag_bps;
    let fx_cushion =
        fx_cushion_for(venue, &long_snap.symbol).max(fx_cushion_for(venue, &short_snap.symbol));
    let cost = RoundTripCost {
        entry_fee_bps: f64_to_dec(entry_fee_bps as f64, 2),
        exit_fee_bps: f64_to_dec(entry_fee_bps as f64, 2),
        entry_vwap_impact_bps: f64_to_dec(entry_impact as f64, 2),
        exit_vwap_impact_bps: f64_to_dec(exit_impact as f64, 2),
        spread_crossing_bps: f64_to_dec(spread_cross as f64, 2),
        funding_or_carry_drag_bps: f64_to_dec(funding_drag_bps + capital_drag_bps, 2),
        fx_cushion_bps: f64_to_dec(fx_cushion as f64, 2),
        tick_lot_drag_bps: f64_to_dec(tick_drag as f64, 2),
        adverse_selection_bps: Decimal::ZERO,
    };
    let gross_bps = (stats.spread_dev_bps.abs() * 0.65).clamp(0.0, 400.0);
    let gross_dec = f64_to_dec(gross_bps as f64, 2);
    let net_dec = (gross_dec - cost.total_bps()).round_dp(2);
    if !cost.passes_conservative_net_edge_gate(net_dec) {
        return None;
    }

    let net_bps = net_dec.to_f32()?;
    let ou_hl_ms = Some((stats.ou_half_life_hours * 3_600_000.0) as i64);
    let exit_plan = Some(ExitPlan::derive_slow_pair_with_half_life(
        net_dec,
        cost.explicit_fee_bps(),
        ou_hl_ms,
    ));
    Some(ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: AlgorithmId::QuantPairMeanReversion,
        route_key: format!(
            "quant_pair_mr:{}:{}:{}",
            long_snap.symbol,
            short_snap.symbol,
            venue.as_str()
        ),
        summary: format!(
            "[慢频协整配对回归] Long {} / Short {} @ {} (Z={:+.2}, corr={:.2}, beta={:.2}, HL={:.1}h, net={:.1}bps)",
            long_snap.symbol,
            short_snap.symbol,
            venue,
            stats.zscore,
            stats.return_corr,
            stats.beta,
            stats.ou_half_life_hours,
            net_bps
        ),
        raw_spread_bps: gross_dec,
        estimated_cost_bps: cost.total_bps().round_dp(2),
        factor_score_bps: net_dec,
        edge_estimate: None,
        notional_usd: total_usd,
        annualized_yield_pct: None,
        legs: vec![
            build_quant_leg(0, venue, &long_snap.symbol, Side::Buy, long_q.limit_px_dec, long_q.qty_dec),
            build_quant_leg(1, venue, &short_snap.symbol, Side::Sell, short_q.limit_px_dec, short_q.qty_dec),
        ],
        detected_at_ms: ctx.now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan,
        cost_breakdown: Some(cost),
        cost_estimate: None,
    })
}

/// 震荡策略 3 (`quant_bb_fade:`): 布林/肯特纳通道极值与十档挂单墙吸收共振被动接针反转（`Post-Only` Maker）。
pub(crate) fn evaluate_bollinger_limit_fade(
    s: &SymbolFeatureSnapshot,
    tracker: Option<&RollingFeatureTracker>,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    if !s.has_l2_depth()
        || !s.has_full_5m_bars()
        || !s.has_btc_lead_1m()
        || s.bars_count < BB_FADE_MIN_WARM_BARS
        || s.best_ask <= 0.0
        || s.spread_bps > BB_FADE_MAX_SPREAD_BPS
        || !s.depth_top5_usd_log.is_finite()
        || !s.btc_lead_ret_1m_bps.is_finite()
        || !s.zscore_5m.is_finite()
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

    let notional_usd = compute_risk_budget_notional_usd(24.0);
    let quote = quote_passive_maker_perp_leg(s.primary_exchange, &s.symbol, side, notional_usd, ctx)?;
    let fx_cushion = fx_cushion_for(quote.exchange, &s.symbol);
    let cost = RoundTripCost {
        entry_fee_bps: f64_to_dec(quote.maker_fee_bps as f64, 2),
        exit_fee_bps: f64_to_dec(quote.taker_fee_bps as f64, 2),
        entry_vwap_impact_bps: Decimal::ZERO,
        exit_vwap_impact_bps: Decimal::ZERO,
        spread_crossing_bps: f64_to_dec((quote.spread_bps * 0.5) as f64, 2),
        funding_or_carry_drag_bps: Decimal::ZERO,
        fx_cushion_bps: f64_to_dec(fx_cushion as f64, 2),
        tick_lot_drag_bps: f64_to_dec(quote.tick_drag_bps as f64, 2),
        adverse_selection_bps: f64_to_dec(BB_FADE_ADVERSE_SELECTION_BPS as f64, 2),
    };
    let cost_bps = cost.total_bps().to_f32().unwrap_or(12.0);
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
            cost,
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

/// 震荡策略 4 (`quant_as_mm:`): 真正 Avellaneda-Stoikov 保留价双边被动做市（Bid + Ask 同步报价 + 跨所净库存偏斜）。
/// 保留价 `r = mid * (1 - q * gamma * sigma_bps / 10_000)`，最优半价差 `delta_bps = clamp(0.5 * gamma * sigma_bps + fee + adverse, 4.0, 28.0)`；
/// 严格在 `s.primary_exchange` 挂单（杜绝信号所与成交所错配），多头重仓时自动压制 Bid，空头重仓时自动压制 Ask。
pub(crate) fn evaluate_avellaneda_stoikov_quotes(
    s: &SymbolFeatureSnapshot,
    ctx: &RangingEvalContext<'_>,
) -> Vec<ArbitrageOpportunity> {
    if !s.has_l2_depth() || !is_calm_regime_for_as_market_making(s) {
        return Vec::new();
    }
    let venue = s.primary_exchange;
    let inv_ratio = normalized_perp_inventory_ratio(ctx.portfolio, &s.symbol, s.mid_price_usd as f64);
    let eff_vol_bps = s.realized_vol_5m_bps.clamp(8.0, 38.0);
    let inv_skew_bps = (-inv_ratio as f32) * AS_MM_RISK_AVERSION_GAMMA * eff_vol_bps;
    let reservation_shift_bps = (inv_skew_bps - 1.8 * s.zscore_5m).clamp(-22.0, 22.0);
    let maker_fee_bps = ctx
        .exchanges
        .fee_bps_for(venue, &s.symbol, InstrumentType::Perp, true)
        .to_f32()
        .unwrap_or(2.0);
    let half_spread_bps =
        (0.5 * AS_MM_RISK_AVERSION_GAMMA * eff_vol_bps + maker_fee_bps + AS_MM_ADVERSE_SELECTION_BPS)
            .clamp(4.0, 28.0);

    let side_notional = (compute_risk_budget_notional_usd(20.0) * 0.5).max(100.0);
    let mut out = Vec::with_capacity(2);

    // 双边报价：计算相对盘口买一/卖一的保守偏移（保留价向下偏时买单更深、卖单更靠近盘口加速去多头库存）
    let bid_extra_offset_bps = (half_spread_bps - reservation_shift_bps - s.spread_bps * 0.5).max(0.0);
    let ask_extra_offset_bps = (half_spread_bps + reservation_shift_bps - s.spread_bps * 0.5).max(0.0);

    let candidates = [
        (Side::Buy, "bid", inv_ratio < 0.95, bid_extra_offset_bps),
        (Side::Sell, "ask", inv_ratio > -0.95, ask_extra_offset_bps),
    ];

    for (side, dir_key, allowed_by_inv, extra_offset_bps) in candidates {
        if !allowed_by_inv {
            continue;
        }
        if ctx
            .store
            .detect_adverse_toxic_jump(venue, &s.symbol, side.opposite(), ctx.now_ms)
            .is_some()
        {
            continue;
        }
        let Some(quote) = quote_passive_maker_perp_leg_at_offset(
            venue,
            &s.symbol,
            side,
            side_notional,
            extra_offset_bps,
            ctx,
        ) else {
            continue;
        };
        let directional_skew = match side {
            Side::Buy => reservation_shift_bps.max(0.0),
            Side::Sell => (-reservation_shift_bps).max(0.0),
        };
        let gross_bps = (half_spread_bps + 0.5 * quote.spread_bps + directional_skew * 0.65)
            .clamp(0.0, 36.0);
        let tail_stop_reserve = 0.25 * (quote.taker_fee_bps - quote.maker_fee_bps).max(0.0);
        let cost = RoundTripCost {
            entry_fee_bps: f64_to_dec(quote.maker_fee_bps as f64, 2),
            exit_fee_bps: f64_to_dec((quote.maker_fee_bps + tail_stop_reserve) as f64, 2),
            entry_vwap_impact_bps: Decimal::ZERO,
            exit_vwap_impact_bps: Decimal::ZERO,
            spread_crossing_bps: Decimal::ZERO,
            funding_or_carry_drag_bps: Decimal::ZERO,
            fx_cushion_bps: f64_to_dec(fx_cushion_for(quote.exchange, &s.symbol) as f64, 2),
            tick_lot_drag_bps: f64_to_dec(quote.tick_drag_bps as f64, 2),
            adverse_selection_bps: f64_to_dec(AS_MM_ADVERSE_SELECTION_BPS as f64, 2),
        };
        let cost_bps = cost.total_bps().to_f32().unwrap_or(10.0);
        let net_bps = gross_bps - cost_bps;
        if net_bps < AS_MM_MIN_NET_BPS {
            continue;
        }
        out.push(build_single_leg_passive_opportunity(
            PassiveSignalSpec {
                algo: AlgorithmId::QuantAsMarketMaker,
                route_key: format!("quant_as_mm:{}:{}:{}", s.symbol, dir_key, quote.exchange.as_str()),
                summary: format!(
                    "[A-S双边做市] {} {:?} {} (inv={:+.2}, r_shift={:+.1}bps, delta={:.1}bps, net={:.1}bps)",
                    s.symbol, side, quote.exchange, inv_ratio, reservation_shift_bps, half_spread_bps, net_bps
                ),
                symbol: &s.symbol,
                side,
                gross_bps,
                cost,
                net_bps,
                now_ms: ctx.now_ms,
            },
            &quote,
        ));
    }
    out
}

fn is_calm_regime_for_as_market_making(s: &SymbolFeatureSnapshot) -> bool {
    if !s.has_full_5m_bars()
        || !s.has_btc_lead_1m()
        || s.bars_count < AS_MM_MIN_WARM_BARS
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

/// 按交易对汇总跨所净合约敞口（P0 #3），避免仅读单所仓位忽略其他交易所同币种敞口。
fn normalized_perp_inventory_ratio(
    portfolio: &AccountPortfolio,
    symbol: &str,
    mid_price_usd: f64,
) -> f64 {
    if mid_price_usd <= 0.0 {
        return 0.0;
    }
    let qty = portfolio
        .net_symbol_delta_across_venues(symbol)
        .to_f64()
        .unwrap_or(0.0);
    let inv_usd = qty * mid_price_usd;
    (inv_usd / AS_MM_INVENTORY_NORM_USD).clamp(-1.5, 1.5)
}

pub(crate) fn is_same_side_inventory_saturated(
    portfolio: &AccountPortfolio,
    symbol: &str,
    side: Side,
    mid_price_usd: f32,
) -> bool {
    let inv = normalized_perp_inventory_ratio(portfolio, symbol, mid_price_usd as f64);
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

/// 严格被动 `Post-Only` 永续报价：强制在信号主所执行（禁止 Hyperliquid 被动挂单与跨所错配），支持向盘口外侧偏移 `passive_offset_bps`（用于多层网格与 A-S 保留价）。
pub(crate) fn quote_passive_maker_perp_leg(
    exchange: ExchangeId,
    symbol: &str,
    side: Side,
    notional_usd: f64,
    ctx: &RangingEvalContext<'_>,
) -> Option<PassiveMakerPerpQuote> {
    quote_passive_maker_perp_leg_at_offset(exchange, symbol, side, notional_usd, 0.0, ctx)
}

fn quote_passive_maker_perp_leg_at_offset(
    exchange: ExchangeId,
    symbol: &str,
    side: Side,
    notional_usd: f64,
    passive_offset_bps: f32,
    ctx: &RangingEvalContext<'_>,
) -> Option<PassiveMakerPerpQuote> {
    // 禁在 Hyperliquid 挂被动 Maker 单（实盘与回测对齐，避免信号所与成交所错配且规避链上 GTX 逆向毒流）。
    if exchange == ExchangeId::Hyperliquid || !ctx.exchanges.get(exchange).enabled {
        return None;
    }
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

    let spec = match ctx.spec_provider {
        Some(p) => Some(p.market_spec(exchange, symbol, InstrumentType::Perp)?),
        None => None,
    };
    let base_passive_px = compute_penny_or_top_passive_price(best_bid, best_ask, side, spec);
    let offset_frac =
        Decimal::from_f64((passive_offset_bps.max(0.0) as f64) / BPS_SCALE_F64).unwrap_or(Decimal::ZERO);
    let raw_passive_px = match side {
        Side::Buy => base_passive_px * (Decimal::ONE - offset_frac),
        Side::Sell => base_passive_px * (Decimal::ONE + offset_frac),
    };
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
    let maker_bps_dec = ctx
        .exchanges
        .fee_bps_for(exchange, symbol, InstrumentType::Perp, true);
    let taker_bps_dec = ctx
        .exchanges
        .fee_bps_for(exchange, symbol, InstrumentType::Perp, false);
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
        let long_fee_bps = ctx
            .exchanges
            .fee_bps_for(ex, long_symbol, InstrumentType::Perp, false)
            .to_f32()
            .unwrap_or(5.0);
        let short_fee_bps = ctx
            .exchanges
            .fee_bps_for(ex, short_symbol, InstrumentType::Perp, false)
            .to_f32()
            .unwrap_or(5.0);
        let Some(lq) = quote_venue_perp_leg_strict(
            ex,
            long_symbol,
            Side::Buy,
            long_notional_usd,
            long_fee_bps,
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
            short_fee_bps,
            ctx.store,
            ctx.spec_provider,
            ctx.now_ms,
        ) else {
            continue;
        };
        let pair_fee = long_fee_bps + short_fee_bps;
        if pair_fee < best_fee {
            best_fee = pair_fee;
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
    pub(crate) cost: RoundTripCost,
    pub(crate) net_bps: f32,
    pub(crate) now_ms: i64,
}

pub(crate) fn build_single_leg_passive_opportunity(
    spec: PassiveSignalSpec<'_>,
    quote: &PassiveMakerPerpQuote,
) -> ArbitrageOpportunity {
    let notional_usd = (quote.qty_dec * quote.limit_px_dec * quote.quote_fx_dec).round_dp(2);
    let gross_dec = f64_to_dec(spec.gross_bps as f64, 2);
    let net_dec = f64_to_dec(spec.net_bps as f64, 2);
    let exit_plan = ExitPlan::derive_for_opportunity(
        spec.algo,
        net_dec,
        None,
        spec.cost.explicit_fee_bps(),
    );
    ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: spec.algo.strategy_kind(),
        algorithm: spec.algo,
        route_key: spec.route_key,
        summary: spec.summary,
        raw_spread_bps: gross_dec,
        estimated_cost_bps: spec.cost.total_bps().round_dp(2),
        factor_score_bps: net_dec,
        edge_estimate: None,
        notional_usd,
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
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan,
        cost_breakdown: Some(spec.cost),
        cost_estimate: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backtest::{BacktestAndDecayLab, BacktestRequest};
    use crate::config::SystemConfig;
    use crate::quant::{
        FEAT_HAS_BTC_LEAD_1M, FEAT_HAS_FULL_1M_BARS, FEAT_HAS_FULL_5M_BARS, FEAT_HAS_L2_DEPTH,
    };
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
        let step = ((ask - bid).abs() / dec!(2)).max(dec!(0.0001));
        let b_lvl = (bid_qty / dec!(5)).normalize();
        let a_lvl = (ask_qty / dec!(5)).normalize();
        OrderBookSnapshot {
            exchange,
            symbol: symbol.to_string(),
            instrument: InstrumentType::Perp,
            bids: (0..5i64)
                .map(|i| PriceLevel::new((bid - step * Decimal::from(i)).max(dec!(0.0001)), b_lvl))
                .collect(),
            asks: (0..5i64)
                .map(|i| PriceLevel::new(ask + step * Decimal::from(i), a_lvl))
                .collect(),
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
            perp_maker_fee_bps: 2.0,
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
            bars_count: 64,
            book_timestamp_ms: now_ms,
            availability_mask: FEAT_HAS_BTC_LEAD_1M
                | FEAT_HAS_FULL_1M_BARS
                | FEAT_HAS_FULL_5M_BARS
                | FEAT_HAS_L2_DEPTH,
        }
    }

    #[test]
    fn adaptive_grid_quotes_strictly_passive_in_range_and_halts_on_trend_breakout() {
        let now_ms = 1_780_500_000_000i64;
        let store = MarketStore::new();
        store.update_book(make_usdc_peg_book(now_ms));
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "SOL/USDT",
            dec!(99.98),
            dec!(100.02),
            dec!(500),
            dec!(500),
            now_ms,
        ));
        let sys = SystemConfig::paper_sandbox_default();
        let enabled = sys.exchanges.enabled_exchanges();
        let pf = AccountPortfolio::new_paper(&sys.paper, &enabled);
        let ctx = RangingEvalContext {
            store: &store,
            exchanges: &sys.exchanges,
            portfolio: &pf,
            spec_provider: None,
            now_ms,
        };

        let snap = base_snapshot("SOL/USDT", now_ms);
        let opps = evaluate_adaptive_atr_grid_ladder(&snap, &ctx);
        assert_eq!(opps.len(), 2, "ATR grid must emit 2 passive ladder rungs");
        assert_eq!(opps[0].resolved_algorithm(), AlgorithmId::QuantAdaptiveGrid);
        assert_eq!(opps[0].legs[0].exchange, ExchangeId::Binance);
        assert_eq!(opps[0].legs[0].side, Side::Buy);
        assert!(
            opps[1].legs[0].expected_price < opps[0].legs[0].expected_price,
            "L2 buy rung must rest deeper than L1 rung"
        );
        assert!(
            opps[0].legs[0].expected_price < dec!(100.02),
            "Post-Only Buy must never cross best_ask"
        );
        assert!(opps[0].effective_ranking_bps() >= dec!(5.0));

        // 1. 趋势破位熔断：|zscore_5m| > 2.15 或 BTC 1m 闪崩或 BTC 特征缺失必须立即停止挂网格单
        let mut breakout = snap.clone();
        breakout.zscore_5m = -2.45;
        assert!(evaluate_adaptive_atr_grid_ladder(&breakout, &ctx).is_empty());

        let mut btc_crash = snap.clone();
        btc_crash.btc_lead_ret_1m_bps = -14.0;
        assert!(evaluate_adaptive_atr_grid_ladder(&btc_crash, &ctx).is_empty());

        let mut missing_btc = snap;
        missing_btc.availability_mask &= !FEAT_HAS_BTC_LEAD_1M;
        missing_btc.btc_lead_ret_1m_bps = f32::NAN;
        assert!(evaluate_adaptive_atr_grid_ladder(&missing_btc, &ctx).is_empty());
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
        // 2. 协整配对均值回归：使用独立 store2 + 100 小时协整序列验证大盘共振下跌静默与真实劈叉开仓
        let store2 = MarketStore::new();
        let mut tracker2 = RollingFeatureTracker::default();
        let mut resid = 0.0f64;
        let phi = 0.88f64;
        let mut rng_state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut last_op = 2.0f64;
        let mut last_arb = 1.0f64;
        // 喂入 100 小时真实协整均值回归序列（满足 >= 72 小时慢频统计套利窗口与 OU 半衰期门禁）
        for h in 0..100i64 {
            let ts = t0 + h * 3_600_000;
            let common = 0.05 * ((h as f64) * 0.13).sin();
            rng_state = rng_state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let u = (((rng_state >> 32) as f64) / (u32::MAX as f64)) * 2.0 - 1.0;
            resid = phi * resid + 0.005 * u;
            last_arb = (1.0 * common.exp()).max(0.2);
            last_op = (2.0 * (1.05 * common + resid).exp()).max(0.2);
            let op = Decimal::from_f64_retain(last_op).unwrap().round_dp(4);
            let arb = Decimal::from_f64_retain(last_arb).unwrap().round_dp(4);
            store2.update_book(make_usdc_peg_book(ts));
            for (sym, px) in [("OP/USDT", op), ("ARB/USDT", arb)] {
                store2.update_book(make_perp_book(
                    ExchangeId::Binance,
                    sym,
                    px - dec!(0.0002),
                    px + dec!(0.0002),
                    dec!(15_000),
                    dec!(15_000),
                    ts,
                ));
            }
            let _ = tracker2.sample_universe(&syms, &store2, &sys.exchanges, ts);
        }

        // 大盘急跌 -2%（OP 与 ARB 同步跌 -2%）：协整残差近似 0，严禁误触发！
        let crash_ts = t0 + 100 * 3_600_000;
        let crash_op = Decimal::from_f64_retain(last_op * 0.98).unwrap().round_dp(4);
        let crash_arb = Decimal::from_f64_retain(last_arb * 0.98).unwrap().round_dp(4);
        store2.update_book(make_usdc_peg_book(crash_ts));
        store2.update_book(make_perp_book(
            ExchangeId::Binance,
            "OP/USDT",
            crash_op - dec!(0.0002),
            crash_op + dec!(0.0002),
            dec!(15_000),
            dec!(15_000),
            crash_ts,
        ));
        store2.update_book(make_perp_book(
            ExchangeId::Binance,
            "ARB/USDT",
            crash_arb - dec!(0.0001),
            crash_arb + dec!(0.0001),
            dec!(15_000),
            dec!(15_000),
            crash_ts,
        ));
        let crash_snaps = tracker2.sample_universe(&syms, &store2, &sys.exchanges, crash_ts);
        let enabled = sys.exchanges.enabled_exchanges();
        let pf = AccountPortfolio::new_paper(&sys.paper, &enabled);
        let crash_ctx = RangingEvalContext {
            store: &store2,
            exchanges: &sys.exchanges,
            portfolio: &pf,
            spec_provider: None,
            now_ms: crash_ts,
        };
        assert!(
            evaluate_cointegrated_pair_mr(&crash_snaps, &tracker2, &crash_ctx).is_none(),
            "Macro parallel crash must NOT trigger pair mean-reversion!"
        );

        // 随后大盘企稳且 OP 相对 ARB 产生 ~140 bps 协整偏离（足以覆盖 2× VIP0 4-leg 全口径往返成本）：触发同所 Long OP + Short ARB
        let div_ts = crash_ts + 5_000;
        let div_op = Decimal::from_f64_retain(last_op * 0.986).unwrap().round_dp(4);
        let div_arb = Decimal::from_f64_retain(last_arb * 1.000).unwrap().round_dp(4);
        store2.update_book(make_usdc_peg_book(div_ts));
        store2.update_book(make_perp_book(
            ExchangeId::Binance,
            "OP/USDT",
            div_op - dec!(0.0002),
            div_op + dec!(0.0002),
            dec!(15_000),
            dec!(15_000),
            div_ts,
        ));
        store2.update_book(make_perp_book(
            ExchangeId::Binance,
            "ARB/USDT",
            div_arb - dec!(0.0001),
            div_arb + dec!(0.0001),
            dec!(15_000),
            dec!(15_000),
            div_ts,
        ));
        let div_snaps = tracker2.sample_universe(&syms, &store2, &sys.exchanges, div_ts);
        let div_ctx = RangingEvalContext {
            store: &store2,
            exchanges: &sys.exchanges,
            portfolio: &pf,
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
        let enabled = sys.exchanges.enabled_exchanges();
        let pf = AccountPortfolio::new_paper(&sys.paper, &enabled);
        store.update_book(make_usdc_peg_book(now_ms));
        store.update_book(make_perp_book(
            ExchangeId::Binance,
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
            portfolio: &pf,
            spec_provider: None,
            now_ms,
        };
        assert!(evaluate_bollinger_limit_fade(&bb_snap, None, &ctx_flat).is_none());

        bb_snap.obi_top10 = 0.34; // 十档厚买墙吸收确认 -> 准许被动接多
        bb_snap.book_pressure_bps = 0.25;
        let bb_opp = evaluate_bollinger_limit_fade(&bb_snap, None, &ctx_flat)
            .expect("absorbed wick must fade");
        assert_eq!(bb_opp.legs[0].exchange, ExchangeId::Binance);
        assert_eq!(bb_opp.legs[0].side, Side::Buy);

        // Avellaneda-Stoikov 双边保留价与跨所净库存偏斜测试
        let mut as_snap = base_snapshot("SOL/USDT", now_ms);
        as_snap.zscore_5m = 0.10;
        as_snap.ret_1m_bps = 0.0;
        as_snap.obi_top5 = 0.0;
        as_snap.realized_vol_5m_bps = 22.0;

        // 零库存时同时挂 Bid 与 Ask 双边被动报价
        let two_sided = evaluate_avellaneda_stoikov_quotes(&as_snap, &ctx_flat);
        assert_eq!(two_sided.len(), 2, "flat inventory A-S must emit dual-sided Bid+Ask quotes");
        assert!(two_sided.iter().any(|o| o.legs[0].side == Side::Buy));
        assert!(two_sided.iter().any(|o| o.legs[0].side == Side::Sell));

        // 跨所多头重仓（即使在 OKX 持仓，也通过跨所汇总压制 Binance Bid）
        pf.sync_live_perp_positions(&[(
            ExchangeId::Okx,
            "SOL/USDT".to_string(),
            dec!(6.0),
        )]);
        let ctx_inv = RangingEvalContext {
            store: &store,
            exchanges: &sys.exchanges,
            portfolio: &pf,
            spec_provider: None,
            now_ms,
        };
        let long_inv_quotes = evaluate_avellaneda_stoikov_quotes(&as_snap, &ctx_inv);
        assert_eq!(long_inv_quotes.len(), 1);
        assert_eq!(long_inv_quotes[0].legs[0].side, Side::Sell);

        // 跨所空头重仓 -> 自动压制 Ask，仅报被动买单减库存
        pf.sync_live_perp_positions(&[(
            ExchangeId::Okx,
            "SOL/USDT".to_string(),
            dec!(-6.0),
        )]);
        let short_inv_quotes = evaluate_avellaneda_stoikov_quotes(&as_snap, &ctx_inv);
        assert_eq!(short_inv_quotes.len(), 1);
        assert_eq!(short_inv_quotes[0].legs[0].side, Side::Buy);

        // 毒流 OFI 飙升时 A-S 做市必须立即熔断停报
        as_snap.ofi_top5_norm = 0.75;
        assert!(evaluate_avellaneda_stoikov_quotes(&as_snap, &ctx_inv).is_empty());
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
