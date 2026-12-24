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
use crate::plugin::{
    quantize_leg_price, quantize_leg_qty_floor, validate_strict_market_spec, MarketSpecProvider,
};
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
const GRID_ADVERSE_SELECTION_BPS_DEC: Decimal = dec!(3.20);
const GRID_MIN_NET_BPS_DEC: Decimal = dec!(5.50);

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
const BB_FADE_ADVERSE_SELECTION_BPS_DEC: Decimal = dec!(3.80);
const BB_FADE_MIN_NET_BPS_DEC: Decimal = dec!(7.50);
const BB_FADE_MAX_TREND_ER_30M: f32 = 0.38;
const BB_FADE_MAX_30M_TREND_MOVE_BPS: f32 = 75.0;
/// 被动挂单允许的最大单跳粒度（bps）：超过 2.5 bps/tick 的粗粒度低价币直接跳过，避免单跳磨损吞噬 Maker 边际。
const MAX_PASSIVE_SINGLE_TICK_BPS: Decimal = dec!(2.50);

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
/// Avellaneda-Stoikov 订单到达强度衰减系数 $\kappa$（$\text{bps}^{-1}$），用于折算被动挂单成交概率 $\exp(-\kappa \delta)$。
pub const AS_MM_FILL_INTENSITY_KAPPA_PER_BPS: f64 = 0.025;
const AS_MM_ADVERSE_SELECTION_BPS_DEC: Decimal = dec!(3.60);
const AS_MM_MIN_NET_BPS_DEC: Decimal = dec!(4.50);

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

/// 震荡市与波段策略评估只读上下文（强制注入实时 `AccountPortfolio` 投影，并支持实例级名义本金与最低净边际覆盖）。
pub(crate) struct RangingEvalContext<'a> {
    pub store: &'a MarketStore,
    pub exchanges: &'a ExchangesConfig,
    pub portfolio: &'a AccountPortfolio,
    pub spec_provider: Option<&'a dyn MarketSpecProvider>,
    pub instance_order_notional_usd: Option<Decimal>,
    pub instance_min_net_spread_bps: Option<Decimal>,
    pub now_ms: i64,
}

impl<'a> RangingEvalContext<'a> {
    /// 优先采用实例级 `order_notional_usd` 覆盖单笔名义本金，未指定时回退策略风险预算默认值。
    #[inline]
    pub(crate) fn resolve_notional_usd(&self, default_usd: f64) -> f64 {
        self.instance_order_notional_usd
            .filter(|v| *v > Decimal::ZERO)
            .and_then(|v| v.to_f64())
            .unwrap_or(default_usd)
    }

    /// 优先采用实例级 `min_net_spread_bps` 覆盖准入门槛，未指定时回退策略默认 `Decimal` 门槛。
    #[inline]
    pub(crate) fn resolve_min_net_bps(&self, default_bps: Decimal) -> Decimal {
        self.instance_min_net_spread_bps.unwrap_or(default_bps)
    }
}

/// 经严格盘口非交叉、五档深度、对侧平仓 VWAP 冲击与 `price_tick` 被动方向截断校验后的 `Post-Only` 合约挂单定点报价。
pub(crate) struct PassiveMakerPerpQuote {
    pub(crate) exchange: ExchangeId,
    pub(crate) limit_px_dec: Decimal,
    pub(crate) qty_dec: Decimal,
    pub(crate) quote_fx_dec: Decimal,
    pub(crate) maker_fee_bps: Decimal,
    pub(crate) taker_fee_bps: Decimal,
    pub(crate) spread_bps: Decimal,
    pub(crate) tick_drag_bps: Decimal,
    /// 平仓端通过 Taker `IocLimit` 穿透对手盘 L2 深度的真实 VWAP 冲击滑点（bps）。
    pub(crate) exit_vwap_impact_bps: Decimal,
    /// 实际挂单限价相对盘口中间价的距离 $\delta$（bps），供 A-S 成交概率指数衰减 $\exp(-\kappa \delta)$ 核算。
    pub(crate) quote_distance_from_mid_bps: Decimal,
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

    let total_notional = ctx.resolve_notional_usd(compute_risk_budget_notional_usd(28.0));
    let rung_notional = (total_notional * 0.5).max(50.0);
    let rung_step_bps = (grid_half_band_bps * 0.35).clamp(3.0, 18.0);
    let rung_offsets = [(1u8, 0.0_f32), (2u8, rung_step_bps)];
    let min_net_bps = ctx.resolve_min_net_bps(GRID_MIN_NET_BPS_DEC);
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
        // 实盘 ExitPlan 统一通过 Taker IocLimit 出场：严格采用 Maker 开仓费 + 100% Taker 平仓费 + 半点差 + 平仓端 L2 VWAP 冲击滑点
        let cost = RoundTripCost {
            entry_fee_bps: quote.maker_fee_bps,
            exit_fee_bps: quote.taker_fee_bps,
            entry_vwap_impact_bps: Decimal::ZERO,
            exit_vwap_impact_bps: quote.exit_vwap_impact_bps,
            spread_crossing_bps: (quote.spread_bps * dec!(0.5)).round_dp(4),
            funding_or_carry_drag_bps: Decimal::ZERO,
            fx_cushion_bps: fx_cushion,
            tick_lot_drag_bps: quote.tick_drag_bps,
            adverse_selection_bps: GRID_ADVERSE_SELECTION_BPS_DEC,
        };
        let base_gross_dec = f64_to_dec(
            ((grid_half_band_bps * 0.80 + offset_bps + s.zscore_5m.abs() * 3.5) as f64)
                .clamp(0.0, 75.0),
            4,
        );
        let gross_dec = (base_gross_dec + quote.spread_bps * dec!(0.5))
            .min(dec!(75.0))
            .round_dp(4);
        let net_dec = (gross_dec - cost.total_bps()).round_dp(4);
        if net_dec < min_net_bps {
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
                    "[ATR动态网格L{}] {} {:?} {} ({} | Z={:+.2}, step={:.1}bps, off={:.1}bps, net={:.2}bps)",
                    level,
                    s.symbol,
                    side,
                    quote.exchange,
                    reason_zh,
                    s.zscore_5m,
                    grid_half_band_bps,
                    offset_bps,
                    net_dec
                ),
                symbol: &s.symbol,
                side,
                gross_bps: gross_dec,
                cost,
                net_bps: net_dec,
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

pub(crate) fn build_pair_mr_opportunity(
    snap_a: &SymbolFeatureSnapshot,
    snap_b: &SymbolFeatureSnapshot,
    stats: PairCointegrationStats,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    let stop_bps_dec = f64_to_dec((stats.spread_std_bps as f64 * 2.0).clamp(40.0, 220.0), 2);
    let default_base_leg_usd = crate::types::compute_risk_budget_notional(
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
    let eff_beta = stats.beta.abs().clamp(0.20, 4.00);
    let base_leg_usd = if let Some(inst_total) = ctx
        .instance_order_notional_usd
        .filter(|v| *v > Decimal::ZERO)
        .and_then(|v| v.to_f64())
    {
        (inst_total / (1.0 + eff_beta)).max(50.0)
    } else {
        default_base_leg_usd
    };
    let hedge_leg_b_usd = (base_leg_usd * eff_beta).clamp(50.0, 4_000.0);

    // 协整残差 S = ln(A) - beta * ln(B)：无论做多 S（Long A / Short B）或做空 S（Short A / Long B），
    // A 腿名义本金均为 N_A，B 腿对冲名义本金均为 beta * N_A，对应预期毛美元收敛额 = N_A * |ΔS|。
    let (long_snap, short_snap, long_target_usd, short_target_usd, a_is_long) =
        if stats.zscore <= -PAIR_MR_MIN_ZSCORE {
            (snap_a, snap_b, base_leg_usd, hedge_leg_b_usd, true)
        } else {
            (snap_b, snap_a, hedge_leg_b_usd, base_leg_usd, false)
        };

    let (venue, long_q, short_q) = select_shared_pair_perp_venue(
        &long_snap.symbol,
        &short_snap.symbol,
        long_target_usd,
        short_target_usd,
        ctx,
    )?;
    let long_usd = long_q.qty_dec * long_q.avg_px_dec * long_q.quote_fx_dec;
    let short_usd = short_q.qty_dec * short_q.avg_px_dec * short_q.quote_fx_dec;
    let total_usd = long_usd + short_usd;
    if total_usd <= Decimal::ZERO {
        return None;
    }

    // 统一以双腿总部署毛名义本金 `total_usd = long_usd + short_usd` 作为唯一分母（SSOT）：
    // 确保 `notional_usd * net_bps / 10_000 == 真实双腿预期美元净利`，彻底消除 `1 + beta` 倍收益虚增与止损迟钝。
    let w_long = long_usd / total_usd;
    let w_short = short_usd / total_usd;
    let hold_hrs = (stats.ou_half_life_hours * 2.0).clamp(4.0, 120.0);
    let hold_periods_8h = f64_to_dec(hold_hrs / 8.0, 6);
    let long_fund_8h = if long_snap.funding_rate_bps.is_finite() {
        f64_to_dec(long_snap.funding_rate_bps as f64, 4)
    } else {
        Decimal::ZERO
    };
    let short_fund_8h = if short_snap.funding_rate_bps.is_finite() {
        f64_to_dec(short_snap.funding_rate_bps as f64, 4)
    } else {
        Decimal::ZERO
    };
    let funding_drag_bps =
        ((w_long * long_fund_8h - w_short * short_fund_8h) * hold_periods_8h).max(Decimal::ZERO);
    let capital_drag_bps = f64_to_dec((800.0 * hold_hrs) / 8760.0, 4);

    let entry_fee_bps = (w_long * long_q.fee_bps + w_short * short_q.fee_bps).round_dp(4);
    let spread_cross = (w_long * long_q.spread_bps + w_short * short_q.spread_bps).round_dp(4);
    let entry_impact =
        (w_long * long_q.entry_vwap_impact_bps + w_short * short_q.entry_vwap_impact_bps).round_dp(4);
    let exit_impact =
        (w_long * long_q.exit_vwap_impact_bps + w_short * short_q.exit_vwap_impact_bps).round_dp(4);
    let tick_drag = (w_long * long_q.tick_drag_bps + w_short * short_q.tick_drag_bps).round_dp(4);
    let fx_cushion = (w_long * fx_cushion_for(venue, &long_snap.symbol)
        + w_short * fx_cushion_for(venue, &short_snap.symbol))
    .round_dp(4);
    let cost = RoundTripCost {
        entry_fee_bps,
        exit_fee_bps: entry_fee_bps,
        entry_vwap_impact_bps: entry_impact,
        exit_vwap_impact_bps: exit_impact,
        spread_crossing_bps: spread_cross,
        funding_or_carry_drag_bps: (funding_drag_bps + capital_drag_bps).round_dp(4),
        fx_cushion_bps: fx_cushion,
        tick_lot_drag_bps: tick_drag,
        adverse_selection_bps: Decimal::ZERO,
    };
    let raw_spread_reversion_bps =
        f64_to_dec(((stats.spread_dev_bps.abs() * 0.65) as f64).clamp(0.0, 400.0), 4);
    let leg_a_usd = if a_is_long { long_usd } else { short_usd };
    let expected_gross_usd = leg_a_usd * raw_spread_reversion_bps / dec!(10000);
    let gross_dec = ((expected_gross_usd / total_usd) * dec!(10000)).round_dp(4);
    let cost_total_dec = cost.total_bps();
    let net_dec = (gross_dec - cost_total_dec).round_dp(4);
    if !cost.passes_conservative_net_edge_gate(net_dec) {
        return None;
    }
    if let Some(min_override) = ctx.instance_min_net_spread_bps {
        if net_dec < min_override {
            return None;
        }
    }

    let notional_out = total_usd.round_dp(4);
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
            "[慢频协整配对回归] Long {} / Short {} @ {} (Z={:+.2}, corr={:.2}, beta={:.2}, HL={:.1}h, net={:.2}bps)",
            long_snap.symbol,
            short_snap.symbol,
            venue,
            stats.zscore,
            stats.return_corr,
            stats.beta,
            stats.ou_half_life_hours,
            net_dec
        ),
        raw_spread_bps: gross_dec,
        estimated_cost_bps: cost_total_dec,
        factor_score_bps: net_dec,
        edge_estimate: None,
        notional_usd: notional_out,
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
        if sw.has_30m_span()
            && (sw.efficiency_ratio_30m > BB_FADE_MAX_TREND_ER_30M
                || sw.ret_30m_bps.abs() > BB_FADE_MAX_30M_TREND_MOVE_BPS)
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

    let notional_usd = ctx.resolve_notional_usd(compute_risk_budget_notional_usd(24.0));
    let quote = quote_passive_maker_perp_leg(s.primary_exchange, &s.symbol, side, notional_usd, ctx)?;
    let fx_cushion = fx_cushion_for(quote.exchange, &s.symbol);
    let cost = RoundTripCost {
        entry_fee_bps: quote.maker_fee_bps,
        exit_fee_bps: quote.taker_fee_bps,
        entry_vwap_impact_bps: Decimal::ZERO,
        exit_vwap_impact_bps: quote.exit_vwap_impact_bps,
        spread_crossing_bps: (quote.spread_bps * dec!(0.5)).round_dp(4),
        funding_or_carry_drag_bps: Decimal::ZERO,
        fx_cushion_bps: fx_cushion,
        tick_lot_drag_bps: quote.tick_drag_bps,
        adverse_selection_bps: BB_FADE_ADVERSE_SELECTION_BPS_DEC,
    };
    let swing_bps = s.ret_5m_bps.abs().max(s.ret_1m_bps.abs());
    let base_gross_dec =
        f64_to_dec(((swing_bps * 0.58 + s.obi_top10.abs() * 10.0) as f64).clamp(0.0, 75.0), 4);
    let gross_dec = (base_gross_dec + quote.spread_bps * dec!(0.5))
        .min(dec!(75.0))
        .round_dp(4);
    let net_dec = (gross_dec - cost.total_bps()).round_dp(4);
    if net_dec < ctx.resolve_min_net_bps(BB_FADE_MIN_NET_BPS_DEC) {
        return None;
    }

    Some(build_single_leg_passive_opportunity(
        PassiveSignalSpec {
            algo: AlgorithmId::QuantBollingerLimitFade,
            route_key: format!("quant_bb_fade:{}:{}:{}", s.symbol, dir_key, quote.exchange.as_str()),
            summary: format!(
                "[通道极值接针] {} {:?} {} ({} | Z={:+.2}, OBI10={:+.2}, net={:.2}bps)",
                s.symbol, side, quote.exchange, reason_zh, s.zscore_5m, s.obi_top10, net_dec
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

/// 计算 Avellaneda-Stoikov 被动挂单在距中间价深度 $\delta$（bps）下的成交概率指数衰减折算预期毛边际（bps）：
/// $$E[\text{Gross}(\delta)] = (R_{\text{rev}} + \delta) \cdot \exp(-\kappa \delta)$$
/// 严禁把 `AS_MM_ADVERSE_SELECTION_BPS` 线性混入毛边际与成本项代数抵消；该函数在唯一有限最优深度 $\delta^* = \max(0, 1/\kappa - R_{\text{rev}})$ 后呈指数衰减趋零。
pub fn compute_as_expected_gross_bps(
    reversion_amplitude_bps: Decimal,
    quote_depth_from_mid_bps: Decimal,
    kappa_per_bps: f64,
) -> Decimal {
    if kappa_per_bps <= 0.0 || !kappa_per_bps.is_finite() {
        return Decimal::ZERO;
    }
    let rev = reversion_amplitude_bps.max(Decimal::ZERO).to_f64().unwrap_or(0.0);
    let delta = quote_depth_from_mid_bps.max(Decimal::ZERO).to_f64().unwrap_or(0.0);
    let fill_prob = (-kappa_per_bps * delta).exp();
    let expected = (rev + delta) * fill_prob;
    f64_to_dec(expected.max(0.0), 4)
}

/// 震荡策略 4 (`quant_as_mm:`): 真正 Avellaneda-Stoikov 保留价双边被动做市（Bid + Ask 同步报价 + 跨所净库存偏斜）。
/// 1. 保留价偏斜由库存与风险厌恶 $\gamma$ 驱动，最优半点差由 $\frac{1}{2}\gamma\sigma + \frac{1}{\gamma}\ln(1+\gamma/\kappa)$ 导出，**绝不混入逆向选择常数**；
/// 2. 预期毛边际乘以成交概率指数衰减因子 $\exp(-\kappa \delta)$，存在唯一有限最优挂单深度，越远挂单期望净利单调衰减为负；
/// 3. 往返成本严格扣除 `Maker 开仓费 + 100% Taker 平仓费 + 半点差 + 平仓端 L2 VWAP 冲击滑点 + 逆向选择惩罚`。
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
    let gamma = AS_MM_RISK_AVERSION_GAMMA as f64;
    let as_liquidity_term_bps =
        ((1.0 / gamma) * (1.0 + gamma / AS_MM_FILL_INTENSITY_KAPPA_PER_BPS).ln()) as f32;
    let half_spread_bps =
        (0.5 * AS_MM_RISK_AVERSION_GAMMA * eff_vol_bps + as_liquidity_term_bps).clamp(4.0, 28.0);

    let total_notional = ctx.resolve_notional_usd(compute_risk_budget_notional_usd(20.0));
    let side_notional = (total_notional * 0.5).max(50.0);
    let min_net_bps = ctx.resolve_min_net_bps(AS_MM_MIN_NET_BPS_DEC);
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
        let reversion_amp_dec =
            f64_to_dec((0.85 * eff_vol_bps + directional_skew * 0.65) as f64, 4);
        let gross_dec = compute_as_expected_gross_bps(
            reversion_amp_dec,
            quote.quote_distance_from_mid_bps,
            AS_MM_FILL_INTENSITY_KAPPA_PER_BPS,
        );
        let cost = RoundTripCost {
            entry_fee_bps: quote.maker_fee_bps,
            exit_fee_bps: quote.taker_fee_bps,
            entry_vwap_impact_bps: Decimal::ZERO,
            exit_vwap_impact_bps: quote.exit_vwap_impact_bps,
            spread_crossing_bps: (quote.spread_bps * dec!(0.5)).round_dp(4),
            funding_or_carry_drag_bps: Decimal::ZERO,
            fx_cushion_bps: fx_cushion_for(quote.exchange, &s.symbol),
            tick_lot_drag_bps: quote.tick_drag_bps,
            adverse_selection_bps: AS_MM_ADVERSE_SELECTION_BPS_DEC,
        };
        let net_dec = (gross_dec - cost.total_bps()).round_dp(4);
        if net_dec < min_net_bps {
            continue;
        }
        out.push(build_single_leg_passive_opportunity(
            PassiveSignalSpec {
                algo: AlgorithmId::QuantAsMarketMaker,
                route_key: format!("quant_as_mm:{}:{}:{}", s.symbol, dir_key, quote.exchange.as_str()),
                summary: format!(
                    "[A-S双边做市] {} {:?} {} (inv={:+.2}, r_shift={:+.1}bps, delta={:.2}bps, net={:.2}bps)",
                    s.symbol,
                    side,
                    quote.exchange,
                    inv_ratio,
                    reservation_shift_bps,
                    quote.quote_distance_from_mid_bps,
                    net_dec
                ),
                symbol: &s.symbol,
                side,
                gross_bps: gross_dec,
                cost,
                net_bps: net_dec,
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

pub(crate) fn quote_passive_maker_perp_leg_at_offset(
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
    if !book.has_multi_level_l2() {
        return None;
    }
    let fx_dec = ctx
        .store
        .try_venue_quote_to_usdt_rate_at(exchange, symbol, InstrumentType::Perp, ctx.now_ms)
        .filter(|v| *v > Decimal::ZERO)?;
    let (best_bid, best_ask) = (book.best_bid()?.price, book.best_ask()?.price);
    if best_bid <= Decimal::ZERO || best_ask <= best_bid {
        return None;
    }
    let mid_px = (best_bid + best_ask) * dec!(0.5);
    let notional_dec = Decimal::from_f64(notional_usd).filter(|v| *v > Decimal::ZERO)?;
    let native_notional = notional_dec / fx_dec;
    // 校验双边 L2 具备至少目标名义金额的真实挂单厚度，防止在 $1 空壳薄盘口挂被动单。
    book.vwap_buy_by_quote(native_notional)?;
    let est_sell_qty = native_notional / best_bid;
    book.vwap_sell_base(est_sell_qty)?;

    let spec = match ctx.spec_provider {
        Some(p) => Some(validate_strict_market_spec(p.market_spec(
            exchange,
            symbol,
            InstrumentType::Perp,
        )?)?),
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
        let single_tick_bps = (sp.price_tick / limit_px) * dec!(10000);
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
    let (_, exit_impact_dec) = book.quote_executable_base(
        side.opposite(),
        qty,
        crate::types::DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
    )?;
    let maker_bps_dec = ctx
        .exchanges
        .fee_bps_for(exchange, symbol, InstrumentType::Perp, true)
        .round_dp(4);
    let taker_bps_dec = ctx
        .exchanges
        .fee_bps_for(exchange, symbol, InstrumentType::Perp, false)
        .round_dp(4);
    let tick_drag_bps = ((drag_px / limit_px) * dec!(10000)).max(Decimal::ZERO).round_dp(4);
    let spread_bps = book.spread_bps().unwrap_or(Decimal::ZERO).max(Decimal::ZERO).round_dp(4);
    let quote_distance_from_mid_bps =
        (((mid_px - limit_px).abs() / mid_px) * dec!(10000)).round_dp(4);

    Some(PassiveMakerPerpQuote {
        exchange,
        limit_px_dec: limit_px,
        qty_dec: qty,
        quote_fx_dec: fx_dec,
        maker_fee_bps: maker_bps_dec,
        taker_fee_bps: taker_bps_dec,
        spread_bps,
        tick_drag_bps,
        exit_vwap_impact_bps: exit_impact_dec.max(Decimal::ZERO).round_dp(4),
        quote_distance_from_mid_bps,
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

/// 综合双腿 `手续费 + 实际盘口点差 + 多档 L2 开平仓 VWAP 冲击 + Tick 损耗 + 稳定币汇率缓冲` 挑选加权总摩擦最低的同所合约配对交易所。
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
    let mut best_weighted_friction = Decimal::MAX;
    for ex in PASSIVE_MAKER_VENUES {
        let ex_cfg = ctx.exchanges.get(ex);
        if !ex_cfg.enabled {
            continue;
        }
        let long_fee_bps = ctx
            .exchanges
            .fee_bps_for(ex, long_symbol, InstrumentType::Perp, false);
        let short_fee_bps = ctx
            .exchanges
            .fee_bps_for(ex, short_symbol, InstrumentType::Perp, false);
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
        let l_usd = lq.qty_dec * lq.avg_px_dec * lq.quote_fx_dec;
        let s_usd = sq.qty_dec * sq.avg_px_dec * sq.quote_fx_dec;
        let tot_usd = l_usd + s_usd;
        if tot_usd <= Decimal::ZERO {
            continue;
        }
        let l_friction = lq.round_trip_friction_bps(fx_cushion_for(ex, long_symbol));
        let s_friction = sq.round_trip_friction_bps(fx_cushion_for(ex, short_symbol));
        let weighted_friction = (l_usd * l_friction + s_usd * s_friction) / tot_usd;
        if weighted_friction < best_weighted_friction {
            best_weighted_friction = weighted_friction;
            best = Some((ex, lq, sq));
        }
    }
    best
}

pub(crate) fn fx_cushion_for(exchange: ExchangeId, symbol: &str) -> Decimal {
    if venue_settles_in_usdc(exchange, symbol) {
        CROSS_STABLE_QUANT_FX_CUSHION_BPS
    } else {
        Decimal::ZERO
    }
}

pub(crate) struct PassiveSignalSpec<'a> {
    pub(crate) algo: AlgorithmId,
    pub(crate) route_key: String,
    pub(crate) summary: String,
    pub(crate) symbol: &'a str,
    pub(crate) side: Side,
    pub(crate) gross_bps: Decimal,
    pub(crate) cost: RoundTripCost,
    pub(crate) net_bps: Decimal,
    pub(crate) now_ms: i64,
}

pub(crate) fn build_single_leg_passive_opportunity(
    spec: PassiveSignalSpec<'_>,
    quote: &PassiveMakerPerpQuote,
) -> ArbitrageOpportunity {
    let notional_usd = (quote.qty_dec * quote.limit_px_dec * quote.quote_fx_dec).round_dp(2);
    let gross_dec = spec.gross_bps.round_dp(4);
    let cost_total_dec = spec.cost.total_bps();
    let net_dec = spec.net_bps.round_dp(4);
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
        estimated_cost_bps: cost_total_dec,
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
            instance_order_notional_usd: None,
            instance_min_net_spread_bps: None,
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
            instance_order_notional_usd: None,
            instance_min_net_spread_bps: None,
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
            instance_order_notional_usd: None,
            instance_min_net_spread_bps: None,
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
            instance_order_notional_usd: None,
            instance_min_net_spread_bps: None,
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
            instance_order_notional_usd: None,
            instance_min_net_spread_bps: None,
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
