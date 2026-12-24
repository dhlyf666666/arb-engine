//! 主从盘流动性脱钩与异常插针均值回归狙击策略引擎（现货+永续独立双扫、插针腿先行执行、步长/基础币扣费配平与精确单次汇率折算）。

use std::sync::Arc;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::{DislocationStrategyConfig, ExchangesConfig, SystemConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::plugin::{
    compute_matched_dual_leg_sizing, quantize_leg_price, validate_strict_market_spec,
    MarketSpecProvider, StrategyMarketSpec,
};
use crate::strategy::ArbitrageStrategy;
use crate::types::{
    split_symbol, AlgorithmId, ArbitrageOpportunity, ExchangeId, ExitPlan, InstrumentType,
    OpportunityIntentKind, OrderBookSnapshot, PlannedLeg, Side, StrategyKind, VwapFill,
};

/// 插针回归狙击额外瞬时冲击缓冲（bps）。
const DISLOCATION_SLIPPAGE_BUFFER_BPS: Decimal = dec!(2.0);
/// 跨越 `USDC` 与 `USDT` 不同稳定币结算所对冲时的汇率摩擦缓冲（bps）。
const CROSS_STABLE_DISLOCATION_FX_BPS: Decimal = dec!(0.5);
/// 基点换算常数 `10_000`。
const BPS_SCALE: Decimal = dec!(10000);
/// 平仓跨盘口半点差折算系数 `0.5`。
const HALF_SPREAD_FACTOR: Decimal = dec!(0.5);

fn venue_settles_in_usdc(ex: ExchangeId, symbol: &str) -> bool {
    ex == ExchangeId::Hyperliquid
        || split_symbol(symbol).is_some_and(|(_, q)| q.eq_ignore_ascii_case("USDC"))
}

/// 主从盘价格脱离与异常插针均值回归狙击策略。
pub struct DislocationWickSniperStrategy {
    static_cfg: Option<DislocationStrategyConfig>,
}

struct DislocationEvalContext<'a> {
    cfg: &'a DislocationStrategyConfig,
    symbol: &'a str,
    target_ex: ExchangeId,
    target_inst: InstrumentType,
    target_book: &'a OrderBookSnapshot,
    primary_anchor: ExchangeId,
    consensus_mid: Decimal,
    store: &'a MarketStore,
    exchanges: &'a ExchangesConfig,
    portfolio: Option<&'a AccountPortfolio>,
    spec_provider: Option<&'a dyn MarketSpecProvider>,
    now_ms: i64,
}

impl<'a> DislocationEvalContext<'a> {
    fn quote_fx(&self, ex: ExchangeId, instrument: InstrumentType) -> Option<Decimal> {
        self.store
            .try_venue_quote_to_usdt_rate_at(ex, self.symbol, instrument, self.now_ms)
            .filter(|fx| *fx > Decimal::ZERO)
    }

    /// 当注入了 `MarketSpecProvider` 时严格 Fail-Closed：缺失或非法规格直接返回 `None`。
    fn spec(&self, ex: ExchangeId, inst: InstrumentType) -> Option<Option<StrategyMarketSpec>> {
        match self.spec_provider {
            Some(p) => p
                .market_spec(ex, self.symbol, inst)
                .and_then(validate_strict_market_spec)
                .map(Some),
            None => Some(None),
        }
    }
}

fn anchor_liquidity_rank(ex: ExchangeId) -> u8 {
    match ex {
        ExchangeId::Binance => 0,
        ExchangeId::Okx => 1,
        ExchangeId::Bybit => 2,
        ExchangeId::Astralx | ExchangeId::Hotcoin | ExchangeId::Hyperliquid => 3,
    }
}

fn opportunity_anchor_exchange(opp: &ArbitrageOpportunity) -> ExchangeId {
    opp.legs
        .get(1)
        .map_or(ExchangeId::Binance, |leg| leg.exchange)
}

/// 构造保留完整 `Decimal` / `price_tick` 精度的插针狙击执行腿（彻底消除 `.round_dp(6)` 截断失真）。
fn build_wick_leg(
    leg_index: usize,
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
    side: Side,
    worst_price: Decimal,
    quantity: Decimal,
) -> PlannedLeg {
    PlannedLeg {
        leg_index,
        exchange,
        symbol: symbol.to_string(),
        instrument,
        side,
        expected_price: worst_price.normalize(),
        quantity: quantity.normalize(),
        client_order_id: None,
        reduce_only: false,
    }
}

fn compute_dislocation_round_trip_friction_bps(
    ctx: &DislocationEvalContext<'_>,
    hedge_inst: InstrumentType,
    hedge_book: &OrderBookSnapshot,
    lot_rounding_drag_bps: Decimal,
) -> Decimal {
    let target_fee = ctx
        .exchanges
        .fee_bps_for(ctx.target_ex, ctx.symbol, ctx.target_inst, false);
    let anchor_fee = ctx
        .exchanges
        .fee_bps_for(ctx.primary_anchor, ctx.symbol, hedge_inst, false);
    let open_and_close_fees = (target_fee + anchor_fee) * dec!(2);
    let target_sp = ctx
        .target_book
        .spread_bps()
        .unwrap_or(Decimal::ZERO)
        .max(Decimal::ZERO);
    let anchor_sp = hedge_book
        .spread_bps()
        .unwrap_or(Decimal::ZERO)
        .max(Decimal::ZERO);
    let exit_half_spread_bps = (target_sp + anchor_sp) * HALF_SPREAD_FACTOR;
    let fx_bps = if venue_settles_in_usdc(ctx.target_ex, ctx.symbol)
        != venue_settles_in_usdc(ctx.primary_anchor, ctx.symbol)
    {
        CROSS_STABLE_DISLOCATION_FX_BPS
    } else {
        Decimal::ZERO
    };
    (open_and_close_fees
        + exit_half_spread_bps
        + DISLOCATION_SLIPPAGE_BUFFER_BPS
        + fx_bps
        + lot_rounding_drag_bps)
        .round_dp(2)
}

impl DislocationWickSniperStrategy {
    /// 使用指定静态配置构造插针狙击策略实例。
    pub fn new(cfg: DislocationStrategyConfig) -> Self {
        Self {
            static_cfg: Some(cfg),
        }
    }

    /// 构造跟随运行时配置热更新的动态插针狙击策略实例。
    pub fn dynamic() -> Self {
        Self { static_cfg: None }
    }

    fn resolve_anchor_consensus_mid(
        cfg: &DislocationStrategyConfig,
        venue_ref_mids: &[(ExchangeId, Decimal)],
        target_ex: ExchangeId,
        anchor_ex: ExchangeId,
    ) -> Option<Decimal> {
        let anchor_mid = venue_ref_mids
            .iter()
            .find(|(ex, _)| *ex == anchor_ex)
            .map(|(_, m)| *m)?;
        if anchor_mid <= Decimal::ZERO {
            return None;
        }
        if venue_ref_mids.len() == 2 {
            return Some(anchor_mid);
        }

        for &(ref_ex, ref_mid) in venue_ref_mids {
            if ref_ex == target_ex || ref_ex == anchor_ex || ref_mid <= Decimal::ZERO {
                continue;
            }
            let avg_mid = (anchor_mid + ref_mid) / dec!(2);
            let div_bps = (((anchor_mid - ref_mid).abs() / avg_mid) * BPS_SCALE).round_dp(2);
            if div_bps <= cfg.max_anchor_divergence_bps {
                return Some(avg_mid);
            }
        }
        None
    }

    /// 检测目标从盘向下插针机会：`legs[0]` 先行吃入目标从盘低价买单（现货买单自动配平扣减基础币手续费），`legs[1]` 在主交易所卖出对冲锁仓。
    fn evaluate_downward_wick(ctx: &DislocationEvalContext<'_>) -> Option<ArbitrageOpportunity> {
        if !ctx.target_book.has_multi_level_l2() {
            return None;
        }
        if ctx
            .store
            .detect_adverse_toxic_jump(ctx.primary_anchor, ctx.symbol, Side::Sell, ctx.now_ms)
            .is_some()
        {
            return None;
        }
        let target_fx = ctx.quote_fx(ctx.target_ex, ctx.target_inst)?;
        let probe_buy = ctx
            .target_book
            .vwap_buy_by_quote(ctx.cfg.target_notional_usd / target_fx)?;
        if probe_buy.base_qty <= Decimal::ZERO || probe_buy.avg_price <= Decimal::ZERO {
            return None;
        }

        let (hedge_inst, hedge_book, _) = Self::select_anchor_sell_hedge(ctx, probe_buy.base_qty)?;
        let anchor_fx = ctx.quote_fx(ctx.primary_anchor, hedge_inst)?;
        let target_spec = ctx.spec(ctx.target_ex, ctx.target_inst)?;
        let anchor_spec = ctx.spec(ctx.primary_anchor, hedge_inst)?;
        let buy_fee_rate =
            ctx.exchanges
                .taker_fee_rate_for(ctx.target_ex, ctx.symbol, ctx.target_inst);
        let sized = compute_matched_dual_leg_sizing(
            probe_buy.base_qty,
            ctx.target_inst,
            buy_fee_rate,
            target_spec,
            anchor_spec,
        )?;
        let buy_fill = ctx.target_book.vwap_buy_base(sized.buy_order_qty)?;
        let hedge_fill = hedge_book.vwap_sell_base(sized.sell_order_qty)?;
        let (q_buy_limit, buy_tick_drag) =
            quantize_leg_price(buy_fill.worst_price, Side::Buy, false, target_spec)?;
        let (q_hedge_limit, hedge_tick_drag) =
            quantize_leg_price(hedge_fill.worst_price, Side::Sell, false, anchor_spec)?;

        let buy_px_usdt = (buy_fill.avg_price + buy_tick_drag) * target_fx;
        let hedge_px_usdt =
            (hedge_fill.avg_price - hedge_tick_drag).max(Decimal::ZERO) * anchor_fx;
        if buy_px_usdt <= Decimal::ZERO {
            return None;
        }
        let buy_notional_usd = sized.buy_order_qty * buy_px_usdt;
        let hedge_notional_usd = sized.sell_order_qty * hedge_px_usdt;
        if target_spec.is_some_and(|s| !s.meets_min_notional(buy_notional_usd))
            || anchor_spec.is_some_and(|s| !s.meets_min_notional(hedge_notional_usd))
        {
            return None;
        }

        let gross_bps = (((hedge_px_usdt - buy_px_usdt) / buy_px_usdt) * BPS_SCALE).round_dp(2);
        if gross_bps < ctx.cfg.min_dislocation_bps || gross_bps > ctx.cfg.max_dislocation_bps {
            return None;
        }

        let total_friction_bps = compute_dislocation_round_trip_friction_bps(
            ctx,
            hedge_inst,
            &hedge_book,
            sized.lot_rounding_drag_bps,
        );
        let net_bps = (gross_bps - total_friction_bps).round_dp(2);
        if net_bps <= Decimal::ZERO {
            return None;
        }

        let notional_usd = buy_notional_usd.round_dp(2);

        Some(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Dislocation,
            algorithm: AlgorithmId::DislocationWickSniper,
            route_key: format!(
                "dislocation:{}:buy-{}->hedge-{}",
                ctx.symbol,
                ctx.target_ex.as_str(),
                ctx.primary_anchor.as_str()
            ),
            summary: format!(
                "Wick Snipe {} {:?} Buy on {} @ {} (-{:.0} bps vs Anchor {}) + {:?} Sell Hedge on {} @ {}",
                ctx.symbol,
                ctx.target_inst,
                ctx.target_ex,
                buy_fill.avg_price.normalize(),
                gross_bps,
                ctx.primary_anchor,
                hedge_inst,
                ctx.primary_anchor,
                hedge_fill.avg_price.normalize()
            ),
            raw_spread_bps: gross_bps,
            estimated_cost_bps: total_friction_bps,
            factor_score_bps: net_bps,
            edge_estimate: None,
            notional_usd,
            annualized_yield_pct: None,
            legs: vec![
                build_wick_leg(
                    0,
                    ctx.target_ex,
                    ctx.symbol,
                    ctx.target_inst,
                    Side::Buy,
                    q_buy_limit,
                    sized.buy_order_qty,
                ),
                build_wick_leg(
                    1,
                    ctx.primary_anchor,
                    ctx.symbol,
                    hedge_inst,
                    Side::Sell,
                    q_hedge_limit,
                    sized.sell_order_qty,
                ),
            ],
            detected_at_ms: ctx.now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: if ctx.target_inst == InstrumentType::Perp
                || hedge_inst == InstrumentType::Perp
            {
                ExitPlan::derive_for_opportunity(
                    AlgorithmId::DislocationWickSniper,
                    net_bps,
                    Some(gross_bps),
                    total_friction_bps,
                )
            } else {
                None
            },
            cost_breakdown: None,
            cost_estimate: None,
        })
    }

    fn select_anchor_sell_hedge(
        ctx: &DislocationEvalContext<'_>,
        base_qty: Decimal,
    ) -> Option<(InstrumentType, Arc<OrderBookSnapshot>, VwapFill)> {
        if ctx.cfg.hedge_with_anchor_perp {
            if let Some(perp_book) = ctx.store.get_fresh_strategy_book(
                ctx.primary_anchor,
                ctx.symbol,
                InstrumentType::Perp,
                ctx.now_ms,
                false,
            ) {
                if let Some(fill) = perp_book.vwap_sell_base(base_qty) {
                    return Some((InstrumentType::Perp, perp_book, fill));
                }
            }
        }
        let spot_book = ctx.store.get_fresh_strategy_book(
            ctx.primary_anchor,
            ctx.symbol,
            InstrumentType::Spot,
            ctx.now_ms,
            false,
        )?;
        spot_book
            .vwap_sell_base(base_qty)
            .map(|fill| (InstrumentType::Spot, spot_book, fill))
    }

    /// 检测目标从盘向上插针机会：`legs[0]` 先行在插针从盘卖出锁定溢价，`legs[1]` 在主交易所买入对冲（现货买回自动补足基础币手续费）。
    fn evaluate_upward_spike(ctx: &DislocationEvalContext<'_>) -> Option<ArbitrageOpportunity> {
        let (base_asset, _) = split_symbol(ctx.symbol)?;
        if ctx.consensus_mid <= Decimal::ZERO {
            return None;
        }
        if ctx
            .store
            .detect_adverse_toxic_jump(ctx.primary_anchor, ctx.symbol, Side::Buy, ctx.now_ms)
            .is_some()
        {
            return None;
        }
        let raw_approx_qty = ctx.cfg.target_notional_usd / ctx.consensus_mid;
        if raw_approx_qty <= Decimal::ZERO {
            return None;
        }
        let (buy_inst, hedge_book, _) = Self::select_anchor_buy_hedge(ctx, raw_approx_qty)?;
        let target_spec = ctx.spec(ctx.target_ex, ctx.target_inst)?;
        let anchor_spec = ctx.spec(ctx.primary_anchor, buy_inst)?;
        let anchor_buy_fee_rate =
            ctx.exchanges
                .taker_fee_rate_for(ctx.primary_anchor, ctx.symbol, buy_inst);
        let sized = compute_matched_dual_leg_sizing(
            raw_approx_qty,
            buy_inst,
            anchor_buy_fee_rate,
            anchor_spec,
            target_spec,
        )?;

        let has_inv = if ctx.target_inst == InstrumentType::Perp {
            true
        } else {
            ctx.portfolio
                .map(|p| p.spot_balance(ctx.target_ex, base_asset) >= sized.sell_order_qty)
                .unwrap_or(true)
        };
        if !has_inv {
            return None;
        }

        let target_fx = ctx.quote_fx(ctx.target_ex, ctx.target_inst)?;
        let anchor_fx = ctx.quote_fx(ctx.primary_anchor, buy_inst)?;
        let sell_fill = ctx.target_book.vwap_sell_base(sized.sell_order_qty)?;
        let buy_back = hedge_book.vwap_buy_base(sized.buy_order_qty)?;
        let (q_sell_limit, sell_tick_drag) =
            quantize_leg_price(sell_fill.worst_price, Side::Sell, false, target_spec)?;
        let (q_buy_limit, buy_tick_drag) =
            quantize_leg_price(buy_back.worst_price, Side::Buy, false, anchor_spec)?;

        let sell_px_usdt =
            (sell_fill.avg_price - sell_tick_drag).max(Decimal::ZERO) * target_fx;
        let buy_px_usdt = (buy_back.avg_price + buy_tick_drag) * anchor_fx;
        if buy_px_usdt <= Decimal::ZERO {
            return None;
        }
        let sell_notional_usd = sized.sell_order_qty * sell_px_usdt;
        let buy_notional_usd = sized.buy_order_qty * buy_px_usdt;
        if target_spec.is_some_and(|s| !s.meets_min_notional(sell_notional_usd))
            || anchor_spec.is_some_and(|s| !s.meets_min_notional(buy_notional_usd))
        {
            return None;
        }

        let gross_bps = (((sell_px_usdt - buy_px_usdt) / buy_px_usdt) * BPS_SCALE).round_dp(2);
        if gross_bps < ctx.cfg.min_dislocation_bps || gross_bps > ctx.cfg.max_dislocation_bps {
            return None;
        }

        let total_friction_bps = compute_dislocation_round_trip_friction_bps(
            ctx,
            buy_inst,
            &hedge_book,
            sized.lot_rounding_drag_bps,
        );
        let net_bps = (gross_bps - total_friction_bps).round_dp(2);
        if net_bps <= Decimal::ZERO {
            return None;
        }

        let notional_usd = buy_notional_usd.round_dp(2);

        Some(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Dislocation,
            algorithm: AlgorithmId::DislocationWickSniper,
            route_key: format!(
                "dislocation:{}:sell-{}->hedge-{}",
                ctx.symbol,
                ctx.target_ex.as_str(),
                ctx.primary_anchor.as_str()
            ),
            summary: format!(
                "Spike Snipe {} {:?} Sell on {} @ {} (+{:.0} bps vs Anchor {}) + {:?} Buy Hedge on {} @ {}",
                ctx.symbol,
                ctx.target_inst,
                ctx.target_ex,
                sell_fill.avg_price.normalize(),
                gross_bps,
                ctx.primary_anchor,
                buy_inst,
                ctx.primary_anchor,
                buy_back.avg_price.normalize()
            ),
            raw_spread_bps: gross_bps,
            estimated_cost_bps: total_friction_bps,
            factor_score_bps: net_bps,
            edge_estimate: None,
            notional_usd,
            annualized_yield_pct: None,
            legs: vec![
                build_wick_leg(
                    0,
                    ctx.target_ex,
                    ctx.symbol,
                    ctx.target_inst,
                    Side::Sell,
                    q_sell_limit,
                    sized.sell_order_qty,
                ),
                build_wick_leg(
                    1,
                    ctx.primary_anchor,
                    ctx.symbol,
                    buy_inst,
                    Side::Buy,
                    q_buy_limit,
                    sized.buy_order_qty,
                ),
            ],
            detected_at_ms: ctx.now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: if ctx.target_inst == InstrumentType::Perp
                || buy_inst == InstrumentType::Perp
            {
                ExitPlan::derive_for_opportunity(
                    AlgorithmId::DislocationWickSniper,
                    net_bps,
                    Some(gross_bps),
                    total_friction_bps,
                )
            } else {
                None
            },
            cost_breakdown: None,
            cost_estimate: None,
        })
    }

    fn select_anchor_buy_hedge(
        ctx: &DislocationEvalContext<'_>,
        base_qty: Decimal,
    ) -> Option<(InstrumentType, Arc<OrderBookSnapshot>, VwapFill)> {
        if ctx.cfg.hedge_with_anchor_perp {
            if let Some(perp_book) = ctx.store.get_fresh_strategy_book(
                ctx.primary_anchor,
                ctx.symbol,
                InstrumentType::Perp,
                ctx.now_ms,
                false,
            ) {
                if let Some(fill) = perp_book.vwap_buy_base(base_qty) {
                    return Some((InstrumentType::Perp, perp_book, fill));
                }
            }
        }
        let spot_book = ctx.store.get_fresh_strategy_book(
            ctx.primary_anchor,
            ctx.symbol,
            InstrumentType::Spot,
            ctx.now_ms,
            false,
        )?;
        spot_book
            .vwap_buy_base(base_qty)
            .map(|fill| (InstrumentType::Spot, spot_book, fill))
    }

    /// 独立扫描所有活跃交易所的现货（`Spot`）与永续合约（`Perp`）盘口。
    pub fn evaluate_for_symbols(
        cfg: &DislocationStrategyConfig,
        symbols_subset: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        Self::evaluate_for_symbols_with_specs(
            cfg,
            symbols_subset,
            store,
            exchanges,
            portfolio,
            None,
            now_ms,
        )
    }

    /// 支持注入 `MarketSpecProvider` 的现货+永续全品种插针狙击扫描入口。
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_for_symbols_with_specs(
        cfg: &DislocationStrategyConfig,
        symbols_subset: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        portfolio: Option<&AccountPortfolio>,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        if !cfg.enabled {
            return Vec::new();
        }
        let enabled_venues = exchanges.enabled_exchanges();
        if enabled_venues.len() < 2 {
            return Vec::new();
        }

        let mut opportunities = Vec::new();
        for symbol in symbols_subset {
            let mut candidate_targets: Vec<(ExchangeId, InstrumentType, Arc<OrderBookSnapshot>)> =
                Vec::with_capacity(enabled_venues.len() * 2);
            let mut venue_ref_mids: Vec<(ExchangeId, Decimal)> =
                Vec::with_capacity(enabled_venues.len());

            for &ex in &enabled_venues {
                let mut rep_mid: Option<Decimal> = None;
                for inst in [InstrumentType::Spot, InstrumentType::Perp] {
                    let Some(fx) = store
                        .try_venue_quote_to_usdt_rate_at(ex, symbol, inst, now_ms)
                        .filter(|v| *v > Decimal::ZERO)
                    else {
                        continue;
                    };
                    if let Some(book) =
                        store.get_fresh_strategy_book(ex, symbol, inst, now_ms, false)
                    {
                        if let Some(mid) = book.mid_price() {
                            if rep_mid.is_none() {
                                rep_mid = Some(mid * fx);
                            }
                            candidate_targets.push((ex, inst, book));
                        }
                    }
                }
                if let Some(mid_usdt) = rep_mid {
                    venue_ref_mids.push((ex, mid_usdt));
                }
            }
            if venue_ref_mids.len() < 2 {
                continue;
            }

            for (target_ex, target_inst, target_book) in &candidate_targets {
                for &(anchor_ex, _) in &venue_ref_mids {
                    if anchor_ex == *target_ex {
                        continue;
                    }
                    let Some(consensus_mid) = Self::resolve_anchor_consensus_mid(
                        cfg,
                        &venue_ref_mids,
                        *target_ex,
                        anchor_ex,
                    ) else {
                        continue;
                    };
                    let ctx = DislocationEvalContext {
                        cfg,
                        symbol,
                        target_ex: *target_ex,
                        target_inst: *target_inst,
                        target_book,
                        primary_anchor: anchor_ex,
                        consensus_mid,
                        store,
                        exchanges,
                        portfolio,
                        spec_provider,
                        now_ms,
                    };
                    if let Some(opp) = Self::evaluate_downward_wick(&ctx) {
                        opportunities.push(opp);
                    }
                    if let Some(opp) = Self::evaluate_upward_spike(&ctx) {
                        opportunities.push(opp);
                    }
                }
            }
        }

        opportunities.sort_by_key(|o| {
            (
                anchor_liquidity_rank(opportunity_anchor_exchange(o)),
                std::cmp::Reverse(o.effective_ranking_bps()),
            )
        });
        opportunities
    }
}

impl ArbitrageStrategy for DislocationWickSniperStrategy {
    fn kind(&self) -> StrategyKind {
        StrategyKind::Dislocation
    }

    fn evaluate_dynamic(
        &self,
        store: &MarketStore,
        sys_cfg: &SystemConfig,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cfg = self
            .static_cfg
            .as_ref()
            .unwrap_or(&sys_cfg.strategies.dislocation);
        Self::evaluate_for_symbols(
            cfg,
            &cfg.symbols,
            store,
            &sys_cfg.exchanges,
            portfolio,
            now_ms,
        )
    }
}
