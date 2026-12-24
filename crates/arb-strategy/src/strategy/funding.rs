//! 衍生品期现与跨所双永续资金费率套利策略引擎（实盘/仿真零分叉结算时间窗、净双腿费率扣费年化、步长/基础币扣费对齐与负费率翻转自动退场信号）。

use std::sync::Arc;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::{ExchangesConfig, FundingStrategyConfig, SystemConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::plugin::{
    compute_matched_dual_leg_sizing, quantize_leg_price, quantize_leg_qty_floor, MarketSpecProvider,
    StrategyMarketSpec,
};
use crate::strategy::ArbitrageStrategy;
use crate::types::{
    compute_risk_budget_notional, split_symbol, AlgorithmId, ArbitrageOpportunity, ExchangeId,
    ExitPlan, FundingRateTick, InstrumentType, OpportunityIntentKind, OrderBookSnapshot,
    PlannedLeg, RiskBudgetSizingInput, RoundTripCost, Side, StrategyKind,
    DEFAULT_MAX_BBO_TOP1_PARTICIPATION, DEFAULT_PER_TRADE_RISK_FRACTION,
};

/// 策略允许的最大资金费率快照陈旧毫秒数。
const MAX_STRATEGY_FUNDING_STALENESS_MS: i64 = 180_000;
/// 跨所双永续相对同所期现的费率门槛折算系数。
const CROSS_PERP_THRESHOLD_RATIO: Decimal = dec!(0.65);
/// 资金费率/基差 Carry 默认多日评估持仓窗口（72 小时 = 3 天，按几何衰减折算真实可回收周期）。
const CARRY_EVAL_HORIZON_HOURS: u32 = 72;
/// 8 小时结算周期单期资金费持续性几何衰减因子（防高估峰值费率持续时间）。
const CARRY_8H_CYCLE_DECAY: Decimal = dec!(0.92);
/// 4 小时结算周期单期资金费持续性几何衰减因子。
const CARRY_4H_CYCLE_DECAY: Decimal = dec!(0.94);
/// 1~2 小时高频结算周期单期资金费持续性几何衰减因子。
const CARRY_FAST_CYCLE_DECAY: Decimal = dec!(0.97);
/// 资金占用/借币机会成本保守年化门槛（8.0% APR，用于折算 Carry 持仓期间资本占用摩擦）。
const CARRY_CAPITAL_LOCKUP_APR_PCT: Decimal = dec!(8.0);
/// 资金费率 Carry 风险预算 sizing 的默认基差止损距离（60 bps，与 `ExitPlan` 同步）。
const CARRY_BASIS_STOP_DISTANCE_BPS: Decimal = dec!(60.0);
/// 判定双腿即将迎来同一批整点结算的时间对齐窗口（30 分钟）。
const COINCIDENT_SETTLEMENT_WINDOW_MS: i64 = 1_800_000;
/// 即将到来的首轮整点结算要求的最低净正向收息底线（bps）。
const MIN_IMMINENT_SETTLEMENT_NET_BPS: Decimal = dec!(0.2);
/// 扣除四腿全摩擦摊销后的最低净年化收益率硬底线（%）。
const MIN_NET_FUNDING_APR_FLOOR_PCT: Decimal = dec!(5.0);
/// 1 小时结算周期合约允许建仓的整点前最大提前量（18 分钟）。
const HOURLY_PRE_SETTLEMENT_MAX_LEAD_MS: i64 = 1_080_000;
/// 多小时结算周期合约（2h / 4h / 8h）允许建仓的结算前最大提前量（45 分钟）。
const MULTI_HOUR_PRE_SETTLEMENT_MAX_LEAD_MS: i64 = 2_700_000;
/// 临近整点结算前停止新开仓的安全缓冲（45 秒）。
const PRE_SETTLEMENT_MIN_LEAD_MS: i64 = 45_000;
/// 跨所双永续允许的最大建仓价差偏离上限（bps）。
const MAX_RATIONAL_FUNDING_BASIS_BPS: Decimal = dec!(150.0);
/// 跨越 `USDC` 与 `USDT` 不同稳定币保证金所建仓时的汇率滑点安全垫（bps）。
const CROSS_STABLE_FUNDING_FX_CUSHION_BPS: Decimal = dec!(0.5);
/// 基点换算常数 `10_000`。
const BPS_SCALE: Decimal = dec!(10000);
/// 平仓跨盘口半点差折算系数 `0.5`。
const HALF_SPREAD_FACTOR: Decimal = dec!(0.5);

/// 活跃资金费率对冲仓位只读快照（用于检测资金费率翻负并生成 `reduce_only` 自动平仓信号）。
#[derive(Debug, Clone)]
pub struct OpenFundingHedgeView {
    pub symbol: String,
    pub long_exchange: ExchangeId,
    pub long_instrument: InstrumentType,
    pub short_exchange: ExchangeId,
    pub short_instrument: InstrumentType,
    pub matched_base_qty: Decimal,
}

/// 单条合约腿即将结算的现金流校验参数。
struct SettlementLegSchedule<'a> {
    tick: &'a FundingRateTick,
    interval_hours: u32,
    signed_yield_bps: Decimal,
}

/// 资金费率类策略只读扫描上下文。
struct FundingScanContext<'a> {
    cfg: &'a FundingStrategyConfig,
    store: &'a MarketStore,
    exchanges: &'a ExchangesConfig,
    portfolio: Option<&'a AccountPortfolio>,
    spec_provider: Option<&'a dyn MarketSpecProvider>,
    now_ms: i64,
}

fn venue_settles_in_usdc(ex: ExchangeId, symbol: &str) -> bool {
    ex == ExchangeId::Hyperliquid
        || split_symbol(symbol).is_some_and(|(_, q)| q.eq_ignore_ascii_case("USDC"))
}

impl<'a> FundingScanContext<'a> {
    fn fresh_funding(&self, ex: ExchangeId, symbol: &str) -> Option<Arc<FundingRateTick>> {
        let tick = self.store.get_funding(ex, symbol)?;
        if self.now_ms.saturating_sub(tick.timestamp_ms) > MAX_STRATEGY_FUNDING_STALENESS_MS {
            return None;
        }
        Some(tick)
    }

    fn fresh_book(
        &self,
        ex: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<Arc<OrderBookSnapshot>> {
        self.store
            .get_fresh_strategy_book(ex, symbol, instrument, self.now_ms, true)
    }

    fn quote_fx(&self, ex: ExchangeId, symbol: &str, instrument: InstrumentType) -> Option<Decimal> {
        self.store
            .try_venue_quote_to_usdt_rate_at(ex, symbol, instrument, self.now_ms)
            .filter(|fx| *fx > Decimal::ZERO)
    }

    /// 当注入了 `MarketSpecProvider` 时严格 Fail-Closed：缺失交易对规格直接返回 `None` 阻断发单。
    fn spec(
        &self,
        ex: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<Option<StrategyMarketSpec>> {
        match self.spec_provider {
            Some(p) => p.market_spec(ex, symbol, instrument).map(Some),
            None => Some(None),
        }
    }

    /// 预测下一期保守资金费率（bps），遵循交易所 `F = P + clamp(I - P)` 机制：
    /// 当做空收正息腿出现永续倒挂贴水（`mark - index <= -2 bps`）或做多收负息腿出现大幅正溢价（`>= +2 bps`）时判定为拥挤反转陷阱并 Fail-Closed 返回 `None`。
    fn predict_conservative_rate_bps(
        &self,
        ex: ExchangeId,
        symbol: &str,
        tick: &FundingRateTick,
        is_short: bool,
    ) -> Option<Decimal> {
        let raw_bps = tick.funding_rate_bps();
        let ema_bps = self
            .store
            .smoothed_funding_rate(ex, symbol)
            .map(|r| r * BPS_SCALE)
            .unwrap_or(raw_bps);
        let base_bps = if is_short {
            raw_bps.min(ema_bps)
        } else {
            raw_bps.max(ema_bps)
        };
        if tick.mark_price > Decimal::ZERO && tick.index_price > Decimal::ZERO {
            let premium_bps =
                ((tick.mark_price - tick.index_price) / tick.index_price) * BPS_SCALE;
            if is_short && base_bps > Decimal::ZERO {
                if premium_bps <= -dec!(2.0) {
                    return None;
                }
                if premium_bps < Decimal::ZERO {
                    return Some((base_bps + premium_bps).max(Decimal::ZERO));
                }
                return Some(base_bps);
            }
            if !is_short && base_bps < Decimal::ZERO {
                if premium_bps >= dec!(2.0) {
                    return None;
                }
                if premium_bps > Decimal::ZERO {
                    return Some((base_bps + premium_bps).min(Decimal::ZERO));
                }
                return Some(base_bps);
            }
        }
        Some(base_bps)
    }

    fn remaining_ms_to_settlement(&self, tick: &FundingRateTick, interval_hours: u32) -> i64 {
        let cycle_ms = i64::from(interval_hours.max(1)) * 3_600_000;
        if tick.next_funding_time_ms > self.now_ms {
            tick.next_funding_time_ms - self.now_ms
        } else {
            cycle_ms - self.now_ms.rem_euclid(cycle_ms)
        }
    }

    /// 实盘与仿真/回放 100% 零分叉同源校验：严禁为 `FeedSource::Simulated` 开后门跳过结算时间窗口。
    fn is_in_pre_settlement_window(&self, tick: &FundingRateTick, interval_hours: u32) -> bool {
        let lead_ms = self.remaining_ms_to_settlement(tick, interval_hours);
        let max_lead_ms = if interval_hours <= 1 {
            HOURLY_PRE_SETTLEMENT_MAX_LEAD_MS
        } else {
            MULTI_HOUR_PRE_SETTLEMENT_MAX_LEAD_MS
        };
        (PRE_SETTLEMENT_MIN_LEAD_MS..=max_lead_ms).contains(&lead_ms)
    }

    fn verify_cross_settlement_alignment(
        &self,
        long_leg: SettlementLegSchedule<'_>,
        short_leg: SettlementLegSchedule<'_>,
    ) -> bool {
        let long_rem = self.remaining_ms_to_settlement(long_leg.tick, long_leg.interval_hours);
        let short_rem = self.remaining_ms_to_settlement(short_leg.tick, short_leg.interval_hours);

        let (fast, fast_rem, slow, slow_rem) =
            if long_leg.interval_hours <= short_leg.interval_hours {
                (&long_leg, long_rem, &short_leg, short_rem)
            } else {
                (&short_leg, short_rem, &long_leg, long_rem)
            };

        if !self.is_in_pre_settlement_window(fast.tick, fast.interval_hours) {
            return false;
        }

        if fast.interval_hours != slow.interval_hours {
            if fast.signed_yield_bps <= MIN_IMMINENT_SETTLEMENT_NET_BPS
                && slow_rem > MULTI_HOUR_PRE_SETTLEMENT_MAX_LEAD_MS
            {
                return false;
            }
            let fast_cycle_ms = i64::from(fast.interval_hours.max(1)) * 3_600_000;
            let fast_count_until_slow = if slow_rem >= fast_rem {
                1 + ((slow_rem - fast_rem) / fast_cycle_ms)
            } else {
                0
            };
            let cumulative_through_slow = Decimal::from(fast_count_until_slow)
                * fast.signed_yield_bps
                + slow.signed_yield_bps;
            if cumulative_through_slow <= MIN_IMMINENT_SETTLEMENT_NET_BPS {
                return false;
            }
        }

        let earliest_rem = long_rem.min(short_rem);
        let long_coincident = long_rem <= earliest_rem + COINCIDENT_SETTLEMENT_WINDOW_MS;
        let short_coincident = short_rem <= earliest_rem + COINCIDENT_SETTLEMENT_WINDOW_MS;
        let mut imminent_net = Decimal::ZERO;
        if long_coincident {
            imminent_net += long_leg.signed_yield_bps;
        }
        if short_coincident {
            imminent_net += short_leg.signed_yield_bps;
        }
        imminent_net > MIN_IMMINENT_SETTLEMENT_NET_BPS
    }

    /// 按几何持续性衰减折算多日持仓窗口内的保守累计资金费收益（bps），避免把当前峰值费率线性外推。
    fn conservative_leg_carry_bps(
        leg_yield_bps: Decimal,
        interval_hours: u32,
        hold_hrs: Decimal,
    ) -> Decimal {
        let raw_cycles = (hold_hrs / Decimal::from(interval_hours.max(1)))
            .floor()
            .max(Decimal::ONE);
        if leg_yield_bps <= Decimal::ZERO {
            return leg_yield_bps * raw_cycles;
        }
        let decay = if interval_hours <= 2 {
            CARRY_FAST_CYCLE_DECAY
        } else if interval_hours <= 4 {
            CARRY_4H_CYCLE_DECAY
        } else {
            CARRY_8H_CYCLE_DECAY
        };
        let n = raw_cycles.to_string().parse::<u32>().unwrap_or(9).min(72);
        let mut factor = Decimal::ONE;
        let mut sum_weight = Decimal::ZERO;
        for _ in 0..n {
            sum_weight += factor;
            factor *= decay;
        }
        (leg_yield_bps * sum_weight).round_dp(4)
    }

    /// 折算多日持仓期间的资金占用/借币摩擦成本（bps）：`年化门槛 8% × 持仓小时 / 8760 × 资金占用倍数`。
    fn capital_lockup_drag_bps(hold_hrs: Decimal, capital_multiplier: Decimal) -> Decimal {
        let annual_bps = CARRY_CAPITAL_LOCKUP_APR_PCT * dec!(100);
        ((annual_bps * hold_hrs / dec!(8760)) * capital_multiplier).round_dp(4)
    }

    /// 基于风险预算 sizing（`risk_budget / 60bps 基差止损距离`）与配置上限解析单笔 Carry 目标名义金额。
    fn risk_budgeted_target_notional_usd(&self) -> Option<Decimal> {
        let ref_equity = self.cfg.target_notional_usd * dec!(10);
        compute_risk_budget_notional(RiskBudgetSizingInput {
            equity_usd: ref_equity,
            risk_fraction: DEFAULT_PER_TRADE_RISK_FRACTION,
            stop_distance_bps: CARRY_BASIS_STOP_DISTANCE_BPS,
            realized_vol_bps: None,
            max_notional_usd: self.cfg.target_notional_usd,
        })
    }
}

/// 构造保留完整 `Decimal` / `price_tick` 精度的资金费率计划腿。
#[allow(clippy::too_many_arguments)]
fn build_funding_leg(
    leg_index: usize,
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
    side: Side,
    worst_price: Decimal,
    quantity: Decimal,
    reduce_only: bool,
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
        reduce_only,
    }
}

fn estimate_exit_half_spread_bps(book_a: &OrderBookSnapshot, book_b: &OrderBookSnapshot) -> Decimal {
    let sp_a = book_a.spread_bps().unwrap_or(Decimal::ZERO).max(Decimal::ZERO);
    let sp_b = book_b.spread_bps().unwrap_or(Decimal::ZERO).max(Decimal::ZERO);
    (sp_a + sp_b) * HALF_SPREAD_FACTOR
}

/// 衍生品资金费率套利引擎：支持「同所期现吃息 (`funding:`)」、「跨所双永续资金费率差 (`cross_funding:`)」及负费率翻转平仓检测。
#[derive(Default)]
pub struct FundingRateStrategy {
    override_cfg: Option<FundingStrategyConfig>,
}

impl FundingRateStrategy {
    /// 使用指定静态配置构造资金费率套利策略实例。
    pub fn new(config: FundingStrategyConfig) -> Self {
        Self {
            override_cfg: Some(config),
        }
    }

    /// 构造跟随运行时配置热更新的动态资金费率套利策略实例。
    pub fn dynamic() -> Self {
        Self { override_cfg: None }
    }

    /// 按给定配置扫描配置的全部交易对。
    pub fn evaluate_with_config(
        cfg: &FundingStrategyConfig,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        Self::evaluate_for_symbols(cfg, &cfg.symbols, store, exchanges, now_ms)
    }

    /// 针对脏币对切片评估同所期现吃息与跨所双永续资金费率差机会。
    pub fn evaluate_for_symbols(
        cfg: &FundingStrategyConfig,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        Self::evaluate_filtered(cfg, symbols, store, exchanges, None, None, now_ms, None)
    }

    /// 按单一指定 `AlgorithmId` 执行定向资金费率评估。
    pub fn evaluate_for_algorithm(
        algo: AlgorithmId,
        cfg: &FundingStrategyConfig,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        Self::evaluate_filtered(
            cfg,
            symbols,
            store,
            exchanges,
            None,
            None,
            now_ms,
            Some(algo),
        )
    }

    /// 支持同时注入 `AccountPortfolio`（触发负费率翻转平仓信号）与 `MarketSpecProvider` 的定向资金费率评估入口。
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_for_algorithm_with_specs(
        algo: AlgorithmId,
        cfg: &FundingStrategyConfig,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        portfolio: Option<&AccountPortfolio>,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        Self::evaluate_filtered(
            cfg,
            symbols,
            store,
            exchanges,
            portfolio,
            spec_provider,
            now_ms,
            Some(algo),
        )
    }

    /// 针对一组显式打开的期现或跨所双永续持仓检测资金费率翻负退场信号（返回带 `reduce_only: true` 合约平仓腿的逃生指令）。
    pub fn detect_negative_funding_flip_exits(
        positions: &[OpenFundingHedgeView],
        store: &MarketStore,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let mut exits = Vec::with_capacity(positions.len());
        for pos in positions {
            if let Some(exit_opp) =
                Self::evaluate_single_position_flip_exit(pos, store, spec_provider, now_ms)
            {
                exits.push(exit_opp);
            }
        }
        exits
    }

    fn evaluate_single_position_flip_exit(
        pos: &OpenFundingHedgeView,
        store: &MarketStore,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Option<ArbitrageOpportunity> {
        if pos.matched_base_qty <= Decimal::ZERO {
            return None;
        }
        let short_tick = store.get_funding(pos.short_exchange, &pos.symbol)?;
        if now_ms.saturating_sub(short_tick.timestamp_ms) > MAX_STRATEGY_FUNDING_STALENESS_MS {
            return None;
        }
        let short_hrs = store
            .funding_interval_hours(pos.short_exchange, &pos.symbol)
            .max(1);
        let short_hourly_bps = short_tick.funding_rate_bps() / Decimal::from(short_hrs);
        let short_pred_hourly_bps =
            predict_single_leg_hourly_bps(&short_tick, short_hrs, true);

        let (long_hourly_bps, long_pred_hourly_bps) = if pos.long_instrument == InstrumentType::Perp
        {
            let long_tick = store.get_funding(pos.long_exchange, &pos.symbol)?;
            if now_ms.saturating_sub(long_tick.timestamp_ms) > MAX_STRATEGY_FUNDING_STALENESS_MS {
                return None;
            }
            let long_hrs = store
                .funding_interval_hours(pos.long_exchange, &pos.symbol)
                .max(1);
            (
                long_tick.funding_rate_bps() / Decimal::from(long_hrs),
                predict_single_leg_hourly_bps(&long_tick, long_hrs, false),
            )
        } else {
            (Decimal::ZERO, Decimal::ZERO)
        };

        let net_hourly_bps = short_hourly_bps - long_hourly_bps;
        let pred_net_hourly_bps = short_pred_hourly_bps - long_pred_hourly_bps;
        if net_hourly_bps >= Decimal::ZERO && pred_net_hourly_bps >= Decimal::ZERO {
            return None;
        }
        let effective_adverse_hourly_bps = net_hourly_bps.min(pred_net_hourly_bps);

        let long_book = store.get_fresh_strategy_book(
            pos.long_exchange,
            &pos.symbol,
            pos.long_instrument,
            now_ms,
            true,
        )?;
        let short_book = store.get_fresh_strategy_book(
            pos.short_exchange,
            &pos.symbol,
            pos.short_instrument,
            now_ms,
            true,
        )?;
        let long_fx = store
            .try_venue_quote_to_usdt_rate_at(
                pos.long_exchange,
                &pos.symbol,
                pos.long_instrument,
                now_ms,
            )
            .filter(|v| *v > Decimal::ZERO)?;
        let _short_fx = store
            .try_venue_quote_to_usdt_rate_at(
                pos.short_exchange,
                &pos.symbol,
                pos.short_instrument,
                now_ms,
            )
            .filter(|v| *v > Decimal::ZERO)?;

        let long_spec =
            spec_provider.and_then(|p| p.market_spec(pos.long_exchange, &pos.symbol, pos.long_instrument));
        let short_spec = spec_provider
            .and_then(|p| p.market_spec(pos.short_exchange, &pos.symbol, pos.short_instrument));
        let close_long_qty = quantize_leg_qty_floor(pos.matched_base_qty, long_spec);
        let close_short_qty = quantize_leg_qty_floor(pos.matched_base_qty, short_spec);
        let matched_qty = close_long_qty.min(close_short_qty);
        if matched_qty <= Decimal::ZERO {
            return None;
        }

        let sell_long_fill = long_book.vwap_sell_base(matched_qty)?;
        let buy_short_fill = short_book.vwap_buy_base(matched_qty)?;
        let (q_sell_long_px, _) =
            quantize_leg_price(sell_long_fill.worst_price, Side::Sell, false, long_spec)?;
        let (q_buy_short_px, _) =
            quantize_leg_price(buy_short_fill.worst_price, Side::Buy, false, short_spec)?;

        let is_cross = pos.long_instrument == InstrumentType::Perp;
        let algo = if is_cross {
            AlgorithmId::CrossPerpFundingArb
        } else {
            AlgorithmId::DerivativesFundingLifecycle
        };
        let route_key = if is_cross {
            format!(
                "cross_funding_exit:{}:{}:{}",
                pos.symbol,
                pos.long_exchange.as_str(),
                pos.short_exchange.as_str()
            )
        } else {
            format!("funding_exit:{}:{}", pos.short_exchange.as_str(), pos.symbol)
        };
        let flipped_apr_pct =
            ((effective_adverse_hourly_bps / dec!(100)) * dec!(24) * dec!(365)).round_dp(2);
        let notional_usd = (matched_qty * sell_long_fill.avg_price * long_fx).round_dp(2);
        let saved_loss_24h_bps = (-effective_adverse_hourly_bps * dec!(24)).round_dp(2);

        Some(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::FundingRate,
            algorithm: algo,
            route_key,
            summary: format!(
                "{} Negative Funding Flip Exit: Close Long {:?} {} + Close Short {:?} {} (Net carry {:+.2} bps/h, {:+.1}% APR)",
                pos.symbol,
                pos.long_instrument,
                pos.long_exchange,
                pos.short_instrument,
                pos.short_exchange,
                net_hourly_bps,
                flipped_apr_pct
            ),
            raw_spread_bps: saved_loss_24h_bps,
            estimated_cost_bps: Decimal::ZERO,
            factor_score_bps: saved_loss_24h_bps,
            edge_estimate: None,
            notional_usd,
            annualized_yield_pct: Some(flipped_apr_pct),
            legs: vec![
                build_funding_leg(
                    0,
                    pos.long_exchange,
                    &pos.symbol,
                    pos.long_instrument,
                    Side::Sell,
                    q_sell_long_px,
                    matched_qty,
                    pos.long_instrument == InstrumentType::Perp,
                ),
                build_funding_leg(
                    1,
                    pos.short_exchange,
                    &pos.symbol,
                    pos.short_instrument,
                    Side::Buy,
                    q_buy_short_px,
                    matched_qty,
                    true,
                ),
            ],
            detected_at_ms: now_ms,
            intent_kind: OpportunityIntentKind::ReduceOnlyExit,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_filtered(
        cfg: &FundingStrategyConfig,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        portfolio: Option<&AccountPortfolio>,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
        filter_algo: Option<AlgorithmId>,
    ) -> Vec<ArbitrageOpportunity> {
        let mut opportunities = Vec::new();
        if cfg.target_notional_usd <= Decimal::ZERO {
            return opportunities;
        }
        let ctx = FundingScanContext {
            cfg,
            store,
            exchanges,
            portfolio,
            spec_provider,
            now_ms,
        };
        let active_exchanges = exchanges.enabled_exchanges();
        let want_single =
            filter_algo.is_none_or(|a| a == AlgorithmId::DerivativesFundingLifecycle);
        let want_cross = filter_algo.is_none_or(|a| a == AlgorithmId::CrossPerpFundingArb);

        for symbol in symbols {
            if want_single {
                for &ex in &active_exchanges {
                    if let Some(exit_opp) = Self::scan_portfolio_single_flip_exit(&ctx, ex, symbol)
                    {
                        opportunities.push(exit_opp);
                        continue;
                    }
                    if let Some(opp) = Self::evaluate_single_venue_spot_perp(&ctx, ex, symbol) {
                        opportunities.push(opp);
                    }
                }
            }
            if want_cross && active_exchanges.len() >= 2 {
                Self::evaluate_cross_perp_funding_mesh(
                    &ctx,
                    &active_exchanges,
                    symbol,
                    &mut opportunities,
                );
            }
        }

        opportunities.sort_by_key(|a| std::cmp::Reverse(a.effective_ranking_bps()));
        opportunities
    }

    fn scan_portfolio_single_flip_exit(
        ctx: &FundingScanContext<'_>,
        ex: ExchangeId,
        symbol: &str,
    ) -> Option<ArbitrageOpportunity> {
        let pf = ctx.portfolio?;
        let (base_asset, _) = split_symbol(symbol)?;
        let short_perp_qty = -pf.perp_position(ex, symbol);
        let spot_base_qty = pf.spot_balance(ex, base_asset);
        let matched = short_perp_qty.min(spot_base_qty);
        if short_perp_qty <= Decimal::ZERO || matched <= Decimal::ZERO {
            return None;
        }
        let view = OpenFundingHedgeView {
            symbol: symbol.to_string(),
            long_exchange: ex,
            long_instrument: InstrumentType::Spot,
            short_exchange: ex,
            short_instrument: InstrumentType::Perp,
            matched_base_qty: matched,
        };
        Self::evaluate_single_position_flip_exit(&view, ctx.store, ctx.spec_provider, ctx.now_ms)
    }

    /// 算法 7 (`funding:`): 同所期现正向资金费率套利。
    /// 1. 现货买入腿前置计入基础币手续费（`fee_in_base_qty`），永续空头腿严格对齐扣费后净基础币量（`0` 裸空头残差）；
    /// 2. 年化收益率严格基于扣除四腿开平仓费用、步长损耗与不利基差摊销后的净双腿资金费率计算。
    fn evaluate_single_venue_spot_perp(
        ctx: &FundingScanContext<'_>,
        ex: ExchangeId,
        symbol: &str,
    ) -> Option<ArbitrageOpportunity> {
        let funding = ctx.fresh_funding(ex, symbol)?;
        let interval_hours = ctx.store.funding_interval_hours(ex, symbol).max(1);
        if !ctx.is_in_pre_settlement_window(&funding, interval_hours) {
            return None;
        }
        let cycles_per_day = Decimal::from(24) / Decimal::from(interval_hours);
        let funding_bps = ctx.predict_conservative_rate_bps(ex, symbol, &funding, true)?;
        let equiv_8h_bps = funding_bps * (cycles_per_day / dec!(3));
        if equiv_8h_bps < ctx.cfg.min_funding_rate_bps || funding_bps <= Decimal::ZERO {
            return None;
        }

        let spot_book = ctx.fresh_book(ex, symbol, InstrumentType::Spot)?;
        let perp_book = ctx.fresh_book(ex, symbol, InstrumentType::Perp)?;
        let spot_fx = ctx.quote_fx(ex, symbol, InstrumentType::Spot)?;
        let perp_fx = ctx.quote_fx(ex, symbol, InstrumentType::Perp)?;
        let target_usd = ctx.risk_budgeted_target_notional_usd()?;
        let probe_spot = spot_book.vwap_buy_by_quote(target_usd / spot_fx)?;
        let spot_fee_rate = ctx.exchanges.taker_fee_rate_for(ex, symbol, InstrumentType::Spot);
        let spot_spec = ctx.spec(ex, symbol, InstrumentType::Spot)?;
        let perp_spec = ctx.spec(ex, symbol, InstrumentType::Perp)?;
        let sized = compute_matched_dual_leg_sizing(
            probe_spot.base_qty,
            InstrumentType::Spot,
            spot_fee_rate,
            spot_spec,
            perp_spec,
        )?;
        let (spot_buy, spot_entry_impact_bps) = spot_book.quote_executable_base(
            Side::Buy,
            sized.buy_order_qty,
            DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
        )?;
        let (perp_short, perp_entry_impact_bps) = perp_book.quote_executable_base(
            Side::Sell,
            sized.sell_order_qty,
            DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
        )?;
        let (_, spot_exit_impact_bps) = spot_book.quote_executable_base(
            Side::Sell,
            sized.sell_order_qty,
            DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
        )?;
        let (_, perp_exit_impact_bps) = perp_book.quote_executable_base(
            Side::Buy,
            sized.sell_order_qty,
            DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
        )?;
        let (q_spot_limit, spot_tick_drag) =
            quantize_leg_price(spot_buy.worst_price, Side::Buy, false, spot_spec)?;
        let (q_perp_limit, perp_tick_drag) =
            quantize_leg_price(perp_short.worst_price, Side::Sell, false, perp_spec)?;

        let eff_spot_px = (spot_buy.avg_price + spot_tick_drag) * spot_fx;
        let eff_perp_px =
            (perp_short.avg_price - perp_tick_drag).max(Decimal::ZERO) * perp_fx;
        if eff_spot_px <= Decimal::ZERO {
            return None;
        }
        let spot_notional_usd = sized.buy_order_qty * eff_spot_px;
        let perp_notional_usd = sized.sell_order_qty * eff_perp_px;
        if spot_spec.is_some_and(|s| !s.meets_min_notional(spot_notional_usd))
            || perp_spec.is_some_and(|s| !s.meets_min_notional(perp_notional_usd))
        {
            return None;
        }

        let basis_bps = ((eff_perp_px - eff_spot_px) / eff_spot_px) * BPS_SCALE;
        if basis_bps < -ctx.cfg.max_adverse_basis_bps || basis_bps > MAX_RATIONAL_FUNDING_BASIS_BPS
        {
            return None;
        }

        let hold_hrs = Decimal::from(CARRY_EVAL_HORIZON_HOURS);
        let one_way_fees_bps = ctx.exchanges.fee_bps_for(ex, symbol, InstrumentType::Spot, false)
            + ctx.exchanges.fee_bps_for(ex, symbol, InstrumentType::Perp, false);
        let exit_spread_drag_bps = estimate_exit_half_spread_bps(&spot_book, &perp_book);
        let adverse_entry_basis_bps = (-basis_bps).max(Decimal::ZERO);
        let tick_drag_bps = ((spot_tick_drag / spot_buy.avg_price) * BPS_SCALE
            + (perp_tick_drag / perp_short.avg_price) * BPS_SCALE)
            .max(Decimal::ZERO);
        let cost = RoundTripCost {
            entry_vwap_impact_bps: (spot_entry_impact_bps + perp_entry_impact_bps).round_dp(4),
            exit_vwap_impact_bps: (spot_exit_impact_bps + perp_exit_impact_bps).round_dp(4),
            entry_fee_bps: one_way_fees_bps,
            exit_fee_bps: one_way_fees_bps,
            spread_crossing_bps: (exit_spread_drag_bps + adverse_entry_basis_bps).round_dp(4),
            tick_lot_drag_bps: (sized.lot_rounding_drag_bps + tick_drag_bps).round_dp(4),
            fx_cushion_bps: Decimal::ZERO,
            funding_or_carry_drag_bps: FundingScanContext::capital_lockup_drag_bps(
                hold_hrs,
                dec!(2.0),
            ),
            adverse_selection_bps: Decimal::ZERO,
        };
        let total_friction_bps = cost.total_bps();
        let favorable_basis_bps = (basis_bps.max(Decimal::ZERO) * dec!(0.50)).round_dp(4);
        let expected_carry_bps = FundingScanContext::conservative_leg_carry_bps(
            funding_bps,
            interval_hours,
            hold_hrs,
        ) + favorable_basis_bps;
        let factor_score_bps = expected_carry_bps - total_friction_bps;
        if !cost.passes_conservative_net_edge_gate(factor_score_bps) {
            return None;
        }

        // 严格基于多日衰减后净收益扣除全口径 VIP0/BBO/资金占用成本后的净年化收益率
        let net_apr_pct = ((factor_score_bps / hold_hrs) / dec!(100)) * dec!(24) * dec!(365);
        let min_apr = ctx
            .cfg
            .min_annualized_yield_pct
            .max(MIN_NET_FUNDING_APR_FLOOR_PCT);
        if net_apr_pct < min_apr {
            return None;
        }

        let actual_notional = spot_notional_usd.round_dp(2);
        Some(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::FundingRate,
            algorithm: AlgorithmId::DerivativesFundingLifecycle,
            route_key: format!("funding:{}:{}", ex.as_str(), symbol),
            summary: format!(
                "{} {} Cash & Carry ({}h): Long Spot @ {} / Short Perp @ {} (Pred {:.2} bps/{}h, {:.1}% Net APR, +{:.2} bps net vs {:.2} bps cost)",
                ex,
                symbol,
                interval_hours,
                spot_buy.avg_price.normalize(),
                perp_short.avg_price.normalize(),
                funding_bps,
                interval_hours,
                net_apr_pct,
                factor_score_bps,
                total_friction_bps
            ),
            raw_spread_bps: expected_carry_bps.round_dp(2),
            estimated_cost_bps: total_friction_bps.round_dp(2),
            factor_score_bps: factor_score_bps.round_dp(2),
            edge_estimate: None,
            notional_usd: actual_notional,
            annualized_yield_pct: Some(net_apr_pct.round_dp(2)),
            legs: vec![
                build_funding_leg(
                    0,
                    ex,
                    symbol,
                    InstrumentType::Spot,
                    Side::Buy,
                    q_spot_limit,
                    sized.buy_order_qty,
                    false,
                ),
                build_funding_leg(
                    1,
                    ex,
                    symbol,
                    InstrumentType::Perp,
                    Side::Sell,
                    q_perp_limit,
                    sized.sell_order_qty,
                    false,
                ),
            ],
            detected_at_ms: ctx.now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: ExitPlan::derive_for_opportunity(
                AlgorithmId::DerivativesFundingLifecycle,
                factor_score_bps,
                Some(basis_bps),
                cost.explicit_fee_bps(),
            ),
            cost_breakdown: Some(cost),
            cost_estimate: None,
        })
    }

    fn evaluate_cross_perp_funding_mesh(
        ctx: &FundingScanContext<'_>,
        active_exchanges: &[ExchangeId],
        symbol: &str,
        out: &mut Vec<ArbitrageOpportunity>,
    ) {
        for &long_ex in active_exchanges {
            for &short_ex in active_exchanges {
                if long_ex == short_ex {
                    continue;
                }
                if let Some(exit_opp) =
                    Self::scan_portfolio_cross_flip_exit(ctx, symbol, long_ex, short_ex)
                {
                    out.push(exit_opp);
                    continue;
                }
                if let Some(opp) =
                    Self::evaluate_cross_perp_funding_pair(ctx, symbol, long_ex, short_ex)
                {
                    out.push(opp);
                }
            }
        }
    }

    fn scan_portfolio_cross_flip_exit(
        ctx: &FundingScanContext<'_>,
        symbol: &str,
        long_ex: ExchangeId,
        short_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        let pf = ctx.portfolio?;
        let long_qty = pf.perp_position(long_ex, symbol);
        let short_qty = -pf.perp_position(short_ex, symbol);
        let matched = long_qty.min(short_qty);
        if long_qty <= Decimal::ZERO || short_qty <= Decimal::ZERO || matched <= Decimal::ZERO {
            return None;
        }
        let view = OpenFundingHedgeView {
            symbol: symbol.to_string(),
            long_exchange: long_ex,
            long_instrument: InstrumentType::Perp,
            short_exchange: short_ex,
            short_instrument: InstrumentType::Perp,
            matched_base_qty: matched,
        };
        Self::evaluate_single_position_flip_exit(&view, ctx.store, ctx.spec_provider, ctx.now_ms)
    }

    /// 算法 8 (`cross_funding:`): 跨所双永续合约资金费率差套利（严格基于净双腿费率差扣除四腿费用摊销计算净年化收益率）。
    fn evaluate_cross_perp_funding_pair(
        ctx: &FundingScanContext<'_>,
        symbol: &str,
        long_ex: ExchangeId,
        short_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        let long_tick = ctx.fresh_funding(long_ex, symbol)?;
        let short_tick = ctx.fresh_funding(short_ex, symbol)?;
        let long_hrs = ctx.store.funding_interval_hours(long_ex, symbol).max(1);
        let short_hrs = ctx.store.funding_interval_hours(short_ex, symbol).max(1);
        let long_bps = ctx.predict_conservative_rate_bps(long_ex, symbol, &long_tick, false)?;
        let short_bps = ctx.predict_conservative_rate_bps(short_ex, symbol, &short_tick, true)?;

        if !ctx.verify_cross_settlement_alignment(
            SettlementLegSchedule {
                tick: &long_tick,
                interval_hours: long_hrs,
                signed_yield_bps: -long_bps,
            },
            SettlementLegSchedule {
                tick: &short_tick,
                interval_hours: short_hrs,
                signed_yield_bps: short_bps,
            },
        ) {
            return None;
        }

        let hold_hrs = Decimal::from(CARRY_EVAL_HORIZON_HOURS);
        let short_carry_bps =
            FundingScanContext::conservative_leg_carry_bps(short_bps, short_hrs, hold_hrs);
        let long_carry_bps =
            FundingScanContext::conservative_leg_carry_bps(-long_bps, long_hrs, hold_hrs);
        let expected_carry_bps = short_carry_bps + long_carry_bps;
        let hourly_net_bps =
            (short_bps / Decimal::from(short_hrs)) - (long_bps / Decimal::from(long_hrs));
        let diff_8h_bps = hourly_net_bps * dec!(8);
        let min_diff_bps =
            (ctx.cfg.min_funding_rate_bps * CROSS_PERP_THRESHOLD_RATIO).max(dec!(3.0));
        if diff_8h_bps < min_diff_bps || expected_carry_bps <= Decimal::ZERO {
            return None;
        }

        let long_book = ctx.fresh_book(long_ex, symbol, InstrumentType::Perp)?;
        let short_book = ctx.fresh_book(short_ex, symbol, InstrumentType::Perp)?;
        let long_fx = ctx.quote_fx(long_ex, symbol, InstrumentType::Perp)?;
        let short_fx = ctx.quote_fx(short_ex, symbol, InstrumentType::Perp)?;
        let target_usd = ctx.risk_budgeted_target_notional_usd()?;
        let probe_long = long_book.vwap_buy_by_quote(target_usd / long_fx)?;
        let long_spec = ctx.spec(long_ex, symbol, InstrumentType::Perp)?;
        let short_spec = ctx.spec(short_ex, symbol, InstrumentType::Perp)?;
        let sized = compute_matched_dual_leg_sizing(
            probe_long.base_qty,
            InstrumentType::Perp,
            Decimal::ZERO,
            long_spec,
            short_spec,
        )?;
        let base_qty = sized.sell_order_qty;
        if base_qty <= Decimal::ZERO || base_qty != sized.buy_order_qty {
            return None;
        }
        let (long_buy, long_entry_impact_bps) = long_book.quote_executable_base(
            Side::Buy,
            base_qty,
            DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
        )?;
        let (short_sell, short_entry_impact_bps) = short_book.quote_executable_base(
            Side::Sell,
            base_qty,
            DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
        )?;
        let (_, long_exit_impact_bps) = long_book.quote_executable_base(
            Side::Sell,
            base_qty,
            DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
        )?;
        let (_, short_exit_impact_bps) = short_book.quote_executable_base(
            Side::Buy,
            base_qty,
            DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
        )?;
        let (q_long_limit, long_tick_drag) =
            quantize_leg_price(long_buy.worst_price, Side::Buy, false, long_spec)?;
        let (q_short_limit, short_tick_drag) =
            quantize_leg_price(short_sell.worst_price, Side::Sell, false, short_spec)?;

        let long_px_usdt = (long_buy.avg_price + long_tick_drag) * long_fx;
        let short_px_usdt =
            (short_sell.avg_price - short_tick_drag).max(Decimal::ZERO) * short_fx;
        if long_px_usdt <= Decimal::ZERO {
            return None;
        }
        let long_notional_usd = base_qty * long_px_usdt;
        let short_notional_usd = base_qty * short_px_usdt;
        if long_spec.is_some_and(|s| !s.meets_min_notional(long_notional_usd))
            || short_spec.is_some_and(|s| !s.meets_min_notional(short_notional_usd))
        {
            return None;
        }

        let entry_spread_bps = ((short_px_usdt - long_px_usdt) / long_px_usdt) * BPS_SCALE;
        let max_cross_adverse_basis_bps = ctx.cfg.max_adverse_basis_bps.min(dec!(5.0));
        if entry_spread_bps < -max_cross_adverse_basis_bps
            || entry_spread_bps.abs() > MAX_RATIONAL_FUNDING_BASIS_BPS
        {
            return None;
        }

        let fx_cushion_bps =
            if venue_settles_in_usdc(long_ex, symbol) != venue_settles_in_usdc(short_ex, symbol) {
                CROSS_STABLE_FUNDING_FX_CUSHION_BPS
            } else {
                Decimal::ZERO
            };
        let leg_taker_pair_bps = ctx
            .exchanges
            .fee_bps_for(long_ex, symbol, InstrumentType::Perp, false)
            + ctx
                .exchanges
                .fee_bps_for(short_ex, symbol, InstrumentType::Perp, false);
        let exit_spread_drag_bps = estimate_exit_half_spread_bps(&long_book, &short_book);
        let adverse_entry_basis_bps = (-entry_spread_bps).max(Decimal::ZERO);
        let tick_drag_bps = ((long_tick_drag / long_buy.avg_price) * BPS_SCALE
            + (short_tick_drag / short_sell.avg_price) * BPS_SCALE)
            .max(Decimal::ZERO);
        let cost = RoundTripCost {
            entry_vwap_impact_bps: (long_entry_impact_bps + short_entry_impact_bps).round_dp(4),
            exit_vwap_impact_bps: (long_exit_impact_bps + short_exit_impact_bps).round_dp(4),
            entry_fee_bps: leg_taker_pair_bps,
            exit_fee_bps: leg_taker_pair_bps,
            spread_crossing_bps: (exit_spread_drag_bps + adverse_entry_basis_bps).round_dp(4),
            tick_lot_drag_bps: (sized.lot_rounding_drag_bps + tick_drag_bps).round_dp(4),
            fx_cushion_bps,
            funding_or_carry_drag_bps: FundingScanContext::capital_lockup_drag_bps(
                hold_hrs,
                dec!(1.0),
            ),
            adverse_selection_bps: Decimal::ZERO,
        };
        let round_trip_friction_bps = cost.total_bps();
        let factor_score_bps = expected_carry_bps - round_trip_friction_bps;
        if !cost.passes_conservative_net_edge_gate(factor_score_bps) {
            return None;
        }

        // 严格基于双腿净资金费率差扣除全周期手续费与冲击摊销后的净年化收益率
        let net_hourly_after_fees_bps = factor_score_bps / hold_hrs;
        let net_apr_pct = (net_hourly_after_fees_bps / dec!(100)) * dec!(24) * dec!(365);
        let min_diff_apr = (ctx.cfg.min_annualized_yield_pct * CROSS_PERP_THRESHOLD_RATIO)
            .max(MIN_NET_FUNDING_APR_FLOOR_PCT);
        if net_apr_pct < min_diff_apr {
            return None;
        }

        let cycle_tag =
            if long_ex == ExchangeId::Hyperliquid || short_ex == ExchangeId::Hyperliquid {
                " [1h Hourly Carry]"
            } else {
                ""
            };
        let actual_notional = long_notional_usd.round_dp(2);
        Some(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::FundingRate,
            algorithm: AlgorithmId::CrossPerpFundingArb,
            route_key: format!(
                "cross_funding:{}:{}:{}",
                symbol,
                long_ex.as_str(),
                short_ex.as_str()
            ),
            summary: format!(
                "{} Cross-Perp Carry{}: Long {} ({:+.2}bps/{}h) / Short {} ({:+.2}bps/{}h) => Equiv +{:.2}bps/8h ({:.1}% Net APR)",
                symbol,
                cycle_tag,
                long_ex,
                long_bps,
                long_hrs,
                short_ex,
                short_bps,
                short_hrs,
                diff_8h_bps,
                net_apr_pct
            ),
            raw_spread_bps: expected_carry_bps.round_dp(2),
            estimated_cost_bps: round_trip_friction_bps.round_dp(2),
            factor_score_bps: factor_score_bps.round_dp(2),
            edge_estimate: None,
            notional_usd: actual_notional,
            annualized_yield_pct: Some(net_apr_pct.round_dp(2)),
            legs: vec![
                build_funding_leg(
                    0,
                    long_ex,
                    symbol,
                    InstrumentType::Perp,
                    Side::Buy,
                    q_long_limit,
                    base_qty,
                    false,
                ),
                build_funding_leg(
                    1,
                    short_ex,
                    symbol,
                    InstrumentType::Perp,
                    Side::Sell,
                    q_short_limit,
                    base_qty,
                    false,
                ),
            ],
            detected_at_ms: ctx.now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: ExitPlan::derive_for_opportunity(
                AlgorithmId::CrossPerpFundingArb,
                factor_score_bps,
                Some(entry_spread_bps),
                cost.explicit_fee_bps(),
            ),
            cost_breakdown: Some(cost),
            cost_estimate: None,
        })
    }

    /// 使用实例默认或覆盖配置执行单次资金费率扫描。
    pub fn evaluate(
        &self,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let fallback = SystemConfig::default().strategies.funding;
        let cfg = self.override_cfg.as_ref().unwrap_or(&fallback);
        Self::evaluate_with_config(cfg, store, exchanges, now_ms)
    }
}

/// 结合标记价-指数价实时溢价预测单腿下一结算周期每小时资金费率（bps），当溢价发生方向性倒挂（`<= -2 bps` 或 `>= +2 bps`）时提前触发失效退场（Invalidation Stop）。
fn predict_single_leg_hourly_bps(
    tick: &FundingRateTick,
    interval_hours: u32,
    is_short: bool,
) -> Decimal {
    let hrs = Decimal::from(interval_hours.max(1));
    let raw_hourly = tick.funding_rate_bps() / hrs;
    if tick.mark_price <= Decimal::ZERO || tick.index_price <= Decimal::ZERO {
        return raw_hourly;
    }
    let premium_bps = ((tick.mark_price - tick.index_price) / tick.index_price) * BPS_SCALE;
    if is_short && premium_bps <= -dec!(2.0) {
        return raw_hourly.min(premium_bps / hrs);
    }
    if !is_short && premium_bps >= dec!(2.0) {
        return raw_hourly.max(premium_bps / hrs);
    }
    raw_hourly
}

impl ArbitrageStrategy for FundingRateStrategy {
    fn kind(&self) -> StrategyKind {
        StrategyKind::FundingRate
    }

    fn evaluate_dynamic(
        &self,
        store: &MarketStore,
        sys_cfg: &SystemConfig,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cfg = self
            .override_cfg
            .as_ref()
            .unwrap_or(&sys_cfg.strategies.funding);
        Self::evaluate_filtered(
            cfg,
            &cfg.symbols,
            store,
            &sys_cfg.exchanges,
            portfolio,
            None,
            now_ms,
            None,
        )
    }
}
