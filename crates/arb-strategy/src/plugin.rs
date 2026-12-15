//! 统一 22 套算法开闭原则策略插件抽象（`StrategyPlugin` + `StrategyPluginRegistry` + `MarketSpecProvider` 全局单一事实源 SSOT）。

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{bail, Result};
use parking_lot::RwLock;
use rust_decimal::{Decimal, RoundingStrategy};
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::{SystemConfig, TriangularCycleConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::quant::ranging::RangingEvalContext;
use crate::quant::strategy::QuantAlphaEngine;
use crate::strategy::dislocation::DislocationWickSniperStrategy;
use crate::strategy::funding::FundingRateStrategy;
use crate::strategy::spatial::SpatialArbitrageStrategy;
use crate::strategy::triangular::TriangularArbitrageStrategy;
use crate::types::{AlgorithmId, ArbitrageOpportunity, ExchangeId, InstrumentType, Side};

/// 默认保守基础资产数量截断小数位数（无规格目录注入时向下截断，严禁四舍五入进位导致余额不足）。
pub const DEFAULT_FALLBACK_QTY_SCALE: u32 = 8;
/// 双腿对冲允许的最大未对冲碎股占净对冲量比例上限（超出则判定订单相对步长过小，Fail-Closed 阻断）。
const MAX_UNHEDGED_DUST_RATIO: Decimal = dec!(0.02);
/// 基点换算常数 `10_000`。
const BPS_SCALE: Decimal = dec!(10000);

/// 判断交易对是否为线性美元稳定币（`/USDT` 或 `/USDC`）计价。
#[inline]
pub fn is_usd_stable_symbol(symbol: &str) -> bool {
    let upper = symbol.trim();
    upper.ends_with("/USDT")
        || upper.ends_with("/USDC")
        || upper.ends_with("/usdt")
        || upper.ends_with("/usdc")
}

/// 纯计算零 I/O 交易所现货/合约微观交易规格，用于在策略定价阶段前置扣除步长截断损耗（Rounding Drag）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyMarketSpec {
    /// 最小价格变动步长（Tick Size，原生计价货币单位）。
    pub price_tick: Decimal,
    /// 最小下单数量步长（Lot Step，合约市场以张或基础币为单位，配合 `contract_multiplier` 折算基础币步长）。
    pub qty_step: Decimal,
    /// 最小单笔下单数量（与 `qty_step` 同量纲）。
    pub min_qty: Decimal,
    /// 交易所要求的最小订单美元名义金额门槛（`MIN_NOTIONAL`）。
    pub min_notional_usd: Decimal,
    /// 单张合约对应的基础资产乘数（现货与线性基础币合约为 `1`，面值合约如 `0.01 BTC` 或 `10` 为实际 `ctVal`）。
    pub contract_multiplier: Decimal,
}

impl StrategyMarketSpec {
    /// 构造完整的零 I/O 交易所精度与名义金额规格。
    pub const fn new(
        price_tick: Decimal,
        qty_step: Decimal,
        min_qty: Decimal,
        min_notional_usd: Decimal,
        contract_multiplier: Decimal,
    ) -> Self {
        Self {
            price_tick,
            qty_step,
            min_qty,
            min_notional_usd,
            contract_multiplier,
        }
    }

    /// 计算折算为基础资产量纲的有效数量步长（`qty_step * contract_multiplier`）；非法非正规格返回 `0`。
    pub fn effective_base_step(&self) -> Decimal {
        if self.qty_step <= Decimal::ZERO || self.contract_multiplier <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        (self.qty_step * self.contract_multiplier).normalize()
    }

    /// 计算折算为基础资产量纲的最小允许下单量（`min_qty * contract_multiplier`）。
    pub fn effective_min_base_qty(&self) -> Decimal {
        if self.min_qty <= Decimal::ZERO || self.contract_multiplier <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        (self.min_qty * self.contract_multiplier).normalize()
    }

    /// 将原始基础资产数量严格向下截断至 `effective_base_step` 的整数倍；若不足 `effective_min_base_qty` 则返回 `0`。
    pub fn floor_base_qty(&self, raw_base_qty: Decimal) -> Decimal {
        if raw_base_qty <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let step = self.effective_base_step();
        if step <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let steps = (raw_base_qty / step).floor();
        let quantized = (steps * step).normalize();
        if quantized < self.effective_min_base_qty() {
            Decimal::ZERO
        } else {
            quantized
        }
    }

    /// 将原始基础资产数量向上对齐至 `effective_base_step` 的整数倍，并满足 `effective_min_base_qty`。
    pub fn ceil_base_qty(&self, raw_base_qty: Decimal) -> Decimal {
        if raw_base_qty <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let step = self.effective_base_step();
        if step <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let steps = (raw_base_qty / step).ceil();
        let quantized = (steps * step).normalize();
        quantized.max(self.effective_min_base_qty()).normalize()
    }

    /// 将价格向下截断至 `price_tick` 的整数倍（适用于被动买单限价与主动卖单可成交底价）。
    pub fn floor_price_to_tick(&self, raw_price: Decimal) -> Decimal {
        if raw_price <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        if self.price_tick <= Decimal::ZERO {
            return raw_price.normalize();
        }
        let ticks = (raw_price / self.price_tick).floor();
        (ticks * self.price_tick).normalize()
    }

    /// 将价格向上进位至 `price_tick` 的整数倍（适用于被动卖单限价与主动买单可成交顶价）。
    pub fn ceil_price_to_tick(&self, raw_price: Decimal) -> Decimal {
        if raw_price <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        if self.price_tick <= Decimal::ZERO {
            return raw_price.normalize();
        }
        let ticks = (raw_price / self.price_tick).ceil();
        (ticks * self.price_tick).normalize()
    }

    /// 按挂单角色与买卖方向对齐委托限价，并返回 `(对齐后限价, 单价步长截断损耗)`。
    pub fn quantize_order_price(
        &self,
        raw_price: Decimal,
        side: Side,
        is_passive_maker: bool,
    ) -> (Decimal, Decimal) {
        if raw_price <= Decimal::ZERO {
            return (Decimal::ZERO, Decimal::ZERO);
        }
        if self.price_tick <= Decimal::ZERO {
            return (raw_price.normalize(), Decimal::ZERO);
        }
        let quantized = match (side, is_passive_maker) {
            (Side::Buy, true) => self.floor_price_to_tick(raw_price),
            (Side::Sell, true) => self.ceil_price_to_tick(raw_price),
            (Side::Buy, false) => self.ceil_price_to_tick(raw_price),
            (Side::Sell, false) => self.floor_price_to_tick(raw_price),
        };
        let drag = match (side, is_passive_maker) {
            (Side::Buy, true) => (raw_price - quantized).max(Decimal::ZERO),
            (Side::Sell, true) => Decimal::ZERO,
            (Side::Buy, false) => (quantized - raw_price).max(Decimal::ZERO),
            (Side::Sell, false) => (raw_price - quantized).max(Decimal::ZERO),
        };
        (quantized, drag)
    }

    /// 校验指定美元名义金额是否满足交易所 `min_notional_usd` 下限。
    pub fn meets_min_notional(&self, notional_usd: Decimal) -> bool {
        notional_usd > Decimal::ZERO && notional_usd >= self.min_notional_usd
    }
}

/// 零 I/O 交易对规格只读查询接口：编译期物理隔离网络请求，供全量 18 套策略前置核算步长与手续费损耗。
pub trait MarketSpecProvider: Send + Sync {
    /// 查询指定 `(exchange, symbol, instrument)` 的微观交易规格；未知时返回 `None`。
    fn market_spec(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<StrategyMarketSpec>;
}

impl MarketSpecProvider for HashMap<(ExchangeId, String, InstrumentType), StrategyMarketSpec> {
    fn market_spec(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<StrategyMarketSpec> {
        self.get(&(exchange, symbol.to_string(), instrument)).copied()
    }
}

/// 双腿（现货-现货 / 现货-永续 / 永续-永续）步长对齐与现货买单基础币手续费配平结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MatchedDualLegSizing {
    /// 买入腿（多头腿）实际委托基础资产数量（现货买入时已前置包含基础币手续费毛量）。
    pub buy_order_qty: Decimal,
    /// 卖出/做空对冲腿实际委托基础资产数量（严格 `<=` 买腿扣费后实收净基础币量，确保 `0` 裸空头残差）。
    pub sell_order_qty: Decimal,
    /// 买腿扣费后超出卖腿的未对冲微碎股损耗折算基点（Rounding Drag bps，前置从净边际中扣除）。
    pub lot_rounding_drag_bps: Decimal,
}

/// 将任意基础资产数量在有规格时按 `effective_base_step` 向下取整，无规格时向零截断保留精确小数位（绝不向上四舍五入）。
pub fn quantize_leg_qty_floor(
    raw_qty: Decimal,
    spec: Option<StrategyMarketSpec>,
) -> Decimal {
    if raw_qty <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    match spec {
        Some(s) => s.floor_base_qty(raw_qty),
        None => raw_qty
            .round_dp_with_strategy(DEFAULT_FALLBACK_QTY_SCALE, RoundingStrategy::ToZero)
            .normalize(),
    }
}

/// 对齐委托限价并返回 `(对齐后限价, 价格步长损耗单价)`；无规格时保留完整 `Decimal` 精度（彻底根除 `.round_dp(6)` 截断失真）。
pub fn quantize_leg_price(
    raw_price: Decimal,
    side: Side,
    is_passive_maker: bool,
    spec: Option<StrategyMarketSpec>,
) -> Option<(Decimal, Decimal)> {
    if raw_price <= Decimal::ZERO {
        return None;
    }
    match spec {
        Some(s) => {
            let (px, drag) = s.quantize_order_price(raw_price, side, is_passive_maker);
            (px > Decimal::ZERO).then_some((px, drag))
        }
        None => Some((raw_price.normalize(), Decimal::ZERO)),
    }
}

/// 前置核算双腿套利的数量步长对齐与现货买入基础币扣费（`fee_in_base_qty`）：
/// - 当买腿为 `InstrumentType::Spot` 时，买单实收基础币为 `buy_qty * (1 - buy_fee_rate)`；
/// - 卖/空对冲腿 `sell_order_qty` 严格向下对齐至卖腿步长且满足 `sell_order_qty <= net_received_base`（保证 `0` 裸空头残差）；
/// - 同时将买腿回调收敛至覆盖 `sell_order_qty / (1 - buy_fee_rate)` 的最小买腿步长倍数，并将任何未对冲微碎股全额计为 `lot_rounding_drag_bps`。
pub fn compute_matched_dual_leg_sizing(
    max_raw_buy_qty: Decimal,
    buy_inst: InstrumentType,
    buy_fee_rate: Decimal,
    buy_spec: Option<StrategyMarketSpec>,
    sell_spec: Option<StrategyMarketSpec>,
) -> Option<MatchedDualLegSizing> {
    if max_raw_buy_qty <= Decimal::ZERO || buy_fee_rate < Decimal::ZERO || buy_fee_rate >= dec!(0.5)
    {
        return None;
    }
    let initial_buy_qty = quantize_leg_qty_floor(max_raw_buy_qty, buy_spec);
    if initial_buy_qty <= Decimal::ZERO {
        return None;
    }
    let fee_keep = if buy_inst == InstrumentType::Spot {
        Decimal::ONE - buy_fee_rate
    } else {
        Decimal::ONE
    };
    let max_net_base = initial_buy_qty * fee_keep;
    let sell_qty = quantize_leg_qty_floor(max_net_base, sell_spec);
    if sell_qty <= Decimal::ZERO {
        return None;
    }

    let req_gross_buy = (sell_qty / fee_keep).normalize();
    let tight_buy_qty = match buy_spec {
        Some(bs) => {
            let ceiled = bs.ceil_base_qty(req_gross_buy);
            if ceiled <= Decimal::ZERO || ceiled > initial_buy_qty {
                initial_buy_qty
            } else {
                ceiled
            }
        }
        None => {
            let scale_step = Decimal::new(1, DEFAULT_FALLBACK_QTY_SCALE);
            let steps = (req_gross_buy / scale_step).ceil();
            let ceiled = (steps * scale_step).normalize();
            if ceiled > initial_buy_qty {
                initial_buy_qty
            } else {
                ceiled
            }
        }
    };

    let actual_net_base = tight_buy_qty * fee_keep;
    if actual_net_base < sell_qty {
        return None;
    }
    let unhedged_dust = (actual_net_base - sell_qty).max(Decimal::ZERO);
    if unhedged_dust > sell_qty * MAX_UNHEDGED_DUST_RATIO {
        return None;
    }
    let lot_rounding_drag_bps = if actual_net_base > Decimal::ZERO {
        (unhedged_dust / actual_net_base) * BPS_SCALE
    } else {
        Decimal::ZERO
    };

    Some(MatchedDualLegSizing {
        buy_order_qty: tight_buy_qty,
        sell_order_qty: sell_qty,
        lot_rounding_drag_bps,
    })
}

/// 策略插件单次评估只读上下文（收敛多参数入参，避免超过 5 个位置参数）。
pub struct StrategyPluginEvalContext<'a> {
    pub sys_cfg: &'a SystemConfig,
    pub symbols: &'a [String],
    pub triangular_cycles: &'a [TriangularCycleConfig],
    pub store: &'a MarketStore,
    pub portfolio: Option<&'a AccountPortfolio>,
    pub quant_engine: Option<&'a QuantAlphaEngine>,
    pub spec_provider: Option<&'a dyn MarketSpecProvider>,
    pub now_ms: i64,
}

/// 统一策略插件标准特征：新增第 19 套算法仅需实现该 Trait 并注册至 `StrategyPluginRegistry`。
pub trait StrategyPlugin: Send + Sync {
    /// 返回插件唯一强类型算法枚举标识。
    fn algorithm_id(&self) -> AlgorithmId;

    /// 返回人类可读策略名称。
    fn display_name(&self) -> &'static str;

    /// 校验控制面下发的策略参数 JSON 合法性（如最小净边际、最大名义本金等边界）。
    fn validate_params(&self, params: &Value) -> Result<()> {
        if !params.is_null() && !params.is_object() {
            bail!(
                "strategy '{}' params must be a JSON object or null",
                self.algorithm_id().archetype_key()
            );
        }
        if let Some(min_bps) = params.get("min_net_spread_bps").and_then(Value::as_f64) {
            if !min_bps.is_finite() || min_bps < -50.0 || min_bps > 5_000.0 {
                bail!("min_net_spread_bps out of rational bounds [-50, 5000]");
            }
        }
        Ok(())
    }

    /// 返回该算法对应的信号去重滑窗毫秒数与最小边际跳变阈值（bps）。
    fn dedup_policy(&self) -> (i64, Decimal) {
        dedup_policy_for_algorithm(self.algorithm_id())
    }

    /// 在给定行情、账户与交易规格上下文下评估并返回严格绑定自身 `AlgorithmId` 的候选机会列表。
    fn evaluate(&self, ctx: &StrategyPluginEvalContext<'_>) -> Vec<ArbitrageOpportunity>;
}

/// 按强类型 `AlgorithmId` 返回信号去重时间窗（ms）与最小边际跳变（bps）。
pub fn dedup_policy_for_algorithm(algo: AlgorithmId) -> (i64, Decimal) {
    match algo {
        AlgorithmId::QuantXsMomentum | AlgorithmId::QuantPairMeanReversion => (25_000, dec!(3.5)),
        AlgorithmId::QuantVolBreakout | AlgorithmId::QuantMlGbdt => (20_000, dec!(3.5)),
        AlgorithmId::QuantHlCascade
        | AlgorithmId::QuantFundingSnapback
        | AlgorithmId::QuantBollingerLimitFade => (15_000, dec!(3.0)),
        AlgorithmId::QuantObiReversal
        | AlgorithmId::QuantOfiLeadLag
        | AlgorithmId::QuantAdaptiveGrid => (10_000, dec!(2.5)),
        AlgorithmId::QuantAsMarketMaker => (6_000, dec!(2.0)),
        AlgorithmId::QuantMtfTrendTrailing
        | AlgorithmId::QuantOiFundingSqueeze
        | AlgorithmId::QuantCvdAbsorptionDivergence => (60_000, dec!(5.0)),
        AlgorithmId::DerivativesFundingLifecycle | AlgorithmId::CrossPerpFundingArb => {
            (12_000, dec!(3.0))
        }
        AlgorithmId::SpatialTakerTaker
        | AlgorithmId::SpatialMakerTaker
        | AlgorithmId::PerpSpatialTaker
        | AlgorithmId::PerpBasisMeanReversion
        | AlgorithmId::LeadLagMakerBasisMr
        | AlgorithmId::VipVolumeRebalanceAssist
        | AlgorithmId::AutoGraphTriangular
        | AlgorithmId::StablecoinBridgeFx
        | AlgorithmId::DislocationWickSniper => (1_500, dec!(0.5)),
    }
}

struct BuiltinAlgorithmPlugin {
    algo: AlgorithmId,
    name: &'static str,
    spatial_detector: Arc<SpatialArbitrageStrategy>,
}

impl BuiltinAlgorithmPlugin {
    fn build_quant_universe(ctx: &StrategyPluginEvalContext<'_>, linear_syms: &[String]) -> Vec<String> {
        let mut universe: Vec<String> = Vec::with_capacity(linear_syms.len() + ctx.sys_cfg.symbols.len());
        for s in linear_syms {
            universe.push(s.clone());
        }
        for s in &ctx.sys_cfg.symbols {
            if is_usd_stable_symbol(s) && !universe.contains(s) {
                universe.push(s.clone());
            }
        }
        universe
    }
}

impl StrategyPlugin for BuiltinAlgorithmPlugin {
    fn algorithm_id(&self) -> AlgorithmId {
        self.algo
    }

    fn display_name(&self) -> &'static str {
        self.name
    }

    fn evaluate(&self, ctx: &StrategyPluginEvalContext<'_>) -> Vec<ArbitrageOpportunity> {
        let linear_syms: Vec<String> = ctx
            .symbols
            .iter()
            .filter(|s| is_usd_stable_symbol(s))
            .cloned()
            .collect();

        let raw: Vec<ArbitrageOpportunity> = match self.algo {
            AlgorithmId::SpatialTakerTaker
            | AlgorithmId::SpatialMakerTaker
            | AlgorithmId::PerpSpatialTaker
            | AlgorithmId::PerpBasisMeanReversion
            | AlgorithmId::LeadLagMakerBasisMr
            | AlgorithmId::VipVolumeRebalanceAssist => {
                if linear_syms.is_empty() {
                    Vec::new()
                } else {
                    self.spatial_detector.evaluate_algorithm_with_specs(
                        self.algo,
                        ctx.sys_cfg,
                        &linear_syms,
                        ctx.store,
                        ctx.portfolio,
                        ctx.spec_provider,
                        ctx.now_ms,
                    )
                }
            }
            AlgorithmId::DerivativesFundingLifecycle | AlgorithmId::CrossPerpFundingArb => {
                if linear_syms.is_empty() {
                    Vec::new()
                } else {
                    FundingRateStrategy::evaluate_for_algorithm_with_specs(
                        self.algo,
                        &ctx.sys_cfg.strategies.funding,
                        &linear_syms,
                        ctx.store,
                        &ctx.sys_cfg.exchanges,
                        ctx.portfolio,
                        ctx.spec_provider,
                        ctx.now_ms,
                    )
                }
            }
            AlgorithmId::AutoGraphTriangular | AlgorithmId::StablecoinBridgeFx => {
                let fallback_cycles: Vec<&TriangularCycleConfig>;
                let cycle_refs: Vec<&TriangularCycleConfig> =
                    if !ctx.triangular_cycles.is_empty() {
                        ctx.triangular_cycles.iter().collect()
                    } else if ctx.symbols.is_empty() {
                        ctx.sys_cfg.strategies.triangular.cycles.iter().collect()
                    } else {
                        fallback_cycles = ctx
                            .sys_cfg
                            .strategies
                            .triangular
                            .cycles
                            .iter()
                            .filter(|c| {
                                ctx.symbols.iter().any(|s| {
                                    s == &c.leg1_symbol
                                        || s == &c.leg2_symbol
                                        || s == &c.leg3_symbol
                                })
                            })
                            .collect();
                        fallback_cycles
                    };
                TriangularArbitrageStrategy::evaluate_for_algorithm_with_specs(
                    self.algo,
                    &ctx.sys_cfg.strategies.triangular,
                    &cycle_refs,
                    ctx.symbols,
                    ctx.store,
                    &ctx.sys_cfg.exchanges,
                    ctx.spec_provider,
                    ctx.now_ms,
                )
            }
            AlgorithmId::DislocationWickSniper => {
                if linear_syms.is_empty() {
                    Vec::new()
                } else {
                    DislocationWickSniperStrategy::evaluate_for_symbols_with_specs(
                        &ctx.sys_cfg.strategies.dislocation,
                        &linear_syms,
                        ctx.store,
                        &ctx.sys_cfg.exchanges,
                        ctx.portfolio,
                        ctx.spec_provider,
                        ctx.now_ms,
                    )
                }
            }
            AlgorithmId::QuantXsMomentum
            | AlgorithmId::QuantObiReversal
            | AlgorithmId::QuantVolBreakout
            | AlgorithmId::QuantMlGbdt
            | AlgorithmId::QuantHlCascade
            | AlgorithmId::QuantFundingSnapback
            | AlgorithmId::QuantOfiLeadLag
            | AlgorithmId::QuantAdaptiveGrid
            | AlgorithmId::QuantPairMeanReversion
            | AlgorithmId::QuantBollingerLimitFade
            | AlgorithmId::QuantAsMarketMaker
            | AlgorithmId::QuantMtfTrendTrailing
            | AlgorithmId::QuantOiFundingSqueeze
            | AlgorithmId::QuantCvdAbsorptionDivergence => ctx
                .quant_engine
                .map(|qe| {
                    let quant_universe = Self::build_quant_universe(ctx, &linear_syms);
                    let ranging_ctx = RangingEvalContext {
                        store: ctx.store,
                        exchanges: &ctx.sys_cfg.exchanges,
                        portfolio: ctx.portfolio,
                        spec_provider: ctx.spec_provider,
                        now_ms: ctx.now_ms,
                    };
                    qe.evaluate_for_algorithm_in_context(self.algo, &quant_universe, &ranging_ctx)
                })
                .unwrap_or_default(),
        };

        raw.into_iter()
            .filter(|opp| opp.resolved_algorithm() == self.algo)
            .map(|mut opp| {
                opp.algorithm = Some(self.algo);
                opp
            })
            .collect()
    }
}

/// 线程安全策略插件注册中心：默认预装全量 25 套标准算法，并持有实例隔离的空间基差 Z-Score 统计状态（彻底消除全局静态变量跨回测污染）。
#[derive(Clone)]
pub struct StrategyPluginRegistry {
    plugins: Arc<RwLock<HashMap<AlgorithmId, Arc<dyn StrategyPlugin>>>>,
    spatial_detector: Arc<SpatialArbitrageStrategy>,
}

impl Default for StrategyPluginRegistry {
    fn default() -> Self {
        Self::with_builtin_25()
    }
}

impl StrategyPluginRegistry {
    /// 构造预注册全量 25 种套利、被动做市、中周期波段与量化策略插件的标准注册中心（每个注册中心拥有物理隔离的空间基差历史窗口）。
    pub fn with_builtin_25() -> Self {
        let spatial_detector = Arc::new(SpatialArbitrageStrategy::dynamic());
        let builtins: [(AlgorithmId, &'static str); 25] = [
            (
                AlgorithmId::SpatialTakerTaker,
                "Cross-CEX Spot Spatial Taker-Taker",
            ),
            (
                AlgorithmId::SpatialMakerTaker,
                "Lead-Lag Follower Maker -> Anchor Taker",
            ),
            (AlgorithmId::PerpSpatialTaker, "Cross-CEX Perp Spatial Taker"),
            (
                AlgorithmId::PerpBasisMeanReversion,
                "Cross-Perp Z-Score Basis Mean Reversion",
            ),
            (
                AlgorithmId::LeadLagMakerBasisMr,
                "Lead-Lag Maker Perp Basis Reversion",
            ),
            (
                AlgorithmId::VipVolumeRebalanceAssist,
                "VIP Inventory Skew Rebalance Assist",
            ),
            (
                AlgorithmId::DerivativesFundingLifecycle,
                "Spot-Perp Positive Funding Lifecycle",
            ),
            (
                AlgorithmId::CrossPerpFundingArb,
                "Cross-Perp Differential Funding Arbitrage",
            ),
            (
                AlgorithmId::AutoGraphTriangular,
                "Auto-Graph 3-Leg Triangular FX Cycle",
            ),
            (
                AlgorithmId::StablecoinBridgeFx,
                "USDT/USDC/FDUSD Stablecoin Peg Bridge FX",
            ),
            (
                AlgorithmId::DislocationWickSniper,
                "Liquidity Dislocation & Flash-Wick Sniper",
            ),
            (
                AlgorithmId::QuantXsMomentum,
                "Cross-Sectional Relative Momentum Alpha",
            ),
            (
                AlgorithmId::QuantObiReversal,
                "Microstructure L2 OBI Z-Score Reversal",
            ),
            (
                AlgorithmId::QuantVolBreakout,
                "15m Volatility Channel Breakout CTA",
            ),
            (
                AlgorithmId::QuantMlGbdt,
                "Self-Evolving Purged-OOS Histogram GBDT",
            ),
            (
                AlgorithmId::QuantHlCascade,
                "On-Chain OI Liquidation Cascade Absorption",
            ),
            (
                AlgorithmId::QuantFundingSnapback,
                "Post-Settlement Funding Snapback Alpha",
            ),
            (
                AlgorithmId::QuantOfiLeadLag,
                "Order-Flow Imbalance Lead-Lag Alpha",
            ),
            (
                AlgorithmId::QuantAdaptiveGrid,
                "Adaptive ATR Maker Grid with Trend Circuit-Breaker",
            ),
            (
                AlgorithmId::QuantPairMeanReversion,
                "Cointegrated Sector Pair Mean-Reversion Stat-Arb",
            ),
            (
                AlgorithmId::QuantBollingerLimitFade,
                "Bollinger & L2 Wall Absorption Passive Limit Fade",
            ),
            (
                AlgorithmId::QuantAsMarketMaker,
                "Avellaneda-Stoikov Inventory-Skewed Passive MM",
            ),
            (
                AlgorithmId::QuantMtfTrendTrailing,
                "Multi-Timeframe Trend & Chandelier Trailing CTA",
            ),
            (
                AlgorithmId::QuantOiFundingSqueeze,
                "Medium-Horizon OI & Funding Squeeze Swing",
            ),
            (
                AlgorithmId::QuantCvdAbsorptionDivergence,
                "CVD Absorption Divergence Passive Maker Swing",
            ),
        ];
        let mut map: HashMap<AlgorithmId, Arc<dyn StrategyPlugin>> =
            HashMap::with_capacity(builtins.len());
        for (algo, name) in builtins {
            map.insert(
                algo,
                Arc::new(BuiltinAlgorithmPlugin {
                    algo,
                    name,
                    spatial_detector: Arc::clone(&spatial_detector),
                }),
            );
        }
        Self {
            plugins: Arc::new(RwLock::new(map)),
            spatial_detector,
        }
    }

    /// 返回当前注册中心绑定的实例级空间与基差策略检测器（拥有独立的滚动 Z-Score 基差历史窗口）。
    pub fn spatial_detector(&self) -> &Arc<SpatialArbitrageStrategy> {
        &self.spatial_detector
    }

    /// 动态注册或热替换指定 `AlgorithmId` 的策略插件实现。
    pub fn register(&self, plugin: Arc<dyn StrategyPlugin>) {
        self.plugins.write().insert(plugin.algorithm_id(), plugin);
    }

    /// 按强类型 `AlgorithmId` 获取插件句柄。
    pub fn get(&self, algo: AlgorithmId) -> Option<Arc<dyn StrategyPlugin>> {
        self.plugins.read().get(&algo).cloned()
    }

    /// 返回当前已注册的插件总数。
    pub fn len(&self) -> usize {
        self.plugins.read().len()
    }

    /// 判断注册表是否为空。
    pub fn is_empty(&self) -> bool {
        self.plugins.read().is_empty()
    }

    /// 校验指定 `archetype_key` 的配置参数 JSON。
    pub fn validate_archetype_params(&self, archetype_key: &str, params: &Value) -> Result<()> {
        let Some(algo) = AlgorithmId::from_archetype_key(archetype_key) else {
            bail!("unknown strategy archetype_key '{}'", archetype_key);
        };
        let Some(plugin) = self.get(algo) else {
            bail!("strategy plugin '{}' is not registered", archetype_key);
        };
        plugin.validate_params(params)
    }

    /// 按指定算法插件执行一次隔离评估。
    pub fn evaluate_algorithm(
        &self,
        algo: AlgorithmId,
        ctx: &StrategyPluginEvalContext<'_>,
    ) -> Vec<ArbitrageOpportunity> {
        self.get(algo)
            .map(|p| p.evaluate(ctx))
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn all_25_algorithms_are_registered_and_validate_params() {
        let registry = StrategyPluginRegistry::with_builtin_25();
        assert_eq!(registry.len(), 25);
        for algo in AlgorithmId::ALL {
            let plugin = registry
                .get(algo)
                .expect("every AlgorithmId must have a plugin");
            assert_eq!(plugin.algorithm_id(), algo);
            assert!(!plugin.display_name().is_empty());
            assert!(plugin
                .validate_params(&json!({ "min_net_spread_bps": 6.5 }))
                .is_ok());
            assert!(plugin
                .validate_params(&json!({ "min_net_spread_bps": 99999.0 }))
                .is_err());
        }
    }

    #[test]
    fn matched_dual_leg_sizing_eliminates_spot_buy_naked_short_residual() {
        let spot_spec = StrategyMarketSpec {
            price_tick: dec!(0.01),
            qty_step: dec!(0.001),
            min_qty: dec!(0.001),
            min_notional_usd: dec!(5),
            contract_multiplier: dec!(1),
        };
        let perp_spec = StrategyMarketSpec {
            price_tick: dec!(0.01),
            qty_step: dec!(1),
            min_qty: dec!(1),
            min_notional_usd: dec!(5),
            contract_multiplier: dec!(0.1),
        };
        let sized = compute_matched_dual_leg_sizing(
            dec!(1.05),
            InstrumentType::Spot,
            dec!(0.001),
            Some(spot_spec),
            Some(perp_spec),
        )
        .expect("must find matched sizing");
        assert_eq!(sized.sell_order_qty, dec!(1));
        assert_eq!(sized.buy_order_qty, dec!(1.002));
        let net_spot_acquired = sized.buy_order_qty * dec!(0.999);
        assert!(
            net_spot_acquired >= sized.sell_order_qty,
            "net post-fee spot base {} must fully cover short hedge {}",
            net_spot_acquired,
            sized.sell_order_qty
        );
    }
}
