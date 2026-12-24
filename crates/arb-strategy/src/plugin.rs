//! 统一 22 套算法开闭原则策略插件抽象（`StrategyPlugin` + `StrategyPluginRegistry` + `MarketSpecProvider` 全局单一事实源 SSOT）。

use std::borrow::Cow;
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use anyhow::{bail, Result};
use parking_lot::RwLock;
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde_json::Value;

pub use arb_types::{
    compute_matched_dual_leg_sizing, quantize_leg_price, quantize_leg_qty_floor,
    realign_same_symbol_dual_leg_sizing, DualLegRealignInput, MatchedDualLegSizing,
    StrategyMarketSpec, DEFAULT_FALLBACK_QTY_SCALE,
};

use crate::config::{
    DislocationStrategyConfig, FundingStrategyConfig, SpatialStrategyConfig, SystemConfig,
    TriangularCycleConfig, TriangularStrategyConfig,
};
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::quant::ranging::RangingEvalContext;
use crate::quant::strategy::QuantAlphaEngine;
use crate::strategy::dislocation::DislocationWickSniperStrategy;
use crate::strategy::funding::FundingRateStrategy;
use crate::strategy::spatial::SpatialArbitrageStrategy;
use crate::strategy::triangular::TriangularArbitrageStrategy;
use crate::types::{AlgorithmId, ArbitrageOpportunity, ExchangeId, InstrumentType};

/// 判断交易对是否为线性美元稳定币（`/USDT` 或 `/USDC`）计价。
#[inline]
pub fn is_usd_stable_symbol(symbol: &str) -> bool {
    let upper = symbol.trim();
    upper.ends_with("/USDT")
        || upper.ends_with("/USDC")
        || upper.ends_with("/usdt")
        || upper.ends_with("/usdc")
}

/// 零 I/O 交易对规格只读查询接口：编译期物理隔离网络请求，供全量策略前置核算步长与手续费损耗。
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

/// 严格校验交易对规格四要素（数量步长、价格 Tick、合约乘数与最低名义金额）均严格为正；
/// 任何一项缺失或非正时返回 `None`，由调用方执行悲观故障闭合（Fail-Closed）。
#[inline]
pub fn validate_strict_market_spec(spec: StrategyMarketSpec) -> Option<StrategyMarketSpec> {
    if spec.qty_step <= Decimal::ZERO
        || spec.price_tick <= Decimal::ZERO
        || spec.contract_multiplier <= Decimal::ZERO
        || spec.min_notional_usd <= Decimal::ZERO
    {
        return None;
    }
    Some(spec)
}

/// 策略插件单次评估只读上下文（收敛多参数入参，并支持实例级参数与单笔名义本金覆盖，优先于全局 `SystemConfig`）。
pub struct StrategyPluginEvalContext<'a> {
    pub sys_cfg: &'a SystemConfig,
    pub symbols: &'a [String],
    pub triangular_cycles: &'a [TriangularCycleConfig],
    pub store: &'a MarketStore,
    pub portfolio: Option<&'a AccountPortfolio>,
    pub quant_engine: Option<&'a QuantAlphaEngine>,
    pub spec_provider: Option<&'a dyn MarketSpecProvider>,
    pub instance_params: Option<&'a Value>,
    pub instance_order_notional_usd: Option<Decimal>,
    pub now_ms: i64,
}

impl<'a> StrategyPluginEvalContext<'a> {
    /// 从实例级 `instance_params` JSON 对象中精确解析指定键的 `Decimal` 数值（同时兼容 JSON 字符串与数值）。
    pub fn param_decimal(&self, key: &str) -> Option<Decimal> {
        let params = self.instance_params?;
        let raw = params.get(key)?;
        if let Some(s) = raw.as_str() {
            Decimal::from_str(s.trim()).ok()
        } else if let Some(i) = raw.as_i64() {
            Some(Decimal::from(i))
        } else if let Some(u) = raw.as_u64() {
            Some(Decimal::from(u))
        } else if let Some(f) = raw.as_f64() {
            if f.is_finite() {
                Decimal::from_f64(f)
            } else {
                None
            }
        } else {
            None
        }
    }

    /// 返回实例级覆盖后的目标单笔名义本金（优先 `instance_order_notional_usd`，其次 `instance_params`，最后回退 `default_usd`）。
    pub fn effective_order_notional_usd(&self, default_usd: Decimal) -> Decimal {
        self.instance_order_notional_usd
            .filter(|v| *v > Decimal::ZERO)
            .or_else(|| {
                self.param_decimal("order_notional_usd")
                    .or_else(|| self.param_decimal("target_notional_usd"))
                    .filter(|v| *v > Decimal::ZERO)
            })
            .unwrap_or(default_usd)
    }

    /// 返回实例级显式指定的单笔名义本金覆盖项（未设置时返回 `None`，供量化策略保留自适应风险预算默认逻辑）。
    pub fn explicit_order_notional_override(&self) -> Option<Decimal> {
        self.instance_order_notional_usd
            .filter(|v| *v > Decimal::ZERO)
            .or_else(|| {
                self.param_decimal("order_notional_usd")
                    .or_else(|| self.param_decimal("target_notional_usd"))
                    .filter(|v| *v > Decimal::ZERO)
            })
    }

    /// 返回实例级显式指定的最低净边际覆盖门槛（bps）。
    pub fn explicit_min_net_spread_bps(&self) -> Option<Decimal> {
        self.param_decimal("min_net_spread_bps")
    }

    /// 构建合并实例级参数覆盖后的空间套利配置（无覆盖时零拷贝借用全局 `SystemConfig`）。
    pub fn effective_spatial_config(&self) -> Cow<'_, SpatialStrategyConfig> {
        let base = &self.sys_cfg.strategies.spatial;
        let notional = self.explicit_order_notional_override();
        let min_bps = self.explicit_min_net_spread_bps();
        let slip_bps = self
            .param_decimal("slippage_buffer_bps")
            .filter(|v| *v >= Decimal::ZERO);
        if notional.is_none() && min_bps.is_none() && slip_bps.is_none() {
            return Cow::Borrowed(base);
        }
        let mut owned = base.clone();
        if let Some(n) = notional {
            owned.target_notional_usd = n;
        }
        if let Some(m) = min_bps {
            owned.min_net_spread_bps = m;
        }
        if let Some(s) = slip_bps {
            owned.slippage_buffer_bps = s;
        }
        Cow::Owned(owned)
    }

    /// 构建合并实例级参数覆盖后的资金费率套利配置（无覆盖时零拷贝借用全局 `SystemConfig`）。
    pub fn effective_funding_config(&self) -> Cow<'_, FundingStrategyConfig> {
        let base = &self.sys_cfg.strategies.funding;
        let notional = self.explicit_order_notional_override();
        let min_rate = self
            .param_decimal("min_funding_rate_bps")
            .or_else(|| self.explicit_min_net_spread_bps());
        let min_apr = self.param_decimal("min_annualized_yield_pct");
        if notional.is_none() && min_rate.is_none() && min_apr.is_none() {
            return Cow::Borrowed(base);
        }
        let mut owned = base.clone();
        if let Some(n) = notional {
            owned.target_notional_usd = n;
        }
        if let Some(r) = min_rate {
            owned.min_funding_rate_bps = r;
        }
        if let Some(apr) = min_apr {
            owned.min_annualized_yield_pct = apr;
        }
        Cow::Owned(owned)
    }

    /// 构建合并实例级参数覆盖后的三角与稳定币桥梁套利配置（无覆盖时零拷贝借用全局 `SystemConfig`）。
    pub fn effective_triangular_config(&self) -> Cow<'_, TriangularStrategyConfig> {
        let base = &self.sys_cfg.strategies.triangular;
        let notional = self.explicit_order_notional_override();
        let min_profit = self
            .param_decimal("min_net_profit_bps")
            .or_else(|| self.explicit_min_net_spread_bps());
        if notional.is_none() && min_profit.is_none() {
            return Cow::Borrowed(base);
        }
        let mut owned = base.clone();
        if let Some(n) = notional {
            owned.target_notional_usd = n;
        }
        if let Some(m) = min_profit {
            owned.min_net_profit_bps = m;
        }
        Cow::Owned(owned)
    }

    /// 构建合并实例级参数覆盖后的流动性脱钩插针狙击配置（无覆盖时零拷贝借用全局 `SystemConfig`）。
    pub fn effective_dislocation_config(&self) -> Cow<'_, DislocationStrategyConfig> {
        let base = &self.sys_cfg.strategies.dislocation;
        let notional = self.explicit_order_notional_override();
        let min_disloc = self
            .param_decimal("min_dislocation_bps")
            .or_else(|| self.explicit_min_net_spread_bps());
        let max_disloc = self
            .param_decimal("max_dislocation_bps")
            .filter(|v| *v > Decimal::ZERO);
        if notional.is_none() && min_disloc.is_none() && max_disloc.is_none() {
            return Cow::Borrowed(base);
        }
        let mut owned = base.clone();
        if let Some(n) = notional {
            owned.target_notional_usd = n;
        }
        if let Some(m) = min_disloc {
            owned.min_dislocation_bps = m;
        }
        if let Some(mx) = max_disloc {
            owned.max_dislocation_bps = mx;
        }
        Cow::Owned(owned)
    }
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

    /// 返回该算法对应的信号去重滑窗毫秒数与最小边际跳变阈值（bps，唯一事实源在 `AlgorithmId::dedup_policy`）。
    fn dedup_policy(&self) -> (i64, Decimal) {
        self.algorithm_id().dedup_policy()
    }

    /// 在给定行情、账户与交易规格上下文下评估并返回严格绑定自身 `AlgorithmId` 的候选机会列表。
    fn evaluate(&self, ctx: &StrategyPluginEvalContext<'_>) -> Vec<ArbitrageOpportunity>;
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
                    let spatial_cfg = ctx.effective_spatial_config();
                    self.spatial_detector.evaluate_algorithm_with_config_and_specs(
                        self.algo,
                        &spatial_cfg,
                        &ctx.sys_cfg.exchanges,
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
                    let funding_cfg = ctx.effective_funding_config();
                    FundingRateStrategy::evaluate_for_algorithm_with_specs(
                        self.algo,
                        &funding_cfg,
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
                let tri_cfg = ctx.effective_triangular_config();
                let fallback_cycles: Vec<&TriangularCycleConfig>;
                let cycle_refs: Vec<&TriangularCycleConfig> =
                    if !ctx.triangular_cycles.is_empty() {
                        ctx.triangular_cycles.iter().collect()
                    } else if ctx.symbols.is_empty() {
                        tri_cfg.cycles.iter().collect()
                    } else {
                        fallback_cycles = tri_cfg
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
                    &tri_cfg,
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
                    let disloc_cfg = ctx.effective_dislocation_config();
                    DislocationWickSniperStrategy::evaluate_for_symbols_with_specs(
                        &disloc_cfg,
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
            | AlgorithmId::QuantCvdAbsorptionDivergence => {
                // 量化评估必须持有实时账户投影（P0 #3）；缺失账户视图时 Fail-Closed 阻断，禁止退化为 0 库存。
                match (ctx.quant_engine, ctx.portfolio) {
                    (Some(qe), Some(portfolio)) => {
                        let quant_universe = Self::build_quant_universe(ctx, &linear_syms);
                        let ranging_ctx = RangingEvalContext {
                            store: ctx.store,
                            exchanges: &ctx.sys_cfg.exchanges,
                            portfolio,
                            spec_provider: ctx.spec_provider,
                            instance_order_notional_usd: ctx.explicit_order_notional_override(),
                            instance_min_net_spread_bps: ctx.explicit_min_net_spread_bps(),
                            now_ms: ctx.now_ms,
                        };
                        qe.evaluate_for_algorithm_in_context(
                            self.algo,
                            &quant_universe,
                            &ranging_ctx,
                        )
                    }
                    _ => Vec::new(),
                }
            }
        };

        raw.into_iter()
            .filter(|opp| opp.resolved_algorithm() == self.algo)
            .map(|mut opp| {
                opp.algorithm = self.algo;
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
    use rust_decimal_macros::dec;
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
