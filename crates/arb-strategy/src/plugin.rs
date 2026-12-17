//! 统一 22 套算法开闭原则策略插件抽象（`StrategyPlugin` + `StrategyPluginRegistry` + `MarketSpecProvider` 全局单一事实源 SSOT）。

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{bail, Result};
use parking_lot::RwLock;
use rust_decimal::Decimal;
use serde_json::Value;

pub use arb_types::{
    compute_matched_dual_leg_sizing, quantize_leg_price, quantize_leg_qty_floor,
    realign_same_symbol_dual_leg_sizing, DualLegRealignInput, MatchedDualLegSizing,
    StrategyMarketSpec, DEFAULT_FALLBACK_QTY_SCALE,
};

use crate::config::{SystemConfig, TriangularCycleConfig};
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
