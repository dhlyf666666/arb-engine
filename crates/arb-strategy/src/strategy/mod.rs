//! 顶层策略引擎调度器：统一委托 `StrategyPluginRegistry` 作为全量 22 套算法的唯一执行事实源（SSOT）。

pub mod dislocation;
pub mod funding;
pub mod spatial;
pub mod triangular;

use std::collections::HashSet;
use std::sync::Arc;

use rust_decimal::Decimal;

use crate::config::{SystemConfig, TriangularCycleConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::plugin::{
    is_usd_stable_symbol, MarketSpecProvider, StrategyPluginEvalContext, StrategyPluginRegistry,
};
use crate::quant::strategy::QuantAlphaEngine;
use crate::strategy::spatial::SpatialArbitrageStrategy;
use crate::types::{AlgorithmId, ArbitrageOpportunity, ExchangeId, StrategyKind};

/// 单策略大类统一动态评估抽象接口。
pub trait ArbitrageStrategy: Send + Sync {
    /// 返回策略所属顶层大类。
    fn kind(&self) -> StrategyKind;
    /// 基于当前配置、盘口与账户组合执行一次无副作用评估。
    fn evaluate_dynamic(
        &self,
        store: &MarketStore,
        sys_cfg: &SystemConfig,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity>;
}

/// 统一套利与量化策略调度引擎（底层全量委托 `StrategyPluginRegistry` 执行隔离评估，并持有实例隔离的滚动基差状态）。
#[derive(Clone)]
pub struct StrategyEngine {
    registry: StrategyPluginRegistry,
    config_mgr: ConfigManager,
}

impl StrategyEngine {
    /// 使用默认预装 25 套算法的 `StrategyPluginRegistry` 初始化策略引擎（实例级隔离 Z-Score 历史）。
    pub fn new(config_mgr: ConfigManager) -> Self {
        Self::with_registry(config_mgr, StrategyPluginRegistry::with_builtin_25())
    }

    /// 使用指定插件注册中心初始化策略引擎（支持注入自定义扩展策略插件）。
    pub fn with_registry(config_mgr: ConfigManager, registry: StrategyPluginRegistry) -> Self {
        Self {
            registry,
            config_mgr,
        }
    }

    /// 返回底层 18 套算法统一插件注册中心句柄。
    pub fn plugin_registry(&self) -> &StrategyPluginRegistry {
        &self.registry
    }

    /// 返回当前引擎实例绑定的空间与基差检测器（与回测实验室物理隔离，避免回测清空实盘 Z-Score 历史）。
    pub fn spatial_detector(&self) -> &Arc<SpatialArbitrageStrategy> {
        self.registry.spatial_detector()
    }

    /// 向当前策略引擎实例注入指定交易所对的永续历史中间价基差样本。
    pub fn seed_perp_spread_history(
        &self,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
        symbol: &str,
        historical_spreads_bps: &[Decimal],
        base_ts_ms: i64,
    ) {
        self.registry.spatial_detector().seed_spread_history(
            buy_ex,
            sell_ex,
            symbol,
            historical_spreads_bps,
            base_ts_ms,
        );
    }

    /// 清空当前策略引擎实例的跨所永续基差滚动统计窗口。
    pub fn clear_perp_spread_history(&self) {
        self.registry.spatial_detector().clear_spread_history();
    }

    /// 查询指定顶层策略大类是否已在系统配置中启用。
    pub fn is_enabled(&self, kind: StrategyKind) -> bool {
        Self::is_kind_enabled_in_cfg(&self.config_mgr.get(), kind)
    }

    fn is_kind_enabled_in_cfg(cfg: &SystemConfig, kind: StrategyKind) -> bool {
        match kind {
            StrategyKind::Spatial => cfg.strategies.spatial.enabled,
            StrategyKind::FundingRate => cfg.strategies.funding.enabled,
            StrategyKind::Triangular => cfg.strategies.triangular.enabled,
            StrategyKind::Dislocation => cfg.strategies.dislocation.enabled,
        }
    }

    /// 动态切换指定顶层策略大类的启用开关。
    pub fn set_enabled(&self, kind: StrategyKind, enabled: bool) {
        let _ = self.config_mgr.update_with(true, |cfg| {
            match kind {
                StrategyKind::Spatial => cfg.strategies.spatial.enabled = enabled,
                StrategyKind::FundingRate => cfg.strategies.funding.enabled = enabled,
                StrategyKind::Triangular => cfg.strategies.triangular.enabled = enabled,
                StrategyKind::Dislocation => cfg.strategies.dislocation.enabled = enabled,
            }
            Ok(())
        });
    }

    /// 返回当前已启用的全部顶层策略大类列表。
    pub fn enabled_strategies(&self) -> Vec<StrategyKind> {
        let cfg = self.config_mgr.get();
        let mut out = Vec::with_capacity(4);
        for kind in [
            StrategyKind::Spatial,
            StrategyKind::FundingRate,
            StrategyKind::Triangular,
            StrategyKind::Dislocation,
        ] {
            if Self::is_kind_enabled_in_cfg(&cfg, kind) {
                out.push(kind);
            }
        }
        out
    }

    /// 扫描全部启用算法插件（无账户组合视图与规格目录）。
    pub fn scan_all(&self, store: &MarketStore, now_ms: i64) -> Vec<ArbitrageOpportunity> {
        self.scan_all_with_portfolio(store, None, now_ms)
    }

    /// 通过 `StrategyPluginRegistry` 扫描全量已启用算法插件并返回按净边际降序排列的候选机会。
    pub fn scan_all_with_portfolio(
        &self,
        store: &MarketStore,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        self.scan_all_with_specs(store, portfolio, None, None, now_ms)
    }

    /// 支持注入 `QuantAlphaEngine` 与 `MarketSpecProvider` 的全量算法扫描入口。
    pub fn scan_all_with_specs(
        &self,
        store: &MarketStore,
        portfolio: Option<&AccountPortfolio>,
        quant_engine: Option<&QuantAlphaEngine>,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let sys_cfg = self.config_mgr.get_arc();
        let mut union_syms: Vec<String> = sys_cfg.symbols.clone();
        for s in sys_cfg
            .strategies
            .spatial
            .symbols
            .iter()
            .chain(sys_cfg.strategies.funding.symbols.iter())
            .chain(sys_cfg.strategies.dislocation.symbols.iter())
        {
            if !union_syms.contains(s) {
                union_syms.push(s.clone());
            }
        }
        let ctx = StrategyPluginEvalContext {
            sys_cfg: &sys_cfg,
            symbols: &union_syms,
            triangular_cycles: &sys_cfg.strategies.triangular.cycles,
            store,
            portfolio,
            quant_engine,
            spec_provider,
            instance_params: None,
            instance_order_notional_usd: None,
            now_ms,
        };

        let mut all = Vec::new();
        for algo in AlgorithmId::ALL {
            if !Self::is_kind_enabled_in_cfg(&sys_cfg, algo.strategy_kind()) {
                continue;
            }
            all.extend(self.registry.evaluate_algorithm(algo, &ctx));
        }
        all.sort_by_key(|a| std::cmp::Reverse(a.effective_ranking_bps()));
        all
    }

    /// 分片脏币对增量扫描器：统一经由 `StrategyPluginRegistry` 并在 `StrategySandboxSupervisor` 故障舱壁与延迟 SLA 沙箱内隔离执行每套算法。
    pub fn scan_dirty_batch_sandboxed(
        &self,
        dirty_symbols: &[String],
        cluster: &crate::runtime::ClusterRuntime,
        discovered_cycles: &[TriangularCycleConfig],
        store: &MarketStore,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> (Vec<ArbitrageOpportunity>, Vec<(String, String)>) {
        self.scan_dirty_batch_with_specs_sandboxed(
            dirty_symbols,
            cluster,
            discovered_cycles,
            store,
            portfolio,
            None,
            None,
            now_ms,
        )
    }

    /// 支持同时注入 `QuantAlphaEngine` 的全量 18 算法插件分片沙箱隔离扫描器。
    #[allow(clippy::too_many_arguments)]
    pub fn scan_dirty_batch_with_quant_sandboxed(
        &self,
        dirty_symbols: &[String],
        cluster: &crate::runtime::ClusterRuntime,
        discovered_cycles: &[TriangularCycleConfig],
        store: &MarketStore,
        portfolio: Option<&AccountPortfolio>,
        quant_engine: Option<&QuantAlphaEngine>,
        now_ms: i64,
    ) -> (Vec<ArbitrageOpportunity>, Vec<(String, String)>) {
        self.scan_dirty_batch_with_specs_sandboxed(
            dirty_symbols,
            cluster,
            discovered_cycles,
            store,
            portfolio,
            quant_engine,
            None,
            now_ms,
        )
    }

    /// 支持同时注入 `QuantAlphaEngine` 与 `MarketSpecProvider` 的全量 18 算法插件分片沙箱隔离扫描器。
    #[allow(clippy::too_many_arguments)]
    pub fn scan_dirty_batch_with_specs_sandboxed(
        &self,
        dirty_symbols: &[String],
        cluster: &crate::runtime::ClusterRuntime,
        discovered_cycles: &[TriangularCycleConfig],
        store: &MarketStore,
        portfolio: Option<&AccountPortfolio>,
        quant_engine: Option<&QuantAlphaEngine>,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> (Vec<ArbitrageOpportunity>, Vec<(String, String)>) {
        let index = &cluster.symbol_index;
        let sandbox = &cluster.sandbox;
        let sys_cfg = self.config_mgr.get_arc();
        let mut all_opps = Vec::new();
        let mut caught_panics: Vec<(String, String)> = Vec::new();
        let mut touched_triangle_indices: HashSet<usize> = HashSet::new();

        for sym in dirty_symbols {
            if let Some(route) = index.lookup(sym) {
                for &t_idx in route.triangle_indices.iter() {
                    touched_triangle_indices.insert(t_idx);
                }
            }
        }
        let active_cycles: Vec<TriangularCycleConfig> = touched_triangle_indices
            .into_iter()
            .filter_map(|idx| discovered_cycles.get(idx).cloned())
            .collect();

        let has_linear_dirty = dirty_symbols.iter().any(|s| is_usd_stable_symbol(s));
        let ctx = StrategyPluginEvalContext {
            sys_cfg: &sys_cfg,
            symbols: dirty_symbols,
            triangular_cycles: &active_cycles,
            store,
            portfolio,
            quant_engine,
            spec_provider,
            instance_params: None,
            instance_order_notional_usd: None,
            now_ms,
        };

        for kind in [
            StrategyKind::Spatial,
            StrategyKind::FundingRate,
            StrategyKind::Triangular,
            StrategyKind::Dislocation,
        ] {
            if !Self::is_kind_enabled_in_cfg(&sys_cfg, kind) {
                continue;
            }
            let (family_id, family_label) = Self::core_sandbox_identity(kind);
            let matching_algos: Vec<AlgorithmId> = AlgorithmId::ALL
                .into_iter()
                .filter(|&algo| {
                    algo.strategy_kind() == kind
                        && Self::should_eval_algo_on_batch(
                            algo,
                            has_linear_dirty,
                            !active_cycles.is_empty(),
                            quant_engine.is_some(),
                        )
                })
                .collect();
            if matching_algos.is_empty() {
                continue;
            }
            match sandbox.execute_isolated(family_id, family_label, || {
                let mut family_opps = Vec::new();
                for algo in matching_algos {
                    if let Some(plugin) = self.registry.get(algo) {
                        family_opps.extend(plugin.evaluate(&ctx));
                    }
                }
                family_opps
            }) {
                Ok(Some(v)) => all_opps.extend(v),
                Ok(None) => {}
                Err(e) => caught_panics.push((family_id.to_string(), e)),
            }
        }

        all_opps.sort_by_key(|a| std::cmp::Reverse(a.effective_ranking_bps()));
        (all_opps, caught_panics)
    }

    fn core_sandbox_identity(kind: StrategyKind) -> (&'static str, &'static str) {
        match kind {
            StrategyKind::Spatial => ("core-spatial", "Cross-CEX Spatial Engine"),
            StrategyKind::FundingRate => ("core-funding", "Spot-Perp Funding Engine"),
            StrategyKind::Triangular => ("core-triangular", "Auto-Graph Triangular Engine"),
            StrategyKind::Dislocation => (
                "core-dislocation-sniper",
                "Dislocation & Wick Sniper Engine",
            ),
        }
    }

    fn should_eval_algo_on_batch(
        algo: AlgorithmId,
        has_linear_dirty: bool,
        has_touched_cycles: bool,
        has_quant_engine: bool,
    ) -> bool {
        match algo {
            AlgorithmId::AutoGraphTriangular => has_touched_cycles,
            AlgorithmId::StablecoinBridgeFx => has_touched_cycles || has_linear_dirty,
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
            | AlgorithmId::QuantCvdAbsorptionDivergence => has_quant_engine,
            AlgorithmId::SpatialTakerTaker
            | AlgorithmId::SpatialMakerTaker
            | AlgorithmId::PerpSpatialTaker
            | AlgorithmId::PerpBasisMeanReversion
            | AlgorithmId::LeadLagMakerBasisMr
            | AlgorithmId::VipVolumeRebalanceAssist
            | AlgorithmId::DerivativesFundingLifecycle
            | AlgorithmId::CrossPerpFundingArb
            | AlgorithmId::DislocationWickSniper => has_linear_dirty,
        }
    }
}
