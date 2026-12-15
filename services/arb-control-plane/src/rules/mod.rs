//! 币对路由规则与策略编排引擎（`RuleAndInstanceEngine`）：管理币对账户路由矩阵、行情按需订阅集合计算与节点租约过滤。

mod instances;
mod presets;
pub use instances::*;
pub use presets::*;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::accounts::AccountRegistry;
use crate::config::TriangularCycleConfig;
use crate::subscription::{DepthTier, PushSpeed, SubscriptionTopic};
use crate::types::{split_symbol, ExchangeId, InstrumentType};

pub(crate) fn default_rule_entity_version() -> u64 {
    1
}

/// Per-symbol granular routing rule mapping exact exchanges/accounts, allowed directions,
/// subscription depth override, and risk/spread overrides.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SymbolRoutingRule {
    pub symbol: String,
    pub enabled: bool,
    pub category_tag: String,
    pub spot_account_ids: Vec<String>,
    pub perp_account_ids: Vec<String>,
    /// Optional directional blocks formatted as `"bn-main->okx-uta-01"`
    pub blocked_directions: Vec<String>,
    pub depth_tier_override: Option<DepthTier>,
    pub min_net_spread_bps_override: Option<Decimal>,
    pub max_order_usd_override: Option<Decimal>,
    pub slippage_bps_override: Option<Decimal>,
    /// 乐观锁（CAS）单调递增实体修订版本号。
    #[serde(default = "default_rule_entity_version")]
    pub version: u64,
}

impl Default for SymbolRoutingRule {
    fn default() -> Self {
        Self {
            symbol: String::new(),
            enabled: true,
            category_tag: "MAJOR".to_string(),
            spot_account_ids: Vec::new(),
            perp_account_ids: Vec::new(),
            blocked_directions: Vec::new(),
            depth_tier_override: None,
            min_net_spread_bps_override: None,
            max_order_usd_override: None,
            slippage_bps_override: None,
            version: 1,
        }
    }
}

impl SymbolRoutingRule {
    pub fn allows_spot_exchange(&self, ex: ExchangeId, registry: &AccountRegistry) -> bool {
        if !self.enabled {
            return false;
        }
        self.spot_account_ids.iter().any(|acc_id| {
            registry
                .get(acc_id)
                .map(|a| a.enabled && a.exchange == ex)
                .unwrap_or(false)
        })
    }

    pub fn allows_perp_exchange(&self, ex: ExchangeId, registry: &AccountRegistry) -> bool {
        if !self.enabled {
            return false;
        }
        self.perp_account_ids.iter().any(|acc_id| {
            registry
                .get(acc_id)
                .map(|a| a.enabled && a.exchange == ex)
                .unwrap_or(false)
        })
    }

    pub fn allows_leg(
        &self,
        instrument: InstrumentType,
        ex: ExchangeId,
        registry: &AccountRegistry,
    ) -> bool {
        match instrument {
            InstrumentType::Spot => self.allows_spot_exchange(ex, registry),
            InstrumentType::Perp => self.allows_perp_exchange(ex, registry),
        }
    }

    pub fn is_direction_blocked(
        &self,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
        registry: &AccountRegistry,
    ) -> bool {
        let pattern_ex = format!("{}->{}", buy_ex.as_str(), sell_ex.as_str());
        if self
            .blocked_directions
            .iter()
            .any(|d| d.eq_ignore_ascii_case(&pattern_ex))
        {
            return true;
        }
        let all_acc_ids: Vec<&String> = self
            .spot_account_ids
            .iter()
            .chain(self.perp_account_ids.iter())
            .collect();
        for b_id in &all_acc_ids {
            for s_id in &all_acc_ids {
                if let (Some(ba), Some(sa)) = (registry.get(b_id), registry.get(s_id)) {
                    if ba.exchange == buy_ex && sa.exchange == sell_ex {
                        let pat = format!("{}->{}", b_id, s_id);
                        if self
                            .blocked_directions
                            .iter()
                            .any(|d| d.eq_ignore_ascii_case(&pat))
                        {
                            return true;
                        }
                    }
                }
            }
        }
        false
    }

    pub fn allows_direction(
        &self,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
        registry: &AccountRegistry,
    ) -> bool {
        if !self.allows_spot_exchange(buy_ex, registry)
            || !self.allows_spot_exchange(sell_ex, registry)
        {
            return false;
        }
        !self.is_direction_blocked(buy_ex, sell_ex, registry)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyArchetype {
    /// Concurrent dual IOC Limit orders across two exchanges (Spot Taker-Taker)
    SpatialTakerTaker,
    /// Passive Post-Only Limit order on follower venue + instant Perp IOC hedge on leader venue
    SpatialMakerTaker,
    /// Concurrent dual Perp Long/Short IOC Taker orders across two exchanges (low Perp fees, zero Spot inventory)
    PerpSpatialTaker,
    /// Statistical rolling Z-Score Perp spread / basis mean-reversion across venues
    PerpBasisMeanReversion,
    /// Single-venue Spot-Perp delta-neutral positive funding rate carry
    DerivativesFundingLifecycle,
    /// Cross-exchange dual Perp-Perp funding rate differential arbitrage (Long lower/negative funding + Short higher/positive funding)
    CrossPerpFundingArb,
    /// Directed-graph auto-discovered intra-exchange 3-leg triangular cycles
    AutoGraphTriangular,
    /// Intra-exchange zero/low-fee stablecoin bridge implied FX arbitrage (USDT <-> USDC/FDUSD <-> Asset)
    StablecoinBridgeFx,
    /// Controlled break-even / micro-negative spread volume farming or zero-fee inventory migration
    VipVolumeRebalanceAssist,
    /// Dual-Anchor consensus price dislocation & flash-wick sniper with instant Perp delta-lock hedge
    DislocationWickSniper,
    /// Cross-sectional multi-factor momentum + funding crowding dollar-neutral Long/Short Perp basket
    #[serde(rename = "quant_xs_momentum", alias = "quant_cross_sectional_momentum")]
    QuantCrossSectionalMomentum,
    /// Microstructure L2 Top-10 Orderbook Imbalance (OBI) + short-term Z-Score extreme mean-reversion
    #[serde(rename = "quant_obi_reversal", alias = "quant_micro_obi_reversal")]
    QuantMicroObiReversal,
    /// 15-minute volatility channel breakout + multi-venue consensus & orderbook thrust CTA
    #[serde(rename = "quant_vol_breakout", alias = "quant_volatility_breakout")]
    QuantVolatilityBreakout,
    /// Pure-Rust self-evolving Histogram GBDT ML model gated by Purged Walk-Forward OOS net return
    #[serde(rename = "quant_ml_gbdt", alias = "quant_self_evolving_ml")]
    QuantSelfEvolvingMl,
    /// Hyperliquid on-chain transparent Open Interest flush + 1h funding crowding cascade reversal
    #[serde(rename = "quant_hl_cascade", alias = "quant_onchain_liquidation_cascade")]
    QuantOnchainLiquidationCascade,
    /// Passive Post-Only Maker on lagging/on-chain Perp + fast leader Perp hedge with full-cycle basis mean-reversion close
    #[serde(rename = "lead_lag_maker_basis_mr")]
    LeadLagMakerBasisMr,
    /// Post-funding settlement (T+5s..T+210s) crowded harvester unwind instant snapback
    #[serde(rename = "quant_funding_snapback")]
    QuantFundingSnapback,
    /// Cont-Kukanov-Stoikov multi-level OFI + hftbacktest VAMP microprice + cross-venue leader-follower lag
    #[serde(rename = "quant_ofi_lead_lag")]
    QuantOfiLeadLag,
    /// Dynamic ATR volatility range passive Post-Only Maker grid with hard trend-breakout circuit breaker
    #[serde(rename = "quant_adaptive_grid")]
    QuantAdaptiveGrid,
    /// Same-venue cointegrated sector Perp pair Z-Score statistical mean-reversion
    #[serde(rename = "quant_pair_mean_reversion")]
    QuantPairMeanReversion,
    /// Bollinger/Keltner extreme + 10-level orderbook passive wall absorption Post-Only limit fade
    #[serde(rename = "quant_bollinger_limit_fade")]
    QuantBollingerLimitFade,
    /// Avellaneda-Stoikov reservation-price & inventory-skewed calm-regime passive Post-Only market maker
    #[serde(rename = "quant_as_market_maker")]
    QuantAsMarketMaker,
    /// Multi-timeframe (15m/1h/4h) EMA trend alignment + Kaufman ER + 30m Donchian breakout with Chandelier trailing stop
    #[serde(rename = "quant_mtf_trend_trailing")]
    QuantMtfTrendTrailing,
    /// Medium-horizon (15m~1h) OI expansion & crowded funding/oracle premium divergence squeeze with Chandelier trailing stop
    #[serde(rename = "quant_oi_funding_squeeze")]
    QuantOiFundingSqueeze,
    /// Active taker CVD absorption divergence + 10-level L2 wall passive Post-Only reversal with Chandelier trailing stop
    #[serde(rename = "quant_cvd_absorption_divergence")]
    QuantCvdAbsorptionDivergence,
}

impl StrategyArchetype {
    /// 判断该策略模型是否为需要显式区分「1 个主交易所（基准/对冲） + N 个套利目标所（从盘）」的主从型跨所策略。
    pub fn is_cross_exchange(self) -> bool {
        matches!(
            self,
            Self::SpatialTakerTaker
                | Self::SpatialMakerTaker
                | Self::VipVolumeRebalanceAssist
                | Self::DislocationWickSniper
        )
    }

    /// 判断该策略模型是否为「多交易所任意两两网格型跨所衍生品策略」（要求勾选 >= 2 家不同交易所账户，无需固定单一主所）。
    pub fn is_multi_venue_mesh(self) -> bool {
        matches!(
            self,
            Self::PerpSpatialTaker
                | Self::PerpBasisMeanReversion
                | Self::LeadLagMakerBasisMr
                | Self::CrossPerpFundingArb
        )
    }

    /// 判断该策略模型是否涉及现货（Spot）资产买卖或持仓（如跨所现货、期现吃息、三角套利、稳定币桥梁、VIP 调仓、插针现货狙击）。
    pub fn uses_spot(self) -> bool {
        matches!(
            self,
            Self::SpatialTakerTaker
                | Self::DerivativesFundingLifecycle
                | Self::AutoGraphTriangular
                | Self::StablecoinBridgeFx
                | Self::VipVolumeRebalanceAssist
                | Self::DislocationWickSniper
        )
    }

    /// 判断该策略模型是否涉及永续合约（Perp）多空仓位或对冲腿。
    pub fn uses_perp(self) -> bool {
        !matches!(
            self,
            Self::SpatialTakerTaker
                | Self::AutoGraphTriangular
                | Self::StablecoinBridgeFx
                | Self::VipVolumeRebalanceAssist
        )
    }

    /// 判断该策略模型是否属于设计上允许持有同币对单腿/跨币种净永续敞口的方向性或做市量化策略（区别于要求同币对 1:1 对冲的套利模型）。
    pub fn is_intentional_unhedged_perp_strategy(self) -> bool {
        matches!(
            self,
            Self::QuantCrossSectionalMomentum
                | Self::QuantMicroObiReversal
                | Self::QuantVolatilityBreakout
                | Self::QuantSelfEvolvingMl
                | Self::QuantOnchainLiquidationCascade
                | Self::QuantFundingSnapback
                | Self::QuantOfiLeadLag
                | Self::QuantAdaptiveGrid
                | Self::QuantPairMeanReversion
                | Self::QuantBollingerLimitFade
                | Self::QuantAsMarketMaker
                | Self::QuantMtfTrendTrailing
                | Self::QuantOiFundingSqueeze
                | Self::QuantCvdAbsorptionDivergence
        )
    }

    /// 判断该策略模型是否跨时间持有头寸并在后续触发平仓回报（区别于单次原子闭环的跨所现价差/三角/稳定币桥模型）。
    pub fn holds_position_lifecycle(self) -> bool {
        self.is_intentional_unhedged_perp_strategy()
            || matches!(
                self,
                Self::PerpBasisMeanReversion
                    | Self::LeadLagMakerBasisMr
                    | Self::DerivativesFundingLifecycle
                    | Self::CrossPerpFundingArb
            )
    }

    /// 返回该策略模型推荐的默认最优永续合约杠杆倍数（纯现货模型返回 `1x`）。
    pub fn default_optimal_leverage(self) -> Decimal {
        match self {
            Self::SpatialMakerTaker | Self::PerpSpatialTaker => dec!(5),
            Self::CrossPerpFundingArb
            | Self::DerivativesFundingLifecycle
            | Self::PerpBasisMeanReversion
            | Self::LeadLagMakerBasisMr => dec!(3),
            Self::DislocationWickSniper
            | Self::QuantOnchainLiquidationCascade
            | Self::QuantBollingerLimitFade
            | Self::QuantAsMarketMaker => dec!(2),
            Self::QuantCrossSectionalMomentum
            | Self::QuantMicroObiReversal
            | Self::QuantVolatilityBreakout
            | Self::QuantSelfEvolvingMl
            | Self::QuantFundingSnapback
            | Self::QuantOfiLeadLag
            | Self::QuantAdaptiveGrid
            | Self::QuantPairMeanReversion
            | Self::QuantMtfTrendTrailing
            | Self::QuantOiFundingSqueeze
            | Self::QuantCvdAbsorptionDivergence => dec!(3),
            Self::SpatialTakerTaker
            | Self::AutoGraphTriangular
            | Self::StablecoinBridgeFx
            | Self::VipVolumeRebalanceAssist => Decimal::ONE,
        }
    }

    /// 返回与前端及分布式租约协议一致的策略模型蛇形键名。
    pub fn as_key(self) -> &'static str {
        match self {
            Self::SpatialTakerTaker => "spatial_taker_taker",
            Self::SpatialMakerTaker => "spatial_maker_taker",
            Self::PerpSpatialTaker => "perp_spatial_taker",
            Self::PerpBasisMeanReversion => "perp_basis_mean_reversion",
            Self::DerivativesFundingLifecycle => "derivatives_funding_lifecycle",
            Self::CrossPerpFundingArb => "cross_perp_funding_arb",
            Self::AutoGraphTriangular => "auto_graph_triangular",
            Self::StablecoinBridgeFx => "stablecoin_bridge_fx",
            Self::VipVolumeRebalanceAssist => "vip_volume_rebalance_assist",
            Self::DislocationWickSniper => "dislocation_wick_sniper",
            Self::QuantCrossSectionalMomentum => "quant_xs_momentum",
            Self::QuantMicroObiReversal => "quant_obi_reversal",
            Self::QuantVolatilityBreakout => "quant_vol_breakout",
            Self::QuantSelfEvolvingMl => "quant_ml_gbdt",
            Self::QuantOnchainLiquidationCascade => "quant_hl_cascade",
            Self::LeadLagMakerBasisMr => "lead_lag_maker_basis_mr",
            Self::QuantFundingSnapback => "quant_funding_snapback",
            Self::QuantOfiLeadLag => "quant_ofi_lead_lag",
            Self::QuantAdaptiveGrid => "quant_adaptive_grid",
            Self::QuantPairMeanReversion => "quant_pair_mean_reversion",
            Self::QuantBollingerLimitFade => "quant_bollinger_limit_fade",
            Self::QuantAsMarketMaker => "quant_as_market_maker",
            Self::QuantMtfTrendTrailing => "quant_mtf_trend_trailing",
            Self::QuantOiFundingSqueeze => "quant_oi_funding_squeeze",
            Self::QuantCvdAbsorptionDivergence => "quant_cvd_absorption_divergence",
        }
    }
}

fn exchange_anchor_rank(ex: ExchangeId) -> u8 {
    match ex {
        ExchangeId::Binance => 0,
        ExchangeId::Okx => 1,
        ExchangeId::Bybit => 2,
        ExchangeId::Astralx | ExchangeId::Hotcoin | ExchangeId::Hyperliquid => 3,
    }
}


#[derive(Clone)]
pub struct RuleAndInstanceEngine {
    rules: Arc<RwLock<HashMap<String, SymbolRoutingRule>>>,
    instances: Arc<RwLock<HashMap<String, StrategyInstance>>>,
    runtime_acc: Arc<RwLock<HashMap<String, InstanceRuntimeAccumulator>>>,
    db: Option<crate::persistence::RelationalStore>,
}

impl Default for RuleAndInstanceEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl RuleAndInstanceEngine {
    pub fn new() -> Self {
        Self::new_with_db_and_seed(None, false)
    }

    pub fn new_with_db(db: Option<crate::persistence::RelationalStore>) -> Self {
        Self::new_with_db_and_seed(db, false)
    }

    /// 初始化币对路由规则与策略实例引擎，仅当 `seed_demo_data` 显式为 `true` 时在空库注入演示规则与策略。
    pub fn new_with_db_and_seed(
        db: Option<crate::persistence::RelationalStore>,
        seed_demo_data: bool,
    ) -> Self {
        let eng = Self {
            rules: Arc::new(RwLock::new(HashMap::new())),
            instances: Arc::new(RwLock::new(HashMap::new())),
            runtime_acc: Arc::new(RwLock::new(HashMap::new())),
            db,
        };

        let (loaded_rules, loaded_instances) = eng.reload_from_db();

        if seed_demo_data && loaded_rules == 0 && loaded_instances == 0 {
            eng.seed_defaults();
            eng.flush_all_to_db();
        }
        eng
    }

    /// 从持久化后端重新水合全部币对路由规则与策略实例（供存量旧表一键导入 `arb_v7_*` 后热刷新内存状态）。
    pub fn reload_from_db(&self) -> (usize, usize) {
        let mut loaded_rules = 0usize;
        let mut loaded_instances = 0usize;
        if let Some(ref store) = self.db {
            if let Ok(rows) = store.load_rules_json() {
                let mut r_guard = self.rules.write();
                for raw in rows {
                    if let Ok(mut r) = serde_json::from_str::<SymbolRoutingRule>(&raw) {
                        r.version = r.version.max(1);
                        r_guard.insert(r.symbol.clone(), r);
                        loaded_rules += 1;
                    }
                }
            }
            if let Ok(rows) = store.load_instances_json() {
                let mut i_guard = self.instances.write();
                for raw in rows {
                    if let Ok(mut inst) = serde_json::from_str::<StrategyInstance>(&raw) {
                        inst.version = inst.version.max(1);
                        inst.normalize_account_roles(None);
                        i_guard.insert(inst.instance_id.clone(), inst);
                        loaded_instances += 1;
                    }
                }
            }
        }
        (loaded_rules, loaded_instances)
    }

    pub(super) fn persist_rule(&self, rule: &SymbolRoutingRule) {
        if let Some(ref store) = self.db {
            if let Ok(json_str) = serde_json::to_string(rule) {
                let _ = store.upsert_rule_json(
                    &rule.symbol,
                    rule.enabled,
                    chrono::Utc::now().timestamp_millis(),
                    &json_str,
                );
            }
        }
    }

    pub(super) fn persist_instance(&self, inst: &StrategyInstance) {
        if let Some(ref store) = self.db {
            let arch = serde_json::to_value(inst.archetype)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_else(|| format!("{:?}", inst.archetype));
            if let Ok(json_str) = serde_json::to_string(inst) {
                let _ = store.upsert_instance_json(
                    &inst.instance_id,
                    &arch,
                    chrono::Utc::now().timestamp_millis(),
                    &json_str,
                );
            }
        }
    }

    pub fn flush_all_to_db(&self) {
        let rules_snap: Vec<SymbolRoutingRule> = self.rules.read().values().cloned().collect();
        for r in &rules_snap {
            self.persist_rule(r);
        }
        let inst_snap: Vec<StrategyInstance> = self.instances.read().values().cloned().collect();
        for i in &inst_snap {
            self.persist_instance(i);
        }
    }


    pub fn list_rules(&self) -> Vec<SymbolRoutingRule> {
        let mut out: Vec<SymbolRoutingRule> = self.rules.read().values().cloned().collect();
        out.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        out
    }

    pub fn get_rule(&self, symbol: &str) -> Option<SymbolRoutingRule> {
        self.rules.read().get(&symbol.to_uppercase()).cloned()
    }

    pub fn upsert_rule(&self, rule: SymbolRoutingRule) -> SymbolRoutingRule {
        self.upsert_rule_cas(rule, None)
            .expect("unconditional upsert_rule without expected_version cannot fail CAS")
    }

    /// 带乐观锁（CAS）版本号核验的币对路由规则更新接口；并发版本过期时返回 `CasVersionConflictError`。
    pub fn upsert_rule_cas(
        &self,
        mut rule: SymbolRoutingRule,
        expected_version: Option<u64>,
    ) -> Result<SymbolRoutingRule, crate::persistence::CasVersionConflictError> {
        rule.symbol = rule.symbol.trim().to_uppercase();
        {
            let mut guard = self.rules.write();
            let next_ver = match guard.get(&rule.symbol) {
                Some(prev) => crate::persistence::verify_cas_version(
                    "routing_rule",
                    &rule.symbol,
                    prev.version.max(1),
                    expected_version,
                )?,
                None => {
                    if let Some(exp) = expected_version {
                        if exp != 0 {
                            return Err(crate::persistence::CasVersionConflictError {
                                entity: "routing_rule",
                                id: rule.symbol.clone(),
                                expected: exp,
                                actual: 0,
                            });
                        }
                    }
                    1
                }
            };
            rule.version = next_ver;
            guard.insert(rule.symbol.clone(), rule.clone());
        }
        self.persist_rule(&rule);
        Ok(rule)
    }

    pub fn delete_rule(&self, symbol: &str) -> bool {
        let key = symbol.to_uppercase();
        let removed = self.rules.write().remove(&key).is_some();
        if removed {
            if let Some(ref store) = self.db {
                let _ = store.delete_rule(&key);
            }
        }
        removed
    }


    /// Computes exact desired `(Exchange, Symbol, Instrument, DepthTier)` topics across all enabled
    /// routing rules & strategy instances, plus `USDC/USDT` & `FDUSD/USDT` for the Stablecoin Depeg Shield!
    pub fn build_desired_subscription_set(
        &self,
        registry: &AccountRegistry,
        default_tier: DepthTier,
        push_speed: PushSpeed,
    ) -> BTreeSet<SubscriptionTopic> {
        let mut topics = BTreeSet::new();
        let rules = self.rules.read();
        let instances = self.instances.read();

        let mut referenced_symbols: HashMap<String, DepthTier> = HashMap::new();
        for inst in instances.values().filter(|i| i.enabled) {
            for sym in &inst.symbols {
                let entry = referenced_symbols
                    .entry(sym.clone())
                    .or_insert(inst.depth_tier);
                if inst.depth_tier > *entry {
                    *entry = inst.depth_tier;
                }
            }
        }

        for rule in rules.values().filter(|r| r.enabled) {
            let tier = rule
                .depth_tier_override
                .or_else(|| referenced_symbols.get(&rule.symbol).copied())
                .unwrap_or(default_tier);

            for acc_id in &rule.spot_account_ids {
                if let Some(acc) = registry.get(acc_id) {
                    if acc.enabled {
                        topics.insert(SubscriptionTopic::new(
                            acc.exchange,
                            rule.symbol.clone(),
                            InstrumentType::Spot,
                            tier,
                            push_speed,
                        ));
                    }
                }
            }
            for acc_id in &rule.perp_account_ids {
                if let Some(acc) = registry.get(acc_id) {
                    if acc.enabled {
                        topics.insert(SubscriptionTopic::new(
                            acc.exchange,
                            rule.symbol.clone(),
                            InstrumentType::Perp,
                            tier,
                            push_speed,
                        ));
                    }
                }
            }
        }

        // Always keep lightweight BBO watch on USDC/USDT & FDUSD/USDT on Binance for Stablecoin Depeg Shield
        topics.insert(SubscriptionTopic::new(
            ExchangeId::Binance,
            "USDC/USDT",
            InstrumentType::Spot,
            DepthTier::Bbo,
            PushSpeed::Realtime,
        ));
        topics.insert(SubscriptionTopic::new(
            ExchangeId::Binance,
            "FDUSD/USDT",
            InstrumentType::Spot,
            DepthTier::Bbo,
            PushSpeed::Realtime,
        ));

        topics
    }

    /// Universal Layer-1 (`SymbolRoutingRule`) gate across ALL strategy archetypes:
    /// Every Spot leg must be permitted by its pair's `spot_account_ids`, every Perp leg by `perp_account_ids`,
    /// cross-exchange 2-leg routes must respect `blocked_directions`, and `Spatial` enforces `min_net_spread_bps_override`.
    pub fn rule_allows_opportunity(
        &self,
        opp: &crate::types::ArbitrageOpportunity,
        registry: &AccountRegistry,
    ) -> bool {
        use crate::types::StrategyKind;

        if opp.legs.is_empty() {
            return false;
        }
        for leg in &opp.legs {
            if let Some(rule) = self.get_rule(&leg.symbol) {
                if !rule.allows_leg(leg.instrument, leg.exchange, registry) {
                    return false;
                }
            }
        }
        if matches!(
            opp.strategy,
            StrategyKind::Spatial | StrategyKind::Dislocation
        ) && opp.legs.len() >= 2
        {
            if let Some(rule) = self.get_rule(&opp.legs[0].symbol) {
                if opp.legs[0].exchange != opp.legs[1].exchange
                    && rule.is_direction_blocked(
                        opp.legs[0].exchange,
                        opp.legs[1].exchange,
                        registry,
                    )
                {
                    return false;
                }
                if opp.strategy == StrategyKind::Spatial {
                    if let Some(min_override) = rule.min_net_spread_bps_override {
                        if opp.net_edge_bps < min_override {
                            return false;
                        }
                    }
                }
            }
        }
        true
    }

    /// Intersects a distributed `arb-worker` `StrategyAssignmentLease` with Layer-1 `SymbolRoutingRule` permissions
    /// so unchecking Spot/Perp accounts or disabling a pair in `套利币对管理` immediately prunes/pauses worker execution.
    pub fn filter_lease_by_rules(
        &self,
        lease: &crate::types::StrategyAssignmentLease,
        registry: &AccountRegistry,
    ) -> Option<crate::types::StrategyAssignmentLease> {
        if !lease.enabled {
            return None;
        }
        let inst_ex_filter: Vec<ExchangeId> = if lease.allowed_exchanges.is_empty() {
            ExchangeId::ALL.to_vec()
        } else {
            lease.allowed_exchanges.clone()
        };

        let mut runnable_symbols: Vec<String> = Vec::new();
        let mut union_allowed_exchanges: Vec<ExchangeId> = Vec::new();
        let mut symbol_routing_rules: Vec<crate::types::SymbolRoutingRuleSync> = Vec::new();
        let mut effective_min_spread = lease.min_net_spread_bps;
        let mut min_pair_cap_usd: Option<Decimal> = None;

        for sym in &lease.symbols {
            let Some(rule) = self.get_rule(sym) else {
                runnable_symbols.push(sym.clone());
                for ex in &inst_ex_filter {
                    if !union_allowed_exchanges.contains(ex) {
                        union_allowed_exchanges.push(*ex);
                    }
                }
                symbol_routing_rules.push(crate::types::SymbolRoutingRuleSync {
                    symbol: sym.clone(),
                    enabled: true,
                    allowed_exchanges: inst_ex_filter.clone(),
                    blocked_directions: Vec::new(),
                    allow_spot: true,
                    allow_perp: true,
                });
                continue;
            };
            if !rule.enabled {
                continue;
            }

            let spot_ex: Vec<ExchangeId> = inst_ex_filter
                .iter()
                .copied()
                .filter(|ex| rule.allows_spot_exchange(*ex, registry))
                .collect();
            let perp_ex: Vec<ExchangeId> = inst_ex_filter
                .iter()
                .copied()
                .filter(|ex| rule.allows_perp_exchange(*ex, registry))
                .collect();
            let allow_spot = !spot_ex.is_empty();
            let allow_perp = !perp_ex.is_empty();

            let (can_run, participating_ex): (bool, Vec<ExchangeId>) = match lease
                .archetype_key
                .as_str()
            {
                "spatial_taker_taker" | "vip_volume_rebalance_assist" => {
                    (spot_ex.len() >= 2, spot_ex)
                }
                "spatial_maker_taker" => {
                    let mut merged = spot_ex;
                    for ex in perp_ex {
                        if !merged.contains(&ex) {
                            merged.push(ex);
                        }
                    }
                    (merged.len() >= 2, merged)
                }
                "perp_spatial_taker"
                | "perp_basis_mean_reversion"
                | "lead_lag_maker_basis_mr"
                | "cross_perp_funding_arb" => (perp_ex.len() >= 2, perp_ex),
                "quant_xs_momentum"
                | "quant_obi_reversal"
                | "quant_vol_breakout"
                | "quant_ml_gbdt"
                | "quant_hl_cascade"
                | "quant_funding_snapback"
                | "quant_ofi_lead_lag"
                | "quant_adaptive_grid"
                | "quant_pair_mean_reversion"
                | "quant_bollinger_limit_fade"
                | "quant_as_market_maker"
                | "quant_mtf_trend_trailing"
                | "quant_oi_funding_squeeze"
                | "quant_cvd_absorption_divergence" => (!perp_ex.is_empty(), perp_ex),
                "auto_graph_triangular" | "stablecoin_bridge_fx" => (!spot_ex.is_empty(), spot_ex),
                "derivatives_funding_lifecycle" => {
                    let both: Vec<ExchangeId> = spot_ex
                        .into_iter()
                        .filter(|ex| perp_ex.contains(ex))
                        .collect();
                    (!both.is_empty(), both)
                }
                "dislocation_wick_sniper" => {
                    let mut merged = spot_ex;
                    for ex in perp_ex {
                        if !merged.contains(&ex) {
                            merged.push(ex);
                        }
                    }
                    (merged.len() >= 2, merged)
                }
                _ => (!spot_ex.is_empty(), spot_ex),
            };

            if can_run {
                let mut normalized_blocks = rule.blocked_directions.clone();
                for &b_ex in &participating_ex {
                    for &s_ex in &participating_ex {
                        if b_ex != s_ex && rule.is_direction_blocked(b_ex, s_ex, registry) {
                            let pat = format!("{}->{}", b_ex.as_str(), s_ex.as_str());
                            if !normalized_blocks.iter().any(|x| x.eq_ignore_ascii_case(&pat)) {
                                normalized_blocks.push(pat);
                            }
                        }
                    }
                }
                symbol_routing_rules.push(crate::types::SymbolRoutingRuleSync {
                    symbol: sym.clone(),
                    enabled: true,
                    allowed_exchanges: participating_ex.clone(),
                    blocked_directions: normalized_blocks,
                    allow_spot,
                    allow_perp,
                });
                runnable_symbols.push(sym.clone());
                for ex in participating_ex {
                    if !union_allowed_exchanges.contains(&ex) {
                        union_allowed_exchanges.push(ex);
                    }
                }
                if lease.archetype_key == "spatial_taker_taker" {
                    if let Some(sp) = rule.min_net_spread_bps_override {
                        if sp > effective_min_spread {
                            effective_min_spread = sp;
                        }
                    }
                }
                if let Some(cap) = rule.max_order_usd_override {
                    if cap > Decimal::ZERO {
                        min_pair_cap_usd =
                            Some(min_pair_cap_usd.map(|prev| prev.min(cap)).unwrap_or(cap));
                    }
                }
            }
        }

        if runnable_symbols.is_empty() {
            return None;
        }

        let mut filtered = lease.clone();
        filtered.symbols = runnable_symbols;
        filtered.allowed_exchanges = union_allowed_exchanges;
        filtered.symbol_routing_rules = symbol_routing_rules;
        filtered.min_net_spread_bps = effective_min_spread;
        if let Some(cap) = min_pair_cap_usd {
            if filtered.order_notional_usd <= Decimal::ZERO || filtered.order_notional_usd > cap {
                filtered.order_notional_usd = cap;
            }
        }
        Some(filtered)
    }

}
