//! 币对路由规则与策略编排引擎（`RuleAndInstanceEngine`）：管理币对账户路由矩阵、行情按需订阅集合计算与节点租约过滤。

mod instances;
mod presets;
pub use instances::*;
pub use presets::*;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use rand::RngCore;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::accounts::AccountRegistry;
use crate::config::TriangularCycleConfig;
use crate::security::SecretCipher;
use crate::subscription::{DepthTier, PushSpeed, SubscriptionTopic};
use crate::types::{split_symbol, ExchangeId, InstrumentType};

type HmacSha256 = Hmac<Sha256>;

/// K 线实盘准入封条校验失败时的双语诊断（(中文错误, 英文错误), (中文修复建议, 英文修复建议)）。
pub type BilingualSealRejection = ((String, String), (String, String));

/// 受控原始 L2 数据集分片扫描摘要五元组（分片摘要表、聚合根哈希、总行数、规范目录路径、首末链式 HMAC）。
type ScannedDatasetShards = (
    Vec<arb_types::DatasetShardDigest>,
    String,
    u64,
    PathBuf,
    Option<(String, String)>,
);

/// 受控原始 L2 数据集流式读取溯源摘要五元组（数据保真度、分片摘要表、聚合根哈希、总行数、末帧链式 HMAC）。
type StreamedDatasetProvenance = (
    arb_types::DataFidelity,
    Vec<arb_types::DatasetShardDigest>,
    String,
    u64,
    Option<String>,
);

const REPORT_SEAL_KEY_STATE_KEY: &str = "validation_report_seal_key_enc";
const MAX_VALIDATION_FOLDS: usize = 12;
const MAX_VALIDATION_DATASET_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_VALIDATION_TICKS: usize = 2_500_000;

/// 受控数据集服务端封签元信息（`dataset_meta.json`）：严禁缺失默认 `RawL2` 或未经 HMAC 封签的自声明文件。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlledDatasetMeta {
    pub dataset_name: String,
    pub data_fidelity: arb_types::DataFidelity,
    pub source_origin: String,
    pub dataset_manifest_sha256: String,
    pub sealed_at_ms: i64,
    /// `RawL2` 采集会话唯一标识（与逐 Tick `raw_l2_provenance.capture_session_id` 强绑定）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_session_id: Option<String>,
    /// `RawL2` 末帧链式 HMAC 摘要（覆盖整段采集序列全部 L2 档位与交易所原始帧摘要）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_capture_chain_hmac: Option<String>,
    pub server_seal_hmac: String,
}

impl ControlledDatasetMeta {
    fn seal_signing_payload(&self) -> String {
        format!(
            "arb_dataset_meta_seal_v2:{}:{:?}:{}:{}:{}:{}:{}",
            self.dataset_name,
            self.data_fidelity,
            self.source_origin,
            self.dataset_manifest_sha256,
            self.sealed_at_ms,
            self.capture_session_id.as_deref().unwrap_or(""),
            self.final_capture_chain_hmac.as_deref().unwrap_or("")
        )
    }
}

/// 经交易所 WebSocket 实时接收的单腿原始多档 L2 深度帧（用于服务端校验与链式 HMAC 封签）。
#[derive(Debug, Clone)]
pub struct CapturedLiveWsDepthFrame {
    pub snapshot: arb_types::OrderBookSnapshot,
    pub ws_channel: String,
    pub recv_ts_us: i64,
    pub raw_ws_payload: Vec<u8>,
}

/// P0-4 服务端受控原始 L2 验证运行请求（杜绝外部提交自填统计 JSON；名义区间与持有期边界严格由实际 OOS 成交样本推导）。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecuteValidationRunRequest {
    pub report_id: String,
    pub algorithm: arb_types::AlgorithmId,
    pub cost_model_version: String,
    /// 受控 `raw_l2_datasets_root` 下的单级相对目录名（严禁 `..` 或路径分隔符）。
    pub dataset_name: String,
    pub symbol: String,
    pub initial_capital_usd: Decimal,
    pub order_notional_usd: Decimal,
    pub min_net_spread_bps: Decimal,
    pub network_latency_ms: u64,
    pub folds: usize,
    pub purge_ms: i64,
    pub holdout_fraction: f64,
}

/// 方案 A：冷启动保守先验成本表服务端生成请求（零手填费率/P90 字段，仅指定受控原始 L2 数据集、短期 TTL 与保守安全乘数）。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootstrapPublicPriorCostRequest {
    pub version: String,
    /// 受控 `raw_l2_datasets_root` 下的单级相对目录名（严禁 `..` 或路径分隔符）。
    pub dataset_name: String,
    /// 有效期截止时间戳（服务端强制校验 `now_ms < valid_until_ms <= now_ms + 7d`）。
    pub valid_until_ms: i64,
    /// 保守安全乘数（服务端强制校验 `1.50 <= conservative_multiplier <= 5.00`）。
    pub conservative_multiplier: Decimal,
}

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
    #[serde(default)]
    pub spot_account_ids: Vec<String>,
    #[serde(default)]
    pub perp_account_ids: Vec<String>,
    /// Optional directional blocks formatted as `"bn-main->okx-uta-01"`
    #[serde(default)]
    pub blocked_directions: Vec<String>,
    #[serde(default)]
    pub depth_tier_override: Option<DepthTier>,
    #[serde(default)]
    pub min_net_spread_bps_override: Option<Decimal>,
    #[serde(default)]
    pub max_order_usd_override: Option<Decimal>,
    #[serde(default)]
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


/// K 线策略升级实盘（`CanaryLive` / `ProductionLive`）所要求的最低全周期（IS+OOS）或前向试跑已平仓交易笔数硬门槛（对齐 `GateThresholds::min_full_trades = 12`）。
pub const MIN_KLINE_LIVE_PROMOTION_FULL_TRADES: u32 = 12;
/// K 线策略升级实盘所要求的最低真实样本外（OOS）已平仓交易笔数硬门槛（对齐 `GateThresholds::min_oos_trades = 4`）。
pub const MIN_KLINE_LIVE_PROMOTION_OOS_TRADES: u32 = 4;

/// 将内存只读 `InstrumentCatalog` 适配为零 I/O `MarketSpecProvider`，确保回测实验室、验证封条评估与控制面机会扫描同源共享交易对精度规格。
#[derive(Clone)]
pub struct CatalogMarketSpecProvider(pub crate::catalog::InstrumentCatalog);

impl arb_strategy::MarketSpecProvider for CatalogMarketSpecProvider {
    fn market_spec(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<arb_strategy::StrategyMarketSpec> {
        let spec = self.0.get(exchange, symbol, instrument)?;
        Some(arb_strategy::StrategyMarketSpec {
            price_tick: spec.price_tick,
            qty_step: spec.qty_step,
            min_qty: spec.min_qty,
            min_notional_usd: spec.min_notional_usd,
            contract_multiplier: spec.contract_multiplier,
        })
    }
}

/// 持久化于 `governance_state` 的已归档闭环账本完整快照键（实例终身损益摘要 + 35 天账户小时桶对账切片 + 有界 FIFO 幂等事件墓碑集）。
const ARCHIVED_LEDGER_SUMMARIES_STATE_KEY: &str = "archived_instance_ledger_summaries";

/// 有界（`<= 4,096`）原子成交与闭环脏写重试信箱上限，防止极端持续断连下的内存膨胀。
pub(crate) const DIRTY_LEDGER_OUTBOX_CAP: usize = 4_096;

/// 成交回报与规范闭环原子落盘瞬态失败时的有界重试包（在后续成交或 1s 守护节拍自动重放，彻底消灭未建链孤儿成交与倒置崩溃窗口）。
#[derive(Debug, Clone)]
pub(crate) struct DirtyLedgerPersistenceBundle {
    pub exec: crate::types::ExecutionReport,
    pub rt: Option<arb_ledger::CanonicalRoundTrip>,
    pub link: Option<arb_ledger::RoundTripExecutionLink>,
}

/// 追踪近期已由 `RuleAndInstanceEngine` 原子落盘的 `execution_id` 有界环形去重集（容量 `4,096`），避免 `record_execution` 二次冗余异步落库。
#[derive(Default)]
pub(crate) struct BoundedPersistedExecTracker {
    pub order: std::collections::VecDeque<uuid::Uuid>,
    pub set: std::collections::HashSet<uuid::Uuid>,
}

impl BoundedPersistedExecTracker {
    pub fn mark(&mut self, id: uuid::Uuid) {
        if self.set.contains(&id) {
            return;
        }
        while self.order.len() >= DIRTY_LEDGER_OUTBOX_CAP {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
        self.order.push_back(id);
        self.set.insert(id);
    }

    pub fn contains(&self, id: &uuid::Uuid) -> bool {
        self.set.contains(id)
    }

    pub fn clear(&mut self) {
        self.order.clear();
        self.set.clear();
    }
}

#[derive(Clone)]
pub struct RuleAndInstanceEngine {
    rules: Arc<RwLock<HashMap<String, SymbolRoutingRule>>>,
    instances: Arc<RwLock<HashMap<String, StrategyInstance>>>,
    runtime_acc: Arc<RwLock<HashMap<String, InstanceRuntimeAccumulator>>>,
    /// T1 全系统唯一规范闭环账本单一事实源（含已归档实例基线、账户小时桶与幂等事件墓碑；实例卡片、风控、对账与 UI 均由此只读投影）。
    round_trip_ledger: arb_ledger::CanonicalRoundTripLedger,
    pub(super) last_persisted_archived_generation: Arc<std::sync::atomic::AtomicU64>,
    /// 有界（`<= 4,096`）成交+闭环原子落盘失败重试信箱，确保 PG 瞬断恢复后自动单事务重放落库。
    pub(super) dirty_persistence_outbox:
        Arc<parking_lot::Mutex<std::collections::VecDeque<DirtyLedgerPersistenceBundle>>>,
    /// 近期已通过 `persist_execution_and_round_trip` 成功原子持久化的 `execution_id` 去重追踪器。
    pub(super) persisted_exec_tracker: Arc<parking_lot::Mutex<BoundedPersistedExecTracker>>,
    /// T0 实盘准入唯一样本外验证与成本模型注册表（默认空，无模型绑定一律 Fail-Closed）。
    validation_store: Arc<RwLock<arb_types::ValidationStore>>,
    /// P0-4 服务端验证报告与经验成本表 HMAC-SHA256 签封私钥（CSPRNG `OsRng` 生成，经 `SecretCipher` 加密持久化于 `governance_state`；读取/解密/持久化任一环节失败均 Fail-Closed 为 `Err`）。
    report_seal_key: Arc<Result<[u8; 32], String>>,
    /// 集群共享签名根密钥（与 `ClusterFleetCoordinator` 及 `arb-worker` 同源，用于 `KlineLiveAdmissionSeal` 跨节点权威 HMAC-SHA256 签封与验签）。
    cluster_secret: Arc<RwLock<String>>,
    /// P0-4 受控原始 L2 数据集根目录（服务端只从该目录内读取原始 L2 分片运行验证）。
    raw_l2_datasets_root: Arc<RwLock<PathBuf>>,
    /// 运行期配置管理器（用于将 `SystemConfig.strategies.*` 决策阈值哈希绑定到模型与准入）。
    config_mgr: Arc<RwLock<Option<arb_config::ConfigManager>>>,
    /// 可选绑定的交易所账户注册表（用于校验 K 线实盘封条与实例绑定账户交易所/提币权限一致性）。
    account_registry: Arc<RwLock<Option<AccountRegistry>>>,
    /// 绑定的交易对精度目录（供服务端验证与回测统一注入 `MarketSpecProvider`）。
    catalog: Arc<RwLock<crate::catalog::InstrumentCatalog>>,
    db: Option<crate::persistence::RelationalStore>,
}

/// Fail-Closed 从治理状态表解密恢复或首次初始化 32 字节报告签封私钥：
/// - 读库失败、既有密文解析/解密失败、或首次初始化加密/落盘/回读验证失败时，一律记录告警并返回 `Err`；
/// - 严禁在既有密文解密失败时静默覆盖持久化密钥，严禁在未成功落盘时签发任何封条。
fn load_or_init_report_seal_key(
    db: Option<&crate::persistence::RelationalStore>,
) -> Result<[u8; 32], String> {
    let cipher = SecretCipher::from_env();
    let Some(store) = db else {
        let mut key = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut key);
        return Ok(key);
    };
    let existing = store
        .load_governance_state_json(REPORT_SEAL_KEY_STATE_KEY)
        .map_err(|e| {
            let msg = format!("Fail-Closed: failed to read report_seal_key from governance_state: {e}");
            tracing::error!("{msg}");
            msg
        })?;
    if let Some(raw) = existing {
        let val: serde_json::Value = serde_json::from_str(&raw).map_err(|e| {
            let msg = format!("Fail-Closed: corrupted report_seal_key JSON in governance_state (refusing to overwrite): {e}");
            tracing::error!("{msg}");
            msg
        })?;
        let enc = val
            .get("key_enc")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                let msg = "Fail-Closed: report_seal_key record missing key_enc field (refusing to overwrite)".to_string();
                tracing::error!("{msg}");
                msg
            })?;
        let hex_key = cipher.decrypt(enc).map_err(|e| {
            let msg = format!("Fail-Closed: failed to decrypt persisted report_seal_key (refusing to overwrite): {e}");
            tracing::error!("{msg}");
            msg
        })?;
        let bytes = hex::decode(hex_key.trim()).map_err(|e| {
            let msg = format!("Fail-Closed: persisted report_seal_key hex decode failed (refusing to overwrite): {e}");
            tracing::error!("{msg}");
            msg
        })?;
        if bytes.len() != 32 {
            let msg = format!(
                "Fail-Closed: persisted report_seal_key length mismatch ({} != 32, refusing to overwrite)",
                bytes.len()
            );
            tracing::error!("{msg}");
            return Err(msg);
        }
        let mut out = [0u8; 32];
        out.copy_from_slice(&bytes);
        return Ok(out);
    }

    let mut key = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut key);
    let hex_key = hex::encode(key);
    let enc = cipher.encrypt(&hex_key).map_err(|e| {
        let msg = format!("Fail-Closed: failed to encrypt new report_seal_key: {e}");
        tracing::error!("{msg}");
        msg
    })?;
    let payload = serde_json::json!({ "key_enc": enc });
    let raw = serde_json::to_string(&payload).map_err(|e| {
        let msg = format!("Fail-Closed: failed to serialize new report_seal_key: {e}");
        tracing::error!("{msg}");
        msg
    })?;
    store
        .upsert_governance_state_json(
            REPORT_SEAL_KEY_STATE_KEY,
            chrono::Utc::now().timestamp_millis(),
            &raw,
        )
        .map_err(|e| {
            let msg = format!("Fail-Closed: failed to persist new report_seal_key to governance_state: {e}");
            tracing::error!("{msg}");
            msg
        })?;
    let verified = store
        .load_governance_state_json(REPORT_SEAL_KEY_STATE_KEY)
        .map_err(|e| {
            let msg = format!("Fail-Closed: failed to verify persisted report_seal_key read-back: {e}");
            tracing::error!("{msg}");
            msg
        })?;
    if verified.as_deref() != Some(raw.as_str()) {
        let msg = "Fail-Closed: report_seal_key persistence read-back verification mismatch".to_string();
        tracing::error!("{msg}");
        return Err(msg);
    }
    Ok(key)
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
        Self::new_with_db_config_and_seed(db, None, seed_demo_data)
    }

    /// 初始化币对路由规则与策略实例引擎，并在首次 `reload_from_db` 前即绑定 `config_mgr`。
    pub fn new_with_db_config_and_seed(
        db: Option<crate::persistence::RelationalStore>,
        config_mgr: Option<arb_config::ConfigManager>,
        seed_demo_data: bool,
    ) -> Self {
        let seal_key = load_or_init_report_seal_key(db.as_ref());
        let datasets_root = std::env::var("ARB_RAW_L2_DATASETS_ROOT")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data/raw_l2_datasets"));
        let cluster_secret = std::env::var("ARB_CLUSTER_SECRET")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "arb-cluster-hmac-v3-default".to_string());
        let eng = Self {
            rules: Arc::new(RwLock::new(HashMap::new())),
            instances: Arc::new(RwLock::new(HashMap::new())),
            runtime_acc: Arc::new(RwLock::new(HashMap::new())),
            round_trip_ledger: arb_ledger::CanonicalRoundTripLedger::new(),
            last_persisted_archived_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            dirty_persistence_outbox: Arc::new(parking_lot::Mutex::new(
                std::collections::VecDeque::new(),
            )),
            persisted_exec_tracker: Arc::new(parking_lot::Mutex::new(
                BoundedPersistedExecTracker::default(),
            )),
            validation_store: Arc::new(RwLock::new(arb_types::ValidationStore::new())),
            report_seal_key: Arc::new(seal_key),
            cluster_secret: Arc::new(RwLock::new(cluster_secret)),
            raw_l2_datasets_root: Arc::new(RwLock::new(datasets_root)),
            config_mgr: Arc::new(RwLock::new(config_mgr)),
            account_registry: Arc::new(RwLock::new(None)),
            catalog: Arc::new(RwLock::new(crate::catalog::InstrumentCatalog::new())),
            db,
        };

        let (loaded_rules, loaded_instances) = eng.reload_from_db();

        if seed_demo_data && loaded_rules == 0 && loaded_instances == 0 {
            eng.seed_defaults();
            eng.flush_all_to_db();
        }
        eng
    }

    /// 同步集群共享主密钥，确保控制面与执行节点对 `KlineLiveAdmissionSeal` 使用同一派生域验签。
    pub fn set_cluster_secret(&self, secret: &str) {
        if !secret.trim().is_empty() {
            *self.cluster_secret.write() = secret.to_string();
        }
    }

    /// 绑定交易所账户注册表引用，使 K 线实盘封条验签可严格核验实例绑定子账户所属交易所与零提币安全状态。
    pub fn attach_account_registry(&self, registry: AccountRegistry) {
        *self.account_registry.write() = Some(registry);
    }

    /// 绑定交易对精度目录，使服务端验证运行与实盘共享同一 `MarketSpecProvider`。
    pub fn attach_catalog(&self, catalog: crate::catalog::InstrumentCatalog) {
        *self.catalog.write() = catalog;
    }

    /// 绑定运行期配置管理器，并在绑定后立即按最新策略阈值重新水合验证库。
    pub fn attach_config_manager(&self, config_mgr: arb_config::ConfigManager) {
        *self.config_mgr.write() = Some(config_mgr);
        let _ = self.reload_from_db();
    }

    /// 计算当前控制面 `SystemConfig.strategies.*` 对应的决策配置指纹。
    pub fn current_runtime_strategy_cfg_sha256(&self, algo: arb_types::AlgorithmId) -> String {
        if let Some(cfg_mgr) = self.config_mgr.read().as_ref() {
            cfg_mgr
                .get_arc()
                .strategies
                .runtime_decision_fingerprint(algo)
        } else {
            crate::config::SystemConfig::default()
                .strategies
                .runtime_decision_fingerprint(algo)
        }
    }

    /// 配置变更/回滚后立即撤销失配模型并暂停所有实盘/灰度实例的新开仓：
    /// 严格遵守「先构造候选新版本 -> 持久层 CAS 提交成功 -> 更新内存 RwLock」（零 `let _ =` 吞错）。
    pub fn quarantine_instances_on_runtime_config_drift(&self) {
        let stale_hashes: Vec<String> = {
            let vs = self.validation_store.read();
            vs.list_models()
                .into_iter()
                .filter(|m| {
                    !m.revoked
                        && m.runtime_strategy_cfg_sha256
                            != self.current_runtime_strategy_cfg_sha256(m.algorithm)
                })
                .map(|m| m.model_hash)
                .collect()
        };
        for mh in stale_hashes {
            if let Some(ref store) = self.db {
                if let Err(err) = store.revoke_validation_model_status(&mh) {
                    tracing::error!(
                        model_hash = %mh,
                        error = %err,
                        "Write-Through revoke_validation_model_status failed during runtime config drift; keeping ValidationStore untouched"
                    );
                    continue;
                }
            }
            self.validation_store.write().revoke_model(&mh);
        }

        let candidates: Vec<StrategyInstance> = {
            let vs = self.validation_store.read();
            let guard = self.instances.read();
            let mut changed = Vec::new();
            let now_ms = chrono::Utc::now().timestamp_millis();
            for prev in guard.values() {
                if !matches!(
                    prev.stage,
                    InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
                ) || prev.pause_new_orders
                {
                    continue;
                }
                let is_kline_oms = prev
                    .instance_id
                    .starts_with(arb_types::KLINE_OMS_INSTANCE_PREFIX)
                    || prev.kline_live_seal.is_some();
                let ok = if is_kline_oms {
                    self.verify_instance_kline_live_seal(prev, now_ms).is_ok()
                } else {
                    arb_types::AlgorithmId::from_archetype_key(prev.archetype.as_key()).is_some_and(
                        |algo| {
                            let cur_rt_cfg = self.current_runtime_strategy_cfg_sha256(algo);
                            prev.approved_model_hash.as_deref().is_some_and(|mh| {
                                vs.get_model(mh).is_some_and(|m| {
                                    !m.revoked && m.runtime_strategy_cfg_sha256 == cur_rt_cfg
                                })
                            })
                        },
                    )
                };
                if !ok {
                    let mut cand = prev.clone();
                    cand.pause_new_orders = true;
                    cand.pause_new_orders_cause =
                        Some(PauseNewOrdersCause::ModelAdmissionQuarantine);
                    cand.version = prev.version.max(1).saturating_add(1);
                    changed.push(cand);
                }
            }
            changed
        };
        for cand in candidates {
            match self.persist_instance(&cand) {
                Ok(()) => {
                    self.instances
                        .write()
                        .insert(cand.instance_id.clone(), cand);
                }
                Err(err) => {
                    tracing::error!(
                        instance_id = %cand.instance_id,
                        error = %err,
                        "Write-Through persist_instance failed during runtime config drift quarantine; keeping memory untouched"
                    );
                }
            }
        }
    }

    /// 验证状态表被篡改或签封私钥不可用时，立即强制暂停所有 `CanaryLive` / `ProductionLive` 策略实例的新开仓权限并 Write-Through 持久化。
    fn quarantine_live_instances_on_validation_tamper(&self, reason: &str) {
        tracing::error!("{reason}");
        let candidates: Vec<StrategyInstance> = {
            let guard = self.instances.read();
            let mut changed = Vec::new();
            for prev in guard.values() {
                if matches!(
                    prev.stage,
                    InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
                ) && !prev.pause_new_orders
                {
                    let mut cand = prev.clone();
                    cand.pause_new_orders = true;
                    cand.pause_new_orders_cause =
                        Some(PauseNewOrdersCause::ModelAdmissionQuarantine);
                    cand.version = prev.version.max(1).saturating_add(1);
                    changed.push(cand);
                }
            }
            changed
        };
        for cand in candidates {
            match self.persist_instance(&cand) {
                Ok(()) => {
                    self.instances
                        .write()
                        .insert(cand.instance_id.clone(), cand);
                }
                Err(err) => {
                    tracing::error!(
                        instance_id = %cand.instance_id,
                        error = %err,
                        "Write-Through persist_instance failed during validation tamper quarantine; keeping memory untouched"
                    );
                }
            }
        }
    }

    /// 仅校验经验成本表的密码学 HMAC 封条完整性（单一纯净 v3 签章，零历史 v2 双轨兼容），用于区分
    /// “恶意篡改（触发全库清空熔断）”与“合法合成先验成本表（逐条撤销不连坐新模型）”。
    fn verify_cost_table_cryptographic_seal_any_version(
        &self,
        table: &arb_types::EmpiricalCostTable,
    ) -> bool {
        let Ok(key) = self.require_report_seal_key() else {
            return false;
        };
        let Some(prov) = table.provenance.as_ref() else {
            return false;
        };
        let Some(hex_sig) = prov.server_seal_hmac.strip_prefix("hmac-sha256:") else {
            return false;
        };
        let Ok(sig_bytes) = hex::decode(hex_sig) else {
            return false;
        };
        let mut mac = HmacSha256::new_from_slice(key).expect("32-byte HMAC key");
        mac.update(table.seal_signing_payload().as_bytes());
        mac.verify_slice(&sig_bytes).is_ok()
    }

    /// 核验成本表的服务端 HMAC 封条与建表时刻完整性（供 `reload_from_db` 重启水合与报告验签共用）。
    /// 对历史 `v2` 封签的 `LiveExecutionHarvest` 成本表允许在完整溯源元数据与常时间 HMAC 校验通过后无损水合；
    /// 对 `ConservativePublicPrior` 强制执行当前 `v3` 封签校验。
    fn verify_cost_table_for_hydration(
        &self,
        table: &arb_types::EmpiricalCostTable,
    ) -> anyhow::Result<()> {
        if table.origin() == arb_types::CostTableOrigin::LiveExecutionHarvest {
            let prov = table.provenance.as_ref().ok_or_else(|| {
                anyhow::anyhow!(
                    "EmpiricalCostTable '{}' lacks server provenance (unprovenanced manual cost tables are rejected)",
                    table.version
                )
            })?;
            anyhow::ensure!(
                prov.source_execution_count > 0
                    && prov.source_execution_ids_sha256.starts_with("sha256:")
                    && prov.source_execution_ids_sha256.len() == 71,
                "EmpiricalCostTable '{}' has invalid provenance metadata",
                table.version
            );
            anyhow::ensure!(
                self.verify_cost_table_cryptographic_seal_any_version(table),
                "EmpiricalCostTable '{}' failed constant-time server HMAC seal verification",
                table.version
            );
        } else {
            self.verify_cost_table_provenance_seal(table)?;
        }
        let harvested_at = table.provenance.as_ref().map_or(0, |p| p.harvested_at_ms);
        table
            .validate_integrity(harvested_at)
            .map_err(|e| anyhow::anyhow!(e))?;
        Ok(())
    }

    /// 仅校验验证报告的密码学封条完整性（支持当前 v4 与历史 v3/v2 格式），用于区分
    /// “恶意篡改/跨库伪造（触发全库清空熔断）”与“合法历史报告因版本/数据保真度升级被淘汰（逐条撤销不连坐新模型）”。
    fn verify_report_cryptographic_seal_any_version(
        &self,
        report: &arb_types::VerifiableValidationReport,
    ) -> bool {
        let Ok(key) = self.require_report_seal_key() else {
            return false;
        };
        if report.report_sha256 != report.compute_canonical_sha256() {
            return false;
        }
        let Some(hex_sig) = report
            .provenance
            .server_seal_hmac
            .strip_prefix("hmac-sha256:")
        else {
            return false;
        };
        let Ok(sig_bytes) = hex::decode(hex_sig) else {
            return false;
        };
        let check = |payload: &str| -> bool {
            let mut mac = HmacSha256::new_from_slice(key).expect("32-byte HMAC key");
            mac.update(payload.as_bytes());
            mac.verify_slice(&sig_bytes).is_ok()
        };
        let v4 = report.seal_signing_payload();
        if check(&v4) {
            return true;
        }
        let v3 = format!(
            "arb_report_seal_v3:{}:{}:{}:{}:{}:{}:{}:{}:{}",
            report.report_id,
            report.report_sha256,
            report.provenance.server_run_id,
            report.provenance.strategy_code_sha256,
            report.provenance.strategy_params_hash,
            report.provenance.strategy_config_hash,
            report.provenance.dataset_manifest_sha256,
            report.provenance.cost_table_sha256,
            report.provenance.executed_at_ms
        );
        if check(&v3) {
            return true;
        }
        let v2 = format!(
            "arb_report_seal_v2:{}:{}:{}:{}:{}:{}",
            report.report_id,
            report.report_sha256,
            report.provenance.server_run_id,
            report.provenance.dataset_manifest_sha256,
            report.provenance.cost_table_sha256,
            report.provenance.executed_at_ms
        );
        check(&v2)
    }

    /// 针对给定 `ValidationStore` 复核验证报告的服务端 HMAC-SHA256 封条、T3 硬门禁与成本表摘要绑定。
    fn verify_report_provenance_seal_against_store(
        &self,
        report: &arb_types::VerifiableValidationReport,
        vs: &arb_types::ValidationStore,
    ) -> anyhow::Result<()> {
        let key = self.require_report_seal_key()?;
        anyhow::ensure!(
            report.is_promotable,
            "Validation report '{}' is marked non-promotable",
            report.report_id
        );
        if let Err(reasons) = report.verify_promotion_gates() {
            anyhow::bail!(
                "Validation report '{}' failed T3 promotion gates: {}",
                report.report_id,
                reasons.join(", ")
            );
        }
        let Some(hex_sig) = report
            .provenance
            .server_seal_hmac
            .strip_prefix("hmac-sha256:")
        else {
            anyhow::bail!(
                "Validation report '{}' missing valid hmac-sha256 server seal",
                report.report_id
            );
        };
        let sig_bytes = hex::decode(hex_sig)
            .map_err(|_| anyhow::anyhow!("invalid hex in server_seal_hmac"))?;
        let mut mac = HmacSha256::new_from_slice(key).expect("32-byte HMAC key");
        mac.update(report.seal_signing_payload().as_bytes());
        mac.verify_slice(&sig_bytes).map_err(|_| {
            anyhow::anyhow!(
                "Validation report '{}' failed constant-time server HMAC seal verification (forged or cross-instance report)",
                report.report_id
            )
        })?;
        let cost_table = vs
            .get_cost_table(&report.cost_model_version)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Bound cost_model_version '{}' not found in ValidationStore",
                    report.cost_model_version
                )
            })?;
        self.verify_cost_table_for_hydration(cost_table)?;
        anyhow::ensure!(
            report.cost_table_origin == cost_table.origin(),
            "Report '{}' cost_table_origin {:?} mismatches bound cost table origin {:?}",
            report.report_id,
            report.cost_table_origin,
            cost_table.origin()
        );
        let expected_cost_sha = cost_table.canonical_sha256();
        anyhow::ensure!(
            report.provenance.cost_table_sha256 == expected_cost_sha,
            "Bound cost_table_sha256 mismatch for report '{}' (expected {}, got {})",
            report.report_id,
            expected_cost_sha,
            report.provenance.cost_table_sha256
        );
        let expected_code_sha = arb_strategy::strategy_code_fingerprint(report.algorithm);
        anyhow::ensure!(
            report.provenance.strategy_code_sha256 == expected_code_sha,
            "Report '{}' strategy_code_sha256 mismatch against current binary ({} != {}); re-run validation after strategy code changes",
            report.report_id,
            report.provenance.strategy_code_sha256,
            expected_code_sha
        );
        let expected_rt_cfg_sha = self.current_runtime_strategy_cfg_sha256(report.algorithm);
        anyhow::ensure!(
            report.provenance.runtime_strategy_cfg_sha256 == expected_rt_cfg_sha,
            "Report '{}' runtime_strategy_cfg_sha256 mismatch against current SystemConfig ({} != {}); re-run validation after strategy config changes",
            report.report_id,
            report.provenance.runtime_strategy_cfg_sha256,
            expected_rt_cfg_sha
        );
        Ok(())
    }

    /// 重启水合时逐字段复核持久化 `ApprovedModelRecord` 与其绑定已验签报告及成本表的严格一致性（防 DB 落地后篡改）。
    fn verify_model_record_against_store(
        &self,
        rec: &arb_types::ApprovedModelRecord,
        vs: &arb_types::ValidationStore,
    ) -> anyhow::Result<()> {
        self.require_report_seal_key()?;
        anyhow::ensure!(
            !rec.model_hash.trim().is_empty() && !rec.model_id.trim().is_empty(),
            "ApprovedModelRecord has empty model_hash or model_id"
        );
        anyhow::ensure!(
            rec.data_fidelity.is_promotable_for_algorithm(rec.algorithm),
            "ApprovedModelRecord '{}' has non-promotable data_fidelity {:?} for {:?}",
            rec.model_hash,
            rec.data_fidelity,
            rec.algorithm
        );
        let report_id = rec
            .validation_report_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "ApprovedModelRecord '{}' missing validation_report_id",
                    rec.model_hash
                )
            })?;
        let rep = vs.get_report(report_id).ok_or_else(|| {
            anyhow::anyhow!(
                "ApprovedModelRecord '{}' references missing/unverified report '{}'",
                rec.model_hash,
                report_id
            )
        })?;
        anyhow::ensure!(
            rec.validation_report_sha256.as_deref() == Some(rep.report_sha256.as_str()),
            "ApprovedModelRecord '{}' validation_report_sha256 mismatch against report '{}'",
            rec.model_hash,
            report_id
        );
        let fields_match = rec.algorithm == rep.algorithm
            && rec.strategy_code_sha256 == rep.provenance.strategy_code_sha256
            && rec.strategy_params_hash == rep.provenance.strategy_params_hash
            && rec.strategy_config_hash == rep.provenance.strategy_config_hash
            && rec.runtime_strategy_cfg_sha256 == rep.provenance.runtime_strategy_cfg_sha256
            && rec.cost_model_version == rep.cost_model_version
            && rec.cost_table_origin == rep.cost_table_origin
            && rec.allowed_symbols == rep.allowed_symbols
            && rec.allowed_venues == rep.allowed_venues
            && rec.allowed_regimes == rep.allowed_regimes
            && rec.min_notional_usd == rep.min_notional_usd
            && rec.max_notional_usd == rep.max_notional_usd
            && rec.horizon_ms == rep.horizon_ms
            && rec.oos_start_ms == rep.oos_start_ms
            && rec.oos_end_ms == rep.oos_end_ms
            && rec.oos_mean_gross_bps == rep.oos_mean_gross_bps
            && rec.oos_lower_gross_bps == rep.oos_lower_gross_bps
            && rec.oos_p_win == rep.oos_p_win
            && rec.calibration_bins == rep.calibration_bins;
        anyhow::ensure!(
            fields_match,
            "ApprovedModelRecord '{}' fields were tampered relative to sealed report '{}'",
            rec.model_hash,
            report_id
        );
        if rec.cost_table_origin == arb_types::CostTableOrigin::ConservativePublicPrior
            || rec.data_fidelity.requires_canary_stage_cap()
        {
            let cost_exp = vs
                .cost_version_valid_until(&rec.cost_model_version)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "ConservativePublicPrior cost_model_version '{}' missing during model verification",
                        rec.cost_model_version
                    )
                })?;
            anyhow::ensure!(
                rec.valid_until_ms <= cost_exp
                    && rec.max_notional_usd <= arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD,
                "ConservativePublicPrior model '{}' violates TTL or Canary notional cap",
                rec.model_hash
            );
        }
        Ok(())
    }

    /// 从持久化后端重新水合全部币对路由规则、策略实例与已验签的 `ValidationStore`：
    /// 重启时强制校验 `report_seal_key` 可用，并按 `成本表 -> 报告 -> 模型` 依赖顺序逐条复核 HMAC 封条与绑定一致性；
    /// 密钥不可用或任意持久化验证记录验签/一致性失败时，一律 Fail-Closed 清空可用 `ValidationStore` 并暂停所有实盘/灰度实例。
    pub fn reload_from_db(&self) -> (usize, usize) {
        let mut loaded_rules = 0usize;
        let mut loaded_instances = 0usize;
        if let Some(ref store) = self.db {
            if let Ok(Some(raw_arch)) =
                store.load_governance_state_json(ARCHIVED_LEDGER_SUMMARIES_STATE_KEY)
            {
                if let Ok(snap) =
                    serde_json::from_str::<arb_ledger::ArchivedRoundTripLedgerSnapshot>(&raw_arch)
                {
                    self.round_trip_ledger.restore_archived_snapshot(snap);
                    let cur_gen = self.round_trip_ledger.archived_generation();
                    self.last_persisted_archived_generation
                        .store(cur_gen, std::sync::atomic::Ordering::Release);
                }
            }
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
                let mut healed_shadow_instances: Vec<StrategyInstance> = Vec::new();
                let mut i_guard = self.instances.write();
                for raw in rows {
                    if let Ok(mut inst) = serde_json::from_str::<StrategyInstance>(&raw) {
                        inst.version = inst.version.max(1);
                        inst.normalize_account_roles(None);
                        // 自愈历史因 ShadowPaper 误触发两阶段租约移交超时而永久暂停的观察策略。
                        if inst.stage == InstanceLifecycleStage::ShadowPaper
                            && inst.pause_new_orders
                            && matches!(
                                inst.pause_new_orders_cause,
                                Some(
                                    PauseNewOrdersCause::ManualPositionUnwind
                                        | PauseNewOrdersCause::LeaseHandoffTimeout
                                )
                            )
                        {
                            inst.pause_new_orders = false;
                            inst.pause_new_orders_cause = None;
                            inst.version = inst.version.saturating_add(1);
                            healed_shadow_instances.push(inst.clone());
                        }
                        i_guard.insert(inst.instance_id.clone(), inst);
                        loaded_instances += 1;
                    }
                }
                drop(i_guard);
                for healed in healed_shadow_instances {
                    if let Ok(json_str) = serde_json::to_string(&healed) {
                        let _ = store.upsert_instance_json(
                            &healed.instance_id,
                            healed.archetype.as_key(),
                            chrono::Utc::now().timestamp_millis(),
                            &json_str,
                        );
                        tracing::info!(
                            instance_id = %healed.instance_id,
                            "Auto-healed stuck ShadowPaper pause_new_orders after handoff fix"
                        );
                    }
                }
            }

            if let Err(err) = self.require_report_seal_key() {
                *self.validation_store.write() = arb_types::ValidationStore::new();
                self.quarantine_live_instances_on_validation_tamper(&format!(
                    "Fail-Closed reload_from_db: seal key unavailable ({err}); ValidationStore cleared and live/canary instances paused"
                ));
                return (loaded_rules, loaded_instances);
            }

            let (tables, reports, models) = match (
                store.load_cost_models(),
                store.load_validation_reports(),
                store.load_validation_models(),
            ) {
                (Ok(t), Ok(r), Ok(m)) => (t, r, m),
                (t_res, r_res, m_res) => {
                    *self.validation_store.write() = arb_types::ValidationStore::new();
                    self.quarantine_live_instances_on_validation_tamper(&format!(
                        "Fail-Closed reload_from_db: DB validation table read error (cost={:?}, reports={:?}, models={:?})",
                        t_res.err(),
                        r_res.err(),
                        m_res.err()
                    ));
                    return (loaded_rules, loaded_instances);
                }
            };

            let mut hydrated_vs = arb_types::ValidationStore::new();
            let mut revoked_cost_versions: HashSet<String> = HashSet::new();
            for tbl in tables {
                if !self.verify_cost_table_cryptographic_seal_any_version(&tbl) {
                    if tbl.origin() == arb_types::CostTableOrigin::ConservativePublicPrior {
                        tracing::warn!(
                            cost_version = %tbl.version,
                            "Auto-revoking legacy ConservativePublicPrior cost table failing cryptographic HMAC seal verification"
                        );
                        let _ = store.revoke_cost_model_status(&tbl.version);
                        revoked_cost_versions.insert(tbl.version);
                        continue;
                    }
                    *self.validation_store.write() = arb_types::ValidationStore::new();
                    self.quarantine_live_instances_on_validation_tamper(&format!(
                        "Fail-Closed reload_from_db: persisted EmpiricalCostTable '{}' failed cryptographic HMAC seal verification",
                        tbl.version
                    ));
                    return (loaded_rules, loaded_instances);
                }
                if tbl.revoked {
                    revoked_cost_versions.insert(tbl.version);
                    continue;
                }
                let legacy_prior_invalid = tbl.origin() == arb_types::CostTableOrigin::ConservativePublicPrior
                    && tbl.provenance.as_ref().is_none_or(|p| {
                        p.source_dataset_fidelity != Some(arb_types::DataFidelity::RawL2)
                            || p.dataset_capture_chain_hmac
                                .as_deref()
                                .is_none_or(|h| h.trim().is_empty())
                    });
                if legacy_prior_invalid {
                    tracing::warn!(
                        cost_version = %tbl.version,
                        "Auto-revoking legacy ConservativePublicPrior cost table lacking RawL2 capture chain provenance"
                    );
                    let _ = store.revoke_cost_model_status(&tbl.version);
                    revoked_cost_versions.insert(tbl.version);
                    continue;
                }
                if let Err(err) = self
                    .verify_cost_table_for_hydration(&tbl)
                    .and_then(|_| hydrated_vs.register_cost_table(tbl).map_err(|e| anyhow::anyhow!(e)))
                {
                    *self.validation_store.write() = arb_types::ValidationStore::new();
                    self.quarantine_live_instances_on_validation_tamper(&format!(
                        "Fail-Closed reload_from_db: persisted EmpiricalCostTable failed seal verification ({err})"
                    ));
                    return (loaded_rules, loaded_instances);
                }
            }
            let mut obsolete_report_ids: HashSet<String> = HashSet::new();
            for rep in reports {
                if !self.verify_report_cryptographic_seal_any_version(&rep) {
                    *self.validation_store.write() = arb_types::ValidationStore::new();
                    self.quarantine_live_instances_on_validation_tamper(&format!(
                        "Fail-Closed reload_from_db: persisted VerifiableValidationReport '{}' failed cryptographic HMAC seal verification",
                        rep.report_id
                    ));
                    return (loaded_rules, loaded_instances);
                }
                if rep.revoked {
                    tracing::warn!(
                        report_id = %rep.report_id,
                        "Quarantining revoked persisted validation report without clearing newer valid models"
                    );
                    obsolete_report_ids.insert(rep.report_id);
                    continue;
                }
                if revoked_cost_versions.contains(&rep.cost_model_version) {
                    tracing::warn!(
                        report_id = %rep.report_id,
                        "Quarantining validation report bound to revoked legacy cost table '{}'",
                        rep.cost_model_version
                    );
                    obsolete_report_ids.insert(rep.report_id);
                    continue;
                }
                if let Err(err) = self
                    .verify_report_provenance_seal_against_store(&rep, &hydrated_vs)
                    .and_then(|_| hydrated_vs.register_report(rep.clone()).map_err(|e| anyhow::anyhow!(e)))
                {
                    tracing::warn!(
                        report_id = %rep.report_id,
                        "Quarantining obsolete persisted validation report without clearing newer valid models: {err}"
                    );
                    obsolete_report_ids.insert(rep.report_id);
                }
            }
            for rec in models {
                if rec.revoked {
                    continue;
                }
                let ref_obsolete = rec
                    .validation_report_id
                    .as_deref()
                    .is_some_and(|rid| obsolete_report_ids.contains(rid));
                let legacy_invalid = !rec.data_fidelity.is_promotable_for_algorithm(rec.algorithm)
                    || rec.strategy_code_sha256.trim().is_empty()
                    || rec.strategy_params_hash.trim().is_empty()
                    || rec.strategy_config_hash.trim().is_empty()
                    || rec.runtime_strategy_cfg_sha256.trim().is_empty()
                    || revoked_cost_versions.contains(&rec.cost_model_version)
                    || ref_obsolete;
                if legacy_invalid {
                    tracing::warn!(
                        model_hash = %rec.model_hash,
                        "Auto-revoking obsolete/non-RawL2/stale-fingerprint persisted model in DB"
                    );
                    let _ = store.revoke_validation_model_status(&rec.model_hash);
                    continue;
                }
                if let Err(err) = self
                    .verify_model_record_against_store(&rec, &hydrated_vs)
                    .and_then(|_| hydrated_vs.register_model(rec).map_err(|e| anyhow::anyhow!(e)))
                {
                    *self.validation_store.write() = arb_types::ValidationStore::new();
                    self.quarantine_live_instances_on_validation_tamper(&format!(
                        "Fail-Closed reload_from_db: persisted ApprovedModelRecord failed report binding verification ({err})"
                    ));
                    return (loaded_rules, loaded_instances);
                }
            }
            *self.validation_store.write() = hydrated_vs;

            // 若当前无任何活跃未过期经验成本表，且受控目录为标准 validation_datasets/../orderbook_l2，
            // 自动从已封口 RawL2 orderbook_l2 Parquet 分片签封冷启动保守先验成本表（仅限 CanaryLive <= $250）。
            {
                let boot_now_ms = chrono::Utc::now().timestamp_millis();
                let has_active_cost = self
                    .validation_store
                    .read()
                    .list_cost_tables()
                    .iter()
                    .any(|t| !t.revoked && t.valid_until_ms > boot_now_ms);
                if !has_active_cost {
                    let sys_cfg = self
                        .config_mgr
                        .read()
                        .as_ref()
                        .map(|cm| cm.get())
                        .unwrap_or_default();
                    if let Err(err) =
                        self.bootstrap_public_prior_from_sealed_orderbook_l2_lake(&sys_cfg, boot_now_ms)
                    {
                        tracing::debug!(
                            error = %err,
                            "Skipped auto-bootstrapping public prior cost table from orderbook_l2 lake"
                        );
                    }
                }
            }

            // 对绑定了缺失/已撤销模型的实例，以及实盘模式下未绑定模型的实盘/灰度实例强制保持暂停新开仓（先落盘再改内存）
            let is_live_runtime = self.config_mgr.read().as_ref().is_none_or(|cm| {
                cm.get_arc().execution_mode == crate::config::ExecutionMode::Live
            });
            let quarantine_candidates: Vec<StrategyInstance> = {
                let vs = self.validation_store.read();
                let i_guard = self.instances.read();
                let mut changed = Vec::new();
                let now_ms = chrono::Utc::now().timestamp_millis();
                for prev in i_guard.values() {
                    let is_kline_oms = prev
                        .instance_id
                        .starts_with(arb_types::KLINE_OMS_INSTANCE_PREFIX)
                        || prev.kline_live_seal.is_some();
                    if matches!(
                        prev.stage,
                        InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
                    ) && !prev.pause_new_orders
                    {
                        let valid = if is_kline_oms {
                            self.verify_instance_kline_live_seal(prev, now_ms).is_ok()
                        } else {
                            match prev.approved_model_hash.as_deref() {
                                Some(mh) => vs.get_model(mh).is_some_and(|m| !m.revoked),
                                None => !is_live_runtime,
                            }
                        };
                        if !valid {
                            let mut cand = prev.clone();
                            cand.pause_new_orders = true;
                            cand.pause_new_orders_cause =
                                Some(PauseNewOrdersCause::ModelAdmissionQuarantine);
                            cand.version = prev.version.max(1).saturating_add(1);
                            changed.push(cand);
                        }
                    }
                }
                changed
            };
            for cand in quarantine_candidates {
                match self.persist_instance(&cand) {
                    Ok(()) => {
                        self.instances
                            .write()
                            .insert(cand.instance_id.clone(), cand);
                    }
                    Err(err) => {
                        tracing::error!(
                            instance_id = %cand.instance_id,
                            error = %err,
                            "Write-Through persist_instance failed in reload_from_db quarantine; keeping memory untouched"
                        );
                    }
                }
            }
        }
        (loaded_rules, loaded_instances)
    }

    /// Write-Through 持久化币对路由规则；若发生数据库 CAS 冲突，自动从权威持久层重读对齐本地内存规则版本。
    pub(super) fn persist_rule(&self, rule: &SymbolRoutingRule) -> anyhow::Result<()> {
        if let Some(ref store) = self.db {
            let json_str = serde_json::to_string(rule)?;
            if let Err(err) = store.upsert_rule_json(
                &rule.symbol,
                rule.enabled,
                chrono::Utc::now().timestamp_millis(),
                &json_str,
            ) {
                if err
                    .downcast_ref::<crate::persistence::CasVersionConflictError>()
                    .is_some()
                {
                    self.resync_single_rule_from_db(&rule.symbol);
                }
                return Err(err);
            }
        }
        Ok(())
    }

    fn resync_single_rule_from_db(&self, symbol: &str) {
        let Some(ref store) = self.db else {
            return;
        };
        let Ok(rows) = store.load_rules_json() else {
            return;
        };
        for raw in rows {
            if let Ok(rule) = serde_json::from_str::<SymbolRoutingRule>(&raw) {
                if rule.symbol.eq_ignore_ascii_case(symbol) {
                    self.rules.write().insert(rule.symbol.clone(), rule);
                    return;
                }
            }
        }
        self.rules.write().remove(&symbol.to_uppercase());
    }

    /// Write-Through 持久化策略实例；若发生数据库 CAS 冲突，自动从权威持久层重读对齐本地内存实例版本。
    pub(super) fn persist_instance(&self, inst: &StrategyInstance) -> anyhow::Result<()> {
        if let Some(ref store) = self.db {
            let arch = serde_json::to_value(inst.archetype)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_else(|| format!("{:?}", inst.archetype));
            let json_str = serde_json::to_string(inst)?;
            if let Err(err) = store.upsert_instance_json(
                &inst.instance_id,
                &arch,
                chrono::Utc::now().timestamp_millis(),
                &json_str,
            ) {
                if err
                    .downcast_ref::<crate::persistence::CasVersionConflictError>()
                    .is_some()
                {
                    self.resync_single_instance_from_db(&inst.instance_id);
                }
                return Err(err);
            }
        }
        Ok(())
    }

    pub(super) fn resync_single_instance_from_db(&self, instance_id: &str) {
        let Some(ref store) = self.db else {
            return;
        };
        let Ok(rows) = store.load_instances_json() else {
            return;
        };
        for raw in rows {
            if let Ok(inst) = serde_json::from_str::<StrategyInstance>(&raw) {
                if inst.instance_id == instance_id {
                    self.instances.write().insert(inst.instance_id.clone(), inst);
                    return;
                }
            }
        }
        self.instances.write().remove(instance_id);
    }

    pub fn flush_all_to_db(&self) {
        let rules_snap: Vec<SymbolRoutingRule> = self.rules.read().values().cloned().collect();
        for r in &rules_snap {
            let _ = self.persist_rule(r);
        }
        let inst_snap: Vec<StrategyInstance> = self.instances.read().values().cloned().collect();
        for i in &inst_snap {
            let _ = self.persist_instance(i);
        }
    }

    /// 返回规范闭环账本只读/写入句柄。
    pub fn round_trip_ledger(&self) -> &arb_ledger::CanonicalRoundTripLedger {
        &self.round_trip_ledger
    }

    /// 获取当前样本外验证模型与成本版本注册表快照（供 `WorkerRuntimeConfigSync` 与管控面准入使用）。
    pub fn validation_store_snapshot(&self) -> arb_types::ValidationStore {
        self.validation_store.read().clone()
    }

    /// 原子替换样本外验证模型与成本版本注册表。
    pub fn replace_validation_store(&self, store: arb_types::ValidationStore) {
        *self.validation_store.write() = store;
    }

    /// 设置受控原始 L2 数据集根目录（供配置初始化与集成测试注入隔离目录）。
    pub fn set_raw_l2_datasets_root(&self, root: PathBuf) {
        *self.raw_l2_datasets_root.write() = root;
    }

    /// 获取已持久化校验通过的服务端 HMAC 签封私钥；初始化/解密/落盘失败时一律 Fail-Closed 报错。
    fn require_report_seal_key(&self) -> anyhow::Result<&[u8; 32]> {
        self.report_seal_key
            .as_ref()
            .as_ref()
            .map_err(|err| anyhow::anyhow!("Server seal key unavailable: {err}"))
    }

    /// 判断策略实例当前是否绑定了冷启动保守先验（`ConservativePublicPrior`）模型或成本表。
    pub(super) fn instance_bound_to_public_prior(&self, inst: &StrategyInstance) -> bool {
        let vs = self.validation_store.read();
        let model_prior = inst
            .approved_model_hash
            .as_deref()
            .and_then(|h| vs.get_model(h))
            .is_some_and(|m| m.cost_table_origin == arb_types::CostTableOrigin::ConservativePublicPrior);
        let cost_prior = inst
            .approved_cost_model_version
            .as_deref()
            .and_then(|v| vs.get_cost_table(v))
            .is_some_and(|t| t.origin() == arb_types::CostTableOrigin::ConservativePublicPrior);
        model_prior || cost_prior
    }

    /// 使用集群域隔离 HMAC-SHA256 权威签章方法为 K 线实盘准入封条签发全字段 `v2` 封条（同时要求本地报告封签密钥健康可用）。
    pub fn sign_kline_live_admission_seal(
        &self,
        instance_id: &str,
        mut seal: arb_types::KlineLiveAdmissionSeal,
    ) -> anyhow::Result<arb_types::KlineLiveAdmissionSeal> {
        let _ = self.require_report_seal_key()?;
        let secret = self.cluster_secret.read().clone();
        anyhow::ensure!(
            !secret.trim().is_empty() && !instance_id.trim().is_empty(),
            "Fail-Closed: empty cluster_secret or instance_id when signing KlineLiveAdmissionSeal"
        );
        seal.sign_hmac_sha256(instance_id, &secret);
        Ok(seal)
    }

    /// 校验 K 线实盘 OMS 实例的全字段 `v2` 常量时间 HMAC 准入封条、代码指纹、参数指纹、有效期、六关通过与阶段/名义金额硬约束。
    pub fn verify_instance_kline_live_seal(
        &self,
        inst: &StrategyInstance,
        now_ms: i64,
    ) -> Result<(), BilingualSealRejection> {
        let fail = |zh: &str, en: &str, fix_zh: &str, fix_en: &str| {
            Err((
                (zh.to_string(), en.to_string()),
                (fix_zh.to_string(), fix_en.to_string()),
            ))
        };
        let Some(ref seal) = inst.kline_live_seal else {
            return fail(
                "缺少服务端签封的 K 线实盘准入封条",
                "Missing server-sealed KlineLiveAdmissionSeal",
                "请通过「升级为实盘」重新生成准入封条",
                "Re-promote via 'Promote to Live' to mint a fresh seal",
            );
        };
        if self.require_report_seal_key().is_err() {
            return fail(
                "服务端封签私钥不可用（Fail-Closed）",
                "Server seal key unavailable (fail-closed)",
                "请检查控制面密钥状态",
                "Check control-plane seal key health",
            );
        }
        if inst.symbols.len() != 1 || inst.symbols[0].trim().is_empty() {
            return fail(
                "K 线实盘策略必须且只能绑定单一受控交易对",
                "Kline live strategy must bind to exactly one symbol",
                "请保持单币对与封条一致",
                "Keep a single symbol matching the admission seal",
            );
        }
        let expected_symbol = inst.symbols[0].trim();
        let expected_venue = {
            let primary_acc = inst
                .primary_account_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    inst.account_ids
                        .first()
                        .map(String::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                });
            let Some(acc_id) = primary_acc else {
                return fail(
                    "K 线实盘策略未绑定有效实盘执行子账户",
                    "Kline live strategy has no bound execution account",
                    "请绑定与准入封条一致的零提币实盘子账户",
                    "Bind a zero-withdrawal live subaccount matching the seal venue",
                );
            };
            if let Some(ref reg) = *self.account_registry.read() {
                let Some(acc) = reg.get(acc_id) else {
                    return fail(
                        "K 线实盘策略绑定的执行账户不存在",
                        "Bound execution account does not exist in AccountRegistry",
                        "请重新选择有效实盘子账户",
                        "Select a valid live subaccount",
                    );
                };
                if acc.environment == crate::accounts::AccountEnvironment::LocalPaper {
                    return fail(
                        "K 线实盘策略禁止绑定本地模拟盘账户",
                        "Kline live strategy cannot bind to LocalPaper account",
                        "请改绑正式网（Mainnet）实盘子账户",
                        "Bind a Mainnet subaccount",
                    );
                }
                if !acc.is_admitted_for_execution() {
                    return fail(
                        "绑定账户尚未通过在线密钥鉴权",
                        "Bound account credentials have not passed online verification",
                        "请先完成账户鉴权探测并确认 API Key 有效",
                        "Complete account credential probe and verify the API key is valid",
                    );
                }
                acc.exchange
            } else {
                match StrategyInstance::infer_exchange_from_account_id(acc_id) {
                    Some(ex) => ex,
                    None => {
                        return fail(
                            "无法确认执行子账户所属交易所（AccountRegistry 未挂载且账户标识不含明确交易所前缀）",
                            "Cannot confirm bound execution account venue without AccountRegistry or explicit venue prefix",
                            "请挂载 AccountRegistry 或绑定标准实盘子账户",
                            "Attach AccountRegistry or bind an explicit venue subaccount",
                        );
                    }
                }
            }
        };
        if inst.order_notional_usd < dec!(10)
            || inst.allocated_capital_usd < inst.order_notional_usd
            || inst.max_loss_usd <= Decimal::ZERO
        {
            return fail(
                "K 线实盘策略资金/风控参数越界（单笔需 ≥ $10、不超分配本金且必须启用单策略最大止损额）",
                "Kline live risk/cost bounds violated (order >= $10, <= capital, max_loss_usd > 0)",
                "请补齐单策略止损上限并确保单笔金额在封条额度内",
                "Configure positive max_loss_usd and valid order_notional_usd",
            );
        }
        let secret = self.cluster_secret.read().clone();
        if let Err(reason) = seal.verify_hmac_sha256(
            &inst.instance_id,
            &secret,
            expected_venue,
            expected_symbol,
            inst.order_notional_usd,
            now_ms,
        ) {
            if reason.contains("expired") {
                return fail(
                    "K 线实盘准入封条已过期",
                    "KlineLiveAdmissionSeal has expired",
                    "请重新运行 OOS 筛选并升级刷新封条",
                    "Re-run OOS screening and re-promote to refresh seal",
                );
            }
            return fail(
                "K 线实盘准入封条 HMAC 或全风控门禁验签失败",
                &format!("KlineLiveAdmissionSeal verification failed: {reason}"),
                "封条已被篡改、跨所/跨币对挪用、超额或未通过全部 6 关，请降级并重新升级",
                "Seal tampered, venue/symbol mismatched, out of bound, or <6 gates; demote and re-promote",
            );
        }
        if seal.oos_trades < MIN_KLINE_LIVE_PROMOTION_OOS_TRADES
            || seal.oos_net_return_pct <= Decimal::ZERO
        {
            return fail(
                "K 线实盘封条样本外交易笔数或净收益未达统计显著性硬门槛",
                "KlineLiveAdmissionSeal OOS trades or OOS net return below live threshold",
                "请完成真实 6 关样本外筛选（杜绝种子占位账本）后重新升级",
                "Run full 6-gate OOS screening with sufficient trades before promoting",
            );
        }
        if seal.kline_code_sha256 != arb_strategy::screening_lab::kline_screening_code_fingerprint() {
            return fail(
                "K 线策略源码指纹已变化，旧封条自动失效",
                "Kline strategy code fingerprint drifted; seal invalidated",
                "请重新通过「升级为实盘」校验最新代码并重签封条",
                "Re-promote after running screening on latest code",
            );
        }
        let Ok(cand) = serde_json::from_str::<arb_strategy::screening_lab::KlineStrategyCandidate>(
            &seal.candidate_json,
        ) else {
            return fail(
                "K 线实盘封条候选规格损坏",
                "Invalid candidate_json in KlineLiveAdmissionSeal",
                "请降级为模拟盘后重新升级",
                "Demote to paper and re-promote",
            );
        };
        if cand.compute_params_sha256() != seal.kline_params_sha256 {
            return fail(
                "K 线实盘封条参数指纹失配",
                "Kline params SHA-256 mismatch",
                "请降级为模拟盘后重新升级",
                "Demote to paper and re-promote",
            );
        }
        if inst.stage == InstanceLifecycleStage::CanaryLive
            && (!seal.passed_all_six || seal.gates_passed < 6 || inst.order_notional_usd > dec!(250))
        {
            return fail(
                "金丝雀实盘要求通过全部 6 关且单笔 ≤ $250",
                "CanaryLive requires all 6 gates passed and order notional <= $250",
                "请调整单笔金额 ≤ $250 或更换全 6 关过关策略",
                "Set order notional <= $250 or choose a 6-gate qualifying strategy",
            );
        }
        if inst.stage == InstanceLifecycleStage::ProductionLive
            && (!seal.passed_all_six || seal.gates_passed < 6)
        {
            return fail(
                "正式实盘要求通过全部 6 关初筛（含单笔集中度 ≤ 60%）",
                "ProductionLive requires all 6 OOS gates passed",
                "请保持在小额金丝雀阶段或选择 6 关全过策略",
                "Keep in CanaryLive or select a 6-gate strategy",
            );
        }
        let Some(cost_ver) = inst
            .approved_cost_model_version
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return fail(
                "K 线实盘策略未绑定经完整性核验的经验成本表版本",
                "Kline live strategy has no bound approved_cost_model_version",
                "请先采集或初始化有效经验成本表并重新升级实盘",
                "Harvest or bootstrap a valid EmpiricalCostTable and re-promote",
            );
        };
        let cost_table_opt = self.validation_store.read().get_cost_table(cost_ver).cloned();
        let Some(cost_tbl) = cost_table_opt else {
            return fail(
                "K 线实盘策略绑定的经验成本表版本不存在或已失效",
                "Bound approved_cost_model_version not found in ValidationStore",
                "请刷新有效经验成本表并重新升级实盘",
                "Refresh EmpiricalCostTable and re-promote",
            );
        };
        if cost_tbl.validate_integrity(now_ms).is_err()
            || self.verify_cost_table_provenance_seal(&cost_tbl).is_err()
        {
            return fail(
                "K 线实盘策略绑定的经验成本表已过期、已撤销或溯源验签失败",
                "Bound EmpiricalCostTable is expired, revoked, or failed provenance verification",
                "请采集最新经验成本表并重新升级实盘",
                "Harvest a fresh EmpiricalCostTable and re-promote",
            );
        }
        if cost_tbl.origin() == arb_types::CostTableOrigin::ConservativePublicPrior
            && (inst.stage == InstanceLifecycleStage::ProductionLive
                || inst.order_notional_usd > arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD)
        {
            return fail(
                "公开先验成本表仅允许小额金丝雀（CanaryLive ≤ $250），禁止用于大额或正式实盘",
                "ConservativePublicPrior cost table only permits CanaryLive <= $250",
                "请先从真实成交采集 LiveExecutionHarvest 成本表后再晋级",
                "Harvest a LiveExecutionHarvest cost table before scaling or promoting",
            );
        }
        Ok(())
    }

    /// 使用服务端 CSPRNG 私钥为验证报告计算 HMAC-SHA256 不可伪造封条（`hmac-sha256:<64-hex>`）。
    fn compute_report_seal_hmac(
        &self,
        report: &arb_types::VerifiableValidationReport,
    ) -> anyhow::Result<String> {
        let key = self.require_report_seal_key()?;
        let mut mac = HmacSha256::new_from_slice(key).expect("32-byte HMAC key");
        mac.update(report.seal_signing_payload().as_bytes());
        Ok(format!(
            "hmac-sha256:{}",
            hex::encode(mac.finalize().into_bytes())
        ))
    }

    /// 使用服务端 CSPRNG 私钥为服务端构建的 `EmpiricalCostTable` 计算 HMAC-SHA256 不可伪造封条。
    fn compute_cost_table_seal_hmac(
        &self,
        table: &arb_types::EmpiricalCostTable,
    ) -> anyhow::Result<String> {
        let key = self.require_report_seal_key()?;
        let mut mac = HmacSha256::new_from_slice(key).expect("32-byte HMAC key");
        mac.update(table.seal_signing_payload().as_bytes());
        Ok(format!(
            "hmac-sha256:{}",
            hex::encode(mac.finalize().into_bytes())
        ))
    }

    /// 独立复核 `EmpiricalCostTable` 的服务端溯源封条（常时间 HMAC 校验，杜绝手工注册低 P90 成本表驱动验证通过）。
    pub fn verify_cost_table_provenance_seal(
        &self,
        table: &arb_types::EmpiricalCostTable,
    ) -> anyhow::Result<()> {
        let key = self.require_report_seal_key()?;
        let prov = table.provenance.as_ref().ok_or_else(|| {
            anyhow::anyhow!(
                "EmpiricalCostTable '{}' lacks server provenance (unprovenanced manual cost tables are rejected)",
                table.version
            )
        })?;
        anyhow::ensure!(
            prov.source_execution_count > 0
                && prov.source_execution_ids_sha256.starts_with("sha256:")
                && prov.source_execution_ids_sha256.len() == 71,
            "EmpiricalCostTable '{}' has invalid provenance metadata",
            table.version
        );
        if prov.origin == arb_types::CostTableOrigin::ConservativePublicPrior {
            anyhow::ensure!(
                prov.conservative_multiplier >= arb_types::MIN_PUBLIC_PRIOR_MULTIPLIER,
                "ConservativePublicPrior '{}' multiplier {} below minimum {}",
                table.version,
                prov.conservative_multiplier,
                arb_types::MIN_PUBLIC_PRIOR_MULTIPLIER
            );
            anyhow::ensure!(
                table.valid_until_ms.saturating_sub(prov.harvested_at_ms)
                    <= arb_types::MAX_PUBLIC_PRIOR_TTL_MS,
                "ConservativePublicPrior '{}' TTL exceeds 7-day cap",
                table.version
            );
            for bkey in table.buckets.keys() {
                anyhow::ensure!(
                    bkey.bucket.bounds_usd().1 <= arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD,
                    "ConservativePublicPrior '{}' bucket {:?} exceeds Canary cap ${}",
                    table.version,
                    bkey.bucket,
                    arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD
                );
            }
        }
        let Some(hex_sig) = prov.server_seal_hmac.strip_prefix("hmac-sha256:") else {
            anyhow::bail!(
                "EmpiricalCostTable '{}' missing valid hmac-sha256 server seal",
                table.version
            );
        };
        let sig_bytes = hex::decode(hex_sig)
            .map_err(|_| anyhow::anyhow!("invalid hex in cost table server_seal_hmac"))?;
        let mut mac = HmacSha256::new_from_slice(key).expect("32-byte HMAC key");
        mac.update(table.seal_signing_payload().as_bytes());
        mac.verify_slice(&sig_bytes).map_err(|_| {
            anyhow::anyhow!(
                "EmpiricalCostTable '{}' failed constant-time server HMAC seal verification (forged or unharvested table)",
                table.version
            )
        })?;
        Ok(())
    }

    /// 独立复核验证报告的服务端 HMAC-SHA256 封条、数据集分片摘要、成本表哈希绑定与全部 T3 晋级硬门禁。
    pub fn verify_report_provenance_seal(
        &self,
        report: &arb_types::VerifiableValidationReport,
    ) -> anyhow::Result<()> {
        let vs = self.validation_store.read();
        self.verify_report_provenance_seal_against_store(report, &vs)
    }

    /// 校验证明 `RawL2` 来源于真实 WebSocket 多档采集流（拒绝自由文本及 synthetic/archive/kline/mock 标注）。
    fn validate_raw_l2_source_origin(source_origin: &str) -> anyhow::Result<()> {
        let trimmed = source_origin.trim();
        let lower = trimmed.to_ascii_lowercase();
        for banned in ["synthetic", "archive", "kline", "mock"] {
            anyhow::ensure!(
                !lower.contains(banned),
                "Fail-Closed: RawL2 source_origin '{}' must not contain '{}'",
                trimmed,
                banned
            );
        }
        let valid_prefix = trimmed
            .strip_prefix("live_ws_l2://")
            .is_some_and(|rest| rest.trim().len() >= 6 && rest.contains('/'));
        anyhow::ensure!(
            valid_prefix,
            "Fail-Closed: RawL2 source_origin '{}' must match 'live_ws_l2://<exchange>/<channel>'",
            trimmed
        );
        Ok(())
    }

    /// 结构级反 BBO 均分合成盘口检测：若某侧 3+ 档挂单量完全相等且相邻价差严格等距，判定为程序合成阶梯。
    fn is_uniform_bbo_subdivided_ladder(levels: &[arb_types::PriceLevel]) -> bool {
        if levels.len() < 3 {
            return false;
        }
        let eq_qty = levels.windows(2).all(|w| w[0].quantity == w[1].quantity);
        let eq_step = levels
            .windows(3)
            .all(|w| (w[0].price - w[1].price).abs() == (w[1].price - w[2].price).abs());
        eq_qty && eq_step
    }

    /// 计算单条 `RawL2` 配对 Tick 的服务端链式 HMAC-SHA256 封签（覆盖全部 L2 档位、顶层数量、全部辅助市场字段与双腿原始 WS 帧摘要）。
    fn compute_raw_l2_tick_chain_hmac(
        key: &[u8; 32],
        prev_chain_tag: &str,
        ds_name: &str,
        tick: &arb_strategy::backtest::HistoricalMarketTick,
        prov: &arb_strategy::backtest::RawL2TickProvenance,
    ) -> String {
        let mut mac = HmacSha256::new_from_slice(key).expect("32-byte HMAC key");
        let write_levels = |mac: &mut HmacSha256, tag: &[u8], lvls: &[arb_types::PriceLevel]| {
            mac.update(tag);
            mac.update((lvls.len() as u32).to_le_bytes().as_slice());
            for l in lvls {
                mac.update(l.price.normalize().to_string().as_bytes());
                mac.update(b":");
                mac.update(l.quantity.normalize().to_string().as_bytes());
                mac.update(b",");
            }
        };
        let write_leg = |mac: &mut HmacSha256, tag: &[u8], leg: &arb_strategy::backtest::RawL2LegProvenance| {
            mac.update(tag);
            mac.update(leg.ws_channel.trim().as_bytes());
            mac.update(b"|");
            mac.update(leg.exch_ts_ms.to_le_bytes().as_slice());
            mac.update(leg.recv_ts_us.to_le_bytes().as_slice());
            mac.update(leg.book_seq_id.to_le_bytes().as_slice());
            mac.update(leg.raw_frame_sha256.trim().as_bytes());
        };
        let write_opt_dec = |mac: &mut HmacSha256, tag: &[u8], val: Option<Decimal>| {
            mac.update(tag);
            if let Some(d) = val {
                mac.update(b"1:");
                mac.update(d.normalize().to_string().as_bytes());
            } else {
                mac.update(b"0");
            }
        };
        mac.update(b"arb_rawl2_tick_chain_v2:");
        mac.update(prev_chain_tag.as_bytes());
        mac.update(b"|ds:");
        mac.update(ds_name.as_bytes());
        mac.update(b"|sid:");
        mac.update(prov.capture_session_id.trim().as_bytes());
        mac.update(b"|ts:");
        mac.update(tick.timestamp_ms.to_le_bytes().as_slice());
        mac.update(b"|sym:");
        mac.update(tick.symbol.trim().to_ascii_uppercase().as_bytes());
        mac.update(b"|buy:");
        mac.update(tick.buy_exchange.as_str().as_bytes());
        mac.update(format!("{:?}", tick.buy_instrument).as_bytes());
        mac.update(b"|sell:");
        mac.update(tick.sell_exchange.as_str().as_bytes());
        mac.update(format!("{:?}", tick.sell_instrument).as_bytes());
        mac.update(b"|topqty:");
        mac.update(tick.buy_bid_qty.normalize().to_string().as_bytes());
        mac.update(b",");
        mac.update(tick.buy_ask_qty.normalize().to_string().as_bytes());
        mac.update(b",");
        mac.update(tick.sell_bid_qty.normalize().to_string().as_bytes());
        mac.update(b",");
        mac.update(tick.sell_ask_qty.normalize().to_string().as_bytes());
        mac.update(b"|fr:");
        mac.update(tick.funding_rate_bps.normalize().to_string().as_bytes());
        write_opt_dec(&mut mac, b"|bfr:", tick.buy_funding_rate_bps);
        mac.update(b"|nft:");
        if let Some(t) = tick.next_funding_time_ms {
            mac.update(b"1:");
            mac.update(t.to_le_bytes().as_slice());
        } else {
            mac.update(b"0");
        }
        write_opt_dec(&mut mac, b"|oi:", tick.open_interest_base);
        write_opt_dec(&mut mac, b"|hlop:", tick.hl_oracle_premium_bps);
        write_opt_dec(&mut mac, b"|hlis:", tick.hl_impact_spread_bps);
        write_opt_dec(&mut mac, b"|hlhf:", tick.hl_hourly_funding_bps);
        write_opt_dec(&mut mac, b"|tbn:", tick.taker_buy_notional_usd);
        write_opt_dec(&mut mac, b"|tsn:", tick.taker_sell_notional_usd);
        write_levels(&mut mac, b"|bb:", &tick.buy_bids_l2);
        write_levels(&mut mac, b"|ba:", &tick.buy_asks_l2);
        write_levels(&mut mac, b"|sb:", &tick.sell_bids_l2);
        write_levels(&mut mac, b"|sa:", &tick.sell_asks_l2);
        write_leg(&mut mac, b"|bleg:", &prov.buy_leg);
        write_leg(&mut mac, b"|sleg:", &prov.sell_leg);
        format!("hmac-sha256:{}", hex::encode(mac.finalize().into_bytes()))
    }

    /// 解析并校验交易所原始 WebSocket 多档 L2 JSON 帧与 `OrderBookSnapshot` 逐档价格/数量/序号完全一致。
    fn verify_raw_ws_depth_frame(frame: &CapturedLiveWsDepthFrame) -> anyhow::Result<String> {
        use std::str::FromStr;

        anyhow::ensure!(
            frame.snapshot.source == arb_types::FeedSource::LiveWs,
            "Fail-Closed: RawL2 capture requires FeedSource::LiveWs (got {:?})",
            frame.snapshot.source
        );
        anyhow::ensure!(
            frame.snapshot.sequence > 0 && frame.snapshot.timestamp_ms > 0,
            "Fail-Closed: RawL2 frame requires positive sequence and exchange timestamp"
        );
        anyhow::ensure!(
            frame.recv_ts_us >= frame.snapshot.timestamp_ms.saturating_mul(1_000),
            "Fail-Closed: RawL2 recv_ts_us precedes exchange timestamp_ms"
        );
        let ch_trim = frame.ws_channel.trim();
        let ch_lower = ch_trim.to_ascii_lowercase();
        anyhow::ensure!(
            !ch_trim.is_empty()
                && ["synthetic", "archive", "kline", "mock"]
                    .iter()
                    .all(|b| !ch_lower.contains(b)),
            "Fail-Closed: invalid RawL2 ws_channel '{}'",
            ch_trim
        );
        anyhow::ensure!(
            frame.snapshot.bids.len() >= 2 && frame.snapshot.asks.len() >= 2,
            "Fail-Closed: RawL2 snapshot requires >= 2 bid and >= 2 ask levels"
        );
        let val: serde_json::Value = serde_json::from_slice(&frame.raw_ws_payload)
            .map_err(|e| anyhow::anyhow!("Fail-Closed: invalid raw WS L2 JSON payload: {e}"))?;
        let book_obj = val
            .get("data")
            .and_then(|d| {
                if let Some(arr) = d.as_array() {
                    arr.first()
                } else {
                    Some(d)
                }
            })
            .unwrap_or(&val);
        let parse_levels = |key_a: &str, key_b: &str| -> anyhow::Result<Vec<arb_types::PriceLevel>> {
            let arr = book_obj
                .get(key_a)
                .or_else(|| book_obj.get(key_b))
                .and_then(|v| v.as_array())
                .ok_or_else(|| anyhow::anyhow!("Fail-Closed: raw WS frame missing '{key_a}'/'{key_b}' array"))?;
            let mut out = Vec::with_capacity(arr.len());
            for row in arr {
                let items = row
                    .as_array()
                    .ok_or_else(|| anyhow::anyhow!("Fail-Closed: raw WS level must be JSON array"))?;
                anyhow::ensure!(items.len() >= 2, "Fail-Closed: raw WS level needs [price, qty]");
                let parse_dec = |v: &serde_json::Value| -> anyhow::Result<Decimal> {
                    if let Some(s) = v.as_str() {
                        Decimal::from_str(s.trim()).map_err(|e| anyhow::anyhow!("bad decimal '{s}': {e}"))
                    } else if let Some(n) = v.as_f64() {
                        Decimal::from_f64_retain(n).ok_or_else(|| anyhow::anyhow!("bad float decimal"))
                    } else {
                        anyhow::bail!("raw WS price/qty must be string or number")
                    }
                };
                out.push(arb_types::PriceLevel::new(parse_dec(&items[0])?, parse_dec(&items[1])?));
            }
            Ok(out)
        };
        let wire_bids = parse_levels("bids", "b")?;
        let wire_asks = parse_levels("asks", "a")?;
        anyhow::ensure!(
            wire_bids == frame.snapshot.bids && wire_asks == frame.snapshot.asks,
            "Fail-Closed: raw WS L2 frame levels mismatch OrderBookSnapshot"
        );
        let wire_seq = book_obj
            .get("lastUpdateId")
            .or_else(|| book_obj.get("u"))
            .or_else(|| book_obj.get("seqId"))
            .or_else(|| book_obj.get("seq"))
            .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok())));
        anyhow::ensure!(
            wire_seq == Some(frame.snapshot.sequence),
            "Fail-Closed: raw WS L2 frame sequence ({:?}) mismatches snapshot.sequence ({})",
            wire_seq,
            frame.snapshot.sequence
        );
        Ok(arb_types::compute_sha256_digest(
            b"arb_raw_ws_l2_frame_v1:",
            &[&frame.raw_ws_payload],
        ))
    }

    /// 服务端采集入库入口：逐帧校验真实 WebSocket 原始多档 L2 载荷并写入带链式 HMAC 溯源的受控数据集。
    pub fn ingest_live_ws_raw_l2_dataset(
        &self,
        ds_name: &str,
        capture_session_id: &str,
        source_origin: &str,
        paired_frames: &[(CapturedLiveWsDepthFrame, CapturedLiveWsDepthFrame)],
        now_ms: i64,
    ) -> anyhow::Result<ControlledDatasetMeta> {
        anyhow::ensure!(
            !ds_name.is_empty()
                && !ds_name.contains('/')
                && !ds_name.contains('\\')
                && !ds_name.contains("..")
                && !ds_name.contains('\0'),
            "dataset_name must be a safe single-segment directory name"
        );
        let sid = capture_session_id.trim();
        anyhow::ensure!(!sid.is_empty(), "capture_session_id must be non-empty");
        Self::validate_raw_l2_source_origin(source_origin)?;
        anyhow::ensure!(!paired_frames.is_empty(), "paired_frames must be non-empty");
        let key = self.require_report_seal_key()?;

        let root_path = self.raw_l2_datasets_root.read().clone();
        std::fs::create_dir_all(&root_path)?;
        let ds_dir = root_path.join(ds_name);
        std::fs::create_dir_all(&ds_dir)?;

        let mut prev_seq: HashMap<(ExchangeId, InstrumentType, String), (u64, i64)> = HashMap::new();
        let mut chain_tag = format!("arb_rawl2_chain_v1:{ds_name}:{sid}");
        let mut jsonl = String::with_capacity(paired_frames.len() * 512);

        for (buy_f, sell_f) in paired_frames {
            let buy_sha = Self::verify_raw_ws_depth_frame(buy_f)?;
            let sell_sha = Self::verify_raw_ws_depth_frame(sell_f)?;
            for f in [buy_f, sell_f] {
                let k = (
                    f.snapshot.exchange,
                    f.snapshot.instrument,
                    f.snapshot.symbol.trim().to_ascii_uppercase(),
                );
                if let Some((last_seq, last_ts)) = prev_seq.get(&k).copied() {
                    anyhow::ensure!(
                        f.snapshot.sequence > last_seq && f.snapshot.timestamp_ms >= last_ts,
                        "Fail-Closed: non-monotonic RawL2 sequence/timestamp for {:?}",
                        k
                    );
                }
                prev_seq.insert(k, (f.snapshot.sequence, f.snapshot.timestamp_ms));
            }
            let (Some(buy_b0), Some(buy_a0), Some(sell_b0), Some(sell_a0)) = (
                buy_f.snapshot.bids.first(),
                buy_f.snapshot.asks.first(),
                sell_f.snapshot.bids.first(),
                sell_f.snapshot.asks.first(),
            ) else {
                anyhow::bail!("Fail-Closed: empty book side during RawL2 capture");
            };
            let mut tick = arb_strategy::backtest::HistoricalMarketTick {
                timestamp_ms: buy_f.snapshot.timestamp_ms.max(sell_f.snapshot.timestamp_ms),
                symbol: buy_f.snapshot.symbol.trim().to_ascii_uppercase(),
                buy_exchange: buy_f.snapshot.exchange,
                buy_instrument: buy_f.snapshot.instrument,
                buy_bid: buy_b0.price,
                buy_ask: buy_a0.price,
                buy_bid_qty: buy_b0.quantity,
                buy_ask_qty: buy_a0.quantity,
                sell_exchange: sell_f.snapshot.exchange,
                sell_instrument: sell_f.snapshot.instrument,
                sell_bid: sell_b0.price,
                sell_ask: sell_a0.price,
                sell_bid_qty: sell_b0.quantity,
                sell_ask_qty: sell_a0.quantity,
                buy_bids_l2: buy_f.snapshot.bids.clone(),
                buy_asks_l2: buy_f.snapshot.asks.clone(),
                sell_bids_l2: sell_f.snapshot.bids.clone(),
                sell_asks_l2: sell_f.snapshot.asks.clone(),
                synthetic_l2: false,
                raw_l2_provenance: None,
                ..Default::default()
            };
            let mut prov = arb_strategy::backtest::RawL2TickProvenance {
                capture_session_id: sid.to_string(),
                buy_leg: arb_strategy::backtest::RawL2LegProvenance {
                    ws_channel: buy_f.ws_channel.trim().to_string(),
                    exch_ts_ms: buy_f.snapshot.timestamp_ms,
                    recv_ts_us: buy_f.recv_ts_us,
                    book_seq_id: buy_f.snapshot.sequence,
                    raw_frame_sha256: buy_sha,
                },
                sell_leg: arb_strategy::backtest::RawL2LegProvenance {
                    ws_channel: sell_f.ws_channel.trim().to_string(),
                    exch_ts_ms: sell_f.snapshot.timestamp_ms,
                    recv_ts_us: sell_f.recv_ts_us,
                    book_seq_id: sell_f.snapshot.sequence,
                    raw_frame_sha256: sell_sha,
                },
                capture_chain_hmac: String::new(),
            };
            let hmac = Self::compute_raw_l2_tick_chain_hmac(key, &chain_tag, ds_name, &tick, &prov);
            prov.capture_chain_hmac = hmac.clone();
            chain_tag = hmac;
            tick.raw_l2_provenance = Some(prov);
            jsonl.push_str(&serde_json::to_string(&tick)?);
            jsonl.push('\n');
        }

        std::fs::write(ds_dir.join("part-000.jsonl"), jsonl)?;
        self.seal_controlled_dataset_manifest(
            ds_name,
            arb_types::DataFidelity::RawL2,
            source_origin,
            now_ms,
        )
    }

    /// 使用控制面服务端 HMAC-SHA256 封签受控数据集的 `dataset_meta.json`（先逐分片校验并固化 manifest 与链式 HMAC 哈希）。
    pub fn seal_controlled_dataset_manifest(
        &self,
        ds_name: &str,
        data_fidelity: arb_types::DataFidelity,
        source_origin: &str,
        now_ms: i64,
    ) -> anyhow::Result<ControlledDatasetMeta> {
        let source_trimmed = source_origin.trim();
        anyhow::ensure!(!source_trimmed.is_empty(), "source_origin must be non-empty");
        if data_fidelity == arb_types::DataFidelity::RawL2 {
            Self::validate_raw_l2_source_origin(source_trimmed)?;
        }
        let key = self.require_report_seal_key()?;
        let (_shards, dataset_manifest_sha256, _total_ticks, canonical_dir, chain_opt) =
            self.scan_controlled_dataset_shards(ds_name, data_fidelity, |_| {})?;
        let (capture_session_id, final_capture_chain_hmac) = match chain_opt {
            Some((sid, hmac)) => (Some(sid), Some(hmac)),
            None => (None, None),
        };
        let mut meta = ControlledDatasetMeta {
            dataset_name: ds_name.to_string(),
            data_fidelity,
            source_origin: source_trimmed.to_string(),
            dataset_manifest_sha256,
            sealed_at_ms: now_ms,
            capture_session_id,
            final_capture_chain_hmac,
            server_seal_hmac: String::new(),
        };
        let mut mac = HmacSha256::new_from_slice(key).expect("32-byte HMAC key");
        mac.update(meta.seal_signing_payload().as_bytes());
        meta.server_seal_hmac = format!("hmac-sha256:{}", hex::encode(mac.finalize().into_bytes()));
        let meta_path = canonical_dir.join("dataset_meta.json");
        std::fs::write(&meta_path, serde_json::to_vec_pretty(&meta)?)?;
        Ok(meta)
    }

    /// 仅读取受控数据集分片中出现的去重交易对集合（供金丝雀校准预检阶段校验独占性，不修改任何状态）。
    pub fn peek_controlled_dataset_symbols(&self, ds_name: &str) -> anyhow::Result<Vec<String>> {
        let root_path = self.raw_l2_datasets_root.read().clone();
        let canonical_dir = root_path.join(ds_name).canonicalize()?;
        let canonical_root = root_path.canonicalize()?;
        anyhow::ensure!(
            canonical_dir.starts_with(&canonical_root),
            "Fail-Closed: dataset path traversal rejected for '{ds_name}'"
        );
        let mut symbols = HashSet::new();
        let mut files: Vec<_> = std::fs::read_dir(&canonical_dir)?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("jsonl"))
            .collect();
        files.sort();
        for path in files {
            let file = std::fs::File::open(&path)?;
            let reader = std::io::BufReader::new(file);
            for line in std::io::BufRead::lines(reader) {
                let raw = line?;
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) {
                    if let Some(sym) = val.get("symbol").and_then(|v| v.as_str()) {
                        let up = sym.trim().to_ascii_uppercase();
                        if !up.is_empty() {
                            symbols.insert(up);
                        }
                    }
                }
            }
        }
        let mut out: Vec<String> = symbols.into_iter().collect();
        out.sort();
        Ok(out)
    }

    fn verify_dataset_meta_seal(
        &self,
        ds_name: &str,
        meta: &ControlledDatasetMeta,
    ) -> anyhow::Result<()> {
        let key = self.require_report_seal_key()?;
        anyhow::ensure!(
            meta.dataset_name == ds_name,
            "dataset_meta.json dataset_name '{}' mismatches directory '{}'",
            meta.dataset_name,
            ds_name
        );
        anyhow::ensure!(
            !meta.source_origin.trim().is_empty(),
            "dataset_meta.json missing source_origin for '{}'",
            ds_name
        );
        if meta.data_fidelity == arb_types::DataFidelity::RawL2 {
            Self::validate_raw_l2_source_origin(&meta.source_origin)?;
            anyhow::ensure!(
                meta.capture_session_id
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                    && meta
                        .final_capture_chain_hmac
                        .as_deref()
                        .is_some_and(|h| h.starts_with("hmac-sha256:") && h.len() == 76),
                "Fail-Closed: RawL2 dataset_meta.json missing capture_session_id or final_capture_chain_hmac in '{}'",
                ds_name
            );
        }
        anyhow::ensure!(
            arb_types::is_valid_sha256_digest(&meta.dataset_manifest_sha256),
            "dataset_meta.json invalid dataset_manifest_sha256 for '{}'",
            ds_name
        );
        let Some(hex_sig) = meta.server_seal_hmac.strip_prefix("hmac-sha256:") else {
            anyhow::bail!(
                "Fail-Closed: dataset_meta.json missing hmac-sha256 server seal in '{}'",
                ds_name
            );
        };
        let sig_bytes = hex::decode(hex_sig)
            .map_err(|_| anyhow::anyhow!("invalid hex in dataset_meta.json server_seal_hmac"))?;
        let mut mac = HmacSha256::new_from_slice(key).expect("32-byte HMAC key");
        mac.update(meta.seal_signing_payload().as_bytes());
        mac.verify_slice(&sig_bytes).map_err(|_| {
            anyhow::anyhow!(
                "Fail-Closed: dataset_meta.json failed server HMAC verification in '{}'",
                ds_name
            )
        })?;
        Ok(())
    }

    fn scan_controlled_dataset_shards<F>(
        &self,
        ds_name: &str,
        data_fidelity: arb_types::DataFidelity,
        mut on_tick: F,
    ) -> anyhow::Result<ScannedDatasetShards>
    where
        F: FnMut(arb_strategy::backtest::HistoricalMarketTick),
    {
        use std::io::{BufRead, BufReader, Read};

        struct Sha256Reader<R: Read> {
            inner: R,
            hasher: Sha256,
            byte_len: u64,
        }

        impl<R: Read> Read for Sha256Reader<R> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                let n = self.inner.read(buf)?;
                if n > 0 {
                    self.hasher.update(&buf[..n]);
                    self.byte_len = self.byte_len.saturating_add(n as u64);
                }
                Ok(n)
            }
        }

        anyhow::ensure!(
            !ds_name.is_empty()
                && !ds_name.contains('/')
                && !ds_name.contains('\\')
                && !ds_name.contains("..")
                && !ds_name.contains('\0'),
            "dataset_name must be a safe single-segment directory name"
        );
        let root_path = self.raw_l2_datasets_root.read().clone();
        let canonical_root = std::fs::canonicalize(&root_path).map_err(|e| {
            anyhow::anyhow!(
                "raw_l2_datasets_root '{}' unavailable: {}",
                root_path.display(),
                e
            )
        })?;
        let candidate_dir = canonical_root.join(ds_name);
        let canonical_dir = std::fs::canonicalize(&candidate_dir).map_err(|e| {
            anyhow::anyhow!(
                "dataset directory '{}' unavailable under controlled root: {}",
                ds_name,
                e
            )
        })?;
        anyhow::ensure!(
            canonical_dir.starts_with(&canonical_root) && canonical_dir.is_dir(),
            "dataset path escapes controlled raw_l2_datasets_root"
        );

        let mut shard_paths: Vec<PathBuf> = std::fs::read_dir(&canonical_dir)?
            .filter_map(|e| e.ok().map(|de| de.path()))
            .filter(|p| {
                if !p.is_file() {
                    return false;
                }
                let name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
                name.to_ascii_lowercase().ends_with(".jsonl")
                    || name.to_ascii_lowercase().ends_with(".jsonl.gz")
            })
            .collect();
        shard_paths.sort();
        anyhow::ensure!(
            !shard_paths.is_empty(),
            "dataset '{}' contains zero *.jsonl / *.jsonl.gz shards",
            ds_name
        );

        let mut dataset_shards = Vec::with_capacity(shard_paths.len());
        let mut total_ticks = 0u64;
        let mut total_dataset_bytes = 0u64;
        let mut manifest_hasher = Sha256::new();
        manifest_hasher.update(b"arb_dataset_manifest_v1:");
        let mut line_buf = String::with_capacity(4096);
        let mut chain_session_id: Option<String> = None;
        let mut running_chain_tag: Option<String> = None;
        let mut prev_leg_seq: HashMap<(ExchangeId, InstrumentType, String), (u64, i64)> =
            HashMap::new();
        let seal_key_for_raw_l2 = if data_fidelity == arb_types::DataFidelity::RawL2 {
            Some(*self.require_report_seal_key()?)
        } else {
            None
        };

        for shard_path in &shard_paths {
            let file_name = shard_path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or_default()
                .to_string();
            let meta = std::fs::metadata(shard_path)?;
            total_dataset_bytes = total_dataset_bytes.saturating_add(meta.len());
            anyhow::ensure!(
                total_dataset_bytes <= MAX_VALIDATION_DATASET_BYTES,
                "dataset '{}' exceeds maximum size cap ({} bytes > {} bytes)",
                ds_name,
                total_dataset_bytes,
                MAX_VALIDATION_DATASET_BYTES
            );

            let file = std::fs::File::open(shard_path)?;
            let mut sha_reader = Sha256Reader {
                inner: file,
                hasher: Sha256::new(),
                byte_len: 0,
            };
            let is_gz = file_name.to_ascii_lowercase().ends_with(".gz");
            let mut reader: Box<dyn BufRead> = if is_gz {
                Box::new(BufReader::with_capacity(
                    256 * 1024,
                    flate2::read::GzDecoder::new(&mut sha_reader),
                ))
            } else {
                Box::new(BufReader::with_capacity(256 * 1024, &mut sha_reader))
            };

            let mut tick_count = 0u64;
            let mut min_ts = i64::MAX;
            let mut max_ts = i64::MIN;
            let mut line_no = 0usize;
            loop {
                line_buf.clear();
                let n = reader.read_line(&mut line_buf).map_err(|e| {
                    anyhow::anyhow!("failed to stream shard '{}': {}", file_name, e)
                })?;
                if n == 0 {
                    break;
                }
                line_no += 1;
                let trimmed = line_buf.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let mut tick: arb_strategy::backtest::HistoricalMarketTick =
                    serde_json::from_str(trimmed).map_err(|e| {
                        anyhow::anyhow!(
                            "failed to parse tick in '{}:{}': {}",
                            file_name,
                            line_no,
                            e
                        )
                    })?;
                if data_fidelity == arb_types::DataFidelity::RawL2 {
                    anyhow::ensure!(
                        !tick.synthetic_l2,
                        "Fail-Closed: shard '{}:{}' rejected because synthetic_l2=true is forbidden for RawL2",
                        file_name,
                        line_no
                    );
                    let side_ok = |levels: &[arb_types::PriceLevel], top_px: Decimal, is_bid: bool| {
                        if levels.len() < 2 {
                            return false;
                        }
                        if levels[0].price != top_px {
                            return false;
                        }
                        if !levels
                            .iter()
                            .all(|l| l.price > Decimal::ZERO && l.quantity > Decimal::ZERO)
                        {
                            return false;
                        }
                        levels.windows(2).all(|w| {
                            if is_bid {
                                w[1].price < w[0].price
                            } else {
                                w[1].price > w[0].price
                            }
                        })
                    };
                    let valid_l2 = tick.buy_bid > Decimal::ZERO
                        && tick.buy_ask > tick.buy_bid
                        && tick.sell_bid > Decimal::ZERO
                        && tick.sell_ask > tick.sell_bid
                        && side_ok(&tick.buy_bids_l2, tick.buy_bid, true)
                        && side_ok(&tick.buy_asks_l2, tick.buy_ask, false)
                        && side_ok(&tick.sell_bids_l2, tick.sell_bid, true)
                        && side_ok(&tick.sell_asks_l2, tick.sell_ask, false);
                    anyhow::ensure!(
                        valid_l2,
                        "shard '{}:{}' fails strict multi-level depth check (buy_bids={}, buy_asks={}, sell_bids={}, sell_asks={})",
                        file_name,
                        line_no,
                        tick.buy_bids_l2.len(),
                        tick.buy_asks_l2.len(),
                        tick.sell_bids_l2.len(),
                        tick.sell_asks_l2.len()
                    );
                    let all_uniform = Self::is_uniform_bbo_subdivided_ladder(&tick.buy_bids_l2)
                        && Self::is_uniform_bbo_subdivided_ladder(&tick.buy_asks_l2)
                        && Self::is_uniform_bbo_subdivided_ladder(&tick.sell_bids_l2)
                        && Self::is_uniform_bbo_subdivided_ladder(&tick.sell_asks_l2);
                    anyhow::ensure!(
                        !all_uniform,
                        "shard '{}:{}' rejected: detected uniform BBO-subdivided synthetic L2 ladder",
                        file_name,
                        line_no
                    );
                    let prov = tick.raw_l2_provenance.as_ref().ok_or_else(|| {
                        anyhow::anyhow!(
                            "Fail-Closed: shard '{}:{}' missing per-tick raw_l2_provenance",
                            file_name,
                            line_no
                        )
                    })?;
                    anyhow::ensure!(
                        tick.buy_bid_qty == tick.buy_bids_l2[0].quantity
                            && tick.buy_ask_qty == tick.buy_asks_l2[0].quantity
                            && tick.sell_bid_qty == tick.sell_bids_l2[0].quantity
                            && tick.sell_ask_qty == tick.sell_asks_l2[0].quantity,
                        "Fail-Closed: shard '{}:{}' top-level BBO quantity mismatches L2 level-0 quantity",
                        file_name,
                        line_no
                    );
                    let sid = prov.capture_session_id.trim();
                    anyhow::ensure!(
                        !sid.is_empty(),
                        "Fail-Closed: shard '{}:{}' missing capture_session_id",
                        file_name,
                        line_no
                    );
                    if let Some(ref existing_sid) = chain_session_id {
                        anyhow::ensure!(
                            existing_sid == sid,
                            "Fail-Closed: shard '{}:{}' capture_session_id mismatch",
                            file_name,
                            line_no
                        );
                    } else {
                        chain_session_id = Some(sid.to_string());
                        running_chain_tag = Some(format!("arb_rawl2_chain_v1:{ds_name}:{sid}"));
                    }
                    let leg_ok = |leg: &arb_strategy::backtest::RawL2LegProvenance| -> bool {
                        let ch_l = leg.ws_channel.trim().to_ascii_lowercase();
                        !ch_l.is_empty()
                            && ["synthetic", "archive", "kline", "mock"]
                                .iter()
                                .all(|b| !ch_l.contains(b))
                            && leg.exch_ts_ms > 0
                            && leg.recv_ts_us >= leg.exch_ts_ms.saturating_mul(1_000)
                            && leg.book_seq_id > 0
                            && arb_types::is_valid_sha256_digest(&leg.raw_frame_sha256)
                    };
                    anyhow::ensure!(
                        leg_ok(&prov.buy_leg) && leg_ok(&prov.sell_leg),
                        "Fail-Closed: shard '{}:{}' invalid per-leg RawL2 provenance metadata",
                        file_name,
                        line_no
                    );
                    for (ex, inst, leg) in [
                        (tick.buy_exchange, tick.buy_instrument, &prov.buy_leg),
                        (tick.sell_exchange, tick.sell_instrument, &prov.sell_leg),
                    ] {
                        let lk = (ex, inst, tick.symbol.trim().to_ascii_uppercase());
                        if let Some((last_seq, last_ts)) = prev_leg_seq.get(&lk).copied() {
                            anyhow::ensure!(
                                leg.book_seq_id > last_seq && leg.exch_ts_ms >= last_ts,
                                "Fail-Closed: shard '{}:{}' non-monotonic RawL2 leg sequence/timestamp for {:?}",
                                file_name,
                                line_no,
                                lk
                            );
                        }
                        prev_leg_seq.insert(lk, (leg.book_seq_id, leg.exch_ts_ms));
                    }
                    let key = seal_key_for_raw_l2.as_ref().expect("raw_l2 key verified");
                    let expected_hmac = Self::compute_raw_l2_tick_chain_hmac(
                        key,
                        running_chain_tag.as_deref().unwrap_or(""),
                        ds_name,
                        &tick,
                        prov,
                    );
                    let Some(got_hex) = prov.capture_chain_hmac.strip_prefix("hmac-sha256:") else {
                        anyhow::bail!(
                            "Fail-Closed: shard '{}:{}' missing hmac-sha256 capture_chain_hmac",
                            file_name,
                            line_no
                        );
                    };
                    let exp_hex = expected_hmac
                        .strip_prefix("hmac-sha256:")
                        .expect("prefix guaranteed");
                    let (Ok(got_bytes), Ok(exp_bytes)) = (hex::decode(got_hex), hex::decode(exp_hex)) else {
                        anyhow::bail!(
                            "Fail-Closed: shard '{}:{}' invalid hex capture_chain_hmac",
                            file_name,
                            line_no
                        );
                    };
                    anyhow::ensure!(
                        got_bytes.len() == exp_bytes.len()
                            && got_bytes.iter().zip(exp_bytes.iter()).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0,
                        "Fail-Closed: shard '{}:{}' failed RawL2 capture_chain_hmac verification",
                        file_name,
                        line_no
                    );
                    running_chain_tag = Some(expected_hmac);
                }
                tick.symbol.shrink_to_fit();
                tick.buy_bids_l2.shrink_to_fit();
                tick.buy_asks_l2.shrink_to_fit();
                tick.sell_bids_l2.shrink_to_fit();
                tick.sell_asks_l2.shrink_to_fit();

                min_ts = min_ts.min(tick.timestamp_ms);
                max_ts = max_ts.max(tick.timestamp_ms);
                tick_count += 1;
                total_ticks += 1;
                anyhow::ensure!(
                    total_ticks <= MAX_VALIDATION_TICKS as u64,
                    "dataset '{}' exceeds maximum tick cap ({})",
                    ds_name,
                    MAX_VALIDATION_TICKS
                );
                on_tick(tick);
            }
            drop(reader);
            // 确保文件末尾余留字节全部纳入 SHA-256（如 gzip footer）。
            let mut drain = [0u8; 4096];
            while sha_reader.read(&mut drain)? > 0 {}
            anyhow::ensure!(
                tick_count > 0,
                "shard '{}' contains zero ticks",
                file_name
            );
            let shard_sha = format!("sha256:{}", hex::encode(sha_reader.hasher.finalize()));
            manifest_hasher.update(file_name.as_bytes());
            manifest_hasher.update(b":");
            manifest_hasher.update(shard_sha.as_bytes());
            manifest_hasher.update(b"\n");
            dataset_shards.push(arb_types::DatasetShardDigest {
                file_name,
                byte_len: sha_reader.byte_len,
                sha256: shard_sha,
                tick_count,
                min_ts_ms: min_ts,
                max_ts_ms: max_ts,
            });
        }

        let dataset_manifest_sha256 =
            format!("sha256:{}", hex::encode(manifest_hasher.finalize()));
        let chain_out = match (chain_session_id, running_chain_tag) {
            (Some(sid), Some(hmac)) => Some((sid, hmac)),
            _ => None,
        };
        Ok((
            dataset_shards,
            dataset_manifest_sha256,
            total_ticks,
            canonical_dir,
            chain_out,
        ))
    }

    /// 流式读取受控 `raw_l2_datasets_root/<ds_name>` 下的原始多档 L2 JSONL(.gz) 分片；
    /// 缺失或伪造 `dataset_meta.json` 封条及逐 Tick 链式 HMAC 一律 Fail-Closed 拒绝。
    fn stream_controlled_dataset_ticks<F>(
        &self,
        ds_name: &str,
        on_tick: F,
    ) -> anyhow::Result<StreamedDatasetProvenance>
    where
        F: FnMut(arb_strategy::backtest::HistoricalMarketTick),
    {
        let root_path = self.raw_l2_datasets_root.read().clone();
        let canonical_root = std::fs::canonicalize(&root_path).map_err(|e| {
            anyhow::anyhow!(
                "raw_l2_datasets_root '{}' unavailable: {}",
                root_path.display(),
                e
            )
        })?;
        let canonical_dir = std::fs::canonicalize(canonical_root.join(ds_name)).map_err(|e| {
            anyhow::anyhow!(
                "dataset directory '{}' unavailable under controlled root: {}",
                ds_name,
                e
            )
        })?;
        anyhow::ensure!(
            canonical_dir.starts_with(&canonical_root) && canonical_dir.is_dir(),
            "dataset path escapes controlled raw_l2_datasets_root"
        );
        let meta_path = canonical_dir.join("dataset_meta.json");
        anyhow::ensure!(
            meta_path.is_file(),
            "Fail-Closed: missing sealed dataset_meta.json in dataset '{}'",
            ds_name
        );
        let meta_bytes = std::fs::read(&meta_path)?;
        let meta: ControlledDatasetMeta = serde_json::from_slice(&meta_bytes)
            .map_err(|e| anyhow::anyhow!("invalid dataset_meta.json in '{}': {}", ds_name, e))?;
        self.verify_dataset_meta_seal(ds_name, &meta)?;

        let (dataset_shards, dataset_manifest_sha256, total_ticks, _, chain_opt) =
            self.scan_controlled_dataset_shards(ds_name, meta.data_fidelity, on_tick)?;
        anyhow::ensure!(
            dataset_manifest_sha256 == meta.dataset_manifest_sha256,
            "Fail-Closed: dataset '{}' shard manifest mismatch against sealed dataset_meta.json",
            ds_name
        );
        let final_chain_hmac = if meta.data_fidelity == arb_types::DataFidelity::RawL2 {
            let (sid, hmac) = chain_opt.ok_or_else(|| {
                anyhow::anyhow!(
                    "Fail-Closed: RawL2 dataset '{}' missing verified capture chain",
                    ds_name
                )
            })?;
            anyhow::ensure!(
                meta.capture_session_id.as_deref() == Some(sid.as_str())
                    && meta.final_capture_chain_hmac.as_deref() == Some(hmac.as_str()),
                "Fail-Closed: RawL2 dataset '{}' capture chain mismatch against sealed dataset_meta.json",
                ds_name
            );
            Some(hmac)
        } else {
            None
        };
        Ok((
            meta.data_fidelity,
            dataset_shards,
            dataset_manifest_sha256,
            total_ticks,
            final_chain_hmac,
        ))
    }

    /// 从受控 `raw_l2_datasets_root/<ds_name>` 安全加载并校验全部原始多档 L2 / 交易所归档 JSONL(.gz) 分片。
    fn load_controlled_raw_l2_dataset(
        &self,
        ds_name: &str,
    ) -> anyhow::Result<(
        arb_types::DataFidelity,
        Vec<arb_types::DatasetShardDigest>,
        String,
        Vec<arb_strategy::backtest::HistoricalMarketTick>,
    )> {
        let mut all_ticks: Vec<arb_strategy::backtest::HistoricalMarketTick> = Vec::new();
        let (data_fidelity, dataset_shards, dataset_manifest_sha256, _total_ticks, _chain_hmac) =
            self.stream_controlled_dataset_ticks(ds_name, |tick| {
                all_ticks.push(tick);
            })?;
        all_ticks.sort_by_key(|t| t.timestamp_ms);
        all_ticks.shrink_to_fit();
        Ok((data_fidelity, dataset_shards, dataset_manifest_sha256, all_ticks))
    }

    /// 从 `<raw_l2_datasets_root>/../orderbook_l2/sealed_orderbook_l2_*.parquet` 自动签封冷启动保守先验成本表。
    /// 仅在 `raw_l2_datasets_root` 目录名为 `validation_datasets` 时启用，避免隔离单测目录被意外兜底。
    pub fn bootstrap_public_prior_from_sealed_orderbook_l2_lake(
        &self,
        sys_cfg: &arb_config::SystemConfig,
        now_ms: i64,
    ) -> anyhow::Result<arb_types::EmpiricalCostTable> {
        let root_path = self.raw_l2_datasets_root.read().clone();
        let is_standard_lake = root_path
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|name| name == "validation_datasets");
        anyhow::ensure!(
            is_standard_lake,
            "orderbook_l2 auto-bootstrap skipped for non-standard datasets root '{}'",
            root_path.display()
        );
        let lake_ob_dir = root_path
            .parent()
            .map(|p| p.join("orderbook_l2"))
            .ok_or_else(|| anyhow::anyhow!("validation_datasets has no parent directory"))?;
        anyhow::ensure!(
            lake_ob_dir.is_dir(),
            "orderbook_l2 directory '{}' does not exist",
            lake_ob_dir.display()
        );

        let mut files: Vec<PathBuf> = std::fs::read_dir(&lake_ob_dir)?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| {
                p.is_file()
                    && p.file_name()
                        .and_then(|s| s.to_str())
                        .is_some_and(|n| {
                            n.starts_with("sealed_orderbook_l2_") && n.ends_with(".parquet")
                        })
            })
            .collect();
        files.sort_by(|a, b| b.file_name().cmp(&a.file_name()));
        anyhow::ensure!(
            !files.is_empty(),
            "no sealed_orderbook_l2_*.parquet shards found in '{}'",
            lake_ob_dir.display()
        );

        let seal_key = self.require_report_seal_key()?;
        let mult = arb_types::MIN_PUBLIC_PRIOR_MULTIPLIER;
        let canary_buckets = [
            (arb_types::NotionalBucket::Micro25, dec!(50)),
            (arb_types::NotionalBucket::Small100, dec!(250)),
        ];
        let mut prev_bbo: HashMap<(ExchangeId, String, InstrumentType), (i64, Decimal, Decimal)> =
            HashMap::new();
        let mut core_bn_perp_counts: HashMap<String, usize> = HashMap::new();
        let mut obs_builder = arb_types::EmpiricalCostTableBuilder::new();
        let mut manifest_entries: Vec<(String, String)> = Vec::new();
        let mut total_frames: u64 = 0;

        for path in files.into_iter().take(96) {
            let fname = path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or_default()
                .to_string();
            let (file_sha, snapshots) = match arb_lake::decode_orderbook_snapshots_from_parquet(&path) {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::warn!(
                        file = %fname,
                        error = %err,
                        "Skipping unreadable sealed orderbook_l2 parquet shard during prior bootstrap"
                    );
                    continue;
                }
            };
            manifest_entries.push((fname, file_sha));

            for snap in snapshots {
                let (Some(best_bid), Some(best_ask)) = (snap.best_bid(), snap.best_ask()) else {
                    continue;
                };
                if best_bid.price <= Decimal::ZERO || best_ask.price <= best_bid.price {
                    continue;
                }
                let ex = snap.exchange;
                let inst = snap.instrument;
                let sym = snap.symbol.clone();
                if ex == ExchangeId::Binance
                    && inst == InstrumentType::Perp
                    && matches!(sym.as_str(), "BTC/USDT" | "ETH/USDT" | "SOL/USDT")
                {
                    *core_bn_perp_counts.entry(sym.clone()).or_insert(0) += 1;
                }
                total_frames = total_frames.saturating_add(1);

                let mid = (best_bid.price + best_ask.price) / dec!(2);
                let raw_half_spread_bps =
                    ((best_ask.price - best_bid.price) / (dec!(2) * mid) * dec!(10000)).round_dp(4);
                let fx_base_bps = if sym.ends_with("/USDT") {
                    dec!(0.5)
                } else {
                    dec!(1.5)
                };
                let bbo_key = (ex, sym.clone(), inst);
                let (adv_buy_bps, adv_sell_bps) =
                    if let Some((prev_ts_ms, prev_bid, prev_ask)) = prev_bbo.get(&bbo_key).copied() {
                        let dt_ms = snap.timestamp_ms.saturating_sub(prev_ts_ms).abs();
                        let horizon_scale = if dt_ms > 1_000 {
                            let s = (1_000.0 / (dt_ms as f64)).sqrt().clamp(0.015, 1.0);
                            Decimal::from_f64_retain(s).unwrap_or(Decimal::ONE)
                        } else {
                            Decimal::ONE
                        };
                        let up = (((best_ask.price - prev_ask) / mid) * dec!(10000))
                            .max(Decimal::ZERO)
                            .min(dec!(100))
                            * horizon_scale;
                        let dn = (((prev_bid - best_bid.price) / mid) * dec!(10000))
                            .max(Decimal::ZERO)
                            .min(dec!(100))
                            * horizon_scale;
                        (up.round_dp(4), dn.round_dp(4))
                    } else {
                        (dec!(1.0), dec!(1.0))
                    };
                prev_bbo.insert(bbo_key, (snap.timestamp_ms, best_bid.price, best_ask.price));

                let taker_fee_floor = arb_types::vip0_public_fee_floor_bps(
                    ex,
                    inst,
                    crate::types::OrderType::IocLimit,
                )
                .max(sys_cfg.exchanges.taker_fee_rate_for(ex, &sym, inst) * dec!(10000));
                let maker_fee_floor = arb_types::vip0_public_fee_floor_bps(
                    ex,
                    inst,
                    crate::types::OrderType::PostOnly,
                )
                .max(sys_cfg.exchanges.maker_fee_rate_for(ex, &sym, inst) * dec!(10000))
                .max(Decimal::ZERO);

                for (bucket, bucket_upper_usd) in canary_buckets {
                    let qty = (bucket_upper_usd / mid).max(dec!(0.00000001));
                    for side in [crate::types::Side::Buy, crate::types::Side::Sell] {
                        let raw_vwap_impact = match side {
                            crate::types::Side::Buy => snap
                                .vwap_buy_base(qty)
                                .map(|f| {
                                    (((f.avg_price - best_ask.price) / mid) * dec!(10000))
                                        .max(Decimal::ZERO)
                                })
                                .unwrap_or_else(|| {
                                    let worst = snap
                                        .asks
                                        .last()
                                        .map(|w| w.price)
                                        .unwrap_or(best_ask.price);
                                    (((worst - best_ask.price) / mid) * dec!(10000))
                                        .max(Decimal::ZERO)
                                        + dec!(10.0)
                                }),
                            crate::types::Side::Sell => snap
                                .vwap_sell_base(qty)
                                .map(|f| {
                                    (((best_bid.price - f.avg_price) / mid) * dec!(10000))
                                        .max(Decimal::ZERO)
                                })
                                .unwrap_or_else(|| {
                                    let worst = snap
                                        .bids
                                        .last()
                                        .map(|w| w.price)
                                        .unwrap_or(best_bid.price);
                                    (((best_bid.price - worst) / mid) * dec!(10000))
                                        .max(Decimal::ZERO)
                                        + dec!(10.0)
                                }),
                        };
                        let adv_move = match side {
                            crate::types::Side::Buy => adv_buy_bps,
                            crate::types::Side::Sell => adv_sell_bps,
                        };
                        obs_builder.push(&arb_types::CostObservation {
                            key: arb_types::CostBucketKey::new(
                                ex,
                                &sym,
                                inst,
                                side,
                                crate::types::OrderType::IocLimit,
                                bucket,
                            ),
                            timestamp_ms: snap.timestamp_ms,
                            explicit_fee_bps: (taker_fee_floor * mult).round_dp(4),
                            half_spread_bps: (raw_half_spread_bps * mult).round_dp(4),
                            vwap_impact_bps: (raw_vwap_impact * mult).round_dp(4),
                            realization_slippage_bps: (adv_move.max(dec!(1.0)) * mult).round_dp(4),
                            fx_drag_bps: (fx_base_bps * mult).round_dp(4),
                        });
                        obs_builder.push(&arb_types::CostObservation {
                            key: arb_types::CostBucketKey::new(
                                ex,
                                &sym,
                                inst,
                                side,
                                crate::types::OrderType::PostOnly,
                                bucket,
                            ),
                            timestamp_ms: snap.timestamp_ms,
                            explicit_fee_bps: (maker_fee_floor * mult).round_dp(4),
                            half_spread_bps: Decimal::ZERO,
                            vwap_impact_bps: (raw_half_spread_bps
                                .max(adv_move)
                                .max(dec!(2.0))
                                * mult)
                                .round_dp(4),
                            realization_slippage_bps: (dec!(0.5) * mult).round_dp(4),
                            fx_drag_bps: (fx_base_bps * mult).round_dp(4),
                        });
                    }
                }
            }

            let core_ready = ["BTC/USDT", "ETH/USDT", "SOL/USDT"]
                .iter()
                .all(|s| core_bn_perp_counts.get(*s).copied().unwrap_or(0) >= 40);
            if total_frames >= 2_000 && core_ready {
                break;
            }
        }

        anyhow::ensure!(
            total_frames > 0 && !manifest_entries.is_empty(),
            "zero valid RawL2 frames decoded from '{}'",
            lake_ob_dir.display()
        );
        manifest_entries.sort();
        let mut manifest_hasher = Sha256::new();
        let mut chain_mac = HmacSha256::new_from_slice(seal_key).expect("32-byte HMAC key");
        chain_mac.update(b"arb_lake_orderbook_l2_prior_chain_v1:");
        for (fname, fsha) in &manifest_entries {
            manifest_hasher.update(fname.as_bytes());
            manifest_hasher.update(b":");
            manifest_hasher.update(fsha.as_bytes());
            manifest_hasher.update(b"\n");
            chain_mac.update(fsha.as_bytes());
        }
        chain_mac.update(&total_frames.to_le_bytes());
        let dataset_manifest_sha256 = format!("sha256:{}", hex::encode(manifest_hasher.finalize()));
        let chain_hmac = format!("hmac-sha256:{}", hex::encode(chain_mac.finalize().into_bytes()));

        let version = format!("lake-rawl2-prior-{now_ms}");
        let valid_until_ms = now_ms.saturating_add(arb_types::MAX_PUBLIC_PRIOR_TTL_MS - 60_000);
        let mut table = obs_builder.finalize(
            &version,
            valid_until_ms,
            arb_types::DEFAULT_COST_BUCKET_MIN_SAMPLES,
        );
        table.provenance = Some(arb_types::CostTableProvenance {
            origin: arb_types::CostTableOrigin::ConservativePublicPrior,
            harvest_run_id: uuid::Uuid::new_v4(),
            source_execution_count: total_frames,
            source_execution_ids_sha256: dataset_manifest_sha256,
            harvested_at_ms: now_ms,
            conservative_multiplier: mult,
            source_dataset_fidelity: Some(arb_types::DataFidelity::RawL2),
            dataset_capture_chain_hmac: Some(chain_hmac),
            server_seal_hmac: String::new(),
        });
        let seal = self.compute_cost_table_seal_hmac(&table)?;
        if let Some(ref mut prov) = table.provenance {
            prov.server_seal_hmac = seal;
        }
        table
            .validate_integrity(now_ms)
            .map_err(|e| anyhow::anyhow!("orderbook_l2 prior integrity check failed: {e}"))?;
        self.verify_cost_table_provenance_seal(&table)?;
        if let Some(ref store) = self.db {
            store.insert_cost_model(&table)?;
        }
        self.validation_store
            .write()
            .register_cost_table(table.clone())
            .map_err(|e| anyhow::anyhow!(e))?;
        tracing::info!(
            cost_version = %table.version,
            shards = manifest_entries.len(),
            frames = total_frames,
            buckets = table.buckets.len(),
            valid_until_ms = table.valid_until_ms,
            "Auto-bootstrapped sealed ConservativePublicPrior cost table from RawL2 orderbook_l2 lake"
        );
        Ok(table)
    }

    /// 方案 A：由控制面服务端基于受控原始多档 L2 数据集 + VIP0 公开费率下限自动计算并签封冷启动保守先验成本表：
    /// - 拒绝一切调用方手填费率或 P90 数值；
    /// - 强制安全乘数 `>= 1.50x`、有效期 `<= 7 天`、仅生成 Canary 规模桶（`Micro25` / `Small100`，`<= $250`）；
    /// - 标记 `CostTableOrigin::ConservativePublicPrior`，硬性阻断 `ProductionLive` 绑定与准入。
    pub fn bootstrap_public_prior_cost_table(
        &self,
        req: BootstrapPublicPriorCostRequest,
        sys_cfg: &arb_config::SystemConfig,
        now_ms: i64,
    ) -> anyhow::Result<arb_types::EmpiricalCostTable> {
        let version = req.version.trim();
        anyhow::ensure!(!version.is_empty(), "cost table version must be non-empty");
        anyhow::ensure!(
            req.valid_until_ms > now_ms
                && req.valid_until_ms.saturating_sub(now_ms) <= arb_types::MAX_PUBLIC_PRIOR_TTL_MS,
            "ConservativePublicPrior valid_until_ms must be within (now_ms, now_ms + 7 days]"
        );
        anyhow::ensure!(
            req.conservative_multiplier >= arb_types::MIN_PUBLIC_PRIOR_MULTIPLIER
                && req.conservative_multiplier <= dec!(5.0),
            "ConservativePublicPrior conservative_multiplier ({}) must be within [1.5, 5.0]",
            req.conservative_multiplier
        );
        self.require_report_seal_key()?;
        {
            let vs = self.validation_store.read();
            anyhow::ensure!(
                vs.get_cost_table(version).is_none(),
                "append-only violation: cost_model version '{}' already exists",
                version
            );
        }

        let mult = req.conservative_multiplier;
        let canary_buckets = [
            (arb_types::NotionalBucket::Micro25, dec!(50)),
            (arb_types::NotionalBucket::Small100, dec!(250)),
        ];

        let mut prev_bbo: HashMap<(ExchangeId, String, InstrumentType), (i64, Decimal, Decimal)> =
            HashMap::new();
        let mut obs_builder = arb_types::EmpiricalCostTableBuilder::new();

        let (dataset_fidelity, _shards, dataset_manifest_sha256, total_ticks, final_chain_hmac) =
            self.stream_controlled_dataset_ticks(req.dataset_name.trim(), |tick| {
                let sym = tick.symbol.trim().to_ascii_uppercase();
                let fx_base_bps = if sym.ends_with("/USDT") {
                    dec!(0.5)
                } else {
                    dec!(1.5)
                };
                let mut books_to_sample = vec![(
                    tick.buy_exchange,
                    tick.buy_instrument,
                    tick.buy_bids_l2,
                    tick.buy_asks_l2,
                )];
                if (tick.sell_exchange, tick.sell_instrument)
                    != (tick.buy_exchange, tick.buy_instrument)
                {
                    books_to_sample.push((
                        tick.sell_exchange,
                        tick.sell_instrument,
                        tick.sell_bids_l2,
                        tick.sell_asks_l2,
                    ));
                }
                for (ex, inst, bids_l2, asks_l2) in books_to_sample {
                    let mut snap = arb_types::OrderBookSnapshot {
                        exchange: ex,
                        symbol: sym.clone(),
                        instrument: inst,
                        bids: bids_l2,
                        asks: asks_l2,
                        timestamp_ms: tick.timestamp_ms,
                        sequence: 0,
                        source: arb_types::FeedSource::Simulated,
                    };
                    snap.bids.sort_by_key(|a| std::cmp::Reverse(a.price));
                    snap.asks.sort_by_key(|a| a.price);
                    let (Some(best_bid), Some(best_ask)) = (snap.best_bid(), snap.best_ask())
                    else {
                        continue;
                    };
                    if best_bid.price <= Decimal::ZERO || best_ask.price <= best_bid.price {
                        continue;
                    }
                    let mid = (best_bid.price + best_ask.price) / dec!(2);
                    let raw_half_spread_bps =
                        ((best_ask.price - best_bid.price) / (dec!(2) * mid) * dec!(10000))
                            .round_dp(4);

                    let bbo_key = (ex, sym.clone(), inst);
                    let (adv_buy_bps, adv_sell_bps) =
                        if let Some((prev_ts_ms, prev_bid, prev_ask)) =
                            prev_bbo.get(&bbo_key).copied()
                        {
                            // 将跨粗粒度归档 K 线（dt_ms > 1s）的原始价格漂移按布朗运动平方根时间法则
                            // 折算至 1,000ms 执行延迟尺度；RawL2（dt_ms <= 1s）保持 1.0 原值不变。
                            let dt_ms = tick.timestamp_ms.saturating_sub(prev_ts_ms);
                            let horizon_scale = if dt_ms > 1_000 {
                                let s = (1_000.0 / (dt_ms as f64)).sqrt().clamp(0.015, 1.0);
                                Decimal::from_f64_retain(s).unwrap_or(Decimal::ONE)
                            } else {
                                Decimal::ONE
                            };
                            let up = (((best_ask.price - prev_ask) / mid) * dec!(10000))
                                .max(Decimal::ZERO)
                                .min(dec!(100))
                                * horizon_scale;
                            let dn = (((prev_bid - best_bid.price) / mid) * dec!(10000))
                                .max(Decimal::ZERO)
                                .min(dec!(100))
                                * horizon_scale;
                            (up.round_dp(4), dn.round_dp(4))
                        } else {
                            (dec!(1.0), dec!(1.0))
                        };
                    prev_bbo.insert(bbo_key, (tick.timestamp_ms, best_bid.price, best_ask.price));

                    let taker_fee_floor = arb_types::vip0_public_fee_floor_bps(
                        ex,
                        inst,
                        crate::types::OrderType::IocLimit,
                    )
                    .max(sys_cfg.exchanges.taker_fee_rate_for(ex, &sym, inst) * dec!(10000));
                    let maker_fee_floor = arb_types::vip0_public_fee_floor_bps(
                        ex,
                        inst,
                        crate::types::OrderType::PostOnly,
                    )
                    .max(sys_cfg.exchanges.maker_fee_rate_for(ex, &sym, inst) * dec!(10000))
                    .max(Decimal::ZERO);

                    for (bucket, bucket_upper_usd) in canary_buckets {
                        let qty = (bucket_upper_usd / mid).max(dec!(0.00000001));
                        for side in [crate::types::Side::Buy, crate::types::Side::Sell] {
                            let raw_vwap_impact = match side {
                                crate::types::Side::Buy => snap
                                    .vwap_buy_base(qty)
                                    .map(|f| {
                                        (((f.avg_price - best_ask.price) / mid) * dec!(10000))
                                            .max(Decimal::ZERO)
                                    })
                                    .unwrap_or_else(|| {
                                        let worst = snap
                                            .asks
                                            .last()
                                            .map(|w| w.price)
                                            .unwrap_or(best_ask.price);
                                        (((worst - best_ask.price) / mid) * dec!(10000))
                                            .max(Decimal::ZERO)
                                            + dec!(10.0)
                                    }),
                                crate::types::Side::Sell => snap
                                    .vwap_sell_base(qty)
                                    .map(|f| {
                                        (((best_bid.price - f.avg_price) / mid) * dec!(10000))
                                            .max(Decimal::ZERO)
                                    })
                                    .unwrap_or_else(|| {
                                        let worst = snap
                                            .bids
                                            .last()
                                            .map(|w| w.price)
                                            .unwrap_or(best_bid.price);
                                        (((best_bid.price - worst) / mid) * dec!(10000))
                                            .max(Decimal::ZERO)
                                            + dec!(10.0)
                                    }),
                            };
                            let adv_move = match side {
                                crate::types::Side::Buy => adv_buy_bps,
                                crate::types::Side::Sell => adv_sell_bps,
                            };
                            // 1. IocLimit 吃单保守先验观测
                            obs_builder.push(&arb_types::CostObservation {
                                key: arb_types::CostBucketKey::new(
                                    ex,
                                    &sym,
                                    inst,
                                    side,
                                    crate::types::OrderType::IocLimit,
                                    bucket,
                                ),
                                timestamp_ms: tick.timestamp_ms,
                                explicit_fee_bps: (taker_fee_floor * mult).round_dp(4),
                                half_spread_bps: (raw_half_spread_bps * mult).round_dp(4),
                                vwap_impact_bps: (raw_vwap_impact * mult).round_dp(4),
                                realization_slippage_bps: (adv_move.max(dec!(1.0)) * mult)
                                    .round_dp(4),
                                fx_drag_bps: (fx_base_bps * mult).round_dp(4),
                            });
                            // 2. PostOnly 被动挂单保守先验观测（计入逆向选择扫穿与最小步长损耗）
                            obs_builder.push(&arb_types::CostObservation {
                                key: arb_types::CostBucketKey::new(
                                    ex,
                                    &sym,
                                    inst,
                                    side,
                                    crate::types::OrderType::PostOnly,
                                    bucket,
                                ),
                                timestamp_ms: tick.timestamp_ms,
                                explicit_fee_bps: (maker_fee_floor * mult).round_dp(4),
                                half_spread_bps: Decimal::ZERO,
                                vwap_impact_bps: (raw_half_spread_bps
                                    .max(adv_move)
                                    .max(dec!(2.0))
                                    * mult)
                                    .round_dp(4),
                                realization_slippage_bps: (dec!(0.5) * mult).round_dp(4),
                                fx_drag_bps: (fx_base_bps * mult).round_dp(4),
                            });
                        }
                    }
                }
            })?;

        anyhow::ensure!(
            dataset_fidelity == arb_types::DataFidelity::RawL2,
            "Fail-Closed: non-RawL2 dataset ({:?}) is forbidden for cost table sealing",
            dataset_fidelity
        );

        let mut table = obs_builder.finalize(
            version,
            req.valid_until_ms,
            arb_types::DEFAULT_COST_BUCKET_MIN_SAMPLES,
        );
        table.provenance = Some(arb_types::CostTableProvenance {
            origin: arb_types::CostTableOrigin::ConservativePublicPrior,
            harvest_run_id: uuid::Uuid::new_v4(),
            source_execution_count: total_ticks,
            source_execution_ids_sha256: dataset_manifest_sha256,
            harvested_at_ms: now_ms,
            conservative_multiplier: mult,
            source_dataset_fidelity: Some(arb_types::DataFidelity::RawL2),
            dataset_capture_chain_hmac: final_chain_hmac,
            server_seal_hmac: String::new(),
        });
        let seal = self.compute_cost_table_seal_hmac(&table)?;
        if let Some(ref mut prov) = table.provenance {
            prov.server_seal_hmac = seal;
        }
        if let Err(err) = table.validate_integrity(now_ms) {
            anyhow::bail!("ConservativePublicPrior cost table integrity check failed: {err}");
        }
        self.verify_cost_table_provenance_seal(&table)?;
        anyhow::ensure!(
            self.validation_store.read().get_cost_table(&table.version).is_none(),
            "append-only violation: cost model '{}' already exists in ValidationStore",
            table.version
        );
        if let Some(ref store) = self.db {
            store.insert_cost_model(&table)?;
        }
        self.validation_store
            .write()
            .register_cost_table(table.clone())
            .map_err(|e| anyhow::anyhow!(e))?;
        Ok(table)
    }

    /// P0-4 服务端受控执行原始 L2 多折 Purged OOS 块验证并签发不可伪造封条：
    /// 彻底移除外部手工提交数字报告入口，仅允许服务端在受控 `raw_l2_datasets_root/<dataset_name>` 上直接执行评估并只追加落盘。
    pub fn execute_and_seal_validation_run(
        &self,
        req: ExecuteValidationRunRequest,
        now_ms: i64,
    ) -> anyhow::Result<arb_types::VerifiableValidationReport> {
        let report_id = req.report_id.trim();
        anyhow::ensure!(!report_id.is_empty(), "report_id must be non-empty");
        anyhow::ensure!(
            req.order_notional_usd > Decimal::ZERO && req.initial_capital_usd > Decimal::ZERO,
            "order_notional_usd and initial_capital_usd must be > 0"
        );
        anyhow::ensure!(
            (4..=MAX_VALIDATION_FOLDS).contains(&req.folds),
            "folds ({}) must be within [4, {}]",
            req.folds,
            MAX_VALIDATION_FOLDS
        );
        let ds_name = req.dataset_name.trim();
        let cost_table = {
            let vs = self.validation_store.read();
            anyhow::ensure!(
                vs.get_report(report_id).is_none(),
                "append-only violation: validation report '{}' already exists",
                report_id
            );
            vs.get_cost_table(req.cost_model_version.trim())
                .cloned()
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "cost_model_version '{}' must be registered before executing validation run",
                        req.cost_model_version
                    )
                })?
        };
        if let Err(err) = cost_table.validate_integrity(now_ms) {
            anyhow::bail!("Bound EmpiricalCostTable integrity failed: {err}");
        }
        // P0-4: 仅允许经服务端签封的 EmpiricalCostTable 参与验证运行，杜绝手工注册低成本表造假
        self.verify_cost_table_provenance_seal(&cost_table)?;
        if cost_table.origin() == arb_types::CostTableOrigin::ConservativePublicPrior {
            anyhow::ensure!(
                req.order_notional_usd <= arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD,
                "ConservativePublicPrior cost table '{}' only permits Canary validation notional <= ${} (got ${})",
                cost_table.version,
                arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD,
                req.order_notional_usd
            );
        }

        let (data_fidelity, dataset_shards, dataset_manifest_sha256, all_ticks) =
            self.load_controlled_raw_l2_dataset(ds_name)?;
        anyhow::ensure!(
            data_fidelity == arb_types::DataFidelity::RawL2,
            "Fail-Closed: dataset '{}' fidelity {:?} is forbidden for validation sealing (RawL2 required)",
            ds_name,
            data_fidelity
        );

        // Fail-Closed: 核验经验成本表真实覆盖数据集全部观测腿与名义桶（杜绝仅检查首帧导致后续分片漏检）
        let mut observed_legs: BTreeSet<(ExchangeId, String, InstrumentType, crate::types::Side)> =
            BTreeSet::new();
        for t in &all_ticks {
            let sym = t.symbol.trim().to_ascii_uppercase();
            observed_legs.insert((
                t.buy_exchange,
                sym.clone(),
                t.buy_instrument,
                crate::types::Side::Buy,
            ));
            if (t.sell_exchange, t.sell_instrument) != (t.buy_exchange, t.buy_instrument) {
                observed_legs.insert((
                    t.sell_exchange,
                    sym,
                    t.sell_instrument,
                    crate::types::Side::Sell,
                ));
            }
        }
        let is_round_trip =
            req.algorithm.position_lifecycle() != arb_types::PositionLifecycle::None;
        let allows_post_only =
            req.algorithm.is_single_leg_passive_maker() || req.algorithm.is_maker_first_hedge();
        for (ex, sym, inst, side) in observed_legs {
            let probe_ioc = arb_types::CostLegQuery {
                exchange: ex,
                symbol: sym.clone(),
                instrument: inst,
                entry_side: side,
                entry_order_type: crate::types::OrderType::IocLimit,
                exit_order_type: crate::types::OrderType::IocLimit,
                round_trip: is_round_trip,
                leg_weight: Decimal::ONE,
                leg_notional_usd: req.order_notional_usd,
            };
            let covered_ioc = cost_table
                .estimate_round_trip(&[probe_ioc], req.order_notional_usd, now_ms)
                .is_some();
            let covered_post_only = allows_post_only
                && cost_table
                    .estimate_round_trip(
                        &[arb_types::CostLegQuery {
                            exchange: ex,
                            symbol: sym.clone(),
                            instrument: inst,
                            entry_side: side,
                            entry_order_type: crate::types::OrderType::PostOnly,
                            exit_order_type: crate::types::OrderType::IocLimit,
                            round_trip: is_round_trip,
                            leg_weight: Decimal::ONE,
                            leg_notional_usd: req.order_notional_usd,
                        }],
                        req.order_notional_usd,
                        now_ms,
                    )
                    .is_some();
            anyhow::ensure!(
                covered_ioc || covered_post_only,
                "EmpiricalCostTable '{}' does not cover dataset leg {:?} {:?} {} {:?} (round_trip={}) at notional {}",
                cost_table.version,
                ex,
                inst,
                sym,
                side,
                is_round_trip,
                req.order_notional_usd
            );
        }

        let lab = arb_strategy::backtest::BacktestAndDecayLab::new();
        lab.bind_cost_table(cost_table.clone());
        lab.bind_spec_provider(Arc::new(CatalogMarketSpecProvider(
            self.catalog.read().clone(),
        )));
        if req.algorithm == arb_types::AlgorithmId::QuantMlGbdt {
            let backtest_window_start_ms = all_ticks.first().map(|t| t.timestamp_ms).unwrap_or(0);
            let pq_dir = std::env::var("ARB_QUANT_PARQUET_DIR")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("/opt/arbitrage/data-lake/feature_store"));
            let trainer = arb_strategy::quant::ml_trainer::QuantAutoTrainer::from_env(pq_dir);
            let Some(model) = trainer.active_model() else {
                anyhow::bail!(
                    "Fail-Closed: QuantMlGbdt validation rejected — no active GBDT model available (refusing silent 0-trade empty backtest)"
                );
            };
            anyhow::ensure!(
                model.is_causal_at(backtest_window_start_ms),
                "Fail-Closed: QuantMlGbdt model trained_up_to_ms={} violates strict causality at backtest_window_start_ms={} (refusing silent 0-trade empty backtest)",
                model.trained_up_to_ms,
                backtest_window_start_ms
            );
            lab.bind_ml_trainer(trainer);
        }
        let bt_req = arb_strategy::backtest::BacktestRequest {
            symbol: req.symbol.clone(),
            archetype: req.algorithm.archetype_key().to_string(),
            initial_capital_usd: req.initial_capital_usd,
            order_notional_usd: req.order_notional_usd,
            min_net_spread_bps: req.min_net_spread_bps,
            network_latency_ms: req.network_latency_ms,
            fee_bps_per_leg: Decimal::ZERO,
            ticks_count: all_ticks.len(),
        };
        let eval = lab.evaluate_purged_oos_block_validation(
            req.algorithm,
            &all_ticks,
            &bt_req,
            data_fidelity,
            req.folds,
            req.purge_ms,
            req.holdout_fraction,
        );

        let rt_cfg_sha = self.current_runtime_strategy_cfg_sha256(req.algorithm);
        let provenance = arb_types::ValidationRunProvenance {
            server_run_id: uuid::Uuid::new_v4(),
            executor_binary_version: env!("CARGO_PKG_VERSION").to_string(),
            strategy_code_sha256: arb_strategy::strategy_code_fingerprint(req.algorithm),
            strategy_params_hash: arb_types::compute_strategy_params_hash(
                req.algorithm,
                req.min_net_spread_bps,
            ),
            strategy_config_hash: String::new(),
            runtime_strategy_cfg_sha256: rt_cfg_sha.clone(),
            dataset_shards,
            dataset_manifest_sha256,
            evaluation_methodology: eval.evaluation_methodology.clone(),
            cost_model_version: cost_table.version.clone(),
            cost_table_sha256: cost_table.canonical_sha256(),
            executed_at_ms: now_ms,
            server_seal_hmac: String::new(),
        };
        let mut report = eval.to_verifiable_report(
            report_id.to_string(),
            cost_table.version.clone(),
            cost_table.origin(),
            provenance,
        );
        report.provenance.strategy_config_hash = arb_types::compute_strategy_config_hash(
            report.algorithm,
            &report.allowed_symbols,
            &report.allowed_venues,
            report.min_notional_usd,
            report.max_notional_usd,
            report.horizon_ms,
            &rt_cfg_sha,
        );
        report = report.with_canonical_sha256();
        report.provenance.server_seal_hmac = self.compute_report_seal_hmac(&report)?;

        if let Err(reasons) = report.verify_promotion_gates() {
            anyhow::bail!(
                "Server-executed validation run '{}' did not pass T3 promotion gates: {}",
                report.report_id,
                reasons.join(", ")
            );
        }
        report.is_promotable = true;
        report.rejection_reasons.clear();

        anyhow::ensure!(
            self.validation_store.read().get_report(&report.report_id).is_none(),
            "append-only violation: validation report '{}' already exists in ValidationStore",
            report.report_id
        );
        if let Some(ref store) = self.db {
            store.insert_validation_report(&report)?;
        }
        self.validation_store
            .write()
            .register_report(report.clone())
            .map_err(|e| anyhow::anyhow!(e))?;
        Ok(report)
    }

    /// 只读诊断预检：在受控数据集上执行多折 Purged OOS 评估并返回完整指标（无论通过与否均不落盘、不签封）。
    pub fn preview_validation_run(
        &self,
        req: ExecuteValidationRunRequest,
        now_ms: i64,
    ) -> anyhow::Result<arb_strategy::backtest::PurgedOosBlockValidationReport> {
        let ds_name = req.dataset_name.trim();
        let cost_table = self
            .validation_store
            .read()
            .get_cost_table(req.cost_model_version.trim())
            .cloned()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "cost_model_version '{}' not found",
                    req.cost_model_version
                )
            })?;
        cost_table
            .validate_integrity(now_ms)
            .map_err(|e| anyhow::anyhow!("EmpiricalCostTable integrity failed: {e}"))?;
        let (data_fidelity, _shards, _manifest, all_ticks) =
            self.load_controlled_raw_l2_dataset(ds_name)?;
        let lab = arb_strategy::backtest::BacktestAndDecayLab::new();
        lab.bind_cost_table(cost_table);
        lab.bind_spec_provider(Arc::new(CatalogMarketSpecProvider(
            self.catalog.read().clone(),
        )));
        if req.algorithm == arb_types::AlgorithmId::QuantMlGbdt {
            let backtest_window_start_ms = all_ticks.first().map(|t| t.timestamp_ms).unwrap_or(0);
            let pq_dir = std::env::var("ARB_QUANT_PARQUET_DIR")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("/opt/arbitrage/data-lake/feature_store"));
            let trainer = arb_strategy::quant::ml_trainer::QuantAutoTrainer::from_env(pq_dir);
            let Some(model) = trainer.active_model() else {
                anyhow::bail!(
                    "Fail-Closed: QuantMlGbdt preview rejected — no active GBDT model available (refusing silent 0-trade empty backtest)"
                );
            };
            anyhow::ensure!(
                model.is_causal_at(backtest_window_start_ms),
                "Fail-Closed: QuantMlGbdt model trained_up_to_ms={} violates strict causality at backtest_window_start_ms={} (refusing silent 0-trade empty backtest)",
                model.trained_up_to_ms,
                backtest_window_start_ms
            );
            lab.bind_ml_trainer(trainer);
        }
        let bt_req = arb_strategy::backtest::BacktestRequest {
            symbol: req.symbol,
            archetype: req.algorithm.archetype_key().to_string(),
            initial_capital_usd: req.initial_capital_usd,
            order_notional_usd: req.order_notional_usd,
            min_net_spread_bps: req.min_net_spread_bps,
            network_latency_ms: req.network_latency_ms,
            fee_bps_per_leg: Decimal::ZERO,
            ticks_count: all_ticks.len(),
        };
        Ok(lab.evaluate_purged_oos_block_validation(
            req.algorithm,
            &all_ticks,
            &bt_req,
            data_fidelity,
            req.folds.max(4),
            req.purge_ms,
            req.holdout_fraction,
        ))
    }

    /// T4 登记已通过服务端受控原始 L2 / 交易所归档验证的模型记录：
    /// 强制核验绑定报告的服务端 HMAC-SHA256 封条、数据集分片溯源、成本表摘要与全部晋级硬门禁，
    /// 并由服务端直接从报告覆写 OOS 统计字段、规模区间、白名单与多桶条件校准表（严格 append-only）。
    pub fn register_validation_model(
        &self,
        mut rec: arb_types::ApprovedModelRecord,
        now_ms: i64,
    ) -> anyhow::Result<arb_types::ApprovedModelRecord> {
        anyhow::ensure!(
            !rec.model_hash.trim().is_empty() && !rec.model_id.trim().is_empty(),
            "model_hash and model_id must be non-empty"
        );
        anyhow::ensure!(
            rec.data_fidelity.is_promotable_for_algorithm(rec.algorithm),
            "Model data_fidelity {:?} is not permitted for algorithm {:?}",
            rec.data_fidelity,
            rec.algorithm
        );
        anyhow::ensure!(
            rec.valid_until_ms > now_ms,
            "Model valid_until_ms must be strictly in the future"
        );
        let report_id = rec
            .validation_report_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow::anyhow!("validation_report_id is required for T4 governance audit trail"))?
            .to_string();
        let verified_report = {
            let vs = self.validation_store.read();
            anyhow::ensure!(
                vs.get_model(&rec.model_hash).is_none(),
                "append-only violation: model_hash '{}' already registered",
                rec.model_hash
            );
            vs.get_report(&report_id).cloned().ok_or_else(|| {
                anyhow::anyhow!(
                    "validation_report_id '{}' not found in server ValidationStore; execute server validation run first",
                    report_id
                )
            })?
        };
        self.verify_report_provenance_seal(&verified_report)?;
        anyhow::ensure!(
            rec.validation_report_sha256.as_deref() == Some(verified_report.report_sha256.as_str()),
            "validation_report_sha256 mismatch for report '{}'",
            report_id
        );
        anyhow::ensure!(
            rec.algorithm == verified_report.algorithm,
            "Model algorithm {:?} does not match bound report algorithm {:?}",
            rec.algorithm,
            verified_report.algorithm
        );
        // 服务端权威覆写：杜绝调用方在请求体中自报夸大的 OOS 毛收益、空白名单、来源分级、指纹或单桶校准表
        rec.strategy_code_sha256 = verified_report.provenance.strategy_code_sha256.clone();
        rec.strategy_params_hash = verified_report.provenance.strategy_params_hash.clone();
        rec.strategy_config_hash = verified_report.provenance.strategy_config_hash.clone();
        rec.runtime_strategy_cfg_sha256 =
            verified_report.provenance.runtime_strategy_cfg_sha256.clone();
        rec.data_fidelity = verified_report.data_fidelity;
        rec.cost_model_version = verified_report.cost_model_version.clone();
        rec.cost_table_origin = verified_report.cost_table_origin;
        rec.allowed_symbols = verified_report.allowed_symbols.clone();
        rec.allowed_venues = verified_report.allowed_venues.clone();
        rec.allowed_regimes = verified_report.allowed_regimes.clone();
        rec.min_notional_usd = verified_report.min_notional_usd;
        rec.max_notional_usd = verified_report.max_notional_usd;
        rec.horizon_ms = verified_report.horizon_ms;
        rec.oos_start_ms = verified_report.oos_start_ms;
        rec.oos_end_ms = verified_report.oos_end_ms;
        rec.oos_mean_gross_bps = verified_report.oos_mean_gross_bps;
        rec.oos_lower_gross_bps = verified_report.oos_lower_gross_bps;
        rec.oos_p_win = verified_report.oos_p_win;
        rec.sample_n = verified_report.oos_total_trades.min(u32::MAX as u64) as u32;
        rec.independent_clusters = verified_report.oos_independent_clusters;
        rec.calibration_bins = verified_report.calibration_bins.clone();
        if rec.cost_table_origin == arb_types::CostTableOrigin::ConservativePublicPrior
            || rec.data_fidelity.requires_canary_stage_cap()
        {
            let cost_exp = self
                .validation_store
                .read()
                .cost_version_valid_until(&rec.cost_model_version)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "ConservativePublicPrior cost_model_version '{}' missing from ValidationStore",
                        rec.cost_model_version
                    )
                })?;
            anyhow::ensure!(
                rec.valid_until_ms <= cost_exp,
                "Model calibrated on ConservativePublicPrior cannot outlive prior cost table TTL (model={}, cost_table={})",
                rec.valid_until_ms,
                cost_exp
            );
            anyhow::ensure!(
                rec.max_notional_usd <= arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD,
                "Model calibrated on ConservativePublicPrior exceeds Canary notional cap ${}",
                arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD
            );
        }

        if let Some(ref store) = self.db {
            store.insert_validation_model(&rec)?;
        }
        self.validation_store
            .write()
            .register_model(rec.clone())
            .map_err(|e| anyhow::anyhow!(e))?;
        Ok(rec)
    }

    /// T4 撤销指定已登记模型哈希：严格遵循「先持久层 CAS 提交 -> 再更新内存 ValidationStore 与实例状态」。
    pub fn revoke_validation_model(&self, model_hash: &str) -> anyhow::Result<Vec<String>> {
        anyhow::ensure!(
            self.validation_store.read().get_model(model_hash).is_some(),
            "model_hash '{}' not found in ValidationStore",
            model_hash
        );
        if let Some(ref store) = self.db {
            store.revoke_validation_model_status(model_hash)?;
        }
        {
            let mut vs = self.validation_store.write();
            if !vs.revoke_model(model_hash) {
                anyhow::bail!("model_hash '{}' not found in ValidationStore", model_hash);
            }
        }
        let candidates: Vec<StrategyInstance> = {
            let guard = self.instances.read();
            let mut list = Vec::new();
            for prev in guard.values() {
                if prev.approved_model_hash.as_deref() == Some(model_hash) {
                    let mut cand = prev.clone();
                    cand.pause_new_orders = true;
                    cand.pause_new_orders_cause =
                        Some(PauseNewOrdersCause::ModelAdmissionQuarantine);
                    cand.version = prev.version.max(1).saturating_add(1);
                    list.push(cand);
                }
            }
            list
        };
        let mut frozen = Vec::with_capacity(candidates.len());
        for cand in candidates {
            self.persist_instance(&cand)?;
            frozen.push(cand.instance_id.clone());
            self.instances
                .write()
                .insert(cand.instance_id.clone(), cand);
        }
        Ok(frozen)
    }

    /// T2/P0-1/P0-4 从历史已确认成交回报批量采集全摩擦经验成本观测，加盖服务端 CSPRNG HMAC 封条并仅追加落盘
    /// （严格先持久层提交再写入内存 `ValidationStore`）。
    pub fn harvest_cost_table_from_executions(
        &self,
        version: impl Into<String>,
        valid_until_ms: i64,
        executions: &[crate::types::ExecutionReport],
        now_ms: i64,
    ) -> anyhow::Result<arb_types::EmpiricalCostTable> {
        let mut obs = Vec::new();
        let mut source_exec_ids: BTreeSet<String> = BTreeSet::new();
        for rep in executions {
            let mut contributed = false;
            for leg in &rep.leg_results {
                if let Some(o) =
                    arb_types::CostObservation::from_leg_execution(leg, rep.timestamp_ms)
                {
                    obs.push(o);
                    contributed = true;
                }
            }
            if contributed {
                source_exec_ids.insert(rep.execution_id.to_string());
            }
        }
        let mut id_hasher = Sha256::new();
        id_hasher.update(b"arb_cost_harvest_exec_ids_v1:");
        for id in &source_exec_ids {
            id_hasher.update(id.as_bytes());
            id_hasher.update(b"\n");
        }
        let source_execution_ids_sha256 =
            format!("sha256:{}", hex::encode(id_hasher.finalize()));

        let mut table = arb_types::EmpiricalCostTable::from_observations(
            version,
            valid_until_ms,
            arb_types::DEFAULT_COST_BUCKET_MIN_SAMPLES,
            &obs,
        );
        table.provenance = Some(arb_types::CostTableProvenance {
            origin: arb_types::CostTableOrigin::LiveExecutionHarvest,
            harvest_run_id: uuid::Uuid::new_v4(),
            source_execution_count: source_exec_ids.len() as u64,
            source_execution_ids_sha256,
            harvested_at_ms: now_ms,
            conservative_multiplier: Decimal::ONE,
            source_dataset_fidelity: None,
            dataset_capture_chain_hmac: None,
            server_seal_hmac: String::new(),
        });
        let seal = self.compute_cost_table_seal_hmac(&table)?;
        if let Some(ref mut prov) = table.provenance {
            prov.server_seal_hmac = seal;
        }
        if let Err(err) = table.validate_integrity(now_ms) {
            anyhow::bail!("EmpiricalCostTable integrity check failed: {err}");
        }
        self.verify_cost_table_provenance_seal(&table)?;
        anyhow::ensure!(
            self.validation_store.read().get_cost_table(&table.version).is_none(),
            "append-only violation: cost model '{}' already exists in ValidationStore",
            table.version
        );
        if let Some(ref store) = self.db {
            store.insert_cost_model(&table)?;
        }
        self.validation_store
            .write()
            .register_cost_table(table.clone())
            .map_err(|e| anyhow::anyhow!(e))?;
        Ok(table)
    }

    /// T4 将已通过审核的 `RawL2` 模型与经验成本表绑定到指定策略实例：
    /// 严格遵守「构造候选新版本 -> 持久层 CAS 提交成功 -> 更新内存 RwLock」。
    pub fn bind_instance_calibration(
        &self,
        instance_id: &str,
        model_hash: &str,
        cost_model_version: &str,
        now_ms: i64,
    ) -> anyhow::Result<StrategyInstance> {
        let (rec, cost_exp, cost_origin) = {
            let vs = self.validation_store.read();
            let rec = vs
                .get_model(model_hash)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("model_hash '{}' not registered", model_hash))?;
            let cost_exp = vs
                .cost_version_valid_until(cost_model_version)
                .ok_or_else(|| {
                    anyhow::anyhow!("cost_model_version '{}' not registered", cost_model_version)
                })?;
            let cost_origin = vs
                .get_cost_table(cost_model_version)
                .map_or(rec.cost_table_origin, arb_types::EmpiricalCostTable::origin);
            (rec, cost_exp, cost_origin)
        };
        anyhow::ensure!(!rec.revoked, "Cannot bind revoked model '{}'", model_hash);
        anyhow::ensure!(
            rec.data_fidelity.is_promotable_for_algorithm(rec.algorithm),
            "Cannot bind model '{}' with data_fidelity {:?} for algorithm {:?}",
            model_hash,
            rec.data_fidelity,
            rec.algorithm
        );
        anyhow::ensure!(
            rec.valid_until_ms > now_ms && cost_exp > now_ms,
            "Model or cost table has already expired"
        );
        anyhow::ensure!(
            rec.cost_model_version == cost_model_version,
            "Model '{}' requires cost_model_version '{}', got '{}'",
            model_hash,
            rec.cost_model_version,
            cost_model_version
        );
        let is_public_prior = rec.cost_table_origin
            == arb_types::CostTableOrigin::ConservativePublicPrior
            || cost_origin == arb_types::CostTableOrigin::ConservativePublicPrior
            || rec.data_fidelity.requires_canary_stage_cap();
        let candidate = {
            let guard = self.instances.read();
            let prev = guard
                .get(instance_id)
                .ok_or_else(|| anyhow::anyhow!("instance '{}' not found", instance_id))?;
            let inst_algo = arb_types::AlgorithmId::from_archetype_key(prev.archetype.as_key())
                .ok_or_else(|| anyhow::anyhow!("unknown instance archetype"))?;
            anyhow::ensure!(
                rec.algorithm == inst_algo,
                "Model algorithm {:?} does not match instance algorithm {:?}",
                rec.algorithm,
                inst_algo
            );
            if is_public_prior {
                anyhow::ensure!(
                    prev.stage != InstanceLifecycleStage::ProductionLive,
                    "ConservativePublicPrior model '{}' cannot be bound to ProductionLive instance '{}' (CanaryLive only)",
                    model_hash,
                    instance_id
                );
                anyhow::ensure!(
                    prev.order_notional_usd <= arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD,
                    "ConservativePublicPrior model '{}' requires instance order_notional_usd <= ${} (got ${})",
                    model_hash,
                    arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD,
                    prev.order_notional_usd
                );
            }
            let mut inst = prev.clone();
            inst.approved_model_hash = Some(rec.model_hash.clone());
            inst.approved_cost_model_version = Some(cost_model_version.to_string());
            inst.validation_report_id = rec.validation_report_id.clone();
            inst.model_expires_at_ms = Some(rec.valid_until_ms.min(cost_exp));
            inst.version = prev.version.max(1).saturating_add(1);
            inst
        };
        self.persist_instance(&candidate)?;
        self.instances
            .write()
            .insert(candidate.instance_id.clone(), candidate.clone());
        Ok(candidate)
    }


    pub fn list_rules(&self) -> Vec<SymbolRoutingRule> {
        let mut out: Vec<SymbolRoutingRule> = self.rules.read().values().cloned().collect();
        out.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        out
    }

    pub fn get_rule(&self, symbol: &str) -> Option<SymbolRoutingRule> {
        self.rules.read().get(&symbol.to_uppercase()).cloned()
    }

    /// 带乐观锁（CAS）版本号核验与 Write-Through 持久化的币对路由规则更新接口：
    /// 唯有持久层提交成功后才更新本地内存 `self.rules`，彻底杜绝写库失败后内存版本号偷跑毒化。
    pub fn upsert_rule_cas(
        &self,
        mut rule: SymbolRoutingRule,
        expected_version: Option<u64>,
    ) -> anyhow::Result<SymbolRoutingRule> {
        rule.symbol = rule.symbol.trim().to_uppercase();
        let next_ver = {
            let guard = self.rules.read();
            match guard.get(&rule.symbol) {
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
                            }
                            .into());
                        }
                    }
                    1
                }
            }
        };
        rule.version = next_ver;
        self.persist_rule(&rule)?;
        self.rules.write().insert(rule.symbol.clone(), rule.clone());
        Ok(rule)
    }

    pub fn delete_rule(&self, symbol: &str) -> bool {
        let key = symbol.to_uppercase();
        if let Some(ref store) = self.db {
            if store.delete_rule(&key).is_err() {
                return false;
            }
        }
        self.rules.write().remove(&key).is_some()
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
                        if opp.effective_ranking_bps() < min_override {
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
