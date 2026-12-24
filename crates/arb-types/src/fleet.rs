use std::collections::BTreeMap;

use hmac::{Hmac, Mac};
use k256::ecdsa::SigningKey;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest as Sha2Digest, Sha256};
use sha3::Keccak256;
use uuid::Uuid;

use crate::cluster::ClusterRuntimeSnapshot;
use crate::market::{ExchangeId, InstrumentType};
use crate::order::{ExecutionReport, Side};
use crate::strategy::{ArbitrageOpportunity, PlannedLeg};

/// Lifecycle health state of an autonomous `arb-worker` execution node.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerNodeStatus {
    #[default]
    Online,
    /// Graceful maintenance drain: refuses new entries, finishes in-flight dual-leg orders, migrates strategies away.
    Draining,
    /// Drain completed; 0 active leases or open legs — safe to power down container/host.
    Drained,
    /// Missed heartbeat past `heartbeat_timeout_ms`; leases revoked and failed over with incremented `lease_epoch`.
    Offline,
}

/// Commercial strategy placement policy managed by `ClusterFleetCoordinator`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacementPolicy {
    /// Automatically schedules onto the online worker with the lowest measured RTT to the strategy's primary exchange.
    #[default]
    LatencyAffinity,
    /// Automatically balances onto the online worker with the lowest CPU & assigned-strategy utilization score.
    LeastLoaded,
    /// Operator explicitly pinned this strategy to a target `node_id` (still eligible for emergency dead-node failover if enabled).
    ManualPin,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueLatencyProbe {
    pub exchange: ExchangeId,
    pub rtt_ms: u64,
}

/// Per-node sliced risk quota distributed dynamically by the Control Plane so `N` worker nodes
/// can never collectively breach global cluster exposure or daily drawdown limits.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeRiskQuota {
    pub max_order_notional_usd: Decimal,
    pub allocated_exposure_quota_usd: Decimal,
    pub allocated_drawdown_budget_usd: Decimal,
    #[serde(default)]
    pub global_trading_paused: bool,
    pub global_kill_switch: bool,
    pub global_kill_reason: Option<String>,
}

impl Default for NodeRiskQuota {
    fn default() -> Self {
        Self {
            max_order_notional_usd: dec!(5000),
            allocated_exposure_quota_usd: dec!(25000),
            allocated_drawdown_budget_usd: dec!(500),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        }
    }
}

/// 同步至工作节点的单交易对细粒度路由与方向封禁规则（杜绝跨币对 `allowed_exchanges` 取并集越权路由）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SymbolRoutingRuleSync {
    pub symbol: String,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub allowed_exchanges: Vec<ExchangeId>,
    #[serde(default)]
    pub blocked_directions: Vec<String>,
    #[serde(default = "default_true_flag")]
    pub allow_spot: bool,
    #[serde(default = "default_true_flag")]
    pub allow_perp: bool,
}

fn default_true_flag() -> bool {
    true
}

/// 手续费率权威来源分级：交易所接口精准返回 > 真实成交回执回收校准 > 交易所公开 VIP0 保守基线 > 本地模拟自定义。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeeRateOrigin {
    ExchangeApi,
    FillHarvested,
    #[default]
    Vip0Baseline,
    PaperCustom,
}

/// 单个交易对在特定市场（现货/永续）的精准 Maker/Taker 费率覆盖项（单位 bps，支持负数返佣）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SymbolFeeOverride {
    pub symbol: String,
    pub instrument: InstrumentType,
    pub maker_bps: Decimal,
    pub taker_bps: Decimal,
    pub origin: FeeRateOrigin,
    #[serde(default)]
    pub updated_at_ms: i64,
}

/// 自动读取或按交易所标准档位推导的账户费率与限频画像（所有费率单位为基点 `bps`，负数表示 Maker 返佣）。
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct DetectedAccountFeeProfile {
    pub vip_tier: Option<String>,
    pub spot_maker_bps: Option<Decimal>,
    pub spot_taker_bps: Option<Decimal>,
    pub perp_maker_bps: Option<Decimal>,
    pub perp_taker_bps: Option<Decimal>,
    pub max_orders_per_sec: Option<u32>,
    pub rest_weight_per_min: Option<u32>,
    /// 数据来源：`"exchange_api"` 表示来自交易所实时签名接口，`"venue_default"` 表示该交易所公开 VIP0 默认费率。
    pub source: String,
    /// 现货费率权威来源分级。
    #[serde(default)]
    pub spot_fee_origin: FeeRateOrigin,
    /// 永续费率权威来源分级。
    #[serde(default)]
    pub perp_fee_origin: FeeRateOrigin,
    /// 交易所接口自动探测到的平台币抵扣手续费开关状态（未开放探测时为 `None`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform_token_fee_discount: Option<bool>,
    /// 与账户四维基线不同的币对专属精准费率覆盖列表。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub symbol_overrides: Vec<SymbolFeeOverride>,
}

/// 返回各交易所公开标准 VIP0 费率与保守限频默认值（用于接口不可达或未提供费率字段时的安全基线）。
pub fn default_venue_fee_profile(exchange: ExchangeId) -> DetectedAccountFeeProfile {
    let (tier, sm, st, pm, pt, max_ord, weight) = match exchange {
        ExchangeId::Binance => ("VIP0", dec!(10.0), dec!(10.0), dec!(2.0), dec!(5.0), 10, 2400),
        ExchangeId::Okx => ("OKX Lv1", dec!(8.0), dec!(10.0), dec!(2.0), dec!(5.0), 20, 1200),
        ExchangeId::Bybit => ("VIP0", dec!(10.0), dec!(10.0), dec!(2.0), dec!(5.5), 20, 1200),
        ExchangeId::Hyperliquid => (
            "Base Tier",
            dec!(4.0),
            dec!(7.0),
            dec!(1.5),
            dec!(4.5),
            20,
            1200,
        ),
        ExchangeId::Astralx => ("VIP0", dec!(10.0), dec!(10.0), dec!(2.0), dec!(5.0), 10, 1200),
        ExchangeId::Hotcoin => ("VIP0", dec!(20.0), dec!(20.0), dec!(2.0), dec!(6.0), 10, 1200),
    };
    DetectedAccountFeeProfile {
        vip_tier: Some(tier.to_string()),
        spot_maker_bps: Some(sm),
        spot_taker_bps: Some(st),
        perp_maker_bps: Some(pm),
        perp_taker_bps: Some(pt),
        max_orders_per_sec: Some(max_ord),
        rest_weight_per_min: Some(weight),
        source: "venue_default".to_string(),
        spot_fee_origin: FeeRateOrigin::Vip0Baseline,
        perp_fee_origin: FeeRateOrigin::Vip0Baseline,
        platform_token_fee_discount: None,
        symbol_overrides: Vec::new(),
    }
}

/// 交易所级权威四维手续费率快照（由管控面从主用账户实时同步并下发执行节点，单位：bps，支持负数 Maker 返佣）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueFeeSchedule {
    pub exchange: ExchangeId,
    pub spot_maker_bps: Decimal,
    pub spot_taker_bps: Decimal,
    pub perp_maker_bps: Decimal,
    pub perp_taker_bps: Decimal,
    /// 与交易所基准费率不同的币对专属或成交校准费率覆盖项。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub symbol_overrides: Vec<SymbolFeeOverride>,
}

/// 子账户专属 VIP 费率覆盖配置（下发至执行节点供定价与事前风控精确核算真实净边际）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountFeeOverride {
    pub account_id: String,
    pub exchange: ExchangeId,
    #[serde(default)]
    pub spot_maker_bps: Option<Decimal>,
    #[serde(default)]
    pub spot_taker_bps: Option<Decimal>,
    #[serde(default)]
    pub perp_maker_bps: Option<Decimal>,
    #[serde(default)]
    pub perp_taker_bps: Option<Decimal>,
    /// 该子账户是否开启平台币（如 BNB）手续费抵扣。
    #[serde(default)]
    pub platform_token_fee_discount: bool,
    /// 该子账户专属的币对级精准或成交校准费率覆盖项。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub symbol_overrides: Vec<SymbolFeeOverride>,
}

/// 由 `arb-reconciler -> arb-control-plane -> arb-worker` 全链路水合的实盘子账户真实资产与合约保证金快照。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HydratedAccountBalance {
    pub account_id: String,
    pub exchange: ExchangeId,
    #[serde(default)]
    pub spot_balances: BTreeMap<String, Decimal>,
    #[serde(default)]
    pub perp_collateral_usd: Decimal,
    /// 不含未实现浮盈亏（`uPnL`）的合约已实现钱包纯现金余额（USD）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_wallet_balance_usd: Option<Decimal>,
    /// 含未实现浮盈亏（`uPnL`）的合约账户总权益（USD）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_equity_usd: Option<Decimal>,
    #[serde(default)]
    pub perp_positions: BTreeMap<String, Decimal>,
    /// 各在途永续合约币对的交易所权威开仓均价映射（`symbol -> entry_price`，供水合保留均价与保证金）。
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub perp_entry_prices: BTreeMap<String, Decimal>,
    /// 各在途永续合约币对的交易所权威已占用初始保证金映射（`symbol -> margin_used_usd`，确保重启平仓/补平 1:1 释放真实占用保证金）。
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub perp_used_margins_usd: BTreeMap<String, Decimal>,
    /// 当前对账快照同拍已观测到的订单级累计成交量索引（`cid:<client_order_id>` 与 `oid:<exchange_order_id>` -> `filled_qty`，供启动期 Crash-WAL 执行订单级幂等差额补记）。
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub synced_order_filled_qty: BTreeMap<String, Decimal>,
    #[serde(default)]
    pub synced_at_ms: i64,
}

/// 管控面向持有租约的唯一 `arb-worker` 下推的强类型控制/平仓意图（彻底废除管控面越权双脑直发市价单）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum WorkerControlCommand {
    /// 毫秒级紧急停机指令：阻断一切新开仓，可选并发撤销全所驻留挂单，同时保持 `<15%` 强平护盾只减仓逃生通道畅通。
    EmergencyKillSwitch {
        command_id: Uuid,
        active: bool,
        cancel_all_open_orders: bool,
        reason: String,
    },
    /// 两阶段租约迁移第 1 阶段撤销指令：旧节点立即围栏停发新单、撤销挂单并排空在途腿后回传 ACK，管控面方可向新节点激活租约。
    RevokeStrategyLease {
        command_id: Uuid,
        instance_id: String,
        revoked_lease_epoch: u64,
        cancel_resting_orders: bool,
        reason: String,
    },
    /// 委托持有租约与本地 Crash-WAL 的工作节点在有界滑点保护下安全平掉指定策略/子账户头寸。
    UnwindPositions {
        command_id: Uuid,
        instance_id: Option<String>,
        account_id: Option<String>,
        exchange: Option<ExchangeId>,
        symbol: Option<String>,
        close_perp: bool,
        liquidate_spot: bool,
        max_slippage_bps: Decimal,
        reason: String,
    },
    /// 远程解封工作节点上因尾延迟异常隔离的 P99 策略/分片沙箱。
    ResetP99Sandbox {
        command_id: Uuid,
        sandbox_id: String,
        reason: String,
    },
}

/// 工作节点执行完 `WorkerControlCommand` 后回传给管控面的幂等执行确认回执。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerControlCommandAck {
    pub command_id: Uuid,
    pub node_id: String,
    pub node_lease_epoch: u64,
    #[serde(default)]
    pub instance_id: Option<String>,
    #[serde(default)]
    pub revoked_lease_epoch: Option<u64>,
    pub success: bool,
    #[serde(default)]
    pub closed_legs_count: usize,
    #[serde(default)]
    pub canceled_orders_count: usize,
    pub message: String,
    pub completed_at_ms: i64,
}

/// K 线实盘 OMS 策略机会路由统一前缀（与高频微观量化策略机会物理正交隔离）。
pub const KLINE_OMS_ROUTE_PREFIX: &str = "kline_oms:";
/// K 线实盘 OMS 策略实例 ID 统一前缀（与 `kline_trials` 模拟账本命名空间隔离）。
pub const KLINE_OMS_INSTANCE_PREFIX: &str = "oms-kline-";

/// 服务端 CSPRNG 私钥签封的 K 线闭环前向实盘准入封条（绑定代码指纹、参数指纹、OOS 过关等级、名义上限与起始 K 线锚点）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KlineLiveAdmissionSeal {
    pub source_strategy_id: String,
    pub family_key: String,
    pub timeframe: String,
    pub venue: ExchangeId,
    pub symbol: String,
    pub candidate_json: String,
    pub kline_code_sha256: String,
    pub kline_params_sha256: String,
    pub screening_run_id: String,
    pub gates_passed: u8,
    pub passed_all_six: bool,
    pub oos_net_return_pct: Decimal,
    pub oos_max_drawdown_pct: Decimal,
    pub oos_sharpe: Decimal,
    pub oos_trades: u32,
    pub max_notional_usd: Decimal,
    pub anchor_bar_close_ms: i64,
    pub sealed_at_ms: i64,
    pub valid_until_ms: i64,
    pub server_seal_hmac: String,
}

impl KlineLiveAdmissionSeal {
    /// 从集群共享主密钥派生域隔离的 256 位 K 线实盘封条签章子密钥（空密钥返回 `None` 触发 Fail-Closed）。
    fn derive_seal_hmac_subkey(cluster_secret: &str) -> Option<[u8; 32]> {
        type HmacSha256 = Hmac<Sha256>;
        let trimmed = cluster_secret.trim();
        if trimmed.is_empty() {
            return None;
        }
        let mut mac = <HmacSha256 as Mac>::new_from_slice(b"arb_kline_live_seal_kdf_v2")
            .expect("valid HMAC domain salt");
        mac.update(trimmed.as_bytes());
        let digest = mac.finalize().into_bytes();
        let mut out = [0u8; 32];
        out.copy_from_slice(&digest);
        Some(out)
    }

    /// 生成供服务端与工作节点统一 HMAC-SHA256 签章与验签的规范化全字段载荷（单一纯净版本 `arb_kline_live_seal_v2`，覆盖 `sealed_at_ms`、`valid_until_ms`、`candidate_json` 摘要等全部安全绑定字段）。
    pub fn seal_signing_payload(&self, instance_id: &str) -> String {
        let mut cand_hasher = Sha256::new();
        Sha2Digest::update(&mut cand_hasher, self.candidate_json.as_bytes());
        let cand_sha256 = hex::encode(Sha2Digest::finalize(cand_hasher));
        format!(
            "arb_kline_live_seal_v2:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}",
            instance_id.trim(),
            self.source_strategy_id.trim(),
            self.family_key.trim(),
            self.timeframe.trim(),
            self.venue.as_str(),
            self.symbol.trim().to_ascii_uppercase(),
            cand_sha256,
            self.kline_code_sha256.trim(),
            self.kline_params_sha256.trim(),
            self.screening_run_id.trim(),
            self.gates_passed,
            self.passed_all_six,
            self.oos_net_return_pct.normalize(),
            self.oos_max_drawdown_pct.normalize(),
            self.oos_sharpe.normalize(),
            self.oos_trades,
            self.max_notional_usd.normalize(),
            self.anchor_bar_close_ms,
            self.sealed_at_ms,
            self.valid_until_ms,
        )
    }

    /// 使用集群密钥派生的域隔离子密钥对全字段载荷执行权威 HMAC-SHA256 签章（`hmac-sha256:<hex>`）；输入缺失时清空签名触发下游 Fail-Closed。
    pub fn sign_hmac_sha256(&mut self, instance_id: &str, cluster_secret: &str) {
        type HmacSha256 = Hmac<Sha256>;
        if instance_id.trim().is_empty() {
            self.server_seal_hmac.clear();
            return;
        }
        let Some(subkey) = Self::derive_seal_hmac_subkey(cluster_secret) else {
            self.server_seal_hmac.clear();
            return;
        };
        let payload = self.seal_signing_payload(instance_id);
        let mut mac = <HmacSha256 as Mac>::new_from_slice(&subkey).expect("32-byte HMAC key");
        mac.update(payload.as_bytes());
        self.server_seal_hmac = format!("hmac-sha256:{}", hex::encode(mac.finalize().into_bytes()));
    }

    /// 唯一权威 K 线实盘封条验签门禁：常量时间校验 `server_seal_hmac`、有效期、全 6 关准入、目标交易所/币对归一化及单笔名义金额上限。
    pub fn verify_hmac_sha256(
        &self,
        instance_id: &str,
        cluster_secret: &str,
        expected_venue: ExchangeId,
        expected_symbol: &str,
        order_notional_usd: Decimal,
        now_ms: i64,
    ) -> Result<(), String> {
        type HmacSha256 = Hmac<Sha256>;
        if instance_id.trim().is_empty() {
            return Err("KlineLiveAdmissionSeal instance_id is empty".to_string());
        }
        let subkey = Self::derive_seal_hmac_subkey(cluster_secret).ok_or_else(|| {
            "KlineLiveAdmissionSeal cluster_secret is empty (fail-closed)".to_string()
        })?;
        let hex_sig = self
            .server_seal_hmac
            .strip_prefix("hmac-sha256:")
            .ok_or_else(|| "KlineLiveAdmissionSeal missing hmac-sha256: prefix".to_string())?;
        let sig_bytes = hex::decode(hex_sig)
            .map_err(|_| "KlineLiveAdmissionSeal contains malformed hex signature".to_string())?;
        let payload = self.seal_signing_payload(instance_id);
        let mut mac = <HmacSha256 as Mac>::new_from_slice(&subkey).expect("32-byte HMAC key");
        mac.update(payload.as_bytes());
        mac.verify_slice(&sig_bytes).map_err(|_| {
            "KlineLiveAdmissionSeal HMAC-SHA256 constant-time verification failed".to_string()
        })?;

        if self.sealed_at_ms <= 0 || self.valid_until_ms <= self.sealed_at_ms {
            return Err("KlineLiveAdmissionSeal has invalid seal time window".to_string());
        }
        if self.valid_until_ms <= now_ms {
            return Err(format!(
                "KlineLiveAdmissionSeal expired (valid_until_ms={} <= now_ms={})",
                self.valid_until_ms, now_ms
            ));
        }
        if !self.passed_all_six || self.gates_passed < 6 {
            return Err(format!(
                "KlineLiveAdmissionSeal requires passed_all_six (gates_passed={})",
                self.gates_passed
            ));
        }
        if self.venue != expected_venue {
            return Err(format!(
                "KlineLiveAdmissionSeal venue mismatch: seal={} vs expected={}",
                self.venue, expected_venue
            ));
        }
        let norm_seal_sym = self.symbol.trim().to_ascii_uppercase();
        let norm_exp_sym = expected_symbol.trim().to_ascii_uppercase();
        if norm_seal_sym.is_empty() || norm_seal_sym != norm_exp_sym {
            return Err(format!(
                "KlineLiveAdmissionSeal symbol mismatch: seal='{}' vs expected='{}'",
                self.symbol, expected_symbol
            ));
        }
        if self.max_notional_usd <= Decimal::ZERO {
            return Err("KlineLiveAdmissionSeal max_notional_usd must be > 0".to_string());
        }
        if order_notional_usd <= Decimal::ZERO || order_notional_usd > self.max_notional_usd {
            return Err(format!(
                "KlineLiveAdmissionSeal order_notional_usd ({}) out of seal bound (0, {}]",
                order_notional_usd, self.max_notional_usd
            ));
        }
        Ok(())
    }
}

/// Fencing-leased strategy assignment binding a `StrategyInstance` to an `arb-worker` node.
/// Monotonically increasing `lease_epoch` prevents split-brain duplicate execution during network partitions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyAssignmentLease {
    pub instance_id: String,
    pub strategy_name: String,
    pub archetype_key: String,
    pub stage_key: String,
    pub assigned_node_id: Option<String>,
    pub pinned_node_id: Option<String>,
    pub placement_policy: PlacementPolicy,
    pub primary_venue_affinity: ExchangeId,
    pub lease_epoch: u64,
    pub lease_expires_at_ms: i64,
    /// 相对剩余租约有效毫秒数（供工作节点使用单调递增 `std::time::Instant` 本地计时，彻底消除跨国服务器 NTP 墙钟漂移风险）。
    #[serde(default)]
    pub lease_ttl_remaining_ms: u64,
    pub symbols: Vec<String>,
    #[serde(default)]
    pub account_ids: Vec<String>,
    #[serde(default)]
    pub primary_exchange: Option<ExchangeId>,
    #[serde(default)]
    pub target_exchanges: Vec<ExchangeId>,
    #[serde(default)]
    pub allowed_exchanges: Vec<ExchangeId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub symbol_routing_rules: Vec<SymbolRoutingRuleSync>,
    pub depth_tier_key: String,
    pub min_net_spread_bps: Decimal,
    pub order_notional_usd: Decimal,
    #[serde(default)]
    pub allocated_capital_usd: Decimal,
    pub enabled: bool,
    #[serde(default)]
    pub max_loss_usd: Decimal,
    #[serde(default)]
    pub remaining_loss_budget_usd: Option<Decimal>,
    /// 单策略目标最优永续合约杠杆倍数。
    #[serde(default)]
    pub target_leverage: Decimal,
    /// 暂停新订单开关：开启后拒绝一切新开仓信号，仅维护已有存量仓位与挂单。
    #[serde(default)]
    pub pause_new_orders: bool,
    /// 账户池抢占后分配给该策略各交易所及币对的实际执行账户映射（`"exchange:symbol" -> "account_id"`）。
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub claimed_accounts: BTreeMap<String, String>,
    /// 该租约已核准绑定的样本外校准模型哈希（`None` 时实盘新开仓总闸一律拒绝）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_model_hash: Option<String>,
    /// 该租约已核准绑定的真实成本模型版本标识（`None` 时实盘新开仓总闸一律拒绝）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_cost_model_version: Option<String>,
    /// K 线信号策略升级到主 OMS 实盘时携带的服务端签封准入封条（存在时仅匹配本实例专属 `kline_oms:<instance_id>:` 机会）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kline_live_seal: Option<KlineLiveAdmissionSeal>,
}

/// 交易所密钥权限域编译期分级：
/// - `TradingOnlyAgent`：零提币权限的纯交易子密钥 / Hyperliquid API Wallet Agent 子密钥（唯一允许同步下发至 `arb-worker` 的权限域）；
/// - `ReadOnlyObserver`：纯只读对账密钥（禁止下发执行节点签名交易）；
/// - `TreasuryVaultMaster`：具备提币或链上金库申赎权限的主钥（如 Hyperliquid L1 主钱包私钥，仅允许驻留控制面 HLP 专用独立结构，物理禁止进入 Worker 凭据同步契约）。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyPrivilegeScope {
    #[default]
    TradingOnlyAgent,
    ReadOnlyObserver,
    TreasuryVaultMaster,
}

/// 规范化 20 字节以太坊地址为小写 `0x` + 40 位十六进制字符串。
pub fn normalize_evm_address_hex(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let hex_body = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if hex_body.len() != 40 || !hex_body.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(format!("0x{}", hex_body.to_ascii_lowercase()))
}

/// 从 32 字节 secp256k1 私钥十六进制串派生小写 `0x` 以太坊地址（用于编译期与传输边界拦截 Hyperliquid L1 主钱包私钥）。
pub fn derive_evm_address_from_private_key_hex(raw_secret_hex: &str) -> Option<String> {
    let trimmed = raw_secret_hex.trim();
    if trimmed.is_empty() || trimmed.starts_with("cseal:v2:") {
        return None;
    }
    let clean = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    let key_bytes = hex::decode(clean).ok()?;
    if key_bytes.len() != 32 {
        return None;
    }
    let signing_key = SigningKey::from_slice(&key_bytes).ok()?;
    let uncompressed = signing_key.verifying_key().to_encoded_point(false);
    let pub_bytes = &uncompressed.as_bytes()[1..];
    let mut hasher = Keccak256::new();
    Sha2Digest::update(&mut hasher, pub_bytes);
    let hash = Sha2Digest::finalize(hasher);
    Some(format!("0x{}", hex::encode(&hash[12..32])))
}

/// 检测 Hyperliquid 凭据对中的私钥是否为拥有完整链上提币与金库划转权限的 L1 主钱包私钥（或 `api_key` 缺失合法 40 位 EVM 主钱包地址，严格 Fail-Closed）。
pub fn is_hyperliquid_l1_master_private_key(api_key: &str, api_secret: &str) -> bool {
    let Some(derived_addr) = derive_evm_address_from_private_key_hex(api_secret) else {
        return false;
    };
    let Some(master_addr) = normalize_evm_address_hex(api_key) else {
        // api_key 非合法 40 位十六进制主钱包地址（如空串、"hl-vault" 或错填格式）时一律按违规主钥风险 Fail-Closed 阻断！
        return true;
    };
    derived_addr.eq_ignore_ascii_case(&master_addr)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RawLeasedAccountCredentials {
    account_id: String,
    exchange: ExchangeId,
    #[serde(default)]
    is_testnet: bool,
    api_key: String,
    api_secret: String,
    #[serde(default)]
    passphrase: String,
    #[serde(default)]
    clock_offset_ms: i64,
    #[serde(default)]
    privilege_scope: KeyPrivilegeScope,
}

/// 控制面向执行节点下发的单个实盘子账户纯交易执行凭据包（按 `account_id` 独立路由签名，强制限定 `TradingOnlyAgent` 权限域，序列化/反序列化双向拒绝任何 `TreasuryVaultMaster` 或 Hyperliquid L1 主钱包私钥）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeasedAccountCredentials {
    pub account_id: String,
    pub exchange: ExchangeId,
    pub is_testnet: bool,
    pub api_key: String,
    pub api_secret: String,
    pub passphrase: String,
    pub clock_offset_ms: i64,
    pub privilege_scope: KeyPrivilegeScope,
}

/// 集群向工作节点同步的账户交易凭据契约别名。
pub type FleetAccountCredentialsSync = LeasedAccountCredentials;

impl LeasedAccountCredentials {
    /// 构造经权限域校验的纯交易子账户凭据包；若为 `TreasuryVaultMaster` / `ReadOnlyObserver` 或 Hyperliquid L1 主钱包私钥则直接报错拒绝。
    #[allow(clippy::too_many_arguments)]
    pub fn try_new_trading_only(
        account_id: String,
        exchange: ExchangeId,
        is_testnet: bool,
        api_key: String,
        api_secret: String,
        passphrase: String,
        clock_offset_ms: i64,
    ) -> Result<Self, String> {
        let candidate = Self {
            account_id,
            exchange,
            is_testnet,
            api_key,
            api_secret,
            passphrase,
            clock_offset_ms,
            privilege_scope: KeyPrivilegeScope::TradingOnlyAgent,
        };
        candidate.validate_worker_trading_scope()?;
        Ok(candidate)
    }

    /// 强制校验该凭据包严守 `TradingOnlyAgent` 最小权限边界，绝不夹带提币主钥、非法主钱包地址或 Hyperliquid L1 主钱包私钥（Fail-Closed）。
    pub fn validate_worker_trading_scope(&self) -> Result<(), String> {
        if self.privilege_scope != KeyPrivilegeScope::TradingOnlyAgent {
            return Err(format!(
                "Security Gate: LeasedAccountCredentials for '{}' rejected non-trading privilege scope {:?}",
                self.account_id, self.privilege_scope
            ));
        }
        if self.exchange == ExchangeId::Hyperliquid {
            let Some(master_addr) = normalize_evm_address_hex(&self.api_key) else {
                return Err(format!(
                    "Security Gate: Hyperliquid account '{}' requires a valid 40-hex master wallet address in api_key (fail-closed)",
                    self.account_id
                ));
            };
            let trimmed_secret = self.api_secret.trim();
            if trimmed_secret.is_empty() {
                return Err(format!(
                    "Security Gate: Hyperliquid account '{}' has empty api_secret in Worker credential sync (fail-closed)",
                    self.account_id
                ));
            }
            if !trimmed_secret.starts_with("cseal:v2:") {
                let Some(agent_addr) = derive_evm_address_from_private_key_hex(trimmed_secret)
                else {
                    return Err(format!(
                        "Security Gate: Hyperliquid account '{}' api_secret is not a valid 32-byte secp256k1 agent private key (fail-closed)",
                        self.account_id
                    ));
                };
                if agent_addr.eq_ignore_ascii_case(&master_addr)
                    || is_hyperliquid_l1_master_private_key(&self.api_key, trimmed_secret)
                {
                    return Err(format!(
                        "Security Gate: Hyperliquid L1 master wallet private key on account '{}' is strictly forbidden in Worker credential sync (TreasuryVaultMaster domain violation)",
                        self.account_id
                    ));
                }
            }
        }
        Ok(())
    }
}

impl Serialize for LeasedAccountCredentials {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.validate_worker_trading_scope()
            .map_err(serde::ser::Error::custom)?;
        let raw = RawLeasedAccountCredentials {
            account_id: self.account_id.clone(),
            exchange: self.exchange,
            is_testnet: self.is_testnet,
            api_key: self.api_key.clone(),
            api_secret: self.api_secret.clone(),
            passphrase: self.passphrase.clone(),
            clock_offset_ms: self.clock_offset_ms,
            privilege_scope: self.privilege_scope,
        };
        raw.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for LeasedAccountCredentials {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = RawLeasedAccountCredentials::deserialize(deserializer)?;
        let cred = Self {
            account_id: raw.account_id,
            exchange: raw.exchange,
            is_testnet: raw.is_testnet,
            api_key: raw.api_key,
            api_secret: raw.api_secret,
            passphrase: raw.passphrase,
            clock_offset_ms: raw.clock_offset_ms,
            privilege_scope: raw.privilege_scope,
        };
        cred.validate_worker_trading_scope()
            .map_err(serde::de::Error::custom)?;
        Ok(cred)
    }
}

/// 校验跨所策略的双腿执行路径是否严格符合「主交易所（基准/对冲） + 套利交易所（目标从盘）」角色分工。
pub fn cross_exchange_legs_match_roles(
    archetype_key: &str,
    opp: &ArbitrageOpportunity,
    primary_ex: ExchangeId,
    target_exs: &[ExchangeId],
) -> bool {
    if opp.legs.len() < 2 || target_exs.is_empty() {
        return false;
    }
    match archetype_key {
        "dislocation_wick_sniper" => {
            let (anchor_ex, target_ex) = if opp.route_key.contains("->hedge-") {
                (opp.legs[1].exchange, opp.legs[0].exchange)
            } else {
                (opp.legs[0].exchange, opp.legs[1].exchange)
            };
            anchor_ex == primary_ex && target_exs.contains(&target_ex)
        }
        "spatial_maker_taker" | "lead_lag_maker_basis_mr" => {
            // 被动做市优先策略：leg[0] 恒为目标从盘被动挂单腿，leg[1] 恒为主盘锚定吃单腿
            let maker_ex = opp.legs[0].exchange;
            let anchor_ex = opp.legs[1].exchange;
            anchor_ex == primary_ex && target_exs.contains(&maker_ex)
        }
        "spatial_taker_taker"
        | "perp_spatial_taker"
        | "perp_basis_mean_reversion"
        | "cross_perp_funding_arb"
        | "vip_volume_rebalance_assist" => {
            let leg0 = opp.legs[0].exchange;
            let leg1 = opp.legs[1].exchange;
            (leg0 == primary_ex && target_exs.contains(&leg1))
                || (leg1 == primary_ex && target_exs.contains(&leg0))
        }
        _ => true,
    }
}

fn triangular_legs_within_symbol_scope(allowed_symbols: &[String], opp: &ArbitrageOpportunity) -> bool {
    use crate::market::split_symbol;
    if allowed_symbols.is_empty() || opp.legs.is_empty() {
        return false;
    }
    let mut allowed_assets = std::collections::HashSet::with_capacity(allowed_symbols.len() * 2);
    for sym in allowed_symbols {
        if let Some((b, q)) = split_symbol(sym) {
            allowed_assets.insert(b.to_ascii_uppercase());
            allowed_assets.insert(q.to_ascii_uppercase());
        }
    }
    let mut has_direct_pair = false;
    for leg in &opp.legs {
        if allowed_symbols.contains(&leg.symbol) {
            has_direct_pair = true;
            continue;
        }
        let Some((b, q)) = split_symbol(&leg.symbol) else {
            return false;
        };
        if !allowed_assets.contains(&b.to_ascii_uppercase())
            || !allowed_assets.contains(&q.to_ascii_uppercase())
        {
            return false;
        }
    }
    has_direct_pair
}

fn leg_violates_blocked_direction(rule: &SymbolRoutingRuleSync, leg: &PlannedLeg) -> bool {
    let ex_str = leg.exchange.as_str();
    let side_str = match leg.side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    };
    let inst_str = leg.instrument.as_str();
    for raw in &rule.blocked_directions {
        let token = raw.trim().to_ascii_lowercase();
        if token.is_empty() {
            continue;
        }
        let matches_token = token == "all"
            || token == side_str
            || token == inst_str
            || (token == "long_perp" && leg.instrument == InstrumentType::Perp && leg.side == Side::Buy)
            || (token == "short_perp" && leg.instrument == InstrumentType::Perp && leg.side == Side::Sell)
            || token == format!("{}_{}", side_str, inst_str)
            || token == format!("{}:{}", ex_str, side_str)
            || token == format!("{}:{}_{}", ex_str, side_str, inst_str);
        if matches_token {
            return true;
        }
    }
    false
}

impl StrategyAssignmentLease {
    /// 基于强类型 `AlgorithmId` 执行六维租约匹配校验（启停门禁 × 子算法 × 全腿交易对范围 × 单币对路由与方向封禁 × 主从交易所角色 × 最低净利门槛）。
    /// 当 `opp.is_reduce_only_exit()` 为 `true` 时，即使 `enabled == false` 或 `pause_new_orders == true` 也允许匹配该租约以安全平掉存量敞口。
    pub fn matches_opportunity(&self, opp: &ArbitrageOpportunity) -> bool {
        use crate::strategy::{AlgorithmId, StrategyKind};

        if !opp.is_reduce_only_exit() && (!self.enabled || self.pause_new_orders) {
            return false;
        }
        // K 线闭环实盘机会与常规微观量化机会物理正交隔离，严禁跨类型误配。
        let is_kline_opp = opp.route_key.starts_with(KLINE_OMS_ROUTE_PREFIX);
        if self.kline_live_seal.is_some() {
            let expected_prefix = format!("{}{}:", KLINE_OMS_ROUTE_PREFIX, self.instance_id);
            if !opp.route_key.starts_with(&expected_prefix) {
                return false;
            }
        } else if is_kline_opp {
            return false;
        }
        let Some(lease_algo) = AlgorithmId::from_archetype_key(&self.archetype_key) else {
            return false;
        };
        let opp_algo = opp.resolved_algorithm();
        if !AlgorithmId::lease_accepts_opportunity(lease_algo, opp_algo) {
            return false;
        }

        let sym_matches = if opp.strategy == StrategyKind::Triangular {
            triangular_legs_within_symbol_scope(&self.symbols, opp)
        } else {
            !opp.legs.is_empty() && opp.legs.iter().all(|l| self.symbols.contains(&l.symbol))
        };
        if !sym_matches {
            return false;
        }

        if let Some(primary_ex) = self.primary_exchange {
            let enforce_roles = !self.target_exchanges.is_empty()
                && matches!(
                    lease_algo,
                    AlgorithmId::SpatialTakerTaker
                        | AlgorithmId::SpatialMakerTaker
                        | AlgorithmId::PerpSpatialTaker
                        | AlgorithmId::PerpBasisMeanReversion
                        | AlgorithmId::LeadLagMakerBasisMr
                        | AlgorithmId::CrossPerpFundingArb
                        | AlgorithmId::VipVolumeRebalanceAssist
                        | AlgorithmId::DislocationWickSniper
                );
            if enforce_roles
                && !cross_exchange_legs_match_roles(
                    lease_algo.archetype_key(),
                    opp,
                    primary_ex,
                    &self.target_exchanges,
                )
            {
                return false;
            }
        }

        if !self.allowed_exchanges.is_empty()
            && !opp
                .legs
                .iter()
                .all(|leg| self.allowed_exchanges.contains(&leg.exchange))
        {
            return false;
        }

        if !self.symbol_routing_rules.is_empty() {
            for leg in &opp.legs {
                if let Some(rule) = self
                    .symbol_routing_rules
                    .iter()
                    .find(|r| r.symbol.eq_ignore_ascii_case(&leg.symbol))
                {
                    if !opp.is_reduce_only_exit() && !rule.enabled {
                        return false;
                    }
                    if !rule.allowed_exchanges.is_empty()
                        && !rule.allowed_exchanges.contains(&leg.exchange)
                    {
                        return false;
                    }
                    if leg.instrument == InstrumentType::Spot && !rule.allow_spot {
                        return false;
                    }
                    if leg.instrument == InstrumentType::Perp && !rule.allow_perp {
                        return false;
                    }
                    if !opp.is_reduce_only_exit() && leg_violates_blocked_direction(rule, leg) {
                        return false;
                    }
                }
            }
        }

        if opp.is_reduce_only_exit() {
            return true;
        }
        opp.effective_ranking_bps() >= self.min_net_spread_bps
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerNodeInfo {
    pub node_id: String,
    pub hostname: String,
    pub region: String,
    pub zone: String,
    pub listen_addr: String,
    pub status: WorkerNodeStatus,
    pub worker_shards: usize,
    pub cpu_usage_pct: Decimal,
    pub memory_mb: u64,
    pub active_ws_streams: usize,
    pub venue_latencies: Vec<VenueLatencyProbe>,
    pub tags: Vec<String>,
    pub assigned_instance_ids: Vec<String>,
    pub lease_epoch: u64,
    pub lease_expires_at_ms: i64,
    pub last_heartbeat_ms: i64,
    pub registered_at_ms: i64,
    pub risk_quota: NodeRiskQuota,
    pub processed_ticks_total: u64,
    pub opportunities_total: u64,
    pub fills_total: u64,
    pub realized_pnl_usd: Decimal,
    pub current_exposure_usd: Decimal,
    pub outbox_buffered: usize,
    #[serde(default)]
    pub in_flight_legs: usize,
    #[serde(default)]
    pub active_exposure_instance_ids: Vec<String>,
    pub binary_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailoverAuditEvent {
    pub event_id: Uuid,
    pub timestamp_ms: i64,
    pub instance_id: String,
    pub strategy_name: String,
    pub from_node_id: String,
    pub to_node_id: String,
    pub new_lease_epoch: u64,
    pub trigger_reason: String,
}

// ================= Worker <-> Control-API Internal RPC Payloads =================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerRegisterRequest {
    pub node_id: String,
    pub hostname: String,
    pub region: String,
    pub zone: String,
    pub listen_addr: String,
    pub worker_shards: usize,
    pub venue_latencies: Vec<VenueLatencyProbe>,
    pub tags: Vec<String>,
    pub binary_version: String,
}

/// Per-coin wallet deposit & withdrawal health on a single exchange (independent of trading pair).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssetWalletStatus {
    pub exchange: ExchangeId,
    pub asset: String,
    pub deposit_enabled: bool,
    pub withdraw_enabled: bool,
    #[serde(default)]
    pub open_chains: Vec<String>,
}

/// 控制面向执行节点实时下发的行情订阅治理配置快照（确保 `PUT /api/admin/subscriptions/config` 在全部 Worker 节点真实生效）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionGovernorSync {
    pub default_depth_tier: String,
    pub default_push_speed: String,
    pub max_streams_per_ws_shard: usize,
    pub subscribe_batch_size: usize,
    pub subscribe_batch_interval_ms: u64,
    pub auto_prune_unused_topics: bool,
}

/// 控制面向执行节点实时下发的交易对合约乘数/步长/精度覆盖项（确保 `PUT /api/admin/catalog/spec` 在全部 Worker 节点真实生效）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogSpecOverrideSync {
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub base_asset: String,
    pub quote_asset: String,
    pub price_tick: Decimal,
    pub qty_step: Decimal,
    pub min_qty: Decimal,
    pub min_notional_usd: Decimal,
    pub contract_multiplier: Decimal,
    pub funding_interval_hours: u32,
}

/// Hot-synced runtime parameters & internal execution credentials pushed from `arb-admin-api`
/// to leased `arb-worker` nodes over the authenticated `X-Cluster-Node-Token` control channel.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct WorkerRuntimeConfigSync {
    pub execution_mode: String,
    pub feed_mode: String,
    pub spatial_min_net_spread_bps: Decimal,
    pub spatial_target_notional_usd: Decimal,
    pub spatial_slippage_buffer_bps: Decimal,
    pub enable_maker_taker: bool,
    pub enable_perp_basis: bool,
    pub funding_min_rate_bps: Decimal,
    pub funding_min_apr_pct: Decimal,
    pub funding_target_notional_usd: Decimal,
    pub triangular_min_net_profit_bps: Decimal,
    pub triangular_target_notional_usd: Decimal,
    pub dislocation_min_bps: Decimal,
    pub dislocation_target_notional_usd: Decimal,
    /// 各交易所权威四维手续费率快照（现货/永续 × Maker/Taker，单位 bps）。
    #[serde(default)]
    pub venue_fees: Vec<VenueFeeSchedule>,
    #[serde(default)]
    pub isolated_venues: Vec<ExchangeId>,
    #[serde(default)]
    pub wallet_overrides: Vec<AssetWalletStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binance_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binance_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub okx_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub okx_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub okx_passphrase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bybit_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bybit_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub astralx_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub astralx_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hotcoin_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hotcoin_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hyperliquid_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hyperliquid_secret: Option<String>,
    /// 实盘当前各交易所真实非零永续合约净头寸快照，空集合必须原样下发以清空工作节点残留持仓。
    #[serde(default)]
    pub live_perp_positions: Vec<(ExchangeId, String, Decimal)>,
    /// 可恢复资金费率生命周期的组合，依次为币对、多所、空所、每腿数量。
    #[serde(default)]
    pub funding_perp_pairs: Vec<(String, ExchangeId, ExchangeId, Decimal)>,
    /// 实盘核验通过的策略实例、交易所和合约币对，空集合禁止新增合约仓位。
    #[serde(default)]
    pub verified_perps: Vec<(String, ExchangeId, String)>,
    /// 实盘核验通过的合约授权及对应抢占到的执行账户 `(instance_id, exchange, symbol, account_id)`。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verified_perp_accounts: Vec<(String, ExchangeId, String, String)>,
    /// 当前节点承载租约所抢占到的全部实盘子账户凭据字典（`account_id -> LeasedAccountCredentials`）。
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub account_credentials: BTreeMap<String, LeasedAccountCredentials>,
    /// 由 `arb-reconciler` 权威同步并下发至工作节点的子账户真实现货、永续保证金及净头寸快照。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hydrated_accounts: Vec<HydratedAccountBalance>,
    /// 交易所级聚合真实现货余额快照（供实盘未分拆子账户池水合，彻底废除 `--mode live` 读取仿真假钱）。
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub exchange_spot_balances: BTreeMap<ExchangeId, BTreeMap<String, Decimal>>,
    /// 子账户专属 VIP 手续费率覆盖列表。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub account_fee_overrides: Vec<AccountFeeOverride>,
    /// 经样本外审计核准的模型与成本版本注册表快照（下发至工作节点供 T0 `entry_admission` 零网络核验）。
    #[serde(default)]
    pub validation_store: crate::admission::ValidationStore,
    /// 由专职 `arb-data-node` 训练晋升并经管控面复核通过的全局最新 GBDT 模型代数。
    #[serde(default)]
    pub promoted_gbdt_generation: u64,
    /// 由专职 `arb-data-node` 广播的全局最新 GBDT 模型序列化 JSON（工作节点纯内存无锁热切换，零本地落盘）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promoted_gbdt_model_json: Option<String>,
    /// 各策略实例自定义参数字典（`instance_id -> params JSON`，供执行节点注入 `StrategyPluginEvalContext`）。
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub instance_params: BTreeMap<String, serde_json::Value>,
    /// 控制面统一下发的订阅治理配置（非空时动态更新执行节点 `SubscriptionGovernor`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_governor: Option<SubscriptionGovernorSync>,
    /// 控制面手工覆盖的合约规格与乘数列表（非空时同步覆盖执行节点本地 `InstrumentCatalog`）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub catalog_spec_overrides: Vec<CatalogSpecOverrideSync>,
    /// 控制面下发的目标活跃执行分片数治理上限。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_worker_shards: Option<usize>,
}

impl WorkerRuntimeConfigSync {
    /// 校验并物理剥离任何违规混入执行节点配置同步包的 Hyperliquid L1 主钱包私钥、非法主钱包地址与非 `TradingOnlyAgent` 凭据。
    pub fn enforce_worker_trading_only_keys(&mut self) -> Result<(), String> {
        if let Some(ref hl_sec) = self.hyperliquid_secret {
            let trimmed_sec = hl_sec.trim();
            if !trimmed_sec.is_empty() {
                let hl_key = self.hyperliquid_key.as_deref().unwrap_or("");
                let invalid = match normalize_evm_address_hex(hl_key) {
                    None => true,
                    Some(master_addr) => {
                        if trimmed_sec.starts_with("cseal:v2:") {
                            false
                        } else {
                            match derive_evm_address_from_private_key_hex(trimmed_sec) {
                                None => true,
                                Some(agent_addr) => {
                                    agent_addr.eq_ignore_ascii_case(&master_addr)
                                        || is_hyperliquid_l1_master_private_key(hl_key, trimmed_sec)
                                }
                            }
                        }
                    }
                };
                if invalid {
                    self.hyperliquid_secret = None;
                    return Err(
                        "Security Gate: stripped invalid or Hyperliquid L1 master wallet private key from WorkerRuntimeConfigSync (fail-closed)"
                            .to_string(),
                    );
                }
            }
        }
        for cred in self.account_credentials.values() {
            cred.validate_worker_trading_scope()?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerHeartbeatRequest {
    pub node_id: String,
    pub cpu_usage_pct: Decimal,
    pub memory_mb: u64,
    pub worker_shards: usize,
    pub active_ws_streams: usize,
    pub venue_latencies: Vec<VenueLatencyProbe>,
    pub processed_ticks_total: u64,
    pub opportunities_total: u64,
    pub fills_total: u64,
    pub realized_pnl_usd: Decimal,
    pub current_exposure_usd: Decimal,
    pub outbox_buffered: usize,
    pub in_flight_legs: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_exposure_instance_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard_runtime: Option<ClusterRuntimeSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub command_acks: Vec<WorkerControlCommandAck>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerCommandSyncResponse {
    pub ok: bool,
    pub node_id: String,
    pub status: WorkerNodeStatus,
    pub config_version: u64,
    pub node_lease_epoch: u64,
    pub lease_expires_at_ms: i64,
    /// 相对剩余租约有效毫秒数（工作节点据此采用本机单调时钟 `Instant` 维护围栏，彻底免疫跨国 NTP 时钟偏移）。
    #[serde(default)]
    pub lease_ttl_remaining_ms: u64,
    pub drain_requested: bool,
    pub risk_quota: NodeRiskQuota,
    pub assigned_leases: Vec<StrategyAssignmentLease>,
    #[serde(default)]
    pub pending_sim_scenarios: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub control_commands: Vec<WorkerControlCommand>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_config: Option<WorkerRuntimeConfigSync>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerTelemetryPushRequest {
    pub node_id: String,
    pub node_lease_epoch: u64,
    pub opportunities: Vec<ArbitrageOpportunity>,
    pub executions: Vec<ExecutionReport>,
    pub realized_pnl_usd: Decimal,
    pub current_exposure_usd: Decimal,
    pub processed_ticks_total: u64,
    pub active_ws_streams: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub command_acks: Vec<WorkerControlCommandAck>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerTelemetryAckResponse {
    pub ok: bool,
    pub stale_lease_fenced: bool,
    pub expected_lease_epoch: u64,
    pub message: String,
}

// ================= Admin Fleet Scheduling Requests & Cluster Snapshot =================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssignStrategyNodeRequest {
    pub instance_id: String,
    pub placement_policy: PlacementPolicy,
    pub target_node_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetPolicyUpdateRequest {
    pub auto_failover_enabled: bool,
    pub lease_ttl_ms: i64,
    pub heartbeat_timeout_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetClusterSnapshot {
    pub architecture_mode: String,
    pub separated_frontend_ready: bool,
    pub admin_api_origin: String,
    pub desk_api_origin: String,
    pub online_workers_count: usize,
    pub draining_workers_count: usize,
    pub offline_workers_count: usize,
    pub auto_failover_enabled: bool,
    #[serde(default)]
    pub global_trading_paused: bool,
    pub lease_ttl_ms: i64,
    pub heartbeat_timeout_ms: i64,
    pub cluster_exposure_used_usd: Decimal,
    pub cluster_exposure_limit_usd: Decimal,
    pub cluster_realized_pnl_usd: Decimal,
    pub nodes: Vec<WorkerNodeInfo>,
    pub assignments: Vec<StrategyAssignmentLease>,
    pub recent_failovers: Vec<FailoverAuditEvent>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_kline_seal() -> KlineLiveAdmissionSeal {
        KlineLiveAdmissionSeal {
            source_strategy_id: "BTC_4h_sig1_138".to_string(),
            family_key: "signal1_oscillation_ladder".to_string(),
            timeframe: "4h".to_string(),
            venue: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            candidate_json: r#"{"strategy_id":"BTC_4h_sig1_138"}"#.to_string(),
            kline_code_sha256: "sha256:code123".to_string(),
            kline_params_sha256: "sha256:params456".to_string(),
            screening_run_id: "run-001".to_string(),
            gates_passed: 6,
            passed_all_six: true,
            oos_net_return_pct: dec!(18.25),
            oos_max_drawdown_pct: dec!(4.10),
            oos_sharpe: dec!(2.35),
            oos_trades: 42,
            max_notional_usd: dec!(250),
            anchor_bar_close_ms: 1_780_000_000_000,
            sealed_at_ms: 1_780_000_010_000,
            valid_until_ms: 1_780_086_410_000,
            server_seal_hmac: String::new(),
        }
    }

    #[test]
    fn kline_live_seal_v2_signs_and_verifies_all_fields_including_timestamps() {
        let secret = "cluster-strong-hmac-secret-2026";
        let inst_id = "oms-kline-BTC_4h_sig1_138";
        let mut seal = sample_kline_seal();
        assert!(seal
            .seal_signing_payload(inst_id)
            .starts_with("arb_kline_live_seal_v2:"));

        seal.sign_hmac_sha256(inst_id, secret);
        assert!(seal.server_seal_hmac.starts_with("hmac-sha256:"));
        seal.verify_hmac_sha256(
            inst_id,
            secret,
            ExchangeId::Binance,
            "btc/usdt",
            dec!(200),
            1_780_000_500_000,
        )
        .expect("valid v2 seal passes verification");

        // 篡改 valid_until_ms（即使延长到未来）必须立即触发 HMAC 验签失败！
        let mut extended_ttl = seal.clone();
        extended_ttl.valid_until_ms += 60_000;
        assert!(extended_ttl
            .verify_hmac_sha256(
                inst_id,
                secret,
                ExchangeId::Binance,
                "BTC/USDT",
                dec!(200),
                1_780_000_500_000,
            )
            .is_err());

        // 篡改 sealed_at_ms 或 candidate_json 必须立即触发 HMAC 验签失败！
        let mut tampered_sealed_at = seal.clone();
        tampered_sealed_at.sealed_at_ms -= 1;
        assert!(tampered_sealed_at
            .verify_hmac_sha256(
                inst_id,
                secret,
                ExchangeId::Binance,
                "BTC/USDT",
                dec!(200),
                1_780_000_500_000,
            )
            .is_err());

        let mut tampered_cand = seal.clone();
        tampered_cand.candidate_json = r#"{"strategy_id":"TAMPERED"}"#.to_string();
        assert!(tampered_cand
            .verify_hmac_sha256(
                inst_id,
                secret,
                ExchangeId::Binance,
                "BTC/USDT",
                dec!(200),
                1_780_000_500_000,
            )
            .is_err());

        // 过期、超额、非 6 关全过、跨实例重放或交易所/币对不匹配均必须拒绝
        assert!(seal
            .verify_hmac_sha256(
                inst_id,
                secret,
                ExchangeId::Binance,
                "BTC/USDT",
                dec!(251),
                1_780_000_500_000,
            )
            .is_err());
        assert!(seal
            .verify_hmac_sha256(
                inst_id,
                secret,
                ExchangeId::Binance,
                "BTC/USDT",
                dec!(100),
                seal.valid_until_ms,
            )
            .is_err());
        assert!(seal
            .verify_hmac_sha256(
                "oms-kline-OTHER",
                secret,
                ExchangeId::Binance,
                "BTC/USDT",
                dec!(100),
                1_780_000_500_000,
            )
            .is_err());

        let mut five_gates = sample_kline_seal();
        five_gates.gates_passed = 5;
        five_gates.passed_all_six = false;
        five_gates.sign_hmac_sha256(inst_id, secret);
        assert!(five_gates
            .verify_hmac_sha256(
                inst_id,
                secret,
                ExchangeId::Binance,
                "BTC/USDT",
                dec!(100),
                1_780_000_500_000,
            )
            .is_err());
    }

    #[test]
    fn hyperliquid_key_privilege_scope_rejects_l1_master_wallet_in_worker_sync() {
        let master_priv = "0x1111111111111111111111111111111111111111111111111111111111111111";
        let master_addr = derive_evm_address_from_private_key_hex(master_priv).unwrap();
        let agent_priv = "0x2222222222222222222222222222222222222222222222222222222222222222";

        // 1. 合法 API Wallet Agent 子密钥（地址与主钱包不同）允许构造与序列化下发
        let agent_cred = LeasedAccountCredentials::try_new_trading_only(
            "hl-agent-01".to_string(),
            ExchangeId::Hyperliquid,
            false,
            master_addr.clone(),
            agent_priv.to_string(),
            String::new(),
            0,
        )
        .expect("API Wallet Agent subkey is permitted");
        let agent_json = serde_json::to_string(&agent_cred).expect("agent cred serializes");
        let decoded: LeasedAccountCredentials =
            serde_json::from_str(&agent_json).expect("agent cred deserializes");
        assert_eq!(decoded.privilege_scope, KeyPrivilegeScope::TradingOnlyAgent);

        // 2. 尝试将 L1 主钱包私钥塞入 Worker 租约凭据：构造、序列化、反序列化全部被硬门禁阻断！
        assert!(LeasedAccountCredentials::try_new_trading_only(
            "hl-master-leak".to_string(),
            ExchangeId::Hyperliquid,
            false,
            master_addr.clone(),
            master_priv.to_string(),
            String::new(),
            0,
        )
        .is_err());

        let forged_l1_master = LeasedAccountCredentials {
            account_id: "hl-master-forged".to_string(),
            exchange: ExchangeId::Hyperliquid,
            is_testnet: false,
            api_key: master_addr.clone(),
            api_secret: master_priv.to_string(),
            passphrase: String::new(),
            clock_offset_ms: 0,
            privilege_scope: KeyPrivilegeScope::TradingOnlyAgent,
        };
        assert!(serde_json::to_string(&forged_l1_master).is_err());

        // 3. 尝试反序列化携带 `treasury_vault_master` 作用域或 L1 主钥的外部 JSON 同样拒绝！
        let bad_scope_json = serde_json::json!({
            "account_id": "bn-treasury",
            "exchange": "binance",
            "is_testnet": false,
            "api_key": "k",
            "api_secret": "s",
            "passphrase": "",
            "clock_offset_ms": 0,
            "privilege_scope": "treasury_vault_master"
        })
        .to_string();
        assert!(serde_json::from_str::<LeasedAccountCredentials>(&bad_scope_json).is_err());

        // 4. R2-4 #4.1: api_key 为非标准 40 位 hex 地址（如 "hl-vault"）时必须 Fail-Closed 阻断，严禁 .unwrap_or(false) 放行主钱包私钥！
        assert!(is_hyperliquid_l1_master_private_key("hl-vault", master_priv));
        assert!(is_hyperliquid_l1_master_private_key("hl-vault", agent_priv));
        assert!(LeasedAccountCredentials::try_new_trading_only(
            "hl-nonhex-key-bypass".to_string(),
            ExchangeId::Hyperliquid,
            false,
            "hl-vault".to_string(),
            master_priv.to_string(),
            String::new(),
            0,
        )
        .is_err());
        assert!(LeasedAccountCredentials::try_new_trading_only(
            "hl-sealed-bad-key".to_string(),
            ExchangeId::Hyperliquid,
            false,
            "hl-vault".to_string(),
            "cseal:v2:opaque".to_string(),
            String::new(),
            0,
        )
        .is_err());
        assert!(LeasedAccountCredentials::try_new_trading_only(
            "hl-malformed-secret".to_string(),
            ExchangeId::Hyperliquid,
            false,
            master_addr,
            "not-a-32-byte-hex-key".to_string(),
            String::new(),
            0,
        )
        .is_err());
    }

    #[test]
    fn disabled_or_paused_lease_still_matches_reduce_only_exit_escape_intent() {
        use crate::lifecycle::OpportunityIntentKind;
        use crate::order::CURRENT_SCHEMA_VERSION;
        use crate::strategy::{AlgorithmId, StrategyKind};

        let lease = StrategyAssignmentLease {
            instance_id: "live-carry-disabled".to_string(),
            strategy_name: "Carry".to_string(),
            archetype_key: "derivatives_funding_lifecycle".to_string(),
            stage_key: "canary_live".to_string(),
            assigned_node_id: Some("worker-1".to_string()),
            pinned_node_id: None,
            placement_policy: PlacementPolicy::LatencyAffinity,
            primary_venue_affinity: ExchangeId::Binance,
            lease_epoch: 2,
            lease_expires_at_ms: 2_000_000,
            lease_ttl_remaining_ms: 30_000,
            symbols: vec!["BTC/USDT".to_string()],
            account_ids: Vec::new(),
            primary_exchange: None,
            target_exchanges: Vec::new(),
            allowed_exchanges: vec![ExchangeId::Binance],
            symbol_routing_rules: vec![SymbolRoutingRuleSync {
                symbol: "BTC/USDT".to_string(),
                enabled: false,
                allowed_exchanges: vec![ExchangeId::Binance],
                blocked_directions: vec!["all".to_string()],
                allow_spot: true,
                allow_perp: true,
            }],
            depth_tier_key: "l2_top5".to_string(),
            min_net_spread_bps: dec!(10.0),
            order_notional_usd: dec!(100),
            allocated_capital_usd: dec!(500),
            enabled: false,
            max_loss_usd: dec!(25),
            remaining_loss_budget_usd: Some(dec!(25)),
            target_leverage: dec!(2),
            pause_new_orders: true,
            claimed_accounts: BTreeMap::new(),
            approved_model_hash: None,
            approved_cost_model_version: None,
            kline_live_seal: None,
        };

        let mut opp = ArbitrageOpportunity {
            schema_version: CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::FundingRate,
            algorithm: AlgorithmId::DerivativesFundingLifecycle,
            route_key: "funding_exit:BTC/USDT".to_string(),
            summary: "Unwind".to_string(),
            raw_spread_bps: dec!(-5.0),
            estimated_cost_bps: dec!(10.0),
            factor_score_bps: dec!(-15.0),
            notional_usd: dec!(100),
            edge_estimate: None,
            annualized_yield_pct: None,
            legs: vec![PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(95000),
                quantity: dec!(0.001),
                client_order_id: None,
                reduce_only: true,
            }],
            detected_at_ms: 1_780_000_000_000,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        assert!(!lease.matches_opportunity(&opp), "Entry must be blocked when lease is disabled/paused");
        opp.intent_kind = OpportunityIntentKind::ReduceOnlyExit;
        assert!(
            lease.matches_opportunity(&opp),
            "ReduceOnlyExit escape intent must match disabled/paused lease to unwind open positions"
        );
    }
}
