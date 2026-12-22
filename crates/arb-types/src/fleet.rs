use std::collections::BTreeMap;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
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
    #[serde(default)]
    pub perp_positions: BTreeMap<String, Decimal>,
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
    /// 生成供服务端 HMAC-SHA256 签章与验签的规范化载荷（全部 `Decimal` 归一化）。
    pub fn seal_signing_payload(&self, instance_id: &str) -> String {
        format!(
            "arb_kline_live_seal_v1:{instance_id}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}",
            self.source_strategy_id,
            self.family_key,
            self.timeframe,
            self.venue.as_str(),
            self.symbol.trim().to_ascii_uppercase(),
            self.kline_code_sha256,
            self.kline_params_sha256,
            self.screening_run_id,
            self.gates_passed,
            self.passed_all_six,
            self.oos_net_return_pct.normalize(),
            self.oos_max_drawdown_pct.normalize(),
            self.oos_sharpe.normalize(),
            self.max_notional_usd.normalize(),
            self.anchor_bar_close_ms,
        )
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

/// 控制面向执行节点下发的单个实盘子账户执行凭据包（按 `account_id` 独立路由签名）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeasedAccountCredentials {
    pub account_id: String,
    pub exchange: ExchangeId,
    #[serde(default)]
    pub is_testnet: bool,
    pub api_key: String,
    pub api_secret: String,
    #[serde(default)]
    pub passphrase: String,
    #[serde(default)]
    pub clock_offset_ms: i64,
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
    pub fn matches_opportunity(&self, opp: &ArbitrageOpportunity) -> bool {
        use crate::strategy::{AlgorithmId, StrategyKind};

        if !self.enabled || (self.pause_new_orders && !opp.is_reduce_only_exit()) {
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
                    if !rule.enabled {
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
                    if leg_violates_blocked_direction(rule, leg) {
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
