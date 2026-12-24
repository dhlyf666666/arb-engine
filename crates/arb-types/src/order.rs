use std::fmt;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{ExchangeId, InstrumentType, StrategyKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn opposite(&self) -> Self {
        match self {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        }
    }

    pub fn as_upper(&self) -> &'static str {
        match self {
            Side::Buy => "BUY",
            Side::Sell => "SELL",
        }
    }
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_upper())
    }
}

/// 订单执行类型：支持市价吃单、带滑点保护的立即成交否则撤销限价单，以及仅挂单做市的 Post-Only 限价单。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    #[default]
    Market,
    IocLimit,
    PostOnly,
}

/// 订单投递确定性三态枚举：严格区分「明确成交/撤单确认」「明确零敞口拒单」与「网络超时/网关 5xx 状态未知」。
/// 默认值采用悲观故障闭合（`AmbiguousTimeout`），未显式确认前严禁当成已成交或零敞口回滚另一腿。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderDeliveryCertainty {
    /// 交易所已返回明确的订单终态或实时成交回执。
    Confirmed,
    /// 发单前校验拦截或交易所业务层明确拒单，确认在撮合引擎中零敞口。
    RejectedZeroExposure,
    /// 请求已发出但遭遇网络读超时、连接中断或 HTTP 5xx，或回执缺失确定性字段时的默认未知态。
    #[default]
    AmbiguousTimeout,
}

/// 被动做市挂单（或超时未知状态订单）在交易所撮合引擎中的实时成交进度快照。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MakerOrderProgress {
    pub exchange_order_id: String,
    pub filled_qty: Decimal,
    pub avg_fill_price: Decimal,
    pub is_terminal: bool,
    /// 交易所订单查询回执携带的真实手续费金额（未知时为 `None`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_fee: Option<Decimal>,
    /// 交易所订单查询回执携带的真实手续费扣费币种（未知时为 `None`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_fee_asset: Option<String>,
    /// 交易所查单或逐笔成交对账回执关联的逐笔成交单号列表（用于预认领 `SettledTradeIdDeduper` 阻断 WS 重复入账）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trade_ids: Vec<String>,
    /// 交易所订单查询回执携带的原生最后更新毫秒时间戳（用于对齐未归因累计快照同源时钟与启动恢复因果上界）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub venue_updated_at_ms: Option<i64>,
}

fn default_one_leverage() -> Decimal {
    Decimal::ONE
}

/// 发往交易所执行适配器的标准化单腿委托请求（显式区分只减仓 `reduce_only`、异常回滚 `is_rollback` 与生效杠杆倍数 `effective_leverage`）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderRequest {
    pub client_order_id: String,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub side: Side,
    pub order_type: OrderType,
    pub quantity: Decimal,
    pub limit_price: Option<Decimal>,
    /// 策略决策时刻的期望成交参考价（用于真实成交滑点与 T2 经验成本采集，严禁以 0 兜底）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_expected_price: Option<Decimal>,
    pub is_rollback: bool,
    /// 是否强制只减仓/平仓（`reduceOnly` / `close`），防止平仓或修剪残差时在交易所意外反向开新仓或双向锁仓。
    #[serde(default)]
    pub reduce_only: bool,
    /// 永续合约委托生效的目标杠杆倍数（默认 `1x`，供实时成交结算按真实杠杆锁定/释放初始保证金）。
    #[serde(default = "default_one_leverage")]
    pub effective_leverage: Decimal,
}

/// 单腿真实发单与成交时刻的盘口微观结构上下文（供 T2 经验成本模型分解真实半点差、L2 深度冲击、成交滑点与 Maker 逆向选择）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegExecutionMicrostructure {
    /// 实际发往交易所的委托类型（严格隔离 `PostOnly` Maker 与 `IocLimit`/`Market` Taker 成本桶）。
    pub order_type: OrderType,
    /// 策略决策时刻该腿的期望执行价（必须 `> 0`）。
    pub decision_expected_price: Decimal,
    /// 发单前实时盘口买一价（必须 `> 0`）。
    pub decision_best_bid: Decimal,
    /// 发单前实时盘口卖一价（必须 `>= decision_best_bid`）。
    pub decision_best_ask: Decimal,
    /// 发单前实时多档 L2 盘口按 `requested_qty` 穿档计算的预期 VWAP 价格（`PostOnly` 为挂单价，必须 `> 0`）。
    pub book_vwap_price: Decimal,
    /// 成交确认时刻实时盘口买一价（用于 `PostOnly` 成交瞬时逆向选择 markout 计量）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fill_best_bid: Option<Decimal>,
    /// 成交确认时刻实时盘口卖一价（用于 `PostOnly` 成交瞬时逆向选择 markout 计量）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fill_best_ask: Option<Decimal>,
}

/// 当前严格 JSON 持久化 Schema 版本（v2：零旧字段兼容，缺失或版本不匹配直接拒绝反序列化）。
pub const CURRENT_SCHEMA_VERSION: u32 = 2;

/// 严格校验持久化 JSON 中的 `schema_version == CURRENT_SCHEMA_VERSION`（无 `serde(default)` 兜底）。
pub fn deserialize_strict_schema_v2<'de, D>(deserializer: D) -> Result<u32, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let ver = u32::deserialize(deserializer)?;
    if ver != CURRENT_SCHEMA_VERSION {
        return Err(serde::de::Error::custom(format!(
            "unsupported schema_version {}, expected {}",
            ver, CURRENT_SCHEMA_VERSION
        )));
    }
    Ok(ver)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegExecutionResult {
    pub leg_index: usize,
    pub exchange: ExchangeId,
    /// 该腿实际执行所用的子账户标识（由执行作用域或凭证金库在成交时刻精确盖章；未知时显式为 `null`，严禁猜测为实例账户池）。
    pub account_id: Option<String>,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub side: Side,
    pub requested_qty: Decimal,
    pub filled_qty: Decimal,
    pub avg_fill_price: Decimal,
    /// 决策/发单时刻按配置费率估算的手续费（USD，仅供发单成本参考）。
    pub fee_usd: Decimal,
    /// 交易所成交回报或权威结算账单同步得到的真实手续费（USD）；对账优先使用该值。
    pub authoritative_fee_usd: Option<Decimal>,
    /// 现货买单由交易所直接从获得的基础币中扣减的手续费数量（如买入 `1.0 BTC` 扣 `0.001 BTC` 实得 `0.999 BTC`）。
    pub fee_in_base_qty: Decimal,
    /// 成交时刻计价币折算为 USD（`USDT`）的权威汇率乘数（缺失或未校验时显式为 `null`，严禁静默默认 `1.0`）。
    pub quote_to_usd_fx: Option<Decimal>,
    pub success: bool,
    pub is_rollback: bool,
    pub certainty: OrderDeliveryCertainty,
    /// 实际发往交易所并与 Crash-WAL / 查单对账绑定的幂等客户端订单号。
    #[serde(default)]
    pub client_order_id: String,
    pub exchange_order_id: Option<String>,
    pub error: Option<String>,
    pub latency_us: u64,
    /// 发单与成交时刻捕获的真实盘口微观结构上下文（缺失时 T2 成本采集必须 Fail-Closed 丢弃该观测）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_microstructure: Option<LegExecutionMicrostructure>,
}

impl LegExecutionResult {
    /// 判断该腿是否处于网络超时或网关 5xx 导致的未知在途状态（需凭 `client_order_id` 对账）。
    pub fn is_ambiguous(&self) -> bool {
        self.certainty == OrderDeliveryCertainty::AmbiguousTimeout
    }

    /// 判断该腿是否已明确确认在交易所零成交、零敞口。
    pub fn is_confirmed_zero_exposure(&self) -> bool {
        !self.success
            && self.filled_qty <= Decimal::ZERO
            && self.certainty != OrderDeliveryCertainty::AmbiguousTimeout
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStatus {
    Filled,
    RolledBack,
    RollbackFailed,
    RejectedByRisk,
}

/// 单笔成交回报在规范闭环账本（`arb_v7_round_trips`）中的显式角色。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionRole {
    #[default]
    Entry,
    Exit,
    Rollback,
    Atomic,
}

impl ExecutionRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Entry => "entry",
            Self::Exit => "exit",
            Self::Rollback => "rollback",
            Self::Atomic => "atomic",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionReport {
    /// 严格 Schema 版本号（恒等于 `CURRENT_SCHEMA_VERSION = 2`）。
    #[serde(deserialize_with = "deserialize_strict_schema_v2")]
    pub schema_version: u32,
    /// 发单时选定的实例标识（无租约沙盒扫描时显式为 `null`）。
    pub execution_instance_id: Option<String>,
    pub execution_id: Uuid,
    pub opportunity_id: Uuid,
    /// 显式绑定的规范闭环交易 ID（必填且非零，彻底消除运行时从备注文本或 `opportunity_id` 猜测归属）。
    pub round_trip_id: Uuid,
    /// 本笔成交在闭环生命周期中的显式角色（开仓 / 平仓 / 回滚 / 原子套利，必填）。
    pub execution_role: ExecutionRole,
    /// 决策时刻使用的成本模型版本标识（供账本与偏差审计追踪）。
    pub cost_model_version: Option<String>,
    pub strategy: StrategyKind,
    pub summary: String,
    pub status: ExecutionStatus,
    pub notional_usd: Decimal,
    /// 仅当机会携带有效 `EdgeEstimate` 时由 `edge_estimate.mean_net_usd` 只读派生；未校准研究成交严格为 `null`。
    pub calibrated_ev_usd: Option<Decimal>,
    pub realized_pnl_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub leg_results: Vec<LegExecutionResult>,
    pub rollback_results: Vec<LegExecutionResult>,
    pub total_latency_us: u64,
    pub timestamp_ms: i64,
    pub notes: String,
}

/// 历史归档中单个策略实例的只读摘要（用于归档披露，严禁伪装成 0 历史或混入切分后新账本）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedInstanceHistorySummary {
    pub instance_id: String,
    pub executions_count: u64,
    pub realized_pnl_usd: Decimal,
    pub total_fees_usd: Decimal,
}

/// 一次性离线迁移切分清单（方案 c：全量备份旧表并按 `history_cutover_ts_ms` 切新账本起点，供控制面与 UI 显式披露）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryCutoverManifest {
    pub schema_version: u32,
    pub history_cutover_ts_ms: i64,
    pub archived_executions_count: u64,
    pub archived_opportunities_count: u64,
    pub archived_executions_net_pnl_usd: Decimal,
    pub archived_executions_fees_usd: Decimal,
    pub archived_exchange_30d_net_pnl_usd: Option<Decimal>,
    pub executions_backup_table: String,
    pub executions_migrated_table: String,
    pub opportunities_backup_table: String,
    pub executions_backup_sha256: String,
    pub opportunities_backup_sha256: String,
    pub instance_summaries: Vec<ArchivedInstanceHistorySummary>,
}

/// 从真实交易所 API 同步回来的单笔委托订单记录（覆盖当前挂单、部分成交、全部成交、已撤单与拒单）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeSyncedOrder {
    pub uid: String,
    #[serde(default)]
    pub account_id: String,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub order_id: String,
    #[serde(default)]
    pub client_order_id: String,
    pub side: Side,
    pub order_type: String,
    pub status: String,
    pub price: Decimal,
    pub avg_fill_price: Decimal,
    pub orig_qty: Decimal,
    pub executed_qty: Decimal,
    pub notional_usd: Decimal,
    #[serde(default)]
    pub reduce_only: bool,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// 从真实交易所 API 同步回来的单笔撮合成交明细（Fill / Trade Execution）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeSyncedTrade {
    pub uid: String,
    #[serde(default)]
    pub account_id: String,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub trade_id: String,
    pub order_id: String,
    pub side: Side,
    pub role: String,
    pub price: Decimal,
    pub qty: Decimal,
    pub quote_qty_usd: Decimal,
    pub fee: Decimal,
    pub fee_asset: String,
    pub realized_pnl_usd: Decimal,
    pub timestamp_ms: i64,
}

/// 从真实交易所 API 同步回来的合约账户当前在途仓位快照。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeSyncedPosition {
    pub uid: String,
    #[serde(default)]
    pub account_id: String,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub direction: String,
    pub quantity: Decimal,
    pub notional_usd: Decimal,
    pub entry_price: Decimal,
    pub mark_price: Decimal,
    pub liquidation_price: Option<Decimal>,
    pub unrealized_pnl_usd: Decimal,
    #[serde(default)]
    pub cumulative_funding_usd: Decimal,
    pub leverage: Decimal,
    pub margin_mode: String,
    pub margin_used_usd: Decimal,
    pub updated_at_ms: i64,
}

/// 已归档的历史合约仓位记录（当交易所实盘在途仓位平仓归零或通过管理台手动平仓时自动生成持久化记录）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeClosedPosition {
    pub uid: String,
    #[serde(default)]
    pub account_id: String,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub direction: String,
    pub closed_qty: Decimal,
    pub notional_usd: Decimal,
    pub entry_price: Decimal,
    pub exit_price: Decimal,
    pub realized_pnl_usd: Decimal,
    #[serde(default)]
    pub cumulative_funding_usd: Decimal,
    pub close_reason: String,
    pub opened_at_ms: i64,
    pub closed_at_ms: i64,
}

/// 单个已配置密钥的交易所账户最近一次订单、成交与仓位账本同步状态。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeAccountLedgerStatus {
    #[serde(default)]
    pub account_id: String,
    pub exchange: ExchangeId,
    pub last_synced_at_ms: i64,
    pub sync_ok: bool,
    pub open_orders_count: usize,
    pub synced_orders_count: usize,
    pub synced_trades_count: usize,
    pub open_positions_count: usize,
    /// 不含未实现浮盈亏（`uPnL`）的合约已实现钱包纯现金余额（USD），与含浮盈的 `perp_equity_usd` 及纯现货钱包余额物理分离。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_wallet_balance_usd: Option<Decimal>,
    /// 含未实现浮盈亏（`uPnL`）的合约账户总权益（USD）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_equity_usd: Option<Decimal>,
    /// 统一保证金账户级永续仓位总初始保证金占用（USD，如 Bybit UTA 组合保证金 `totalPositionIM` / OKX `imr`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_initial_margin_usd: Option<Decimal>,
    pub error_message: Option<String>,
}

/// 主网永续账本实收实付汇总。费用为正表示支出，负值表示返佣。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RealizedLedgerPnl {
    pub start_ms: i64,
    pub through_ms: i64,
    pub trading_usd: Decimal,
    pub funding_usd: Decimal,
    pub fees_usd: Decimal,
    pub net_usd: Decimal,
    pub venues: Vec<ExchangeId>,
}

/// 跨交易所统一聚合的真实委托订单、成交明细与实时合约仓位总账快照（同时供管理台与只读观测台消费）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ExchangeLedgerSnapshot {
    /// 所有纳入统计的账户同一批次同步成功后才返回金额。
    #[serde(default)]
    pub realized_pnl: Option<RealizedLedgerPnl>,
    pub last_synced_at_ms: i64,
    pub open_orders_count: usize,
    pub total_orders_count: usize,
    pub total_trades_count: usize,
    pub open_positions_count: usize,
    pub total_position_notional_usd: Decimal,
    pub total_unrealized_pnl_usd: Decimal,
    pub total_realized_pnl_usd: Decimal,
    pub total_fees_usd: Decimal,
    #[serde(default)]
    pub account_statuses: Vec<ExchangeAccountLedgerStatus>,
    #[serde(default)]
    pub positions: Vec<ExchangeSyncedPosition>,
    #[serde(default)]
    pub closed_positions: Vec<ExchangeClosedPosition>,
    #[serde(default)]
    pub orders: Vec<ExchangeSyncedOrder>,
    #[serde(default)]
    pub trades: Vec<ExchangeSyncedTrade>,
}
