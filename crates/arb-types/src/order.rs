use std::fmt;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{ExchangeId, InstrumentType, StrategyKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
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
}

/// 发往交易所执行适配器的标准化单腿委托请求（显式区分只减仓 `reduce_only` 与异常回滚 `is_rollback`）。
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
    pub is_rollback: bool,
    /// 是否强制只减仓/平仓（`reduceOnly` / `close`），防止平仓或修剪残差时在交易所意外反向开新仓或双向锁仓。
    #[serde(default)]
    pub reduce_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LegExecutionResult {
    pub leg_index: usize,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub side: Side,
    pub requested_qty: Decimal,
    pub filled_qty: Decimal,
    pub avg_fill_price: Decimal,
    pub fee_usd: Decimal,
    /// 现货买单由交易所直接从获得的基础币中扣减的手续费数量（如买入 `1.0 BTC` 扣 `0.001 BTC` 实得 `0.999 BTC`）。
    #[serde(default)]
    pub fee_in_base_qty: Decimal,
    pub success: bool,
    pub is_rollback: bool,
    #[serde(default)]
    pub certainty: OrderDeliveryCertainty,
    pub exchange_order_id: Option<String>,
    pub error: Option<String>,
    pub latency_us: u64,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionReport {
    /// 发单时选定的实例，历史回报缺少该字段时保持未归属。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_instance_id: Option<String>,
    pub execution_id: Uuid,
    pub opportunity_id: Uuid,
    pub strategy: StrategyKind,
    pub summary: String,
    pub status: ExecutionStatus,
    pub notional_usd: Decimal,
    pub expected_profit_usd: Decimal,
    pub realized_pnl_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub leg_results: Vec<LegExecutionResult>,
    pub rollback_results: Vec<LegExecutionResult>,
    pub total_latency_us: u64,
    pub timestamp_ms: i64,
    pub notes: String,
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
