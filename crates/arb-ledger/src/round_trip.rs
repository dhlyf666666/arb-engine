//! 规范闭环交易账本单一事实源（T1 `CanonicalRoundTripLedger`）：
//! 统一收口原始成交事件（`ExecutionReport`，按 `execution_id` 幂等）与交易所权威资金费事件
//! （`AuthoritativeFundingEvent`，按 `exchange_event_id` 幂等），通过唯一纯函数 `compute_canonical_round_trip`
//! 确定性重算每笔闭环的 `price_pnl_usd`、`fee_usd`、`funding_usd`、`fx_pnl_usd` 与 `net_pnl_usd`，
//! 并提供策略实例只读投影、离线幂等重建与交易所结算对账守卫（`tolerance = max(0.01 USD, 1bp × turnover)`）。
//!
//! 统一正负号契约（与 `RealizedLedgerPnl::net_usd` 严格一致）：
//! - `price_pnl_usd`: 有符号已实现交易/基差价差毛损益（USD，`+` 盈利、`-` 亏损）
//! - `fee_usd`: 有符号显式手续费净支出（USD，`+` 支付手续费，`-` 挂单返佣）
//! - `funding_usd`: 有符号权威资金费净现金流（USD，`+` 净收取、`-` 净支付）
//! - `fx_pnl_usd`: 有符号跨币种结算汇兑损益（USD）
//! - 守恒等式：`net_pnl_usd = price_pnl_usd + funding_usd + fx_pnl_usd - fee_usd`

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::hash::Hash;
use std::sync::Arc;

use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::realized::ExchangeFundingRecord;
use arb_types::{
    AlgorithmId, ExchangeId, ExchangeSyncedTrade, ExecutionReport, ExecutionRole, ExecutionStatus,
    InstrumentType, LegExecutionResult, OrderDeliveryCertainty, RealizedLedgerPnl, Side,
    StrategyKind,
};

/// 单腿有效手续费（USD）：优先使用交易所成交明细回灌的权威手续费，未回灌时使用本地估算费率。
#[inline]
pub fn effective_leg_fee_usd(leg: &LegExecutionResult) -> Decimal {
    leg.authoritative_fee_usd.unwrap_or(leg.fee_usd)
}

const OPEN_QTY_EPSILON: Decimal = dec!(0.000001);
const RECONCILE_MIN_TOLERANCE_USD: Decimal = dec!(0.01);
const RECONCILE_TURNOVER_BPS_RATE: Decimal = dec!(0.0001);
/// 运行期内存中常驻保留的最大已闭合（`Closed`）闭环滑窗容量；超出部分按时间最老顺序无损折叠进 `ArchivedInstanceLedgerSummary` 与账户小时桶切片。
pub const MAX_RESIDENT_CLOSED_ROUND_TRIPS: usize = 4_096;
/// 已归档驱逐事件的幂等防重放 FIFO 墓碑集容量上限（65,536 条，仅当最老墓碑溢出弹出时才推进 `evicted_tombstone_max_ts_ms`）。
pub const MAX_ARCHIVED_EVENT_TOMBSTONES: usize = 65_536;
/// 账户级已归档对账切片的时间桶粒度（1 小时，毫秒）。
pub const ARCHIVED_ACCOUNT_SLICE_BUCKET_MS: i64 = 3_600_000;
/// 单账户保留的最大已归档小时桶数量（35 天 = 840 小时桶，完整覆盖 30 天滚动结算对账窗口，严格 $O(1)$ 有界内存）。
pub const MAX_ARCHIVED_ACCOUNT_HOURLY_BUCKETS: usize = 840;
/// 无法唯一归属实例的历史记录占位标识（强制标记 `Ambiguous`，严禁用于风控或净值展示）。
pub const UNATTRIBUTED_INSTANCE_ID: &str = "__unattributed__";

/// 规范闭环交易生命周期状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoundTripStatus {
    Open,
    Closed,
    Ambiguous,
}

impl RoundTripStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Closed => "closed",
            Self::Ambiguous => "ambiguous",
        }
    }
}

/// 账本写入或重算时的显式校验错误（Fail-Closed，严禁静默填 `0`）。
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LedgerIngestError {
    #[error("execution {execution_id} already bound to round_trip {existing_rt}, cannot rebind to {requested_rt}")]
    ExecutionRoundTripConflict {
        execution_id: Uuid,
        existing_rt: Uuid,
        requested_rt: Uuid,
    },
    #[error("leg {leg_index} on execution {execution_id} has invalid field: {reason}")]
    InvalidLegData {
        execution_id: Uuid,
        leg_index: usize,
        reason: &'static str,
    },
    #[error("funding event '{event_id}' has invalid field: {reason}")]
    InvalidFundingEvent {
        event_id: String,
        reason: &'static str,
    },
    #[error("canonical ledger persistence failed: {reason}")]
    PersistenceFailure {
        reason: String,
    },
}

/// 单条规范闭环交易投影记录（与数据库表 `arb_v7_round_trips` 1:1 映射）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalRoundTrip {
    pub round_trip_id: Uuid,
    pub instance_id: String,
    pub algorithm: String,
    pub symbol: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub side: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub account_ids: Vec<String>,
    pub status: RoundTripStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opened_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_at_ms: Option<i64>,
    pub entry_notional_usd: Decimal,
    pub exit_notional_usd: Decimal,
    pub price_pnl_usd: Decimal,
    pub fee_usd: Decimal,
    pub funding_usd: Decimal,
    pub fx_pnl_usd: Decimal,
    pub net_pnl_usd: Decimal,
    #[serde(default)]
    pub funding_settlements_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_model_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ambiguity_reason: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// 闭环与原始成交的唯一 1:N 归属关联（`execution_id` 全局唯一，严禁一笔成交隶属多条闭环）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoundTripExecutionLink {
    pub round_trip_id: Uuid,
    pub execution_id: Uuid,
    pub role: ExecutionRole,
    pub created_at_ms: i64,
}

/// 交易所权威资金费增量事件（按 `exchange_event_id` 幂等，逐笔落账到指定闭环）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthoritativeFundingEvent {
    pub exchange_event_id: String,
    pub round_trip_id: Uuid,
    pub instance_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub funding_usd: Decimal,
    pub settled_at_ms: i64,
}

/// 已从 `4,096` 运行期滑窗驱逐的历史 `Closed` 闭环按策略实例折叠的终身损益基线摘要（实现内存严格有界且终身 PnL / 峰值 / 连亏统计 100% 守恒）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedInstanceLedgerSummary {
    pub instance_id: String,
    pub realized_pnl_usd: Decimal,
    pub closed_pnl_usd: Decimal,
    pub closed_gross_pnl_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub total_funding_usd: Decimal,
    pub trades_count: u64,
    pub closed_round_trips_count: u64,
    pub winning_trades_count: u64,
    pub losing_trades_count: u64,
    pub gross_wins_usd: Decimal,
    pub gross_losses_abs_usd: Decimal,
    pub consecutive_losing_trades: u32,
    pub peak_realized_pnl_usd: Decimal,
}

impl ArchivedInstanceLedgerSummary {
    fn fold_closed_round_trip(&mut self, rt: &CanonicalRoundTrip, exec_cnt: u64) {
        self.trades_count += exec_cnt;
        self.realized_pnl_usd = (self.realized_pnl_usd + rt.net_pnl_usd).round_dp(4);
        self.total_fees_usd = (self.total_fees_usd + rt.fee_usd).round_dp(4);
        self.total_funding_usd = (self.total_funding_usd + rt.funding_usd).round_dp(4);
        if self.realized_pnl_usd > self.peak_realized_pnl_usd {
            self.peak_realized_pnl_usd = self.realized_pnl_usd;
        }
        self.closed_round_trips_count += 1;
        self.closed_pnl_usd = (self.closed_pnl_usd + rt.net_pnl_usd).round_dp(4);
        self.closed_gross_pnl_usd = (self.closed_gross_pnl_usd
            + rt.price_pnl_usd
            + rt.funding_usd
            + rt.fx_pnl_usd)
            .round_dp(4);
        if rt.net_pnl_usd > Decimal::ZERO {
            self.winning_trades_count += 1;
            self.gross_wins_usd = (self.gross_wins_usd + rt.net_pnl_usd).round_dp(4);
            self.consecutive_losing_trades = 0;
        } else if rt.net_pnl_usd < Decimal::ZERO {
            self.losing_trades_count += 1;
            self.gross_losses_abs_usd =
                (self.gross_losses_abs_usd + rt.net_pnl_usd.abs()).round_dp(4);
            self.consecutive_losing_trades = self.consecutive_losing_trades.saturating_add(1);
        }
    }
}

/// 按 `(account_id, hour_bucket_ms)` 折叠的已驱逐 `Closed` 闭环对账切片（口径与 `accumulate_account_round_trip_window` 严格一致，保障 `> 4,096` 驱逐后 30 天结算对账零漂移）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedAccountHourlySlice {
    pub account_id: String,
    pub hour_bucket_ms: i64,
    pub min_event_ts_ms: i64,
    pub max_event_ts_ms: i64,
    pub trading_usd: Decimal,
    pub funding_usd: Decimal,
    pub fees_usd: Decimal,
    pub turnover_usd: Decimal,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub instance_ids: BTreeSet<String>,
}

/// 持久化的已归档闭环账本完整快照（实例终身基线 + 35 天账户小时桶对账切片 + 有界 FIFO 幂等墓碑集）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedRoundTripLedgerSnapshot {
    #[serde(default)]
    pub summaries: BTreeMap<String, ArchivedInstanceLedgerSummary>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub account_hourly_slices: BTreeMap<String, Vec<ArchivedAccountHourlySlice>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub archived_execution_ids: Vec<Uuid>,
    /// 与 `archived_execution_ids` 一一对应的成交时间戳（毫秒，供跨重启后墓碑真正满 `65,536` 弹出时精确推进 `evicted_tombstone_max_ts_ms`）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub archived_execution_timestamps_ms: Vec<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub archived_funding_event_ids: Vec<String>,
    /// 已归档驱逐闭环及关联成交的最大事件时间戳水位（毫秒）。
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub max_archived_closed_at_ms: i64,
    /// 真正从 `65,536` 容量 `archived_execution_ids` FIFO 墓碑集中溢出弹出的最老已归档成交最大时间戳水位（毫秒；未发生墓碑溢出前严格为 `0`，杜绝冷启动全局时间戳投毒）。
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub evicted_tombstone_max_ts_ms: i64,
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

/// 有界 FIFO 幂等事件墓碑集合（`VecDeque + HashSet`，$O(1)$ 查重与淘汰，严格封顶 `capacity`）。
#[derive(Debug, Clone)]
struct BoundedTombstoneSet<T: Eq + Hash + Clone> {
    capacity: usize,
    order: VecDeque<T>,
    set: HashSet<T>,
}

impl<T: Eq + Hash + Clone> Default for BoundedTombstoneSet<T> {
    fn default() -> Self {
        Self::with_capacity(MAX_ARCHIVED_EVENT_TOMBSTONES)
    }
}

impl<T: Eq + Hash + Clone> BoundedTombstoneSet<T> {
    fn with_capacity(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            capacity: cap,
            order: VecDeque::new(),
            set: HashSet::new(),
        }
    }

    fn contains(&self, item: &T) -> bool {
        self.set.contains(item)
    }

    fn is_empty(&self) -> bool {
        self.set.is_empty()
    }

    fn insert(&mut self, item: T) {
        if self.set.contains(&item) {
            return;
        }
        while self.order.len() >= self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.set.remove(&oldest);
            }
        }
        self.set.insert(item.clone());
        self.order.push_back(item);
    }

    fn to_vec(&self) -> Vec<T> {
        self.order.iter().cloned().collect()
    }

    fn replace_from_vec(&mut self, items: Vec<T>) {
        self.order.clear();
        self.set.clear();
        let skip = items.len().saturating_sub(self.capacity);
        for item in items.into_iter().skip(skip) {
            self.insert(item);
        }
    }
}

/// 带成交时间戳的有界 FIFO 成交幂等墓碑集（默认容量 `65,536`）：
/// 仅当最老条目真实溢出弹出队列时才返回被弹出条目的时间戳以推进 `evicted_tombstone_max_ts_ms`。
#[derive(Debug, Clone)]
struct BoundedExecutionTombstoneSet {
    capacity: usize,
    order: VecDeque<(Uuid, i64)>,
    set: HashSet<Uuid>,
}

impl Default for BoundedExecutionTombstoneSet {
    fn default() -> Self {
        Self::with_capacity(MAX_ARCHIVED_EVENT_TOMBSTONES)
    }
}

impl BoundedExecutionTombstoneSet {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            order: VecDeque::new(),
            set: HashSet::new(),
        }
    }

    fn contains(&self, id: &Uuid) -> bool {
        self.set.contains(id)
    }

    fn is_empty(&self) -> bool {
        self.set.is_empty()
    }

    fn insert(&mut self, id: Uuid, ts_ms: i64) -> Option<i64> {
        if self.set.contains(&id) {
            return None;
        }
        let mut evicted_max_ts: Option<i64> = None;
        while self.order.len() >= self.capacity {
            if let Some((old_id, old_ts)) = self.order.pop_front() {
                self.set.remove(&old_id);
                evicted_max_ts = Some(evicted_max_ts.map_or(old_ts, |p| p.max(old_ts)));
            }
        }
        self.set.insert(id);
        self.order.push_back((id, ts_ms));
        evicted_max_ts
    }

    fn to_vecs(&self) -> (Vec<Uuid>, Vec<i64>) {
        let mut ids = Vec::with_capacity(self.order.len());
        let mut ts = Vec::with_capacity(self.order.len());
        for &(id, t) in &self.order {
            ids.push(id);
            ts.push(t);
        }
        (ids, ts)
    }

    fn replace_from_vecs(&mut self, ids: Vec<Uuid>, timestamps_ms: Vec<i64>) -> Option<i64> {
        self.order.clear();
        self.set.clear();
        let mut evicted_max_ts: Option<i64> = None;
        for (idx, id) in ids.into_iter().enumerate() {
            let ts = timestamps_ms.get(idx).copied().unwrap_or(0);
            if let Some(popped_ts) = self.insert(id, ts) {
                evicted_max_ts = Some(evicted_max_ts.map_or(popped_ts, |p| p.max(popped_ts)));
            }
        }
        evicted_max_ts
    }
}

/// 策略实例的唯一只读损益与成交统计投影（供实例卡片、风控预算、存活降级与 UI 共享）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceCanonicalProjection {
    pub instance_id: String,
    pub realized_pnl_usd: Decimal,
    pub closed_pnl_usd: Decimal,
    pub closed_gross_pnl_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub total_funding_usd: Decimal,
    pub trades_count: u64,
    pub closed_round_trips_count: u64,
    pub open_round_trips_count: u64,
    pub ambiguous_round_trips_count: u64,
    pub winning_trades_count: u64,
    pub losing_trades_count: u64,
    pub gross_wins_usd: Decimal,
    pub gross_losses_abs_usd: Decimal,
    pub consecutive_losing_trades: u32,
    pub peak_realized_pnl_usd: Decimal,
}

/// 单账户时间窗口与交易所权威结算的对账报告。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountReconciliationReport {
    pub account_id: String,
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    pub canonical_net_usd: Decimal,
    pub exchange_net_usd: Decimal,
    pub reconciliation_diff_usd: Decimal,
    pub turnover_usd: Decimal,
    pub tolerance_usd: Decimal,
    pub ambiguous_round_trips: usize,
    pub reconciliation_break: bool,
    pub affected_instance_ids: Vec<String>,
}

/// 离线或启动回填规范账本的执行摘要。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerRebuildReport {
    pub executions_processed: usize,
    pub funding_events_processed: usize,
    pub round_trips_total: usize,
    pub open_count: usize,
    pub closed_count: usize,
    pub ambiguous_count: usize,
}

/// 离线回填输入包（避免过多位置参数）。
pub struct HistoricalRebuildInput<'a> {
    pub executions: &'a [ExecutionReport],
    pub funding_events: &'a [AuthoritativeFundingEvent],
    pub known_instance_algorithms: &'a BTreeMap<String, AlgorithmId>,
    pub from_ms: Option<i64>,
}

#[derive(Default)]
struct LegBucketAcc {
    buy_eff_qty: Decimal,
    buy_quote_native: Decimal,
    buy_quote_usd: Decimal,
    sell_eff_qty: Decimal,
    sell_quote_native: Decimal,
    sell_quote_usd: Decimal,
}

fn validate_leg(exec_id: Uuid, leg: &LegExecutionResult) -> Result<(), LedgerIngestError> {
    if leg.filled_qty < Decimal::ZERO {
        return Err(LedgerIngestError::InvalidLegData {
            execution_id: exec_id,
            leg_index: leg.leg_index,
            reason: "filled_qty < 0",
        });
    }
    if leg.filled_qty > Decimal::ZERO {
        if leg.symbol.trim().is_empty() {
            return Err(LedgerIngestError::InvalidLegData {
                execution_id: exec_id,
                leg_index: leg.leg_index,
                reason: "empty symbol on filled leg",
            });
        }
        if leg.avg_fill_price <= Decimal::ZERO {
            return Err(LedgerIngestError::InvalidLegData {
                execution_id: exec_id,
                leg_index: leg.leg_index,
                reason: "avg_fill_price <= 0 on filled leg",
            });
        }
        if leg.quote_to_usd_fx.is_some_and(|fx| fx <= Decimal::ZERO) {
            return Err(LedgerIngestError::InvalidLegData {
                execution_id: exec_id,
                leg_index: leg.leg_index,
                reason: "quote_to_usd_fx <= 0",
            });
        }
    }
    if leg.fee_in_base_qty < Decimal::ZERO {
        return Err(LedgerIngestError::InvalidLegData {
            execution_id: exec_id,
            leg_index: leg.leg_index,
            reason: "negative fee_in_base_qty",
        });
    }
    if leg.filled_qty > Decimal::ZERO && leg.fee_in_base_qty > leg.filled_qty {
        return Err(LedgerIngestError::InvalidLegData {
            execution_id: exec_id,
            leg_index: leg.leg_index,
            reason: "fee_in_base_qty exceeds filled_qty",
        });
    }
    Ok(())
}

fn is_crash_recovery_noop(exec: &ExecutionReport) -> bool {
    exec.notes.contains("[CRASH_WAL_RECOVERY:")
        && exec.realized_pnl_usd.is_zero()
        && exec.total_fees_usd.is_zero()
        && exec.leg_results.iter().all(|l| l.filled_qty.is_zero())
        && exec.rollback_results.iter().all(|l| l.filled_qty.is_zero())
}

fn accumulate_leg_into_bucket(bucket: &mut LegBucketAcc, leg: &LegExecutionResult) {
    if leg.filled_qty <= Decimal::ZERO {
        return;
    }
    let Some(fx) = leg.quote_to_usd_fx.filter(|r| *r > Decimal::ZERO) else {
        return;
    };
    let px_usd = leg.avg_fill_price * fx;
    match leg.side {
        Side::Buy => {
            let eff_qty = if leg.instrument == InstrumentType::Spot {
                (leg.filled_qty - leg.fee_in_base_qty).max(Decimal::ZERO)
            } else {
                leg.filled_qty
            };
            bucket.buy_eff_qty += eff_qty;
            bucket.buy_quote_native += eff_qty * leg.avg_fill_price;
            bucket.buy_quote_usd += eff_qty * px_usd;
        }
        Side::Sell => {
            bucket.sell_eff_qty += leg.filled_qty;
            bucket.sell_quote_native += leg.filled_qty * leg.avg_fill_price;
            bucket.sell_quote_usd += leg.filled_qty * px_usd;
        }
    }
}

fn compute_bucket_price_fx_and_open(bucket: &LegBucketAcc) -> (Decimal, Decimal, Decimal) {
    let matched = bucket.buy_eff_qty.min(bucket.sell_eff_qty);
    let (price_pnl, fx_pnl) = if matched > Decimal::ZERO
        && bucket.buy_eff_qty > Decimal::ZERO
        && bucket.sell_eff_qty > Decimal::ZERO
    {
        let buy_vwap_usd = bucket.buy_quote_usd / bucket.buy_eff_qty;
        let sell_vwap_usd = bucket.sell_quote_usd / bucket.sell_eff_qty;
        let total_usd = (sell_vwap_usd - buy_vwap_usd) * matched;
        let buy_px_native = bucket.buy_quote_native / bucket.buy_eff_qty;
        let sell_px_native = bucket.sell_quote_native / bucket.sell_eff_qty;
        let ref_fx = if bucket.buy_quote_native > Decimal::ZERO {
            bucket.buy_quote_usd / bucket.buy_quote_native
        } else {
            Decimal::ONE
        };
        let pure_price = (sell_px_native - buy_px_native) * matched * ref_fx;
        let pure_fx = total_usd - pure_price;
        (pure_price, pure_fx)
    } else {
        (Decimal::ZERO, Decimal::ZERO)
    };
    let open = (bucket.buy_eff_qty - bucket.sell_eff_qty).abs();
    (price_pnl, fx_pnl, open)
}

fn compute_triangular_atomic_pnl(exec: &ExecutionReport) -> Option<(Decimal, Decimal)> {
    let filled: Vec<&LegExecutionResult> = exec
        .leg_results
        .iter()
        .filter(|l| l.filled_qty > Decimal::ZERO)
        .collect();
    if filled.len() != 3 {
        return None;
    }
    let first = filled[0];
    let last = filled[2];
    let (Some(fx_first), Some(fx_last)) = (
        first.quote_to_usd_fx.filter(|r| *r > Decimal::ZERO),
        last.quote_to_usd_fx.filter(|r| *r > Decimal::ZERO),
    ) else {
        return None;
    };
    let spent_usd = first.filled_qty * first.avg_fill_price * fx_first;
    let received_usd = last.filled_qty * last.avg_fill_price * fx_last;
    Some((received_usd - spent_usd, Decimal::ZERO))
}

fn compute_legs_pnl_and_open_qty(
    executions: &[(ExecutionRole, ExecutionReport)],
    is_atomic_group: bool,
) -> (Decimal, Decimal, Decimal, Decimal, Decimal, Decimal) {
    let mut entry_notional = Decimal::ZERO;
    let mut exit_notional = Decimal::ZERO;
    let mut total_fees = Decimal::ZERO;
    let mut by_leg_bucket: BTreeMap<(ExchangeId, String, InstrumentType), LegBucketAcc> =
        BTreeMap::new();
    let mut by_base_atomic: BTreeMap<String, LegBucketAcc> = BTreeMap::new();

    for (role, exec) in executions {
        let mut leg_fee_sum = Decimal::ZERO;
        let mut has_leg_fees = false;
        let mut exec_notional = Decimal::ZERO;
        for leg in exec.leg_results.iter().chain(exec.rollback_results.iter()) {
            let leg_fee = effective_leg_fee_usd(leg);
            if !leg_fee.is_zero() || leg.authoritative_fee_usd.is_some() {
                has_leg_fees = true;
            }
            leg_fee_sum += leg_fee;
            if leg.filled_qty <= Decimal::ZERO {
                continue;
            }
            let Some(fx) = leg.quote_to_usd_fx.filter(|r| *r > Decimal::ZERO) else {
                continue;
            };
            let leg_notional = leg.filled_qty * leg.avg_fill_price * fx;
            exec_notional += leg_notional;
            let sym_upper = leg.symbol.trim().to_ascii_uppercase();
            if is_atomic_group {
                let base = sym_upper
                    .split('/')
                    .next()
                    .unwrap_or(&sym_upper)
                    .to_string();
                accumulate_leg_into_bucket(by_base_atomic.entry(base).or_default(), leg);
            } else {
                let key = (leg.exchange, sym_upper, leg.instrument);
                accumulate_leg_into_bucket(by_leg_bucket.entry(key).or_default(), leg);
            }
        }
        let eff_fee = if has_leg_fees {
            leg_fee_sum
        } else {
            exec.total_fees_usd
        };
        total_fees += eff_fee;
        let eff_notional = if exec_notional > Decimal::ZERO {
            exec_notional
        } else {
            exec.notional_usd.max(Decimal::ZERO)
        };
        match role {
            ExecutionRole::Entry | ExecutionRole::Atomic => entry_notional += eff_notional,
            ExecutionRole::Exit | ExecutionRole::Rollback => exit_notional += eff_notional,
        }
    }

    if is_atomic_group && executions.len() == 1 && executions[0].1.strategy == StrategyKind::Triangular
    {
        if let Some((tri_pnl, open)) = compute_triangular_atomic_pnl(&executions[0].1) {
            return (
                tri_pnl,
                Decimal::ZERO,
                open,
                entry_notional,
                exit_notional,
                total_fees,
            );
        }
    }

    let mut price_pnl = Decimal::ZERO;
    let mut fx_pnl = Decimal::ZERO;
    let mut max_open_qty = Decimal::ZERO;
    if is_atomic_group {
        for bucket in by_base_atomic.values() {
            let (p, fx, open) = compute_bucket_price_fx_and_open(bucket);
            price_pnl += p;
            fx_pnl += fx;
            if open > max_open_qty {
                max_open_qty = open;
            }
        }
    } else {
        for bucket in by_leg_bucket.values() {
            let (p, fx, open) = compute_bucket_price_fx_and_open(bucket);
            price_pnl += p;
            fx_pnl += fx;
            if open > max_open_qty {
                max_open_qty = open;
            }
        }
    }
    (
        price_pnl,
        fx_pnl,
        max_open_qty,
        entry_notional,
        exit_notional,
        total_fees,
    )
}

/// 全系统唯一规范闭环损益重算纯函数（严禁以 `ExecutionReport.realized_pnl_usd` 作为主计算依据；
/// 账户归因严格来源于实际成交腿的 `leg.account_id` 与资金费事件的 `ev.account_id`）。
pub fn compute_canonical_round_trip(
    round_trip_id: Uuid,
    executions: &[(ExecutionRole, ExecutionReport)],
    funding_events: &[AuthoritativeFundingEvent],
    default_algo: Option<AlgorithmId>,
) -> Result<CanonicalRoundTrip, LedgerIngestError> {
    let mut sorted_execs = executions.to_vec();
    sorted_execs.sort_by_key(|(_, e)| (e.timestamp_ms, e.execution_id));

    let mut ambiguity_reasons: Vec<&'static str> = Vec::new();
    let mut distinct_instances: BTreeSet<String> = BTreeSet::new();
    let mut acct_set: BTreeSet<String> = BTreeSet::new();
    let mut has_entry_or_atomic = false;
    let mut has_exit = false;
    let mut first_symbol = String::new();
    let mut first_side: Option<String> = None;
    let mut first_cost_version: Option<String> = None;
    let mut close_reason: Option<String> = None;
    let mut opened_at_ms: Option<i64> = None;
    let mut closed_at_ms: Option<i64> = None;
    let mut created_at_ms = i64::MAX;
    let mut updated_at_ms = i64::MIN;

    for (role, exec) in &sorted_execs {
        for leg in exec.leg_results.iter().chain(exec.rollback_results.iter()) {
            validate_leg(exec.execution_id, leg)?;
            if leg.certainty == OrderDeliveryCertainty::AmbiguousTimeout {
                ambiguity_reasons.push("ambiguous_leg_certainty");
            }
            if leg.filled_qty > Decimal::ZERO && leg.quote_to_usd_fx.is_none() {
                ambiguity_reasons.push("missing_quote_to_usd_fx");
            }
            if let Some(acct) = leg
                .account_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                acct_set.insert(acct.to_string());
            }
            if first_symbol.is_empty() && !leg.symbol.trim().is_empty() {
                first_symbol = leg.symbol.trim().to_ascii_uppercase();
            }
            if first_side.is_none() && matches!(role, ExecutionRole::Entry | ExecutionRole::Atomic)
            {
                first_side = Some(leg.side.as_upper().to_string());
            }
        }
        if exec.status == ExecutionStatus::RollbackFailed {
            ambiguity_reasons.push("rollback_failed");
        }
        if exec.status == ExecutionStatus::Filled
            && !is_crash_recovery_noop(exec)
            && exec
                .leg_results
                .iter()
                .chain(exec.rollback_results.iter())
                .all(|l| l.filled_qty <= Decimal::ZERO)
        {
            ambiguity_reasons.push("missing_filled_legs");
        }
        if let Some(id) = exec
            .execution_instance_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            distinct_instances.insert(id.to_string());
        }
        if first_cost_version.is_none() {
            first_cost_version = exec.cost_model_version.clone();
        }
        created_at_ms = created_at_ms.min(exec.timestamp_ms);
        updated_at_ms = updated_at_ms.max(exec.timestamp_ms);
        match role {
            ExecutionRole::Entry | ExecutionRole::Atomic => {
                has_entry_or_atomic = true;
                opened_at_ms = Some(opened_at_ms.map_or(exec.timestamp_ms, |t| t.min(exec.timestamp_ms)));
            }
            ExecutionRole::Exit | ExecutionRole::Rollback => {
                has_exit = true;
                closed_at_ms = Some(closed_at_ms.map_or(exec.timestamp_ms, |t| t.max(exec.timestamp_ms)));
                if !exec.notes.trim().is_empty() {
                    close_reason = Some(exec.notes.clone());
                }
            }
        }
    }

    let mut funding_usd = Decimal::ZERO;
    for ev in funding_events {
        if !ev.instance_id.trim().is_empty() && ev.instance_id.trim() != UNATTRIBUTED_INSTANCE_ID {
            distinct_instances.insert(ev.instance_id.trim().to_string());
        }
        if first_symbol.is_empty() && !ev.symbol.trim().is_empty() {
            first_symbol = ev.symbol.trim().to_ascii_uppercase();
        }
        if let Some(ref acct) = ev.account_id {
            if !acct.trim().is_empty() {
                acct_set.insert(acct.trim().to_string());
            }
        }
        funding_usd += ev.funding_usd;
        created_at_ms = created_at_ms.min(ev.settled_at_ms);
        updated_at_ms = updated_at_ms.max(ev.settled_at_ms);
    }

    if distinct_instances.is_empty() {
        ambiguity_reasons.push("missing_instance_id");
    } else if distinct_instances.len() > 1 {
        ambiguity_reasons.push("conflicting_instance_ids");
    }
    if has_exit && !has_entry_or_atomic {
        ambiguity_reasons.push("orphan_exit_without_entry");
    }
    if !funding_events.is_empty() && !has_entry_or_atomic {
        ambiguity_reasons.push("orphan_funding_without_entry");
    }

    let is_atomic_group = sorted_execs
        .iter()
        .all(|(r, _)| *r == ExecutionRole::Atomic)
        && !sorted_execs.is_empty();
    let (price_pnl_raw, fx_pnl_raw, max_open_qty, entry_notional_raw, exit_notional_raw, fee_raw) =
        compute_legs_pnl_and_open_qty(&sorted_execs, is_atomic_group);

    let total_trade_usd = (price_pnl_raw + fx_pnl_raw).round_dp(6);
    let price_pnl_usd = price_pnl_raw.round_dp(6);
    let fx_pnl_usd = (total_trade_usd - price_pnl_usd).round_dp(6);
    let fee_usd = fee_raw.round_dp(6);
    let funding_usd = funding_usd.round_dp(6);
    let net_pnl_usd = (price_pnl_usd + funding_usd + fx_pnl_usd - fee_usd).round_dp(6);

    let status = if !ambiguity_reasons.is_empty() {
        RoundTripStatus::Ambiguous
    } else if has_entry_or_atomic && max_open_qty <= OPEN_QTY_EPSILON {
        if closed_at_ms.is_none() {
            closed_at_ms = Some(updated_at_ms);
        }
        RoundTripStatus::Closed
    } else {
        closed_at_ms = None;
        RoundTripStatus::Open
    };

    let instance_id = distinct_instances
        .into_iter()
        .next()
        .unwrap_or_else(|| UNATTRIBUTED_INSTANCE_ID.to_string());
    let algorithm = default_algo
        .map(|a| a.archetype_key().to_string())
        .or_else(|| {
            sorted_execs
                .first()
                .map(|(_, e)| format!("{:?}", e.strategy).to_lowercase())
        })
        .unwrap_or_else(|| "unknown".to_string());

    Ok(CanonicalRoundTrip {
        round_trip_id,
        instance_id,
        algorithm,
        symbol: first_symbol,
        side: first_side,
        account_ids: acct_set.into_iter().collect(),
        status,
        opened_at_ms,
        closed_at_ms,
        entry_notional_usd: entry_notional_raw.round_dp(4),
        exit_notional_usd: exit_notional_raw.round_dp(4),
        price_pnl_usd,
        fee_usd,
        funding_usd,
        fx_pnl_usd,
        net_pnl_usd,
        funding_settlements_count: funding_events.len() as u64,
        close_reason,
        cost_model_version: first_cost_version,
        ambiguity_reason: if ambiguity_reasons.is_empty() {
            None
        } else {
            ambiguity_reasons.sort_unstable();
            ambiguity_reasons.dedup();
            Some(ambiguity_reasons.join(","))
        },
        created_at_ms: if created_at_ms == i64::MAX {
            0
        } else {
            created_at_ms
        },
        updated_at_ms: if updated_at_ms == i64::MIN {
            0
        } else {
            updated_at_ms
        },
    })
}

#[derive(Default)]
struct RoundTripLedgerInner {
    executions_by_id: BTreeMap<Uuid, (Uuid, ExecutionRole, ExecutionReport)>,
    rt_executions: BTreeMap<Uuid, Vec<Uuid>>,
    funding_by_event_id: BTreeMap<String, AuthoritativeFundingEvent>,
    rt_funding: BTreeMap<Uuid, Vec<String>>,
    rt_algos: BTreeMap<Uuid, AlgorithmId>,
    round_trips: BTreeMap<Uuid, CanonicalRoundTrip>,
    archived_by_instance: BTreeMap<String, ArchivedInstanceLedgerSummary>,
    archived_account_slices: BTreeMap<String, BTreeMap<i64, ArchivedAccountHourlySlice>>,
    archived_execution_ids: BoundedExecutionTombstoneSet,
    archived_funding_event_ids: BoundedTombstoneSet<String>,
    max_archived_closed_at_ms: i64,
    evicted_tombstone_max_ts_ms: i64,
    pending_evicted_round_trip_ids: Vec<Uuid>,
    archived_generation: u64,
}

impl RoundTripLedgerInner {
    fn recompute_and_store(&mut self, rt_id: Uuid) -> Result<CanonicalRoundTrip, LedgerIngestError> {
        let execs: Vec<(ExecutionRole, ExecutionReport)> = self
            .rt_executions
            .get(&rt_id)
            .into_iter()
            .flatten()
            .filter_map(|eid| {
                self.executions_by_id
                    .get(eid)
                    .map(|(_, role, rep)| (*role, rep.clone()))
            })
            .collect();
        let funds: Vec<AuthoritativeFundingEvent> = self
            .rt_funding
            .get(&rt_id)
            .into_iter()
            .flatten()
            .filter_map(|fid| self.funding_by_event_id.get(fid).cloned())
            .collect();
        let algo = self.rt_algos.get(&rt_id).copied();
        let rt = compute_canonical_round_trip(rt_id, &execs, &funds, algo)?;
        self.round_trips.insert(rt_id, rt.clone());
        Ok(rt)
    }

    /// 将即将驱逐的 `Closed` 闭环按与 `accumulate_account_round_trip_window` 100% 一致的口径折叠进 `(account_id, hour_bucket_ms)` 有界切片（保留最近 35 天 `<= 840` 桶）。
    fn fold_closed_round_trip_into_account_slices(
        &mut self,
        rt: &CanonicalRoundTrip,
        exec_ids: &[Uuid],
        fund_ids: &[String],
    ) {
        let mut accounts: BTreeSet<String> = BTreeSet::new();
        for eid in exec_ids {
            if let Some((_, _, rep)) = self.executions_by_id.get(eid) {
                for leg in rep.leg_results.iter().chain(rep.rollback_results.iter()) {
                    if let Some(acct) = leg
                        .account_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        accounts.insert(acct.to_string());
                    }
                }
            }
        }
        for fid in fund_ids {
            if let Some(ev) = self.funding_by_event_id.get(fid) {
                if let Some(acct) = ev
                    .account_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    accounts.insert(acct.to_string());
                }
            }
        }

        for acct in accounts {
            let mut leg_buckets: BTreeMap<(ExchangeId, String, InstrumentType), (LegBucketAcc, i64)> =
                BTreeMap::new();
            let mut record_event = |ts_ms: i64,
                                    d_trading: Decimal,
                                    d_funding: Decimal,
                                    d_fees: Decimal,
                                    d_turnover: Decimal| {
                let hour_bucket_ms = ts_ms.div_euclid(ARCHIVED_ACCOUNT_SLICE_BUCKET_MS)
                    * ARCHIVED_ACCOUNT_SLICE_BUCKET_MS;
                let acct_map = self
                    .archived_account_slices
                    .entry(acct.clone())
                    .or_default();
                let slice = acct_map.entry(hour_bucket_ms).or_insert_with(|| {
                    ArchivedAccountHourlySlice {
                        account_id: acct.clone(),
                        hour_bucket_ms,
                        min_event_ts_ms: ts_ms,
                        max_event_ts_ms: ts_ms,
                        trading_usd: Decimal::ZERO,
                        funding_usd: Decimal::ZERO,
                        fees_usd: Decimal::ZERO,
                        turnover_usd: Decimal::ZERO,
                        instance_ids: BTreeSet::new(),
                    }
                });
                slice.min_event_ts_ms = slice.min_event_ts_ms.min(ts_ms);
                slice.max_event_ts_ms = slice.max_event_ts_ms.max(ts_ms);
                slice.trading_usd += d_trading;
                slice.funding_usd += d_funding;
                slice.fees_usd += d_fees;
                slice.turnover_usd += d_turnover;
                if rt.instance_id != UNATTRIBUTED_INSTANCE_ID {
                    slice.instance_ids.insert(rt.instance_id.clone());
                }
            };

            for eid in exec_ids {
                let Some((_, role, rep)) = self.executions_by_id.get(eid) else {
                    continue;
                };
                let mut acct_touched_exec = false;
                let mut exec_fees = Decimal::ZERO;
                let mut exec_turnover = Decimal::ZERO;
                for leg in rep.leg_results.iter().chain(rep.rollback_results.iter()) {
                    if leg.account_id.as_deref() != Some(acct.as_str()) {
                        continue;
                    }
                    acct_touched_exec = true;
                    exec_fees += effective_leg_fee_usd(leg);
                    if leg.filled_qty > Decimal::ZERO {
                        if let Some(fx) = leg.quote_to_usd_fx.filter(|r| *r > Decimal::ZERO) {
                            exec_turnover += leg.filled_qty * leg.avg_fill_price * fx;
                        }
                    }
                    if *role != ExecutionRole::Atomic && leg.filled_qty > Decimal::ZERO {
                        let key = (
                            leg.exchange,
                            leg.symbol.trim().to_ascii_uppercase(),
                            leg.instrument,
                        );
                        let entry = leg_buckets
                            .entry(key)
                            .or_insert_with(|| (LegBucketAcc::default(), i64::MIN));
                        accumulate_leg_into_bucket(&mut entry.0, leg);
                        entry.1 = entry.1.max(rep.timestamp_ms);
                    }
                }
                let mut exec_atomic_pnl = Decimal::ZERO;
                if *role == ExecutionRole::Atomic
                    && acct_touched_exec
                    && rep.strategy == StrategyKind::Triangular
                {
                    if let Some((tri_pnl, open)) = compute_triangular_atomic_pnl(rep) {
                        if open <= OPEN_QTY_EPSILON {
                            exec_atomic_pnl += tri_pnl;
                        }
                    }
                }
                if acct_touched_exec {
                    record_event(
                        rep.timestamp_ms,
                        exec_atomic_pnl,
                        Decimal::ZERO,
                        exec_fees,
                        exec_turnover,
                    );
                }
            }

            for (bucket, latest_ts) in leg_buckets.values() {
                if *latest_ts > i64::MIN {
                    let (price_pnl, fx_pnl, open_qty) = compute_bucket_price_fx_and_open(bucket);
                    if open_qty <= OPEN_QTY_EPSILON {
                        record_event(
                            *latest_ts,
                            price_pnl + fx_pnl,
                            Decimal::ZERO,
                            Decimal::ZERO,
                            Decimal::ZERO,
                        );
                    }
                }
            }

            for fid in fund_ids {
                let Some(ev) = self.funding_by_event_id.get(fid) else {
                    continue;
                };
                if ev.account_id.as_deref() == Some(acct.as_str()) {
                    record_event(
                        ev.settled_at_ms,
                        Decimal::ZERO,
                        ev.funding_usd,
                        Decimal::ZERO,
                        Decimal::ZERO,
                    );
                }
            }

            if let Some(acct_map) = self.archived_account_slices.get_mut(&acct) {
                prune_account_hourly_buckets(acct_map);
            }
        }
    }

    /// 按最老闭合时间驱逐超出 `max_closed` 滑窗上限的 `Closed` 闭环：
    /// 先无损折叠进 `archived_by_instance` 与 `archived_account_slices`、登记有界幂等事件墓碑，再释放关联内存并返回本次驱逐的 `round_trip_id` 列表。
    fn evict_excess_closed_round_trips(&mut self, max_closed: usize) -> Vec<Uuid> {
        let closed_total = self
            .round_trips
            .values()
            .filter(|rt| rt.status == RoundTripStatus::Closed)
            .count();
        if closed_total <= max_closed {
            return Vec::new();
        }
        let to_evict_count = closed_total - max_closed;
        let mut closed_candidates: Vec<(i64, Uuid)> = self
            .round_trips
            .values()
            .filter(|rt| rt.status == RoundTripStatus::Closed)
            .map(|rt| (rt.closed_at_ms.unwrap_or(rt.updated_at_ms), rt.round_trip_id))
            .collect();
        closed_candidates.sort_unstable();
        closed_candidates.truncate(to_evict_count);

        let mut evicted_ids = Vec::with_capacity(closed_candidates.len());
        for (_, rt_id) in closed_candidates {
            let Some(rt) = self.round_trips.remove(&rt_id) else {
                continue;
            };
            let exec_ids = self.rt_executions.remove(&rt_id).unwrap_or_default();
            let fund_ids = self.rt_funding.remove(&rt_id).unwrap_or_default();
            self.fold_closed_round_trip_into_account_slices(&rt, &exec_ids, &fund_ids);
            let exec_cnt = exec_ids.len() as u64;
            let mut rt_max_ts = rt
                .closed_at_ms
                .unwrap_or(rt.updated_at_ms)
                .max(rt.updated_at_ms);
            for eid in exec_ids {
                let exec_ts = if let Some((_, _, rep)) = self.executions_by_id.remove(&eid) {
                    rt_max_ts = rt_max_ts.max(rep.timestamp_ms);
                    rep.timestamp_ms
                } else {
                    rt_max_ts
                };
                if let Some(popped_ts) = self.archived_execution_ids.insert(eid, exec_ts) {
                    self.evicted_tombstone_max_ts_ms =
                        self.evicted_tombstone_max_ts_ms.max(popped_ts);
                }
            }
            self.max_archived_closed_at_ms = self.max_archived_closed_at_ms.max(rt_max_ts);
            for fid in fund_ids {
                self.archived_funding_event_ids.insert(fid.clone());
                self.funding_by_event_id.remove(&fid);
            }
            self.rt_algos.remove(&rt_id);
            if rt.instance_id != UNATTRIBUTED_INSTANCE_ID {
                let summary = self
                    .archived_by_instance
                    .entry(rt.instance_id.clone())
                    .or_insert_with(|| ArchivedInstanceLedgerSummary {
                        instance_id: rt.instance_id.clone(),
                        ..Default::default()
                    });
                summary.fold_closed_round_trip(&rt, exec_cnt);
            }
            self.pending_evicted_round_trip_ids.push(rt_id);
            evicted_ids.push(rt_id);
        }
        if !evicted_ids.is_empty() {
            self.archived_generation = self.archived_generation.saturating_add(1);
        }
        evicted_ids
    }

    /// 按 `(account_id, exchange, base_asset, settled_at_ms)` 在全部非 `Ambiguous` 的开仓与已平仓闭环中唯一匹配资金费归属。
    fn find_unique_funding_target(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        symbol: &str,
        settled_at_ms: i64,
    ) -> Option<(Uuid, String)> {
        const OPEN_SKEW_MS: i64 = 2_000;
        const CLOSE_SKEW_MS: i64 = 5_000;
        let target_base = symbol_base_upper(symbol);
        if target_base.is_empty() {
            return None;
        }
        let mut matched: Option<(Uuid, String)> = None;
        for (rt_id, rt) in &self.round_trips {
            if rt.status == RoundTripStatus::Ambiguous
                || rt.instance_id == UNATTRIBUTED_INSTANCE_ID
            {
                continue;
            }
            let Some(exec_ids) = self.rt_executions.get(rt_id).filter(|v| !v.is_empty()) else {
                continue;
            };
            let opened = rt.opened_at_ms.unwrap_or(rt.created_at_ms);
            if settled_at_ms < opened.saturating_sub(OPEN_SKEW_MS) {
                continue;
            }
            if let Some(closed) = rt.closed_at_ms {
                if settled_at_ms > closed.saturating_add(CLOSE_SKEW_MS) {
                    continue;
                }
            }
            let has_matching_perp = exec_ids.iter().any(|eid| {
                self.executions_by_id.get(eid).is_some_and(|(_, _, rep)| {
                    rep.leg_results
                        .iter()
                        .chain(rep.rollback_results.iter())
                        .any(|leg| {
                            leg.filled_qty > Decimal::ZERO
                                && leg.instrument == InstrumentType::Perp
                                && leg.exchange == exchange
                                && leg.account_id.as_deref() == Some(account_id)
                                && symbol_base_upper(&leg.symbol) == target_base
                        })
                })
            });
            if !has_matching_perp {
                continue;
            }
            if matched.is_some() {
                // 多个候选闭环同时覆盖同一结算时刻时 Fail-Closed 隔离，严禁随机归属
                return None;
            }
            matched = Some((*rt_id, rt.instance_id.clone()));
        }
        matched
    }
}

fn prune_account_hourly_buckets(acct_map: &mut BTreeMap<i64, ArchivedAccountHourlySlice>) {
    if let Some(&latest_bucket) = acct_map.keys().next_back() {
        let min_keep_bucket = latest_bucket.saturating_sub(
            (MAX_ARCHIVED_ACCOUNT_HOURLY_BUCKETS as i64 - 1) * ARCHIVED_ACCOUNT_SLICE_BUCKET_MS,
        );
        acct_map.retain(|&b, _| b >= min_keep_bucket);
    }
    while acct_map.len() > MAX_ARCHIVED_ACCOUNT_HOURLY_BUCKETS {
        let Some(&oldest_key) = acct_map.keys().next() else {
            break;
        };
        acct_map.remove(&oldest_key);
    }
}

fn deterministic_quarantine_uuid(key: &str) -> Uuid {
    // 确定性 128-bit FNV-1a 双盐摘要，跨进程重启与平台完全一致且零额外依赖
    let mut h1: u64 = 0xcbf29ce484222325;
    let mut h2: u64 = 0x84222325cbf29ce4;
    for &b in key.as_bytes() {
        h1 ^= b as u64;
        h1 = h1.wrapping_mul(0x100000001b3);
        h2 ^= (b ^ 0x5a) as u64;
        h2 = h2.wrapping_mul(0x100000001b3);
    }
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&h1.to_be_bytes());
    bytes[8..].copy_from_slice(&h2.to_be_bytes());
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

fn symbol_base_upper(symbol: &str) -> String {
    let trimmed = symbol.trim();
    trimmed
        .split('/')
        .next()
        .unwrap_or(trimmed)
        .trim()
        .to_ascii_uppercase()
}

/// 线程安全规范闭环账本单一事实源容器（支持幂等写入、乱序重放、实例投影、实时 `MarketStore` 手续费折算与结算对账守卫）。
#[derive(Clone, Default)]
pub struct CanonicalRoundTripLedger {
    inner: Arc<RwLock<RoundTripLedgerInner>>,
    market_store: Arc<RwLock<Option<arb_venues::market::store::MarketStore>>>,
}

impl CanonicalRoundTripLedger {
    pub fn new() -> Self {
        Self::default()
    }

    /// 构造自定义事件墓碑容量的规范闭环账本（供高密度墓碑溢出边界回归测试使用）。
    pub fn with_tombstone_capacity(capacity: usize) -> Self {
        let inner = RoundTripLedgerInner {
            archived_execution_ids: BoundedExecutionTombstoneSet::with_capacity(capacity),
            archived_funding_event_ids: BoundedTombstoneSet::with_capacity(capacity),
            ..Default::default()
        };
        Self {
            inner: Arc::new(RwLock::new(inner)),
            market_store: Arc::new(RwLock::new(None)),
        }
    }

    /// 链式挂载实时 `MarketStore`，用于按实时标记价精确折算 `BNB` / 基础币等非稳定币权威手续费。
    pub fn with_market_store(self, store: arb_venues::market::store::MarketStore) -> Self {
        self.attach_market_store(store);
        self
    }

    /// 运行期挂载或更新实时 `MarketStore` 引用。
    pub fn attach_market_store(&self, store: arb_venues::market::store::MarketStore) {
        *self.market_store.write() = Some(store);
    }

    /// 幂等写入一笔成交回报并确定性重算所属闭环投影；被风控拦截或零变动崩溃占位回报直接跳过返回 `Ok(None)`。
    pub fn ingest_execution(
        &self,
        exec: &ExecutionReport,
        default_algo: Option<AlgorithmId>,
    ) -> Result<Option<(CanonicalRoundTrip, RoundTripExecutionLink)>, LedgerIngestError> {
        if exec.status == ExecutionStatus::RejectedByRisk || is_crash_recovery_noop(exec) {
            return Ok(None);
        }
        for leg in exec.leg_results.iter().chain(exec.rollback_results.iter()) {
            validate_leg(exec.execution_id, leg)?;
        }
        if exec.round_trip_id.is_nil() {
            return Err(LedgerIngestError::InvalidLegData {
                execution_id: exec.execution_id,
                leg_index: 0,
                reason: "nil round_trip_id",
            });
        }
        let role = exec.execution_role;
        let rt_id = exec.round_trip_id;

        let mut guard = self.inner.write();
        if guard.archived_execution_ids.contains(&exec.execution_id) {
            return Ok(None);
        }
        if let Some(&(existing_rt, existing_role, _)) =
            guard.executions_by_id.get(&exec.execution_id)
        {
            if existing_rt != rt_id {
                return Err(LedgerIngestError::ExecutionRoundTripConflict {
                    execution_id: exec.execution_id,
                    existing_rt,
                    requested_rt: rt_id,
                });
            }
            let rt = match guard.round_trips.get(&existing_rt).cloned() {
                Some(cached) => cached,
                None => guard.recompute_and_store(existing_rt)?,
            };
            let link = RoundTripExecutionLink {
                round_trip_id: existing_rt,
                execution_id: exec.execution_id,
                role: existing_role,
                created_at_ms: exec.timestamp_ms,
            };
            return Ok(Some((rt, link)));
        }

        if let Some(algo) = default_algo {
            guard.rt_algos.entry(rt_id).or_insert(algo);
        }
        guard
            .executions_by_id
            .insert(exec.execution_id, (rt_id, role, exec.clone()));
        guard
            .rt_executions
            .entry(rt_id)
            .or_default()
            .push(exec.execution_id);

        let rt = guard.recompute_and_store(rt_id)?;
        let _ = guard.evict_excess_closed_round_trips(MAX_RESIDENT_CLOSED_ROUND_TRIPS);
        let link = RoundTripExecutionLink {
            round_trip_id: rt_id,
            execution_id: exec.execution_id,
            role,
            created_at_ms: exec.timestamp_ms,
        };
        Ok(Some((rt, link)))
    }

    /// 幂等写入一笔交易所权威资金费现金流事件并重算所属闭环；若事件已随历史闭环归档驱逐则幂等跳过返回 `Ok(None)`。
    pub fn ingest_funding_event(
        &self,
        ev: AuthoritativeFundingEvent,
    ) -> Result<Option<CanonicalRoundTrip>, LedgerIngestError> {
        if ev.exchange_event_id.trim().is_empty() {
            return Err(LedgerIngestError::InvalidFundingEvent {
                event_id: ev.exchange_event_id,
                reason: "empty exchange_event_id",
            });
        }
        if ev.symbol.trim().is_empty() {
            return Err(LedgerIngestError::InvalidFundingEvent {
                event_id: ev.exchange_event_id,
                reason: "empty symbol",
            });
        }
        let mut guard = self.inner.write();
        if guard
            .archived_funding_event_ids
            .contains(&ev.exchange_event_id)
        {
            return Ok(None);
        }
        if let Some(existing) = guard.funding_by_event_id.get(&ev.exchange_event_id) {
            let rt_id = existing.round_trip_id;
            let rt = match guard.round_trips.get(&rt_id).cloned() {
                Some(cached) => cached,
                None => guard.recompute_and_store(rt_id)?,
            };
            return Ok(Some(rt));
        }
        let rt_id = ev.round_trip_id;
        let event_id = ev.exchange_event_id.clone();
        guard.funding_by_event_id.insert(event_id.clone(), ev);
        guard.rt_funding.entry(rt_id).or_default().push(event_id);
        let rt = guard.recompute_and_store(rt_id)?;
        let _ = guard.evict_excess_closed_round_trips(MAX_RESIDENT_CLOSED_ROUND_TRIPS);
        Ok(Some(rt))
    }

    /// 将交易所结算流水解析出的单笔权威资金费记录归属到唯一匹配的开仓或已平仓闭环；
    /// 若命中已归档闭环墓碑则幂等跳过返回 `Ok(None)`（绝不在第 `4,097` 笔驱逐后将历史重同步资金费误判为 `Ambiguous`）；
    /// 真实无法唯一归属的事件使用确定性隔离 ID 标记为 `RoundTripStatus::Ambiguous`，绝不污染策略投影。
    pub fn ingest_exchange_funding_record(
        &self,
        account_id: &str,
        rec: &ExchangeFundingRecord,
    ) -> Result<Option<(CanonicalRoundTrip, AuthoritativeFundingEvent)>, LedgerIngestError> {
        let acct = account_id.trim();
        let raw_id = rec.raw_event_id.trim();
        if acct.is_empty() || raw_id.is_empty() {
            return Err(LedgerIngestError::InvalidFundingEvent {
                event_id: raw_id.to_string(),
                reason: "empty account_id or raw_event_id",
            });
        }
        if rec.symbol.trim().is_empty() {
            return Err(LedgerIngestError::InvalidFundingEvent {
                event_id: raw_id.to_string(),
                reason: "empty symbol",
            });
        }
        let exchange_event_id = format!("{acct}:{raw_id}");
        let mut guard = self.inner.write();
        if guard
            .archived_funding_event_ids
            .contains(&exchange_event_id)
        {
            return Ok(None);
        }
        if let Some(existing) = guard.funding_by_event_id.get(&exchange_event_id).cloned() {
            let rt = match guard.round_trips.get(&existing.round_trip_id).cloned() {
                Some(cached) => cached,
                None => guard.recompute_and_store(existing.round_trip_id)?,
            };
            return Ok(Some((rt, existing)));
        }
        let (round_trip_id, instance_id) = guard
            .find_unique_funding_target(acct, rec.exchange, &rec.symbol, rec.settled_at_ms)
            .unwrap_or_else(|| {
                let quarantine_id = deterministic_quarantine_uuid(&exchange_event_id);
                (quarantine_id, UNATTRIBUTED_INSTANCE_ID.to_string())
            });
        let ev = AuthoritativeFundingEvent {
            exchange_event_id: exchange_event_id.clone(),
            round_trip_id,
            instance_id,
            account_id: Some(acct.to_string()),
            exchange: rec.exchange,
            symbol: rec.symbol.trim().to_ascii_uppercase(),
            funding_usd: rec.funding_usd,
            settled_at_ms: rec.settled_at_ms,
        };
        guard
            .funding_by_event_id
            .insert(exchange_event_id.clone(), ev.clone());
        guard
            .rt_funding
            .entry(round_trip_id)
            .or_default()
            .push(exchange_event_id);
        let rt = guard.recompute_and_store(round_trip_id)?;
        let _ = guard.evict_excess_closed_round_trips(MAX_RESIDENT_CLOSED_ROUND_TRIPS);
        Ok(Some((rt, ev)))
    }

    /// 清空全部内存账本状态（供离线重建或测试重置使用，保留当前墓碑集容量上限配置）。
    pub fn clear(&self) {
        let mut guard = self.inner.write();
        let exec_cap = guard.archived_execution_ids.capacity;
        let fund_cap = guard.archived_funding_event_ids.capacity;
        *guard = RoundTripLedgerInner {
            archived_execution_ids: BoundedExecutionTombstoneSet::with_capacity(exec_cap),
            archived_funding_event_ids: BoundedTombstoneSet::with_capacity(fund_cap),
            ..Default::default()
        };
    }

    /// 从历史持久化事件幂等全量重建规范闭环账本。
    pub fn rebuild_from_historical_records(
        &self,
        input: HistoricalRebuildInput<'_>,
    ) -> Result<LedgerRebuildReport, LedgerIngestError> {
        let mut execs: Vec<&ExecutionReport> = input
            .executions
            .iter()
            .filter(|e| input.from_ms.is_none_or(|from| e.timestamp_ms >= from))
            .collect();
        execs.sort_by_key(|e| (e.timestamp_ms, e.execution_id));

        let mut funds: Vec<&AuthoritativeFundingEvent> = input
            .funding_events
            .iter()
            .filter(|f| input.from_ms.is_none_or(|from| f.settled_at_ms >= from))
            .collect();
        funds.sort_by_key(|f| (f.settled_at_ms, f.exchange_event_id.clone()));

        self.clear();
        let mut exec_count = 0usize;
        for exec in execs {
            let inst_id = exec.execution_instance_id.as_deref().unwrap_or_default();
            let algo = input.known_instance_algorithms.get(inst_id).copied();
            if self.ingest_execution(exec, algo)?.is_some() {
                exec_count += 1;
            }
        }
        let mut fund_count = 0usize;
        for ev in funds {
            if self.ingest_funding_event(ev.clone())?.is_some() {
                fund_count += 1;
            }
        }
        let all = self.list_round_trips();
        let archived_closed: usize = self
            .inner
            .read()
            .archived_by_instance
            .values()
            .map(|s| s.closed_round_trips_count as usize)
            .sum();
        let open_count = all
            .iter()
            .filter(|r| r.status == RoundTripStatus::Open)
            .count();
        let closed_count = all
            .iter()
            .filter(|r| r.status == RoundTripStatus::Closed)
            .count()
            + archived_closed;
        let ambiguous_count = all
            .iter()
            .filter(|r| r.status == RoundTripStatus::Ambiguous)
            .count();
        Ok(LedgerRebuildReport {
            executions_processed: exec_count,
            funding_events_processed: fund_count,
            round_trips_total: all.len() + archived_closed,
            open_count,
            closed_count,
            ambiguous_count,
        })
    }

    /// `O(N)` 批量启动水合：一次写锁批量装载全部历史成交与权威资金费，随后仅对每个唯一 `round_trip_id` 重算一次。
    pub fn hydrate_batch(
        &self,
        executions: &[ExecutionReport],
        funding_events: &[AuthoritativeFundingEvent],
        algo_by_rt: &BTreeMap<Uuid, AlgorithmId>,
    ) -> Result<Vec<CanonicalRoundTrip>, LedgerIngestError> {
        let mut touched_rts: BTreeSet<Uuid> = BTreeSet::new();
        let mut guard = self.inner.write();
        for exec in executions {
            if exec.status == ExecutionStatus::RejectedByRisk
                || is_crash_recovery_noop(exec)
                || guard.archived_execution_ids.contains(&exec.execution_id)
            {
                continue;
            }
            if exec.round_trip_id.is_nil() {
                return Err(LedgerIngestError::InvalidLegData {
                    execution_id: exec.execution_id,
                    leg_index: 0,
                    reason: "nil round_trip_id",
                });
            }
            for leg in exec.leg_results.iter().chain(exec.rollback_results.iter()) {
                validate_leg(exec.execution_id, leg)?;
            }
            let rt_id = exec.round_trip_id;
            let role = exec.execution_role;
            if let Some(&(existing_rt, _, _)) = guard.executions_by_id.get(&exec.execution_id) {
                if existing_rt != rt_id {
                    return Err(LedgerIngestError::ExecutionRoundTripConflict {
                        execution_id: exec.execution_id,
                        existing_rt,
                        requested_rt: rt_id,
                    });
                }
                continue;
            }
            if let Some(&algo) = algo_by_rt.get(&rt_id) {
                guard.rt_algos.entry(rt_id).or_insert(algo);
            }
            guard
                .executions_by_id
                .insert(exec.execution_id, (rt_id, role, exec.clone()));
            guard
                .rt_executions
                .entry(rt_id)
                .or_default()
                .push(exec.execution_id);
            touched_rts.insert(rt_id);
        }
        for ev in funding_events {
            if ev.exchange_event_id.trim().is_empty()
                || ev.symbol.trim().is_empty()
                || guard
                    .archived_funding_event_ids
                    .contains(&ev.exchange_event_id)
            {
                continue;
            }
            if guard.funding_by_event_id.contains_key(&ev.exchange_event_id) {
                continue;
            }
            let rt_id = ev.round_trip_id;
            guard
                .funding_by_event_id
                .insert(ev.exchange_event_id.clone(), ev.clone());
            guard
                .rt_funding
                .entry(rt_id)
                .or_default()
                .push(ev.exchange_event_id.clone());
            touched_rts.insert(rt_id);
        }
        let mut updated = Vec::with_capacity(touched_rts.len());
        for rt_id in touched_rts {
            updated.push(guard.recompute_and_store(rt_id)?);
        }
        let _ = guard.evict_excess_closed_round_trips(MAX_RESIDENT_CLOSED_ROUND_TRIPS);
        Ok(updated)
    }

    /// 将交易所权威成交明细中的真实手续费与现货买单真实基础币扣费按 `(account_id, exchange, order_id)` 回灌到对应成交腿，
    /// 通过挂载的实时 `MarketStore` 精确折算 `BNB` / 基础币等非稳定币手续费，并在平台币抵扣时自动将现货买单 `fee_in_base_qty` 校准为 `0`，
    /// 确保全量卖出后闭环 100% 闭合为 `RoundTripStatus::Closed`。
    pub fn apply_authoritative_trade_fees(
        &self,
        account_id: &str,
        trades: &[ExchangeSyncedTrade],
    ) -> Result<Vec<(ExecutionReport, CanonicalRoundTrip)>, LedgerIngestError> {
        let store_snap = self.market_store.read().clone();
        self.apply_authoritative_trade_fees_with_store(account_id, trades, store_snap.as_ref())
    }

    /// 使用显式传入的可选实时 `MarketStore` 回灌交易所权威成交手续费与现货买单真实基础币扣减量。
    pub fn apply_authoritative_trade_fees_with_store(
        &self,
        account_id: &str,
        trades: &[ExchangeSyncedTrade],
        store: Option<&arb_venues::market::store::MarketStore>,
    ) -> Result<Vec<(ExecutionReport, CanonicalRoundTrip)>, LedgerIngestError> {
        #[derive(Default)]
        struct OrderAuthoritativeAcc {
            fee_usd_sum: Decimal,
            has_unpriceable_fee: bool,
            spot_buy_base_fee_qty: Decimal,
            matched_qty: Decimal,
            has_spot_buy_trades: bool,
            seen_trade_uids: BTreeSet<String>,
        }

        let acct = account_id.trim();
        if acct.is_empty() || trades.is_empty() {
            return Ok(Vec::new());
        }
        let mut by_order: BTreeMap<(ExchangeId, String), OrderAuthoritativeAcc> = BTreeMap::new();
        for t in trades {
            let oid = t.order_id.trim();
            if oid.is_empty() || t.account_id.trim() != acct {
                continue;
            }
            let dedup_uid = if !t.trade_id.trim().is_empty() {
                format!("{}:{}", t.exchange.as_str(), t.trade_id.trim())
            } else {
                t.uid.clone()
            };
            let entry = by_order.entry((t.exchange, oid.to_string())).or_default();
            if !dedup_uid.is_empty() && !entry.seen_trade_uids.insert(dedup_uid) {
                continue;
            }

            let resolved_asset = arb_venues::execution::venues::resolve_fee_asset_or_default(
                Some(t.fee_asset.as_str()),
                t.exchange,
                t.instrument,
                t.side,
                &t.symbol,
            );
            if t.instrument == InstrumentType::Spot && t.side == Side::Buy {
                entry.has_spot_buy_trades = true;
                entry.matched_qty += t.qty.max(Decimal::ZERO);
                let base_up = symbol_base_upper(&t.symbol);
                if resolved_asset
                    .as_deref()
                    .is_some_and(|fa| !base_up.is_empty() && fa.eq_ignore_ascii_case(&base_up))
                {
                    entry.spot_buy_base_fee_qty += t.fee.abs();
                }
            }

            match crate::resolve_trade_fee_usd_with_store(t, store) {
                Some(fee_usd) => entry.fee_usd_sum += fee_usd,
                None => entry.has_unpriceable_fee = true,
            }
        }
        if by_order.is_empty() {
            return Ok(Vec::new());
        }
        let mut guard = self.inner.write();
        let mut changed_execs: Vec<(Uuid, Uuid)> = Vec::new();
        for (&exec_id, (rt_id, _, rep)) in guard.executions_by_id.iter_mut() {
            let mut mutated = false;
            for leg in rep
                .leg_results
                .iter_mut()
                .chain(rep.rollback_results.iter_mut())
            {
                if leg.account_id.as_deref() != Some(acct) {
                    continue;
                }
                let Some(oid) = leg
                    .exchange_order_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let Some(ord_acc) = by_order.get(&(leg.exchange, oid.to_string())) else {
                    continue;
                };
                if !ord_acc.has_unpriceable_fee {
                    let rounded = ord_acc.fee_usd_sum.round_dp(6);
                    if leg.authoritative_fee_usd != Some(rounded) {
                        leg.authoritative_fee_usd = Some(rounded);
                        mutated = true;
                    }
                }
                // 现货买单基础币扣减量校准：仅当真实扣费币种等于 `base_asset` 时才存在基础币扣减；
                // 开启 BNB 平台币抵扣或 UTA 扣计价币时 `spot_buy_base_fee_qty == 0`，校准后全量卖出即可精确闭合为 `Closed`。
                if leg.instrument == InstrumentType::Spot
                    && leg.side == Side::Buy
                    && ord_acc.has_spot_buy_trades
                    && leg.filled_qty > Decimal::ZERO
                    && (ord_acc.spot_buy_base_fee_qty.is_zero()
                        || (ord_acc.matched_qty - leg.filled_qty).abs() <= OPEN_QTY_EPSILON)
                {
                    let auth_base_fee = ord_acc
                        .spot_buy_base_fee_qty
                        .min(leg.filled_qty)
                        .normalize();
                    if leg.fee_in_base_qty != auth_base_fee {
                        leg.fee_in_base_qty = auth_base_fee;
                        mutated = true;
                    }
                }
            }
            if mutated {
                changed_execs.push((exec_id, *rt_id));
            }
        }
        let mut recomputed_rts: BTreeMap<Uuid, CanonicalRoundTrip> = BTreeMap::new();
        for &(_, rt_id) in &changed_execs {
            if let std::collections::btree_map::Entry::Vacant(e) = recomputed_rts.entry(rt_id) {
                let rt = guard.recompute_and_store(rt_id)?;
                e.insert(rt);
            }
        }
        let mut out = Vec::with_capacity(changed_execs.len());
        for (exec_id, rt_id) in changed_execs {
            if let (Some((_, _, rep)), Some(rt)) = (
                guard.executions_by_id.get(&exec_id),
                recomputed_rts.get(&rt_id),
            ) {
                out.push((rep.clone(), rt.clone()));
            }
        }
        Ok(out)
    }

    /// 返回指定账户在规范闭环账本中最早一条成交或资金费记录的时间戳（毫秒），用于对齐对账窗口起点。
    pub fn account_coverage_start_ms(&self, account_id: &str) -> Option<i64> {
        let acct = account_id.trim();
        if acct.is_empty() {
            return None;
        }
        let guard = self.inner.read();
        let mut earliest: Option<i64> = None;
        if let Some(slices) = guard.archived_account_slices.get(acct) {
            for slice in slices.values() {
                earliest =
                    Some(earliest.map_or(slice.min_event_ts_ms, |e| e.min(slice.min_event_ts_ms)));
            }
        }
        for (_, _, rep) in guard.executions_by_id.values() {
            let belongs = rep
                .leg_results
                .iter()
                .chain(rep.rollback_results.iter())
                .any(|l| l.account_id.as_deref() == Some(acct));
            if belongs {
                earliest = Some(earliest.map_or(rep.timestamp_ms, |e| e.min(rep.timestamp_ms)));
            }
        }
        for ev in guard.funding_by_event_id.values() {
            if ev.account_id.as_deref() == Some(acct) {
                earliest = Some(earliest.map_or(ev.settled_at_ms, |e| e.min(ev.settled_at_ms)));
            }
        }
        earliest
    }

    /// 读取指定策略实例已归档驱逐的历史 `Closed` 闭环基线摘要。
    pub fn archived_instance_summary(
        &self,
        instance_id: &str,
    ) -> Option<ArchivedInstanceLedgerSummary> {
        self.inner
            .read()
            .archived_by_instance
            .get(instance_id)
            .cloned()
    }

    /// 判断账本是否已装载或生成过任何持久化归档基线（实例摘要、账户小时桶切片或事件墓碑）。
    pub fn has_archived_baseline(&self) -> bool {
        let guard = self.inner.read();
        !guard.archived_by_instance.is_empty()
            || !guard.archived_account_slices.is_empty()
            || !guard.archived_execution_ids.is_empty()
            || !guard.archived_funding_event_ids.is_empty()
            || guard.max_archived_closed_at_ms > 0
            || guard.evicted_tombstone_max_ts_ms > 0
    }

    /// 判断指定 `execution_id` 是否位于已归档闭环事件墓碑集中。
    pub fn is_archived_execution_id(&self, execution_id: &Uuid) -> bool {
        self.inner.read().archived_execution_ids.contains(execution_id)
    }

    /// 返回真正从 `65,536` 容量 `archived_execution_ids` 墓碑集中溢出弹出的历史成交最大时间戳水位（未溢出前严格为 `0`）。
    pub fn evicted_tombstone_max_ts_ms(&self) -> i64 {
        self.inner.read().evicted_tombstone_max_ts_ms
    }

    /// 返回当前已归档闭环及关联事件的最大时间戳水位（毫秒，无归档历史时为 `0`）。
    pub fn max_archived_event_ts_ms(&self) -> i64 {
        let guard = self.inner.read();
        let slice_max = guard
            .archived_account_slices
            .values()
            .flat_map(|m| m.values())
            .map(|s| s.max_event_ts_ms)
            .max()
            .unwrap_or(0);
        guard.max_archived_closed_at_ms.max(slice_max)
    }

    /// 返回当前已归档状态递增代数（每次发生滑窗驱逐或恢复归档基线时递增，供持久层无锁检测增量变更）。
    pub fn archived_generation(&self) -> u64 {
        self.inner.read().archived_generation
    }

    /// 导出完整已归档快照（实例终身基线 + 35 天账户小时桶对账切片 + 有界 FIFO 事件墓碑集）。
    pub fn export_archived_snapshot(&self) -> ArchivedRoundTripLedgerSnapshot {
        let guard = self.inner.read();
        let mut account_hourly_slices = BTreeMap::new();
        let mut slice_max_ts = 0i64;
        for (acct, buckets) in &guard.archived_account_slices {
            if !buckets.is_empty() {
                for s in buckets.values() {
                    slice_max_ts = slice_max_ts.max(s.max_event_ts_ms);
                }
                account_hourly_slices
                    .insert(acct.clone(), buckets.values().cloned().collect());
            }
        }
        let (archived_execution_ids, archived_execution_timestamps_ms) =
            guard.archived_execution_ids.to_vecs();
        ArchivedRoundTripLedgerSnapshot {
            summaries: guard.archived_by_instance.clone(),
            account_hourly_slices,
            archived_execution_ids,
            archived_execution_timestamps_ms,
            archived_funding_event_ids: guard.archived_funding_event_ids.to_vec(),
            max_archived_closed_at_ms: guard.max_archived_closed_at_ms.max(slice_max_ts),
            evicted_tombstone_max_ts_ms: guard.evicted_tombstone_max_ts_ms,
        }
    }

    /// 从持久层恢复已归档快照（作为唯一归档事实源，跨重启零双倍累加）。
    pub fn restore_archived_snapshot(&self, snapshot: ArchivedRoundTripLedgerSnapshot) {
        let mut guard = self.inner.write();
        guard.archived_by_instance = snapshot.summaries;
        guard.archived_account_slices.clear();
        let mut slice_max_ts = snapshot.max_archived_closed_at_ms;
        for (acct, slices) in snapshot.account_hourly_slices {
            let mut map = BTreeMap::new();
            for s in slices {
                slice_max_ts = slice_max_ts.max(s.max_event_ts_ms);
                map.insert(s.hour_bucket_ms, s);
            }
            prune_account_hourly_buckets(&mut map);
            if !map.is_empty() {
                guard.archived_account_slices.insert(acct, map);
            }
        }
        let popped_ts = guard.archived_execution_ids.replace_from_vecs(
            snapshot.archived_execution_ids,
            snapshot.archived_execution_timestamps_ms,
        );
        guard
            .archived_funding_event_ids
            .replace_from_vec(snapshot.archived_funding_event_ids);
        guard.max_archived_closed_at_ms = slice_max_ts;
        guard.evicted_tombstone_max_ts_ms = snapshot
            .evicted_tombstone_max_ts_ms
            .max(popped_ts.unwrap_or(0));
    }

    /// 原子取出尚未落盘清理的已驱逐 `round_trip_id` 列表。
    pub fn drain_pending_evicted_round_trip_ids(&self) -> Vec<Uuid> {
        std::mem::take(&mut self.inner.write().pending_evicted_round_trip_ids)
    }

    /// 当持久层单事务 `archive_and_prune_round_trips` 失败时，将未清理的 `round_trip_id` 重新放回待清理队列。
    pub fn requeue_pending_evicted_round_trip_ids(&self, ids: Vec<Uuid>) {
        if ids.is_empty() {
            return;
        }
        let mut guard = self.inner.write();
        let mut merged = ids;
        merged.append(&mut guard.pending_evicted_round_trip_ids);
        guard.pending_evicted_round_trip_ids = merged;
    }

    /// 手动将常驻 `Closed` 闭环裁剪至指定上限 `max_closed`，返回本次驱逐的 `round_trip_id` 列表。
    pub fn evict_closed_round_trips_with_ids(&self, max_closed: usize) -> Vec<Uuid> {
        self.inner.write().evict_excess_closed_round_trips(max_closed)
    }

    /// 手动将常驻 `Closed` 闭环裁剪至指定上限 `max_closed` 并无损折叠进归档快照（返回本次驱逐条数）。
    pub fn evict_closed_round_trips_to_cap(&self, max_closed: usize) -> usize {
        self.evict_closed_round_trips_with_ids(max_closed).len()
    }

    /// `O(R)` 单遍扫描计算全部策略实例的规范只读投影（叠加 `ArchivedInstanceLedgerSummary` 历史基线，彻底消除启动水合期间的 `O(N*R)` 嵌套扫描）。
    pub fn project_all_instances(&self) -> BTreeMap<String, InstanceCanonicalProjection> {
        let guard = self.inner.read();
        let mut by_instance: BTreeMap<String, Vec<&CanonicalRoundTrip>> = BTreeMap::new();
        for inst_id in guard.archived_by_instance.keys() {
            if inst_id != UNATTRIBUTED_INSTANCE_ID {
                by_instance.entry(inst_id.clone()).or_default();
            }
        }
        for rt in guard.round_trips.values() {
            if rt.instance_id == UNATTRIBUTED_INSTANCE_ID {
                continue;
            }
            by_instance
                .entry(rt.instance_id.clone())
                .or_default()
                .push(rt);
        }
        let mut out = BTreeMap::new();
        for (inst_id, mut rts) in by_instance {
            rts.sort_by_key(|rt| (rt.closed_at_ms.unwrap_or(rt.updated_at_ms), rt.round_trip_id));
            let proj = accumulate_instance_projection(&guard, &inst_id, &rts);
            out.insert(inst_id, proj);
        }
        out
    }

    /// 计算指定策略实例的规范只读投影（排除 `Ambiguous` 脏记录，严格由规范闭环聚合得出）。
    pub fn project_instance(&self, instance_id: &str) -> InstanceCanonicalProjection {
        let guard = self.inner.read();
        let mut ordered_rts: Vec<&CanonicalRoundTrip> = guard
            .round_trips
            .values()
            .filter(|rt| rt.instance_id == instance_id)
            .collect();
        ordered_rts.sort_by_key(|rt| (rt.closed_at_ms.unwrap_or(rt.updated_at_ms), rt.round_trip_id));
        accumulate_instance_projection(&guard, instance_id, &ordered_rts)
    }

    /// 返回全部规范闭环记录（按更新时间倒序）。
    pub fn list_round_trips(&self) -> Vec<CanonicalRoundTrip> {
        let mut list: Vec<CanonicalRoundTrip> =
            self.inner.read().round_trips.values().cloned().collect();
        list.sort_by(|a, b| {
            b.updated_at_ms
                .cmp(&a.updated_at_ms)
                .then_with(|| a.round_trip_id.cmp(&b.round_trip_id))
        });
        list
    }

    /// 返回全部闭环与成交的 1:N 关联记录。
    pub fn list_execution_links(&self) -> Vec<RoundTripExecutionLink> {
        self.inner
            .read()
            .executions_by_id
            .iter()
            .map(|(&exec_id, (rt_id, role, rep))| RoundTripExecutionLink {
                round_trip_id: *rt_id,
                execution_id: exec_id,
                role: *role,
                created_at_ms: rep.timestamp_ms,
            })
            .collect()
    }

    /// 返回规范闭环账本中全部已登记的成交回报（按时间戳倒序、执行编号升序确定性排列）。
    pub fn list_executions(&self) -> Vec<ExecutionReport> {
        let mut list: Vec<ExecutionReport> = self
            .inner
            .read()
            .executions_by_id
            .values()
            .map(|(_, _, rep)| rep.clone())
            .collect();
        list.sort_by(|a, b| {
            b.timestamp_ms
                .cmp(&a.timestamp_ms)
                .then_with(|| a.execution_id.cmp(&b.execution_id))
        });
        list
    }

    /// 返回全部已登记的权威资金费事件。
    pub fn list_funding_events(&self) -> Vec<AuthoritativeFundingEvent> {
        self.inner
            .read()
            .funding_by_event_id
            .values()
            .cloned()
            .collect()
    }

    /// 按单账户与时间窗核对规范账本（同账户窗口内已平仓永续损益 + 窗口内全部资金费 - 窗口内全部现/永续手续费）
    /// 与交易所权威结算 `Settlement`；严禁跨账户交叉计入或通配空账户集合，超容差或存在 `Ambiguous` 闭环时触发 `reconciliation_break`。
    pub fn reconcile_account_window(
        &self,
        account_id: &str,
        window_start_ms: i64,
        window_end_ms: i64,
        settlement: &RealizedLedgerPnl,
    ) -> AccountReconciliationReport {
        let acct = account_id.trim();
        let exchange_net =
            (settlement.trading_usd + settlement.funding_usd - settlement.fees_usd).round_dp(6);
        if acct.is_empty() {
            return AccountReconciliationReport {
                account_id: String::new(),
                window_start_ms,
                window_end_ms,
                canonical_net_usd: Decimal::ZERO,
                exchange_net_usd: exchange_net,
                reconciliation_diff_usd: exchange_net.abs(),
                turnover_usd: Decimal::ZERO,
                tolerance_usd: RECONCILE_MIN_TOLERANCE_USD,
                ambiguous_round_trips: 0,
                reconciliation_break: true,
                affected_instance_ids: Vec::new(),
            };
        }

        let guard = self.inner.read();
        let mut acc = AccountWindowReconcileAcc::default();
        if let Some(slices) = guard.archived_account_slices.get(acct) {
            for slice in slices.values() {
                if slice.max_event_ts_ms < window_start_ms
                    || slice.min_event_ts_ms > window_end_ms
                {
                    continue;
                }
                acc.trading_usd += slice.trading_usd;
                acc.funding_usd += slice.funding_usd;
                acc.fees_usd += slice.fees_usd;
                acc.turnover_usd += slice.turnover_usd;
                for inst_id in &slice.instance_ids {
                    if inst_id != UNATTRIBUTED_INSTANCE_ID {
                        acc.affected.insert(inst_id.clone());
                    }
                }
            }
        }
        for rt in guard.round_trips.values() {
            accumulate_account_round_trip_window(
                &guard,
                rt,
                acct,
                window_start_ms,
                window_end_ms,
                &mut acc,
            );
        }

        let canonical_net = (acc.trading_usd + acc.funding_usd - acc.fees_usd).round_dp(6);
        let diff = (canonical_net - exchange_net).abs().round_dp(6);
        let tolerance = RECONCILE_MIN_TOLERANCE_USD
            .max((acc.turnover_usd * RECONCILE_TURNOVER_BPS_RATE).round_dp(6));
        let reconciliation_break = diff > tolerance || acc.ambiguous > 0;

        AccountReconciliationReport {
            account_id: acct.to_string(),
            window_start_ms,
            window_end_ms,
            canonical_net_usd: canonical_net,
            exchange_net_usd: exchange_net,
            reconciliation_diff_usd: diff,
            turnover_usd: acc.turnover_usd.round_dp(4),
            tolerance_usd: tolerance,
            ambiguous_round_trips: acc.ambiguous,
            reconciliation_break,
            affected_instance_ids: acc.affected.into_iter().collect(),
        }
    }
}

fn accumulate_instance_projection(
    guard: &RoundTripLedgerInner,
    instance_id: &str,
    ordered_rts: &[&CanonicalRoundTrip],
) -> InstanceCanonicalProjection {
    let mut proj = match guard.archived_by_instance.get(instance_id) {
        Some(arch) => InstanceCanonicalProjection {
            instance_id: instance_id.to_string(),
            realized_pnl_usd: arch.realized_pnl_usd,
            closed_pnl_usd: arch.closed_pnl_usd,
            closed_gross_pnl_usd: arch.closed_gross_pnl_usd,
            total_fees_usd: arch.total_fees_usd,
            total_funding_usd: arch.total_funding_usd,
            trades_count: arch.trades_count,
            closed_round_trips_count: arch.closed_round_trips_count,
            open_round_trips_count: 0,
            ambiguous_round_trips_count: 0,
            winning_trades_count: arch.winning_trades_count,
            losing_trades_count: arch.losing_trades_count,
            gross_wins_usd: arch.gross_wins_usd,
            gross_losses_abs_usd: arch.gross_losses_abs_usd,
            consecutive_losing_trades: arch.consecutive_losing_trades,
            peak_realized_pnl_usd: arch.peak_realized_pnl_usd,
        },
        None => InstanceCanonicalProjection {
            instance_id: instance_id.to_string(),
            ..Default::default()
        },
    };
    let mut running_pnl = proj.realized_pnl_usd;
    for &rt in ordered_rts {
        if rt.status == RoundTripStatus::Ambiguous {
            proj.ambiguous_round_trips_count += 1;
            continue;
        }
        let exec_cnt = guard
            .rt_executions
            .get(&rt.round_trip_id)
            .map_or(0, |v| v.len() as u64);
        proj.trades_count += exec_cnt;
        proj.realized_pnl_usd = (proj.realized_pnl_usd + rt.net_pnl_usd).round_dp(4);
        proj.total_fees_usd = (proj.total_fees_usd + rt.fee_usd).round_dp(4);
        proj.total_funding_usd = (proj.total_funding_usd + rt.funding_usd).round_dp(4);
        running_pnl = (running_pnl + rt.net_pnl_usd).round_dp(4);
        if running_pnl > proj.peak_realized_pnl_usd {
            proj.peak_realized_pnl_usd = running_pnl;
        }
        match rt.status {
            RoundTripStatus::Closed => {
                proj.closed_round_trips_count += 1;
                proj.closed_pnl_usd = (proj.closed_pnl_usd + rt.net_pnl_usd).round_dp(4);
                proj.closed_gross_pnl_usd = (proj.closed_gross_pnl_usd
                    + rt.price_pnl_usd
                    + rt.funding_usd
                    + rt.fx_pnl_usd)
                    .round_dp(4);
                if rt.net_pnl_usd > Decimal::ZERO {
                    proj.winning_trades_count += 1;
                    proj.gross_wins_usd = (proj.gross_wins_usd + rt.net_pnl_usd).round_dp(4);
                    proj.consecutive_losing_trades = 0;
                } else if rt.net_pnl_usd < Decimal::ZERO {
                    proj.losing_trades_count += 1;
                    proj.gross_losses_abs_usd =
                        (proj.gross_losses_abs_usd + rt.net_pnl_usd.abs()).round_dp(4);
                    proj.consecutive_losing_trades =
                        proj.consecutive_losing_trades.saturating_add(1);
                }
            }
            RoundTripStatus::Open => {
                proj.open_round_trips_count += 1;
            }
            RoundTripStatus::Ambiguous => {}
        }
    }
    proj
}

#[derive(Default)]
struct AccountWindowReconcileAcc {
    trading_usd: Decimal,
    funding_usd: Decimal,
    fees_usd: Decimal,
    turnover_usd: Decimal,
    ambiguous: usize,
    affected: BTreeSet<String>,
}

fn accumulate_account_round_trip_window(
    guard: &RoundTripLedgerInner,
    rt: &CanonicalRoundTrip,
    acct: &str,
    window_start_ms: i64,
    window_end_ms: i64,
    acc: &mut AccountWindowReconcileAcc,
) {
    let mut touched_in_window = false;
    let mut leg_buckets: BTreeMap<(ExchangeId, String, InstrumentType), (LegBucketAcc, i64)> =
        BTreeMap::new();
    let mut atomic_trading_pnl = Decimal::ZERO;
    let mut window_fees = Decimal::ZERO;
    let mut window_turnover = Decimal::ZERO;
    let mut window_funding = Decimal::ZERO;

    if let Some(exec_ids) = guard.rt_executions.get(&rt.round_trip_id) {
        for eid in exec_ids {
            let Some((_, role, rep)) = guard.executions_by_id.get(eid) else {
                continue;
            };
            let in_window = rep.timestamp_ms >= window_start_ms && rep.timestamp_ms <= window_end_ms;
            let mut acct_touched_exec = false;
            for leg in rep.leg_results.iter().chain(rep.rollback_results.iter()) {
                if leg.account_id.as_deref() != Some(acct) {
                    continue;
                }
                acct_touched_exec = true;
                if in_window {
                    touched_in_window = true;
                    window_fees += effective_leg_fee_usd(leg);
                    if leg.filled_qty > Decimal::ZERO {
                        if let Some(fx) = leg.quote_to_usd_fx.filter(|r| *r > Decimal::ZERO) {
                            window_turnover += leg.filled_qty * leg.avg_fill_price * fx;
                        }
                    }
                }
                if *role != ExecutionRole::Atomic && leg.filled_qty > Decimal::ZERO {
                    let key = (
                        leg.exchange,
                        leg.symbol.trim().to_ascii_uppercase(),
                        leg.instrument,
                    );
                    let entry = leg_buckets
                        .entry(key)
                        .or_insert_with(|| (LegBucketAcc::default(), i64::MIN));
                    accumulate_leg_into_bucket(&mut entry.0, leg);
                    entry.1 = entry.1.max(rep.timestamp_ms);
                }
            }
            if *role == ExecutionRole::Atomic
                && in_window
                && acct_touched_exec
                && rep.strategy == StrategyKind::Triangular
            {
                if let Some((tri_pnl, open)) = compute_triangular_atomic_pnl(rep) {
                    if open <= OPEN_QTY_EPSILON {
                        atomic_trading_pnl += tri_pnl;
                    }
                }
            }
        }
    }

    if let Some(fund_ids) = guard.rt_funding.get(&rt.round_trip_id) {
        for fid in fund_ids {
            let Some(ev) = guard.funding_by_event_id.get(fid) else {
                continue;
            };
            if ev.account_id.as_deref() == Some(acct)
                && ev.settled_at_ms >= window_start_ms
                && ev.settled_at_ms <= window_end_ms
            {
                touched_in_window = true;
                window_funding += ev.funding_usd;
            }
        }
    }

    if !touched_in_window {
        return;
    }
    if rt.instance_id != UNATTRIBUTED_INSTANCE_ID {
        acc.affected.insert(rt.instance_id.clone());
    }
    if rt.status == RoundTripStatus::Ambiguous {
        acc.ambiguous += 1;
        return;
    }
    acc.fees_usd += window_fees;
    acc.turnover_usd += window_turnover;
    acc.funding_usd += window_funding;
    acc.trading_usd += atomic_trading_pnl;
    for (bucket, latest_ts) in leg_buckets.values() {
        if *latest_ts >= window_start_ms && *latest_ts <= window_end_ms {
            let (price_pnl, fx_pnl, open_qty) = compute_bucket_price_fx_and_open(bucket);
            if open_qty <= OPEN_QTY_EPSILON {
                acc.trading_usd += price_pnl + fx_pnl;
            }
        }
    }
}
