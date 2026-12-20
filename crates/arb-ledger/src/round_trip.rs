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

use std::collections::{BTreeMap, BTreeSet};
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

/// 线程安全规范闭环账本单一事实源容器（支持幂等写入、乱序重放、实例投影与结算对账守卫）。
#[derive(Clone, Default)]
pub struct CanonicalRoundTripLedger {
    inner: Arc<RwLock<RoundTripLedgerInner>>,
}

impl CanonicalRoundTripLedger {
    pub fn new() -> Self {
        Self::default()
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
        let link = RoundTripExecutionLink {
            round_trip_id: rt_id,
            execution_id: exec.execution_id,
            role,
            created_at_ms: exec.timestamp_ms,
        };
        Ok(Some((rt, link)))
    }

    /// 幂等写入一笔交易所权威资金费现金流事件并重算所属闭环。
    pub fn ingest_funding_event(
        &self,
        ev: AuthoritativeFundingEvent,
    ) -> Result<CanonicalRoundTrip, LedgerIngestError> {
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
        if let Some(existing) = guard.funding_by_event_id.get(&ev.exchange_event_id) {
            let rt_id = existing.round_trip_id;
            return match guard.round_trips.get(&rt_id).cloned() {
                Some(cached) => Ok(cached),
                None => guard.recompute_and_store(rt_id),
            };
        }
        let rt_id = ev.round_trip_id;
        let event_id = ev.exchange_event_id.clone();
        guard.funding_by_event_id.insert(event_id.clone(), ev);
        guard.rt_funding.entry(rt_id).or_default().push(event_id);
        guard.recompute_and_store(rt_id)
    }

    /// 将交易所结算流水解析出的单笔权威资金费记录归属到唯一匹配的开仓或已平仓闭环；
    /// 无法唯一归属时使用确定性 `Uuid::new_v5` 隔离为 `RoundTripStatus::Ambiguous`，绝不污染策略投影。
    pub fn ingest_exchange_funding_record(
        &self,
        account_id: &str,
        rec: &ExchangeFundingRecord,
    ) -> Result<(CanonicalRoundTrip, AuthoritativeFundingEvent), LedgerIngestError> {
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
        if let Some(existing) = guard.funding_by_event_id.get(&exchange_event_id).cloned() {
            let rt = match guard.round_trips.get(&existing.round_trip_id).cloned() {
                Some(cached) => cached,
                None => guard.recompute_and_store(existing.round_trip_id)?,
            };
            return Ok((rt, existing));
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
        Ok((rt, ev))
    }

    /// 清空全部内存账本状态（供离线重建或测试重置使用）。
    pub fn clear(&self) {
        *self.inner.write() = RoundTripLedgerInner::default();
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
            let _ = self.ingest_funding_event(ev.clone())?;
            fund_count += 1;
        }
        let all = self.list_round_trips();
        let open_count = all
            .iter()
            .filter(|r| r.status == RoundTripStatus::Open)
            .count();
        let closed_count = all
            .iter()
            .filter(|r| r.status == RoundTripStatus::Closed)
            .count();
        let ambiguous_count = all
            .iter()
            .filter(|r| r.status == RoundTripStatus::Ambiguous)
            .count();
        Ok(LedgerRebuildReport {
            executions_processed: exec_count,
            funding_events_processed: fund_count,
            round_trips_total: all.len(),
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
            if exec.status == ExecutionStatus::RejectedByRisk || is_crash_recovery_noop(exec) {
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
            if ev.exchange_event_id.trim().is_empty() || ev.symbol.trim().is_empty() {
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
        Ok(updated)
    }

    /// 将交易所权威成交明细中的真实手续费按 `(account_id, exchange, order_id)` 回灌到对应成交腿，
    /// 重算受影响的规范闭环，并返回手续费实际发生变更的 `(execution_id, updated_report, updated_rt)` 列表。
    pub fn apply_authoritative_trade_fees(
        &self,
        account_id: &str,
        trades: &[ExchangeSyncedTrade],
    ) -> Result<Vec<(ExecutionReport, CanonicalRoundTrip)>, LedgerIngestError> {
        let acct = account_id.trim();
        if acct.is_empty() || trades.is_empty() {
            return Ok(Vec::new());
        }
        let mut fee_by_order: BTreeMap<(ExchangeId, String), Decimal> = BTreeMap::new();
        for t in trades {
            let oid = t.order_id.trim();
            if oid.is_empty() || t.account_id.trim() != acct {
                continue;
            }
            let asset = t.fee_asset.trim().to_ascii_uppercase();
            let fee_usd_opt = if matches!(
                asset.as_str(),
                "USDT" | "USDC" | "USD" | "FDUSD" | "BUSD" | "USDE" | "DAI" | ""
            ) {
                Some(t.fee)
            } else if asset == symbol_base_upper(&t.symbol) && t.price > Decimal::ZERO {
                Some((t.fee * t.price).round_dp(6))
            } else {
                None
            };
            let Some(fee_usd) = fee_usd_opt else {
                continue;
            };
            *fee_by_order
                .entry((t.exchange, oid.to_string()))
                .or_insert(Decimal::ZERO) += fee_usd;
        }
        if fee_by_order.is_empty() {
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
                if let Some(&auth_fee) = fee_by_order.get(&(leg.exchange, oid.to_string())) {
                    let rounded = auth_fee.round_dp(6);
                    if leg.authoritative_fee_usd != Some(rounded) {
                        leg.authoritative_fee_usd = Some(rounded);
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
            if !recomputed_rts.contains_key(&rt_id) {
                let rt = guard.recompute_and_store(rt_id)?;
                recomputed_rts.insert(rt_id, rt);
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

    /// `O(R)` 单遍扫描计算全部策略实例的规范只读投影（彻底消除启动水合期间的 `O(N*R)` 嵌套扫描）。
    pub fn project_all_instances(&self) -> BTreeMap<String, InstanceCanonicalProjection> {
        let guard = self.inner.read();
        let mut by_instance: BTreeMap<String, Vec<&CanonicalRoundTrip>> = BTreeMap::new();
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
    let mut proj = InstanceCanonicalProjection {
        instance_id: instance_id.to_string(),
        ..Default::default()
    };
    let mut running_pnl = Decimal::ZERO;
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
