//! 只读观测台（`arb-desk-api` / `desk-web`）编译期白名单只读视图模型（`DeskPublicReadModel`）：
//! 顶层强制携带进程纪元与单调递增序列号水位（`boot_epoch_id`、`snapshot_seq`、`generated_at_ms`），
//! 且物理不含 `accounts`、`rules`、`account_pool_usage`、`leg.account_id`、`HedgedPosition.scoped_accounts`、
//! 链上钱包 `0x...` 地址或未脱敏内部 `instance_id` / 子账户线索。

use std::collections::BTreeMap;

use chrono::Utc;
use rust_decimal::Decimal;
use serde::Serialize;
use uuid::Uuid;

use crate::alerts::SystemAlert;
use crate::backtest::AlphaDecaySummary;
use crate::config::TriangularCycleConfig;
use crate::engine::{AlgorithmOpportunityStat, ArbitrageEngine, EngineStatsSnapshot, PnlPoint};
use crate::execution::portfolio::ExchangeWalletView;
use crate::fleet::StrategyPoolConflict;
use crate::market::store::VenueHealthSnapshot;
use crate::oms::{DustItemView, PnlWaterfallSnapshot};
use crate::positions::{HedgedPosition, InventorySkewReport, PositionStatus};
use crate::quant::FeatureStoreStatusSnapshot;
use crate::risk::RiskStatusSnapshot;
use crate::rules::{
    InstanceLifecycleStage, InstanceLiveMonitorView, KlineInstanceProfile, LossProtectionAction,
    PauseNewOrdersCause, StrategyArchetype, StrategyGateNotice, StrategyInstance,
};
use crate::subscription::{DepthTier, SubscriptionPlanSnapshot};
use crate::treasury::hlp_vault::{HlpVaultSnapshot, HlpVaultTransferRecord};
use crate::treasury::{InFlightTransfer, MacroHedgeSnapshot, TreasurySnapshot};
use crate::types::{
    AlgorithmId, ArbitrageOpportunity, ClusterRuntimeSnapshot, DeskPublicExchangeLedger,
    DeskPublicExecutionReport, DeskPublicFleetClusterSnapshot, DeskPublicReconciliationDriftItem,
    DeskPublicReconciliationReport, DeskPublicSnapshotWatermark, ExchangeId, ExitPlan,
    FundingRateTick, InstrumentType, OrderBookSnapshot, PnlAttributionBreakdown,
};

/// 面向观测台的脱敏策略实例摘要（编译期物理不含 `account_ids`、`primary_account_id`、`target_account_ids`、`kline_live_seal`）。
#[derive(Debug, Clone, Serialize)]
pub struct DeskPublicStrategyInstance {
    pub instance_id: String,
    pub name: String,
    pub archetype: StrategyArchetype,
    pub stage: InstanceLifecycleStage,
    pub enabled: bool,
    pub allocated_capital_usd: Decimal,
    pub symbols: Vec<String>,
    pub depth_tier: DepthTier,
    pub min_net_spread_bps: Decimal,
    pub order_notional_usd: Decimal,
    pub maker_timeout_ms: u64,
    pub twap_slice_usd: Decimal,
    pub max_breakeven_days: Decimal,
    pub daily_fee_budget_usd: Decimal,
    pub realized_pnl_usd: Decimal,
    pub trades_count: u64,
    pub shadow_signals_count: u64,
    pub alpha_decay_50ms_survival_pct: Decimal,
    pub max_loss_usd: Decimal,
    pub loss_protection_action: LossProtectionAction,
    pub loss_guard_tripped: bool,
    pub loss_guard_reason: Option<String>,
    pub target_leverage: Decimal,
    pub pause_new_orders: bool,
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kline_profile: Option<KlineInstanceProfile>,
}

/// 将任意可能包含账户标识或内部前缀的策略实例 ID 单向 HMAC 脱敏（统一委托 `arb_types::scrub_desk_instance_id` 单一事实源）。
pub fn scrub_desk_instance_id(instance_id: &str) -> String {
    arb_types::scrub_desk_instance_id(instance_id)
}

/// 在 `scrub_desk_instance_id` 基础上额外校验已知子账户标识集合：一旦实例 ID 内嵌任意自定义主网账户名（如 `inst-bn-vip-alpha`），一律单向 HMAC 脱敏为 `kl-<hmac>`，同时保持全快照跨字段引用键一致。
pub(crate) fn scrub_desk_instance_id_with_accounts(
    instance_id: &str,
    known_account_ids: &[String],
) -> String {
    let trimmed = instance_id.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if known_account_ids
        .iter()
        .any(|acc_id| acc_id.len() >= 3 && trimmed.contains(acc_id.as_str()))
    {
        return arb_types::anonymize_desk_uid("kl", trimmed);
    }
    scrub_desk_instance_id(trimmed)
}

/// 剥离 K 线附加档案中的账户标签、原始参数快照及全部自由文本/实例引用中的子账户线索，供只读观测台安全展示。
fn scrub_desk_kline_profile(
    profile: Option<&KlineInstanceProfile>,
    known_account_ids: &[String],
) -> Option<KlineInstanceProfile> {
    profile.map(|p| {
        let mut clean = p.clone();
        clean.source_paper_strategy_id = clean
            .source_paper_strategy_id
            .as_deref()
            .map(|s| scrub_desk_instance_id_with_accounts(s, known_account_ids));
        clean.promoted_live_instance_id = clean
            .promoted_live_instance_id
            .as_deref()
            .map(|s| scrub_desk_instance_id_with_accounts(s, known_account_ids));
        clean.circuit_break_reason = clean
            .circuit_break_reason
            .as_deref()
            .map(|s| scrub_text_with_account_ids(s, known_account_ids));
        clean.last_live_error = clean
            .last_live_error
            .as_deref()
            .map(|s| scrub_text_with_account_ids(s, known_account_ids));
        clean.param_summary_zh =
            scrub_text_with_account_ids(&clean.param_summary_zh, known_account_ids);
        clean.latest_indicator_summary =
            scrub_text_with_account_ids(&clean.latest_indicator_summary, known_account_ids);
        clean.open_position_summary_zh = clean
            .open_position_summary_zh
            .as_deref()
            .map(|s| scrub_text_with_account_ids(s, known_account_ids));
        clean.open_position_summary_en = clean
            .open_position_summary_en
            .as_deref()
            .map(|s| scrub_text_with_account_ids(s, known_account_ids));
        clean.account_label = None;
        clean.candidate = None;
        clean
    })
}

impl From<&StrategyInstance> for DeskPublicStrategyInstance {
    fn from(s: &StrategyInstance) -> Self {
        scrub_strategy_instance_for_desk(s, &[])
    }
}

fn scrub_strategy_instance_for_desk(
    s: &StrategyInstance,
    known_account_ids: &[String],
) -> DeskPublicStrategyInstance {
    DeskPublicStrategyInstance {
        instance_id: scrub_desk_instance_id_with_accounts(&s.instance_id, known_account_ids),
        name: scrub_text_with_account_ids(&s.name, known_account_ids),
        archetype: s.archetype,
        stage: s.stage,
        enabled: s.enabled,
        allocated_capital_usd: s.allocated_capital_usd,
        symbols: s.symbols.clone(),
        depth_tier: s.depth_tier,
        min_net_spread_bps: s.min_net_spread_bps,
        order_notional_usd: s.order_notional_usd,
        maker_timeout_ms: s.maker_timeout_ms,
        twap_slice_usd: s.twap_slice_usd,
        max_breakeven_days: s.max_breakeven_days,
        daily_fee_budget_usd: s.daily_fee_budget_usd,
        realized_pnl_usd: s.realized_pnl_usd,
        trades_count: s.trades_count,
        shadow_signals_count: s.shadow_signals_count,
        alpha_decay_50ms_survival_pct: s.alpha_decay_50ms_survival_pct,
        max_loss_usd: s.max_loss_usd,
        loss_protection_action: s.loss_protection_action,
        loss_guard_tripped: s.loss_guard_tripped,
        loss_guard_reason: s
            .loss_guard_reason
            .as_deref()
            .map(|r| scrub_text_with_account_ids(r, known_account_ids)),
        target_leverage: s.effective_target_leverage(),
        pause_new_orders: s.pause_new_orders,
        version: s.version,
        kline_profile: scrub_desk_kline_profile(s.kline_profile.as_ref(), known_account_ids),
    }
}

/// 面向只读观测台的双腿对冲持仓编译期白名单视图（物理移除 `scoped_accounts` 与 `pending_exit_legs`，从类型层阻断子账户映射泄露）。
#[derive(Debug, Clone, Serialize)]
pub struct DeskPublicHedgedPosition {
    pub opening_strategy_ids: Vec<String>,
    pub id: Uuid,
    pub exchange: ExchangeId,
    pub short_exchange: Option<ExchangeId>,
    pub long_instrument: InstrumentType,
    pub position_archetype: String,
    pub algorithm: AlgorithmId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_plan: Option<ExitPlan>,
    pub target_exit_basis_bps: Option<Decimal>,
    pub symbol: String,
    pub status: PositionStatus,
    pub base_qty: Decimal,
    pub notional_usd: Decimal,
    pub entry_spot_price: Decimal,
    pub entry_perp_price: Decimal,
    pub entry_basis_bps: Decimal,
    pub current_spot_price: Decimal,
    pub current_perp_price: Decimal,
    pub current_basis_bps: Decimal,
    pub current_apr_pct: Decimal,
    pub leverage: Decimal,
    pub margin_ratio_pct: Decimal,
    pub distance_to_liq_pct: Decimal,
    pub adl_lights: u8,
    pub breakeven_days: Decimal,
    pub funding_interval_hours: u32,
    pub unrealized_basis_pnl_usd: Decimal,
    pub accrued_funding_usd: Decimal,
    pub funding_settlements_count: u32,
    pub last_settled_funding_ts_by_venue: BTreeMap<ExchangeId, i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_authoritative_cum_funding_usd: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_exit_sent_at_ms: Option<i64>,
    pub total_fees_usd: Decimal,
    pub net_pnl_usd: Decimal,
    pub pnl_attribution: PnlAttributionBreakdown,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub close_reason: Option<String>,
}

impl From<&HedgedPosition> for DeskPublicHedgedPosition {
    fn from(p: &HedgedPosition) -> Self {
        scrub_hedged_position_for_desk(p, &[])
    }
}

fn scrub_hedged_position_for_desk(
    p: &HedgedPosition,
    known_account_ids: &[String],
) -> DeskPublicHedgedPosition {
    DeskPublicHedgedPosition {
        opening_strategy_ids: p
            .opening_strategy_ids
            .iter()
            .map(|id| scrub_desk_instance_id_with_accounts(id, known_account_ids))
            .collect(),
        id: p.id,
        exchange: p.exchange,
        short_exchange: p.short_exchange,
        long_instrument: p.long_instrument,
        position_archetype: p.position_archetype.clone(),
        algorithm: p.algorithm,
        exit_plan: p.exit_plan.clone(),
        target_exit_basis_bps: p.target_exit_basis_bps,
        symbol: p.symbol.clone(),
        status: p.status,
        base_qty: p.base_qty,
        notional_usd: p.notional_usd,
        entry_spot_price: p.entry_spot_price,
        entry_perp_price: p.entry_perp_price,
        entry_basis_bps: p.entry_basis_bps,
        current_spot_price: p.current_spot_price,
        current_perp_price: p.current_perp_price,
        current_basis_bps: p.current_basis_bps,
        current_apr_pct: p.current_apr_pct,
        leverage: p.leverage,
        margin_ratio_pct: p.margin_ratio_pct,
        distance_to_liq_pct: p.distance_to_liq_pct,
        adl_lights: p.adl_lights,
        breakeven_days: p.breakeven_days,
        funding_interval_hours: p.funding_interval_hours,
        unrealized_basis_pnl_usd: p.unrealized_basis_pnl_usd,
        accrued_funding_usd: p.accrued_funding_usd,
        funding_settlements_count: p.funding_settlements_count,
        last_settled_funding_ts_by_venue: p.last_settled_funding_ts_by_venue.clone(),
        last_authoritative_cum_funding_usd: p.last_authoritative_cum_funding_usd,
        pending_exit_sent_at_ms: p.pending_exit_sent_at_ms,
        total_fees_usd: p.total_fees_usd,
        net_pnl_usd: p.net_pnl_usd,
        pnl_attribution: p.pnl_attribution,
        opened_at_ms: p.opened_at_ms,
        closed_at_ms: p.closed_at_ms,
        close_reason: p
            .close_reason
            .as_deref()
            .map(|r| scrub_text_with_account_ids(r, known_account_ids)),
    }
}

/// 面向只读观测台的策略运行实况白名单视图（`recent_executions` 采用 `DeskPublicExecutionReport`，编译期彻底杜绝 `leg.account_id` 泄露）。
#[derive(Debug, Clone, Serialize)]
pub struct DeskPublicInstanceLiveMonitorView {
    pub instance_id: String,
    pub name: String,
    pub archetype: StrategyArchetype,
    pub stage: InstanceLifecycleStage,
    pub enabled: bool,
    pub assigned_node_id: Option<String>,
    pub assigned_region: Option<String>,
    pub node_online: bool,
    pub bound_exchanges: Vec<ExchangeId>,
    pub venue_rtts_ms: Vec<(ExchangeId, u64)>,
    pub symbols: Vec<String>,
    pub symbols_count: usize,
    pub uses_spot: bool,
    pub uses_perp: bool,
    pub allocated_capital_usd: Decimal,
    pub order_notional_usd: Decimal,
    pub min_net_spread_bps: Decimal,
    pub candidates_scanned_count: u64,
    pub qualified_triggers_count: u64,
    pub best_candidate_edge_bps: Option<Decimal>,
    pub best_candidate_symbol: Option<String>,
    pub last_candidate_edge_bps: Option<Decimal>,
    pub last_candidate_symbol: Option<String>,
    pub last_candidate_route: Option<String>,
    pub last_candidate_at_ms: Option<i64>,
    pub trades_count: u64,
    pub filled_trades_count: u64,
    pub rolled_back_trades_count: u64,
    pub rejected_trades_count: u64,
    pub closed_trades_count: u64,
    pub winning_trades_count: u64,
    pub losing_trades_count: u64,
    pub win_rate_pct: Option<Decimal>,
    pub profit_factor: Option<Decimal>,
    pub closed_pnl_usd: Decimal,
    pub closed_gross_pnl_usd: Decimal,
    pub realized_pnl_usd: Decimal,
    pub cumulative_fees_usd: Decimal,
    pub fee_pnl_usd: Decimal,
    pub open_positions_count: usize,
    pub unrealized_pnl_usd: Decimal,
    pub max_loss_usd: Decimal,
    pub loss_protection_action: LossProtectionAction,
    pub current_tracked_loss_usd: Decimal,
    pub loss_guard_tripped: bool,
    pub loss_guard_reason: Option<String>,
    pub target_leverage: Decimal,
    pub pause_new_orders: bool,
    pub pause_new_orders_cause: Option<PauseNewOrdersCause>,
    pub status_code: String,
    pub status_label_zh: String,
    pub status_label_en: String,
    pub status_reason_zh: Option<String>,
    pub status_reason_en: Option<String>,
    pub status_resolution_zh: Option<String>,
    pub status_resolution_en: Option<String>,
    pub isolated_bound_exchanges: Vec<ExchangeId>,
    pub last_gate_notice: Option<StrategyGateNotice>,
    pub last_execution_at_ms: Option<i64>,
    pub recent_candidates: Vec<ArbitrageOpportunity>,
    pub recent_executions: Vec<DeskPublicExecutionReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kline_profile: Option<KlineInstanceProfile>,
}

fn scrub_opportunity_for_desk(
    opp: &ArbitrageOpportunity,
    known_account_ids: &[String],
) -> ArbitrageOpportunity {
    let mut clean = opp.clone();
    clean.route_key = scrub_text_with_account_ids(&clean.route_key, known_account_ids);
    clean.summary = scrub_text_with_account_ids(&clean.summary, known_account_ids);
    for leg in &mut clean.legs {
        leg.client_order_id = leg
            .client_order_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(|cid| arb_types::anonymize_desk_uid("cid", cid));
    }
    clean
}

pub(crate) fn scrub_execution_report_for_desk(
    rep: &crate::types::ExecutionReport,
    known_account_ids: &[String],
) -> DeskPublicExecutionReport {
    let mut out = DeskPublicExecutionReport::from(rep);
    out.execution_instance_id = rep
        .execution_instance_id
        .as_deref()
        .map(|id| scrub_desk_instance_id_with_accounts(id, known_account_ids));
    out.summary = scrub_text_with_account_ids(&out.summary, known_account_ids);
    out.notes = scrub_text_with_account_ids(&out.notes, known_account_ids);
    for leg in &mut out.leg_results {
        leg.error = leg
            .error
            .as_deref()
            .map(|e| scrub_text_with_account_ids(e, known_account_ids));
    }
    for leg in &mut out.rollback_results {
        leg.error = leg
            .error
            .as_deref()
            .map(|e| scrub_text_with_account_ids(e, known_account_ids));
    }
    out
}

fn scrub_exchange_ledger_for_desk(
    src: &crate::types::ExchangeLedgerSnapshot,
    known_account_ids: &[String],
) -> DeskPublicExchangeLedger {
    let mut out = DeskPublicExchangeLedger::from(src);
    for st in &mut out.account_statuses {
        st.error_message = st
            .error_message
            .as_deref()
            .map(|e| scrub_text_with_account_ids(e, known_account_ids));
    }
    for cp in &mut out.closed_positions {
        cp.close_reason = scrub_text_with_account_ids(&cp.close_reason, known_account_ids);
    }
    out
}

impl From<&InstanceLiveMonitorView> for DeskPublicInstanceLiveMonitorView {
    fn from(lv: &InstanceLiveMonitorView) -> Self {
        scrub_live_monitor_for_desk(lv, &[])
    }
}

fn scrub_live_monitor_for_desk(
    lv: &InstanceLiveMonitorView,
    known_account_ids: &[String],
) -> DeskPublicInstanceLiveMonitorView {
    let last_gate_notice = lv.last_gate_notice.as_ref().map(|gn| {
        let mut c = gn.clone();
        c.message = scrub_text_with_account_ids(&c.message, known_account_ids);
        c
    });
    DeskPublicInstanceLiveMonitorView {
        instance_id: scrub_desk_instance_id_with_accounts(&lv.instance_id, known_account_ids),
        name: scrub_text_with_account_ids(&lv.name, known_account_ids),
        archetype: lv.archetype,
        stage: lv.stage,
        enabled: lv.enabled,
        assigned_node_id: lv.assigned_node_id.clone(),
        assigned_region: lv.assigned_region.clone(),
        node_online: lv.node_online,
        bound_exchanges: lv.bound_exchanges.clone(),
        venue_rtts_ms: lv.venue_rtts_ms.clone(),
        symbols: lv.symbols.clone(),
        symbols_count: lv.symbols_count,
        uses_spot: lv.uses_spot,
        uses_perp: lv.uses_perp,
        allocated_capital_usd: lv.allocated_capital_usd,
        order_notional_usd: lv.order_notional_usd,
        min_net_spread_bps: lv.min_net_spread_bps,
        candidates_scanned_count: lv.candidates_scanned_count,
        qualified_triggers_count: lv.qualified_triggers_count,
        best_candidate_edge_bps: lv.best_candidate_edge_bps,
        best_candidate_symbol: lv.best_candidate_symbol.clone(),
        last_candidate_edge_bps: lv.last_candidate_edge_bps,
        last_candidate_symbol: lv.last_candidate_symbol.clone(),
        last_candidate_route: lv
            .last_candidate_route
            .as_deref()
            .map(|s| scrub_text_with_account_ids(s, known_account_ids)),
        last_candidate_at_ms: lv.last_candidate_at_ms,
        trades_count: lv.trades_count,
        filled_trades_count: lv.filled_trades_count,
        rolled_back_trades_count: lv.rolled_back_trades_count,
        rejected_trades_count: lv.rejected_trades_count,
        closed_trades_count: lv.closed_trades_count,
        winning_trades_count: lv.winning_trades_count,
        losing_trades_count: lv.losing_trades_count,
        win_rate_pct: lv.win_rate_pct,
        profit_factor: lv.profit_factor,
        closed_pnl_usd: lv.closed_pnl_usd,
        closed_gross_pnl_usd: lv.closed_gross_pnl_usd,
        realized_pnl_usd: lv.realized_pnl_usd,
        cumulative_fees_usd: lv.cumulative_fees_usd,
        fee_pnl_usd: lv.fee_pnl_usd,
        open_positions_count: lv.open_positions_count,
        unrealized_pnl_usd: lv.unrealized_pnl_usd,
        max_loss_usd: lv.max_loss_usd,
        loss_protection_action: lv.loss_protection_action,
        current_tracked_loss_usd: lv.current_tracked_loss_usd,
        loss_guard_tripped: lv.loss_guard_tripped,
        loss_guard_reason: lv
            .loss_guard_reason
            .as_deref()
            .map(|s| scrub_text_with_account_ids(s, known_account_ids)),
        target_leverage: lv.target_leverage,
        pause_new_orders: lv.pause_new_orders,
        pause_new_orders_cause: lv.pause_new_orders_cause,
        status_code: lv.status_code.clone(),
        status_label_zh: scrub_text_with_account_ids(&lv.status_label_zh, known_account_ids),
        status_label_en: scrub_text_with_account_ids(&lv.status_label_en, known_account_ids),
        status_reason_zh: lv
            .status_reason_zh
            .as_deref()
            .map(|s| scrub_text_with_account_ids(s, known_account_ids)),
        status_reason_en: lv
            .status_reason_en
            .as_deref()
            .map(|s| scrub_text_with_account_ids(s, known_account_ids)),
        status_resolution_zh: lv
            .status_resolution_zh
            .as_deref()
            .map(|s| scrub_text_with_account_ids(s, known_account_ids)),
        status_resolution_en: lv
            .status_resolution_en
            .as_deref()
            .map(|s| scrub_text_with_account_ids(s, known_account_ids)),
        isolated_bound_exchanges: lv.isolated_bound_exchanges.clone(),
        last_gate_notice,
        last_execution_at_ms: lv.last_execution_at_ms,
        recent_candidates: lv
            .recent_candidates
            .iter()
            .map(|o| scrub_opportunity_for_desk(o, known_account_ids))
            .collect(),
        recent_executions: lv
            .recent_executions
            .iter()
            .map(|r| scrub_execution_report_for_desk(r, known_account_ids))
            .collect(),
        kline_profile: scrub_desk_kline_profile(lv.kline_profile.as_ref(), known_account_ids),
    }
}

/// 面向只读观测台的 HLP 金库白名单视图（编译期物理移除 `user_wallet_address`，链上 `0x...` 地址统一单向 HMAC 脱敏）。
#[derive(Debug, Clone, Serialize)]
pub struct DeskPublicHlpVaultSnapshot {
    pub vault_address: String,
    pub vault_name: String,
    pub apr_pct: Decimal,
    pub tvl_usd: Decimal,
    pub leader_commission_pct: Decimal,
    pub allow_deposits: bool,
    pub deposited_equity_usdc: Decimal,
    pub locked_until_ms: i64,
    pub remaining_lockup_secs: u64,
    pub can_withdraw: bool,
    pub lockup_hours: u32,
    pub execution_mode_label: String,
    pub status: String,
    pub last_synced_at_ms: Option<i64>,
    pub last_error: Option<String>,
    pub recent_transfers: Vec<HlpVaultTransferRecord>,
}

impl From<&HlpVaultSnapshot> for DeskPublicHlpVaultSnapshot {
    fn from(h: &HlpVaultSnapshot) -> Self {
        Self {
            vault_address: arb_types::scrub_desk_text(&h.vault_address),
            vault_name: arb_types::scrub_desk_text(&h.vault_name),
            apr_pct: h.apr_pct,
            tvl_usd: h.tvl_usd,
            leader_commission_pct: h.leader_commission_pct,
            allow_deposits: h.allow_deposits,
            deposited_equity_usdc: h.deposited_equity_usdc,
            locked_until_ms: h.locked_until_ms,
            remaining_lockup_secs: h.remaining_lockup_secs,
            can_withdraw: h.can_withdraw,
            lockup_hours: h.lockup_hours,
            execution_mode_label: h.execution_mode_label.clone(),
            status: h.status.clone(),
            last_synced_at_ms: h.last_synced_at_ms,
            last_error: h.last_error.as_deref().map(arb_types::scrub_desk_text),
            recent_transfers: h
                .recent_transfers
                .iter()
                .map(|tr| {
                    let mut c = tr.clone();
                    c.tx_note = arb_types::scrub_desk_text(&c.tx_note);
                    c
                })
                .collect(),
        }
    }
}

/// 面向只读观测台的资金金库白名单视图（嵌套 `DeskPublicReconciliationReport` 与 `DeskPublicHlpVaultSnapshot`，编译期零 `account_id` 与零链上钱包地址暴露）。
#[derive(Debug, Clone, Serialize)]
pub struct DeskPublicTreasurySnapshot {
    pub wallet_equity_usd: Decimal,
    pub in_flight_usd: Decimal,
    pub total_protected_nav_usd: Decimal,
    pub macro_hedge: MacroHedgeSnapshot,
    pub in_flight_transfers: Vec<InFlightTransfer>,
    pub last_reconciliation: DeskPublicReconciliationReport,
    pub hlp_vault: DeskPublicHlpVaultSnapshot,
}

impl From<&TreasurySnapshot> for DeskPublicTreasurySnapshot {
    fn from(t: &TreasurySnapshot) -> Self {
        let mut drift_account_ids: Vec<String> = t
            .last_reconciliation
            .drifts
            .iter()
            .filter_map(|d| d.account_id.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        drift_account_ids.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        drift_account_ids.dedup();
        let scrubbed_status =
            scrub_text_with_account_ids(&t.last_reconciliation.status, &drift_account_ids);
        let drifts: Vec<DeskPublicReconciliationDriftItem> = t
            .last_reconciliation
            .drifts
            .iter()
            .map(|d| DeskPublicReconciliationDriftItem {
                exchange: d.exchange,
                asset: d.asset.clone(),
                local_ledger_qty: d.local_ledger_qty,
                exchange_reported_qty: d.exchange_reported_qty,
                drift_qty: d.drift_qty,
                drift_usd: d.drift_usd,
            })
            .collect();
        let recon = DeskPublicReconciliationReport::new(
            t.last_reconciliation.checked_at_ms,
            &scrubbed_status,
            t.last_reconciliation.total_accounts_checked,
            t.last_reconciliation.max_drift_usd,
            drifts,
        );
        Self {
            wallet_equity_usd: t.wallet_equity_usd,
            in_flight_usd: t.in_flight_usd,
            total_protected_nav_usd: t.total_protected_nav_usd,
            macro_hedge: t.macro_hedge.clone(),
            in_flight_transfers: t.in_flight_transfers.clone(),
            last_reconciliation: recon,
            hlp_vault: DeskPublicHlpVaultSnapshot::from(&t.hlp_vault),
        }
    }
}

/// 将自由文本中所有（句首与句中内嵌）`kline_oms:<instance_id>:` 路由段按 `scrub_desk_instance_id_with_accounts` 对齐脱敏，并将已知子账户 ID 单向替换为匿名 `acc-<hmac>` 指纹后叠加 `arb_types::scrub_desk_text` 全模式清洗。
pub(crate) fn scrub_text_with_account_ids(raw: &str, sorted_account_ids: &[String]) -> String {
    let pre_scrubbed = arb_types::scrub_all_kline_oms_routes_in_text(raw, |inst_part| {
        scrub_desk_instance_id_with_accounts(inst_part, sorted_account_ids)
    });
    let mut out = arb_types::scrub_desk_text(&pre_scrubbed);
    for acc_id in sorted_account_ids {
        if acc_id.len() >= 3 && out.contains(acc_id.as_str()) {
            let anon = arb_types::anonymize_desk_uid("acc", acc_id);
            out = out.replace(acc_id.as_str(), &anon);
        }
    }
    out
}

/// 从 `ArbitrageEngine` 全域注册表、策略实例、持仓、执行流水、对账与账本状态收集全部出现过的自定义子账户标识（按长度降序去重），
/// 供 `/api/desk/strategy-records` 与 `/api/desk/executions.csv` 等旁路公开端点实现 100% 零明文账户名穿透。
pub(crate) fn collect_engine_known_account_ids(engine: &ArbitrageEngine) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    let mut push_id = |s: &str| {
        let t = s.trim();
        if t.len() >= 3 {
            ids.push(t.to_string());
        }
    };
    for a in engine.account_registry.list() {
        push_id(&a.account_id);
    }
    for inst in engine.unified_instances() {
        for aid in &inst.account_ids {
            push_id(aid);
        }
        if let Some(ref aid) = inst.primary_account_id {
            push_id(aid);
        }
        for aid in &inst.target_account_ids {
            push_id(aid);
        }
        if let Some(ref kp) = inst.kline_profile {
            if let Some(ref lbl) = kp.account_label {
                push_id(lbl);
            }
        }
    }
    for p in engine.position_mgr.all_positions() {
        for aid in p.scoped_accounts.values() {
            push_id(aid);
        }
    }
    for aid in engine.recent_execution_account_ids() {
        push_id(&aid);
    }
    let rt_ledger = engine.rule_engine.round_trip_ledger();
    for rt in rt_ledger.list_round_trips() {
        for aid in &rt.account_ids {
            push_id(aid);
        }
    }
    for ex in rt_ledger.list_executions() {
        for leg in ex.leg_results.iter().chain(ex.rollback_results.iter()) {
            if let Some(ref aid) = leg.account_id {
                push_id(aid);
            }
        }
    }
    for fe in rt_ledger.list_funding_events() {
        if let Some(ref aid) = fe.account_id {
            push_id(aid);
        }
    }
    let ledger = engine.exchange_ledger.snapshot(500, 500);
    for st in &ledger.account_statuses {
        push_id(&st.account_id);
    }
    for o in &ledger.orders {
        push_id(&o.account_id);
    }
    for t in &ledger.trades {
        push_id(&t.account_id);
    }
    for p in &ledger.positions {
        push_id(&p.account_id);
    }
    for cp in &ledger.closed_positions {
        push_id(&cp.account_id);
    }
    let treasury = engine.treasury.snapshot(&engine.portfolio, &engine.store);
    for d in &treasury.last_reconciliation.drifts {
        if let Some(ref aid) = d.account_id {
            push_id(aid);
        }
    }
    let fleet = engine.fleet.snapshot(engine);
    for l in &fleet.assignments {
        for aid in &l.account_ids {
            push_id(aid);
        }
        for aid in l.claimed_accounts.values() {
            push_id(aid);
        }
    }
    ids.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    ids.dedup();
    ids
}

/// 收集大盘快照内全部出现过的子账户标识（按长度降序去重，防止前缀误切分），用于彻底阻断自由文本中的裸 `account_id` 穿透。
fn collect_snapshot_account_ids(snap: &crate::engine::DashboardStatePayload) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    let mut push_id = |s: &str| {
        let t = s.trim();
        if t.len() >= 3 {
            ids.push(t.to_string());
        }
    };
    for a in &snap.accounts {
        push_id(&a.account_id);
    }
    for inst in &snap.instances {
        for aid in &inst.account_ids {
            push_id(aid);
        }
        if let Some(ref aid) = inst.primary_account_id {
            push_id(aid);
        }
        for aid in &inst.target_account_ids {
            push_id(aid);
        }
        if let Some(ref kp) = inst.kline_profile {
            if let Some(ref lbl) = kp.account_label {
                push_id(lbl);
            }
        }
    }
    for d in &snap.treasury.last_reconciliation.drifts {
        if let Some(ref aid) = d.account_id {
            push_id(aid);
        }
    }
    for p in &snap.positions {
        for aid in p.scoped_accounts.values() {
            push_id(aid);
        }
    }
    for l in &snap.fleet.assignments {
        for aid in &l.account_ids {
            push_id(aid);
        }
        for aid in l.claimed_accounts.values() {
            push_id(aid);
        }
    }
    for ex in &snap.recent_executions {
        for leg in &ex.leg_results {
            if let Some(ref aid) = leg.account_id {
                push_id(aid);
            }
        }
        for leg in &ex.rollback_results {
            if let Some(ref aid) = leg.account_id {
                push_id(aid);
            }
        }
    }
    for ls in &snap.live_strategies {
        if let Some(ref kp) = ls.kline_profile {
            if let Some(ref lbl) = kp.account_label {
                push_id(lbl);
            }
        }
        for ex in &ls.recent_executions {
            for leg in &ex.leg_results {
                if let Some(ref aid) = leg.account_id {
                    push_id(aid);
                }
            }
            for leg in &ex.rollback_results {
                if let Some(ref aid) = leg.account_id {
                    push_id(aid);
                }
            }
        }
    }
    for st in &snap.exchange_ledger.account_statuses {
        push_id(&st.account_id);
    }
    for o in &snap.exchange_ledger.orders {
        push_id(&o.account_id);
    }
    for t in &snap.exchange_ledger.trades {
        push_id(&t.account_id);
    }
    for p in &snap.exchange_ledger.positions {
        push_id(&p.account_id);
    }
    for cp in &snap.exchange_ledger.closed_positions {
        push_id(&cp.account_id);
    }
    for pu in &snap.account_pool_usage {
        push_id(&pu.account_id);
    }
    for pc in &snap.pool_conflicts {
        push_id(&pc.shared_account_id);
    }
    ids.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    ids.dedup();
    ids
}

/// 面向观测台的脱敏同池杠杆冲突视图（编译期物理不含 `shared_account_id`，实例 ID 均单向脱敏）。
#[derive(Debug, Clone, Serialize)]
pub struct DeskPublicPoolConflict {
    pub instance_id: String,
    pub owner_instance_id: String,
    pub owner_instance_name: String,
    pub my_target_leverage: Decimal,
    pub owner_target_leverage: Decimal,
    pub exchange: ExchangeId,
    pub shared_account_label: String,
    pub conflicted_symbols: Vec<String>,
    pub active_symbols_count: usize,
    pub fully_blocked: bool,
}

impl From<&StrategyPoolConflict> for DeskPublicPoolConflict {
    fn from(c: &StrategyPoolConflict) -> Self {
        Self {
            instance_id: scrub_desk_instance_id(&c.instance_id),
            owner_instance_id: scrub_desk_instance_id(&c.owner_instance_id),
            owner_instance_name: arb_types::scrub_desk_text(&c.owner_instance_name),
            my_target_leverage: c.my_target_leverage,
            owner_target_leverage: c.owner_target_leverage,
            exchange: c.exchange,
            shared_account_label: "共用实盘主账户".to_string(),
            conflicted_symbols: c.conflicted_symbols.clone(),
            active_symbols_count: c.active_symbols_count,
            fully_blocked: c.fully_blocked,
        }
    }
}

/// 面向只读观测台（`arb-desk-api`）的编译期白名单全量只读状态模型（含顶层单调水位字段）。
#[derive(Debug, Clone, Serialize)]
pub struct DeskPublicReadModel {
    pub boot_epoch_id: String,
    pub snapshot_seq: u64,
    pub generated_at_ms: i64,
    pub stats: EngineStatsSnapshot,
    pub risk: RiskStatusSnapshot,
    pub venue_health: Vec<VenueHealthSnapshot>,
    pub inventory_skew: InventorySkewReport,
    pub positions: Vec<DeskPublicHedgedPosition>,
    pub alerts: Vec<SystemAlert>,
    pub books: Vec<OrderBookSnapshot>,
    pub funding: Vec<FundingRateTick>,
    pub wallets: Vec<ExchangeWalletView>,
    pub recent_opportunities: Vec<ArbitrageOpportunity>,
    pub algorithm_stats: Vec<AlgorithmOpportunityStat>,
    pub recent_executions: Vec<DeskPublicExecutionReport>,
    pub pnl_curve: Vec<PnlPoint>,
    pub instances: Vec<DeskPublicStrategyInstance>,
    pub live_strategies: Vec<DeskPublicInstanceLiveMonitorView>,
    pub exchange_ledger: DeskPublicExchangeLedger,
    pub subscriptions: SubscriptionPlanSnapshot,
    pub waterfall: PnlWaterfallSnapshot,
    pub dust: Vec<DustItemView>,
    pub treasury: DeskPublicTreasurySnapshot,
    pub alpha_decay: AlphaDecaySummary,
    pub discovered_triangles: Vec<TriangularCycleConfig>,
    pub cluster: ClusterRuntimeSnapshot,
    pub fleet: DeskPublicFleetClusterSnapshot,
    pub quant_feature_store: FeatureStoreStatusSnapshot,
    pub data_lake: crate::types::DataLakeStatusSnapshot,
    pub pool_conflicts: Vec<DeskPublicPoolConflict>,
}

/// 从管控面状态直接组装携带进程纪元与单调递增序列号水位的编译期白名单观测视图。
pub fn build_desk_public_read_model(engine: &ArbitrageEngine) -> DeskPublicReadModel {
    let now_ms = Utc::now().timestamp_millis();
    let snap = engine.dashboard_snapshot();
    let watermark = engine.next_desk_snapshot_watermark(now_ms);
    build_desk_public_read_model_with_watermark(&snap, watermark)
}

/// 基于已构建的大盘快照与默认实时水位派生编译期白名单观测视图。
pub fn build_desk_public_read_model_from_snapshot(
    snap: &crate::engine::DashboardStatePayload,
) -> DeskPublicReadModel {
    let now_ms = Utc::now().timestamp_millis();
    build_desk_public_read_model_with_watermark(
        snap,
        DeskPublicSnapshotWatermark {
            boot_epoch_id: "cp-epoch-standalone".to_string(),
            snapshot_seq: 1,
            generated_at_ms: now_ms,
        },
    )
}

/// 基于已构建的大盘快照与显式单调水位单趟派生编译期白名单观测视图（彻底清洗子账户映射、链上 `0x...` 地址、内部实例线索、监听地址与磁盘绝对路径）。
pub fn build_desk_public_read_model_with_watermark(
    snap: &crate::engine::DashboardStatePayload,
    watermark: DeskPublicSnapshotWatermark,
) -> DeskPublicReadModel {
    let known_account_ids = collect_snapshot_account_ids(snap);
    let mut sanitized_fleet = DeskPublicFleetClusterSnapshot::from(&snap.fleet);
    for node in &mut sanitized_fleet.nodes {
        node.risk_quota.global_kill_reason = node
            .risk_quota
            .global_kill_reason
            .as_deref()
            .map(|s| scrub_text_with_account_ids(s, &known_account_ids));
        for tag in &mut node.tags {
            *tag = scrub_text_with_account_ids(tag, &known_account_ids);
        }
        for iid in &mut node.assigned_instance_ids {
            *iid = scrub_desk_instance_id_with_accounts(iid, &known_account_ids);
        }
        for iid in &mut node.active_exposure_instance_ids {
            *iid = scrub_desk_instance_id_with_accounts(iid, &known_account_ids);
        }
    }
    for asn in &mut sanitized_fleet.assignments {
        asn.instance_id = scrub_desk_instance_id_with_accounts(&asn.instance_id, &known_account_ids);
        asn.strategy_name = scrub_text_with_account_ids(&asn.strategy_name, &known_account_ids);
    }
    for fo in &mut sanitized_fleet.recent_failovers {
        fo.instance_id = scrub_desk_instance_id_with_accounts(&fo.instance_id, &known_account_ids);
        fo.strategy_name = scrub_text_with_account_ids(&fo.strategy_name, &known_account_ids);
        fo.trigger_reason = scrub_text_with_account_ids(&fo.trigger_reason, &known_account_ids);
    }
    let mut sanitized_treasury = DeskPublicTreasurySnapshot::from(&snap.treasury);
    sanitized_treasury.last_reconciliation.status = scrub_text_with_account_ids(
        &sanitized_treasury.last_reconciliation.status,
        &known_account_ids,
    );
    sanitized_treasury.hlp_vault.vault_address = scrub_text_with_account_ids(
        &sanitized_treasury.hlp_vault.vault_address,
        &known_account_ids,
    );
    sanitized_treasury.hlp_vault.vault_name = scrub_text_with_account_ids(
        &sanitized_treasury.hlp_vault.vault_name,
        &known_account_ids,
    );
    sanitized_treasury.hlp_vault.last_error = sanitized_treasury
        .hlp_vault
        .last_error
        .as_deref()
        .map(|s| scrub_text_with_account_ids(s, &known_account_ids));
    for tr in &mut sanitized_treasury.hlp_vault.recent_transfers {
        tr.tx_note = scrub_text_with_account_ids(&tr.tx_note, &known_account_ids);
    }
    let mut sanitized_fs = snap.quant_feature_store.clone();
    sanitized_fs.storage_dir = "columnar://apache-arrow-parquet-snappy".to_string();
    let mut sanitized_lake = snap.data_lake.clone();
    sanitized_lake.oss_bucket_masked = if sanitized_lake.oss_enabled {
        "oss://managed-lake".to_string()
    } else {
        "disabled".to_string()
    };
    sanitized_lake.recent_objects.clear();

    let mut sanitized_risk = snap.risk.clone();
    sanitized_risk.circuit_breaker_reason = sanitized_risk
        .circuit_breaker_reason
        .as_deref()
        .map(|s| scrub_text_with_account_ids(s, &known_account_ids));
    for rej in &mut sanitized_risk.recent_rejections {
        rej.route_key = scrub_text_with_account_ids(&rej.route_key, &known_account_ids);
        rej.reason = scrub_text_with_account_ids(&rej.reason, &known_account_ids);
    }

    let sanitized_venue_health: Vec<VenueHealthSnapshot> = snap
        .venue_health
        .iter()
        .map(|vh| {
            let mut c = vh.clone();
            c.last_error = c
                .last_error
                .as_deref()
                .map(|s| scrub_text_with_account_ids(s, &known_account_ids));
            c
        })
        .collect();

    let sanitized_alerts: Vec<SystemAlert> = snap
        .alerts
        .iter()
        .map(|al| {
            let mut c = al.clone();
            c.title = scrub_text_with_account_ids(&c.title, &known_account_ids);
            c.message = scrub_text_with_account_ids(&c.message, &known_account_ids);
            c
        })
        .collect();

    let mut bounded_books = snap.books.clone();
    bounded_books.truncate(180);
    for b in &mut bounded_books {
        b.bids.truncate(5);
        b.asks.truncate(5);
    }
    let bounded_opps: Vec<ArbitrageOpportunity> = snap
        .recent_opportunities
        .iter()
        .take(120)
        .map(|o| scrub_opportunity_for_desk(o, &known_account_ids))
        .collect();
    let bounded_execs: Vec<DeskPublicExecutionReport> = snap
        .recent_executions
        .iter()
        .take(120)
        .map(|r| scrub_execution_report_for_desk(r, &known_account_ids))
        .collect();
    let sanitized_live_strategies: Vec<DeskPublicInstanceLiveMonitorView> = snap
        .live_strategies
        .iter()
        .map(|lv| scrub_live_monitor_for_desk(lv, &known_account_ids))
        .collect();
    let mut bounded_pnl = snap.pnl_curve.clone();
    if bounded_pnl.len() > 240 {
        let skip = bounded_pnl.len() - 240;
        bounded_pnl.drain(0..skip);
    }

    let mut sanitized_alpha_decay = snap.alpha_decay.clone();
    for sample in &mut sanitized_alpha_decay.recent_samples {
        sample.route_key = scrub_text_with_account_ids(&sample.route_key, &known_account_ids);
    }
    let mut sanitized_cluster = snap.cluster.clone();
    for sb in &mut sanitized_cluster.sandboxes {
        sb.strategy_id = scrub_desk_instance_id_with_accounts(&sb.strategy_id, &known_account_ids);
        sb.label = scrub_text_with_account_ids(&sb.label, &known_account_ids);
        sb.last_error = sb
            .last_error
            .as_deref()
            .map(|e| scrub_text_with_account_ids(e, &known_account_ids));
    }
    for plane in &mut sanitized_cluster.planes {
        plane.detail = scrub_text_with_account_ids(&plane.detail, &known_account_ids);
    }

    DeskPublicReadModel {
        boot_epoch_id: watermark.boot_epoch_id,
        snapshot_seq: watermark.snapshot_seq,
        generated_at_ms: watermark.generated_at_ms,
        stats: snap.stats.clone(),
        risk: sanitized_risk,
        venue_health: sanitized_venue_health,
        inventory_skew: snap.inventory_skew.clone(),
        positions: snap
            .positions
            .iter()
            .map(|p| scrub_hedged_position_for_desk(p, &known_account_ids))
            .collect(),
        alerts: sanitized_alerts,
        books: bounded_books,
        funding: snap.funding.clone(),
        wallets: snap.wallets.clone(),
        recent_opportunities: bounded_opps,
        algorithm_stats: snap
            .algorithm_stats
            .iter()
            .map(|st| {
                let mut clean = st.clone();
                clean.last_route_key = clean
                    .last_route_key
                    .as_deref()
                    .map(|rk| scrub_text_with_account_ids(rk, &known_account_ids));
                clean
            })
            .collect(),
        recent_executions: bounded_execs,
        pnl_curve: bounded_pnl,
        instances: snap
            .instances
            .iter()
            .map(|s| scrub_strategy_instance_for_desk(s, &known_account_ids))
            .collect(),
        live_strategies: sanitized_live_strategies,
        exchange_ledger: scrub_exchange_ledger_for_desk(&snap.exchange_ledger, &known_account_ids),
        subscriptions: snap.subscriptions.clone(),
        waterfall: snap.waterfall.clone(),
        dust: snap.dust.clone(),
        treasury: sanitized_treasury,
        alpha_decay: sanitized_alpha_decay,
        discovered_triangles: snap.discovered_triangles.clone(),
        cluster: sanitized_cluster,
        fleet: sanitized_fleet,
        quant_feature_store: sanitized_fs,
        data_lake: sanitized_lake,
        pool_conflicts: snap
            .pool_conflicts
            .iter()
            .map(|c| {
                let mut pc = DeskPublicPoolConflict::from(c);
                pc.instance_id =
                    scrub_desk_instance_id_with_accounts(&c.instance_id, &known_account_ids);
                pc.owner_instance_id =
                    scrub_desk_instance_id_with_accounts(&c.owner_instance_id, &known_account_ids);
                pc.owner_instance_name =
                    scrub_text_with_account_ids(&pc.owner_instance_name, &known_account_ids);
                pc
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SystemConfig;
    use crate::types::{
        ExecutionReport, ExecutionRole, ExecutionStatus, LegExecutionResult,
        OrderDeliveryCertainty, Side, StrategyKind,
    };
    use rust_decimal_macros::dec;

    #[test]
    fn desk_public_read_model_and_records_enforce_watermarks_and_strip_all_four_leaks() {
        let engine = ArbitrageEngine::new(SystemConfig::default());
        let now_ms = Utc::now().timestamp_millis();

        // 注入包含 4 类敏感泄露源（leg.account_id、HedgedPosition.scoped_accounts、内部 live::/oms-kline- 实例、0x... 链上地址）的夹具
        let secret_wallet = "0xdfc24b077bc1425ad1dea75bcb6f8158e10df303";
        let secret_user_wallet = "0x11223344556677889900aabbccddeeff00112233";
        let mut snap = engine.dashboard_snapshot();
        snap.treasury.hlp_vault.vault_address = secret_wallet.to_string();
        snap.treasury.hlp_vault.user_wallet_address = Some(secret_user_wallet.to_string());

        let sample_exec = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_instance_id: Some("live::binance-vip-subacc::BTC_4h_sig1_138".into()),
            execution_id: Uuid::new_v4(),
            opportunity_id: Uuid::new_v4(),
            round_trip_id: Uuid::new_v4(),
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::Spatial,
            summary: format!("Wallet {secret_user_wallet} via live::binance-vip-subacc::BTC"),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(1000),
            calibrated_ev_usd: Some(dec!(2.5)),
            realized_pnl_usd: dec!(2.1),
            total_fees_usd: dec!(0.4),
            leg_results: vec![LegExecutionResult {
                leg_index: 0,
                client_order_id: "cid-desk-1".into(),
                account_id: Some("binance-vip-subacc".into()),
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(0.01),
                filled_qty: dec!(0.01),
                avg_fill_price: dec!(100000),
                fee_usd: dec!(0.4),
                authoritative_fee_usd: Some(dec!(0.4)),
                fee_in_base_qty: Decimal::ZERO,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::default(),
                exchange_order_id: Some("raw-ex-oid-9988".into()),
                error: None,
                latency_us: 1200,
                execution_microstructure: None,
            }],
            rollback_results: vec![],
            total_latency_us: 1200,
            timestamp_ms: now_ms,
            notes: format!("note {secret_user_wallet}"),
        };
        snap.recent_executions.push(sample_exec.clone());
        if let Some(first_ls) = snap.live_strategies.first_mut() {
            first_ls.instance_id = "oms-kline-BTC_4h_sig1_138".into();
            first_ls.recent_executions.push(sample_exec);
        } else {
            snap.instances.push(StrategyInstance {
                instance_id: "oms-kline-BTC_4h_sig1_138".into(),
                ..Default::default()
            });
        }

        let mut pos = HedgedPosition {
            opening_strategy_ids: vec!["live::binance-vip-subacc::BTC_4h_sig1_138".into()],
            scoped_accounts: BTreeMap::from([(
                ExchangeId::Binance,
                "binance-vip-subacc".to_string(),
            )]),
            id: Uuid::new_v4(),
            exchange: ExchangeId::Binance,
            short_exchange: Some(ExchangeId::Hyperliquid),
            long_instrument: InstrumentType::Spot,
            position_archetype: "spot_perp_funding".into(),
            algorithm: AlgorithmId::DerivativesFundingLifecycle,
            exit_plan: None,
            target_exit_basis_bps: None,
            symbol: "BTC/USDT".into(),
            status: PositionStatus::Open,
            base_qty: dec!(0.01),
            notional_usd: dec!(1000),
            entry_spot_price: dec!(100000),
            entry_perp_price: dec!(100050),
            entry_basis_bps: dec!(5),
            current_spot_price: dec!(100000),
            current_perp_price: dec!(100050),
            current_basis_bps: dec!(5),
            current_apr_pct: dec!(12),
            leverage: Decimal::ONE,
            margin_ratio_pct: dec!(18),
            distance_to_liq_pct: dec!(95),
            adl_lights: 1,
            breakeven_days: dec!(1.2),
            funding_interval_hours: 8,
            unrealized_basis_pnl_usd: Decimal::ZERO,
            accrued_funding_usd: Decimal::ZERO,
            funding_settlements_count: 0,
            last_settled_funding_ts_by_venue: BTreeMap::new(),
            last_authoritative_cum_funding_usd: None,
            pending_exit_legs: vec![],
            pending_exit_sent_at_ms: None,
            total_fees_usd: dec!(0.4),
            net_pnl_usd: dec!(-0.4),
            pnl_attribution: PnlAttributionBreakdown::default(),
            opened_at_ms: now_ms,
            closed_at_ms: None,
            close_reason: Some(format!("wallet {secret_user_wallet}")),
        };
        snap.positions.push(pos.clone());
        pos.id = Uuid::new_v4();

        // 注入 R2-4 #4.2 剩余 4 处穿透路径（drifts[*].account_id、nodes[*].assigned_instance_ids、recent_failovers[*].instance_id/trigger_reason、risk_quota.global_kill_reason）
        snap.treasury.last_reconciliation.status =
            format!("RECONCILIATION_DRIFT on binance-vip-subacc wallet {secret_user_wallet}");
        snap.treasury.last_reconciliation.drifts.push(
            crate::treasury::ReconciliationDriftItem {
                account_id: Some("binance-vip-subacc".into()),
                exchange: ExchangeId::Binance,
                asset: "USDT".into(),
                local_ledger_qty: dec!(10000),
                exchange_reported_qty: dec!(9950),
                drift_qty: dec!(-50),
                drift_usd: dec!(50),
            },
        );
        snap.fleet.nodes.push(crate::types::WorkerNodeInfo {
            node_id: "arb-sg-prod-01".into(),
            hostname: "ip-10-0-1-25.ap-southeast-1.compute.internal".into(),
            region: "ap-southeast-1".into(),
            zone: "ap-southeast-1a".into(),
            listen_addr: "10.0.1.25:9091".into(),
            status: crate::types::WorkerNodeStatus::Online,
            worker_shards: 4,
            cpu_usage_pct: dec!(12.5),
            memory_mb: 512,
            active_ws_streams: 24,
            venue_latencies: vec![],
            tags: vec!["owner=live::binance-vip-subacc::BTC_4h".to_string()],
            assigned_instance_ids: vec![
                "live::binance-vip-subacc::BTC_4h_sig1_138".into(),
                "oms-kline-BTC_4h_sig1_138".into(),
            ],
            lease_epoch: 7,
            lease_expires_at_ms: now_ms + 30_000,
            last_heartbeat_ms: now_ms,
            registered_at_ms: now_ms - 60_000,
            risk_quota: crate::types::NodeRiskQuota {
                max_order_notional_usd: dec!(5000),
                allocated_exposure_quota_usd: dec!(50000),
                allocated_drawdown_budget_usd: dec!(1000),
                global_trading_paused: false,
                global_kill_switch: true,
                global_kill_reason: Some(format!(
                    "Drift freeze on live::binance-vip-subacc::BTC_4h_sig1_138 wallet {secret_user_wallet}"
                )),
            },
            processed_ticks_total: 100,
            opportunities_total: 5,
            fills_total: 2,
            realized_pnl_usd: dec!(4.2),
            current_exposure_usd: dec!(1000),
            outbox_buffered: 0,
            in_flight_legs: 1,
            active_exposure_instance_ids: vec![
                "live::binance-vip-subacc::BTC_4h_sig1_138".into(),
            ],
            binary_version: "1.0.0".into(),
        });
        snap.fleet
            .recent_failovers
            .push(crate::types::FailoverAuditEvent {
                event_id: Uuid::new_v4(),
                timestamp_ms: now_ms,
                instance_id: "live::binance-vip-subacc::BTC_4h_sig1_138".into(),
                strategy_name: "Kline Live :: binance-vip-subacc".into(),
                from_node_id: "arb-sg-prod-01".into(),
                to_node_id: "arb-tyo-prod-01".into(),
                new_lease_epoch: 8,
                trigger_reason: format!(
                    "Failover live::binance-vip-subacc::BTC_4h_sig1_138 on {secret_wallet}"
                ),
            });

        let wm1 = engine.next_desk_snapshot_watermark(now_ms);
        let wm2 = engine.next_desk_snapshot_watermark(now_ms + 500);
        assert_eq!(wm1.boot_epoch_id, wm2.boot_epoch_id);
        assert!(wm2.snapshot_seq > wm1.snapshot_seq);

        let desk_m = build_desk_public_read_model_with_watermark(&snap, wm2.clone());
        assert_eq!(desk_m.boot_epoch_id, wm2.boot_epoch_id);
        assert_eq!(desk_m.snapshot_seq, wm2.snapshot_seq);
        assert_eq!(desk_m.generated_at_ms, now_ms + 500);
        assert_eq!(desk_m.treasury.last_reconciliation.drifts.len(), 1);
        assert_eq!(desk_m.fleet.nodes.len(), 1);
        assert_eq!(desk_m.fleet.recent_failovers.len(), 1);

        let serialized = serde_json::to_string(&desk_m).unwrap();
        for forbidden in [
            "\"account_id\"",
            "\"scoped_accounts\"",
            "\"user_wallet_address\"",
            "\"pending_exit_legs\"",
            "\"claimed_accounts\"",
            "\"kline_live_seal\"",
            "binance-vip-subacc",
            "oms-kline-",
            "live::",
            "raw-ex-oid-9988",
            "10.0.1.25",
            "compute.internal",
            secret_wallet,
            secret_user_wallet,
        ] {
            assert!(
                !serialized.contains(forbidden),
                "DeskPublicReadModel leaked forbidden token '{forbidden}': {serialized}"
            );
        }
    }

    /// R3 回归单测：注入不含 `subacc` / `0x` 模式特征的自定义主网账户名 `"bn-vip-alpha"` 并触发 `reconciliation_break` 告警与全路径自由文本，断言序列化后的 `DeskPublicReadModel` 全文零 `"bn-vip-alpha"` 明文！
    #[test]
    fn r3_custom_mainnet_account_id_scrubbed_across_all_desk_free_text_fields() {
        let engine = ArbitrageEngine::new(SystemConfig::default());
        let now_ms = Utc::now().timestamp_millis();
        let custom_acct = "bn-vip-alpha";

        let mut snap = engine.dashboard_snapshot();
        if let Some(mut proto) = snap.accounts.first().cloned() {
            proto.account_id = custom_acct.to_string();
            proto.label = "VIP Mainnet Alpha".to_string();
            snap.accounts.push(proto);
        }
        snap.alerts.push(SystemAlert {
            id: Uuid::new_v4(),
            timestamp_ms: now_ms,
            severity: crate::alerts::AlertSeverity::Critical,
            category: "reconciliation_break".to_string(),
            title: format!("reconciliation_break on {custom_acct}"),
            message: format!(
                "Canonical vs Exchange drift -$125.40 detected for account {custom_acct}"
            ),
            acknowledged: false,
        });
        snap.risk.circuit_breaker_reason =
            Some(format!("reconciliation_break tripped by {custom_acct}"));
        snap.risk
            .recent_rejections
            .push(arb_oms::risk::RiskEventLog {
                timestamp_ms: now_ms,
                route_key: format!("spatial:{custom_acct}:BTC/USDT"),
                strategy: StrategyKind::Spatial,
                reason: format!("scope frozen on {custom_acct}"),
            });
        snap.instances.push(StrategyInstance {
            instance_id: format!("inst-{custom_acct}"),
            name: format!("Funding Carry ({custom_acct})"),
            account_ids: vec![custom_acct.to_string()],
            loss_guard_reason: Some(format!("drawdown exceeded on {custom_acct}")),
            ..Default::default()
        });
        let exec_with_acct_err = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_instance_id: Some(format!("inst-{custom_acct}")),
            execution_id: Uuid::new_v4(),
            opportunity_id: Uuid::new_v4(),
            round_trip_id: Uuid::new_v4(),
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::Spatial,
            summary: format!("Rejected order on {custom_acct}"),
            status: ExecutionStatus::RejectedByRisk,
            notional_usd: dec!(1000),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: Decimal::ZERO,
            leg_results: vec![LegExecutionResult {
                leg_index: 0,
                client_order_id: "cid-r3-1".into(),
                account_id: Some(custom_acct.to_string()),
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(0.01),
                filled_qty: Decimal::ZERO,
                avg_fill_price: Decimal::ZERO,
                fee_usd: Decimal::ZERO,
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                quote_to_usd_fx: None,
                success: false,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::default(),
                exchange_order_id: None,
                error: Some(format!("insufficient margin on {custom_acct}")),
                latency_us: 800,
                execution_microstructure: None,
            }],
            rollback_results: vec![],
            total_latency_us: 800,
            timestamp_ms: now_ms,
            notes: format!("audit trace for {custom_acct}"),
        };
        snap.recent_executions.push(exec_with_acct_err.clone());
        if let Some(ls) = snap.live_strategies.first_mut() {
            ls.name = format!("Live Strategy {custom_acct}");
            ls.loss_guard_reason = Some(format!("guard {custom_acct}"));
            ls.status_reason_zh = Some(format!("账户 {custom_acct} 冻结"));
            ls.status_reason_en = Some(format!("account {custom_acct} frozen"));
            ls.recent_executions.push(exec_with_acct_err);
        }
        snap.positions.push(HedgedPosition {
            opening_strategy_ids: vec!["inst-1".into()],
            scoped_accounts: BTreeMap::from([(ExchangeId::Binance, custom_acct.to_string())]),
            id: Uuid::new_v4(),
            exchange: ExchangeId::Binance,
            short_exchange: None,
            long_instrument: InstrumentType::Perp,
            position_archetype: "directional_taker".into(),
            algorithm: AlgorithmId::QuantOfiLeadLag,
            exit_plan: None,
            target_exit_basis_bps: None,
            symbol: "BTC/USDT".into(),
            status: PositionStatus::Closed,
            base_qty: Decimal::ZERO,
            notional_usd: Decimal::ZERO,
            entry_spot_price: dec!(95_000),
            entry_perp_price: dec!(95_000),
            entry_basis_bps: Decimal::ZERO,
            current_spot_price: dec!(95_000),
            current_perp_price: dec!(95_000),
            current_basis_bps: Decimal::ZERO,
            current_apr_pct: Decimal::ZERO,
            leverage: dec!(5),
            margin_ratio_pct: dec!(20),
            distance_to_liq_pct: dec!(80),
            adl_lights: 0,
            breakeven_days: Decimal::ZERO,
            funding_interval_hours: 8,
            unrealized_basis_pnl_usd: Decimal::ZERO,
            accrued_funding_usd: Decimal::ZERO,
            funding_settlements_count: 0,
            last_settled_funding_ts_by_venue: BTreeMap::new(),
            last_authoritative_cum_funding_usd: None,
            pending_exit_legs: vec![],
            pending_exit_sent_at_ms: None,
            total_fees_usd: Decimal::ZERO,
            net_pnl_usd: Decimal::ZERO,
            pnl_attribution: PnlAttributionBreakdown::default(),
            opened_at_ms: now_ms - 1000,
            closed_at_ms: Some(now_ms),
            close_reason: Some(format!("manual flatten on {custom_acct}")),
        });
        snap.exchange_ledger
            .account_statuses
            .push(crate::types::ExchangeAccountLedgerStatus {
                account_id: custom_acct.to_string(),
                exchange: ExchangeId::Binance,
                last_synced_at_ms: now_ms,
                sync_ok: false,
                open_orders_count: 0,
                synced_orders_count: 0,
                synced_trades_count: 0,
                open_positions_count: 0,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                error_message: Some(format!("401 invalid signature for {custom_acct}")),
            });
        for vh in &mut snap.venue_health {
            vh.last_error = Some(format!("private stream stalled for {custom_acct}"));
        }

        let wm = engine.next_desk_snapshot_watermark(now_ms);
        let desk_m = build_desk_public_read_model_with_watermark(&snap, wm);
        let serialized = serde_json::to_string(&desk_m).unwrap();
        assert!(
            !serialized.contains(custom_acct),
            "DeskPublicReadModel MUST scrub custom mainnet account ID '{custom_acct}' everywhere, found in: {serialized}"
        );
    }

    /// R4 终审对抗回归（第 4 组）：
    /// 验证任意自定义主网账户名（`"bn-vip-alpha"`）注入 `kline_profile.{source_paper_strategy_id, promoted_live_instance_id, circuit_break_reason, last_live_error, param_summary_zh, latest_indicator_summary, open_position_summary_zh, open_position_summary_en}`、
    /// `alpha_decay.recent_samples[*].route_key`、`cluster.sandboxes[*]`、`cluster.planes[*].detail`、
    /// `/api/desk/strategy-records` 与 `/api/desk/executions.csv` 时，`:8081` 全出口 100% 零明文穿透！
    #[test]
    fn r4_desk_all_endpoints_kline_profile_alpha_decay_cluster_records_and_csv_zero_custom_account_leak()
    {
        let engine = ArbitrageEngine::new(SystemConfig::default());
        let now_ms = Utc::now().timestamp_millis();
        let custom_acc = "bn-vip-alpha";

        engine
            .account_registry
            .upsert(crate::accounts::UpsertAccountPayload {
                account_id: custom_acc.to_string(),
                label: "VIP Alpha Mainnet".to_string(),
                exchange: ExchangeId::Binance,
                enabled: true,
                environment: crate::accounts::AccountEnvironment::LocalPaper,
                margin_mode: crate::accounts::AccountMarginMode::UnifiedTradingAccount,
                vip_tier: "VIP4".to_string(),
                spot_maker_bps: dec!(1.0),
                spot_taker_bps: dec!(2.0),
                perp_maker_bps: Decimal::ZERO,
                perp_taker_bps: dec!(2.0),
                platform_token_fee_discount: false,
                max_orders_per_sec: 50,
                rest_weight_per_min: 2400,
                raw_api_key: None,
                raw_api_secret: None,
                raw_passphrase: None,
                clear_credentials: false,
            })
            .unwrap();

        let inst = StrategyInstance {
            instance_id: format!("inst-{custom_acc}-mtf"),
            name: format!("MTF Trend ({custom_acc})"),
            archetype: StrategyArchetype::QuantMtfTrendTrailing,
            stage: InstanceLifecycleStage::ProductionLive,
            enabled: true,
            account_ids: vec![custom_acc.to_string()],
            primary_account_id: Some(custom_acc.to_string()),
            symbols: vec!["BTC/USDT".to_string()],
            kline_profile: Some(KlineInstanceProfile {
                family: "mtf_trend".to_string(),
                family_label_zh: "多周期趋势".to_string(),
                family_label_en: "MTF Trend".to_string(),
                timeframe: "1h".to_string(),
                venue: ExchangeId::Binance,
                execution_mode: "live".to_string(),
                gate_tier: "tier_a".to_string(),
                account_label: Some(custom_acc.to_string()),
                param_summary_zh: format!("绑定主账户 {custom_acc} 3x"),
                latest_indicator_summary: format!("ADX=31 on {custom_acc}"),
                equity_usd: dec!(10_000),
                net_pnl_usd: dec!(120),
                unrealized_pnl_usd: Decimal::ZERO,
                total_net_pnl_usd: dec!(120),
                fees_paid_usd: dec!(4),
                funding_net_usd: Decimal::ZERO,
                current_drawdown_pct: dec!(0.5),
                max_drawdown_circuit_breaker_pct: dec!(8.0),
                circuit_broken: true,
                circuit_break_reason: Some(format!(
                    "drawdown breaker tripped on account {custom_acc}"
                )),
                ambiguous_quarantined: false,
                last_live_error: Some(format!("margin rejected for {custom_acc}")),
                ledger_trades_count: 1,
                open_positions_count: 1,
                open_position_summary_zh: Some(format!("{custom_acc} 持有 +0.1 BTC")),
                open_position_summary_en: Some(format!("{custom_acc} holds +0.1 BTC")),
                source_paper_strategy_id: Some(format!("paper-{custom_acc}-01")),
                promoted_live_instance_id: Some(format!("inst-{custom_acc}-mtf")),
                candidate: None,
            }),
            ..StrategyInstance::default()
        };
        engine.rule_engine.upsert_instance_cas(inst.clone(), None).unwrap();

        let leak_exec = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_instance_id: Some(inst.instance_id.clone()),
            execution_id: Uuid::new_v4(),
            opportunity_id: Uuid::new_v4(),
            round_trip_id: Uuid::new_v4(),
            execution_role: ExecutionRole::Atomic,
            cost_model_version: None,
            strategy: StrategyKind::Dislocation,
            summary: format!("Executed on {custom_acc} sub-pool"),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(950),
            calibrated_ev_usd: Some(dec!(3.0)),
            realized_pnl_usd: dec!(2.5),
            total_fees_usd: dec!(0.19),
            leg_results: vec![LegExecutionResult {
                leg_index: 0,
                client_order_id: format!("cid-{custom_acc}-01"),
                account_id: Some(custom_acc.to_string()),
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(0.01),
                filled_qty: dec!(0.01),
                avg_fill_price: dec!(95_000),
                fee_usd: dec!(0.19),
                authoritative_fee_usd: Some(dec!(0.19)),
                fee_in_base_qty: Decimal::ZERO,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("887766".to_string()),
                error: Some(format!("retry note from {custom_acc}")),
                latency_us: 1200,
                execution_microstructure: None,
            }],
            rollback_results: Vec::new(),
            total_latency_us: 1200,
            timestamp_ms: now_ms,
            notes: format!("routed via {custom_acc}"),
        };
        engine.record_execution(leak_exec);

        // 1. 验证 DeskPublicReadModel（含 kline_profile、alpha_decay、cluster）全文零明文
        let mut snap = engine.dashboard_snapshot();
        snap.alpha_decay
            .recent_samples
            .push(crate::backtest::AlphaDecaySample {
                opportunity_id: Uuid::new_v4(),
                symbol: "BTC/USDT".to_string(),
                route_key: format!("route:{custom_acc}:BTC/USDT"),
                initial_factor_score_bps: dec!(25),
                edge_after_50ms_bps: dec!(20),
                edge_after_150ms_bps: dec!(15),
                survived_50ms: true,
                timestamp_ms: now_ms,
            });
        snap.cluster
            .sandboxes
            .push(arb_types::StrategySandboxSnapshot {
                strategy_id: format!("inst-{custom_acc}-mtf"),
                label: format!("sandbox-{custom_acc}"),
                status: arb_types::SandboxStatus::Healthy,
                evaluations_total: 10,
                panics_caught_total: 0,
                sla_breaches_total: 0,
                sla_budget_us: 500,
                last_eval_us: 50,
                p99_eval_us: 90,
                max_eval_us: 120,
                last_error: Some(format!("sla warning on {custom_acc}")),
            });
        for plane in &mut snap.cluster.planes {
            plane.detail = format!("plane bound to {custom_acc}");
        }
        let desk_model = build_desk_public_read_model_with_watermark(
            &snap,
            engine.next_desk_snapshot_watermark(now_ms),
        );
        let model_json = serde_json::to_string(&desk_model).unwrap();
        assert!(
            !model_json.contains(custom_acc),
            "DeskPublicReadModel leaked custom account '{custom_acc}': {model_json}"
        );

        // 2. 验证 `/api/desk/strategy-records` 全文零明文
        let records_json = engine.desk_strategy_records_bounded(Some(200)).to_string();
        assert!(
            !records_json.contains(custom_acc),
            "/api/desk/strategy-records leaked custom account '{custom_acc}': {records_json}"
        );

        // 3. 验证 `/api/desk/executions.csv` 全文零明文
        let csv_out = engine.export_desk_executions_csv();
        assert!(
            !csv_out.contains(custom_acc),
            "/api/desk/executions.csv leaked custom account '{custom_acc}': {csv_out}"
        );
    }
}
