//! 将 K 线信号策略账本（模拟试跑与实盘）统一投影为 ArbitrageOS 标准 `StrategyInstance`、
//! `InstanceLiveMonitorView` 与策略明细记录，实现零孤岛原生菜单融合。

use std::collections::HashSet;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use uuid::Uuid;

use arb_strategy::screening_lab::{
    KlineExecutionMode, KlineLiveOrderRecord, KlineTrialLedgerState, LabStrategyFamily,
    TrialTradeRecord,
};

use super::trial_coordinator::KlineTrialCoordinator;
use crate::engine::ArbitrageEngine;
use crate::risk::RiskStatusSnapshot;
use crate::rules::{
    InstanceLifecycleStage, InstanceLiveMonitorView, KlineInstanceProfile, LossProtectionAction,
    PauseNewOrdersCause, StrategyArchetype, StrategyInstance,
};
use crate::subscription::DepthTier;
use crate::types::{
    ArbitrageOpportunity, ExecutionReport, ExecutionRole, ExecutionStatus, FleetClusterSnapshot,
    InstrumentType, LegExecutionResult, OpportunityIntentKind, OrderDeliveryCertainty, PlannedLeg,
    Side, StrategyKind,
};

/// K 线策略投影使用的统一执行引擎节点标识。
pub const KLINE_NODE_ID: &str = "kline-engine-sg";

/// 将 36 个 K 线家族确定性映射到最相近的纯永续 `StrategyArchetype`（保持既有 25 大原型数量不变）。
pub fn map_family_to_archetype(family: LabStrategyFamily) -> StrategyArchetype {
    match family {
        LabStrategyFamily::RsiBollingerRevert
        | LabStrategyFamily::Signal1OscillationLadder
        | LabStrategyFamily::RollingVwapBand
        | LabStrategyFamily::CciExtremeRevert
        | LabStrategyFamily::WilliamsRReversal
        | LabStrategyFamily::MfiVolumeRevert
        | LabStrategyFamily::ZScoreMeanRevert
        | LabStrategyFamily::ConnorsRsi2Pullback => StrategyArchetype::QuantBollingerLimitFade,
        LabStrategyFamily::RangeGrid => StrategyArchetype::QuantAdaptiveGrid,
        LabStrategyFamily::CrossSectionalPair | LabStrategyFamily::MultiAssetRotation => {
            StrategyArchetype::QuantCrossSectionalMomentum
        }
        LabStrategyFamily::DonchianBreakout
        | LabStrategyFamily::SqueezeBreakout
        | LabStrategyFamily::Signal2SqueezeTrend
        | LabStrategyFamily::KeltnerBreakout
        | LabStrategyFamily::BollingerTrendBreakout
        | LabStrategyFamily::ObvVolumeBreakout
        | LabStrategyFamily::TurtleAtrBreakout
        | LabStrategyFamily::AroonTrendBreakout => StrategyArchetype::QuantVolatilityBreakout,
        LabStrategyFamily::FundingMomentum
        | LabStrategyFamily::FundingExtremeRevert
        | LabStrategyFamily::FundingCarryTrend => StrategyArchetype::QuantOiFundingSqueeze,
        LabStrategyFamily::Signal3DivergenceSniper => {
            StrategyArchetype::QuantCvdAbsorptionDivergence
        }
        LabStrategyFamily::EmaTrend
        | LabStrategyFamily::AdxRegimeSwitch
        | LabStrategyFamily::SupertrendAtr1x
        | LabStrategyFamily::SupertrendAtrHalf
        | LabStrategyFamily::MtfResonance4h1h
        | LabStrategyFamily::IchimokuCloud
        | LabStrategyFamily::MacdMomentumAccel
        | LabStrategyFamily::ChandelierAtrTrail
        | LabStrategyFamily::ParabolicSarAdx
        | LabStrategyFamily::KamaAdaptiveTrend
        | LabStrategyFamily::HalfTrendAtr
        | LabStrategyFamily::CmfVwapTrend
        | LabStrategyFamily::VortexTrendCross => StrategyArchetype::QuantMtfTrendTrailing,
    }
}

/// 解析 K 线账本在统一策略体系中的生命周期阶段。
pub fn resolve_kline_stage(ledger: &KlineTrialLedgerState) -> InstanceLifecycleStage {
    match ledger.execution_mode {
        KlineExecutionMode::Paper => InstanceLifecycleStage::ShadowPaper,
        KlineExecutionMode::Live => {
            if ledger.is_production_stage || ledger.initial_capital_usd > dec!(250) {
                InstanceLifecycleStage::ProductionLive
            } else {
                InstanceLifecycleStage::CanaryLive
            }
        }
    }
}

/// 从 K 线账本构造统一的附加档案（携带原始参数与净盈亏口径）。
pub fn build_kline_profile(ledger: &KlineTrialLedgerState) -> KlineInstanceProfile {
    let exec_mode = match ledger.execution_mode {
        KlineExecutionMode::Live => "live",
        KlineExecutionMode::Paper => "paper",
    };
    KlineInstanceProfile {
        family: ledger.family.as_key().to_string(),
        family_label_zh: ledger.family.label_zh().to_string(),
        family_label_en: ledger.family.label_en().to_string(),
        timeframe: ledger.timeframe.as_str().to_string(),
        venue: ledger.venue,
        execution_mode: exec_mode.to_string(),
        gate_tier: ledger.gate_tier.clone(),
        account_label: ledger.account_label.clone(),
        param_summary_zh: ledger.param_summary_zh.clone(),
        latest_indicator_summary: ledger.latest_indicator_summary.clone(),
        equity_usd: ledger.equity_usd.round_dp(4),
        net_pnl_usd: ledger.net_realized_pnl_usd(),
        fees_paid_usd: ledger.fees_paid_usd.round_dp(4),
        funding_net_usd: ledger.funding_net_usd.round_dp(4),
        current_drawdown_pct: ledger.current_drawdown_pct.round_dp(2),
        max_drawdown_circuit_breaker_pct: ledger.max_drawdown_circuit_breaker_pct.round_dp(2),
        circuit_broken: ledger.circuit_broken,
        circuit_break_reason: ledger.circuit_break_reason.clone(),
        ambiguous_quarantined: ledger.ambiguous_quarantined,
        last_live_error: ledger.last_live_error.clone(),
        ledger_trades_count: ledger.trades_count,
        open_positions_count: ledger.positions.len(),
        candidate: Some(ledger.candidate.clone()),
    }
}

/// 将单条 K 线账本投影为统一 `StrategyInstance`；模拟盘强制保持顶层 `realized_pnl_usd = 0` 以确保实盘资金总览守恒。
pub fn project_kline_to_instance(ledger: &KlineTrialLedgerState) -> StrategyInstance {
    let is_live = ledger.execution_mode == KlineExecutionMode::Live;
    let stage = resolve_kline_stage(ledger);
    let max_loss = (ledger.initial_capital_usd * ledger.max_drawdown_circuit_breaker_pct / dec!(100))
        .round_dp(2);
    let guard_reason = ledger
        .circuit_break_reason
        .clone()
        .or_else(|| ledger.ambiguous_quarantined.then(|| ledger.last_live_error.clone()).flatten());

    StrategyInstance {
        instance_id: ledger.strategy_id.clone(),
        name: ledger.display_name(),
        archetype: map_family_to_archetype(ledger.family),
        stage,
        enabled: ledger.enabled,
        allocated_capital_usd: ledger.initial_capital_usd,
        symbols: ledger.symbols.clone(),
        account_ids: if is_live {
            ledger.account_id.iter().cloned().collect()
        } else {
            Vec::new()
        },
        primary_account_id: None,
        target_account_ids: Vec::new(),
        depth_tier: DepthTier::Bbo,
        min_net_spread_bps: Decimal::ZERO,
        order_notional_usd: ledger.initial_capital_usd,
        maker_timeout_ms: 0,
        twap_slice_usd: Decimal::ZERO,
        max_breakeven_days: Decimal::ZERO,
        daily_fee_budget_usd: Decimal::ZERO,
        realized_pnl_usd: if is_live {
            ledger.net_realized_pnl_usd()
        } else {
            Decimal::ZERO
        },
        trades_count: if is_live { ledger.trades_count } else { 0 },
        shadow_signals_count: if is_live { 0 } else { ledger.trades_count },
        alpha_decay_50ms_survival_pct: Decimal::ZERO,
        max_loss_usd: max_loss,
        loss_protection_action: LossProtectionAction::StopAndUnwind,
        loss_guard_baseline_pnl_usd: Decimal::ZERO,
        loss_guard_tripped: ledger.circuit_broken || ledger.ambiguous_quarantined,
        loss_guard_reason: guard_reason,
        loss_guard_tripped_at_ms: ledger.circuit_broken_at_ms,
        target_leverage: Decimal::ONE,
        pause_new_orders: ledger.pause_new_orders,
        pause_new_orders_cause: ledger
            .pause_new_orders
            .then_some(PauseNewOrdersCause::OperatorManual),
        activated_at_ms: ledger.deployed_at_ms,
        version: 1,
        consecutive_losing_trades: 0,
        max_consecutive_losing_trades: 0,
        peak_realized_pnl_usd: if is_live {
            (ledger.peak_equity_usd - ledger.initial_capital_usd).max(Decimal::ZERO).round_dp(4)
        } else {
            Decimal::ZERO
        },
        max_drawdown_demotion_pct: ledger.max_drawdown_circuit_breaker_pct,
        approved_model_hash: None,
        approved_cost_model_version: None,
        validation_report_id: None,
        model_expires_at_ms: None,
        kline_profile: Some(build_kline_profile(ledger)),
    }
}

fn deterministic_kline_uuid(tag: &str, strategy_id: &str, key: &str) -> Uuid {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(b"arb-kline:");
    hasher.update(tag.as_bytes());
    hasher.update(b":");
    hasher.update(strategy_id.as_bytes());
    hasher.update(b":");
    hasher.update(key.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(bytes)
}

fn build_trade_execution_report(
    ledger: &KlineTrialLedgerState,
    tr: &TrialTradeRecord,
) -> ExecutionReport {
    let exec_id = deterministic_kline_uuid("trade", &ledger.strategy_id, &tr.trade_id);
    let close_side = if tr.direction > 0 { Side::Sell } else { Side::Buy };
    let leg = LegExecutionResult {
        leg_index: 0,
        exchange: ledger.venue,
        account_id: ledger.account_id.clone(),
        symbol: tr.symbol.clone(),
        instrument: InstrumentType::Perp,
        side: close_side,
        requested_qty: tr.quantity,
        filled_qty: tr.quantity,
        avg_fill_price: tr.exit_price,
        fee_usd: tr.fee_usd,
        fee_in_base_qty: Decimal::ZERO,
        authoritative_fee_usd: Some(tr.fee_usd),
        quote_to_usd_fx: Some(Decimal::ONE),
        success: true,
        is_rollback: false,
        exchange_order_id: tr.exchange_order_id.clone(),
        certainty: OrderDeliveryCertainty::Confirmed,
        error: None,
        latency_us: 0,
        execution_microstructure: None,
    };
    let dir_zh = if tr.direction > 0 { "平多" } else { "平空" };
    ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: exec_id,
        execution_instance_id: Some(ledger.strategy_id.clone()),
        opportunity_id: exec_id,
        round_trip_id: exec_id,
        execution_role: ExecutionRole::Exit,
        cost_model_version: Some(format!("kline-{}", ledger.timeframe.as_str())),
        calibrated_ev_usd: None,
        strategy: StrategyKind::Dislocation,
        summary: format!(
            "[K线信号·{}] {} {} @ {} ({})",
            ledger.family.label_zh(),
            dir_zh,
            tr.symbol,
            tr.exit_price,
            tr.exit_reason
        ),
        status: ExecutionStatus::Filled,
        notional_usd: tr.notional_usd,
        realized_pnl_usd: tr.net_pnl_usd,
        total_fees_usd: tr.fee_usd,
        leg_results: vec![leg],
        rollback_results: Vec::new(),
        total_latency_us: 0,
        timestamp_ms: tr.closed_at_ms,
        notes: ledger.param_summary_zh.clone(),
    }
}

fn build_live_order_execution_report(
    ledger: &KlineTrialLedgerState,
    ord: &KlineLiveOrderRecord,
) -> ExecutionReport {
    let key = ord
        .exchange_order_id
        .as_deref()
        .unwrap_or(ord.client_order_id.as_str());
    let exec_id = deterministic_kline_uuid("order", &ledger.strategy_id, key);
    let side = if ord.side.eq_ignore_ascii_case("buy") {
        Side::Buy
    } else {
        Side::Sell
    };
    let filled_ok = ord.filled_qty > Decimal::ZERO && ord.certainty == "confirmed";
    let certainty = match ord.certainty.as_str() {
        "confirmed" => OrderDeliveryCertainty::Confirmed,
        "ambiguous_timeout" => OrderDeliveryCertainty::AmbiguousTimeout,
        _ => OrderDeliveryCertainty::RejectedZeroExposure,
    };
    let status = if filled_ok {
        ExecutionStatus::Filled
    } else if certainty == OrderDeliveryCertainty::AmbiguousTimeout {
        ExecutionStatus::RollbackFailed
    } else {
        ExecutionStatus::RejectedByRisk
    };
    let leg = LegExecutionResult {
        leg_index: 0,
        exchange: ledger.venue,
        account_id: ledger.account_id.clone(),
        symbol: ord.symbol.clone(),
        instrument: InstrumentType::Perp,
        side,
        requested_qty: ord.requested_qty,
        filled_qty: ord.filled_qty,
        avg_fill_price: ord.avg_fill_price,
        fee_usd: ord.fee_usd,
        fee_in_base_qty: Decimal::ZERO,
        authoritative_fee_usd: filled_ok.then_some(ord.fee_usd),
        quote_to_usd_fx: Some(Decimal::ONE),
        success: filled_ok,
        is_rollback: false,
        exchange_order_id: ord.exchange_order_id.clone(),
        certainty,
        error: ord.error.clone(),
        latency_us: 0,
        execution_microstructure: None,
    };
    let role = if ord.reduce_only {
        ExecutionRole::Exit
    } else {
        ExecutionRole::Entry
    };
    ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: exec_id,
        execution_instance_id: Some(ledger.strategy_id.clone()),
        opportunity_id: exec_id,
        round_trip_id: exec_id,
        execution_role: role,
        cost_model_version: Some(format!("kline-{}", ledger.timeframe.as_str())),
        calibrated_ev_usd: None,
        strategy: StrategyKind::Dislocation,
        summary: format!(
            "[K线实盘] {} {} {} ({})",
            ord.side.to_uppercase(),
            ord.symbol,
            if ord.reduce_only { "reduceOnly" } else { "open" },
            ord.reason
        ),
        status,
        notional_usd: (ord.filled_qty * ord.avg_fill_price).round_dp(4),
        realized_pnl_usd: Decimal::ZERO,
        total_fees_usd: ord.fee_usd,
        leg_results: vec![leg],
        rollback_results: Vec::new(),
        total_latency_us: 0,
        timestamp_ms: ord.timestamp_ms,
        notes: ord.error.clone().unwrap_or_else(|| ord.reason.clone()),
    }
}

fn build_kline_candidate_snapshot(ledger: &KlineTrialLedgerState) -> Option<ArbitrageOpportunity> {
    let symbol = ledger.symbols.first()?;
    let ref_px = ledger
        .positions
        .first()
        .map(|p| p.last_price)
        .filter(|p| *p > Decimal::ZERO)
        .unwrap_or(Decimal::ONE);
    let opp_id = deterministic_kline_uuid(
        "signal",
        &ledger.strategy_id,
        &ledger.last_evaluated_bar_close_ms.to_string(),
    );
    Some(ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: opp_id,
        strategy: StrategyKind::Dislocation,
        algorithm: arb_types::AlgorithmId::DislocationWickSniper,
        route_key: format!(
            "kline:{}:{}:{}",
            ledger.venue.as_str(),
            ledger.timeframe.as_str(),
            symbol
        ),
        summary: format!(
            "{} · {}",
            ledger.param_summary_zh, ledger.latest_indicator_summary
        ),
        raw_spread_bps: Decimal::ZERO,
        estimated_cost_bps: ledger.taker_fee_bps,
        factor_score_bps: Decimal::ZERO,
        notional_usd: ledger.initial_capital_usd,
        edge_estimate: None,
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ledger.venue,
            symbol: symbol.clone(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: ref_px,
            quantity: Decimal::ZERO,
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: ledger.last_synced_at_ms.max(ledger.deployed_at_ms),
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    })
}

/// 组装 K 线策略的运行回报列表（倒序排列）。
pub fn build_kline_executions(ledger: &KlineTrialLedgerState) -> Vec<ExecutionReport> {
    let mut execs: Vec<ExecutionReport> = ledger
        .recent_trades
        .iter()
        .map(|tr| build_trade_execution_report(ledger, tr))
        .collect();
    if ledger.execution_mode == KlineExecutionMode::Live {
        for ord in &ledger.recent_live_orders {
            if ord.filled_qty > Decimal::ZERO || ord.certainty != "confirmed" {
                execs.push(build_live_order_execution_report(ledger, ord));
            }
        }
    }
    execs.sort_by(|a, b| b.timestamp_ms.cmp(&a.timestamp_ms));
    execs
}

fn resolve_kline_status(
    ledger: &KlineTrialLedgerState,
    risk_snap: &RiskStatusSnapshot,
) -> (&'static str, &'static str, &'static str, Option<String>, Option<String>, Option<String>, Option<String>) {
    let venue_isolated = risk_snap.isolated_venues.contains(&ledger.venue);
    if ledger.ambiguous_quarantined {
        return (
            "risk_suspended",
            "未知单隔离",
            "Quarantined",
            Some(ledger.last_live_error.clone().unwrap_or_else(|| "存在超时未决实盘订单，已隔离等待核对".to_string())),
            Some("Ambiguous live order quarantined pending venue reconciliation".to_string()),
            Some("核对交易所真实仓位与订单后，在详情页点击「重置熔断/隔离并启用」".to_string()),
            Some("Verify venue orders/positions, then reset quarantine in Strategy Detail".to_string()),
        );
    }
    if ledger.circuit_broken {
        return (
            "loss_tripped",
            "回撤熔断",
            "Drawdown Tripped",
            Some(ledger.circuit_break_reason.clone().unwrap_or_else(|| {
                format!("回撤触达 {:.2}% 熔断线", ledger.max_drawdown_circuit_breaker_pct)
            })),
            Some(format!("Drawdown hit {:.2}% circuit breaker", ledger.max_drawdown_circuit_breaker_pct)),
            Some("确认风险可控后在详情页点击「重置熔断/隔离并启用」".to_string()),
            Some("Reset circuit breaker in Strategy Detail when ready".to_string()),
        );
    }
    if !ledger.enabled {
        return (
            "paused",
            "已停用",
            "Stopped",
            Some(ledger.latest_indicator_summary.clone()),
            Some(ledger.latest_indicator_summary.clone()),
            None,
            None,
        );
    }
    if ledger.execution_mode == KlineExecutionMode::Live && (risk_snap.circuit_breaker_active || venue_isolated) {
        let reason = if risk_snap.circuit_breaker_active {
            "全局紧急熔断生效中，已阻断 K 线实盘新开仓"
        } else {
            "目标交易所处于隔离状态，已阻断 K 线实盘新开仓"
        };
        return (
            "risk_suspended",
            "风控暂停",
            "Risk Suspended",
            Some(reason.to_string()),
            Some("Blocked by global circuit breaker or isolated venue".to_string()),
            Some("前往全局交易状态或风控隔离页检查并解除".to_string()),
            Some("Inspect Global Status or Risk Isolation page".to_string()),
        );
    }
    if ledger.pause_new_orders {
        return (
            "running_guarded",
            "只平不开",
            "Close-Only",
            Some("仅维持止盈/止损/信号平仓，不新开仓".to_string()),
            Some("Close-only draining mode active".to_string()),
            Some("点击「恢复开新单」重新允许收盘信号开仓".to_string()),
            Some("Click Resume New Orders to re-enable entries".to_string()),
        );
    }
    if ledger.execution_mode == KlineExecutionMode::Paper {
        return (
            "running",
            "模拟运行",
            "Paper Running",
            Some(ledger.latest_indicator_summary.clone()),
            Some(ledger.latest_indicator_summary.clone()),
            None,
            None,
        );
    }
    (
        "running",
        "运行中",
        "Running",
        Some(ledger.latest_indicator_summary.clone()),
        Some(ledger.latest_indicator_summary.clone()),
        None,
        None,
    )
}

/// 将单条 K 线账本投影为统一 `InstanceLiveMonitorView`。
pub fn project_kline_to_monitor_view(
    ledger: &KlineTrialLedgerState,
    risk_snap: &RiskStatusSnapshot,
) -> InstanceLiveMonitorView {
    let stage = resolve_kline_stage(ledger);
    let execs = build_kline_executions(ledger);
    let recent_candidates: Vec<ArbitrageOpportunity> =
        build_kline_candidate_snapshot(ledger).into_iter().collect();
    let losses = ledger.trades_count.saturating_sub(ledger.winning_trades_count);
    let win_rate_pct = (ledger.trades_count > 0).then(|| {
        (Decimal::from(ledger.winning_trades_count) * dec!(100) / Decimal::from(ledger.trades_count))
            .round_dp(1)
    });
    let net_pnl = ledger.net_realized_pnl_usd();
    let max_loss = (ledger.initial_capital_usd * ledger.max_drawdown_circuit_breaker_pct / dec!(100))
        .round_dp(2);
    let tracked_loss = (ledger.peak_equity_usd - ledger.equity_usd).max(Decimal::ZERO).round_dp(4);
    let last_exec_ms = execs.first().map(|e| e.timestamp_ms);
    let (status_code, label_zh, label_en, reason_zh, reason_en, res_zh, res_en) =
        resolve_kline_status(ledger, risk_snap);
    let mut isolated = Vec::new();
    if risk_snap.isolated_venues.contains(&ledger.venue) {
        isolated.push(ledger.venue);
    }

    InstanceLiveMonitorView {
        instance_id: ledger.strategy_id.clone(),
        name: ledger.display_name(),
        archetype: map_family_to_archetype(ledger.family),
        stage,
        enabled: ledger.enabled,
        assigned_node_id: Some(KLINE_NODE_ID.to_string()),
        assigned_region: Some("ap-southeast-1".to_string()),
        node_online: true,
        bound_exchanges: vec![ledger.venue],
        venue_rtts_ms: Vec::new(),
        symbols: ledger.symbols.clone(),
        symbols_count: ledger.symbols.len(),
        uses_spot: false,
        uses_perp: true,
        allocated_capital_usd: ledger.initial_capital_usd,
        order_notional_usd: ledger.initial_capital_usd,
        min_net_spread_bps: Decimal::ZERO,
        candidates_scanned_count: if ledger.last_evaluated_bar_close_ms > 0 { 1 } else { 0 },
        qualified_triggers_count: ledger.trades_count,
        best_candidate_edge_bps: None,
        best_candidate_symbol: ledger.symbols.first().cloned(),
        last_candidate_edge_bps: None,
        last_candidate_symbol: ledger.symbols.first().cloned(),
        last_candidate_route: Some(format!(
            "kline:{}:{}",
            ledger.venue.as_str(),
            ledger.timeframe.as_str()
        )),
        last_candidate_at_ms: (ledger.last_evaluated_bar_close_ms > 0)
            .then_some(ledger.last_evaluated_bar_close_ms),
        trades_count: ledger.trades_count,
        filled_trades_count: ledger.trades_count,
        rolled_back_trades_count: 0,
        rejected_trades_count: 0,
        closed_trades_count: ledger.trades_count,
        winning_trades_count: ledger.winning_trades_count,
        losing_trades_count: losses,
        win_rate_pct,
        profit_factor: None,
        closed_pnl_usd: net_pnl,
        closed_gross_pnl_usd: ledger.realized_pnl_usd.round_dp(4),
        realized_pnl_usd: net_pnl,
        cumulative_fees_usd: ledger.fees_paid_usd.round_dp(4),
        fee_pnl_usd: -ledger.fees_paid_usd.round_dp(4),
        open_positions_count: ledger.positions.len(),
        unrealized_pnl_usd: ledger.unrealized_pnl_usd.round_dp(4),
        max_loss_usd: max_loss,
        loss_protection_action: LossProtectionAction::StopAndUnwind,
        current_tracked_loss_usd: tracked_loss,
        loss_guard_tripped: ledger.circuit_broken || ledger.ambiguous_quarantined,
        loss_guard_reason: ledger
            .circuit_break_reason
            .clone()
            .or_else(|| ledger.last_live_error.clone()),
        target_leverage: Decimal::ONE,
        pause_new_orders: ledger.pause_new_orders,
        pause_new_orders_cause: ledger
            .pause_new_orders
            .then_some(PauseNewOrdersCause::OperatorManual),
        status_code: status_code.to_string(),
        status_label_zh: label_zh.to_string(),
        status_label_en: label_en.to_string(),
        status_reason_zh: reason_zh,
        status_reason_en: reason_en,
        status_resolution_zh: res_zh,
        status_resolution_en: res_en,
        isolated_bound_exchanges: isolated,
        last_gate_notice: None,
        last_execution_at_ms: last_exec_ms,
        recent_candidates,
        recent_executions: execs,
        kline_profile: Some(build_kline_profile(ledger)),
    }
}

fn kline_position_to_json(ledger: &KlineTrialLedgerState, pos: &arb_strategy::screening_lab::TrialVirtualPosition) -> Value {
    let dir = if pos.direction > 0 { "LONG" } else { "SHORT" };
    json!({
        "uid": format!("kline-{}-{}", ledger.strategy_id, pos.symbol),
        "account_id": ledger.account_id.clone().unwrap_or_else(|| "paper-sim".to_string()),
        "exchange": ledger.venue,
        "symbol": pos.symbol,
        "instrument": "perp",
        "direction": dir,
        "quantity": pos.quantity,
        "notional_usd": pos.notional_usd,
        "entry_price": pos.entry_price,
        "mark_price": pos.last_price,
        "liquidation_price": Value::Null,
        "unrealized_pnl_usd": pos.unrealized_pnl_usd,
        "cumulative_funding_usd": ledger.funding_net_usd,
        "leverage": "1",
        "margin_mode": if ledger.execution_mode == KlineExecutionMode::Live { "live" } else { "paper" },
        "updated_at_ms": ledger.last_synced_at_ms,
        "strategy_ids": [ledger.strategy_id],
    })
}

fn kline_trade_to_history_json(ledger: &KlineTrialLedgerState, tr: &TrialTradeRecord) -> Value {
    let dir = if tr.direction > 0 { "LONG" } else { "SHORT" };
    json!({
        "uid": format!("kline-hist-{}-{}", ledger.strategy_id, tr.trade_id),
        "kind": "perp",
        "exchange": ledger.venue,
        "symbol": tr.symbol,
        "instrument": "perp",
        "direction": dir,
        "closed_qty": tr.quantity,
        "notional_usd": tr.notional_usd,
        "entry_price": tr.entry_price,
        "exit_price": tr.exit_price,
        "realized_pnl_usd": tr.net_pnl_usd,
        "funding_usd": "0",
        "cumulative_funding_usd": "0",
        "close_reason": tr.exit_reason,
        "opened_at_ms": tr.opened_at_ms,
        "closed_at_ms": tr.closed_at_ms,
        "strategy_ids": [ledger.strategy_id],
    })
}

fn kline_live_order_to_json(ledger: &KlineTrialLedgerState, ord: &KlineLiveOrderRecord) -> Value {
    let status = match ord.certainty.as_str() {
        "confirmed" if ord.filled_qty > Decimal::ZERO => "FILLED",
        "ambiguous_timeout" => "AMBIGUOUS",
        _ => "REJECTED",
    };
    let oid = ord
        .exchange_order_id
        .clone()
        .unwrap_or_else(|| ord.client_order_id.clone());
    json!({
        "uid": format!("kline-ord-{}-{}", ledger.strategy_id, ord.client_order_id),
        "exchange": ledger.venue,
        "symbol": ord.symbol,
        "instrument": "perp",
        "order_id": oid,
        "side": ord.side,
        "order_type": if ord.reduce_only { "MARKET_REDUCE_ONLY" } else { "MARKET" },
        "status": status,
        "price": ord.avg_fill_price,
        "avg_fill_price": ord.avg_fill_price,
        "orig_qty": ord.requested_qty,
        "executed_qty": ord.filled_qty,
        "notional_usd": (ord.filled_qty * ord.avg_fill_price).round_dp(4),
        "reduce_only": ord.reduce_only,
        "created_at_ms": ord.timestamp_ms,
        "updated_at_ms": ord.timestamp_ms,
        "strategy_ids": [ledger.strategy_id],
    })
}

fn kline_trade_to_fill_json(ledger: &KlineTrialLedgerState, tr: &TrialTradeRecord) -> Value {
    let side = if tr.direction > 0 { "sell" } else { "buy" };
    json!({
        "uid": format!("kline-tr-{}-{}", ledger.strategy_id, tr.trade_id),
        "exchange": ledger.venue,
        "symbol": tr.symbol,
        "instrument": "perp",
        "trade_id": tr.trade_id,
        "order_id": tr.exchange_order_id.clone().unwrap_or_default(),
        "side": side,
        "role": "taker",
        "price": tr.exit_price,
        "qty": tr.quantity,
        "quote_qty_usd": tr.notional_usd,
        "fee": tr.fee_usd,
        "fee_asset": "USDT",
        "realized_pnl_usd": tr.net_pnl_usd,
        "timestamp_ms": tr.closed_at_ms,
        "strategy_ids": [ledger.strategy_id],
    })
}

impl KlineTrialCoordinator {
    /// 投影全部 K 线账本为统一 `StrategyInstance` 列表。
    pub fn project_instances(&self) -> Vec<StrategyInstance> {
        self.list_all_ledgers()
            .into_iter()
            .map(|l| project_kline_to_instance(&l))
            .collect()
    }

    /// 投影 K 线账本为统一 `InstanceLiveMonitorView` 列表（`live_only = true` 仅含实盘策略）。
    pub fn project_live_monitor_views(
        &self,
        risk_snap: &RiskStatusSnapshot,
        live_only: bool,
    ) -> Vec<InstanceLiveMonitorView> {
        self.list_all_ledgers()
            .into_iter()
            .filter(|l| !live_only || l.execution_mode == KlineExecutionMode::Live)
            .map(|l| project_kline_to_monitor_view(&l, risk_snap))
            .collect()
    }

    /// 收集全部已部署实盘 K 线策略的近期执行回报（按时间倒序截断）。
    pub fn collect_live_execution_reports(&self, cap: usize) -> Vec<ExecutionReport> {
        let mut out = Vec::new();
        for l in self.list_live_ledgers() {
            out.extend(build_kline_executions(&l));
        }
        out.sort_by(|a, b| b.timestamp_ms.cmp(&a.timestamp_ms));
        out.truncate(cap);
        out
    }

    /// 向统一 `strategy-records` 载荷追加实盘 K 线策略的平仓历史、委托与成交（按既有实盘订单号去重）。
    ///
    /// 当前持仓一律以交易所权威 `exchange_ledger` 为唯一事实源；模拟试跑（Paper）账本及其虚拟持仓、
    /// 虚拟成交绝不混入实盘监控交易明细，仅在各模拟策略自身的详情页内展示。
    pub fn collect_records_supplement(
        &self,
        existing_order_ids: &HashSet<String>,
        limit: usize,
    ) -> (Vec<Value>, Vec<Value>, Vec<Value>, Vec<Value>) {
        let positions = Vec::new();
        let mut history = Vec::new();
        let mut orders = Vec::new();
        let mut trades = Vec::new();
        for ledger in self.list_live_ledgers() {
            for tr in &ledger.recent_trades {
                history.push(kline_trade_to_history_json(&ledger, tr));
                let already_real = tr
                    .exchange_order_id
                    .as_deref()
                    .is_some_and(|oid| !oid.is_empty() && existing_order_ids.contains(oid));
                if !already_real {
                    trades.push(kline_trade_to_fill_json(&ledger, tr));
                }
            }
            for ord in &ledger.recent_live_orders {
                let already_real = ord
                    .exchange_order_id
                    .as_deref()
                    .is_some_and(|oid| !oid.is_empty() && existing_order_ids.contains(oid));
                if !already_real {
                    orders.push(kline_live_order_to_json(&ledger, ord));
                }
            }
        }
        history.truncate(limit);
        orders.truncate(limit);
        trades.truncate(limit);
        (positions, history, orders, trades)
    }
}

impl ArbitrageEngine {
    /// 返回合并套利/微观量化实例与全部 K 线信号策略（实盘 + 模拟试跑）的统一策略列表。
    pub fn unified_instances(&self) -> Vec<StrategyInstance> {
        let mut out = self.rule_engine.list_instances();
        out.extend(self.kline_trials.project_instances());
        out
    }

    /// 返回合并后的统一运行实况视图列表（`live_only = true` 仅含实盘阶段实例）。
    pub fn unified_live_monitor_views(
        &self,
        fleet_snap: &FleetClusterSnapshot,
        pool_conflicts: &[crate::fleet::StrategyPoolConflict],
        live_only: bool,
    ) -> Vec<InstanceLiveMonitorView> {
        let mut views = self
            .rule_engine
            .build_live_monitor_views(&self.account_registry, fleet_snap, live_only);
        for lv in &mut views {
            if let Some(inst) = self.rule_engine.get_instance(&lv.instance_id) {
                self.enrich_instance_monitor_view(&inst, lv, pool_conflicts);
            } else {
                self.enrich_instance_live_status(lv, pool_conflicts);
            }
        }
        let risk_snap = self.risk_engine.status_snapshot_with_store(Some(&self.store));
        views.extend(self.kline_trials.project_live_monitor_views(&risk_snap, live_only));
        views
    }

    /// 组装单条 K 线信号策略的完整 `/api/admin/instances/:id/runtime` 详情响应。
    pub fn assemble_kline_instance_detail_response(&self, instance_id: &str) -> Option<Value> {
        let ledger = self.kline_trials.get_ledger(instance_id)?;
        let risk_snap = self.risk_engine.status_snapshot_with_store(Some(&self.store));
        let inst = project_kline_to_instance(&ledger);
        let detail = project_kline_to_monitor_view(&ledger, &risk_snap);
        let ledger_snap = self.exchange_ledger.snapshot(
            crate::execution::exchange_ledger::WS_LEDGER_ORDERS_CAP,
            crate::execution::exchange_ledger::WS_LEDGER_TRADES_CAP,
        );
        // 实盘 K 线策略的持仓以交易所权威账本为准；模拟试跑策略仅在自身详情页展示虚拟持仓。
        let open_perp_positions: Vec<Value> = if ledger.execution_mode == KlineExecutionMode::Live {
            ledger_snap
                .positions
                .iter()
                .filter(|p| {
                    p.exchange == ledger.venue
                        && p.instrument == InstrumentType::Perp
                        && ledger.account_id.as_deref().is_some_and(|aid| aid == p.account_id)
                        && ledger.symbols.iter().any(|s| s.eq_ignore_ascii_case(&p.symbol))
                })
                .map(|p| {
                    let mut row = json!(p);
                    row["strategy_ids"] = json!([ledger.strategy_id]);
                    row
                })
                .collect()
        } else {
            ledger
                .positions
                .iter()
                .map(|p| kline_position_to_json(&ledger, p))
                .collect()
        };
        let position_history: Vec<Value> = ledger
            .recent_trades
            .iter()
            .rev()
            .map(|tr| kline_trade_to_history_json(&ledger, tr))
            .collect();
        let order_history: Vec<Value> = ledger
            .recent_live_orders
            .iter()
            .rev()
            .map(|ord| kline_live_order_to_json(&ledger, ord))
            .collect();
        let trade_history: Vec<Value> = ledger
            .recent_trades
            .iter()
            .rev()
            .map(|tr| kline_trade_to_fill_json(&ledger, tr))
            .collect();
        let executions = build_kline_executions(&ledger);

        Some(json!({
            "ok": true,
            "instance": inst,
            "instances": self.unified_instances(),
            "pool_conflicts": self.fleet.strategy_pool_conflicts(self),
            "account_pool_usage": self.fleet.account_pool_usage(self),
            "detail": detail,
            "strategy_ledger": {
                "uses_spot": false,
                "uses_perp": true,
                "open_hedged_positions": [],
                "open_perp_positions": open_perp_positions,
                "position_history": position_history,
                "spot_balances": [],
                "order_history": order_history,
                "trade_history": trade_history,
                "executions": executions,
            },
            "wallets": self.portfolio.snapshot_wallets(&self.store),
            "positions": self.position_mgr.all_positions(),
            "exchange_ledger": ledger_snap,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ExchangeId;
    use arb_strategy::screening_lab::{
        KlineStrategyCandidate, KlineTimeframe, StrategyParamSpec,
    };

    fn sample_candidate(id: &str) -> KlineStrategyCandidate {
        KlineStrategyCandidate {
            strategy_id: id.to_string(),
            title_zh: "BTC 4h 信号一".to_string(),
            family: LabStrategyFamily::Signal1OscillationLadder,
            symbols: vec!["BTC/USDT".to_string()],
            timeframe: KlineTimeframe::H4,
            params: StrategyParamSpec::Signal1OscillationLadder {
                bb_period: 20,
                bb_std: 2.0,
                oversold: 20.0,
                overbought: 80.0,
                touch_lookback: 3,
                adx_max: 25.0,
                tp_mode: arb_strategy::screening_lab::Signal1TpMode::Mid,
                sl_atr: dec!(1.5),
                ladder_rungs: 1,
                ladder_step_atr: dec!(0.5),
            },
        }
    }

    #[test]
    fn paper_trial_keeps_top_level_pnl_zero_while_carrying_sim_metrics() {
        let mut ledger = KlineTrialLedgerState::new_paper_ledger(
            sample_candidate("BTC_4h_sig1_138"),
            "passed_6_gates",
            ExchangeId::Binance,
            1_700_000_000_000,
        );
        ledger.realized_pnl_usd = dec!(12.50);
        ledger.fees_paid_usd = dec!(0.50);
        ledger.trades_count = 4;
        ledger.recompute_equity_and_drawdown();

        let inst = project_kline_to_instance(&ledger);
        assert_eq!(inst.stage, InstanceLifecycleStage::ShadowPaper);
        assert_eq!(inst.realized_pnl_usd, Decimal::ZERO);
        assert_eq!(inst.trades_count, 0);
        assert_eq!(inst.shadow_signals_count, 4);
        assert!(!inst.archetype.uses_spot());
        assert!(inst.archetype.uses_perp());

        let profile = inst.kline_profile.expect("kline_profile must exist");
        assert_eq!(profile.execution_mode, "paper");
        assert_eq!(profile.net_pnl_usd, dec!(12.00));
        assert_eq!(profile.ledger_trades_count, 4);
    }

    #[test]
    fn live_kline_projects_real_pnl_and_desk_scrubs_account_id() {
        let mut ledger = KlineTrialLedgerState::new_live_ledger(
            sample_candidate("BTC_4h_sig1_138"),
            ExchangeId::Binance,
            "binance-secret-acc".to_string(),
            "Binance Main".to_string(),
            dec!(100),
            dec!(15),
            dec!(4.5),
            true,
            1_700_000_000_000,
        );
        ledger.realized_pnl_usd = dec!(5.00);
        ledger.fees_paid_usd = dec!(0.20);
        ledger.funding_net_usd = dec!(0.10);
        ledger.trades_count = 2;
        ledger.winning_trades_count = 1;
        ledger.recompute_equity_and_drawdown();

        let inst = project_kline_to_instance(&ledger);
        assert_eq!(inst.stage, InstanceLifecycleStage::CanaryLive);
        assert_eq!(inst.realized_pnl_usd, dec!(4.90));
        assert_eq!(inst.trades_count, 2);

        let desk_inst = crate::web::desk_read_model::DeskPublicStrategyInstance::from(&inst);
        assert!(!desk_inst.instance_id.contains("binance-secret-acc"));
        assert!(desk_inst.instance_id.starts_with("kl-"));
        let desk_profile = desk_inst.kline_profile.expect("desk profile");
        assert!(desk_profile.account_label.is_none());
        assert!(desk_profile.candidate.is_none());
    }

    #[test]
    fn paper_trials_never_leak_into_live_records_supplement() {
        use arb_strategy::screening_lab::TrialVirtualPosition;

        let mut paper = KlineTrialLedgerState::new_paper_ledger(
            sample_candidate("BTC_4h_sig1_paper"),
            "passed_6_gates",
            ExchangeId::Binance,
            1_700_000_000_000,
        );
        paper.positions.push(TrialVirtualPosition {
            symbol: "BTC/USDT".to_string(),
            direction: 1,
            quantity: dec!(0.002),
            entry_price: dec!(50000),
            last_price: dec!(50500),
            notional_usd: dec!(100),
            stop_price: Some(dec!(48000)),
            take_profit_price: Some(dec!(52000)),
            trailing_atr_mult: None,
            entry_atr: dec!(500),
            peak_fav_price: dec!(50500),
            opened_at_ms: 1_700_000_000_000,
            opened_bar_close_ms: 1_700_000_000_000,
            ladder_filled_rungs: 1,
            unrealized_pnl_usd: dec!(1),
        });
        paper.recent_trades.push(TrialTradeRecord {
            trade_id: "paper-tr-1".to_string(),
            symbol: "BTC/USDT".to_string(),
            direction: 1,
            entry_price: dec!(50000),
            exit_price: dec!(50500),
            quantity: dec!(0.002),
            notional_usd: dec!(101),
            gross_pnl_usd: dec!(1),
            fee_usd: dec!(0.09),
            net_pnl_usd: dec!(0.91),
            opened_at_ms: 1_700_000_000_000,
            closed_at_ms: 1_700_000_100_000,
            exit_reason: "tp".to_string(),
            exchange_order_id: None,
        });

        let db = crate::persistence::RelationalStore::default();
        let _ = db.upsert_kline_trial_ledger(&paper);
        let coord = KlineTrialCoordinator::new(db, None);

        let (positions, history, orders, trades) =
            coord.collect_records_supplement(&HashSet::new(), 100);
        assert!(positions.is_empty(), "paper positions must never leak into strategy-records");
        assert!(history.is_empty(), "paper history must never leak into strategy-records");
        assert!(orders.is_empty(), "paper orders must never leak into strategy-records");
        assert!(trades.is_empty(), "paper trades must never leak into strategy-records");

        let risk_snap = RiskStatusSnapshot {
            circuit_breaker_active: false,
            circuit_breaker_reason: None,
            consecutive_failures: 0,
            max_consecutive_failures: 5,
            max_order_notional_usd: dec!(1000),
            max_total_exposure_usd: dec!(10000),
            max_book_staleness_ms: 5000,
            cooldown_ms_per_route: 1000,
            simulated_leg_failure_rate: 0.0,
            master_ceiling: Default::default(),
            isolated_venues: Vec::new(),
            stablecoin_peg_healthy: true,
            usdc_usdt_peg: dec!(1),
            fdusd_usdt_peg: dec!(1),
            current_volatility_bps_per_sec: Decimal::ZERO,
            total_rejected_count: 0,
            recent_rejections: Vec::new(),
        };
        assert!(
            coord.project_live_monitor_views(&risk_snap, true).is_empty(),
            "live_only=true monitor views must exclude paper trials"
        );
    }
}
