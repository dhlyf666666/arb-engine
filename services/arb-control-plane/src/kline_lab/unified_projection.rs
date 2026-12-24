//! 将 K 线信号策略账本（模拟试跑与实盘）统一投影为 ArbitrageOS 标准 `StrategyInstance`、
//! `InstanceLiveMonitorView` 与策略明细记录，实现零孤岛原生菜单融合。

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use uuid::Uuid;

use arb_strategy::screening_lab::{
    KlineExecutionMode, KlineTrialLedgerState, LabStrategyFamily, TrialTradeRecord,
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
    ArbitrageOpportunity, ExchangeId, ExecutionReport, ExecutionRole, ExecutionStatus,
    FleetClusterSnapshot, InstrumentType, LegExecutionResult, OpportunityIntentKind,
    OrderDeliveryCertainty, PlannedLeg, Side, StrategyKind,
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

/// 解析 K 线账本在统一策略体系中的生命周期阶段（历史实盘旁路账本一律降级为只读归档，绝不混入活跃实盘阶段）。
pub fn resolve_kline_stage(_ledger: &KlineTrialLedgerState) -> InstanceLifecycleStage {
    InstanceLifecycleStage::ShadowPaper
}

/// 格式化当前在途虚拟/归档持仓的中英文摘要；无持仓时返回 `(None, None)`。
fn format_open_positions_summary(ledger: &KlineTrialLedgerState) -> (Option<String>, Option<String>) {
    if ledger.positions.is_empty() {
        return (None, None);
    }
    let mut zh_parts = Vec::with_capacity(ledger.positions.len());
    let mut en_parts = Vec::with_capacity(ledger.positions.len());
    for pos in &ledger.positions {
        let short_sym = pos.symbol.split('/').next().unwrap_or(pos.symbol.as_str());
        let (dir_zh, dir_en) = if pos.direction > 0 { ("多", "LONG") } else { ("空", "SHORT") };
        let notional = pos.notional_usd.round_dp(0);
        let entry = pos.entry_price.round_dp(2);
        zh_parts.push(format!("虚拟持{dir_zh} {short_sym} ${notional} @ {entry:.2}"));
        en_parts.push(format!("Paper {dir_en} {short_sym} ${notional} @ {entry:.2}"));
    }
    (Some(zh_parts.join(" · ")), Some(en_parts.join(" · ")))
}

/// 从 K 线账本构造统一的附加档案（携带原始参数、总净盈亏口径与在途持仓摘要）。
pub fn build_kline_profile(ledger: &KlineTrialLedgerState) -> KlineInstanceProfile {
    let exec_mode = match ledger.execution_mode {
        KlineExecutionMode::Live => "live",
        KlineExecutionMode::Paper => "paper",
    };
    let (open_position_summary_zh, open_position_summary_en) = format_open_positions_summary(ledger);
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
        unrealized_pnl_usd: ledger.unrealized_pnl_usd.round_dp(4),
        total_net_pnl_usd: (ledger.equity_usd - ledger.initial_capital_usd).round_dp(4),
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
        open_position_summary_zh,
        open_position_summary_en,
        source_paper_strategy_id: None,
        promoted_live_instance_id: None,
        candidate: Some(ledger.candidate.clone()),
    }
}

/// 将单条 K 线账本投影为统一 `StrategyInstance`；顶层一律保持 `ShadowPaper` 且 `realized_pnl_usd = 0`，
/// 确保历史旧 K 线账本与模拟盘绝不污染实盘资金总览与权威运行列表。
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
        enabled: if is_live { false } else { ledger.enabled },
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
        realized_pnl_usd: Decimal::ZERO,
        trades_count: 0,
        shadow_signals_count: if is_live { 0 } else { ledger.trades_count },
        alpha_decay_50ms_survival_pct: Decimal::ZERO,
        max_loss_usd: max_loss,
        loss_protection_action: LossProtectionAction::StopAndUnwind,
        loss_guard_baseline_pnl_usd: Decimal::ZERO,
        loss_guard_tripped: ledger.circuit_broken || ledger.ambiguous_quarantined,
        loss_guard_reason: guard_reason,
        loss_guard_tripped_at_ms: ledger.circuit_broken_at_ms,
        target_leverage: Decimal::ONE,
        pause_new_orders: if is_live { true } else { ledger.pause_new_orders },
        pause_new_orders_cause: (is_live || ledger.pause_new_orders)
            .then_some(PauseNewOrdersCause::OperatorManual),
        activated_at_ms: ledger.deployed_at_ms,
        version: 1,
        consecutive_losing_trades: 0,
        max_consecutive_losing_trades: 0,
        peak_realized_pnl_usd: Decimal::ZERO,
        max_drawdown_demotion_pct: ledger.max_drawdown_circuit_breaker_pct,
        approved_model_hash: None,
        approved_cost_model_version: None,
        validation_report_id: None,
        model_expires_at_ms: None,
        kline_live_seal: None,
        kline_profile: Some(build_kline_profile(ledger)),
        params: serde_json::Value::Null,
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

/// 按平仓记录实际成交费率反推对应开仓腿手续费，保留历史不同费率档位（如旧版 4.5 bps）的精确口径。
fn infer_closed_trade_entry_fee_usd(ledger: &KlineTrialLedgerState, tr: &TrialTradeRecord) -> Decimal {
    let exit_notional = tr.exit_price * tr.quantity;
    let entry_notional = tr.entry_price * tr.quantity;
    if exit_notional > Decimal::ZERO && tr.fee_usd > Decimal::ZERO {
        return ((entry_notional * tr.fee_usd) / exit_notional).round_dp(8);
    }
    (entry_notional * ledger.taker_fee_bps / dec!(10_000)).round_dp(8)
}

/// 为当前在途持仓分配精确开仓手续费；若近期已平仓记录覆盖全部历史平仓笔数，则以账本残差守恒分配。
fn resolve_open_position_entry_fees_usd(ledger: &KlineTrialLedgerState) -> Vec<Decimal> {
    if ledger.positions.is_empty() {
        return Vec::new();
    }
    let default_fees: Vec<Decimal> = ledger
        .positions
        .iter()
        .map(|p| (p.entry_price * p.quantity * ledger.taker_fee_bps / dec!(10_000)).round_dp(8))
        .collect();
    if ledger.recent_trades.len() as u64 != ledger.trades_count {
        return default_fees;
    }
    let closed_fees: Decimal = ledger
        .recent_trades
        .iter()
        .map(|tr| infer_closed_trade_entry_fee_usd(ledger, tr) + tr.fee_usd)
        .fold(Decimal::ZERO, |acc, v| acc + v);
    let residual = ledger.fees_paid_usd - closed_fees;
    if residual < Decimal::ZERO {
        return default_fees;
    }
    if ledger.positions.len() == 1 {
        return vec![residual.round_dp(8)];
    }
    let total_notional: Decimal = ledger
        .positions
        .iter()
        .map(|p| p.notional_usd.max(Decimal::ZERO))
        .fold(Decimal::ZERO, |acc, v| acc + v);
    if total_notional <= Decimal::ZERO {
        return default_fees;
    }
    let mut allocated = Decimal::ZERO;
    let mut out = Vec::with_capacity(ledger.positions.len());
    let last_idx = ledger.positions.len() - 1;
    for (idx, p) in ledger.positions.iter().enumerate() {
        if idx == last_idx {
            out.push((residual - allocated).max(Decimal::ZERO).round_dp(8));
        } else {
            let share = (residual * p.notional_usd.max(Decimal::ZERO) / total_notional).round_dp(8);
            allocated += share;
            out.push(share);
        }
    }
    out
}

fn build_trade_execution_report(
    ledger: &KlineTrialLedgerState,
    tr: &TrialTradeRecord,
) -> ExecutionReport {
    let exec_id = deterministic_kline_uuid("trade", &ledger.strategy_id, &tr.trade_id);
    let close_side = if tr.direction > 0 { Side::Sell } else { Side::Buy };
    let exit_notional = (tr.exit_price * tr.quantity).round_dp(4);
    let leg = LegExecutionResult {
        leg_index: 0,
        client_order_id: String::new(),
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
        notional_usd: exit_notional,
        realized_pnl_usd: tr.net_pnl_usd,
        total_fees_usd: tr.fee_usd,
        leg_results: vec![leg],
        rollback_results: Vec::new(),
        total_latency_us: 0,
        timestamp_ms: tr.closed_at_ms,
        notes: ledger.param_summary_zh.clone(),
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

fn build_open_position_entry_execution_report(
    ledger: &KlineTrialLedgerState,
    pos: &arb_strategy::screening_lab::TrialVirtualPosition,
    entry_fee_usd: Decimal,
) -> ExecutionReport {
    let exec_id = deterministic_kline_uuid(
        "pos-entry",
        &ledger.strategy_id,
        &format!("{}:{}", pos.symbol, pos.opened_at_ms),
    );
    let open_side = if pos.direction > 0 { Side::Buy } else { Side::Sell };
    let entry_notional = (pos.entry_price * pos.quantity).round_dp(4);
    let leg = LegExecutionResult {
        leg_index: 0,
        client_order_id: String::new(),
        exchange: ledger.venue,
        account_id: ledger.account_id.clone(),
        symbol: pos.symbol.clone(),
        instrument: InstrumentType::Perp,
        side: open_side,
        requested_qty: pos.quantity,
        filled_qty: pos.quantity,
        avg_fill_price: pos.entry_price,
        fee_usd: entry_fee_usd,
        fee_in_base_qty: Decimal::ZERO,
        authoritative_fee_usd: Some(entry_fee_usd),
        quote_to_usd_fx: Some(Decimal::ONE),
        success: true,
        is_rollback: false,
        exchange_order_id: None,
        certainty: OrderDeliveryCertainty::Confirmed,
        error: None,
        latency_us: 0,
        execution_microstructure: None,
    };
    let dir_zh = if pos.direction > 0 { "开多" } else { "开空" };
    ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: exec_id,
        execution_instance_id: Some(ledger.strategy_id.clone()),
        opportunity_id: exec_id,
        round_trip_id: exec_id,
        execution_role: ExecutionRole::Entry,
        cost_model_version: Some(format!("kline-{}", ledger.timeframe.as_str())),
        calibrated_ev_usd: None,
        strategy: StrategyKind::Dislocation,
        summary: format!(
            "[K线信号·{}] {} {} @ {} (持仓中)",
            ledger.family.label_zh(),
            dir_zh,
            pos.symbol,
            pos.entry_price
        ),
        status: ExecutionStatus::Filled,
        notional_usd: entry_notional,
        realized_pnl_usd: -entry_fee_usd,
        total_fees_usd: entry_fee_usd,
        leg_results: vec![leg],
        rollback_results: Vec::new(),
        total_latency_us: 0,
        timestamp_ms: pos.opened_at_ms,
        notes: ledger.param_summary_zh.clone(),
    }
}

fn build_trade_entry_execution_report(
    ledger: &KlineTrialLedgerState,
    tr: &TrialTradeRecord,
) -> ExecutionReport {
    let exec_id = deterministic_kline_uuid("trade-entry", &ledger.strategy_id, &tr.trade_id);
    let round_trip_id = deterministic_kline_uuid("trade", &ledger.strategy_id, &tr.trade_id);
    let open_side = if tr.direction > 0 { Side::Buy } else { Side::Sell };
    let entry_notional = (tr.entry_price * tr.quantity).round_dp(4);
    let entry_fee_usd = infer_closed_trade_entry_fee_usd(ledger, tr);
    let leg = LegExecutionResult {
        leg_index: 0,
        client_order_id: String::new(),
        exchange: ledger.venue,
        account_id: ledger.account_id.clone(),
        symbol: tr.symbol.clone(),
        instrument: InstrumentType::Perp,
        side: open_side,
        requested_qty: tr.quantity,
        filled_qty: tr.quantity,
        avg_fill_price: tr.entry_price,
        fee_usd: entry_fee_usd,
        fee_in_base_qty: Decimal::ZERO,
        authoritative_fee_usd: Some(entry_fee_usd),
        quote_to_usd_fx: Some(Decimal::ONE),
        success: true,
        is_rollback: false,
        exchange_order_id: None,
        certainty: OrderDeliveryCertainty::Confirmed,
        error: None,
        latency_us: 0,
        execution_microstructure: None,
    };
    let dir_zh = if tr.direction > 0 { "开多" } else { "开空" };
    ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: exec_id,
        execution_instance_id: Some(ledger.strategy_id.clone()),
        opportunity_id: exec_id,
        round_trip_id,
        execution_role: ExecutionRole::Entry,
        cost_model_version: Some(format!("kline-{}", ledger.timeframe.as_str())),
        calibrated_ev_usd: None,
        strategy: StrategyKind::Dislocation,
        summary: format!(
            "[K线信号·{}] {} {} @ {}",
            ledger.family.label_zh(),
            dir_zh,
            tr.symbol,
            tr.entry_price
        ),
        status: ExecutionStatus::Filled,
        notional_usd: entry_notional,
        realized_pnl_usd: -entry_fee_usd,
        total_fees_usd: entry_fee_usd,
        leg_results: vec![leg],
        rollback_results: Vec::new(),
        total_latency_us: 0,
        timestamp_ms: tr.opened_at_ms,
        notes: ledger.param_summary_zh.clone(),
    }
}

/// 组装 K 线模拟策略的运行回报列表（含当前在途开仓及历史平仓的开/平双腿，倒序排列且同时间戳平仓在开仓之上）；历史 `Live` 旧账本严禁伪造/混出 `ExecutionReport`。
pub fn build_kline_executions(ledger: &KlineTrialLedgerState) -> Vec<ExecutionReport> {
    if ledger.execution_mode == KlineExecutionMode::Live {
        return Vec::new();
    }
    let open_fees = resolve_open_position_entry_fees_usd(ledger);
    let mut execs: Vec<ExecutionReport> = Vec::with_capacity(
        ledger.positions.len() + ledger.recent_trades.len().saturating_mul(2),
    );
    for (idx, pos) in ledger.positions.iter().enumerate() {
        execs.push(build_open_position_entry_execution_report(ledger, pos, open_fees[idx]));
    }
    for tr in &ledger.recent_trades {
        execs.push(build_trade_entry_execution_report(ledger, tr));
        execs.push(build_trade_execution_report(ledger, tr));
    }
    execs.sort_by(|a, b| {
        b.timestamp_ms.cmp(&a.timestamp_ms).then_with(|| {
            let role_rank = |r: ExecutionRole| match r {
                ExecutionRole::Exit => 0u8,
                ExecutionRole::Rollback => 1u8,
                ExecutionRole::Atomic => 2u8,
                ExecutionRole::Entry => 3u8,
            };
            role_rank(a.execution_role).cmp(&role_rank(b.execution_role))
        })
    });
    execs
}

/// K 线策略实例运行状态码、中英文状态标签及中英文原因/修复指引七元组。
type KlineStatusResolution = (
    &'static str,
    &'static str,
    &'static str,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

fn resolve_kline_status(
    ledger: &KlineTrialLedgerState,
    risk_snap: &RiskStatusSnapshot,
) -> KlineStatusResolution {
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
    let open_fees_sum: Decimal = resolve_open_position_entry_fees_usd(ledger).into_iter().sum();
    let closed_net_pnl = if ledger.trades_count == 0 {
        Decimal::ZERO
    } else {
        (ledger.realized_pnl_usd - (ledger.fees_paid_usd - open_fees_sum).max(Decimal::ZERO)
            + ledger.funding_net_usd)
            .round_dp(4)
    };
    let max_loss = (ledger.initial_capital_usd * ledger.max_drawdown_circuit_breaker_pct / dec!(100))
        .round_dp(2);
    let tracked_loss = (ledger.peak_equity_usd - ledger.equity_usd).max(Decimal::ZERO).round_dp(4);
    let open_entry_fills: u64 = ledger
        .positions
        .iter()
        .map(|p| p.ladder_filled_rungs.max(1) as u64)
        .sum();
    let monitor_fills_count = if ledger.execution_mode == KlineExecutionMode::Paper {
        ledger.trades_count.saturating_mul(2).saturating_add(open_entry_fills)
    } else {
        ledger.trades_count
    };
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
        trades_count: monitor_fills_count,
        filled_trades_count: monitor_fills_count,
        rolled_back_trades_count: 0,
        rejected_trades_count: 0,
        closed_trades_count: ledger.trades_count,
        winning_trades_count: ledger.winning_trades_count,
        losing_trades_count: losses,
        win_rate_pct,
        profit_factor: None,
        closed_pnl_usd: closed_net_pnl,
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
    let entry_fee = infer_closed_trade_entry_fee_usd(ledger, tr);
    let round_trip_net_pnl = (tr.net_pnl_usd - entry_fee).round_dp(4);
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
        "realized_pnl_usd": round_trip_net_pnl,
        "funding_usd": "0",
        "cumulative_funding_usd": "0",
        "close_reason": tr.exit_reason,
        "opened_at_ms": tr.opened_at_ms,
        "closed_at_ms": tr.closed_at_ms,
        "strategy_ids": [ledger.strategy_id],
    })
}

fn kline_position_to_order_json(
    ledger: &KlineTrialLedgerState,
    pos: &arb_strategy::screening_lab::TrialVirtualPosition,
) -> Value {
    let side = if pos.direction > 0 { "buy" } else { "sell" };
    let oid = format!("paper-open-{}-{}-{}", ledger.strategy_id, pos.symbol, pos.opened_at_ms);
    let entry_notional = (pos.entry_price * pos.quantity).round_dp(4);
    json!({
        "uid": format!("kline-ord-open-{}-{}-{}", ledger.strategy_id, pos.symbol, pos.opened_at_ms),
        "exchange": ledger.venue,
        "account_id": ledger.account_id.clone().unwrap_or_else(|| "paper-sim".to_string()),
        "symbol": pos.symbol,
        "instrument": "perp",
        "order_id": oid,
        "client_order_id": oid,
        "side": side,
        "order_type": "market",
        "status": "filled",
        "price": pos.entry_price,
        "avg_fill_price": pos.entry_price,
        "orig_qty": pos.quantity,
        "executed_qty": pos.quantity,
        "notional_usd": entry_notional,
        "reduce_only": false,
        "created_at_ms": pos.opened_at_ms,
        "updated_at_ms": pos.opened_at_ms,
        "strategy_ids": [ledger.strategy_id],
    })
}

fn kline_trade_to_order_json(
    ledger: &KlineTrialLedgerState,
    tr: &TrialTradeRecord,
    is_exit: bool,
) -> Value {
    let (side, price, ts, tag, reduce_only) = if is_exit {
        (
            if tr.direction > 0 { "sell" } else { "buy" },
            tr.exit_price,
            tr.closed_at_ms,
            "exit",
            true,
        )
    } else {
        (
            if tr.direction > 0 { "buy" } else { "sell" },
            tr.entry_price,
            tr.opened_at_ms,
            "entry",
            false,
        )
    };
    let notional = (price * tr.quantity).round_dp(4);
    let oid = format!("paper-{}-{}-{}", tag, ledger.strategy_id, tr.trade_id);
    json!({
        "uid": format!("kline-ord-{}-{}-{}", tag, ledger.strategy_id, tr.trade_id),
        "exchange": ledger.venue,
        "account_id": ledger.account_id.clone().unwrap_or_else(|| "paper-sim".to_string()),
        "symbol": tr.symbol,
        "instrument": "perp",
        "order_id": oid,
        "client_order_id": oid,
        "side": side,
        "order_type": "market",
        "status": "filled",
        "price": price,
        "avg_fill_price": price,
        "orig_qty": tr.quantity,
        "executed_qty": tr.quantity,
        "notional_usd": notional,
        "reduce_only": reduce_only,
        "created_at_ms": ts,
        "updated_at_ms": ts,
        "strategy_ids": [ledger.strategy_id],
    })
}

fn kline_position_to_entry_fill_json(
    ledger: &KlineTrialLedgerState,
    pos: &arb_strategy::screening_lab::TrialVirtualPosition,
    entry_fee_usd: Decimal,
) -> Value {
    let side = if pos.direction > 0 { "buy" } else { "sell" };
    let oid = format!("paper-open-{}-{}-{}", ledger.strategy_id, pos.symbol, pos.opened_at_ms);
    let entry_notional = (pos.entry_price * pos.quantity).round_dp(4);
    json!({
        "uid": format!("kline-tr-open-{}-{}-{}", ledger.strategy_id, pos.symbol, pos.opened_at_ms),
        "exchange": ledger.venue,
        "symbol": pos.symbol,
        "instrument": "perp",
        "trade_id": oid,
        "order_id": oid,
        "side": side,
        "role": "taker",
        "price": pos.entry_price,
        "qty": pos.quantity,
        "quote_qty_usd": entry_notional,
        "fee": entry_fee_usd,
        "fee_asset": "USDT",
        "realized_pnl_usd": -entry_fee_usd,
        "timestamp_ms": pos.opened_at_ms,
        "strategy_ids": [ledger.strategy_id],
    })
}

fn kline_trade_to_entry_fill_json(ledger: &KlineTrialLedgerState, tr: &TrialTradeRecord) -> Value {
    let side = if tr.direction > 0 { "buy" } else { "sell" };
    let tid = format!("entry-{}", tr.trade_id);
    let entry_notional = (tr.entry_price * tr.quantity).round_dp(4);
    let entry_fee_usd = infer_closed_trade_entry_fee_usd(ledger, tr);
    json!({
        "uid": format!("kline-tr-entry-{}-{}", ledger.strategy_id, tr.trade_id),
        "exchange": ledger.venue,
        "symbol": tr.symbol,
        "instrument": "perp",
        "trade_id": tid,
        "order_id": format!("paper-entry-{}-{}", ledger.strategy_id, tr.trade_id),
        "side": side,
        "role": "taker",
        "price": tr.entry_price,
        "qty": tr.quantity,
        "quote_qty_usd": entry_notional,
        "fee": entry_fee_usd,
        "fee_asset": "USDT",
        "realized_pnl_usd": -entry_fee_usd,
        "timestamp_ms": tr.opened_at_ms,
        "strategy_ids": [ledger.strategy_id],
    })
}

fn kline_trade_to_fill_json(ledger: &KlineTrialLedgerState, tr: &TrialTradeRecord) -> Value {
    let side = if tr.direction > 0 { "sell" } else { "buy" };
    let exit_notional = (tr.exit_price * tr.quantity).round_dp(4);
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
        "quote_qty_usd": exit_notional,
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

    /// 投影 K 线模拟试跑账本为统一 `InstanceLiveMonitorView` 列表；
    /// `live_only = true` 恒返回空（历史旧 K 线账本严禁混入 `live_strategies`）。
    pub fn project_live_monitor_views(
        &self,
        risk_snap: &RiskStatusSnapshot,
        live_only: bool,
    ) -> Vec<InstanceLiveMonitorView> {
        if live_only {
            return Vec::new();
        }
        self.list_all_ledgers()
            .into_iter()
            .filter(|l| l.execution_mode == KlineExecutionMode::Paper)
            .map(|l| project_kline_to_monitor_view(&l, risk_snap))
            .collect()
    }
}

impl ArbitrageEngine {
    /// 为挂载了 `KlineLiveAdmissionSeal` 的主 OMS K 线实盘实例构建统一的 `KlineInstanceProfile`（含源策略 ID、家族、周期与真实盈亏口径）。
    pub fn build_oms_live_kline_profile(&self, inst: &StrategyInstance) -> Option<KlineInstanceProfile> {
        let seal = inst.kline_live_seal.as_ref()?;
        let paper_ledger = self.kline_trials.get_ledger(&seal.source_strategy_id);
        let cand = serde_json::from_str::<arb_strategy::screening_lab::KlineStrategyCandidate>(
            &seal.candidate_json,
        )
        .ok();
        let (family_label_zh, family_label_en, param_summary_zh) = if let Some(ref c) = cand {
            (
                c.family.label_zh().to_string(),
                c.family.label_en().to_string(),
                c.param_summary_zh(),
            )
        } else if let Some(ref l) = paper_ledger {
            (
                l.family.label_zh().to_string(),
                l.family.label_en().to_string(),
                l.param_summary_zh.clone(),
            )
        } else {
            (seal.family_key.clone(), seal.family_key.clone(), String::new())
        };
        let latest_ind = paper_ledger
            .as_ref()
            .map(|l| l.latest_indicator_summary.clone())
            .unwrap_or_else(|| "由 worker 按最新已闭合 K 线实时评估".to_string());
        let acc_label = inst
            .account_ids
            .first()
            .and_then(|aid| self.account_registry.get(aid))
            .map(|a| a.label.clone());
        let gate_tier = if seal.passed_all_six {
            "passed_6_gates"
        } else {
            "passed_5_gates"
        };
        let real_equity = (inst.allocated_capital_usd + inst.realized_pnl_usd).round_dp(4);
        Some(KlineInstanceProfile {
            family: seal.family_key.clone(),
            family_label_zh,
            family_label_en,
            timeframe: seal.timeframe.clone(),
            venue: seal.venue,
            execution_mode: "oms_live".to_string(),
            gate_tier: gate_tier.to_string(),
            account_label: acc_label,
            param_summary_zh,
            latest_indicator_summary: latest_ind,
            equity_usd: real_equity,
            net_pnl_usd: inst.realized_pnl_usd.round_dp(4),
            unrealized_pnl_usd: Decimal::ZERO,
            total_net_pnl_usd: inst.realized_pnl_usd.round_dp(4),
            fees_paid_usd: Decimal::ZERO,
            funding_net_usd: Decimal::ZERO,
            current_drawdown_pct: Decimal::ZERO,
            max_drawdown_circuit_breaker_pct: inst.max_drawdown_demotion_pct,
            circuit_broken: inst.loss_guard_tripped,
            circuit_break_reason: inst.loss_guard_reason.clone(),
            ambiguous_quarantined: false,
            last_live_error: None,
            ledger_trades_count: inst.trades_count,
            open_positions_count: 0,
            open_position_summary_zh: None,
            open_position_summary_en: None,
            source_paper_strategy_id: Some(seal.source_strategy_id.clone()),
            promoted_live_instance_id: None,
            candidate: cand,
        })
    }

    /// 返回合并套利/微观量化实例、已升级 K 线主 OMS 实盘实例与全部 K 线模拟试跑策略的统一策略列表。
    pub fn unified_instances(&self) -> Vec<StrategyInstance> {
        let mut active_live_by_source = std::collections::HashMap::<String, String>::new();
        let mut out = Vec::new();
        for mut inst in self.rule_engine.list_instances() {
            if let Some(ref seal) = inst.kline_live_seal {
                let is_active_live = matches!(
                    inst.stage,
                    InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
                );
                if is_active_live {
                    active_live_by_source
                        .insert(seal.source_strategy_id.clone(), inst.instance_id.clone());
                } else if !inst.enabled && inst.trades_count == 0 && inst.realized_pnl_usd == Decimal::ZERO {
                    // 已降级且无任何真实成交历史的旧空壳实例不重复占位，保持列表清爽。
                    continue;
                }
                inst.kline_profile = self.build_oms_live_kline_profile(&inst);
            }
            out.push(inst);
        }
        let mut projected = self.kline_trials.project_instances();
        for p in &mut projected {
            if let Some(ref mut kp) = p.kline_profile {
                if kp.execution_mode == "paper" {
                    kp.promoted_live_instance_id = active_live_by_source.get(&p.instance_id).cloned();
                }
            }
        }
        out.extend(projected);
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
        let is_legacy_live = ledger.execution_mode == KlineExecutionMode::Live;
        let matches_legacy_scope = |ex: ExchangeId, sym: &str, acc: Option<&str>| {
            ex == ledger.venue
                && ledger.account_id.as_deref().is_some_and(|aid| acc == Some(aid))
                && ledger.symbols.iter().any(|s| s.eq_ignore_ascii_case(sym))
        };
        let open_perp_positions: Vec<Value> = if is_legacy_live {
            ledger_snap
                .positions
                .iter()
                .filter(|p| {
                    p.instrument == InstrumentType::Perp
                        && matches_legacy_scope(p.exchange, &p.symbol, Some(p.account_id.as_str()))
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
        let position_history: Vec<Value> = if is_legacy_live {
            Vec::new()
        } else {
            ledger
                .recent_trades
                .iter()
                .rev()
                .map(|tr| kline_trade_to_history_json(&ledger, tr))
                .collect()
        };
        let order_history: Vec<Value> = if is_legacy_live {
            ledger_snap
                .orders
                .iter()
                .filter(|o| {
                    o.instrument == InstrumentType::Perp
                        && matches_legacy_scope(o.exchange, &o.symbol, Some(o.account_id.as_str()))
                })
                .map(|o| {
                    let mut row = json!(o);
                    row["strategy_ids"] = json!([ledger.strategy_id]);
                    row
                })
                .collect()
        } else {
            let mut rows: Vec<(i64, Value)> = Vec::with_capacity(
                ledger.positions.len() + ledger.recent_trades.len().saturating_mul(2),
            );
            for pos in &ledger.positions {
                rows.push((pos.opened_at_ms, kline_position_to_order_json(&ledger, pos)));
            }
            for tr in &ledger.recent_trades {
                rows.push((tr.opened_at_ms, kline_trade_to_order_json(&ledger, tr, false)));
                rows.push((tr.closed_at_ms, kline_trade_to_order_json(&ledger, tr, true)));
            }
            rows.sort_by_key(|a| std::cmp::Reverse(a.0));
            rows.into_iter().map(|(_, v)| v).collect()
        };
        let trade_history: Vec<Value> = if is_legacy_live {
            ledger_snap
                .trades
                .iter()
                .filter(|t| {
                    t.instrument == InstrumentType::Perp
                        && matches_legacy_scope(t.exchange, &t.symbol, Some(t.account_id.as_str()))
                })
                .map(|t| {
                    let mut row = json!(t);
                    row["strategy_ids"] = json!([ledger.strategy_id]);
                    row
                })
                .collect()
        } else {
            let open_fees = resolve_open_position_entry_fees_usd(&ledger);
            let mut rows: Vec<(i64, Value)> = Vec::with_capacity(
                ledger.positions.len() + ledger.recent_trades.len().saturating_mul(2),
            );
            for (idx, pos) in ledger.positions.iter().enumerate() {
                rows.push((
                    pos.opened_at_ms,
                    kline_position_to_entry_fill_json(&ledger, pos, open_fees[idx]),
                ));
            }
            for tr in &ledger.recent_trades {
                rows.push((tr.opened_at_ms, kline_trade_to_entry_fill_json(&ledger, tr)));
                rows.push((tr.closed_at_ms, kline_trade_to_fill_json(&ledger, tr)));
            }
            rows.sort_by_key(|a| std::cmp::Reverse(a.0));
            rows.into_iter().map(|(_, v)| v).collect()
        };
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
            "legacy_kline_audit_snapshot": if is_legacy_live { json!(ledger) } else { Value::Null },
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
    fn legacy_live_kline_is_quarantined_readonly_and_desk_scrubs_account_id() {
        let mut ledger = KlineTrialLedgerState::new_paper_ledger(
            sample_candidate("BTC_4h_sig1_138"),
            "live",
            ExchangeId::Binance,
            1_700_000_000_000,
        );
        ledger.strategy_id = "live::binance-secret-acc::BTC_4h_sig1_138".to_string();
        ledger.execution_mode = KlineExecutionMode::Live;
        ledger.account_id = Some("binance-secret-acc".to_string());
        ledger.account_label = Some("Binance Main".to_string());
        ledger.realized_pnl_usd = dec!(5.00);
        ledger.fees_paid_usd = dec!(0.20);
        ledger.funding_net_usd = dec!(0.10);
        ledger.trades_count = 2;
        ledger.winning_trades_count = 1;
        ledger.recompute_equity_and_drawdown();

        let inst = project_kline_to_instance(&ledger);
        assert_eq!(inst.stage, InstanceLifecycleStage::ShadowPaper);
        assert!(!inst.enabled && inst.pause_new_orders);
        assert_eq!(inst.realized_pnl_usd, Decimal::ZERO);
        assert_eq!(inst.trades_count, 0);
        assert!(build_kline_executions(&ledger).is_empty());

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
            ladder_pending: Vec::new(),
            entry_fee_usd: Decimal::ZERO,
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

    #[test]
    fn open_only_paper_ledger_projects_total_pnl_summary_and_entry_execution() {
        use arb_strategy::screening_lab::TrialVirtualPosition;

        let mut paper = KlineTrialLedgerState::new_paper_ledger(
            sample_candidate("BTC_4h_sig1_138"),
            "passed_6_gates",
            ExchangeId::Binance,
            1_700_000_000_000,
        );
        paper.fees_paid_usd = dec!(0.045);
        paper.positions.push(TrialVirtualPosition {
            symbol: "BTC/USDT".to_string(),
            direction: 1,
            quantity: dec!(0.00222142),
            entry_price: dec!(45016.20),
            last_price: dec!(45261.55),
            notional_usd: dec!(100),
            stop_price: Some(dec!(44200)),
            take_profit_price: Some(dec!(46200)),
            trailing_atr_mult: None,
            entry_atr: dec!(500),
            peak_fav_price: dec!(45261.55),
            opened_at_ms: 1_700_000_000_000,
            opened_bar_close_ms: 1_700_000_000_000,
            ladder_filled_rungs: 1,
            ladder_pending: Vec::new(),
            entry_fee_usd: dec!(0.045),
            unrealized_pnl_usd: dec!(0.545),
        });
        paper.recompute_equity_and_drawdown();

        let inst = project_kline_to_instance(&paper);
        assert_eq!(inst.realized_pnl_usd, Decimal::ZERO);
        assert_eq!(inst.trades_count, 0);

        let profile = inst.kline_profile.expect("kline_profile must exist");
        assert_eq!(profile.total_net_pnl_usd, dec!(0.5000));
        assert_eq!(profile.unrealized_pnl_usd, dec!(0.5450));
        assert_eq!(
            profile.open_position_summary_zh.as_deref(),
            Some("虚拟持多 BTC $100 @ 45016.20")
        );
        assert_eq!(
            profile.open_position_summary_en.as_deref(),
            Some("Paper LONG BTC $100 @ 45016.20")
        );

        let execs = build_kline_executions(&paper);
        assert_eq!(execs.len(), 1);
        assert_eq!(execs[0].execution_role, ExecutionRole::Entry);
        assert_eq!(execs[0].total_fees_usd, dec!(0.045));
        assert_eq!(execs[0].realized_pnl_usd, dec!(-0.045));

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
        let mv = project_kline_to_monitor_view(&paper, &risk_snap);
        assert_eq!(mv.filled_trades_count, 1);
        assert_eq!(mv.trades_count, 1);
        assert_eq!(mv.closed_trades_count, 0);
        assert_eq!(mv.closed_pnl_usd, Decimal::ZERO);
        assert_eq!(mv.realized_pnl_usd, dec!(-0.045));
    }

    #[test]
    fn closed_stop_loss_and_open_position_conserve_fees_notional_and_pnl() {
        use arb_strategy::screening_lab::TrialVirtualPosition;

        let mut cand = sample_candidate("ETH_1h_st_half_193");
        cand.family = LabStrategyFamily::SupertrendAtrHalf;
        cand.symbols = vec!["ETH/USDT".to_string()];
        cand.timeframe = KlineTimeframe::H1;

        let mut paper = KlineTrialLedgerState::new_paper_ledger(
            cand,
            "passed_6_gates",
            ExchangeId::Binance,
            1_700_000_000_000,
        );
        paper.taker_fee_bps = dec!(4.5);
        // 还原 ETH_1h_st_half_193: 开仓 0.03324601 @ 1503.94 (~$50.00)，硬止损平仓 @ 1457.16 (~$48.4447)
        let qty = dec!(0.03324601);
        let entry_px = dec!(1503.94);
        let exit_px = dec!(1457.16);
        let entry_fee_closed = (entry_px * qty * dec!(4.5) / dec!(10_000)).round_dp(8);
        let exit_fee_closed = (exit_px * qty * dec!(4.5) / dec!(10_000)).round_dp(8);
        let gross = (exit_px - entry_px) * qty;
        let exit_net = gross - exit_fee_closed;
        let open_entry_fee = dec!(0.0221);

        paper.realized_pnl_usd = gross;
        paper.fees_paid_usd = entry_fee_closed + exit_fee_closed + open_entry_fee;
        paper.trades_count = 1;
        paper.recent_trades.push(TrialTradeRecord {
            trade_id: "eth-sl-1".to_string(),
            symbol: "ETH/USDT".to_string(),
            direction: 1,
            entry_price: entry_px,
            exit_price: exit_px,
            quantity: qty,
            notional_usd: dec!(50.00),
            gross_pnl_usd: gross,
            fee_usd: exit_fee_closed,
            net_pnl_usd: exit_net,
            opened_at_ms: 1_700_000_000_000,
            closed_at_ms: 1_700_003_600_000,
            exit_reason: "硬止损触发".to_string(),
            exchange_order_id: None,
        });
        paper.positions.push(TrialVirtualPosition {
            symbol: "ETH/USDT".to_string(),
            direction: 1,
            quantity: dec!(0.033),
            entry_price: dec!(1490.0),
            last_price: dec!(1495.0),
            notional_usd: dec!(49.17),
            stop_price: Some(dec!(1450.0)),
            take_profit_price: None,
            trailing_atr_mult: Some(dec!(3.0)),
            entry_atr: dec!(15.0),
            peak_fav_price: dec!(1495.0),
            opened_at_ms: 1_700_003_600_000,
            opened_bar_close_ms: 1_700_003_600_000,
            ladder_filled_rungs: 1,
            ladder_pending: Vec::new(),
            entry_fee_usd: open_entry_fee,
            unrealized_pnl_usd: dec!(0.165),
        });
        paper.recompute_equity_and_drawdown();

        let execs = build_kline_executions(&paper);
        assert_eq!(execs.len(), 3);
        // 同时间戳 1_700_003_600_000 时 Exit 排在 Entry 前面
        assert_eq!(execs[0].execution_role, ExecutionRole::Exit);
        assert_eq!(execs[0].notional_usd, (exit_px * qty).round_dp(4));
        assert_eq!(execs[0].total_fees_usd, exit_fee_closed);
        assert_eq!(execs[0].realized_pnl_usd, exit_net);

        for ex in execs.iter().filter(|e| e.execution_role == ExecutionRole::Entry) {
            assert_eq!(ex.realized_pnl_usd, -ex.total_fees_usd);
        }

        let sum_fees: Decimal = execs.iter().map(|e| e.total_fees_usd).sum();
        let sum_pnl: Decimal = execs.iter().map(|e| e.realized_pnl_usd).sum();
        assert_eq!(sum_fees.round_dp(4), paper.fees_paid_usd.round_dp(4));
        assert_eq!(sum_pnl.round_dp(4), paper.net_realized_pnl_usd());

        let ord = kline_position_to_order_json(&paper, &paper.positions[0]);
        assert!(ord.get("updated_at_ms").is_some());
        assert!(ord.get("avg_fill_price").is_some());
        assert!(ord.get("executed_qty").is_some());
        assert!(ord.get("orig_qty").is_some());
    }
}
