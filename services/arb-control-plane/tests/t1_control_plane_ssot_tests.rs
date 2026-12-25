//! T1 管控面 PnL 单一事实源（SSOT）端到端验收测试：
//! 1. 复现生产 Swing 83 笔成交卡在 `2 trades` 的旧故障：即使租约已暂停/撤销，带 `execution_instance_id` 的历史与增量成交全部入账，
//!    实例卡片、监控视图与规范闭环聚合 100% 相等，且跨进程重启保持一致。
//! 2. 交易所结算对账守卫：容差内通过；人为引入 `0.02 USD` 差额立即触发 `reconciliation_break` 告警并冻结该实例 `pause_new_orders = true`。
//! 3. `rebuild_round_trip_ledger` 离线重建完全幂等，无法唯一归属的历史记录标 `Ambiguous` 并拒绝计入实例盈亏。

use arb_config::{ConfigManager, SystemConfig};
use arb_control_plane::engine::ArbitrageEngine;
use arb_control_plane::rules::{
    InstanceLifecycleStage, StrategyArchetype, StrategyInstance,
};
use arb_ledger::RoundTripStatus;
use arb_types::{
    ExchangeId, ExecutionReport, ExecutionRole, ExecutionStatus, InstrumentType,
    LegExecutionResult, OrderDeliveryCertainty, RealizedLedgerPnl, Side, StrategyKind,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

fn make_leg_with_account(
    exchange: ExchangeId,
    account_id: Option<&str>,
    symbol: &str,
    side: Side,
    qty: Decimal,
    price: Decimal,
    fee_usd: Decimal,
) -> LegExecutionResult {
    LegExecutionResult {
        leg_index: 0,
        client_order_id: "cid-0".into(),
        exchange,
        account_id: account_id.map(str::to_string),
        symbol: symbol.to_string(),
        instrument: InstrumentType::Perp,
        side,
        requested_qty: qty,
        filled_qty: qty,
        avg_fill_price: price,
        fee_usd,
        authoritative_fee_usd: None,
        fee_in_base_qty: Decimal::ZERO,
        quote_to_usd_fx: Some(Decimal::ONE),
        success: true,
        is_rollback: false,
        certainty: OrderDeliveryCertainty::Confirmed,
        exchange_order_id: Some(format!("ord-{}", Uuid::new_v4())),
        error: None,
        latency_us: 100,
        execution_microstructure: None,
    }
}

fn make_leg(
    symbol: &str,
    side: Side,
    qty: Decimal,
    price: Decimal,
    fee_usd: Decimal,
) -> LegExecutionResult {
    make_leg_with_account(
        ExchangeId::Binance,
        Some("bn-main"),
        symbol,
        side,
        qty,
        price,
        fee_usd,
    )
}

#[test]
fn t1_swing_83_executions_never_drop_on_paused_lease_and_match_canonical_projection() {
    let dir = std::env::temp_dir().join(format!("arb_t1_swing_{}", Uuid::new_v4()));
    let mut expected_net = Decimal::ZERO;
    {
        let cfg = ConfigManager::new_in_memory(SystemConfig::paper_sandbox_default());
        let engine = ArbitrageEngine::try_new_with_persistence(cfg, Some(&dir)).unwrap();

        engine
            .rule_engine
            .upsert_instance_cas(
                StrategyInstance {
                    instance_id: "swing-live-01".into(),
                    name: "Swing MTF CTA".into(),
                    archetype: StrategyArchetype::QuantMtfTrendTrailing,
                    stage: InstanceLifecycleStage::CanaryLive,
                    enabled: true,
                    account_ids: vec!["bn-main".into()],
                    symbols: vec!["SOL/USDT".into()],
                    max_consecutive_losing_trades: 0, // 关闭连亏自动停机以完整观测 83 笔归因
                    max_drawdown_demotion_pct: Decimal::ZERO,
                    ..Default::default()
                },
                None,
            )
            .unwrap();

        // 41 组完整开平（82 笔）+ 1 笔在途开仓 = 共 83 笔成交，模拟生产 Swing 场景；
        // 第 2 笔之后刻意传入空 leased_ids(&[]) 模拟租约暂停/撤销/迁移后仍抵达的回报！
        let base_ts = 1_780_000_000_000i64;
        for i in 0..41i64 {
            let rt_id = Uuid::new_v4();
            let entry_px = dec!(100.00);
            let exit_px = if i % 3 == 0 { dec!(100.04) } else { dec!(99.97) };
            let fee = dec!(0.01);
            let leased_slice: &[String] = if i == 0 {
                &["swing-live-01".to_string()]
            } else {
                &[]
            };

            let entry = ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_id: rt_id,
                execution_instance_id: Some("swing-live-01".into()),
                opportunity_id: rt_id,
                round_trip_id: rt_id,
                execution_role: ExecutionRole::Entry,
                cost_model_version: Some("vip0_bbo_v1".into()),
                strategy: StrategyKind::Dislocation,
                summary: format!("swing entry {i}"),
                status: ExecutionStatus::Filled,
                notional_usd: dec!(100),
                calibrated_ev_usd: None,
                realized_pnl_usd: -fee,
                total_fees_usd: fee,
                leg_results: vec![make_leg("SOL/USDT", Side::Buy, Decimal::ONE, entry_px, fee)],
                rollback_results: Vec::new(),
                total_latency_us: 100,
                timestamp_ms: base_ts + i * 2_000,
                notes: "entry".into(),
            };
            let exit = ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_id: Uuid::new_v4(),
                execution_instance_id: Some("swing-live-01".into()),
                opportunity_id: rt_id,
                round_trip_id: rt_id,
                execution_role: ExecutionRole::Exit,
                cost_model_version: Some("vip0_bbo_v1".into()),
                strategy: StrategyKind::Dislocation,
                summary: format!("swing exit {i}"),
                status: ExecutionStatus::Filled,
                notional_usd: dec!(100),
                calibrated_ev_usd: None,
                realized_pnl_usd: (exit_px - entry_px) - fee,
                total_fees_usd: fee,
                leg_results: vec![make_leg("SOL/USDT", Side::Sell, Decimal::ONE, exit_px, fee)],
                rollback_results: Vec::new(),
                total_latency_us: 100,
                timestamp_ms: base_ts + i * 2_000 + 500,
                notes: format!("[CLOSE_DIRECTIONAL:{rt_id}:TP]"),
            };
            expected_net += (exit_px - entry_px) - fee * dec!(2);
            engine
                .rule_engine
                .attribute_execution_to_instances(&entry, None, Some(leased_slice), true);
            engine.record_execution(entry);
            engine
                .rule_engine
                .attribute_execution_to_instances(&exit, None, Some(leased_slice), true);
            engine.record_execution(exit);
        }

        // 第 83 笔：仍在途开仓（扣开仓费 0.01）
        let open_rt = Uuid::new_v4();
        let open_entry = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: open_rt,
            execution_instance_id: Some("swing-live-01".into()),
            opportunity_id: open_rt,
            round_trip_id: open_rt,
            execution_role: ExecutionRole::Entry,
            cost_model_version: Some("vip0_bbo_v1".into()),
            strategy: StrategyKind::Dislocation,
            summary: "swing open 83".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(100),
            calibrated_ev_usd: None,
            realized_pnl_usd: dec!(-0.01),
            total_fees_usd: dec!(0.01),
            leg_results: vec![make_leg("SOL/USDT", Side::Buy, Decimal::ONE, dec!(100), dec!(0.01))],
            rollback_results: Vec::new(),
            total_latency_us: 100,
            timestamp_ms: base_ts + 200_000,
            notes: "entry".into(),
        };
        expected_net -= dec!(0.01);
        engine
            .rule_engine
            .attribute_execution_to_instances(&open_entry, None, Some(&[]), true);
        engine.record_execution(open_entry);

        let inst = engine.rule_engine.get_instance("swing-live-01").unwrap();
        assert_eq!(inst.trades_count, 83, "All 83 executions MUST be reflected on instance card");
        assert_eq!(inst.realized_pnl_usd, expected_net.round_dp(4));
    }

    // 模拟管控面重启 + 重复执行 rebuild_round_trip_ledger 验证幂等与零漂移
    let cfg2 = ConfigManager::new_in_memory(SystemConfig::paper_sandbox_default());
    let engine2 = ArbitrageEngine::try_new_with_persistence(cfg2, Some(&dir)).unwrap();
    let rep1 = engine2.rebuild_round_trip_ledger(None).unwrap();
    let rep2 = engine2.rebuild_round_trip_ledger(None).unwrap();
    assert_eq!(rep1, rep2, "rebuild_round_trip_ledger must be strictly idempotent");
    assert_eq!(rep1.executions_processed, 83);
    assert_eq!(rep1.closed_count, 41);
    assert_eq!(rep1.open_count, 1);
    assert_eq!(rep1.ambiguous_count, 0);

    let inst2 = engine2.rule_engine.get_instance("swing-live-01").unwrap();
    assert_eq!(inst2.trades_count, 83);
    assert_eq!(inst2.realized_pnl_usd, expected_net.round_dp(4));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn t1_settlement_reconciliation_0_02_usd_diff_triggers_break_alert_and_freezes_instance() {
    let cfg = ConfigManager::new_in_memory(SystemConfig::paper_sandbox_default());
    let engine = ArbitrageEngine::try_new_with_persistence(cfg, None).unwrap();

    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "live-reconcile-01".into(),
                name: "Reconcile Guard Test".into(),
                archetype: StrategyArchetype::QuantMtfTrendTrailing,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                pause_new_orders: false,
                account_ids: vec!["bn-main".into()],
                symbols: vec!["ETH/USDT".into()],
                ..Default::default()
            },
            None,
        )
        .unwrap();

    let ts = 1_780_000_000_000i64;
    let rt_id = Uuid::new_v4();
    let entry = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: rt_id,
        execution_instance_id: Some("live-reconcile-01".into()),
        opportunity_id: rt_id,
        round_trip_id: rt_id,
        execution_role: ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::Dislocation,
        summary: "entry".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(50),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(-0.02),
        total_fees_usd: dec!(0.02),
        leg_results: vec![make_leg("ETH/USDT", Side::Buy, dec!(0.025), dec!(2000), dec!(0.02))],
        rollback_results: Vec::new(),
        total_latency_us: 100,
        timestamp_ms: ts,
        notes: "entry".into(),
    };
    let exit = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: Uuid::new_v4(),
        execution_instance_id: Some("live-reconcile-01".into()),
        opportunity_id: rt_id,
        round_trip_id: rt_id,
        execution_role: ExecutionRole::Exit,
        cost_model_version: None,
        strategy: StrategyKind::Dislocation,
        summary: "exit".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(50),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(0.98),
        total_fees_usd: dec!(0.02),
        leg_results: vec![make_leg("ETH/USDT", Side::Sell, dec!(0.025), dec!(2040), dec!(0.02))],
        rollback_results: Vec::new(),
        total_latency_us: 100,
        timestamp_ms: ts + 1_000,
        notes: format!("[CLOSE_DIRECTIONAL:{rt_id}:TP]"),
    };
    engine
        .rule_engine
        .record_instance_execution("live-reconcile-01", &entry, true);
    engine
        .rule_engine
        .record_instance_execution("live-reconcile-01", &exit, true);

    // Canonical net = (2040 - 2000) * 0.025 - 0.04 = +0.9600 USD
    // 1. 容差内（完全一致）=> 通过，不冻结
    let ok_settlement = RealizedLedgerPnl {
        trading_usd: dec!(1.00),
        funding_usd: Decimal::ZERO,
        fees_usd: dec!(0.04),
        net_usd: dec!(0.96),
        ..Default::default()
    };
    let ok_rep = engine.verify_account_settlement_reconciliation(
        "bn-main",
        ts - 1_000,
        ts + 10_000,
        &ok_settlement,
    );
    assert!(!ok_rep.reconciliation_break);
    assert!(!engine.rule_engine.get_instance("live-reconcile-01").unwrap().pause_new_orders);

    // 2. 人为引入 0.02 USD 差额（turnover = $100 -> tol = max(0.01, 0.01) = 0.01 < 0.02）=> 触发 reconciliation_break 并冻结新开仓！
    let bad_settlement = RealizedLedgerPnl {
        trading_usd: dec!(0.98),
        funding_usd: Decimal::ZERO,
        fees_usd: dec!(0.04),
        net_usd: dec!(0.94),
        ..Default::default()
    };
    let bad_rep = engine.verify_account_settlement_reconciliation(
        "bn-main",
        ts - 1_000,
        ts + 10_000,
        &bad_settlement,
    );
    assert!(bad_rep.reconciliation_break);
    assert_eq!(bad_rep.reconciliation_diff_usd, dec!(0.02));
    let frozen = engine.rule_engine.get_instance("live-reconcile-01").unwrap();
    assert!(frozen.pause_new_orders, "reconciliation_break MUST freeze pause_new_orders");
    assert!(engine
        .alert_mgr
        .recent_alerts()
        .iter()
        .any(|a| a.category == "reconciliation_break"));

    // 3. 验证无法归属的孤儿成交被标记 Ambiguous 且不污染实例净值
    let orphan_id = Uuid::new_v4();
    let orphan = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: orphan_id,
        execution_instance_id: None,
        opportunity_id: orphan_id,
        round_trip_id: orphan_id,
        execution_role: ExecutionRole::Atomic,
        cost_model_version: None,
        strategy: StrategyKind::Spatial,
        summary: "orphan".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(100),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(10),
        total_fees_usd: Decimal::ZERO,
        leg_results: vec![make_leg("DOGE/USDT", Side::Buy, dec!(100), dec!(1), Decimal::ZERO)],
        rollback_results: Vec::new(),
        total_latency_us: 100,
        timestamp_ms: ts + 2_000,
        notes: String::new(),
    };
    engine
        .rule_engine
        .attribute_execution_to_instances(&orphan, None, Some(&[]), true);
    let rts = engine.rule_engine.round_trip_ledger().list_round_trips();
    assert!(rts
        .iter()
        .any(|r| r.round_trip_id == orphan_id && r.status == RoundTripStatus::Ambiguous));
}

#[tokio::test]
async fn p0_b_real_reconciler_sync_reconciles_multi_account_independently_and_freezes_on_break() {
    use arb_ledger::{
        AccountLedgerPullResult, ExchangeFundingRecord, ReconcilerAccountPullPayload,
        ReconcilerReportRequest, Scope, Settlement,
    };

    let cfg = ConfigManager::new_in_memory(SystemConfig::paper_sandbox_default());
    let engine = ArbitrageEngine::try_new_with_persistence(cfg, None).unwrap();

    // 同一多交易所策略实例同时绑定 binance-sim 与 hyperliquid-main
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "cross-venue-carry".into(),
                name: "Cross Venue Carry".into(),
                archetype: StrategyArchetype::CrossPerpFundingArb,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                pause_new_orders: false,
                account_ids: vec!["binance-sim".into(), "hyperliquid-main".into()],
                symbols: vec!["ETH/USDT".into()],
                ..Default::default()
            },
            None,
        )
        .unwrap();

    let ts = 1_780_100_000_000i64;
    // 1. binance-sim 完成一笔闭环交易：买 1 ETH @ 2000，卖 1 ETH @ 2005，双边费 1.60 -> net = +3.40
    let bn_rt = Uuid::new_v4();
    let bn_entry = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: bn_rt,
        execution_instance_id: Some("cross-venue-carry".into()),
        opportunity_id: bn_rt,
        round_trip_id: bn_rt,
        execution_role: ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::FundingRate,
        summary: "bn entry".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(2000),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(-0.80),
        total_fees_usd: dec!(0.80),
        leg_results: vec![make_leg_with_account(
            ExchangeId::Binance,
            Some("binance-sim"),
            "ETH/USDT",
            Side::Buy,
            Decimal::ONE,
            dec!(2000),
            dec!(0.80),
        )],
        rollback_results: Vec::new(),
        total_latency_us: 100,
        timestamp_ms: ts,
        notes: "entry".into(),
    };
    let bn_exit = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: Uuid::new_v4(),
        execution_instance_id: Some("cross-venue-carry".into()),
        opportunity_id: bn_rt,
        round_trip_id: bn_rt,
        execution_role: ExecutionRole::Exit,
        cost_model_version: None,
        strategy: StrategyKind::FundingRate,
        summary: "bn exit".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(2005),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(4.20),
        total_fees_usd: dec!(0.80),
        leg_results: vec![make_leg_with_account(
            ExchangeId::Binance,
            Some("binance-sim"),
            "ETH/USDT",
            Side::Sell,
            Decimal::ONE,
            dec!(2005),
            dec!(0.80),
        )],
        rollback_results: Vec::new(),
        total_latency_us: 100,
        timestamp_ms: ts + 60_000,
        notes: format!("[CLOSE_POSITION:{bn_rt}]"),
    };
    engine
        .rule_engine
        .record_instance_execution("cross-venue-carry", &bn_entry, true);
    engine
        .rule_engine
        .record_instance_execution("cross-venue-carry", &bn_exit, true);

    // 2. hyperliquid-main 仅有一笔仍在途开仓（未平仓）：入场费 0.70 + 窗口内实结资金费 +2.00 -> net = +1.30
    let hl_rt = Uuid::new_v4();
    let hl_open = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: hl_rt,
        execution_instance_id: Some("cross-venue-carry".into()),
        opportunity_id: hl_rt,
        round_trip_id: hl_rt,
        execution_role: ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::FundingRate,
        summary: "hl open".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(2010),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(-0.70),
        total_fees_usd: dec!(0.70),
        leg_results: vec![make_leg_with_account(
            ExchangeId::Hyperliquid,
            Some("hyperliquid-main"),
            "ETH/USDT",
            Side::Sell,
            Decimal::ONE,
            dec!(2010),
            dec!(0.70),
        )],
        rollback_results: Vec::new(),
        total_latency_us: 100,
        timestamp_ms: ts + 10_000,
        notes: "entry".into(),
    };
    engine
        .rule_engine
        .record_instance_execution("cross-venue-carry", &hl_open, true);

    // 通过真实 ingest_reconciler_report 同步两账户各自独立 Settlement（含 HL 资金费明细），应严格不交叉、全部对平不冻结！
    let bn_pnl = RealizedLedgerPnl {
        start_ms: ts - 5_000,
        through_ms: ts + 120_000,
        trading_usd: dec!(5.00),
        funding_usd: Decimal::ZERO,
        fees_usd: dec!(1.60),
        net_usd: dec!(3.40),
        venues: vec![ExchangeId::Binance],
    };
    let hl_pnl = RealizedLedgerPnl {
        start_ms: ts - 5_000,
        through_ms: ts + 120_000,
        trading_usd: Decimal::ZERO,
        funding_usd: dec!(2.00),
        fees_usd: dec!(0.70),
        net_usd: dec!(1.30),
        venues: vec![ExchangeId::Hyperliquid],
    };
    let hl_fund_rec = ExchangeFundingRecord {
        raw_event_id: "hyperliquid:1780100050000:ETH:0xhlfund1".into(),
        exchange: ExchangeId::Hyperliquid,
        symbol: "ETH/USDT".into(),
        funding_usd: dec!(2.00),
        settled_at_ms: ts + 50_000,
    };
    let req_ok = ReconcilerReportRequest {
        reconciler_id: "rec-1".into(),
        reported_at_ms: ts + 120_000,
        active_account_ids: vec!["binance-sim".into(), "hyperliquid-main".into()],
        settlement_scope: Scope::default(),
        accounts: vec![
            ReconcilerAccountPullPayload {
                pull: AccountLedgerPullResult {
                    account_id: "binance-sim".into(),
                    exchange: ExchangeId::Binance,
                    synced_at_ms: ts + 120_000,
                    sync_ok: true,
                    error_message: None,
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    positions: Vec::new(),
                    orders: Vec::new(),
                    trades: Vec::new(),
                },
                settlement: Some(Settlement::from_realized_pnl_and_funding(
                    "bn-id",
                    &bn_pnl,
                    Vec::new(),
                )),
                spot_balances: None,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                detected_fees: None,
            },
            ReconcilerAccountPullPayload {
                pull: AccountLedgerPullResult {
                    account_id: "hyperliquid-main".into(),
                    exchange: ExchangeId::Hyperliquid,
                    synced_at_ms: ts + 120_000,
                    sync_ok: true,
                    error_message: None,
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    positions: Vec::new(),
                    orders: Vec::new(),
                    trades: Vec::new(),
                },
                settlement: Some(Settlement::from_realized_pnl_and_funding(
                    "hl-id",
                    &hl_pnl,
                    vec![hl_fund_rec],
                )),
                spot_balances: None,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                detected_fees: None,
            },
        ],
        trigger_catalog_sync: false,
    };
    let ack = engine.ingest_reconciler_report(req_ok).await;
    assert!(ack.ok);
    assert!(
        !engine
            .rule_engine
            .get_instance("cross-venue-carry")
            .unwrap()
            .pause_new_orders,
        "Independent binance-sim and hyperliquid-main settlements must reconcile cleanly without cross-contamination"
    );

    // 3. 在真实 account sync 路径中给 binance-sim 注入 $1.00 差额 -> 必须自动触发 reconciliation_break 并冻结实例！
    let mut bad_bn_pnl = bn_pnl.clone();
    bad_bn_pnl.through_ms = ts + 125_000;
    bad_bn_pnl.trading_usd = dec!(4.00);
    bad_bn_pnl.net_usd = dec!(2.40);
    let req_bad = ReconcilerReportRequest {
        reconciler_id: "rec-1".into(),
        reported_at_ms: ts + 125_000,
        active_account_ids: vec!["binance-sim".into()],
        settlement_scope: Scope::default(),
        accounts: vec![ReconcilerAccountPullPayload {
            pull: AccountLedgerPullResult {
                account_id: "binance-sim".into(),
                exchange: ExchangeId::Binance,
                synced_at_ms: ts + 125_000,
                sync_ok: true,
                error_message: None,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                positions: Vec::new(),
                orders: Vec::new(),
                trades: Vec::new(),
            },
            settlement: Some(Settlement::from_realized_pnl_and_funding(
                "bn-id",
                &bad_bn_pnl,
                Vec::new(),
            )),
            spot_balances: None,
            perp_wallet_balance_usd: None,
            perp_equity_usd: None,
            perp_initial_margin_usd: None,
            detected_fees: None,
        }],
        trigger_catalog_sync: false,
    };
    let _ = engine.ingest_reconciler_report(req_bad).await;
    assert!(
        engine
            .rule_engine
            .get_instance("cross-venue-carry")
            .unwrap()
            .pause_new_orders,
        "Real ingest_reconciler_report path MUST auto-freeze affected instance on settlement mismatch"
    );
    assert!(engine
        .alert_mgr
        .recent_alerts()
        .iter()
        .any(|a| a.category == "reconciliation_break"));
}

#[test]
fn p0_c_startup_hydrates_over_2000_executions_without_truncation() {
    let dir = std::env::temp_dir().join(format!("arb_p0c_2120_{}", Uuid::new_v4()));
    let total_pairs = 1_060i64; // 2,120 executions (> 2,000!)
    let mut expected_net = Decimal::ZERO;
    {
        let cfg = ConfigManager::new_in_memory(SystemConfig::paper_sandbox_default());
        let engine = ArbitrageEngine::try_new_with_persistence(cfg, Some(&dir)).unwrap();
        engine
            .rule_engine
            .upsert_instance_cas(
                StrategyInstance {
                    instance_id: "high-freq-2120".into(),
                    name: "High Count Hydration".into(),
                    archetype: StrategyArchetype::QuantMtfTrendTrailing,
                    stage: InstanceLifecycleStage::CanaryLive,
                    enabled: true,
                    account_ids: vec!["bn-main".into()],
                    symbols: vec!["SOL/USDT".into()],
                    max_consecutive_losing_trades: 0,
                    max_drawdown_demotion_pct: Decimal::ZERO,
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let base_ts = 1_780_200_000_000i64;
        for i in 0..total_pairs {
            let rt_id = Uuid::new_v4();
            let entry = ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_id: rt_id,
                execution_instance_id: Some("high-freq-2120".into()),
                opportunity_id: rt_id,
                round_trip_id: rt_id,
                execution_role: ExecutionRole::Entry,
                cost_model_version: None,
                strategy: StrategyKind::Dislocation,
                summary: format!("e-{i}"),
                status: ExecutionStatus::Filled,
                notional_usd: dec!(100),
                calibrated_ev_usd: None,
                realized_pnl_usd: dec!(-0.01),
                total_fees_usd: dec!(0.01),
                leg_results: vec![make_leg("SOL/USDT", Side::Buy, Decimal::ONE, dec!(100), dec!(0.01))],
                rollback_results: Vec::new(),
                total_latency_us: 50,
                timestamp_ms: base_ts + i * 1_000,
                notes: "entry".into(),
            };
            let exit = ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_id: Uuid::new_v4(),
                execution_instance_id: Some("high-freq-2120".into()),
                opportunity_id: rt_id,
                round_trip_id: rt_id,
                execution_role: ExecutionRole::Exit,
                cost_model_version: None,
                strategy: StrategyKind::Dislocation,
                summary: format!("x-{i}"),
                status: ExecutionStatus::Filled,
                notional_usd: dec!(100.05),
                calibrated_ev_usd: None,
                realized_pnl_usd: dec!(0.04),
                total_fees_usd: dec!(0.01),
                leg_results: vec![make_leg(
                    "SOL/USDT",
                    Side::Sell,
                    Decimal::ONE,
                    dec!(100.05),
                    dec!(0.01),
                )],
                rollback_results: Vec::new(),
                total_latency_us: 50,
                timestamp_ms: base_ts + i * 1_000 + 500,
                notes: format!("[CLOSE_DIRECTIONAL:{rt_id}:TP]"),
            };
            expected_net += dec!(0.03);
            engine.db.insert_execution(&entry).unwrap();
            engine.db.insert_execution(&exit).unwrap();
        }
    }

    // 重启 ArbitrageEngine（不手工调 rebuild），必须自动无上限加载全部 2,120 条成交与 1,060 条闭环
    let cfg2 = ConfigManager::new_in_memory(SystemConfig::paper_sandbox_default());
    let engine2 = ArbitrageEngine::try_new_with_persistence(cfg2, Some(&dir)).unwrap();
    let proj = engine2
        .rule_engine
        .round_trip_ledger()
        .project_instance("high-freq-2120");
    assert_eq!(proj.trades_count, (total_pairs * 2) as u64);
    assert_eq!(proj.closed_round_trips_count, total_pairs as u64);
    assert_eq!(proj.realized_pnl_usd, expected_net.round_dp(4));
    assert_eq!(engine2.db.load_round_trips().unwrap().len(), total_pairs as usize);
    let inst2 = engine2.rule_engine.get_instance("high-freq-2120").unwrap();
    assert_eq!(inst2.trades_count, (total_pairs * 2) as u64);
    assert_eq!(inst2.realized_pnl_usd, expected_net.round_dp(4));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn p0_d_authoritative_funding_handles_post_close_sync_orphan_quarantine_and_restart_idempotency()
{
    use arb_ledger::round_trip::UNATTRIBUTED_INSTANCE_ID;
    use arb_ledger::{
        AccountLedgerPullResult, ExchangeFundingRecord, ReconcilerAccountPullPayload,
        ReconcilerReportRequest, Scope, Settlement,
    };

    let dir = std::env::temp_dir().join(format!("arb_p0d_fund_{}", Uuid::new_v4()));
    let rt_id = Uuid::new_v4();
    let open_ts = 1_780_300_000_000i64;
    let in_hold_funding_ts = open_ts + 3_600_000;
    let close_ts = open_ts + 7_200_000;
    let post_close_orphan_ts = close_ts + 300_000; // 平仓 5 分钟后的外部资金费（不可错归给已平仓位）

    let delayed_rec = ExchangeFundingRecord {
        raw_event_id: "binance:FUNDING_FEE:900001".into(),
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT".into(),
        funding_usd: dec!(3.50),
        settled_at_ms: in_hold_funding_ts,
    };
    let orphan_rec = ExchangeFundingRecord {
        raw_event_id: "binance:FUNDING_FEE:900002".into(),
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT".into(),
        funding_usd: dec!(-1.25),
        settled_at_ms: post_close_orphan_ts,
    };

    {
        let cfg = ConfigManager::new_in_memory(SystemConfig::paper_sandbox_default());
        let engine = ArbitrageEngine::try_new_with_persistence(cfg, Some(&dir)).unwrap();
        engine
            .rule_engine
            .upsert_instance_cas(
                StrategyInstance {
                    instance_id: "funding-p0d".into(),
                    name: "Funding Carry P0-D".into(),
                    archetype: StrategyArchetype::DerivativesFundingLifecycle,
                    stage: InstanceLifecycleStage::ProductionLive,
                    enabled: true,
                    account_ids: vec!["binance-sim".into()],
                    symbols: vec!["BTC/USDT".into()],
                    ..Default::default()
                },
                None,
            )
            .unwrap();

        let entry = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: rt_id,
            execution_instance_id: Some("funding-p0d".into()),
            opportunity_id: rt_id,
            round_trip_id: rt_id,
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::FundingRate,
            summary: "entry".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(1000),
            calibrated_ev_usd: None,
            realized_pnl_usd: dec!(-0.50),
            total_fees_usd: dec!(0.50),
            leg_results: vec![make_leg_with_account(
                ExchangeId::Binance,
                Some("binance-sim"),
                "BTC/USDT",
                Side::Sell,
                dec!(0.01),
                dec!(100000),
                dec!(0.50),
            )],
            rollback_results: Vec::new(),
            total_latency_us: 100,
            timestamp_ms: open_ts,
            notes: "entry".into(),
        };
        let exit = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            execution_instance_id: Some("funding-p0d".into()),
            opportunity_id: rt_id,
            round_trip_id: rt_id,
            execution_role: ExecutionRole::Exit,
            cost_model_version: None,
            strategy: StrategyKind::FundingRate,
            summary: "exit".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(1000),
            calibrated_ev_usd: None,
            realized_pnl_usd: dec!(-0.50),
            total_fees_usd: dec!(0.50),
            leg_results: vec![make_leg_with_account(
                ExchangeId::Binance,
                Some("binance-sim"),
                "BTC/USDT",
                Side::Buy,
                dec!(0.01),
                dec!(100000),
                dec!(0.50),
            )],
            rollback_results: Vec::new(),
            total_latency_us: 100,
            timestamp_ms: close_ts,
            notes: format!("[CLOSE_POSITION:{rt_id}]"),
        };
        engine
            .rule_engine
            .record_instance_execution("funding-p0d", &entry, true);
        engine.db.insert_execution(&entry).unwrap();
        engine
            .rule_engine
            .record_instance_execution("funding-p0d", &exit, true);
        engine.db.insert_execution(&exit).unwrap();

        // 场景 A + B：闭环已平仓后才同步到两笔资金费（一笔发生在持仓期间，一笔发生在平仓 5 分钟后）
        let pnl = RealizedLedgerPnl {
            start_ms: open_ts - 1_000,
            through_ms: post_close_orphan_ts + 1_000,
            trading_usd: Decimal::ZERO,
            funding_usd: dec!(2.25),
            fees_usd: dec!(1.00),
            net_usd: dec!(1.25),
            venues: vec![ExchangeId::Binance],
        };
        let mk_req = || ReconcilerReportRequest {
            reconciler_id: "rec-p0d".into(),
            reported_at_ms: post_close_orphan_ts + 1_000,
            active_account_ids: vec!["binance-sim".into()],
            settlement_scope: Scope::default(),
            accounts: vec![ReconcilerAccountPullPayload {
                pull: AccountLedgerPullResult {
                    account_id: "binance-sim".into(),
                    exchange: ExchangeId::Binance,
                    synced_at_ms: post_close_orphan_ts + 1_000,
                    sync_ok: true,
                    error_message: None,
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    positions: Vec::new(),
                    orders: Vec::new(),
                    trades: Vec::new(),
                },
                settlement: Some(Settlement::from_realized_pnl_and_funding(
                    "bn-id",
                    &pnl,
                    vec![delayed_rec.clone(), orphan_rec.clone()],
                )),
                spot_balances: None,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                detected_fees: None,
            }],
            trigger_catalog_sync: false,
        };
        // 连续重复同步 2 次验证幂等
        let _ = engine.ingest_reconciler_report(mk_req()).await;
        let _ = engine.ingest_reconciler_report(mk_req()).await;

        let proj = engine
            .rule_engine
            .round_trip_ledger()
            .project_instance("funding-p0d");
        // 已平仓闭环必须收到 +3.50 延迟资金费（net = 3.50 - 1.00 = +2.50），且不被平仓后的 -1.25 孤儿资金费污染！
        assert_eq!(proj.total_funding_usd, dec!(3.5000));
        assert_eq!(proj.realized_pnl_usd, dec!(2.5000));

        let rts = engine.rule_engine.round_trip_ledger().list_round_trips();
        let orphan_rt = rts
            .iter()
            .find(|r| r.instance_id == UNATTRIBUTED_INSTANCE_ID)
            .expect("post-close orphan funding must be quarantined under UNATTRIBUTED_INSTANCE_ID");
        assert_eq!(orphan_rt.status, RoundTripStatus::Ambiguous);
        assert!(orphan_rt
            .ambiguity_reason
            .as_deref()
            .unwrap_or_default()
            .contains("orphan_funding_without_entry"));
    }

    // 场景 C：重启后恢复 + 再次幂等重放，零重复、零丢失
    let cfg2 = ConfigManager::new_in_memory(SystemConfig::paper_sandbox_default());
    let engine2 = ArbitrageEngine::try_new_with_persistence(cfg2, Some(&dir)).unwrap();
    let proj2 = engine2
        .rule_engine
        .round_trip_ledger()
        .project_instance("funding-p0d");
    assert_eq!(proj2.total_funding_usd, dec!(3.5000));
    assert_eq!(proj2.realized_pnl_usd, dec!(2.5000));
    assert_eq!(
        engine2
            .rule_engine
            .round_trip_ledger()
            .list_funding_events()
            .len(),
        2
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn p0_e_migration_0003_wipes_historical_uncalibrated_ev_to_null() {
    let sql = include_str!("../migrations/0003_v7_round_trip_ledger.sql");
    let rename_pos = sql
        .find("RENAME COLUMN expected_profit_usd TO calibrated_ev_usd")
        .expect("0003 migration must rename expected_profit_usd to calibrated_ev_usd");
    let wipe_pos = sql
        .find("UPDATE arb_v7_opportunities SET calibrated_ev_usd = NULL")
        .expect("0003 migration must clear historical calibrated_ev_usd values to NULL");
    assert!(
        wipe_pos > rename_pos,
        "UPDATE calibrated_ev_usd = NULL must execute after column rename"
    );

    // 验证未校准的 ArbitrageOpportunity 派生 calibrated_ev_usd 恒为 None
    let opp = arb_types::ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
        route_key: "spatial:BTC/USDT:binance:okx".into(),
        summary: "legacy".into(),
        raw_spread_bps: dec!(25),
        estimated_cost_bps: dec!(10),
        factor_score_bps: dec!(15),
        edge_estimate: None,
        notional_usd: dec!(1000),
        annualized_yield_pct: None,
        legs: Vec::new(),
        detected_at_ms: 1_780_000_000_000,
        intent_kind: arb_types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    assert_eq!(opp.calibrated_ev_usd(), None);
}

#[test]
fn p0_1_harvest_cost_table_requires_auth_fee_microstructure_and_isolates_maker_taker() {
    let cfg = SystemConfig::paper_sandbox_default();
    let engine = ArbitrageEngine::try_new_with_persistence(
        ConfigManager::new_in_memory(cfg),
        None,
    )
    .unwrap();
    let now_ms = 1_780_000_000_000i64;
    let mut executions = Vec::new();

    for i in 0..25i64 {
        let rt_id = Uuid::new_v4();
        let taker_leg = LegExecutionResult {
            leg_index: 0,
            client_order_id: "cid-taker-0".into(),
            exchange: ExchangeId::Okx,
            account_id: Some("okx-main".into()),
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Spot,
            side: Side::Buy,
            requested_qty: dec!(5),
            filled_qty: dec!(5),
            avg_fill_price: dec!(100.06),
            fee_usd: dec!(0.25),
            authoritative_fee_usd: Some(dec!(0.25)),
            quote_to_usd_fx: Some(Decimal::ONE),
            fee_in_base_qty: Decimal::ZERO,
            exchange_order_id: Some(format!("ex-tk-{i}")),
            latency_us: 100,
            success: true,
            certainty: OrderDeliveryCertainty::Confirmed,
            is_rollback: false,
            error: None,
            execution_microstructure: Some(arb_types::LegExecutionMicrostructure {
                order_type: arb_types::OrderType::IocLimit,
                decision_expected_price: dec!(100.02),
                decision_best_bid: dec!(99.98),
                decision_best_ask: dec!(100.02),
                book_vwap_price: dec!(100.04),
                fill_best_bid: Some(dec!(99.98)),
                fill_best_ask: Some(dec!(100.02)),
            }),
        };
        let maker_leg = LegExecutionResult {
            leg_index: 1,
            client_order_id: "cid-maker-1".into(),
            exchange: ExchangeId::Okx,
            account_id: Some("okx-main".into()),
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Spot,
            side: Side::Buy,
            requested_qty: dec!(5),
            filled_qty: dec!(5),
            avg_fill_price: dec!(99.98),
            fee_usd: dec!(0.05),
            authoritative_fee_usd: Some(dec!(0.05)),
            quote_to_usd_fx: Some(Decimal::ONE),
            fee_in_base_qty: Decimal::ZERO,
            exchange_order_id: Some(format!("ex-mk-{i}")),
            latency_us: 120,
            success: true,
            certainty: OrderDeliveryCertainty::Confirmed,
            is_rollback: false,
            error: None,
            execution_microstructure: Some(arb_types::LegExecutionMicrostructure {
                order_type: arb_types::OrderType::PostOnly,
                decision_expected_price: dec!(99.98),
                decision_best_bid: dec!(99.98),
                decision_best_ask: dec!(100.02),
                book_vwap_price: dec!(99.98),
                fill_best_bid: Some(dec!(99.95)),
                fill_best_ask: Some(dec!(99.99)),
            }),
        };
        // 缺少 authoritative_fee_usd 或缺少 execution_microstructure 的残缺腿必须被 Fail-Closed 丢弃
        let mut no_auth_fee_leg = taker_leg.clone();
        no_auth_fee_leg.exchange = ExchangeId::Bybit;
        no_auth_fee_leg.authoritative_fee_usd = None;
        let mut no_micro_leg = taker_leg.clone();
        no_micro_leg.exchange = ExchangeId::Hyperliquid;
        no_micro_leg.execution_microstructure = None;

        executions.push(ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            execution_instance_id: Some("inst-harvest".into()),
            opportunity_id: rt_id,
            round_trip_id: rt_id,
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::Spatial,
            summary: "harvest".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(1000),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.60),
            leg_results: vec![taker_leg, maker_leg, no_auth_fee_leg, no_micro_leg],
            rollback_results: Vec::new(),
            total_latency_us: 220,
            timestamp_ms: now_ms + i * 1_000,
            notes: String::new(),
        });
    }

    let table = engine
        .rule_engine
        .harvest_cost_table_from_executions("harvest_v1", now_ms + 86_400_000, &executions, now_ms)
        .expect("harvest cost table");
    let bucket = arb_types::NotionalBucket::classify(dec!(500)).unwrap();
    let taker_key = arb_types::CostBucketKey::new(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        Side::Buy,
        arb_types::OrderType::IocLimit,
        bucket,
    );
    let maker_key = arb_types::CostBucketKey::new(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        Side::Buy,
        arb_types::OrderType::PostOnly,
        bucket,
    );
    let taker_stats = table.buckets.get(&taker_key).expect("taker bucket");
    let maker_stats = table.buckets.get(&maker_key).expect("maker bucket");
    assert_eq!(taker_stats.sample_n, 25);
    assert_eq!(maker_stats.sample_n, 25);
    assert!(
        taker_stats.spread_impact_p90_bps > Decimal::ZERO
            && taker_stats.slippage_p90_bps > Decimal::ZERO,
        "Taker bucket must capture non-zero spread/impact and slippage: {:?}",
        taker_stats
    );
    assert!(
        maker_stats.fee_p90_bps < taker_stats.fee_p90_bps,
        "PostOnly maker bucket must stay isolated from IocLimit taker bucket"
    );
    // 缺少权威费或微观结构的 Bybit / Hyperliquid 腿不得入表
    assert!(!table
        .buckets
        .keys()
        .any(|k| k.exchange == ExchangeId::Bybit || k.exchange == ExchangeId::Hyperliquid));
}

#[tokio::test]
async fn p0_1_real_position_manager_exit_captures_microstructure_and_harvests_round_trip_buckets() {
    use arb_oms::positions::PositionManager;
    use arb_state::store::MarketStore;
    use arb_types::{
        ArbitrageOpportunity, FeedSource, OpportunityIntentKind, OrderBookSnapshot, OrderRequest,
        PlannedLeg, PriceLevel,
    };
    use arb_venues::execution::ExchangeExecutor;
    use async_trait::async_trait;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    /// 故意不返回 execution_microstructure 的模拟交易所执行器，验证由 PositionManager::execute_scoped_exit_leg 自身完成微观结构采集。
    struct ConfirmedExitExecutor;
    #[async_trait]
    impl ExchangeExecutor for ConfirmedExitExecutor {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            let fill_px = match req.side {
                Side::Buy => dec!(100.04),
                Side::Sell => dec!(99.96),
            };
            LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id,
                exchange: req.exchange,
                account_id: Some("bn-main".into()),
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: req.quantity,
                avg_fill_price: fill_px,
                fee_usd: dec!(0.25),
                authoritative_fee_usd: Some(dec!(0.25)),
                quote_to_usd_fx: Some(Decimal::ONE),
                fee_in_base_qty: Decimal::ZERO,
                exchange_order_id: Some(format!("ex-exit-{leg_index}")),
                latency_us: 150,
                success: true,
                certainty: OrderDeliveryCertainty::Confirmed,
                is_rollback: req.is_rollback,
                error: None,
                execution_microstructure: None,
            }
        }
    }

    let now_ms = 1_780_000_000_000i64;
    let store = MarketStore::new();
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".into(),
        instrument: InstrumentType::Perp,
        bids: vec![
            PriceLevel::new(dec!(99.98), dec!(50)),
            PriceLevel::new(dec!(99.95), dec!(50)),
        ],
        asks: vec![
            PriceLevel::new(dec!(100.02), dec!(50)),
            PriceLevel::new(dec!(100.05), dec!(50)),
        ],
        timestamp_ms: now_ms,
        sequence: 1,
        source: FeedSource::Simulated,
    });

    let pm = PositionManager::new_in_memory();
    let exec: Arc<dyn ExchangeExecutor> = Arc::new(ConfirmedExitExecutor);
    let cfg = SystemConfig::paper_sandbox_default();
    let engine = ArbitrageEngine::try_new_with_persistence(
        ConfigManager::new_in_memory(cfg),
        None,
    )
    .unwrap();

    let mut all_reports = Vec::new();
    for i in 0..25i64 {
        let rt_id = Uuid::new_v4();
        let entry_report = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            execution_instance_id: Some("pm-exit-harvest".into()),
            opportunity_id: rt_id,
            round_trip_id: rt_id,
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::Dislocation,
            summary: "entry".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(500),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.25),
            leg_results: vec![LegExecutionResult {
                leg_index: 0,
                client_order_id: "cid-0".into(),
                exchange: ExchangeId::Binance,
                account_id: Some("bn-main".into()),
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(5),
                filled_qty: dec!(5),
                avg_fill_price: dec!(100.04),
                fee_usd: dec!(0.25),
                authoritative_fee_usd: Some(dec!(0.25)),
                quote_to_usd_fx: Some(Decimal::ONE),
                fee_in_base_qty: Decimal::ZERO,
                exchange_order_id: Some(format!("ent-{i}")),
                latency_us: 100,
                success: true,
                certainty: OrderDeliveryCertainty::Confirmed,
                is_rollback: false,
                error: None,
                execution_microstructure: Some(arb_types::LegExecutionMicrostructure {
                    order_type: arb_types::OrderType::IocLimit,
                    decision_expected_price: dec!(100.02),
                    decision_best_bid: dec!(99.98),
                    decision_best_ask: dec!(100.02),
                    book_vwap_price: dec!(100.02),
                    fill_best_bid: Some(dec!(99.98)),
                    fill_best_ask: Some(dec!(100.02)),
                }),
            }],
            rollback_results: Vec::new(),
            total_latency_us: 100,
            timestamp_ms: now_ms + i * 1_000,
            notes: String::new(),
        };
        let opp = ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: rt_id,
            strategy: StrategyKind::Dislocation,
            algorithm: arb_types::AlgorithmId::QuantMtfTrendTrailing,
            route_key: "quant_mtf_trend_trailing:SOL/USDT:binance".into(),
            summary: "pm exit test".into(),
            raw_spread_bps: dec!(25),
            estimated_cost_bps: dec!(10),
            factor_score_bps: dec!(15),
            edge_estimate: None,
            notional_usd: dec!(500),
            annualized_yield_pct: None,
            legs: vec![PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(100.02),
                quantity: dec!(5),
                client_order_id: None,
                reduce_only: false,
            }],
            detected_at_ms: now_ms + i * 1_000,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        pm.record_directional_quant_entry(&opp, &entry_report);
        all_reports.push(entry_report);

        let (closed_reports, remaining) = pm
            .force_close_directional_positions_with_vault(
                None,
                None,
                None,
                (true, true),
                &store,
                Arc::clone(&exec),
                None,
                &BTreeMap::new(),
                "TEST_EXIT",
            )
            .await;
        assert_eq!(remaining, 0);
        assert_eq!(closed_reports.len(), 1);
        assert!(
            closed_reports[0].leg_results[0]
                .execution_microstructure
                .is_some(),
            "PositionManager exit path MUST capture execution_microstructure"
        );
        all_reports.extend(closed_reports);
    }

    let table = engine
        .rule_engine
        .harvest_cost_table_from_executions(
            "pm_round_trip_v1",
            now_ms + 86_400_000,
            &all_reports,
            now_ms,
        )
        .expect("harvest entry + real PositionManager exit cost table");
    let rt_est = table
        .estimate_round_trip(
            &[arb_types::CostLegQuery {
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Perp,
                entry_side: Side::Buy,
                entry_order_type: arb_types::OrderType::IocLimit,
                exit_order_type: arb_types::OrderType::IocLimit,
                round_trip: true,
                leg_weight: Decimal::ONE,
                leg_notional_usd: dec!(500),
            }],
            dec!(500),
            now_ms,
        )
        .expect("round_trip=true MUST succeed with both entry Buy and real PM exit Sell buckets");
    assert!(rt_est.p90_bps > Decimal::ZERO);
    assert!(rt_est.spread_impact_p90_bps > Decimal::ZERO);
}

fn build_test_live_ws_pair(
    seq: u64,
    ts_ms: i64,
    symbol: &str,
    buy_bid: Decimal,
    buy_ask: Decimal,
    sell_bid: Decimal,
    sell_ask: Decimal,
) -> (
    arb_control_plane::rules::CapturedLiveWsDepthFrame,
    arb_control_plane::rules::CapturedLiveWsDepthFrame,
) {
    let mk_frame = |exchange: ExchangeId,
                    channel: &str,
                    bid0: Decimal,
                    ask0: Decimal,
                    b_qtys: [Decimal; 5],
                    a_qtys: [Decimal; 5]| {
        let bids = vec![
            arb_types::PriceLevel::new(bid0, b_qtys[0]),
            arb_types::PriceLevel::new(bid0 - dec!(0.01), b_qtys[1]),
            arb_types::PriceLevel::new(bid0 - dec!(0.02), b_qtys[2]),
            arb_types::PriceLevel::new(bid0 - dec!(0.04), b_qtys[3]),
            arb_types::PriceLevel::new(bid0 - dec!(0.07), b_qtys[4]),
        ];
        let asks = vec![
            arb_types::PriceLevel::new(ask0, a_qtys[0]),
            arb_types::PriceLevel::new(ask0 + dec!(0.01), a_qtys[1]),
            arb_types::PriceLevel::new(ask0 + dec!(0.02), a_qtys[2]),
            arb_types::PriceLevel::new(ask0 + dec!(0.04), a_qtys[3]),
            arb_types::PriceLevel::new(ask0 + dec!(0.07), a_qtys[4]),
        ];
        let wire_bids: Vec<[String; 2]> = bids
            .iter()
            .map(|l| [l.price.normalize().to_string(), l.quantity.normalize().to_string()])
            .collect();
        let wire_asks: Vec<[String; 2]> = asks
            .iter()
            .map(|l| [l.price.normalize().to_string(), l.quantity.normalize().to_string()])
            .collect();
        let wire_json = if exchange == ExchangeId::Okx {
            serde_json::json!({
                "arg": { "channel": channel, "instId": symbol.replace('/', "-") },
                "data": [{
                    "bids": wire_bids,
                    "asks": wire_asks,
                    "seqId": seq,
                    "ts": ts_ms.to_string(),
                }]
            })
        } else {
            serde_json::json!({
                "lastUpdateId": seq,
                "bids": wire_bids,
                "asks": wire_asks,
            })
        };
        let snapshot = arb_types::OrderBookSnapshot {
            exchange,
            symbol: symbol.to_string(),
            instrument: InstrumentType::Spot,
            bids,
            asks,
            timestamp_ms: ts_ms,
            sequence: seq,
            source: arb_types::FeedSource::LiveWs,
        };
        arb_control_plane::rules::CapturedLiveWsDepthFrame {
            snapshot,
            ws_channel: channel.to_string(),
            recv_ts_us: ts_ms * 1_000 + 850,
            raw_ws_payload: serde_json::to_vec(&wire_json).unwrap(),
        }
    };
    (
        mk_frame(
            ExchangeId::Okx,
            "books5",
            buy_bid,
            buy_ask,
            [dec!(108.4), dec!(92.6), dec!(115.2), dec!(84.8), dec!(121.0)],
            [dec!(104.1), dec!(96.9), dec!(118.0), dec!(88.5), dec!(112.5)],
        ),
        mk_frame(
            ExchangeId::Binance,
            "depth5@100ms",
            sell_bid,
            sell_ask,
            [dec!(111.3), dec!(89.7), dec!(119.0), dec!(86.2), dec!(114.8)],
            [dec!(102.6), dec!(98.4), dec!(121.0), dec!(87.1), dec!(110.9)],
        ),
    )
}

#[test]
fn t4_server_executed_raw_l2_validation_seal_append_only_restart_and_revocation() {
    let dir_path = std::env::temp_dir().join(format!("arb_t4_vs_test_{}", Uuid::new_v4()));
    let datasets_root = dir_path.join("raw_l2_datasets");
    let ds_dir = datasets_root.join("sol_spatial_l2_v1");
    std::fs::create_dir_all(&ds_dir).expect("create dataset dir");

    let now_ms = 1_780_000_000_000i64;
    let model_hash = "sha256:t4_verified_spatial_v1";
    let cost_ver = "vip0_empirical_v1";
    let report_id = "wfo-server-2026-12-18";

    // 生成真实多档 L2 JSONL 分片：跨 45 天（900 帧 × 4_320_000ms），含高/中/低波动分布，使各折夏普位于有限非截断区间且 IS/OOS 排序一致
    let t_start = now_ms - 46 * 86_400_000i64;
    let mut paired_frames = Vec::with_capacity(900);
    for i in 0..900i64 {
        let fold_idx = i / 180;
        let spread_offset = match i % 5 {
            0 => dec!(0.14) + Decimal::from(fold_idx) * dec!(0.02),
            1 => dec!(0.22) + Decimal::from(fold_idx) * dec!(0.03),
            2 => dec!(0.40) + Decimal::from(fold_idx) * dec!(0.05),
            3 => dec!(0.85) + Decimal::from(fold_idx) * dec!(0.08),
            _ => dec!(1.40) + Decimal::from(fold_idx) * dec!(0.12),
        };
        paired_frames.push(build_test_live_ws_pair(
            (i + 1) as u64,
            t_start + i * 4_320_000,
            "SOL/USDT",
            dec!(99.98),
            dec!(100.00),
            dec!(100.00) + spread_offset,
            dec!(100.02) + spread_offset,
        ));
    }
    let _ = ds_dir;

    let saved_report_sha: String;

    // 1. 首次启动：登记经验成本表 -> 服务端受控采集并封签 RawL2 -> 执行验证并签发 HMAC 封条 -> 登记模型 -> 绑定实例
    {
        let cfg = SystemConfig::paper_sandbox_default();
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg),
            Some(dir_path.as_path()),
        );
        engine
            .rule_engine
            .set_raw_l2_datasets_root(datasets_root.clone());
        engine
            .rule_engine
            .ingest_live_ws_raw_l2_dataset(
                "sol_spatial_l2_v1",
                "sess-t4-001",
                "live_ws_l2://okx+binance/sol_usdt_depth5",
                &paired_frames,
                now_ms,
            )
            .expect("ingest sol_spatial_l2_v1");

        let inst = StrategyInstance {
            instance_id: "live-t4-spatial-01".into(),
            name: "T4 Spatial".into(),
            archetype: StrategyArchetype::SpatialTakerTaker,
            stage: InstanceLifecycleStage::CanaryLive,
            enabled: true,
            pause_new_orders: false,
            ..Default::default()
        };
        engine.rule_engine.upsert_instance_cas(inst, None).unwrap();

        // 通过真实成交采集生成带服务端 CSPRNG HMAC 封条的经验成本表（彻底禁止无溯源人工注册）
        let mut harvest_execs = Vec::new();
        for i in 0..25i64 {
            let rt_id = Uuid::new_v4();
            let leg_okx = LegExecutionResult {
                leg_index: 0,
                client_order_id: "cid-okx-0".into(),
                exchange: ExchangeId::Okx,
                account_id: Some("okx-main".into()),
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                requested_qty: dec!(10),
                filled_qty: dec!(10),
                avg_fill_price: dec!(100.00),
                fee_usd: dec!(0.25),
                authoritative_fee_usd: Some(dec!(0.25)),
                quote_to_usd_fx: Some(Decimal::ONE),
                fee_in_base_qty: Decimal::ZERO,
                exchange_order_id: Some(format!("h-okx-{i}")),
                latency_us: 80,
                success: true,
                certainty: OrderDeliveryCertainty::Confirmed,
                is_rollback: false,
                error: None,
                execution_microstructure: Some(arb_types::LegExecutionMicrostructure {
                    order_type: arb_types::OrderType::IocLimit,
                    decision_expected_price: dec!(100.00),
                    decision_best_bid: dec!(99.98),
                    decision_best_ask: dec!(100.00),
                    book_vwap_price: dec!(100.00),
                    fill_best_bid: Some(dec!(99.98)),
                    fill_best_ask: Some(dec!(100.00)),
                }),
            };
            let leg_bn = LegExecutionResult {
                leg_index: 1,
                client_order_id: "cid-bn-1".into(),
                exchange: ExchangeId::Binance,
                account_id: Some("bn-main".into()),
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Sell,
                requested_qty: dec!(10),
                filled_qty: dec!(10),
                avg_fill_price: dec!(100.00),
                fee_usd: dec!(0.25),
                authoritative_fee_usd: Some(dec!(0.25)),
                quote_to_usd_fx: Some(Decimal::ONE),
                fee_in_base_qty: Decimal::ZERO,
                exchange_order_id: Some(format!("h-bn-{i}")),
                latency_us: 80,
                success: true,
                certainty: OrderDeliveryCertainty::Confirmed,
                is_rollback: false,
                error: None,
                execution_microstructure: Some(arb_types::LegExecutionMicrostructure {
                    order_type: arb_types::OrderType::IocLimit,
                    decision_expected_price: dec!(100.00),
                    decision_best_bid: dec!(100.00),
                    decision_best_ask: dec!(100.02),
                    book_vwap_price: dec!(100.00),
                    fill_best_bid: Some(dec!(100.00)),
                    fill_best_ask: Some(dec!(100.02)),
                }),
            };
            harvest_execs.push(ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_id: Uuid::new_v4(),
                execution_instance_id: Some("live-t4-spatial-01".into()),
                opportunity_id: rt_id,
                round_trip_id: rt_id,
                execution_role: ExecutionRole::Atomic,
                cost_model_version: None,
                strategy: StrategyKind::Spatial,
                summary: "harvest".into(),
                status: ExecutionStatus::Filled,
                notional_usd: dec!(1000),
                calibrated_ev_usd: None,
                realized_pnl_usd: Decimal::ZERO,
                total_fees_usd: dec!(0.50),
                leg_results: vec![leg_okx, leg_bn],
                rollback_results: Vec::new(),
                total_latency_us: 160,
                timestamp_ms: now_ms + i * 1_000,
                notes: String::new(),
            });
        }
        // 拒绝样本不足 (< 20) 的采集成本表
        assert!(engine
            .rule_engine
            .harvest_cost_table_from_executions(
                cost_ver,
                now_ms + 86_400_000,
                &harvest_execs[..2],
                now_ms,
            )
            .is_err());

        let harvested_table = engine
            .rule_engine
            .harvest_cost_table_from_executions(
                cost_ver,
                now_ms + 86_400_000,
                &harvest_execs,
                now_ms,
            )
            .expect("harvest sealed cost table");
        assert!(harvested_table
            .provenance
            .as_ref()
            .is_some_and(|p| p.server_seal_hmac.starts_with("hmac-sha256:")));
        // P1 append-only: 重复采集同版本成本表必须失败
        assert!(engine
            .rule_engine
            .harvest_cost_table_from_executions(
                cost_ver,
                now_ms + 86_400_000,
                &harvest_execs,
                now_ms,
            )
            .is_err());

        // P0-4 无溯源人工低成本表拒绝测试：即使强行塞入 25 样本低 P90 手工成本表，execute_and_seal_validation_run 必须拒绝！
        let mut fake_low_cost = harvested_table.clone();
        fake_low_cost.version = "manual_unprovenanced_low_v1".into();
        fake_low_cost.provenance = None;
        {
            let mut vs = engine.rule_engine.validation_store_snapshot();
            vs.register_cost_table(fake_low_cost).unwrap();
            engine.rule_engine.replace_validation_store(vs);
        }
        let manual_cost_run_req = arb_control_plane::rules::ExecuteValidationRunRequest {
            report_id: "manual-cost-rep".into(),
            algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
            cost_model_version: "manual_unprovenanced_low_v1".into(),
            dataset_name: "sol_spatial_l2_v1".into(),
            symbol: "SOL/USDT".into(),
            initial_capital_usd: dec!(50_000),
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 0,
            folds: 4,
            purge_ms: 0,
            holdout_fraction: 0.20,
        };
        assert!(
            engine
                .rule_engine
                .execute_and_seal_validation_run(manual_cost_run_req, now_ms)
                .is_err(),
            "Unprovenanced manual cost table MUST NOT drive a server-sealed validation PASS"
        );

        // P0-4 路径穿越与 folds 上限防护
        let bad_path_req = arb_control_plane::rules::ExecuteValidationRunRequest {
            report_id: "bad-path-rep".into(),
            algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
            cost_model_version: cost_ver.into(),
            dataset_name: "../escape".into(),
            symbol: "SOL/USDT".into(),
            initial_capital_usd: dec!(50_000),
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 0,
            folds: 4,
            purge_ms: 0,
            holdout_fraction: 0.20,
        };
        assert!(engine
            .rule_engine
            .execute_and_seal_validation_run(bad_path_req, now_ms)
            .is_err());

        let too_many_folds_req = arb_control_plane::rules::ExecuteValidationRunRequest {
            report_id: "too-many-folds".into(),
            algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
            cost_model_version: cost_ver.into(),
            dataset_name: "sol_spatial_l2_v1".into(),
            symbol: "SOL/USDT".into(),
            initial_capital_usd: dec!(50_000),
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 0,
            folds: 20,
            purge_ms: 0,
            holdout_fraction: 0.20,
        };
        assert!(engine
            .rule_engine
            .execute_and_seal_validation_run(too_many_folds_req, now_ms)
            .is_err());

        // 合法服务端受控 RawL2 验证运行并签封（horizon_ms 与 min/max notional 均由实际 OOS 成交推导）
        let run_req = arb_control_plane::rules::ExecuteValidationRunRequest {
            report_id: report_id.into(),
            algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
            cost_model_version: cost_ver.into(),
            dataset_name: "sol_spatial_l2_v1".into(),
            symbol: "SOL/USDT".into(),
            initial_capital_usd: dec!(5_000_000),
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 0,
            folds: 4,
            purge_ms: 0,
            holdout_fraction: 0.20,
        };
        let sealed = engine
            .rule_engine
            .execute_and_seal_validation_run(run_req.clone(), now_ms)
            .expect("server-executed RawL2 validation run must pass and seal");
        assert!(sealed.is_promotable);
        assert!(sealed.provenance.server_seal_hmac.starts_with("hmac-sha256:"));
        assert_eq!(sealed.provenance.dataset_shards.len(), 1);
        assert!(sealed.calibration_bins.len() >= 2);
        assert!(sealed.min_notional_usd > Decimal::ZERO && sealed.max_notional_usd >= sealed.min_notional_usd);
        assert!(sealed.horizon_ms >= 1_000 && sealed.horizon_ms <= 60_000);
        assert_eq!(sealed.allowed_symbols, vec!["SOL/USDT".to_string()]);
        assert_eq!(
            sealed.allowed_venues,
            vec![ExchangeId::Binance, ExchangeId::Okx]
        );
        saved_report_sha = sealed.report_sha256.clone();

        // P1 append-only: 重复 report_id 必须拒绝
        assert!(engine
            .rule_engine
            .execute_and_seal_validation_run(run_req, now_ms)
            .is_err());

        // P0-4 伪造封条拒绝测试：强行塞入未由本服务端私钥签封的伪造报告，register_validation_model 必须拒绝
        let mut forged = sealed.clone();
        forged.report_id = "forged-report-01".into();
        forged.provenance.server_seal_hmac = format!("hmac-sha256:{}", "aa".repeat(32));
        forged = forged.with_canonical_sha256();
        let forged_sha = forged.report_sha256.clone();
        {
            let mut vs = engine.rule_engine.validation_store_snapshot();
            vs.register_report(forged).unwrap();
            engine.rule_engine.replace_validation_store(vs);
        }
        let forged_model = arb_types::ApprovedModelRecord {
            model_id: "forged-model".into(),
            model_hash: "sha256:forged_model".into(),
            algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
            strategy_code_sha256: String::new(),
            strategy_params_hash: String::new(),
            strategy_config_hash: String::new(),
            runtime_strategy_cfg_sha256: String::new(),
            cost_model_version: cost_ver.into(),
            cost_table_origin: arb_types::CostTableOrigin::LiveExecutionHarvest,
            data_fidelity: arb_types::DataFidelity::RawL2,
            valid_until_ms: now_ms + 86_400_000,
            min_sample_n: 100,
            min_independent_clusters: 30,
            allowed_regimes: Vec::new(),
            allowed_symbols: Vec::new(),
            allowed_venues: Vec::new(),
            validation_report_id: Some("forged-report-01".into()),
            validation_report_sha256: Some(forged_sha),
            oos_start_ms: 0,
            oos_end_ms: 0,
            revoked: false,
            min_notional_usd: dec!(100),
            max_notional_usd: dec!(2000),
            horizon_ms: 60_000,
            oos_mean_gross_bps: dec!(999),
            oos_lower_gross_bps: dec!(888),
            oos_p_win: dec!(0.99),
            sample_n: 300,
            independent_clusters: 90,
            calibration_bins: Vec::new(),
        };
        assert!(
            engine
                .rule_engine
                .register_validation_model(forged_model, now_ms)
                .is_err(),
            "Forged server_seal_hmac report MUST be rejected on register_validation_model"
        );

        // 绑定真实服务端签封报告登记模型 -> 成功，且虚报 OOS 统计与空白名单全部被服务端权威覆写
        let candidate_model = arb_types::ApprovedModelRecord {
            model_id: "spatial-v1".into(),
            model_hash: model_hash.into(),
            algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
            strategy_code_sha256: String::new(),
            strategy_params_hash: String::new(),
            strategy_config_hash: String::new(),
            runtime_strategy_cfg_sha256: String::new(),
            cost_model_version: cost_ver.into(),
            cost_table_origin: arb_types::CostTableOrigin::LiveExecutionHarvest,
            data_fidelity: arb_types::DataFidelity::RawL2,
            valid_until_ms: now_ms + 86_400_000,
            min_sample_n: 100,
            min_independent_clusters: 30,
            allowed_regimes: Vec::new(),
            allowed_symbols: Vec::new(),
            allowed_venues: Vec::new(),
            validation_report_id: Some(report_id.into()),
            validation_report_sha256: Some(saved_report_sha.clone()),
            oos_start_ms: 0,
            oos_end_ms: 0,
            revoked: false,
            min_notional_usd: dec!(100),
            max_notional_usd: dec!(2000),
            horizon_ms: 60_000,
            oos_mean_gross_bps: dec!(999),
            oos_lower_gross_bps: dec!(888),
            oos_p_win: dec!(0.99),
            sample_n: 1,
            independent_clusters: 1,
            calibration_bins: Vec::new(),
        };
        let saved_model = engine
            .rule_engine
            .register_validation_model(candidate_model.clone(), now_ms)
            .expect("register raw_l2 model from sealed report");
        assert_eq!(saved_model.oos_mean_gross_bps, sealed.oos_mean_gross_bps);
        assert_eq!(saved_model.calibration_bins.len(), sealed.calibration_bins.len());
        assert_eq!(saved_model.allowed_symbols, vec!["SOL/USDT".to_string()]);
        // P1 append-only: 重复 model_hash 必须拒绝
        assert!(engine
            .rule_engine
            .register_validation_model(candidate_model, now_ms)
            .is_err());

        let bound = engine
            .rule_engine
            .bind_instance_calibration("live-t4-spatial-01", model_hash, cost_ver, now_ms)
            .expect("bind calibration");
        assert_eq!(bound.approved_model_hash.as_deref(), Some(model_hash));
        assert_eq!(bound.validation_report_id.as_deref(), Some(report_id));
    }

    // 2. 冷重启后验证：加密持久化的 report_seal_key 恢复正常、已签封报告仍通过验签、撤销后立即冻结绑定实例
    {
        let cfg = SystemConfig::paper_sandbox_default();
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg),
            Some(dir_path.as_path()),
        );
        let vs = engine.rule_engine.validation_store_snapshot();
        assert!(vs.get_model(model_hash).is_some());
        assert!(vs.get_cost_table(cost_ver).is_some());
        let persisted_report = vs.get_report(report_id).expect("persisted sealed report");
        assert_eq!(persisted_report.report_sha256, saved_report_sha);
        engine
            .rule_engine
            .verify_report_provenance_seal(persisted_report)
            .expect("persisted report seal must verify after cold restart");

        let frozen = engine
            .rule_engine
            .revoke_validation_model(model_hash)
            .expect("revoke model");
        assert_eq!(frozen, vec!["live-t4-spatial-01".to_string()]);
        assert!(engine
            .rule_engine
            .get_instance("live-t4-spatial-01")
            .unwrap()
            .pause_new_orders);
        assert!(engine
            .rule_engine
            .validation_store_snapshot()
            .get_model(model_hash)
            .unwrap()
            .revoked);
    }
    let _ = std::fs::remove_dir_all(&dir_path);
}


#[test]
fn t5_zero_legacy_source_tree_gate() {
    // 拼接禁词避免本测试源码自身命中扫描
    let forbidden: Vec<String> = vec![
        format!("{}{}", "expected_net_", "profit_bps"),
        format!("{}{}", "expected_", "profit_usd"),
        format!("{}{}", "infer_from_", "legacy_route"),
        format!("{}{}", "infer_historical_", "role"),
        format!("{}{}", "resolve_historical_", "round_trip_id"),
    ];
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let engine_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .expect("arb-engine root");
    let workspace_root = engine_root.parent().expect("workspace root");

    let mut scan_roots = vec![engine_root.join("crates"), engine_root.join("services")];
    let console_pkg = workspace_root.join("arb-console").join("packages");
    let console_apps = workspace_root.join("arb-console").join("apps");
    if console_pkg.is_dir() {
        scan_roots.push(console_pkg);
    }
    if console_apps.is_dir() {
        scan_roots.push(console_apps);
    }

    let mut hits = Vec::new();
    let mut stack = scan_roots;
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
                if matches!(
                    name,
                    "target" | "dist" | "node_modules" | "migrations" | ".git" | "data"
                ) {
                    continue;
                }
                stack.push(path);
                continue;
            }
            let ext = path.extension().and_then(|e| e.to_str()).unwrap_or_default();
            if !matches!(ext, "rs" | "ts" | "tsx") {
                continue;
            }
            let path_str = path.to_string_lossy();
            if path_str.ends_with("arb_legacy_migrator.rs")
                || path_str.ends_with("t1_control_plane_ssot_tests.rs")
                || path_str.ends_with("crates/arb-types/src/admission.rs")
            {
                continue;
            }
            if let Ok(content) = std::fs::read_to_string(&path) {
                for tok in &forbidden {
                    if content.contains(tok.as_str()) {
                        hits.push(format!("{path_str} contains `{tok}`"));
                    }
                }
            }
        }
    }
    assert!(
        hits.is_empty(),
        "Zero-Legacy CI gate failed — forbidden legacy tokens found:\n{}",
        hits.join("\n")
    );
}

#[test]
fn p0_b_conservative_public_prior_bootstraps_canary_blocks_production_and_hands_off_to_live_harvest()
{
    let dir_path = std::env::temp_dir().join(format!("arb_p0b_prior_{}", Uuid::new_v4()));
    let datasets_root = dir_path.join("raw_l2_datasets");
    let ds_dir = datasets_root.join("sol_canary_prior_v1");
    std::fs::create_dir_all(&ds_dir).expect("create dataset dir");

    let start_ms = 1_780_000_000_000i64;
    let total_ticks = 600usize;
    // 50 天总跨度，扣除首折训练期与 20% final holdout 后 OOS 跨度严格 >= 28 天
    let step_ms = 50 * 86_400_000i64 / (total_ticks as i64);
    let mut paired_frames = Vec::with_capacity(total_ticks);
    for i in 0..total_ticks {
        let sell_bid = if (i / 30) % 2 == 0 {
            dec!(101.40)
        } else {
            dec!(101.70)
        };
        paired_frames.push(build_test_live_ws_pair(
            (i + 1) as u64,
            start_ms + (i as i64) * step_ms,
            "SOL/USDT",
            dec!(99.98),
            dec!(100.00),
            sell_bid,
            sell_bid + dec!(0.02),
        ));
    }
    let _ = ds_dir;

    let now_ms = start_ms + 52 * 86_400_000;
    let cfg = SystemConfig::paper_sandbox_default();
    let engine = ArbitrageEngine::new_with_persistence(
        ConfigManager::new_in_memory(cfg.clone()),
        Some(dir_path.as_path()),
    );
    engine.rule_engine.set_raw_l2_datasets_root(datasets_root);
    engine
        .rule_engine
        .ingest_live_ws_raw_l2_dataset(
            "sol_canary_prior_v1",
            "sess-p0b-001",
            "live_ws_l2://okx+binance/sol_usdt_depth5",
            &paired_frames,
            now_ms,
        )
        .expect("ingest sol_canary_prior_v1");
    assert!(
        engine
            .rule_engine
            .bootstrap_public_prior_cost_table(
                arb_control_plane::rules::BootstrapPublicPriorCostRequest {
                    version: "prior_bad_mult".into(),
                    dataset_name: "sol_canary_prior_v1".into(),
                    valid_until_ms: now_ms + 3 * 86_400_000,
                    conservative_multiplier: dec!(1.2),
                },
                &cfg,
                now_ms,
            )
            .is_err(),
        "conservative_multiplier < 1.5 MUST be rejected"
    );
    assert!(
        engine
            .rule_engine
            .bootstrap_public_prior_cost_table(
                arb_control_plane::rules::BootstrapPublicPriorCostRequest {
                    version: "prior_bad_ttl".into(),
                    dataset_name: "sol_canary_prior_v1".into(),
                    valid_until_ms: now_ms + 8 * 86_400_000,
                    conservative_multiplier: dec!(1.5),
                },
                &cfg,
                now_ms,
            )
            .is_err(),
        "TTL > 7 days MUST be rejected"
    );

    // 2. 合法服务端保守先验生成：带 CSPRNG 封条、origin=ConservativePublicPrior、仅覆盖 <= $250 规模桶、P90 > 1.5 * VIP0
    let prior_ttl = now_ms + 3 * 86_400_000;
    let prior_table = engine
        .rule_engine
        .bootstrap_public_prior_cost_table(
            arb_control_plane::rules::BootstrapPublicPriorCostRequest {
                version: "prior_sol_v1".into(),
                dataset_name: "sol_canary_prior_v1".into(),
                valid_until_ms: prior_ttl,
                conservative_multiplier: dec!(1.5),
            },
            &cfg,
            now_ms,
        )
        .expect("bootstrap conservative public prior");
    assert_eq!(
        prior_table.origin(),
        arb_types::CostTableOrigin::ConservativePublicPrior
    );
    assert!(prior_table
        .buckets
        .keys()
        .all(|k| k.bucket.bounds_usd().1 <= arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD));
    let probe_q = arb_types::CostLegQuery {
        exchange: ExchangeId::Okx,
        symbol: "SOL/USDT".into(),
        instrument: InstrumentType::Spot,
        entry_side: Side::Buy,
        entry_order_type: arb_types::OrderType::IocLimit,
        exit_order_type: arb_types::OrderType::IocLimit,
        round_trip: false,
        leg_weight: Decimal::ONE,
        leg_notional_usd: dec!(100),
    };
    let small_est = prior_table
        .estimate_round_trip(std::slice::from_ref(&probe_q), dec!(100), now_ms)
        .expect("Small100 bucket covered");
    assert!(
        small_est.p90_bps > dec!(15.0),
        "Conservative prior P90 ({}) must exceed 1.5x VIP0 taker fee (15 bps)",
        small_est.p90_bps
    );
    let mut big_probe_q = probe_q;
    big_probe_q.leg_notional_usd = dec!(1000);
    assert!(
        prior_table
            .estimate_round_trip(&[big_probe_q], dec!(1000), now_ms)
            .is_none(),
        "Standard2000 ($1000) bucket MUST NOT exist in ConservativePublicPrior"
    );

    // 3. 验证运行门禁：$1000 必须被拒，$100 Canary 规模可通过并签封 origin=ConservativePublicPrior
    assert!(engine
        .rule_engine
        .execute_and_seal_validation_run(
            arb_control_plane::rules::ExecuteValidationRunRequest {
                report_id: "prior-rep-too-big".into(),
                algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
                cost_model_version: "prior_sol_v1".into(),
                dataset_name: "sol_canary_prior_v1".into(),
                symbol: "SOL/USDT".into(),
                initial_capital_usd: dec!(10_000),
                order_notional_usd: dec!(1_000),
                min_net_spread_bps: dec!(5),
                network_latency_ms: 0,
                folds: 4,
                purge_ms: 0,
                holdout_fraction: 0.20,
            },
            now_ms,
        )
        .is_err());

    let prior_report = engine
        .rule_engine
        .execute_and_seal_validation_run(
            arb_control_plane::rules::ExecuteValidationRunRequest {
                report_id: "prior-rep-canary-01".into(),
                algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
                cost_model_version: "prior_sol_v1".into(),
                dataset_name: "sol_canary_prior_v1".into(),
                symbol: "SOL/USDT".into(),
                initial_capital_usd: dec!(500_000),
                order_notional_usd: dec!(100),
                min_net_spread_bps: dec!(5),
                network_latency_ms: 0,
                folds: 4,
                purge_ms: 0,
                holdout_fraction: 0.20,
            },
            now_ms,
        )
        .expect("Canary-sized validation run on ConservativePublicPrior must succeed");
    assert_eq!(
        prior_report.cost_table_origin,
        arb_types::CostTableOrigin::ConservativePublicPrior
    );

    // 4. 注册模型：严禁超过先验表 TTL；合规 TTL 登记成功并继承 ConservativePublicPrior 标记
    let base_model = arb_types::ApprovedModelRecord {
        model_id: "spatial-prior-v1".into(),
        model_hash: "sha256:prior_model_01".into(),
        algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
        strategy_code_sha256: String::new(),
        strategy_params_hash: String::new(),
        strategy_config_hash: String::new(),
        runtime_strategy_cfg_sha256: String::new(),
        cost_model_version: "prior_sol_v1".into(),
        cost_table_origin: arb_types::CostTableOrigin::LiveExecutionHarvest, // 故意伪造，服务端必须覆写为 ConservativePublicPrior
        data_fidelity: arb_types::DataFidelity::RawL2,
        valid_until_ms: prior_ttl + 60_000,
        min_sample_n: 100,
        min_independent_clusters: 30,
        allowed_regimes: Vec::new(),
        allowed_symbols: Vec::new(),
        allowed_venues: Vec::new(),
        validation_report_id: Some("prior-rep-canary-01".into()),
        validation_report_sha256: Some(prior_report.report_sha256.clone()),
        oos_start_ms: 0,
        oos_end_ms: 0,
        revoked: false,
        min_notional_usd: dec!(10),
        max_notional_usd: dec!(250),
        horizon_ms: 60_000,
        oos_mean_gross_bps: Decimal::ZERO,
        oos_lower_gross_bps: Decimal::ZERO,
        oos_p_win: Decimal::ZERO,
        sample_n: 0,
        independent_clusters: 0,
        calibration_bins: Vec::new(),
    };
    assert!(
        engine
            .rule_engine
            .register_validation_model(base_model.clone(), now_ms)
            .is_err(),
        "Model calibrated on ConservativePublicPrior cannot outlive prior TTL"
    );
    let mut valid_prior_model = base_model;
    valid_prior_model.valid_until_ms = prior_ttl;
    let saved_prior_model = engine
        .rule_engine
        .register_validation_model(valid_prior_model, now_ms)
        .expect("register prior model");
    assert_eq!(
        saved_prior_model.cost_table_origin,
        arb_types::CostTableOrigin::ConservativePublicPrior
    );

    // 5. 实例绑定与 T0 准入隔离：ProductionLive / >$250 Canary 均被硬拒；$100 CanaryLive 放行
    let make_inst = |id: &str, stage: InstanceLifecycleStage, notional: Decimal| StrategyInstance {
        instance_id: id.into(),
        name: id.into(),
        archetype: StrategyArchetype::SpatialTakerTaker,
        stage,
        enabled: true,
        order_notional_usd: notional,
        symbols: vec!["SOL/USDT".into()],
        ..StrategyInstance::default()
    };
    engine
        .rule_engine
        .upsert_instance_cas(
            make_inst("prod-blocked", InstanceLifecycleStage::ProductionLive, dec!(100)),
            None,
        )
        .unwrap();
    engine
        .rule_engine
        .upsert_instance_cas(
            make_inst("canary-too-big", InstanceLifecycleStage::CanaryLive, dec!(500)),
            None,
        )
        .unwrap();
    engine
        .rule_engine
        .upsert_instance_cas(
            make_inst("canary-ok", InstanceLifecycleStage::CanaryLive, dec!(100)),
            None,
        )
        .unwrap();
    assert!(engine
        .rule_engine
        .bind_instance_calibration("prod-blocked", "sha256:prior_model_01", "prior_sol_v1", now_ms)
        .is_err());
    assert!(engine
        .rule_engine
        .bind_instance_calibration(
            "canary-too-big",
            "sha256:prior_model_01",
            "prior_sol_v1",
            now_ms
        )
        .is_err());
    engine
        .rule_engine
        .bind_instance_calibration("canary-ok", "sha256:prior_model_01", "prior_sol_v1", now_ms)
        .expect("$100 CanaryLive binding succeeds");

    // 验证 T0 entry_admission & CalibratedEdgeProducer 双层热路径门禁
    let vs = engine.rule_engine.validation_store_snapshot();
    let mut opp = arb_types::ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
        intent_kind: arb_types::OpportunityIntentKind::Entry,
        route_key: "spatial:okx->binance:SOL/USDT".into(),
        summary: "canary spatial prior test".into(),
        notional_usd: dec!(100),
        raw_spread_bps: dec!(140),
        estimated_cost_bps: dec!(40),
        factor_score_bps: dec!(100),
        annualized_yield_pct: None,
        cost_breakdown: None,
        exit_plan: None,
        legs: vec![
            arb_types::PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Okx,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(100.00),
                quantity: dec!(1),
                reduce_only: false,
                client_order_id: None,
            },
            arb_types::PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Sell,
                expected_price: dec!(101.40),
                quantity: dec!(1),
                reduce_only: false,
                client_order_id: None,
            },
        ],
        detected_at_ms: now_ms,
        edge_estimate: None,
        cost_estimate: None,
    };
    let books = vec![
        arb_types::LegBookHashInput {
            exchange: ExchangeId::Okx,
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Spot,
            best_bid: dec!(99.98),
            best_ask: dec!(100.00),
            sequence: 1,
            book_ts_ms: now_ms,
        },
        arb_types::LegBookHashInput {
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Spot,
            best_bid: dec!(101.30),
            best_ask: dec!(101.32),
            sequence: 1,
            book_ts_ms: now_ms,
        },
    ];
    let mk_lease = |stage_key: &str| arb_types::StrategyAssignmentLease {
        instance_id: "canary-ok".into(),
        strategy_name: "canary-ok".into(),
        archetype_key: "spatial_taker_taker".into(),
        stage_key: stage_key.into(),
        assigned_node_id: Some("w1".into()),
        pinned_node_id: None,
        placement_policy: arb_types::PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 1,
        lease_expires_at_ms: now_ms + 60_000,
        lease_ttl_remaining_ms: 60_000,
        symbols: vec!["SOL/USDT".into()],
        account_ids: Vec::new(),
        primary_exchange: Some(ExchangeId::Binance),
        target_exchanges: vec![ExchangeId::Okx],
        allowed_exchanges: vec![ExchangeId::Okx, ExchangeId::Binance],
        symbol_routing_rules: Vec::new(),
        depth_tier_key: "depth5".into(),
        min_net_spread_bps: dec!(5),
        order_notional_usd: dec!(100),
        allocated_capital_usd: dec!(1000),
        enabled: true,
        max_loss_usd: dec!(50),
        remaining_loss_budget_usd: Some(dec!(50)),
        target_leverage: Decimal::ONE,
        pause_new_orders: false,
        claimed_accounts: Default::default(),
        approved_model_hash: Some("sha256:prior_model_01".into()),
        approved_cost_model_version: Some("prior_sol_v1".into()),
        kline_live_seal: None,
    };
    let canary_lease = mk_lease("canary_live");
    let prod_lease = mk_lease("production_live");

    // ProductionLive 在 CalibratedEdgeProducer 层即返回 None
    assert!(arb_types::CalibratedEdgeProducer::produce_edge_and_cost(
        &opp,
        &prod_lease,
        &books,
        &vs,
        now_ms
    )
    .is_none());

    // CanaryLive $100 通过 CalibratedEdgeProducer 与 entry_admission
    let (edge, cost_est) = arb_types::CalibratedEdgeProducer::produce_edge_and_cost(
        &opp,
        &canary_lease,
        &books,
        &vs,
        now_ms,
    )
    .expect("CanaryLive edge estimate");
    opp.edge_estimate = Some(edge);
    opp.cost_estimate = Some(cost_est);
    let health = arb_types::DataHealth {
        all_books_fresh: true,
        max_observed_book_age_ms: 50,
        max_allowed_book_age_ms: 2_000,
        latest_recv_ts_ms: now_ms,
        fx_rates_valid: true,
        active_regime: arb_types::classify_live_book_regime(&books),
        expected_snapshot_hash: Some(arb_types::compute_opportunity_snapshot_hash(&opp, &books)),
        active_strategy_code_sha256: Some(arb_strategy::strategy_code_fingerprint(
            arb_types::AlgorithmId::SpatialTakerTaker,
        )),
        active_runtime_strategy_cfg_sha256: Some(
            engine
                .rule_engine
                .current_runtime_strategy_cfg_sha256(arb_types::AlgorithmId::SpatialTakerTaker),
        ),
    };
    assert!(arb_types::entry_admission(&opp, now_ms, &canary_lease, &vs, &health).is_ok());
    // 即使强行携带该 EdgeEstimate 切换到 ProductionLive 租约，entry_admission 仍硬性拒绝 StageNotPermitted
    assert_eq!(
        arb_types::entry_admission(&opp, now_ms, &prod_lease, &vs, &health),
        Err(arb_types::DenyReason::StageNotPermitted)
    );

    // 6. Canary 实盘成交后经 harvest 升级为 LiveExecutionHarvest，随后 ProductionLive 绑定成功
    let mut canary_execs = Vec::new();
    for i in 0..25i64 {
        let rt_id = Uuid::new_v4();
        let mk_leg = |idx: usize, ex: ExchangeId, side: Side, px: Decimal| LegExecutionResult {
            leg_index: idx,
            client_order_id: format!("cid-{idx}"),
            exchange: ex,
            account_id: Some("acc-1".into()),
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Spot,
            side,
            requested_qty: dec!(1),
            filled_qty: dec!(1),
            avg_fill_price: px,
            fee_usd: dec!(0.10),
            authoritative_fee_usd: Some(dec!(0.10)),
            fee_in_base_qty: Decimal::ZERO,
            quote_to_usd_fx: Some(Decimal::ONE),
            success: true,
            is_rollback: false,
            certainty: OrderDeliveryCertainty::Confirmed,
            exchange_order_id: Some(format!("ex-{i}-{idx}")),
            error: None,
            latency_us: 100,
            execution_microstructure: Some(arb_types::LegExecutionMicrostructure {
                order_type: arb_types::OrderType::IocLimit,
                decision_expected_price: px,
                decision_best_bid: px - dec!(0.02),
                decision_best_ask: px,
                book_vwap_price: if side == Side::Buy { px } else { px - dec!(0.02) },
                fill_best_bid: Some(px - dec!(0.02)),
                fill_best_ask: Some(px),
            }),
        };
        canary_execs.push(ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            execution_instance_id: Some("canary-ok".into()),
            opportunity_id: rt_id,
            round_trip_id: rt_id,
            execution_role: ExecutionRole::Atomic,
            cost_model_version: Some("prior_sol_v1".into()),
            strategy: StrategyKind::Spatial,
            summary: "canary".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(100),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.20),
            leg_results: vec![
                mk_leg(0, ExchangeId::Okx, Side::Buy, dec!(100.00)),
                mk_leg(1, ExchangeId::Binance, Side::Sell, dec!(101.20)),
            ],
            rollback_results: Vec::new(),
            total_latency_us: 150,
            timestamp_ms: now_ms + i * 1_000,
            notes: String::new(),
        });
    }
    let live_table = engine
        .rule_engine
        .harvest_cost_table_from_executions(
            "live_harvest_sol_v1",
            now_ms + 30 * 86_400_000,
            &canary_execs,
            now_ms,
        )
        .expect("harvest live cost table from canary executions");
    assert_eq!(
        live_table.origin(),
        arb_types::CostTableOrigin::LiveExecutionHarvest
    );
    let live_report = engine
        .rule_engine
        .execute_and_seal_validation_run(
            arb_control_plane::rules::ExecuteValidationRunRequest {
                report_id: "live-rep-01".into(),
                algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
                cost_model_version: "live_harvest_sol_v1".into(),
                dataset_name: "sol_canary_prior_v1".into(),
                symbol: "SOL/USDT".into(),
                initial_capital_usd: dec!(500_000),
                order_notional_usd: dec!(100),
                min_net_spread_bps: dec!(5),
                network_latency_ms: 0,
                folds: 4,
                purge_ms: 0,
                holdout_fraction: 0.20,
            },
            now_ms,
        )
        .expect("live harvest validation run");
    assert_eq!(
        live_report.cost_table_origin,
        arb_types::CostTableOrigin::LiveExecutionHarvest
    );
    engine
        .rule_engine
        .register_validation_model(
            arb_types::ApprovedModelRecord {
                model_id: "spatial-live-v1".into(),
                model_hash: "sha256:live_model_01".into(),
                algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
                strategy_code_sha256: String::new(),
                strategy_params_hash: String::new(),
                strategy_config_hash: String::new(),
                runtime_strategy_cfg_sha256: String::new(),
                cost_model_version: "live_harvest_sol_v1".into(),
                cost_table_origin: arb_types::CostTableOrigin::LiveExecutionHarvest,
                data_fidelity: arb_types::DataFidelity::RawL2,
                valid_until_ms: now_ms + 14 * 86_400_000,
                min_sample_n: 100,
                min_independent_clusters: 30,
                allowed_regimes: Vec::new(),
                allowed_symbols: Vec::new(),
                allowed_venues: Vec::new(),
                validation_report_id: Some("live-rep-01".into()),
                validation_report_sha256: Some(live_report.report_sha256),
                oos_start_ms: 0,
                oos_end_ms: 0,
                revoked: false,
                min_notional_usd: dec!(10),
                max_notional_usd: dec!(250),
                horizon_ms: 60_000,
                oos_mean_gross_bps: Decimal::ZERO,
                oos_lower_gross_bps: Decimal::ZERO,
                oos_p_win: Decimal::ZERO,
                sample_n: 0,
                independent_clusters: 0,
                calibration_bins: Vec::new(),
            },
            now_ms,
        )
        .expect("register live model");
    engine
        .rule_engine
        .bind_instance_calibration(
            "prod-blocked",
            "sha256:live_model_01",
            "live_harvest_sol_v1",
            now_ms,
        )
        .expect("ProductionLive binding succeeds after LiveExecutionHarvest handoff");

    let _ = std::fs::remove_dir_all(&dir_path);
}


#[test]
fn seal_key_corruption_or_decrypt_failure_fails_closed_without_overwriting_db() {
    let dir_path = std::env::temp_dir().join(format!("arb_seal_key_fc_{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir_path).expect("create temp dir");
    let now_ms = 1_780_000_000_000i64;

    // 1. 首次启动初始化并加密落盘 report_seal_key
    {
        let cfg = SystemConfig::paper_sandbox_default();
        let _engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg),
            Some(dir_path.as_path()),
        );
    }

    // 2. 模拟 governance_state 中的加密密钥损坏/主密钥失配
    let corrupted_payload = r#"{"key_enc":"v1:corrupted_invalid_ciphertext"}"#;
    {
        let store =
            arb_control_plane::persistence::RelationalStore::open(Some(dir_path.as_path()))
                .expect("open redb");
        store
            .upsert_governance_state_json(
                "validation_report_seal_key_enc",
                now_ms,
                corrupted_payload,
            )
            .expect("corrupt seal key");
    }

    // 3. 重启后严禁覆盖原记录，且所有签封入口一律 Fail-Closed 返回 Err
    {
        let cfg = SystemConfig::paper_sandbox_default();
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg.clone()),
            Some(dir_path.as_path()),
        );
        let persisted = engine
            .db
            .load_governance_state_json("validation_report_seal_key_enc")
            .expect("read governance_state");
        assert_eq!(
            persisted.as_deref(),
            Some(corrupted_payload),
            "Corrupted seal key in DB MUST NOT be silently overwritten"
        );
        let prior_err = engine
            .rule_engine
            .bootstrap_public_prior_cost_table(
                arb_control_plane::rules::BootstrapPublicPriorCostRequest {
                    version: "prior_blocked".into(),
                    dataset_name: "any".into(),
                    valid_until_ms: now_ms + 86_400_000,
                    conservative_multiplier: dec!(1.5),
                },
                &cfg,
                now_ms,
            )
            .expect_err("bootstrap must fail closed when seal key is corrupted");
        assert!(prior_err.to_string().contains("Server seal key unavailable"));

        let harvest_err = engine
            .rule_engine
            .harvest_cost_table_from_executions(
                "harvest_blocked",
                now_ms + 86_400_000,
                &[],
                now_ms,
            )
            .expect_err("harvest must fail closed when seal key is corrupted");
        assert!(harvest_err.to_string().contains("Server seal key unavailable"));
    }

    let _ = std::fs::remove_dir_all(&dir_path);
}


#[test]
fn p0_1_reload_from_db_verifies_seals_and_blocks_live_admission_on_corrupted_key_or_tampered_db_records()
{
    let dir_path = std::env::temp_dir().join(format!("arb_p01_reload_seal_{}", Uuid::new_v4()));
    let datasets_root = dir_path.join("raw_l2_datasets");
    let ds_dir = datasets_root.join("sol_reload_v1");
    std::fs::create_dir_all(&ds_dir).expect("create dataset dir");

    let start_ms = 1_780_000_000_000i64;
    let total_ticks = 600usize;
    let step_ms = 50 * 86_400_000i64 / (total_ticks as i64);
    let mut jsonl = String::new();
    for i in 0..total_ticks {
        let sell_bid = if (i / 30) % 2 == 0 {
            dec!(101.40)
        } else {
            dec!(101.70)
        };
        let mut tick = arb_strategy::backtest::HistoricalMarketTick {
            timestamp_ms: start_ms + (i as i64) * step_ms,
            symbol: "SOL/USDT".into(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(99.98),
            buy_ask: dec!(100.00),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid,
            sell_ask: sell_bid + dec!(0.02),
            ..Default::default()
        };
        tick.buy_bids_l2 = vec![
            arb_types::PriceLevel::new(tick.buy_bid, dec!(108.4)),
            arb_types::PriceLevel::new(tick.buy_bid - dec!(0.01), dec!(92.6)),
            arb_types::PriceLevel::new(tick.buy_bid - dec!(0.02), dec!(115.2)),
            arb_types::PriceLevel::new(tick.buy_bid - dec!(0.04), dec!(84.8)),
            arb_types::PriceLevel::new(tick.buy_bid - dec!(0.07), dec!(121.0)),
        ];
        tick.buy_asks_l2 = vec![
            arb_types::PriceLevel::new(tick.buy_ask, dec!(104.1)),
            arb_types::PriceLevel::new(tick.buy_ask + dec!(0.01), dec!(96.9)),
            arb_types::PriceLevel::new(tick.buy_ask + dec!(0.02), dec!(118.0)),
            arb_types::PriceLevel::new(tick.buy_ask + dec!(0.04), dec!(88.5)),
            arb_types::PriceLevel::new(tick.buy_ask + dec!(0.07), dec!(112.5)),
        ];
        tick.sell_bids_l2 = vec![
            arb_types::PriceLevel::new(tick.sell_bid, dec!(111.3)),
            arb_types::PriceLevel::new(tick.sell_bid - dec!(0.01), dec!(89.7)),
            arb_types::PriceLevel::new(tick.sell_bid - dec!(0.02), dec!(119.0)),
            arb_types::PriceLevel::new(tick.sell_bid - dec!(0.04), dec!(86.2)),
            arb_types::PriceLevel::new(tick.sell_bid - dec!(0.07), dec!(114.8)),
        ];
        tick.sell_asks_l2 = vec![
            arb_types::PriceLevel::new(tick.sell_ask, dec!(102.6)),
            arb_types::PriceLevel::new(tick.sell_ask + dec!(0.01), dec!(98.4)),
            arb_types::PriceLevel::new(tick.sell_ask + dec!(0.02), dec!(121.0)),
            arb_types::PriceLevel::new(tick.sell_ask + dec!(0.04), dec!(87.1)),
            arb_types::PriceLevel::new(tick.sell_ask + dec!(0.07), dec!(110.9)),
        ];
        jsonl.push_str(&serde_json::to_string(&tick).unwrap());
        jsonl.push('\n');
    }
    std::fs::write(ds_dir.join("part-000.jsonl"), jsonl).expect("write shard");

    let now_ms = start_ms + 52 * 86_400_000;
    let model_hash = "sha256:reload_verified_model_01";
    let cost_ver = "prior_reload_v1";
    let report_id = "rep-reload-01";
    let cfg = SystemConfig::paper_sandbox_default();

    // 构造 T0 实盘准入验证用的机会、盘口与租约
    let mk_opp_books_lease = |edge_opt: Option<arb_types::EdgeEstimate>| {
        let opp = arb_types::ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
            intent_kind: arb_types::OpportunityIntentKind::Entry,
            route_key: "spatial:okx->binance:SOL/USDT".into(),
            summary: "reload test".into(),
            notional_usd: dec!(100),
            raw_spread_bps: dec!(140),
            estimated_cost_bps: dec!(40),
            factor_score_bps: dec!(100),
            annualized_yield_pct: None,
            cost_breakdown: None,
            exit_plan: None,
            legs: vec![
                arb_types::PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Okx,
                    symbol: "SOL/USDT".into(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    expected_price: dec!(100.00),
                    quantity: dec!(1),
                    reduce_only: false,
                    client_order_id: None,
                },
                arb_types::PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Binance,
                    symbol: "SOL/USDT".into(),
                    instrument: InstrumentType::Spot,
                    side: Side::Sell,
                    expected_price: dec!(101.40),
                    quantity: dec!(1),
                    reduce_only: false,
                    client_order_id: None,
                },
            ],
            detected_at_ms: now_ms,
            edge_estimate: edge_opt,
            cost_estimate: None,
        };
        let books = vec![
            arb_types::LegBookHashInput {
                exchange: ExchangeId::Okx,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Spot,
                best_bid: dec!(99.98),
                best_ask: dec!(100.00),
                sequence: 1,
                book_ts_ms: now_ms,
            },
            arb_types::LegBookHashInput {
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Spot,
                best_bid: dec!(101.40),
                best_ask: dec!(101.42),
                sequence: 1,
                book_ts_ms: now_ms,
            },
        ];
        let lease = arb_types::StrategyAssignmentLease {
            instance_id: "canary-reload-01".into(),
            strategy_name: "canary-reload-01".into(),
            archetype_key: "spatial_taker_taker".into(),
            stage_key: "canary_live".into(),
            assigned_node_id: Some("w1".into()),
            pinned_node_id: None,
            placement_policy: arb_types::PlacementPolicy::LatencyAffinity,
            primary_venue_affinity: ExchangeId::Binance,
            lease_epoch: 1,
            lease_expires_at_ms: now_ms + 60_000,
            lease_ttl_remaining_ms: 60_000,
            symbols: vec!["SOL/USDT".into()],
            account_ids: Vec::new(),
            primary_exchange: Some(ExchangeId::Binance),
            target_exchanges: vec![ExchangeId::Okx],
            allowed_exchanges: vec![ExchangeId::Okx, ExchangeId::Binance],
            symbol_routing_rules: Vec::new(),
            depth_tier_key: "depth5".into(),
            min_net_spread_bps: dec!(5),
            order_notional_usd: dec!(100),
            allocated_capital_usd: dec!(1000),
            enabled: true,
            max_loss_usd: dec!(50),
            remaining_loss_budget_usd: Some(dec!(50)),
            target_leverage: Decimal::ONE,
            pause_new_orders: false,
            claimed_accounts: Default::default(),
            approved_model_hash: Some(model_hash.into()),
            approved_cost_model_version: Some(cost_ver.into()),
            kline_live_seal: None,
        };
        (opp, books, lease)
    };

    let original_key_json: String;
    let saved_model: arb_types::ApprovedModelRecord;
    let saved_cost_table: arb_types::EmpiricalCostTable;

    // 0. 正常建立完整已签封状态：先验成本表 -> 服务端验证报告 -> 模型 -> 绑定 CanaryLive 实例
    {
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg.clone()),
            Some(dir_path.as_path()),
        );
        engine.rule_engine.set_raw_l2_datasets_root(datasets_root);
        let paired_frames: Vec<_> = (0..600usize)
            .map(|i| {
                let sell_bid = if (i / 30) % 2 == 0 { dec!(101.40) } else { dec!(101.70) };
                build_test_live_ws_pair(
                    (i + 1) as u64,
                    start_ms + (i as i64) * step_ms,
                    "SOL/USDT",
                    dec!(99.98),
                    dec!(100.00),
                    sell_bid,
                    sell_bid + dec!(0.02),
                )
            })
            .collect();
        engine
            .rule_engine
            .ingest_live_ws_raw_l2_dataset(
                "sol_reload_v1",
                "sess-reload-001",
                "live_ws_l2://okx+binance/sol_usdt_depth5",
                &paired_frames,
                now_ms,
            )
            .expect("ingest sol_reload_v1");
        let prior_ttl = now_ms + 3 * 86_400_000;
        saved_cost_table = engine
            .rule_engine
            .bootstrap_public_prior_cost_table(
                arb_control_plane::rules::BootstrapPublicPriorCostRequest {
                    version: cost_ver.into(),
                    dataset_name: "sol_reload_v1".into(),
                    valid_until_ms: prior_ttl,
                    conservative_multiplier: dec!(1.5),
                },
                &cfg,
                now_ms,
            )
            .expect("bootstrap prior");
        let rep = engine
            .rule_engine
            .execute_and_seal_validation_run(
                arb_control_plane::rules::ExecuteValidationRunRequest {
                    report_id: report_id.into(),
                    algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
                    cost_model_version: cost_ver.into(),
                    dataset_name: "sol_reload_v1".into(),
                    symbol: "SOL/USDT".into(),
                    initial_capital_usd: dec!(500_000),
                    order_notional_usd: dec!(100),
                    min_net_spread_bps: dec!(5),
                    network_latency_ms: 0,
                    folds: 4,
                    purge_ms: 0,
                    holdout_fraction: 0.20,
                },
                now_ms,
            )
            .expect("seal report");
        saved_model = engine
            .rule_engine
            .register_validation_model(
                arb_types::ApprovedModelRecord {
                    model_id: "reload-m1".into(),
                    model_hash: model_hash.into(),
                    algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
                    strategy_code_sha256: String::new(),
                    strategy_params_hash: String::new(),
                    strategy_config_hash: String::new(),
                    runtime_strategy_cfg_sha256: String::new(),
                    cost_model_version: cost_ver.into(),
                    cost_table_origin: arb_types::CostTableOrigin::ConservativePublicPrior,
                    data_fidelity: arb_types::DataFidelity::RawL2,
                    valid_until_ms: prior_ttl,
                    min_sample_n: 100,
                    min_independent_clusters: 30,
                    allowed_regimes: Vec::new(),
                    allowed_symbols: Vec::new(),
                    allowed_venues: Vec::new(),
                    validation_report_id: Some(report_id.into()),
                    validation_report_sha256: Some(rep.report_sha256),
                    oos_start_ms: 0,
                    oos_end_ms: 0,
                    revoked: false,
                    min_notional_usd: dec!(10),
                    max_notional_usd: dec!(250),
                    horizon_ms: 60_000,
                    oos_mean_gross_bps: Decimal::ZERO,
                    oos_lower_gross_bps: Decimal::ZERO,
                    oos_p_win: Decimal::ZERO,
                    sample_n: 0,
                    independent_clusters: 0,
                    calibration_bins: Vec::new(),
                },
                now_ms,
            )
            .expect("register model");
        engine
            .rule_engine
            .upsert_instance_cas(
                StrategyInstance {
                    instance_id: "canary-reload-01".into(),
                    name: "Canary Reload".into(),
                    archetype: StrategyArchetype::SpatialTakerTaker,
                    stage: InstanceLifecycleStage::CanaryLive,
                    enabled: true,
                    pause_new_orders: false,
                    order_notional_usd: dec!(100),
                    symbols: vec!["SOL/USDT".into()],
                    ..StrategyInstance::default()
                },
                None,
            )
            .unwrap();
        engine
            .rule_engine
            .bind_instance_calibration("canary-reload-01", model_hash, cost_ver, now_ms)
            .expect("bind instance");
        original_key_json = engine
            .db
            .load_governance_state_json("validation_report_seal_key_enc")
            .unwrap()
            .expect("persisted seal key");
    }

    // 1. 正常冷重启：全部验签通过，实例保持未暂停，T0 entry_admission 放行
    let cached_edge: arb_types::EdgeEstimate;
    {
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg.clone()),
            Some(dir_path.as_path()),
        );
        let vs = engine.rule_engine.validation_store_snapshot();
        assert!(vs.get_model(model_hash).is_some());
        assert!(!engine
            .rule_engine
            .get_instance("canary-reload-01")
            .unwrap()
            .pause_new_orders);
        let (mut opp, books, lease) = mk_opp_books_lease(None);
        let (edge, _) = arb_types::CalibratedEdgeProducer::produce_edge_and_cost(
            &opp, &lease, &books, &vs, now_ms,
        )
        .expect("valid restart produces calibrated edge");
        cached_edge = edge.clone();
        opp.edge_estimate = Some(edge);
        let health = arb_types::DataHealth {
            all_books_fresh: true,
            max_observed_book_age_ms: 50,
            max_allowed_book_age_ms: 2_000,
            latest_recv_ts_ms: now_ms,
            fx_rates_valid: true,
            active_regime: arb_types::classify_live_book_regime(&books),
            expected_snapshot_hash: Some(arb_types::compute_opportunity_snapshot_hash(&opp, &books)),
            active_strategy_code_sha256: Some(arb_strategy::strategy_code_fingerprint(
                arb_types::AlgorithmId::SpatialTakerTaker,
            )),
            active_runtime_strategy_cfg_sha256: Some(
                cfg.strategies
                    .runtime_decision_fingerprint(arb_types::AlgorithmId::SpatialTakerTaker),
            ),
        };
        assert!(arb_types::entry_admission(&opp, now_ms, &lease, &vs, &health).is_ok());
    }

    // 2. 损坏 report_seal_key 后冷重启（DB 中仍有旧模型/报告/成本表）：
    //    reload_from_db 必须拒绝装载 ValidationStore、自动暂停实盘实例，且 T0 entry_admission 必拒
    {
        let store = arb_control_plane::persistence::RelationalStore::open(Some(dir_path.as_path()))
            .expect("open redb");
        store
            .upsert_governance_state_json(
                "validation_report_seal_key_enc",
                now_ms + 1,
                r#"{"key_enc":"v1:broken_seal_key"}"#,
            )
            .expect("corrupt key");
    }
    {
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg.clone()),
            Some(dir_path.as_path()),
        );
        let vs = engine.rule_engine.validation_store_snapshot();
        assert!(
            vs.is_empty() && vs.get_cost_table(cost_ver).is_none() && vs.get_report(report_id).is_none(),
            "Corrupted seal key on restart MUST leave ValidationStore completely empty"
        );
        assert!(
            engine
                .rule_engine
                .get_instance("canary-reload-01")
                .unwrap()
                .pause_new_orders,
            "Corrupted seal key on restart MUST automatically pause live/canary instances"
        );
        let (mut opp, books, lease) = mk_opp_books_lease(Some(cached_edge.clone()));
        assert!(arb_types::CalibratedEdgeProducer::produce_edge_and_cost(
            &opp, &lease, &books, &vs, now_ms
        )
        .is_none());
        let mut stale_edge = cached_edge.clone();
        stale_edge.opportunity_id = opp.id;
        stale_edge.feature_snapshot_hash = arb_types::compute_opportunity_snapshot_hash(&opp, &books);
        opp.edge_estimate = Some(stale_edge);
        let health = arb_types::DataHealth {
            all_books_fresh: true,
            max_observed_book_age_ms: 50,
            max_allowed_book_age_ms: 2_000,
            latest_recv_ts_ms: now_ms,
            fx_rates_valid: true,
            active_regime: arb_types::classify_live_book_regime(&books),
            expected_snapshot_hash: Some(arb_types::compute_opportunity_snapshot_hash(&opp, &books)),
            active_strategy_code_sha256: Some(arb_strategy::strategy_code_fingerprint(
                arb_types::AlgorithmId::SpatialTakerTaker,
            )),
            active_runtime_strategy_cfg_sha256: Some(
                cfg.strategies
                    .runtime_decision_fingerprint(arb_types::AlgorithmId::SpatialTakerTaker),
            ),
        };
        assert_eq!(
            arb_types::entry_admission(&opp, now_ms, &lease, &vs, &health),
            Err(arb_types::DenyReason::NoCalibration),
            "Even with cached EdgeEstimate and unpaused lease, entry_admission MUST fail closed after corrupted-key restart"
        );
    }

    // 3. 恢复正确密钥，但直接篡改 DB 中的 ApprovedModelRecord 字段 -> 重启后 reload_from_db 必检测并清空 ValidationStore
    {
        let store = arb_control_plane::persistence::RelationalStore::open(Some(dir_path.as_path()))
            .expect("open redb");
        store
            .upsert_governance_state_json(
                "validation_report_seal_key_enc",
                now_ms + 2,
                &original_key_json,
            )
            .expect("restore key");
        let mut tampered_model = saved_model.clone();
        tampered_model.model_hash = "sha256:tampered_db_model_02".into();
        tampered_model.oos_lower_gross_bps = dec!(999.0);
        store
            .insert_validation_model(&tampered_model)
            .expect("inject tampered model directly into DB");
    }
    {
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg.clone()),
            Some(dir_path.as_path()),
        );
        let vs = engine.rule_engine.validation_store_snapshot();
        assert!(
            vs.is_empty(),
            "Tampered ApprovedModelRecord in DB MUST fail reload_from_db parity check and empty ValidationStore"
        );
        let (opp, books, lease) = mk_opp_books_lease(None);
        assert!(arb_types::CalibratedEdgeProducer::produce_edge_and_cost(
            &opp, &lease, &books, &vs, now_ms
        )
        .is_none());
    }

    // 4. 直接向 DB 注入未签封/篡改的 EmpiricalCostTable -> 重启后 reload_from_db 必拒绝并保持 ValidationStore 清空
    {
        let store = arb_control_plane::persistence::RelationalStore::open(Some(dir_path.as_path()))
            .expect("open redb");
        let mut tampered_cost = saved_cost_table;
        tampered_cost.version = "tampered_low_cost_db_v9".into();
        for st in tampered_cost.buckets.values_mut() {
            st.p50_bps = dec!(0.1);
            st.p90_bps = dec!(0.2);
            st.p99_bps = dec!(0.3);
        }
        store
            .insert_cost_model(&tampered_cost)
            .expect("inject tampered cost table directly into DB");
    }
    {
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg),
            Some(dir_path.as_path()),
        );
        let vs = engine.rule_engine.validation_store_snapshot();
        assert!(
            vs.is_empty() && vs.get_cost_table("tampered_low_cost_db_v9").is_none(),
            "Tampered EmpiricalCostTable in DB MUST fail reload_from_db HMAC seal check"
        );
    }

    let _ = std::fs::remove_dir_all(&dir_path);
}


#[test]
fn audit_20261222_negative_regressions_block_fake_l2_kline_bypass_and_anti_gaming_floors() {
    let dir_path = std::env::temp_dir().join(format!("arb_audit_neg_{}", Uuid::new_v4()));
    let datasets_root = dir_path.join("raw_l2_datasets");
    let ds_dir = datasets_root.join("unsealed_ds");
    std::fs::create_dir_all(&ds_dir).expect("create unsealed dir");
    let now_ms = 1_780_000_000_000i64;
    let tick = arb_strategy::backtest::HistoricalMarketTick {
        timestamp_ms: now_ms,
        symbol: "SOL/USDT".into(),
        buy_exchange: ExchangeId::Okx,
        buy_instrument: InstrumentType::Spot,
        buy_bid: dec!(99.98),
        buy_ask: dec!(100.00),
        sell_exchange: ExchangeId::Binance,
        sell_instrument: InstrumentType::Spot,
        sell_bid: dec!(100.50),
        sell_ask: dec!(100.52),
        ..Default::default()
    }
    .with_explicit_five_level_l2();
    std::fs::write(
        ds_dir.join("part-000.jsonl"),
        format!("{}\n", serde_json::to_string(&tick).unwrap()),
    )
    .expect("write shard");

    let cfg = SystemConfig::paper_sandbox_default();
    let engine = ArbitrageEngine::new_with_persistence(
        ConfigManager::new_in_memory(cfg.clone()),
        Some(dir_path.as_path()),
    );
    engine.rule_engine.set_raw_l2_datasets_root(datasets_root.clone());

    // B-01: Missing dataset_meta.json MUST fail closed (never default to RawL2)
    let err = engine
        .rule_engine
        .bootstrap_public_prior_cost_table(
            arb_control_plane::rules::BootstrapPublicPriorCostRequest {
                version: "prior_unsealed".into(),
                dataset_name: "unsealed_ds".into(),
                valid_until_ms: now_ms + 86_400_000,
                conservative_multiplier: dec!(1.5),
            },
            &cfg,
            now_ms,
        )
        .unwrap_err();
    assert!(err.to_string().contains("missing sealed dataset_meta.json"));

    // B-01: Even if sealed by server as VerifiedExchangeArchive, cost/validation sealing MUST reject it
    engine
        .rule_engine
        .seal_controlled_dataset_manifest(
            "unsealed_ds",
            arb_types::DataFidelity::VerifiedExchangeArchive,
            "synthetic_archive",
            now_ms,
        )
        .expect("seal archive meta");
    let err_arch = engine
        .rule_engine
        .bootstrap_public_prior_cost_table(
            arb_control_plane::rules::BootstrapPublicPriorCostRequest {
                version: "prior_arch".into(),
                dataset_name: "unsealed_ds".into(),
                valid_until_ms: now_ms + 86_400_000,
                conservative_multiplier: dec!(1.5),
            },
            &cfg,
            now_ms,
        )
        .unwrap_err();
    assert!(err_arch.to_string().contains("non-RawL2"));

    // B-01: Free-text / non-live_ws_l2 source_origin MUST be rejected for RawL2
    let bad_src_err = engine
        .rule_engine
        .seal_controlled_dataset_manifest(
            "unsealed_ds",
            arb_types::DataFidelity::RawL2,
            "recorded_live_l2_ws",
            now_ms,
        )
        .unwrap_err();
    assert!(bad_src_err.to_string().contains("live_ws_l2://"));

    // B-01: synthetic_l2=true (with_explicit_five_level_l2) MUST be rejected when sealing as RawL2
    let syn_err = engine
        .rule_engine
        .seal_controlled_dataset_manifest(
            "unsealed_ds",
            arb_types::DataFidelity::RawL2,
            "live_ws_l2://okx+binance/sol_usdt_depth5",
            now_ms,
        )
        .unwrap_err();
    assert!(syn_err.to_string().contains("synthetic_l2=true"));

    // B-01: Stripping synthetic_l2=false from JSON still fails structural uniform BBO-subdivided ladder check
    let mut stripped_json = serde_json::to_value(&tick).unwrap();
    stripped_json["synthetic_l2"] = serde_json::json!(false);
    let stripped_dir = datasets_root.join("stripped_synthetic_ds");
    std::fs::create_dir_all(&stripped_dir).unwrap();
    std::fs::write(
        stripped_dir.join("part-000.jsonl"),
        format!("{}\n", serde_json::to_string(&stripped_json).unwrap()),
    )
    .unwrap();
    let stripped_err = engine
        .rule_engine
        .seal_controlled_dataset_manifest(
            "stripped_synthetic_ds",
            arb_types::DataFidelity::RawL2,
            "live_ws_l2://okx+binance/sol_usdt_depth5",
            now_ms,
        )
        .unwrap_err();
    assert!(stripped_err.to_string().contains("uniform BBO-subdivided synthetic L2 ladder"));

    // B-01: Hand-crafted non-uniform 5-level ladder without server live-WS provenance chain MUST be rejected
    let mut forged_tick = tick.clone();
    forged_tick.synthetic_l2 = false;
    forged_tick.raw_l2_provenance = None;
    forged_tick.buy_bids_l2 = vec![
        arb_types::PriceLevel::new(forged_tick.buy_bid, dec!(108.4)),
        arb_types::PriceLevel::new(forged_tick.buy_bid - dec!(0.01), dec!(92.6)),
        arb_types::PriceLevel::new(forged_tick.buy_bid - dec!(0.02), dec!(115.2)),
        arb_types::PriceLevel::new(forged_tick.buy_bid - dec!(0.04), dec!(84.8)),
        arb_types::PriceLevel::new(forged_tick.buy_bid - dec!(0.07), dec!(121.0)),
    ];
    forged_tick.buy_asks_l2 = vec![
        arb_types::PriceLevel::new(forged_tick.buy_ask, dec!(104.1)),
        arb_types::PriceLevel::new(forged_tick.buy_ask + dec!(0.01), dec!(96.9)),
        arb_types::PriceLevel::new(forged_tick.buy_ask + dec!(0.02), dec!(118.0)),
        arb_types::PriceLevel::new(forged_tick.buy_ask + dec!(0.04), dec!(88.5)),
        arb_types::PriceLevel::new(forged_tick.buy_ask + dec!(0.07), dec!(112.5)),
    ];
    forged_tick.sell_bids_l2 = vec![
        arb_types::PriceLevel::new(forged_tick.sell_bid, dec!(111.3)),
        arb_types::PriceLevel::new(forged_tick.sell_bid - dec!(0.01), dec!(89.7)),
        arb_types::PriceLevel::new(forged_tick.sell_bid - dec!(0.02), dec!(119.0)),
        arb_types::PriceLevel::new(forged_tick.sell_bid - dec!(0.04), dec!(86.2)),
        arb_types::PriceLevel::new(forged_tick.sell_bid - dec!(0.07), dec!(114.8)),
    ];
    forged_tick.sell_asks_l2 = vec![
        arb_types::PriceLevel::new(forged_tick.sell_ask, dec!(102.6)),
        arb_types::PriceLevel::new(forged_tick.sell_ask + dec!(0.01), dec!(98.4)),
        arb_types::PriceLevel::new(forged_tick.sell_ask + dec!(0.02), dec!(121.0)),
        arb_types::PriceLevel::new(forged_tick.sell_ask + dec!(0.04), dec!(87.1)),
        arb_types::PriceLevel::new(forged_tick.sell_ask + dec!(0.07), dec!(110.9)),
    ];
    let forged_dir = datasets_root.join("forged_non_uniform_ds");
    std::fs::create_dir_all(&forged_dir).unwrap();
    std::fs::write(
        forged_dir.join("part-000.jsonl"),
        format!("{}\n", serde_json::to_string(&forged_tick).unwrap()),
    )
    .unwrap();
    let forged_err = engine
        .rule_engine
        .seal_controlled_dataset_manifest(
            "forged_non_uniform_ds",
            arb_types::DataFidelity::RawL2,
            "live_ws_l2://okx+binance/sol_usdt_depth5",
            now_ms,
        )
        .unwrap_err();
    assert!(forged_err.to_string().contains("missing per-tick raw_l2_provenance"));

    // B-02/B-03: Cross-module exclusivity blocks sharing (account_id, symbol) with main OMS
    let oms_inst = StrategyInstance {
        instance_id: "oms-btc-live".into(),
        stage: InstanceLifecycleStage::CanaryLive,
        enabled: true,
        account_ids: vec!["bn-main".into()],
        symbols: vec!["BTC/USDT".into()],
        ..Default::default()
    };
    engine
        .rule_engine
        .upsert_instance_cas(oms_inst, None)
        .unwrap();
    let conflict_inst = StrategyInstance {
        instance_id: "oms-btc-live-dup".into(),
        stage: InstanceLifecycleStage::CanaryLive,
        enabled: true,
        account_ids: vec!["bn-main".into()],
        symbols: vec!["BTC/USDT".into()],
        ..Default::default()
    };
    assert!(engine.validate_live_instance_exclusivity(&conflict_inst).is_err());
    assert!(engine
        .validate_account_symbol_exclusivity("bn-main", ExchangeId::Binance, &["BTC/USDT".into()], None)
        .is_err());

    // P1-1: ScreeningRunConfig anti-gaming floors clamp 0 fee/slippage back up
    let mut lab_cfg = arb_strategy::screening_lab::ScreeningRunConfig {
        taker_fee_bps: Decimal::ZERO,
        maker_fee_bps: Decimal::ZERO,
        slippage_bps: Decimal::ZERO,
        ..Default::default()
    };
    lab_cfg.enforce_anti_gaming_floors();
    assert!(lab_cfg.taker_fee_bps >= dec!(5.0));
    assert!(lab_cfg.maker_fee_bps >= dec!(2.0));
    assert!(lab_cfg.slippage_bps >= dec!(2.0));

    let _ = std::fs::remove_dir_all(&dir_path);
}


#[test]
fn audit_20261222_selective_revocation_config_drift_and_records_isolation() {
    use arb_strategy::screening_lab::{
        verified_24_paper_trial_specs, KlineExecutionMode, KlineTrialLedgerState,
        TrialTradeRecord, TrialVirtualPosition,
    };

    let dir_path = std::env::temp_dir().join(format!("arb_audit_sel_rev_{}", Uuid::new_v4()));
    let datasets_root = dir_path.join("raw_l2_datasets");
    let ds_dir = datasets_root.join("sol_sel_rev_v1");
    std::fs::create_dir_all(&ds_dir).expect("create dataset dir");

    let start_ms = 1_770_000_000_000i64;
    let step_ms = 5_000_000i64;
    let mut jsonl = String::new();
    for i in 0..850usize {
        let sell_bid = match i % 5 {
            0 | 1 => dec!(100.70),
            2 => dec!(101.20),
            _ => dec!(101.70),
        };
        let mut tick = arb_strategy::backtest::HistoricalMarketTick {
            timestamp_ms: start_ms + (i as i64) * step_ms,
            symbol: "SOL/USDT".into(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(99.98),
            buy_ask: dec!(100.00),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid,
            sell_ask: sell_bid + dec!(0.02),
            ..Default::default()
        };
        tick.buy_bids_l2 = vec![
            arb_types::PriceLevel::new(tick.buy_bid, dec!(108.4)),
            arb_types::PriceLevel::new(tick.buy_bid - dec!(0.01), dec!(92.6)),
            arb_types::PriceLevel::new(tick.buy_bid - dec!(0.02), dec!(115.2)),
            arb_types::PriceLevel::new(tick.buy_bid - dec!(0.04), dec!(84.8)),
            arb_types::PriceLevel::new(tick.buy_bid - dec!(0.07), dec!(121.0)),
        ];
        tick.buy_asks_l2 = vec![
            arb_types::PriceLevel::new(tick.buy_ask, dec!(104.1)),
            arb_types::PriceLevel::new(tick.buy_ask + dec!(0.01), dec!(96.9)),
            arb_types::PriceLevel::new(tick.buy_ask + dec!(0.02), dec!(118.0)),
            arb_types::PriceLevel::new(tick.buy_ask + dec!(0.04), dec!(88.5)),
            arb_types::PriceLevel::new(tick.buy_ask + dec!(0.07), dec!(112.5)),
        ];
        tick.sell_bids_l2 = vec![
            arb_types::PriceLevel::new(tick.sell_bid, dec!(111.3)),
            arb_types::PriceLevel::new(tick.sell_bid - dec!(0.01), dec!(89.7)),
            arb_types::PriceLevel::new(tick.sell_bid - dec!(0.02), dec!(119.0)),
            arb_types::PriceLevel::new(tick.sell_bid - dec!(0.04), dec!(86.2)),
            arb_types::PriceLevel::new(tick.sell_bid - dec!(0.07), dec!(114.8)),
        ];
        tick.sell_asks_l2 = vec![
            arb_types::PriceLevel::new(tick.sell_ask, dec!(102.6)),
            arb_types::PriceLevel::new(tick.sell_ask + dec!(0.01), dec!(98.4)),
            arb_types::PriceLevel::new(tick.sell_ask + dec!(0.02), dec!(121.0)),
            arb_types::PriceLevel::new(tick.sell_ask + dec!(0.04), dec!(87.1)),
            arb_types::PriceLevel::new(tick.sell_ask + dec!(0.07), dec!(110.9)),
        ];
        jsonl.push_str(&serde_json::to_string(&tick).unwrap());
        jsonl.push('\n');
    }
    std::fs::write(ds_dir.join("part-000.jsonl"), jsonl).expect("write shard");

    let now_ms = start_ms + 52 * 86_400_000;
    let valid_model_hash = "sha256:valid_new_raw_l2";
    let legacy_model_hash = "sha256:legacy_archive_m1";
    let cost_ver = "prior_sel_rev_v1";
    let report_id = "rep-sel-rev-01";
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.execution_mode = arb_config::ExecutionMode::Live;

    // 1. 正常登记一个有效 RawL2 模型 + 实例，并直接注入一条历史 VerifiedExchangeArchive 旧模型 + 实例
    let valid_model = {
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg.clone()),
            Some(dir_path.as_path()),
        );
        engine.rule_engine.set_raw_l2_datasets_root(datasets_root.clone());
        let paired_frames: Vec<_> = (0..850usize)
            .map(|i| {
                let sell_bid = match i % 5 {
                    0 | 1 => dec!(100.70),
                    2 => dec!(101.20),
                    _ => dec!(101.70),
                };
                build_test_live_ws_pair(
                    (i + 1) as u64,
                    start_ms + (i as i64) * step_ms,
                    "SOL/USDT",
                    dec!(99.98),
                    dec!(100.00),
                    sell_bid,
                    sell_bid + dec!(0.02),
                )
            })
            .collect();
        engine
            .rule_engine
            .ingest_live_ws_raw_l2_dataset(
                "sol_sel_rev_v1",
                "sess-sel-rev-001",
                "live_ws_l2://okx+binance/sol_usdt_depth5",
                &paired_frames,
                now_ms,
            )
            .expect("ingest sol_sel_rev_v1");

        // 篡改副本数据集的 dataset_meta.json manifest hash 必被 Fail-Closed 拒绝
        let tampered_dir = datasets_root.join("sol_tampered_meta_v1");
        std::fs::create_dir_all(&tampered_dir).unwrap();
        std::fs::copy(ds_dir.join("part-000.jsonl"), tampered_dir.join("part-000.jsonl")).unwrap();
        let mut meta_val: serde_json::Value =
            serde_json::from_slice(&std::fs::read(ds_dir.join("dataset_meta.json")).unwrap()).unwrap();
        meta_val["dataset_name"] = serde_json::json!("sol_tampered_meta_v1");
        meta_val["dataset_manifest_sha256"] = serde_json::json!(
            "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
        );
        std::fs::write(
            tampered_dir.join("dataset_meta.json"),
            serde_json::to_vec_pretty(&meta_val).unwrap(),
        )
        .unwrap();
        assert!(engine
            .rule_engine
            .bootstrap_public_prior_cost_table(
                arb_control_plane::rules::BootstrapPublicPriorCostRequest {
                    version: "prior_bad_meta".into(),
                    dataset_name: "sol_tampered_meta_v1".into(),
                    valid_until_ms: now_ms + 3 * 86_400_000,
                    conservative_multiplier: dec!(1.5),
                },
                &cfg,
                now_ms,
            )
            .is_err());

        let prior_ttl = now_ms + 3 * 86_400_000;
        engine
            .rule_engine
            .bootstrap_public_prior_cost_table(
                arb_control_plane::rules::BootstrapPublicPriorCostRequest {
                    version: cost_ver.into(),
                    dataset_name: "sol_sel_rev_v1".into(),
                    valid_until_ms: prior_ttl,
                    conservative_multiplier: dec!(1.5),
                },
                &cfg,
                now_ms,
            )
            .expect("bootstrap prior");
        let rep = engine
            .rule_engine
            .execute_and_seal_validation_run(
                arb_control_plane::rules::ExecuteValidationRunRequest {
                    report_id: report_id.into(),
                    algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
                    cost_model_version: cost_ver.into(),
                    dataset_name: "sol_sel_rev_v1".into(),
                    symbol: "SOL/USDT".into(),
                    initial_capital_usd: dec!(500_000),
                    order_notional_usd: dec!(100),
                    min_net_spread_bps: dec!(5),
                    network_latency_ms: 0,
                    folds: 4,
                    purge_ms: 0,
                    holdout_fraction: 0.20,
                },
                now_ms,
            )
            .expect("seal report");
        let valid_model = engine
            .rule_engine
            .register_validation_model(
                arb_types::ApprovedModelRecord {
                    model_id: "valid-raw-l2".into(),
                    model_hash: valid_model_hash.into(),
                    algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
                    strategy_code_sha256: String::new(),
                    strategy_params_hash: String::new(),
                    strategy_config_hash: String::new(),
                    runtime_strategy_cfg_sha256: String::new(),
                    cost_model_version: cost_ver.into(),
                    cost_table_origin: arb_types::CostTableOrigin::ConservativePublicPrior,
                    data_fidelity: arb_types::DataFidelity::RawL2,
                    valid_until_ms: prior_ttl,
                    min_sample_n: 100,
                    min_independent_clusters: 30,
                    allowed_regimes: Vec::new(),
                    allowed_symbols: Vec::new(),
                    allowed_venues: Vec::new(),
                    validation_report_id: Some(report_id.into()),
                    validation_report_sha256: Some(rep.report_sha256),
                    oos_start_ms: 0,
                    oos_end_ms: 0,
                    revoked: false,
                    min_notional_usd: dec!(10),
                    max_notional_usd: dec!(250),
                    horizon_ms: 60_000,
                    oos_mean_gross_bps: Decimal::ZERO,
                    oos_lower_gross_bps: Decimal::ZERO,
                    oos_p_win: Decimal::ZERO,
                    sample_n: 0,
                    independent_clusters: 0,
                    calibration_bins: Vec::new(),
                },
                now_ms,
            )
            .expect("register valid model");

        let inst_valid = StrategyInstance {
            instance_id: "inst-valid".into(),
            archetype: StrategyArchetype::SpatialTakerTaker,
            stage: InstanceLifecycleStage::CanaryLive,
            enabled: true,
            pause_new_orders: false,
            order_notional_usd: dec!(100),
            min_net_spread_bps: dec!(5),
            symbols: vec!["SOL/USDT".into()],
            ..Default::default()
        };
        engine
            .rule_engine
            .upsert_instance_cas(inst_valid, None)
            .unwrap();
        engine
            .rule_engine
            .bind_instance_calibration("inst-valid", valid_model_hash, cost_ver, now_ms)
            .expect("bind valid");

        valid_model
    };

    // engine 已释放 redb 独占锁后，直接注入历史未暂停实例、VerifiedExchangeArchive 模型与 K 线账本
    {
        let inst_legacy = StrategyInstance {
            instance_id: "inst-legacy".into(),
            archetype: StrategyArchetype::SpatialTakerTaker,
            stage: InstanceLifecycleStage::CanaryLive,
            enabled: true,
            pause_new_orders: false,
            approved_model_hash: Some(legacy_model_hash.into()),
            approved_cost_model_version: Some(cost_ver.into()),
            version: 1,
            ..Default::default()
        };
        let mut legacy_model = valid_model;
        legacy_model.model_id = "legacy-archive".into();
        legacy_model.model_hash = legacy_model_hash.into();
        legacy_model.data_fidelity = arb_types::DataFidelity::VerifiedExchangeArchive;
        legacy_model.revoked = false;
        let rel_store = arb_control_plane::persistence::RelationalStore::open(Some(dir_path.as_path()))
            .expect("open redb");
        rel_store
            .upsert_instance_json(
                &inst_legacy.instance_id,
                inst_legacy.archetype.as_key(),
                now_ms,
                &serde_json::to_string(&inst_legacy).unwrap(),
            )
            .expect("inject legacy instance row");
        rel_store
            .insert_validation_model(&legacy_model)
            .expect("inject legacy archive model");

        // 注入历史 Live K 线账本（enabled=true）与带持仓/成交的 Paper 账本
        let cand = verified_24_paper_trial_specs().into_iter().next().unwrap().0;
        let mut live_kline = KlineTrialLedgerState::new_paper_ledger(
            cand.clone(),
            "live",
            ExchangeId::Binance,
            now_ms,
        );
        live_kline.strategy_id = "live::bn-main::ETH_1h_st_half_193".into();
        live_kline.execution_mode = KlineExecutionMode::Live;
        live_kline.enabled = true;
        live_kline.pause_new_orders = false;
        live_kline.account_id = Some("bn-main".into());
        rel_store.upsert_kline_trial_ledger(&live_kline).unwrap();

        let mut paper_kline = KlineTrialLedgerState::new_paper_ledger(
            cand,
            "preliminary_tier_a",
            ExchangeId::Binance,
            now_ms,
        );
        paper_kline.positions.push(TrialVirtualPosition {
            symbol: "ETH/USDT".into(),
            direction: 1,
            quantity: dec!(0.1),
            entry_price: dec!(3000),
            last_price: dec!(3010),
            notional_usd: dec!(300),
            stop_price: None,
            take_profit_price: None,
            trailing_atr_mult: None,
            entry_atr: dec!(10),
            peak_fav_price: dec!(3010),
            opened_at_ms: now_ms,
            opened_bar_close_ms: now_ms,
            ladder_filled_rungs: 1,
            ladder_pending: Vec::new(),
            entry_fee_usd: Decimal::ZERO,
            unrealized_pnl_usd: dec!(1),
        });
        paper_kline.recent_trades.push(TrialTradeRecord {
            trade_id: "paper-leak-check".into(),
            symbol: "ETH/USDT".into(),
            direction: 1,
            entry_price: dec!(3000),
            exit_price: dec!(3010),
            quantity: dec!(0.1),
            notional_usd: dec!(300),
            gross_pnl_usd: dec!(1),
            fee_usd: dec!(0.15),
            net_pnl_usd: dec!(0.85),
            opened_at_ms: now_ms,
            closed_at_ms: now_ms + 1_000,
            exit_reason: "tp".into(),
            exchange_order_id: None,
        });
        rel_store.upsert_kline_trial_ledger(&paper_kline).unwrap();
    }

    // 2. 同配置冷重启：旧 archive 模型必被自动撤销且 inst-legacy 必暂停；有效新 RawL2 模型与 inst-valid 存活！
    {
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg.clone()),
            Some(dir_path.as_path()),
        );
        let vs = engine.rule_engine.validation_store_snapshot();
        assert!(vs.get_model(valid_model_hash).is_some(), "valid RawL2 model MUST survive");
        assert!(vs.get_model(legacy_model_hash).is_none(), "legacy archive model MUST be excluded");
        assert!(engine.rule_engine.get_instance("inst-legacy").unwrap().pause_new_orders);
        assert!(!engine.rule_engine.get_instance("inst-valid").unwrap().pause_new_orders);

        // 历史 Live K 线账本必冻结为停用+只平不开，启用与旁路平仓均拒绝
        let lk = engine
            .kline_trials
            .get_ledger("live::bn-main::ETH_1h_st_half_193")
            .expect("historical live kline loaded");
        assert!(!lk.enabled && lk.pause_new_orders);
        assert!(engine
            .kline_trials
            .toggle_trial("live::bn-main::ETH_1h_st_half_193", true, false, false)
            .is_err());

        // 主 strategy_records 绝不泄漏模拟或历史 K 线虚拟记录
        let rec = engine.strategy_records_bounded(Some(100));
        assert!(rec["positions"].as_array().unwrap().is_empty());
        assert!(rec["orders"].as_array().unwrap().is_empty());
        assert!(rec["trades"].as_array().unwrap().is_empty());
        assert!(rec["history"].as_array().unwrap().is_empty());
        assert!(rec["executions"].as_array().unwrap().is_empty());
    }
    // 待 engine 释放 redb 独占锁后，确认旧 archive 模型在库中已持久化为 revoked=true
    {
        let rel_store = arb_control_plane::persistence::RelationalStore::open(Some(dir_path.as_path()))
            .expect("open redb");
        let db_models = rel_store.load_validation_models().unwrap();
        let legacy_row = db_models
            .iter()
            .find(|m| m.model_hash == legacy_model_hash)
            .expect("legacy row kept for audit");
        assert!(legacy_row.revoked, "legacy archive model MUST be revoked in DB");
    }

    // 3. 修改 SystemConfig.strategies.spatial.slippage_buffer_bps 后冷重启：
    //    原 valid 模型因 runtime_strategy_cfg_sha256 失配必被自动撤销且 inst-valid 必暂停
    let mut drifted_cfg = cfg;
    drifted_cfg.strategies.spatial.slippage_buffer_bps += dec!(2.5);
    {
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(drifted_cfg),
            Some(dir_path.as_path()),
        );
        let vs = engine.rule_engine.validation_store_snapshot();
        assert!(
            vs.get_model(valid_model_hash).is_none(),
            "runtime strategy config drift MUST invalidate old model on cold restart"
        );
        assert!(
            engine.rule_engine.get_instance("inst-valid").unwrap().pause_new_orders,
            "inst-valid MUST be auto-paused after runtime strategy config drift"
        );
    }
    // 待 engine 释放 redb 独占锁后，确认配置漂移后的 valid 模型在库中也已持久化为 revoked=true
    {
        let rel_store = arb_control_plane::persistence::RelationalStore::open(Some(dir_path.as_path()))
            .expect("open redb");
        let db_models = rel_store.load_validation_models().unwrap();
        let valid_row = db_models
            .iter()
            .find(|m| m.model_hash == valid_model_hash)
            .expect("valid row kept for audit");
        assert!(
            valid_row.revoked,
            "runtime strategy config drift MUST persist revoked=true in DB"
        );
    }

    let _ = std::fs::remove_dir_all(&dir_path);
}

#[test]
fn audit_20261222_migration_0007_and_source_code_drift_cold_restart() {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;

    // 1. 验证 SQL 迁移 0007 覆盖成本表撤销、全部四类指纹与 K 线实盘冻结，且不改写已签封报告 payload.is_promotable
    let sql = include_str!(
        "../migrations/0007_v7_revoke_legacy_synthetic_models_and_disable_kline_live.sql"
    );
    let upper_sql = sql.to_ascii_uppercase();
    for forbidden in ["DROP ", "TRUNCATE ", "DELETE FROM "] {
        assert!(!upper_sql.contains(forbidden), "migration 0007 must not contain '{forbidden}'");
    }
    assert!(
        !sql.contains("'{is_promotable}'"),
        "migration 0007 MUST NOT mutate signed report payload.is_promotable (breaks canonical SHA-256)"
    );
    assert!(
        sql.contains("'{revoked}'"),
        "migration 0007 must mark revoked reports/models/costs via seal-safe payload.revoked"
    );
    let update_count = upper_sql.split_whitespace().filter(|w| *w == "UPDATE").count();
    let where_count = upper_sql.split_whitespace().filter(|w| *w == "WHERE").count();
    assert!(update_count >= 4 && where_count >= update_count, "every UPDATE in 0007 must carry a WHERE clause (update={update_count}, where={where_count})");
    for needle in [
        "UPDATE arb_v7_cost_models",
        "source_dataset_fidelity",
        "dataset_capture_chain_hmac",
        "UPDATE arb_v7_validation_reports",
        "UPDATE arb_v7_validation_models",
        "UPDATE arb_v7_kline_trial_ledgers",
        "strategy_code_sha256",
        "strategy_params_hash",
        "strategy_config_hash",
        "runtime_strategy_cfg_sha256",
    ] {
        assert!(sql.contains(needle), "migration 0007 missing '{needle}'");
    }

    // 2. 验证旧 v2 保守先验成本表（无 RawL2 链式证明）与旧源码指纹报告在冷重启时逐条撤销且不误伤新模型
    let dir_path = std::env::temp_dir().join(format!("arb_audit_m0007_{}", Uuid::new_v4()));
    let datasets_root = dir_path.join("raw_l2_datasets");
    let start_ms = 1_770_000_000_000i64;
    let step_ms = 5_000_000i64;
    let now_ms = start_ms + 52 * 86_400_000;
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.execution_mode = arb_config::ExecutionMode::Live;

    let (valid_cost, valid_rep, valid_model, valid_hash) = {
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg.clone()),
            Some(dir_path.as_path()),
        );
        engine.rule_engine.set_raw_l2_datasets_root(datasets_root.clone());
        let paired_frames: Vec<_> = (0..850usize)
            .map(|i| {
                let sell_bid = match i % 5 {
                    0 | 1 => dec!(100.70),
                    2 => dec!(101.20),
                    _ => dec!(101.70),
                };
                build_test_live_ws_pair(
                    (i + 1) as u64,
                    start_ms + (i as i64) * step_ms,
                    "SOL/USDT",
                    dec!(99.98),
                    dec!(100.00),
                    sell_bid,
                    sell_bid + dec!(0.02),
                )
            })
            .collect();
        engine
            .rule_engine
            .ingest_live_ws_raw_l2_dataset(
                "sol_m0007_v1",
                "sess-m0007-001",
                "live_ws_l2://okx+binance/sol_usdt_depth5",
                &paired_frames,
                now_ms,
            )
            .expect("ingest sol_m0007_v1");
        let prior_ttl = now_ms + 3 * 86_400_000;
        let valid_cost = engine
            .rule_engine
            .bootstrap_public_prior_cost_table(
                arb_control_plane::rules::BootstrapPublicPriorCostRequest {
                    version: "prior_m0007_valid".into(),
                    dataset_name: "sol_m0007_v1".into(),
                    valid_until_ms: prior_ttl,
                    conservative_multiplier: dec!(1.5),
                },
                &cfg,
                now_ms,
            )
            .expect("bootstrap valid prior");
        let valid_rep = engine
            .rule_engine
            .execute_and_seal_validation_run(
                arb_control_plane::rules::ExecuteValidationRunRequest {
                    report_id: "rep-m0007-valid".into(),
                    algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
                    cost_model_version: "prior_m0007_valid".into(),
                    dataset_name: "sol_m0007_v1".into(),
                    symbol: "SOL/USDT".into(),
                    initial_capital_usd: dec!(500_000),
                    order_notional_usd: dec!(100),
                    min_net_spread_bps: dec!(5),
                    network_latency_ms: 0,
                    folds: 4,
                    purge_ms: 0,
                    holdout_fraction: 0.20,
                },
                now_ms,
            )
            .expect("seal valid report");
        let valid_hash = "sha256:m0007_valid_model_01";
        let valid_model = engine
            .rule_engine
            .register_validation_model(
                arb_types::ApprovedModelRecord {
                    model_id: "m0007-valid".into(),
                    model_hash: valid_hash.into(),
                    algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
                    strategy_code_sha256: String::new(),
                    strategy_params_hash: String::new(),
                    strategy_config_hash: String::new(),
                    runtime_strategy_cfg_sha256: String::new(),
                    cost_model_version: "prior_m0007_valid".into(),
                    cost_table_origin: arb_types::CostTableOrigin::ConservativePublicPrior,
                    data_fidelity: arb_types::DataFidelity::RawL2,
                    valid_until_ms: prior_ttl,
                    min_sample_n: 100,
                    min_independent_clusters: 30,
                    allowed_regimes: Vec::new(),
                    allowed_symbols: Vec::new(),
                    allowed_venues: Vec::new(),
                    validation_report_id: Some("rep-m0007-valid".into()),
                    validation_report_sha256: Some(valid_rep.report_sha256.clone()),
                    oos_start_ms: 0,
                    oos_end_ms: 0,
                    revoked: false,
                    min_notional_usd: dec!(10),
                    max_notional_usd: dec!(250),
                    horizon_ms: 60_000,
                    oos_mean_gross_bps: Decimal::ZERO,
                    oos_lower_gross_bps: Decimal::ZERO,
                    oos_p_win: Decimal::ZERO,
                    sample_n: 0,
                    independent_clusters: 0,
                    calibration_bins: Vec::new(),
                },
                now_ms,
            )
            .expect("register valid model");

        let inst_valid = StrategyInstance {
            instance_id: "inst-m0007-valid".into(),
            archetype: StrategyArchetype::SpatialTakerTaker,
            stage: InstanceLifecycleStage::CanaryLive,
            enabled: true,
            pause_new_orders: false,
            order_notional_usd: dec!(100),
            min_net_spread_bps: dec!(5),
            symbols: vec!["SOL/USDT".into()],
            ..Default::default()
        };
        engine
            .rule_engine
            .upsert_instance_cas(inst_valid, None)
            .unwrap();
        engine
            .rule_engine
            .bind_instance_calibration("inst-m0007-valid", valid_hash, "prior_m0007_valid", now_ms)
            .expect("bind valid");

        (valid_cost, valid_rep, valid_model, valid_hash.to_string())
    };

    let legacy_cost_original_ttl = valid_cost.valid_until_ms;
    // 用持久化私钥签发旧 v2 成本表 + 旧源码指纹报告与模型（模拟旧版二进制历史库记录）
    {
        let rel_store = arb_control_plane::persistence::RelationalStore::open(Some(dir_path.as_path()))
            .expect("open redb");
        let inst_old_code = StrategyInstance {
            instance_id: "inst-m0007-old-code".into(),
            archetype: StrategyArchetype::SpatialTakerTaker,
            stage: InstanceLifecycleStage::CanaryLive,
            enabled: true,
            pause_new_orders: false,
            approved_model_hash: Some("sha256:m0007_old_code_model".into()),
            approved_cost_model_version: Some("prior_m0007_valid".into()),
            version: 1,
            ..Default::default()
        };
        rel_store
            .upsert_instance_json(
                &inst_old_code.instance_id,
                inst_old_code.archetype.as_key(),
                now_ms,
                &serde_json::to_string(&inst_old_code).unwrap(),
            )
            .expect("inject historical old-code instance row");
        let raw_key_json = rel_store
            .load_governance_state_json("validation_report_seal_key_enc")
            .unwrap()
            .expect("seal key");
        let key_val: serde_json::Value = serde_json::from_str(&raw_key_json).unwrap();
        let key_hex = arb_security::SecretCipher::from_env()
            .decrypt(key_val["key_enc"].as_str().unwrap())
            .unwrap();
        let key_bytes = hex::decode(key_hex.trim()).unwrap();

        // R5-01: 构造真实 HEAD 3269fe0 旧版 JSON 形状（不含 revoked / source_dataset_fidelity / dataset_capture_chain_hmac）
        let mut legacy_cost = valid_cost;
        legacy_cost.version = "prior_m0007_legacy_v2".into();
        legacy_cost.revoked = false;
        if let Some(ref mut p) = legacy_cost.provenance {
            p.source_dataset_fidelity = None;
            p.dataset_capture_chain_hmac = None;
            p.server_seal_hmac.clear();
        }
        let raw_head_cost_json = serde_json::to_string(&legacy_cost).unwrap();
        assert!(
            !raw_head_cost_json.contains("\"revoked\"")
                && !raw_head_cost_json.contains("source_dataset_fidelity")
                && !raw_head_cost_json.contains("dataset_capture_chain_hmac"),
            "HEAD legacy cost JSON must omit new fields: {raw_head_cost_json}"
        );
        let mut head_cost_hasher = <sha2::Sha256 as sha2::Digest>::new();
        sha2::Digest::update(&mut head_cost_hasher, b"arb_cost_table_v3:");
        sha2::Digest::update(&mut head_cost_hasher, raw_head_cost_json.as_bytes());
        let head_cost_canon = format!("sha256:{}", hex::encode(sha2::Digest::finalize(head_cost_hasher)));
        assert_eq!(
            legacy_cost.canonical_sha256(),
            head_cost_canon,
            "R5-01: current canonical_sha256 MUST equal authentic HEAD canonical digest"
        );
        let mut mac = HmacSha256::new_from_slice(&key_bytes).unwrap();
        mac.update(legacy_cost.seal_signing_payload().as_bytes());
        legacy_cost.provenance.as_mut().unwrap().server_seal_hmac =
            format!("hmac-sha256:{}", hex::encode(mac.finalize().into_bytes()));
        rel_store.insert_cost_model(&legacy_cost).unwrap();

        // R5-02: 构造真实 HEAD 3269fe0 旧版验证报告 JSON 形状（不含四个新增指纹键与 revoked）
        let mut head_rep_base = valid_rep.clone();
        head_rep_base.provenance.strategy_code_sha256.clear();
        head_rep_base.provenance.strategy_params_hash.clear();
        head_rep_base.provenance.strategy_config_hash.clear();
        head_rep_base.provenance.runtime_strategy_cfg_sha256.clear();
        head_rep_base.revoked = false;
        head_rep_base.is_promotable = true;
        head_rep_base.report_sha256.clear();
        head_rep_base.provenance.server_seal_hmac.clear();

        let sign_head_v2_report = |report_id: &str| {
            let mut r = head_rep_base.clone();
            r.report_id = report_id.into();
            let raw = serde_json::to_string(&r).unwrap();
            for forbidden in [
                "strategy_code_sha256",
                "strategy_params_hash",
                "strategy_config_hash",
                "runtime_strategy_cfg_sha256",
                "\"revoked\"",
            ] {
                assert!(
                    !raw.contains(forbidden),
                    "HEAD legacy report JSON must omit {forbidden}"
                );
            }
            let mut h = <sha2::Sha256 as sha2::Digest>::new();
            sha2::Digest::update(&mut h, b"arb_validation_report_v2:");
            sha2::Digest::update(&mut h, raw.as_bytes());
            let head_sha = format!("sha256:{}", hex::encode(sha2::Digest::finalize(h)));
            assert_eq!(
                r.compute_canonical_sha256(),
                head_sha,
                "R5-02: current compute_canonical_sha256 MUST equal authentic HEAD report SHA-256"
            );
            r.report_sha256 = head_sha;
            let v2_payload = format!(
                "arb_report_seal_v2:{}:{}:{}:{}:{}:{}",
                r.report_id,
                r.report_sha256,
                r.provenance.server_run_id,
                r.provenance.dataset_manifest_sha256,
                r.provenance.cost_table_sha256,
                r.provenance.executed_at_ms
            );
            let mut srmac = HmacSha256::new_from_slice(&key_bytes).unwrap();
            srmac.update(v2_payload.as_bytes());
            r.provenance.server_seal_hmac =
                format!("hmac-sha256:{}", hex::encode(srmac.finalize().into_bytes()));
            r
        };

        // 模拟 0007 SQL：仅将 JSONB payload.{revoked} 置为 true，保持 payload.is_promotable 与 HEAD report_sha256 原样不变。
        let sql_revoked_rep = sign_head_v2_report("rep-m0007-sql-revoked");
        let mut sql_rep_val = serde_json::to_value(&sql_revoked_rep).unwrap();
        sql_rep_val["revoked"] = serde_json::json!(true);
        let sql_revoked_parsed: arb_types::VerifiableValidationReport =
            serde_json::from_value(sql_rep_val).unwrap();
        assert_eq!(
            sql_revoked_parsed.report_sha256,
            sql_revoked_parsed.compute_canonical_sha256(),
            "0007 seal-safe revoked flag must preserve authentic HEAD report canonical SHA-256"
        );
        rel_store.insert_validation_report(&sql_revoked_parsed).unwrap();

        // 未经 0007 改写的真实 HEAD 旧版 v2 报告，也必须被选择性隔离而不触发全库清空。
        let unmigrated_head_rep = sign_head_v2_report("rep-m0007-unmigrated-head-v2");
        rel_store.insert_validation_report(&unmigrated_head_rep).unwrap();

        let mut old_code_rep = valid_rep;
        old_code_rep.report_id = "rep-m0007-old-code".into();
        old_code_rep.provenance.strategy_code_sha256 =
            "sha256:1111111111111111111111111111111111111111111111111111111111111111".into();
        old_code_rep.report_sha256 = old_code_rep.compute_canonical_sha256();
        let mut rmac = HmacSha256::new_from_slice(&key_bytes).unwrap();
        rmac.update(old_code_rep.seal_signing_payload().as_bytes());
        old_code_rep.provenance.server_seal_hmac =
            format!("hmac-sha256:{}", hex::encode(rmac.finalize().into_bytes()));
        rel_store.insert_validation_report(&old_code_rep).unwrap();

        let mut old_code_model = valid_model;
        old_code_model.model_id = "m0007-old-code".into();
        old_code_model.model_hash = "sha256:m0007_old_code_model".into();
        old_code_model.strategy_code_sha256 = old_code_rep.provenance.strategy_code_sha256.clone();
        old_code_model.validation_report_id = Some("rep-m0007-old-code".into());
        old_code_model.validation_report_sha256 = Some(old_code_rep.report_sha256.clone());
        rel_store.insert_validation_model(&old_code_model).unwrap();
    }

    // 3. 冷重启 #1 验证：旧 v2 成本表、0007 撤销报告与旧源码指纹模型必被隔离且不连坐有效新模型
    {
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg.clone()),
            Some(dir_path.as_path()),
        );
        let vs = engine.rule_engine.validation_store_snapshot();
        assert!(vs.get_cost_table("prior_m0007_valid").is_some());
        assert!(vs.get_cost_table("prior_m0007_legacy_v2").is_none());
        assert!(vs.get_report("rep-m0007-sql-revoked").is_none());
        assert!(vs.get_report("rep-m0007-unmigrated-head-v2").is_none());
        assert!(vs.get_model(&valid_hash).is_some());
        assert!(vs.get_model("sha256:m0007_old_code_model").is_none());
        assert!(!engine.rule_engine.get_instance("inst-m0007-valid").unwrap().pause_new_orders);
        assert!(engine.rule_engine.get_instance("inst-m0007-old-code").unwrap().pause_new_orders);
    }

    // 3b. 冷重启 #2 验证（R4-01 & R4-02 回归）：
    // 自动撤销后的旧成本表必须保留原签封 valid_until_ms，二次冷启动绝不得误判篡改或清空 ValidationStore！
    {
        let rel_store = arb_control_plane::persistence::RelationalStore::open(Some(dir_path.as_path()))
            .expect("open redb");
        let db_costs = rel_store.load_cost_models().unwrap();
        let legacy_cost_row = db_costs
            .iter()
            .find(|c| c.version == "prior_m0007_legacy_v2")
            .expect("legacy cost row retained for audit");
        assert!(legacy_cost_row.revoked);
        assert_eq!(
            legacy_cost_row.valid_until_ms, legacy_cost_original_ttl,
            "revoke_cost_model_status MUST preserve signed valid_until_ms"
        );
    }
    {
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg.clone()),
            Some(dir_path.as_path()),
        );
        let vs = engine.rule_engine.validation_store_snapshot();
        assert!(vs.get_cost_table("prior_m0007_valid").is_some(), "second cold restart must keep valid cost table");
        assert!(vs.get_cost_table("prior_m0007_legacy_v2").is_none(), "second cold restart must keep legacy cost revoked");
        assert!(vs.get_report("rep-m0007-sql-revoked").is_none(), "second cold restart must keep 0007-revoked report quarantined");
        assert!(vs.get_report("rep-m0007-unmigrated-head-v2").is_none(), "second cold restart must keep unmigrated HEAD v2 report quarantined");
        assert!(vs.get_model(&valid_hash).is_some_and(|m| !m.revoked), "second cold restart must keep valid model active");
        assert!(
            !engine.rule_engine.get_instance("inst-m0007-valid").unwrap().pause_new_orders,
            "second cold restart must not pause valid live/canary instance"
        );

        // 4. 运行期修改 strategies.spatial.symbols 必须立即撤销模型并暂停实例
        engine
            .config_mgr
            .update_with(false, |c| {
                c.strategies.spatial.symbols.push("DOGE/USDT".into());
                Ok(())
            })
            .unwrap();
        engine.rule_engine.quarantine_instances_on_runtime_config_drift();
        assert!(
            engine
                .rule_engine
                .validation_store_snapshot()
                .get_model(&valid_hash)
                .is_some_and(|m| m.revoked),
            "symbols drift MUST immediately revoke bound model"
        );
        assert!(
            engine.rule_engine.get_instance("inst-m0007-valid").unwrap().pause_new_orders,
            "symbols drift MUST immediately pause bound instance"
        );
    }

    // 5. 待 engine 释放 redb 锁后，确认旧 v2 成本表、旧源码指纹模型与 symbols 漂移模型均已持久化撤销
    {
        let rel_store = arb_control_plane::persistence::RelationalStore::open(Some(dir_path.as_path()))
            .expect("open redb");
        let db_costs = rel_store.load_cost_models().unwrap();
        let legacy_cost_row = db_costs
            .iter()
            .find(|c| c.version == "prior_m0007_legacy_v2")
            .expect("legacy cost row retained for audit");
        assert!(legacy_cost_row.revoked && legacy_cost_row.valid_until_ms == legacy_cost_original_ttl);

        let db_models = rel_store.load_validation_models().unwrap();
        let old_code_row = db_models
            .iter()
            .find(|m| m.model_hash == "sha256:m0007_old_code_model")
            .expect("old code model row retained for audit");
        assert!(old_code_row.revoked);

        let drifted_valid_row = db_models
            .iter()
            .find(|m| m.model_hash == valid_hash)
            .expect("drifted valid model row retained for audit");
        assert!(drifted_valid_row.revoked);
    }

    let _ = std::fs::remove_dir_all(&dir_path);
}

#[tokio::test]
async fn audit_20261222_round4_http_gates_chain_hmac_and_v2_harvest_hydration() {
    use arb_control_plane::security::totp::{generate_totp_code_for_step, TOTP_STEP_SECS};
    use arb_control_plane::web::build_router;
    use arb_types::{sign_cluster_request_v2, ClusterPrincipalRole};
    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    use tower::ServiceExt;
    type HmacSha256 = Hmac<Sha256>;

    let dir_path = std::env::temp_dir().join(format!("arb_audit_r4_{}", Uuid::new_v4()));
    let datasets_root = dir_path.join("raw_l2_datasets");
    let start_ms = 1_770_000_000_000i64;
    let step_ms = 5_000_000i64;
    let now_ms = start_ms + 52 * 86_400_000;
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.execution_mode = arb_config::ExecutionMode::Paper;

    let (valid_cost, _valid_hash, _ds_name) = {
        // 先预置一条仍有未平仓头寸的历史 K 线 live 账本，验证内部 canary-calibration RPC 的跨模块独占拦截。
        {
            let rel_store = arb_control_plane::persistence::RelationalStore::open(Some(dir_path.as_path()))
                .expect("open redb for legacy live kline");
            let cand = arb_strategy::screening_lab::verified_24_paper_trial_specs()
                .into_iter()
                .next()
                .unwrap()
                .0;
            let mut legacy_live = arb_strategy::screening_lab::KlineTrialLedgerState::new_paper_ledger(
                cand,
                "live",
                ExchangeId::Binance,
                now_ms,
            );
            legacy_live.strategy_id = "live::bn-r4-kline::SOL_1h_test".into();
            legacy_live.execution_mode = arb_strategy::screening_lab::KlineExecutionMode::Live;
            legacy_live.account_id = Some("bn-r4-kline".into());
            legacy_live.symbols = vec!["SOL/USDT".into()];
            legacy_live.enabled = false;
            legacy_live.positions.push(arb_strategy::screening_lab::TrialVirtualPosition {
                symbol: "SOL/USDT".into(),
                direction: 1,
                quantity: dec!(0.5),
                entry_price: dec!(100),
                last_price: dec!(100),
                notional_usd: dec!(50),
                stop_price: None,
                take_profit_price: None,
                trailing_atr_mult: None,
                entry_atr: dec!(1),
                peak_fav_price: dec!(100),
                opened_at_ms: now_ms,
                opened_bar_close_ms: now_ms,
                ladder_filled_rungs: 1,
                ladder_pending: Vec::new(),
                entry_fee_usd: Decimal::ZERO,
                unrealized_pnl_usd: Decimal::ZERO,
            });
            rel_store.upsert_kline_trial_ledger(&legacy_live).unwrap();
        }
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg.clone()),
            Some(dir_path.as_path()),
        );
        engine.rule_engine.set_raw_l2_datasets_root(datasets_root.clone());
        let paired_frames: Vec<_> = (0..850usize)
            .map(|i| {
                let sell_bid = match i % 5 {
                    0 | 1 => dec!(100.70),
                    2 => dec!(101.20),
                    _ => dec!(101.70),
                };
                build_test_live_ws_pair(
                    (i + 1) as u64,
                    start_ms + (i as i64) * step_ms,
                    "SOL/USDT",
                    dec!(99.98),
                    dec!(100.00),
                    sell_bid,
                    sell_bid + dec!(0.02),
                )
            })
            .collect();
        let ds_name = "sol_r4_v1";
        engine
            .rule_engine
            .ingest_live_ws_raw_l2_dataset(
                ds_name,
                "sess-r4-001",
                "live_ws_l2://okx+binance/sol_usdt_depth5",
                &paired_frames,
                now_ms,
            )
            .expect("ingest sol_r4_v1");

        // 1. B-01 加固验证：篡改 funding_rate_bps 或顶层 buy_bid_qty 必须被链式 HMAC / 一致性校验拦截
        let shard_path = datasets_root.join(ds_name).join("part-000.jsonl");
        let original_jsonl = std::fs::read_to_string(&shard_path).unwrap();
        let mut lines: Vec<String> = original_jsonl.lines().map(str::to_string).collect();
        let mut first_tick: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
        first_tick["funding_rate_bps"] = serde_json::json!("9.99");
        lines[0] = serde_json::to_string(&first_tick).unwrap();
        let tampered_dir = datasets_root.join("sol_r4_tampered_fr");
        std::fs::create_dir_all(&tampered_dir).unwrap();
        std::fs::write(tampered_dir.join("part-000.jsonl"), format!("{}\n", lines.join("\n"))).unwrap();
        let fr_err = engine
            .rule_engine
            .seal_controlled_dataset_manifest(
                "sol_r4_tampered_fr",
                arb_types::DataFidelity::RawL2,
                "live_ws_l2://okx+binance/sol_usdt_depth5",
                now_ms,
            )
            .unwrap_err();
        assert!(
            fr_err.to_string().contains("capture_chain_hmac"),
            "tampered funding_rate_bps must fail chain HMAC, got: {fr_err}"
        );
        let mut qty_tick: serde_json::Value = serde_json::from_str(original_jsonl.lines().next().unwrap()).unwrap();
        qty_tick["buy_bid_qty"] = serde_json::json!("9999");
        lines[0] = serde_json::to_string(&qty_tick).unwrap();
        let tampered_qty_dir = datasets_root.join("sol_r4_tampered_qty");
        std::fs::create_dir_all(&tampered_qty_dir).unwrap();
        std::fs::write(tampered_qty_dir.join("part-000.jsonl"), format!("{}\n", lines.join("\n"))).unwrap();
        let qty_err = engine
            .rule_engine
            .seal_controlled_dataset_manifest(
                "sol_r4_tampered_qty",
                arb_types::DataFidelity::RawL2,
                "live_ws_l2://okx+binance/sol_usdt_depth5",
                now_ms,
            )
            .unwrap_err();
        assert!(
            qty_err.to_string().contains("top-level BBO quantity mismatches L2 level-0"),
            "tampered top-level qty must fail L2 consistency check, got: {qty_err}"
        );

        let prior_ttl = now_ms + 3 * 86_400_000;
        let valid_cost = engine
            .rule_engine
            .bootstrap_public_prior_cost_table(
                arb_control_plane::rules::BootstrapPublicPriorCostRequest {
                    version: "prior_r4_valid".into(),
                    dataset_name: ds_name.into(),
                    valid_until_ms: prior_ttl,
                    conservative_multiplier: dec!(1.5),
                },
                &cfg,
                now_ms,
            )
            .expect("bootstrap valid prior");
        let valid_rep = engine
            .rule_engine
            .execute_and_seal_validation_run(
                arb_control_plane::rules::ExecuteValidationRunRequest {
                    report_id: "rep-r4-valid".into(),
                    algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
                    cost_model_version: "prior_r4_valid".into(),
                    dataset_name: ds_name.into(),
                    symbol: "SOL/USDT".into(),
                    initial_capital_usd: dec!(500_000),
                    order_notional_usd: dec!(100),
                    min_net_spread_bps: dec!(5),
                    network_latency_ms: 0,
                    folds: 4,
                    purge_ms: 0,
                    holdout_fraction: 0.20,
                },
                now_ms,
            )
            .expect("seal valid report");
        let valid_hash = "sha256:r4_valid_model_01";
        engine
            .rule_engine
            .register_validation_model(
                arb_types::ApprovedModelRecord {
                    model_id: "r4-valid".into(),
                    model_hash: valid_hash.into(),
                    algorithm: arb_types::AlgorithmId::SpatialTakerTaker,
                    strategy_code_sha256: String::new(),
                    strategy_params_hash: String::new(),
                    strategy_config_hash: String::new(),
                    runtime_strategy_cfg_sha256: String::new(),
                    cost_model_version: "prior_r4_valid".into(),
                    cost_table_origin: arb_types::CostTableOrigin::ConservativePublicPrior,
                    data_fidelity: arb_types::DataFidelity::RawL2,
                    valid_until_ms: prior_ttl,
                    min_sample_n: 100,
                    min_independent_clusters: 30,
                    allowed_regimes: Vec::new(),
                    allowed_symbols: Vec::new(),
                    allowed_venues: Vec::new(),
                    validation_report_id: Some("rep-r4-valid".into()),
                    validation_report_sha256: Some(valid_rep.report_sha256.clone()),
                    oos_start_ms: 0,
                    oos_end_ms: 0,
                    revoked: false,
                    min_notional_usd: dec!(10),
                    max_notional_usd: dec!(250),
                    horizon_ms: 60_000,
                    oos_mean_gross_bps: Decimal::ZERO,
                    oos_lower_gross_bps: Decimal::ZERO,
                    oos_p_win: Decimal::ZERO,
                    sample_n: 0,
                    independent_clusters: 0,
                    calibration_bins: Vec::new(),
                },
                now_ms,
            )
            .expect("register valid model");

        // 2. 预先注册不同交易所账户与一个占满 (bn-r4, SOL/USDT) 的主 OMS CanaryLive 实例
        for (id, ex) in [
            ("bn-r4", ExchangeId::Binance),
            ("okx-r4", ExchangeId::Okx),
            ("bn-r4-kline", ExchangeId::Binance),
        ] {
            engine
                .account_registry
                .upsert(arb_control_plane::accounts::UpsertAccountPayload {
                    account_id: id.into(),
                    label: id.into(),
                    exchange: ex,
                    enabled: true,
                    environment: arb_control_plane::accounts::AccountEnvironment::LocalPaper,
                    margin_mode: arb_control_plane::accounts::AccountMarginMode::UnifiedTradingAccount,
                    vip_tier: "VIP0".into(),
                    spot_maker_bps: dec!(2),
                    spot_taker_bps: dec!(5),
                    perp_maker_bps: dec!(2),
                    perp_taker_bps: dec!(5),
                    platform_token_fee_discount: false,
                    max_orders_per_sec: 10,
                    rest_weight_per_min: 600,
                    raw_api_key: None,
                    raw_api_secret: None,
                    raw_passphrase: None,
                    clear_credentials: false,
                })
                .expect("upsert account");
        }
        let oms_inst = StrategyInstance {
            instance_id: "oms-r4-existing".into(),
            archetype: StrategyArchetype::SpatialTakerTaker,
            stage: InstanceLifecycleStage::CanaryLive,
            enabled: true,
            pause_new_orders: false,
            order_notional_usd: dec!(100),
            min_net_spread_bps: dec!(5),
            account_ids: vec!["bn-r4".into(), "okx-r4".into()],
            symbols: vec!["SOL/USDT".into()],
            ..Default::default()
        };
        engine
        .rule_engine
        .upsert_instance_cas(oms_inst, None)
        .unwrap();
        engine
            .rule_engine
            .bind_instance_calibration("oms-r4-existing", valid_hash, "prior_r4_valid", now_ms)
            .expect("bind existing");

        let app = build_router(engine.clone());
        let secret = engine.fleet.cluster_secret().to_string();
        let models_before = engine.rule_engine.validation_store_snapshot().list_models().len();

        let post_canary = |req_body: serde_json::Value| {
            let body = serde_json::to_vec(&req_body).unwrap();
            let signed = sign_cluster_request_v2(
                &secret,
                ClusterPrincipalRole::DataNode,
                "dn-r4-01",
                chrono::Utc::now().timestamp_millis(),
                "POST",
                "/api/v1/cluster/internal/data-node/canary-calibration",
                &body,
            )
            .unwrap();
            let mut b = Request::builder()
                .method("POST")
                .uri("/api/v1/cluster/internal/data-node/canary-calibration")
                .header("content-type", "application/json");
            for (k, v) in signed.as_header_pairs() {
                b = b.header(k, v);
            }
            app.clone().oneshot(b.body(Body::from(body)).unwrap())
        };

        // 2a. B-02: 与主 OMS CanaryLive 冲突时 RPC 必须拒绝且实例/模型状态不被改写
        let conflict_resp = post_canary(serde_json::json!({
            "node_id": "dn-r4-01",
            "cost_model_version": "prior_r4_valid",
            "dataset_name": ds_name,
            "report_id": "rep-r4-conflict-oms",
            "algorithm": "spatial_taker_taker",
            "symbol": "SOL/USDT",
            "order_notional_usd": "100",
            "min_net_spread_bps": "5",
            "bind_instance_id": "canary-r4-conflict",
            "bind_account_ids": ["bn-r4", "okx-r4"]
        }))
        .await
        .unwrap();
        assert_eq!(conflict_resp.status(), StatusCode::BAD_REQUEST);
        assert!(engine.rule_engine.get_instance("canary-r4-conflict").is_none());
        assert!(engine.rule_engine.get_instance("oms-r4-existing").unwrap().enabled);
        assert_eq!(
            engine.rule_engine.validation_store_snapshot().list_models().len(),
            models_before
        );

        // 2b. B-02: 账户角色缺失时 RPC 必须拒绝且零副作用
        let role_resp = post_canary(serde_json::json!({
            "node_id": "dn-r4-01",
            "cost_model_version": "prior_r4_valid",
            "dataset_name": ds_name,
            "report_id": "rep-r4-bad-role",
            "algorithm": "spatial_taker_taker",
            "symbol": "SOL/USDT",
            "order_notional_usd": "100",
            "min_net_spread_bps": "5",
            "bind_instance_id": "canary-r4-bad-role",
            "bind_account_ids": []
        }))
        .await
        .unwrap();
        assert_eq!(role_resp.status(), StatusCode::BAD_REQUEST);
        assert!(engine.rule_engine.get_instance("canary-r4-bad-role").is_none());
        assert_eq!(
            engine.rule_engine.validation_store_snapshot().list_models().len(),
            models_before
        );

        // 2c. B-02: 与仍有持仓的历史 K 线 live 账本 (bn-r4-kline, SOL/USDT) 冲突时 RPC 必须拒绝且零副作用
        let kline_conflict_resp = post_canary(serde_json::json!({
            "node_id": "dn-r4-01",
            "cost_model_version": "prior_r4_valid",
            "dataset_name": ds_name,
            "report_id": "rep-r4-conflict-kline",
            "algorithm": "spatial_taker_taker",
            "symbol": "SOL/USDT",
            "order_notional_usd": "100",
            "min_net_spread_bps": "5",
            "bind_instance_id": "canary-r4-conflict-kline",
            "bind_account_ids": ["bn-r4-kline", "okx-r4"]
        }))
        .await
        .unwrap();
        assert_eq!(kline_conflict_resp.status(), StatusCode::BAD_REQUEST);
        assert!(engine.rule_engine.get_instance("canary-r4-conflict-kline").is_none());
        assert_eq!(
            engine.rule_engine.validation_store_snapshot().list_models().len(),
            models_before
        );

        // 2d. 独占命名空间隔离：主 OMS 不得冒用历史 K 线 live 账本 ID 绕过独占检查
        let spoof_resp = post_canary(serde_json::json!({
            "node_id": "dn-r4-01",
            "cost_model_version": "prior_r4_valid",
            "dataset_name": ds_name,
            "report_id": "rep-r4-spoof-kline-id",
            "algorithm": "spatial_taker_taker",
            "symbol": "SOL/USDT",
            "order_notional_usd": "100",
            "min_net_spread_bps": "5",
            "bind_instance_id": "live::bn-r4-kline::SOL_1h_test",
            "bind_account_ids": ["bn-r4-kline", "okx-r4"]
        }))
        .await
        .unwrap();
        assert_eq!(spoof_resp.status(), StatusCode::BAD_REQUEST);
        assert!(engine.rule_engine.get_instance("live::bn-r4-kline::SOL_1h_test").is_none());
        assert_eq!(
            engine.rule_engine.validation_store_snapshot().list_models().len(),
            models_before
        );
        // 历史只读 live K 线账本禁止通过 set_pause_new_orders 解除暂停
        assert!(
            engine
                .kline_trials
                .set_pause_new_orders("live::bn-r4-kline::SOL_1h_test", false)
                .is_err(),
            "historical live kline ledger MUST reject unpausing"
        );

        // 3. B-04: POST /api/admin/config/import 请求 live 无凭据提前返回 400 时仍必须立即撤销失配模型并暂停实例
        engine
            .rbac
            .upsert_user(
                "sa_r4".into(),
                "Super Admin".into(),
                arb_control_plane::security::UserRole::SuperAdmin,
                Some("StrongSuperPass#2026".into()),
                true,
            )
            .expect("create superadmin");
        let login_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/auth/login")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::json!({ "username": "sa_r4", "password": "StrongSuperPass#2026" }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let login_body: serde_json::Value =
            serde_json::from_slice(&to_bytes(login_res.into_body(), 32768).await.unwrap()).unwrap();
        let bearer = if login_body["totp_required"].as_bool() == Some(true) {
            let step = chrono::Utc::now().timestamp().div_euclid(TOTP_STEP_SECS);
            let otp = generate_totp_code_for_step(login_body["secret_base32"].as_str().unwrap(), step).unwrap();
            let v_res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/auth/totp/verify")
                        .header("content-type", "application/json")
                        .body(Body::from(
                            serde_json::json!({
                                "challenge_token": login_body["challenge_token"],
                                "totp_code": otp
                            })
                            .to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            let v_body: serde_json::Value =
                serde_json::from_slice(&to_bytes(v_res.into_body(), 32768).await.unwrap()).unwrap();
            format!("Bearer {}", v_body["session"]["token"].as_str().unwrap())
        } else {
            format!("Bearer {}", login_body["session"]["token"].as_str().unwrap())
        };

        let mut drifted_cfg = engine.config_mgr.get();
        drifted_cfg.execution_mode = arb_config::ExecutionMode::Live;
        drifted_cfg.strategies.spatial.symbols.push("DOGE/USDT".into());
        let drifted_toml = toml::to_string(&drifted_cfg).unwrap();
        let import_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/admin/config/import-toml")
                    .header("content-type", "application/json")
                    .header("authorization", &bearer)
                    .body(Body::from(serde_json::json!({ "toml": drifted_toml }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(import_res.status(), StatusCode::BAD_REQUEST);
        assert_eq!(engine.config_mgr.get().execution_mode, arb_config::ExecutionMode::Paper);
        assert!(
            engine
                .rule_engine
                .validation_store_snapshot()
                .get_model(valid_hash)
                .is_some_and(|m| m.revoked),
            "import_toml early return MUST revoke drifted model immediately"
        );
        assert!(
            engine.rule_engine.get_instance("oms-r4-existing").unwrap().pause_new_orders,
            "import_toml early return MUST pause bound live/canary instance immediately"
        );

        (valid_cost, valid_hash.to_string(), ds_name.to_string())
    };

    // 4. §2.3 兼容性验证：合法历史 v2 封签的 LiveExecutionHarvest 成本表在冷重启水合时不得触发全库清空
    {
        let rel_store = arb_control_plane::persistence::RelationalStore::open(Some(dir_path.as_path()))
            .expect("open redb");
        let raw_key_json = rel_store
            .load_governance_state_json("validation_report_seal_key_enc")
            .unwrap()
            .expect("seal key");
        let key_val: serde_json::Value = serde_json::from_str(&raw_key_json).unwrap();
        let key_hex = arb_security::SecretCipher::from_env()
            .decrypt(key_val["key_enc"].as_str().unwrap())
            .unwrap();
        let key_bytes = hex::decode(key_hex.trim()).unwrap();

        let mut legacy_harvest = valid_cost;
        legacy_harvest.version = "harvest_legacy_v2_ok".into();
        legacy_harvest.revoked = false;
        if let Some(ref mut p) = legacy_harvest.provenance {
            p.origin = arb_types::CostTableOrigin::LiveExecutionHarvest;
            p.source_dataset_fidelity = None;
            p.dataset_capture_chain_hmac = None;
            p.server_seal_hmac.clear();
        }
        let raw_harvest_json = serde_json::to_string(&legacy_harvest).unwrap();
        assert!(
            !raw_harvest_json.contains("\"revoked\"")
                && !raw_harvest_json.contains("source_dataset_fidelity")
                && !raw_harvest_json.contains("dataset_capture_chain_hmac"),
            "HEAD legacy harvest cost JSON must omit new fields"
        );
        let mut mac = HmacSha256::new_from_slice(&key_bytes).unwrap();
        mac.update(legacy_harvest.seal_signing_payload().as_bytes());
        legacy_harvest.provenance.as_mut().unwrap().server_seal_hmac =
            format!("hmac-sha256:{}", hex::encode(mac.finalize().into_bytes()));
        rel_store.insert_cost_model(&legacy_harvest).unwrap();
    }
    for restart in 1..=2 {
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg.clone()),
            Some(dir_path.as_path()),
        );
        let vs = engine.rule_engine.validation_store_snapshot();
        assert!(
            vs.get_cost_table("harvest_legacy_v2_ok").is_some(),
            "restart #{restart}: valid legacy v2 LiveExecutionHarvest cost table must hydrate cleanly"
        );
        assert!(
            vs.get_cost_table("prior_r4_valid").is_some(),
            "restart #{restart}: valid v3 RawL2 cost table must remain hydrated"
        );
    }

    let _ = std::fs::remove_dir_all(&dir_path);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn audit_20261222_concurrent_live_upsert_exclusivity_lock() {
    use arb_control_plane::security::totp::{generate_totp_code_for_step, TOTP_STEP_SECS};
    use arb_control_plane::web::build_router;
    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use std::sync::Arc;
    use tokio::sync::Barrier;
    use tower::ServiceExt;

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    for (id, ex) in [("bn-r6", ExchangeId::Binance), ("okx-r6", ExchangeId::Okx)] {
        engine
            .account_registry
            .upsert(arb_control_plane::accounts::UpsertAccountPayload {
                account_id: id.into(),
                label: id.into(),
                exchange: ex,
                enabled: true,
                environment: arb_control_plane::accounts::AccountEnvironment::LocalPaper,
                margin_mode: arb_control_plane::accounts::AccountMarginMode::UnifiedTradingAccount,
                vip_tier: "VIP0".into(),
                spot_maker_bps: dec!(2),
                spot_taker_bps: dec!(5),
                perp_maker_bps: dec!(2),
                perp_taker_bps: dec!(5),
                platform_token_fee_discount: false,
                max_orders_per_sec: 10,
                rest_weight_per_min: 600,
                raw_api_key: None,
                raw_api_secret: None,
                raw_passphrase: None,
                clear_credentials: false,
            })
            .expect("upsert account");
    }
    engine
        .rbac
        .upsert_user(
            "sa_r6".into(),
            "Super Admin".into(),
            arb_control_plane::security::UserRole::SuperAdmin,
            Some("StrongSuperPass#2026".into()),
            true,
        )
        .expect("create superadmin");

    let app = build_router(engine.clone());
    let login_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/login")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({ "username": "sa_r6", "password": "StrongSuperPass#2026" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let login_body: serde_json::Value =
        serde_json::from_slice(&to_bytes(login_res.into_body(), 32768).await.unwrap()).unwrap();
    let bearer = if login_body["totp_required"].as_bool() == Some(true) {
        let step = chrono::Utc::now().timestamp().div_euclid(TOTP_STEP_SECS);
        let otp = generate_totp_code_for_step(login_body["secret_base32"].as_str().unwrap(), step).unwrap();
        let v_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/auth/totp/verify")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "challenge_token": login_body["challenge_token"],
                            "totp_code": otp
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let v_body: serde_json::Value =
            serde_json::from_slice(&to_bytes(v_res.into_body(), 32768).await.unwrap()).unwrap();
        format!("Bearer {}", v_body["session"]["token"].as_str().unwrap())
    } else {
        format!("Bearer {}", login_body["session"]["token"].as_str().unwrap())
    };

    // 使用多线程 Tokio runtime + Barrier 在同一时刻放行 4 个竞争同一 (bn-r6, ETH/USDT) 的 CanaryLive 请求
    let barrier = Arc::new(Barrier::new(4));
    let mut handles = Vec::with_capacity(4);
    for idx in 0..4usize {
        let app_c = app.clone();
        let auth_c = bearer.clone();
        let b_c = Arc::clone(&barrier);
        let race_inst = StrategyInstance {
            instance_id: format!("race-mt-eth-{idx}"),
            name: format!("race-mt-eth-{idx}"),
            archetype: StrategyArchetype::SpatialTakerTaker,
            stage: InstanceLifecycleStage::CanaryLive,
            enabled: true,
            symbols: vec!["ETH/USDT".into()],
            account_ids: vec!["bn-r6".into(), "okx-r6".into()],
            order_notional_usd: dec!(100),
            min_net_spread_bps: dec!(5),
            ..Default::default()
        };
        let payload = serde_json::to_string(&race_inst).unwrap();
        handles.push(tokio::spawn(async move {
            b_c.wait().await;
            app_c
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri("/api/admin/instances")
                        .header("content-type", "application/json")
                        .header("authorization", &auth_c)
                        .body(Body::from(payload))
                        .unwrap(),
                )
                .await
                .unwrap()
                .status()
        }));
    }
    let mut statuses = Vec::with_capacity(4);
    for h in handles {
        statuses.push(h.await.unwrap());
    }
    let ok_count = statuses.iter().filter(|s| **s == StatusCode::OK).count();
    let conflict_count = statuses.iter().filter(|s| **s == StatusCode::CONFLICT).count();
    assert_eq!(ok_count, 1, "exactly one concurrent live upsert may win under multi-thread barrier, got {statuses:?}");
    assert_eq!(conflict_count, 3, "all three losers must receive 409 CONFLICT, got {statuses:?}");

    // L6-01: 隔离引擎下仅保留单一 Binance 账户，调用真实跨所模板 tpl-majors-bbo-ioc 必须触达 validate_account_roles 并严格返回 400
    let preset_engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    for acc in preset_engine.account_registry.list() {
        let mut disabled = arb_control_plane::accounts::UpsertAccountPayload {
            account_id: acc.account_id,
            label: acc.label,
            exchange: acc.exchange,
            enabled: false,
            environment: acc.environment,
            margin_mode: acc.margin_mode,
            vip_tier: acc.vip_tier,
            spot_maker_bps: acc.spot_maker_bps,
            spot_taker_bps: acc.spot_taker_bps,
            perp_maker_bps: acc.perp_maker_bps,
            perp_taker_bps: acc.perp_taker_bps,
            platform_token_fee_discount: acc.platform_token_fee_discount,
            max_orders_per_sec: acc.max_orders_per_sec,
            rest_weight_per_min: acc.rest_weight_per_min,
            raw_api_key: None,
            raw_api_secret: None,
            raw_passphrase: None,
            clear_credentials: false,
        };
        if disabled.account_id == "bn-preset-only" {
            disabled.enabled = true;
        }
        let _ = preset_engine.account_registry.upsert(disabled);
    }
    preset_engine
        .account_registry
        .upsert(arb_control_plane::accounts::UpsertAccountPayload {
            account_id: "bn-preset-only".into(),
            label: "bn-preset-only".into(),
            exchange: ExchangeId::Binance,
            enabled: true,
            environment: arb_control_plane::accounts::AccountEnvironment::LocalPaper,
            margin_mode: arb_control_plane::accounts::AccountMarginMode::UnifiedTradingAccount,
            vip_tier: "VIP0".into(),
            spot_maker_bps: dec!(2),
            spot_taker_bps: dec!(5),
            perp_maker_bps: dec!(2),
            perp_taker_bps: dec!(5),
            platform_token_fee_discount: false,
            max_orders_per_sec: 10,
            rest_weight_per_min: 600,
            raw_api_key: None,
            raw_api_secret: None,
            raw_passphrase: None,
            clear_credentials: false,
        })
        .expect("upsert bn-preset-only");
    preset_engine
        .rbac
        .upsert_user(
            "sa_preset".into(),
            "Super Admin".into(),
            arb_control_plane::security::UserRole::SuperAdmin,
            Some("StrongSuperPass#2026".into()),
            true,
        )
        .expect("create preset superadmin");
    let preset_app = build_router(preset_engine);
    let p_login_res = preset_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/login")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({ "username": "sa_preset", "password": "StrongSuperPass#2026" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let p_login_body: serde_json::Value =
        serde_json::from_slice(&to_bytes(p_login_res.into_body(), 32768).await.unwrap()).unwrap();
    let p_bearer = if p_login_body["totp_required"].as_bool() == Some(true) {
        let step = chrono::Utc::now().timestamp().div_euclid(TOTP_STEP_SECS);
        let otp = generate_totp_code_for_step(p_login_body["secret_base32"].as_str().unwrap(), step).unwrap();
        let v_res = preset_app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/auth/totp/verify")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "challenge_token": p_login_body["challenge_token"],
                            "totp_code": otp
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let v_body: serde_json::Value =
            serde_json::from_slice(&to_bytes(v_res.into_body(), 32768).await.unwrap()).unwrap();
        format!("Bearer {}", v_body["session"]["token"].as_str().unwrap())
    } else {
        format!("Bearer {}", p_login_body["session"]["token"].as_str().unwrap())
    };
    let preset_bad_resp = preset_app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/presets/tpl-majors-bbo-ioc/instantiate")
                .header("content-type", "application/json")
                .header("authorization", &p_bearer)
                .body(Body::from(serde_json::json!({ "stage": "canary_live" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        preset_bad_resp.status(),
        StatusCode::BAD_REQUEST,
        "cross-exchange preset without distinct target venue MUST return 400 BAD_REQUEST"
    );
    let preset_err_body: serde_json::Value =
        serde_json::from_slice(&to_bytes(preset_bad_resp.into_body(), 16384).await.unwrap()).unwrap();
    assert!(
        preset_err_body["error"].as_str().unwrap_or("").contains("交易所"),
        "expected account role validation error message, got: {preset_err_body}"
    );
}

#[tokio::test]
async fn kline_promote_live_and_demote_paper_enforce_seals_exclusivity_and_flat_check() {
    use arb_control_plane::security::totp::{generate_totp_code_for_step, TOTP_STEP_SECS};
    use arb_control_plane::web::build_router;
    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    let dir_path = std::env::temp_dir().join(format!("arb_kline_live_promo_{}", Uuid::new_v4()));
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.execution_mode = arb_config::ExecutionMode::Paper;
    let engine = ArbitrageEngine::new_with_persistence(
        ConfigManager::new_in_memory(cfg),
        Some(dir_path.as_path()),
    );
    // 播种 24 组已验证模拟试跑策略
    let seeded = engine.kline_trials.ensure_verified_24_seeded();
    assert!(seeded >= 1);

    // 构造一个已启用且有凭据的 Binance Mainnet 账户和一个 local_paper 账户
    let bn_live_acc = engine
        .account_registry
        .upsert_cas(
            arb_control_plane::accounts::UpsertAccountPayload {
                account_id: "bn-live-kline".into(),
                label: "Binance Kline Live".into(),
                exchange: ExchangeId::Binance,
                enabled: true,
                environment: arb_control_plane::accounts::AccountEnvironment::Mainnet,
                margin_mode: arb_control_plane::accounts::AccountMarginMode::ClassicSplit,
                vip_tier: String::new(),
                spot_maker_bps: dec!(10),
                spot_taker_bps: dec!(10),
                perp_maker_bps: dec!(2),
                perp_taker_bps: dec!(4.5),
                platform_token_fee_discount: false,
                max_orders_per_sec: 10,
                rest_weight_per_min: 1200,
                raw_api_key: Some("test-api-key-123456".into()),
                raw_api_secret: Some("test-api-secret-123456".into()),
                raw_passphrase: None,
                clear_credentials: false,
            },
            None,
        )
        .expect("create bn-live-kline");
    engine.account_registry.record_credential_verify_report(
        &bn_live_acc,
        chrono::Utc::now().timestamp_millis(),
        &arb_control_plane::execution::live::CredentialVerifyReport {
            exchange: ExchangeId::Binance,
            environment: "mainnet".to_string(),
            outcome: arb_control_plane::execution::live::CredentialVerifyOutcome::Verified,
            authenticated: true,
            spot_ready: true,
            perp_ready: true,
            latency_ms: 1,
            balance_summary: String::new(),
            balances: std::collections::HashMap::new(),
            summary: "ok".to_string(),
            detail: String::new(),
            detected_fees: None,
        },
    );
    engine.sync_registry_credentials_to_vault();
    engine
        .account_registry
        .upsert_cas(
            arb_control_plane::accounts::UpsertAccountPayload {
                account_id: "bn-local-paper".into(),
                label: "Binance Local Paper".into(),
                exchange: ExchangeId::Binance,
                enabled: true,
                environment: arb_control_plane::accounts::AccountEnvironment::LocalPaper,
                margin_mode: arb_control_plane::accounts::AccountMarginMode::ClassicSplit,
                vip_tier: String::new(),
                spot_maker_bps: dec!(10),
                spot_taker_bps: dec!(10),
                perp_maker_bps: dec!(2),
                perp_taker_bps: dec!(4.5),
                platform_token_fee_discount: false,
                max_orders_per_sec: 10,
                rest_weight_per_min: 1200,
                raw_api_key: Some("paper-key".into()),
                raw_api_secret: Some("paper-secret".into()),
                raw_passphrase: None,
                clear_credentials: false,
            },
            None,
        )
        .expect("create bn-local-paper");

    engine
        .rbac
        .upsert_user(
            "sa_kl".into(),
            "Super Admin".into(),
            arb_control_plane::security::UserRole::SuperAdmin,
            Some("StrongKlinePass#2026".into()),
            true,
        )
        .expect("create sa_kl");

    let app = build_router(engine.clone());
    let login_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/login")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({ "username": "sa_kl", "password": "StrongKlinePass#2026" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let login_body: serde_json::Value =
        serde_json::from_slice(&to_bytes(login_res.into_body(), 32768).await.unwrap()).unwrap();
    let bearer = if login_body["totp_required"].as_bool() == Some(true) {
        let step = chrono::Utc::now().timestamp().div_euclid(TOTP_STEP_SECS);
        let otp = generate_totp_code_for_step(login_body["secret_base32"].as_str().unwrap(), step).unwrap();
        let v_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/auth/totp/verify")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "challenge_token": login_body["challenge_token"],
                            "totp_code": otp
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let v_body: serde_json::Value =
            serde_json::from_slice(&to_bytes(v_res.into_body(), 32768).await.unwrap()).unwrap();
        format!("Bearer {}", v_body["session"]["token"].as_str().unwrap())
    } else {
        format!("Bearer {}", login_body["session"]["token"].as_str().unwrap())
    };

    let post_json = |uri: &'static str, body: serde_json::Value| {
        let app_c = app.clone();
        let auth = bearer.clone();
        async move {
            app_c
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(uri)
                        .header("content-type", "application/json")
                        .header("authorization", auth)
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap()
        }
    };

    // 1. local_paper 账户必须被拒绝
    let bad_acc = post_json(
        "/api/admin/kline-lab/promote-live",
        serde_json::json!({
            "source_strategy_id": "BTC_4h_sig1_138",
            "account_id": "bn-local-paper",
            "stage": "canary_live",
            "allocated_capital_usd": "100",
            "order_notional_usd": "50"
        }),
    )
    .await;
    assert_eq!(bad_acc.status(), StatusCode::BAD_REQUEST);

    // 2. 直接跳过 CanaryLive 升 ProductionLive 必须被拒绝
    let skip_canary = post_json(
        "/api/admin/kline-lab/promote-live",
        serde_json::json!({
            "source_strategy_id": "BTC_4h_sig1_138",
            "account_id": "bn-live-kline",
            "stage": "production_live",
            "allocated_capital_usd": "100",
            "order_notional_usd": "50"
        }),
    )
    .await;
    assert_eq!(skip_canary.status(), StatusCode::BAD_REQUEST);

    // 2b. 未满 6 关且无权威筛选报告的模拟试跑策略允许直接晋级小额金丝雀（仍受经验成本表与 HMAC 封条约束）
    let seed_only_missing_cost = post_json(
        "/api/admin/kline-lab/promote-live",
        serde_json::json!({
            "source_strategy_id": "BTC_4h_sig1_138",
            "account_id": "bn-live-kline",
            "stage": "canary_live",
            "allocated_capital_usd": "100",
            "order_notional_usd": "50",
            "keep_paper_running": true
        }),
    )
    .await;
    assert_eq!(
        seed_only_missing_cost.status(),
        StatusCode::UNPROCESSABLE_ENTITY,
        "Even without 6-gate restriction, promote-live MUST still enforce empirical cost table (422)"
    );

    // 登记通过完整 6 关且样本外闭合交易数 >= 12 的权威 OOS 筛选报告后方可准入
    let make_six_gate_eval = |sid: &str| -> arb_strategy::screening_lab::CandidateScreeningResult {
        let ledger = engine.kline_trials.get_ledger(sid).expect("seeded ledger");
        arb_strategy::screening_lab::CandidateScreeningResult {
            strategy_id: sid.to_string(),
            title_zh: ledger.candidate.title_zh.clone(),
            family: ledger.candidate.family,
            symbols: ledger.candidate.symbols.clone(),
            timeframe: ledger.candidate.timeframe,
            param_summary_zh: ledger.candidate.param_summary_zh(),
            is_return_pct: dec!(24.5),
            oos_return_pct: dec!(18.4),
            oos_benchmark_return_pct: dec!(4.2),
            oos_sharpe: dec!(2.35),
            oos_max_drawdown_pct: dec!(5.1),
            full_max_drawdown_pct: dec!(7.8),
            full_trades: 23,
            oos_trades: 6,
            oos_max_single_win_share_pct: Some(dec!(22.0)),
            gate_results: [true; 6],
            gates_passed: 6,
            passed_first_four: true,
            passed_all_six: true,
            total_fees_usd: dec!(12.5),
            funding_net_usd: dec!(1.2),
            equity_curve: Vec::new(),
            candidate: ledger.candidate,
        }
    };
    engine
        .kline_trials
        .record_screening_report(arb_strategy::screening_lab::ScreeningLabReport {
            run_id: "oos-verified-6gate-test".into(),
            venue: ExchangeId::Binance,
            lookback_days: 180,
            created_at_ms: chrono::Utc::now().timestamp_millis(),
            is_split_timestamp_ms: chrono::Utc::now().timestamp_millis() - 30 * 86_400_000,
            total_candidates: 2,
            funnel_counts: [2; 7],
            family_summaries: Vec::new(),
            leaderboard: vec![
                make_six_gate_eval("BTC_4h_sig1_138"),
                make_six_gate_eval("BTC_4h_sig1_141"),
            ],
            config: arb_strategy::screening_lab::ScreeningRunConfig::default(),
            screening_tier: "verified_six_gate_oos".into(),
            multiple_testing_trials: 24,
            bonferroni_min_oos_sharpe: dec!(1.80),
        })
        .expect("record screening report");

    // 2c. 无活跃服务端签封经验成本表时，promote-live 必须返回 422 Fail-Closed 拒绝晋级
    let missing_cost_rejected = post_json(
        "/api/admin/kline-lab/promote-live",
        serde_json::json!({
            "source_strategy_id": "BTC_4h_sig1_138",
            "account_id": "bn-live-kline",
            "stage": "canary_live",
            "allocated_capital_usd": "100",
            "order_notional_usd": "50",
            "keep_paper_running": true
        }),
    )
    .await;
    assert_eq!(
        missing_cost_rejected.status(),
        StatusCode::UNPROCESSABLE_ENTITY,
        "promote-live MUST Fail-Closed with 422 when ValidationStore has no valid empirical cost table"
    );

    // 采集并签封一份合法经验成本表 `cost_kline_promo_v1`
    let now_for_cost = chrono::Utc::now().timestamp_millis();
    let mut kline_cost_execs = Vec::new();
    for i in 0..25i64 {
        let eid = Uuid::new_v4();
        kline_cost_execs.push(ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: eid,
            execution_instance_id: None,
            opportunity_id: eid,
            round_trip_id: eid,
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::Dislocation,
            summary: "cost-harvest".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(50),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.02),
            leg_results: vec![LegExecutionResult {
                leg_index: 0,
                client_order_id: format!("cid-kl-cost-{i}"),
                exchange: ExchangeId::Binance,
                account_id: Some("bn-live-kline".into()),
                symbol: "BTC/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(0.001),
                filled_qty: dec!(0.001),
                avg_fill_price: dec!(50000),
                fee_usd: dec!(0.02),
                authoritative_fee_usd: Some(dec!(0.02)),
                quote_to_usd_fx: Some(Decimal::ONE),
                fee_in_base_qty: Decimal::ZERO,
                exchange_order_id: Some(format!("ex-kl-cost-{i}")),
                latency_us: 80,
                success: true,
                certainty: OrderDeliveryCertainty::Confirmed,
                is_rollback: false,
                error: None,
                execution_microstructure: Some(arb_types::LegExecutionMicrostructure {
                    order_type: arb_types::OrderType::IocLimit,
                    decision_expected_price: dec!(50000),
                    decision_best_bid: dec!(49999),
                    decision_best_ask: dec!(50000),
                    book_vwap_price: dec!(50000),
                    fill_best_bid: Some(dec!(49999)),
                    fill_best_ask: Some(dec!(50000)),
                }),
            }],
            rollback_results: Vec::new(),
            total_latency_us: 80,
            timestamp_ms: now_for_cost + i * 100,
            notes: String::new(),
        });
    }
    engine
        .rule_engine
        .harvest_cost_table_from_executions(
            "cost_kline_promo_v1",
            now_for_cost + 7 * 86_400_000,
            &kline_cost_execs,
            now_for_cost,
        )
        .expect("harvest cost_kline_promo_v1");

    // 3. 合法升级 BTC_4h_sig1_138 至 CanaryLive 成功并生成合法 HMAC 封条与成本表版本绑定
    let ok_promo = post_json(
        "/api/admin/kline-lab/promote-live",
        serde_json::json!({
            "source_strategy_id": "BTC_4h_sig1_138",
            "account_id": "bn-live-kline",
            "stage": "canary_live",
            "allocated_capital_usd": "100",
            "order_notional_usd": "50",
            "keep_paper_running": true
        }),
    )
    .await;
    assert_eq!(ok_promo.status(), StatusCode::OK);
    let live_inst = engine
        .rule_engine
        .get_instance("oms-kline-BTC_4h_sig1_138")
        .expect("oms-kline-BTC_4h_sig1_138 exists");
    assert_eq!(live_inst.stage, InstanceLifecycleStage::CanaryLive);
    assert_eq!(
        live_inst.approved_cost_model_version.as_deref(),
        Some("cost_kline_promo_v1")
    );
    assert!(live_inst.kline_live_seal.is_some());
    assert!(engine
        .rule_engine
        .verify_instance_kline_live_seal(&live_inst, chrono::Utc::now().timestamp_millis())
        .is_ok());

    // 4. 篡改参数指纹或过期封条必须验签失败（Fail-Closed）
    let mut tampered = live_inst.clone();
    tampered.kline_live_seal.as_mut().unwrap().kline_params_sha256 =
        "sha256:0000000000000000000000000000000000000000000000000000000000000000".into();
    assert!(engine
        .rule_engine
        .verify_instance_kline_live_seal(&tampered, chrono::Utc::now().timestamp_millis())
        .is_err());

    let mut expired = live_inst.clone();
    expired.kline_live_seal.as_mut().unwrap().valid_until_ms = 1_000;
    assert!(engine
        .rule_engine
        .verify_instance_kline_live_seal(&expired, chrono::Utc::now().timestamp_millis())
        .is_err());

    // 5a. 同账户同币对不同目标杠杆必须被 409 CONFLICT 拦截（防交易所币对杠杆互踩）
    let diff_lev = post_json(
        "/api/admin/kline-lab/promote-live",
        serde_json::json!({
            "source_strategy_id": "BTC_4h_sig1_141",
            "account_id": "bn-live-kline",
            "stage": "canary_live",
            "allocated_capital_usd": "100",
            "order_notional_usd": "50",
            "target_leverage": "2"
        }),
    )
    .await;
    assert_eq!(diff_lev.status(), StatusCode::CONFLICT);

    // 5b. 同账户同币对相同目标杠杆允许共享绑定（运行期动态持仓互斥抢占）
    let same_lev = post_json(
        "/api/admin/kline-lab/promote-live",
        serde_json::json!({
            "source_strategy_id": "BTC_4h_sig1_141",
            "account_id": "bn-live-kline",
            "stage": "canary_live",
            "allocated_capital_usd": "100",
            "order_notional_usd": "50",
            "target_leverage": "1"
        }),
    )
    .await;
    assert_eq!(same_lev.status(), StatusCode::OK);

    // 6. 通过权威成交记录接口写入完整开平仓往返（真实净盈亏 = (53490 - 50000) * 0.001 - 0.04 = +3.45 USD）
    let rt_id = Uuid::new_v4();
    let now_ts = chrono::Utc::now().timestamp_millis();
    let real_entry = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: rt_id,
        execution_instance_id: Some("oms-kline-BTC_4h_sig1_138".into()),
        opportunity_id: rt_id,
        round_trip_id: rt_id,
        execution_role: ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::Dislocation,
        summary: "kline live entry".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(50),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(-0.02),
        total_fees_usd: dec!(0.02),
        leg_results: vec![make_leg("BTC/USDT", Side::Buy, dec!(0.001), dec!(50000), dec!(0.02))],
        rollback_results: Vec::new(),
        total_latency_us: 100,
        timestamp_ms: now_ts - 1_000,
        notes: "entry".into(),
    };
    let real_exit = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: Uuid::new_v4(),
        execution_instance_id: Some("oms-kline-BTC_4h_sig1_138".into()),
        opportunity_id: rt_id,
        round_trip_id: rt_id,
        execution_role: ExecutionRole::Exit,
        cost_model_version: None,
        strategy: StrategyKind::Dislocation,
        summary: "kline live exit".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(53.49),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(3.47),
        total_fees_usd: dec!(0.02),
        leg_results: vec![make_leg("BTC/USDT", Side::Sell, dec!(0.001), dec!(53490), dec!(0.02))],
        rollback_results: Vec::new(),
        total_latency_us: 100,
        timestamp_ms: now_ts,
        notes: format!("[CLOSE_DIRECTIONAL:{rt_id}:TP]"),
    };
    engine
        .rule_engine
        .record_instance_execution("oms-kline-BTC_4h_sig1_138", &real_entry, true);
    engine
        .rule_engine
        .record_instance_execution("oms-kline-BTC_4h_sig1_138", &real_exit, true);
    let recorded_before = engine
        .rule_engine
        .get_instance("oms-kline-BTC_4h_sig1_138")
        .unwrap();
    assert_eq!(recorded_before.realized_pnl_usd, dec!(3.45));
    assert_eq!(recorded_before.trades_count, 2);

    // 6a. 实盘详情 `/runtime` 必须返回完整 `kline_profile`（含 `oms_live` 与 `source_paper_strategy_id`），且忽略孤立 `lease_revoked_fenced` 通知
    let mut bad_notices = std::collections::HashMap::new();
    bad_notices.insert(
        "oms-kline-BTC_4h_sig1_138".to_string(),
        arb_control_plane::rules::StrategyGateNotice {
            code: "lease_revoked_fenced".to_string(),
            message: "Two-phase strategy lease migration".to_string(),
            updated_at_ms: now_ts + 500,
        },
    );
    engine.rule_engine.ingest_instance_gate_notices(bad_notices);
    let rt_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/admin/instances/oms-kline-BTC_4h_sig1_138/runtime")
                .header("authorization", bearer.clone())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rt_res.status(), StatusCode::OK);
    let rt_json: serde_json::Value =
        serde_json::from_slice(&to_bytes(rt_res.into_body(), 131_072).await.unwrap()).unwrap();
    assert_eq!(
        rt_json["detail"]["kline_profile"]["execution_mode"].as_str(),
        Some("oms_live")
    );
    assert_eq!(
        rt_json["detail"]["kline_profile"]["source_paper_strategy_id"].as_str(),
        Some("BTC_4h_sig1_138")
    );
    assert!(
        rt_json["detail"]["last_gate_notice"].is_null(),
        "lease_revoked_fenced must never surface as last_gate_notice"
    );

    let demote_ok = post_json(
        "/api/admin/kline-lab/demote-paper",
        serde_json::json!({
            "instance_id": "oms-kline-BTC_4h_sig1_138",
            "unwind_open_positions": false
        }),
    )
    .await;
    assert_eq!(demote_ok.status(), StatusCode::OK);
    let after = engine
        .rule_engine
        .get_instance("oms-kline-BTC_4h_sig1_138")
        .unwrap();
    assert_eq!(after.stage, InstanceLifecycleStage::ShadowPaper);
    assert!(!after.enabled);
    assert_eq!(after.realized_pnl_usd, dec!(3.45));
    assert_eq!(after.trades_count, recorded_before.trades_count);
    assert!(engine
        .kline_trials
        .get_ledger("BTC_4h_sig1_138")
        .unwrap()
        .enabled);

    let _ = std::fs::remove_dir_all(&dir_path);
}
