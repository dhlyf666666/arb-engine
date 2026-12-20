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

        engine.rule_engine.upsert_instance(StrategyInstance {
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
        });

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

    engine.rule_engine.upsert_instance(StrategyInstance {
        instance_id: "live-reconcile-01".into(),
        name: "Reconcile Guard Test".into(),
        archetype: StrategyArchetype::QuantMtfTrendTrailing,
        stage: InstanceLifecycleStage::ProductionLive,
        enabled: true,
        pause_new_orders: false,
        account_ids: vec!["bn-main".into()],
        symbols: vec!["ETH/USDT".into()],
        ..Default::default()
    });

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
    engine.rule_engine.upsert_instance(StrategyInstance {
        instance_id: "cross-venue-carry".into(),
        name: "Cross Venue Carry".into(),
        archetype: StrategyArchetype::CrossPerpFundingArb,
        stage: InstanceLifecycleStage::ProductionLive,
        enabled: true,
        pause_new_orders: false,
        account_ids: vec!["binance-sim".into(), "hyperliquid-main".into()],
        symbols: vec!["ETH/USDT".into()],
        ..Default::default()
    });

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
                detected_fees: None,
            },
            ReconcilerAccountPullPayload {
                pull: AccountLedgerPullResult {
                    account_id: "hyperliquid-main".into(),
                    exchange: ExchangeId::Hyperliquid,
                    synced_at_ms: ts + 120_000,
                    sync_ok: true,
                    error_message: None,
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
        engine.rule_engine.upsert_instance(StrategyInstance {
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
        });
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
        engine.rule_engine.upsert_instance(StrategyInstance {
            instance_id: "funding-p0d".into(),
            name: "Funding Carry P0-D".into(),
            archetype: StrategyArchetype::DerivativesFundingLifecycle,
            stage: InstanceLifecycleStage::ProductionLive,
            enabled: true,
            account_ids: vec!["binance-sim".into()],
            symbols: vec!["BTC/USDT".into()],
            ..Default::default()
        });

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
            }],
            dec!(500),
            now_ms,
        )
        .expect("round_trip=true MUST succeed with both entry Buy and real PM exit Sell buckets");
    assert!(rt_est.p90_bps > Decimal::ZERO);
    assert!(rt_est.spread_impact_p90_bps > Decimal::ZERO);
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
    let mut jsonl = String::new();
    for i in 0..900i64 {
        let fold_idx = i / 180;
        // 含不同幅度的正收益样本，使每折夏普处于有限区间且随时间略有上升（IS/OOS 排名一致）
        let spread_offset = match i % 5 {
            0 => dec!(0.14) + Decimal::from(fold_idx) * dec!(0.02),
            1 => dec!(0.22) + Decimal::from(fold_idx) * dec!(0.03),
            2 => dec!(0.40) + Decimal::from(fold_idx) * dec!(0.05),
            3 => dec!(0.85) + Decimal::from(fold_idx) * dec!(0.08),
            _ => dec!(1.40) + Decimal::from(fold_idx) * dec!(0.12),
        };
        let tick = arb_strategy::backtest::HistoricalMarketTick {
            timestamp_ms: t_start + i * 4_320_000,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(99.98),
            buy_ask: dec!(100.00),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(100.00) + spread_offset,
            sell_ask: dec!(100.02) + spread_offset,
            ..Default::default()
        }
        .with_explicit_five_level_l2();
        jsonl.push_str(&serde_json::to_string(&tick).unwrap());
        jsonl.push('\n');
    }
    std::fs::write(ds_dir.join("shard_001.jsonl"), jsonl).expect("write RawL2 shard");

    let saved_report_sha: String;

    // 1. 首次启动：登记经验成本表 -> 服务端受控执行 RawL2 验证并签发不可伪造 HMAC 封条 -> 登记模型 -> 绑定实例
    {
        let cfg = SystemConfig::paper_sandbox_default();
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg),
            Some(dir_path.as_path()),
        );
        engine
            .rule_engine
            .set_raw_l2_datasets_root(datasets_root.clone());

        let mut inst = StrategyInstance::default();
        inst.instance_id = "live-t4-spatial-01".into();
        inst.name = "T4 Spatial".into();
        inst.archetype = StrategyArchetype::SpatialTakerTaker;
        inst.stage = InstanceLifecycleStage::CanaryLive;
        inst.enabled = true;
        inst.pause_new_orders = false;
        engine.rule_engine.upsert_instance(inst);

        // 通过真实成交采集生成带服务端 CSPRNG HMAC 封条的经验成本表（彻底禁止无溯源人工注册）
        let mut harvest_execs = Vec::new();
        for i in 0..25i64 {
            let rt_id = Uuid::new_v4();
            let leg_okx = LegExecutionResult {
                leg_index: 0,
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
            initial_capital_usd: dec!(50_000),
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
    let mut jsonl = String::new();
    for i in 0..total_ticks {
        // 按 30 帧平滑切换两个信号强度分桶（~1.40% 与 ~1.70%），避免相邻帧剧烈跳价放大先验逆向滑点
        let sell_bid = if (i / 30) % 2 == 0 {
            dec!(101.40)
        } else {
            dec!(101.70)
        };
        let tick = arb_strategy::backtest::HistoricalMarketTick {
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
        }
        .with_explicit_five_level_l2();
        jsonl.push_str(&serde_json::to_string(&tick).unwrap());
        jsonl.push('\n');
    }
    std::fs::write(ds_dir.join("part-000.jsonl"), jsonl).expect("write raw l2 shard");

    let now_ms = start_ms + 52 * 86_400_000;
    let cfg = SystemConfig::paper_sandbox_default();
    let engine = ArbitrageEngine::new_with_persistence(
        ConfigManager::new_in_memory(cfg.clone()),
        Some(dir_path.as_path()),
    );
    engine.rule_engine.set_raw_l2_datasets_root(datasets_root);

    // 1. 零成交冷启动态：拒绝低于 1.5x 乘数或超过 7 天 TTL 的先验请求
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
    };
    let small_est = prior_table
        .estimate_round_trip(&[probe_q.clone()], dec!(100), now_ms)
        .expect("Small100 bucket covered");
    assert!(
        small_est.p90_bps > dec!(15.0),
        "Conservative prior P90 ({}) must exceed 1.5x VIP0 taker fee (15 bps)",
        small_est.p90_bps
    );
    assert!(
        prior_table
            .estimate_round_trip(&[probe_q], dec!(1000), now_ms)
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
                initial_capital_usd: dec!(10_000),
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
    engine.rule_engine.upsert_instance(make_inst(
        "prod-blocked",
        InstanceLifecycleStage::ProductionLive,
        dec!(100),
    ));
    engine.rule_engine.upsert_instance(make_inst(
        "canary-too-big",
        InstanceLifecycleStage::CanaryLive,
        dec!(500),
    ));
    engine.rule_engine.upsert_instance(make_inst(
        "canary-ok",
        InstanceLifecycleStage::CanaryLive,
        dec!(100),
    ));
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
                initial_capital_usd: dec!(10_000),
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
        let tick = arb_strategy::backtest::HistoricalMarketTick {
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
        }
        .with_explicit_five_level_l2();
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
                    initial_capital_usd: dec!(10_000),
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
        engine.rule_engine.upsert_instance(StrategyInstance {
            instance_id: "canary-reload-01".into(),
            name: "Canary Reload".into(),
            archetype: StrategyArchetype::SpatialTakerTaker,
            stage: InstanceLifecycleStage::CanaryLive,
            enabled: true,
            pause_new_orders: false,
            order_notional_usd: dec!(100),
            symbols: vec!["SOL/USDT".into()],
            ..StrategyInstance::default()
        });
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
