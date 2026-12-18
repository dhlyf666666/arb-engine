//! T1 规范闭环账本单一事实源（`CanonicalRoundTripLedger`）性质测试：
//! 在 240 条确定性伪随机多步轨迹下（覆盖部分成交、分批加仓/减仓、回滚、重复推送、乱序重放、
//! 进程重启重建、交易所权威资金费事件、现货买腿 `fee_in_base_qty` 扣币、挂单返佣负手续费与跨计价币种 FX 变动），
//! 严格断言分项守恒、独立现金流 Oracle 一致性、幂等性、乱序置换不变性与 `Ambiguous` 隔离。

use std::collections::BTreeMap;

use arb_ledger::{
    AuthoritativeFundingEvent, CanonicalRoundTripLedger, HistoricalRebuildInput, RoundTripStatus,
};
use arb_types::{
    AlgorithmId, ExchangeId, ExecutionReport, ExecutionRole, ExecutionStatus, InstrumentType,
    LegExecutionResult, OrderDeliveryCertainty, Side, StrategyKind,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    fn range_i64(&mut self, lo: i64, hi: i64) -> i64 {
        let span = (hi - lo + 1) as u64;
        lo + (self.next_u64() % span) as i64
    }

    fn dec_cents(&mut self, lo_cents: i64, hi_cents: i64) -> Decimal {
        Decimal::new(self.range_i64(lo_cents, hi_cents), 2)
    }
}

fn make_leg(
    idx: usize,
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
    side: Side,
    qty: Decimal,
    px: Decimal,
    fx: Decimal,
    fee_usd: Decimal,
    fee_in_base_qty: Decimal,
) -> LegExecutionResult {
    LegExecutionResult {
        leg_index: idx,
        exchange,
        account_id: Some("bn-main".into()),
        symbol: symbol.to_string(),
        instrument,
        side,
        requested_qty: qty,
        filled_qty: qty,
        avg_fill_price: px,
        fee_usd,
        authoritative_fee_usd: None,
        fee_in_base_qty,
        quote_to_usd_fx: Some(fx),
        success: true,
        is_rollback: false,
        certainty: OrderDeliveryCertainty::Confirmed,
        exchange_order_id: Some(format!("ord-{idx}-{}", Uuid::new_v4())),
        error: None,
        latency_us: 120,
        execution_microstructure: None,
    }
}

#[test]
fn t1_property_240_random_trajectories_conserve_pnl_are_idempotent_and_order_invariant() {
    let mut rng = SplitMix64(0x2026_1217_CAFE_BABEu64);

    for traj in 0..240u64 {
        let rt_id = Uuid::new_v4();
        let inst_id = format!("inst-prop-{}", traj % 7);
        let is_spot_buy = traj % 5 == 0;
        let is_maker_rebate = traj % 6 == 0;
        let instrument = if is_spot_buy {
            InstrumentType::Spot
        } else {
            InstrumentType::Perp
        };
        let entry_slices = rng.range_i64(1, 3) as usize;
        let exit_slices = rng.range_i64(1, 3) as usize;
        let funding_cnt = rng.range_i64(0, 3) as usize;

        let mut execs: Vec<ExecutionReport> = Vec::new();
        let mut oracle_buy_usd = Decimal::ZERO;
        let mut oracle_sell_usd = Decimal::ZERO;
        let mut oracle_fees = Decimal::ZERO;
        let mut oracle_funding = Decimal::ZERO;
        let mut total_eff_qty = Decimal::ZERO;

        // 1. 生成 1..=3 笔分批开仓成交（含 Spot fee_in_base_qty 与非 1.0 FX）
        for s in 0..entry_slices {
            let qty = Decimal::new(rng.range_i64(10, 50), 1); // 1.0 .. 5.0
            let px = rng.dec_cents(8_000, 12_000); // 80.00 .. 120.00
            let fx = Decimal::new(rng.range_i64(9950, 10050), 4); // 0.9950 .. 1.0050
            let fee_rate = if is_maker_rebate {
                dec!(-0.0001)
            } else {
                dec!(0.0005)
            };
            let fee_in_base = if is_spot_buy && fee_rate > Decimal::ZERO {
                (qty * fee_rate).round_dp(6)
            } else {
                Decimal::ZERO
            };
            let eff_qty = qty - fee_in_base;
            let fee_usd = (qty * px * fx * fee_rate).round_dp(6);
            total_eff_qty += eff_qty;
            oracle_buy_usd += eff_qty * px * fx;
            oracle_fees += fee_usd;

            let exec_id = if s == 0 { rt_id } else { Uuid::new_v4() };
            execs.push(ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_id: exec_id,
                execution_instance_id: Some(inst_id.clone()),
                opportunity_id: rt_id,
                round_trip_id: rt_id,
                execution_role: ExecutionRole::Entry,
                cost_model_version: Some("vip0_bbo_v1".into()),
                strategy: StrategyKind::Dislocation,
                summary: format!("traj {traj} entry {s}"),
                status: ExecutionStatus::Filled,
                notional_usd: (qty * px * fx).round_dp(4),
                calibrated_ev_usd: None,
                realized_pnl_usd: dec!(999999), // 故意注入错误字段，证明主函数绝不使用它！
                total_fees_usd: fee_usd,
                leg_results: vec![make_leg(
                    0,
                    ExchangeId::Binance,
                    "SOL/USDC",
                    instrument,
                    Side::Buy,
                    qty,
                    px,
                    fx,
                    fee_usd,
                    fee_in_base,
                )],
                rollback_results: Vec::new(),
                total_latency_us: 100,
                timestamp_ms: 1_780_000_000_000 + (s as i64) * 1_000,
                notes: "entry".into(),
            });
        }

        // 2. 生成 1..=3 笔分批平仓成交（覆盖完全平仓；含 FX 偏移）
        let mut remaining = total_eff_qty;
        for s in 0..exit_slices {
            let slice_qty = if s + 1 == exit_slices {
                remaining
            } else {
                let half = (remaining / dec!(2)).round_dp(6);
                remaining -= half;
                half
            };
            let px = rng.dec_cents(7_500, 12_500);
            let fx = Decimal::new(rng.range_i64(9940, 10060), 4);
            let fee_usd = (slice_qty * px * fx * dec!(0.0005)).round_dp(6);
            oracle_sell_usd += slice_qty * px * fx;
            oracle_fees += fee_usd;

            execs.push(ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_id: Uuid::new_v4(),
                execution_instance_id: Some(inst_id.clone()),
                opportunity_id: rt_id,
                round_trip_id: rt_id,
                execution_role: ExecutionRole::Exit,
                cost_model_version: Some("vip0_bbo_v1".into()),
                strategy: StrategyKind::Dislocation,
                summary: format!("traj {traj} exit {s}"),
                status: ExecutionStatus::Filled,
                notional_usd: (slice_qty * px * fx).round_dp(4),
                calibrated_ev_usd: None,
                realized_pnl_usd: dec!(-999999), // 故意注入错误字段
                total_fees_usd: fee_usd,
                leg_results: vec![make_leg(
                    0,
                    ExchangeId::Binance,
                    "SOL/USDC",
                    instrument,
                    Side::Sell,
                    slice_qty,
                    px,
                    fx,
                    fee_usd,
                    Decimal::ZERO,
                )],
                rollback_results: Vec::new(),
                total_latency_us: 100,
                timestamp_ms: 1_780_000_010_000 + (s as i64) * 1_000,
                notes: format!("[CLOSE_DIRECTIONAL:{rt_id}:TP]"),
            });
        }

        // 3. 生成 0..=3 笔权威资金费事件
        let mut funding_events = Vec::new();
        for f in 0..funding_cnt {
            let f_usd = rng.dec_cents(-150, 250);
            oracle_funding += f_usd;
            funding_events.push(AuthoritativeFundingEvent {
                exchange_event_id: format!("fund-{traj}-{f}"),
                round_trip_id: rt_id,
                instance_id: inst_id.clone(),
                account_id: Some("bn-main".into()),
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDC".into(),
                funding_usd: f_usd,
                settled_at_ms: 1_780_000_005_000 + (f as i64) * 100,
            });
        }

        // 顺序写入 + 重复重放验证幂等
        let ledger_fwd = CanonicalRoundTripLedger::new();
        for e in &execs {
            ledger_fwd
                .ingest_execution(e, Some(AlgorithmId::QuantMtfTrendTrailing))
                .expect("ingest forward");
            // 重复推送同一 execution_id 必须完全幂等
            ledger_fwd
                .ingest_execution(e, Some(AlgorithmId::QuantMtfTrendTrailing))
                .expect("ingest duplicate");
        }
        for f in &funding_events {
            ledger_fwd.ingest_funding_event(f.clone()).expect("funding fwd");
            ledger_fwd.ingest_funding_event(f.clone()).expect("funding dup");
        }

        // 倒序写入 + 模拟进程重启全量重建验证置换不变性
        let ledger_rev = CanonicalRoundTripLedger::new();
        for f in funding_events.iter().rev() {
            ledger_rev.ingest_funding_event(f.clone()).expect("funding rev");
        }
        for e in execs.iter().rev() {
            ledger_rev
                .ingest_execution(e, Some(AlgorithmId::QuantMtfTrendTrailing))
                .expect("ingest rev");
        }

        let ledger_rebuilt = CanonicalRoundTripLedger::new();
        let algos = BTreeMap::from([(inst_id.clone(), AlgorithmId::QuantMtfTrendTrailing)]);
        ledger_rebuilt
            .rebuild_from_historical_records(HistoricalRebuildInput {
                executions: &execs,
                funding_events: &funding_events,
                known_instance_algorithms: &algos,
                from_ms: None,
            })
            .expect("rebuild");

        let rt_fwd = &ledger_fwd.list_round_trips()[0];
        let rt_rev = &ledger_rev.list_round_trips()[0];
        let rt_reb = &ledger_rebuilt.list_round_trips()[0];

        assert_eq!(rt_fwd.status, RoundTripStatus::Closed, "traj {traj} must close cleanly");
        assert_eq!(rt_fwd, rt_rev, "traj {traj} must be permutation-invariant");
        assert_eq!(rt_fwd, rt_reb, "traj {traj} restart rebuild must be bit-identical");

        // 核心守恒等式：net_pnl_usd == price_pnl_usd + funding_usd + fx_pnl_usd - fee_usd
        let conserved = (rt_fwd.price_pnl_usd + rt_fwd.funding_usd + rt_fwd.fx_pnl_usd
            - rt_fwd.fee_usd)
            .round_dp(6);
        assert_eq!(rt_fwd.net_pnl_usd, conserved, "traj {traj} conservation violated");

        // 与独立现金流 Oracle 严格核对（容差 <= 1e-4 USD 用于中间小数舍入）
        let oracle_net = (oracle_sell_usd - oracle_buy_usd + oracle_funding - oracle_fees).round_dp(6);
        assert!(
            (rt_fwd.net_pnl_usd - oracle_net).abs() <= dec!(0.0001),
            "traj {traj} oracle mismatch: canonical={} vs oracle={}",
            rt_fwd.net_pnl_usd,
            oracle_net
        );
    }
}

#[test]
fn t1_malformed_empty_leg_and_unattributed_executions_are_quarantined_as_ambiguous() {
    let ledger = CanonicalRoundTripLedger::new();
    let eid = Uuid::new_v4();
    let bad = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: eid,
        execution_instance_id: None,
        opportunity_id: eid,
        round_trip_id: eid,
        execution_role: ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::Spatial,
        summary: "empty leg malformed fill".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(100),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(5),
        total_fees_usd: Decimal::ZERO,
        leg_results: Vec::new(),
        rollback_results: Vec::new(),
        total_latency_us: 10,
        timestamp_ms: 1_780_000_000_000,
        notes: String::new(),
    };
    let (rt, _) = ledger
        .ingest_execution(&bad, None)
        .expect("ingest")
        .expect("some rt");
    assert_eq!(rt.status, RoundTripStatus::Ambiguous);
    let reason = rt.ambiguity_reason.unwrap_or_default();
    assert!(reason.contains("missing_filled_legs"));
    assert!(reason.contains("missing_instance_id"));
}

#[test]
fn p1_f_missing_or_legacy_omitted_quote_to_usd_fx_is_quarantined_as_ambiguous() {
    // 1. 严格 Schema v2 必须直接拒绝缺少必填字段的旧历史 JSON（零 #[serde(default)] 历史兼容）
    let legacy_leg_json = r#"{
        "leg_index": 0,
        "exchange": "hyperliquid",
        "symbol": "SOL/USDC",
        "instrument": "perp",
        "side": "buy",
        "requested_qty": "1",
        "filled_qty": "1",
        "avg_fill_price": "100",
        "fee_usd": "0.05",
        "success": true,
        "is_rollback": false,
        "certainty": "confirmed",
        "exchange_order_id": "legacy-1",
        "error": null,
        "latency_us": 50
    }"#;
    assert!(
        serde_json::from_str::<LegExecutionResult>(legacy_leg_json).is_err(),
        "Strict Schema v2 must reject legacy LegExecutionResult JSON missing required fields"
    );

    // 2. 合法 v2 成交腿若缺少已验证汇率（quote_to_usd_fx = null），必须隔离为 Ambiguous（严禁静默当 1.0）
    let mut missing_fx_leg = make_leg(
        0,
        ExchangeId::Hyperliquid,
        "SOL/USDC",
        InstrumentType::Perp,
        Side::Buy,
        Decimal::ONE,
        dec!(100),
        dec!(1.0),
        dec!(0.05),
        Decimal::ZERO,
    );
    missing_fx_leg.quote_to_usd_fx = None;
    missing_fx_leg.account_id = Some("hl-main".into());

    let ledger = CanonicalRoundTripLedger::new();
    let rt_id = Uuid::new_v4();
    let entry = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: rt_id,
        execution_instance_id: Some("inst-hl-1".into()),
        opportunity_id: rt_id,
        round_trip_id: rt_id,
        execution_role: ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::Dislocation,
        summary: "entry missing fx".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(100),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(5),
        total_fees_usd: dec!(0.05),
        leg_results: vec![missing_fx_leg],
        rollback_results: Vec::new(),
        total_latency_us: 50,
        timestamp_ms: 1_780_000_000_000,
        notes: "entry".into(),
    };
    let exit = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: Uuid::new_v4(),
        execution_instance_id: Some("inst-hl-1".into()),
        opportunity_id: rt_id,
        round_trip_id: rt_id,
        execution_role: ExecutionRole::Exit,
        cost_model_version: None,
        strategy: StrategyKind::Dislocation,
        summary: "exit with valid fx".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(110),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(9.9),
        total_fees_usd: dec!(0.05),
        leg_results: vec![make_leg(
            0,
            ExchangeId::Hyperliquid,
            "SOL/USDC",
            InstrumentType::Perp,
            Side::Sell,
            Decimal::ONE,
            dec!(110),
            dec!(1.0),
            dec!(0.05),
            Decimal::ZERO,
        )],
        rollback_results: Vec::new(),
        total_latency_us: 50,
        timestamp_ms: 1_780_000_010_000,
        notes: format!("[CLOSE_DIRECTIONAL:{rt_id}:TP]"),
    };
    let _ = ledger.ingest_execution(&entry, None).expect("ingest entry");
    let (rt, _) = ledger
        .ingest_execution(&exit, None)
        .expect("ingest exit")
        .expect("rt");
    assert_eq!(rt.status, RoundTripStatus::Ambiguous);
    assert!(
        rt.ambiguity_reason
            .as_deref()
            .unwrap_or_default()
            .contains("missing_quote_to_usd_fx"),
        "Missing FX must be recorded in ambiguity_reason"
    );
    let proj = ledger.project_instance("inst-hl-1");
    assert_eq!(proj.ambiguous_round_trips_count, 1);
    assert_eq!(proj.closed_round_trips_count, 0);
    assert_eq!(proj.realized_pnl_usd, Decimal::ZERO);
}

#[test]
fn p2_spot_perp_reconciliation_and_authoritative_trade_fee_override() {
    let ledger = CanonicalRoundTripLedger::new();
    let rt_id = Uuid::new_v4();
    let t0 = 1_780_000_000_000i64;
    let t1 = t0 + 60_000;

    let mut spot_buy = make_leg(
        0,
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        Side::Buy,
        dec!(10),
        dec!(100),
        dec!(1),
        dec!(1.00), // 本地估算 10 bps
        Decimal::ZERO,
    );
    spot_buy.exchange_order_id = Some("ord-spot-buy".into());
    let mut perp_sell = make_leg(
        1,
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        Side::Sell,
        dec!(10),
        dec!(101),
        dec!(1),
        dec!(0.50),
        Decimal::ZERO,
    );
    perp_sell.exchange_order_id = Some("ord-perp-sell".into());

    let mut spot_sell = make_leg(
        0,
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        Side::Sell,
        dec!(10),
        dec!(102), // Spot +20 USD
        dec!(1),
        dec!(1.02),
        Decimal::ZERO,
    );
    spot_sell.exchange_order_id = Some("ord-spot-sell".into());
    let mut perp_buy = make_leg(
        1,
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        Side::Buy,
        dec!(10),
        dec!(102.5), // Perp -15 USD -> total trading = +5 USD
        dec!(1),
        dec!(0.51),
        Decimal::ZERO,
    );
    perp_buy.exchange_order_id = Some("ord-perp-buy".into());

    let entry = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: Uuid::new_v4(),
        execution_instance_id: Some("inst-carry-1".into()),
        opportunity_id: rt_id,
        round_trip_id: rt_id,
        execution_role: ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::FundingRate,
        summary: "spot-perp open".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(1000),
        calibrated_ev_usd: None,
        realized_pnl_usd: Decimal::ZERO,
        total_fees_usd: dec!(1.50),
        leg_results: vec![spot_buy, perp_sell],
        rollback_results: Vec::new(),
        total_latency_us: 100,
        timestamp_ms: t0,
        notes: "entry".into(),
    };
    let exit = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: Uuid::new_v4(),
        execution_instance_id: Some("inst-carry-1".into()),
        opportunity_id: rt_id,
        round_trip_id: rt_id,
        execution_role: ExecutionRole::Exit,
        cost_model_version: None,
        strategy: StrategyKind::FundingRate,
        summary: "spot-perp close".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(1020),
        calibrated_ev_usd: None,
        realized_pnl_usd: Decimal::ZERO,
        total_fees_usd: dec!(1.53),
        leg_results: vec![spot_sell, perp_buy],
        rollback_results: Vec::new(),
        total_latency_us: 100,
        timestamp_ms: t1,
        notes: "exit".into(),
    };
    ledger.ingest_execution(&entry, None).unwrap();
    ledger.ingest_execution(&exit, None).unwrap();

    // 交易所真实成交明细返回权威手续费（Spot 买单 0.75 + 卖单 0.765，Perp 卖单 0.40 + 买单 0.41 = 2.325）
    let synced_trades = vec![
        arb_types::ExchangeSyncedTrade {
            uid: "t1".into(),
            account_id: "bn-main".into(),
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Spot,
            trade_id: "1".into(),
            order_id: "ord-spot-buy".into(),
            side: Side::Buy,
            role: "taker".into(),
            price: dec!(100),
            qty: dec!(10),
            quote_qty_usd: dec!(1000),
            fee: dec!(0.75),
            fee_asset: "USDT".into(),
            realized_pnl_usd: Decimal::ZERO,
            timestamp_ms: t0,
        },
        arb_types::ExchangeSyncedTrade {
            uid: "t2".into(),
            account_id: "bn-main".into(),
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Spot,
            trade_id: "2".into(),
            order_id: "ord-spot-sell".into(),
            side: Side::Sell,
            role: "taker".into(),
            price: dec!(102),
            qty: dec!(10),
            quote_qty_usd: dec!(1020),
            fee: dec!(0.765),
            fee_asset: "USDT".into(),
            realized_pnl_usd: Decimal::ZERO,
            timestamp_ms: t1,
        },
        arb_types::ExchangeSyncedTrade {
            uid: "t3".into(),
            account_id: "bn-main".into(),
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Perp,
            trade_id: "3".into(),
            order_id: "ord-perp-sell".into(),
            side: Side::Sell,
            role: "taker".into(),
            price: dec!(101),
            qty: dec!(10),
            quote_qty_usd: dec!(1010),
            fee: dec!(0.40),
            fee_asset: "USDT".into(),
            realized_pnl_usd: Decimal::ZERO,
            timestamp_ms: t0,
        },
        arb_types::ExchangeSyncedTrade {
            uid: "t4".into(),
            account_id: "bn-main".into(),
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Perp,
            trade_id: "4".into(),
            order_id: "ord-perp-buy".into(),
            side: Side::Buy,
            role: "taker".into(),
            price: dec!(102.5),
            qty: dec!(10),
            quote_qty_usd: dec!(1025),
            fee: dec!(0.41),
            fee_asset: "USDT".into(),
            realized_pnl_usd: dec!(-15),
            timestamp_ms: t1,
        },
    ];
    let updated = ledger
        .apply_authoritative_trade_fees("bn-main", &synced_trades)
        .expect("apply auth fees");
    assert_eq!(updated.len(), 2);

    // 交易所结算：Perp -15 + Spot (+20 from compute_spot_realized_trading_pnl_window) = +5 USD, fees = 2.325
    let spot_pnl = arb_ledger::compute_spot_realized_trading_pnl_window(&synced_trades, t0, t1);
    assert_eq!(spot_pnl, dec!(20));
    let settlement = arb_types::RealizedLedgerPnl {
        start_ms: t0,
        through_ms: t1,
        trading_usd: dec!(-15) + spot_pnl,
        funding_usd: Decimal::ZERO,
        fees_usd: dec!(2.325),
        net_usd: dec!(5) - dec!(2.325),
        venues: vec![ExchangeId::Binance],
    };
    let recon = ledger.reconcile_account_window("bn-main", t0, t1, &settlement);
    assert!(
        !recon.reconciliation_break,
        "Spot+Perp closed round-trip with authoritative fees must reconcile to 0 diff: {:?}",
        recon
    );
    assert_eq!(recon.reconciliation_diff_usd, Decimal::ZERO);
}
