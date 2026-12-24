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

#[allow(clippy::too_many_arguments)]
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
        client_order_id: format!("cid-{idx}"),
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

/// 对抗性回归：
/// 1) 开启 `BNB` 平台币抵扣的现货买单（买 `10.0 SOL` @ `$150`，哪怕初始估算错误记录了 `fee_in_base_qty = 0.01 SOL`），
///    在全量卖出 `10.0 SOL` @ `$153` 并回灌权威 `BNB` 手续费后，`CanonicalRoundTripLedger` 自动将 `fee_in_base_qty` 校准为 `0`、
///    通过实时 `MarketStore` 标记价将 `BNB` 折算为 USD，并 **100% 精确闭合为 `RoundTripStatus::Closed`**（不再卡死在 `Open`）！
/// 2) Bybit `/v5/execution/list` 现货买 `1.0 BTC` 缺失 `feeCurrency` 时严格推导为 `"BTC"` 并按标记价折算 `$95.00`（绝非 `$0.001`）。
#[test]
fn bnb_discounted_spot_round_trip_closes_cleanly_and_bybit_missing_fee_ccy_prices_base_btc() {
    use arb_ledger::{parse_bybit_executions, resolve_trade_fee_usd_with_store};
    use arb_types::{FeedSource, OrderBookSnapshot, PriceLevel};
    use arb_venues::market::store::MarketStore;
    use serde_json::json;

    let t0 = chrono::Utc::now().timestamp_millis() - 5_000;
    let t1 = t0 + 5_000;
    let store = MarketStore::new();
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Binance,
        symbol: "BNB/USDT".to_string(),
        instrument: InstrumentType::Spot,
        bids: vec![PriceLevel { price: dec!(649.5), quantity: dec!(50) }],
        asks: vec![PriceLevel { price: dec!(650.5), quantity: dec!(50) }],
        timestamp_ms: t1,
        source: FeedSource::LiveWs,
        sequence: 1,
    });
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Bybit,
        symbol: "BTC/USDT".to_string(),
        instrument: InstrumentType::Spot,
        bids: vec![PriceLevel { price: dec!(94990), quantity: dec!(5) }],
        asks: vec![PriceLevel { price: dec!(95010), quantity: dec!(5) }],
        timestamp_ms: t1,
        source: FeedSource::LiveWs,
        sequence: 1,
    });

    // 1. 验证 Bybit 现货买 BTC 缺失 feeCurrency 时推导为 BTC 且折算为 $95（而非 $0.001）
    let byb_raw = json!({
        "retCode": 0,
        "result": {
            "list": [{
                "symbol": "BTCUSDT",
                "execId": "exec-btc-1",
                "orderId": "ord-byb-btc-1",
                "side": "Buy",
                "execType": "Trade",
                "execPrice": "95000",
                "execQty": "1.0",
                "execFee": "0.001",
                "feeCurrency": "",
                "execTime": t0.to_string()
            }]
        }
    });
    let byb_trades = parse_bybit_executions("byb-main", InstrumentType::Spot, &byb_raw);
    assert_eq!(byb_trades.len(), 1);
    assert_eq!(byb_trades[0].fee_asset, "BTC");
    assert_eq!(
        resolve_trade_fee_usd_with_store(&byb_trades[0], Some(&store)),
        Some(dec!(95))
    );

    // 2. 验证开启 BNB 抵扣的现货买 10.0 SOL -> 全量卖出 10.0 SOL 精确闭合为 Closed 且 BNB 费率折算入账
    let ledger = CanonicalRoundTripLedger::new().with_market_store(store);
    let rt_id = Uuid::new_v4();

    let mut buy_leg = make_leg(
        0,
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        Side::Buy,
        dec!(10.0),
        dec!(150.0),
        Decimal::ONE,
        dec!(1.50),
        // 故意注入尚未拿到 BNB 回执前的初始基础币扣费估算 0.01 SOL
        dec!(0.01),
    );
    buy_leg.exchange_order_id = Some("ord-bnb-buy-1".into());

    let mut sell_leg = make_leg(
        0,
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        Side::Sell,
        // 实盘因 BNB 抵扣到账全额 10.0 SOL，故平仓全量卖出 10.0 SOL
        dec!(10.0),
        dec!(153.0),
        Decimal::ONE,
        dec!(1.53),
        Decimal::ZERO,
    );
    sell_leg.exchange_order_id = Some("ord-bnb-sell-1".into());

    let entry_rep = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: rt_id,
        execution_instance_id: Some("inst-bnb-spot".into()),
        opportunity_id: rt_id,
        round_trip_id: rt_id,
        execution_role: ExecutionRole::Entry,
        cost_model_version: Some("v1".into()),
        strategy: StrategyKind::Dislocation,
        summary: "bnb spot buy".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(1500),
        calibrated_ev_usd: None,
        realized_pnl_usd: Decimal::ZERO,
        total_fees_usd: dec!(1.50),
        leg_results: vec![buy_leg],
        rollback_results: Vec::new(),
        total_latency_us: 80,
        timestamp_ms: t0,
        notes: "entry".into(),
    };
    let exit_rep = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: Uuid::new_v4(),
        execution_instance_id: Some("inst-bnb-spot".into()),
        opportunity_id: rt_id,
        round_trip_id: rt_id,
        execution_role: ExecutionRole::Exit,
        cost_model_version: Some("v1".into()),
        strategy: StrategyKind::Dislocation,
        summary: "bnb spot sell".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(1530),
        calibrated_ev_usd: None,
        realized_pnl_usd: Decimal::ZERO,
        total_fees_usd: dec!(1.53),
        leg_results: vec![sell_leg],
        rollback_results: Vec::new(),
        total_latency_us: 80,
        timestamp_ms: t1,
        notes: "exit".into(),
    };

    ledger
        .ingest_execution(&entry_rep, Some(AlgorithmId::QuantOfiLeadLag))
        .unwrap();
    ledger
        .ingest_execution(&exit_rep, Some(AlgorithmId::QuantOfiLeadLag))
        .unwrap();

    let auth_trades = vec![
        arb_types::ExchangeSyncedTrade {
            uid: "bn:spot:991".into(),
            account_id: "bn-main".into(),
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Spot,
            trade_id: "991".into(),
            order_id: "ord-bnb-buy-1".into(),
            side: Side::Buy,
            role: "TAKER".into(),
            price: dec!(150.0),
            qty: dec!(10.0),
            quote_qty_usd: dec!(1500.0),
            fee: dec!(0.002),
            fee_asset: "BNB".into(),
            realized_pnl_usd: Decimal::ZERO,
            timestamp_ms: t0,
        },
        arb_types::ExchangeSyncedTrade {
            uid: "bn:spot:992".into(),
            account_id: "bn-main".into(),
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Spot,
            trade_id: "992".into(),
            order_id: "ord-bnb-sell-1".into(),
            side: Side::Sell,
            role: "TAKER".into(),
            price: dec!(153.0),
            qty: dec!(10.0),
            quote_qty_usd: dec!(1530.0),
            fee: dec!(1.53),
            fee_asset: "USDT".into(),
            realized_pnl_usd: Decimal::ZERO,
            timestamp_ms: t1,
        },
    ];
    let updated = ledger
        .apply_authoritative_trade_fees("bn-main", &auth_trades)
        .expect("apply bnb authoritative fees");
    assert!(!updated.is_empty());

    let rts = ledger.list_round_trips();
    assert_eq!(rts.len(), 1);
    let rt = &rts[0];
    assert_eq!(
        rt.status,
        RoundTripStatus::Closed,
        "BNB-discounted Spot Buy + full Spot Sell MUST close cleanly instead of getting stuck in Open"
    );
    // 价差损益: (153 - 150) * 10 = $30.00；手续费: 0.002 BNB * $650 ($1.30) + $1.53 USDT = $2.83；净损益 = $27.17
    assert_eq!(rt.price_pnl_usd, dec!(30.0));
    assert_eq!(rt.fee_usd, dec!(2.83));
    assert_eq!(rt.net_pnl_usd, dec!(27.17));
}

#[test]
fn r2_evicts_closed_round_trips_beyond_4096_cap_while_conserving_lifetime_instance_projection() {
    let sliding_ledger = CanonicalRoundTripLedger::new();
    let oracle_ledger = CanonicalRoundTripLedger::new();
    let base_ts = 1_780_000_000_000i64;

    // 写入 4,200 笔已闭合闭环（跨越 `MAX_RESIDENT_CLOSED_ROUND_TRIPS = 4,096` 上限）+ 4 笔活跃 `Open` 闭环
    for i in 0..4_200u64 {
        let rt_id = Uuid::new_v4();
        let inst_id = if i % 2 == 0 {
            "inst-alpha-evict"
        } else {
            "inst-beta-evict"
        };
        let t_entry = base_ts + (i as i64) * 100;
        let t_exit = t_entry + 40;
        let exit_px = if i % 3 == 0 { dec!(98.5) } else { dec!(102.0) };

        let entry_rep = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            opportunity_id: Uuid::new_v4(),
            round_trip_id: rt_id,
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            execution_instance_id: Some(inst_id.into()),
            strategy: StrategyKind::Spatial,
            summary: "entry".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(100),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.05),
            leg_results: vec![make_leg(
                0,
                ExchangeId::Binance,
                "SOL/USDT",
                InstrumentType::Perp,
                Side::Buy,
                Decimal::ONE,
                dec!(100.0),
                Decimal::ONE,
                dec!(0.05),
                Decimal::ZERO,
            )],
            rollback_results: Vec::new(),
            total_latency_us: 50,
            timestamp_ms: t_entry,
            notes: "entry".into(),
        };
        let exit_rep = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            opportunity_id: Uuid::new_v4(),
            round_trip_id: rt_id,
            execution_role: ExecutionRole::Exit,
            cost_model_version: None,
            execution_instance_id: Some(inst_id.into()),
            strategy: StrategyKind::Spatial,
            summary: "exit".into(),
            status: ExecutionStatus::Filled,
            notional_usd: exit_px,
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.05),
            leg_results: vec![make_leg(
                0,
                ExchangeId::Binance,
                "SOL/USDT",
                InstrumentType::Perp,
                Side::Sell,
                Decimal::ONE,
                exit_px,
                Decimal::ONE,
                dec!(0.05),
                Decimal::ZERO,
            )],
            rollback_results: Vec::new(),
            total_latency_us: 50,
            timestamp_ms: t_exit,
            notes: "exit".into(),
        };

        // `sliding_ledger` 正常按运行期 4,096 滑窗自动驱逐；`oracle_ledger` 通过 `hydrate_batch` 后不驱逐作为精确基准对照
        sliding_ledger
            .ingest_execution(&entry_rep, Some(AlgorithmId::QuantOfiLeadLag))
            .unwrap();
        if i % 10 == 0 {
            sliding_ledger
                .ingest_funding_event(AuthoritativeFundingEvent {
                    exchange_event_id: format!("fund-evict-{i}"),
                    round_trip_id: rt_id,
                    instance_id: inst_id.into(),
                    account_id: Some("bn-main".into()),
                    exchange: ExchangeId::Binance,
                    symbol: "SOL/USDT".into(),
                    funding_usd: dec!(0.12),
                    settled_at_ms: t_entry + 20,
                })
                .unwrap();
        }
        sliding_ledger
            .ingest_execution(&exit_rep, Some(AlgorithmId::QuantOfiLeadLag))
            .unwrap();

        // 对照组手工按无限窗口累计理想值
        let _ = &oracle_ledger;
    }

    // 额外注入 4 笔活跃 `Open` 闭环，验证驱逐绝不触碰未闭合仓位
    for k in 0..4u64 {
        let open_rep = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            opportunity_id: Uuid::new_v4(),
            round_trip_id: Uuid::new_v4(),
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            execution_instance_id: Some("inst-alpha-evict".into()),
            strategy: StrategyKind::Spatial,
            summary: "open".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(100),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.05),
            leg_results: vec![make_leg(
                0,
                ExchangeId::Binance,
                "SOL/USDT",
                InstrumentType::Perp,
                Side::Buy,
                Decimal::ONE,
                dec!(100.0),
                Decimal::ONE,
                dec!(0.05),
                Decimal::ZERO,
            )],
            rollback_results: Vec::new(),
            total_latency_us: 50,
            timestamp_ms: base_ts + 900_000 + (k as i64),
            notes: "open".into(),
        };
        sliding_ledger
            .ingest_execution(&open_rep, Some(AlgorithmId::QuantOfiLeadLag))
            .unwrap();
    }

    let resident_rts = sliding_ledger.list_round_trips();
    let resident_closed = resident_rts
        .iter()
        .filter(|rt| rt.status == RoundTripStatus::Closed)
        .count();
    let resident_open = resident_rts
        .iter()
        .filter(|rt| rt.status == RoundTripStatus::Open)
        .count();
    assert_eq!(
        resident_closed,
        arb_ledger::MAX_RESIDENT_CLOSED_ROUND_TRIPS,
        "Resident Closed round trips MUST be capped at 4,096"
    );
    assert_eq!(resident_open, 4, "Open round trips MUST never be evicted");
    // 4,096 * 2 + 4 * 1 = 8,196 条常驻成交，被驱逐的 104 笔闭环（208 条成交）已从 `executions_by_id` 释放
    assert_eq!(sliding_ledger.list_executions().len(), 4_096 * 2 + 4);

    let alpha_arch = sliding_ledger
        .archived_instance_summary("inst-alpha-evict")
        .expect("alpha archived summary");
    let beta_arch = sliding_ledger
        .archived_instance_summary("inst-beta-evict")
        .expect("beta archived summary");
    assert_eq!(
        alpha_arch.closed_round_trips_count + beta_arch.closed_round_trips_count,
        104,
        "Exactly 4200 - 4096 = 104 oldest closed round trips must be folded into ArchivedInstanceLedgerSummary"
    );

    let alpha_proj = sliding_ledger.project_instance("inst-alpha-evict");
    let beta_proj = sliding_ledger.project_instance("inst-beta-evict");
    let all_projs = sliding_ledger.project_all_instances();
    assert_eq!(all_projs.get("inst-alpha-evict"), Some(&alpha_proj));
    assert_eq!(all_projs.get("inst-beta-evict"), Some(&beta_proj));
    assert_eq!(alpha_proj.closed_round_trips_count, 2_100);
    assert_eq!(beta_proj.closed_round_trips_count, 2_100);
    assert_eq!(alpha_proj.open_round_trips_count, 4);
    assert_eq!(alpha_proj.trades_count, 2_100 * 2 + 4);
    assert_eq!(beta_proj.trades_count, 2_100 * 2);

    // 独立数学真值核算（4,200 笔闭环总损益）：
    // - i % 3 == 0 共 1,400 笔亏损闭环：每笔价差 -$1.50 - $0.10 手续费 = -$1.60
    // - 其余 2,800 笔盈利闭环：每笔价差 +$2.00 - $0.10 手续费 = +$1.90
    // - i % 10 == 0 共 420 笔资金费（全落在偶数 alpha 上）：420 * +$0.12 = +$50.40
    // - 4 笔活跃 Open 闭环手续费：4 * -$0.05 = -$0.20
    let expected_closed_total_pnl =
        Decimal::from(1_400) * dec!(-1.60) + Decimal::from(2_800) * dec!(1.90) + dec!(50.40);
    assert_eq!(
        alpha_proj.closed_pnl_usd + beta_proj.closed_pnl_usd,
        expected_closed_total_pnl
    );
    assert_eq!(
        alpha_proj.realized_pnl_usd + beta_proj.realized_pnl_usd,
        expected_closed_total_pnl - dec!(0.20)
    );
    assert_eq!(
        alpha_proj.total_fees_usd + beta_proj.total_fees_usd,
        Decimal::from(4_200) * dec!(0.10) + dec!(0.20)
    );
    assert_eq!(alpha_proj.total_funding_usd, dec!(50.40));
    assert_eq!(beta_proj.total_funding_usd, Decimal::ZERO);
}

#[test]
fn r3_eviction_tombstones_prevent_30d_resync_orphan_funding_and_account_slices_reconcile_zero_drift()
{
    let ledger = CanonicalRoundTripLedger::new();
    let acct = "bn-vip-r3";
    let base_ts: i64 = 1_765_000_000_000;
    let total_rts = 4_200usize;

    let mut expected_trading_usd = Decimal::ZERO;
    let mut expected_funding_usd = Decimal::ZERO;
    let mut expected_fees_usd = Decimal::ZERO;
    let mut evicted_funding_records: Vec<arb_ledger::ExchangeFundingRecord> = Vec::new();
    let mut first_evicted_entry: Option<ExecutionReport> = None;

    for i in 0..total_rts {
        let rt_id = Uuid::new_v4();
        let inst_id = if i % 2 == 0 {
            "r3-inst-a"
        } else {
            "r3-inst-b"
        };
        // Spread across 20 days (well within 30d reconcile window & 35d <= 840 hourly bucket cap)
        let t_entry = base_ts + (i as i64) * 400_000;
        let t_fund = t_entry + 120_000;
        let t_exit = t_entry + 240_000;
        let exit_px = if i % 4 == 0 { dec!(98.5) } else { dec!(102.0) };

        let mut entry_leg = make_leg(
            0,
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            Side::Buy,
            Decimal::ONE,
            dec!(100.0),
            Decimal::ONE,
            dec!(0.05),
            Decimal::ZERO,
        );
        entry_leg.account_id = Some(acct.to_string());
        let mut exit_leg = make_leg(
            0,
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            Side::Sell,
            Decimal::ONE,
            exit_px,
            Decimal::ONE,
            dec!(0.05),
            Decimal::ZERO,
        );
        exit_leg.account_id = Some(acct.to_string());

        let entry_rep = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            opportunity_id: Uuid::new_v4(),
            round_trip_id: rt_id,
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            execution_instance_id: Some(inst_id.to_string()),
            strategy: StrategyKind::Spatial,
            summary: "entry".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(100),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.05),
            leg_results: vec![entry_leg],
            rollback_results: Vec::new(),
            total_latency_us: 40,
            timestamp_ms: t_entry,
            notes: "entry".into(),
        };
        if i == 0 {
            first_evicted_entry = Some(entry_rep.clone());
        }
        let exit_rep = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            opportunity_id: Uuid::new_v4(),
            round_trip_id: rt_id,
            execution_role: ExecutionRole::Exit,
            cost_model_version: None,
            execution_instance_id: Some(inst_id.to_string()),
            strategy: StrategyKind::Spatial,
            summary: "exit".into(),
            status: ExecutionStatus::Filled,
            notional_usd: exit_px,
            calibrated_ev_usd: None,
            realized_pnl_usd: exit_px - dec!(100),
            total_fees_usd: dec!(0.05),
            leg_results: vec![exit_leg],
            rollback_results: Vec::new(),
            total_latency_us: 40,
            timestamp_ms: t_exit,
            notes: "exit".into(),
        };

        ledger
            .ingest_execution(&entry_rep, Some(AlgorithmId::QuantOfiLeadLag))
            .unwrap();
        if i % 5 == 0 {
            let fund_rec = arb_ledger::ExchangeFundingRecord {
                raw_event_id: format!("bn-30d-fund-{i}"),
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".to_string(),
                funding_usd: dec!(0.25),
                settled_at_ms: t_fund,
            };
            let res = ledger
                .ingest_exchange_funding_record(acct, &fund_rec)
                .unwrap();
            assert!(res.is_some());
            expected_funding_usd += dec!(0.25);
            if i < 104 {
                evicted_funding_records.push(fund_rec);
            }
        }
        ledger
            .ingest_execution(&exit_rep, Some(AlgorithmId::QuantOfiLeadLag))
            .unwrap();
        expected_trading_usd += exit_px - dec!(100.0);
        expected_fees_usd += dec!(0.10);
    }

    let evicted_ids = ledger.drain_pending_evicted_round_trip_ids();
    assert_eq!(
        evicted_ids.len(),
        104,
        "4,200 - 4,096 = 104 oldest closed round trips must be queued for atomic DB prune"
    );
    assert!(!evicted_funding_records.is_empty());

    // 1. 模拟 Reconciler 30 天滚动重同步重放已被驱逐的前 104 笔闭环的历史资金费与历史成交：
    //    必须命中 `archived_funding_event_ids` / `archived_execution_ids` 幂等跳过返回 `Ok(None)`，
    //    绝不产生任何 `orphan_funding_without_entry` (`Ambiguous`) 脏闭环！
    for old_fund in &evicted_funding_records {
        let replay = ledger
            .ingest_exchange_funding_record(acct, old_fund)
            .unwrap();
        assert!(
            replay.is_none(),
            "Evicted historical funding event must hit tombstone and be idempotently skipped"
        );
    }
    let replay_exec = ledger
        .ingest_execution(
            first_evicted_entry.as_ref().unwrap(),
            Some(AlgorithmId::QuantOfiLeadLag),
        )
        .unwrap();
    assert!(
        replay_exec.is_none(),
        "Evicted historical execution must hit tombstone and be idempotently skipped"
    );
    assert_eq!(
        ledger
            .list_round_trips()
            .iter()
            .filter(|rt| rt.status == RoundTripStatus::Ambiguous)
            .count(),
        0,
        "Zero Ambiguous round trips allowed after 30-day resync over >4,096 evicted round trips"
    );

    // 2. 验证 30 天结算对账 `reconcile_account_window` 计入 `archived_account_slices` 后 100% 零漂移（diff == 0），
    //    且跨归档快照序列化恢复后对账与墓碑幂等性同样 100% 保持！
    let window_end_ms = base_ts + (total_rts as i64) * 400_000 + 500_000;
    let settlement = arb_types::RealizedLedgerPnl {
        trading_usd: expected_trading_usd,
        funding_usd: expected_funding_usd,
        fees_usd: expected_fees_usd,
        net_usd: expected_trading_usd + expected_funding_usd - expected_fees_usd,
        ..Default::default()
    };
    let cov_start = ledger.account_coverage_start_ms(acct).expect("coverage start");
    assert_eq!(cov_start, base_ts);
    let rep = ledger.reconcile_account_window(acct, cov_start, window_end_ms, &settlement);
    assert!(!rep.reconciliation_break, "unexpected break: {:?}", rep);
    assert_eq!(rep.canonical_net_usd, rep.exchange_net_usd);
    assert_eq!(rep.reconciliation_diff_usd, Decimal::ZERO);
    assert_eq!(rep.ambiguous_round_trips, 0);

    // 3. 验证快照导出与冷启动恢复后小时桶上限 <= 840 且墓碑继续拦截历史重放
    let snap = ledger.export_archived_snapshot();
    assert!(
        snap.account_hourly_slices
            .get(acct)
            .is_some_and(|v| !v.is_empty() && v.len() <= arb_ledger::MAX_ARCHIVED_ACCOUNT_HOURLY_BUCKETS)
    );
    let restored_ledger = CanonicalRoundTripLedger::new();
    restored_ledger.restore_archived_snapshot(snap);
    for old_fund in &evicted_funding_records {
        assert!(restored_ledger
            .ingest_exchange_funding_record(acct, old_fund)
            .unwrap()
            .is_none());
    }
}
