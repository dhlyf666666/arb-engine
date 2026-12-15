//! `arb-strategy` 机构级审计缺陷修复（`STR-P0-01..08` 与 `STR-P1-01..03`）全覆盖对抗性与不变量验证测试集。

use std::collections::HashMap;
use std::fs;
use std::sync::Arc;

use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use arb_strategy::backtest::{
    measure_opportunity_current_net_bps, measure_opportunity_current_net_bps_at,
    BacktestAndDecayLab, BacktestRequest, HistoricalMarketTick,
};
use arb_strategy::config::{SystemConfig, TriangularCycleConfig};
use arb_strategy::execution::portfolio::AccountPortfolio;
use arb_strategy::market::store::MarketStore;
use arb_strategy::persistence::ConfigManager;
use arb_strategy::plugin::{
    StrategyMarketSpec, StrategyPluginEvalContext, StrategyPluginRegistry,
};
use arb_strategy::quant::feature_store::QuantFeatureCollector;
use arb_strategy::quant::ml_trainer::{
    FlatGbdtTree, GbdtModel, GbdtNode, QuantAutoTrainer, MAX_TREE_NODES,
};
use arb_strategy::quant::parquet_writer::{
    append_rows_to_daily_parquet, inspect_parquet_file_rows, read_parquet_compact_samples,
    read_parquet_historical_snapshots, ActiveParquetDayCursor, LabeledFeatureRow, ML_FEATURE_COUNT,
};
use arb_strategy::quant::strategy::QuantAlphaEngine;
use arb_strategy::quant::{RollingFeatureTracker, SymbolFeatureSnapshot};
use arb_strategy::strategy::dislocation::DislocationWickSniperStrategy;
use arb_strategy::strategy::funding::{FundingRateStrategy, OpenFundingHedgeView};
use arb_strategy::strategy::spatial::SpatialArbitrageStrategy;
use arb_strategy::strategy::triangular::{discover_cycles_from_symbols, TriangularArbitrageStrategy};
use arb_strategy::strategy::StrategyEngine;
use arb_strategy::types::{
    AlgorithmId, ArbitrageOpportunity, ExchangeId, FeedSource, FundingRateTick, InstrumentType,
    NodeRole, OrderBookSnapshot, PlannedLeg, PriceLevel, Side, StrategyKind,
};

fn mk_book(
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
    bids: Vec<(Decimal, Decimal)>,
    asks: Vec<(Decimal, Decimal)>,
    ts_ms: i64,
) -> OrderBookSnapshot {
    OrderBookSnapshot {
        exchange,
        symbol: symbol.to_string(),
        instrument,
        bids: bids
            .into_iter()
            .map(|(p, q)| PriceLevel::new(p, q))
            .collect(),
        asks: asks
            .into_iter()
            .map(|(p, q)| PriceLevel::new(p, q))
            .collect(),
        timestamp_ms: ts_ms,
        sequence: 1,
        source: FeedSource::Simulated,
    }
}

/// 验证 1 (`STR-P0-08`): 有环/越界/超大 `FlatGbdtTree` JSON 必须被 `validate()` 拒绝，且原始结构体 `predict()` 严格在 `<= nodes.len()` 步内终止。
#[test]
fn test_str_p0_08_cyclic_gbdt_rejected_and_bounded_predict() {
    let two_node_cycle = FlatGbdtTree {
        nodes: vec![
            GbdtNode {
                feature_idx: 0,
                threshold: 0.0,
                left_child: 1,
                right_child: 1,
                leaf_value: 0.0,
            },
            GbdtNode {
                feature_idx: 1,
                threshold: 0.0,
                left_child: 0,
                right_child: 0,
                leaf_value: 99.0,
            },
        ],
    };
    assert!(two_node_cycle.validate().is_err());
    assert_eq!(two_node_cycle.predict(&[0.0; ML_FEATURE_COUNT]), 0.0);

    let forward_oob = FlatGbdtTree {
        nodes: vec![GbdtNode {
            feature_idx: 0,
            threshold: 0.0,
            left_child: 1,
            right_child: 2,
            leaf_value: 0.0,
        }],
    };
    assert!(forward_oob.validate().is_err());

    let bad_feat_idx = FlatGbdtTree {
        nodes: vec![
            GbdtNode {
                feature_idx: (ML_FEATURE_COUNT as i16) + 3,
                threshold: 0.0,
                left_child: 1,
                right_child: 2,
                leaf_value: 0.0,
            },
            GbdtNode {
                feature_idx: -1,
                threshold: 0.0,
                left_child: 0,
                right_child: 0,
                leaf_value: 1.0,
            },
            GbdtNode {
                feature_idx: -1,
                threshold: 0.0,
                left_child: 0,
                right_child: 0,
                leaf_value: 2.0,
            },
        ],
    };
    assert!(bad_feat_idx.validate().is_err());

    let too_many_nodes = FlatGbdtTree {
        nodes: vec![
            GbdtNode {
                feature_idx: -1,
                threshold: 0.0,
                left_child: 0,
                right_child: 0,
                leaf_value: 1.0,
            };
            MAX_TREE_NODES + 1
        ],
    };
    assert!(too_many_nodes.validate().is_err());

    let cyclic_model = GbdtModel {
        generation: 1,
        trained_at_ms: 1_780_000_000_000,
        learning_rate: 0.1,
        entry_threshold_bps: 5.0,
        base_long_bps: 0.0,
        base_short_bps: 0.0,
        long_trees: vec![two_node_cycle],
        short_trees: Vec::new(),
        oos_win_rate_pct: 60.0,
        oos_avg_net_bps: 5.0,
        oos_ic: 0.05,
        oos_signals: 10,
        oos_t_stat: 2.5,
        top_features: Vec::new(),
    };
    assert!(cyclic_model.validate().is_err());
    let raw_json = serde_json::to_string(&cyclic_model).unwrap();
    assert!(GbdtModel::from_json_str(&raw_json).is_err());
}

/// 验证 2 (`STR-P0-04` & `STR-P1-03`): `BTC` 计价三角环路必须将 `$1,000` 换算为 `~0.01 BTC`（缺失汇率时 Fail-Closed），且多档穿透使用 `worst_price`。
#[test]
fn test_str_p0_04_btc_quoted_triangular_dimensional_conversion_and_worst_price() {
    let store = MarketStore::new();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.okx.enabled = false;
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.hotcoin.enabled = false;
    cfg.exchanges.hyperliquid.enabled = false;
    cfg.exchanges.binance.taker_fee_bps = dec!(5.0);

    let now = Utc::now().timestamp_millis();
    let syms = vec![
        "ETH/BTC".to_string(),
        "SOL/ETH".to_string(),
        "SOL/BTC".to_string(),
    ];
    let cycles = discover_cycles_from_symbols(&syms, &["BTC"]);
    assert_eq!(cycles.len(), 1);
    cfg.strategies.triangular.target_notional_usd = dec!(1000);
    cfg.strategies.triangular.min_net_profit_bps = dec!(3.0);
    cfg.strategies.triangular.cycles = cycles;

    // ETH/BTC ~ 0.0400 (multi-level asks to verify worst_price), SOL/ETH ~ 0.0500, SOL/BTC ~ 0.00205 (+250 bps edge)
    store.update_book(mk_book(
        ExchangeId::Binance,
        "ETH/BTC",
        InstrumentType::Spot,
        vec![(dec!(0.0399), dec!(10))],
        vec![(dec!(0.0400), dec!(0.15)), (dec!(0.0402), dec!(5.0))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/ETH",
        InstrumentType::Spot,
        vec![(dec!(0.0499), dec!(200))],
        vec![(dec!(0.0500), dec!(200))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/BTC",
        InstrumentType::Spot,
        vec![(dec!(0.002050), dec!(200))],
        vec![(dec!(0.002060), dec!(200))],
        now,
    ));

    // 1. Without BTC/USDT reference price, Triangular MUST fail-closed (0 signals)
    let without_fx =
        TriangularArbitrageStrategy::evaluate_with_config(&cfg.strategies.triangular, &store, &cfg.exchanges, now);
    assert!(
        without_fx.is_empty(),
        "Missing BTC USD reference price must fail-closed instead of treating $1,000 as 1,000 BTC"
    );

    // 2. Seed BTC/USDT = $100,000 -> start_quote_amount = 0.01 BTC (~0.249377 ETH on leg 0, sweeping into level 2 @ 0.0402!)
    store.update_book(mk_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(99995), dec!(5))],
        vec![(dec!(100005), dec!(5))],
        now,
    ));

    let with_fx =
        TriangularArbitrageStrategy::evaluate_with_config(&cfg.strategies.triangular, &store, &cfg.exchanges, now);
    let opp = with_fx
        .iter()
        .find(|o| o.resolved_algorithm() == AlgorithmId::AutoGraphTriangular)
        .expect("BTC-quoted triangular cycle must fire with proper 0.01 BTC sizing");

    assert_eq!(opp.notional_usd, dec!(1000.00));
    // 0.01 BTC / ~0.04008 = ~0.2495 ETH (NOT 25,000 ETH from 1,000 BTC!)
    let leg0_eth_qty = opp.legs[0].quantity;
    assert!(
        leg0_eth_qty > dec!(0.20) && leg0_eth_qty < dec!(0.30),
        "0.01 BTC at 0.04 BTC/ETH must buy ~0.25 ETH, got {}",
        leg0_eth_qty
    );
    assert_eq!(
        opp.legs[0].expected_price,
        dec!(0.0402),
        "Multi-level L2 sweep must set PlannedLeg.expected_price to marginal worst_price (0.0402), not avg_price"
    );
    assert!(
        opp.expected_profit_usd > dec!(5.0) && opp.expected_profit_usd < dec!(30.0),
        "Expected profit must be converted back to USD (~$8), not raw BTC: got {}",
        opp.expected_profit_usd
    );
}

/// 验证 3 (`STR-P0-02`): 两所中间价完全相同（0 基差）且存在正常 20 bps 买卖点差时，`LeadLagMakerBasisMr` 严禁产生任何多空假信号。
#[test]
fn test_str_p0_02_lead_lag_maker_basis_mr_zero_signals_on_equal_mids_with_20bps_spread() {
    let detector = SpatialArbitrageStrategy::dynamic();
    let store = MarketStore::new();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.okx.enabled = false;
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.hotcoin.enabled = false;
    cfg.exchanges.binance.enabled = true;
    cfg.exchanges.hyperliquid.enabled = true;
    cfg.strategies.spatial.symbols = vec!["SOL/USDT".to_string()];
    cfg.strategies.spatial.target_notional_usd = dec!(500);

    let now = Utc::now().timestamp_millis();
    let zero_hist = vec![dec!(0.0); 16];
    detector.seed_spread_history(
        ExchangeId::Hyperliquid,
        ExchangeId::Binance,
        "SOL/USDT",
        &zero_hist,
        now - 50_000,
    );
    detector.seed_spread_history(
        ExchangeId::Binance,
        ExchangeId::Hyperliquid,
        "SOL/USDT",
        &zero_hist,
        now - 50_000,
    );

    // Identical mid = 100.00 on both venues; Hyperliquid has 20 bps spread (99.90 / 100.10), Binance has 2 bps spread (99.99 / 100.01)
    store.update_book(mk_book(
        ExchangeId::Hyperliquid,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(99.90), dec!(200))],
        vec![(dec!(100.10), dec!(200))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(99.99), dec!(200))],
        vec![(dec!(100.01), dec!(200))],
        now,
    ));

    let opps = detector.evaluate_algorithm_with_specs(
        AlgorithmId::LeadLagMakerBasisMr,
        &cfg,
        &cfg.strategies.spatial.symbols,
        &store,
        None,
        None,
        now,
    );
    assert!(
        opps.is_empty(),
        "Zero mid-to-mid basis diff with 20 bps spread must emit 0 LeadLagMakerBasisMr signals, got {:?}",
        opps
    );
    detector.clear_spread_history();
}

/// 验证 4 (`STR-P0-01`, `STR-P0-03`, `STR-P0-05`, `STR-P1-03`): 四腿开平仓成本门禁、资金费率异构周期/正基差门禁、插针现货+永续双扫及插针腿先行顺序。
#[test]
fn test_str_p0_01_03_05_round_trip_friction_funding_alignment_and_dislocation_perp_order() {
    let detector = SpatialArbitrageStrategy::dynamic();
    let store = MarketStore::new();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.okx.enabled = false;
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.binance.enabled = true;
    cfg.exchanges.hotcoin.enabled = true;
    cfg.exchanges.hyperliquid.enabled = true;
    let now = Utc::now().timestamp_millis();

    // 1. STR-P0-01: +13 bps Dual-Perp spread covers 2-leg entry (4+6=10 bps) bit LOSES money after 4-leg round-trip (20+ bps) -> MUST NOT fire!
    store.update_book(mk_book(
        ExchangeId::Hotcoin,
        "ARB/USDT",
        InstrumentType::Perp,
        vec![(dec!(0.9999), dec!(5000))],
        vec![(dec!(1.0001), dec!(5000))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "ARB/USDT",
        InstrumentType::Perp,
        vec![(dec!(1.0014), dec!(5000))],
        vec![(dec!(1.0016), dec!(5000))],
        now,
    ));
    let thin_perp_opps = detector.evaluate_algorithm_with_specs(
        AlgorithmId::PerpSpatialTaker,
        &cfg,
        &["ARB/USDT".to_string()],
        &store,
        None,
        None,
        now,
    );
    assert!(
        thin_perp_opps.is_empty(),
        "13 bps spread with 20 bps 4-leg Perp fees must be blocked to prevent locked-in round-trip loss"
    );

    // 2. STR-P0-03: 1h Hyperliquid (-0.5 bps/h, paying funding!) vs 8h Binance (-8.0 bps/8h, settling 7.25h later!) MUST be blocked!
    store.set_funding_interval_hours(ExchangeId::Hyperliquid, "BTC/USDT", 1);
    store.set_funding_interval_hours(ExchangeId::Binance, "BTC/USDT", 8);
    store.update_book(mk_book(
        ExchangeId::Hyperliquid,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(100000), dec!(5))],
        vec![(dec!(100005), dec!(5))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(100000), dec!(5))],
        vec![(dec!(100005), dec!(5))],
        now,
    ));
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hyperliquid,
        symbol: "BTC/USDT".to_string(),
        funding_rate: dec!(-0.00005), // Short HL PAYS -0.5 bps every hour
        mark_price: dec!(100002),
        index_price: dec!(100000),
        next_funding_time_ms: now + 600_000, // 10m
        timestamp_ms: now,
        source: FeedSource::LiveWs,
    });
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT".to_string(),
        funding_rate: dec!(-0.00080), // Long BN receives +8.0 bps, bit 7.25 hours from now!
        mark_price: dec!(100002),
        index_price: dec!(100000),
        next_funding_time_ms: now + 26_100_000, // 7.25 hours away!
        timestamp_ms: now,
        source: FeedSource::LiveWs,
    });
    let misaligned_funding = FundingRateStrategy::evaluate_for_algorithm(
        AlgorithmId::CrossPerpFundingArb,
        &cfg.strategies.funding,
        &["BTC/USDT".to_string()],
        &store,
        &cfg.exchanges,
        now,
    );
    assert!(
        misaligned_funding.is_empty(),
        "Must block entering 8h leg 7.25h before settlement when 1h short-term carry is negative"
    );

    // 3. STR-P0-05: DislocationWickSniper must detect Perp upward spike EVEN WHEN Spot exists on same venue, and put wick venue FIRST (legs[0] = Sell Hotcoin)!
    cfg.exchanges.hyperliquid.enabled = false;
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(199.95), dec!(200))],
        vec![(dec!(200.05), dec!(200))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(199.95), dec!(200))],
        vec![(dec!(200.05), dec!(200))],
        now,
    ));
    // Hotcoin has a normal Spot book (200.00) AND an upward +300 bps Perp spike (206.00)!
    store.update_book(mk_book(
        ExchangeId::Hotcoin,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(199.90), dec!(200))],
        vec![(dec!(200.10), dec!(200))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Hotcoin,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(206.00), dec!(100))],
        vec![(dec!(206.20), dec!(100))],
        now,
    ));

    let wicks = DislocationWickSniperStrategy::evaluate_for_symbols(
        &cfg.strategies.dislocation,
        &["SOL/USDT".to_string()],
        &store,
        &cfg.exchanges,
        None,
        now,
    );
    let perp_spike = wicks
        .iter()
        .find(|o| {
            o.legs[0].exchange == ExchangeId::Hotcoin
                && o.legs[0].instrument == InstrumentType::Perp
                && o.legs[0].side == Side::Sell
        })
        .expect("Perp upward spike on Hotcoin must be detected even when Hotcoin Spot is normal, with wick leg at index 0");
    assert_eq!(perp_spike.legs[1].exchange, ExchangeId::Binance);
    assert_eq!(perp_spike.legs[1].side, Side::Buy);

    // 4. STR-P1-03: Decay probe on Sell-Maker SpatialMakerTaker must treat legs[0] (Sell) as Maker and legs[1] (Buy) as Anchor
    let sell_maker_opp = ArbitrageOpportunity {
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: Some(AlgorithmId::SpatialMakerTaker),
        route_key: "maker_taker:SOL/USDT:sell-hotcoin:buy-binance".to_string(),
        summary: "Sell Maker test".to_string(),
        gross_edge_bps: dec!(25.0),
        estimated_fees_bps: dec!(18.0),
        net_edge_bps: dec!(7.0),
        notional_usd: dec!(500),
        expected_profit_usd: dec!(0.35),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Hotcoin,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(200.50),
                quantity: dec!(2.5),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(200.00),
                quantity: dec!(2.5),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now,
    };
    store.update_book(mk_book(
        ExchangeId::Hotcoin,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(200.40), dec!(100))],
        vec![(dec!(200.50), dec!(100))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(199.95), dec!(100))],
        vec![(dec!(200.00), dec!(100))],
        now,
    ));
    let survived_bps = measure_opportunity_current_net_bps(&store, &sell_maker_opp).unwrap();
    // (200.50 - 200.00) / 200.00 = 25.0 bps - 18.0 fees = +7.0 bps
    assert_eq!(survived_bps.round_dp(2), dec!(7.00));
}

/// 验证 5 (`STR-P0-06` & `STR-P1-02`): 后台非阻塞 Parquet 多分片落盘（零重写）、520 币对独立远期队列零挤占、预热门禁及 OOS 重叠信号去簇拦截。
#[test]
fn test_str_p0_06_and_p1_02_background_parquet_520_symbols_and_oos_declustering() {
    let tmp_dir = std::env::temp_dir().join(format!("pq_bg_520_{}", Uuid::new_v4()));
    let collector = QuantFeatureCollector::new_with_options(tmp_dir.clone(), true, 14, 128, 15_000);
    let base_ts = 1_780_000_000_000i64;

    let mk_snap = |sym: String, ts: i64, bars: usize, mid: f32| SymbolFeatureSnapshot {
        timestamp_ms: ts,
        symbol: sym,
        primary_exchange: ExchangeId::Binance,
        quote_to_usdt_fx: 1.0,
        best_bid: (mid - 0.01) as f64,
        best_ask: (mid + 0.01) as f64,
        mid_price_usd: mid,
        perp_taker_fee_bps: 4.0,
        spread_bps: 1.3,
        obi_top1: 0.2,
        obi_top5: 0.25,
        obi_top10: 0.3,
        book_pressure_bps: 0.5,
        depth_top5_usd_log: 10.0,
        ret_15s_bps: 1.0,
        ret_1m_bps: 2.0,
        ret_5m_bps: 4.0,
        ret_15m_bps: 6.0,
        realized_vol_5m_bps: 8.0,
        zscore_5m: 0.4,
        xs_momentum_rank: 0.5,
        lead_lag_div_bps: -3.5,
        spot_perp_basis_bps: 1.0,
        funding_rate_bps: 0.5,
        cross_funding_spread_bps: 0.8,
        hl_oi_change_1m_pct: 0.0,
        hl_oi_change_5m_pct: 0.0,
        hl_oracle_premium_bps: 0.0,
        hl_hourly_funding_bps: 0.0,
        hl_impact_spread_bps: 0.0,
        ofi_top1_norm: 0.1,
        ofi_top5_norm: 0.15,
        vamp_pressure_bps: 0.3,
        book_slope_asymmetry: 0.1,
        depth_top10_usd_log: 11.0,
        quote_intensity_log: 2.0,
        hl_vs_binance_basis_bps: 0.0,
        hl_vs_binance_zscore: 0.0,
        btc_lead_ret_1m_bps: 1.0,
        minutes_to_next_funding: 30.0,
        minutes_since_last_funding: 30.0,
        prev_high_15m: (mid + 1.0) as f64,
        prev_low_15m: (mid - 1.0) as f64,
        consensus_venues: 3,
        bars_count: bars,
    };

    // 1. Un-warmed snapshots (bars_count = 1 < min_warmup_bars = 3) MUST NOT enter pending lake
    let unwarmed: Vec<SymbolFeatureSnapshot> = (0..520)
        .map(|i| mk_snap(format!("COIN{}/USDT", i), base_ts, 1, 100.0))
        .collect();
    collector.ingest_snapshots(&unwarmed, base_ts);
    assert_eq!(collector.status_snapshot(520, Vec::new()).pending_alignment_rows, 0);

    // 2. Feed 520 symbols across 4 intervals (horizon_15m_ms = 15_000 -> h30s=500, h1m=1000, h5m=5000, h15m=15000) so all intermediate causal horizons are observed and 2 waves of 520 symbols mature!
    for step in 0..5i64 {
        let ts = base_ts + (step + 1) * 5_000;
        let batch: Vec<SymbolFeatureSnapshot> = (0..520)
            .map(|i| {
                mk_snap(
                    format!("COIN{}/USDT", i),
                    ts,
                    4 + step as usize,
                    100.0 + step as f32 * 0.2,
                )
            })
            .collect();
        collector.ingest_snapshots(&batch, ts);
    }
    let total_flushed = collector.flush_sync().unwrap();
    assert_eq!(
        total_flushed, 1040,
        "All 2 matured waves of 520 symbols (1,040 rows) must flush with zero cross-symbol eviction"
    );
    let status = collector.status_snapshot(520, Vec::new());
    assert!(
        status.parquet_files_count >= 2,
        "Multiple flushes must create multiple immutable part files instead of rewriting 1 file"
    );
    for f in &status.files {
        let (_, rgs) = inspect_parquet_file_rows(&tmp_dir.join(&f.file_name)).unwrap();
        assert_eq!(rgs, 1, "Each immutable segment file must contain exactly 1 single-write RowGroup");
    }
    let recovered = read_parquet_historical_snapshots(&tmp_dir).unwrap();
    assert_eq!(recovered.len(), 1040);
    assert!((recovered[0].lead_lag_div_bps - (-3.5)).abs() < 1e-4);
    let _ = fs::remove_dir_all(&tmp_dir);

    // 3. STR-P1-02: Single clustered burst of 10 consecutive 5s OOS rows (spanning only 50s) MUST collapse to 1 event (< MIN_OOS_SIGNALS=6) and be rejected!
    let cluster_dir = std::env::temp_dir().join(format!("gbdt_cluster_{}", Uuid::new_v4()));
    let mut cursor = ActiveParquetDayCursor::default();
    let mut rows = Vec::with_capacity(400);
    for i in 0..400usize {
        let ts = 1_780_000_000_000 + (i as i64) * 20_000;
        // In Train (0..240) and Val (240..320), alternating positive patterns; in OOS (320..400), ONLY ONE single 6-row burst at 340..346 (100s < 150s decluster)!
        let active_signal = if i < 320 {
            (i / 2) % 6 == 0
        } else {
            (340..347).contains(&i)
        };
        let obi10 = if active_signal { 0.85 } else { 0.0 };
        let edge = if active_signal { 28.0 } else { -8.0 };
        rows.push(LabeledFeatureRow {
            timestamp_ms: ts,
            symbol: "BTC/USDT".to_string(),
            primary_exchange: "binance".to_string(),
            mid_price_usd: 100_000.0,
            spread_bps: 1.0,
            obi_top1: obi10,
            obi_top5: obi10,
            obi_top10: obi10,
            zscore_5m: -obi10 * 3.0,
            realized_vol_5m_bps: 6.0,
            net_long_15m_bps: edge,
            net_short_15m_bps: -20.0,
            ..Default::default()
        });
    }
    let _ = append_rows_to_daily_parquet(&cluster_dir, "2026-12-14", 1, &mut cursor, &rows).unwrap();
    let trainer = QuantAutoTrainer::new_with_options(cluster_dir.clone(), true, 300, 5_000, 900_000);
    let snap = trainer.run_training_sync(1_780_020_000_000).unwrap();
    assert!(
        !snap.gate_passed && snap.last_oos_signals < 6,
        "Single 7-bar overlapping cluster in OOS must collapse below MIN_OOS_SIGNALS=6: signals={}, summary={}",
        snap.last_oos_signals,
        snap.gate_summary
    );
    let _ = fs::remove_dir_all(&cluster_dir);

    // 4. STR-P1-02: Return volatility on a smooth constant-return drift must stay low (not raw price std dev!)
    let store = MarketStore::new();
    let cfg = SystemConfig::paper_sandbox_default();
    let mut tracker = RollingFeatureTracker::default();
    let mut last_vol = 0.0f32;
    let mut px = dec!(100.00);
    for step in 0..20i64 {
        let ts = 1_780_000_000_000 + step * 5_000;
        // Smooth constant +0.10% (+10 bps) per 5s bar -> price rises +200 bps overall, bit step return variance is ~0!
        px *= dec!(1.0010);
        store.update_book(mk_book(
            ExchangeId::Binance,
            "BTC/USDT",
            InstrumentType::Perp,
            vec![(px - dec!(0.01), dec!(50))],
            vec![(px + dec!(0.01), dec!(50))],
            ts,
        ));
        let snaps = tracker.sample_universe(&["BTC/USDT".to_string()], &store, &cfg.exchanges, ts);
        last_vol = snaps[0].realized_vol_5m_bps;
    }
    assert!(
        last_vol < 5.0,
        "Constant percentage step return has near-zero return variance (floor ~2.5 bps), unlike raw price std dev (>60 bps): got {}",
        last_vol
    );
}

/// 验证 6 (`STR-P0-07` & `STR-P1-01`): 回测器诚实记录单腿踏空强平负收益（绝不丢进 `missed_by_latency`），且全量 18 套 `AlgorithmId` 均真实经由 `StrategyPluginRegistry` 触发执行（零 Quant 插件饥饿）。
#[test]
fn test_str_p0_07_and_p1_01_honest_negative_losses_no_starvation_and_all_18_algorithms_backtest() {
    let lab = BacktestAndDecayLab::new();

    // 1. Broken-hedge adverse latency test: At t=0, Okx ask=99.50, Binance bid=100.00 (+50 bps).
    //    At t=40ms (with 50ms network latency), Okx ask is STILL 99.50 (Leg 0 Buy FILLS!), bit Binance bid CRASHED to 98.50 (< expected 100.00 -> Leg 1 IOC Sell MISSES!).
    //    Emergency market unwind of Leg 0 on Okx at Okx bid=98.40 MUST book a REAL NEGATIVE LOSS in executed_trades!
    let broken_hedge_tape = vec![
        HistoricalMarketTick {
            timestamp_ms: 1_000,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(99.45),
            buy_ask: dec!(99.50),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(100.00),
            sell_ask: dec!(100.05),
            ..Default::default()
        },
        HistoricalMarketTick {
            timestamp_ms: 1_040,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(98.40),
            buy_ask: dec!(99.50), // Still <= 99.50 so Leg 0 Buy IOC fills!
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(98.50), // Dropped below 100.00 so Leg 1 Sell IOC misses!
            sell_ask: dec!(98.60),
            ..Default::default()
        },
    ];
    let loss_rep = lab.run_historical_tick_replay(
        BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: "spatial_taker_taker".to_string(),
            initial_capital_usd: dec!(50000),
            order_notional_usd: dec!(1000),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 50,
            fee_bps_per_leg: dec!(5),
            ticks_count: 10,
        },
        &broken_hedge_tape,
    );
    assert_eq!(loss_rep.total_signals, 1);
    assert_eq!(
        loss_rep.executed_trades, 1,
        "Broken hedge must be recorded as an executed trade, never hidden in missed_by_latency"
    );
    assert_eq!(loss_rep.missed_by_latency_decay, 0);
    assert!(
        loss_rep.net_pnl_usd < dec!(-10.0),
        "Unwinding legged fill from 99.50 into 98.40 bid + 2x taker fees must book honest loss: got {}",
        loss_rep.net_pnl_usd
    );
    assert!(loss_rep.max_drawdown_usd > dec!(10.0));

    // 2. Bind a validated GBDT model so QuantMlGbdt is active alongside the other 17 algorithms
    let ml_dir = std::env::temp_dir().join(format!("bt_all18_ml_{}", Uuid::new_v4()));
    let trainer = QuantAutoTrainer::new_with_options(ml_dir.clone(), true, 40, 5_000, 60_000);
    let valid_gbdt = GbdtModel {
        generation: 1,
        trained_at_ms: 1_780_000_000_000,
        learning_rate: 0.5,
        entry_threshold_bps: 6.0,
        base_long_bps: 5.0,
        base_short_bps: -5.0,
        long_trees: vec![FlatGbdtTree {
            nodes: vec![
                GbdtNode {
                    feature_idx: 3, // obi_top10
                    threshold: 0.1,
                    left_child: 1,
                    right_child: 2,
                    leaf_value: 0.0,
                },
                GbdtNode {
                    feature_idx: -1,
                    threshold: 0.0,
                    left_child: 0,
                    right_child: 0,
                    leaf_value: -2.0,
                },
                GbdtNode {
                    feature_idx: -1,
                    threshold: 0.0,
                    left_child: 0,
                    right_child: 0,
                    leaf_value: 20.0,
                },
            ],
        }],
        short_trees: Vec::new(),
        oos_win_rate_pct: 65.0,
        oos_avg_net_bps: 8.5,
        oos_ic: 0.09,
        oos_signals: 14,
        oos_t_stat: 3.40,
        top_features: Vec::new(),
    };
    trainer
        .import_external_gbdt_json(&valid_gbdt.to_json_string().unwrap())
        .unwrap();
    lab.bind_ml_trainer(trainer.clone());

    // 3. Verify StrategyPluginRegistry evaluates multiple Quant* plugins in the SAME batch with ZERO poll_cycle starvation (across full 15m span)!
    let registry = StrategyPluginRegistry::with_builtin_25();
    let store = MarketStore::new();
    let cfg = SystemConfig::paper_sandbox_default();
    let quant_engine = QuantAlphaEngine::new();
    quant_engine.bind_auto_trainer(trainer);
    let base_ts = Utc::now().timestamp_millis() - 1_000_000;
    let universe = vec![
        "SOL/USDT".to_string(),
        "ETH/USDT".to_string(),
        "ARB/USDT".to_string(),
        "XRP/USDT".to_string(),
    ];
    for step in 0..16i64 {
        let ts = base_ts + step * 60_000;
        let sol_px = if step < 15 {
            dec!(150.00) + Decimal::from(step) * dec!(0.25)
        } else {
            dec!(156.50)
        };
        for (sym, px, bq, aq) in [
            ("SOL/USDT", sol_px, dec!(900), dec!(100)),
            ("ETH/USDT", dec!(3400), dec!(200), dec!(200)),
            ("ARB/USDT", dec!(1.00), dec!(1000), dec!(1000)),
            (
                "XRP/USDT",
                dec!(2.50) - Decimal::from(step) * dec!(0.008),
                dec!(300),
                dec!(2700),
            ),
        ] {
            store.update_book(mk_book(
                ExchangeId::Binance,
                sym,
                InstrumentType::Perp,
                vec![(px - px * dec!(0.0001), bq)],
                vec![(px + px * dec!(0.0001), aq)],
                ts,
            ));
        }
        let ctx = StrategyPluginEvalContext {
            sys_cfg: &cfg,
            symbols: &universe,
            triangular_cycles: &[],
            store: &store,
            portfolio: None,
            quant_engine: Some(&quant_engine),
            spec_provider: None,
            now_ms: ts,
        };
        if step == 15 {
            let xs_sigs = registry.evaluate_algorithm(AlgorithmId::QuantXsMomentum, &ctx);
            let brk_sigs = registry.evaluate_algorithm(AlgorithmId::QuantVolBreakout, &ctx);
            let ml_sigs = registry.evaluate_algorithm(AlgorithmId::QuantMlGbdt, &ctx);
            assert!(!xs_sigs.is_empty(), "QuantXsMomentum must fire in batch");
            assert!(
                !brk_sigs.is_empty(),
                "QuantVolBreakout must NOT be starved after QuantXsMomentum ran in same batch"
            );
            assert!(
                !ml_sigs.is_empty(),
                "QuantMlGbdt must NOT be starved after prior Quant plugins ran in same batch"
            );
        } else {
            let _ = registry.evaluate_algorithm(AlgorithmId::QuantXsMomentum, &ctx);
        }
    }

    // 4. Exercise ALL 18 AlgorithmId variants via BacktestAndDecayLab::run_historical_tick_replay!
    for algo in AlgorithmId::ALL {
        let tape = build_targeted_tape_for_algorithm(algo);
        let rep = lab.run_historical_tick_replay(
            BacktestRequest {
                symbol: "SOL/USDT".to_string(),
                archetype: algo.archetype_key().to_string(),
                initial_capital_usd: dec!(50000),
                order_notional_usd: dec!(500),
                min_net_spread_bps: dec!(2.0),
                network_latency_ms: 0,
                fee_bps_per_leg: dec!(2.0),
                ticks_count: tape.len(),
            },
            &tape,
        );
        assert!(
            rep.total_signals > 0 && rep.executed_trades > 0,
            "Algorithm {:?} ({}) must genuinely emit and execute trades in BacktestAndDecayLab via StrategyPluginRegistry: signals={}, executed={}",
            algo,
            algo.archetype_key(),
            rep.total_signals,
            rep.executed_trades
        );
    }

    // 5. Verify genuine VipVolumeRebalanceAssist with AccountPortfolio inventory skew & StrategyEngine SSOT delegation
    let skewed_pf = AccountPortfolio::new_paper(
        &cfg.paper,
        &[ExchangeId::Okx, ExchangeId::Binance],
    );
    skewed_pf.set_spot_balance(ExchangeId::Okx, "USDT", dec!(45000));
    skewed_pf.set_spot_balance(ExchangeId::Okx, "SOL", dec!(5));
    skewed_pf.set_spot_balance(ExchangeId::Binance, "USDT", dec!(3000));
    skewed_pf.set_spot_balance(ExchangeId::Binance, "SOL", dec!(300));
    store.update_book(mk_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(149.70), dec!(200))],
        vec![(dec!(149.75), dec!(200))],
        base_ts + 75_000,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(150.05), dec!(200))],
        vec![(dec!(150.10), dec!(200))],
        base_ts + 75_000,
    ));
    let mut vip_cfg = cfg.clone();
    vip_cfg.exchanges.okx.taker_fee_bps = dec!(8.0);
    vip_cfg.exchanges.binance.taker_fee_bps = dec!(7.5);
    vip_cfg.strategies.spatial.min_net_spread_bps = dec!(10.0); // Normal SpatialTakerTaker blocked at +20 - 16.5 = +3.5 < 10.0!
    let vip_detector = SpatialArbitrageStrategy::dynamic();
    let vip_opps = vip_detector.evaluate_algorithm_with_specs(
        AlgorithmId::VipVolumeRebalanceAssist,
        &vip_cfg,
        &["SOL/USDT".to_string()],
        &store,
        Some(&skewed_pf),
        None,
        base_ts + 75_000,
    );
    assert!(
        !vip_opps.is_empty(),
        "VipVolumeRebalanceAssist must fire on skewed inventory when net spread clears subsidized rebalance floor"
    );

    let cfg_mgr = ConfigManager::new_in_memory(SystemConfig::paper_sandbox_default());
    let custom_reg = StrategyPluginRegistry::with_builtin_25();
    struct CustomMarkerPlugin;
    impl arb_strategy::plugin::StrategyPlugin for CustomMarkerPlugin {
        fn algorithm_id(&self) -> AlgorithmId {
            AlgorithmId::SpatialTakerTaker
        }
        fn display_name(&self) -> &'static str {
            "Custom SSOT Spatial Plugin"
        }
        fn evaluate(&self, ctx: &StrategyPluginEvalContext<'_>) -> Vec<ArbitrageOpportunity> {
            vec![ArbitrageOpportunity {
                id: Uuid::new_v4(),
                strategy: StrategyKind::Spatial,
                algorithm: Some(AlgorithmId::SpatialTakerTaker),
                route_key: "spatial:CUSTOM_SSOT".to_string(),
                summary: "Custom SSOT".to_string(),
                gross_edge_bps: dec!(15),
                estimated_fees_bps: dec!(5),
                net_edge_bps: dec!(10),
                notional_usd: dec!(500),
                expected_profit_usd: dec!(0.5),
                annualized_yield_pct: None,
                legs: Vec::new(),
                detected_at_ms: ctx.now_ms,
            }]
        }
    }
    custom_reg.register(Arc::new(CustomMarkerPlugin));
    let engine = StrategyEngine::with_registry(cfg_mgr, custom_reg);
    let cluster = arb_strategy::runtime::ClusterRuntime::new(NodeRole::AllInOne, 2);
    let (opps, panics) = engine.scan_dirty_batch_sandboxed(
        &["SOL/USDT".to_string()],
        &cluster,
        &[] as &[TriangularCycleConfig],
        &store,
        None,
        Utc::now().timestamp_millis(),
    );
    assert!(panics.is_empty());
    assert!(
        opps.iter().any(|o| o.route_key == "spatial:CUSTOM_SSOT"),
        "StrategyEngine::scan_dirty_batch_sandboxed must delegate through StrategyPluginRegistry SSOT"
    );

    let _ = fs::remove_dir_all(&ml_dir);
}

/// 为全量 22 种 `AlgorithmId` 构造对应的真实多帧微观行情回放序列，验证回测引擎在零旁路短路下覆盖全部 22 种策略。
fn build_targeted_tape_for_algorithm(algo: AlgorithmId) -> Vec<HistoricalMarketTick> {
    let t0 = 1_780_100_000_000i64;
    match algo {
        AlgorithmId::SpatialTakerTaker => vec![HistoricalMarketTick {
            timestamp_ms: t0,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(149.40),
            buy_ask: dec!(149.50),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(150.10),
            sell_ask: dec!(150.20),
            ..Default::default()
        }],
        AlgorithmId::VipVolumeRebalanceAssist => vec![HistoricalMarketTick {
            timestamp_ms: t0,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(149.85),
            buy_ask: dec!(149.90),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(150.00),
            sell_ask: dec!(150.05),
            ..Default::default()
        }],
        AlgorithmId::PerpSpatialTaker => vec![HistoricalMarketTick {
            timestamp_ms: t0,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Hotcoin,
            buy_instrument: InstrumentType::Perp,
            buy_bid: dec!(149.50),
            buy_ask: dec!(149.55),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Perp,
            sell_bid: dec!(150.10),
            sell_ask: dec!(150.15),
            ..Default::default()
        }],
        AlgorithmId::SpatialMakerTaker => vec![
            HistoricalMarketTick {
                timestamp_ms: t0,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Hotcoin,
                buy_instrument: InstrumentType::Perp,
                buy_bid: dec!(149.50),
                buy_ask: dec!(149.55),
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Perp,
                sell_bid: dec!(150.10),
                sell_ask: dec!(150.15),
                ..Default::default()
            },
            HistoricalMarketTick {
                timestamp_ms: t0 + 500,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Hotcoin,
                buy_instrument: InstrumentType::Perp,
                buy_bid: dec!(149.42),
                buy_ask: dec!(149.46), // < 149.50 strict trade-through of passive Buy Maker!
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Perp,
                sell_bid: dec!(150.18), // > 150.15 in case Sell Maker was selected
                sell_ask: dec!(150.22),
                ..Default::default()
            },
        ],
        AlgorithmId::PerpBasisMeanReversion | AlgorithmId::LeadLagMakerBasisMr => {
            let mut ticks = Vec::with_capacity(17);
            for i in 0..14i64 {
                let jitter = if i % 2 == 0 { dec!(0.02) } else { dec!(-0.02) };
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: t0 + i * 2_000,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Hyperliquid,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: dec!(149.98) + jitter,
                    buy_ask: dec!(150.02) + jitter,
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: dec!(149.98),
                    sell_ask: dec!(150.02),
                    ..Default::default()
                });
            }
            ticks.push(HistoricalMarketTick {
                timestamp_ms: t0 + 30_000,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Hyperliquid,
                buy_instrument: InstrumentType::Perp,
                buy_bid: dec!(149.40),
                buy_ask: dec!(149.45),
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Perp,
                sell_bid: dec!(150.10),
                sell_ask: dec!(150.14),
                ..Default::default()
            });
            ticks.push(HistoricalMarketTick {
                timestamp_ms: t0 + 30_500,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Hyperliquid,
                buy_instrument: InstrumentType::Perp,
                buy_bid: dec!(149.34),
                buy_ask: dec!(149.38), // Strict trade-through < 149.40
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Perp,
                sell_bid: dec!(150.18), // Strict trade-through > 150.14
                sell_ask: dec!(150.22),
                ..Default::default()
            });
            ticks
        }
        AlgorithmId::DerivativesFundingLifecycle => vec![HistoricalMarketTick {
            timestamp_ms: t0,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Binance,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(149.98),
            buy_ask: dec!(150.00),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Perp,
            sell_bid: dec!(150.00),
            sell_ask: dec!(150.02),
            funding_rate_bps: dec!(8.0),
            next_funding_time_ms: Some(t0 + 600_000),
            ..Default::default()
        }],
        AlgorithmId::CrossPerpFundingArb => vec![HistoricalMarketTick {
            timestamp_ms: t0,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Perp,
            buy_bid: dec!(149.98),
            buy_ask: dec!(150.00),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Perp,
            sell_bid: dec!(150.00),
            sell_ask: dec!(150.02),
            funding_rate_bps: dec!(5.0),
            buy_funding_rate_bps: Some(dec!(-4.0)),
            next_funding_time_ms: Some(t0 + 600_000),
            ..Default::default()
        }],
        AlgorithmId::AutoGraphTriangular => vec![
            HistoricalMarketTick {
                timestamp_ms: t0,
                symbol: "BTC/USDT".to_string(),
                buy_exchange: ExchangeId::Binance,
                buy_instrument: InstrumentType::Spot,
                buy_bid: dec!(99990),
                buy_ask: dec!(100000),
                sell_exchange: ExchangeId::Okx,
                sell_instrument: InstrumentType::Spot,
                sell_bid: dec!(99990),
                sell_ask: dec!(100000),
                ..Default::default()
            },
            HistoricalMarketTick {
                timestamp_ms: t0,
                symbol: "ETH/BTC".to_string(),
                buy_exchange: ExchangeId::Binance,
                buy_instrument: InstrumentType::Spot,
                buy_bid: dec!(0.0399),
                buy_ask: dec!(0.0400),
                sell_exchange: ExchangeId::Okx,
                sell_instrument: InstrumentType::Spot,
                sell_bid: dec!(0.0399),
                sell_ask: dec!(0.0400),
                ..Default::default()
            },
            HistoricalMarketTick {
                timestamp_ms: t0,
                symbol: "ETH/USDT".to_string(),
                buy_exchange: ExchangeId::Binance,
                buy_instrument: InstrumentType::Spot,
                buy_bid: dec!(4060),
                buy_ask: dec!(4065),
                sell_exchange: ExchangeId::Okx,
                sell_instrument: InstrumentType::Spot,
                sell_bid: dec!(4060),
                sell_ask: dec!(4065),
                ..Default::default()
            },
        ],
        AlgorithmId::StablecoinBridgeFx => vec![HistoricalMarketTick {
            timestamp_ms: t0,
            symbol: "USDC/USDT".to_string(),
            buy_exchange: ExchangeId::Binance,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(0.9984),
            buy_ask: dec!(0.9985),
            sell_exchange: ExchangeId::Okx,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(1.0005),
            sell_ask: dec!(1.0006),
            buy_bid_qty: dec!(50000),
            buy_ask_qty: dec!(50000),
            sell_bid_qty: dec!(50000),
            sell_ask_qty: dec!(50000),
            ..Default::default()
        }],
        AlgorithmId::DislocationWickSniper => vec![
            HistoricalMarketTick {
                timestamp_ms: t0,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Hotcoin,
                buy_instrument: InstrumentType::Perp,
                buy_bid: dec!(145.40),
                buy_ask: dec!(145.50),
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Perp,
                sell_bid: dec!(150.00),
                sell_ask: dec!(150.05),
                ..Default::default()
            },
            HistoricalMarketTick {
                timestamp_ms: t0,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Perp,
                buy_bid: dec!(149.98),
                buy_ask: dec!(150.04),
                sell_exchange: ExchangeId::Bybit,
                sell_instrument: InstrumentType::Perp,
                sell_bid: dec!(149.99),
                sell_ask: dec!(150.05),
                ..Default::default()
            },
        ],
        AlgorithmId::QuantXsMomentum => {
            let mut ticks = Vec::new();
            for step in 0..16i64 {
                let ts = t0 + step * 60_000;
                let sol = dec!(150.0) + Decimal::from(step) * dec!(0.35);
                let xrp = dec!(2.55) - Decimal::from(step) * dec!(0.008);
                for (sym, px, bq, aq) in [
                    ("SOL/USDT", sol, dec!(900), dec!(100)),
                    ("XRP/USDT", xrp, dec!(300), dec!(2700)),
                    ("ETH/USDT", dec!(3400), dec!(300), dec!(300)),
                    ("ARB/USDT", dec!(1.00), dec!(1000), dec!(1000)),
                ] {
                    ticks.push(HistoricalMarketTick {
                        timestamp_ms: ts,
                        symbol: sym.to_string(),
                        buy_exchange: ExchangeId::Okx,
                        buy_instrument: InstrumentType::Perp,
                        buy_bid: px - dec!(0.01),
                        buy_ask: px + dec!(0.01),
                        sell_exchange: ExchangeId::Binance,
                        sell_instrument: InstrumentType::Perp,
                        sell_bid: px - dec!(0.01),
                        sell_ask: px + dec!(0.01),
                        sell_bid_qty: bq,
                        sell_ask_qty: aq,
                        ..Default::default()
                    });
                }
            }
            ticks
        }
        AlgorithmId::QuantObiReversal => {
            let mut ticks = Vec::new();
            for step in 0..5i64 {
                let ts = t0 + step * 15_000;
                let (px, bq, aq) = if step < 4 {
                    (dec!(150.00), dec!(300), dec!(300))
                } else {
                    (dec!(147.20), dec!(980), dec!(60))
                };
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: px - dec!(0.02),
                    buy_ask: px + dec!(0.02),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: px - dec!(0.02),
                    sell_ask: px + dec!(0.02),
                    sell_bid_qty: bq,
                    sell_ask_qty: aq,
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantVolBreakout | AlgorithmId::QuantMlGbdt => {
            let mut ticks = Vec::new();
            for step in 0..6i64 {
                let ts = t0 + step * 60_000;
                let px = if step < 5 {
                    dec!(150.00) + Decimal::from(step) * dec!(0.10)
                } else {
                    dec!(154.20)
                };
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: px - dec!(0.02),
                    buy_ask: px + dec!(0.02),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: px - dec!(0.02),
                    sell_ask: px + dec!(0.02),
                    sell_bid_qty: dec!(900),
                    sell_ask_qty: dec!(100),
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantHlCascade => {
            let mut ticks = Vec::new();
            for step in 0..6i64 {
                let ts = t0 + step * 15_000;
                let (px, oi, bq, aq) = if step < 5 {
                    (dec!(150.00), dec!(10000), dec!(300), dec!(300))
                } else {
                    (dec!(146.50), dec!(9400), dec!(950), dec!(80))
                };
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Binance,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: px - dec!(0.02),
                    buy_ask: px + dec!(0.02),
                    sell_exchange: ExchangeId::Hyperliquid,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: px - dec!(0.02),
                    sell_ask: px + dec!(0.02),
                    buy_bid_qty: bq,
                    buy_ask_qty: aq,
                    sell_bid_qty: bq,
                    sell_ask_qty: aq,
                    funding_rate_bps: dec!(0.2),
                    open_interest_base: Some(oi),
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantFundingSnapback => {
            let mut ticks = Vec::new();
            for step in 0..5i64 {
                let ts = t0 + step * 5_500;
                let (px, bq, aq) = if step < 4 {
                    (dec!(150.00), dec!(200), dec!(600))
                } else {
                    (dec!(150.90), dec!(960), dec!(80))
                };
                // 8h cycle = 28_800_000 ms; 1 minute since last funding => next_funding_time_ms = ts + 28_740_000
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: px - dec!(0.02),
                    buy_ask: px + dec!(0.02),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: px - dec!(0.02),
                    sell_ask: px + dec!(0.02),
                    sell_bid_qty: bq,
                    sell_ask_qty: aq,
                    funding_rate_bps: dec!(18.0),
                    next_funding_time_ms: Some(ts + 28_740_000),
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantOfiLeadLag => {
            let mut ticks = Vec::new();
            for step in 0..5i64 {
                let ts = t0 + step * 5_500;
                let (bn_px, hl_px, bq, aq) = if step < 4 {
                    (dec!(150.00), dec!(149.85), dec!(200), dec!(600))
                } else {
                    // HL lags ~-32 bps below Binance while Binance order flow surges bullish within anti-chase Z-score bound (|z| <= 2.4)
                    (dec!(150.03), dec!(149.55), dec!(960), dec!(70))
                };
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Hyperliquid,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: hl_px - dec!(0.02),
                    buy_ask: hl_px + dec!(0.02),
                    buy_bid_qty: bq,
                    buy_ask_qty: aq,
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: bn_px - dec!(0.03),
                    sell_ask: bn_px + dec!(0.03),
                    sell_bid_qty: bq,
                    sell_ask_qty: aq,
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantAdaptiveGrid => {
            let mut ticks = Vec::new();
            for step in 0..36i64 {
                let ts = t0 + step * 5_000;
                let (mid, bq, aq) = match step % 12 {
                    0..=2 => (dec!(100.00), dec!(520), dec!(480)),
                    3..=4 => (dec!(100.22), dec!(450), dec!(550)),
                    5 => (dec!(100.02), dec!(500), dec!(500)),
                    6..=7 => (dec!(99.74), dec!(580), dec!(420)),
                    8 => (dec!(99.66), dec!(620), dec!(380)),
                    _ => (dec!(100.08), dec!(500), dec!(500)),
                };
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: mid - dec!(0.02),
                    buy_ask: mid + dec!(0.02),
                    buy_bid_qty: bq,
                    buy_ask_qty: aq,
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: mid - dec!(0.02),
                    sell_ask: mid + dec!(0.02),
                    sell_bid_qty: bq,
                    sell_ask_qty: aq,
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantPairMeanReversion => {
            let mut ticks = Vec::new();
            let op_path = [
                dec!(2.000),
                dec!(2.016),
                dec!(1.992),
                dec!(2.012),
                dec!(1.994),
                dec!(2.018),
                dec!(1.990),
                dec!(2.014),
                dec!(1.996),
                dec!(2.010),
                dec!(1.993),
                dec!(2.012),
                dec!(1.988),
            ];
            let arb_path = [
                dec!(1.000),
                dec!(1.007),
                dec!(0.997),
                dec!(1.005),
                dec!(0.998),
                dec!(1.008),
                dec!(0.996),
                dec!(1.006),
                dec!(0.999),
                dec!(1.004),
                dec!(0.997),
                dec!(1.005),
                dec!(1.008),
            ];
            for (step, (&op_mid, &arb_mid)) in op_path.iter().zip(arb_path.iter()).enumerate() {
                let ts = t0 + (step as i64) * 5_500;
                for (sym, mid) in [("OP/USDT", op_mid), ("ARB/USDT", arb_mid)] {
                    let hs = mid * dec!(0.0002);
                    ticks.push(HistoricalMarketTick {
                        timestamp_ms: ts,
                        symbol: sym.to_string(),
                        buy_exchange: ExchangeId::Okx,
                        buy_instrument: InstrumentType::Perp,
                        buy_bid: mid - hs,
                        buy_ask: mid + hs,
                        buy_bid_qty: dec!(8000),
                        buy_ask_qty: dec!(8000),
                        sell_exchange: ExchangeId::Binance,
                        sell_instrument: InstrumentType::Perp,
                        sell_bid: mid - hs,
                        sell_ask: mid + hs,
                        sell_bid_qty: dec!(8000),
                        sell_ask_qty: dec!(8000),
                        ..Default::default()
                    });
                }
            }
            let rev_ts = t0 + 12 * 5_500 + 30_000;
            for (sym, mid) in [("OP/USDT", dec!(2.014)), ("ARB/USDT", dec!(1.004))] {
                let hs = mid * dec!(0.0002);
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: rev_ts,
                    symbol: sym.to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: mid - hs,
                    buy_ask: mid + hs,
                    buy_bid_qty: dec!(8000),
                    buy_ask_qty: dec!(8000),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: mid - hs,
                    sell_ask: mid + hs,
                    sell_bid_qty: dec!(8000),
                    sell_ask_qty: dec!(8000),
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantBollingerLimitFade => {
            let mut ticks = Vec::new();
            for step in 0..61i64 {
                let ts = t0 + step * 5_500;
                let (mid, bq, aq) = if step < 60 {
                    let m = if step % 2 == 0 {
                        dec!(100.06)
                    } else {
                        dec!(99.94)
                    };
                    (m, dec!(400), dec!(400))
                } else {
                    (dec!(99.48), dec!(1600), dec!(260))
                };
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: mid - dec!(0.02),
                    buy_ask: mid + dec!(0.02),
                    buy_bid_qty: bq,
                    buy_ask_qty: aq,
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: mid - dec!(0.02),
                    sell_ask: mid + dec!(0.02),
                    sell_bid_qty: bq,
                    sell_ask_qty: aq,
                    ..Default::default()
                });
            }
            let sig_ts = t0 + 60 * 5_500;
            for (dt, mid) in [(2_000i64, dec!(99.41)), (30_000i64, dec!(99.92))] {
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: sig_ts + dt,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: mid - dec!(0.02),
                    buy_ask: mid + dec!(0.02),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: mid - dec!(0.02),
                    sell_ask: mid + dec!(0.02),
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantAsMarketMaker => {
            let mut ticks = Vec::new();
            for step in 0..24i64 {
                let ts = t0 + step * 5_000;
                let phase = step % 8;
                let (mid, bq, aq) = match phase {
                    0..=1 => (dec!(100.05), dec!(470), dec!(480)),
                    2 => (dec!(99.98), dec!(510), dec!(440)),
                    3..=4 => (dec!(99.86), dec!(610), dec!(350)),
                    5 => (dec!(99.80), dec!(620), dec!(340)),
                    _ => (dec!(100.06), dec!(460), dec!(490)),
                };
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: mid - dec!(0.02),
                    buy_ask: mid + dec!(0.02),
                    buy_bid_qty: bq,
                    buy_ask_qty: aq,
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: mid - dec!(0.02),
                    sell_ask: mid + dec!(0.02),
                    sell_bid_qty: bq,
                    sell_ask_qty: aq,
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantMtfTrendTrailing => {
            let mut ticks = Vec::new();
            for step in 0..45i64 {
                let ts = t0 + step * 60_000;
                let mid = dec!(150.00) + Decimal::from(step) * dec!(0.16);
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Hyperliquid,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: mid - dec!(0.015),
                    buy_ask: mid + dec!(0.015),
                    buy_bid_qty: dec!(900),
                    buy_ask_qty: dec!(250),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: mid - dec!(0.015),
                    sell_ask: mid + dec!(0.015),
                    sell_bid_qty: dec!(900),
                    sell_ask_qty: dec!(250),
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantOiFundingSqueeze => {
            let mut ticks = Vec::new();
            for step in 0..40i64 {
                let ts = t0 + step * 60_000;
                let mid = dec!(150.00) + Decimal::from(step) * dec!(0.16);
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Hyperliquid,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: mid - dec!(0.015),
                    buy_ask: mid + dec!(0.015),
                    buy_bid_qty: dec!(900),
                    buy_ask_qty: dec!(250),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: mid - dec!(0.015),
                    sell_ask: mid + dec!(0.015),
                    sell_bid_qty: dec!(900),
                    sell_ask_qty: dec!(250),
                    funding_rate_bps: dec!(-4.5),
                    open_interest_base: Some(dec!(10000) + Decimal::from(step) * dec!(35)),
                    hl_oracle_premium_bps: Some(dec!(-9.5)),
                    hl_hourly_funding_bps: Some(dec!(-0.65)),
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantCvdAbsorptionDivergence => {
            let mut ticks = Vec::new();
            // 先温和震荡拉升再回踩低点（1h 非单边瀑布，ER < 0.42），后半段价格微创新低但主动买盘 OFI/十档买墙持续转强吸收
            for step in 0..24i64 {
                let ts = t0 + step * 60_000;
                let mid = if step < 8 {
                    dec!(149.85) + Decimal::from(step) * dec!(0.05)
                } else if step < 16 {
                    dec!(150.25) - Decimal::from(step - 8) * dec!(0.055)
                } else if step == 16 {
                    dec!(149.70)
                } else {
                    dec!(149.70) + Decimal::from(step - 16) * dec!(0.008)
                };
                let (bq, aq) = if step < 16 {
                    (dec!(240), dec!(900))
                } else {
                    (dec!(1400) + Decimal::from(step - 16) * dec!(180), dec!(200))
                };
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Hyperliquid,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: mid - dec!(0.015),
                    buy_ask: mid + dec!(0.015),
                    buy_bid_qty: bq,
                    buy_ask_qty: aq,
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: mid - dec!(0.015),
                    sell_ask: mid + dec!(0.015),
                    sell_bid_qty: bq,
                    sell_ask_qty: aq,
                    ..Default::default()
                });
            }
            let sig_ts = t0 + 23 * 60_000;
            for (dt, mid) in [(5_000i64, dec!(149.65)), (60_000i64, dec!(150.25))] {
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: sig_ts + dt,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Hyperliquid,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: mid - dec!(0.015),
                    buy_ask: mid + dec!(0.015),
                    buy_bid_qty: dec!(1000),
                    buy_ask_qty: dec!(300),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: mid - dec!(0.015),
                    sell_ask: mid + dec!(0.015),
                    sell_bid_qty: dec!(1000),
                    sell_ask_qty: dec!(300),
                    ..Default::default()
                });
            }
            ticks
        }
    }
}

/// 验证 7 (`Section 5.1`): 亚美分币（`PEPE/USDT`、`BONK/USDT`）零 `.round_dp(6)` 截断、`StrategyMarketSpec` 前置步长损耗扣减、现货买腿本币扣费零裸空残差及 `/USDC` 脱锚故障闭合。
#[test]
fn test_sec_5_1_sub_cent_precision_market_specs_spot_base_fee_and_usdc_fail_closed() {
    let detector = SpatialArbitrageStrategy::dynamic();
    let store = MarketStore::new();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.hotcoin.enabled = false;
    cfg.exchanges.hyperliquid.enabled = false;
    cfg.exchanges.binance.taker_fee_bps = dec!(10.0); // 0.10% Spot Buy fee in base asset
    cfg.exchanges.okx.taker_fee_bps = dec!(10.0);
    cfg.strategies.spatial.target_notional_usd = dec!(500);
    cfg.strategies.spatial.min_net_spread_bps = dec!(10.0);
    let now = Utc::now().timestamp_millis();

    // 1. Sub-cent PEPE/USDT (0.00000845 -> 0.00000880) & BONK/USDT (0.000000452 -> 0.000000472) preserve full 8..9 decimal precision!
    store.update_book(mk_book(
        ExchangeId::Okx,
        "PEPE/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.00000844), dec!(200_000_000))],
        vec![(dec!(0.00000845), dec!(200_000_000))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "PEPE/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.00000880), dec!(200_000_000))],
        vec![(dec!(0.00000881), dec!(200_000_000))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Okx,
        "BONK/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.000000451), dec!(3_000_000_000))],
        vec![(dec!(0.000000452), dec!(3_000_000_000))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "BONK/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.000000472), dec!(3_000_000_000))],
        vec![(dec!(0.000000473), dec!(3_000_000_000))],
        now,
    ));

    let pepe_opps = detector.evaluate_algorithm_with_specs(
        AlgorithmId::SpatialTakerTaker,
        &cfg,
        &["PEPE/USDT".to_string(), "BONK/USDT".to_string()],
        &store,
        None,
        None,
        now,
    );
    let pepe = pepe_opps
        .iter()
        .find(|o| o.legs[0].symbol == "PEPE/USDT")
        .expect("PEPE/USDT spatial opportunity must fire with exact sub-cent decimals");
    assert_eq!(pepe.legs[0].expected_price, dec!(0.00000845));
    assert_eq!(pepe.legs[1].expected_price, dec!(0.0000088));
    // Spot Buy fee_in_base_qty conservation: net post-fee Spot Buy base >= Sell leg qty (ZERO naked short residual!)
    let net_acquired_pepe = pepe.legs[0].quantity * (Decimal::ONE - dec!(0.0010));
    assert!(
        net_acquired_pepe >= pepe.legs[1].quantity,
        "Spot Buy post-fee base ({}) must cover hedged Sell leg ({}) with 0 naked short residual",
        net_acquired_pepe,
        pepe.legs[1].quantity
    );

    let bonk = pepe_opps
        .iter()
        .find(|o| o.legs[0].symbol == "BONK/USDT")
        .expect("BONK/USDT 9-dp opportunity must fire without .round_dp(6) collapse");
    assert_eq!(bonk.legs[0].expected_price, dec!(0.000000452));

    // 2. Upfront StrategyMarketSpec tick/lot quantization & rounding-drag rejection
    let mut specs: HashMap<(ExchangeId, String, InstrumentType), StrategyMarketSpec> =
        HashMap::new();
    // Coarse price_tick = 0.000001 on PEPE wipes out the spread via floor/ceil tick drag!
    specs.insert(
        (ExchangeId::Okx, "PEPE/USDT".to_string(), InstrumentType::Spot),
        StrategyMarketSpec::new(dec!(0.000001), dec!(100000), dec!(100000), dec!(10), dec!(1)),
    );
    specs.insert(
        (ExchangeId::Binance, "PEPE/USDT".to_string(), InstrumentType::Spot),
        StrategyMarketSpec::new(dec!(0.000001), dec!(100000), dec!(100000), dec!(10), dec!(1)),
    );
    let drag_blocked = detector.evaluate_algorithm_with_specs(
        AlgorithmId::SpatialTakerTaker,
        &cfg,
        &["PEPE/USDT".to_string()],
        &store,
        None,
        Some(&specs),
        now,
    );
    assert!(
        drag_blocked.is_empty(),
        "Coarse price_tick rounding drag wiping out PEPE spread must block signal upfront"
    );

    // 3. /USDC pair support when peg is healthy (1.0000), and Fail-Closed (0 signals) when USDC/USDT depegs to 0.88!
    store.update_book(mk_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(100_000))],
        vec![(dec!(1.0001), dec!(100_000))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Okx,
        "SOL/USDC",
        InstrumentType::Spot,
        vec![(dec!(149.00), dec!(200))],
        vec![(dec!(149.10), dec!(200))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDC",
        InstrumentType::Spot,
        vec![(dec!(150.10), dec!(200))],
        vec![(dec!(150.20), dec!(200))],
        now,
    ));
    cfg.symbols = vec!["SOL/USDC".to_string()];
    cfg.strategies.spatial.symbols = vec!["SOL/USDC".to_string()];
    let engine = StrategyEngine::new(ConfigManager::new_in_memory(cfg.clone()));
    let healthy_usdc = engine.scan_all_with_specs(&store, None, None, None, now);
    assert!(
        healthy_usdc
            .iter()
            .any(|o| o.legs.iter().all(|l| l.symbol == "SOL/USDC")),
        "StrategyEngine must evaluate /USDC pairs alongside /USDT when USDC peg is healthy"
    );

    // Depeg USDC/USDT to 0.88 -> Fail-Closed!
    store.update_book(mk_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.8795), dec!(100_000))],
        vec![(dec!(0.8805), dec!(100_000))],
        now,
    ));
    let depegged_usdc = engine.scan_all_with_specs(&store, None, None, None, now);
    assert!(
        depegged_usdc.is_empty(),
        "Depegged USDC/USDT (0.88) must trigger strict Fail-Closed across /USDC pairs"
    );
}

/// 验证 8 (`Section 5.2`): `measure_opportunity_current_net_bps_at` 阻断过期盘口、阻断 L2 深度不足，并对单周期资金费诚实计价（禁止 48h 乘子与正升水虚增）。
#[test]
fn test_sec_5_2_pre_dispatch_edge_verifier_staleness_l2_vwap_and_single_interval_funding() {
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();

    let spatial_opp = ArbitrageOpportunity {
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: Some(AlgorithmId::SpatialTakerTaker),
        route_key: "spatial:SOL/USDT:okx:binance".to_string(),
        summary: "Pre-dispatch test".to_string(),
        gross_edge_bps: dec!(40.0),
        estimated_fees_bps: dec!(10.0),
        net_edge_bps: dec!(30.0),
        notional_usd: dec!(1500),
        expected_profit_usd: dec!(4.50),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Okx,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(150.00),
                quantity: dec!(10.0),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Sell,
                expected_price: dec!(150.60),
                quantity: dec!(10.0),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now,
    };

    // 1. Stale LiveWs book (12s old > LiveWs freshness limit) AND stale Simulated book (120s old > Simulated limit) MUST return None!
    let mut stale_live_book = mk_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(149.95), dec!(50))],
        vec![(dec!(150.00), dec!(50))],
        now - 12_000,
    );
    stale_live_book.source = FeedSource::LiveWs;
    store.update_book(stale_live_book);
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(150.60), dec!(50))],
        vec![(dec!(150.65), dec!(50))],
        now,
    ));
    assert_eq!(
        measure_opportunity_current_net_bps_at(&store, &spatial_opp, now),
        None,
        "Stale LiveWs leg book must return None in pre-dispatch edge verification"
    );
    store.update_book(mk_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(149.95), dec!(50))],
        vec![(dec!(150.00), dec!(50))],
        now - 120_000,
    ));
    assert_eq!(
        measure_opportunity_current_net_bps_at(&store, &spatial_opp, now),
        None,
        "Stale Simulated leg book must also return None in pre-dispatch edge verification"
    );

    // 2. Fresh book with insufficient L2 depth (only 2.0 SOL < leg.quantity 10.0 SOL) MUST return None!
    store.update_book(mk_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(149.95), dec!(2.0))],
        vec![(dec!(150.00), dec!(2.0))],
        now,
    ));
    assert_eq!(
        measure_opportunity_current_net_bps_at(&store, &spatial_opp, now),
        None,
        "Insufficient L2 depth to fill leg.quantity must return None instead of BBO price"
    );

    // 3. Multi-level L2 depth (2 SOL @ 150.00 + 8 SOL @ 150.75 => avg 150.60 == sell 150.60 => 0 gross, -10 net!)
    store.update_book(mk_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(149.95), dec!(50))],
        vec![(dec!(150.00), dec!(2.0)), (dec!(150.75), dec!(20.0))],
        now,
    ));
    let l2_net = measure_opportunity_current_net_bps_at(&store, &spatial_opp, now).unwrap();
    assert_eq!(
        l2_net.round_dp(2),
        dec!(-10.00),
        "Full L2 VWAP sweep must reflect deep level slippage (-10 bps), not BBO (+30 bps)"
    );

    // 4. Hyperliquid 1h funding (+2.0 bps/h) with +35 bps positive contango basis & 18 bps round-trip fees:
    //    1-interval funding = +2.0 bps; amortized fee = 18 / 12 = 1.5 bps; contango adds 0 -> +0.50 bps (NEVER 2*24 + 35 - 18 = +65 bps!)
    store.set_funding_interval_hours(ExchangeId::Hyperliquid, "SOL/USDT", 1);
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(149.95), dec!(50))],
        vec![(dec!(150.00), dec!(50))],
        now,
    ));
    store.update_book(mk_book(
        ExchangeId::Hyperliquid,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(150.525), dec!(50))], // +35 bps contango basis!
        vec![(dec!(150.55), dec!(50))],
        now,
    ));
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hyperliquid,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(0.0002), // +2.0 bps per 1h interval
        mark_price: dec!(150.525),
        index_price: dec!(150.00),
        next_funding_time_ms: now + 600_000,
        timestamp_ms: now,
        source: FeedSource::LiveWs,
    });
    let funding_opp = ArbitrageOpportunity {
        id: Uuid::new_v4(),
        strategy: StrategyKind::FundingRate,
        algorithm: Some(AlgorithmId::DerivativesFundingLifecycle),
        route_key: "funding_single:SOL/USDT:binance:hyperliquid".to_string(),
        summary: "HL 1h funding".to_string(),
        gross_edge_bps: dec!(24.0),
        estimated_fees_bps: dec!(18.0),
        net_edge_bps: dec!(6.0),
        notional_usd: dec!(750),
        expected_profit_usd: dec!(0.45),
        annualized_yield_pct: Some(dec!(25.0)),
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(150.00),
                quantity: dec!(5.0),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Hyperliquid,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(150.525),
                quantity: dec!(5.0),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now,
    };
    // Without USDC/USDT hydrated after LiveWs mode is active, Hyperliquid (USDC-settled) MUST Fail-Closed return None!
    assert_eq!(
        measure_opportunity_current_net_bps_at(&store, &funding_opp, now),
        None,
        "Unhydrated USDC/USDT in LiveWs mode must Fail-Closed return None on Hyperliquid funding"
    );
    let mut live_usdc_peg = mk_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(100_000))],
        vec![(dec!(1.0001), dec!(100_000))],
        now,
    );
    live_usdc_peg.source = FeedSource::LiveWs;
    store.update_book(live_usdc_peg);

    let single_interval_net =
        measure_opportunity_current_net_bps_at(&store, &funding_opp, now).unwrap();
    assert_eq!(
        single_interval_net.round_dp(2),
        dec!(0.50),
        "1h funding must be valued over 1 interval (+2.0 - 18/12 = +0.50 bps), never multiplied by 24/48h or inflated by +35 bps contango"
    );
}

/// 验证 9 (`Section 5.3` & `5.4`): 三角套利废除促销 `0 bps` 覆写与第 2/3 跳 `1.0025` 冻结垫、回测零污染实盘 Z-score、做市禁入宽点差内部、模拟资金费结算窗口同源与负费率反转退场、以及量化薄盘口熔断与 `BTC/USDT` 增量预热。
#[test]
fn test_sec_5_3_and_5_4_triangular_fees_isolated_zscore_maker_spread_funding_flip_and_quant_guards() {
    let now = Utc::now().timestamp_millis();

    // 1. Triangular: Binance FDUSD cycle (+15 bps gross) with configured 10 bps/leg fee (30 bps total) MUST NOT fire (no 0 bps promo override!),
    //    and when gross is +60 bps, hop 1 & hop 2 Buy spend * 1.0025 <= prior hop net acquired!
    let tri_store = MarketStore::new();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.okx.enabled = false;
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.hotcoin.enabled = false;
    cfg.exchanges.hyperliquid.enabled = false;
    cfg.exchanges.binance.taker_fee_bps = dec!(10.0);
    let syms = vec![
        "FDUSD/USDT".to_string(),
        "BTC/FDUSD".to_string(),
        "BTC/USDT".to_string(),
    ];
    cfg.strategies.triangular.cycles =
        discover_cycles_from_symbols(&syms, &["USDT", "FDUSD"]);
    cfg.strategies.triangular.target_notional_usd = dec!(1000);
    cfg.strategies.triangular.min_net_profit_bps = dec!(2.0);

    // +15 bps gross cycle: 1 / 1.0000 / 100000 * 100150 = 1.0015 (+15 bps < 30 bps configured fees)
    tri_store.update_book(mk_book(
        ExchangeId::Binance,
        "FDUSD/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(50_000))],
        vec![(dec!(1.0000), dec!(50_000))],
        now,
    ));
    tri_store.update_book(mk_book(
        ExchangeId::Binance,
        "BTC/FDUSD",
        InstrumentType::Spot,
        vec![(dec!(99_990), dec!(5))],
        vec![(dec!(100_000), dec!(5))],
        now,
    ));
    tri_store.update_book(mk_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(100_150), dec!(5))],
        vec![(dec!(100_160), dec!(5))],
        now,
    ));
    let promo_blocked = TriangularArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.triangular,
        &tri_store,
        &cfg.exchanges,
        now,
    );
    assert!(
        promo_blocked.is_empty(),
        "Configured 10 bps/leg fee must apply to FDUSD/USDT (no hardcoded 0 bps promotional fee override)"
    );

    // Raise BTC/USDT bid to 100_800 (+80 bps gross > 30 bps fees) and check hop 1 IOC +25 bps freeze cushion!
    tri_store.update_book(mk_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(100_800), dec!(5))],
        vec![(dec!(100_810), dec!(5))],
        now,
    ));
    let tri_opps = TriangularArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.triangular,
        &tri_store,
        &cfg.exchanges,
        now,
    );
    let tri = tri_opps
        .iter()
        .find(|o| {
            o.legs.len() == 3
                && o.legs[0].symbol == "FDUSD/USDT"
                && o.legs[0].side == Side::Buy
                && o.legs[1].side == Side::Buy
        })
        .expect("Profitable 3-leg cycle must fire when gross clears full configured 30 bps fees");
    let hop0_net_fdusd = tri.legs[0].quantity * (Decimal::ONE - dec!(0.0010));
    let hop1_frozen_fdusd = tri.legs[1].quantity * tri.legs[1].expected_price * dec!(1.0025);
    assert!(
        hop1_frozen_fdusd <= hop0_net_fdusd,
        "Hop 1 Buy quantity * limit_price * 1.0025 IOC freeze ({}) must never exceed 100% of Hop 0 net acquired asset ({})",
        hop1_frozen_fdusd,
        hop0_net_fdusd
    );

    // 2. Instance-owned Z-score windows: running BacktestAndDecayLab MUST NOT wipe live StrategyEngine spread history!
    let live_engine = StrategyEngine::new(ConfigManager::new_in_memory(cfg.clone()));
    live_engine.seed_perp_spread_history(
        ExchangeId::Okx,
        ExchangeId::Binance,
        "SOL/USDT",
        &vec![dec!(1.5); 16],
        now - 60_000,
    );
    assert_eq!(live_engine.spatial_detector().tracked_spread_pairs_len(), 1);
    let lab = BacktestAndDecayLab::new();
    let _ = lab.run_historical_tick_replay(
        BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: "spatial_taker_taker".to_string(),
            initial_capital_usd: dec!(50_000),
            order_notional_usd: dec!(500),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 10,
            fee_bps_per_leg: dec!(4),
            ticks_count: 5,
        },
        &build_targeted_tape_for_algorithm(AlgorithmId::SpatialTakerTaker),
    );
    assert_eq!(
        live_engine.spatial_detector().tracked_spread_pairs_len(),
        1,
        "Backtest replay must NEVER clear or mutate a live StrategyEngine's Z-score spread windows"
    );

    // 3. SpatialMakerTaker: forbid placing passive Maker orders when anchor price sits inside follower's wide bid-ask spread!
    let maker_store = MarketStore::new();
    let mut maker_cfg = SystemConfig::paper_sandbox_default();
    maker_cfg.exchanges.okx.enabled = false;
    maker_cfg.exchanges.bybit.enabled = false;
    maker_cfg.exchanges.astralx.enabled = false;
    maker_cfg.exchanges.hyperliquid.enabled = false;
    maker_cfg.exchanges.hotcoin.enabled = true;
    maker_cfg.exchanges.binance.enabled = true;
    maker_cfg.exchanges.hotcoin.maker_fee_bps = dec!(0.0);
    maker_cfg.exchanges.binance.perp_taker_fee_bps = dec!(1.0);
    maker_cfg.strategies.spatial.min_net_spread_bps = dec!(1.0);
    // Hotcoin wide spread: [99.80, 100.00] (20 bps); Binance anchor sits INSIDE at [99.96, 99.98]!
    maker_store.update_book(mk_book(
        ExchangeId::Hotcoin,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(99.80), dec!(200))],
        vec![(dec!(100.00), dec!(200))],
        now,
    ));
    maker_store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(99.96), dec!(200))],
        vec![(dec!(99.98), dec!(200))],
        now,
    ));
    let inside_spread_opps = SpatialArbitrageStrategy::dynamic().evaluate_algorithm_with_specs(
        AlgorithmId::SpatialMakerTaker,
        &maker_cfg,
        &["SOL/USDT".to_string()],
        &maker_store,
        None,
        None,
        now,
    );
    assert!(
        inside_spread_opps.is_empty(),
        "SpatialMakerTaker must forbid passive quotes when primary anchor sits inside follower's wide spread"
    );

    // 4. FundingRate: Simulated tick outside 25m settlement window is rejected (Sim-Live parity), and negative flip emits reduce_only exit!
    let fund_store = MarketStore::new();
    fund_store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(149.98), dec!(100))],
        vec![(dec!(150.00), dec!(100))],
        now,
    ));
    fund_store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(150.00), dec!(100))],
        vec![(dec!(150.02), dec!(100))],
        now,
    ));
    fund_store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(0.0012), // +12 bps
        mark_price: dec!(150.00),
        index_price: dec!(150.00),
        next_funding_time_ms: now + 7_200_000, // 2 hours away (> 25m window) with FeedSource::Simulated!
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    let sim_outside_window = FundingRateStrategy::evaluate_for_algorithm(
        AlgorithmId::DerivativesFundingLifecycle,
        &cfg.strategies.funding,
        &["SOL/USDT".to_string()],
        &fund_store,
        &cfg.exchanges,
        now,
    );
    assert!(
        sim_outside_window.is_empty(),
        "FeedSource::Simulated must obey the exact same settlement-window gate as LiveWs"
    );

    // Flip funding negative (-4.0 bps) on an open Spot-Long + Perp-Short hedge -> must emit reduce_only unwind!
    fund_store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(-0.0004), // -4.0 bps negative flip!
        mark_price: dec!(150.00),
        index_price: dec!(150.00),
        next_funding_time_ms: now + 600_000,
        timestamp_ms: now,
        source: FeedSource::LiveWs,
    });
    let flip_exits = FundingRateStrategy::detect_negative_funding_flip_exits(
        &[OpenFundingHedgeView {
            symbol: "SOL/USDT".to_string(),
            long_exchange: ExchangeId::Binance,
            long_instrument: InstrumentType::Spot,
            short_exchange: ExchangeId::Binance,
            short_instrument: InstrumentType::Perp,
            matched_base_qty: dec!(4.0),
        }],
        &fund_store,
        None,
        now,
    );
    assert_eq!(flip_exits.len(), 1);
    assert!(
        flip_exits[0]
            .legs
            .iter()
            .any(|l| l.instrument == InstrumentType::Perp && l.reduce_only),
        "Perp unwind leg on negative funding flip must carry reduce_only: true"
    );

    // 5. Quant: thin-book Fail-Closed (no BBO fallback), ret_15m_bps == 0.0 at 20s warmup, and BTC/USDT tracked under incremental dirty batch!
    let q_store = MarketStore::new();
    let mut tracker = RollingFeatureTracker::default();
    for step in 0..5i64 {
        let ts = now - 30_000 + step * 5_000; // Only 20s span!
        let btc_px = dec!(100_000) + Decimal::from(step) * dec!(250);
        q_store.update_book(mk_book(
            ExchangeId::Binance,
            "BTC/USDT",
            InstrumentType::Perp,
            vec![(btc_px - dec!(1), dec!(10))],
            vec![(btc_px + dec!(1), dec!(10))],
            ts,
        ));
        q_store.update_book(mk_book(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(dec!(148.0), dec!(0.1))], // Thin book: only $14.8 depth (< $250 order notional)!
            vec![(dec!(148.1), dec!(0.1))],
            ts,
        ));
        // Incremental dirty subset ONLY passes ["SOL/USDT"], omitting "BTC/USDT"!
        let snaps =
            tracker.sample_universe(&["SOL/USDT".to_string()], &q_store, &cfg.exchanges, ts);
        let sol_snap = snaps.iter().find(|s| s.symbol == "SOL/USDT").unwrap();
        assert_eq!(
            sol_snap.ret_15m_bps, 0.0,
            "20s warmup span must return 0.0 for ret_15m_bps, never 20s return masquerading as 15m"
        );
        if step == 4 {
            // At 20s, ret_1m_bps is also strictly 0.0 (needs >= 50s); advance once at +60s to confirm BTC lead return tracked!
            let ts_1m = now - 30_000 + 60_000;
            q_store.update_book(mk_book(
                ExchangeId::Binance,
                "BTC/USDT",
                InstrumentType::Perp,
                vec![(dec!(101_500), dec!(10))],
                vec![(dec!(101_502), dec!(10))],
                ts_1m,
            ));
            q_store.update_book(mk_book(
                ExchangeId::Binance,
                "SOL/USDT",
                InstrumentType::Perp,
                vec![(dec!(145.0), dec!(0.1))],
                vec![(dec!(145.1), dec!(0.1))],
                ts_1m,
            ));
            let snaps_1m = tracker.sample_universe(
                &["SOL/USDT".to_string()],
                &q_store,
                &cfg.exchanges,
                ts_1m,
            );
            let sol_1m = snaps_1m.iter().find(|s| s.symbol == "SOL/USDT").unwrap();
            assert!(
                sol_1m.btc_lead_ret_1m_bps > 100.0,
                "BTC/USDT 1m lead return must update even when dirty_symbols only passed SOL/USDT: got {}",
                sol_1m.btc_lead_ret_1m_bps
            );
        }
    }
    let thin_q_engine = QuantAlphaEngine::new();
    for step in 0..6i64 {
        let ts = now + step * 5_500;
        let px = if step < 5 { dec!(150.0) } else { dec!(148.0) };
        q_store.update_book(mk_book(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(px - dec!(0.02), dec!(0.20))], // Only $30 depth (< $250 notional)!
            vec![(px + dec!(0.02), dec!(0.20))],
            ts,
        ));
        let sigs = thin_q_engine.evaluate_for_algorithm(
            AlgorithmId::QuantObiReversal,
            &["SOL/USDT".to_string()],
            &q_store,
            &cfg.exchanges,
            ts,
        );
        assert!(
            sigs.is_empty(),
            "Thin L2 book ($30 < $250 notional) must Fail-Closed emit 0 quant signals"
        );
    }
}

/// 验证 10 (`Section 5.5`): 特征湖启动零误删历史 Parquet、同 `(primary_exchange, symbol)` 严格对齐（零 `0.1/0.2/0.5` 未来插值）、Maker 严格击穿标签、Hyperliquid 4 列链上特征 33 维无损往返、以及外部未验证 GBDT 权重拦截。
#[test]
fn test_sec_5_5_feature_lake_causal_labels_hl_33_features_and_gbdt_import_gate() {
    let pq_dir = std::env::temp_dir().join(format!("lake_sec55_{}", Uuid::new_v4()));
    fs::create_dir_all(&pq_dir).unwrap();

    // 1. Seed a historical Parquet file dated 2020-01-01 with non-zero Hyperliquid cols 38..=41;
    //    starting QuantFeatureCollector & flushing MUST NOT delete it against wall-clock Utc::now()!
    let mut cursor = ActiveParquetDayCursor::default();
    let hist_row = LabeledFeatureRow {
        timestamp_ms: 1_577_836_800_000,
        symbol: "ETH/USDT".to_string(),
        primary_exchange: "hyperliquid".to_string(),
        mid_price_usd: 2500.0,
        hl_oi_change_1m_pct: 1.25,
        hl_oi_change_5m_pct: -3.75,
        hl_oracle_premium_bps: -6.50,
        hl_hourly_funding_bps: 2.25,
        hl_impact_spread_bps: 4.80,
        net_long_15m_bps: 12.0,
        net_short_15m_bps: -18.0,
        ..Default::default()
    };
    let old_file =
        append_rows_to_daily_parquet(&pq_dir, "2020-01-01", 1, &mut cursor, &[hist_row]).unwrap();
    assert!(old_file.exists());

    let collector = QuantFeatureCollector::new_with_options(pq_dir.clone(), true, 14, 16, 900_000);
    let _ = collector.flush_sync().unwrap();
    assert!(
        old_file.exists(),
        "Startup and flush_sync must NEVER delete historical Parquet files against wall-clock Utc::now()"
    );

    // Verify all 4 Hyperliquid cols (38..=41) round-trip into 33-feature CompactTrainingSample (indices 29..=32)!
    let compact = read_parquet_compact_samples(&pq_dir).unwrap();
    assert_eq!(compact.len(), 1);
    assert_eq!(ML_FEATURE_COUNT, 33);
    assert!((compact[0].features[29] - (-3.75)).abs() < 1e-4);
    assert!((compact[0].features[30] - (-6.50)).abs() < 1e-4);
    assert!((compact[0].features[31] - 2.25).abs() < 1e-4);
    assert!((compact[0].features[32] - 4.80).abs() < 1e-4);

    // 2. Missing intermediate 30s/1m/5m horizons OR switching primary_exchange mid-window MUST drop row (ZERO 0.1/0.2/0.5 interpolation!)
    let mk_s = |ex: ExchangeId, ts: i64, bid: f64, ask: f64| SymbolFeatureSnapshot {
        timestamp_ms: ts,
        symbol: "SOL/USDT".to_string(),
        primary_exchange: ex,
        quote_to_usdt_fx: 1.0,
        best_bid: bid,
        best_ask: ask,
        mid_price_usd: ((bid + ask) * 0.5) as f32,
        perp_taker_fee_bps: 4.0,
        spread_bps: 1.3,
        obi_top1: 0.0,
        obi_top5: 0.0,
        obi_top10: 0.0,
        book_pressure_bps: 0.0,
        depth_top5_usd_log: 10.0,
        ret_15s_bps: 0.0,
        ret_1m_bps: 0.0,
        ret_5m_bps: 0.0,
        ret_15m_bps: 0.0,
        realized_vol_5m_bps: 5.0,
        zscore_5m: 0.0,
        xs_momentum_rank: 0.5,
        lead_lag_div_bps: 0.0,
        spot_perp_basis_bps: 0.0,
        funding_rate_bps: 0.0,
        cross_funding_spread_bps: 0.0,
        hl_oi_change_1m_pct: 0.0,
        hl_oi_change_5m_pct: 0.0,
        hl_oracle_premium_bps: 0.0,
        hl_hourly_funding_bps: 0.0,
        hl_impact_spread_bps: 0.0,
        ofi_top1_norm: 0.0,
        ofi_top5_norm: 0.0,
        vamp_pressure_bps: 0.0,
        book_slope_asymmetry: 0.0,
        depth_top10_usd_log: 11.0,
        quote_intensity_log: 1.0,
        hl_vs_binance_basis_bps: 0.0,
        hl_vs_binance_zscore: 0.0,
        btc_lead_ret_1m_bps: 0.0,
        minutes_to_next_funding: 30.0,
        minutes_since_last_funding: 30.0,
        prev_high_15m: ask,
        prev_low_15m: bid,
        consensus_venues: 2,
        bars_count: 185,
    };
    let t0 = 1_577_840_000_000i64;
    // Jump straight from t0 to t0 + 905_000 (missing 30s/1m/5m!) -> MUST emit 0 new rows (total remains 1 from 2020-01-01 seed)!
    collector.ingest_snapshots(&[mk_s(ExchangeId::Binance, t0, 100.00, 100.02)], t0);
    collector.ingest_snapshots(
        &[mk_s(ExchangeId::Binance, t0 + 905_000, 101.00, 101.02)],
        t0 + 905_000,
    );
    assert_eq!(
        collector.flush_sync().unwrap(),
        1,
        "Missing 30s/1m/5m horizons must skip observation instead of interpolating 0.1/0.2/0.5 * fwd_ret_15m"
    );

    // Switch primary_exchange mid-window (Binance -> Okx) -> MUST purge stale Binance entry and emit 0 new rows (total remains 1)!
    let t1 = t0 + 2_000_000;
    collector.ingest_snapshots(&[mk_s(ExchangeId::Binance, t1, 100.00, 100.02)], t1);
    for &dt in &[31_000i64, 61_000, 301_000, 901_000] {
        collector.ingest_snapshots(&[mk_s(ExchangeId::Okx, t1 + dt, 100.50, 100.52)], t1 + dt);
    }
    assert_eq!(
        collector.flush_sync().unwrap(),
        1,
        "Primary exchange switch must invalidate pending horizon labels to prevent cross-venue price jump corruption"
    );

    // Maker label strict trade-through: future_ask == entry_bid (100.00 == 100.00, touch only) -> maker_net_long_5m_bps == 0.0!
    let t2 = t1 + 2_000_000;
    collector.ingest_snapshots(&[mk_s(ExchangeId::Binance, t2, 100.00, 100.02)], t2);
    collector.ingest_snapshots(
        &[mk_s(ExchangeId::Binance, t2 + 31_000, 99.98, 100.00)], // ask == 100.00 (touch, NOT < 100.00!)
        t2 + 31_000,
    );
    for &dt in &[61_000i64, 301_000, 901_000] {
        collector.ingest_snapshots(
            &[mk_s(ExchangeId::Binance, t2 + dt, 100.80, 100.82)],
            t2 + dt,
        );
    }
    assert_eq!(collector.flush_sync().unwrap(), 2);
    let all_rows = read_parquet_historical_snapshots(&pq_dir).unwrap();
    let touch_row = all_rows.iter().find(|r| r.timestamp_ms == t2).unwrap();
    assert_eq!(
        touch_row.maker_net_long_5m_bps, 0.0,
        "Touch without strict trade-through (future_ask == entry_bid) must yield 0.0 passive maker fill label"
    );

    // 3. Unverified external JSON GBDT weights (low t-stat or negative OOS edge) MUST be rejected!
    let empty_model_dir = std::env::temp_dir().join(format!("gbdt_imp_{}", Uuid::new_v4()));
    let trainer =
        QuantAutoTrainer::new_with_options(empty_model_dir.clone(), true, 100, 5_000, 900_000);
    let unverified_model = GbdtModel {
        generation: 9,
        trained_at_ms: 1_780_000_000_000,
        learning_rate: 0.1,
        entry_threshold_bps: 5.0,
        base_long_bps: 8.0,
        base_short_bps: 0.0,
        long_trees: vec![FlatGbdtTree {
            nodes: vec![GbdtNode {
                feature_idx: -1,
                threshold: 0.0,
                left_child: 0,
                right_child: 0,
                leaf_value: 5.0,
            }],
        }],
        short_trees: Vec::new(),
        oos_win_rate_pct: 55.0,
        oos_avg_net_bps: 2.0,
        oos_ic: 0.04,
        oos_signals: 10,
        oos_t_stat: 0.45, // < MIN_OOS_T_STAT (1.65) -> statistically insignificant!
        top_features: Vec::new(),
    };
    assert!(
        trainer
            .import_external_gbdt_json(&unverified_model.to_json_string().unwrap())
            .is_err(),
        "External JSON model failing OOS t-stat threshold must be rejected"
    );

    let _ = fs::remove_dir_all(&pq_dir);
    let _ = fs::remove_dir_all(&empty_model_dir);
}

/// 验证 11 (`Section 5.6`): 零自欺回测器 —— 薄延迟盘口零 BBO 回退、静止盘口零被动 Maker 成交、三角套利逆向滑点符号单调递减、资金费离散结算边界（15s 持仓零计息 vs 跨结算点 1x 计息）及 Parquet 严格尾部 20% OOS 切片（前 80% 训练集零泄漏）。
#[test]
fn test_sec_5_6_zero_optimism_backtester_no_bbo_fallback_strict_maker_triangular_slippage_discrete_funding_and_oos_slice() {
    let lab = BacktestAndDecayLab::new();

    // 1. Thin delayed L2 book on IOC legs MUST NOT fall back to Some(best_ask)/Some(best_bid)!
    //    Signal fires at t=1000 ($1000 notional @ ~$100 = ~10 SOL). At delayed frame t=1040 (50ms latency),
    //    both books only have 0.5 SOL (< 10 SOL) -> BOTH IOC legs return None -> 0 executed trades, 1 missed!
    let thin_delayed_tape = vec![
        HistoricalMarketTick {
            timestamp_ms: 1_000,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(99.45),
            buy_ask: dec!(99.50),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(100.10),
            sell_ask: dec!(100.15),
            buy_ask_qty: dec!(100),
            sell_bid_qty: dec!(100),
            ..Default::default()
        },
        HistoricalMarketTick {
            timestamp_ms: 1_040,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(99.45),
            buy_ask: dec!(99.50), // Price still looks great, bit depth vanished to 0.5 SOL!
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(100.10),
            sell_ask: dec!(100.15),
            buy_ask_qty: dec!(0.5),
            sell_bid_qty: dec!(0.5),
            ..Default::default()
        },
    ];
    let thin_rep = lab.run_historical_tick_replay(
        BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: "spatial_taker_taker".to_string(),
            initial_capital_usd: dec!(50_000),
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 50,
            fee_bps_per_leg: dec!(4),
            ticks_count: 10,
        },
        &thin_delayed_tape,
    );
    assert_eq!(thin_rep.total_signals, 1);
    assert_eq!(
        thin_rep.executed_trades, 0,
        "Delayed book with insufficient L2 depth must return None, never falling back to best_ask/best_bid"
    );
    assert_eq!(thin_rep.missed_by_latency_decay, 1);

    // 2. Static unmoved book MUST produce ZERO passive Maker fills!
    let static_maker_tape: Vec<HistoricalMarketTick> = (0..4i64)
        .map(|i| HistoricalMarketTick {
            timestamp_ms: 10_000 + i * 1_000,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Hotcoin,
            buy_instrument: InstrumentType::Perp,
            buy_bid: dec!(149.50),
            buy_ask: dec!(149.55), // Never crosses below 149.50!
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Perp,
            sell_bid: dec!(150.10), // Never crosses above 150.15!
            sell_ask: dec!(150.15),
            ..Default::default()
        })
        .collect();
    let static_maker_rep = lab.run_historical_tick_replay(
        BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: "spatial_maker_taker".to_string(),
            initial_capital_usd: dec!(50_000),
            order_notional_usd: dec!(500),
            min_net_spread_bps: dec!(2),
            network_latency_ms: 10,
            fee_bps_per_leg: dec!(2),
            ticks_count: 10,
        },
        &static_maker_tape,
    );
    assert!(static_maker_rep.total_signals > 0);
    assert_eq!(
        static_maker_rep.executed_trades, 0,
        "Unmoved static book must yield 0 passive Maker fills without strict trade-through"
    );

    // 3. 3-leg Triangular slippage sign: adverse +15 bps delayed ask rise on ETH/BTC (within +25 bps IOC cushion)
    //    MUST strictly REDUCE realized net_pnl_usd compared to 0-slippage execution!
    let base_tri_frame = |ts: i64, eth_btc_ask: Decimal| {
        vec![
            HistoricalMarketTick {
                timestamp_ms: ts,
                symbol: "BTC/USDT".to_string(),
                buy_exchange: ExchangeId::Binance,
                buy_instrument: InstrumentType::Spot,
                buy_bid: dec!(99_990),
                buy_ask: dec!(100_000),
                sell_exchange: ExchangeId::Okx,
                sell_instrument: InstrumentType::Spot,
                sell_bid: dec!(99_990),
                sell_ask: dec!(100_000),
                ..Default::default()
            },
            HistoricalMarketTick {
                timestamp_ms: ts,
                symbol: "ETH/BTC".to_string(),
                buy_exchange: ExchangeId::Binance,
                buy_instrument: InstrumentType::Spot,
                buy_bid: dec!(0.0399),
                buy_ask: eth_btc_ask,
                sell_exchange: ExchangeId::Okx,
                sell_instrument: InstrumentType::Spot,
                sell_bid: dec!(0.0399),
                sell_ask: eth_btc_ask,
                ..Default::default()
            },
            HistoricalMarketTick {
                timestamp_ms: ts,
                symbol: "ETH/USDT".to_string(),
                buy_exchange: ExchangeId::Binance,
                buy_instrument: InstrumentType::Spot,
                buy_bid: dec!(4_060),
                buy_ask: dec!(4_065),
                sell_exchange: ExchangeId::Okx,
                sell_instrument: InstrumentType::Spot,
                sell_bid: dec!(4_060),
                sell_ask: dec!(4_065),
                ..Default::default()
            },
        ]
    };
    let mut no_slip_tape = base_tri_frame(50_000, dec!(0.04000));
    no_slip_tape.extend(base_tri_frame(50_040, dec!(0.04000)));
    let mut adverse_slip_tape = base_tri_frame(50_000, dec!(0.04000));
    adverse_slip_tape.extend(base_tri_frame(50_040, dec!(0.04006))); // +15 bps worse ask on hop 1!

    let tri_req = BacktestRequest {
        symbol: "BTC/USDT".to_string(),
        archetype: "auto_graph_triangular".to_string(),
        initial_capital_usd: dec!(50_000),
        order_notional_usd: dec!(1_000),
        min_net_spread_bps: dec!(2),
        network_latency_ms: 50,
        fee_bps_per_leg: dec!(2),
        ticks_count: 20,
    };
    let no_slip_rep = lab.run_historical_tick_replay(tri_req.clone(), &no_slip_tape);
    let adverse_rep = lab.run_historical_tick_replay(tri_req, &adverse_slip_tape);
    assert_eq!(no_slip_rep.executed_trades, 1);
    assert_eq!(adverse_rep.executed_trades, 1);
    assert!(
        adverse_rep.net_pnl_usd < no_slip_rep.net_pnl_usd,
        "Adverse delayed Buy price on triangular hop 1 must strictly reduce net_pnl_usd: adverse={} vs no_slip={}",
        adverse_rep.net_pnl_usd,
        no_slip_rep.net_pnl_usd
    );

    // 4. Discrete funding settlement timestamps:
    //    (a) 15s hold NOT crossing next_funding_time_ms (+10m) accrues $0.00 funding (only normal price markout)!
    //    (b) Hold crossing next_funding_time_ms (+10m -> +11m) accrues exact 1x discrete funding settlement (+20 bps = +$2.00)!
    let t_fund = 1_780_500_000_000i64;
    let mk_fund_tick = |ts: i64, rate_bps: Decimal, nft: i64| HistoricalMarketTick {
        timestamp_ms: ts,
        symbol: "SOL/USDT".to_string(),
        buy_exchange: ExchangeId::Binance,
        buy_instrument: InstrumentType::Spot,
        buy_bid: dec!(150.00),
        buy_ask: dec!(150.01),
        sell_exchange: ExchangeId::Binance,
        sell_instrument: InstrumentType::Perp,
        sell_bid: dec!(150.01),
        sell_ask: dec!(150.02),
        funding_rate_bps: rate_bps,
        next_funding_time_ms: Some(nft),
        ..Default::default()
    };
    let fund_req = BacktestRequest {
        symbol: "SOL/USDT".to_string(),
        archetype: "derivatives_funding_lifecycle".to_string(),
        initial_capital_usd: dec!(50_000),
        order_notional_usd: dec!(1_000),
        min_net_spread_bps: dec!(1),
        network_latency_ms: 0,
        fee_bps_per_leg: dec!(1),
        ticks_count: 10,
    };
    let uncrossed_fund_rep = lab.run_historical_tick_replay(
        fund_req.clone(),
        &[
            mk_fund_tick(t_fund, dec!(20.0), t_fund + 600_000),
            mk_fund_tick(t_fund + 15_000, Decimal::ZERO, t_fund + 600_000),
        ],
    );
    assert_eq!(uncrossed_fund_rep.executed_trades, 1);
    // Buy Spot @ 150.01 -> exit @ 150.00 (-$0.07), Short Perp @ 150.01 -> exit @ 150.02 (-$0.07) => price markout ~ -$0.13, funding == $0.00!
    assert!(
        uncrossed_fund_rep.gross_pnl_usd <= Decimal::ZERO,
        "15s hold that does NOT cross next_funding_time_ms must accrue $0.00 funding: got gross={}",
        uncrossed_fund_rep.gross_pnl_usd
    );

    let crossed_fund_rep = lab.run_historical_tick_replay(
        fund_req,
        &[
            mk_fund_tick(t_fund, dec!(20.0), t_fund + 600_000),
            mk_fund_tick(t_fund + 595_000, dec!(20.0), t_fund + 600_000),
            mk_fund_tick(t_fund + 660_000, Decimal::ZERO, t_fund + 600_000 + 28_800_000),
        ],
    );
    assert_eq!(crossed_fund_rep.executed_trades, 1);
    let discrete_funding_delta = crossed_fund_rep.gross_pnl_usd - uncrossed_fund_rep.gross_pnl_usd;
    assert!(
        (discrete_funding_delta - dec!(2.00)).abs() <= dec!(0.03),
        "Crossing 1 discrete 8h settlement boundary at +20 bps on $1,000 must accrue exact +$2.00 funding delta: got {}",
        discrete_funding_delta
    );

    // 5. Strict tail-20% held-out OOS Parquet replay:
    //    Write 100 rows spanning 100 minutes (1 min/row):
    //    - Rows 0..80 (Train + Val) AND Rows 80..95 (15m Embargo zone!) have HUGE +45 bps arbitrage spreads!
    //    - Rows 95..100 (Post-embargo held-out OOS window) have flat 0 bps spreads!
    //    run_parquet_replay_backtest MUST report 0 signals and 0 trades (ZERO in-sample or embargo leakage)!
    let oos_pq_dir = std::env::temp_dir().join(format!("bt_oos_only_{}", Uuid::new_v4()));
    fs::create_dir_all(&oos_pq_dir).unwrap();
    let mut cursor = ActiveParquetDayCursor::default();
    let mut oos_test_rows = Vec::with_capacity(100);
    for i in 0..100usize {
        let leaked_zone = i < 95; // First 80% Train+Val (0..80) + 15m Embargo (80..95 @ 60s/step = 900_000ms)
        oos_test_rows.push(LabeledFeatureRow {
            timestamp_ms: 1_781_000_000_000 + (i as i64) * 60_000,
            symbol: "SOL/USDT".to_string(),
            primary_exchange: "binance".to_string(),
            mid_price_usd: 150.0,
            spread_bps: 1.0,
            lead_lag_div_bps: if leaked_zone { 45.0 } else { 0.0 },
            ..Default::default()
        });
    }
    let _ = append_rows_to_daily_parquet(&oos_pq_dir, "2026-12-15", 1, &mut cursor, &oos_test_rows)
        .unwrap();
    let oos_rep = lab.run_parquet_replay_backtest(
        BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: "spatial_taker_taker".to_string(),
            initial_capital_usd: dec!(50_000),
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 10,
            fee_bps_per_leg: dec!(4),
            ticks_count: 10_000,
        },
        &oos_pq_dir,
    );
    assert_eq!(
        oos_rep.ticks_replayed, 5,
        "100 rows @ 1m/row must purge 80 Train+Val rows + 15 embargo rows, replaying strictly 5 held-out OOS rows"
    );
    assert_eq!(
        oos_rep.total_signals, 0,
        "In-sample (0..80) and 15m embargo (80..95) signals must NEVER leak into Parquet replay backtest"
    );
    assert_eq!(oos_rep.executed_trades, 0);
    let _ = fs::remove_dir_all(&oos_pq_dir);
}
