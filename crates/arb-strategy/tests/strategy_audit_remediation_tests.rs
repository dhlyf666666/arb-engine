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
    MarketSpecProvider, StrategyMarketSpec, StrategyPluginEvalContext, StrategyPluginRegistry,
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

/// 集成测试通用合法交易规格提供器：满足严格 `spot_spec` / `MarketSpecProvider` 四要素正数校验。
struct TestDefaultSpecProvider;

impl MarketSpecProvider for TestDefaultSpecProvider {
    fn market_spec(
        &self,
        _exchange: ExchangeId,
        symbol: &str,
        _instrument: InstrumentType,
    ) -> Option<StrategyMarketSpec> {
        let upper = symbol.to_ascii_uppercase();
        if upper == "ETH/BTC" {
            Some(StrategyMarketSpec::new(
                dec!(0.00001),
                dec!(0.000001),
                dec!(0.000001),
                dec!(5.0),
                Decimal::ONE,
            ))
        } else if upper == "SOL/ETH" {
            Some(StrategyMarketSpec::new(
                dec!(0.0001),
                dec!(0.01),
                dec!(0.01),
                dec!(5.0),
                Decimal::ONE,
            ))
        } else if upper == "SOL/BTC" {
            Some(StrategyMarketSpec::new(
                dec!(0.000001),
                dec!(0.01),
                dec!(0.01),
                dec!(5.0),
                Decimal::ONE,
            ))
        } else if upper.starts_with("BTC/") {
            Some(StrategyMarketSpec::new(
                dec!(0.01),
                dec!(0.00001),
                dec!(0.00001),
                dec!(5.0),
                Decimal::ONE,
            ))
        } else if upper.starts_with("ETH/") {
            Some(StrategyMarketSpec::new(
                dec!(0.01),
                dec!(0.0001),
                dec!(0.0001),
                dec!(5.0),
                Decimal::ONE,
            ))
        } else if upper == "USDC/USDT" || upper == "FDUSD/USDT" {
            Some(StrategyMarketSpec::new(
                dec!(0.0001),
                dec!(0.1),
                dec!(0.1),
                dec!(5.0),
                Decimal::ONE,
            ))
        } else {
            Some(StrategyMarketSpec::new(
                dec!(0.0001),
                dec!(0.0001),
                dec!(0.0001),
                dec!(5.0),
                Decimal::ONE,
            ))
        }
    }
}

/// 显式 5 档 L2 深度盘口构造器（用于 L2 策略专项单元测试，每档深度 = 总深度 / 5，兼容次美分币种精度）。
#[allow(clippy::too_many_arguments)]
fn mk_l2_book(
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
    top_bid: Decimal,
    top_ask: Decimal,
    total_bid_qty: Decimal,
    total_ask_qty: Decimal,
    ts_ms: i64,
) -> OrderBookSnapshot {
    let min_px = dec!(0.000000001);
    let step = ((top_ask - top_bid).abs() / dec!(2)).max(min_px);
    let b_lvl = (total_bid_qty / dec!(5)).normalize();
    let a_lvl = (total_ask_qty / dec!(5)).normalize();
    OrderBookSnapshot {
        exchange,
        symbol: symbol.to_string(),
        instrument,
        bids: (0..5i64)
            .map(|i| PriceLevel::new((top_bid - step * Decimal::from(i)).max(min_px), b_lvl))
            .collect(),
        asks: (0..5i64)
            .map(|i| PriceLevel::new(top_ask + step * Decimal::from(i), a_lvl))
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
                nan_goes_left: false,
            },
            GbdtNode {
                feature_idx: 1,
                threshold: 0.0,
                left_child: 0,
                right_child: 0,
                leaf_value: 99.0,
                nan_goes_left: false,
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
                nan_goes_left: false,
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
                nan_goes_left: false,
            },
            GbdtNode {
                feature_idx: -1,
                threshold: 0.0,
                left_child: 0,
                right_child: 0,
                leaf_value: 1.0,
                nan_goes_left: false,
            },
            GbdtNode {
                feature_idx: -1,
                threshold: 0.0,
                left_child: 0,
                right_child: 0,
                leaf_value: 2.0,
                nan_goes_left: false,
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
                nan_goes_left: false,
            };
            MAX_TREE_NODES + 1
        ],
    };
    assert!(too_many_nodes.validate().is_err());

    let cyclic_model = GbdtModel {
        generation: 1,
        trained_at_ms: 1_780_000_000_000,
        trained_up_to_ms: 1_780_000_000_000,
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

    // 1. Without BTC/USDT reference price, Triangular MUST fail-closed (0 signals) even with valid spot_spec
    let without_fx = TriangularArbitrageStrategy::evaluate_with_specs(
        &cfg.strategies.triangular,
        &store,
        &cfg.exchanges,
        Some(&TestDefaultSpecProvider),
        now,
    );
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

    let with_fx = TriangularArbitrageStrategy::evaluate_with_specs(
        &cfg.strategies.triangular,
        &store,
        &cfg.exchanges,
        Some(&TestDefaultSpecProvider),
        now,
    );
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
    let implied_usd = (opp.notional_usd * opp.factor_score_bps / dec!(10000)).round_dp(4);
    assert!(
        implied_usd > dec!(5.0) && implied_usd < dec!(30.0),
        "Factor-implied USD scale must be in USD (~$8), not raw BTC: got {}",
        implied_usd
    );
    assert!(
        opp.edge_estimate.is_none(),
        "Uncalibrated strategy detector must never fabricate EdgeEstimate"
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
    cfg.strategies.dislocation.enabled = true;
    cfg.exchanges.hyperliquid.enabled = false;
    store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        dec!(199.95),
        dec!(200.05),
        dec!(200),
        dec!(200),
        now,
    ));
    store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(199.95),
        dec!(200.05),
        dec!(200),
        dec!(200),
        now,
    ));
    // Hotcoin has a normal Spot book (200.00) AND an upward +300 bps Perp spike (206.00)!
    store.update_book(mk_l2_book(
        ExchangeId::Hotcoin,
        "SOL/USDT",
        InstrumentType::Spot,
        dec!(199.90),
        dec!(200.10),
        dec!(200),
        dec!(200),
        now,
    ));
    store.update_book(mk_l2_book(
        ExchangeId::Hotcoin,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(206.00),
        dec!(206.20),
        dec!(100),
        dec!(100),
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
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: AlgorithmId::SpatialMakerTaker,
        route_key: "maker_taker:SOL/USDT:sell-hotcoin:buy-binance".to_string(),
        summary: "Sell Maker test".to_string(),
        raw_spread_bps: dec!(25.0),
        estimated_cost_bps: dec!(18.0),
        factor_score_bps: dec!(7.0),
        edge_estimate: None,
        notional_usd: dec!(500),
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
        intent_kind: arb_types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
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
        perp_maker_fee_bps: 1.5,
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
            book_timestamp_ms: ts,
            availability_mask: arb_strategy::quant::FEAT_HAS_BTC_LEAD_1M | arb_strategy::quant::FEAT_HAS_FULL_1M_BARS | arb_strategy::quant::FEAT_HAS_FULL_5M_BARS | arb_strategy::quant::FEAT_HAS_HL_ONCHAIN,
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
        }
        .with_explicit_five_level_l2(),
        HistoricalMarketTick {
            timestamp_ms: 1_055,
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
        }
        .with_explicit_five_level_l2(),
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
        trained_at_ms: 1_750_000_000_000,
        trained_up_to_ms: 1_750_000_000_000,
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
                nan_goes_left: false,
                },
                GbdtNode {
                    feature_idx: -1,
                    threshold: 0.0,
                    left_child: 0,
                    right_child: 0,
                    leaf_value: -2.0,
                nan_goes_left: false,
                },
                GbdtNode {
                    feature_idx: -1,
                    threshold: 0.0,
                    left_child: 0,
                    right_child: 0,
                    leaf_value: 20.0,
                nan_goes_left: false,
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
    trainer.bind_synthetic_model_for_test(valid_gbdt).unwrap();
    lab.bind_ml_trainer(trainer.clone());
    lab.bind_spec_provider(Arc::new(TestDefaultSpecProvider));

    // 3. Verify StrategyPluginRegistry evaluates multiple Quant* plugins in the SAME batch with ZERO poll_cycle starvation (across full 15m span)!
    let registry = StrategyPluginRegistry::with_builtin_25();
    let store = MarketStore::new();
    let cfg = SystemConfig::paper_sandbox_default();
    let quant_engine = QuantAlphaEngine::new();
    quant_engine.bind_auto_trainer(trainer);
    let base_ts = Utc::now().timestamp_millis() - 1_000_000;
    let universe = vec![
        "BTC/USDT".to_string(),
        "SOL/USDT".to_string(),
        "ETH/USDT".to_string(),
        "ARB/USDT".to_string(),
        "XRP/USDT".to_string(),
    ];
    // 先喂入 120 小时真实 BTC-neutral 均值回归预热序列，满足慢频 QuantXsMomentum >= 72h 窗口与 OU 半衰期要求
    let mut sol_r = 0.0f64;
    let mut xrp_r = 0.0f64;
    let mut rng_s: u64 = 0x9E37_79B9_7F4A_7C15;
    let warmup_start = base_ts - 120 * 3_600_000;
    let pf = AccountPortfolio::new_paper(&cfg.paper, &cfg.exchanges.enabled_exchanges());
    for h in 0..120i64 {
        let ts = warmup_start + h * 3_600_000;
        let common = 0.05 * ((h as f64) * 0.13).sin();
        rng_s = rng_s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let u1 = (((rng_s >> 32) as f64) / (u32::MAX as f64)) * 2.0 - 1.0;
        sol_r = 0.88 * sol_r + 0.006 * u1;
        xrp_r = 0.88 * xrp_r - 0.006 * u1;
        let btc_px = Decimal::from_f64_retain(90_000.0 * common.exp()).unwrap().round_dp(2);
        let sol_px = Decimal::from_f64_retain(150.0 * (1.05 * common + sol_r).exp()).unwrap().round_dp(4);
        let eth_px = Decimal::from_f64_retain(3_400.0 * (1.0 * common).exp()).unwrap().round_dp(2);
        let arb_px = Decimal::from_f64_retain(1.0 * (1.0 * common).exp()).unwrap().round_dp(4);
        let xrp_px = Decimal::from_f64_retain(2.5 * (1.0 * common + xrp_r).exp()).unwrap().round_dp(4);
        for (sym, px, qty) in [
            ("BTC/USDT", btc_px, dec!(50)),
            ("SOL/USDT", sol_px, dec!(500)),
            ("ETH/USDT", eth_px, dec!(200)),
            ("ARB/USDT", arb_px, dec!(5000)),
            ("XRP/USDT", xrp_px, dec!(2000)),
        ] {
            store.update_book(mk_l2_book(
                ExchangeId::Binance,
                sym,
                InstrumentType::Perp,
                px - px * dec!(0.0001),
                px + px * dec!(0.0001),
                qty,
                qty,
                ts,
            ));
        }
        let ctx = StrategyPluginEvalContext {
            sys_cfg: &cfg,
            symbols: &universe,
            triangular_cycles: &[],
            store: &store,
            portfolio: Some(&pf),
            quant_engine: Some(&quant_engine),
            spec_provider: None,
            instance_params: None,
            instance_order_notional_usd: None,
            now_ms: ts,
        };
        let _ = registry.evaluate_algorithm(AlgorithmId::QuantXsMomentum, &ctx);
    }
    for step in 0..16i64 {
        let ts = base_ts + step * 60_000;
        let sol_px = if step < 15 {
            dec!(150.00) + Decimal::from(step) * dec!(0.25)
        } else {
            dec!(162.00)
        };
        for (sym, px, bq, aq) in [
            ("BTC/USDT", dec!(90_000), dec!(50), dec!(50)),
            ("SOL/USDT", sol_px, dec!(2700), dec!(300)),
            ("ETH/USDT", dec!(3400), dec!(200), dec!(200)),
            ("ARB/USDT", dec!(1.00), dec!(5000), dec!(5000)),
            (
                "XRP/USDT",
                if step < 15 {
                    dec!(2.50) - Decimal::from(step) * dec!(0.008)
                } else {
                    dec!(2.32)
                },
                dec!(1200),
                dec!(10_800),
            ),
        ] {
            store.update_book(mk_l2_book(
                ExchangeId::Binance,
                sym,
                InstrumentType::Perp,
                px - px * dec!(0.0001),
                px + px * dec!(0.0001),
                bq,
                aq,
                ts,
            ));
        }
        let ctx = StrategyPluginEvalContext {
            sys_cfg: &cfg,
            symbols: &universe,
            triangular_cycles: &[],
            store: &store,
            portfolio: Some(&pf),
            quant_engine: Some(&quant_engine),
            spec_provider: None,
            instance_params: None,
            instance_order_notional_usd: None,
            now_ms: ts,
        };
        if step == 15 {
            store.update_funding(FundingRateTick {
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".to_string(),
                funding_rate: dec!(0.0001),
                mark_price: sol_px,
                index_price: sol_px,
                next_funding_time_ms: ts + 3_600_000,
                timestamp_ms: ts,
                source: FeedSource::Simulated,
            });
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
        let mut tape = build_targeted_tape_for_algorithm(algo);
        let uses_hl = tape.iter().any(|t| {
            t.buy_exchange == ExchangeId::Hyperliquid || t.sell_exchange == ExchangeId::Hyperliquid
        });
        if uses_hl {
            let mut fx_ts: Vec<i64> = tape.iter().map(|t| t.timestamp_ms).collect();
            fx_ts.sort_unstable();
            fx_ts.dedup();
            let fx_ticks: Vec<HistoricalMarketTick> = fx_ts
                .into_iter()
                .map(|ts| HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "USDC/USDT".to_string(),
                    buy_exchange: ExchangeId::Binance,
                    buy_instrument: InstrumentType::Spot,
                    buy_bid: dec!(0.9999),
                    buy_ask: dec!(1.0001),
                    buy_bid_qty: dec!(500_000),
                    buy_ask_qty: dec!(500_000),
                    sell_exchange: ExchangeId::Okx,
                    sell_instrument: InstrumentType::Spot,
                    sell_bid: dec!(0.9999),
                    sell_ask: dec!(1.0001),
                    sell_bid_qty: dec!(500_000),
                    sell_ask_qty: dec!(500_000),
                    ..Default::default()
                })
                .collect();
            tape.extend(fx_ticks);
            tape.sort_by_key(|t| t.timestamp_ms);
        }
        if algo.requires_multi_level_l2()
            || matches!(
                algo,
                AlgorithmId::AutoGraphTriangular
                    | AlgorithmId::QuantXsMomentum
                    | AlgorithmId::QuantPairMeanReversion
                    | AlgorithmId::QuantMtfTrendTrailing
            )
        {
            tape = tape
                .into_iter()
                .map(HistoricalMarketTick::with_explicit_five_level_l2)
                .collect();
        }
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
    store.update_book(mk_l2_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        dec!(149.70),
        dec!(149.75),
        dec!(200),
        dec!(200),
        base_ts + 75_000,
    ));
    store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        dec!(150.05),
        dec!(150.10),
        dec!(200),
        dec!(200),
        base_ts + 75_000,
    ));
    let mut vip_cfg = cfg.clone();
    vip_cfg.strategies.spatial.enabled = true;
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

    let mut custom_cfg = SystemConfig::paper_sandbox_default();
    custom_cfg.strategies.spatial.enabled = true;
    let cfg_mgr = ConfigManager::new_in_memory(custom_cfg);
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
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                id: Uuid::new_v4(),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::SpatialTakerTaker,
                route_key: "spatial:CUSTOM_SSOT".to_string(),
                summary: "Custom SSOT".to_string(),
                raw_spread_bps: dec!(15),
                estimated_cost_bps: dec!(5),
                factor_score_bps: dec!(10),
                edge_estimate: None,
                notional_usd: dec!(500),
                annualized_yield_pct: None,
                legs: Vec::new(),
                detected_at_ms: ctx.now_ms,
        intent_kind: arb_types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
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
                    buy_exchange: ExchangeId::Hotcoin,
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
                buy_exchange: ExchangeId::Hotcoin,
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
                buy_exchange: ExchangeId::Hotcoin,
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
            funding_rate_bps: dec!(24.0),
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
            funding_rate_bps: dec!(14.0),
            buy_funding_rate_bps: Some(dec!(-12.0)),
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
            let mut sol_r = 0.0f64;
            let mut xrp_r = 0.0f64;
            let mut rng_s: u64 = 0x9E37_79B9_7F4A_7C15;
            for h in 0..100i64 {
                let ts = t0 + h * 3_600_000;
                let common = 0.05 * ((h as f64) * 0.13).sin();
                rng_s = rng_s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let u1 = (((rng_s >> 32) as f64) / (u32::MAX as f64)) * 2.0 - 1.0;
                sol_r = 0.88 * sol_r + 0.006 * u1;
                xrp_r = 0.88 * xrp_r - 0.006 * u1;
                let btc = Decimal::from_f64_retain(90_000.0 * common.exp()).unwrap().round_dp(2);
                let sol = Decimal::from_f64_retain(150.0 * (1.05 * common + sol_r).exp()).unwrap().round_dp(4);
                let xrp = Decimal::from_f64_retain(2.5 * (1.0 * common + xrp_r).exp()).unwrap().round_dp(4);
                for (sym, px, qty) in [
                    ("BTC/USDT", btc, dec!(50)),
                    ("SOL/USDT", sol, dec!(5000)),
                    ("XRP/USDT", xrp, dec!(5000)),
                ] {
                    let hs = (px * dec!(0.0001)).max(dec!(0.0001));
                    ticks.push(HistoricalMarketTick {
                        timestamp_ms: ts,
                        symbol: sym.to_string(),
                        buy_exchange: ExchangeId::Okx,
                        buy_instrument: InstrumentType::Perp,
                        buy_bid: px - hs,
                        buy_ask: px + hs,
                        buy_bid_qty: qty,
                        buy_ask_qty: qty,
                        sell_exchange: ExchangeId::Binance,
                        sell_instrument: InstrumentType::Perp,
                        sell_bid: px - hs,
                        sell_ask: px + hs,
                        sell_bid_qty: qty,
                        sell_ask_qty: qty,
                        ..Default::default()
                    });
                }
            }
            let div_ts = t0 + 100 * 3_600_000;
            for (sym, px, qty) in [
                ("BTC/USDT", dec!(90_000), dec!(50)),
                ("SOL/USDT", dec!(156.50), dec!(5000)),
                ("XRP/USDT", dec!(2.32), dec!(5000)),
            ] {
                let hs = (px * dec!(0.0001)).max(dec!(0.0001));
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: div_ts,
                    symbol: sym.to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: px - hs,
                    buy_ask: px + hs,
                    buy_bid_qty: qty,
                    buy_ask_qty: qty,
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: px - hs,
                    sell_ask: px + hs,
                    sell_bid_qty: qty,
                    sell_ask_qty: qty,
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantObiReversal => {
            let mut ticks = Vec::new();
            for step in 0..21i64 {
                let ts = t0 + step * 15_000;
                let (px, bq, aq) = if step < 20 {
                    let m = if step % 2 == 0 {
                        dec!(150.03)
                    } else {
                        dec!(149.97)
                    };
                    (m, dec!(300), dec!(300))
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
                    buy_bid_qty: bq,
                    buy_ask_qty: aq,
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
                    funding_rate_bps: dec!(1.0),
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
            for step in 0..63i64 {
                let ts = t0 + step * 5_000;
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "BTC/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: dec!(89998),
                    buy_ask: dec!(90002),
                    buy_bid_qty: dec!(50),
                    buy_ask_qty: dec!(50),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: dec!(89998),
                    sell_ask: dec!(90002),
                    sell_bid_qty: dec!(50),
                    sell_ask_qty: dec!(50),
                    ..Default::default()
                });
                let (bn_px, hl_px, bq, aq) = if step < 61 {
                    let j = if step % 2 == 0 {
                        dec!(0.02)
                    } else {
                        dec!(-0.02)
                    };
                    (dec!(150.00) + j, dec!(149.85) + j, dec!(400), dec!(400))
                } else if step == 61 {
                    (dec!(150.01), dec!(149.84), dec!(300), dec!(500))
                } else {
                    // HL lags ~-32 bps below Binance while Binance order flow surges bullish within anti-chase Z-score bound (|z| <= 2.4)
                    (dec!(150.04), dec!(149.55), dec!(960), dec!(70))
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
            for step in 0..80i64 {
                let ts = t0 + step * 5_000;
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "BTC/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: dec!(89998),
                    buy_ask: dec!(90002),
                    buy_bid_qty: dec!(50),
                    buy_ask_qty: dec!(50),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: dec!(89998),
                    sell_ask: dec!(90002),
                    sell_bid_qty: dec!(50),
                    sell_ask_qty: dec!(50),
                    ..Default::default()
                });
                let (mid, bq, aq) = match step % 20 {
                    0..=11 => {
                        let m = if step % 2 == 0 {
                            dec!(100.02)
                        } else {
                            dec!(99.98)
                        };
                        (m, dec!(500), dec!(500))
                    }
                    12..=14 => (dec!(99.72), dec!(620), dec!(380)),
                    15 => (dec!(99.58), dec!(650), dec!(350)),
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
            let mut resid = 0.0f64;
            let mut rng_s: u64 = 0x9E37_79B9_7F4A_7C15;
            let mut last_op = 2.0f64;
            let mut last_arb = 1.0f64;
            for h in 0..100i64 {
                let ts = t0 + h * 3_600_000;
                let common = 0.05 * ((h as f64) * 0.13).sin();
                rng_s = rng_s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let u = (((rng_s >> 32) as f64) / (u32::MAX as f64)) * 2.0 - 1.0;
                resid = 0.88 * resid + 0.005 * u;
                last_arb = (1.0 * common.exp()).max(0.2);
                last_op = (2.0 * (1.05 * common + resid).exp()).max(0.2);
                let op_mid = Decimal::from_f64_retain(last_op).unwrap().round_dp(4);
                let arb_mid = Decimal::from_f64_retain(last_arb).unwrap().round_dp(4);
                for (sym, mid) in [("OP/USDT", op_mid), ("ARB/USDT", arb_mid)] {
                    let hs = mid * dec!(0.0001);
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
            let div_ts = t0 + 100 * 3_600_000;
            let div_op = Decimal::from_f64_retain(last_op * 0.986).unwrap().round_dp(4);
            let div_arb = Decimal::from_f64_retain(last_arb).unwrap().round_dp(4);
            for (sym, mid) in [("OP/USDT", div_op), ("ARB/USDT", div_arb)] {
                let hs = mid * dec!(0.0001);
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: div_ts,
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
            let rev_ts = div_ts + 4 * 3_600_000;
            let rev_op = Decimal::from_f64_retain(last_op).unwrap().round_dp(4);
            for (sym, mid) in [("OP/USDT", rev_op), ("ARB/USDT", div_arb)] {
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
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "BTC/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: dec!(89998),
                    buy_ask: dec!(90002),
                    buy_bid_qty: dec!(50),
                    buy_ask_qty: dec!(50),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: dec!(89998),
                    sell_ask: dec!(90002),
                    sell_bid_qty: dec!(50),
                    sell_ask_qty: dec!(50),
                    ..Default::default()
                });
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
                    symbol: "BTC/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: dec!(89998),
                    buy_ask: dec!(90002),
                    buy_bid_qty: dec!(50),
                    buy_ask_qty: dec!(50),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: dec!(89998),
                    sell_ask: dec!(90002),
                    sell_bid_qty: dec!(50),
                    sell_ask_qty: dec!(50),
                    ..Default::default()
                });
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: sig_ts + dt,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: mid - dec!(0.02),
                    buy_ask: mid + dec!(0.02),
                    buy_bid_qty: dec!(500),
                    buy_ask_qty: dec!(500),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: mid - dec!(0.02),
                    sell_ask: mid + dec!(0.02),
                    sell_bid_qty: dec!(500),
                    sell_ask_qty: dec!(500),
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantAsMarketMaker => {
            let mut ticks = Vec::new();
            for step in 0..80i64 {
                let ts = t0 + step * 5_000;
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "BTC/USDT".to_string(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: dec!(89998),
                    buy_ask: dec!(90002),
                    buy_bid_qty: dec!(50),
                    buy_ask_qty: dec!(50),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: dec!(89998),
                    sell_ask: dec!(90002),
                    sell_bid_qty: dec!(50),
                    sell_ask_qty: dec!(50),
                    ..Default::default()
                });
                let phase = step % 10;
                let (mid, bq, aq) = match phase {
                    0..=5 => {
                        let m = if step % 2 == 0 {
                            dec!(100.01)
                        } else {
                            dec!(99.99)
                        };
                        (m, dec!(480), dec!(480))
                    }
                    6..=7 => (dec!(99.94), dec!(530), dec!(450)),
                    8 => (dec!(99.68), dec!(560), dec!(440)),
                    _ => (dec!(100.08), dec!(480), dec!(480)),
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
            let base_h = t0 - t0.rem_euclid(3_600_000);
            for step in 0..730i64 {
                let ts = base_h + step * 3_600_000;
                let wave = if step % 2 == 0 { dec!(0.002) } else { dec!(-0.001) };
                let btc_mid = (dec!(60000) * (Decimal::ONE + wave + Decimal::from(step) * dec!(0.0008))).round_dp(2);
                let sol_mid = if step < 718 {
                    (dec!(150) * (Decimal::ONE + wave)).round_dp(4)
                } else {
                    (dec!(150) * (Decimal::ONE + wave + Decimal::from(step - 717) * dec!(0.0022))).round_dp(4)
                };
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "BTC/USDT".to_string(),
                    buy_exchange: ExchangeId::Binance,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: btc_mid - dec!(5),
                    buy_ask: btc_mid + dec!(5),
                    buy_bid_qty: dec!(50),
                    buy_ask_qty: dec!(50),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: btc_mid - dec!(5),
                    sell_ask: btc_mid + dec!(5),
                    sell_bid_qty: dec!(50),
                    sell_ask_qty: dec!(50),
                    funding_rate_bps: dec!(0.5),
                    taker_buy_notional_usd: Some(dec!(10_000_000)),
                    taker_sell_notional_usd: Some(dec!(10_000_000)),
                    ..Default::default()
                });
                ticks.push(HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: ExchangeId::Hyperliquid,
                    buy_instrument: InstrumentType::Perp,
                    buy_bid: sol_mid - dec!(0.015),
                    buy_ask: sol_mid + dec!(0.015),
                    buy_bid_qty: dec!(900),
                    buy_ask_qty: dec!(250),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Perp,
                    sell_bid: sol_mid - dec!(0.015),
                    sell_ask: sol_mid + dec!(0.015),
                    sell_bid_qty: dec!(900),
                    sell_ask_qty: dec!(250),
                    funding_rate_bps: dec!(0.5),
                    buy_funding_rate_bps: Some(dec!(0.05)),
                    taker_buy_notional_usd: Some(dec!(2_500_000)),
                    taker_sell_notional_usd: Some(dec!(2_500_000)),
                    ..Default::default()
                });
            }
            ticks
        }
        AlgorithmId::QuantOiFundingSqueeze => {
            let mut ticks = Vec::new();
            for step in 0..65i64 {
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
            // 先温和震荡拉升再回踩低点（1h 非单边瀑布，ER < 0.42），后半段价格微创新低但真实主动买盘逐笔成交持续吸收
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
                let (bq, aq, t_buy, t_sell) = if step < 16 {
                    (dec!(240), dec!(900), dec!(80_000), dec!(260_000))
                } else {
                    (
                        dec!(1400) + Decimal::from(step - 16) * dec!(180),
                        dec!(200),
                        dec!(320_000),
                        dec!(70_000),
                    )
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
                    taker_buy_notional_usd: Some(t_buy),
                    taker_sell_notional_usd: Some(t_sell),
                    ..Default::default()
                });
            }
            let sig_ts = t0 + 23 * 60_000;
            for (dt, mid) in [(5_000i64, dec!(149.60)), (60_000i64, dec!(150.25))] {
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
                    taker_buy_notional_usd: Some(dec!(300_000)),
                    taker_sell_notional_usd: Some(dec!(80_000)),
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
    cfg.strategies.spatial.enabled = true;
    store.update_book(mk_l2_book(
        ExchangeId::Okx,
        "PEPE/USDT",
        InstrumentType::Spot,
        dec!(0.00000844),
        dec!(0.00000845),
        dec!(1_000_000_000),
        dec!(1_000_000_000),
        now,
    ));
    store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "PEPE/USDT",
        InstrumentType::Spot,
        dec!(0.00000880),
        dec!(0.00000881),
        dec!(1_000_000_000),
        dec!(1_000_000_000),
        now,
    ));
    store.update_book(mk_l2_book(
        ExchangeId::Okx,
        "BONK/USDT",
        InstrumentType::Spot,
        dec!(0.000000451),
        dec!(0.000000452),
        dec!(15_000_000_000),
        dec!(15_000_000_000),
        now,
    ));
    store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "BONK/USDT",
        InstrumentType::Spot,
        dec!(0.000000472),
        dec!(0.000000473),
        dec!(15_000_000_000),
        dec!(15_000_000_000),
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
    store.update_book(mk_l2_book(
        ExchangeId::Okx,
        "SOL/USDC",
        InstrumentType::Spot,
        dec!(149.00),
        dec!(149.10),
        dec!(200),
        dec!(200),
        now,
    ));
    store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "SOL/USDC",
        InstrumentType::Spot,
        dec!(150.10),
        dec!(150.20),
        dec!(200),
        dec!(200),
        now,
    ));
    cfg.strategies.spatial.enabled = true;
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
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: AlgorithmId::SpatialTakerTaker,
        route_key: "spatial:SOL/USDT:okx:binance".to_string(),
        summary: "Pre-dispatch test".to_string(),
        raw_spread_bps: dec!(40.0),
        estimated_cost_bps: dec!(10.0),
        factor_score_bps: dec!(30.0),
        edge_estimate: None,
        notional_usd: dec!(1500),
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
        intent_kind: arb_types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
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
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::FundingRate,
        algorithm: AlgorithmId::DerivativesFundingLifecycle,
        route_key: "funding_single:SOL/USDT:binance:hyperliquid".to_string(),
        summary: "HL 1h funding".to_string(),
        raw_spread_bps: dec!(24.0),
        estimated_cost_bps: dec!(18.0),
        factor_score_bps: dec!(6.0),
        edge_estimate: None,
        notional_usd: dec!(750),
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
        intent_kind: arb_types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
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
    tri_store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "FDUSD/USDT",
        InstrumentType::Spot,
        dec!(0.9999),
        dec!(1.0000),
        dec!(250_000),
        dec!(250_000),
        now,
    ));
    tri_store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "BTC/FDUSD",
        InstrumentType::Spot,
        dec!(99_990),
        dec!(100_000),
        dec!(25),
        dec!(25),
        now,
    ));
    tri_store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        dec!(100_150),
        dec!(100_160),
        dec!(25),
        dec!(25),
        now,
    ));
    let promo_blocked = TriangularArbitrageStrategy::evaluate_with_specs(
        &cfg.strategies.triangular,
        &tri_store,
        &cfg.exchanges,
        Some(&TestDefaultSpecProvider),
        now,
    );
    assert!(
        promo_blocked.is_empty(),
        "Configured 10 bps/leg fee must apply to FDUSD/USDT (no hardcoded 0 bps promotional fee override)"
    );

    // Raise BTC/USDT bid to 100_800 (+80 bps gross > 30 bps fees + 25 bps unspent freeze exclusion) and check hop 1 IOC +25 bps freeze cushion!
    tri_store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        dec!(100_800),
        dec!(100_810),
        dec!(25),
        dec!(25),
        now,
    ));
    let tri_opps = TriangularArbitrageStrategy::evaluate_with_specs(
        &cfg.strategies.triangular,
        &tri_store,
        &cfg.exchanges,
        Some(&TestDefaultSpecProvider),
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
        assert!(
            !sol_snap.ret_15m_bps.is_finite(),
            "20s warmup span must return NaN (never 0.0 or 20s return) for un-warmed ret_15m_bps, got {}",
            sol_snap.ret_15m_bps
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
        let pf = AccountPortfolio::new_paper(&cfg.paper, &cfg.exchanges.enabled_exchanges());
        let sigs = thin_q_engine.evaluate_for_algorithm(
            AlgorithmId::QuantObiReversal,
            &["SOL/USDT".to_string()],
            &q_store,
            &cfg.exchanges,
            &pf,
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
        perp_maker_fee_bps: 1.5,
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
            book_timestamp_ms: ts,
            availability_mask: arb_strategy::quant::FEAT_HAS_BTC_LEAD_1M | arb_strategy::quant::FEAT_HAS_FULL_1M_BARS | arb_strategy::quant::FEAT_HAS_FULL_5M_BARS | arb_strategy::quant::FEAT_HAS_HL_ONCHAIN,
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
        trained_up_to_ms: 1_780_000_000_000,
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
                nan_goes_left: false,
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
        }
        .with_explicit_five_level_l2(),
        HistoricalMarketTick {
            timestamp_ms: 1_055,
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
        }
        .with_explicit_five_level_l2(),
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
        }
        .with_explicit_five_level_l2())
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
    no_slip_tape.extend(base_tri_frame(50_055, dec!(0.04000)));
    no_slip_tape = no_slip_tape
        .into_iter()
        .map(HistoricalMarketTick::with_explicit_five_level_l2)
        .collect();
    let mut adverse_slip_tape = base_tri_frame(50_000, dec!(0.04000));
    adverse_slip_tape.extend(base_tri_frame(50_055, dec!(0.04006))); // +15 bps worse ask on hop 1!
    adverse_slip_tape = adverse_slip_tape
        .into_iter()
        .map(HistoricalMarketTick::with_explicit_five_level_l2)
        .collect();

    let tri_lab = BacktestAndDecayLab::new();
    tri_lab.bind_spec_provider(Arc::new(TestDefaultSpecProvider));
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
    let no_slip_rep = tri_lab.run_historical_tick_replay(tri_req.clone(), &no_slip_tape);
    let adverse_rep = tri_lab.run_historical_tick_replay(tri_req, &adverse_slip_tape);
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
            archetype: "derivatives_funding_lifecycle".to_string(),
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

/// 审计回归测试 (P0 #4)：验证多档薄盘口 L2 VWAP 开平仓冲击纳入 `RoundTripCost`，且 `SpatialMakerTaker` 使用真实配置 `perp_maker_fee_bps`（移除 `2.0 bps` 虚假封顶）。
#[test]
fn test_p0_4_full_round_trip_cost_vwap_impact_and_real_maker_fee() {
    let store = MarketStore::new();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.binance.enabled = true;
    cfg.exchanges.hotcoin.enabled = true;
    cfg.exchanges.okx.enabled = false;
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.hyperliquid.enabled = false;
    cfg.exchanges.hotcoin.perp_maker_fee_bps = Some(dec!(5.0));
    cfg.exchanges.binance.perp_taker_fee_bps = dec!(4.0);
    cfg.strategies.spatial.min_net_spread_bps = dec!(1.0);
    cfg.strategies.spatial.slippage_buffer_bps = dec!(0.5);

    let now_ms = 1_782_000_000_000i64;
    // 1. 构造 8 bps 跨所价差：若做市费被误压到 2 bps，总费仅 6 bps -> 会误判盈利；按真实 5 bps + 4 bps = 9 bps 应严格拦截！
    store.update_book(mk_book(
        ExchangeId::Hotcoin,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(149.88), dec!(500))],
        vec![(dec!(149.90), dec!(500))],
        now_ms,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(150.00), dec!(500))],
        vec![(dec!(150.02), dec!(500))],
        now_ms,
    ));
    let spatial = SpatialArbitrageStrategy::dynamic();
    let pf = AccountPortfolio::new_paper(&cfg.paper, &[ExchangeId::Binance, ExchangeId::Hotcoin]);
    let blocked = spatial.evaluate_algorithm_with_specs(
        AlgorithmId::SpatialMakerTaker,
        &cfg,
        &["SOL/USDT".to_string()],
        &store,
        Some(&pf),
        None,
        now_ms,
    );
    assert!(
        blocked.is_empty(),
        "8 bps spread with 5 bps real perp maker fee + 4 bps taker fee must NOT clear net hurdle (no 2 bps cap)"
    );

    // 2. 构造带多档滑点冲击的薄顶盘口验证 QuantObiReversal 成本分解包含正向开平仓 VWAP 冲击
    let q_store = MarketStore::new();
    let quant = QuantAlphaEngine::new();
    let syms = vec!["SOL/USDT".to_string()];
    let mut last_ts = now_ms - 320_000;
    for step in 0..21i64 {
        last_ts = now_ms - 300_000 + step * 15_000;
        let (bid1, ask1, b1q, a1q) = if step < 20 {
            let m = if step % 2 == 0 {
                dec!(150.03)
            } else {
                dec!(149.97)
            };
            (m - dec!(0.02), m + dec!(0.02), dec!(300), dec!(300))
        } else {
            // 第一档极薄（仅 0.2 SOL），后续档位退让 40 bps，强制吃穿多档产生显著 VWAP 冲击
            (dec!(147.18), dec!(147.22), dec!(0.2), dec!(0.2))
        };
        let bids = if step < 20 {
            vec![(bid1, b1q)]
        } else {
            vec![(bid1, b1q), (dec!(146.50), dec!(980))]
        };
        let asks = if step < 20 {
            vec![(ask1, a1q)]
        } else {
            vec![(ask1, a1q), (dec!(147.90), dec!(80))]
        };
        q_store.update_book(mk_book(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            bids,
            asks,
            last_ts,
        ));
        let _ = quant.evaluate_for_algorithm_with_specs(
            AlgorithmId::QuantObiReversal,
            &syms,
            &q_store,
            &cfg.exchanges,
            &pf,
            None,
            last_ts,
        );
    }
    let opps = quant.evaluate_for_algorithm_with_specs(
        AlgorithmId::QuantObiReversal,
        &syms,
        &q_store,
        &cfg.exchanges,
        &pf,
        None,
        last_ts,
    );
    if let Some(opp) = opps.first() {
        let cb = opp
            .cost_breakdown
            .expect("QuantObiReversal must populate RoundTripCost");
        assert!(
            cb.entry_vwap_impact_bps > Decimal::ZERO && cb.exit_vwap_impact_bps > Decimal::ZERO,
            "thin top-of-book multi-level sweep must record positive entry & exit VWAP impact: {:?}",
            cb
        );
    }
}

/// 审计回归测试 (P0 #5 & P1 #11)：验证粗粒度 60s 数据测 20ms 延迟严格 Fail-Closed、多帧持仓中途不利波动计入 MTM 最大回撤、以及家族级 Walk-Forward 多重检验门禁。
#[test]
fn test_p0_5_and_p1_11_causal_replay_mtm_drawdown_and_family_walk_forward() {
    let lab = BacktestAndDecayLab::new();
    let t0 = 1_782_100_000_000i64;

    // 1. 60s 粗粒度 K 线请求 20ms 因果延迟：严禁静默回退 0ms 信号帧，必须 Fail-Closed 记为 missed_by_latency_decay
    let coarse_tape = vec![
        HistoricalMarketTick {
            timestamp_ms: t0,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(149.30),
            buy_ask: dec!(149.40),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(150.20),
            sell_ask: dec!(150.30),
            ..Default::default()
        }
        .with_explicit_five_level_l2(),
        HistoricalMarketTick {
            timestamp_ms: t0 + 60_000,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(149.30),
            buy_ask: dec!(149.40),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(150.20),
            sell_ask: dec!(150.30),
            ..Default::default()
        }
        .with_explicit_five_level_l2(),
    ];
    let coarse_rep = lab.run_historical_tick_replay(
        BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: "spatial_taker_taker".to_string(),
            initial_capital_usd: dec!(10_000),
            order_notional_usd: dec!(500),
            min_net_spread_bps: dec!(5.0),
            network_latency_ms: 20,
            fee_bps_per_leg: dec!(2.0),
            ticks_count: coarse_tape.len(),
        },
        &coarse_tape,
    );
    assert_eq!(
        coarse_rep.executed_trades, 0,
        "60s bar tape with 20ms latency must NOT silently fall back to 0ms signal frame"
    );
    assert!(
        coarse_rep.missed_by_latency_decay >= 1,
        "coarse 60s bar tape must count causal latency misses"
    );

    // 2. 多帧持仓中途逆向扩口产生逐帧 MTM 回撤（即使最终盈利平仓，max_drawdown_usd 必须 > 0）
    let mtm_tape = vec![
        HistoricalMarketTick {
            timestamp_ms: t0,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Hotcoin,
            buy_instrument: InstrumentType::Perp,
            buy_bid: dec!(149.40),
            buy_ask: dec!(149.45),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Perp,
            sell_bid: dec!(150.10),
            sell_ask: dec!(150.15),
            ..Default::default()
        }
        .with_explicit_five_level_l2(),
        // 中途可执行退出基差逆向走阔 ~20.14 bps（< 25 bps 止损线），持仓保持未平但逐帧 MTM 浮亏显著
        HistoricalMarketTick {
            timestamp_ms: t0 + 1_000,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Hotcoin,
            buy_instrument: InstrumentType::Perp,
            buy_bid: dec!(149.30),
            buy_ask: dec!(149.35),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Perp,
            sell_bid: dec!(150.20),
            sell_ask: dec!(150.25),
            ..Default::default()
        }
        .with_explicit_five_level_l2(),
        // 随后价差完全收敛盈利退场
        HistoricalMarketTick {
            timestamp_ms: t0 + 5_000,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Hotcoin,
            buy_instrument: InstrumentType::Perp,
            buy_bid: dec!(150.00),
            buy_ask: dec!(150.05),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Perp,
            sell_bid: dec!(150.00),
            sell_ask: dec!(150.05),
            ..Default::default()
        }
        .with_explicit_five_level_l2(),
    ];
    let mtm_rep = lab.run_historical_tick_replay(
        BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: "perp_spatial_taker".to_string(),
            initial_capital_usd: dec!(10_000),
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(5.0),
            network_latency_ms: 0,
            fee_bps_per_leg: dec!(2.0),
            ticks_count: mtm_tape.len(),
        },
        &mtm_tape,
    );
    assert_eq!(mtm_rep.executed_trades, 1);
    assert!(
        mtm_rep.max_drawdown_usd > Decimal::ZERO,
        "Per-frame MTM tracking must capture mid-hold adverse excursion: dd={}",
        mtm_rep.max_drawdown_usd
    );

    // 3. 家族级 Walk-Forward 多重检验评估（P1 #11）
    let wf = lab.evaluate_family_walk_forward(
        arb_types::StrategyFamily::PassiveMaker,
        &mtm_tape,
        &BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: String::new(),
            initial_capital_usd: dec!(10_000),
            order_notional_usd: dec!(500),
            min_net_spread_bps: dec!(4.0),
            network_latency_ms: 0,
            fee_bps_per_leg: dec!(2.0),
            ticks_count: mtm_tape.len(),
        },
    );
    assert_eq!(wf.variants.len(), 4);
    assert!(wf.required_sharpe > dec!(1.25));
    assert_eq!(
        wf.promoted_algorithms.len() + wf.decommissioned_algorithms.len(),
        4
    );
}

/// 审计回归测试 (P0 #6)：验证 Paper 被动挂单未严格穿价到期不计入成交、ML 样本不足早退仍记录 `last_train_at_ms` 防止重训风暴、以及 `NaN` 沿 `nan_goes_left` 一致路由。
#[test]
fn test_p0_6_paper_passive_trade_through_and_ml_nan_split_stamp() {
    use arb_strategy::quant::ml_trainer::{FlatGbdtTree, GbdtNode, QuantAutoTrainer};

    // 1. Paper 被动买单挂在 99.90，期间盘口卖一始终 >= 99.95（从未穿价），到期后必须作废且 closed_trades == 0
    let quant = QuantAlphaEngine::new();
    let store = MarketStore::new();
    let t0 = 1_782_200_000_000i64;
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(99.90), dec!(500))],
        vec![(dec!(99.96), dec!(500))],
        t0,
    ));
    let passive_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: AlgorithmId::QuantAdaptiveGrid,
        route_key: "quant_grid:SOL/USDT:long:L1:binance".to_string(),
        summary: "Passive grid test".to_string(),
        raw_spread_bps: dec!(18.0),
        estimated_cost_bps: dec!(5.0),
        factor_score_bps: dec!(13.0),
        edge_estimate: None,
        notional_usd: dec!(500),
        annualized_yield_pct: None,
        legs: vec![arb_types::PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: dec!(99.90),
            quantity: dec!(5),
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: t0,
        intent_kind: arb_types::OpportunityIntentKind::Entry,
        exit_plan: arb_types::ExitPlan::derive_for_opportunity(
            AlgorithmId::QuantAdaptiveGrid,
            dec!(13.0),
            None,
            dec!(4.9),
        ),
        cost_breakdown: None,
        cost_estimate: None,
    };
    quant.record_accepted_quant_signal(&passive_opp);
    let (_, stats) = quant.paper_verification_snapshot(&store, t0 + 180_000);
    let grid_stat = stats
        .iter()
        .find(|s| s.algorithm_key == "quant_grid")
        .expect("quant_grid stat row");
    assert_eq!(
        grid_stat.closed_trades, 0,
        "Passive maker paper ticket that never strictly traded through must expire with 0 closed trades"
    );

    // 2. ML 样本不足早退时必须落盘 last_train_at_ms，避免后续每批持续重试训练风暴
    let ml_dir = std::env::temp_dir().join(format!("ml_p0_6_{}", Uuid::new_v4()));
    fs::create_dir_all(&ml_dir).unwrap();
    let trainer = QuantAutoTrainer::from_env(ml_dir.clone());
    let train_ts = t0 + 5_000;
    let _ = trainer.run_training_sync(train_ts);
    let snap = trainer.status_snapshot(0);
    assert_eq!(
        snap.last_train_at_ms,
        Some(train_ts),
        "failed/early-return training attempt must still stamp last_train_at_ms"
    );
    let _ = fs::remove_dir_all(&ml_dir);

    // 3. GBDT NaN 缺失值路由一致性：nan_goes_left=true 走左叶 (+7.0)，nan_goes_left=false 走右叶 (-3.0)
    let tree_left = FlatGbdtTree {
        nodes: vec![
            GbdtNode {
                feature_idx: 0,
                threshold: 0.0,
                left_child: 1,
                right_child: 2,
                leaf_value: 0.0,
                nan_goes_left: true,
            },
            GbdtNode {
                feature_idx: -1,
                threshold: 0.0,
                left_child: 0,
                right_child: 0,
                leaf_value: 7.0,
                nan_goes_left: false,
            },
            GbdtNode {
                feature_idx: -1,
                threshold: 0.0,
                left_child: 0,
                right_child: 0,
                leaf_value: -3.0,
                nan_goes_left: false,
            },
        ],
    };
    let tree_right = FlatGbdtTree {
        nodes: vec![
            GbdtNode {
                feature_idx: 0,
                threshold: 0.0,
                left_child: 1,
                right_child: 2,
                leaf_value: 0.0,
                nan_goes_left: false,
            },
            tree_left.nodes[1].clone(),
            tree_left.nodes[2].clone(),
        ],
    };
    let mut nan_feats = [0.0f32; 33];
    nan_feats[0] = f32::NAN;
    assert!((tree_left.predict(&nan_feats) - 7.0).abs() < 1e-5);
    assert!((tree_right.predict(&nan_feats) - (-3.0)).abs() < 1e-5);
}

/// 真实环境约束回归 1：仅 BBO（1 档）盘口下 L2 特征必须显式标记为 NaN 且全部依赖多档深度的策略严格 Fail-Closed。
#[test]
fn bbo_only_mode_fails_closed_all_l2_dependent_strategies_and_sets_nan_features() {
    use arb_strategy::quant::RollingFeatureTracker;
    use arb_strategy::strategy::spatial::SpatialArbitrageStrategy;

    let mut cfg = SystemConfig::default();
    cfg.strategies.spatial.enabled = true;
    cfg.strategies.dislocation.enabled = true;
    let store = MarketStore::new();
    let t0 = 1_783_000_000_000i64;
    let mut tracker = RollingFeatureTracker::default();
    let syms = vec!["BTC/USDT".to_string(), "SOL/USDT".to_string()];

    // 连续注入 65 帧（>5m）仅 1 档 BBO 盘口（含极大跨所价差与失衡），验证 L2 特征保持 NaN 且依赖 L2 的策略零发单
    for step in 0..65i64 {
        let ts = t0 + step * 5_000;
        let bn_mid = if step < 60 { dec!(100.00) } else { dec!(99.40) };
        store.update_book(mk_book(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(bn_mid - dec!(0.02), dec!(800))],
            vec![(bn_mid + dec!(0.02), dec!(100))],
            ts,
        ));
        store.update_book(mk_book(
            ExchangeId::Okx,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(dec!(100.80), dec!(800))],
            vec![(dec!(100.84), dec!(800))],
            ts,
        ));
        store.update_book(mk_book(
            ExchangeId::Binance,
            "BTC/USDT",
            InstrumentType::Perp,
            vec![(dec!(90000), dec!(50))],
            vec![(dec!(90004), dec!(50))],
            ts,
        ));
        let snaps = tracker.sample_universe(&syms, &store, &cfg.exchanges, ts);
        if step == 64 {
            let sol = snaps
                .iter()
                .find(|s| s.symbol == "SOL/USDT")
                .expect("SOL feature snapshot");
            assert!(
                !sol.has_l2_depth(),
                "1-level BBO book must NOT set FEAT_HAS_L2_DEPTH"
            );
            assert!(
                !sol.ofi_top5_norm.is_finite()
                    && !sol.obi_top5.is_finite()
                    && !sol.obi_top10.is_finite()
                    && !sol.depth_top5_usd_log.is_finite(),
                "L2 microstructure features must be NaN on 1-level BBO books"
            );
        }
    }

    let enabled = cfg.exchanges.enabled_exchanges();
    let portfolio = AccountPortfolio::new_paper(&cfg.paper, &enabled);
    let quant = QuantAlphaEngine::new();
    let (_snaps, quant_opps) = quant
        .poll_cycle_with_specs(
            &syms,
            &store,
            &cfg.exchanges,
            &portfolio,
            None,
            t0 + 64 * 5_000,
        )
        .unwrap_or_default();
    for opp in &quant_opps {
        assert!(
            !opp.resolved_algorithm().requires_multi_level_l2(),
            "L2-dependent quant algorithm {:?} must Fail-Closed on BBO-only books",
            opp.resolved_algorithm()
        );
    }

    let spatial_opps = SpatialArbitrageStrategy::evaluate_for_symbols(
        &cfg,
        &syms,
        &store,
        Some(&portfolio),
        t0 + 64 * 5_000,
    );
    assert!(
        spatial_opps.is_empty(),
        "Spatial strategies require multi-level L2 depth and must emit 0 opportunities on 1-level BBO books"
    );
}

/// 真实环境约束回归 2：Funding Carry 预测费率拥挤否决（Mark < Index）、2× VIP0 保守成本净边际门禁与翻转退出。
#[test]
fn carry_predicted_funding_crowding_veto_two_x_cost_gate_and_invalidation_exit() {
    use arb_strategy::strategy::funding::FundingRateStrategy;
    use arb_types::{FeedSource, FundingRateTick};

    let mut cfg = SystemConfig::default();
    cfg.strategies.funding.enabled = true;
    cfg.strategies.funding.min_annualized_yield_pct = dec!(15.0);
    let syms = vec!["SOL/USDT".to_string()];

    let store = MarketStore::new();
    let t0 = 1_783_100_000_000i64;

    // 注入 1 档 BBO 现货/永续盘口（验证 Carry 在仅 BBO + VIP0 权限下正常工作）
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(100.00), dec!(500))],
        vec![(dec!(100.02), dec!(500))],
        t0,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(100.02), dec!(500))],
        vec![(dec!(100.04), dec!(500))],
        t0,
    ));

    // 1. 拥挤反杀门禁：当前费率高达 +18 bps/8h，但 Mark 低于 Index -4 bps（贴水反转），必须拒绝开仓
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(0.0018),
        mark_price: dec!(99.96),
        index_price: dec!(100.00),
        next_funding_time_ms: t0 + 4 * 3_600_000,
        timestamp_ms: t0,
        source: FeedSource::LiveWs,
    });
    assert!(
        FundingRateStrategy::evaluate_for_symbols(
            &cfg.strategies.funding,
            &syms,
            &store,
            &cfg.exchanges,
            t0,
        )
        .is_empty(),
        "Inverted mark-index premium (backwardation) must veto short-perp positive carry entry"
    );

    // 2. 2× 保守成本门禁：VIP0 现货+永续往返成本 > 30 bps，仅 +4 bps/8h 无法在 72h 覆盖 2× 成本，必须拒绝
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(0.0004),
        mark_price: dec!(100.04),
        index_price: dec!(100.00),
        next_funding_time_ms: t0 + 4 * 3_600_000,
        timestamp_ms: t0,
        source: FeedSource::LiveWs,
    });
    assert!(
        FundingRateStrategy::evaluate_for_symbols(
            &cfg.strategies.funding,
            &syms,
            &store,
            &cfg.exchanges,
            t0,
        )
        .is_empty(),
        "Sub-2x VIP0 conservative round-trip cost carry must be rejected"
    );

    // 3. 强正费率 + 正向溢价（使用干净 EMA 历史的新 store，+38 bps/8h 临近结算窗口 15m 内，72h 衰减后远超 2× VIP0 现货+永续全口径往返成本 ~51 bps）
    let clean_store = MarketStore::new();
    clean_store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(100.00), dec!(500))],
        vec![(dec!(100.02), dec!(500))],
        t0,
    ));
    clean_store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(100.02), dec!(500))],
        vec![(dec!(100.04), dec!(500))],
        t0,
    ));
    clean_store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(0.0038),
        mark_price: dec!(100.12),
        index_price: dec!(100.00),
        next_funding_time_ms: t0 + 15 * 60_000,
        timestamp_ms: t0,
        source: FeedSource::LiveWs,
    });
    let opps = FundingRateStrategy::evaluate_for_symbols(
        &cfg.strategies.funding,
        &syms,
        &clean_store,
        &cfg.exchanges,
        t0,
    );
    let entry = opps
        .iter()
        .find(|o| o.resolved_algorithm() == AlgorithmId::DerivativesFundingLifecycle)
        .expect("high-carry positive funding clearing 2x VIP0 cost must pass");
    assert!(
        entry
            .cost_breakdown
            .as_ref()
            .is_some_and(|c| c.passes_conservative_net_edge_gate(entry.effective_ranking_bps())),
        "accepted Carry entry must satisfy net_edge > 2x conservative RoundTripCost"
    );

    // 4. 负费率翻转退出：对已有现货+空永续仓位，当预测费率显著翻负时必须发出 reduce_only 退出意图
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(-0.0008),
        mark_price: dec!(99.90),
        index_price: dec!(100.00),
        next_funding_time_ms: t0 + 4 * 3_600_000,
        timestamp_ms: t0,
        source: FeedSource::LiveWs,
    });
    let enabled = cfg.exchanges.enabled_exchanges();
    let portfolio = AccountPortfolio::new_paper(&cfg.paper, &enabled);
    portfolio.apply_fill(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        Side::Buy,
        dec!(10),
        dec!(100),
        Decimal::ZERO,
    );
    portfolio.apply_fill(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        Side::Sell,
        dec!(10),
        dec!(100),
        Decimal::ZERO,
    );
    let flip_opps = FundingRateStrategy::evaluate_for_algorithm_with_specs(
        AlgorithmId::DerivativesFundingLifecycle,
        &cfg.strategies.funding,
        &syms,
        &store,
        &cfg.exchanges,
        Some(&portfolio),
        None,
        t0,
    );
    assert!(
        flip_opps
            .iter()
            .any(|o| o.intent_kind == arb_types::OpportunityIntentKind::ReduceOnlyExit
                && o.legs.iter().any(|l| l.reduce_only)),
        "Negative predicted funding must emit a reduce-only Exit intent"
    );
}

/// 真实环境约束回归 3：慢频统计套利拒绝 <72h 短窗口与非平稳随机游走，且对均值回归协整对精确估计 OU 半衰期并按半衰期缩放持仓上限。
#[test]
fn slow_stat_arb_rejects_short_windows_and_non_stationary_walks_and_verifies_ou_half_life() {
    use arb_strategy::quant::RollingFeatureTracker;

    let cfg = SystemConfig::default();
    let store = MarketStore::new();
    let t0 = 1_783_200_000_000i64;
    let syms = vec!["OP/USDT".to_string(), "ARB/USDT".to_string()];

    // 1. 短窗口（仅 24 小时 < 72h）必须返回 None
    let mut short_tracker = RollingFeatureTracker::default();
    for h in 0..24i64 {
        let ts = t0 + h * 3_600_000;
        store.update_book(mk_book(
            ExchangeId::Binance,
            "OP/USDT",
            InstrumentType::Perp,
            vec![(dec!(2.00), dec!(5000))],
            vec![(dec!(2.002), dec!(5000))],
            ts,
        ));
        store.update_book(mk_book(
            ExchangeId::Binance,
            "ARB/USDT",
            InstrumentType::Perp,
            vec![(dec!(1.00), dec!(10000))],
            vec![(dec!(1.001), dec!(10000))],
            ts,
        ));
        let _ = short_tracker.sample_universe(&syms, &store, &cfg.exchanges, ts);
    }
    assert!(
        short_tracker
            .compute_pair_cointegration_stats("OP/USDT", "ARB/USDT", 2.001, 1.0005, t0 + 24 * 3_600_000)
            .is_none(),
        "Slow stat arb MUST reject windows shorter than 72 hourly bars"
    );

    // 2. 非平稳单调发散随机游走（无均值回归）必须被 OU 半衰期门槛拒绝
    let mut rw_tracker = RollingFeatureTracker::default();
    let mut last_op_rw = 2.0;
    for h in 0..100i64 {
        let ts = t0 + h * 3_600_000;
        last_op_rw = 2.0 * (1.0 + 0.008 * h as f64);
        let op_px = Decimal::from_f64_retain(last_op_rw).unwrap().round_dp(4);
        let arb_px = dec!(1.0000);
        store.update_book(mk_book(
            ExchangeId::Binance,
            "OP/USDT",
            InstrumentType::Perp,
            vec![(op_px, dec!(5000))],
            vec![(op_px + dec!(0.0004), dec!(5000))],
            ts,
        ));
        store.update_book(mk_book(
            ExchangeId::Binance,
            "ARB/USDT",
            InstrumentType::Perp,
            vec![(arb_px, dec!(10000))],
            vec![(arb_px + dec!(0.0002), dec!(10000))],
            ts,
        ));
        let _ = rw_tracker.sample_universe(&syms, &store, &cfg.exchanges, ts);
    }
    assert!(
        rw_tracker
            .compute_pair_cointegration_stats("OP/USDT", "ARB/USDT", last_op_rw, 1.0, t0 + 100 * 3_600_000)
            .is_none(),
        "Non-stationary diverging spread must be rejected by OU half-life gate"
    );

    // 3. 120 小时真实均值回归协整对（独立 MarketStore 避免旧步单调时间戳拒绝）：恢复有限半衰期且 ExitPlan 随半衰期缩放 max_hold_ms
    let mr_store = MarketStore::new();
    let mut mr_tracker = RollingFeatureTracker::default();
    let mut resid = 0.0f64;
    let phi = 0.88f64; // 理论 OU 半衰期 = -ln(2)/ln(0.88) ≈ 5.42 小时
    let mut rng_state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut last_op = 2.0;
    let mut last_arb = 1.0;
    for h in 0..120i64 {
        let ts = t0 + h * 3_600_000;
        let common = 0.05 * ((h as f64) * 0.13).sin();
        rng_state = rng_state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let u = (((rng_state >> 32) as f64) / (u32::MAX as f64)) * 2.0 - 1.0; // ∈ [-1, 1] 零均值白噪声
        resid = phi * resid + 0.006 * u;
        last_arb = (1.0 * common.exp()).max(0.2);
        last_op = (2.0 * (1.05 * common + resid).exp()).max(0.2);
        let op_d = Decimal::from_f64_retain(last_op).unwrap().round_dp(4);
        let arb_d = Decimal::from_f64_retain(last_arb).unwrap().round_dp(4);
        mr_store.update_book(mk_book(
            ExchangeId::Binance,
            "OP/USDT",
            InstrumentType::Perp,
            vec![(op_d - dec!(0.0002), dec!(5000))],
            vec![(op_d + dec!(0.0002), dec!(5000))],
            ts,
        ));
        mr_store.update_book(mk_book(
            ExchangeId::Binance,
            "ARB/USDT",
            InstrumentType::Perp,
            vec![(arb_d - dec!(0.0001), dec!(10000))],
            vec![(arb_d + dec!(0.0001), dec!(10000))],
            ts,
        ));
        let _ = mr_tracker.sample_universe(&syms, &mr_store, &cfg.exchanges, ts);
    }
    let stats = mr_tracker
        .compute_pair_cointegration_stats(
            "OP/USDT",
            "ARB/USDT",
            last_op * (-0.065f64).exp(),
            last_arb,
            t0 + 120 * 3_600_000,
        )
        .expect("120h mean-reverting cointegrated pair must produce valid OLS + OU stats");
    assert!(
        stats.ou_half_life_hours >= 2.0 && stats.ou_half_life_hours <= 48.0,
        "recovered OU half-life should be finite and within [2h, 48h], got {}",
        stats.ou_half_life_hours
    );
    let plan_fast = arb_types::ExitPlan::derive_slow_pair_with_half_life(
        dec!(120),
        dec!(28),
        Some(6 * 3_600_000),
    );
    let plan_slow = arb_types::ExitPlan::derive_slow_pair_with_half_life(
        dec!(120),
        dec!(28),
        Some(36 * 3_600_000),
    );
    assert!(
        plan_slow.max_hold_ms > plan_fast.max_hold_ms,
        "slow pair max_hold_ms must scale monotonically with OU half-life"
    );
}

/// 真实环境约束回归 4：1×/2×/3× 手续费压力测试单调性、复式分项 PnL 归因守恒、以及 DSR 与 PBO 过拟合门禁。
#[test]
fn fee_stress_1x_2x_3x_monotonicity_double_entry_attribution_and_dsr_pbo_gate() {
    use arb_strategy::backtest::{
        compute_block_pbo_probability, compute_deflated_sharpe_probability,
    };

    let lab = BacktestAndDecayLab::new();
    let t0 = 1_783_300_000_000i64;
    let mut tape = Vec::new();
    // 构造 4 帧含真实 8h 结算边界的高正费率 Carry 回放，验证 1x/2x/3x 费率压力测试单调性与复式归因守恒
    for step in 0..4i64 {
        let ts = t0 + step * 8 * 3_600_000;
        tape.push(HistoricalMarketTick {
            timestamp_ms: ts,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Binance,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(100.00),
            buy_ask: dec!(100.02),
            buy_bid_qty: dec!(500),
            buy_ask_qty: dec!(500),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Perp,
            sell_bid: dec!(100.04),
            sell_ask: dec!(100.06),
            sell_bid_qty: dec!(500),
            sell_ask_qty: dec!(500),
            funding_rate_bps: dec!(25.0),
            ..Default::default()
        });
    }

    let [rep_1x, rep_2x, rep_3x] = lab.run_fee_stress_suite(
        BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: AlgorithmId::DerivativesFundingLifecycle
                .archetype_key()
                .to_string(),
            initial_capital_usd: dec!(10_000),
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(5.0),
            network_latency_ms: 0,
            fee_bps_per_leg: dec!(5.0),
            ticks_count: tape.len(),
        },
        &tape,
    );
    assert!(
        rep_1x.net_pnl_usd >= rep_2x.net_pnl_usd && rep_2x.net_pnl_usd >= rep_3x.net_pnl_usd,
        "1x/2x/3x fee stress must be monotonically non-increasing: 1x={}, 2x={}, 3x={}",
        rep_1x.net_pnl_usd,
        rep_2x.net_pnl_usd,
        rep_3x.net_pnl_usd
    );
    for rep in [&rep_1x, &rep_2x, &rep_3x] {
        assert!(
            rep.pnl_attribution.is_conserved(rep.net_pnl_usd, dec!(0.02)),
            "BacktestReport pnl_attribution must conserve net_pnl_usd: attr={}, net={}",
            rep.pnl_attribution.total_net_pnl_usd(),
            rep.net_pnl_usd
        );
    }

    // DSR 多重试验惩罚：同一收益序列在 n_trials=100 下的折减夏普概率必须严格低于 n_trials=1
    let sample_returns = vec![
        0.0020, 0.0018, -0.0005, 0.0022, 0.0015, 0.0019, -0.0004, 0.0021, 0.0017, 0.0016,
    ];
    let dsr_single = compute_deflated_sharpe_probability(&sample_returns, 1);
    let dsr_many = compute_deflated_sharpe_probability(&sample_returns, 100);
    assert!(
        dsr_single > dsr_many,
        "DSR must strictly penalize multiple testing: single={}, many={}",
        dsr_single,
        dsr_many
    );

    // PBO 过拟合检测：样本内排名前半的策略在样本外全部跌至中位数及以下时，PBO 必须 > 0.45
    let overfit_pairs = vec![
        (2.8, -0.4),
        (2.4, -0.2),
        (0.5, 1.4),
        (0.2, 1.6),
    ];
    let pbo = compute_block_pbo_probability(&overfit_pairs);
    assert!(
        pbo > 0.45,
        "Overfit IS-winners collapsing OOS must trigger PBO > 0.45, got {}",
        pbo
    );
}

/// 真实环境约束回归 5：缺失稳定币汇率或标的价格时严格返回 `None`（Fail-Closed），严禁静默回退 `0` 或 `1.0`。
#[test]
fn missing_fx_or_price_fails_closed_without_zero_or_one_fallback() {
    let store = MarketStore::new();
    let t0 = 1_783_400_000_000i64;

    // 1. 未注入 USDC/USDT 盘口时，Hyperliquid Perp（USDC 结算）与非 USDT 计价币种必须返回 None，而 Hyperliquid Spot USDT0 保持 1.0
    assert!(
        store
            .try_venue_quote_to_usdt_rate_at(
                ExchangeId::Hyperliquid,
                "SOL/USDT",
                InstrumentType::Perp,
                t0,
            )
            .is_none(),
        "Hyperliquid Perp USDC settlement without fresh USDC/USDT book must return None (never 1.0)"
    );
    assert_eq!(
        store.try_venue_quote_to_usdt_rate_at(
            ExchangeId::Hyperliquid,
            "BTC/USDT",
            InstrumentType::Spot,
            t0,
        ),
        Some(Decimal::ONE),
        "Hyperliquid Spot BTC/USDT (USDT0) must resolve quote FX = 1.0"
    );
    assert!(
        store
            .try_venue_quote_to_usdt_rate_at(
                ExchangeId::Binance,
                "ETH/BTC",
                InstrumentType::Spot,
                t0,
            )
            .is_none(),
        "Non-USDT quote pair without BTC/USDT book must return None (never 1.0)"
    );

    // 2. 注入过期 USDC/USDT 实时盘口（超过 MAX_FRESH_FX_PEG_AGE_MS=120s）后依然必须 Fail-Closed 返回 None
    let mut stale_usdc_book = mk_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(100_000))],
        vec![(dec!(1.0001), dec!(100_000))],
        t0 - 125_000,
    );
    stale_usdc_book.source = FeedSource::LiveWs;
    store.update_book(stale_usdc_book);
    assert!(
        store
            .try_venue_quote_to_usdt_rate_at(
                ExchangeId::Hyperliquid,
                "SOL/USDT",
                InstrumentType::Perp,
                t0,
            )
            .is_none(),
        "Stale USDC/USDT book must Fail-Closed"
    );

    // 3. 组合集中度快照在缺少现价盘口时必须返回 Err，而不是把未估值仓位静默当 0 放行
    let cfg = SystemConfig::default();
    let enabled = cfg.exchanges.enabled_exchanges();
    let portfolio = AccountPortfolio::new_paper(&cfg.paper, &enabled);
    portfolio.apply_fill(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        Side::Buy,
        dec!(25),
        dec!(100),
        Decimal::ZERO,
    );
    assert!(
        portfolio.try_concentration_snapshot(&store).is_err(),
        "AccountPortfolio::try_concentration_snapshot must Fail-Closed when perp position price is missing"
    );
}

#[test]
fn per_symbol_zero_fee_override_unlocks_stablecoin_bridge_signal_without_affecting_baseline_pairs() {
    let mut cfg = SystemConfig::default();
    assert_eq!(
        cfg.exchanges
            .fee_bps_for(ExchangeId::Binance, "USDC/USDT", InstrumentType::Spot, false),
        dec!(10.0)
    );
    assert_eq!(
        cfg.exchanges
            .fee_bps_for(ExchangeId::Hotcoin, "BTC/USDT", InstrumentType::Spot, true),
        dec!(20.0)
    );

    cfg.exchanges.binance.set_symbol_overrides(&[
        arb_types::SymbolFeeOverride {
            symbol: "USDC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            maker_bps: Decimal::ZERO,
            taker_bps: Decimal::ZERO,
            origin: arb_types::FeeRateOrigin::ExchangeApi,
            updated_at_ms: 1_780_000_000_000,
        },
    ]);
    assert_eq!(
        cfg.exchanges
            .fee_bps_for(ExchangeId::Binance, "USDC/USDT", InstrumentType::Spot, false),
        Decimal::ZERO
    );
    assert_eq!(
        cfg.exchanges
            .fee_bps_for(ExchangeId::Binance, "usdc/usdt", InstrumentType::Spot, true),
        Decimal::ZERO
    );
    assert_eq!(
        cfg.exchanges
            .fee_bps_for(ExchangeId::Binance, "BTC/USDT", InstrumentType::Spot, false),
        dec!(10.0),
        "unoverridden pair must keep account baseline fee"
    );
}

/// Wave 2A 审计项 1.2a：`LeadLagMakerBasisMr` 宽点差外侧非穿透与均值校准防毒流拒单，且正信号完整计入 Taker 平仓费与多档 L2 VWAP 冲击。
#[test]
fn wave2a_lead_lag_maker_basis_mr_blocks_wide_spread_toxic_flow_and_charges_taker_exit_vwap() {
    let detector = SpatialArbitrageStrategy::dynamic();
    let store = MarketStore::new();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.okx.enabled = false;
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.hyperliquid.enabled = false;
    cfg.exchanges.hotcoin.enabled = true;
    cfg.exchanges.binance.enabled = true;
    cfg.exchanges.hotcoin.perp_maker_fee_bps = Some(dec!(1.0));
    cfg.exchanges.hotcoin.perp_taker_fee_bps = dec!(4.5);
    cfg.exchanges.binance.perp_taker_fee_bps = dec!(4.0);
    cfg.strategies.spatial.min_net_spread_bps = dec!(3.0);
    cfg.strategies.spatial.slippage_buffer_bps = dec!(1.5);
    cfg.strategies.spatial.target_notional_usd = dec!(500);

    let now = 1_785_000_000_000i64;
    // 注入微弱稳定历史基差（均值 ~0 bps，极小波动以放大 Z-Score 灵敏度）
    let baseline: Vec<Decimal> = (0..20)
        .map(|i| if i % 2 == 0 { dec!(0.2) } else { dec!(-0.2) })
        .collect();
    detector.seed_spread_history(
        ExchangeId::Hotcoin,
        ExchangeId::Binance,
        "SOL/USDT",
        &baseline,
        now - 60_000,
    );
    detector.seed_spread_history(
        ExchangeId::Binance,
        ExchangeId::Hotcoin,
        "SOL/USDT",
        &baseline,
        now - 60_000,
    );

    // 1. 对抗场景（从盘 20 bps 点差 <= 22 bps 上限，但主盘对冲买价落入从盘点差内部）：
    //    从盘 Hotcoin 报价 [99.95, 100.15]（点差 20 bps <= MAX_MAKER_BOOK_SPREAD_BPS，mid = 100.05），
    //    主盘 Binance 报价 [99.97, 99.99]（mid = 99.98，mid 基差 +7 bps，Z-Score > 2.0）。
    //    虽然名义挂卖单 maker_ask=100.15 > Binance ask=99.99（表面有 +16 bps 空间），
    //    但主盘对冲买价 99.99 >= 从盘外侧买一 m_bid_outer=99.95（落入从盘点差内部），必须由跨点差外侧护栏拦截！
    store.update_book(mk_l2_book(
        ExchangeId::Hotcoin,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(99.95),
        dec!(100.15),
        dec!(500),
        dec!(500),
        now,
    ));
    store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(99.97),
        dec!(99.99),
        dec!(500),
        dec!(500),
        now,
    ));
    let pf = AccountPortfolio::new_paper(&cfg.paper, &[ExchangeId::Hotcoin, ExchangeId::Binance]);
    let toxic_blocked = detector.evaluate_algorithm_with_specs(
        AlgorithmId::LeadLagMakerBasisMr,
        &cfg,
        &["SOL/USDT".to_string()],
        &store,
        Some(&pf),
        Some(&TestDefaultSpecProvider),
        now,
    );
    assert!(
        toxic_blocked.is_empty(),
        "LeadLagMakerBasisMr MUST block passive quoting when anchor hedge price sits inside follower's spread: got {:?}",
        toxic_blocked
    );

    // 2. 合法跨点差外侧偏离（带 5 档薄顶 L2 滑点，满足 MIN_MULTI_LEVEL_L2_DEPTH = 5）：
    //    从盘 Hotcoin 整体偏高 [100.80, 100.84]（点差 4 bps <= 22 bps，外侧买一 100.80），主盘 Binance 位于 [99.96, 100.00]（首档仅 0.5 SOL，次档退让）。
    //    此时主盘对冲买价严格低于从盘外侧买一 100.80 且满足均值校准与安全边际，必须放行并完整计入双腿 Taker 平仓费与多档 L2 冲击！
    store.update_book(mk_book(
        ExchangeId::Hotcoin,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![
            (dec!(100.80), dec!(0.5)),
            (dec!(100.77), dec!(50)),
            (dec!(100.75), dec!(50)),
            (dec!(100.72), dec!(50)),
            (dec!(100.70), dec!(50)),
        ],
        vec![
            (dec!(100.84), dec!(0.5)),
            (dec!(100.87), dec!(50)),
            (dec!(100.89), dec!(50)),
            (dec!(100.92), dec!(50)),
            (dec!(100.95), dec!(50)),
        ],
        now + 5_000,
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![
            (dec!(99.96), dec!(0.5)),
            (dec!(99.94), dec!(50)),
            (dec!(99.92), dec!(50)),
            (dec!(99.90), dec!(50)),
            (dec!(99.88), dec!(50)),
        ],
        vec![
            (dec!(100.00), dec!(0.5)),
            (dec!(100.02), dec!(50)),
            (dec!(100.04), dec!(50)),
            (dec!(100.06), dec!(50)),
            (dec!(100.08), dec!(50)),
        ],
        now + 5_000,
    ));
    let valid_opps = detector.evaluate_algorithm_with_specs(
        AlgorithmId::LeadLagMakerBasisMr,
        &cfg,
        &["SOL/USDT".to_string()],
        &store,
        Some(&pf),
        Some(&TestDefaultSpecProvider),
        now + 5_000,
    );
    let sell_maker = valid_opps
        .iter()
        .find(|o| o.legs[0].exchange == ExchangeId::Hotcoin && o.legs[0].side == Side::Sell)
        .expect("Valid outer-side dislocated LeadLagMakerBasisMr Sell maker opportunity must fire");
    let cb = sell_maker
        .cost_breakdown
        .expect("LeadLagMakerBasisMr must attach full RoundTripCost");
    assert_eq!(
        cb.exit_fee_bps,
        dec!(8.5),
        "Exit fee must include BOTH legs' real Taker close fees (4.5 + 4.0 = 8.5 bps), never Maker close"
    );
    assert!(
        cb.entry_vwap_impact_bps > Decimal::ZERO && cb.exit_vwap_impact_bps > Decimal::ZERO,
        "Thin top-of-book L2 sweep must record positive entry & exit VWAP impact: {:?}",
        cb
    );
    assert!(
        cb.adverse_selection_bps > cfg.strategies.spatial.slippage_buffer_bps,
        "Adverse selection must combine passive fill toxicity + slippage_buffer_bps: {:?}",
        cb
    );
}

/// Wave 2A 审计项 1.2b：`QuantAsMarketMaker` 远挂单成交概率呈指数衰减（非单调递增、零常数抵消）且被动策略全量计入 Taker 平仓费与平仓 L2 VWAP 冲击。
#[test]
fn wave2a_as_market_maker_exponential_fill_decay_and_passive_taker_exit_costs() {
    use arb_strategy::quant::ranging::compute_as_expected_gross_bps;

    // 1. 验证 A-S 预期毛边际函数 E[Gross(delta)] = (R_rev + delta) * exp(-kappa * delta) 非单调且远端严格衰减趋零
    let rev_bps = dec!(8.0);
    let kappa = 0.085;
    let g_near = compute_as_expected_gross_bps(rev_bps, dec!(4.0), kappa);
    let g_opt = compute_as_expected_gross_bps(rev_bps, dec!(6.0), kappa);
    let g_far = compute_as_expected_gross_bps(rev_bps, dec!(35.0), kappa);
    let g_extreme = compute_as_expected_gross_bps(rev_bps, dec!(90.0), kappa);
    assert!(
        g_near > g_far && g_opt > g_far && g_far > g_extreme && g_extreme < dec!(1.0),
        "A-S expected gross edge must decay exponentially at far quote depths (never grow monotonically): near={}, opt={}, far={}, extreme={}",
        g_near,
        g_opt,
        g_far,
        g_extreme
    );

    // 2. 驱动真实 QuantAlphaEngine 产出 QuantAsMarketMaker 信号，验证 RoundTripCost 含 100% Taker 平仓费、平仓 L2 VWAP 冲击及未抵消的逆向选择项
    let t0 = 1_785_100_000_000i64;
    let store = MarketStore::new();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.okx.enabled = false;
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.hotcoin.enabled = false;
    cfg.exchanges.hyperliquid.enabled = false;
    cfg.exchanges.binance.enabled = true;
    cfg.exchanges.binance.perp_maker_fee_bps = Some(dec!(0.5));
    cfg.exchanges.binance.perp_taker_fee_bps = dec!(2.5);
    let pf = AccountPortfolio::new_paper(&cfg.paper, &[ExchangeId::Binance]);
    let quant = QuantAlphaEngine::new();
    let syms = vec!["BTC/USDT".to_string(), "SOL/USDT".to_string()];

    let mut as_opps = Vec::new();
    for step in 0..76i64 {
        let ts = t0 + step * 5_000;
        store.update_book(mk_l2_book(
            ExchangeId::Binance,
            "BTC/USDT",
            InstrumentType::Perp,
            dec!(89998),
            dec!(90002),
            dec!(50),
            dec!(50),
            ts,
        ));
        // 前 75 步每 5s 温和均值回归振幅 ~2.8 bps => 5m 实现波动率 ~22 bps；最后两步在 100.00 平稳停留使当帧瞬时 OFI=0（平稳做市态）
        let mid = if step >= 74 {
            dec!(100.000)
        } else if step % 2 == 0 {
            dec!(100.014)
        } else {
            dec!(99.986)
        };
        // 5 档 L2 深度（满足 FEAT_HAS_L2_DEPTH >= 5 档门槛），首档故意设薄（0.4 SOL），第 2..5 档退让产生 > 0 的 exit_vwap_impact_bps
        store.update_book(mk_book(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![
                (mid - dec!(0.01), dec!(0.4)),
                (mid - dec!(0.025), dec!(200)),
                (mid - dec!(0.04), dec!(200)),
                (mid - dec!(0.055), dec!(200)),
                (mid - dec!(0.07), dec!(200)),
            ],
            vec![
                (mid + dec!(0.01), dec!(0.4)),
                (mid + dec!(0.025), dec!(200)),
                (mid + dec!(0.04), dec!(200)),
                (mid + dec!(0.055), dec!(200)),
                (mid + dec!(0.07), dec!(200)),
            ],
            ts,
        ));
        as_opps = quant.evaluate_for_algorithm_with_specs(
            AlgorithmId::QuantAsMarketMaker,
            &syms,
            &store,
            &cfg.exchanges,
            &pf,
            Some(&TestDefaultSpecProvider),
            ts,
        );
    }
    assert!(
        !as_opps.is_empty(),
        "QuantAsMarketMaker must emit calm-regime passive quotes when post-decay net edge clears cost"
    );
    for opp in &as_opps {
        let cb = opp
            .cost_breakdown
            .expect("QuantAsMarketMaker must populate RoundTripCost");
        assert_eq!(cb.entry_fee_bps, dec!(0.5));
        assert_eq!(
            cb.exit_fee_bps,
            dec!(2.5),
            "Passive entry strategy MUST charge 100% Taker exit fee (2.5 bps), never Maker exit fee"
        );
        assert!(
            cb.exit_vwap_impact_bps > Decimal::ZERO,
            "Opposite-side Taker exit L2 sweep on thin top level must record positive exit_vwap_impact_bps: {:?}",
            cb
        );
        assert!(
            cb.adverse_selection_bps >= dec!(2.0),
            "Adverse selection cost must remain positive without cancelling out in gross_bps"
        );
        assert_eq!(
            (opp.raw_spread_bps - cb.total_bps()).round_dp(4),
            opp.factor_score_bps
        );
    }
}

/// Wave 2A 审计项 1.2c：现货三角套利剔除未动用冻结中间币碎股假利润、缺失/非法 `spot_spec` 时 Fail-Closed 返回 `None`、1 档 BBO 强制 50% 深度截断与冲击惩罚。
#[test]
fn wave2a_triangular_excludes_freeze_dust_fails_closed_without_spec_and_caps_1lvl_bbo() {
    let now = 1_785_200_000_000i64;
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.okx.enabled = false;
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.hotcoin.enabled = false;
    cfg.exchanges.hyperliquid.enabled = false;
    cfg.exchanges.binance.taker_fee_bps = dec!(10.0); // 3 腿合计 30 bps 手续费
    let syms = vec![
        "FDUSD/USDT".to_string(),
        "BTC/FDUSD".to_string(),
        "BTC/USDT".to_string(),
    ];
    cfg.strategies.triangular.cycles = discover_cycles_from_symbols(&syms, &["USDT", "FDUSD"]);
    cfg.strategies.triangular.target_notional_usd = dec!(1000);
    cfg.strategies.triangular.min_net_profit_bps = dec!(2.0);

    // 1. 冻结残渣假利润拦截测试：
    //    构造 +42 bps 毛汇率差（BTC/USDT bid = 100,420）。手续费 30 bps 后，若把第 2 跳预留的 +25 bps 未动用 FDUSD 碎股（~$2.49 < $5 min_notional）
    //    当成已变现 USDT 加回，会误判 +12 bps 假利润；剔除冻结碎股后真实回到 USDT 的金额仅 ~998.7 USDT (< 1,000 USDT)，必须严格拒单！
    let dust_store = MarketStore::new();
    dust_store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "FDUSD/USDT",
        InstrumentType::Spot,
        dec!(0.9999),
        dec!(1.0000),
        dec!(200_000),
        dec!(200_000),
        now,
    ));
    dust_store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "BTC/FDUSD",
        InstrumentType::Spot,
        dec!(99_990),
        dec!(100_000),
        dec!(25),
        dec!(25),
        now,
    ));
    dust_store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        dec!(100_420),
        dec!(100_430),
        dec!(25),
        dec!(25),
        now,
    ));
    let dust_opps = TriangularArbitrageStrategy::evaluate_with_specs(
        &cfg.strategies.triangular,
        &dust_store,
        &cfg.exchanges,
        Some(&TestDefaultSpecProvider),
        now,
    );
    assert!(
        dust_opps.is_empty(),
        "Unspent sequential-buy intermediate freeze dust (~$2.49 FDUSD) MUST NOT be counted as realized USDT profit: got {:?}",
        dust_opps
    );

    // 2. 提升至真实可盈利盘口（BTC/USDT bid = 100,800，净到账 USDT > 1,000），验证缺失或非法 spot_spec 100% Fail-Closed
    dust_store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        dec!(100_800),
        dec!(100_810),
        dec!(25),
        dec!(25),
        now + 10,
    ));
    let no_provider_opps = TriangularArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.triangular,
        &dust_store,
        &cfg.exchanges,
        now + 10,
    );
    assert!(
        no_provider_opps.is_empty(),
        "Missing spec_provider (None) MUST Fail-Closed with 0 signals (no 8-decimal fallback)"
    );

    let mut partial_specs: HashMap<(ExchangeId, String, InstrumentType), StrategyMarketSpec> =
        HashMap::new();
    partial_specs.insert(
        (ExchangeId::Binance, "FDUSD/USDT".to_string(), InstrumentType::Spot),
        StrategyMarketSpec::new(dec!(0.0001), dec!(0.1), dec!(0.1), dec!(5.0), Decimal::ONE),
    );
    partial_specs.insert(
        (ExchangeId::Binance, "BTC/FDUSD".to_string(), InstrumentType::Spot),
        StrategyMarketSpec::new(dec!(0.01), dec!(0.00001), dec!(0.00001), dec!(5.0), Decimal::ONE),
    );
    // 故意缺失第 3 腿 BTC/USDT 规格 -> Fail-Closed
    assert!(
        TriangularArbitrageStrategy::evaluate_with_specs(
            &cfg.strategies.triangular,
            &dust_store,
            &cfg.exchanges,
            Some(&partial_specs),
            now + 10,
        )
        .is_empty(),
        "Missing 3rd-leg spot_spec MUST Fail-Closed"
    );

    // 注入非法零步长或零 min_notional 规格 -> Fail-Closed
    for bad_spec in [
        StrategyMarketSpec::new(dec!(0.01), Decimal::ZERO, dec!(0.00001), dec!(5.0), Decimal::ONE),
        StrategyMarketSpec::new(Decimal::ZERO, dec!(0.00001), dec!(0.00001), dec!(5.0), Decimal::ONE),
        StrategyMarketSpec::new(dec!(0.01), dec!(0.00001), dec!(0.00001), Decimal::ZERO, Decimal::ONE),
    ] {
        let mut bad_map = partial_specs.clone();
        bad_map.insert(
            (ExchangeId::Binance, "BTC/USDT".to_string(), InstrumentType::Spot),
            bad_spec,
        );
        assert!(
            TriangularArbitrageStrategy::evaluate_with_specs(
                &cfg.strategies.triangular,
                &dust_store,
                &cfg.exchanges,
                Some(&bad_map),
                now + 10,
            )
            .is_empty(),
            "Invalid spot_spec {:?} MUST Fail-Closed",
            bad_spec
        );
    }

    // 3. 1 档 BBO 降级盘口：在 101,300 (+130 bps) 汇率差下，首档仅 1,200 FDUSD 时必须截断至 50% (<= $600)，
    //    且扣减 3 腿未观测冲击惩罚后净基点严格低于相同顶价的完整多档 L2 盘口！
    dust_store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        dec!(101_300),
        dec!(101_310),
        dec!(25),
        dec!(25),
        now + 20,
    ));
    dust_store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "FDUSD/USDT",
        InstrumentType::Spot,
        dec!(0.9999),
        dec!(1.0000),
        dec!(200_000),
        dec!(200_000),
        now + 20,
    ));
    dust_store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "BTC/FDUSD",
        InstrumentType::Spot,
        dec!(99_990),
        dec!(100_000),
        dec!(25),
        dec!(25),
        now + 20,
    ));
    let l2_opp = TriangularArbitrageStrategy::evaluate_with_specs(
        &cfg.strategies.triangular,
        &dust_store,
        &cfg.exchanges,
        Some(&TestDefaultSpecProvider),
        now + 20,
    )
    .into_iter()
    .find(|o| o.legs[0].symbol == "FDUSD/USDT")
    .expect("Valid 5-level L2 triangular cycle must fire");

    let bbo_store = MarketStore::new();
    bbo_store.update_book(mk_book(
        ExchangeId::Binance,
        "FDUSD/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(1200))],
        vec![(dec!(1.0000), dec!(1200))],
        now + 20,
    ));
    bbo_store.update_book(mk_book(
        ExchangeId::Binance,
        "BTC/FDUSD",
        InstrumentType::Spot,
        vec![(dec!(99_990), dec!(5))],
        vec![(dec!(100_000), dec!(5))],
        now + 20,
    ));
    bbo_store.update_book(mk_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(101_300), dec!(5))],
        vec![(dec!(101_310), dec!(5))],
        now + 20,
    ));
    let bbo_opps = TriangularArbitrageStrategy::evaluate_with_specs(
        &cfg.strategies.triangular,
        &bbo_store,
        &cfg.exchanges,
        Some(&TestDefaultSpecProvider),
        now + 20,
    );
    let bbo_opp = bbo_opps
        .iter()
        .find(|o| o.legs[0].symbol == "FDUSD/USDT")
        .expect("1-level BBO cycle with 130 bps edge should fire at capped 50% size");
    assert_eq!(
        bbo_opp.legs[0].quantity,
        dec!(600),
        "1-level BBO top-1 depth (1,200 FDUSD) MUST be strictly capped to 50% (600 FDUSD)"
    );
    assert!(
        bbo_opp.notional_usd <= dec!(605),
        "1-level BBO notional (with unobserved impact drag) must reflect 50% cap (~$600), got {}",
        bbo_opp.notional_usd
    );
    assert!(
        bbo_opp.factor_score_bps < l2_opp.factor_score_bps,
        "1-level BBO opportunity ({} bps) must pay unobserved depth impact penalty vs full L2 ({} bps)",
        bbo_opp.factor_score_bps,
        l2_opp.factor_score_bps
    );
}

/// Wave 2A 审计项 1.2d：配对统计套利在 $\beta = 1.8$ 时双腿总部署名义本金分母统一（`notional_usd * factor_score_bps / 10_000 == 真实美元净利`）。
#[test]
fn wave2a_pair_stat_arb_beta_1_8_denominator_conservation_and_backtest_parity() {
    let t0 = 1_785_300_000_000i64;
    let store = MarketStore::new();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.okx.enabled = false;
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.hotcoin.enabled = false;
    cfg.exchanges.hyperliquid.enabled = false;
    cfg.exchanges.binance.enabled = true;
    cfg.exchanges.binance.perp_taker_fee_bps = dec!(3.0);
    let pf = AccountPortfolio::new_paper(&cfg.paper, &[ExchangeId::Binance]);
    let quant = QuantAlphaEngine::new();
    let syms = vec!["OP/USDT".to_string(), "ARB/USDT".to_string()];

    // 构造真实 OLS 协整斜率 beta = 1.80 的 105 小时序列：log(OP) ~ const + 1.80 * common + resid, log(ARB) ~ 1.00 * common
    let mut resid = 0.0f64;
    let mut rng_state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut last_common = 0.0f64;
    for h in 0..105i64 {
        let ts = t0 + h * 3_600_000;
        let common = 0.06 * ((h as f64) * 0.13).sin();
        last_common = common;
        rng_state = rng_state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let u = (((rng_state >> 32) as f64) / (u32::MAX as f64)) * 2.0 - 1.0;
        resid = 0.88 * resid + 0.005 * u;
        let last_arb = (1.0 * common.exp()).max(0.2);
        let last_op = (2.0 * (1.80 * common + resid).exp()).max(0.2);
        let op_px = Decimal::from_f64_retain(last_op).unwrap().round_dp(4);
        let arb_px = Decimal::from_f64_retain(last_arb).unwrap().round_dp(4);
        for (sym, px) in [("OP/USDT", op_px), ("ARB/USDT", arb_px)] {
            store.update_book(mk_l2_book(
                ExchangeId::Binance,
                sym,
                InstrumentType::Perp,
                px - dec!(0.0001),
                px + dec!(0.0001),
                dec!(35_000),
                dec!(35_000),
                ts,
            ));
        }
        let _ = quant.evaluate_for_algorithm_with_specs(
            AlgorithmId::QuantPairMeanReversion,
            &syms,
            &store,
            &cfg.exchanges,
            &pf,
            Some(&TestDefaultSpecProvider),
            ts,
        );
    }

    // 先在 t_pre 锚定零残差公允值，65s 后注入 -1.48% (-148 bps <= 170 bps 1m 闪崩上限) 协整偏离，触发 Long OP + Short ~1.8x ARB
    let pre_ts = t0 + 105 * 3_600_000;
    let fair_op = 2.0 * (1.80 * last_common).exp();
    let fair_arb = 1.0 * last_common.exp();
    let fair_op_dec = Decimal::from_f64_retain(fair_op).unwrap().round_dp(4);
    let fair_arb_dec = Decimal::from_f64_retain(fair_arb).unwrap().round_dp(4);
    for (sym, px) in [("OP/USDT", fair_op_dec), ("ARB/USDT", fair_arb_dec)] {
        store.update_book(mk_l2_book(
            ExchangeId::Binance,
            sym,
            InstrumentType::Perp,
            px - dec!(0.0001),
            px + dec!(0.0001),
            dec!(35_000),
            dec!(35_000),
            pre_ts,
        ));
    }
    let _ = quant.evaluate_for_algorithm_with_specs(
        AlgorithmId::QuantPairMeanReversion,
        &syms,
        &store,
        &cfg.exchanges,
        &pf,
        Some(&TestDefaultSpecProvider),
        pre_ts,
    );

    let sig_ts = pre_ts + 65_000;
    let div_op = Decimal::from_f64_retain(fair_op * 0.9852).unwrap().round_dp(4);
    let div_arb = fair_arb_dec;
    for (sym, px) in [("OP/USDT", div_op), ("ARB/USDT", div_arb)] {
        store.update_book(mk_l2_book(
            ExchangeId::Binance,
            sym,
            InstrumentType::Perp,
            px - dec!(0.0001),
            px + dec!(0.0001),
            dec!(35_000),
            dec!(35_000),
            sig_ts,
        ));
    }
    let opps = quant.evaluate_for_algorithm_with_specs(
        AlgorithmId::QuantPairMeanReversion,
        &syms,
        &store,
        &cfg.exchanges,
        &pf,
        Some(&TestDefaultSpecProvider),
        sig_ts,
    );
    let pair_opp = opps
        .first()
        .expect("Cointegrated pair at beta=1.8 must emit QuantPairMeanReversion on -1.48% dislocation");
    assert_eq!(pair_opp.legs.len(), 2);

    let leg_a_usd = pair_opp.legs[0].quantity * pair_opp.legs[0].expected_price;
    let leg_b_usd = pair_opp.legs[1].quantity * pair_opp.legs[1].expected_price;
    let beta_ratio = leg_b_usd / leg_a_usd;
    assert!(
        beta_ratio > dec!(1.60) && beta_ratio < dec!(2.00),
        "Hedge leg notional ratio must reflect beta ~ 1.8: leg_a=${}, leg_b=${}, ratio={}",
        leg_a_usd,
        leg_b_usd,
        beta_ratio
    );
    assert!(
        (pair_opp.notional_usd - (leg_a_usd + leg_b_usd)).abs() <= dec!(1.0),
        "opp.notional_usd (${}) must equal 2-leg deployed gross notional leg_a + leg_b (${})",
        pair_opp.notional_usd,
        leg_a_usd + leg_b_usd
    );

    let cb = pair_opp
        .cost_breakdown
        .expect("QuantPairMeanReversion must carry unified RoundTripCost");
    assert!(
        (pair_opp.estimated_cost_bps - cb.total_bps()).abs() <= dec!(0.02),
        "estimated_cost_bps ({}) must match cost_breakdown.total_bps() ({})",
        pair_opp.estimated_cost_bps,
        cb.total_bps()
    );
    let net_from_parts_usd =
        pair_opp.notional_usd * (pair_opp.raw_spread_bps - pair_opp.estimated_cost_bps) / dec!(10000);
    let net_from_score_usd = pair_opp.notional_usd * pair_opp.factor_score_bps / dec!(10000);
    assert!(
        (net_from_parts_usd - net_from_score_usd).abs() <= dec!(0.02),
        "notional_usd * net_bps / 10_000 (${}) must equal exact 2-leg expected USD net profit (${})",
        net_from_score_usd,
        net_from_parts_usd
    );
    // 单腿往返费 6 bps（2 * 3 bps）+ 点差与资金成本，统一以双腿总名义本金作分母后单双腿加权成本约 7.5..12 bps（绝非翻倍双算）
    assert!(
        pair_opp.estimated_cost_bps >= dec!(6.0) && pair_opp.estimated_cost_bps <= dec!(16.0),
        "Unified total-notional cost_bps must be weighted (~8 bps), never 2x double-summed: got {}",
        pair_opp.estimated_cost_bps
    );
}

/// Wave 2A 审计项 1.4 & 5.4：回测有限 `AccountPortfolio` 单向搬砖耗尽自动拒单、跨币延迟帧禁止 `0ms` 偷跑、5s 僵尸盘口拒单与 GBDT 未来模型阻断。
#[test]
fn wave2a_backtest_finite_portfolio_depletion_cross_symbol_causal_latency_zombie_book_and_future_gbdt() {
    let lab = BacktestAndDecayLab::new();
    let t0 = 1_785_400_000_000i64;

    // 1. 单向跨所现货搬砖耗尽有限余额后自动拒单，直至反向回流恢复容量：
    //    initial_capital_usd = $4,000（Okx 与 Binance 各分 $2,000 => 每所 $1,000 USDT + ~$1,000 SOL），单笔 $600。
    //    连续 8 帧同向 Okx Buy -> Binance Sell：第 1 笔成交 ~$600 后 Okx 仅剩 ~$400 USDT (< $600)，后续 7 帧必须全部被 AccountPortfolio 拒单！
    let mut one_way_tape: Vec<HistoricalMarketTick> = (0..8i64)
        .map(|i| {
            HistoricalMarketTick {
                timestamp_ms: t0 + i * 1_000,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Spot,
                buy_bid: dec!(99.45),
                buy_ask: dec!(99.50),
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Spot,
                sell_bid: dec!(100.30),
                sell_ask: dec!(100.35),
                ..Default::default()
            }
            .with_explicit_five_level_l2()
        })
        .collect();
    let req_deplete = BacktestRequest {
        symbol: "SOL/USDT".to_string(),
        archetype: "spatial_taker_taker".to_string(),
        initial_capital_usd: dec!(4_000),
        order_notional_usd: dec!(600),
        min_net_spread_bps: dec!(5),
        network_latency_ms: 0,
        fee_bps_per_leg: dec!(4),
        ticks_count: 20,
    };
    let one_way_rep = lab.run_historical_tick_replay(req_deplete.clone(), &one_way_tape);
    assert_eq!(
        one_way_rep.executed_trades, 1,
        "Finite AccountPortfolio ($1,000 USDT on Okx) with $600 order size MUST execute only 1 one-way trade and reject the remaining 7 frames, got {}",
        one_way_rep.executed_trades
    );

    // 追加反向回流帧（Binance Buy -> Okx Sell）：反向搬砖将 USDT 回流至 Okx、SOL 回流至 Binance，随后正向搬砖再次解锁成交！
    one_way_tape.push(
        HistoricalMarketTick {
            timestamp_ms: t0 + 9_000,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Binance,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(99.45),
            buy_ask: dec!(99.50),
            sell_exchange: ExchangeId::Okx,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(100.30),
            sell_ask: dec!(100.35),
            ..Default::default()
        }
        .with_explicit_five_level_l2(),
    );
    one_way_tape.push(
        HistoricalMarketTick {
            timestamp_ms: t0 + 10_000,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(99.45),
            buy_ask: dec!(99.50),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(100.30),
            sell_ask: dec!(100.35),
            ..Default::default()
        }
        .with_explicit_five_level_l2(),
    );
    let rebalanced_rep = lab.run_historical_tick_replay(req_deplete, &one_way_tape);
    assert_eq!(
        rebalanced_rep.executed_trades, 3,
        "Reverse rebalance trade must restore Okx USDT & Binance SOL balances to unlock subsequent forward trade"
    );

    // 2. 跨币混排延迟帧隔离（network_latency_ms = 50ms）：
    //    t=1,000ms 时 SOL/USDT 出现套利信号；t=1,010ms (<50ms) 与 t=1,060ms (>=50ms) 仅有 ETH/USDT 跳动，
    //    SOL/USDT 直到 t=1,080ms 才更新且价差已消失。绝不允许 ETH/USDT 的 Tick 让 SOL/USDT 偷跑成交在 t=1,000ms 的旧盘口！
    let cross_sym_latency_tape = vec![
        HistoricalMarketTick {
            timestamp_ms: 1_000,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(99.40),
            buy_ask: dec!(99.45),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(100.20),
            sell_ask: dec!(100.25),
            ..Default::default()
        }
        .with_explicit_five_level_l2(),
        HistoricalMarketTick {
            timestamp_ms: 1_010,
            symbol: "ETH/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(3399),
            buy_ask: dec!(3400),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(3399),
            sell_ask: dec!(3400),
            ..Default::default()
        }
        .with_explicit_five_level_l2(),
        HistoricalMarketTick {
            timestamp_ms: 1_060,
            symbol: "ETH/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(3399),
            buy_ask: dec!(3400),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(3399),
            sell_ask: dec!(3400),
            ..Default::default()
        }
        .with_explicit_five_level_l2(),
        HistoricalMarketTick {
            timestamp_ms: 1_080,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(101.10),
            buy_ask: dec!(101.15), // +170 bps above expected 99.45 -> Buy IOC misses
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(98.50), // -170 bps below expected 100.20 -> Sell IOC also misses
            sell_ask: dec!(98.55),
            ..Default::default()
        }
        .with_explicit_five_level_l2(),
    ];
    let cross_rep = lab.run_historical_tick_replay(
        BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: "spatial_taker_taker".to_string(),
            initial_capital_usd: dec!(50_000),
            order_notional_usd: dec!(500),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 50,
            fee_bps_per_leg: dec!(4),
            ticks_count: 10,
        },
        &cross_sym_latency_tape,
    );
    assert_eq!(cross_rep.total_signals, 1);
    assert_eq!(
        cross_rep.executed_trades, 0,
        "ETH/USDT ticks at +10ms/+60ms MUST NEVER let SOL/USDT match on its 0ms pre-latency book"
    );

    // 3. 5,000ms 因果盘口过期校验（终结僵尸死盘口套利）：
    //    ETH/BTC 在 t=50,000ms 更新后断流，t=56,500ms（滞后 6,500ms > 5,000ms）BTC/USDT 与 ETH/USDT 出现表面暴利汇率差，必须拒单！
    let zombie_tri_lab = BacktestAndDecayLab::new();
    zombie_tri_lab.bind_spec_provider(Arc::new(TestDefaultSpecProvider));
    let zombie_tape = vec![
        HistoricalMarketTick {
            timestamp_ms: 50_000,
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
        }
        .with_explicit_five_level_l2(),
        HistoricalMarketTick {
            timestamp_ms: 56_500,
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
        }
        .with_explicit_five_level_l2(),
        HistoricalMarketTick {
            timestamp_ms: 56_500,
            symbol: "ETH/USDT".to_string(),
            buy_exchange: ExchangeId::Binance,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(4_120),
            buy_ask: dec!(4_125),
            sell_exchange: ExchangeId::Okx,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(4_120),
            sell_ask: dec!(4_125),
            ..Default::default()
        }
        .with_explicit_five_level_l2(),
    ];
    let zombie_rep = zombie_tri_lab.run_historical_tick_replay(
        BacktestRequest {
            symbol: "BTC/USDT".to_string(),
            archetype: "auto_graph_triangular".to_string(),
            initial_capital_usd: dec!(50_000),
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(2),
            network_latency_ms: 0,
            fee_bps_per_leg: dec!(2),
            ticks_count: 10,
        },
        &zombie_tape,
    );
    assert_eq!(
        zombie_rep.executed_trades, 0,
        "6,500ms stale ETH/BTC zombie book (> 5,000ms threshold) MUST produce 0 executions"
    );

    // 4. GBDT 未来模型前视泄漏阻断：当 trained_up_to_ms 晚于回放时间轴时必须 100% 拒绝使用未来模型推理
    let ml_tape: Vec<HistoricalMarketTick> = build_targeted_tape_for_algorithm(AlgorithmId::QuantMlGbdt)
        .into_iter()
        .map(HistoricalMarketTick::with_explicit_five_level_l2)
        .collect();
    let max_tape_ts = ml_tape.iter().map(|t| t.timestamp_ms).max().unwrap();
    let ml_dir = std::env::temp_dir().join(format!("wave2a_future_gbdt_{}", Uuid::new_v4()));
    let future_trainer = QuantAutoTrainer::new_with_options(ml_dir.clone(), true, 40, 5_000, 60_000);
    let future_gbdt = GbdtModel {
        generation: 1,
        trained_at_ms: max_tape_ts + 3_600_000,
        trained_up_to_ms: max_tape_ts + 3_600_000, // 使用了未来 1 小时的数据训练！
        learning_rate: 0.5,
        entry_threshold_bps: 6.0,
        base_long_bps: 18.0,
        base_short_bps: -5.0,
        long_trees: vec![FlatGbdtTree {
            nodes: vec![GbdtNode {
                feature_idx: -1,
                threshold: 0.0,
                left_child: 0,
                right_child: 0,
                leaf_value: 25.0,
                nan_goes_left: false,
            }],
        }],
        short_trees: Vec::new(),
        oos_win_rate_pct: 68.0,
        oos_avg_net_bps: 12.0,
        oos_ic: 0.11,
        oos_signals: 20,
        oos_t_stat: 3.80,
        top_features: Vec::new(),
    };
    future_trainer
        .bind_synthetic_model_for_test(future_gbdt)
        .unwrap();
    let future_lab = BacktestAndDecayLab::new();
    future_lab.bind_ml_trainer(future_trainer);
    let leaked_rep = future_lab.run_historical_tick_replay(
        BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: "quant_ml_gbdt".to_string(),
            initial_capital_usd: dec!(50_000),
            order_notional_usd: dec!(500),
            min_net_spread_bps: dec!(2),
            network_latency_ms: 0,
            fee_bps_per_leg: dec!(2),
            ticks_count: ml_tape.len(),
        },
        &ml_tape,
    );
    assert_eq!(
        leaked_rep.total_signals, 0,
        "Future-trained GBDT model (trained_up_to_ms > replay_ts) MUST emit 0 lookahead signals"
    );
    assert_eq!(leaked_rep.executed_trades, 0);
    let _ = fs::remove_dir_all(&ml_dir);
}

/// Wave 2A 审计项 1.3 & 1.5：K 线初筛指纹完整性、主参考所故障切换重置差分基线、多周期真实时间跨度门禁与实例级参数覆盖。
#[test]
fn wave2a_fingerprint_failover_reset_mtf_true_span_and_instance_param_overrides() {
    use arb_strategy::screening_lab::kline_screening_code_fingerprint;
    use serde_json::json;

    // 1. K 线初筛代码指纹完整性：必须为确定性 "sha256:<64位十六进制>" 摘要（涵盖 indicators_ext.rs 等全目录源码）
    let fp1 = kline_screening_code_fingerprint();
    let fp2 = kline_screening_code_fingerprint();
    assert_eq!(fp1, fp2);
    let hex = fp1
        .strip_prefix("sha256:")
        .expect("fingerprint must carry sha256: prefix");
    assert_eq!(hex.len(), 64);
    assert!(hex.chars().all(|c| c.is_ascii_hexdigit()));

    // 2. 主参考所故障切换（Binance -> Okx）立即重置滚动价格基线，严禁把两家交易所的静态价差伪造成暴涨突破信号！
    let t0 = 1_785_500_000_000i64;
    let store = MarketStore::new();
    let cfg = SystemConfig::paper_sandbox_default();
    let pf = AccountPortfolio::new_paper(&cfg.paper, &cfg.exchanges.enabled_exchanges());
    let mut tracker = RollingFeatureTracker::default();
    let syms = vec!["BTC/USDT".to_string(), "SOL/USDT".to_string()];

    // 前 16 步（0..80s）：Binance 正常报价 SOL = $100.00
    for step in 0..16i64 {
        let ts = t0 + step * 5_000;
        store.update_book(mk_l2_book(
            ExchangeId::Binance,
            "BTC/USDT",
            InstrumentType::Perp,
            dec!(89998),
            dec!(90002),
            dec!(50),
            dec!(50),
            ts,
        ));
        store.update_book(mk_l2_book(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            dec!(99.98),
            dec!(100.02),
            dec!(600),
            dec!(600),
            ts,
        ));
        let _ = tracker.sample_universe(&syms, &store, &cfg.exchanges, ts);
    }

    // t = t0 + 82_000ms（距上次 Binance 更新 7,000ms > 5,000ms，模拟 Binance 断流故障切换至 Okx）：
    // Okx 静态价格为 $104.00（与旧 Binance 相差 +400 bps，但在 Okx 自身横盘不动！）
    let failover_ts = t0 + 82_000;
    store.update_book(mk_l2_book(
        ExchangeId::Okx,
        "BTC/USDT",
        InstrumentType::Perp,
        dec!(89998),
        dec!(90002),
        dec!(50),
        dec!(50),
        failover_ts,
    ));
    store.update_book(mk_l2_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(103.98),
        dec!(104.02),
        dec!(1800),
        dec!(200),
        failover_ts,
    ));
    let snaps = tracker.sample_universe(&syms, &store, &cfg.exchanges, failover_ts);
    let sol_snap = snaps
        .iter()
        .find(|s| s.symbol == "SOL/USDT")
        .expect("SOL/USDT must switch to Okx primary venue");
    assert_eq!(sol_snap.primary_exchange, ExchangeId::Okx);
    assert_eq!(
        sol_snap.bars_count, 1,
        "Primary venue failover (Binance -> Okx) MUST reset rolling bar history to 1"
    );
    assert!(
        sol_snap.ret_1m_bps.is_nan() || sol_snap.ret_1m_bps.abs() < 1.0,
        "Cross-venue static price level difference ($100 -> $104) MUST NOT fabricate +400 bps ret_1m_bps (must reset to NaN/0): got {}",
        sol_snap.ret_1m_bps
    );

    // 同步验证 QuantAlphaEngine 在故障切换当帧绝不误发 QuantVolBreakout 假突破单
    let quant = QuantAlphaEngine::new();
    let store_q = MarketStore::new();
    for step in 0..16i64 {
        let ts = t0 + step * 5_000;
        store_q.update_book(mk_l2_book(
            ExchangeId::Binance,
            "BTC/USDT",
            InstrumentType::Perp,
            dec!(89998),
            dec!(90002),
            dec!(50),
            dec!(50),
            ts,
        ));
        store_q.update_book(mk_l2_book(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            dec!(99.98),
            dec!(100.02),
            dec!(600),
            dec!(600),
            ts,
        ));
        let _ = quant.evaluate_for_algorithm_with_specs(
            AlgorithmId::QuantVolBreakout,
            &syms,
            &store_q,
            &cfg.exchanges,
            &pf,
            None,
            ts,
        );
    }
    store_q.update_book(mk_l2_book(
        ExchangeId::Okx,
        "BTC/USDT",
        InstrumentType::Perp,
        dec!(89998),
        dec!(90002),
        dec!(50),
        dec!(50),
        failover_ts,
    ));
    store_q.update_book(mk_l2_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(103.98),
        dec!(104.02),
        dec!(1800),
        dec!(200),
        failover_ts,
    ));
    let fake_breakouts = quant.evaluate_for_algorithm_with_specs(
        AlgorithmId::QuantVolBreakout,
        &syms,
        &store_q,
        &cfg.exchanges,
        &pf,
        None,
        failover_ts,
    );
    assert!(
        fake_breakouts.is_empty(),
        "Primary venue failover MUST NEVER trigger fake QuantVolBreakout signals"
    );

    // 3. 多周期真实时间跨度门禁：仅预热 12 分钟（即使样本数 >= 25）严禁冒充 15m/30m/1h/4h；预热 18 分钟仅解锁 15m，30m/1h/4h 严格为 NaN
    let mut span_tracker = RollingFeatureTracker::default();
    let span_store = MarketStore::new();
    let sol_only = vec!["SOL/USDT".to_string()];
    for i in 0..25i64 {
        let ts = t0 + i * 30_000; // 24 * 30s = 12.0 分钟 (< 13.5m)
        span_store.update_book(mk_l2_book(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            dec!(100.00) + Decimal::from(i) * dec!(0.05),
            dec!(100.04) + Decimal::from(i) * dec!(0.05),
            dec!(500),
            dec!(500),
            ts,
        ));
        let _ = span_tracker.sample_universe(&sol_only, &span_store, &cfg.exchanges, ts);
    }
    assert!(
        span_tracker
            .compute_swing_horizon_snapshot("SOL/USDT", 101.20, t0 + 24 * 30_000)
            .is_none(),
        "12-minute warmup (< 15m true temporal span) must return None even with 25 samples"
    );
    for i in 25..37i64 {
        let ts = t0 + i * 30_000; // 36 * 30s = 18.0 分钟 (>= 15m, < 30m/1h/4h)
        span_store.update_book(mk_l2_book(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            dec!(100.00) + Decimal::from(i) * dec!(0.05),
            dec!(100.04) + Decimal::from(i) * dec!(0.05),
            dec!(500),
            dec!(500),
            ts,
        ));
        let _ = span_tracker.sample_universe(&sol_only, &span_store, &cfg.exchanges, ts);
    }
    let sw_18m = span_tracker
        .compute_swing_horizon_snapshot("SOL/USDT", 101.82, t0 + 36 * 30_000)
        .expect("18-minute warmup must unlock 15m horizon");
    assert!(sw_18m.ret_15m_bps.is_finite());
    assert!(
        !sw_18m.has_30m_span() && !sw_18m.has_1h_span() && !sw_18m.has_4h_span(),
        "18-minute warmup MUST NOT unlock 30m/1h/4h horizons: 30m={}, 1h={}, 4h={}",
        sw_18m.ret_30m_bps,
        sw_18m.ret_1h_bps,
        sw_18m.ret_4h_bps
    );

    // 4. StrategyPluginEvalContext 实例级参数与名义本金覆盖优先于全局 SystemConfig
    let inst_store = MarketStore::new();
    let mut strict_global_cfg = SystemConfig::paper_sandbox_default();
    strict_global_cfg.strategies.spatial.enabled = true;
    strict_global_cfg.strategies.spatial.min_net_spread_bps = dec!(90.0); // 全局门槛 90 bps 拦截 +35 bps 机会
    strict_global_cfg.strategies.spatial.target_notional_usd = dec!(400);
    inst_store.update_book(mk_l2_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        dec!(99.45),
        dec!(99.50),
        dec!(500),
        dec!(500),
        t0,
    ));
    inst_store.update_book(mk_l2_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        dec!(100.10),
        dec!(100.15),
        dec!(500),
        dec!(500),
        t0,
    ));
    let reg = StrategyPluginRegistry::with_builtin_25();
    let global_ctx = StrategyPluginEvalContext {
        sys_cfg: &strict_global_cfg,
        symbols: &sol_only,
        triangular_cycles: &[],
        store: &inst_store,
        portfolio: None,
        quant_engine: None,
        spec_provider: Some(&TestDefaultSpecProvider),
        instance_params: None,
        instance_order_notional_usd: None,
        now_ms: t0,
    };
    assert!(
        reg.evaluate_algorithm(AlgorithmId::SpatialTakerTaker, &global_ctx)
            .is_empty(),
        "Global 90 bps min_net_spread_bps must block +40 bps spread when no instance override is set"
    );

    let override_json = json!({ "min_net_spread_bps": "5.0" });
    let instance_ctx = StrategyPluginEvalContext {
        instance_params: Some(&override_json),
        instance_order_notional_usd: Some(dec!(1_250)),
        ..global_ctx
    };
    let inst_opps = reg.evaluate_algorithm(AlgorithmId::SpatialTakerTaker, &instance_ctx);
    let inst_opp = inst_opps
        .first()
        .expect("Instance-level min_net_spread_bps=5.0 override must fire opportunity");
    assert!(
        inst_opp.notional_usd >= dec!(1_240) && inst_opp.notional_usd <= dec!(1_260),
        "Instance-level order notional ($1,250) must override global $400 target_notional_usd: got {}",
        inst_opp.notional_usd
    );
}
