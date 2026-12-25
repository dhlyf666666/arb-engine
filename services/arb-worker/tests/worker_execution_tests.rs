use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tower::ServiceExt;

use arb_worker::agent::lease_fencer::LeaseFencer;
use arb_worker::config::SystemConfig;
use arb_worker::http_probe::{build_worker_probe_router, WorkerHttpState};
use arb_worker::node::WorkerExecutionNode;
use arb_worker::runtime::{
    consistent_shard_for_symbol, ConflatingShardMailbox, StrategySandboxSupervisor,
};
use arb_worker::types::{
    ExchangeId, FeedSource, InstrumentType, OrderBookSnapshot, PriceLevel, SandboxStatus,
};

fn paper_l2_worker_config() -> SystemConfig {
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.strategies.spatial.enabled = true;
    cfg.strategies.triangular.enabled = true;
    cfg.strategies.dislocation.enabled = true;
    cfg
}

fn make_book(
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
    bids: Vec<(Decimal, Decimal)>,
    asks: Vec<(Decimal, Decimal)>,
    ts_ms: i64,
) -> OrderBookSnapshot {
    let (bid_levels, ask_levels) = if bids.len() == 1 && asks.len() == 1 && symbol != "USDC/USDT" {
        let (top_bid, total_bq) = bids[0];
        let (top_ask, total_aq) = asks[0];
        let min_px = dec!(0.000000001);
        let step = ((top_ask - top_bid).abs() / dec!(2)).max(min_px);
        let b_lvl = (total_bq / dec!(5)).normalize();
        let a_lvl = (total_aq / dec!(5)).normalize();
        (
            (0..5i64)
                .map(|i| PriceLevel::new((top_bid - step * Decimal::from(i)).max(min_px), b_lvl))
                .collect(),
            (0..5i64)
                .map(|i| PriceLevel::new(top_ask + step * Decimal::from(i), a_lvl))
                .collect(),
        )
    } else {
        (
            bids.into_iter().map(|(p, q)| PriceLevel::new(p, q)).collect(),
            asks.into_iter().map(|(p, q)| PriceLevel::new(p, q)).collect(),
        )
    };
    OrderBookSnapshot {
        exchange,
        symbol: symbol.to_string(),
        instrument,
        bids: bid_levels,
        asks: ask_levels,
        timestamp_ms: ts_ms,
        sequence: 1,
        source: FeedSource::Simulated,
    }
}

#[test]
fn test_base_asset_consistent_hashing_and_latest_tick_conflation() {
    // ETH/USDT and ETH/BTC share base asset "ETH" -> MUST hash to the exact same shard!
    let s1 = consistent_shard_for_symbol("ETH/USDT", 8);
    let s2 = consistent_shard_for_symbol("ETH/BTC", 8);
    assert_eq!(s1, s2);

    // 250 rapid ticks on BTC/USDT before worker drains must coalesce 249 intermediate ticks in O(1)
    let mb = ConflatingShardMailbox::new(0, 128);
    for _ in 0..250 {
        mb.push_dirty_symbol("BTC/USDT");
    }
    let drained = mb.try_drain_batch(16);
    assert_eq!(drained, vec!["BTC/USDT".to_string()]);
}

#[test]
fn test_strategy_sandbox_catch_unwind_quarantines_panicking_strategy() {
    let sup = StrategySandboxSupervisor::new(8_000);
    let res: Result<Option<usize>, String> =
        sup.execute_isolated("strat-bad", "Faulty Strategy", || {
            panic!("simulated zero-division in custom strategy");
        });
    assert!(res.is_err());

    let ok_res = sup.execute_isolated("strat-good", "Healthy Spatial Strategy", || 42usize);
    assert_eq!(ok_res.unwrap(), Some(42));

    let snaps = sup.snapshots();
    let bad = snaps.iter().find(|s| s.strategy_id == "strat-bad").unwrap();
    let good = snaps
        .iter()
        .find(|s| s.strategy_id == "strat-good")
        .unwrap();
    assert_eq!(bad.status, SandboxStatus::QuarantinedPanic);
    assert_eq!(good.status, SandboxStatus::Healthy);
}

#[test]
fn test_split_brain_lease_fencer_autonomous_ttl_safe_hold() {
    let fencer = LeaseFencer::new();
    // Starts fenced before registration
    assert!(!fencer.is_lease_valid(1_000));

    // Acquire lease epoch #3 expiring at t=10_000
    fencer.acquire_or_renew(3, 10_000);
    assert_eq!(fencer.current_epoch(), 3);
    assert!(fencer.is_lease_valid(9_500));

    // Past t=10_000 without heartbeat renewal -> autonomously trips Safe-Hold fence!
    assert!(!fencer.is_lease_valid(10_001));
    assert!(!fencer.is_lease_valid(9_999)); // Remains fenced until explicitly renewed!
}

#[tokio::test]
async fn test_worker_execution_node_sharded_arbitrage_and_single_leg_rollback() {
    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    let now = Utc::now().timestamp_millis();

    node.store.update_book(make_book(
        ExchangeId::Binance,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3398), dec!(30))],
        vec![(dec!(3400), dec!(30))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3418), dec!(30))],
        vec![(dec!(3420), dec!(30))],
        now,
    ));

    // 1. Normal dual-leg spatial execution fills cleanly & queues into ResilientOutbox
    node.evaluate_dirty_batch(&["ETH/USDT".to_string()]).await;
    assert_eq!(node.fills_total(), 1);
    assert!(node.cumulative_pnl_usd() > Decimal::ZERO);
    assert!(!node.outbox.is_empty());

    // 2. Arm single-leg failure drill -> ExecutionCoordinator automatically unwinds leg 0!
    node.risk_engine.clear_cooldown();
    node.arm_rollback_drill();
    node.evaluate_dirty_batch(&["ETH/USDT".to_string()]).await;
    assert_eq!(node.rollbacks_total(), 1);
}

#[tokio::test]
async fn test_headless_worker_probe_router_exposes_only_health_and_metrics() {
    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    let app = build_worker_probe_router(WorkerHttpState {
        node_id: "worker-tokyo-01".to_string(),
        region: "ap-northeast-1".to_string(),
        node,
    });

    let health = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/worker/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);

    let unmounted = app
        .oneshot(
            Request::builder()
                .uri("/api/admin/accounts")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unmounted.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        unmounted
            .headers()
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
}

#[test]
fn test_control_plane_runtime_config_credential_and_venue_isolation_hot_sync() {
    use arb_worker::agent::apply_control_plane_sync;
    use arb_worker::config::{ExecutionMode, FeedMode};
    use arb_worker::types::{
        NodeRiskQuota, PlacementPolicy, StrategyAssignmentLease, WorkerCommandSyncResponse,
        WorkerNodeStatus, WorkerRuntimeConfigSync,
    };

    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    let sync = WorkerCommandSyncResponse {
        ok: true,
        node_id: "worker-tokyo-01".to_string(),
        status: WorkerNodeStatus::Online,
        config_version: 9,
        node_lease_epoch: 4,
        lease_expires_at_ms: Utc::now().timestamp_millis() + 10_000,
        lease_ttl_remaining_ms: 10_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(12500),
            allocated_exposure_quota_usd: dec!(40000),
            allocated_drawdown_budget_usd: dec!(800),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        assigned_leases: vec![StrategyAssignmentLease {
            instance_id: "inst-spatial-bn-byb".to_string(),
            strategy_name: "Tokyo Spatial".to_string(),
            archetype_key: "spatial_taker_taker".to_string(),
            stage_key: "production_live".to_string(),
            assigned_node_id: Some("worker-tokyo-01".to_string()),
            pinned_node_id: None,
            placement_policy: PlacementPolicy::LatencyAffinity,
            primary_venue_affinity: ExchangeId::Binance,
            lease_epoch: 4,
            lease_expires_at_ms: Utc::now().timestamp_millis() + 10_000,
            lease_ttl_remaining_ms: 10_000,
            symbols: vec!["BTC/USDT".to_string(), "SOL/USDT".to_string()],
            account_ids: vec!["bn-main".to_string(), "bybit-uta-01".to_string()],
            allowed_exchanges: vec![ExchangeId::Binance, ExchangeId::Bybit],
            symbol_routing_rules: Vec::new(),
            primary_exchange: Some(ExchangeId::Binance),
            target_exchanges: vec![ExchangeId::Bybit],
            depth_tier_key: "l2_20".to_string(),
            min_net_spread_bps: dec!(11.5),
            order_notional_usd: dec!(9000),
            allocated_capital_usd: dec!(25000),
            enabled: true,
            max_loss_usd: Decimal::ZERO,
            remaining_loss_budget_usd: None,
            target_leverage: dec!(5),
            pause_new_orders: false,
            approved_model_hash: None,
            approved_cost_model_version: None,
            kline_live_seal: None,
            claimed_accounts: std::collections::BTreeMap::new(),
        }],
        pending_sim_scenarios: Vec::new(),
        control_commands: Vec::new(),
        runtime_config: Some(WorkerRuntimeConfigSync {
            execution_mode: "live".to_string(),
            feed_mode: "live".to_string(),
            spatial_min_net_spread_bps: dec!(14.2),
            spatial_target_notional_usd: dec!(9500),
            spatial_slippage_buffer_bps: dec!(2.5),
            enable_maker_taker: true,
            enable_perp_basis: true,
            funding_min_rate_bps: dec!(3.5),
            funding_min_apr_pct: dec!(18.0),
            funding_target_notional_usd: dec!(5000),
            triangular_min_net_profit_bps: dec!(4.0),
            triangular_target_notional_usd: dec!(3000),
            dislocation_min_bps: dec!(180.0),
            dislocation_target_notional_usd: dec!(750),
            venue_fees: vec![
                arb_worker::types::VenueFeeSchedule {
                    exchange: ExchangeId::Binance,
                    spot_maker_bps: dec!(5.0),
                    spot_taker_bps: dec!(7.5),
                    perp_maker_bps: dec!(-0.5),
                    perp_taker_bps: dec!(4.0),
                    symbol_overrides: Vec::new(),
                },
                arb_worker::types::VenueFeeSchedule {
                    exchange: ExchangeId::Okx,
                    spot_maker_bps: dec!(6.0),
                    spot_taker_bps: dec!(8.0),
                    perp_maker_bps: dec!(1.5),
                    perp_taker_bps: dec!(4.5),
                    symbol_overrides: Vec::new(),
                },
                arb_worker::types::VenueFeeSchedule {
                    exchange: ExchangeId::Bybit,
                    spot_maker_bps: dec!(7.0),
                    spot_taker_bps: dec!(8.0),
                    perp_maker_bps: dec!(1.5),
                    perp_taker_bps: dec!(5.0),
                    symbol_overrides: Vec::new(),
                },
                arb_worker::types::VenueFeeSchedule {
                    exchange: ExchangeId::Astralx,
                    spot_maker_bps: dec!(8.0),
                    spot_taker_bps: dec!(9.5),
                    perp_maker_bps: dec!(1.0),
                    perp_taker_bps: dec!(4.5),
                    symbol_overrides: Vec::new(),
                },
            ],
            account_fee_overrides: vec![arb_worker::types::AccountFeeOverride {
                account_id: "bn-vip".to_string(),
                exchange: ExchangeId::Binance,
                spot_maker_bps: Some(dec!(3.0)),
                spot_taker_bps: Some(dec!(6.0)),
                perp_maker_bps: Some(dec!(-0.8)),
                perp_taker_bps: Some(dec!(3.5)),
                symbol_overrides: Vec::new(),
                platform_token_fee_discount: false,
            }],
            isolated_venues: vec![ExchangeId::Okx, ExchangeId::Astralx],
            wallet_overrides: vec![arb_worker::types::AssetWalletStatus {
                exchange: ExchangeId::Binance,
                asset: "USDT".to_string(),
                deposit_enabled: true,
                withdraw_enabled: false,
                open_chains: vec![],
            }],
            binance_key: Some("bn_live_key_123456".to_string()),
            binance_secret: Some("bn_live_sec_abcdef".to_string()),
            astralx_key: Some("ast_live_key_789012".to_string()),
            astralx_secret: Some("ast_live_sec_fedcba".to_string()),
            ..Default::default()
        }),
    };

    apply_control_plane_sync(&node, &sync);

    let updated = node.config_mgr.get();
    assert_eq!(updated.execution_mode, ExecutionMode::Live);
    assert_eq!(updated.feed_mode, FeedMode::Live);
    assert_eq!(updated.symbols, vec!["BTC/USDT", "SOL/USDT"]);
    assert_eq!(updated.strategies.spatial.min_net_spread_bps, dec!(14.2));
    assert_eq!(updated.exchanges.astralx.taker_fee_bps, dec!(9.5));
    assert_eq!(updated.exchanges.binance.maker_fee_bps, dec!(5.0));
    assert_eq!(
        updated.exchanges.binance.perp_maker_fee_bps,
        Some(dec!(-0.5))
    );
    assert_eq!(updated.exchanges.binance.perp_taker_fee_bps, dec!(4.0));
    assert_eq!(
        node.effective_leg_fee_bps(
            Some("bn-vip"),
            ExchangeId::Binance,
            "BTC/USDT",
            InstrumentType::Perp,
            true
        ),
        dec!(-0.8)
    );
    assert_eq!(
        node.effective_leg_fee_bps(
            None,
            ExchangeId::Binance,
            "BTC/USDT",
            InstrumentType::Perp,
            true
        ),
        dec!(-0.5)
    );
    assert_eq!(updated.risk.max_order_notional_usd, dec!(12500));
    let iso = node.risk_engine.status_snapshot().isolated_venues;
    assert!(iso.contains(&ExchangeId::Okx));
    assert!(iso.contains(&ExchangeId::Astralx));
    assert!(!node
        .catalog
        .is_wallet_healthy(ExchangeId::Binance, "BTC/USDT"));
    assert!(node
        .catalog
        .is_wallet_healthy(ExchangeId::Binance, "ETH/BTC"));
    let masked = node.credential_vault.masked_status();
    assert!(masked.binance_configured);
    assert!(masked.astralx_configured);
}

#[test]
fn test_astralx_v10_worker_signing_and_ws_parsing() {
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicU64;

    use arb_worker::execution::live::sign_astralx_query;
    use arb_worker::market::astralx::{parse_astralx_ws_frame, ParsedAstralxWsFrame};

    let mut params = BTreeMap::new();
    params.insert("symbol".to_string(), "BTCUSDT_PERP".to_string());
    params.insert("side".to_string(), "BUY_OPEN".to_string());
    params.insert("orderType".to_string(), "LIMIT".to_string());
    params.insert("quantity".to_string(), "2".to_string());
    params.insert("priceType".to_string(), "INPUT".to_string());
    params.insert("price".to_string(), "95000".to_string());
    params.insert("timeInForce".to_string(), "IOC".to_string());
    params.insert("isCross".to_string(), "true".to_string());
    params.insert("timestamp".to_string(), "1752974767759".to_string());

    let (query, sig) = sign_astralx_query(&params, "worker_astralx_secret");
    assert!(query.starts_with("isCross=true&orderType=LIMIT&price=95000&priceType=INPUT&quantity=2&side=BUY_OPEN&symbol=BTCUSDT_PERP&timeInForce=IOC&timestamp=1752974767759"));
    assert_eq!(sig.len(), 64);

    let known = vec!["BTC/USDT".to_string()];
    let seq = AtomicU64::new(1);
    let raw_depth = r#"{"code":0,"data":{"a":[["95010.5","3.20"]],"b":[["95009.0","2.50"]],"s":"BTCUSDT","t":1781778985472},"sendTime":1781778985472,"symbol":"BTCUSDT","topic":"depth_full"}"#;
    match parse_astralx_ws_frame(raw_depth, &known, InstrumentType::Spot, &seq) {
        Some(ParsedAstralxWsFrame::OrderBook(book)) => {
            assert_eq!(book.exchange, ExchangeId::Astralx);
            assert_eq!(book.symbol, "BTC/USDT");
            assert_eq!(book.best_bid().unwrap().price, dec!(95009.0));
            assert_eq!(book.best_ask().unwrap().price, dec!(95010.5));
        }
        other => panic!("Expected OrderBook frame, got {:?}", other),
    }
}

#[tokio::test]
async fn test_exchange_scoped_strategy_lease_isolation_on_same_symbol() {
    use arb_worker::agent::apply_control_plane_sync;
    use arb_worker::types::{
        FeedSource, FundingRateTick, NodeRiskQuota, PlacementPolicy, StrategyAssignmentLease,
        WorkerCommandSyncResponse, WorkerNodeStatus,
    };

    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    let now = Utc::now().timestamp_millis();

    // Lease ONLY OKX BTC/USDT FundingRate (`allowed_exchanges = [Okx]`) onto this worker node
    let sync = WorkerCommandSyncResponse {
        ok: true,
        node_id: "worker-hk-02".to_string(),
        status: WorkerNodeStatus::Online,
        config_version: 10,
        node_lease_epoch: 1,
        lease_expires_at_ms: now + 30_000,
        lease_ttl_remaining_ms: 30_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota::default(),
        assigned_leases: vec![StrategyAssignmentLease {
            instance_id: "inst-okx-btc-funding".to_string(),
            strategy_name: "OKX BTC Funding".to_string(),
            archetype_key: "derivatives_funding_lifecycle".to_string(),
            stage_key: "production_live".to_string(),
            assigned_node_id: Some("worker-hk-02".to_string()),
            pinned_node_id: None,
            placement_policy: PlacementPolicy::LatencyAffinity,
            primary_venue_affinity: ExchangeId::Okx,
            lease_epoch: 1,
            lease_expires_at_ms: now + 30_000,
            lease_ttl_remaining_ms: 30_000,
            symbols: vec!["BTC/USDT".to_string()],
            account_ids: vec!["okx-uta-01".to_string()],
            allowed_exchanges: vec![ExchangeId::Okx],
            symbol_routing_rules: Vec::new(),
            primary_exchange: None,
            target_exchanges: vec![],
            depth_tier_key: "l2_top5".to_string(),
            min_net_spread_bps: dec!(2.0),
            order_notional_usd: dec!(1000),
            allocated_capital_usd: dec!(10000),
            enabled: true,
            max_loss_usd: Decimal::ZERO,
            remaining_loss_budget_usd: None,
            target_leverage: dec!(3),
            pause_new_orders: false,
            approved_model_hash: None,
            approved_cost_model_version: None,
            kline_live_seal: None,
            claimed_accounts: std::collections::BTreeMap::new(),
        }],
        pending_sim_scenarios: vec![],
        control_commands: vec![],
        runtime_config: None,
    };
    apply_control_plane_sync(&node, &sync);

    // Seed lucrative FundingRate on Binance BTC/USDT (40 bps/8h) AND OKX BTC/USDT (36 bps/8h, clears 2x VIP0 conservative cost)
    for (ex, rate) in [
        (ExchangeId::Binance, dec!(0.0040)),
        (ExchangeId::Okx, dec!(0.0036)),
    ] {
        node.store.update_book(make_book(
            ex,
            "BTC/USDT",
            InstrumentType::Spot,
            vec![(dec!(94990), dec!(5))],
            vec![(dec!(95000), dec!(5))],
            now,
        ));
        node.store.update_book(make_book(
            ex,
            "BTC/USDT",
            InstrumentType::Perp,
            vec![(dec!(95160), dec!(5))],
            vec![(dec!(95180), dec!(5))],
            now,
        ));
        node.store.update_funding(FundingRateTick {
            exchange: ex,
            symbol: "BTC/USDT".to_string(),
            funding_rate: rate,
            mark_price: dec!(95160),
            index_price: dec!(95000),
            next_funding_time_ms: now + 1_200_000,
            timestamp_ms: now,
            source: FeedSource::Simulated,
        });
    }

    node.evaluate_dirty_batch(&["BTC/USDT".to_string()]).await;
    assert_eq!(node.fills_total(), 1);
    assert!(node
        .position_mgr
        .has_open_position(ExchangeId::Okx, "BTC/USDT"));
    assert!(
        !node
            .position_mgr
            .has_open_position(ExchangeId::Binance, "BTC/USDT"),
        "Worker leased exclusively for OKX BTC/USDT must never execute Binance BTC/USDT"
    );
}

#[tokio::test]
async fn test_hotcoin_worker_ws_tuple_funding_and_stale_book_rejection() {
    use std::sync::atomic::AtomicU64;

    use arb_worker::market::hotcoin::{parse_hotcoin_ws_frame, ParsedHotcoinWsFrame};

    let known = vec!["BTC/USDT".to_string()];
    let seq = AtomicU64::new(1);
    let raw_fund =
        r#"{"data":[["btcusdt","71150.20","71145.10","0.000125","0.000100",14400000,"0.000125"]]}"#;
    match parse_hotcoin_ws_frame(raw_fund, &known, InstrumentType::Perp, &seq) {
        Some(ParsedHotcoinWsFrame::Funding(items)) => {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].symbol, "BTC/USDT");
            assert_eq!(items[0].funding_rate, dec!(0.000125));
            assert_eq!(items[0].mark_price, Some(dec!(71150.20)));
        }
        other => panic!("Expected Hotcoin tuple Funding frame, got {:?}", other),
    }

    // 验证盘口过期 (>12s) 时执行节点绝不产生虚假跨所套利信号
    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    let now = Utc::now().timestamp_millis();
    let mut bn_book = make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95000), dec!(5))],
        vec![(dec!(95010), dec!(5))],
        now,
    );
    bn_book.source = FeedSource::LiveWs;
    node.store.update_book(bn_book);
    let mut hc_book = make_book(
        ExchangeId::Hotcoin,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95500), dec!(5))],
        vec![(dec!(95520), dec!(5))],
        now - 20_000,
    );
    hc_book.source = FeedSource::LiveWs;
    node.store.update_book(hc_book);
    node.evaluate_dirty_batch(&["BTC/USDT".to_string()]).await;
    assert_eq!(node.opportunities_total(), 0);
}

#[test]
fn test_zero_copy_bbo_monotonic_merge_and_direct_shard_routing() {
    use std::collections::HashMap;

    use arb_worker::market::binance::{
        build_binance_symbol_lookup, ingest_binance_combined_frame,
    };
    use arb_worker::market::bybit::{
        build_bybit_symbol_lookup, ingest_bybit_ws_frame, BybitIngestContext, LocalBybitBook,
    };
    use arb_worker::market::okx::{build_okx_inst_lookup, ingest_okx_ws_frame};

    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    let now = Utc::now().timestamp_millis();
    let syms = vec!["BTC/USDT".to_string()];

    // 1. Binance 0ms @bookTicker arrives first with newer updateId=505
    let bn_map = build_binance_symbol_lookup(&syms, InstrumentType::Spot);
    let bt_raw = r#"{"stream":"btcusdt@bookTicker","data":{"u":505,"s":"BTCUSDT","b":"95020.00","B":"1.80","a":"95025.00","A":"2.10"}}"#;
    assert!(ingest_binance_combined_frame(
        bt_raw,
        InstrumentType::Spot,
        &bn_map,
        &node.store,
        now,
    ));

    // Delayed 100ms @depth5 snapshot arrives later with older lastUpdateId=502:
    // Top-of-book MUST stay at 95020 / 95025 (seq=505) while L2..L3 deeper levels are backfilled!
    let stale_depth_raw = r#"{"stream":"btcusdt@depth5@100ms","data":{"lastUpdateId":502,"bids":[["95000.00","1.0"],["94990.00","3.5"]],"asks":[["95010.00","1.0"],["95035.00","4.0"]]}}"#;
    assert!(ingest_binance_combined_frame(
        stale_depth_raw,
        InstrumentType::Spot,
        &bn_map,
        &node.store,
        now,
    ));

    let bn_book = node
        .store
        .get_book(ExchangeId::Binance, "BTC/USDT", InstrumentType::Spot)
        .expect("Binance book should exist");
    assert_eq!(bn_book.sequence, 505);
    assert_eq!(bn_book.best_bid().unwrap().price, dec!(95020.00));
    assert_eq!(bn_book.best_ask().unwrap().price, dec!(95025.00));
    assert_eq!(bn_book.bids.len(), 3);
    assert_eq!(bn_book.asks.len(), 2);

    // 2. OKX 10ms bbo-tbt Perp SWAP frame converts contract face value (BTC ctVal=0.01) zero-copy
    let okx_map = build_okx_inst_lookup(&[], &syms);
    let okx_bbo = r#"{"arg":{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"},"data":[{"asks":[["95030.5","120","0","4"]],"bids":[["95028.0","150","0","6"]],"ts":"1752974767759","seqId":8810}]}"#;
    assert!(ingest_okx_ws_frame(okx_bbo, &okx_map, &node.store, now));
    let okx_perp = node
        .store
        .get_book(ExchangeId::Okx, "BTC/USDT", InstrumentType::Perp)
        .expect("OKX Perp BBO book should exist");
    assert_eq!(okx_perp.best_bid().unwrap().price, dec!(95028.0));
    assert_eq!(okx_perp.best_bid().unwrap().quantity, dec!(1.50));

    // 3. Bybit 10ms orderbook.1 L1 snapshot
    let byb_map = build_bybit_symbol_lookup(&syms, InstrumentType::Spot);
    let mut byb_books: HashMap<String, LocalBybitBook> = HashMap::new();
    let byb_ctx = BybitIngestContext {
        instrument: InstrumentType::Spot,
        symbol_map: &byb_map,
        store: &node.store,
        now_ms: now,
        export_depth: 5,
    };
    let byb_l1 = r#"{"topic":"orderbook.1.BTCUSDT","type":"snapshot","ts":1752974767759,"data":{"s":"BTCUSDT","b":[["95021.0","0.95"]],"a":[["95024.0","1.15"]],"u":19,"seq":9901}}"#;
    assert!(ingest_bybit_ws_frame(byb_l1, &byb_ctx, &mut byb_books));
    let byb_book = node
        .store
        .get_book(ExchangeId::Bybit, "BTC/USDT", InstrumentType::Spot)
        .expect("Bybit L1 book should exist");
    assert_eq!(byb_book.best_bid().unwrap().price, dec!(95021.0));
    assert_eq!(byb_book.sequence, 9901);

    // Direct-to-shard router dispatched ticks straight into mailbox without any broadcast loop!
    assert_eq!(node.processed_ticks_total(), 3);
    let shard_id = node.cluster.symbol_index.shard_for("BTC/USDT");
    let drained = node.cluster.mailboxes()[shard_id].try_drain_batch(8);
    assert_eq!(drained, vec!["BTC/USDT".to_string()]);
}

#[test]
fn test_ws_symbol_sharding_fast_lane_and_chunk_cap() {
    use arb_worker::market::{partition_ws_symbol_shards, MAX_SYMBOLS_PER_WS_SHARD};

    let mut symbols = vec![
        "BTC/USDT".to_string(),
        "ETH/USDT".to_string(),
        "SOL/USDT".to_string(),
    ];
    for idx in 0..55 {
        symbols.push(format!("ALT{}/USDT", idx));
    }

    let shards = partition_ws_symbol_shards(&symbols);
    assert_eq!(shards.len(), 3);
    assert_eq!(
        shards[0],
        vec!["BTC/USDT", "ETH/USDT", "SOL/USDT"],
        "Core high-liquidity pairs must be isolated on dedicated fast-lane shard 0"
    );
    assert_eq!(shards[1].len(), MAX_SYMBOLS_PER_WS_SHARD);
    assert_eq!(shards[2].len(), 15);
}

#[test]
fn test_non_vip_ws_trade_frames_and_http_prewarm_targets() {
    use arb_worker::config::FeedMode;
    use arb_worker::execution::live::sign_binance_query;
    use arb_worker::execution::ws_trade::{
        build_binance_ws_order_frame, build_bybit_ws_auth_frame, build_bybit_ws_order_frame,
        build_okx_ws_login_frame, build_okx_ws_order_frame,
    };
    use arb_worker::types::{OrderRequest, OrderType, Side};

    let req_spot = OrderRequest {
        client_order_id: "arb-test-0001".to_string(),
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT".to_string(),
        instrument: InstrumentType::Spot,
        side: Side::Buy,
        order_type: OrderType::Market,
        quantity: dec!(0.05),
        limit_price: Some(dec!(95000)),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: false,
        effective_leverage: Decimal::ONE,
    };

    let bn_frame =
        build_binance_ws_order_frame("req-bn-1", &req_spot, "bn_key", "bn_sec", 1752974767000);
    assert_eq!(bn_frame["method"], "order.place");
    assert_eq!(bn_frame["params"]["selfTradePreventionMode"], "EXPIRE_MAKER");
    let expected_sorted = "apiKey=bn_key&newClientOrderId=arb-test-0001&newOrderRespType=RESULT&quantity=0.05&recvWindow=5000&selfTradePreventionMode=EXPIRE_MAKER&side=BUY&symbol=BTCUSDT&timestamp=1752974767000&type=MARKET";
    assert_eq!(
        bn_frame["params"]["signature"].as_str().unwrap(),
        sign_binance_query("bn_sec", expected_sorted)
    );

    let okx_login = build_okx_ws_login_frame("okx_k", "okx_s", "okx_p", 1752974767);
    assert_eq!(okx_login["op"], "login");
    let mut req_okx_perp = req_spot.clone();
    req_okx_perp.exchange = ExchangeId::Okx;
    req_okx_perp.instrument = InstrumentType::Perp;
    let okx_perp_frame = build_okx_ws_order_frame("req-okx-2", &req_okx_perp);
    assert_eq!(okx_perp_frame["op"], "order");
    assert_eq!(okx_perp_frame["args"][0]["stpMode"], "cancel_maker");
    // 0.05 BTC / 0.01 BTC ctVal = 5 contracts on BTC-USDT-SWAP
    assert_eq!(okx_perp_frame["args"][0]["sz"], "5");
    assert!(okx_perp_frame["args"][0].get("tgtCcy").is_none());

    let byb_auth = build_bybit_ws_auth_frame("byb_k", "byb_s", 1752974777000);
    assert_eq!(byb_auth["op"], "auth");
    let mut req_byb = req_spot;
    req_byb.exchange = ExchangeId::Bybit;
    let byb_order = build_bybit_ws_order_frame("req-byb-3", &req_byb, 1752974767000);
    assert_eq!(byb_order["op"], "order.create");
    assert_eq!(byb_order["args"][0]["marketUnit"], "baseCoin");
    assert_eq!(byb_order["args"][0]["smpType"], "CancelMaker");

    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.feed_mode = FeedMode::Live;
    let node = WorkerExecutionNode::from_system_config(cfg);
    let prewarm_urls = node.live_executor.active_prewarm_urls();
    assert!(prewarm_urls.iter().any(|u| u.ends_with("/api/v3/ping")));
    assert!(prewarm_urls
        .iter()
        .any(|u| u.ends_with("/api/v5/public/time")));
    assert!(prewarm_urls.iter().any(|u| u.ends_with("/v5/market/time")));
}

#[test]
fn test_expanded_non_vip_algorithms_perp_spatial_maker_taker_zscore_funding_and_stable_bridge() {
    use arb_worker::market::store::MarketStore;
    use arb_worker::node::lease_matches_opportunity;
    use arb_worker::strategy::funding::FundingRateStrategy;
    use arb_worker::strategy::spatial::SpatialArbitrageStrategy;
    use arb_worker::strategy::triangular::{
        discover_cycles_from_symbols, TriangularArbitrageStrategy,
    };
    use arb_worker::types::{
        FeedSource, FundingRateTick, PlacementPolicy, StrategyAssignmentLease,
    };

    let spatial_detector = SpatialArbitrageStrategy::dynamic();
    let mut cfg = paper_l2_worker_config();
    cfg.strategies.spatial.min_net_spread_bps = dec!(1.8);
    cfg.strategies.spatial.target_notional_usd = dec!(500);
    cfg.strategies.spatial.symbols = vec!["ARB/USDT".to_string()];
    let store = MarketStore::new();
    let now = 1_752_975_000_000i64;

    let mk_book = |ex, sym: &str, inst, bid: Decimal, ask: Decimal| {
        make_book(ex, sym, inst, vec![(bid, dec!(5000))], vec![(ask, dec!(5000))], now)
    };

    // 1. Sub-Spot-Taker spread (~30 bps): Spot Taker-Taker 4-leg round-trip (2*(10+20)=60 bps fees) CANNOT profit,
    //    but Dual-Perp Spatial 4-leg round-trip (2*(5+6)=22 bps + exit half-spread) AND Lead-Lag Post-Only Maker-Taker DO!
    store.update_book(mk_book(
        ExchangeId::Binance,
        "ARB/USDT",
        InstrumentType::Perp,
        dec!(1.0031),
        dec!(1.0033),
    ));
    store.update_book(mk_book(
        ExchangeId::Hotcoin,
        "ARB/USDT",
        InstrumentType::Perp,
        dec!(0.9999),
        dec!(1.0001),
    ));

    // Pre-warm rolling mid-to-mid spread history around -4 bps so +30 bps spread triggers Z-Score >= 2.2
    let baseline: Vec<rust_decimal::Decimal> = (0..16)
        .map(|i| if i % 2 == 0 { dec!(-5.0) } else { dec!(-3.0) })
        .collect();
    spatial_detector.seed_spread_history(
        ExchangeId::Hotcoin,
        ExchangeId::Binance,
        "ARB/USDT",
        &baseline,
        now - 60_000,
    );

    let spatial_opps = spatial_detector.evaluate_config_with_specs(
        &cfg.strategies.spatial,
        &store,
        &cfg.exchanges,
        None,
        None,
        now,
    );
    assert!(
        spatial_opps.iter().any(|o| o
            .route_key
            .starts_with("perp_spatial:ARB/USDT:hotcoin:binance")),
        "Dual-Perp Spatial must capture 30 bps Perp spread after 4-leg round-trip friction where Spot Taker fails"
    );
    assert!(
        spatial_opps.iter().any(|o| o
            .route_key
            .starts_with("maker_taker:ARB/USDT:hotcoin:binance")),
        "Lead-Lag Maker-Taker must capture follower lag hedged on Binance Perp"
    );
    assert!(
        spatial_opps
            .iter()
            .any(|o| o.route_key.starts_with("basis_mr:ARB/USDT:hotcoin:binance")),
        "Perp Basis Z-Score Mean-Reversion must trigger when spread diverges >2.2 sigma from -4 bps mean"
    );

    // Verify 4D lease isolation routes perp_spatial strictly to perp_spatial_taker lease
    let perp_lease = StrategyAssignmentLease {
        instance_id: "obs-perp".to_string(),
        strategy_name: "Perp Spatial".to_string(),
        archetype_key: "perp_spatial_taker".to_string(),
        stage_key: "shadow_paper".to_string(),
        assigned_node_id: Some("w1".to_string()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 1,
        lease_expires_at_ms: now + 30_000,
        lease_ttl_remaining_ms: 30_000,
        symbols: vec!["ARB/USDT".to_string()],
        account_ids: Vec::new(),
        primary_exchange: None,
        target_exchanges: Vec::new(),
        allowed_exchanges: vec![ExchangeId::Binance, ExchangeId::Hotcoin],
        symbol_routing_rules: Vec::new(),
        depth_tier_key: "l2_top5".to_string(),
        min_net_spread_bps: dec!(1.5),
        order_notional_usd: dec!(500),
        allocated_capital_usd: Decimal::ZERO,
        enabled: true,
        max_loss_usd: Decimal::ZERO,
        remaining_loss_budget_usd: None,
        target_leverage: dec!(5),
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: None,
        kline_live_seal: None,
        claimed_accounts: std::collections::BTreeMap::new(),
    };
    let perp_opp = spatial_opps
        .iter()
        .find(|o| o.route_key.starts_with("perp_spatial:"))
        .unwrap();
    let maker_opp = spatial_opps
        .iter()
        .find(|o| o.route_key.starts_with("maker_taker:"))
        .unwrap();
    assert!(lease_matches_opportunity(&perp_lease, perp_opp));
    assert!(!lease_matches_opportunity(&perp_lease, maker_opp));

    // 2. Cross-Venue Perp-Perp Funding Differential: Bybit -8.50 bps + Hotcoin +7.50 bps = +16.0 bps/8h (clears 4-leg Taker round-trip fees + exit half-spread)
    store.update_book(mk_book(
        ExchangeId::Bybit,
        "ARB/USDT",
        InstrumentType::Perp,
        dec!(1.0000),
        dec!(1.0002),
    ));
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Bybit,
        symbol: "ARB/USDT".to_string(),
        funding_rate: dec!(-0.001600),
        mark_price: dec!(1.0000),
        index_price: dec!(1.0000),
        next_funding_time_ms: now + 900_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hotcoin,
        symbol: "ARB/USDT".to_string(),
        funding_rate: dec!(0.001600),
        mark_price: dec!(1.0000),
        index_price: dec!(1.0000),
        next_funding_time_ms: now + 900_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    let mut f_cfg = cfg.strategies.funding.clone();
    f_cfg.symbols = vec!["ARB/USDT".to_string()];
    let f_opps = FundingRateStrategy::evaluate_with_config(&f_cfg, &store, &cfg.exchanges, now);
    let cross_f = f_opps
        .iter()
        .find(|o| o.route_key == "cross_funding:ARB/USDT:bybit:hotcoin")
        .expect("Cross-Perp Funding must detect Bybit (-2.16bps) vs Hotcoin (+1.71bps) spread");
    assert!(cross_f.annualized_yield_pct.unwrap() > dec!(40.0));

    // 3. Zero/Low-Fee Cross-Venue Stablecoin Bridge FX: Buy USDC/USDT on Binance -> Sell USDC/USDT on OKX
    let syms = vec![
        "USDC/USDT".to_string(),
        "SOL/USDC".to_string(),
        "SOL/USDT".to_string(),
    ];
    let cycles = discover_cycles_from_symbols(&syms, &["USDT"]);
    assert_eq!(cycles.len(), 1);
    store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![
            (dec!(0.9984), dec!(50_000)),
            (dec!(0.9983), dec!(50_000)),
            (dec!(0.9982), dec!(50_000)),
        ],
        vec![
            (dec!(0.9985), dec!(50_000)),
            (dec!(0.9986), dec!(50_000)),
            (dec!(0.9987), dec!(50_000)),
        ],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Okx,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![
            (dec!(1.0015), dec!(50_000)),
            (dec!(1.0014), dec!(50_000)),
            (dec!(1.0013), dec!(50_000)),
        ],
        vec![
            (dec!(1.0016), dec!(50_000)),
            (dec!(1.0017), dec!(50_000)),
            (dec!(1.0018), dec!(50_000)),
        ],
        now,
    ));
    let mut tri_cfg = cfg.strategies.triangular.clone();
    tri_cfg.cycles = cycles;
    tri_cfg.min_net_profit_bps = dec!(1.0);
    let mut stable_specs = std::collections::HashMap::new();
    for ex in [ExchangeId::Binance, ExchangeId::Okx] {
        stable_specs.insert(
            (ex, "USDC/USDT".to_string(), InstrumentType::Spot),
            arb_strategy::StrategyMarketSpec::new(
                dec!(0.0001),
                dec!(1),
                dec!(1),
                dec!(10),
                Decimal::ONE,
            ),
        );
    }
    let tri_opps = TriangularArbitrageStrategy::evaluate_with_specs(
        &tri_cfg,
        &store,
        &cfg.exchanges,
        Some(&stable_specs),
        now,
    );
    assert!(
        tri_opps
            .iter()
            .any(|o| o.route_key.starts_with("stable_bridge:fx:USDC/USDT:binance:okx")),
        "Stablecoin Bridge FX must detect cross-venue USDC/USDT peg dislocation with strict MarketSpecProvider"
    );
    spatial_detector.clear_spread_history();
}

#[test]
fn test_worker_astralx_usdt_filter_and_zero_hop_multi_algo_decay_probe() {
    use arb_worker::agent::outbox::{
        measure_opportunity_current_net_bps, AlphaDecaySample, ResilientOutbox,
    };
    use arb_worker::catalog::InstrumentCatalog;
    use arb_worker::market::store::MarketStore;
    use arb_worker::types::{ArbitrageOpportunity, PlannedLeg, Side, StrategyKind};
    use uuid::Uuid;

    // 1. AstralX catalog skips cross/stablecoin pairs while keeping all /USDT pairs
    let cat = InstrumentCatalog::new();
    let pairs = vec![
        "BTC/USDT".to_string(),
        "BCH/USDT".to_string(),
        "SOL/BTC".to_string(),
        "SOL/USDC".to_string(),
        "SOL/FDUSD".to_string(),
        "XRP/BTC".to_string(),
    ];
    assert_eq!(
        cat.filter_listed_symbols(ExchangeId::Astralx, &pairs, InstrumentType::Spot),
        vec!["BTC/USDT".to_string(), "BCH/USDT".to_string()]
    );
    assert_eq!(
        cat.filter_listed_symbols(ExchangeId::Astralx, &pairs, InstrumentType::Perp),
        vec!["BTC/USDT".to_string(), "BCH/USDT".to_string()]
    );

    // 2. Worker zero-hop decay evaluator handles Maker-Taker, Basis-MR, and 3-leg Stablecoin Bridge
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();
    store.update_book(make_book(
        ExchangeId::Hotcoin,
        "BNB/USDT",
        InstrumentType::Perp,
        vec![(dec!(600.00), dec!(10.0))],
        vec![(dec!(600.12), dec!(10.0))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Binance,
        "BNB/USDT",
        InstrumentType::Perp,
        vec![(dec!(600.90), dec!(10.0))],
        vec![(dec!(601.00), dec!(10.0))],
        now,
    ));
    let maker_taker_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: arb_worker::types::AlgorithmId::SpatialMakerTaker,
        route_key: "maker_taker:BNB/USDT:hotcoin:binance".to_string(),
        summary: "BNB Maker-Taker".to_string(),
        raw_spread_bps: dec!(15.0),
        estimated_cost_bps: dec!(8.8),
        factor_score_bps: dec!(6.2),
        edge_estimate: None,
        notional_usd: dec!(1200),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Hotcoin,
                symbol: "BNB/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(600.00),
                quantity: dec!(2.0),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Binance,
                symbol: "BNB/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(600.90),
                quantity: dec!(2.0),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now,
        intent_kind: arb_worker::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    let mt_net = measure_opportunity_current_net_bps(&store, &maker_taker_opp).unwrap();
    assert_eq!(mt_net.round_dp(2), dec!(6.20));

    // Partial count pop preserves in-flight decay samples
    let outbox = ResilientOutbox::new(32);
    outbox.enqueue_decay_sample(AlphaDecaySample {
        opportunity_id: maker_taker_opp.id,
        symbol: "BNB/USDT".to_string(),
        route_key: maker_taker_opp.route_key.clone(),
        initial_factor_score_bps: dec!(6.20),
        edge_after_50ms_bps: dec!(6.20),
        edge_after_150ms_bps: dec!(5.90),
        survived_50ms: true,
        timestamp_ms: now,
    });
    outbox.enqueue_decay_sample(AlphaDecaySample {
        opportunity_id: Uuid::new_v4(),
        symbol: "SOL/USDT".to_string(),
        route_key: "perp_spatial:SOL/USDT:okx:bybit".to_string(),
        initial_factor_score_bps: dec!(7.10),
        edge_after_50ms_bps: dec!(6.80),
        edge_after_150ms_bps: dec!(6.40),
        survived_50ms: true,
        timestamp_ms: now,
    });
    outbox.clear_flushed_counts(0, 0, 1);
    assert_eq!(outbox.pending_decay_samples().len(), 1);
    assert_eq!(outbox.pending_decay_samples()[0].symbol, "SOL/USDT");
}

#[test]
fn test_worker_quant_strategies_and_snappy_parquet_feature_alignment() {
    use arb_worker::market::store::MarketStore;
    use arb_worker::quant::feature_store::QuantFeatureCollector;
    use arb_worker::quant::parquet_writer::inspect_parquet_file_rows;
    use arb_worker::quant::strategy::QuantAlphaEngine;
    use uuid::Uuid;

    let tmp_dir = std::env::temp_dir().join(format!("worker_pq_{}", Uuid::new_v4()));
    let collector = QuantFeatureCollector::new_with_options(tmp_dir.clone(), true, 7, 2, 15_000);
    let quant = QuantAlphaEngine::new_with_horizons(5_000, 15_000);
    let store = MarketStore::new();
    let cfg = SystemConfig::default();
    let pf = arb_worker::execution::portfolio::AccountPortfolio::new_paper(
        &cfg.paper,
        &cfg.exchanges.enabled_exchanges(),
    );
    let syms = vec!["SOL/USDT".to_string(), "ETH/USDT".to_string()];
    let t0 = Utc::now().timestamp_millis() - 335_000;

    // Causal 5s sampling across 0..330s warms full 5m (>=60 bars & >=285s) before step 61 dip AND matures +15s label horizon!
    let mut obi_triggered = false;
    for step in 0..66 {
        let ts = t0 + (step as i64) * 5_000;
        let sol_px = if step < 61 {
            if step % 2 == 0 {
                dec!(150.00)
            } else {
                dec!(150.02)
            }
        } else if step == 61 {
            dec!(147.20)
        } else {
            dec!(149.40)
        };
        let (bid_q, ask_q) = if step < 61 {
            (dec!(100), dec!(100))
        } else {
            (dec!(950), dec!(120))
        };
        store.update_book(make_book(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(sol_px - dec!(0.02), bid_q)],
            vec![(sol_px + dec!(0.02), ask_q)],
            ts,
        ));
        store.update_book(make_book(
            ExchangeId::Binance,
            "ETH/USDT",
            InstrumentType::Perp,
            vec![(dec!(3400.0), dec!(50))],
            vec![(dec!(3400.4), dec!(50))],
            ts,
        ));
        if let Some((snaps, sigs)) = quant.poll_cycle(&syms, &store, &cfg.exchanges, &pf, ts) {
            collector.ingest_snapshots(&snaps, ts);
            if sigs
                .iter()
                .any(|o| o.route_key.starts_with("quant_obi:SOL/USDT:"))
            {
                obi_triggered = true;
            }
        }
    }
    assert!(
        obi_triggered,
        "OBI + Z-Score oversold reversal must trigger on sharp dip with bid absorption"
    );

    let _ = collector.flush_sync().unwrap();
    let st = collector.status_snapshot(2, Vec::new());
    assert!(st.matured_rows_flushed_total >= 4);
    assert!(
        st.parquet_files_count >= 2,
        "Background Parquet writer must persist immutable part segments without whole-file rewrites"
    );
    let total_rows: u64 = st
        .files
        .iter()
        .map(|f| inspect_parquet_file_rows(&tmp_dir.join(&f.file_name)).unwrap().0)
        .sum();
    assert_eq!(total_rows, st.matured_rows_flushed_total);

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn test_asymmetric_book_staleness_and_toxic_anchor_jump_shield() {
    use arb_worker::market::store::{BboUpdate, MarketStore};
    use arb_worker::strategy::spatial::SpatialArbitrageStrategy;
    use arb_worker::types::Side;

    let store = MarketStore::new();
    let cfg = paper_l2_worker_config();
    let now = 1_760_000_000_000i64;

    // 1. LiveWs asymmetric clock: Tier-2 Hotcoin resting book at 2,800ms (with fresh WS heartbeat) is valid,
    //    whereas Tier-1 Binance BTC/USDT book stalled for 700ms (>450ms) MUST be rejected as ghost liquidity!
    let mut hc_live = make_book(
        ExchangeId::Hotcoin,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(94950), dec!(5))],
        vec![(dec!(94960), dec!(5))],
        now - 2_800,
    );
    hc_live.source = FeedSource::LiveWs;
    store.update_book(hc_live);
    store.record_ws_heartbeat(ExchangeId::Hotcoin, InstrumentType::Perp, now - 200);

    let mut bn_stale = make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(95300), dec!(5))],
        vec![(dec!(95310), dec!(5))],
        now - 700,
    );
    bn_stale.source = FeedSource::LiveWs;
    store.update_book(bn_stale);

    let stale_opps = SpatialArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.spatial,
        &store,
        &cfg.exchanges,
        None,
        now,
    );
    assert!(
        stale_opps.is_empty(),
        "Stalled 700ms Binance BTC/USDT LiveWs book must never trigger ghost arbitrage"
    );

    // Refresh Binance to now (fresh L2 + BBO) -> signal appears; then inject -10 bps waterfall drop in 120ms -> toxic shield blocks!
    let mut bn_fresh = make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(95300), dec!(8))],
        vec![(dec!(95310), dec!(8))],
        now,
    );
    bn_fresh.source = FeedSource::LiveWs;
    store.update_book(bn_fresh);
    store.update_bbo(BboUpdate {
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT",
        instrument: InstrumentType::Perp,
        best_bid: PriceLevel::new(dec!(95300), dec!(8)),
        best_ask: PriceLevel::new(dec!(95310), dec!(8)),
        timestamp_ms: now,
        sequence: 10,
    });
    let clean_opps = SpatialArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.spatial,
        &store,
        &cfg.exchanges,
        None,
        now + 20,
    );
    assert!(!clean_opps.is_empty());

    // 120ms later Binance dumps -10.5 bps (95205 -> 95105) with heavy ask pressure
    store.update_bbo(BboUpdate {
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT",
        instrument: InstrumentType::Perp,
        best_bid: PriceLevel::new(dec!(95100), dec!(1)),
        best_ask: PriceLevel::new(dec!(95110), dec!(12)),
        timestamp_ms: now + 120,
        sequence: 11,
    });
    assert!(store
        .detect_adverse_toxic_jump(ExchangeId::Binance, "BTC/USDT", Side::Sell, now + 130)
        .is_some());
    let blocked_opps = SpatialArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.spatial,
        &store,
        &cfg.exchanges,
        None,
        now + 130,
    );
    assert!(
        blocked_opps
            .iter()
            .all(|o| !o.route_key.contains(":hotcoin:binance")),
        "Toxic waterfall on Binance must block buying follower & selling Binance"
    );
}

#[tokio::test]
async fn test_maker_first_post_only_cancel_on_anchor_move_and_partial_fill_hedge() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use async_trait::async_trait;
    use arb_worker::execution::coordinator::ExecutionCoordinator;
    use arb_worker::execution::ws_trade::{
        build_binance_ws_order_frame, build_bybit_ws_order_frame, build_okx_ws_order_frame,
    };
    use arb_worker::execution::ExchangeExecutor;
    use arb_worker::market::store::MarketStore;
    use arb_worker::risk::RiskEngine;
    use arb_worker::strategy::spatial::SpatialArbitrageStrategy;
    use arb_worker::types::{
        ArbitrageOpportunity, ExecutionStatus, LegExecutionResult, MakerOrderProgress,
        OrderRequest, OrderType, PlannedLeg, Side, StrategyKind,
    };
    use uuid::Uuid;

    // 1. Verify WS Post-Only & IOC frame encoding across Binance, OKX, Bybit
    let po_perp = OrderRequest {
        client_order_id: "mkr-001".to_string(),
        exchange: ExchangeId::Binance,
        symbol: "ARB/USDT".to_string(),
        instrument: InstrumentType::Perp,
        side: Side::Buy,
        order_type: OrderType::PostOnly,
        quantity: dec!(200),
        limit_price: Some(dec!(1.0000)),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: false,
        effective_leverage: Decimal::ONE,
    };
    let bn_gtx = build_binance_ws_order_frame("r1", &po_perp, "k", "s", 1760000000000);
    assert_eq!(bn_gtx["params"]["type"], "LIMIT");
    assert_eq!(bn_gtx["params"]["timeInForce"], "GTX");

    let mut okx_po = po_perp.clone();
    okx_po.exchange = ExchangeId::Okx;
    let okx_f = build_okx_ws_order_frame("r2", &okx_po);
    assert_eq!(okx_f["args"][0]["ordType"], "post_only");

    let mut byb_po = po_perp.clone();
    byb_po.exchange = ExchangeId::Bybit;
    let byb_f = build_bybit_ws_order_frame("r3", &byb_po, 1760000000000);
    assert_eq!(byb_f["args"][0]["orderType"], "Limit");
    assert_eq!(byb_f["args"][0]["timeInForce"], "PostOnly");

    // 2. Verify bidirectional Sell Post-Only Maker -> Buy Anchor Perp detection
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.strategies.spatial.symbols = vec!["ARB/USDT".to_string()];
    cfg.strategies.spatial.min_net_spread_bps = dec!(1.8);
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();
    store.update_book(make_book(
        ExchangeId::Binance,
        "ARB/USDT",
        InstrumentType::Perp,
        vec![(dec!(0.9982), dec!(5000))],
        vec![(dec!(0.9984), dec!(5000))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Hotcoin,
        "ARB/USDT",
        InstrumentType::Perp,
        vec![(dec!(1.0011), dec!(5000))],
        vec![(dec!(1.0013), dec!(5000))],
        now,
    ));
    let opps = SpatialArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.spatial,
        &store,
        &cfg.exchanges,
        None,
        now,
    );
    assert!(
        opps.iter()
            .any(|o| o.route_key == "maker_taker:ARB/USDT:sell-hotcoin:buy-binance"),
        "Overpriced lagging follower ask must generate Sell Post-Only Maker -> Buy Anchor Perp signal"
    );

    // 3. Mock resting executor: Scenario A (anchor crashes before fill -> cancels cleanly with 0 hedge & 0 fee);
    //    Scenario B (partial fill 40 ARB before cancel -> hedges exact 40 ARB on Binance!)
    struct RestingMakerMock {
        partial_fill_on_cancel: Decimal,
        cancel_calls: AtomicUsize,
        hedge_calls: AtomicUsize,
        last_hedge_qty: parking_lot::Mutex<Decimal>,
    }

    #[async_trait]
    impl ExchangeExecutor for RestingMakerMock {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            if leg_index == 0 {
                assert_eq!(req.order_type, OrderType::PostOnly);
                return LegExecutionResult {
                    leg_index: 0,
                    client_order_id: req.client_order_id,
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: Decimal::ZERO,
                    avg_fill_price: req.limit_price.unwrap_or(dec!(1)),
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: None,
                    success: true,
                    is_rollback: false,
                    certainty: arb_worker::types::OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("rest-ord-1".to_string()),
                    error: None,
                    latency_us: 120,
                    execution_microstructure: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                };
            }
            self.hedge_calls.fetch_add(1, Ordering::SeqCst);
            *self.last_hedge_qty.lock() = req.quantity;
            LegExecutionResult {
                leg_index: 1,
                client_order_id: req.client_order_id,
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: req.quantity,
                avg_fill_price: dec!(1.0016),
                fee_usd: dec!(0.02),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: false,
                certainty: arb_worker::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("bn-hedge-1".to_string()),
                error: None,
                latency_us: 90,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                execution_microstructure: None,
            }
        }

        async fn cancel_maker_order(
            &self,
            req: &OrderRequest,
            exchange_order_id: &str,
        ) -> Option<MakerOrderProgress> {
            self.cancel_calls.fetch_add(1, Ordering::SeqCst);
            Some(MakerOrderProgress {
                exchange_order_id: exchange_order_id.to_string(),
                filled_qty: self.partial_fill_on_cancel,
                avg_fill_price: req.limit_price.unwrap_or(dec!(1.0)),
                is_terminal: true,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: Vec::new(),
                venue_updated_at_ms: None,
            })
        }
    }

    let opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: arb_worker::types::AlgorithmId::SpatialMakerTaker,
        route_key: "maker_taker:ARB/USDT:hotcoin:binance".to_string(),
        summary: "Test Maker-First".to_string(),
        raw_spread_bps: dec!(16.0),
        estimated_cost_bps: dec!(8.8),
        factor_score_bps: dec!(7.2),
        edge_estimate: None,
        notional_usd: dec!(100),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Hotcoin,
                symbol: "ARB/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(1.0000),
                quantity: dec!(100),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Binance,
                symbol: "ARB/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(1.0016),
                quantity: dec!(100),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now,
        intent_kind: arb_worker::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };

    // Anchor already moved down to 0.9990 -> immediate cancel, 0 fill, 0 hedge!
    store.update_book(make_book(
        ExchangeId::Binance,
        "ARB/USDT",
        InstrumentType::Perp,
        vec![(dec!(0.9990), dec!(5000))],
        vec![(dec!(0.9992), dec!(5000))],
        now + 5,
    ));
    let mock_zero = Arc::new(RestingMakerMock {
        partial_fill_on_cancel: Decimal::ZERO,
        cancel_calls: AtomicUsize::new(0),
        hedge_calls: AtomicUsize::new(0),
        last_hedge_qty: parking_lot::Mutex::new(Decimal::ZERO),
    });
    let risk = RiskEngine::new(cfg.risk.clone(), cfg.execution_mode);
    let coord_zero = ExecutionCoordinator::new(
        mock_zero.clone(),
        risk.clone(),
        store.clone(),
        cfg.exchanges.clone(),
    );
    let rep_zero = coord_zero.execute_opportunity(&opp).await;
    assert_eq!(rep_zero.status, ExecutionStatus::RejectedByRisk);
    assert_eq!(mock_zero.cancel_calls.load(Ordering::SeqCst), 1);
    assert_eq!(mock_zero.hedge_calls.load(Ordering::SeqCst), 0);
    assert_eq!(rep_zero.total_fees_usd, Decimal::ZERO);

    // Partial fill (40 ARB) discovered upon cancel -> hedges EXACT 40 ARB on Binance!
    let mock_partial = Arc::new(RestingMakerMock {
        partial_fill_on_cancel: dec!(40),
        cancel_calls: AtomicUsize::new(0),
        hedge_calls: AtomicUsize::new(0),
        last_hedge_qty: parking_lot::Mutex::new(Decimal::ZERO),
    });
    let coord_partial =
        ExecutionCoordinator::new(mock_partial.clone(), risk, store, cfg.exchanges.clone());
    let rep_partial = coord_partial.execute_opportunity(&opp).await;
    assert_eq!(rep_partial.status, ExecutionStatus::Filled);
    assert_eq!(mock_partial.cancel_calls.load(Ordering::SeqCst), 1);
    assert_eq!(mock_partial.hedge_calls.load(Ordering::SeqCst), 1);
    assert_eq!(*mock_partial.last_hedge_qty.lock(), dec!(40));
}

#[tokio::test]
async fn test_dynamic_1h_cross_perp_funding_basis_mr_exit_and_wallet_gate() {
    use std::sync::Arc;

    use arb_worker::strategy::funding::FundingRateStrategy;
    use arb_worker::types::{AssetWalletStatus, FundingRateTick};

    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    let now = Utc::now().timestamp_millis();

    // 1. Dynamic 1h funding on Binance (+4 bps/1h = 96 bps/day = 350.4% APR) vs 8h Bybit (+1 bps/8h = 3 bps/day = 10.95% APR)
    node.store
        .set_funding_interval_hours(ExchangeId::Binance, "SOL/USDT", 1);
    node.store
        .set_funding_interval_hours(ExchangeId::Bybit, "SOL/USDT", 8);
    for ex in [ExchangeId::Binance, ExchangeId::Bybit] {
        node.store.update_book(make_book(
            ex,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(dec!(150.00), dec!(100))],
            vec![(dec!(150.03), dec!(100))],
            now,
        ));
    }
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(0.0004),
        mark_price: dec!(150.01),
        index_price: dec!(150.00),
        next_funding_time_ms: now + 600_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Bybit,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(0.0001),
        mark_price: dec!(150.01),
        index_price: dec!(150.00),
        next_funding_time_ms: now + 14_400_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });

    let cfg = node.config_mgr.get();
    let f_opps = FundingRateStrategy::evaluate_for_symbols(
        &cfg.strategies.funding,
        &["SOL/USDT".to_string()],
        &node.store,
        &cfg.exchanges,
        now,
    );
    let cross_1h = f_opps
        .iter()
        .find(|o| o.route_key == "cross_funding:SOL/USDT:bybit:binance")
        .expect("1h Binance vs 8h Bybit cross-perp carry must trigger");
    assert!(
        cross_1h.annualized_yield_pct.unwrap() > dec!(80.0),
        "1h 4bps vs 8h 1bps after 4-leg fee amortization must yield >80% Net APR, got {:?}",
        cross_1h.annualized_yield_pct
    );

    // Execute Cross-Perp entry at 3x leverage -> recorded in PositionManager -> simulate -25% crash triggering Long-Leg <15% Liq Shield!
    let rep = node.coordinator.execute_opportunity(cross_1h).await;
    node.position_mgr
        .record_hedged_opportunity_entry_with_leverage(cross_1h, &rep, &node.store, dec!(3.0));
    assert_eq!(node.position_mgr.open_count(), 1);

    let crash_ts = Utc::now().timestamp_millis();
    for ex in [ExchangeId::Binance, ExchangeId::Bybit] {
        node.store.update_book(make_book(
            ex,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(dec!(112.00), dec!(100))],
            vec![(dec!(112.05), dec!(100))],
            crash_ts,
        ));
    }
    let to_close = node.position_mgr.mark_to_market(&node.store, dec!(5.0));
    assert_eq!(
        to_close.len(),
        1,
        "Long Perp leg approaching liquidation (<15% dist) must trigger dual-leg protective exit"
    );
    let closed = node
        .position_mgr
        .close_position(
            to_close[0],
            Arc::new(node.paper_executor.clone()),
            "Long Perp Margin Shield",
        )
        .await
        .unwrap();
    assert_eq!(
        closed.status,
        arb_worker::positions::PositionStatus::Closed
    );

    // 2. Verify RiskEngine wallet gate blocks Spot spatial arb when Hotcoin ARB wallet is suspended
    node.catalog.apply_wallet_overrides(&[AssetWalletStatus {
        exchange: ExchangeId::Hotcoin,
        asset: "ARB".to_string(),
        deposit_enabled: false,
        withdraw_enabled: false,
        open_chains: Vec::new(),
    }]);
    node.store.update_book(make_book(
        ExchangeId::Hotcoin,
        "ARB/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9800), dec!(5000))],
        vec![(dec!(0.9810), dec!(5000))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "ARB/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9900), dec!(5000))],
        vec![(dec!(0.9910), dec!(5000))],
        now,
    ));
    let spot_opps = arb_worker::strategy::spatial::SpatialArbitrageStrategy::evaluate_for_symbols(
        &cfg,
        &["ARB/USDT".to_string()],
        &node.store,
        None,
        now,
    );
    let frozen_spot = spot_opps
        .iter()
        .find(|o| o.route_key == "spatial:ARB/USDT:hotcoin:binance")
        .unwrap();
    assert!(
        node.risk_engine
            .validate_opportunity(frozen_spot, &node.store, &node.portfolio, now)
            .is_err(),
        "RiskEngine wired with InstrumentCatalog must block Spot arbitrage on suspended wallet coin"
    );
}

/// 验证 Worker 数据面 Hyperliquid EIP-712 离线签名、USDC/USDT 汇率折算与 1 小时资金费套利。
#[test]
fn test_worker_hyperliquid_eip712_fx_and_1h_funding() {
    use arb_worker::execution::hyperliquid_signer::{
        format_hl_wire_decimal, HyperliquidEip712Signer, HyperliquidOrderWire,
    };
    use arb_worker::strategy::funding::FundingRateStrategy;
    use arb_worker::strategy::spatial::SpatialArbitrageStrategy;
    use arb_worker::types::FundingRateTick;

    let key = "0x0123456789012345678901234567890123456789012345678901234567890123";
    let signer = HyperliquidEip712Signer::from_private_key_hex(key).unwrap();
    assert_eq!(signer.address_hex().len(), 42);
    assert_eq!(format_hl_wire_decimal(dec!(95124.000)), "95124");
    let wire = HyperliquidOrderWire {
        asset_id: 0,
        is_buy: true,
        limit_px: "95124".to_string(),
        sz: "0.05".to_string(),
        reduce_only: false,
        tif: "Alo",
        cloid_hex: None,
    };
    let signed = signer.sign_order_action(&wire, 1_735_000_000_000, None, true).unwrap();
    assert!(matches!(signed.signature.v, 27 | 28));

    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    let now = Utc::now().timestamp_millis();
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(1.0039), dec!(50_000))],
        vec![(dec!(1.0041), dec!(50_000))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(99_990), dec!(5))],
        vec![(dec!(100_000), dec!(5))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(100_250), dec!(5))],
        vec![(dec!(100_260), dec!(5))],
        now,
    ));

    let cfg = node.config_mgr.get();
    let opps = SpatialArbitrageStrategy::evaluate_for_symbols(
        &cfg,
        &["BTC/USDT".to_string()],
        &node.store,
        None,
        now,
    );
    assert!(
        !opps.iter().any(|o| o.route_key == "perp_spatial:BTC/USDT:hyperliquid:binance"),
        "USDC/USDT=1.0040 FX normalization must block illusory USDC<USDT spread"
    );

    node.store
        .set_funding_interval_hours(ExchangeId::Hyperliquid, "BTC/USDT", 1);
    node.store
        .set_funding_interval_hours(ExchangeId::Binance, "BTC/USDT", 8);
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hyperliquid,
        symbol: "BTC/USDT".to_string(),
        funding_rate: dec!(0.00035),
        mark_price: dec!(100_000),
        index_price: dec!(99_950),
        next_funding_time_ms: now + 600_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT".to_string(),
        funding_rate: dec!(0.0001),
        mark_price: dec!(100_255),
        index_price: dec!(100_250),
        next_funding_time_ms: now + 14_400_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    let f_opps = FundingRateStrategy::evaluate_for_symbols(
        &cfg.strategies.funding,
        &["BTC/USDT".to_string()],
        &node.store,
        &cfg.exchanges,
        now,
    );
    let hl_carry = f_opps
        .iter()
        .find(|o| o.route_key == "cross_funding:BTC/USDT:binance:hyperliquid")
        .expect("1h Hyperliquid vs 8h Binance funding carry must trigger");
    assert!(hl_carry.annualized_yield_pct.unwrap() > dec!(50));
}

/// 验证 Worker 数据面 Hyperliquid 链上 OI 强平瀑布反转信号触发。
#[test]
fn test_worker_hyperliquid_onchain_liquidation_cascade() {
    use arb_worker::types::OnchainPerpTelemetry;

    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    let cfg = node.config_mgr.get();
    let symbols = vec!["SOL/USDT".to_string()];
    let base_ts = Utc::now().timestamp_millis() - 150_000;
    for step in 0..6 {
        let ts = base_ts + step * 16_000;
        let px = dec!(150.00);
        node.store.update_onchain_telemetry(OnchainPerpTelemetry {
            exchange: ExchangeId::Hyperliquid,
            symbol: "SOL/USDT".to_string(),
            open_interest_base: dec!(680_000),
            day_notional_volume_usd: dec!(850_000_000),
            oracle_price: px,
            mark_price: px,
            oracle_premium_bps: dec!(18.5),
            impact_bid_price: px - dec!(0.02),
            impact_ask_price: px + dec!(0.02),
            hourly_funding_bps: dec!(2.8),
            funding_interval_hours: 1,
            timestamp_ms: ts,
        });
        for ex in [ExchangeId::Hyperliquid, ExchangeId::Binance] {
            node.store.update_book(make_book(
                ex,
                "SOL/USDT",
                InstrumentType::Perp,
                vec![(px - dec!(0.02), dec!(500))],
                vec![(px + dec!(0.02), dec!(500))],
                ts,
            ));
        }
        let _ = node
            .quant_engine
            .poll_cycle(&symbols, &node.store, &cfg.exchanges, &node.portfolio, ts);
    }

    let flush_ts = base_ts + 6 * 16_000;
    let flush_px = dec!(146.20);
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(500_000))],
        vec![(dec!(1.0001), dec!(500_000))],
        flush_ts,
    ));
    node.store.update_onchain_telemetry(OnchainPerpTelemetry {
        exchange: ExchangeId::Hyperliquid,
        symbol: "SOL/USDT".to_string(),
        open_interest_base: dec!(650_000),
        day_notional_volume_usd: dec!(910_000_000),
        oracle_price: flush_px,
        mark_price: flush_px,
        oracle_premium_bps: dec!(-12.0),
        impact_bid_price: flush_px - dec!(0.02),
        impact_ask_price: flush_px + dec!(0.02),
        hourly_funding_bps: dec!(-0.5),
        funding_interval_hours: 1,
        timestamp_ms: flush_ts,
    });
    for ex in [ExchangeId::Hyperliquid, ExchangeId::Binance] {
        node.store.update_book(make_book(
            ex,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(flush_px - dec!(0.02), dec!(900))],
            vec![(flush_px + dec!(0.02), dec!(250))],
            flush_ts,
        ));
    }
    let (_, quant_opps) = node
        .quant_engine
        .poll_cycle(&symbols, &node.store, &cfg.exchanges, &node.portfolio, flush_ts)
        .expect("16s elapsed poll_cycle must evaluate");
    assert!(
        quant_opps
            .iter()
            .any(|o| o.route_key.starts_with("quant_hl_cascade:SOL/USDT")),
        "Worker QuantAlphaEngine must emit quant_hl_cascade signal after OI cascade flush, got {:?}",
        quant_opps.iter().map(|o| &o.route_key).collect::<Vec<_>>()
    );
}

#[test]
fn test_worker_per_lease_loss_budget_parsing_and_sub_heartbeat_cutoff() {
    use arb_worker::agent::parse_sync_response_and_loss_budgets;

    let raw = serde_json::json!({
        "ok": true,
        "node_id": "worker-tyo-prod-01",
        "status": "online",
        "config_version": 1,
        "node_lease_epoch": 7,
        "lease_expires_at_ms": Utc::now().timestamp_millis() + 10_000,
        "drain_requested": false,
        "assigned_leases": [
            {
                "instance_id": "strat-a-guarded",
                "strategy_name": "Guarded Live Strategy A",
                "archetype_key": "perp_spatial_taker",
                "stage_key": "production_live",
                "assigned_node_id": "worker-tyo-prod-01",
                "pinned_node_id": null,
                "placement_policy": "latency_affinity",
                "primary_venue_affinity": "binance",
                "lease_epoch": 7,
                "lease_expires_at_ms": Utc::now().timestamp_millis() + 10_000,
                "symbols": ["ETH/USDT"],
                "allowed_exchanges": ["binance", "hyperliquid"],
                "depth_tier_key": "l2_top5",
                "min_net_spread_bps": "6.0",
                "order_notional_usd": "50.0",
                "enabled": true,
                "max_loss_usd": "12.00",
                "remaining_loss_budget_usd": "5.00"
            },
            {
                "instance_id": "strat-b-unlimited",
                "strategy_name": "Unlimited Live Strategy B",
                "archetype_key": "perp_spatial_taker",
                "stage_key": "production_live",
                "assigned_node_id": "worker-tyo-prod-01",
                "pinned_node_id": null,
                "placement_policy": "latency_affinity",
                "primary_venue_affinity": "binance",
                "lease_epoch": 7,
                "lease_expires_at_ms": Utc::now().timestamp_millis() + 10_000,
                "symbols": ["BTC/USDT"],
                "allowed_exchanges": ["binance", "okx"],
                "depth_tier_key": "l2_top5",
                "min_net_spread_bps": "6.0",
                "order_notional_usd": "50.0",
                "enabled": true,
                "max_loss_usd": "0",
                "remaining_loss_budget_usd": null
            }
        ],
        "risk_quota": {
            "max_order_notional_usd": "500.0",
            "allocated_exposure_quota_usd": "2000.0",
            "allocated_drawdown_budget_usd": "100.0",
            "global_trading_paused": false,
            "global_kill_switch": false,
            "global_kill_reason": null
        }
    });

    let (sync, budgets) =
        parse_sync_response_and_loss_budgets(raw).expect("parse sync response and budgets");
    assert_eq!(sync.assigned_leases.len(), 2);
    assert_eq!(budgets.get("strat-a-guarded"), Some(&dec!(5.00)));
    assert!(!budgets.contains_key("strat-b-unlimited"));

    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    node.sync_lease_loss_budgets(budgets, true);
    assert!(!node.is_lease_loss_budget_exhausted("strat-a-guarded"));
    assert!(!node.is_lease_loss_budget_exhausted("strat-b-unlimited"));

    // Strategy A loses $3.20 -> remaining $1.80 -> still allowed
    node.record_lease_window_pnl("strat-a-guarded", dec!(-3.20));
    assert!(!node.is_lease_loss_budget_exhausted("strat-a-guarded"));

    // Strategy A loses another $2.00 -> total window loss -$5.20 >= $5.00 budget -> immediately cut off!
    node.record_lease_window_pnl("strat-a-guarded", dec!(-2.00));
    assert!(node.is_lease_loss_budget_exhausted("strat-a-guarded"));
    // Strategy B remains unaffected!
    assert!(!node.is_lease_loss_budget_exhausted("strat-b-unlimited"));

    // Control-plane re-arm sync resets window PnL when outbox is flushed
    let mut rearmed = std::collections::HashMap::new();
    rearmed.insert("strat-a-guarded".to_string(), dec!(12.00));
    node.sync_lease_loss_budgets(rearmed, true);
    assert!(!node.is_lease_loss_budget_exhausted("strat-a-guarded"));
}

#[test]
fn test_live_observation_fixes_hl_order_status_capital_cap_restart_rehydration_and_cex_hl_maker_taker()
{
    use arb_worker::agent::parse_sync_response_metadata;
    use arb_worker::execution::live::parse_hyperliquid_order_status_progress;
    use arb_worker::execution::ws_trade::build_binance_ws_order_frame;
    use arb_worker::strategy::spatial::SpatialArbitrageStrategy;
    use arb_worker::types::{OrderRequest, OrderType, Side};

    let now = Utc::now().timestamp_millis();

    // 1. Hyperliquid `unknownOid` & `resting` MUST return 0 filled_qty (never 100% false fill!)
    let hl_req = OrderRequest {
        client_order_id: "mkr-etc-1".to_string(),
        exchange: ExchangeId::Hyperliquid,
        symbol: "ETC/USDT".to_string(),
        instrument: InstrumentType::Perp,
        side: Side::Sell,
        order_type: OrderType::PostOnly,
        quantity: dec!(5.41),
        limit_price: Some(dec!(4.6132)),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: false,
        effective_leverage: Decimal::ONE,
    };
    let unknown_prog = parse_hyperliquid_order_status_progress(
        &serde_json::json!({ "status": "unknownOid" }),
        &hl_req,
        "633054989185",
        false,
    );
    assert_eq!(unknown_prog.filled_qty, Decimal::ZERO);
    assert!(!unknown_prog.is_terminal);

    let open_prog = parse_hyperliquid_order_status_progress(
        &serde_json::json!({
            "status": "order",
            "order": {
                "status": "open",
                "order": { "origSz": "5.41", "sz": "5.41", "limitPx": "4.6132" }
            }
        }),
        &hl_req,
        "633054989185",
        false,
    );
    assert_eq!(open_prog.filled_qty, Decimal::ZERO);
    assert!(!open_prog.is_terminal);

    let partial_prog = parse_hyperliquid_order_status_progress(
        &serde_json::json!({
            "status": "order",
            "order": {
                "status": "open",
                "order": { "origSz": "5.41", "sz": "2.00", "limitPx": "4.6132" }
            }
        }),
        &hl_req,
        "633054989185",
        true,
    );
    assert_eq!(partial_prog.filled_qty, dec!(3.41));
    assert!(
        !partial_prog.is_terminal,
        "Hyperliquid orderStatus lacks real avg_fill_price; filled_qty > 0 must remain non-terminal until userFills enrichment"
    );

    let zero_canceled_prog = parse_hyperliquid_order_status_progress(
        &serde_json::json!({
            "status": "order",
            "order": {
                "status": "canceled",
                "order": { "origSz": "5.41", "sz": "5.41", "limitPx": "4.6132" }
            }
        }),
        &hl_req,
        "633054989185",
        true,
    );
    assert_eq!(zero_canceled_prog.filled_qty, Decimal::ZERO);
    assert!(zero_canceled_prog.is_terminal);

    // 2. Binance Perp rollback WS frame carries reduceOnly=true
    let rb_req = OrderRequest {
        client_order_id: "rb-bn-1".to_string(),
        exchange: ExchangeId::Binance,
        symbol: "ETC/USDT".to_string(),
        instrument: InstrumentType::Perp,
        side: Side::Sell,
        order_type: OrderType::Market,
        quantity: dec!(5.41),
        limit_price: None,
        decision_expected_price: None,
        is_rollback: true,
        reduce_only: false,
        effective_leverage: Decimal::ONE,
    };
    let rb_frame = build_binance_ws_order_frame("req-rb", &rb_req, "k", "s", 1752974767000);
    assert_eq!(rb_frame["params"]["reduceOnly"], serde_json::json!(true));

    // 3. Restart position rehydration + per-strategy allocated_capital_usd ($60) enforcement
    let raw_sync = serde_json::json!({
        "ok": true,
        "node_id": "worker-tyo-prod-01",
        "status": "online",
        "config_version": 4,
        "node_lease_epoch": 2,
        "lease_expires_at_ms": now + 10_000,
        "drain_requested": false,
        "assigned_leases": [{
            "instance_id": "live-tyo-hl-bn-cross-funding",
            "strategy_name": "Live Cross Funding",
            "archetype_key": "cross_perp_funding_arb",
            "stage_key": "production_live",
            "assigned_node_id": "worker-tyo-prod-01",
            "pinned_node_id": null,
            "placement_policy": "latency_affinity",
            "primary_venue_affinity": "binance",
            "lease_epoch": 2,
            "lease_expires_at_ms": now + 10_000,
            "symbols": ["ATOM/USDT", "ADA/USDT", "OP/USDT"],
            "allowed_exchanges": ["binance", "hyperliquid"],
            "depth_tier_key": "l2_top5",
            "min_net_spread_bps": "8.0",
            "order_notional_usd": "25.0",
            "allocated_capital_usd": "60.0",
            "enabled": true
        }],
        "risk_quota": {
            "max_order_notional_usd": "500.0",
            "allocated_exposure_quota_usd": "5000.0",
            "allocated_drawdown_budget_usd": "200.0",
            "global_trading_paused": false,
            "global_kill_switch": false,
            "global_kill_reason": null
        },
        "runtime_config": {
            "execution_mode": "live",
            "feed_mode": "live",
            "spatial_min_net_spread_bps": "5.0",
            "spatial_target_notional_usd": "25.0",
            "spatial_slippage_buffer_bps": "1.0",
            "enable_maker_taker": true,
            "enable_perp_basis": true,
            "funding_min_rate_bps": "1.5",
            "funding_min_apr_pct": "15.0",
            "funding_target_notional_usd": "25.0",
            "triangular_min_net_profit_bps": "3.0",
            "triangular_target_notional_usd": "100.0",
            "dislocation_min_bps": "120.0",
            "dislocation_target_notional_usd": "100.0",
            "venue_fees": [
                {
                    "exchange": "binance",
                    "spot_maker_bps": "5.0",
                    "spot_taker_bps": "7.5",
                    "perp_maker_bps": "1.5",
                    "perp_taker_bps": "4.0"
                },
                {
                    "exchange": "okx",
                    "spot_maker_bps": "6.0",
                    "spot_taker_bps": "8.0",
                    "perp_maker_bps": "1.5",
                    "perp_taker_bps": "4.5"
                },
                {
                    "exchange": "bybit",
                    "spot_maker_bps": "8.0",
                    "spot_taker_bps": "10.0",
                    "perp_maker_bps": "2.0",
                    "perp_taker_bps": "5.5"
                }
            ],
            "funding_perp_pairs": [
                ["ATOM/USDT", "hyperliquid", "binance", "25.0"],
                ["ADA/USDT", "hyperliquid", "binance", "200.0"]
            ],
            "live_perp_positions": [
                ["hyperliquid", "ATOM/USDT", "25.0"],
                ["binance", "ATOM/USDT", "-25.0"],
                ["hyperliquid", "ADA/USDT", "200.0"],
                ["binance", "ADA/USDT", "-200.0"]
            ]
        }
    });
    let (sync, meta) = parse_sync_response_metadata(raw_sync).expect("parse sync metadata");
    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(500_000))],
        vec![(dec!(1.0001), dec!(500_000))],
        now,
    ));
    for (sym, px) in [("ATOM/USDT", dec!(1.00)), ("ADA/USDT", dec!(0.125))] {
        for ex in [ExchangeId::Binance, ExchangeId::Hyperliquid] {
            node.store.update_book(make_book(
                ex,
                sym,
                InstrumentType::Perp,
                vec![(px, dec!(1000))],
                vec![(px + dec!(0.0002), dec!(1000))],
                now,
            ));
        }
    }
    node.sync_lease_capital_limits(meta.capital_limits);
    let pos_list = meta.live_perp_positions.expect("live_perp_positions");
    node.portfolio.sync_live_perp_positions(&pos_list);
    node.position_mgr
        .reconcile_from_live_perp_positions(&pos_list, &node.store, &meta.funding_perp_pairs);
    assert_eq!(
        node.position_mgr.open_count(),
        2,
        "Restarted worker must reconstruct 2 open cross-perp hedged positions"
    );
    let lease = &sync.assigned_leases[0];
    let overflow = node.check_lease_capital_overflow(lease, dec!(25.0));
    assert!(
        overflow.is_some(),
        "Used ~$50 + new $25 = $75 must exceed $60 allocated_capital_usd cap"
    );

    // 4. Tier-1 CEX (Binance) Post-Only Maker -> Hyperliquid IOC Taker hedge is generated
    let mut sys_cfg = paper_l2_worker_config();
    sys_cfg.exchanges.hyperliquid.enabled = true;
    sys_cfg.strategies.spatial.symbols = vec!["LINK/USDT".to_string()];
    sys_cfg.strategies.spatial.min_net_spread_bps = dec!(4.0);
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "LINK/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(50000))],
        vec![(dec!(1.0001), dec!(50000))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(50000))],
        vec![(dec!(1.0001), dec!(50000))],
        now,
    ));
    // Hotcoin has outlier 1.050 USDC/USDT -> must NOT trip depeg shield!
    node.store.update_book(make_book(
        ExchangeId::Hotcoin,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(1.049), dec!(10))],
        vec![(dec!(1.051), dec!(10))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "LINK/USDT",
        InstrumentType::Perp,
        vec![(dec!(10.000), dec!(800))],
        vec![(dec!(10.002), dec!(800))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "LINK/USDT",
        InstrumentType::Perp,
        vec![(dec!(10.025), dec!(800))],
        vec![(dec!(10.027), dec!(800))],
        now,
    ));
    node.portfolio
        .set_spot_balance(ExchangeId::Hyperliquid, "USDC", dec!(50000));
    let opps = SpatialArbitrageStrategy::evaluate_with_config(
        &sys_cfg.strategies.spatial,
        &node.store,
        &sys_cfg.exchanges,
        Some(&node.portfolio),
        now,
    );
    let bn_mkr_hl_tkr = opps
        .iter()
        .find(|o| o.route_key == "maker_taker:LINK/USDT:binance:hyperliquid")
        .expect("Must generate Binance Post-Only Maker -> Hyperliquid Perp Taker hedge");
    assert!(node
        .risk_engine
        .validate_opportunity(bn_mkr_hl_tkr, &node.store, &node.portfolio, now)
        .is_ok());
}

fn make_live_perp_test_opp(
    route_key: &str,
    symbol: &str,
    leg0_ex: ExchangeId,
    leg0_side: arb_worker::types::Side,
    leg1_ex: ExchangeId,
    now_ms: i64,
) -> arb_worker::types::ArbitrageOpportunity {
    use arb_worker::types::{ArbitrageOpportunity, PlannedLeg, StrategyKind};
    use uuid::Uuid;

    let mut opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: arb_types::AlgorithmId::DerivativesFundingLifecycle,
        route_key: route_key.to_string(),
        summary: format!("anti-ban-test {}", route_key),
        raw_spread_bps: dec!(22.0),
        estimated_cost_bps: dec!(9.0),
        factor_score_bps: dec!(13.0),
        edge_estimate: None,
        notional_usd: dec!(25.0),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: leg0_ex,
                symbol: symbol.to_string(),
                instrument: InstrumentType::Perp,
                side: leg0_side,
                expected_price: dec!(10.0),
                quantity: dec!(2.5),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: leg1_ex,
                symbol: symbol.to_string(),
                instrument: InstrumentType::Perp,
                side: leg0_side.opposite(),
                expected_price: dec!(10.025),
                quantity: dec!(2.5),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now_ms,
        intent_kind: arb_worker::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    opp.edge_estimate = Some(arb_types::EdgeEstimate {
        opportunity_id: opp.id,
        algorithm: opp.resolved_algorithm(),
        symbol: symbol.to_string(),
        venues: vec![leg0_ex, leg1_ex],
        min_notional_usd: dec!(10),
        calibrated_notional_usd: dec!(25.0),
        max_notional_usd: dec!(100.0),
        feature_snapshot_hash: "snap:anti_ban_test_v1".into(),
        model_id: "anti_ban_test_v1".into(),
        model_hash: "sha256:anti_ban_test_v1".into(),
        strategy_code_sha256: String::new(),
        strategy_params_hash: String::new(),
        strategy_config_hash: String::new(),
        cost_model_version: "vip0_bbo_v1".into(),
        data_fidelity: arb_types::DataFidelity::RawL2,
        created_at_ms: now_ms - 1_000,
        decision_ts_ms: now_ms,
        recv_ts_ms: now_ms,
        valid_until_ms: now_ms + 300_000,
        horizon_ms: 60_000,
        mean_net_bps: dec!(13.0),
        lower_net_bps: dec!(6.5),
        p_win: dec!(0.65),
        sample_n: 300,
        independent_clusters: 40,
        regime_tag: Some("normal".into()),
    });
    opp
}

/// 验证去特征化订单号、主动发单限频、在途互斥与 15 秒防对倒冷却门禁。
#[test]
fn test_anti_ban_neutral_cid_proactive_rate_limiter_inflight_and_wash_flip() {
    use arb_worker::config::ExecutionMode;
    use arb_worker::execution::next_neutral_client_order_id;
    use arb_worker::execution::portfolio::AccountPortfolio;
    use arb_worker::market::store::MarketStore;
    use arb_worker::risk::{OrderOutcomeFeedback, RiskEngine, RiskRejectionReason};
    use arb_worker::types::Side;

    for tag in ['n', 'p', 'r', 'x'] {
        let cid = next_neutral_client_order_id(tag);
        assert_eq!(cid.len(), 16);
        assert!(cid.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit()));
        assert!(!cid.contains("arb") && !cid.contains("mkr"));
    }

    let mut sys = SystemConfig::paper_sandbox_default();
    sys.execution_mode = ExecutionMode::Live;
    sys.risk.cooldown_ms_per_route = 0;
    let risk = RiskEngine::new(sys.risk.clone(), ExecutionMode::Live);
    let store = MarketStore::new();
    let portfolio = AccountPortfolio::new_paper(&sys.paper, &sys.exchanges.enabled_exchanges());
    portfolio.set_spot_balance(ExchangeId::Hyperliquid, "USDC", dec!(50000));
    let now = Utc::now().timestamp_millis() - 10_000;

    for ex in [ExchangeId::Binance, ExchangeId::Hyperliquid] {
        for sym in ["LINK/USDT", "UNI/USDT"] {
            store.update_book(make_book(
                ex,
                sym,
                InstrumentType::Perp,
                vec![(dec!(10.00), dec!(500))],
                vec![(dec!(10.02), dec!(500))],
                now,
            ));
        }
    }

    // 1. 主动限频：单所 1 秒内允许最多 5 笔新开仓，第 6 笔立即拦截，跨过 1 秒后自动恢复
    for i in 0..5 {
        let opp = make_live_perp_test_opp(
            &format!("perp_spatial:LINK/USDT:bn:hl:{}", i),
            "LINK/USDT",
            ExchangeId::Binance,
            Side::Buy,
            ExchangeId::Hyperliquid,
            now + i * 50,
        );
        assert!(risk.validate_opportunity(&opp, &store, &portfolio, now + i * 50).is_ok());
    }
    let burst_6th = make_live_perp_test_opp(
        "perp_spatial:LINK/USDT:bn:hl:6",
        "LINK/USDT",
        ExchangeId::Binance,
        Side::Buy,
        ExchangeId::Hyperliquid,
        now + 300,
    );
    match risk.validate_opportunity(&burst_6th, &store, &portfolio, now + 300) {
        Err(RiskRejectionReason::ExchangeAntiBanShield { rule, .. }) => {
            assert_eq!(rule, "proactive_order_rate_limiter");
        }
        other => panic!("Expected proactive_order_rate_limiter, got {:?}", other),
    }

    // 2. 在途同币对互斥锁 + 15 秒反向对倒拦截
    let t1 = now + 1_500;
    store.update_book(make_book(
        ExchangeId::Binance,
        "UNI/USDT",
        InstrumentType::Perp,
        vec![(dec!(10.00), dec!(500))],
        vec![(dec!(10.02), dec!(500))],
        t1,
    ));
    store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "UNI/USDT",
        InstrumentType::Perp,
        vec![(dec!(10.00), dec!(500))],
        vec![(dec!(10.02), dec!(500))],
        t1,
    ));
    let uni_buy = make_live_perp_test_opp(
        "perp_spatial:UNI/USDT:bn:hl",
        "UNI/USDT",
        ExchangeId::Binance,
        Side::Buy,
        ExchangeId::Hyperliquid,
        t1,
    );
    {
        let _guard = risk.acquire_live_inflight_guard(&uni_buy.legs, t1);
        match risk.validate_opportunity(&uni_buy, &store, &portfolio, t1) {
            Err(RiskRejectionReason::ExchangeAntiBanShield { rule, .. }) => {
                assert_eq!(rule, "inflight_symbol_mutex");
            }
            other => panic!("Expected inflight_symbol_mutex while guard held, got {:?}", other),
        }
    }
    risk.record_order_outcome_feedback(OrderOutcomeFeedback {
        exchange: ExchangeId::Binance,
        symbol: "UNI/USDT",
        instrument: InstrumentType::Perp,
        side: Side::Buy,
        is_rollback: false,
        filled: true,
        error_msg: None,
        now_ms: t1,
    });
    let uni_flip_sell = make_live_perp_test_opp(
        "perp_spatial:UNI/USDT:hl:bn",
        "UNI/USDT",
        ExchangeId::Binance,
        Side::Sell,
        ExchangeId::Hyperliquid,
        t1 + 4_000,
    );
    store.update_book(make_book(
        ExchangeId::Binance,
        "UNI/USDT",
        InstrumentType::Perp,
        vec![(dec!(10.00), dec!(500))],
        vec![(dec!(10.02), dec!(500))],
        t1 + 4_000,
    ));
    store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "UNI/USDT",
        InstrumentType::Perp,
        vec![(dec!(10.00), dec!(500))],
        vec![(dec!(10.02), dec!(500))],
        t1 + 4_000,
    ));
    match risk.validate_opportunity(&uni_flip_sell, &store, &portfolio, t1 + 4_000) {
        Err(RiskRejectionReason::ExchangeAntiBanShield { rule, .. }) => {
            assert_eq!(rule, "anti_wash_flip_15s");
        }
        other => panic!("Expected anti_wash_flip_15s within 15s, got {:?}", other),
    }
}

/// 验证 10 分钟 UFR 报撤比熔断、连续 3 次硬拒单隔离以及 429 / 418 / -4400 网关退避保护。
#[test]
fn test_anti_ban_ufr_guard_consecutive_reject_fuse_and_429_418_4400_backoff() {
    use arb_worker::config::ExecutionMode;
    use arb_worker::execution::portfolio::AccountPortfolio;
    use arb_worker::market::store::MarketStore;
    use arb_worker::risk::{OrderOutcomeFeedback, RiskEngine, RiskRejectionReason};
    use arb_worker::types::Side;

    let mut sys = SystemConfig::paper_sandbox_default();
    sys.execution_mode = ExecutionMode::Live;
    sys.risk.cooldown_ms_per_route = 0;
    let risk = RiskEngine::new(sys.risk.clone(), ExecutionMode::Live);
    let store = MarketStore::new();
    let portfolio = AccountPortfolio::new_paper(&sys.paper, &sys.exchanges.enabled_exchanges());
    portfolio.set_spot_balance(ExchangeId::Hyperliquid, "USDC", dec!(50000));
    let now = Utc::now().timestamp_millis() - 10_000;

    for ex in [ExchangeId::Binance, ExchangeId::Okx, ExchangeId::Hyperliquid] {
        for sym in ["ATOM/USDT", "FIL/USDT", "SOL/USDT"] {
            store.update_book(make_book(
                ex,
                sym,
                InstrumentType::Perp,
                vec![(dec!(10.00), dec!(500))],
                vec![(dec!(10.02), dec!(500))],
                now,
            ));
        }
    }

    // 1. 良性 GTX Post-Only 穿盘拒单（-5022）不计入硬拒单熔断，但连续 12 次零成交会触发 10 分钟 UFR 报撤比保护
    for i in 0..12 {
        risk.record_order_outcome_feedback(OrderOutcomeFeedback {
            exchange: ExchangeId::Binance,
            symbol: "ATOM/USDT",
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            is_rollback: false,
            filled: false,
            error_msg: Some("Binance HTTP 400: {\"code\":-5022,\"msg\":\"Post Only rejected\"}"),
            now_ms: now + i * 100,
        });
    }
    let atom_opp = make_live_perp_test_opp(
        "maker_taker:ATOM/USDT:binance:okx",
        "ATOM/USDT",
        ExchangeId::Binance,
        Side::Buy,
        ExchangeId::Okx,
        now + 1_500,
    );
    match risk.validate_opportunity(&atom_opp, &store, &portfolio, now + 1_500) {
        Err(RiskRejectionReason::ExchangeAntiBanShield { rule, symbol, .. }) => {
            assert_eq!(rule, "ufr_unfilled_ratio_guard");
            assert_eq!(symbol, "ATOM/USDT");
        }
        other => panic!("Expected ufr_unfilled_ratio_guard on ATOM/USDT, got {:?}", other),
    }

    // 2. 同币对 60 秒内连续 3 次硬拒单（如保证金或步长错误）立即冷却该币对 120 秒，且不影响同所其他币对
    for i in 0..3 {
        risk.record_order_outcome_feedback(OrderOutcomeFeedback {
            exchange: ExchangeId::Binance,
            symbol: "FIL/USDT",
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            is_rollback: false,
            filled: false,
            error_msg: Some("Binance HTTP 400: {\"code\":-4164,\"msg\":\"Order's notional must be no smaller than 5\"}"),
            now_ms: now + i * 200,
        });
    }
    let fil_opp = make_live_perp_test_opp(
        "perp_spatial:FIL/USDT:binance:okx",
        "FIL/USDT",
        ExchangeId::Binance,
        Side::Buy,
        ExchangeId::Okx,
        now + 1_000,
    );
    match risk.validate_opportunity(&fil_opp, &store, &portfolio, now + 1_000) {
        Err(RiskRejectionReason::ExchangeAntiBanShield { rule, .. }) => {
            assert_eq!(rule, "consecutive_order_reject_fuse");
        }
        other => panic!("Expected consecutive_order_reject_fuse on FIL/USDT, got {:?}", other),
    }
    let sol_opp = make_live_perp_test_opp(
        "perp_spatial:SOL/USDT:binance:okx",
        "SOL/USDT",
        ExchangeId::Binance,
        Side::Buy,
        ExchangeId::Okx,
        now + 1_000,
    );
    assert!(
        risk.validate_opportunity(&sol_opp, &store, &portfolio, now + 1_000).is_ok(),
        "Symbol-level cooldown on ATOM/FIL must not block healthy SOL/USDT on Binance"
    );

    // 3. HTTP 429 / -1015 触发交易所级退避；HTTP 418 / -4400 量化违规触发 15 分钟交易所级强隔离
    risk.record_order_outcome_feedback(OrderOutcomeFeedback {
        exchange: ExchangeId::Okx,
        symbol: "SOL/USDT",
        instrument: InstrumentType::Perp,
        side: Side::Sell,
        is_rollback: false,
        filled: false,
        error_msg: Some("OKX HTTP 429: {\"code\":\"50011\",\"msg\":\"Too Many Requests\"}"),
        now_ms: now + 1_100,
    });
    match risk.validate_opportunity(&sol_opp, &store, &portfolio, now + 2_500) {
        Err(RiskRejectionReason::ExchangeAntiBanShield { exchange, rule, .. }) => {
            assert_eq!(exchange, "OKX");
            assert_eq!(rule, "http_429_rate_limit_backoff");
        }
        other => panic!("Expected http_429_rate_limit_backoff on OKX, got {:?}", other),
    }

    risk.record_order_outcome_feedback(OrderOutcomeFeedback {
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT",
        instrument: InstrumentType::Perp,
        side: Side::Buy,
        is_rollback: false,
        filled: false,
        error_msg: Some("Binance HTTP 400: {\"code\":-4400,\"msg\":\"Futures Trading Quantitative Rules violated\"}"),
        now_ms: now + 2_600,
    });
    assert!(risk.status_snapshot().isolated_venues.contains(&ExchangeId::Binance));
    for ex in [ExchangeId::Binance, ExchangeId::Hyperliquid] {
        store.update_book(make_book(
            ex,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(dec!(10.00), dec!(500))],
            vec![(dec!(10.02), dec!(500))],
            now + 600_000,
        ));
    }
    let sol_bn_hl = make_live_perp_test_opp(
        "perp_spatial:SOL/USDT:binance:hyperliquid",
        "SOL/USDT",
        ExchangeId::Binance,
        Side::Buy,
        ExchangeId::Hyperliquid,
        now + 600_000,
    );
    match risk.validate_opportunity(&sol_bn_hl, &store, &portfolio, now + 600_000) {
        Err(RiskRejectionReason::ExchangeAntiBanShield { exchange, rule, .. }) => {
            assert_eq!(exchange, "Binance");
            assert_eq!(rule, "http_418_or_quant_rule_4400");
        }
        other => panic!("Expected 15m -4400 isolation still active at +10m, got {:?}", other),
    }
}

/// 验证低换手资金费率策略：整点前卡点窗口、60% APR 严进门槛、4h 防折腾宽出与实盘币安侧 Post-Only 被动建仓路由。
#[tokio::test]
async fn test_low_turnover_funding_pre_settlement_window_wide_exit_and_live_maker_routing() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use async_trait::async_trait;
    use arb_worker::config::ExecutionMode;
    use arb_worker::execution::coordinator::ExecutionCoordinator;
    use arb_worker::execution::ExchangeExecutor;
    use arb_worker::market::store::MarketStore;
    use arb_worker::persistence::ConfigManager;
    use arb_worker::risk::RiskEngine;
    use arb_worker::strategy::funding::FundingRateStrategy;
    use arb_worker::types::{
        ExecutionStatus, FundingRateTick, LegExecutionResult, OrderRequest, OrderType, Side,
    };

    let mut sys = SystemConfig::paper_sandbox_default();
    sys.execution_mode = ExecutionMode::Live;
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis() - 10_000;

    store.set_funding_interval_hours(ExchangeId::Hyperliquid, "ATOM/USDT", 1);
    store.set_funding_interval_hours(ExchangeId::Binance, "ATOM/USDT", 8);
    for ex in [ExchangeId::Hyperliquid, ExchangeId::Binance] {
        store.update_book(make_book(
            ex,
            "ATOM/USDT",
            InstrumentType::Perp,
            vec![(dec!(5.000), dec!(500))],
            vec![(dec!(5.001), dec!(500))],
            now,
        ));
    }

    // 1. LiveWs 距离 1h 整点结算还有 40 分钟（超出 18 分钟卡点窗口）-> 静默等待不提前开仓干扛风险
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hyperliquid,
        symbol: "ATOM/USDT".to_string(),
        funding_rate: dec!(-0.00050),
        mark_price: dec!(5.0005),
        index_price: dec!(5.0005),
        next_funding_time_ms: now + 40 * 60_000,
        timestamp_ms: now,
        source: FeedSource::LiveWs,
    });
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "ATOM/USDT".to_string(),
        funding_rate: dec!(0.00010),
        mark_price: dec!(5.0005),
        index_price: dec!(5.0005),
        next_funding_time_ms: now + 120 * 60_000,
        timestamp_ms: now,
        source: FeedSource::LiveWs,
    });
    let early_opps = FundingRateStrategy::evaluate_for_symbols(
        &sys.strategies.funding,
        &["ATOM/USDT".to_string()],
        &store,
        &sys.exchanges,
        now,
    );
    assert!(
        early_opps.is_empty(),
        "Live funding must wait for pre-settlement window instead of entering 40m early"
    );

    // 2. 进入整点结算前 10 分钟窗口 -> 触发建仓，且实盘协调器自动将 Binance 腿置为 Post-Only Maker 被动挂单！
    for ex in [ExchangeId::Hyperliquid, ExchangeId::Binance] {
        store.update_book(make_book(
            ex,
            "ATOM/USDT",
            InstrumentType::Perp,
            vec![(dec!(5.000), dec!(5_000))],
            vec![(dec!(5.001), dec!(5_000))],
            now + 6_000,
        ));
    }
    store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(500_000))],
        vec![(dec!(1.0001), dec!(500_000))],
        now + 6_000,
    ));
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hyperliquid,
        symbol: "ATOM/USDT".to_string(),
        funding_rate: dec!(-0.00160),
        mark_price: dec!(5.0005),
        index_price: dec!(5.0005),
        next_funding_time_ms: now + 10 * 60_000,
        timestamp_ms: now + 6_000,
        source: FeedSource::LiveWs,
    });
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "ATOM/USDT".to_string(),
        funding_rate: dec!(0.00060),
        mark_price: dec!(5.0005),
        index_price: dec!(5.0005),
        next_funding_time_ms: now + 15 * 60_000,
        timestamp_ms: now + 6_000,
        source: FeedSource::LiveWs,
    });
    let mut atom_specs = std::collections::HashMap::new();
    for ex in [ExchangeId::Hyperliquid, ExchangeId::Binance] {
        atom_specs.insert(
            (ex, "ATOM/USDT".to_string(), InstrumentType::Perp),
            arb_strategy::StrategyMarketSpec::new(
                dec!(0.001),
                dec!(0.1),
                dec!(0.1),
                dec!(10),
                Decimal::ONE,
            ),
        );
    }
    let ready_opps = FundingRateStrategy::evaluate_for_algorithm_with_specs(
        arb_worker::types::AlgorithmId::CrossPerpFundingArb,
        &sys.strategies.funding,
        &["ATOM/USDT".to_string()],
        &store,
        &sys.exchanges,
        None,
        Some(&atom_specs),
        now + 6_000,
    );
    let hl_long_bn_short = ready_opps
        .iter()
        .find(|o| o.route_key == "cross_funding:ATOM/USDT:hyperliquid:binance")
        .expect("Must emit cross-funding inside T-10m pre-settlement window");
    assert_eq!(hl_long_bn_short.legs[0].exchange, ExchangeId::Hyperliquid);
    assert_eq!(hl_long_bn_short.legs[1].exchange, ExchangeId::Binance);

    struct LiveFundingMakerVerifyExec {
        calls: AtomicUsize,
        first_ex: parking_lot::Mutex<Option<(ExchangeId, OrderType, rust_decimal::Decimal)>>,
        second_ex: parking_lot::Mutex<Option<(ExchangeId, OrderType)>>,
    }

    #[async_trait]
    impl ExchangeExecutor for LiveFundingMakerVerifyExec {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            let idx = self.calls.fetch_add(1, Ordering::SeqCst);
            let px = req.limit_price.unwrap_or(dec!(5.000));
            if idx == 0 {
                *self.first_ex.lock() = Some((req.exchange, req.order_type, px));
            } else {
                *self.second_ex.lock() = Some((req.exchange, req.order_type));
            }
            LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id,
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: req.quantity,
                avg_fill_price: px,
                fee_usd: dec!(0.01),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: req.is_rollback,
                certainty: arb_worker::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some(format!("ord-{}", idx)),
                error: None,
                latency_us: 80,
                execution_microstructure: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
            }
        }
    }

    let mock_exec = Arc::new(LiveFundingMakerVerifyExec {
        calls: AtomicUsize::new(0),
        first_ex: parking_lot::Mutex::new(None),
        second_ex: parking_lot::Mutex::new(None),
    });
    let cfg_mgr = ConfigManager::new(sys.clone(), None);
    let risk = RiskEngine::new_with_manager(cfg_mgr.clone());
    let coord = ExecutionCoordinator::new_with_manager(
        mock_exec.clone(),
        risk,
        store.clone(),
        cfg_mgr,
    );
    let rep = coord.execute_opportunity(hl_long_bn_short).await;
    assert_eq!(rep.status, ExecutionStatus::Filled);
    assert_eq!(
        *mock_exec.first_ex.lock(),
        Some((ExchangeId::Binance, OrderType::PostOnly, dec!(5.001))),
        "Live funding entry must rest Post-Only Maker on Binance best_ask first"
    );
    assert_eq!(
        *mock_exec.second_ex.lock(),
        Some((ExchangeId::Hyperliquid, OrderType::IocLimit)),
        "Hyperliquid leg must execute Taker hedge only after Binance Maker fills"
    );

    // 3. 宽出验证：只要净年化仍为正（如 +3.5% APR < 旧退出线 5%），即使持有超过 6 小时也绝不平仓白亏双程手续费！
    let node = WorkerExecutionNode::from_system_config(sys);
    node.position_mgr
        .record_hedged_opportunity_entry(hl_long_bn_short, &rep, &store);
    assert_eq!(node.position_mgr.open_count(), 1);
    let small_pos_store = MarketStore::new();
    small_pos_store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(500_000))],
        vec![(dec!(1.0001), dec!(500_000))],
        now,
    ));
    small_pos_store.set_funding_interval_hours(ExchangeId::Hyperliquid, "ATOM/USDT", 1);
    small_pos_store.set_funding_interval_hours(ExchangeId::Binance, "ATOM/USDT", 8);
    for ex in [ExchangeId::Hyperliquid, ExchangeId::Binance] {
        small_pos_store.update_book(make_book(
            ex,
            "ATOM/USDT",
            InstrumentType::Perp,
            vec![(dec!(5.000), dec!(500))],
            vec![(dec!(5.001), dec!(500))],
            now + 6 * 3_600_000,
        ));
    }
    small_pos_store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hyperliquid,
        symbol: "ATOM/USDT".to_string(),
        funding_rate: Decimal::ZERO,
        mark_price: dec!(5.0005),
        index_price: dec!(5.0005),
        next_funding_time_ms: now + 7 * 3_600_000,
        timestamp_ms: now + 6 * 3_600_000,
        source: FeedSource::LiveWs,
    });
    small_pos_store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "ATOM/USDT".to_string(),
        funding_rate: dec!(0.000032), // +3.5% APR > 0%
        mark_price: dec!(5.0005),
        index_price: dec!(5.0005),
        next_funding_time_ms: now + 8 * 3_600_000,
        timestamp_ms: now + 6 * 3_600_000,
        source: FeedSource::LiveWs,
    });
    assert!(
        node.position_mgr
            .mark_to_market(&small_pos_store, dec!(5.0))
            .is_empty(),
        "Positive +3.5% APR carry must keep collecting yield instead of paying ~19 bps exit fees"
    );
    let _ = Side::Buy;
}

#[tokio::test]
async fn test_funding_entry_exit_pnl_and_cross_stablecoin_fx_accounting() {
    use std::sync::Arc;
    use arb_worker::types::{
        ArbitrageOpportunity, PlannedLeg, Side, StrategyKind,
    };

    let mut sys = SystemConfig::paper_sandbox_default();
    sys.exchanges.hyperliquid.enabled = true;
    let node = WorkerExecutionNode::from_system_config(sys);
    let now = Utc::now().timestamp_millis();

    // Seed USDC/USDT = 1.0020 (+20 bps premium) on Binance Spot
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(1.0019), dec!(50000))],
        vec![(dec!(1.0021), dec!(50000))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "OP/USDT",
        InstrumentType::Perp,
        vec![(dec!(1.0018), dec!(5000))],
        vec![(dec!(1.0020), dec!(5000))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "OP/USDT",
        InstrumentType::Perp,
        vec![(dec!(0.9995), dec!(5000))],
        vec![(dec!(0.9998), dec!(5000))],
        now,
    ));

    // 1. Cross-Perp Funding Entry: Buy 100 OP on Binance @ 1.0020 USDT, Sell 100 OP on Hyperliquid @ 0.9995 USDC (= 1.001499 USDT).
    //    Opening a lifecycle carry position must ONLY realize -entry_fees (NOT unrealized entry basis or raw USDC/USDT gap!).
    let mut funding_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: uuid::Uuid::new_v4(),
        strategy: StrategyKind::FundingRate,
        algorithm: arb_worker::types::AlgorithmId::CrossPerpFundingArb,
        route_key: "cross_funding:OP/USDT:binance:hyperliquid".to_string(),
        summary: "OP Cross-Perp Carry".to_string(),
        raw_spread_bps: dec!(18.0),
        estimated_cost_bps: dec!(9.5),
        factor_score_bps: dec!(8.5),
        edge_estimate: None,
        notional_usd: dec!(100.20),
        annualized_yield_pct: Some(dec!(85.0)),
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "OP/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(1.0020),
                quantity: dec!(100),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Hyperliquid,
                symbol: "OP/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(0.9995),
                quantity: dec!(100),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now,
        intent_kind: arb_worker::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    let mut open_rep = node.coordinator.execute_opportunity(&funding_opp).await;
    assert_eq!(open_rep.status, arb_worker::types::ExecutionStatus::Filled);
    assert_eq!(
        open_rep.realized_pnl_usd,
        -open_rep.total_fees_usd,
        "Funding entry must book only -entry_fees at open time, got {} vs fees {}",
        open_rep.realized_pnl_usd,
        open_rep.total_fees_usd
    );
    open_rep.execution_instance_id = Some("live-tyo-hl-bn-cross-funding".to_string());
    funding_opp.notional_usd = open_rep.notional_usd;
    node.position_mgr
        .record_hedged_opportunity_entry(&funding_opp, &open_rep, &node.store);

    // 2. Exit after favorable basis convergence: Binance rises to 1.0030 USDT, Hyperliquid stays 0.9990 USDC
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "OP/USDT",
        InstrumentType::Perp,
        vec![(dec!(1.0030), dec!(5000))],
        vec![(dec!(1.0032), dec!(5000))],
        now + 60_000,
    ));
    node.store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "OP/USDT",
        InstrumentType::Perp,
        vec![(dec!(0.9988), dec!(5000))],
        vec![(dec!(0.9990), dec!(5000))],
        now + 60_000,
    ));
    let pos_id = node.position_mgr.all_positions()[0].id;
    let (closed, close_rep) = node
        .position_mgr
        .close_position_with_report(
            pos_id,
            Arc::new(node.paper_executor.clone()),
            Some(&node.store),
            "Test basis convergence unwind",
        )
        .await
        .unwrap();
    assert_eq!(
        close_rep.execution_instance_id.as_deref(),
        Some("live-tyo-hl-bn-cross-funding")
    );
    assert!(
        close_rep
            .leg_results
            .iter()
            .all(|l| !l.is_rollback && l.success),
        "OMS-P0-01: Planned dual-leg position exits must execute as reduce_only normal orders (is_rollback = false)"
    );
    // Round-trip sum (open_rep.realized_pnl_usd + close_rep.realized_pnl_usd) == closed.net_pnl_usd (with 0 funding)
    let round_trip_realized = (open_rep.realized_pnl_usd + close_rep.realized_pnl_usd).round_dp(4);
    assert!(
        (round_trip_realized - closed.net_pnl_usd).abs() <= dec!(0.0002),
        "Open + Close realized PnL ({}) must conserve exact round-trip net PnL ({})",
        round_trip_realized,
        closed.net_pnl_usd
    );
    node.record_closed_position_outcome(&closed, close_rep);
    assert_eq!(node.fills_total(), 1);

    // 3. Coincident 1h x 8h reverse-settlement trap check (with 1:1 USDC/USDT parity):
    //    At T-10m before 08:00 UTC, HL (1h) pays +2.8 bps to Long, while Binance (8h) charges -3.5 bps to Short!
    //    Entering before 08:00 UTC would suffer an immediate -0.7 bps net funding deduction on settlement #1 -> MUST block!
    use arb_worker::strategy::funding::FundingRateStrategy;
    use arb_worker::types::FundingRateTick;
    let t2 = now + 120_000;
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(1.0000), dec!(50000))],
        vec![(dec!(1.0000), dec!(50000))],
        t2,
    ));
    node.store
        .set_funding_interval_hours(ExchangeId::Hyperliquid, "OP/USDT", 1);
    node.store
        .set_funding_interval_hours(ExchangeId::Binance, "OP/USDT", 8);
    for ex in [ExchangeId::Binance, ExchangeId::Hyperliquid] {
        node.store.update_book(make_book(
            ex,
            "OP/USDT",
            InstrumentType::Perp,
            vec![(dec!(1.0000), dec!(5000))],
            vec![(dec!(1.0001), dec!(5000))],
            t2,
        ));
    }
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hyperliquid,
        symbol: "OP/USDT".to_string(),
        funding_rate: dec!(-0.00052), // Long receives +5.2 bps/1h (< 6.0 bps BN 8h charge at coincident boundary, clears 2x VIP0 cost post-boundary!)
        mark_price: dec!(1.0000),
        index_price: dec!(1.0000),
        next_funding_time_ms: t2 + 10 * 60_000,
        timestamp_ms: t2,
        source: FeedSource::LiveWs,
    });
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "OP/USDT".to_string(),
        funding_rate: dec!(-0.00060), // Short PAYS -6.0 bps at the SAME 08:00 UTC boundary!
        mark_price: dec!(1.0000),
        index_price: dec!(1.0000),
        next_funding_time_ms: t2 + 10 * 60_000,
        timestamp_ms: t2,
        source: FeedSource::LiveWs,
    });
    let cfg = node.config_mgr.get();
    let trap_opps = FundingRateStrategy::evaluate_for_symbols(
        &cfg.strategies.funding,
        &["OP/USDT".to_string()],
        &node.store,
        &cfg.exchanges,
        t2,
    );
    assert!(
        !trap_opps
            .iter()
            .any(|o| o.route_key == "cross_funding:OP/USDT:hyperliquid:binance"),
        "Must block entering Long HL / Short BN 10m before coincident 08:00 UTC settlement when BN 8h charge (-3.5 bps) exceeds HL 1h payout (+2.8 bps)"
    );

    // Once 08:00 UTC passes (BN next settlement is +7h10m away, HL next settlement is +10m away), entry is safe and fires!
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(500_000))],
        vec![(dec!(1.0001), dec!(500_000))],
        t2 + 1_000,
    ));
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hyperliquid,
        symbol: "OP/USDT".to_string(),
        funding_rate: dec!(-0.00048),
        mark_price: dec!(1.0000),
        index_price: dec!(1.0000),
        next_funding_time_ms: t2 + 10 * 60_000,
        timestamp_ms: t2 + 1_000,
        source: FeedSource::LiveWs,
    });
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "OP/USDT".to_string(),
        funding_rate: dec!(-0.00035),
        mark_price: dec!(1.0000),
        index_price: dec!(1.0000),
        next_funding_time_ms: t2 + 430 * 60_000,
        timestamp_ms: t2 + 1_000,
        source: FeedSource::LiveWs,
    });
    let post_boundary_opps = FundingRateStrategy::evaluate_for_symbols(
        &cfg.strategies.funding,
        &["OP/USDT".to_string()],
        &node.store,
        &cfg.exchanges,
        t2 + 1_000,
    );
    assert!(
        post_boundary_opps
            .iter()
            .any(|o| o.route_key == "cross_funding:OP/USDT:hyperliquid:binance"),
        "After 8h boundary passes, 7 clean 1h HL settlements remain so Long HL / Short BN must fire"
    );
}

#[tokio::test]
async fn test_lead_maker_basis_reversion_triple_barrier_and_50col_parquet() {
    use arb_worker::execution::DynamicModeExecutor;
    use arb_worker::node::WorkerExecutionNode;
    use arb_worker::quant::parquet_writer::{
        append_rows_to_daily_parquet, read_parquet_compact_samples, ActiveParquetDayCursor,
        LabeledFeatureRow, FEATURE_COLUMNS,
    };
    use arb_worker::strategy::spatial::SpatialArbitrageStrategy;
    use arb_worker::types::{
        ArbitrageOpportunity, ExecutionStatus, PlannedLeg, Side, StrategyKind,
    };
    use std::sync::Arc;
    use uuid::Uuid;

    assert_eq!(FEATURE_COLUMNS.len(), 50);

    // 1. Verify 50-col Parquet round-trip & 29-feature projection
    let tmp_dir = std::env::temp_dir().join(format!("arb_pq50_test_{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let mut cursor = ActiveParquetDayCursor::default();
    let row = LabeledFeatureRow {
        timestamp_ms: 1_780_000_000_000,
        symbol: "ETC/USDT".to_string(),
        primary_exchange: "binance".to_string(),
        mid_price_usd: 25.0,
        obi_top10: 0.42,
        ofi_top5_norm: 0.35,
        vamp_pressure_bps: 1.8,
        hl_vs_binance_basis_bps: -12.5,
        net_long_15m_bps: 11.2,
        net_short_15m_bps: -18.4,
        ..Default::default()
    };
    let pq_path =
        append_rows_to_daily_parquet(&tmp_dir, "2026-12-13", 7, &mut cursor, &[row]).unwrap();
    let samples = read_parquet_compact_samples(&pq_path).unwrap();
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].features.len(), 33);
    assert!((samples[0].features[18] - 0.35).abs() < 1e-4);

    // 2. Verify lead_basis_mr full-cycle signal -> entry (-fees) -> 82% reversion auto-close (+profit)
    let spatial_detector = SpatialArbitrageStrategy::dynamic();
    let mut sys_cfg = paper_l2_worker_config();
    sys_cfg.exchanges.hyperliquid.enabled = true;
    sys_cfg.exchanges.hyperliquid.maker_fee_bps = dec!(1.5);
    sys_cfg.exchanges.hyperliquid.perp_taker_fee_bps = dec!(4.5);
    sys_cfg.exchanges.binance.perp_taker_fee_bps = dec!(5.0);
    sys_cfg.strategies.spatial.symbols = vec!["ETC/USDT".to_string()];
    sys_cfg.strategies.spatial.target_notional_usd = dec!(100);
    let node = WorkerExecutionNode::from_system_config(sys_cfg);
    node.portfolio
        .set_spot_balance(ExchangeId::Hyperliquid, "USDC", dec!(50000));
    let now = Utc::now().timestamp_millis() - 8_200;

    let baseline = [
        dec!(0.0),
        dec!(1.0),
        dec!(-1.0),
        dec!(0.5),
        dec!(-0.5),
        dec!(1.2),
        dec!(-1.2),
        dec!(0.4),
        dec!(-0.4),
        dec!(0.8),
        dec!(-0.8),
        dec!(0.0),
        dec!(0.2),
        dec!(-0.2),
    ];
    spatial_detector.seed_spread_history(
        ExchangeId::Hyperliquid,
        ExchangeId::Binance,
        "ETC/USDT",
        &baseline,
        now - 40_000,
    );

    // Dislocate HL Perp -32 bps cheaper than Binance Perp (clears 4-leg lifecycle fees + exit half-spread ~21.0 bps at 82% capture)
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(500_000))],
        vec![(dec!(1.0001), dec!(500_000))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "ETC/USDT",
        InstrumentType::Perp,
        vec![(dec!(20.0000), dec!(2000))],
        vec![(dec!(20.0020), dec!(2000))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "ETC/USDT",
        InstrumentType::Perp,
        vec![(dec!(20.0980), dec!(2000))],
        vec![(dec!(20.1000), dec!(2000))],
        now,
    ));
    let mut etc_specs = std::collections::HashMap::new();
    for ex in [ExchangeId::Hyperliquid, ExchangeId::Binance] {
        etc_specs.insert(
            (ex, "ETC/USDT".to_string(), InstrumentType::Perp),
            arb_strategy::StrategyMarketSpec::new(
                dec!(0.001),
                dec!(0.01),
                dec!(0.01),
                dec!(10),
                Decimal::ONE,
            ),
        );
    }
    let cfg = node.config_mgr.get();
    let opps = spatial_detector.evaluate_config_with_specs(
        &cfg.strategies.spatial,
        &node.store,
        &cfg.exchanges,
        Some(&node.portfolio),
        Some(&etc_specs),
        now,
    );
    let lead_opp = opps
        .iter()
        .find(|o| o.route_key.starts_with("lead_basis_mr:ETC/USDT:hyperliquid:binance:buy"))
        .expect("lead_basis_mr must trigger when HL Perp dislocates below BN Perp clearing full Wave-2A maker friction");
    assert!(lead_opp.effective_ranking_bps() >= dec!(1.8));

    // Resting PostOnly Maker Buy @ 20.0000 requires a strict crossing tick (< 20.0000) in PaperExecutor!
    let store_for_fill = node.store.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(45)).await;
        let tick_ts = Utc::now().timestamp_millis();
        store_for_fill.update_book(make_book(
            ExchangeId::Hyperliquid,
            "ETC/USDT",
            InstrumentType::Perp,
            vec![(dec!(19.9960), dec!(200))],
            vec![(dec!(19.9990), dec!(200))],
            tick_ts,
        ));
    });

    let entry_rep = node.coordinator.execute_opportunity(lead_opp).await;
    assert_eq!(entry_rep.status, ExecutionStatus::Filled);
    assert!(
        entry_rep.realized_pnl_usd < Decimal::ZERO,
        "Lifecycle basis entry must book only -entry_fees at open"
    );
    node.position_mgr
        .record_hedged_opportunity_entry(lead_opp, &entry_rep, &node.store);
    assert_eq!(node.position_mgr.open_count(), 1);

    // Converge HL Perp back to Binance Perp -> mark_to_market must trigger auto-close with net positive PnL
    let converge_ts = Utc::now().timestamp_millis();
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "ETC/USDT",
        InstrumentType::Perp,
        vec![(dec!(20.0640), dec!(200))],
        vec![(dec!(20.0660), dec!(200))],
        converge_ts,
    ));
    node.store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "ETC/USDT",
        InstrumentType::Perp,
        vec![(dec!(20.0550), dec!(200))],
        vec![(dec!(20.0570), dec!(200))],
        converge_ts,
    ));
    let exit_ids = node.position_mgr.mark_to_market(&node.store, dec!(5.0));
    assert_eq!(exit_ids.len(), 1);
    let dyn_exec: Arc<dyn arb_worker::execution::ExchangeExecutor> =
        Arc::new(DynamicModeExecutor::new(
            node.config_mgr.clone(),
            node.paper_executor.clone(),
            node.live_executor.clone(),
        ));
    let (closed, close_rep) = node
        .position_mgr
        .close_position_with_report(exit_ids[0], Arc::clone(&dyn_exec), Some(&node.store), "basis converged")
        .await
        .unwrap();
    assert!(
        closed.net_pnl_usd > Decimal::ZERO && close_rep.realized_pnl_usd > Decimal::ZERO,
        "Full-cycle 4-leg converged trade must yield strictly positive net PnL: closed.net_pnl={}",
        closed.net_pnl_usd
    );

    // 3. Verify 1-leg directional quant Triple-Barrier take-profit auto-close
    let dir_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: arb_worker::types::AlgorithmId::QuantOfiLeadLag,
        route_key: "quant_ofi:ETC/USDT:hyperliquid:long".to_string(),
        summary: "OFI Long".to_string(),
        raw_spread_bps: dec!(20.0),
        estimated_cost_bps: dec!(9.0),
        factor_score_bps: dec!(11.0),
        edge_estimate: None,
        notional_usd: dec!(100),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Hyperliquid,
            symbol: "ETC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: dec!(20.0570),
            quantity: dec!(5.0),
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: now + 6_000,
        intent_kind: arb_worker::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    let dir_entry = node.coordinator.execute_opportunity(&dir_opp).await;
    assert_eq!(dir_entry.status, ExecutionStatus::Filled);
    node.position_mgr
        .record_hedged_opportunity_entry(&dir_opp, &dir_entry, &node.store);
    assert!(node.position_mgr.has_open_opportunity_position(&dir_opp));

    // Move HL bid up +25 bps (> 17 bps TP barrier) -> settle_due_directional_positions must auto-close!
    node.store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "ETC/USDT",
        InstrumentType::Perp,
        vec![(dec!(20.1150), dec!(200))],
        vec![(dec!(20.1180), dec!(200))],
        Utc::now().timestamp_millis(),
    ));
    let dir_closes = node
        .position_mgr
        .settle_due_directional_positions(&node.store, dyn_exec)
        .await;
    assert_eq!(dir_closes.len(), 1);
    assert!(dir_closes[0].notes.contains("TAKE_PROFIT"));
    assert!(dir_closes[0].realized_pnl_usd > Decimal::ZERO);
    assert!(!node.position_mgr.has_open_opportunity_position(&dir_opp));
    spatial_detector.clear_spread_history();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn test_high_volume_symbol_normalizer_delta_store_and_bounded_outbox_pipeline() {
    use arb_worker::agent::outbox::ResilientOutbox;
    use arb_worker::market::hotcoin::decode_hotcoin_ws_bytes_into;
    use arb_worker::market::SymbolNormalizer;
    use arb_worker::types::{ArbitrageOpportunity, PlannedLeg, Side, StrategyKind};
    use uuid::Uuid;

    let mut universe = Vec::with_capacity(120);
    for idx in 0..120 {
        universe.push(format!("COIN{idx}/USDT"));
    }
    universe.push("BTC/USDT".to_string());
    universe.push("ETH/USDT".to_string());

    let normalizer = SymbolNormalizer::new(&universe);
    for _ in 0..2_500 {
        assert_eq!(normalizer.resolve("btc_usdt"), Some("BTC/USDT"));
        assert_eq!(normalizer.resolve("BTC-USDT-SWAP"), Some("BTC/USDT"));
        assert_eq!(normalizer.resolve("ethusdt_perp"), Some("ETH/USDT"));
        assert_eq!(normalizer.resolve("coin99_usdt"), Some("COIN99/USDT"));
    }

    let mut scratch = Vec::with_capacity(1024);
    let plain = br#"{"event":"pong"}"#;
    assert_eq!(
        decode_hotcoin_ws_bytes_into(plain, &mut scratch),
        Some(r#"{"event":"pong"}"#)
    );

    // 验证增量盘口游标仅返回游标推进后发生更新的账本
    let store = arb_worker::market::store::MarketStore::new();
    let now = Utc::now().timestamp_millis();
    store.update_book(make_book(
        ExchangeId::Astralx,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(90000), dec!(2))],
        vec![(dec!(90010), dec!(2))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Astralx,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3000), dec!(10))],
        vec![(dec!(3002), dec!(10))],
        now,
    ));
    let (init_books, rev1) = store.books_for_exchange_since(ExchangeId::Astralx, 5, 0);
    assert_eq!(init_books.len(), 2);
    assert!(rev1 >= 2);

    let (empty_delta, rev_same) = store.books_for_exchange_since(ExchangeId::Astralx, 5, rev1);
    assert!(empty_delta.is_empty());
    assert_eq!(rev_same, rev1);

    store.update_book(make_book(
        ExchangeId::Astralx,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3005), dec!(10))],
        vec![(dec!(3007), dec!(10))],
        now + 20,
    ));
    let (eth_only_delta, rev2) = store.books_for_exchange_since(ExchangeId::Astralx, 5, rev1);
    assert_eq!(eth_only_delta.len(), 1);
    assert_eq!(eth_only_delta[0].symbol, "ETH/USDT");
    assert!(rev2 > rev1);

    // 验证有界 FIFO 去重集在 5,000 条海量信号冲击下零内存泄漏，且滑动窗口切片不重叠
    let outbox = ResilientOutbox::new(128);
    for idx in 0..5_000 {
        let opp = ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: arb_worker::types::AlgorithmId::SpatialTakerTaker,
            route_key: format!("spatial:COIN{}/USDT:binance:hotcoin", idx % 90),
            summary: "burst".to_string(),
            raw_spread_bps: dec!(18),
            estimated_cost_bps: dec!(8),
            factor_score_bps: dec!(10),
            edge_estimate: None,
            notional_usd: dec!(50),
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Astralx,
                    symbol: "BTC/USDT".to_string(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    expected_price: dec!(90010),
                    quantity: dec!(0.01),
                    client_order_id: None,
                    reduce_only: false,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Astralx,
                    symbol: "ETH/USDT".to_string(),
                    instrument: InstrumentType::Spot,
                    side: Side::Sell,
                    expected_price: dec!(3005),
                    quantity: dec!(0.30),
                    client_order_id: None,
                    reduce_only: false,
                },
            ],
            detected_at_ms: now,
        intent_kind: arb_worker::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
        let _ = outbox.try_enqueue_opportunity_with_probe(opp, store.clone());
        if idx % 256 == 0 {
            outbox.drain_ingress_and_spawn_probes(true);
        }
    }
    outbox.drain_ingress_and_spawn_probes(true);
    assert!(
        outbox.seen_dedup_len() <= 128 * 4,
        "Outbox seen_opps deduplication ring leaked beyond bounded cap: {}",
        outbox.seen_dedup_len()
    );

    let win1 = outbox.pending_batch_windowed(0, 20, 0, 10);
    let win2 = outbox.pending_batch_windowed(20, 20, 0, 10);
    assert_eq!(win1.opportunities.len(), 20);
    assert_eq!(win2.opportunities.len(), 20);
    assert_ne!(win1.opportunities[0].id, win2.opportunities[0].id);

    tokio::time::sleep(std::time::Duration::from_millis(165)).await;
    outbox.tick_decay_probes();
    outbox.tick_decay_probes();
    tokio::time::sleep(std::time::Duration::from_millis(115)).await;
    outbox.tick_decay_probes();
    assert!(
        !outbox.pending_decay_samples().is_empty(),
        "Single batched DecayProbeScheduler must emit t+50ms/t+150ms decay samples without tokio::spawn storms"
    );
}

#[tokio::test]
async fn test_high_latency_execution_lead_stagger_and_nonblocking_shard_isolation() {
    use async_trait::async_trait;
    use arb_worker::config::ExecutionMode;
    use arb_worker::execution::coordinator::ExecutionCoordinator;
    use arb_worker::execution::ExchangeExecutor;
    use arb_worker::market::rtt_prober::ExchangeRttProber;
    use arb_worker::persistence::ConfigManager;
    use arb_worker::risk::RiskEngine;
    use arb_worker::types::{
        ArbitrageOpportunity, ExecutionStatus, LegExecutionResult, OrderRequest, PlannedLeg, Side,
        StrategyKind, VenueLatencyProbe,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Instant;
    use uuid::Uuid;

    struct AsymmetricLatencyExecutor {
        fast_leg_calls: AtomicUsize,
        reject_slow_early: bool,
        slow_delay_ms: u64,
    }

    #[async_trait]
    impl ExchangeExecutor for AsymmetricLatencyExecutor {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            if req.exchange == ExchangeId::Hotcoin {
                if self.reject_slow_early {
                    tokio::time::sleep(std::time::Duration::from_millis(15)).await;
                    return LegExecutionResult {
                        leg_index,
                        client_order_id: req.client_order_id,
                        exchange: req.exchange,
                        symbol: req.symbol,
                        instrument: req.instrument,
                        side: req.side,
                        requested_qty: req.quantity,
                        filled_qty: Decimal::ZERO,
                        avg_fill_price: Decimal::ZERO,
                        fee_usd: Decimal::ZERO,
                        authoritative_fee_usd: None,
                        success: false,
                        is_rollback: req.is_rollback,
                        certainty: arb_worker::types::OrderDeliveryCertainty::RejectedZeroExposure,
                        exchange_order_id: None,
                        error: Some("Hotcoin IOC liquidity exhausted".to_string()),
                        latency_us: 15_000,
                        execution_microstructure: None,
                        fee_in_base_qty: Decimal::ZERO,
                        account_id: None,
                        quote_to_usd_fx: Some(Decimal::ONE),
                    };
                }
                tokio::time::sleep(std::time::Duration::from_millis(self.slow_delay_ms)).await;
            } else {
                self.fast_leg_calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id,
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: req.quantity,
                avg_fill_price: req.limit_price.unwrap_or(dec!(100)),
                fee_usd: dec!(0.02),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: req.is_rollback,
                certainty: arb_worker::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("ord-1".to_string()),
                error: None,
                latency_us: 10_000,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                execution_microstructure: None,
            }
        }
    }

    // 1. 验证高延迟慢腿先行（Hotcoin RTT=420ms vs Binance RTT=12ms）：
    // 当慢腿在先行窗口内拒单时，快腿根本不会发出，实现 0 裸露敞口与 0 回滚手续费磨损！
    let mut live_sys = SystemConfig::paper_sandbox_default();
    live_sys.execution_mode = ExecutionMode::Live;
    let live_risk = live_sys.risk.clone();
    let cfg_mgr = ConfigManager::new_in_memory(live_sys);
    let store = arb_worker::market::store::MarketStore::new();
    let risk = RiskEngine::new(live_risk, ExecutionMode::Live);
    let mock_exec = Arc::new(AsymmetricLatencyExecutor {
        fast_leg_calls: AtomicUsize::new(0),
        reject_slow_early: true,
        slow_delay_ms: 300,
    });
    let coord = ExecutionCoordinator::new_with_manager(
        mock_exec.clone(),
        risk,
        store.clone(),
        cfg_mgr,
    );
    coord.attach_rtt_prober(ExchangeRttProber::new(vec![
        VenueLatencyProbe {
            exchange: ExchangeId::Binance,
            rtt_ms: 12,
        },
        VenueLatencyProbe {
            exchange: ExchangeId::Hotcoin,
            rtt_ms: 420,
        },
    ]));

    let test_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: arb_worker::types::AlgorithmId::SpatialTakerTaker,
        route_key: "spatial:SOL/USDT:hotcoin:binance".to_string(),
        summary: "High-RTT Lead Dispatch".to_string(),
        raw_spread_bps: dec!(35),
        estimated_cost_bps: dec!(12),
        factor_score_bps: dec!(23),
        edge_estimate: None,
        notional_usd: dec!(100),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Sell,
                expected_price: dec!(150.50),
                quantity: dec!(1.0),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Hotcoin,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(150.00),
                quantity: dec!(1.0),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: Utc::now().timestamp_millis(),
        intent_kind: arb_worker::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    let rep = coord.execute_opportunity(&test_opp).await;
    assert_eq!(rep.status, ExecutionStatus::RolledBack);
    assert_eq!(
        mock_exec.fast_leg_calls.load(Ordering::SeqCst),
        0,
        "Fast leg on Binance must NOT be fired when high-latency Hotcoin leg rejects early in lead window"
    );
    assert!(rep.rollback_results.is_empty());
    assert_eq!(rep.total_fees_usd, Decimal::ZERO);

    // 2. 验证分片非阻塞调度器：即便某笔被动做市挂单驻留 >1,000ms，分片评估仍在微秒/毫秒级立即返回且不阻塞其他币对成交
    let paper_cfg = paper_l2_worker_config();
    let node = WorkerExecutionNode::from_system_config(paper_cfg);
    let now = Utc::now().timestamp_millis();
    // BTC 触发被动 Maker-Taker（模拟盘若未吃单将驻留 1,100ms），ETH 触发瞬时双腿套利
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95400), dec!(5))],
        vec![(dec!(95410), dec!(5))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Hotcoin,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95000), dec!(5))],
        vec![(dec!(95020), dec!(5))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3000), dec!(20))],
        vec![(dec!(3001), dec!(20))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3018), dec!(20))],
        vec![(dec!(3020), dec!(20))],
        now,
    ));

    let t_dispatch = Instant::now();
    let mut handles = node.dispatch_dirty_batch_async(&["BTC/USDT".to_string()]);
    let btc_dispatch_elapsed = t_dispatch.elapsed();
    assert!(
        btc_dispatch_elapsed.as_millis() < 50,
        "Non-blocking shard dispatch must return immediately without awaiting order rest/RTT (took {:?})",
        btc_dispatch_elapsed
    );
    let eth_handles = node.dispatch_dirty_batch_async(&["ETH/USDT".to_string()]);
    handles.extend(eth_handles);
    for h in handles {
        let _ = h.await;
    }
    assert!(node.fills_total() >= 1);
}

#[test]
fn test_worker_audit_remediations_lease_fencing_breaker_vwap_and_outbox() {
    use arb_worker::agent::outbox::{AlphaDecaySample, ResilientOutbox};
    use arb_worker::agent::{apply_control_plane_sync, enforce_autonomous_lease_ttl_safe_hold};
    use arb_worker::config::ExecutionMode;
    use arb_worker::node::WorkerExecutionNode;
    use arb_worker::types::{
        AlgorithmId, ArbitrageOpportunity, ExecutionReport, ExecutionStatus, NodeRiskQuota,
        PlacementPolicy, PlannedLeg, Side, StrategyAssignmentLease, StrategyKind,
        WorkerCommandSyncResponse, WorkerNodeStatus, WorkerRuntimeConfigSync,
    };
    use uuid::Uuid;

    let cfg = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..Default::default()
    };
    let node = WorkerExecutionNode::from_system_config(cfg);
    let now = Utc::now().timestamp_millis();

    let expired_lease = StrategyAssignmentLease {
        instance_id: "live-spatial-1".to_string(),
        strategy_name: "Spatial Live".to_string(),
        archetype_key: "spatial_taker_taker".to_string(),
        stage_key: "production_live".to_string(),
        assigned_node_id: Some("worker-sg".to_string()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 7,
        lease_expires_at_ms: now + 5_000,
        lease_ttl_remaining_ms: 5_000,
        symbols: vec!["SOL/USDT".to_string()],
        account_ids: Vec::new(),
        primary_exchange: None,
        target_exchanges: Vec::new(),
        allowed_exchanges: vec![ExchangeId::Binance, ExchangeId::Okx],
        symbol_routing_rules: Vec::new(),
        depth_tier_key: "l2_top5".to_string(),
        min_net_spread_bps: dec!(2.0),
        order_notional_usd: dec!(5000),
        allocated_capital_usd: dec!(20000),
        enabled: true,
        max_loss_usd: Decimal::ZERO,
        remaining_loss_budget_usd: None,
        target_leverage: dec!(1),
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: None,
        kline_live_seal: None,
        claimed_accounts: std::collections::BTreeMap::new(),
    };

    // 1. RT-P0-01: Control-plane disconnect lease TTL expiry immediately latches safe-hold pause
    let base_sync = WorkerCommandSyncResponse {
        ok: true,
        node_id: "worker-sg".to_string(),
        status: WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 7,
        lease_expires_at_ms: now + 5_000,
        lease_ttl_remaining_ms: 5_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota {
            global_kill_switch: false,
            global_kill_reason: None,
            ..Default::default()
        },
        assigned_leases: vec![expired_lease.clone()],
        pending_sim_scenarios: vec!["spatial_spike".to_string()],
        control_commands: Vec::new(),
        runtime_config: Some(WorkerRuntimeConfigSync {
            execution_mode: "live".to_string(),
            feed_mode: "live".to_string(),
            ..Default::default()
        }),
    };
    node.fencer
        .acquire_or_renew(base_sync.node_lease_epoch, base_sync.lease_expires_at_ms);
    apply_control_plane_sync(&node, &base_sync);
    assert!(!node.is_paused());
    enforce_autonomous_lease_ttl_safe_hold("worker-sg", &node, now + 5_500);
    assert!(
        node.is_paused(),
        "RT-P0-01: Worker must enter autonomous safe-hold immediately when lease TTL expires"
    );

    // 2. RT-P0-03: Local worker circuit breaker MUST NOT be cleared by 3s sync with remote=false
    let mut fresh_sync = base_sync.clone();
    fresh_sync.node_lease_epoch = 8;
    fresh_sync.lease_expires_at_ms = now + 30_000;
    fresh_sync.assigned_leases[0].lease_expires_at_ms = now + 30_000;
    node.fencer
        .acquire_or_renew(fresh_sync.node_lease_epoch, fresh_sync.lease_expires_at_ms);
    apply_control_plane_sync(&node, &fresh_sync);
    node.risk_engine
        .trip_circuit_breaker("local leg drawdown guard");
    assert!(node.risk_engine.is_circuit_breaker_active());
    apply_control_plane_sync(&node, &fresh_sync);
    assert!(
        node.risk_engine.is_circuit_breaker_active(),
        "RT-P0-03: Periodic control-plane sync with global_kill_switch_active=false must never erase local worker breaker"
    );

    // 3. RT-P0-04: Preflight edge survival MUST fail closed when book is missing
    let mut opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: AlgorithmId::SpatialTakerTaker,
        route_key: "spatial:SOL/USDT:binance:okx".to_string(),
        summary: "SOL Spatial".to_string(),
        raw_spread_bps: dec!(35.0),
        estimated_cost_bps: dec!(20.0),
        factor_score_bps: dec!(15.0),
        edge_estimate: None,
        notional_usd: dec!(5000),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(150.00),
                quantity: dec!(33.3333),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Okx,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Sell,
                expected_price: dec!(150.55),
                quantity: dec!(33.3333),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now,
        intent_kind: arb_worker::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    assert!(
        !node.verify_preflight_edge_survival(&opp, "live-spatial-1", now),
        "RT-P0-04: Preflight edge recheck must fail closed when target order book is missing"
    );

    // 4. RT-P0-06: L2 VWAP scaling rejects thin top-of-book and updates expected_price to worst_price on deep book
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(149.90), dec!(50.0))],
        vec![(dec!(150.00), dec!(1.0)), (dec!(153.00), dec!(50.0))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(150.75), dec!(50.0))],
        vec![(dec!(150.85), dec!(50.0))],
        now,
    ));
    assert!(
        !node.verify_scaled_l2_vwap_depth(&mut opp, &fresh_sync.assigned_leases[0]),
        "RT-P0-06: Scaling to $5,000 across thin 1 SOL BBO into $153 L2 wall must be rejected"
    );

    node.store.update_book(make_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![
            (dec!(149.90), dec!(15.0)),
            (dec!(149.85), dec!(15.0)),
            (dec!(149.80), dec!(10.0)),
            (dec!(149.75), dec!(10.0)),
            (dec!(149.70), dec!(10.0)),
        ],
        vec![
            (dec!(150.00), dec!(15.0)),
            (dec!(150.05), dec!(30.0)),
            (dec!(150.10), dec!(10.0)),
            (dec!(150.15), dec!(10.0)),
            (dec!(150.20), dec!(10.0)),
        ],
        now,
    ));
    assert!(
        node.verify_scaled_l2_vwap_depth(&mut opp, &fresh_sync.assigned_leases[0]),
        "RT-P0-06: Deep multi-level L2 book preserving positive VWAP net edge must pass"
    );
    assert_eq!(
        opp.legs[0].expected_price,
        dec!(150.05),
        "RT-P0-06: Taker IOC expected_price must be set to marginal worst_price across swept L2 levels"
    );

    // 5. RT-P0-07: Exact UUID outbox eviction & preservation of ExecutionReports on stale_lease_fenced
    let outbox = ResilientOutbox::new(16);
    let rep1_id = Uuid::new_v4();
    let rep2_id = Uuid::new_v4();
    let mk_rep = |id| ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: id,
        execution_instance_id: Some("live-spatial-1".to_string()),
        opportunity_id: Uuid::new_v4(),
        round_trip_id: Uuid::new_v4(),
        execution_role: arb_types::ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::Spatial,
        summary: "SOL Spatial".to_string(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(5000),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(1.25),
        total_fees_usd: dec!(0.50),
        leg_results: Vec::new(),
        rollback_results: Vec::new(),
        total_latency_us: 8_000,
        timestamp_ms: now,
        notes: "ok".to_string(),
    };
    outbox.enqueue_execution(mk_rep(rep1_id), Some("live-spatial-1"));
    outbox.enqueue_execution(mk_rep(rep2_id), Some("live-spatial-1"));
    outbox.enqueue_decay_sample(AlphaDecaySample {
        opportunity_id: Uuid::new_v4(),
        symbol: "SOL/USDT".to_string(),
        route_key: "spatial:SOL/USDT:binance:okx".to_string(),
        initial_factor_score_bps: dec!(10.0),
        edge_after_50ms_bps: dec!(8.0),
        edge_after_150ms_bps: dec!(6.0),
        survived_50ms: true,
        timestamp_ms: now,
    });
    // Simulate stale_lease_fenced response: clear non-critical telemetry only, preserve ExecutionReports!
    outbox.clear_non_critical_on_fence();
    assert_eq!(outbox.pending_decay_samples().len(), 0);
    assert_eq!(
        outbox.pending_batch().executions.len(),
        2,
        "RT-P0-07: ExecutionReports must never be discarded on stale_lease_fenced"
    );
    outbox.acknowledge_flushed_ids(&[], &[rep1_id], 0);
    let rem_execs = outbox.pending_batch().executions;
    assert_eq!(rem_execs.len(), 1);
    assert_eq!(rem_execs[0].execution_id, rep2_id);
}

#[test]
fn test_phase0_3_live_strict_zero_paper_balance_hydration_and_perp_exclusivity() {
    use std::collections::BTreeMap;
    use arb_worker::agent::apply_control_plane_sync;
    use arb_worker::config::ExecutionMode;
    use arb_worker::types::{
        AlgorithmId, ArbitrageOpportunity, HydratedAccountBalance, NodeRiskQuota, PlacementPolicy,
        PlannedLeg, Side, StrategyAssignmentLease, StrategyKind, WorkerCommandSyncResponse,
        WorkerNodeStatus, WorkerRuntimeConfigSync,
    };
    use uuid::Uuid;

    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.execution_mode = ExecutionMode::Live;
    let node = WorkerExecutionNode::from_system_config(cfg);
    let now = Utc::now().timestamp_millis();

    // 1. Live mode MUST NEVER expose fake $50,000 paper balances before reconciliation hydration!
    assert_eq!(node.portfolio.spot_balance(ExchangeId::Binance, "USDT"), Decimal::ZERO);
    assert_eq!(node.portfolio.spot_balance(ExchangeId::Okx, "ETH"), Decimal::ZERO);

    node.store.update_book(make_book(
        ExchangeId::Binance,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(1999.0), dec!(50.0))],
        vec![(dec!(2000.0), dec!(50.0))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(2008.0), dec!(50.0))],
        vec![(dec!(2009.0), dec!(50.0))],
        now,
    ));
    let spot_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: AlgorithmId::SpatialTakerTaker,
        route_key: "spatial:ETH/USDT:binance:okx".into(),
        summary: "ETH Spatial".into(),
        raw_spread_bps: dec!(40.0),
        estimated_cost_bps: dec!(20.0),
        factor_score_bps: dec!(20.0),
        edge_estimate: None,
        notional_usd: dec!(1000.0),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "ETH/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(2000.0),
                quantity: dec!(0.5),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Okx,
                symbol: "ETH/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Sell,
                expected_price: dec!(2008.0),
                quantity: dec!(0.5),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now,
        intent_kind: arb_worker::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    assert!(
        node.risk_engine
            .validate_opportunity(&spot_opp, &node.store, &node.portfolio, now)
            .is_err(),
        "Unhydrated Live worker must Fail-Closed reject orders instead of using fake $50,000 PaperConfig"
    );

    // 2. Hydrate real subaccount balances + conflicting Perp exclusivity claims on (bn-sub-a, Binance, ETH/USDT)
    let mk_perp_lease = |id: &str| StrategyAssignmentLease {
        instance_id: id.to_string(),
        strategy_name: id.to_string(),
        archetype_key: "perp_spatial_taker".to_string(),
        stage_key: "production_live".to_string(),
        assigned_node_id: Some("worker-sg".to_string()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 2,
        lease_expires_at_ms: now + 10_000,
        lease_ttl_remaining_ms: 10_000,
        symbols: vec!["ETH/USDT".to_string()],
        account_ids: vec!["bn-sub-a".to_string()],
        primary_exchange: Some(ExchangeId::Binance),
        target_exchanges: vec![ExchangeId::Okx],
        allowed_exchanges: vec![ExchangeId::Binance, ExchangeId::Okx],
        symbol_routing_rules: Vec::new(),
        depth_tier_key: "l2_top5".to_string(),
        min_net_spread_bps: dec!(2.0),
        order_notional_usd: dec!(1000),
        allocated_capital_usd: dec!(5000),
        enabled: true,
        max_loss_usd: Decimal::ZERO,
        remaining_loss_budget_usd: None,
        target_leverage: dec!(3),
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: None,
        kline_live_seal: None,
        claimed_accounts: BTreeMap::from([("binance:ETH/USDT".to_string(), "bn-sub-a".to_string())]),
    };

    let sync = WorkerCommandSyncResponse {
        ok: true,
        node_id: "worker-sg".into(),
        status: WorkerNodeStatus::Online,
        config_version: 2,
        node_lease_epoch: 2,
        lease_expires_at_ms: now + 10_000,
        lease_ttl_remaining_ms: 10_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota::default(),
        assigned_leases: vec![mk_perp_lease("strat-perp-1"), mk_perp_lease("strat-perp-2")],
        pending_sim_scenarios: Vec::new(),
        control_commands: Vec::new(),
        runtime_config: Some(WorkerRuntimeConfigSync {
            execution_mode: "live".into(),
            feed_mode: "live".into(),
            hydrated_accounts: vec![
                HydratedAccountBalance {
                    account_id: "bn-sub-a".into(),
                    exchange: ExchangeId::Binance,
                    spot_balances: BTreeMap::from([("USDT".into(), dec!(3200))]),
                    perp_collateral_usd: dec!(4500),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_positions: BTreeMap::new(),
                    perp_entry_prices: BTreeMap::new(),
                    perp_used_margins_usd: BTreeMap::new(),
                    synced_order_filled_qty: BTreeMap::new(),
                    synced_at_ms: now,
                },
                HydratedAccountBalance {
                    account_id: "okx-sub-a".into(),
                    exchange: ExchangeId::Okx,
                    spot_balances: BTreeMap::from([("ETH".into(), dec!(1.25))]),
                    perp_collateral_usd: dec!(4500),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_positions: BTreeMap::new(),
                    perp_entry_prices: BTreeMap::new(),
                    perp_used_margins_usd: BTreeMap::new(),
                    synced_order_filled_qty: BTreeMap::new(),
                    synced_at_ms: now,
                },
            ],
            verified_perps: vec![
                ("strat-perp-1".into(), ExchangeId::Binance, "ETH/USDT".into()),
                ("strat-perp-2".into(), ExchangeId::Binance, "ETH/USDT".into()),
            ],
            verified_perp_accounts: vec![
                ("strat-perp-1".into(), ExchangeId::Binance, "ETH/USDT".into(), "bn-sub-a".into()),
                ("strat-perp-2".into(), ExchangeId::Binance, "ETH/USDT".into(), "bn-sub-a".into()),
            ],
            ..Default::default()
        }),
    };
    node.fencer.acquire_or_renew_monotonic(2, 10_000);
    apply_control_plane_sync(&node, &sync);

    assert_eq!(
        node.portfolio
            .perp_collateral_for_account("bn-sub-a", ExchangeId::Binance),
        Some(dec!(4500))
    );
    assert_eq!(
        node.portfolio
            .spot_balance_for_account("okx-sub-a", ExchangeId::Okx, "ETH"),
        dec!(1.25)
    );
    // 同杠杆共享同一 (bn-sub-a, Binance, ETH/USDT) 的两条永续策略均可正常激活（运行期动态持仓互斥抢占）
    assert!(!node.is_lease_new_orders_paused("strat-perp-1"));
    assert!(
        !node.is_lease_new_orders_paused("strat-perp-2"),
        "Same-leverage Perp strategies sharing (account_id, exchange, symbol) must both stay active"
    );
    // 异杠杆共享同一 (bn-sub-a, Binance, ETH/USDT) 时，冲突策略必须被立即暂停新开仓
    let mut sync_diff_lev = sync.clone();
    let mut strat2_diff = mk_perp_lease("strat-perp-2");
    strat2_diff.target_leverage = dec!(5);
    sync_diff_lev.assigned_leases = vec![mk_perp_lease("strat-perp-1"), strat2_diff];
    apply_control_plane_sync(&node, &sync_diff_lev);
    assert!(!node.is_lease_new_orders_paused("strat-perp-1"));
    assert!(
        node.is_lease_new_orders_paused("strat-perp-2"),
        "Different-leverage Perp strategy sharing same (account_id, exchange, symbol) must be immediately paused"
    );

    // Removing strat-perp-1 releases its scope cleanly so strat-perp-3 can run
    let mut sync_after_remove = sync.clone();
    sync_after_remove.assigned_leases = vec![mk_perp_lease("strat-perp-3")];
    if let Some(ref mut rt) = sync_after_remove.runtime_config {
        rt.verified_perps = vec![("strat-perp-3".into(), ExchangeId::Binance, "ETH/USDT".into())];
        rt.verified_perp_accounts = vec![(
            "strat-perp-3".into(),
            ExchangeId::Binance,
            "ETH/USDT".into(),
            "bn-sub-a".into(),
        )];
    }
    apply_control_plane_sync(&node, &sync_after_remove);
    assert!(!node.is_lease_new_orders_paused("strat-perp-3"));
}

#[tokio::test]
async fn test_phase0_3_all18_quota_clamp_vwap_verification_and_bounded_64_queue_backpressure() {
    use std::collections::BTreeMap;
    use arb_worker::agent::apply_control_plane_sync;
    use arb_worker::types::{
        AlgorithmId, ArbitrageOpportunity, NodeRiskQuota, PlacementPolicy, PlannedLeg, Side,
        StrategyAssignmentLease, StrategyKind, WorkerCommandSyncResponse, WorkerNodeStatus,
    };
    use uuid::Uuid;

    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    let now = Utc::now().timestamp_millis();
    node.fencer.acquire_or_renew_monotonic(1, 30_000);

    // 1. Non-lifecycle strategy (SpatialTakerTaker) with allocated_capital_usd == 0 MUST be Fail-Closed rejected!
    let zero_cap_lease = StrategyAssignmentLease {
        instance_id: "spatial-zero-cap".into(),
        strategy_name: "Zero Cap Spatial".into(),
        archetype_key: "spatial_taker_taker".into(),
        stage_key: "production_live".into(),
        assigned_node_id: Some("w1".into()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 1,
        lease_expires_at_ms: now + 30_000,
        lease_ttl_remaining_ms: 30_000,
        symbols: vec!["ETH/USDT".into()],
        account_ids: Vec::new(),
        primary_exchange: Some(ExchangeId::Binance),
        target_exchanges: vec![ExchangeId::Okx],
        allowed_exchanges: vec![ExchangeId::Binance, ExchangeId::Okx],
        symbol_routing_rules: Vec::new(),
        depth_tier_key: "l2_top5".into(),
        min_net_spread_bps: dec!(2.0),
        order_notional_usd: dec!(500),
        allocated_capital_usd: Decimal::ZERO,
        enabled: true,
        max_loss_usd: Decimal::ZERO,
        remaining_loss_budget_usd: None,
        target_leverage: Decimal::ONE,
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: None,
        kline_live_seal: None,
        claimed_accounts: BTreeMap::new(),
    };
    let sync = WorkerCommandSyncResponse {
        ok: true,
        node_id: "w1".into(),
        status: WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 1,
        lease_expires_at_ms: now + 30_000,
        lease_ttl_remaining_ms: 30_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota::default(),
        assigned_leases: vec![zero_cap_lease.clone()],
        pending_sim_scenarios: Vec::new(),
        control_commands: Vec::new(),
        runtime_config: None,
    };
    apply_control_plane_sync(&node, &sync);

    node.store.update_book(make_book(
        ExchangeId::Binance,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(1999.0), dec!(50.0))],
        vec![(dec!(2000.0), dec!(50.0))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(2012.0), dec!(50.0))],
        vec![(dec!(2013.0), dec!(50.0))],
        now,
    ));
    node.evaluate_dirty_batch(&["ETH/USDT".to_string()]).await;
    assert_eq!(
        node.fills_total(),
        0,
        "ALL 18 strategies (including non-lifecycle Spatial) must reject allocated_capital_usd == 0"
    );

    // 2. Post-scale L2 VWAP verification MUST enforce net edge across FundingRate, Triangular, Dislocation & basis_mr!
    let mut valid_lease = zero_cap_lease;
    valid_lease.allocated_capital_usd = dec!(10000);
    valid_lease.min_net_spread_bps = dec!(3.0);

    // Thin L2 book: top level has only 0.1 ETH @ $2000, second level jumps to $2060 (+300 bps slippage!)
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "ETH/USDT",
        InstrumentType::Perp,
        vec![(dec!(1999.0), dec!(50.0))],
        vec![(dec!(2000.0), dec!(0.1)), (dec!(2060.0), dec!(50.0))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Perp,
        vec![(dec!(2002.0), dec!(50.0))],
        vec![(dec!(2003.0), dec!(50.0))],
        now,
    ));

    for (kind, algo, rk) in [
        (
            StrategyKind::FundingRate,
            AlgorithmId::CrossPerpFundingArb,
            "cross_funding:ETH/USDT:binance:okx",
        ),
        (
            StrategyKind::Spatial,
            AlgorithmId::PerpBasisMeanReversion,
            "basis_mr:ETH/USDT:binance:okx",
        ),
        (
            StrategyKind::Dislocation,
            AlgorithmId::DislocationWickSniper,
            "wick:ETH/USDT:binance->hedge-okx",
        ),
    ] {
        let mut scaled_opp = ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: kind,
            algorithm: algo,
            route_key: rk.into(),
            summary: rk.into(),
            raw_spread_bps: dec!(25.0),
            estimated_cost_bps: dec!(10.0),
            factor_score_bps: dec!(15.0),
            edge_estimate: None,
            notional_usd: dec!(4000.0),
            annualized_yield_pct: Some(dec!(80.0)),
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: dec!(2000.0),
                    quantity: dec!(2.0), // sweeps deep into $2060 level!
                    client_order_id: None,
                    reduce_only: false,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Okx,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: dec!(2002.0),
                    quantity: dec!(2.0),
                    client_order_id: None,
                    reduce_only: false,
                },
            ],
            detected_at_ms: now,
        intent_kind: arb_worker::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
        assert!(
            !node.verify_scaled_l2_vwap_depth(&mut scaled_opp, &valid_lease),
            "Post-scale L2 VWAP must reject thin book across {} ({:?})",
            rk,
            kind
        );
    }

    // 3. Remaining quota clamp fix: order_notional_usd = $500, allocated_capital_usd = $120 -> clamps DOWN to $120 (never .max($500)!)
    let mut clamp_lease = valid_lease.clone();
    clamp_lease.instance_id = "spatial-clamp-test".into();
    clamp_lease.symbols = vec!["SOL/USDT".into()];
    clamp_lease.order_notional_usd = dec!(500);
    clamp_lease.allocated_capital_usd = dec!(120);
    let mut clamp_sync = sync;
    clamp_sync.assigned_leases = vec![clamp_lease];
    apply_control_plane_sync(&node, &clamp_sync);

    node.store.update_book(make_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(149.9), dec!(200.0))],
        vec![(dec!(150.0), dec!(200.0))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(151.0), dec!(200.0))],
        vec![(dec!(151.1), dec!(200.0))],
        now,
    ));
    node.evaluate_dirty_batch(&["SOL/USDT".to_string()]).await;
    assert_eq!(node.fills_total(), 1);
    let execs = node.outbox.pending_batch().executions;
    assert_eq!(execs.len(), 1);
    assert!(
        execs[0].notional_usd <= dec!(120.5),
        "Clamped order notional (${}) must never exceed allocated_capital_usd ($120)",
        execs[0].notional_usd
    );

    // 4. 64-slot bounded execution queue backpressure shedding: burst 72 distinct symbols synchronously without yielding ->
    // 64 enter the bounded channel, 8 are cleanly shed via TrySendError::Full (0 unbounded tokio::spawn, 0 leaked RAII reservations)!
    let mut burst_cfg = paper_l2_worker_config();
    burst_cfg.risk.cooldown_ms_per_route = 0;
    let burst_syms: Vec<String> = (0..72).map(|i| format!("COIN{i}/USDT")).collect();
    burst_cfg.symbols = burst_syms.clone();
    burst_cfg.strategies.spatial.symbols = burst_syms.clone();
    burst_cfg.strategies.spatial.target_notional_usd = dec!(50);
    let mut burst_node = WorkerExecutionNode::from_system_config(burst_cfg);
    burst_node.exec_dispatcher = arb_oms::dispatcher::AsyncExecutionDispatcher::new(80);
    // Warm up the resident 64-slot actor pool once before the non-yielding synchronous burst
    burst_node.evaluate_dirty_batch(&[]).await;
    let burst_now = Utc::now().timestamp_millis();
    for (i, sym) in burst_syms.iter().enumerate() {
        burst_node.portfolio.set_spot_balance(
            ExchangeId::Okx,
            &format!("COIN{i}"),
            dec!(100.0),
        );
        burst_node.store.update_book(make_book(
            ExchangeId::Binance,
            sym,
            InstrumentType::Spot,
            vec![(dec!(9.99), dec!(500.0))],
            vec![(dec!(10.00), dec!(500.0))],
            burst_now,
        ));
        burst_node.store.update_book(make_book(
            ExchangeId::Okx,
            sym,
            InstrumentType::Spot,
            vec![(dec!(10.08), dec!(500.0))],
            vec![(dec!(10.09), dec!(500.0))],
            burst_now,
        ));
        burst_node.dispatch_dirty_batch_to_resident_pool(std::slice::from_ref(sym));
    }
    assert!(
        burst_node.queue_shed_total() >= 8,
        "Burst beyond 64-slot resident queue MUST shed cleanly without unbounded tokio::spawn (got shed={})",
        burst_node.queue_shed_total()
    );
    burst_node
        .graceful_shutdown_drain(std::time::Duration::from_millis(2_000))
        .await;
    assert_eq!(
        burst_node.portfolio.inflight_total_gross_exposure_usd(),
        Decimal::ZERO,
        "RAII reservation guards on both executed and shed plans must release 100% of in-flight exposure"
    );
}

#[tokio::test]
async fn test_phase0_3_monotonic_lease_fencer_escape_exits_idempotent_commands_and_graceful_drain() {
    use std::time::{Duration, Instant};
    use arb_worker::types::WorkerControlCommand;
    use uuid::Uuid;

    // 1. Monotonic Instant LeaseFencer: blocks epoch rollback AND blocks same-epoch packet after fence_immediately()!
    let fencer = LeaseFencer::new();
    let t0 = Instant::now();
    assert!(!fencer.is_lease_valid_at(t0));
    assert!(fencer.acquire_or_renew_at(5, 4_000, t0));
    assert!(fencer.is_lease_valid_at(t0 + Duration::from_millis(3_900)));
    // Stale lower epoch #4 MUST be rejected
    assert!(!fencer.acquire_or_renew_at(4, 10_000, t0 + Duration::from_millis(100)));
    assert_eq!(fencer.current_epoch(), 5);

    // Explicit fence_immediately() advances min_required_epoch to 6 -> delayed packet with epoch #5 MUST NOT clear fence!
    fencer.fence_immediately();
    assert!(!fencer.is_lease_valid_at(t0 + Duration::from_millis(200)));
    assert!(
        !fencer.acquire_or_renew_at(5, 10_000, t0 + Duration::from_millis(250)),
        "Delayed same-epoch packet MUST NOT clear fence_immediately()"
    );
    assert!(!fencer.is_lease_valid_at(t0 + Duration::from_millis(250)));
    // Fresh higher epoch #6 cleanly re-acquires lease
    assert!(fencer.acquire_or_renew_at(6, 5_000, t0 + Duration::from_millis(300)));
    assert!(fencer.is_lease_valid_at(t0 + Duration::from_millis(5_000)));
    assert!(!fencer.is_lease_valid_at(t0 + Duration::from_millis(5_400)));

    // 2. Decoupled new_entries_paused vs escape_exits_allowed + Idempotent WorkerControlCommand + OrderFsmRegistry tracking
    let node = WorkerExecutionNode::from_system_config(paper_l2_worker_config());
    node.fencer.acquire_or_renew_monotonic(10, 30_000);
    let now = Utc::now().timestamp_millis();

    for ex in [ExchangeId::Binance, ExchangeId::Bybit] {
        node.store.update_book(make_book(
            ex,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(dec!(10.00), dec!(200))],
            vec![(dec!(10.01), dec!(200))],
            now,
        ));
    }

    // Open a 5x Dual-Perp hedged position
    let mut open_opp = make_live_perp_test_opp(
        "cross_funding:SOL/USDT:binance:bybit",
        "SOL/USDT",
        ExchangeId::Binance,
        arb_worker::types::Side::Buy,
        ExchangeId::Bybit,
        now,
    );
    open_opp.legs[0].expected_price = dec!(10.01);
    open_opp.legs[1].expected_price = dec!(10.00);
    let mut open_rep = node.coordinator.execute_opportunity(&open_opp).await;
    assert_eq!(open_rep.status, arb_worker::types::ExecutionStatus::Filled);
    open_rep.strategy = arb_worker::types::StrategyKind::FundingRate;
    open_rep.execution_instance_id = Some("inst-sol-funding".into());
    assert!(
        !node.coordinator.order_fsm().is_empty(),
        "ExecutionCoordinator must drive OrderFsmRegistry on every dispatched leg"
    );
    let mut funding_entry_opp = open_opp;
    funding_entry_opp.strategy = arb_worker::types::StrategyKind::FundingRate;
    node.position_mgr.record_hedged_opportunity_entry_with_leverage(
        &funding_entry_opp,
        &open_rep,
        &node.store,
        dec!(5.0),
    );
    assert_eq!(node.position_mgr.open_count(), 1);

    // Push EmergencyKillSwitch command twice with the SAME command_id -> idempotent execution & queued ACK!
    let ks_id = Uuid::new_v4();
    let ks_cmd = WorkerControlCommand::EmergencyKillSwitch {
        command_id: ks_id,
        active: true,
        cancel_all_open_orders: true,
        reason: "volatility circuit test".into(),
    };
    let acks1 = node
        .process_control_commands("worker-tyo-01", std::slice::from_ref(&ks_cmd))
        .await;
    let acks2 = node
        .process_control_commands("worker-tyo-01", std::slice::from_ref(&ks_cmd))
        .await;
    assert_eq!(acks1.len(), 1);
    assert_eq!(acks1[0].command_id, ks_id);
    assert_eq!(acks1[0].completed_at_ms, acks2[0].completed_at_ms);
    assert!(node.is_new_entries_paused());
    assert!(
        node.are_escape_exits_allowed(),
        "EmergencyKillSwitch must keep <15% liquidation shield & Reduce-Only escape exits enabled"
    );
    let drained_acks = node.take_pending_command_acks();
    assert_eq!(drained_acks.len(), 1);

    // Crash SOL price -12% on 5x leverage -> liquidation distance drops < 15% (to ~6.2%)!
    // Even though EmergencyKillSwitch has new_entries_paused == true, evaluate_and_execute_lifecycle_exits MUST unwind!
    let crash_now = Utc::now().timestamp_millis();
    for ex in [ExchangeId::Binance, ExchangeId::Bybit] {
        node.store.update_book(make_book(
            ex,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(dec!(8.80), dec!(200))],
            vec![(dec!(8.81), dec!(200))],
            crash_now,
        ));
    }
    node.evaluate_and_execute_lifecycle_exits().await;
    assert_eq!(
        node.position_mgr.open_count(),
        0,
        "<15% liquidation shield MUST still execute Reduce-Only unwind while Kill-Switch blocks new entries"
    );

    // 3. RevokeStrategyLease + graceful_shutdown_drain(3_000ms) completes cleanly
    let rev_id = Uuid::new_v4();
    let rev_acks = node
        .process_control_commands(
            "worker-tyo-01",
            &[WorkerControlCommand::RevokeStrategyLease {
                command_id: rev_id,
                instance_id: "inst-sol-funding".into(),
                revoked_lease_epoch: 11,
                cancel_resting_orders: true,
                reason: "two-phase failover".into(),
            }],
        )
        .await;
    assert_eq!(rev_acks[0].revoked_lease_epoch, Some(11));
    assert!(node.is_instance_lease_revoked("inst-sol-funding"));

    node.graceful_shutdown_drain(Duration::from_millis(3_000))
        .await;
    assert!(node.is_new_entries_paused());
    assert!(!node.fencer.is_lease_valid_now());
}

/// 审计回归测试 (P0 #1 / #7 / #9)：验证 PerpSpatialTaker 成交登记、防同币对重复叠加与自动收敛退场；
/// 同时验证风控拒绝不污染去重表，以及 `funding.max_open_positions` 与 `ReduceOnlyExit` 退场绕过防重复开仓门禁。
#[tokio::test]
async fn test_worker_audit_p0_1_p0_7_p0_9_lifecycle_flip_exit_and_post_risk_dedup() {
    use arb_worker::types::StrategyAssignmentLease;
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.risk.cooldown_ms_per_route = 0;
    cfg.strategies.spatial.symbols = vec!["SOL/USDT".to_string()];
    cfg.strategies.spatial.min_net_spread_bps = dec!(5.0);
    cfg.strategies.spatial.target_notional_usd = dec!(500);
    cfg.strategies.funding.enabled = false;
    cfg.strategies.triangular.enabled = false;
    cfg.strategies.dislocation.enabled = false;
    cfg.exchanges.binance.enabled = true;
    cfg.exchanges.okx.enabled = true;
    cfg.exchanges.hotcoin.enabled = false;
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.hyperliquid.enabled = false;

    let node = WorkerExecutionNode::from_system_config(cfg);
    let now = Utc::now().timestamp_millis();
    let mk_perp_lease = |id: &str, notional: Decimal| StrategyAssignmentLease {
        instance_id: id.into(),
        strategy_name: "Perp Spatial Taker".into(),
        archetype_key: "perp_spatial_taker".into(),
        stage_key: "production_live".into(),
        assigned_node_id: Some("w1".into()),
        pinned_node_id: None,
        placement_policy: arb_worker::types::PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 1,
        lease_expires_at_ms: now + 60_000,
        lease_ttl_remaining_ms: 60_000,
        symbols: vec!["SOL/USDT".into()],
        account_ids: Vec::new(),
        primary_exchange: Some(ExchangeId::Binance),
        target_exchanges: vec![ExchangeId::Okx],
        allowed_exchanges: vec![ExchangeId::Okx, ExchangeId::Binance],
        symbol_routing_rules: Vec::new(),
        depth_tier_key: "l2_top5".into(),
        min_net_spread_bps: dec!(5.0),
        order_notional_usd: notional,
        allocated_capital_usd: dec!(10_000),
        enabled: true,
        max_loss_usd: Decimal::ZERO,
        remaining_loss_budget_usd: None,
        target_leverage: dec!(3),
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: None,
        kline_live_seal: None,
        claimed_accounts: Default::default(),
    };
    let mk_sync = |lease: StrategyAssignmentLease| arb_worker::types::WorkerCommandSyncResponse {
        ok: true,
        node_id: "w1".into(),
        status: arb_worker::types::WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 1,
        lease_expires_at_ms: now + 60_000,
        lease_ttl_remaining_ms: 60_000,
        drain_requested: false,
        risk_quota: arb_worker::types::NodeRiskQuota::default(),
        assigned_leases: vec![lease],
        pending_sim_scenarios: Vec::new(),
        control_commands: Vec::new(),
        runtime_config: None,
    };
    arb_worker::agent::apply_control_plane_sync(
        &node,
        &mk_sync(mk_perp_lease("inst-perp-spatial", dec!(500))),
    );

    // 1. P0 #1: PerpSpatialTaker 成交后自动进入 PositionManager，二次同币对评估被防重拦截，价差收敛后自动退出！
    node.store.update_book(make_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(149.40), dec!(500))],
        vec![(dec!(149.45), dec!(500))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(150.10), dec!(500))],
        vec![(dec!(150.15), dec!(500))],
        now,
    ));
    node.evaluate_dirty_batch(&["SOL/USDT".to_string()]).await;
    assert_eq!(
        node.position_mgr.open_count(),
        1,
        "PerpSpatialTaker fill must register into PositionManager (opps={}, fills={}, notices={:?})",
        node.opportunities_total(),
        node.fills_total(),
        node.snapshot_instance_gate_notices()
    );
    let fills_after_first = node.fills_total();
    // 再次扫描同一价差：has_open_opportunity_position 必须阻止同币对重复叠加
    node.evaluate_dirty_batch(&["SOL/USDT".to_string()]).await;
    assert_eq!(
        node.fills_total(),
        fills_after_first,
        "Duplicate PerpSpatialTaker stacking on same symbol must be blocked while position is open"
    );
    // 价差完全收敛并跨过退出点差（使用因果当前时刻 Utc::now().timestamp_millis()，避免未来盘口被因果律拦截）
    let exit_ts = Utc::now().timestamp_millis();
    node.store.update_book(make_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(150.04), dec!(500))],
        vec![(dec!(150.06), dec!(500))],
        exit_ts,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(149.98), dec!(500))],
        vec![(dec!(150.00), dec!(500))],
        exit_ts,
    ));
    node.evaluate_and_execute_lifecycle_exits().await;
    assert_eq!(
        node.position_mgr.open_count(),
        0,
        "PerpSpatialTaker must auto-exit via ExitPlan when cross-venue basis converges"
    );

    // 2. P0 #9: 被风控拒绝的信号不得污染 signal_dedup；解除风控限制后同一路由可立即成交
    let mut dedup_cfg = SystemConfig::paper_sandbox_default();
    dedup_cfg.risk.cooldown_ms_per_route = 0;
    dedup_cfg.risk.max_order_notional_usd = dec!(10); // 故意设置极低上限触发风控拒绝
    dedup_cfg.strategies.spatial.symbols = vec!["SOL/USDT".to_string()];
    dedup_cfg.strategies.spatial.min_net_spread_bps = dec!(5.0);
    dedup_cfg.strategies.spatial.target_notional_usd = dec!(200);
    dedup_cfg.strategies.funding.enabled = false;
    dedup_cfg.strategies.triangular.enabled = false;
    dedup_cfg.strategies.dislocation.enabled = false;
    dedup_cfg.exchanges.binance.enabled = true;
    dedup_cfg.exchanges.okx.enabled = true;
    dedup_cfg.exchanges.hotcoin.enabled = false;
    dedup_cfg.exchanges.bybit.enabled = false;
    dedup_cfg.exchanges.astralx.enabled = false;
    dedup_cfg.exchanges.hyperliquid.enabled = false;
    let dedup_node = WorkerExecutionNode::from_system_config(dedup_cfg);
    arb_worker::agent::apply_control_plane_sync(
        &dedup_node,
        &mk_sync(mk_perp_lease("inst-perp-spatial-dedup", dec!(200))),
    );
    dedup_node
        .config_mgr
        .update_with(false, |c| {
            c.risk.max_order_notional_usd = dec!(10);
            Ok(())
        })
        .unwrap();
    dedup_node.store.update_book(make_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(149.40), dec!(500))],
        vec![(dec!(149.45), dec!(500))],
        now,
    ));
    dedup_node.store.update_book(make_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(150.10), dec!(500))],
        vec![(dec!(150.15), dec!(500))],
        now,
    ));
    dedup_node
        .evaluate_dirty_batch(&["SOL/USDT".to_string()])
        .await;
    assert_eq!(
        dedup_node.fills_total(),
        0,
        "Order above max_order_notional_usd must be rejected by RiskEngine"
    );
    // 立即调高限额后重放同一币对：若旧 bug 在风控前写了 signal_dedup，此处会被压制 60s 导致 0 成交
    dedup_node
        .config_mgr
        .update_with(false, |c| {
            c.risk.max_order_notional_usd = dec!(5_000);
            Ok(())
        })
        .unwrap();
    dedup_node
        .evaluate_dirty_batch(&["SOL/USDT".to_string()])
        .await;
    assert_eq!(
        dedup_node.fills_total(),
        1,
        "Risk-rejected opportunity must NOT poison signal_dedup; once risk limit is lifted it executes immediately"
    );
}

#[tokio::test]
async fn shared_account_symbol_multi_signal_dynamic_slot_preemption_and_release_works() {
    use std::collections::BTreeMap;
    use arb_worker::agent::apply_control_plane_sync;
    use arb_worker::config::ExecutionMode;
    use arb_worker::types::{
        AlgorithmId, ArbitrageOpportunity, ExchangeId, HydratedAccountBalance, InstrumentType,
        KlineLiveAdmissionSeal, OpportunityIntentKind, PlannedLeg, PlacementPolicy, Side,
        StrategyAssignmentLease, StrategyKind, WorkerCommandSyncResponse, WorkerNodeStatus,
        WorkerRuntimeConfigSync,
    };
    use uuid::Uuid;

    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.execution_mode = ExecutionMode::Paper;
    cfg.risk.cooldown_ms_per_route = 0;
    let node = WorkerExecutionNode::from_system_config(cfg);
    let now = Utc::now().timestamp_millis();
    let secret = "shared-slot-test-secret-32bytes!";
    node.set_cluster_secret(secret);
    node.fencer.acquire_or_renew_monotonic(1, 60_000);
    node.set_new_entries_paused(false);

    node.store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(50000), dec!(10))],
        vec![(dec!(50001), dec!(10))],
        now,
    ));

    let mk_kline_lease = |inst_id: &str, strat_id: &str| {
        let cand = arb_strategy::screening_lab::KlineStrategyCandidate {
            strategy_id: strat_id.into(),
            title_zh: strat_id.into(),
            family: arb_strategy::screening_lab::LabStrategyFamily::EmaTrend,
            symbols: vec!["BTC/USDT".into()],
            timeframe: arb_strategy::screening_lab::KlineTimeframe::H1,
            params: arb_strategy::screening_lab::StrategyParamSpec::EmaTrend {
                fast: 20,
                slow: 50,
                sl_atr: dec!(2.5),
            },
        };
        let mut seal = KlineLiveAdmissionSeal {
            source_strategy_id: strat_id.into(),
            family_key: cand.family.as_key().into(),
            timeframe: "1h".into(),
            venue: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            candidate_json: serde_json::to_string(&cand).unwrap(),
            kline_code_sha256: arb_strategy::screening_lab::kline_screening_code_fingerprint(),
            kline_params_sha256: cand.compute_params_sha256(),
            screening_run_id: "paper-ledger".into(),
            gates_passed: 5,
            passed_all_six: false,
            oos_net_return_pct: dec!(5),
            oos_max_drawdown_pct: dec!(2),
            oos_sharpe: dec!(1.2),
            oos_trades: 5,
            max_notional_usd: dec!(100),
            anchor_bar_close_ms: now - 3_600_000,
            sealed_at_ms: now - 10_000,
            valid_until_ms: now + 3_600_000,
            server_seal_hmac: String::new(),
        };
        seal.sign_hmac_sha256(inst_id, secret);
        StrategyAssignmentLease {
            instance_id: inst_id.into(),
            strategy_name: inst_id.into(),
            archetype_key: "quant_mtf_trend_trailing".into(),
            stage_key: "canary_live".into(),
            assigned_node_id: Some("w-01".into()),
            pinned_node_id: None,
            placement_policy: PlacementPolicy::LatencyAffinity,
            primary_venue_affinity: ExchangeId::Binance,
            lease_epoch: 1,
            lease_expires_at_ms: now + 60_000,
            lease_ttl_remaining_ms: 60_000,
            symbols: vec!["BTC/USDT".into()],
            account_ids: vec!["bn-shared-slot".into()],
            allowed_exchanges: vec![ExchangeId::Binance],
            symbol_routing_rules: Vec::new(),
            primary_exchange: None,
            target_exchanges: Vec::new(),
            depth_tier_key: "bbo".into(),
            min_net_spread_bps: dec!(0),
            order_notional_usd: dec!(100),
            allocated_capital_usd: dec!(1000),
            enabled: true,
            max_loss_usd: dec!(100),
            remaining_loss_budget_usd: Some(dec!(100)),
            target_leverage: dec!(2),
            pause_new_orders: false,
            approved_model_hash: None,
            approved_cost_model_version: None,
            kline_live_seal: Some(seal),
            claimed_accounts: BTreeMap::from([("binance:BTC/USDT".into(), "bn-shared-slot".into())]),
        }
    };

    let lease_a = mk_kline_lease("oms-kline-A", "BTC_1h_ema_A");
    let lease_b = mk_kline_lease("oms-kline-B", "BTC_1h_ema_B");
    let sync = WorkerCommandSyncResponse {
        ok: true,
        node_id: "w-01".into(),
        status: WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 2,
        lease_expires_at_ms: now + 60_000,
        lease_ttl_remaining_ms: 60_000,
        drain_requested: false,
        risk_quota: arb_worker::types::NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        assigned_leases: vec![lease_a, lease_b],
        pending_sim_scenarios: Vec::new(),
        control_commands: Vec::new(),
        runtime_config: Some(WorkerRuntimeConfigSync {
            execution_mode: "paper".into(),
            feed_mode: "simulated".into(),
            hydrated_accounts: vec![HydratedAccountBalance {
                account_id: "bn-shared-slot".into(),
                exchange: ExchangeId::Binance,
                spot_balances: BTreeMap::new(),
                perp_collateral_usd: dec!(5000),
                perp_wallet_balance_usd: Some(dec!(5000)),
                perp_equity_usd: Some(dec!(5000)),
                perp_positions: BTreeMap::new(),
                perp_entry_prices: BTreeMap::new(),
                perp_used_margins_usd: BTreeMap::new(),
                synced_order_filled_qty: BTreeMap::new(),
                synced_at_ms: now,
            }],
            verified_perps: vec![
                ("oms-kline-A".into(), ExchangeId::Binance, "BTC/USDT".into()),
                ("oms-kline-B".into(), ExchangeId::Binance, "BTC/USDT".into()),
            ],
            verified_perp_accounts: vec![
                ("oms-kline-A".into(), ExchangeId::Binance, "BTC/USDT".into(), "bn-shared-slot".into()),
                ("oms-kline-B".into(), ExchangeId::Binance, "BTC/USDT".into(), "bn-shared-slot".into()),
            ],
            ..Default::default()
        }),
    };
    apply_control_plane_sync(&node, &sync);
    assert!(!node.is_lease_new_orders_paused("oms-kline-A"));
    assert!(!node.is_lease_new_orders_paused("oms-kline-B"));

    // 1. 策略 A 持仓期间，槽位 owner 必须锁定为 oms-kline-A；策略 B 信号必须礼让被拦截
    node.portfolio
        .mark_perp_slot_position_open("bn-shared-slot", ExchangeId::Binance, "BTC/USDT", "oms-kline-A");
    node.position_mgr.record_directional_quant_entry_with_accounts(
        &ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Dislocation,
            algorithm: AlgorithmId::QuantMtfTrendTrailing,
            route_key: "kline_oms:oms-kline-A:binance:1h:BTC/USDT".into(),
            summary: "A entry".into(),
            raw_spread_bps: dec!(120),
            estimated_cost_bps: dec!(12),
            factor_score_bps: dec!(108),
            notional_usd: dec!(100),
            edge_estimate: None,
            annualized_yield_pct: None,
            legs: vec![PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(50001),
                quantity: dec!(0.002),
                client_order_id: Some("cid-slot-a".into()),
                reduce_only: false,
            }],
            detected_at_ms: now,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        },
        &arb_worker::types::ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            execution_instance_id: Some("oms-kline-A".into()),
            opportunity_id: Uuid::new_v4(),
            round_trip_id: Uuid::new_v4(),
            execution_role: arb_types::ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::Dislocation,
            summary: "A filled".into(),
            status: arb_worker::types::ExecutionStatus::Filled,
            notional_usd: dec!(100),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.05),
            leg_results: vec![arb_worker::types::LegExecutionResult {
                leg_index: 0,
                client_order_id: "cid-slot-a".into(),
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(0.002),
                filled_qty: dec!(0.002),
                avg_fill_price: dec!(50001),
                fee_usd: dec!(0.05),
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: Some("bn-shared-slot".into()),
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: false,
                certainty: arb_worker::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("ex-slot-a".into()),
                error: None,
                latency_us: 100,
                execution_microstructure: None,
            }],
            rollback_results: Vec::new(),
            total_latency_us: 100,
            timestamp_ms: now,
            notes: String::new(),
        },
        BTreeMap::from([(ExchangeId::Binance, "bn-shared-slot".into())]),
    );
    assert_eq!(
        node.portfolio
            .active_perp_slot_owner("bn-shared-slot", ExchangeId::Binance, "BTC/USDT")
            .as_deref(),
        Some("oms-kline-A")
    );
    assert!(
        node.portfolio
            .try_acquire_perp_entry_slots(
                &[("bn-shared-slot".into(), ExchangeId::Binance, "BTC/USDT".into())],
                "oms-kline-B",
                |owner, acc, ex, sym| node.is_instance_holding_perp_exposure(owner, acc, ex, sym),
                |acc, ex, sym| node.find_active_perp_exposure_owner(acc, ex, sym),
            )
            .is_err(),
        "Strategy B must yield while Strategy A holds an open position on the shared account/symbol"
    );

    // 2. 策略 A 平仓归零后，槽位立即释放，策略 B 成功抢占
    let remaining = node
        .close_kline_live_directional_position("oms-kline-A", ExchangeId::Binance, "BTC/USDT")
        .await;
    assert_eq!(remaining, 0);
    node.sync_release_settled_perp_slots();
    assert_eq!(
        node.portfolio
            .active_perp_slot_owner("bn-shared-slot", ExchangeId::Binance, "BTC/USDT"),
        None
    );
    let guard_b = node
        .portfolio
        .try_acquire_perp_entry_slots(
            &[("bn-shared-slot".into(), ExchangeId::Binance, "BTC/USDT".into())],
            "oms-kline-B",
            |owner, acc, ex, sym| node.is_instance_holding_perp_exposure(owner, acc, ex, sym),
            |acc, ex, sym| node.find_active_perp_exposure_owner(acc, ex, sym),
        )
        .expect("Strategy B must acquire the slot immediately once Strategy A is flat");
    drop(guard_b);
}
