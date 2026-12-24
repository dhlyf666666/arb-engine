//! 独立对账守护进程（`arb-reconciler`）HKDF `Reconciler` 角色签名域隔离与端到端账本归并集成测试。

use std::collections::HashMap;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::Utc;
use rust_decimal_macros::dec;
use tower::ServiceExt;

use arb_control_plane::config::SystemConfig;
use arb_control_plane::engine::ArbitrageEngine;
use arb_control_plane::execution::exchange_ledger::{
    AccountLedgerPullResult, ReconcilerAccountPullPayload, ReconcilerReportAck,
    ReconcilerReportRequest, ReconcilerTargetsResponse, Scope,
};
use arb_control_plane::types::{
    decode_wire_v3_typed, encode_wire_v3_typed, sign_cluster_request_v2, ClusterPrincipalRole,
    ExchangeId, ExchangeSyncedPosition, InstrumentType, WIRE_V3_MAGIC,
};
use arb_control_plane::web::build_router;

fn build_signed_req(
    secret: &str,
    role: ClusterPrincipalRole,
    instance_id: &str,
    method: &str,
    path: &str,
    body_bytes: Vec<u8>,
) -> Request<Body> {
    let now_ms = Utc::now().timestamp_millis();
    let signed = sign_cluster_request_v2(
        secret,
        role,
        instance_id,
        now_ms,
        method,
        path,
        &body_bytes,
    )
    .expect("v2 sign");
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/x-arbitrageos-wire-v3")
        .header("accept", "application/x-arbitrageos-wire-v3");
    for (k, v) in signed.as_header_pairs() {
        builder = builder.header(k, v);
    }
    builder.body(Body::from(body_bytes)).expect("request")
}

#[tokio::test]
async fn test_reconciler_role_isolation_and_end_to_end_snapshot_ingestion() {
    let engine = ArbitrageEngine::new(SystemConfig::default());
    let bn_acc = engine
        .account_registry
        .upsert(arb_control_plane::accounts::UpsertAccountPayload {
            account_id: "bn-live-01".to_string(),
            label: "Binance Live Test".to_string(),
            exchange: ExchangeId::Binance,
            enabled: true,
            environment: arb_control_plane::accounts::AccountEnvironment::Mainnet,
            margin_mode: arb_control_plane::accounts::AccountMarginMode::ClassicSplit,
            vip_tier: "VIP0".to_string(),
            spot_maker_bps: dec!(10),
            spot_taker_bps: dec!(10),
            perp_maker_bps: dec!(2),
            perp_taker_bps: dec!(5),
            platform_token_fee_discount: false,
            max_orders_per_sec: 10,
            rest_weight_per_min: 1200,
            raw_api_key: Some("test-bn-key-123".to_string()),
            raw_api_secret: Some("test-bn-sec-123".to_string()),
            raw_passphrase: None,
            clear_credentials: false,
        })
        .expect("register bn-live-01");
    engine.account_registry.record_credential_verify_report(
        &bn_acc,
        Utc::now().timestamp_millis(),
        &arb_control_plane::execution::live::CredentialVerifyReport {
            exchange: ExchangeId::Binance,
            environment: "mainnet".to_string(),
            outcome: arb_control_plane::execution::live::CredentialVerifyOutcome::Verified,
            authenticated: true,
            spot_ready: true,
            perp_ready: true,
            withdraw_enabled_warning: false,
            latency_ms: 1,
            balance_summary: String::new(),
            balances: HashMap::new(),
            summary: "ok".to_string(),
            detail: String::new(),
            detected_fees: None,
        },
    );
    let secret = engine.fleet.cluster_secret().to_string();
    let app = build_router(engine.clone());

    let targets_path = "/api/v1/cluster/internal/reconciler/targets";
    let report_path = "/api/v1/cluster/internal/reconciler/report";

    // 1. Worker & Desk subkeys MUST be rejected on Reconciler endpoints
    for forbidden_role in [ClusterPrincipalRole::Worker, ClusterPrincipalRole::Desk] {
        let req = build_signed_req(
            &secret,
            forbidden_role,
            "impersonator-01",
            "GET",
            targets_path,
            Vec::new(),
        );
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    // 2. Reconciler subkey MUST be rejected on Worker & Desk internal endpoints
    let worker_hb_req = build_signed_req(
        &secret,
        ClusterPrincipalRole::Reconciler,
        "reconciler-sg-01",
        "POST",
        "/api/v1/cluster/internal/heartbeat",
        b"{}".to_vec(),
    );
    assert_eq!(
        app.clone().oneshot(worker_hb_req).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );

    let desk_verify_req = build_signed_req(
        &secret,
        ClusterPrincipalRole::Reconciler,
        "reconciler-sg-01",
        "POST",
        "/api/v1/cluster/internal/auth-verify",
        b"{}".to_vec(),
    );
    assert_eq!(
        app.clone().oneshot(desk_verify_req).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );

    // 3. Reconciler subkey SUCCEEDS on GET /targets
    let valid_targets_req = build_signed_req(
        &secret,
        ClusterPrincipalRole::Reconciler,
        "reconciler-sg-01",
        "GET",
        targets_path,
        Vec::new(),
    );
    let targets_resp = app.clone().oneshot(valid_targets_req).await.unwrap();
    assert_eq!(targets_resp.status(), StatusCode::OK);
    let targets_bytes = axum::body::to_bytes(targets_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(&targets_bytes[..4], &WIRE_V3_MAGIC);
    let decoded_targets: ReconcilerTargetsResponse =
        decode_wire_v3_typed::<ReconcilerTargetsResponse>(&targets_bytes)
            .expect("decode wire v3 targets")
            .payload;
    assert!(decoded_targets.ok);
    assert!(decoded_targets.targets.iter().all(|t| t.fee_sync_due));

    // 4. Reconciler subkey SUCCEEDS on POST /report and updates ExchangeLedgerStore + AccountPortfolio
    let now_ms = Utc::now().timestamp_millis();
    let mut spot_balances = HashMap::new();
    spot_balances.insert("USDT".to_string(), dec!(12500.50));

    let report_payload = ReconcilerReportRequest {
        reconciler_id: "reconciler-sg-01".to_string(),
        reported_at_ms: now_ms,
        active_account_ids: vec!["bn-live-01".to_string()],
        settlement_scope: Scope::default(),
        accounts: vec![ReconcilerAccountPullPayload {
            pull: AccountLedgerPullResult {
                account_id: "bn-live-01".to_string(),
                exchange: ExchangeId::Binance,
                synced_at_ms: now_ms,
                sync_ok: true,
                error_message: None,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                positions: vec![ExchangeSyncedPosition {
                    uid: "bn-live-01:BTC/USDT:SHORT".to_string(),
                    account_id: "bn-live-01".to_string(),
                    exchange: ExchangeId::Binance,
                    symbol: "BTC/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    direction: "SHORT".to_string(),
                    quantity: dec!(0.25),
                    notional_usd: dec!(25000),
                    entry_price: dec!(100000),
                    mark_price: dec!(99800),
                    liquidation_price: Some(dec!(125000)),
                    leverage: dec!(4),
                    margin_mode: "cross".to_string(),
                    margin_used_usd: dec!(6250),
                    unrealized_pnl_usd: dec!(50),
                    cumulative_funding_usd: dec!(12.5),
                    updated_at_ms: now_ms,
                }],
                orders: Vec::new(),
                trades: Vec::new(),
            },
            settlement: None,
            spot_balances: Some(spot_balances),
            perp_wallet_balance_usd: None,
            perp_equity_usd: None,
            perp_initial_margin_usd: None,
            detected_fees: Some(arb_control_plane::types::DetectedAccountFeeProfile {
                vip_tier: Some("VIP2".to_string()),
                spot_maker_bps: Some(dec!(6.0)),
                spot_taker_bps: Some(dec!(7.5)),
                perp_maker_bps: Some(dec!(1.2)),
                perp_taker_bps: Some(dec!(3.6)),
                max_orders_per_sec: None,
                rest_weight_per_min: None,
                source: "exchange_api".to_string(),
                spot_fee_origin: arb_control_plane::types::FeeRateOrigin::ExchangeApi,
                perp_fee_origin: arb_control_plane::types::FeeRateOrigin::ExchangeApi,
                platform_token_fee_discount: None,
                symbol_overrides: Vec::new(),
            }),
        }],
        trigger_catalog_sync: false,
    };

    // Plaintext JSON downgrade on POST /report MUST be rejected (400 BAD_REQUEST)
    let plaintext_downgrade_req = build_signed_req(
        &secret,
        ClusterPrincipalRole::Reconciler,
        "reconciler-sg-01",
        "POST",
        report_path,
        serde_json::to_vec(&report_payload).unwrap(),
    );
    let downgrade_resp = app.clone().oneshot(plaintext_downgrade_req).await.unwrap();
    assert_eq!(downgrade_resp.status(), StatusCode::BAD_REQUEST);

    let wire_report_bytes =
        encode_wire_v3_typed(&report_payload, 1, 0, now_ms).expect("encode wire v3 report");
    let valid_report_req = build_signed_req(
        &secret,
        ClusterPrincipalRole::Reconciler,
        "reconciler-sg-01",
        "POST",
        report_path,
        wire_report_bytes,
    );
    let report_resp = app.oneshot(valid_report_req).await.unwrap();
    assert_eq!(report_resp.status(), StatusCode::OK);
    let ack_bytes = axum::body::to_bytes(report_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(&ack_bytes[..4], &WIRE_V3_MAGIC);
    let ack: ReconcilerReportAck = decode_wire_v3_typed::<ReconcilerReportAck>(&ack_bytes)
        .expect("decode wire v3 ack")
        .payload;
    assert!(ack.ok);
    assert_eq!(ack.ingested_accounts, 1);
    assert_eq!(ack.open_positions_count, 1);

    let signed_perp = engine
        .exchange_ledger
        .signed_perp_positions_by_exchange(ExchangeId::Binance);
    assert_eq!(signed_perp.get("BTC/USDT"), Some(&dec!(-0.25)));

    let wallets = engine.portfolio.snapshot_wallets(&engine.store);
    let bn_wallet = wallets
        .iter()
        .find(|w| w.exchange == ExchangeId::Binance)
        .expect("binance wallet");
    assert_eq!(bn_wallet.spot_balances.get("USDT"), Some(&dec!(12500.50)));
    assert_eq!(bn_wallet.perp_positions.get("BTC/USDT"), Some(&dec!(-0.25)));

    let synced_bn = engine.account_registry.get("bn-live-01").expect("bn-live-01");
    assert_eq!(synced_bn.vip_tier, "VIP2");
    assert_eq!(synced_bn.fee_source, "exchange_api");
    assert_eq!(synced_bn.fee_synced_at_ms, Some(now_ms));
    assert_eq!(synced_bn.perp_taker_bps, dec!(3.6));
    assert_eq!(
        engine.config_mgr.get().exchanges.binance.perp_taker_fee_bps,
        dec!(3.6)
    );
}

#[tokio::test]
async fn hotcoin_vip0_baseline_and_fill_receipt_harvesting_calibrates_symbols_and_fails_closed() {
    use arb_control_plane::accounts::{AccountEnvironment, AccountMarginMode, UpsertAccountPayload};
    use arb_control_plane::types::{ExchangeSyncedTrade, FeeRateOrigin, Side};
    use rust_decimal::Decimal;

    let cfg = SystemConfig::default();
    let engine = ArbitrageEngine::new(cfg);

    // 1. 注册一个携带陈旧低估默认值 (10/20/1.5/6) 的 Hotcoin 主网账户，必须自动归正为 VIP0 保守基线 (20/20/2/6)
    let hc_acc = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "hotcoin-live-01".to_string(),
            label: "Hotcoin Live".to_string(),
            exchange: ExchangeId::Hotcoin,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::ClassicSplit,
            vip_tier: "VIP0".to_string(),
            spot_maker_bps: dec!(10.0),
            spot_taker_bps: dec!(20.0),
            perp_maker_bps: dec!(1.5),
            perp_taker_bps: dec!(6.0),
            platform_token_fee_discount: false,
            max_orders_per_sec: 10,
            rest_weight_per_min: 1200,
            raw_api_key: Some("hc-test-key".to_string()),
            raw_api_secret: Some("hc-test-secret".to_string()),
            raw_passphrase: None,
            clear_credentials: false,
        })
        .expect("register hotcoin account");
    engine.account_registry.record_credential_verify_report(
        &hc_acc,
        Utc::now().timestamp_millis(),
        &arb_control_plane::execution::live::CredentialVerifyReport {
            exchange: ExchangeId::Hotcoin,
            environment: "mainnet".to_string(),
            outcome: arb_control_plane::execution::live::CredentialVerifyOutcome::Verified,
            authenticated: true,
            spot_ready: true,
            perp_ready: true,
            withdraw_enabled_warning: false,
            latency_ms: 1,
            balance_summary: String::new(),
            balances: HashMap::new(),
            summary: "ok".to_string(),
            detail: String::new(),
            detected_fees: None,
        },
    );

    let initial_hc = engine
        .account_registry
        .get("hotcoin-live-01")
        .expect("hotcoin-live-01");
    assert_eq!(initial_hc.spot_maker_bps, dec!(20.0));
    assert_eq!(initial_hc.spot_taker_bps, dec!(20.0));
    assert_eq!(initial_hc.perp_maker_bps, dec!(2.0));
    assert_eq!(initial_hc.perp_taker_bps, dec!(6.0));
    assert_eq!(initial_hc.spot_fee_origin, FeeRateOrigin::Vip0Baseline);
    assert_eq!(initial_hc.perp_fee_origin, FeeRateOrigin::Vip0Baseline);

    // 2. 通过对账报告注入三笔成交回执：
    //    - BTC/USDT 永续 Taker: 名义 $1000，手续费 0.48 USDT -> 精确反推 4.8 bps
    //    - ETH/USDT 现货买单: 1.0 ETH，基础币手续费 0.0015 ETH -> 无量纲精确反推 15 bps
    //    - SOL/USDT 现货买单: 第三方未知代币 MYSTERYFEE 扣费且无 FX 盘口 -> Fail-Closed 忽略
    let now_ms = chrono::Utc::now().timestamp_millis();
    let req = ReconcilerReportRequest {
        reconciler_id: "reconciler-test-01".to_string(),
        reported_at_ms: now_ms,
        active_account_ids: vec!["hotcoin-live-01".to_string()],
        settlement_scope: Scope::default(),
        trigger_catalog_sync: false,
        accounts: vec![ReconcilerAccountPullPayload {
            pull: AccountLedgerPullResult {
                account_id: "hotcoin-live-01".to_string(),
                exchange: ExchangeId::Hotcoin,
                synced_at_ms: now_ms,
                sync_ok: true,
                error_message: None,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                positions: Vec::new(),
                orders: Vec::new(),
                trades: vec![
                    ExchangeSyncedTrade {
                        uid: "hc-perp-1".to_string(),
                        account_id: "hotcoin-live-01".to_string(),
                        exchange: ExchangeId::Hotcoin,
                        symbol: "BTC/USDT".to_string(),
                        instrument: InstrumentType::Perp,
                        trade_id: "t1".to_string(),
                        order_id: "o1".to_string(),
                        side: Side::Buy,
                        role: "TAKER".to_string(),
                        price: dec!(50000),
                        qty: dec!(0.02),
                        quote_qty_usd: dec!(1000),
                        fee: dec!(0.48),
                        fee_asset: "USDT".to_string(),
                        realized_pnl_usd: Decimal::ZERO,
                        timestamp_ms: now_ms,
                    },
                    ExchangeSyncedTrade {
                        uid: "hc-spot-1".to_string(),
                        account_id: "hotcoin-live-01".to_string(),
                        exchange: ExchangeId::Hotcoin,
                        symbol: "ETH/USDT".to_string(),
                        instrument: InstrumentType::Spot,
                        trade_id: "t2".to_string(),
                        order_id: "o2".to_string(),
                        side: Side::Buy,
                        role: "TAKER".to_string(),
                        price: dec!(3000),
                        qty: dec!(1.0),
                        quote_qty_usd: dec!(3000),
                        fee: dec!(0.0015),
                        fee_asset: "ETH".to_string(),
                        realized_pnl_usd: Decimal::ZERO,
                        timestamp_ms: now_ms,
                    },
                    ExchangeSyncedTrade {
                        uid: "hc-spot-fx-missing".to_string(),
                        account_id: "hotcoin-live-01".to_string(),
                        exchange: ExchangeId::Hotcoin,
                        symbol: "SOL/USDT".to_string(),
                        instrument: InstrumentType::Spot,
                        trade_id: "t3".to_string(),
                        order_id: "o3".to_string(),
                        side: Side::Buy,
                        role: "TAKER".to_string(),
                        price: dec!(150),
                        qty: dec!(1.0),
                        quote_qty_usd: dec!(150),
                        fee: dec!(0.5),
                        fee_asset: "MYSTERYFEE".to_string(),
                        realized_pnl_usd: Decimal::ZERO,
                        timestamp_ms: now_ms,
                    },
                ],
            },
            settlement: None,
            spot_balances: None,
            perp_wallet_balance_usd: None,
            perp_equity_usd: None,
            perp_initial_margin_usd: None,
            detected_fees: None,
        }],
    };
    let ack = engine.ingest_reconciler_report(req).await;
    assert!(ack.ok);

    let calibrated = engine
        .account_registry
        .get("hotcoin-live-01")
        .expect("hotcoin-live-01");
    assert_eq!(calibrated.perp_fee_origin, FeeRateOrigin::FillHarvested);
    assert_eq!(calibrated.spot_fee_origin, FeeRateOrigin::FillHarvested);
    let btc_ov = calibrated
        .symbol_fee_overrides
        .iter()
        .find(|o| o.symbol == "BTC/USDT" && o.instrument == InstrumentType::Perp)
        .expect("BTC/USDT perp fill-calibrated override");
    assert_eq!(btc_ov.origin, FeeRateOrigin::FillHarvested);
    assert_eq!(btc_ov.taker_bps, dec!(4.8));
    assert_eq!(btc_ov.maker_bps, dec!(2.0));

    let eth_ov = calibrated
        .symbol_fee_overrides
        .iter()
        .find(|o| o.symbol == "ETH/USDT" && o.instrument == InstrumentType::Spot)
        .expect("ETH/USDT spot fill-calibrated override");
    assert_eq!(eth_ov.origin, FeeRateOrigin::FillHarvested);
    assert_eq!(eth_ov.taker_bps, dec!(15));
    assert_eq!(eth_ov.maker_bps, dec!(20.0));

    assert!(
        calibrated
            .symbol_fee_overrides
            .iter()
            .all(|o| o.symbol != "SOL/USDT"),
        "unknown fee_asset without FX book must Fail-Closed and not pollute overrides"
    );

    let ex_cfg = &engine.config_mgr.get().exchanges;
    assert_eq!(
        ex_cfg.fee_bps_for(ExchangeId::Hotcoin, "BTC/USDT", InstrumentType::Perp, false),
        dec!(4.8)
    );
    assert_eq!(
        ex_cfg.fee_bps_for(ExchangeId::Hotcoin, "SOL/USDT", InstrumentType::Perp, false),
        dec!(6.0),
        "uncalibrated pair must keep conservative VIP0 baseline"
    );

    // 3. 验证实时执行回执链路：MarketStore::resolve_reported_fee_usd -> harvest_fees_from_execution_report -> ExchangesConfig 下发
    //    Hotcoin BTC/USDT 永续 PostOnly Maker 成交 0.02 @ 50000 ($1000)，实扣 0.15 USDT -> 精准校准 Maker 2.0 bps -> 1.5 bps
    let auth_maker_fee = engine
        .store
        .resolve_reported_fee_usd(arb_control_plane::market::store::ReportedFillFeeInput {
            exchange: ExchangeId::Hotcoin,
            instrument: InstrumentType::Perp,
            symbol: "BTC/USDT",
            filled_qty: dec!(0.02),
            avg_fill_price: dec!(50000),
            reported_fee: Some(dec!(0.15)),
            reported_fee_asset: Some("USDT"),
            now_ms: now_ms + 1_000,
        })
        .expect("native quote fee must resolve authoritative_fee_usd");
    assert_eq!(auth_maker_fee, dec!(0.15));

    let exec_id = uuid::Uuid::new_v4();
    let exec_report = arb_types::ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: exec_id,
        execution_instance_id: None,
        opportunity_id: exec_id,
        round_trip_id: exec_id,
        execution_role: arb_types::ExecutionRole::Atomic,
        cost_model_version: None,
        strategy: arb_types::StrategyKind::Spatial,
        summary: "Hotcoin BTC/USDT maker fill calibration".to_string(),
        status: arb_types::ExecutionStatus::Filled,
        notional_usd: dec!(1000),
        calibrated_ev_usd: None,
        realized_pnl_usd: Decimal::ZERO,
        total_fees_usd: auth_maker_fee,
        leg_results: vec![arb_types::LegExecutionResult {
            leg_index: 0,
            client_order_id: "cid-hc-0".to_string(),
            exchange: ExchangeId::Hotcoin,
            account_id: Some("hotcoin-live-01".to_string()),
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            requested_qty: dec!(0.02),
            filled_qty: dec!(0.02),
            avg_fill_price: dec!(50000),
            fee_usd: dec!(0.20),
            authoritative_fee_usd: Some(auth_maker_fee),
            fee_in_base_qty: Decimal::ZERO,
            quote_to_usd_fx: Some(Decimal::ONE),
            success: true,
            is_rollback: false,
            certainty: arb_types::OrderDeliveryCertainty::Confirmed,
            exchange_order_id: Some("hc-maker-1".to_string()),
            error: None,
            latency_us: 100,
            execution_microstructure: Some(arb_types::LegExecutionMicrostructure {
                order_type: arb_types::OrderType::PostOnly,
                decision_expected_price: dec!(50000),
                decision_best_bid: dec!(49999),
                decision_best_ask: dec!(50001),
                book_vwap_price: dec!(50000),
                fill_best_bid: Some(dec!(49999)),
                fill_best_ask: Some(dec!(50001)),
            }),
        }],
        rollback_results: Vec::new(),
        total_latency_us: 100,
        timestamp_ms: now_ms + 1_000,
        notes: "test maker fill harvest".to_string(),
    };
    assert!(engine.harvest_fees_from_execution_report(&exec_report));
    assert!(engine.sync_account_fees_to_runtime_and_workers());
    assert_eq!(
        engine
            .config_mgr
            .get()
            .exchanges
            .fee_bps_for(ExchangeId::Hotcoin, "BTC/USDT", InstrumentType::Perp, true),
        dec!(1.5)
    );
}
