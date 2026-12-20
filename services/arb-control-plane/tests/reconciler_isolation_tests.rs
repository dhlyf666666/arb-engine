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
    sign_cluster_request_v2, ClusterPrincipalRole, ExchangeId, ExchangeSyncedPosition,
    InstrumentType,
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
        .header("content-type", "application/json");
    for (k, v) in signed.as_header_pairs() {
        builder = builder.header(k, v);
    }
    builder.body(Body::from(body_bytes)).expect("request")
}

#[tokio::test]
async fn test_reconciler_role_isolation_and_end_to_end_snapshot_ingestion() {
    let engine = ArbitrageEngine::new(SystemConfig::default());
    engine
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
    let decoded_targets: ReconcilerTargetsResponse =
        serde_json::from_slice(&targets_bytes).unwrap();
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
            detected_fees: Some(arb_control_plane::types::DetectedAccountFeeProfile {
                vip_tier: Some("VIP2".to_string()),
                spot_maker_bps: Some(dec!(6.0)),
                spot_taker_bps: Some(dec!(7.5)),
                perp_maker_bps: Some(dec!(1.2)),
                perp_taker_bps: Some(dec!(3.6)),
                max_orders_per_sec: None,
                rest_weight_per_min: None,
                source: "exchange_api".to_string(),
            }),
        }],
        trigger_catalog_sync: false,
    };

    let valid_report_req = build_signed_req(
        &secret,
        ClusterPrincipalRole::Reconciler,
        "reconciler-sg-01",
        "POST",
        report_path,
        serde_json::to_vec(&report_payload).unwrap(),
    );
    let report_resp = app.oneshot(valid_report_req).await.unwrap();
    assert_eq!(report_resp.status(), StatusCode::OK);
    let ack_bytes = axum::body::to_bytes(report_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let ack: ReconcilerReportAck = serde_json::from_slice(&ack_bytes).unwrap();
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
