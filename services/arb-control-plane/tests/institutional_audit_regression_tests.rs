//! 机构级全仓审计缺陷回归与故障注入验证测试（覆盖单调租约防脑裂、节点绑定密文封装、金丝雀子账户硬隔离、风控状态跨重启持久化、RBAC 三权分立与实盘门禁）。

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use tower::ServiceExt;
use uuid::Uuid;

use arb_control_plane::accounts::{AccountEnvironment, AccountMarginMode, UpsertAccountPayload};
use arb_control_plane::config::{ExecutionMode, SystemConfig};
use arb_control_plane::engine::ArbitrageEngine;
use arb_control_plane::persistence::ConfigManager;
use arb_control_plane::rules::{InstanceLifecycleStage, StrategyArchetype, StrategyInstance};
use arb_control_plane::security::UserRole;
use arb_control_plane::types::{
    open_cluster_secret_v2, sign_cluster_request_v2, ClusterPrincipalRole, ExchangeId,
    FleetPolicyUpdateRequest, WorkerCommandSyncResponse, WorkerRegisterRequest,
};
use arb_control_plane::web::build_router;

fn signed_cluster_req(
    secret: &str,
    role: ClusterPrincipalRole,
    principal_id: &str,
    method: &str,
    path: &str,
    body: Vec<u8>,
) -> Request<Body> {
    let now_ms = Utc::now().timestamp_millis();
    let signed = sign_cluster_request_v2(secret, role, principal_id, now_ms, method, path, &body)
        .expect("sign cluster v2");
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json");
    for (k, v) in signed.as_header_pairs() {
        builder = builder.header(k, v);
    }
    builder.body(Body::from(body)).expect("build request")
}

/// 完成管理台密码 + TOTP 二步认证并返回 `Bearer <token>` 请求头值。
async fn admin_2fa_bearer(app: &axum::Router, username: &str, password: &str) -> String {
    use arb_control_plane::security::totp::{generate_totp_code_for_step, TOTP_STEP_SECS};

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/login")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "username": username, "password": password }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(res.into_body(), 32768).await.unwrap()).unwrap();
    if body["totp_required"].as_bool() == Some(true) {
        let challenge_token = body["challenge_token"].as_str().expect("challenge_token");
        let secret_b32 = body["secret_base32"].as_str().expect("secret_base32");
        let now_step = Utc::now().timestamp().div_euclid(TOTP_STEP_SECS);
        let otp_code = generate_totp_code_for_step(secret_b32, now_step).expect("totp code");
        let v_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/auth/totp/verify")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "challenge_token": challenge_token,
                            "totp_code": otp_code
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(v_res.status(), StatusCode::OK);
        let v_body: Value =
            serde_json::from_slice(&to_bytes(v_res.into_body(), 32768).await.unwrap()).unwrap();
        return format!("Bearer {}", v_body["session"]["token"].as_str().unwrap());
    }
    format!("Bearer {}", body["session"]["token"].as_str().unwrap())
}

#[test]
fn test_rt_p0_01_monotonic_lease_invariant_forbids_dual_master_overlap() {
    let engine = ArbitrageEngine::new(SystemConfig::default());
    let snap0 = engine.fleet.snapshot(&engine);
    assert!(
        snap0.heartbeat_timeout_ms >= snap0.lease_ttl_ms + 2_000,
        "Default fleet policy must enforce heartbeat_timeout_ms >= lease_ttl_ms + 2000"
    );

    // 尝试注入危险的 timeout (4s) < lease_ttl (12s) 策略，协调器必须自动钳制为 >= 14s
    engine.fleet.update_policy(FleetPolicyUpdateRequest {
        auto_failover_enabled: true,
        lease_ttl_ms: 12_000,
        heartbeat_timeout_ms: 4_000,
    });
    let snap1 = engine.fleet.snapshot(&engine);
    assert_eq!(snap1.lease_ttl_ms, 12_000);
    assert!(snap1.heartbeat_timeout_ms >= 14_000);
}

#[tokio::test]
async fn test_sec_p0_01_cross_node_impersonation_blocked_and_canary_isolates_main_secret() {
    let cfg = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..Default::default()
    };
    let engine = ArbitrageEngine::new(cfg);
    let secret = engine.fleet.cluster_secret().to_string();
    let app = build_router(engine.clone());

    // 注册主账户 bn-main 与独立金丝雀子账户 bn-canary
    let bn_main_acc = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "bn-main".into(),
            label: "Binance Million Main".into(),
            exchange: ExchangeId::Binance,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::UnifiedTradingAccount,
            vip_tier: "VIP9".into(),
            spot_maker_bps: Decimal::ZERO,
            spot_taker_bps: dec!(2),
            perp_maker_bps: Decimal::ZERO,
            perp_taker_bps: dec!(2),
            platform_token_fee_discount: false,
            max_orders_per_sec: 20,
            rest_weight_per_min: 1200,
            raw_api_key: Some("MAIN_KEY_11111111".into()),
            raw_api_secret: Some("MAIN_TOP_SECRET_99999999".into()),
            raw_passphrase: None,
            clear_credentials: false,
        })
        .unwrap();
    let bn_canary_acc = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "bn-canary".into(),
            label: "Binance $250 Canary".into(),
            exchange: ExchangeId::Binance,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::ClassicSplit,
            vip_tier: "VIP0".into(),
            spot_maker_bps: Decimal::ZERO,
            spot_taker_bps: dec!(5),
            perp_maker_bps: Decimal::ZERO,
            perp_taker_bps: dec!(5),
            platform_token_fee_discount: false,
            max_orders_per_sec: 5,
            rest_weight_per_min: 600,
            raw_api_key: Some("CANARY_KEY_22222222".into()),
            raw_api_secret: Some("CANARY_SECRET_88888888".into()),
            raw_passphrase: None,
            clear_credentials: false,
        })
        .unwrap();
    for acc in [&bn_main_acc, &bn_canary_acc] {
        engine.account_registry.record_credential_verify_report(
            acc,
            Utc::now().timestamp_millis(),
            &arb_control_plane::execution::live::CredentialVerifyReport {
                exchange: acc.exchange,
                environment: "mainnet".to_string(),
                outcome: arb_control_plane::execution::live::CredentialVerifyOutcome::Verified,
                authenticated: true,
                spot_ready: true,
                perp_ready: true,
                withdraw_enabled_warning: false,
                latency_ms: 1,
                balance_summary: String::new(),
                balances: std::collections::HashMap::new(),
                summary: "ok".to_string(),
                detail: String::new(),
                detected_fees: None,
            },
        );
    }
    engine.sync_registry_credentials_to_vault();

    // 部署仅绑定 bn-canary 的金丝雀实盘策略
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "canary-tri".into(),
                name: "Canary Triangular".into(),
                archetype: StrategyArchetype::AutoGraphTriangular,
                stage: InstanceLifecycleStage::CanaryLive,
                enabled: true,
                symbols: vec!["BTC/USDT".into(), "ETH/USDT".into(), "ETH/BTC".into()],
                account_ids: vec!["bn-canary".into()],
                ..Default::default()
            },
            None,
        )
        .unwrap();

    // 1. 节点 worker-evil 试图在注册载荷中冒充 worker-sg -> 必须 403 Forbidden
    let spoof_reg = WorkerRegisterRequest {
        node_id: "worker-sg".into(),
        hostname: "spoof".into(),
        region: "ap-southeast-1".into(),
        zone: "az1".into(),
        listen_addr: "127.0.0.1:9091".into(),
        worker_shards: 2,
        venue_latencies: vec![],
        tags: vec!["spot".into(), "perp".into(), "perp-leverage-v1".into()],
        binary_version: "1.0.0".into(),
    };
    let spoof_resp = app
        .clone()
        .oneshot(signed_cluster_req(
            &secret,
            ClusterPrincipalRole::Worker,
            "worker-evil",
            "POST",
            "/api/v1/cluster/internal/register",
            serde_json::to_vec(&spoof_reg).unwrap(),
        ))
        .await
        .unwrap();
    assert_eq!(spoof_resp.status(), StatusCode::FORBIDDEN);

    // 2. 合法节点 worker-sg 注册：
    //    - 顶层 binance_secret 必须为 None（严禁附带下发未授权主账户 bn-main 密钥！）
    //    - account_credentials 仅包含 bn-canary，且 api_secret 必须为 cseal:v2: 密文，worker-evil 无法解密！
    let valid_resp = app
        .clone()
        .oneshot(signed_cluster_req(
            &secret,
            ClusterPrincipalRole::Worker,
            "worker-sg",
            "POST",
            "/api/v1/cluster/internal/register",
            serde_json::to_vec(&spoof_reg).unwrap(),
        ))
        .await
        .unwrap();
    assert_eq!(valid_resp.status(), StatusCode::OK);
    let raw_bytes = to_bytes(valid_resp.into_body(), 1024 * 1024).await.unwrap();
    let raw_text = String::from_utf8_lossy(&raw_bytes);
    assert!(
        !raw_text.contains("MAIN_TOP_SECRET_99999999") && !raw_text.contains("CANARY_SECRET_88888888"),
        "Wire response must never contain cleartext API secrets"
    );
    let sync: WorkerCommandSyncResponse = serde_json::from_slice(&raw_bytes).unwrap();
    let rt = sync.runtime_config.expect("runtime_config");
    assert!(
        rt.binance_secret.is_none(),
        "Unleased primary account secret must never be attached when only subaccount leases are active"
    );
    assert!(!rt.account_credentials.contains_key("bn-main"));
    let canary_cred = rt.account_credentials.get("bn-canary").expect("bn-canary cred");
    assert!(canary_cred.api_secret.starts_with("cseal:v2:"));
    assert!(open_cluster_secret_v2(
        &secret,
        ClusterPrincipalRole::Worker,
        "worker-evil",
        &canary_cred.api_secret
    )
    .is_err());
    let opened = open_cluster_secret_v2(
        &secret,
        ClusterPrincipalRole::Worker,
        "worker-sg",
        &canary_cred.api_secret,
    )
    .unwrap();
    assert_eq!(opened, "CANARY_SECRET_88888888");
}

#[test]
fn test_cp_p0_05_and_06_persisted_kill_switch_survives_restart_and_modal_save_preserves_loss_guard() {
    let dir_path = std::env::temp_dir().join(format!("arb_audit_cp_{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir_path).expect("create temp dir");
    {
        let cfg_mgr = ConfigManager::new_in_memory(SystemConfig::default());
        let engine = ArbitrageEngine::new_with_persistence(cfg_mgr, Some(&dir_path));
        engine.risk_engine.set_venue_isolated(ExchangeId::Hotcoin, true);
        engine
            .risk_engine
            .trip_circuit_breaker("Emergency halt for Hotcoin anomaly".to_string());
        engine.fleet.set_cluster_paused(true);
        engine.persist_risk_governance_state();

        // 创建并触发单策略亏损保护停机，验证旧弹窗快照保存不会抹除实时亏损与 loss_guard_tripped
        let inst = engine
            .rule_engine
            .upsert_instance_cas(
                StrategyInstance {
                    instance_id: "strat-loss-1".into(),
                    name: "Loss Guard Test".into(),
                    archetype: StrategyArchetype::SpatialTakerTaker,
                    stage: InstanceLifecycleStage::CanaryLive,
                    enabled: true,
                    max_loss_usd: dec!(50),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let loss_exec_id = Uuid::new_v4();
        let loss_report = arb_control_plane::types::ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: loss_exec_id,
            execution_instance_id: Some("strat-loss-1".into()),
            opportunity_id: loss_exec_id,
            round_trip_id: loss_exec_id,
            execution_role: arb_control_plane::types::ExecutionRole::Atomic,
            cost_model_version: None,
            strategy: arb_control_plane::types::StrategyKind::Spatial,
            summary: "Test -$65 realized loss".into(),
            status: arb_control_plane::types::ExecutionStatus::Filled,
            notional_usd: dec!(1000),
            calibrated_ev_usd: None,
            realized_pnl_usd: dec!(-65),
            total_fees_usd: Decimal::ZERO,
            leg_results: vec![
                arb_control_plane::types::LegExecutionResult {
                    leg_index: 0,
                    client_order_id: "cid-0".into(),
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".into(),
                    instrument: arb_control_plane::types::InstrumentType::Spot,
                    side: arb_control_plane::types::Side::Buy,
                    requested_qty: Decimal::ONE,
                    filled_qty: Decimal::ONE,
                    avg_fill_price: dec!(1000),
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("loss-buy-1".into()),
                    error: None,
                    latency_us: 100,
                    execution_microstructure: None,
                },
                arb_control_plane::types::LegExecutionResult {
                    leg_index: 1,
                    client_order_id: "cid-1".into(),
                    exchange: ExchangeId::Okx,
                    symbol: "ETH/USDT".into(),
                    instrument: arb_control_plane::types::InstrumentType::Spot,
                    side: arb_control_plane::types::Side::Sell,
                    requested_qty: Decimal::ONE,
                    filled_qty: Decimal::ONE,
                    avg_fill_price: dec!(935),
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("loss-sell-1".into()),
                    error: None,
                    latency_us: 100,
                    execution_microstructure: None,
                },
            ],
            rollback_results: Vec::new(),
            total_latency_us: 200,
            timestamp_ms: 1_700_000_000_000,
            notes: "loss guard canonical test".into(),
        };
        engine
            .rule_engine
            .record_instance_execution("strat-loss-1", &loss_report, false);
        let tripped = engine
            .rule_engine
            .trip_instance_loss_guard("strat-loss-1", "Loss reached -$65".into(), 1_700_000_000_000)
            .unwrap();
        assert!(tripped.loss_guard_tripped && !tripped.enabled);

        // 模拟前端使用旧表单对象（realized_pnl_usd = 0, loss_guard_tripped = false, enabled = false）修改名称保存
        let mut stale_modal = inst;
        stale_modal.name = "Renamed While Stopped".into();
        stale_modal.enabled = false;
        stale_modal.realized_pnl_usd = Decimal::ZERO;
        stale_modal.loss_guard_tripped = false;
        let after_save = engine
            .rule_engine
            .upsert_instance_cas(stale_modal, Some(tripped.version))
            .unwrap();
        assert_eq!(after_save.realized_pnl_usd, dec!(-65));
        assert!(
            after_save.loss_guard_tripped,
            "Stale UI modal save must not wipe out active loss_guard_tripped state"
        );
    }

    // 模拟管控面进程重启：冷启动加载同一 redb 目录，必须恢复熔断、暂停与场馆隔离状态！
    let cfg_mgr2 = ConfigManager::new_in_memory(SystemConfig::default());
    let restarted = ArbitrageEngine::new_with_persistence(cfg_mgr2, Some(&dir_path));
    assert!(restarted.risk_engine.is_circuit_breaker_active());
    assert!(restarted
        .risk_engine
        .status_snapshot()
        .isolated_venues
        .contains(&ExchangeId::Hotcoin));
    assert!(restarted.fleet.is_cluster_paused());
    let _ = std::fs::remove_dir_all(&dir_path);
}

#[tokio::test]
async fn test_sec_p0_04_rbac_separation_of_duties_and_live_mode_safety_gates() {
    let cfg = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..Default::default()
    };
    let engine = ArbitrageEngine::new(cfg);
    // 为测试账号签发管理台会话
    let _ = engine.rbac.upsert_user(
        "ro_test".into(),
        "Risk Officer".into(),
        UserRole::RiskOfficer,
        Some("StrongRiskPass#2026".into()),
        true,
    );
    let _ = engine.rbac.upsert_user(
        "qo_test".into(),
        "Quant Operator".into(),
        UserRole::QuantOperator,
        Some("StrongQuantPass#2026".into()),
        true,
    );
    let app = build_router(engine.clone());
    let ro_auth = admin_2fa_bearer(&app, "ro_test", "StrongRiskPass#2026").await;
    let qo_auth = admin_2fa_bearer(&app, "qo_test", "StrongQuantPass#2026").await;

    // 1. RiskOfficer 试图创建/修改实盘策略 -> 403 Forbidden（三权分立：风控官不可操盘）
    let ro_mutate_strat = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/presets/tpl-spatial-fast/instantiate")
                .header("authorization", &ro_auth)
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ro_mutate_strat.status(), StatusCode::FORBIDDEN);

    // 2. QuantOperator 试图执行配置版本回滚 -> 403 Forbidden（仅 SuperAdmin 可回滚全局配置）
    let qo_rollback = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/config/rollback/1")
                .header("authorization", &qo_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(qo_rollback.status(), StatusCode::FORBIDDEN);

    // 3. Live 模式下禁止模拟注入、模拟盘重置与无真实订单的纯内存宏观对冲
    let sim_blocked = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/sim/inject")
                .header("authorization", &qo_auth)
                .header("content-type", "application/json")
                .body(Body::from(json!({"scenario": "spatial"}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sim_blocked.status(), StatusCode::FORBIDDEN);

    let reset_blocked = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/portfolio/reset")
                .header("authorization", &qo_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reset_blocked.status(), StatusCode::FORBIDDEN);

    let fake_hedge_blocked = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/treasury/macro-hedge/sync")
                .header("authorization", &qo_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fake_hedge_blocked.status(), StatusCode::FORBIDDEN);

    // 4. 顶栏紧急停机直达路由 `/api/control/trip-circuit-breaker` 必须返回 200 OK 且激活熔断
    let trip_ok = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/control/trip-circuit-breaker")
                .header("authorization", &qo_auth)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"reason": "TopToolbar emergency button test"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(trip_ok.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(trip_ok.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(body["ok"], true);
    assert!(engine.risk_engine.is_circuit_breaker_active());
}

/// 构造测试盘口快照辅助方法。
fn make_test_book(
    exchange: ExchangeId,
    symbol: &str,
    instrument: arb_control_plane::types::InstrumentType,
    bid_px: Decimal,
    ask_px: Decimal,
    qty: Decimal,
    ts_ms: i64,
) -> arb_control_plane::types::OrderBookSnapshot {
    use arb_control_plane::types::{FeedSource, OrderBookSnapshot, PriceLevel};
    OrderBookSnapshot {
        exchange,
        symbol: symbol.to_string(),
        instrument,
        bids: vec![PriceLevel::new(bid_px, qty)],
        asks: vec![PriceLevel::new(ask_px, qty)],
        timestamp_ms: ts_ms,
        sequence: 1,
        source: FeedSource::LiveWs,
    }
}

#[tokio::test]
async fn test_track4_zero_order_control_plane_live_unwind_and_dual_leg_hedged_upnl() {
    use arb_control_plane::execution::exchange_ledger::AccountLedgerPullResult;
    use arb_control_plane::positions::{HedgedPosition, PositionStatus};
    use arb_control_plane::rules::LossProtectionAction;
    use arb_control_plane::types::{ExchangeSyncedPosition, InstrumentType, WorkerControlCommand};

    let cfg = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..Default::default()
    };
    let engine = ArbitrageEngine::new(cfg);
    let now = Utc::now().timestamp_millis();

    let okx_carry_acc = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "okx-carry-01".into(),
            label: "OKX Carry Sub".into(),
            exchange: ExchangeId::Okx,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::UnifiedTradingAccount,
            vip_tier: "VIP1".into(),
            spot_maker_bps: dec!(2),
            spot_taker_bps: dec!(5),
            perp_maker_bps: dec!(1),
            perp_taker_bps: dec!(4),
            platform_token_fee_discount: false,
            max_orders_per_sec: 10,
            rest_weight_per_min: 600,
            raw_api_key: Some("OKX_CARRY_KEY_123456".into()),
            raw_api_secret: Some("OKX_CARRY_SEC_654321".into()),
            raw_passphrase: Some("Pass#2026".into()),
            clear_credentials: false,
        })
        .unwrap();
    engine.account_registry.record_credential_verify_report(
        &okx_carry_acc,
        now,
        &arb_control_plane::execution::live::CredentialVerifyReport {
            exchange: ExchangeId::Okx,
            environment: "mainnet".to_string(),
            outcome: arb_control_plane::execution::live::CredentialVerifyOutcome::Verified,
            authenticated: true,
            spot_ready: true,
            perp_ready: true,
            withdraw_enabled_warning: false,
            latency_ms: 1,
            balance_summary: String::new(),
            balances: std::collections::HashMap::new(),
            summary: "ok".to_string(),
            detail: String::new(),
            detected_fees: None,
        },
    );
    engine.sync_registry_credentials_to_vault();

    let inst = engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "live-carry-eth".into(),
                name: "Live ETH Funding Carry".into(),
                archetype: StrategyArchetype::DerivativesFundingLifecycle,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                symbols: vec!["ETH/USDT".into()],
                account_ids: vec!["okx-carry-01".into()],
                max_loss_usd: dec!(50),
                loss_protection_action: LossProtectionAction::StopAndUnwind,
                ..Default::default()
            },
            None,
        )
        .unwrap();

    // ETH rises from $3,000 -> $3,200: Perp short leg has -$200 uPnL, paired Spot long leg has +$200 uPnL => net $0!
    engine.store.update_book(make_test_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Spot,
        dec!(3199.5),
        dec!(3200.5),
        dec!(50),
        now,
    ));
    engine.store.update_book(make_test_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Perp,
        dec!(3199.5),
        dec!(3200.5),
        dec!(50),
        now,
    ));
    engine
        .db
        .upsert_position(&HedgedPosition {
            opening_strategy_ids: vec!["live-carry-eth".into()],
            scoped_accounts: std::collections::BTreeMap::from([(
                ExchangeId::Okx,
                "okx-carry-01".into(),
            )]),
            id: Uuid::new_v4(),
            exchange: ExchangeId::Okx,
            short_exchange: Some(ExchangeId::Okx),
            long_instrument: InstrumentType::Spot,
            position_archetype: "spot_perp_funding".into(),
            algorithm: arb_control_plane::types::AlgorithmId::DerivativesFundingLifecycle,
            exit_plan: None,
            target_exit_basis_bps: None,
            symbol: "ETH/USDT".into(),
            status: PositionStatus::Open,
            base_qty: dec!(1.0),
            notional_usd: dec!(3000),
            entry_spot_price: dec!(3000),
            entry_perp_price: dec!(3000),
            entry_basis_bps: Decimal::ZERO,
            current_spot_price: dec!(3200),
            current_perp_price: dec!(3200),
            current_basis_bps: Decimal::ZERO,
            current_apr_pct: dec!(40),
            leverage: dec!(2),
            margin_ratio_pct: dec!(18.5),
            distance_to_liq_pct: dec!(70),
            adl_lights: 1,
            breakeven_days: dec!(1.0),
            funding_interval_hours: 8,
            unrealized_basis_pnl_usd: Decimal::ZERO,
            accrued_funding_usd: Decimal::ZERO,
            funding_settlements_count: 0,
            last_settled_funding_ts_by_venue: Default::default(),
            last_authoritative_cum_funding_usd: None,
            pending_exit_legs: Vec::new(),
            pending_exit_sent_at_ms: None,
            total_fees_usd: Decimal::ZERO,
            net_pnl_usd: Decimal::ZERO,
            pnl_attribution: Default::default(),
            opened_at_ms: now - 60_000,
            closed_at_ms: None,
            close_reason: None,
        })
        .unwrap();
    engine.position_mgr.reload_from_db();

    engine.exchange_ledger.ingest_account_pull(AccountLedgerPullResult {
        account_id: "okx-carry-01".into(),
        exchange: ExchangeId::Okx,
        synced_at_ms: now,
        sync_ok: true,
        error_message: None,
        perp_wallet_balance_usd: None,
        perp_equity_usd: None,
        perp_initial_margin_usd: None,
        positions: vec![ExchangeSyncedPosition {
            uid: "okx-carry-01:okx:ETH/USDT:SHORT".into(),
            account_id: "okx-carry-01".into(),
            exchange: ExchangeId::Okx,
            symbol: "ETH/USDT".into(),
            instrument: InstrumentType::Perp,
            direction: "SHORT".into(),
            quantity: dec!(1.0),
            entry_price: dec!(3000),
            mark_price: dec!(3200),
            notional_usd: dec!(3200),
            unrealized_pnl_usd: dec!(-200),
            cumulative_funding_usd: Decimal::ZERO,
            leverage: dec!(2),
            liquidation_price: Some(dec!(5500)),
            margin_mode: "cross".into(),
            margin_used_usd: dec!(1600),
            updated_at_ms: now,
        }],
        orders: vec![],
        trades: vec![],
    });
    // Unrelated subaccount's -$500 loss on OKX ETH/USDT must NEVER bleed into `live-carry-eth`
    engine.exchange_ledger.ingest_account_pull(AccountLedgerPullResult {
        account_id: "okx-other-99".into(),
        exchange: ExchangeId::Okx,
        synced_at_ms: now,
        sync_ok: true,
        error_message: None,
        perp_wallet_balance_usd: None,
        perp_equity_usd: None,
        perp_initial_margin_usd: None,
        positions: vec![ExchangeSyncedPosition {
            uid: "okx-other-99:okx:ETH/USDT:LONG".into(),
            account_id: "okx-other-99".into(),
            exchange: ExchangeId::Okx,
            symbol: "ETH/USDT".into(),
            instrument: InstrumentType::Perp,
            direction: "LONG".into(),
            quantity: dec!(5.0),
            entry_price: dec!(3300),
            mark_price: dec!(3200),
            notional_usd: dec!(16000),
            unrealized_pnl_usd: dec!(-500),
            cumulative_funding_usd: Decimal::ZERO,
            leverage: dec!(3),
            liquidation_price: Some(dec!(2200)),
            margin_mode: "cross".into(),
            margin_used_usd: dec!(5333),
            updated_at_ms: now,
        }],
        orders: vec![],
        trades: vec![],
    });

    let dual_leg_upnl = engine.compute_instance_open_unrealized_pnl(&inst);
    assert!(
        dual_leg_upnl.abs() <= dec!(1.0),
        "Delta-neutral Spot+Perp hedge must have ~0 net uPnL without double-summing Perp or bleeding other accounts, got {dual_leg_upnl}"
    );
    assert!(
        engine.evaluate_all_strategies_loss_protection().await.is_empty(),
        "Healthy Delta-neutral hedge must never trigger phantom loss protection"
    );

    // Register live worker holding lease, then verify close_strategy_positions delegates via UnwindPositions (< 5ms wakeup)
    let mut wakeup_rx = engine.fleet.subscribe_control_wakeup();
    let _ = engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-sg-live".into(),
                hostname: "sg-live-01".into(),
                region: "ap-southeast-1".into(),
                zone: "az1".into(),
                listen_addr: "10.0.1.9:9091".into(),
                worker_shards: 2,
                venue_latencies: vec![],
                tags: vec![],
                binary_version: "1.0.0".into(),
            },
            &engine,
        )
        .unwrap();
    let _ = wakeup_rx.borrow_and_update();

    let close_res = engine
        .close_strategy_positions(
            &inst,
            Some(ExchangeId::Okx),
            Some("ETH/USDT"),
            None,
            "Operator close",
        )
        .await;
    assert_eq!(close_res["delegated_to_worker"], true);
    assert_eq!(close_res["target_worker_node_id"], "worker-sg-live");
    assert!(
        wakeup_rx.has_changed().unwrap(),
        "Queuing UnwindPositions must notify worker WS wakeup channel immediately"
    );
    assert!(
        engine
            .rule_engine
            .get_instance("live-carry-eth")
            .unwrap()
            .pause_new_orders
    );
    let push_sync = engine
        .fleet
        .build_push_sync_for_worker("worker-sg-live", &engine)
        .unwrap();
    assert!(push_sync.control_commands.iter().any(|c| matches!(
        c,
        WorkerControlCommand::UnwindPositions {
            instance_id: Some(ref id),
            close_perp: true,
            ..
        } if id == "live-carry-eth"
    )));
}

#[test]
fn test_track4_two_phase_lease_handoff_persistent_epoch_fencing_dedup_and_negative_pnl() {
    use arb_control_plane::types::{
        AssignStrategyNodeRequest, ExecutionReport, ExecutionStatus, PlacementPolicy,
        VenueLatencyProbe, WorkerControlCommand, WorkerControlCommandAck, WorkerHeartbeatRequest,
        WorkerTelemetryPushRequest,
    };

    let dir_path = std::env::temp_dir().join(format!("arb_epoch_cp_{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir_path).unwrap();

    let first_boot_epoch = {
        let cfg = SystemConfig {
            execution_mode: ExecutionMode::Live,
            ..Default::default()
        };
        let engine = ArbitrageEngine::new_with_persistence(
            ConfigManager::new_in_memory(cfg),
            Some(&dir_path),
        );
        let bn_handoff_acc = engine
            .account_registry
            .upsert(UpsertAccountPayload {
                account_id: "bn-handoff".into(),
                label: "Binance Handoff Sub".into(),
                exchange: ExchangeId::Binance,
                enabled: true,
                environment: AccountEnvironment::Mainnet,
                margin_mode: AccountMarginMode::ClassicSplit,
                vip_tier: "VIP2".into(),
                spot_maker_bps: dec!(1),
                spot_taker_bps: dec!(3),
                perp_maker_bps: dec!(1),
                perp_taker_bps: dec!(3),
                platform_token_fee_discount: true,
                max_orders_per_sec: 10,
                rest_weight_per_min: 1200,
                raw_api_key: Some("BN_HANDOFF_KEY_111".into()),
                raw_api_secret: Some("BN_HANDOFF_SECRET_999".into()),
                raw_passphrase: None,
                clear_credentials: false,
            })
            .unwrap();
        engine.account_registry.record_credential_verify_report(
            &bn_handoff_acc,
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
                balances: std::collections::HashMap::new(),
                summary: "ok".to_string(),
                detail: String::new(),
                detected_fees: None,
            },
        );
        engine.sync_registry_credentials_to_vault();
        engine.portfolio.replace_account_spot_balances(
            "bn-handoff",
            ExchangeId::Binance,
            std::collections::HashMap::from([("USDT".into(), dec!(4200))]),
        );

        engine
            .rule_engine
            .upsert_instance_cas(
                StrategyInstance {
                    instance_id: "handoff-spot-tri".into(),
                    name: "Two-Phase Spot Triangular".into(),
                    archetype: StrategyArchetype::AutoGraphTriangular,
                    stage: InstanceLifecycleStage::CanaryLive,
                    enabled: true,
                    symbols: vec!["BTC/USDT".into(), "ETH/USDT".into(), "ETH/BTC".into()],
                    account_ids: vec!["bn-handoff".into()],
                    order_notional_usd: dec!(999_999), // Must be clamped against MasterRiskCeiling!
                    allocated_capital_usd: dec!(999_999),
                    ..Default::default()
                },
                None,
            )
            .unwrap();

        let sync_a = engine
            .fleet
            .register_worker(
                WorkerRegisterRequest {
                    node_id: "worker-a".into(),
                    hostname: "sg-a".into(),
                    region: "ap-southeast-1".into(),
                    zone: "az1".into(),
                    listen_addr: "127.0.0.1:9091".into(),
                    worker_shards: 2,
                    venue_latencies: vec![VenueLatencyProbe {
                        exchange: ExchangeId::Binance,
                        rtt_ms: 4,
                    }],
                    tags: vec![],
                    binary_version: "1.0.0".into(),
                },
                &engine,
            )
            .unwrap();
        assert_eq!(sync_a.assigned_leases.len(), 1);
        let _ = engine
            .fleet
            .register_worker(
                WorkerRegisterRequest {
                    node_id: "worker-b".into(),
                    hostname: "tyo-b".into(),
                    region: "ap-northeast-1".into(),
                    zone: "az1".into(),
                    listen_addr: "127.0.0.1:9092".into(),
                    worker_shards: 2,
                    venue_latencies: vec![VenueLatencyProbe {
                        exchange: ExchangeId::Binance,
                        rtt_ms: 15,
                    }],
                    tags: vec![],
                    binary_version: "1.0.0".into(),
                },
                &engine,
            )
            .unwrap();

        // Migrate pin from online `worker-a` -> `worker-b`: Phase 1 MUST fence `worker-b` until `worker-a` ACKs RevokeStrategyLease!
        let _ = engine
            .fleet
            .assign_strategy(
                AssignStrategyNodeRequest {
                    instance_id: "handoff-spot-tri".into(),
                    placement_policy: PlacementPolicy::ManualPin,
                    target_node_id: Some("worker-b".into()),
                },
                &engine,
            )
            .unwrap();

        assert!(
            engine
                .fleet
                .pending_handoff_for_instance("handoff-spot-tri")
                .is_some(),
            "Two-phase handoff must remain pending while worker-a still holds valid lease"
        );
        let push_a = engine
            .fleet
            .build_push_sync_for_worker("worker-a", &engine)
            .unwrap();
        let (revoke_cmd_id, revoked_ep) = push_a
            .control_commands
            .iter()
            .find_map(|c| match c {
                WorkerControlCommand::RevokeStrategyLease {
                    command_id,
                    instance_id,
                    revoked_lease_epoch,
                    ..
                } if instance_id == "handoff-spot-tri" => Some((*command_id, *revoked_lease_epoch)),
                _ => None,
            })
            .expect("worker-a must receive RevokeStrategyLease");
        let push_b_before_ack = engine
            .fleet
            .build_push_sync_for_worker("worker-b", &engine)
            .unwrap();
        assert!(
            push_b_before_ack.assigned_leases.is_empty(),
            "worker-b must NOT receive active lease before worker-a ACKs revocation"
        );
        assert!(
            push_b_before_ack
                .runtime_config
                .as_ref()
                .is_none_or(|rt| !rt.account_credentials.contains_key("bn-handoff")),
            "worker-b must NOT receive credentials during Phase 1 handoff"
        );

        // Phase 2: `worker-a` ACKs RevokeStrategyLease -> `worker-b` immediately receives lease + hydrated balances + ceiling clamp!
        let _ = engine
            .fleet
            .heartbeat_worker(
                WorkerHeartbeatRequest {
                    node_id: "worker-a".into(),
                    cpu_usage_pct: dec!(10),
                    memory_mb: 128,
                    worker_shards: 2,
                    active_ws_streams: 2,
                    in_flight_legs: 0,
                    venue_latencies: vec![],
                    processed_ticks_total: 100,
                    opportunities_total: 2,
                    fills_total: 0,
                    realized_pnl_usd: dec!(-1500),
                    current_exposure_usd: Decimal::ZERO,
                    outbox_buffered: 0,
                    active_exposure_instance_ids: vec![],
                    shard_runtime: None,
                    command_acks: vec![WorkerControlCommandAck {
                        command_id: revoke_cmd_id,
                        node_id: "worker-a".into(),
                        node_lease_epoch: sync_a.node_lease_epoch,
                        instance_id: Some("handoff-spot-tri".into()),
                        revoked_lease_epoch: Some(revoked_ep),
                        success: true,
                        closed_legs_count: 0,
                        canceled_orders_count: 0,
                        message: "Quiesced shard actors and cancelled open orders".into(),
                        completed_at_ms: Utc::now().timestamp_millis(),
                    }],
                },
                &engine,
            )
            .unwrap();
        assert!(engine
            .fleet
            .pending_handoff_for_instance("handoff-spot-tri")
            .is_none());

        let push_b_after = engine
            .fleet
            .build_push_sync_for_worker("worker-b", &engine)
            .unwrap();
        assert_eq!(push_b_after.assigned_leases.len(), 1);
        let lease_b = &push_b_after.assigned_leases[0];
        let ceiling = engine.risk_engine.master_ceiling();
        assert!(lease_b.order_notional_usd <= ceiling.ceiling_max_order_usd);
        assert!(lease_b.allocated_capital_usd <= ceiling.ceiling_max_exposure_usd);
        assert!(lease_b.lease_ttl_remaining_ms > 0);
        assert!(
            lease_b
                .claimed_accounts
                .values()
                .any(|acc| acc == "bn-handoff"),
            "Pure-Spot strategy must also populate claimed_accounts"
        );
        assert_eq!(lease_b.symbol_routing_rules.len(), 3);
        let rt_b = push_b_after.runtime_config.expect("worker-b runtime_config");
        assert!(rt_b
            .hydrated_accounts
            .iter()
            .any(|h| h.account_id == "bn-handoff"
                && h.spot_balances.get("USDT") == Some(&dec!(4200))));
        assert!(rt_b
            .account_fee_overrides
            .iter()
            .any(|f| f.account_id == "bn-handoff" && f.spot_taker_bps == Some(dec!(3))));

        // Verify negative worker realized PnL (-$1,500) is NEVER clamped to $0.00!
        let snap = engine.fleet.snapshot(&engine);
        assert_eq!(snap.cluster_realized_pnl_usd, dec!(-1500));

        // Verify exact `!=` epoch fencing (reject both stale and forged higher epoch) & execution_id deduplication
        let forged_ack = engine.fleet.ingest_worker_telemetry(
            WorkerTelemetryPushRequest {
                node_id: "worker-b".into(),
                node_lease_epoch: push_b_after.node_lease_epoch + 99,
                opportunities: vec![],
                executions: vec![],
                realized_pnl_usd: Decimal::ZERO,
                current_exposure_usd: Decimal::ZERO,
                processed_ticks_total: 10,
                active_ws_streams: 2,
                command_acks: vec![],
            },
            &engine,
        );
        assert!(!forged_ack.ok && forged_ack.stale_lease_fenced);

        let dup_exec_id = Uuid::new_v4();
        let exec_item = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_instance_id: Some("handoff-spot-tri".into()),
            execution_id: dup_exec_id,
            opportunity_id: Uuid::new_v4(),
            round_trip_id: dup_exec_id,
            execution_role: arb_control_plane::types::ExecutionRole::Atomic,
            cost_model_version: None,
            strategy: arb_control_plane::types::StrategyKind::Triangular,
            summary: "Triangular cycle".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(250),
            calibrated_ev_usd: None,
            realized_pnl_usd: dec!(12.50),
            total_fees_usd: dec!(0.50),
            leg_results: vec![
                arb_control_plane::types::LegExecutionResult {
                    leg_index: 0,
                    client_order_id: "cid-0".into(),
                    exchange: ExchangeId::Binance,
                    symbol: "BTC/USDT".into(),
                    instrument: arb_control_plane::types::InstrumentType::Spot,
                    side: arb_control_plane::types::Side::Buy,
                    requested_qty: Decimal::ONE,
                    filled_qty: Decimal::ONE,
                    avg_fill_price: dec!(250),
                    fee_usd: dec!(0.20),
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("tri-1".into()),
                    error: None,
                    latency_us: 400,
                    execution_microstructure: None,
                },
                arb_control_plane::types::LegExecutionResult {
                    leg_index: 1,
                    client_order_id: "cid-1".into(),
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/BTC".into(),
                    instrument: arb_control_plane::types::InstrumentType::Spot,
                    side: arb_control_plane::types::Side::Buy,
                    requested_qty: dec!(10),
                    filled_qty: dec!(10),
                    avg_fill_price: dec!(0.1),
                    fee_usd: dec!(0.10),
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("tri-2".into()),
                    error: None,
                    latency_us: 400,
                    execution_microstructure: None,
                },
                arb_control_plane::types::LegExecutionResult {
                    leg_index: 2,
                    client_order_id: "cid-2".into(),
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".into(),
                    instrument: arb_control_plane::types::InstrumentType::Spot,
                    side: arb_control_plane::types::Side::Sell,
                    requested_qty: dec!(10),
                    filled_qty: dec!(10),
                    avg_fill_price: dec!(26.30),
                    fee_usd: dec!(0.20),
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("tri-3".into()),
                    error: None,
                    latency_us: 400,
                    execution_microstructure: None,
                },
            ],
            rollback_results: vec![],
            total_latency_us: 1200,
            timestamp_ms: Utc::now().timestamp_millis(),
            notes: "worker fill".into(),
        };
        for _ in 0..2 {
            let ack = engine.fleet.ingest_worker_telemetry(
                WorkerTelemetryPushRequest {
                    node_id: "worker-b".into(),
                    node_lease_epoch: push_b_after.node_lease_epoch,
                    opportunities: vec![],
                    executions: vec![exec_item.clone()],
                    realized_pnl_usd: dec!(12.50),
                    current_exposure_usd: Decimal::ZERO,
                    processed_ticks_total: 20,
                    active_ws_streams: 2,
                    command_acks: vec![],
                },
                &engine,
            );
            assert!(ack.ok);
        }
        assert_eq!(
            engine
                .rule_engine
                .get_instance("handoff-spot-tri")
                .unwrap()
                .realized_pnl_usd,
            dec!(12.50),
            "Duplicate execution_id on retry must NEVER double-book PnL"
        );

        // Emergency Kill-Switch queues EmergencyKillSwitch { cancel_all_open_orders: true } to all online workers
        let queued = engine
            .fleet
            .enqueue_emergency_kill_switch_all(true, "Drill trip");
        assert_eq!(queued, 2);
        let after_ks = engine
            .fleet
            .build_push_sync_for_worker("worker-b", &engine)
            .unwrap();
        assert!(after_ks.control_commands.iter().any(|c| matches!(
            c,
            WorkerControlCommand::EmergencyKillSwitch {
                active: true,
                cancel_all_open_orders: true,
                ..
            }
        )));
        push_b_after.node_lease_epoch
    };

    // Cold restart on same persistence directory MUST bump monotonic cluster_lease_epoch by >= +1,000
    let engine_restarted = ArbitrageEngine::new_with_persistence(
        ConfigManager::new_in_memory(SystemConfig::default()),
        Some(&dir_path),
    );
    let restarted_reg = engine_restarted
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-after-restart".into(),
                hostname: "sg".into(),
                region: "ap-southeast-1".into(),
                zone: "az1".into(),
                listen_addr: "127.0.0.1:9091".into(),
                worker_shards: 2,
                venue_latencies: vec![],
                tags: vec![],
                binary_version: "1.0.0".into(),
            },
            &engine_restarted,
        )
        .unwrap();
    assert!(
        restarted_reg.node_lease_epoch >= first_boot_epoch + 1_000,
        "Restarted control-plane epoch ({}) must jump >= +1000 above pre-restart ({first_boot_epoch})",
        restarted_reg.node_lease_epoch
    );
    let _ = std::fs::remove_dir_all(&dir_path);
}

#[tokio::test]
async fn test_track4_zero_withdrawal_key_hlp_live_guard_and_treasury_drift_auto_pause() {
    use arb_control_plane::accounts::{
        detect_exchange_withdraw_permission, is_hyperliquid_l1_master_private_key,
    };
    use arb_control_plane::execution::exchange_ledger::{
        AccountLedgerPullResult, ReconcilerAccountPullPayload, ReconcilerReportRequest,
    };
    use arb_control_plane::execution::hyperliquid_signer::HyperliquidEip712Signer;
    use arb_control_plane::treasury::hlp_vault::HlpVaultTransferRequest;
    use arb_control_plane::types::{ExchangeSyncedPosition, InstrumentType};

    // 1. Real exchange API permission parsers detect withdrawal capability across Binance / OKX / Bybit
    assert!(detect_exchange_withdraw_permission(
        ExchangeId::Binance,
        &json!({ "enableReading": true, "enableSpotAndMarginTrading": true, "enableWithdrawals": true })
    ));
    assert!(!detect_exchange_withdraw_permission(
        ExchangeId::Binance,
        &json!({ "enableReading": true, "enableSpotAndMarginTrading": true, "enableWithdrawals": false })
    ));
    assert!(detect_exchange_withdraw_permission(
        ExchangeId::Okx,
        &json!({ "data": [{ "perm": "read_only,trade,withdraw" }] })
    ));
    assert!(detect_exchange_withdraw_permission(
        ExchangeId::Bybit,
        &json!({ "result": { "permissions": { "Wallet": ["AccountTransfer", "Withdraw"] } } })
    ));

    // 2. Withdraw-enabled account flag persists across metadata edits and is excluded from Live placement
    let cfg = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..Default::default()
    };
    let engine = ArbitrageEngine::new(cfg);
    let initial_unsafe = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "bn-unsafe-withdraw".into(),
            label: "Unsafe Key".into(),
            exchange: ExchangeId::Binance,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::ClassicSplit,
            vip_tier: "VIP0".into(),
            spot_maker_bps: Decimal::ZERO,
            spot_taker_bps: dec!(5),
            perp_maker_bps: Decimal::ZERO,
            perp_taker_bps: dec!(5),
            platform_token_fee_discount: false,
            max_orders_per_sec: 5,
            rest_weight_per_min: 600,
            raw_api_key: Some("UNSAFE_KEY_12345".into()),
            raw_api_secret: Some("UNSAFE_SEC_12345".into()),
            raw_passphrase: None,
            clear_credentials: false,
        })
        .unwrap();
    engine.account_registry.record_credential_verify_report(
        &initial_unsafe,
        Utc::now().timestamp_millis(),
        &arb_control_plane::execution::live::CredentialVerifyReport {
            exchange: initial_unsafe.exchange,
            environment: "mainnet".to_string(),
            outcome: arb_control_plane::execution::live::CredentialVerifyOutcome::Verified,
            authenticated: true,
            spot_ready: true,
            perp_ready: true,
            withdraw_enabled_warning: true,
            latency_ms: 10,
            balance_summary: String::new(),
            balances: std::collections::HashMap::new(),
            summary: "ok".to_string(),
            detail: String::new(),
            detected_fees: None,
        },
    );
    // Metadata update without rotating credentials must preserve withdraw_permission_warning = true
    let updated_acc = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "bn-unsafe-withdraw".into(),
            label: "Renamed Still Unsafe".into(),
            exchange: ExchangeId::Binance,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::ClassicSplit,
            vip_tier: "VIP1".into(),
            spot_maker_bps: Decimal::ZERO,
            spot_taker_bps: dec!(4),
            perp_maker_bps: Decimal::ZERO,
            perp_taker_bps: dec!(4),
            platform_token_fee_discount: false,
            max_orders_per_sec: 5,
            rest_weight_per_min: 600,
            raw_api_key: None,
            raw_api_secret: None,
            raw_passphrase: None,
            clear_credentials: false,
        })
        .unwrap();
    assert!(updated_acc.withdraw_permission_warning);

    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "live-withdraw-test".into(),
                name: "Live Guard Test".into(),
                archetype: StrategyArchetype::SpatialTakerTaker,
                stage: InstanceLifecycleStage::CanaryLive,
                enabled: true,
                symbols: vec!["BTC/USDT".into()],
                account_ids: vec!["bn-unsafe-withdraw".into()],
                ..Default::default()
            },
            None,
        )
        .unwrap();
    let sync = engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-zkw".into(),
                hostname: "sg".into(),
                region: "ap-southeast-1".into(),
                zone: "az1".into(),
                listen_addr: "127.0.0.1:9091".into(),
                worker_shards: 2,
                venue_latencies: vec![],
                tags: vec![],
                binary_version: "1.0.0".into(),
            },
            &engine,
        )
        .unwrap();
    assert!(
        sync.runtime_config
            .as_ref()
            .is_none_or(|rt| !rt.account_credentials.contains_key("bn-unsafe-withdraw")),
        "Account with withdraw_permission_warning == true must NEVER be placed or sent to workers in Live mode"
    );

    // 3. Hyperliquid L1 master private key physical isolation:
    //    AccountRegistry strictly rejects L1 master keys (trading accounts allow API Wallet Agent subkeys only),
    //    and unprovisioned Live HLP transfer fails closed without reading AccountRegistry secrets.
    let raw_pk = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    let signer = HyperliquidEip712Signer::from_private_key_hex(raw_pk).unwrap();
    let master_addr = signer.address_hex().to_string();
    assert!(is_hyperliquid_l1_master_private_key(&master_addr, raw_pk));
    let master_upsert_err = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "hl-l1-master".into(),
            label: "HL Master Key".into(),
            exchange: ExchangeId::Hyperliquid,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::UnifiedTradingAccount,
            vip_tier: "VIP0".into(),
            spot_maker_bps: Decimal::ZERO,
            spot_taker_bps: dec!(3.5),
            perp_maker_bps: Decimal::ZERO,
            perp_taker_bps: dec!(3.5),
            platform_token_fee_discount: false,
            max_orders_per_sec: 10,
            rest_weight_per_min: 1200,
            raw_api_key: Some(master_addr),
            raw_api_secret: Some(raw_pk.into()),
            raw_passphrase: None,
            clear_credentials: false,
        })
        .expect_err("AccountRegistry must physically block Hyperliquid L1 master private keys");
    assert!(
        master_upsert_err.to_string().contains("Zero-Withdrawal-Key")
            || master_upsert_err.to_string().contains("L1")
            || master_upsert_err.to_string().contains("TreasuryVaultMaster")
    );
    let hlp_err = engine
        .treasury
        .hlp_vault
        .execute_manual_transfer(
            HlpVaultTransferRequest {
                is_deposit: true,
                amount_usdc: dec!(100),
                confirm_four_day_lockup: true,
            },
            &engine.account_registry,
            &engine.portfolio,
            Utc::now().timestamp_millis(),
        )
        .await
        .expect_err("HLP Live mode must refuse transfer when isolated TreasuryVaultMaster slot is unprovisioned");
    assert!(
        hlp_err.to_string().contains("TreasuryVaultMaster")
            || hlp_err.to_string().contains("Zero-Withdrawal-Key")
            || hlp_err.to_string().contains("零提币")
            || hlp_err.to_string().contains("L1")
    );

    // 4. `sync_ok == false` preserves existing perp positions; unattributed `sync_ok == true` drift auto-pauses strategy
    let now = Utc::now().timestamp_millis();
    engine.store.update_book(make_test_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(150),
        dec!(150.2),
        dec!(100),
        now,
    ));
    let okx_clean_acc = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "okx-clean-01".into(),
            label: "OKX Clean".into(),
            exchange: ExchangeId::Okx,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::UnifiedTradingAccount,
            vip_tier: "VIP0".into(),
            spot_maker_bps: Decimal::ZERO,
            spot_taker_bps: dec!(5),
            perp_maker_bps: Decimal::ZERO,
            perp_taker_bps: dec!(5),
            platform_token_fee_discount: false,
            max_orders_per_sec: 10,
            rest_weight_per_min: 600,
            raw_api_key: Some("OKX_CLEAN_K".into()),
            raw_api_secret: Some("OKX_CLEAN_S".into()),
            raw_passphrase: Some("OKX_CLEAN_P".into()),
            clear_credentials: false,
        })
        .unwrap();
    engine.account_registry.record_credential_verify_report(
        &okx_clean_acc,
        now,
        &arb_control_plane::execution::live::CredentialVerifyReport {
            exchange: ExchangeId::Okx,
            environment: "mainnet".to_string(),
            outcome: arb_control_plane::execution::live::CredentialVerifyOutcome::Verified,
            authenticated: true,
            spot_ready: true,
            perp_ready: true,
            withdraw_enabled_warning: false,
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
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "okx-sol-live".into(),
                name: "OKX SOL Perp".into(),
                archetype: StrategyArchetype::PerpSpatialTaker,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                symbols: vec!["SOL/USDT".into()],
                account_ids: vec!["okx-clean-01".into()],
                ..Default::default()
            },
            None,
        )
        .unwrap();
    engine.portfolio.replace_exchange_perp_positions(
        ExchangeId::Okx,
        std::collections::HashMap::from([("SOL/USDT".into(), dec!(4.0))]),
    );
    // Failed pull (`sync_ok: false`) with empty positions MUST NOT wipe `4.0 SOL`!
    let _ = engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "reconciler-01".into(),
            reported_at_ms: now,
            active_account_ids: vec!["okx-clean-01".into()],
            settlement_scope: Default::default(),
            accounts: vec![ReconcilerAccountPullPayload {
                pull: AccountLedgerPullResult {
                    account_id: "okx-clean-01".into(),
                    exchange: ExchangeId::Okx,
                    synced_at_ms: now,
                    sync_ok: false,
                    error_message: Some("HTTP 502 Bad Gateway".into()),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    positions: vec![],
                    orders: vec![],
                    trades: vec![],
                },
                settlement: None,
                spot_balances: None,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                detected_fees: None,
            }],
            trigger_catalog_sync: false,
        })
        .await;
    assert_eq!(
        engine.portfolio.perp_position(ExchangeId::Okx, "SOL/USDT"),
        dec!(4.0),
        "Failed ledger sync must NEVER wipe existing portfolio perp positions"
    );

    // Authoritative pull (`sync_ok: true`) showing 10.0 SOL vs local 4.0 SOL ($900 drift > $50) MUST emit Critical alert & auto-pause!
    let _ = engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "reconciler-01".into(),
            reported_at_ms: now + 1000,
            active_account_ids: vec!["okx-clean-01".into()],
            settlement_scope: Default::default(),
            accounts: vec![ReconcilerAccountPullPayload {
                pull: AccountLedgerPullResult {
                    account_id: "okx-clean-01".into(),
                    exchange: ExchangeId::Okx,
                    synced_at_ms: now + 1000,
                    sync_ok: true,
                    error_message: None,
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    positions: vec![ExchangeSyncedPosition {
                        uid: "okx-clean-01:okx:SOL/USDT:LONG".into(),
                        account_id: "okx-clean-01".into(),
                        exchange: ExchangeId::Okx,
                        symbol: "SOL/USDT".into(),
                        instrument: InstrumentType::Perp,
                        direction: "LONG".into(),
                        quantity: dec!(10.0),
                        entry_price: dec!(150),
                        mark_price: dec!(150),
                        notional_usd: dec!(1500),
                        unrealized_pnl_usd: Decimal::ZERO,
                        cumulative_funding_usd: Decimal::ZERO,
                        leverage: dec!(3),
                        liquidation_price: None,
                        margin_mode: "cross".into(),
                        margin_used_usd: dec!(500),
                        updated_at_ms: now + 1000,
                    }],
                    orders: vec![],
                    trades: vec![],
                },
                settlement: None,
                spot_balances: None,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                detected_fees: None,
            }],
            trigger_catalog_sync: false,
        })
        .await;
    assert!(
        engine
            .rule_engine
            .get_instance("okx-sol-live")
            .unwrap()
            .pause_new_orders,
        "Unattributed authoritative ledger drift > $50 must auto-pause affected strategy instance"
    );
}

#[tokio::test]
async fn test_track4_fail_closed_sealing_presets_ws_views_cookie_auth_and_strict_rbac() {
    use arb_control_plane::rules::RuleAndInstanceEngine;
    use arb_control_plane::types::{
        LeasedAccountCredentials, NodeRiskQuota, WorkerNodeStatus, WorkerRuntimeConfigSync,
    };
    use arb_control_plane::web::ws_scope::{parse_ws_subscribe_view, view_data_keys};

    let cfg = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..Default::default()
    };
    let engine = ArbitrageEngine::new(cfg);

    // 1. Production readiness gates fail on default admin123 and default cluster secret
    assert!(engine.rbac.ensure_production_ready().is_err());
    assert!(engine.fleet.ensure_production_ready().is_err());

    // 2. Fail-closed credential sealing when node_id/reconciler_id is empty (never falls back to plaintext!)
    assert_eq!(
        engine.fleet.seal_secret_for_reconciler("", "TOP_SECRET_RAW"),
        ""
    );
    let mut rt = WorkerRuntimeConfigSync {
        binance_secret: Some("PLAINTEXT_BN_SEC".into()),
        ..Default::default()
    };
    rt.account_credentials.insert(
        "bn-1".into(),
        LeasedAccountCredentials::try_new_trading_only(
            "bn-1".into(),
            ExchangeId::Binance,
            false,
            "K".into(),
            "PLAINTEXT_SUB_SEC".into(),
            String::new(),
            0,
        )
        .expect("valid trading-only credential"),
    );
    let unsealed = WorkerCommandSyncResponse {
        ok: true,
        node_id: String::new(),
        status: WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 1,
        lease_expires_at_ms: 1000,
        lease_ttl_remaining_ms: 1000,
        drain_requested: false,
        risk_quota: NodeRiskQuota::default(),
        assigned_leases: vec![],
        pending_sim_scenarios: vec![],
        control_commands: vec![],
        runtime_config: Some(rt),
    };
    let sealed_fail_closed = engine.fleet.seal_sync_response_for_worker("", unsealed);
    assert!(
        sealed_fail_closed.runtime_config.is_none(),
        "Sealing failure must strip runtime_config completely rather than leaking plaintext api_secret"
    );

    // 3. `tpl-auto-graph-triangular` preset & all 9 `adm-*` ws_scope view keys
    let presets = RuleAndInstanceEngine::preset_templates();
    let tri_tpl = presets
        .iter()
        .find(|p| p.template_id == "tpl-auto-graph-triangular")
        .expect("tpl-auto-graph-triangular preset");
    assert_eq!(tri_tpl.archetype, StrategyArchetype::AutoGraphTriangular);
    assert_eq!(tri_tpl.default_stage, InstanceLifecycleStage::CanaryLive);
    assert_eq!(tri_tpl.default_notional_usd, dec!(250));
    assert_eq!(
        tri_tpl.default_symbols,
        vec!["BTC/USDT", "ETH/USDT", "ETH/BTC", "SOL/USDT", "SOL/BTC"]
    );

    for view_key in [
        "adm-overview",
        "adm-market",
        "adm-funding",
        "adm-positions",
        "adm-orders",
        "adm-users",
        "adm-config",
        "adm-fleet",
        "adm-treasury",
    ] {
        assert!(
            !view_data_keys(view_key).is_empty(),
            "ws_scope must provide non-empty slice keys for {view_key}"
        );
    }
    assert_eq!(
        parse_ws_subscribe_view(r#"{"op":"subscribe","view":"adm-fleet"}"#).as_deref(),
        Some("adm-fleet")
    );
    assert!(
        parse_ws_subscribe_view(r#"{"type":"subscribe_view","view":"adm-treasury"}"#).is_none(),
        "legacy subscribe_view shim must be rejected under clean-slate single-contract rule"
    );

    // 4. HttpOnly; SameSite=Strict cookie authentication fallback & strict RBAC separation of duties
    let _ = engine.rbac.upsert_user(
        "ro_duty".into(),
        "Risk Officer".into(),
        UserRole::RiskOfficer,
        Some("RiskDutyPass#2026".into()),
        true,
    );
    let _ = engine.rbac.upsert_user(
        "qo_duty".into(),
        "Quant Operator".into(),
        UserRole::QuantOperator,
        Some("QuantDutyPass#2026".into()),
        true,
    );
    let app = build_router(engine.clone());
    let ro_bearer = admin_2fa_bearer(&app, "ro_duty", "RiskDutyPass#2026").await;
    let qo_bearer = admin_2fa_bearer(&app, "qo_duty", "QuantDutyPass#2026").await;
    let ro_raw_tok = ro_bearer.strip_prefix("Bearer ").unwrap();

    // Authenticate using ONLY HttpOnly cookie (no Authorization header)
    let cookie_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/auth/me")
                .header("cookie", format!("arb_admin_session={ro_raw_tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cookie_ok.status(), StatusCode::OK);

    // RiskOfficer blocked from executing HLP treasury transfer (403 Forbidden)
    let ro_hlp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/treasury/hlp-vault/transfer")
                .header("authorization", &ro_bearer)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"is_deposit": true, "amount_usdc": "100", "confirm_four_day_lockup": true})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ro_hlp.status(), StatusCode::FORBIDDEN);

    // QuantOperator blocked from triggering fleet failover drill (403 Forbidden)
    let qo_drill = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/fleet/nodes/worker-1/failover-drill")
                .header("authorization", &qo_bearer)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(qo_drill.status(), StatusCode::FORBIDDEN);
}

/// 真实环境约束回归 6：VIP0 默认费率无任何隐藏折扣或负 maker 返佣，且全局默认深度层级严格为 `DepthTier::Bbo`、HFT 默认关闭。
#[test]
fn vip0_defaults_have_zero_hidden_discounts_or_l2_assumptions() {
    use arb_control_plane::rules::RuleAndInstanceEngine;
    use arb_state::subscription::{DepthTier, SubscriptionGovernorConfig};
    use arb_types::InstrumentType;

    let cfg = SystemConfig::default();
    assert!(!cfg.strategies.spatial.enabled, "spatial must be disabled by default under VIP0+BBO");
    assert!(
        !cfg.strategies.triangular.enabled,
        "triangular must be disabled by default under VIP0+BBO"
    );
    assert!(
        !cfg.strategies.dislocation.enabled,
        "dislocation must be disabled by default under VIP0+BBO"
    );
    assert!(cfg.strategies.funding.enabled, "funding carry should be enabled as starter direction");

    // 校验 6 所真实 VIP0 费率：零负费率/零隐含 VIP 折扣
    assert_eq!(
        cfg.exchanges
            .fee_bps(ExchangeId::Binance, InstrumentType::Spot, false),
        dec!(10.0)
    );
    assert_eq!(
        cfg.exchanges
            .fee_bps(ExchangeId::Binance, InstrumentType::Perp, false),
        dec!(5.0)
    );
    assert_eq!(
        cfg.exchanges
            .fee_bps(ExchangeId::Hyperliquid, InstrumentType::Perp, false),
        dec!(4.5)
    );
    assert_eq!(
        cfg.exchanges
            .fee_bps(ExchangeId::Hyperliquid, InstrumentType::Perp, true),
        dec!(1.5)
    );
    for ex in ExchangeId::ALL {
        for inst in [InstrumentType::Spot, InstrumentType::Perp] {
            assert!(
                cfg.exchanges.fee_bps(ex, inst, true) > Decimal::ZERO,
                "{ex:?} {inst:?} VIP0 maker fee must be strictly positive (no hidden rebate)"
            );
            assert!(
                cfg.exchanges.fee_bps(ex, inst, false) > Decimal::ZERO,
                "{ex:?} {inst:?} VIP0 taker fee must be strictly positive"
            );
        }
    }

    assert_eq!(
        SubscriptionGovernorConfig::default().default_depth_tier,
        DepthTier::Bbo,
        "SubscriptionGovernor default_depth_tier must be Bbo"
    );

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    for acc in engine.account_registry.list() {
        assert!(
            acc.vip_tier.starts_with("VIP0") || acc.vip_tier.starts_with("Base Tier"),
            "account {} must default to VIP0/Base Tier, got {}",
            acc.account_id,
            acc.vip_tier
        );
        assert!(
            !acc.platform_token_fee_discount,
            "account {} must NOT enable hidden platform_token_fee_discount",
            acc.account_id
        );
        assert!(
            acc.spot_maker_bps > Decimal::ZERO && acc.perp_maker_bps > Decimal::ZERO,
            "account {} must NOT assume zero/negative maker rebates",
            acc.account_id
        );
    }

    let carry_tpl = RuleAndInstanceEngine::preset_templates()
        .into_iter()
        .find(|p| p.archetype == StrategyArchetype::DerivativesFundingLifecycle)
        .expect("funding carry template");
    assert_eq!(carry_tpl.recommended_depth, DepthTier::Bbo);
}
