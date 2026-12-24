//! 第二轮独立对抗复审（R2-1 / R2-4 / R2-5）清零回归测试集：
//! 覆盖 `CurrentThread` 隔离 PG 执行器与 Write-Through CAS 失败零毒化、实盘现货/永续钱包现金同量纲对账与累计残差熔断、
//! `ExternalInFlightTransfer` 三阶段单调核销与到账当拍零误杀、六所 `Mainnet` 零提币 Default-Closed 与池耗尽零密钥泄漏、
//! K 线封条领域层解封硬拦截与 `QuantMlGbdt` 因果阻断、RCU 单调序号守卫 / `ws_scope` 视图契约 / 终身归档 PnL 跨重启守恒、
//! 以及 `DeskPublicReadModel` 四处残余穿透零泄漏。

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Barrier};

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use tower::ServiceExt;
use uuid::Uuid;

use arb_control_plane::accounts::{AccountEnvironment, AccountMarginMode, UpsertAccountPayload};
use arb_control_plane::config::{DatabaseConfig, DatabaseDriver, ExecutionMode, SystemConfig};
use arb_control_plane::engine::ArbitrageEngine;
use arb_control_plane::execution::exchange_ledger::{
    AccountLedgerPullResult, ReconcilerAccountPullPayload, ReconcilerReportRequest,
};
use arb_control_plane::execution::live::{CredentialVerifyOutcome, CredentialVerifyReport};
use arb_control_plane::fleet::AssignStrategyNodeRequest;
use arb_control_plane::persistence::ConfigManager;
use arb_control_plane::positions::{HedgedPosition, PositionStatus};
use arb_control_plane::rules::{
    BootstrapPublicPriorCostRequest, CapturedLiveWsDepthFrame, ExecuteValidationRunRequest,
    InstanceLifecycleStage, PauseNewOrdersCause, StrategyArchetype, StrategyInstance,
};
use arb_control_plane::security::totp::{generate_totp_code_for_step, TOTP_STEP_SECS};
use arb_control_plane::security::UserRole;
use arb_control_plane::types::{
    decode_wire_v3_typed, sign_cluster_request_v2, AlgorithmId, ClusterPrincipalRole,
    DetectedAccountFeeProfile, ExchangeId, ExchangeSyncedPosition, ExecutionReport, ExecutionRole,
    ExecutionStatus, FailoverAuditEvent, FeeRateOrigin, FeedSource, InstrumentType,
    KlineLiveAdmissionSeal, LegExecutionMicrostructure, LegExecutionResult, NodeRiskQuota,
    OrderBookSnapshot, OrderDeliveryCertainty, OrderType, PlacementPolicy, PriceLevel, Side,
    StrategyKind, VenueLatencyProbe, WorkerControlCommand, WorkerHeartbeatRequest, WorkerNodeInfo,
    WorkerNodeStatus, WorkerRegisterRequest, WorkerTelemetryPushRequest, WIRE_V3_MAGIC,
};
use arb_control_plane::web::build_router;
use arb_control_plane::web::ws_scope::{
    view_data_keys, ScopedSnapshotFrameCache, WsScopedCursor,
};

fn make_book(
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
    bid: Decimal,
    ask: Decimal,
    ts_ms: i64,
) -> OrderBookSnapshot {
    OrderBookSnapshot {
        exchange,
        symbol: symbol.to_string(),
        instrument,
        bids: vec![PriceLevel {
            price: bid,
            quantity: dec!(50),
        }],
        asks: vec![PriceLevel {
            price: ask,
            quantity: dec!(50),
        }],
        sequence: 1,
        timestamp_ms: ts_ms,
        source: FeedSource::LiveWs,
    }
}

fn build_live_ws_pair(
    seq: u64,
    ts_ms: i64,
    symbol: &str,
    buy_bid: Decimal,
    buy_ask: Decimal,
    sell_bid: Decimal,
    sell_ask: Decimal,
) -> (CapturedLiveWsDepthFrame, CapturedLiveWsDepthFrame) {
    let mk_frame = |exchange: ExchangeId, channel: &str, bid0: Decimal, ask0: Decimal| {
        let bids = vec![
            arb_types::PriceLevel::new(bid0, dec!(100.0)),
            arb_types::PriceLevel::new(bid0 - dec!(0.01), dec!(100.0)),
            arb_types::PriceLevel::new(bid0 - dec!(0.02), dec!(100.0)),
            arb_types::PriceLevel::new(bid0 - dec!(0.04), dec!(100.0)),
            arb_types::PriceLevel::new(bid0 - dec!(0.07), dec!(100.0)),
        ];
        let asks = vec![
            arb_types::PriceLevel::new(ask0, dec!(100.0)),
            arb_types::PriceLevel::new(ask0 + dec!(0.01), dec!(100.0)),
            arb_types::PriceLevel::new(ask0 + dec!(0.02), dec!(100.0)),
            arb_types::PriceLevel::new(ask0 + dec!(0.04), dec!(100.0)),
            arb_types::PriceLevel::new(ask0 + dec!(0.07), dec!(100.0)),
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
            json!({
                "arg": { "channel": channel, "instId": symbol.replace('/', "-") },
                "data": [{
                    "bids": wire_bids,
                    "asks": wire_asks,
                    "seqId": seq,
                    "ts": ts_ms.to_string(),
                }]
            })
        } else {
            json!({
                "lastUpdateId": seq,
                "bids": wire_bids,
                "asks": wire_asks,
            })
        };
        let snapshot = OrderBookSnapshot {
            exchange,
            symbol: symbol.to_string(),
            instrument: InstrumentType::Spot,
            bids,
            asks,
            timestamp_ms: ts_ms,
            sequence: seq,
            source: FeedSource::LiveWs,
        };
        CapturedLiveWsDepthFrame {
            snapshot,
            ws_channel: channel.to_string(),
            recv_ts_us: ts_ms * 1_000 + 850,
            raw_ws_payload: serde_json::to_vec(&wire_json).unwrap(),
        }
    };
    (
        mk_frame(ExchangeId::Okx, "books5", buy_bid, buy_ask),
        mk_frame(ExchangeId::Binance, "depth5@100ms", sell_bid, sell_ask),
    )
}

fn mark_verified_zero_withdraw(
    engine: &ArbitrageEngine,
    acc: &arb_control_plane::accounts::ExchangeAccount,
    withdraw_warn: bool,
) {
    engine.account_registry.record_credential_verify_report(
        acc,
        Utc::now().timestamp_millis(),
        &CredentialVerifyReport {
            exchange: acc.exchange,
            environment: "mainnet".to_string(),
            outcome: CredentialVerifyOutcome::Verified,
            authenticated: true,
            spot_ready: true,
            perp_ready: true,
            withdraw_enabled_warning: withdraw_warn,
            latency_ms: 2,
            balance_summary: String::new(),
            balances: HashMap::new(),
            summary: "verified".to_string(),
            detail: String::new(),
            detected_fees: None,
        },
    );
    engine.sync_registry_credentials_to_vault();
}

async fn login_superadmin_bearer(app: &axum::Router, engine: &ArbitrageEngine) -> String {
    let _ = engine.rbac.upsert_user(
        "r2_admin".into(),
        "R2 SuperAdmin".into(),
        UserRole::SuperAdmin,
        Some("StrongR2Pass#2026".into()),
        true,
    );
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/login")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "username": "r2_admin", "password": "StrongR2Pass#2026" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(res.into_body(), 65536).await.unwrap()).unwrap();
    if body["totp_required"].as_bool() == Some(true) {
        let step = Utc::now().timestamp().div_euclid(TOTP_STEP_SECS);
        let otp = generate_totp_code_for_step(body["secret_base32"].as_str().unwrap(), step)
            .expect("totp");
        let vres = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/auth/totp/verify")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "challenge_token": body["challenge_token"],
                            "totp_code": otp
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(vres.status(), StatusCode::OK);
        let vbody: Value =
            serde_json::from_slice(&to_bytes(vres.into_body(), 65536).await.unwrap()).unwrap();
        format!("Bearer {}", vbody["session"]["token"].as_str().unwrap())
    } else {
        format!("Bearer {}", body["session"]["token"].as_str().unwrap())
    }
}

/// 场景 1：默认 `#[tokio::test]`（`CurrentThread` Runtime）下 `arb-pg-authority-rt` 隔离线程同步桥接零 Panic，
/// 且 Write-Through 持久层报错时内存状态与版本号纹丝不动，常规实盘成交不每笔递增治理 CAS `version`。
#[tokio::test]
async fn r2_current_thread_pg_bridge_zero_panic_and_write_through_cas_rollback() {
    // 1. 在默认 CurrentThread Tokio Runtime 内直接调用同步 PG 连接入口（指向不可达端口，无降级）：
    //    必须经独立 OS 线程 `arb-pg-authority-rt` 安全返回 `Err`，100% 零 `Cannot start a runtime from within a runtime` Panic！
    let unreachable_pg = DatabaseConfig {
        driver: DatabaseDriver::Postgres,
        url: "postgres://127.0.0.1:1/defaultdb".to_string(),
        max_connections: 2,
        min_connections: 1,
        connect_timeout_ms: 150,
        fallback_to_sqlite: false,
    };
    let pg_err =
        arb_control_plane::persistence::RelationalStore::open_from_config(&unreachable_pg, None);
    assert!(
        pg_err.is_err(),
        "Unreachable PG on CurrentThread runtime must return clean Err without panicking"
    );

    // 2. Write-Through 故障注入：持久层写入失败时内存状态与版本号严禁提前推进
    let dir = std::env::temp_dir().join(format!("arb_r2_wt_{}", Uuid::new_v4()));
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.seed_demo_data = false;
    let engine = ArbitrageEngine::try_new_with_persistence(
        ConfigManager::new_in_memory(cfg),
        Some(&dir),
    )
    .expect("open redb engine");
    let now_ms = Utc::now().timestamp_millis();

    let acc = engine
        .account_registry
        .upsert_cas(
            UpsertAccountPayload {
                account_id: "bn-wt-01".into(),
                label: "WT Test".into(),
                exchange: ExchangeId::Binance,
                enabled: true,
                environment: AccountEnvironment::Mainnet,
                margin_mode: AccountMarginMode::ClassicSplit,
                vip_tier: "VIP0".into(),
                spot_maker_bps: dec!(10),
                spot_taker_bps: dec!(10),
                perp_maker_bps: dec!(2),
                perp_taker_bps: dec!(5),
                platform_token_fee_discount: false,
                max_orders_per_sec: 10,
                rest_weight_per_min: 1200,
                raw_api_key: Some("WT_KEY_111111".into()),
                raw_api_secret: Some("WT_SEC_222222".into()),
                raw_passphrase: None,
                clear_credentials: false,
            },
            None,
        )
        .unwrap();
    let v_before = acc.version;

    // 注入持久层写失败：record_credential_verify_report 与 apply_detected_fees_at 均不得污染内存
    engine.db.inject_governance_write_failures(1);
    mark_verified_zero_withdraw(&engine, &acc, false);
    let after_failed_verify = engine.account_registry.get("bn-wt-01").unwrap();
    assert_eq!(after_failed_verify.version, v_before);
    assert!(
        after_failed_verify.withdraw_permission_warning
            && after_failed_verify.last_verify_outcome.is_none(),
        "Failed persist on record_credential_verify_report MUST NOT flip in-memory Default-Closed flag"
    );

    engine.db.inject_governance_write_failures(1);
    assert!(
        !engine.account_registry.apply_detected_fees_at(
            "bn-wt-01",
            &DetectedAccountFeeProfile {
                vip_tier: Some("VIP3".into()),
                spot_maker_bps: Some(dec!(4)),
                spot_taker_bps: Some(dec!(6)),
                perp_maker_bps: Some(dec!(1)),
                perp_taker_bps: Some(dec!(3)),
                max_orders_per_sec: Some(20),
                rest_weight_per_min: Some(1200),
                source: "exchange_api".into(),
                spot_fee_origin: FeeRateOrigin::ExchangeApi,
                perp_fee_origin: FeeRateOrigin::ExchangeApi,
                platform_token_fee_discount: Some(true),
                symbol_overrides: vec![],
            },
            now_ms,
        ),
        "apply_detected_fees_at must return false and preserve memory when DB write fails"
    );
    assert_eq!(
        engine.account_registry.get("bn-wt-01").unwrap().spot_taker_bps,
        dec!(10)
    );

    // 恢复写库后：治理实例创建与常规成交仅更新运行投影，绝不每笔成交递增治理 CAS `version`
    let inst = engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "wt-fill-proj".into(),
                name: "Fill Projection No-Bump".into(),
                archetype: StrategyArchetype::SpatialTakerTaker,
                stage: InstanceLifecycleStage::CanaryLive,
                enabled: true,
                account_ids: vec!["bn-wt-01".into()],
                symbols: vec!["BTC/USDT".into()],
                max_consecutive_losing_trades: 0,
                ..Default::default()
            },
            None,
        )
        .unwrap();
    let gov_ver = inst.version;
    let eid = Uuid::new_v4();
    let fill = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: eid,
        execution_instance_id: Some("wt-fill-proj".into()),
        opportunity_id: eid,
        round_trip_id: eid,
        execution_role: ExecutionRole::Atomic,
        cost_model_version: None,
        strategy: StrategyKind::Spatial,
        summary: "routine fill".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(100),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(0.45),
        total_fees_usd: dec!(0.05),
        leg_results: vec![LegExecutionResult {
            leg_index: 0,
            client_order_id: "cid-wt-fill".into(),
            account_id: Some("bn-wt-01".into()),
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Spot,
            side: Side::Buy,
            requested_qty: dec!(0.002),
            filled_qty: dec!(0.002),
            avg_fill_price: dec!(50000),
            fee_usd: dec!(0.05),
            authoritative_fee_usd: Some(dec!(0.05)),
            fee_in_base_qty: Decimal::ZERO,
            quote_to_usd_fx: Some(Decimal::ONE),
            success: true,
            is_rollback: false,
            certainty: OrderDeliveryCertainty::Confirmed,
            exchange_order_id: Some("ord-wt-1".into()),
            error: None,
            latency_us: 80,
            execution_microstructure: None,
        }],
        rollback_results: vec![],
        total_latency_us: 80,
        timestamp_ms: now_ms,
        notes: String::new(),
    };
    engine
        .rule_engine
        .record_instance_execution("wt-fill-proj", &fill, true);
    let inst_after_fill = engine.rule_engine.get_instance("wt-fill-proj").unwrap();
    assert_eq!(inst_after_fill.trades_count, 1);
    assert_eq!(
        inst_after_fill.version, gov_ver,
        "Routine fills must NOT bump governance CAS version on every execution"
    );

    // freeze_instances_on_reconciliation_break 遇写库失败时绝不半改内存
    engine.db.inject_governance_write_failures(1);
    engine.rule_engine.freeze_instances_on_reconciliation_break(
        &["wt-fill-proj".to_string()],
        "simulated db failure during freeze",
    );
    assert!(
        !engine
            .rule_engine
            .get_instance("wt-fill-proj")
            .unwrap()
            .pause_new_orders,
        "Failed persist on freeze_instances_on_reconciliation_break MUST leave memory untouched"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// 场景 2：实盘永续开仓仅扣已实现手续费（不扣冻结保证金、不受 `uPnL` 波动误杀），
/// 滚动 24h 累计未解释残差超 `$10` 触发熔断并精准向动态抢占账户所在节点发送 `UnwindPositions`，
/// 以及 `ExternalInFlightTransfer` 三阶段单调核销、首轮水合零双倍 NAV 与到账当拍零误熔断。
#[tokio::test]
async fn r2_live_perp_wallet_cash_reconciliation_cumulative_drift_and_inflight_transfer_arrival() {
    let mut cfg = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..SystemConfig::default()
    };
    cfg.seed_demo_data = false;
    let engine = ArbitrageEngine::new(cfg);
    let now_ms = Utc::now().timestamp_millis();

    for ex in [ExchangeId::Binance, ExchangeId::Okx] {
        engine.store.update_book(make_book(
            ex,
            "ETH/USDT",
            InstrumentType::Spot,
            dec!(3000),
            dec!(3000.5),
            now_ms,
        ));
        engine.store.update_book(make_book(
            ex,
            "ETH/USDT",
            InstrumentType::Perp,
            dec!(3000),
            dec!(3000.5),
            now_ms,
        ));
    }

    let bn_acc = engine
        .account_registry
        .upsert_cas(
            UpsertAccountPayload {
                account_id: "bn-perp-live".into(),
                label: "Binance Split Margin".into(),
                exchange: ExchangeId::Binance,
                enabled: true,
                environment: AccountEnvironment::Mainnet,
                margin_mode: AccountMarginMode::ClassicSplit,
                vip_tier: "VIP1".into(),
                spot_maker_bps: dec!(2),
                spot_taker_bps: dec!(4),
                perp_maker_bps: dec!(1),
                perp_taker_bps: dec!(4),
                platform_token_fee_discount: true,
                max_orders_per_sec: 15,
                rest_weight_per_min: 1200,
                raw_api_key: Some("BN_PERP_KEY_01".into()),
                raw_api_secret: Some("BN_PERP_SEC_01".into()),
                raw_passphrase: None,
                clear_credentials: false,
            },
            None,
        )
        .unwrap();
    let okx_acc = engine
        .account_registry
        .upsert_cas(
            UpsertAccountPayload {
                account_id: "okx-dest-live".into(),
                label: "OKX Dest".into(),
                exchange: ExchangeId::Okx,
                enabled: true,
                environment: AccountEnvironment::Mainnet,
                margin_mode: AccountMarginMode::UnifiedTradingAccount,
                vip_tier: "VIP1".into(),
                spot_maker_bps: dec!(2),
                spot_taker_bps: dec!(4),
                perp_maker_bps: dec!(1),
                perp_taker_bps: dec!(4),
                platform_token_fee_discount: false,
                max_orders_per_sec: 15,
                rest_weight_per_min: 1200,
                raw_api_key: Some("OKX_DEST_KEY_01".into()),
                raw_api_secret: Some("OKX_DEST_SEC_01".into()),
                raw_passphrase: Some("OkxPass#1".into()),
                clear_credentials: false,
            },
            None,
        )
        .unwrap();
    mark_verified_zero_withdraw(&engine, &bn_acc, false);
    mark_verified_zero_withdraw(&engine, &okx_acc, false);

    // 部署实盘永续策略并注册节点 worker-tyo-perp 持有租约
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "perp-live-eth".into(),
                name: "Live ETH Perp".into(),
                archetype: StrategyArchetype::PerpSpatialTaker,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                target_leverage: dec!(3),
                symbols: vec!["ETH/USDT".into()],
                account_ids: vec!["bn-perp-live".into()],
                ..Default::default()
            },
            None,
        )
        .unwrap();
    let _ = engine.reconcile_subscriptions();
    let reg_tyo = engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-tyo-perp".into(),
                hostname: "tyo-01".into(),
                region: "ap-northeast-1".into(),
                zone: "az1".into(),
                listen_addr: "10.0.2.10:9091".into(),
                worker_shards: 4,
                venue_latencies: vec![VenueLatencyProbe {
                    exchange: ExchangeId::Binance,
                    rtt_ms: 2,
                }],
                tags: vec!["perp-leverage-v1".into()],
                binary_version: "1.0.0".into(),
            },
            &engine,
        )
        .unwrap();

    // 首轮水合 bn-perp-live：现货 $5,000 USDT，合约钱包现金 $5,000 USDT（零仓位）
    let _ = engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "rec-01".into(),
            reported_at_ms: now_ms,
            active_account_ids: vec!["bn-perp-live".into()],
            settlement_scope: Default::default(),
            trigger_catalog_sync: false,
            accounts: vec![ReconcilerAccountPullPayload {
                pull: AccountLedgerPullResult {
                    account_id: "bn-perp-live".into(),
                    exchange: ExchangeId::Binance,
                    synced_at_ms: now_ms,
                    sync_ok: true,
                    error_message: None,
                    perp_wallet_balance_usd: Some(dec!(5000)),
                    perp_equity_usd: Some(dec!(5000)),
                    perp_initial_margin_usd: None,
                    positions: vec![],
                    orders: vec![],
                    trades: vec![],
                },
                spot_balances: Some(HashMap::from([("USDT".into(), dec!(5000))])),
                perp_wallet_balance_usd: Some(dec!(5000)),
                perp_equity_usd: Some(dec!(5000)),
                perp_initial_margin_usd: None,
                settlement: None,
                detected_fees: None,
            }],
        })
        .await;
    assert_eq!(
        engine
            .treasury
            .snapshot(&engine.portfolio, &engine.store)
            .wallet_equity_usd,
        dec!(10000),
        "Split-margin account total equity must equal Spot ($5,000) + Perp ($5,000) = $10,000"
    );

    // Worker 上报一笔永续开空 1.0 ETH @ $3,000（3x 杠杆冻结保证金 $1,000，已实现手续费 $1.20）
    let open_id = Uuid::new_v4();
    let perp_open_rep = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: open_id,
        execution_instance_id: Some("perp-live-eth".into()),
        opportunity_id: open_id,
        round_trip_id: open_id,
        execution_role: ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::Spatial,
        summary: "Short 1 ETH Perp".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(3000),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(-1.20),
        total_fees_usd: dec!(1.20),
        leg_results: vec![LegExecutionResult {
            leg_index: 0,
            client_order_id: "cid-perp-open-1".into(),
            account_id: Some("bn-perp-live".into()),
            exchange: ExchangeId::Binance,
            symbol: "ETH/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Sell,
            requested_qty: Decimal::ONE,
            filled_qty: Decimal::ONE,
            avg_fill_price: dec!(3000),
            fee_usd: dec!(1.20),
            authoritative_fee_usd: Some(dec!(1.20)),
            fee_in_base_qty: Decimal::ZERO,
            quote_to_usd_fx: Some(Decimal::ONE),
            success: true,
            is_rollback: false,
            certainty: OrderDeliveryCertainty::Confirmed,
            exchange_order_id: Some("bn-p-1".into()),
            error: None,
            latency_us: 120,
            execution_microstructure: None,
        }],
        rollback_results: vec![],
        total_latency_us: 120,
        timestamp_ms: now_ms + 500,
        notes: String::new(),
    };
    let _ = engine
        .fleet
        .ingest_worker_telemetry(
            WorkerTelemetryPushRequest {
                node_id: "worker-tyo-perp".into(),
                node_lease_epoch: reg_tyo.node_lease_epoch,
                opportunities: vec![],
                executions: vec![perp_open_rep],
                realized_pnl_usd: dec!(-1.20),
                current_exposure_usd: dec!(3000),
                processed_ticks_total: 10,
                active_ws_streams: 2,
                command_acks: vec![],
            },
            &engine,
        );

    // Reconciler 上报：现货仍为 $5,000，合约钱包现金仅扣手续费为 $4,998.80，
    // 但市场暴涨至 $3,250 导致 `perp_equity_usd` 带 -$250 浮亏跌至 $4,748.80！
    // 同量纲对账必须 0 漂移、0 误熔断！
    let _ = engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "rec-01".into(),
            reported_at_ms: now_ms + 1_000,
            active_account_ids: vec!["bn-perp-live".into()],
            settlement_scope: Default::default(),
            trigger_catalog_sync: false,
            accounts: vec![ReconcilerAccountPullPayload {
                pull: AccountLedgerPullResult {
                    account_id: "bn-perp-live".into(),
                    exchange: ExchangeId::Binance,
                    synced_at_ms: now_ms + 1_000,
                    sync_ok: true,
                    error_message: None,
                    perp_wallet_balance_usd: Some(dec!(4998.80)),
                    perp_equity_usd: Some(dec!(4748.80)),
                    perp_initial_margin_usd: None,
                    positions: vec![ExchangeSyncedPosition {
                        uid: "bn-perp-live:binance:ETH/USDT:SHORT".into(),
                        account_id: "bn-perp-live".into(),
                        exchange: ExchangeId::Binance,
                        symbol: "ETH/USDT".into(),
                        instrument: InstrumentType::Perp,
                        direction: "SHORT".into(),
                        quantity: Decimal::ONE,
                        entry_price: dec!(3000),
                        mark_price: dec!(3250),
                        notional_usd: dec!(3250),
                        unrealized_pnl_usd: dec!(-250),
                        cumulative_funding_usd: Decimal::ZERO,
                        leverage: dec!(3),
                        liquidation_price: Some(dec!(6500)),
                        margin_mode: "cross".into(),
                        margin_used_usd: dec!(1083.33),
                        updated_at_ms: now_ms + 1_000,
                    }],
                    orders: vec![],
                    trades: vec![],
                },
                spot_balances: Some(HashMap::from([("USDT".into(), dec!(5000))])),
                perp_wallet_balance_usd: Some(dec!(4998.80)),
                perp_equity_usd: Some(dec!(4748.80)),
                perp_initial_margin_usd: None,
                settlement: None,
                detected_fees: None,
            }],
        })
        .await;
    let recon_after_perp = engine
        .treasury
        .snapshot(&engine.portfolio, &engine.store)
        .last_reconciliation;
    assert_eq!(
        recon_after_perp.status, "RECONCILED_OK",
        "Perp open margin & -$250 uPnL swing MUST NEVER cause false reconciliation drift, got: {}",
        recon_after_perp.status
    );
    assert!(
        !engine
            .rule_engine
            .get_instance("perp-live-eth")
            .unwrap()
            .pause_new_orders
    );

    // Worker 上报永续平空 1.0 ETH @ $2,980（保留开仓均价 $3,000 -> 已实现价差盈亏 +$20.00，扣手续费 $1.19 -> 钱包现金 $4,998.80 + $18.81 = $5,017.61）
    let close_id = Uuid::new_v4();
    let perp_close_rep = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: close_id,
        execution_instance_id: Some("perp-live-eth".into()),
        opportunity_id: open_id,
        round_trip_id: open_id,
        execution_role: ExecutionRole::Exit,
        cost_model_version: None,
        strategy: StrategyKind::Spatial,
        summary: "Close Short 1 ETH Perp".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(2980),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(18.81),
        total_fees_usd: dec!(1.19),
        leg_results: vec![LegExecutionResult {
            leg_index: 0,
            client_order_id: "cid-perp-close-1".into(),
            account_id: Some("bn-perp-live".into()),
            exchange: ExchangeId::Binance,
            symbol: "ETH/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            requested_qty: Decimal::ONE,
            filled_qty: Decimal::ONE,
            avg_fill_price: dec!(2980),
            fee_usd: dec!(1.19),
            authoritative_fee_usd: Some(dec!(1.19)),
            fee_in_base_qty: Decimal::ZERO,
            quote_to_usd_fx: Some(Decimal::ONE),
            success: true,
            is_rollback: false,
            certainty: OrderDeliveryCertainty::Confirmed,
            exchange_order_id: Some("bn-p-2".into()),
            error: None,
            latency_us: 110,
            execution_microstructure: None,
        }],
        rollback_results: vec![],
        total_latency_us: 110,
        timestamp_ms: now_ms + 1_500,
        notes: String::new(),
    };
    let _ = engine
        .fleet
        .ingest_worker_telemetry(
            WorkerTelemetryPushRequest {
                node_id: "worker-tyo-perp".into(),
                node_lease_epoch: reg_tyo.node_lease_epoch,
                opportunities: vec![],
                executions: vec![perp_close_rep],
                realized_pnl_usd: dec!(17.61),
                current_exposure_usd: Decimal::ZERO,
                processed_ticks_total: 20,
                active_ws_streams: 2,
                command_acks: vec![],
            },
            &engine,
        );

    // 验证 ExternalInFlightTransfer：登记 Binance -> OKX $2,000 USDT（此时 OKX 尚未完成首轮水合）
    let ext_tx = engine
        .treasury
        .register_external_inflight_transfer(
            &engine.portfolio,
            &engine.catalog,
            &engine.store,
            ExchangeId::Binance,
            ExchangeId::Okx,
            "USDT",
            dec!(2000),
            Some("Arbitrum".into()),
            now_ms + 2_000,
        )
        .expect("register external inflight transfer");
    assert_eq!(ext_tx.amount, dec!(2000));

    // (a) OKX 首轮水合底仓 $1,000 USDT（源所 Binance 仍为 $5,000 尚未扣款）：
    //     受保护 NAV 绝不可双倍加计 $2,000！
    let _ = engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "rec-01".into(),
            reported_at_ms: now_ms + 3_000,
            active_account_ids: vec!["bn-perp-live".into(), "okx-dest-live".into()],
            settlement_scope: Default::default(),
            trigger_catalog_sync: false,
            accounts: vec![
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "bn-perp-live".into(),
                        exchange: ExchangeId::Binance,
                        synced_at_ms: now_ms + 3_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: Some(dec!(5017.61)),
                        perp_equity_usd: Some(dec!(5017.61)),
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    spot_balances: Some(HashMap::from([("USDT".into(), dec!(5000))])),
                    perp_wallet_balance_usd: Some(dec!(5017.61)),
                    perp_equity_usd: Some(dec!(5017.61)),
                    perp_initial_margin_usd: None,
                    settlement: None,
                    detected_fees: None,
                },
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "okx-dest-live".into(),
                        exchange: ExchangeId::Okx,
                        synced_at_ms: now_ms + 3_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: Some(dec!(1000)),
                        perp_equity_usd: Some(dec!(1000)),
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    spot_balances: Some(HashMap::from([("USDT".into(), dec!(1000))])),
                    perp_wallet_balance_usd: Some(dec!(1000)),
                    perp_equity_usd: Some(dec!(1000)),
                    perp_initial_margin_usd: None,
                    settlement: None,
                    detected_fees: None,
                },
            ],
        })
        .await;
    let t_snap_before_deduct = engine.treasury.snapshot(&engine.portfolio, &engine.store);
    assert_eq!(
        t_snap_before_deduct.in_flight_usd,
        Decimal::ZERO,
        "Before source deduction, in_flight_usd must be $0 so Protected NAV is NEVER double-counted"
    );

    // (b) 源所 Binance 扣款 -$2,000 ($5,000 -> $3,000)：推进至 SourceDeducted，零误杀，in_flight_usd = $2,000
    let _ = engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "rec-01".into(),
            reported_at_ms: now_ms + 4_000,
            active_account_ids: vec!["bn-perp-live".into(), "okx-dest-live".into()],
            settlement_scope: Default::default(),
            trigger_catalog_sync: false,
            accounts: vec![
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "bn-perp-live".into(),
                        exchange: ExchangeId::Binance,
                        synced_at_ms: now_ms + 4_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: Some(dec!(5017.61)),
                        perp_equity_usd: Some(dec!(5017.61)),
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    spot_balances: Some(HashMap::from([("USDT".into(), dec!(3000))])),
                    perp_wallet_balance_usd: Some(dec!(5017.61)),
                    perp_equity_usd: Some(dec!(5017.61)),
                    perp_initial_margin_usd: None,
                    settlement: None,
                    detected_fees: None,
                },
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "okx-dest-live".into(),
                        exchange: ExchangeId::Okx,
                        synced_at_ms: now_ms + 4_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: Some(dec!(1000)),
                        perp_equity_usd: Some(dec!(1000)),
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    spot_balances: Some(HashMap::from([("USDT".into(), dec!(1000))])),
                    perp_wallet_balance_usd: Some(dec!(1000)),
                    perp_equity_usd: Some(dec!(1000)),
                    perp_initial_margin_usd: None,
                    settlement: None,
                    detected_fees: None,
                },
            ],
        })
        .await;
    let snap_src_deduct = engine.treasury.snapshot(&engine.portfolio, &engine.store);
    assert_eq!(snap_src_deduct.last_reconciliation.status, "RECONCILED_OK");
    assert_eq!(snap_src_deduct.in_flight_usd, ext_tx.net_arrival_amount);

    // (c) 目标所 OKX 到账 +$2,000 ($1,000 -> $3,000)：当拍必须豁免正向增量（零误熔断）并在对账完成后核销为 Credited！
    let _ = engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "rec-01".into(),
            reported_at_ms: now_ms + 5_000,
            active_account_ids: vec!["bn-perp-live".into(), "okx-dest-live".into()],
            settlement_scope: Default::default(),
            trigger_catalog_sync: false,
            accounts: vec![
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "bn-perp-live".into(),
                        exchange: ExchangeId::Binance,
                        synced_at_ms: now_ms + 5_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: Some(dec!(5017.61)),
                        perp_equity_usd: Some(dec!(5017.61)),
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    spot_balances: Some(HashMap::from([("USDT".into(), dec!(3000))])),
                    perp_wallet_balance_usd: Some(dec!(5017.61)),
                    perp_equity_usd: Some(dec!(5017.61)),
                    perp_initial_margin_usd: None,
                    settlement: None,
                    detected_fees: None,
                },
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "okx-dest-live".into(),
                        exchange: ExchangeId::Okx,
                        synced_at_ms: now_ms + 5_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: Some(dec!(3000)),
                        perp_equity_usd: Some(dec!(3000)),
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    spot_balances: Some(HashMap::from([("USDT".into(), dec!(3000))])),
                    perp_wallet_balance_usd: Some(dec!(3000)),
                    perp_equity_usd: Some(dec!(3000)),
                    perp_initial_margin_usd: None,
                    settlement: None,
                    detected_fees: None,
                },
            ],
        })
        .await;
    let snap_dest_credit = engine.treasury.snapshot(&engine.portfolio, &engine.store);
    assert_eq!(
        snap_dest_credit.last_reconciliation.status, "RECONCILED_OK",
        "Destination arrival tick of ExternalInFlightTransfer MUST NEVER trigger false drift freeze, got: {}",
        snap_dest_credit.last_reconciliation.status
    );
    assert_eq!(snap_dest_credit.in_flight_usd, Decimal::ZERO);

    // (d) 慢速未解释残差累计追踪：连续 3 拍每拍 -$4.00（单拍 < $10 硬阈值，第 3 拍累计 -$12.00 > $10）
    //     必须触发 ReconciliationDriftFreeze，且在 reconcile_subscriptions 之前精准向 `worker-tyo-perp` 入队 UnwindPositions！
    for (tick_idx, drifted_perp_cash, should_freeze) in [
        (1i64, dec!(5013.61), false),
        (2i64, dec!(5009.61), false),
        (3i64, dec!(5005.61), true),
    ] {
        let _ = engine
            .ingest_reconciler_report(ReconcilerReportRequest {
                reconciler_id: "rec-01".into(),
                reported_at_ms: now_ms + 5_000 + tick_idx * 1_000,
                active_account_ids: vec!["bn-perp-live".into()],
                settlement_scope: Default::default(),
                trigger_catalog_sync: false,
                accounts: vec![ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "bn-perp-live".into(),
                        exchange: ExchangeId::Binance,
                        synced_at_ms: now_ms + 5_000 + tick_idx * 1_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: Some(drifted_perp_cash),
                        perp_equity_usd: Some(drifted_perp_cash),
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    spot_balances: Some(HashMap::from([("USDT".into(), dec!(3000))])),
                    perp_wallet_balance_usd: Some(drifted_perp_cash),
                    perp_equity_usd: Some(drifted_perp_cash),
                    perp_initial_margin_usd: None,
                    settlement: None,
                    detected_fees: None,
                }],
            })
            .await;
        let inst_now = engine.rule_engine.get_instance("perp-live-eth").unwrap();
        let cur_status = engine
            .treasury
            .snapshot(&engine.portfolio, &engine.store)
            .last_reconciliation
            .status;
        assert_eq!(
            inst_now.pause_new_orders, should_freeze,
            "Tick {tick_idx} cumulative unexplained drift check mismatch (status={cur_status})"
        );
    }
    let frozen_inst = engine.rule_engine.get_instance("perp-live-eth").unwrap();
    assert_eq!(
        frozen_inst.pause_new_orders_cause,
        Some(PauseNewOrdersCause::ReconciliationDriftFreeze)
    );
    let push_tyo = engine
        .fleet
        .build_push_sync_for_worker("worker-tyo-perp", &engine)
        .unwrap();
    assert!(
        push_tyo.control_commands.iter().any(|c| matches!(
            c,
            WorkerControlCommand::UnwindPositions {
                instance_id: Some(ref iid),
                ..
            } if iid == "perp-live-eth"
        )),
        "UnwindPositions MUST be routed directly to worker-tyo-perp before reconcile_subscriptions clears active assignment"
    );
}

/// 场景 3：六所 `Mainnet` 账户零提币 Default-Closed（含 `primary_for_exchange` `.or_else` 回退、`TransportUnreachable` / `AuthRejected` 闭合、
/// Hyperliquid 非法主地址/L1 私钥硬拦截），以及纯现货池耗尽 + `pause_new_orders == true` 时零密钥泄漏与活跃敞口粘性锁定。
#[test]
fn r2_mainnet_default_closed_zero_withdrawal_and_spot_pool_exhaustion_zero_credential_leak() {
    let mut cfg = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..SystemConfig::default()
    };
    cfg.seed_demo_data = false;
    let engine = ArbitrageEngine::new(cfg);

    // 1. Hyperliquid Mainnet 拒绝非 20 字节 0x 主地址或非法 Agent 私钥
    assert!(engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "hl-bad-addr".into(),
            label: "HL Bad".into(),
            exchange: ExchangeId::Hyperliquid,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::ClassicSplit,
            vip_tier: String::new(),
            spot_maker_bps: Decimal::ZERO,
            spot_taker_bps: Decimal::ZERO,
            perp_maker_bps: Decimal::ZERO,
            perp_taker_bps: Decimal::ZERO,
            platform_token_fee_discount: false,
            max_orders_per_sec: 10,
            rest_weight_per_min: 600,
            raw_api_key: Some("not-an-evm-address".into()),
            raw_api_secret: Some(format!("0x{}", "a".repeat(64))),
            raw_passphrase: None,
            clear_credentials: false,
        })
        .is_err());

    // 2. 新录入 Mainnet 账户默认闭合：primary_for_exchange（含无主账户时的 .or_else 回退分支）、mainnet_pool_for_exchange、
    //    CredentialVault 与 Worker 同步载荷一律不得下发密钥！
    let unverified_bn = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "bn-unverified-only".into(),
            label: "Unverified Sub".into(),
            exchange: ExchangeId::Binance,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::ClassicSplit,
            vip_tier: "VIP0".into(),
            spot_maker_bps: dec!(5),
            spot_taker_bps: dec!(5),
            perp_maker_bps: dec!(2),
            perp_taker_bps: dec!(4),
            platform_token_fee_discount: true,
            max_orders_per_sec: 10,
            rest_weight_per_min: 600,
            raw_api_key: Some("BN_UNVERIFIED_KEY_777".into()),
            raw_api_secret: Some("BN_UNVERIFIED_SEC_888".into()),
            raw_passphrase: None,
            clear_credentials: false,
        })
        .unwrap();
    assert!(unverified_bn.withdraw_permission_warning);
    assert!(engine
        .account_registry
        .primary_for_exchange(ExchangeId::Binance)
        .is_none());
    assert!(engine
        .account_registry
        .mainnet_pool_for_exchange(ExchangeId::Binance)
        .is_empty());
    engine.sync_registry_credentials_to_vault();
    assert!(engine.credential_vault.get().binance_key.is_none());

    // TransportUnreachable 与 AuthRejected 仍保持闭合
    for bad_outcome in [
        CredentialVerifyOutcome::TransportUnreachable,
        CredentialVerifyOutcome::AuthRejected,
    ] {
        engine.account_registry.record_credential_verify_report(
            &unverified_bn,
            Utc::now().timestamp_millis(),
            &CredentialVerifyReport {
                exchange: ExchangeId::Binance,
                environment: "mainnet".into(),
                outcome: bad_outcome,
                authenticated: false,
                spot_ready: false,
                perp_ready: false,
                withdraw_enabled_warning: false,
                latency_ms: 10,
                balance_summary: String::new(),
                balances: HashMap::new(),
                summary: "probe failed".into(),
                detail: "unreachable/rejected".into(),
                detected_fees: None,
            },
        );
        assert!(engine
            .account_registry
            .primary_for_exchange(ExchangeId::Binance)
            .is_none());
    }

    // 部署两个跨节点纯现货策略共享唯一 1 个物理主网账户：验证未核验前双节点均拿不到密钥；
    // 核验通过后仅抢占成功的 SG 节点拿到密钥 + `platform_token_fee_discount == true`，
    // 未抢到池的 TYO 节点即使切换为 `pause_new_orders == true` 也绝不通过顶层 `binance_key` 或 `fallback_ids` 泄漏密钥！
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "spot-sg-owner".into(),
                name: "SG Spot Owner".into(),
                archetype: StrategyArchetype::AutoGraphTriangular,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                activated_at_ms: 1_000,
                symbols: vec!["BTC/USDT".into(), "ETH/USDT".into(), "ETH/BTC".into()],
                account_ids: vec!["bn-unverified-only".into()],
                ..Default::default()
            },
            None,
        )
        .unwrap();
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "spot-tyo-starved".into(),
                name: "TYO Spot Starved".into(),
                archetype: StrategyArchetype::AutoGraphTriangular,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                activated_at_ms: 2_000,
                symbols: vec!["SOL/USDT".into(), "BNB/USDT".into(), "SOL/BNB".into()],
                account_ids: vec!["bn-unverified-only".into()],
                ..Default::default()
            },
            None,
        )
        .unwrap();
    let _ = engine.reconcile_subscriptions();

    let sg_pre = engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-sg".into(),
                hostname: "sg".into(),
                region: "ap-southeast-1".into(),
                zone: "az1".into(),
                listen_addr: "10.0.1.1:9091".into(),
                worker_shards: 2,
                venue_latencies: vec![],
                tags: vec!["perp-leverage-v1".into()],
                binary_version: "1.0.0".into(),
            },
            &engine,
        )
        .unwrap();
    let _tyo_pre = engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-tyo".into(),
                hostname: "tyo".into(),
                region: "ap-northeast-1".into(),
                zone: "az1".into(),
                listen_addr: "10.0.2.1:9091".into(),
                worker_shards: 2,
                venue_latencies: vec![],
                tags: vec!["perp-leverage-v1".into()],
                binary_version: "1.0.0".into(),
            },
            &engine,
        )
        .unwrap();
    let _ = engine
        .fleet
        .assign_strategy(
            AssignStrategyNodeRequest {
                instance_id: "spot-sg-owner".into(),
                placement_policy: PlacementPolicy::ManualPin,
                target_node_id: Some("worker-sg".into()),
            },
            &engine,
        )
        .unwrap();
    let _ = engine
        .fleet
        .assign_strategy(
            AssignStrategyNodeRequest {
                instance_id: "spot-tyo-starved".into(),
                placement_policy: PlacementPolicy::ManualPin,
                target_node_id: Some("worker-tyo".into()),
            },
            &engine,
        )
        .unwrap();

    let sg_pre_rt = sg_pre.runtime_config.unwrap();
    assert!(
        sg_pre_rt.account_credentials.is_empty() && sg_pre_rt.binance_key.is_none(),
        "Before zero-withdrawal verification, NO worker may receive Mainnet credentials"
    );

    // 完成零提币核验后，SG 独占获得凭据与 `platform_token_fee_discount: true`，TYO 顶层与作用域凭据均严格为空
    let latest_bn = engine.account_registry.get("bn-unverified-only").unwrap();
    mark_verified_zero_withdraw(&engine, &latest_bn, false);
    let _ = engine.reconcile_subscriptions();

    let sg_post = engine
        .fleet
        .build_push_sync_for_worker("worker-sg", &engine)
        .unwrap()
        .runtime_config
        .unwrap();
    assert!(sg_post.account_credentials.contains_key("bn-unverified-only"));
    assert_eq!(
        sg_post
            .account_fee_overrides
            .iter()
            .find(|f| f.account_id == "bn-unverified-only")
            .map(|f| f.platform_token_fee_discount),
        Some(true)
    );

    // 将未抢到账户的 TYO 策略置为 pause_new_orders = true，断言 fallback_ids 绝不越权回退泄漏 SG 独占密钥
    engine
        .rule_engine
        .set_instance_pause_new_orders("spot-tyo-starved", true)
        .unwrap()
        .unwrap();
    let _ = engine.reconcile_subscriptions();
    let tyo_paused_rt = engine
        .fleet
        .build_push_sync_for_worker("worker-tyo", &engine)
        .unwrap()
        .runtime_config
        .unwrap();
    assert!(
        !tyo_paused_rt
            .account_credentials
            .contains_key("bn-unverified-only")
            && tyo_paused_rt.binance_key.is_none(),
        "Starved TYO node MUST receive ZERO credentials in both top-level binance_key and account_credentials even when pause_new_orders == true"
    );

    // 验证双腿对冲仓 Closing 状态与心跳 active_exposure_instance_ids 的粘性保护
    let now_ms = Utc::now().timestamp_millis();
    engine
        .db
        .upsert_position(&HedgedPosition {
            opening_strategy_ids: vec!["spot-sg-owner".into()],
            scoped_accounts: BTreeMap::from([(
                ExchangeId::Binance,
                "bn-unverified-only".into(),
            )]),
            id: Uuid::new_v4(),
            exchange: ExchangeId::Binance,
            short_exchange: Some(ExchangeId::Binance),
            long_instrument: InstrumentType::Spot,
            position_archetype: "spot_perp".into(),
            algorithm: AlgorithmId::DerivativesFundingLifecycle,
            exit_plan: None,
            target_exit_basis_bps: None,
            symbol: "BTC/USDT".into(),
            status: PositionStatus::Closing,
            base_qty: dec!(0.01),
            notional_usd: dec!(1000),
            entry_spot_price: dec!(100000),
            entry_perp_price: dec!(100000),
            entry_basis_bps: Decimal::ZERO,
            current_spot_price: dec!(100000),
            current_perp_price: dec!(100000),
            current_basis_bps: Decimal::ZERO,
            current_apr_pct: Decimal::ZERO,
            leverage: Decimal::ONE,
            margin_ratio_pct: dec!(20),
            distance_to_liq_pct: dec!(80),
            adl_lights: 1,
            breakeven_days: Decimal::ONE,
            funding_interval_hours: 8,
            unrealized_basis_pnl_usd: Decimal::ZERO,
            accrued_funding_usd: Decimal::ZERO,
            funding_settlements_count: 0,
            last_settled_funding_ts_by_venue: BTreeMap::new(),
            last_authoritative_cum_funding_usd: None,
            pending_exit_legs: vec![],
            pending_exit_sent_at_ms: Some(now_ms),
            total_fees_usd: Decimal::ZERO,
            net_pnl_usd: Decimal::ZERO,
            pnl_attribution: Default::default(),
            opened_at_ms: now_ms - 5_000,
            closed_at_ms: None,
            close_reason: None,
        })
        .unwrap();
    engine.position_mgr.reload_from_db();
    engine.fleet.sync_sticky_in_position_instances(&engine);
    let _ = engine
        .fleet
        .heartbeat_worker(
            WorkerHeartbeatRequest {
                node_id: "worker-sg".into(),
                cpu_usage_pct: dec!(10),
                memory_mb: 128,
                worker_shards: 2,
                active_ws_streams: 4,
                venue_latencies: vec![VenueLatencyProbe {
                    exchange: ExchangeId::Binance,
                    rtt_ms: 90,
                }],
                processed_ticks_total: 10,
                opportunities_total: 1,
                fills_total: 1,
                realized_pnl_usd: Decimal::ZERO,
                current_exposure_usd: dec!(1000),
                outbox_buffered: 0,
                in_flight_legs: 1,
                active_exposure_instance_ids: vec!["spot-sg-owner".into()],
                shard_runtime: None,
                command_acks: vec![],
            },
            &engine,
        );
    assert_eq!(
        engine
            .fleet
            .assigned_node_for_instance("spot-sg-owner")
            .as_deref(),
        Some("worker-sg"),
        "Closing position + active_exposure_instance_ids MUST keep strategy sticky on worker-sg"
    );
}

/// 场景 4：`pause-new-orders(false)` 与 `try_set_instance_enabled(true)` 在领域层拒绝解封过期/失效 K 线封条，
/// 且 `QuantMlGbdt` 无因果合格 GBDT 模型时硬报错（`bail!`）而非静默产出 0 交易空报告。
#[tokio::test]
async fn r2_pause_new_orders_false_blocks_expired_kline_seal_and_gbdt_validation_bails_without_causal_model() {
    let dir = std::env::temp_dir().join(format!("arb_r2_seal_gbdt_{}", Uuid::new_v4()));
    let datasets_root = dir.join("raw_l2_datasets");
    std::fs::create_dir_all(&datasets_root).unwrap();

    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.seed_demo_data = false;
    let engine = ArbitrageEngine::new_with_persistence(
        ConfigManager::new_in_memory(cfg.clone()),
        Some(&dir),
    );
    engine.rule_engine.set_raw_l2_datasets_root(datasets_root);
    let now_ms = Utc::now().timestamp_millis();

    let bn_acc = engine
        .account_registry
        .upsert_cas(
            UpsertAccountPayload {
                account_id: "bn-seal-acc".into(),
                label: "BN Seal".into(),
                exchange: ExchangeId::Binance,
                enabled: true,
                environment: AccountEnvironment::Mainnet,
                margin_mode: AccountMarginMode::ClassicSplit,
                vip_tier: "VIP0".into(),
                spot_maker_bps: dec!(10),
                spot_taker_bps: dec!(10),
                perp_maker_bps: dec!(2),
                perp_taker_bps: dec!(5),
                platform_token_fee_discount: false,
                max_orders_per_sec: 10,
                rest_weight_per_min: 1200,
                raw_api_key: Some("BN_SEAL_K1".into()),
                raw_api_secret: Some("BN_SEAL_S1".into()),
                raw_passphrase: None,
                clear_credentials: false,
            },
            None,
        )
        .unwrap();
    mark_verified_zero_withdraw(&engine, &bn_acc, false);

    // 采集有效成本表并构造过期 K 线封条（暂停态允许落盘以便维护存量平仓，但解除暂停 `pause_new_orders(false)` 必须硬拒绝！）
    let mut execs = Vec::new();
    for i in 0..25i64 {
        let eid = Uuid::new_v4();
        execs.push(ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: eid,
            execution_instance_id: None,
            opportunity_id: eid,
            round_trip_id: eid,
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::Dislocation,
            summary: "cost".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(100),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.04),
            leg_results: vec![LegExecutionResult {
                leg_index: 0,
                client_order_id: format!("cid-r2-seal-{i}"),
                account_id: Some("bn-seal-acc".into()),
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(0.002),
                filled_qty: dec!(0.002),
                avg_fill_price: dec!(50000),
                fee_usd: dec!(0.04),
                authoritative_fee_usd: Some(dec!(0.04)),
                quote_to_usd_fx: Some(Decimal::ONE),
                fee_in_base_qty: Decimal::ZERO,
                exchange_order_id: Some(format!("oid-r2-{i}")),
                latency_us: 70,
                success: true,
                certainty: OrderDeliveryCertainty::Confirmed,
                is_rollback: false,
                error: None,
                execution_microstructure: Some(LegExecutionMicrostructure {
                    order_type: OrderType::IocLimit,
                    decision_expected_price: dec!(50000),
                    decision_best_bid: dec!(49999),
                    decision_best_ask: dec!(50000),
                    book_vwap_price: dec!(50000),
                    fill_best_bid: Some(dec!(49999)),
                    fill_best_ask: Some(dec!(50000)),
                }),
            }],
            rollback_results: vec![],
            total_latency_us: 70,
            timestamp_ms: now_ms - 5_000 + i * 50,
            notes: String::new(),
        });
    }
    engine
        .rule_engine
        .harvest_cost_table_from_executions(
            "cost_r2_seal_v1",
            now_ms + 7 * 86_400_000,
            &execs,
            now_ms,
        )
        .unwrap();

    let _ = engine.kline_trials.ensure_verified_24_seeded();
    let cand = engine
        .kline_trials
        .get_ledger("BTC_4h_sig1_138")
        .unwrap()
        .candidate;
    let inst_id = "oms-kline-BTC_4h_sig1_138";
    let expired_seal = engine
        .rule_engine
        .sign_kline_live_admission_seal(
            inst_id,
            KlineLiveAdmissionSeal {
                source_strategy_id: "BTC_4h_sig1_138".into(),
                family_key: "trend_breakout".into(),
                timeframe: "4h".into(),
                venue: ExchangeId::Binance,
                symbol: "BTC/USDT".into(),
                candidate_json: serde_json::to_string(&cand).unwrap(),
                kline_code_sha256: arb_strategy::screening_lab::kline_screening_code_fingerprint(),
                kline_params_sha256: cand.compute_params_sha256(),
                screening_run_id: "run-expired".into(),
                gates_passed: 6,
                passed_all_six: true,
                oos_net_return_pct: dec!(18),
                oos_max_drawdown_pct: dec!(4),
                oos_sharpe: dec!(2.3),
                oos_trades: 24,
                max_notional_usd: dec!(100),
                anchor_bar_close_ms: now_ms - 86_400_000,
                sealed_at_ms: now_ms - 8 * 86_400_000,
                valid_until_ms: now_ms - 60_000, // 已过期！
                server_seal_hmac: String::new(),
            },
        )
        .unwrap();

    // 暂停态（pause_new_orders: true）允许写入用于存量风控隔离，但解封必须被领域层与 HTTP 层双双拒绝！
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: inst_id.into(),
                name: "Expired Seal Paused Instance".into(),
                archetype: StrategyArchetype::QuantMtfTrendTrailing,
                stage: InstanceLifecycleStage::CanaryLive,
                enabled: true,
                pause_new_orders: true,
                pause_new_orders_cause: Some(PauseNewOrdersCause::ModelAdmissionQuarantine),
                symbols: vec!["BTC/USDT".into()],
                account_ids: vec!["bn-seal-acc".into()],
                primary_account_id: Some("bn-seal-acc".into()),
                order_notional_usd: dec!(100),
                max_loss_usd: dec!(50),
                approved_cost_model_version: Some("cost_r2_seal_v1".into()),
                kline_live_seal: Some(expired_seal),
                ..Default::default()
            },
            None,
        )
        .unwrap();

    assert!(
        engine
            .rule_engine
            .set_instance_pause_new_orders(inst_id, false)
            .is_err(),
        "Domain set_instance_pause_new_orders(false) MUST reject unpausing expired KlineLiveAdmissionSeal"
    );
    assert!(
        engine
            .rule_engine
            .get_instance(inst_id)
            .unwrap()
            .pause_new_orders
    );

    let app = build_router(engine.clone());
    let bearer = login_superadmin_bearer(&app, &engine).await;
    let unpause_http = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/admin/instances/{inst_id}/pause-new-orders"))
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(json!({ "pause_new_orders": false }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unpause_http.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // 停用后再尝试启用过期封条实例：try_set_instance_enabled(true) 同样必须 Fail-Closed 拒绝！
    engine
        .rule_engine
        .try_set_instance_enabled(inst_id, false)
        .unwrap();
    assert!(
        engine
            .rule_engine
            .try_set_instance_enabled(inst_id, true)
            .is_err(),
        "try_set_instance_enabled(true) MUST reject enabling expired KlineLiveAdmissionSeal"
    );

    // QuantMlGbdt 无因果训练模型时 execute_and_seal_validation_run 必须直接 bail! 拒绝空跑
    let start_ms = 1_780_000_000_000i64;
    let total_ticks = 600usize;
    let step_ms = 50 * 86_400_000i64 / (total_ticks as i64);
    let mut paired_frames = Vec::with_capacity(total_ticks);
    for i in 0..total_ticks {
        let ts = start_ms + (i as i64) * step_ms;
        paired_frames.push(build_live_ws_pair(
            (i + 1) as u64,
            ts,
            "SOL/USDT",
            dec!(99.98),
            dec!(100.00),
            dec!(101.40),
            dec!(101.42),
        ));
    }
    let seal_now = start_ms + 52 * 86_400_000;
    engine
        .rule_engine
        .ingest_live_ws_raw_l2_dataset(
            "sol_gbdt_guard_ds",
            "sess-gbdt-r2",
            "live_ws_l2://okx+binance/sol_usdt_depth5",
            &paired_frames,
            seal_now,
        )
        .unwrap();
    engine
        .rule_engine
        .bootstrap_public_prior_cost_table(
            BootstrapPublicPriorCostRequest {
                version: "prior_gbdt_r2".into(),
                dataset_name: "sol_gbdt_guard_ds".into(),
                valid_until_ms: seal_now + 3 * 86_400_000,
                conservative_multiplier: dec!(1.5),
            },
            &cfg,
            seal_now,
        )
        .unwrap();
    let gbdt_err = engine
        .rule_engine
        .execute_and_seal_validation_run(
            ExecuteValidationRunRequest {
                report_id: "gbdt-no-causal-model".into(),
                algorithm: AlgorithmId::QuantMlGbdt,
                cost_model_version: "prior_gbdt_r2".into(),
                dataset_name: "sol_gbdt_guard_ds".into(),
                symbol: "SOL/USDT".into(),
                initial_capital_usd: dec!(10000),
                order_notional_usd: dec!(100),
                min_net_spread_bps: dec!(5),
                network_latency_ms: 0,
                folds: 4,
                purge_ms: 0,
                holdout_fraction: 0.20,
            },
            seal_now,
        )
        .expect_err("QuantMlGbdt validation without a causal prior model MUST bail!");
    assert!(
        gbdt_err.to_string().contains("QuantMlGbdt") || gbdt_err.to_string().contains("causal"),
        "Unexpected GBDT error: {gbdt_err}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// 场景 5：`publish_rcu_snapshot` 并发单调守卫不倒退 `snapshot_seq`、`(boot_epoch_id, snapshot_seq)` 缓存与纪元切换重置 `last_view_hash`、
/// `ws_scope` 9+2-6 视图白名单契约、终身 `ArchivedInstanceLedgerSummary` 跨重启精确守恒，以及后台路由 `macro-hedge/sync` Live 403 & Paper `transfer` 契约对齐。
#[tokio::test]
async fn r2_monotonic_rcu_ws_scope_epoch_reset_archived_pnl_restart_and_treasury_routes() {
    // 1. ws_scope 9 处补齐 + 2 个新增 + 6 个废弃物理删除校验
    assert!(view_data_keys("desk-overview").contains(&"exchange_ledger"));
    assert!(view_data_keys("desk-overview").contains(&"waterfall"));
    assert!(view_data_keys("desk-overview").contains(&"fleet"));
    assert!(view_data_keys("desk-decay").contains(&"live_strategies"));
    assert!(view_data_keys("adm-wallets").contains(&"positions"));
    assert!(view_data_keys("adm-treasury").contains(&"accounts"));
    assert!(view_data_keys("adm-treasury").contains(&"dust"));
    assert!(view_data_keys("adm-live-monitor").contains(&"accounts"));
    assert!(view_data_keys("adm-live-monitor").contains(&"instances"));
    assert!(!view_data_keys("desk-live-monitor").contains(&"accounts"));
    assert!(view_data_keys("adm-exchange-ledger").contains(&"instances"));
    assert!(view_data_keys("adm-exchange-ledger").contains(&"live_strategies"));
    assert!(view_data_keys("adm-wizard").contains(&"accounts"));
    assert_eq!(
        view_data_keys("adm-system"),
        &["audit_logs", "risk", "venue_health"]
    );
    assert_eq!(view_data_keys("adm-precision"), &["venue_health"]);
    for removed in [
        "adm-orders",
        "adm-positions",
        "adm-daily-risk",
        "adm-webhooks",
        "adm-config",
        "adm-screening-lab",
    ] {
        assert_eq!(
            view_data_keys(removed),
            &["venue_health"],
            "Deleted legacy view '{removed}' must fall through to wildcard default"
        );
    }

    // 2. WsScopedCursor 在 boot_epoch_id 变化时重置 last_view_hash，即使业务切片完全相同也立即重推新纪元全量切片；
    //    且 adm-system 绝不产生重复 `"risk"` JSON 键
    let cache = parking_lot::RwLock::new(ScopedSnapshotFrameCache::default());
    let epoch1_raw = Arc::new(
        json!({
            "boot_epoch_id": "cp-epoch-A",
            "snapshot_seq": 10,
            "generated_at_ms": 1_780_000_000_000i64,
            "stats": { "execution_mode": "paper", "trades_filled": 1 },
            "risk": { "circuit_breaker_active": false },
            "audit_logs": [{ "action": "boot" }],
            "venue_health": []
        })
        .to_string(),
    );
    let mut cursor = WsScopedCursor::new(Some("adm-system".into()));
    let f_a = cursor
        .build_immediate_frame_cached(&epoch1_raw, &cache, 1_780_000_000_000)
        .unwrap();
    let v_a: Value = serde_json::from_str(&f_a)
        .expect("adm-system JSON must be valid without duplicate risk keys");
    assert_eq!(v_a["boot_epoch_id"], "cp-epoch-A");
    assert_eq!(v_a["audit_logs"][0]["action"], "boot");
    assert!(cursor
        .build_periodic_frame_cached(&epoch1_raw, &cache, 1_780_000_000_500)
        .is_none());

    let epoch2_same_biz = Arc::new(
        json!({
            "boot_epoch_id": "cp-epoch-B",
            "snapshot_seq": 1,
            "generated_at_ms": 1_780_000_001_000i64,
            "stats": { "execution_mode": "paper", "trades_filled": 1 },
            "risk": { "circuit_breaker_active": false },
            "audit_logs": [{ "action": "boot" }],
            "venue_health": []
        })
        .to_string(),
    );
    let f_b = cursor
        .build_periodic_frame_cached(&epoch2_same_biz, &cache, 1_780_000_001_000)
        .expect("boot_epoch_id transition MUST reset last_view_hash and emit fresh partial frame");
    let v_b: Value = serde_json::from_str(&f_b).unwrap();
    assert_eq!(v_b["_partial"], true);
    assert_eq!(v_b["boot_epoch_id"], "cp-epoch-B");
    assert_eq!(v_b["snapshot_seq"], 1);

    // 3. publish_rcu_snapshot 多线程并发 + 乱序慢线程旧 seq=100 绝不覆盖 seq=101
    let dir = std::env::temp_dir().join(format!("arb_r2_rcu_arch_{}", Uuid::new_v4()));
    let mut expected_lifetime_pnl = Decimal::ZERO;
    {
        let mut cfg = SystemConfig::paper_sandbox_default();
        cfg.seed_demo_data = true;
        let engine = ArbitrageEngine::try_new_with_persistence(
            ConfigManager::new_in_memory(cfg),
            Some(&dir),
        )
        .unwrap();

        let barrier = Arc::new(Barrier::new(6));
        let mut handles = Vec::new();
        for _ in 0..6 {
            let eng_c = engine.clone();
            let bar_c = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                bar_c.wait();
                for _ in 0..8 {
                    eng_c.publish_rcu_snapshot();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let mut snap_101 = engine.dashboard_snapshot();
        let base_seq = engine.last_rcu_snapshot_seq() + 100;
        snap_101.snapshot_seq = base_seq + 1;
        let mut stale_100 = snap_101.clone();
        stale_100.snapshot_seq = base_seq;

        assert!(engine.try_publish_rcu_snapshot_frame(snap_101));
        assert_eq!(engine.last_rcu_snapshot_seq(), base_seq + 1);
        assert!(
            !engine.try_publish_rcu_snapshot_frame(stale_100),
            "Stale thread with older snapshot_seq MUST be rejected and never regress RCU cache"
        );
        assert_eq!(engine.last_rcu_snapshot_seq(), base_seq + 1);
        let cached_wm = arb_control_plane::web::ws_scope::extract_raw_watermark(
            &engine.cluster.rcu_broadcaster.latest_cached_json(),
        );
        assert_eq!(cached_wm.snapshot_seq, base_seq + 1);

        // 4. 路由契约：Paper 模式 POST /api/admin/treasury/transfer 顶层字段齐全，Live 模式 macro-hedge/sync 返回 403 Forbidden
        engine.store.update_book(make_book(
            ExchangeId::Binance,
            "USDT/USDT",
            InstrumentType::Spot,
            Decimal::ONE,
            Decimal::ONE,
            Utc::now().timestamp_millis(),
        ));
        let app = build_router(engine.clone());
        let bearer = login_superadmin_bearer(&app, &engine).await;
        let paper_tx_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/admin/treasury/transfer")
                    .header("content-type", "application/json")
                    .header("authorization", &bearer)
                    .body(Body::from(
                        json!({
                            "from_exchange": "binance",
                            "to_exchange": "okx",
                            "asset": "USDT",
                            "amount": "100"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(paper_tx_res.status(), StatusCode::OK);
        let paper_tx_json: Value =
            serde_json::from_slice(&to_bytes(paper_tx_res.into_body(), 65536).await.unwrap())
                .unwrap();
        assert_eq!(paper_tx_json["zero_withdraw_key_policy"], false);
        assert_eq!(paper_tx_json["inflight_nav_registered"], true);
        assert!(paper_tx_json["transfer_id"].as_str().is_some());
        assert!(paper_tx_json.get("expires_at_ms").is_some());

        engine
            .config_mgr
            .update_with(false, |c| {
                c.execution_mode = ExecutionMode::Live;
                Ok(())
            })
            .unwrap();
        let live_mh_res = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/admin/treasury/macro-hedge/sync")
                    .header("content-type", "application/json")
                    .header("authorization", &bearer)
                    .body(Body::from(json!({ "hedge_exchange": "binance" }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            live_mh_res.status(),
            StatusCode::FORBIDDEN,
            "POST /api/admin/treasury/macro-hedge/sync in Live mode MUST return 403 Forbidden"
        );

        // 5. 终身归档损益摘要 ArchivedInstanceLedgerSummary：写入 5 笔闭环后驱逐至仅保留 1 笔，冷重启后必须 100% 守恒终身 5 笔损益且零双倍累加！
        engine
            .rule_engine
            .upsert_instance_cas(
                StrategyInstance {
                    instance_id: "arch-pnl-inst".into(),
                    name: "Archived Lifetime PnL".into(),
                    archetype: StrategyArchetype::SpatialTakerTaker,
                    stage: InstanceLifecycleStage::ShadowPaper,
                    enabled: true,
                    symbols: vec!["SOL/USDT".into()],
                    max_consecutive_losing_trades: 0,
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let ts0 = 1_781_000_000_000i64;
        for i in 0..5i64 {
            let rtid = Uuid::new_v4();
            let sell_px = if i < 3 { dec!(102.0) } else { dec!(99.0) }; // 3 赢 + 2 连亏
            let fee = dec!(0.10);
            let entry = ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_id: rtid,
                execution_instance_id: Some("arch-pnl-inst".into()),
                opportunity_id: rtid,
                round_trip_id: rtid,
                execution_role: ExecutionRole::Entry,
                cost_model_version: None,
                strategy: StrategyKind::Spatial,
                summary: "arch-e".into(),
                status: ExecutionStatus::Filled,
                notional_usd: dec!(100),
                calibrated_ev_usd: None,
                realized_pnl_usd: -fee,
                total_fees_usd: fee,
                leg_results: vec![LegExecutionResult {
                    leg_index: 0,
                    client_order_id: format!("arch-e-{i}"),
                    account_id: Some("bn-main".into()),
                    exchange: ExchangeId::Binance,
                    symbol: "SOL/USDT".into(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    requested_qty: Decimal::ONE,
                    filled_qty: Decimal::ONE,
                    avg_fill_price: dec!(100.0),
                    fee_usd: fee,
                    authoritative_fee_usd: Some(fee),
                    fee_in_base_qty: Decimal::ZERO,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some(format!("ae-{i}")),
                    error: None,
                    latency_us: 50,
                    execution_microstructure: None,
                }],
                rollback_results: vec![],
                total_latency_us: 50,
                timestamp_ms: ts0 + i * 2_000,
                notes: "entry".into(),
            };
            let exit = ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_id: Uuid::new_v4(),
                execution_instance_id: Some("arch-pnl-inst".into()),
                opportunity_id: rtid,
                round_trip_id: rtid,
                execution_role: ExecutionRole::Exit,
                cost_model_version: None,
                strategy: StrategyKind::Spatial,
                summary: "arch-x".into(),
                status: ExecutionStatus::Filled,
                notional_usd: sell_px,
                calibrated_ev_usd: None,
                realized_pnl_usd: (sell_px - dec!(100.0)) - fee,
                total_fees_usd: fee,
                leg_results: vec![LegExecutionResult {
                    leg_index: 0,
                    client_order_id: format!("arch-x-{i}"),
                    account_id: Some("bn-main".into()),
                    exchange: ExchangeId::Binance,
                    symbol: "SOL/USDT".into(),
                    instrument: InstrumentType::Spot,
                    side: Side::Sell,
                    requested_qty: Decimal::ONE,
                    filled_qty: Decimal::ONE,
                    avg_fill_price: sell_px,
                    fee_usd: fee,
                    authoritative_fee_usd: Some(fee),
                    fee_in_base_qty: Decimal::ZERO,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some(format!("ax-{i}")),
                    error: None,
                    latency_us: 50,
                    execution_microstructure: None,
                }],
                rollback_results: vec![],
                total_latency_us: 50,
                timestamp_ms: ts0 + i * 2_000 + 500,
                notes: format!("[CLOSE_DIRECTIONAL:{rtid}:TP]"),
            };
            expected_lifetime_pnl += (sell_px - dec!(100.0)) - dec!(0.20);
            engine
                .rule_engine
                .record_instance_execution("arch-pnl-inst", &entry, true);
            engine.record_execution(entry);
            engine
                .rule_engine
                .record_instance_execution("arch-pnl-inst", &exit, true);
            engine.record_execution(exit);
        }
        let evicted = engine.rule_engine.evict_closed_round_trips_to_cap(1);
        assert_eq!(evicted, 4);
    }

    // 冷重启恢复验证：终身 5 笔闭环、10 笔成交、3 赢 2 亏、2 连亏与净盈亏 100% 精确守恒（无重复累加）！
    {
        let mut cfg2 = SystemConfig::paper_sandbox_default();
        cfg2.seed_demo_data = false;
        let engine2 = ArbitrageEngine::try_new_with_persistence(
            ConfigManager::new_in_memory(cfg2),
            Some(&dir),
        )
        .unwrap();
        assert!(engine2.rule_engine.has_restored_archived_summaries());
        let proj = engine2.rule_engine.project_instance("arch-pnl-inst");
        assert_eq!(proj.closed_round_trips_count, 5);
        assert_eq!(proj.trades_count, 10);
        assert_eq!(proj.winning_trades_count, 3);
        assert_eq!(proj.losing_trades_count, 2);
        assert_eq!(proj.consecutive_losing_trades, 2);
        assert_eq!(proj.realized_pnl_usd, expected_lifetime_pnl.round_dp(4));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// 场景 6：`DeskPublicReadModel` 注入 `drifts[*].account_id`、`nodes[*].assigned_instance_ids`、
/// `recent_failovers[*].instance_id / trigger_reason` 与 `risk_quota.global_kill_reason` 后端到端序列化零敏感字段泄漏。
#[tokio::test]
async fn r2_desk_public_read_model_strips_drifts_nodes_failovers_and_kill_reason_end_to_end() {
    let engine = ArbitrageEngine::new(SystemConfig::default());
    let now_ms = Utc::now().timestamp_millis();
    let secret_subacc = "vip-alpha-subaccount-77";
    let secret_evm = "0x99887766554433221100ffeeddccbbaa99887766";
    let raw_kline_id = format!("live::{secret_subacc}::ETH_1h_sig2_09");

    let mut snap = engine.dashboard_snapshot();
    snap.treasury.last_reconciliation.status =
        format!("DRIFT_FREEZE account={secret_subacc} addr={secret_evm}");
    snap.treasury
        .last_reconciliation
        .drifts
        .push(arb_control_plane::treasury::ReconciliationDriftItem {
            account_id: Some(secret_subacc.into()),
            exchange: ExchangeId::Binance,
            asset: "USDT".into(),
            local_ledger_qty: dec!(5000),
            exchange_reported_qty: dec!(4900),
            drift_qty: dec!(-100),
            drift_usd: dec!(100),
        });
    snap.fleet.nodes.push(WorkerNodeInfo {
        node_id: "arb-tyo-prod-01".into(),
        hostname: "ip-172-31-8-19.ap-northeast-1.compute.internal".into(),
        region: "ap-northeast-1".into(),
        zone: "ap-northeast-1a".into(),
        listen_addr: "172.31.8.19:9091".into(),
        status: WorkerNodeStatus::Online,
        worker_shards: 4,
        cpu_usage_pct: dec!(9.2),
        memory_mb: 256,
        active_ws_streams: 16,
        venue_latencies: vec![],
        tags: vec![format!("sub={raw_kline_id}")],
        assigned_instance_ids: vec![raw_kline_id.clone(), "oms-kline-ETH_1h_sig2_09".into()],
        lease_epoch: 12,
        lease_expires_at_ms: now_ms + 30_000,
        last_heartbeat_ms: now_ms,
        registered_at_ms: now_ms - 10_000,
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(2000),
            allocated_exposure_quota_usd: dec!(20000),
            allocated_drawdown_budget_usd: dec!(500),
            global_trading_paused: false,
            global_kill_switch: true,
            global_kill_reason: Some(format!("Kill {raw_kline_id} on {secret_evm}")),
        },
        processed_ticks_total: 42,
        opportunities_total: 3,
        fills_total: 1,
        realized_pnl_usd: dec!(1.5),
        current_exposure_usd: dec!(200),
        outbox_buffered: 0,
        in_flight_legs: 1,
        active_exposure_instance_ids: vec![raw_kline_id.clone()],
        binary_version: "1.0.0".into(),
    });
    snap.fleet.recent_failovers.push(FailoverAuditEvent {
        event_id: Uuid::new_v4(),
        timestamp_ms: now_ms,
        instance_id: raw_kline_id.clone(),
        strategy_name: format!("Strategy {raw_kline_id}"),
        from_node_id: "arb-sg-prod-01".into(),
        to_node_id: "arb-tyo-prod-01".into(),
        new_lease_epoch: 13,
        trigger_reason: format!("Heartbeat timeout for {raw_kline_id} ({secret_evm})"),
    });
    snap.snapshot_seq = engine.last_rcu_snapshot_seq() + 50;
    assert!(engine.try_publish_rcu_snapshot_frame(snap));

    let app = build_router(engine.clone());
    let signed = sign_cluster_request_v2(
        engine.fleet.cluster_secret(),
        ClusterPrincipalRole::Desk,
        "arb-desk-api",
        now_ms,
        "GET",
        "/api/v1/cluster/internal/desk-snapshot",
        b"",
    )
    .unwrap();
    let mut req_builder = Request::builder()
        .method("GET")
        .uri("/api/v1/cluster/internal/desk-snapshot");
    for (hk, hv) in signed.as_header_pairs() {
        req_builder = req_builder.header(hk, hv);
    }
    let resp = app
        .oneshot(req_builder.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let raw_bytes = to_bytes(resp.into_body(), 4 * 1024 * 1024).await.unwrap();
    let body_text = if raw_bytes.starts_with(&WIRE_V3_MAGIC) {
        let decoded = decode_wire_v3_typed::<Value>(&raw_bytes)
            .expect("valid AW3\\x01 desk snapshot frame");
        serde_json::to_string(&decoded.payload).unwrap()
    } else {
        String::from_utf8(raw_bytes.to_vec()).unwrap()
    };

    for forbidden in [
        "\"account_id\"",
        secret_subacc,
        secret_evm,
        "live::",
        "oms-kline-",
        "172.31.8.19",
        "compute.internal",
    ] {
        assert!(
            !body_text.contains(forbidden),
            "Desk snapshot leaked forbidden token '{forbidden}': {body_text}"
        );
    }
}

/// R3 终审回归（Item 3）：单事务原子 `archive_and_prune_round_trips` 故障重试零抹除在途闭环、
/// 跨重启有界墓碑集幂等跳过 30 天重同步历史资金费（零 `orphan_funding_without_entry` `Ambiguous`），
/// 且 35 天账户小时桶归档切片保证驱逐后 `canonical_net_usd == exchange_net_usd` 100% 零漂移！
#[tokio::test]
async fn r3_atomic_archive_and_prune_round_trips_preserves_inflight_tombstones_and_30d_reconciliation_across_restart()
{
    let dir = std::env::temp_dir().join(format!("arb_r3_archive_prune_{}", Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&dir);
    let acct_id = "bn-vip-r3";
    let base_ms: i64 = 1_782_000_000_000;
    let open_rt_id = Uuid::new_v4();
    let mut historical_funding_records = Vec::new();
    let mut total_closed_net_pnl = Decimal::ZERO;

    {
        let mut cfg = SystemConfig::paper_sandbox_default();
        cfg.seed_demo_data = false;
        let engine =
            ArbitrageEngine::try_new_with_persistence(ConfigManager::new_in_memory(cfg), Some(&dir))
                .unwrap();
        engine
            .rule_engine
            .upsert_instance_cas(
                StrategyInstance {
                    instance_id: "r3-carry-inst".into(),
                    name: "R3 Funding Carry".into(),
                    archetype: StrategyArchetype::DerivativesFundingLifecycle,
                    stage: InstanceLifecycleStage::ShadowPaper,
                    enabled: true,
                    symbols: vec!["BTC/USDT".into()],
                    account_ids: vec![acct_id.into()],
                    max_consecutive_losing_trades: 0,
                    ..Default::default()
                },
                None,
            )
            .unwrap();

        // 写入 4 笔带权威资金费的已闭合闭环 + 1 笔在途 Open 闭环
        for i in 0..4i64 {
            let rtid = Uuid::new_v4();
            let t_open = base_ms + i * 3_600_000;
            let t_fund = t_open + 1_200_000;
            let t_close = t_open + 2_400_000;
            let entry = ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_instance_id: Some("r3-carry-inst".into()),
                execution_id: Uuid::new_v4(),
                opportunity_id: Uuid::new_v4(),
                round_trip_id: rtid,
                execution_role: ExecutionRole::Entry,
                cost_model_version: None,
                strategy: StrategyKind::Spatial,
                summary: "r3 entry".into(),
                status: ExecutionStatus::Filled,
                notional_usd: dec!(1_000),
                calibrated_ev_usd: None,
                realized_pnl_usd: Decimal::ZERO,
                total_fees_usd: dec!(0.40),
                leg_results: vec![LegExecutionResult {
                    leg_index: 0,
                    client_order_id: format!("r3-en-{i}"),
                    account_id: Some(acct_id.into()),
                    exchange: ExchangeId::Binance,
                    symbol: "BTC/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    requested_qty: dec!(0.01),
                    filled_qty: dec!(0.01),
                    avg_fill_price: dec!(100_000),
                    fee_usd: dec!(0.40),
                    authoritative_fee_usd: Some(dec!(0.40)),
                    fee_in_base_qty: Decimal::ZERO,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some(format!("ex-en-{i}")),
                    error: None,
                    latency_us: 50,
                    execution_microstructure: None,
                }],
                rollback_results: vec![],
                total_latency_us: 50,
                timestamp_ms: t_open,
                notes: String::new(),
            };
            engine
                .rule_engine
                .record_instance_execution("r3-carry-inst", &entry, true);
            engine.record_execution(entry);

            let frec = arb_ledger::ExchangeFundingRecord {
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".into(),
                funding_usd: dec!(1.50),
                settled_at_ms: t_fund,
                raw_event_id: format!("bn-fund-r3-{i}"),
            };
            assert!(engine
                .rule_engine
                .ingest_exchange_funding_record(acct_id, &frec, true)
                .unwrap()
                .is_some());
            historical_funding_records.push(frec);

            let exit = ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_instance_id: Some("r3-carry-inst".into()),
                execution_id: Uuid::new_v4(),
                opportunity_id: Uuid::new_v4(),
                round_trip_id: rtid,
                execution_role: ExecutionRole::Exit,
                cost_model_version: None,
                strategy: StrategyKind::Spatial,
                summary: "r3 exit".into(),
                status: ExecutionStatus::Filled,
                notional_usd: dec!(998),
                calibrated_ev_usd: None,
                realized_pnl_usd: dec!(2.00),
                total_fees_usd: dec!(0.40),
                leg_results: vec![LegExecutionResult {
                    leg_index: 0,
                    client_order_id: format!("r3-ex-{i}"),
                    account_id: Some(acct_id.into()),
                    exchange: ExchangeId::Binance,
                    symbol: "BTC/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    requested_qty: dec!(0.01),
                    filled_qty: dec!(0.01),
                    avg_fill_price: dec!(99_800),
                    fee_usd: dec!(0.40),
                    authoritative_fee_usd: Some(dec!(0.40)),
                    fee_in_base_qty: Decimal::ZERO,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some(format!("ex-ex-{i}")),
                    error: None,
                    latency_us: 50,
                    execution_microstructure: None,
                }],
                rollback_results: vec![],
                total_latency_us: 50,
                timestamp_ms: t_close,
                notes: String::new(),
            };
            // price_pnl = (100000 - 99800) * 0.01 = +2.00, funding = +1.50, fees = 0.80 => net = +2.70
            total_closed_net_pnl += dec!(2.70);
            engine
                .rule_engine
                .record_instance_execution("r3-carry-inst", &exit, true);
            engine.record_execution(exit);
        }

        // 在途 Open 闭环（绝不可被驱逐或清空）
        let open_entry = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_instance_id: Some("r3-carry-inst".into()),
            execution_id: Uuid::new_v4(),
            opportunity_id: Uuid::new_v4(),
            round_trip_id: open_rt_id,
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::Spatial,
            summary: "r3 open inflight".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(1_000),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.40),
            leg_results: vec![LegExecutionResult {
                leg_index: 0,
                client_order_id: "r3-open-en".into(),
                account_id: Some(acct_id.into()),
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                requested_qty: dec!(0.01),
                filled_qty: dec!(0.01),
                avg_fill_price: dec!(100_000),
                fee_usd: dec!(0.40),
                authoritative_fee_usd: Some(dec!(0.40)),
                fee_in_base_qty: Decimal::ZERO,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("ex-open-1".into()),
                error: None,
                latency_us: 50,
                execution_microstructure: None,
            }],
            rollback_results: vec![],
            total_latency_us: 50,
            timestamp_ms: base_ms + 20_000_000,
            notes: String::new(),
        };
        engine
            .rule_engine
            .record_instance_execution("r3-carry-inst", &open_entry, true);
        engine.record_execution(open_entry);

        // 注入 1 次治理态写库故障：单事务 `archive_and_prune_round_trips` 原子回滚，待删 ID 重回队列且在途闭环完好无损！
        engine.db.inject_governance_write_failures(1);
        let evicted = engine.rule_engine.evict_closed_round_trips_to_cap(2);
        assert_eq!(evicted, 2);
        assert_eq!(engine.db.load_round_trips().unwrap().len(), 5);

        // 下一次正常驱逐至 cap=1：前序待删 2 笔 + 本次新增 1 笔共 3 笔在单事务内原子归档并精准删除，仅保留 1 笔 Closed + 1 笔 Open！
        let evicted2 = engine.rule_engine.evict_closed_round_trips_to_cap(1);
        assert_eq!(evicted2, 1);
        let remaining_db_rts = engine.db.load_round_trips().unwrap();
        assert_eq!(remaining_db_rts.len(), 2);
        assert!(remaining_db_rts.iter().any(|r| r.round_trip_id == open_rt_id));
    }

    // 冷重启恢复 + 30 天历史资金费重同步 + 30 天结算对账零漂移验证！
    {
        let mut cfg2 = SystemConfig::paper_sandbox_default();
        cfg2.seed_demo_data = false;
        let engine2 = ArbitrageEngine::try_new_with_persistence(
            ConfigManager::new_in_memory(cfg2),
            Some(&dir),
        )
        .unwrap();
        assert!(engine2.rule_engine.has_restored_archived_summaries());

        // 重放已被驱逐闭环的 30 天历史资金费：必须命中持久化墓碑返回 `Ok(None)`，绝不产生 `orphan_funding_without_entry` (`Ambiguous`)！
        for rec in &historical_funding_records[..3] {
            let res = engine2
                .rule_engine
                .ingest_exchange_funding_record(acct_id, rec, true)
                .expect("historical funding resync must not fail");
            assert!(
                res.is_none(),
                "Archived funding tombstone MUST idempotently skip evicted 30d funding record"
            );
        }

        let proj = engine2.rule_engine.project_instance("r3-carry-inst");
        assert_eq!(proj.closed_round_trips_count, 4);
        assert_eq!(proj.open_round_trips_count, 1);
        assert_eq!(proj.ambiguous_round_trips_count, 0);
        assert_eq!(proj.closed_pnl_usd, total_closed_net_pnl);
        assert_eq!(proj.realized_pnl_usd, total_closed_net_pnl - dec!(0.40));

        // 30 天账户窗口结算对账（4 笔已闭合净损益 + 1 笔在途入场手续费 -$0.40）：canonical_net_usd == exchange_net_usd 100% 零漂移！
        let recon = engine2
            .rule_engine
            .round_trip_ledger()
            .reconcile_account_window(
                acct_id,
                base_ms - 1_000,
                base_ms + 25_000_000,
                &arb_types::RealizedLedgerPnl {
                    trading_usd: dec!(8.00),
                    funding_usd: dec!(6.00),
                    fees_usd: dec!(3.60),
                    net_usd: total_closed_net_pnl - dec!(0.40),
                    ..Default::default()
                },
            );
        assert!(!recon.reconciliation_break, "recon must pass: {recon:?}");
        assert_eq!(recon.reconciliation_diff_usd, Decimal::ZERO);
        assert_eq!(recon.canonical_net_usd, recon.exchange_net_usd);
        assert_eq!(recon.ambiguous_round_trips, 0);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// R3 终审回归（Item 7）：
/// 1) `accounts::verifier::is_hyperliquid_l1_master_private_key` 唯一复用 `arb_types` Fail-Closed SSOT；
/// 2) Live 模式 `POST /api/admin/treasury/transfer` 在 `register_inflight_nav_guard=false` 时返回诚实无误导文案；
/// 3) `TrialCoordinator::delete_ledger` 先删库确认成功后再删内存缓存，删库失败时内存零分裂！
#[tokio::test]
async fn r3_verifier_ssot_treasury_honest_advisory_msg_and_trial_delete_db_first() {
    // 1. verifier SSOT Fail-Closed 校验（消除旧版 `verifier.rs` 在 `api_key` 非合法 40 位 EVM 地址时的 Fail-Open `unwrap_or(false)` 重复实现）
    let valid_agent_priv = "4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    let derived_master_addr = "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23";
    let distinct_master = "0x1111111111111111111111111111111111111111";
    assert!(
        arb_control_plane::accounts::is_hyperliquid_l1_master_private_key(
            "",
            valid_agent_priv
        ),
        "Empty api_key with valid private key MUST fail-closed as true"
    );
    assert!(
        arb_control_plane::accounts::is_hyperliquid_l1_master_private_key(
            "hl-vault-non-hex-label",
            valid_agent_priv
        ),
        "Non-EVM api_key MUST fail-closed as true (old duplicate verifier.rs returned false fail-open!)"
    );
    assert!(
        arb_control_plane::accounts::is_hyperliquid_l1_master_private_key(
            derived_master_addr,
            valid_agent_priv
        ),
        "L1 master wallet private key matching master api_key address MUST return true"
    );
    assert!(
        !arb_control_plane::accounts::is_hyperliquid_l1_master_private_key(
            distinct_master,
            valid_agent_priv
        ),
        "Valid distinct Agent sub-wallet private key must return false"
    );

    // 2. Live 模式 `treasury/transfer` 在 `register_inflight_nav_guard=false` vs `true` 下的诚实 `message`
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.execution_mode = ExecutionMode::Live;
    let engine = ArbitrageEngine::new(cfg);
    let now_ms = Utc::now().timestamp_millis();
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "USDT/USDT",
        InstrumentType::Spot,
        Decimal::ONE,
        Decimal::ONE,
        now_ms,
    ));
    engine
        .portfolio
        .replace_account_spot_balances(
            "bn-live-treasury",
            ExchangeId::Binance,
            HashMap::from([("USDT".to_string(), dec!(5_000))]),
        );

    let app = build_router(engine.clone());
    let bearer = login_superadmin_bearer(&app, &engine).await;

    let advisory_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/treasury/transfer")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(
                    json!({
                        "from_exchange": "binance",
                        "to_exchange": "okx",
                        "asset": "USDT",
                        "amount": "100",
                        "register_inflight_nav_guard": false
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(advisory_res.status(), StatusCode::OK);
    let advisory_json: Value =
        serde_json::from_slice(&to_bytes(advisory_res.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(advisory_json["inflight_nav_registered"], false);
    assert_eq!(
        advisory_json["message"],
        "Zero-Withdrawal-Key Security Policy: live trading API keys carry NO external withdrawal permission. Advisory route returned WITHOUT registering an in-flight NAV guard (register_inflight_nav_guard=false)."
    );

    let guarded_res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/treasury/transfer")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(
                    json!({
                        "from_exchange": "binance",
                        "to_exchange": "okx",
                        "asset": "USDT",
                        "amount": "100",
                        "register_inflight_nav_guard": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(guarded_res.status(), StatusCode::OK);
    let guarded_json: Value =
        serde_json::from_slice(&to_bytes(guarded_res.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(guarded_json["inflight_nav_registered"], true);
    assert!(guarded_json["message"]
        .as_str()
        .unwrap_or_default()
        .contains("Registered protected in-flight NAV guard"));

    // 3. `TrialCoordinator::delete_ledger` 先删库后删内存：删库故障时内存账本必须原样保留！
    engine.kline_trials.ensure_verified_24_seeded();
    let target_sid = engine
        .kline_trials
        .list_ledgers()
        .first()
        .expect("seeded trial ledger")
        .strategy_id
        .clone();
    engine.db.inject_governance_write_failures(1);
    assert!(
        engine.kline_trials.delete_ledger(&target_sid).is_err(),
        "DB failure during delete_ledger must propagate error"
    );
    assert!(
        engine.kline_trials.has_ledger(&target_sid),
        "In-memory trial ledger MUST NOT be evicted when DB delete fails"
    );
    assert!(engine.kline_trials.delete_ledger(&target_sid).unwrap());
    assert!(!engine.kline_trials.has_ledger(&target_sid));
}
