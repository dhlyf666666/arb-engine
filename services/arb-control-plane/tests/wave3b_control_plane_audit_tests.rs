//! Wave 3B 管控面治理权威源（Write-Through CAS）、多节点防脑裂租约围栏、
//! 实盘 `(account_id, exchange)` 闭环对账熔断、Hyperliquid 密钥域物理隔离、六所零提币 Fail-Closed、
//! 顶层单调水位信封与后台开关全链路对抗性回归测试套件。

use std::collections::HashMap;
use std::sync::Arc;

use arb_control_plane::accounts::{
    AccountEnvironment, AccountMarginMode, UpsertAccountPayload,
};
use arb_control_plane::config::{ExecutionMode, SystemConfig};
use arb_control_plane::engine::ArbitrageEngine;
use arb_control_plane::execution::exchange_ledger::{
    AccountLedgerPullResult, ReconcilerAccountPullPayload, ReconcilerReportRequest, Scope,
};
use arb_control_plane::execution::hyperliquid_signer::HyperliquidEip712Signer;
use arb_control_plane::fleet::{
    AssignStrategyNodeRequest, DATA_NODE_HEARTBEAT_TIMEOUT_MS, DATA_NODE_LEASE_TTL_MS,
};
use arb_control_plane::persistence::{CasVersionConflictError, ConfigManager};
use arb_control_plane::rules::{
    InstanceLifecycleStage, PauseNewOrdersCause, StrategyArchetype, StrategyInstance,
};
use arb_control_plane::security::totp::{generate_totp_code_for_step, TOTP_STEP_SECS};
use arb_control_plane::security::UserRole;
use arb_control_plane::types::{
    is_hyperliquid_l1_master_private_key, DataNodeHeartbeatRequest, DiskWatermarkState,
    ExchangeId, ExecutionReport, ExecutionRole, ExecutionStatus, FeedSource, InstrumentType,
    KeyPrivilegeScope, LegExecutionResult, OrderBookSnapshot, OrderDeliveryCertainty,
    PlacementPolicy as TypesPolicy, PriceLevel, Side, StrategyKind, VenueLatencyProbe,
    WorkerControlCommand, WorkerControlCommandAck, WorkerHeartbeatRequest, WorkerRegisterRequest,
    WorkerTelemetryPushRequest, CURRENT_SCHEMA_VERSION,
};
use arb_control_plane::web::{build_router, ws_scope};
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use chrono::Utc;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use tower::ServiceExt;
use uuid::Uuid;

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
        timestamp_ms: ts_ms,
        sequence: 1,
        source: FeedSource::LiveWs,
    }
}

fn make_worker_hb(
    node_id: &str,
    latencies: Vec<VenueLatencyProbe>,
    acks: Vec<WorkerControlCommandAck>,
) -> WorkerHeartbeatRequest {
    WorkerHeartbeatRequest {
        node_id: node_id.to_string(),
        cpu_usage_pct: dec!(10),
        memory_mb: 128,
        worker_shards: 2,
        active_ws_streams: 2,
        venue_latencies: latencies,
        processed_ticks_total: 100,
        opportunities_total: 0,
        fills_total: 0,
        realized_pnl_usd: Decimal::ZERO,
        current_exposure_usd: Decimal::ZERO,
        outbox_buffered: 0,
        in_flight_legs: 0,
        active_exposure_instance_ids: Vec::new(),
        shard_runtime: None,
        command_acks: acks,
    }
}

async fn login_super_admin_bearer(engine: &ArbitrageEngine, username: &str) -> String {
    let pw = "Wave3BAdmin#2026!";
    engine
        .rbac
        .upsert_user(
            username.to_string(),
            "Wave3B SuperAdmin".to_string(),
            UserRole::SuperAdmin,
            Some(pw.to_string()),
            true,
        )
        .expect("create test superadmin");
    let app = build_router(engine.clone());
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/login")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "username": username, "password": pw }).to_string(),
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

fn upsert_mainnet_account(engine: &ArbitrageEngine, account_id: &str, ex: ExchangeId, key: &str) {
    let raw_secret = if ex == ExchangeId::Hyperliquid {
        format!("0x{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
    } else {
        format!("sec-{key}-998877")
    };
    let acc = engine
        .account_registry
        .upsert_cas(
            UpsertAccountPayload {
                account_id: account_id.to_string(),
                label: format!("{account_id} Mainnet"),
                exchange: ex,
                enabled: true,
                environment: AccountEnvironment::Mainnet,
                margin_mode: AccountMarginMode::UnifiedTradingAccount,
                vip_tier: "VIP0".to_string(),
                spot_maker_bps: dec!(8),
                spot_taker_bps: dec!(10),
                perp_maker_bps: dec!(2),
                perp_taker_bps: dec!(5),
                platform_token_fee_discount: false,
                max_orders_per_sec: 10,
                rest_weight_per_min: 1200,
                raw_api_key: Some(key.to_string()),
                raw_api_secret: Some(raw_secret),
                raw_passphrase: (ex == ExchangeId::Okx).then(|| "okx-pass-123".to_string()),
                clear_credentials: false,
            },
            None,
        )
        .expect("upsert mainnet test account");
    engine.account_registry.record_credential_verify_report(
        &acc,
        Utc::now().timestamp_millis(),
        &arb_control_plane::execution::live::CredentialVerifyReport {
            exchange: ex,
            environment: "mainnet".to_string(),
            outcome: arb_control_plane::execution::live::CredentialVerifyOutcome::Verified,
            authenticated: true,
            spot_ready: true,
            perp_ready: true,
            latency_ms: 1,
            balance_summary: String::new(),
            balances: std::collections::HashMap::new(),
            summary: "ok (offline fixture)".to_string(),
            detail: String::new(),
            detected_fees: None,
        },
    );
    engine.sync_registry_credentials_to_vault();
}

/// 审计项 1：模拟治理写库失败与 CAS 版本冲突 —— 内存版本绝不提前偷跑毒化，写库恢复后停用策略持久落盘、冷启动绝不复活，且 `ConfigManager` 优先从持久层水合最新配置。
#[tokio::test]
async fn governance_write_through_cas_never_poisons_memory_and_never_resurrects_on_restart() {
    let dir = std::env::temp_dir().join(format!("arb_w3b_gov_cas_{}", Uuid::new_v4()));
    let mut boot_cfg = SystemConfig::paper_sandbox_default();
    boot_cfg.seed_demo_data = false;
    let engine = ArbitrageEngine::new_with_persistence(
        ConfigManager::new_in_memory(boot_cfg),
        Some(dir.as_path()),
    );
    upsert_mainnet_account(&engine, "bn-gov-1", ExchangeId::Binance, "ak-bn-gov-1");

    let inst = StrategyInstance {
        instance_id: "inst-gov-live-1".to_string(),
        name: "Governance WriteThrough Live Test".to_string(),
        archetype: StrategyArchetype::AutoGraphTriangular,
        stage: InstanceLifecycleStage::CanaryLive,
        enabled: true,
        allocated_capital_usd: dec!(2000),
        symbols: vec!["BTC/USDT".to_string()],
        account_ids: vec!["bn-gov-1".to_string()],
        primary_account_id: Some("bn-gov-1".to_string()),
        order_notional_usd: dec!(200),
        min_net_spread_bps: dec!(6),
        ..Default::default()
    };
    let created = engine
        .rule_engine
        .upsert_instance_cas(inst, None)
        .expect("initial write-through create");
    assert!(created.enabled);
    assert_eq!(created.version, 1);

    // 1. 注入持久层写库故障：停用策略必须 Fail-Closed 报错，且内存缓存绝不提前偷跑为 enabled=false 或递增 version
    engine.db.inject_governance_write_failures(1);
    let err = engine
        .rule_engine
        .try_set_instance_enabled("inst-gov-live-1", false)
        .expect_err("DB failure must fail-closed before mutating memory");
    assert!(err.to_string().contains("injected"));
    let still_active = engine
        .rule_engine
        .get_instance("inst-gov-live-1")
        .expect("instance still exists");
    assert!(
        still_active.enabled,
        "写库失败时内存实例绝不可提前显示为已停用"
    );
    assert_eq!(
        still_active.version, 1,
        "写库失败时内存版本号绝不可提前递增导致后续 CAS 永久失步"
    );

    // 2. 模拟外部控制面实例先行提交了新版本（DB version = 5），本地持旧版本 CAS 写入必须返回冲突并自动重同步权威版本
    let mut external_v5 = still_active.clone();
    external_v5.version = 5;
    external_v5.min_net_spread_bps = dec!(9.5);
    engine
        .db
        .force_raw_persisted_instance_json_for_test(
            "inst-gov-live-1",
            &serde_json::to_string(&external_v5).unwrap(),
        )
        .expect("force persisted v5");

    let mut stale_edit = still_active.clone();
    stale_edit.min_net_spread_bps = dec!(7.0);
    let cas_err = engine
        .rule_engine
        .upsert_instance_cas(stale_edit, Some(1))
        .expect_err("stale expected_version=1 against persisted v5 must conflict");
    let conflict = cas_err
        .downcast_ref::<CasVersionConflictError>()
        .expect("must downcast to CasVersionConflictError");
    assert_eq!(conflict.expected, 1);
    assert_eq!(conflict.actual, 5);
    let resynced = engine
        .rule_engine
        .get_instance("inst-gov-live-1")
        .expect("resynced from DB");
    assert_eq!(resynced.version, 5);
    assert_eq!(resynced.min_net_spread_bps, dec!(9.5));

    // 3. 持久层恢复且版本对齐后执行停用策略：Write-Through 落盘成功，同时修改一条运行期风控配置
    let stopped = engine
        .rule_engine
        .try_set_instance_enabled("inst-gov-live-1", false)
        .expect("write-through stop succeeds")
        .expect("instance found");
    assert!(!stopped.enabled);
    assert_eq!(stopped.version, 6);

    engine
        .config_mgr
        .update_with_note(false, "operator", "persist custom risk dd", |c| {
            c.risk.max_daily_drawdown_usd = dec!(777);
            Ok(())
        })
        .expect("persist config version");

    drop(engine);

    // 4. 冷启动新进程（传入旧默认静态配置模拟本地旧 TOML）：停用策略绝不复活，且运行期配置从持久层最新快照水合
    let mut stale_static_cfg = SystemConfig::paper_sandbox_default();
    stale_static_cfg.seed_demo_data = false;
    stale_static_cfg.risk.max_daily_drawdown_usd = dec!(5000);
    let restarted = ArbitrageEngine::new_with_persistence(
        ConfigManager::new_in_memory(stale_static_cfg),
        Some(dir.as_path()),
    );
    let after_boot = restarted
        .rule_engine
        .get_instance("inst-gov-live-1")
        .expect("persisted instance loaded");
    assert!(
        !after_boot.enabled,
        "已停用的实盘策略在控制面重启后绝不允许复活开火"
    );
    assert_eq!(after_boot.version, 6);
    assert_eq!(
        restarted.config_mgr.get().risk.max_daily_drawdown_usd,
        dec!(777),
        "ConfigManager 冷启动必须优先水合持久层最新治理配置而非只读旧静态 TOML"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// 审计项 2：封死 SG / TYO 多节点 4 条租约脑裂路径（现货子账户独占不共享、吊销 NACK 冻结移交与高优围栏防挤出、带对冲仓 9ms+ RTT 粘性、数据湖超时正序）。
#[tokio::test]
async fn multi_node_sg_tyo_four_split_brain_paths_are_fenced() {
    // 路径 4：数据湖主采租约超时严禁倒挂（HEARTBEAT_TIMEOUT_MS >= LEASE_TTL_MS + 7_000）
    assert!(
        DATA_NODE_HEARTBEAT_TIMEOUT_MS >= (DATA_NODE_LEASE_TTL_MS as i64) + 7_000,
        "HEARTBEAT_TIMEOUT_MS ({DATA_NODE_HEARTBEAT_TIMEOUT_MS}) must exceed LEASE_TTL_MS ({DATA_NODE_LEASE_TTL_MS}) by >= 7s"
    );
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.seed_demo_data = false;
    cfg.execution_mode = ExecutionMode::Live;
    let engine = ArbitrageEngine::new(cfg);

    let t0 = 1_710_000_000_000i64;
    let lake_syms = vec!["BTC/USDT".to_string()];
    let make_dn_hb = |nid: &str, region: &str, zone: &str| DataNodeHeartbeatRequest {
        node_id: nid.to_string(),
        region: region.to_string(),
        zone: zone.to_string(),
        active_ws_streams: 8,
        recorded_book_frames_total: 500,
        dropped_tape_frames_total: 0,
        spool_pending_bytes: 0,
        uploaded_objects_total: 1,
        uploaded_bytes_total: 4096,
        crc64_verified_total: 1,
        upload_errors_total: 0,
        disk_used_pct: dec!(25.0),
        watermark_state: DiskWatermarkState::Normal,
        active_gbdt_generation: 0,
        feature_store_status_json: None,
        recent_objects: vec![],
        last_upload_at_ms: Some(t0),
        reference_books: vec![],
        reference_funding: vec![],
    };
    let r_tyo = engine.data_lake.ingest_heartbeat(
        make_dn_hb("data-tyo-01", "ap-northeast-1", "apne1-az1"),
        lake_syms.clone(),
        t0,
    );
    assert!(r_tyo.assigned_lease.is_some());
    let _ = engine.data_lake.ingest_heartbeat(
        make_dn_hb("data-sg-01", "ap-southeast-1", "apse1-az1"),
        lake_syms.clone(),
        t0,
    );
    let r_sg_during_ttl = engine.data_lake.ingest_heartbeat(
        make_dn_hb("data-sg-01", "ap-southeast-1", "apse1-az1"),
        lake_syms.clone(),
        t0 + (DATA_NODE_LEASE_TTL_MS as i64) + 1_000,
    );
    assert_eq!(
        r_sg_during_ttl
            .assigned_lease
            .as_ref()
            .unwrap()
            .assigned_exchanges
            .len(),
        3,
        "旧主节点本地 TTL 刚到期但尚未满控制面安全超时窗口前，严禁提前接管对方 3 所形成双主"
    );
    let r_sg_after_timeout = engine.data_lake.ingest_heartbeat(
        make_dn_hb("data-sg-01", "ap-southeast-1", "apse1-az1"),
        lake_syms,
        t0 + DATA_NODE_HEARTBEAT_TIMEOUT_MS + 500,
    );
    assert_eq!(
        r_sg_after_timeout
            .assigned_lease
            .as_ref()
            .unwrap()
            .assigned_exchanges
            .len(),
        6,
        "满 HEARTBEAT_TIMEOUT_MS 后方可安全接管全部 6 所"
    );

    // 路径 1：现货子账户池仅 1 个物理账户时，SG 与 TYO 两节点上的纯现货策略绝不共享同一现货账户
    upsert_mainnet_account(&engine, "bn-spot-single", ExchangeId::Binance, "ak-spot-1");
    upsert_mainnet_account(&engine, "okx-spot-single", ExchangeId::Okx, "ak-okx-1");

    engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-sg-01".into(),
                hostname: "sg".into(),
                region: "ap-southeast-1".into(),
                zone: "apse1-az1".into(),
                listen_addr: "10.0.1.10:9091".into(),
                worker_shards: 4,
                venue_latencies: vec![
                    VenueLatencyProbe {
                        exchange: ExchangeId::Binance,
                        rtt_ms: 4,
                    },
                    VenueLatencyProbe {
                        exchange: ExchangeId::Okx,
                        rtt_ms: 6,
                    },
                ],
                tags: vec!["spot".into(), "perp".into(), "perp-leverage-v1".into()],
                binary_version: "1.0.0".into(),
            },
            &engine,
        )
        .expect("register sg");
    engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-tyo-01".into(),
                hostname: "tyo".into(),
                region: "ap-northeast-1".into(),
                zone: "apne1-az1".into(),
                listen_addr: "10.0.2.10:9091".into(),
                worker_shards: 4,
                venue_latencies: vec![
                    VenueLatencyProbe {
                        exchange: ExchangeId::Binance,
                        rtt_ms: 15,
                    },
                    VenueLatencyProbe {
                        exchange: ExchangeId::Okx,
                        rtt_ms: 16,
                    },
                ],
                tags: vec!["spot".into(), "perp".into(), "perp-leverage-v1".into()],
                binary_version: "1.0.0".into(),
            },
            &engine,
        )
        .expect("register tyo");

    let mut spot_a = StrategyInstance {
        instance_id: "inst-pure-spot-sg".into(),
        name: "Pure Spot Triangular SG".into(),
        archetype: StrategyArchetype::AutoGraphTriangular,
        stage: InstanceLifecycleStage::CanaryLive,
        enabled: true,
        allocated_capital_usd: dec!(1000),
        symbols: vec!["BTC/USDT".into()],
        account_ids: vec!["bn-spot-single".into()],
        primary_account_id: Some("bn-spot-single".into()),
        order_notional_usd: dec!(100),
        activated_at_ms: 100,
        ..Default::default()
    };
    spot_a.normalize_account_roles(Some(&engine.account_registry));
    engine
        .rule_engine
        .upsert_instance_cas(spot_a, None)
        .unwrap();

    let mut spot_b = StrategyInstance {
        instance_id: "inst-pure-spot-tyo".into(),
        name: "Pure Spot Triangular TYO".into(),
        archetype: StrategyArchetype::AutoGraphTriangular,
        stage: InstanceLifecycleStage::CanaryLive,
        enabled: true,
        allocated_capital_usd: dec!(1000),
        symbols: vec!["ETH/USDT".into()],
        account_ids: vec!["bn-spot-single".into()],
        primary_account_id: Some("bn-spot-single".into()),
        order_notional_usd: dec!(100),
        activated_at_ms: 200,
        ..Default::default()
    };
    spot_b.normalize_account_roles(Some(&engine.account_registry));
    engine
        .rule_engine
        .upsert_instance_cas(spot_b, None)
        .unwrap();

    let _ = engine.reconcile_subscriptions();
    engine
        .fleet
        .assign_strategy(
            AssignStrategyNodeRequest {
                instance_id: "inst-pure-spot-sg".into(),
                placement_policy: TypesPolicy::ManualPin,
                target_node_id: Some("worker-sg-01".into()),
            },
            &engine,
        )
        .unwrap();
    engine
        .fleet
        .assign_strategy(
            AssignStrategyNodeRequest {
                instance_id: "inst-pure-spot-tyo".into(),
                placement_policy: TypesPolicy::ManualPin,
                target_node_id: Some("worker-tyo-01".into()),
            },
            &engine,
        )
        .unwrap();
    let _ = engine.reconcile_subscriptions();

    let conflicts = engine.fleet.strategy_pool_conflicts(&engine);
    assert!(
        conflicts
            .iter()
            .any(|c| c.instance_id == "inst-pure-spot-tyo" && c.fully_blocked),
        "现货子账户池耗尽时第二个策略必须 Fail-Closed 阻断并输出 pool_conflicts: {conflicts:?}"
    );

    let sg_pre = engine
        .fleet
        .heartbeat_worker(
            make_worker_hb(
                "worker-sg-01",
                vec![VenueLatencyProbe {
                    exchange: ExchangeId::Binance,
                    rtt_ms: 4,
                }],
                vec![],
            ),
            &engine,
        )
        .unwrap();
    let initial_acks: Vec<WorkerControlCommandAck> = sg_pre
        .control_commands
        .iter()
        .filter_map(|c| match c {
            WorkerControlCommand::RevokeStrategyLease {
                command_id,
                instance_id,
                revoked_lease_epoch,
                ..
            } => Some(WorkerControlCommandAck {
                command_id: *command_id,
                node_id: "worker-sg-01".into(),
                node_lease_epoch: sg_pre.node_lease_epoch,
                instance_id: Some(instance_id.clone()),
                revoked_lease_epoch: Some(*revoked_lease_epoch),
                success: true,
                closed_legs_count: 0,
                canceled_orders_count: 0,
                message: "initial placement handoff ack".into(),
                completed_at_ms: Utc::now().timestamp_millis(),
            }),
            _ => None,
        })
        .collect();
    let sg_sync = engine
        .fleet
        .heartbeat_worker(
            make_worker_hb(
                "worker-sg-01",
                vec![VenueLatencyProbe {
                    exchange: ExchangeId::Binance,
                    rtt_ms: 4,
                }],
                initial_acks,
            ),
            &engine,
        )
        .unwrap();
    let tyo_sync = engine
        .fleet
        .heartbeat_worker(
            make_worker_hb(
                "worker-tyo-01",
                vec![VenueLatencyProbe {
                    exchange: ExchangeId::Binance,
                    rtt_ms: 15,
                }],
                vec![],
            ),
            &engine,
        )
        .unwrap();
    let sg_has_bn = sg_sync
        .runtime_config
        .as_ref()
        .unwrap()
        .account_credentials
        .contains_key("bn-spot-single");
    let tyo_has_bn = tyo_sync
        .runtime_config
        .as_ref()
        .unwrap()
        .account_credentials
        .contains_key("bn-spot-single");
    assert!(
        sg_has_bn ^ tyo_has_bn,
        "单一物理现货子账户凭据严禁同时下发至 SG ({sg_has_bn}) 与 TYO ({tyo_has_bn}) 两个节点"
    );
    let tyo_lease = tyo_sync
        .assigned_leases
        .iter()
        .find(|l| l.instance_id == "inst-pure-spot-tyo")
        .unwrap();
    assert!(
        tyo_lease.symbols.is_empty() && tyo_lease.account_ids.is_empty(),
        "未抢占到独占现货账户的节点租约必须清空开仓币对与回退账户 ID"
    );

    // 清理第二个冲突现货策略，测试路径 2（RevokeStrategyLease NACK 阻塞移交 + 围栏指令防挤出）
    let _ = engine.rule_engine.delete_instance("inst-pure-spot-tyo");
    let _ = engine.reconcile_subscriptions();

    // 将 inst-pure-spot-sg 从 SG 迁移至 TYO
    engine
        .fleet
        .assign_strategy(
            AssignStrategyNodeRequest {
                instance_id: "inst-pure-spot-sg".into(),
                placement_policy: TypesPolicy::ManualPin,
                target_node_id: Some("worker-tyo-01".into()),
            },
            &engine,
        )
        .unwrap();

    // 向 SG 洪泛 64 条低优 ResetP99Sandbox 指令，验证 RevokeStrategyLease 绝不被挤出队列
    for idx in 0..64 {
        engine.fleet.enqueue_worker_command(
            "worker-sg-01",
            WorkerControlCommand::ResetP99Sandbox {
                command_id: Uuid::new_v4(),
                sandbox_id: format!("flood-sandbox-{idx}"),
                reason: "queue flood test".into(),
            },
        );
    }

    let sg_revoking = engine
        .fleet
        .heartbeat_worker(make_worker_hb("worker-sg-01", vec![], vec![]), &engine)
        .unwrap();
    let revoke_cmd_id = sg_revoking
        .control_commands
        .iter()
        .find_map(|c| match c {
            WorkerControlCommand::RevokeStrategyLease {
                command_id,
                instance_id,
                ..
            } if instance_id == "inst-pure-spot-sg" => Some(*command_id),
            _ => None,
        })
        .expect("RevokeStrategyLease must never be evicted by ResetP99Sandbox queue flood");

    // TYO 在 SG 确认前绝不可提前拿到租约
    let tyo_waiting = engine
        .fleet
        .heartbeat_worker(make_worker_hb("worker-tyo-01", vec![], vec![]), &engine)
        .unwrap();
    assert!(
        tyo_waiting
            .assigned_leases
            .iter()
            .all(|l| l.instance_id != "inst-pure-spot-sg"),
        "旧节点尚未确认围栏撤单前绝不允许向新节点放行租约"
    );

    // SG 回报 ack.success = false：移交必须继续保持阻塞，且控制面自动重入队新 RevokeStrategyLease
    let sg_after_nack = engine
        .fleet
        .heartbeat_worker(
            make_worker_hb(
                "worker-sg-01",
                vec![],
                vec![WorkerControlCommandAck {
                    command_id: revoke_cmd_id,
                    node_id: "worker-sg-01".into(),
                    node_lease_epoch: sg_revoking.node_lease_epoch,
                    instance_id: Some("inst-pure-spot-sg".into()),
                    revoked_lease_epoch: None,
                    success: false,
                    closed_legs_count: 0,
                    canceled_orders_count: 0,
                    message: "exchange cancel timeout".into(),
                    completed_at_ms: Utc::now().timestamp_millis(),
                }],
            ),
            &engine,
        )
        .unwrap();
    assert!(
        sg_after_nack.control_commands.iter().all(|c| !matches!(
            c,
            WorkerControlCommand::RevokeStrategyLease { instance_id, .. }
                if instance_id == "inst-pure-spot-sg"
        )),
        "NACK on RevokeStrategyLease MUST apply exponential backoff (>=250ms) instead of immediate 0ms storm"
    );

    let tyo_still_blocked = engine
        .fleet
        .heartbeat_worker(make_worker_hb("worker-tyo-01", vec![], vec![]), &engine)
        .unwrap();
    assert!(
        tyo_still_blocked
            .assigned_leases
            .iter()
            .all(|l| l.instance_id != "inst-pure-spot-sg"),
        "ack.success == false 时租约移交必须严格保持冻结，严禁放行新节点双下"
    );

    std::thread::sleep(std::time::Duration::from_millis(270));
    let sg_retry_due = engine
        .fleet
        .heartbeat_worker(make_worker_hb("worker-sg-01", vec![], vec![]), &engine)
        .unwrap();
    let retry_revoke_id = sg_retry_due
        .control_commands
        .iter()
        .find_map(|c| match c {
            WorkerControlCommand::RevokeStrategyLease {
                command_id,
                instance_id,
                cancel_resting_orders,
                ..
            } if instance_id == "inst-pure-spot-sg" && *cancel_resting_orders => Some(*command_id),
            _ => None,
        })
        .expect("After 250ms backoff window elapses, RevokeStrategyLease retry must dispatch");
    assert_ne!(retry_revoke_id, revoke_cmd_id);

    // SG 回报 ack.success = true 后，TYO 正式获批接管租约
    let _ = engine
        .fleet
        .heartbeat_worker(
            make_worker_hb(
                "worker-sg-01",
                vec![],
                vec![WorkerControlCommandAck {
                    command_id: retry_revoke_id,
                    node_id: "worker-sg-01".into(),
                    node_lease_epoch: sg_after_nack.node_lease_epoch,
                    instance_id: Some("inst-pure-spot-sg".into()),
                    revoked_lease_epoch: None,
                    success: true,
                    closed_legs_count: 0,
                    canceled_orders_count: 1,
                    message: "all resting orders cancelled & lease fenced".into(),
                    completed_at_ms: Utc::now().timestamp_millis(),
                }],
            ),
            &engine,
        )
        .unwrap();
    let tyo_released = engine
        .fleet
        .heartbeat_worker(make_worker_hb("worker-tyo-01", vec![], vec![]), &engine)
        .unwrap();
    assert!(
        tyo_released
            .assigned_leases
            .iter()
            .any(|l| l.instance_id == "inst-pure-spot-sg"),
        "旧节点 ack.success == true 后新节点应顺利接管租约"
    );

    // 路径 3：带仓双腿对冲策略（SpatialCrossCex）在 >9ms 跨国 RTT 抖动下严格保持在仓节点粘性不热迁移
    let mut hedged_inst = StrategyInstance {
        instance_id: "inst-hedged-sticky".into(),
        name: "Cross-CEX Spatial Sticky".into(),
        archetype: StrategyArchetype::SpatialTakerTaker,
        stage: InstanceLifecycleStage::CanaryLive,
        enabled: true,
        allocated_capital_usd: dec!(2000),
        symbols: vec!["SOL/USDT".into()],
        account_ids: vec!["bn-spot-single".into(), "okx-spot-single".into()],
        primary_account_id: Some("bn-spot-single".into()),
        target_account_ids: vec!["okx-spot-single".into()],
        order_notional_usd: dec!(150),
        ..Default::default()
    };
    hedged_inst.normalize_account_roles(Some(&engine.account_registry));
    engine
        .rule_engine
        .upsert_instance_cas(hedged_inst, None)
        .unwrap();
    let _ = engine.reconcile_subscriptions();

    let initial_owner = engine
        .fleet
        .snapshot(&engine)
        .assignments
        .into_iter()
        .find(|a| a.instance_id == "inst-hedged-sticky")
        .and_then(|a| a.assigned_node_id)
        .expect("assigned to lowest-RTT node (worker-sg-01)");
    assert_eq!(initial_owner, "worker-sg-01");

    // 标记该双腿对冲策略持有在途活跃仓位，随后翻转 SG 与 TYO 的 RTT（SG 恶化至 28ms，TYO 降至 3ms，差值 25ms > 8ms）
    engine
        .fleet
        .set_instance_in_position_sticky("inst-hedged-sticky", true);
    let _ = engine
        .fleet
        .heartbeat_worker(
            make_worker_hb(
                "worker-sg-01",
                vec![
                    VenueLatencyProbe {
                        exchange: ExchangeId::Binance,
                        rtt_ms: 28,
                    },
                    VenueLatencyProbe {
                        exchange: ExchangeId::Okx,
                        rtt_ms: 30,
                    },
                ],
                vec![],
            ),
            &engine,
        )
        .unwrap();
    let _ = engine
        .fleet
        .heartbeat_worker(
            make_worker_hb(
                "worker-tyo-01",
                vec![
                    VenueLatencyProbe {
                        exchange: ExchangeId::Binance,
                        rtt_ms: 3,
                    },
                    VenueLatencyProbe {
                        exchange: ExchangeId::Okx,
                        rtt_ms: 4,
                    },
                ],
                vec![],
            ),
            &engine,
        )
        .unwrap();
    let owner_during_pos = engine
        .fleet
        .snapshot(&engine)
        .assignments
        .into_iter()
        .find(|a| a.instance_id == "inst-hedged-sticky")
        .and_then(|a| a.assigned_node_id);
    assert_eq!(
        owner_during_pos.as_deref(),
        Some("worker-sg-01"),
        "持有活跃对冲仓期间严禁因跨国 RTT 波动触发跨国热迁移导致仓位与本地 WAL 分裂"
    );
}

/// 审计项 3：实盘 `(account_id, exchange)` 现货+合约闭环对账（正常成交不误熔断、外部丢币立即吊销租约+撤单、外部人工划转在途 NAV 保护防误熔断）。
#[tokio::test]
async fn live_reconciliation_closed_loop_and_external_inflight_nav_protection() {
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.seed_demo_data = false;
    cfg.execution_mode = ExecutionMode::Live;
    cfg.risk.max_daily_drawdown_usd = dec!(500);
    let engine = ArbitrageEngine::new(cfg);
    let now_ms = Utc::now().timestamp_millis();

    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        dec!(59999),
        dec!(60001),
        now_ms,
    ));
    engine.store.update_book(make_book(
        ExchangeId::Okx,
        "BTC/USDT",
        InstrumentType::Spot,
        dec!(59999),
        dec!(60001),
        now_ms,
    ));

    upsert_mainnet_account(&engine, "bn-recon-1", ExchangeId::Binance, "ak-recon-bn");
    upsert_mainnet_account(&engine, "okx-recon-1", ExchangeId::Okx, "ak-recon-okx");

    let mut inst = StrategyInstance {
        instance_id: "inst-live-recon-1".into(),
        name: "Live Reconciliation Strategy".into(),
        archetype: StrategyArchetype::AutoGraphTriangular,
        stage: InstanceLifecycleStage::CanaryLive,
        enabled: true,
        allocated_capital_usd: dec!(5000),
        symbols: vec!["BTC/USDT".into()],
        account_ids: vec!["bn-recon-1".into()],
        primary_account_id: Some("bn-recon-1".into()),
        order_notional_usd: dec!(200),
        ..Default::default()
    };
    inst.normalize_account_roles(Some(&engine.account_registry));
    engine.rule_engine.upsert_instance_cas(inst, None).unwrap();

    let reg_sync = engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-sg-recon".into(),
                hostname: "sg-recon".into(),
                region: "ap-southeast-1".into(),
                zone: "apse1-az1".into(),
                listen_addr: "10.0.1.20:9091".into(),
                worker_shards: 2,
                venue_latencies: vec![VenueLatencyProbe {
                    exchange: ExchangeId::Binance,
                    rtt_ms: 3,
                }],
                tags: vec!["spot".into(), "perp".into(), "perp-leverage-v1".into()],
                binary_version: "1.0.0".into(),
            },
            &engine,
        )
        .unwrap();
    let node_epoch = reg_sync.node_lease_epoch;
    let lease_epoch = reg_sync
        .assigned_leases
        .iter()
        .find(|l| l.instance_id == "inst-live-recon-1")
        .map(|l| l.lease_epoch)
        .expect("lease assigned");

    // 1. 首轮权威水合：Binance 10,000 USDT，OKX 10,000 USDT（建立 $20,000 净值基线）
    let scope = Scope::default();
    let _ = engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "reconciler-01".into(),
            reported_at_ms: now_ms,
            active_account_ids: vec!["bn-recon-1".into(), "okx-recon-1".into()],
            settlement_scope: scope.clone(),
            accounts: vec![
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "bn-recon-1".into(),
                        exchange: ExchangeId::Binance,
                        synced_at_ms: now_ms,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: None,
                        perp_equity_usd: None,
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    settlement: None,
                    spot_balances: Some(HashMap::from([(
                        "USDT".to_string(),
                        dec!(10000),
                    )])),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    detected_fees: None,
                },
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "okx-recon-1".into(),
                        exchange: ExchangeId::Okx,
                        synced_at_ms: now_ms,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: None,
                        perp_equity_usd: None,
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    settlement: None,
                    spot_balances: Some(HashMap::from([(
                        "USDT".to_string(),
                        dec!(10000),
                    )])),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    detected_fees: None,
                },
            ],
            trigger_catalog_sync: false,
        })
        .await;
    assert_eq!(engine.evaluate_protected_nav_drawdown_usd(), Decimal::ZERO);

    // 2. Live 模式下 Worker 正常上报一笔 $600 买单成交（买 0.01 BTC，花 600 USDT）：
    //    控制面期望账本必须同步推进至 (9400 USDT, 0.01 BTC)，下一轮对账绝不误判为漂移！
    let fill_report = ExecutionReport {
        schema_version: CURRENT_SCHEMA_VERSION,
        execution_instance_id: Some("inst-live-recon-1".into()),
        execution_id: Uuid::new_v4(),
        opportunity_id: Uuid::new_v4(),
        round_trip_id: Uuid::new_v4(),
        execution_role: ExecutionRole::Atomic,
        cost_model_version: None,
        strategy: StrategyKind::Triangular,
        summary: "Live spot buy 0.01 BTC".into(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(600),
        calibrated_ev_usd: None,
        realized_pnl_usd: Decimal::ZERO,
        total_fees_usd: Decimal::ZERO,
        leg_results: vec![LegExecutionResult {
            leg_index: 0,
            client_order_id: "cid-0".into(),
            exchange: ExchangeId::Binance,
            account_id: Some("bn-recon-1".into()),
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Spot,
            side: Side::Buy,
            requested_qty: dec!(0.01),
            filled_qty: dec!(0.01),
            avg_fill_price: dec!(60000),
            fee_usd: Decimal::ZERO,
            authoritative_fee_usd: Some(Decimal::ZERO),
            fee_in_base_qty: Decimal::ZERO,
            quote_to_usd_fx: Some(Decimal::ONE),
            success: true,
            is_rollback: false,
            certainty: OrderDeliveryCertainty::Confirmed,
            exchange_order_id: Some("ord-bn-1001".into()),
            error: None,
            latency_us: 1200,
            execution_microstructure: None,
        }],
        rollback_results: vec![],
        total_latency_us: 1200,
        timestamp_ms: now_ms + 500,
        notes: format!("lease_epoch={lease_epoch}"),
    };
    let tel_ack = engine.fleet.ingest_worker_telemetry(
        WorkerTelemetryPushRequest {
            node_id: "worker-sg-recon".into(),
            node_lease_epoch: node_epoch,
            opportunities: vec![],
            executions: vec![fill_report],
            realized_pnl_usd: Decimal::ZERO,
            current_exposure_usd: Decimal::ZERO,
            processed_ticks_total: 100,
            active_ws_streams: 2,
            command_acks: vec![],
        },
        &engine,
    );
    assert!(tel_ack.ok && !tel_ack.stale_lease_fenced);

    let _ = engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "reconciler-01".into(),
            reported_at_ms: now_ms + 1_000,
            active_account_ids: vec!["bn-recon-1".into(), "okx-recon-1".into()],
            settlement_scope: scope.clone(),
            accounts: vec![
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "bn-recon-1".into(),
                        exchange: ExchangeId::Binance,
                        synced_at_ms: now_ms + 1_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: None,
                        perp_equity_usd: None,
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    settlement: None,
                    spot_balances: Some(HashMap::from([
                        ("USDT".to_string(), dec!(9400)),
                        ("BTC".to_string(), dec!(0.01)),
                    ])),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    detected_fees: None,
                },
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "okx-recon-1".into(),
                        exchange: ExchangeId::Okx,
                        synced_at_ms: now_ms + 1_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: None,
                        perp_equity_usd: None,
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    settlement: None,
                    spot_balances: Some(HashMap::from([(
                        "USDT".to_string(),
                        dec!(10000),
                    )])),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    detected_fees: None,
                },
            ],
            trigger_catalog_sync: false,
        })
        .await;
    let inst_after_normal_fill = engine
        .rule_engine
        .get_instance("inst-live-recon-1")
        .unwrap();
    assert!(
        !inst_after_normal_fill.pause_new_orders,
        "Live 正常实盘成交已被幂等计入期望基线，绝不可误判为对账漂移冻结策略"
    );

    // 3. 实盘跨所人工调仓登记 `ExternalInFlightTransfer`（3,000 USDT 从 Binance 提往 OKX）：
    //    在途期间源所余额减少 3,000 USDT 绝不误触发全局日回撤 Kill-Switch（阈值 $500）或对账漂移！
    let bearer = login_super_admin_bearer(&engine, "sa_treasury").await;
    let app = build_router(engine.clone());
    let tx_res = app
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
                        "amount": "3000",
                        "chain": "TRC20",
                        "register_inflight_nav_guard": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tx_res.status(), StatusCode::OK);
    let tx_body: Value =
        serde_json::from_slice(&to_bytes(tx_res.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(tx_body["zero_withdraw_key_policy"], true);
    assert_eq!(tx_body["inflight_nav_registered"], true);
    assert!(tx_body["transfer_id"].as_str().is_some());
    assert!(tx_body["expires_at_ms"].as_i64().unwrap() > now_ms);

    // 模拟人工冷控制台提币后 Binance 扣减 3,000 USDT（9400 -> 6400），OKX 尚未到账
    let _ = engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "reconciler-01".into(),
            reported_at_ms: now_ms + 2_000,
            active_account_ids: vec!["bn-recon-1".into(), "okx-recon-1".into()],
            settlement_scope: scope.clone(),
            accounts: vec![
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "bn-recon-1".into(),
                        exchange: ExchangeId::Binance,
                        synced_at_ms: now_ms + 2_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: None,
                        perp_equity_usd: None,
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    settlement: None,
                    spot_balances: Some(HashMap::from([
                        ("USDT".to_string(), dec!(6400)),
                        ("BTC".to_string(), dec!(0.01)),
                    ])),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    detected_fees: None,
                },
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "okx-recon-1".into(),
                        exchange: ExchangeId::Okx,
                        synced_at_ms: now_ms + 2_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: None,
                        perp_equity_usd: None,
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    settlement: None,
                    spot_balances: Some(HashMap::from([(
                        "USDT".to_string(),
                        dec!(10000),
                    )])),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    detected_fees: None,
                },
            ],
            trigger_catalog_sync: false,
        })
        .await;
    assert!(
        !engine.risk_engine.is_circuit_breaker_active(),
        "有效期内已登记 ExternalInFlightTransfer 必须纳入受保护在途 NAV，严禁误触发日回撤 Kill-Switch"
    );
    assert!(
        !engine
            .rule_engine
            .get_instance("inst-live-recon-1")
            .unwrap()
            .pause_new_orders,
        "已登记外部在途划转额度内的源所扣款严禁误触发对账漂移冻结"
    );

    // 4. 注入真实未归因外部丢币（Binance 再凭空少 1,200 USDT：6400 -> 5200）：
    //    必须先对账检出漂移再覆盖快照，当场触发 ReconciliationDriftFreeze + 吊销 Worker 租约 + 下发撤单指令！
    let _ = engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "reconciler-01".into(),
            reported_at_ms: now_ms + 3_000,
            active_account_ids: vec!["bn-recon-1".into(), "okx-recon-1".into()],
            settlement_scope: scope.clone(),
            accounts: vec![
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "bn-recon-1".into(),
                        exchange: ExchangeId::Binance,
                        synced_at_ms: now_ms + 3_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: None,
                        perp_equity_usd: None,
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    settlement: None,
                    spot_balances: Some(HashMap::from([
                        ("USDT".to_string(), dec!(5200)),
                        ("BTC".to_string(), dec!(0.01)),
                    ])),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    detected_fees: None,
                },
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "okx-recon-1".into(),
                        exchange: ExchangeId::Okx,
                        synced_at_ms: now_ms + 3_000,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: None,
                        perp_equity_usd: None,
                        perp_initial_margin_usd: None,
                        positions: vec![],
                        orders: vec![],
                        trades: vec![],
                    },
                    settlement: None,
                    spot_balances: Some(HashMap::from([(
                        "USDT".to_string(),
                        dec!(10000),
                    )])),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    detected_fees: None,
                },
            ],
            trigger_catalog_sync: false,
        })
        .await;

    let frozen_inst = engine
        .rule_engine
        .get_instance("inst-live-recon-1")
        .unwrap();
    assert!(frozen_inst.pause_new_orders);
    assert_eq!(
        frozen_inst.pause_new_orders_cause,
        Some(PauseNewOrdersCause::ReconciliationDriftFreeze),
        "真实账实漂移必须触发 ReconciliationDriftFreeze"
    );

    let worker_sync = engine
        .fleet
        .heartbeat_worker(make_worker_hb("worker-sg-recon", vec![], vec![]), &engine)
        .unwrap();
    assert!(
        worker_sync
            .assigned_leases
            .iter()
            .all(|l| l.instance_id != "inst-live-recon-1"),
        "触发 ReconciliationDriftFreeze 后必须当场自动撤回关联 Worker 策略租约"
    );
    let has_revoke = worker_sync.control_commands.iter().any(|c| {
        matches!(
            c,
            WorkerControlCommand::RevokeStrategyLease {
                instance_id,
                cancel_resting_orders: true,
                ..
            } if instance_id == "inst-live-recon-1"
        )
    });
    let has_cancel_unwind = worker_sync.control_commands.iter().any(|c| {
        matches!(
            c,
            WorkerControlCommand::UnwindPositions {
                instance_id: Some(id),
                close_perp: false,
                liquidate_spot: false,
                ..
            } if id == "inst-live-recon-1"
        )
    });
    assert!(
        has_revoke && has_cancel_unwind,
        "账实漂移熔断必须同时下发 RevokeStrategyLease(cancel_resting_orders=true) 与 UnwindPositions(cancel): {:?}",
        worker_sync.control_commands
    );
}

/// 审计项 4 & 5：Hyperliquid 独立金库主钥域物理隔离、六所提币权限 Fail-Closed、顶层单调水位信封与后台开关全贯通。
#[tokio::test]
async fn hyperliquid_vault_isolation_six_venue_fail_closed_watermark_and_admin_switches() {
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.seed_demo_data = false;
    let engine = ArbitrageEngine::new(cfg);

    // Hyperliquid 密钥域物理隔离：L1 主钥仅可装入 `TreasuryVaultMaster` 隔离金库槽位，交易账户只允许 API Wallet Agent 子密钥
    let raw_pk = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    let signer = HyperliquidEip712Signer::from_private_key_hex(raw_pk).unwrap();
    let master_addr = signer.address_hex().to_string();
    assert!(is_hyperliquid_l1_master_private_key(&master_addr, raw_pk));

    let isolated_addr = engine
        .treasury
        .hlp_vault
        .provision_isolated_vault_master_key(&master_addr, raw_pk)
        .expect("provision isolated TreasuryVaultMaster slot");
    assert_eq!(isolated_addr, master_addr);
    assert_eq!(
        engine.treasury.hlp_vault.isolated_vault_key_scope(),
        Some(KeyPrivilegeScope::TreasuryVaultMaster)
    );

    // 同一把 L1 主钥若试图通过旧 `/api/admin/credentials` 或 `AccountRegistry` 作为交易账户入库，必须严厉拒绝！
    let bearer = login_super_admin_bearer(&engine, "sa_switches").await;
    let app = build_router(engine.clone());
    let hl_cred_blocked = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/credentials")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(
                    json!({
                        "hyperliquid_key": master_addr,
                        "hyperliquid_secret": raw_pk
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(hl_cred_blocked.status(), StatusCode::BAD_REQUEST);

    // 而使用独立主钱包地址 + API Wallet Agent 子密钥（地址与签名公钥不等）可正常入库交易账户池
    upsert_mainnet_account(
        &engine,
        "hl-agent-sub",
        ExchangeId::Hyperliquid,
        "0x1111111111111111111111111111111111111111",
    );
    upsert_mainnet_account(&engine, "bn-sw-1", ExchangeId::Binance, "ak-bn-sw-1");

    // 3. 顶层单调水位信封（DashboardStatePayload + ws_scope _partial + _heartbeat）
    let snap1 = engine.dashboard_snapshot();
    let snap2 = engine.dashboard_snapshot();
    assert!(!snap1.boot_epoch_id.is_empty());
    assert_eq!(snap1.boot_epoch_id, snap2.boot_epoch_id);
    assert!(snap2.snapshot_seq > snap1.snapshot_seq);
    assert!(snap2.generated_at_ms >= snap1.generated_at_ms);

    let full_json = Arc::new(serde_json::to_string(&snap2).unwrap());
    let cache = RwLock::new(ws_scope::ScopedSnapshotFrameCache::default());
    let mut cursor = ws_scope::WsScopedCursor::new(Some("adm-overview".into()));
    let partial = cursor
        .build_immediate_frame_cached(&full_json, &cache, snap2.generated_at_ms)
        .expect("partial frame");
    let partial_val: Value = serde_json::from_str(&partial).unwrap();
    assert_eq!(partial_val["_partial"], true);
    assert_eq!(partial_val["boot_epoch_id"], snap2.boot_epoch_id);
    assert_eq!(partial_val["snapshot_seq"], snap2.snapshot_seq);
    assert_eq!(partial_val["generated_at_ms"], snap2.generated_at_ms);
    assert!(partial_val.get("exchange_ledger").is_some());
    assert!(partial_val.get("waterfall").is_some());

    let hb = cursor
        .build_idle_heartbeat_if_due(
            &snap2.boot_epoch_id,
            snap2.snapshot_seq,
            snap2.generated_at_ms + ws_scope::WS_HEARTBEAT_INTERVAL_MS,
        )
        .expect("3s heartbeat due");
    let hb_val: Value = serde_json::from_str(&hb).unwrap();
    assert_eq!(hb_val["_heartbeat"], true);
    assert_eq!(hb_val["boot_epoch_id"], snap2.boot_epoch_id);
    assert_eq!(hb_val["snapshot_seq"], snap2.snapshot_seq);

    // 4. 验证后台开关全贯通至 `WorkerRuntimeConfigSync` / `WorkerControlCommand`
    engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-sg-sw".into(),
                hostname: "sg-sw".into(),
                region: "ap-southeast-1".into(),
                zone: "apse1-az1".into(),
                listen_addr: "10.0.1.30:9091".into(),
                worker_shards: 2,
                venue_latencies: vec![VenueLatencyProbe {
                    exchange: ExchangeId::Binance,
                    rtt_ms: 3,
                }],
                tags: vec!["spot".into(), "perp".into(), "perp-leverage-v1".into()],
                binary_version: "1.0.0".into(),
            },
            &engine,
        )
        .unwrap();

    // (a) POST /api/admin/rules/instances 传 enabled: false 直接以停用态落库（绝不先开后关），并携带自定义 params
    let create_disabled = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/rules/instances")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(
                    json!({
                        "instance_id": "inst-created-disabled",
                        "name": "Created Disabled Strategy",
                        "archetype": "auto_graph_triangular",
                        "stage": "canary_live",
                        "enabled": false,
                        "symbols": ["BTC/USDT"],
                        "account_ids": ["bn-sw-1"],
                        "params": { "alpha_window_ms": "1500" }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_disabled.status(), StatusCode::OK);
    let saved_inst = engine
        .rule_engine
        .get_instance("inst-created-disabled")
        .unwrap();
    assert!(!saved_inst.enabled);
    assert_eq!(
        saved_inst
            .params
            .get("alpha_window_ms")
            .and_then(Value::as_str),
        Some("1500")
    );

    // 启用该实例后，instance_params 应自动进入 WorkerRuntimeConfigSync
    engine
        .rule_engine
        .try_set_instance_enabled("inst-created-disabled", true)
        .unwrap();
    let _ = engine.reconcile_subscriptions();

    // (b) PUT /api/admin/subscriptions/config、PUT /api/admin/catalog/spec、PUT /api/admin/cluster/shards、POST /api/admin/cluster/sandbox/:id/reset
    let sub_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/subscriptions/config")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(
                    json!({
                        "default_depth_tier": "l2_top20",
                        "default_push_speed": "ms100",
                        "max_streams_per_ws_shard": 48,
                        "subscribe_batch_size": 12,
                        "subscribe_batch_interval_ms": 200,
                        "auto_prune_unused_topics": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sub_res.status(), StatusCode::OK);

    let spec_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/catalog/spec")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(
                    json!({
                        "exchange": "binance",
                        "symbol": "BTC/USDT",
                        "instrument": "perp",
                        "base_asset": "BTC",
                        "quote_asset": "USDT",
                        "price_tick": "0.10",
                        "qty_step": "0.001",
                        "min_qty": "0.001",
                        "min_notional_usd": "5",
                        "contract_multiplier": "1",
                        "funding_interval_hours": 4,
                        "deposit_enabled": true,
                        "withdraw_enabled": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(spec_res.status(), StatusCode::OK);

    let shards_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/cluster/shards")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(json!({ "worker_shards": 6 }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(shards_res.status(), StatusCode::OK);

    let reset_sb_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/cluster/sandbox/core-spatial/reset")
                .header("authorization", &bearer)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reset_sb_res.status(), StatusCode::OK);

    // (c) Paper 模式下 POST /api/admin/treasury/macro-hedge/sync 指定 hedge_exchange = bybit
    let mh_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/treasury/macro-hedge/sync")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(json!({ "hedge_exchange": "bybit" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mh_res.status(), StatusCode::OK);
    let mh_body: Value =
        serde_json::from_slice(&to_bytes(mh_res.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(mh_body["macro_hedge"]["hedge_exchange"], "bybit");

    // 核验 Worker 同步载荷已完整收到 subscription_governor、catalog_spec_overrides、target_worker_shards、instance_params 与 ResetP99Sandbox
    let sync = engine
        .fleet
        .heartbeat_worker(make_worker_hb("worker-sg-sw", vec![], vec![]), &engine)
        .unwrap();
    let rt = sync.runtime_config.expect("runtime_config");
    assert_eq!(rt.target_worker_shards, Some(6));
    assert_eq!(
        rt.subscription_governor
            .as_ref()
            .map(|s| s.max_streams_per_ws_shard),
        Some(48)
    );
    assert!(rt
        .catalog_spec_overrides
        .iter()
        .any(|o| o.exchange == ExchangeId::Binance && o.funding_interval_hours == 4));
    assert_eq!(
        rt.instance_params
            .get("inst-created-disabled")
            .and_then(|m| m.get("alpha_window_ms"))
            .and_then(Value::as_str),
        Some("1500")
    );
    assert!(sync.control_commands.iter().any(|c| matches!(
        c,
        WorkerControlCommand::ResetP99Sandbox { sandbox_id, .. } if sandbox_id == "core-spatial"
    )));

    // (d) Parquet 下载接口一次性 `?ticket=` 鉴权（首次通过鉴权不返 401，重放同一 ticket 立即 401）
    let tkt_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/ws-ticket")
                .header("authorization", &bearer)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tkt_res.status(), StatusCode::OK);
    let tkt_body: Value =
        serde_json::from_slice(&to_bytes(tkt_res.into_body(), 32768).await.unwrap()).unwrap();
    let ticket = tkt_body["ticket"].as_str().unwrap();

    let dl_once = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/admin/quant/feature-store/download/features_2026_01_01.parquet?ticket={ticket}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(
        dl_once.status(),
        StatusCode::UNAUTHORIZED,
        "有效一次性 ticket 必须通过下载鉴权"
    );

    let dl_replay = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/admin/quant/feature-store/download/features_2026_01_01.parquet?ticket={ticket}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        dl_replay.status(),
        StatusCode::UNAUTHORIZED,
        "单次核销后的 ticket 重放必须返回 401 Unauthorized"
    );

    // (e) 切换至 Live 模式：验证 import-toml 不会误将有 AccountRegistry 凭据的 live 篡改为 paper，
    //     且 settle-funding / portfolio/rebalance / control/strategy 返回 403，活跃租约占用账户的 internal-transfer 返回 409！
    let mut live_toml_cfg = engine.config_mgr.get();
    live_toml_cfg.execution_mode = ExecutionMode::Live;
    let exported_live_toml = toml::to_string_pretty(&live_toml_cfg).unwrap();
    let imp_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/config/import-toml")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(
                    json!({ "toml": exported_live_toml }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(imp_res.status(), StatusCode::OK);
    assert_eq!(
        engine.config_mgr.get().execution_mode,
        ExecutionMode::Live,
        "AccountRegistry 已配置有效实盘账户时 import-toml 严禁将 live 误回退为 paper"
    );

    // 未绑定 OOS 模型封条前尝试解封暂停新单，领域层必须 Fail-Closed 拒绝解封！
    assert!(
        engine
            .rule_engine
            .set_instance_pause_new_orders("inst-created-disabled", false)
            .is_err(),
        "未绑定校准模型封条的实盘策略严禁通过 pause_new_orders(false) 越权解封"
    );

    // 采集服务端签封经验成本表并为 inst-created-disabled 绑定合法校准模型封条后解封并分配至在线节点以占用 bn-sw-1
    let sw_now_ms = Utc::now().timestamp_millis();
    let mut sw_cost_execs = Vec::new();
    for i in 0..25i64 {
        let eid = Uuid::new_v4();
        sw_cost_execs.push(ExecutionReport {
            schema_version: CURRENT_SCHEMA_VERSION,
            execution_id: eid,
            execution_instance_id: None,
            opportunity_id: eid,
            round_trip_id: eid,
            execution_role: ExecutionRole::Atomic,
            cost_model_version: None,
            strategy: StrategyKind::Triangular,
            summary: "sw-cost".into(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(100),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.08),
            leg_results: vec![LegExecutionResult {
                leg_index: 0,
                client_order_id: format!("cid-sw-cost-{i}"),
                exchange: ExchangeId::Binance,
                account_id: Some("bn-sw-1".into()),
                symbol: "BTC/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                requested_qty: dec!(0.002),
                filled_qty: dec!(0.002),
                avg_fill_price: dec!(50000),
                fee_usd: dec!(0.08),
                authoritative_fee_usd: Some(dec!(0.08)),
                quote_to_usd_fx: Some(Decimal::ONE),
                fee_in_base_qty: Decimal::ZERO,
                exchange_order_id: Some(format!("ex-sw-cost-{i}")),
                latency_us: 60,
                success: true,
                certainty: OrderDeliveryCertainty::Confirmed,
                is_rollback: false,
                error: None,
                execution_microstructure: Some(arb_types::LegExecutionMicrostructure {
                    order_type: arb_types::OrderType::IocLimit,
                    decision_expected_price: dec!(50000),
                    decision_best_bid: dec!(49999),
                    decision_best_ask: dec!(50000),
                    book_vwap_price: dec!(50000),
                    fill_best_bid: Some(dec!(49999)),
                    fill_best_ask: Some(dec!(50000)),
                }),
            }],
            rollback_results: Vec::new(),
            total_latency_us: 60,
            timestamp_ms: sw_now_ms - 5_000 + i * 50,
            notes: String::new(),
        });
    }
    engine
        .rule_engine
        .harvest_cost_table_from_executions(
            "cost_sw_canary_v1",
            sw_now_ms + 7 * 86_400_000,
            &sw_cost_execs,
            sw_now_ms,
        )
        .expect("harvest cost_sw_canary_v1");
    let mut cur_sw_inst = engine
        .rule_engine
        .get_instance("inst-created-disabled")
        .unwrap();
    let sw_algo = arb_types::AlgorithmId::AutoGraphTriangular;
    {
        let mut vs = engine.rule_engine.validation_store_snapshot();
        vs.register_model(arb_types::ApprovedModelRecord {
            model_id: "sw-tri-canary-v1".into(),
            model_hash: "sha256:sw_tri_canary_model_v1".into(),
            algorithm: sw_algo,
            strategy_code_sha256: arb_strategy::strategy_code_fingerprint(sw_algo),
            strategy_params_hash: arb_types::compute_strategy_params_hash(
                sw_algo,
                cur_sw_inst.min_net_spread_bps,
            ),
            strategy_config_hash: String::new(),
            runtime_strategy_cfg_sha256: engine
                .config_mgr
                .get()
                .strategies
                .runtime_decision_fingerprint(sw_algo),
            cost_model_version: "cost_sw_canary_v1".into(),
            cost_table_origin: arb_types::CostTableOrigin::LiveExecutionHarvest,
            data_fidelity: arb_types::DataFidelity::RawL2,
            valid_until_ms: sw_now_ms + 7 * 86_400_000,
            min_sample_n: 50,
            min_independent_clusters: 20,
            allowed_regimes: Vec::new(),
            allowed_symbols: vec!["BTC/USDT".into()],
            allowed_venues: vec![ExchangeId::Binance],
            validation_report_id: None,
            validation_report_sha256: None,
            oos_start_ms: sw_now_ms - 86_400_000,
            oos_end_ms: sw_now_ms,
            revoked: false,
            min_notional_usd: dec!(10),
            max_notional_usd: dec!(250),
            horizon_ms: 5_000,
            oos_mean_gross_bps: dec!(12),
            oos_lower_gross_bps: dec!(9),
            oos_p_win: dec!(0.68),
            sample_n: 120,
            independent_clusters: 40,
            calibration_bins: Vec::new(),
        })
        .expect("register sw_tri_canary_model_v1");
        engine.rule_engine.replace_validation_store(vs);
    }
    cur_sw_inst.approved_model_hash = Some("sha256:sw_tri_canary_model_v1".into());
    cur_sw_inst.approved_cost_model_version = Some("cost_sw_canary_v1".into());
    engine
        .rule_engine
        .upsert_instance_cas(cur_sw_inst, None)
        .expect("bind model hash to inst-created-disabled");
    engine
        .rule_engine
        .set_instance_pause_new_orders("inst-created-disabled", false)
        .expect("unpause inst-created-disabled with valid model seal");
    let _ = engine.reconcile_subscriptions();
    let _ = engine
        .fleet
        .heartbeat_worker(make_worker_hb("worker-sg-sw", vec![], vec![]), &engine)
        .unwrap();

    let internal_tx_conflict = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/treasury/internal-transfer")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(
                    json!({
                        "account_id": "bn-sw-1",
                        "direction": "spot_to_perp",
                        "asset": "USDT",
                        "amount": "100"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        internal_tx_conflict.status(),
        StatusCode::CONFLICT,
        "占用该子账户的实盘策略租约未暂停前，internal-transfer 必须返回 409 防止并发互踩保证金"
    );

    let settle_403 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/positions/settle-funding")
                .header("authorization", &bearer)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(settle_403.status(), StatusCode::FORBIDDEN);

    let rebal_403 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/portfolio/rebalance")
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
    assert_eq!(rebal_403.status(), StatusCode::FORBIDDEN);

    let legacy_toggle_403 = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/control/strategy")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(
                    json!({ "strategy": "spatial", "enabled": true }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(legacy_toggle_403.status(), StatusCode::FORBIDDEN);
}

/// 审计项 4（边界 A1）：`CanaryLive` 与 `ProductionLive` 全阶段统一校验 `KlineLiveAdmissionSeal`（绑定 venue/symbol/max_notional/6 关/止损额），且 GBDT 模型严格防未来时间泄漏（`is_causal_at`）。
#[tokio::test]
async fn kline_production_seal_bounds_and_causal_gbdt_backtest_guard() {
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.seed_demo_data = false;
    let engine = ArbitrageEngine::new(cfg);
    let now_ms = Utc::now().timestamp_millis();

    upsert_mainnet_account(&engine, "bn-kl-prod", ExchangeId::Binance, "ak-bn-kl-prod");
    upsert_mainnet_account(&engine, "okx-kl-prod", ExchangeId::Okx, "ak-okx-kl-prod");

    let _ = engine.kline_trials.ensure_verified_24_seeded();
    let cand = engine
        .kline_trials
        .get_ledger("BTC_4h_sig1_138")
        .expect("seeded BTC_4h_sig1_138")
        .candidate;
    let cand_json = serde_json::to_string(&cand).unwrap();
    let params_sha = cand.compute_params_sha256();
    let code_sha = arb_strategy::screening_lab::kline_screening_code_fingerprint();

    let instance_id = "oms-kline-BTC_4h_sig1_138";
    let unsigned_seal = arb_control_plane::types::KlineLiveAdmissionSeal {
        source_strategy_id: "BTC_4h_sig1_138".into(),
        family_key: "trend_breakout".into(),
        timeframe: "4h".into(),
        venue: ExchangeId::Binance,
        symbol: "BTC/USDT".into(),
        candidate_json: cand_json,
        kline_code_sha256: code_sha,
        kline_params_sha256: params_sha,
        screening_run_id: "run-6gate-prod".into(),
        gates_passed: 6,
        passed_all_six: true,
        oos_net_return_pct: dec!(19.5),
        oos_max_drawdown_pct: dec!(4.8),
        oos_sharpe: dec!(2.40),
        oos_trades: 32,
        max_notional_usd: dec!(300),
        anchor_bar_close_ms: now_ms - 3_600_000,
        sealed_at_ms: now_ms,
        valid_until_ms: now_ms + 7 * 86_400_000,
        server_seal_hmac: String::new(),
    };
    let signed_seal = engine
        .rule_engine
        .sign_kline_live_admission_seal(instance_id, unsigned_seal)
        .expect("sign kline seal");

    // 为 K 线实盘封条校验预先采集并绑定合法的经验成本表版本
    let mut kl_cost_execs = Vec::new();
    for i in 0..25i64 {
        let eid = Uuid::new_v4();
        kl_cost_execs.push(arb_control_plane::types::ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: eid,
            execution_instance_id: None,
            opportunity_id: eid,
            round_trip_id: eid,
            execution_role: arb_control_plane::types::ExecutionRole::Entry,
            cost_model_version: None,
            strategy: arb_control_plane::types::StrategyKind::Dislocation,
            summary: "kl-cost".into(),
            status: arb_control_plane::types::ExecutionStatus::Filled,
            notional_usd: dec!(300),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.12),
            leg_results: vec![arb_control_plane::types::LegExecutionResult {
                leg_index: 0,
                client_order_id: format!("cid-w3b-kl-{i}"),
                exchange: ExchangeId::Binance,
                account_id: Some("bn-kl-prod".into()),
                symbol: "BTC/USDT".into(),
                instrument: arb_control_plane::types::InstrumentType::Perp,
                side: arb_control_plane::types::Side::Buy,
                requested_qty: dec!(0.006),
                filled_qty: dec!(0.006),
                avg_fill_price: dec!(50000),
                fee_usd: dec!(0.12),
                authoritative_fee_usd: Some(dec!(0.12)),
                quote_to_usd_fx: Some(Decimal::ONE),
                fee_in_base_qty: Decimal::ZERO,
                exchange_order_id: Some(format!("ex-w3b-kl-{i}")),
                latency_us: 75,
                success: true,
                certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                is_rollback: false,
                error: None,
                execution_microstructure: Some(arb_types::LegExecutionMicrostructure {
                    order_type: arb_types::OrderType::IocLimit,
                    decision_expected_price: dec!(50000),
                    decision_best_bid: dec!(49999),
                    decision_best_ask: dec!(50000),
                    book_vwap_price: dec!(50000),
                    fill_best_bid: Some(dec!(49999)),
                    fill_best_ask: Some(dec!(50000)),
                }),
            }],
            rollback_results: Vec::new(),
            total_latency_us: 75,
            timestamp_ms: now_ms - 10_000 + i * 100,
            notes: String::new(),
        });
    }
    engine
        .rule_engine
        .harvest_cost_table_from_executions(
            "cost_w3b_kline_prod_v1",
            now_ms + 7 * 86_400_000,
            &kl_cost_execs,
            now_ms,
        )
        .expect("harvest cost_w3b_kline_prod_v1");

    let mut prod_inst = StrategyInstance {
        instance_id: instance_id.into(),
        name: "Kline BTC Production".into(),
        archetype: StrategyArchetype::QuantMtfTrendTrailing,
        stage: InstanceLifecycleStage::ProductionLive,
        enabled: true,
        allocated_capital_usd: dec!(1000),
        symbols: vec!["BTC/USDT".into()],
        account_ids: vec!["bn-kl-prod".into()],
        primary_account_id: Some("bn-kl-prod".into()),
        order_notional_usd: dec!(300),
        max_loss_usd: dec!(120),
        approved_cost_model_version: Some("cost_w3b_kline_prod_v1".into()),
        kline_live_seal: Some(signed_seal),
        ..Default::default()
    };
    assert!(
        engine
            .rule_engine
            .verify_instance_kline_live_seal(&prod_inst, now_ms)
            .is_ok(),
        "合法签封且满足 venue/symbol/max_notional/max_loss 的 ProductionLive 实例应通过门禁"
    );

    // 1. ProductionLive 单笔金额超过 seal.max_notional_usd ($300 -> $450) 必须被拒绝
    let mut over_notional = prod_inst.clone();
    over_notional.order_notional_usd = dec!(450);
    assert!(
        engine
            .rule_engine
            .verify_instance_kline_live_seal(&over_notional, now_ms)
            .is_err(),
        "ProductionLive 绝不可绕过 order_notional_usd <= seal.max_notional_usd 硬约束"
    );

    // 2. ProductionLive 挪用封条至其他币对 (ETH/USDT) 或其他交易所账户 (OKX) 必须被拒绝
    let mut wrong_sym = prod_inst.clone();
    wrong_sym.symbols = vec!["ETH/USDT".into()];
    assert!(engine
        .rule_engine
        .verify_instance_kline_live_seal(&wrong_sym, now_ms)
        .is_err());

    let mut wrong_venue = prod_inst.clone();
    wrong_venue.account_ids = vec!["okx-kl-prod".into()];
    wrong_venue.primary_account_id = Some("okx-kl-prod".into());
    assert!(engine
        .rule_engine
        .verify_instance_kline_live_seal(&wrong_venue, now_ms)
        .is_err());

    // 3. 未配置单策略止损上限 (max_loss_usd == 0) 必须被拒绝
    prod_inst.max_loss_usd = Decimal::ZERO;
    assert!(engine
        .rule_engine
        .verify_instance_kline_live_seal(&prod_inst, now_ms)
        .is_err());

    // 4. GBDT 模型严格时间因果律：未来数据训练的模型严禁注入更早的历史回测区间
    let future_trained_model = arb_control_plane::quant::ml_trainer::QuantGbdtModel {
        generation: 1,
        trained_at_ms: 1_785_000_000_000,
        trained_up_to_ms: 1_785_000_000_000,
        learning_rate: 0.05,
        entry_threshold_bps: 6.0,
        base_long_bps: 0.0,
        base_short_bps: 0.0,
        long_trees: vec![],
        short_trees: vec![],
        oos_win_rate_pct: 57.0,
        oos_avg_net_bps: 3.1,
        oos_ic: 0.08,
        oos_signals: 25,
        oos_t_stat: 2.8,
        top_features: vec![],
    };
    assert!(
        !future_trained_model.is_causal_at(1_780_000_000_000),
        "未来时刻 (1_785_000_000_000) 训练的模型对早期历史回测起点 (1_780_000_000_000) 必须判定为非因果并阻断注入"
    );
    assert!(
        future_trained_model.is_causal_at(1_786_000_000_000),
        "严格早于回测窗口起点训练的模型满足因果律可安全使用"
    );
}

#[tokio::test]
async fn r5_okx_cross_imr_and_bybit_uta_json_to_worker_hydration_bundle_conserves_1_to_1_and_indexes_order_fills()
{
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.seed_demo_data = false;
    cfg.execution_mode = ExecutionMode::Live;
    let engine = ArbitrageEngine::new(cfg);
    let now_ms = Utc::now().timestamp_millis();

    // 注册零提币权限已核验的 OKX UTA 与 Bybit UTA 实盘账户
    upsert_mainnet_account(&engine, "okx-uta-live", ExchangeId::Okx, "ak-okx-uta-live");
    upsert_mainnet_account(
        &engine,
        "bybit-uta-live",
        ExchangeId::Bybit,
        "ak-bybit-uta-live",
    );

    // 1. 解析真实 OKX 全仓 JSON（`"mgnMode": "cross", "margin": "", "imr": "9500"`）与统一账户余额（`cashBal: "20000"`）
    let okx_bal_json = json!({
        "code": "0",
        "data": [{
            "totalEq": "20000",
            "details": [{ "ccy": "USDT", "eq": "20000", "cashBal": "20000", "upl": "0" }]
        }]
    });
    let (_, okx_spot_wallet, okx_cash_usd, okx_eq_usd) =
        arb_venues::execution::venues::okx::parse_okx_cash_and_equity_breakdown(&okx_bal_json)
            .unwrap();
    let okx_pos_json = json!({
        "code": "0",
        "data": [{
            "instId": "BTC-USDT-SWAP",
            "mgnMode": "cross",
            "pos": "100",
            "posSide": "net",
            "avgPx": "95000",
            "markPx": "95000",
            "lever": "10",
            "margin": "",
            "imr": "9500.00",
            "uTime": now_ms.to_string()
        }]
    });
    let okx_positions = arb_ledger::parse_okx_positions("okx-uta-live", &okx_pos_json);
    assert_eq!(okx_positions[0].margin_used_usd, dec!(9_500));
    let okx_ord_json = json!({
        "code": "0",
        "data": [{
            "instType": "SWAP",
            "instId": "BTC-USDT-SWAP",
            "ordId": "okx-oid-8801",
            "clOrdId": "okxcid8801",
            "side": "buy",
            "ordType": "limit",
            "state": "filled",
            "px": "95000",
            "avgPx": "95000",
            "sz": "100",
            "accFillSz": "100",
            "cTime": (now_ms - 100).to_string(),
            "uTime": (now_ms - 50).to_string()
        }]
    });
    let okx_orders = arb_ledger::parse_okx_orders("okx-uta-live", &okx_ord_json);

    // 2. 解析真实 Bybit UTA JSON（`walletBalance: "20000"` + `positionIM: "9500"`）
    let bybit_bal_json = json!({
        "retCode": 0,
        "result": {
            "list": [{
                "totalEquity": "20000",
                "totalWalletBalance": "20000",
                "coin": [{ "coin": "USDT", "equity": "20000", "walletBalance": "20000", "unrealisedPnl": "0" }]
            }]
        }
    });
    let (_, bybit_spot_wallet, bybit_cash_usd, bybit_eq_usd) =
        arb_venues::execution::venues::bybit::parse_bybit_cash_and_equity_breakdown(
            &bybit_bal_json,
        )
        .unwrap();
    let bybit_pos_json = json!({
        "retCode": 0,
        "result": {
            "list": [{
                "symbol": "BTCUSDT",
                "side": "Sell",
                "size": "1.0",
                "positionValue": "95000",
                "avgPrice": "95000",
                "markPrice": "95000",
                "leverage": "10",
                "tradeMode": 0,
                "positionIM": "9500",
                "unrealisedPnl": "0",
                "updatedTime": now_ms.to_string()
            }]
        }
    });
    let bybit_positions = arb_ledger::parse_bybit_positions("bybit-uta-live", &bybit_pos_json);
    let bybit_ord_json = json!({
        "retCode": 0,
        "result": {
            "list": [{
                "symbol": "BTCUSDT",
                "orderId": "bb-oid-9901",
                "orderLinkId": "bb-cid-9901",
                "side": "Sell",
                "orderType": "Limit",
                "orderStatus": "Filled",
                "price": "95000",
                "avgPrice": "95000",
                "qty": "1.0",
                "cumExecQty": "1.0",
                "cumExecValue": "95000",
                "createdTime": (now_ms - 100).to_string(),
                "updatedTime": (now_ms - 50).to_string()
            }]
        }
    });
    let bybit_orders =
        arb_ledger::parse_bybit_orders("bybit-uta-live", InstrumentType::Perp, &bybit_ord_json);

    // 3. 写入控制面对账链路 `ingest_reconciler_report` -> `reconcile_portfolio_and_positions_from_ledger`
    engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "recon-r5".to_string(),
            reported_at_ms: now_ms,
            active_account_ids: vec!["okx-uta-live".to_string(), "bybit-uta-live".to_string()],
            settlement_scope: Scope::default(),
            trigger_catalog_sync: false,
            accounts: vec![
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "okx-uta-live".to_string(),
                        exchange: ExchangeId::Okx,
                        synced_at_ms: now_ms,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: Some(okx_cash_usd),
                        perp_equity_usd: Some(okx_eq_usd),
                        perp_initial_margin_usd: None,
                        positions: okx_positions,
                        orders: okx_orders,
                        trades: Vec::new(),
                    },
                    settlement: None,
                    spot_balances: Some(okx_spot_wallet),
                    perp_wallet_balance_usd: Some(okx_cash_usd),
                    perp_equity_usd: Some(okx_eq_usd),
                    perp_initial_margin_usd: None,
                    detected_fees: None,
                },
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "bybit-uta-live".to_string(),
                        exchange: ExchangeId::Bybit,
                        synced_at_ms: now_ms,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: Some(bybit_cash_usd),
                        perp_equity_usd: Some(bybit_eq_usd),
                        perp_initial_margin_usd: None,
                        positions: bybit_positions,
                        orders: bybit_orders,
                        trades: Vec::new(),
                    },
                    settlement: None,
                    spot_balances: Some(bybit_spot_wallet),
                    perp_wallet_balance_usd: Some(bybit_cash_usd),
                    perp_equity_usd: Some(bybit_eq_usd),
                    perp_initial_margin_usd: None,
                    detected_fees: None,
                },
            ],
        })
        .await;

    // 4. 注册在线工作节点并绑定跨所套利策略租约，验证 `build_worker_hydration_bundle` 输出
    let inst = StrategyInstance {
        instance_id: "uta-perp-inst".to_string(),
        name: "UTA Perp Spatial".to_string(),
        archetype: StrategyArchetype::PerpSpatialTaker,
        stage: InstanceLifecycleStage::CanaryLive,
        enabled: true,
        allocated_capital_usd: dec!(10_000),
        symbols: vec!["BTC/USDT".to_string()],
        account_ids: vec!["okx-uta-live".to_string(), "bybit-uta-live".to_string()],
        primary_account_id: Some("okx-uta-live".to_string()),
        target_account_ids: vec!["bybit-uta-live".to_string()],
        order_notional_usd: dec!(1_000),
        min_net_spread_bps: dec!(6),
        ..Default::default()
    };
    engine.rule_engine.upsert_instance_cas(inst, None).unwrap();
    engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-uta-1".to_string(),
                hostname: "tyo-01".to_string(),
                region: "ap-northeast-1".to_string(),
                zone: "ap-northeast-1a".to_string(),
                listen_addr: "127.0.0.1:9091".to_string(),
                worker_shards: 4,
                venue_latencies: vec![
                    VenueLatencyProbe {
                        exchange: ExchangeId::Okx,
                        rtt_ms: 4,
                    },
                    VenueLatencyProbe {
                        exchange: ExchangeId::Bybit,
                        rtt_ms: 5,
                    },
                ],
                tags: vec!["spot".to_string(), "perp".to_string(), "perp-leverage-v1".to_string()],
                binary_version: "1.0.0".to_string(),
            },
            &engine,
        )
        .unwrap();

    let sync_pkt = engine
        .fleet
        .build_push_sync_for_worker("worker-uta-1", &engine)
        .expect("worker hydration sync packet");
    let rt = sync_pkt.runtime_config.expect("runtime_config present");

    for (acc_id, ex, exp_cid, exp_oid) in [
        ("okx-uta-live", ExchangeId::Okx, "cid:okxcid8801", "oid:okx-oid-8801"),
        ("bybit-uta-live", ExchangeId::Bybit, "cid:bb-cid-9901", "oid:bb-oid-9901"),
    ] {
        let hydrated = rt
            .hydrated_accounts
            .iter()
            .find(|h| h.account_id == acc_id)
            .expect("hydrated UTA account present");
        // 严禁 `margin_sum + quote_spot = $29,500`！自由可用保证金必须精确等于 `$20,000 - $9,500 = $10,500`！
        assert_eq!(
            hydrated.perp_collateral_usd,
            dec!(10_500),
            "UTA free collateral for {acc_id} MUST be ($20,000 - $9,500) = $10,500, NEVER $29,500!"
        );
        assert_eq!(
            hydrated.perp_used_margins_usd.get("BTC/USDT"),
            Some(&dec!(9_500))
        );
        assert_eq!(
            hydrated.synced_order_filled_qty.get(exp_cid),
            Some(&dec!(1.0))
        );
        assert_eq!(
            hydrated.synced_order_filled_qty.get(exp_oid),
            Some(&dec!(1.0))
        );
        assert_eq!(
            rt.exchange_spot_balances
                .get(&ex)
                .and_then(|m| m.get("USDT")),
            Some(&dec!(10_500)),
            "UTA exchange_spot_balances MUST also reflect free cash ($10,500) net of $9,500 used margin"
        );
    }
}

#[tokio::test]
async fn r5_desk_public_read_model_scrubs_algorithm_stats_kline_oms_route_key_and_self_heals_unlinked_post_archive_executions()
{
    // 1. 验证 `DeskPublicReadModel.algorithm_stats[*].last_route_key` 对 `kline_oms:<instance_id>:` 的脱敏与 `instances[*].instance_id` 跨字段 100% 一致且零明文账户名泄漏
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.seed_demo_data = false;
    let engine = ArbitrageEngine::new(cfg);
    let secret_acc = "bn-vip-alpha-99";
    upsert_mainnet_account(&engine, secret_acc, ExchangeId::Binance, "ak-bn-vip-99");
    let custom_inst_id = format!("inst-{secret_acc}");
    let inst = StrategyInstance {
        instance_id: custom_inst_id.clone(),
        name: "Kline OMS Strategy".to_string(),
        archetype: StrategyArchetype::QuantOfiLeadLag,
        stage: InstanceLifecycleStage::ShadowPaper,
        enabled: true,
        allocated_capital_usd: dec!(5_000),
        symbols: vec!["BTC/USDT".to_string()],
        account_ids: vec![secret_acc.to_string()],
        order_notional_usd: dec!(500),
        min_net_spread_bps: dec!(5),
        ..Default::default()
    };
    engine.rule_engine.upsert_instance_cas(inst, None).unwrap();

    let raw_route_key = format!("kline_oms:{custom_inst_id}:BTC/USDT:long");
    assert!(engine.ingest_remote_opportunity(arb_control_plane::types::ArbitrageOpportunity {
        schema_version: CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: arb_control_plane::types::AlgorithmId::QuantOfiLeadLag,
        route_key: raw_route_key.clone(),
        summary: format!("signal on {secret_acc}"),
        raw_spread_bps: dec!(18),
        estimated_cost_bps: dec!(6),
        factor_score_bps: dec!(12),
        edge_estimate: None,
        notional_usd: dec!(1_000),
        annualized_yield_pct: None,
        legs: Vec::new(),
        detected_at_ms: Utc::now().timestamp_millis(),
        intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    }));

    let desk_snap = arb_control_plane::web::desk_read_model::build_desk_public_read_model(&engine);
    let desk_json = serde_json::to_string(&desk_snap).unwrap();
    assert!(
        !desk_json.contains(secret_acc),
        "DeskPublicReadModel JSON MUST NEVER leak plaintext custom account_id in algorithm_stats.last_route_key: {desk_json}"
    );
    let scrubbed_inst = desk_snap
        .instances
        .iter()
        .find(|i| i.name == "Kline OMS Strategy")
        .expect("scrubbed instance in desk read model");
    let ofi_stat = desk_snap
        .algorithm_stats
        .iter()
        .find(|s| s.algorithm_key == "quant_ofi")
        .expect("quant_ofi stat present");
    let expected_route = format!("kline_oms:{}:BTC/USDT:long", scrubbed_inst.instance_id);
    assert_eq!(
        ofi_stat.last_route_key.as_deref(),
        Some(expected_route.as_str()),
        "algorithm_stats.last_route_key MUST use identical scrubbed instance_id as DeskPublicReadModel.instances"
    );

    // 2. 验证已存在归档基线（`has_restored_archived_summaries() == true`）后，若新成交 `insert_execution` 成功但 `upsert_round_trip` 在崩溃前失败，冷重启能精确自愈补齐新成交且绝不双倍重算已归档旧成交！
    let dir = std::env::temp_dir().join(format!("arb_r5_self_heal_{}", Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&dir);
    let base_ts = 1_780_500_000_000i64;
    let mk_atomic_exec = |idx: i64, pnl_px_delta: Decimal| -> ExecutionReport {
        let eid = Uuid::new_v4();
        ExecutionReport {
            schema_version: CURRENT_SCHEMA_VERSION,
            execution_instance_id: Some("r5-heal-inst".to_string()),
            execution_id: eid,
            opportunity_id: eid,
            round_trip_id: eid,
            execution_role: ExecutionRole::Atomic,
            cost_model_version: None,
            strategy: StrategyKind::Spatial,
            summary: "spatial:ETH/USDT".to_string(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(3_000),
            calibrated_ev_usd: None,
            realized_pnl_usd: pnl_px_delta,
            total_fees_usd: Decimal::ZERO,
            leg_results: vec![
                LegExecutionResult {
                    leg_index: 0,
                    client_order_id: format!("b-{idx}"),
                    exchange: ExchangeId::Binance,
                    account_id: Some("bn-heal".to_string()),
                    symbol: "ETH/USDT".to_string(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    requested_qty: dec!(1.0),
                    filled_qty: dec!(1.0),
                    avg_fill_price: dec!(3000),
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: Some(Decimal::ZERO),
                    fee_in_base_qty: Decimal::ZERO,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some(format!("ob-{idx}")),
                    error: None,
                    latency_us: 10,
                    execution_microstructure: None,
                },
                LegExecutionResult {
                    leg_index: 1,
                    client_order_id: format!("s-{idx}"),
                    exchange: ExchangeId::Okx,
                    account_id: Some("okx-heal".to_string()),
                    symbol: "ETH/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    requested_qty: dec!(1.0),
                    filled_qty: dec!(1.0),
                    avg_fill_price: dec!(3000) + pnl_px_delta,
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: Some(Decimal::ZERO),
                    fee_in_base_qty: Decimal::ZERO,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some(format!("os-{idx}")),
                    error: None,
                    latency_us: 10,
                    execution_microstructure: None,
                },
            ],
            rollback_results: Vec::new(),
            total_latency_us: 20,
            timestamp_ms: base_ts + idx * 1_000,
            notes: String::new(),
        }
    };

    let unlinked_rt_id: Uuid;
    {
        let mut cfg1 = SystemConfig::paper_sandbox_default();
        cfg1.seed_demo_data = false;
        let eng1 = ArbitrageEngine::try_new_with_persistence(
            ConfigManager::new_in_memory(cfg1),
            Some(&dir),
        )
        .unwrap();
        let heal_inst = StrategyInstance {
            instance_id: "r5-heal-inst".to_string(),
            name: "R5 Heal".to_string(),
            archetype: StrategyArchetype::SpatialTakerTaker,
            stage: InstanceLifecycleStage::ShadowPaper,
            enabled: true,
            allocated_capital_usd: dec!(10_000),
            symbols: vec!["ETH/USDT".to_string()],
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(5),
            ..Default::default()
        };
        eng1.rule_engine.upsert_instance_cas(heal_inst, None).unwrap();

        // 写入第 1、2 笔闭环（各 +$10），并将第 1 笔驱逐归档，第 2 笔留存
        let e1 = mk_atomic_exec(1, dec!(10));
        eng1.rule_engine
            .record_instance_execution("r5-heal-inst", &e1, true);
        eng1.record_execution(e1);
        let e2 = mk_atomic_exec(2, dec!(10));
        eng1.rule_engine
            .record_instance_execution("r5-heal-inst", &e2, true);
        eng1.record_execution(e2);
        assert_eq!(eng1.rule_engine.evict_closed_round_trips_to_cap(1), 1);

        // 第 3 笔新成交（+$25，`timestamp_ms = base_ts + 3_000 > watermark`）：`insert_execution` 成功，注入闭环建链写失败令 `upsert_round_trip` 失败后进程崩溃！
        let e3 = mk_atomic_exec(3, dec!(25));
        unlinked_rt_id = e3.round_trip_id;
        eng1.db.insert_execution(&e3).unwrap();
        eng1.db.inject_round_trip_write_failures(1);
        eng1.rule_engine
            .record_instance_execution("r5-heal-inst", &e3, true);
        assert!(
            !eng1
                .db
                .load_round_trips()
                .unwrap()
                .iter()
                .any(|r| r.round_trip_id == unlinked_rt_id),
            "Simulated pre-crash failure must leave e3 unlinked in arb_v7_round_trips"
        );
    }

    // 冷重启：第 1 笔已归档（+$10，绝不重算）+ 第 2 笔已留存（+$10）+ 第 3 笔未建链自愈（+$25）= 精确 3 笔闭环、+$45.00，且第 3 笔自动回写闭环表！
    {
        let mut cfg2 = SystemConfig::paper_sandbox_default();
        cfg2.seed_demo_data = false;
        let eng2 = ArbitrageEngine::try_new_with_persistence(
            ConfigManager::new_in_memory(cfg2),
            Some(&dir),
        )
        .unwrap();
        assert!(eng2.rule_engine.has_restored_archived_summaries());
        let proj = eng2.rule_engine.project_instance("r5-heal-inst");
        assert_eq!(proj.closed_round_trips_count, 3);
        assert_eq!(proj.realized_pnl_usd, dec!(45));
        assert!(
            eng2.db
                .load_round_trips()
                .unwrap()
                .iter()
                .any(|r| r.round_trip_id == unlinked_rt_id),
            "Startup hydration MUST self-heal and backfill the unlinked post-watermark round-trip into persistence"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Round 6 控制面终审闭环回归（Groups 1.1, 1.3, 4.1, 4.2, 4.3, 4.4）：
/// 1. `placement.rs`：物理隔离合约钱包（`Astralx` / `Hotcoin`）在缺失 `perp_wallet_balance_usd` 时严格 Fail-Closed 为 `perp_collateral_usd = 0`（绝不借用现货 USDT），
///    而 `Bybit` UTA 组合保证金按 `effective_margin_sum = margin_sum.max(perp_initial_margin_usd)` 精确扣减可用保证金、回填持仓保证金并同步扣减 `exchange_spot_balances`；
/// 2. Group 4.1：消除冷启动全局时间戳毒化 —— 即使未建链孤儿成交的 `timestamp_ms` 早于已归档闭环与留存闭环的 `closed_at_ms`，只要未从 `65,536` 墓碑集溢出，重启照常精准自愈且零双倍计账；
/// 3. Group 4.2：`hydrate_canonical_ledger_batch` 统一三步序同时终结 Failure Mode A（`<= 4,096` 闭环但 `> 4,096` 历史成交的启动后热内存 `4,096` 裁剪）与 Failure Mode B（`T = 1` 跨日 `Open` 开仓成交历经 `> 4,096` 后续 `Closed` 闭环与多次冷重启 100% 钉住不丢）；
/// 4. Group 4.3：`persist_execution_with_round_trip` 单事务原子性 + 有界（`<= 4,096`）脏写重试信箱 —— 故障注入期间 0 未建链孤儿 `executions` 行，下一拍自动重放落库；
/// 5. Group 4.4：Desk 纵深脱敏 —— `AccountRegistry::upsert_cas` 拦截 `< 3` 字符 `account_id`，`collect_engine_known_account_ids` 覆盖 `round_trip_ledger` 闭环与成交账户，且句中内嵌 `kline_oms:<instance_id>:` 全量脱敏！
#[tokio::test]
async fn round6_control_plane_isolated_placement_tombstone_heal_hot_bounds_atomic_outbox_and_desk_scrub()
{
    use arb_control_plane::types::ExchangeSyncedPosition;

    // --- Part A: Group 1.1 & 1.3 (`placement.rs` 物理隔离钱包 Fail-Closed 0 保证金 + Bybit PM `perp_initial_margin_usd`) ---
    let mut cfg_live = SystemConfig::paper_sandbox_default();
    cfg_live.seed_demo_data = false;
    cfg_live.execution_mode = ExecutionMode::Live;
    cfg_live.exchanges.astralx.enabled = true;
    cfg_live.exchanges.hotcoin.enabled = true;
    let engine = ArbitrageEngine::new(cfg_live);

    for (acc_id, ex, mode) in [
        ("ax-live-iso", ExchangeId::Astralx, AccountMarginMode::ClassicSplit),
        ("hc-live-iso", ExchangeId::Hotcoin, AccountMarginMode::ClassicSplit),
        (
            "bb-live-pm",
            ExchangeId::Bybit,
            AccountMarginMode::UnifiedTradingAccount,
        ),
    ] {
        let created = engine
            .account_registry
            .upsert(UpsertAccountPayload {
                account_id: acc_id.to_string(),
                label: acc_id.to_string(),
                exchange: ex,
                enabled: true,
                environment: AccountEnvironment::Mainnet,
                margin_mode: mode,
                vip_tier: "VIP1".to_string(),
                spot_maker_bps: dec!(2),
                spot_taker_bps: dec!(5),
                perp_maker_bps: dec!(2),
                perp_taker_bps: dec!(5),
                platform_token_fee_discount: false,
                max_orders_per_sec: 10,
                rest_weight_per_min: 1200,
                raw_api_key: Some(format!("key-{acc_id}-valid")),
                raw_api_secret: Some(format!("sec-{acc_id}-valid")),
                raw_passphrase: None,
                clear_credentials: false,
            })
            .unwrap();
        engine.account_registry.record_credential_verify_report(
            &created,
            Utc::now().timestamp_millis(),
            &arb_control_plane::execution::live::CredentialVerifyReport {
                exchange: ex,
                environment: "mainnet".to_string(),
                outcome: arb_control_plane::execution::live::CredentialVerifyOutcome::Verified,
                authenticated: true,
                spot_ready: true,
                perp_ready: true,
                latency_ms: 1,
                balance_summary: String::new(),
                balances: HashMap::new(),
                summary: "ok".to_string(),
                detail: String::new(),
                detected_fees: None,
            },
        );
    }

    // Group 4.4(a): `< 3` 字符的短 `account_id` 必须被 `AccountRegistry::upsert_cas` 直接拒绝
    let short_err = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "ab".to_string(),
            label: "Too Short".to_string(),
            exchange: ExchangeId::Binance,
            enabled: true,
            environment: AccountEnvironment::LocalPaper,
            margin_mode: AccountMarginMode::ClassicSplit,
            vip_tier: "VIP0".to_string(),
            spot_maker_bps: Decimal::ZERO,
            spot_taker_bps: dec!(5),
            perp_maker_bps: Decimal::ZERO,
            perp_taker_bps: dec!(5),
            platform_token_fee_discount: false,
            max_orders_per_sec: 5,
            rest_weight_per_min: 600,
            raw_api_key: None,
            raw_api_secret: None,
            raw_passphrase: None,
            clear_credentials: false,
        })
        .expect_err("account_id shorter than 3 chars must be rejected");
    assert!(short_err.to_string().contains("at least 3 characters"));

    let now_ms = Utc::now().timestamp_millis();
    engine.portfolio.replace_exchange_spot_balances(
        ExchangeId::Bybit,
        HashMap::from([("USDC".to_string(), dec!(4_000)), ("USDT".to_string(), dec!(6_000))]),
    );
    let _ = engine
        .ingest_reconciler_report(ReconcilerReportRequest {
            reconciler_id: "recon-r6".to_string(),
            reported_at_ms: now_ms,
            active_account_ids: vec![
                "ax-live-iso".to_string(),
                "hc-live-iso".to_string(),
                "bb-live-pm".to_string(),
            ],
            settlement_scope: Scope::default(),
            trigger_catalog_sync: false,
            accounts: vec![
                // AstralX 与 Hotcoin 均有 $10,000 现货 USDT，但未上报 `perp_wallet_balance_usd`
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "ax-live-iso".to_string(),
                        exchange: ExchangeId::Astralx,
                        synced_at_ms: now_ms,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: None,
                        perp_equity_usd: None,
                        perp_initial_margin_usd: None,
                        positions: Vec::new(),
                        orders: Vec::new(),
                        trades: Vec::new(),
                    },
                    settlement: None,
                    spot_balances: Some(HashMap::from([("USDT".to_string(), dec!(10_000))])),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    detected_fees: None,
                },
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "hc-live-iso".to_string(),
                        exchange: ExchangeId::Hotcoin,
                        synced_at_ms: now_ms,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: None,
                        perp_equity_usd: None,
                        perp_initial_margin_usd: None,
                        positions: Vec::new(),
                        orders: Vec::new(),
                        trades: Vec::new(),
                    },
                    settlement: None,
                    spot_balances: Some(HashMap::from([("USDT".to_string(), dec!(10_000))])),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    detected_fees: None,
                },
                // Bybit UTA 组合保证金：逐仓 `margin_used_usd = 0`，但账户级 `perp_initial_margin_usd = Some(1800)`
                ReconcilerAccountPullPayload {
                    pull: AccountLedgerPullResult {
                        account_id: "bb-live-pm".to_string(),
                        exchange: ExchangeId::Bybit,
                        synced_at_ms: now_ms,
                        sync_ok: true,
                        error_message: None,
                        perp_wallet_balance_usd: Some(dec!(10_000)),
                        perp_equity_usd: Some(dec!(10_000)),
                        perp_initial_margin_usd: Some(dec!(1_800)),
                        positions: vec![ExchangeSyncedPosition {
                            uid: "bb-live-pm:bybit:ETH/USDC:LONG".to_string(),
                            account_id: "bb-live-pm".to_string(),
                            exchange: ExchangeId::Bybit,
                            symbol: "ETH/USDC".to_string(),
                            instrument: InstrumentType::Perp,
                            direction: "LONG".to_string(),
                            quantity: dec!(5.0),
                            notional_usd: dec!(15_000),
                            entry_price: dec!(3_000),
                            mark_price: dec!(3_000),
                            liquidation_price: None,
                            unrealized_pnl_usd: Decimal::ZERO,
                            cumulative_funding_usd: Decimal::ZERO,
                            leverage: dec!(10),
                            margin_mode: "portfolio".to_string(),
                            margin_used_usd: Decimal::ZERO,
                            updated_at_ms: now_ms,
                        }],
                        orders: Vec::new(),
                        trades: Vec::new(),
                    },
                    settlement: None,
                    spot_balances: Some(HashMap::from([
                        ("USDC".to_string(), dec!(4_000)),
                        ("USDT".to_string(), dec!(6_000)),
                    ])),
                    perp_wallet_balance_usd: Some(dec!(10_000)),
                    perp_equity_usd: Some(dec!(10_000)),
                    perp_initial_margin_usd: Some(dec!(1_800)),
                    detected_fees: None,
                },
            ],
        })
        .await;

    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "r6-mesh-perp".to_string(),
                name: "R6 Mesh Perp".to_string(),
                archetype: StrategyArchetype::PerpSpatialTaker,
                stage: InstanceLifecycleStage::CanaryLive,
                enabled: true,
                symbols: vec!["ETH/USDT".to_string(), "ETH/USDC".to_string()],
                account_ids: vec![
                    "ax-live-iso".to_string(),
                    "hc-live-iso".to_string(),
                    "bb-live-pm".to_string(),
                ],
                primary_account_id: Some("bb-live-pm".to_string()),
                target_account_ids: vec!["ax-live-iso".to_string(), "hc-live-iso".to_string()],
                order_notional_usd: dec!(25),
                allocated_capital_usd: dec!(500),
                ..Default::default()
            },
            None,
        )
        .unwrap();
    let _ = engine.reconcile_subscriptions();
    let reg_sync = engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-r6-place".to_string(),
                hostname: "sg".to_string(),
                region: "ap-southeast-1".to_string(),
                zone: "az1".to_string(),
                listen_addr: "127.0.0.1:9091".to_string(),
                worker_shards: 4,
                venue_latencies: vec![
                    VenueLatencyProbe {
                        exchange: ExchangeId::Astralx,
                        rtt_ms: 4,
                    },
                    VenueLatencyProbe {
                        exchange: ExchangeId::Hotcoin,
                        rtt_ms: 5,
                    },
                    VenueLatencyProbe {
                        exchange: ExchangeId::Bybit,
                        rtt_ms: 5,
                    },
                ],
                tags: vec![
                    "spot".to_string(),
                    "perp".to_string(),
                    "perp-leverage-v1".to_string(),
                ],
                binary_version: "1.0.0".to_string(),
            },
            &engine,
        )
        .unwrap();
    let rt_cfg = reg_sync.runtime_config.expect("worker runtime_config");
    for iso_id in ["ax-live-iso", "hc-live-iso"] {
        let h = rt_cfg
            .hydrated_accounts
            .iter()
            .find(|a| a.account_id == iso_id)
            .expect("hydrated isolated account");
        assert_eq!(
            h.perp_collateral_usd,
            Decimal::ZERO,
            "Isolated-perp-wallet account {iso_id} MUST fail closed to $0 perp_collateral_usd when perp_wallet_balance_usd is None"
        );
        assert_eq!(h.spot_balances.get("USDT"), Some(&dec!(10_000)));
    }
    let h_bb = rt_cfg
        .hydrated_accounts
        .iter()
        .find(|a| a.account_id == "bb-live-pm")
        .expect("hydrated Bybit PM account");
    assert_eq!(h_bb.perp_collateral_usd, dec!(8_200));
    assert_eq!(h_bb.perp_used_margins_usd.get("ETH/USDC"), Some(&dec!(1_800)));

    // --- Part B: Groups 4.1, 4.2 (Failure Mode A & Failure Mode B), 4.3 (Atomic Persistence + Outbox), 4.4 (Desk Scrub) ---
    let mk_leg = |idx: usize,
                  ex: ExchangeId,
                  acct: &str,
                  sym: &str,
                  inst: InstrumentType,
                  side: Side,
                  px: Decimal|
     -> LegExecutionResult {
        LegExecutionResult {
            leg_index: idx,
            client_order_id: format!("c-{idx}"),
            exchange: ex,
            account_id: Some(acct.to_string()),
            symbol: sym.to_string(),
            instrument: inst,
            side,
            requested_qty: Decimal::ONE,
            filled_qty: Decimal::ONE,
            avg_fill_price: px,
            fee_usd: Decimal::ZERO,
            authoritative_fee_usd: Some(Decimal::ZERO),
            fee_in_base_qty: Decimal::ZERO,
            quote_to_usd_fx: Some(Decimal::ONE),
            success: true,
            is_rollback: false,
            certainty: OrderDeliveryCertainty::Confirmed,
            exchange_order_id: Some(format!("o-{idx}-{px}")),
            error: None,
            latency_us: 10,
            execution_microstructure: None,
        }
    };
    let mk_atomic = |inst_id: &str, acct_b: &str, ts: i64, pnl: Decimal| -> ExecutionReport {
        let eid = Uuid::new_v4();
        ExecutionReport {
            schema_version: CURRENT_SCHEMA_VERSION,
            execution_instance_id: Some(inst_id.to_string()),
            execution_id: eid,
            opportunity_id: eid,
            round_trip_id: eid,
            execution_role: ExecutionRole::Atomic,
            cost_model_version: None,
            strategy: StrategyKind::Spatial,
            summary: "spatial:ETH/USDT".to_string(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(3_000),
            calibrated_ev_usd: None,
            realized_pnl_usd: pnl,
            total_fees_usd: Decimal::ZERO,
            leg_results: vec![
                mk_leg(
                    0,
                    ExchangeId::Binance,
                    acct_b,
                    "ETH/USDT",
                    InstrumentType::Spot,
                    Side::Buy,
                    dec!(3_000),
                ),
                mk_leg(
                    1,
                    ExchangeId::Okx,
                    "okx-r6-sub",
                    "ETH/USDT",
                    InstrumentType::Perp,
                    Side::Sell,
                    dec!(3_000) + pnl,
                ),
            ],
            rollback_results: Vec::new(),
            total_latency_us: 20,
            timestamp_ms: ts,
            notes: String::new(),
        }
    };

    // 1. Group 4.3 + 4.1 + 4.4: 原子持久化 + 有界重试信箱 + 旧时间戳未建链孤儿成交自愈 + Desk 深度脱敏
    let dir_41 = std::env::temp_dir().join(format!("arb_r6_41_43_{}", Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&dir_41);
    let base_ts = 1_781_000_000_000i64;
    let delayed_unlinked_rt_id: Uuid;
    {
        let mut c1 = SystemConfig::paper_sandbox_default();
        c1.seed_demo_data = false;
        let e1 = ArbitrageEngine::try_new_with_persistence(
            ConfigManager::new_in_memory(c1),
            Some(&dir_41),
        )
        .unwrap();
        e1.rule_engine
            .upsert_instance_cas(
                StrategyInstance {
                    instance_id: "r6-atomic-inst".to_string(),
                    name: "R6 Atomic".to_string(),
                    archetype: StrategyArchetype::SpatialTakerTaker,
                    stage: InstanceLifecycleStage::ShadowPaper,
                    enabled: true,
                    symbols: vec!["ETH/USDT".to_string()],
                    ..Default::default()
                },
                None,
            )
            .unwrap();

        // Group 4.3: 注入 1 次闭环写失败，随后执行完整的 `record_instance_execution` + `record_execution`：
        // 持久层必须保持 0 条 `executions` 与 0 条 `round_trips`（100% 原子回滚，零未建链孤儿行），且脏写重试信箱深度 == 1！
        e1.db.inject_round_trip_write_failures(1);
        let tx_fail_exec = mk_atomic("r6-atomic-inst", "ledger-only-vip99", base_ts + 2_000, dec!(15));
        let tx_fail_eid = tx_fail_exec.execution_id;
        e1.rule_engine
            .record_instance_execution("r6-atomic-inst", &tx_fail_exec, true);
        e1.record_execution(tx_fail_exec);
        assert_eq!(
            e1.db.load_all_executions_unbounded().unwrap().len(),
            0,
            "Atomic persist_execution_with_round_trip rollback MUST NOT leave unlinked execution row in DB"
        );
        assert_eq!(e1.db.load_round_trips().unwrap().len(), 0);
        assert_eq!(e1.rule_engine.dirty_persistence_outbox_len(), 1);

        // 下一笔成交到达（`ts = base_ts + 5_000`）时自动排空重试信箱，两笔成交与闭环全部落库！
        let tx_next_exec = mk_atomic("r6-atomic-inst", "ledger-only-vip99", base_ts + 5_000, dec!(20));
        e1.rule_engine
            .record_instance_execution("r6-atomic-inst", &tx_next_exec, true);
        e1.record_execution(tx_next_exec);
        assert_eq!(e1.rule_engine.dirty_persistence_outbox_len(), 0);
        assert_eq!(e1.db.load_round_trips().unwrap().len(), 2);
        assert!(e1
            .db
            .load_all_executions_unbounded()
            .unwrap()
            .iter()
            .any(|x| x.execution_id == tx_fail_eid));

        // 驱逐第 1 笔闭环进归档基线（留存第 2 笔 `closed_at_ms = base_ts + 5_000`）
        assert_eq!(e1.rule_engine.evict_closed_round_trips_to_cap(1), 1);

        // Group 4.1: 模拟一笔延迟上报但携带旧时间戳 `base_ts + 1_500`（早于已归档闭环 `2_000` 与留存闭环 `5_000`！）的未建链成交落入 `executions` 表：
        let old_ts_unlinked = mk_atomic("r6-atomic-inst", "ledger-only-vip99", base_ts + 1_500, dec!(30));
        delayed_unlinked_rt_id = old_ts_unlinked.round_trip_id;
        e1.db.insert_execution(&old_ts_unlinked).unwrap();
    }
    // 冷重启：旧时间戳未建链成交绝不被 `retained_closed_watermark_ms` 毒化丢弃（$15 + $20 + $30 = $65，共 3 笔闭环），
    // 且仅存在于 `round_trip_ledger` 中的账户名 `"ledger-only-vip99"` 以及句中内嵌 `kline_oms:<instance_id>:` 均被 Desk API 100% 脱敏！
    {
        let mut c2 = SystemConfig::paper_sandbox_default();
        c2.seed_demo_data = false;
        let e2 = ArbitrageEngine::try_new_with_persistence(
            ConfigManager::new_in_memory(c2),
            Some(&dir_41),
        )
        .unwrap();
        let proj = e2.rule_engine.project_instance("r6-atomic-inst");
        assert_eq!(proj.closed_round_trips_count, 3);
        assert_eq!(
            proj.realized_pnl_usd,
            dec!(65),
            "Unlinked execution with timestamp older than retained/archived watermarks MUST heal on cold start without global timestamp poisoning"
        );
        assert!(e2
            .db
            .load_round_trips()
            .unwrap()
            .iter()
            .any(|r| r.round_trip_id == delayed_unlinked_rt_id));

        // Group 4.4(b) & (c): 将句中内嵌 `kline_oms:live::binance::ledger-only-vip99::ETH_15m:ETH/USDT:long` 与裸 `"ledger-only-vip99"` 注入告警消息，通过 `/api/v1/cluster/internal/desk-snapshot` 核验零明文泄漏
        e2.alert_mgr.emit(
            arb_control_plane::alerts::AlertSeverity::Warning,
            "kline_oms",
            "Mid-sentence route notice".to_string(),
            "Order routed via kline_oms:live::binance::ledger-only-vip99::ETH_15m:ETH/USDT:long on account ledger-only-vip99".to_string(),
        );
        let snap = e2.dashboard_snapshot();
        let wm = e2.next_desk_snapshot_watermark(now_ms + 9_000);
        let desk_m =
            arb_control_plane::web::desk_read_model::build_desk_public_read_model_with_watermark(
                &snap, wm,
            );
        let desk_json = serde_json::to_string(&desk_m).unwrap();
        assert!(
            !desk_json.contains("ledger-only-vip99"),
            "Desk read model MUST scrub account_ids discovered solely from round_trip_ledger, found in: {desk_json}"
        );
        assert!(
            !desk_json.contains("live::binance::"),
            "Desk read model MUST scrub mid-sentence kline_oms:<instance_id>: substrings, found in: {desk_json}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir_41);

    // 2. Group 4.2 Failure Mode A (`<= 4,096` RTs 但 `> 4,096` executions 启动后立即裁剪至热滑窗上限)
    //    & Failure Mode B (`T = 1` 跨日 `Open` 闭环历经 `4,150` 笔后续 `Closed` 闭环与连续两次冷重启 100% 钉住保留)
    let dir_42a = std::env::temp_dir().join(format!("arb_r6_42_mode_a_{}", Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&dir_42a);
    {
        let store_a = arb_control_plane::persistence::RelationalStore::open(Some(&dir_42a)).unwrap();
        let mut ops = Vec::with_capacity(4_210);
        for idx in 0..4_200i64 {
            let mut rejected = mk_atomic("r6-mode-a", "bn-r6-a", base_ts + idx, Decimal::ZERO);
            rejected.status = ExecutionStatus::RejectedByRisk;
            ops.push(arb_control_plane::persistence::WalPersistenceOp::Execution(
                Box::new(rejected),
            ));
        }
        for idx in 0..10i64 {
            let ok_ex = mk_atomic("r6-mode-a", "bn-r6-a", base_ts + 10_000 + idx, dec!(2));
            ops.push(arb_control_plane::persistence::WalPersistenceOp::Execution(
                Box::new(ok_ex),
            ));
        }
        store_a.insert_wal_batch(&ops).unwrap();
    }
    {
        let mut ca = SystemConfig::paper_sandbox_default();
        ca.seed_demo_data = false;
        let ea = ArbitrageEngine::try_new_with_persistence(
            ConfigManager::new_in_memory(ca),
            Some(&dir_42a),
        )
        .unwrap();
        // Failure Mode A 闭环数 = 10 (<= 4,096)，启动水合后必须建立 `archived_instance_ledger_summaries` 基线并将热内存 `executions` 裁剪至 `10 pinned + 4,096 = 4,106`（严格 < 4,210）！
        assert!(ea
            .db
            .load_governance_state_json("archived_instance_ledger_summaries")
            .unwrap()
            .is_some());
        let hot_len = ea.db.load_hot_executions_for_hydration().unwrap().len();
        assert!(
            hot_len <= 4_106,
            "Failure Mode A: post-boot hot RAM executions must be bounded to pinned(10) + 4,096, got {hot_len}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir_42a);

    let dir_42b = std::env::temp_dir().join(format!("arb_r6_42_mode_b_{}", Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&dir_42b);
    let t1_open_rt_id = Uuid::new_v4();
    {
        let store_b = arb_control_plane::persistence::RelationalStore::open(Some(&dir_42b)).unwrap();
        let t1_open_entry = ExecutionReport {
            schema_version: CURRENT_SCHEMA_VERSION,
            execution_instance_id: Some("r6-mode-b".to_string()),
            execution_id: t1_open_rt_id,
            opportunity_id: t1_open_rt_id,
            round_trip_id: t1_open_rt_id,
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::FundingRate,
            summary: "funding:BTC/USDT:entry".to_string(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(3_000),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: Decimal::ZERO,
            leg_results: vec![mk_leg(
                0,
                ExchangeId::Okx,
                "okx-r6-sub",
                "BTC/USDT",
                InstrumentType::Perp,
                Side::Sell,
                dec!(95_000),
            )],
            rollback_results: Vec::new(),
            total_latency_us: 15,
            timestamp_ms: base_ts + 1,
            notes: "T=1 long-lived open carry entry".to_string(),
        };
        store_b.insert_execution(&t1_open_entry).unwrap();
        let mut ops_b = Vec::with_capacity(4_150);
        for idx in 1..=4_150i64 {
            let closed_ex = mk_atomic("r6-mode-b", "bn-r6-b", base_ts + 1_000 + idx, dec!(1));
            ops_b.push(arb_control_plane::persistence::WalPersistenceOp::Execution(
                Box::new(closed_ex),
            ));
        }
        store_b.insert_wal_batch(&ops_b).unwrap();
    }
    // 连续两次冷启动（Boot 1 建立归档基线并裁剪 `mem.v7`；Boot 2 从磁盘重开并走增量归档水合）：`T = 1` 活跃 `Open` 闭环必须 100% 存活！
    for boot_round in 1..=2 {
        let mut cb = SystemConfig::paper_sandbox_default();
        cb.seed_demo_data = false;
        let eb = ArbitrageEngine::try_new_with_persistence(
            ConfigManager::new_in_memory(cb),
            Some(&dir_42b),
        )
        .unwrap();
        let proj_b = eb.rule_engine.project_instance("r6-mode-b");
        assert_eq!(
            proj_b.open_round_trips_count, 1,
            "Failure Mode B (boot #{boot_round}): T=1 active Open round-trip MUST remain pinned across >4,096 closed RTs!"
        );
        assert_eq!(proj_b.closed_round_trips_count, 4_150);
        assert_eq!(proj_b.realized_pnl_usd, dec!(4_150));
        let hot_execs_b = eb.db.load_hot_executions_for_hydration().unwrap();
        assert_eq!(
            hot_execs_b.len(),
            4_097,
            "Failure Mode B (boot #{boot_round}): hot RAM executions must equal 1 pinned T=1 Open + 4,096 latest Closed = 4,097"
        );
        assert!(hot_execs_b.iter().any(|e| e.execution_id == t1_open_rt_id));
    }
    let _ = std::fs::remove_dir_all(&dir_42b);
}

#[tokio::test]
async fn instance_modal_and_wizard_partial_put_payloads_deserialize_and_preserve_runtime_state() {
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.seed_demo_data = false;
    let engine = ArbitrageEngine::new(cfg);
    let bearer = login_super_admin_bearer(&engine, "sa_modal_upsert").await;
    upsert_mainnet_account(&engine, "bn-modal-1", ExchangeId::Binance, "ak-bn-modal-1");
    upsert_mainnet_account(&engine, "hot-modal-1", ExchangeId::Hotcoin, "ak-hot-modal-1");
    let app = build_router(engine.clone());

    // 1. InstanceModal.tsx exact payload shape on create (omits realized_pnl_usd, trades_count, shadow_signals_count, params, etc.)
    let modal_create_body = json!({
        "instance_id": "obs-dislocation-wick-sg-hotcoin",
        "name": "观测-主从盘异常插针与脱钩狙击 (Hotcoin 新加坡就近)",
        "archetype": "dislocation_wick_sniper",
        "stage": "shadow_paper",
        "enabled": true,
        "pause_new_orders": false,
        "depth_tier": "bbo",
        "allocated_capital_usd": 15000,
        "order_notional_usd": 800,
        "min_net_spread_bps": 120.0,
        "maker_timeout_ms": 0,
        "twap_slice_usd": 800,
        "max_breakeven_days": 2.0,
        "daily_fee_budget_usd": 0,
        "target_leverage": 3,
        "max_loss_usd": 0,
        "loss_protection_action": "stop_and_unwind",
        "symbols": ["BTC/USDT", "ETH/USDT"],
        "account_ids": ["bn-modal-1", "hot-modal-1"],
        "primary_account_id": "bn-modal-1",
        "target_account_ids": ["hot-modal-1"],
        "expected_version": 0
    });
    let res_create = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/instances?mode=create")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(modal_create_body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res_create.status(), StatusCode::OK);
    let created_json: Value =
        serde_json::from_slice(&to_bytes(res_create.into_body(), 131_072).await.unwrap()).unwrap();
    assert_eq!(created_json["instance"]["version"], 1);

    // 2. Seed an existing instance carrying server-authoritative runtime counters, survival settings, model hash, and params
    let seeded_inst = arb_control_plane::rules::StrategyInstance {
        instance_id: "obs-dislocation-wick-edit-guard".to_string(),
        name: "Edit Guard Instance".to_string(),
        archetype: arb_control_plane::rules::StrategyArchetype::DislocationWickSniper,
        stage: arb_control_plane::rules::InstanceLifecycleStage::ShadowPaper,
        enabled: true,
        allocated_capital_usd: dec!(15000),
        symbols: vec!["BTC/USDT".to_string(), "ETH/USDT".to_string()],
        account_ids: vec!["bn-modal-1".to_string(), "hot-modal-1".to_string()],
        primary_account_id: Some("bn-modal-1".to_string()),
        target_account_ids: vec!["hot-modal-1".to_string()],
        depth_tier: arb_control_plane::subscription::DepthTier::Bbo,
        min_net_spread_bps: dec!(100.0),
        order_notional_usd: dec!(800),
        realized_pnl_usd: dec!(-14.25),
        trades_count: 37,
        shadow_signals_count: 95,
        consecutive_losing_trades: 3,
        max_consecutive_losing_trades: 5,
        peak_realized_pnl_usd: dec!(22.50),
        max_drawdown_demotion_pct: dec!(4.5),
        approved_model_hash: Some("sha256:model-v1".to_string()),
        params: json!({ "wick_z": 2.8 }),
        ..Default::default()
    };
    engine
        .rule_engine
        .upsert_instance_cas(seeded_inst, None)
        .unwrap();

    // Edit via InstanceModal.tsx exact payload shape updating min_net_spread_bps=140.0 and target_leverage=2
    let modal_edit_body = json!({
        "instance_id": "obs-dislocation-wick-edit-guard",
        "name": "Edit Guard Instance",
        "archetype": "dislocation_wick_sniper",
        "stage": "shadow_paper",
        "enabled": true,
        "pause_new_orders": false,
        "depth_tier": "bbo",
        "allocated_capital_usd": 15000,
        "order_notional_usd": 800,
        "min_net_spread_bps": 140.0,
        "maker_timeout_ms": 0,
        "twap_slice_usd": 800,
        "max_breakeven_days": 2.0,
        "daily_fee_budget_usd": 0,
        "target_leverage": 2,
        "max_loss_usd": 0,
        "loss_protection_action": "stop_and_unwind",
        "symbols": ["BTC/USDT", "ETH/USDT"],
        "account_ids": ["bn-modal-1", "hot-modal-1"],
        "primary_account_id": "bn-modal-1",
        "target_account_ids": ["hot-modal-1"],
        "expected_version": 1
    });
    let res_edit = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/instances?mode=edit")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(modal_edit_body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res_edit.status(), StatusCode::OK);
    let edited = engine
        .rule_engine
        .get_instance("obs-dislocation-wick-edit-guard")
        .unwrap();
    assert_eq!(edited.version, 2);
    assert_eq!(edited.min_net_spread_bps, dec!(140.0));
    assert_eq!(edited.target_leverage, dec!(2));
    assert_eq!(edited.realized_pnl_usd, dec!(-14.25));
    assert_eq!(edited.trades_count, 37);
    assert_eq!(edited.shadow_signals_count, 95);
    assert_eq!(edited.consecutive_losing_trades, 3);
    assert_eq!(edited.peak_realized_pnl_usd, dec!(22.50));
    assert_eq!(edited.max_consecutive_losing_trades, 5);
    assert_eq!(edited.max_drawdown_demotion_pct, dec!(4.5));
    assert_eq!(
        edited.approved_model_hash.as_deref(),
        Some("sha256:model-v1")
    );
    assert_eq!(edited.params["wick_z"], 2.8);

    // 3. Explicit `"primary_account_id": null` clears manual primary so normalize_account_roles auto-ranks bn-modal-1
    let clear_primary_body = json!({
        "instance_id": "obs-dislocation-wick-edit-guard",
        "archetype": "dislocation_wick_sniper",
        "account_ids": ["hot-modal-1", "bn-modal-1"],
        "primary_account_id": null,
        "expected_version": 2
    });
    let res_clear = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/instances?mode=edit")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(clear_primary_body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res_clear.status(), StatusCode::OK);
    let cleared = engine
        .rule_engine
        .get_instance("obs-dislocation-wick-edit-guard")
        .unwrap();
    assert_eq!(cleared.version, 3);
    assert_eq!(cleared.primary_account_id.as_deref(), Some("bn-modal-1"));
    assert_eq!(cleared.target_account_ids, vec!["hot-modal-1".to_string()]);

    // 4. WizardPage.tsx exact 16-field payload shape (omits maker_timeout_ms, twap_slice_usd, max_breakeven_days, daily_fee_budget_usd, realized_pnl_usd)
    let wizard_create_body = json!({
        "instance_id": "inst-wizard-partial-1",
        "name": "Wizard Partial Create",
        "archetype": "dislocation_wick_sniper",
        "stage": "shadow_paper",
        "enabled": true,
        "pause_new_orders": false,
        "allocated_capital_usd": 5000,
        "order_notional_usd": 200,
        "min_net_spread_bps": 6.5,
        "depth_tier": "l2_top5",
        "loss_protection_action": "stop_and_unwind",
        "symbols": ["BTC/USDT", "ETH/USDT"],
        "account_ids": ["bn-modal-1", "hot-modal-1"],
        "primary_account_id": "bn-modal-1",
        "target_account_ids": ["hot-modal-1"],
        "expected_version": 0
    });
    let res_wizard = app
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/instances?mode=create")
                .header("content-type", "application/json")
                .header("authorization", &bearer)
                .body(Body::from(wizard_create_body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res_wizard.status(), StatusCode::OK);
}

#[test]
fn diagnostics_respects_per_sandbox_cold_batch_sla_budget_without_false_hot_alert() {
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.seed_demo_data = false;
    cfg.cluster.strategy_sla_budget_us = 8_000;
    let engine = ArbitrageEngine::new(cfg);

    let node_id = "worker-sla-budget-test";
    engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: node_id.into(),
                hostname: "sla-host".into(),
                region: "ap-northeast-1".into(),
                zone: "apne1-az3".into(),
                listen_addr: "10.10.10.1:9091".into(),
                worker_shards: 2,
                venue_latencies: vec![],
                tags: vec!["spot".into(), "perp".into()],
                binary_version: "1.0.0".into(),
            },
            &engine,
        )
        .unwrap();

    let mk_rt = |sandboxes: Vec<arb_types::StrategySandboxSnapshot>| {
        let mut rt = engine.cluster.snapshot();
        rt.sandboxes = sandboxes;
        rt
    };
    let send_hb = |sandboxes: Vec<arb_types::StrategySandboxSnapshot>| {
        engine
            .fleet
            .heartbeat_worker(
                arb_types::WorkerHeartbeatRequest {
                    node_id: node_id.into(),
                    cpu_usage_pct: dec!(25),
                    memory_mb: 128,
                    worker_shards: 2,
                    active_ws_streams: 10,
                    venue_latencies: vec![],
                    processed_ticks_total: 1_000,
                    opportunities_total: 1,
                    fills_total: 0,
                    realized_pnl_usd: Decimal::ZERO,
                    current_exposure_usd: Decimal::ZERO,
                    outbox_buffered: 0,
                    in_flight_legs: 0,
                    active_exposure_instance_ids: vec![],
                    shard_runtime: Some(mk_rt(sandboxes)),
                    command_acks: vec![],
                },
                &engine,
            )
            .unwrap();
    };

    // 1. Cold batch (48ms within 250ms budget) + hot sandbox (2.4ms within 8ms budget) => ZERO SLA breach alert
    send_hb(vec![
        arb_types::StrategySandboxSnapshot {
            strategy_id: "core-quant-alpha".into(),
            label: "Quant Alpha & GBDT Engine".into(),
            status: arb_types::SandboxStatus::Healthy,
            evaluations_total: 20,
            panics_caught_total: 0,
            sla_breaches_total: 0,
            sla_budget_us: 250_000,
            last_eval_us: 45_000,
            p99_eval_us: 48_000,
            max_eval_us: 52_000,
            last_error: None,
        },
        arb_types::StrategySandboxSnapshot {
            strategy_id: "inst-fast".into(),
            label: "Fast Spatial".into(),
            status: arb_types::SandboxStatus::Healthy,
            evaluations_total: 10_000,
            panics_caught_total: 0,
            sla_breaches_total: 0,
            sla_budget_us: 8_000,
            last_eval_us: 1_200,
            p99_eval_us: 2_400,
            max_eval_us: 4_100,
            last_error: None,
        },
    ]);
    let diag_ok = engine.collect_runtime_diagnostics();
    assert!(
        !diag_ok
            .issues
            .iter()
            .any(|i| i.code == "perf_strategy_sla_breach"),
        "cold batch within its own 250ms budget must not raise hot 8ms SLA alert: {:?}",
        diag_ok.issues
    );

    // 2. Hot sandbox exceeding its own 8ms budget (12ms > 8ms) => MUST raise alert naming 'inst-slow'
    send_hb(vec![
        arb_types::StrategySandboxSnapshot {
            strategy_id: "core-quant-alpha".into(),
            label: "Quant Alpha & GBDT Engine".into(),
            status: arb_types::SandboxStatus::Healthy,
            evaluations_total: 21,
            panics_caught_total: 0,
            sla_breaches_total: 0,
            sla_budget_us: 250_000,
            last_eval_us: 45_000,
            p99_eval_us: 48_000,
            max_eval_us: 52_000,
            last_error: None,
        },
        arb_types::StrategySandboxSnapshot {
            strategy_id: "inst-slow".into(),
            label: "Slow Spatial".into(),
            status: arb_types::SandboxStatus::ThrottledSla,
            evaluations_total: 1_000,
            panics_caught_total: 0,
            sla_breaches_total: 5,
            sla_budget_us: 8_000,
            last_eval_us: 12_500,
            p99_eval_us: 12_000,
            max_eval_us: 19_000,
            last_error: None,
        },
    ]);
    let diag_breach = engine.collect_runtime_diagnostics();
    let breach = diag_breach
        .issues
        .iter()
        .find(|i| i.code == "perf_strategy_sla_breach")
        .expect("hot sandbox exceeding 8ms budget must trigger perf_strategy_sla_breach");
    assert!(
        breach.summary.contains("inst-slow"),
        "alert summary must identify offending sandbox 'inst-slow', got: {}",
        breach.summary
    );
    assert!(breach.summary.contains("8000"));
}
