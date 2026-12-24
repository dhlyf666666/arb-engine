//! 专职数据湖节点 (`arb-data-node`) 集群安全隔离、双地域主采租约 Failover、
//! OOS 门禁晋升 GBDT 模型广播与 OSS 预签名直链防穿越集成测试。

use axum::body::Body;
use axum::http::{Request, StatusCode};
use rust_decimal_macros::dec;
use tower::ServiceExt;

use arb_control_plane::config::SystemConfig;
use arb_control_plane::engine::ArbitrageEngine;
use arb_control_plane::fleet::DataLakeCoordinator;
use arb_control_plane::quant::ml_trainer::{FlatGbdtTree, GbdtNode, QuantGbdtModel};
use arb_control_plane::types::{
    sign_cluster_request_v2, ClusterPrincipalRole, DataNodeHeartbeatRequest, DiskWatermarkState,
    ExchangeId, LakeArchivedObjectEntry, LakeDatasetKind, PromotedGbdtModelPushRequest,
    WorkerNodeStatus,
};
use arb_control_plane::web::build_router;
use arb_lake::{OssClient, OssConfig};

fn valid_promoted_model(generation: u64, t_stat: f32) -> QuantGbdtModel {
    QuantGbdtModel {
        generation,
        trained_at_ms: 1_780_000_000_000,
        trained_up_to_ms: 1_780_000_000_000,
        learning_rate: 0.08,
        entry_threshold_bps: 6.0,
        base_long_bps: 1.5,
        base_short_bps: -0.5,
        long_trees: vec![FlatGbdtTree {
            nodes: vec![GbdtNode {
                feature_idx: -1,
                threshold: 0.0,
                left_child: 0,
                right_child: 0,
                leaf_value: 4.2,
                nan_goes_left: true,
            }],
        }],
        short_trees: Vec::new(),
        oos_win_rate_pct: 58.0,
        oos_avg_net_bps: 3.2,
        oos_ic: 0.09,
        oos_signals: 16,
        oos_t_stat: t_stat,
        top_features: Vec::new(),
    }
}

#[tokio::test]
async fn data_lake_dual_region_affinity_failover_and_oos_gated_model_broadcast() {
    let coordinator = DataLakeCoordinator::new();
    let t0 = 1_780_000_000_000i64;
    let symbols = vec!["BTC/USDT".to_string(), "ETH/USDT".to_string()];

    // 1. 东京与新加坡双节点同时在线：应按亲和力正交切分 6 所（零重叠）
    coordinator.ingest_heartbeat(
        DataNodeHeartbeatRequest {
            node_id: "dn-tyo-01".to_string(),
            region: "ap-northeast-1".to_string(),
            zone: "apne1-az1".to_string(),
            active_ws_streams: 12,
            recorded_book_frames_total: 1000,
            dropped_tape_frames_total: 0,
            spool_pending_bytes: 0,
            uploaded_objects_total: 2,
            uploaded_bytes_total: 4096,
            crc64_verified_total: 2,
            upload_errors_total: 0,
            disk_used_pct: dec!(32.0),
            watermark_state: DiskWatermarkState::Normal,
            active_gbdt_generation: 0,
            feature_store_status_json: None,
            recent_objects: Vec::new(),
            last_upload_at_ms: Some(t0),
            reference_books: Vec::new(),
            reference_funding: Vec::new(),
        },
        symbols.clone(),
        t0,
    );
    let sg_sync = coordinator.ingest_heartbeat(
        DataNodeHeartbeatRequest {
            node_id: "dn-sg-01".to_string(),
            region: "ap-southeast-1".to_string(),
            zone: "apse1-az1".to_string(),
            active_ws_streams: 10,
            recorded_book_frames_total: 800,
            dropped_tape_frames_total: 0,
            spool_pending_bytes: 0,
            uploaded_objects_total: 1,
            uploaded_bytes_total: 2048,
            crc64_verified_total: 1,
            upload_errors_total: 0,
            disk_used_pct: dec!(28.0),
            watermark_state: DiskWatermarkState::Normal,
            active_gbdt_generation: 0,
            feature_store_status_json: None,
            recent_objects: Vec::new(),
            last_upload_at_ms: Some(t0),
            reference_books: Vec::new(),
            reference_funding: Vec::new(),
        },
        symbols.clone(),
        t0,
    );
    let snap = coordinator.status_snapshot(t0);
    let tyo_exs = snap
        .ingestion_leases
        .iter()
        .find(|l| l.node_id == "dn-tyo-01")
        .unwrap()
        .assigned_exchanges
        .clone();
    let sg_exs = sg_sync.assigned_lease.unwrap().assigned_exchanges;
    assert_eq!(tyo_exs, vec![ExchangeId::Binance, ExchangeId::Okx, ExchangeId::Bybit]);
    assert_eq!(sg_exs, vec![ExchangeId::Hyperliquid, ExchangeId::Hotcoin, ExchangeId::Astralx]);

    // 2. 东京节点失联超过 HEARTBEAT_TIMEOUT_MS (>= LEASE_TTL_MS + 7_000 = 22s) 后，新加坡节点自动递增 epoch 接管全部 6 所
    let sg_failover = coordinator.ingest_heartbeat(
        DataNodeHeartbeatRequest {
            node_id: "dn-sg-01".to_string(),
            region: "ap-southeast-1".to_string(),
            zone: "apse1-az1".to_string(),
            active_ws_streams: 24,
            recorded_book_frames_total: 1200,
            dropped_tape_frames_total: 0,
            spool_pending_bytes: 0,
            uploaded_objects_total: 3,
            uploaded_bytes_total: 6144,
            crc64_verified_total: 3,
            upload_errors_total: 0,
            disk_used_pct: dec!(35.0),
            watermark_state: DiskWatermarkState::Normal,
            active_gbdt_generation: 0,
            feature_store_status_json: None,
            recent_objects: Vec::new(),
            last_upload_at_ms: Some(t0 + 23_000),
            reference_books: Vec::new(),
            reference_funding: Vec::new(),
        },
        symbols,
        t0 + 23_000,
    );
    let lease = sg_failover.assigned_lease.unwrap();
    assert_eq!(lease.assigned_exchanges.len(), 6);
    assert_eq!(
        coordinator
            .status_snapshot(t0 + 23_000)
            .data_nodes
            .iter()
            .find(|n| n.node_id == "dn-tyo-01")
            .unwrap()
            .status,
        WorkerNodeStatus::Offline
    );

    // 3. 模型晋升 OOS 门禁 Fail-Closed：低 t-stat 必须拒收，合法模型接纳且拒绝代数倒退
    let bad_model = valid_promoted_model(1, 0.4);
    assert!(coordinator
        .accept_promoted_model(PromotedGbdtModelPushRequest {
            node_id: "dn-sg-01".to_string(),
            lease_epoch: lease.lease_epoch,
            generation: 1,
            model_json: bad_model.to_json_string().unwrap(),
            oss_model_key: "v1/models/bad.json".to_string(),
            dataset_sha256: "sha".to_string(),
            trained_at_ms: t0 + 20_000,
        })
        .is_err());

    let good_model = valid_promoted_model(2, 2.4);
    assert_eq!(
        coordinator
            .accept_promoted_model(PromotedGbdtModelPushRequest {
                node_id: "dn-sg-01".to_string(),
                lease_epoch: lease.lease_epoch,
                generation: 2,
                model_json: good_model.to_json_string().unwrap(),
                oss_model_key: "v1/models/gen2.json".to_string(),
                dataset_sha256: "sha-ok".to_string(),
                trained_at_ms: t0 + 21_000,
            })
            .unwrap(),
        2
    );
    assert_eq!(coordinator.current_promoted_model().unwrap().0, 2);
}

#[tokio::test]
async fn data_node_v2_role_isolation_and_presign_guard() {
    let secret = "test-cluster-secret-for-data-node-2026";
    std::env::set_var("ARB_CLUSTER_SECRET", secret);
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.database.url.clear();
    let mut engine = ArbitrageEngine::new(cfg);
    let oss = OssClient::new(OssConfig {
        enabled: true,
        endpoint: "http://127.0.0.1:19999".to_string(),
        region: "ap-southeast-1".to_string(),
        bucket: "arb-test-bucket".to_string(),
        prefix: "v1".to_string(),
        ram_role: None,
        metadata_url: String::new(),
        access_key_id: Some("MOCK_AK".to_string()),
        access_key_secret: Some("MOCK_SK".to_string()),
        security_token: None,
        max_upload_mbps: 16,
    })
    .unwrap();
    engine.data_lake = DataLakeCoordinator::new().with_oss_client(oss);
    engine.data_lake.ingest_heartbeat(
        DataNodeHeartbeatRequest {
            node_id: "dn-sg-01".to_string(),
            region: "ap-southeast-1".to_string(),
            zone: "apse1-az1".to_string(),
            active_ws_streams: 4,
            recorded_book_frames_total: 100,
            dropped_tape_frames_total: 0,
            spool_pending_bytes: 0,
            uploaded_objects_total: 1,
            uploaded_bytes_total: 1024,
            crc64_verified_total: 1,
            upload_errors_total: 0,
            disk_used_pct: dec!(20.0),
            watermark_state: DiskWatermarkState::Normal,
            active_gbdt_generation: 0,
            feature_store_status_json: None,
            recent_objects: vec![LakeArchivedObjectEntry {
                object_key: "v1/dataset=feature_store/region=ap-southeast-1/dt=2026-12-19/features_2026-12-19_compacted.parquet".to_string(),
                file_name: "features_2026-12-19_compacted.parquet".to_string(),
                dataset: LakeDatasetKind::FeatureStore,
                region: "ap-southeast-1".to_string(),
                node_id: "dn-sg-01".to_string(),
                rows_count: 500,
                size_bytes: 1024,
                crc64_ecma: "12345".to_string(),
                sha256_hex: "abc".to_string(),
                verified_on_oss: true,
                created_at_ms: 1_780_000_000_000,
            }],
            last_upload_at_ms: Some(1_780_000_000_000),
            reference_books: Vec::new(),
            reference_funding: Vec::new(),
        },
        vec!["BTC/USDT".to_string()],
        chrono::Utc::now().timestamp_millis(),
    );

    let app = build_router(engine.clone());

    // 1. 越权拦截：Worker 签名访问 DataNode 端点必须返回 401/403
    let body = serde_json::to_vec(&serde_json::json!({
        "node_id": "dn-sg-01",
        "region": "ap-southeast-1",
        "zone": "apse1-az1",
        "active_ws_streams": 0,
        "recorded_book_frames_total": 0,
        "dropped_tape_frames_total": 0,
        "spool_pending_bytes": 0,
        "uploaded_objects_total": 0,
        "uploaded_bytes_total": 0,
        "crc64_verified_total": 0,
        "upload_errors_total": 0,
        "disk_used_pct": "10.0",
        "watermark_state": "normal",
        "active_gbdt_generation": 0
    }))
    .unwrap();
    let bad_signed = sign_cluster_request_v2(
        secret,
        ClusterPrincipalRole::Worker,
        "worker-01",
        chrono::Utc::now().timestamp_millis(),
        "POST",
        "/api/v1/cluster/internal/data-node/heartbeat",
        &body,
    )
    .unwrap();
    let mut bad_req = Request::builder()
        .method("POST")
        .uri("/api/v1/cluster/internal/data-node/heartbeat")
        .header("content-type", "application/json");
    for (k, v) in bad_signed.as_header_pairs() {
        bad_req = bad_req.header(k, v);
    }
    let bad_resp = app.clone().oneshot(bad_req.body(Body::from(body)).unwrap()).await.unwrap();
    assert!(
        matches!(bad_resp.status(), StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN),
        "Worker signature must be denied on DataNode endpoint, got {}",
        bad_resp.status()
    );

    // 2. 验证路径穿越 key 在受控解析中直接被拦截
    assert!(engine.data_lake.resolve_verified_object_key("../secret.env").is_none());
    assert!(engine
        .data_lake
        .resolve_verified_object_key("features_2026-12-19_compacted.parquet")
        .is_some());
}
