//! Prometheus 指标、运行自检报告、分片沙盒压测、分布式节点编排以及 Worker / Desk 内部认证 RPC 接口。

use super::*;

// --- 10. Prometheus /metrics OpenMetrics Exporter ---

/// 判断来自公网反向代理（携带 `X-Forwarded-For`）的监控请求是否已携带有效 RBAC 会话或 v2 零明文集群签名；本机直连探针保持免配置兼容。
fn is_public_observability_authorized(
    headers: &HeaderMap,
    engine: &ArbitrageEngine,
    path: &str,
) -> bool {
    let from_external_proxy = headers.contains_key("x-arb-external-peer")
        || headers.contains_key("x-forwarded-for")
        || headers.contains_key("x-real-ip");
    let force_auth = std::env::var("ARB_PROTECT_PUBLIC_METRICS")
        .ok()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    if !from_external_proxy && !force_auth {
        return true;
    }
    if resolve_request_session(headers, engine).is_ok() {
        return true;
    }
    let view = extract_cluster_v2_header_view(headers);
    engine
        .fleet
        .verify_v2_rpc(crate::types::ClusterPrincipalRole::Worker, view, "GET", path, Some(b""))
        .is_ok()
        || engine
            .fleet
            .verify_v2_rpc(crate::types::ClusterPrincipalRole::Desk, view, "GET", path, Some(b""))
            .is_ok()
        || engine
            .fleet
            .verify_v2_rpc(
                crate::types::ClusterPrincipalRole::Reconciler,
                view,
                "GET",
                path,
                Some(b""),
            )
            .is_ok()
}

pub async fn prometheus_metrics(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if !is_public_observability_authorized(&headers, &engine, "/metrics") {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "ok": false, "error": "Authentication required for external metrics access" })),
        )
            .into_response();
    }
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        engine.export_prometheus_metrics(),
    )
        .into_response()
}

/// 健康自检接口：本机探针直接放行，经外网反向代理访问时要求携带有效会话或 v2 集群签名，原生异步执行数据库巡检。
pub async fn get_runtime_diagnostics_public(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if !is_public_observability_authorized(&headers, &engine, "/api/health/diagnostics") {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "ok": false, "error": "Authentication required for external diagnostics access" })),
        )
            .into_response();
    }
    let report = engine.collect_runtime_diagnostics_async().await;
    Json(report).into_response()
}

/// 管理端认证版全链路运行诊断报告接口，原生异步采集数据库与系统自检快照，返回包含告警与组件建议的完整状态。
pub async fn get_runtime_diagnostics_admin(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    let decay = engine.backtest_lab.decay_summary();
    let report = engine.collect_runtime_diagnostics_async().await;
    Json(json!({
        "ok": true,
        "diagnostics": report,
        "alpha_decay": decay,
    }))
    .into_response()
}

// --- 11. v2.0 Cluster Sharding, Strategy Fault Sandbox & 500-Pair Stress Benchmark APIs ---

pub async fn get_cluster_runtime(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "cluster": engine.cluster.snapshot()
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct ResizeShardsRequest {
    pub worker_shards: usize,
}

pub async fn resize_cluster_shards_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<ResizeShardsRequest>,
) -> impl IntoResponse {
    let sess = match require_super_admin_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let applied = engine.resize_cluster_shards(req.worker_shards);
    engine.audit_store.record(
        sess.username,
        "cluster",
        "resize_shards",
        format!(
            "Hot-resized partitioned strategy worker shards to {} and rebuilt O(1) FNV-1a symbol index",
            applied
        ),
        engine.config_mgr.version(),
    );
    engine.publish_rcu_snapshot();
    Json(json!({
        "ok": true,
        "worker_shards": applied,
        "cluster": engine.cluster.snapshot()
    }))
    .into_response()
}

pub async fn reset_strategy_sandbox(
    headers: HeaderMap,
    Path(strategy_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let restored = engine.cluster.sandbox.reset_sandbox(&strategy_id);
    if restored {
        engine.audit_store.record(
            sess.username,
            "cluster",
            "reset_strategy_sandbox",
            format!(
                "Cleared quarantine and restored strategy sandbox '{}'",
                strategy_id
            ),
            engine.config_mgr.version(),
        );
        engine.publish_rcu_snapshot();
    }
    Json(json!({
        "ok": restored,
        "strategy_id": strategy_id,
        "cluster": engine.cluster.snapshot()
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct FaultDrillRequest {
    pub strategy_id: String,
}

pub async fn trigger_sandbox_fault_drill(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<FaultDrillRequest>,
) -> impl IntoResponse {
    let sess = match require_super_admin_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if engine.config_mgr.get().execution_mode == crate::config::ExecutionMode::Live {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "Safety Guard: sandbox panic drills are prohibited while execution_mode is 'live'"
            })),
        )
            .into_response();
    }
    let label = match req.strategy_id.as_str() {
        "core-spatial" => "Cross-CEX Spatial Engine",
        "core-funding" => "Spot-Perp Funding Engine",
        "core-triangular" => "Auto-Graph Triangular Engine",
        "core-dislocation-sniper" => "Dislocation & Wick Sniper Engine",
        other => other,
    };
    engine
        .cluster
        .sandbox
        .arm_fault_drill(&req.strategy_id, label);

    // Immediately evaluate a dirty batch so catch_unwind isolates the panic deterministically
    let probe_batch = vec![
        "BTC/USDT".to_string(),
        "ETH/BTC".to_string(),
        "SOL/USDT".to_string(),
    ];
    engine.evaluate_shard_dirty_batch(&probe_batch).await;

    engine.audit_store.record(
        sess.username,
        "cluster",
        "sandbox_fault_drill",
        format!(
            "Injected real Rust panic drill into sandbox '{}' -> isolated via std::panic::catch_unwind",
            req.strategy_id
        ),
        engine.config_mgr.version(),
    );
    engine.publish_rcu_snapshot();

    Json(json!({
        "ok": true,
        "strategy_id": req.strategy_id,
        "message": format!("Fault drill executed: '{}' panic caught & quarantined without crashing shard!", req.strategy_id),
        "cluster": engine.cluster.snapshot()
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct StressBenchmarkRequest {
    #[serde(default = "default_bench_pairs")]
    pub num_pairs: usize,
    #[serde(default = "default_bench_strategies")]
    pub num_strategies: usize,
    #[serde(default = "default_bench_shards")]
    pub num_shards: usize,
    #[serde(default = "default_bench_ticks")]
    pub burst_ticks: u64,
}

fn default_bench_pairs() -> usize {
    500
}
fn default_bench_strategies() -> usize {
    60
}
fn default_bench_shards() -> usize {
    8
}
fn default_bench_ticks() -> u64 {
    25_000
}

pub async fn run_cluster_stress_benchmark(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<StressBenchmarkRequest>,
) -> impl IntoResponse {
    let sess = match require_super_admin_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };

    let report = engine.cluster.run_high_scale_stress_benchmark(
        req.num_pairs.clamp(1, BENCHMARK_MAX_PAIRS),
        req.num_strategies.clamp(1, BENCHMARK_MAX_STRATEGIES),
        req.num_shards.clamp(1, BENCHMARK_MAX_SHARDS),
        req.burst_ticks.clamp(100, BENCHMARK_MAX_BURST_TICKS),
    );
    engine.cluster.set_last_benchmark(report.clone());
    engine.audit_store.record(
        sess.username,
        "cluster",
        "stress_benchmark",
        format!(
            "Ran {} pairs x {} strategies x {} ticks stress benchmark across {} shards ({} ticks/s, pruned {}%)",
            report.simulated_pairs,
            report.simulated_strategies,
            report.burst_ticks_injected,
            report.worker_shards,
            report.throughput_ticks_per_sec,
            report.inverted_index_pruned_pct
        ),
        engine.config_mgr.version(),
    );
    engine.publish_rcu_snapshot();

    Json(json!({
        "ok": true,
        "report": report,
        "cluster": engine.cluster.snapshot()
    }))
    .into_response()
}

// --- 12. v3.0 Distributed Control-Plane & Autonomous Worker Fleet Scheduling APIs ---

/// 从入站请求头提取集群 v2 零明文签名头视图（仅检测旧版 `x-cluster-node-token` 是否违规携带以执行阻断）。
pub(crate) fn extract_cluster_v2_header_view(
    headers: &HeaderMap,
) -> crate::types::ClusterInboundHeaderView<'_> {
    let hdr = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    crate::types::ClusterInboundHeaderView {
        version: hdr(crate::types::CLUSTER_AUTH_VERSION_HEADER),
        principal: hdr(crate::types::CLUSTER_PRINCIPAL_HEADER),
        timestamp: hdr(crate::types::CLUSTER_TIMESTAMP_HEADER),
        nonce: hdr(crate::types::CLUSTER_NONCE_HEADER),
        body_sha256: hdr(crate::types::CLUSTER_BODY_SHA256_HEADER),
        signature: hdr(crate::types::CLUSTER_SIGNATURE_HEADER),
        legacy_cleartext_token: hdr(crate::types::LEGACY_CLUSTER_TOKEN_HEADER),
    }
}

/// 校验入站集群内部 v2 角色签名、请求体 SHA-256 摘要与 Nonce 防重放，失败时返回标准 `401 Unauthorized` 响应。
pub(crate) fn verify_internal_v2_request(
    headers: &HeaderMap,
    engine: &ArbitrageEngine,
    expected_role: crate::types::ClusterPrincipalRole,
    method: &str,
    path: &str,
    body_bytes: &[u8],
) -> Result<String, axum::response::Response> {
    let view = extract_cluster_v2_header_view(headers);
    engine
        .fleet
        .verify_v2_rpc(expected_role, view, method, path, Some(body_bytes))
        .map_err(|reason| {
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "ok": false, "error": reason })),
            )
                .into_response()
        })
}

/// 先在原始请求体字节流上完成 v2 角色签名与 SHA-256 完整性验签，验签通过后返回已认证的 `principal_id` 与反序列化 JSON 载荷。
pub(super) fn verify_and_parse_internal_post_with_principal<T: serde::de::DeserializeOwned>(
    headers: &HeaderMap,
    engine: &ArbitrageEngine,
    expected_role: crate::types::ClusterPrincipalRole,
    path: &str,
    body: &[u8],
) -> Result<(String, T), axum::response::Response> {
    let principal = verify_internal_v2_request(headers, engine, expected_role, "POST", path, body)?;
    let parsed = serde_json::from_slice::<T>(body).map_err(|err| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": format!("Malformed JSON payload: {}", err) })),
        )
            .into_response()
    })?;
    Ok((principal, parsed))
}

/// 先在原始请求体字节流上完成 v2 角色签名与 SHA-256 完整性验签，验签通过后再反序列化 JSON 载荷。
pub(super) fn verify_and_parse_internal_post<T: serde::de::DeserializeOwned>(
    headers: &HeaderMap,
    engine: &ArbitrageEngine,
    expected_role: crate::types::ClusterPrincipalRole,
    path: &str,
    body: &[u8],
) -> Result<T, axum::response::Response> {
    verify_and_parse_internal_post_with_principal(headers, engine, expected_role, path, body)
        .map(|(_, parsed)| parsed)
}

pub async fn get_admin_fleet(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "fleet": engine.fleet.snapshot(&engine)
    }))
    .into_response()
}

pub async fn assign_strategy_to_worker(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<crate::types::AssignStrategyNodeRequest>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };

    match engine.fleet.assign_strategy(req.clone(), &engine) {
        Ok(lease) => {
            engine.audit_store.record(
                sess.username,
                "fleet_scheduler",
                "assign_strategy_node",
                format!(
                    "Scheduled strategy '{}' -> {:?} (policy={:?}, lease_epoch={})",
                    lease.instance_id,
                    lease.assigned_node_id,
                    lease.placement_policy,
                    lease.lease_epoch
                ),
                engine.config_mgr.version(),
            );
            engine.publish_rcu_snapshot();
            Json(json!({
                "ok": true,
                "lease": lease,
                "fleet": engine.fleet.snapshot(&engine)
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct NodeDrainRequest {
    pub drain: bool,
}

pub async fn drain_or_resume_worker_node(
    headers: HeaderMap,
    Path(node_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<NodeDrainRequest>,
) -> impl IntoResponse {
    let sess = match require_super_admin_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };

    match engine.fleet.set_node_drain(&node_id, req.drain, &engine) {
        Ok(events) => {
            engine.audit_store.record(
                sess.username,
                "fleet_scheduler",
                if req.drain {
                    "drain_node"
                } else {
                    "resume_node"
                },
                format!(
                    "{} worker node '{}' (migrated {} strategy leases)",
                    if req.drain { "Drained" } else { "Resumed" },
                    node_id,
                    events.len()
                ),
                engine.config_mgr.version(),
            );
            engine.publish_rcu_snapshot();
            Json(json!({
                "ok": true,
                "node_id": node_id,
                "drain": req.drain,
                "migrated_events": events,
                "fleet": engine.fleet.snapshot(&engine)
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

pub async fn trigger_worker_failover_drill(
    headers: HeaderMap,
    Path(node_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_super_admin_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };

    match engine.fleet.simulate_node_outage_drill(&node_id, &engine) {
        Ok(events) => {
            engine.alert_mgr.emit(
                crate::alerts::AlertSeverity::Critical,
                "fleet_failover_drill",
                format!("Node Crash Drill ({}) — Fencing Lease Failover Executed", node_id),
                format!(
                    "Revoked stale lease on '{}' and automatically migrated {} strategies to surviving online workers with incremented lease_epoch.",
                    node_id,
                    events.len()
                ),
            );
            engine.audit_store.record(
                sess.username,
                "fleet_scheduler",
                "node_failover_drill",
                format!(
                    "Simulated outage on '{}' -> fenced stale epoch and migrated {} strategies",
                    node_id,
                    events.len()
                ),
                engine.config_mgr.version(),
            );
            engine.publish_rcu_snapshot();
            Json(json!({
                "ok": true,
                "node_id": node_id,
                "migrated_events": events,
                "fleet": engine.fleet.snapshot(&engine)
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

pub async fn update_fleet_policy_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<crate::types::FleetPolicyUpdateRequest>,
) -> impl IntoResponse {
    let sess = match require_super_admin_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    engine.fleet.update_policy(req.clone());
    engine.audit_store.record(
        sess.username,
        "fleet_scheduler",
        "update_fleet_policy",
        format!(
            "Updated fleet policy (auto_failover={}, lease_ttl={}ms, hb_timeout={}ms)",
            req.auto_failover_enabled, req.lease_ttl_ms, req.heartbeat_timeout_ms
        ),
        engine.config_mgr.version(),
    );
    engine.publish_rcu_snapshot();
    Json(json!({
        "ok": true,
        "fleet": engine.fleet.snapshot(&engine)
    }))
    .into_response()
}

// --- Worker <-> Control-Plane Authenticated Internal RPC ---

pub async fn internal_worker_register(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let (principal_id, req): (String, crate::types::WorkerRegisterRequest) =
        match verify_and_parse_internal_post_with_principal(
            &headers,
            &engine,
            crate::types::ClusterPrincipalRole::Worker,
            "/api/v1/cluster/internal/register",
            &body,
        ) {
            Ok(parsed) => parsed,
            Err(resp) => return resp,
        };
    if req.node_id != principal_id {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "Cluster principal mismatch on worker register" })),
        )
            .into_response();
    }
    match engine.fleet.register_worker(req, &engine) {
        Ok(sync) => {
            engine.publish_rcu_snapshot();
            let sealed = engine.fleet.seal_sync_response_for_worker(&principal_id, sync);
            (StatusCode::OK, Json(sealed)).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

pub async fn internal_worker_heartbeat(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let (principal_id, req): (String, crate::types::WorkerHeartbeatRequest) =
        match verify_and_parse_internal_post_with_principal(
            &headers,
            &engine,
            crate::types::ClusterPrincipalRole::Worker,
            "/api/v1/cluster/internal/heartbeat",
            &body,
        ) {
            Ok(parsed) => parsed,
            Err(resp) => return resp,
        };
    if req.node_id != principal_id {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "Cluster principal mismatch on worker heartbeat" })),
        )
            .into_response();
    }
    match engine.fleet.heartbeat_worker(req, &engine) {
        Ok(sync) => {
            let sealed = engine.fleet.seal_sync_response_for_worker(&principal_id, sync);
            (StatusCode::OK, Json(sealed)).into_response()
        }
        Err(err) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// 工作节点遥测上报扩展信封：兼容旧版 `WorkerTelemetryPushRequest`，并附带工作节点直连交易所的精简盘口、资金费率镜像、原位信号衰减样本与列式特征库快照。
#[derive(Debug, Deserialize)]
pub struct WorkerTelemetryEnvelope {
    /// 按执行编号传输实例，旧节点缺少映射时保持未归属。
    #[serde(default)]
    pub execution_owners: std::collections::HashMap<uuid::Uuid, String>,
    #[serde(flatten)]
    pub base: crate::types::WorkerTelemetryPushRequest,
    #[serde(default)]
    pub venue_books: Vec<crate::types::OrderBookSnapshot>,
    #[serde(default)]
    pub venue_funding: Vec<crate::types::FundingRateTick>,
    #[serde(default)]
    pub decay_samples: Vec<crate::backtest::AlphaDecaySample>,
    #[serde(default)]
    pub feature_store_status: Option<crate::quant::FeatureStoreStatusSnapshot>,
    #[serde(default)]
    pub instance_gate_notices: std::collections::HashMap<String, crate::rules::StrategyGateNotice>,
}

/// 校验工作节点长连接双工遥测流握手阶段的集群 v2 角色隔离签名头。
pub(crate) fn verify_cluster_stream_handshake(
    headers: &HeaderMap,
    engine: &ArbitrageEngine,
) -> Result<String, axum::response::Response> {
    verify_internal_v2_request(
        headers,
        engine,
        crate::types::ClusterPrincipalRole::Worker,
        "GET",
        "/api/v1/cluster/internal/stream",
        b"",
    )
}

/// 校验只读观测端 `arb-desk-api` 常驻压缩推送流握手阶段的集群 v2 角色隔离签名头。
pub(crate) fn verify_desk_stream_handshake(
    headers: &HeaderMap,
    engine: &ArbitrageEngine,
) -> Result<String, axum::response::Response> {
    verify_internal_v2_request(
        headers,
        engine,
        crate::types::ClusterPrincipalRole::Desk,
        "GET",
        "/api/v1/cluster/internal/desk-stream",
        b"",
    )
}

/// 统一消费工作节点上报的机会、成交归属、独占交易所盘口镜像、信号衰减样本与特征库状态。
pub(crate) async fn apply_worker_telemetry_envelope(
    mut envelope: WorkerTelemetryEnvelope,
    engine: &ArbitrageEngine,
) -> crate::types::WorkerTelemetryAckResponse {
    // 仅接收本批次执行编号对应的归属，防止不同批次串联。
    for report in &mut envelope.base.executions {
        report.execution_instance_id = envelope.execution_owners.remove(&report.execution_id);
    }
    let has_new_execs = !envelope.base.executions.is_empty();
    let gate_notices = std::mem::take(&mut envelope.instance_gate_notices);
    let ack = engine.fleet.ingest_worker_telemetry(envelope.base, engine);
    if ack.stale_lease_fenced {
        return ack;
    }
    engine.rule_engine.ingest_instance_gate_notices(gate_notices);
    if has_new_execs {
        let _ = engine.evaluate_all_strategies_loss_protection().await;
    }
    for book in envelope.venue_books {
        engine.store.update_book(book);
    }
    for tick in envelope.venue_funding {
        engine.store.update_funding(tick);
    }
    if !envelope.decay_samples.is_empty() {
        engine
            .backtest_lab
            .ingest_remote_decay_samples(envelope.decay_samples);
    }
    if let Some(fs_status) = envelope.feature_store_status {
        engine.update_remote_feature_store_status(fs_status);
    }
    ack
}

pub async fn internal_worker_telemetry(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let (principal_id, envelope): (String, WorkerTelemetryEnvelope) =
        match verify_and_parse_internal_post_with_principal(
            &headers,
            &engine,
            crate::types::ClusterPrincipalRole::Worker,
            "/api/v1/cluster/internal/telemetry",
            &body,
        ) {
            Ok(parsed) => parsed,
            Err(resp) => return resp,
        };
    if envelope.base.node_id != principal_id {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "Cluster principal mismatch on worker telemetry" })),
        )
            .into_response();
    }
    let ack = apply_worker_telemetry_envelope(envelope, &engine).await;
    if ack.stale_lease_fenced {
        (StatusCode::CONFLICT, Json(ack)).into_response()
    } else {
        (StatusCode::OK, Json(ack)).into_response()
    }
}

// --- Standalone `arb-desk-api` <-> `arb-admin-api` Authenticated Internal Sync RPCs ---

/// 使用编译期白名单只读视图模型（`DeskPublicReadModel`）输出脱敏观测快照，彻底废除运行期 `Value::remove` 黑名单裁剪。
pub fn build_sanitized_desk_snapshot_json(
    engine: &ArbitrageEngine,
) -> crate::web::desk_read_model::DeskPublicReadModel {
    crate::web::desk_read_model::build_desk_public_read_model(engine)
}

#[derive(Debug, Deserialize)]
pub struct InternalDeskLoginVerifyReq {
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub totp_code: Option<String>,
    #[serde(default)]
    pub client_scope: Option<String>,
}

/// 将观测端（Desk）首步认证结果统一格式化为内部集群响应（`Viewer` 直接放行，特权角色强制返回 TOTP 2FA 挑战）。
fn format_internal_desk_login_outcome(
    engine: &ArbitrageEngine,
    outcome: AdminLoginOutcome,
    audit_action: &'static str,
) -> axum::response::Response {
    match outcome {
        AdminLoginOutcome::Authenticated(sess) => {
            let uname = sess.username.clone();
            engine.rbac.logout_token(&sess.token);
            let Some(user) = engine.rbac.get_user_public(&uname) else {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({ "ok": false, "error": "Account not found" })),
                )
                    .into_response();
            };
            engine.audit_store.record(
                user.username.clone(),
                "security",
                audit_action,
                format!("Authenticated into Read-Only Desk (role={:?})", user.role),
                engine.config_mgr.version(),
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "totp_required": false,
                    "user": user
                })),
            )
                .into_response()
        }
        AdminLoginOutcome::TotpSetupRequired {
            challenge_token,
            username,
            display_name,
            role,
            secret_base32,
            otpauth_uri,
        } => {
            let user = engine.rbac.get_user_public(&username);
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "totp_required": true,
                    "totp_setup_required": true,
                    "setup_required": true,
                    "challenge_token": challenge_token,
                    "username": username,
                    "display_name": display_name,
                    "role": role,
                    "user": user,
                    "secret_base32": secret_base32,
                    "otpauth_uri": otpauth_uri
                })),
            )
                .into_response()
        }
        AdminLoginOutcome::TotpVerifyRequired {
            challenge_token,
            username,
            display_name,
            role,
        } => {
            let user = engine.rbac.get_user_public(&username);
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "totp_required": true,
                    "totp_verify_required": true,
                    "setup_required": false,
                    "challenge_token": challenge_token,
                    "username": username,
                    "display_name": display_name,
                    "role": role,
                    "user": user
                })),
            )
                .into_response()
        }
    }
}

pub async fn internal_desk_auth_verify(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: InternalDeskLoginVerifyReq = match verify_and_parse_internal_post(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Desk,
        "/api/v1/cluster/internal/auth-verify",
        &body,
    ) {
        Ok(parsed) => parsed,
        Err(resp) => return resp,
    };
    let client_scope = req
        .client_scope
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "desk-client".to_string());
    match engine
        .rbac
        .authenticate_desk_login_async(req.username, req.password, req.totp_code, client_scope)
        .await
    {
        Ok(outcome) => format_internal_desk_login_outcome(&engine, outcome, "desk_login"),
        Err(err) => {
            let msg = err.to_string();
            (
                map_auth_error_status(&msg),
                Json(json!({ "ok": false, "error": msg })),
            )
                .into_response()
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct InternalDeskTotpVerifyReq {
    pub challenge_token: String,
    pub totp_code: String,
    #[serde(default)]
    pub client_scope: Option<String>,
}

/// 内部集群 RPC：校验特权角色登录观测台（Desk）时的 Google Authenticator 二次认证动态码。
pub async fn internal_desk_totp_verify(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: InternalDeskTotpVerifyReq = match verify_and_parse_internal_post(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Desk,
        "/api/v1/cluster/internal/desk-totp-verify",
        &body,
    ) {
        Ok(parsed) => parsed,
        Err(resp) => return resp,
    };
    let client_scope = req
        .client_scope
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "desk-client".to_string());
    match engine.rbac.complete_desk_totp_challenge(
        &req.challenge_token,
        &req.totp_code,
        &client_scope,
    ) {
        Ok(user) => {
            engine.audit_store.record(
                user.username.clone(),
                "security",
                "desk_totp_verified",
                format!(
                    "Verified Desk 2FA Google Authenticator challenge (role={:?})",
                    user.role
                ),
                engine.config_mgr.version(),
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "totp_required": false,
                    "user": user
                })),
            )
                .into_response()
        }
        Err(err) => {
            let msg = err.to_string();
            (
                map_auth_error_status(&msg),
                Json(json!({ "ok": false, "error": msg })),
            )
                .into_response()
        }
    }
}

pub async fn internal_desk_user_status(
    headers: HeaderMap,
    Path(username): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let expected_path = format!("/api/v1/cluster/internal/user-status/{}", username);
    if let Err(resp) = verify_internal_v2_request(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Desk,
        "GET",
        &expected_path,
        b"",
    ) {
        return resp;
    }
    match engine.rbac.get_user_public(&username) {
        Some(user) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "user": user
            })),
        )
            .into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "User not found" })),
        )
            .into_response(),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct InternalStrategyRecordsQuery {
    pub limit: Option<usize>,
}

/// 验证集群 Desk 角色 v2 签名后返回只读且有界缓存的跨策略明细快照（`limit <= 200`）。
pub async fn internal_desk_strategy_records(
    headers: HeaderMap,
    Query(q): Query<InternalStrategyRecordsQuery>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    const PATH: &str = "/api/v1/cluster/internal/desk-strategy-records";
    if let Err(resp) = verify_internal_v2_request(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Desk,
        "GET",
        PATH,
        b"",
    ) {
        return resp;
    }
    Json(engine.strategy_records_bounded(q.limit)).into_response()
}

pub async fn internal_desk_snapshot(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(resp) = verify_internal_v2_request(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Desk,
        "GET",
        "/api/v1/cluster/internal/desk-snapshot",
        b"",
    ) {
        return resp;
    }
    Json(build_sanitized_desk_snapshot_json(&engine)).into_response()
}

pub async fn internal_desk_executions_csv(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if verify_internal_v2_request(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Desk,
        "GET",
        "/api/v1/cluster/internal/desk-executions.csv",
        b"",
    )
    .is_err()
    {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }
    (
        [(header::CONTENT_TYPE, "text/csv; charset=utf-8")],
        engine.export_executions_csv(),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
pub struct InternalDeskPasskeyLoginOptionsReq {
    #[serde(default)]
    pub username: Option<String>,
    pub rp_id: String,
    #[serde(default)]
    pub client_scope: String,
}

/// 内部集群 RPC：为只读观测端（Desk）签发 Passkey 登录挑战。
pub async fn internal_desk_passkey_login_options(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: InternalDeskPasskeyLoginOptionsReq = match verify_and_parse_internal_post(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Desk,
        "/api/v1/cluster/internal/passkey/login/options",
        &body,
    ) {
        Ok(parsed) => parsed,
        Err(resp) => return resp,
    };
    match engine.rbac.begin_passkey_login(
        req.username.as_deref(),
        &req.rp_id,
        "desk",
        &req.client_scope,
    ) {
        Ok((challenge_id, challenge, rp_id, allow_ids)) => {
            let allow_credentials: Vec<_> = allow_ids
                .into_iter()
                .map(|id| json!({ "type": "public-key", "id": id }))
                .collect();
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "challenge_id": challenge_id,
                    "publicKey": {
                        "challenge": challenge,
                        "rpId": rp_id,
                        "timeout": 120000,
                        "userVerification": "required",
                        "allowCredentials": allow_credentials
                    }
                })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct InternalDeskPasskeyLoginVerifyReq {
    pub challenge_id: String,
    pub credential_id: String,
    pub client_data_json: String,
    pub authenticator_data: String,
    pub signature: String,
    #[serde(default)]
    pub totp_code: Option<String>,
    #[serde(default)]
    pub client_scope: String,
}

/// 内部集群 RPC：校验只读观测端（Desk）Passkey 登录断言，对特权角色强制衔接 Google Authenticator 2FA。
pub async fn internal_desk_passkey_login_verify(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: InternalDeskPasskeyLoginVerifyReq = match verify_and_parse_internal_post(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Desk,
        "/api/v1/cluster/internal/passkey/login/verify",
        &body,
    ) {
        Ok(parsed) => parsed,
        Err(resp) => return resp,
    };
    match engine.rbac.complete_desk_passkey_login_outcome(
        &req.challenge_id,
        &req.credential_id,
        &req.client_data_json,
        &req.authenticator_data,
        &req.signature,
        req.totp_code.as_deref(),
        &req.client_scope,
    ) {
        Ok(outcome) => format_internal_desk_login_outcome(&engine, outcome, "desk_passkey_login"),
        Err(err) => {
            let msg = err.to_string();
            (
                map_auth_error_status(&msg),
                Json(json!({ "ok": false, "error": msg })),
            )
                .into_response()
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct InternalPasskeyUserReq {
    pub username: String,
}

/// 内部集群 RPC：查询指定账号已绑定的 Passkey 列表（供只读观测端用户自管理）。
pub async fn internal_desk_passkey_list(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: InternalPasskeyUserReq = match verify_and_parse_internal_post(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Desk,
        "/api/v1/cluster/internal/passkey/list",
        &body,
    ) {
        Ok(parsed) => parsed,
        Err(resp) => return resp,
    };
    let passkeys = engine.rbac.list_user_passkeys(&req.username);
    (StatusCode::OK, Json(json!({ "ok": true, "passkeys": passkeys }))).into_response()
}

#[derive(Debug, Deserialize)]
pub struct InternalPasskeyRegisterOptionsReq {
    pub username: String,
    pub display_name: String,
    pub rp_id: String,
    #[serde(default)]
    pub client_scope: String,
}

/// 内部集群 RPC：为只读观测端已登录账号签发 Passkey 绑定挑战。
pub async fn internal_desk_passkey_register_options(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: InternalPasskeyRegisterOptionsReq = match verify_and_parse_internal_post(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Desk,
        "/api/v1/cluster/internal/passkey/register/options",
        &body,
    ) {
        Ok(parsed) => parsed,
        Err(resp) => return resp,
    };
    match engine
        .rbac
        .begin_passkey_registration(&req.username, &req.rp_id, &req.client_scope)
    {
        Ok((challenge_id, challenge, rp_id, exclude_ids)) => {
            let user_id_b64 = crate::security::passkey::encode_b64url(req.username.as_bytes());
            let exclude_credentials: Vec<_> = exclude_ids
                .into_iter()
                .map(|id| json!({ "type": "public-key", "id": id }))
                .collect();
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "challenge_id": challenge_id,
                    "publicKey": {
                        "challenge": challenge,
                        "rp": { "name": "ArbitrageOS Desk", "id": rp_id },
                        "user": {
                            "id": user_id_b64,
                            "name": req.username,
                            "displayName": req.display_name
                        },
                        "pubKeyCredParams": [
                            { "type": "public-key", "alg": -7 }
                        ],
                        "timeout": 120000,
                        "attestation": "none",
                        "authenticatorSelection": {
                            "residentKey": "preferred",
                            "requireResidentKey": false,
                            "userVerification": "required"
                        },
                        "excludeCredentials": exclude_credentials
                    }
                })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct InternalPasskeyRegisterVerifyReq {
    pub username: String,
    pub challenge_id: String,
    #[serde(default)]
    pub label: String,
    pub credential_id: String,
    pub public_key_spki: String,
    pub client_data_json: String,
    pub authenticator_data: String,
    #[serde(default)]
    pub client_scope: String,
}

/// 内部集群 RPC：完成只读观测端用户的 Passkey 绑定验签并持久化（强制绑定 `bound_portal = "desk"`，禁止用于管理台登录）。
pub async fn internal_desk_passkey_register_verify(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: InternalPasskeyRegisterVerifyReq = match verify_and_parse_internal_post(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Desk,
        "/api/v1/cluster/internal/passkey/register/verify",
        &body,
    ) {
        Ok(parsed) => parsed,
        Err(resp) => return resp,
    };
    match engine.rbac.complete_passkey_registration_for_portal(
        &req.username,
        &req.challenge_id,
        &req.label,
        &req.credential_id,
        &req.public_key_spki,
        &req.client_data_json,
        &req.authenticator_data,
        &req.client_scope,
        "desk",
    ) {
        Ok(cred) => {
            engine.audit_store.record(
                req.username,
                "security",
                "desk_register_passkey",
                format!("Registered Desk Passkey '{}' (rp_id={})", cred.label, cred.rp_id),
                engine.config_mgr.version(),
            );
            (StatusCode::OK, Json(json!({ "ok": true, "passkey": cred }))).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct InternalPasskeyDeleteReq {
    pub username: String,
    pub credential_id: String,
}

/// 内部集群 RPC：解绑指定账号下的 Passkey 凭据（供只读观测端用户自管理）。
pub async fn internal_desk_passkey_delete(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: InternalPasskeyDeleteReq = match verify_and_parse_internal_post(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Desk,
        "/api/v1/cluster/internal/passkey/delete",
        &body,
    ) {
        Ok(parsed) => parsed,
        Err(resp) => return resp,
    };
    match engine
        .rbac
        .delete_user_passkey_for_portal(&req.username, &req.credential_id, "desk")
    {
        Ok(()) => {
            engine.audit_store.record(
                req.username,
                "security",
                "desk_delete_passkey",
                "Removed a Passkey credential via Desk Portal".to_string(),
                engine.config_mgr.version(),
            );
            (StatusCode::OK, Json(json!({ "ok": true }))).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}
