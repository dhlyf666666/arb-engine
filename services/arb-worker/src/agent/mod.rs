//! 工作节点控制面通信代理（`WorkerControlAgent`）：负责 v2 HKDF `Worker` 角色签名、节点注册、心跳续期与离线条目冲刷。

mod config_sync;
pub mod lease_fencer;
pub mod outbox;
pub mod sys_metrics;
mod ws_stream;

pub use config_sync::{
    apply_control_plane_sync, parse_sync_response_and_loss_budgets,
    parse_sync_response_metadata, SyncedControlMetadata,
};
pub use ws_stream::run_ws_session_over_stream;
use config_sync::{
    apply_control_plane_sync_preserving_credentials,
    apply_synced_control_metadata_preserving_credentials,
    finalize_authoritative_credential_purge, unseal_sync_credentials_for_worker,
};

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use chrono::Utc;
use rust_decimal_macros::dec;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::agent::sys_metrics::sample_os_process_metrics;
use crate::market::rtt_prober::ExchangeRttProber;
use crate::market::simulator::InjectedScenario;
use crate::node::WorkerExecutionNode;
use crate::types::{
    sign_cluster_request_v2, ClusterPrincipalRole, ClusterSignedHeaders, ExchangeId,
    FundingRateTick, OrderBookSnapshot, WorkerCommandSyncResponse, WorkerHeartbeatRequest,
    WorkerRegisterRequest, WorkerTelemetryAckResponse, WorkerTelemetryPushRequest,
};

const ASTRALX_BOOK_MIRROR_DEPTH: usize = 5;
const CONTROL_RPC_TIMEOUT_MS: u64 = 8_000;
const CONTROL_HTTP_FALLBACK_INTERVAL_MS: u64 = 3_000;
const HTTP_FALLBACK_MAX_OPPS: usize = 64;
const HTTP_FALLBACK_MAX_EXECS: usize = 32;
const HTTP_FALLBACK_MAX_DECAYS: usize = 64;


/// 使用集群 v2 零明文协议为工作节点请求计算 HKDF 角色派生子密钥签名头（绑定请求体 SHA-256 与 128 位 CSPRNG Nonce）。
pub(super) fn sign_worker_cluster_v2(
    cfg: &WorkerAgentConfig,
    method: &str,
    path: &str,
    body_bytes: &[u8],
) -> Option<ClusterSignedHeaders> {
    let now_ms = Utc::now().timestamp_millis();
    sign_cluster_request_v2(
        &cfg.cluster_secret,
        ClusterPrincipalRole::Worker,
        &cfg.node_id,
        now_ms,
        method,
        path,
        body_bytes,
    )
    .ok()
}

/// 序列化 JSON 请求体并附加 v2 零明文签名头（绝不在请求头传输原始 `ARB_CLUSTER_SECRET`）。
fn build_signed_worker_json_post<T: serde::Serialize>(
    client: &reqwest::Client,
    url: &str,
    cfg: &WorkerAgentConfig,
    path: &str,
    payload: &T,
) -> Option<reqwest::RequestBuilder> {
    let body_bytes = serde_json::to_vec(payload).ok()?;
    let signed = sign_worker_cluster_v2(cfg, "POST", path, &body_bytes)?;
    let mut builder = client
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    for (name, val) in signed.as_header_pairs() {
        builder = builder.header(name, val);
    }
    Some(builder.body(body_bytes))
}

/// 工作节点遥测推送载荷：在标准机会与成交流水之外，携带工作节点独占连接的精简盘口、资金费率镜像、信号衰减样本与列式特征库状态。
#[derive(Debug, serde::Serialize)]
pub(super) struct WorkerTelemetryOutbound {
    #[serde(flatten)]
    base: WorkerTelemetryPushRequest,
    execution_owners: HashMap<uuid::Uuid, String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    venue_books: Vec<OrderBookSnapshot>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    venue_funding: Vec<FundingRateTick>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    decay_samples: Vec<outbox::AlphaDecaySample>,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    instance_gate_notices: HashMap<String, crate::node::StrategyGateNotice>,
}

pub(super) struct PreparedTelemetryBatch {
    pub outbound: WorkerTelemetryOutbound,
    pub counts: (usize, usize, usize),
    pub opp_ids: Vec<uuid::Uuid>,
    pub exec_ids: Vec<uuid::Uuid>,
    pub command_acks: Vec<crate::types::WorkerControlCommandAck>,
}

/// 滑动窗口与增量镜像切片参数对象（收敛多参数，严格保持方法入参 `<= 5` 个）。
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct TelemetryWindowSpec {
    pub include_periodic_mirror: bool,
    pub skip_opps: usize,
    pub max_opps: usize,
    pub skip_execs: usize,
    pub max_execs: usize,
    pub skip_decays: usize,
    pub max_decays: usize,
    pub since_book_rev: u64,
    pub since_funding_rev: u64,
}

/// 仅按增量写入游标定向抽取自上次同步以来发生变化的 AstralX 前 5 档盘口与资金费率，消除静止币对重复传输。
fn collect_mirrored_astralx_feeds_delta(
    node: &WorkerExecutionNode,
    since_book_rev: u64,
    since_funding_rev: u64,
) -> (Vec<OrderBookSnapshot>, Vec<FundingRateTick>, u64, u64) {
    let (books, next_book_rev) = node.store.books_for_exchange_since(
        ExchangeId::Astralx,
        ASTRALX_BOOK_MIRROR_DEPTH,
        since_book_rev,
    );
    let (funding, next_funding_rev) = node
        .store
        .funding_for_exchange_since(ExchangeId::Astralx, since_funding_rev);
    (books, funding, next_book_rev, next_funding_rev)
}

#[derive(Debug, Clone)]
pub struct WorkerAgentConfig {
    pub node_id: String,
    pub hostname: String,
    pub region: String,
    pub zone: String,
    pub listen_addr: String,
    pub control_url: String,
    pub cluster_secret: String,
    pub worker_shards: usize,
    pub tags: Vec<String>,
}

/// 在独立操作系统后台线程（`arb-telemetry-io`）与专属单线程运行时上启动遥测流与租约代理，物理隔离量化交易执行线程池。
pub fn spawn_worker_control_agent(
    cfg: WorkerAgentConfig,
    node: WorkerExecutionNode,
    rtt_prober: ExchangeRttProber,
    shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    node.set_paused(true);
    node.set_leased_instances(Vec::new());

    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let thread_cfg = cfg.clone();
    let thread_node = node.clone();
    let thread_prober = rtt_prober.clone();
    let thread_sd = shutdown.clone();

    let spawned = std::thread::Builder::new()
        .name("arb-telemetry-io".to_string())
        .spawn(move || {
            if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                rt.block_on(run_control_agent_loop(
                    thread_cfg,
                    thread_node,
                    thread_prober,
                    thread_sd,
                ));
            }
            let _ = done_tx.send(());
        });

    if spawned.is_err() {
        warn!("独立遥测线程派生失败，自动回退至常规异步任务模式");
        return tokio::spawn(run_control_agent_loop(cfg, node, rtt_prober, shutdown));
    }
    tokio::spawn(async move {
        let _ = done_rx.await;
    })
}

/// 优先维持常驻二进制 Snappy 压缩双工 WebSocket 流；握手不可用时无缝回退至低频批量 HTTP 通道并自动重连升级。
async fn run_control_agent_loop(
    cfg: WorkerAgentConfig,
    node: WorkerExecutionNode,
    rtt_prober: ExchangeRttProber,
    mut shutdown: watch::Receiver<bool>,
) {
    let Ok(client) = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_millis(CONTROL_RPC_TIMEOUT_MS))
        .build()
    else {
        warn!("Failed to build bounded HTTP client for worker control agent");
        return;
    };
    let base = cfg.control_url.trim_end_matches('/').to_string();
    let mut http_registered = false;
    let mut tick_seq = 0u64;
    let mut ticker = tokio::time::interval(Duration::from_millis(CONTROL_HTTP_FALLBACK_INTERVAL_MS));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        if *shutdown.borrow() {
            break;
        }
        if (!http_registered || tick_seq.is_multiple_of(4))
            && ws_stream::try_run_persistent_ws_session(
                &base,
                &cfg,
                &node,
                &rtt_prober,
                &mut shutdown,
            )
            .await
        {
            http_registered = false;
            if *shutdown.borrow() {
                break;
            }
        }
        enforce_autonomous_lease_ttl_safe_hold(&cfg.node_id, &node, Utc::now().timestamp_millis());

        tokio::select! {
            _ = shutdown.changed() => break,
            _ = ticker.tick() => {
                node.outbox.drain_ingress_and_spawn_probes(true);
                tick_seq = tick_seq.wrapping_add(1);
                let now_ms = Utc::now().timestamp_millis();
                enforce_autonomous_lease_ttl_safe_hold(&cfg.node_id, &node, now_ms);
                let live_latencies = rtt_prober.snapshot();
                if !http_registered || !node.fencer.is_lease_valid_now() {
                    http_registered = try_register_with_control_plane(
                        &client,
                        &base,
                        &cfg,
                        &node,
                        live_latencies,
                    )
                    .await;
                    continue;
                }
                if flush_worker_telemetry_step(&client, &base, &cfg, &node, tick_seq).await {
                    http_registered = false;
                    continue;
                }
                http_registered = send_worker_heartbeat_step(
                    &client,
                    &base,
                    &cfg,
                    &node,
                    live_latencies,
                    now_ms,
                )
                .await;
            }
        }
    }

    flush_final_outbox_on_shutdown(&client, &base, &cfg, &node).await;
}

/// 优雅停机前对 `ResilientOutbox` 中残余的成交回报与控制指令 ACK 执行最后一轮有界冲刷。
async fn flush_final_outbox_on_shutdown(
    client: &reqwest::Client,
    base: &str,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
) {
    node.outbox.drain_ingress_and_spawn_probes(false);
    for seq in 0..4u64 {
        let (_, pending_execs) = node.outbox.unflushed_counts_after_inflight(0, 0, 0);
        if pending_execs == 0 && !node.has_pending_command_acks() {
            break;
        }
        let _ = flush_worker_telemetry_step(client, base, cfg, node, seq * 2 + 1).await;
    }
}

pub(super) fn build_register_request(
    cfg: &WorkerAgentConfig,
    live_latencies: Vec<crate::types::VenueLatencyProbe>,
) -> WorkerRegisterRequest {
    WorkerRegisterRequest {
        node_id: cfg.node_id.clone(),
        hostname: cfg.hostname.clone(),
        region: cfg.region.clone(),
        zone: cfg.zone.clone(),
        listen_addr: cfg.listen_addr.clone(),
        worker_shards: cfg.worker_shards,
        venue_latencies: live_latencies,
        tags: cfg
            .tags
            .iter()
            .cloned()
            .chain(std::iter::once("perp-leverage-v1".into()))
            .collect(),
        binary_version: env!("CARGO_PKG_VERSION").to_string(),
    }
}

pub(super) fn build_heartbeat_request(
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    live_latencies: Vec<crate::types::VenueLatencyProbe>,
) -> WorkerHeartbeatRequest {
    let (cpu_usage_pct, memory_mb) = sample_os_process_metrics();
    let command_acks = node.take_pending_command_acks();
    WorkerHeartbeatRequest {
        node_id: cfg.node_id.clone(),
        cpu_usage_pct,
        memory_mb,
        worker_shards: node.cluster.shard_count(),
        active_ws_streams: node.active_ws_streams_count(),
        venue_latencies: live_latencies,
        processed_ticks_total: node.processed_ticks_total(),
        opportunities_total: node.opportunities_total(),
        fills_total: node.fills_total(),
        realized_pnl_usd: node.cumulative_pnl_usd(),
        current_exposure_usd: node.portfolio.total_perp_exposure_usd(&node.store).round_dp(2),
        outbox_buffered: node.outbox.len(),
        in_flight_legs: node.active_in_flight_legs_count(),
        active_exposure_instance_ids: node.active_exposure_instance_ids(),
        shard_runtime: Some(node.cluster.snapshot()),
        command_acks,
    }
}

pub(super) fn build_telemetry_outbound(
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    spec: TelemetryWindowSpec,
) -> Option<(PreparedTelemetryBatch, u64, u64)> {
    let (unflushed_total, _) = node.outbox.unflushed_counts_after_inflight(
        spec.skip_opps,
        spec.skip_execs,
        spec.skip_decays,
    );
    let has_unflushed = unflushed_total > 0;
    let command_acks = node.take_pending_command_acks();
    let (
        venue_books,
        venue_funding,
        next_book_rev,
        next_funding_rev,
        instance_gate_notices,
    ) = if spec.include_periodic_mirror {
        let (b, f, b_rev, f_rev) = collect_mirrored_astralx_feeds_delta(
            node,
            spec.since_book_rev,
            spec.since_funding_rev,
        );
        (b, f, b_rev, f_rev, node.snapshot_instance_gate_notices())
    } else {
        (
            Vec::new(),
            Vec::new(),
            spec.since_book_rev,
            spec.since_funding_rev,
            if has_unflushed || !command_acks.is_empty() {
                node.snapshot_instance_gate_notices()
            } else {
                HashMap::new()
            },
        )
    };
    if !has_unflushed
        && command_acks.is_empty()
        && venue_books.is_empty()
        && venue_funding.is_empty()
        && instance_gate_notices.is_empty()
    {
        return None;
    }
    let batch = if has_unflushed {
        node.outbox.pending_batch_windowed(
            spec.skip_opps,
            spec.max_opps,
            spec.skip_execs,
            spec.max_execs,
        )
    } else {
        outbox::PendingBatch::default()
    };
    let decay_samples = if has_unflushed {
        node.outbox
            .pending_decay_samples_windowed(spec.skip_decays, spec.max_decays)
    } else {
        Vec::new()
    };
    let counts = (
        batch.opportunities.len(),
        batch.executions.len(),
        decay_samples.len(),
    );
    if counts == (0, 0, 0)
        && command_acks.is_empty()
        && venue_books.is_empty()
        && venue_funding.is_empty()
        && instance_gate_notices.is_empty()
    {
        return None;
    }
    let opp_ids = batch.opp_ids;
    let exec_ids = batch.exec_ids;
    let outbound = WorkerTelemetryOutbound {
        execution_owners: batch.execution_owners,
        base: WorkerTelemetryPushRequest {
            node_id: cfg.node_id.clone(),
            node_lease_epoch: node.fencer.current_epoch(),
            opportunities: batch.opportunities,
            executions: batch.executions,
            realized_pnl_usd: node.cumulative_pnl_usd(),
            current_exposure_usd: node.portfolio.total_perp_exposure_usd(&node.store).round_dp(2),
            processed_ticks_total: node.processed_ticks_total(),
            active_ws_streams: node.active_ws_streams_count(),
            command_acks: command_acks.clone(),
        },
        venue_books,
        venue_funding,
        decay_samples,
        instance_gate_notices,
    };
    Some((
        PreparedTelemetryBatch {
            outbound,
            counts,
            opp_ids,
            exec_ids,
            command_acks,
        },
        next_book_rev,
        next_funding_rev,
    ))
}

/// 当本地单调租约 TTL 已超时时立即触发单向防脑裂安全停机：封锁 100% 新开仓、并发撤销活跃驻留挂单，同时保持 `<15%` 强平护盾与 `Reduce-Only` 逃生通道畅通！
pub fn enforce_autonomous_lease_ttl_safe_hold(
    node_id: &str,
    node: &WorkerExecutionNode,
    now_ms: i64,
) {
    if !node.fencer.is_lease_valid(now_ms) {
        if !node.is_new_entries_paused() {
            warn!(
                node_id = %node_id,
                "Lease TTL expired while disconnected from Control-Plane -> Autonomous Safe-Hold engaged (escape exits remain enabled)!"
            );
        }
        node.set_new_entries_paused(true);
        node.set_escape_exits_allowed(true);
        node.spawn_immediate_resting_order_cancel(None);
        node.set_leased_instances(Vec::new());
    }
}

pub(super) fn handle_fenced_telemetry_ack(
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    ack: &WorkerTelemetryAckResponse,
) {
    warn!(
        node_id = %cfg.node_id,
        stale_epoch = node.fencer.current_epoch(),
        expected = ack.expected_lease_epoch,
        "SPLIT-BRAIN FENCE: Stale lease epoch rejected (HTTP 409 / WS Fence)! Entering Safe-Hold and re-registering (preserving unacked execution reports)."
    );
    node.fencer.fence_below_epoch(ack.expected_lease_epoch);
    node.set_new_entries_paused(true);
    node.set_escape_exits_allowed(true);
    node.spawn_immediate_resting_order_cancel(None);
    node.set_leased_instances(Vec::new());
    node.outbox.clear_non_critical_on_fence();
}

/// 统一应用经过鉴权的管控面全量同步载荷：
/// 1) 解封 `cseal:v2:` 子账户密钥，并校验本机单调 `Instant` 租约续期与 `epoch >= active_epoch` 防回滚；
/// 2) 全程维持 `hold_new_entries_paused = true` 新单围栏闭合，**先更新 `leased_instances` 与运行期配置（仅增量补充新凭据、保留存量旧凭据）**，再基于最新租约集合执行 `apply_synced_control_metadata` 持仓对账；
/// 3) 在保留存量凭据状态下依次执行 `ensure_boot_wal_recovered_once`、单腿 ADL 残腿平仓与 `RevokeStrategyLease` / `UnwindPositions` 控制撤单平仓指令；
/// 4) 控制撤单指令执行完毕后，**同步权威擦除已吊销/收回租约的默认池密钥与子账户内存私钥**（包括空字典 `{}` 全量清空），最后按最新门禁状态决定是否解封新开仓！
pub async fn apply_authenticated_full_sync(
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    mut sync: WorkerCommandSyncResponse,
    mut meta: SyncedControlMetadata,
) -> bool {
    node.set_cluster_secret(&cfg.cluster_secret);
    unseal_sync_credentials_for_worker(&cfg.cluster_secret, &cfg.node_id, &mut sync, &mut meta);
    if !node
        .fencer
        .acquire_or_renew_monotonic(sync.node_lease_epoch, sync.lease_ttl_remaining_ms)
    {
        warn!(
            node_id = %cfg.node_id,
            incoming_epoch = sync.node_lease_epoch,
            min_required_epoch = node.fencer.min_required_epoch(),
            "Rejected stale or rolled-back control-plane lease sync packet"
        );
        return false;
    }
    node.reset_autonomous_fence_cancel_latch();
    node.set_new_entries_paused(true);

    let authoritative_rt = sync.runtime_config.clone();
    let authoritative_meta_creds = meta.account_credentials.clone();

    apply_control_plane_sync_preserving_credentials(node, &sync, true);
    apply_synced_control_metadata_preserving_credentials(node, meta);

    node.ensure_boot_wal_recovered_once().await;
    let _ = node.process_pending_asymmetric_unwinds().await;
    let _ = node
        .process_control_commands(&cfg.node_id, &sync.control_commands)
        .await;

    finalize_authoritative_credential_purge(
        node,
        authoritative_rt.as_ref(),
        &authoritative_meta_creds,
    );

    let desired_paused = sync.drain_requested
        || sync.risk_quota.global_trading_paused
        || sync.risk_quota.global_kill_switch
        || sync.assigned_leases.is_empty()
        || node.risk_engine.is_circuit_breaker_active()
        || !node.fencer.is_lease_valid_now();
    node.set_new_entries_paused(desired_paused);
    true
}

/// 向控制面发起首次或重连注册，获取防脑裂单调租约代次并同步策略租约及单策略亏损预算。
async fn try_register_with_control_plane(
    client: &reqwest::Client,
    base: &str,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    live_latencies: Vec<crate::types::VenueLatencyProbe>,
) -> bool {
    let reg_url = format!("{}/api/v1/cluster/internal/register", base);
    let reg_payload = build_register_request(cfg, live_latencies);
    let Some(req_builder) = build_signed_worker_json_post(
        client,
        &reg_url,
        cfg,
        "/api/v1/cluster/internal/register",
        &reg_payload,
    ) else {
        return false;
    };
    let resp_res = req_builder.send().await;
    match resp_res {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(raw_val) = resp.json::<serde_json::Value>().await {
                if let Ok((sync, meta)) = parse_sync_response_metadata(raw_val) {
                    let epoch = sync.node_lease_epoch;
                    let leased_cnt = sync.assigned_leases.len();
                    if apply_authenticated_full_sync(cfg, node, sync, meta).await {
                        info!(
                            node_id = %cfg.node_id,
                            epoch = epoch,
                            leased_strategies = leased_cnt,
                            "Registered with arb-admin-api and acquired monotonic fencing lease"
                        );
                        return true;
                    }
                }
            }
            false
        }
        Ok(resp) => {
            warn!(node_id = %cfg.node_id, status = %resp.status(), "Control-Plane registration rejected");
            false
        }
        Err(err) => {
            warn!(node_id = %cfg.node_id, error = %err, "Waiting for arb-admin-api at {}", base);
            false
        }
    }
}

/// 推送发件箱缓存的机会/成交回报、控制指令确认回执及周期性盘口特征镜像（HTTP 降级通道）；若触发防脑裂隔离则返回 `true` 通知重新注册。
async fn flush_worker_telemetry_step(
    client: &reqwest::Client,
    base: &str,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    tick_seq: u64,
) -> bool {
    let Some((
        PreparedTelemetryBatch {
            outbound,
            counts,
            opp_ids,
            exec_ids,
            command_acks,
        },
        _,
        _,
    )) = build_telemetry_outbound(
        cfg,
        node,
        TelemetryWindowSpec {
            include_periodic_mirror: tick_seq.is_multiple_of(2),
            skip_opps: 0,
            max_opps: HTTP_FALLBACK_MAX_OPPS,
            skip_execs: 0,
            max_execs: HTTP_FALLBACK_MAX_EXECS,
            skip_decays: 0,
            max_decays: HTTP_FALLBACK_MAX_DECAYS,
            since_book_rev: 0,
            since_funding_rev: 0,
        },
    ) else {
        return false;
    };
    let tel_url = format!("{}/api/v1/cluster/internal/telemetry", base);
    let Some(req_builder) = build_signed_worker_json_post(
        client,
        &tel_url,
        cfg,
        "/api/v1/cluster/internal/telemetry",
        &outbound,
    ) else {
        node.requeue_command_acks(command_acks);
        return false;
    };
    let Ok(resp) = req_builder.send().await else {
        node.requeue_command_acks(command_acks);
        return false;
    };
    let Ok(ack) = resp.json::<WorkerTelemetryAckResponse>().await else {
        node.requeue_command_acks(command_acks);
        return false;
    };
    if ack.ok {
        if counts != (0, 0, 0) {
            node.outbox
                .acknowledge_flushed_ids(&opp_ids, &exec_ids, counts.2);
        }
        return false;
    }
    node.requeue_command_acks(command_acks);
    if ack.stale_lease_fenced {
        handle_fenced_telemetry_ack(cfg, node, &ack);
        return true;
    }
    false
}

/// 发送节点心跳续租请求并刷新策略租约、真实资产水合与幂等控制指令（HTTP 降级通道）。
async fn send_worker_heartbeat_step(
    client: &reqwest::Client,
    base: &str,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    live_latencies: Vec<crate::types::VenueLatencyProbe>,
    now_ms: i64,
) -> bool {
    let hb_url = format!("{}/api/v1/cluster/internal/heartbeat", base);
    let hb_req = build_heartbeat_request(cfg, node, live_latencies);
    let sent_acks = hb_req.command_acks.clone();
    let Some(req_builder) = build_signed_worker_json_post(
        client,
        &hb_url,
        cfg,
        "/api/v1/cluster/internal/heartbeat",
        &hb_req,
    ) else {
        node.requeue_command_acks(sent_acks);
        return false;
    };
    let resp_res = req_builder.send().await;
    match resp_res {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(raw_val) = resp.json::<serde_json::Value>().await {
                if let Ok((sync, meta)) = parse_sync_response_metadata(raw_val) {
                    return apply_authenticated_full_sync(cfg, node, sync, meta).await;
                }
            }
            true
        }
        Ok(_) => {
            node.requeue_command_acks(sent_acks);
            false
        }
        Err(_) => {
            node.requeue_command_acks(sent_acks);
            enforce_autonomous_lease_ttl_safe_hold(&cfg.node_id, node, now_ms);
            node.fencer.is_lease_valid_now()
        }
    }
}
