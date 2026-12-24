//! 工作节点至管控面的常驻二进制 Snappy 压缩双工遥测与增量续租 WebSocket 客户端（运行于独立低优遥测线程）。

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use tracing::{info, warn};

use super::{
    apply_authenticated_full_sync, build_heartbeat_request, build_register_request,
    build_telemetry_outbound, enforce_autonomous_lease_ttl_safe_hold, handle_fenced_telemetry_ack,
    parse_sync_response_metadata, sign_worker_cluster_v2, PreparedTelemetryBatch,
    TelemetryWindowSpec, WorkerAgentConfig,
};
use crate::market::connect_low_latency_ws;
use crate::market::rtt_prober::ExchangeRttProber;
use crate::node::WorkerExecutionNode;
use crate::types::{
    decode_wire_v3_typed, encode_wire_v3_typed, WorkerHeartbeatRequest, WorkerRegisterRequest,
    WorkerTelemetryAckResponse,
};
use std::sync::atomic::{AtomicU64, Ordering};

static WORKER_WIRE_V3_SEQ: AtomicU64 = AtomicU64::new(1);

const STREAM_PATH: &str = "/api/v1/cluster/internal/stream";
const WS_CONNECT_TIMEOUT_MS: u64 = 5_000;
const WS_REPLY_TIMEOUT_MS: u64 = 8_000;
/// 长连接稳态合并心跳与常规遥测冲刷周期（毫秒），较原双路 1.5s HTTP 轮询降低 75%+ 请求频次。
const STREAM_PULSE_INTERVAL_MS: u64 = 3_000;
/// 稳态 WS 主循环本机单调时钟租约 TTL 过期安全围栏巡检步长（`1,000ms`），杜绝跨洋 TCP 半开黑洞静默越权驻留挂单。
const STREAM_LEASE_FENCE_WATCHDOG_MS: u64 = 1_000;
/// 独立遥测线程排空无锁入口队列、推进时间轮衰减采样与批量冲刷水位的检查步长（毫秒）。
const INGRESS_DRAIN_INTERVAL_MS: u64 = 15;
/// 触发周期外提前流水线冲刷的队列未发积压阈值。
const EARLY_BATCH_FLUSH_WATERMARK: usize = 48;
/// 单帧最大携带套利机会条数（高吞吐 Snappy 压缩帧）。
const MAX_FRAME_OPPS: usize = 192;
/// 单帧最大携带成交回报条数。
const MAX_FRAME_EXECS: usize = 64;
/// 单帧最大携带信号衰减样本条数。
const MAX_FRAME_DECAYS: usize = 128;
/// 跨洋高延迟链路上允许并发飞行（无需停等上一帧 ACK）的最大遥测流水线窗口深度。
const MAX_PIPELINE_IN_FLIGHT_FRAMES: usize = 8;
/// 飞行帧确认看门狗超时（毫秒）：若最老未确认帧超过此阈值仍未收到管控端回执，自动重连防半开死锁。
const IN_FLIGHT_ACK_WATCHDOG_MS: u64 = 10_000;
/// 周期性触发一次全量盘口镜像自愈刷新的脉冲间隔数（20 拍 × 3s = 60 秒）。
const FULL_MIRROR_REFRESH_PULSE_MOD: u64 = 20;

#[derive(Serialize)]
#[serde(tag = "frame", rename_all = "snake_case")]
enum UpstreamWorkerFrame {
    Register {
        payload: Box<WorkerRegisterRequest>,
    },
    Pulse {
        heartbeat: Box<WorkerHeartbeatRequest>,
        #[serde(skip_serializing_if = "Option::is_none")]
        known_sync_digest: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        telemetry: Option<Box<super::WorkerTelemetryOutbound>>,
    },
    Telemetry {
        telemetry: Box<super::WorkerTelemetryOutbound>,
    },
}

#[derive(Deserialize)]
#[serde(tag = "frame", rename_all = "snake_case")]
enum DownstreamControlFrame {
    FullSync {
        sync_digest: u64,
        sync: serde_json::Value,
        #[serde(default)]
        telemetry_ack: Option<WorkerTelemetryAckResponse>,
    },
    DeltaAck {
        sync_digest: u64,
        node_lease_epoch: u64,
        #[allow(dead_code)]
        #[serde(default)]
        lease_expires_at_ms: i64,
        #[serde(default)]
        lease_ttl_remaining_ms: u64,
        #[serde(default)]
        telemetry_ack: Option<WorkerTelemetryAckResponse>,
    },
    TelemetryAck {
        ack: WorkerTelemetryAckResponse,
    },
    Error {
        error: String,
        #[serde(default)]
        must_register: bool,
    },
}

#[derive(Clone)]
struct InFlightFrameMeta {
    counts: (usize, usize, usize),
    opp_ids: Vec<uuid::Uuid>,
    exec_ids: Vec<uuid::Uuid>,
    command_acks: Vec<crate::types::WorkerControlCommandAck>,
    sent_at: Instant,
    next_book_rev: u64,
    next_funding_rev: u64,
}

#[derive(Default)]
struct StreamSessionState {
    known_sync_digest: Option<u64>,
    pulse_seq: u64,
    /// 当前会话已确认的最后一个下行 Wire v3 帧单调递增 `seq_id`（拒绝任何乱序回退或重放帧）。
    last_downstream_seq_id: u64,
    in_flight_queue: VecDeque<InFlightFrameMeta>,
    inflight_opps: usize,
    inflight_execs: usize,
    inflight_decays: usize,
    acked_book_rev: u64,
    acked_funding_rev: u64,
    staged_book_rev: u64,
    staged_funding_rev: u64,
}

impl StreamSessionState {
    fn can_pipeline_more(&self, has_unflushed_execs: bool) -> bool {
        has_unflushed_execs || self.in_flight_queue.len() < MAX_PIPELINE_IN_FLIGHT_FRAMES
    }

    fn has_timed_out_inflight(&self) -> bool {
        self.in_flight_queue.front().is_some_and(|oldest| {
            oldest.sent_at.elapsed() >= Duration::from_millis(IN_FLIGHT_ACK_WATCHDOG_MS)
        })
    }

    fn push_inflight(
        &mut self,
        counts: (usize, usize, usize),
        opp_ids: Vec<uuid::Uuid>,
        exec_ids: Vec<uuid::Uuid>,
        command_acks: Vec<crate::types::WorkerControlCommandAck>,
        book_rev: u64,
        funding_rev: u64,
    ) {
        self.inflight_opps += counts.0;
        self.inflight_execs += counts.1;
        self.inflight_decays += counts.2;
        self.staged_book_rev = self.staged_book_rev.max(book_rev);
        self.staged_funding_rev = self.staged_funding_rev.max(funding_rev);
        self.in_flight_queue.push_back(InFlightFrameMeta {
            counts,
            opp_ids,
            exec_ids,
            command_acks,
            sent_at: Instant::now(),
            next_book_rev: self.staged_book_rev,
            next_funding_rev: self.staged_funding_rev,
        });
    }

    fn pop_inflight(&mut self) -> Option<InFlightFrameMeta> {
        let meta = self.in_flight_queue.pop_front()?;
        self.inflight_opps = self.inflight_opps.saturating_sub(meta.counts.0);
        self.inflight_execs = self.inflight_execs.saturating_sub(meta.counts.1);
        self.inflight_decays = self.inflight_decays.saturating_sub(meta.counts.2);
        self.acked_book_rev = self.acked_book_rev.max(meta.next_book_rev);
        self.acked_funding_rev = self.acked_funding_rev.max(meta.next_funding_rev);
        Some(meta)
    }
}

/// 尝试建立并持续运行与管控端的常驻 Snappy 压缩双工 WebSocket 会话；连接断开或远端不支持时返回以便重连或降级。
pub(super) async fn try_run_persistent_ws_session(
    base_http_url: &str,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    rtt_prober: &ExchangeRttProber,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    let Some(socket) = connect_authenticated_stream(base_http_url, cfg).await else {
        return false;
    };
    run_ws_session_over_stream(socket, cfg, node, rtt_prober, shutdown).await
}

/// 在任意异步双工字节流承载的 WebSocket 会话上运行完整 Wire v3 注册、稳态多路复用事件循环与 1s 单调租约安全围栏（支持 Sim-Live 内存双工管道确定性故障注入）。
pub async fn run_ws_session_over_stream<S>(
    mut socket: WebSocketStream<S>,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    rtt_prober: &ExchangeRttProber,
    shutdown: &mut watch::Receiver<bool>,
) -> bool
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut state = StreamSessionState::default();
    if !perform_ws_register(&mut socket, cfg, node, rtt_prober, &mut state).await {
        let _ = socket.close(None).await;
        return false;
    }

    run_multiplexed_event_loop(&mut socket, cfg, node, rtt_prober, &mut state, shutdown).await;
    while let Some(unacked) = state.pop_inflight() {
        node.requeue_command_acks(unacked.command_acks);
    }
    let _ = socket.close(None).await;
    true
}

/// 将 `http(s)://` 管控地址转换为 `ws(s)://.../api/v1/cluster/internal/stream` 并附带 HMAC 签名完成握手。
async fn connect_authenticated_stream(
    base_http_url: &str,
    cfg: &WorkerAgentConfig,
) -> Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>> {
    let ws_base = if let Some(rest) = base_http_url.strip_prefix("https://") {
        format!("wss://{rest}")
    } else {
        let rest = base_http_url.strip_prefix("http://")?;
        format!("ws://{rest}")
    };
    let ws_url = format!("{ws_base}{STREAM_PATH}");
    let mut ws_req = ws_url.into_client_request().ok()?;
    let signed = sign_worker_cluster_v2(cfg, "GET", STREAM_PATH, b"")?;
    let headers = ws_req.headers_mut();
    for (name, val) in signed.as_header_pairs() {
        headers.insert(name, HeaderValue::from_str(val).ok()?);
    }

    match timeout(
        Duration::from_millis(WS_CONNECT_TIMEOUT_MS),
        connect_low_latency_ws(ws_req),
    )
    .await
    {
        Ok(Ok((socket, _))) => Some(socket),
        _ => None,
    }
}

/// 在双工 WebSocket 会话首帧发送注册请求并等待管控面返回初始全量同步载荷。
async fn perform_ws_register<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    rtt_prober: &ExchangeRttProber,
    state: &mut StreamSessionState,
) -> bool {
    let reg_frame = UpstreamWorkerFrame::Register {
        payload: Box::new(build_register_request(cfg, rtt_prober.snapshot())),
    };
    if !send_compressed_ws_frame(socket, &reg_frame).await {
        return false;
    }
    let Ok(Some(Ok(msg))) = timeout(Duration::from_millis(WS_REPLY_TIMEOUT_MS), socket.next()).await
    else {
        return false;
    };
    let Some(reply) = decode_downstream_message(msg, &mut state.last_downstream_seq_id) else {
        return false;
    };
    match reply {
        DownstreamControlFrame::FullSync {
            sync_digest, sync, ..
        } => {
            if apply_raw_full_sync(cfg, node, sync, true).await {
                state.known_sync_digest = Some(sync_digest);
                return true;
            }
            false
        }
        _ => false,
    }
}

/// 在独立遥测线程上多路复用：排空无锁队列、毫秒级推送实盘成交、1s 本机单调租约过期围栏巡检、按 3s 步长合并发送心跳与压缩遥测。
async fn run_multiplexed_event_loop<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    rtt_prober: &ExchangeRttProber,
    state: &mut StreamSessionState,
    shutdown: &mut watch::Receiver<bool>,
) {
    let mut pulse_ticker = tokio::time::interval(Duration::from_millis(STREAM_PULSE_INTERVAL_MS));
    let mut drain_ticker = tokio::time::interval(Duration::from_millis(INGRESS_DRAIN_INTERVAL_MS));
    let mut lease_fence_ticker =
        tokio::time::interval(Duration::from_millis(STREAM_LEASE_FENCE_WATCHDOG_MS));
    pulse_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    drain_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    lease_fence_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let urgent_notify = node.outbox.urgent_flush_notifier();

    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = lease_fence_ticker.tick() => {
                let now_ms = chrono::Utc::now().timestamp_millis();
                enforce_autonomous_lease_ttl_safe_hold(&cfg.node_id, node, now_ms);
                if !node.fencer.is_lease_valid_now() {
                    warn!(
                        node_id = %cfg.node_id,
                        "Monotonic lease TTL expired inside active WS stream (possible half-open TCP blackhole) -> fenced resting orders & recycling WS stream!"
                    );
                    break;
                }
            }
            _ = drain_ticker.tick() => {
                if state.has_timed_out_inflight() {
                    warn!(node_id = %cfg.node_id, "WS telemetry pipeline ACK timed out -> recycling stream");
                    break;
                }
                node.outbox.drain_ingress_and_spawn_probes(true);
                let (unflushed_total, unflushed_execs) = node.outbox.unflushed_counts_after_inflight(
                    state.inflight_opps,
                    state.inflight_execs,
                    state.inflight_decays,
                );
                let has_acks = node.has_pending_command_acks();
                let should_flush = state.can_pipeline_more(unflushed_execs > 0 || has_acks)
                    && (unflushed_execs > 0 || has_acks || unflushed_total >= EARLY_BATCH_FLUSH_WATERMARK);
                if should_flush && !send_standalone_telemetry_frame(socket, cfg, node, state).await {
                    break;
                }
            }
            _ = urgent_notify.notified() => {
                node.outbox.drain_ingress_and_spawn_probes(true);
                let (_, unflushed_execs) = node.outbox.unflushed_counts_after_inflight(
                    state.inflight_opps,
                    state.inflight_execs,
                    state.inflight_decays,
                );
                let has_acks = node.has_pending_command_acks();
                if (unflushed_execs > 0 || has_acks)
                    && !send_standalone_telemetry_frame(socket, cfg, node, state).await
                {
                    break;
                }
            }
            _ = pulse_ticker.tick() => {
                let now_ms = chrono::Utc::now().timestamp_millis();
                enforce_autonomous_lease_ttl_safe_hold(&cfg.node_id, node, now_ms);
                if !node.fencer.is_lease_valid_now() {
                    break;
                }
                node.outbox.drain_ingress_and_spawn_probes(true);
                if !send_coalesced_pulse_frame(socket, cfg, node, rtt_prober, state).await {
                    break;
                }
            }
            incoming = socket.next() => {
                let Some(Ok(msg)) = incoming else {
                    break;
                };
                if matches!(msg, Message::Close(_)) {
                    break;
                }
                if let Message::Ping(payload) = msg {
                    if socket.send(Message::Pong(payload)).await.is_err() {
                        break;
                    }
                    continue;
                }
                let Some(frame) = decode_downstream_message(msg, &mut state.last_downstream_seq_id) else {
                    continue;
                };
                if !handle_downstream_frame(socket, cfg, node, rtt_prober, state, frame).await {
                    break;
                }
            }
        }
    }
}

/// 发送独立即时遥测帧（支持跨洋高延迟滑动窗口并发流水线，实盘成交回报零停等极速直发）。
async fn send_standalone_telemetry_frame<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    state: &mut StreamSessionState,
) -> bool {
    let Some((
        PreparedTelemetryBatch {
            outbound,
            counts,
            opp_ids,
            exec_ids,
            command_acks,
        },
        next_b_rev,
        next_f_rev,
    )) = prepare_windowed_telemetry(cfg, node, state, false, false)
    else {
        return true;
    };
    let frame = UpstreamWorkerFrame::Telemetry {
        telemetry: Box::new(outbound),
    };
    if send_compressed_ws_frame(socket, &frame).await {
        state.push_inflight(
            counts,
            opp_ids,
            exec_ids,
            command_acks,
            next_b_rev,
            next_f_rev,
        );
        return true;
    }
    node.requeue_command_acks(command_acks);
    false
}

/// 发送合并后的单帧「心跳指标 + 状态摘要 + 增量遥测」，一次往返同时完成续租与数据上报。
async fn send_coalesced_pulse_frame<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    rtt_prober: &ExchangeRttProber,
    state: &mut StreamSessionState,
) -> bool {
    state.pulse_seq = state.pulse_seq.wrapping_add(1);
    let include_periodic_mirror = state.pulse_seq.is_multiple_of(2);
    let force_full_mirror = state.pulse_seq.is_multiple_of(FULL_MIRROR_REFRESH_PULSE_MOD);
    let (_, unflushed_execs) = node.outbox.unflushed_counts_after_inflight(
        state.inflight_opps,
        state.inflight_execs,
        state.inflight_decays,
    );
    let prepared = if state.can_pipeline_more(unflushed_execs > 0) {
        prepare_windowed_telemetry(cfg, node, state, include_periodic_mirror, force_full_mirror)
    } else {
        None
    };
    let (telemetry, staged_meta) = match prepared {
        Some((prep, b_rev, f_rev)) => (
            Some(Box::new(prep.outbound)),
            Some((
                prep.counts,
                prep.opp_ids,
                prep.exec_ids,
                prep.command_acks,
                b_rev,
                f_rev,
            )),
        ),
        None => (None, None),
    };
    let heartbeat = Box::new(build_heartbeat_request(cfg, node, rtt_prober.snapshot()));
    let hb_acks = heartbeat.command_acks.clone();
    let frame = UpstreamWorkerFrame::Pulse {
        heartbeat,
        known_sync_digest: state.known_sync_digest,
        telemetry,
    };
    if send_compressed_ws_frame(socket, &frame).await {
        if let Some((counts, opp_ids, exec_ids, tel_acks, b_rev, f_rev)) = staged_meta {
            state.push_inflight(counts, opp_ids, exec_ids, tel_acks, b_rev, f_rev);
        }
        return true;
    }
    node.requeue_command_acks(hb_acks);
    if let Some((_, _, _, tel_acks, _, _)) = staged_meta {
        node.requeue_command_acks(tel_acks);
    }
    false
}

fn prepare_windowed_telemetry(
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    state: &StreamSessionState,
    include_periodic_mirror: bool,
    force_full_mirror: bool,
) -> Option<(PreparedTelemetryBatch, u64, u64)> {
    let since_book_rev = if force_full_mirror {
        0
    } else {
        state.staged_book_rev.max(state.acked_book_rev)
    };
    let since_funding_rev = if force_full_mirror {
        0
    } else {
        state.staged_funding_rev.max(state.acked_funding_rev)
    };
    build_telemetry_outbound(
        cfg,
        node,
        TelemetryWindowSpec {
            include_periodic_mirror,
            skip_opps: state.inflight_opps,
            max_opps: MAX_FRAME_OPPS,
            skip_execs: state.inflight_execs,
            max_execs: MAX_FRAME_EXECS,
            skip_decays: state.inflight_decays,
            max_decays: MAX_FRAME_DECAYS,
            since_book_rev,
            since_funding_rev,
        },
    )
}

/// 处理管控面下行帧：`DeltaAck` 仅原子续期租约零锁竞争，`FullSync` 应用配置变更。
async fn handle_downstream_frame<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    rtt_prober: &ExchangeRttProber,
    state: &mut StreamSessionState,
    frame: DownstreamControlFrame,
) -> bool {
    match frame {
        DownstreamControlFrame::DeltaAck {
            sync_digest,
            node_lease_epoch,
            lease_ttl_remaining_ms,
            telemetry_ack,
            ..
        } => {
            if !settle_in_flight_telemetry(cfg, node, state, telemetry_ack) {
                return false;
            }
            if !node
                .fencer
                .acquire_or_renew_monotonic(node_lease_epoch, lease_ttl_remaining_ms)
            {
                warn!(
                    node_id = %cfg.node_id,
                    incoming_epoch = node_lease_epoch,
                    "WS DeltaAck carried stale lease epoch -> recycling stream for fresh register"
                );
                return false;
            }
            node.reset_autonomous_fence_cancel_latch();
            state.known_sync_digest = Some(sync_digest);
            true
        }
        DownstreamControlFrame::FullSync {
            sync_digest,
            sync,
            telemetry_ack,
        } => {
            if !settle_in_flight_telemetry(cfg, node, state, telemetry_ack) {
                return false;
            }
            if apply_raw_full_sync(cfg, node, sync, false).await {
                state.known_sync_digest = Some(sync_digest);
            }
            true
        }
        DownstreamControlFrame::TelemetryAck { ack } => {
            settle_in_flight_telemetry(cfg, node, state, Some(ack))
        }
        DownstreamControlFrame::Error {
            error,
            must_register,
        } => {
            warn!(node_id = %cfg.node_id, error = %error, "Control-Plane stream error frame");
            if must_register {
                return perform_ws_register(socket, cfg, node, rtt_prober, state).await;
            }
            false
        }
    }
}

/// 按 FIFO 顺序结算滑动窗口最老一帧遥测确认计数；若触发防脑裂隔离则立即进入安全停机并断开重注册。
fn settle_in_flight_telemetry(
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    state: &mut StreamSessionState,
    ack_opt: Option<WorkerTelemetryAckResponse>,
) -> bool {
    let Some(ack) = ack_opt else {
        return true;
    };
    let meta_opt = state.pop_inflight();
    if ack.ok {
        if let Some(meta) = meta_opt {
            if meta.counts != (0, 0, 0) {
                node.outbox.acknowledge_flushed_ids(
                    &meta.opp_ids,
                    &meta.exec_ids,
                    meta.counts.2,
                );
            }
        }
        return true;
    }
    if let Some(meta) = meta_opt {
        node.requeue_command_acks(meta.command_acks);
    }
    if ack.stale_lease_fenced {
        handle_fenced_telemetry_ack(cfg, node, &ack);
        return false;
    }
    true
}

async fn apply_raw_full_sync(
    cfg: &WorkerAgentConfig,
    node: &WorkerExecutionNode,
    raw_val: serde_json::Value,
    log_registered: bool,
) -> bool {
    let Ok((sync, meta)) = parse_sync_response_metadata(raw_val) else {
        return false;
    };
    let epoch = sync.node_lease_epoch;
    let leased_cnt = sync.assigned_leases.len();
    if !apply_authenticated_full_sync(cfg, node, sync, meta).await {
        return false;
    }
    if log_registered {
        info!(
            node_id = %cfg.node_id,
            epoch = epoch,
            leased_strategies = leased_cnt,
            transport = "ws-snappy-duplex",
            "Registered with arb-admin-api over persistent Snappy binary stream"
        );
    }
    true
}

/// 将上行载荷封装为 v3 `AW3\x01` `bincode` 信封 + `CRC-32C` + `Snappy` 强类型二进制帧；超限或编码失败时显式记录告警。
pub(crate) fn encode_upstream_ws_bytes<T: Serialize>(frame: &T) -> Option<Vec<u8>> {
    let seq = WORKER_WIRE_V3_SEQ.fetch_add(1, Ordering::Relaxed);
    match encode_wire_v3_typed(frame, seq, 0, chrono::Utc::now().timestamp_millis()) {
        Ok(bytes) => Some(bytes),
        Err(err) => {
            warn!(seq = seq, error = %err, "Wire v3 upstream frame encoding failed");
            None
        }
    }
}

async fn send_compressed_ws_frame<S: AsyncRead + AsyncWrite + Unpin, T: Serialize>(
    socket: &mut WebSocketStream<S>,
    frame: &T,
) -> bool {
    let Some(bytes) = encode_upstream_ws_bytes(frame) else {
        return false;
    };
    socket.send(Message::Binary(bytes)).await.is_ok()
}

/// 严格解码管控面下行 `AW3\x01` Wire v3 二进制帧：
/// - 物理废除 `Message::Text` 明文 JSON 降级分支；
/// - 强制校验 `AW3\x01` 魔数头、`CRC-32C` 完整性校验和及会话级严格单调递增 `seq_id > *last_seq_id`。
fn decode_downstream_message(
    msg: Message,
    last_seq_id: &mut u64,
) -> Option<DownstreamControlFrame> {
    match msg {
        Message::Binary(raw) => {
            let decoded = decode_wire_v3_typed::<DownstreamControlFrame>(&raw)?;
            if decoded.seq_id <= *last_seq_id {
                warn!(
                    incoming_seq_id = decoded.seq_id,
                    last_seq_id = *last_seq_id,
                    "Rejected out-of-order or replayed Wire v3 downstream control frame"
                );
                return None;
            }
            *last_seq_id = decoded.seq_id;
            Some(decoded.payload)
        }
        Message::Text(_) => {
            warn!("Rejected plaintext JSON WebSocket message on Wire v3 binary-only cluster bus");
            None
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::WIRE_V3_MAGIC;
    use serde_json::json;

    /// 验证工作节点侧 v3 `bincode + CRC32C + Snappy` 二进制帧编解码同管控面协议字节级对齐，且拒绝明文 Text 帧与乱序/重放 `seq_id`。
    #[test]
    fn worker_ws_snappy_codec_roundtrips_and_enforces_binary_monotonic_seq() {
        let small = json!({"frame": "delta_ack", "ok": true, "sync_digest": 7});
        let small_bytes = encode_upstream_ws_bytes(&small).unwrap();
        assert_eq!(&small_bytes[..4], &WIRE_V3_MAGIC);
        let small_back = decode_wire_v3_typed::<serde_json::Value>(&small_bytes).unwrap();
        assert_eq!(small_back.payload["sync_digest"], 7);

        let large_text = "ETH/USDT:binance:hyperliquid;".repeat(40);
        let large = json!({"frame": "telemetry", "notes": large_text});
        let mut large_bytes = encode_upstream_ws_bytes(&large).unwrap();
        assert_eq!(&large_bytes[..4], &WIRE_V3_MAGIC);
        let large_back = decode_wire_v3_typed::<serde_json::Value>(&large_bytes).unwrap();
        assert_eq!(large_back.payload["notes"], large_text);

        let last = large_bytes.len() - 1;
        large_bytes[last] ^= 0x01;
        assert!(decode_wire_v3_typed::<serde_json::Value>(&large_bytes).is_none());

        // 明文 Message::Text 必须 100% 拒绝，且二进制帧 seq_id 必须严格单调递增
        let mut seq_cursor = 0u64;
        let plain_txt = Message::Text(
            r#"{"frame":"delta_ack","sync_digest":1,"node_lease_epoch":1,"lease_ttl_remaining_ms":6000}"#
                .into(),
        );
        assert!(decode_downstream_message(plain_txt, &mut seq_cursor).is_none());
        assert_eq!(seq_cursor, 0);

        let f_seq2 = encode_wire_v3_typed(
            &json!({"frame":"delta_ack","sync_digest":2,"node_lease_epoch":1,"lease_ttl_remaining_ms":6000}),
            2,
            0,
            1_780_000_000_000,
        )
        .unwrap();
        let f_seq1 = encode_wire_v3_typed(
            &json!({"frame":"delta_ack","sync_digest":1,"node_lease_epoch":1,"lease_ttl_remaining_ms":6000}),
            1,
            0,
            1_780_000_000_000,
        )
        .unwrap();
        assert!(decode_downstream_message(Message::Binary(f_seq2.clone()), &mut seq_cursor).is_some());
        assert_eq!(seq_cursor, 2);
        // 重放相同 seq_id=2 或乱序旧 seq_id=1 一律拒绝
        assert!(decode_downstream_message(Message::Binary(f_seq2), &mut seq_cursor).is_none());
        assert!(decode_downstream_message(Message::Binary(f_seq1), &mut seq_cursor).is_none());
    }
}
