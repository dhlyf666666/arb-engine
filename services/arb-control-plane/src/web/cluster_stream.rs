//! 工作节点与管控面之间的常驻双工二进制压缩遥测与增量租约同步 WebSocket 通道。

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::IntoResponse;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::engine::ArbitrageEngine;
use crate::fleet::ClusterFleetCoordinator;
use crate::types::{
    compute_crc32c, decode_wire_v3_typed, encode_wire_v3_typed, DeskControlStreamFrame,
    WorkerCommandSyncResponse, WorkerHeartbeatRequest, WorkerRegisterRequest,
    WorkerTelemetryAckResponse, MAX_WIRE_V3_ENVELOPE_BYTES, WIRE_V3_BOUNDED_CHANNEL_CAPACITY,
};
use crate::web::enterprise::{
    apply_worker_telemetry_envelope, verify_cluster_stream_handshake,
    verify_desk_stream_handshake, WorkerTelemetryEnvelope,
};

/// 面向只读观测端 `arb-desk-api` 常驻压缩流的空闲保活帧发送间隔（秒）。
const DESK_STREAM_KEEPALIVE_INTERVAL_SECS: u64 = 5;
/// 远端上报帧与下行 Wire v3 信封最大允许字节上限（严格对齐 `MAX_WIRE_V3_ENVELOPE_BYTES`）。
const MAX_CLUSTER_WS_DECOMPRESSED_BYTES: usize = MAX_WIRE_V3_ENVELOPE_BYTES;

static GLOBAL_WIRE_V3_SEQ: AtomicU64 = AtomicU64::new(1);

pub(crate) fn next_wire_v3_seq() -> u64 {
    GLOBAL_WIRE_V3_SEQ.fetch_add(1, Ordering::Relaxed)
}

/// 工作节点发往管控面的上行复用帧契约。
#[derive(Debug, Deserialize)]
#[serde(tag = "frame", rename_all = "snake_case")]
enum UpstreamWorkerFrame {
    Register {
        payload: Box<WorkerRegisterRequest>,
    },
    Pulse {
        heartbeat: Box<WorkerHeartbeatRequest>,
        #[serde(default)]
        known_sync_digest: Option<u64>,
        #[serde(default)]
        telemetry: Option<Box<WorkerTelemetryEnvelope>>,
    },
    Telemetry {
        telemetry: Box<WorkerTelemetryEnvelope>,
    },
}

/// 管控面发往工作节点的下行同步与确认帧契约。
#[derive(Debug, Serialize)]
#[serde(tag = "frame", rename_all = "snake_case")]
enum DownstreamControlFrame {
    FullSync {
        ok: bool,
        sync_digest: u64,
        sync: Box<WorkerCommandSyncResponse>,
        #[serde(skip_serializing_if = "Option::is_none")]
        telemetry_ack: Option<WorkerTelemetryAckResponse>,
    },
    DeltaAck {
        ok: bool,
        sync_digest: u64,
        node_lease_epoch: u64,
        lease_expires_at_ms: i64,
        lease_ttl_remaining_ms: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        telemetry_ack: Option<WorkerTelemetryAckResponse>,
    },
    TelemetryAck {
        ack: WorkerTelemetryAckResponse,
    },
    Error {
        error: String,
        must_register: bool,
    },
}

/// 校验集群 Worker 角色 v2 握手签名并将连接升级为常驻二进制 Snappy 压缩遥测双工流（强制绑定握手签名中的 `principal_node_id`，禁止跨节点身份冒用）。
pub async fn internal_worker_stream_ws(
    headers: HeaderMap,
    ws: WebSocketUpgrade,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let authenticated_node_id = match verify_cluster_stream_handshake(&headers, &engine) {
        Ok(principal) => principal,
        Err(resp) => return resp,
    };
    ws.max_message_size(MAX_CLUSTER_WS_DECOMPRESSED_BYTES)
        .on_upgrade(move |socket| run_worker_stream_session(socket, engine, authenticated_node_id))
}

/// 校验集群 Desk 角色 v2 握手签名并将连接升级为只读脱敏快照与毫秒级账号吊销常驻 Snappy 推送流。
pub async fn internal_desk_stream_ws(
    headers: HeaderMap,
    ws: WebSocketUpgrade,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(resp) = verify_desk_stream_handshake(&headers, &engine) {
        return resp;
    }
    ws.max_message_size(MAX_CLUSTER_WS_DECOMPRESSED_BYTES)
        .on_upgrade(move |socket| run_desk_stream_session(socket, engine))
}

/// 向 `arb-desk-api` 推送编译期白名单视图帧、毫秒级用户封禁事件及保活心跳（采用 `bincode + CRC32C + Snappy` v3 帧与有界通道背压保护，零 `last_sent_json` 大字符串驻留）。
async fn run_desk_stream_session(mut socket: WebSocket, engine: ArbitrageEngine) {
    let mut rcu_sub = engine.cluster.rcu_broadcaster.subscribe();
    let mut rbac_rx = engine.rbac.subscribe_desk_events();
    let mut last_digest: Option<(u32, usize)> = None;
    let mut session_out_seq = 1u64;
    let mut last_in_seq = 0u64;
    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(WIRE_V3_BOUNDED_CHANNEL_CAPACITY);

    if let Some(initial_bytes) = build_desk_snapshot_v3_if_changed(
        &engine,
        &mut last_digest,
        &mut session_out_seq,
        last_in_seq,
    ) {
        let _ = tx.try_send(initial_bytes);
    }

    let mut keepalive =
        tokio::time::interval(Duration::from_secs(DESK_STREAM_KEEPALIVE_INTERVAL_SECS));
    keepalive.tick().await;

    loop {
        tokio::select! {
            Some(outbound) = rx.recv() => {
                if socket.send(Message::Binary(outbound)).await.is_err() {
                    break;
                }
            }
            rbac_evt = rbac_rx.recv() => {
                if let Ok(frame) = rbac_evt {
                    if let Some(encoded) = encode_session_frame(&frame, &mut session_out_seq, last_in_seq) {
                        if socket.send(Message::Binary(encoded)).await.is_err() {
                            break;
                        }
                    }
                }
            }
            changed = rcu_sub.rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let _ = rcu_sub.rx.borrow_and_update();
                if let Some(encoded) = build_desk_snapshot_v3_if_changed(
                    &engine,
                    &mut last_digest,
                    &mut session_out_seq,
                    last_in_seq,
                ) {
                    let _ = tx.try_send(encoded);
                }
            }
            _ = keepalive.tick() => {
                let hb = DeskControlStreamFrame::KeepAlive {
                    server_time_ms: Utc::now().timestamp_millis(),
                    revoked_session_epoch: engine.rbac.revoked_session_epoch(),
                };
                if let Some(encoded) = encode_session_frame(&hb, &mut session_out_seq, last_in_seq) {
                    let _ = tx.try_send(encoded);
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Binary(raw))) => {
                        if let Some(decoded) = decode_wire_v3_typed::<serde_json::Value>(&raw) {
                            last_in_seq = last_in_seq.max(decoded.seq_id);
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if socket.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }
}

/// 复用单趟 RCU 预序列化的脱敏只读观测快照 JSON，以 8 字节 `(CRC32C, len)` 摘要去重并封装为 `AW3\x01` 二进制压缩帧。
fn build_desk_snapshot_v3_if_changed(
    engine: &ArbitrageEngine,
    last_digest: &mut Option<(u32, usize)>,
    session_out_seq: &mut u64,
    ack_seq_id: u64,
) -> Option<Vec<u8>> {
    let snapshot_json = engine.latest_desk_snapshot_json();
    let digest = (compute_crc32c(snapshot_json.as_bytes()), snapshot_json.len());
    if *last_digest == Some(digest) {
        return None;
    }
    let frame = DeskControlStreamFrame::Snapshot {
        snapshot_json: (*snapshot_json).clone(),
        disabled_usernames: engine.rbac.disabled_or_deleted_usernames(),
        revoked_session_epoch: engine.rbac.revoked_session_epoch(),
    };
    let encoded = encode_session_frame(&frame, session_out_seq, ack_seq_id)?;
    *last_digest = Some(digest);
    Some(encoded)
}

/// 持续消费工作节点上行二进制压缩帧，同时监听控制面 `< 5ms` 主动唤醒信号，在熔断、暂停、隔离、租约撤销或平仓指令入队时毫秒级下推 `FullSync`。
async fn run_worker_stream_session(
    mut socket: WebSocket,
    engine: ArbitrageEngine,
    authenticated_node_id: String,
) {
    let mut control_wakeup_rx = engine.fleet.subscribe_control_wakeup();
    let _ = control_wakeup_rx.borrow_and_update();
    let mut worker_registered = engine.fleet.is_node_registered(&authenticated_node_id);
    let mut last_pushed_digest: Option<u64> = None;
    let mut session_out_seq = 1u64;
    let mut last_in_seq = 0u64;

    loop {
        tokio::select! {
            incoming = socket.recv() => {
                let Some(Ok(msg)) = incoming else {
                    break;
                };
                match msg {
                    Message::Binary(raw) => {
                        let Some((in_seq, reply)) = handle_binary_frame(&raw, &engine, &authenticated_node_id).await else {
                            continue;
                        };
                        last_in_seq = last_in_seq.max(in_seq);
                        observe_outbound_sync_state(&reply, &mut worker_registered, &mut last_pushed_digest);
                        if let Some(encoded) = encode_session_frame(&reply, &mut session_out_seq, last_in_seq) {
                            if socket.send(Message::Binary(encoded)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Message::Text(_) => {
                        tracing::warn!(
                            node_id = %authenticated_node_id,
                            "Rejected plaintext Message::Text frame on strict AW3\\x01 Wire v3 worker stream; closing session"
                        );
                        let _ = socket.send(Message::Close(None)).await;
                        break;
                    }
                    Message::Ping(payload) => {
                        if socket.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Message::Close(_) => break,
                    Message::Pong(_) => {}
                }
            }
            changed = control_wakeup_rx.changed(), if worker_registered => {
                if changed.is_err() {
                    break;
                }
                let _ = control_wakeup_rx.borrow_and_update();
                let Ok(sync) = engine.fleet.build_push_sync_for_worker(&authenticated_node_id, &engine) else {
                    continue;
                };
                let sync_digest = ClusterFleetCoordinator::compute_worker_sync_digest(&sync);
                let has_urgent = !sync.control_commands.is_empty()
                    || !sync.pending_sim_scenarios.is_empty();
                if !has_urgent && last_pushed_digest == Some(sync_digest) {
                    continue;
                }
                let sealed = engine
                    .fleet
                    .seal_sync_response_for_worker(&authenticated_node_id, sync);
                let push_frame = DownstreamControlFrame::FullSync {
                    ok: true,
                    sync_digest,
                    sync: Box::new(sealed),
                    telemetry_ack: None,
                };
                if let Some(encoded) = encode_session_frame(&push_frame, &mut session_out_seq, last_in_seq) {
                    if socket.send(Message::Binary(encoded)).await.is_err() {
                        break;
                    }
                    last_pushed_digest = Some(sync_digest);
                }
            }
        }
    }
}

fn observe_outbound_sync_state(
    reply: &DownstreamControlFrame,
    worker_registered: &mut bool,
    last_pushed_digest: &mut Option<u64>,
) {
    match reply {
        DownstreamControlFrame::FullSync { sync_digest, .. } => {
            *worker_registered = true;
            *last_pushed_digest = Some(*sync_digest);
        }
        DownstreamControlFrame::DeltaAck { sync_digest, .. } => {
            *worker_registered = true;
            *last_pushed_digest = Some(*sync_digest);
        }
        DownstreamControlFrame::Error { must_register: true, .. } => {
            *worker_registered = false;
            *last_pushed_digest = None;
        }
        _ => {}
    }
}

/// 解码 `AW3\x01` v3 强类型总线帧（含 CRC-32C 校验和核验）并返回上行 `seq_id` 及下行响应帧。
async fn handle_binary_frame(
    raw: &[u8],
    engine: &ArbitrageEngine,
    authenticated_node_id: &str,
) -> Option<(u64, DownstreamControlFrame)> {
    let decoded = decode_wire_v3_typed::<UpstreamWorkerFrame>(raw)?;
    let reply = dispatch_upstream_frame(decoded.payload, engine, authenticated_node_id).await;
    Some((decoded.seq_id, reply))
}

/// 按当前连接会话维护严格单调递增的 `seq_id` 与对端最近确认号 `ack_seq_id`，封装 `AW3\x01` 压缩帧；超限或序列化失败时显式记录告警。
fn encode_session_frame<T: Serialize>(
    frame: &T,
    session_out_seq: &mut u64,
    ack_seq_id: u64,
) -> Option<Vec<u8>> {
    let seq = *session_out_seq;
    *session_out_seq = session_out_seq.wrapping_add(1).max(1);
    let _ = next_wire_v3_seq();
    match encode_wire_v3_typed(frame, seq, ack_seq_id, Utc::now().timestamp_millis()) {
        Ok(bytes) => Some(bytes),
        Err(err) => {
            tracing::warn!(
                seq = seq,
                ack_seq_id = ack_seq_id,
                error = %err,
                "Wire v3 outbound session frame encoding failed; dropping oversized/invalid frame"
            );
            None
        }
    }
}

/// 将下行帧封装为 `AW3\x01` `bincode` 信封 + `CRC-32C` + `Snappy` 压缩帧（附带单调递增 `seq_id`）。
#[cfg(test)]
pub(crate) fn encode_downstream_frame<T: Serialize>(frame: &T) -> Option<Vec<u8>> {
    let seq = next_wire_v3_seq();
    match encode_wire_v3_typed(frame, seq, 0, Utc::now().timestamp_millis()) {
        Ok(bytes) => Some(bytes),
        Err(err) => {
            tracing::warn!(seq = seq, error = %err, "Wire v3 downstream frame encoding failed");
            None
        }
    }
}

/// 处理工作节点注册、合并心跳遥测脉冲或独立即时成交流水帧，强制校验帧内 `node_id` 与握手认证主体一致。
async fn dispatch_upstream_frame(
    frame: UpstreamWorkerFrame,
    engine: &ArbitrageEngine,
    authenticated_node_id: &str,
) -> DownstreamControlFrame {
    match frame {
        UpstreamWorkerFrame::Register { payload } => {
            if payload.node_id != authenticated_node_id {
                return DownstreamControlFrame::Error {
                    error: format!(
                        "Cluster principal mismatch: authenticated '{}', payload claimed '{}'",
                        authenticated_node_id, payload.node_id
                    ),
                    must_register: false,
                };
            }
            match engine.fleet.register_worker(*payload, engine) {
                Ok(sync) => {
                    engine.mark_rcu_dirty();
                    let sync_digest = ClusterFleetCoordinator::compute_worker_sync_digest(&sync);
                    let sealed = engine
                        .fleet
                        .seal_sync_response_for_worker(authenticated_node_id, sync);
                    DownstreamControlFrame::FullSync {
                        ok: true,
                        sync_digest,
                        sync: Box::new(sealed),
                        telemetry_ack: None,
                    }
                }
                Err(err) => DownstreamControlFrame::Error {
                    error: err.to_string(),
                    must_register: false,
                },
            }
        }
        UpstreamWorkerFrame::Pulse {
            heartbeat,
            known_sync_digest,
            telemetry,
        } => {
            if heartbeat.node_id != authenticated_node_id {
                return DownstreamControlFrame::Error {
                    error: format!(
                        "Cluster principal mismatch: authenticated '{}', heartbeat claimed '{}'",
                        authenticated_node_id, heartbeat.node_id
                    ),
                    must_register: false,
                };
            }
            if let Some(ref tel) = telemetry {
                if tel.base.node_id != authenticated_node_id {
                    return DownstreamControlFrame::Error {
                        error: "Cluster principal mismatch on embedded telemetry frame".to_string(),
                        must_register: false,
                    };
                }
            }
            handle_coalesced_pulse(
                *heartbeat,
                known_sync_digest,
                telemetry.map(|t| *t),
                engine,
                authenticated_node_id,
            )
            .await
        }
        UpstreamWorkerFrame::Telemetry { telemetry } => {
            if telemetry.base.node_id != authenticated_node_id {
                return DownstreamControlFrame::Error {
                    error: "Cluster principal mismatch on telemetry frame".to_string(),
                    must_register: false,
                };
            }
            let ack = apply_worker_telemetry_envelope(*telemetry, engine).await;
            DownstreamControlFrame::TelemetryAck { ack }
        }
    }
}

/// 处理合并心跳与遥测帧：配置未变时仅返回百字节级 `DeltaAck`，消除全量配置与密钥重复下发；配置变化时对私钥执行节点身份绑定的 AES-256-GCM 封装。
async fn handle_coalesced_pulse(
    heartbeat: WorkerHeartbeatRequest,
    known_sync_digest: Option<u64>,
    telemetry: Option<WorkerTelemetryEnvelope>,
    engine: &ArbitrageEngine,
    authenticated_node_id: &str,
) -> DownstreamControlFrame {
    let telemetry_ack = match telemetry {
        Some(env) => Some(apply_worker_telemetry_envelope(env, engine).await),
        None => None,
    };
    if let Some(ref ack) = telemetry_ack {
        if ack.stale_lease_fenced {
            return DownstreamControlFrame::TelemetryAck { ack: ack.clone() };
        }
    }
    match engine.fleet.heartbeat_worker(heartbeat, engine) {
        Ok(sync) => {
            let sync_digest = ClusterFleetCoordinator::compute_worker_sync_digest(&sync);
            let unchanged = sync.pending_sim_scenarios.is_empty()
                && sync.control_commands.is_empty()
                && known_sync_digest == Some(sync_digest);
            if unchanged {
                DownstreamControlFrame::DeltaAck {
                    ok: true,
                    sync_digest,
                    node_lease_epoch: sync.node_lease_epoch,
                    lease_expires_at_ms: sync.lease_expires_at_ms,
                    lease_ttl_remaining_ms: sync.lease_ttl_remaining_ms,
                    telemetry_ack,
                }
            } else {
                let sealed = engine
                    .fleet
                    .seal_sync_response_for_worker(authenticated_node_id, sync);
                DownstreamControlFrame::FullSync {
                    ok: true,
                    sync_digest,
                    sync: Box::new(sealed),
                    telemetry_ack,
                }
            }
        }
        Err(err) => DownstreamControlFrame::Error {
            error: err.to_string(),
            must_register: true,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SystemConfig;

    /// 验证 v3 `bincode + CRC32C + Snappy` 二进制编解码器：微型确认帧与大体积同步帧精确往返，且单比特损坏被 CRC32C 立即拦截。
    #[test]
    fn snappy_frame_codec_compresses_large_frames_and_keeps_tiny_acks_raw() {
        let delta = DownstreamControlFrame::DeltaAck {
            ok: true,
            sync_digest: 42,
            node_lease_epoch: 1,
            lease_expires_at_ms: 999_999,
            lease_ttl_remaining_ms: 12_000,
            telemetry_ack: None,
        };
        let tiny_bytes = encode_downstream_frame(&delta).unwrap();
        assert_eq!(&tiny_bytes[..4], &crate::types::WIRE_V3_MAGIC);
        let decoded_tiny = decode_wire_v3_typed::<serde_json::Value>(&tiny_bytes).unwrap();
        assert_eq!(decoded_tiny.payload["frame"], "delta_ack");

        let engine = ArbitrageEngine::new(SystemConfig::default());
        let reg = WorkerRegisterRequest {
            node_id: "worker-tyo-test".into(),
            hostname: "tyo".into(),
            region: "ap-northeast-1".into(),
            zone: "apne1-az3".into(),
            listen_addr: "127.0.0.1:9091".into(),
            worker_shards: 2,
            venue_latencies: vec![],
            tags: vec!["spot".into(), "perp".into(), "perp-leverage-v1".into()],
            binary_version: "7.0.0".into(),
        };
        let mut sync = engine.fleet.register_worker(reg, &engine).unwrap();
        let d1 = ClusterFleetCoordinator::compute_worker_sync_digest(&sync);
        sync.lease_expires_at_ms += 5_000;
        let d2 = ClusterFleetCoordinator::compute_worker_sync_digest(&sync);
        assert_eq!(d1, d2, "仅租约滑动过期时间推进时状态摘要必须保持恒定");

        sync.config_version += 1;
        let d3 = ClusterFleetCoordinator::compute_worker_sync_digest(&sync);
        assert_ne!(d1, d3, "控制状态变更时摘要必须立即变化以触发全量同步");

        let full = DownstreamControlFrame::FullSync {
            ok: true,
            sync_digest: d1,
            sync: Box::new(sync),
            telemetry_ack: None,
        };
        let raw_json_len = serde_json::to_vec(&full).unwrap().len();
        let mut compressed = encode_downstream_frame(&full).unwrap();
        assert_eq!(&compressed[..4], &crate::types::WIRE_V3_MAGIC);
        assert!(
            compressed.len() < raw_json_len,
            "v3 Snappy+bincode frame must compress large FullSync payload"
        );
        assert!(decode_wire_v3_typed::<serde_json::Value>(&compressed).is_some());
        let tail = compressed.len() - 1;
        compressed[tail] ^= 0x01;
        assert!(
            decode_wire_v3_typed::<serde_json::Value>(&compressed).is_none(),
            "CRC-32C must reject corrupted wire v3 payload"
        );
    }
}

