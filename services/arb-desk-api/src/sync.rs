//! 观测端至管控面的常驻 Snappy 压缩单向推送流客户端（实时同步脱敏快照与毫秒级账号吊销指令，断连时降级 HTTP 快照拉取）。

use std::time::Duration;

use arb_types::{
    decode_wire_v3_typed, DecodedWireFrameV3, DeskControlStreamFrame, MAX_WIRE_V3_ENVELOPE_BYTES,
};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

use crate::config::{attach_desk_v2_get_headers, sign_desk_cluster_v2};
use crate::models::DeskAppState;

const DESK_STREAM_PATH: &str = "/api/v1/cluster/internal/desk-stream";
const DESK_SNAPSHOT_PATH: &str = "/api/v1/cluster/internal/desk-snapshot";
const DESK_WS_CONNECT_TIMEOUT_MS: u64 = 3_500;
const DESK_WS_READ_WATCHDOG_MS: u64 = 15_000;
const DESK_RECONNECT_BACKOFF_MS: u64 = 1_500;

/// 启动观测端常驻单向遥测与账号吊销流同步协程：优先维持 Snappy 压缩 WebSocket 实时推送流，异常断连期间自动回退 v2 签名 HTTP 快照拉取。
pub fn spawn_sanitized_telemetry_poller(
    sync_state: DeskAppState,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        if sync_state.upstream_base.trim().is_empty() {
            return;
        }
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let ran_ws = run_persistent_desk_stream(&sync_state, &mut shutdown_rx).await;
            if *shutdown_rx.borrow() {
                break;
            }
            if !ran_ws {
                poll_http_snapshot_fallback(&sync_state).await;
            }
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = tokio::time::sleep(Duration::from_millis(DESK_RECONNECT_BACKOFF_MS)) => {}
            }
        }
    })
}

/// 建立并消费 `/api/v1/cluster/internal/desk-stream` 常驻 Snappy 推送流。
async fn run_persistent_desk_stream(
    state: &DeskAppState,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    let Some(ws_url) = build_desk_stream_ws_url(&state.upstream_base) else {
        return false;
    };
    let Ok(mut ws_req) = ws_url.into_client_request() else {
        return false;
    };
    let Ok(signed) = sign_desk_cluster_v2(&state.cluster_secret, "GET", DESK_STREAM_PATH, b"")
    else {
        return false;
    };
    {
        let headers = ws_req.headers_mut();
        for (name, val) in signed.as_header_pairs() {
            let Ok(hv) = HeaderValue::from_str(val) else {
                return false;
            };
            headers.insert(name, hv);
        }
    }

    let ws_cfg = WebSocketConfig {
        max_message_size: Some(MAX_WIRE_V3_ENVELOPE_BYTES),
        max_frame_size: Some(MAX_WIRE_V3_ENVELOPE_BYTES),
        ..WebSocketConfig::default()
    };
    let connect_res = timeout(
        Duration::from_millis(DESK_WS_CONNECT_TIMEOUT_MS),
        tokio_tungstenite::connect_async_with_config(ws_req, Some(ws_cfg), false),
    )
    .await;
    let Ok(Ok((mut socket, _))) = connect_res else {
        return false;
    };
    info!("Connected persistent Wire v3 binary desk-stream to control-plane");
    let mut last_in_seq_id: u64 = 0;

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                let _ = socket.close(None).await;
                return true;
            }
            incoming = timeout(Duration::from_millis(DESK_WS_READ_WATCHDOG_MS), socket.next()) => {
                match incoming {
                    Ok(Some(Ok(Message::Binary(raw)))) => {
                        match decode_desk_stream_frame_verified(&raw, &mut last_in_seq_id) {
                            Some(frame) => {
                                let need_http_rescue = apply_desk_stream_frame(state, frame);
                                if need_http_rescue {
                                    poll_http_snapshot_fallback(state).await;
                                }
                            }
                            None => {
                                warn!("Rejected invalid, CRC-corrupted, or out-of-order Wire v3 binary frame on desk-stream");
                            }
                        }
                    }
                    Ok(Some(Ok(Message::Text(_)))) => {
                        warn!("Rejected legacy plaintext Message::Text on internal Wire v3 desk-stream (AW3\\x01 binary required)");
                    }
                    Ok(Some(Ok(Message::Ping(payload)))) => {
                        if socket.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Ok(Some(Ok(Message::Pong(_)))) => {}
                    _ => break,
                }
            }
        }
    }
    let _ = socket.close(None).await;
    true
}

fn build_desk_stream_ws_url(upstream_base: &str) -> Option<String> {
    let trimmed = upstream_base.trim().trim_end_matches('/');
    if let Some(rest) = trimmed.strip_prefix("https://") {
        Some(format!("wss://{rest}{DESK_STREAM_PATH}"))
    } else {
        let rest = trimmed.strip_prefix("http://")?;
        Some(format!("ws://{rest}{DESK_STREAM_PATH}"))
    }
}

/// 解码并校验 v3 `AW3\x01` 强类型二进制总线帧（强制验证魔数、CRC-32C 完整性与单调递增 `seq_id`，零明文 JSON 降级分支）。
pub fn decode_desk_stream_frame_verified(
    raw: &[u8],
    last_seq_id: &mut u64,
) -> Option<DeskControlStreamFrame> {
    let DecodedWireFrameV3 {
        seq_id, payload, ..
    } = decode_wire_v3_typed::<DeskControlStreamFrame>(raw)?;
    if seq_id == 0 || seq_id <= *last_seq_id {
        return None;
    }
    *last_seq_id = seq_id;
    Some(payload)
}

/// 消费管控面实时推送帧：更新连接保活时间戳、毫秒级驱逐被禁用/被踢出的观测会话，并广播最新脱敏快照；若仅收到 `KeepAlive` 且快照已陈旧则返回 `true` 触发 HTTP 兜底拉取。
fn apply_desk_stream_frame(state: &DeskAppState, frame: DeskControlStreamFrame) -> bool {
    let now_ms = Utc::now().timestamp_millis();
    state.mark_upstream_stream_healthy(now_ms);
    match frame {
        DeskControlStreamFrame::Snapshot {
            snapshot_json,
            disabled_usernames,
            ..
        } => {
            state.sync_disabled_users(&disabled_usernames, now_ms);
            publish_sanitized_snapshot_text(state, snapshot_json, now_ms);
            false
        }
        DeskControlStreamFrame::UserRevoked {
            username,
            account_disabled,
            ..
        } => {
            state.mark_user_revoked(&username, account_disabled, now_ms);
            false
        }
        DeskControlStreamFrame::UserRestored { username, .. } => {
            state.mark_user_restored(&username);
            false
        }
        DeskControlStreamFrame::KeepAlive { .. } => !state.is_snapshot_fresh(now_ms),
    }
}

fn publish_sanitized_snapshot_text(state: &DeskAppState, raw_text: String, now_ms: i64) {
    state.mark_snapshot_received(now_ms);
    if let Ok(mut parsed) = serde_json::from_str::<Value>(&raw_text) {
        let next_seq = state
            .local_snapshot_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let topo_mutated = DeskAppState::scrub_desk_snapshot_topology(&mut parsed);
        let wm_mutated = DeskAppState::inject_fallback_watermarks(
            &mut parsed,
            &state.local_boot_epoch_id,
            next_seq,
            now_ms,
        );
        let out_text = if topo_mutated || wm_mutated {
            serde_json::to_string(&parsed).unwrap_or(raw_text)
        } else {
            raw_text
        };
        if state.rcu_broadcaster.latest_cached_json().as_str() == out_text.as_str() {
            return;
        }
        *state.latest_snapshot.write() = parsed;
        state.rcu_broadcaster.publish_frame(out_text);
    }
}

/// 当 WebSocket 推送流暂不可达或业务快照超期时，使用 v2 签名 HTTP 请求拉取最新脱敏快照（注意：不刷新流保活时间戳，确保断流期间每次请求仍回源校验用户状态并 Fail-Closed）。
async fn poll_http_snapshot_fallback(state: &DeskAppState) {
    let snap_url = format!("{}{}", state.upstream_base, DESK_SNAPSHOT_PATH);
    let Ok(req) = attach_desk_v2_get_headers(
        state.http_client.get(&snap_url),
        &state.cluster_secret,
        DESK_SNAPSHOT_PATH,
    ) else {
        return;
    };
    match req.send().await {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(raw_text) = resp.text().await {
                let now_ms = Utc::now().timestamp_millis();
                publish_sanitized_snapshot_text(state, raw_text, now_ms);
            }
        }
        Ok(resp) => {
            warn!(status = %resp.status(), "Upstream desk-snapshot HTTP fallback non-200");
        }
        Err(_) => {}
    }
}
