//! 观测台只读全景状态、节点集群、策略记录、脱敏实仓账本、CSV 导出、Prometheus 指标与 Snappy WebSocket 推送处理器。

use super::*;

pub(super) async fn desk_state(headers: HeaderMap, State(state): State<DeskAppState>) -> impl IntoResponse {
    let tok = extract_bearer_token(&headers);
    if let Err(err) = verify_desk_session(tok.as_deref(), &state).await {
        return err.into_response();
    }
    let snap = state.latest_snapshot.read().clone();
    Json(snap).into_response()
}

pub(super) async fn desk_fleet(headers: HeaderMap, State(state): State<DeskAppState>) -> impl IntoResponse {
    let tok = extract_bearer_token(&headers);
    if let Err(err) = verify_desk_session(tok.as_deref(), &state).await {
        return err.into_response();
    }
    let fleet = state
        .latest_snapshot
        .read()
        .get("fleet")
        .cloned()
        .unwrap_or_else(|| json!({}));
    Json(json!({ "ok": true, "fleet": fleet })).into_response()
}

const MAX_DESK_STRATEGY_RECORDS_LIMIT: usize = 200;
const DESK_STRATEGY_RECORDS_CACHE_TTL_MS: i64 = 1_500;

#[derive(Debug, Default, serde::Deserialize)]
pub(super) struct DeskStrategyRecordsQuery {
    pub limit: Option<usize>,
}

fn clamp_strategy_records_arrays(records: &mut Value, limit: usize) {
    let Some(obj) = records.as_object_mut() else {
        return;
    };
    for arr_val in obj.values_mut() {
        if let Some(arr) = arr_val.as_array_mut() {
            arr.truncate(limit);
        }
    }
}

/// 验证观测会话，按需读取脱敏且有界缓存（`limit <= 200`，1.5s RCU 缓存）的策略明细，杜绝无界克隆导致的内存放大。
pub(super) async fn desk_strategy_records(
    headers: HeaderMap,
    Query(q): Query<DeskStrategyRecordsQuery>,
    State(state): State<DeskAppState>,
) -> impl IntoResponse {
    const PATH: &str = "/api/v1/cluster/internal/desk-strategy-records";
    let token = extract_bearer_token(&headers);
    if let Err(err) = verify_desk_session(token.as_deref(), &state).await {
        return err.into_response();
    }
    let effective_limit = q
        .limit
        .unwrap_or(MAX_DESK_STRATEGY_RECORDS_LIMIT)
        .clamp(1, MAX_DESK_STRATEGY_RECORDS_LIMIT);
    let now_ms = Utc::now().timestamp_millis();
    let upstream_rev_ms = state
        .latest_snapshot
        .read()
        .get("exchange_ledger")
        .and_then(|l| l.get("last_synced_at_ms"))
        .and_then(Value::as_i64)
        .unwrap_or_else(|| {
            state
                .last_snapshot_ok_ms
                .load(std::sync::atomic::Ordering::Relaxed)
        });

    if let Some(hit) = state.strategy_records_cache.read().as_ref() {
        if hit.limit == effective_limit
            && hit.upstream_revision_ms == upstream_rev_ms
            && now_ms.saturating_sub(hit.cached_at_ms) < DESK_STRATEGY_RECORDS_CACHE_TTL_MS
        {
            return Json(hit.payload.as_ref().clone()).into_response();
        }
    }

    let url = format!("{}{PATH}?limit={effective_limit}", state.upstream_base);
    let Ok(req) = attach_desk_v2_get_headers(
        state.http_client.get(url),
        &state.cluster_secret,
        PATH,
    ) else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    if let Ok(resp) = req.send().await {
        if resp.status().is_success() {
            if let Ok(mut records) = resp.json::<Value>().await {
                clamp_strategy_records_arrays(&mut records, effective_limit);
                let shared = Arc::new(records);
                *state.strategy_records_cache.write() = Some(StrategyRecordsCacheEntry {
                    cached_at_ms: now_ms,
                    upstream_revision_ms: upstream_rev_ms,
                    limit: effective_limit,
                    payload: Arc::clone(&shared),
                });
                return Json(shared.as_ref().clone()).into_response();
            }
        }
    }
    StatusCode::BAD_GATEWAY.into_response()
}

/// 返回观测端已脱敏的交易所真实委托订单、成交明细与实时合约仓位快照。
pub(super) async fn desk_exchange_ledger(
    headers: HeaderMap,
    State(state): State<DeskAppState>,
) -> impl IntoResponse {
    let tok = extract_bearer_token(&headers);
    if let Err(err) = verify_desk_session(tok.as_deref(), &state).await {
        return err.into_response();
    }
    let snap = state.latest_snapshot.read();
    let ledger = snap
        .get("exchange_ledger")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let wallets = snap.get("wallets").cloned().unwrap_or_else(|| json!([]));
    Json(json!({
        "ok": true,
        "exchange_ledger": ledger,
        "wallets": wallets
    }))
    .into_response()
}

pub(super) async fn desk_export_csv(
    headers: HeaderMap,
    Query(q): Query<WsTokenQuery>,
    State(state): State<DeskAppState>,
) -> impl IntoResponse {
    let tok = q
        .ticket
        .or(q.token)
        .or_else(|| extract_bearer_token(&headers));
    if let Err(err) = verify_desk_session(tok.as_deref(), &state).await {
        return err.into_response();
    }
    const CSV_PATH: &str = "/api/v1/cluster/internal/desk-executions.csv";
    let csv_url = format!("{}{}", state.upstream_base, CSV_PATH);
    let Ok(req) = attach_desk_v2_get_headers(
        state.http_client.get(&csv_url),
        &state.cluster_secret,
        CSV_PATH,
    ) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to sign cluster export request",
        )
            .into_response();
    };
    match req.send().await {
        Ok(resp) if resp.status().is_success() => {
            let csv = resp.text().await.unwrap_or_default();
            (
                [
                    (header::CONTENT_TYPE, "text/csv; charset=utf-8"),
                    (
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=\"arbitrage_executions.csv\"",
                    ),
                ],
                csv,
            )
                .into_response()
        }
        _ => (
            StatusCode::BAD_GATEWAY,
            "Failed to fetch execution blotter CSV from cluster",
        )
            .into_response(),
    }
}

pub(super) async fn desk_metrics(State(state): State<DeskAppState>) -> impl IntoResponse {
    let snap = state.latest_snapshot.read();
    let online = snap["fleet"]["online_workers_count"].as_u64().unwrap_or(0);
    let opps = snap["stats"]["opportunities_detected"]
        .as_u64()
        .unwrap_or(0);
    let fills = snap["stats"]["trades_filled"].as_u64().unwrap_or(0);
    let ws_subs = state.rcu_broadcaster.subscriber_count();
    let body = format!(
        "# TYPE arbitrageos_desk_online_workers gauge\narbitrageos_desk_online_workers {}\n         # TYPE arbitrageos_desk_opportunities_total counter\narbitrageos_desk_opportunities_total {}\n         # TYPE arbitrageos_desk_trades_filled_total counter\narbitrageos_desk_trades_filled_total {}\n         # TYPE arbitrageos_desk_ws_subscribers gauge\narbitrageos_desk_ws_subscribers {}\n",
        online, opps, fills, ws_subs
    );
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body)
}

pub(super) async fn desk_ws_handler(
    headers: HeaderMap,
    Query(q): Query<WsTokenQuery>,
    ws: WebSocketUpgrade,
    State(state): State<DeskAppState>,
) -> impl IntoResponse {
    let tok = q
        .ticket
        .or(q.token)
        .or_else(|| extract_bearer_token(&headers));
    let sess = match verify_desk_session(tok.as_deref(), &state).await {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let initial_view = crate::ws_scope::normalize_view_id(q.view.as_deref());
    ws.on_upgrade(move |socket| {
        stream_desk_ws(socket, state, sess.session_id, sess.username, initial_view)
    })
    .into_response()
}

/// 带 5 秒硬超时保护的观测端前端 WebSocket 发送辅助函数，防止慢消费者阻塞协程或堆积发送缓冲。
async fn send_desk_ws_with_timeout(socket: &mut WebSocket, msg: Message) -> bool {
    let dur = std::time::Duration::from_secs(crate::ws_scope::DESK_BROWSER_WS_SEND_TIMEOUT_SECS);
    matches!(tokio::time::timeout(dur, socket.send(msg)).await, Ok(Ok(())))
}

/// 处理观测端 WebSocket 上行视图切换订阅指令、Ping 保活或客户端关闭事件；返回 `false` 时结束当前连接。
async fn handle_desk_ws_incoming(
    incoming: Option<Result<Message, axum::Error>>,
    socket: &mut WebSocket,
    state: &DeskAppState,
    cursor: &mut crate::ws_scope::WsScopedCursor,
) -> bool {
    match incoming {
        Some(Ok(Message::Text(txt))) => {
            let Some(next_view) = crate::ws_scope::parse_ws_subscribe_view(&txt) else {
                return true;
            };
            cursor.switch_view(next_view);
            let latest = state.rcu_broadcaster.latest_cached_json();
            if let Some(payload) =
                cursor.build_immediate_frame_cached(&latest, &state.scoped_frame_cache)
            {
                return send_desk_ws_with_timeout(socket, Message::Text(payload.to_string())).await;
            }
            true
        }
        Some(Ok(Message::Ping(payload))) => {
            send_desk_ws_with_timeout(socket, Message::Pong(payload)).await
        }
        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => false,
        _ => true,
    }
}

fn is_desk_ws_revoked(
    rev: Result<DeskRevocationSignal, tokio::sync::broadcast::error::RecvError>,
    session_id: &str,
    username: &str,
    state: &DeskAppState,
) -> bool {
    match rev {
        Ok(DeskRevocationSignal::SessionId(ref sid)) => sid == session_id,
        Ok(DeskRevocationSignal::Username(ref uname)) => uname.eq_ignore_ascii_case(username),
        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
            state.is_user_disabled(username)
                || !state
                    .sessions
                    .iter()
                    .any(|e| e.value().session_id == session_id)
        }
        Err(tokio::sync::broadcast::error::RecvError::Closed) => true,
    }
}

async fn stream_desk_ws(
    mut socket: WebSocket,
    state: DeskAppState,
    session_id: String,
    username: String,
    initial_view: Option<String>,
) {
    let mut sub = state.rcu_broadcaster.subscribe();
    let mut rev_rx = state.subscribe_revocations();
    let mut cursor = crate::ws_scope::WsScopedCursor::new(initial_view);
    let first = state.rcu_broadcaster.latest_cached_json();
    let initial_payload = cursor
        .build_immediate_frame_cached(&first, &state.scoped_frame_cache)
        .map(|s| s.to_string())
        .unwrap_or_else(|| {
            let now_ms = Utc::now().timestamp_millis();
            let (epoch, seq, gen_ms) = state.current_watermark(now_ms);
            cursor.build_heartbeat_frame(&epoch, seq, gen_ms)
        });
    if !send_desk_ws_with_timeout(&mut socket, Message::Text(initial_payload)).await {
        return;
    }

    let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(
        crate::ws_scope::DESK_BROWSER_WS_HEARTBEAT_INTERVAL_SECS,
    ));
    heartbeat.tick().await;

    loop {
        if state.is_user_disabled(&username) {
            let _ = send_desk_ws_with_timeout(&mut socket, Message::Close(None)).await;
            break;
        }
        tokio::select! {
            rev = rev_rx.recv() => {
                if is_desk_ws_revoked(rev, &session_id, &username, &state) {
                    let _ = send_desk_ws_with_timeout(&mut socket, Message::Close(None)).await;
                    break;
                }
            }
            incoming = socket.recv() => {
                if !handle_desk_ws_incoming(incoming, &mut socket, &state, &mut cursor).await {
                    break;
                }
            }
            changed = sub.rx.changed() => {
                if changed.is_err() || state.is_user_disabled(&username) {
                    let _ = send_desk_ws_with_timeout(&mut socket, Message::Close(None)).await;
                    break;
                }
                let frame = Arc::clone(&sub.rx.borrow_and_update());
                if let Some(payload) =
                    cursor.build_periodic_frame_cached(&frame, &state.scoped_frame_cache)
                {
                    if !send_desk_ws_with_timeout(&mut socket, Message::Text(payload.to_string()))
                        .await
                    {
                        break;
                    }
                }
            }
            _ = heartbeat.tick() => {
                let now_ms = Utc::now().timestamp_millis();
                let (epoch, seq, _) = state.current_watermark(now_ms);
                let hb_payload = cursor.build_heartbeat_frame(&epoch, seq, now_ms);
                if !send_desk_ws_with_timeout(&mut socket, Message::Text(hb_payload)).await {
                    break;
                }
            }
        }
    }
}
