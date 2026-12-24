use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use chrono::Utc;
use serde_json::{json, Value};
use tower::ServiceExt;

use arb_desk_api::handlers::build_desk_router;
use arb_desk_api::models::{DeskAppState, DeskSession, UserRole};

fn make_test_state() -> DeskAppState {
    DeskAppState::new(
        String::new(),
        "test-secret".to_string(),
        reqwest::Client::new(),
        json!({
            "stats": { "opportunities_detected": 42, "trades_filled": 7 },
            "fleet": { "online_workers_count": 3 }
        }),
    )
}

#[tokio::test]
async fn test_readonly_desk_api_enforces_bearer_sessions_and_unmounts_admin_routes() {
    let state = make_test_state();
    let app = build_desk_router(state.clone());

    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/desk/state")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 明细汇总需要登录，只读服务拒绝写请求。
    for (method, status) in [("GET", StatusCode::UNAUTHORIZED), ("POST", StatusCode::METHOD_NOT_ALLOWED)] {
        let req = Request::builder()
            .method(method)
            .uri("/api/desk/strategy-records")
            .body(Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(req).await.unwrap().status(), status);
    }

    for path in [
        "/api/admin/strategy-records",
        "/api/admin/accounts",
        "/api/admin/users",
        "/api/control/pause",
    ] {
        let res = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    let now = Utc::now().timestamp_millis();
    let tok = "desk-sess-unit-test";
    state.store_session(
        tok,
        DeskSession {
            session_id: "dsid-test".to_string(),
            token: tok.to_string(),
            token_hmac_sha256: String::new(),
            username: "auditor".to_string(),
            display_name: "Audit Viewer".to_string(),
            role: UserRole::Viewer,
            portal: "desk".to_string(),
            created_at_ms: now,
            expires_at_ms: now + 60_000,
        },
    );
    assert!(!state.sessions.contains_key(tok));

    let ok_state = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/desk/state")
                .header("authorization", format!("Bearer {}", tok))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_state.status(), StatusCode::OK);
    let bytes = to_bytes(ok_state.into_body(), 16384).await.unwrap();
    let val: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(val["fleet"]["online_workers_count"], 3);
}

#[tokio::test]
async fn test_desk_realtime_revocation_evicts_sessions_and_stale_upstream_fails_closed() {
    use std::time::Duration;

    let now = Utc::now().timestamp_millis();
    let http_client = reqwest::Client::builder()
        .timeout(Duration::from_millis(80))
        .build()
        .unwrap();
    let state = DeskAppState::new(
        "http://127.0.0.1:9".to_string(),
        "cluster-v2-test-secret".to_string(),
        http_client,
        json!({ "fleet": { "online_workers_count": 2 } }),
    );
    let app = build_desk_router(state.clone());

    let tok = "desk-sess-fastpath-test";
    state.store_session(
        tok,
        DeskSession {
            session_id: "dsid-fast".to_string(),
            token: tok.to_string(),
            token_hmac_sha256: String::new(),
            username: "auditor".to_string(),
            display_name: "Audit Viewer".to_string(),
            role: UserRole::Viewer,
            portal: "desk".to_string(),
            created_at_ms: now,
            expires_at_ms: now + 60_000,
        },
    );

    // 1. 常驻推送流在保活新鲜度窗口内时，0ms 本地校验直接通过（无需每请求回源 HTTP）
    state.mark_upstream_stream_healthy(now);
    let fast_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/desk/state")
                .header("authorization", format!("Bearer {tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fast_ok.status(), StatusCode::OK);

    // 2. 当常驻推送流断连失活且上游控制面不可达时，必须严格 Fail-Closed (503 Service Unavailable)，严禁 Fail-Open 放行
    state.mark_upstream_stream_healthy(now - 30_000);
    let fail_closed = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/desk/state")
                .header("authorization", format!("Bearer {tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail_closed.status(), StatusCode::SERVICE_UNAVAILABLE);

    // 3. 收到管控面实时 UserRevoked 帧后毫秒级驱逐会话并封禁用户，后续请求立即返回 401 Unauthorized
    state.mark_upstream_stream_healthy(Utc::now().timestamp_millis());
    state.mark_user_revoked("auditor", true, Utc::now().timestamp_millis());
    let revoked_res = app
        .oneshot(
            Request::builder()
                .uri("/api/desk/state")
                .header("authorization", format!("Bearer {tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(revoked_res.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn test_desk_topology_scrubbing_cookie_auth_ws_views_and_revocation_signal() {
    use arb_desk_api::models::DeskRevocationSignal;
    use arb_desk_api::ws_scope::{parse_ws_subscribe_view, view_data_keys};

    let state = DeskAppState::new(
        String::new(),
        "test-secret-12345678".to_string(),
        reqwest::Client::new(),
        json!({
            "fleet": {
                "online_workers_count": 2,
                "admin_api_origin": "http://10.0.1.5:8080",
                "desk_api_origin": "http://172.16.0.9:8081",
                "nodes": [
                    {
                        "node_id": "worker-sg-01",
                        "hostname": "10.0.2.44",
                        "listen_addr": "10.0.2.44:9091",
                        "region": "ap-southeast-1"
                    },
                    {
                        "node_id": "worker-tyo-01",
                        "hostname": "arb-tyo-prod-01",
                        "listen_addr": "192.168.1.12:9091",
                        "region": "ap-northeast-1"
                    }
                ]
            }
        }),
    );

    // 1. Internal worker `listen_addr`, private IP hostnames, and internal origins MUST be scrubbed
    let snap = state.latest_snapshot.read().clone();
    assert_eq!(snap["fleet"]["admin_api_origin"], "");
    assert_eq!(snap["fleet"]["desk_api_origin"], "");
    assert_eq!(snap["fleet"]["nodes"][0]["listen_addr"], "cluster-internal");
    assert_eq!(snap["fleet"]["nodes"][0]["hostname"], "worker-sg-01");
    assert_eq!(snap["fleet"]["nodes"][1]["listen_addr"], "cluster-internal");
    assert_eq!(snap["fleet"]["nodes"][1]["hostname"], "arb-tyo-prod-01");

    // 2. WsScope strictly accepts canonical `op: "subscribe"` and rejects legacy `subscribe_view`
    assert_eq!(
        parse_ws_subscribe_view(r#"{"op":"subscribe","view":"desk-overview"}"#).as_deref(),
        Some("desk-overview")
    );
    assert!(
        parse_ws_subscribe_view(r#"{"type":"subscribe_view","view":"desk-fleet"}"#).is_none()
    );
    for key in [
        "desk-overview",
        "desk-live-monitor",
        "desk-exchange-ledger",
        "desk-fleet",
        "desk-quant",
        "desk-ws",
    ] {
        assert!(!view_data_keys(key).is_empty());
    }

    // 3. HttpOnly session cookie fallback authenticates without Authorization header & logout broadcasts revocation
    let mut rev_rx = state.subscribe_revocations();
    let now = Utc::now().timestamp_millis();
    let tok = "desk-sess-cookie-test";
    state.store_session(
        tok,
        DeskSession {
            session_id: "dsid-cookie-1".to_string(),
            token: tok.to_string(),
            token_hmac_sha256: String::new(),
            username: "auditor".to_string(),
            display_name: "Audit Viewer".to_string(),
            role: UserRole::Viewer,
            portal: "desk".to_string(),
            created_at_ms: now,
            expires_at_ms: now + 60_000,
        },
    );
    let app = build_desk_router(state.clone());
    let cookie_state = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/desk/state")
                .header("cookie", format!("arb_desk_session={tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cookie_state.status(), StatusCode::OK);

    let logout_res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/desk/auth/logout")
                .header("cookie", format!("arb_desk_session={tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(logout_res.status(), StatusCode::OK);
    let clear_cookie = logout_res
        .headers()
        .get("set-cookie")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    assert!(clear_cookie.contains("Max-Age=0") && clear_cookie.contains("HttpOnly"));
    assert!(matches!(
        rev_rx.try_recv().unwrap(),
        DeskRevocationSignal::SessionId(ref sid) if sid == "dsid-cookie-1"
    ));

    state.mark_user_revoked("auditor", true, now + 10);
    assert!(matches!(
        rev_rx.try_recv().unwrap(),
        DeskRevocationSignal::Username(ref u) if u == "auditor"
    ));
}

#[tokio::test]
async fn test_desk_strategy_records_limit_200_rcu_cache_and_totp_2fa_passthrough() {
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let records_hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&records_hits);

    let mock_cp = Router::new()
        .route(
            "/api/v1/cluster/internal/desk-strategy-records",
            get(move || {
                let hits = Arc::clone(&hits_clone);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    let oversized: Vec<Value> =
                        (0..320).map(|i| json!({ "seq": i })).collect();
                    Json(json!({
                        "ok": true,
                        "executions": oversized,
                        "orders": oversized,
                    }))
                }
            }),
        )
        .route(
            "/api/v1/cluster/internal/auth-verify",
            post(|| async {
                Json(json!({
                    "ok": true,
                    "totp_required": true,
                    "totp_setup_required": false,
                    "totp_verify_required": true,
                    "challenge_token": "desk-totp-chal-999",
                    "username": "admin"
                }))
            }),
        )
        .route(
            "/api/v1/cluster/internal/desk-totp-verify",
            post(|| async {
                Json(json!({
                    "ok": true,
                    "user": {
                        "username": "admin",
                        "display_name": "Super Admin",
                        "role": "super_admin",
                        "enabled": true,
                        "created_at_ms": 1700000000000i64,
                        "last_login_ms": 1700000001000i64
                    }
                }))
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_cp).await;
    });

    let now = Utc::now().timestamp_millis();
    let state = DeskAppState::new(
        format!("http://{addr}"),
        "cluster-v2-strong-desk-secret-2026".to_string(),
        reqwest::Client::builder().no_proxy().build().unwrap(),
        json!({
            "exchange_ledger": { "last_synced_at_ms": now }
        }),
    );
    state.mark_upstream_stream_healthy(now);
    let app = build_desk_router(state.clone());

    // 1. Privileged Desk login returns TOTP challenge WITHOUT issuing premature session cookie
    let login_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/desk/auth/login")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"username": "admin", "password": "StrongPassword#2026"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login_res.status(), StatusCode::OK);
    assert!(login_res.headers().get("set-cookie").is_none());
    let login_json: Value =
        serde_json::from_slice(&to_bytes(login_res.into_body(), 16384).await.unwrap()).unwrap();
    assert_eq!(login_json["totp_required"], true);
    assert_eq!(login_json["challenge_token"], "desk-totp-chal-999");

    // 2. Completing `/api/desk/auth/totp/verify` issues Desk session + HttpOnly; SameSite=Strict cookie
    let verify_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/desk/auth/totp/verify")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"challenge_token": "desk-totp-chal-999", "totp_code": "123456"})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(verify_res.status(), StatusCode::OK);
    let set_cookie = verify_res
        .headers()
        .get("set-cookie")
        .and_then(|v| v.to_str().ok())
        .unwrap()
        .to_string();
    assert!(
        set_cookie.contains("arb_desk_session=")
            && set_cookie.contains("HttpOnly")
            && set_cookie.contains("SameSite=Strict")
    );
    let verify_json: Value =
        serde_json::from_slice(&to_bytes(verify_res.into_body(), 16384).await.unwrap()).unwrap();
    let sess_tok = verify_json["session"]["token"].as_str().unwrap().to_string();

    // 3. `/api/desk/strategy-records?limit=999999` clamps arrays to <= 200 and serves 2nd call from 1.5s RCU cache
    for _ in 0..2 {
        let rec_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/desk/strategy-records?limit=999999")
                    .header("authorization", format!("Bearer {sess_tok}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rec_res.status(), StatusCode::OK);
        let rec_json: Value =
            serde_json::from_slice(&to_bytes(rec_res.into_body(), 256 * 1024).await.unwrap())
                .unwrap();
        assert_eq!(rec_json["executions"].as_array().unwrap().len(), 200);
        assert_eq!(rec_json["orders"].as_array().unwrap().len(), 200);
    }
    assert_eq!(
        records_hits.load(Ordering::SeqCst),
        1,
        "Second request within 1.5s TTL must hit Desk RCU cache without re-cloning upstream"
    );

    server_handle.abort();
}

#[tokio::test]
async fn test_desk_bounded_sessions_tickets_wire_v3_monotonic_and_3s_ws_watermarks() {
    use arb_desk_api::models::{MAX_DESK_ACTIVE_SESSIONS, MAX_DESK_ACTIVE_TICKETS};
    use arb_desk_api::sync::decode_desk_stream_frame_verified;
    use arb_desk_api::ws_scope::{
        WsScopedCursor, DESK_BROWSER_WS_HEARTBEAT_INTERVAL_SECS, DESK_BROWSER_WS_SEND_TIMEOUT_SECS,
    };
    use arb_types::{encode_wire_v3_typed, DeskControlStreamFrame};

    assert_eq!(DESK_BROWSER_WS_HEARTBEAT_INTERVAL_SECS, 3);
    assert_eq!(DESK_BROWSER_WS_SEND_TIMEOUT_SECS, 5);

    let state = make_test_state();
    let now = Utc::now().timestamp_millis();

    // 1. DeskSession 直接序列化严禁暴露明文 token
    let raw_sess = DeskSession {
        session_id: "dsid-sec".to_string(),
        token: "desk-sess-top-secret-raw".to_string(),
        token_hmac_sha256: "dhmac:1234".to_string(),
        username: "auditor".to_string(),
        display_name: "Auditor".to_string(),
        role: UserRole::Viewer,
        portal: "desk".to_string(),
        created_at_ms: now,
        expires_at_ms: now + 60_000,
    };
    let serialized = serde_json::to_string(&raw_sess).unwrap();
    assert!(!serialized.contains("desk-sess-top-secret-raw"));
    assert!(!serialized.contains("\"token\""));

    // 2. 过期票据与 24h 过期会话清理 + 容量硬上限防内存耗尽
    for idx in 0..(MAX_DESK_ACTIVE_TICKETS + 32) {
        let exp = if idx < 16 { now - 1_000 } else { now + 30_000 + (idx as i64) };
        state.store_ticket(
            &format!("desk-tkt-flood-{idx}"),
            DeskSession {
                session_id: format!("tkt-{idx}"),
                token: String::new(),
                token_hmac_sha256: String::new(),
                username: "auditor".to_string(),
                display_name: "Auditor".to_string(),
                role: UserRole::Viewer,
                portal: "desk".to_string(),
                created_at_ms: now,
                expires_at_ms: exp,
            },
        );
    }
    assert!(state.tickets.len() <= MAX_DESK_ACTIVE_TICKETS);

    for idx in 0..(MAX_DESK_ACTIVE_SESSIONS + 16) {
        let exp = if idx < 8 { now - 86_400_000 } else { now + 86_400_000 + (idx as i64) };
        state.store_session(
            &format!("desk-sess-flood-{idx}"),
            DeskSession {
                session_id: format!("sid-{idx}"),
                token: String::new(),
                token_hmac_sha256: String::new(),
                username: "auditor".to_string(),
                display_name: "Auditor".to_string(),
                role: UserRole::Viewer,
                portal: "desk".to_string(),
                created_at_ms: now,
                expires_at_ms: exp,
            },
        );
    }
    assert!(state.sessions.len() <= MAX_DESK_ACTIVE_SESSIONS);

    state.store_ticket(
        "desk-tkt-expired-1",
        DeskSession {
            session_id: "tkt-exp".to_string(),
            token: String::new(),
            token_hmac_sha256: String::new(),
            username: "auditor".to_string(),
            display_name: "Auditor".to_string(),
            role: UserRole::Viewer,
            portal: "desk".to_string(),
            created_at_ms: now - 40_000,
            expires_at_ms: now - 10_000,
        },
    );
    let (_, evicted_tkts) = state.prune_expired_sessions_and_tickets(now);
    assert!(evicted_tkts >= 1);
    assert!(state.redeem_ticket("desk-tkt-expired-1").is_none());

    // 3. Wire v3 接收器必须拒绝明文 JSON 字节流、CRC 篡改帧与非单调重放 seq_id
    let mut last_seq = 0u64;
    let hb_frame = DeskControlStreamFrame::KeepAlive {
        server_time_ms: now,
        revoked_session_epoch: 2,
    };
    let plaintext_json = serde_json::to_vec(&hb_frame).unwrap();
    assert!(decode_desk_stream_frame_verified(&plaintext_json, &mut last_seq).is_none());

    let valid_v3 = encode_wire_v3_typed(&hb_frame, 5, 0, now).unwrap();
    assert!(decode_desk_stream_frame_verified(&valid_v3, &mut last_seq).is_some());
    assert_eq!(last_seq, 5);
    // 相同或更小的 seq_id 重放必须被拦截
    assert!(decode_desk_stream_frame_verified(&valid_v3, &mut last_seq).is_none());
    let old_v3 = encode_wire_v3_typed(&hb_frame, 4, 0, now).unwrap();
    assert!(decode_desk_stream_frame_verified(&old_v3, &mut last_seq).is_none());

    // 4. 浏览器侧每帧（首帧、局部视图帧、3s 保活心跳帧）均必须携带 boot_epoch_id / snapshot_seq / generated_at_ms
    let mut cursor = WsScopedCursor::new(Some("desk-overview".to_string()));
    let cached = state.rcu_broadcaster.latest_cached_json();
    let first_frame: Value =
        serde_json::from_str(&cursor.build_immediate_frame(&cached).unwrap()).unwrap();
    assert!(first_frame["boot_epoch_id"].as_str().is_some_and(|s| !s.is_empty()));
    assert!(first_frame["snapshot_seq"].as_u64().is_some());
    assert!(first_frame["generated_at_ms"].as_i64().is_some_and(|ts| ts > 0));

    let (epoch, seq, gen_ms) = state.current_watermark(now);
    let hb_json: Value =
        serde_json::from_str(&cursor.build_heartbeat_frame(&epoch, seq, gen_ms)).unwrap();
    assert_eq!(hb_json["_heartbeat"], true);
    assert_eq!(hb_json["boot_epoch_id"], epoch);
    assert_eq!(hb_json["snapshot_seq"], seq);
    assert_eq!(hb_json["generated_at_ms"], gen_ms);
}
