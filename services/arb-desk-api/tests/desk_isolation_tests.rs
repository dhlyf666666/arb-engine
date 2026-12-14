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
        reqwest::Client::new(),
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
