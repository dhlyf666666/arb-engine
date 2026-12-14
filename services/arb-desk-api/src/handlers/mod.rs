//! 物理隔离只读观测台网关（`arb-desk-api`）HTTP 路由组装、跨域白名单与安全响应头中间件。

mod auth_handlers;
mod telemetry_handlers;

use auth_handlers::*;
use telemetry_handlers::*;

use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chrono::Utc;
use rand::rngs::OsRng;
use rand::RngCore;
use serde_json::{json, Value};
use tower_http::cors::CorsLayer;
use uuid::Uuid;

use crate::auth::{extract_bearer_token, verify_desk_session};
use crate::config::{
    attach_desk_v2_get_headers, build_desk_v2_json_post, is_live_execution_env,
    DESK_SESSION_TTL_MS, DESK_WS_TICKET_TTL_MS,
};
use crate::models::{
    DeskAppState, DeskLoginPayload, DeskRevocationSignal, DeskSession, DeskTotpVerifyPayload,
    RbacUserPublic, StrategyRecordsCacheEntry, WsTokenQuery,
};

/// 根据环境变量 `ARB_ALLOWED_ORIGINS` 构建观测端跨域白名单策略。
fn build_desk_cors_layer() -> CorsLayer {
    use axum::http::{HeaderValue, Method};
    use tower_http::cors::AllowOrigin;

    if let Ok(raw) = std::env::var("ARB_ALLOWED_ORIGINS") {
        let origins: Vec<HeaderValue> = raw
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "*")
            .filter_map(|s| HeaderValue::from_str(s).ok())
            .collect();
        if !origins.is_empty() {
            return CorsLayer::new()
                .allow_origin(AllowOrigin::list(origins))
                .allow_credentials(true)
                .allow_methods([Method::GET, Method::POST, Method::DELETE, Method::OPTIONS])
                .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE, header::ACCEPT]);
        }
    }
    CorsLayer::permissive()
}

/// 清洗非可信直连对端伪造的 `X-Forwarded-For` / `X-Real-IP` 头，并统一附加观测台安全响应头。
async fn desk_security_headers_middleware(
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    req.headers_mut().remove("x-arb-verified-client-ip");

    let trust_env = std::env::var("ARB_TRUST_PROXY_HEADERS").ok();
    let trust_env_true = trust_env
        .as_deref()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let trust_env_false = trust_env
        .as_deref()
        .is_some_and(|v| v == "0" || v.eq_ignore_ascii_case("false"));

    if let Some(ci) = req
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .copied()
    {
        let peer_ip = ci.0.ip();
        if !(peer_ip.is_loopback() || trust_env_true) || trust_env_false {
            req.headers_mut().remove("x-forwarded-for");
            req.headers_mut().remove("x-real-ip");
            if let Ok(hv) = axum::http::HeaderValue::from_str(&peer_ip.to_string()) {
                req.headers_mut().insert("x-arb-verified-client-ip", hv);
            }
        } else if !req.headers().contains_key("x-forwarded-for")
            && !req.headers().contains_key("x-real-ip")
        {
            if let Ok(hv) = axum::http::HeaderValue::from_str(&peer_ip.to_string()) {
                req.headers_mut().insert("x-arb-verified-client-ip", hv);
            }
        }
    } else if trust_env_false {
        req.headers_mut().remove("x-forwarded-for");
        req.headers_mut().remove("x-real-ip");
    }

    let mut res = next.run(req).await;
    let headers = res.headers_mut();
    headers.insert(
        "x-content-type-options",
        axum::http::HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        "x-frame-options",
        axum::http::HeaderValue::from_static("DENY"),
    );
    headers.insert(
        "referrer-policy",
        axum::http::HeaderValue::from_static("no-referrer"),
    );
    res
}

pub fn build_desk_router(state: DeskAppState) -> Router {
    Router::new()
        .route("/", get(desk_discovery))
        .route("/ws", get(desk_ws_handler))
        .route("/metrics", get(desk_metrics))
        .route("/api/health", get(desk_health))
        .route("/api/desk/auth/login", post(desk_login))
        .route("/api/desk/auth/totp/verify", post(desk_totp_verify))
        .route(
            "/api/desk/auth/passkey/login/options",
            post(desk_passkey_login_options),
        )
        .route(
            "/api/desk/auth/passkey/login/verify",
            post(desk_passkey_login_verify),
        )
        .route("/api/desk/auth/passkey/list", get(desk_passkey_list))
        .route(
            "/api/desk/auth/passkey/register/options",
            post(desk_passkey_register_options),
        )
        .route(
            "/api/desk/auth/passkey/register/verify",
            post(desk_passkey_register_verify),
        )
        .route(
            "/api/desk/auth/passkey/:credential_id",
            delete(desk_passkey_delete),
        )
        .route("/api/desk/auth/me", get(desk_auth_me))
        .route("/api/desk/auth/logout", post(desk_logout))
        .route("/api/desk/auth/ws-ticket", post(desk_issue_ws_ticket))
        .route("/api/desk/state", get(desk_state))
        .route("/api/desk/strategy-records", get(desk_strategy_records))
        .route("/api/desk/exchange-ledger", get(desk_exchange_ledger))
        .route("/api/desk/fleet", get(desk_fleet))
        .route("/api/desk/export/executions.csv", get(desk_export_csv))
        .layer(axum::middleware::from_fn(desk_security_headers_middleware))
        .layer(build_desk_cors_layer())
        .with_state(state)
}

async fn desk_discovery(State(state): State<DeskAppState>) -> impl IntoResponse {
    let online = state
        .latest_snapshot
        .read()
        .get("fleet")
        .and_then(|f| f.get("online_workers_count"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    Json(json!({
        "service": "arb-desk-api",
        "repository": "arb-engine",
        "version": env!("CARGO_PKG_VERSION"),
        "standalone_process": true,
        "read_only": true,
        "auth_required": true,
        "online_workers": online,
    }))
}

async fn desk_health(State(state): State<DeskAppState>) -> impl IntoResponse {
    let now_ms = Utc::now().timestamp_millis();
    let online = state
        .latest_snapshot
        .read()
        .get("fleet")
        .and_then(|f| f.get("online_workers_count"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let last_snap = state
        .last_snapshot_ok_ms
        .load(std::sync::atomic::Ordering::Relaxed);
    let snapshot_fresh = state.is_snapshot_fresh(now_ms);
    let stream_fresh = state.is_upstream_stream_fresh(now_ms);
    let status = if state.upstream_base.is_empty() || snapshot_fresh {
        "ok"
    } else {
        "degraded_stale_snapshot"
    };
    Json(json!({
        "status": status,
        "service": "arb-desk-api",
        "version": env!("CARGO_PKG_VERSION"),
        "read_only": true,
        "online_workers": online,
        "stream_fresh": stream_fresh,
        "snapshot_fresh": snapshot_fresh,
        "last_snapshot_ok_ms": last_snap,
    }))
}
