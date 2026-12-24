use axum::http::{header, HeaderMap, StatusCode};
use axum::Json;
use chrono::Utc;
use serde_json::{json, Value};

use crate::config::attach_desk_v2_get_headers;
use crate::models::{DeskAppState, DeskSession};

fn extract_cookie_token(headers: &HeaderMap, cookie_name: &str) -> Option<String> {
    for val in headers.get_all(header::COOKIE) {
        let Ok(raw) = val.to_str() else {
            continue;
        };
        for pair in raw.split(';') {
            let Some((k, v)) = pair.trim().split_once('=') else {
                continue;
            };
            if k.trim() == cookie_name {
                let tok = v.trim();
                if !tok.is_empty() {
                    return Some(tok.to_string());
                }
            }
        }
    }
    None
}

pub fn extract_bearer_token(headers: &HeaderMap) -> Option<String> {
    if let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(tok) = auth.strip_prefix("Bearer ") {
            let trimmed = tok.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    extract_cookie_token(headers, "arb_desk_session")
}

pub async fn verify_desk_session(
    token_opt: Option<&str>,
    state: &DeskAppState,
) -> Result<DeskSession, (StatusCode, Json<Value>)> {
    let Some(tok) = token_opt.map(str::trim).filter(|s| !s.is_empty()) else {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "ok": false,
                "auth_required": true,
                "error": "Unauthorized: valid Observation Desk session required"
            })),
        ));
    };

    let now = Utc::now().timestamp_millis();
    let is_ticket = tok.starts_with("desk-tkt-");
    let hmac_key = if is_ticket {
        state.hash_ticket_key(tok)
    } else {
        state.hash_token_key(tok)
    };
    let sess_opt = if is_ticket {
        state.redeem_ticket(tok)
    } else {
        state.sessions.get(&hmac_key).map(|e| e.value().clone())
    };
    let Some(sess) = sess_opt else {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "ok": false,
                "auth_required": true,
                "error": "Unauthorized: session expired or signed out"
            })),
        ));
    };

    if sess.expires_at_ms <= now {
        state.sessions.remove(&hmac_key);
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "ok": false,
                "auth_required": true,
                "error": "Unauthorized: session expired"
            })),
        ));
    }

    if state.is_user_disabled(&sess.username) {
        state.evict_user_sessions(&sess.username);
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "ok": false,
                "auth_required": true,
                "error": "Account has been disabled or revoked by administrator"
            })),
        ));
    }

    if !state.upstream_base.is_empty() && !state.is_upstream_stream_fresh(now) {
        revalidate_user_against_upstream(state, &sess, &hmac_key, now).await?;
    }

    Ok(sess)
}

/// 当常驻推送流断连或超过保活窗口时，回源执行 v2 签名状态核验；若上游失联或异常则严格 Fail-Closed（503）拒绝放行。
async fn revalidate_user_against_upstream(
    state: &DeskAppState,
    sess: &DeskSession,
    hmac_key: &str,
    now_ms: i64,
) -> Result<(), (StatusCode, Json<Value>)> {
    let path = format!("/api/v1/cluster/internal/user-status/{}", sess.username);
    let check_url = format!("{}{}", state.upstream_base, path);
    let req = attach_desk_v2_get_headers(
        state.http_client.get(&check_url),
        &state.cluster_secret,
        &path,
    )
    .map_err(|_| fail_closed_directory_unavailable())?;

    let resp = req
        .send()
        .await
        .map_err(|_| fail_closed_directory_unavailable())?;

    if resp.status().is_success() {
        let body = resp
            .json::<Value>()
            .await
            .map_err(|_| fail_closed_directory_unavailable())?;
        if body["user"]["enabled"].as_bool() == Some(true) {
            return Ok(());
        }
        state.sessions.remove(hmac_key);
        state.mark_user_revoked(&sess.username, true, now_ms);
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "ok": false,
                "auth_required": true,
                "error": "Account has been disabled by administrator"
            })),
        ));
    }

    if resp.status() == StatusCode::NOT_FOUND {
        state.sessions.remove(hmac_key);
        state.mark_user_revoked(&sess.username, true, now_ms);
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "ok": false,
                "auth_required": true,
                "error": "Account no longer exists"
            })),
        ));
    }

    Err(fail_closed_directory_unavailable())
}

fn fail_closed_directory_unavailable() -> (StatusCode, Json<Value>) {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({
            "ok": false,
            "auth_required": false,
            "error": "Control-plane user directory unreachable; failing closed until stream recovers"
        })),
    )
}
