//! 观测台只读会话登录、WebAuthn Passkey 内部 v2 代理转发、在线状态核验与一次性 WebSocket 票据签发处理器。

use super::*;

/// 提取已经过可信代理核验的客户端 IP 作用域字符串，透传至控制面用于登录防爆破与 Passkey/2FA 挑战绑定。
fn extract_desk_client_scope(headers: &HeaderMap) -> String {
    if let Some(verified) = headers
        .get("x-arb-verified-client-ip")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return verified.to_string();
    }
    if let Some(real_ip) = headers
        .get("x-real-ip")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return real_ip.to_string();
    }
    if let Some(xff) = headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return xff.to_string();
    }
    "desk-client".to_string()
}

/// 解析并强校验 WebAuthn `rp_id`：以 HTTP `Origin` 头（或 `ARB_DESK_RP_ID` 环境变量）为权威来源，禁止客户端请求体伪造跨域管理台 `rp_id`。
fn resolve_desk_rp_id(headers: &HeaderMap, req_rp_id: Option<&str>) -> Result<String, axum::response::Response> {
    if let Ok(enforced) = std::env::var("ARB_DESK_RP_ID") {
        let enforced = enforced.trim().to_lowercase();
        if !enforced.is_empty() {
            if let Some(rp) = req_rp_id.map(str::trim).filter(|s| !s.is_empty()) {
                let rp_low = rp.to_lowercase();
                if rp_low != enforced && !enforced.ends_with(&format!(".{rp_low}")) {
                    return Err((
                        StatusCode::FORBIDDEN,
                        Json(json!({ "ok": false, "error": "Passkey rp_id mismatch against enforced Desk RP ID" })),
                    )
                        .into_response());
                }
            }
            return Ok(enforced);
        }
    }
    let origin_host = headers
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .and_then(|o| o.strip_prefix("https://").or_else(|| o.strip_prefix("http://")))
        .and_then(|rest| rest.split('/').next())
        .and_then(|host_port| host_port.split(':').next())
        .map(|h| h.trim().to_lowercase())
        .filter(|h| !h.is_empty());

    if let Some(oh) = origin_host {
        if let Some(rp) = req_rp_id.map(str::trim).filter(|s| !s.is_empty()) {
            let rp_low = rp.to_lowercase();
            if rp_low == oh || (oh.ends_with(&format!(".{rp_low}")) && rp_low.contains('.')) {
                return Ok(rp_low);
            }
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "Passkey rp_id does not match request Origin host" })),
            )
                .into_response());
        }
        return Ok(oh);
    }
    Ok("localhost".to_string())
}

fn build_desk_session_cookie(token: &str, max_age_secs: u64) -> String {
    let secure_attr = if is_live_execution_env() {
        "; Secure"
    } else {
        ""
    };
    format!(
        "arb_desk_session={}; Path=/; HttpOnly; SameSite=Strict; Max-Age={}{}",
        token, max_age_secs, secure_attr
    )
}

/// 为通过身份认证的观测端账号签发只读会话响应并附加 `HttpOnly; SameSite=Strict` 会话 Cookie。
fn issue_desk_session_response(
    state: &DeskAppState,
    user: RbacUserPublic,
) -> axum::response::Response {
    let now = Utc::now().timestamp_millis();
    let mut rnd = [0u8; 24];
    if OsRng.try_fill_bytes(&mut rnd).is_err() {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": "OS CSPRNG unavailable" })),
        )
            .into_response();
    }
    let token = format!("desk-sess-{}-{}", Uuid::new_v4(), hex::encode(rnd));
    state.mark_user_restored(&user.username);
    let sess = DeskSession {
        session_id: format!("dsid-{}", &Uuid::new_v4().to_string()[..12]),
        token: token.clone(),
        token_hmac_sha256: state.hash_token_key(&token),
        username: user.username,
        display_name: user.display_name,
        role: user.role,
        portal: "desk".to_string(),
        created_at_ms: now,
        expires_at_ms: now + DESK_SESSION_TTL_MS,
    };
    let client_session_payload = sess.to_client_issue_payload();
    state.store_session(&token, sess);
    let cookie_header = build_desk_session_cookie(&token, 86_400);

    let mut res = (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "totp_required": false,
            "session": client_session_payload,
            "permissions": {
                "read_only": true,
                "can_access_desk": true,
                "can_mutate_anything": false
            }
        })),
    )
        .into_response();
    if let Ok(hv) = axum::http::HeaderValue::from_str(&cookie_header) {
        res.headers_mut().insert(header::SET_COOKIE, hv);
    }
    res
}

/// 将观测端认证或 Passkey 请求经由集群 v2 零明文密钥签名通道转发至主控节点 `arb-admin-api`。
async fn forward_internal_passkey_rpc(
    state: &DeskAppState,
    internal_path: &str,
    payload: Value,
) -> Result<(StatusCode, Value), axum::response::Response> {
    let url = format!("{}{}", state.upstream_base, internal_path);
    let req = build_desk_v2_json_post(
        &state.http_client,
        &url,
        &state.cluster_secret,
        internal_path,
        &payload,
    )
    .map_err(|err| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response()
    })?;
    match req.send().await {
        Ok(resp) => {
            let code =
                StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let body = resp
                .json::<Value>()
                .await
                .unwrap_or_else(|_| json!({ "ok": false, "error": "Malformed upstream response" }));
            Ok((code, body))
        }
        Err(err) => Err((
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "ok": false,
                "error": format!("Cluster auth directory unreachable: {}", err)
            })),
        )
            .into_response()),
    }
}

pub(super) async fn desk_login(
    headers: HeaderMap,
    State(state): State<DeskAppState>,
    Json(req): Json<DeskLoginPayload>,
) -> impl IntoResponse {
    let client_scope = extract_desk_client_scope(&headers);
    match forward_internal_passkey_rpc(
        &state,
        "/api/v1/cluster/internal/auth-verify",
        json!({
            "username": req.username,
            "password": req.password,
            "totp_code": req.totp_code,
            "client_scope": client_scope,
        }),
    )
    .await
    {
        Ok((code, body)) if code.is_success() => {
            if body.get("totp_required").and_then(Value::as_bool) == Some(true) {
                return (StatusCode::OK, Json(body)).into_response();
            }
            let Ok(user) = serde_json::from_value::<RbacUserPublic>(body["user"].clone()) else {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({ "ok": false, "error": "Invalid user profile payload" })),
                )
                    .into_response();
            };
            issue_desk_session_response(&state, user)
        }
        Ok((code, body)) => (code, Json(body)).into_response(),
        Err(resp) => resp,
    }
}

/// 观测端特权角色 Google Authenticator 二步认证校验接口（首次绑定或动态口令验证通过后签发只读观测会话）。
pub(super) async fn desk_totp_verify(
    headers: HeaderMap,
    State(state): State<DeskAppState>,
    Json(req): Json<DeskTotpVerifyPayload>,
) -> impl IntoResponse {
    let client_scope = extract_desk_client_scope(&headers);
    match forward_internal_passkey_rpc(
        &state,
        "/api/v1/cluster/internal/desk-totp-verify",
        json!({
            "challenge_token": req.challenge_token,
            "totp_code": req.totp_code,
            "client_scope": client_scope,
        }),
    )
    .await
    {
        Ok((code, body)) if code.is_success() => {
            let Ok(user) = serde_json::from_value::<RbacUserPublic>(body["user"].clone()) else {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({ "ok": false, "error": "Invalid user profile payload" })),
                )
                    .into_response();
            };
            issue_desk_session_response(&state, user)
        }
        Ok((code, body)) => (code, Json(body)).into_response(),
        Err(resp) => resp,
    }
}

/// 观测端 Passkey 登录第一步：向主控节点申请一次性登录挑战。
pub(super) async fn desk_passkey_login_options(
    headers: HeaderMap,
    State(state): State<DeskAppState>,
    Json(req): Json<Value>,
) -> impl IntoResponse {
    let rp_id = match resolve_desk_rp_id(&headers, req.get("rp_id").and_then(Value::as_str)) {
        Ok(rp) => rp,
        Err(resp) => return resp,
    };
    let client_scope = extract_desk_client_scope(&headers);
    let payload = json!({
        "username": req.get("username").and_then(Value::as_str),
        "rp_id": rp_id,
        "client_scope": client_scope,
    });
    match forward_internal_passkey_rpc(
        &state,
        "/api/v1/cluster/internal/passkey/login/options",
        payload,
    )
    .await
    {
        Ok((code, body)) => (code, Json(body)).into_response(),
        Err(resp) => resp,
    }
}

/// 观测端 Passkey 登录第二步：向主控节点验签断言，验签通过后签发只读观测会话。
pub(super) async fn desk_passkey_login_verify(
    headers: HeaderMap,
    State(state): State<DeskAppState>,
    Json(mut req): Json<Value>,
) -> impl IntoResponse {
    let client_scope = extract_desk_client_scope(&headers);
    if let Some(obj) = req.as_object_mut() {
        obj.insert("client_scope".to_string(), json!(client_scope));
    }
    match forward_internal_passkey_rpc(
        &state,
        "/api/v1/cluster/internal/passkey/login/verify",
        req,
    )
    .await
    {
        Ok((code, body)) if code.is_success() => {
            if body.get("totp_required").and_then(Value::as_bool) == Some(true) {
                return (StatusCode::OK, Json(body)).into_response();
            }
            let Ok(user) = serde_json::from_value::<RbacUserPublic>(body["user"].clone()) else {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({ "ok": false, "error": "Invalid user profile payload" })),
                )
                    .into_response();
            };
            issue_desk_session_response(&state, user)
        }
        Ok((code, body)) => (code, Json(body)).into_response(),
        Err(resp) => resp,
    }
}

/// 查询当前已登录观测账号的 Passkey 设备列表。
pub(super) async fn desk_passkey_list(
    headers: HeaderMap,
    State(state): State<DeskAppState>,
) -> impl IntoResponse {
    let tok = extract_bearer_token(&headers);
    let sess = match verify_desk_session(tok.as_deref(), &state).await {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match forward_internal_passkey_rpc(
        &state,
        "/api/v1/cluster/internal/passkey/list",
        json!({ "username": sess.username }),
    )
    .await
    {
        Ok((code, body)) => (code, Json(body)).into_response(),
        Err(resp) => resp,
    }
}

/// 为当前已登录观测账号申请 Passkey 绑定挑战。
pub(super) async fn desk_passkey_register_options(
    headers: HeaderMap,
    State(state): State<DeskAppState>,
    Json(req): Json<Value>,
) -> impl IntoResponse {
    let tok = extract_bearer_token(&headers);
    let sess = match verify_desk_session(tok.as_deref(), &state).await {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let rp_id = match resolve_desk_rp_id(&headers, req.get("rp_id").and_then(Value::as_str)) {
        Ok(rp) => rp,
        Err(resp) => return resp,
    };
    let client_scope = extract_desk_client_scope(&headers);
    let payload = json!({
        "username": sess.username,
        "display_name": sess.display_name,
        "rp_id": rp_id,
        "client_scope": client_scope,
    });
    match forward_internal_passkey_rpc(
        &state,
        "/api/v1/cluster/internal/passkey/register/options",
        payload,
    )
    .await
    {
        Ok((code, body)) => (code, Json(body)).into_response(),
        Err(resp) => resp,
    }
}

/// 完成当前已登录观测账号的 Passkey 绑定验签与持久化。
pub(super) async fn desk_passkey_register_verify(
    headers: HeaderMap,
    State(state): State<DeskAppState>,
    Json(mut req): Json<Value>,
) -> impl IntoResponse {
    let tok = extract_bearer_token(&headers);
    let sess = match verify_desk_session(tok.as_deref(), &state).await {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let client_scope = extract_desk_client_scope(&headers);
    if let Some(obj) = req.as_object_mut() {
        obj.insert("username".to_string(), json!(sess.username));
        obj.insert("client_scope".to_string(), json!(client_scope));
    }
    match forward_internal_passkey_rpc(
        &state,
        "/api/v1/cluster/internal/passkey/register/verify",
        req,
    )
    .await
    {
        Ok((code, body)) => (code, Json(body)).into_response(),
        Err(resp) => resp,
    }
}

/// 解绑当前已登录观测账号的指定 Passkey 凭据。
pub(super) async fn desk_passkey_delete(
    headers: HeaderMap,
    Path(credential_id): Path<String>,
    State(state): State<DeskAppState>,
) -> impl IntoResponse {
    let tok = extract_bearer_token(&headers);
    let sess = match verify_desk_session(tok.as_deref(), &state).await {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match forward_internal_passkey_rpc(
        &state,
        "/api/v1/cluster/internal/passkey/delete",
        json!({ "username": sess.username, "credential_id": credential_id }),
    )
    .await
    {
        Ok((code, body)) => (code, Json(body)).into_response(),
        Err(resp) => resp,
    }
}

pub(super) async fn desk_auth_me(headers: HeaderMap, State(state): State<DeskAppState>) -> impl IntoResponse {
    let tok = extract_bearer_token(&headers);
    match verify_desk_session(tok.as_deref(), &state).await {
        Ok(sess) => Json(json!({
            "ok": true,
            "auth_required": true,
            "authenticated": true,
            "session_id": sess.session_id,
            "username": sess.username,
            "display_name": sess.display_name,
            "role": sess.role,
            "portal": "desk",
            "read_only": true
        })),
        Err(_) => Json(json!({
            "ok": true,
            "auth_required": true,
            "authenticated": false
        })),
    }
}

pub(super) async fn desk_logout(headers: HeaderMap, State(state): State<DeskAppState>) -> impl IntoResponse {
    if let Some(tok) = extract_bearer_token(&headers) {
        state.remove_session_by_token(&tok);
    }
    let clear_cookie = build_desk_session_cookie("", 0);
    let mut res =
        Json(json!({ "ok": true, "message": "Signed out from Observation Desk" })).into_response();
    if let Ok(hv) = axum::http::HeaderValue::from_str(&clear_cookie) {
        res.headers_mut().insert(header::SET_COOKIE, hv);
    }
    res
}

/// 签发观测端有效期 30 秒、单次核销的 WebSocket / CSV 下载临时票据。
pub(super) async fn desk_issue_ws_ticket(
    headers: HeaderMap,
    State(state): State<DeskAppState>,
) -> impl IntoResponse {
    let tok = extract_bearer_token(&headers);
    let sess = match verify_desk_session(tok.as_deref(), &state).await {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let now = Utc::now().timestamp_millis();
    let mut rnd = [0u8; 16];
    if OsRng.try_fill_bytes(&mut rnd).is_err() {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": "OS CSPRNG unavailable" })),
        )
            .into_response();
    }
    let raw_ticket = format!("desk-tkt-{}-{}", Uuid::new_v4(), hex::encode(rnd));
    let mut tkt_sess = sess;
    tkt_sess.expires_at_ms = now + DESK_WS_TICKET_TTL_MS;
    state.store_ticket(&raw_ticket, tkt_sess);
    Json(json!({
        "ok": true,
        "ticket": raw_ticket,
        "expires_in_secs": 30
    }))
    .into_response()
}
