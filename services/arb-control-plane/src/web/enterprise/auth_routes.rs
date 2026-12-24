//! 企业 RBAC 认证、Passkey WebAuthn、强制 TOTP 双重认证、用户与活跃会话生命周期接口。

use super::*;

// --- 1. Enterprise RBAC Login, Logout, Password Lifecycle & User/Session Governance ---

#[derive(Debug, Deserialize)]
pub struct LoginRequest {
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub totp_code: Option<String>,
}

/// 生成带 `HttpOnly; SameSite=Strict` 属性的管理台会话 Cookie 头值（实盘模式下自动附加 `Secure`）。
fn build_admin_session_cookie(engine: &ArbitrageEngine, token: &str, max_age_secs: u64) -> String {
    let secure_attr = if engine.config_mgr.get().execution_mode
        == crate::config::ExecutionMode::Live
        || crate::config::is_live_execution_env()
    {
        "; Secure"
    } else {
        ""
    };
    format!(
        "arb_admin_session={}; Path=/; HttpOnly; SameSite=Strict; Max-Age={}{}",
        token, max_age_secs, secure_attr
    )
}

/// 统一组装管理台完成双重认证后的登录响应、写入 `HttpOnly; SameSite=Strict` 会话 Cookie 并记录安全审计日志。
fn finalize_admin_authenticated_response(
    engine: &ArbitrageEngine,
    session: UserSession,
    audit_action: &'static str,
) -> axum::response::Response {
    engine.audit_store.record(
        session.username.clone(),
        "security",
        audit_action,
        format!(
            "Authenticated into Admin Console with 2FA (role={:?}, session={})",
            session.role, session.session_id
        ),
        engine.config_mgr.version(),
    );
    let cookie_header = build_admin_session_cookie(engine, &session.token, 86_400);
    let perms = build_role_permissions_json(session.role);
    let session_payload = session.to_client_issue_payload();
    let mut res = (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "totp_required": false,
            "session": session_payload,
            "permissions": perms
        })),
    )
        .into_response();
    if let Ok(hv) = axum::http::HeaderValue::from_str(&cookie_header) {
        res.headers_mut()
            .insert(axum::http::header::SET_COOKIE, hv);
    }
    res
}

/// 将登录与 Google Authenticator 校验错误映射为标准 HTTP 状态码。
pub(super) fn map_auth_error_status(msg: &str) -> StatusCode {
    if msg.contains("Access Denied") {
        StatusCode::FORBIDDEN
    } else if msg.contains("temporarily locked") {
        StatusCode::TOO_MANY_REQUESTS
    } else {
        StatusCode::UNAUTHORIZED
    }
}

/// 将首步身份认证结果（密码或 Passkey）统一转换为标准登录/GA 挑战 HTTP 响应。
fn format_admin_login_outcome(
    engine: &ArbitrageEngine,
    outcome: AdminLoginOutcome,
    audit_action: &'static str,
) -> axum::response::Response {
    match outcome {
        AdminLoginOutcome::Authenticated(session) => {
            finalize_admin_authenticated_response(engine, session, audit_action)
        }
        AdminLoginOutcome::TotpSetupRequired {
            challenge_token,
            username,
            display_name,
            role,
            secret_base32,
            otpauth_uri,
        } => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "totp_required": true,
                "setup_required": true,
                "challenge_token": challenge_token,
                "username": username,
                "display_name": display_name,
                "role": role,
                "secret_base32": secret_base32,
                "otpauth_uri": otpauth_uri
            })),
        )
            .into_response(),
        AdminLoginOutcome::TotpVerifyRequired {
            challenge_token,
            username,
            display_name,
            role,
        } => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "totp_required": true,
                "setup_required": false,
                "challenge_token": challenge_token,
                "username": username,
                "display_name": display_name,
                "role": role
            })),
        )
            .into_response(),
    }
}

pub async fn api_login(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<LoginRequest>,
) -> impl IntoResponse {
    let client_scope = extract_client_ip_scope(&headers);
    let audit_user = req.username.trim().to_lowercase();
    match engine
        .rbac
        .authenticate_admin_login_async(req.username, req.password, req.totp_code, client_scope)
        .await
    {
        Ok(outcome) => format_admin_login_outcome(&engine, outcome, "admin_login"),
        Err(err) => {
            let msg = err.to_string();
            engine.audit_store.record(
                audit_user,
                "security",
                "admin_login_failed",
                format!("Rejected Admin Console login attempt: {}", msg),
                engine.config_mgr.version(),
            );
            (
                map_auth_error_status(&msg),
                Json(json!({ "ok": false, "error": msg })),
            )
                .into_response()
        }
    }
}

/// 从请求体或 `Origin` 头解析 WebAuthn `rp_id`。
fn resolve_request_rp_id(headers: &HeaderMap, req_rp_id: Option<&str>) -> String {
    if let Some(rp) = req_rp_id.map(str::trim).filter(|s| !s.is_empty()) {
        return rp.to_string();
    }
    headers
        .get(axum::http::header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .and_then(|o| url::Url::parse(o).ok())
        .and_then(|u| u.host_str().map(String::from))
        .unwrap_or_else(|| "localhost".to_string())
}

#[derive(Debug, Deserialize)]
pub struct PasskeyLoginOptionsRequest {
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub rp_id: Option<String>,
}

/// 签发管理台 Passkey 登录挑战（无需预先输入密码；未填用户名时允许免输账号一键登录）。
pub async fn api_passkey_login_options(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<PasskeyLoginOptionsRequest>,
) -> impl IntoResponse {
    let client_scope = extract_client_ip_scope(&headers);
    let rp_id = resolve_request_rp_id(&headers, req.rp_id.as_deref());
    match engine
        .rbac
        .begin_passkey_login(req.username.as_deref(), &rp_id, "admin", &client_scope)
    {
        Ok((challenge_id, challenge, rp_id, allow_ids)) => {
            let allow_credentials: Vec<_> = allow_ids
                .into_iter()
                .map(|id| json!({ "type": "public-key", "id": id }))
                .collect();
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "challenge_id": challenge_id,
                    "publicKey": {
                        "challenge": challenge,
                        "rpId": rp_id,
                        "timeout": 120000,
                        "userVerification": "required",
                        "allowCredentials": allow_credentials
                    }
                })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct PasskeyLoginVerifyRequest {
    pub challenge_id: String,
    pub credential_id: String,
    pub client_data_json: String,
    pub authenticator_data: String,
    pub signature: String,
    #[serde(default)]
    pub totp_code: Option<String>,
}

/// 校验 Passkey 登录断言签名，验签通过后原样进入 Google Authenticator 二步认证流程。
pub async fn api_passkey_login_verify(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<PasskeyLoginVerifyRequest>,
) -> impl IntoResponse {
    let client_scope = extract_client_ip_scope(&headers);
    match engine.rbac.complete_passkey_login(
        &req.challenge_id,
        &req.credential_id,
        &req.client_data_json,
        &req.authenticator_data,
        &req.signature,
        req.totp_code.as_deref(),
        &client_scope,
    ) {
        Ok(outcome) => format_admin_login_outcome(&engine, outcome, "admin_passkey_login"),
        Err(err) => {
            let msg = err.to_string();
            engine.audit_store.record(
                "passkey_login".to_string(),
                "security",
                "admin_passkey_login_failed",
                format!("Rejected Passkey login assertion: {}", msg),
                engine.config_mgr.version(),
            );
            (
                map_auth_error_status(&msg),
                Json(json!({ "ok": false, "error": msg })),
            )
                .into_response()
        }
    }
}

/// 查询当前已登录账号绑定的 Passkey 设备列表。
pub async fn api_passkey_list(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match resolve_request_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let passkeys = engine.rbac.list_user_passkeys(&sess.username);
    (
        StatusCode::OK,
        Json(json!({ "ok": true, "passkeys": passkeys })),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
pub struct PasskeyRegisterOptionsRequest {
    #[serde(default)]
    pub rp_id: Option<String>,
}

/// 为当前已登录账号生成 Passkey 绑定注册参数（ES256 / 要求平台验证与常驻密钥优先）。
pub async fn api_passkey_register_options(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<PasskeyRegisterOptionsRequest>,
) -> impl IntoResponse {
    let sess = match resolve_request_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let client_scope = extract_client_ip_scope(&headers);
    let rp_id = resolve_request_rp_id(&headers, req.rp_id.as_deref());
    match engine
        .rbac
        .begin_passkey_registration(&sess.username, &rp_id, &client_scope)
    {
        Ok((challenge_id, challenge, rp_id, exclude_ids)) => {
            let user_id_b64 = crate::security::passkey::encode_b64url(sess.username.as_bytes());
            let exclude_credentials: Vec<_> = exclude_ids
                .into_iter()
                .map(|id| json!({ "type": "public-key", "id": id }))
                .collect();
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "challenge_id": challenge_id,
                    "publicKey": {
                        "challenge": challenge,
                        "rp": { "name": "ArbitrageOS Admin", "id": rp_id },
                        "user": {
                            "id": user_id_b64,
                            "name": sess.username,
                            "displayName": sess.display_name
                        },
                        "pubKeyCredParams": [
                            { "type": "public-key", "alg": -7 }
                        ],
                        "timeout": 120000,
                        "attestation": "none",
                        "authenticatorSelection": {
                            "residentKey": "preferred",
                            "requireResidentKey": false,
                            "userVerification": "required"
                        },
                        "excludeCredentials": exclude_credentials
                    }
                })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct PasskeyRegisterVerifyRequest {
    pub challenge_id: String,
    #[serde(default)]
    pub label: String,
    pub credential_id: String,
    pub public_key_spki: String,
    pub client_data_json: String,
    pub authenticator_data: String,
}

/// 完成 Passkey 绑定验签并持久化公钥至当前账号。
pub async fn api_passkey_register_verify(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<PasskeyRegisterVerifyRequest>,
) -> impl IntoResponse {
    let sess = match resolve_request_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let client_scope = extract_client_ip_scope(&headers);
    match engine.rbac.complete_passkey_registration(
        &sess.username,
        &req.challenge_id,
        &req.label,
        &req.credential_id,
        &req.public_key_spki,
        &req.client_data_json,
        &req.authenticator_data,
        &client_scope,
    ) {
        Ok(cred) => {
            engine.audit_store.record(
                sess.username,
                "security",
                "register_passkey",
                format!(
                    "Registered Passkey '{}' (rp_id={})",
                    cred.label, cred.rp_id
                ),
                engine.config_mgr.version(),
            );
            (
                StatusCode::OK,
                Json(json!({ "ok": true, "passkey": cred })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// 解绑当前账号下的指定 Passkey 凭据。
pub async fn api_passkey_delete(
    headers: HeaderMap,
    Path(credential_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match resolve_request_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match engine.rbac.delete_user_passkey(&sess.username, &credential_id) {
        Ok(()) => {
            engine.audit_store.record(
                sess.username,
                "security",
                "delete_passkey",
                "Removed a Passkey credential from account".to_string(),
                engine.config_mgr.version(),
            );
            (StatusCode::OK, Json(json!({ "ok": true }))).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// 管理台 Google Authenticator 二步认证确认请求体。
#[derive(Debug, Deserialize)]
pub struct VerifyTotpChallengeRequest {
    pub challenge_token: String,
    pub totp_code: String,
}

/// 校验 Google Authenticator 6 位动态口令（首次扫码绑定激活或日常二次认证）并在通过后签发管理台正式会话。
pub async fn api_verify_totp_challenge(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<VerifyTotpChallengeRequest>,
) -> impl IntoResponse {
    let client_scope = extract_client_ip_scope(&headers);
    match engine.rbac.complete_admin_totp_challenge(
        &req.challenge_token,
        &req.totp_code,
        &client_scope,
    ) {
        Ok(session) => {
            finalize_admin_authenticated_response(&engine, session, "admin_totp_verified")
        }
        Err(err) => {
            let msg = err.to_string();
            engine.audit_store.record(
                "totp_challenge".to_string(),
                "security",
                "admin_totp_failed",
                format!("Rejected Google Authenticator code: {}", msg),
                engine.config_mgr.version(),
            );
            (
                map_auth_error_status(&msg),
                Json(json!({ "ok": false, "error": msg })),
            )
                .into_response()
        }
    }
}

pub async fn api_logout(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Ok(sess) = resolve_request_session(&headers, &engine) {
        if let Some(tok) = extract_provided_token(&headers) {
            engine.rbac.logout_token(&tok);
        }
        engine.audit_store.record(
            sess.username,
            "security",
            "logout",
            format!("Signed out session {}", sess.session_id),
            engine.config_mgr.version(),
        );
    }
    let clear_cookie = build_admin_session_cookie(&engine, "", 0);
    let mut res = Json(json!({ "ok": true, "message": "Signed out" })).into_response();
    if let Ok(hv) = axum::http::HeaderValue::from_str(&clear_cookie) {
        res.headers_mut()
            .insert(axum::http::header::SET_COOKIE, hv);
    }
    res
}

#[derive(Debug, Deserialize)]
pub struct ChangePasswordRequest {
    pub current_password: String,
    pub new_password: String,
}

pub async fn api_change_password(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<ChangePasswordRequest>,
) -> impl IntoResponse {
    let sess = match resolve_request_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let caller_tok = extract_provided_token(&headers);
    let rbac = engine.rbac.clone();
    let username_for_pw = sess.username.clone();
    let current_pw = req.current_password;
    let new_pw = req.new_password;
    let pw_res = tokio::task::spawn_blocking(move || {
        rbac.change_own_password_preserving_token(
            &username_for_pw,
            &current_pw,
            &new_pw,
            caller_tok.as_deref(),
        )
    })
    .await
    .map_err(|e| anyhow::anyhow!("password hashing worker panicked: {e}"))
    .and_then(|r| r);
    match pw_res {
        Ok(()) => {
            engine.audit_store.record(
                sess.username,
                "security",
                "change_password",
                "Changed account password and revoked other active sessions",
                engine.config_mgr.version(),
            );
            (
                StatusCode::OK,
                Json(json!({ "ok": true, "message": "Password updated successfully" })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// 签发有效期 30 秒、单次核销的临时 WebSocket / 文件下载票据，消除在 URL 查询参数中暴露长效会话令牌的风险。
pub async fn issue_ws_ticket(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match resolve_request_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let ticket = engine.rbac.issue_ephemeral_ticket(&sess);
    Json(json!({
        "ok": true,
        "ticket": ticket,
        "expires_in_secs": 30
    }))
    .into_response()
}

pub async fn get_rbac_users(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match resolve_request_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_manage_accounts_and_users() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: only SuperAdmin may inspect system operator accounts"
            })),
        )
            .into_response();
    }
    Json(json!({
        "ok": true,
        "users": engine.rbac.list_users(),
        "sessions": engine.rbac.list_active_sessions()
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct UpsertUserRequest {
    pub username: String,
    pub display_name: String,
    pub role: UserRole,
    pub password: Option<String>,
    pub enabled: bool,
}

pub async fn upsert_rbac_user(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<UpsertUserRequest>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_manage_accounts_and_users() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: only SuperAdmin may create or modify operator accounts"
            })),
        )
            .into_response();
    }
    let rbac = engine.rbac.clone();
    let upsert_res = tokio::task::spawn_blocking(move || {
        rbac.upsert_user(
            req.username,
            req.display_name,
            req.role,
            req.password,
            req.enabled,
        )
    })
    .await
    .map_err(|e| anyhow::anyhow!("user upsert hashing worker panicked: {e}"))
    .and_then(|r| r);
    match upsert_res {
        Ok(user) => {
            engine.audit_store.record(
                sess.username,
                "security",
                "upsert_user",
                format!(
                    "Upserted RBAC account '{}' (role={:?}, enabled={})",
                    user.username, user.role, user.enabled
                ),
                engine.config_mgr.version(),
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "user": user,
                    "users": engine.rbac.list_users(),
                    "sessions": engine.rbac.list_active_sessions()
                })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

pub async fn delete_rbac_user(
    headers: HeaderMap,
    Path(target_username): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_manage_accounts_and_users() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: only SuperAdmin may delete accounts"
            })),
        )
            .into_response();
    }
    match engine.rbac.delete_user(&sess.username, &target_username) {
        Ok(deleted) => {
            engine.audit_store.record(
                sess.username,
                "security",
                "delete_user",
                format!("Deleted RBAC account '{}'", target_username),
                engine.config_mgr.version(),
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": deleted,
                    "users": engine.rbac.list_users(),
                    "sessions": engine.rbac.list_active_sessions()
                })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct AdminResetPasswordRequest {
    pub new_password: String,
}

pub async fn admin_reset_user_password(
    headers: HeaderMap,
    Path(target_username): Path<String>,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<AdminResetPasswordRequest>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_manage_accounts_and_users() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: only SuperAdmin may reset user passwords"
            })),
        )
            .into_response();
    }
    let rbac = engine.rbac.clone();
    let target_for_pw = target_username.clone();
    let new_pw = req.new_password;
    let reset_res = tokio::task::spawn_blocking(move || {
        rbac.admin_reset_password(&target_for_pw, &new_pw)
    })
    .await
    .map_err(|e| anyhow::anyhow!("password reset hashing worker panicked: {e}"))
    .and_then(|r| r);
    match reset_res {
        Ok(()) => {
            engine.audit_store.record(
                sess.username,
                "security",
                "reset_user_password",
                format!(
                    "Reset password & revoked active sessions for '{}'",
                    target_username
                ),
                engine.config_mgr.version(),
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "message": format!("Password reset for '{}'", target_username),
                    "sessions": engine.rbac.list_active_sessions()
                })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// 超级管理员重置指定账号的 Google Authenticator 绑定状态并立即踢下线该账号全部活跃会话。
pub async fn admin_reset_user_totp(
    headers: HeaderMap,
    Path(target_username): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_super_admin_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match engine.rbac.admin_reset_user_totp(&target_username) {
        Ok(user) => {
            engine.audit_store.record(
                sess.username,
                "security",
                "reset_user_totp",
                format!(
                    "Reset Google Authenticator 2FA binding & revoked active sessions for '{}'",
                    target_username
                ),
                engine.config_mgr.version(),
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "message": format!("Google Authenticator reset for '{}'", target_username),
                    "user": user,
                    "users": engine.rbac.list_users(),
                    "sessions": engine.rbac.list_active_sessions()
                })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

pub async fn list_active_sessions(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match resolve_request_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_manage_accounts_and_users() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: only SuperAdmin may inspect active cluster sessions"
            })),
        )
            .into_response();
    }
    Json(json!({
        "ok": true,
        "sessions": engine.rbac.list_active_sessions()
    }))
    .into_response()
}

pub async fn revoke_active_session(
    headers: HeaderMap,
    Path(session_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_manage_accounts_and_users() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: only SuperAdmin may revoke active sessions"
            })),
        )
            .into_response();
    }
    let revoked = engine.rbac.revoke_session_by_id(&session_id);
    engine.audit_store.record(
        sess.username,
        "security",
        "revoke_session",
        format!("Forcibly terminated session '{}'", session_id),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": revoked,
        "sessions": engine.rbac.list_active_sessions()
    }))
    .into_response()
}

