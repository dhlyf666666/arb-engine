use std::env;

use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::config::{
    AlertsConfig, ExchangesConfig, ExecutionMode, FeedMode, PaperConfig, RiskConfig,
    StrategiesConfig, SystemConfig,
};
use crate::engine::ArbitrageEngine;
use crate::execution::live::UpdateCredentialsPayload;
use crate::positions::InventoryRebalancer;
use crate::security::{UserRole, UserSession};
use crate::types::ExchangeId;

fn expected_static_service_token() -> Option<String> {
    env::var("ARB_ADMIN_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// 从 `Cookie` 请求头中提取指定名称的会话令牌值。
fn extract_cookie_value(headers: &HeaderMap, cookie_name: &str) -> Option<String> {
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

pub fn extract_provided_token(headers: &HeaderMap) -> Option<String> {
    if let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(token) = auth.strip_prefix("Bearer ") {
            let trimmed = token.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    if let Some(val) = headers.get("x-admin-token").and_then(|v| v.to_str().ok()) {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    extract_cookie_value(headers, "arb_admin_session")
}

pub fn resolve_token_session(
    provided_token: Option<&str>,
    engine: &ArbitrageEngine,
) -> Result<UserSession, (StatusCode, Json<serde_json::Value>)> {
    if let Some(expected_static) = expected_static_service_token() {
        if provided_token
            .is_some_and(|tok| crate::security::constant_time_eq_str(tok, &expected_static))
        {
            let now = chrono::Utc::now().timestamp_millis();
            return Ok(UserSession {
                session_id: "sid-service-token".to_string(),
                token: String::new(),
                token_hmac_sha256: String::new(),
                username: "service_automation".to_string(),
                display_name: "Automation Service Token".to_string(),
                role: UserRole::SuperAdmin,
                portal: "admin".to_string(),
                created_at_ms: now,
                expires_at_ms: now + 86_400_000,
                totp_verified: true,
            });
        }
    }

    let sess = engine.rbac.resolve_session(provided_token).ok_or_else(|| {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "ok": false,
                "auth_required": true,
                "error": "Unauthorized: please sign in with a valid account session (Authorization: Bearer <token>)"
            })),
        )
    })?;
    // 严格门户与角色边界隔离：禁止观测端（`portal == "desk"`）或 `Viewer` 只读账号跨门户读取管理台敏感配置与账户信息
    if !sess.portal.eq_ignore_ascii_case("admin") || !sess.role.can_access_admin_portal() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: Observation Desk or Viewer sessions cannot access Admin Control-Plane endpoints"
            })),
        ));
    }
    Ok(sess)
}

pub fn resolve_request_session(
    headers: &HeaderMap,
    engine: &ArbitrageEngine,
) -> Result<UserSession, (StatusCode, Json<serde_json::Value>)> {
    let tok = extract_provided_token(headers);
    resolve_token_session(tok.as_deref(), engine)
}

pub fn require_mutation_session(
    headers: &HeaderMap,
    engine: &ArbitrageEngine,
) -> Result<UserSession, (StatusCode, Json<serde_json::Value>)> {
    let sess = resolve_request_session(headers, engine)?;
    if !sess.role.can_mutate_anything() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: Viewer accounts have strictly read-only observation access"
            })),
        ));
    }
    Ok(sess)
}

/// 校验调用方必须持有 `SuperAdmin`（系统超级管理员）会话权限，防止普通交易员或风控员越权修改网关/Webhook/用户体系。
pub fn require_super_admin_session(
    headers: &HeaderMap,
    engine: &ArbitrageEngine,
) -> Result<UserSession, (StatusCode, Json<serde_json::Value>)> {
    let sess = require_mutation_session(headers, engine)?;
    if !sess.role.can_manage_accounts_and_users() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: only SuperAdmin may modify gateway endpoints, alert webhooks, or system accounts"
            })),
        ));
    }
    Ok(sess)
}

/// 校验调用方必须持有交易执行与策略编排权限（`SuperAdmin` 或 `QuantOperator`），禁止 `RiskOfficer` 直接操盘发单、修改策略或划转资金（三权分立）。
pub fn require_trading_operator_session(
    headers: &HeaderMap,
    engine: &ArbitrageEngine,
) -> Result<UserSession, (StatusCode, Json<serde_json::Value>)> {
    let sess = require_mutation_session(headers, engine)?;
    if !sess.role.can_trade_or_edit_strategies() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Separation of Duties: only QuantOperator or SuperAdmin may execute trades, mutate strategies, or transfer funds"
            })),
        ));
    }
    Ok(sess)
}

/// 校验调用方必须持有独立风控审批权限（`SuperAdmin` 或 `RiskOfficer`），禁止普通交易员篡改风控硬上限或隔离场馆。
pub fn require_risk_officer_session(
    headers: &HeaderMap,
    engine: &ArbitrageEngine,
) -> Result<UserSession, (StatusCode, Json<serde_json::Value>)> {
    let sess = require_mutation_session(headers, engine)?;
    if !sess.role.can_edit_risk_ceilings() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Separation of Duties: only RiskOfficer or SuperAdmin may modify risk ceilings or venue isolation"
            })),
        ));
    }
    Ok(sess)
}

/// 当请求体中的告警渠道地址或机器人 Token 含前端回显的 `****` 掩码时，自动合并保留已存储的真实凭据。
fn merge_alerts_masked_secrets(incoming: &mut AlertsConfig, existing: &AlertsConfig) {
    if incoming.feishu_webhook_url.contains("****") {
        incoming.feishu_webhook_url = existing.feishu_webhook_url.clone();
    }
    if incoming.slack_webhook_url.contains("****") {
        incoming.slack_webhook_url = existing.slack_webhook_url.clone();
    }
    if incoming.telegram_bot_token.contains("****") {
        incoming.telegram_bot_token = existing.telegram_bot_token.clone();
    }
}

pub fn build_role_permissions_json(role: UserRole) -> serde_json::Value {
    json!({
        "can_access_admin": role.can_access_admin_portal(),
        "can_access_desk": role.can_access_desk_portal(),
        "can_manage_accounts_and_users": role.can_manage_accounts_and_users(),
        "can_edit_risk_ceilings": role.can_edit_risk_ceilings(),
        "can_trade_or_edit_strategies": role.can_trade_or_edit_strategies(),
        "can_mutate_anything": role.can_mutate_anything(),
    })
}

pub async fn api_auth_status(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    match resolve_request_session(&headers, &engine) {
        Ok(sess) => Json(json!({
            "ok": true,
            "auth_required": true,
            "authenticated": true,
            "session_id": sess.session_id,
            "username": sess.username,
            "display_name": sess.display_name,
            "role": sess.role,
            "portal": sess.portal,
            "expires_at_ms": sess.expires_at_ms,
            "permissions": build_role_permissions_json(sess.role),
        })),
        Err(_) => Json(json!({
            "ok": true,
            "auth_required": true,
            "authenticated": false,
        })),
    }
}

#[derive(Debug, Serialize)]
pub struct AdminConfigResponse {
    pub ok: bool,
    pub version: u64,
    pub runtime_file: Option<String>,
    pub sqlite_db: String,
    pub database_status: crate::persistence::DatabaseStatusSnapshot,
    pub config: SystemConfig,
    pub toml_raw: String,
}

pub async fn get_admin_config(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    let raw_db_cfg = engine.config_mgr.get().database;
    let db_status = engine.db.lightweight_status_snapshot(&raw_db_cfg);

    let cfg = engine.config_mgr.get_sanitized();
    let toml_raw = engine.config_mgr.export_toml().unwrap_or_default();
    Json(AdminConfigResponse {
        ok: true,
        version: engine.config_mgr.version(),
        runtime_file: engine.config_mgr.runtime_file_path(),
        sqlite_db: engine.db.db_path(),
        database_status: db_status,
        config: cfg,
        toml_raw,
    })
    .into_response()
}

/// 返回由启动环境变量决定的当前持久化存储状态只读快照（仅允许管理门户角色访问）。
pub async fn get_database_status(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match resolve_request_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_access_admin_portal() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "RBAC Denied: Admin portal permission required" })),
        )
            .into_response();
    }
    let db_cfg = engine.config_mgr.get().database;
    Json(json!({
        "ok": true,
        "status": engine.db.status_snapshot_async(&db_cfg).await,
    }))
    .into_response()
}

pub async fn update_strategies_config(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(payload): Json<StrategiesConfig>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_edit_risk_ceilings() {
        let ceiling = engine.risk_engine.master_ceiling();
        let max_requested = payload
            .spatial
            .target_notional_usd
            .max(payload.funding.target_notional_usd)
            .max(payload.triangular.target_notional_usd)
            .max(payload.dislocation.target_notional_usd);
        if max_requested > ceiling.ceiling_max_order_usd {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({
                    "ok": false,
                    "error": format!(
                        "RBAC Risk Ceiling violation: strategy target_notional_usd (${}) exceeds RiskOfficer ceiling (${})",
                        max_requested, ceiling.ceiling_max_order_usd
                    )
                })),
            )
                .into_response();
        }
    }

    let summary = format!(
        "Updated strategies: spatial(min={}bps, skew_bias={}bps, ${}), funding(min_apr={}%, exit_apr={}%), triangular(min={}bps, cycles={})",
        payload.spatial.min_net_spread_bps,
        payload.spatial.inventory_skew_bias_bps,
        payload.spatial.target_notional_usd,
        payload.funding.min_annualized_yield_pct,
        payload.funding.auto_exit_annualized_yield_pct,
        payload.triangular.min_net_profit_bps,
        payload.triangular.cycles.len()
    );

    match engine
        .config_mgr
        .update_with_note(false, &sess.username, &summary, |cfg| {
            cfg.strategies = payload;
            Ok(())
        }) {
        Ok((ver, updated)) => {
            engine.risk_engine.clear_cooldown();
            engine.finalize_runtime_config_mutation(
                sess.username,
                "strategies",
                "update_strategies",
                summary,
                ver,
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "version": ver,
                    "config": updated,
                    "message": "Strategy engine parameters hot-applied and persisted"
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
pub struct UpdateExchangesPayload {
    pub execution_mode: ExecutionMode,
    pub feed_mode: FeedMode,
    pub symbols: Vec<String>,
    pub exchanges: ExchangesConfig,
}

pub async fn update_exchanges_config(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(payload): Json<UpdateExchangesPayload>,
) -> impl IntoResponse {
    let sess = match require_super_admin_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };

    let has_registry_creds = engine
        .account_registry
        .list()
        .iter()
        .any(|a| a.enabled && a.has_api_credentials());

    if payload.execution_mode == ExecutionMode::Live
        && !engine.credential_vault.masked_status().any_live_ready
        && !has_registry_creds
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "Safety guard: cannot switch execution_mode to 'live' before configuring at least one exchange API key & secret"
            })),
        )
            .into_response();
    }

    let cleaned_symbols: Vec<String> = payload
        .symbols
        .into_iter()
        .map(|s| s.trim().to_uppercase())
        .filter(|s| s.contains('/'))
        .collect();

    if cleaned_symbols.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(
                json!({ "ok": false, "error": "At least one valid BASE/QUOTE symbol is required" }),
            ),
        )
            .into_response();
    }

    let summary = format!(
        "Updated gateways & modes: exec={:?}, feed={:?}, symbols={}, binance={}, okx={}, bybit={}, astralx={}, hotcoin={}, hyperliquid={}",
        payload.execution_mode,
        payload.feed_mode,
        cleaned_symbols.len(),
        payload.exchanges.binance.enabled,
        payload.exchanges.okx.enabled,
        payload.exchanges.bybit.enabled,
        payload.exchanges.astralx.enabled,
        payload.exchanges.hotcoin.enabled,
        payload.exchanges.hyperliquid.enabled
    );

    match engine
        .config_mgr
        .update_with_note(false, &sess.username, &summary, |cfg| {
            cfg.execution_mode = payload.execution_mode;
            cfg.feed_mode = payload.feed_mode;
            cfg.symbols = cleaned_symbols;
            cfg.exchanges = payload.exchanges;
            Ok(())
        }) {
        Ok((ver, updated)) => {
            let _ = engine.persist_sanitized_runtime_config_atomic();
            let _ = engine.reconcile_subscriptions();
            engine.fleet.notify_control_change();
            engine
                .audit_store
                .record(sess.username, "exchanges", "update_exchanges", summary, ver);
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "version": ver,
                    "config": updated,
                    "message": "Exchange gateways, fee schedules, and feed mode hot-applied"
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

pub async fn update_risk_config(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(payload): Json<RiskConfig>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };

    // Enforce RiskOfficer hard ceiling if caller is QuantOperator
    if !sess.role.can_edit_risk_ceilings() {
        if let Err(err) = engine.risk_engine.enforce_ceiling_on_risk_config(&payload) {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response();
        }
    }

    let summary = format!(
        "Updated risk guardrails: max_order=${}, max_exp=${}, max_daily_dd=${}, max_skew={}%, max_fails={}",
        payload.max_order_notional_usd,
        payload.max_total_exposure_usd,
        payload.max_daily_drawdown_usd,
        payload.max_inventory_skew_pct,
        payload.max_consecutive_failures,
    );

    match engine
        .config_mgr
        .update_with_note(false, &sess.username, &summary, |cfg| {
            cfg.risk = payload;
            Ok(())
        }) {
        Ok((ver, updated)) => {
            engine.finalize_runtime_config_mutation(
                sess.username,
                "risk",
                "update_risk",
                summary,
                ver,
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "version": ver,
                    "config": updated,
                    "message": "Risk & drawdown thresholds hot-applied and persisted"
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

pub async fn update_alerts_config(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(mut payload): Json<AlertsConfig>,
) -> impl IntoResponse {
    let sess = match require_super_admin_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let existing = engine.config_mgr.get().alerts;
    merge_alerts_masked_secrets(&mut payload, &existing);
    if let Err(err) = crate::security::validate_webhook_url(&payload.feishu_webhook_url, "feishu") {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response();
    }
    if let Err(err) = crate::security::validate_webhook_url(&payload.slack_webhook_url, "slack") {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response();
    }
    if engine.config_mgr.get().execution_mode == ExecutionMode::Live
        || crate::config::is_live_execution_env()
    {
        if let Err(err) =
            crate::security::validate_webhook_url_resolved(&payload.feishu_webhook_url, "feishu")
                .await
        {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response();
        }
        if let Err(err) =
            crate::security::validate_webhook_url_resolved(&payload.slack_webhook_url, "slack")
                .await
        {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response();
        }
    }

    match engine.config_mgr.update_with_note(
        false,
        &sess.username,
        "Updated alert notification channels",
        |cfg| {
            cfg.alerts = payload;
            Ok(())
        },
    ) {
        Ok((ver, updated)) => {
            engine.persist_alert_channels_vault_explicit();
            let _ = engine.persist_sanitized_runtime_config_atomic();
            engine.audit_store.record(
                sess.username,
                "alerts",
                "update_webhooks",
                "Updated notification webhook channels & alert triggers",
                ver,
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "version": ver,
                    "config": updated,
                    "message": "Alert & Webhook settings saved"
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

pub async fn ack_all_alerts(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = require_mutation_session(&headers, &engine) {
        return err.into_response();
    }
    engine.alert_mgr.acknowledge_all();
    Json(json!({ "ok": true, "message": "All alerts marked as acknowledged" })).into_response()
}

pub async fn send_test_alert(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    inline_payload: Option<Json<AlertsConfig>>,
) -> impl IntoResponse {
    let sess = match require_super_admin_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };

    let existing = engine.config_mgr.get().alerts;
    let target_cfg = match inline_payload {
        Some(Json(mut draft)) => {
            merge_alerts_masked_secrets(&mut draft, &existing);
            draft.enabled = true;
            if let Err(err) =
                crate::security::validate_webhook_url(&draft.feishu_webhook_url, "feishu")
            {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
            if let Err(err) =
                crate::security::validate_webhook_url(&draft.slack_webhook_url, "slack")
            {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
            if engine.config_mgr.get().execution_mode == ExecutionMode::Live
                || crate::config::is_live_execution_env()
            {
                if let Err(err) = crate::security::validate_webhook_url_resolved(
                    &draft.feishu_webhook_url,
                    "feishu",
                )
                .await
                {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "ok": false, "error": err.to_string() })),
                    )
                        .into_response();
                }
                if let Err(err) = crate::security::validate_webhook_url_resolved(
                    &draft.slack_webhook_url,
                    "slack",
                )
                .await
                {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "ok": false, "error": err.to_string() })),
                    )
                        .into_response();
                }
            }
            if let Err(err) = engine.config_mgr.update_with_note(
                false,
                &sess.username,
                "Saved alert channels during connectivity verification",
                |cfg| {
                    cfg.alerts = draft.clone();
                    Ok(())
                },
            ) {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
            engine.persist_alert_channels_vault_explicit();
            let _ = engine.persist_sanitized_runtime_config_atomic();
            draft
        }
        None => existing,
    };

    match engine
        .alert_mgr
        .verify_channels_and_emit_test(&target_cfg)
        .await
    {
        Ok(channels) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "channels": channels,
                "message": format!("测试通知已成功送达：{}", channels.join(" / "))
            })),
        )
            .into_response(),
        Err(err_msg) => (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": err_msg
            })),
        )
            .into_response(),
    }
}

pub async fn close_position_handler(
    headers: HeaderMap,
    Path(pos_id): Path<Uuid>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };

    match engine
        .close_hedged_position(pos_id, "Manual operator unwind via Admin Console")
        .await
    {
        Ok(closed) => {
            engine.audit_store.record(
                sess.username,
                "positions",
                "close_position",
                format!(
                    "Closed {} {} hedged position (Net PnL: ${:.4})",
                    closed.exchange, closed.symbol, closed.net_pnl_usd
                ),
                engine.config_mgr.version(),
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "position": closed,
                    "message": format!("Dual-leg unwind completed (Net PnL: ${:.4})", closed.net_pnl_usd)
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

/// 一键平掉当前全部仓位：实盘模式强制零下单围栏并通过 `< 5ms` 控制流委托 `arb-worker` 执行，彻底消除管控面双脑直连发单。
pub async fn close_all_positions_handler(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };

    if engine.should_delegate_live_orders_to_worker() {
        for inst in engine.rule_engine.list_instances() {
            if inst.enabled && inst.stage != crate::rules::InstanceLifecycleStage::ShadowPaper {
                let _ = engine
                    .rule_engine
                    .set_instance_pause_new_orders_with_cause(
                        &inst.instance_id,
                        true,
                        Some(crate::rules::PauseNewOrdersCause::ManualPositionUnwind),
                    );
            }
        }
        let dispatched = engine.fleet.enqueue_unwind_all_workers(
            None,
            None,
            true,
            false,
            rust_decimal_macros::dec!(50),
            "Manual operator close-all via Admin Console",
        );
        let dispatched_count = dispatched.len();
        let summary = format!(
            "实盘零下单控制面：已围栏暂停新单并向 {} 台持有租约的 arb-worker 下推 UnwindPositions 平仓指令",
            dispatched_count
        );
        engine.audit_store.record(
            sess.username,
            "positions",
            "close_all_positions",
            summary.clone(),
            engine.config_mgr.version(),
        );
        engine.publish_rcu_snapshot();
        return (
            StatusCode::OK,
            Json(json!({
                "ok": dispatched_count > 0,
                "delegated_to_workers": true,
                "dispatched_workers": dispatched_count,
                "command_ids": dispatched,
                "binance_closed": 0,
                "hyperliquid_closed": 0,
                "local_closed": 0,
                "closed_orders": [],
                "errors": if dispatched_count > 0 {
                    Vec::<String>::new()
                } else {
                    vec!["No online lease-holding arb-worker available to execute live unwind".to_string()]
                },
                "message": summary,
            })),
        )
            .into_response();
    }

    let local_closed = engine
        .position_mgr
        .mark_all_open_positions_closed("Manual operator close-all via Admin Console");
    let summary = format!("模拟盘一键全平完成：本地记录归档 {} 笔", local_closed);
    engine.audit_store.record(
        sess.username,
        "positions",
        "close_all_positions",
        summary.clone(),
        engine.config_mgr.version(),
    );
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "delegated_to_workers": false,
            "binance_closed": 0,
            "hyperliquid_closed": 0,
            "local_closed": local_closed,
            "closed_orders": [],
            "errors": [],
            "message": summary,
        })),
    )
        .into_response()
}

pub async fn settle_funding_handler(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if engine.config_mgr.get().execution_mode == ExecutionMode::Live {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "Live Mode Safety Gate: synthetic 8h funding settlement is prohibited in Live mode; funding cashflows are reconciled exclusively from venue settlement ledgers"
            })),
        )
            .into_response();
    }
    let collected = engine.settle_open_funding();
    engine.audit_store.record(
        sess.username,
        "positions",
        "settle_funding",
        format!(
            "Settled 8h funding interval across open positions (+${:.4})",
            collected
        ),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": true,
        "collected_usd": collected,
        "message": format!("8h funding cycle settled across open hedges (+${:.4} USDT)", collected)
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct RebalanceTransferRequest {
    pub from_exchange: ExchangeId,
    pub to_exchange: ExchangeId,
    pub asset: String,
    pub amount: Decimal,
}

pub async fn execute_rebalance_handler(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<RebalanceTransferRequest>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };

    if engine.config_mgr.get().execution_mode == ExecutionMode::Live {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "Live Mode Safety Gate: synthetic portfolio rebalance & on-chain withdrawals are prohibited in Live mode; execute manual transfers on exchange portal and register in-flight NAV guard via /api/admin/treasury/transfer"
            })),
        )
            .into_response();
    }

    let asset = req.asset.trim().to_uppercase();
    match InventoryRebalancer::execute_paper_rebalance(
        &engine.portfolio,
        req.from_exchange,
        req.to_exchange,
        &asset,
        req.amount,
    ) {
        Ok(()) => {
            engine.audit_store.record(
                sess.username,
                "rebalance",
                "transfer_rebalance",
                format!(
                    "Rebalanced {} {} from {} -> {}",
                    req.amount, asset, req.from_exchange, req.to_exchange
                ),
                engine.config_mgr.version(),
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "message": format!("Transferred {} {} from {} to {}", req.amount, asset, req.from_exchange, req.to_exchange)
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
pub struct ExecutionsQuery {
    pub strategy: Option<String>,
    pub status: Option<String>,
    pub limit: Option<usize>,
}

pub async fn query_sqlite_executions(
    headers: HeaderMap,
    Query(q): Query<ExecutionsQuery>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    let strat = q
        .strategy
        .as_deref()
        .filter(|s| !s.is_empty() && *s != "all");
    let st = q.status.as_deref().filter(|s| !s.is_empty() && *s != "all");
    let lim = q.limit.unwrap_or(100).min(500);

    let rows = engine
        .db
        .query_executions_async(strat, st, lim)
        .await
        .unwrap_or_default();
    Json(json!({ "ok": true, "executions": rows })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct ImportTomlPayload {
    pub toml: String,
}

pub async fn import_toml_config(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(payload): Json<ImportTomlPayload>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_manage_accounts_and_users() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "RBAC Denied: only SuperAdmin may import full TOML configurations" })),
        )
            .into_response();
    }

    match engine.config_mgr.import_toml(&payload.toml, false) {
        Ok((ver, updated)) => {
            engine.sync_registry_credentials_to_vault();
            let has_registry_live_creds = engine.account_registry.list().iter().any(|acc| {
                acc.enabled
                    && acc.environment != crate::accounts::AccountEnvironment::LocalPaper
                    && acc.has_api_credentials()
                    && !acc.withdraw_permission_warning
            });
            if updated.execution_mode == ExecutionMode::Live
                && !has_registry_live_creds
                && !engine.credential_vault.masked_status().any_live_ready
            {
                let reverted_ver = engine
                    .config_mgr
                    .update_with(false, |c| {
                        c.execution_mode = ExecutionMode::Paper;
                        Ok(())
                    })
                    .map(|(v, _)| v)
                    .unwrap_or(ver);
                engine.finalize_runtime_config_mutation(
                    sess.username,
                    "system",
                    "import_toml_reverted_paper",
                    "Imported TOML config with live mode reverted to paper due to missing API credentials",
                    reverted_ver,
                );
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "ok": false,
                        "error": "Imported config requested 'live' mode without API credentials; reverted to 'paper'"
                    })),
                )
                    .into_response();
            }
            engine.finalize_runtime_config_mutation(
                sess.username,
                "system",
                "import_toml",
                "Imported full TOML configuration snapshot",
                ver,
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "version": ver,
                    "config": updated,
                    "message": "TOML configuration imported and persisted"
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

pub async fn reset_factory_config(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_manage_accounts_and_users() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "RBAC Denied: only SuperAdmin may reset factory configuration" })),
        )
            .into_response();
    }

    match engine.config_mgr.reset_to_factory_default(false) {
        Ok((ver, cfg)) => {
            engine.risk_engine.reset_circuit_breaker();
            engine.risk_engine.clear_cooldown();
            engine.finalize_runtime_config_mutation(
                sess.username,
                "system",
                "reset_factory_defaults",
                "Restored factory default configuration (config/default.toml)",
                ver,
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "version": ver,
                    "config": cfg,
                    "message": "Factory default configuration restored"
                })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

pub async fn get_credentials_status(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(build_registry_backed_masked_credential_status(&engine)).into_response()
}

/// 合并内存金库与 `AccountRegistry` 的脱敏密钥配置状态（确保 Default-Closed 待核验账户在后台 UI 可见脱敏掩码，同时绝不把未核验明文密钥装入 `CredentialVault`）。
fn build_registry_backed_masked_credential_status(
    engine: &ArbitrageEngine,
) -> crate::execution::live::CredentialsStatusSnapshot {
    let mut status = engine.credential_vault.masked_status();
    let accounts = engine.account_registry.list();
    for ex in ExchangeId::ALL {
        let Some(acc) = accounts
            .iter()
            .find(|a| a.exchange == ex && a.enabled && a.has_api_credentials())
        else {
            continue;
        };
        let masked = acc.api_key_masked.clone();
        match ex {
            ExchangeId::Binance if !status.binance_configured => {
                status.binance_configured = true;
                if !masked.is_empty() {
                    status.binance_key_masked = masked;
                }
            }
            ExchangeId::Okx if !status.okx_configured => {
                status.okx_configured = true;
                if !masked.is_empty() {
                    status.okx_key_masked = masked;
                }
            }
            ExchangeId::Bybit if !status.bybit_configured => {
                status.bybit_configured = true;
                if !masked.is_empty() {
                    status.bybit_key_masked = masked;
                }
            }
            ExchangeId::Astralx if !status.astralx_configured => {
                status.astralx_configured = true;
                if !masked.is_empty() {
                    status.astralx_key_masked = masked;
                }
            }
            ExchangeId::Hotcoin if !status.hotcoin_configured => {
                status.hotcoin_configured = true;
                if !masked.is_empty() {
                    status.hotcoin_key_masked = masked;
                }
            }
            ExchangeId::Hyperliquid if !status.hyperliquid_configured => {
                status.hyperliquid_configured = true;
                if !masked.is_empty() {
                    status.hyperliquid_key_masked = masked;
                }
            }
            _ => {}
        }
    }
    status
}

pub async fn update_credentials(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(payload): Json<UpdateCredentialsPayload>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_manage_accounts_and_users() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "RBAC Denied: only SuperAdmin may modify exchange API credentials" })),
        )
            .into_response();
    }

    // 收口旧内存金库路由至统一持久化 `AccountRegistry`（Write-Through 落盘 + Hyperliquid L1 主钥物理阻断 + 集群通知）
    type LegacyCredentialMutation = (
        ExchangeId,
        Option<String>,
        Option<String>,
        Option<String>,
        bool,
    );
    let cleared = payload.clear_exchange;
    let mutations: [LegacyCredentialMutation; 6] = [
        (
            ExchangeId::Binance,
            payload.binance_key.clone(),
            payload.binance_secret.clone(),
            None,
            cleared == Some(ExchangeId::Binance),
        ),
        (
            ExchangeId::Okx,
            payload.okx_key.clone(),
            payload.okx_secret.clone(),
            payload.okx_passphrase.clone(),
            cleared == Some(ExchangeId::Okx),
        ),
        (
            ExchangeId::Bybit,
            payload.bybit_key.clone(),
            payload.bybit_secret.clone(),
            None,
            cleared == Some(ExchangeId::Bybit),
        ),
        (
            ExchangeId::Astralx,
            payload.astralx_key.clone(),
            payload.astralx_secret.clone(),
            None,
            cleared == Some(ExchangeId::Astralx),
        ),
        (
            ExchangeId::Hotcoin,
            payload.hotcoin_key.clone(),
            payload.hotcoin_secret.clone(),
            None,
            cleared == Some(ExchangeId::Hotcoin),
        ),
        (
            ExchangeId::Hyperliquid,
            payload.hyperliquid_key.clone(),
            payload.hyperliquid_secret.clone(),
            None,
            cleared == Some(ExchangeId::Hyperliquid),
        ),
    ];

    let mut touched_account_ids: Vec<String> = Vec::new();
    for (ex, raw_k, raw_s, raw_p, clear_this) in mutations {
        let has_input = clear_this
            || raw_k.as_deref().is_some_and(|s| !s.trim().is_empty())
            || raw_s.as_deref().is_some_and(|s| !s.trim().is_empty())
            || raw_p.as_deref().is_some_and(|s| !s.trim().is_empty());
        if !has_input {
            continue;
        }
        let existing = engine
            .account_registry
            .primary_for_exchange(ex)
            .or_else(|| {
                engine
                    .account_registry
                    .list()
                    .into_iter()
                    .find(|a| a.exchange == ex)
            });
        let default_fees = crate::execution::live::default_venue_fee_profile(ex);
        let upsert_req = crate::accounts::UpsertAccountPayload {
            account_id: existing
                .as_ref()
                .map(|a| a.account_id.clone())
                .unwrap_or_else(|| format!("{}-primary", ex.as_str())),
            label: existing
                .as_ref()
                .map(|a| a.label.clone())
                .unwrap_or_else(|| format!("{} Primary Vault Account", ex.as_str().to_uppercase())),
            exchange: ex,
            enabled: existing.as_ref().map(|a| a.enabled).unwrap_or(true),
            environment: existing
                .as_ref()
                .map(|a| {
                    if clear_this {
                        crate::accounts::AccountEnvironment::LocalPaper
                    } else if a.environment == crate::accounts::AccountEnvironment::LocalPaper {
                        crate::accounts::AccountEnvironment::Mainnet
                    } else {
                        a.environment
                    }
                })
                .unwrap_or(if clear_this {
                    crate::accounts::AccountEnvironment::LocalPaper
                } else {
                    crate::accounts::AccountEnvironment::Mainnet
                }),
            margin_mode: existing
                .as_ref()
                .map(|a| a.margin_mode)
                .unwrap_or(crate::accounts::AccountMarginMode::UnifiedTradingAccount),
            vip_tier: existing
                .as_ref()
                .map(|a| a.vip_tier.clone())
                .unwrap_or_else(|| "VIP0".to_string()),
            spot_maker_bps: existing
                .as_ref()
                .map(|a| a.spot_maker_bps)
                .unwrap_or_else(|| default_fees.spot_maker_bps.unwrap_or(Decimal::TEN)),
            spot_taker_bps: existing
                .as_ref()
                .map(|a| a.spot_taker_bps)
                .unwrap_or_else(|| default_fees.spot_taker_bps.unwrap_or(Decimal::TEN)),
            perp_maker_bps: existing
                .as_ref()
                .map(|a| a.perp_maker_bps)
                .unwrap_or_else(|| default_fees.perp_maker_bps.unwrap_or(Decimal::TWO)),
            perp_taker_bps: existing
                .as_ref()
                .map(|a| a.perp_taker_bps)
                .unwrap_or_else(|| default_fees.perp_taker_bps.unwrap_or(Decimal::from(5))),
            platform_token_fee_discount: existing
                .as_ref()
                .is_some_and(|a| a.platform_token_fee_discount),
            max_orders_per_sec: existing.as_ref().map(|a| a.max_orders_per_sec).unwrap_or(10),
            rest_weight_per_min: existing
                .as_ref()
                .map(|a| a.rest_weight_per_min)
                .unwrap_or(1200),
            raw_api_key: raw_k,
            raw_api_secret: raw_s,
            raw_passphrase: raw_p,
            clear_credentials: clear_this,
        };
        match engine
            .account_registry
            .upsert_cas(upsert_req, existing.as_ref().map(|a| a.version))
        {
            Ok(acc) => {
                if !clear_this && acc.has_api_credentials() {
                    touched_account_ids.push(acc.account_id);
                }
            }
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
        }
    }

    if let Some(ex) = cleared {
        let clear_payload = UpdateCredentialsPayload {
            clear_exchange: Some(ex),
            ..Default::default()
        };
        engine.credential_vault.update(clear_payload);
    }
    // 严禁直接调用 credential_vault.update(payload) 绕过 Default-Closed 注入未核验明文密钥！
    engine.sync_registry_credentials_to_vault();
    let _ = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    if !touched_account_ids.is_empty() {
        let bg_engine = engine.clone();
        tokio::spawn(async move {
            for acc_id in touched_account_ids {
                let _ = bg_engine.probe_account_region(&acc_id).await;
                let _ = bg_engine
                    .account_registry
                    .verify_account_credential_report(&acc_id)
                    .await;
            }
            bg_engine.sync_registry_credentials_to_vault();
            let _ = bg_engine.reconcile_subscriptions();
            bg_engine.fleet.notify_control_change();
            bg_engine.sync_account_fees_to_runtime_and_workers();
            bg_engine.publish_rcu_snapshot();
        });
    }
    let status = build_registry_backed_masked_credential_status(&engine);

    let summary = if let Some(ex) = cleared {
        format!("Cleared persisted API credentials for {}", ex)
    } else {
        format!(
            "Persisted exchange API credentials via unified AccountRegistry (binance={}, okx={}, bybit={}, astralx={}, hotcoin={}, hyperliquid={})",
            status.binance_configured,
            status.okx_configured,
            status.bybit_configured,
            status.astralx_configured,
            status.hotcoin_configured,
            status.hyperliquid_configured
        )
    };

    engine.audit_store.record(
        sess.username,
        "security",
        "update_credentials",
        summary,
        engine.config_mgr.version(),
    );

    Json(json!({
        "ok": true,
        "credentials": status,
        "accounts": engine.account_registry.list(),
        "message": "Exchange API credentials persisted via unified AccountRegistry governance"
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct SetBalancePayload {
    pub exchange: ExchangeId,
    pub asset: String,
    pub amount: Decimal,
}

pub async fn set_wallet_balance(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(payload): Json<SetBalancePayload>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if engine.config_mgr.get().execution_mode == ExecutionMode::Live {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "Live Mode Safety Gate: manual synthetic wallet balance mutation is prohibited while execution_mode is 'live'"
            })),
        )
            .into_response();
    }
    if payload.amount < Decimal::ZERO {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "Balance amount cannot be negative" })),
        )
            .into_response();
    }

    let asset = payload.asset.trim().to_uppercase();
    engine
        .portfolio
        .set_spot_balance(payload.exchange, &asset, payload.amount);

    engine.audit_store.record(
        sess.username,
        "portfolio",
        "set_balance",
        format!(
            "Set {} {} balance to {}",
            payload.exchange, asset, payload.amount
        ),
        engine.config_mgr.version(),
    );

    Json(json!({
        "ok": true,
        "wallets": engine.portfolio.snapshot_wallets(&engine.store),
        "message": format!("Updated {} {} balance", payload.exchange, asset)
    }))
    .into_response()
}

pub async fn reset_paper_portfolio(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    payload: Option<Json<PaperConfig>>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if engine.config_mgr.get().execution_mode == ExecutionMode::Live {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "Live Mode Safety Gate: paper portfolio reset is prohibited while execution_mode is 'live'"
            })),
        )
            .into_response();
    }

    if let Some(Json(new_paper)) = payload {
        let _ = engine.config_mgr.update_with(false, |cfg| {
            cfg.paper = new_paper;
            Ok(())
        });
        let _ = engine.persist_sanitized_runtime_config_atomic();
    }

    let cfg = engine.config_mgr.get();
    engine
        .portfolio
        .reset_to_paper_config(&cfg.paper, &ExchangeId::ALL);
    engine.position_mgr.clear_all();

    engine.audit_store.record(
        sess.username,
        "portfolio",
        "reset_portfolio",
        format!(
            "Reset all paper exchange wallets (USDT={}, BTC={}, ETH={}, SOL={})",
            cfg.paper.initial_usdt,
            cfg.paper.initial_btc,
            cfg.paper.initial_eth,
            cfg.paper.initial_sol
        ),
        engine.config_mgr.version(),
    );

    Json(json!({
        "ok": true,
        "wallets": engine.portfolio.snapshot_wallets(&engine.store),
        "message": "Paper trading wallets & perp hedges reset"
    }))
    .into_response()
}

pub async fn clear_telemetry(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    engine.clear_telemetry_history();
    engine.audit_store.record(
        sess.username,
        "operations",
        "clear_telemetry",
        "Cleared runtime PnL curve and execution telemetry buffer",
        engine.config_mgr.version(),
    );
    Json(json!({ "ok": true, "message": "Execution history and PnL counters reset" }))
        .into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct ExportTicketQuery {
    pub ticket: Option<String>,
}

pub async fn export_executions_csv(
    headers: HeaderMap,
    Query(q): Query<ExportTicketQuery>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let tok = q.ticket.or_else(|| extract_provided_token(&headers));
    if let Err(err) = resolve_token_session(tok.as_deref(), &engine) {
        return err.into_response();
    }
    let csv = engine.export_executions_csv();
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

pub async fn get_audit_logs(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "entries": engine.audit_store.recent_entries()
    }))
    .into_response()
}
