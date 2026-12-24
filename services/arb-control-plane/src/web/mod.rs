pub mod admin;
pub mod cluster_stream;
pub mod desk_read_model;
pub mod enterprise;
pub mod ws_scope;

use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tower_http::cors::CorsLayer;

use crate::engine::ArbitrageEngine;
use crate::market::simulator::InjectedScenario;
use crate::types::{ExchangeId, StrategyKind};
use crate::web::admin::{
    extract_provided_token, require_mutation_session, require_trading_operator_session,
    resolve_request_session, resolve_token_session,
};

#[derive(Debug, Deserialize)]
pub struct PauseRequest {
    pub paused: bool,
}

#[derive(Debug, Deserialize)]
pub struct StrategyToggleRequest {
    pub strategy: StrategyKind,
    pub enabled: bool,
}

#[derive(Debug, Deserialize)]
pub struct CircuitBreakerRequest {
    pub action: String,
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct InjectScenarioRequest {
    pub scenario: String,
}

#[derive(Debug, Default, Deserialize)]
pub struct WsAuthQuery {
    pub token: Option<String>,
    pub ticket: Option<String>,
    #[serde(default)]
    pub view: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ControlAck {
    pub ok: bool,
    pub message: String,
}

/// 清洗非可信直连对端伪造的 `X-Forwarded-For` / `X-Real-IP` 请求头，并统一注入安全响应头。
async fn security_headers_middleware(
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    req.headers_mut().remove("x-arb-verified-client-ip");
    req.headers_mut().remove("x-arb-external-peer");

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
        if !peer_ip.is_loopback() {
            let _ = req.headers_mut().insert(
                "x-arb-external-peer",
                axum::http::HeaderValue::from_static("1"),
            );
        }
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

/// 统计所有 HTTP API 请求的耗时、慢请求与服务端 5xx 错误（跳过长连接 `/ws` 升级请求）。
async fn http_observability_middleware(
    State(engine): State<ArbitrageEngine>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let path = req.uri().path().to_string();
    if path == "/ws" {
        return next.run(req).await;
    }
    let method = req.method().as_str().to_string();
    let started = std::time::Instant::now();
    let res = next.run(req).await;
    let elapsed_ms = started.elapsed().as_millis() as u64;
    engine
        .observability
        .record_http_response(&method, &path, res.status().as_u16(), elapsed_ms);
    res
}

/// 根据环境变量 `ARB_ALLOWED_ORIGINS` 构建跨域白名单策略；未显式指定时保持开发与默认部署兼容。
fn build_cors_layer() -> CorsLayer {
    use axum::http::{header, HeaderValue, Method};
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
                .allow_methods([
                    Method::GET,
                    Method::POST,
                    Method::PUT,
                    Method::DELETE,
                    Method::OPTIONS,
                ])
                .allow_headers([
                    header::AUTHORIZATION,
                    header::CONTENT_TYPE,
                    header::ACCEPT,
                    axum::http::HeaderName::from_static("x-admin-token"),
                ]);
        }
    }
    CorsLayer::permissive()
}
/// Builds the **Enterprise `Admin-API` & Cluster Fleet Coordinator Router** (`arb-admin-api` `:8080`).
/// Enforces real PBKDF2-authenticated Bearer sessions (`Viewer` accounts rejected from Admin login!).
pub fn build_router(engine: ArbitrageEngine) -> Router {
    Router::new()
        .route("/", get(api_control_discovery))
        .route("/ws", get(ws_handler))
        // Observability & Prometheus OpenMetrics
        .route("/metrics", get(enterprise::prometheus_metrics))
        .route("/api/health", get(api_health))
        .route(
            "/api/health/diagnostics",
            get(enterprise::get_runtime_diagnostics_public),
        )
        .route(
            "/api/admin/diagnostics",
            get(enterprise::get_runtime_diagnostics_admin),
        )
        .route("/api/state", get(api_state))
        // Enterprise Auth, Password Lifecycle, RBAC Users & Active Session Governance
        .route("/api/auth/status", get(admin::api_auth_status))
        .route("/api/auth/me", get(admin::api_auth_status))
        .route("/api/auth/login", post(enterprise::api_login))
        .route(
            "/api/auth/passkey/login/options",
            post(enterprise::api_passkey_login_options),
        )
        .route(
            "/api/auth/passkey/login/verify",
            post(enterprise::api_passkey_login_verify),
        )
        .route("/api/auth/passkey/list", get(enterprise::api_passkey_list))
        .route(
            "/api/auth/passkey/register/options",
            post(enterprise::api_passkey_register_options),
        )
        .route(
            "/api/auth/passkey/register/verify",
            post(enterprise::api_passkey_register_verify),
        )
        .route(
            "/api/auth/passkey/:credential_id",
            delete(enterprise::api_passkey_delete),
        )
        .route(
            "/api/auth/totp/verify",
            post(enterprise::api_verify_totp_challenge),
        )
        .route("/api/auth/logout", post(enterprise::api_logout))
        .route("/api/auth/ws-ticket", post(enterprise::issue_ws_ticket))
        .route(
            "/api/auth/change-password",
            post(enterprise::api_change_password),
        )
        .route(
            "/api/admin/users",
            get(enterprise::get_rbac_users).post(enterprise::upsert_rbac_user),
        )
        .route(
            "/api/admin/users/:username",
            delete(enterprise::delete_rbac_user),
        )
        .route(
            "/api/admin/users/:username/reset-password",
            post(enterprise::admin_reset_user_password),
        )
        .route(
            "/api/admin/users/:username/reset-totp",
            post(enterprise::admin_reset_user_totp),
        )
        .route("/api/admin/sessions", get(enterprise::list_active_sessions))
        .route(
            "/api/admin/sessions/:id",
            delete(enterprise::revoke_active_session),
        )
        // Cluster Runtime Controls (propagated across all leased `arb-worker` nodes)
        .route("/api/control/pause", post(api_pause))
        .route("/api/control/strategy", post(api_toggle_strategy))
        .route("/api/control/circuit-breaker", post(api_circuit_breaker))
        .route(
            "/api/control/trip-circuit-breaker",
            post(api_trip_circuit_breaker_direct),
        )
        .route(
            "/api/control/reset-circuit-breaker",
            post(api_reset_circuit_breaker_direct),
        )
        .route("/api/sim/inject", post(api_sim_inject))
        // Distributed Worker Fleet & Strategy Placement Scheduler APIs
        .route("/api/admin/fleet", get(enterprise::get_admin_fleet))
        .route(
            "/api/admin/fleet/assign",
            post(enterprise::assign_strategy_to_worker),
        )
        .route(
            "/api/admin/fleet/nodes/:id/drain",
            post(enterprise::drain_or_resume_worker_node),
        )
        .route(
            "/api/admin/fleet/nodes/:id/failover-drill",
            post(enterprise::trigger_worker_failover_drill),
        )
        .route(
            "/api/admin/fleet/policy",
            put(enterprise::update_fleet_policy_api),
        )
        // Internal Cluster Authenticated RPC (`arb-worker` & standalone `arb-desk-api`)
        .route(
            "/api/v1/cluster/internal/register",
            post(enterprise::internal_worker_register),
        )
        .route(
            "/api/v1/cluster/internal/heartbeat",
            post(enterprise::internal_worker_heartbeat),
        )
        .route(
            "/api/v1/cluster/internal/telemetry",
            post(enterprise::internal_worker_telemetry),
        )
        .route(
            "/api/v1/cluster/internal/stream",
            get(cluster_stream::internal_worker_stream_ws),
        )
        .route(
            "/api/v1/cluster/internal/auth-verify",
            post(enterprise::internal_desk_auth_verify),
        )
        .route(
            "/api/v1/cluster/internal/desk-totp-verify",
            post(enterprise::internal_desk_totp_verify),
        )
        .route(
            "/api/v1/cluster/internal/reconciler/targets",
            get(enterprise::internal_reconciler_targets),
        )
        .route(
            "/api/v1/cluster/internal/reconciler/report",
            post(enterprise::internal_reconciler_report),
        )
        .route(
            "/api/v1/cluster/internal/passkey/login/options",
            post(enterprise::internal_desk_passkey_login_options),
        )
        .route(
            "/api/v1/cluster/internal/passkey/login/verify",
            post(enterprise::internal_desk_passkey_login_verify),
        )
        .route(
            "/api/v1/cluster/internal/passkey/list",
            post(enterprise::internal_desk_passkey_list),
        )
        .route(
            "/api/v1/cluster/internal/passkey/register/options",
            post(enterprise::internal_desk_passkey_register_options),
        )
        .route(
            "/api/v1/cluster/internal/passkey/register/verify",
            post(enterprise::internal_desk_passkey_register_verify),
        )
        .route(
            "/api/v1/cluster/internal/passkey/delete",
            post(enterprise::internal_desk_passkey_delete),
        )
        .route(
            "/api/v1/cluster/internal/user-status/:username",
            get(enterprise::internal_desk_user_status),
        )
        .route(
            "/api/v1/cluster/internal/desk-strategy-records",
            get(enterprise::internal_desk_strategy_records),
        )
        .route(
            "/api/v1/cluster/internal/desk-snapshot",
            get(enterprise::internal_desk_snapshot),
        )
        .route(
            "/api/v1/cluster/internal/desk-stream",
            get(cluster_stream::internal_desk_stream_ws),
        )
        .route(
            "/api/v1/cluster/internal/desk-executions.csv",
            get(enterprise::internal_desk_executions_csv),
        )
        // Enterprise Domain APIs
        .route(
            "/api/admin/accounts",
            get(enterprise::list_accounts).put(enterprise::upsert_account),
        )
        .route(
            "/api/admin/accounts/:id",
            delete(enterprise::delete_account),
        )
        .route(
            "/api/admin/accounts/test-credentials",
            post(enterprise::test_account_credentials),
        )
        .route(
            "/api/admin/accounts/:id/diagnostics",
            post(enterprise::diagnose_account),
        )
        .route("/api/admin/strategy-records", get(enterprise::get_strategy_records))
        .route(
            "/api/admin/exchange-ledger",
            get(enterprise::get_admin_exchange_ledger),
        )
        .route(
            "/api/admin/exchange-ledger/sync",
            post(enterprise::sync_admin_exchange_ledger),
        )
        .route("/api/admin/catalog", get(enterprise::get_catalog))
        .route(
            "/api/admin/catalog/pairs",
            get(enterprise::search_catalog_pairs),
        )
        .route(
            "/api/admin/catalog/spec",
            put(enterprise::upsert_catalog_spec),
        )
        .route(
            "/api/admin/catalog/sync",
            post(enterprise::sync_catalog_live),
        )
        .route(
            "/api/admin/catalog/wallet-status",
            post(enterprise::set_wallet_transfer_status),
        )
        .route(
            "/api/admin/rules",
            get(enterprise::list_rules)
                .put(enterprise::upsert_rule)
                .delete(enterprise::delete_rule),
        )
        .route(
            "/api/admin/instances",
            get(enterprise::list_instances)
                .post(enterprise::create_instance_api)
                .put(enterprise::upsert_instance),
        )
        .route(
            "/api/admin/rules/instances",
            get(enterprise::list_instances)
                .post(enterprise::create_instance_api)
                .put(enterprise::upsert_instance),
        )
        .route(
            "/api/admin/instances/:id",
            delete(enterprise::delete_instance),
        )
        .route(
            "/api/admin/instances/:id/runtime",
            get(enterprise::get_instance_runtime_detail),
        )
        .route(
            "/api/admin/instances/:id/toggle",
            post(enterprise::toggle_instance_enabled),
        )
        .route(
            "/api/admin/instances/:id/pause-new-orders",
            post(enterprise::set_instance_pause_new_orders_api),
        )
        .route(
            "/api/admin/instances/:id/close-positions",
            post(enterprise::close_instance_positions),
        )
        .route(
            "/api/admin/instances/:id/sell-spot",
            post(enterprise::sell_instance_spot),
        )
        .route(
            "/api/admin/instances/:id/bind-calibration",
            post(enterprise::bind_instance_calibration_api),
        )
        .route(
            "/api/admin/quant/validation-store",
            get(enterprise::get_validation_store_api),
        )
        .route(
            "/api/admin/quant/validation-store/runs/execute",
            post(enterprise::execute_validation_run_api),
        )
        .route(
            "/api/admin/quant/validation-store/models",
            post(enterprise::register_validation_model_api),
        )
        .route(
            "/api/admin/quant/validation-store/models/:model_hash/revoke",
            post(enterprise::revoke_validation_model_api),
        )
        .route(
            "/api/admin/quant/validation-store/cost-models/harvest",
            post(enterprise::harvest_cost_model_api),
        )
        .route(
            "/api/admin/quant/validation-store/cost-models/bootstrap-public-prior",
            post(enterprise::bootstrap_public_prior_cost_model_api),
        )
        .route(
            "/api/admin/presets/:template_id/instantiate",
            post(enterprise::instantiate_preset),
        )
        .route(
            "/api/admin/opportunities/algorithm-stats",
            get(enterprise::get_algorithm_opportunity_stats),
        )
        .route(
            "/api/admin/strategies/deploy-observation-matrix",
            post(enterprise::deploy_observation_matrix),
        )
        .route(
            "/api/admin/quant/feature-store",
            get(enterprise::get_quant_feature_store),
        )
        .route(
            "/api/admin/quant/lake/presign",
            get(enterprise::presign_lake_object_download),
        )
        .route(
            "/api/admin/quant/auto-train",
            post(enterprise::trigger_quant_auto_train),
        )
        .route(
            "/api/v1/cluster/internal/data-node/heartbeat",
            post(enterprise::internal_data_node_heartbeat),
        )
        .route(
            "/api/v1/cluster/internal/data-node/promoted-model",
            post(enterprise::internal_data_node_promoted_model),
        )
        .route(
            "/api/v1/cluster/internal/data-node/canary-calibration",
            post(enterprise::internal_data_node_canary_calibration),
        )
        .route(
            "/api/admin/quant/feature-store/download/:file_name",
            get(enterprise::download_quant_parquet_file),
        )
        .route(
            "/api/admin/subscriptions",
            get(enterprise::get_subscriptions),
        )
        .route(
            "/api/admin/subscriptions/config",
            put(enterprise::update_subscription_governor),
        )
        .route("/api/admin/treasury", get(enterprise::get_treasury))
        .route(
            "/api/admin/treasury/internal-transfer",
            post(enterprise::execute_internal_wallet_transfer_api),
        )
        .route(
            "/api/admin/treasury/transfer",
            post(enterprise::initiate_treasury_transfer),
        )
        .route(
            "/api/admin/treasury/transfer/:id/settle",
            post(enterprise::settle_treasury_transfer),
        )
        .route(
            "/api/admin/treasury/macro-hedge/sync",
            post(enterprise::sync_macro_hedge),
        )
        .route(
            "/api/admin/treasury/macro-hedge",
            delete(enterprise::clear_macro_hedge),
        )
        .route(
            "/api/admin/treasury/reconcile",
            post(enterprise::reconcile_treasury_ledger),
        )
        .route(
            "/api/admin/treasury/hlp-vault",
            get(enterprise::get_hlp_vault),
        )
        .route(
            "/api/admin/treasury/hlp-vault/refresh",
            post(enterprise::refresh_hlp_vault),
        )
        .route(
            "/api/admin/treasury/hlp-vault/sync",
            post(enterprise::refresh_hlp_vault),
        )
        .route(
            "/api/admin/treasury/hlp-vault/transfer",
            post(enterprise::transfer_hlp_vault),
        )
        .route(
            "/api/admin/oms/dust/sweep",
            post(enterprise::sweep_oms_dust),
        )
        .route(
            "/api/admin/oms/waterfall",
            get(enterprise::get_pnl_waterfall),
        )
        .route("/api/admin/backtest/run", post(enterprise::run_backtest))
        .route(
            "/api/admin/kline-lab/overview",
            get(enterprise::get_kline_lab_overview),
        )
        .route(
            "/api/admin/kline-lab/run-screening",
            post(enterprise::run_kline_screening_api),
        )
        .route(
            "/api/admin/kline-lab/trials/seed-verified-24",
            post(enterprise::seed_and_sync_kline_trials_api),
        )
        .route(
            "/api/admin/kline-lab/trials/promote",
            post(enterprise::promote_kline_candidate_api),
        )
        .route(
            "/api/admin/kline-lab/promote-live",
            post(enterprise::promote_kline_to_oms_live_api),
        )
        .route(
            "/api/admin/kline-lab/demote-paper",
            post(enterprise::demote_kline_to_paper_api),
        )
        .route(
            "/api/admin/kline-lab/trials/:id/toggle",
            post(enterprise::toggle_kline_trial_api),
        )
        .route(
            "/api/admin/kline-lab/trials/:id/close",
            post(enterprise::close_kline_trial_api),
        )
        .route(
            "/api/admin/kline-lab/pinescript/:id",
            get(enterprise::get_kline_pinescript_api),
        )
        .route("/api/admin/decay", get(enterprise::get_alpha_decay))
        .route(
            "/api/admin/risk/ceiling",
            get(enterprise::get_risk_ceiling).put(enterprise::update_risk_ceiling),
        )
        .route(
            "/api/admin/risk/isolate-venue",
            post(enterprise::isolate_venue),
        )
        .route(
            "/api/admin/config/versions",
            get(enterprise::list_config_versions),
        )
        .route(
            "/api/admin/config/rollback/:version",
            post(enterprise::rollback_config_version),
        )
        // v2.0 Cluster Sharding, Strategy Fault Sandbox & 500-Pair Stress Benchmark APIs
        .route("/api/admin/cluster", get(enterprise::get_cluster_runtime))
        .route(
            "/api/admin/cluster/shards",
            put(enterprise::resize_cluster_shards_api),
        )
        .route(
            "/api/admin/cluster/sandbox/:id/reset",
            post(enterprise::reset_strategy_sandbox),
        )
        .route(
            "/api/admin/cluster/fault-drill",
            post(enterprise::trigger_sandbox_fault_drill),
        )
        .route(
            "/api/admin/cluster/benchmark",
            post(enterprise::run_cluster_stress_benchmark),
        )
        // Core System Config, Read-Only Storage Status, Vault, Positions, Alerts & Audit Trail
        .route("/api/admin/config", get(admin::get_admin_config))
        .route(
            "/api/admin/database/status",
            get(admin::get_database_status),
        )
        .route(
            "/api/admin/config/strategies",
            put(admin::update_strategies_config),
        )
        .route(
            "/api/admin/config/exchanges",
            put(admin::update_exchanges_config),
        )
        .route("/api/admin/config/risk", put(admin::update_risk_config))
        .route("/api/admin/config/alerts", put(admin::update_alerts_config))
        .route(
            "/api/admin/config/import-toml",
            post(admin::import_toml_config),
        )
        .route("/api/admin/config/reset", post(admin::reset_factory_config))
        .route(
            "/api/admin/credentials",
            get(admin::get_credentials_status).put(admin::update_credentials),
        )
        .route(
            "/api/admin/positions/close-all",
            post(admin::close_all_positions_handler),
        )
        .route(
            "/api/admin/positions/:id/close",
            post(admin::close_position_handler),
        )
        .route(
            "/api/admin/positions/settle-funding",
            post(admin::settle_funding_handler),
        )
        .route(
            "/api/admin/portfolio/balance",
            post(admin::set_wallet_balance),
        )
        .route(
            "/api/admin/portfolio/rebalance",
            post(admin::execute_rebalance_handler),
        )
        .route(
            "/api/admin/portfolio/reset",
            post(admin::reset_paper_portfolio),
        )
        .route("/api/admin/executions", get(admin::query_sqlite_executions))
        .route("/api/admin/alerts/ack", post(admin::ack_all_alerts))
        .route("/api/admin/alerts/test", post(admin::send_test_alert))
        .route("/api/admin/telemetry", delete(admin::clear_telemetry))
        .route(
            "/api/admin/export/executions.csv",
            get(admin::export_executions_csv),
        )
        .route("/api/admin/audit-logs", get(admin::get_audit_logs))
        .layer(axum::middleware::from_fn_with_state(
            engine.clone(),
            http_observability_middleware,
        ))
        .layer(axum::middleware::from_fn(security_headers_middleware))
        .layer(build_cors_layer())
        .with_state(engine)
}

async fn api_control_discovery(State(engine): State<ArbitrageEngine>) -> impl IntoResponse {
    let fleet = engine.fleet.snapshot(&engine);
    Json(json!({
        "service": "arb-control-plane",
        "repository": "arb-engine",
        "version": env!("CARGO_PKG_VERSION"),
        "architecture": "2-repo-engine-and-console-isolated-suite",
        "auth_required": true,
        "online_workers": fleet.online_workers_count,
        "services": {
            "control_plane": fleet.admin_api_origin,
            "desk_api": fleet.desk_api_origin,
            "worker_internal_rpc": "/api/v1/cluster/internal/*"
        }
    }))
}

async fn api_health(State(engine): State<ArbitrageEngine>) -> impl IntoResponse {
    let cfg = engine.config_mgr.get();
    Json(json!({
        "status": "ok",
        "service": "arb-control-plane",
        "repository": "arb-engine",
        "version": env!("CARGO_PKG_VERSION"),
        "online_workers": engine.fleet.online_worker_count(),
        "config_version": engine.config_mgr.version(),
        "execution_mode": cfg.execution_mode,
        "feed_mode": cfg.feed_mode,
        "cluster_paused": engine.fleet.is_cluster_paused(),
        "circuit_breaker_active": engine.risk_engine.is_circuit_breaker_active(),
    }))
}

async fn api_state(headers: HeaderMap, State(engine): State<ArbitrageEngine>) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(engine.dashboard_snapshot()).into_response()
}

async fn api_pause(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<PauseRequest>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    engine.fleet.set_cluster_paused(req.paused);
    if !engine.is_worker_lease_mode() && engine.fleet.online_worker_count() == 0 {
        engine.set_paused(req.paused);
    }
    engine.persist_risk_governance_state();
    engine.fleet.notify_control_change();
    engine.audit_store.record(
        sess.username,
        "operations",
        if req.paused { "pause" } else { "resume" },
        if req.paused {
            "Paused cluster-wide automated order execution"
        } else {
            "Resumed cluster-wide automated order execution"
        },
        engine.config_mgr.version(),
    );
    engine.publish_rcu_snapshot();
    Json(ControlAck {
        ok: true,
        message: if req.paused {
            "Cluster automated trading paused".to_string()
        } else {
            "Cluster automated trading resumed".to_string()
        },
    })
    .into_response()
}

async fn api_toggle_strategy(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<StrategyToggleRequest>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if engine.config_mgr.get().execution_mode == crate::config::ExecutionMode::Live {
        return (
            StatusCode::FORBIDDEN,
            Json(ControlAck {
                ok: false,
                message: "Live Mode Safety Gate: legacy single-node strategy toggle is prohibited while execution_mode is 'live'; govern persistent StrategyInstances via /api/admin/instances".to_string(),
            }),
        )
            .into_response();
    }
    engine
        .strategy_engine
        .set_enabled(req.strategy, req.enabled);
    engine.audit_store.record(
        sess.username,
        "strategies",
        "toggle_strategy",
        format!("Set strategy {:?} enabled={}", req.strategy, req.enabled),
        engine.config_mgr.version(),
    );
    Json(ControlAck {
        ok: true,
        message: format!("Strategy {:?} set to {}", req.strategy, req.enabled),
    })
    .into_response()
}

async fn api_circuit_breaker(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<CircuitBreakerRequest>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match req.action.as_str() {
        "trip" => {
            let reason = req
                .reason
                .unwrap_or_else(|| "Manual operator kill-switch".to_string());
            engine.risk_engine.trip_circuit_breaker(reason.clone());
            engine.persist_risk_governance_state();
            engine.fleet.enqueue_emergency_kill_switch_all(true, &reason);
            engine.audit_store.record(
                sess.username,
                "risk",
                "trip_circuit_breaker",
                format!("Tripped circuit breaker: {}", reason),
                engine.config_mgr.version(),
            );
            engine.publish_rcu_snapshot();
            (
                StatusCode::OK,
                Json(ControlAck {
                    ok: true,
                    message: "Circuit breaker tripped across cluster".to_string(),
                }),
            )
                .into_response()
        }
        "reset" => {
            if !sess.role.can_edit_risk_ceilings() {
                return (
                    StatusCode::FORBIDDEN,
                    Json(ControlAck {
                        ok: false,
                        message: "RBAC Denied: only RiskOfficer or SuperAdmin may reset a tripped circuit breaker".to_string(),
                    }),
                )
                    .into_response();
            }
            engine.risk_engine.reset_circuit_breaker();
            engine.persist_risk_governance_state();
            engine
                .fleet
                .enqueue_emergency_kill_switch_all(false, "Circuit breaker reset");
            engine.audit_store.record(
                sess.username,
                "risk",
                "reset_circuit_breaker",
                "Reset risk circuit breaker",
                engine.config_mgr.version(),
            );
            engine.publish_rcu_snapshot();
            (
                StatusCode::OK,
                Json(ControlAck {
                    ok: true,
                    message: "Circuit breaker reset".to_string(),
                }),
            )
                .into_response()
        }
        _ => (
            StatusCode::BAD_REQUEST,
            Json(ControlAck {
                ok: false,
                message: "Unknown action; expected 'trip' or 'reset'".to_string(),
            }),
        )
            .into_response(),
    }
}

#[derive(Debug, Default, Deserialize)]
struct OptionalReasonPayload {
    #[serde(default)]
    reason: Option<String>,
}

async fn api_trip_circuit_breaker_direct(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    payload: Option<Json<OptionalReasonPayload>>,
) -> impl IntoResponse {
    let reason = payload.and_then(|Json(p)| p.reason);
    api_circuit_breaker(
        headers,
        State(engine),
        Json(CircuitBreakerRequest {
            action: "trip".to_string(),
            reason,
        }),
    )
    .await
}

async fn api_reset_circuit_breaker_direct(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    api_circuit_breaker(
        headers,
        State(engine),
        Json(CircuitBreakerRequest {
            action: "reset".to_string(),
            reason: None,
        }),
    )
    .await
}

async fn api_sim_inject(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<InjectScenarioRequest>,
) -> impl IntoResponse {
    let sess = match crate::web::admin::require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if engine.config_mgr.get().execution_mode == crate::config::ExecutionMode::Live {
        return (
            StatusCode::FORBIDDEN,
            Json(ControlAck {
                ok: false,
                message: "Live Mode Safety Gate: simulation scenario injection is strictly prohibited in Live mode".to_string(),
            }),
        )
            .into_response();
    }
    engine.risk_engine.clear_cooldown();
    engine.fleet.enqueue_sim_scenario(&req.scenario);
    engine.audit_store.record(
        sess.username,
        "simulation_drill",
        "inject_scenario",
        format!("Dispatched paper drill scenario '{}'", req.scenario),
        engine.config_mgr.version(),
    );
    match req.scenario.as_str() {
        "spatial" => {
            engine.sim_controller.inject(
                InjectedScenario::SpatialDislocation {
                    symbol: "ETH/USDT".to_string(),
                    cheap_exchange: ExchangeId::Binance,
                    rich_exchange: ExchangeId::Bybit,
                    spread_bps: dec!(38),
                },
                1_600,
            );
            (
                StatusCode::OK,
                Json(ControlAck {
                    ok: true,
                    message: "Dispatched 38 bps ETH/USDT cross-CEX spatial spread drill to execution fleet".to_string(),
                }),
            )
                .into_response()
        }
        "funding" => {
            engine.sim_controller.inject(
                InjectedScenario::FundingSpike {
                    symbol: "SOL/USDT".to_string(),
                    exchange: ExchangeId::Okx,
                    funding_rate_bps: dec!(6.8),
                },
                2_000,
            );
            (
                StatusCode::OK,
                Json(ControlAck {
                    ok: true,
                    message: "Dispatched +6.8 bps (74% APR) SOL/USDT funding spike drill to execution fleet"
                        .to_string(),
                }),
            )
                .into_response()
        }
        "triangular" => {
            engine.sim_controller.inject(
                InjectedScenario::TriangularDislocation {
                    exchange: ExchangeId::Binance,
                    cross_symbol: "ETH/BTC".to_string(),
                    discount_bps: dec!(45),
                },
                1_600,
            );
            (
                StatusCode::OK,
                Json(ControlAck {
                    ok: true,
                    message: "Dispatched 45 bps ETH/BTC triangular cycle drill to execution fleet"
                        .to_string(),
                }),
            )
                .into_response()
        }
        "rollback" => {
            engine.trigger_rollback_demo();
            (
                StatusCode::OK,
                Json(ControlAck {
                    ok: true,
                    message: "Dispatched Leg-2 fault + emergency rollback drill to execution fleet"
                        .to_string(),
                }),
            )
                .into_response()
        }
        "frozen_wallet_trap" => {
            engine.sim_controller.inject(
                InjectedScenario::SpatialDislocation {
                    symbol: "ETH/USDT".to_string(),
                    cheap_exchange: ExchangeId::Binance,
                    rich_exchange: ExchangeId::Okx,
                    spread_bps: dec!(220),
                },
                2_000,
            );
            (
                StatusCode::OK,
                Json(ControlAck {
                    ok: true,
                    message:
                        "Dispatched 220 bps fake-spread trap -> intercepted by Black-Swan Shield!"
                            .to_string(),
                }),
            )
                .into_response()
        }
        "wick_sniper" => {
            engine.sim_controller.inject(
                InjectedScenario::WickDislocation {
                    symbol: "SOL/USDT".to_string(),
                    target_exchange: ExchangeId::Astralx,
                    wick_drop_bps: dec!(320),
                },
                2_200,
            );
            (
                StatusCode::OK,
                Json(ControlAck {
                    ok: true,
                    message: "Dispatched -320 bps (3.2%) SOL/USDT AstralX flash wick drill to Dislocation Sniper worker!".to_string(),
                }),
            )
                .into_response()
        }
        _ => (
            StatusCode::BAD_REQUEST,
            Json(ControlAck {
                ok: false,
                message: "Unknown scenario".to_string(),
            }),
        )
            .into_response(),
    }
}

async fn ws_handler(
    headers: HeaderMap,
    Query(q): Query<WsAuthQuery>,
    ws: WebSocketUpgrade,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let tok = q
        .ticket
        .or(q.token)
        .or_else(|| extract_provided_token(&headers));
    let sess = match resolve_token_session(tok.as_deref(), &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let initial_view = ws_scope::normalize_view_id(q.view.as_deref());
    ws.on_upgrade(move |socket| stream_dashboard_ws(socket, engine, initial_view, sess))
        .into_response()
}

/// 带 5 秒硬超时保护的前端 WebSocket 帧发送器，防止慢消费者或僵尸半开连接永久阻塞推送协程。
async fn send_ws_frame_with_timeout(socket: &mut WebSocket, msg: Message) -> bool {
    const WS_SEND_TIMEOUT: Duration = Duration::from_secs(5);
    matches!(
        tokio::time::timeout(WS_SEND_TIMEOUT, socket.send(msg)).await,
        Ok(Ok(()))
    )
}

/// 处理客户端在已建立的 WebSocket 上发来的视图切换或关闭消息；返回 `false` 表示连接应正常终止。
async fn handle_client_ws_incoming(
    incoming: Option<Result<Message, axum::Error>>,
    socket: &mut WebSocket,
    engine: &ArbitrageEngine,
    cursor: &mut ws_scope::WsScopedCursor,
) -> bool {
    match incoming {
        Some(Ok(Message::Text(txt))) => {
            let Some(next_view) = ws_scope::parse_ws_subscribe_view(&txt) else {
                return true;
            };
            cursor.switch_view(next_view);
            let latest = engine.cluster.rcu_broadcaster.latest_cached_json();
            let now_ms = chrono::Utc::now().timestamp_millis();
            if let Some(payload) = cursor.build_immediate_frame_cached(
                &latest,
                &engine.scoped_ws_frame_cache,
                now_ms,
            ) {
                return send_ws_frame_with_timeout(socket, Message::Text(payload.to_string())).await;
            }
            true
        }
        Some(Ok(Message::Ping(payload))) => {
            send_ws_frame_with_timeout(socket, Message::Pong(payload)).await
        }
        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => false,
        _ => true,
    }
}

/// 判断会话吊销广播事件是否命中当前 WebSocket 关联会话；若通道滞后则回表复核该会话是否仍存活。
fn is_ws_session_revoked(
    rev: Result<crate::security::SessionRevocationEvent, tokio::sync::broadcast::error::RecvError>,
    sess: &crate::security::UserSession,
    engine: &ArbitrageEngine,
) -> bool {
    if sess.session_id == "sid-service-token" {
        return false;
    }
    match rev {
        Ok(crate::security::SessionRevocationEvent::SessionId(ref sid)) => sid == &sess.session_id,
        Ok(crate::security::SessionRevocationEvent::Username(ref uname)) => {
            uname.eq_ignore_ascii_case(&sess.username)
        }
        Ok(crate::security::SessionRevocationEvent::TokenHmac(_))
        | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => !engine
            .rbac
            .list_active_sessions()
            .iter()
            .any(|s| s.session_id == sess.session_id),
        Err(tokio::sync::broadcast::error::RecvError::Closed) => true,
    }
}

async fn stream_dashboard_ws(
    mut socket: WebSocket,
    engine: ArbitrageEngine,
    initial_view: Option<String>,
    sess: crate::security::UserSession,
) {
    let mut rcu_sub = engine.cluster.rcu_broadcaster.subscribe();
    let mut rev_rx = engine.rbac.subscribe_session_revocations();
    let mut cursor = ws_scope::WsScopedCursor::new(initial_view);

    let initial = engine.cluster.rcu_broadcaster.latest_cached_json();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let frame_age_ms = now_ms.saturating_sub(engine.last_rcu_publish_ms());
    if initial.is_empty() || frame_age_ms > 1_500 {
        engine.publish_rcu_snapshot();
    }
    let first_frame = engine.cluster.rcu_broadcaster.latest_cached_json();
    if let Some(payload) = cursor.build_immediate_frame_cached(
        &first_frame,
        &engine.scoped_ws_frame_cache,
        chrono::Utc::now().timestamp_millis(),
    ) {
        if !send_ws_frame_with_timeout(&mut socket, Message::Text(payload.to_string())).await {
            return;
        }
    }

    let mut heartbeat_ticker = tokio::time::interval(Duration::from_secs(1));
    heartbeat_ticker.tick().await;
    let fallback_ms = engine.config_mgr.get().server.ws_push_interval_ms.max(200) * 3;
    let mut fallback_ticker = tokio::time::interval(Duration::from_millis(fallback_ms));
    fallback_ticker.tick().await;

    loop {
        tokio::select! {
            rev = rev_rx.recv() => {
                if is_ws_session_revoked(rev, &sess, &engine) {
                    let _ = send_ws_frame_with_timeout(&mut socket, Message::Close(None)).await;
                    break;
                }
            }
            incoming = socket.recv() => {
                if !handle_client_ws_incoming(incoming, &mut socket, &engine, &mut cursor).await {
                    break;
                }
            }
            changed = rcu_sub.rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let frame = Arc::clone(&rcu_sub.rx.borrow_and_update());
                let now_ms = chrono::Utc::now().timestamp_millis();
                if let Some(payload) = cursor.build_periodic_frame_cached(
                    &frame,
                    &engine.scoped_ws_frame_cache,
                    now_ms,
                ) {
                    if !send_ws_frame_with_timeout(&mut socket, Message::Text(payload.to_string())).await {
                        break;
                    }
                }
            }
            _ = heartbeat_ticker.tick() => {
                let now_ms = chrono::Utc::now().timestamp_millis();
                if let Some(hb) = cursor.build_idle_heartbeat_if_due(
                    engine.boot_epoch_id(),
                    engine.last_rcu_snapshot_seq().max(1),
                    now_ms,
                ) {
                    if !send_ws_frame_with_timeout(&mut socket, Message::Text(hb.to_string())).await {
                        break;
                    }
                }
            }
            _ = fallback_ticker.tick() => {
                if engine.cluster.rcu_broadcaster.snapshot().frames_published_total <= 1 {
                    engine.publish_rcu_snapshot();
                }
            }
        }
    }
}
