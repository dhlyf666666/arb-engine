//! 企业管控面与内部集群路由模块树：按身份安全、账户与目录、策略与规则、财资与风控、集群与节点调度五大业务域单一职责拆分。

use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

use crate::accounts::UpsertAccountPayload;
use crate::backtest::BacktestRequest;
use crate::catalog::{CatalogFilterQuery, InstrumentSpec};
use crate::engine::ArbitrageEngine;
use crate::risk::MasterRiskCeiling;
use crate::rules::{
    InstanceLifecycleStage, RuleAndInstanceEngine, StrategyInstance, SymbolRoutingRule,
};
use crate::security::{AdminLoginOutcome, UserRole, UserSession};
use crate::subscription::SubscriptionGovernorConfig;
use crate::types::{ExchangeId, InstrumentType};
use crate::web::admin::{
    build_role_permissions_json, extract_provided_token, require_mutation_session,
    require_risk_officer_session, require_super_admin_session, require_trading_operator_session,
    resolve_request_session,
};

const BENCHMARK_MAX_PAIRS: usize = 2_000;
const BENCHMARK_MAX_STRATEGIES: usize = 250;
const BENCHMARK_MAX_SHARDS: usize = 32;
const BENCHMARK_MAX_BURST_TICKS: u64 = 250_000;

/// 提取已经过对端可信代理校验的客户端来源 IP 作用域（仅当对端为本机回环或显式开启 `ARB_TRUST_PROXY_HEADERS=true` 时采信转发头）。
fn extract_client_ip_scope(headers: &HeaderMap) -> String {
    if let Some(verified) = headers
        .get("x-arb-verified-client-ip")
        .and_then(|v| v.to_str().ok())
    {
        let trimmed = verified.trim();
        if !trimmed.is_empty() {
            return trimmed.chars().take(64).collect();
        }
    }
    if let Some(real_ip) = headers.get("x-real-ip").and_then(|v| v.to_str().ok()) {
        let trimmed = real_ip.trim();
        if !trimmed.is_empty() {
            return trimmed.chars().take(64).collect();
        }
    }
    if let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        if let Some(first) = xff.split(',').next() {
            let trimmed = first.trim();
            if !trimmed.is_empty() {
                return trimmed.chars().take(64).collect();
            }
        }
    }
    "local".to_string()
}


pub mod account_catalog_routes;
pub mod auth_routes;
pub mod cluster_fleet_routes;
pub mod kline_lab_routes;
pub mod reconciler_routes;
pub mod strategy_routes;
pub mod treasury_risk_routes;

pub use account_catalog_routes::*;
pub use reconciler_routes::*;
pub use auth_routes::*;
pub use cluster_fleet_routes::*;
pub use kline_lab_routes::*;
pub use strategy_routes::*;
pub use treasury_risk_routes::*;
