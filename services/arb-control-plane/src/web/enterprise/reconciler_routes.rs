//! 管控面内部对账守护进程（`arb-reconciler`）专用 v2 HKDF `Reconciler` 角色签名 RPC 路由。

use axum::body::Bytes;

use super::cluster_fleet_routes::{verify_and_parse_internal_post, verify_internal_v2_request};
use super::*;

pub const RECONCILER_TARGETS_PATH: &str = "/api/v1/cluster/internal/reconciler/targets";
pub const RECONCILER_REPORT_PATH: &str = "/api/v1/cluster/internal/reconciler/report";

/// 供 `arb-reconciler` 拉取当前已启用实盘/测试网账户同步目标与增量结算窗口（强制校验 `ClusterPrincipalRole::Reconciler` 角色签名，并对 API Secret / Passphrase 执行主体身份绑定的 AES-256-GCM 密文封装）。
pub async fn internal_reconciler_targets(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let reconciler_id = match verify_internal_v2_request(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Reconciler,
        "GET",
        RECONCILER_TARGETS_PATH,
        b"",
    ) {
        Ok(principal) => principal,
        Err(resp) => return resp,
    };
    Json(engine.build_reconciler_targets_for_principal(&reconciler_id)).into_response()
}

/// 接收 `arb-reconciler` 异步采集完成的六所实仓账本、增量已实现结算与现货余额，并驱动组合敞口与风控对账。
pub async fn internal_reconciler_report(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: Bytes,
) -> impl IntoResponse {
    let req: crate::execution::exchange_ledger::ReconcilerReportRequest =
        match verify_and_parse_internal_post(
            &headers,
            &engine,
            crate::types::ClusterPrincipalRole::Reconciler,
            RECONCILER_REPORT_PATH,
            &body,
        ) {
            Ok(parsed) => parsed,
            Err(resp) => return resp,
        };
    let ack = engine.ingest_reconciler_report(req).await;
    Json(ack).into_response()
}
