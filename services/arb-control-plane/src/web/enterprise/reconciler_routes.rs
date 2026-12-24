//! 管控面内部对账守护进程（`arb-reconciler`）专用 v2 HKDF `Reconciler` 角色签名 + `AW3\x01` Wire v3 二进制 RPC 路由。

use axum::body::Bytes;

use super::cluster_fleet_routes::verify_internal_v2_request;
use super::*;

pub const RECONCILER_TARGETS_PATH: &str = "/api/v1/cluster/internal/reconciler/targets";
pub const RECONCILER_REPORT_PATH: &str = "/api/v1/cluster/internal/reconciler/report";
pub const RECONCILER_WIRE_V3_CONTENT_TYPE: &str = "application/x-arbitrageos-wire-v3";

/// 供 `arb-reconciler` 拉取当前已启用实盘/测试网账户同步目标与增量结算窗口：
/// 强制校验 `ClusterPrincipalRole::Reconciler` 角色签名、对私钥执行主体绑定 AES-256-GCM 封装，并以 `AW3\x01` Wire v3 二进制帧返回。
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
    let payload = engine.build_reconciler_targets_for_principal(&reconciler_id);
    let seq = crate::web::cluster_stream::next_wire_v3_seq();
    match crate::types::encode_wire_v3_typed(&payload, seq, 0, chrono::Utc::now().timestamp_millis())
    {
        Ok(bytes) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, RECONCILER_WIRE_V3_CONTENT_TYPE)],
            bytes,
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("Wire v3 encode failed: {err}") })),
        )
            .into_response(),
    }
}

/// 接收 `arb-reconciler` 以 `AW3\x01` Wire v3 二进制帧上报的六所实仓账本、增量已实现结算与现货余额（物理拒绝明文 JSON 降级）。
pub async fn internal_reconciler_report(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    body: Bytes,
) -> impl IntoResponse {
    if let Err(resp) = verify_internal_v2_request(
        &headers,
        &engine,
        crate::types::ClusterPrincipalRole::Reconciler,
        "POST",
        RECONCILER_REPORT_PATH,
        &body,
    ) {
        return resp;
    }
    if body.len() < crate::types::WIRE_V3_MAGIC.len()
        || body[..4] != crate::types::WIRE_V3_MAGIC
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "Strict AW3\\x01 Wire v3 binary frame required; plaintext JSON fallback is disabled"
            })),
        )
            .into_response();
    }
    let Some(decoded) = crate::types::decode_wire_v3_typed::<
        crate::execution::exchange_ledger::ReconcilerReportRequest,
    >(&body) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "Invalid or corrupted AW3\\x01 Wire v3 ReconcilerReportRequest frame"
            })),
        )
            .into_response();
    };
    let ack = engine.ingest_reconciler_report(decoded.payload).await;
    let seq = crate::web::cluster_stream::next_wire_v3_seq();
    match crate::types::encode_wire_v3_typed(
        &ack,
        seq,
        decoded.seq_id,
        chrono::Utc::now().timestamp_millis(),
    ) {
        Ok(bytes) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, RECONCILER_WIRE_V3_CONTENT_TYPE)],
            bytes,
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("Wire v3 ack encode failed: {err}") })),
        )
            .into_response(),
    }
}
