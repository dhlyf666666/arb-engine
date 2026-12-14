use arb_types::{sign_cluster_request_v2, ClusterPrincipalRole, ClusterSignedHeaders};
use clap::Parser;
use std::env;

/// 观测端在集群 v2 角色隔离认证协议中的固定节点身份标识。
pub const DESK_CLUSTER_INSTANCE_ID: &str = "arb-desk-api";
pub const DESK_SESSION_TTL_MS: i64 = 86_400_000;
pub const DESK_WS_TICKET_TTL_MS: i64 = 30_000;

#[derive(Debug, Clone, Parser)]
#[command(
    name = "arb-desk-api",
    version = "4.0.0",
    about = "ArbitrageOS v4.0 Standalone Read-Only Observation Desk API Service (:8081)"
)]
pub struct DeskCliArgs {
    #[arg(long, default_value = "0.0.0.0")]
    pub host: String,

    #[arg(long, default_value_t = 8081)]
    pub port: u16,

    #[arg(long, default_value = "http://127.0.0.1:8080")]
    pub admin_upstream: String,

    #[arg(long, default_value_t = false)]
    pub allow_insecure_http: bool,
}

/// 校验非回环控制面上游地址必须启用 `https://` 传输加密。
pub fn validate_upstream_transport(upstream_url: &str, allow_insecure: bool) -> anyhow::Result<()> {
    let allow_env = env::var("ARB_ALLOW_INSECURE_CLUSTER_HTTP")
        .ok()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    if allow_insecure || allow_env || upstream_url.trim().is_empty() {
        return Ok(());
    }
    let parsed = url::Url::parse(upstream_url.trim())?;
    let host = parsed.host_str().unwrap_or_default().to_lowercase();
    let is_loopback = matches!(host.as_str(), "127.0.0.1" | "localhost" | "::1" | "[::1]");
    if !is_loopback && parsed.scheme() != "https" {
        anyhow::bail!(
            "Security Policy: non-loopback admin_upstream '{}' must use https://",
            upstream_url
        );
    }
    Ok(())
}

/// 使用集群 v2 零明文密钥协议生成只读观测端（`Desk` 角色域隔离）请求签名头，绝不传输原始 `ARB_CLUSTER_SECRET`。
pub fn sign_desk_cluster_v2(
    secret: &str,
    method: &str,
    path: &str,
    body_bytes: &[u8],
) -> Result<ClusterSignedHeaders, &'static str> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    sign_cluster_request_v2(
        secret,
        ClusterPrincipalRole::Desk,
        DESK_CLUSTER_INSTANCE_ID,
        now_ms,
        method,
        path,
        body_bytes,
    )
}

/// 为发往控制面的只读 `GET` 请求附加集群 v2 零明文签名头（空请求体 SHA-256 绑定 + CSPRNG Nonce）。
pub fn attach_desk_v2_get_headers(
    mut req: reqwest::RequestBuilder,
    secret: &str,
    path: &str,
) -> anyhow::Result<reqwest::RequestBuilder> {
    let signed = sign_desk_cluster_v2(secret, "GET", path, b"")
        .map_err(|e| anyhow::anyhow!("Failed to sign desk v2 GET request: {}", e))?;
    for (name, val) in signed.as_header_pairs() {
        req = req.header(name, val);
    }
    Ok(req)
}

/// 序列化 JSON 请求体并构造绑定请求体 SHA-256 摘要的集群 v2 零明文签名 `POST` 请求。
pub fn build_desk_v2_json_post(
    client: &reqwest::Client,
    url: &str,
    secret: &str,
    path: &str,
    payload: &serde_json::Value,
) -> anyhow::Result<reqwest::RequestBuilder> {
    let body_bytes = serde_json::to_vec(payload)?;
    let signed = sign_desk_cluster_v2(secret, "POST", path, &body_bytes)
        .map_err(|e| anyhow::anyhow!("Failed to sign desk v2 POST request: {}", e))?;
    let mut req = client
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    for (name, val) in signed.as_header_pairs() {
        req = req.header(name, val);
    }
    Ok(req.body(body_bytes))
}

/// 判断当前进程环境变量（`ARB_EXECUTION_MODE` 或 `EXECUTION_MODE`）是否处于 `live` 实盘执行模式。
pub fn is_live_execution_env() -> bool {
    env::var("ARB_EXECUTION_MODE")
        .or_else(|_| env::var("EXECUTION_MODE"))
        .ok()
        .is_some_and(|m| m.trim().eq_ignore_ascii_case("live"))
}

pub fn resolve_cluster_secret() -> String {
    let is_live = is_live_execution_env();
    match env::var("ARB_CLUSTER_SECRET")
        .ok()
        .filter(|s| !s.trim().is_empty())
    {
        Some(secret) => {
            if is_live && (secret.trim().len() < 16 || secret.trim() == "arb-cluster-hmac-v3-default") {
                panic!("Security Gate: ARB_CLUSTER_SECRET must be >= 16 characters and non-default when ARB_EXECUTION_MODE/EXECUTION_MODE=live");
            }
            secret
        }
        None => {
            if is_live {
                panic!("Security Gate: ARB_CLUSTER_SECRET must be configured when ARB_EXECUTION_MODE/EXECUTION_MODE=live");
            }
            tracing::warn!(
                "ARB_CLUSTER_SECRET is not set — falling back to local development cluster secret. Configure ARB_CLUSTER_SECRET in production!"
            );
            "arb-cluster-hmac-v3-default".to_string()
        }
    }
}
