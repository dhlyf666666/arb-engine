//! 集群内部零明文密钥认证协议（v2）：采用 HKDF-SHA256 角色域隔离派生子密钥 + 请求体 SHA-256 绑定 + CSPRNG 随机 Nonce 防重放。
//! 彻底废除在 HTTP 请求头中附带原始 `ARB_CLUSTER_SECRET` 的明文令牌传输方式。

use std::collections::HashMap;

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use base64::Engine;
use hmac::{Hmac, Mac};
use rand::rngs::OsRng;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// 集群内部端到端定向密封凭据前缀（绑定接收方 `role:node_id` 派生子密钥与 AEAD AAD，彻底杜绝明文传输 API Secret / 私钥）。
pub const CLUSTER_SEALED_SECRET_PREFIX: &str = "cseal:v2:";

type HmacSha256 = Hmac<Sha256>;

/// 协议版本号请求头：标识采用零明文密钥 v2 签名协议。
pub const CLUSTER_AUTH_VERSION_HEADER: &str = "x-cluster-auth-version";
/// 调用方角色与节点身份标识头（如 `"worker:worker-sg-prod-01"` 或 `"desk:arb-desk-api"`，不含任何密钥）。
pub const CLUSTER_PRINCIPAL_HEADER: &str = "x-cluster-principal";
/// 请求毫秒级 UTC 时间戳头。
pub const CLUSTER_TIMESTAMP_HEADER: &str = "x-cluster-timestamp";
/// 每次请求由操作系统 CSPRNG 生成的 128 位随机防重放 Nonce 头。
pub const CLUSTER_NONCE_HEADER: &str = "x-cluster-nonce";
/// 请求体原始字节的 SHA-256 十六进制摘要头，防止中间人篡改载荷。
pub const CLUSTER_BODY_SHA256_HEADER: &str = "x-cluster-body-sha256";
/// 基于角色派生子密钥计算的 HMAC-SHA256 十六进制签名头。
pub const CLUSTER_SIGNATURE_HEADER: &str = "x-cluster-signature";
/// 旧版已废弃的明文令牌头名称：仅用于服务端检测并拦截违规携带明文密钥的 v2 请求。
pub const LEGACY_CLUSTER_TOKEN_HEADER: &str = "x-cluster-node-token";

/// 协议版本号常量。
pub const CLUSTER_AUTH_VERSION_V2: &str = "v2";
/// 集群内部请求允许的最大时钟偏移与重放窗口（`±30` 秒）。
pub const CLUSTER_AUTH_MAX_SKEW_MS: i64 = 30_000;
/// 空请求体（如 `GET` 或 WebSocket 握手）的标准 SHA-256 十六进制摘要。
pub const EMPTY_BODY_SHA256_HEX: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

const HKDF_CLUSTER_SALT_V2: &[u8] = b"ARBITRAGE_OS_CLUSTER_AUTH_HKDF_SALT_V2";
/// Nonce 防重放保留期：必须覆盖完整 `±30s`（60 秒）合法时钟偏差窗口外加 5 秒安全裕度，彻底消除 29.9s 重放盲区。
pub const CLUSTER_NONCE_TTL_MS: u64 = (CLUSTER_AUTH_MAX_SKEW_MS as u64) * 2 + 5_000;
const PER_PRINCIPAL_NONCE_PRUNE_WATERMARK: usize = 1_024;
const PER_PRINCIPAL_NONCE_HARD_CAP: usize = 4_096;
const MAX_TRACKED_PRINCIPALS: usize = 256;

/// 集群内部服务身份角色：通过 HKDF 域隔离确保观测端、对账守护进程、数据湖采集节点与执行节点各自仅拥有本角色的最小调用域凭证。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClusterPrincipalRole {
    Worker,
    Desk,
    Reconciler,
    DataNode,
}

impl ClusterPrincipalRole {
    /// 返回角色在身份头前缀与 HKDF Info 中的标准小写标识。
    pub fn as_str(&self) -> &'static str {
        match self {
            ClusterPrincipalRole::Worker => "worker",
            ClusterPrincipalRole::Desk => "desk",
            ClusterPrincipalRole::Reconciler => "reconciler",
            ClusterPrincipalRole::DataNode => "datanode",
        }
    }

    /// 从 `"role:instance_id"` 规范身份串中解析所属角色与节点标识。
    pub fn parse_principal(principal: &str) -> Option<(Self, &str)> {
        let (role_raw, id_raw) = principal.trim().split_once(':')?;
        let id = id_raw.trim();
        if id.is_empty() || id.len() > 128 {
            return None;
        }
        let role = match role_raw.trim() {
            "worker" => ClusterPrincipalRole::Worker,
            "desk" => ClusterPrincipalRole::Desk,
            "reconciler" => ClusterPrincipalRole::Reconciler,
            "datanode" => ClusterPrincipalRole::DataNode,
            _ => return None,
        };
        Some((role, id))
    }
}

/// 单次集群内部签名请求生成的全部认证请求头键值集合（严禁包含任何明文主密钥）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterSignedHeaders {
    pub version: &'static str,
    pub principal: String,
    pub timestamp_ms: String,
    pub nonce_hex: String,
    pub body_sha256_hex: String,
    pub signature_hex: String,
}

impl ClusterSignedHeaders {
    /// 返回标准 HTTP 请求头键值对数组，供 `reqwest` 或 WebSocket 握手请求头统一挂载。
    pub fn as_header_pairs(&self) -> [(&'static str, &str); 6] {
        [
            (CLUSTER_AUTH_VERSION_HEADER, self.version),
            (CLUSTER_PRINCIPAL_HEADER, self.principal.as_str()),
            (CLUSTER_TIMESTAMP_HEADER, self.timestamp_ms.as_str()),
            (CLUSTER_NONCE_HEADER, self.nonce_hex.as_str()),
            (CLUSTER_BODY_SHA256_HEADER, self.body_sha256_hex.as_str()),
            (CLUSTER_SIGNATURE_HEADER, self.signature_hex.as_str()),
        ]
    }
}

/// 服务端校验入站集群内部请求所需的请求头视图参数（收敛入参 `<= 5` 个）。
#[derive(Debug, Clone, Copy)]
pub struct ClusterInboundHeaderView<'a> {
    pub version: Option<&'a str>,
    pub principal: Option<&'a str>,
    pub timestamp: Option<&'a str>,
    pub nonce: Option<&'a str>,
    pub body_sha256: Option<&'a str>,
    pub signature: Option<&'a str>,
    pub legacy_cleartext_token: Option<&'a str>,
}

/// 常量时间字节序列相等性比对，消除签名校验的时序侧信道。
pub fn constant_time_eq_bytes(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// 计算任意请求体字节序列的 SHA-256 小写十六进制摘要。
pub fn sha256_hex(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return EMPTY_BODY_SHA256_HEX.to_string();
    }
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// 使用操作系统 CSPRNG 生成 128 位密码学随机 Nonce；若系统熵源不可用则直接报错，绝不降级。
pub fn generate_csprng_nonce_hex() -> Result<String, &'static str> {
    let mut buf = [0u8; 16];
    OsRng
        .try_fill_bytes(&mut buf)
        .map_err(|_| "OS CSPRNG entropy source unavailable for cluster nonce")?;
    Ok(hex::encode(buf))
}

/// 通过 HKDF-Extract + HKDF-Expand (HMAC-SHA256) 从集群主密钥派生指定角色域专用的 256 位签名子密钥。
pub fn derive_cluster_role_subkey(cluster_secret: &str, role: ClusterPrincipalRole) -> [u8; 32] {
    let mut extract =
        <HmacSha256 as Mac>::new_from_slice(HKDF_CLUSTER_SALT_V2).expect("valid HKDF salt");
    extract.update(cluster_secret.as_bytes());
    let prk = extract.finalize().into_bytes();

    let mut expand = <HmacSha256 as Mac>::new_from_slice(&prk).expect("valid 32-byte PRK");
    expand.update(b"cluster-rpc-v2:");
    expand.update(role.as_str().as_bytes());
    expand.update(&[0x01]);
    let okm = expand.finalize().into_bytes();
    let mut subkey = [0u8; 32];
    subkey.copy_from_slice(&okm);
    subkey
}

fn compute_v2_signature_hex(
    subkey: &[u8; 32],
    principal: &str,
    ts_str: &str,
    nonce_hex: &str,
    method: &str,
    path: &str,
    body_sha256: &str,
) -> String {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(subkey).expect("valid 32-byte subkey");
    mac.update(b"v2\n");
    mac.update(principal.as_bytes());
    mac.update(b"\n");
    mac.update(ts_str.as_bytes());
    mac.update(b"\n");
    mac.update(nonce_hex.as_bytes());
    mac.update(b"\n");
    mac.update(method.trim().to_uppercase().as_bytes());
    mac.update(b"\n");
    mac.update(path.trim().as_bytes());
    mac.update(b"\n");
    mac.update(body_sha256.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// 为集群内部请求生成 v2 零明文密钥认证头（绑定角色身份、毫秒时间戳、CSPRNG Nonce、HTTP 方法、路径及请求体摘要）。
pub fn sign_cluster_request_v2(
    cluster_secret: &str,
    role: ClusterPrincipalRole,
    instance_id: &str,
    now_ms: i64,
    method: &str,
    path: &str,
    body_bytes: &[u8],
) -> Result<ClusterSignedHeaders, &'static str> {
    let cleaned_id = instance_id.trim();
    if cluster_secret.trim().is_empty() || cleaned_id.is_empty() {
        return Err("cluster_secret and instance_id must be non-empty");
    }
    let principal = format!("{}:{}", role.as_str(), cleaned_id);
    let ts_str = now_ms.to_string();
    let nonce_hex = generate_csprng_nonce_hex()?;
    let body_sha256_hex = sha256_hex(body_bytes);
    let subkey = derive_cluster_role_subkey(cluster_secret, role);
    let signature_hex = compute_v2_signature_hex(
        &subkey,
        &principal,
        &ts_str,
        &nonce_hex,
        method,
        path,
        &body_sha256_hex,
    );
    Ok(ClusterSignedHeaders {
        version: CLUSTER_AUTH_VERSION_V2,
        principal,
        timestamp_ms: ts_str,
        nonce_hex,
        body_sha256_hex,
        signature_hex,
    })
}

/// 按调用节点身份（`principal`）物理分区隔离的滑动时间窗 Nonce 防重放状态表（单一慢节点或异常节点打满配额绝不牵连集群其他节点）。
#[derive(Debug, Default)]
pub struct ClusterNonceTracker {
    by_principal: HashMap<String, HashMap<String, i64>>,
}

impl ClusterNonceTracker {
    /// 校验 `(principal, nonce)` 是否在 `65s` 完整重放窗口内首次出现；按 `principal` 独立限额防跨节点 DoS。
    pub fn check_and_record(&mut self, principal: &str, nonce: &str, now_ms: i64) -> bool {
        if !self.by_principal.contains_key(principal)
            && self.by_principal.len() >= MAX_TRACKED_PRINCIPALS
        {
            self.by_principal.retain(|_, map| {
                map.retain(|_, ts| now_ms.abs_diff(*ts) <= CLUSTER_NONCE_TTL_MS);
                !map.is_empty()
            });
            if !self.by_principal.contains_key(principal)
                && self.by_principal.len() >= MAX_TRACKED_PRINCIPALS
            {
                return false;
            }
        }

        let bucket = self
            .by_principal
            .entry(principal.to_string())
            .or_default();
        if bucket.len() >= PER_PRINCIPAL_NONCE_PRUNE_WATERMARK {
            bucket.retain(|_, ts| now_ms.abs_diff(*ts) <= CLUSTER_NONCE_TTL_MS);
        }
        if let Some(&prev_ts) = bucket.get(nonce) {
            if now_ms.abs_diff(prev_ts) <= CLUSTER_NONCE_TTL_MS {
                return false;
            }
        }
        if bucket.len() >= PER_PRINCIPAL_NONCE_HARD_CAP {
            bucket.retain(|_, ts| now_ms.abs_diff(*ts) <= CLUSTER_NONCE_TTL_MS);
            if bucket.len() >= PER_PRINCIPAL_NONCE_HARD_CAP {
                return false;
            }
        }
        bucket.insert(nonce.to_string(), now_ms);
        true
    }
}

/// 校验入站集群 v2 签名头（强制要求非空集群主密钥、核对角色域、拒绝旧明文密钥头、校验 `±30s` 时间窗、强制校验请求体 SHA-256 与 65s Nonce 重放）。
#[allow(clippy::too_many_arguments)]
pub fn verify_cluster_request_v2(
    cluster_secret: &str,
    expected_role: ClusterPrincipalRole,
    headers: ClusterInboundHeaderView<'_>,
    method: &str,
    path: &str,
    actual_body: Option<&[u8]>,
    now_ms: i64,
    mut nonce_tracker: Option<&mut ClusterNonceTracker>,
) -> Result<String, &'static str> {
    if cluster_secret.trim().is_empty() {
        return Err("Cluster secret must be non-empty for v2 verification");
    }
    if headers.legacy_cleartext_token.is_some() {
        return Err("Cleartext X-Cluster-Node-Token header is forbidden in v2 cluster auth");
    }
    if headers.version.map(str::trim) != Some(CLUSTER_AUTH_VERSION_V2) {
        return Err("Missing or unsupported X-Cluster-Auth-Version");
    }
    let principal_raw = headers
        .principal
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or("Missing X-Cluster-Principal")?;
    let (role, node_id) = ClusterPrincipalRole::parse_principal(principal_raw)
        .ok_or("Malformed X-Cluster-Principal")?;
    if role != expected_role {
        return Err("Cluster principal role unauthorized for target endpoint");
    }

    let ts_raw = headers
        .timestamp
        .map(str::trim)
        .ok_or("Missing X-Cluster-Timestamp")?;
    let ts_ms = ts_raw
        .parse::<i64>()
        .map_err(|_| "Invalid X-Cluster-Timestamp")?;
    if now_ms.abs_diff(ts_ms) > CLUSTER_AUTH_MAX_SKEW_MS as u64 {
        return Err("Cluster request timestamp outside allowed 30s replay window");
    }

    let nonce = headers
        .nonce
        .map(str::trim)
        .filter(|n| n.len() >= 16 && n.len() <= 64 && n.chars().all(|c| c.is_ascii_hexdigit()))
        .ok_or("Missing or invalid X-Cluster-Nonce")?;
    let claimed_body_sha = headers
        .body_sha256
        .map(str::trim)
        .filter(|h| h.len() == 64 && h.chars().all(|c| c.is_ascii_hexdigit()))
        .ok_or("Missing or invalid X-Cluster-Body-Sha256")?;

    let expected_body_sha = match actual_body {
        Some(body) => sha256_hex(body),
        None => EMPTY_BODY_SHA256_HEX.to_string(),
    };
    if !constant_time_eq_bytes(expected_body_sha.as_bytes(), claimed_body_sha.as_bytes()) {
        return Err("Cluster request body SHA-256 digest mismatch");
    }

    let sig_raw = headers
        .signature
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or("Missing X-Cluster-Signature")?;
    let subkey = derive_cluster_role_subkey(cluster_secret, expected_role);
    let expected_sig = compute_v2_signature_hex(
        &subkey,
        principal_raw,
        ts_raw,
        nonce,
        method,
        path,
        claimed_body_sha,
    );
    if !constant_time_eq_bytes(sig_raw.as_bytes(), expected_sig.as_bytes()) {
        return Err("Invalid cluster v2 HMAC signature");
    }

    if let Some(tracker) = nonce_tracker.as_mut() {
        if !tracker.check_and_record(principal_raw, nonce, now_ms) {
            return Err("Replayed cluster request nonce rejected");
        }
    }

    Ok(node_id.to_string())
}

/// 从集群主密钥与目标节点身份（`role:instance_id`）派生节点独占的 256 位凭据信封加密子密钥。
pub fn derive_cluster_secret_envelope_key(
    cluster_secret: &str,
    role: ClusterPrincipalRole,
    instance_id: &str,
) -> [u8; 32] {
    let mut extract =
        <HmacSha256 as Mac>::new_from_slice(HKDF_CLUSTER_SALT_V2).expect("valid HKDF salt");
    extract.update(cluster_secret.as_bytes());
    let prk = extract.finalize().into_bytes();

    let mut expand = <HmacSha256 as Mac>::new_from_slice(&prk).expect("valid 32-byte PRK");
    expand.update(b"cluster-secret-envelope-v2:");
    expand.update(role.as_str().as_bytes());
    expand.update(b":");
    expand.update(instance_id.trim().as_bytes());
    expand.update(&[0x01]);
    let okm = expand.finalize().into_bytes();
    let mut key = [0u8; 32];
    key.copy_from_slice(&okm);
    key
}

/// 将交易所 `api_secret` / `passphrase` 面向特定 `(role, instance_id)` 接收节点使用 AES-256-GCM 定向加密（明文绝不上网，其他节点即便截获亦无法解封）。
pub fn seal_cluster_secret_v2(
    cluster_secret: &str,
    role: ClusterPrincipalRole,
    instance_id: &str,
    plaintext: &str,
) -> Result<String, &'static str> {
    if plaintext.is_empty() {
        return Ok(String::new());
    }
    let clean_id = instance_id.trim();
    if cluster_secret.trim().is_empty() || clean_id.is_empty() {
        return Err("cluster_secret and instance_id must be non-empty for secret sealing");
    }
    let key_bytes = derive_cluster_secret_envelope_key(cluster_secret, role, clean_id);
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&key_bytes));
    let mut nonce_bytes = [0u8; 12];
    OsRng
        .try_fill_bytes(&mut nonce_bytes)
        .map_err(|_| "OS CSPRNG unavailable for cluster secret sealing")?;
    let aad = format!("arb-cluster-seal-v2:{}:{}", role.as_str(), clean_id);
    let ct = cipher
        .encrypt(
            Nonce::from_slice(&nonce_bytes),
            Payload {
                msg: plaintext.as_bytes(),
                aad: aad.as_bytes(),
            },
        )
        .map_err(|_| "AES-256-GCM cluster secret seal failed")?;
    Ok(format!(
        "{}{}:{}",
        CLUSTER_SEALED_SECRET_PREFIX,
        hex::encode(nonce_bytes),
        BASE64_STD.encode(ct)
    ))
}

/// 在目标接收节点解封由管控面定向加密的凭据密文；若输入为空返回空串，若非 `cseal:v2:` 信封或节点身份不匹配则报错拒绝（零明文回退）。
pub fn open_cluster_secret_v2(
    cluster_secret: &str,
    role: ClusterPrincipalRole,
    instance_id: &str,
    sealed: &str,
) -> Result<String, &'static str> {
    if sealed.is_empty() {
        return Ok(String::new());
    }
    let clean_id = instance_id.trim();
    if cluster_secret.trim().is_empty() || clean_id.is_empty() {
        return Err("cluster_secret and instance_id must be non-empty for secret opening");
    }
    let rest = sealed
        .strip_prefix(CLUSTER_SEALED_SECRET_PREFIX)
        .ok_or("Unsealed cleartext cluster credential rejected by v2 policy")?;
    let (nonce_hex, b64_ct) = rest
        .split_once(':')
        .ok_or("Malformed cseal:v2 credential envelope")?;
    let nonce_vec = hex::decode(nonce_hex).map_err(|_| "Invalid cseal:v2 nonce hex")?;
    if nonce_vec.len() != 12 {
        return Err("Invalid cseal:v2 AES-GCM nonce length");
    }
    let ct = BASE64_STD
        .decode(b64_ct)
        .map_err(|_| "Invalid cseal:v2 ciphertext base64")?;
    let key_bytes = derive_cluster_secret_envelope_key(cluster_secret, role, clean_id);
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&key_bytes));
    let aad = format!("arb-cluster-seal-v2:{}:{}", role.as_str(), clean_id);
    let pt = cipher
        .decrypt(
            Nonce::from_slice(&nonce_vec),
            Payload {
                msg: ct.as_slice(),
                aad: aad.as_bytes(),
            },
        )
        .map_err(|_| "Cluster secret envelope authentication failed (wrong secret or node_id)")?;
    String::from_utf8(pt).map_err(|_| "Cluster secret plaintext is not valid UTF-8")
}

/// 管控面向只读观测端 `arb-desk-api` 实时推送的常驻压缩流下行帧契约（替代 `1.5s` 全量轮询与每请求同步回源查用户状态）。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "frame", rename_all = "snake_case")]
pub enum DeskControlStreamFrame {
    /// 初始连接握手或状态变更时下发的最新脱敏快照 JSON 字符串及当前全量被禁用/已删除账号名单。
    Snapshot {
        snapshot_json: String,
        disabled_usernames: Vec<String>,
        revoked_session_epoch: u64,
    },
    /// 管理员禁用、删除或强制踢出某员工账号时毫秒级实时广播的即时吊销指令。
    UserRevoked {
        username: String,
        account_disabled: bool,
        revoked_session_epoch: u64,
    },
    /// 管理员重新启用某员工账号时同步解除封禁名单。
    UserRestored {
        username: String,
        revoked_session_epoch: u64,
    },
    /// 空闲保活心跳帧，确保观测端能实时感知管控面连接活性并在失联超期时 Fail-Closed 保护。
    KeepAlive {
        server_time_ms: i64,
        revoked_session_epoch: u64,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v2_cluster_auth_enforces_role_body_nonce_and_forbids_cleartext_secret() {
        let secret = "prod-super-strong-cluster-secret-2026";
        let body = br#"{"node_id":"worker-sg-01","shards":4}"#;
        let now_ms = 1_765_000_000_000i64;
        let signed = sign_cluster_request_v2(
            secret,
            ClusterPrincipalRole::Worker,
            "worker-sg-01",
            now_ms,
            "POST",
            "/api/v1/cluster/internal/register",
            body,
        )
        .expect("signing succeeds");

        // 确认生成的请求头中绝不包含原始密钥字符串
        for (header_name, header_val) in signed.as_header_pairs() {
            assert_ne!(header_name, LEGACY_CLUSTER_TOKEN_HEADER);
            assert!(!header_val.contains(secret));
        }

        let mut tracker = ClusterNonceTracker::default();
        let view = ClusterInboundHeaderView {
            version: Some(signed.version),
            principal: Some(&signed.principal),
            timestamp: Some(&signed.timestamp_ms),
            nonce: Some(&signed.nonce_hex),
            body_sha256: Some(&signed.body_sha256_hex),
            signature: Some(&signed.signature_hex),
            legacy_cleartext_token: None,
        };

        // 1. 合法 Worker 请求首次验签通过
        let verified_id = verify_cluster_request_v2(
            secret,
            ClusterPrincipalRole::Worker,
            view,
            "POST",
            "/api/v1/cluster/internal/register",
            Some(body),
            now_ms + 120,
            Some(&mut tracker),
        )
        .expect("valid request passes");
        assert_eq!(verified_id, "worker-sg-01");

        // 2. 相同 Nonce 重放必须被拦截
        assert!(verify_cluster_request_v2(
            secret,
            ClusterPrincipalRole::Worker,
            view,
            "POST",
            "/api/v1/cluster/internal/register",
            Some(body),
            now_ms + 150,
            Some(&mut tracker),
        )
        .is_err());

        // 3. 越权角色（用 Worker 签名访问 Desk 专属端点）必须被拒绝
        let mut fresh_tracker = ClusterNonceTracker::default();
        assert!(verify_cluster_request_v2(
            secret,
            ClusterPrincipalRole::Desk,
            view,
            "POST",
            "/api/v1/cluster/internal/register",
            Some(body),
            now_ms + 50,
            Some(&mut fresh_tracker),
        )
        .is_err());

        // 4. 篡改请求体必须被 SHA-256 摘要校验拦截
        assert!(verify_cluster_request_v2(
            secret,
            ClusterPrincipalRole::Worker,
            view,
            "POST",
            "/api/v1/cluster/internal/register",
            Some(br#"{"node_id":"worker-sg-01","shards":32}"#),
            now_ms + 50,
            None,
        )
        .is_err());

        // 5. 若违规附带旧明文密钥头必须直接拦截
        let leaked_view = ClusterInboundHeaderView {
            legacy_cleartext_token: Some(secret),
            ..view
        };
        assert!(verify_cluster_request_v2(
            secret,
            ClusterPrincipalRole::Worker,
            leaked_view,
            "POST",
            "/api/v1/cluster/internal/register",
            Some(body),
            now_ms + 50,
            None,
        )
        .is_err());

        // 6. 30.1s 边界重放攻击（请求时间戳超前 29.9s，在 +30.1s 重放时仍处于 ±30s 时间窗内）必须被 65s Nonce TTL 彻底封死！
        let future_skew_ts = now_ms + 29_900;
        let future_signed = sign_cluster_request_v2(
            secret,
            ClusterPrincipalRole::Worker,
            "worker-tyo-01",
            future_skew_ts,
            "POST",
            "/api/v1/cluster/internal/register",
            body,
        )
        .unwrap();
        let future_view = ClusterInboundHeaderView {
            version: Some(future_signed.version),
            principal: Some(&future_signed.principal),
            timestamp: Some(&future_signed.timestamp_ms),
            nonce: Some(&future_signed.nonce_hex),
            body_sha256: Some(&future_signed.body_sha256_hex),
            signature: Some(&future_signed.signature_hex),
            legacy_cleartext_token: None,
        };
        let mut skew_tracker = ClusterNonceTracker::default();
        assert!(verify_cluster_request_v2(
            secret,
            ClusterPrincipalRole::Worker,
            future_view,
            "POST",
            "/api/v1/cluster/internal/register",
            Some(body),
            now_ms,
            Some(&mut skew_tracker),
        )
        .is_ok());
        assert!(
            verify_cluster_request_v2(
                secret,
                ClusterPrincipalRole::Worker,
                future_view,
                "POST",
                "/api/v1/cluster/internal/register",
                Some(body),
                now_ms + 30_200,
                Some(&mut skew_tracker),
            )
            .is_err(),
            "replay at +30.2s must be blocked by 65s nonce window"
        );

        // 7. 单一异常节点打满自身 4096 Nonce 上限绝不拖垮其他健康节点的认证（按 principal 分区隔离防 DoS）
        for i in 0..4_096 {
            let n = format!("{:032x}", i + 1);
            assert!(skew_tracker.check_and_record("worker:noisy-node", &n, now_ms));
        }
        assert!(!skew_tracker.check_and_record(
            "worker:noisy-node",
            "ffffffffffffffffffffffffffffffff",
            now_ms
        ));
        assert!(
            skew_tracker.check_and_record(
                "worker:healthy-node",
                "11111111111111111111111111111111",
                now_ms
            ),
            "sibling healthy principal must remain unaffected when noisy principal hits cap"
        );
    }
}
