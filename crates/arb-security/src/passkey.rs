//! WebAuthn / Passkey (FIDO2 ES256) 挑战签发、Origin/RP ID 校验与 ECDSA P-256 签名验签模块。

use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine;
use p256::ecdsa::signature::Verifier;
use p256::ecdsa::{Signature, VerifyingKey};
use p256::pkcs8::DecodePublicKey;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;

/// Passkey 挑战有效期（5 分钟）。
pub const PASSKEY_CHALLENGE_TTL_MS: i64 = 300_000;
/// 内存中允许并发挂起的最大 Passkey 挑战数量，防止恶意刷接口耗尽内存。
pub const PASSKEY_CHALLENGES_CAP: usize = 2_048;
/// 单账号最多绑定的 Passkey 设备数量上限。
pub const MAX_PASSKEYS_PER_USER: usize = 10;

/// 持久化在 `RbacUser` 内的单个 Passkey 公钥凭据记录（绝不存私钥，严格绑定注册门户防止跨端提权）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PasskeyCredential {
    pub credential_id_b64: String,
    pub public_key_spki_b64: String,
    pub rp_id: String,
    #[serde(default)]
    pub bound_portal: String,
    pub label: String,
    #[serde(default)]
    pub sign_count: u32,
    pub created_at_ms: i64,
    #[serde(default)]
    pub last_used_ms: Option<i64>,
}

/// 对外返回的脱敏 Passkey 列表项视图。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PasskeyCredentialPublic {
    pub credential_id: String,
    pub label: String,
    pub rp_id: String,
    pub created_at_ms: i64,
    pub last_used_ms: Option<i64>,
}

impl From<&PasskeyCredential> for PasskeyCredentialPublic {
    fn from(c: &PasskeyCredential) -> Self {
        Self {
            credential_id: c.credential_id_b64.clone(),
            label: c.label.clone(),
            rp_id: c.rp_id.clone(),
            created_at_ms: c.created_at_ms,
            last_used_ms: c.last_used_ms,
        }
    }
}

/// Passkey 挑战用途（区分注册绑定与登录验签，防止跨流程重放）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PasskeyChallengeKind {
    Register,
    Login,
}

/// 挂起中的一次性 WebAuthn 挑战上下文。
#[derive(Debug, Clone)]
pub struct PendingPasskeyChallenge {
    pub challenge_b64: String,
    pub username: Option<String>,
    pub rp_id: String,
    pub kind: PasskeyChallengeKind,
    pub client_scope: String,
    pub expires_at_ms: i64,
}

#[derive(Debug, Deserialize)]
struct ClientDataJson {
    #[serde(rename = "type")]
    kind: String,
    challenge: String,
    origin: String,
    #[serde(default, rename = "crossOrigin")]
    cross_origin: Option<bool>,
}

/// 将任意字节编码为无填充 Base64URL 字符串（符合 WebAuthn 规范）。
pub fn encode_b64url(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

/// 解码 Base64URL 字符串（兼容带填充或无填充输入）。
pub fn decode_b64url(raw: &str) -> Result<Vec<u8>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        anyhow::bail!("Empty base64url payload");
    }
    URL_SAFE_NO_PAD
        .decode(trimmed)
        .or_else(|_| URL_SAFE.decode(trimmed))
        .context("Invalid base64url encoding")
}

/// 严禁被注册为 WebAuthn `rpId` 的公共多租户托管后缀（阻断攻击者传 `rp_id = "vercel.app"` 在任意子域钓鱼跨租户劫持）。
const FORBIDDEN_PUBLIC_RP_SUFFIXES: &[&str] = &[
    "vercel.app",
    "now.sh",
    "netlify.app",
    "pages.dev",
    "workers.dev",
    "github.io",
    "herokuapp.com",
    "onrender.com",
    "fly.dev",
    "railway.app",
    "web.app",
    "firebaseapp.com",
    "azurewebsites.net",
    "cloudfront.net",
    "amazonaws.com",
];

fn configured_allowed_rp_ids() -> Option<Vec<String>> {
    let mut allowed = Vec::new();
    if let Ok(raw) = std::env::var("ARB_ALLOWED_RP_IDS") {
        for item in raw.split(',') {
            let clean = item.trim().to_ascii_lowercase();
            if !clean.is_empty() {
                allowed.push(clean);
            }
        }
    }
    if let Ok(origins) = std::env::var("ARB_ALLOWED_ORIGINS") {
        for item in origins.split(',') {
            let trimmed = item.trim();
            if let Ok(parsed) = Url::parse(trimmed) {
                if let Some(host) = parsed.host_str() {
                    let clean = host.to_ascii_lowercase();
                    if !allowed.contains(&clean) {
                        allowed.push(clean);
                    }
                }
            }
        }
    }
    (!allowed.is_empty()).then_some(allowed)
}

/// 校验并规范化 WebAuthn `rpId`：拒绝多租户公共后缀（如 `vercel.app`）与顶级域名，并在配置了 `ARB_ALLOWED_RP_IDS` / `ARB_ALLOWED_ORIGINS` 时强制精确白名单核验。
pub fn normalize_rp_id(raw: &str) -> Result<String> {
    let rp = raw.trim().to_ascii_lowercase();
    if rp.is_empty() || rp.len() > 253 {
        anyhow::bail!("Invalid WebAuthn rp_id");
    }
    let valid = rp
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-');
    if !valid || rp.starts_with('.') || rp.ends_with('.') || rp.contains("..") {
        anyhow::bail!("Invalid WebAuthn rp_id format");
    }
    let is_local = rp == "localhost";
    if !is_local && !rp.contains('.') {
        anyhow::bail!("WebAuthn rp_id '{}' cannot be a bare TLD", rp);
    }
    if FORBIDDEN_PUBLIC_RP_SUFFIXES.contains(&rp.as_str()) {
        anyhow::bail!(
            "Security Policy: public multi-tenant suffix '{}' cannot be used as WebAuthn rp_id",
            rp
        );
    }
    if let Some(allowlist) = configured_allowed_rp_ids() {
        if !allowlist.iter().any(|allowed| allowed == &rp) {
            anyhow::bail!(
                "Security Policy: WebAuthn rp_id '{}' is not in ARB_ALLOWED_RP_IDS / ARB_ALLOWED_ORIGINS",
                rp
            );
        }
    }
    Ok(rp)
}

/// 校验浏览器返回的 `clientDataJSON`（核验操作类型、一次性挑战值与 Origin/RP ID 绑定），返回其 SHA-256 摘要。
pub fn verify_client_data(
    client_data_b64: &str,
    expected_type: &str,
    expected_challenge_b64: &str,
    expected_rp_id: &str,
) -> Result<[u8; 32]> {
    let raw_bytes = decode_b64url(client_data_b64).context("Invalid clientDataJSON base64url")?;
    let parsed: ClientDataJson =
        serde_json::from_slice(&raw_bytes).context("Malformed clientDataJSON")?;
    if parsed.kind != expected_type {
        anyhow::bail!(
            "WebAuthn clientData type mismatch (expected {}, got {})",
            expected_type,
            parsed.kind
        );
    }
    if parsed.cross_origin == Some(true) {
        anyhow::bail!("WebAuthn crossOrigin iframe assertion is forbidden");
    }
    if !constant_time_str_eq(parsed.challenge.trim(), expected_challenge_b64.trim()) {
        anyhow::bail!("WebAuthn challenge mismatch");
    }
    verify_origin_matches_rp_id(&parsed.origin, expected_rp_id)?;

    let mut hasher = Sha256::new();
    hasher.update(&raw_bytes);
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    Ok(out)
}

/// 校验 `authenticatorData`：`rpIdHash == SHA256(rp_id)`，且同时满足 `UP`（0x01 用户在场）与 `UV`（0x04 用户生物/PIN 核验）强制要求。
pub fn verify_authenticator_data(
    auth_data_b64: &str,
    expected_rp_id: &str,
) -> Result<(Vec<u8>, u32)> {
    let raw = decode_b64url(auth_data_b64).context("Invalid authenticatorData base64url")?;
    if raw.len() < 37 {
        anyhow::bail!("WebAuthn authenticatorData too short ({} bytes)", raw.len());
    }
    let expected_hash = Sha256::digest(expected_rp_id.as_bytes());
    if !constant_time_bytes_eq(&raw[0..32], expected_hash.as_slice()) {
        anyhow::bail!("WebAuthn rpIdHash mismatch");
    }
    let flags = raw[32];
    if (flags & 0x01) == 0 {
        anyhow::bail!("WebAuthn user-presence (UP) flag is not set");
    }
    if (flags & 0x04) == 0 {
        anyhow::bail!("WebAuthn user-verification (UV) flag is required");
    }
    let sign_count = u32::from_be_bytes([raw[33], raw[34], raw[35], raw[36]]);
    Ok((raw, sign_count))
}

/// 读取 RFC 8949 CBOR 头部无符号参数值（支持 0..=27 附加信息编码，严格拒绝不定长流与越界切片）。
fn read_cbor_head(buf: &[u8], cursor: &mut usize) -> Result<(u8, u64)> {
    let first = *buf
        .get(*cursor)
        .ok_or_else(|| anyhow!("Unexpected EOF in COSE_Key CBOR"))?;
    *cursor += 1;
    let major = first >> 5;
    let ai = first & 0x1f;
    let val = match ai {
        0..=23 => u64::from(ai),
        24 => {
            let b = *buf
                .get(*cursor)
                .ok_or_else(|| anyhow!("Truncated 1-byte CBOR length"))?;
            *cursor += 1;
            u64::from(b)
        }
        25 => {
            let slice = buf
                .get(*cursor..*cursor + 2)
                .ok_or_else(|| anyhow!("Truncated 2-byte CBOR length"))?;
            *cursor += 2;
            u64::from(u16::from_be_bytes([slice[0], slice[1]]))
        }
        26 => {
            let slice = buf
                .get(*cursor..*cursor + 4)
                .ok_or_else(|| anyhow!("Truncated 4-byte CBOR length"))?;
            *cursor += 4;
            u64::from(u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))
        }
        27 => {
            let slice = buf
                .get(*cursor..*cursor + 8)
                .ok_or_else(|| anyhow!("Truncated 8-byte CBOR length"))?;
            *cursor += 8;
            u64::from_be_bytes([
                slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
            ])
        }
        _ => anyhow::bail!("Unsupported indefinite or reserved CBOR encoding in COSE_Key"),
    };
    Ok((major, val))
}

fn read_cbor_int_key(buf: &[u8], cursor: &mut usize) -> Result<i64> {
    let (major, val) = read_cbor_head(buf, cursor)?;
    match major {
        0 => i64::try_from(val).map_err(|_| anyhow!("CBOR uint overflow")),
        1 => {
            let n = i64::try_from(val).map_err(|_| anyhow!("CBOR nint overflow"))?;
            Ok(-1 - n)
        }
        _ => anyhow::bail!("COSE_Key map label must be CBOR integer (major 0/1)"),
    }
}

fn skip_cbor_item(buf: &[u8], cursor: &mut usize, depth: usize) -> Result<()> {
    if depth > 6 {
        anyhow::bail!("COSE_Key CBOR nesting too deep");
    }
    let (major, val) = read_cbor_head(buf, cursor)?;
    match major {
        0 | 1 | 7 => Ok(()),
        2 | 3 => {
            let len = usize::try_from(val).map_err(|_| anyhow!("CBOR bytes length overflow"))?;
            if *cursor + len > buf.len() {
                anyhow::bail!("Truncated CBOR byte/text string in COSE_Key");
            }
            *cursor += len;
            Ok(())
        }
        4 => {
            let count = usize::try_from(val).map_err(|_| anyhow!("CBOR array count overflow"))?;
            for _ in 0..count {
                skip_cbor_item(buf, cursor, depth + 1)?;
            }
            Ok(())
        }
        5 => {
            let count = usize::try_from(val).map_err(|_| anyhow!("CBOR map count overflow"))?;
            for _ in 0..count {
                skip_cbor_item(buf, cursor, depth + 1)?;
                skip_cbor_item(buf, cursor, depth + 1)?;
            }
            Ok(())
        }
        6 => skip_cbor_item(buf, cursor, depth + 1),
        _ => anyhow::bail!("Invalid CBOR major type"),
    }
}

/// 按 RFC 9052 / RFC 8949 严格解码 `COSE_Key` EC2 P-256 (ES256) 公钥坐标 `(x, y)`：
/// 校验 `kty (1) == 2 (EC2)`、`alg (3) == -7 (ES256)`、`crv (-1) == 1 (P-256)`，提取精确 32 字节 `x (-2)` 与 `y (-3)`。
pub fn parse_cose_ec2_p256_xy(cose_slice: &[u8]) -> Result<([u8; 32], [u8; 32])> {
    let mut cursor = 0usize;
    let (major, pairs_u64) = read_cbor_head(cose_slice, &mut cursor)?;
    if major != 5 {
        anyhow::bail!("COSE_Key must be a CBOR map (major type 5)");
    }
    let pairs = usize::try_from(pairs_u64).map_err(|_| anyhow!("COSE_Key map too large"))?;
    if pairs > 32 {
        anyhow::bail!("COSE_Key map exceeds 32 entries");
    }

    let mut kty: Option<i64> = None;
    let mut alg: Option<i64> = None;
    let mut crv: Option<i64> = None;
    let mut x_bytes: Option<[u8; 32]> = None;
    let mut y_bytes: Option<[u8; 32]> = None;

    for _ in 0..pairs {
        let label = read_cbor_int_key(cose_slice, &mut cursor)?;
        match label {
            1 => kty = Some(read_cbor_int_key(cose_slice, &mut cursor)?),
            3 => alg = Some(read_cbor_int_key(cose_slice, &mut cursor)?),
            -1 => crv = Some(read_cbor_int_key(cose_slice, &mut cursor)?),
            -2 | -3 => {
                let (m, len_u64) = read_cbor_head(cose_slice, &mut cursor)?;
                if m != 2 || len_u64 != 32 {
                    anyhow::bail!("COSE_Key EC2 P-256 coordinate must be a 32-byte CBOR bstr");
                }
                let slice = cose_slice
                    .get(cursor..cursor + 32)
                    .ok_or_else(|| anyhow!("Truncated COSE_Key coordinate bytes"))?;
                cursor += 32;
                let mut arr = [0u8; 32];
                arr.copy_from_slice(slice);
                if label == -2 {
                    x_bytes = Some(arr);
                } else {
                    y_bytes = Some(arr);
                }
            }
            _ => skip_cbor_item(cose_slice, &mut cursor, 1)?,
        }
    }

    if kty != Some(2) {
        anyhow::bail!("COSE_Key kty must be EC2 (2), got {:?}", kty);
    }
    if alg != Some(-7) {
        anyhow::bail!("COSE_Key alg must be ES256 (-7), got {:?}", alg);
    }
    if crv != Some(1) {
        anyhow::bail!("COSE_Key crv must be P-256 (1), got {:?}", crv);
    }
    let (Some(x), Some(y)) = (x_bytes, y_bytes) else {
        anyhow::bail!("COSE_Key missing EC2 P-256 x or y coordinate");
    };
    Ok((x, y))
}

/// 在注册流程中强制校验 `authenticatorData` 内嵌的 Attested Credential Data（强制要求 `AT=0x40` 置位）：
/// 严格解码 CBOR `COSE_Key` 并核对 `credentialId` 与 P-256 `(x, y)` 公钥坐标必须与提交的 `public_key_spki_b64` 完全一致，彻底阻断公钥替换攻击。
pub fn verify_registration_attestation_binding(
    auth_data: &[u8],
    expected_cred_id_b64: &str,
    public_key_spki_b64: &str,
) -> Result<VerifyingKey> {
    let vk = parse_es256_spki_key(public_key_spki_b64)?;
    let flags = *auth_data
        .get(32)
        .ok_or_else(|| anyhow!("authenticatorData missing flags byte"))?;
    if (flags & 0x40) == 0 {
        anyhow::bail!("WebAuthn registration requires attested credential data flag (AT=0x40)");
    }
    if auth_data.len() < 55 {
        anyhow::bail!("WebAuthn AT flag set on authenticatorData shorter than 55 bytes");
    }
    let cred_id_len = u16::from_be_bytes([auth_data[53], auth_data[54]]) as usize;
    let cose_offset = 55usize.saturating_add(cred_id_len);
    if auth_data.len() <= cose_offset {
        anyhow::bail!("WebAuthn attested COSE_Key missing or truncated in authenticatorData");
    }
    let expected_cred_bytes = decode_b64url(expected_cred_id_b64)?;
    if !constant_time_bytes_eq(&auth_data[55..cose_offset], &expected_cred_bytes) {
        anyhow::bail!("WebAuthn attested credentialId does not match submitted credential_id");
    }
    let (cose_x, cose_y) = parse_cose_ec2_p256_xy(&auth_data[cose_offset..])?;
    let uncompressed = vk.to_encoded_point(false);
    let (Some(x_coord), Some(y_coord)) = (uncompressed.x(), uncompressed.y()) else {
        anyhow::bail!("Invalid ES256 uncompressed point coordinates");
    };
    if !constant_time_bytes_eq(&cose_x, x_coord.as_slice())
        || !constant_time_bytes_eq(&cose_y, y_coord.as_slice())
    {
        anyhow::bail!(
            "WebAuthn submitted SPKI public key does not match CBOR COSE_Key attested in authenticatorData"
        );
    }
    Ok(vk)
}

/// 解析并验证 DER SubjectPublicKeyInfo 格式的 ES256 (P-256) 公钥。
pub fn parse_es256_spki_key(public_key_spki_b64: &str) -> Result<VerifyingKey> {
    let der = decode_b64url(public_key_spki_b64).context("Invalid SPKI public key base64url")?;
    VerifyingKey::from_public_key_der(&der)
        .map_err(|e| anyhow!("Unsupported or invalid ES256 Passkey public key: {}", e))
}

/// 使用已绑定的 ES256 (P-256) 公钥校验 WebAuthn 登录断言签名（自动执行 `normalize_s()` 兼容硬件密钥 High-S DER 签名）。
pub fn verify_es256_assertion(
    public_key_spki_b64: &str,
    auth_data: &[u8],
    client_data_hash: &[u8; 32],
    signature_b64: &str,
) -> Result<()> {
    let verifying_key = parse_es256_spki_key(public_key_spki_b64)?;
    let sig_bytes = decode_b64url(signature_b64).context("Invalid signature base64url")?;
    let raw_sig = Signature::from_der(&sig_bytes)
        .map_err(|e| anyhow!("Invalid ASN.1 DER ECDSA signature: {}", e))?;
    let normalized_sig = raw_sig.normalize_s().unwrap_or(raw_sig);

    let mut signed_payload = Vec::with_capacity(auth_data.len() + 32);
    signed_payload.extend_from_slice(auth_data);
    signed_payload.extend_from_slice(client_data_hash);

    verifying_key
        .verify(&signed_payload, &normalized_sig)
        .map_err(|_| anyhow!("Passkey cryptographic signature verification failed"))
}

fn verify_origin_matches_rp_id(origin: &str, rp_id: &str) -> Result<()> {
    let parsed = Url::parse(origin).context("Invalid WebAuthn origin URL")?;
    let host = parsed
        .host_str()
        .ok_or_else(|| anyhow!("WebAuthn origin missing host"))?
        .to_ascii_lowercase();
    let is_local = host == "localhost" || host == "127.0.0.1";
    if parsed.scheme() != "https" && !(parsed.scheme() == "http" && is_local) {
        anyhow::bail!("WebAuthn origin must use HTTPS (got {})", parsed.scheme());
    }
    let matches_rp = host == rp_id || host.ends_with(&format!(".{}", rp_id));
    if !matches_rp {
        anyhow::bail!(
            "WebAuthn origin host '{}' does not match rpId '{}'",
            host,
            rp_id
        );
    }
    Ok(())
}

fn constant_time_bytes_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn constant_time_str_eq(a: &str, b: &str) -> bool {
    constant_time_bytes_eq(a.as_bytes(), b.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use p256::ecdsa::signature::Signer;
    use p256::ecdsa::SigningKey;
    use p256::pkcs8::EncodePublicKey;
    use rand::rngs::OsRng;

    #[test]
    fn test_es256_webauthn_assertion_roundtrip() {
        let signing_key = SigningKey::random(&mut OsRng);
        let spki_der = signing_key
            .verifying_key()
            .to_public_key_der()
            .expect("spki der");
        let spki_b64 = encode_b64url(spki_der.as_bytes());

        let rp_id = normalize_rp_id("cex-arbitrage-admin-web.vercel.app").unwrap();
        let challenge_b64 = encode_b64url(b"test-csprng-challenge-32-bytes!!");
        let client_json = serde_json::json!({
            "type": "webauthn.get",
            "challenge": challenge_b64,
            "origin": "https://cex-arbitrage-admin-web.vercel.app"
        });
        let client_b64 = encode_b64url(client_json.to_string().as_bytes());
        let client_hash = verify_client_data(
            &client_b64,
            "webauthn.get",
            &challenge_b64,
            &rp_id,
        )
        .unwrap();

        let mut auth_data = Vec::new();
        auth_data.extend_from_slice(Sha256::digest(rp_id.as_bytes()).as_slice());
        auth_data.push(0x05); // UP | UV
        auth_data.extend_from_slice(&42u32.to_be_bytes());
        let auth_b64 = encode_b64url(&auth_data);
        let (parsed_auth, count) = verify_authenticator_data(&auth_b64, &rp_id).unwrap();
        assert_eq!(count, 42);

        let mut payload = Vec::new();
        payload.extend_from_slice(&parsed_auth);
        payload.extend_from_slice(&client_hash);
        let sig: Signature = signing_key.sign(&payload);
        let sig_b64 = encode_b64url(sig.to_der().as_bytes());

        verify_es256_assertion(&spki_b64, &parsed_auth, &client_hash, &sig_b64).unwrap();
        // Tampered challenge must fail
        assert!(verify_client_data(&client_b64, "webauthn.get", "wrong", &rp_id).is_err());

        // Missing UV flag (0x01 only, without 0x04) must be rejected
        let mut no_uv_auth = auth_data.clone();
        no_uv_auth[32] = 0x01;
        assert!(verify_authenticator_data(&encode_b64url(&no_uv_auth), &rp_id).is_err());

        // crossOrigin: true iframe assertion must be rejected
        let cross_origin_json = serde_json::json!({
            "type": "webauthn.get",
            "challenge": challenge_b64,
            "origin": "https://cex-arbitrage-admin-web.vercel.app",
            "crossOrigin": true
        });
        assert!(verify_client_data(
            &encode_b64url(cross_origin_json.to_string().as_bytes()),
            "webauthn.get",
            &challenge_b64,
            &rp_id
        )
        .is_err());

        // Public multi-tenant suffix rp_id (e.g. "vercel.app") must be rejected
        assert!(normalize_rp_id("vercel.app").is_err());
        assert!(normalize_rp_id("com").is_err());

        // Registration MUST require AT=0x40 and valid CBOR COSE_Key binding
        let cred_id_bytes = b"cred-id-16-bytes";
        let cred_id_b64 = encode_b64url(cred_id_bytes);
        assert!(verify_registration_attestation_binding(&auth_data, &cred_id_b64, &spki_b64).is_err());

        let pt = signing_key.verifying_key().to_encoded_point(false);
        let x = pt.x().unwrap();
        let y = pt.y().unwrap();
        let mut cbor_cose = Vec::new();
        cbor_cose.push(0xa5); // CBOR map(5)
        cbor_cose.extend_from_slice(&[0x01, 0x02]); // 1 (kty): 2 (EC2)
        cbor_cose.extend_from_slice(&[0x03, 0x26]); // 3 (alg): -7 (ES256)
        cbor_cose.extend_from_slice(&[0x20, 0x01]); // -1 (crv): 1 (P-256)
        cbor_cose.extend_from_slice(&[0x21, 0x58, 0x20]); // -2 (x): bstr(32)
        cbor_cose.extend_from_slice(x.as_slice());
        cbor_cose.extend_from_slice(&[0x22, 0x58, 0x20]); // -3 (y): bstr(32)
        cbor_cose.extend_from_slice(y.as_slice());

        let mut reg_auth = Vec::new();
        reg_auth.extend_from_slice(Sha256::digest(rp_id.as_bytes()).as_slice());
        reg_auth.push(0x45); // UP | UV | AT
        reg_auth.extend_from_slice(&1u32.to_be_bytes());
        reg_auth.extend_from_slice(&[0u8; 16]); // AAGUID
        reg_auth.extend_from_slice(&(cred_id_bytes.len() as u16).to_be_bytes());
        reg_auth.extend_from_slice(cred_id_bytes);
        reg_auth.extend_from_slice(&cbor_cose);

        verify_registration_attestation_binding(&reg_auth, &cred_id_b64, &spki_b64)
            .expect("valid CBOR COSE_Key attestation passes");
    }
}
