//! AES-256-GCM 静态凭据加密器、HKDF-SHA256 子密钥派生与敏感掩码工具。

use std::env;

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use base64::Engine;
use hmac::{Hmac, Mac};
use rand::rngs::OsRng;
use rand::RngCore;
use sha2::Sha256;

use crate::url_guard::constant_time_eq;

type HmacSha256 = Hmac<Sha256>;
const DEFAULT_DEV_MASTER_KEY: &str = "arbitrage-os-default-local-dev-master-key-v1";

/// 使用操作系统密码学安全随机源（`OsRng`）填充敏感随机字节；底层熵源不可用时直接返回错误，严禁降级为弱伪随机数。
pub(crate) fn fill_csprng_bytes(buf: &mut [u8]) -> Result<()> {
    OsRng
        .try_fill_bytes(buf)
        .map_err(|e| anyhow!("OS CSPRNG entropy source unavailable: {}", e))
}

/// AES-256-GCM 交易所密钥静态认证加密器（纯 HKDF-SHA256 `enc:v2:` / `enc:v2a:` 终局契约，零 `enc:v1:` 历史降级、零公开默认密钥解密回退）。
#[derive(Clone)]
pub struct SecretCipher {
    v2_key_bytes: [u8; 32],
    using_custom_master_key: bool,
    using_dedicated_vault_key: bool,
}

impl Default for SecretCipher {
    fn default() -> Self {
        Self::from_env()
    }
}

/// 使用 HKDF-Extract + HKDF-Expand (HMAC-SHA256) 从主口令派生域隔离的 256 位 AES-GCM 密钥。
fn derive_hkdf_v2_key(passphrase: &str) -> [u8; 32] {
    let mut extract = <HmacSha256 as Mac>::new_from_slice(b"ARBITRAGE_OS_MASTER_SALT_V2")
        .expect("HMAC accepts arbitrary salt length");
    extract.update(passphrase.as_bytes());
    let prk = extract.finalize().into_bytes();

    let mut expand = <HmacSha256 as Mac>::new_from_slice(&prk).expect("HMAC accepts 32-byte PRK");
    expand.update(b"aes-256-gcm-vault-key-v2\x01");
    let okm = expand.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&okm);
    out
}

fn derive_vault_passphrase_from_cluster_secret(cluster_secret: &str) -> String {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(b"ARBITRAGE_OS_VAULT_FROM_CLUSTER_V2")
        .expect("HMAC accepts arbitrary salt");
    mac.update(cluster_secret.trim().as_bytes());
    format!("derived-vault:{}", hex::encode(mac.finalize().into_bytes()))
}

fn read_non_empty_vault_env(key: &str) -> Option<String> {
    env::var(key).ok().and_then(|val| {
        let trimmed = val.trim();
        (!trimmed.is_empty() && trimmed != DEFAULT_DEV_MASTER_KEY).then(|| trimmed.to_string())
    })
}

impl SecretCipher {
    /// 从环境变量 `ARB_VAULT_MASTER_KEY` 或 `ARB_MASTER_KEY`（次选域隔离派生自高熵 `ARB_CLUSTER_SECRET`）初始化加密器。
    pub fn from_env() -> Self {
        if let Some(vault_key) =
            read_non_empty_vault_env("ARB_VAULT_MASTER_KEY").or_else(|| read_non_empty_vault_env("ARB_MASTER_KEY"))
        {
            let mut cipher = Self::from_passphrase(&vault_key, true);
            cipher.using_dedicated_vault_key = true;
            return cipher;
        }
        if let Ok(cs) = env::var("ARB_CLUSTER_SECRET") {
            if cs.trim().len() >= 16 && cs.trim() != "arb-cluster-hmac-v3-default" {
                return Self::from_passphrase(&derive_vault_passphrase_from_cluster_secret(&cs), true);
            }
        }
        Self::from_passphrase(DEFAULT_DEV_MASTER_KEY, false)
    }

    /// 由指定口令构造纯 HKDF-SHA256 `enc:v2` 加密器。
    pub fn from_passphrase(passphrase: &str, custom: bool) -> Self {
        Self {
            v2_key_bytes: derive_hkdf_v2_key(passphrase),
            using_custom_master_key: custom,
            using_dedicated_vault_key: custom,
        }
    }

    pub fn is_custom_master_key(&self) -> bool {
        self.using_custom_master_key
    }

    /// 是否配置了与集群传输密钥解耦的独立静态金库主密钥（`ARB_VAULT_MASTER_KEY` / `ARB_MASTER_KEY`）。
    pub fn is_dedicated_vault_key(&self) -> bool {
        self.using_dedicated_vault_key
    }

    /// 生产实盘模式强制校验主密钥已配置（`ARB_VAULT_MASTER_KEY` / `ARB_MASTER_KEY` 或高熵 `ARB_CLUSTER_SECRET`），严禁以开发默认密钥承载实盘。
    pub fn ensure_production_ready(&self) -> Result<()> {
        if !self.using_custom_master_key {
            anyhow::bail!(
                "Security Gate: refusing live vault operation with default development master key; configure ARB_VAULT_MASTER_KEY or ARB_MASTER_KEY"
            );
        }
        Ok(())
    }

    /// 基于主密钥 HKDF 根密钥派生用途隔离的 256 位确定性子密钥，使会话 HMAC 摘要索引在管控面重启后保持一致且与金库加密密钥域隔离。
    pub fn derive_subkey(&self, context: &[u8]) -> [u8; 32] {
        let mut mac = <HmacSha256 as Mac>::new_from_slice(&self.v2_key_bytes)
            .expect("HMAC accepts 32-byte key");
        mac.update(b"arb_subkey_domain_v2:");
        mac.update(context);
        let bytes = mac.finalize().into_bytes();
        let mut out = [0u8; 32];
        out.copy_from_slice(&bytes);
        out
    }

    /// 使用操作系统 CSPRNG 随机 96-bit Nonce 与 AES-256-GCM 加密明文凭据（统一输出 `enc:v2:`）。
    pub fn encrypt(&self, plaintext: &str) -> Result<String> {
        if plaintext.is_empty() {
            return Ok(String::new());
        }
        let key = Key::<Aes256Gcm>::from_slice(&self.v2_key_bytes);
        let cipher = Aes256Gcm::new(key);
        let mut nonce_bytes = [0u8; 12];
        fill_csprng_bytes(&mut nonce_bytes)?;
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ciphertext = cipher
            .encrypt(nonce, plaintext.as_bytes())
            .map_err(|_| anyhow!("AES-256-GCM encryption failed"))?;
        Ok(format!(
            "enc:v2:{}:{}",
            hex::encode(nonce_bytes),
            BASE64_STD.encode(ciphertext)
        ))
    }

    /// 解密 `enc:v2:`（HKDF-SHA256）格式 AES-256-GCM 密文（严格单一密钥校验，严禁回退公开默认开发密钥）。
    pub fn decrypt(&self, encoded: &str) -> Result<String> {
        if encoded.is_empty() {
            return Ok(String::new());
        }
        let rest = encoded
            .strip_prefix("enc:v2:")
            .ok_or_else(|| anyhow!("Unsupported encrypted secret format (expected enc:v2:)"))?;
        let (nonce_hex, b64_ct) = rest
            .split_once(':')
            .context("Malformed encrypted secret payload")?;
        let nonce_vec = hex::decode(nonce_hex)?;
        if nonce_vec.len() != 12 {
            anyhow::bail!("Invalid AES-GCM nonce length");
        }
        let ct = BASE64_STD.decode(b64_ct)?;
        let nonce = Nonce::from_slice(&nonce_vec);
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&self.v2_key_bytes));
        let pt = cipher
            .decrypt(nonce, ct.as_ref())
            .map_err(|_| anyhow!("AES-256-GCM decryption failed (wrong ARB_VAULT_MASTER_KEY / ARB_MASTER_KEY)"))?;
        Ok(String::from_utf8(pt)?)
    }

    /// 使用列/实体上下文绑定 AAD（Additional Authenticated Data）执行 AES-256-GCM 认证加密（`enc:v2a:<nonce_hex>:<b64_ct>`），防止跨列/跨账户密文掉包。
    pub fn encrypt_with_aad(&self, plaintext: &str, aad: &[u8]) -> Result<String> {
        if plaintext.is_empty() {
            return Ok(String::new());
        }
        if aad.is_empty() {
            return self.encrypt(plaintext);
        }
        let key = Key::<Aes256Gcm>::from_slice(&self.v2_key_bytes);
        let cipher = Aes256Gcm::new(key);
        let mut nonce_bytes = [0u8; 12];
        fill_csprng_bytes(&mut nonce_bytes)?;
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ciphertext = cipher
            .encrypt(
                nonce,
                Payload {
                    msg: plaintext.as_bytes(),
                    aad,
                },
            )
            .map_err(|_| anyhow!("AES-256-GCM AAD encryption failed"))?;
        Ok(format!(
            "enc:v2a:{}:{}",
            hex::encode(nonce_bytes),
            BASE64_STD.encode(ciphertext)
        ))
    }

    /// 严格校验列/实体上下文 AAD 解密 `enc:v2a:` 密文（当 `aad` 非空时强制要求 `enc:v2a:` 前缀，严禁降级接受无 AAD 密文防止跨列替换攻击）。
    pub fn decrypt_with_aad(&self, encoded: &str, aad: &[u8]) -> Result<String> {
        if encoded.is_empty() {
            return Ok(String::new());
        }
        if aad.is_empty() {
            return self.decrypt(encoded);
        }
        let rest = encoded
            .strip_prefix("enc:v2a:")
            .ok_or_else(|| anyhow!("AAD-protected field rejected non-AAD ciphertext (downgrade blocked)"))?;
        let (nonce_hex, b64_ct) = rest
            .split_once(':')
            .context("Malformed AAD encrypted secret payload")?;
        let nonce_vec = hex::decode(nonce_hex)?;
        if nonce_vec.len() != 12 {
            anyhow::bail!("Invalid AES-GCM nonce length");
        }
        let ct = BASE64_STD.decode(b64_ct)?;
        let nonce = Nonce::from_slice(&nonce_vec);
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&self.v2_key_bytes));
        let pt = cipher
            .decrypt(
                nonce,
                Payload {
                    msg: ct.as_ref(),
                    aad,
                },
            )
            .map_err(|_| anyhow!("AES-256-GCM AAD verification failed (context mismatch or wrong key)"))?;
        Ok(String::from_utf8(pt)?)
    }
}

pub fn mask_api_key(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let chars: Vec<char> = trimmed.chars().collect();
    if chars.len() <= 6 {
        "******".to_string()
    } else {
        let pre: String = chars[..3].iter().collect();
        let suf: String = chars[chars.len() - 3..].iter().collect();
        format!("{}****{}", pre, suf)
    }
}

/// 对 Webhook 地址或机器人 Token 进行不可逆掩码脱敏（自动处理末尾 `/`、多段密钥路径如 Slack `/services/T/B/X` 及查询参数，彻底杜绝明文泄漏）。
pub fn mask_webhook_or_token(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }
    if let Ok(parsed) = url::Url::parse(trimmed) {
        if matches!(parsed.scheme(), "http" | "https") {
            let host = parsed.host_str().unwrap_or("webhook");
            let port_suffix = parsed.port().map(|p| format!(":{}", p)).unwrap_or_default();
            let segments: Vec<&str> = parsed
                .path_segments()
                .map(|it| it.filter(|s| !s.is_empty()).collect())
                .unwrap_or_default();
            let masked_path = match segments.as_slice() {
                [] => "/******".to_string(),
                [only] => format!("/{}", mask_api_key(only)),
                [first, rest @ ..] => {
                    let mut out = format!("/{}", first);
                    for (idx, seg) in rest.iter().enumerate() {
                        if idx + 1 == rest.len() {
                            out.push('/');
                            out.push_str(&mask_api_key(seg));
                        } else {
                            out.push_str("/****");
                        }
                    }
                    out
                }
            };
            let query_mask = if parsed.query().is_some() { "?****" } else { "" };
            return format!(
                "{}://{}{}{}{}",
                parsed.scheme(),
                host,
                port_suffix,
                masked_path,
                query_mask
            );
        }
    }
    mask_api_key(trimmed)
}

/// 校验字符串常量时间相等性，防止静态服务令牌比对产生时序侧信道。
pub fn constant_time_eq_str(a: &str, b: &str) -> bool {
    constant_time_eq(a.as_bytes(), b.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cipher_enforces_aad_no_downgrade_and_masks_multi_segment_webhooks() {
        let cipher = SecretCipher::from_passphrase("vault-dedicated-master-key-2026", true);
        let plain_enc = cipher.encrypt("secret-api-key-value").unwrap();
        assert!(plain_enc.starts_with("enc:v2:"));
        assert_eq!(cipher.decrypt(&plain_enc).unwrap(), "secret-api-key-value");

        // AAD 保护字段绝不允许降级接受无 AAD 的 enc:v2: 密文，也不允许跨账户串用
        assert!(cipher
            .decrypt_with_aad(&plain_enc, b"account:acc-1:api_secret")
            .is_err());
        let aad_enc = cipher
            .encrypt_with_aad("secret-api-key-value", b"account:acc-1:api_secret")
            .unwrap();
        assert!(aad_enc.starts_with("enc:v2a:"));
        assert_eq!(
            cipher
                .decrypt_with_aad(&aad_enc, b"account:acc-1:api_secret")
                .unwrap(),
            "secret-api-key-value"
        );
        assert!(cipher
            .decrypt_with_aad(&aad_enc, b"account:acc-2:api_secret")
            .is_err());

        // 末尾带 `/`、多段 Slack/Discord 密钥路径与带查询串的 Webhook 均不得泄漏中间段或尾部密钥
        let slack_masked = mask_webhook_or_token(
            "https://hooks.slack.com/services/T12345678/B87654321/AbCdEfGhIjKlMnOpQrStUvWx/",
        );
        assert!(!slack_masked.contains("T12345678"));
        assert!(!slack_masked.contains("B87654321"));
        assert!(!slack_masked.contains("AbCdEfGhIjKlMnOpQrStUvWx"));
        assert!(slack_masked.starts_with("https://hooks.slack.com/services/****/****/"));

        let query_masked = mask_webhook_or_token(
            "https://open.feishu.cn/open-apis/bot/v2/hook/99887766-secret-uuid?token=topsecret123",
        );
        assert!(!query_masked.contains("99887766-secret-uuid"));
        assert!(!query_masked.contains("topsecret123"));
        assert!(query_masked.ends_with("?****"));
    }
}

