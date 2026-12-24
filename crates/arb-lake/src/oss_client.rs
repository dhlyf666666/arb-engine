//! 纯 Rust 阿里云 OSS / S3-V4 兼容对象存储客户端（`OssClient`）：
//! 1. 优先支持阿里云 ECS 实例 RAM Role 元数据服务动态 STS 凭证自动续期（零静态 AK 落盘）；
//! 2. 支持显式环境变量凭证与自定义 HTTP Endpoint（便于VPC 内网直传与离线 Mock 测试）；
//! 3. 前置 SigV4 `HEAD` 不可变防覆写门禁（兼容阿里云 OSS，替代不支持的 `If-None-Match`）及 `x-oss-hash-crc64ecma`（`CRC-64/ECMA-182`）端到端完整性（Fail-Closed）；
//! 4. 支持生成 `60s` 短效 V4 Pre-Signed HTTPS 下载直链。

use std::env;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use crc::{Crc, CRC_64_XZ};
use hmac::{Hmac, Mac};
use parking_lot::Mutex;
use reqwest::header::{HeaderMap, HeaderValue, CONTENT_TYPE};
use reqwest::StatusCode;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex as AsyncMutex;
use url::Url;

type HmacSha256 = Hmac<Sha256>;

/// 阿里云 OSS `x-oss-hash-crc64ecma` 对应 bit-reflected 的 `CRC-64/XZ` 标准参数集。
const CRC64_ECMA: Crc<u64> = Crc::<u64>::new(&CRC_64_XZ);
const DEFAULT_METADATA_URL: &str =
    "http://100.100.100.200/latest/meta-data/ram/security-credentials";
const STS_REFRESH_LEAD_SECS: i64 = 300;
const OSS_REQUEST_TIMEOUT_SECS: u64 = 60;
const DEFAULT_MAX_UPLOAD_MBPS: u64 = 16;

/// OSS 对象存储客户端配置。
#[derive(Debug, Clone)]
pub struct OssConfig {
    pub enabled: bool,
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    pub ram_role: Option<String>,
    pub metadata_url: String,
    pub access_key_id: Option<String>,
    pub access_key_secret: Option<String>,
    pub security_token: Option<String>,
    pub max_upload_mbps: u64,
}

impl OssConfig {
    /// 从进程环境变量加载 OSS 配置（未启用或缺少 Bucket/Endpoint 时自动返回 `enabled = false`）。
    pub fn from_env() -> Self {
        let bucket = env_non_empty("ARB_OSS_BUCKET").unwrap_or_default();
        let endpoint = env_non_empty("ARB_OSS_ENDPOINT").unwrap_or_default();
        let region = env_non_empty("ARB_OSS_REGION").unwrap_or_else(|| "ap-southeast-1".to_string());
        let prefix = env_non_empty("ARB_OSS_PREFIX").unwrap_or_else(|| "v1".to_string());
        let explicitly_enabled = env_non_empty("ARB_OSS_ENABLED")
            .map(|v| matches!(v.to_lowercase().as_str(), "1" | "true" | "yes" | "on"))
            .unwrap_or(false);
        let enabled = explicitly_enabled && !bucket.is_empty() && !endpoint.is_empty();
        let max_upload_mbps = env_non_empty("ARB_OSS_MAX_UPLOAD_MBPS")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_MAX_UPLOAD_MBPS)
            .clamp(1, 512);
        Self {
            enabled,
            endpoint,
            region,
            bucket,
            prefix: prefix.trim_matches('/').to_string(),
            ram_role: env_non_empty("ARB_OSS_RAM_ROLE"),
            metadata_url: env_non_empty("ARB_OSS_METADATA_URL")
                .unwrap_or_else(|| DEFAULT_METADATA_URL.to_string()),
            access_key_id: env_non_empty("ARB_OSS_ACCESS_KEY_ID"),
            access_key_secret: env_non_empty("ARB_OSS_ACCESS_KEY_SECRET"),
            security_token: env_non_empty("ARB_OSS_SECURITY_TOKEN"),
            max_upload_mbps,
        }
    }

    /// 返回脱敏的存储桶展示标识（绝不含 AK/SK/Token 与完整内网 IP）。
    pub fn masked_bucket_label(&self) -> String {
        if !self.enabled {
            return "disabled".to_string();
        }
        format!("oss://{} ({})", self.bucket, self.region)
    }
}

#[derive(Debug, Clone)]
struct ActiveCredentials {
    access_key_id: String,
    access_key_secret: String,
    security_token: Option<String>,
    expires_at_ms: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct AliyunRamStsResponse {
    #[serde(rename = "AccessKeyId")]
    access_key_id: String,
    #[serde(rename = "AccessKeySecret")]
    access_key_secret: String,
    #[serde(rename = "SecurityToken")]
    security_token: String,
    #[serde(rename = "Expiration")]
    expiration: String,
}

/// 单次上传完成并经 CRC64-ECMA 校验确认后的不可变结果摘要。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OssUploadReceipt {
    pub object_key: String,
    pub size_bytes: u64,
    pub crc64_ecma: String,
    pub sha256_hex: String,
    pub already_existed: bool,
}

/// 带令牌桶限速与 STS 自动轮换的纯 Rust OSS V4 客户端。
#[derive(Clone)]
pub struct OssClient {
    cfg: Arc<OssConfig>,
    http: reqwest::Client,
    creds_cache: Arc<AsyncMutex<Option<ActiveCredentials>>>,
    rate_gate: Arc<Mutex<Instant>>,
}

impl OssClient {
    /// 基于指定配置构建 OSS 客户端（无网络阻塞，STS 在首次请求时懒加载并自动续期）。
    pub fn new(cfg: OssConfig) -> Result<Self> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(OSS_REQUEST_TIMEOUT_SECS))
            .build()
            .context("build reqwest client for OssClient")?;
        Ok(Self {
            cfg: Arc::new(cfg),
            http,
            creds_cache: Arc::new(AsyncMutex::new(None)),
            rate_gate: Arc::new(Mutex::new(Instant::now())),
        })
    }

    /// 返回当前客户端是否处于启用态。
    pub fn is_enabled(&self) -> bool {
        self.cfg.enabled
    }

    /// 返回脱敏存储桶标识。
    pub fn masked_bucket_label(&self) -> String {
        self.cfg.masked_bucket_label()
    }

    /// 返回只读配置引用。
    pub fn config(&self) -> &OssConfig {
        &self.cfg
    }

    /// 不可变分片上传：先以标准 SigV4 `HEAD` 做前置不可变探测（兼容阿里云 OSS 不支持 `If-None-Match`），
    /// 若远端已存在且大小/CRC64 一致则幂等跳过，否则执行纯净 SigV4 `PUT` 并强校验 `x-oss-hash-crc64ecma`。
    pub async fn put_object_immutable(
        &self,
        object_key: &str,
        body: Vec<u8>,
        content_type: &str,
    ) -> Result<OssUploadReceipt> {
        if !self.cfg.enabled {
            bail!("OSS client is disabled");
        }
        let clean_key = object_key.trim_start_matches('/');
        let local_crc = compute_crc64_ecma_decimal(&body);
        let local_sha = sha256_hex_bytes(&body);
        let size_bytes = body.len() as u64;
        if self
            .check_existing_object_crc(clean_key, &local_crc, size_bytes)
            .await?
        {
            return Ok(OssUploadReceipt {
                object_key: clean_key.to_string(),
                size_bytes,
                crc64_ecma: local_crc,
                sha256_hex: local_sha,
                already_existed: true,
            });
        }
        self.throttle_upload_bytes(size_bytes).await;

        let creds = self.resolve_credentials().await?;
        let now = Utc::now();
        let (target_url, host_hdr, canonical_uri) = self.build_object_url(clean_key)?;
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_scope = now.format("%Y%m%d").to_string();
        let auth_hdr = build_sigv4_put_header(
            &creds,
            &self.cfg.region,
            &date_scope,
            &amz_date,
            &host_hdr,
            &canonical_uri,
            &local_sha,
        );

        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_str(content_type)?);
        headers.insert("x-amz-content-sha256", HeaderValue::from_str(&local_sha)?);
        headers.insert("x-amz-date", HeaderValue::from_str(&amz_date)?);
        headers.insert("authorization", HeaderValue::from_str(&auth_hdr)?);
        if let Some(ref tok) = creds.security_token {
            headers.insert("x-amz-security-token", HeaderValue::from_str(tok)?);
        }

        let resp = self
            .http
            .put(&target_url)
            .headers(headers)
            .body(body)
            .send()
            .await
            .with_context(|| format!("OSS PUT failed for {clean_key}"))?;
        let status = resp.status();
        if status == StatusCode::PRECONDITION_FAILED || status == StatusCode::CONFLICT {
            let exists = self
                .check_existing_object_crc(clean_key, &local_crc, size_bytes)
                .await?;
            if exists {
                return Ok(OssUploadReceipt {
                    object_key: clean_key.to_string(),
                    size_bytes,
                    crc64_ecma: local_crc,
                    sha256_hex: local_sha,
                    already_existed: true,
                });
            }
            bail!("OSS PUT reported conflict ({status}) for {clean_key} but HEAD returned 404");
        }
        if !status.is_success() {
            let err_text = resp.text().await.unwrap_or_default();
            bail!("OSS PUT rejected ({status}) for {clean_key}: {err_text}");
        }
        verify_crc64_header(resp.headers(), &local_crc, clean_key)?;
        Ok(OssUploadReceipt {
            object_key: clean_key.to_string(),
            size_bytes,
            crc64_ecma: local_crc,
            sha256_hex: local_sha,
            already_existed: false,
        })
    }

    /// 为指定 OSS 对象签发短效 V4 Pre-Signed HTTPS GET 下载直链（TTL 限制在 `10..=3600` 秒）。
    pub async fn presign_get_url(&self, object_key: &str, ttl_secs: u64) -> Result<String> {
        if !self.cfg.enabled {
            bail!("OSS client is disabled");
        }
        let clean_key = object_key.trim_start_matches('/');
        let creds = self.resolve_credentials().await?;
        let now = Utc::now();
        let ttl = ttl_secs.clamp(10, 3600);
        let (base_url, host_hdr, canonical_uri) = self.build_object_url(clean_key)?;
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_scope = now.format("%Y%m%d").to_string();
        let credential_scope = format!("{date_scope}/{}/s3/aws4_request", self.cfg.region);
        let cred_param = format!("{}/{credential_scope}", creds.access_key_id);

        let mut pairs = vec![
            ("X-Amz-Algorithm", "AWS4-HMAC-SHA256".to_string()),
            ("X-Amz-Credential", cred_param),
            ("X-Amz-Date", amz_date.clone()),
            ("X-Amz-Expires", ttl.to_string()),
        ];
        if let Some(ref tok) = creds.security_token {
            pairs.push(("X-Amz-Security-Token", tok.clone()));
        }
        pairs.push(("X-Amz-SignedHeaders", "host".to_string()));
        pairs.sort_by(|a, b| a.0.cmp(b.0));

        let canonical_query = pairs
            .iter()
            .map(|(k, v)| format!("{}={}", percent_encode_rfc3986(k), percent_encode_rfc3986(v)))
            .collect::<Vec<_>>()
            .join("&");
        let canonical_req = format!(
            "GET\n{canonical_uri}\n{canonical_query}\nhost:{host_hdr}\n\nhost\nUNSIGNED-PAYLOAD"
        );
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
            sha256_hex_bytes(canonical_req.as_bytes())
        );
        let sig = compute_sigv4_signature(
            &creds.access_key_secret,
            &date_scope,
            &self.cfg.region,
            &string_to_sign,
        );
        Ok(format!("{base_url}?{canonical_query}&X-Amz-Signature={sig}"))
    }

    async fn check_existing_object_crc(
        &self,
        clean_key: &str,
        expected_crc: &str,
        expected_size: u64,
    ) -> Result<bool> {
        let creds = self.resolve_credentials().await?;
        let now = Utc::now();
        let (target_url, host_hdr, canonical_uri) = self.build_object_url(clean_key)?;
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_scope = now.format("%Y%m%d").to_string();
        let empty_sha = sha256_hex_bytes(b"");
        let auth_hdr = build_sigv4_header(
            "HEAD",
            &creds,
            &self.cfg.region,
            &date_scope,
            &amz_date,
            &host_hdr,
            &canonical_uri,
            &empty_sha,
        );
        let mut req = self
            .http
            .head(&target_url)
            .header("x-amz-content-sha256", &empty_sha)
            .header("x-amz-date", &amz_date)
            .header("authorization", auth_hdr);
        if let Some(ref tok) = creds.security_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req
            .send()
            .await
            .with_context(|| format!("OSS pre-flight HEAD failed for {clean_key}"))?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(false);
        }
        if !resp.status().is_success() {
            bail!(
                "OSS pre-flight HEAD failed ({}) for {clean_key}",
                resp.status()
            );
        }
        // reqwest 对 HEAD 响应体返回 content_length() == Some(0)，必须直接解析 HTTP Content-Length 响应头获取真实对象大小（缺失时严格 Fail-Closed）。
        let Some(len) = resp
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
        else {
            bail!("FAIL-CLOSED missing Content-Length header on OSS HEAD for {clean_key}");
        };
        if len != expected_size {
            bail!(
                "OSS existing object size mismatch for {clean_key}: local={expected_size}, remote={len}"
            );
        }
        verify_crc64_header(resp.headers(), expected_crc, clean_key)?;
        Ok(true)
    }

    async fn resolve_credentials(&self) -> Result<ActiveCredentials> {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.creds_cache.lock().await;
        if let Some(ref cached) = *guard {
            let still_fresh = cached
                .expires_at_ms
                .is_none_or(|exp| exp - now_ms > STS_REFRESH_LEAD_SECS * 1_000);
            if still_fresh {
                return Ok(cached.clone());
            }
        }

        let resolved = if let Some(ref role) = self.cfg.ram_role {
            let url = format!("{}/{}", self.cfg.metadata_url.trim_end_matches('/'), role.trim());
            let resp = self
                .http
                .get(&url)
                .timeout(Duration::from_secs(5))
                .send()
                .await
                .with_context(|| format!("fetch ECS RAM role STS from {url}"))?;
            if !resp.status().is_success() {
                bail!("ECS RAM role STS metadata returned {}", resp.status());
            }
            let parsed: AliyunRamStsResponse = resp
                .json()
                .await
                .context("parse Aliyun RAM STS metadata JSON")?;
            let exp_ms = DateTime::parse_from_rfc3339(&parsed.expiration)
                .ok()
                .map(|dt| dt.timestamp_millis());
            ActiveCredentials {
                access_key_id: parsed.access_key_id,
                access_key_secret: parsed.access_key_secret,
                security_token: Some(parsed.security_token),
                expires_at_ms: exp_ms,
            }
        } else {
            let (Some(ak), Some(sk)) = (
                self.cfg.access_key_id.as_deref(),
                self.cfg.access_key_secret.as_deref(),
            ) else {
                bail!("OSS credentials missing: configure ARB_OSS_RAM_ROLE or ARB_OSS_ACCESS_KEY_ID/SECRET");
            };
            ActiveCredentials {
                access_key_id: ak.to_string(),
                access_key_secret: sk.to_string(),
                security_token: self.cfg.security_token.clone(),
                expires_at_ms: None,
            }
        };
        *guard = Some(resolved.clone());
        Ok(resolved)
    }

    fn build_object_url(&self, clean_key: &str) -> Result<(String, String, String)> {
        let base = Url::parse(self.cfg.endpoint.trim())
            .with_context(|| format!("invalid ARB_OSS_ENDPOINT '{}'", self.cfg.endpoint))?;
        let host = base
            .host_str()
            .context("ARB_OSS_ENDPOINT missing host")?
            .to_string();
        let encoded_key = clean_key
            .split('/')
            .map(percent_encode_rfc3986)
            .collect::<Vec<_>>()
            .join("/");
        let is_ip_or_local =
            host.eq_ignore_ascii_case("localhost") || host.parse::<std::net::IpAddr>().is_ok();
        if is_ip_or_local {
            let host_hdr = match base.port() {
                Some(p) => format!("{host}:{p}"),
                None => host,
            };
            let canonical_uri = format!("/{}/{}", self.cfg.bucket, encoded_key);
            let full_url = format!("{}://{host_hdr}{canonical_uri}", base.scheme());
            return Ok((full_url, host_hdr, canonical_uri));
        }
        // 阿里云 OSS 生产域名强制要求 Virtual-Hosted 二级域名风格（`<bucket>.s3.oss-<region>.aliyuncs.com`）。
        let bucket_prefix = format!("{}.", self.cfg.bucket);
        let vh_host = if host.starts_with(&bucket_prefix) {
            host
        } else {
            format!("{}{host}", bucket_prefix)
        };
        let host_hdr = match base.port() {
            Some(p) => format!("{vh_host}:{p}"),
            None => vh_host,
        };
        let canonical_uri = format!("/{encoded_key}");
        let full_url = format!("{}://{host_hdr}{canonical_uri}", base.scheme());
        Ok((full_url, host_hdr, canonical_uri))
    }

    async fn throttle_upload_bytes(&self, bytes: u64) {
        let max_bps = self.cfg.max_upload_mbps.max(1) * 1_024 * 1_024;
        let wait_ms = (bytes.saturating_mul(1_000)) / max_bps;
        if wait_ms == 0 {
            return;
        }
        let sleep_dur = {
            let mut next_slot = self.rate_gate.lock();
            let now = Instant::now();
            let start = (*next_slot).max(now);
            *next_slot = start + Duration::from_millis(wait_ms.min(10_000));
            start.saturating_duration_since(now)
        };
        if !sleep_dur.is_zero() {
            tokio::time::sleep(sleep_dur).await;
        }
    }
}

/// 计算字节切片的 `CRC-64/ECMA-182` 十进制无符号字符串（与阿里云 `x-oss-hash-crc64ecma` 标准一致）。
pub fn compute_crc64_ecma_decimal(bytes: &[u8]) -> String {
    CRC64_ECMA.checksum(bytes).to_string()
}

/// 计算字节切片的 SHA-256 小写十六进制摘要。
pub fn sha256_hex_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn verify_crc64_header(headers: &HeaderMap, expected_crc: &str, key: &str) -> Result<()> {
    let Some(raw) = headers.get("x-oss-hash-crc64ecma") else {
        bail!(
            "FAIL-CLOSED missing x-oss-hash-crc64ecma integrity header for {key} (expected={expected_crc})"
        );
    };
    let remote = raw
        .to_str()
        .map_err(|_| anyhow::anyhow!("FAIL-CLOSED non-ASCII x-oss-hash-crc64ecma header for {key}"))?
        .trim();
    if remote.is_empty() || remote != expected_crc {
        bail!(
            "FAIL-CLOSED CRC64 mismatch for {key}: local={expected_crc}, remote={remote}"
        );
    }
    Ok(())
}

fn build_sigv4_put_header(
    creds: &ActiveCredentials,
    region: &str,
    date_scope: &str,
    amz_date: &str,
    host: &str,
    canonical_uri: &str,
    payload_sha256: &str,
) -> String {
    build_sigv4_header(
        "PUT",
        creds,
        region,
        date_scope,
        amz_date,
        host,
        canonical_uri,
        payload_sha256,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_sigv4_header(
    method: &str,
    creds: &ActiveCredentials,
    region: &str,
    date_scope: &str,
    amz_date: &str,
    host: &str,
    canonical_uri: &str,
    payload_sha256: &str,
) -> String {
    let scope = format!("{date_scope}/{region}/s3/aws4_request");
    let (canonical_headers, signed_headers) = match creds.security_token.as_deref() {
        Some(tok) => (
            format!(
                "host:{host}\nx-amz-content-sha256:{payload_sha256}\nx-amz-date:{amz_date}\nx-amz-security-token:{tok}\n"
            ),
            "host;x-amz-content-sha256;x-amz-date;x-amz-security-token",
        ),
        None => (
            format!(
                "host:{host}\nx-amz-content-sha256:{payload_sha256}\nx-amz-date:{amz_date}\n"
            ),
            "host;x-amz-content-sha256;x-amz-date",
        ),
    };
    let canonical_req = format!(
        "{method}\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_sha256}"
    );
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex_bytes(canonical_req.as_bytes())
    );
    let sig = compute_sigv4_signature(&creds.access_key_secret, date_scope, region, &string_to_sign);
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={sig}",
        creds.access_key_id
    )
}

fn compute_sigv4_signature(secret: &str, date: &str, region: &str, string_to_sign: &str) -> String {
    let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()))
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> Vec<u8> {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(key).expect("valid HMAC key");
    mac.update(msg);
    mac.finalize().into_bytes().to_vec()
}

fn percent_encode_rfc3986(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        let is_unreserved = byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~');
        if is_unreserved {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push_str(&format!("{byte:02X}"));
        }
    }
    out
}

fn env_non_empty(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verify_crc64_header_fails_closed_when_missing_empty_or_mismatched() {
        let expected = compute_crc64_ecma_decimal(b"parquet-payload");
        let empty_headers = HeaderMap::new();
        assert!(
            verify_crc64_header(&empty_headers, &expected, "v1/sample.parquet").is_err(),
            "missing x-oss-hash-crc64ecma header must fail closed"
        );

        let mut blank_headers = HeaderMap::new();
        blank_headers.insert("x-oss-hash-crc64ecma", HeaderValue::from_static("   "));
        assert!(verify_crc64_header(&blank_headers, &expected, "v1/sample.parquet").is_err());

        let mut bad_headers = HeaderMap::new();
        bad_headers.insert("x-oss-hash-crc64ecma", HeaderValue::from_static("12345"));
        assert!(verify_crc64_header(&bad_headers, &expected, "v1/sample.parquet").is_err());

        let mut ok_headers = HeaderMap::new();
        ok_headers.insert(
            "x-oss-hash-crc64ecma",
            HeaderValue::from_str(&expected).unwrap(),
        );
        assert!(verify_crc64_header(&ok_headers, &expected, "v1/sample.parquet").is_ok());
    }
}
