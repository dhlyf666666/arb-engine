//! 出站交易所与告警 Webhook SSRF 防护校验器及加盐 PBKDF2-HMAC-SHA256 密码哈希算法。

use anyhow::{Context, Result};
use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::cipher::fill_csprng_bytes;

type HmacSha256 = Hmac<Sha256>;

const PBKDF_V3_ROUNDS: u32 = if cfg!(debug_assertions) {
    25_000
} else {
    210_000
};
const MIN_PBKDF_ROUNDS: u32 = 25_000;
const MAX_PBKDF_ROUNDS: u32 = 1_000_000;

/// 判断 IPv4 地址是否属于 `0.0.0.0/8`（Linux 本机回环路由别名）、回环、私网、链路本地、云元数据（含阿里云 `100.100.100.200` CGNAT）或保留网段。
pub fn is_forbidden_ipv4(ipv4: std::net::Ipv4Addr) -> bool {
    let oct = ipv4.octets();
    let is_this_network = oct[0] == 0;
    let is_cgnat = oct[0] == 100 && (64..=127).contains(&oct[1]);
    let is_benchmark = oct[0] == 198 && (oct[1] == 18 || oct[1] == 19);
    is_this_network
        || ipv4.is_loopback()
        || ipv4.is_private()
        || ipv4.is_link_local()
        || ipv4.is_unspecified()
        || ipv4.is_broadcast()
        || ipv4.is_multicast()
        || ipv4.is_documentation()
        || is_cgnat
        || is_benchmark
}

/// 判断 IPv6 地址（含 `::ffff:a.b.c.d` IPv4 映射地址与 `64:ff9b::/96` NAT64 地址）是否属于禁止出站的内部/元数据网段。
pub fn is_forbidden_ipv6(ipv6: std::net::Ipv6Addr) -> bool {
    if let Some(mapped_v4) = ipv6.to_ipv4_mapped().or_else(|| ipv6.to_ipv4()) {
        if is_forbidden_ipv4(mapped_v4) {
            return true;
        }
    }
    let segs = ipv6.segments();
    // NAT64 Well-Known Prefix 64:ff9b::/96 与本地转换前缀 64:ff9b:1::/48 携带内嵌 IPv4
    if segs[0] == 0x0064 && (segs[1] == 0xff9b) {
        let embedded_v4 = std::net::Ipv4Addr::new(
            (segs[6] >> 8) as u8,
            (segs[6] & 0xff) as u8,
            (segs[7] >> 8) as u8,
            (segs[7] & 0xff) as u8,
        );
        if is_forbidden_ipv4(embedded_v4) {
            return true;
        }
    }
    let seg0 = segs[0];
    let is_ula = (seg0 & 0xfe00) == 0xfc00;
    let is_link_local = (seg0 & 0xffc0) == 0xfe80;
    let is_doc = seg0 == 0x2001 && segs[1] == 0x0db8;
    ipv6.is_loopback()
        || ipv6.is_unspecified()
        || ipv6.is_multicast()
        || is_ula
        || is_link_local
        || is_doc
}

/// 判断任意 `IpAddr` 是否属于禁止访问的内网、回环、链路本地或云元数据地址。
pub fn is_forbidden_ip_addr(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => is_forbidden_ipv4(v4),
        std::net::IpAddr::V6(v6) => is_forbidden_ipv6(v6),
    }
}

/// 判断主机名或字面量 IP 是否属于回环、私网、链路本地或云厂商元数据地址（防止 SSRF 探测内网）。
pub fn is_forbidden_internal_host(host: &str) -> bool {
    let mut h = host
        .trim()
        .trim_matches(|c| c == '[' || c == ']')
        .trim_end_matches('.')
        .to_lowercase();
    if let Some((addr_only, _zone)) = h.split_once('%') {
        h = addr_only.to_string();
    }
    if h.is_empty()
        || h == "localhost"
        || h.ends_with(".localhost")
        || h.ends_with(".local")
        || h.ends_with(".internal")
        || h.ends_with(".arpa")
        || h == "metadata"
        || h == "metadata.google.internal"
        || h == "instance-data"
    {
        return true;
    }
    if let Ok(ipv4) = h.parse::<std::net::Ipv4Addr>() {
        return is_forbidden_ipv4(ipv4);
    }
    if let Ok(ipv6) = h.parse::<std::net::Ipv6Addr>() {
        return is_forbidden_ipv6(ipv6);
    }
    // 拦截纯十进制整数或十六进制单段 IPv4 绕过写法（如 http://2130706433 或 http://0x7f000001）
    if h.chars().all(|c| c.is_ascii_digit()) {
        return true;
    }
    if let Some(hex_part) = h.strip_prefix("0x") {
        if !hex_part.is_empty() && hex_part.chars().all(|c| c.is_ascii_hexdigit()) {
            return true;
        }
    }
    false
}

/// 校验外部交易所网关 URL：强制要求 `https://` 或 `wss://` 协议且拒绝一切私网/回环/云元数据网段。
pub fn validate_outbound_exchange_url(raw_url: &str, allow_ws: bool) -> Result<()> {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        anyhow::bail!("Exchange endpoint URL cannot be empty");
    }
    let parsed = url::Url::parse(trimmed).context("Invalid exchange endpoint URL syntax")?;
    let scheme_ok = if allow_ws {
        matches!(parsed.scheme(), "wss" | "https")
    } else {
        parsed.scheme() == "https"
    };
    if !scheme_ok {
        anyhow::bail!(
            "Exchange endpoint '{}' must use encrypted HTTPS/WSS transport",
            trimmed
        );
    }
    let host = parsed.host_str().unwrap_or_default();
    if is_forbidden_internal_host(host) {
        anyhow::bail!(
            "SSRF Guard: Exchange endpoint host '{}' resolves to forbidden internal/private range",
            host
        );
    }
    Ok(())
}

/// 校验告警机器人 Webhook URL：强制 `https://`、拦截内网地址并限定飞书/Lark 或 Slack 官方回调域名。
pub fn validate_webhook_url(raw_url: &str, channel_kind: &str) -> Result<()> {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    let parsed = url::Url::parse(trimmed).context("Invalid webhook URL syntax")?;
    if parsed.scheme() != "https" {
        anyhow::bail!("Webhook URL must use https://");
    }
    let host = parsed.host_str().unwrap_or_default().to_lowercase();
    if is_forbidden_internal_host(&host) {
        anyhow::bail!("SSRF Guard: Webhook host '{}' is forbidden", host);
    }
    let allowed = match channel_kind {
        "feishu" => {
            host == "open.feishu.cn"
                || host.ends_with(".feishu.cn")
                || host == "open.larksuite.com"
                || host.ends_with(".larksuite.com")
        }
        "slack" => host == "hooks.slack.com" || host.ends_with(".slack.com"),
        _ => true,
    };
    if !allowed {
        anyhow::bail!(
            "Webhook domain '{}' is not an official {} webhook endpoint",
            host,
            channel_kind
        );
    }
    Ok(())
}

/// 执行外部 URL 语法校验 + 异步 DNS 解析全 IP 核验（拦截 `100.100.100.200.nip.io` 等 DNS 重绑定绕过访问云元数据与本机服务）。
pub async fn validate_outbound_url_resolved(
    raw_url: &str,
    allow_ws: bool,
) -> Result<Vec<std::net::SocketAddr>> {
    validate_outbound_exchange_url(raw_url, allow_ws)?;
    let parsed = url::Url::parse(raw_url.trim()).context("Invalid outbound URL")?;
    let host = parsed
        .host_str()
        .ok_or_else(|| anyhow::anyhow!("Outbound URL missing host"))?;
    let port = parsed.port_or_known_default().unwrap_or(443);
    let resolved: Vec<std::net::SocketAddr> = tokio::net::lookup_host((host, port))
        .await
        .with_context(|| format!("DNS resolution failed for outbound host '{}'", host))?
        .collect();
    if resolved.is_empty() {
        anyhow::bail!("DNS resolution returned 0 addresses for host '{}'", host);
    }
    for addr in &resolved {
        if is_forbidden_ip_addr(addr.ip()) {
            anyhow::bail!(
                "SSRF DNS Rebinding Guard: host '{}' resolved to forbidden internal/metadata IP '{}'",
                host,
                addr.ip()
            );
        }
    }
    Ok(resolved)
}

/// 校验告警机器人 Webhook URL 并执行异步 DNS 解析 IP 校验，阻断指向内网/云元数据 IP 的恶意域名记录。
pub async fn validate_webhook_url_resolved(raw_url: &str, channel_kind: &str) -> Result<()> {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    validate_webhook_url(trimmed, channel_kind)?;
    let _ = validate_outbound_url_resolved(trimmed, false).await?;
    Ok(())
}

/// Constant-time byte slice equality comparison to prevent timing side-channels.
pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn derive_salted_hash(username: &str, password: &str, salt: &[u8], rounds: u32) -> [u8; 32] {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(password.as_bytes())
        .expect("HMAC accepts arbitrary key length");
    mac.update(b"ARBITRAGE_OS_PWD_V2:");
    mac.update(username.to_lowercase().as_bytes());
    mac.update(b":");
    mac.update(salt);
    let mut block = mac.finalize().into_bytes();
    let mut acc = [0u8; 32];
    acc.copy_from_slice(&block);

    for _ in 1..rounds {
        let mut inner =
            <HmacSha256 as Mac>::new_from_slice(password.as_bytes()).expect("HMAC accepts any key");
        inner.update(&block);
        block = inner.finalize().into_bytes();
        for (a, b) in acc.iter_mut().zip(block.iter()) {
            *a ^= *b;
        }
    }
    acc
}

/// 生成带操作系统 CSPRNG 随机 128-bit 盐值的高轮次 HMAC-SHA256 密码哈希（`pbkdf:v3:<rounds>:<salt_hex>:<hash_hex>`）。
pub fn hash_password(username: &str, password: &str) -> String {
    let mut salt = [0u8; 16];
    fill_csprng_bytes(&mut salt).expect("OS CSPRNG must be available for password salting");
    let derived = derive_salted_hash(username, password, &salt, PBKDF_V3_ROUNDS);
    format!(
        "pbkdf:v3:{}:{}:{}",
        PBKDF_V3_ROUNDS,
        hex::encode(salt),
        hex::encode(derived)
    )
}

/// 校验密码哈希：仅接受高轮次加盐 `pbkdf:v3:` 格式（物理移除 10,000 轮弱 `pbkdf:v2:` 历史降级分支）。
pub fn verify_password(username: &str, password: &str, stored_hash: &str) -> bool {
    let Some(rest) = stored_hash.strip_prefix("pbkdf:v3:") else {
        return false;
    };
    let mut parts = rest.splitn(3, ':');
    let (Some(rounds_str), Some(salt_hex), Some(expected_hex)) =
        (parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    let Ok(rounds) = rounds_str.parse::<u32>() else {
        return false;
    };
    if !(MIN_PBKDF_ROUNDS..=MAX_PBKDF_ROUNDS).contains(&rounds) {
        return false;
    }
    let (Ok(salt), Ok(expected_bytes)) = (hex::decode(salt_hex), hex::decode(expected_hex)) else {
        return false;
    };
    let actual = derive_salted_hash(username, password, &salt, rounds);
    constant_time_eq(&actual, &expected_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ssrf_blocks_zero_network_ipv6_mapped_cgnat_metadata_and_trailing_dot_localhost() {
        assert!(is_forbidden_internal_host("0.0.0.0"));
        assert!(is_forbidden_internal_host("0.0.0.1"));
        assert!(is_forbidden_internal_host("0.255.255.255"));
        assert!(is_forbidden_internal_host("localhost."));
        assert!(is_forbidden_internal_host("api.localhost."));
        assert!(is_forbidden_internal_host("[::ffff:0.0.0.1]"));
        assert!(is_forbidden_internal_host("[::ffff:100.100.100.200]"));
        assert!(is_forbidden_internal_host("::ffff:169.254.169.254"));
        assert!(is_forbidden_internal_host("[::ffff:127.0.0.1]"));
        assert!(is_forbidden_internal_host("[64:ff9b::100.100.100.200]"));
        assert!(is_forbidden_internal_host("2130706433"));
        assert!(is_forbidden_internal_host("0x7f000001"));
        assert!(!is_forbidden_internal_host("api.binance.com"));
        assert!(validate_outbound_exchange_url("https://0.0.0.1:8080/v1", false).is_err());
        assert!(validate_outbound_exchange_url("https://[::ffff:100.100.100.200]/v1", false).is_err());
        assert!(validate_outbound_exchange_url("https://localhost./v1", false).is_err());
    }
}

