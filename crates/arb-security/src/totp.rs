//! RFC 6238 Google Authenticator (TOTP) 密码学动态口令生成、校验与 Base32 编解码模块。
//!
//! 仅承担无状态的 TOTP 密钥安全随机生成、`otpauth://` URI 拼装、6 位动态码计算与防重放时间步验证职责。

use anyhow::{anyhow, bail, Result};
use hmac::{Hmac, Mac};
use rand::rngs::OsRng;
use rand::RngCore;
use sha1::Sha1;

type HmacSha1 = Hmac<Sha1>;

/// Google Authenticator 推荐 160-bit (20 字节) 种子长度，对应无填充 32 位 Base32 字符。
pub const TOTP_SECRET_BYTES: usize = 20;
/// RFC 6238 标准时间步长（30 秒）。
pub const TOTP_STEP_SECS: i64 = 30;
/// Google Authenticator 标准动态口令位数（6 位十进制数字）。
pub const TOTP_DIGITS_LEN: usize = 6;

const TOTP_DIGITS_MOD: u32 = 1_000_000;
const TOTP_ALLOWED_SKEW_STEPS: i64 = 1;
const BASE32_ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

/// 使用操作系统密码学安全随机源（`OsRng`）生成 160-bit TOTP 种子并编码为无填充 Base32 字符串；随机源不可用时直接报错拒绝降级。
pub fn generate_totp_secret_base32() -> Result<String> {
    let mut raw = [0u8; TOTP_SECRET_BYTES];
    OsRng
        .try_fill_bytes(&mut raw)
        .map_err(|e| anyhow!("OS CSPRNG unavailable when generating TOTP secret: {}", e))?;
    Ok(base32_encode_nopad(&raw))
}

/// 将字节切片按 RFC 4648 Base32 编码为大写无填充（无 `=`）字符串，兼容 iOS / Android Google Authenticator。
pub fn base32_encode_nopad(data: &[u8]) -> String {
    if data.is_empty() {
        return String::new();
    }
    let mut out = String::with_capacity((data.len() * 8).div_ceil(5));
    let mut buffer: u32 = 0;
    let mut bits_left: u32 = 0;
    for &byte in data {
        buffer = (buffer << 8) | u32::from(byte);
        bits_left += 8;
        while bits_left >= 5 {
            bits_left -= 5;
            let idx = ((buffer >> bits_left) & 0x1f) as usize;
            out.push(BASE32_ALPHABET[idx] as char);
        }
    }
    if bits_left > 0 {
        let idx = ((buffer << (5 - bits_left)) & 0x1f) as usize;
        out.push(BASE32_ALPHABET[idx] as char);
    }
    out
}

/// 解码 RFC 4648 Base32 字符串（大小写不敏感，自动忽略空格、连字符与尾部 `=` 填充）。
pub fn base32_decode_flexible(encoded: &str) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity((encoded.len() * 5) / 8 + 1);
    let mut buffer: u32 = 0;
    let mut bits_left: u32 = 0;

    for ch in encoded.chars() {
        if ch.is_ascii_whitespace() || ch == '-' || ch == '=' {
            continue;
        }
        let val: u32 = match ch.to_ascii_uppercase() {
            'A'..='Z' => (ch.to_ascii_uppercase() as u32) - ('A' as u32),
            '2'..='7' => (ch as u32) - ('2' as u32) + 26,
            _ => bail!("Invalid Base32 character in TOTP secret"),
        };
        buffer = (buffer << 5) | val;
        bits_left += 5;
        if bits_left >= 8 {
            bits_left -= 8;
            out.push(((buffer >> bits_left) & 0xff) as u8);
        }
    }
    if out.is_empty() {
        bail!("Decoded TOTP secret cannot be empty");
    }
    Ok(out)
}

/// 按 RFC 4226 / RFC 6238 计算指定 30 秒时间步（`step`）对应的 6 位十进制动态验证码。
pub fn generate_totp_code_for_step(secret_base32: &str, step: i64) -> Result<String> {
    if step < 0 {
        bail!("TOTP time step must be non-negative");
    }
    let key_bytes = base32_decode_flexible(secret_base32)?;
    let counter_be = (step as u64).to_be_bytes();
    let mut mac =
        <HmacSha1 as Mac>::new_from_slice(&key_bytes).map_err(|_| anyhow!("Invalid HMAC key"))?;
    mac.update(&counter_be);
    let digest = mac.finalize().into_bytes();

    let offset = (digest[19] & 0x0f) as usize;
    let binary = ((u32::from(digest[offset] & 0x7f)) << 24)
        | (u32::from(digest[offset + 1]) << 16)
        | (u32::from(digest[offset + 2]) << 8)
        | u32::from(digest[offset + 3]);
    let otp = binary % TOTP_DIGITS_MOD;
    Ok(format!("{:0width$}", otp, width = TOTP_DIGITS_LEN))
}

/// 在 `±1` 个时间步（容忍 `±30s` 时钟轻微漂移）内常量时间校验用户提交的 6 位动态口令，并强制要求命中步数严格大于 `last_used_step` 以阻断同窗口重放攻击。
/// 验证通过时返回命中的时间步编号 `Some(step)`，未命中或重放时返回 `None`。
pub fn verify_totp_code(
    secret_base32: &str,
    raw_code: &str,
    unix_secs: i64,
    last_used_step: Option<i64>,
) -> Result<Option<i64>> {
    let normalized: String = raw_code
        .chars()
        .filter(|c| !c.is_ascii_whitespace() && *c != '-')
        .collect();
    if normalized.len() != TOTP_DIGITS_LEN || !normalized.bytes().all(|b| b.is_ascii_digit()) {
        return Ok(None);
    }

    let current_step = unix_secs.div_euclid(TOTP_STEP_SECS);
    for skew in [0i64, -TOTP_ALLOWED_SKEW_STEPS, TOTP_ALLOWED_SKEW_STEPS] {
        let candidate_step = current_step + skew;
        if candidate_step < 0 {
            continue;
        }
        if last_used_step.is_some_and(|prev| candidate_step <= prev) {
            continue;
        }
        let expected = generate_totp_code_for_step(secret_base32, candidate_step)?;
        if super::constant_time_eq_str(&expected, &normalized) {
            return Ok(Some(candidate_step));
        }
    }
    Ok(None)
}

/// 组装兼容 Google Authenticator 扫码导入的 `otpauth://totp/...` 标准 URI。
pub fn build_otpauth_uri(issuer: &str, account_name: &str, secret_base32: &str) -> String {
    let enc_issuer: String = url::form_urlencoded::byte_serialize(issuer.trim().as_bytes()).collect();
    let enc_account: String =
        url::form_urlencoded::byte_serialize(account_name.trim().as_bytes()).collect();
    format!(
        "otpauth://totp/{}:{}?secret={}&issuer={}&algorithm=SHA1&digits={}&period={}",
        enc_issuer,
        enc_account,
        secret_base32.trim(),
        enc_issuer,
        TOTP_DIGITS_LEN,
        TOTP_STEP_SECS
    )
}
