//! 集群内部 v3 强类型二进制总线协议（`ClusterWireFrameV3`）：
//! 基于 `bincode` 强类型信封 + `CRC-32C (Castagnoli)` 完整性校验 + `Snappy` 帧压缩 + 单调递增 `seq_id` 序列号，
//! 穿透现有 `:8080` WebSocket 反向代理，零运维改动替代纯文本 JSON 轮询与无校验裸字节帧。

use std::fmt;

use bincode::Options;
use crc::{Crc, CRC_32_ISCSI};
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// v3 强类型二进制总线 4 字节魔数头（`ArbitrageOS Wire v3 rev 1`）。
pub const WIRE_V3_MAGIC: [u8; 4] = *b"AW3\x01";
/// 触发 Snappy 压缩的最小未压缩字节阈值。
pub const WIRE_V3_SNAPPY_THRESHOLD_BYTES: usize = 160;
/// 单帧最大允许解压后字节上限（8 MiB，承载全量 `FullSync` 模型/成本表快照同时防御畸形压缩炸弹耗尽网关内存）。
pub const MAX_WIRE_V3_PAYLOAD_BYTES: usize = 8 * 1024 * 1024;
/// 单帧最大允许线缆包字节上限（必须与 Axum WS `.max_message_size(...)` 及客户端 WS 帧上限严格对齐）。
pub const MAX_WIRE_V3_ENVELOPE_BYTES: usize = MAX_WIRE_V3_PAYLOAD_BYTES + 4_096;
/// 集群 WebSocket 有界发送通道默认背压深度（防止慢消费者拖垮管控面内存）。
pub const WIRE_V3_BOUNDED_CHANNEL_CAPACITY: usize = 64;

/// Wire v3 强类型二进制帧编码显式错误（禁止超限或序列化异常时零日志静默吞没）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireV3EncodeError {
    /// 未压缩有效载荷超出 `MAX_WIRE_V3_PAYLOAD_BYTES` 上限。
    PayloadTooLarge {
        actual_bytes: usize,
        max_bytes: usize,
    },
    /// 封装后的 `WireEnvelopeV3` 超出 `MAX_WIRE_V3_ENVELOPE_BYTES` 线缆包上限。
    EnvelopeTooLarge {
        max_bytes: usize,
    },
    /// 结构体序列化失败。
    SerializationFailed(String),
}

impl fmt::Display for WireV3EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PayloadTooLarge {
                actual_bytes,
                max_bytes,
            } => write!(
                f,
                "Wire v3 payload size {actual_bytes} bytes exceeds MAX_WIRE_V3_PAYLOAD_BYTES ({max_bytes} bytes)"
            ),
            Self::EnvelopeTooLarge { max_bytes } => write!(
                f,
                "Wire v3 envelope exceeds MAX_WIRE_V3_ENVELOPE_BYTES ({max_bytes} bytes)"
            ),
            Self::SerializationFailed(detail) => {
                write!(f, "Wire v3 payload serialization failed: {detail}")
            }
        }
    }
}

impl std::error::Error for WireV3EncodeError {}

const CRC32C_ALGO: Crc<u32> = Crc::<u32>::new(&CRC_32_ISCSI);
const MAX_RUST_DECIMAL_SCALE: u8 = 28;

#[inline]
fn bounded_bincode_options(limit_bytes: usize) -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .reject_trailing_bytes()
        .with_limit(limit_bytes as u64)
}

/// 16 字节定长精确 `Decimal` 二进制传输包装器（基于 `Decimal::serialize` 96-bit 尾数与符号比例尺，损坏帧严格故障闭合拒收）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireDecimal128(pub [u8; 16]);

impl From<Decimal> for WireDecimal128 {
    fn from(value: Decimal) -> Self {
        Self(value.serialize())
    }
}

impl WireDecimal128 {
    /// 严格校验 16 字节 `Decimal` 比例尺与保留位，任何越界或损坏字节直接返回错误（Fail-Closed，严禁静默转 `0`）。
    pub fn try_to_decimal(self) -> Result<Decimal, &'static str> {
        let scale = self.0[2];
        let reserved_low = self.0[0] | self.0[1] | (self.0[3] & 0x7F);
        if scale > MAX_RUST_DECIMAL_SCALE || reserved_low != 0 {
            return Err("Corrupted WireDecimal128 scale or reserved bits (fail-closed)");
        }
        Ok(Decimal::deserialize(self.0))
    }
}

impl TryFrom<WireDecimal128> for Decimal {
    type Error = &'static str;

    fn try_from(value: WireDecimal128) -> Result<Self, Self::Error> {
        value.try_to_decimal()
    }
}

/// `bincode` 编码的集群 v3 强类型传输层帧信封（携带序列号、确认号、CRC32C 校验和与压缩标志）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireEnvelopeV3 {
    pub protocol_version: u16,
    pub seq_id: u64,
    pub ack_seq_id: u64,
    pub sent_at_ms: i64,
    pub compressed: bool,
    pub uncompressed_len: u32,
    pub crc32c: u32,
    pub payload: Vec<u8>,
}

/// 解码并校验通过后的 v3 总线帧结果。
#[derive(Debug, Clone)]
pub struct DecodedWireFrameV3<T> {
    pub seq_id: u64,
    pub ack_seq_id: u64,
    pub sent_at_ms: i64,
    pub crc32c: u32,
    pub payload: T,
}

/// 计算任意字节切片的 CRC-32C（Castagnoli）校验和，同时用于帧完整性核验与 O(1) 状态去重摘要。
#[inline]
pub fn compute_crc32c(bytes: &[u8]) -> u32 {
    CRC32C_ALGO.checksum(bytes)
}

/// 将帧头元数据（版本号、序号、确认号、发送时间戳、压缩标志与未压缩长度）与有效载荷一并纳入 CRC-32C 完整性校验。
#[inline]
fn compute_envelope_crc32c(
    protocol_version: u16,
    seq_id: u64,
    ack_seq_id: u64,
    sent_at_ms: i64,
    compressed: bool,
    uncompressed_len: u32,
    raw_bytes: &[u8],
) -> u32 {
    let mut digest = CRC32C_ALGO.digest();
    digest.update(&WIRE_V3_MAGIC);
    digest.update(&protocol_version.to_le_bytes());
    digest.update(&seq_id.to_le_bytes());
    digest.update(&ack_seq_id.to_le_bytes());
    digest.update(&sent_at_ms.to_le_bytes());
    digest.update(&[u8::from(compressed)]);
    digest.update(&uncompressed_len.to_le_bytes());
    digest.update(raw_bytes);
    digest.finalize()
}

/// 将任意不含 `deserialize_any` 的纯二进制结构体直接按受限 `bincode` + `CRC-32C` + `Snappy` 封装为 `AW3\x01` 帧。
pub fn encode_wire_v3_bincode<T: Serialize>(
    payload: &T,
    seq_id: u64,
    ack_seq_id: u64,
    sent_at_ms: i64,
) -> Result<Vec<u8>, WireV3EncodeError> {
    let raw_bytes = bounded_bincode_options(MAX_WIRE_V3_PAYLOAD_BYTES)
        .serialize(payload)
        .map_err(|err| {
            let msg = err.to_string();
            if msg.contains("size limit") {
                WireV3EncodeError::PayloadTooLarge {
                    actual_bytes: MAX_WIRE_V3_PAYLOAD_BYTES + 1,
                    max_bytes: MAX_WIRE_V3_PAYLOAD_BYTES,
                }
            } else {
                WireV3EncodeError::SerializationFailed(msg)
            }
        })?;
    pack_wire_v3_envelope_bytes(&raw_bytes, seq_id, ack_seq_id, sent_at_ms)
}

/// 解码由 `encode_wire_v3_bincode` 生成的纯 `bincode` 强类型二进制帧并严格核验魔数、预分配字节上限与 CRC-32C。
pub fn decode_wire_v3_bincode<T: DeserializeOwned>(frame_bytes: &[u8]) -> Option<DecodedWireFrameV3<T>> {
    let (env, raw_bytes) = unpack_wire_v3_envelope_bytes(frame_bytes)?;
    let decoded = bounded_bincode_options(MAX_WIRE_V3_PAYLOAD_BYTES)
        .deserialize::<T>(&raw_bytes)
        .ok()?;
    Some(DecodedWireFrameV3 {
        seq_id: env.seq_id,
        ack_seq_id: env.ack_seq_id,
        sent_at_ms: env.sent_at_ms,
        crc32c: env.crc32c,
        payload: decoded,
    })
}

/// 将包含 `Decimal` / 标签枚举的领域消息封装进 `AW3\x01` 帧头（附带 `seq_id`、`CRC-32C` 完整性校验与 Snappy 压缩）；
/// 超出 `MAX_WIRE_V3_PAYLOAD_BYTES` 或序列化失败时返回显式错误，严禁静默丢帧。
pub fn encode_wire_v3_typed<T: Serialize>(
    payload: &T,
    seq_id: u64,
    ack_seq_id: u64,
    sent_at_ms: i64,
) -> Result<Vec<u8>, WireV3EncodeError> {
    let raw_bytes = serde_json::to_vec(payload)
        .map_err(|err| WireV3EncodeError::SerializationFailed(err.to_string()))?;
    pack_wire_v3_envelope_bytes(&raw_bytes, seq_id, ack_seq_id, sent_at_ms)
}

/// 解码 `AW3\x01` 强类型总线帧（强制核验魔数头、预分配上限与 CRC-32C 校验和，零旧格式无校验降级分支）。
pub fn decode_wire_v3_typed<T: DeserializeOwned>(frame_bytes: &[u8]) -> Option<DecodedWireFrameV3<T>> {
    let (env, raw_bytes) = unpack_wire_v3_envelope_bytes(frame_bytes)?;
    let payload = serde_json::from_slice::<T>(&raw_bytes).ok()?;
    Some(DecodedWireFrameV3 {
        seq_id: env.seq_id,
        ack_seq_id: env.ack_seq_id,
        sent_at_ms: env.sent_at_ms,
        crc32c: env.crc32c,
        payload,
    })
}

/// 将原始有效载荷封装为 `AW3\x01` + 受限 `bincode(WireEnvelopeV3)` 字节流（帧头与载荷全覆盖 CRC-32C 校验，超限显式报错）。
pub fn pack_wire_v3_envelope_bytes(
    raw_bytes: &[u8],
    seq_id: u64,
    ack_seq_id: u64,
    sent_at_ms: i64,
) -> Result<Vec<u8>, WireV3EncodeError> {
    if raw_bytes.len() > MAX_WIRE_V3_PAYLOAD_BYTES {
        return Err(WireV3EncodeError::PayloadTooLarge {
            actual_bytes: raw_bytes.len(),
            max_bytes: MAX_WIRE_V3_PAYLOAD_BYTES,
        });
    }
    let uncompressed_len = raw_bytes.len() as u32;
    let (compressed, body) = if raw_bytes.len() >= WIRE_V3_SNAPPY_THRESHOLD_BYTES {
        match snap::raw::Encoder::new().compress_vec(raw_bytes) {
            Ok(comp) if comp.len() < raw_bytes.len() => (true, comp),
            _ => (false, raw_bytes.to_vec()),
        }
    } else {
        (false, raw_bytes.to_vec())
    };
    let protocol_version = 3u16;
    let crc32c = compute_envelope_crc32c(
        protocol_version,
        seq_id,
        ack_seq_id,
        sent_at_ms,
        compressed,
        uncompressed_len,
        raw_bytes,
    );
    let env = WireEnvelopeV3 {
        protocol_version,
        seq_id,
        ack_seq_id,
        sent_at_ms,
        compressed,
        uncompressed_len,
        crc32c,
        payload: body,
    };
    let encoded_env = bounded_bincode_options(MAX_WIRE_V3_ENVELOPE_BYTES)
        .serialize(&env)
        .map_err(|_| WireV3EncodeError::EnvelopeTooLarge {
            max_bytes: MAX_WIRE_V3_ENVELOPE_BYTES,
        })?;
    let mut out = Vec::with_capacity(WIRE_V3_MAGIC.len() + encoded_env.len());
    out.extend_from_slice(&WIRE_V3_MAGIC);
    out.extend_from_slice(&encoded_env);
    Ok(out)
}

/// 拆包 `AW3\x01` 帧头、拦截尾部多余字节与预分配炸弹、安全解压 Snappy 并验证帧头+载荷全覆盖 CRC-32C 校验和。
pub fn unpack_wire_v3_envelope_bytes(frame_bytes: &[u8]) -> Option<(WireEnvelopeV3, Vec<u8>)> {
    if frame_bytes.len() < WIRE_V3_MAGIC.len()
        || frame_bytes.len() > MAX_WIRE_V3_ENVELOPE_BYTES
        || frame_bytes[..4] != WIRE_V3_MAGIC
    {
        return None;
    }
    let body_slice = &frame_bytes[4..];
    let env: WireEnvelopeV3 =
        bounded_bincode_options(body_slice.len().min(MAX_WIRE_V3_ENVELOPE_BYTES))
            .deserialize(body_slice)
            .ok()?;
    if env.protocol_version != 3 || (env.uncompressed_len as usize) > MAX_WIRE_V3_PAYLOAD_BYTES {
        return None;
    }
    let raw_bytes = if env.compressed {
        let expected_len = snap::raw::decompress_len(&env.payload).ok()?;
        if expected_len > MAX_WIRE_V3_PAYLOAD_BYTES || expected_len != env.uncompressed_len as usize
        {
            return None;
        }
        snap::raw::Decoder::new()
            .decompress_vec(&env.payload)
            .ok()?
    } else {
        if env.payload.len() != env.uncompressed_len as usize {
            return None;
        }
        env.payload.clone()
    };
    let expected_crc = compute_envelope_crc32c(
        env.protocol_version,
        env.seq_id,
        env.ack_seq_id,
        env.sent_at_ms,
        env.compressed,
        env.uncompressed_len,
        &raw_bytes,
    );
    if expected_crc != env.crc32c {
        return None;
    }
    Some((env, raw_bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct PureBinaryDeltaAck {
        ok: bool,
        sync_digest: u64,
        lease_epoch: u64,
        price: WireDecimal128,
    }

    #[test]
    fn wire_v3_bincode_crc32c_and_snappy_roundtrip_and_tamper_rejection() {
        let sample = PureBinaryDeltaAck {
            ok: true,
            sync_digest: 0xDEAD_BEEF_CAFE_0001,
            lease_epoch: 7,
            price: WireDecimal128::from(dec!(95123.456789)),
        };
        let mut encoded = encode_wire_v3_bincode(&sample, 42, 41, 1_765_000_000_000).unwrap();
        assert_eq!(&encoded[..4], &WIRE_V3_MAGIC);

        let decoded: DecodedWireFrameV3<PureBinaryDeltaAck> =
            decode_wire_v3_bincode(&encoded).expect("valid v3 bincode frame decodes");
        assert_eq!(decoded.seq_id, 42);
        assert_eq!(decoded.ack_seq_id, 41);
        assert_eq!(decoded.payload, sample);
        assert_eq!(
            Decimal::try_from(decoded.payload.price).unwrap(),
            dec!(95123.456789)
        );

        // 损坏比例尺或保留位的 WireDecimal128 必须 Fail-Closed 报错，绝不能静默归零
        let corrupted_dec = WireDecimal128([0, 0, 99, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        assert!(corrupted_dec.try_to_decimal().is_err());

        // 尾部夹带任意多余字节必须被 reject_trailing_bytes 拦截
        let mut with_trailing = encoded.clone();
        with_trailing.push(0xAA);
        assert!(decode_wire_v3_bincode::<PureBinaryDeltaAck>(&with_trailing).is_none());

        // 篡改帧头 seq_id 字节：帧头 CRC-32C 必须立即拦截并返回 None！
        let mut tampered_header = encoded.clone();
        tampered_header[6] ^= 0x01;
        assert!(decode_wire_v3_bincode::<PureBinaryDeltaAck>(&tampered_header).is_none());

        // 篡改末尾单比特负载：CRC-32C 校验必须立即拦截并返回 None！
        let last = encoded.len() - 1;
        encoded[last] ^= 0x01;
        assert!(decode_wire_v3_bincode::<PureBinaryDeltaAck>(&encoded).is_none());

        // 构造 45 字节恶意的 `Vec<u8>` 64GiB 长度前缀预分配炸弹：受限 bincode 必须在分配前微秒级拦截返回 None！
        let mut oom_bomb = Vec::with_capacity(45);
        oom_bomb.extend_from_slice(&WIRE_V3_MAGIC);
        oom_bomb.extend_from_slice(&3u16.to_le_bytes()); // protocol_version
        oom_bomb.extend_from_slice(&1u64.to_le_bytes()); // seq_id
        oom_bomb.extend_from_slice(&0u64.to_le_bytes()); // ack_seq_id
        oom_bomb.extend_from_slice(&1_765_000_000_000i64.to_le_bytes()); // sent_at_ms
        oom_bomb.push(0u8); // compressed = false
        oom_bomb.extend_from_slice(&16u32.to_le_bytes()); // uncompressed_len
        oom_bomb.extend_from_slice(&0u32.to_le_bytes()); // crc32c
        oom_bomb.extend_from_slice(&(u64::MAX / 2).to_le_bytes()); // payload Vec<u8> 64GiB length bomb!
        assert!(unpack_wire_v3_envelope_bytes(&oom_bomb).is_none());
    }

    #[test]
    fn encode_wire_v3_typed_oversize_returns_explicit_error() {
        let oversized = "x".repeat(MAX_WIRE_V3_PAYLOAD_BYTES + 128);
        let err = encode_wire_v3_typed(&oversized, 1, 0, 1_765_000_000_000)
            .expect_err("oversized payload must fail closed with explicit error");
        assert!(matches!(
            err,
            WireV3EncodeError::PayloadTooLarge {
                actual_bytes,
                max_bytes: MAX_WIRE_V3_PAYLOAD_BYTES
            } if actual_bytes > MAX_WIRE_V3_PAYLOAD_BYTES
        ));
    }
}
