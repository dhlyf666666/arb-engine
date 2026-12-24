use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::market::store::MarketStore;
use crate::market::{
    connect_low_latency_ws, global_ws_synthetic_seq_counter, resolve_venue_event_timestamp_ms,
    SymbolNormalizer,
};
use crate::types::{
    to_exchange_symbol, ExchangeId, FeedSource, FundingRateTick, InstrumentType, OrderBookSnapshot,
    PriceLevel,
};

const MAX_DECOMPRESSED_WS_BYTES: usize = 2 * 1024 * 1024;
/// 单条 Hotcoin WebSocket 连接复用的解压缓冲区初始容量（字节），消除逐帧堆内存重分配。
const HOTCOIN_INFLATE_SCRATCH_INIT_BYTES: usize = 32 * 1024;
/// 解压缓冲区空闲收缩上限（字节），防止偶发巨帧导致常驻内存偏高。
const HOTCOIN_INFLATE_SCRATCH_MAX_KEEP_BYTES: usize = 256 * 1024;

const LEN_BASES: [usize; 29] = [
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131,
    163, 195, 227, 258,
];
const LEN_EXTRA: [u8; 29] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
];
const DIST_BASES: [usize; 30] = [
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537,
    2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577,
];
const DIST_EXTRA: [u8; 30] = [
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13,
    13,
];
const CL_ORDER: [usize; 19] = [
    16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15,
];

const fn build_crc32_ieee_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ 0xEDB8_8320;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

const CRC32_IEEE_TABLE: [u32; 256] = build_crc32_ieee_table();

/// 计算 RFC 1952 GZIP 规范要求的 IEEE 802.3 CRC-32 校验和。
#[inline]
fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in bytes {
        let idx = ((crc ^ (b as u32)) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32_IEEE_TABLE[idx];
    }
    !crc
}

/// Hotcoin WebSocket 单帧解析结果（涵盖心跳应答、现货/永续深度、空边或倒挂异常盘口作废与永续资金费率）。
#[derive(Debug, Clone)]
pub enum ParsedHotcoinWsFrame {
    Ping(String),
    Pong,
    OrderBook(OrderBookSnapshot),
    InvalidOrderBook {
        symbol: String,
        reason: &'static str,
    },
    Funding(Vec<HotcoinFundingItem>),
}

/// Hotcoin 永续合约单币对资金费率条目。
#[derive(Debug, Clone)]
pub struct HotcoinFundingItem {
    pub symbol: String,
    pub funding_rate: Decimal,
    pub mark_price: Option<Decimal>,
    pub index_price: Option<Decimal>,
    pub next_funding_time_ms: i64,
    pub timestamp_ms: i64,
}

struct BitReader<'a> {
    data: &'a [u8],
    byte_pos: usize,
    bit_pos: u8,
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self {
            data,
            byte_pos: 0,
            bit_pos: 0,
        }
    }

    fn read_bits(&mut self, count: u8) -> Option<u32> {
        let mut val = 0u32;
        for shift in 0..count {
            if self.byte_pos >= self.data.len() {
                return None;
            }
            let bit = (self.data[self.byte_pos] >> self.bit_pos) & 1;
            val |= (bit as u32) << shift;
            self.bit_pos += 1;
            if self.bit_pos == 8 {
                self.bit_pos = 0;
                self.byte_pos += 1;
            }
        }
        Some(val)
    }

    fn align_byte(&mut self) {
        if self.bit_pos != 0 {
            self.bit_pos = 0;
            self.byte_pos += 1;
        }
    }

    fn read_bytes(&mut self, len: usize) -> Option<&'a [u8]> {
        self.align_byte();
        let end = self.byte_pos.checked_add(len)?;
        if end > self.data.len() {
            return None;
        }
        let slice = &self.data[self.byte_pos..end];
        self.byte_pos = end;
        Some(slice)
    }
}

struct HuffmanDecoder {
    counts: [u16; 16],
    symbols: Vec<u16>,
}

impl HuffmanDecoder {
    fn from_lengths(lengths: &[u8]) -> Option<Self> {
        let mut counts = [0u16; 16];
        let mut total = 0usize;
        for &len in lengths {
            if len as usize > 15 {
                return None;
            }
            if len > 0 {
                counts[len as usize] += 1;
                total += 1;
            }
        }
        let mut offsets = [0usize; 16];
        let mut sum = 0usize;
        for bits in 1..=15 {
            offsets[bits] = sum;
            sum += counts[bits] as usize;
        }
        let mut symbols = vec![0u16; total];
        for (sym, &len) in lengths.iter().enumerate() {
            if len > 0 {
                let slot = offsets[len as usize];
                symbols[slot] = sym as u16;
                offsets[len as usize] += 1;
            }
        }
        Some(Self { counts, symbols })
    }

    fn decode(&self, reader: &mut BitReader<'_>) -> Option<u16> {
        let mut code = 0i32;
        let mut first = 0i32;
        let mut index = 0usize;
        for len in 1..=15 {
            code |= reader.read_bits(1)? as i32;
            let count = self.counts[len] as i32;
            if code - count < first {
                return self.symbols.get(index + (code - first) as usize).copied();
            }
            index += count as usize;
            first = (first + count) << 1;
            code <<= 1;
        }
        None
    }
}

fn skip_gzip_header(raw: &[u8]) -> Option<&[u8]> {
    if raw.len() < 18 || raw[0] != 0x1f || raw[1] != 0x8b || raw[2] != 8 {
        return None;
    }
    let flg = raw[3];
    let mut pos = 10usize;
    if (flg & 0x04) != 0 {
        let xlen = u16::from_le_bytes([*raw.get(pos)?, *raw.get(pos + 1)?]) as usize;
        pos = pos.checked_add(2 + xlen)?;
    }
    if (flg & 0x08) != 0 {
        while *raw.get(pos)? != 0 {
            pos += 1;
        }
        pos += 1;
    }
    if (flg & 0x10) != 0 {
        while *raw.get(pos)? != 0 {
            pos += 1;
        }
        pos += 1;
    }
    if (flg & 0x02) != 0 {
        pos = pos.checked_add(2)?;
    }
    let deflate_end = raw.len().checked_sub(8)?;
    (pos <= deflate_end).then(|| &raw[pos..deflate_end])
}

/// 获取进程级全局缓存的 RFC 1951 静态霍夫曼解码表，消除固定压缩块逐帧建表开销。
fn cached_fixed_huffman_tables() -> Option<&'static (HuffmanDecoder, HuffmanDecoder)> {
    static FIXED_TABLES: OnceLock<Option<(HuffmanDecoder, HuffmanDecoder)>> = OnceLock::new();
    FIXED_TABLES
        .get_or_init(|| {
            let mut lit_lens = [8u8; 288];
            lit_lens[144..=255].fill(9);
            lit_lens[256..=279].fill(7);
            let dist_lens = [5u8; 32];
            Some((
                HuffmanDecoder::from_lengths(&lit_lens)?,
                HuffmanDecoder::from_lengths(&dist_lens)?,
            ))
        })
        .as_ref()
}

fn build_dynamic_huffman_tables(
    reader: &mut BitReader<'_>,
) -> Option<(HuffmanDecoder, HuffmanDecoder)> {
    let hlit = reader.read_bits(5)? as usize + 257;
    let hdist = reader.read_bits(5)? as usize + 1;
    let hclen = reader.read_bits(4)? as usize + 4;

    let mut cl_lens = [0u8; 19];
    for i in 0..hclen {
        cl_lens[CL_ORDER[i]] = reader.read_bits(3)? as u8;
    }
    let cl_dec = HuffmanDecoder::from_lengths(&cl_lens)?;

    let total = hlit + hdist;
    let mut all_lens = Vec::with_capacity(total);
    while all_lens.len() < total {
        match cl_dec.decode(reader)? {
            sym @ 0..=15 => all_lens.push(sym as u8),
            16 => {
                let prev = *all_lens.last()?;
                let rep = reader.read_bits(2)? as usize + 3;
                all_lens.resize((all_lens.len() + rep).min(total), prev);
            }
            17 => {
                let rep = reader.read_bits(3)? as usize + 3;
                all_lens.resize((all_lens.len() + rep).min(total), 0);
            }
            18 => {
                let rep = reader.read_bits(7)? as usize + 11;
                all_lens.resize((all_lens.len() + rep).min(total), 0);
            }
            _ => return None,
        }
    }
    Some((
        HuffmanDecoder::from_lengths(&all_lens[..hlit])?,
        HuffmanDecoder::from_lengths(&all_lens[hlit..])?,
    ))
}

fn inflate_huffman_block(
    reader: &mut BitReader<'_>,
    lit_dec: &HuffmanDecoder,
    dist_dec: &HuffmanDecoder,
    out: &mut Vec<u8>,
) -> Option<()> {
    loop {
        let sym = lit_dec.decode(reader)? as usize;
        if sym < 256 {
            if out.len() >= MAX_DECOMPRESSED_WS_BYTES {
                return None;
            }
            out.push(sym as u8);
        } else if sym == 256 {
            return Some(());
        } else {
            let len_idx = sym.checked_sub(257)?;
            let copy_len =
                *LEN_BASES.get(len_idx)? + reader.read_bits(*LEN_EXTRA.get(len_idx)?)? as usize;
            let dist_idx = dist_dec.decode(reader)? as usize;
            let distance =
                *DIST_BASES.get(dist_idx)? + reader.read_bits(*DIST_EXTRA.get(dist_idx)?)? as usize;
            if distance == 0
                || distance > out.len()
                || out.len() + copy_len > MAX_DECOMPRESSED_WS_BYTES
            {
                return None;
            }
            if distance >= copy_len {
                let start = out.len() - distance;
                out.extend_from_within(start..start + copy_len);
            } else {
                for _ in 0..copy_len {
                    let b = out[out.len() - distance];
                    out.push(b);
                }
            }
        }
    }
}

/// 将 Hotcoin WebSocket 帧零重分配解压或零拷贝借用到调用方复用缓冲区中。
pub fn decode_hotcoin_ws_bytes_into<'a>(
    raw: &'a [u8],
    scratch: &'a mut Vec<u8>,
) -> Option<&'a str> {
    if raw.len() >= 2 && raw[0] == 0x1f && raw[1] == 0x8b {
        if scratch.capacity() > HOTCOIN_INFLATE_SCRATCH_MAX_KEEP_BYTES {
            *scratch = Vec::with_capacity(HOTCOIN_INFLATE_SCRATCH_INIT_BYTES);
        } else {
            scratch.clear();
        }
        let deflate_slice = skip_gzip_header(raw)?;
        let reserve_hint = deflate_slice.len().saturating_mul(3).min(65536);
        if scratch.capacity() < reserve_hint {
            scratch.reserve(reserve_hint - scratch.capacity());
        }
        let mut reader = BitReader::new(deflate_slice);
        loop {
            let is_final = reader.read_bits(1)? == 1;
            match reader.read_bits(2)? {
                0 => {
                    let hdr = reader.read_bytes(4)?;
                    let len = u16::from_le_bytes([hdr[0], hdr[1]]) as usize;
                    let nlen = u16::from_le_bytes([hdr[2], hdr[3]]);
                    if (len as u16) != !nlen || scratch.len() + len > MAX_DECOMPRESSED_WS_BYTES {
                        return None;
                    }
                    scratch.extend_from_slice(reader.read_bytes(len)?);
                }
                1 => {
                    let (lit, dist) = cached_fixed_huffman_tables()?;
                    inflate_huffman_block(&mut reader, lit, dist, scratch)?;
                }
                2 => {
                    let (lit, dist) = build_dynamic_huffman_tables(&mut reader)?;
                    inflate_huffman_block(&mut reader, &lit, &dist, scratch)?;
                }
                _ => return None,
            }
            if is_final {
                break;
            }
        }
        let trailer_start = raw.len().checked_sub(8)?;
        let trailer = &raw[trailer_start..];
        let expected_crc32 = u32::from_le_bytes([trailer[0], trailer[1], trailer[2], trailer[3]]);
        let expected_isize = u32::from_le_bytes([trailer[4], trailer[5], trailer[6], trailer[7]]);
        if (scratch.len() as u32) != expected_isize || crc32_ieee(scratch) != expected_crc32 {
            return None;
        }
        std::str::from_utf8(scratch).ok()
    } else {
        std::str::from_utf8(raw).ok()
    }
}

/// 解码 Hotcoin WebSocket 消息字节：自动识别 RFC 1952 GZIP 二进制压缩帧与明文 UTF-8 JSON 帧。
pub fn decode_hotcoin_ws_bytes(raw: &[u8]) -> Option<String> {
    let mut scratch = Vec::new();
    decode_hotcoin_ws_bytes_into(raw, &mut scratch).map(str::to_string)
}

fn parse_decimal_val(v: &Value) -> Option<Decimal> {
    if let Some(s) = v.as_str() {
        Decimal::from_str(s.trim()).ok()
    } else if let Some(f) = v.as_f64() {
        Decimal::from_f64(f)
    } else {
        v.as_i64().map(Decimal::from)
    }
}

fn parse_i64_val(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
}

fn parse_price_levels(arr: Option<&Vec<Value>>) -> Vec<PriceLevel> {
    let Some(items) = arr else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(items.len().min(20));
    for row in items {
        let Some(pair) = row.as_array() else {
            continue;
        };
        if pair.len() < 2 {
            continue;
        }
        if let (Some(price), Some(quantity)) =
            (parse_decimal_val(&pair[0]), parse_decimal_val(&pair[1]))
        {
            if price > Decimal::ZERO && quantity > Decimal::ZERO {
                out.push(PriceLevel { price, quantity });
            }
        }
    }
    out
}

fn extract_channel_symbol(ch: &str) -> Option<&str> {
    if let Some(rest) = ch.strip_prefix("market.") {
        rest.split('.').next()
    } else if let Some(rest) = ch.strip_prefix("perpetual.depth.") {
        Some(rest)
    } else {
        None
    }
}

/// Hotcoin 单帧解析上下文（收敛预编译符号表、市场类型与序列号生成器，使参数 `<= 5` 个）。
struct HotcoinParseContext<'a> {
    normalizer: &'a SymbolNormalizer,
    instrument: InstrumentType,
    seq_counter: &'a AtomicU64,
}

fn build_normalized_book(
    raw_sym: &str,
    ctx: &HotcoinParseContext<'_>,
    body: &Value,
    ts_ms: i64,
) -> Option<ParsedHotcoinWsFrame> {
    let symbol = ctx.normalizer.resolve(raw_sym)?.to_string();
    let bids_arr = body
        .get("bids")
        .or_else(|| body.get("buys"))
        .or_else(|| body.get("b"))
        .and_then(Value::as_array);
    let asks_arr = body
        .get("asks")
        .or_else(|| body.get("sells"))
        .or_else(|| body.get("a"))
        .and_then(Value::as_array);

    let mut bids = parse_price_levels(bids_arr);
    let mut asks = parse_price_levels(asks_arr);
    if bids.is_empty() || asks.is_empty() {
        return Some(ParsedHotcoinWsFrame::InvalidOrderBook {
            symbol,
            reason: "hotcoin_depth_empty_side",
        });
    }

    bids.sort_by_key(|x| std::cmp::Reverse(x.price));
    asks.sort_by_key(|x| x.price);
    // 撮合瞬态出现买一 >= 卖一交叉帧时显式作废旧盘口并丢弃该帧，严禁残留陈旧快照或翻转买卖盘污染顶层
    if bids[0].price >= asks[0].price {
        return Some(ParsedHotcoinWsFrame::InvalidOrderBook {
            symbol,
            reason: "hotcoin_depth_crossed",
        });
    }
    bids.truncate(50);
    asks.truncate(50);

    Some(ParsedHotcoinWsFrame::OrderBook(OrderBookSnapshot {
        exchange: ExchangeId::Hotcoin,
        symbol,
        instrument: ctx.instrument,
        bids,
        asks,
        timestamp_ms: ts_ms,
        sequence: ctx.seq_counter.fetch_add(1, Ordering::Relaxed),
        source: FeedSource::LiveWs,
    }))
}

/// 解析单帧解压后的 Hotcoin WebSocket JSON（兼容现货 `market.<sym>.trade.depth`、永续 `biz=perpetual` 与心跳）。
pub fn parse_hotcoin_ws_frame(
    text: &str,
    symbols: &[String],
    instrument: InstrumentType,
    seq_counter: &AtomicU64,
) -> Option<ParsedHotcoinWsFrame> {
    let normalizer = SymbolNormalizer::new(symbols);
    let ctx = HotcoinParseContext {
        normalizer: &normalizer,
        instrument,
        seq_counter,
    };
    parse_hotcoin_ws_frame_fast(text, &ctx)
}

/// 基于预编译 `O(1)` 符号表解析单帧 Hotcoin JSON，消除高频深度与费率推送中的线性符号扫描。
fn parse_hotcoin_ws_frame_fast(
    text: &str,
    ctx: &HotcoinParseContext<'_>,
) -> Option<ParsedHotcoinWsFrame> {
    let root: Value = serde_json::from_str(text).ok()?;
    if let Some(ping_val) = root.get("ping") {
        return Some(ParsedHotcoinWsFrame::Ping(
            json!({ "pong": ping_val }).to_string(),
        ));
    }
    if root.get("event").and_then(Value::as_str) == Some("ping") {
        return Some(ParsedHotcoinWsFrame::Ping(
            r#"{"event":"pong"}"#.to_string(),
        ));
    }
    if root.get("pong").is_some() || root.get("event").and_then(Value::as_str) == Some("pong") {
        return Some(ParsedHotcoinWsFrame::Pong);
    }

    let local_recv_ms = Utc::now().timestamp_millis();
    let raw_ts = root
        .get("ts")
        .or_else(|| root.get("time"))
        .and_then(parse_i64_val);
    let now_ms = resolve_venue_event_timestamp_ms(raw_ts, local_recv_ms);

    if let Some(ch) = root.get("ch").and_then(Value::as_str) {
        if ch.contains("depth") {
            let body = root.get("tick").or_else(|| root.get("data"))?;
            let raw_sym = extract_channel_symbol(ch)
                .or_else(|| body.get("symbol").and_then(Value::as_str))?;
            return build_normalized_book(raw_sym, ctx, body, now_ms);
        }
    }

    let msg_type = root.get("type").and_then(Value::as_str).or_else(|| {
        root.get("params")
            .and_then(|p| p.get("type"))
            .and_then(Value::as_str)
    });

    let is_tuple_funding = root
        .get("data")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_array)
        .is_some_and(|t| t.len() >= 6 && t[0].is_string());

    if msg_type == Some("fund_rates") || is_tuple_funding {
        let data = root.get("data")?;
        let items = parse_perp_funding_items(data, ctx.normalizer, now_ms);
        return (!items.is_empty()).then_some(ParsedHotcoinWsFrame::Funding(items));
    }

    if msg_type == Some("depth") || root.get("biz").and_then(Value::as_str) == Some("perpetual") {
        let body = root.get("data").or_else(|| root.get("tick"))?;
        let raw_sym = root
            .get("contractCode")
            .and_then(Value::as_str)
            .or_else(|| body.get("contractCode").and_then(Value::as_str))
            .or_else(|| body.get("symbol").and_then(Value::as_str))?;
        return build_normalized_book(raw_sym, ctx, body, now_ms);
    }

    None
}

fn parse_perp_funding_items(
    data: &Value,
    normalizer: &SymbolNormalizer,
    now_ms: i64,
) -> Vec<HotcoinFundingItem> {
    let mut out = Vec::new();
    let entries: Vec<&Value> = if let Some(arr) = data.as_array() {
        arr.iter().collect()
    } else if data.is_object() {
        vec![data]
    } else {
        return out;
    };

    for item in entries {
        if let Some(tuple) = item.as_array() {
            if let Some(parsed) = parse_tuple_funding_item(tuple, normalizer, now_ms) {
                out.push(parsed);
            }
            continue;
        }
        if let Some(parsed) = parse_object_funding_item(item, normalizer, now_ms) {
            out.push(parsed);
        }
    }
    out
}

/// 解析 Hotcoin 永续合约二维数组格式的资金费率条目。
fn parse_tuple_funding_item(
    tuple: &[Value],
    normalizer: &SymbolNormalizer,
    now_ms: i64,
) -> Option<HotcoinFundingItem> {
    if tuple.len() < 4 {
        return None;
    }
    let raw_sym = tuple[0].as_str()?;
    let symbol = normalizer.resolve(raw_sym)?.to_string();
    let funding_rate = parse_decimal_val(&tuple[3])?;
    let mark_price = parse_decimal_val(&tuple[1]).filter(|p| *p > Decimal::ZERO);
    let index_price = parse_decimal_val(&tuple[2]).filter(|p| *p > Decimal::ZERO);
    let raw_next = tuple.get(5).and_then(parse_i64_val).unwrap_or(0);
    let next_ts = if raw_next > 1_000_000_000_000 {
        raw_next
    } else if raw_next > 0 {
        now_ms + raw_next
    } else {
        now_ms + 8 * 3_600_000
    };
    Some(HotcoinFundingItem {
        symbol,
        funding_rate,
        mark_price,
        index_price,
        next_funding_time_ms: next_ts,
        timestamp_ms: now_ms,
    })
}

/// 解析 Hotcoin 永续合约 JSON 对象格式的资金费率条目。
fn parse_object_funding_item(
    item: &Value,
    normalizer: &SymbolNormalizer,
    now_ms: i64,
) -> Option<HotcoinFundingItem> {
    let raw_sym = item
        .get("contractCode")
        .or_else(|| item.get("symbol"))
        .and_then(Value::as_str)?;
    let symbol = normalizer.resolve(raw_sym)?.to_string();
    let funding_rate = item
        .get("feeRate")
        .or_else(|| item.get("fundingRate"))
        .or_else(|| item.get("fundRate"))
        .or_else(|| item.get("rate"))
        .and_then(parse_decimal_val)?;
    let mark_price = item
        .get("markPrice")
        .and_then(parse_decimal_val)
        .filter(|p| *p > Decimal::ZERO);
    let index_price = item
        .get("indexPrice")
        .and_then(parse_decimal_val)
        .filter(|p| *p > Decimal::ZERO);
    let next_ts = item
        .get("nextLiquidationInterval")
        .or_else(|| item.get("nextFundingTime"))
        .or_else(|| item.get("nextSettleTime"))
        .and_then(parse_i64_val)
        .unwrap_or(now_ms + 8 * 3_600_000);
    Some(HotcoinFundingItem {
        symbol,
        funding_rate,
        mark_price,
        index_price,
        next_funding_time_ms: next_ts,
        timestamp_ms: now_ms,
    })
}

/// 启动 Hotcoin 现货（`wss.hotcoinfin.com` GZIP 流）或永续（`wss-ct.hotcoin.fit`）自动重连行情源。
pub async fn run_hotcoin_feed(
    cfg: ExchangeEndpointConfig,
    symbols: Vec<String>,
    instrument: InstrumentType,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    if symbols.is_empty() {
        return;
    }
    let url = match instrument {
        InstrumentType::Spot => cfg.spot_ws_url.clone(),
        InstrumentType::Perp => cfg.perp_ws_url.clone(),
    };

    let mut backoff_secs = 3u64;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let session_started = std::time::Instant::now();
        match connect_hotcoin_once(&url, &symbols, instrument, &store, &mut shutdown).await {
            Ok(()) => break,
            Err(err) => {
                if session_started.elapsed() >= Duration::from_secs(10) {
                    backoff_secs = 3;
                }
                let err_str = err.to_string();
                store.record_feed_error(
                    ExchangeId::Hotcoin,
                    format!("{} WS: {}", instrument, err_str),
                );
                warn!(
                    exchange = "hotcoin",
                    instrument = %instrument,
                    error = %err_str,
                    retry_secs = backoff_secs,
                    "Hotcoin 行情 WebSocket 连接中断，准备自动重连"
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown.changed() => break,
                }
                backoff_secs = (backoff_secs * 2).min(30);
            }
        }
    }
}

async fn connect_hotcoin_once(
    url: &str,
    symbols: &[String],
    instrument: InstrumentType,
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (ws_stream, _) = connect_low_latency_ws(url).await?;
    info!(
        "Connected to Hotcoin {} WebSocket ({} pairs)",
        instrument,
        symbols.len()
    );
    let (mut write, mut read) = ws_stream.split();

    for sym in symbols {
        let ex_sym = to_exchange_symbol(ExchangeId::Hotcoin, sym, instrument);
        let sub_msg = match instrument {
            InstrumentType::Spot => json!({
                "sub": format!("market.{}.trade.depth", ex_sym)
            }),
            InstrumentType::Perp => json!({
                "event": "subscribe",
                "params": {
                    "biz": "perpetual",
                    "type": "depth",
                    "contractCode": ex_sym,
                    "serialize": false
                }
            }),
        };
        write.send(Message::Text(sub_msg.to_string())).await?;
    }

    if instrument == InstrumentType::Perp {
        let fund_sub = json!({
            "event": "subscribe",
            "params": {
                "biz": "perpetual",
                "type": "fund_rates",
                "serialize": false
            }
        });
        write.send(Message::Text(fund_sub.to_string())).await?;
    }

    let seq_counter = global_ws_synthetic_seq_counter();
    let normalizer = SymbolNormalizer::new(symbols);
    let parse_ctx = HotcoinParseContext {
        normalizer: &normalizer,
        instrument,
        seq_counter,
    };
    let mut inflate_scratch = Vec::with_capacity(HOTCOIN_INFLATE_SCRATCH_INIT_BYTES);
    let mut keepalive = tokio::time::interval(Duration::from_secs(5));
    keepalive.tick().await;
    let mut last_recv_at = tokio::time::Instant::now();

    loop {
        tokio::select! {
            _ = shutdown.changed() => return Ok(()),
            _ = keepalive.tick() => {
                if last_recv_at.elapsed() >= Duration::from_secs(15) {
                    anyhow::bail!("Hotcoin {} WS read watchdog timed out after 15s silence", instrument);
                }
                let send_fut = if instrument == InstrumentType::Perp {
                    write.send(Message::Text(r#"{"event":"ping"}"#.to_string()))
                } else {
                    write.send(Message::Ping(Vec::new()))
                };
                tokio::time::timeout(Duration::from_secs(5), send_fut).await??;
            }
            msg = read.next() => {
                let Some(frame) = msg else {
                    anyhow::bail!("Hotcoin WS stream closed");
                };
                last_recv_at = tokio::time::Instant::now();
                let now_ms = Utc::now().timestamp_millis();
                let incoming = frame?;
                let raw_slice: &[u8] = match &incoming {
                    Message::Binary(b) => {
                        store.record_ws_heartbeat(ExchangeId::Hotcoin, instrument, now_ms);
                        b.as_slice()
                    }
                    Message::Text(t) => {
                        store.record_ws_heartbeat(ExchangeId::Hotcoin, instrument, now_ms);
                        t.as_bytes()
                    }
                    Message::Ping(p) => {
                        store.record_ws_heartbeat(ExchangeId::Hotcoin, instrument, now_ms);
                        write.send(Message::Pong(p.clone())).await?;
                        continue;
                    }
                    Message::Pong(_) => {
                        store.record_ws_heartbeat(ExchangeId::Hotcoin, instrument, now_ms);
                        continue;
                    }
                    Message::Close(_) => anyhow::bail!("Hotcoin WS server sent close"),
                    _ => continue,
                };

                let Some(decoded) = decode_hotcoin_ws_bytes_into(raw_slice, &mut inflate_scratch) else {
                    continue;
                };
                if let Some(pong_json) = ingest_hotcoin_decoded_frame(decoded, &parse_ctx, store) {
                    write.send(Message::Text(pong_json)).await?;
                }
            }
        }
    }
}

/// 消费单条解压后的 Hotcoin JSON 报文并写入 `MarketStore`；若需响应应用层 `pong` 则返回序列化文本。
fn ingest_hotcoin_decoded_frame(
    decoded: &str,
    parse_ctx: &HotcoinParseContext<'_>,
    store: &MarketStore,
) -> Option<String> {
    match parse_hotcoin_ws_frame_fast(decoded, parse_ctx) {
        Some(ParsedHotcoinWsFrame::Ping(pong_json)) => Some(pong_json),
        Some(ParsedHotcoinWsFrame::OrderBook(book)) => {
            store.update_book(book);
            None
        }
        Some(ParsedHotcoinWsFrame::InvalidOrderBook { symbol, reason }) => {
            store.invalidate_book(ExchangeId::Hotcoin, &symbol, parse_ctx.instrument, reason);
            None
        }
        Some(ParsedHotcoinWsFrame::Funding(items)) => {
            for item in items {
                let mark = item
                    .mark_price
                    .or_else(|| {
                        store
                            .get_book(ExchangeId::Hotcoin, &item.symbol, InstrumentType::Perp)
                            .and_then(|b| b.mid_price())
                    })
                    .unwrap_or(Decimal::ZERO);
                let idx_px = item
                    .index_price
                    .or_else(|| {
                        store
                            .get_book(ExchangeId::Hotcoin, &item.symbol, InstrumentType::Spot)
                            .and_then(|b| b.mid_price())
                    })
                    .unwrap_or(mark);
                store.update_funding(FundingRateTick {
                    exchange: ExchangeId::Hotcoin,
                    symbol: item.symbol,
                    funding_rate: item.funding_rate,
                    mark_price: mark,
                    index_price: idx_px,
                    next_funding_time_ms: item.next_funding_time_ms,
                    timestamp_ms: item.timestamp_ms,
                    source: FeedSource::LiveWs,
                });
            }
            None
        }
        Some(ParsedHotcoinWsFrame::Pong) | None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_GZIP_SPOT_DEPTH: [u8; 132] = [
        31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 69, 140, 65, 10, 195, 32, 16, 69, 239, 242, 215, 50,
        204, 88, 108, 171, 87, 9, 82, 140, 10, 9, 82, 40, 209, 174, 66, 238, 94, 165, 41, 157, 229,
        123, 255, 205, 142, 184, 192, 225, 25, 182, 146, 27, 205, 45, 62, 222, 53, 53, 106, 91, 72,
        153, 82, 126, 181, 5, 10, 173, 194, 201, 141, 207, 19, 125, 233, 104, 141, 5, 110, 199,
        188, 166, 46, 167, 9, 214, 8, 51, 25, 238, 115, 33, 109, 224, 213, 96, 108, 45, 241, 96,
        122, 40, 239, 21, 66, 45, 255, 64, 190, 146, 233, 206, 103, 32, 172, 127, 79, 174, 35, 56,
        142, 15, 105, 195, 97, 244, 162, 0, 0, 0,
    ];

    #[test]
    fn gzip_crc32_and_isize_trailer_rejects_corrupted_frames() {
        let valid = decode_hotcoin_ws_bytes(&SAMPLE_GZIP_SPOT_DEPTH)
            .expect("valid RFC 1952 GZIP frame must inflate");
        assert!(valid.contains("95100.50"));

        let mut bad_crc = SAMPLE_GZIP_SPOT_DEPTH;
        bad_crc[124] ^= 0x01;
        assert!(
            decode_hotcoin_ws_bytes(&bad_crc).is_none(),
            "corrupted GZIP CRC32 trailer must fail closed"
        );

        let mut bad_isize = SAMPLE_GZIP_SPOT_DEPTH;
        bad_isize[128] = bad_isize[128].wrapping_add(1);
        assert!(
            decode_hotcoin_ws_bytes(&bad_isize).is_none(),
            "corrupted GZIP ISIZE trailer must fail closed"
        );
    }

    #[test]
    fn global_synthetic_seq_never_resets_across_reconnects() {
        let tracked = vec!["BTC/USDT".to_string()];
        let decoded = decode_hotcoin_ws_bytes(&SAMPLE_GZIP_SPOT_DEPTH).unwrap();
        let f1 = parse_hotcoin_ws_frame(
            &decoded,
            &tracked,
            InstrumentType::Spot,
            global_ws_synthetic_seq_counter(),
        );
        let f2 = parse_hotcoin_ws_frame(
            &decoded,
            &tracked,
            InstrumentType::Spot,
            global_ws_synthetic_seq_counter(),
        );
        let (Some(ParsedHotcoinWsFrame::OrderBook(b1)), Some(ParsedHotcoinWsFrame::OrderBook(b2))) =
            (f1, f2)
        else {
            panic!("expected two parsed orderbooks");
        };
        assert!(b2.sequence > b1.sequence);
    }
}
