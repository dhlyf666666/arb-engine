//! 六大交易所私有实时账户流（Private User Data WebSocket Streams）统一协议解析、连接守护与事件总线：
//! - 显式隔离「逐笔增量成交事件（`TradeFill`，携带唯一 `trade_id`）」与「订单生命周期及累计汇总事件（`OrderUpdate`）」，
//!   根除 Hyperliquid `userFills` 分帧成交被当成累计量相减吞掉敞口、`orderUpdates` 滑点保护限价 `limitPx` 污染成交均价，
//!   以及 OKX `orders` / Bybit `order` 累计手续费在分笔推送中重复累加的缺陷；
//! - 严格故障闭合（Fail-Closed）折算非美元手续费币种：`fee_asset` 缺失时绝不按 `1:1 USD` 伪装，由上层结合交易对方向推导默认扣费币种并通过实时 `MarketStore` 折算；
//! - 全六所 `ws.next()` 外层加装统一读超时看门狗（防跨国 TCP 半开静默死锁）、Binance `PUT listenKey` 显式校验重试与失效重连，并在每次断线重连后主动发布 `StreamResyncRequired` 触发 REST 补洞。

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use reqwest::Client;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue, Message};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::catalog::{resolve_contract_multiplier, InstrumentCatalog};
use crate::config::{ExchangeEndpointConfig, FeedMode};
use crate::execution::venues::astralx::sign_astralx_user_ws_handshake;
use crate::execution::venues::hyperliquid_signer::{
    normalize_eth_address, HyperliquidEip712Signer,
};
use crate::execution::venues::okx::sign_okx_request;
use crate::execution::venues::vault::{CredentialVault, SubAccountCredential};
use crate::execution::venues::{normalize_compact_quote_symbol, resolve_fee_asset_or_default};
use crate::market::connect_low_latency_ws;
use crate::market::hotcoin::decode_hotcoin_ws_bytes;
use crate::market::store::{MarketStore, MAX_FRESH_FX_PEG_AGE_MS};
use crate::persistence::ConfigManager;
use crate::types::{split_symbol, ExchangeId, InstrumentType, Side};

type HmacSha256 = Hmac<Sha256>;

const PRIVATE_WS_SUPERVISOR_POLL_SECS: u64 = 3;
const PRIVATE_WS_PING_SECS: u64 = 12;
/// 六所私有流统一读超时看门狗阈值（秒）：若连续 `28s` 未收到任何数据帧或心跳应答，立即判定半开断连并触发重连与 REST 补洞。
pub const PRIVATE_WS_READ_TIMEOUT_SECS: u64 = 28;
const PRIVATE_WS_WRITE_TIMEOUT_SECS: u64 = 5;
const BINANCE_LISTEN_KEY_KEEPALIVE_SECS: u64 = 1_500;
const BINANCE_LISTEN_KEY_FAST_RETRY_SECS: u64 = 30;
const BINANCE_LISTEN_KEY_MAX_CONSECUTIVE_FAILURES: u32 = 3;
const BINANCE_SPOT_WS_API_URL: &str = "wss://ws-api.binance.com:443/ws-api/v3";
const BINANCE_SPOT_WS_API_TESTNET_URL: &str = "wss://ws-api.testnet.binance.vision/ws-api/v3";
const BINANCE_SPOT_AUTH_BACKOFF_SECS: u64 = 300;
const BINANCE_SPOT_AUTH_REJECTED_TAG: &str = "[SPOT_AUTH_REJECTED]";
const HUB_PRUNE_INTERVAL_MS: i64 = 30_000;
const CLOID_ALIAS_TTL_MS: i64 = 600_000;

fn from_exchange_symbol(
    _exchange: ExchangeId,
    raw_sym: &str,
    _instrument: InstrumentType,
) -> Option<String> {
    let trimmed = raw_sym.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.contains('/') {
        return Some(trimmed.to_uppercase());
    }
    let cleaned = trimmed
        .to_uppercase()
        .replace("-SWAP", "")
        .replace("_PERP", "");
    if cleaned.contains('-') || cleaned.contains('_') {
        let norm = cleaned.replace(['-', '_'], "/");
        if norm.contains('/') {
            return Some(norm);
        }
    }
    Some(normalize_compact_quote_symbol(&cleaned, "USDT"))
}

/// 订单累计汇总报文中观测到的方向、原始累计手续费与真实扣费币种元数据（供 `LiveRestExecutor` 精确识别平台币抵扣与累计手续费差额）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedOrderFeeMeta {
    pub side: Option<Side>,
    pub raw_cum_fee: Option<Decimal>,
    pub fee_asset: Option<String>,
    pub updated_at_ms: i64,
}

/// 归一化后的私有 WebSocket 实时账户/订单/逐笔成交/仓位/补洞事件。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PrivateUserStreamEvent {
    /// 订单生命周期与累计汇总推送（如 OKX `orders` `accFillSz`、Bybit `order` `cumExecQty`、撤单/拒单状态跃迁；驱动 `OrderFsm` 状态机）。
    OrderUpdate {
        account_id: String,
        exchange: ExchangeId,
        symbol: String,
        instrument: InstrumentType,
        client_order_id: String,
        exchange_order_id: String,
        venue_status: String,
        filled_qty: Decimal,
        avg_fill_price: Decimal,
        fee_usd: Decimal,
        is_terminal: bool,
        timestamp_ms: i64,
    },
    /// 逐笔增量成交推送（如 Hyperliquid `userFills`、Bybit `execution`、Binance 单笔 `TRADE`、Hotcoin/AstralX 成交流；携带唯一 `trade_id` 幂等入账）。
    TradeFill {
        account_id: String,
        exchange: ExchangeId,
        symbol: String,
        instrument: InstrumentType,
        trade_id: String,
        client_order_id: String,
        exchange_order_id: String,
        side: Option<Side>,
        fill_qty: Decimal,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cum_filled_qty: Option<Decimal>,
        fill_price: Decimal,
        fee_usd: Decimal,
        raw_fee: Decimal,
        fee_asset: Option<String>,
        is_terminal: bool,
        timestamp_ms: i64,
    },
    /// 合约持仓净数量实时变更推送（直接修正本地子账户合约头寸）。
    PositionDelta {
        account_id: String,
        exchange: ExchangeId,
        symbol: String,
        signed_qty: Decimal,
        entry_price: Decimal,
        unrealized_pnl_usd: Decimal,
        timestamp_ms: i64,
    },
    /// 现货或保证金钱包可用余额实时变更推送。
    BalanceDelta {
        account_id: String,
        exchange: ExchangeId,
        asset: String,
        wallet_free: Decimal,
        timestamp_ms: i64,
    },
    /// 私有流断线重连成功或下游广播发生 `Lagged` 时发出的结构化 REST 补洞触发事件。
    StreamResyncRequired {
        account_id: String,
        exchange: ExchangeId,
        instrument: Option<InstrumentType>,
        reason: String,
        skipped_events: u64,
        timestamp_ms: i64,
    },
}

/// 进程内多生产者私有账户实时流事件广播中心（无锁扇出至 `OrderFsmRegistry`、`LiveRestExecutor` 与 `AccountPortfolio`）。
#[derive(Clone)]
pub struct PrivateUserStreamHub {
    tx: broadcast::Sender<PrivateUserStreamEvent>,
    catalog: Arc<RwLock<Option<InstrumentCatalog>>>,
    store: Arc<RwLock<Option<MarketStore>>>,
    cloid_to_client_id: Arc<DashMap<String, (String, i64)>>,
    client_id_to_cloid: Arc<DashMap<String, (String, i64)>>,
    observed_order_fees: Arc<DashMap<(ExchangeId, String), ObservedOrderFeeMeta>>,
    last_prune_ms: Arc<AtomicI64>,
    unpriced_fee_events: Arc<AtomicU64>,
    supervisor_claimed: Arc<AtomicBool>,
}

impl Default for PrivateUserStreamHub {
    fn default() -> Self {
        Self::new(4096)
    }
}

impl PrivateUserStreamHub {
    /// 创建指定广播环形缓冲区容量的私有实时流事件中心。
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity.max(256));
        Self {
            tx,
            catalog: Arc::new(RwLock::new(None)),
            store: Arc::new(RwLock::new(None)),
            cloid_to_client_id: Arc::new(DashMap::new()),
            client_id_to_cloid: Arc::new(DashMap::new()),
            observed_order_fees: Arc::new(DashMap::new()),
            last_prune_ms: Arc::new(AtomicI64::new(0)),
            unpriced_fee_events: Arc::new(AtomicU64::new(0)),
            supervisor_claimed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// 绑定实时交易对精度与合约面值目录，确保私有 WS 成交流与持仓流换算乘数 100% 同源。
    pub fn attach_catalog(&self, catalog: InstrumentCatalog) {
        *self.catalog.write() = Some(catalog);
    }

    /// 绑定实时 `MarketStore`，用于非美元手续费币种（如 `BNB`、`OKB`、`BTC`）的实时汇率折算。
    pub fn attach_market_store(&self, store: MarketStore) {
        *self.store.write() = Some(store);
    }

    fn maybe_prune_caches(&self, now_ms: i64) {
        let prev = self.last_prune_ms.load(Ordering::Relaxed);
        if now_ms.saturating_sub(prev) < HUB_PRUNE_INTERVAL_MS {
            return;
        }
        if self
            .last_prune_ms
            .compare_exchange(prev, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            self.cloid_to_client_id
                .retain(|_, (_, ts)| now_ms.saturating_sub(*ts) <= CLOID_ALIAS_TTL_MS);
            self.client_id_to_cloid
                .retain(|_, (_, ts)| now_ms.saturating_sub(*ts) <= CLOID_ALIAS_TTL_MS);
            self.observed_order_fees
                .retain(|_, meta| now_ms.saturating_sub(meta.updated_at_ms) <= CLOID_ALIAS_TTL_MS);
        }
    }

    /// 注册 Hyperliquid `0x...` `cloid` 与原始 `client_order_id` 的双向映射，消除 WS 与 REST 双重记账。
    pub fn register_cloid_mapping(&self, client_order_id: &str, cloid_hex: &str, now_ms: i64) {
        let cid = client_order_id.trim();
        let cloid = cloid_hex.trim().to_ascii_lowercase();
        if cid.is_empty() || cloid.is_empty() {
            return;
        }
        self.cloid_to_client_id
            .insert(cloid.clone(), (cid.to_string(), now_ms));
        self.client_id_to_cloid
            .insert(cid.to_string(), (cloid, now_ms));
        self.maybe_prune_caches(now_ms);
    }

    /// 将 Hyperliquid 回推的 `0x...` `cloid` 还原为原始 `client_order_id`（未注册时原样返回）。
    pub fn resolve_client_order_id(&self, cloid_or_cid: &str) -> String {
        let trimmed = cloid_or_cid.trim();
        if trimmed.starts_with("0x") || trimmed.starts_with("0X") {
            let lower = trimmed.to_ascii_lowercase();
            if let Some(hit) = self.cloid_to_client_id.get(&lower) {
                return hit.value().0.clone();
            }
        }
        trimmed.to_string()
    }

    /// 查询原始 `client_order_id` 已绑定的 Hyperliquid `0x...` `cloid`。
    pub fn lookup_cloid(&self, client_order_id: &str) -> Option<String> {
        self.client_id_to_cloid
            .get(client_order_id.trim())
            .map(|e| e.value().0.clone())
    }

    pub(crate) fn record_observed_order_fee_meta(
        &self,
        exchange: ExchangeId,
        client_order_id: &str,
        exchange_order_id: &str,
        meta: ObservedOrderFeeMeta,
    ) {
        let resolved_cid = self.resolve_client_order_id(client_order_id);
        let clean_cid = resolved_cid.trim().replace(['-', '_'], "");
        if !clean_cid.is_empty() {
            self.observed_order_fees
                .insert((exchange, clean_cid), meta.clone());
        }
        let clean_oid = exchange_order_id.trim();
        if !clean_oid.is_empty() {
            self.observed_order_fees
                .insert((exchange, clean_oid.to_string()), meta);
        }
    }

    /// 查询订单累计报文中最近一次携带的买卖方向、原始累计手续费与真实扣费币种。
    pub fn lookup_observed_order_fee_meta(
        &self,
        exchange: ExchangeId,
        client_order_id: &str,
        exchange_order_id: &str,
    ) -> Option<ObservedOrderFeeMeta> {
        let resolved_cid = self.resolve_client_order_id(client_order_id);
        let clean_cid = resolved_cid.trim().replace(['-', '_'], "");
        if !clean_cid.is_empty() {
            if let Some(hit) = self.observed_order_fees.get(&(exchange, clean_cid)) {
                return Some(hit.value().clone());
            }
        }
        let clean_oid = exchange_order_id.trim();
        if !clean_oid.is_empty() {
            if let Some(hit) = self
                .observed_order_fees
                .get(&(exchange, clean_oid.to_string()))
            {
                return Some(hit.value().clone());
            }
        }
        None
    }

    /// 返回因缺乏实时行情或扣费币种而触发故障闭合（Fail-Closed）的非美元手续费事件累计次数。
    pub fn unpriced_fee_events_total(&self) -> u64 {
        self.unpriced_fee_events.load(Ordering::Relaxed)
    }

    pub(crate) fn try_claim_supervisor(&self) -> bool {
        self.supervisor_claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub(crate) fn release_supervisor(&self) {
        self.supervisor_claimed.store(false, Ordering::Release);
    }

    /// 向所有下游订阅者广播单条归一化私有账户事件（自动还原 Hyperliquid `cloid` 映射）。
    pub fn publish(&self, mut event: PrivateUserStreamEvent) {
        match event {
            PrivateUserStreamEvent::OrderUpdate {
                exchange: ExchangeId::Hyperliquid,
                ref mut client_order_id,
                ..
            }
            | PrivateUserStreamEvent::TradeFill {
                exchange: ExchangeId::Hyperliquid,
                ref mut client_order_id,
                ..
            } => {
                *client_order_id = self.resolve_client_order_id(client_order_id);
            }
            _ => {}
        }
        let _ = self.tx.send(event);
    }

    /// 订阅私有实时流增量事件。
    pub fn subscribe(&self) -> broadcast::Receiver<PrivateUserStreamEvent> {
        self.tx.subscribe()
    }

    /// 解析单帧交易所私有 WebSocket JSON 文本并将产生的全部增量事件广播至订阅者。
    pub fn ingest_raw_ws_frame(
        &self,
        exchange: ExchangeId,
        account_id: &str,
        raw_json: &str,
    ) -> usize {
        self.ingest_raw_ws_frame_with_network(exchange, account_id, raw_json, None)
    }

    /// 显式指定网络环境（`is_mainnet`）解析单帧交易所私有 WebSocket JSON 文本并广播增量事件（隔离主网/测试网 Hyperliquid `spotMeta` 索引缓存）。
    pub fn ingest_raw_ws_frame_with_network(
        &self,
        exchange: ExchangeId,
        account_id: &str,
        raw_json: &str,
        is_mainnet: Option<bool>,
    ) -> usize {
        let cat_opt = self.catalog.read().clone();
        let store_opt = self.store.read().clone();
        let now_ms = Utc::now().timestamp_millis();
        let events = parse_private_ws_message_internal(
            exchange,
            account_id,
            raw_json,
            cat_opt.as_ref(),
            store_opt.as_ref(),
            Some(&self.unpriced_fee_events),
            Some(self),
            is_mainnet,
            now_ms,
        );
        self.maybe_prune_caches(now_ms);
        let count = events.len();
        for ev in events {
            self.publish(ev);
        }
        count
    }
}

fn dec_field(v: &Value, key: &str) -> Decimal {
    let Some(val) = v.get(key) else {
        return Decimal::ZERO;
    };
    parse_value_decimal(val).unwrap_or(Decimal::ZERO)
}

fn opt_dec_field(v: &Value, keys: &[&str]) -> Option<Decimal> {
    for &k in keys {
        if let Some(val) = v.get(k) {
            if let Some(d) = parse_value_decimal(val) {
                return Some(d);
            }
        }
    }
    None
}

fn first_positive_dec_field(v: &Value, keys: &[&str]) -> Option<Decimal> {
    for &k in keys {
        if let Some(val) = v.get(k) {
            if let Some(d) = parse_value_decimal(val).filter(|&d| d > Decimal::ZERO) {
                return Some(d);
            }
        }
    }
    None
}

fn parse_value_decimal(val: &Value) -> Option<Decimal> {
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Decimal::from_str(trimmed).ok()
            }
        }
        Value::Number(n) => Decimal::from_str(&n.to_string()).ok(),
        _ => None,
    }
}

/// 兼容字符串与整数/无符号整数的通用 ID 反序列化助手（消除 Hotcoin / Binance 数字单号被 `.as_str()` 丢弃的缺陷）。
fn id_field_any(v: &Value, keys: &[&str]) -> String {
    for &k in keys {
        let Some(val) = v.get(k) else {
            continue;
        };
        match val {
            Value::String(s) => {
                let t = s.trim();
                if !t.is_empty() {
                    return t.to_string();
                }
            }
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    return i.to_string();
                }
                if let Some(u) = n.as_u64() {
                    return u.to_string();
                }
            }
            _ => {}
        }
    }
    String::new()
}

fn ts_field_any(v: &Value, keys: &[&str], fallback_ms: i64) -> i64 {
    for &k in keys {
        let Some(val) = v.get(k) else {
            continue;
        };
        let parsed = match val {
            Value::Number(n) => n.as_i64().or_else(|| n.as_u64().map(|u| u as i64)),
            Value::String(s) => s.trim().parse::<i64>().ok(),
            _ => None,
        };
        if let Some(ts) = parsed.filter(|&t| t > 0) {
            // 秒级时间戳自动归一化为毫秒级时间戳
            return if ts < 100_000_000_000 { ts * 1_000 } else { ts };
        }
    }
    fallback_ms
}

fn parse_side_any(v: &Value, keys: &[&str]) -> Option<Side> {
    for &k in keys {
        let Some(val) = v.get(k) else {
            continue;
        };
        match val {
            Value::String(s) => {
                let lower = s.trim().to_ascii_lowercase();
                if matches!(
                    lower.as_str(),
                    "buy" | "b" | "bid" | "open_long" | "close_short" | "buy_open" | "buy_close"
                ) || lower.starts_with("buy-")
                    || lower.starts_with("buy_")
                {
                    return Some(Side::Buy);
                }
                if matches!(
                    lower.as_str(),
                    "sell" | "s" | "a" | "ask" | "open_short" | "close_long" | "sell_open" | "sell_close"
                ) || lower.starts_with("sell-")
                    || lower.starts_with("sell_")
                {
                    return Some(Side::Sell);
                }
            }
            Value::Number(n) => match n.as_i64() {
                Some(1) => return Some(Side::Buy),
                Some(2) => return Some(Side::Sell),
                _ => {}
            },
            _ => {}
        }
    }
    None
}

fn deterministic_trade_id_fallback(parts: &[&str]) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for part in parts {
        for &b in part.as_bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        h ^= b'|' as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("syn-{h:016x}")
}

fn is_terminal_venue_status(status_upper: &str) -> bool {
    matches!(
        status_upper,
        "FILLED"
            | "CANCELED"
            | "CANCELLED"
            | "PARTIALLYFILLEDCANCELED"
            | "PARTIALLY_FILLED_CANCELED"
            | "MMP_CANCELED"
            | "REJECTED"
            | "EXPIRED"
            | "EXPIRED_IN_MATCH"
            | "DEACTIVATED"
            | "CLOSED"
    )
}

fn lookup_store_asset_usd_price(
    store: &MarketStore,
    asset_up: &str,
    now_ms: i64,
) -> Option<Decimal> {
    if let Some(px) = store
        .estimate_usd_price_at(asset_up, now_ms)
        .filter(|&p| p > Decimal::ZERO)
    {
        return Some(px);
    }
    let usdc_pair = format!("{asset_up}/USDC");
    let usdc_fx = store.try_usdc_to_usdt_rate_at(now_ms)?;
    for inst in [InstrumentType::Spot, InstrumentType::Perp] {
        for ex in ExchangeId::ALL {
            let Some(book) = store.get_book(ex, &usdc_pair, inst) else {
                continue;
            };
            if book.timestamp_ms <= now_ms
                && now_ms.saturating_sub(book.timestamp_ms) > MAX_FRESH_FX_PEG_AGE_MS
            {
                continue;
            }
            if let Some(mid) = book.mid_price().filter(|&p| p > Decimal::ZERO) {
                return Some((mid * usdc_fx).normalize());
            }
        }
    }
    None
}

/// 严格故障闭合（Fail-Closed）将任意币种手续费折算为 USD：
/// - `fee_asset` 为 `None` 或空串且 `raw_fee != 0` 时，**严格返回 `None`**（严禁按 `1:1 USD` 返回 `Some(clean_fee)` 导致最高 95,000 倍手续费漏记！）；
/// - 稳定币或同交易对基础币（带有效成交价）直接精确换算；
/// - 第三方抵扣币（如 `BNB`、`OKB`）通过 `MarketStore`（`{ASSET}/USDT` 或 `{ASSET}/USDC`）实时折算；
/// - 若存在非零非美元手续费但行情未水合，返回 `None` 触发上层计数告警。
pub fn try_normalize_commission_to_usd(
    raw_fee: Decimal,
    fee_asset: Option<&str>,
    symbol: &str,
    fill_price: Decimal,
    store: Option<&MarketStore>,
    now_ms: i64,
) -> Option<Decimal> {
    let clean_fee = raw_fee.abs();
    if clean_fee <= Decimal::ZERO {
        return Some(Decimal::ZERO);
    }
    let asset_raw = fee_asset.map(str::trim).filter(|s| !s.is_empty())?;
    let asset_up = asset_raw.to_ascii_uppercase();
    if matches!(
        asset_up.as_str(),
        "USDT" | "FDUSD" | "BUSD" | "USD" | "USDE" | "DAI" | "USDH"
    ) {
        return Some(clean_fee);
    }
    if asset_up == "USDC" {
        let rate = match store {
            Some(st) => st.try_usdc_to_usdt_rate_at(now_ms)?,
            None => Decimal::ONE,
        };
        return Some((clean_fee * rate).normalize());
    }
    if let Some((base, quote)) = split_symbol(symbol) {
        if base.eq_ignore_ascii_case(&asset_up) && fill_price > Decimal::ZERO {
            let quote_up = quote.to_ascii_uppercase();
            if matches!(
                quote_up.as_str(),
                "USDT" | "FDUSD" | "BUSD" | "USD" | "USDE" | "DAI" | "USDH"
            ) {
                return Some((clean_fee * fill_price).normalize());
            }
            if quote_up == "USDC" {
                let rate = match store {
                    Some(s) => s.try_usdc_to_usdt_rate_at(now_ms)?,
                    None => Decimal::ONE,
                };
                return Some((clean_fee * fill_price * rate).normalize());
            }
            if let Some(q_usd) =
                store.and_then(|s| lookup_store_asset_usd_price(s, &quote_up, now_ms))
            {
                return Some((clean_fee * fill_price * q_usd).normalize());
            }
        }
    }
    store
        .and_then(|s| lookup_store_asset_usd_price(s, &asset_up, now_ms))
        .map(|px| (clean_fee * px).normalize())
}

struct FeeConvertContext<'a> {
    store: Option<&'a MarketStore>,
    unpriced_counter: Option<&'a AtomicU64>,
    hub: Option<&'a PrivateUserStreamHub>,
    now_ms: i64,
}

impl<'a> FeeConvertContext<'a> {
    fn resolve_fee_usd(
        &self,
        raw_fee: Decimal,
        fee_asset: Option<&str>,
        symbol: &str,
        fill_price: Decimal,
    ) -> Decimal {
        match try_normalize_commission_to_usd(
            raw_fee,
            fee_asset,
            symbol,
            fill_price,
            self.store,
            self.now_ms,
        ) {
            Some(usd) => usd,
            None => {
                if let Some(counter) = self.unpriced_counter {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                warn!(
                    fee_asset = ?fee_asset,
                    raw_fee = %raw_fee,
                    symbol = symbol,
                    "Private WS received unpriced or asset-less fee without live MarketStore quote (Fail-Closed flagged)"
                );
                Decimal::ZERO
            }
        }
    }

    fn record_order_meta(
        &self,
        exchange: ExchangeId,
        client_order_id: &str,
        exchange_order_id: &str,
        side: Option<Side>,
        raw_cum_fee: Option<Decimal>,
        fee_asset: Option<String>,
    ) {
        if let Some(hub) = self.hub {
            hub.record_observed_order_fee_meta(
                exchange,
                client_order_id,
                exchange_order_id,
                ObservedOrderFeeMeta {
                    side,
                    raw_cum_fee,
                    fee_asset,
                    updated_at_ms: self.now_ms,
                },
            );
        }
    }
}

/// 将任意一家受支持交易所的私有 WebSocket JSON 帧无损解析为统一的 `PrivateUserStreamEvent` 列表。
pub fn parse_private_ws_message(
    exchange: ExchangeId,
    account_id: &str,
    raw_json: &str,
) -> Vec<PrivateUserStreamEvent> {
    parse_private_ws_message_with_catalog(exchange, account_id, raw_json, None)
}

/// 结合可选 `InstrumentCatalog` 解析私有 WebSocket JSON 帧。
pub fn parse_private_ws_message_with_catalog(
    exchange: ExchangeId,
    account_id: &str,
    raw_json: &str,
    catalog: Option<&InstrumentCatalog>,
) -> Vec<PrivateUserStreamEvent> {
    parse_private_ws_message_with_context(exchange, account_id, raw_json, catalog, None, None)
}

/// 结合 `InstrumentCatalog`、`MarketStore` 实时汇率与未定价费用计数器解析私有 WebSocket JSON 帧。
pub fn parse_private_ws_message_with_context(
    exchange: ExchangeId,
    account_id: &str,
    raw_json: &str,
    catalog: Option<&InstrumentCatalog>,
    store: Option<&MarketStore>,
    unpriced_counter: Option<&AtomicU64>,
) -> Vec<PrivateUserStreamEvent> {
    parse_private_ws_message_internal(
        exchange,
        account_id,
        raw_json,
        catalog,
        store,
        unpriced_counter,
        None,
        None,
        Utc::now().timestamp_millis(),
    )
}

#[allow(clippy::too_many_arguments)]
fn parse_private_ws_message_internal(
    exchange: ExchangeId,
    account_id: &str,
    raw_json: &str,
    catalog: Option<&InstrumentCatalog>,
    store: Option<&MarketStore>,
    unpriced_counter: Option<&AtomicU64>,
    hub: Option<&PrivateUserStreamHub>,
    is_mainnet: Option<bool>,
    now_ms: i64,
) -> Vec<PrivateUserStreamEvent> {
    let Ok(val) = serde_json::from_str::<Value>(raw_json) else {
        return Vec::new();
    };
    let fee_ctx = FeeConvertContext {
        store,
        unpriced_counter,
        hub,
        now_ms,
    };
    match exchange {
        ExchangeId::Binance => parse_binance_user_ws(account_id, &val, &fee_ctx),
        ExchangeId::Okx => parse_okx_user_ws(account_id, &val, catalog, &fee_ctx),
        ExchangeId::Bybit => parse_bybit_user_ws(account_id, &val, &fee_ctx),
        ExchangeId::Hyperliquid => {
            parse_hyperliquid_user_ws(account_id, &val, &fee_ctx, is_mainnet)
        }
        ExchangeId::Hotcoin => parse_hotcoin_user_ws(account_id, &val, catalog, &fee_ctx),
        ExchangeId::Astralx => parse_astralx_user_ws(account_id, &val, catalog, &fee_ctx),
    }
}

fn parse_binance_user_ws(
    account_id: &str,
    v: &Value,
    fee_ctx: &FeeConvertContext<'_>,
) -> Vec<PrivateUserStreamEvent> {
    // Binance Spot WS-API v3 将用户流事件包裹在 `{"subscriptionId": N, "event": {"e": ...}}` 信封内，先解包兼容合约直推格式
    let v = v
        .get("event")
        .filter(|ev| ev.is_object() && ev.get("e").is_some())
        .unwrap_or(v);
    let mut out = Vec::new();
    let now_ms = fee_ctx.now_ms;
    let evt_type = v["e"].as_str().unwrap_or_default();
    match evt_type {
        "executionReport" => {
            let raw_sym = v["s"].as_str().unwrap_or_default();
            let symbol = from_exchange_symbol(ExchangeId::Binance, raw_sym, InstrumentType::Spot)
                .unwrap_or_else(|| raw_sym.to_string());
            let status_up = v["X"].as_str().unwrap_or_default().to_uppercase();
            let is_term = is_terminal_venue_status(&status_up);
            let cum_filled = dec_field(v, "z");
            let cum_quote = dec_field(v, "Z");
            let last_qty = dec_field(v, "l");
            let last_px = dec_field(v, "L");
            let avg_px = if cum_filled > Decimal::ZERO && cum_quote > Decimal::ZERO {
                (cum_quote / cum_filled).normalize()
            } else {
                last_px
            };
            let orig_cl_id = v["C"].as_str().unwrap_or_default();
            let cl_id = if !orig_cl_id.is_empty() {
                orig_cl_id
            } else {
                v["c"].as_str().unwrap_or_default()
            };
            let ord_id = id_field_any(v, &["i"]);
            let side_opt = parse_side_any(v, &["S"]);
            let raw_fee = dec_field(v, "n").abs();
            let fee_asset = match v.get("N").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) {
                Some(explicit) => Some(explicit.to_ascii_uppercase()),
                None => side_opt.and_then(|sd| {
                    resolve_fee_asset_or_default(
                        None,
                        ExchangeId::Binance,
                        InstrumentType::Spot,
                        sd,
                        &symbol,
                    )
                }),
            };
            let ts_ms = ts_field_any(v, &["E", "T"], now_ms);
            let trade_id = id_field_any(v, &["t"]);
            let is_incremental_trade =
                last_qty > Decimal::ZERO && !trade_id.is_empty() && trade_id != "-1" && trade_id != "0";
            if is_incremental_trade {
                let px = if last_px > Decimal::ZERO { last_px } else { avg_px };
                let fee_usd = fee_ctx.resolve_fee_usd(raw_fee, fee_asset.as_deref(), &symbol, px);
                let cum_filled_qty =
                    (cum_filled >= last_qty && cum_filled > Decimal::ZERO).then_some(cum_filled);
                out.push(PrivateUserStreamEvent::TradeFill {
                    account_id: account_id.to_string(),
                    exchange: ExchangeId::Binance,
                    symbol,
                    instrument: InstrumentType::Spot,
                    trade_id,
                    client_order_id: cl_id.to_string(),
                    exchange_order_id: ord_id,
                    side: side_opt,
                    fill_qty: last_qty,
                    cum_filled_qty,
                    fill_price: px,
                    fee_usd,
                    raw_fee,
                    fee_asset,
                    is_terminal: is_term,
                    timestamp_ms: ts_ms,
                });
            } else {
                let fee_usd =
                    fee_ctx.resolve_fee_usd(raw_fee, fee_asset.as_deref(), &symbol, avg_px);
                let raw_fee_opt = v.get("n").map(|_| raw_fee);
                fee_ctx.record_order_meta(
                    ExchangeId::Binance,
                    cl_id,
                    &ord_id,
                    side_opt,
                    raw_fee_opt,
                    fee_asset,
                );
                out.push(PrivateUserStreamEvent::OrderUpdate {
                    account_id: account_id.to_string(),
                    exchange: ExchangeId::Binance,
                    symbol,
                    instrument: InstrumentType::Spot,
                    client_order_id: cl_id.to_string(),
                    exchange_order_id: ord_id,
                    venue_status: status_up,
                    filled_qty: cum_filled,
                    avg_fill_price: avg_px,
                    fee_usd,
                    is_terminal: is_term,
                    timestamp_ms: ts_ms,
                });
            }
        }
        "ORDER_TRADE_UPDATE" => {
            let o = &v["o"];
            let raw_sym = o["s"].as_str().unwrap_or_default();
            let symbol = from_exchange_symbol(ExchangeId::Binance, raw_sym, InstrumentType::Perp)
                .unwrap_or_else(|| raw_sym.to_string());
            let status_up = o["X"].as_str().unwrap_or_default().to_uppercase();
            let is_term = is_terminal_venue_status(&status_up);
            let ap = dec_field(o, "ap");
            let last_px = dec_field(o, "L");
            let last_qty = dec_field(o, "l");
            let avg_px = if ap > Decimal::ZERO { ap } else { last_px };
            let cl_id = o["c"].as_str().unwrap_or_default();
            let ord_id = id_field_any(o, &["i"]);
            let side_opt = parse_side_any(o, &["S"]);
            let raw_fee = dec_field(o, "n").abs();
            let fee_asset = match o.get("N").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) {
                Some(explicit) => Some(explicit.to_ascii_uppercase()),
                None => side_opt.and_then(|sd| {
                    resolve_fee_asset_or_default(
                        None,
                        ExchangeId::Binance,
                        InstrumentType::Perp,
                        sd,
                        &symbol,
                    )
                }),
            };
            let ts_ms = ts_field_any(v, &["E", "T"], now_ms);
            let trade_id = id_field_any(o, &["t"]);
            let is_incremental_trade =
                last_qty > Decimal::ZERO && !trade_id.is_empty() && trade_id != "-1" && trade_id != "0";
            if is_incremental_trade {
                let px = if last_px > Decimal::ZERO { last_px } else { avg_px };
                let fee_usd = fee_ctx.resolve_fee_usd(raw_fee, fee_asset.as_deref(), &symbol, px);
                let cum_filled = dec_field(o, "z");
                let cum_filled_qty =
                    (cum_filled >= last_qty && cum_filled > Decimal::ZERO).then_some(cum_filled);
                out.push(PrivateUserStreamEvent::TradeFill {
                    account_id: account_id.to_string(),
                    exchange: ExchangeId::Binance,
                    symbol,
                    instrument: InstrumentType::Perp,
                    trade_id,
                    client_order_id: cl_id.to_string(),
                    exchange_order_id: ord_id,
                    side: side_opt,
                    fill_qty: last_qty,
                    cum_filled_qty,
                    fill_price: px,
                    fee_usd,
                    raw_fee,
                    fee_asset,
                    is_terminal: is_term,
                    timestamp_ms: ts_ms,
                });
            } else {
                let fee_usd =
                    fee_ctx.resolve_fee_usd(raw_fee, fee_asset.as_deref(), &symbol, avg_px);
                let raw_fee_opt = o.get("n").map(|_| raw_fee);
                fee_ctx.record_order_meta(
                    ExchangeId::Binance,
                    cl_id,
                    &ord_id,
                    side_opt,
                    raw_fee_opt,
                    fee_asset,
                );
                out.push(PrivateUserStreamEvent::OrderUpdate {
                    account_id: account_id.to_string(),
                    exchange: ExchangeId::Binance,
                    symbol,
                    instrument: InstrumentType::Perp,
                    client_order_id: cl_id.to_string(),
                    exchange_order_id: ord_id,
                    venue_status: status_up,
                    filled_qty: dec_field(o, "z"),
                    avg_fill_price: avg_px,
                    fee_usd,
                    is_terminal: is_term,
                    timestamp_ms: ts_ms,
                });
            }
        }
        "outboundAccountPosition" => {
            let ts = ts_field_any(v, &["E"], now_ms);
            if let Some(arr) = v["B"].as_array() {
                for b in arr {
                    let asset = b["a"].as_str().unwrap_or_default().to_uppercase();
                    if !asset.is_empty() {
                        out.push(PrivateUserStreamEvent::BalanceDelta {
                            account_id: account_id.to_string(),
                            exchange: ExchangeId::Binance,
                            asset,
                            wallet_free: dec_field(b, "f"),
                            timestamp_ms: ts,
                        });
                    }
                }
            }
        }
        "ACCOUNT_UPDATE" => parse_binance_futures_account_update(account_id, v, now_ms, &mut out),
        _ => {}
    }
    out
}

fn parse_binance_futures_account_update(
    account_id: &str,
    v: &Value,
    now_ms: i64,
    out: &mut Vec<PrivateUserStreamEvent>,
) {
    let ts = ts_field_any(v, &["E"], now_ms);
    if let Some(arr) = v["a"]["B"].as_array() {
        for b in arr {
            let asset = b["a"].as_str().unwrap_or_default().to_uppercase();
            if !asset.is_empty() {
                out.push(PrivateUserStreamEvent::BalanceDelta {
                    account_id: account_id.to_string(),
                    exchange: ExchangeId::Binance,
                    asset,
                    wallet_free: dec_field(b, "cw"),
                    timestamp_ms: ts,
                });
            }
        }
    }
    if let Some(pos_arr) = v["a"]["P"].as_array() {
        for p in pos_arr {
            let raw_sym = p["s"].as_str().unwrap_or_default();
            let symbol = from_exchange_symbol(ExchangeId::Binance, raw_sym, InstrumentType::Perp)
                .unwrap_or_else(|| raw_sym.to_string());
            out.push(PrivateUserStreamEvent::PositionDelta {
                account_id: account_id.to_string(),
                exchange: ExchangeId::Binance,
                symbol,
                signed_qty: dec_field(p, "pa"),
                entry_price: dec_field(p, "ep"),
                unrealized_pnl_usd: dec_field(p, "up"),
                timestamp_ms: ts,
            });
        }
    }
}

fn parse_okx_user_ws(
    account_id: &str,
    v: &Value,
    catalog: Option<&InstrumentCatalog>,
    fee_ctx: &FeeConvertContext<'_>,
) -> Vec<PrivateUserStreamEvent> {
    let mut out = Vec::new();
    let now_ms = fee_ctx.now_ms;
    let channel = v["arg"]["channel"].as_str().unwrap_or_default();
    let Some(data) = v["data"].as_array() else {
        return out;
    };
    match channel {
        "orders" => {
            for row in data {
                let inst_type = row["instType"].as_str().unwrap_or("SPOT");
                let raw_sym = row["instId"].as_str().unwrap_or_default();
                let instrument = if inst_type.eq_ignore_ascii_case("SWAP")
                    || raw_sym.to_ascii_uppercase().ends_with("-SWAP")
                {
                    InstrumentType::Perp
                } else {
                    InstrumentType::Spot
                };
                let symbol = from_exchange_symbol(ExchangeId::Okx, raw_sym, instrument)
                    .unwrap_or_else(|| raw_sym.replace("-SWAP", "").replace('-', "/"));
                let mult =
                    resolve_contract_multiplier(catalog, ExchangeId::Okx, &symbol, instrument);
                let filled_qty = (dec_field(row, "accFillSz") * mult).normalize();
                let avg_px = dec_field(row, "avgPx");
                let side_opt = parse_side_any(row, &["side"]);
                let raw_cum_fee_opt = opt_dec_field(row, &["accFillFee", "fee"]).map(|d| d.abs());
                let raw_cum_fee = raw_cum_fee_opt.unwrap_or(Decimal::ZERO);
                let explicit_ccy = row
                    .get("feeCcy")
                    .or_else(|| row.get("fillFeeCcy"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let fee_asset = match explicit_ccy {
                    Some(c) => Some(c.to_ascii_uppercase()),
                    None => side_opt.and_then(|sd| {
                        resolve_fee_asset_or_default(None, ExchangeId::Okx, instrument, sd, &symbol)
                    }),
                };
                let fee_usd =
                    fee_ctx.resolve_fee_usd(raw_cum_fee, fee_asset.as_deref(), &symbol, avg_px);
                let cl_id = id_field_any(row, &["clOrdId"]);
                let ord_id = id_field_any(row, &["ordId"]);
                fee_ctx.record_order_meta(
                    ExchangeId::Okx,
                    &cl_id,
                    &ord_id,
                    side_opt,
                    raw_cum_fee_opt,
                    fee_asset,
                );
                let state_up = row["state"].as_str().unwrap_or_default().to_uppercase();
                let is_term = matches!(state_up.as_str(), "FILLED" | "CANCELED" | "MMP_CANCELED");
                out.push(PrivateUserStreamEvent::OrderUpdate {
                    account_id: account_id.to_string(),
                    exchange: ExchangeId::Okx,
                    symbol,
                    instrument,
                    client_order_id: cl_id,
                    exchange_order_id: ord_id,
                    venue_status: state_up,
                    filled_qty,
                    avg_fill_price: avg_px,
                    fee_usd,
                    is_terminal: is_term,
                    timestamp_ms: ts_field_any(row, &["uTime", "cTime"], now_ms),
                });
            }
        }
        "positions" => {
            for row in data {
                let raw_sym = row["instId"].as_str().unwrap_or_default();
                let symbol = from_exchange_symbol(ExchangeId::Okx, raw_sym, InstrumentType::Perp)
                    .unwrap_or_else(|| raw_sym.replace("-SWAP", "").replace('-', "/"));
                let mult = resolve_contract_multiplier(
                    catalog,
                    ExchangeId::Okx,
                    &symbol,
                    InstrumentType::Perp,
                );
                let pos_base = (dec_field(row, "pos") * mult).normalize();
                let pos_side = row["posSide"].as_str().unwrap_or("net");
                let signed_qty =
                    if pos_side.eq_ignore_ascii_case("short") && pos_base > Decimal::ZERO {
                        -pos_base
                    } else {
                        pos_base
                    };
                out.push(PrivateUserStreamEvent::PositionDelta {
                    account_id: account_id.to_string(),
                    exchange: ExchangeId::Okx,
                    symbol,
                    signed_qty,
                    entry_price: dec_field(row, "avgPx"),
                    unrealized_pnl_usd: dec_field(row, "upl"),
                    timestamp_ms: now_ms,
                });
            }
        }
        "account" => {
            for row in data {
                if let Some(details) = row["details"].as_array() {
                    for d in details {
                        let ccy = d["ccy"].as_str().unwrap_or_default().to_uppercase();
                        if !ccy.is_empty() {
                            out.push(PrivateUserStreamEvent::BalanceDelta {
                                account_id: account_id.to_string(),
                                exchange: ExchangeId::Okx,
                                asset: ccy,
                                wallet_free: dec_field(d, "availBal")
                                    .max(dec_field(d, "availEq")),
                                timestamp_ms: now_ms,
                            });
                        }
                    }
                }
            }
        }
        _ => {}
    }
    out
}

fn extract_bybit_ws_fee_and_asset(
    row: &Value,
    fee_key: &str,
    instrument: InstrumentType,
    side_opt: Option<Side>,
    symbol: &str,
) -> (Option<Decimal>, Option<String>) {
    if let Some(detail_obj) = row.get("cumFeeDetail").and_then(Value::as_object) {
        if detail_obj.len() == 1 {
            if let Some((ccy, val)) = detail_obj.iter().next() {
                let clean = ccy.trim().to_ascii_uppercase();
                if !clean.is_empty() {
                    if let Some(amt) = parse_value_decimal(val) {
                        return (Some(amt.abs()), Some(clean));
                    }
                }
            }
        }
    }
    let raw_fee_opt = opt_dec_field(row, &[fee_key]).map(|d| d.abs());
    let explicit_ccy = row
        .get("feeCurrency")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let fee_asset = match explicit_ccy {
        Some(c) => Some(c.to_ascii_uppercase()),
        None => side_opt.and_then(|sd| {
            resolve_fee_asset_or_default(None, ExchangeId::Bybit, instrument, sd, symbol)
        }),
    };
    (raw_fee_opt, fee_asset)
}

fn parse_bybit_user_ws(
    account_id: &str,
    v: &Value,
    fee_ctx: &FeeConvertContext<'_>,
) -> Vec<PrivateUserStreamEvent> {
    let mut out = Vec::new();
    let now_ms = fee_ctx.now_ms;
    let topic = v["topic"].as_str().unwrap_or_default();
    let Some(data) = v["data"].as_array() else {
        return out;
    };
    if topic.starts_with("order") {
        for row in data {
            let cat = row["category"].as_str().unwrap_or("spot");
            let instrument = if cat.eq_ignore_ascii_case("linear") {
                InstrumentType::Perp
            } else {
                InstrumentType::Spot
            };
            let raw_sym = row["symbol"].as_str().unwrap_or_default();
            let symbol = from_exchange_symbol(ExchangeId::Bybit, raw_sym, instrument)
                .unwrap_or_else(|| raw_sym.to_string());
            let status_up = row["orderStatus"]
                .as_str()
                .unwrap_or_default()
                .to_uppercase();
            let avg_px = dec_field(row, "avgPrice");
            let side_opt = parse_side_any(row, &["side"]);
            let (raw_cum_fee_opt, fee_asset) = extract_bybit_ws_fee_and_asset(
                row,
                "cumExecFee",
                instrument,
                side_opt,
                &symbol,
            );
            let fee_usd = fee_ctx.resolve_fee_usd(
                raw_cum_fee_opt.unwrap_or(Decimal::ZERO),
                fee_asset.as_deref(),
                &symbol,
                avg_px,
            );
            let cl_id = id_field_any(row, &["orderLinkId"]);
            let ord_id = id_field_any(row, &["orderId"]);
            fee_ctx.record_order_meta(
                ExchangeId::Bybit,
                &cl_id,
                &ord_id,
                side_opt,
                raw_cum_fee_opt,
                fee_asset,
            );
            out.push(PrivateUserStreamEvent::OrderUpdate {
                account_id: account_id.to_string(),
                exchange: ExchangeId::Bybit,
                symbol,
                instrument,
                client_order_id: cl_id,
                exchange_order_id: ord_id,
                venue_status: status_up.clone(),
                filled_qty: dec_field(row, "cumExecQty"),
                avg_fill_price: avg_px,
                fee_usd,
                is_terminal: is_terminal_venue_status(&status_up),
                timestamp_ms: ts_field_any(row, &["updatedTime", "createdTime"], now_ms),
            });
        }
    } else if topic.starts_with("execution") {
        parse_bybit_execution_topic(account_id, data, fee_ctx, &mut out);
    } else if topic.starts_with("position") {
        for row in data {
            let raw_sym = row["symbol"].as_str().unwrap_or_default();
            let symbol = from_exchange_symbol(ExchangeId::Bybit, raw_sym, InstrumentType::Perp)
                .unwrap_or_else(|| raw_sym.to_string());
            let sz = dec_field(row, "size");
            let side = row["side"].as_str().unwrap_or_default();
            let signed_qty = if side.eq_ignore_ascii_case("Sell") { -sz } else { sz };
            out.push(PrivateUserStreamEvent::PositionDelta {
                account_id: account_id.to_string(),
                exchange: ExchangeId::Bybit,
                symbol,
                signed_qty,
                entry_price: dec_field(row, "entryPrice"),
                unrealized_pnl_usd: dec_field(row, "unrealisedPnl"),
                timestamp_ms: now_ms,
            });
        }
    } else if topic.starts_with("wallet") {
        for row in data {
            if let Some(coins) = row["coin"].as_array() {
                for c in coins {
                    let asset = c["coin"].as_str().unwrap_or_default().to_uppercase();
                    if !asset.is_empty() {
                        out.push(PrivateUserStreamEvent::BalanceDelta {
                            account_id: account_id.to_string(),
                            exchange: ExchangeId::Bybit,
                            asset,
                            wallet_free: dec_field(c, "walletBalance"),
                            timestamp_ms: now_ms,
                        });
                    }
                }
            }
        }
    }
    out
}

fn parse_bybit_execution_topic(
    account_id: &str,
    data: &[Value],
    fee_ctx: &FeeConvertContext<'_>,
    out: &mut Vec<PrivateUserStreamEvent>,
) {
    for row in data {
        let exec_type = row["execType"].as_str().unwrap_or("Trade");
        if !exec_type.eq_ignore_ascii_case("Trade") {
            continue;
        }
        let cat = row["category"].as_str().unwrap_or("spot");
        let instrument = if cat.eq_ignore_ascii_case("linear") {
            InstrumentType::Perp
        } else {
            InstrumentType::Spot
        };
        let raw_sym = row["symbol"].as_str().unwrap_or_default();
        let symbol = from_exchange_symbol(ExchangeId::Bybit, raw_sym, instrument)
            .unwrap_or_else(|| raw_sym.to_string());
        let exec_qty = dec_field(row, "execQty");
        let exec_px = dec_field(row, "execPrice");
        if exec_qty <= Decimal::ZERO || exec_px <= Decimal::ZERO {
            continue;
        }
        let side_opt = parse_side_any(row, &["side"]);
        let (raw_fee_opt, fee_asset) =
            extract_bybit_ws_fee_and_asset(row, "execFee", instrument, side_opt, &symbol);
        let raw_fee = raw_fee_opt.unwrap_or(Decimal::ZERO);
        let fee_usd = fee_ctx.resolve_fee_usd(raw_fee, fee_asset.as_deref(), &symbol, exec_px);
        let order_qty = dec_field(row, "orderQty");
        let has_leaves = row.get("leavesQty").is_some();
        let leaves_qty = dec_field(row, "leavesQty");
        let is_full = has_leaves && order_qty > Decimal::ZERO && leaves_qty.is_zero();
        let norm_exec_qty = exec_qty.normalize();
        let cum_filled_qty = opt_dec_field(row, &["cumExecQty"])
            .map(|q| q.normalize())
            .filter(|&q| q >= norm_exec_qty)
            .or_else(|| {
                (has_leaves && order_qty > Decimal::ZERO && order_qty >= leaves_qty)
                    .then(|| (order_qty - leaves_qty).normalize())
                    .filter(|&q| q >= norm_exec_qty)
            });
        let ord_id = id_field_any(row, &["orderId"]);
        let cl_id = id_field_any(row, &["orderLinkId"]);
        let ts_ms = ts_field_any(row, &["execTime"], fee_ctx.now_ms);
        let raw_tid = id_field_any(row, &["execId", "tradeId"]);
        let trade_id = if !raw_tid.is_empty() {
            raw_tid
        } else {
            deterministic_trade_id_fallback(&[
                "bybit",
                &ord_id,
                &cl_id,
                &symbol,
                &ts_ms.to_string(),
                &exec_px.to_string(),
                &exec_qty.to_string(),
            ])
        };
        out.push(PrivateUserStreamEvent::TradeFill {
            account_id: account_id.to_string(),
            exchange: ExchangeId::Bybit,
            symbol,
            instrument,
            trade_id,
            client_order_id: cl_id,
            exchange_order_id: ord_id,
            side: side_opt,
            fill_qty: norm_exec_qty,
            cum_filled_qty,
            fill_price: exec_px,
            fee_usd,
            raw_fee,
            fee_asset,
            is_terminal: is_full,
            timestamp_ms: ts_ms,
        });
    }
}

fn parse_hyperliquid_user_ws(
    account_id: &str,
    v: &Value,
    fee_ctx: &FeeConvertContext<'_>,
    is_mainnet: Option<bool>,
) -> Vec<PrivateUserStreamEvent> {
    let mut out = Vec::new();
    let now_ms = fee_ctx.now_ms;
    let channel = v["channel"].as_str().unwrap_or_default();
    if channel == "orderUpdates" {
        if let Some(arr) = v["data"].as_array() {
            for item in arr {
                let ord = &item["order"];
                let coin = ord["coin"].as_str().unwrap_or_default();
                let (symbol, instrument) = normalize_hl_ws_coin(coin, is_mainnet);
                let orig_sz = dec_field(ord, "origSz");
                let rem_sz = dec_field(ord, "sz");
                let status_up = item["status"].as_str().unwrap_or_default().to_uppercase();
                // 必须在 `orig_sz - rem_sz` 之前检查拒单/无成交撤单状态，严防 `sz=0` 的拒单被算作 100% 满额成交！
                let filled = compute_hl_order_filled_qty(&status_up, orig_sz, rem_sz);
                let is_term = !matches!(status_up.as_str(), "OPEN" | "RESTING" | "TRIGGERED" | "");
                // 严禁把 `orderUpdates` 携带的 50bps 滑点保护限价 `limitPx` 当作真实成交均价！
                // Hyperliquid 真实成交均价与手续费严格由 `userFills` 逐笔增量通道或 `/info` `userFillsByTime` 提供。
                out.push(PrivateUserStreamEvent::OrderUpdate {
                    account_id: account_id.to_string(),
                    exchange: ExchangeId::Hyperliquid,
                    symbol,
                    instrument,
                    client_order_id: id_field_any(ord, &["cloid"]),
                    exchange_order_id: id_field_any(ord, &["oid"]),
                    venue_status: status_up,
                    filled_qty: filled,
                    avg_fill_price: Decimal::ZERO,
                    fee_usd: Decimal::ZERO,
                    is_terminal: is_term,
                    timestamp_ms: ts_field_any(item, &["statusTimestamp"], now_ms),
                });
            }
        }
    } else if channel == "userFills" {
        parse_hyperliquid_user_fills_ws(account_id, &v["data"], fee_ctx, is_mainnet, &mut out);
    }
    out
}

fn compute_hl_order_filled_qty(status_up: &str, orig_sz: Decimal, rem_sz: Decimal) -> Decimal {
    if status_up.contains("REJECT") {
        return Decimal::ZERO;
    }
    if status_up == "FILLED" {
        return orig_sz.max(Decimal::ZERO);
    }
    if status_up.contains("CANCEL") {
        if rem_sz > Decimal::ZERO && orig_sz > rem_sz {
            return (orig_sz - rem_sz).normalize();
        }
        return Decimal::ZERO;
    }
    if orig_sz > rem_sz {
        (orig_sz - rem_sz).normalize()
    } else {
        Decimal::ZERO
    }
}

/// 将 Hyperliquid 私有 WS 币种标识归一化为标准 `(BASE/QUOTE, InstrumentType)`：
/// 凡以 `@` 开头的 `@<spot_index>` 一律判定为 `InstrumentType::Spot` 并优先通过 `spotMeta` 索引缓存解析为真实 `BASE/QUOTE`，同时将包装现货代币归一化为全局标准代码。
fn normalize_hl_ws_coin(coin: &str, is_mainnet: Option<bool>) -> (String, InstrumentType) {
    let trimmed = coin.trim();
    if let Some((b, q)) = split_symbol(trimmed) {
        let b_canon = crate::execution::venues::hyperliquid::canonical_hl_spot_token(b);
        let q_canon = crate::execution::venues::hyperliquid::canonical_hl_spot_token(q);
        (format!("{b_canon}/{q_canon}"), InstrumentType::Spot)
    } else if let Some(idx_str) = trimmed.strip_prefix('@') {
        if let Ok(spot_idx) = idx_str.trim().parse::<u32>() {
            if let Some(sym) =
                crate::execution::venues::hyperliquid::lookup_cached_hyperliquid_spot_symbol_by_index(
                    is_mainnet, spot_idx,
                )
            {
                return (sym, InstrumentType::Spot);
            }
        }
        (format!("{}/USDC", trimmed.to_uppercase()), InstrumentType::Spot)
    } else {
        (format!("{}/USDT", trimmed.to_uppercase()), InstrumentType::Perp)
    }
}

fn parse_hyperliquid_user_fills_ws(
    account_id: &str,
    data: &Value,
    fee_ctx: &FeeConvertContext<'_>,
    is_mainnet: Option<bool>,
    out: &mut Vec<PrivateUserStreamEvent>,
) {
    if data.get("isSnapshot").and_then(Value::as_bool) == Some(true) {
        return;
    }
    let fills_opt = data
        .get("fills")
        .and_then(Value::as_array)
        .or_else(|| data.as_array());
    let Some(fills) = fills_opt else {
        return;
    };
    for (idx, f) in fills.iter().enumerate() {
        let sz = dec_field(f, "sz");
        let px = dec_field(f, "px");
        if sz <= Decimal::ZERO || px <= Decimal::ZERO {
            continue;
        }
        let oid = id_field_any(f, &["oid"]);
        let cloid = id_field_any(f, &["cloid"]);
        let (symbol, instrument) =
            normalize_hl_ws_coin(f["coin"].as_str().unwrap_or_default(), is_mainnet);
        let side_opt = parse_side_any(f, &["side", "dir"]);
        let raw_fee = dec_field(f, "fee").abs();
        let explicit_tok = f
            .get("feeToken")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let fee_asset = match explicit_tok {
            Some(tok) => Some(crate::execution::venues::hyperliquid::canonical_hl_spot_token(tok)),
            None => side_opt.and_then(|sd| {
                resolve_fee_asset_or_default(None, ExchangeId::Hyperliquid, instrument, sd, &symbol)
            }),
        };
        let fee_usd = fee_ctx.resolve_fee_usd(raw_fee, fee_asset.as_deref(), &symbol, px);
        let ts = ts_field_any(f, &["time"], fee_ctx.now_ms);
        let raw_tid = id_field_any(f, &["tid", "hash"]);
        let trade_id = if !raw_tid.is_empty() {
            raw_tid
        } else {
            deterministic_trade_id_fallback(&[
                "hl",
                &oid,
                &cloid,
                &symbol,
                &ts.to_string(),
                &px.to_string(),
                &sz.to_string(),
                &idx.to_string(),
            ])
        };
        out.push(PrivateUserStreamEvent::TradeFill {
            account_id: account_id.to_string(),
            exchange: ExchangeId::Hyperliquid,
            symbol,
            instrument,
            trade_id,
            client_order_id: cloid,
            exchange_order_id: oid,
            side: side_opt,
            fill_qty: sz.normalize(),
            cum_filled_qty: None,
            fill_price: px,
            fee_usd,
            raw_fee,
            fee_asset,
            is_terminal: false,
            timestamp_ms: ts,
        });
    }
}

fn extract_payload_objects(v: &Value) -> Vec<&Value> {
    for key in ["data", "tick", "result"] {
        if let Some(child) = v.get(key) {
            if let Some(arr) = child.as_array() {
                return arr.iter().filter(|x| x.is_object()).collect();
            }
            if child.is_object() {
                for nested_key in ["list", "orders", "trades", "matchResults", "entrutsCur"] {
                    if let Some(arr) = child.get(nested_key).and_then(Value::as_array) {
                        return arr.iter().filter(|x| x.is_object()).collect();
                    }
                }
                return vec![child];
            }
        }
    }
    if let Some(arr) = v.as_array() {
        return arr.iter().filter(|x| x.is_object()).collect();
    }
    if v.is_object() {
        vec![v]
    } else {
        Vec::new()
    }
}

fn map_hotcoin_status(
    obj: &Value,
    instrument: InstrumentType,
) -> crate::execution::venues::HotcoinParsedOrderStatus {
    crate::execution::venues::parse_hotcoin_order_status(obj, instrument)
}

/// 解析 Hotcoin 现货与永续合约私有订单/成交流（完整兼容 `data`/`tick` 数组与对象、数字/字符串单号及小数、现货/永续异构整数状态码）。
fn parse_hotcoin_user_ws(
    account_id: &str,
    v: &Value,
    catalog: Option<&InstrumentCatalog>,
    fee_ctx: &FeeConvertContext<'_>,
) -> Vec<PrivateUserStreamEvent> {
    let mut out = Vec::new();
    if v.get("ping").is_some() || v.get("pong").is_some() {
        return out;
    }
    if let Some(ev) = v.get("event").and_then(Value::as_str) {
        if matches!(
            ev.to_ascii_lowercase().as_str(),
            "ping" | "pong" | "signin" | "subscribe" | "sub"
        ) {
            return out;
        }
    }
    let ch_lower = v
        .get("ch")
        .or_else(|| v.get("channel"))
        .or_else(|| v.get("topic"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase();
    let biz_lower = v
        .get("biz")
        .or_else(|| v.get("params").and_then(|p| p.get("biz")))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase();
    let msg_type_lower = v
        .get("type")
        .or_else(|| v.get("params").and_then(|p| p.get("type")))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase();
    let envelope_is_perp = biz_lower == "perpetual"
        || ch_lower.contains("perpetual")
        || ch_lower.contains("contract")
        || ch_lower.contains("swap");
    let envelope_is_trade = matches!(msg_type_lower.as_str(), "trade" | "match" | "fill" | "fills")
        || ch_lower.contains("trade")
        || ch_lower.contains("match")
        || ch_lower.contains("execution");

    for obj in extract_payload_objects(v) {
        let cl_id = id_field_any(
            obj,
            &["clientOrderId", "clientOid", "client_oid", "client_order_id"],
        );
        let ord_id = id_field_any(obj, &["orderId", "id", "order_id", "entrustId"]);
        let trade_id = id_field_any(obj, &["tradeId", "matchId", "dealId", "execId"]);
        if cl_id.is_empty() && ord_id.is_empty() && trade_id.is_empty() {
            continue;
        }
        let raw_sym = obj
            .get("contractCode")
            .or_else(|| obj.get("symbol"))
            .or_else(|| v.get("contractCode"))
            .or_else(|| v.get("symbol"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        if raw_sym.trim().is_empty() {
            continue;
        }
        let side_str_hint = obj
            .get("side")
            .or_else(|| obj.get("types"))
            .or_else(|| obj.get("type"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_ascii_lowercase();
        let is_perp = envelope_is_perp
            || obj.get("contractCode").is_some()
            || raw_sym.to_ascii_uppercase().ends_with("_PERP")
            || side_str_hint.starts_with("open_")
            || side_str_hint.starts_with("close_")
            || obj
                .get("instrument")
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case("perp"));
        let instrument = if is_perp {
            InstrumentType::Perp
        } else {
            InstrumentType::Spot
        };
        let symbol = from_exchange_symbol(ExchangeId::Hotcoin, raw_sym, instrument)
            .unwrap_or_else(|| raw_sym.to_uppercase());
        let mult = resolve_contract_multiplier(catalog, ExchangeId::Hotcoin, &symbol, instrument);
        let side_opt = parse_side_any(obj, &["side", "types", "type"]);
        let ts_ms = ts_field_any(
            obj,
            &["ts", "time", "mtime", "updatedTime", "createdAt", "ctime"],
            ts_field_any(v, &["ts", "time"], fee_ctx.now_ms),
        );
        let raw_fee_opt = opt_dec_field(obj, &["fees", "fee", "commission"]).map(|d| d.abs());
        let raw_fee = raw_fee_opt.unwrap_or(Decimal::ZERO);
        let explicit_ccy = obj
            .get("feeCurrency")
            .or_else(|| obj.get("feeAsset"))
            .or_else(|| obj.get("commissionAsset"))
            .or_else(|| obj.get("feeCoin"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let fee_asset = match explicit_ccy {
            Some(c) => Some(c.to_ascii_uppercase()),
            None => side_opt.and_then(|sd| {
                resolve_fee_asset_or_default(None, ExchangeId::Hotcoin, instrument, sd, &symbol)
            }),
        };

        // 严格隔离逐笔增量字段与订单累计/总委托量字段：
        // - 订单状态帧（`!envelope_is_trade || obj.get("status").is_some()`）仅当显式携带 `lastFilledQty` 等增量数量字段时才产出 `TradeFill`，绝不读取累计 `filledAmount`、总委托 `amount` 或挂单限价 `price`；
        // - 纯成交通道帧（`envelope_is_trade && status.is_none() && filledAmount.is_none()`）才读取成交帧自身的 `dealAmount / qty / amount / count`。
        let explicit_incremental_qty = first_positive_dec_field(
            obj,
            &["lastFilledQty", "lastQty", "matchQty", "tradeQty", "fillQty"],
        );
        let pure_trade_channel = envelope_is_trade
            && obj.get("status").is_none()
            && obj.get("filledAmount").is_none();
        let is_trade_frame = if pure_trade_channel {
            !trade_id.is_empty()
                || explicit_incremental_qty.is_some()
                || obj.get("dealAmount").is_some()
                || obj.get("qty").is_some()
        } else {
            !trade_id.is_empty() && explicit_incremental_qty.is_some()
        };
        if is_trade_frame {
            let raw_qty = if let Some(inc_q) = explicit_incremental_qty {
                inc_q.abs()
            } else if pure_trade_channel {
                first_positive_dec_field(obj, &["dealAmount", "qty", "amount", "count"])
                    .unwrap_or(Decimal::ZERO)
                    .abs()
            } else {
                Decimal::ZERO
            };
            let fill_qty = (raw_qty * mult).normalize();
            let fill_px = if pure_trade_channel {
                first_positive_dec_field(
                    obj,
                    &[
                        "lastFilledPrice",
                        "dealPrice",
                        "matchPrice",
                        "fillPrice",
                        "filledPrice",
                        "lastPrice",
                        "price",
                    ],
                )
            } else {
                first_positive_dec_field(
                    obj,
                    &[
                        "lastFilledPrice",
                        "lastPrice",
                        "matchPrice",
                        "fillPrice",
                        "dealPrice",
                        "filledPrice",
                    ],
                )
            }
            .unwrap_or(Decimal::ZERO);
            if fill_qty <= Decimal::ZERO || fill_px <= Decimal::ZERO {
                continue;
            }
            let mapped_st = map_hotcoin_status(obj, instrument);
            let is_term =
                (obj.get("status").is_some() || obj.get("state").is_some()) && mapped_st.is_terminal;
            let eff_tid = if !trade_id.is_empty() {
                trade_id
            } else {
                deterministic_trade_id_fallback(&[
                    "hotcoin",
                    &ord_id,
                    &cl_id,
                    &symbol,
                    &ts_ms.to_string(),
                    &fill_px.to_string(),
                    &fill_qty.to_string(),
                ])
            };
            let fee_usd =
                fee_ctx.resolve_fee_usd(raw_fee, fee_asset.as_deref(), &symbol, fill_px);
            out.push(PrivateUserStreamEvent::TradeFill {
                account_id: account_id.to_string(),
                exchange: ExchangeId::Hotcoin,
                symbol,
                instrument,
                trade_id: eff_tid,
                client_order_id: cl_id,
                exchange_order_id: ord_id,
                side: side_opt,
                fill_qty,
                cum_filled_qty: None,
                fill_price: fill_px,
                fee_usd,
                raw_fee,
                fee_asset,
                is_terminal: is_term,
                timestamp_ms: ts_ms,
            });
        } else {
            let parsed_st = map_hotcoin_status(obj, instrument);
            let raw_filled = crate::execution::venues::extract_order_filled_qty_with_remaining_fallback(
                obj,
                &[
                    "filledAmount",
                    "dealAmount",
                    "executedQty",
                    "executeQty",
                    "filled_qty",
                    "cumExecQty",
                ],
                &["count", "amount", "tradeAmount", "origQty"],
                &["leftCount", "remainAmount", "leavesQty"],
                parsed_st.is_explicit_filled,
                parsed_st.is_non_fill_terminal_or_canceling,
            );
            let filled_qty = (raw_filled * mult).normalize();
            // 严禁将挂单限价 `"price"` / `"tradePrice"` 冒充订单真实成交均价 `avg_fill_price`！
            let avg_px =
                first_positive_dec_field(obj, &["filledPrice", "avgPrice", "dealPrice"])
                    .unwrap_or(Decimal::ZERO);
            let fee_usd =
                fee_ctx.resolve_fee_usd(raw_fee, fee_asset.as_deref(), &symbol, avg_px);
            fee_ctx.record_order_meta(
                ExchangeId::Hotcoin,
                &cl_id,
                &ord_id,
                side_opt,
                raw_fee_opt,
                fee_asset,
            );
            out.push(PrivateUserStreamEvent::OrderUpdate {
                account_id: account_id.to_string(),
                exchange: ExchangeId::Hotcoin,
                symbol,
                instrument,
                client_order_id: cl_id,
                exchange_order_id: ord_id,
                venue_status: parsed_st.canonical_status,
                filled_qty,
                avg_fill_price: avg_px,
                fee_usd,
                is_terminal: parsed_st.is_terminal,
                timestamp_ms: ts_ms,
            });
        }
    }
    out
}

fn parse_astralx_user_ws(
    account_id: &str,
    v: &Value,
    catalog: Option<&InstrumentCatalog>,
    fee_ctx: &FeeConvertContext<'_>,
) -> Vec<PrivateUserStreamEvent> {
    let mut out = Vec::new();
    for obj in extract_payload_objects(v) {
        let cl_id = id_field_any(
            obj,
            &["clientOrderId", "client_order_id", "clientOid", "origClientOrderId"],
        );
        let ord_id = id_field_any(obj, &["orderId", "order_id", "id"]);
        let trade_id = id_field_any(obj, &["tradeId", "execId", "matchId"]);
        if cl_id.is_empty() && ord_id.is_empty() && trade_id.is_empty() {
            continue;
        }
        let raw_sym = obj
            .get("symbol")
            .or_else(|| obj.get("contractCode"))
            .or_else(|| obj.get("contractName"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        if raw_sym.trim().is_empty() {
            continue;
        }
        let is_perp = obj.get("contractCode").is_some()
            || obj.get("contractName").is_some()
            || obj.get("executeQty").is_some()
            || raw_sym.to_ascii_uppercase().ends_with("_PERP")
            || obj
                .get("instrument")
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case("perp"));
        let instrument = if is_perp {
            InstrumentType::Perp
        } else {
            InstrumentType::Spot
        };
        let symbol = from_exchange_symbol(ExchangeId::Astralx, raw_sym, instrument)
            .unwrap_or_else(|| raw_sym.to_uppercase());
        let mult = resolve_contract_multiplier(catalog, ExchangeId::Astralx, &symbol, instrument);
        let side_opt = parse_side_any(obj, &["side", "S"]);
        let ts_ms = ts_field_any(obj, &["updatedTime", "time", "E", "ts"], fee_ctx.now_ms);
        let raw_fee_opt = opt_dec_field(obj, &["fee", "commission", "fees"]).map(|d| d.abs());
        let raw_fee = raw_fee_opt.unwrap_or(Decimal::ZERO);
        let explicit_ccy = obj
            .get("feeAsset")
            .or_else(|| obj.get("feeCurrency"))
            .or_else(|| obj.get("commissionAsset"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let fee_asset = match explicit_ccy {
            Some(c) => Some(c.to_ascii_uppercase()),
            None => side_opt.and_then(|sd| {
                resolve_fee_asset_or_default(None, ExchangeId::Astralx, instrument, sd, &symbol)
            }),
        };

        if !trade_id.is_empty() && obj.get("status").is_none() {
            let raw_qty =
                first_positive_dec_field(obj, &["qty", "quantity", "execQty", "lastQty"])
                    .unwrap_or_default();
            let fill_qty = (raw_qty.abs() * mult).normalize();
            let fill_px =
                first_positive_dec_field(obj, &["price", "execPrice", "avgPrice"])
                    .unwrap_or_default();
            if fill_qty <= Decimal::ZERO || fill_px <= Decimal::ZERO {
                continue;
            }
            let fee_usd =
                fee_ctx.resolve_fee_usd(raw_fee, fee_asset.as_deref(), &symbol, fill_px);
            out.push(PrivateUserStreamEvent::TradeFill {
                account_id: account_id.to_string(),
                exchange: ExchangeId::Astralx,
                symbol,
                instrument,
                trade_id,
                client_order_id: cl_id,
                exchange_order_id: ord_id,
                side: side_opt,
                fill_qty,
                cum_filled_qty: None,
                fill_price: fill_px,
                fee_usd,
                raw_fee,
                fee_asset,
                is_terminal: false,
                timestamp_ms: ts_ms,
            });
        } else {
            let raw_filled = dec_field(obj, "executedQty")
                .max(dec_field(obj, "executeQty"))
                .max(dec_field(obj, "filled_qty"));
            let filled_qty = (raw_filled * mult).normalize();
            // 严禁将挂单限价 `"price"` 冒充订单真实成交均价 `avg_fill_price`！
            let avg_px =
                first_positive_dec_field(obj, &["avgPrice", "filledPrice", "dealPrice"])
                    .unwrap_or(Decimal::ZERO);
            let fee_usd =
                fee_ctx.resolve_fee_usd(raw_fee, fee_asset.as_deref(), &symbol, avg_px);
            fee_ctx.record_order_meta(
                ExchangeId::Astralx,
                &cl_id,
                &ord_id,
                side_opt,
                raw_fee_opt,
                fee_asset,
            );
            let status_up = obj["status"].as_str().unwrap_or("NEW").to_uppercase();
            out.push(PrivateUserStreamEvent::OrderUpdate {
                account_id: account_id.to_string(),
                exchange: ExchangeId::Astralx,
                symbol,
                instrument,
                client_order_id: cl_id,
                exchange_order_id: ord_id,
                venue_status: status_up.clone(),
                filled_qty,
                avg_fill_price: avg_px,
                fee_usd,
                is_terminal: is_terminal_venue_status(&status_up),
                timestamp_ms: ts_ms,
            });
        }
    }
    out
}

/// 六所私有实时账户 WebSocket 连接守护上下文。
#[derive(Clone)]
pub struct PrivateWsStreamContext {
    pub config_mgr: ConfigManager,
    pub vault: CredentialVault,
    pub store: MarketStore,
    pub hub: PrivateUserStreamHub,
    pub http: Client,
}

type ActivePrivateWsWorkerMap =
    HashMap<(ExchangeId, String), (String, watch::Sender<bool>, Vec<JoinHandle<()>>)>;

/// 启动六大交易所已配置主账户与全部子账户的鉴权私有账户 WebSocket 守护协程，实时灌入 `PrivateUserStreamHub`。
pub fn spawn_private_ws_streams(
    ctx: PrivateWsStreamContext,
    mut shutdown: watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    ctx.hub.attach_market_store(ctx.store.clone());
    if !ctx.hub.try_claim_supervisor() {
        return Vec::new();
    }
    let handle = tokio::spawn(async move {
        let mut active: ActivePrivateWsWorkerMap = HashMap::new();
        let mut ticker =
            tokio::time::interval(Duration::from_secs(PRIVATE_WS_SUPERVISOR_POLL_SECS));
        loop {
            reconcile_private_ws_workers(&ctx, &mut active);
            tokio::select! {
                _ = shutdown.changed() => break,
                _ = ticker.tick() => {}
            }
        }
        for (_, (_, stop_tx, tasks)) in active.drain() {
            let _ = stop_tx.send(true);
            for t in tasks {
                t.abort();
            }
        }
        ctx.hub.release_supervisor();
    });
    vec![handle]
}

fn reconcile_private_ws_workers(
    ctx: &PrivateWsStreamContext,
    active: &mut ActivePrivateWsWorkerMap,
) {
    let sys_cfg = ctx.config_mgr.get();
    let mut desired: HashMap<(ExchangeId, String), (SubAccountCredential, ExchangeEndpointConfig)> =
        HashMap::new();
    if sys_cfg.feed_mode != FeedMode::Simulated {
        for ex in ExchangeId::ALL {
            let ep = venue_endpoint_cfg(&sys_cfg, ex);
            if !ep.enabled {
                continue;
            }
            for cred in ctx.vault.all_configured_accounts_for(ex) {
                desired.insert((ex, cred.account_id.clone()), (cred, ep.clone()));
            }
        }
    }
    active.retain(|key, (fp, stop_tx, tasks)| {
        let keep = desired
            .get(key)
            .is_some_and(|(c, _)| &credential_fp(c) == fp);
        if !keep {
            let _ = stop_tx.send(true);
            for t in tasks.drain(..) {
                t.abort();
            }
        }
        keep
    });
    for (key, (cred, ep)) in desired {
        if active.contains_key(&key) {
            continue;
        }
        let fp = credential_fp(&cred);
        let (stop_tx, stop_rx) = watch::channel(false);
        let tasks = spawn_account_private_streams(ctx, cred, ep, stop_rx);
        active.insert(key, (fp, stop_tx, tasks));
    }
}

fn venue_endpoint_cfg(
    cfg: &crate::config::SystemConfig,
    ex: ExchangeId,
) -> &ExchangeEndpointConfig {
    match ex {
        ExchangeId::Binance => &cfg.exchanges.binance,
        ExchangeId::Okx => &cfg.exchanges.okx,
        ExchangeId::Bybit => &cfg.exchanges.bybit,
        ExchangeId::Astralx => &cfg.exchanges.astralx,
        ExchangeId::Hotcoin => &cfg.exchanges.hotcoin,
        ExchangeId::Hyperliquid => &cfg.exchanges.hyperliquid,
    }
}

fn credential_fp(c: &SubAccountCredential) -> String {
    format!(
        "{}:{}:{}:{}",
        c.is_testnet, c.api_key, c.api_secret, c.passphrase
    )
}

fn spawn_account_private_streams(
    ctx: &PrivateWsStreamContext,
    cred: SubAccountCredential,
    ep: ExchangeEndpointConfig,
    stop_rx: watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    match cred.exchange {
        ExchangeId::Binance => vec![
            tokio::spawn(run_binance_private_loop(
                ctx.http.clone(),
                ctx.hub.clone(),
                cred.clone(),
                ep.clone(),
                InstrumentType::Spot,
                stop_rx.clone(),
            )),
            tokio::spawn(run_binance_private_loop(
                ctx.http.clone(),
                ctx.hub.clone(),
                cred,
                ep,
                InstrumentType::Perp,
                stop_rx,
            )),
        ],
        ExchangeId::Okx => vec![tokio::spawn(run_okx_private_loop(
            ctx.hub.clone(),
            cred,
            ep,
            stop_rx,
        ))],
        ExchangeId::Bybit => vec![tokio::spawn(run_bybit_private_loop(
            ctx.hub.clone(),
            cred,
            ep,
            stop_rx,
        ))],
        ExchangeId::Hyperliquid => vec![tokio::spawn(run_hyperliquid_private_loop(
            ctx.http.clone(),
            ctx.hub.clone(),
            cred,
            ep,
            stop_rx,
        ))],
        ExchangeId::Astralx => vec![tokio::spawn(run_astralx_private_loop(
            ctx.hub.clone(),
            cred,
            ep,
            stop_rx,
        ))],
        ExchangeId::Hotcoin => vec![
            tokio::spawn(run_hotcoin_private_loop(
                ctx.hub.clone(),
                cred.clone(),
                ep.clone(),
                InstrumentType::Spot,
                stop_rx.clone(),
            )),
            tokio::spawn(run_hotcoin_private_loop(
                ctx.hub.clone(),
                cred,
                ep,
                InstrumentType::Perp,
                stop_rx,
            )),
        ],
    }
}

fn publish_reconnect_resync(
    hub: &PrivateUserStreamHub,
    exchange: ExchangeId,
    account_id: &str,
    instrument: Option<InstrumentType>,
    reconnect_epoch: u64,
) {
    if reconnect_epoch == 0 {
        return;
    }
    hub.publish(PrivateUserStreamEvent::StreamResyncRequired {
        account_id: account_id.to_string(),
        exchange,
        instrument,
        reason: format!("private_ws_reconnected_epoch_{reconnect_epoch}"),
        skipped_events: 0,
        timestamp_ms: Utc::now().timestamp_millis(),
    });
}

async fn send_ws_frame_with_timeout<S>(ws: &mut S, msg: Message, venue: &str) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    tokio::time::timeout(Duration::from_secs(PRIVATE_WS_WRITE_TIMEOUT_SECS), ws.send(msg))
        .await
        .map_err(|_| anyhow!("{venue} private WS send timed out after {PRIVATE_WS_WRITE_TIMEOUT_SECS}s"))??;
    Ok(())
}

async fn recv_ws_frame_with_watchdog<S>(
    ws: &mut S,
    read_timeout: Duration,
    venue: &str,
) -> Result<Message>
where
    S: futures_util::Stream<
            Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>,
        > + Unpin,
{
    let maybe_msg = tokio::time::timeout(read_timeout, ws.next())
        .await
        .map_err(|_| {
            anyhow!(
                "{} private WS read watchdog timed out after {}s silence",
                venue,
                read_timeout.as_secs()
            )
        })?;
    let msg = maybe_msg.with_context(|| format!("{venue} private WS closed by peer"))??;
    Ok(msg)
}

#[derive(Debug, PartialEq, Eq)]
enum ListenKeyKeepaliveOutcome {
    Renewed,
    ExpiredOrInvalid(String),
    TransientError(String),
}

/// 显式执行并核验 Binance `PUT listenKey` 续期（最多重试 2 次）：
/// - 返回 `-1125` 或 4xx 失效错误码时立即触发 `ExpiredOrInvalid` 重新申请 `listenKey` 并重连；
/// - 瞬态网络超时记录告警并进入快速重试，彻底根除 `let _ =` 吞错静默断流。
async fn keepalive_binance_listen_key(
    http: &Client,
    put_url: &str,
    api_key: &str,
) -> ListenKeyKeepaliveOutcome {
    let mut last_err = String::new();
    for attempt in 0..2u8 {
        match http
            .put(put_url)
            .header("X-MBX-APIKEY", api_key.trim())
            .send()
            .await
        {
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if status.is_success() {
                    if let Ok(v) = serde_json::from_str::<Value>(&body) {
                        if let Some(code) = v.get("code").and_then(Value::as_i64) {
                            if code < 0 {
                                return ListenKeyKeepaliveOutcome::ExpiredOrInvalid(format!(
                                    "code={code} body={body}"
                                ));
                            }
                        }
                    }
                    return ListenKeyKeepaliveOutcome::Renewed;
                }
                let code_opt = serde_json::from_str::<Value>(&body)
                    .ok()
                    .and_then(|v| v.get("code").and_then(Value::as_i64));
                if code_opt == Some(-1125)
                    || matches!(status.as_u16(), 400 | 401 | 403 | 404 | 410)
                {
                    return ListenKeyKeepaliveOutcome::ExpiredOrInvalid(format!(
                        "HTTP {} {}",
                        status.as_u16(),
                        body
                    ));
                }
                last_err = format!("HTTP {} {}", status.as_u16(), body);
            }
            Err(err) => {
                last_err = err.without_url().to_string();
            }
        }
        if attempt == 0 {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    ListenKeyKeepaliveOutcome::TransientError(last_err)
}

async fn run_binance_private_loop(
    http: Client,
    hub: PrivateUserStreamHub,
    cred: SubAccountCredential,
    ep: ExchangeEndpointConfig,
    inst: InstrumentType,
    mut stop: watch::Receiver<bool>,
) {
    if cred.api_key.trim().is_empty()
        || (inst == InstrumentType::Spot && cred.api_secret.trim().is_empty())
    {
        return;
    }
    let mut backoff = 2u64;
    let mut reconnect_epoch = 0u64;
    let mut spot_auth_warned = false;
    loop {
        if *stop.borrow() {
            break;
        }
        let started = tokio::time::Instant::now();
        let res = match inst {
            InstrumentType::Spot => {
                run_binance_spot_ws_api_session(
                    &hub,
                    &cred,
                    &ep,
                    reconnect_epoch,
                    Duration::from_secs(PRIVATE_WS_READ_TIMEOUT_SECS),
                    &mut stop,
                )
                .await
            }
            InstrumentType::Perp => {
                run_binance_listen_key_session(
                    &http,
                    &hub,
                    &cred,
                    &ep,
                    inst,
                    reconnect_epoch,
                    Duration::from_secs(PRIVATE_WS_READ_TIMEOUT_SECS),
                    &mut stop,
                )
                .await
            }
        };
        match res {
            Ok(()) => break,
            Err(err) => {
                let err_str = err.to_string();
                if inst == InstrumentType::Spot && err_str.contains(BINANCE_SPOT_AUTH_REJECTED_TAG) {
                    if !spot_auth_warned {
                        spot_auth_warned = true;
                        warn!(
                            account = %cred.account_id,
                            ?inst,
                            error = %err_str,
                            backoff_secs = BINANCE_SPOT_AUTH_BACKOFF_SECS,
                            "Binance Spot WS-API userDataStream auth rejected; backing off to prevent log flood"
                        );
                    } else {
                        debug!(
                            account = %cred.account_id,
                            ?inst,
                            error = %err_str,
                            "Binance Spot WS-API userDataStream auth still rejected"
                        );
                    }
                    if wait_or_stop(&mut stop, BINANCE_SPOT_AUTH_BACKOFF_SECS).await {
                        break;
                    }
                    continue;
                }
                spot_auth_warned = false;
                warn!(account = %cred.account_id, ?inst, error = %err_str, "Binance private WS disconnected");
                reconnect_epoch = reconnect_epoch.saturating_add(1);
                if started.elapsed() >= Duration::from_secs(30) {
                    backoff = 2;
                }
                if wait_or_stop(&mut stop, backoff).await {
                    break;
                }
                backoff = (backoff * 2).min(30);
            }
        }
    }
}

fn resolve_binance_spot_ws_api_url(ep: &ExchangeEndpointConfig, is_testnet: bool) -> String {
    let raw_ws = ep.spot_ws_url.trim_end_matches('/');
    let is_local = raw_ws.contains("127.0.0.1") || raw_ws.contains("localhost");
    if is_local {
        raw_ws.to_string()
    } else if is_testnet {
        BINANCE_SPOT_WS_API_TESTNET_URL.to_string()
    } else {
        BINANCE_SPOT_WS_API_URL.to_string()
    }
}

/// 通过 Binance Spot WebSocket API v3（`userDataStream.subscribe.signature`）建立 HMAC 签名私有流会话。
async fn run_binance_spot_ws_api_session(
    hub: &PrivateUserStreamHub,
    cred: &SubAccountCredential,
    ep: &ExchangeEndpointConfig,
    reconnect_epoch: u64,
    read_timeout: Duration,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let ws_url = resolve_binance_spot_ws_api_url(ep, cred.is_testnet);
    let (mut ws, _) = connect_low_latency_ws(ws_url.as_str()).await?;

    let api_key = cred.api_key.trim();
    let api_secret = cred.api_secret.trim();
    let ts_ms = Utc::now().timestamp_millis() + cred.clock_offset_ms;
    let recv_window_ms: i64 = 5_000;
    let query = format!(
        "apiKey={}&recvWindow={}&timestamp={}",
        api_key, recv_window_ms, ts_ms
    );
    let signature = crate::execution::live::sign_binance_query(api_secret, &query);
    let req_id = format!("uds-{}", Uuid::new_v4().simple());
    let sub_req = json!({
        "id": req_id,
        "method": "userDataStream.subscribe.signature",
        "params": {
            "apiKey": api_key,
            "recvWindow": recv_window_ms,
            "timestamp": ts_ms,
            "signature": signature,
        }
    });
    send_ws_frame_with_timeout(&mut ws, Message::Text(sub_req.to_string()), "BinanceSpot")
        .await?;

    let sub_deadline = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(sub_deadline);
    let sub_id = loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                return Ok(());
            }
            _ = &mut sub_deadline => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                anyhow::bail!("Binance Spot WS-API userDataStream.subscribe.signature timed out");
            }
            incoming = ws.next() => {
                let msg = incoming.context("Binance Spot WS-API closed during subscribe")??;
                match msg {
                    Message::Text(txt) => {
                        let resp: Value = serde_json::from_str(&txt)
                            .context("Invalid JSON reply to Binance Spot userDataStream.subscribe.signature")?;
                        let status_code = resp.get("status").and_then(Value::as_u64).unwrap_or(0);
                        if status_code != 200 {
                            let err_code = resp.pointer("/error/code").and_then(Value::as_i64);
                            let err_msg = resp
                                .pointer("/error/msg")
                                .and_then(Value::as_str)
                                .unwrap_or("subscription rejected");
                            let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                            let is_auth_err = matches!(status_code, 401 | 403)
                                || matches!(err_code, Some(-2015 | -2014 | -1022));
                            if is_auth_err {
                                anyhow::bail!(
                                    "{} Binance Spot WS-API status={} code={:?} msg={}",
                                    BINANCE_SPOT_AUTH_REJECTED_TAG,
                                    status_code,
                                    err_code,
                                    err_msg
                                );
                            }
                            anyhow::bail!(
                                "Binance Spot WS-API userDataStream.subscribe.signature failed status={} code={:?} msg={}",
                                status_code,
                                err_code,
                                err_msg
                            );
                        }
                        break resp
                            .pointer("/result/subscriptionId")
                            .cloned()
                            .unwrap_or(Value::Null);
                    }
                    Message::Ping(p) => {
                        send_ws_frame_with_timeout(&mut ws, Message::Pong(p), "BinanceSpot")
                            .await?;
                    }
                    Message::Pong(_) => {}
                    Message::Close(_) => anyhow::bail!("Binance Spot WS-API closed during subscribe"),
                    _ => {}
                }
            }
        }
    };

    info!(
        account = %cred.account_id,
        inst = ?InstrumentType::Spot,
        subscription_id = ?sub_id,
        reconnect_epoch,
        "Binance Spot WS-API User Data Stream active"
    );
    publish_reconnect_resync(
        hub,
        ExchangeId::Binance,
        &cred.account_id,
        Some(InstrumentType::Spot),
        reconnect_epoch,
    );

    let mut ping = tokio::time::interval(Duration::from_secs(PRIVATE_WS_PING_SECS));
    ping.tick().await;
    let read_deadline = tokio::time::sleep(read_timeout);
    tokio::pin!(read_deadline);
    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                return Ok(());
            }
            _ = &mut read_deadline => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                anyhow::bail!(
                    "Binance Spot WS-API read watchdog timed out after {:?} silence",
                    read_timeout
                );
            }
            _ = ping.tick() => {
                send_ws_frame_with_timeout(&mut ws, Message::Ping(Vec::new()), "BinanceSpot").await?;
            }
            incoming = ws.next() => {
                let msg = incoming.context("Binance Spot WS-API closed by peer")??;
                read_deadline
                    .as_mut()
                    .reset(tokio::time::Instant::now() + read_timeout);
                match msg {
                    Message::Text(txt) => {
                        if txt.contains("eventStreamTerminated") || txt.contains("listenKeyExpired") {
                            let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                            anyhow::bail!("Binance Spot userDataStream terminated by server");
                        }
                        hub.ingest_raw_ws_frame(ExchangeId::Binance, &cred.account_id, &txt);
                    }
                    Message::Ping(p) => {
                        send_ws_frame_with_timeout(&mut ws, Message::Pong(p), "BinanceSpot").await?;
                    }
                    Message::Pong(_) => {}
                    Message::Close(_) => anyhow::bail!("Binance Spot WS-API peer closed"),
                    _ => {}
                }
            }
        }
    }
}

/// Binance `listenKey` 私有流定时器参数集合（生产默认 `12s ping / 25m keepalive / 28s read_watchdog`，单测可注入毫秒级真实并发参数）。
#[derive(Debug, Clone, Copy)]
struct BinanceListenKeySessionTimers {
    ping_interval: Duration,
    keepalive_interval: Duration,
    fast_retry_interval: Duration,
    read_timeout: Duration,
}

impl BinanceListenKeySessionTimers {
    fn production(read_timeout: Duration) -> Self {
        Self {
            ping_interval: Duration::from_secs(PRIVATE_WS_PING_SECS),
            keepalive_interval: Duration::from_secs(BINANCE_LISTEN_KEY_KEEPALIVE_SECS),
            fast_retry_interval: Duration::from_secs(BINANCE_LISTEN_KEY_FAST_RETRY_SECS),
            read_timeout,
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_binance_listen_key_session(
    http: &Client,
    hub: &PrivateUserStreamHub,
    cred: &SubAccountCredential,
    ep: &ExchangeEndpointConfig,
    inst: InstrumentType,
    reconnect_epoch: u64,
    read_timeout: Duration,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    run_binance_listen_key_session_with_timers(
        http,
        hub,
        cred,
        ep,
        inst,
        reconnect_epoch,
        BinanceListenKeySessionTimers::production(read_timeout),
        stop,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_binance_listen_key_session_with_timers(
    http: &Client,
    hub: &PrivateUserStreamHub,
    cred: &SubAccountCredential,
    ep: &ExchangeEndpointConfig,
    inst: InstrumentType,
    reconnect_epoch: u64,
    timers: BinanceListenKeySessionTimers,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (rest_base, ws_base, path) = resolve_binance_perp_listen_key_endpoints(ep, cred.is_testnet);
    let create_url = format!("{}{}", rest_base, path);
    let resp: Value = http
        .post(&create_url)
        .header("X-MBX-APIKEY", cred.api_key.trim())
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let listen_key = resp["listenKey"]
        .as_str()
        .filter(|s| !s.is_empty())
        .context("Binance listenKey missing in response")?
        .to_string();
    let ws_url = format!("{}/{}", ws_base.trim_end_matches('/'), listen_key);
    let (mut ws, _) = connect_low_latency_ws(ws_url.as_str()).await?;
    info!(account = %cred.account_id, ?inst, reconnect_epoch, "Binance Private User Data WS active");
    publish_reconnect_resync(
        hub,
        ExchangeId::Binance,
        &cred.account_id,
        Some(inst),
        reconnect_epoch,
    );

    let mut consecutive_keepalive_failures = 0u32;
    let mut ping = tokio::time::interval(timers.ping_interval);
    ping.tick().await;
    // 在事件循环外部固定 `read_deadline` 与 `keepalive_deadline`：
    // - `ping.tick()` 仅发送出站心跳，绝不重置 `read_deadline` 或 `keepalive_deadline`；
    // - 仅当 `ws.next()` 收到真实入站帧时才推进 `read_deadline`；
    // - 仅当 `keepalive_deadline` 自身触发完成 `PUT listenKey` 后才推进下一次续期截止时间。
    let read_deadline = tokio::time::sleep(timers.read_timeout);
    tokio::pin!(read_deadline);
    let keepalive_deadline = tokio::time::sleep(timers.keepalive_interval);
    tokio::pin!(keepalive_deadline);

    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                return Ok(());
            }
            _ = &mut read_deadline => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                anyhow::bail!(
                    "Binance private WS read watchdog timed out after {:?} silence",
                    timers.read_timeout
                );
            }
            _ = &mut keepalive_deadline => {
                let put_url = format!("{}?listenKey={}", create_url, listen_key);
                match keepalive_binance_listen_key(http, &put_url, &cred.api_key).await {
                    ListenKeyKeepaliveOutcome::Renewed => {
                        consecutive_keepalive_failures = 0;
                        keepalive_deadline
                            .as_mut()
                            .reset(tokio::time::Instant::now() + timers.keepalive_interval);
                    }
                    ListenKeyKeepaliveOutcome::ExpiredOrInvalid(reason) => {
                        warn!(
                            account = %cred.account_id,
                            ?inst,
                            reason = %reason,
                            "Binance listenKey rejected/expired during PUT keepalive; minting new listenKey and reconnecting"
                        );
                        let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                        anyhow::bail!("Binance listenKey keepalive expired/invalid: {}", reason);
                    }
                    ListenKeyKeepaliveOutcome::TransientError(err_msg) => {
                        consecutive_keepalive_failures += 1;
                        warn!(
                            account = %cred.account_id,
                            ?inst,
                            consecutive_keepalive_failures,
                            error = %err_msg,
                            "Binance PUT listenKey keepalive failed; scheduling rapid retry"
                        );
                        if consecutive_keepalive_failures >= BINANCE_LISTEN_KEY_MAX_CONSECUTIVE_FAILURES {
                            let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                            anyhow::bail!(
                                "Binance PUT listenKey failed {} consecutive times ({}); recycling session",
                                consecutive_keepalive_failures,
                                err_msg
                            );
                        }
                        keepalive_deadline
                            .as_mut()
                            .reset(tokio::time::Instant::now() + timers.fast_retry_interval);
                    }
                }
            }
            _ = ping.tick() => {
                send_ws_frame_with_timeout(&mut ws, Message::Ping(Vec::new()), "Binance").await?;
            }
            incoming = ws.next() => {
                let msg = incoming.context("Binance private WS closed by peer")??;
                read_deadline
                    .as_mut()
                    .reset(tokio::time::Instant::now() + timers.read_timeout);
                match msg {
                    Message::Text(txt) => {
                        if txt.contains("listenKeyExpired") {
                            let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                            anyhow::bail!("Binance listenKeyExpired event received");
                        }
                        hub.ingest_raw_ws_frame(ExchangeId::Binance, &cred.account_id, &txt);
                    }
                    Message::Ping(p) => {
                        send_ws_frame_with_timeout(&mut ws, Message::Pong(p), "Binance").await?;
                    }
                    Message::Pong(_) => {}
                    Message::Close(_) => anyhow::bail!("Binance private WS peer closed"),
                    _ => {}
                }
            }
        }
    }
}

/// 解析 Binance U 本位永续合约 `listenKey` 端点（现货已彻底迁移至 WS-API v3 `userDataStream.subscribe.signature`）。
fn resolve_binance_perp_listen_key_endpoints(
    ep: &ExchangeEndpointConfig,
    is_testnet: bool,
) -> (String, String, &'static str) {
    let raw_rest = ep.perp_rest_url.trim_end_matches('/');
    let raw_ws = ep.perp_ws_url.trim_end_matches('/');
    let is_local = raw_rest.contains("127.0.0.1") || raw_rest.contains("localhost");
    if is_testnet && !is_local {
        (
            "https://testnet.binancefuture.com".into(),
            "wss://stream.binancefuture.com/ws".into(),
            "/fapi/v1/listenKey",
        )
    } else {
        let ws_root = if raw_ws.ends_with("/ws") || is_local {
            raw_ws.to_string()
        } else {
            format!("{}/ws", raw_ws)
        };
        (raw_rest.to_string(), ws_root, "/fapi/v1/listenKey")
    }
}

async fn run_okx_private_loop(
    hub: PrivateUserStreamHub,
    cred: SubAccountCredential,
    ep: ExchangeEndpointConfig,
    mut stop: watch::Receiver<bool>,
) {
    if cred.api_key.is_empty() || cred.api_secret.is_empty() || cred.passphrase.is_empty() {
        return;
    }
    let mut backoff = 2u64;
    let mut reconnect_epoch = 0u64;
    loop {
        if *stop.borrow() {
            break;
        }
        let started = tokio::time::Instant::now();
        match run_okx_private_session(
            &hub,
            &cred,
            &ep,
            reconnect_epoch,
            Duration::from_secs(PRIVATE_WS_READ_TIMEOUT_SECS),
            &mut stop,
        )
        .await
        {
            Ok(()) => break,
            Err(err) => {
                debug!(account = %cred.account_id, error = %err, "OKX private WS disconnected");
                reconnect_epoch = reconnect_epoch.saturating_add(1);
                if started.elapsed() >= Duration::from_secs(30) {
                    backoff = 2;
                }
                if wait_or_stop(&mut stop, backoff).await {
                    break;
                }
                backoff = (backoff * 2).min(30);
            }
        }
    }
}

async fn run_okx_private_session(
    hub: &PrivateUserStreamHub,
    cred: &SubAccountCredential,
    ep: &ExchangeEndpointConfig,
    reconnect_epoch: u64,
    read_timeout: Duration,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let is_local = ep.spot_ws_url.contains("127.0.0.1") || ep.spot_ws_url.contains("localhost");
    let ws_url = if is_local {
        ep.spot_ws_url.as_str()
    } else if cred.is_testnet {
        "wss://wspap.okx.com:8443/ws/v5/private?brokerId=9999"
    } else {
        "wss://ws.okx.com:8443/ws/v5/private"
    };
    let (mut ws, _) = connect_low_latency_ws(ws_url).await?;
    let ts_str = ((Utc::now().timestamp_millis() + cred.clock_offset_ms) / 1_000).to_string();
    let sign = sign_okx_request(&cred.api_secret, &ts_str, "GET", "/users/self/verify", "");
    let login = json!({
        "op": "login",
        "args": [{
            "apiKey": cred.api_key,
            "passphrase": cred.passphrase,
            "timestamp": ts_str,
            "sign": sign
        }]
    });
    send_ws_frame_with_timeout(&mut ws, Message::Text(login.to_string()), "OKX").await?;
    let auth_msg = recv_ws_frame_with_watchdog(&mut ws, Duration::from_secs(5), "OKX").await?;
    if let Message::Text(t) = auth_msg {
        let v: Value = serde_json::from_str(&t)?;
        if v["event"].as_str() != Some("login") || v["code"].as_str() != Some("0") {
            anyhow::bail!("OKX private WS login rejected: {}", t);
        }
    }
    let sub = json!({
        "op": "subscribe",
        "args": [
            { "channel": "orders", "instType": "ANY" },
            { "channel": "positions", "instType": "SWAP" },
            { "channel": "account" }
        ]
    });
    send_ws_frame_with_timeout(&mut ws, Message::Text(sub.to_string()), "OKX").await?;
    publish_reconnect_resync(hub, ExchangeId::Okx, &cred.account_id, None, reconnect_epoch);
    let mut ping = tokio::time::interval(Duration::from_secs(PRIVATE_WS_PING_SECS));
    ping.tick().await;
    let read_deadline = tokio::time::sleep(read_timeout);
    tokio::pin!(read_deadline);
    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                return Ok(());
            }
            _ = &mut read_deadline => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                anyhow::bail!(
                    "OKX private WS read watchdog timed out after {:?} silence",
                    read_timeout
                );
            }
            _ = ping.tick() => {
                send_ws_frame_with_timeout(&mut ws, Message::Text("ping".to_string()), "OKX").await?;
            }
            incoming = ws.next() => {
                let msg = incoming.context("OKX private WS closed by peer")??;
                read_deadline
                    .as_mut()
                    .reset(tokio::time::Instant::now() + read_timeout);
                match msg {
                    Message::Text(txt) if txt != "pong" => {
                        hub.ingest_raw_ws_frame(ExchangeId::Okx, &cred.account_id, &txt);
                    }
                    Message::Ping(p) => {
                        send_ws_frame_with_timeout(&mut ws, Message::Pong(p), "OKX").await?;
                    }
                    Message::Close(_) => anyhow::bail!("OKX private WS peer closed"),
                    _ => {}
                }
            }
        }
    }
}

async fn run_bybit_private_loop(
    hub: PrivateUserStreamHub,
    cred: SubAccountCredential,
    ep: ExchangeEndpointConfig,
    mut stop: watch::Receiver<bool>,
) {
    if cred.api_key.is_empty() || cred.api_secret.is_empty() {
        return;
    }
    let mut backoff = 2u64;
    let mut reconnect_epoch = 0u64;
    loop {
        if *stop.borrow() {
            break;
        }
        let started = tokio::time::Instant::now();
        match run_bybit_private_session(
            &hub,
            &cred,
            &ep,
            reconnect_epoch,
            Duration::from_secs(PRIVATE_WS_READ_TIMEOUT_SECS),
            &mut stop,
        )
        .await
        {
            Ok(()) => break,
            Err(err) => {
                debug!(account = %cred.account_id, error = %err, "Bybit private WS disconnected");
                reconnect_epoch = reconnect_epoch.saturating_add(1);
                if started.elapsed() >= Duration::from_secs(30) {
                    backoff = 2;
                }
                if wait_or_stop(&mut stop, backoff).await {
                    break;
                }
                backoff = (backoff * 2).min(30);
            }
        }
    }
}

async fn run_bybit_private_session(
    hub: &PrivateUserStreamHub,
    cred: &SubAccountCredential,
    ep: &ExchangeEndpointConfig,
    reconnect_epoch: u64,
    read_timeout: Duration,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let is_local = ep.spot_ws_url.contains("127.0.0.1") || ep.spot_ws_url.contains("localhost");
    let ws_url = if is_local {
        ep.spot_ws_url.as_str()
    } else if cred.is_testnet {
        "wss://stream-testnet.bybit.com/v5/private"
    } else {
        "wss://stream.bybit.com/v5/private"
    };
    let (mut ws, _) = connect_low_latency_ws(ws_url).await?;
    let expires = Utc::now().timestamp_millis() + cred.clock_offset_ms + 10_000;
    let mut mac = HmacSha256::new_from_slice(cred.api_secret.as_bytes())
        .map_err(|_| anyhow!("invalid Bybit HMAC secret"))?;
    mac.update(format!("GET/realtime{}", expires).as_bytes());
    let sig = hex::encode(mac.finalize().into_bytes());
    let auth = json!({ "op": "auth", "args": [cred.api_key, expires, sig] });
    send_ws_frame_with_timeout(&mut ws, Message::Text(auth.to_string()), "Bybit").await?;
    let auth_msg = recv_ws_frame_with_watchdog(&mut ws, Duration::from_secs(5), "Bybit").await?;
    if let Message::Text(t) = auth_msg {
        let v: Value = serde_json::from_str(&t)?;
        let ok = v["success"].as_bool() == Some(true) || v["retCode"].as_i64() == Some(0);
        if !ok {
            anyhow::bail!("Bybit private WS auth failed: {}", t);
        }
    }
    let sub = json!({
        "op": "subscribe",
        "args": ["order", "execution", "position", "wallet"]
    });
    send_ws_frame_with_timeout(&mut ws, Message::Text(sub.to_string()), "Bybit").await?;
    publish_reconnect_resync(
        hub,
        ExchangeId::Bybit,
        &cred.account_id,
        None,
        reconnect_epoch,
    );
    let mut ping = tokio::time::interval(Duration::from_secs(PRIVATE_WS_PING_SECS));
    ping.tick().await;
    let read_deadline = tokio::time::sleep(read_timeout);
    tokio::pin!(read_deadline);
    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                return Ok(());
            }
            _ = &mut read_deadline => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                anyhow::bail!(
                    "Bybit private WS read watchdog timed out after {:?} silence",
                    read_timeout
                );
            }
            _ = ping.tick() => {
                send_ws_frame_with_timeout(
                    &mut ws,
                    Message::Text(r#"{"op":"ping"}"#.to_string()),
                    "Bybit",
                )
                .await?;
            }
            incoming = ws.next() => {
                let msg = incoming.context("Bybit private WS closed by peer")??;
                read_deadline
                    .as_mut()
                    .reset(tokio::time::Instant::now() + read_timeout);
                match msg {
                    Message::Text(txt) => {
                        hub.ingest_raw_ws_frame(ExchangeId::Bybit, &cred.account_id, &txt);
                    }
                    Message::Ping(p) => {
                        send_ws_frame_with_timeout(&mut ws, Message::Pong(p), "Bybit").await?;
                    }
                    Message::Close(_) => anyhow::bail!("Bybit private WS peer closed"),
                    _ => {}
                }
            }
        }
    }
}

async fn run_hyperliquid_private_loop(
    http: Client,
    hub: PrivateUserStreamHub,
    cred: SubAccountCredential,
    ep: ExchangeEndpointConfig,
    mut stop: watch::Receiver<bool>,
) {
    let user_addr = if !cred.api_key.trim().is_empty() {
        let Ok(addr) = normalize_eth_address(&cred.api_key) else {
            return;
        };
        addr
    } else if !cred.api_secret.trim().is_empty() {
        let Ok(signer) = HyperliquidEip712Signer::from_private_key_hex(&cred.api_secret) else {
            return;
        };
        signer.address_hex().to_string()
    } else {
        return;
    };
    let mut backoff = 2u64;
    let mut reconnect_epoch = 0u64;
    loop {
        if *stop.borrow() {
            break;
        }
        let started = tokio::time::Instant::now();
        match run_hyperliquid_private_session(
            &http,
            &hub,
            &cred,
            &ep,
            &user_addr,
            reconnect_epoch,
            Duration::from_secs(PRIVATE_WS_READ_TIMEOUT_SECS),
            &mut stop,
        )
        .await
        {
            Ok(()) => break,
            Err(err) => {
                debug!(account = %cred.account_id, error = %err, "Hyperliquid private WS disconnected");
                reconnect_epoch = reconnect_epoch.saturating_add(1);
                if started.elapsed() >= Duration::from_secs(30) {
                    backoff = 2;
                }
                if wait_or_stop(&mut stop, backoff).await {
                    break;
                }
                backoff = (backoff * 2).min(30);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_hyperliquid_private_session(
    http: &Client,
    hub: &PrivateUserStreamHub,
    cred: &SubAccountCredential,
    ep: &ExchangeEndpointConfig,
    user_addr: &str,
    reconnect_epoch: u64,
    read_timeout: Duration,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let raw_rest = ep.perp_rest_url.trim_end_matches('/');
    let is_local_rest = raw_rest.contains("127.0.0.1") || raw_rest.contains("localhost");
    let rest_base = if cred.is_testnet && !is_local_rest {
        "https://api.hyperliquid-testnet.xyz"
    } else {
        raw_rest
    };
    // 建连前预热 `spotMeta` 索引缓存，确保后续 WS `@<spot_index>` 推送能同步还原为真实 `BASE/QUOTE` 现货币对。
    let _ = crate::execution::venues::hyperliquid::resolve_hyperliquid_spot_symbol_by_index(
        http,
        rest_base,
        !cred.is_testnet,
        0,
    )
    .await;
    let is_local = ep.perp_ws_url.contains("127.0.0.1") || ep.perp_ws_url.contains("localhost");
    let ws_url = if is_local {
        ep.perp_ws_url.as_str()
    } else if cred.is_testnet {
        "wss://api.hyperliquid-testnet.xyz/ws"
    } else {
        ep.perp_ws_url.as_str()
    };
    let (mut ws, _) = connect_low_latency_ws(ws_url).await?;
    for sub_type in ["orderUpdates", "userFills"] {
        let sub = json!({
            "method": "subscribe",
            "subscription": { "type": sub_type, "user": user_addr }
        });
        send_ws_frame_with_timeout(&mut ws, Message::Text(sub.to_string()), "Hyperliquid").await?;
    }
    publish_reconnect_resync(
        hub,
        ExchangeId::Hyperliquid,
        &cred.account_id,
        None,
        reconnect_epoch,
    );
    let mut ping = tokio::time::interval(Duration::from_secs(PRIVATE_WS_PING_SECS));
    ping.tick().await;
    let read_deadline = tokio::time::sleep(read_timeout);
    tokio::pin!(read_deadline);
    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                return Ok(());
            }
            _ = &mut read_deadline => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                anyhow::bail!(
                    "Hyperliquid private WS read watchdog timed out after {:?} silence",
                    read_timeout
                );
            }
            _ = ping.tick() => {
                send_ws_frame_with_timeout(
                    &mut ws,
                    Message::Text(r#"{"method":"ping"}"#.to_string()),
                    "Hyperliquid",
                )
                .await?;
            }
            incoming = ws.next() => {
                let msg = incoming.context("Hyperliquid private WS closed by peer")??;
                read_deadline
                    .as_mut()
                    .reset(tokio::time::Instant::now() + read_timeout);
                match msg {
                    Message::Text(txt) => {
                        hub.ingest_raw_ws_frame_with_network(
                            ExchangeId::Hyperliquid,
                            &cred.account_id,
                            &txt,
                            Some(!cred.is_testnet),
                        );
                    }
                    Message::Ping(p) => {
                        send_ws_frame_with_timeout(&mut ws, Message::Pong(p), "Hyperliquid")
                            .await?;
                    }
                    Message::Close(_) => anyhow::bail!("Hyperliquid private WS peer closed"),
                    _ => {}
                }
            }
        }
    }
}

async fn run_astralx_private_loop(
    hub: PrivateUserStreamHub,
    cred: SubAccountCredential,
    ep: ExchangeEndpointConfig,
    mut stop: watch::Receiver<bool>,
) {
    if cred.api_key.trim().is_empty() {
        return;
    }
    let mut backoff = 5u64;
    let mut reconnect_epoch = 0u64;
    loop {
        if *stop.borrow() {
            break;
        }
        let started = tokio::time::Instant::now();
        match run_astralx_private_session(
            &hub,
            &cred,
            &ep,
            reconnect_epoch,
            Duration::from_secs(PRIVATE_WS_READ_TIMEOUT_SECS),
            &mut stop,
        )
        .await
        {
            Ok(()) => break,
            Err(err) => {
                debug!(account = %cred.account_id, error = %err, "AstralX private WS disconnected");
                reconnect_epoch = reconnect_epoch.saturating_add(1);
                if started.elapsed() >= Duration::from_secs(30) {
                    backoff = 5;
                }
                if wait_or_stop(&mut stop, backoff).await {
                    break;
                }
                backoff = (backoff * 2).min(60);
            }
        }
    }
}

async fn run_astralx_private_session(
    hub: &PrivateUserStreamHub,
    cred: &SubAccountCredential,
    ep: &ExchangeEndpointConfig,
    reconnect_epoch: u64,
    read_timeout: Duration,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let secret = if cred.api_secret.trim().is_empty() {
        cred.api_key.as_str()
    } else {
        cred.api_secret.as_str()
    };
    let ts_ms = Utc::now().timestamp_millis() + cred.clock_offset_ms;
    let nonce = Uuid::new_v4().simple().to_string();
    let path = "/ws/openapi/user";
    let sig = sign_astralx_user_ws_handshake(secret, ts_ms, &nonce, &cred.api_key, path);
    let is_local = ep.spot_ws_url.contains("127.0.0.1") || ep.spot_ws_url.contains("localhost");
    let url = if is_local {
        ep.spot_ws_url.clone()
    } else {
        "wss://ws.astralx.com/ws/openapi/user".to_string()
    };
    let mut req = url.into_client_request()?;
    req.headers_mut()
        .insert("APIKEY-HEADER", HeaderValue::from_str(cred.api_key.trim())?);
    req.headers_mut()
        .insert("X-TIMESTAMP", HeaderValue::from_str(&ts_ms.to_string())?);
    req.headers_mut()
        .insert("X-NONCE", HeaderValue::from_str(&nonce)?);
    req.headers_mut()
        .insert("X-SIGNATURE", HeaderValue::from_str(&sig)?);
    let (mut ws, _) = connect_low_latency_ws(req).await?;
    publish_reconnect_resync(
        hub,
        ExchangeId::Astralx,
        &cred.account_id,
        None,
        reconnect_epoch,
    );
    let mut ping = tokio::time::interval(Duration::from_secs(PRIVATE_WS_PING_SECS));
    ping.tick().await;
    let read_deadline = tokio::time::sleep(read_timeout);
    tokio::pin!(read_deadline);
    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                return Ok(());
            }
            _ = &mut read_deadline => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                anyhow::bail!(
                    "AstralX private WS read watchdog timed out after {:?} silence",
                    read_timeout
                );
            }
            _ = ping.tick() => {
                let msg = json!({ "ping": Utc::now().timestamp_millis() });
                send_ws_frame_with_timeout(&mut ws, Message::Text(msg.to_string()), "AstralX")
                    .await?;
            }
            incoming = ws.next() => {
                let msg = incoming.context("AstralX private WS closed by peer")??;
                read_deadline
                    .as_mut()
                    .reset(tokio::time::Instant::now() + read_timeout);
                match msg {
                    Message::Text(txt) => {
                        if let Ok(v) = serde_json::from_str::<Value>(&txt) {
                            if let Some(p_val) = v.get("ping") {
                                let pong = json!({ "pong": p_val });
                                send_ws_frame_with_timeout(
                                    &mut ws,
                                    Message::Text(pong.to_string()),
                                    "AstralX",
                                )
                                .await?;
                                continue;
                            }
                        }
                        hub.ingest_raw_ws_frame(ExchangeId::Astralx, &cred.account_id, &txt);
                    }
                    Message::Ping(p) => {
                        send_ws_frame_with_timeout(&mut ws, Message::Pong(p), "AstralX").await?;
                    }
                    Message::Close(_) => anyhow::bail!("AstralX private WS peer closed"),
                    _ => {}
                }
            }
        }
    }
}

async fn run_hotcoin_private_loop(
    hub: PrivateUserStreamHub,
    cred: SubAccountCredential,
    ep: ExchangeEndpointConfig,
    inst: InstrumentType,
    mut stop: watch::Receiver<bool>,
) {
    if cred.api_key.trim().is_empty() || cred.api_secret.trim().is_empty() {
        return;
    }
    let mut backoff = 5u64;
    let mut reconnect_epoch = 0u64;
    loop {
        if *stop.borrow() {
            break;
        }
        let started = tokio::time::Instant::now();
        match run_hotcoin_private_session(
            &hub,
            &cred,
            &ep,
            inst,
            reconnect_epoch,
            Duration::from_secs(PRIVATE_WS_READ_TIMEOUT_SECS),
            &mut stop,
        )
        .await
        {
            Ok(()) => break,
            Err(err) => {
                debug!(account = %cred.account_id, ?inst, error = %err, "Hotcoin private WS disconnected");
                reconnect_epoch = reconnect_epoch.saturating_add(1);
                if started.elapsed() >= Duration::from_secs(30) {
                    backoff = 5;
                }
                if wait_or_stop(&mut stop, backoff).await {
                    break;
                }
                backoff = (backoff * 2).min(60);
            }
        }
    }
}

async fn run_hotcoin_private_session(
    hub: &PrivateUserStreamHub,
    cred: &SubAccountCredential,
    ep: &ExchangeEndpointConfig,
    inst: InstrumentType,
    reconnect_epoch: u64,
    read_timeout: Duration,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let ws_url = match inst {
        InstrumentType::Spot => ep.spot_ws_url.as_str(),
        InstrumentType::Perp => ep.perp_ws_url.as_str(),
    };
    if ws_url.trim().is_empty() {
        return Ok(());
    }
    let (mut ws, _) = connect_low_latency_ws(ws_url).await?;
    let ts_ms = Utc::now().timestamp_millis() + cred.clock_offset_ms;
    let mut mac = HmacSha256::new_from_slice(cred.api_secret.as_bytes())
        .map_err(|_| anyhow!("invalid Hotcoin HMAC secret"))?;
    mac.update(format!("{}:{}", cred.api_key.trim(), ts_ms).as_bytes());
    let sig = hex::encode(mac.finalize().into_bytes());
    let signin = json!({
        "event": "signin",
        "params": {
            "apiKey": cred.api_key.trim(),
            "timestamp": ts_ms,
            "signature": sig
        }
    });
    send_ws_frame_with_timeout(&mut ws, Message::Text(signin.to_string()), "Hotcoin").await?;
    match inst {
        InstrumentType::Spot => {
            for ch in ["spot.order.update", "spot.trade"] {
                let sub = json!({ "sub": ch });
                send_ws_frame_with_timeout(&mut ws, Message::Text(sub.to_string()), "Hotcoin Spot")
                    .await?;
            }
        }
        InstrumentType::Perp => {
            for sub_type in ["order", "trade"] {
                let sub = json!({
                    "event": "subscribe",
                    "params": { "biz": "perpetual", "type": sub_type, "serialize": false }
                });
                send_ws_frame_with_timeout(&mut ws, Message::Text(sub.to_string()), "Hotcoin Perp")
                    .await?;
            }
        }
    }
    publish_reconnect_resync(
        hub,
        ExchangeId::Hotcoin,
        &cred.account_id,
        Some(inst),
        reconnect_epoch,
    );
    let mut ping = tokio::time::interval(Duration::from_secs(PRIVATE_WS_PING_SECS));
    ping.tick().await;
    let read_deadline = tokio::time::sleep(read_timeout);
    tokio::pin!(read_deadline);
    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                return Ok(());
            }
            _ = &mut read_deadline => {
                let _ = tokio::time::timeout(Duration::from_millis(30), ws.close(None)).await;
                anyhow::bail!(
                    "Hotcoin {:?} private WS read watchdog timed out after {:?} silence",
                    inst,
                    read_timeout
                );
            }
            _ = ping.tick() => {
                let ping_msg = match inst {
                    InstrumentType::Spot => Message::Ping(Vec::new()),
                    InstrumentType::Perp => Message::Text(r#"{"event":"ping"}"#.to_string()),
                };
                send_ws_frame_with_timeout(&mut ws, ping_msg, "Hotcoin").await?;
            }
            incoming = ws.next() => {
                let msg = incoming.context("Hotcoin private WS closed by peer")??;
                read_deadline
                    .as_mut()
                    .reset(tokio::time::Instant::now() + read_timeout);
                match msg {
                    Message::Text(txt) => {
                        handle_hotcoin_inbound_text(&mut ws, hub, &cred.account_id, &txt).await?;
                    }
                    Message::Binary(bin) => {
                        if let Some(txt) = decode_hotcoin_ws_bytes(&bin) {
                            handle_hotcoin_inbound_text(&mut ws, hub, &cred.account_id, &txt).await?;
                        }
                    }
                    Message::Ping(p) => {
                        send_ws_frame_with_timeout(&mut ws, Message::Pong(p), "Hotcoin").await?;
                    }
                    Message::Close(_) => anyhow::bail!("Hotcoin private WS peer closed"),
                    _ => {}
                }
            }
        }
    }
}

async fn handle_hotcoin_inbound_text<S>(
    ws: &mut S,
    hub: &PrivateUserStreamHub,
    account_id: &str,
    txt: &str,
) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    if let Ok(v) = serde_json::from_str::<Value>(txt) {
        if let Some(ping_val) = v.get("ping") {
            let pong = json!({ "pong": ping_val });
            send_ws_frame_with_timeout(ws, Message::Text(pong.to_string()), "Hotcoin").await?;
            return Ok(());
        }
        if v.get("event").and_then(Value::as_str) == Some("ping") {
            send_ws_frame_with_timeout(
                ws,
                Message::Text(r#"{"event":"pong"}"#.to_string()),
                "Hotcoin",
            )
            .await?;
            return Ok(());
        }
    }
    hub.ingest_raw_ws_frame(ExchangeId::Hotcoin, account_id, txt);
    Ok(())
}

async fn wait_or_stop(stop: &mut watch::Receiver<bool>, secs: u64) -> bool {
    tokio::select! {
        _ = stop.changed() => true,
        _ = tokio::time::sleep(Duration::from_secs(secs)) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SystemConfig;
    use crate::types::{FeedSource, OrderBookSnapshot, PriceLevel};
    use rust_decimal_macros::dec;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    #[test]
    fn try_normalize_commission_to_usd_fails_closed_when_fee_asset_missing() {
        assert_eq!(
            try_normalize_commission_to_usd(dec!(0.001), None, "BTC/USDT", dec!(95_000), None, 0),
            None,
            "missing fee_asset MUST return None instead of 1:1 USD"
        );
        assert_eq!(
            try_normalize_commission_to_usd(
                dec!(0.001),
                Some("   "),
                "BTC/USDT",
                dec!(95_000),
                None,
                0
            ),
            None,
            "empty fee_asset MUST return None instead of 1:1 USD"
        );
        assert_eq!(
            try_normalize_commission_to_usd(Decimal::ZERO, None, "BTC/USDT", dec!(95_000), None, 0),
            Some(Decimal::ZERO)
        );
        assert_eq!(
            try_normalize_commission_to_usd(
                dec!(0.001),
                Some("BTC"),
                "BTC/USDT",
                dec!(95_000),
                None,
                0
            ),
            Some(dec!(95))
        );
    }

    #[test]
    fn parses_binance_okx_bybit_hyperliquid_and_hotcoin_private_ws_frames_accurately() {
        let bn_raw = r#"{"e":"ORDER_TRADE_UPDATE","E":1765000001000,"o":{"s":"BTCUSDT","c":"cl-bn-01","i":889900,"X":"FILLED","z":"0.025","ap":"95100.5","n":"0.95"}}"#;
        let bn_evts = parse_private_ws_message(ExchangeId::Binance, "bn-sub-01", bn_raw);
        assert_eq!(bn_evts.len(), 1);
        match &bn_evts[0] {
            PrivateUserStreamEvent::OrderUpdate {
                account_id,
                symbol,
                client_order_id,
                filled_qty,
                is_terminal,
                ..
            } => {
                assert_eq!(account_id, "bn-sub-01");
                assert_eq!(symbol, "BTC/USDT");
                assert_eq!(client_order_id, "cl-bn-01");
                assert_eq!(*filled_qty, dec!(0.025));
                assert!(*is_terminal);
            }
            _ => panic!("expected OrderUpdate"),
        }

        // Binance single trade execution frame (`l > 0, t > 0`) emits TradeFill with exact trade_id
        let bn_trade = r#"{"e":"executionReport","E":1765000001200,"s":"BTCUSDT","c":"cl-bn-spot-1","S":"BUY","X":"PARTIALLY_FILLED","i":991100,"l":"0.10","z":"0.10","L":"95000.0","Z":"9500.0","n":"0.0001","N":"BTC","t":554433}"#;
        let bn_trade_evts = parse_private_ws_message(ExchangeId::Binance, "bn-sub-01", bn_trade);
        assert_eq!(bn_trade_evts.len(), 1);
        match &bn_trade_evts[0] {
            PrivateUserStreamEvent::TradeFill {
                trade_id,
                fill_qty,
                fill_price,
                fee_usd,
                raw_fee,
                fee_asset,
                side,
                ..
            } => {
                assert_eq!(trade_id, "554433");
                assert_eq!(*fill_qty, dec!(0.1));
                assert_eq!(*fill_price, dec!(95000));
                assert_eq!(*fee_usd, dec!(9.5));
                assert_eq!(*raw_fee, dec!(0.0001));
                assert_eq!(fee_asset.as_deref(), Some("BTC"));
                assert_eq!(*side, Some(Side::Buy));
            }
            other => panic!("expected Binance TradeFill, got {:?}", other),
        }

        let okx_raw = r#"{"arg":{"channel":"orders"},"data":[{"instType":"SWAP","instId":"ETH-USDT-SWAP","clOrdId":"cl-okx-02","ordId":"9911","side":"buy","state":"partially_filled","accFillSz":"1.5","avgPx":"3410.2","fee":"-0.45","uTime":"1765000002000"}]}"#;
        let okx_evts = parse_private_ws_message(ExchangeId::Okx, "okx-uta-01", okx_raw);
        match &okx_evts[0] {
            PrivateUserStreamEvent::OrderUpdate {
                filled_qty,
                fee_usd,
                ..
            } => {
                assert_eq!(*filled_qty, dec!(0.15));
                assert_eq!(*fee_usd, dec!(0.45));
            }
            _ => panic!("expected OKX OrderUpdate"),
        }

        // Non-USD BNB fee converts via MarketStore when available, and flags Fail-Closed counter when missing!
        let hub = PrivateUserStreamHub::default();
        let bn_bnb_fee = r#"{"e":"ORDER_TRADE_UPDATE","E":1765000002500,"o":{"s":"BTCUSDT","c":"cl-bn-bnb","i":77124,"X":"FILLED","z":"0.1","ap":"95000.0","n":"0.01","N":"BNB"}}"#;
        hub.ingest_raw_ws_frame(ExchangeId::Binance, "bn-sub-01", bn_bnb_fee);
        assert_eq!(hub.unpriced_fee_events_total(), 1);

        let store = MarketStore::new();
        let now_ms = Utc::now().timestamp_millis();
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "BNB/USDT".into(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel::new(dec!(640), dec!(10))],
            asks: vec![PriceLevel::new(dec!(642), dec!(10))],
            timestamp_ms: now_ms,
            sequence: 1,
            source: FeedSource::Simulated,
        });
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "USDC/USDT".into(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel::new(dec!(0.9999), dec!(100_000))],
            asks: vec![PriceLevel::new(dec!(1.0001), dec!(100_000))],
            timestamp_ms: now_ms,
            sequence: 1,
            source: FeedSource::Simulated,
        });
        hub.attach_market_store(store);
        let mut rx = hub.subscribe();
        hub.ingest_raw_ws_frame(ExchangeId::Binance, "bn-sub-01", bn_bnb_fee);
        let priced_evt = rx.try_recv().expect("priced BNB fee event");
        match priced_evt {
            PrivateUserStreamEvent::OrderUpdate { fee_usd, .. } => {
                assert_eq!(fee_usd, dec!(6.41));
            }
            _ => panic!("expected OrderUpdate"),
        }

        // Hyperliquid rejected status with sz=0 & origSz=10 MUST report filled_qty = 0, NEVER 10!
        // And Hyperliquid orderUpdates MUST NOT leak 50bps limitPx into avg_fill_price!
        let hl_rej = r#"{"channel":"orderUpdates","data":[{"order":{"coin":"SOL","oid":777124,"cloid":"0xabcd","origSz":"10.0","sz":"0.0","limitPx":"185.4"},"status":"badAloPxRejected","statusTimestamp":1765000003000}]}"#;
        let hl_rej_evts = parse_private_ws_message(ExchangeId::Hyperliquid, "hl-sub-01", hl_rej);
        match &hl_rej_evts[0] {
            PrivateUserStreamEvent::OrderUpdate {
                filled_qty,
                avg_fill_price,
                is_terminal,
                ..
            } => {
                assert_eq!(*filled_qty, Decimal::ZERO);
                assert_eq!(*avg_fill_price, Decimal::ZERO);
                assert!(*is_terminal);
            }
            _ => panic!("expected Hyperliquid rejected OrderUpdate"),
        }

        let hl_upd_filled = r#"{"channel":"orderUpdates","data":[{"order":{"coin":"BTC","oid":777199,"cloid":"0xabcd","origSz":"1.0","sz":"0.0","limitPx":"95475.0"},"status":"filled","statusTimestamp":1765000003100}]}"#;
        let hl_upd_evts =
            parse_private_ws_message(ExchangeId::Hyperliquid, "hl-sub-01", hl_upd_filled);
        match &hl_upd_evts[0] {
            PrivateUserStreamEvent::OrderUpdate { avg_fill_price, .. } => {
                assert_eq!(
                    *avg_fill_price,
                    Decimal::ZERO,
                    "Hyperliquid orderUpdates 50bps slippage limitPx MUST NOT pollute avg_fill_price"
                );
            }
            _ => panic!("expected Hyperliquid OrderUpdate"),
        }

        // Hyperliquid cloid bidirectional translation + live userFills TradeFill parsing
        hub.register_cloid_mapping(
            "orig-hl-order-99",
            "0x1234567890abcdef1234567890abcdef",
            now_ms,
        );
        let hl_fills = r#"{"channel":"userFills","data":{"isSnapshot":false,"fills":[{"tid":90123,"coin":"SOL","oid":777125,"cloid":"0x1234567890abcdef1234567890abcdef","side":"B","px":"185.5","sz":"4.0","fee":"0.25","feeToken":"USDC","time":1765000004000}]}}"#;
        hub.ingest_raw_ws_frame(ExchangeId::Hyperliquid, "hl-sub-01", hl_fills);
        let fill_evt = rx.try_recv().expect("hl userFills event");
        match fill_evt {
            PrivateUserStreamEvent::TradeFill {
                trade_id,
                client_order_id,
                fill_qty,
                fill_price,
                fee_usd,
                ..
            } => {
                assert_eq!(trade_id, "90123");
                assert_eq!(client_order_id, "orig-hl-order-99");
                assert_eq!(fill_qty, dec!(4));
                assert_eq!(fill_price, dec!(185.5));
                assert_eq!(fee_usd, dec!(0.25));
            }
            other => panic!("expected Hyperliquid userFills TradeFill, got {:?}", other),
        }

        // Hotcoin Spot & Perp real payload formats (numeric IDs, array data, numeric/string decimals, integer statuses)
        let hc_perp_order = r#"{"biz":"perpetual","type":"order","data":[{"id":192837465,"clientOid":"clhcperp01","contractCode":"btc_usdt","side":"open_long","price":95010.5,"avgPrice":"95002.0","amount":0.5,"filledAmount":0.5,"fees":"0.285","status":2,"mtime":1765000005000}]}"#;
        let hc_perp_evts = parse_private_ws_message(ExchangeId::Hotcoin, "hc-sub-01", hc_perp_order);
        assert_eq!(hc_perp_evts.len(), 1);
        match &hc_perp_evts[0] {
            PrivateUserStreamEvent::OrderUpdate {
                symbol,
                instrument,
                client_order_id,
                exchange_order_id,
                filled_qty,
                avg_fill_price,
                fee_usd,
                is_terminal,
                ..
            } => {
                assert_eq!(symbol, "BTC/USDT");
                assert_eq!(*instrument, InstrumentType::Perp);
                assert_eq!(client_order_id, "clhcperp01");
                assert_eq!(exchange_order_id, "192837465");
                assert_eq!(*filled_qty, dec!(0.5));
                assert_eq!(*avg_fill_price, dec!(95002.0));
                assert_eq!(*fee_usd, dec!(0.285));
                assert!(*is_terminal);
            }
            other => panic!("expected Hotcoin Perp OrderUpdate, got {:?}", other),
        }

        // Hotcoin Spot Buy trade push without explicit feeCurrency derives base asset BTC ($95, NOT $0.001!)
        let hc_spot_trade = r#"{"ch":"spot.trade","tick":{"id":88776655,"tradeId":332211,"clientOrderId":"clhcspotbuy","symbol":"btc_usdt","type":"buy","dealPrice":95000,"dealAmount":"1.0","fees":0.001,"createdAt":1765000006}}"#;
        let hc_spot_evts = parse_private_ws_message(ExchangeId::Hotcoin, "hc-sub-01", hc_spot_trade);
        assert_eq!(hc_spot_evts.len(), 1);
        match &hc_spot_evts[0] {
            PrivateUserStreamEvent::TradeFill {
                trade_id,
                exchange_order_id,
                client_order_id,
                instrument,
                fill_qty,
                fill_price,
                fee_usd,
                fee_asset,
                timestamp_ms,
                ..
            } => {
                assert_eq!(trade_id, "332211");
                assert_eq!(exchange_order_id, "88776655");
                assert_eq!(client_order_id, "clhcspotbuy");
                assert_eq!(*instrument, InstrumentType::Spot);
                assert_eq!(*fill_qty, dec!(1));
                assert_eq!(*fill_price, dec!(95000));
                assert_eq!(fee_asset.as_deref(), Some("BTC"));
                assert_eq!(*fee_usd, dec!(95));
                assert_eq!(*timestamp_ms, 1_765_000_006_000);
            }
            other => panic!("expected Hotcoin Spot TradeFill, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn binance_listen_key_put_detects_1125_expiry_and_watchdog_breaks_silent_socket() {
        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = http_listener.accept().await {
                let mut buf = [0u8; 2048];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req_str = String::from_utf8_lossy(&buf[..n]);
                let (status_line, body) = if req_str.starts_with("PUT ") {
                    (
                        "HTTP/1.1 400 Bad Request",
                        r#"{"code":-1125,"msg":"This listenKey does not exist."}"#,
                    )
                } else {
                    ("HTTP/1.1 200 OK", r#"{"listenKey":"lk-test-01"}"#)
                };
                let resp = format!(
                    "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let http = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let put_outcome = keepalive_binance_listen_key(
            &http,
            &format!("http://{http_addr}/fapi/v1/listenKey?listenKey=expired"),
            "bn-k",
        )
        .await;
        assert!(
            matches!(put_outcome, ListenKeyKeepaliveOutcome::ExpiredOrInvalid(_)),
            "Binance -1125 PUT response must trigger immediate listenKey renewal: {:?}",
            put_outcome
        );

        let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = ws_listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = ws_listener.accept().await {
                if let Ok(mut ws) = accept_async(tcp).await {
                    let frame = r#"{"e":"ORDER_TRADE_UPDATE","E":1765000009000,"o":{"s":"ETHUSDT","c":"cl-live-ws-1","i":9001,"X":"FILLED","z":"0.5","ap":"3200.0","n":"0.64","N":"USDT"}}"#;
                    let _ = ws.send(Message::Text(frame.to_string())).await;
                    // Hold half-open silently without sending any more frames
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
        });

        let mut cfg = SystemConfig {
            feed_mode: FeedMode::Live,
            ..Default::default()
        };
        cfg.exchanges.binance.enabled = true;
        cfg.exchanges.binance.spot_rest_url = format!("http://{}", http_addr);
        cfg.exchanges.binance.perp_rest_url = format!("http://{}", http_addr);
        cfg.exchanges.binance.spot_ws_url = format!("ws://{}", ws_addr);
        cfg.exchanges.binance.perp_ws_url = format!("ws://{}", ws_addr);
        for ep in [
            &mut cfg.exchanges.okx,
            &mut cfg.exchanges.bybit,
            &mut cfg.exchanges.astralx,
            &mut cfg.exchanges.hotcoin,
            &mut cfg.exchanges.hyperliquid,
        ] {
            ep.enabled = false;
        }

        let cred = SubAccountCredential {
            account_id: "bn-live-sub".into(),
            exchange: ExchangeId::Binance,
            is_testnet: false,
            api_key: "bn-k".into(),
            api_secret: "bn-s".into(),
            passphrase: String::new(),
            clock_offset_ms: 0,
        };
        let hub = PrivateUserStreamHub::default();
        let mut rx = hub.subscribe();
        let (sd_tx, mut sd_rx) = watch::channel(false);

        // Verify read-timeout watchdog breaks silent TCP half-open session AND reconnect emits StreamResyncRequired
        let session_err = run_binance_listen_key_session(
            &http,
            &hub,
            &cred,
            &cfg.exchanges.binance,
            InstrumentType::Perp,
            1, // reconnect_epoch = 1 -> must publish StreamResyncRequired
            Duration::from_millis(250),
            &mut sd_rx,
        )
        .await
        .expect_err("watchdog must terminate silent half-open WS");
        assert!(session_err.to_string().contains("watchdog timed out"));

        let resync_evt = rx.try_recv().expect("StreamResyncRequired on reconnect");
        assert!(matches!(
            resync_evt,
            PrivateUserStreamEvent::StreamResyncRequired {
                exchange: ExchangeId::Binance,
                ..
            }
        ));
        let fill_evt = rx.try_recv().expect("OrderUpdate frame");
        match fill_evt {
            PrivateUserStreamEvent::OrderUpdate {
                account_id,
                client_order_id,
                filled_qty,
                ..
            } => {
                assert_eq!(account_id, "bn-live-sub");
                assert_eq!(client_order_id, "cl-live-ws-1");
                assert_eq!(filled_qty, dec!(0.5));
            }
            other => panic!("expected OrderUpdate, got {:?}", other),
        }
        let _ = sd_tx.send(true);
    }

    #[tokio::test]
    async fn r2_pinned_select_fires_40ms_keepalive_and_65ms_watchdog_despite_15ms_pings() {
        use std::sync::atomic::AtomicUsize;

        let put_count = Arc::new(AtomicUsize::new(0));
        let ws_ping_count = Arc::new(AtomicUsize::new(0));

        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let put_count_srv = Arc::clone(&put_count);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = http_listener.accept().await {
                let mut buf = [0u8; 2048];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req_str = String::from_utf8_lossy(&buf[..n]);
                let body = if req_str.starts_with("PUT ") {
                    put_count_srv.fetch_add(1, Ordering::SeqCst);
                    "{}"
                } else {
                    r#"{"listenKey":"lk-r2-pinned"}"#
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = tokio::io::AsyncWriteExt::shutdown(&mut stream).await;
            }
        });

        // 模拟跨国半开静默对端：完成 WS 握手后直接降级到底层裸 TcpStream 只读吸收客户端 15ms Ping 帧（0x89），
        // 彻底绕开 tungstenite 协议栈在 `ws.next()` 内部自动回发 Pong 帧的副作用，100% 还原真实静默死连接！
        let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = ws_listener.local_addr().unwrap();
        let ws_ping_srv = Arc::clone(&ws_ping_count);
        tokio::spawn(async move {
            while let Ok((tcp, _)) = ws_listener.accept().await {
                let ping_counter = Arc::clone(&ws_ping_srv);
                if let Ok(mut ws) = accept_async(tcp).await {
                    let raw_tcp = ws.get_mut();
                    let mut raw_buf = [0u8; 256];
                    while let Ok(n) = raw_tcp.read(&mut raw_buf).await {
                        if n == 0 {
                            break;
                        }
                        let pings = raw_buf[..n].iter().filter(|&&b| b == 0x89).count();
                        if pings > 0 {
                            ping_counter.fetch_add(pings, Ordering::SeqCst);
                        }
                    }
                }
            }
        });

        let http = Client::builder()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let mut ep = SystemConfig::default().exchanges.binance;
        ep.enabled = true;
        ep.spot_rest_url = format!("http://{}", http_addr);
        ep.perp_rest_url = format!("http://{}", http_addr);
        ep.spot_ws_url = format!("ws://{}", ws_addr);
        ep.perp_ws_url = format!("ws://{}", ws_addr);
        let cred = SubAccountCredential {
            account_id: "bn-r2-watchdog".into(),
            exchange: ExchangeId::Binance,
            is_testnet: false,
            api_key: "bn-k".into(),
            api_secret: "bn-s".into(),
            passphrase: String::new(),
            clock_offset_ms: 0,
        };
        let hub = PrivateUserStreamHub::default();
        let (_sd_tx, mut sd_rx) = watch::channel(false);

        // ping = 15ms < keepalive = 40ms < read_timeout = 65ms
        let timers = BinanceListenKeySessionTimers {
            ping_interval: Duration::from_millis(15),
            keepalive_interval: Duration::from_millis(40),
            fast_retry_interval: Duration::from_millis(20),
            read_timeout: Duration::from_millis(65),
        };
        let started = tokio::time::Instant::now();
        let res = tokio::time::timeout(
            Duration::from_millis(600),
            run_binance_listen_key_session_with_timers(
                &http,
                &hub,
                &cred,
                &ep,
                InstrumentType::Perp,
                0,
                timers,
                &mut sd_rx,
            ),
        )
        .await
        .expect("pinned select! watchdog must fire at ~65ms and NEVER starve behind 15ms pings");
        let elapsed = started.elapsed();
        let err = res.expect_err("silent socket must exit via 65ms read watchdog");
        assert!(
            err.to_string().contains("watchdog timed out"),
            "unexpected session error: {}",
            err
        );
        assert!(
            elapsed >= Duration::from_millis(55) && elapsed < Duration::from_millis(450),
            "watchdog elapsed {:?} out of expected [55ms, 450ms) window",
            elapsed
        );
        assert!(
            ws_ping_count.load(Ordering::SeqCst) >= 2,
            "15ms ping must have fired multiple times before 65ms watchdog (actual={})",
            ws_ping_count.load(Ordering::SeqCst)
        );
        assert_eq!(
            put_count.load(Ordering::SeqCst),
            1,
            "40ms PUT listenKey keepalive must fire exactly once between 15ms pings and 65ms watchdog"
        );
    }

    #[test]
    fn r3_hyperliquid_at_spot_index_ws_and_same_frame_cum_filled_qty_parsed_accurately() {
        crate::execution::venues::hyperliquid::cache_hyperliquid_spot_meta(
            &json!({
                "tokens": [
                    { "index": 0, "name": "USDC", "szDecimals": 8 },
                    { "index": 150, "name": "HYPE", "szDecimals": 2 }
                ],
                "universe": [
                    { "index": 107, "tokens": [150, 0] }
                ]
            }),
            true,
        );
        let hl_spot_upd = r#"{"channel":"orderUpdates","data":[{"order":{"coin":"@107","oid":991122,"cloid":"0x1111","origSz":"25.0","sz":"15.0","limitPx":"28.5"},"status":"open","statusTimestamp":1765000010000}]}"#;
        let upd_evts =
            parse_private_ws_message(ExchangeId::Hyperliquid, "hl-spot-01", hl_spot_upd);
        assert_eq!(upd_evts.len(), 1);
        match &upd_evts[0] {
            PrivateUserStreamEvent::OrderUpdate {
                symbol,
                instrument,
                filled_qty,
                ..
            } => {
                assert_eq!(symbol, "HYPE/USDC");
                assert_eq!(*instrument, InstrumentType::Spot);
                assert_eq!(*filled_qty, dec!(10));
            }
            other => panic!("expected Hyperliquid Spot OrderUpdate, got {:?}", other),
        }

        let hl_spot_fill = r#"{"channel":"userFills","data":{"isSnapshot":false,"fills":[{"tid":776655,"coin":"@107","oid":991122,"cloid":"0x1111","side":"B","px":"28.4","sz":"10.0","fee":"0.01","feeToken":"HYPE","time":1765000010005}]}}"#;
        let fill_evts =
            parse_private_ws_message(ExchangeId::Hyperliquid, "hl-spot-01", hl_spot_fill);
        assert_eq!(fill_evts.len(), 1);
        match &fill_evts[0] {
            PrivateUserStreamEvent::TradeFill {
                symbol,
                instrument,
                fill_qty,
                fee_usd,
                ..
            } => {
                assert_eq!(symbol, "HYPE/USDC");
                assert_eq!(*instrument, InstrumentType::Spot);
                assert_eq!(*fill_qty, dec!(10));
                assert_eq!(*fee_usd, dec!(0.284));
            }
            other => panic!("expected Hyperliquid Spot TradeFill, got {:?}", other),
        }

        // 未命中缓存的未知 `@99999` 索引也必须严格判定为 `InstrumentType::Spot`（绝不误判为 `Perp`）
        let hl_uncached_spot = r#"{"channel":"orderUpdates","data":[{"order":{"coin":"@99999","oid":991123,"cloid":"0x2222","origSz":"5.0","sz":"5.0","limitPx":"1.2"},"status":"open","statusTimestamp":1765000010010}]}"#;
        let uncached_evts =
            parse_private_ws_message(ExchangeId::Hyperliquid, "hl-spot-01", hl_uncached_spot);
        match &uncached_evts[0] {
            PrivateUserStreamEvent::OrderUpdate {
                symbol, instrument, ..
            } => {
                assert_eq!(symbol, "@99999/USDC");
                assert_eq!(*instrument, InstrumentType::Spot);
            }
            other => panic!("expected Spot OrderUpdate, got {:?}", other),
        }

        // Bybit `execution` 帧自动提取 `orderQty - leavesQty` 作为同帧 `cum_filled_qty`
        let bybit_exec = r#"{"topic":"execution","data":[{"category":"linear","symbol":"BTCUSDT","orderId":"bb-ord-1","orderLinkId":"bb-cid-1","execId":"bb-exec-2","execType":"Trade","side":"Buy","execPrice":"95000","execQty":"0.3","orderQty":"1.0","leavesQty":"0.4","execFee":"1.14","feeCurrency":"USDT","execTime":"1765000012000"}]}"#;
        let bb_evts = parse_private_ws_message(ExchangeId::Bybit, "bb-sub-01", bybit_exec);
        match &bb_evts[0] {
            PrivateUserStreamEvent::TradeFill {
                fill_qty,
                cum_filled_qty,
                is_terminal,
                ..
            } => {
                assert_eq!(*fill_qty, dec!(0.3));
                assert_eq!(*cum_filled_qty, Some(dec!(0.6)));
                assert!(!*is_terminal);
            }
            other => panic!("expected Bybit TradeFill, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn binance_spot_ws_api_user_data_stream_subscribes_with_hmac_and_unwraps_events() {
        let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = ws_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (tcp, _) = ws_listener.accept().await.unwrap();
            let mut ws = accept_async(tcp).await.unwrap();
            let msg = ws.next().await.unwrap().unwrap();
            let txt = msg.into_text().unwrap();
            let req: Value = serde_json::from_str(&txt).unwrap();
            assert_eq!(req["method"], "userDataStream.subscribe.signature");
            let params = &req["params"];
            let api_key = params["apiKey"].as_str().unwrap();
            let recv_window = params["recvWindow"].as_i64().unwrap();
            let ts = params["timestamp"].as_i64().unwrap();
            let expected_query = format!(
                "apiKey={}&recvWindow={}&timestamp={}",
                api_key, recv_window, ts
            );
            let expected_sig =
                crate::execution::live::sign_binance_query("bn-spot-sec", &expected_query);
            assert_eq!(params["signature"].as_str(), Some(expected_sig.as_str()));

            let ok_reply = json!({
                "id": req["id"],
                "status": 200,
                "result": { "subscriptionId": 3 }
            });
            ws.send(Message::Text(ok_reply.to_string())).await.unwrap();

            let exec_frame = r#"{"subscriptionId":3,"event":{"e":"executionReport","E":1765000010000,"s":"BTCUSDT","c":"spot-cl-9","S":"BUY","X":"FILLED","i":55501,"l":"0.02","z":"0.02","L":"96000.0","Z":"1920.0","n":"1.92","N":"USDT","t":777}}"#;
            ws.send(Message::Text(exec_frame.to_string())).await.unwrap();
            let bal_frame = r#"{"subscriptionId":3,"event":{"e":"outboundAccountPosition","E":1765000010005,"B":[{"a":"USDT","f":"808.25","l":"0"}]}}"#;
            ws.send(Message::Text(bal_frame.to_string())).await.unwrap();
            let term_frame = r#"{"subscriptionId":3,"event":{"e":"eventStreamTerminated","E":1765000010010}}"#;
            ws.send(Message::Text(term_frame.to_string())).await.unwrap();
        });

        let mut ep = SystemConfig::default().exchanges.binance;
        ep.enabled = true;
        ep.spot_ws_url = format!("ws://{}", ws_addr);
        let cred = SubAccountCredential {
            account_id: "bn-spot-sub".into(),
            exchange: ExchangeId::Binance,
            is_testnet: false,
            api_key: "bn-spot-key".into(),
            api_secret: "bn-spot-sec".into(),
            passphrase: String::new(),
            clock_offset_ms: 0,
        };
        let hub = PrivateUserStreamHub::default();
        let mut rx = hub.subscribe();
        let (_sd_tx, mut sd_rx) = watch::channel(false);

        let err = run_binance_spot_ws_api_session(
            &hub,
            &cred,
            &ep,
            1,
            Duration::from_secs(2),
            &mut sd_rx,
        )
        .await
        .expect_err("eventStreamTerminated must end session for reconnect");
        assert!(err.to_string().contains("terminated"));

        assert!(matches!(
            rx.try_recv().unwrap(),
            PrivateUserStreamEvent::StreamResyncRequired {
                exchange: ExchangeId::Binance,
                instrument: Some(InstrumentType::Spot),
                ..
            }
        ));
        match rx.try_recv().unwrap() {
            PrivateUserStreamEvent::TradeFill {
                symbol,
                instrument,
                fill_qty,
                fill_price,
                ..
            } => {
                assert_eq!(instrument, InstrumentType::Spot);
                assert_eq!(symbol, "BTC/USDT");
                assert_eq!(fill_qty, dec!(0.02));
                assert_eq!(fill_price, dec!(96000));
            }
            other => panic!("expected Spot TradeFill, got {:?}", other),
        }
        match rx.try_recv().unwrap() {
            PrivateUserStreamEvent::BalanceDelta {
                asset, wallet_free, ..
            } => {
                assert_eq!(asset, "USDT");
                assert_eq!(wallet_free, dec!(808.25));
            }
            other => panic!("expected BalanceDelta, got {:?}", other),
        }
    }
}
