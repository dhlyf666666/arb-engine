//! 六大交易所私有实时账户流（Private User Data WebSocket Streams）统一协议解析、连接守护与事件总线：
//! 将 Binance（`listenKey` 生命周期保活 + `executionReport` / `ORDER_TRADE_UPDATE` / `ACCOUNT_UPDATE`）、
//! OKX（`/ws/v5/private` HMAC 登录 + `orders` / `positions` / `account`）、
//! Bybit（`/v5/private` HMAC 鉴权 + `order` / `execution` / `position` / `wallet`）、
//! Hyperliquid（`orderUpdates` / `userFills`）、AstralX 与 Hotcoin 的毫秒级私有推送统一归一化为 `PrivateUserStreamEvent`，
//! 结合 `MarketStore` 实时汇率折算非美元手续费币种，并支持 `0x...` `cloid` 到原始 `client_order_id` 的双向映射。

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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
use crate::execution::venues::hyperliquid_signer::{normalize_eth_address, HyperliquidEip712Signer};
use crate::execution::venues::normalize_compact_quote_symbol;
use crate::execution::venues::okx::sign_okx_request;
use crate::execution::venues::vault::{CredentialVault, SubAccountCredential};
use crate::market::connect_low_latency_ws;
use crate::market::hotcoin::decode_hotcoin_ws_bytes;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::types::{split_symbol, ExchangeId, InstrumentType};

type HmacSha256 = Hmac<Sha256>;

const PRIVATE_WS_SUPERVISOR_POLL_SECS: u64 = 3;
const PRIVATE_WS_PING_SECS: u64 = 15;
const BINANCE_LISTEN_KEY_KEEPALIVE_SECS: u64 = 1_500;
const CLOID_ALIAS_PRUNE_WATERMARK: usize = 1_024;
const CLOID_ALIAS_TTL_MS: i64 = 600_000;

fn from_exchange_symbol(
    _exchange: ExchangeId,
    raw_sym: &str,
    _instrument: InstrumentType,
) -> Option<String> {
    if raw_sym.contains('/') {
        return Some(raw_sym.to_uppercase());
    }
    let cleaned = raw_sym
        .trim()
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

/// 归一化后的私有 WebSocket 实时账户/订单/仓位增量事件。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PrivateUserStreamEvent {
    /// 订单生命周期与累计成交增量推送（毫秒级驱动 `OrderFsm` 状态跃迁）。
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
}

/// 进程内多生产者私有账户实时流事件广播中心（无锁扇出至 `OrderFsmRegistry`、`LiveRestExecutor` 与 `AccountPortfolio`）。
#[derive(Clone)]
pub struct PrivateUserStreamHub {
    tx: broadcast::Sender<PrivateUserStreamEvent>,
    catalog: Arc<RwLock<Option<InstrumentCatalog>>>,
    store: Arc<RwLock<Option<MarketStore>>>,
    cloid_to_client_id: Arc<DashMap<String, (String, i64)>>,
    client_id_to_cloid: Arc<DashMap<String, (String, i64)>>,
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
        if self.cloid_to_client_id.len() >= CLOID_ALIAS_PRUNE_WATERMARK {
            self.cloid_to_client_id
                .retain(|_, (_, ts)| now_ms.saturating_sub(*ts) <= CLOID_ALIAS_TTL_MS);
            self.client_id_to_cloid
                .retain(|_, (_, ts)| now_ms.saturating_sub(*ts) <= CLOID_ALIAS_TTL_MS);
        }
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

    /// 返回因缺乏实时行情而触发故障闭合（Fail-Closed）的非美元手续费事件累计次数。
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

    /// 向所有下游订阅者广播单条归一化私有账户事件。
    pub fn publish(&self, mut event: PrivateUserStreamEvent) {
        if let PrivateUserStreamEvent::OrderUpdate {
            exchange: ExchangeId::Hyperliquid,
            ref mut client_order_id,
            ..
        } = event
        {
            *client_order_id = self.resolve_client_order_id(client_order_id);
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
        let cat_opt = self.catalog.read().clone();
        let store_opt = self.store.read().clone();
        let events = parse_private_ws_message_with_context(
            exchange,
            account_id,
            raw_json,
            cat_opt.as_ref(),
            store_opt.as_ref(),
            Some(&self.unpriced_fee_events),
        );
        let count = events.len();
        for ev in events {
            self.publish(ev);
        }
        count
    }
}

fn dec_field(v: &Value, key: &str) -> Decimal {
    match v.get(key) {
        Some(Value::String(s)) => Decimal::from_str(s.trim()).unwrap_or(Decimal::ZERO),
        Some(Value::Number(n)) => Decimal::from_str(&n.to_string()).unwrap_or(Decimal::ZERO),
        _ => Decimal::ZERO,
    }
}

fn is_terminal_venue_status(status_upper: &str) -> bool {
    matches!(
        status_upper,
        "FILLED"
            | "CANCELED"
            | "CANCELLED"
            | "PARTIALLYFILLEDCANCELED"
            | "REJECTED"
            | "EXPIRED"
            | "EXPIRED_IN_MATCH"
            | "DEACTIVATED"
            | "CLOSED"
    )
}

/// 严格故障闭合（Fail-Closed）将任意币种手续费折算为 USD：
/// - 稳定币或同交易对基础币（带有效成交均价）直接精确换算；
/// - 第三方抵扣币（如 `BNB`、`OKB`）通过 `MarketStore::estimate_usd_price_at` 实时折算；
/// - 若存在非零非美元手续费但行情未水合，返回 `None` 触发上层计数告警，严禁静默伪装成无手续费。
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
    let Some(asset_raw) = fee_asset.map(str::trim).filter(|s| !s.is_empty()) else {
        return Some(clean_fee);
    };
    let asset_up = asset_raw.to_ascii_uppercase();
    if matches!(asset_up.as_str(), "USDT" | "FDUSD" | "BUSD" | "USD") {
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
            if matches!(quote_up.as_str(), "USDT" | "FDUSD" | "BUSD" | "USD") {
                return Some((clean_fee * fill_price).normalize());
            }
            if quote_up == "USDC" {
                let rate = store.and_then(|s| s.try_usdc_to_usdt_rate_at(now_ms))?;
                return Some((clean_fee * fill_price * rate).normalize());
            }
            if let Some(q_usd) = store.and_then(|s| s.estimate_usd_price_at(&quote_up, now_ms)) {
                return Some((clean_fee * fill_price * q_usd).normalize());
            }
        }
    }
    store
        .and_then(|s| s.estimate_usd_price_at(&asset_up, now_ms))
        .filter(|&px| px > Decimal::ZERO)
        .map(|px| (clean_fee * px).normalize())
}

struct FeeConvertContext<'a> {
    store: Option<&'a MarketStore>,
    unpriced_counter: Option<&'a AtomicU64>,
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
                    "Private WS received non-USD fee asset without live MarketStore quote (Fail-Closed flagged)"
                );
                Decimal::ZERO
            }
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
    let Ok(val) = serde_json::from_str::<Value>(raw_json) else {
        return Vec::new();
    };
    let fee_ctx = FeeConvertContext {
        store,
        unpriced_counter,
        now_ms: Utc::now().timestamp_millis(),
    };
    match exchange {
        ExchangeId::Binance => parse_binance_user_ws(account_id, &val, &fee_ctx),
        ExchangeId::Okx => parse_okx_user_ws(account_id, &val, catalog, &fee_ctx),
        ExchangeId::Bybit => parse_bybit_user_ws(account_id, &val, &fee_ctx),
        ExchangeId::Hyperliquid => parse_hyperliquid_user_ws(account_id, &val, &fee_ctx),
        ExchangeId::Astralx | ExchangeId::Hotcoin => {
            parse_generic_cex_user_ws(exchange, account_id, &val, catalog, &fee_ctx)
        }
    }
}

fn parse_binance_user_ws(
    account_id: &str,
    v: &Value,
    fee_ctx: &FeeConvertContext<'_>,
) -> Vec<PrivateUserStreamEvent> {
    let mut out = Vec::new();
    let now_ms = fee_ctx.now_ms;
    let evt_type = v["e"].as_str().unwrap_or_default();
    match evt_type {
        "executionReport" => {
            let raw_sym = v["s"].as_str().unwrap_or_default();
            let symbol = from_exchange_symbol(ExchangeId::Binance, raw_sym, InstrumentType::Spot)
                .unwrap_or_else(|| raw_sym.to_string());
            let status_up = v["X"].as_str().unwrap_or_default().to_uppercase();
            let filled = dec_field(v, "z");
            let cum_quote = dec_field(v, "Z");
            let avg_px = if filled > Decimal::ZERO && cum_quote > Decimal::ZERO {
                (cum_quote / filled).normalize()
            } else {
                dec_field(v, "L")
            };
            let orig_cl_id = v["C"].as_str().unwrap_or_default();
            let cl_id = if !orig_cl_id.is_empty() {
                orig_cl_id
            } else {
                v["c"].as_str().unwrap_or_default()
            };
            let fee_usd = fee_ctx.resolve_fee_usd(
                dec_field(v, "n"),
                v.get("N").and_then(Value::as_str),
                &symbol,
                avg_px,
            );
            out.push(PrivateUserStreamEvent::OrderUpdate {
                account_id: account_id.to_string(),
                exchange: ExchangeId::Binance,
                symbol,
                instrument: InstrumentType::Spot,
                client_order_id: cl_id.to_string(),
                exchange_order_id: v["i"]
                    .as_i64()
                    .map(|n| n.to_string())
                    .or_else(|| v["i"].as_str().map(str::to_string))
                    .unwrap_or_default(),
                venue_status: status_up.clone(),
                filled_qty: filled,
                avg_fill_price: avg_px,
                fee_usd,
                is_terminal: is_terminal_venue_status(&status_up),
                timestamp_ms: v["E"].as_i64().unwrap_or(now_ms),
            });
        }
        "ORDER_TRADE_UPDATE" => {
            let o = &v["o"];
            let raw_sym = o["s"].as_str().unwrap_or_default();
            let symbol = from_exchange_symbol(ExchangeId::Binance, raw_sym, InstrumentType::Perp)
                .unwrap_or_else(|| raw_sym.to_string());
            let status_up = o["X"].as_str().unwrap_or_default().to_uppercase();
            let ap = dec_field(o, "ap");
            let avg_px = if ap > Decimal::ZERO {
                ap
            } else {
                dec_field(o, "L")
            };
            let fee_usd = fee_ctx.resolve_fee_usd(
                dec_field(o, "n"),
                o.get("N").and_then(Value::as_str),
                &symbol,
                avg_px,
            );
            out.push(PrivateUserStreamEvent::OrderUpdate {
                account_id: account_id.to_string(),
                exchange: ExchangeId::Binance,
                symbol,
                instrument: InstrumentType::Perp,
                client_order_id: o["c"].as_str().unwrap_or_default().to_string(),
                exchange_order_id: o["i"]
                    .as_i64()
                    .map(|n| n.to_string())
                    .or_else(|| o["i"].as_str().map(str::to_string))
                    .unwrap_or_default(),
                venue_status: status_up.clone(),
                filled_qty: dec_field(o, "z"),
                avg_fill_price: avg_px,
                fee_usd,
                is_terminal: is_terminal_venue_status(&status_up),
                timestamp_ms: v["E"].as_i64().unwrap_or(now_ms),
            });
        }
        "outboundAccountPosition" => {
            let ts = v["E"].as_i64().unwrap_or(now_ms);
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
    let ts = v["E"].as_i64().unwrap_or(now_ms);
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
                let fee_usd = fee_ctx.resolve_fee_usd(
                    dec_field(row, "fee"),
                    row.get("feeCcy").and_then(Value::as_str),
                    &symbol,
                    avg_px,
                );
                let state_up = row["state"].as_str().unwrap_or_default().to_uppercase();
                let is_term = matches!(state_up.as_str(), "FILLED" | "CANCELED" | "MMP_CANCELED");
                out.push(PrivateUserStreamEvent::OrderUpdate {
                    account_id: account_id.to_string(),
                    exchange: ExchangeId::Okx,
                    symbol,
                    instrument,
                    client_order_id: row["clOrdId"].as_str().unwrap_or_default().to_string(),
                    exchange_order_id: row["ordId"].as_str().unwrap_or_default().to_string(),
                    venue_status: state_up,
                    filled_qty,
                    avg_fill_price: avg_px,
                    fee_usd,
                    is_terminal: is_term,
                    timestamp_ms: row["uTime"]
                        .as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(now_ms),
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
            let fee_usd = fee_ctx.resolve_fee_usd(
                dec_field(row, "cumExecFee"),
                row.get("feeCurrency")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty()),
                &symbol,
                avg_px,
            );
            out.push(PrivateUserStreamEvent::OrderUpdate {
                account_id: account_id.to_string(),
                exchange: ExchangeId::Bybit,
                symbol,
                instrument,
                client_order_id: row["orderLinkId"].as_str().unwrap_or_default().to_string(),
                exchange_order_id: row["orderId"].as_str().unwrap_or_default().to_string(),
                venue_status: status_up.clone(),
                filled_qty: dec_field(row, "cumExecQty"),
                avg_fill_price: avg_px,
                fee_usd,
                is_terminal: is_terminal_venue_status(&status_up),
                timestamp_ms: row["updatedTime"]
                    .as_str()
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(now_ms),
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
        let order_qty = dec_field(row, "orderQty");
        let has_leaves = row.get("leavesQty").is_some();
        let leaves_qty = dec_field(row, "leavesQty");
        let cum_filled = if order_qty > Decimal::ZERO && has_leaves && order_qty >= leaves_qty {
            (order_qty - leaves_qty).max(exec_qty)
        } else {
            exec_qty
        };
        if cum_filled <= Decimal::ZERO {
            continue;
        }
        let exec_px = dec_field(row, "execPrice");
        let fee_usd = fee_ctx.resolve_fee_usd(
            dec_field(row, "execFee"),
            row.get("feeCurrency")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty()),
            &symbol,
            exec_px,
        );
        let is_full = has_leaves && order_qty > Decimal::ZERO && leaves_qty.is_zero();
        out.push(PrivateUserStreamEvent::OrderUpdate {
            account_id: account_id.to_string(),
            exchange: ExchangeId::Bybit,
            symbol,
            instrument,
            client_order_id: row["orderLinkId"].as_str().unwrap_or_default().to_string(),
            exchange_order_id: row["orderId"].as_str().unwrap_or_default().to_string(),
            venue_status: if is_full { "FILLED" } else { "PARTIALLY_FILLED" }.to_string(),
            filled_qty: cum_filled,
            avg_fill_price: exec_px,
            fee_usd,
            is_terminal: is_full,
            timestamp_ms: row["execTime"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(fee_ctx.now_ms),
        });
    }
}

fn parse_hyperliquid_user_ws(
    account_id: &str,
    v: &Value,
    fee_ctx: &FeeConvertContext<'_>,
) -> Vec<PrivateUserStreamEvent> {
    let mut out = Vec::new();
    let now_ms = fee_ctx.now_ms;
    let channel = v["channel"].as_str().unwrap_or_default();
    if channel == "orderUpdates" {
        if let Some(arr) = v["data"].as_array() {
            for item in arr {
                let ord = &item["order"];
                let coin = ord["coin"].as_str().unwrap_or_default();
                let (symbol, instrument) = normalize_hl_ws_coin(coin);
                let orig_sz = dec_field(ord, "origSz");
                let rem_sz = dec_field(ord, "sz");
                let status_up = item["status"].as_str().unwrap_or_default().to_uppercase();
                // 必须在 `orig_sz - rem_sz` 之前检查拒单/无成交撤单状态，严防 `sz=0` 的拒单被算作 100% 满额成交！
                let filled = compute_hl_order_filled_qty(&status_up, orig_sz, rem_sz);
                let is_term = !matches!(status_up.as_str(), "OPEN" | "RESTING" | "TRIGGERED" | "");
                out.push(PrivateUserStreamEvent::OrderUpdate {
                    account_id: account_id.to_string(),
                    exchange: ExchangeId::Hyperliquid,
                    symbol,
                    instrument,
                    client_order_id: ord["cloid"].as_str().unwrap_or_default().to_string(),
                    exchange_order_id: ord["oid"]
                        .as_u64()
                        .map(|n| n.to_string())
                        .unwrap_or_default(),
                    venue_status: status_up,
                    filled_qty: filled,
                    avg_fill_price: if filled > Decimal::ZERO {
                        dec_field(ord, "limitPx")
                    } else {
                        Decimal::ZERO
                    },
                    fee_usd: Decimal::ZERO,
                    is_terminal: is_term,
                    timestamp_ms: item["statusTimestamp"].as_i64().unwrap_or(now_ms),
                });
            }
        }
    } else if channel == "userFills" {
        parse_hyperliquid_user_fills_ws(account_id, &v["data"], fee_ctx, &mut out);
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

fn normalize_hl_ws_coin(coin: &str) -> (String, InstrumentType) {
    let trimmed = coin.trim();
    if trimmed.contains('/') {
        (trimmed.to_uppercase(), InstrumentType::Spot)
    } else if trimmed.starts_with('@') {
        (format!("{}/USDC", trimmed.to_uppercase()), InstrumentType::Spot)
    } else {
        (format!("{}/USDT", trimmed.to_uppercase()), InstrumentType::Perp)
    }
}

fn parse_hyperliquid_user_fills_ws(
    account_id: &str,
    data: &Value,
    fee_ctx: &FeeConvertContext<'_>,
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
    let mut grouped: Vec<(String, String, String, InstrumentType, Decimal, Decimal, Decimal, i64)> =
        Vec::new();
    for f in fills {
        let sz = dec_field(f, "sz");
        let px = dec_field(f, "px");
        if sz <= Decimal::ZERO || px <= Decimal::ZERO {
            continue;
        }
        let oid = f["oid"]
            .as_u64()
            .map(|n| n.to_string())
            .or_else(|| f["oid"].as_str().map(str::to_string))
            .unwrap_or_default();
        let cloid = f["cloid"].as_str().unwrap_or_default().to_string();
        let (symbol, instrument) = normalize_hl_ws_coin(f["coin"].as_str().unwrap_or_default());
        let fee_usd = fee_ctx.resolve_fee_usd(
            dec_field(f, "fee"),
            f.get("feeToken").and_then(Value::as_str),
            &symbol,
            px,
        );
        let ts = f["time"].as_i64().unwrap_or(fee_ctx.now_ms);
        if let Some(g) = grouped
            .iter_mut()
            .find(|g| (!oid.is_empty() && g.0 == oid) || (!cloid.is_empty() && g.1 == cloid))
        {
            g.4 += sz;
            g.5 += sz * px;
            g.6 += fee_usd;
            g.7 = g.7.max(ts);
        } else {
            grouped.push((oid, cloid, symbol, instrument, sz, sz * px, fee_usd, ts));
        }
    }
    for (oid, cloid, symbol, instrument, total_sz, total_notional, total_fee, ts) in grouped {
        out.push(PrivateUserStreamEvent::OrderUpdate {
            account_id: account_id.to_string(),
            exchange: ExchangeId::Hyperliquid,
            symbol,
            instrument,
            client_order_id: cloid,
            exchange_order_id: oid,
            venue_status: "USER_FILL".to_string(),
            filled_qty: total_sz.normalize(),
            avg_fill_price: (total_notional / total_sz).normalize(),
            fee_usd: total_fee,
            is_terminal: false,
            timestamp_ms: ts,
        });
    }
}

fn parse_generic_cex_user_ws(
    exchange: ExchangeId,
    account_id: &str,
    v: &Value,
    catalog: Option<&InstrumentCatalog>,
    fee_ctx: &FeeConvertContext<'_>,
) -> Vec<PrivateUserStreamEvent> {
    let mut out = Vec::new();
    let obj = if v["data"].is_object() { &v["data"] } else { v };
    let cl_id = obj["clientOrderId"]
        .as_str()
        .or_else(|| obj["client_order_id"].as_str())
        .or_else(|| obj["clientOid"].as_str())
        .unwrap_or_default();
    let ord_id = obj["orderId"]
        .as_str()
        .or_else(|| obj["order_id"].as_str())
        .unwrap_or_default();
    if cl_id.is_empty() && ord_id.is_empty() {
        return out;
    }
    let raw_sym = obj["symbol"]
        .as_str()
        .or_else(|| obj["contractCode"].as_str())
        .unwrap_or_default();
    let is_perp = obj.get("contractCode").is_some()
        || raw_sym.to_ascii_uppercase().ends_with("_PERP")
        || obj["instrument"]
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("perp"));
    let instrument = if is_perp {
        InstrumentType::Perp
    } else {
        InstrumentType::Spot
    };
    let symbol = from_exchange_symbol(exchange, raw_sym, instrument)
        .unwrap_or_else(|| raw_sym.to_string());
    let mult = resolve_contract_multiplier(catalog, exchange, &symbol, instrument);
    let raw_filled = dec_field(obj, "executedQty")
        .max(dec_field(obj, "executeQty"))
        .max(dec_field(obj, "filled_qty"));
    let raw_avg_px = dec_field(obj, "avgPrice");
    let avg_px = if raw_avg_px > Decimal::ZERO {
        raw_avg_px
    } else {
        dec_field(obj, "price")
    };
    let fee_usd = fee_ctx.resolve_fee_usd(
        dec_field(obj, "fee"),
        obj.get("feeAsset")
            .or_else(|| obj.get("feeCurrency"))
            .and_then(Value::as_str),
        &symbol,
        avg_px,
    );
    let status_up = obj["status"].as_str().unwrap_or("NEW").to_uppercase();
    out.push(PrivateUserStreamEvent::OrderUpdate {
        account_id: account_id.to_string(),
        exchange,
        symbol,
        instrument,
        client_order_id: cl_id.to_string(),
        exchange_order_id: ord_id.to_string(),
        venue_status: status_up.clone(),
        filled_qty: (raw_filled * mult).normalize(),
        avg_fill_price: avg_px,
        fee_usd,
        is_terminal: is_terminal_venue_status(&status_up),
        timestamp_ms: fee_ctx.now_ms,
    });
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
        let mut active: HashMap<(ExchangeId, String), (String, watch::Sender<bool>, Vec<JoinHandle<()>>)> =
            HashMap::new();
        let mut ticker = tokio::time::interval(Duration::from_secs(PRIVATE_WS_SUPERVISOR_POLL_SECS));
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
    active: &mut HashMap<(ExchangeId, String), (String, watch::Sender<bool>, Vec<JoinHandle<()>>)>,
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

fn venue_endpoint_cfg(cfg: &crate::config::SystemConfig, ex: ExchangeId) -> &ExchangeEndpointConfig {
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
    format!("{}:{}:{}:{}", c.is_testnet, c.api_key, c.api_secret, c.passphrase)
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
        ExchangeId::Hotcoin => vec![tokio::spawn(run_hotcoin_private_loop(
            ctx.hub.clone(),
            cred,
            ep,
            stop_rx,
        ))],
    }
}

async fn run_binance_private_loop(
    http: Client,
    hub: PrivateUserStreamHub,
    cred: SubAccountCredential,
    ep: ExchangeEndpointConfig,
    inst: InstrumentType,
    mut stop: watch::Receiver<bool>,
) {
    if cred.api_key.trim().is_empty() {
        return;
    }
    let mut backoff = 2u64;
    loop {
        if *stop.borrow() {
            break;
        }
        match run_binance_listen_key_session(&http, &hub, &cred, &ep, inst, &mut stop).await {
            Ok(()) => break,
            Err(err) => {
                debug!(account = %cred.account_id, ?inst, error = %err, "Binance private WS disconnected");
                if wait_or_stop(&mut stop, backoff).await {
                    break;
                }
                backoff = (backoff * 2).min(30);
            }
        }
    }
}

async fn run_binance_listen_key_session(
    http: &Client,
    hub: &PrivateUserStreamHub,
    cred: &SubAccountCredential,
    ep: &ExchangeEndpointConfig,
    inst: InstrumentType,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (rest_base, ws_base, path) = resolve_binance_user_endpoints(ep, inst, cred.is_testnet);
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
    info!(account = %cred.account_id, ?inst, "Binance Private User Data WS active");

    let mut keepalive = tokio::time::interval(Duration::from_secs(BINANCE_LISTEN_KEY_KEEPALIVE_SECS));
    keepalive.tick().await;
    let mut ping = tokio::time::interval(Duration::from_secs(PRIVATE_WS_PING_SECS));
    ping.tick().await;

    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            _ = keepalive.tick() => {
                let put_url = if inst == InstrumentType::Spot {
                    format!("{}?listenKey={}", create_url, listen_key)
                } else {
                    create_url.clone()
                };
                let _ = http.put(&put_url).header("X-MBX-APIKEY", cred.api_key.trim()).send().await;
            }
            _ = ping.tick() => {
                ws.send(Message::Ping(Vec::new())).await?;
            }
            maybe_msg = ws.next() => {
                let msg = maybe_msg.context("Binance private WS closed")??;
                match msg {
                    Message::Text(txt) => {
                        if txt.contains("listenKeyExpired") {
                            anyhow::bail!("Binance listenKeyExpired");
                        }
                        hub.ingest_raw_ws_frame(ExchangeId::Binance, &cred.account_id, &txt);
                    }
                    Message::Ping(p) => ws.send(Message::Pong(p)).await?,
                    Message::Close(_) => anyhow::bail!("Binance private WS peer closed"),
                    _ => {}
                }
            }
        }
    }
}

fn resolve_binance_user_endpoints(
    ep: &ExchangeEndpointConfig,
    inst: InstrumentType,
    is_testnet: bool,
) -> (String, String, &'static str) {
    let raw_rest = match inst {
        InstrumentType::Spot => ep.spot_rest_url.trim_end_matches('/'),
        InstrumentType::Perp => ep.perp_rest_url.trim_end_matches('/'),
    };
    let raw_ws = match inst {
        InstrumentType::Spot => ep.spot_ws_url.trim_end_matches('/'),
        InstrumentType::Perp => ep.perp_ws_url.trim_end_matches('/'),
    };
    let is_local = raw_rest.contains("127.0.0.1") || raw_rest.contains("localhost");
    if is_testnet && !is_local {
        match inst {
            InstrumentType::Spot => (
                "https://testnet.binance.vision".into(),
                "wss://stream.testnet.binance.vision/ws".into(),
                "/api/v3/userDataStream",
            ),
            InstrumentType::Perp => (
                "https://testnet.binancefuture.com".into(),
                "wss://stream.binancefuture.com/ws".into(),
                "/fapi/v1/listenKey",
            ),
        }
    } else {
        let ws_root = if raw_ws.ends_with("/ws") || is_local {
            raw_ws.to_string()
        } else {
            format!("{}/ws", raw_ws)
        };
        let path = match inst {
            InstrumentType::Spot => "/api/v3/userDataStream",
            InstrumentType::Perp => "/fapi/v1/listenKey",
        };
        (raw_rest.to_string(), ws_root, path)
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
    loop {
        if *stop.borrow() {
            break;
        }
        match run_okx_private_session(&hub, &cred, &ep, &mut stop).await {
            Ok(()) => break,
            Err(err) => {
                debug!(account = %cred.account_id, error = %err, "OKX private WS disconnected");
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
    ws.send(Message::Text(login.to_string())).await?;
    let auth_msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await?
        .context("OKX private WS closed during login")??;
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
    ws.send(Message::Text(sub.to_string())).await?;
    let mut ping = tokio::time::interval(Duration::from_secs(PRIVATE_WS_PING_SECS));
    ping.tick().await;
    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            _ = ping.tick() => ws.send(Message::Text("ping".to_string())).await?,
            maybe_msg = ws.next() => {
                let msg = maybe_msg.context("OKX private WS closed")??;
                match msg {
                    Message::Text(txt) if txt != "pong" => {
                        hub.ingest_raw_ws_frame(ExchangeId::Okx, &cred.account_id, &txt);
                    }
                    Message::Ping(p) => ws.send(Message::Pong(p)).await?,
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
    loop {
        if *stop.borrow() {
            break;
        }
        match run_bybit_private_session(&hub, &cred, &ep, &mut stop).await {
            Ok(()) => break,
            Err(err) => {
                debug!(account = %cred.account_id, error = %err, "Bybit private WS disconnected");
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
    ws.send(Message::Text(auth.to_string())).await?;
    let auth_msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await?
        .context("Bybit private WS closed during auth")??;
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
    ws.send(Message::Text(sub.to_string())).await?;
    let mut ping = tokio::time::interval(Duration::from_secs(PRIVATE_WS_PING_SECS));
    ping.tick().await;
    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            _ = ping.tick() => ws.send(Message::Text(r#"{"op":"ping"}"#.to_string())).await?,
            maybe_msg = ws.next() => {
                let msg = maybe_msg.context("Bybit private WS closed")??;
                match msg {
                    Message::Text(txt) => {
                        hub.ingest_raw_ws_frame(ExchangeId::Bybit, &cred.account_id, &txt);
                    }
                    Message::Ping(p) => ws.send(Message::Pong(p)).await?,
                    Message::Close(_) => anyhow::bail!("Bybit private WS peer closed"),
                    _ => {}
                }
            }
        }
    }
}

async fn run_hyperliquid_private_loop(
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
    loop {
        if *stop.borrow() {
            break;
        }
        match run_hyperliquid_private_session(&hub, &cred, &ep, &user_addr, &mut stop).await {
            Ok(()) => break,
            Err(err) => {
                debug!(account = %cred.account_id, error = %err, "Hyperliquid private WS disconnected");
                if wait_or_stop(&mut stop, backoff).await {
                    break;
                }
                backoff = (backoff * 2).min(30);
            }
        }
    }
}

async fn run_hyperliquid_private_session(
    hub: &PrivateUserStreamHub,
    cred: &SubAccountCredential,
    ep: &ExchangeEndpointConfig,
    user_addr: &str,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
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
        ws.send(Message::Text(sub.to_string())).await?;
    }
    let mut ping = tokio::time::interval(Duration::from_secs(PRIVATE_WS_PING_SECS));
    ping.tick().await;
    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            _ = ping.tick() => ws.send(Message::Text(r#"{"method":"ping"}"#.to_string())).await?,
            maybe_msg = ws.next() => {
                let msg = maybe_msg.context("Hyperliquid private WS closed")??;
                match msg {
                    Message::Text(txt) => {
                        hub.ingest_raw_ws_frame(ExchangeId::Hyperliquid, &cred.account_id, &txt);
                    }
                    Message::Ping(p) => ws.send(Message::Pong(p)).await?,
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
    loop {
        if *stop.borrow() {
            break;
        }
        if run_astralx_private_session(&hub, &cred, &ep, &mut stop)
            .await
            .is_ok()
        {
            break;
        }
        if wait_or_stop(&mut stop, backoff).await {
            break;
        }
        backoff = (backoff * 2).min(60);
    }
}

async fn run_astralx_private_session(
    hub: &PrivateUserStreamHub,
    cred: &SubAccountCredential,
    ep: &ExchangeEndpointConfig,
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
    let mut ping = tokio::time::interval(Duration::from_secs(PRIVATE_WS_PING_SECS));
    ping.tick().await;
    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            _ = ping.tick() => {
                let msg = json!({ "ping": Utc::now().timestamp_millis() });
                ws.send(Message::Text(msg.to_string())).await?;
            }
            maybe_msg = ws.next() => {
                let msg = maybe_msg.context("AstralX private WS closed")??;
                match msg {
                    Message::Text(txt) => {
                        hub.ingest_raw_ws_frame(ExchangeId::Astralx, &cred.account_id, &txt);
                    }
                    Message::Ping(p) => ws.send(Message::Pong(p)).await?,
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
    mut stop: watch::Receiver<bool>,
) {
    if cred.api_key.trim().is_empty() || cred.api_secret.trim().is_empty() {
        return;
    }
    let mut backoff = 5u64;
    loop {
        if *stop.borrow() {
            break;
        }
        if run_hotcoin_private_session(&hub, &cred, &ep, &mut stop)
            .await
            .is_ok()
        {
            break;
        }
        if wait_or_stop(&mut stop, backoff).await {
            break;
        }
        backoff = (backoff * 2).min(60);
    }
}

async fn run_hotcoin_private_session(
    hub: &PrivateUserStreamHub,
    cred: &SubAccountCredential,
    ep: &ExchangeEndpointConfig,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut ws, _) = connect_low_latency_ws(ep.perp_ws_url.as_str()).await?;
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
    ws.send(Message::Text(signin.to_string())).await?;
    let sub = json!({
        "event": "subscribe",
        "params": { "biz": "perpetual", "type": "order", "serialize": false }
    });
    ws.send(Message::Text(sub.to_string())).await?;
    let mut ping = tokio::time::interval(Duration::from_secs(PRIVATE_WS_PING_SECS));
    ping.tick().await;
    loop {
        tokio::select! {
            _ = stop.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            _ = ping.tick() => ws.send(Message::Text(r#"{"event":"ping"}"#.to_string())).await?,
            maybe_msg = ws.next() => {
                let msg = maybe_msg.context("Hotcoin private WS closed")??;
                match msg {
                    Message::Text(txt) => {
                        hub.ingest_raw_ws_frame(ExchangeId::Hotcoin, &cred.account_id, &txt);
                    }
                    Message::Binary(bin) => {
                        if let Some(txt) = decode_hotcoin_ws_bytes(&bin) {
                            hub.ingest_raw_ws_frame(ExchangeId::Hotcoin, &cred.account_id, &txt);
                        }
                    }
                    Message::Ping(p) => ws.send(Message::Pong(p)).await?,
                    Message::Close(_) => anyhow::bail!("Hotcoin private WS peer closed"),
                    _ => {}
                }
            }
        }
    }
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
    fn parses_binance_okx_bybit_and_hyperliquid_private_ws_frames_and_rejects_unpriced_fees() {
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

        let okx_raw = r#"{"arg":{"channel":"orders"},"data":[{"instType":"SWAP","instId":"ETH-USDT-SWAP","clOrdId":"cl-okx-02","ordId":"9911","state":"partially_filled","accFillSz":"1.5","avgPx":"3410.2","fee":"-0.45","uTime":"1765000002000"}]}"#;
        let okx_evts = parse_private_ws_message(ExchangeId::Okx, "okx-uta-01", okx_raw);
        match &okx_evts[0] {
            PrivateUserStreamEvent::OrderUpdate { filled_qty, .. } => {
                assert_eq!(*filled_qty, dec!(0.15));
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
        let hl_rej = r#"{"channel":"orderUpdates","data":[{"order":{"coin":"SOL","oid":777124,"cloid":"0xabcd","origSz":"10.0","sz":"0.0","limitPx":"185.4"},"status":"badAloPxRejected","statusTimestamp":1765000003000}]}"#;
        let hl_rej_evts = parse_private_ws_message(ExchangeId::Hyperliquid, "hl-sub-01", hl_rej);
        match &hl_rej_evts[0] {
            PrivateUserStreamEvent::OrderUpdate {
                filled_qty,
                is_terminal,
                ..
            } => {
                assert_eq!(*filled_qty, Decimal::ZERO);
                assert!(*is_terminal);
            }
            _ => panic!("expected Hyperliquid rejected OrderUpdate"),
        }

        // Hyperliquid cloid bidirectional translation + live userFills parsing
        hub.register_cloid_mapping("orig-hl-order-99", "0x1234567890abcdef1234567890abcdef", now_ms);
        let hl_fills = r#"{"channel":"userFills","data":{"isSnapshot":false,"fills":[{"coin":"SOL","oid":777125,"cloid":"0x1234567890abcdef1234567890abcdef","px":"185.5","sz":"4.0","fee":"0.25","feeToken":"USDC","time":1765000004000}]}}"#;
        hub.ingest_raw_ws_frame(ExchangeId::Hyperliquid, "hl-sub-01", hl_fills);
        let fill_evt = rx.try_recv().expect("hl userFills event");
        match fill_evt {
            PrivateUserStreamEvent::OrderUpdate {
                client_order_id,
                filled_qty,
                avg_fill_price,
                fee_usd,
                ..
            } => {
                assert_eq!(client_order_id, "orig-hl-order-99");
                assert_eq!(filled_qty, dec!(4));
                assert_eq!(avg_fill_price, dec!(185.5));
                assert_eq!(fee_usd, dec!(0.25));
            }
            _ => panic!("expected Hyperliquid userFills OrderUpdate"),
        }
    }

    #[tokio::test]
    async fn spawn_private_ws_streams_connects_binance_listen_key_and_streams_events() {
        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = http_listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let body = r#"{"listenKey":"lk-test-01"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = ws_listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = ws_listener.accept().await {
                if let Ok(mut ws) = accept_async(tcp).await {
                    let frame = r#"{"e":"ORDER_TRADE_UPDATE","E":1765000009000,"o":{"s":"ETHUSDT","c":"cl-live-ws-1","i":9001,"X":"FILLED","z":"0.5","ap":"3200.0","n":"0.64","N":"USDT"}}"#;
                    let _ = ws.send(Message::Text(frame.to_string())).await;
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        });

        let mut cfg = SystemConfig::default();
        cfg.feed_mode = FeedMode::Live;
        cfg.exchanges.binance.enabled = true;
        cfg.exchanges.binance.spot_rest_url = format!("http://{}", http_addr);
        cfg.exchanges.binance.perp_rest_url = format!("http://{}", http_addr);
        cfg.exchanges.binance.spot_ws_url = format!("ws://{}", ws_addr);
        cfg.exchanges.binance.perp_ws_url = format!("ws://{}", ws_addr);
        cfg.exchanges.okx.enabled = false;
        cfg.exchanges.bybit.enabled = false;
        cfg.exchanges.astralx.enabled = false;
        cfg.exchanges.hotcoin.enabled = false;
        cfg.exchanges.hyperliquid.enabled = false;

        let vault = CredentialVault::default();
        vault.sync_sub_accounts(HashMap::from([(
            "bn-live-sub".to_string(),
            SubAccountCredential {
                account_id: "bn-live-sub".into(),
                exchange: ExchangeId::Binance,
                is_testnet: false,
                api_key: "bn-k".into(),
                api_secret: "bn-s".into(),
                passphrase: String::new(),
                clock_offset_ms: 0,
            },
        )]));
        let hub = PrivateUserStreamHub::default();
        let mut rx = hub.subscribe();
        let (sd_tx, sd_rx) = watch::channel(false);
        let handles = spawn_private_ws_streams(
            PrivateWsStreamContext {
                config_mgr: ConfigManager::new(cfg, None),
                vault,
                store: MarketStore::new(),
                hub,
                http: Client::new(),
            },
            sd_rx,
        );

        let evt = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("private ws event timeout")
            .expect("private ws event");
        match evt {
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
            _ => panic!("expected OrderUpdate"),
        }
        let _ = sd_tx.send(true);
        for h in handles {
            let _ = h.await;
        }
    }
}
