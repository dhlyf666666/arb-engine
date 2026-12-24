use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{json, Value};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::market::{connect_low_latency_ws, resolve_venue_event_timestamp_ms};
use crate::market::store::MarketStore;
use crate::types::{
    split_symbol, ExchangeId, FeedSource, FundingRateTick, InstrumentType, OnchainPerpTelemetry,
    OrderBookSnapshot, PriceLevel, Side,
};

const HL_WS_PING_INTERVAL_SECS: u64 = 5;
const HL_WS_IDLE_WATCHDOG_SECS: u64 = 15;
/// 已订阅 `l2Book` 但连续未收到任何有效订单簿数据帧的最大容忍秒数（防止仅剩 `pong` 回包而业务推送假死）。
const HL_WS_BOOK_DATA_WATCHDOG_SECS: u64 = 20;
/// 建连初期逐币种发送 `subscribe` 帧的微节流间隔（毫秒），防止单连接瞬时突发帧触发远端静默丢订。
const HL_SUB_FRAME_PACE_MS: u64 = 12;
const HL_RECONNECT_DELAY_MS: u64 = 1_500;
const HL_FUNDING_POLL_INTERVAL_SECS: u64 = 10;
const HL_TOP_LEVELS_CAP: usize = 20;
const HL_FUNDING_INTERVAL_HOURS: u32 = 1;
const ONE_HOUR_MS: i64 = 3_600_000;

/// 启动 Hyperliquid L1 永续盘口低延迟 `TCP_NODELAY` WebSocket (`l2Book`) 推流及 1 小时结算资金费率 / 链上透明持仓量（OI）并发轮询任务。
pub async fn run_hyperliquid_feed(
    cfg: ExchangeEndpointConfig,
    perp_symbols: Vec<String>,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    if perp_symbols.is_empty() {
        return;
    }
    let coin_to_unified = build_coin_symbol_map(&perp_symbols);
    if coin_to_unified.is_empty() {
        return;
    }
    for unified_sym in coin_to_unified.values() {
        store.set_funding_interval_hours(
            ExchangeId::Hyperliquid,
            unified_sym,
            HL_FUNDING_INTERVAL_HOURS,
        );
    }

    let info_url = format!("{}/info", cfg.perp_rest_url.trim_end_matches('/'));
    let poll_map = coin_to_unified.clone();
    let poll_store = store.clone();
    let poll_sd = shutdown.clone();
    let poll_handle = tokio::spawn(async move {
        run_hyperliquid_meta_and_funding_poller(info_url, poll_map, poll_store, poll_sd).await;
    });

    let http = Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(6))
        .build()
        .expect("hyperliquid market http client");
    let rest_info_url = format!("{}/info", cfg.perp_rest_url.trim_end_matches('/'));

    loop {
        if *shutdown.borrow() {
            break;
        }
        let listed_coins = fetch_listed_perp_coins(&http, &rest_info_url)
            .await
            .unwrap_or_default();
        if let Err(err) = stream_hyperliquid_l2_session(
            &cfg.perp_ws_url,
            &coin_to_unified,
            &listed_coins,
            &store,
            &mut shutdown,
        )
        .await
        {
            store.record_feed_error(ExchangeId::Hyperliquid, err.to_string());
            warn!(error = %err, "Hyperliquid L2 WebSocket 连接中断，准备重连");
        }

        tokio::select! {
            _ = shutdown.changed() => break,
            _ = tokio::time::sleep(Duration::from_millis(HL_RECONNECT_DELAY_MS)) => {}
        }
    }

    let _ = poll_handle.await;
}

/// 建立单次 Hyperliquid `wss://api.hyperliquid.xyz/ws` 会话，按真实上架列表订阅 `l2Book` 并维持 4 秒高频心跳以驱动连接存活双时钟。
async fn stream_hyperliquid_l2_session(
    ws_url: &str,
    coin_to_unified: &HashMap<String, String>,
    listed_coins: &HashSet<String>,
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (ws_stream, _) = connect_low_latency_ws(ws_url)
        .await
        .with_context(|| format!("failed to connect Hyperliquid WS {}", ws_url))?;
    let (mut write, mut read) = ws_stream.split();

    let mut subscribed = 0usize;
    for coin in coin_to_unified.keys() {
        if !listed_coins.is_empty() && !listed_coins.contains(coin) {
            continue;
        }
        if subscribed > 0 {
            tokio::time::sleep(Duration::from_millis(HL_SUB_FRAME_PACE_MS)).await;
        }
        let sub_msg = json!({
            "method": "subscribe",
            "subscription": { "type": "l2Book", "coin": coin }
        });
        write.send(Message::Text(sub_msg.to_string())).await?;
        let trade_sub = json!({
            "method": "subscribe",
            "subscription": { "type": "trades", "coin": coin }
        });
        write.send(Message::Text(trade_sub.to_string())).await?;
        subscribed += 1;
    }
    info!(
        subscribed_coins = subscribed,
        "arb-worker Hyperliquid L1 原生 L2 订单簿 WebSocket 订阅就绪"
    );

    let mut ping_ticker = tokio::time::interval(Duration::from_secs(HL_WS_PING_INTERVAL_SECS));
    ping_ticker.tick().await;
    let mut last_recv_at = tokio::time::Instant::now();
    let mut last_book_recv_at = tokio::time::Instant::now();

    loop {
        tokio::select! {
            _ = shutdown.changed() => return Ok(()),
            _ = ping_ticker.tick() => {
                if last_recv_at.elapsed() >= Duration::from_secs(HL_WS_IDLE_WATCHDOG_SECS) {
                    anyhow::bail!(
                        "Hyperliquid WS read watchdog timed out after {}s silence",
                        HL_WS_IDLE_WATCHDOG_SECS
                    );
                }
                if subscribed > 0
                    && last_book_recv_at.elapsed()
                        >= Duration::from_secs(HL_WS_BOOK_DATA_WATCHDOG_SECS)
                {
                    anyhow::bail!(
                        "Hyperliquid WS l2Book data watchdog timed out after {}s without orderbook frames",
                        HL_WS_BOOK_DATA_WATCHDOG_SECS
                    );
                }
                tokio::time::timeout(
                    Duration::from_secs(HL_WS_PING_INTERVAL_SECS),
                    write.send(Message::Text("{\"method\":\"ping\"}".to_string())),
                )
                .await??;
            }
            maybe_msg = read.next() => {
                let Some(msg_res) = maybe_msg else {
                    anyhow::bail!("Hyperliquid WS stream closed by remote peer");
                };
                last_recv_at = tokio::time::Instant::now();
                let recv_ms = Utc::now().timestamp_millis();
                match msg_res? {
                    Message::Text(txt) => {
                        store.record_ws_heartbeat(ExchangeId::Hyperliquid, InstrumentType::Perp, recv_ms);
                        let seq = crate::market::next_monotonic_ws_synthetic_seq();
                        if handle_hyperliquid_ws_text(&txt, coin_to_unified, store, seq) {
                            last_book_recv_at = tokio::time::Instant::now();
                        }
                    }
                    Message::Ping(payload) => {
                        store.record_ws_heartbeat(ExchangeId::Hyperliquid, InstrumentType::Perp, recv_ms);
                        write.send(Message::Pong(payload)).await?;
                    }
                    Message::Pong(_) => {
                        store.record_ws_heartbeat(ExchangeId::Hyperliquid, InstrumentType::Perp, recv_ms);
                    }
                    Message::Close(_) => anyhow::bail!("Hyperliquid WS received Close frame"),
                    _ => {}
                }
            }
        }
    }
}

/// 零拷贝 Hyperliquid WebSocket 外层帧（直接借用通道名与原始 `data` 切片，消除 `serde_json::Value` DOM 分配）。
#[derive(Debug, Deserialize)]
struct HlWsEnvelopeBorrowed<'a> {
    #[serde(borrow, default)]
    channel: &'a str,
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
}

/// 零拷贝 Hyperliquid `l2Book` 订单簿载荷。
#[derive(Debug, Deserialize)]
struct HlL2BookBorrowed<'a> {
    #[serde(borrow)]
    coin: &'a str,
    #[serde(default)]
    time: Option<i64>,
    #[serde(borrow, default)]
    levels: Vec<Vec<HlLevelBorrowed<'a>>>,
}

/// 零拷贝 Hyperliquid 单档挂单条目。
#[derive(Debug, Deserialize)]
struct HlLevelBorrowed<'a> {
    #[serde(borrow)]
    px: &'a str,
    #[serde(borrow)]
    sz: &'a str,
}

/// 零拷贝 Hyperliquid 逐笔主动成交条目（`side == "B"` 为主动买，`"A"` 为主动卖）。
#[derive(Debug, Deserialize)]
struct HlTradeBorrowed<'a> {
    #[serde(borrow)]
    coin: &'a str,
    #[serde(borrow)]
    side: &'a str,
    #[serde(borrow)]
    px: &'a str,
    #[serde(borrow)]
    sz: &'a str,
    #[serde(default)]
    time: Option<i64>,
}

/// 零拷贝解析 Hyperliquid `l2Book` 与 `trades` 帧并写入内存 `MarketStore`（仅 `l2Book` 成功刷新返回 `true`，维持订单簿断流看门狗语义）。
pub fn handle_hyperliquid_ws_text(
    raw_json: &str,
    coin_to_unified: &HashMap<String, String>,
    store: &MarketStore,
    sequence: u64,
) -> bool {
    let Ok(env) = serde_json::from_str::<HlWsEnvelopeBorrowed<'_>>(raw_json) else {
        return false;
    };
    let Some(raw_data) = env.data else {
        return false;
    };
    if env.channel == "trades" {
        ingest_hyperliquid_trades(raw_data.get(), coin_to_unified, store);
        return false;
    }
    if env.channel != "l2Book" {
        return false;
    }
    let Ok(data) = serde_json::from_str::<HlL2BookBorrowed<'_>>(raw_data.get()) else {
        return false;
    };
    let Some(unified_sym) = lookup_hl_coin_zero_alloc(coin_to_unified, data.coin) else {
        return false;
    };
    if data.levels.len() < 2 {
        return false;
    }

    let bids = parse_hl_borrowed_side(&data.levels[0]);
    let asks = parse_hl_borrowed_side(&data.levels[1]);
    if bids.is_empty() || asks.is_empty() {
        store.invalidate_book(
            ExchangeId::Hyperliquid,
            unified_sym,
            InstrumentType::Perp,
            "empty_hyperliquid_book",
        );
        return true;
    }
    let local_recv_ms = Utc::now().timestamp_millis();
    let ts_ms = resolve_venue_event_timestamp_ms(data.time, local_recv_ms);

    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Hyperliquid,
        symbol: unified_sym.to_string(),
        instrument: InstrumentType::Perp,
        bids,
        asks,
        timestamp_ms: ts_ms,
        sequence,
        source: FeedSource::LiveWs,
    });
    true
}

fn ingest_hyperliquid_trades(
    raw_json: &str,
    coin_to_unified: &HashMap<String, String>,
    store: &MarketStore,
) {
    let Ok(items) = serde_json::from_str::<Vec<HlTradeBorrowed<'_>>>(raw_json) else {
        return;
    };
    let local_recv_ms = Utc::now().timestamp_millis();
    for tr in items {
        let Some(unified_sym) = lookup_hl_coin_zero_alloc(coin_to_unified, tr.coin) else {
            continue;
        };
        let (Ok(px), Ok(sz)) = (
            Decimal::from_str(tr.px.trim()),
            Decimal::from_str(tr.sz.trim()),
        ) else {
            continue;
        };
        let taker_side = if tr.side.eq_ignore_ascii_case("B") {
            Side::Buy
        } else {
            Side::Sell
        };
        let inst = if tr.coin.trim().starts_with('@') || tr.coin.contains('/') {
            InstrumentType::Spot
        } else {
            InstrumentType::Perp
        };
        let ts_ms = resolve_venue_event_timestamp_ms(tr.time, local_recv_ms);
        let fx = store.venue_quote_to_usdt_rate_at(ExchangeId::Hyperliquid, unified_sym, inst, ts_ms);
        store.record_taker_trade(
            ExchangeId::Hyperliquid,
            unified_sym,
            taker_side,
            px,
            sz,
            fx,
            ts_ms,
        );
    }
}

/// 零堆分配查询 Hyperliquid 币种标识（优先原样大写 `O(1)` 命中，非常规大小写时走栈缓冲回退）。
#[inline]
fn lookup_hl_coin_zero_alloc<'a>(
    coin_to_unified: &'a HashMap<String, String>,
    raw_coin: &str,
) -> Option<&'a str> {
    let trimmed = raw_coin.trim();
    if let Some(sym) = coin_to_unified.get(trimmed) {
        return Some(sym.as_str());
    }
    if trimmed.len() > 32 {
        return None;
    }
    let mut upper_buf = [0u8; 32];
    for (dst, &src) in upper_buf.iter_mut().zip(trimmed.as_bytes()) {
        *dst = src.to_ascii_uppercase();
    }
    let upper_str = std::str::from_utf8(&upper_buf[..trimmed.len()]).ok()?;
    coin_to_unified.get(upper_str).map(String::as_str)
}

fn parse_hl_borrowed_side(rows: &[HlLevelBorrowed<'_>]) -> Vec<PriceLevel> {
    let mut out = Vec::with_capacity(rows.len().min(HL_TOP_LEVELS_CAP));
    for row in rows.iter().take(HL_TOP_LEVELS_CAP) {
        let (Ok(px), Ok(sz)) = (
            Decimal::from_str(row.px.trim()),
            Decimal::from_str(row.sz.trim()),
        ) else {
            continue;
        };
        if px > Decimal::ZERO && sz > Decimal::ZERO {
            out.push(PriceLevel::new(px, sz));
        }
    }
    out
}

async fn run_hyperliquid_meta_and_funding_poller(
    info_url: String,
    coin_to_unified: HashMap<String, String>,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    let client = Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(6))
        .build()
        .expect("hyperliquid funding poller http client");
    let mut ticker = tokio::time::interval(Duration::from_secs(HL_FUNDING_POLL_INTERVAL_SECS));

    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = ticker.tick() => {
                let _ = poll_once_meta_and_asset_ctxs(&client, &info_url, &coin_to_unified, &store).await;
            }
        }
    }
}

/// 单次抓取并解析 Hyperliquid `metaAndAssetCtxs`：写入真实 1 小时结算费率（配合 `funding_interval_hours = 1`）与链上透明 OI / 预言机溢价快照。
pub async fn poll_once_meta_and_asset_ctxs(
    client: &Client,
    info_url: &str,
    coin_to_unified: &HashMap<String, String>,
    store: &MarketStore,
) -> Result<usize> {
    let resp: Value = client
        .post(info_url)
        .json(&json!({ "type": "metaAndAssetCtxs" }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(ingest_meta_and_asset_ctxs_value(
        &resp,
        coin_to_unified,
        store,
        Utc::now().timestamp_millis(),
    ))
}

/// 纯函数解析 `metaAndAssetCtxs` JSON 元组 `[meta, assetCtxs]`。
pub fn ingest_meta_and_asset_ctxs_value(
    resp: &Value,
    coin_to_unified: &HashMap<String, String>,
    store: &MarketStore,
    now_ms: i64,
) -> usize {
    let Some(tuple) = resp.as_array() else {
        return 0;
    };
    if tuple.len() < 2 {
        return 0;
    }
    let Some(universe) = tuple[0].get("universe").and_then(Value::as_array) else {
        return 0;
    };
    let Some(ctxs) = tuple[1].as_array() else {
        return 0;
    };

    let next_hour_ms = ((now_ms / ONE_HOUR_MS) + 1) * ONE_HOUR_MS;
    let mut updated = 0usize;

    for (meta_item, ctx_item) in universe.iter().zip(ctxs.iter()) {
        if meta_item
            .get("isDelisted")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            continue;
        }
        let Some(coin) = meta_item.get("name").and_then(Value::as_str) else {
            continue;
        };
        let Some(unified_sym) = coin_to_unified.get(&coin.to_uppercase()) else {
            continue;
        };

        let hourly_rate = parse_hl_dec(ctx_item.get("funding"));
        let mark_px = parse_hl_dec(ctx_item.get("markPx"));
        let oracle_px = parse_hl_dec(ctx_item.get("oraclePx"));
        if mark_px <= Decimal::ZERO || oracle_px <= Decimal::ZERO {
            continue;
        }
        let oi_base = parse_hl_dec(ctx_item.get("openInterest"));
        let day_vol_usd = parse_hl_dec(ctx_item.get("dayNtlVlm"));
        let premium_bps = parse_hl_dec(ctx_item.get("premium")) * dec!(10000);
        let (imp_bid, imp_ask) = parse_impact_prices(ctx_item.get("impactPxs"), mark_px);

        store.set_funding_interval_hours(
            ExchangeId::Hyperliquid,
            unified_sym,
            HL_FUNDING_INTERVAL_HOURS,
        );
        store.update_funding(FundingRateTick {
            exchange: ExchangeId::Hyperliquid,
            symbol: unified_sym.clone(),
            funding_rate: hourly_rate,
            mark_price: mark_px,
            index_price: oracle_px,
            next_funding_time_ms: next_hour_ms,
            timestamp_ms: now_ms,
            source: FeedSource::RestFallback,
        });
        store.update_onchain_telemetry(OnchainPerpTelemetry {
            exchange: ExchangeId::Hyperliquid,
            symbol: unified_sym.clone(),
            open_interest_base: oi_base,
            day_notional_volume_usd: day_vol_usd,
            oracle_price: oracle_px,
            mark_price: mark_px,
            oracle_premium_bps: premium_bps.round_dp(3),
            impact_bid_price: imp_bid,
            impact_ask_price: imp_ask,
            hourly_funding_bps: (hourly_rate * dec!(10000)).round_dp(4),
            funding_interval_hours: HL_FUNDING_INTERVAL_HOURS,
            timestamp_ms: now_ms,
        });
        updated += 1;
    }
    updated
}

async fn fetch_listed_perp_coins(client: &Client, info_url: &str) -> Result<HashSet<String>> {
    let resp: Value = client
        .post(info_url)
        .json(&json!({ "type": "meta" }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut set = HashSet::new();
    let Some(arr) = resp.get("universe").and_then(Value::as_array) else {
        return Ok(set);
    };
    for item in arr {
        let delisted = item
            .get("isDelisted")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !delisted {
            if let Some(name) = item.get("name").and_then(Value::as_str) {
                set.insert(name.trim().to_uppercase());
            }
        }
    }
    Ok(set)
}

fn build_coin_symbol_map(symbols: &[String]) -> HashMap<String, String> {
    let mut map = HashMap::with_capacity(symbols.len());
    for sym in symbols {
        if let Some((base, quote)) = split_symbol(sym) {
            if quote.eq_ignore_ascii_case("USDT") || quote.eq_ignore_ascii_case("USDC") {
                map.insert(base.trim().to_uppercase(), sym.clone());
            }
        }
    }
    map
}

fn parse_hl_dec(val: Option<&Value>) -> Decimal {
    val.and_then(Value::as_str)
        .and_then(|s| Decimal::from_str(s.trim()).ok())
        .unwrap_or(Decimal::ZERO)
}

fn parse_impact_prices(val: Option<&Value>, fallback_px: Decimal) -> (Decimal, Decimal) {
    let Some(arr) = val.and_then(Value::as_array) else {
        return (fallback_px, fallback_px);
    };
    if arr.len() < 2 {
        return (fallback_px, fallback_px);
    }
    let bid = parse_hl_dec(arr.first()).max(Decimal::ZERO);
    let ask = parse_hl_dec(arr.get(1)).max(Decimal::ZERO);
    (
        if bid > Decimal::ZERO { bid } else { fallback_px },
        if ask > Decimal::ZERO { ask } else { fallback_px },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hyperliquid_rest_funding_uses_rest_fallback_and_empty_book_invalidates() {
        let store = MarketStore::new();
        let mut coin_map = HashMap::new();
        coin_map.insert("BTC".to_string(), "BTC/USDT".to_string());
        let now_ms = Utc::now().timestamp_millis();

        let meta_resp = json!([
            { "universe": [{ "name": "BTC", "szDecimals": 5 }] },
            [{ "funding": "0.0001", "markPx": "95000", "oraclePx": "95010", "openInterest": "120" }]
        ]);
        assert_eq!(
            ingest_meta_and_asset_ctxs_value(&meta_resp, &coin_map, &store, now_ms),
            1
        );
        let tick = store
            .get_funding(ExchangeId::Hyperliquid, "BTC/USDT")
            .expect("funding tick");
        assert_eq!(tick.source, FeedSource::RestFallback);

        let s1 = crate::market::next_monotonic_ws_synthetic_seq();
        let s2 = crate::market::next_monotonic_ws_synthetic_seq();
        assert!(s2 > s1);

        let book_json = json!({
            "channel": "l2Book",
            "data": {
                "coin": "BTC",
                "time": now_ms,
                "levels": [[{"px": "95000", "sz": "1.0"}], [{"px": "95001", "sz": "1.0"}]]
            }
        })
        .to_string();
        handle_hyperliquid_ws_text(&book_json, &coin_map, &store, s1);
        assert!(store
            .get_book(ExchangeId::Hyperliquid, "BTC/USDT", InstrumentType::Perp)
            .is_some());

        let empty_json = json!({
            "channel": "l2Book",
            "data": {
                "coin": "BTC",
                "time": now_ms + 5,
                "levels": [[], [{"px": "95001", "sz": "1.0"}]]
            }
        })
        .to_string();
        handle_hyperliquid_ws_text(&empty_json, &coin_map, &store, s2);
        assert!(store
            .get_book(ExchangeId::Hyperliquid, "BTC/USDT", InstrumentType::Perp)
            .is_none());
    }
}
