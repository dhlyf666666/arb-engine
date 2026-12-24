use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::market::{connect_low_latency_ws, resolve_venue_event_timestamp_ms};
use crate::market::store::{BboUpdate, MarketStore};
use crate::types::{
    normalize_exchange_symbol, to_exchange_symbol, ExchangeId, FeedSource, FundingRateTick,
    InstrumentType, OrderBookSnapshot, PriceLevel, Side,
};

const SPOT_INITIAL_BACKOFF_SECS: u64 = 2;
const SPOT_MAX_BACKOFF_SECS: u64 = 30;
const PERP_INITIAL_BACKOFF_SECS: u64 = 3;
const PERP_MAX_BACKOFF_SECS: u64 = 60;
const FUNDING_POLL_INTERVAL_SECS: u64 = 20;
const FUNDING_FRESHNESS_MAX_AGE_MS: i64 = 18_000;
const BINANCE_WS_WATCHDOG_SECS: u64 = 20;
const BINANCE_WS_SEND_TIMEOUT_SECS: u64 = 5;
/// 本地节流写入 `MarketStore` WS 心跳的最小间隔（避免高吞吐流每帧竞争全局 `DashMap` 写锁）。
const WS_HEARTBEAT_MIN_INTERVAL_MS: i64 = 250;

/// 零拷贝复合流行情外层信封：直接借用原始 WebSocket 文本切片，消除 `serde_json::Value` 树分配。
#[derive(Debug, Deserialize)]
struct CombinedStreamBorrowed<'a> {
    #[serde(borrow)]
    stream: &'a str,
    #[serde(borrow)]
    data: &'a RawValue,
}

/// 零拷贝 `0ms` 逐笔最优买卖盘（`@bookTicker`）载荷，兼容 Binance 现货与 U 本位永续合约。
#[derive(Debug, Deserialize)]
struct BookTickerBorrowed<'a> {
    #[serde(rename = "u", default)]
    update_id: u64,
    #[serde(rename = "E", default)]
    event_time: Option<i64>,
    #[serde(borrow, rename = "b")]
    bid_px: &'a str,
    #[serde(borrow, rename = "B")]
    bid_qty: &'a str,
    #[serde(borrow, rename = "a")]
    ask_px: &'a str,
    #[serde(borrow, rename = "A")]
    ask_qty: &'a str,
}

#[derive(Debug, Deserialize)]
struct SpotDepthBorrowed<'a> {
    #[serde(rename = "lastUpdateId", default)]
    last_update_id: u64,
    #[serde(borrow, default)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow, default)]
    asks: Vec<[&'a str; 2]>,
}

#[derive(Debug, Deserialize)]
struct FuturesDepthBorrowed<'a> {
    #[serde(rename = "u", default)]
    update_id: u64,
    #[serde(rename = "E", default)]
    event_time: Option<i64>,
    #[serde(borrow, rename = "b", default)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow, rename = "a", default)]
    asks: Vec<[&'a str; 2]>,
}

/// 零拷贝逐笔归集主动成交（`@aggTrade`）载荷：`m == true` 表示买方挂单成交（主动卖单），`m == false` 表示主动买单。
#[derive(Debug, Deserialize)]
struct AggTradeBorrowed<'a> {
    #[serde(rename = "E", default)]
    event_time: Option<i64>,
    #[serde(borrow, rename = "p")]
    price: &'a str,
    #[serde(borrow, rename = "q")]
    qty: &'a str,
    #[serde(rename = "m", default)]
    buyer_is_maker: bool,
}

#[derive(Debug, Deserialize)]
struct FuturesMarkPriceBorrowed<'a> {
    #[serde(borrow, rename = "s")]
    symbol: &'a str,
    #[serde(rename = "E", default)]
    event_time: Option<i64>,
    #[serde(borrow, rename = "p")]
    mark_price: &'a str,
    #[serde(borrow, rename = "i")]
    index_price: &'a str,
    #[serde(borrow, rename = "r")]
    funding_rate: &'a str,
    #[serde(rename = "T", default)]
    next_funding_time: i64,
}

#[derive(Debug, Deserialize)]
struct WorkerPremiumIndexItem {
    symbol: String,
    #[serde(rename = "markPrice")]
    mark_price: String,
    #[serde(rename = "indexPrice")]
    index_price: String,
    #[serde(rename = "lastFundingRate")]
    last_funding_rate: String,
    #[serde(rename = "nextFundingTime", default)]
    next_funding_time: i64,
}

fn build_combined_url(base_ws_url: &str, streams: &[String]) -> String {
    let trimmed = base_ws_url.trim_end_matches('/');
    let root = trimmed.strip_suffix("/ws").unwrap_or(trimmed);
    format!("{}/stream?streams={}", root, streams.join("/"))
}

/// 预构建交易所原始交易对名到系统标准交易对名的 `O(1)` 映射表，避免逐帧全表字符串匹配。
pub fn build_binance_symbol_lookup(
    symbols: &[String],
    instrument: InstrumentType,
) -> HashMap<String, String> {
    let mut map = HashMap::with_capacity(symbols.len() * 2);
    for sym in symbols {
        let ex_sym = to_exchange_symbol(ExchangeId::Binance, sym, instrument);
        map.insert(ex_sym.to_ascii_lowercase(), sym.clone());
        map.insert(ex_sym, sym.clone());
    }
    map
}

fn parse_borrowed_levels(raw: &[[&str; 2]]) -> Vec<PriceLevel> {
    raw.iter()
        .filter_map(|pair| {
            let price = Decimal::from_str(pair[0]).ok()?;
            let quantity = Decimal::from_str(pair[1]).ok()?;
            if price > Decimal::ZERO && quantity > Decimal::ZERO {
                Some(PriceLevel { price, quantity })
            } else {
                None
            }
        })
        .collect()
}

/// 零拷贝处理单帧 Binance 复合流行情文本并写入 `MarketStore`（同时支持 `@bookTicker`、`@depth5` 与 `markPrice`）。
pub fn ingest_binance_combined_frame(
    text: &str,
    instrument: InstrumentType,
    symbol_map: &HashMap<String, String>,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let Ok(wrapper) = serde_json::from_str::<CombinedStreamBorrowed<'_>>(text) else {
        return false;
    };
    if let Some(raw_sym) = wrapper.stream.strip_suffix("@bookTicker") {
        let Some(symbol) = symbol_map.get(raw_sym) else {
            return false;
        };
        return apply_binance_book_ticker(wrapper.data.get(), symbol, instrument, store, now_ms);
    }
    if wrapper.stream.contains("@depth5")
        || wrapper.stream.contains("@depth10")
        || wrapper.stream.contains("@depth20")
    {
        let raw_sym = wrapper.stream.split('@').next().unwrap_or("");
        let Some(symbol) = symbol_map.get(raw_sym) else {
            return false;
        };
        return apply_binance_depth(wrapper.data.get(), symbol, instrument, store, now_ms);
    }
    if let Some(raw_sym) = wrapper.stream.strip_suffix("@aggTrade") {
        let Some(symbol) = symbol_map.get(raw_sym) else {
            return false;
        };
        return apply_binance_agg_trade(wrapper.data.get(), symbol, store, now_ms);
    }
    if instrument == InstrumentType::Perp && wrapper.stream.contains("markPrice") {
        return ingest_binance_mark_price(wrapper.data.get(), symbol_map, store, now_ms);
    }
    false
}

fn apply_binance_agg_trade(
    raw_json: &str,
    symbol: &str,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let Ok(tr) = serde_json::from_str::<AggTradeBorrowed<'_>>(raw_json) else {
        return false;
    };
    let (Ok(px), Ok(qty)) = (Decimal::from_str(tr.price), Decimal::from_str(tr.qty)) else {
        return false;
    };
    let taker_side = if tr.buyer_is_maker {
        Side::Sell
    } else {
        Side::Buy
    };
    let ts_ms = resolve_venue_event_timestamp_ms(tr.event_time, now_ms);
    store.record_taker_trade(
        ExchangeId::Binance,
        symbol,
        taker_side,
        px,
        qty,
        Decimal::ONE,
        ts_ms,
    );
    true
}

fn apply_binance_book_ticker(
    raw_json: &str,
    symbol: &str,
    instrument: InstrumentType,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let Ok(bt) = serde_json::from_str::<BookTickerBorrowed<'_>>(raw_json) else {
        return false;
    };
    let (Ok(bid_p), Ok(bid_q), Ok(ask_p), Ok(ask_q)) = (
        Decimal::from_str(bt.bid_px),
        Decimal::from_str(bt.bid_qty),
        Decimal::from_str(bt.ask_px),
        Decimal::from_str(bt.ask_qty),
    ) else {
        return false;
    };
    if bid_p <= Decimal::ZERO
        || bid_q <= Decimal::ZERO
        || ask_p <= Decimal::ZERO
        || ask_q <= Decimal::ZERO
        || bid_p >= ask_p
    {
        store.invalidate_book(
            ExchangeId::Binance,
            symbol,
            instrument,
            "binance_bbo_empty_or_crossed",
        );
        return false;
    }
    let ts_ms = resolve_venue_event_timestamp_ms(bt.event_time, now_ms);
    store.update_bbo(BboUpdate {
        exchange: ExchangeId::Binance,
        symbol,
        instrument,
        best_bid: PriceLevel::new(bid_p, bid_q),
        best_ask: PriceLevel::new(ask_p, ask_q),
        timestamp_ms: ts_ms,
        sequence: bt.update_id,
    });
    true
}

fn apply_binance_depth(
    raw_json: &str,
    symbol: &str,
    instrument: InstrumentType,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let (mut bids, mut asks, seq, evt_ts) = match instrument {
        InstrumentType::Spot => {
            let Ok(d) = serde_json::from_str::<SpotDepthBorrowed<'_>>(raw_json) else {
                return false;
            };
            (
                parse_borrowed_levels(&d.bids),
                parse_borrowed_levels(&d.asks),
                d.last_update_id,
                None,
            )
        }
        InstrumentType::Perp => {
            let Ok(d) = serde_json::from_str::<FuturesDepthBorrowed<'_>>(raw_json) else {
                return false;
            };
            (
                parse_borrowed_levels(&d.bids),
                parse_borrowed_levels(&d.asks),
                d.update_id,
                d.event_time,
            )
        }
    };
    bids.sort_by_key(|a| std::cmp::Reverse(a.price));
    asks.sort_by_key(|a| a.price);
    if bids.is_empty() || asks.is_empty() || bids[0].price >= asks[0].price {
        store.invalidate_book(
            ExchangeId::Binance,
            symbol,
            instrument,
            "binance_depth_empty_or_crossed",
        );
        return false;
    }
    let ts_ms = resolve_venue_event_timestamp_ms(evt_ts, now_ms);
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Binance,
        symbol: symbol.to_string(),
        instrument,
        bids,
        asks,
        timestamp_ms: ts_ms,
        sequence: seq,
        source: FeedSource::LiveWs,
    });
    true
}

fn ingest_binance_mark_price(
    raw_json: &str,
    symbol_map: &HashMap<String, String>,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let trimmed = raw_json.trim_start();
    let items: Vec<FuturesMarkPriceBorrowed<'_>> = if trimmed.starts_with('[') {
        serde_json::from_str(trimmed).unwrap_or_default()
    } else {
        serde_json::from_str::<FuturesMarkPriceBorrowed<'_>>(trimmed)
            .map(|x| vec![x])
            .unwrap_or_default()
    };
    let mut updated = false;
    for mp in items {
        let Some(symbol) = symbol_map.get(mp.symbol) else {
            continue;
        };
        if let (Ok(rate), Ok(mark), Ok(index)) = (
            Decimal::from_str(mp.funding_rate),
            Decimal::from_str(mp.mark_price),
            Decimal::from_str(mp.index_price),
        ) {
            let ts_ms = resolve_venue_event_timestamp_ms(mp.event_time, now_ms);
            store.update_funding(FundingRateTick {
                exchange: ExchangeId::Binance,
                symbol: symbol.clone(),
                funding_rate: rate,
                mark_price: mark,
                index_price: index,
                next_funding_time_ms: mp.next_funding_time,
                timestamp_ms: ts_ms,
                source: FeedSource::LiveWs,
            });
            updated = true;
        }
    }
    updated
}

/// 启动 Binance 现货低延迟行情流（默认纯 BBO `@bookTicker`，绝不隐式订阅多档 L2）。
pub async fn run_binance_spot_feed(
    cfg: ExchangeEndpointConfig,
    symbols: Vec<String>,
    store: MarketStore,
    shutdown: watch::Receiver<bool>,
) {
    run_binance_spot_feed_with_depth(
        cfg,
        symbols,
        crate::subscription::DepthTier::Bbo,
        store,
        shutdown,
    )
    .await;
}

/// 按显式 `DepthTier` 映射 Binance 免费公开深度流后缀。
fn binance_depth_stream_suffix(tier: crate::subscription::DepthTier) -> Option<&'static str> {
    match tier {
        crate::subscription::DepthTier::Bbo => None,
        crate::subscription::DepthTier::L2Top5 => Some("@depth5@100ms"),
        crate::subscription::DepthTier::L2Top20
        | crate::subscription::DepthTier::L2Incremental50 => Some("@depth20@100ms"),
    }
}

/// 按显式深度档位启动 Binance 现货低延迟行情流。
pub async fn run_binance_spot_feed_with_depth(
    cfg: ExchangeEndpointConfig,
    symbols: Vec<String>,
    depth_tier: crate::subscription::DepthTier,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    let depth_suffix = binance_depth_stream_suffix(depth_tier);
    let mut streams = Vec::with_capacity(symbols.len() * if depth_suffix.is_some() { 2 } else { 1 });
    for sym in &symbols {
        let ex_sym =
            to_exchange_symbol(ExchangeId::Binance, sym, InstrumentType::Spot).to_ascii_lowercase();
        streams.push(format!("{}@bookTicker", ex_sym));
        if let Some(suffix) = depth_suffix {
            streams.push(format!("{}{}", ex_sym, suffix));
        }
    }
    let url = build_combined_url(&cfg.spot_ws_url, &streams);
    let symbol_map = build_binance_symbol_lookup(&symbols, InstrumentType::Spot);

    let mut backoff_secs = SPOT_INITIAL_BACKOFF_SECS;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let session_started = std::time::Instant::now();
        match connect_binance_stream_once(
            &url,
            InstrumentType::Spot,
            &symbol_map,
            &store,
            &mut shutdown,
        )
        .await
        {
            Ok(()) => break,
            Err(err) => {
                if session_started.elapsed() >= Duration::from_secs(10) {
                    backoff_secs = SPOT_INITIAL_BACKOFF_SECS;
                }
                store.record_feed_error(ExchangeId::Binance, format!("Spot WS: {}", err));
                debug!(
                    "Binance Spot WS disconnected ({}), retrying in {}s",
                    err, backoff_secs
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown.changed() => break,
                }
                backoff_secs = (backoff_secs * 2).min(SPOT_MAX_BACKOFF_SECS);
            }
        }
    }
}

/// 启动 Binance U 本位永续低延迟行情流（默认纯 BBO `@bookTicker` + 资金费/标记价，绝不隐式订阅多档 L2）。
pub async fn run_binance_perp_feed(
    cfg: ExchangeEndpointConfig,
    perp_symbols: Vec<String>,
    store: MarketStore,
    shutdown: watch::Receiver<bool>,
) {
    run_binance_perp_feed_with_depth(
        cfg,
        perp_symbols,
        crate::subscription::DepthTier::Bbo,
        store,
        shutdown,
    )
    .await;
}

/// 按显式深度档位启动 Binance U 本位永续低延迟行情流（盘口快车道与成交/资金费平面物理拆分）。
pub async fn run_binance_perp_feed_with_depth(
    cfg: ExchangeEndpointConfig,
    perp_symbols: Vec<String>,
    depth_tier: crate::subscription::DepthTier,
    store: MarketStore,
    shutdown: watch::Receiver<bool>,
) {
    let depth_suffix = binance_depth_stream_suffix(depth_tier);
    let mut book_streams =
        Vec::with_capacity(perp_symbols.len() * if depth_suffix.is_some() { 2 } else { 1 });
    let mut flow_streams = Vec::with_capacity(perp_symbols.len() * 2);
    for sym in &perp_symbols {
        let ex_sym =
            to_exchange_symbol(ExchangeId::Binance, sym, InstrumentType::Perp).to_ascii_lowercase();
        book_streams.push(format!("{}@bookTicker", ex_sym));
        if let Some(suffix) = depth_suffix {
            book_streams.push(format!("{}{}", ex_sym, suffix));
        }
        flow_streams.push(format!("{}@aggTrade", ex_sym));
        flow_streams.push(format!("{}@markPrice@1s", ex_sym));
    }
    let book_url = build_combined_url(&cfg.perp_ws_url, &book_streams);
    let flow_url = build_combined_url(&cfg.perp_ws_url, &flow_streams);
    let symbol_map = build_binance_symbol_lookup(&perp_symbols, InstrumentType::Perp);

    let rest_url = cfg.perp_rest_url.clone();
    let rest_syms = perp_symbols.clone();
    let rest_store = store.clone();
    let mut rest_shutdown = shutdown.clone();
    tokio::spawn(async move {
        poll_worker_binance_funding_fallback(
            &rest_url,
            &rest_syms,
            &rest_store,
            &mut rest_shutdown,
        )
        .await;
    });

    let flow_map = symbol_map.clone();
    let flow_store = store.clone();
    let flow_shutdown = shutdown.clone();
    tokio::spawn(async move {
        run_binance_perp_stream_loop("flow", flow_url, flow_map, flow_store, flow_shutdown).await;
    });

    run_binance_perp_stream_loop("book", book_url, symbol_map, store, shutdown).await;
}

async fn run_binance_perp_stream_loop(
    plane: &'static str,
    url: String,
    symbol_map: HashMap<String, String>,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    // 使用 URL 确定性散列做 0..400ms 启动错峰，防止多分片在同一毫秒同时建连引发 Reset 风暴
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in url.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    let startup_stagger_ms = hash % 400;
    if startup_stagger_ms > 0 {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(startup_stagger_ms)) => {}
            _ = shutdown.changed() => return,
        }
    }

    let mut backoff_secs = PERP_INITIAL_BACKOFF_SECS;
    let mut attempt: u64 = 0;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let session_started = std::time::Instant::now();
        match connect_binance_stream_once(
            &url,
            InstrumentType::Perp,
            &symbol_map,
            &store,
            &mut shutdown,
        )
        .await
        {
            Ok(()) => break,
            Err(err) => {
                if session_started.elapsed() >= Duration::from_secs(10) {
                    backoff_secs = PERP_INITIAL_BACKOFF_SECS;
                }
                let now_nanos = chrono::Utc::now().timestamp_subsec_nanos() as u64;
                let jitter_ms = (hash ^ now_nanos ^ attempt.wrapping_mul(2654435761)) % 750;
                attempt = attempt.wrapping_add(1);
                store.record_feed_error(ExchangeId::Binance, format!("Perp WS ({}): {}", plane, err));
                warn!(
                    plane,
                    jitter_ms,
                    "Binance Perp WS unavailable ({}), retrying in {}s+{}ms",
                    err, backoff_secs, jitter_ms
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs) + Duration::from_millis(jitter_ms)) => {}
                    _ = shutdown.changed() => break,
                }
                backoff_secs = (backoff_secs * 2).min(PERP_MAX_BACKOFF_SECS);
            }
        }
    }
}

async fn connect_binance_stream_once(
    url: &str,
    instrument: InstrumentType,
    symbol_map: &HashMap<String, String>,
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut ws, _) = connect_low_latency_ws(url).await?;
    info!(
        instrument = %instrument,
        pairs = symbol_map.len() / 2,
        depth_enabled = url.contains("@depth"),
        depth_20 = url.contains("@depth20"),
        "Connected to Binance low-latency WebSocket stream (TCP_NODELAY)"
    );

    let mut watchdog = tokio::time::interval(Duration::from_secs(BINANCE_WS_WATCHDOG_SECS));
    watchdog.tick().await;
    let mut received_since_last_tick = true;
    let mut awaiting_pong = false;
    let mut last_hb_ms: i64 = 0;

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            _ = watchdog.tick() => {
                if received_since_last_tick {
                    received_since_last_tick = false;
                    awaiting_pong = false;
                } else if !awaiting_pong {
                    awaiting_pong = true;
                    tokio::time::timeout(
                        Duration::from_secs(BINANCE_WS_SEND_TIMEOUT_SECS),
                        ws.send(Message::Ping(Vec::new())),
                    )
                    .await??;
                } else {
                    anyhow::bail!(
                        "Binance {} WS read watchdog timed out after {}s silence",
                        instrument,
                        BINANCE_WS_WATCHDOG_SECS * 2
                    );
                }
            }
            msg = ws.next() => {
                let Some(msg) = msg else {
                    anyhow::bail!("Binance {} WS stream closed", instrument);
                };
                received_since_last_tick = true;
                match msg? {
                    Message::Text(text) => {
                        let now_ms = Utc::now().timestamp_millis();
                        if now_ms - last_hb_ms >= WS_HEARTBEAT_MIN_INTERVAL_MS {
                            last_hb_ms = now_ms;
                            store.record_ws_heartbeat(ExchangeId::Binance, instrument, now_ms);
                        }
                        let _ = ingest_binance_combined_frame(&text, instrument, symbol_map, store, now_ms);
                    }
                    Message::Ping(_) => {
                        let now_ms = Utc::now().timestamp_millis();
                        last_hb_ms = now_ms;
                        awaiting_pong = false;
                        store.record_ws_heartbeat(ExchangeId::Binance, instrument, now_ms);
                        // tokio-tungstenite 读取 Ping 时已自动入队 RFC 6455 Pong，此处仅立即 flush 避免发送重复 Pong 帧。
                        tokio::time::timeout(
                            Duration::from_secs(BINANCE_WS_SEND_TIMEOUT_SECS),
                            ws.flush(),
                        )
                        .await??;
                    }
                    Message::Pong(_) => {
                        let now_ms = Utc::now().timestamp_millis();
                        last_hb_ms = now_ms;
                        awaiting_pong = false;
                        store.record_ws_heartbeat(ExchangeId::Binance, instrument, now_ms);
                    }
                    Message::Close(_) => anyhow::bail!("Binance {} WS server sent close", instrument),
                    _ => {}
                }
            }
        }
    }
}

/// 定时核验并通过 `/fapi/v1/premiumIndex` 补齐 Binance 永续合约实时资金费率。
async fn poll_worker_binance_funding_fallback(
    perp_rest_url: &str,
    symbols: &[String],
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) {
    if symbols.is_empty() {
        return;
    }
    let client = reqwest::Client::builder()
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(5))
        .build()
        .expect("binance funding fallback http client");
    let url = format!(
        "{}/fapi/v1/premiumIndex",
        perp_rest_url.trim_end_matches('/')
    );
    let mut ticker = tokio::time::interval(Duration::from_secs(FUNDING_POLL_INTERVAL_SECS));
    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = ticker.tick() => {
                let needs_sync = symbols
                    .iter()
                    .any(|s| !store.has_fresh_live_funding(ExchangeId::Binance, s, FUNDING_FRESHNESS_MAX_AGE_MS));
                if !needs_sync {
                    continue;
                }
                sync_binance_premium_index_once(&client, &url, symbols, store).await;
            }
        }
    }
}

async fn sync_binance_premium_index_once(
    client: &reqwest::Client,
    url: &str,
    symbols: &[String],
    store: &MarketStore,
) {
    let Ok(resp) = client.get(url).send().await else {
        return;
    };
    if !resp.status().is_success() {
        return;
    }
    let Ok(items) = resp.json::<Vec<WorkerPremiumIndexItem>>().await else {
        return;
    };
    let now_ms = Utc::now().timestamp_millis();
    for item in items {
        let Some(sym) = normalize_exchange_symbol(&item.symbol, symbols) else {
            continue;
        };
        if let (Ok(rate), Ok(mark), Ok(index)) = (
            Decimal::from_str(&item.last_funding_rate),
            Decimal::from_str(&item.mark_price),
            Decimal::from_str(&item.index_price),
        ) {
            store.update_funding(FundingRateTick {
                exchange: ExchangeId::Binance,
                symbol: sym,
                funding_rate: rate,
                mark_price: mark,
                index_price: index,
                next_funding_time_ms: item.next_funding_time,
                timestamp_ms: now_ms,
                source: FeedSource::RestFallback,
            });
        }
    }
}

#[cfg(test)]
mod binance_perp_ws_tests {
    use crate::market::partition_binance_perp_ws_shards;

    #[test]
    fn binance_perp_sharding_caps_core_at_five_and_regular_at_twenty() {
        let syms: Vec<String> = [
            "BTC/USDT",
            "ETH/USDT",
            "SOL/USDT",
            "BNB/USDT",
            "XRP/USDT",
            "LINK/USDT",
            "LTC/USDT",
            "BCH/USDT",
            "DOGE/USDT",
            "SUI/USDT",
            "AVAX/USDT",
            "NEAR/USDT",
            "AAVE/USDT",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let shards = partition_binance_perp_ws_shards(&syms, 20);
        // 5 core symbols => 1 shard (5); 8 regular symbols => 1 shard (8)
        assert_eq!(shards.len(), 2);
        assert_eq!(shards[0].len(), 5);
        assert_eq!(shards[1].len(), 8);
    }

    #[test]
    fn binance_combined_frame_ingests_depth20_snapshot() {
        use super::{build_binance_symbol_lookup, ingest_binance_combined_frame};
        use crate::market::store::MarketStore;
        use crate::types::{ExchangeId, InstrumentType};
        use chrono::Utc;
        use serde_json::json;

        let store = MarketStore::new();
        let map = build_binance_symbol_lookup(&["BTC/USDT".to_string()], InstrumentType::Spot);
        let bids: Vec<[String; 2]> = (0..20)
            .map(|i| [format!("{}", 95000 - i), "1.5".to_string()])
            .collect();
        let asks: Vec<[String; 2]> = (0..20)
            .map(|i| [format!("{}", 95001 + i), "2.0".to_string()])
            .collect();
        let frame = json!({
            "stream": "btcusdt@depth20@100ms",
            "data": { "lastUpdateId": 42, "bids": bids, "asks": asks }
        })
        .to_string();
        let now_ms = Utc::now().timestamp_millis();
        assert!(ingest_binance_combined_frame(
            &frame,
            InstrumentType::Spot,
            &map,
            &store,
            now_ms
        ));
        let snap = store
            .get_book(ExchangeId::Binance, "BTC/USDT", InstrumentType::Spot)
            .expect("depth20 snapshot stored");
        assert_eq!(snap.bids.len(), 20);
        assert_eq!(snap.asks.len(), 20);
    }
}
