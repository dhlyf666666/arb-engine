use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::de::{IgnoredAny, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::json;
use serde_json::value::RawValue;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

use crate::catalog::{
    default_okx_swap_contract_multiplier, resolve_contract_multiplier, InstrumentCatalog,
};
use crate::config::ExchangeEndpointConfig;
use crate::market::{connect_low_latency_ws, resolve_venue_event_timestamp_ms};
use crate::market::store::{BboUpdate, MarketStore};
use crate::types::{
    to_exchange_symbol, ExchangeId, FeedSource, FundingRateTick, InstrumentType, OrderBookSnapshot,
    PriceLevel,
};

const OKX_INITIAL_BACKOFF_SECS: u64 = 2;
const OKX_MAX_BACKOFF_SECS: u64 = 30;
const OKX_PING_INTERVAL_SECS: u64 = 15;
const OKX_SEND_TIMEOUT_SECS: u64 = 5;
const OKX_EXPORT_DEPTH: usize = 50;

/// 本地维护的 OKX V5 `books` 400 档增量订单簿镜像（严格校验 `prevSeqId == last_seq_id` 连续性）。
#[derive(Default)]
pub struct LocalOkxBook {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    last_seq_id: Option<i64>,
}

/// OKX 单帧摄入结果（跳号或交叉盘时返回 `NeedResubscribe(inst_id)` 驱动重新拉取快照）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OkxIngestOutcome {
    Applied,
    Ignored,
    NeedResubscribe(String),
}

enum OkxApplyStatus {
    Applied,
    Ignored,
    NeedResync,
}

impl LocalOkxBook {
    fn apply(
        &mut self,
        action: &str,
        prev_seq_id: i64,
        seq_id: i64,
        bids: &[OkxBorrowedLevel<'_>],
        asks: &[OkxBorrowedLevel<'_>],
        qty_multiplier: Decimal,
    ) -> OkxApplyStatus {
        if action == "snapshot" {
            self.bids.clear();
            self.asks.clear();
            self.apply_levels(bids, asks, qty_multiplier);
            self.last_seq_id = Some(seq_id);
            return OkxApplyStatus::Applied;
        }
        if action != "update" {
            return OkxApplyStatus::Ignored;
        }
        let Some(last) = self.last_seq_id else {
            return OkxApplyStatus::Ignored;
        };
        // OKX 空增量帧 `prevSeqId == seqId == last_seq_id` 视作通道保活心跳。
        if bids.is_empty() && asks.is_empty() && prev_seq_id == last && seq_id == last {
            return OkxApplyStatus::Ignored;
        }
        if prev_seq_id != last {
            self.bids.clear();
            self.asks.clear();
            self.last_seq_id = None;
            return OkxApplyStatus::NeedResync;
        }
        self.apply_levels(bids, asks, qty_multiplier);
        self.last_seq_id = Some(seq_id);
        OkxApplyStatus::Applied
    }

    fn apply_levels(
        &mut self,
        bids: &[OkxBorrowedLevel<'_>],
        asks: &[OkxBorrowedLevel<'_>],
        qty_multiplier: Decimal,
    ) {
        for row in bids {
            if let (Ok(p), Ok(raw_q)) = (Decimal::from_str(row.price), Decimal::from_str(row.qty)) {
                if raw_q.is_zero() {
                    self.bids.remove(&p);
                } else if p > Decimal::ZERO && raw_q > Decimal::ZERO {
                    self.bids.insert(p, raw_q * qty_multiplier);
                }
            }
        }
        for row in asks {
            if let (Ok(p), Ok(raw_q)) = (Decimal::from_str(row.price), Decimal::from_str(row.qty)) {
                if raw_q.is_zero() {
                    self.asks.remove(&p);
                } else if p > Decimal::ZERO && raw_q > Decimal::ZERO {
                    self.asks.insert(p, raw_q * qty_multiplier);
                }
            }
        }
    }

    fn top_levels(&self, limit: usize) -> (Vec<PriceLevel>, Vec<PriceLevel>) {
        let bids = self
            .bids
            .iter()
            .rev()
            .take(limit)
            .map(|(p, q)| PriceLevel::new(*p, *q))
            .collect();
        let asks = self
            .asks
            .iter()
            .take(limit)
            .map(|(p, q)| PriceLevel::new(*p, *q))
            .collect();
        (bids, asks)
    }

    fn clear_and_reset(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_seq_id = None;
    }
}

/// 预构建的 OKX `instId` 常量元数据，实现热路径 `O(1)` 币对定位与张数换算。
#[derive(Debug, Clone)]
pub struct OkxInstrumentMeta {
    pub symbol: String,
    pub instrument: InstrumentType,
    pub qty_multiplier: Decimal,
}

#[derive(Debug, Deserialize)]
struct OkxPushEnvelopeBorrowed<'a> {
    #[serde(borrow)]
    arg: Option<OkxArgBorrowed<'a>>,
    #[serde(borrow, default)]
    action: Option<&'a str>,
    #[serde(borrow)]
    data: Option<Vec<&'a RawValue>>,
}

#[derive(Debug, Deserialize)]
struct OkxArgBorrowed<'a> {
    #[serde(borrow)]
    channel: &'a str,
    #[serde(borrow, rename = "instId")]
    inst_id: &'a str,
}

/// 零拷贝读取 OKX 档位数组前两项 `["price", "qty", ...]` 并自动忽略后续订单数附加列。
#[derive(Debug, Clone, Copy)]
struct OkxBorrowedLevel<'a> {
    price: &'a str,
    qty: &'a str,
}

impl<'de: 'a, 'a> Deserialize<'de> for OkxBorrowedLevel<'a> {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct LevelVisitor;

        impl<'de> Visitor<'de> for LevelVisitor {
            type Value = OkxBorrowedLevel<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an OKX price level array starting with [price, qty, ...]")
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let price: &'de str = seq
                    .next_element()?
                    .ok_or_else(|| serde::de::Error::invalid_length(0, &self))?;
                let qty: &'de str = seq
                    .next_element()?
                    .ok_or_else(|| serde::de::Error::invalid_length(1, &self))?;
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(OkxBorrowedLevel { price, qty })
            }
        }

        deserializer.deserialize_seq(LevelVisitor)
    }
}

#[derive(Debug, Deserialize)]
struct OkxBookDataBorrowed<'a> {
    #[serde(borrow, default)]
    asks: Vec<OkxBorrowedLevel<'a>>,
    #[serde(borrow, default)]
    bids: Vec<OkxBorrowedLevel<'a>>,
    #[serde(borrow, default)]
    ts: &'a str,
    #[serde(rename = "prevSeqId", default)]
    prev_seq_id: i64,
    #[serde(rename = "seqId", default)]
    seq_id: i64,
}

#[derive(Debug, Deserialize)]
struct OkxFundingDataBorrowed<'a> {
    #[serde(borrow, rename = "fundingRate")]
    funding_rate: &'a str,
    #[serde(borrow, rename = "fundingTime", default)]
    funding_time: &'a str,
    #[serde(borrow, default)]
    ts: &'a str,
}

/// OKX U 本位永续合约每张面值（`ctVal`）换算系数（委托全局权威表）。
pub fn okx_swap_contract_multiplier(symbol: &str) -> Decimal {
    default_okx_swap_contract_multiplier(symbol)
}

/// 预构建 OKX `instId` 到标准币对、市场类型与张数乘数的 `O(1)` 映射表（未挂载目录时使用内置权威乘数表）。
pub fn build_okx_inst_lookup(
    spot_symbols: &[String],
    perp_symbols: &[String],
) -> HashMap<String, OkxInstrumentMeta> {
    build_okx_inst_lookup_with_catalog(spot_symbols, perp_symbols, None)
}

/// 结合已同步 `InstrumentCatalog` 构建 OKX `instId` 预编译映射表（优先采用交易所实时 `ctVal`）。
pub fn build_okx_inst_lookup_with_catalog(
    spot_symbols: &[String],
    perp_symbols: &[String],
    catalog: Option<&InstrumentCatalog>,
) -> HashMap<String, OkxInstrumentMeta> {
    let mut map = HashMap::with_capacity(spot_symbols.len() + perp_symbols.len());
    for sym in spot_symbols {
        let inst_id = to_exchange_symbol(ExchangeId::Okx, sym, InstrumentType::Spot);
        map.insert(
            inst_id,
            OkxInstrumentMeta {
                symbol: sym.clone(),
                instrument: InstrumentType::Spot,
                qty_multiplier: dec!(1),
            },
        );
    }
    for sym in perp_symbols {
        let inst_id = to_exchange_symbol(ExchangeId::Okx, sym, InstrumentType::Perp);
        let mult =
            resolve_contract_multiplier(catalog, ExchangeId::Okx, sym, InstrumentType::Perp);
        map.insert(
            inst_id,
            OkxInstrumentMeta {
                symbol: sym.clone(),
                instrument: InstrumentType::Perp,
                qty_multiplier: mult,
            },
        );
    }
    map
}

fn parse_okx_borrowed_levels(
    raw: &[OkxBorrowedLevel<'_>],
    qty_multiplier: Decimal,
) -> Vec<PriceLevel> {
    raw.iter()
        .filter_map(|row| {
            let price = Decimal::from_str(row.price).ok()?;
            let raw_qty = Decimal::from_str(row.qty).ok()?;
            let quantity = raw_qty * qty_multiplier;
            if price > Decimal::ZERO && quantity > Decimal::ZERO {
                Some(PriceLevel { price, quantity })
            } else {
                None
            }
        })
        .collect()
}

/// 零拷贝解析单帧 OKX V5 推送报文（支持免 VIP 的 `10ms` `bbo-tbt`、`books5` 与 `funding-rate`）。
pub fn ingest_okx_ws_frame(
    text: &str,
    inst_map: &HashMap<String, OkxInstrumentMeta>,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let mut books = HashMap::new();
    matches!(
        ingest_okx_ws_frame_with_books(text, inst_map, store, now_ms, &mut books),
        OkxIngestOutcome::Applied
    )
}

/// 零拷贝解析单帧 OKX V5 报文并维护 `books` 增量订单簿镜像；跳号或交叉盘立即作废并返回 `NeedResubscribe`。
pub fn ingest_okx_ws_frame_with_books(
    text: &str,
    inst_map: &HashMap<String, OkxInstrumentMeta>,
    store: &MarketStore,
    now_ms: i64,
    books: &mut HashMap<String, LocalOkxBook>,
) -> OkxIngestOutcome {
    if text == "pong" {
        return OkxIngestOutcome::Ignored;
    }
    let Ok(env) = serde_json::from_str::<OkxPushEnvelopeBorrowed<'_>>(text) else {
        return OkxIngestOutcome::Ignored;
    };
    let (Some(arg), Some(data_list)) = (env.arg, env.data) else {
        return OkxIngestOutcome::Ignored;
    };
    let Some(first) = data_list.first() else {
        return OkxIngestOutcome::Ignored;
    };
    let Some(meta) = inst_map.get(arg.inst_id) else {
        return OkxIngestOutcome::Ignored;
    };

    match arg.channel {
        "bbo-tbt" => {
            if apply_okx_bbo(first.get(), meta, store, now_ms) {
                OkxIngestOutcome::Applied
            } else {
                OkxIngestOutcome::Ignored
            }
        }
        "books5" => {
            if apply_okx_books5(first.get(), meta, store, now_ms) {
                OkxIngestOutcome::Applied
            } else {
                OkxIngestOutcome::Ignored
            }
        }
        "books" => apply_okx_books_incremental(
            arg.inst_id,
            env.action.unwrap_or("snapshot"),
            first.get(),
            meta,
            store,
            now_ms,
            books,
        ),
        "funding-rate" => {
            if apply_okx_funding(first.get(), meta, store, now_ms) {
                OkxIngestOutcome::Applied
            } else {
                OkxIngestOutcome::Ignored
            }
        }
        _ => OkxIngestOutcome::Ignored,
    }
}

fn apply_okx_books_incremental(
    inst_id: &str,
    action: &str,
    raw_json: &str,
    meta: &OkxInstrumentMeta,
    store: &MarketStore,
    now_ms: i64,
    books: &mut HashMap<String, LocalOkxBook>,
) -> OkxIngestOutcome {
    let Ok(book) = serde_json::from_str::<OkxBookDataBorrowed<'_>>(raw_json) else {
        return OkxIngestOutcome::Ignored;
    };
    let entry = books.entry(inst_id.to_string()).or_default();
    match entry.apply(
        action,
        book.prev_seq_id,
        book.seq_id,
        &book.bids,
        &book.asks,
        meta.qty_multiplier,
    ) {
        OkxApplyStatus::Ignored => return OkxIngestOutcome::Ignored,
        OkxApplyStatus::NeedResync => {
            store.invalidate_book(
                ExchangeId::Okx,
                &meta.symbol,
                meta.instrument,
                "okx_books_seq_gap",
            );
            return OkxIngestOutcome::NeedResubscribe(inst_id.to_string());
        }
        OkxApplyStatus::Applied => {}
    }
    let (bids, asks) = entry.top_levels(OKX_EXPORT_DEPTH);
    let invalid_book = bids.is_empty() || asks.is_empty() || bids[0].price >= asks[0].price;
    if invalid_book {
        entry.clear_and_reset();
        store.invalidate_book(
            ExchangeId::Okx,
            &meta.symbol,
            meta.instrument,
            "okx_books_empty_or_crossed",
        );
        return OkxIngestOutcome::NeedResubscribe(inst_id.to_string());
    }
    let ts_ms = resolve_venue_event_timestamp_ms(book.ts.parse::<i64>().ok(), now_ms);
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Okx,
        symbol: meta.symbol.clone(),
        instrument: meta.instrument,
        bids,
        asks,
        timestamp_ms: ts_ms,
        sequence: book.seq_id.max(0) as u64,
        source: FeedSource::LiveWs,
    });
    OkxIngestOutcome::Applied
}

fn apply_okx_bbo(
    raw_json: &str,
    meta: &OkxInstrumentMeta,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let Ok(book) = serde_json::from_str::<OkxBookDataBorrowed<'_>>(raw_json) else {
        return false;
    };
    let (Some(b0), Some(a0)) = (book.bids.first(), book.asks.first()) else {
        store.invalidate_book(
            ExchangeId::Okx,
            &meta.symbol,
            meta.instrument,
            "okx_bbo_empty_side",
        );
        return false;
    };
    let (Ok(bid_p), Ok(bid_q), Ok(ask_p), Ok(ask_q)) = (
        Decimal::from_str(b0.price),
        Decimal::from_str(b0.qty),
        Decimal::from_str(a0.price),
        Decimal::from_str(a0.qty),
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
            ExchangeId::Okx,
            &meta.symbol,
            meta.instrument,
            "okx_bbo_empty_or_crossed",
        );
        return false;
    }
    let ts_ms = resolve_venue_event_timestamp_ms(book.ts.parse::<i64>().ok(), now_ms);
    store.update_bbo(BboUpdate {
        exchange: ExchangeId::Okx,
        symbol: &meta.symbol,
        instrument: meta.instrument,
        best_bid: PriceLevel::new(bid_p, bid_q * meta.qty_multiplier),
        best_ask: PriceLevel::new(ask_p, ask_q * meta.qty_multiplier),
        timestamp_ms: ts_ms,
        sequence: book.seq_id.max(0) as u64,
    });
    true
}

fn apply_okx_books5(
    raw_json: &str,
    meta: &OkxInstrumentMeta,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let Ok(book) = serde_json::from_str::<OkxBookDataBorrowed<'_>>(raw_json) else {
        return false;
    };
    let mut bids = parse_okx_borrowed_levels(&book.bids, meta.qty_multiplier);
    let mut asks = parse_okx_borrowed_levels(&book.asks, meta.qty_multiplier);
    bids.sort_by_key(|a| std::cmp::Reverse(a.price));
    asks.sort_by_key(|a| a.price);
    if bids.is_empty() || asks.is_empty() || bids[0].price >= asks[0].price {
        store.invalidate_book(
            ExchangeId::Okx,
            &meta.symbol,
            meta.instrument,
            "okx_books5_empty_or_crossed",
        );
        return false;
    }
    let ts_ms = resolve_venue_event_timestamp_ms(book.ts.parse::<i64>().ok(), now_ms);
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Okx,
        symbol: meta.symbol.clone(),
        instrument: meta.instrument,
        bids,
        asks,
        timestamp_ms: ts_ms,
        sequence: book.seq_id.max(0) as u64,
        source: FeedSource::LiveWs,
    });
    true
}

fn apply_okx_funding(
    raw_json: &str,
    meta: &OkxInstrumentMeta,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let Ok(fd) = serde_json::from_str::<OkxFundingDataBorrowed<'_>>(raw_json) else {
        return false;
    };
    let Ok(rate) = Decimal::from_str(fd.funding_rate) else {
        return false;
    };
    let next_ft = fd.funding_time.parse::<i64>().unwrap_or(0);
    let ref_spot = store
        .get_book(ExchangeId::Okx, &meta.symbol, InstrumentType::Spot)
        .and_then(|b| b.mid_price())
        .unwrap_or(dec!(0));
    let ref_perp = store
        .get_book(ExchangeId::Okx, &meta.symbol, InstrumentType::Perp)
        .and_then(|b| b.mid_price())
        .unwrap_or(ref_spot);

    let ts_ms = resolve_venue_event_timestamp_ms(fd.ts.parse::<i64>().ok(), now_ms);
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Okx,
        symbol: meta.symbol.clone(),
        funding_rate: rate,
        mark_price: ref_perp,
        index_price: ref_spot,
        next_funding_time_ms: next_ft,
        timestamp_ms: ts_ms,
        source: FeedSource::LiveWs,
    });
    true
}

/// 单次 OKX WebSocket 会话订阅规格（收敛多参数，保持函数入参 `<= 5` 个）。
struct OkxSessionSpec<'a> {
    url: &'a str,
    spot_symbols: &'a [String],
    perp_symbols: &'a [String],
    inst_map: &'a HashMap<String, OkxInstrumentMeta>,
    depth_tier: crate::subscription::DepthTier,
}

/// 启动 OKX V5 公开低延迟行情流（默认纯 BBO `bbo-tbt` + 资金费率，绝不隐式订阅 `books5`/`books`）。
pub async fn run_okx_feed(
    cfg: ExchangeEndpointConfig,
    spot_symbols: Vec<String>,
    perp_symbols: Vec<String>,
    store: MarketStore,
    shutdown: watch::Receiver<bool>,
) {
    run_okx_feed_with_options(
        cfg,
        spot_symbols,
        perp_symbols,
        store,
        None,
        crate::subscription::DepthTier::Bbo,
        shutdown,
    )
    .await;
}

/// 启动带实时 `InstrumentCatalog` 合约乘数感知的 OKX V5 低延迟行情流（默认纯 BBO）。
pub async fn run_okx_feed_with_catalog(
    cfg: ExchangeEndpointConfig,
    spot_symbols: Vec<String>,
    perp_symbols: Vec<String>,
    store: MarketStore,
    catalog: Option<InstrumentCatalog>,
    shutdown: watch::Receiver<bool>,
) {
    run_okx_feed_with_options(
        cfg,
        spot_symbols,
        perp_symbols,
        store,
        catalog,
        crate::subscription::DepthTier::Bbo,
        shutdown,
    )
    .await;
}

/// 按显式深度档位启动 OKX V5 低延迟行情流：`L2Top5` 订 `books5`，`L2Top20`/`L2Incremental50` 订免费 400 档 `books`。
#[allow(clippy::too_many_arguments)]
pub async fn run_okx_feed_with_options(
    cfg: ExchangeEndpointConfig,
    spot_symbols: Vec<String>,
    perp_symbols: Vec<String>,
    store: MarketStore,
    catalog: Option<InstrumentCatalog>,
    depth_tier: crate::subscription::DepthTier,
    mut shutdown: watch::Receiver<bool>,
) {
    let inst_map =
        build_okx_inst_lookup_with_catalog(&spot_symbols, &perp_symbols, catalog.as_ref());
    let spec = OkxSessionSpec {
        url: &cfg.spot_ws_url,
        spot_symbols: &spot_symbols,
        perp_symbols: &perp_symbols,
        inst_map: &inst_map,
        depth_tier,
    };
    let mut backoff_secs = OKX_INITIAL_BACKOFF_SECS;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let session_started = std::time::Instant::now();
        match connect_okx_once(&spec, &store, &mut shutdown).await {
            Ok(()) => break,
            Err(err) => {
                if session_started.elapsed() >= Duration::from_secs(10) {
                    backoff_secs = OKX_INITIAL_BACKOFF_SECS;
                }
                let err_str = err.to_string();
                store.record_feed_error(ExchangeId::Okx, format!("Public WS: {}", err_str));
                warn!(
                    exchange = "okx",
                    error = %err_str,
                    retry_secs = backoff_secs,
                    "OKX 行情 WebSocket 连接中断，准备自动重连"
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown.changed() => break,
                }
                backoff_secs = (backoff_secs * 2).min(OKX_MAX_BACKOFF_SECS);
            }
        }
    }
}

async fn connect_okx_once(
    spec: &OkxSessionSpec<'_>,
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut ws, _) = connect_low_latency_ws(spec.url).await?;
    info!(
        spot = spec.spot_symbols.len(),
        perp = spec.perp_symbols.len(),
        depth_channel = okx_depth_channel_for(spec.depth_tier).unwrap_or("bbo-only"),
        "Connected to OKX V5 low-latency WebSocket (TCP_NODELAY)"
    );

    let sub_args = build_okx_subscription_args(
        spec.spot_symbols,
        spec.perp_symbols,
        spec.depth_tier,
    );
    ws.send(Message::Text(
        json!({ "op": "subscribe", "args": sub_args }).to_string(),
    ))
    .await?;

    let mut books: HashMap<String, LocalOkxBook> =
        HashMap::with_capacity(spec.spot_symbols.len() + spec.perp_symbols.len());
    let mut ping_interval = tokio::time::interval(Duration::from_secs(OKX_PING_INTERVAL_SECS));
    ping_interval.tick().await;
    let mut received_since_last_ping = true;

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            _ = ping_interval.tick() => {
                if !received_since_last_ping {
                    anyhow::bail!("OKX WS read watchdog timed out after {}s silence", OKX_PING_INTERVAL_SECS);
                }
                received_since_last_ping = false;
                tokio::time::timeout(
                    Duration::from_secs(OKX_SEND_TIMEOUT_SECS),
                    ws.send(Message::Text("ping".to_string())),
                )
                .await??;
            }
            msg = ws.next() => {
                let Some(msg) = msg else {
                    anyhow::bail!("OKX WS stream closed");
                };
                received_since_last_ping = true;
                match msg? {
                    Message::Text(text) => {
                        let now_ms = Utc::now().timestamp_millis();
                        store.record_ws_heartbeat(ExchangeId::Okx, InstrumentType::Spot, now_ms);
                        if let OkxIngestOutcome::NeedResubscribe(inst_id) =
                            ingest_okx_ws_frame_with_books(
                                &text,
                                spec.inst_map,
                                store,
                                now_ms,
                                &mut books,
                            )
                        {
                            warn!(
                                exchange = "okx",
                                inst_id = %inst_id,
                                "OKX books sequence gap or crossed book detected; resubscribing fresh snapshot"
                            );
                            let args = vec![json!({ "channel": "books", "instId": inst_id })];
                            tokio::time::timeout(
                                Duration::from_secs(OKX_SEND_TIMEOUT_SECS),
                                ws.send(Message::Text(
                                    json!({ "op": "unsubscribe", "args": args }).to_string(),
                                )),
                            )
                            .await??;
                            tokio::time::timeout(
                                Duration::from_secs(OKX_SEND_TIMEOUT_SECS),
                                ws.send(Message::Text(
                                    json!({ "op": "subscribe", "args": args }).to_string(),
                                )),
                            )
                            .await??;
                        }
                    }
                    Message::Ping(payload) => {
                        ws.send(Message::Pong(payload)).await?;
                    }
                    Message::Pong(_) => {}
                    Message::Close(_) => anyhow::bail!("OKX WS server sent close"),
                    _ => {}
                }
            }
        }
    }
}

fn okx_depth_channel_for(tier: crate::subscription::DepthTier) -> Option<&'static str> {
    match tier {
        crate::subscription::DepthTier::Bbo => None,
        crate::subscription::DepthTier::L2Top5 => Some("books5"),
        crate::subscription::DepthTier::L2Top20
        | crate::subscription::DepthTier::L2Incremental50 => Some("books"),
    }
}

fn build_okx_subscription_args(
    spot_symbols: &[String],
    perp_symbols: &[String],
    depth_tier: crate::subscription::DepthTier,
) -> Vec<serde_json::Value> {
    let depth_ch = okx_depth_channel_for(depth_tier);
    let mut args = Vec::with_capacity(spot_symbols.len() * 2 + perp_symbols.len() * 3);
    for sym in spot_symbols {
        let inst_id = to_exchange_symbol(ExchangeId::Okx, sym, InstrumentType::Spot);
        args.push(json!({ "channel": "bbo-tbt", "instId": inst_id }));
        if let Some(ch) = depth_ch {
            args.push(json!({ "channel": ch, "instId": inst_id }));
        }
    }
    for sym in perp_symbols {
        let inst_id = to_exchange_symbol(ExchangeId::Okx, sym, InstrumentType::Perp);
        args.push(json!({ "channel": "bbo-tbt", "instId": inst_id }));
        if let Some(ch) = depth_ch {
            args.push(json!({ "channel": ch, "instId": inst_id }));
        }
        args.push(json!({ "channel": "funding-rate", "instId": inst_id }));
    }
    args
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn okx_books_incremental_validates_prev_seq_id_heartbeat_and_resubscribes_on_gap() {
        let store = MarketStore::new();
        let inst_map = build_okx_inst_lookup(&["BTC/USDT".to_string()], &[]);
        let mut books = HashMap::new();
        let now_ms = Utc::now().timestamp_millis();

        let snap = json!({
            "arg": { "channel": "books", "instId": "BTC-USDT" },
            "action": "snapshot",
            "data": [{
                "bids": [["95000", "2.0", "0", "1"], ["94999", "1.5", "0", "1"]],
                "asks": [["95001", "1.2", "0", "1"], ["95002", "3.0", "0", "1"]],
                "ts": now_ms.to_string(),
                "prevSeqId": -1,
                "seqId": 100
            }]
        })
        .to_string();
        assert_eq!(
            ingest_okx_ws_frame_with_books(&snap, &inst_map, &store, now_ms, &mut books),
            OkxIngestOutcome::Applied
        );

        let hb = json!({
            "arg": { "channel": "books", "instId": "BTC-USDT" },
            "action": "update",
            "data": [{ "bids": [], "asks": [], "ts": (now_ms + 100).to_string(), "prevSeqId": 100, "seqId": 100 }]
        })
        .to_string();
        assert_eq!(
            ingest_okx_ws_frame_with_books(&hb, &inst_map, &store, now_ms + 100, &mut books),
            OkxIngestOutcome::Ignored
        );

        let upd = json!({
            "arg": { "channel": "books", "instId": "BTC-USDT" },
            "action": "update",
            "data": [{
                "bids": [["95000", "0", "0", "0"], ["94999.5", "4.0", "0", "2"]],
                "asks": [],
                "ts": (now_ms + 200).to_string(),
                "prevSeqId": 100,
                "seqId": 101
            }]
        })
        .to_string();
        assert_eq!(
            ingest_okx_ws_frame_with_books(&upd, &inst_map, &store, now_ms + 200, &mut books),
            OkxIngestOutcome::Applied
        );
        let b = store
            .get_book(ExchangeId::Okx, "BTC/USDT", InstrumentType::Spot)
            .expect("okx updated book");
        assert_eq!(b.bids[0].price, dec!(94999.5));
        assert_eq!(b.bids[0].quantity, dec!(4.0));

        // 跳号（prevSeqId=105 != last_seq_id=101）立即作废盘口并返回 NeedResubscribe
        let gap = json!({
            "arg": { "channel": "books", "instId": "BTC-USDT" },
            "action": "update",
            "data": [{
                "bids": [["95003", "1.0", "0", "1"]],
                "asks": [],
                "ts": (now_ms + 300).to_string(),
                "prevSeqId": 105,
                "seqId": 106
            }]
        })
        .to_string();
        assert_eq!(
            ingest_okx_ws_frame_with_books(&gap, &inst_map, &store, now_ms + 300, &mut books),
            OkxIngestOutcome::NeedResubscribe("BTC-USDT".to_string())
        );
        assert!(store
            .get_book(ExchangeId::Okx, "BTC/USDT", InstrumentType::Spot)
            .is_none());
    }
}
