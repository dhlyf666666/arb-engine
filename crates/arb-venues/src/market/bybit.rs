use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;
use serde_json::value::RawValue;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::market::{connect_low_latency_ws, resolve_venue_event_timestamp_ms};
use crate::market::store::{BboUpdate, MarketStore};
use crate::types::{
    to_exchange_symbol, ExchangeId, FeedSource, FundingRateTick, InstrumentType, OrderBookSnapshot,
    PriceLevel,
};

const BYBIT_INITIAL_BACKOFF_SECS: u64 = 3;
const BYBIT_MAX_BACKOFF_SECS: u64 = 60;
const BYBIT_PING_INTERVAL_SECS: u64 = 15;
const BYBIT_SEND_TIMEOUT_SECS: u64 = 5;
const BYBIT_MAX_EXPORT_DEPTH: usize = 50;

/// 本地维护的 Bybit V5 增量订单簿镜像（严格校验 `u == last_u + 1` 连续性，支持 `snapshot` 与 `u == 1` 撮合重置及交叉盘断路重同步）。
#[derive(Default)]
pub struct LocalBybitBook {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    last_u: u64,
    seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BybitBookApplyOutcome {
    Applied,
    Ignored,
    NeedResync,
}

/// Bybit 单帧摄入处理动作（指示连接守护协程是否需要立即重订阅或重连以恢复快照）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BybitIngestOutcome {
    Applied,
    Ignored,
    NeedResubscribe(String),
}

impl LocalBybitBook {
    fn apply(
        &mut self,
        msg_type: &str,
        update_id: u64,
        bids: &[[&str; 2]],
        asks: &[[&str; 2]],
        seq: u64,
    ) -> BybitBookApplyOutcome {
        // Bybit V5 官方规范：msg_type == "snapshot" 或撮合引擎重启推送 `u == 1` 时必须清空旧挂单重建全量深度
        if msg_type == "snapshot" || update_id == 1 {
            self.bids.clear();
            self.asks.clear();
        } else if self.last_u == 0 {
            // 尚未收到初始快照或已触发重订阅等待新快照期间丢弃孤立 delta
            return BybitBookApplyOutcome::Ignored;
        } else if update_id == 0 || update_id <= self.last_u {
            // 忽略重复或乱序旧增量帧
            return BybitBookApplyOutcome::Ignored;
        } else if update_id != self.last_u + 1 {
            // 严格连续性校验：`u != last_u + 1` 出现跳号丢包时立即清空本地账本并触发作废与重订阅
            self.bids.clear();
            self.asks.clear();
            self.last_u = 0;
            return BybitBookApplyOutcome::NeedResync;
        }
        for pair in bids {
            if let (Ok(p), Ok(q)) = (Decimal::from_str(pair[0]), Decimal::from_str(pair[1])) {
                if q.is_zero() {
                    self.bids.remove(&p);
                } else if p > Decimal::ZERO {
                    self.bids.insert(p, q);
                }
            }
        }
        for pair in asks {
            if let (Ok(p), Ok(q)) = (Decimal::from_str(pair[0]), Decimal::from_str(pair[1])) {
                if q.is_zero() {
                    self.asks.remove(&p);
                } else if p > Decimal::ZERO {
                    self.asks.insert(p, q);
                }
            }
        }
        let Some((&best_bid, _)) = self.bids.iter().next_back() else {
            self.bids.clear();
            self.asks.clear();
            self.last_u = 0;
            return BybitBookApplyOutcome::NeedResync;
        };
        let Some((&best_ask, _)) = self.asks.iter().next() else {
            self.bids.clear();
            self.asks.clear();
            self.last_u = 0;
            return BybitBookApplyOutcome::NeedResync;
        };
        if best_bid >= best_ask {
            // 交叉盘立即作废本地副本并请求重订阅快照
            self.bids.clear();
            self.asks.clear();
            self.last_u = 0;
            return BybitBookApplyOutcome::NeedResync;
        }
        if update_id > 0 {
            self.last_u = update_id;
        }
        self.seq = if seq > 0 {
            seq
        } else {
            crate::market::next_monotonic_ws_synthetic_seq()
        };
        BybitBookApplyOutcome::Applied
    }

    fn top_levels(&self, depth: usize) -> (Vec<PriceLevel>, Vec<PriceLevel>) {
        let bids = self
            .bids
            .iter()
            .rev()
            .take(depth)
            .map(|(&price, &quantity)| PriceLevel { price, quantity })
            .collect();
        let asks = self
            .asks
            .iter()
            .take(depth)
            .map(|(&price, &quantity)| PriceLevel { price, quantity })
            .collect();
        (bids, asks)
    }
}

#[derive(Debug, Deserialize)]
struct BybitEnvelopeBorrowed<'a> {
    #[serde(default)]
    success: Option<bool>,
    #[serde(borrow, default)]
    ret_msg: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    topic: Option<&'a str>,
    #[serde(borrow, rename = "type", default)]
    msg_type: &'a str,
    #[serde(default)]
    ts: Option<i64>,
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
}

#[derive(Debug, Deserialize)]
struct BybitOrderbookBorrowed<'a> {
    #[serde(borrow, rename = "s")]
    symbol: &'a str,
    #[serde(borrow, rename = "b", default)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow, rename = "a", default)]
    asks: Vec<[&'a str; 2]>,
    #[serde(rename = "u", default)]
    update_id: u64,
    #[serde(default)]
    seq: u64,
}

#[derive(Debug, Deserialize)]
struct BybitTickerBorrowed<'a> {
    #[serde(borrow)]
    symbol: &'a str,
    #[serde(borrow, rename = "fundingRate", default)]
    funding_rate: Option<&'a str>,
    #[serde(borrow, rename = "markPrice", default)]
    mark_price: Option<&'a str>,
    #[serde(borrow, rename = "indexPrice", default)]
    index_price: Option<&'a str>,
    #[serde(borrow, rename = "nextFundingTime", default)]
    next_funding_time: Option<&'a str>,
}

/// 预构建 Bybit 交易对符号到系统标准交易对名的 `O(1)` 映射表。
pub fn build_bybit_symbol_lookup(
    symbols: &[String],
    instrument: InstrumentType,
) -> HashMap<String, String> {
    let mut map = HashMap::with_capacity(symbols.len());
    for sym in symbols {
        let ex_sym = to_exchange_symbol(ExchangeId::Bybit, sym, instrument);
        map.insert(ex_sym, sym.clone());
    }
    map
}

/// Bybit 单帧解析上下文（收敛市场类型、映射表、存储、时间戳与导出深度上限入参）。
pub struct BybitIngestContext<'a> {
    pub instrument: InstrumentType,
    pub symbol_map: &'a HashMap<String, String>,
    pub store: &'a MarketStore,
    pub now_ms: i64,
    pub export_depth: usize,
}

/// 零拷贝解析单帧 Bybit V5 推送报文（支持免 VIP `10ms` `orderbook.1`、`orderbook.50` 与 `tickers`）。
pub fn ingest_bybit_ws_frame(
    text: &str,
    ctx: &BybitIngestContext<'_>,
    books: &mut HashMap<String, LocalBybitBook>,
) -> bool {
    matches!(
        ingest_bybit_ws_frame_with_outcome(text, ctx, books),
        BybitIngestOutcome::Applied
    )
}

/// 零拷贝解析单帧 Bybit V5 报文并返回精确处理动作（当 `u != last_u + 1` 跳号或交叉盘时作废旧盘口并返回 `NeedResubscribe`）。
pub fn ingest_bybit_ws_frame_with_outcome(
    text: &str,
    ctx: &BybitIngestContext<'_>,
    books: &mut HashMap<String, LocalBybitBook>,
) -> BybitIngestOutcome {
    let Ok(env) = serde_json::from_str::<BybitEnvelopeBorrowed<'_>>(text) else {
        return BybitIngestOutcome::Ignored;
    };
    if env.success == Some(false) {
        log_bybit_sub_rejection(ctx.instrument, env.ret_msg.as_deref().unwrap_or("unknown"));
        return BybitIngestOutcome::Ignored;
    }
    let (Some(topic), Some(data)) = (env.topic, env.data) else {
        return BybitIngestOutcome::Ignored;
    };
    let eff_ts = resolve_venue_event_timestamp_ms(env.ts, ctx.now_ms);
    let eff_ctx = BybitIngestContext {
        instrument: ctx.instrument,
        symbol_map: ctx.symbol_map,
        store: ctx.store,
        now_ms: eff_ts,
        export_depth: ctx.export_depth,
    };
    if topic.starts_with("orderbook.1.") {
        return if apply_bybit_l1_bbo(data.get(), &eff_ctx) {
            BybitIngestOutcome::Applied
        } else {
            BybitIngestOutcome::Ignored
        };
    }
    if topic.starts_with("orderbook.") {
        return apply_bybit_l50_book(data.get(), env.msg_type, &eff_ctx, books);
    }
    if topic.starts_with("tickers.") && ctx.instrument == InstrumentType::Perp {
        return if apply_bybit_ticker(data.get(), &eff_ctx) {
            BybitIngestOutcome::Applied
        } else {
            BybitIngestOutcome::Ignored
        };
    }
    BybitIngestOutcome::Ignored
}

fn log_bybit_sub_rejection(instrument: InstrumentType, msg: &str) {
    if msg.contains("Invalid symbol") {
        info!(
            exchange = "bybit",
            instrument = %instrument,
            detail = %msg,
            "Bybit 跳过该市场未上市的交叉币对订阅"
        );
    } else {
        warn!(
            exchange = "bybit",
            instrument = %instrument,
            ret_msg = %msg,
            "Bybit WS 订阅指令返回错误"
        );
    }
}

fn apply_bybit_l1_bbo(raw_json: &str, ctx: &BybitIngestContext<'_>) -> bool {
    let Ok(ob) = serde_json::from_str::<BybitOrderbookBorrowed<'_>>(raw_json) else {
        return false;
    };
    let (Some(symbol), Some(b0), Some(a0)) = (
        ctx.symbol_map.get(ob.symbol),
        ob.bids.first(),
        ob.asks.first(),
    ) else {
        return false;
    };
    let (Ok(bid_p), Ok(bid_q), Ok(ask_p), Ok(ask_q)) = (
        Decimal::from_str(b0[0]),
        Decimal::from_str(b0[1]),
        Decimal::from_str(a0[0]),
        Decimal::from_str(a0[1]),
    ) else {
        return false;
    };
    if bid_p <= Decimal::ZERO || ask_p <= Decimal::ZERO || bid_p >= ask_p {
        ctx.store.invalidate_book(
            ExchangeId::Bybit,
            symbol,
            ctx.instrument,
            "bybit_crossed_l1_bbo",
        );
        return false;
    }
    let seq = if ob.seq > 0 {
        ob.seq
    } else {
        crate::market::next_monotonic_ws_synthetic_seq()
    };
    ctx.store.update_bbo(BboUpdate {
        exchange: ExchangeId::Bybit,
        symbol,
        instrument: ctx.instrument,
        best_bid: PriceLevel::new(bid_p, bid_q),
        best_ask: PriceLevel::new(ask_p, ask_q),
        timestamp_ms: ctx.now_ms,
        sequence: seq,
    });
    true
}

fn apply_bybit_l50_book(
    raw_json: &str,
    msg_type: &str,
    ctx: &BybitIngestContext<'_>,
    books: &mut HashMap<String, LocalBybitBook>,
) -> BybitIngestOutcome {
    let Ok(ob) = serde_json::from_str::<BybitOrderbookBorrowed<'_>>(raw_json) else {
        return BybitIngestOutcome::Ignored;
    };
    let Some(symbol) = ctx.symbol_map.get(ob.symbol) else {
        return BybitIngestOutcome::Ignored;
    };
    let entry = books.entry(symbol.clone()).or_default();
    match entry.apply(msg_type, ob.update_id, &ob.bids, &ob.asks, ob.seq) {
        BybitBookApplyOutcome::Ignored => return BybitIngestOutcome::Ignored,
        BybitBookApplyOutcome::NeedResync => {
            ctx.store.invalidate_book(
                ExchangeId::Bybit,
                symbol,
                ctx.instrument,
                "bybit_sequence_gap_or_crossed",
            );
            return BybitIngestOutcome::NeedResubscribe(ob.symbol.to_string());
        }
        BybitBookApplyOutcome::Applied => {}
    }
    let (bids, asks) = entry.top_levels(ctx.export_depth.clamp(1, BYBIT_MAX_EXPORT_DEPTH));
    if bids.is_empty() || asks.is_empty() {
        ctx.store.invalidate_book(
            ExchangeId::Bybit,
            symbol,
            ctx.instrument,
            "bybit_empty_book",
        );
        return BybitIngestOutcome::NeedResubscribe(ob.symbol.to_string());
    }
    ctx.store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Bybit,
        symbol: symbol.clone(),
        instrument: ctx.instrument,
        bids,
        asks,
        timestamp_ms: ctx.now_ms,
        sequence: entry.seq,
        source: FeedSource::LiveWs,
    });
    BybitIngestOutcome::Applied
}

fn apply_bybit_ticker(raw_json: &str, ctx: &BybitIngestContext<'_>) -> bool {
    let Ok(tk) = serde_json::from_str::<BybitTickerBorrowed<'_>>(raw_json) else {
        return false;
    };
    let Some(symbol) = ctx.symbol_map.get(tk.symbol) else {
        return false;
    };
    let prev = ctx.store.get_funding(ExchangeId::Bybit, symbol);
    let parsed_rate = tk
        .funding_rate
        .and_then(|v| Decimal::from_str(v.trim()).ok());
    let Some(rate) = parsed_rate.or_else(|| prev.as_ref().map(|p| p.funding_rate)) else {
        return false;
    };
    let parsed_mark = tk
        .mark_price
        .and_then(|v| Decimal::from_str(v.trim()).ok())
        .filter(|p| *p > Decimal::ZERO);
    let mark = parsed_mark
        .or_else(|| {
            prev.as_ref()
                .map(|p| p.mark_price)
                .filter(|p| *p > Decimal::ZERO)
        })
        .unwrap_or(Decimal::ZERO);
    let parsed_index = tk
        .index_price
        .and_then(|v| Decimal::from_str(v.trim()).ok())
        .filter(|p| *p > Decimal::ZERO);
    let index = parsed_index
        .or_else(|| {
            prev.as_ref()
                .map(|p| p.index_price)
                .filter(|p| *p > Decimal::ZERO)
        })
        .unwrap_or(mark);
    let parsed_next_ft = tk
        .next_funding_time
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|&ts| ts > 0);
    let next_ft = parsed_next_ft
        .or_else(|| {
            prev.as_ref()
                .map(|p| p.next_funding_time_ms)
                .filter(|&ts| ts > 0)
        })
        .unwrap_or(0);
    if parsed_rate.is_none()
        && parsed_mark.is_none()
        && parsed_index.is_none()
        && parsed_next_ft.is_none()
    {
        return false;
    }
    ctx.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Bybit,
        symbol: symbol.clone(),
        funding_rate: rate,
        mark_price: mark,
        index_price: index,
        next_funding_time_ms: next_ft,
        timestamp_ms: ctx.now_ms,
        source: FeedSource::LiveWs,
    });
    true
}

struct BybitSessionSpec<'a> {
    url: &'a str,
    symbols: &'a [String],
    instrument: InstrumentType,
    symbol_map: &'a HashMap<String, String>,
    depth_tier: crate::subscription::DepthTier,
}

fn bybit_export_depth_for(tier: crate::subscription::DepthTier) -> usize {
    match tier {
        crate::subscription::DepthTier::Bbo => 1,
        crate::subscription::DepthTier::L2Top5 => 5,
        crate::subscription::DepthTier::L2Top20
        | crate::subscription::DepthTier::L2Incremental50 => BYBIT_MAX_EXPORT_DEPTH,
    }
}

/// 启动 Bybit V5 低延迟公开行情流（默认纯 BBO `orderbook.1` + 资金费 `tickers`，绝不隐式订阅 `orderbook.50`）。
pub async fn run_bybit_feed(
    cfg: ExchangeEndpointConfig,
    symbols: Vec<String>,
    instrument: InstrumentType,
    store: MarketStore,
    shutdown: watch::Receiver<bool>,
) {
    run_bybit_feed_with_depth(
        cfg,
        symbols,
        instrument,
        crate::subscription::DepthTier::Bbo,
        store,
        shutdown,
    )
    .await;
}

/// 按显式深度档位启动 Bybit V5 低延迟公开行情流：`L2Top5` 导出前 5 档，`L2Top20`/`L2Incremental50` 导出全量 50 档。
#[allow(clippy::too_many_arguments)]
pub async fn run_bybit_feed_with_depth(
    cfg: ExchangeEndpointConfig,
    symbols: Vec<String>,
    instrument: InstrumentType,
    depth_tier: crate::subscription::DepthTier,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    let url = match instrument {
        InstrumentType::Spot => cfg.spot_ws_url.clone(),
        InstrumentType::Perp => cfg.perp_ws_url.clone(),
    };
    let symbol_map = build_bybit_symbol_lookup(&symbols, instrument);
    let spec = BybitSessionSpec {
        url: &url,
        symbols: &symbols,
        instrument,
        symbol_map: &symbol_map,
        depth_tier,
    };

    let mut backoff_secs = BYBIT_INITIAL_BACKOFF_SECS;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let session_started = std::time::Instant::now();
        match connect_bybit_once(&spec, &store, &mut shutdown).await {
            Ok(()) => break,
            Err(err) => {
                if session_started.elapsed() >= Duration::from_secs(10) {
                    backoff_secs = BYBIT_INITIAL_BACKOFF_SECS;
                }
                let err_str = err.to_string();
                store.record_feed_error(
                    ExchangeId::Bybit,
                    format!("{} WS: {}", instrument, err_str),
                );
                warn!(
                    exchange = "bybit",
                    instrument = %instrument,
                    error = %err_str,
                    retry_secs = backoff_secs,
                    "Bybit 行情 WebSocket 连接中断，准备自动重连"
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown.changed() => break,
                }
                backoff_secs = (backoff_secs * 2).min(BYBIT_MAX_BACKOFF_SECS);
            }
        }
    }
}

async fn connect_bybit_once(
    spec: &BybitSessionSpec<'_>,
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut ws, _) = connect_low_latency_ws(spec.url).await?;
    info!(
        instrument = %spec.instrument,
        pairs = spec.symbols.len(),
        "Connected to Bybit V5 low-latency WebSocket (TCP_NODELAY + 10ms orderbook.1 + orderbook.50)"
    );

    // 逐币对独立发送订阅帧，避免单个未上市交叉币对导致整批订阅失败
    for sym in spec.symbols {
        let ex_sym = to_exchange_symbol(ExchangeId::Bybit, sym, spec.instrument);
        let mut sub_args = vec![format!("orderbook.1.{}", ex_sym)];
        if spec.depth_tier > crate::subscription::DepthTier::Bbo {
            sub_args.push(format!("orderbook.50.{}", ex_sym));
        }
        if spec.instrument == InstrumentType::Perp {
            sub_args.push(format!("tickers.{}", ex_sym));
        }
        ws.send(Message::Text(
            json!({ "op": "subscribe", "args": sub_args }).to_string(),
        ))
        .await?;
    }

    let mut books: HashMap<String, LocalBybitBook> = HashMap::with_capacity(spec.symbols.len());
    let mut ping_interval = tokio::time::interval(Duration::from_secs(BYBIT_PING_INTERVAL_SECS));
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
                    anyhow::bail!(
                        "Bybit {} WS read watchdog timed out after {}s silence",
                        spec.instrument,
                        BYBIT_PING_INTERVAL_SECS
                    );
                }
                received_since_last_ping = false;
                tokio::time::timeout(
                    Duration::from_secs(BYBIT_SEND_TIMEOUT_SECS),
                    ws.send(Message::Text(json!({"op": "ping"}).to_string())),
                )
                .await??;
            }
            msg = ws.next() => {
                let Some(msg) = msg else {
                    anyhow::bail!("Bybit WS stream closed");
                };
                received_since_last_ping = true;
                match msg? {
                    Message::Text(text) => {
                        let now_ms = Utc::now().timestamp_millis();
                        store.record_ws_heartbeat(ExchangeId::Bybit, spec.instrument, now_ms);
                        let ctx = BybitIngestContext {
                            instrument: spec.instrument,
                            symbol_map: spec.symbol_map,
                            store,
                            now_ms,
                            export_depth: bybit_export_depth_for(spec.depth_tier),
                        };
                        if let BybitIngestOutcome::NeedResubscribe(ex_sym) =
                            ingest_bybit_ws_frame_with_outcome(&text, &ctx, &mut books)
                        {
                            warn!(
                                exchange = "bybit",
                                instrument = %spec.instrument,
                                symbol = %ex_sym,
                                "Bybit orderbook sequence gap or crossed book detected; invalidating book and resubscribing fresh snapshot"
                            );
                            let mut topics = vec![format!("orderbook.1.{}", ex_sym)];
                            if spec.depth_tier > crate::subscription::DepthTier::Bbo {
                                topics.push(format!("orderbook.50.{}", ex_sym));
                            }
                            tokio::time::timeout(
                                Duration::from_secs(BYBIT_SEND_TIMEOUT_SECS),
                                ws.send(Message::Text(
                                    json!({ "op": "unsubscribe", "args": topics }).to_string(),
                                )),
                            )
                            .await??;
                            tokio::time::timeout(
                                Duration::from_secs(BYBIT_SEND_TIMEOUT_SECS),
                                ws.send(Message::Text(
                                    json!({ "op": "subscribe", "args": topics }).to_string(),
                                )),
                            )
                            .await??;
                        }
                    }
                    Message::Ping(payload) => {
                        ws.send(Message::Pong(payload)).await?;
                    }
                    Message::Pong(_) => {}
                    Message::Close(_) => anyhow::bail!("Bybit WS server sent close"),
                    _ => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn bybit_sequence_gap_invalidates_book_and_recovers_on_fresh_snapshot() {
        let store = MarketStore::new();
        let symbols = vec!["BTC/USDT".to_string()];
        let symbol_map = build_bybit_symbol_lookup(&symbols, InstrumentType::Perp);
        let mut books = HashMap::new();
        let now_ms = Utc::now().timestamp_millis();
        let ctx = BybitIngestContext {
            instrument: InstrumentType::Perp,
            symbol_map: &symbol_map,
            store: &store,
            now_ms,
            export_depth: 50,
        };

        let snap = json!({
            "topic": "orderbook.50.BTCUSDT",
            "type": "snapshot",
            "ts": now_ms,
            "data": { "s": "BTCUSDT", "b": [["95000", "2.0"]], "a": [["95001", "1.5"]], "u": 100, "seq": 5001 }
        })
        .to_string();
        assert_eq!(
            ingest_bybit_ws_frame_with_outcome(&snap, &ctx, &mut books),
            BybitIngestOutcome::Applied
        );
        assert!(store
            .get_book(ExchangeId::Bybit, "BTC/USDT", InstrumentType::Perp)
            .is_some());

        // 连续 delta u = 101 正常应用
        let delta_ok = json!({
            "topic": "orderbook.50.BTCUSDT",
            "type": "delta",
            "ts": now_ms + 10,
            "data": { "s": "BTCUSDT", "b": [["95000.5", "1.0"]], "a": [], "u": 101, "seq": 5002 }
        })
        .to_string();
        assert_eq!(
            ingest_bybit_ws_frame_with_outcome(&delta_ok, &ctx, &mut books),
            BybitIngestOutcome::Applied
        );

        // 跳号 delta u = 103 (`103 != 101 + 1`) 必须立即作废 MarketStore 并返回 NeedResubscribe
        let delta_gap = json!({
            "topic": "orderbook.50.BTCUSDT",
            "type": "delta",
            "ts": now_ms + 20,
            "data": { "s": "BTCUSDT", "b": [["95002", "1.0"]], "a": [], "u": 103, "seq": 5004 }
        })
        .to_string();
        assert_eq!(
            ingest_bybit_ws_frame_with_outcome(&delta_gap, &ctx, &mut books),
            BybitIngestOutcome::NeedResubscribe("BTCUSDT".to_string())
        );
        assert!(
            store
                .get_book(ExchangeId::Bybit, "BTC/USDT", InstrumentType::Perp)
                .is_none(),
            "gapped Bybit orderbook must be invalidated immediately"
        );

        // 重订阅后新多档 L2 snapshot (u = 200) 恢复正常更新
        let recovery_snap = json!({
            "topic": "orderbook.50.BTCUSDT",
            "type": "snapshot",
            "ts": now_ms + 30,
            "data": { "s": "BTCUSDT", "b": [["95010", "3.0"], ["95009", "1.5"]], "a": [["95011", "2.0"], ["95012", "1.0"]], "u": 200, "seq": 5010 }
        })
        .to_string();
        assert_eq!(
            ingest_bybit_ws_frame_with_outcome(&recovery_snap, &ctx, &mut books),
            BybitIngestOutcome::Applied
        );
        let recovered = store
            .get_book(ExchangeId::Bybit, "BTC/USDT", InstrumentType::Perp)
            .expect("recovered snapshot");
        assert_eq!(recovered.bids[0].price, dec!(95010));
    }

    #[test]
    fn bybit_tickers_delta_merges_omitted_fields_without_zeroing_mark_or_funding_time() {
        let store = MarketStore::new();
        let symbols = vec!["BTC/USDT".to_string()];
        let symbol_map = build_bybit_symbol_lookup(&symbols, InstrumentType::Perp);
        let mut books = HashMap::new();
        let now_ms = Utc::now().timestamp_millis();
        let ctx = BybitIngestContext {
            instrument: InstrumentType::Perp,
            symbol_map: &symbol_map,
            store: &store,
            now_ms,
            export_depth: 50,
        };

        let snap_ticker = json!({
            "topic": "tickers.BTCUSDT",
            "type": "snapshot",
            "ts": now_ms,
            "data": {
                "symbol": "BTCUSDT",
                "fundingRate": "0.0001",
                "markPrice": "95000.5",
                "indexPrice": "94995.0",
                "nextFundingTime": (now_ms + 3_600_000).to_string()
            }
        })
        .to_string();
        assert!(ingest_bybit_ws_frame(&snap_ticker, &ctx, &mut books));

        // 仅含 fundingRate 的增量帧不得抹零 markPrice / indexPrice / nextFundingTime
        let delta_rate_only = json!({
            "topic": "tickers.BTCUSDT",
            "type": "delta",
            "ts": now_ms + 50,
            "data": {
                "symbol": "BTCUSDT",
                "fundingRate": "0.00015"
            }
        })
        .to_string();
        assert!(ingest_bybit_ws_frame(&delta_rate_only, &ctx, &mut books));
        let tick = store
            .get_funding(ExchangeId::Bybit, "BTC/USDT")
            .expect("merged funding tick");
        assert_eq!(tick.funding_rate, dec!(0.00015));
        assert_eq!(tick.mark_price, dec!(95000.5));
        assert_eq!(tick.index_price, dec!(94995.0));
        assert_eq!(tick.next_funding_time_ms, now_ms + 3_600_000);

        // 仅含 markPrice 的增量帧同样应保留已有 fundingRate 与 nextFundingTime
        let delta_mark_only = json!({
            "topic": "tickers.BTCUSDT",
            "type": "delta",
            "ts": now_ms + 100,
            "data": {
                "symbol": "BTCUSDT",
                "markPrice": "95120.0"
            }
        })
        .to_string();
        assert!(ingest_bybit_ws_frame(&delta_mark_only, &ctx, &mut books));
        let tick2 = store.get_funding(ExchangeId::Bybit, "BTC/USDT").unwrap();
        assert_eq!(tick2.funding_rate, dec!(0.00015));
        assert_eq!(tick2.mark_price, dec!(95120.0));
        assert_eq!(tick2.next_funding_time_ms, now_ms + 3_600_000);
    }
}
