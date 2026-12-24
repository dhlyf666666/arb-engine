use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use chrono::Utc;
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use parking_lot::RwLock;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

use crate::catalog::{resolve_contract_multiplier, InstrumentCatalog};
use crate::config::FeedMode;
use crate::execution::live::{sign_binance_query, sign_okx_request, CredentialVault};
use crate::execution::venues::{
    base_qty_to_contracts, normalize_compact_quote_symbol, parse_json_decimal,
    quantize_base_order_with_catalog, quantize_perp_limit_price, resolve_fee_asset_or_default,
    sanitize_okx_cl_ord_id, VenuePlaceError,
};
use crate::market::connect_low_latency_ws;
use crate::persistence::ConfigManager;
use crate::types::{
    to_exchange_symbol, ExchangeId, InstrumentType, MakerOrderProgress, OrderRequest, OrderType,
    Side,
};

const BINANCE_SPOT_WS_TRADE_URL: &str = "wss://ws-api.binance.com:443/ws-api/v3";
const BINANCE_SPOT_WS_TRADE_TESTNET_URL: &str = "wss://ws-api.testnet.binance.vision/ws-api/v3";
const BINANCE_PERP_WS_TRADE_URL: &str = "wss://ws-fapi.binance.com/ws-fapi/v1";
const BINANCE_PERP_WS_TRADE_TESTNET_URL: &str = "wss://testnet.binancefuture.com/ws-fapi/v1";
const OKX_PRIVATE_WS_TRADE_URL: &str = "wss://ws.okx.com:8443/ws/v5/private";
const OKX_PRIVATE_WS_TRADE_TESTNET_URL: &str =
    "wss://wspap.okx.com:8443/ws/v5/private?brokerId=9999";
const BYBIT_V5_WS_TRADE_URL: &str = "wss://stream.bybit.com/v5/trade";
const BYBIT_V5_WS_TRADE_TESTNET_URL: &str = "wss://stream-testnet.bybit.com/v5/trade";

const WS_ORDER_ACK_TIMEOUT_MS: u64 = 2_500;
/// 常驻鉴权交易 WebSocket 心跳与静默读超时看门狗周期（15 秒无任何入站帧即主动重连）。
const WS_PING_INTERVAL_SECS: u64 = 15;
const WS_CREDENTIAL_POLL_SECS: u64 = 3;
const WS_RECV_WINDOW_MS: u64 = 5_000;
const BYBIT_AUTH_EXPIRY_OFFSET_MS: i64 = 10_000;
/// 私有 WebSocket 订单进度缓存惰性清理节流周期（毫秒，每 30s 最多触发一次）。
const ORDER_PROGRESS_PRUNE_INTERVAL_MS: i64 = 30_000;
/// 私有 WebSocket 订单进度缓存最大保留时长（5 分钟），彻底杜绝长稳运行内存泄漏。
const ORDER_PROGRESS_TTL_MS: i64 = 300_000;

/// 常驻 WebSocket 交易通道发单五态分类结果：严格区分「未发往线路可回退 REST」「同步撮合确认（含权威手续费与 trade_id）」「异步入队待查单」「零敞口明确拒单」与「在途未知超时」。
#[derive(Debug)]
pub enum WsPlaceOutcome {
    /// WS 未就绪或当前任务绑定了子账户覆盖，零副作用安全回退 REST。
    Unavailable,
    /// 交易所已在 WS 响应帧内返回最终撮合成交数量、均价及可选权威手续费、成交 ID 与原生更新时间（如 Binance `RESULT` 模式）。
    ConfirmedFill {
        order_id: String,
        filled_qty: Decimal,
        avg_price: Decimal,
        reported_fee: Option<Decimal>,
        reported_fee_asset: Option<String>,
        trade_ids: Vec<String>,
        venue_updated_at_ms: Option<i64>,
    },
    /// 交易所仅返回异步入队 `ordId` / `orderId`（如 OKX `code == "0"`、Bybit `retCode == 0`），吃单需继续轮询确认实际成交量。
    AsyncQueued {
        order_id: String,
    },
    /// 发单前参数不满足最小张数/步长或交易所返回确定性业务拒单码，确认零敞口。
    RejectedZeroExposure(anyhow::Error),
    /// 报文已发出但遭遇 ACK 超时、连接断开或网关不确定态错误码（`-1007` / `50004` / `10016` / `170007`），禁止盲目当拒单。
    Ambiguous(anyhow::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum WsTradeChannel {
    BinanceSpot,
    BinancePerp,
    OkxPrivate,
    BybitV5,
}

#[derive(Debug)]
enum WsVenueAckError {
    Rejected(anyhow::Error),
    Ambiguous(anyhow::Error),
}

type PendingOrderMap = Arc<
    DashMap<
        String,
        (
            WsTradeChannel,
            oneshot::Sender<std::result::Result<Value, WsVenueAckError>>,
        ),
    >,
>;
type TimedOrderProgressMap = Arc<DashMap<String, (MakerOrderProgress, i64)>>;

pub type WsTradeGateway = WsTradeMultiplexer;

/// 单条常驻 WebSocket 交易专线的物理双通道发送句柄：
/// - `escape_tx` 专供撤单（`Cancel`）、只减仓（`reduce_only`）与回滚平仓（`is_rollback`），独立配额缓冲并享有写循环 `biased` 抢占权；
/// - `normal_tx` 承载常规新开仓订单，彻底消除队头阻塞与逃生通道饥饿。
#[derive(Clone)]
struct WsChannelSenders {
    escape_tx: mpsc::Sender<String>,
    normal_tx: mpsc::Sender<String>,
}

/// 维护 Binance、OKX、Bybit 免 VIP 常驻鉴权 WebSocket 交易长连接，提供按请求 ID 并发复用的毫秒级发单通道。
#[derive(Clone)]
pub struct WsTradeMultiplexer {
    config_mgr: ConfigManager,
    vault: CredentialVault,
    catalog: Arc<RwLock<Option<InstrumentCatalog>>>,
    senders: Arc<RwLock<BTreeMap<usize, WsChannelSenders>>>,
    pending: PendingOrderMap,
    order_progress: TimedOrderProgressMap,
    last_progress_prune_ms: Arc<AtomicI64>,
    fill_notify: Arc<Notify>,
    req_seq: Arc<AtomicU64>,
}

impl WsTradeMultiplexer {
    pub fn new(config_mgr: ConfigManager, vault: CredentialVault) -> Self {
        Self {
            config_mgr,
            vault,
            catalog: Arc::new(RwLock::new(None)),
            senders: Arc::new(RwLock::new(BTreeMap::new())),
            pending: Arc::new(DashMap::new()),
            order_progress: Arc::new(DashMap::new()),
            last_progress_prune_ms: Arc::new(AtomicI64::new(0)),
            fill_notify: Arc::new(Notify::new()),
            req_seq: Arc::new(AtomicU64::new(1)),
        }
    }

    /// 挂载实时同步的 `InstrumentCatalog`，使 WS 发单与私有成交推送使用权威合约面值与步长。
    pub fn attach_catalog(&self, catalog: InstrumentCatalog) {
        *self.catalog.write() = Some(catalog);
    }

    /// 获取当前已挂载的 `InstrumentCatalog` 克隆快照。
    pub fn catalog_snapshot(&self) -> Option<InstrumentCatalog> {
        self.catalog.read().clone()
    }

    /// 读取私有 WebSocket 推送缓存中的订单最新成交进度（零网络往返）。
    pub fn cached_maker_progress(&self, exchange_order_id: &str) -> Option<MakerOrderProgress> {
        self.order_progress
            .get(exchange_order_id)
            .map(|e| e.value().0.clone())
    }

    /// 按交易所子账户隔离规则读取私有 WebSocket 订单进度缓存（绑定了子账户时自动跳过主账户缓存）。
    pub fn cached_maker_progress_for(
        &self,
        exchange: ExchangeId,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        if self.vault.has_active_scoped_account(exchange) {
            return None;
        }
        self.cached_maker_progress(exchange_order_id)
    }

    /// 仅当私有 WebSocket 订单缓存处于终态且更新时间不超过 `max_age_ms` 时返回（非终态或陈旧缓存一律返回 `None` 以强制回退 REST 查单）。
    pub fn fresh_terminal_maker_progress_for(
        &self,
        exchange: ExchangeId,
        exchange_order_id: &str,
        max_age_ms: i64,
    ) -> Option<MakerOrderProgress> {
        if self.vault.has_active_scoped_account(exchange) {
            return None;
        }
        let now_ms = Utc::now().timestamp_millis();
        let hit = self.order_progress.get(exchange_order_id)?;
        let (ref prog, ts_ms) = *hit.value();
        if prog.is_terminal && now_ms.saturating_sub(ts_ms) <= max_age_ms {
            Some(prog.clone())
        } else {
            None
        }
    }

    /// 连接断开时立即排空指定通道上所有在途挂起请求并标记为 `Ambiguous`，消除无谓等待超时且防止误判零敞口。
    fn drain_pending_for_channel_as_ambiguous(&self, ch: WsTradeChannel, reason: &str) {
        let keys: Vec<String> = self
            .pending
            .iter()
            .filter(|entry| entry.value().0 == ch)
            .map(|entry| entry.key().clone())
            .collect();
        for key in keys {
            if let Some((_, (_, tx))) = self.pending.remove(&key) {
                let _ = tx.send(Err(WsVenueAckError::Ambiguous(anyhow!(
                    "WS trade channel {:?} disconnected while awaiting ack: {}",
                    ch,
                    reason
                ))));
            }
        }
    }

    /// 获取私有 WebSocket 成交通知唤醒句柄，供被动挂单状态机毫秒级响应成交事件。
    pub fn fill_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.fill_notify)
    }

    fn channel_slot(ch: WsTradeChannel) -> usize {
        match ch {
            WsTradeChannel::BinanceSpot => 0,
            WsTradeChannel::BinancePerp => 1,
            WsTradeChannel::OkxPrivate => 2,
            WsTradeChannel::BybitV5 => 3,
        }
    }

    fn set_sender(&self, ch: WsTradeChannel, tx: Option<WsChannelSenders>) {
        let slot = Self::channel_slot(ch);
        let mut guard = self.senders.write();
        match tx {
            Some(sender) => {
                guard.insert(slot, sender);
            }
            None => {
                guard.remove(&slot);
            }
        }
    }

    fn get_sender(&self, ch: WsTradeChannel) -> Option<WsChannelSenders> {
        self.senders.read().get(&Self::channel_slot(ch)).cloned()
    }

    fn next_req_id(&self, prefix: &str) -> String {
        let n = self.req_seq.fetch_add(1, Ordering::Relaxed);
        format!("{}-{}-{}", prefix, Utc::now().timestamp_millis(), n)
    }

    fn resolve_channel(exchange: ExchangeId, instrument: InstrumentType) -> Option<WsTradeChannel> {
        match (exchange, instrument) {
            (ExchangeId::Binance, InstrumentType::Spot) => Some(WsTradeChannel::BinanceSpot),
            (ExchangeId::Binance, InstrumentType::Perp) => Some(WsTradeChannel::BinancePerp),
            (ExchangeId::Okx, _) => Some(WsTradeChannel::OkxPrivate),
            (ExchangeId::Bybit, _) => Some(WsTradeChannel::BybitV5),
            _ => None,
        }
    }

    /// 尝试通过常驻 WebSocket 交易连接极速撤销被动挂单；未建连或绑定了子账户时返回 `None` 以便无缝回退 REST 撤单。
    pub async fn try_cancel_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<Result<()>> {
        if self.vault.has_active_scoped_account(req.exchange) {
            return None;
        }
        let ch = Self::resolve_channel(req.exchange, req.instrument)?;
        let senders = self.get_sender(ch)?;
        let (req_id, frame_str) = self.build_outbound_cancel_frame(ch, req, exchange_order_id)?;
        let (ack_tx, ack_rx) = oneshot::channel();
        self.pending.insert(req_id.clone(), (ch, ack_tx));
        if senders.escape_tx.try_send(frame_str).is_err() {
            self.pending.remove(&req_id);
            return None;
        }
        let wait_res =
            tokio::time::timeout(Duration::from_millis(WS_ORDER_ACK_TIMEOUT_MS), ack_rx).await;
        self.pending.remove(&req_id);
        match wait_res {
            Ok(Ok(Ok(_))) => Some(Ok(())),
            Ok(Ok(Err(WsVenueAckError::Rejected(err) | WsVenueAckError::Ambiguous(err)))) => {
                Some(Err(err))
            }
            Ok(Err(_)) => Some(Err(anyhow!("WS trade channel closed during cancel"))),
            Err(_) => Some(Err(anyhow!("WS cancel ack timed out"))),
        }
    }

    /// 尝试通过常驻 WebSocket 交易连接直接下单并输出精确五态分类（区分同步成交、异步入队、零敞口拒单与超时不确定态）。
    pub async fn try_place_order_classified(&self, req: &OrderRequest) -> WsPlaceOutcome {
        if self.vault.has_active_scoped_account(req.exchange) {
            return WsPlaceOutcome::Unavailable;
        }
        let Some(ch) = Self::resolve_channel(req.exchange, req.instrument) else {
            return WsPlaceOutcome::Unavailable;
        };
        let Some(senders) = self.get_sender(ch) else {
            return WsPlaceOutcome::Unavailable;
        };
        let (req_id, frame_str) = match self.build_outbound_order_frame(ch, req) {
            Ok(Some(pair)) => pair,
            Ok(None) => return WsPlaceOutcome::Unavailable,
            Err(VenuePlaceError::RejectedZeroExposure(err)) => {
                return WsPlaceOutcome::RejectedZeroExposure(err);
            }
            Err(VenuePlaceError::AmbiguousInFlight(err)) => {
                return WsPlaceOutcome::Ambiguous(err);
            }
        };
        let (ack_tx, ack_rx) = oneshot::channel();
        self.pending.insert(req_id.clone(), (ch, ack_tx));

        // 逃生减仓（reduce_only）与回滚平仓（is_rollback）走高优先级独立 escape_tx，永不被新开仓队列队头阻塞
        let target_tx = if req.reduce_only || req.is_rollback {
            &senders.escape_tx
        } else {
            &senders.normal_tx
        };

        // 在报文真正进入发送通道前若连接已关闭，立即清理挂起项并返回 Unavailable 走 REST，绝不产生重复发单
        if target_tx.try_send(frame_str).is_err() {
            self.pending.remove(&req_id);
            return WsPlaceOutcome::Unavailable;
        }

        let wait_res =
            tokio::time::timeout(Duration::from_millis(WS_ORDER_ACK_TIMEOUT_MS), ack_rx).await;
        self.pending.remove(&req_id);

        match wait_res {
            Ok(Ok(Ok(resp_val))) => classify_ws_order_ack_payload(req, &resp_val),
            Ok(Ok(Err(WsVenueAckError::Rejected(err)))) => {
                WsPlaceOutcome::RejectedZeroExposure(err)
            }
            Ok(Ok(Err(WsVenueAckError::Ambiguous(err)))) => WsPlaceOutcome::Ambiguous(err),
            Ok(Err(_)) => WsPlaceOutcome::Ambiguous(anyhow!(
                "WS trade channel closed while awaiting order ack"
            )),
            Err(_) => WsPlaceOutcome::Ambiguous(anyhow!(
                "WS trade order ack timed out after {}ms",
                WS_ORDER_ACK_TIMEOUT_MS
            )),
        }
    }

    /// 兼容旧签名的 WS 发单入口。
    pub async fn try_place_order(
        &self,
        req: &OrderRequest,
    ) -> Option<Result<(String, Decimal, Decimal)>> {
        match self.try_place_order_classified(req).await {
            WsPlaceOutcome::Unavailable => None,
            WsPlaceOutcome::ConfirmedFill {
                order_id,
                filled_qty,
                avg_price,
                ..
            } => Some(Ok((order_id, filled_qty, avg_price))),
            WsPlaceOutcome::AsyncQueued { order_id } => {
                Some(Ok((order_id, Decimal::ZERO, req.limit_price.unwrap_or(Decimal::ZERO))))
            }
            WsPlaceOutcome::RejectedZeroExposure(err) | WsPlaceOutcome::Ambiguous(err) => {
                Some(Err(err))
            }
        }
    }

    fn build_outbound_order_frame(
        &self,
        ch: WsTradeChannel,
        req: &OrderRequest,
    ) -> std::result::Result<Option<(String, String)>, VenuePlaceError> {
        let now_ms = Utc::now().timestamp_millis() + self.vault.active_clock_offset_ms(req.exchange);
        let cat_snap = self.catalog_snapshot();
        match ch {
            WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => {
                let creds = self.vault.get();
                let Some(api_key) = creds.binance_key.as_deref() else {
                    return Ok(None);
                };
                let Some(secret) = creds.binance_secret.as_deref() else {
                    return Ok(None);
                };
                let req_id = self.next_req_id("bn");
                let frame = build_binance_ws_order_frame(&req_id, req, api_key, secret, now_ms);
                Ok(Some((req_id, frame.to_string())))
            }
            WsTradeChannel::OkxPrivate => {
                let req_id = self.next_req_id("okx");
                let (frame, _) = try_build_okx_ws_order_frame(&req_id, req, cat_snap.as_ref())?;
                Ok(Some((req_id, frame.to_string())))
            }
            WsTradeChannel::BybitV5 => {
                let quantized =
                    quantize_base_order_with_catalog(cat_snap.as_ref(), req, "Bybit WS")?;
                let req_id = self.next_req_id("byb");
                let frame = build_bybit_ws_order_frame(&req_id, &quantized, now_ms);
                Ok(Some((req_id, frame.to_string())))
            }
        }
    }

    fn build_outbound_cancel_frame(
        &self,
        ch: WsTradeChannel,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<(String, String)> {
        let now_ms = Utc::now().timestamp_millis() + self.vault.active_clock_offset_ms(req.exchange);
        match ch {
            WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => {
                let creds = self.vault.get();
                let api_key = creds.binance_key.as_deref()?;
                let secret = creds.binance_secret.as_deref()?;
                let req_id = self.next_req_id("bnc");
                let frame = build_binance_ws_cancel_frame(
                    &req_id,
                    req,
                    exchange_order_id,
                    api_key,
                    secret,
                    now_ms,
                );
                Some((req_id, frame.to_string()))
            }
            WsTradeChannel::OkxPrivate => {
                let req_id = self.next_req_id("okxc");
                let inst_id = to_exchange_symbol(ExchangeId::Okx, &req.symbol, req.instrument);
                let frame = json!({
                    "id": req_id,
                    "op": "cancel-order",
                    "args": [{
                        "instId": inst_id,
                        "ordId": exchange_order_id
                    }]
                });
                Some((req_id, frame.to_string()))
            }
            WsTradeChannel::BybitV5 => {
                let req_id = self.next_req_id("bybc");
                let category = match req.instrument {
                    InstrumentType::Spot => "spot",
                    InstrumentType::Perp => "linear",
                };
                let symbol = to_exchange_symbol(ExchangeId::Bybit, &req.symbol, req.instrument);
                let frame = json!({
                    "reqId": req_id,
                    "header": {
                        "X-BAPI-TIMESTAMP": now_ms.to_string(),
                        "X-BAPI-RECV-WINDOW": WS_RECV_WINDOW_MS.to_string()
                    },
                    "op": "order.cancel",
                    "args": [{
                        "category": category,
                        "symbol": symbol,
                        "orderId": exchange_order_id
                    }]
                });
                Some((req_id, frame.to_string()))
            }
        }
    }

    /// 启动三大所常驻鉴权 WebSocket 交易专线守护协程（仅在对应交易所启用且已配置 API Key 时自动建连保活）。
    pub fn spawn_sessions(&self, shutdown: watch::Receiver<bool>) -> Vec<JoinHandle<()>> {
        vec![
            self.spawn_single_channel_daemon(WsTradeChannel::BinanceSpot, shutdown.clone()),
            self.spawn_single_channel_daemon(WsTradeChannel::BinancePerp, shutdown.clone()),
            self.spawn_single_channel_daemon(WsTradeChannel::OkxPrivate, shutdown.clone()),
            self.spawn_single_channel_daemon(WsTradeChannel::BybitV5, shutdown),
        ]
    }

    fn spawn_single_channel_daemon(
        &self,
        ch: WsTradeChannel,
        mut shutdown: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let mux = self.clone();
        tokio::spawn(async move {
            let mut backoff_secs = 2u64;
            loop {
                if *shutdown.borrow() {
                    break;
                }
                if !mux.is_channel_ready_to_connect(ch) {
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(WS_CREDENTIAL_POLL_SECS)) => {}
                        _ = shutdown.changed() => break,
                    }
                    continue;
                }
                match mux.run_authenticated_ws_session(ch, &mut shutdown).await {
                    Ok(()) => {
                        mux.set_sender(ch, None);
                        mux.drain_pending_for_channel_as_ambiguous(ch, "graceful shutdown");
                        break;
                    }
                    Err(err) => {
                        mux.set_sender(ch, None);
                        mux.drain_pending_for_channel_as_ambiguous(ch, &err.to_string());
                        debug!(channel = ?ch, error = %err, "WS trade session disconnected, scheduling reconnect");
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                            _ = shutdown.changed() => break,
                        }
                        backoff_secs = (backoff_secs * 2).min(30);
                    }
                }
            }
            mux.set_sender(ch, None);
            mux.drain_pending_for_channel_as_ambiguous(ch, "daemon stopped");
        })
    }

    fn is_channel_ready_to_connect(&self, ch: WsTradeChannel) -> bool {
        let cfg = self.config_mgr.get();
        if cfg.feed_mode == FeedMode::Simulated {
            return false;
        }
        let creds = self.vault.get();
        match ch {
            WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => {
                cfg.exchanges.binance.enabled
                    && creds.binance_key.is_some()
                    && creds.binance_secret.is_some()
            }
            WsTradeChannel::OkxPrivate => {
                cfg.exchanges.okx.enabled
                    && creds.okx_key.is_some()
                    && creds.okx_secret.is_some()
                    && creds.okx_passphrase.is_some()
            }
            WsTradeChannel::BybitV5 => {
                cfg.exchanges.bybit.enabled
                    && creds.bybit_key.is_some()
                    && creds.bybit_secret.is_some()
            }
        }
    }

    fn resolve_channel_ws_url(&self, ch: WsTradeChannel) -> &'static str {
        match ch {
            WsTradeChannel::BinanceSpot => {
                if self.vault.active_is_testnet(ExchangeId::Binance) {
                    BINANCE_SPOT_WS_TRADE_TESTNET_URL
                } else {
                    BINANCE_SPOT_WS_TRADE_URL
                }
            }
            WsTradeChannel::BinancePerp => {
                if self.vault.active_is_testnet(ExchangeId::Binance) {
                    BINANCE_PERP_WS_TRADE_TESTNET_URL
                } else {
                    BINANCE_PERP_WS_TRADE_URL
                }
            }
            WsTradeChannel::OkxPrivate => {
                if self.vault.active_is_testnet(ExchangeId::Okx) {
                    OKX_PRIVATE_WS_TRADE_TESTNET_URL
                } else {
                    OKX_PRIVATE_WS_TRADE_URL
                }
            }
            WsTradeChannel::BybitV5 => {
                if self.vault.active_is_testnet(ExchangeId::Bybit) {
                    BYBIT_V5_WS_TRADE_TESTNET_URL
                } else {
                    BYBIT_V5_WS_TRADE_URL
                }
            }
        }
    }

    async fn run_authenticated_ws_session(
        &self,
        ch: WsTradeChannel,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let url = self.resolve_channel_ws_url(ch);
        let init_cred_fp = self.channel_credential_fingerprint(ch);
        let (mut ws, _) = connect_low_latency_ws(url).await?;
        self.authenticate_session_if_needed(ch, &mut ws).await?;

        let (escape_tx, mut escape_rx) = mpsc::channel::<String>(256);
        let (normal_tx, mut normal_rx) = mpsc::channel::<String>(256);
        self.set_sender(
            ch,
            Some(WsChannelSenders {
                escape_tx,
                normal_tx,
            }),
        );
        info!(channel = ?ch, "Authenticated low-latency WebSocket Trade session active (TCP_NODELAY, dual escape/normal lanes)");

        let mut ping_ticker = tokio::time::interval(Duration::from_secs(WS_PING_INTERVAL_SECS));
        ping_ticker.tick().await;
        let mut awaiting_inbound_since_ping = false;

        loop {
            tokio::select! {
                biased;

                _ = shutdown.changed() => {
                    self.set_sender(ch, None);
                    let _ = ws.close(None).await;
                    return Ok(());
                }
                Some(escape_outbound) = escape_rx.recv() => {
                    ws.send(Message::Text(escape_outbound)).await?;
                }
                incoming = ws.next() => {
                    let Some(msg) = incoming else {
                        anyhow::bail!("WS trade stream closed");
                    };
                    let cat_snap = self.catalog_snapshot();
                    match msg? {
                        Message::Text(text) => {
                            awaiting_inbound_since_ping = false;
                            dispatch_ws_trade_response(
                                ch,
                                &text,
                                cat_snap.as_ref(),
                                &self.pending,
                                &self.order_progress,
                                &self.last_progress_prune_ms,
                                &self.fill_notify,
                            );
                        }
                        Message::Ping(payload) => {
                            awaiting_inbound_since_ping = false;
                            ws.send(Message::Pong(payload)).await?;
                        }
                        Message::Pong(_) | Message::Binary(_) => {
                            awaiting_inbound_since_ping = false;
                        }
                        Message::Close(_) => anyhow::bail!("WS trade server closed session"),
                        _ => {}
                    }
                }
                _ = ping_ticker.tick() => {
                    if awaiting_inbound_since_ping {
                        self.set_sender(ch, None);
                        let _ =
                            tokio::time::timeout(Duration::from_millis(50), ws.close(None)).await;
                        anyhow::bail!(
                            "WS trade read watchdog timeout (no inbound frame within {}s on {:?})",
                            WS_PING_INTERVAL_SECS,
                            ch
                        );
                    }
                    if self.channel_credential_fingerprint(ch) != init_cred_fp
                        || !self.is_channel_ready_to_connect(ch)
                    {
                        self.set_sender(ch, None);
                        let _ =
                            tokio::time::timeout(Duration::from_millis(50), ws.close(None)).await;
                        anyhow::bail!("credentials rotated or venue disabled; recycling WS trade session");
                    }
                    awaiting_inbound_since_ping = true;
                    send_channel_keepalive_ping(ch, &mut ws).await?;
                }
                Some(normal_outbound) = normal_rx.recv() => {
                    ws.send(Message::Text(normal_outbound)).await?;
                }
            }
        }
    }

    fn channel_credential_fingerprint(
        &self,
        ch: WsTradeChannel,
    ) -> (Option<String>, Option<String>, Option<String>, bool) {
        let creds = self.vault.get();
        match ch {
            WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => (
                creds.binance_key,
                creds.binance_secret,
                None,
                self.vault.active_is_testnet(ExchangeId::Binance),
            ),
            WsTradeChannel::OkxPrivate => (
                creds.okx_key,
                creds.okx_secret,
                creds.okx_passphrase,
                self.vault.active_is_testnet(ExchangeId::Okx),
            ),
            WsTradeChannel::BybitV5 => (
                creds.bybit_key,
                creds.bybit_secret,
                None,
                self.vault.active_is_testnet(ExchangeId::Bybit),
            ),
        }
    }

    async fn authenticate_session_if_needed<S>(&self, ch: WsTradeChannel, ws: &mut S) -> Result<()>
    where
        S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error>
            + futures_util::Stream<
                Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>,
            > + Unpin,
    {
        let creds = self.vault.get();
        match ch {
            WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => Ok(()),
            WsTradeChannel::OkxPrivate => {
                let key = creds
                    .okx_key
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing OKX key"))?;
                let sec = creds
                    .okx_secret
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing OKX secret"))?;
                let pass = creds
                    .okx_passphrase
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing OKX passphrase"))?;
                let okx_ts_secs =
                    (Utc::now().timestamp_millis() + self.vault.active_clock_offset_ms(ExchangeId::Okx))
                        / 1_000;
                let login = build_okx_ws_login_frame(key, sec, pass, okx_ts_secs);
                ws.send(Message::Text(login.to_string())).await?;
                await_auth_confirmation(ws, "okx").await?;
                let sub_orders = json!({
                    "op": "subscribe",
                    "args": [{ "channel": "orders", "instType": "ANY" }]
                });
                ws.send(Message::Text(sub_orders.to_string())).await?;
                Ok(())
            }
            WsTradeChannel::BybitV5 => {
                let key = creds
                    .bybit_key
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing Bybit key"))?;
                let sec = creds
                    .bybit_secret
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing Bybit secret"))?;
                let expires = Utc::now().timestamp_millis()
                    + self.vault.active_clock_offset_ms(ExchangeId::Bybit)
                    + BYBIT_AUTH_EXPIRY_OFFSET_MS;
                let auth = build_bybit_ws_auth_frame(key, sec, expires);
                ws.send(Message::Text(auth.to_string())).await?;
                await_auth_confirmation(ws, "bybit").await
            }
        }
    }
}

async fn await_auth_confirmation<S>(ws: &mut S, venue: &str) -> Result<()>
where
    S: futures_util::Stream<
            Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>,
        > + Unpin,
{
    let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .map_err(|_| anyhow!("{} WS trade auth timed out", venue))?
        .ok_or_else(|| anyhow!("{} WS closed during auth", venue))??;

    let Message::Text(text) = msg else {
        anyhow::bail!("{} WS unexpected non-text auth reply", venue);
    };
    let val: Value = serde_json::from_str(&text)?;
    let ok = if venue == "okx" {
        val["event"].as_str() == Some("login") && val["code"].as_str() == Some("0")
    } else {
        val["op"].as_str() == Some("auth")
            && (val["retCode"].as_i64() == Some(0) || val["success"].as_bool() == Some(true))
    };
    if !ok {
        warn!(venue = venue, response = %text, "WS trade authentication rejected");
        anyhow::bail!("{} WS trade auth failed: {}", venue, text);
    }
    Ok(())
}

async fn send_channel_keepalive_ping<S>(ch: WsTradeChannel, ws: &mut S) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    match ch {
        WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => {
            ws.send(Message::Ping(Vec::new())).await?;
        }
        WsTradeChannel::OkxPrivate => {
            ws.send(Message::Text("ping".to_string())).await?;
        }
        WsTradeChannel::BybitV5 => {
            ws.send(Message::Text(json!({ "op": "ping" }).to_string()))
                .await?;
        }
    }
    Ok(())
}

fn dispatch_ws_trade_response(
    ch: WsTradeChannel,
    text: &str,
    catalog: Option<&InstrumentCatalog>,
    pending: &PendingOrderMap,
    order_progress: &DashMap<String, (MakerOrderProgress, i64)>,
    last_prune_ms: &AtomicI64,
    fill_notify: &Notify,
) {
    if text == "pong" {
        return;
    }
    let Ok(val) = serde_json::from_str::<Value>(text) else {
        return;
    };
    if ch == WsTradeChannel::OkxPrivate
        && val["arg"]["channel"].as_str() == Some("orders")
        && val["data"].is_array()
    {
        ingest_okx_private_order_push(
            &val["data"],
            catalog,
            order_progress,
            last_prune_ms,
            fill_notify,
        );
        return;
    }
    let req_id_opt = match ch {
        WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp | WsTradeChannel::OkxPrivate => {
            val.get("id").and_then(Value::as_str)
        }
        WsTradeChannel::BybitV5 => val.get("reqId").and_then(Value::as_str),
    };
    let Some(req_id) = req_id_opt else {
        return;
    };
    let Some((_, (_, tx))) = pending.remove(req_id) else {
        return;
    };
    let _ = tx.send(validate_venue_ws_ack(ch, val));
}

fn ingest_okx_private_order_push(
    data: &Value,
    catalog: Option<&InstrumentCatalog>,
    order_progress: &DashMap<String, (MakerOrderProgress, i64)>,
    last_prune_ms: &AtomicI64,
    fill_notify: &Notify,
) {
    let Some(arr) = data.as_array() else {
        return;
    };
    let now_ms = Utc::now().timestamp_millis();
    let prev_prune = last_prune_ms.load(Ordering::Relaxed);
    if now_ms.saturating_sub(prev_prune) >= ORDER_PROGRESS_PRUNE_INTERVAL_MS
        && last_prune_ms
            .compare_exchange(prev_prune, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        order_progress.retain(|_, (_, ts)| now_ms.saturating_sub(*ts) <= ORDER_PROGRESS_TTL_MS);
    }
    for item in arr {
        let Some(ord_id) = item["ordId"].as_str().filter(|s| !s.is_empty()) else {
            continue;
        };
        let inst_id = item["instId"].as_str().unwrap_or_default();
        let inst_type = item["instType"].as_str().unwrap_or("");
        let is_perp = inst_type.eq_ignore_ascii_case("SWAP")
            || inst_id.to_ascii_uppercase().ends_with("-SWAP");
        let instrument = if is_perp {
            InstrumentType::Perp
        } else {
            InstrumentType::Spot
        };
        let norm_sym = normalize_compact_quote_symbol(inst_id, "USDT");
        let raw_fill = item["accFillSz"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .unwrap_or(Decimal::ZERO);
        let filled_qty = if is_perp {
            let mult = resolve_contract_multiplier(
                catalog,
                ExchangeId::Okx,
                &norm_sym,
                InstrumentType::Perp,
            );
            (raw_fill * mult).normalize()
        } else {
            raw_fill
        };
        let avg_px = item["avgPx"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .unwrap_or(Decimal::ZERO);
        let state = item["state"].as_str().unwrap_or_default();
        let is_terminal = matches!(state, "filled" | "canceled" | "mmp_canceled");
        // 完整提取 OKX 私有 WS 订单回报中的累计权威手续费（accFillFee / fee）与扣费币种（feeCcy / fillFeeCcy）
        let fee_field = item.get("accFillFee").or_else(|| item.get("fee"));
        let parsed_fee = fee_field.map(|v| parse_json_decimal(Some(v)).abs());
        let reported_fee = parsed_fee.filter(|f| {
            *f > Decimal::ZERO
                || (filled_qty > Decimal::ZERO
                    && fee_field.is_some_and(|v| !v.is_null() && v.as_str() != Some("")))
        });
        let side_opt = item.get("side").and_then(Value::as_str).and_then(|s| {
            if s.eq_ignore_ascii_case("buy") {
                Some(Side::Buy)
            } else if s.eq_ignore_ascii_case("sell") {
                Some(Side::Sell)
            } else {
                None
            }
        });
        let explicit_ccy = item
            .get("feeCcy")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                item.get("fillFeeCcy")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            });
        let reported_fee_asset = reported_fee.and_then(|_| {
            if let Some(c) = explicit_ccy {
                Some(c.to_ascii_uppercase())
            } else {
                side_opt.and_then(|sd| {
                    resolve_fee_asset_or_default(None, ExchangeId::Okx, instrument, sd, &norm_sym)
                })
            }
        });
        let trade_ids: Vec<String> = item
            .get("tradeId")
            .and_then(|v| {
                v.as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && *s != "0" && *s != "-1")
                    .map(String::from)
                    .or_else(|| v.as_i64().filter(|&n| n > 0).map(|n| n.to_string()))
                    .or_else(|| v.as_u64().filter(|&n| n > 0).map(|n| n.to_string()))
            })
            .into_iter()
            .collect();
        let venue_updated_at_ms =
            crate::execution::venues::extract_venue_order_updated_at_ms(item).or(Some(now_ms));
        order_progress.insert(
            ord_id.to_string(),
            (
                MakerOrderProgress {
                    exchange_order_id: ord_id.to_string(),
                    filled_qty,
                    avg_fill_price: avg_px,
                    is_terminal,
                    reported_fee,
                    reported_fee_asset,
                    trade_ids,
                    venue_updated_at_ms,
                },
                now_ms,
            ),
        );
        fill_notify.notify_waiters();
    }
}

fn validate_venue_ws_ack(
    ch: WsTradeChannel,
    val: Value,
) -> std::result::Result<Value, WsVenueAckError> {
    match ch {
        WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => {
            let status = val.get("status").and_then(Value::as_i64).unwrap_or(0);
            if status == 200 {
                return Ok(val);
            }
            let err_code = val["error"]["code"].as_i64().unwrap_or(0);
            if status >= 500
                || matches!(status, 408 | 499)
                || matches!(err_code, -1007 | -1006 | -1001)
            {
                Err(WsVenueAckError::Ambiguous(anyhow!(
                    "Binance WS order state uncertain (status={}, code={}): {}",
                    status,
                    err_code,
                    val
                )))
            } else {
                Err(WsVenueAckError::Rejected(anyhow!(
                    "Binance WS order rejected: {}",
                    val
                )))
            }
        }
        WsTradeChannel::OkxPrivate => {
            let code = val.get("code").and_then(Value::as_str).unwrap_or("");
            let s_code = val["data"][0]["sCode"].as_str().unwrap_or("");
            if code == "0" && (s_code.is_empty() || s_code == "0") {
                return Ok(val);
            }
            if matches!(code, "50004" | "50001" | "50013" | "50026" | "52912")
                || matches!(s_code, "50004" | "50001" | "50013" | "50026" | "52912")
            {
                Err(WsVenueAckError::Ambiguous(anyhow!(
                    "OKX WS order state uncertain (code={}, sCode={}): {}",
                    code,
                    s_code,
                    val
                )))
            } else {
                Err(WsVenueAckError::Rejected(anyhow!(
                    "OKX WS order rejected: {}",
                    val
                )))
            }
        }
        WsTradeChannel::BybitV5 => {
            let ret_code = val.get("retCode").and_then(Value::as_i64).unwrap_or(-1);
            if ret_code == 0 {
                return Ok(val);
            }
            if matches!(ret_code, 10000 | 10016 | 170007) {
                Err(WsVenueAckError::Ambiguous(anyhow!(
                    "Bybit WS order state uncertain (retCode={}): {}",
                    ret_code,
                    val
                )))
            } else {
                Err(WsVenueAckError::Rejected(anyhow!(
                    "Bybit WS order rejected: {}",
                    val
                )))
            }
        }
    }
}

fn classify_ws_order_ack_payload(req: &OrderRequest, val: &Value) -> WsPlaceOutcome {
    let fallback_px = req.limit_price.unwrap_or(Decimal::ZERO);
    match req.exchange {
        ExchangeId::Binance => {
            let res = &val["result"];
            let ord_id = res["orderId"]
                .as_i64()
                .map(|n| n.to_string())
                .unwrap_or_else(|| "binance-ws-live".to_string());
            let exec_qty = crate::execution::venues::parse_json_decimal(res.get("executedQty"));
            let auth_avg_px =
                crate::execution::venues::binance::extract_binance_authoritative_fill_price(
                    res, exec_qty,
                );
            let (reported_fee, reported_fee_asset, trade_ids) =
                crate::execution::venues::binance::extract_binance_fills_reported_fee_and_trades(
                    res,
                );
            let venue_updated_at_ms =
                crate::execution::venues::extract_venue_order_updated_at_ms(res);
            if req.order_type == OrderType::PostOnly {
                let maker_px = if auth_avg_px > Decimal::ZERO {
                    auth_avg_px
                } else {
                    fallback_px
                };
                return WsPlaceOutcome::ConfirmedFill {
                    order_id: ord_id,
                    filled_qty: exec_qty,
                    avg_price: maker_px,
                    reported_fee,
                    reported_fee_asset,
                    trade_ids,
                    venue_updated_at_ms,
                };
            }
            let status = res.get("status").and_then(Value::as_str).unwrap_or_default();
            let is_terminal =
                crate::execution::venues::binance::is_binance_terminal_order_status(status);
            if is_terminal && (exec_qty == Decimal::ZERO || auth_avg_px > Decimal::ZERO) {
                return WsPlaceOutcome::ConfirmedFill {
                    order_id: ord_id,
                    filled_qty: exec_qty,
                    avg_price: auth_avg_px,
                    reported_fee,
                    reported_fee_asset,
                    trade_ids,
                    venue_updated_at_ms,
                };
            }
            WsPlaceOutcome::AsyncQueued { order_id: ord_id }
        }
        ExchangeId::Okx => {
            let ord_id = val["data"][0]["ordId"]
                .as_str()
                .unwrap_or("okx-ws-live")
                .to_string();
            WsPlaceOutcome::AsyncQueued { order_id: ord_id }
        }
        ExchangeId::Bybit => {
            let ord_id = val["data"]["orderId"]
                .as_str()
                .or_else(|| val["result"]["orderId"].as_str())
                .unwrap_or("bybit-ws-live")
                .to_string();
            WsPlaceOutcome::AsyncQueued { order_id: ord_id }
        }
        _ => WsPlaceOutcome::Unavailable,
    }
}

/// 构建 Binance WebSocket API `order.place` 签名请求帧（严格按参数名 ASCII 字典序签名，支持 Market / IOC / Post-Only）。
pub fn build_binance_ws_order_frame(
    req_id: &str,
    req: &OrderRequest,
    api_key: &str,
    secret: &str,
    timestamp_ms: i64,
) -> Value {
    let symbol = to_exchange_symbol(ExchangeId::Binance, &req.symbol, req.instrument);
    let qty_str = req.quantity.normalize().to_string();
    let side_str = req.side.as_upper().to_string();

    let mut sorted = BTreeMap::new();
    sorted.insert("apiKey", api_key.to_string());
    sorted.insert("newClientOrderId", req.client_order_id.clone());
    // 显式要求返回 RESULT（含真实 executedQty / avgPrice），避免 Binance U 本位合约默认 ACK 返回 status=NEW & executedQty=0 被误判为零成交触发单腿回滚
    sorted.insert("newOrderRespType", "RESULT".to_string());
    sorted.insert("quantity", qty_str);
    if req.instrument == InstrumentType::Perp && (req.reduce_only || req.is_rollback) {
        sorted.insert("reduceOnly", "true".to_string());
    }
    sorted.insert("recvWindow", WS_RECV_WINDOW_MS.to_string());
    // 启用交易所原生自成交防护（EXPIRE_MAKER），防止多策略或子账户同币对反向报单自撮合触发对倒洗盘风控
    sorted.insert("selfTradePreventionMode", "EXPIRE_MAKER".to_string());
    sorted.insert("side", side_str);
    sorted.insert("symbol", symbol);
    sorted.insert("timestamp", timestamp_ms.to_string());

    match (
        req.order_type,
        req.limit_price.filter(|p| *p > Decimal::ZERO),
    ) {
        (OrderType::PostOnly, Some(px)) => {
            sorted.insert("price", px.normalize().to_string());
            if req.instrument == InstrumentType::Spot {
                sorted.insert("type", "LIMIT_MAKER".to_string());
            } else {
                sorted.insert("timeInForce", "GTX".to_string());
                sorted.insert("type", "LIMIT".to_string());
            }
        }
        (OrderType::IocLimit, Some(px)) => {
            sorted.insert("price", px.normalize().to_string());
            sorted.insert("timeInForce", "IOC".to_string());
            sorted.insert("type", "LIMIT".to_string());
        }
        _ => {
            sorted.insert("type", "MARKET".to_string());
        }
    }

    let query: String = sorted
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect::<Vec<_>>()
        .join("&");
    let signature = sign_binance_query(secret, &query);

    let mut params = serde_json::Map::new();
    for (k, v) in sorted {
        if k == "recvWindow" {
            params.insert(k.to_string(), json!(WS_RECV_WINDOW_MS));
        } else if k == "timestamp" {
            params.insert(k.to_string(), json!(timestamp_ms));
        } else if k == "reduceOnly" {
            params.insert(k.to_string(), json!(true));
        } else {
            params.insert(k.to_string(), json!(v));
        }
    }
    params.insert("signature".to_string(), json!(signature));

    json!({
        "id": req_id,
        "method": "order.place",
        "params": params
    })
}

/// 构建 Binance WebSocket API `order.cancel` 签名请求帧（`orderId` 为 `u64`、`timestamp`/`recvWindow` 为 `i64` JSON 整数，与签名串严格一致）。
pub fn build_binance_ws_cancel_frame(
    req_id: &str,
    req: &OrderRequest,
    exchange_order_id: &str,
    api_key: &str,
    secret: &str,
    timestamp_ms: i64,
) -> Value {
    let symbol = to_exchange_symbol(ExchangeId::Binance, &req.symbol, req.instrument);
    let trimmed_oid = exchange_order_id.trim();
    let numeric_oid = trimmed_oid.parse::<u64>().ok();
    let recv_window_i64 = WS_RECV_WINDOW_MS as i64;

    let mut sorted = BTreeMap::new();
    sorted.insert("apiKey", api_key.to_string());
    if let Some(oid_u64) = numeric_oid {
        sorted.insert("orderId", oid_u64.to_string());
    } else {
        sorted.insert("origClientOrderId", trimmed_oid.to_string());
    }
    sorted.insert("recvWindow", recv_window_i64.to_string());
    sorted.insert("symbol", symbol);
    sorted.insert("timestamp", timestamp_ms.to_string());

    let query = sorted
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect::<Vec<_>>()
        .join("&");
    let sig = sign_binance_query(secret, &query);

    let mut params = serde_json::Map::new();
    for (k, v) in sorted {
        match k {
            "orderId" => {
                if let Some(oid_u64) = numeric_oid {
                    params.insert(k.to_string(), json!(oid_u64));
                }
            }
            "recvWindow" => {
                params.insert(k.to_string(), json!(recv_window_i64));
            }
            "timestamp" => {
                params.insert(k.to_string(), json!(timestamp_ms));
            }
            _ => {
                params.insert(k.to_string(), json!(v));
            }
        }
    }
    params.insert("signature".to_string(), json!(sig));
    json!({
        "id": req_id,
        "method": "order.cancel",
        "params": params
    })
}

/// 构建 OKX V5 私有交易 WebSocket 登录鉴权帧。
pub fn build_okx_ws_login_frame(
    api_key: &str,
    secret: &str,
    passphrase: &str,
    timestamp_secs: i64,
) -> Value {
    let ts_str = timestamp_secs.to_string();
    let sign = sign_okx_request(secret, &ts_str, "GET", "/users/self/verify", "");
    json!({
        "op": "login",
        "args": [{
            "apiKey": api_key,
            "passphrase": passphrase,
            "timestamp": ts_str,
            "sign": sign
        }]
    })
}

/// 构建 OKX V5 私有交易 WebSocket `"op": "order"` 下单帧并校验最小张数（低于 1 张直接返回零敞口拒单，绝不 `.max(1)` 放大敞口）。
pub fn try_build_okx_ws_order_frame(
    req_id: &str,
    req: &OrderRequest,
    catalog: Option<&InstrumentCatalog>,
) -> std::result::Result<(Value, Decimal), VenuePlaceError> {
    let inst_id = to_exchange_symbol(ExchangeId::Okx, &req.symbol, req.instrument);
    let (td_mode, sz_str, actual_base_qty, aligned_limit_px) = match req.instrument {
        InstrumentType::Spot => {
            let q_req = quantize_base_order_with_catalog(catalog, req, "OKX WS Spot")?;
            (
                "cash",
                q_req.quantity.normalize().to_string(),
                q_req.quantity,
                q_req.limit_price,
            )
        }
        InstrumentType::Perp => {
            let (contracts, base_qty, _) =
                base_qty_to_contracts(catalog, ExchangeId::Okx, &req.symbol, req.quantity, "OKX WS")?;
            let aligned_px = quantize_perp_limit_price(
                catalog,
                ExchangeId::Okx,
                &req.symbol,
                req.side,
                req.order_type,
                req.limit_price,
            );
            (
                "cross",
                contracts.normalize().to_string(),
                base_qty,
                aligned_px,
            )
        }
    };
    let frame = encode_okx_ws_order_json(req_id, req, &inst_id, (td_mode, &sz_str, aligned_limit_px));
    Ok((frame, actual_base_qty))
}

/// 构建 OKX V5 私有交易 WebSocket `"op": "order"` 下单帧（兼容无目录测试调用；不足 1 张时输出 `"0"`，绝不 `.max(1)` 放大）。
pub fn build_okx_ws_order_frame(req_id: &str, req: &OrderRequest) -> Value {
    if let Ok((val, _)) = try_build_okx_ws_order_frame(req_id, req, None) {
        return val;
    }
    let inst_id = to_exchange_symbol(ExchangeId::Okx, &req.symbol, req.instrument);
    let (td_mode, sz_str) = match req.instrument {
        InstrumentType::Spot => ("cash", req.quantity.max(Decimal::ZERO).normalize().to_string()),
        InstrumentType::Perp => {
            let mult = resolve_contract_multiplier(
                None,
                ExchangeId::Okx,
                &req.symbol,
                InstrumentType::Perp,
            );
            let contracts = if mult > Decimal::ZERO {
                (req.quantity / mult).floor().max(Decimal::ZERO)
            } else {
                Decimal::ZERO
            };
            ("cross", contracts.normalize().to_string())
        }
    };
    encode_okx_ws_order_json(req_id, req, &inst_id, (td_mode, &sz_str, req.limit_price))
}

fn encode_okx_ws_order_json(
    req_id: &str,
    req: &OrderRequest,
    inst_id: &str,
    spec: (&str, &str, Option<Decimal>),
) -> Value {
    let (td_mode, sz_str, limit_px_opt) = spec;
    let side = match req.side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    };
    let mut arg = json!({
        "instId": inst_id,
        "tdMode": td_mode,
        "clOrdId": sanitize_okx_cl_ord_id(&req.client_order_id),
        "side": side,
        "sz": sz_str,
        "stpMode": "cancel_maker",
    });
    if req.instrument == InstrumentType::Perp && (req.reduce_only || req.is_rollback) {
        arg["reduceOnly"] = json!(true);
    }
    match (
        req.order_type,
        limit_px_opt.filter(|p| *p > Decimal::ZERO),
    ) {
        (OrderType::PostOnly, Some(px)) => {
            arg["ordType"] = json!("post_only");
            arg["px"] = json!(px.normalize().to_string());
        }
        (OrderType::IocLimit, Some(px)) => {
            arg["ordType"] = json!("ioc");
            arg["px"] = json!(px.normalize().to_string());
        }
        _ => {
            arg["ordType"] = json!("market");
            if req.instrument == InstrumentType::Spot {
                arg["tgtCcy"] = json!("base_ccy");
            }
        }
    }
    json!({
        "id": req_id,
        "op": "order",
        "args": [arg]
    })
}

/// 构建 Bybit V5 WebSocket Trade 登录鉴权帧（签名串 `GET/realtime{expires_ms}`）。
pub fn build_bybit_ws_auth_frame(api_key: &str, secret: &str, expires_ms: i64) -> Value {
    let prehash = format!("GET/realtime{}", expires_ms);
    let sig = sign_binance_query(secret, &prehash);
    json!({
        "op": "auth",
        "args": [api_key, expires_ms, sig]
    })
}

/// 构建 Bybit V5 WebSocket Trade `"op": "order.create"` 下单帧（支持 Market / IOC / PostOnly）。
pub fn build_bybit_ws_order_frame(req_id: &str, req: &OrderRequest, timestamp_ms: i64) -> Value {
    let category = match req.instrument {
        InstrumentType::Spot => "spot",
        InstrumentType::Perp => "linear",
    };
    let side = match req.side {
        Side::Buy => "Buy",
        Side::Sell => "Sell",
    };
    let symbol = to_exchange_symbol(ExchangeId::Bybit, &req.symbol, req.instrument);
    let mut arg = json!({
        "category": category,
        "symbol": symbol,
        "side": side,
        "qty": req.quantity.normalize().to_string(),
        "orderLinkId": req.client_order_id,
        "smpType": "CancelMaker",
    });
    if req.instrument == InstrumentType::Perp && (req.reduce_only || req.is_rollback) {
        arg["reduceOnly"] = json!(true);
    }
    match (
        req.order_type,
        req.limit_price.filter(|p| *p > Decimal::ZERO),
    ) {
        (OrderType::PostOnly, Some(px)) => {
            arg["orderType"] = json!("Limit");
            arg["timeInForce"] = json!("PostOnly");
            arg["price"] = json!(px.normalize().to_string());
        }
        (OrderType::IocLimit, Some(px)) => {
            arg["orderType"] = json!("Limit");
            arg["timeInForce"] = json!("IOC");
            arg["price"] = json!(px.normalize().to_string());
        }
        _ => {
            arg["orderType"] = json!("Market");
            if req.instrument == InstrumentType::Spot {
                arg["marketUnit"] = json!("baseCoin");
            }
        }
    }
    json!({
        "reqId": req_id,
        "header": {
            "X-BAPI-TIMESTAMP": timestamp_ms.to_string(),
            "X-BAPI-RECV-WINDOW": WS_RECV_WINDOW_MS.to_string()
        },
        "op": "order.create",
        "args": [arg]
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SystemConfig;
    use crate::execution::venues::vault::ExchangeCredentials;
    use rust_decimal_macros::dec;

    #[tokio::test]
    async fn r2_escape_lane_routes_cancels_and_reduce_only_independently_when_normal_lane_full() {
        let mut cfg = SystemConfig::default();
        cfg.exchanges.binance.enabled = true;
        let cfg_mgr = ConfigManager::new(cfg, None);
        let vault = CredentialVault::from_credentials(ExchangeCredentials {
            binance_key: Some("bn-k".into()),
            binance_secret: Some("bn-s".into()),
            ..Default::default()
        });
        let mux = WsTradeMultiplexer::new(cfg_mgr, vault);

        // 模拟 normal_tx 仅剩 1 个槽位且已被普通开仓单塞满，escape_tx 独立容量 8 依然畅通无阻！
        let (escape_tx, mut escape_rx) = mpsc::channel::<String>(8);
        let (normal_tx, mut normal_rx) = mpsc::channel::<String>(1);
        mux.set_sender(
            WsTradeChannel::BinancePerp,
            Some(WsChannelSenders {
                escape_tx,
                normal_tx,
            }),
        );

        let mk_req = |cid: &str, reduce_only: bool, is_rollback: bool| OrderRequest {
            client_order_id: cid.to_string(),
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Sell,
            order_type: OrderType::IocLimit,
            quantity: dec!(0.05),
            limit_price: Some(dec!(95_000)),
            decision_expected_price: None,
            is_rollback,
            reduce_only,
            effective_leverage: Decimal::ONE,
        };

        // 预先塞满 normal_tx
        mux.get_sender(WsTradeChannel::BinancePerp)
            .unwrap()
            .normal_tx
            .try_send("NORMAL_HEAD_BLOCKER".to_string())
            .unwrap();

        // 此时再发普通开仓单应因 normal_tx 满而回退 Unavailable（绝不挤占逃生通道）
        let blocked_normal = mux
            .try_place_order_classified(&mk_req("normal-2", false, false))
            .await;
        assert!(matches!(blocked_normal, WsPlaceOutcome::Unavailable));

        // 等待两个逃生请求同时入队 `escape_tx` 后再启动 `biased;` 排空器，精确检验队头积压下的抢占优先级
        let start_drain = Arc::new(Notify::new());
        let start_drain_wait = Arc::clone(&start_drain);
        let pending = Arc::clone(&mux.pending);
        let drainer = tokio::spawn(async move {
            start_drain_wait.notified().await;
            let mut wire_order = Vec::new();
            for _ in 0..3 {
                tokio::select! {
                    biased;
                    Some(esc) = escape_rx.recv() => {
                        if let Ok(v) = serde_json::from_str::<Value>(&esc) {
                            if let Some(id) = v.get("id").and_then(Value::as_str) {
                                if let Some((_, (_, tx))) = pending.remove(id) {
                                    let _ = tx.send(Ok(json!({
                                        "id": id,
                                        "status": 200,
                                        "result": {
                                            "orderId": 91001,
                                            "status": "FILLED",
                                            "executedQty": "0.05",
                                            "avgPrice": "95000.0"
                                        }
                                    })));
                                }
                            }
                        }
                        wire_order.push(format!("ESCAPE:{}", esc));
                    }
                    Some(norm) = normal_rx.recv() => {
                        wire_order.push(format!("NORMAL:{}", norm));
                    }
                }
            }
            wire_order
        });

        let pending_watch = Arc::clone(&mux.pending);
        let unlocker = tokio::spawn(async move {
            while pending_watch.len() < 2 {
                tokio::task::yield_now().await;
            }
            start_drain.notify_one();
        });

        let cancel_req = mk_req("cancel-1", false, false);
        let reduce_req = mk_req("reduce-exit-1", true, false);
        let (cancel_res, reduce_res, _) = tokio::join!(
            mux.try_cancel_order(&cancel_req, "91000"),
            mux.try_place_order_classified(&reduce_req),
            unlocker,
        );
        assert!(cancel_res.is_some_and(|r| r.is_ok()));
        assert!(matches!(reduce_res, WsPlaceOutcome::ConfirmedFill { .. }));

        let wire_order = drainer.await.unwrap();
        assert_eq!(wire_order.len(), 3);
        assert!(
            wire_order[0].starts_with("ESCAPE:") && wire_order[1].starts_with("ESCAPE:"),
            "Escape frames (cancel & reduce_only) MUST preempt queued normal frames via biased select!: {:?}",
            wire_order
        );
        assert_eq!(wire_order[2], "NORMAL:NORMAL_HEAD_BLOCKER");
    }

    #[test]
    fn r5_okx_ws_order_push_extracts_utime_and_trade_id_and_binance_ws_confirmed_fill_carries_venue_ts() {
        let order_progress = DashMap::new();
        let last_prune = AtomicI64::new(0);
        let notify = Notify::new();
        let okx_push = json!([{
            "instType": "SWAP",
            "instId": "BTC-USDT-SWAP",
            "ordId": "okx-ord-5501",
            "tradeId": "77889900",
            "accFillSz": "100",
            "avgPx": "95120.5",
            "state": "filled",
            "side": "buy",
            "fee": "-4.756",
            "feeCcy": "USDT",
            "uTime": "1780000123456"
        }]);
        ingest_okx_private_order_push(&okx_push, None, &order_progress, &last_prune, &notify);
        let (prog, _) = order_progress.get("okx-ord-5501").unwrap().value().clone();
        assert_eq!(prog.trade_ids, vec!["77889900".to_string()]);
        assert_eq!(prog.venue_updated_at_ms, Some(1_780_000_123_456));
        assert!(prog.is_terminal);

        let bn_req = OrderRequest {
            client_order_id: "bn-ws-r5-1".to_string(),
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            side: Side::Buy,
            order_type: OrderType::IocLimit,
            quantity: dec!(0.1),
            limit_price: Some(dec!(95_500)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: Decimal::ONE,
        };
        let bn_ack = json!({
            "id": "bn-1",
            "status": 200,
            "result": {
                "orderId": 445566,
                "status": "FILLED",
                "executedQty": "0.10",
                "cummulativeQuoteQty": "9510.00",
                "transactTime": 1_780_000_222_333i64,
                "fills": [
                    { "tradeId": 1099, "price": "95100.00", "qty": "0.10", "commission": "0.0001", "commissionAsset": "BTC" }
                ]
            }
        });
        match classify_ws_order_ack_payload(&bn_req, &bn_ack) {
            WsPlaceOutcome::ConfirmedFill {
                venue_updated_at_ms,
                trade_ids,
                avg_price,
                ..
            } => {
                assert_eq!(venue_updated_at_ms, Some(1_780_000_222_333));
                assert_eq!(trade_ids, vec!["1099".to_string()]);
                assert_eq!(avg_price, dec!(95_100));
            }
            other => panic!("expected ConfirmedFill, got {other:?}"),
        }
    }
}
