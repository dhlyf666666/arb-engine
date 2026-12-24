use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwapOption;
use chrono::Utc;
use crossbeam_utils::CachePadded;
use dashmap::DashMap;
use parking_lot::Mutex;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::runtime::{ClusterRuntime, SymbolId, SymbolInterner, MAX_HOT_INTERNED_SYMBOLS};
use crate::types::{
    split_symbol, ExchangeId, FeedSource, FundingRateTick, InstrumentType, MarketEvent, MarketKey,
    OnchainPerpTelemetry, OrderBookSnapshot, PriceLevel, Side,
};

/// 逐笔最优买卖盘（BBO）增量更新参数对象（收敛多字段入参，消除易混位置参数）。
#[derive(Debug, Clone, Copy)]
pub struct BboUpdate<'a> {
    pub exchange: ExchangeId,
    pub symbol: &'a str,
    pub instrument: InstrumentType,
    pub best_bid: PriceLevel,
    pub best_ask: PriceLevel,
    pub timestamp_ms: i64,
    pub sequence: u64,
}

/// 最多保留 50 档新鲜深档（Worker 5 档下仅分配 `<=6`，DataNode 下完整保留 20~50 档供深层流动性建模）。
const MAX_MERGED_DEPTH_LEVELS: usize = 50;
pub const MAX_FRESH_BOOK_AGE_MS: i64 = 12_000;
/// 一线锚定所核心高流动性币对（BTC/ETH/SOL/BNB/XRP/DOGE）实盘最大允许盘口年龄（毫秒）。
pub const LIVE_ANCHOR_CORE_MAX_STALENESS_MS: i64 = 450;
/// 一线锚定所长尾币对实盘最大允许盘口年龄（毫秒）。
pub const LIVE_ANCHOR_ALT_MAX_STALENESS_MS: i64 = 1_200;
/// 一线锚定所底层 WebSocket 通道最大允许静默毫秒数。
const LIVE_ANCHOR_SOCKET_LIVENESS_MS: i64 = 800;
/// 二三线事件驱动挂单所（Hotcoin / AstralX）实盘单币对最大允许盘口年龄（毫秒）。
pub const LIVE_FOLLOWER_MAX_STALENESS_MS: i64 = 4_500;
/// 二三线交易所底层 WebSocket 通道（含 4s 心跳）最大允许静默毫秒数。
const LIVE_FOLLOWER_SOCKET_LIVENESS_MS: i64 = 5_500;
/// 资金费率低频建仓扫描实盘最大允许盘口年龄（毫秒）。
const LIVE_FUNDING_BOOK_MAX_STALENESS_MS: i64 = 5_000;
/// 模拟行情与历史回放严格因果新鲜度阈值（5,000 毫秒；基于回放帧参考时钟 `reference_now_ms` 校验，严禁放宽至 62 分钟）。
pub const CAUSAL_SIMULATED_BOOK_MAX_STALENESS_MS: i64 = 5_000;

const MICRO_TOXICITY_RING_CAP: usize = 8;
const MICRO_SAMPLE_MIN_GAP_MS: i64 = 20;
const MICRO_TOXICITY_WINDOW_MS: i64 = 350;
const MICRO_VELOCITY_WINDOW_MS: i64 = 1_000;
const MICRO_VELOCITY_MIN_DT_MS: i64 = 250;
const TOXIC_JUMP_HARD_BPS: f64 = 6.5;
const TOXIC_JUMP_SOFT_BPS: f64 = 4.2;
const TOXIC_OBI_THRESHOLD: f32 = 0.65;
const DEFAULT_FUNDING_INTERVAL_HOURS: u32 = 8;
/// 资金费率指数移动平均（EMA）标准平滑系数（过滤秒级预测费率毛刺，保留持续费率趋势）。
const FUNDING_EMA_ALPHA: Decimal = dec!(0.20);
/// 高频（`<5s`）重复费率帧的微步平滑系数，防止短时间内连续推送冲刷历史均值。
const FUNDING_EMA_FAST_ALPHA: Decimal = dec!(0.04);
/// 区分常规费率采样与高频连推的最小时间步长（毫秒）。
const FUNDING_EMA_MIN_STEP_MS: i64 = 5_000;
/// 费率断流后重置 EMA 基线的最大间隔（30 分钟）。
const FUNDING_EMA_RESET_GAP_MS: i64 = 1_800_000;
/// 一线锚定所 `1:1` 稳定币现货盘口（`USDC/USDT`、`FDUSD/USDT`）允许静默无跳变的最大汇率有效窗口（毫秒）。
pub const MAX_FRESH_FX_PEG_AGE_MS: i64 = 120_000;
const MIN_RATIONAL_USDC_PEG: Decimal = dec!(0.97);
const MAX_RATIONAL_USDC_PEG: Decimal = dec!(1.03);
/// BBO 增量更新允许继承既有深档（第 2~5 档）的最大深度年龄（250ms），超时立即剥离旧深档杜绝幽灵流动性。
const MAX_BBO_DEPTH_CARRY_AGE_MS: i64 = 250;
/// 外部行情帧时间戳相对本机 UTC 墙钟允许的最大正向漂移（2s），阻断单帧未来时钟篡改致盲连接看门狗。
const MAX_FUTURE_HEARTBEAT_DRIFT_MS: i64 = 2_000;

#[derive(Clone, Copy, Default)]
struct MicroPricePoint {
    ts_ms: i64,
    mid: f64,
    obi: f32,
}

/// 零堆分配微观价格与盘口失衡环形窗口，用于微秒级检测一线主盘瀑布/逼空毒流与瞬时波动率。
#[derive(Clone)]
struct MicroToxicityRing {
    pts: [MicroPricePoint; MICRO_TOXICITY_RING_CAP],
    len: usize,
    cursor: usize,
    last_ts_ms: i64,
}

impl Default for MicroToxicityRing {
    fn default() -> Self {
        Self {
            pts: [MicroPricePoint::default(); MICRO_TOXICITY_RING_CAP],
            len: 0,
            cursor: 0,
            last_ts_ms: i64::MIN,
        }
    }
}

impl MicroToxicityRing {
    fn push(&mut self, ts_ms: i64, mid: f64, obi: f32) {
        if mid <= 0.0 {
            return;
        }
        if self.len > 0 && ts_ms.saturating_sub(self.last_ts_ms) < MICRO_SAMPLE_MIN_GAP_MS {
            let prev_idx = (self.cursor + MICRO_TOXICITY_RING_CAP - 1) % MICRO_TOXICITY_RING_CAP;
            self.pts[prev_idx] = MicroPricePoint { ts_ms, mid, obi };
            self.last_ts_ms = ts_ms;
            return;
        }
        self.pts[self.cursor] = MicroPricePoint { ts_ms, mid, obi };
        self.cursor = (self.cursor + 1) % MICRO_TOXICITY_RING_CAP;
        if self.len < MICRO_TOXICITY_RING_CAP {
            self.len += 1;
        }
        self.last_ts_ms = ts_ms;
    }

    fn latest(&self) -> Option<MicroPricePoint> {
        if self.len == 0 {
            return None;
        }
        let idx = (self.cursor + MICRO_TOXICITY_RING_CAP - 1) % MICRO_TOXICITY_RING_CAP;
        Some(self.pts[idx])
    }

    fn max_jump_within_bps(&self, now_ms: i64, window_ms: i64) -> Option<(f64, f32)> {
        let cur = self.latest()?;
        if now_ms.saturating_sub(cur.ts_ms) > window_ms || self.len < 2 {
            return None;
        }
        let mut max_abs = 0.0f64;
        let mut signed_best = 0.0f64;
        for pt in &self.pts[..self.len] {
            let age = cur.ts_ms.saturating_sub(pt.ts_ms);
            if age <= 0 || age > window_ms || pt.mid <= 0.0 {
                continue;
            }
            let jump_bps = ((cur.mid - pt.mid) / pt.mid) * 10_000.0;
            if jump_bps.abs() > max_abs {
                max_abs = jump_bps.abs();
                signed_best = jump_bps;
            }
        }
        (max_abs > 0.0).then_some((signed_best, cur.obi))
    }

    fn velocity_bps_per_sec(&self, now_ms: i64) -> Option<f64> {
        let cur = self.latest()?;
        if now_ms.saturating_sub(cur.ts_ms) > MICRO_VELOCITY_WINDOW_MS || self.len < 2 {
            return None;
        }
        let mut peak_vel = 0.0f64;
        for pt in &self.pts[..self.len] {
            let dt_ms = cur.ts_ms.saturating_sub(pt.ts_ms);
            if dt_ms <= 0 || dt_ms > MICRO_VELOCITY_WINDOW_MS || pt.mid <= 0.0 {
                continue;
            }
            let move_bps = (((cur.mid - pt.mid) / pt.mid) * 10_000.0).abs();
            let eff_dt_secs = (dt_ms.max(MICRO_VELOCITY_MIN_DT_MS) as f64) / 1_000.0;
            peak_vel = peak_vel.max(move_bps / eff_dt_secs);
        }
        Some(peak_vel)
    }
}

fn is_tier1_anchor_venue(exchange: ExchangeId) -> bool {
    matches!(
        exchange,
        ExchangeId::Binance | ExchangeId::Okx | ExchangeId::Bybit
    )
}

fn is_core_high_freq_symbol(symbol: &str) -> bool {
    let base = split_symbol(symbol).map_or(symbol, |(b, _)| b);
    matches!(base, "BTC" | "ETH" | "SOL" | "BNB" | "XRP" | "DOGE")
}

fn decimal_to_f64_fast(val: Decimal) -> f64 {
    (val.mantissa() as f64) / 10f64.powi(val.scale() as i32)
}

fn infer_funding_hours_from_step(delta_ms: i64) -> Option<u32> {
    let mins = delta_ms / 60_000;
    match mins {
        50..=70 => Some(1),
        110..=130 => Some(2),
        230..=250 => Some(4),
        470..=490 => Some(8),
        _ => None,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueHealthSnapshot {
    pub exchange: ExchangeId,
    pub enabled: bool,
    pub status: String,
    pub live_pairs_count: usize,
    pub simulated_pairs_count: usize,
    pub total_messages: u64,
    pub last_message_age_ms: Option<i64>,
    #[serde(default)]
    pub funding_pairs_count: usize,
    #[serde(default)]
    pub stale_pairs_count: usize,
    #[serde(default)]
    pub disconnect_count: u64,
    #[serde(default)]
    pub last_error: Option<String>,
}

const NUM_VENUE_SLOTS: usize = 6;
const NUM_INSTRUMENT_SLOTS: usize = 2;
const TOTAL_HOT_BOOK_SLOTS: usize =
    NUM_VENUE_SLOTS * NUM_INSTRUMENT_SLOTS * MAX_HOT_INTERNED_SYMBOLS;
const ANCHOR_VELOCITY_BUCKETS: usize = 16;
const ANCHOR_VELOCITY_BUCKET_MS: u64 = 100;
const ANCHOR_VELOCITY_WINDOW_BUCKETS: u64 = 10;

#[inline]
const fn venue_slot_offset(ex: ExchangeId) -> usize {
    match ex {
        ExchangeId::Binance => 0,
        ExchangeId::Okx => 1,
        ExchangeId::Bybit => 2,
        ExchangeId::Astralx => 3,
        ExchangeId::Hotcoin => 4,
        ExchangeId::Hyperliquid => 5,
    }
}

#[inline]
const fn instrument_slot_offset(inst: InstrumentType) -> usize {
    match inst {
        InstrumentType::Spot => 0,
        InstrumentType::Perp => 1,
    }
}

#[inline]
const fn venue_instrument_slot_index(ex: ExchangeId, inst: InstrumentType) -> usize {
    (venue_slot_offset(ex) * NUM_INSTRUMENT_SLOTS) + instrument_slot_offset(inst)
}

#[inline]
const fn compute_hot_slot_index(
    ex: ExchangeId,
    inst: InstrumentType,
    sym_id: SymbolId,
) -> Option<usize> {
    let s = sym_id.index();
    if s >= MAX_HOT_INTERNED_SYMBOLS {
        return None;
    }
    Some(venue_instrument_slot_index(ex, inst) * MAX_HOT_INTERNED_SYMBOLS + s)
}

/// 单个预分配缓存行隔离的行情热槽位：聚合无锁盘口指针、单调版本号、L2 增量流接管标记与断序重同步原子围栏，热写入零 `DashMap` 哈希争用。
struct HotBookSlot {
    book: ArcSwapOption<OrderBookSnapshot>,
    revision: AtomicU64,
    /// 该槽位是否已由多档 L2 深度流接管（接管后一旦断序失效，必须等待新多档 L2 快照恢复）。
    l2_managed: AtomicBool,
    /// L2 断序失效重同步原子围栏：置 `true` 期间严禁 1 档 L1 BBO 报文覆写复活残缺盘口。
    awaiting_l2_resync: AtomicBool,
    toxicity: Mutex<MicroToxicityRing>,
}

impl HotBookSlot {
    fn empty() -> Self {
        Self {
            book: ArcSwapOption::empty(),
            revision: AtomicU64::new(0),
            l2_managed: AtomicBool::new(false),
            awaiting_l2_resync: AtomicBool::new(false),
            toxicity: Mutex::new(MicroToxicityRing::default()),
        }
    }
}

/// 单交易所单币对逐笔主动成交累计流量计数器（供中周期 CVD 吸收背离与趋势策略消费）。
#[derive(Debug, Clone, Copy, Default)]
struct TakerFlowAccumulator {
    cum_buy_usd: f64,
    cum_sell_usd: f64,
    trade_count: u64,
    last_ts_ms: i64,
}

/// 直通分片路由器绑定信息：盘口更新时无需经过 `broadcast::channel` 中转协程，直接推入对应分片合并邮箱。
type DirectShardRouter = (ClusterRuntime, Arc<AtomicU64>);

/// 可选的行情冷平面录制观察钩子（仅 `arb-data-node` 挂载；执行节点恒为 `None`，热路径零开销）。
pub trait MarketTapeObserver: Send + Sync {
    fn on_orderbook(&self, book: &OrderBookSnapshot, recv_ts_us: i64);
    fn on_funding(&self, tick: &FundingRateTick, recv_ts_ms: i64);
    fn on_onchain(&self, tel: &OnchainPerpTelemetry, recv_ts_ms: i64);
}

/// 实时行情内存仓库：热路径采用 64 字节对齐 `CachePadded<HotBookSlot>` 预分配无锁数组槽位（零全局锁、零 `MarketKey` 字符串堆拷贝），
/// 仅当唯一交易对超出 `1,024` 槽上限时才溢出至 `overflow_books` 兜底表。
#[derive(Clone)]
pub struct MarketStore {
    interner: SymbolInterner,
    hot_slots: Arc<Vec<CachePadded<HotBookSlot>>>,
    overflow_books: Arc<DashMap<MarketKey, (u64, Arc<OrderBookSnapshot>)>>,
    overflow_l2_fences: Arc<DashMap<MarketKey, (bool, bool)>>,
    overflow_toxicity: Arc<DashMap<MarketKey, MicroToxicityRing>>,
    funding: Arc<DashMap<(ExchangeId, String), Arc<FundingRateTick>>>,
    funding_revisions: Arc<DashMap<(ExchangeId, String), u64>>,
    funding_ema: Arc<DashMap<(ExchangeId, String), (Decimal, i64)>>,
    funding_intervals: Arc<DashMap<(ExchangeId, String), u32>>,
    onchain_metrics: Arc<DashMap<(ExchangeId, String), Arc<OnchainPerpTelemetry>>>,
    taker_flows: Arc<DashMap<(ExchangeId, String), TakerFlowAccumulator>>,
    venue_last_frame_ms: Arc<[CachePadded<AtomicI64>; NUM_VENUE_SLOTS * NUM_INSTRUMENT_SLOTS]>,
    venue_counters: Arc<[CachePadded<AtomicU64>; NUM_VENUE_SLOTS]>,
    venue_disconnects: Arc<[CachePadded<AtomicU64>; NUM_VENUE_SLOTS]>,
    anchor_velocity_buckets: Arc<[CachePadded<AtomicU64>; ANCHOR_VELOCITY_BUCKETS]>,
    has_live_ws_books: Arc<AtomicBool>,
    venue_errors: Arc<DashMap<ExchangeId, (i64, String)>>,
    event_tx: broadcast::Sender<MarketEvent>,
    direct_router: Arc<ArcSwapOption<DirectShardRouter>>,
    tape_observer: Arc<ArcSwapOption<Arc<dyn MarketTapeObserver>>>,
    total_updates: Arc<AtomicU64>,
    write_revision: Arc<AtomicU64>,
}

impl Default for MarketStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MarketStore {
    pub fn new() -> Self {
        let (event_tx, _) = broadcast::channel(4096);
        let mut slots = Vec::with_capacity(TOTAL_HOT_BOOK_SLOTS);
        for _ in 0..TOTAL_HOT_BOOK_SLOTS {
            slots.push(CachePadded::new(HotBookSlot::empty()));
        }
        Self {
            interner: SymbolInterner::new(),
            hot_slots: Arc::new(slots),
            overflow_books: Arc::new(DashMap::new()),
            overflow_l2_fences: Arc::new(DashMap::new()),
            overflow_toxicity: Arc::new(DashMap::new()),
            funding: Arc::new(DashMap::new()),
            funding_revisions: Arc::new(DashMap::new()),
            funding_ema: Arc::new(DashMap::new()),
            funding_intervals: Arc::new(DashMap::new()),
            onchain_metrics: Arc::new(DashMap::new()),
            taker_flows: Arc::new(DashMap::new()),
            venue_last_frame_ms: Arc::new(std::array::from_fn(|_| {
                CachePadded::new(AtomicI64::new(0))
            })),
            venue_counters: Arc::new(std::array::from_fn(|_| {
                CachePadded::new(AtomicU64::new(0))
            })),
            venue_disconnects: Arc::new(std::array::from_fn(|_| {
                CachePadded::new(AtomicU64::new(0))
            })),
            anchor_velocity_buckets: Arc::new(std::array::from_fn(|_| {
                CachePadded::new(AtomicU64::new(0))
            })),
            has_live_ws_books: Arc::new(AtomicBool::new(false)),
            venue_errors: Arc::new(DashMap::new()),
            event_tx,
            direct_router: Arc::new(ArcSwapOption::empty()),
            tape_observer: Arc::new(ArcSwapOption::empty()),
            total_updates: Arc::new(AtomicU64::new(0)),
            write_revision: Arc::new(AtomicU64::new(0)),
        }
    }

    /// 挂载可选的行情冷平面录制观察钩子（供 `arb-data-node` 无阻塞分流原始 L2 盘口与辅助流）。
    pub fn attach_market_tape_observer(&self, observer: Arc<dyn MarketTapeObserver>) {
        self.tape_observer.store(Some(Arc::new(observer)));
    }

    /// 绑定直通分片路由器，消除热路径额外的异步任务跳转。
    #[allow(clippy::too_many_arguments)]
    pub fn record_taker_trade(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        taker_side: Side,
        price: Decimal,
        qty: Decimal,
        quote_fx: Decimal,
        timestamp_ms: i64,
    ) {
        use rust_decimal::prelude::ToPrimitive;
        if price <= Decimal::ZERO || qty <= Decimal::ZERO || quote_fx <= Decimal::ZERO {
            return;
        }
        let Some(usd) = (price * qty * quote_fx).to_f64().filter(|v| v.is_finite() && *v > 0.0) else {
            return;
        };
        let key = (exchange, symbol.to_string());
        let mut entry = self.taker_flows.entry(key).or_default();
        match taker_side {
            Side::Buy => entry.cum_buy_usd += usd,
            Side::Sell => entry.cum_sell_usd += usd,
        }
        entry.trade_count = entry.trade_count.saturating_add(1);
        entry.last_ts_ms = entry.last_ts_ms.max(timestamp_ms);
    }

    /// 读取指定交易所与币对的单调累计主动买卖美元成交额、成交笔数与最新成交时间戳。
    pub fn taker_flow_totals(
        &self,
        exchange: ExchangeId,
        symbol: &str,
    ) -> Option<(f64, f64, u64, i64)> {
        let key = (exchange, symbol.to_string());
        let r = self.taker_flows.get(&key)?;
        Some((r.cum_buy_usd, r.cum_sell_usd, r.trade_count, r.last_ts_ms))
    }

    /// 无锁记录指定交易所与品种的底层 WebSocket 活跃帧时间戳，自动钳位异常未来时间戳防止永久致盲新鲜度看门狗。
    #[inline]
    pub fn record_ws_heartbeat(
        &self,
        exchange: ExchangeId,
        instrument: InstrumentType,
        timestamp_ms: i64,
    ) {
        let max_valid_ts = Utc::now()
            .timestamp_millis()
            .saturating_add(MAX_FUTURE_HEARTBEAT_DRIFT_MS);
        let clamped_ts = timestamp_ms.min(max_valid_ts);
        let slot_idx = venue_instrument_slot_index(exchange, instrument);
        self.venue_last_frame_ms[slot_idx].fetch_max(clamped_ts, Ordering::Relaxed);
        if !self.venue_errors.is_empty() {
            self.venue_errors.remove(&exchange);
        }
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn observe_micro_tick_slot(
        &self,
        exchange: ExchangeId,
        hot_idx: Option<usize>,
        symbol: &str,
        instrument: InstrumentType,
        bid: PriceLevel,
        ask: PriceLevel,
        timestamp_ms: i64,
    ) {
        let bid_px = decimal_to_f64_fast(bid.price);
        let ask_px = decimal_to_f64_fast(ask.price);
        let mid = (bid_px + ask_px) * 0.5;
        let bq = decimal_to_f64_fast(bid.quantity);
        let aq = decimal_to_f64_fast(ask.quantity);
        let denom = bq + aq;
        let obi = if denom > 0.0 {
            ((bq - aq) / denom) as f32
        } else {
            0.0
        };
        let sampled_vel = if let Some(idx) = hot_idx {
            let mut ring = self.hot_slots[idx].toxicity.lock();
            ring.push(timestamp_ms, mid, obi);
            ring.velocity_bps_per_sec(timestamp_ms)
        } else {
            let mut ring = self
                .overflow_toxicity
                .entry(MarketKey::new(exchange, symbol, instrument))
                .or_default();
            ring.push(timestamp_ms, mid, obi);
            ring.velocity_bps_per_sec(timestamp_ms)
        };
        if is_tier1_anchor_venue(exchange) {
            if let Some(vel) = sampled_vel {
                let epoch = (timestamp_ms.max(0) as u64) / ANCHOR_VELOCITY_BUCKET_MS;
                let vel_centi_bps = ((vel.max(0.0) * 100.0).round() as u64).min(0x00FF_FFFF);
                let packed = (epoch << 24) | vel_centi_bps;
                let bucket_idx = (epoch as usize) & (ANCHOR_VELOCITY_BUCKETS - 1);
                self.anchor_velocity_buckets[bucket_idx].fetch_max(packed, Ordering::Relaxed);
            }
        }
    }

    /// 绑定执行节点分片路由器：使每次盘口或资金费率更新在当前线程直接 `O(1)` 无锁投递至分片邮箱。
    pub fn attach_direct_router(&self, cluster: ClusterRuntime, ticks_counter: Arc<AtomicU64>) {
        self.direct_router.store(Some(Arc::new((cluster, ticks_counter))));
    }

    /// 将变更币对直接无锁路由到对应分片合并邮箱；若未绑定直通路由器且存在外部订阅者，则回退发送广播事件。
    #[inline]
    fn notify_symbol_updated(&self, symbol: &str, fallback_event: impl FnOnce() -> MarketEvent) {
        if let Some(router) = self.direct_router.load_full() {
            router.1.fetch_add(1, Ordering::Relaxed);
            router.0.route_dirty_symbol(symbol);
            return;
        }
        if self.event_tx.receiver_count() > 0 {
            let _ = self.event_tx.send(fallback_event());
        }
    }

    /// 记录指定交易所行情通道的连接断开或订阅失败原因，用于运行期诊断与健康监控。
    pub fn record_feed_error(&self, exchange: ExchangeId, message: impl Into<String>) {
        let now = Utc::now().timestamp_millis();
        self.venue_disconnects[venue_slot_offset(exchange)].fetch_add(1, Ordering::Relaxed);
        self.venue_errors.insert(exchange, (now, message.into()));
    }

    /// 当交易所重新收到正常实时推送时清理过期错误标记。
    pub fn clear_feed_error(&self, exchange: ExchangeId) {
        if !self.venue_errors.is_empty() {
            self.venue_errors.remove(&exchange);
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<MarketEvent> {
        self.event_tx.subscribe()
    }

    #[inline]
    fn resolve_slot_and_existing(
        &self,
        ex: ExchangeId,
        inst: InstrumentType,
        symbol: &str,
    ) -> (Option<usize>, Option<Arc<OrderBookSnapshot>>) {
        if let Some(sym_id) = self.interner.intern(symbol) {
            if let Some(idx) = compute_hot_slot_index(ex, inst, sym_id) {
                return (Some(idx), self.hot_slots[idx].book.load_full());
            }
        }
        let key = MarketKey::new(ex, symbol, inst);
        let existing = self.overflow_books.get(&key).map(|e| Arc::clone(&e.value().1));
        (None, existing)
    }

    #[inline]
    fn commit_book_slot(
        &self,
        hot_idx: Option<usize>,
        ex: ExchangeId,
        inst: InstrumentType,
        symbol: &str,
        arc_snap: Arc<OrderBookSnapshot>,
    ) {
        let rev = self.write_revision.fetch_add(1, Ordering::Relaxed) + 1;
        if let Some(idx) = hot_idx {
            let slot = &self.hot_slots[idx];
            slot.book.store(Some(arc_snap));
            slot.revision.store(rev, Ordering::Release);
        } else {
            self.overflow_books
                .insert(MarketKey::new(ex, symbol, inst), (rev, arc_snap));
        }
    }

    #[inline]
    fn is_slot_awaiting_l2_resync(
        &self,
        hot_idx: Option<usize>,
        ex: ExchangeId,
        symbol: &str,
        inst: InstrumentType,
    ) -> bool {
        if let Some(idx) = hot_idx {
            return self.hot_slots[idx]
                .awaiting_l2_resync
                .load(Ordering::Acquire);
        }
        self.overflow_l2_fences
            .get(&MarketKey::new(ex, symbol, inst))
            .is_some_and(|e| e.value().1)
    }

    /// 查询指定 `(exchange, symbol, instrument)` 槽位当前是否处于 L2 断序失效等待多档快照重建围栏态。
    pub fn is_awaiting_l2_resync(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> bool {
        if let Some(sym_id) = self.interner.lookup(symbol) {
            if let Some(idx) = compute_hot_slot_index(exchange, instrument, sym_id) {
                return self.hot_slots[idx]
                    .awaiting_l2_resync
                    .load(Ordering::Acquire);
            }
        }
        self.overflow_l2_fences
            .get(&MarketKey::new(exchange, symbol, instrument))
            .is_some_and(|e| e.value().1)
    }

    /// 在遇到停牌空盘口、买卖倒挂交叉盘或序列号断裂重同步期间主动清空指定交易对旧盘口快照，强制执行 Fail-Closed 保护；
    /// 若该槽位已由多档 L2 深度流接管，同步开启 `awaiting_l2_resync` 原子围栏，阻断 1 档 L1 BBO 提前写活残缺盘口。
    pub fn invalidate_book(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        reason: &str,
    ) {
        if let Some(sym_id) = self.interner.intern(symbol) {
            if let Some(idx) = compute_hot_slot_index(exchange, instrument, sym_id) {
                let rev = self.write_revision.fetch_add(1, Ordering::Relaxed) + 1;
                let slot = &self.hot_slots[idx];
                if slot.l2_managed.load(Ordering::Acquire) {
                    slot.awaiting_l2_resync.store(true, Ordering::Release);
                }
                slot.book.store(None);
                slot.revision.store(rev, Ordering::Release);
            }
        }
        let mkey = MarketKey::new(exchange, symbol, instrument);
        if let Some(mut fence) = self.overflow_l2_fences.get_mut(&mkey) {
            if fence.0 {
                fence.1 = true;
            }
        }
        self.overflow_books.remove(&mkey);
        if !reason.is_empty() {
            self.record_feed_error(exchange, format!("{} {} {}: {}", exchange, instrument, symbol, reason));
        }
    }

    /// 写入多档盘口快照；遇到单边空盘口或交叉盘立即清空旧快照（Fail-Closed），并拦截异常未来时间戳与 L2 重同步期间的 1 档 BBO 污染。
    pub fn update_book(&self, snapshot: OrderBookSnapshot) {
        let ex = snapshot.exchange;
        let inst = snapshot.instrument;
        if snapshot.bids.is_empty() || snapshot.asks.is_empty() {
            self.invalidate_book(ex, &snapshot.symbol, inst, "empty_or_halted_orderbook");
            return;
        }
        if let (Some(best_bid), Some(best_ask)) = (snapshot.bids.first(), snapshot.asks.first()) {
            if best_bid.price <= Decimal::ZERO
                || best_ask.price <= Decimal::ZERO
                || best_bid.quantity <= Decimal::ZERO
                || best_ask.quantity <= Decimal::ZERO
                || best_bid.price >= best_ask.price
            {
                self.invalidate_book(ex, &snapshot.symbol, inst, "crossed_or_invalid_orderbook");
                return;
            }
        }
        let ts_ms = snapshot.timestamp_ms;
        let is_live = snapshot.source == FeedSource::LiveWs;
        if is_live {
            let max_valid_ts = Utc::now()
                .timestamp_millis()
                .saturating_add(MAX_FUTURE_HEARTBEAT_DRIFT_MS);
            if ts_ms > max_valid_ts {
                self.record_feed_error(
                    ex,
                    format!(
                        "Rejected future-timestamped book frame on {} ({} > {})",
                        snapshot.symbol, ts_ms, max_valid_ts
                    ),
                );
                return;
            }
            self.has_live_ws_books.store(true, Ordering::Relaxed);
        }
        let (hot_idx, existing_opt) =
            self.resolve_slot_and_existing(ex, inst, &snapshot.symbol);
        let is_multi_level_l2 = snapshot.bids.len() >= 2 || snapshot.asks.len() >= 2;
        if !is_multi_level_l2
            && self.is_slot_awaiting_l2_resync(hot_idx, ex, &snapshot.symbol, inst)
        {
            return;
        }

        if let Some(ref existing) = existing_opt {
            if ts_ms < existing.timestamp_ms {
                return;
            }
            if ts_ms == existing.timestamp_ms
                && snapshot.bids == existing.bids
                && snapshot.asks == existing.asks
            {
                return;
            }
        }
        let top_pair = snapshot.best_bid().zip(snapshot.best_ask());

        if is_live {
            self.record_ws_heartbeat(ex, inst, ts_ms);
        }
        if is_live
            && snapshot.sequence > 0
            && existing_opt
                .as_ref()
                .is_some_and(|ex_book| self.try_backfill_deeper_levels(hot_idx, ex_book, &snapshot))
        {
            self.venue_counters[venue_slot_offset(ex)].fetch_add(1, Ordering::Relaxed);
            return;
        }
        if let Some((bid, ask)) = top_pair {
            self.observe_micro_tick_slot(ex, hot_idx, &snapshot.symbol, inst, bid, ask, ts_ms);
        }

        let sym_str = snapshot.symbol.clone();
        if is_multi_level_l2 {
            if let Some(idx) = hot_idx {
                let slot = &self.hot_slots[idx];
                slot.l2_managed.store(true, Ordering::Release);
                slot.awaiting_l2_resync.store(false, Ordering::Release);
            } else {
                self.overflow_l2_fences
                    .insert(MarketKey::new(ex, &sym_str, inst), (true, false));
            }
        }
        let arc_snap = Arc::new(snapshot);
        if let Some(obs) = self.tape_observer.load_full() {
            obs.on_orderbook(&arc_snap, Utc::now().timestamp_micros());
        }
        self.commit_book_slot(hot_idx, ex, inst, &sym_str, arc_snap);
        self.venue_counters[venue_slot_offset(ex)].fetch_add(1, Ordering::Relaxed);
        self.total_updates.fetch_add(1, Ordering::Relaxed);
        self.notify_symbol_updated(&sym_str, || {
            MarketEvent::OrderBookUpdated(MarketKey::new(ex, &sym_str, inst))
        });
    }

    /// 当迟到的多档快照序列号略落后于内存中最新逐笔 BBO（且 `incoming.timestamp_ms <= existing.timestamp_ms`、年龄差 `<= 250ms`）时，
    /// 保留最新买一卖一并回填深档流动性；若 `incoming.timestamp_ms > existing.timestamp_ms`（如 WS 断线重连后序列号从 1 重置），必须返回 `false` 由新快照完整覆盖！
    fn try_backfill_deeper_levels(
        &self,
        hot_idx: Option<usize>,
        existing: &OrderBookSnapshot,
        incoming: &OrderBookSnapshot,
    ) -> bool {
        if existing.source != FeedSource::LiveWs || existing.sequence <= incoming.sequence {
            return false;
        }
        if incoming.timestamp_ms > existing.timestamp_ms {
            return false;
        }
        if existing.timestamp_ms - incoming.timestamp_ms > MAX_BBO_DEPTH_CARRY_AGE_MS {
            return true;
        }
        let (Some(&top_bid), Some(&top_ask)) = (existing.bids.first(), existing.asks.first())
        else {
            return false;
        };
        let mut merged_bids = Vec::with_capacity(MAX_MERGED_DEPTH_LEVELS);
        merged_bids.push(top_bid);
        for lvl in &incoming.bids {
            if lvl.price < top_bid.price && merged_bids.len() < MAX_MERGED_DEPTH_LEVELS {
                merged_bids.push(*lvl);
            }
        }
        let mut merged_asks = Vec::with_capacity(MAX_MERGED_DEPTH_LEVELS);
        merged_asks.push(top_ask);
        for lvl in &incoming.asks {
            if lvl.price > top_ask.price && merged_asks.len() < MAX_MERGED_DEPTH_LEVELS {
                merged_asks.push(*lvl);
            }
        }
        let sym = existing.symbol.clone();
        let backfilled = OrderBookSnapshot {
            exchange: existing.exchange,
            symbol: sym.clone(),
            instrument: existing.instrument,
            bids: merged_bids,
            asks: merged_asks,
            timestamp_ms: existing.timestamp_ms,
            sequence: existing.sequence,
            source: FeedSource::LiveWs,
        };
        self.commit_book_slot(
            hot_idx,
            existing.exchange,
            existing.instrument,
            &sym,
            Arc::new(backfilled),
        );
        true
    }

    /// 融合 `0ms / 10ms` 极速逐笔最优买卖盘（BBO）：交叉盘/非法值立即清空旧快照，并拦截未来时间戳污染。
    pub fn update_bbo(&self, tick: BboUpdate<'_>) {
        if tick.best_bid.price <= Decimal::ZERO
            || tick.best_ask.price <= Decimal::ZERO
            || tick.best_bid.quantity <= Decimal::ZERO
            || tick.best_ask.quantity <= Decimal::ZERO
            || tick.best_bid.price >= tick.best_ask.price
        {
            self.invalidate_book(tick.exchange, tick.symbol, tick.instrument, "crossed_or_invalid_bbo");
            return;
        }
        let max_valid_ts = Utc::now()
            .timestamp_millis()
            .saturating_add(MAX_FUTURE_HEARTBEAT_DRIFT_MS);
        if tick.timestamp_ms > max_valid_ts {
            self.record_feed_error(
                tick.exchange,
                format!("Rejected future-timestamped BBO frame on {}", tick.symbol),
            );
            return;
        }
        self.has_live_ws_books.store(true, Ordering::Relaxed);
        let (hot_idx, existing_opt) =
            self.resolve_slot_and_existing(tick.exchange, tick.instrument, tick.symbol);
        // 若该槽位已由多档 L2 流接管且正处于断序重同步围栏期，严禁 1 档 L1 BBO 提前覆写复活残缺盘口！
        if self.is_slot_awaiting_l2_resync(hot_idx, tick.exchange, tick.symbol, tick.instrument) {
            return;
        }
        let Some((bids, asks, next_seq)) = Self::merge_bbo_levels(existing_opt.as_deref(), &tick)
        else {
            return;
        };

        let snapshot = OrderBookSnapshot {
            exchange: tick.exchange,
            symbol: tick.symbol.to_string(),
            instrument: tick.instrument,
            bids,
            asks,
            timestamp_ms: tick.timestamp_ms,
            sequence: next_seq,
            source: FeedSource::LiveWs,
        };
        let arc_snap = Arc::new(snapshot);
        if let Some(obs) = self.tape_observer.load_full() {
            obs.on_orderbook(&arc_snap, Utc::now().timestamp_micros());
        }
        self.commit_book_slot(
            hot_idx,
            tick.exchange,
            tick.instrument,
            tick.symbol,
            arc_snap,
        );
        self.record_ws_heartbeat(tick.exchange, tick.instrument, tick.timestamp_ms);
        self.observe_micro_tick_slot(
            tick.exchange,
            hot_idx,
            tick.symbol,
            tick.instrument,
            tick.best_bid,
            tick.best_ask,
            tick.timestamp_ms,
        );
        self.venue_counters[venue_slot_offset(tick.exchange)].fetch_add(1, Ordering::Relaxed);
        self.total_updates.fetch_add(1, Ordering::Relaxed);
        self.notify_symbol_updated(tick.symbol, || {
            MarketEvent::OrderBookUpdated(MarketKey::new(
                tick.exchange,
                tick.symbol,
                tick.instrument,
            ))
        });
    }

    /// 将最新第 1 档买卖盘与新鲜度 `<= 250ms` 的已有深档合并（BBO 改善时完整保留原第 1 档作为新第 2 档；断线重连时间戳前进时允许新序列号接管）。
    fn merge_bbo_levels(
        existing_opt: Option<&OrderBookSnapshot>,
        tick: &BboUpdate<'_>,
    ) -> Option<(Vec<PriceLevel>, Vec<PriceLevel>, u64)> {
        let Some(existing) = existing_opt else {
            return Some((
                vec![tick.best_bid],
                vec![tick.best_ask],
                tick.sequence.max(1),
            ));
        };
        if tick.timestamp_ms < existing.timestamp_ms {
            return None;
        }
        if tick.timestamp_ms == existing.timestamp_ms
            && tick.sequence > 0
            && existing.sequence > tick.sequence
        {
            return None;
        }
        let carry_deeper =
            tick.timestamp_ms - existing.timestamp_ms <= MAX_BBO_DEPTH_CARRY_AGE_MS;
        let mut merged_bids = Vec::with_capacity(if carry_deeper {
            (existing.bids.len() + 1).clamp(1, MAX_MERGED_DEPTH_LEVELS)
        } else {
            1
        });
        merged_bids.push(tick.best_bid);
        if carry_deeper {
            for lvl in &existing.bids {
                if lvl.price < tick.best_bid.price && merged_bids.len() < MAX_MERGED_DEPTH_LEVELS {
                    merged_bids.push(*lvl);
                }
            }
        }
        let mut merged_asks = Vec::with_capacity(if carry_deeper {
            (existing.asks.len() + 1).clamp(1, MAX_MERGED_DEPTH_LEVELS)
        } else {
            1
        });
        merged_asks.push(tick.best_ask);
        if carry_deeper {
            for lvl in &existing.asks {
                if lvl.price > tick.best_ask.price && merged_asks.len() < MAX_MERGED_DEPTH_LEVELS {
                    merged_asks.push(*lvl);
                }
            }
        }
        let seq = if tick.sequence > 0 {
            tick.sequence
        } else {
            existing.sequence.wrapping_add(1)
        };
        Some((merged_bids, merged_asks, seq))
    }

    pub fn update_funding(&self, tick: FundingRateTick) {
        let ex = tick.exchange;
        let key = (ex, tick.symbol.clone());
        if tick.source == FeedSource::LiveWs {
            self.record_ws_heartbeat(ex, InstrumentType::Perp, tick.timestamp_ms);
        }
        if let Some(prev) = self.funding.get(&key) {
            if prev.next_funding_time_ms > 0 && tick.next_funding_time_ms > prev.next_funding_time_ms
            {
                let step = tick.next_funding_time_ms - prev.next_funding_time_ms;
                if let Some(hours) = infer_funding_hours_from_step(step) {
                    self.funding_intervals.insert(key.clone(), hours);
                }
            }
        }
        self.update_funding_ema(&key, tick.funding_rate, tick.timestamp_ms);
        if let Some(obs) = self.tape_observer.load_full() {
            obs.on_funding(&tick, Utc::now().timestamp_millis());
        }
        let rev = self.write_revision.fetch_add(1, Ordering::Relaxed) + 1;
        self.funding.insert(key.clone(), Arc::new(tick));
        self.funding_revisions.insert(key.clone(), rev);
        self.venue_counters[venue_slot_offset(ex)].fetch_add(1, Ordering::Relaxed);
        self.total_updates.fetch_add(1, Ordering::Relaxed);
        self.notify_symbol_updated(&key.1, || MarketEvent::FundingUpdated(key.0, key.1.clone()));
    }

    /// 维护单所单币对资金费率的指数移动平均值（EMA），抑制盘中秒级溢价噪音导致的误开仓与误平仓。
    fn update_funding_ema(&self, key: &(ExchangeId, String), rate: Decimal, ts_ms: i64) {
        let next_ema = match self.funding_ema.get(key) {
            Some(entry) => {
                let (prev_rate, prev_ts) = *entry.value();
                let dt = ts_ms.saturating_sub(prev_ts);
                if dt > FUNDING_EMA_RESET_GAP_MS {
                    rate
                } else {
                    let alpha = if dt >= FUNDING_EMA_MIN_STEP_MS {
                        FUNDING_EMA_ALPHA
                    } else {
                        FUNDING_EMA_FAST_ALPHA
                    };
                    (prev_rate * (Decimal::ONE - alpha) + rate * alpha).round_dp(8)
                }
            }
            None => rate,
        };
        self.funding_ema.insert(key.clone(), (next_ema, ts_ms));
    }

    /// 返回指定交易所币对经 EMA 平滑后的资金费率（无平滑历史时回退至最新快照费率）。
    pub fn smoothed_funding_rate(&self, exchange: ExchangeId, symbol: &str) -> Option<Decimal> {
        let key = (exchange, symbol.to_string());
        if let Some(entry) = self.funding_ema.get(&key) {
            return Some(entry.value().0);
        }
        self.funding.get(&key).map(|f| f.funding_rate)
    }

    /// 写入从交易所合约元数据同步到的真实资金费率结算周期（1h / 2h / 4h / 8h）。
    pub fn set_funding_interval_hours(&self, exchange: ExchangeId, symbol: &str, hours: u32) {
        if (1..=24).contains(&hours) {
            self.funding_intervals
                .insert((exchange, symbol.to_string()), hours);
        }
    }

    /// 查询指定交易所永续合约的动态结算周期小时数（Hyperliquid 原生默认 1h，中心化交易所默认 8h）。
    pub fn funding_interval_hours(&self, exchange: ExchangeId, symbol: &str) -> u32 {
        self.funding_intervals
            .get(&(exchange, symbol.to_string()))
            .map(|v| (*v.value()).clamp(1, 24))
            .unwrap_or(if exchange == ExchangeId::Hyperliquid {
                1
            } else {
                DEFAULT_FUNDING_INTERVAL_HOURS
            })
    }

    /// 计算指定盘口在「主从非对称新鲜度 + 回测严格毫秒因果」规则下的最大允许年龄（毫秒）。
    pub fn max_book_staleness_ms(book: &OrderBookSnapshot, is_funding_scan: bool) -> i64 {
        if book.source == FeedSource::Simulated {
            return CAUSAL_SIMULATED_BOOK_MAX_STALENESS_MS;
        }
        if is_funding_scan {
            return LIVE_FUNDING_BOOK_MAX_STALENESS_MS;
        }
        if is_tier1_anchor_venue(book.exchange) {
            if is_core_high_freq_symbol(&book.symbol) {
                LIVE_ANCHOR_CORE_MAX_STALENESS_MS
            } else {
                LIVE_ANCHOR_ALT_MAX_STALENESS_MS
            }
        } else {
            LIVE_FOLLOWER_MAX_STALENESS_MS
        }
    }

    /// 按评估基准时钟 `reference_now_ms`（实盘传当前毫秒时钟，回测传当前回放帧时钟）与主从非对称双时钟获取可安全用于策略计算的盘口快照。
    pub fn get_fresh_strategy_book(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        reference_now_ms: i64,
        is_funding_scan: bool,
    ) -> Option<Arc<OrderBookSnapshot>> {
        let book = self.get_book(exchange, symbol, instrument)?;
        if book.source == FeedSource::Simulated && book.timestamp_ms > reference_now_ms {
            return None;
        }
        if book.source == FeedSource::LiveWs
            && book.timestamp_ms > reference_now_ms.saturating_add(MAX_FUTURE_HEARTBEAT_DRIFT_MS)
        {
            return None;
        }
        let max_book_ms = Self::max_book_staleness_ms(&book, is_funding_scan);
        if reference_now_ms.saturating_sub(book.timestamp_ms) > max_book_ms {
            return None;
        }
        if book.source == FeedSource::LiveWs && !is_funding_scan {
            let socket_limit = if is_tier1_anchor_venue(exchange) {
                LIVE_ANCHOR_SOCKET_LIVENESS_MS
            } else {
                LIVE_FOLLOWER_SOCKET_LIVENESS_MS
            };
            let last_sock = self.venue_last_frame_ms
                [venue_instrument_slot_index(exchange, instrument)]
            .load(Ordering::Relaxed);
            if last_sock > 0 && reference_now_ms.saturating_sub(last_sock) > socket_limit {
                return None;
            }
        }
        Some(book)
    }

    /// 按评估基准时钟 `reference_now_ms` 校验交易腿盘口是否满足风控与毫秒级新鲜度上限；过期或未来前视越界时返回 `(actual_age_ms, limit_ms)`。
    pub fn validate_leg_freshness(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        reference_now_ms: i64,
        is_funding: bool,
        risk_cap_ms: i64,
    ) -> Result<(), (i64, i64)> {
        let Some(book) = self.get_book(exchange, symbol, instrument) else {
            return Err((i64::MAX, risk_cap_ms));
        };
        let eff_limit = Self::max_book_staleness_ms(&book, is_funding).min(risk_cap_ms);
        if book.source == FeedSource::Simulated && book.timestamp_ms > reference_now_ms {
            return Err((i64::MAX, eff_limit));
        }
        let age_ms = reference_now_ms.saturating_sub(book.timestamp_ms).max(0);
        if age_ms > eff_limit {
            return Err((age_ms, eff_limit));
        }
        if book.source == FeedSource::LiveWs && !is_funding {
            let socket_limit = if is_tier1_anchor_venue(exchange) {
                LIVE_ANCHOR_SOCKET_LIVENESS_MS
            } else {
                LIVE_FOLLOWER_SOCKET_LIVENESS_MS
            };
            let last_sock = self.venue_last_frame_ms
                [venue_instrument_slot_index(exchange, instrument)]
            .load(Ordering::Relaxed);
            if last_sock > 0 {
                let sock_age = reference_now_ms.saturating_sub(last_sock).max(0);
                if sock_age > socket_limit {
                    return Err((sock_age, socket_limit));
                }
            }
        }
        Ok(())
    }

    /// 检测任意交易所（覆盖全部 6 家交易所，含 Hyperliquid/Hotcoin/Astralx）在过去 350ms 内是否正在发生不利于 `hedge_side` 对冲方向的单边强平/毒流急跳；命中时返回急跳幅度（bps）。
    pub fn detect_adverse_toxic_jump(
        &self,
        anchor_ex: ExchangeId,
        symbol: &str,
        hedge_side: Side,
        now_ms: i64,
    ) -> Option<Decimal> {
        let sym_id_opt = self.interner.lookup(symbol);
        for inst in [InstrumentType::Perp, InstrumentType::Spot] {
            let jump_opt = if let Some(sym_id) = sym_id_opt {
                compute_hot_slot_index(anchor_ex, inst, sym_id).and_then(|idx| {
                    self.hot_slots[idx]
                        .toxicity
                        .lock()
                        .max_jump_within_bps(now_ms, MICRO_TOXICITY_WINDOW_MS)
                })
            } else {
                let key = MarketKey::new(anchor_ex, symbol, inst);
                self.overflow_toxicity
                    .get(&key)
                    .and_then(|r| r.max_jump_within_bps(now_ms, MICRO_TOXICITY_WINDOW_MS))
            };
            let Some((signed_jump, obi)) = jump_opt else {
                continue;
            };
            let is_toxic = match hedge_side {
                Side::Sell => {
                    signed_jump <= -TOXIC_JUMP_HARD_BPS
                        || (signed_jump <= -TOXIC_JUMP_SOFT_BPS && obi <= -TOXIC_OBI_THRESHOLD)
                }
                Side::Buy => {
                    signed_jump >= TOXIC_JUMP_HARD_BPS
                        || (signed_jump >= TOXIC_JUMP_SOFT_BPS && obi >= TOXIC_OBI_THRESHOLD)
                }
            };
            if is_toxic {
                return Decimal::from_f64_retain(signed_jump.abs()).map(|d| d.round_dp(2));
            }
        }
        None
    }

    /// `O(1)` 纯无锁计算最近 1s 窗口内全市场一线主盘的峰值瞬时价格变动速率（`bps/s`）：
    /// 直接扫描 16 个预对齐 `AtomicU64` 时间分桶（零 `Mutex` 争用、尾延迟 `< 15ns`）。
    pub fn peak_anchor_velocity_bps_per_sec(&self, now_ms: i64) -> Option<Decimal> {
        let cur_epoch = (now_ms.max(0) as u64) / ANCHOR_VELOCITY_BUCKET_MS;
        let mut max_centi_bps = 0u64;
        let mut has_sample = false;
        for bucket in self.anchor_velocity_buckets.iter() {
            let packed = bucket.load(Ordering::Relaxed);
            if packed == 0 {
                continue;
            }
            let epoch = packed >> 24;
            if epoch <= cur_epoch && (cur_epoch - epoch) <= ANCHOR_VELOCITY_WINDOW_BUCKETS {
                let vel_cbps = packed & 0x00FF_FFFF;
                max_centi_bps = max_centi_bps.max(vel_cbps);
                has_sample = true;
            }
        }
        has_sample.then(|| Decimal::new(max_centi_bps as i64, 2))
    }

    /// 返回关联的交易对驻留器句柄，供策略热循环预先缓存 `SymbolId(u16)`。
    #[inline]
    pub fn symbol_interner(&self) -> &SymbolInterner {
        &self.interner
    }

    /// `O(1)` 纯无锁原子指针加载：通过预驻留 `SymbolId(u16)` 直接寻址 64 字节对齐 `CachePadded` 槽位（零哈希、零锁竞争、零堆分配）。
    #[inline]
    pub fn get_book_by_id(
        &self,
        exchange: ExchangeId,
        sym_id: SymbolId,
        instrument: InstrumentType,
    ) -> Option<Arc<OrderBookSnapshot>> {
        let idx = compute_hot_slot_index(exchange, instrument, sym_id)?;
        self.hot_slots[idx].book.load_full()
    }

    pub fn get_book(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<Arc<OrderBookSnapshot>> {
        if let Some(sym_id) = self.interner.lookup(symbol) {
            if let Some(idx) = compute_hot_slot_index(exchange, instrument, sym_id) {
                return self.hot_slots[idx].book.load_full();
            }
        }
        let key = MarketKey::new(exchange, symbol, instrument);
        self.overflow_books
            .get(&key)
            .map(|entry| Arc::clone(&entry.value().1))
    }

    pub fn get_funding(&self, exchange: ExchangeId, symbol: &str) -> Option<Arc<FundingRateTick>> {
        self.funding
            .get(&(exchange, symbol.to_string()))
            .map(|entry| Arc::clone(entry.value()))
    }

    /// 写入链上永续合约透明持仓量（OI）、预言机溢价与冲击价格快照。
    pub fn update_onchain_telemetry(&self, telemetry: OnchainPerpTelemetry) {
        if let Some(obs) = self.tape_observer.load_full() {
            obs.on_onchain(&telemetry, Utc::now().timestamp_millis());
        }
        let key = (telemetry.exchange, telemetry.symbol.clone());
        self.onchain_metrics.insert(key, Arc::new(telemetry));
    }

    /// 读取指定链上交易对的最新持仓量与预言机溢价快照。
    pub fn get_onchain_telemetry(
        &self,
        exchange: ExchangeId,
        symbol: &str,
    ) -> Option<Arc<OnchainPerpTelemetry>> {
        self.onchain_metrics
            .get(&(exchange, symbol.to_string()))
            .map(|entry| Arc::clone(entry.value()))
    }

    /// 严格故障闭合（Fail-Closed）查询 `1 USDC` 折合 `USDT` 汇率：
    /// - 若任意锚定所存在新鲜 `USDC/USDT` 盘口且价格位于 `[0.97, 1.03]` 理性区间，返回其中间价；
    /// - 若无盘口、盘口超时过期或发生脱锚，一律返回 `None` 熔断拒单（严禁静默回退 `1.0`）。
    pub fn try_usdc_to_usdt_rate_at(&self, reference_now_ms: i64) -> Option<Decimal> {
        for ex in [ExchangeId::Binance, ExchangeId::Okx, ExchangeId::Bybit] {
            let Some(book) = self.get_book(ex, "USDC/USDT", InstrumentType::Spot) else {
                continue;
            };
            if reference_now_ms < book.timestamp_ms
                || reference_now_ms.saturating_sub(book.timestamp_ms) > MAX_FRESH_FX_PEG_AGE_MS
            {
                continue;
            }
            let mid = book.mid_price()?;
            if mid < MIN_RATIONAL_USDC_PEG || mid > MAX_RATIONAL_USDC_PEG {
                return None;
            }
            return Some(mid);
        }
        None
    }

    /// 查询 `1 USDC` 折合 `USDT` 汇率；若处于脱锚或实盘未水合态返回 `Decimal::ZERO`（下游严格优先调用 `try_usdc_to_usdt_rate_at`）。
    pub fn usdc_to_usdt_rate_at(&self, now_ms: i64) -> Decimal {
        self.try_usdc_to_usdt_rate_at(now_ms)
            .unwrap_or(Decimal::ZERO)
    }

    /// 返回当前主流现货盘口实测的 `1 USDC` 折合 `USDT` 汇率（脱锚或未水合时返回 `0`）。
    pub fn usdc_to_usdt_rate(&self) -> Decimal {
        self.usdc_to_usdt_rate_at(Utc::now().timestamp_millis())
    }
}

/// 交易所成交回执手续费换算入参：收敛成交标的、市场品种（区分 Hyperliquid `Spot` `USDT0` 与 `Perp` `USDC`）、成交量价与原始扣费币种明细。
#[derive(Debug, Clone, Copy)]
pub struct ReportedFillFeeInput<'a> {
    pub exchange: ExchangeId,
    pub symbol: &'a str,
    pub instrument: InstrumentType,
    pub filled_qty: Decimal,
    pub avg_fill_price: Decimal,
    pub reported_fee: Option<Decimal>,
    pub reported_fee_asset: Option<&'a str>,
    pub now_ms: i64,
}

/// 严格故障闭合（Fail-Closed）的手续费异常上限（250 bps = 2.5%），拦截单位错位或脏数据回执。
const MAX_SANITY_REPORTED_FEE_BPS: Decimal = dec!(250);

impl MarketStore {
    /// 按给定参考时钟 `reference_now_ms` 与最大允许年龄 `max_age_ms` 校验盘口快照因果新鲜度（阻断未来漂移超限或过期盘口）。
    #[inline]
    pub fn is_book_fresh_at(
        &self,
        book: &OrderBookSnapshot,
        reference_now_ms: i64,
        max_age_ms: i64,
    ) -> bool {
        book.timestamp_ms <= reference_now_ms.saturating_add(MAX_FUTURE_HEARTBEAT_DRIFT_MS)
            && reference_now_ms.saturating_sub(book.timestamp_ms) <= max_age_ms
    }

    /// 严格故障闭合（Fail-Closed）获取指定交易所与品种盘口原始计价单位折算至 `USDT` 的乘数：
    /// 仅当 `exchange == ExchangeId::Hyperliquid && instrument == InstrumentType::Perp` 时将统一符号 `"*/USDT"` 映射至原生 `USDC` 结算汇率，
    /// 确保 Hyperliquid `Spot` `"BTC/USDT"`（`USDT0`）严格保持 `1.0`，脱锚或缺失时返回 `None`。
    pub fn try_venue_quote_to_usdt_rate_at(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        now_ms: i64,
    ) -> Option<Decimal> {
        let quote = split_symbol(symbol).map_or("USDT", |(_, q)| q);
        if (exchange == ExchangeId::Hyperliquid
            && instrument == InstrumentType::Perp
            && quote.eq_ignore_ascii_case("USDT"))
            || quote.eq_ignore_ascii_case("USDC")
        {
            self.try_usdc_to_usdt_rate_at(now_ms)
        } else if quote.eq_ignore_ascii_case("USDT")
            || quote.eq_ignore_ascii_case("USD")
            || quote.eq_ignore_ascii_case("USDH")
        {
            Some(Decimal::ONE)
        } else {
            self.estimate_usd_price_at(quote, now_ms)
        }
    }

    /// 纯量纲安全换算：从交易所成交回执原始扣费金额与币种反推真实费率（bps）。
    /// 扣费币等于计价币或基础币时直接做无量纲比值（零汇率误差）；
    /// 第三方平台币抵扣缺少新鲜盘口汇率时严格 Fail-Closed 返回 `None`。
    pub fn resolve_reported_fee_bps(&self, input: ReportedFillFeeInput<'_>) -> Option<Decimal> {
        if input.filled_qty <= Decimal::ZERO || input.avg_fill_price <= Decimal::ZERO {
            return None;
        }
        let raw_fee = input.reported_fee?.abs();
        let fee_asset = input.reported_fee_asset?.trim();
        if fee_asset.is_empty() {
            return None;
        }
        let (base, quote) = split_symbol(input.symbol)?;
        let is_native_quote = fee_asset.eq_ignore_ascii_case(quote)
            || (input.exchange == ExchangeId::Hyperliquid
                && input.instrument == InstrumentType::Perp
                && quote.eq_ignore_ascii_case("USDT")
                && fee_asset.eq_ignore_ascii_case("USDC"));
        let bps = if is_native_quote {
            let notional_quote = input.filled_qty * input.avg_fill_price;
            (raw_fee / notional_quote) * dec!(10_000)
        } else if fee_asset.eq_ignore_ascii_case(base) {
            (raw_fee / input.filled_qty) * dec!(10_000)
        } else {
            let quote_fx = self
                .try_venue_quote_to_usdt_rate_at(
                    input.exchange,
                    input.symbol,
                    input.instrument,
                    input.now_ms,
                )
                .filter(|r| *r > Decimal::ZERO)?;
            let notional_usd = input.filled_qty * input.avg_fill_price * quote_fx;
            let fee_asset_usd = self
                .estimate_usd_price_at(fee_asset, input.now_ms)
                .filter(|p| *p > Decimal::ZERO)?;
            ((raw_fee * fee_asset_usd) / notional_usd) * dec!(10_000)
        };
        (bps <= MAX_SANITY_REPORTED_FEE_BPS).then_some(bps)
    }

    /// 按量纲安全换算结果计算成交回执的权威美元手续费（`authoritative_fee_usd`）；
    /// 若缺失有效汇率或扣费币种信息则严格 Fail-Closed 返回 `None`。
    pub fn resolve_reported_fee_usd(&self, input: ReportedFillFeeInput<'_>) -> Option<Decimal> {
        let bps = self.resolve_reported_fee_bps(input)?;
        let quote_fx = self
            .try_venue_quote_to_usdt_rate_at(
                input.exchange,
                input.symbol,
                input.instrument,
                input.now_ms,
            )
            .filter(|r| *r > Decimal::ZERO)?;
        let notional_usd = input.filled_qty * input.avg_fill_price * quote_fx;
        Some(((notional_usd * bps) / dec!(10_000)).round_dp(6))
    }

    /// 按指定参考毫秒时间戳与市场品种将交易所盘口原始计价单位折算为统一 `USDT` 计价乘数（仅 Hyperliquid `Perp` 的 `*/USDT` 映射原生 `USDC` 汇率，Hyperliquid `Spot` `BTC/USDT` 保持 `1.0`）。
    pub fn venue_quote_to_usdt_rate_at(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        now_ms: i64,
    ) -> Decimal {
        let quote = split_symbol(symbol).map_or("USDT", |(_, q)| q);
        if (exchange == ExchangeId::Hyperliquid
            && instrument == InstrumentType::Perp
            && quote.eq_ignore_ascii_case("USDT"))
            || quote.eq_ignore_ascii_case("USDC")
        {
            self.usdc_to_usdt_rate_at(now_ms)
        } else {
            Decimal::ONE
        }
    }

    /// 将指定交易所与品种盘口原始计价单位折算为统一 `USDT` 计价乘数。
    pub fn venue_quote_to_usdt_rate(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Decimal {
        self.venue_quote_to_usdt_rate_at(exchange, symbol, instrument, Utc::now().timestamp_millis())
    }

    pub fn has_fresh_live_book(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        max_age_ms: i64,
    ) -> bool {
        let now = Utc::now().timestamp_millis();
        if let Some(book) = self.get_book(exchange, symbol, instrument) {
            book.source == FeedSource::LiveWs && (now - book.timestamp_ms) <= max_age_ms
        } else {
            false
        }
    }

    pub fn has_fresh_live_funding(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        max_age_ms: i64,
    ) -> bool {
        let now = Utc::now().timestamp_millis();
        if let Some(tick) = self.get_funding(exchange, symbol) {
            tick.source == FeedSource::LiveWs && (now - tick.timestamp_ms) <= max_age_ms
        } else {
            false
        }
    }

    pub fn estimate_usd_price(&self, asset: &str) -> Option<Decimal> {
        self.estimate_usd_price_at(asset, Utc::now().timestamp_millis())
    }

    /// 按指定参考时间戳严格故障闭合估算资产的 USD 单价（USDC 脱锚或基础行情缺失时返回 `None`，绝不伪造 `$1.00`）。
    pub fn estimate_usd_price_at(&self, asset: &str, now_ms: i64) -> Option<Decimal> {
        if asset.eq_ignore_ascii_case("USDT")
            || asset.eq_ignore_ascii_case("USD")
            || asset.eq_ignore_ascii_case("USDH")
        {
            return Some(dec!(1));
        }
        if asset.eq_ignore_ascii_case("USDC") {
            return self.try_usdc_to_usdt_rate_at(now_ms);
        }
        let pair = format!("{}/USDT", asset.trim().to_uppercase());
        let mut fallback_sim_px: Option<Decimal> = None;
        for inst in [InstrumentType::Spot, InstrumentType::Perp] {
            for ex in ExchangeId::ALL {
                let Some(book) = self.get_book(ex, &pair, inst) else {
                    continue;
                };
                if book.timestamp_ms > now_ms
                    || now_ms.saturating_sub(book.timestamp_ms) > MAX_FRESH_FX_PEG_AGE_MS
                {
                    continue;
                }
                let Some(mid) = book.mid_price() else {
                    continue;
                };
                let fx = if ex == ExchangeId::Hyperliquid && inst == InstrumentType::Perp {
                    self.try_usdc_to_usdt_rate_at(now_ms)?
                } else {
                    Decimal::ONE
                };
                let usd_px = mid * fx;
                if book.source == FeedSource::LiveWs {
                    return Some(usd_px);
                }
                if fallback_sim_px.is_none() {
                    fallback_sim_px = Some(usd_px);
                }
            }
        }
        fallback_sim_px
    }

    pub fn live_reference_mid(&self, symbol: &str) -> Option<Decimal> {
        let now = Utc::now().timestamp_millis();
        for ex in ExchangeId::ALL {
            if let Some(book) = self.get_book(ex, symbol, InstrumentType::Spot) {
                if book.source == FeedSource::LiveWs && (now - book.timestamp_ms) <= 30_000 {
                    if let Some(mid) = book.mid_price() {
                        return Some(mid);
                    }
                }
            }
        }
        None
    }

    /// 严格故障闭合（Fail-Closed）将交易对计价币金额折算为 USD（如 `ETH/BTC` 在缺失 `BTC/USDT` 盘口或 `USDC` 脱锚时返回 `None`，严禁把 `1 BTC` 当作 `$1.00`！）。
    pub fn try_quote_to_usd(&self, symbol: &str, quote_amount: Decimal) -> Option<Decimal> {
        let (_, quote) = split_symbol(symbol)?;
        let quote_usd = self.estimate_usd_price(quote)?;
        (quote_usd > Decimal::ZERO).then(|| quote_amount * quote_usd)
    }

    pub fn quote_to_usd(&self, symbol: &str, quote_amount: Decimal) -> Decimal {
        self.try_quote_to_usd(symbol, quote_amount)
            .unwrap_or(Decimal::ZERO)
    }

    fn for_each_venue_book(
        &self,
        ex: ExchangeId,
        mut f: impl FnMut(u64, &Arc<OrderBookSnapshot>),
    ) {
        let sym_count = self.interner.len();
        for inst in [InstrumentType::Spot, InstrumentType::Perp] {
            let base = venue_instrument_slot_index(ex, inst) * MAX_HOT_INTERNED_SYMBOLS;
            for s in 0..sym_count {
                let slot = &self.hot_slots[base + s];
                if let Some(book) = slot.book.load_full() {
                    let rev = slot.revision.load(Ordering::Acquire);
                    f(rev, &book);
                }
            }
        }
        for entry in self.overflow_books.iter() {
            if entry.key().exchange == ex {
                let (rev, ref book) = *entry.value();
                f(rev, book);
            }
        }
    }

    pub fn venue_health(&self, enabled_exchanges: &[ExchangeId]) -> Vec<VenueHealthSnapshot> {
        let now = Utc::now().timestamp_millis();
        ExchangeId::ALL
            .into_iter()
            .map(|ex| {
                let enabled = enabled_exchanges.contains(&ex);
                let mut live_count = 0usize;
                let mut sim_count = 0usize;
                let mut stale_count = 0usize;
                let mut min_age: Option<i64> = None;

                self.for_each_venue_book(ex, |_rev, book| {
                    let age = (now - book.timestamp_ms).max(0);
                    min_age = Some(min_age.map_or(age, |prev| prev.min(age)));
                    if age > MAX_FRESH_BOOK_AGE_MS {
                        stale_count += 1;
                    }
                    match book.source {
                        FeedSource::LiveWs => live_count += 1,
                        FeedSource::RestFallback | FeedSource::Simulated => sim_count += 1,
                    }
                });

                let funding_count = self.funding.iter().filter(|e| e.key().0 == ex).count();
                let total_messages =
                    self.venue_counters[venue_slot_offset(ex)].load(Ordering::Relaxed);
                let disconnect_count =
                    self.venue_disconnects[venue_slot_offset(ex)].load(Ordering::Relaxed);
                let last_error = self.venue_errors.get(&ex).map(|e| e.value().1.clone());
                let is_auth_err = last_error.as_deref().is_some_and(|msg| {
                    msg.contains("401") || msg.contains("403") || msg.contains("Unauthorized")
                });

                let status = if !enabled {
                    "DISABLED".to_string()
                } else if live_count > 0 && min_age.unwrap_or(99_999) < MAX_FRESH_BOOK_AGE_MS {
                    "LIVE_WS".to_string()
                } else if sim_count > 0 && min_age.unwrap_or(99_999) < MAX_FRESH_BOOK_AGE_MS {
                    "FALLBACK_SIM".to_string()
                } else if is_auth_err {
                    "AUTH_REQUIRED".to_string()
                } else if live_count > 0 {
                    "STALE_FEED".to_string()
                } else if disconnect_count > 0 {
                    "DISCONNECTED".to_string()
                } else {
                    "CONNECTING".to_string()
                };

                VenueHealthSnapshot {
                    exchange: ex,
                    enabled,
                    status,
                    live_pairs_count: live_count,
                    simulated_pairs_count: sim_count,
                    total_messages,
                    last_message_age_ms: min_age,
                    funding_pairs_count: funding_count,
                    stale_pairs_count: stale_count,
                    disconnect_count,
                    last_error,
                }
            })
            .collect()
    }

    pub fn all_books(&self) -> Vec<OrderBookSnapshot> {
        let mut out = Vec::new();
        for ex in ExchangeId::ALL {
            self.for_each_venue_book(ex, |_rev, book| {
                out.push((**book).clone());
            });
        }
        out.sort_by(|a, b| {
            a.symbol
                .cmp(&b.symbol)
                .then_with(|| a.exchange.cmp(&b.exchange))
                .then_with(|| (a.instrument as u8).cmp(&(b.instrument as u8)))
        });
        out
    }

    pub fn all_funding(&self) -> Vec<FundingRateTick> {
        let mut out: Vec<FundingRateTick> = self
            .funding
            .iter()
            .map(|entry| (**entry.value()).clone())
            .collect();
        out.sort_by(|a, b| {
            a.symbol
                .cmp(&b.symbol)
                .then_with(|| a.exchange.cmp(&b.exchange))
        });
        out
    }

    /// 返回当前缓存的订单簿条目数。
    pub fn books_len(&self) -> usize {
        let mut count = self.overflow_books.len();
        let sym_count = self.interner.len();
        for ex in ExchangeId::ALL {
            for inst in [InstrumentType::Spot, InstrumentType::Perp] {
                let base = venue_instrument_slot_index(ex, inst) * MAX_HOT_INTERNED_SYMBOLS;
                for s in 0..sym_count {
                    if self.hot_slots[base + s].book.load().is_some() {
                        count += 1;
                    }
                }
            }
        }
        count
    }

    /// `O(1)` 返回当前缓存的资金费率条目数（避免仅查询条数时克隆排序全表）。
    pub fn funding_len(&self) -> usize {
        self.funding.len()
    }

    /// 仅按目标交易所定向抽取并截断前 N 档盘口快照，避免上报镜像时全量克隆其余交易所的数百个深度账本。
    pub fn books_for_exchange(
        &self,
        exchange: ExchangeId,
        max_depth: usize,
    ) -> Vec<OrderBookSnapshot> {
        self.books_for_exchange_since(exchange, max_depth, 0).0
    }

    /// 按单调写入游标 `since_rev` 增量抽取目标交易所自上次同步以来发生变化的盘口快照及最新游标。
    pub fn books_for_exchange_since(
        &self,
        exchange: ExchangeId,
        max_depth: usize,
        since_rev: u64,
    ) -> (Vec<OrderBookSnapshot>, u64) {
        let mut max_seen = since_rev;
        let mut deltas = Vec::new();
        self.for_each_venue_book(exchange, |rev, book| {
            if rev <= since_rev {
                return;
            }
            let mut snap = (**book).clone();
            snap.bids.truncate(max_depth);
            snap.asks.truncate(max_depth);
            deltas.push(snap);
            max_seen = max_seen.max(rev);
        });
        (deltas, max_seen)
    }

    /// 仅按目标交易所定向抽取资金费率快照，避免无关交易所对象的堆克隆开销。
    pub fn funding_for_exchange(&self, exchange: ExchangeId) -> Vec<FundingRateTick> {
        self.funding_for_exchange_since(exchange, 0).0
    }

    /// 按单调写入游标 `since_rev` 增量抽取目标交易所自上次同步以来发生变化的资金费率及最新游标。
    pub fn funding_for_exchange_since(
        &self,
        exchange: ExchangeId,
        since_rev: u64,
    ) -> (Vec<FundingRateTick>, u64) {
        let mut max_seen = since_rev;
        let mut deltas = Vec::new();
        for rev_entry in self.funding_revisions.iter() {
            let key = rev_entry.key();
            let rev = *rev_entry.value();
            if key.0 != exchange || rev <= since_rev {
                continue;
            }
            if let Some(f_entry) = self.funding.get(key) {
                deltas.push((**f_entry.value()).clone());
                max_seen = max_seen.max(rev);
            }
        }
        (deltas, max_seen)
    }

    pub fn total_updates(&self) -> u64 {
        self.total_updates.load(Ordering::Relaxed)
    }
}
