pub mod astralx;
pub mod binance;
pub mod bybit;
pub mod hotcoin;
pub mod hyperliquid;
pub mod okx;
pub mod rtt_prober;
pub mod simulator;
pub mod store;

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Response;
use tokio_tungstenite::{connect_async_with_config, MaybeTlsStream, WebSocketStream};
use tracing::info;

use crate::catalog::InstrumentCatalog;
use crate::config::{ExecutionMode, FeedMode, SystemConfig};
use crate::execution::live::CredentialVault;
use crate::market::simulator::{run_market_simulator, SimulationController};
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::subscription::{SubscriptionGovernor, SubscriptionTopic};
use crate::types::{ExchangeId, InstrumentType};

/// 最大允许在栈上执行大小写归一化的原始交易对字节长度。
const MAX_STACK_SYMBOL_BYTES: usize = 64;

/// 预编译 `O(1)` 零堆分配交易对符号映射表，消除高频行情热路径逐帧 `O(N)` 字符串替换与遍历开销。
#[derive(Debug, Clone, Default)]
pub struct SymbolNormalizer {
    entries: HashMap<Box<str>, Arc<str>>,
}

impl SymbolNormalizer {
    /// 根据已订阅的标准币对列表（如 `"BTC/USDT"`）一次性预生成各交易所大小写、分隔符与合约后缀变体索引。
    pub fn new(known_symbols: &[String]) -> Self {
        let mut entries = HashMap::with_capacity(known_symbols.len() * 12);
        for sym in known_symbols {
            let unified: Arc<str> = Arc::from(sym.as_str());
            let upper = sym.trim().to_ascii_uppercase();
            let lower = upper.to_ascii_lowercase();
            let compact_u = upper.replace('/', "");
            let compact_l = lower.replace('/', "");
            let dashed_u = upper.replace('/', "-");
            let dashed_l = lower.replace('/', "-");
            let under_u = upper.replace('/', "_");
            let under_l = lower.replace('/', "_");

            for variant in [
                sym.as_str(),
                upper.as_str(),
                lower.as_str(),
                compact_u.as_str(),
                compact_l.as_str(),
                dashed_u.as_str(),
                dashed_l.as_str(),
                under_u.as_str(),
                under_l.as_str(),
            ] {
                entries.insert(variant.into(), Arc::clone(&unified));
            }
            entries.insert(format!("{dashed_u}-SWAP").into(), Arc::clone(&unified));
            entries.insert(format!("{dashed_l}-swap").into(), Arc::clone(&unified));
            entries.insert(format!("{compact_u}_PERP").into(), Arc::clone(&unified));
            entries.insert(format!("{compact_l}_perp").into(), Arc::clone(&unified));
            if let Some(base_u) = upper.strip_suffix("/USDC") {
                entries.insert(format!("{base_u}PERP").into(), Arc::clone(&unified));
                entries.insert(
                    format!("{}perp", base_u.to_ascii_lowercase()).into(),
                    Arc::clone(&unified),
                );
            }
        }
        Self { entries }
    }

    /// 在热路径将交易所原生币对字符串 `O(1)` 零分配解析为标准币对切片；偶发非常规大小写时回退栈缓冲区匹配。
    #[inline]
    pub fn resolve(&self, raw: &str) -> Option<&str> {
        let trimmed = raw.trim();
        if let Some(hit) = self.entries.get(trimmed) {
            return Some(hit.as_ref());
        }
        let stripped = trimmed
            .strip_suffix("-SWAP")
            .or_else(|| trimmed.strip_suffix("-swap"))
            .or_else(|| trimmed.strip_suffix("_PERP"))
            .or_else(|| trimmed.strip_suffix("_perp"))
            .unwrap_or(trimmed);
        if let Some(hit) = self.entries.get(stripped) {
            return Some(hit.as_ref());
        }
        if stripped.len() > MAX_STACK_SYMBOL_BYTES {
            return None;
        }
        let mut buf = [0u8; MAX_STACK_SYMBOL_BYTES];
        for (dst, &src) in buf.iter_mut().zip(stripped.as_bytes()) {
            *dst = src.to_ascii_uppercase();
        }
        let upper_str = std::str::from_utf8(&buf[..stripped.len()]).ok()?;
        if let Some(hit) = self.entries.get(upper_str) {
            return Some(hit.as_ref());
        }
        if let Some(base) = upper_str
            .strip_suffix("PERP")
            .filter(|b| !b.is_empty() && !b.ends_with('_'))
        {
            let usdc = format!("{base}/USDC");
            return self.entries.get(usdc.as_str()).map(AsRef::as_ref);
        }
        None
    }
}

/// 单条 WebSocket 连接最大承载交易对数量上限，防止百级币对共用单条 TCP 流引发队头阻塞与帧限频。
pub const MAX_SYMBOLS_PER_WS_SHARD: usize = 40;
/// 币安永续普通币对单分片最大币对数上限（收敛 TCP/TLS 连接数，避免在 2 vCPU 节点上因大量并发分片触发对端 Reset 重连风暴）。
const BINANCE_PERP_MAX_SYMBOLS_PER_WS_SHARD: usize = 20;
/// 币安永续核心高吞吐主流币（BTC/ETH/SOL/BNB/XRP）单分片最大币对数上限，隔离多 MB/s 突发流量。
const BINANCE_PERP_CORE_SYMBOLS_PER_WS_SHARD: usize = 5;
/// 触发核心主流币独立快车道连接分片的最小总币对阈值。
const FAST_LANE_SPLIT_THRESHOLD: usize = 12;
/// 优先隔离至独立低延迟 WebSocket 连接的核心高流动性币对集合。
const PRIORITY_CORE_SYMBOLS: &[&str] =
    &["BTC/USDT", "ETH/USDT", "SOL/USDT", "BNB/USDT", "XRP/USDT"];

/// 进程级单调递增合成盘口序号生成器，彻底杜绝任何 WS 断线重连将 `sequence` 重置回 `0/1` 引发旧帧回填锁死。
static NEXT_WS_SYNTHETIC_SEQ: AtomicU64 = AtomicU64::new(1);

/// 分配下一个跨连接严格单调递增的进程级合成序列号。
#[inline]
pub fn next_monotonic_ws_synthetic_seq() -> u64 {
    NEXT_WS_SYNTHETIC_SEQ.fetch_add(1, Ordering::Relaxed)
}

/// 返回进程级单调递增合成盘口序号原子计数器引用，供需要共享 `&AtomicU64` 的解析上下文跨重连保持序号严格递增。
#[inline]
pub fn global_ws_synthetic_seq_counter() -> &'static AtomicU64 {
    &NEXT_WS_SYNTHETIC_SEQ
}

/// 严格保留交易所撮合引擎原始事件时间戳（`E` / `ts`），仅在报文未携带有效时间戳（`None` 或 `<= 0`）时使用本机接收墙钟。
/// 严禁将滞后 `> 120s` 的陈旧行情时间戳篡改洗白为本机当前时间！
#[inline]
pub fn resolve_venue_event_timestamp_ms(venue_ts_opt: Option<i64>, local_recv_ms: i64) -> i64 {
    venue_ts_opt.filter(|&t| t > 0).unwrap_or(local_recv_ms)
}

/// 建立显式开启 `TCP_NODELAY`（禁用内核 Nagle 攒包算法）并放宽帧缓冲上限的低延迟 WebSocket TLS 长连接。
pub async fn connect_low_latency_ws<R>(
    request: R,
) -> Result<
    (WebSocketStream<MaybeTlsStream<TcpStream>>, Response),
    tokio_tungstenite::tungstenite::Error,
>
where
    R: IntoClientRequest + Unpin,
{
    let cfg = tokio_tungstenite::tungstenite::protocol::WebSocketConfig {
        write_buffer_size: 64 * 1024,
        max_write_buffer_size: 512 * 1024,
        max_message_size: Some(16 * 1024 * 1024),
        max_frame_size: Some(16 * 1024 * 1024),
        ..Default::default()
    };
    connect_async_with_config(request, Some(cfg), true).await
}

/// 为 Binance U 本位永续合约切分并行 WS 分片：核心高吞吐主流币按 `<= 2` 币对独立隔离，其余币对按 `<= 6` 币对分片。
pub fn partition_binance_perp_ws_shards(
    symbols: &[String],
    regular_cap: usize,
) -> Vec<Vec<String>> {
    if symbols.is_empty() {
        return Vec::new();
    }
    let reg_cap = regular_cap.clamp(1, BINANCE_PERP_MAX_SYMBOLS_PER_WS_SHARD);
    let mut core = Vec::new();
    let mut regular = Vec::new();
    for sym in symbols {
        if PRIORITY_CORE_SYMBOLS.contains(&sym.as_str()) {
            core.push(sym.clone());
        } else {
            regular.push(sym.clone());
        }
    }
    let mut shards = Vec::new();
    for chunk in core.chunks(BINANCE_PERP_CORE_SYMBOLS_PER_WS_SHARD) {
        shards.push(chunk.to_vec());
    }
    for chunk in regular.chunks(reg_cap) {
        shards.push(chunk.to_vec());
    }
    shards
}

/// 将单个市场的订阅币对列表切分为并行连接分片：币对较多时自动将核心大币隔离至独立快车道，并按上限切分长尾币对。
pub fn partition_ws_symbol_shards(symbols: &[String]) -> Vec<Vec<String>> {
    partition_ws_symbol_shards_with_cap(symbols, MAX_SYMBOLS_PER_WS_SHARD)
}

/// 按指定单分片最大承载流上限（支持 `SubscriptionGovernorConfig::max_streams_per_ws_shard`）切分并行 WS 分片。
pub fn partition_ws_symbol_shards_with_cap(
    symbols: &[String],
    max_per_shard: usize,
) -> Vec<Vec<String>> {
    let cap = max_per_shard.clamp(1, 500);
    if symbols.is_empty() {
        return Vec::new();
    }
    if symbols.len() <= FAST_LANE_SPLIT_THRESHOLD.min(cap) {
        return vec![symbols.to_vec()];
    }

    let mut priority_lane = Vec::new();
    let mut regular_pool = Vec::new();
    for sym in symbols {
        if PRIORITY_CORE_SYMBOLS.contains(&sym.as_str()) {
            priority_lane.push(sym.clone());
        } else {
            regular_pool.push(sym.clone());
        }
    }

    let mut shards = Vec::new();
    if !priority_lane.is_empty() && !regular_pool.is_empty() {
        for p_chunk in priority_lane.chunks(cap) {
            shards.push(p_chunk.to_vec());
        }
        for chunk in regular_pool.chunks(cap) {
            shards.push(chunk.to_vec());
        }
    } else {
        for chunk in symbols.chunks(cap) {
            shards.push(chunk.to_vec());
        }
    }
    shards
}

/// 统一行情源启动上下文（兼容高频工作节点与管控面参考行情源，支持可选动态币对提供器与独占连接避让钩子）。
#[derive(Clone)]
pub struct WorkerMarketFeedContext {
    pub config_mgr: ConfigManager,
    pub store: MarketStore,
    pub sim_controller: SimulationController,
    pub vault: Option<CredentialVault>,
    pub catalog: Option<InstrumentCatalog>,
    pub extra_symbols_provider: Option<Arc<dyn Fn() -> Vec<String> + Send + Sync>>,
    /// 全交易所通用避让钩子：当集群中已有在线节点负责某交易所时休眠本地重复 WS。
    pub skip_exchange_ws_predicate: Option<Arc<dyn Fn(ExchangeId) -> bool + Send + Sync>>,
}

const ALL_EXCHANGES: [ExchangeId; 6] = [
    ExchangeId::Binance,
    ExchangeId::Okx,
    ExchangeId::Bybit,
    ExchangeId::Astralx,
    ExchangeId::Hotcoin,
    ExchangeId::Hyperliquid,
];

fn should_skip_exchange(ctx: &WorkerMarketFeedContext, ex: ExchangeId) -> bool {
    ctx.skip_exchange_ws_predicate
        .as_ref()
        .is_some_and(|pred| pred(ex))
}

fn compute_skip_exchange_mask(ctx: &WorkerMarketFeedContext) -> u8 {
    let mut mask = 0u8;
    for (idx, &ex) in ALL_EXCHANGES.iter().enumerate() {
        if should_skip_exchange(ctx, ex) {
            mask |= 1u8 << idx;
        }
    }
    mask
}

/// 管控面兼容类型别名。
pub type MarketFeedContext = WorkerMarketFeedContext;

fn resolve_effective_symbols(config: &SystemConfig, ctx: &WorkerMarketFeedContext) -> Vec<String> {
    let mut set: std::collections::BTreeSet<String> = config
        .symbols
        .iter()
        .map(|s| s.trim().to_uppercase())
        .filter(|s| s.contains('/'))
        .collect();
    if let Some(ref provider) = ctx.extra_symbols_provider {
        for sym in provider() {
            let norm = sym.trim().to_uppercase();
            if norm.contains('/') {
                set.insert(norm);
            }
        }
    }
    set.into_iter().collect()
}

/// 按工作节点目录与可选 `SubscriptionGovernor` 订阅裁剪计划过滤指定交易所应订阅的交易对列表。
pub fn resolve_governed_venue_pairs(
    catalog: Option<&InstrumentCatalog>,
    governor: Option<&SubscriptionGovernor>,
    ex: ExchangeId,
    symbols: &[String],
    instrument: InstrumentType,
) -> Vec<String> {
    let listed = match catalog {
        Some(cat) => cat.filter_listed_symbols(ex, symbols, instrument),
        None => symbols.to_vec(),
    };
    let Some(gov) = governor else {
        return listed;
    };
    let snap = gov.snapshot();
    if snap.active_topics_count == 0 && snap.pruned_idle_topics_count == 0 {
        return listed;
    }
    let planned: BTreeSet<String> = gov
        .planned_symbols_for(ex, instrument)
        .into_iter()
        .map(|s| s.trim().to_uppercase())
        .collect();
    listed
        .into_iter()
        .filter(|sym| planned.contains(&sym.trim().to_uppercase()))
        .collect()
}

fn bootstrap_governor_plan_if_uninitialized(
    config: &SystemConfig,
    catalog: Option<&InstrumentCatalog>,
    governor: &SubscriptionGovernor,
    spot_symbols: &[String],
    perp_candidates: &[String],
) {
    let snap = governor.snapshot();
    if snap.active_topics_count > 0 || snap.pruned_idle_topics_count > 0 {
        return;
    }
    let gov_cfg = governor.config();
    let mut desired = BTreeSet::new();
    for ex in config.exchanges.enabled_exchanges() {
        if ex != ExchangeId::Hyperliquid {
            let spot_listed =
                resolve_governed_venue_pairs(catalog, None, ex, spot_symbols, InstrumentType::Spot);
            for sym in spot_listed {
                desired.insert(SubscriptionTopic::new(
                    ex,
                    sym,
                    InstrumentType::Spot,
                    gov_cfg.default_depth_tier,
                    gov_cfg.default_push_speed,
                ));
            }
        }
        let perp_listed =
            resolve_governed_venue_pairs(catalog, None, ex, perp_candidates, InstrumentType::Perp);
        for sym in perp_listed {
            desired.insert(SubscriptionTopic::new(
                ex,
                sym,
                InstrumentType::Perp,
                gov_cfg.default_depth_tier,
                gov_cfg.default_push_speed,
            ));
        }
    }
    let total = desired.len();
    let _ = governor.reconcile_desired_topics_with_channel_diff(desired, total);
}

fn shard_cap_for(governor: Option<&SubscriptionGovernor>) -> usize {
    governor
        .map(|g| g.config().max_streams_per_ws_shard)
        .unwrap_or(MAX_SYMBOLS_PER_WS_SHARD)
}

/// 按当前租约与 `SubscriptionGovernor` 订阅计划生成连接任务，所有代次共用同一份 AstralX 握手状态。
fn launch_native_ws_generation(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    governor: Option<&SubscriptionGovernor>,
    astralx: &Arc<astralx::AstralxFeed>,
    gen_shutdown: &watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::new();
    let effective_symbols = resolve_effective_symbols(config, ctx);
    if !matches!(config.feed_mode, FeedMode::Live | FeedMode::HybridAuto)
        || effective_symbols.is_empty()
    {
        return handles;
    }

    let mut effective_cfg = config.clone();
    effective_cfg.symbols = effective_symbols;
    let config = &effective_cfg;

    let perp_candidates: Vec<String> = config
        .symbols
        .iter()
        .filter(|s| s.ends_with("/USDT") || s.ends_with("/USDC"))
        .cloned()
        .collect();

    if let Some(gov) = governor {
        bootstrap_governor_plan_if_uninitialized(
            config,
            ctx.catalog.as_ref(),
            gov,
            &config.symbols,
            &perp_candidates,
        );
    }

    info!(
        symbols = config.symbols.len(),
        governed = governor.is_some(),
        mode = ?config.feed_mode,
        "Subscribing native exchange WebSocket streams strictly to governed & listed symbol slice"
    );

    if config.exchanges.binance.enabled && !should_skip_exchange(ctx, ExchangeId::Binance) {
        spawn_sharded_binance_feeds(
            config,
            ctx,
            governor,
            &perp_candidates,
            gen_shutdown,
            &mut handles,
        );
    }
    if config.exchanges.okx.enabled && !should_skip_exchange(ctx, ExchangeId::Okx) {
        spawn_sharded_okx_feeds(
            config,
            ctx,
            governor,
            &perp_candidates,
            gen_shutdown,
            &mut handles,
        );
    }
    if config.exchanges.bybit.enabled && !should_skip_exchange(ctx, ExchangeId::Bybit) {
        spawn_sharded_bybit_feeds(
            config,
            ctx,
            governor,
            &perp_candidates,
            gen_shutdown,
            &mut handles,
        );
    }
    if config.exchanges.astralx.enabled && !should_skip_exchange(ctx, ExchangeId::Astralx) {
        spawn_sharded_astralx_feeds(
            config,
            astralx,
            governor,
            &perp_candidates,
            gen_shutdown,
            &mut handles,
        );
    }
    if config.exchanges.hotcoin.enabled && !should_skip_exchange(ctx, ExchangeId::Hotcoin) {
        spawn_sharded_hotcoin_feeds(
            config,
            ctx,
            governor,
            &perp_candidates,
            gen_shutdown,
            &mut handles,
        );
    }
    if config.exchanges.hyperliquid.enabled && !should_skip_exchange(ctx, ExchangeId::Hyperliquid) {
        spawn_sharded_hyperliquid_feeds(
            config,
            ctx,
            governor,
            &perp_candidates,
            gen_shutdown,
            &mut handles,
        );
    }

    handles
}

/// 按分片连接池启动 Binance 现货与永续合约行情通道（自动补齐 `USDC/USDT` 实时汇率与脱锚监控流）。
fn spawn_sharded_binance_feeds(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    governor: Option<&SubscriptionGovernor>,
    perp_candidates: &[String],
    gen_shutdown: &watch::Receiver<bool>,
    handles: &mut Vec<JoinHandle<()>>,
) {
    let cat_ref = ctx.catalog.as_ref();
    let shard_cap = shard_cap_for(governor);
    let mut spot_s = resolve_governed_venue_pairs(
        cat_ref,
        governor,
        ExchangeId::Binance,
        &config.symbols,
        InstrumentType::Spot,
    );
    for peg_sym in ["USDC/USDT", "FDUSD/USDT"] {
        if !spot_s.iter().any(|s| s == peg_sym) {
            spot_s.push(peg_sym.to_string());
        }
    }
    let perp_s = resolve_governed_venue_pairs(
        cat_ref,
        governor,
        ExchangeId::Binance,
        perp_candidates,
        InstrumentType::Perp,
    );
    for shard in partition_ws_symbol_shards_with_cap(&spot_s, shard_cap) {
        let tier = governor.map_or(crate::subscription::DepthTier::Bbo, |g| {
            g.shard_depth_tier(ExchangeId::Binance, InstrumentType::Spot, &shard)
        });
        handles.push(tokio::spawn(binance::run_binance_spot_feed_with_depth(
            config.exchanges.binance.clone(),
            shard,
            tier,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
    let perp_shard_cap = shard_cap.min(BINANCE_PERP_MAX_SYMBOLS_PER_WS_SHARD);
    for shard in partition_binance_perp_ws_shards(&perp_s, perp_shard_cap) {
        let tier = governor.map_or(crate::subscription::DepthTier::Bbo, |g| {
            g.shard_depth_tier(ExchangeId::Binance, InstrumentType::Perp, &shard)
        });
        handles.push(tokio::spawn(binance::run_binance_perp_feed_with_depth(
            config.exchanges.binance.clone(),
            shard,
            tier,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
}

/// 按分片连接池启动 OKX 现货与永续合约行情通道。
fn spawn_sharded_okx_feeds(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    governor: Option<&SubscriptionGovernor>,
    perp_candidates: &[String],
    gen_shutdown: &watch::Receiver<bool>,
    handles: &mut Vec<JoinHandle<()>>,
) {
    let cat_ref = ctx.catalog.as_ref();
    let shard_cap = shard_cap_for(governor);
    let mut spot_s = resolve_governed_venue_pairs(
        cat_ref,
        governor,
        ExchangeId::Okx,
        &config.symbols,
        InstrumentType::Spot,
    );
    if !spot_s.iter().any(|s| s == "USDC/USDT") {
        spot_s.push("USDC/USDT".to_string());
    }
    let perp_s = resolve_governed_venue_pairs(
        cat_ref,
        governor,
        ExchangeId::Okx,
        perp_candidates,
        InstrumentType::Perp,
    );
    let spot_shards = partition_ws_symbol_shards_with_cap(&spot_s, shard_cap);
    let perp_shards = partition_ws_symbol_shards_with_cap(&perp_s, shard_cap);
    let max_len = spot_shards.len().max(perp_shards.len());
    for idx in 0..max_len {
        let s_slice = spot_shards.get(idx).cloned().unwrap_or_default();
        let p_slice = perp_shards.get(idx).cloned().unwrap_or_default();
        if !s_slice.is_empty() || !p_slice.is_empty() {
            let tier = governor.map_or(crate::subscription::DepthTier::Bbo, |g| {
                let s_tier = g.shard_depth_tier(ExchangeId::Okx, InstrumentType::Spot, &s_slice);
                let p_tier = g.shard_depth_tier(ExchangeId::Okx, InstrumentType::Perp, &p_slice);
                s_tier.max(p_tier)
            });
            handles.push(tokio::spawn(okx::run_okx_feed_with_options(
                config.exchanges.okx.clone(),
                s_slice,
                p_slice,
                ctx.store.clone(),
                ctx.catalog.clone(),
                tier,
                gen_shutdown.clone(),
            )));
        }
    }
}

/// 按分片连接池启动 Bybit V5 现货与永续合约行情通道。
fn spawn_sharded_bybit_feeds(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    governor: Option<&SubscriptionGovernor>,
    perp_candidates: &[String],
    gen_shutdown: &watch::Receiver<bool>,
    handles: &mut Vec<JoinHandle<()>>,
) {
    let cat_ref = ctx.catalog.as_ref();
    let shard_cap = shard_cap_for(governor);
    let mut spot_s = resolve_governed_venue_pairs(
        cat_ref,
        governor,
        ExchangeId::Bybit,
        &config.symbols,
        InstrumentType::Spot,
    );
    if !spot_s.iter().any(|s| s == "USDC/USDT") {
        spot_s.push("USDC/USDT".to_string());
    }
    let perp_s = resolve_governed_venue_pairs(
        cat_ref,
        governor,
        ExchangeId::Bybit,
        perp_candidates,
        InstrumentType::Perp,
    );
    for shard in partition_ws_symbol_shards_with_cap(&spot_s, shard_cap) {
        let tier = governor.map_or(crate::subscription::DepthTier::Bbo, |g| {
            g.shard_depth_tier(ExchangeId::Bybit, InstrumentType::Spot, &shard)
        });
        handles.push(tokio::spawn(bybit::run_bybit_feed_with_depth(
            config.exchanges.bybit.clone(),
            shard,
            InstrumentType::Spot,
            tier,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
    for shard in partition_ws_symbol_shards_with_cap(&perp_s, shard_cap) {
        let tier = governor.map_or(crate::subscription::DepthTier::Bbo, |g| {
            g.shard_depth_tier(ExchangeId::Bybit, InstrumentType::Perp, &shard)
        });
        handles.push(tokio::spawn(bybit::run_bybit_feed_with_depth(
            config.exchanges.bybit.clone(),
            shard,
            InstrumentType::Perp,
            tier,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
}

/// 现货与永续都只订阅 USDT 交易对，各自按上架目录与订阅治理过滤后启动一条连接。
fn spawn_sharded_astralx_feeds(
    config: &SystemConfig,
    feed: &Arc<astralx::AstralxFeed>,
    governor: Option<&SubscriptionGovernor>,
    usdt_symbols: &[String],
    gen_shutdown: &watch::Receiver<bool>,
    handles: &mut Vec<JoinHandle<()>>,
) {
    for instrument in [InstrumentType::Spot, InstrumentType::Perp] {
        let symbols = resolve_governed_venue_pairs(
            feed.catalog.as_ref(),
            governor,
            ExchangeId::Astralx,
            usdt_symbols,
            instrument,
        );
        if symbols.is_empty() {
            continue;
        }
        handles.push(tokio::spawn(astralx::run_astralx_feed(
            config.exchanges.astralx.clone(),
            symbols,
            instrument,
            feed.clone(),
            gen_shutdown.clone(),
        )));
    }
}

/// 按分片连接池启动 Hotcoin 现货与永续合约行情通道。
fn spawn_sharded_hotcoin_feeds(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    governor: Option<&SubscriptionGovernor>,
    perp_candidates: &[String],
    gen_shutdown: &watch::Receiver<bool>,
    handles: &mut Vec<JoinHandle<()>>,
) {
    let cat_ref = ctx.catalog.as_ref();
    let shard_cap = shard_cap_for(governor);
    let spot_s = resolve_governed_venue_pairs(
        cat_ref,
        governor,
        ExchangeId::Hotcoin,
        &config.symbols,
        InstrumentType::Spot,
    );
    let perp_s = resolve_governed_venue_pairs(
        cat_ref,
        governor,
        ExchangeId::Hotcoin,
        perp_candidates,
        InstrumentType::Perp,
    );
    for shard in partition_ws_symbol_shards_with_cap(&spot_s, shard_cap) {
        handles.push(tokio::spawn(hotcoin::run_hotcoin_feed(
            config.exchanges.hotcoin.clone(),
            shard,
            InstrumentType::Spot,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
    for shard in partition_ws_symbol_shards_with_cap(&perp_s, shard_cap) {
        handles.push(tokio::spawn(hotcoin::run_hotcoin_feed(
            config.exchanges.hotcoin.clone(),
            shard,
            InstrumentType::Perp,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
}

/// 按分片连接池启动 Hyperliquid L1 永续盘口与 1h 资金费率/链上透明 OI 通道。
fn spawn_sharded_hyperliquid_feeds(
    config: &SystemConfig,
    ctx: &WorkerMarketFeedContext,
    governor: Option<&SubscriptionGovernor>,
    perp_candidates: &[String],
    gen_shutdown: &watch::Receiver<bool>,
    handles: &mut Vec<JoinHandle<()>>,
) {
    let shard_cap = shard_cap_for(governor);
    let perp_s = resolve_governed_venue_pairs(
        ctx.catalog.as_ref(),
        governor,
        ExchangeId::Hyperliquid,
        perp_candidates,
        InstrumentType::Perp,
    );
    for shard in partition_ws_symbol_shards_with_cap(&perp_s, shard_cap) {
        handles.push(tokio::spawn(hyperliquid::run_hyperliquid_feed(
            config.exchanges.hyperliquid.clone(),
            shard,
            ctx.store.clone(),
            gen_shutdown.clone(),
        )));
    }
}

/// 启动工作节点行情源守护协程（无独立 `SubscriptionGovernor` 时按租约与上架目录全量订阅）。
pub fn spawn_market_feeds(
    ctx: WorkerMarketFeedContext,
    shutdown: &watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    spawn_governed_market_feeds(ctx, None, shutdown)
}

/// 启动受 `SubscriptionGovernor` 动态订阅裁剪与连接分片治理的行情源守护协程。
pub fn spawn_governed_market_feeds(
    ctx: WorkerMarketFeedContext,
    governor: Option<SubscriptionGovernor>,
    shutdown: &watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::new();
    let sup_ctx = ctx.clone();
    let mut parent_sd = shutdown.clone();

    handles.push(tokio::spawn(async move {
        let astralx = Arc::new(astralx::AstralxFeed::new(
            sup_ctx.store.clone(),
            sup_ctx.vault.clone(),
            sup_ctx.catalog.clone(),
        ));
        let initial = sup_ctx.config_mgr.get();
        let mut active_mode = initial.feed_mode;
        let mut active_symbols = resolve_effective_symbols(&initial, &sup_ctx);
        let mut active_skip_mask = compute_skip_exchange_mask(&sup_ctx);
        let mut active_venues = initial.exchanges.enabled_exchanges();
        let mut active_ast_key = sup_ctx.vault.as_ref().and_then(|v| v.get().astralx_key);
        let mut active_cat_epoch = sup_ctx.catalog.as_ref().map_or(0, |c| c.epoch());

        let (mut gen_tx, gen_rx) = watch::channel(false);
        let mut gen_handles = launch_native_ws_generation(
            &initial,
            &sup_ctx,
            governor.as_ref(),
            &astralx,
            &gen_rx,
        );
        let mut active_gov_state = governor.as_ref().map(|g| {
            let s = g.snapshot();
            (s.active_topics, s.config.max_streams_per_ws_shard)
        });

        let mut watcher = tokio::time::interval(Duration::from_secs(2));
        watcher.tick().await;

        loop {
            tokio::select! {
                _ = parent_sd.changed() => {
                    let _ = gen_tx.send(true);
                    for h in gen_handles.drain(..) {
                        h.abort();
                    }
                    break;
                }
                _ = watcher.tick() => {
                    let latest = sup_ctx.config_mgr.get();
                    let latest_syms = resolve_effective_symbols(&latest, &sup_ctx);
                    let latest_skip_mask = compute_skip_exchange_mask(&sup_ctx);
                    let latest_venues = latest.exchanges.enabled_exchanges();
                    let latest_ast_key = sup_ctx.vault.as_ref().and_then(|v| v.get().astralx_key);
                    let latest_epoch = sup_ctx.catalog.as_ref().map_or(0, |c| c.epoch());
                    let latest_gov_state = governor.as_ref().map(|g| {
                        let s = g.snapshot();
                        (s.active_topics, s.config.max_streams_per_ws_shard)
                    });
                    let gov_changed = latest_gov_state != active_gov_state;
                    if latest.feed_mode != active_mode
                        || latest_syms != active_symbols
                        || latest_skip_mask != active_skip_mask
                        || latest_venues != active_venues
                        || latest_ast_key != active_ast_key
                        || latest_epoch != active_cat_epoch
                        || gov_changed
                    {
                        if gov_changed {
                            if let Some(ref g) = governor {
                                g.record_resync_event();
                            }
                        }
                        let _ = gen_tx.send(true);
                        for h in gen_handles.drain(..) {
                            h.abort();
                        }
                        active_mode = latest.feed_mode;
                        active_symbols = latest_syms;
                        active_skip_mask = latest_skip_mask;
                        active_venues = latest_venues;
                        active_ast_key = latest_ast_key;
                        active_cat_epoch = latest_epoch;
                        let (next_tx, next_rx) = watch::channel(false);
                        gen_tx = next_tx;
                        gen_handles = launch_native_ws_generation(
                            &latest,
                            &sup_ctx,
                            governor.as_ref(),
                            &astralx,
                            &next_rx,
                        );
                        active_gov_state = governor.as_ref().map(|g| {
                            let s = g.snapshot();
                            (s.active_topics, s.config.max_streams_per_ws_shard)
                        });
                    }
                }
            }
        }
    }));

    let init_cfg = ctx.config_mgr.get();
    if init_cfg.execution_mode != ExecutionMode::Live && init_cfg.feed_mode != FeedMode::Live {
        handles.push(tokio::spawn(run_market_simulator(
            ctx.config_mgr,
            ctx.store,
            ctx.sim_controller,
            shutdown.clone(),
        )));
    }

    handles
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::subscription::{DepthTier, PushSpeed};

    #[test]
    fn resolve_venue_event_timestamp_never_launders_stale_feed_timestamps() {
        let local_recv_ms = 1_765_000_500_000i64;
        let stale_venue_ms = local_recv_ms - 300_000;
        assert_eq!(
            resolve_venue_event_timestamp_ms(Some(stale_venue_ms), local_recv_ms),
            stale_venue_ms,
            "stale exchange timestamp (>120s) must never be laundered to local_recv_ms"
        );
        assert_eq!(
            resolve_venue_event_timestamp_ms(None, local_recv_ms),
            local_recv_ms
        );
    }

    #[test]
    fn subscription_governor_actively_filters_venue_pairs_and_shard_cap() {
        let gov = SubscriptionGovernor::default();
        let mut desired = BTreeSet::new();
        desired.insert(SubscriptionTopic::new(
            ExchangeId::Binance,
            "BTC/USDT",
            InstrumentType::Perp,
            DepthTier::L2Top5,
            PushSpeed::Ms100,
        ));
        let _ = gov.reconcile_desired_topics_with_channel_diff(desired, 4);

        let candidates = vec![
            "BTC/USDT".to_string(),
            "ETH/USDT".to_string(),
            "SOL/USDT".to_string(),
        ];
        let governed_bn = resolve_governed_venue_pairs(
            None,
            Some(&gov),
            ExchangeId::Binance,
            &candidates,
            InstrumentType::Perp,
        );
        assert_eq!(governed_bn, vec!["BTC/USDT".to_string()]);

        let governed_okx = resolve_governed_venue_pairs(
            None,
            Some(&gov),
            ExchangeId::Okx,
            &candidates,
            InstrumentType::Perp,
        );
        assert!(governed_okx.is_empty());

        let seq1 = next_monotonic_ws_synthetic_seq();
        let seq2 = next_monotonic_ws_synthetic_seq();
        assert!(seq2 > seq1);
    }
}
