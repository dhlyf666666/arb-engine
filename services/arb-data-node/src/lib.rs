//! 专职数据湖采集节点（`arb-data-node`）核心库：
//! 1. 编译期物理剥离 `arb-oms`、`arb-security` 与 `sqlx`（零交易 API Key、零下单能力、零数据库直连）；
//! 2. 严格依据管控面签发的 `IngestionShardLease` 与本机单调时钟 `Instant`（`lease_ttl_ms`）门控公共行情 WS 连接、盘口录制与特征落盘，租约过期或卸任即刻收敛停采防双写；
//! 3. 统一驱动 `MarketTapeSpooler`（Top-10 盘口 + 辅助流）、`QuantFeatureCollector`（50 列特征湖）、
//!    `QuantAutoTrainer`（全局单源 GBDT 训练）与 `LakeArchiver`（碎文件合并 + OSS V4 + CRC64 验签）。

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use arb_config::ConfigManager;
use arb_lake::{LakeArchiver, MarketTapeSpooler, OssClient, OssConfig, SpoolerConfig};
use arb_state::store::{MarketStore, MarketTapeObserver};
use arb_state::subscription::{DepthTier, SubscriptionGovernor, SubscriptionTopic};
use arb_strategy::quant::feature_store::QuantFeatureCollector;
use arb_strategy::quant::RollingFeatureTracker;
use arb_types::{
    sign_cluster_request_v2, ClusterPrincipalRole, DataNodeHeartbeatRequest, DataNodeSyncResponse,
    DiskWatermarkState, ExchangeId, FundingRateTick, IngestionShardLease, InstrumentType,
    OnchainPerpTelemetry, OrderBookSnapshot, PromotedGbdtModelPushRequest,
};
use arb_venues::catalog::InstrumentCatalog;

const HEARTBEAT_INTERVAL_SECS: u64 = 4;
const LEASE_CONVERGENCE_WATCH_MS: u64 = 1_000;
const ARCHIVE_CYCLE_INTERVAL_SECS: u64 = 30;
const FEATURE_SAMPLE_INTERVAL_SECS: u64 = 5;
const REFERENCE_MIRROR_BOOK_DEPTH: usize = 5;
const HTTP_CONNECT_TIMEOUT_SECS: u64 = 5;
const HTTP_REQUEST_TIMEOUT_SECS: u64 = 10;
const MAX_BOUNDED_INGESTION_LEASE_TTL_MS: u64 = 120_000;

/// 构建带强制建连与请求总超时保护的 `reqwest::Client`（严禁无超时裸客户端）。
pub fn build_bounded_http_client(request_timeout: Duration) -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(HTTP_CONNECT_TIMEOUT_SECS))
        .timeout(request_timeout)
        .build()?)
}

/// `arb-data-node` 启动运行配置。
#[derive(Debug, Clone)]
pub struct DataNodeConfig {
    pub node_id: String,
    pub region: String,
    pub zone: String,
    pub control_url: String,
    pub cluster_secret: String,
    pub spool_dir: std::path::PathBuf,
    pub bbo_min_interval_ms: i64,
    /// 本机是否具备 AstralX 公共行情鉴权密钥（无密钥时即使租约覆盖 AstralX 亦保持关闭防无效重连）。
    pub has_astralx_key: bool,
}

#[derive(Debug, Clone)]
struct ActiveMonotonicLease {
    lease: IngestionShardLease,
    deadline_instant: Instant,
}

struct IngestionLeaseTrackerState {
    min_required_epoch: u64,
    current: Option<ActiveMonotonicLease>,
}

/// 基于本机单调时钟 `Instant` 与单调代次 `lease_epoch` 的主采分片租约守卫。
///
/// 彻底免疫跨国宿主机 NTP 墙钟跳变，并在租约缺失、代次回退或单调 `lease_ttl_ms` 超时后立即闭合阻断一切采集。
#[derive(Clone)]
pub struct MonotonicIngestionLeaseGuard {
    expected_node_id: String,
    state: Arc<Mutex<IngestionLeaseTrackerState>>,
}

impl MonotonicIngestionLeaseGuard {
    /// 创建初始处于无租约停采闭合态（`current = None`）的租约守卫。
    pub fn new(expected_node_id: impl Into<String>) -> Self {
        Self {
            expected_node_id: expected_node_id.into(),
            state: Arc::new(Mutex::new(IngestionLeaseTrackerState {
                min_required_epoch: 1,
                current: None,
            })),
        }
    }

    /// 按本机当前单调时钟应用控制面下发的 `IngestionShardLease`（`None` 或校验不通过时立即卸任停采）。
    ///
    /// 返回更新后当前处于活跃授权态的交易所有序集合。
    pub fn apply_assigned_lease(
        &self,
        assigned: Option<IngestionShardLease>,
    ) -> BTreeSet<ExchangeId> {
        self.apply_assigned_lease_at(assigned, Instant::now())
    }

    /// 按显式传入的单调时间点更新采集租约（供毫秒级确定性单测注入）。
    pub fn apply_assigned_lease_at(
        &self,
        assigned: Option<IngestionShardLease>,
        now_instant: Instant,
    ) -> BTreeSet<ExchangeId> {
        let mut guard = self.state.lock();
        let Some(lease) = assigned else {
            guard.current = None;
            return BTreeSet::new();
        };
        if lease.node_id != self.expected_node_id
            || lease.lease_epoch == 0
            || lease.lease_epoch < guard.min_required_epoch
            || lease.lease_ttl_ms == 0
            || lease.assigned_exchanges.is_empty()
        {
            if lease.lease_epoch >= guard.min_required_epoch
                && lease.node_id == self.expected_node_id
            {
                // 合法代次的空交易所列表或零 TTL 视为显式卸任
                guard.min_required_epoch = lease.lease_epoch;
                guard.current = None;
            }
            return Self::active_exchanges_locked(&mut guard, now_instant);
        }

        let bounded_ttl_ms = lease.lease_ttl_ms.min(MAX_BOUNDED_INGESTION_LEASE_TTL_MS);
        guard.min_required_epoch = lease.lease_epoch;
        guard.current = Some(ActiveMonotonicLease {
            lease,
            deadline_instant: now_instant + Duration::from_millis(bounded_ttl_ms),
        });
        Self::active_exchanges_locked(&mut guard, now_instant)
    }

    /// 判定在当前本机单调时刻是否拥有指定交易所的主采与录制权限。
    pub fn allows_exchange_now(&self, exchange: ExchangeId) -> bool {
        self.allows_exchange_at(exchange, Instant::now())
    }

    /// 判定在显式单调时间点 `now_instant` 是否拥有指定交易所的主采权限；若已超时则单向清除活跃租约。
    pub fn allows_exchange_at(&self, exchange: ExchangeId, now_instant: Instant) -> bool {
        let mut guard = self.state.lock();
        Self::active_exchanges_locked(&mut guard, now_instant).contains(&exchange)
    }

    /// 返回当前本机单调时刻下全部处于有效主采期内的交易所集合；若租约已过期则自动清空返回空集。
    pub fn active_exchanges_now(&self) -> BTreeSet<ExchangeId> {
        self.active_exchanges_at(Instant::now())
    }

    /// 返回指定单调时间点下全部有效授权交易所集合。
    pub fn active_exchanges_at(&self, now_instant: Instant) -> BTreeSet<ExchangeId> {
        let mut guard = self.state.lock();
        Self::active_exchanges_locked(&mut guard, now_instant)
    }

    /// 若租约在指定单调时刻仍有效，返回底层 `IngestionShardLease` 副本；否则清理并返回 `None`。
    pub fn active_lease_snapshot_at(&self, now_instant: Instant) -> Option<IngestionShardLease> {
        let mut guard = self.state.lock();
        let _ = Self::active_exchanges_locked(&mut guard, now_instant);
        guard.current.as_ref().map(|c| c.lease.clone())
    }

    fn active_exchanges_locked(
        guard: &mut IngestionLeaseTrackerState,
        now_instant: Instant,
    ) -> BTreeSet<ExchangeId> {
        let Some(ref cur) = guard.current else {
            return BTreeSet::new();
        };
        if now_instant > cur.deadline_instant {
            guard.current = None;
            return BTreeSet::new();
        }
        cur.lease.assigned_exchanges.iter().copied().collect()
    }
}

struct LeaseGatedTapeObserver {
    lease_guard: MonotonicIngestionLeaseGuard,
    spooler: MarketTapeSpooler,
}

impl MarketTapeObserver for LeaseGatedTapeObserver {
    fn on_orderbook(&self, book: &OrderBookSnapshot, recv_ts_us: i64) {
        if self.lease_guard.allows_exchange_now(book.exchange) {
            let _accepted = self.spooler.try_record_orderbook(book, recv_ts_us);
        }
    }

    fn on_funding(&self, tick: &FundingRateTick, recv_ts_ms: i64) {
        if self.lease_guard.allows_exchange_now(tick.exchange) {
            let _accepted = self.spooler.try_record_funding(tick, recv_ts_ms);
        }
    }

    fn on_onchain(&self, tel: &OnchainPerpTelemetry, recv_ts_ms: i64) {
        if self.lease_guard.allows_exchange_now(tel.exchange) {
            let _accepted = self.spooler.try_record_onchain(tel, recv_ts_ms);
        }
    }
}

/// 专职数据湖采集、特征合成、全局 GBDT 训练与 OSS 归档守护核心（零交易密钥）。
#[derive(Clone)]
pub struct DataNodeDaemon {
    pub cfg: Arc<DataNodeConfig>,
    pub config_mgr: ConfigManager,
    pub store: MarketStore,
    pub spooler: MarketTapeSpooler,
    pub archiver: LakeArchiver,
    pub feature_collector: QuantFeatureCollector,
    catalog: InstrumentCatalog,
    governor: SubscriptionGovernor,
    lease_guard: MonotonicIngestionLeaseGuard,
    applied_exchanges: Arc<RwLock<BTreeSet<ExchangeId>>>,
    had_active_lease: Arc<AtomicBool>,
    last_pushed_gen: Arc<AtomicU64>,
    last_disk_pct: Arc<RwLock<Decimal>>,
    last_watermark: Arc<RwLock<DiskWatermarkState>>,
    http: reqwest::Client,
}

impl DataNodeDaemon {
    /// 构建数据湖守护实例：启动初期强制处于零交易所订阅闭合态，直至收到管控面签发的有效 `IngestionShardLease`。
    pub fn start(
        cfg: DataNodeConfig,
        config_mgr: ConfigManager,
        catalog: InstrumentCatalog,
        governor: SubscriptionGovernor,
    ) -> Result<Self> {
        let spooler_cfg = SpoolerConfig {
            bbo_min_interval_ms: cfg.bbo_min_interval_ms,
            ..SpoolerConfig::production(
                cfg.spool_dir.clone(),
                cfg.node_id.clone(),
                cfg.region.clone(),
            )
        };
        let spooler = MarketTapeSpooler::start(spooler_cfg)?;
        let oss = OssClient::new(OssConfig::from_env())?;
        let archiver = LakeArchiver::new(
            cfg.spool_dir.clone(),
            cfg.region.clone(),
            cfg.node_id.clone(),
            oss,
            Some(spooler.clone()),
        )?;
        let feature_dir = cfg.spool_dir.join("feature_store");
        let feature_collector =
            QuantFeatureCollector::new_with_options(feature_dir, true, 14, 16_384, 900_000);
        let lease_guard = MonotonicIngestionLeaseGuard::new(cfg.node_id.clone());
        let store = MarketStore::new();
        store.attach_market_tape_observer(Arc::new(LeaseGatedTapeObserver {
            lease_guard: lease_guard.clone(),
            spooler: spooler.clone(),
        }));
        let http = build_bounded_http_client(Duration::from_secs(HTTP_REQUEST_TIMEOUT_SECS))?;

        let daemon = Self {
            cfg: Arc::new(cfg),
            config_mgr,
            store,
            spooler,
            archiver,
            feature_collector,
            catalog,
            governor,
            lease_guard,
            applied_exchanges: Arc::new(RwLock::new(BTreeSet::new())),
            had_active_lease: Arc::new(AtomicBool::new(false)),
            last_pushed_gen: Arc::new(AtomicU64::new(0)),
            last_disk_pct: Arc::new(RwLock::new(Decimal::ZERO)),
            last_watermark: Arc::new(RwLock::new(DiskWatermarkState::Normal)),
            http,
        };
        // 启动瞬间强制按空租约收敛配置与 SubscriptionGovernor，彻底杜绝未获租约前偷开六所公共行情 WS。
        daemon.converge_ws_subscriptions_at(Instant::now());
        Ok(daemon)
    }

    /// 返回供 `WorkerMarketFeedContext::skip_exchange_ws_predicate` 挂载的单调租约避让钩子：
    /// 凡不在当前有效（单调 `lease_ttl_ms` 未过期）`assigned_exchanges` 内的交易所一律返回 `true` 跳过建连。
    pub fn skip_exchange_ws_predicate(&self) -> Arc<dyn Fn(ExchangeId) -> bool + Send + Sync> {
        let guard = self.lease_guard.clone();
        let has_astralx_key = self.cfg.has_astralx_key;
        Arc::new(move |ex: ExchangeId| {
            if ex == ExchangeId::Astralx && !has_astralx_key {
                return true;
            }
            !guard.allows_exchange_now(ex)
        })
    }

    /// 返回单调租约守卫句柄（供确定性回归测试与运行时状态诊断读取）。
    pub fn lease_guard(&self) -> &MonotonicIngestionLeaseGuard {
        &self.lease_guard
    }

    /// 应用新的采集租约（显式单调时间点）并立即收敛交易所启用开关、`SubscriptionGovernor` 主题与本地封片边界。
    pub fn apply_lease_and_converge_at(
        &self,
        assigned: Option<IngestionShardLease>,
        now_instant: Instant,
    ) -> BTreeSet<ExchangeId> {
        let _ = self.lease_guard.apply_assigned_lease_at(assigned, now_instant);
        self.converge_ws_subscriptions_at(now_instant)
    }

    /// 按指定本机单调时间点核验当前租约是否仍在 `lease_ttl_ms` 内，并将本地交易所开关与 `SubscriptionGovernor` 精确收敛至受托集合。
    pub fn converge_ws_subscriptions_at(&self, now_instant: Instant) -> BTreeSet<ExchangeId> {
        let mut effective = self.lease_guard.active_exchanges_at(now_instant);
        if !self.cfg.has_astralx_key {
            effective.remove(&ExchangeId::Astralx);
        }

        let prev = self.applied_exchanges.read().clone();
        let was_active = self
            .had_active_lease
            .swap(!effective.is_empty(), Ordering::SeqCst);
        let lost_any_venue = prev.iter().any(|ex| !effective.contains(ex));

        if (was_active && effective.is_empty()) || lost_any_venue {
            if let Err(err) = self.spooler.flush_and_seal_all() {
                warn!(error = %err, "采集租约收敛卸任时刷盘封片告警");
            }
        }

        let cfg_enabled: BTreeSet<ExchangeId> = self
            .config_mgr
            .get()
            .exchanges
            .enabled_exchanges()
            .into_iter()
            .collect();
        if prev != effective
            || cfg_enabled != effective
            || (effective.is_empty() && self.governor.snapshot().active_topics_count > 0)
        {
            if let Err(err) = self.config_mgr.update_with(false, |cfg| {
                cfg.exchanges.binance.enabled = effective.contains(&ExchangeId::Binance);
                cfg.exchanges.okx.enabled = effective.contains(&ExchangeId::Okx);
                cfg.exchanges.bybit.enabled = effective.contains(&ExchangeId::Bybit);
                cfg.exchanges.astralx.enabled = effective.contains(&ExchangeId::Astralx);
                cfg.exchanges.hotcoin.enabled = effective.contains(&ExchangeId::Hotcoin);
                cfg.exchanges.hyperliquid.enabled = effective.contains(&ExchangeId::Hyperliquid);
                Ok(())
            }) {
                warn!(error = %err, "更新 arb-data-node 租约交易所启用列表失败");
            }
            *self.applied_exchanges.write() = effective.clone();
            self.rebuild_governor_topics_for_exchanges(&effective);
            info!(
                node_id = %self.cfg.node_id,
                leased_exchanges = ?effective,
                "arb-data-node 已按有效单调主采租约收敛公共行情 WS 订阅范围"
            );
        }
        effective
    }

    fn rebuild_governor_topics_for_exchanges(&self, active_exchanges: &BTreeSet<ExchangeId>) {
        let syms = self.config_mgr.get().symbols;
        let gov_cfg = self.governor.config();
        let mut desired = BTreeSet::new();
        if !active_exchanges.is_empty() {
            let perp_candidates: Vec<String> = syms
                .iter()
                .filter(|s| s.ends_with("/USDT") || s.ends_with("/USDC"))
                .cloned()
                .collect();
            for &ex in active_exchanges {
                if ex != ExchangeId::Hyperliquid {
                    for sym in self
                        .catalog
                        .filter_listed_symbols(ex, &syms, InstrumentType::Spot)
                    {
                        desired.insert(SubscriptionTopic::new(
                            ex,
                            sym,
                            InstrumentType::Spot,
                            DepthTier::L2Incremental50,
                            gov_cfg.default_push_speed,
                        ));
                    }
                }
                for sym in self
                    .catalog
                    .filter_listed_symbols(ex, &perp_candidates, InstrumentType::Perp)
                {
                    desired.insert(SubscriptionTopic::new(
                        ex,
                        sym,
                        InstrumentType::Perp,
                        DepthTier::L2Incremental50,
                        gov_cfg.default_push_speed,
                    ));
                }
            }
        }
        let universe_total = syms.len().max(desired.len());
        let _ = self
            .governor
            .reconcile_desired_topics_with_channel_diff(desired, universe_total);
    }

    /// 启动心跳租约续期、1s 单调租约过期停采巡检、5s 受托特征采样与周期 OSS 归档后台循环。
    pub fn spawn_background_loops(&self, shutdown: watch::Receiver<bool>) -> Vec<JoinHandle<()>> {
        vec![
            self.spawn_heartbeat_loop(shutdown.clone()),
            self.spawn_lease_convergence_watchdog(shutdown.clone()),
            self.spawn_feature_sample_loop(shutdown.clone()),
            self.spawn_archiver_loop(shutdown),
        ]
    }

    fn spawn_lease_convergence_watchdog(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        let daemon = self.clone();
        tokio::spawn(async move {
            let mut ticker =
                tokio::time::interval(Duration::from_millis(LEASE_CONVERGENCE_WATCH_MS));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        daemon.converge_ws_subscriptions_at(Instant::now());
                    }
                }
            }
        })
    }

    fn spawn_heartbeat_loop(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        let daemon = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        if let Err(err) = daemon.send_heartbeat_once().await {
                            warn!(error = %err, "arb-data-node 心跳同步失败，核验本机单调租约存活窗口");
                            daemon.converge_ws_subscriptions_at(Instant::now());
                        }
                        if let Err(err) = daemon.push_model_if_promoted().await {
                            warn!(error = %err, "推送晋升 GBDT 模型至管控面失败");
                        }
                    }
                }
            }
        })
    }

    fn spawn_feature_sample_loop(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        let daemon = self.clone();
        tokio::spawn(async move {
            let mut tracker = RollingFeatureTracker::default();
            let mut ticker =
                tokio::time::interval(Duration::from_secs(FEATURE_SAMPLE_INTERVAL_SECS));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        let leased = daemon.converge_ws_subscriptions_at(Instant::now());
                        if leased.is_empty() {
                            continue;
                        }
                        let now_ms = Utc::now().timestamp_millis();
                        let cfg = daemon.config_mgr.get();
                        let snaps: Vec<_> = tracker
                            .sample_universe(&cfg.symbols, &daemon.store, &cfg.exchanges, now_ms)
                            .into_iter()
                            .filter(|s| leased.contains(&s.primary_exchange))
                            .collect();
                        if !snaps.is_empty() {
                            daemon.feature_collector.ingest_snapshots(&snaps, now_ms);
                        }
                    }
                }
            }
        })
    }

    fn spawn_archiver_loop(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        let daemon = self.clone();
        tokio::spawn(async move {
            let mut ticker =
                tokio::time::interval(Duration::from_secs(ARCHIVE_CYCLE_INTERVAL_SECS));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if let Err(err) = daemon.spooler.flush_and_seal_all() {
                            warn!(error = %err, "停机排空 Spooler 封片告警");
                        }
                        if let Err(err) = daemon.feature_collector.flush_sync() {
                            warn!(error = %err, "停机刷盘 FeatureCollector 告警");
                        }
                        let rep = daemon.archiver.run_cycle(Utc::now().timestamp_millis()).await;
                        *daemon.last_disk_pct.write() = rep.disk_used_pct;
                        *daemon.last_watermark.write() = rep.watermark_state;
                        break;
                    }
                    _ = ticker.tick() => {
                        let rep = daemon.archiver.run_cycle(Utc::now().timestamp_millis()).await;
                        *daemon.last_disk_pct.write() = rep.disk_used_pct;
                        *daemon.last_watermark.write() = rep.watermark_state;
                    }
                }
            }
        })
    }

    /// 向管控面发送带 `ClusterPrincipalRole::DataNode` v2 签名的心跳并按本机单调时钟刷新采集分片租约。
    pub async fn send_heartbeat_once(&self) -> Result<()> {
        let now_instant = Instant::now();
        let active_exchanges = self.converge_ws_subscriptions_at(now_instant);
        let (uploaded_objs, uploaded_bytes, crc_ok, upload_errs, last_upload_ms) =
            self.archiver.counters();
        let active_gen = self
            .feature_collector
            .active_ml_model()
            .map_or(0, |m| m.generation);
        let active_topics = self.governor.snapshot().active_topics_count;
        let feature_store_status_json = serde_json::to_string(
            &self.feature_collector.status_snapshot(active_topics, Vec::new()),
        )
        .ok();
        let now_ms = Utc::now().timestamp_millis();
        let (reference_books, reference_funding) = if !active_exchanges.is_empty() {
            let books = self
                .store
                .all_books()
                .into_iter()
                .filter(|b| active_exchanges.contains(&b.exchange))
                .map(|mut b| {
                    b.bids.truncate(REFERENCE_MIRROR_BOOK_DEPTH);
                    b.asks.truncate(REFERENCE_MIRROR_BOOK_DEPTH);
                    b
                })
                .collect();
            let funding = self
                .store
                .all_funding()
                .into_iter()
                .filter(|f| active_exchanges.contains(&f.exchange))
                .collect();
            (books, funding)
        } else {
            (Vec::new(), Vec::new())
        };
        let payload = DataNodeHeartbeatRequest {
            node_id: self.cfg.node_id.clone(),
            region: self.cfg.region.clone(),
            zone: self.cfg.zone.clone(),
            active_ws_streams: if active_exchanges.is_empty() {
                0
            } else {
                active_topics
            },
            recorded_book_frames_total: self.spooler.recorded_book_frames_total(),
            dropped_tape_frames_total: self.spooler.dropped_tape_frames_total(),
            spool_pending_bytes: self.archiver.compute_pending_spool_bytes(),
            uploaded_objects_total: uploaded_objs,
            uploaded_bytes_total: uploaded_bytes,
            crc64_verified_total: crc_ok,
            upload_errors_total: upload_errs,
            disk_used_pct: *self.last_disk_pct.read(),
            watermark_state: *self.last_watermark.read(),
            active_gbdt_generation: active_gen,
            feature_store_status_json,
            recent_objects: self.archiver.recent_objects(),
            last_upload_at_ms: last_upload_ms,
            reference_books,
            reference_funding,
        };
        let path = "/api/v1/cluster/internal/data-node/heartbeat";
        let body = serde_json::to_vec(&payload)?;
        let signed = sign_cluster_request_v2(
            &self.cfg.cluster_secret,
            ClusterPrincipalRole::DataNode,
            &self.cfg.node_id,
            now_ms,
            "POST",
            path,
            &body,
        )
        .map_err(|e| anyhow::anyhow!(e))?;

        let url = format!("{}{}", self.cfg.control_url.trim_end_matches('/'), path);
        let mut req = self.http.post(&url).header("content-type", "application/json");
        for (k, v) in signed.as_header_pairs() {
            req = req.header(k, v);
        }
        let resp = req.body(body).send().await?;
        if !resp.status().is_success() {
            anyhow::bail!("data-node heartbeat returned {}", resp.status());
        }
        let sync: DataNodeSyncResponse = resp.json().await?;
        let renewed_at = Instant::now();
        self.reconcile_synced_symbols(&sync.symbols, renewed_at);
        self.apply_lease_and_converge_at(sync.assigned_lease, renewed_at);
        if sync.trigger_manual_retrain {
            let collector = self.feature_collector.clone();
            let retrain_ms = Utc::now().timestamp_millis();
            if let Err(err) = std::thread::Builder::new()
                .name("data-node-manual-gbdt".to_string())
                .spawn(move || {
                    if let Err(e) = collector.trigger_manual_retrain(retrain_ms) {
                        warn!(error = %e, "手动触发 GBDT 重训执行失败");
                    }
                })
            {
                warn!(error = %err, "派生手动 GBDT 训练后台线程失败");
            }
        }
        Ok(())
    }

    /// 当管控面下发扩展币对集合时，更新本地配置并严格在当前有效主采交易所范围内刷新 `SubscriptionGovernor`。
    fn reconcile_synced_symbols(&self, synced_symbols: &[String], now_instant: Instant) {
        if synced_symbols.is_empty() {
            return;
        }
        let mut merged: BTreeSet<String> = self
            .config_mgr
            .get()
            .symbols
            .into_iter()
            .map(|s| s.trim().to_uppercase())
            .filter(|s| s.contains('/'))
            .collect();
        let before = merged.len();
        for sym in synced_symbols {
            let norm = sym.trim().to_uppercase();
            if norm.contains('/') {
                merged.insert(norm);
            }
        }
        if merged.len() == before {
            return;
        }
        let next_syms: Vec<String> = merged.into_iter().collect();
        if let Err(err) = self.config_mgr.update_with(false, |cfg| {
            cfg.symbols = next_syms.clone();
            Ok(())
        }) {
            warn!(error = %err, "同步 arb-data-node 扩展币对列表失败");
            return;
        }
        let active_exs = self.lease_guard.active_exchanges_at(now_instant);
        self.rebuild_governor_topics_for_exchanges(&active_exs);
    }

    /// 当本地 `QuantAutoTrainer` 晋升了新一代模型时，归档至 OSS 并推送给管控面广播全集群。
    pub async fn push_model_if_promoted(&self) -> Result<()> {
        let Some(model) = self.feature_collector.active_ml_model() else {
            return Ok(());
        };
        if model.generation <= self.last_pushed_gen.load(Ordering::Relaxed) {
            return Ok(());
        }
        let Some(active_lease) = self.lease_guard.active_lease_snapshot_at(Instant::now()) else {
            return Ok(());
        };
        let model_json = model.to_json_string()?;
        let dataset_sha = arb_lake::sha256_hex_bytes(model_json.as_bytes());
        let oss_key = self
            .archiver
            .archive_promoted_model(
                model.generation,
                &model_json,
                &dataset_sha,
                model.trained_at_ms,
            )
            .await
            .unwrap_or_default();
        let req_body = PromotedGbdtModelPushRequest {
            node_id: self.cfg.node_id.clone(),
            lease_epoch: active_lease.lease_epoch,
            generation: model.generation,
            model_json,
            oss_model_key: oss_key,
            dataset_sha256: dataset_sha,
            trained_at_ms: model.trained_at_ms,
        };
        let path = "/api/v1/cluster/internal/data-node/promoted-model";
        let body = serde_json::to_vec(&req_body)?;
        let signed = sign_cluster_request_v2(
            &self.cfg.cluster_secret,
            ClusterPrincipalRole::DataNode,
            &self.cfg.node_id,
            Utc::now().timestamp_millis(),
            "POST",
            path,
            &body,
        )
        .map_err(|e| anyhow::anyhow!(e))?;
        let url = format!("{}{}", self.cfg.control_url.trim_end_matches('/'), path);
        let mut req = self.http.post(&url).header("content-type", "application/json");
        for (k, v) in signed.as_header_pairs() {
            req = req.header(k, v);
        }
        let resp = req.body(body).send().await?;
        if resp.status().is_success() {
            self.last_pushed_gen.store(model.generation, Ordering::Relaxed);
            info!(generation = model.generation, "晋升 GBDT 模型已归档并推送至管控面广播");
        }
        Ok(())
    }
}

/// 构造 `arb-data-node` 健康检查与状态探测路由。
pub fn build_data_node_router(daemon: DataNodeDaemon) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/metrics", get(healthz))
        .with_state(daemon)
}

async fn healthz(State(d): State<DataNodeDaemon>) -> Json<serde_json::Value> {
    let now_instant = Instant::now();
    let (objs, bytes, crc_ok, errs, _) = d.archiver.counters();
    let lease = d.lease_guard.active_lease_snapshot_at(now_instant);
    let active_exchanges: Vec<ExchangeId> =
        d.lease_guard.active_exchanges_at(now_instant).into_iter().collect();
    Json(serde_json::json!({
        "ok": true,
        "service": "arb-data-node",
        "node_id": d.cfg.node_id,
        "region": d.cfg.region,
        "lease_active": lease.is_some(),
        "lease_epoch": lease.as_ref().map_or(0, |l| l.lease_epoch),
        "assigned_exchanges": active_exchanges,
        "active_governed_topics": d.governor.snapshot().active_topics_count,
        "recorded_book_frames_total": d.spooler.recorded_book_frames_total(),
        "dropped_tape_frames_total": d.spooler.dropped_tape_frames_total(),
        "uploaded_objects_total": objs,
        "uploaded_bytes_total": bytes,
        "crc64_verified_total": crc_ok,
        "upload_errors_total": errs,
        "disk_used_pct": *d.last_disk_pct.read(),
        "watermark_state": *d.last_watermark.read(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arb_config::SystemConfig;
    use arb_state::subscription::SubscriptionGovernorConfig;
    use arb_types::{FeedSource, PriceLevel};

    fn temp_spool_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "arb_data_node_test_{}_{}",
            tag,
            uuid_suffix()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp spool dir");
        dir
    }

    fn uuid_suffix() -> u128 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    }

    /// 验证 `arb-data-node` 启动初期零连接、仅开启有效租约内 `assigned_exchanges`，并在单调 `lease_ttl_ms` 到期或卸任时立即停采收敛。
    #[tokio::test]
    async fn monotonic_lease_strictly_gates_ws_subscriptions_and_tape_recording() {
        let spool_dir = temp_spool_dir("lease_gate");
        let mut base_cfg = SystemConfig::worker_default();
        base_cfg.symbols = vec!["BTC/USDT".to_string(), "ETH/USDT".to_string()];
        let cfg_mgr = ConfigManager::new_in_memory(base_cfg);
        let catalog = InstrumentCatalog::new();
        let gov = SubscriptionGovernor::new(SubscriptionGovernorConfig {
            default_depth_tier: DepthTier::L2Incremental50,
            ..Default::default()
        });
        let daemon = DataNodeDaemon::start(
            DataNodeConfig {
                node_id: "data-sg-01".to_string(),
                region: "ap-southeast-1".to_string(),
                zone: "apse1-az1".to_string(),
                control_url: "http://127.0.0.1:8080".to_string(),
                cluster_secret: "unit-test-cluster-secret-key-32bytes".to_string(),
                spool_dir: spool_dir.clone(),
                bbo_min_interval_ms: 0,
                has_astralx_key: false,
            },
            cfg_mgr.clone(),
            catalog,
            gov.clone(),
        )
        .expect("start data node daemon");

        let skip_pred = daemon.skip_exchange_ws_predicate();

        // 1. 启动尚未获授租约：全部 6 所必须被跳过且启用列表与订阅主题为空！
        for ex in ExchangeId::ALL {
            assert!(skip_pred(ex), "Exchange {ex} must be skipped before lease acquisition");
        }
        assert!(cfg_mgr.get().exchanges.enabled_exchanges().is_empty());
        assert_eq!(gov.snapshot().active_topics_count, 0);

        // 未获租约时注入盘口更新，Spooler 必须 0 录制！
        daemon.store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(Decimal::from(95000), Decimal::ONE)],
            asks: vec![PriceLevel::new(Decimal::from(95001), Decimal::ONE)],
            timestamp_ms: 1_780_000_000_000,
            sequence: 1,
            source: FeedSource::LiveWs,
        });
        assert_eq!(daemon.spooler.recorded_book_frames_total(), 0);

        // 2. 授予仅包含 [Binance, Hyperliquid] 的有效租约（单调 TTL = 5,000ms，故意将 issued_at_ms 设为陈旧墙钟验证单调 Instant 免疫 NTP 漂移）
        let t0 = Instant::now();
        let active = daemon.apply_lease_and_converge_at(
            Some(IngestionShardLease {
                node_id: "data-sg-01".to_string(),
                lease_epoch: 3,
                assigned_exchanges: vec![ExchangeId::Binance, ExchangeId::Hyperliquid],
                lease_ttl_ms: 5_000,
                issued_at_ms: 1_000, // 远古墙钟时间戳不会误杀刚签发的本机单调 TTL
            }),
            t0,
        );
        assert_eq!(
            active,
            BTreeSet::from([ExchangeId::Binance, ExchangeId::Hyperliquid])
        );
        assert!(!skip_pred(ExchangeId::Binance));
        assert!(!skip_pred(ExchangeId::Hyperliquid));
        assert!(skip_pred(ExchangeId::Okx));
        assert!(skip_pred(ExchangeId::Bybit));
        assert!(skip_pred(ExchangeId::Hotcoin));
        assert!(skip_pred(ExchangeId::Astralx));
        assert_eq!(
            cfg_mgr
                .get()
                .exchanges
                .enabled_exchanges()
                .into_iter()
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([ExchangeId::Binance, ExchangeId::Hyperliquid])
        );
        assert!(gov.snapshot().active_topics_count > 0);
        assert!(gov
            .snapshot()
            .active_topics
            .iter()
            .all(|t| matches!(t.exchange, ExchangeId::Binance | ExchangeId::Hyperliquid)));

        // 受托交易所 Binance 写入录制成功，未受托交易所 OKX 被严格阻断
        daemon.store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(Decimal::from(95010), Decimal::from(2))],
            asks: vec![PriceLevel::new(Decimal::from(95011), Decimal::from(2))],
            timestamp_ms: 1_780_000_001_000,
            sequence: 2,
            source: FeedSource::LiveWs,
        });
        assert_eq!(daemon.spooler.recorded_book_frames_total(), 1);
        daemon.store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Okx,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(Decimal::from(95010), Decimal::from(2))],
            asks: vec![PriceLevel::new(Decimal::from(95011), Decimal::from(2))],
            timestamp_ms: 1_780_000_001_500,
            sequence: 3,
            source: FeedSource::LiveWs,
        });
        assert_eq!(daemon.spooler.recorded_book_frames_total(), 1);

        // 3. 乱序旧代次租约（epoch=2 < 3）必须被防回滚拦截，不影响当前有效租约
        let after_stale = daemon.apply_lease_and_converge_at(
            Some(IngestionShardLease {
                node_id: "data-sg-01".to_string(),
                lease_epoch: 2,
                assigned_exchanges: vec![ExchangeId::Okx],
                lease_ttl_ms: 10_000,
                issued_at_ms: 2_000,
            }),
            t0 + Duration::from_millis(500),
        );
        assert_eq!(
            after_stale,
            BTreeSet::from([ExchangeId::Binance, ExchangeId::Hyperliquid])
        );

        // 4. 单调时钟推进超过 `lease_ttl_ms`（t0 + 5,001ms）：无需等待网络响应即刻收敛停采全部交易所！
        let expired_set = daemon.converge_ws_subscriptions_at(t0 + Duration::from_millis(5_001));
        assert!(expired_set.is_empty());
        for ex in ExchangeId::ALL {
            assert!(skip_pred(ex), "Exchange {ex} must stop immediately upon monotonic TTL expiry");
        }
        assert!(cfg_mgr.get().exchanges.enabled_exchanges().is_empty());
        assert_eq!(gov.snapshot().active_topics_count, 0);

        daemon.store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(Decimal::from(95020), Decimal::ONE)],
            asks: vec![PriceLevel::new(Decimal::from(95021), Decimal::ONE)],
            timestamp_ms: 1_780_000_007_000,
            sequence: 4,
            source: FeedSource::LiveWs,
        });
        assert_eq!(
            daemon.spooler.recorded_book_frames_total(),
            1,
            "Expired monotonic lease must block further tape spooling to prevent dual-node split-brain corruption"
        );

        let _ = std::fs::remove_dir_all(&spool_dir);
    }
}
