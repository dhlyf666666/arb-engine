//! 专职数据湖采集节点（`arb-data-node`）核心库：
//! 1. 编译期物理剥离 `arb-oms`、`arb-security` 与 `sqlx`（零交易 API Key、零下单能力、零数据库直连）；
//! 2. 持有管控面签发的 `IngestionShardLease`（每家交易所任意时刻最多 1 个活跃主采节点，租约过期立即停写防双写）；
//! 3. 统一驱动 `MarketTapeSpooler`（Top-10 盘口 + 辅助流）、`QuantFeatureCollector`（50 列特征湖）、
//!    `QuantAutoTrainer`（全局单源 GBDT 训练）与 `LakeArchiver`（碎文件合并 + OSS V4 + CRC64 验签）。

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use arc_swap::ArcSwapOption;
use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use chrono::Utc;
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
const ARCHIVE_CYCLE_INTERVAL_SECS: u64 = 30;
const FEATURE_SAMPLE_INTERVAL_SECS: u64 = 5;
const REFERENCE_MIRROR_BOOK_DEPTH: usize = 5;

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
}

struct LeaseGatedTapeObserver {
    active_lease: Arc<ArcSwapOption<IngestionShardLease>>,
    spooler: MarketTapeSpooler,
}

impl LeaseGatedTapeObserver {
    fn allows(&self, exchange: ExchangeId, now_ms: i64) -> bool {
        self.active_lease
            .load_full()
            .is_some_and(|lease| lease.covers_exchange(exchange, now_ms))
    }
}

impl MarketTapeObserver for LeaseGatedTapeObserver {
    fn on_orderbook(&self, book: &OrderBookSnapshot, recv_ts_us: i64) {
        if self.allows(book.exchange, recv_ts_us / 1_000) {
            let _ = self.spooler.try_record_orderbook(book, recv_ts_us);
        }
    }

    fn on_funding(&self, tick: &FundingRateTick, recv_ts_ms: i64) {
        if self.allows(tick.exchange, recv_ts_ms) {
            let _ = self.spooler.try_record_funding(tick, recv_ts_ms);
        }
    }

    fn on_onchain(&self, tel: &OnchainPerpTelemetry, recv_ts_ms: i64) {
        if self.allows(tel.exchange, recv_ts_ms) {
            let _ = self.spooler.try_record_onchain(tel, recv_ts_ms);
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
    active_lease: Arc<ArcSwapOption<IngestionShardLease>>,
    last_pushed_gen: Arc<AtomicU64>,
    last_disk_pct: Arc<parking_lot::RwLock<Decimal>>,
    last_watermark: Arc<parking_lot::RwLock<DiskWatermarkState>>,
    http: reqwest::Client,
}

impl DataNodeDaemon {
    /// 构建数据湖守护实例并向 `MarketStore` 挂载受主采租约门控的无锁录制观察器。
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
        let active_lease = Arc::new(ArcSwapOption::empty());
        let store = MarketStore::new();
        store.attach_market_tape_observer(Arc::new(LeaseGatedTapeObserver {
            active_lease: Arc::clone(&active_lease),
            spooler: spooler.clone(),
        }));
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?;

        Ok(Self {
            cfg: Arc::new(cfg),
            config_mgr,
            store,
            spooler,
            archiver,
            feature_collector,
            catalog,
            governor,
            active_lease,
            last_pushed_gen: Arc::new(AtomicU64::new(0)),
            last_disk_pct: Arc::new(parking_lot::RwLock::new(Decimal::ZERO)),
            last_watermark: Arc::new(parking_lot::RwLock::new(DiskWatermarkState::Normal)),
            http,
        })
    }

    /// 启动心跳租约续期、5s 特征采样、周期 OSS 归档与模型晋升推送后台循环。
    pub fn spawn_background_loops(&self, shutdown: watch::Receiver<bool>) -> Vec<JoinHandle<()>> {
        vec![
            self.spawn_heartbeat_loop(shutdown.clone()),
            self.spawn_feature_sample_loop(shutdown.clone()),
            self.spawn_archiver_loop(shutdown),
        ]
    }

    fn spawn_heartbeat_loop(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        let daemon = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        if let Err(err) = daemon.send_heartbeat_once().await {
                            warn!(error = %err, "arb-data-node 心跳同步失败");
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
            let mut ticker = tokio::time::interval(Duration::from_secs(FEATURE_SAMPLE_INTERVAL_SECS));
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        let now_ms = Utc::now().timestamp_millis();
                        let cfg = daemon.config_mgr.get();
                        let snaps = tracker.sample_universe(&cfg.symbols, &daemon.store, &cfg.exchanges, now_ms);
                        daemon.feature_collector.ingest_snapshots(&snaps, now_ms);
                    }
                }
            }
        })
    }

    fn spawn_archiver_loop(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        let daemon = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(ARCHIVE_CYCLE_INTERVAL_SECS));
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        let _ = daemon.spooler.flush_and_seal_all();
                        let _ = daemon.feature_collector.flush_sync();
                        let _ = daemon.archiver.run_cycle(Utc::now().timestamp_millis()).await;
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

    /// 向管控面发送带 `ClusterPrincipalRole::DataNode` v2 签名的心跳并更新本地采集分片租约。
    pub async fn send_heartbeat_once(&self) -> Result<()> {
        let (uploaded_objs, uploaded_bytes, crc_ok, upload_errs, last_upload_ms) =
            self.archiver.counters();
        let active_gen = self
            .feature_collector
            .active_ml_model()
            .map_or(0, |m| m.generation);
        let tracked_books = self.store.books_len();
        let feature_store_status_json = serde_json::to_string(
            &self.feature_collector.status_snapshot(tracked_books, Vec::new()),
        )
        .ok();
        let now_ms = Utc::now().timestamp_millis();
        let (reference_books, reference_funding) = match self.active_lease.load_full() {
            Some(lease) if lease.is_active_at(now_ms) => {
                let books = self
                    .store
                    .all_books()
                    .into_iter()
                    .filter(|b| lease.assigned_exchanges.contains(&b.exchange))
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
                    .filter(|f| lease.assigned_exchanges.contains(&f.exchange))
                    .collect();
                (books, funding)
            }
            _ => (Vec::new(), Vec::new()),
        };
        let payload = DataNodeHeartbeatRequest {
            node_id: self.cfg.node_id.clone(),
            region: self.cfg.region.clone(),
            zone: self.cfg.zone.clone(),
            active_ws_streams: tracked_books,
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
        self.active_lease.store(sync.assigned_lease.map(Arc::new));
        self.reconcile_synced_symbols(&sync.symbols);
        if sync.trigger_manual_retrain {
            let collector = self.feature_collector.clone();
            let now_ms = Utc::now().timestamp_millis();
            let _ = std::thread::Builder::new()
                .name("data-node-manual-gbdt".to_string())
                .spawn(move || {
                    let _ = collector.trigger_manual_retrain(now_ms);
                });
        }
        Ok(())
    }

    /// 当管控面下发扩展币对集合时，更新本地配置并按 `DepthTier::L2Incremental50` 重新收敛订阅计划。
    fn reconcile_synced_symbols(&self, synced_symbols: &[String]) {
        if synced_symbols.is_empty() {
            return;
        }
        let mut merged: std::collections::BTreeSet<String> = self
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
        let _ = self.config_mgr.update_with(false, |cfg| {
            cfg.symbols = next_syms.clone();
            Ok(())
        });
        let gov_cfg = self.governor.config();
        let enabled_exs = self.config_mgr.get().exchanges.enabled_exchanges();
        let mut desired = std::collections::BTreeSet::new();
        for ex in enabled_exs {
            if ex != ExchangeId::Hyperliquid {
                for sym in self
                    .catalog
                    .filter_listed_symbols(ex, &next_syms, InstrumentType::Spot)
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
            let perp_candidates: Vec<String> = next_syms
                .iter()
                .filter(|s| s.ends_with("/USDT") || s.ends_with("/USDC"))
                .cloned()
                .collect();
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
        let total = desired.len();
        let _ = self
            .governor
            .reconcile_desired_topics_with_channel_diff(desired, total);
    }

    /// 当本地 `QuantAutoTrainer` 晋升了新一代模型时，归档至 OSS 并推送给管控面广播全集群。
    pub async fn push_model_if_promoted(&self) -> Result<()> {
        let Some(model) = self.feature_collector.active_ml_model() else {
            return Ok(());
        };
        if model.generation <= self.last_pushed_gen.load(Ordering::Relaxed) {
            return Ok(());
        }
        let model_json = model.to_json_string()?;
        let dataset_sha = arb_lake::sha256_hex_bytes(model_json.as_bytes());
        let oss_key = self
            .archiver
            .archive_promoted_model(model.generation, &model_json, &dataset_sha, model.trained_at_ms)
            .await
            .unwrap_or_default();
        let lease_epoch = self
            .active_lease
            .load_full()
            .map_or(0, |l| l.lease_epoch);
        let req_body = PromotedGbdtModelPushRequest {
            node_id: self.cfg.node_id.clone(),
            lease_epoch,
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
    let (objs, bytes, crc_ok, errs, _) = d.archiver.counters();
    let lease = d.active_lease.load_full();
    Json(serde_json::json!({
        "ok": true,
        "service": "arb-data-node",
        "node_id": d.cfg.node_id,
        "region": d.cfg.region,
        "lease_epoch": lease.as_ref().map_or(0, |l| l.lease_epoch),
        "assigned_exchanges": lease.as_ref().map_or_else(Vec::new, |l| l.assigned_exchanges.clone()),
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
