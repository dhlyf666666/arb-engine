//! 非阻塞后台增量列式 Parquet 特征样本收集器。
//! 1. 启动与同步刷盘采用只读 `scan_parquet_dir`，绝不按本机当前墙钟 `Utc::now()` 误删历史回放 Parquet 文件；
//! 2. 远期收益标签（`30s / 1m / 5m / 15m`）严格锁定同一 `(primary_exchange, symbol)` 市场键；若主盘切换或中间周期采样缺失则直接丢弃，**彻底根除 `fwd_ret_15m_bps * 0.1 / 0.2 / 0.5` 未来收益线性插值前视泄漏**；
//! 3. 被动挂单标签（`maker_net_long_5m_bps`）强制要求严格穿价成交（`min_future_ask < entry_bid`），未触及穿价的静止或单边上涨行情严格记为 `0.0`（未成交）。

use std::collections::{HashMap, VecDeque};
use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::Arc;

use anyhow::{bail, Result};
use chrono::{TimeZone, Utc};
use parking_lot::{Mutex, RwLock};
use tracing::warn;

use crate::quant::ml_trainer::{MlAutoTrainStatusSnapshot, QuantAutoTrainer, QuantGbdtModel};
use crate::quant::parquet_writer::{
    append_rows_to_daily_parquet, inspect_parquet_file_rows, scan_and_prune_parquet_dir,
    scan_parquet_dir, ActiveParquetDayCursor, LabeledFeatureRow, ParquetFileEntry, FEATURE_COLUMNS,
};
use crate::quant::{
    FeatureStoreStatusSnapshot, QuantPaperStrategyStat, SymbolFeatureSnapshot,
    FEATURE_SAMPLE_INTERVAL_MS, LABEL_HORIZON_15M_MS,
};
use crate::types::ExchangeId;

const DEFAULT_STORAGE_DIR: &str = "./data/feature_store";
const DEFAULT_RETENTION_DAYS: u64 = 90;
const DEFAULT_FLUSH_BATCH_ROWS: usize = 128;
const MAX_FLUSH_IDLE_MS: i64 = 180_000;
const MAX_PENDING_PER_MARKET: usize = 512;
const MAX_TRACKED_PENDING_MARKETS: usize = 2_048;
const PARQUET_WRITER_CHANNEL_CAPACITY: usize = 128;
const EXPIRED_GRACE_MS: i64 = 180_000;
const MIN_WARMUP_BARS_FLOOR: usize = 3;
const MAX_WARMUP_BARS_CAP: usize = 180;
/// 远期目标周期允许的最大采样抖动窗口（`3 * 5s = 15s`）；超出此窗口无采样即视为中间周期断流缺失。
const MAX_HORIZON_SAMPLE_JITTER_MS: i64 = FEATURE_SAMPLE_INTERVAL_MS * 3;

type MarketLabelKey = (ExchangeId, String);

struct PendingObservation {
    snap: SymbolFeatureSnapshot,
    max_mid_seen: f32,
    min_mid_seen: f32,
    /// 记录 `(t0, t0 + 5m]` 期间同交易所盘口观测到的最低卖一价，用于严格校验被动买单穿价成交（`min_ask_seen_5m < entry_bid`）。
    min_ask_seen_5m: f64,
    fwd_ret_30s: Option<f32>,
    fwd_ret_1m: Option<f32>,
    net_long_1m: Option<f32>,
    net_short_1m: Option<f32>,
    fwd_ret_5m: Option<f32>,
    net_long_5m: Option<f32>,
    net_short_5m: Option<f32>,
    maker_net_long_5m: Option<f32>,
}

/// 纯内存远期收益对齐状态（按 `(primary_exchange, symbol)` 物理隔离，彻底阻断跨所价格混减）。
struct AlignmentMemoryState {
    pending_by_market: HashMap<MarketLabelKey, VecDeque<PendingObservation>>,
    active_primary_by_symbol: HashMap<String, ExchangeId>,
    total_pending_count: usize,
    ready_rows: Vec<LabeledFeatureRow>,
    last_flush_attempt_ms: i64,
    last_stale_sweep_ms: i64,
    last_ingested_now_ms: Option<i64>,
}

#[derive(Default)]
struct PersistedLakeTelemetry {
    files: Vec<ParquetFileEntry>,
    total_disk_bytes: u64,
    flushed_rows_total: u64,
    last_flush_at_ms: Option<i64>,
}

enum BackgroundWriterCmd {
    WriteBatch {
        rows: Vec<LabeledFeatureRow>,
        now_ms: i64,
    },
    WriteTradeOutcome {
        line: Vec<u8>,
        now_ms: i64,
    },
    FlushSync {
        ack: SyncSender<Result<u64, String>>,
    },
}

struct BackgroundWriterHandle {
    tx: SyncSender<BackgroundWriterCmd>,
    dropped_batches: AtomicU64,
    dropped_rows: AtomicU64,
}

/// 采样多币种实时微观特征并在内存中严格按同交易所因果时间轴对齐远期真实扣费净收益标签。
#[derive(Clone)]
pub struct QuantFeatureCollector {
    enabled: bool,
    storage_dir: PathBuf,
    retention_days: u64,
    flush_batch_rows: usize,
    min_warmup_bars: usize,
    horizon_1m_ms: i64,
    horizon_5m_ms: i64,
    horizon_15m_ms: i64,
    auto_trainer: Arc<RwLock<QuantAutoTrainer>>,
    memory: Arc<Mutex<AlignmentMemoryState>>,
    telemetry: Arc<RwLock<PersistedLakeTelemetry>>,
    writer_handle: Option<Arc<BackgroundWriterHandle>>,
}

impl Default for QuantFeatureCollector {
    fn default() -> Self {
        Self::from_env()
    }
}

fn derive_warmup_bars_for_horizon(horizon_15m_ms: i64) -> usize {
    let raw = (horizon_15m_ms / FEATURE_SAMPLE_INTERVAL_MS).max(1) as usize;
    raw.clamp(MIN_WARMUP_BARS_FLOOR, MAX_WARMUP_BARS_CAP)
}

impl QuantFeatureCollector {
    /// 从环境变量初始化列式特征样本收集器。
    pub fn from_env() -> Self {
        let dir = env::var("ARB_FEATURE_STORE_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_STORAGE_DIR.to_string());
        let retention = env::var("ARB_FEATURE_RETENTION_DAYS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_RETENTION_DAYS);
        let enabled = env::var("ARB_FEATURE_STORE_ENABLED")
            .ok()
            .map(|v| !matches!(v.trim().to_lowercase().as_str(), "0" | "false" | "off"))
            .unwrap_or(true);
        Self::new_with_options(
            PathBuf::from(dir),
            enabled,
            retention,
            DEFAULT_FLUSH_BATCH_ROWS,
            LABEL_HORIZON_15M_MS,
        )
    }

    /// 构造纯管控面零磁盘 I/O 只读占位收集器。
    pub fn new_control_plane_readonly() -> Self {
        Self::new_with_options(
            PathBuf::from("control-plane://delegated-to-worker"),
            false,
            DEFAULT_RETENTION_DAYS,
            DEFAULT_FLUSH_BATCH_ROWS,
            LABEL_HORIZON_15M_MS,
        )
    }

    /// 初始化特征样本收集器（启动期采用纯只读 `scan_parquet_dir`，绝不根据系统墙钟删除任何历史 Parquet 文件）。
    pub fn new_with_options(
        storage_dir: PathBuf,
        enabled: bool,
        retention_days: u64,
        flush_batch_rows: usize,
        horizon_15m_ms: i64,
    ) -> Self {
        let resolved_dir = if enabled {
            let _ = fs::create_dir_all(&storage_dir);
            fs::canonicalize(&storage_dir).unwrap_or(storage_dir)
        } else {
            storage_dir
        };
        let eff_retention = retention_days.max(3);
        let (files, total_disk_bytes, existing_rows) = if enabled {
            scan_parquet_dir(&resolved_dir)
        } else {
            (Vec::new(), 0, 0)
        };
        let h15 = horizon_15m_ms.max(300);
        let h5 = (h15 / 3).max(100);
        let h1 = (h15 / 15).max(50);
        let min_warmup_bars = derive_warmup_bars_for_horizon(h15);
        let auto_trainer = Arc::new(RwLock::new(QuantAutoTrainer::from_env(resolved_dir.clone())));
        let telemetry = Arc::new(RwLock::new(PersistedLakeTelemetry {
            files,
            total_disk_bytes,
            flushed_rows_total: existing_rows,
            last_flush_at_ms: None,
        }));

        let writer_handle = if enabled {
            let (tx, rx) =
                mpsc::sync_channel::<BackgroundWriterCmd>(PARQUET_WRITER_CHANNEL_CAPACITY);
            spawn_parquet_writer_worker(
                rx,
                resolved_dir.clone(),
                eff_retention,
                Arc::clone(&telemetry),
                Arc::clone(&auto_trainer),
            );
            Some(Arc::new(BackgroundWriterHandle {
                tx,
                dropped_batches: AtomicU64::new(0),
                dropped_rows: AtomicU64::new(0),
            }))
        } else {
            None
        };

        Self {
            enabled,
            storage_dir: resolved_dir,
            retention_days: eff_retention,
            flush_batch_rows: flush_batch_rows.max(1),
            min_warmup_bars,
            horizon_1m_ms: h1,
            horizon_5m_ms: h5,
            horizon_15m_ms: h15,
            auto_trainer,
            memory: Arc::new(Mutex::new(AlignmentMemoryState {
                pending_by_market: HashMap::with_capacity(256),
                active_primary_by_symbol: HashMap::with_capacity(256),
                total_pending_count: 0,
                ready_rows: Vec::with_capacity(flush_batch_rows.max(32)),
                last_flush_attempt_ms: 0,
                last_stale_sweep_ms: 0,
                last_ingested_now_ms: None,
            })),
            telemetry,
            writer_handle,
        }
    }

    /// 显式覆盖允许入湖的最小滚动特征预热采样条数。
    pub fn with_min_warmup_bars(mut self, min_warmup_bars: usize) -> Self {
        self.min_warmup_bars = min_warmup_bars.max(1);
        self
    }

    /// 替换为自定义门禁阈值的自动训练器。
    pub fn with_auto_trainer(self, trainer: QuantAutoTrainer) -> Self {
        *self.auto_trainer.write() = trainer;
        self
    }

    /// 返回关联的自动机器学习训练器克隆句柄。
    pub fn auto_trainer(&self) -> QuantAutoTrainer {
        self.auto_trainer.read().clone()
    }

    /// 获取当前已通过样本外门禁并热加载生效的 GBDT 模型。
    pub fn active_ml_model(&self) -> Option<Arc<QuantGbdtModel>> {
        self.auto_trainer.read().active_model()
    }

    /// 返回因后台写盘通道反压被非阻塞丢弃的样本总行数。
    pub fn dropped_rows_total(&self) -> u64 {
        self.writer_handle
            .as_ref()
            .map_or(0, |h| h.dropped_rows.load(Ordering::Relaxed))
    }

    /// 返回因后台写盘通道反压被非阻塞丢弃的批次总数。
    pub fn dropped_batches_total(&self) -> u64 {
        self.writer_handle
            .as_ref()
            .map_or(0, |h| h.dropped_batches.load(Ordering::Relaxed))
    }

    /// 强制同步刷写所有已到期样本并立即执行一轮同步 GBDT 训练与门禁校验。
    pub fn trigger_manual_retrain(&self, now_ms: i64) -> Result<MlAutoTrainStatusSnapshot> {
        let _ = self.force_flush(now_ms)?;
        self.auto_trainer.read().run_training_sync(now_ms)
    }

    /// 接收新一轮全币池特征快照：严格在同一 `(primary_exchange, symbol)` 维度上结算完整多周期标签。
    pub fn ingest_snapshots(&self, snapshots: &[SymbolFeatureSnapshot], now_ms: i64) {
        if !self.enabled || snapshots.is_empty() {
            return;
        }
        let batch_to_send = {
            let mut g = self.memory.lock();
            g.last_ingested_now_ms = Some(now_ms);
            if g.last_flush_attempt_ms == 0 {
                g.last_flush_attempt_ms = now_ms;
            }
            if g.last_stale_sweep_ms == 0 {
                g.last_stale_sweep_ms = now_ms;
            }
            self.settle_and_enqueue_locked(&mut g, snapshots, now_ms);
            let idle_due = !g.ready_rows.is_empty()
                && now_ms.saturating_sub(g.last_flush_attempt_ms) >= MAX_FLUSH_IDLE_MS;
            if g.ready_rows.len() >= self.flush_batch_rows || idle_due {
                g.last_flush_attempt_ms = now_ms;
                Some(std::mem::take(&mut g.ready_rows))
            } else {
                None
            }
        };

        if let Some(rows) = batch_to_send {
            self.enqueue_batch_nonblocking(rows, now_ms);
        }
    }

    fn enqueue_batch_nonblocking(&self, rows: Vec<LabeledFeatureRow>, now_ms: i64) {
        let Some(ref handle) = self.writer_handle else {
            return;
        };
        let row_cnt = rows.len() as u64;
        if let Err(err) = handle
            .tx
            .try_send(BackgroundWriterCmd::WriteBatch { rows, now_ms })
        {
            handle.dropped_batches.fetch_add(1, Ordering::Relaxed);
            handle.dropped_rows.fetch_add(row_cnt, Ordering::Relaxed);
            if matches!(err, TrySendError::Disconnected(_)) {
                warn!(rows = row_cnt, "后台 Parquet 写盘线程已关闭，丢弃特征批次");
            }
        }
    }

    /// 同步屏障：排空内存中已完成对齐的样本并等待后台线程写盘完成（零文件删除）。
    pub fn flush_sync(&self) -> Result<u64> {
        let now_ms = self
            .memory
            .lock()
            .last_ingested_now_ms
            .unwrap_or_else(|| Utc::now().timestamp_millis());
        let _ = self.force_flush(now_ms)?;
        Ok(self.telemetry.read().flushed_rows_total)
    }

    /// 立即将内存中所有已完成远期收益对齐的样本刷入不可变 `.parquet` 分片并等待后台落盘完成。
    pub fn force_flush(&self, now_ms: i64) -> Result<usize> {
        if !self.enabled {
            return Ok(0);
        }
        let Some(ref handle) = self.writer_handle else {
            return Ok(0);
        };
        let rows = {
            let mut g = self.memory.lock();
            g.last_flush_attempt_ms = now_ms;
            std::mem::take(&mut g.ready_rows)
        };
        let count = rows.len();
        if count > 0 {
            handle
                .tx
                .send(BackgroundWriterCmd::WriteBatch { rows, now_ms })
                .map_err(|_| anyhow::anyhow!("Parquet background writer channel closed"))?;
        }
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        handle
            .tx
            .send(BackgroundWriterCmd::FlushSync { ack: ack_tx })
            .map_err(|_| anyhow::anyhow!("Parquet background writer channel closed"))?;
        match ack_rx.recv() {
            Ok(Ok(_total)) => Ok(count),
            Ok(Err(e)) => bail!("background parquet flush failed: {}", e),
            Err(_) => bail!("background parquet flush barrier dropped"),
        }
    }

    /// 生成供管理后台与观测终端展示的列式特征库统计与量化策略验真快照。
    pub fn status_snapshot(
        &self,
        active_symbols_tracked: usize,
        quant_paper_stats: Vec<QuantPaperStrategyStat>,
    ) -> FeatureStoreStatusSnapshot {
        let pending_alignment_rows = {
            let m = self.memory.lock();
            m.total_pending_count + m.ready_rows.len()
        };
        let tel = self.telemetry.read();
        let latest_file_name = tel.files.first().map(|f| f.file_name.clone());
        let ml_auto_train = self
            .auto_trainer
            .read()
            .status_snapshot(tel.flushed_rows_total);
        FeatureStoreStatusSnapshot {
            enabled: self.enabled,
            storage_dir: self.storage_dir.to_string_lossy().to_string(),
            sample_interval_secs: (FEATURE_SAMPLE_INTERVAL_MS / 1000) as u64,
            label_horizon_secs: (self.horizon_15m_ms / 1000).max(1) as u64,
            feature_columns_count: FEATURE_COLUMNS.len(),
            active_symbols_tracked,
            pending_alignment_rows,
            matured_rows_flushed_total: tel.flushed_rows_total,
            parquet_files_count: tel.files.len(),
            total_disk_bytes: tel.total_disk_bytes,
            latest_file_name,
            last_flush_at_ms: tel.last_flush_at_ms,
            files: tel.files.clone(),
            quant_paper_stats,
            ml_auto_train,
        }
    }

    /// 安全读取指定 `features_*.parquet` 文件字节（严格拦截路径穿越字符）。
    pub fn read_parquet_file_bytes(&self, file_name: &str) -> Result<Vec<u8>> {
        if !is_safe_parquet_filename(file_name) {
            bail!("非法 Parquet 文件名");
        }
        let full_path = self.storage_dir.join(file_name);
        if !full_path.is_file() {
            bail!("指定的 Parquet 特征文件不存在");
        }
        Ok(fs::read(full_path)?)
    }

    /// 返回特征存储保留天数配置。
    pub fn retention_days(&self) -> u64 {
        self.retention_days
    }

    /// 返回特征存储根目录路径。
    pub fn storage_dir(&self) -> &Path {
        &self.storage_dir
    }

    /// 将每笔实盘/模拟执行回报异步追加写入 `trade_outcomes_YYYY-MM-DD.jsonl`。
    pub fn append_trade_outcome_record(&self, record: &serde_json::Value, now_ms: i64) {
        if !self.enabled {
            return;
        }
        let Some(ref handle) = self.writer_handle else {
            return;
        };
        let Ok(mut line) = serde_json::to_vec(record) else {
            return;
        };
        line.push(b'\n');
        let _ = handle
            .tx
            .try_send(BackgroundWriterCmd::WriteTradeOutcome { line, now_ms });
    }

    fn settle_and_enqueue_locked(
        &self,
        g: &mut AlignmentMemoryState,
        snapshots: &[SymbolFeatureSnapshot],
        now_ms: i64,
    ) {
        let h30s = (self.horizon_1m_ms / 2).max(25);
        for cur in snapshots {
            // 若该币种的主参考交易所发生切换，立即废除旧主所尚未对齐完的待定队列，阻断跨所断档混算
            if let Some(prev_ex) = g
                .active_primary_by_symbol
                .insert(cur.symbol.clone(), cur.primary_exchange)
            {
                if prev_ex != cur.primary_exchange {
                    if let Some(removed) =
                        g.pending_by_market.remove(&(prev_ex, cur.symbol.clone()))
                    {
                        g.total_pending_count =
                            g.total_pending_count.saturating_sub(removed.len());
                    }
                }
            }

            let market_key = (cur.primary_exchange, cur.symbol.clone());
            if let Some(queue) = g.pending_by_market.get_mut(&market_key) {
                let prev_len = queue.len();
                Self::settle_market_queue(
                    queue,
                    cur,
                    (h30s, self.horizon_1m_ms, self.horizon_5m_ms, self.horizon_15m_ms),
                    now_ms,
                    &mut g.ready_rows,
                );
                g.total_pending_count = g
                    .total_pending_count
                    .saturating_add(queue.len())
                    .saturating_sub(prev_len);
            }

            if cur.bars_count < self.min_warmup_bars {
                continue;
            }
            if !g.pending_by_market.contains_key(&market_key)
                && g.pending_by_market.len() >= MAX_TRACKED_PENDING_MARKETS
            {
                continue;
            }
            let queue = g
                .pending_by_market
                .entry(market_key)
                .or_insert_with(|| VecDeque::with_capacity(64));
            if queue.len() >= MAX_PENDING_PER_MARKET {
                queue.pop_front();
                g.total_pending_count = g.total_pending_count.saturating_sub(1);
            }
            queue.push_back(PendingObservation {
                max_mid_seen: cur.mid_price_usd,
                min_mid_seen: cur.mid_price_usd,
                min_ask_seen_5m: f64::INFINITY,
                snap: cur.clone(),
                fwd_ret_30s: None,
                fwd_ret_1m: None,
                net_long_1m: None,
                net_short_1m: None,
                fwd_ret_5m: None,
                net_long_5m: None,
                net_short_5m: None,
                maker_net_long_5m: None,
            });
            g.total_pending_count += 1;
        }

        if now_ms.saturating_sub(g.last_stale_sweep_ms) >= EXPIRED_GRACE_MS {
            g.last_stale_sweep_ms = now_ms;
            let max_age = self.horizon_15m_ms + EXPIRED_GRACE_MS;
            let mut total = 0usize;
            g.pending_by_market.retain(|_, q| {
                while q
                    .front()
                    .is_some_and(|obs| now_ms.saturating_sub(obs.snap.timestamp_ms) > max_age)
                {
                    q.pop_front();
                }
                total += q.len();
                !q.is_empty()
            });
            g.total_pending_count = total;
        }
    }

    fn settle_market_queue(
        queue: &mut VecDeque<PendingObservation>,
        cur: &SymbolFeatureSnapshot,
        horizons: (i64, i64, i64, i64),
        now_ms: i64,
        ready_rows: &mut Vec<LabeledFeatureRow>,
    ) {
        if cur.best_bid <= 0.0 || cur.best_ask <= 0.0 || cur.mid_price_usd <= 0.0 {
            return;
        }
        let (h30s, h1m, h5m, h15m) = horizons;
        let max_jitter = MAX_HORIZON_SAMPLE_JITTER_MS;
        let count = queue.len();
        for _ in 0..count {
            let Some(mut obs) = queue.pop_front() else {
                break;
            };
            // 二次防御断言：确保远期结算快照严格来自同一交易所与同一币对
            if obs.snap.primary_exchange != cur.primary_exchange || obs.snap.symbol != cur.symbol {
                continue;
            }
            let elapsed = now_ms.saturating_sub(obs.snap.timestamp_ms);
            if elapsed <= 0 {
                queue.push_back(obs);
                continue;
            }
            obs.max_mid_seen = obs.max_mid_seen.max(cur.mid_price_usd);
            obs.min_mid_seen = obs.min_mid_seen.min(cur.mid_price_usd);
            if elapsed <= h5m + max_jitter {
                obs.min_ask_seen_5m = obs.min_ask_seen_5m.min(cur.best_ask);
            }

            let t0_mid = obs.snap.mid_price_usd.max(1e-9);
            let cur_ret = ((cur.mid_price_usd - t0_mid) / t0_mid) * 10_000.0;

            if obs.fwd_ret_30s.is_none()
                && elapsed >= h30s
                && elapsed <= h30s + max_jitter
                && elapsed < h15m
            {
                obs.fwd_ret_30s = Some(cur_ret);
            }
            if obs.fwd_ret_1m.is_none()
                && elapsed >= h1m
                && elapsed <= h1m + max_jitter
                && elapsed < h15m
            {
                let (nl, ns) = compute_taker_net_returns(&obs.snap, cur, cur_ret);
                obs.fwd_ret_1m = Some(cur_ret);
                obs.net_long_1m = Some(nl);
                obs.net_short_1m = Some(ns);
            }
            if obs.fwd_ret_5m.is_none()
                && elapsed >= h5m
                && elapsed <= h5m + max_jitter
                && elapsed < h15m
            {
                let (nl, ns) = compute_taker_net_returns(&obs.snap, cur, cur_ret);
                let maker_long =
                    compute_strict_trade_through_maker_long_return(&obs.snap, cur, obs.min_ask_seen_5m);
                obs.fwd_ret_5m = Some(cur_ret);
                obs.net_long_5m = Some(nl);
                obs.net_short_5m = Some(ns);
                obs.maker_net_long_5m = Some(maker_long);
            }

            if elapsed >= h15m {
                // 若 15m 到期点超龄断流，或任一前置中间周期（30s/1m/5m）缺失样本，严格丢弃该残缺样本，绝不用未来 15m 收益做线性插值回填！
                if elapsed <= h15m + max_jitter * 2 {
                    if let Some(row) = try_build_complete_labeled_row(&obs, cur, cur_ret) {
                        ready_rows.push(row);
                    }
                }
            } else {
                queue.push_back(obs);
            }
        }
    }
}

fn spawn_parquet_writer_worker(
    rx: Receiver<BackgroundWriterCmd>,
    storage_dir: PathBuf,
    retention_days: u64,
    telemetry: Arc<RwLock<PersistedLakeTelemetry>>,
    auto_trainer: Arc<RwLock<QuantAutoTrainer>>,
) {
    let _ = std::thread::Builder::new()
        .name("arb-parquet-lake-writer".to_string())
        .spawn(move || {
            let mut cursor = ActiveParquetDayCursor::default();
            let mut active_stream_day: Option<String> = None;

            while let Ok(cmd) = rx.recv() {
                match cmd {
                    BackgroundWriterCmd::WriteBatch { rows, now_ms } => {
                        if rows.is_empty() {
                            continue;
                        }
                        if let Err(err) = process_background_batch(
                            &storage_dir,
                            retention_days,
                            &mut cursor,
                            &mut active_stream_day,
                            &rows,
                            now_ms,
                            &telemetry,
                            &auto_trainer,
                        ) {
                            warn!(error = %err, rows = rows.len(), "后台线程写 Parquet 分片失败");
                        }
                    }
                    BackgroundWriterCmd::WriteTradeOutcome { line, now_ms } => {
                        write_trade_outcome_line(&storage_dir, &line, now_ms);
                    }
                    BackgroundWriterCmd::FlushSync { ack } => {
                        let (files, bytes, total_rows) = scan_parquet_dir(&storage_dir);
                        {
                            let mut tel = telemetry.write();
                            tel.files = files;
                            tel.total_disk_bytes = bytes;
                            tel.flushed_rows_total = total_rows;
                        }
                        let _ = ack.send(Ok(total_rows));
                    }
                }
            }
        });
}

#[allow(clippy::too_many_arguments)]
fn process_background_batch(
    storage_dir: &Path,
    retention_days: u64,
    cursor: &mut ActiveParquetDayCursor,
    active_stream_day: &mut Option<String>,
    rows: &[LabeledFeatureRow],
    now_ms: i64,
    telemetry: &Arc<RwLock<PersistedLakeTelemetry>>,
    auto_trainer: &Arc<RwLock<QuantAutoTrainer>>,
) -> Result<()> {
    let stream_event_ts_ms = rows
        .iter()
        .map(|r| r.timestamp_ms)
        .max()
        .unwrap_or(now_ms)
        .max(now_ms);
    let day_key = format_event_utc_day(stream_event_ts_ms)?;
    let part_path = append_rows_to_daily_parquet(storage_dir, &day_key, 0, cursor, rows)?;
    let size_bytes = fs::metadata(&part_path).map_or(0, |m| m.len());
    let rows_count = inspect_parquet_file_rows(&part_path).map_or(rows.len() as u64, |(r, _)| r);
    let file_name = part_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_string();

    // 仅在持续写入流跨越新 UTC 自然日轮转时，按流自身事件时钟清理超期历史分片（启动首日仅只读建档，绝不按墙钟删历史回放文件）
    let rotated_to_newer_day = active_stream_day
        .as_ref()
        .is_some_and(|prev_day| day_key > *prev_day);
    if active_stream_day.as_ref() != Some(&day_key) {
        *active_stream_day = Some(day_key);
    }

    let flushed_total = if rotated_to_newer_day {
        let (files, total_bytes, total_rows) =
            scan_and_prune_parquet_dir(storage_dir, retention_days, stream_event_ts_ms);
        let mut tel = telemetry.write();
        tel.files = files;
        tel.total_disk_bytes = total_bytes;
        tel.flushed_rows_total = total_rows;
        tel.last_flush_at_ms = Some(stream_event_ts_ms);
        total_rows
    } else {
        let mut tel = telemetry.write();
        tel.total_disk_bytes += size_bytes;
        tel.flushed_rows_total += rows_count;
        tel.last_flush_at_ms = Some(stream_event_ts_ms);
        tel.files.insert(
            0,
            ParquetFileEntry {
                file_name,
                size_bytes,
                rows_count,
                modified_at_ms: stream_event_ts_ms,
            },
        );
        tel.flushed_rows_total
    };

    auto_trainer
        .read()
        .maybe_schedule_background_train(flushed_total, stream_event_ts_ms);
    Ok(())
}

fn format_event_utc_day(event_ts_ms: i64) -> Result<String> {
    let Some(dt) = Utc.timestamp_millis_opt(event_ts_ms).single() else {
        bail!("invalid stream event timestamp_ms {}", event_ts_ms);
    };
    Ok(dt.format("%Y-%m-%d").to_string())
}

fn write_trade_outcome_line(storage_dir: &Path, line: &[u8], now_ms: i64) {
    let Ok(day_key) = format_event_utc_day(now_ms) else {
        return;
    };
    let path = storage_dir.join(format!("trade_outcomes_{}.jsonl", day_key));
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = f.write_all(line);
    }
}

/// 校验请求下载的 Parquet 文件名是否为单段合法 `features_*.parquet` 名称。
pub fn is_safe_parquet_filename(name: &str) -> bool {
    let trimmed = name.trim();
    trimmed.starts_with("features_")
        && trimmed.ends_with(".parquet")
        && !trimmed.contains('/')
        && !trimmed.contains('\\')
        && !trimmed.contains("..")
        && trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

fn compute_taker_net_returns(
    s: &SymbolFeatureSnapshot,
    cur: &SymbolFeatureSnapshot,
    fallback_mid_ret_bps: f32,
) -> (f32, f32) {
    let round_trip_taker_bps = 2.0 * s.perp_taker_fee_bps;
    let raw_long_bps = if s.best_ask > 0.0 {
        (((cur.best_bid - s.best_ask) / s.best_ask) * 10_000.0) as f32
    } else {
        fallback_mid_ret_bps
    };
    let raw_short_bps = if s.best_bid > 0.0 {
        (((s.best_bid - cur.best_ask) / s.best_bid) * 10_000.0) as f32
    } else {
        -fallback_mid_ret_bps
    };
    (
        raw_long_bps - round_trip_taker_bps,
        raw_short_bps - round_trip_taker_bps,
    )
}

/// 被动买单远期 5m 净收益标签：仅当 `(t0, t0 + 5m]` 内真实发生对手盘卖一价严格击穿入场买一价（`min_ask_seen_5m < s.best_bid`）时才计为成交，否则严格返回 `0.0`（踏空未成交）。
fn compute_strict_trade_through_maker_long_return(
    s: &SymbolFeatureSnapshot,
    cur: &SymbolFeatureSnapshot,
    min_ask_seen_5m: f64,
) -> f32 {
    if s.best_bid <= 0.0 || !(min_ask_seen_5m < s.best_bid) {
        return 0.0;
    }
    let maker_plus_taker_bps = 1.5 + s.perp_taker_fee_bps;
    let raw_bps = (((cur.best_bid - s.best_bid) / s.best_bid) * 10_000.0) as f32;
    raw_bps - maker_plus_taker_bps
}

/// 仅当 `30s`、`1m`、`5m` 与 `15m` 四个因果采样点全部真实命中同一 `(primary_exchange, symbol)` 时构造入湖样本；任一周期缺失立即返回 `None`（零未来线性插值）。
fn try_build_complete_labeled_row(
    obs: &PendingObservation,
    cur: &SymbolFeatureSnapshot,
    fwd_ret_15m_bps: f32,
) -> Option<LabeledFeatureRow> {
    let fwd_ret_30s_bps = obs.fwd_ret_30s?;
    let fwd_ret_1m_bps = obs.fwd_ret_1m?;
    let net_long_1m_bps = obs.net_long_1m?;
    let net_short_1m_bps = obs.net_short_1m?;
    let fwd_ret_5m_bps = obs.fwd_ret_5m?;
    let net_long_5m_bps = obs.net_long_5m?;
    let net_short_5m_bps = obs.net_short_5m?;
    let maker_net_long_5m_bps = obs.maker_net_long_5m?;

    let s = &obs.snap;
    let t0_mid = s.mid_price_usd.max(1e-9);
    let (net_long_15m, net_short_15m) = compute_taker_net_returns(s, cur, fwd_ret_15m_bps);
    let max_up_bps = (((obs.max_mid_seen - t0_mid) / t0_mid) * 10_000.0).max(0.0);
    let max_down_bps = (((obs.min_mid_seen - t0_mid) / t0_mid) * 10_000.0).min(0.0);

    Some(LabeledFeatureRow {
        timestamp_ms: s.timestamp_ms,
        symbol: s.symbol.clone(),
        primary_exchange: s.primary_exchange.as_str().to_string(),
        mid_price_usd: s.mid_price_usd,
        spread_bps: s.spread_bps,
        obi_top1: s.obi_top1,
        obi_top5: s.obi_top5,
        obi_top10: s.obi_top10,
        book_pressure_bps: s.book_pressure_bps,
        depth_top5_usd_log: s.depth_top5_usd_log,
        ret_15s_bps: s.ret_15s_bps,
        ret_1m_bps: s.ret_1m_bps,
        ret_5m_bps: s.ret_5m_bps,
        ret_15m_bps: s.ret_15m_bps,
        realized_vol_5m_bps: s.realized_vol_5m_bps,
        zscore_5m: s.zscore_5m,
        xs_momentum_rank: s.xs_momentum_rank,
        lead_lag_div_bps: s.lead_lag_div_bps,
        spot_perp_basis_bps: s.spot_perp_basis_bps,
        funding_rate_bps: s.funding_rate_bps,
        cross_funding_spread_bps: s.cross_funding_spread_bps,
        fwd_ret_1m_bps,
        fwd_ret_5m_bps,
        fwd_ret_15m_bps,
        net_long_15m_bps: net_long_15m,
        net_short_15m_bps: net_short_15m,
        ofi_top1_norm: s.ofi_top1_norm,
        ofi_top5_norm: s.ofi_top5_norm,
        vamp_pressure_bps: s.vamp_pressure_bps,
        book_slope_asymmetry: s.book_slope_asymmetry,
        depth_top10_usd_log: s.depth_top10_usd_log,
        quote_intensity_log: s.quote_intensity_log,
        hl_vs_binance_basis_bps: s.hl_vs_binance_basis_bps,
        hl_vs_binance_zscore: s.hl_vs_binance_zscore,
        btc_lead_ret_1m_bps: s.btc_lead_ret_1m_bps,
        minutes_to_next_funding: s.minutes_to_next_funding,
        minutes_since_last_funding: s.minutes_since_last_funding,
        hl_oi_change_1m_pct: s.hl_oi_change_1m_pct,
        hl_oi_change_5m_pct: s.hl_oi_change_5m_pct,
        hl_oracle_premium_bps: s.hl_oracle_premium_bps,
        hl_hourly_funding_bps: s.hl_hourly_funding_bps,
        hl_impact_spread_bps: s.hl_impact_spread_bps,
        fwd_ret_30s_bps,
        net_long_1m_bps,
        net_short_1m_bps,
        net_long_5m_bps,
        net_short_5m_bps,
        maker_net_long_5m_bps,
        fwd_max_up_15m_bps: max_up_bps,
        fwd_max_down_15m_bps: max_down_bps,
    })
}
