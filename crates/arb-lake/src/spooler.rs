//! 无锁冷路径列式封片器（`MarketTapeSpooler`）：
//! 1. 热路径仅通过有界 `sync_channel::try_send` 非阻塞投递，队列满仅递增原子丢帧计数，零锁阻塞、零反压；
//! 2. 多档 L2 深度全录；纯 1 档 BBO 按 `bbo_min_interval_ms`（默认 50ms）或买一/卖一价变动即时触发录制；
//! 3. 后台专用线程按时间/行数阈值写 `*.parquet.tmp` -> `close()` 完成 `PAR1` Footer -> 原子 `rename` 封闭分片。

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use dashmap::DashMap;
use parking_lot::Mutex;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use rust_decimal::Decimal;
use tracing::warn;

use arb_types::{
    ExchangeId, ExecutionReport, FundingRateTick, InstrumentType, LakeDatasetKind,
    OnchainPerpTelemetry, OrderBookSnapshot,
};

use crate::schema::{
    build_market_aux_schema, build_orderbook_l2_schema, build_trade_outcomes_schema,
    encode_market_aux_batch, encode_orderbook_batch, encode_trade_outcomes_batch, MarketAuxTapeRow,
    OrderBookTapeRow, TradeOutcomeTapeRow,
};

const CREATED_BY: &str = "ArbitrageOS arb-lake Fixed-Point Parquet Spooler";
const DEFAULT_CHANNEL_CAPACITY: usize = 32_768;
const DEFAULT_OB_BATCH_ROWS: usize = 32_768;
const DEFAULT_OB_SEAL_MS: i64 = 300_000;
const DEFAULT_AUX_BATCH_ROWS: usize = 16_384;
const DEFAULT_AUX_SEAL_MS: i64 = 900_000;
const DEFAULT_OUTCOMES_BATCH_ROWS: usize = 8_192;
const DEFAULT_OUTCOMES_SEAL_MS: i64 = 3_600_000;
const NUM_BBO_VENUE_INSTRUMENT_SLOTS: usize = 12;
const MAX_BBO_SYMBOLS_PER_SLOT: usize = 4_096;
const WRITE_RETRY_BACKOFF: Duration = Duration::from_millis(500);

#[inline]
const fn bbo_venue_instrument_slot(ex: ExchangeId, inst: InstrumentType) -> usize {
    let v = match ex {
        ExchangeId::Binance => 0,
        ExchangeId::Okx => 1,
        ExchangeId::Bybit => 2,
        ExchangeId::Astralx => 3,
        ExchangeId::Hotcoin => 4,
        ExchangeId::Hyperliquid => 5,
    };
    let i = match inst {
        InstrumentType::Spot => 0,
        InstrumentType::Perp => 1,
    };
    v * 2 + i
}

/// 封片器初始化配置（收敛入参个数，统一管理地域、节流与批次阈值）。
#[derive(Debug, Clone)]
pub struct SpoolerConfig {
    pub spool_dir: PathBuf,
    pub node_id: String,
    pub region: String,
    pub bbo_min_interval_ms: i64,
    pub orderbook_batch_rows: usize,
    pub orderbook_seal_interval_ms: i64,
    pub aux_batch_rows: usize,
    pub aux_seal_interval_ms: i64,
    pub outcomes_batch_rows: usize,
    pub outcomes_seal_interval_ms: i64,
}

impl SpoolerConfig {
    /// 构建面向生产环境的默认封片配置（Top-10 深度全录 + 50ms/跳变 BBO 录制）。
    pub fn production(spool_dir: PathBuf, node_id: String, region: String) -> Self {
        Self {
            spool_dir,
            node_id,
            region,
            bbo_min_interval_ms: 50,
            orderbook_batch_rows: DEFAULT_OB_BATCH_ROWS,
            orderbook_seal_interval_ms: DEFAULT_OB_SEAL_MS,
            aux_batch_rows: DEFAULT_AUX_BATCH_ROWS,
            aux_seal_interval_ms: DEFAULT_AUX_SEAL_MS,
            outcomes_batch_rows: DEFAULT_OUTCOMES_BATCH_ROWS,
            outcomes_seal_interval_ms: DEFAULT_OUTCOMES_SEAL_MS,
        }
    }
}

#[derive(Clone, Copy)]
struct LastBboMark {
    last_recv_us: i64,
    best_bid: Decimal,
    best_ask: Decimal,
}

#[allow(clippy::large_enum_variant)]
enum SpoolCmd {
    Orderbook(OrderBookTapeRow),
    MarketAux(MarketAuxTapeRow),
    TradeOutcome(TradeOutcomeTapeRow),
    SealAll {
        ack: SyncSender<Result<usize, String>>,
    },
}

/// 专职低开销盘口、辅助微观流与成交归档无锁写盘器。
#[derive(Clone)]
pub struct MarketTapeSpooler {
    cfg: Arc<SpoolerConfig>,
    tx: SyncSender<SpoolCmd>,
    /// 12 槽 `(ExchangeId, InstrumentType)` × 分片无锁 `DashMap<Box<str>, LastBboMark>`：热路径按 `&str` 零分配无全局锁查询。
    bbo_throttle: Arc<[DashMap<Box<str>, LastBboMark>; NUM_BBO_VENUE_INSTRUMENT_SLOTS]>,
    tape_paused: Arc<AtomicBool>,
    recorded_books: Arc<AtomicU64>,
    dropped_frames: Arc<AtomicU64>,
    sealed_files_total: Arc<AtomicU64>,
    worker_thread: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl MarketTapeSpooler {
    /// 创建并启动后台专用冷写盘线程（自动创建数据集子目录）。
    pub fn start(cfg: SpoolerConfig) -> Result<Self> {
        for ds in [
            LakeDatasetKind::OrderbookL2,
            LakeDatasetKind::MarketAux,
            LakeDatasetKind::TradeOutcomes,
        ] {
            fs::create_dir_all(cfg.spool_dir.join(ds.as_str()))
                .with_context(|| format!("create spool dataset dir {}", ds.as_str()))?;
        }
        let cfg_arc = Arc::new(cfg);
        let (tx, rx) = mpsc::sync_channel::<SpoolCmd>(DEFAULT_CHANNEL_CAPACITY);
        let sealed_files_total = Arc::new(AtomicU64::new(0));
        let dropped_frames = Arc::new(AtomicU64::new(0));
        let worker_cfg = Arc::clone(&cfg_arc);
        let worker_sealed = Arc::clone(&sealed_files_total);
        let worker_dropped = Arc::clone(&dropped_frames);
        let handle = std::thread::Builder::new()
            .name("arb-lake-spooler".to_string())
            .spawn(move || run_spool_writer_loop(rx, worker_cfg, worker_sealed, worker_dropped))
            .context("spawn arb-lake-spooler thread")?;

        Ok(Self {
            cfg: cfg_arc,
            tx,
            bbo_throttle: Arc::new(std::array::from_fn(|_| {
                DashMap::with_capacity(64)
            })),
            tape_paused: Arc::new(AtomicBool::new(false)),
            recorded_books: Arc::new(AtomicU64::new(0)),
            dropped_frames,
            sealed_files_total,
            worker_thread: Arc::new(Mutex::new(Some(handle))),
        })
    }

    /// 控制是否因本地磁盘达 `>= 85%` 高水位暂停 `orderbook_l2` 写盘。
    pub fn set_orderbook_tape_paused(&self, paused: bool) {
        self.tape_paused.store(paused, Ordering::Release);
    }

    /// 查询当前是否处于磁盘高水位暂停录制态。
    pub fn is_orderbook_tape_paused(&self) -> bool {
        self.tape_paused.load(Ordering::Acquire)
    }

    /// 返回累计成功入队的盘口帧总数。
    pub fn recorded_book_frames_total(&self) -> u64 {
        self.recorded_books.load(Ordering::Relaxed)
    }

    /// 返回因通道满或数据非法丢弃的总帧数。
    pub fn dropped_tape_frames_total(&self) -> u64 {
        self.dropped_frames.load(Ordering::Relaxed)
    }

    /// 返回累计原子封口生成的不可变 Parquet 分片数。
    pub fn sealed_files_total(&self) -> u64 {
        self.sealed_files_total.load(Ordering::Relaxed)
    }

    /// 返回 Spool 根目录路径。
    pub fn spool_dir(&self) -> &Path {
        &self.cfg.spool_dir
    }

    /// 非阻塞尝试录制一帧盘口快照（高水位暂停态直接跳过；多档深度全录，1 档 BBO 按 50ms 或价变触发）。
    pub fn try_record_orderbook(&self, book: &OrderBookSnapshot, recv_ts_us: i64) -> bool {
        if self.tape_paused.load(Ordering::Acquire) {
            return false;
        }
        let is_multi_level = book.bids.len() >= 5 && book.asks.len() >= 5;
        if !is_multi_level && !self.should_emit_bbo(book, recv_ts_us) {
            return false;
        }
        let Ok(row) = OrderBookTapeRow::from_snapshot(book, recv_ts_us) else {
            self.dropped_frames.fetch_add(1, Ordering::Relaxed);
            return false;
        };
        if self.tx.try_send(SpoolCmd::Orderbook(row)).is_err() {
            self.dropped_frames.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        self.recorded_books.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// 非阻塞录制一条资金费率快照。
    pub fn try_record_funding(&self, tick: &FundingRateTick, recv_ts_ms: i64) -> bool {
        let Ok(row) = MarketAuxTapeRow::from_funding(tick, recv_ts_ms) else {
            self.dropped_frames.fetch_add(1, Ordering::Relaxed);
            return false;
        };
        if self.tx.try_send(SpoolCmd::MarketAux(row)).is_err() {
            self.dropped_frames.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// 非阻塞录制一条 Hyperliquid 链上永续遥测快照。
    pub fn try_record_onchain(&self, tel: &OnchainPerpTelemetry, recv_ts_ms: i64) -> bool {
        let Ok(row) = MarketAuxTapeRow::from_onchain(tel, recv_ts_ms) else {
            self.dropped_frames.fetch_add(1, Ordering::Relaxed);
            return false;
        };
        if self.tx.try_send(SpoolCmd::MarketAux(row)).is_err() {
            self.dropped_frames.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// 非阻塞录制一条汇聚自执行集群的强类型成交归档行。
    pub fn try_record_execution_outcome(&self, node_id: &str, report: &ExecutionReport) -> bool {
        let Ok(row) = TradeOutcomeTapeRow::from_report(node_id, report) else {
            self.dropped_frames.fetch_add(1, Ordering::Relaxed);
            return false;
        };
        if self.tx.try_send(SpoolCmd::TradeOutcome(row)).is_err() {
            self.dropped_frames.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// 同步屏障：立即将全部内存缓冲强制写盘并原子封口为不可变 Parquet 文件（供优雅停机与确定性测试调用）。
    pub fn flush_and_seal_all(&self) -> Result<usize> {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.tx
            .send(SpoolCmd::SealAll { ack: ack_tx })
            .map_err(|_| anyhow::anyhow!("arb-lake-spooler channel closed"))?;
        match ack_rx.recv() {
            Ok(Ok(count)) => Ok(count),
            Ok(Err(e)) => Err(anyhow::anyhow!("spool seal failed: {e}")),
            Err(_) => Err(anyhow::anyhow!("spool seal barrier dropped")),
        }
    }

    /// 分片无锁、热路径零 `String` 堆分配判定 1 档 BBO 是否满足发射间隔或发生最优价跳变。
    fn should_emit_bbo(&self, book: &OrderBookSnapshot, recv_ts_us: i64) -> bool {
        let (Some(bid), Some(ask)) = (book.bids.first(), book.asks.first()) else {
            return false;
        };
        let min_gap_us = self.cfg.bbo_min_interval_ms.max(0) * 1_000;
        let slot = &self.bbo_throttle[bbo_venue_instrument_slot(book.exchange, book.instrument)];
        if let Some(mut prev) = slot.get_mut(book.symbol.as_str()) {
            let price_changed = prev.best_bid != bid.price || prev.best_ask != ask.price;
            let gap_elapsed = recv_ts_us.saturating_sub(prev.last_recv_us) >= min_gap_us;
            if min_gap_us > 0 && !price_changed && !gap_elapsed {
                return false;
            }
            *prev = LastBboMark {
                last_recv_us: recv_ts_us,
                best_bid: bid.price,
                best_ask: ask.price,
            };
            return true;
        }
        if slot.len() < MAX_BBO_SYMBOLS_PER_SLOT {
            slot.insert(
                Box::<str>::from(book.symbol.as_str()),
                LastBboMark {
                    last_recv_us: recv_ts_us,
                    best_bid: bid.price,
                    best_ask: ask.price,
                },
            );
        }
        true
    }
}

struct SpoolBuffers {
    ob_rows: Vec<OrderBookTapeRow>,
    ob_first_ms: i64,
    ob_retry_after: Option<Instant>,
    aux_rows: Vec<MarketAuxTapeRow>,
    aux_first_ms: i64,
    aux_retry_after: Option<Instant>,
    outcome_rows: Vec<TradeOutcomeTapeRow>,
    outcome_first_ms: i64,
    outcome_retry_after: Option<Instant>,
}

impl SpoolBuffers {
    fn new(cfg: &SpoolerConfig) -> Self {
        Self {
            ob_rows: Vec::with_capacity(cfg.orderbook_batch_rows.min(4_096)),
            ob_first_ms: 0,
            ob_retry_after: None,
            aux_rows: Vec::with_capacity(cfg.aux_batch_rows.min(2_048)),
            aux_first_ms: 0,
            aux_retry_after: None,
            outcome_rows: Vec::with_capacity(cfg.outcomes_batch_rows.min(1_024)),
            outcome_first_ms: 0,
            outcome_retry_after: None,
        }
    }

    fn seal_all(
        &mut self,
        cfg: &SpoolerConfig,
        ob_schema: &Arc<Schema>,
        aux_schema: &Arc<Schema>,
        out_schema: &Arc<Schema>,
        sealed_counter: &AtomicU64,
    ) -> Result<usize> {
        let mut count = 0usize;
        if !self.ob_rows.is_empty() {
            seal_orderbook_rows(cfg, ob_schema, &mut self.ob_rows, sealed_counter)?;
            self.ob_first_ms = 0;
            self.ob_retry_after = None;
            count += 1;
        }
        if !self.aux_rows.is_empty() {
            seal_aux_rows(cfg, aux_schema, &mut self.aux_rows, sealed_counter)?;
            self.aux_first_ms = 0;
            self.aux_retry_after = None;
            count += 1;
        }
        if !self.outcome_rows.is_empty() {
            seal_outcome_rows(cfg, out_schema, &mut self.outcome_rows, sealed_counter)?;
            self.outcome_first_ms = 0;
            self.outcome_retry_after = None;
            count += 1;
        }
        Ok(count)
    }
}

fn cap_retained_retry_buffer<T>(rows: &mut Vec<T>, batch_rows: usize, dropped_counter: &AtomicU64) {
    let max_retained = batch_rows.max(1).saturating_mul(4).max(64);
    if rows.len() > max_retained {
        let excess = rows.len() - max_retained;
        rows.drain(0..excess);
        dropped_counter.fetch_add(excess as u64, Ordering::Relaxed);
    }
}

fn run_spool_writer_loop(
    rx: Receiver<SpoolCmd>,
    cfg: Arc<SpoolerConfig>,
    sealed_counter: Arc<AtomicU64>,
    dropped_counter: Arc<AtomicU64>,
) {
    let ob_schema = build_orderbook_l2_schema();
    let aux_schema = build_market_aux_schema();
    let out_schema = build_trade_outcomes_schema();
    let mut bufs = SpoolBuffers::new(&cfg);

    while let Ok(cmd) = rx.recv() {
        match cmd {
            SpoolCmd::Orderbook(row) => {
                let ts_ms = row.exch_ts_ms;
                if bufs.ob_rows.is_empty() {
                    bufs.ob_first_ms = ts_ms;
                }
                bufs.ob_rows.push(row);
                cap_retained_retry_buffer(&mut bufs.ob_rows, cfg.orderbook_batch_rows, &dropped_counter);
                let due = bufs.ob_rows.len() >= cfg.orderbook_batch_rows
                    || ts_ms.saturating_sub(bufs.ob_first_ms) >= cfg.orderbook_seal_interval_ms;
                let backoff_ready = bufs
                    .ob_retry_after
                    .is_none_or(|deadline| Instant::now() >= deadline);
                if due && backoff_ready {
                    match seal_orderbook_rows(&cfg, &ob_schema, &mut bufs.ob_rows, &sealed_counter)
                    {
                        Ok(()) => {
                            bufs.ob_first_ms = 0;
                            bufs.ob_retry_after = None;
                        }
                        Err(err) => {
                            bufs.ob_first_ms =
                                bufs.ob_rows.first().map_or(0, |first| first.exch_ts_ms);
                            bufs.ob_retry_after = Some(Instant::now() + WRITE_RETRY_BACKOFF);
                            warn!(
                                retained_rows = bufs.ob_rows.len(),
                                error = %err,
                                "封口 orderbook_l2 Parquet 失败，已完整保留原批次待有界退避后重试"
                            );
                        }
                    }
                }
            }
            SpoolCmd::MarketAux(row) => {
                let ts_ms = row.recv_ts_ms;
                if bufs.aux_rows.is_empty() {
                    bufs.aux_first_ms = ts_ms;
                }
                bufs.aux_rows.push(row);
                cap_retained_retry_buffer(&mut bufs.aux_rows, cfg.aux_batch_rows, &dropped_counter);
                let due = bufs.aux_rows.len() >= cfg.aux_batch_rows
                    || ts_ms.saturating_sub(bufs.aux_first_ms) >= cfg.aux_seal_interval_ms;
                let backoff_ready = bufs
                    .aux_retry_after
                    .is_none_or(|deadline| Instant::now() >= deadline);
                if due && backoff_ready {
                    match seal_aux_rows(&cfg, &aux_schema, &mut bufs.aux_rows, &sealed_counter) {
                        Ok(()) => {
                            bufs.aux_first_ms = 0;
                            bufs.aux_retry_after = None;
                        }
                        Err(err) => {
                            bufs.aux_first_ms =
                                bufs.aux_rows.first().map_or(0, |first| first.recv_ts_ms);
                            bufs.aux_retry_after = Some(Instant::now() + WRITE_RETRY_BACKOFF);
                            warn!(
                                retained_rows = bufs.aux_rows.len(),
                                error = %err,
                                "封口 market_aux Parquet 失败，已完整保留原批次待有界退避后重试"
                            );
                        }
                    }
                }
            }
            SpoolCmd::TradeOutcome(row) => {
                let ts_ms = row.timestamp_ms;
                if bufs.outcome_rows.is_empty() {
                    bufs.outcome_first_ms = ts_ms;
                }
                bufs.outcome_rows.push(row);
                cap_retained_retry_buffer(
                    &mut bufs.outcome_rows,
                    cfg.outcomes_batch_rows,
                    &dropped_counter,
                );
                let due = bufs.outcome_rows.len() >= cfg.outcomes_batch_rows
                    || ts_ms.saturating_sub(bufs.outcome_first_ms) >= cfg.outcomes_seal_interval_ms;
                let backoff_ready = bufs
                    .outcome_retry_after
                    .is_none_or(|deadline| Instant::now() >= deadline);
                if due && backoff_ready {
                    match seal_outcome_rows(
                        &cfg,
                        &out_schema,
                        &mut bufs.outcome_rows,
                        &sealed_counter,
                    ) {
                        Ok(()) => {
                            bufs.outcome_first_ms = 0;
                            bufs.outcome_retry_after = None;
                        }
                        Err(err) => {
                            bufs.outcome_first_ms = bufs
                                .outcome_rows
                                .first()
                                .map_or(0, |first| first.timestamp_ms);
                            bufs.outcome_retry_after = Some(Instant::now() + WRITE_RETRY_BACKOFF);
                            warn!(
                                retained_rows = bufs.outcome_rows.len(),
                                error = %err,
                                "封口 trade_outcomes Parquet 失败，已完整保留原批次待有界退避后重试"
                            );
                        }
                    }
                }
            }
            SpoolCmd::SealAll { ack } => {
                let res = bufs
                    .seal_all(&cfg, &ob_schema, &aux_schema, &out_schema, &sealed_counter)
                    .map_err(|e| e.to_string());
                let _ = ack.send(res);
            }
        }
    }
    if let Err(err) = bufs.seal_all(&cfg, &ob_schema, &aux_schema, &out_schema, &sealed_counter) {
        warn!(error = %err, "arb-lake-spooler 退出排空封片失败");
    }
}

fn seal_orderbook_rows(
    cfg: &SpoolerConfig,
    schema: &Arc<Schema>,
    rows: &mut Vec<OrderBookTapeRow>,
    sealed_counter: &AtomicU64,
) -> Result<()> {
    let start_ms = rows.iter().map(|r| r.exch_ts_ms).min().unwrap_or(0);
    let end_ms = rows.iter().map(|r| r.exch_ts_ms).max().unwrap_or(start_ms);
    let batch = encode_orderbook_batch(schema, rows)?;
    let file_name = format!(
        "sealed_orderbook_l2_{}_{}_{}_{}_{}.parquet",
        cfg.region,
        cfg.node_id,
        start_ms,
        end_ms,
        uuid::Uuid::new_v4().simple()
    );
    let target = cfg
        .spool_dir
        .join(LakeDatasetKind::OrderbookL2.as_str())
        .join(file_name);
    write_parquet_atomically(&target, schema, &batch)?;
    // 严格在落盘、fsync 与原子 rename 全部确认成功后才释放内存缓冲！
    rows.clear();
    sealed_counter.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

fn seal_aux_rows(
    cfg: &SpoolerConfig,
    schema: &Arc<Schema>,
    rows: &mut Vec<MarketAuxTapeRow>,
    sealed_counter: &AtomicU64,
) -> Result<()> {
    let start_ms = rows.iter().map(|r| r.recv_ts_ms).min().unwrap_or(0);
    let end_ms = rows.iter().map(|r| r.recv_ts_ms).max().unwrap_or(start_ms);
    let batch = encode_market_aux_batch(schema, rows)?;
    let file_name = format!(
        "sealed_market_aux_{}_{}_{}_{}_{}.parquet",
        cfg.region,
        cfg.node_id,
        start_ms,
        end_ms,
        uuid::Uuid::new_v4().simple()
    );
    let target = cfg
        .spool_dir
        .join(LakeDatasetKind::MarketAux.as_str())
        .join(file_name);
    write_parquet_atomically(&target, schema, &batch)?;
    rows.clear();
    sealed_counter.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

fn seal_outcome_rows(
    cfg: &SpoolerConfig,
    schema: &Arc<Schema>,
    rows: &mut Vec<TradeOutcomeTapeRow>,
    sealed_counter: &AtomicU64,
) -> Result<()> {
    let start_ms = rows.iter().map(|r| r.timestamp_ms).min().unwrap_or(0);
    let end_ms = rows.iter().map(|r| r.timestamp_ms).max().unwrap_or(start_ms);
    let batch = encode_trade_outcomes_batch(schema, rows)?;
    let file_name = format!(
        "sealed_trade_outcomes_{}_{}_{}_{}_{}.parquet",
        cfg.region,
        cfg.node_id,
        start_ms,
        end_ms,
        uuid::Uuid::new_v4().simple()
    );
    let target = cfg
        .spool_dir
        .join(LakeDatasetKind::TradeOutcomes.as_str())
        .join(file_name);
    write_parquet_atomically(&target, schema, &batch)?;
    rows.clear();
    sealed_counter.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

/// 原子写入 Snappy 压缩 Parquet 文件（写唯一 `*.parquet.*.tmp` -> 关闭 `PAR1` Footer -> `sync_all()` 刷盘确认 -> 原子 `rename`；失败自动清理临时残片）。
pub fn write_parquet_atomically(
    target_path: &Path,
    schema: &Arc<Schema>,
    batch: &RecordBatch,
) -> Result<()> {
    if let Some(parent) = target_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp_path = target_path.with_extension(format!(
        "parquet.{}.tmp",
        uuid::Uuid::new_v4().simple()
    ));
    let res = (|| -> Result<()> {
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_created_by(CREATED_BY.to_string())
            .build();
        let file = File::create(&tmp_path)
            .with_context(|| format!("create temp parquet {}", tmp_path.display()))?;
        let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props))
            .context("init ArrowWriter")?;
        writer.write(batch).context("write Arrow RecordBatch")?;
        let flushed_file = writer.into_inner().context("finalize Parquet footer")?;
        flushed_file
            .sync_all()
            .with_context(|| format!("fsync temp parquet {}", tmp_path.display()))?;
        fs::rename(&tmp_path, target_path)
            .with_context(|| format!("atomic rename parquet to {}", target_path.display()))?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    res
}

impl Drop for MarketTapeSpooler {
    fn drop(&mut self) {
        // 仅当外部不再持有任何克隆（`strong_count == 1`）时排空并回收后台线程；
        // 且绝不在自身 Drop 里调用阻塞 `flush_and_seal_all`（若此时 channel 已关闭则直接跳过，防止自锁）。
        if Arc::strong_count(&self.worker_thread) == 1 {
            if let Some(h) = self.worker_thread.lock().take() {
                // 使用 `try_send` 发送退出封片信号，不等待已销毁线程
                let (ack_tx, _ack_rx) = mpsc::sync_channel(1);
                let _ = self.tx.try_send(SpoolCmd::SealAll { ack: ack_tx });
                drop(h);
            }
        }
    }
}
