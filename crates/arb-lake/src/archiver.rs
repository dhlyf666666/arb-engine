//! 统一数据湖后台归档与碎文件合并器（`LakeArchiver`）：
//! 1. 扫描 `feature_store/features_YYYY-MM-DD_part_*.parquet` 碎文件并按严格行数守恒合并为小时/日大块；
//! 2. 消费已封口 `sealed_*.parquet` 及晋升 GBDT 模型包，按标准 Hive 分区路径上传阿里云 OSS 并执行 CRC64 验签；
//! 3. 维护本地 `.verified_oss_ledger.json` 验签账本，严格遵循“先验签、后淘汰”；
//! 4. 内置三级磁盘水位熔断器（`< 70%` 正常、`70%..85%` 提前回收已验签盘口、`>= 85%` 暂停盘口写盘）。

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use parking_lot::RwLock;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use arb_types::{DiskWatermarkState, LakeArchivedObjectEntry, LakeDatasetKind};

use crate::oss_client::{compute_crc64_ecma_decimal, sha256_hex_bytes, OssClient};
use crate::spooler::MarketTapeSpooler;

const VERIFIED_LEDGER_FILENAME: &str = ".verified_oss_ledger.json";
const DEFAULT_RETENTION_OB_HOURS: i64 = 24;
const DEFAULT_RETENTION_AUX_HOURS: i64 = 72;
const DEFAULT_RETENTION_FEATURES_DAYS: i64 = 14;
const MAX_RECENT_OBJECTS_MEMORY: usize = 64;

/// 归档合并器运行报告摘要。
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ArchiverCycleReport {
    pub compacted_groups: usize,
    pub uploaded_objects: usize,
    pub uploaded_bytes: u64,
    pub crc64_verified: usize,
    pub evicted_files: usize,
    pub upload_errors: usize,
    pub spool_pending_bytes: u64,
    pub disk_used_pct: Decimal,
    pub watermark_state: DiskWatermarkState,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct VerifiedLedgerState {
    entries: HashMap<String, LakeArchivedObjectEntry>,
}

/// 负责碎文件合并、OSS Hive 分区归档上传、CRC64 验签账本与三级磁盘水位淘汰的统一管理器。
#[derive(Clone)]
pub struct LakeArchiver {
    spool_dir: PathBuf,
    region: String,
    node_id: String,
    oss: OssClient,
    spooler: Option<MarketTapeSpooler>,
    ledger: Arc<RwLock<VerifiedLedgerState>>,
    recent_objects: Arc<RwLock<Vec<LakeArchivedObjectEntry>>>,
    override_disk_used_pct: Arc<RwLock<Option<Decimal>>>,
    uploaded_objects_total: Arc<std::sync::atomic::AtomicU64>,
    uploaded_bytes_total: Arc<std::sync::atomic::AtomicU64>,
    crc64_verified_total: Arc<std::sync::atomic::AtomicU64>,
    upload_errors_total: Arc<std::sync::atomic::AtomicU64>,
    last_upload_at_ms: Arc<std::sync::atomic::AtomicI64>,
}

impl LakeArchiver {
    /// 初始化数据湖归档器并装载本地已验签 OSS 账本。
    pub fn new(
        spool_dir: PathBuf,
        region: String,
        node_id: String,
        oss: OssClient,
        spooler: Option<MarketTapeSpooler>,
    ) -> Result<Self> {
        fs::create_dir_all(&spool_dir).context("create archiver spool dir")?;
        let ledger_path = spool_dir.join(VERIFIED_LEDGER_FILENAME);
        let initial_ledger = load_verified_ledger(&ledger_path);
        let mut recent: Vec<LakeArchivedObjectEntry> =
            initial_ledger.entries.values().cloned().collect();
        recent.sort_by_key(|a| std::cmp::Reverse(a.created_at_ms));
        recent.truncate(MAX_RECENT_OBJECTS_MEMORY);

        Ok(Self {
            spool_dir,
            region,
            node_id,
            oss,
            spooler,
            ledger: Arc::new(RwLock::new(initial_ledger)),
            recent_objects: Arc::new(RwLock::new(recent)),
            override_disk_used_pct: Arc::new(RwLock::new(None)),
            uploaded_objects_total: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            uploaded_bytes_total: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            crc64_verified_total: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            upload_errors_total: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            last_upload_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
        })
    }

    /// 供确定性混沌测试注入模拟磁盘使用率（`None` 时恢复真实 POSIX `statvfs` 探测）。
    pub fn set_disk_used_pct_override(&self, pct: Option<Decimal>) {
        *self.override_disk_used_pct.write() = pct;
    }

    /// 返回当前关联的 OSS 客户端引用。
    pub fn oss_client(&self) -> &OssClient {
        &self.oss
    }

    /// 返回近期已归档对象清单（按时间倒序）。
    pub fn recent_objects(&self) -> Vec<LakeArchivedObjectEntry> {
        self.recent_objects.read().clone()
    }

    /// 返回累计上传对象数、总字节、CRC64 校验次数与错误次数快照。
    pub fn counters(&self) -> (u64, u64, u64, u64, Option<i64>) {
        use std::sync::atomic::Ordering;
        let last_ts = self.last_upload_at_ms.load(Ordering::Relaxed);
        (
            self.uploaded_objects_total.load(Ordering::Relaxed),
            self.uploaded_bytes_total.load(Ordering::Relaxed),
            self.crc64_verified_total.load(Ordering::Relaxed),
            self.upload_errors_total.load(Ordering::Relaxed),
            (last_ts > 0).then_some(last_ts),
        )
    }

    /// 执行一轮完整归档周期：碎文件合并 -> 上传已封片至 OSS 并核对 CRC64 -> 三级水位淘汰。
    pub async fn run_cycle(&self, now_ms: i64) -> ArchiverCycleReport {
        let mut report = ArchiverCycleReport::default();

        if let Ok(compacted) = self.compact_feature_store_fragments(now_ms) {
            report.compacted_groups = compacted;
        }
        if self.oss.is_enabled() {
            self.upload_all_sealed_files(&mut report, now_ms).await;
        }
        let disk_pct = self.measure_disk_used_pct();
        let watermark = DiskWatermarkState::from_used_pct(disk_pct);
        report.disk_used_pct = disk_pct;
        report.watermark_state = watermark;
        if let Some(ref sp) = self.spooler {
            sp.set_orderbook_tape_paused(watermark.pauses_orderbook_tape());
        }
        report.evicted_files = self.evict_verified_files(watermark, now_ms);
        report.spool_pending_bytes = self.compute_pending_spool_bytes();
        report
    }

    /// 即时归档晋升的 GBDT 模型 JSON 与训练谱系清单至 OSS，返回对象 Key。
    pub async fn archive_promoted_model(
        &self,
        generation: u64,
        model_json: &str,
        dataset_sha256: &str,
        trained_at_ms: i64,
    ) -> Result<String> {
        let sha8 = &sha256_hex_bytes(model_json.as_bytes())[..8];
        let prefix = self.oss.config().prefix.trim_matches('/');
        let model_key = format!(
            "{prefix}/dataset=models/algo=quant_ml_gbdt/gen={generation:06}/model_{sha8}.json"
        );
        let manifest_key = format!(
            "{prefix}/dataset=models/algo=quant_ml_gbdt/gen={generation:06}/lineage_manifest.json"
        );
        let manifest_bytes = serde_json::to_vec_pretty(&serde_json::json!({
            "generation": generation,
            "node_id": self.node_id,
            "region": self.region,
            "model_key": model_key,
            "dataset_sha256": dataset_sha256,
            "trained_at_ms": trained_at_ms,
        }))?;
        if self.oss.is_enabled() {
            let receipt = self
                .oss
                .put_object_immutable(&model_key, model_json.as_bytes().to_vec(), "application/json")
                .await?;
            let _ = self
                .oss
                .put_object_immutable(&manifest_key, manifest_bytes, "application/json")
                .await?;
            self.record_verified_entry(LakeArchivedObjectEntry {
                object_key: receipt.object_key,
                file_name: format!("gbdt_gen_{generation:06}_{sha8}.json"),
                dataset: LakeDatasetKind::Models,
                region: self.region.clone(),
                node_id: self.node_id.clone(),
                rows_count: 1,
                size_bytes: receipt.size_bytes,
                crc64_ecma: receipt.crc64_ecma,
                sha256_hex: receipt.sha256_hex,
                verified_on_oss: true,
                created_at_ms: trained_at_ms,
            });
        }
        Ok(model_key)
    }

    /// 扫描 `feature_store/features_YYYY-MM-DD_part_*.parquet` 碎文件并连同当日既有 `_compacted_` 主文件按已完结历史自然日无损归并（跳过当前活跃 UTC 日防竞争，先在临时文件校验行数严格守恒再原子替换，严禁覆盖丢弃早先已合并的全天数据）。
    pub fn compact_feature_store_fragments(&self, now_ms: i64) -> Result<usize> {
        let dir = self.spool_dir.join(LakeDatasetKind::FeatureStore.as_str());
        if !dir.is_dir() {
            return Ok(0);
        }
        let active_day = DateTime::<Utc>::from_timestamp_millis(now_ms)
            .map(|dt| dt.format("%Y-%m-%d").to_string())
            .unwrap_or_default();
        let compacted_suffix = format!("_compacted_{}_{}.parquet", self.region, self.node_id);
        let mut by_day: BTreeMap<String, (Vec<PathBuf>, Vec<PathBuf>)> = BTreeMap::new();
        for entry in fs::read_dir(&dir)?.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            if let Some(day) = extract_fragment_day_key(name) {
                if day != active_day {
                    by_day.entry(day).or_default().1.push(path);
                }
            } else if let Some(day) = extract_compacted_day_key(name, &compacted_suffix) {
                if day != active_day {
                    by_day.entry(day).or_default().0.push(path);
                }
            }
        }
        let mut compacted_count = 0usize;
        for (day_key, (mut existing_compacted, mut parts)) in by_day {
            let should_compact = (!existing_compacted.is_empty() && !parts.is_empty())
                || parts.len() >= 2
                || existing_compacted.len() >= 2;
            if !should_compact {
                continue;
            }
            existing_compacted.sort();
            parts.sort();
            let mut merge_inputs =
                Vec::with_capacity(existing_compacted.len().saturating_add(parts.len()));
            merge_inputs.extend(existing_compacted.iter().cloned());
            merge_inputs.extend(parts.iter().cloned());

            let out_name = format!(
                "features_{day_key}_compacted_{}_{}.parquet",
                self.region, self.node_id
            );
            let out_path = dir.join(&out_name);
            let expected_rows = merge_parquet_files_losslessly(&merge_inputs, &out_path)?;
            let (actual_rows, _) = inspect_parquet_rows(&out_path)?;
            if actual_rows != expected_rows {
                bail!(
                    "feature_store compaction row-count mismatch for {day_key}: expected={expected_rows}, actual={actual_rows}"
                );
            }
            for old_part in &parts {
                if old_part != &out_path {
                    if let Err(err) = fs::remove_file(old_part) {
                        warn!(file = %old_part.display(), error = %err, "清理已合并 feature_store 碎文件失败");
                    }
                }
            }
            for old_comp in &existing_compacted {
                if old_comp != &out_path {
                    if let Err(err) = fs::remove_file(old_comp) {
                        warn!(file = %old_comp.display(), error = %err, "清理旧批次 feature_store 合并文件失败");
                    }
                }
            }
            // 若该日早先合并版曾写入本地已验签账本，合并扩容后必须失效旧验签记录，强制重新上传并经 CRC64 验签后方可淘汰！
            {
                let mut ledger = self.ledger.write();
                if ledger.entries.remove(&out_name).is_some() {
                    if let Err(err) = persist_verified_ledger(
                        &self.spool_dir.join(VERIFIED_LEDGER_FILENAME),
                        &ledger,
                    ) {
                        warn!(file = %out_name, error = %err, "刷新二次合并后的验签账本失败");
                    }
                }
            }
            compacted_count += 1;
            info!(day = %day_key, rows = actual_rows, "碎文件与既有合并主文件无损归并完成并校验行数守恒");
        }
        Ok(compacted_count)
    }

    /// 计算当前待归档本地 Spool 未验签字节总量。
    pub fn compute_pending_spool_bytes(&self) -> u64 {
        let ledger = self.ledger.read();
        let mut total = 0u64;
        for ds in [
            LakeDatasetKind::OrderbookL2,
            LakeDatasetKind::MarketAux,
            LakeDatasetKind::FeatureStore,
            LakeDatasetKind::TradeOutcomes,
        ] {
            let dir = self.spool_dir.join(ds.as_str());
            let Ok(rd) = fs::read_dir(dir) else {
                continue;
            };
            for entry in rd.flatten() {
                let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                    continue;
                };
                if !name.ends_with(".parquet") || ledger.entries.contains_key(&name) {
                    continue;
                }
                total += entry.metadata().map_or(0, |m| m.len());
            }
        }
        total
    }

    async fn upload_all_sealed_files(&self, report: &mut ArchiverCycleReport, now_ms: i64) {
        for ds in [
            LakeDatasetKind::OrderbookL2,
            LakeDatasetKind::MarketAux,
            LakeDatasetKind::FeatureStore,
            LakeDatasetKind::TradeOutcomes,
        ] {
            let dir = self.spool_dir.join(ds.as_str());
            let Ok(rd) = fs::read_dir(&dir) else {
                continue;
            };
            let mut files: Vec<PathBuf> = rd
                .flatten()
                .map(|e| e.path())
                .filter(|p| {
                    p.file_name().and_then(|s| s.to_str()).is_some_and(|n| {
                        n.ends_with(".parquet")
                            && (n.starts_with("sealed_")
                                || (ds == LakeDatasetKind::FeatureStore
                                    && n.contains("_compacted_")))
                    })
                })
                .collect();
            files.sort();
            for path in files {
                let Some(name) = path.file_name().and_then(|s| s.to_str()).map(str::to_string)
                else {
                    continue;
                };
                if self.ledger.read().entries.contains_key(&name) {
                    continue;
                }
                match self.upload_single_parquet(ds, &path, &name, now_ms).await {
                    Ok(entry) => {
                        report.uploaded_objects += 1;
                        report.uploaded_bytes += entry.size_bytes;
                        report.crc64_verified += 1;
                        self.record_verified_entry(entry);
                    }
                    Err(err) => {
                        report.upload_errors += 1;
                        self.upload_errors_total
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        warn!(file = %name, error = %err, "OSS 上传或 CRC64 验签失败，保留本地原件 (Fail-Closed)");
                    }
                }
            }
        }
    }

    async fn upload_single_parquet(
        &self,
        dataset: LakeDatasetKind,
        path: &Path,
        file_name: &str,
        now_ms: i64,
    ) -> Result<LakeArchivedObjectEntry> {
        let (rows_count, _) = inspect_parquet_rows(path)
            .with_context(|| format!("verify PAR1 footer before upload: {file_name}"))?;
        let bytes = fs::read(path)?;
        let sha_hex = sha256_hex_bytes(&bytes);
        let crc_local = compute_crc64_ecma_decimal(&bytes);
        let day = extract_day_from_sealed_or_now(file_name, now_ms);
        let prefix = self.oss.config().prefix.trim_matches('/');
        let remote_file_name = if dataset == LakeDatasetKind::FeatureStore
            && file_name.contains("_compacted_")
            && file_name.ends_with(".parquet")
        {
            let stem = file_name.trim_end_matches(".parquet");
            format!("{stem}_{}.parquet", &sha_hex[..12])
        } else {
            file_name.to_string()
        };
        let object_key = format!(
            "{prefix}/dataset={}/region={}/dt={day}/{remote_file_name}",
            dataset.as_str(),
            self.region
        );
        let receipt = self
            .oss
            .put_object_immutable(&object_key, bytes, "application/octet-stream")
            .await?;
        if receipt.crc64_ecma.trim().is_empty() || receipt.crc64_ecma != crc_local {
            bail!("local/receipt CRC64 mismatch for {file_name}");
        }
        if receipt.sha256_hex.trim().is_empty() || receipt.sha256_hex != sha_hex {
            bail!("local/receipt SHA-256 mismatch for {file_name}");
        }
        Ok(LakeArchivedObjectEntry {
            object_key: receipt.object_key,
            file_name: file_name.to_string(),
            dataset,
            region: self.region.clone(),
            node_id: self.node_id.clone(),
            rows_count,
            size_bytes: receipt.size_bytes,
            crc64_ecma: receipt.crc64_ecma,
            sha256_hex: sha_hex,
            verified_on_oss: true,
            created_at_ms: now_ms,
        })
    }

    fn record_verified_entry(&self, entry: LakeArchivedObjectEntry) {
        use std::sync::atomic::Ordering;
        self.uploaded_objects_total.fetch_add(1, Ordering::Relaxed);
        self.uploaded_bytes_total
            .fetch_add(entry.size_bytes, Ordering::Relaxed);
        self.crc64_verified_total.fetch_add(1, Ordering::Relaxed);
        self.last_upload_at_ms
            .store(entry.created_at_ms, Ordering::Relaxed);

        {
            let mut ledger = self.ledger.write();
            let mut staged = ledger.clone();
            staged
                .entries
                .insert(entry.file_name.clone(), entry.clone());
            match persist_verified_ledger(&self.spool_dir.join(VERIFIED_LEDGER_FILENAME), &staged) {
                Ok(()) => {
                    *ledger = staged;
                }
                Err(err) => {
                    warn!(
                        file = %entry.file_name,
                        error = %err,
                        "持久化 .verified_oss_ledger.json 失败，Fail-Closed 拒绝标记本地文件为可淘汰态"
                    );
                    return;
                }
            }
        }
        let mut recent = self.recent_objects.write();
        recent.insert(0, entry);
        recent.truncate(MAX_RECENT_OBJECTS_MEMORY);
    }

    fn evict_verified_files(&self, watermark: DiskWatermarkState, now_ms: i64) -> usize {
        let mut evicted = 0usize;
        let ledger = self.ledger.read();
        let specs = [
            (LakeDatasetKind::OrderbookL2, DEFAULT_RETENTION_OB_HOURS * 3_600_000),
            (LakeDatasetKind::MarketAux, DEFAULT_RETENTION_AUX_HOURS * 3_600_000),
            (LakeDatasetKind::FeatureStore, DEFAULT_RETENTION_FEATURES_DAYS * 86_400_000),
            (LakeDatasetKind::TradeOutcomes, DEFAULT_RETENTION_FEATURES_DAYS * 86_400_000),
        ];
        for (ds, max_age_ms) in specs {
            let dir = self.spool_dir.join(ds.as_str());
            let Ok(rd) = fs::read_dir(&dir) else {
                continue;
            };
            for entry in rd.flatten() {
                let path = entry.path();
                let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                    continue;
                };
                // 铁律：未完成 OSS 摘要/CRC64 验签或本地文件字节长度已变化的文件一律禁止淘汰（Fail-Closed）！
                let Some(verified) = ledger.entries.get(name) else {
                    continue;
                };
                if !verified.verified_on_oss
                    || verified.crc64_ecma.trim().is_empty()
                    || verified.sha256_hex.trim().is_empty()
                {
                    continue;
                }
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                if meta.len() != verified.size_bytes {
                    continue;
                }
                let early_evict = matches!(
                    watermark,
                    DiskWatermarkState::ElevatedEvictVerified | DiskWatermarkState::CriticalPauseTape
                ) && matches!(ds, LakeDatasetKind::OrderbookL2 | LakeDatasetKind::MarketAux);
                let age_expired = now_ms.saturating_sub(verified.created_at_ms) >= max_age_ms;
                if (early_evict || age_expired) && fs::remove_file(&path).is_ok() {
                    evicted += 1;
                }
            }
        }
        evicted
    }

    fn measure_disk_used_pct(&self) -> Decimal {
        if let Some(forced) = *self.override_disk_used_pct.read() {
            return forced;
        }
        probe_filesystem_used_pct(&self.spool_dir).unwrap_or(Decimal::ZERO)
    }
}

/// 使用官方 `SerializedFileReader` 校验 Parquet `PAR1` 尾魔数与总行数。
pub fn inspect_parquet_rows(path: &Path) -> Result<(u64, usize)> {
    let f = File::open(path).with_context(|| format!("open parquet {}", path.display()))?;
    let reader = SerializedFileReader::new(f).context("invalid PAR1 parquet footer")?;
    let meta = reader.metadata();
    Ok((
        meta.file_metadata().num_rows().max(0) as u64,
        meta.num_row_groups(),
    ))
}

/// 流式无损合并多个 Parquet 分片为单个紧致 Parquet 文件（零全量 `Vec<RecordBatch>` 驻留内存）：
/// 打开首个文件提取权威 Schema 初始化流式 `ArrowWriter`（指向 `.compact.tmp`），
/// 逐文件强校验 Schema 一致性并逐批 `RecordBatch` 流式写出即刻释放内存，任意失败自动清理 `.compact.tmp`。
fn merge_parquet_files_losslessly(parts: &[PathBuf], target_path: &Path) -> Result<u64> {
    if parts.is_empty() {
        bail!("cannot compact empty parquet parts list");
    }
    let tmp_path = target_path.with_extension(format!(
        "parquet.{}.compact.tmp",
        uuid::Uuid::new_v4().simple()
    ));
    let stream_res = (|| -> Result<u64> {
        let first_file = File::open(&parts[0])
            .with_context(|| format!("open first parquet part {}", parts[0].display()))?;
        let first_builder = ParquetRecordBatchReaderBuilder::try_new(first_file)
            .with_context(|| format!("read parquet header {}", parts[0].display()))?;
        let expected_schema = first_builder.schema().clone();

        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_created_by("ArbitrageOS arb-lake Compactor".to_string())
            .build();
        let out_file = File::create(&tmp_path)
            .with_context(|| format!("create streaming compact tmp {}", tmp_path.display()))?;
        let mut writer = ArrowWriter::try_new(out_file, expected_schema.clone(), Some(props))?;
        let mut total_rows = 0u64;

        for batch_res in first_builder.with_batch_size(8_192).build()? {
            let batch = batch_res?;
            total_rows += batch.num_rows() as u64;
            writer.write(&batch)?;
        }

        for part in &parts[1..] {
            let f = File::open(part)
                .with_context(|| format!("open parquet part {}", part.display()))?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(f)
                .with_context(|| format!("read parquet header {}", part.display()))?;
            if builder.schema().as_ref() != expected_schema.as_ref() {
                bail!(
                    "parquet schema mismatch during streaming compaction in {}: expected {:?}, got {:?}",
                    part.display(),
                    expected_schema,
                    builder.schema()
                );
            }
            for batch_res in builder.with_batch_size(8_192).build()? {
                let batch = batch_res?;
                total_rows += batch.num_rows() as u64;
                writer.write(&batch)?;
            }
        }

        let flushed_file = writer.into_inner()?;
        flushed_file.sync_all()?;
        let (actual_tmp_rows, _) = inspect_parquet_rows(&tmp_path)?;
        if actual_tmp_rows != total_rows {
            bail!(
                "compacted temp parquet row-count mismatch before atomic rename: expected={total_rows}, actual={actual_tmp_rows}"
            );
        }
        fs::rename(&tmp_path, target_path)?;
        Ok(total_rows)
    })();
    if stream_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    stream_res
}

fn extract_fragment_day_key(name: &str) -> Option<String> {
    let rest = name.strip_prefix("features_")?;
    if !rest.contains("_part_") || !rest.ends_with(".parquet") {
        return None;
    }
    rest.get(0..10).map(str::to_string)
}

fn extract_compacted_day_key(name: &str, expected_suffix: &str) -> Option<String> {
    let rest = name.strip_prefix("features_")?;
    let day = rest.strip_suffix(expected_suffix)?;
    if day.len() == 10 && day.as_bytes().get(4) == Some(&b'-') && day.as_bytes().get(7) == Some(&b'-')
    {
        Some(day.to_string())
    } else {
        None
    }
}

fn extract_day_from_sealed_or_now(file_name: &str, now_ms: i64) -> String {
    if let Some(idx) = file_name.find("202") {
        if let Some(candidate) = file_name.get(idx..idx + 10) {
            if candidate.as_bytes().get(4) == Some(&b'-')
                && candidate.as_bytes().get(7) == Some(&b'-')
            {
                return candidate.to_string();
            }
        }
    }
    DateTime::<Utc>::from_timestamp_millis(now_ms)
        .map(|dt| dt.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| "1970-01-01".to_string())
}

fn load_verified_ledger(path: &Path) -> VerifiedLedgerState {
    fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

fn persist_verified_ledger(path: &Path, state: &VerifiedLedgerState) -> Result<()> {
    let tmp = path.with_extension("json.tmp");
    let raw = serde_json::to_vec(state)?;
    fs::write(&tmp, raw)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

/// 调用平台原生 `libc::statvfs` 探测给定目录所在文件系统的真实使用率百分比（兼容 macOS `u32` 与 Linux `u64` 块计数字段 ABI）。
#[cfg(unix)]
pub fn probe_filesystem_used_pct(path: &Path) -> Option<Decimal> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut buf = std::mem::MaybeUninit::<libc::statvfs>::zeroed();
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), buf.as_mut_ptr()) };
    if rc != 0 {
        return None;
    }
    let st = unsafe { buf.assume_init() };
    #[allow(clippy::unnecessary_cast)]
    let total_blocks = st.f_blocks as u64;
    #[allow(clippy::unnecessary_cast)]
    let avail_blocks = (st.f_bavail as u64).min(total_blocks);
    if total_blocks == 0 {
        return None;
    }
    let used_blocks = total_blocks.saturating_sub(avail_blocks);
    let pct = (used_blocks as f64 / total_blocks as f64) * 100.0;
    if !pct.is_finite() || !(0.0..=100.0).contains(&pct) {
        return None;
    }
    let rounded = ((pct * 100.0).round() / 100.0).clamp(0.01, 99.99);
    Decimal::from_f64_retain(rounded).map(|d| d.round_dp(2))
}

#[cfg(not(unix))]
pub fn probe_filesystem_used_pct(_path: &Path) -> Option<Decimal> {
    None
}
