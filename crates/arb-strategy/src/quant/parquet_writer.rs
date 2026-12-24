//! 基于官方 Apache Arrow / Parquet (`arrow-array` + `arrow-schema` + `parquet`) 的 50 列 Snappy 增量分片量化特征湖。
//! 1. 完整持久化并投影全部 4 列 Hyperliquid 链上遥测特征（第 `38..=41` 列：5m OI 变化、预言机溢价、1h 资金费率、冲击价差），`ML_FEATURE_COUNT = 33`；
//! 2. `CompactTrainingSample` 携带 64 位 FNV-1a `symbol_hash`，彻底消除多币种同毫秒样本在样本外去簇评估中的相互覆盖；
//! 3. 提供零文件删除的 `scan_parquet_dir` 供启动、训练与历史回放安全扫描，严格将保留期淘汰隔离在实时流跨日轮转路径。

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use arrow_array::{Array, ArrayRef, Float32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use chrono::{NaiveDate, TimeZone, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde::{Deserialize, Serialize};

const CREATED_BY: &str = "ArbitrageOS Official Apache Arrow/Parquet Append-Only Segment Lake";
const FNV1A_64_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A_64_PRIME: u64 = 0x0100_0000_01b3;

/// 参与线上 GBDT 自进化训练的无量纲微观结构、订单流 OFI、跨所基差与完整 Hyperliquid 链上特征维度数（`17 + 16 = 33`）。
pub const ML_FEATURE_COUNT: usize = 33;

/// 计算交易对符号的确定性 64 位 FNV-1a 哈希（忽略首尾空白与大小写差异，零堆分配）。
pub fn fnv1a_symbol_hash(symbol: &str) -> u64 {
    let mut hash = FNV1A_64_OFFSET_BASIS;
    for byte in symbol.trim().bytes() {
        let canonical = byte.to_ascii_uppercase();
        hash ^= u64::from(canonical);
        hash = hash.wrapping_mul(FNV1A_64_PRIME);
    }
    hash
}

/// 单条完成远期多周期扣费收益与路径极值（MFE/MAE）标签对齐的 50 列标准化量化研究与机器学习样本。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LabeledFeatureRow {
    pub timestamp_ms: i64,
    pub symbol: String,
    pub primary_exchange: String,
    pub mid_price_usd: f32,
    pub spread_bps: f32,
    pub obi_top1: f32,
    pub obi_top5: f32,
    pub obi_top10: f32,
    pub book_pressure_bps: f32,
    pub depth_top5_usd_log: f32,
    pub ret_15s_bps: f32,
    pub ret_1m_bps: f32,
    pub ret_5m_bps: f32,
    pub ret_15m_bps: f32,
    pub realized_vol_5m_bps: f32,
    pub zscore_5m: f32,
    pub xs_momentum_rank: f32,
    pub lead_lag_div_bps: f32,
    pub spot_perp_basis_bps: f32,
    pub funding_rate_bps: f32,
    pub cross_funding_spread_bps: f32,
    pub fwd_ret_1m_bps: f32,
    pub fwd_ret_5m_bps: f32,
    pub fwd_ret_15m_bps: f32,
    pub net_long_15m_bps: f32,
    pub net_short_15m_bps: f32,
    pub ofi_top1_norm: f32,
    pub ofi_top5_norm: f32,
    pub vamp_pressure_bps: f32,
    pub book_slope_asymmetry: f32,
    pub depth_top10_usd_log: f32,
    pub quote_intensity_log: f32,
    pub hl_vs_binance_basis_bps: f32,
    pub hl_vs_binance_zscore: f32,
    pub btc_lead_ret_1m_bps: f32,
    pub minutes_to_next_funding: f32,
    pub minutes_since_last_funding: f32,
    pub hl_oi_change_1m_pct: f32,
    pub hl_oi_change_5m_pct: f32,
    pub hl_oracle_premium_bps: f32,
    pub hl_hourly_funding_bps: f32,
    pub hl_impact_spread_bps: f32,
    pub fwd_ret_30s_bps: f32,
    pub net_long_1m_bps: f32,
    pub net_short_1m_bps: f32,
    pub net_long_5m_bps: f32,
    pub net_short_5m_bps: f32,
    pub maker_net_long_5m_bps: f32,
    pub fwd_max_up_15m_bps: f32,
    pub fwd_max_down_15m_bps: f32,
}

/// 单个本地列式 Parquet 样本分片文件的元数据摘要。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParquetFileEntry {
    pub file_name: String,
    pub size_bytes: u64,
    pub rows_count: u64,
    pub modified_at_ms: i64,
}

/// 列数据类型描述枚举。
#[derive(Debug, Clone, Copy)]
pub enum ColKind {
    Int64,
    Utf8,
    Float32,
}

/// 50 列标准量化特征湖 Schema 定义表。
pub const FEATURE_COLUMNS: [(&str, ColKind); 50] = [
    ("timestamp_ms", ColKind::Int64),
    ("symbol", ColKind::Utf8),
    ("primary_exchange", ColKind::Utf8),
    ("mid_price_usd", ColKind::Float32),
    ("spread_bps", ColKind::Float32),
    ("obi_top1", ColKind::Float32),
    ("obi_top5", ColKind::Float32),
    ("obi_top10", ColKind::Float32),
    ("book_pressure_bps", ColKind::Float32),
    ("depth_top5_usd_log", ColKind::Float32),
    ("ret_15s_bps", ColKind::Float32),
    ("ret_1m_bps", ColKind::Float32),
    ("ret_5m_bps", ColKind::Float32),
    ("ret_15m_bps", ColKind::Float32),
    ("realized_vol_5m_bps", ColKind::Float32),
    ("zscore_5m", ColKind::Float32),
    ("xs_momentum_rank", ColKind::Float32),
    ("lead_lag_div_bps", ColKind::Float32),
    ("spot_perp_basis_bps", ColKind::Float32),
    ("funding_rate_bps", ColKind::Float32),
    ("cross_funding_spread_bps", ColKind::Float32),
    ("fwd_ret_1m_bps", ColKind::Float32),
    ("fwd_ret_5m_bps", ColKind::Float32),
    ("fwd_ret_15m_bps", ColKind::Float32),
    ("net_long_15m_bps", ColKind::Float32),
    ("net_short_15m_bps", ColKind::Float32),
    ("ofi_top1_norm", ColKind::Float32),
    ("ofi_top5_norm", ColKind::Float32),
    ("vamp_pressure_bps", ColKind::Float32),
    ("book_slope_asymmetry", ColKind::Float32),
    ("depth_top10_usd_log", ColKind::Float32),
    ("quote_intensity_log", ColKind::Float32),
    ("hl_vs_binance_basis_bps", ColKind::Float32),
    ("hl_vs_binance_zscore", ColKind::Float32),
    ("btc_lead_ret_1m_bps", ColKind::Float32),
    ("minutes_to_next_funding", ColKind::Float32),
    ("minutes_since_last_funding", ColKind::Float32),
    ("hl_oi_change_1m_pct", ColKind::Float32),
    ("hl_oi_change_5m_pct", ColKind::Float32),
    ("hl_oracle_premium_bps", ColKind::Float32),
    ("hl_hourly_funding_bps", ColKind::Float32),
    ("hl_impact_spread_bps", ColKind::Float32),
    ("fwd_ret_30s_bps", ColKind::Float32),
    ("net_long_1m_bps", ColKind::Float32),
    ("net_short_1m_bps", ColKind::Float32),
    ("net_long_5m_bps", ColKind::Float32),
    ("net_short_5m_bps", ColKind::Float32),
    ("maker_net_long_5m_bps", ColKind::Float32),
    ("fwd_max_up_15m_bps", ColKind::Float32),
    ("fwd_max_down_15m_bps", ColKind::Float32),
];

/// 紧凑定长训练样本（携带 `symbol_hash` 以支持按币种隔离 15m 非重叠样本外去簇评估）。
#[derive(Debug, Clone, Copy)]
pub struct CompactTrainingSample {
    pub timestamp_ms: i64,
    pub symbol_hash: u64,
    pub features: [f32; ML_FEATURE_COUNT],
    pub net_long_15m_bps: f32,
    pub net_short_15m_bps: f32,
}

/// 常数内存开销的按日不可变分片游标。
#[derive(Default, Debug, Clone)]
pub struct ActiveParquetDayCursor {
    pub day_key: String,
    pub next_part_index: u32,
    pub file_path: PathBuf,
    pub total_rows: i64,
}

/// 构造官方 50 列 Apache Arrow `Schema`。
pub fn build_feature_arrow_schema() -> Arc<Schema> {
    let fields: Vec<Field> = FEATURE_COLUMNS
        .iter()
        .map(|(name, kind)| {
            let dt = match kind {
                ColKind::Int64 => DataType::Int64,
                ColKind::Utf8 => DataType::Utf8,
                ColKind::Float32 => DataType::Float32,
            };
            Field::new(*name, dt, false)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

/// 将一批已对齐样本写入独立不可变的 `features_YYYY-MM-DD_part_NNNNNN.parquet` Snappy 分片文件。
pub fn append_rows_to_daily_parquet(
    base_dir: &Path,
    day_key: &str,
    _session_tag: u64,
    cursor: &mut ActiveParquetDayCursor,
    rows: &[LabeledFeatureRow],
) -> Result<PathBuf> {
    if rows.is_empty() {
        bail!("cannot write empty parquet segment");
    }
    fs::create_dir_all(base_dir).context("create parquet feature_store dir")?;
    advance_day_part_cursor(base_dir, day_key, cursor);

    let part_name = format!(
        "features_{}_part_{:06}.parquet",
        day_key, cursor.next_part_index
    );
    let target_path = base_dir.join(part_name);
    let schema = build_feature_arrow_schema();
    let batch = rows_to_record_batch(&schema, rows)?;
    write_single_batch_atomically(&target_path, &schema, &batch)?;

    cursor.next_part_index = cursor.next_part_index.saturating_add(1);
    cursor.total_rows += batch.num_rows() as i64;
    cursor.file_path = target_path.clone();
    Ok(target_path)
}

fn advance_day_part_cursor(base_dir: &Path, day_key: &str, cursor: &mut ActiveParquetDayCursor) {
    if cursor.day_key == day_key && cursor.next_part_index > 0 {
        return;
    }
    let prefix = format!("features_{}_part_", day_key);
    let mut max_part = 0u32;
    if let Ok(rd) = fs::read_dir(base_dir) {
        for item in rd.flatten() {
            let Some(name) = item.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if let Some(rest) = name.strip_prefix(&prefix) {
                if let Some(num_str) = rest.strip_suffix(".parquet") {
                    if let Ok(parsed) = num_str.parse::<u32>() {
                        max_part = max_part.max(parsed);
                    }
                }
            }
        }
    }
    cursor.day_key = day_key.to_string();
    cursor.next_part_index = max_part.saturating_add(1);
    cursor.total_rows = 0;
}

fn write_single_batch_atomically(
    target_path: &Path,
    schema: &Arc<Schema>,
    batch: &RecordBatch,
) -> Result<()> {
    let tmp_path = target_path.with_extension("parquet.tmp");
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_created_by(CREATED_BY.to_string())
        .build();
    let tmp_file = File::create(&tmp_path)
        .with_context(|| format!("create temp parquet {}", tmp_path.display()))?;
    let mut writer = ArrowWriter::try_new(tmp_file, schema.clone(), Some(props))
        .context("init ArrowWriter")?;
    writer.write(batch).context("write Arrow RecordBatch")?;
    let _meta = writer.close().context("finalize Parquet footer")?;
    fs::rename(&tmp_path, target_path)
        .with_context(|| format!("atomic rename parquet to {}", target_path.display()))?;
    Ok(())
}

fn rows_to_record_batch(schema: &Arc<Schema>, rows: &[LabeledFeatureRow]) -> Result<RecordBatch> {
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(FEATURE_COLUMNS.len());
    cols.push(Arc::new(Int64Array::from_iter_values(
        rows.iter().map(|r| r.timestamp_ms),
    )));
    cols.push(Arc::new(StringArray::from_iter_values(
        rows.iter().map(|r| r.symbol.as_str()),
    )));
    cols.push(Arc::new(StringArray::from_iter_values(
        rows.iter().map(|r| r.primary_exchange.as_str()),
    )));

    let float_extractors: [fn(&LabeledFeatureRow) -> f32; 47] = [
        |r| r.mid_price_usd,
        |r| r.spread_bps,
        |r| r.obi_top1,
        |r| r.obi_top5,
        |r| r.obi_top10,
        |r| r.book_pressure_bps,
        |r| r.depth_top5_usd_log,
        |r| r.ret_15s_bps,
        |r| r.ret_1m_bps,
        |r| r.ret_5m_bps,
        |r| r.ret_15m_bps,
        |r| r.realized_vol_5m_bps,
        |r| r.zscore_5m,
        |r| r.xs_momentum_rank,
        |r| r.lead_lag_div_bps,
        |r| r.spot_perp_basis_bps,
        |r| r.funding_rate_bps,
        |r| r.cross_funding_spread_bps,
        |r| r.fwd_ret_1m_bps,
        |r| r.fwd_ret_5m_bps,
        |r| r.fwd_ret_15m_bps,
        |r| r.net_long_15m_bps,
        |r| r.net_short_15m_bps,
        |r| r.ofi_top1_norm,
        |r| r.ofi_top5_norm,
        |r| r.vamp_pressure_bps,
        |r| r.book_slope_asymmetry,
        |r| r.depth_top10_usd_log,
        |r| r.quote_intensity_log,
        |r| r.hl_vs_binance_basis_bps,
        |r| r.hl_vs_binance_zscore,
        |r| r.btc_lead_ret_1m_bps,
        |r| r.minutes_to_next_funding,
        |r| r.minutes_since_last_funding,
        |r| r.hl_oi_change_1m_pct,
        |r| r.hl_oi_change_5m_pct,
        |r| r.hl_oracle_premium_bps,
        |r| r.hl_hourly_funding_bps,
        |r| r.hl_impact_spread_bps,
        |r| r.fwd_ret_30s_bps,
        |r| r.net_long_1m_bps,
        |r| r.net_short_1m_bps,
        |r| r.net_long_5m_bps,
        |r| r.net_short_5m_bps,
        |r| r.maker_net_long_5m_bps,
        |r| r.fwd_max_up_15m_bps,
        |r| r.fwd_max_down_15m_bps,
    ];
    for extractor in float_extractors {
        cols.push(Arc::new(Float32Array::from_iter_values(
            rows.iter().map(extractor),
        )));
    }
    RecordBatch::try_new(schema.clone(), cols).context("construct 50-col Arrow RecordBatch")
}

/// 按时间升序枚举目录下所有 `features_*.parquet` 分片文件路径。
pub fn list_chronological_parquet_files(dir: &Path) -> Vec<PathBuf> {
    let Ok(rd) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut paths: Vec<(String, PathBuf)> = rd
        .flatten()
        .filter_map(|item| {
            let p = item.path();
            let name = p.file_name()?.to_str()?.to_string();
            if name.starts_with("features_") && name.ends_with(".parquet") {
                Some((name, p))
            } else {
                None
            }
        })
        .collect();
    paths.sort_by(|a, b| a.0.cmp(&b.0));
    paths.into_iter().map(|(_, p)| p).collect()
}

/// 按列投影流式读取单个 Parquet 分片或整个特征目录下的全部 33 维（含第 38..=41 列 Hyperliquid 链上遥测）训练样本。
pub fn read_parquet_compact_samples(path: &Path) -> Result<Vec<CompactTrainingSample>> {
    if path.is_dir() {
        let mut all = Vec::new();
        for file_path in list_chronological_parquet_files(path) {
            if let Ok(mut part) = read_single_file_compact_samples(&file_path) {
                all.append(&mut part);
            }
        }
        all.sort_by_key(|s| (s.timestamp_ms, s.symbol_hash));
        return Ok(all);
    }
    let mut single = read_single_file_compact_samples(path)?;
    single.sort_by_key(|s| (s.timestamp_ms, s.symbol_hash));
    Ok(single)
}

fn read_single_file_compact_samples(path: &Path) -> Result<Vec<CompactTrainingSample>> {
    let file = File::open(path)
        .with_context(|| format!("open parquet training file {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .with_context(|| format!("parse parquet metadata {}", path.display()))?;
    let total_cols = builder.schema().fields().len();
    if total_cols < FEATURE_COLUMNS.len() {
        bail!(
            "parquet segment {} has {} columns (< required 50-col schema)",
            path.display(),
            total_cols
        );
    }

    // 投影列：0 (timestamp_ms), 1 (symbol), 4..=20 (17 列微观与收益率), 24..=25 (多空扣费标签), 26..=41 (16 列 OFI 与完整 Hyperliquid 链上特征)
    let mut proj_roots: Vec<usize> = Vec::with_capacity(37);
    proj_roots.push(0);
    proj_roots.push(1);
    proj_roots.extend(4..=20);
    proj_roots.push(24);
    proj_roots.push(25);
    proj_roots.extend(26..=41);

    let mask = ProjectionMask::roots(builder.parquet_schema(), proj_roots);
    let reader = builder.with_projection(mask).with_batch_size(8_192).build()?;
    let mut out = Vec::new();
    for batch_res in reader {
        let batch = batch_res.context("read projected parquet batch")?;
        append_compact_samples_from_batch(&batch, &mut out)?;
    }
    Ok(out)
}

fn append_compact_samples_from_batch(
    batch: &RecordBatch,
    out: &mut Vec<CompactTrainingSample>,
) -> Result<()> {
    let n = batch.num_rows();
    if n == 0 {
        return Ok(());
    }
    let ts_arr = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .context("timestamp_ms column must be Int64Array")?;
    let sym_arr = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .context("symbol column must be StringArray")?;
    let long_arr = batch
        .column(19)
        .as_any()
        .downcast_ref::<Float32Array>()
        .context("net_long_15m_bps column must be Float32Array")?;
    let short_arr = batch
        .column(20)
        .as_any()
        .downcast_ref::<Float32Array>()
        .context("net_short_15m_bps column must be Float32Array")?;

    let mut feat_arrays: Vec<&Float32Array> = Vec::with_capacity(ML_FEATURE_COUNT);
    for col_i in 2..=18 {
        feat_arrays.push(
            batch
                .column(col_i)
                .as_any()
                .downcast_ref::<Float32Array>()
                .context("core feature column must be Float32Array")?,
        );
    }
    for col_i in 21..=36 {
        feat_arrays.push(
            batch
                .column(col_i)
                .as_any()
                .downcast_ref::<Float32Array>()
                .context("ofi/onchain feature column must be Float32Array")?,
        );
    }
    debug_assert_eq!(feat_arrays.len(), ML_FEATURE_COUNT);

    out.reserve(n);
    for row_i in 0..n {
        let nl = long_arr.value(row_i);
        let ns = short_arr.value(row_i);
        if !nl.is_finite() || !ns.is_finite() {
            continue;
        }
        let mut feats = [f32::NAN; ML_FEATURE_COUNT];
        for (f_i, arr) in feat_arrays.iter().enumerate() {
            // 保留缺失与非有限特征为 NaN，与在线推理及树节点 nan_goes_left 路由严格同源（根除 train-serve skew，P0 #6）。
            let v = if arr.is_null(row_i) {
                f32::NAN
            } else {
                arr.value(row_i)
            };
            feats[f_i] = if v.is_finite() { v } else { f32::NAN };
        }
        out.push(CompactTrainingSample {
            timestamp_ms: ts_arr.value(row_i),
            symbol_hash: fnv1a_symbol_hash(sym_arr.value(row_i)),
            features: feats,
            net_long_15m_bps: nl,
            net_short_15m_bps: ns,
        });
    }
    Ok(())
}

/// 读取单个 Parquet 文件或特征存储目录下全部 `features_*.parquet` 分片文件的完整 50 列历史特征快照（按时间与币对确定性升序排列）。
pub fn read_parquet_historical_snapshots(path: &Path) -> Result<Vec<LabeledFeatureRow>> {
    if path.is_dir() {
        let mut rows = Vec::new();
        for file_path in list_chronological_parquet_files(path) {
            let mut part = read_single_parquet_historical_snapshots(&file_path)?;
            rows.append(&mut part);
        }
        rows.sort_by(|a, b| {
            a.timestamp_ms
                .cmp(&b.timestamp_ms)
                .then_with(|| a.symbol.cmp(&b.symbol))
        });
        return Ok(rows);
    }
    let mut single = read_single_parquet_historical_snapshots(path)?;
    single.sort_by(|a, b| {
        a.timestamp_ms
            .cmp(&b.timestamp_ms)
            .then_with(|| a.symbol.cmp(&b.symbol))
    });
    Ok(single)
}

fn read_single_parquet_historical_snapshots(path: &Path) -> Result<Vec<LabeledFeatureRow>> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let col_cnt = builder.schema().fields().len();
    if col_cnt < FEATURE_COLUMNS.len() {
        bail!(
            "parquet segment {} has {} columns (< required 50-col schema)",
            path.display(),
            col_cnt
        );
    }
    let reader = builder.with_batch_size(8_192).build()?;
    let mut rows = Vec::new();
    for batch_res in reader {
        let b = batch_res?;
        decode_full_50col_batch(&b, &mut rows)?;
    }
    Ok(rows)
}

fn decode_full_50col_batch(b: &RecordBatch, out: &mut Vec<LabeledFeatureRow>) -> Result<()> {
    let ts = b.column(0).as_any().downcast_ref::<Int64Array>().context("ts")?;
    let sym = b.column(1).as_any().downcast_ref::<StringArray>().context("sym")?;
    let ex = b.column(2).as_any().downcast_ref::<StringArray>().context("ex")?;
    let f_col = |idx: usize| -> Result<&Float32Array> {
        b.column(idx)
            .as_any()
            .downcast_ref::<Float32Array>()
            .with_context(|| format!("column {} must be Float32Array", idx))
    };
    let mut f_cols: Vec<&Float32Array> = Vec::with_capacity(47);
    for idx in 3..50 {
        f_cols.push(f_col(idx)?);
    }

    out.reserve(b.num_rows());
    for i in 0..b.num_rows() {
        out.push(LabeledFeatureRow {
            timestamp_ms: ts.value(i),
            symbol: sym.value(i).to_string(),
            primary_exchange: ex.value(i).to_string(),
            mid_price_usd: f_cols[0].value(i),
            spread_bps: f_cols[1].value(i),
            obi_top1: f_cols[2].value(i),
            obi_top5: f_cols[3].value(i),
            obi_top10: f_cols[4].value(i),
            book_pressure_bps: f_cols[5].value(i),
            depth_top5_usd_log: f_cols[6].value(i),
            ret_15s_bps: f_cols[7].value(i),
            ret_1m_bps: f_cols[8].value(i),
            ret_5m_bps: f_cols[9].value(i),
            ret_15m_bps: f_cols[10].value(i),
            realized_vol_5m_bps: f_cols[11].value(i),
            zscore_5m: f_cols[12].value(i),
            xs_momentum_rank: f_cols[13].value(i),
            lead_lag_div_bps: f_cols[14].value(i),
            spot_perp_basis_bps: f_cols[15].value(i),
            funding_rate_bps: f_cols[16].value(i),
            cross_funding_spread_bps: f_cols[17].value(i),
            fwd_ret_1m_bps: f_cols[18].value(i),
            fwd_ret_5m_bps: f_cols[19].value(i),
            fwd_ret_15m_bps: f_cols[20].value(i),
            net_long_15m_bps: f_cols[21].value(i),
            net_short_15m_bps: f_cols[22].value(i),
            ofi_top1_norm: f_cols[23].value(i),
            ofi_top5_norm: f_cols[24].value(i),
            vamp_pressure_bps: f_cols[25].value(i),
            book_slope_asymmetry: f_cols[26].value(i),
            depth_top10_usd_log: f_cols[27].value(i),
            quote_intensity_log: f_cols[28].value(i),
            hl_vs_binance_basis_bps: f_cols[29].value(i),
            hl_vs_binance_zscore: f_cols[30].value(i),
            btc_lead_ret_1m_bps: f_cols[31].value(i),
            minutes_to_next_funding: f_cols[32].value(i),
            minutes_since_last_funding: f_cols[33].value(i),
            hl_oi_change_1m_pct: f_cols[34].value(i),
            hl_oi_change_5m_pct: f_cols[35].value(i),
            hl_oracle_premium_bps: f_cols[36].value(i),
            hl_hourly_funding_bps: f_cols[37].value(i),
            hl_impact_spread_bps: f_cols[38].value(i),
            fwd_ret_30s_bps: f_cols[39].value(i),
            net_long_1m_bps: f_cols[40].value(i),
            net_short_1m_bps: f_cols[41].value(i),
            net_long_5m_bps: f_cols[42].value(i),
            net_short_5m_bps: f_cols[43].value(i),
            maker_net_long_5m_bps: f_cols[44].value(i),
            fwd_max_up_15m_bps: f_cols[45].value(i),
            fwd_max_down_15m_bps: f_cols[46].value(i),
        });
    }
    Ok(())
}

/// 使用官方 `SerializedFileReader` 校验 Parquet 文件头尾 `PAR1` 魔数与 Footer 元数据，返回 `(总行数, RowGroup 数)`。
pub fn inspect_parquet_file_rows(path: &Path) -> Result<(u64, usize)> {
    let f = File::open(path)?;
    let reader = SerializedFileReader::new(f).context("inspect official parquet footer")?;
    let meta = reader.metadata();
    let num_rows = meta.file_metadata().num_rows().max(0) as u64;
    let rg_count = meta.num_row_groups();
    Ok((num_rows, rg_count))
}

fn parse_filename_day_end_ms(file_name: &str) -> Option<i64> {
    let rest = file_name.strip_prefix("features_")?;
    let date_part = rest.get(0..10)?;
    let date = NaiveDate::parse_from_str(date_part, "%Y-%m-%d").ok()?;
    let dt = date.and_hms_opt(23, 59, 59)?;
    Some(Utc.from_utc_datetime(&dt).timestamp_millis())
}

/// 纯只读扫描特征存储目录下的全部 `features_*.parquet` 分片文件（绝不删除任何历史文件，供启动、回放与模型训练安全调用）。
pub fn scan_parquet_dir(base_dir: &Path) -> (Vec<ParquetFileEntry>, u64, u64) {
    scan_parquet_dir_internal(base_dir, None)
}

/// 相对于流事件时间戳 `stream_event_ts_ms` 清理超过保留天数的过期分片（仅允许在实时流跨日轮转时调用，严禁传入系统墙钟误删历史回放库）。
pub fn scan_and_prune_parquet_dir(
    base_dir: &Path,
    retention_days: u64,
    stream_event_ts_ms: i64,
) -> (Vec<ParquetFileEntry>, u64, u64) {
    let cutoff_ms = stream_event_ts_ms - (retention_days.max(3) as i64) * 86_400_000;
    scan_parquet_dir_internal(base_dir, Some(cutoff_ms))
}

fn scan_parquet_dir_internal(
    base_dir: &Path,
    prune_cutoff_ms: Option<i64>,
) -> (Vec<ParquetFileEntry>, u64, u64) {
    let Ok(rd) = fs::read_dir(base_dir) else {
        return (Vec::new(), 0, 0);
    };
    let mut entries = Vec::new();
    let mut total_bytes = 0u64;
    let mut total_rows = 0u64;

    for item in rd.flatten() {
        let path = item.path();
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !name.ends_with(".parquet") || !name.starts_with("features_") {
            continue;
        }
        let Ok(meta) = item.metadata() else {
            continue;
        };
        let mod_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_millis() as i64);

        if let Some(cutoff_ms) = prune_cutoff_ms {
            let is_expired = parse_filename_day_end_ms(name).is_some_and(|day_end| day_end < cutoff_ms);
            if is_expired {
                let _ = fs::remove_file(&path);
                continue;
            }
        }

        let rows_count = inspect_parquet_file_rows(&path).map_or(0, |(r, _)| r);
        let size_bytes = meta.len();
        total_bytes += size_bytes;
        total_rows += rows_count;
        entries.push(ParquetFileEntry {
            file_name: name.to_string(),
            size_bytes,
            rows_count,
            modified_at_ms: mod_ms,
        });
    }
    entries.sort_by(|a, b| {
        b.file_name
            .cmp(&a.file_name)
            .then_with(|| b.modified_at_ms.cmp(&a.modified_at_ms))
    });
    (entries, total_bytes, total_rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn official_arrow_parquet_immutable_parts_and_50col_hyperliquid_fidelity() {
        let tmp_dir = std::env::temp_dir().join(format!("arrow_pq_test_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&tmp_dir).unwrap();
        let mut cursor = ActiveParquetDayCursor::default();
        let r1 = LabeledFeatureRow {
            timestamp_ms: 1_780_000_000_000,
            symbol: "BTC/USDT".to_string(),
            primary_exchange: "binance".to_string(),
            mid_price_usd: 65000.0,
            spread_bps: 1.1,
            obi_top10: 0.45,
            ofi_top5_norm: 0.31,
            lead_lag_div_bps: -4.2,
            hl_oi_change_1m_pct: -0.75,
            hl_oi_change_5m_pct: -2.40,
            hl_oracle_premium_bps: 3.15,
            hl_hourly_funding_bps: 1.25,
            hl_impact_spread_bps: 4.80,
            net_long_15m_bps: 12.5,
            net_short_15m_bps: -15.0,
            ..Default::default()
        };
        let r2 = LabeledFeatureRow {
            timestamp_ms: 1_780_000_000_000,
            symbol: "ETH/USDT".to_string(),
            primary_exchange: "okx".to_string(),
            mid_price_usd: 3400.0,
            spread_bps: 1.4,
            obi_top10: -0.38,
            ofi_top5_norm: -0.22,
            lead_lag_div_bps: 6.5,
            hl_oi_change_5m_pct: 1.90,
            hl_oracle_premium_bps: -1.40,
            hl_hourly_funding_bps: -0.60,
            hl_impact_spread_bps: 2.10,
            net_long_15m_bps: -9.5,
            net_short_15m_bps: 14.0,
            ..Default::default()
        };
        let p1 = append_rows_to_daily_parquet(
            &tmp_dir,
            "2026-12-14",
            1,
            &mut cursor,
            std::slice::from_ref(&r1),
        )
        .unwrap();
        let p1_size_before = fs::metadata(&p1).unwrap().len();
        let p2 = append_rows_to_daily_parquet(
            &tmp_dir,
            "2026-12-14",
            1,
            &mut cursor,
            std::slice::from_ref(&r2),
        )
        .unwrap();
        assert_ne!(p1, p2);
        assert_eq!(fs::metadata(&p1).unwrap().len(), p1_size_before);

        let samples = read_parquet_compact_samples(&tmp_dir).unwrap();
        assert_eq!(samples.len(), 2);
        assert_ne!(
            samples[0].symbol_hash, samples[1].symbol_hash,
            "Distinct symbols at identical timestamp must retain distinct FNV-1a symbol hashes"
        );
        let btc_sample = samples
            .iter()
            .find(|s| s.symbol_hash == fnv1a_symbol_hash("BTC/USDT"))
            .unwrap();
        assert_eq!(btc_sample.features.len(), 33);
        assert!((btc_sample.features[29] - (-2.40)).abs() < 1e-5);
        assert!((btc_sample.features[30] - 3.15).abs() < 1e-5);
        assert!((btc_sample.features[31] - 1.25).abs() < 1e-5);
        assert!((btc_sample.features[32] - 4.80).abs() < 1e-5);

        let hist = read_parquet_historical_snapshots(&tmp_dir).unwrap();
        assert_eq!(hist, vec![r1, r2]);
        let _ = fs::remove_dir_all(&tmp_dir);
    }
}
