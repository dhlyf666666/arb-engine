//! 自进化直方图 GBDT 训练器与实时零分配推理引擎。
//! 1. 完整接入 33 维特征（含 4 列 Hyperliquid 链上特征 `cols 38..=41`）；
//! 2. 按币种哈希（`symbol_hash`）独立维护 `>= 15m`（`900_000ms`）非重叠远期窗口去簇，既避免 50 币同毫秒相互覆盖，又彻底封死单次 15m 波动被重复采样混过上线门禁；
//! 3. 样本外门禁与外部导入 JSON 模型均强制校验全摩擦扣费后均值净边际、非重叠信号数与统计显著性 `t-statistic >= 1.65`。

use std::collections::HashMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{bail, Context, Result};
use chrono::Utc;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::quant::parquet_writer::{
    read_parquet_compact_samples, scan_parquet_dir, CompactTrainingSample, ML_FEATURE_COUNT,
};
use crate::quant::{SymbolFeatureSnapshot, LABEL_HORIZON_15M_MS};

const ACTIVE_MODEL_FILENAME: &str = "active_gbdt_model.json";
const STATUS_STATE_FILENAME: &str = "ml_auto_train_status.json";

const DEFAULT_MIN_TRAIN_ROWS: usize = 1_200;
const DEFAULT_RETRAIN_INTERVAL_MS: i64 = 21_600_000;
const BOOTSTRAP_RETRY_INTERVAL_MS: i64 = 900_000;
const MAX_SLIDING_WINDOW_ROWS: usize = 120_000;

/// 单棵扁平化回归树允许的最大节点总数硬上限。
pub const MAX_TREE_NODES: usize = 255;

const NUM_TREES: usize = 28;
const TREE_MAX_DEPTH: usize = 3;
const LEARNING_RATE: f32 = 0.08;
const L2_REG_LAMBDA: f64 = 12.0;
const MIN_CHILD_SAMPLES: usize = 16;
const QUANTILE_BINS: usize = 16;
const GRADIENT_CLIP_BPS: f32 = 80.0;
const MIN_SPLIT_GAIN: f64 = 1e-3;

/// 四段式时间序列切分比例：`Train 55% | Val 15% | OOS 15% | Final Holdout 15%`（P0 #6）。
pub const TRAIN_SPLIT_PCT: usize = 55;
pub const VAL_END_SPLIT_PCT: usize = 70;
pub const OOS_END_SPLIT_PCT: usize = 85;
/// 标签对齐最大采样抖动缓冲（`feature_store` 允许 `15m + 30s = 930s`，隔离带必须覆盖此上界防止尾部泄漏）。
const MAX_LABEL_JITTER_MS: i64 = 30_000;
const MIN_TRAIN_PARTITION_ROWS: usize = 60;
const MIN_VAL_PARTITION_ROWS: usize = 8;
const MIN_OOS_ROWS: usize = 20;
const MIN_HOLDOUT_ROWS: usize = 20;
const MIN_VAL_CALIBRATION_SIGNALS: usize = 3;

/// 样本外去簇独立信号数门槛（按单币种 `>= 15m` 非重叠远期窗口去重）。
pub const MIN_OOS_SIGNALS: usize = 6;
/// 样本外 15m 时间桶独立聚类数门槛（防止同刻多币共振虚增样本量与 `t-stat`）。
pub const MIN_OOS_CLUSTERS: usize = 6;
/// 最终盲测分区（Final Holdout）最少独立 15m 聚类数门槛。
pub const MIN_HOLDOUT_CLUSTERS: usize = 4;
/// 样本外扣除双边全摩擦后的最低笔均净收益门槛（bps）。
pub const MIN_OOS_AVG_NET_BPS: f32 = 1.00;
/// 样本外扣费净收益单侧统计显著性 `t-statistic` 基础门槛（多次试验时自动叠加多重检验惩罚）。
pub const MIN_OOS_T_STAT: f32 = 1.65;
/// 样本外扣费胜率硬门槛（%）。
pub const MIN_OOS_WIN_RATE_PCT: f32 = 51.0;
/// 样本外预测值与真实净收益方向皮尔逊信息系数（IC）硬门槛。
pub const MIN_OOS_IC: f32 = 0.02;
const MIN_ALLOWED_ENTRY_THRESHOLD_BPS: f32 = 1.0;
const MAX_ALLOWED_ENTRY_THRESHOLD_BPS: f32 = 500.0;
const INCUMBENT_REPLACE_TOLERANCE_BPS: f32 = 0.50;
const CANDIDATE_THRESHOLDS_BPS: [f32; 5] = [4.0, 6.0, 8.0, 10.0, 12.0];

pub const ML_FEATURE_NAMES: [&str; ML_FEATURE_COUNT] = [
    "spread_bps",
    "obi_top1",
    "obi_top5",
    "obi_top10",
    "book_pressure_bps",
    "depth_top5_usd_log",
    "ret_15s_bps",
    "ret_1m_bps",
    "ret_5m_bps",
    "ret_15m_bps",
    "realized_vol_5m_bps",
    "zscore_5m",
    "xs_momentum_rank",
    "lead_lag_div_bps",
    "spot_perp_basis_bps",
    "funding_rate_bps",
    "cross_funding_spread_bps",
    "ofi_top1_norm",
    "ofi_top5_norm",
    "vamp_pressure_bps",
    "book_slope_asymmetry",
    "depth_top10_usd_log",
    "quote_intensity_log",
    "hl_vs_binance_basis_bps",
    "hl_vs_binance_zscore",
    "btc_lead_ret_1m_bps",
    "minutes_to_next_funding",
    "minutes_since_last_funding",
    "hl_oi_change_1m_pct",
    "hl_oi_change_5m_pct",
    "hl_oracle_premium_bps",
    "hl_hourly_funding_bps",
    "hl_impact_spread_bps",
];

/// 单维特征在 GBDT 树分裂中的归一化增益贡献度。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MlFeatureImportance {
    pub feature_name: String,
    pub importance_pct: f32,
}

/// 服务端自动机器学习训练器与样本外统计门禁的实时可观测快照。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MlAutoTrainStatusSnapshot {
    pub auto_train_enabled: bool,
    pub training_in_progress: bool,
    pub stage: String,
    pub min_train_rows_required: usize,
    pub retrain_interval_secs: u64,
    pub active_generation: u64,
    pub active_entry_threshold_bps: f32,
    pub last_train_at_ms: Option<i64>,
    pub last_train_duration_ms: u64,
    pub last_train_rows: usize,
    pub last_oos_rows: usize,
    pub last_oos_signals: usize,
    pub last_oos_win_rate_pct: f32,
    pub last_oos_avg_net_bps: f32,
    pub last_oos_ic: f32,
    #[serde(default)]
    pub last_oos_t_stat: f32,
    /// 累计候选模型评估试验次数（用于多重检验 `t-stat` 惩罚校准，P0 #6）。
    #[serde(default)]
    pub total_trials: u64,
    /// 独立最终盲测分区（Final Holdout）15m 时间桶聚类稳健 `t-stat`。
    #[serde(default)]
    pub last_holdout_t_stat: f32,
    pub gate_passed: bool,
    pub gate_summary: String,
    pub top_features: Vec<MlFeatureImportance>,
}

impl Default for MlAutoTrainStatusSnapshot {
    fn default() -> Self {
        Self {
            auto_train_enabled: true,
            training_in_progress: false,
            stage: "collecting".to_string(),
            min_train_rows_required: DEFAULT_MIN_TRAIN_ROWS,
            retrain_interval_secs: (DEFAULT_RETRAIN_INTERVAL_MS / 1000) as u64,
            active_generation: 0,
            active_entry_threshold_bps: 6.0,
            last_train_at_ms: None,
            last_train_duration_ms: 0,
            last_train_rows: 0,
            last_oos_rows: 0,
            last_oos_signals: 0,
            last_oos_win_rate_pct: 0.0,
            last_oos_avg_net_bps: 0.0,
            last_oos_ic: 0.0,
            last_oos_t_stat: 0.0,
            total_trials: 0,
            last_holdout_t_stat: 0.0,
            gate_passed: false,
            gate_summary: "等待列式样本积累达标后自动启动首轮训练".to_string(),
            top_features: Vec::new(),
        }
    }
}

/// 扁平化 GBDT 二叉回归树节点（`feature_idx < 0` 表示叶节点，显式记录 `nan_goes_left` 保证训练与推理 NaN 路由一致）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GbdtNode {
    pub feature_idx: i16,
    pub threshold: f32,
    pub left_child: u16,
    pub right_child: u16,
    pub leaf_value: f32,
    #[serde(default)]
    pub nan_goes_left: bool,
}

/// 单棵定深直方图回归树（强制有向无环拓扑序与有界步数遍历）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlatGbdtTree {
    pub nodes: Vec<GbdtNode>,
}

impl FlatGbdtTree {
    /// 校验回归树拓扑结构合法性：非空、节点数 `<= MAX_TREE_NODES (255)`，且严格满足前向 DAG 拓扑序。
    pub fn validate(&self) -> Result<()> {
        if self.nodes.is_empty() {
            bail!("FlatGbdtTree nodes must not be empty");
        }
        let len = self.nodes.len();
        if len > MAX_TREE_NODES {
            bail!(
                "FlatGbdtTree node count {} exceeds MAX_TREE_NODES ({})",
                len,
                MAX_TREE_NODES
            );
        }
        for (i, node) in self.nodes.iter().enumerate() {
            if !node.leaf_value.is_finite() {
                bail!("FlatGbdtTree node {} leaf_value is non-finite", i);
            }
            if node.feature_idx < 0 {
                continue;
            }
            let feat_idx = node.feature_idx as usize;
            if feat_idx >= ML_FEATURE_COUNT {
                bail!(
                    "FlatGbdtTree node {} feature_idx {} out of bounds 0..{}",
                    i,
                    node.feature_idx,
                    ML_FEATURE_COUNT
                );
            }
            if !node.threshold.is_finite() {
                bail!("FlatGbdtTree node {} threshold is non-finite", i);
            }
            let left = node.left_child as usize;
            let right = node.right_child as usize;
            if left <= i || right <= i || left >= len || right >= len {
                bail!(
                    "FlatGbdtTree node {} violates strict topological DAG (left={}, right={}, len={})",
                    i,
                    left,
                    right,
                    len
                );
            }
        }
        Ok(())
    }

    /// 对 33 维无量纲特征向量执行零堆分配有界单树遍历预测。
    pub fn predict(&self, features: &[f32; ML_FEATURE_COUNT]) -> f32 {
        let max_steps = self.nodes.len().min(MAX_TREE_NODES);
        let mut idx = 0usize;
        for _ in 0..max_steps {
            let Some(node) = self.nodes.get(idx) else {
                return 0.0;
            };
            if node.feature_idx < 0 {
                return if node.leaf_value.is_finite() {
                    node.leaf_value
                } else {
                    0.0
                };
            }
            let Some(&f_val) = features.get(node.feature_idx as usize) else {
                return 0.0;
            };
            let next_idx = if f_val.is_nan() {
                if node.nan_goes_left {
                    node.left_child as usize
                } else {
                    node.right_child as usize
                }
            } else if f_val <= node.threshold {
                node.left_child as usize
            } else {
                node.right_child as usize
            };
            if next_idx <= idx {
                return 0.0;
            }
            idx = next_idx;
        }
        0.0
    }
}

/// 完成样本外非重叠去簇与 `t-statistic` 显著性门禁校验的多空双森林 GBDT 模型。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuantGbdtModel {
    pub generation: u64,
    pub trained_at_ms: i64,
    /// 训练与验证标签覆盖的最大因果截止时间戳（回测/重放时若 `effective_trained_up_to_ms() > current_replay_ts_ms` 强制拒用，杜绝未来模型前视泄漏）。
    #[serde(default)]
    pub trained_up_to_ms: i64,
    pub learning_rate: f32,
    pub entry_threshold_bps: f32,
    pub base_long_bps: f32,
    pub base_short_bps: f32,
    pub long_trees: Vec<FlatGbdtTree>,
    pub short_trees: Vec<FlatGbdtTree>,
    pub oos_win_rate_pct: f32,
    pub oos_avg_net_bps: f32,
    pub oos_ic: f32,
    #[serde(default)]
    pub oos_signals: usize,
    #[serde(default)]
    pub oos_t_stat: f32,
    pub top_features: Vec<MlFeatureImportance>,
}

/// 标准多空双森林 GBDT 模型类型别名。
pub type GbdtModel = QuantGbdtModel;

impl QuantGbdtModel {
    /// 返回模型训练与标签覆盖的真实因果截止时间戳（未显式填充 `trained_up_to_ms` 时回退 `trained_at_ms`）。
    #[inline]
    pub fn effective_trained_up_to_ms(&self) -> i64 {
        if self.trained_up_to_ms > 0 {
            self.trained_up_to_ms
        } else {
            self.trained_at_ms
        }
    }

    /// 严格校验模型在评估时刻 `eval_now_ms` 是否满足时间因果律（禁止任何使用了晚于 `eval_now_ms` 数据训练的未来模型参与评估）。
    #[inline]
    pub fn is_causal_at(&self, eval_now_ms: i64) -> bool {
        self.effective_trained_up_to_ms() <= eval_now_ms
    }
    /// 校验 GBDT 双森林模型的超参数有限性与全部子树的严格有向无环拓扑不变量。
    pub fn validate(&self) -> Result<()> {
        if self.long_trees.is_empty() && self.short_trees.is_empty() {
            bail!("GBDT model must contain at least one regression tree");
        }
        if !self.learning_rate.is_finite() || self.learning_rate <= 0.0 || self.learning_rate > 2.0
        {
            bail!("GBDT learning_rate must be finite and within (0.0, 2.0]");
        }
        if !self.entry_threshold_bps.is_finite()
            || self.entry_threshold_bps < MIN_ALLOWED_ENTRY_THRESHOLD_BPS
            || self.entry_threshold_bps > MAX_ALLOWED_ENTRY_THRESHOLD_BPS
        {
            bail!(
                "GBDT entry_threshold_bps must be within [{}, {}]",
                MIN_ALLOWED_ENTRY_THRESHOLD_BPS,
                MAX_ALLOWED_ENTRY_THRESHOLD_BPS
            );
        }
        if !self.base_long_bps.is_finite() || !self.base_short_bps.is_finite() {
            bail!("GBDT base scores must be finite");
        }
        for (idx, tree) in self.long_trees.iter().enumerate() {
            tree.validate()
                .with_context(|| format!("invalid long_trees[{}]", idx))?;
        }
        for (idx, tree) in self.short_trees.iter().enumerate() {
            tree.validate()
                .with_context(|| format!("invalid short_trees[{}]", idx))?;
        }
        Ok(())
    }

    /// 强制校验模型不仅结构合法，且其样本外（OOS）扣费净边际、非重叠信号数、胜率、IC 与 `t-statistic` 均通过机构级统计显著性门禁（阻断盲目导入未验证权重）。
    pub fn validate_for_activation(&self) -> Result<()> {
        self.validate()?;
        if self.trained_at_ms <= 0 {
            bail!("GBDT trained_at_ms must be positive");
        }
        if self.effective_trained_up_to_ms() < self.trained_at_ms {
            bail!(
                "GBDT effective_trained_up_to_ms ({}) must be >= trained_at_ms ({})",
                self.effective_trained_up_to_ms(),
                self.trained_at_ms
            );
        }
        if self.oos_signals < MIN_OOS_SIGNALS {
            bail!(
                "GBDT OOS non-overlapping signals {} < required minimum {}",
                self.oos_signals,
                MIN_OOS_SIGNALS
            );
        }
        if !self.oos_avg_net_bps.is_finite() || self.oos_avg_net_bps < MIN_OOS_AVG_NET_BPS {
            bail!(
                "GBDT OOS net mean edge {:?} bps < required minimum +{:.2} bps",
                self.oos_avg_net_bps,
                MIN_OOS_AVG_NET_BPS
            );
        }
        if !self.oos_t_stat.is_finite() || self.oos_t_stat < MIN_OOS_T_STAT {
            bail!(
                "GBDT OOS t-statistic {:?} < required statistical significance {:.2}",
                self.oos_t_stat,
                MIN_OOS_T_STAT
            );
        }
        if !self.oos_win_rate_pct.is_finite()
            || self.oos_win_rate_pct < MIN_OOS_WIN_RATE_PCT
            || self.oos_win_rate_pct > 100.0
        {
            bail!(
                "GBDT OOS win_rate_pct {:?} outside [{:.1}%, 100%]",
                self.oos_win_rate_pct,
                MIN_OOS_WIN_RATE_PCT
            );
        }
        if !self.oos_ic.is_finite() || self.oos_ic < MIN_OOS_IC || self.oos_ic > 1.0 {
            bail!(
                "GBDT OOS IC {:?} < required minimum {:.3}",
                self.oos_ic,
                MIN_OOS_IC
            );
        }
        Ok(())
    }

    /// 预测未来 15 分钟做多方向扣除双边吃单手续费与点差后的预期净收益（bps）。
    pub fn predict_long_bps(&self, features: &[f32; ML_FEATURE_COUNT]) -> f32 {
        let mut sum = self.base_long_bps;
        for tree in &self.long_trees {
            sum += self.learning_rate * tree.predict(features);
        }
        sum
    }

    /// 预测未来 15 分钟做空方向扣除双边吃单手续费与点差后的预期净收益（bps）。
    pub fn predict_short_bps(&self, features: &[f32; ML_FEATURE_COUNT]) -> f32 {
        let mut sum = self.base_short_bps;
        for tree in &self.short_trees {
            sum += self.learning_rate * tree.predict(features);
        }
        sum
    }

    /// 从离线 JSON 文本反序列化并强制执行有向无环树结构校验。
    pub fn from_json_str(payload: &str) -> Result<Self> {
        let model: Self = serde_json::from_str(payload).context("parse offline GBDT JSON")?;
        model.validate()?;
        Ok(model)
    }

    /// 将当前 GBDT 双森林模型序列化为标准化 JSON 字符串。
    pub fn to_json_string(&self) -> Result<String> {
        serde_json::to_string_pretty(self).context("serialize QuantGbdtModel to JSON")
    }
}

#[derive(Clone, Copy)]
struct OosEvalMetrics {
    oos_rows: usize,
    signals: usize,
    clusters: usize,
    win_rate_pct: f32,
    avg_net_bps: f32,
    t_stat: f32,
    ic: f32,
}

struct FourWayPurgedSlices<'a> {
    train: &'a [CompactTrainingSample],
    val: &'a [CompactTrainingSample],
    oos: &'a [CompactTrainingSample],
    holdout: &'a [CompactTrainingSample],
}

/// 从实时币种特征快照按列式存储一致顺序抽取 33 维无量纲输入向量（完整覆盖第 `38..=41` 列 Hyperliquid 链上特征）。
pub fn extract_ml_features_from_snapshot(s: &SymbolFeatureSnapshot) -> [f32; ML_FEATURE_COUNT] {
    [
        s.spread_bps,
        s.obi_top1,
        s.obi_top5,
        s.obi_top10,
        s.book_pressure_bps,
        s.depth_top5_usd_log,
        s.ret_15s_bps,
        s.ret_1m_bps,
        s.ret_5m_bps,
        s.ret_15m_bps,
        s.realized_vol_5m_bps,
        s.zscore_5m,
        s.xs_momentum_rank,
        s.lead_lag_div_bps,
        s.spot_perp_basis_bps,
        s.funding_rate_bps,
        s.cross_funding_spread_bps,
        s.ofi_top1_norm,
        s.ofi_top5_norm,
        s.vamp_pressure_bps,
        s.book_slope_asymmetry,
        s.depth_top10_usd_log,
        s.quote_intensity_log,
        s.hl_vs_binance_basis_bps,
        s.hl_vs_binance_zscore,
        s.btc_lead_ret_1m_bps,
        s.minutes_to_next_funding,
        s.minutes_since_last_funding,
        s.hl_oi_change_1m_pct,
        s.hl_oi_change_5m_pct,
        s.hl_oracle_premium_bps,
        s.hl_hourly_funding_bps,
        s.hl_impact_spread_bps,
    ]
}

/// 负责监控本地列式样本库规模、后台三段式 Purged-Embargo 训练 GBDT、按币种 15m 非重叠盲测门禁与线上原子热更新。
#[derive(Clone)]
pub struct QuantAutoTrainer {
    enabled: bool,
    storage_dir: PathBuf,
    min_train_rows: usize,
    retrain_interval_ms: i64,
    embargo_horizon_ms: i64,
    training_flag: Arc<AtomicBool>,
    active_model: Arc<RwLock<Option<Arc<QuantGbdtModel>>>>,
    status: Arc<RwLock<MlAutoTrainStatusSnapshot>>,
}

impl QuantAutoTrainer {
    /// 从环境变量与指定特征目录初始化自动训练器，并校验恢复磁盘上已通过 OOS 门禁的历史有效模型。
    pub fn from_env(storage_dir: PathBuf) -> Self {
        let enabled = env::var("ARB_ML_AUTO_TRAIN_ENABLED")
            .ok()
            .map(|v| !matches!(v.trim().to_lowercase().as_str(), "0" | "false" | "off"))
            .unwrap_or(true);
        let min_rows = env::var("ARB_ML_MIN_TRAIN_ROWS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(DEFAULT_MIN_TRAIN_ROWS);
        let interval_ms = env::var("ARB_ML_RETRAIN_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<i64>().ok())
            .map(|s| (s.max(60)) * 1_000)
            .unwrap_or(DEFAULT_RETRAIN_INTERVAL_MS);
        Self::new_with_options(
            storage_dir,
            enabled,
            min_rows,
            interval_ms,
            LABEL_HORIZON_15M_MS,
        )
    }

    /// 使用显式样本门槛、重训间隔与隔离带窗口创建自动训练器。
    pub fn new_with_options(
        storage_dir: PathBuf,
        enabled: bool,
        min_train_rows: usize,
        retrain_interval_ms: i64,
        embargo_horizon_ms: i64,
    ) -> Self {
        let loaded_model = load_persisted_model(&storage_dir).map(Arc::new);
        let mut init_status = load_persisted_status(&storage_dir).unwrap_or_default();
        init_status.auto_train_enabled = enabled;
        init_status.training_in_progress = false;
        init_status.min_train_rows_required = min_train_rows.max(40);
        init_status.retrain_interval_secs = (retrain_interval_ms.max(1_000) / 1000) as u64;
        if let Some(ref m) = loaded_model {
            init_status.stage = "active".to_string();
            init_status.active_generation = m.generation;
            init_status.active_entry_threshold_bps = m.entry_threshold_bps;
            init_status.last_oos_signals = m.oos_signals;
            init_status.last_oos_win_rate_pct = m.oos_win_rate_pct;
            init_status.last_oos_avg_net_bps = m.oos_avg_net_bps;
            init_status.last_oos_ic = m.oos_ic;
            init_status.last_oos_t_stat = m.oos_t_stat;
            init_status.top_features = m.top_features.clone();
        }
        Self {
            enabled,
            storage_dir,
            min_train_rows: min_train_rows.max(40),
            retrain_interval_ms: retrain_interval_ms.max(1_000),
            embargo_horizon_ms: embargo_horizon_ms.max(0),
            training_flag: Arc::new(AtomicBool::new(false)),
            active_model: Arc::new(RwLock::new(loaded_model)),
            status: Arc::new(RwLock::new(init_status)),
        }
    }

    /// 获取当前已上线生效的 GBDT 模型只读引用。
    pub fn active_model(&self) -> Option<Arc<QuantGbdtModel>> {
        self.active_model.read().clone()
    }

    /// 严格校验并热加载外部离线训练导出的 GBDT JSON 模型：
    /// 1. 强制校验无环 DAG 拓扑、特征维度索引及 OOS 统计显著性元数据；
    /// 2. 必须在本机 Parquet 特征湖的四段式 Purged OOS 与 Final Holdout 分区上独立复核通过（缺失本地特征湖直接拒单，严禁信任外部自报指标，P0 #6）。
    pub fn import_external_gbdt_json(&self, json_payload: &str) -> Result<u64> {
        let mut model = QuantGbdtModel::from_json_str(json_payload)?;
        model.validate_for_activation()?;

        if !self.storage_dir.is_dir() {
            bail!("外部导入 GBDT 模型必须通过本地 Parquet 特征库 OOS 与 Holdout 盲测复核（特征目录不存在）");
        }
        let samples = load_sliding_window_samples(&self.storage_dir)
            .context("读取本地 Parquet 特征库失败，拒绝盲信外部模型")?;
        if samples.len() < self.min_train_rows {
            bail!(
                "外部导入 GBDT 模型必须通过本地 Parquet 特征库 OOS 与 Holdout 盲测复核（当前样本 {} < {}）",
                samples.len(),
                self.min_train_rows
            );
        }
        let splits = split_purged_four_way(&samples, self.embargo_horizon_ms)?;
        let decluster_ms = derive_decluster_gap_ms(self.embargo_horizon_ms);
        let live_oos = evaluate_model_on_oos(&model, splits.oos, decluster_ms);
        let live_holdout = evaluate_model_on_oos(&model, splits.holdout, decluster_ms);
        let incumbent = self.active_model.read().clone();
        let next_trials = self.status.read().total_trials.saturating_add(1);
        let (passed, reason) = check_oos_promotion_gate(
            &live_oos,
            &live_holdout,
            incumbent.as_deref(),
            splits.oos,
            decluster_ms,
            next_trials,
        );
        if !passed {
            self.status.write().total_trials = next_trials;
            bail!("外部导入 GBDT 模型未通过本地样本外与终审盲测门禁: {}", reason);
        }
        model.oos_signals = live_oos.signals;
        model.oos_win_rate_pct = live_oos.win_rate_pct;
        model.oos_avg_net_bps = live_oos.avg_net_bps;
        model.oos_ic = live_oos.ic;
        model.oos_t_stat = live_oos.t_stat;
        let local_samples_max_ts = samples.iter().map(|s| s.timestamp_ms).max().unwrap_or(0);
        let min_causal_bound_ms = local_samples_max_ts.saturating_add(self.embargo_horizon_ms.max(0));
        model.trained_up_to_ms = model
            .effective_trained_up_to_ms()
            .max(model.trained_at_ms)
            .max(min_causal_bound_ms);

        let next_gen = self.status.read().active_generation.max(model.generation) + 1;
        model.generation = next_gen;
        persist_json_atomic(&self.storage_dir.join(ACTIVE_MODEL_FILENAME), &model)?;
        let mut st = self.status.write();
        st.total_trials = next_trials;
        st.stage = "active".to_string();
        st.active_generation = next_gen;
        st.active_entry_threshold_bps = model.entry_threshold_bps;
        st.last_oos_signals = model.oos_signals;
        st.last_oos_win_rate_pct = model.oos_win_rate_pct;
        st.last_oos_avg_net_bps = model.oos_avg_net_bps;
        st.last_oos_ic = model.oos_ic;
        st.last_oos_t_stat = model.oos_t_stat;
        st.last_holdout_t_stat = live_holdout.t_stat;
        st.gate_passed = true;
        st.gate_summary = format!(
            "已通过本地 Purged OOS (t={:.2}) 与 Holdout (t={:.2}) 双门禁热加载模型 v{}",
            model.oos_t_stat, live_holdout.t_stat, next_gen
        );
        st.top_features = model.top_features.clone();
        let _ = persist_json_atomic(&self.storage_dir.join(STATUS_STATE_FILENAME), &*st);
        *self.active_model.write() = Some(Arc::new(model));
        Ok(next_gen)
    }

    /// 仅供单元测试在无本地 Parquet 特征湖时直接绑定已校验 DAG 结构的合成模型。
    #[doc(hidden)]
    pub fn bind_synthetic_model_for_test(&self, mut model: QuantGbdtModel) -> Result<u64> {
        model.validate_for_activation()?;
        let next_gen = self.status.read().active_generation.max(model.generation) + 1;
        model.generation = next_gen;
        let mut st = self.status.write();
        st.stage = "active".to_string();
        st.active_generation = next_gen;
        st.active_entry_threshold_bps = model.entry_threshold_bps;
        st.gate_passed = true;
        *self.active_model.write() = Some(Arc::new(model));
        Ok(next_gen)
    }

    /// 返回当前自动训练状态与样本外门禁指标快照。
    pub fn status_snapshot(&self, total_flushed_rows: u64) -> MlAutoTrainStatusSnapshot {
        let mut snap = self.status.read().clone();
        snap.training_in_progress = self.training_flag.load(Ordering::Relaxed);
        if snap.active_generation == 0 && snap.last_train_at_ms.is_none() {
            snap.stage = "collecting".to_string();
            snap.gate_summary = format!(
                "已积累 {} / {} 条对齐样本，达标后自动启动首轮训练",
                total_flushed_rows, self.min_train_rows
            );
        }
        snap
    }

    /// 在新一批列式样本刷盘后检查是否满足自动训练条件。
    pub fn maybe_schedule_background_train(&self, flushed_rows_total: u64, now_ms: i64) {
        if !self.enabled || (flushed_rows_total as usize) < self.min_train_rows {
            return;
        }
        {
            let st = self.status.read();
            let cooldown = if st.active_generation > 0 {
                self.retrain_interval_ms
            } else {
                BOOTSTRAP_RETRY_INTERVAL_MS.min(self.retrain_interval_ms)
            };
            if let Some(prev_ms) = st.last_train_at_ms {
                if now_ms.saturating_sub(prev_ms) < cooldown {
                    return;
                }
            }
        }
        if self.training_flag.swap(true, Ordering::AcqRel) {
            return;
        }
        let trainer = self.clone();
        let _ = std::thread::Builder::new()
            .name("quant-gbdt-trainer".to_string())
            .spawn(move || {
                if let Err(err) = trainer.execute_training_locked(now_ms) {
                    warn!(error = %err, "后台自动 GBDT 模型训练异常终止");
                }
                trainer.training_flag.store(false, Ordering::Release);
            });
    }

    /// 同步执行一次完整三段式 Purged-Embargo 训练、独立验证集阈值标定与按币种 15m 非重叠样本外盲测门禁。
    pub fn run_training_sync(&self, now_ms: i64) -> Result<MlAutoTrainStatusSnapshot> {
        if self.training_flag.swap(true, Ordering::AcqRel) {
            bail!("后台已有正在执行的训练任务，请稍候");
        }
        let res = self.execute_training_locked(now_ms);
        self.training_flag.store(false, Ordering::Release);
        res
    }

    fn execute_training_locked(&self, now_ms: i64) -> Result<MlAutoTrainStatusSnapshot> {
        let started = Instant::now();
        // 无论后续切分或样本检查是否提前失败，均立即写入本次尝试时间戳以遵守冷却周期，防止每批刷盘无限触发重训（P0 #6）。
        {
            let mut st = self.status.write();
            st.last_train_at_ms = Some(now_ms);
            let _ = persist_json_atomic(&self.storage_dir.join(STATUS_STATE_FILENAME), &*st);
        }
        let samples = load_sliding_window_samples(&self.storage_dir)?;
        if samples.len() < self.min_train_rows {
            let mut st = self.status.write();
            st.last_train_at_ms = Some(now_ms);
            st.last_train_rows = samples.len();
            st.gate_passed = false;
            st.gate_summary = format!(
                "当前可读样本 {} 条，未达到最低训练门槛 {} 条",
                samples.len(),
                self.min_train_rows
            );
            let _ = persist_json_atomic(&self.storage_dir.join(STATUS_STATE_FILENAME), &*st);
            return Ok(st.clone());
        }

        let splits = match split_purged_four_way(&samples, self.embargo_horizon_ms) {
            Ok(s) => s,
            Err(err) => {
                let mut st = self.status.write();
                st.last_train_at_ms = Some(now_ms);
                st.gate_passed = false;
                st.gate_summary = format!("四段式 Purged-Embargo 切分未就绪: {}", err);
                let _ = persist_json_atomic(&self.storage_dir.join(STATUS_STATE_FILENAME), &*st);
                return Err(err);
            }
        };
        let decluster_ms = derive_decluster_gap_ms(self.embargo_horizon_ms);
        let next_gen = self.status.read().active_generation + 1;
        let next_trials = self.status.read().total_trials.saturating_add(1);
        let candidate =
            fit_dual_gbdt_model(splits.train, splits.val, next_gen, now_ms, decluster_ms);
        candidate.validate()?;
        let oos_metrics = evaluate_model_on_oos(&candidate, splits.oos, decluster_ms);
        let holdout_metrics = evaluate_model_on_oos(&candidate, splits.holdout, decluster_ms);
        let elapsed_ms = started.elapsed().as_millis() as u64;

        let incumbent = self.active_model.read().clone();
        let (passed, reason) = check_oos_promotion_gate(
            &oos_metrics,
            &holdout_metrics,
            incumbent.as_deref(),
            splits.oos,
            decluster_ms,
            next_trials,
        );

        let mut st = self.status.write();
        st.last_train_at_ms = Some(now_ms);
        st.last_train_duration_ms = elapsed_ms;
        st.last_train_rows = splits.train.len();
        st.last_oos_rows = oos_metrics.oos_rows;
        st.last_oos_signals = oos_metrics.signals;
        st.last_oos_win_rate_pct = oos_metrics.win_rate_pct;
        st.last_oos_avg_net_bps = oos_metrics.avg_net_bps;
        st.last_oos_ic = oos_metrics.ic;
        st.last_oos_t_stat = oos_metrics.t_stat;
        st.last_holdout_t_stat = holdout_metrics.t_stat;
        st.total_trials = next_trials;
        st.gate_passed = passed;
        st.gate_summary = reason;

        if passed {
            let mut promoted = candidate;
            promoted.oos_signals = oos_metrics.signals;
            promoted.oos_win_rate_pct = oos_metrics.win_rate_pct;
            promoted.oos_avg_net_bps = oos_metrics.avg_net_bps;
            promoted.oos_ic = oos_metrics.ic;
            promoted.oos_t_stat = oos_metrics.t_stat;
            promoted.validate_for_activation()?;
            persist_json_atomic(&self.storage_dir.join(ACTIVE_MODEL_FILENAME), &promoted)?;
            st.stage = "active".to_string();
            st.active_generation = promoted.generation;
            st.active_entry_threshold_bps = promoted.entry_threshold_bps;
            st.top_features = promoted.top_features.clone();
            *self.active_model.write() = Some(Arc::new(promoted));
            info!(
                generation = st.active_generation,
                train_rows = st.last_train_rows,
                oos_rows = st.last_oos_rows,
                oos_signals = st.last_oos_signals,
                oos_win_rate = st.last_oos_win_rate_pct,
                oos_avg_bps = st.last_oos_avg_net_bps,
                oos_t_stat = st.last_oos_t_stat,
                duration_ms = elapsed_ms,
                "新 GBDT 模型通过按币种 15m 非重叠样本外显著性门禁并已热加载上线"
            );
        } else if st.active_generation == 0 {
            st.stage = "rejected_oos".to_string();
            st.top_features = candidate.top_features;
        }
        let _ = persist_json_atomic(&self.storage_dir.join(STATUS_STATE_FILENAME), &*st);
        Ok(st.clone())
    }
}

/// 强制按完整 `>= 15m`（`900_000ms`）非重叠远期收益窗口执行每币种独立去簇，彻底根除 `2.5m` 短间隔重复计数漏洞。
fn derive_decluster_gap_ms(embargo_ms: i64) -> i64 {
    embargo_ms.max(LABEL_HORIZON_15M_MS)
}

fn load_sliding_window_samples(base_dir: &Path) -> Result<Vec<CompactTrainingSample>> {
    let (files, _, _) = scan_parquet_dir(base_dir);
    let mut collected = Vec::new();
    for entry in files {
        let path = base_dir.join(&entry.file_name);
        if let Ok(mut batch) = read_parquet_compact_samples(&path) {
            collected.append(&mut batch);
        }
        if collected.len() >= MAX_SLIDING_WINDOW_ROWS {
            break;
        }
    }
    collected.sort_by_key(|r| (r.timestamp_ms, r.symbol_hash));
    if collected.len() > MAX_SLIDING_WINDOW_ROWS {
        let drop_cnt = collected.len() - MAX_SLIDING_WINDOW_ROWS;
        collected.drain(0..drop_cnt);
    }
    Ok(collected)
}

/// 严格四段式时间因果切分（`Train 55% | Val 15% | OOS 15% | Final Holdout 15%`），
/// 在三道边界均强制剥离 `effective_purge_ms = embargo_ms + MAX_LABEL_JITTER_MS (930s)`，彻底消除 30s 尾部标签泄漏（P0 #6）。
fn split_purged_four_way(
    samples: &[CompactTrainingSample],
    embargo_ms: i64,
) -> Result<FourWayPurgedSlices<'_>> {
    let n = samples.len();
    let val_start_idx = (n * TRAIN_SPLIT_PCT) / 100;
    let oos_start_idx = (n * VAL_END_SPLIT_PCT) / 100;
    let holdout_start_idx = (n * OOS_END_SPLIT_PCT) / 100;
    if val_start_idx < MIN_TRAIN_PARTITION_ROWS
        || oos_start_idx.saturating_sub(val_start_idx) < MIN_VAL_PARTITION_ROWS
        || holdout_start_idx.saturating_sub(oos_start_idx) < MIN_OOS_ROWS
        || n.saturating_sub(holdout_start_idx) < MIN_HOLDOUT_ROWS
    {
        bail!("四段式切分后 Train/Val/OOS/Holdout 样本数量不足");
    }

    let effective_purge_ms = embargo_ms.max(0).saturating_add(MAX_LABEL_JITTER_MS);

    let val_start_ts = samples[val_start_idx].timestamp_ms;
    let train_cutoff_ts = val_start_ts.saturating_sub(effective_purge_ms);
    let mut train_end = val_start_idx;
    while train_end > 0 && samples[train_end - 1].timestamp_ms > train_cutoff_ts {
        train_end -= 1;
    }
    if train_end < MIN_TRAIN_PARTITION_ROWS / 2 {
        bail!(
            "Purged-Embargo 拦截：扣除 {}ms Train->Val 隔离带后有效训练样本仅剩 {} 条",
            effective_purge_ms,
            train_end
        );
    }

    let oos_start_ts = samples[oos_start_idx].timestamp_ms;
    let val_cutoff_ts = oos_start_ts.saturating_sub(effective_purge_ms);
    let mut val_end = oos_start_idx;
    while val_end > val_start_idx && samples[val_end - 1].timestamp_ms > val_cutoff_ts {
        val_end -= 1;
    }
    if val_end.saturating_sub(val_start_idx) < MIN_VAL_PARTITION_ROWS {
        bail!(
            "Purged-Embargo 拦截：扣除 {}ms Val->OOS 隔离带后有效验证集仅剩 {} 条 (< {})",
            effective_purge_ms,
            val_end.saturating_sub(val_start_idx),
            MIN_VAL_PARTITION_ROWS
        );
    }

    let holdout_start_ts = samples[holdout_start_idx].timestamp_ms;
    let oos_cutoff_ts = holdout_start_ts.saturating_sub(effective_purge_ms);
    let mut oos_end = holdout_start_idx;
    while oos_end > oos_start_idx && samples[oos_end - 1].timestamp_ms > oos_cutoff_ts {
        oos_end -= 1;
    }
    if oos_end.saturating_sub(oos_start_idx) < MIN_OOS_ROWS / 2 {
        bail!(
            "Purged-Embargo 拦截：扣除 {}ms OOS->Holdout 隔离带后有效 OOS 样本仅剩 {} 条",
            effective_purge_ms,
            oos_end.saturating_sub(oos_start_idx)
        );
    }

    Ok(FourWayPurgedSlices {
        train: &samples[..train_end],
        val: &samples[val_start_idx..val_end],
        oos: &samples[oos_start_idx..oos_end],
        holdout: &samples[holdout_start_idx..],
    })
}

fn fit_dual_gbdt_model(
    train: &[CompactTrainingSample],
    val: &[CompactTrainingSample],
    generation: u64,
    now_ms: i64,
    decluster_ms: i64,
) -> QuantGbdtModel {
    let thresholds = compute_feature_quantile_thresholds(train);
    let long_targets: Vec<f32> = train.iter().map(|r| r.net_long_15m_bps).collect();
    let short_targets: Vec<f32> = train.iter().map(|r| r.net_short_15m_bps).collect();

    let mut feature_gains = [0.0f64; ML_FEATURE_COUNT];
    let (base_long, long_trees) =
        fit_directional_forest(train, &long_targets, &thresholds, &mut feature_gains);
    let (base_short, short_trees) =
        fit_directional_forest(train, &short_targets, &thresholds, &mut feature_gains);

    let max_sample_horizon_ms = train
        .iter()
        .chain(val.iter())
        .map(|s| s.timestamp_ms.saturating_add(LABEL_HORIZON_15M_MS))
        .max()
        .unwrap_or(now_ms)
        .max(now_ms.max(1));
    let mut model = QuantGbdtModel {
        generation,
        trained_at_ms: now_ms.max(1),
        trained_up_to_ms: max_sample_horizon_ms,
        learning_rate: LEARNING_RATE,
        entry_threshold_bps: 6.0,
        base_long_bps: base_long,
        base_short_bps: base_short,
        long_trees,
        short_trees,
        oos_win_rate_pct: 0.0,
        oos_avg_net_bps: 0.0,
        oos_ic: 0.0,
        oos_signals: 0,
        oos_t_stat: 0.0,
        top_features: summarize_top_features(&feature_gains),
    };
    model.entry_threshold_bps = calibrate_entry_threshold_on_val(&model, val, decluster_ms);
    model
}

/// 按 `symbol_hash` 分层均匀抽样计算特征分位阈值，消除 `step_by` 与 `(timestamp, symbol)` 排序共振导致的币种采样偏斜，并跳过 `NaN`（P0 #6）。
fn compute_feature_quantile_thresholds(
    train: &[CompactTrainingSample],
) -> [[f32; QUANTILE_BINS]; ML_FEATURE_COUNT] {
    let mut grid = [[0.0f32; QUANTILE_BINS]; ML_FEATURE_COUNT];
    if train.is_empty() {
        return grid;
    }
    let mut by_sym: HashMap<u64, Vec<usize>> = HashMap::new();
    for (idx, row) in train.iter().enumerate() {
        by_sym.entry(row.symbol_hash).or_default().push(idx);
    }
    let sym_cnt = by_sym.len().max(1);
    let per_sym_budget = (2_048 / sym_cnt).clamp(8, 256);
    let mut sampled_indices: Vec<usize> = Vec::with_capacity(2_048);
    let mut sym_keys: Vec<u64> = by_sym.keys().copied().collect();
    sym_keys.sort_unstable();
    for sym_h in sym_keys {
        if let Some(idxs) = by_sym.get(&sym_h) {
            let stride = (idxs.len() / per_sym_budget).max(1);
            for &i in idxs.iter().step_by(stride) {
                sampled_indices.push(i);
            }
        }
    }

    for (f_idx, bins) in grid.iter_mut().enumerate() {
        let mut vals: Vec<f32> = sampled_indices
            .iter()
            .map(|&i| train[i].features[f_idx])
            .filter(|v| v.is_finite())
            .collect();
        vals.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        if vals.is_empty() {
            continue;
        }
        for (b_i, slot) in bins.iter_mut().enumerate() {
            let q_pos = ((b_i + 1) * vals.len()) / (QUANTILE_BINS + 1);
            *slot = vals[q_pos.min(vals.len() - 1)];
        }
    }
    grid
}

fn fit_directional_forest(
    train: &[CompactTrainingSample],
    targets: &[f32],
    thresholds: &[[f32; QUANTILE_BINS]; ML_FEATURE_COUNT],
    feature_gains: &mut [f64; ML_FEATURE_COUNT],
) -> (f32, Vec<FlatGbdtTree>) {
    let n = train.len().max(1) as f64;
    let base = (targets.iter().map(|&v| v as f64).sum::<f64>() / n) as f32;
    let mut preds = vec![base; train.len()];
    let mut residuals = vec![0.0f32; train.len()];
    let all_indices: Vec<usize> = (0..train.len()).collect();
    let mut trees = Vec::with_capacity(NUM_TREES);

    for _ in 0..NUM_TREES {
        for i in 0..train.len() {
            residuals[i] = (targets[i] - preds[i]).clamp(-GRADIENT_CLIP_BPS, GRADIENT_CLIP_BPS);
        }
        let mut nodes = Vec::with_capacity(15);
        build_tree_recursive(
            train,
            &residuals,
            &all_indices,
            thresholds,
            0,
            &mut nodes,
            feature_gains,
        );
        let tree = FlatGbdtTree { nodes };
        for (i, sample) in train.iter().enumerate() {
            preds[i] += LEARNING_RATE * tree.predict(&sample.features);
        }
        trees.push(tree);
    }
    (base, trees)
}

fn build_tree_recursive(
    train: &[CompactTrainingSample],
    residuals: &[f32],
    indices: &[usize],
    thresholds: &[[f32; QUANTILE_BINS]; ML_FEATURE_COUNT],
    depth: usize,
    nodes: &mut Vec<GbdtNode>,
    feature_gains: &mut [f64; ML_FEATURE_COUNT],
) -> u16 {
    let sum_g: f64 = indices.iter().map(|&i| residuals[i] as f64).sum();
    let n_total = indices.len();
    let leaf_val = (sum_g / ((n_total as f64) + L2_REG_LAMBDA)) as f32;
    let cur_idx = nodes.len() as u16;
    nodes.push(GbdtNode {
        feature_idx: -1,
        threshold: 0.0,
        left_child: 0,
        right_child: 0,
        leaf_value: leaf_val,
        nan_goes_left: false,
    });

    if depth >= TREE_MAX_DEPTH
        || n_total < MIN_CHILD_SAMPLES * 2
        || nodes.len() + 2 > MAX_TREE_NODES
    {
        return cur_idx;
    }
    let Some((best_feat, best_thr, best_gain, nan_goes_left)) =
        find_best_histogram_split(train, residuals, indices, thresholds, sum_g)
    else {
        return cur_idx;
    };

    let (left_idx, right_idx): (Vec<usize>, Vec<usize>) = indices.iter().copied().partition(|&i| {
        let x = train[i].features[best_feat];
        if x.is_nan() {
            nan_goes_left
        } else {
            x <= best_thr
        }
    });
    if left_idx.len() < MIN_CHILD_SAMPLES || right_idx.len() < MIN_CHILD_SAMPLES {
        return cur_idx;
    }

    feature_gains[best_feat] += best_gain;
    let left_child = build_tree_recursive(
        train,
        residuals,
        &left_idx,
        thresholds,
        depth + 1,
        nodes,
        feature_gains,
    );
    let right_child = build_tree_recursive(
        train,
        residuals,
        &right_idx,
        thresholds,
        depth + 1,
        nodes,
        feature_gains,
    );
    nodes[cur_idx as usize] = GbdtNode {
        feature_idx: best_feat as i16,
        threshold: best_thr,
        left_child,
        right_child,
        leaf_value: leaf_val,
        nan_goes_left,
    };
    cur_idx
}

fn find_best_histogram_split(
    train: &[CompactTrainingSample],
    residuals: &[f32],
    indices: &[usize],
    thresholds: &[[f32; QUANTILE_BINS]; ML_FEATURE_COUNT],
    parent_sum_g: f64,
) -> Option<(usize, f32, f64, bool)> {
    let n_total = indices.len();
    let parent_score = (parent_sum_g * parent_sum_g) / ((n_total as f64) + L2_REG_LAMBDA);
    let mut best: Option<(usize, f32, f64, bool)> = None;

    for (f_idx, bins) in thresholds.iter().enumerate() {
        let mut bucket_g = [0.0f64; QUANTILE_BINS + 1];
        let mut bucket_n = [0usize; QUANTILE_BINS + 1];
        let mut nan_g = 0.0f64;
        let mut nan_n = 0usize;
        for &row_i in indices {
            let x = train[row_i].features[f_idx];
            if x.is_nan() {
                nan_g += residuals[row_i] as f64;
                nan_n += 1;
                continue;
            }
            let mut b = QUANTILE_BINS;
            for (k, &thr) in bins.iter().enumerate() {
                if x <= thr {
                    b = k;
                    break;
                }
            }
            bucket_g[b] += residuals[row_i] as f64;
            bucket_n[b] += 1;
        }

        let mut fin_left_g = 0.0f64;
        let mut fin_left_n = 0usize;
        for k in 0..QUANTILE_BINS {
            fin_left_g += bucket_g[k];
            fin_left_n += bucket_n[k];
            for nan_left in [false, true] {
                let (left_g, left_n) = if nan_left {
                    (fin_left_g + nan_g, fin_left_n + nan_n)
                } else {
                    (fin_left_g, fin_left_n)
                };
                let right_n = n_total.saturating_sub(left_n);
                if left_n < MIN_CHILD_SAMPLES || right_n < MIN_CHILD_SAMPLES {
                    continue;
                }
                let right_g = parent_sum_g - left_g;
                let gain = (left_g * left_g) / ((left_n as f64) + L2_REG_LAMBDA)
                    + (right_g * right_g) / ((right_n as f64) + L2_REG_LAMBDA)
                    - parent_score;
                if gain > MIN_SPLIT_GAIN && best.is_none_or(|(_, _, bg, _)| gain > bg) {
                    let default_nan_left = if nan_n == 0 { left_n >= right_n } else { nan_left };
                    best = Some((f_idx, bins[k], gain, default_nan_left));
                }
            }
        }
    }
    best
}

fn calibrate_entry_threshold_on_val(
    model: &QuantGbdtModel,
    val_slice: &[CompactTrainingSample],
    decluster_ms: i64,
) -> f32 {
    let mut best_thr = 6.0f32;
    let mut best_obj = f64::NEG_INFINITY;

    for thr in CANDIDATE_THRESHOLDS_BPS {
        let mut cnt = 0usize;
        let mut sum_bps = 0.0f64;
        let mut last_long_by_sym: HashMap<u64, i64> = HashMap::new();
        let mut last_short_by_sym: HashMap<u64, i64> = HashMap::new();

        for r in val_slice {
            let pl = model.predict_long_bps(&r.features);
            let ps = model.predict_short_bps(&r.features);
            if pl >= thr && pl >= ps {
                let due = last_long_by_sym
                    .get(&r.symbol_hash)
                    .is_none_or(|&prev_ts| r.timestamp_ms.saturating_sub(prev_ts) >= decluster_ms);
                if due {
                    last_long_by_sym.insert(r.symbol_hash, r.timestamp_ms);
                    cnt += 1;
                    sum_bps += r.net_long_15m_bps as f64;
                }
            } else if ps >= thr && ps > pl {
                let due = last_short_by_sym
                    .get(&r.symbol_hash)
                    .is_none_or(|&prev_ts| r.timestamp_ms.saturating_sub(prev_ts) >= decluster_ms);
                if due {
                    last_short_by_sym.insert(r.symbol_hash, r.timestamp_ms);
                    cnt += 1;
                    sum_bps += r.net_short_15m_bps as f64;
                }
            }
        }
        if cnt >= MIN_VAL_CALIBRATION_SIGNALS.min(val_slice.len()) {
            let avg = sum_bps / (cnt as f64);
            let obj = avg * ((cnt as f64).sqrt());
            if obj > best_obj {
                best_obj = obj;
                best_thr = thr;
            }
        }
    }
    best_thr
}

/// 在未见过的样本外分区上执行单币 `>= 15m` 去簇，并按 15m 时间桶做聚类稳健（Cluster-Robust）`t-statistic` 核算，
/// 彻底杜绝同一时间戳 8 个币种共振被当作 8 个独立样本把 `t` 虚增 `sqrt(8)` 倍（P0 #6）。
fn evaluate_model_on_oos(
    model: &QuantGbdtModel,
    oos: &[CompactTrainingSample],
    decluster_ms: i64,
) -> OosEvalMetrics {
    let thr = model.entry_threshold_bps;
    let bucket_width_ms = decluster_ms.max(LABEL_HORIZON_15M_MS);
    let mut wins = 0usize;
    let mut signals = 0usize;
    let mut sum_signal_bps = 0.0f64;
    let mut bucket_sums: HashMap<i64, (f64, usize)> = HashMap::new();
    let mut pred_dir = Vec::with_capacity(oos.len());
    let mut real_dir = Vec::with_capacity(oos.len());
    let mut last_long_by_sym: HashMap<u64, i64> = HashMap::new();
    let mut last_short_by_sym: HashMap<u64, i64> = HashMap::new();

    for r in oos {
        let pl = model.predict_long_bps(&r.features);
        let ps = model.predict_short_bps(&r.features);
        pred_dir.push((pl - ps) as f64);
        real_dir.push((r.net_long_15m_bps - r.net_short_15m_bps) as f64);

        let realized = if pl >= thr && pl >= ps {
            let due = decluster_ms <= 0
                || last_long_by_sym
                    .get(&r.symbol_hash)
                    .is_none_or(|&prev_ts| r.timestamp_ms.saturating_sub(prev_ts) >= decluster_ms);
            if due {
                last_long_by_sym.insert(r.symbol_hash, r.timestamp_ms);
                Some(r.net_long_15m_bps)
            } else {
                None
            }
        } else if ps >= thr && ps > pl {
            let due = decluster_ms <= 0
                || last_short_by_sym
                    .get(&r.symbol_hash)
                    .is_none_or(|&prev_ts| r.timestamp_ms.saturating_sub(prev_ts) >= decluster_ms);
            if due {
                last_short_by_sym.insert(r.symbol_hash, r.timestamp_ms);
                Some(r.net_short_15m_bps)
            } else {
                None
            }
        } else {
            None
        };

        if let Some(net_bps) = realized {
            signals += 1;
            sum_signal_bps += net_bps as f64;
            if net_bps > 0.0 {
                wins += 1;
            }
            let bucket_id = r.timestamp_ms.div_euclid(bucket_width_ms);
            let entry = bucket_sums.entry(bucket_id).or_insert((0.0, 0));
            entry.0 += net_bps as f64;
            entry.1 += 1;
        }
    }

    let cluster_returns: Vec<f64> = bucket_sums
        .values()
        .filter(|(_, c)| *c > 0)
        .map(|(s, c)| *s / (*c as f64))
        .collect();
    let clusters = cluster_returns.len();
    let win_rate_pct = if signals > 0 {
        ((wins as f32) / (signals as f32)) * 100.0
    } else {
        0.0
    };
    let (_, t_stat) = compute_mean_and_t_stat(&cluster_returns);
    let avg_net_bps = if signals > 0 {
        (sum_signal_bps / (signals as f64)) as f32
    } else {
        0.0
    };

    OosEvalMetrics {
        oos_rows: oos.len(),
        signals,
        clusters,
        win_rate_pct,
        avg_net_bps,
        t_stat,
        ic: compute_pearson_ic(&pred_dir, &real_dir),
    }
}

/// 严格无伪方差下限的样本均值与 `t-statistic`：移除 `std.max(1.0)`，零方差或样本 `< 2` 时严格 Fail-Closed 返回 `t = 0.0`（P0 #6）。
fn compute_mean_and_t_stat(returns_bps: &[f64]) -> (f32, f32) {
    let n = returns_bps.len();
    if n == 0 {
        return (0.0, 0.0);
    }
    let nf = n as f64;
    let mean = returns_bps.iter().sum::<f64>() / nf;
    if n < 2 {
        return (mean as f32, 0.0);
    }
    let var = returns_bps
        .iter()
        .map(|r| {
            let d = *r - mean;
            d * d
        })
        .sum::<f64>()
        / (nf - 1.0);
    if !var.is_finite() || var <= 1e-12 {
        return (mean as f32, 0.0);
    }
    let std_err = var.sqrt() / nf.sqrt();
    let t_stat = (mean / std_err).clamp(-50.0, 50.0);
    (mean as f32, t_stat as f32)
}

/// 根据历史累计试验次数计算多重检验惩罚后的有效 `t-statistic` 晋升门槛。
fn effective_min_t_stat(total_trials: u64) -> f32 {
    let trials = total_trials.max(1) as f64;
    MIN_OOS_T_STAT + (0.35 * trials.ln()).min(1.35) as f32
}

fn check_oos_promotion_gate(
    m: &OosEvalMetrics,
    holdout: &OosEvalMetrics,
    incumbent: Option<&QuantGbdtModel>,
    oos: &[CompactTrainingSample],
    decluster_ms: i64,
    total_trials: u64,
) -> (bool, String) {
    if m.signals < MIN_OOS_SIGNALS || m.clusters < MIN_OOS_CLUSTERS {
        return (
            false,
            format!(
                "样本外独立信号 {} 笔 / 15m 时间桶聚类 {} 个 (< {} 门槛)，暂不上线",
                m.signals, m.clusters, MIN_OOS_CLUSTERS
            ),
        );
    }
    if m.avg_net_bps < MIN_OOS_AVG_NET_BPS {
        return (
            false,
            format!(
                "样本外全摩擦扣费均利 {:+.2} bps (< +{:.2} bps 门禁)，已自动拦截",
                m.avg_net_bps, MIN_OOS_AVG_NET_BPS
            ),
        );
    }
    let req_t = effective_min_t_stat(total_trials);
    if m.t_stat < req_t {
        return (
            false,
            format!(
                "样本外聚类稳健 t-stat {:.2} (< {:.2}，已计入 {} 次试验多重检验惩罚)，已自动拦截",
                m.t_stat, req_t, total_trials
            ),
        );
    }
    if m.win_rate_pct < MIN_OOS_WIN_RATE_PCT || m.ic < MIN_OOS_IC {
        return (
            false,
            format!(
                "样本外胜率 {:.1}% 或 IC {:.3} 未达标，已自动拦截",
                m.win_rate_pct, m.ic
            ),
        );
    }
    if holdout.clusters < MIN_HOLDOUT_CLUSTERS
        || holdout.avg_net_bps < MIN_OOS_AVG_NET_BPS
        || holdout.t_stat < MIN_OOS_T_STAT
    {
        return (
            false,
            format!(
                "未触碰 Final Holdout 终审盲测未达标（clusters={}, avg={:+.2}bps, t={:.2}），已自动拦截",
                holdout.clusters, holdout.avg_net_bps, holdout.t_stat
            ),
        );
    }
    if let Some(old) = incumbent {
        let old_m = evaluate_model_on_oos(old, oos, decluster_ms);
        if old_m.signals >= MIN_OOS_SIGNALS
            && m.avg_net_bps + INCUMBENT_REPLACE_TOLERANCE_BPS < old_m.avg_net_bps
        {
            return (
                false,
                format!(
                    "新模型样本外 {:+.2} bps 低于线上 v{} ({:+.2} bps)，保留现役模型",
                    m.avg_net_bps, old.generation, old_m.avg_net_bps
                ),
            );
        }
    }
    (
        true,
        format!(
            "通过三段式 15m 非重叠样本外显著性门禁：{} 笔独立信号 · 扣费胜率 {:.1}% · 笔均 {:+.2} bps · t={:.2} · IC {:.3}",
            m.signals, m.win_rate_pct, m.avg_net_bps, m.t_stat, m.ic
        ),
    )
}

fn compute_pearson_ic(xs: &[f64], ys: &[f64]) -> f32 {
    let n = xs.len().min(ys.len());
    if n < 4 {
        return 0.0;
    }
    let nf = n as f64;
    let mx = xs.iter().sum::<f64>() / nf;
    let my = ys.iter().sum::<f64>() / nf;
    let mut cov = 0.0f64;
    let mut vx = 0.0f64;
    let mut vy = 0.0f64;
    for i in 0..n {
        let dx = xs[i] - mx;
        let dy = ys[i] - my;
        cov += dx * dy;
        vx += dx * dx;
        vy += dy * dy;
    }
    let denom = (vx * vy).sqrt();
    if denom <= 1e-12 {
        0.0
    } else {
        (cov / denom).clamp(-1.0, 1.0) as f32
    }
}

fn summarize_top_features(gains: &[f64; ML_FEATURE_COUNT]) -> Vec<MlFeatureImportance> {
    let total: f64 = gains.iter().sum();
    if total <= 1e-9 {
        return Vec::new();
    }
    let mut pairs: Vec<(usize, f32)> = gains
        .iter()
        .enumerate()
        .filter(|(_, &g)| g > 0.0)
        .map(|(i, &g)| (i, ((g / total) * 100.0) as f32))
        .collect();
    pairs.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    pairs
        .into_iter()
        .take(5)
        .map(|(i, pct)| MlFeatureImportance {
            feature_name: ML_FEATURE_NAMES[i].to_string(),
            importance_pct: (pct * 10.0).round() / 10.0,
        })
        .collect()
}

fn persist_json_atomic<T: Serialize>(target: &Path, val: &T) -> Result<()> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = target.with_extension(format!("tmp.{}", Utc::now().timestamp_millis()));
    let payload = serde_json::to_vec_pretty(val)?;
    fs::write(&tmp, payload)?;
    fs::rename(&tmp, target).with_context(|| format!("atomic rename {}", target.display()))?;
    Ok(())
}

fn load_persisted_model(base_dir: &Path) -> Option<QuantGbdtModel> {
    let bytes = fs::read(base_dir.join(ACTIVE_MODEL_FILENAME)).ok()?;
    let model: QuantGbdtModel = serde_json::from_slice(&bytes).ok()?;
    model.validate_for_activation().ok()?;
    Some(model)
}

fn load_persisted_status(base_dir: &Path) -> Option<MlAutoTrainStatusSnapshot> {
    let bytes = fs::read(base_dir.join(STATUS_STATE_FILENAME)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::quant::parquet_writer::fnv1a_symbol_hash;

    #[test]
    fn purged_four_way_split_strips_930s_boundaries_and_rejects_leaked_windows() {
        let mut samples = Vec::with_capacity(600);
        for i in 0..600i64 {
            samples.push(CompactTrainingSample {
                timestamp_ms: 1_780_000_000_000 + i * 30_000,
                symbol_hash: fnv1a_symbol_hash("BTC/USDT"),
                features: [0.1; ML_FEATURE_COUNT],
                net_long_15m_bps: 8.0,
                net_short_15m_bps: -12.0,
            });
        }
        let splits = split_purged_four_way(&samples, 900_000).unwrap();
        let last_train_ts = splits.train.last().unwrap().timestamp_ms;
        let first_val_ts = splits.val.first().unwrap().timestamp_ms;
        let last_val_ts = splits.val.last().unwrap().timestamp_ms;
        let first_oos_ts = splits.oos.first().unwrap().timestamp_ms;
        let last_oos_ts = splits.oos.last().unwrap().timestamp_ms;
        let first_holdout_ts = splits.holdout.first().unwrap().timestamp_ms;
        assert!(first_val_ts - last_train_ts >= 930_000);
        assert!(first_oos_ts - last_val_ts >= 930_000);
        assert!(first_holdout_ts - last_oos_ts >= 930_000);

        let mut compressed = Vec::with_capacity(300);
        for i in 0..300i64 {
            compressed.push(CompactTrainingSample {
                timestamp_ms: 1_780_000_000_000 + i * 100,
                symbol_hash: fnv1a_symbol_hash("BTC/USDT"),
                features: [0.1; ML_FEATURE_COUNT],
                net_long_15m_bps: 8.0,
                net_short_15m_bps: -12.0,
            });
        }
        assert!(split_purged_four_way(&compressed, 900_000).is_err());
    }

    #[test]
    fn cyclic_and_unverified_oos_json_models_are_rejected() {
        let cyclic_tree = FlatGbdtTree {
            nodes: vec![
                GbdtNode {
                    feature_idx: 0,
                    threshold: 0.5,
                    left_child: 1,
                    right_child: 0,
                    leaf_value: 0.0,
                    nan_goes_left: false,
                },
                GbdtNode {
                    feature_idx: 1,
                    threshold: 0.0,
                    left_child: 0,
                    right_child: 1,
                    leaf_value: 10.0,
                    nan_goes_left: false,
                },
            ],
        };
        assert!(cyclic_tree.validate().is_err());
        assert_eq!(cyclic_tree.predict(&[1.0; ML_FEATURE_COUNT]), 0.0);

        let tmp = std::env::temp_dir().join(format!("gbdt_ext_{}", uuid::Uuid::new_v4()));
        let trainer = QuantAutoTrainer::new_with_options(tmp.clone(), true, 120, 5_000, 900_000);

        let unverified = QuantGbdtModel {
            generation: 1,
            trained_at_ms: 1_780_000_000_000,
            trained_up_to_ms: 1_780_000_000_000,
            learning_rate: 0.1,
            entry_threshold_bps: 5.5,
            base_long_bps: 2.0,
            base_short_bps: -1.0,
            long_trees: vec![FlatGbdtTree {
                nodes: vec![GbdtNode {
                    feature_idx: -1,
                    threshold: 0.0,
                    left_child: 0,
                    right_child: 0,
                    leaf_value: 45.0,
                    nan_goes_left: false,
                }],
            }],
            short_trees: Vec::new(),
            oos_win_rate_pct: 48.0,
            oos_avg_net_bps: -2.0,
            oos_ic: -0.05,
            oos_signals: 2,
            oos_t_stat: -0.8,
            top_features: Vec::new(),
        };
        assert!(trainer
            .import_external_gbdt_json(&unverified.to_json_string().unwrap())
            .is_err());
        assert!(trainer.active_model().is_none());

        // 即使自报 OOS 达标，若本地缺失 Parquet 特征库也必须拒绝盲信导入（P0 #6）
        let verified = QuantGbdtModel {
            oos_win_rate_pct: 64.0,
            oos_avg_net_bps: 6.2,
            oos_ic: 0.08,
            oos_signals: 18,
            oos_t_stat: 2.85,
            ..unverified
        };
        assert!(trainer
            .import_external_gbdt_json(&verified.to_json_string().unwrap())
            .is_err());

        // 单元测试可通过 bind_synthetic_model_for_test 绑定已校验 DAG 的合成模型
        let mut stale_bound = verified.clone();
        stale_bound.trained_at_ms = 1_780_000_500_000;
        stale_bound.trained_up_to_ms = 1_780_000_100_000;
        assert!(
            stale_bound.validate_for_activation().is_err(),
            "trained_up_to_ms < trained_at_ms must be rejected Fail-Closed by validate_for_activation"
        );

        let new_gen = trainer.bind_synthetic_model_for_test(verified).unwrap();
        assert_eq!(new_gen, 2);
        let active = trainer.active_model().unwrap();
        assert!((active.predict_long_bps(&[0.0; ML_FEATURE_COUNT]) - 6.5).abs() < 1e-4);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn multi_symbol_same_timestamp_collapses_into_single_time_cluster_and_constant_returns_give_zero_t() {
        let leaf_model = QuantGbdtModel {
            generation: 1,
            trained_at_ms: 1_780_000_000_000,
            trained_up_to_ms: 1_780_000_000_000,
            learning_rate: 1.0,
            entry_threshold_bps: 5.0,
            base_long_bps: 10.0,
            base_short_bps: -10.0,
            long_trees: vec![FlatGbdtTree {
                nodes: vec![GbdtNode {
                    feature_idx: -1,
                    threshold: 0.0,
                    left_child: 0,
                    right_child: 0,
                    leaf_value: 2.0,
                    nan_goes_left: false,
                }],
            }],
            short_trees: Vec::new(),
            oos_win_rate_pct: 60.0,
            oos_avg_net_bps: 8.0,
            oos_ic: 0.1,
            oos_signals: 10,
            oos_t_stat: 2.5,
            top_features: Vec::new(),
        };
        let t0 = 1_780_000_000_000i64;
        // 8 个币种在同一时间戳 t0 同时触发 -> 必须坍缩为 1 个 15m 时间聚类，t_stat 严格为 0.0（绝不可放大 sqrt(8) 倍！）
        let mut oos = Vec::new();
        for idx in 0..8 {
            oos.push(CompactTrainingSample {
                timestamp_ms: t0,
                symbol_hash: fnv1a_symbol_hash(&format!("SYM{}/USDT", idx)),
                features: [0.0; ML_FEATURE_COUNT],
                net_long_15m_bps: 9.0,
                net_short_15m_bps: -11.0,
            });
        }
        for k in 1..=4 {
            oos.push(CompactTrainingSample {
                timestamp_ms: t0 + k * 150_000,
                symbol_hash: fnv1a_symbol_hash("SYM0/USDT"),
                features: [0.0; ML_FEATURE_COUNT],
                net_long_15m_bps: 9.0,
                net_short_15m_bps: -11.0,
            });
        }
        let metrics = evaluate_model_on_oos(&leaf_model, &oos, 900_000);
        assert_eq!(metrics.signals, 8);
        assert_eq!(
            metrics.clusters, 1,
            "8 simultaneous symbols at t0 must collapse into 1 time-bucket cluster"
        );
        assert_eq!(metrics.t_stat, 0.0);

        // 常数收益 [1.0; 6] 零方差必须返回 t_stat = 0.0（移除 std.max(1.0) 后不可伪造 t=2.45）
        let (mean, t) = compute_mean_and_t_stat(&[1.0; 6]);
        assert!((mean - 1.0).abs() < 1e-6);
        assert_eq!(t, 0.0);
    }
}
