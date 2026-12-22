//! 实盘新开仓唯一准入总闸（T0 `EntryAdmission`）：
//! 彻底隔离“研究排序因子（`factor_score_bps`）”与“可审计样本外期望值（`EdgeEstimate`）”，
//! 在风控预扣与租约缩放前强制校验模型哈希、成本版本、数据新鲜度、样本量、市场状态与下置信界，
//! 任何缺失、过期、失配或下置信界 `<= 0` 的开仓请求一律 Fail-Closed 拒绝；`ReduceOnlyExit` 独立绕过开仓准入。

use std::collections::BTreeMap;
use std::fmt;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::cost_model::{
    CostEstimate, CostLegQuery, CostTableOrigin, EmpiricalCostTable,
    MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD,
};
use crate::fleet::StrategyAssignmentLease;
use crate::lifecycle::{OpportunityIntentKind, PositionLifecycle};
use crate::market::{ExchangeId, InstrumentType};
use crate::order::OrderType;
use crate::strategy::{AlgorithmId, ArbitrageOpportunity};

/// 告警/日志聚合节流间隔（毫秒）：同一 `(instance_id, reason)` 至少间隔 60 秒才再次输出状态日志，避免逐 tick 日志风暴。
const REJECTION_LOG_COOLDOWN_MS: i64 = 60_000;

/// 数据保真度分级：显式区分真实多档 L2、经校验的交易所历史归档（仅限中周期非排队型 `CanaryLive`）、纯特征重构与合成盘口。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataFidelity {
    RawL2,
    VerifiedExchangeArchive,
    FeatureOnly,
    Synthetic,
}

impl DataFidelity {
    /// 判断该数据保真度是否允许晋级实盘/金丝雀：仅真实多档 `RawL2` 允许放行，
    /// `VerifiedExchangeArchive` / `FeatureOnly` / `Synthetic` 一律 Fail-Closed 拦截。
    pub const fn is_promotable_for_algorithm(self, _algo: AlgorithmId) -> bool {
        matches!(self, Self::RawL2)
    }

    /// 判断该数据保真度是否必须强制锁定在 `CanaryLive` 阶段；非 `RawL2` 数据已全面禁入。
    pub const fn requires_canary_stage_cap(self) -> bool {
        false
    }
}

/// 校验字符串是否为合法的 `sha256:<64-hex>` 摘要格式。
pub fn is_valid_sha256_digest(s: &str) -> bool {
    s.len() == 71
        && s.starts_with("sha256:")
        && s[7..].bytes().all(|b| b.is_ascii_hexdigit())
}

/// 使用域分隔符与多段字节切片计算确定性 `sha256:<64-hex>` 摘要。
pub fn compute_sha256_digest(domain: &[u8], chunks: &[&[u8]]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    for chunk in chunks {
        hasher.update(chunk);
    }
    format!("sha256:{}", hex::encode(hasher.finalize()))
}

/// 计算策略核心入场参数指纹 `sha256:<64-hex>`，用于绑定验证报告、模型与实盘租约。
pub fn compute_strategy_params_hash(
    algorithm: AlgorithmId,
    min_net_spread_bps: Decimal,
) -> String {
    let algo_key = algorithm.archetype_key();
    let spread_str = min_net_spread_bps.normalize().to_string();
    compute_sha256_digest(
        b"arb_strategy_params_v1:",
        &[algo_key.as_bytes(), b":", spread_str.as_bytes()],
    )
}

/// 计算策略校准范围与风控配置指纹 `sha256:<64-hex>`（对币对与交易所集合执行规范化排序去重，并纳入运行期决策阈值哈希）。
pub fn compute_strategy_config_hash(
    algorithm: AlgorithmId,
    allowed_symbols: &[String],
    allowed_venues: &[ExchangeId],
    min_notional_usd: Decimal,
    max_notional_usd: Decimal,
    horizon_ms: i64,
    runtime_strategy_cfg_sha256: &str,
) -> String {
    let mut syms: Vec<String> = allowed_symbols
        .iter()
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .collect();
    syms.sort();
    syms.dedup();

    let mut venues: Vec<&'static str> = allowed_venues.iter().map(|v| v.as_str()).collect();
    venues.sort_unstable();
    venues.dedup();

    let mut hasher = Sha256::new();
    hasher.update(b"arb_strategy_config_v2:");
    hasher.update(algorithm.archetype_key().as_bytes());
    hasher.update(b"|syms:");
    hasher.update(syms.join(",").as_bytes());
    hasher.update(b"|venues:");
    hasher.update(venues.join(",").as_bytes());
    hasher.update(b"|min_n:");
    hasher.update(min_notional_usd.normalize().to_string().as_bytes());
    hasher.update(b"|max_n:");
    hasher.update(max_notional_usd.normalize().to_string().as_bytes());
    hasher.update(b"|h_ms:");
    hasher.update(horizon_ms.to_le_bytes());
    hasher.update(b"|rt_cfg:");
    hasher.update(runtime_strategy_cfg_sha256.trim().as_bytes());
    format!("sha256:{}", hex::encode(hasher.finalize()))
}

/// 唯一合法的可审计样本外期望值产物（Expected Value SSOT）：
/// 必须来自离线/样本外校准产物并显式绑定到具体机会、算法、交易对、交易所集合、名义规模桶与特征快照哈希，
/// 严禁由策略内部指标公式直接构造或跨机会/跨规模复用。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeEstimate {
    /// 绑定的候选机会唯一标识，防止将其他机会的估值错挂到当前信号。
    pub opportunity_id: Uuid,
    /// 绑定的具体策略算法变体。
    pub algorithm: AlgorithmId,
    /// 绑定的主交易对（大写标准格式，如 `BTC/USDT`）。
    pub symbol: String,
    /// 绑定的执行交易所集合（无序比较时按去重排序集合精确匹配）。
    pub venues: Vec<ExchangeId>,
    /// 该估值允许的最小下单名义规模下限（USD，必须 `> 0` 且 `<= calibrated_notional_usd`）。
    pub min_notional_usd: Decimal,
    /// 该估值对应校准基准规模（USD，必须 `>= min_notional_usd`）。
    pub calibrated_notional_usd: Decimal,
    /// 该估值允许的最大下单名义规模上限（USD，必须 `>= calibrated_notional_usd`）。
    pub max_notional_usd: Decimal,
    /// 生成该估值时冻结的特征/盘口快照 SHA-256 摘要哈希（格式 `sha256:<64-hex>`）。
    pub feature_snapshot_hash: String,
    pub model_id: String,
    pub model_hash: String,
    /// 生成该估值时绑定的策略源码指纹（`sha256:<64-hex>`）。
    #[serde(default)]
    pub strategy_code_sha256: String,
    /// 生成该估值时绑定的策略参数指纹（`sha256:<64-hex>`）。
    #[serde(default)]
    pub strategy_params_hash: String,
    /// 生成该估值时绑定的策略范围与规模配置指纹（`sha256:<64-hex>`）。
    #[serde(default)]
    pub strategy_config_hash: String,
    pub cost_model_version: String,
    pub data_fidelity: DataFidelity,
    pub created_at_ms: i64,
    pub decision_ts_ms: i64,
    pub recv_ts_ms: i64,
    pub valid_until_ms: i64,
    pub horizon_ms: i64,
    /// 扣除全成本（P90）后的样本外条件期望净边际（bps）。
    pub mean_net_bps: Decimal,
    /// 扣除全成本（P90）后的保守下置信界 / 分位净边际（bps，必须 `> 0` 方可准入）。
    pub lower_net_bps: Decimal,
    /// 样本外净盈利概率 `P(net > 0)`（范围 `[0, 1]`）。
    pub p_win: Decimal,
    pub sample_n: u32,
    pub independent_clusters: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub regime_tag: Option<String>,
}

impl EdgeEstimate {
    /// 校验该样本外估值是否严格绑定到目标机会（机会 ID、算法、主币对、执行交易所集合与非空快照哈希）。
    pub fn matches_opportunity_target(&self, opp: &ArbitrageOpportunity) -> bool {
        if self.opportunity_id != opp.id
            || self.algorithm != opp.resolved_algorithm()
            || self.feature_snapshot_hash.trim().is_empty()
            || self.venues.is_empty()
            || opp.legs.is_empty()
        {
            return false;
        }
        let Some(primary_sym) = opp
            .legs
            .first()
            .map(|l| l.symbol.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty())
        else {
            return false;
        };
        if primary_sym != self.symbol.trim().to_ascii_uppercase() {
            return false;
        }
        let mut est_venues = self.venues.clone();
        est_venues.sort();
        est_venues.dedup();
        let mut opp_venues: Vec<ExchangeId> = opp.legs.iter().map(|l| l.exchange).collect();
        opp_venues.sort();
        opp_venues.dedup();
        est_venues == opp_venues
    }

    /// 校验给定下单名义金额是否落在当前估值的已校准规模闭区间 `[min_notional_usd, max_notional_usd]` 内（Fail-Closed）。
    pub fn supports_notional(&self, notional_usd: Decimal) -> bool {
        self.min_notional_usd > Decimal::ZERO
            && self.min_notional_usd <= self.calibrated_notional_usd
            && self.calibrated_notional_usd <= self.max_notional_usd
            && notional_usd >= self.min_notional_usd
            && notional_usd <= self.max_notional_usd
    }

    /// 校验预测持有期是否合法且与当前 `ExitPlan.max_hold_ms` 契约严格一致；
    /// 头寸型策略缺失 `exit_plan` 一律 Fail-Closed 拒绝，且 `horizon_ms` 必须落在 `[max_hold_ms/2, max_hold_ms*2]`。
    pub fn matches_exit_horizon(&self, opp: &ArbitrageOpportunity) -> bool {
        if self.horizon_ms <= 0 {
            return false;
        }
        if opp.effective_position_lifecycle() == PositionLifecycle::None {
            return self.horizon_ms <= 60_000;
        }
        let Some(ref plan) = opp.exit_plan else {
            return false;
        };
        if plan.max_hold_ms == 0 {
            return false;
        }
        let max_hold = plan.max_hold_ms as i64;
        let min_allowed = (max_hold / 2).max(1);
        let max_allowed = max_hold.saturating_mul(2);
        self.horizon_ms >= min_allowed && self.horizon_ms <= max_allowed
    }

    /// 按给定名义金额只读派生校准后期望净收益（USD）=`notional_usd * mean_net_bps / 10_000`。
    pub fn mean_net_usd(&self, notional_usd: Decimal) -> Decimal {
        if notional_usd <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        (notional_usd * self.mean_net_bps / dec!(10000)).round_dp(4)
    }

    /// 按给定名义金额只读派生校准后保守下界净收益（USD）=`notional_usd * lower_net_bps / 10_000`。
    pub fn lower_net_usd(&self, notional_usd: Decimal) -> Decimal {
        if notional_usd <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        (notional_usd * self.lower_net_bps / dec!(10000)).round_dp(4)
    }
}

/// 单腿实时盘口快照摘要输入（用于确定性计算 `feature_snapshot_hash`，防止估值错挂或重放）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegBookHashInput {
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub best_bid: Decimal,
    pub best_ask: Decimal,
    pub sequence: u64,
    pub book_ts_ms: i64,
}

/// 基于机会路由与决策时刻真实盘口序列/BBO 计算确定性 SHA-256 特征快照哈希（`sha256:<64-hex>`）。
pub fn compute_opportunity_snapshot_hash(
    opp: &ArbitrageOpportunity,
    books: &[LegBookHashInput],
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"arb_snapshot_v2:");
    hasher.update(opp.id.as_bytes());
    hasher.update(opp.algorithm.archetype_key().as_bytes());
    hasher.update(opp.route_key.as_bytes());
    for leg in &opp.legs {
        hasher.update(leg.exchange.as_str().as_bytes());
        hasher.update(leg.symbol.trim().to_ascii_uppercase().as_bytes());
        hasher.update(leg.side.as_upper().as_bytes());
    }
    let mut sorted_books = books.to_vec();
    sorted_books.sort_by(|a, b| {
        a.exchange
            .cmp(&b.exchange)
            .then_with(|| a.symbol.cmp(&b.symbol))
            .then_with(|| a.sequence.cmp(&b.sequence))
    });
    for b in &sorted_books {
        hasher.update(b.exchange.as_str().as_bytes());
        hasher.update(b.symbol.trim().to_ascii_uppercase().as_bytes());
        hasher.update(b.best_bid.normalize().to_string().as_bytes());
        hasher.update(b.best_ask.normalize().to_string().as_bytes());
        hasher.update(b.sequence.to_le_bytes());
        hasher.update(b.book_ts_ms.to_le_bytes());
    }
    format!("sha256:{}", hex::encode(hasher.finalize()))
}

/// 基于实时盘口 BBO 点差确定性判定当前市场流动性状态（严禁回退使用模型自报 `regime_tag` 自证）：
/// 任一腿盘口缺失或价格非法一律 Fail-Closed 返回 `None`。
pub fn classify_live_book_regime(books: &[LegBookHashInput]) -> Option<String> {
    if books.is_empty() {
        return None;
    }
    let mut max_spread_bps = Decimal::ZERO;
    for b in books {
        if b.best_bid <= Decimal::ZERO || b.best_ask < b.best_bid {
            return None;
        }
        let mid = (b.best_bid + b.best_ask) / dec!(2);
        if mid <= Decimal::ZERO {
            return None;
        }
        let spread_bps = ((b.best_ask - b.best_bid) / mid * dec!(10000)).round_dp(4);
        if spread_bps > max_spread_bps {
            max_spread_bps = spread_bps;
        }
    }
    if max_spread_bps <= dec!(8) {
        Some("tight_liquid".to_string())
    } else if max_spread_bps <= dec!(25) {
        Some("normal_liquid".to_string())
    } else {
        Some("wide_volatile".to_string())
    }
}

/// 条件校准单桶最低样本数与独立 15m 时间簇硬门槛（不达标的分桶不予核准，桶外信号一律 Fail-Closed）。
pub const MIN_CALIBRATION_BIN_SAMPLES: u32 = 30;
pub const MIN_CALIBRATION_BIN_CLUSTERS: u32 = 15;

/// 特征/状态条件校准分桶（按实时盘口流动性状态 `regime_tag` × 信号绝对强度闭区间 `[min, max]` 拟合）：
/// 严禁使用单个全局 `[0, 500]` 常数桶；桶外信号与未校准状态一律 Fail-Closed。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalCalibrationBin {
    pub regime_tag: String,
    pub min_signal_abs_bps: Decimal,
    pub max_signal_abs_bps: Decimal,
    pub oos_coverage_ratio: Decimal,
    pub sample_n: u32,
    pub independent_clusters: u32,
    pub oos_mean_gross_bps: Decimal,
    pub oos_lower_gross_bps: Decimal,
    pub oos_p_win: Decimal,
}

/// 服务端在受控磁盘上实际读取并校验过的单个原始 L2 数据分片摘要。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatasetShardDigest {
    pub file_name: String,
    pub byte_len: u64,
    pub sha256: String,
    pub tick_count: u64,
    pub min_ts_ms: i64,
    pub max_ts_ms: i64,
}

/// T3/T4 不可伪造的服务端验证运行溯源凭证：
/// 必须由控制面服务端直接在受控原始 L2 分片上运行评估并用服务端 CSPRNG 私钥签发 `server_seal_hmac`，
/// 杜绝外部调用方手填 JSON 统计数字自证通过。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValidationRunProvenance {
    pub server_run_id: Uuid,
    pub executor_binary_version: String,
    /// 验证运行时对应的策略源码字节 SHA-256 指纹（为空时跳过序列化，保持既有旧版封签报告 canonical SHA-256 字节级不变）。
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub strategy_code_sha256: String,
    /// 验证运行时对应的策略参数 SHA-256 指纹（为空时跳过序列化，保持既有旧版封签报告 canonical SHA-256 字节级不变）。
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub strategy_params_hash: String,
    /// 验证运行时对应的校准范围与风控配置 SHA-256 指纹（为空时跳过序列化，保持既有旧版封签报告 canonical SHA-256 字节级不变）。
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub strategy_config_hash: String,
    /// 验证运行时对应的 `SystemConfig.strategies.*` 决策配置指纹（为空时跳过序列化，保持既有旧版封签报告 canonical SHA-256 字节级不变）。
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub runtime_strategy_cfg_sha256: String,
    pub dataset_shards: Vec<DatasetShardDigest>,
    pub dataset_manifest_sha256: String,
    pub evaluation_methodology: String,
    pub cost_model_version: String,
    pub cost_table_sha256: String,
    pub executed_at_ms: i64,
    pub server_seal_hmac: String,
}

/// T3/T4 不可伪造的样本外多折 Purged OOS 块验证报告（仅允许服务端执行运行生成并只追加持久化）：
/// 注册 `ApprovedModelRecord` 时强制核验服务端 HMAC 封条、数据集分片溯源、成本表摘要与全部晋级硬门禁，
/// 并由服务端直接覆写模型 OOS 统计字段、白名单与多桶条件校准表。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VerifiableValidationReport {
    pub report_id: String,
    pub report_sha256: String,
    pub algorithm: AlgorithmId,
    pub data_fidelity: DataFidelity,
    pub cost_model_version: String,
    /// 所绑定经验成本表的权威来源分级（`ConservativePublicPrior` 仅限小额 `CanaryLive`，严禁晋级 `ProductionLive`）。
    #[serde(default)]
    pub cost_table_origin: CostTableOrigin,
    pub allowed_symbols: Vec<String>,
    pub allowed_venues: Vec<ExchangeId>,
    pub allowed_regimes: Vec<String>,
    pub min_notional_usd: Decimal,
    pub max_notional_usd: Decimal,
    pub horizon_ms: i64,
    pub oos_start_ms: i64,
    pub oos_end_ms: i64,
    pub valid_folds: u32,
    pub oos_total_trades: u64,
    pub oos_independent_clusters: u32,
    pub oos_mean_gross_bps: Decimal,
    pub oos_lower_gross_bps: Decimal,
    pub oos_p_win: Decimal,
    pub oos_net_1x_bps: Decimal,
    pub oos_lower_ci_net_1x_bps: Decimal,
    pub oos_net_2x_bps: Decimal,
    pub oos_net_pnl_ex_top5_usd: Decimal,
    pub oos_net_pnl_ex_top1_symbol_usd: Decimal,
    pub deflated_sharpe_prob: Decimal,
    /// 固定规则多折 OOS 块评估的折间排名退化比率（显式区分于多变体 CSCV PBO）。
    pub fold_rank_instability_ratio: Decimal,
    pub final_holdout_trades: u64,
    pub final_holdout_net_pnl_usd: Decimal,
    pub calibration_bins: Vec<SignalCalibrationBin>,
    pub provenance: ValidationRunProvenance,
    pub is_promotable: bool,
    #[serde(default)]
    pub rejection_reasons: Vec<String>,
    /// 单向撤销标记（为 `false` 时跳过 JSON 序列化，确保既有已封签报告的 canonical SHA-256 摘要字节级零漂移）。
    #[serde(default, skip_serializing_if = "is_false")]
    pub revoked: bool,
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// T3 最低 OOS 跨度硬门槛（28 天，单位：毫秒）。
pub const MIN_PROMOTABLE_OOS_SPAN_MS: i64 = 28 * 86_400_000;

impl VerifiableValidationReport {
    /// 计算除 `report_sha256` 与 `provenance.server_seal_hmac` 外全部报告字段的确定性 SHA-256 摘要（格式 `sha256:<64-hex>`）。
    pub fn compute_canonical_sha256(&self) -> String {
        let mut clone = self.clone();
        clone.report_sha256.clear();
        clone.provenance.server_seal_hmac.clear();
        clone.revoked = false;
        let bytes = serde_json::to_vec(&clone).unwrap_or_default();
        let mut hasher = Sha256::new();
        hasher.update(b"arb_validation_report_v2:");
        hasher.update(&bytes);
        format!("sha256:{}", hex::encode(hasher.finalize()))
    }

    /// 填充规范化 SHA-256 摘要并返回自身。
    pub fn with_canonical_sha256(mut self) -> Self {
        self.report_sha256 = self.compute_canonical_sha256();
        self
    }

    /// 构造供服务端 CSPRNG 密钥执行 HMAC-SHA256 签章的规范化封条消息。
    pub fn seal_signing_payload(&self) -> String {
        format!(
            "arb_report_seal_v4:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}",
            self.report_id,
            self.report_sha256,
            self.provenance.server_run_id,
            self.provenance.strategy_code_sha256,
            self.provenance.strategy_params_hash,
            self.provenance.strategy_config_hash,
            self.provenance.runtime_strategy_cfg_sha256,
            self.provenance.dataset_manifest_sha256,
            self.provenance.cost_table_sha256,
            self.provenance.executed_at_ms
        )
    }

    /// 控制面服务端复核全部 T3 晋级硬门禁、非空白名单、多桶条件校准与溯源字段完整性（不含密钥 HMAC 校验，密钥校验由控制面执行）。
    pub fn verify_promotion_gates(&self) -> Result<(), Vec<String>> {
        let mut reasons = Vec::new();
        if self.revoked {
            reasons.push("report_revoked".to_string());
        }
        if self.report_id.trim().is_empty() {
            reasons.push("empty_report_id".to_string());
        }
        let expected_sha = self.compute_canonical_sha256();
        if self.report_sha256 != expected_sha {
            reasons.push("report_sha256_mismatch".to_string());
        }
        if !self.data_fidelity.is_promotable_for_algorithm(self.algorithm) {
            reasons.push(format!("non_promotable_data_fidelity:{:?}", self.data_fidelity));
        }
        if self.allowed_symbols.is_empty() {
            reasons.push("empty_allowed_symbols".to_string());
        }
        if self.allowed_venues.is_empty() {
            reasons.push("empty_allowed_venues".to_string());
        }
        if self.allowed_regimes.is_empty() {
            reasons.push("empty_allowed_regimes".to_string());
        }
        if self.provenance.server_run_id.is_nil()
            || self.provenance.dataset_shards.is_empty()
            || !self.provenance.dataset_manifest_sha256.starts_with("sha256:")
            || !self.provenance.cost_table_sha256.starts_with("sha256:")
            || self.provenance.cost_model_version != self.cost_model_version
            || self.provenance.server_seal_hmac.trim().is_empty()
        {
            reasons.push("invalid_or_missing_server_provenance".to_string());
        }
        let expected_cfg_hash = compute_strategy_config_hash(
            self.algorithm,
            &self.allowed_symbols,
            &self.allowed_venues,
            self.min_notional_usd,
            self.max_notional_usd,
            self.horizon_ms,
            &self.provenance.runtime_strategy_cfg_sha256,
        );
        if !is_valid_sha256_digest(&self.provenance.strategy_code_sha256)
            || !is_valid_sha256_digest(&self.provenance.strategy_params_hash)
            || !is_valid_sha256_digest(&self.provenance.strategy_config_hash)
            || !is_valid_sha256_digest(&self.provenance.runtime_strategy_cfg_sha256)
            || self.provenance.strategy_config_hash != expected_cfg_hash
        {
            reasons.push("invalid_or_missing_strategy_fingerprint".to_string());
        }
        if self.valid_folds < 4 {
            reasons.push(format!("valid_folds_below_4:{}", self.valid_folds));
        }
        if self.oos_total_trades < 300 {
            reasons.push(format!("oos_trades_below_300:{}", self.oos_total_trades));
        }
        if self.oos_independent_clusters < 100 {
            reasons.push(format!(
                "oos_clusters_below_100:{}",
                self.oos_independent_clusters
            ));
        }
        if self.oos_end_ms.saturating_sub(self.oos_start_ms) < MIN_PROMOTABLE_OOS_SPAN_MS {
            reasons.push("oos_span_below_28_days".to_string());
        }
        if self.oos_lower_ci_net_1x_bps <= Decimal::ZERO {
            reasons.push("oos_lower_ci_net_1x_non_positive".to_string());
        }
        if self.oos_net_2x_bps <= Decimal::ZERO {
            reasons.push("oos_net_2x_cost_non_positive".to_string());
        }
        if self.oos_net_pnl_ex_top5_usd <= Decimal::ZERO {
            reasons.push("oos_ex_top5_non_positive".to_string());
        }
        if self.oos_net_pnl_ex_top1_symbol_usd <= Decimal::ZERO {
            reasons.push("oos_ex_top1_symbol_non_positive".to_string());
        }
        if self.deflated_sharpe_prob < dec!(0.90) {
            reasons.push(format!("dsr_below_0_90:{}", self.deflated_sharpe_prob));
        }
        if self.fold_rank_instability_ratio > dec!(0.45) {
            reasons.push(format!(
                "fold_instability_above_0_45:{}",
                self.fold_rank_instability_ratio
            ));
        }
        if self.final_holdout_trades == 0 || self.final_holdout_net_pnl_usd <= Decimal::ZERO {
            reasons.push("final_holdout_failed".to_string());
        }
        if self.calibration_bins.len() < 2 {
            reasons.push(format!(
                "insufficient_conditional_calibration_bins:{}",
                self.calibration_bins.len()
            ));
        }
        let mut by_regime: BTreeMap<&str, Vec<&SignalCalibrationBin>> = BTreeMap::new();
        for (idx, bin) in self.calibration_bins.iter().enumerate() {
            if bin.regime_tag.trim().is_empty()
                || !self.allowed_regimes.iter().any(|r| r == &bin.regime_tag)
                || bin.min_signal_abs_bps < Decimal::ZERO
                || bin.max_signal_abs_bps < bin.min_signal_abs_bps
                || bin.sample_n < MIN_CALIBRATION_BIN_SAMPLES
                || bin.independent_clusters < MIN_CALIBRATION_BIN_CLUSTERS
                || bin.oos_coverage_ratio <= Decimal::ZERO
                || bin.oos_coverage_ratio > Decimal::ONE
                || bin.oos_lower_gross_bps > bin.oos_mean_gross_bps
            {
                reasons.push(format!("invalid_calibration_bin_{idx}"));
            }
            by_regime.entry(bin.regime_tag.as_str()).or_default().push(bin);
        }
        for (regime, mut bins) in by_regime {
            bins.sort_by_key(|b| b.min_signal_abs_bps);
            for pair in bins.windows(2) {
                if pair[0].max_signal_abs_bps > pair[1].min_signal_abs_bps {
                    reasons.push(format!("overlapping_calibration_bins:{regime}"));
                    break;
                }
            }
        }
        if self.min_notional_usd <= Decimal::ZERO || self.max_notional_usd < self.min_notional_usd {
            reasons.push("invalid_notional_bounds".to_string());
        }
        if (self.cost_table_origin == CostTableOrigin::ConservativePublicPrior
            || self.data_fidelity.requires_canary_stage_cap())
            && self.max_notional_usd > MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD
        {
            reasons.push("public_prior_exceeds_canary_notional_cap".to_string());
        }
        if self.horizon_ms <= 0 {
            reasons.push("invalid_horizon_ms".to_string());
        }
        if reasons.is_empty() {
            Ok(())
        } else {
            Err(reasons)
        }
    }
}

/// 通过样本外验证并登记到 `ValidationStore` 的已核准模型校准清单（支持撤销、规模桶、白名单与条件校准分桶）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovedModelRecord {
    pub model_id: String,
    pub model_hash: String,
    pub algorithm: AlgorithmId,
    /// 该模型校准所绑定的策略源码指纹（`sha256:<64-hex>`）。
    #[serde(default)]
    pub strategy_code_sha256: String,
    /// 该模型校准所绑定的策略参数指纹（`sha256:<64-hex>`）。
    #[serde(default)]
    pub strategy_params_hash: String,
    /// 该模型校准所绑定的策略范围与规模配置指纹（`sha256:<64-hex>`）。
    #[serde(default)]
    pub strategy_config_hash: String,
    /// 该模型校准所绑定的运行期 `SystemConfig.strategies.*` 决策配置指纹（`sha256:<64-hex>`）。
    #[serde(default)]
    pub runtime_strategy_cfg_sha256: String,
    pub cost_model_version: String,
    /// 该模型校准所依赖成本表的权威来源分级（`ConservativePublicPrior` 仅限 `CanaryLive` <= $250）。
    #[serde(default)]
    pub cost_table_origin: CostTableOrigin,
    pub data_fidelity: DataFidelity,
    pub valid_until_ms: i64,
    pub min_sample_n: u32,
    pub min_independent_clusters: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_regimes: Vec<String>,
    /// 允许执行的主币对白名单（大写，如 `BTC/USDT`）；非空时严格校验。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_symbols: Vec<String>,
    /// 允许执行的交易所白名单；非空时严格校验全部腿所在交易所。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_venues: Vec<ExchangeId>,
    /// 关联的样本外 Walk-Forward 审计报告 ID。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation_report_id: Option<String>,
    /// 关联的样本外审计报告规范化 SHA-256 摘要（防止报告与模型脱钩或篡改）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation_report_sha256: Option<String>,
    /// 样本外验证区间起止时间戳（UTC 毫秒）。
    #[serde(default)]
    pub oos_start_ms: i64,
    #[serde(default)]
    pub oos_end_ms: i64,
    /// 显式撤销开关：被撤销的模型立即停止准入。
    #[serde(default)]
    pub revoked: bool,
    /// 校准生效规模桶闭区间与 OOS 毛收益分布（供 `CalibratedEdgeProducer` 生成 `EdgeEstimate`）。
    #[serde(default)]
    pub min_notional_usd: Decimal,
    #[serde(default)]
    pub max_notional_usd: Decimal,
    #[serde(default)]
    pub horizon_ms: i64,
    #[serde(default)]
    pub oos_mean_gross_bps: Decimal,
    #[serde(default)]
    pub oos_lower_gross_bps: Decimal,
    #[serde(default)]
    pub oos_p_win: Decimal,
    #[serde(default)]
    pub sample_n: u32,
    #[serde(default)]
    pub independent_clusters: u32,
    /// 按信号强度分桶的条件校准表（非空时 `CalibratedEdgeProducer` 严格按实时信号落桶查表，桶外 Fail-Closed）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub calibration_bins: Vec<SignalCalibrationBin>,
}

/// 纯内存只读校准与成本版本注册表（默认为空：任何未显式注册的实盘新开仓一律 Fail-Closed 拒绝）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationStore {
    #[serde(default)]
    models_by_hash: BTreeMap<String, ApprovedModelRecord>,
    #[serde(default)]
    cost_versions_expiry: BTreeMap<String, i64>,
    #[serde(default)]
    cost_tables_by_version: BTreeMap<String, EmpiricalCostTable>,
    #[serde(default)]
    reports_by_id: BTreeMap<String, VerifiableValidationReport>,
}

impl ValidationStore {
    /// 创建空注册表（零已核准模型、零有效成本版本、零审计报告）。
    pub fn new() -> Self {
        Self::default()
    }

    /// 只追加注册一条样本外审计报告（严格禁止覆盖既有 `report_id` 或重复 `report_sha256`）。
    pub fn register_report(&mut self, report: VerifiableValidationReport) -> Result<(), String> {
        if report.revoked {
            return Err(format!(
                "cannot register revoked validation report '{}'",
                report.report_id
            ));
        }
        if self.reports_by_id.contains_key(&report.report_id) {
            return Err(format!(
                "append-only violation: report_id '{}' already exists",
                report.report_id
            ));
        }
        if !report.report_sha256.is_empty()
            && self
                .reports_by_id
                .values()
                .any(|existing| existing.report_sha256 == report.report_sha256)
        {
            return Err(format!(
                "append-only violation: report_sha256 '{}' already exists",
                report.report_sha256
            ));
        }
        self.reports_by_id.insert(report.report_id.clone(), report);
        Ok(())
    }

    /// 按报告 ID 查询已登记的样本外审计报告。
    pub fn get_report(&self, report_id: &str) -> Option<&VerifiableValidationReport> {
        self.reports_by_id.get(report_id)
    }

    /// 列出全部已登记的样本外审计报告。
    pub fn list_reports(&self) -> Vec<VerifiableValidationReport> {
        self.reports_by_id.values().cloned().collect()
    }

    /// 只追加注册一条已通过样本外审计的模型记录（严格禁止覆盖既有 `model_hash`；仅允许通过 `revoke_model` 撤销）。
    pub fn register_model(&mut self, record: ApprovedModelRecord) -> Result<(), String> {
        if self.models_by_hash.contains_key(&record.model_hash) {
            return Err(format!(
                "append-only violation: model_hash '{}' already exists",
                record.model_hash
            ));
        }
        self.models_by_hash
            .insert(record.model_hash.clone(), record);
        Ok(())
    }

    /// 撤销指定模型哈希（置 `revoked = true` 立即阻断所有新开仓）。
    pub fn revoke_model(&mut self, model_hash: &str) -> bool {
        if let Some(rec) = self.models_by_hash.get_mut(model_hash) {
            rec.revoked = true;
            true
        } else {
            false
        }
    }

    /// 注册一条已核准的真实成本模型版本及其过期时间戳（UTC 毫秒）。
    pub fn register_cost_model_version(&mut self, version: impl Into<String>, valid_until_ms: i64) {
        self.cost_versions_expiry
            .insert(version.into(), valid_until_ms);
    }

    /// 只追加注册完整 T2 经验成本表并同步登记其成本版本有效期（严格禁止覆盖既有版本号）。
    pub fn register_cost_table(&mut self, table: EmpiricalCostTable) -> Result<(), String> {
        if table.revoked {
            return Err(format!(
                "cannot register revoked cost_model '{}'",
                table.version
            ));
        }
        if self.cost_tables_by_version.contains_key(&table.version) {
            return Err(format!(
                "append-only violation: cost_model version '{}' already exists",
                table.version
            ));
        }
        self.cost_versions_expiry
            .insert(table.version.clone(), table.valid_until_ms);
        self.cost_tables_by_version
            .insert(table.version.clone(), table);
        Ok(())
    }

    /// 按模型哈希查询已核准模型清单。
    pub fn get_model(&self, model_hash: &str) -> Option<&ApprovedModelRecord> {
        self.models_by_hash.get(model_hash)
    }

    /// 查询成本模型版本的有效期截止毫秒时间戳（已撤销版本恒返回 `None`）。
    pub fn cost_version_valid_until(&self, version: &str) -> Option<i64> {
        if self
            .cost_tables_by_version
            .get(version)
            .is_some_and(|t| t.revoked)
        {
            return None;
        }
        self.cost_versions_expiry.get(version).copied()
    }

    /// 按成本版本号查询完整 T2 经验成本表。
    pub fn get_cost_table(&self, version: &str) -> Option<&EmpiricalCostTable> {
        self.cost_tables_by_version.get(version)
    }

    /// 列出全部已登记模型记录（供审计接口与持久层同步）。
    pub fn list_models(&self) -> Vec<ApprovedModelRecord> {
        self.models_by_hash.values().cloned().collect()
    }

    /// 列出全部已登记成本表（供审计接口与持久层同步）。
    pub fn list_cost_tables(&self) -> Vec<EmpiricalCostTable> {
        self.cost_tables_by_version.values().cloned().collect()
    }

    /// 判断注册表是否为空（未注册任何校准模型）。
    pub fn is_empty(&self) -> bool {
        self.models_by_hash.is_empty()
    }
}

/// T4 唯一合法的 `EdgeEstimate` 生产器：
/// 仅当 `ValidationStore` 存在未撤销、未过期、匹配算法/规模/持有期的 `RawL2` 校准模型，
/// 且对应版本 `EmpiricalCostTable` 返回有效 P90 全成本时，方产出带 SHA-256 快照哈希的 `EdgeEstimate`；否则返回 `None`。
pub struct CalibratedEdgeProducer;

impl CalibratedEdgeProducer {
    /// 基于已核准模型、T2 经验成本表与实时盘口快照生成特征/币种/交易所/实时状态条件化的 `(EdgeEstimate, CostEstimate)`。
    pub fn produce_edge_and_cost(
        opp: &ArbitrageOpportunity,
        lease: &StrategyAssignmentLease,
        books: &[LegBookHashInput],
        validation_store: &ValidationStore,
        now_ms: i64,
    ) -> Option<(EdgeEstimate, CostEstimate)> {
        let model_hash = lease.approved_model_hash.as_deref()?.trim();
        let rec = validation_store.get_model(model_hash)?;
        if rec.revoked
            || rec.valid_until_ms <= now_ms
            || !rec.data_fidelity.is_promotable_for_algorithm(rec.algorithm)
            || !AlgorithmId::lease_accepts_opportunity(rec.algorithm, opp.resolved_algorithm())
            || rec.min_notional_usd <= Decimal::ZERO
            || rec.max_notional_usd < rec.min_notional_usd
            || opp.notional_usd < rec.min_notional_usd
            || opp.notional_usd > rec.max_notional_usd
        {
            return None;
        }
        // P0-6: 严禁空白名单退化为全市场放行；allowed_symbols / allowed_venues / allowed_regimes 均必须非空且严格命中
        if rec.allowed_symbols.is_empty()
            || rec.allowed_venues.is_empty()
            || rec.allowed_regimes.is_empty()
            || rec.calibration_bins.len() < 2
        {
            return None;
        }
        if !is_valid_sha256_digest(&rec.strategy_code_sha256)
            || !is_valid_sha256_digest(&rec.strategy_params_hash)
            || !is_valid_sha256_digest(&rec.strategy_config_hash)
            || !is_valid_sha256_digest(&rec.runtime_strategy_cfg_sha256)
            || rec.strategy_params_hash
                != compute_strategy_params_hash(rec.algorithm, lease.min_net_spread_bps)
            || rec.strategy_config_hash
                != compute_strategy_config_hash(
                    rec.algorithm,
                    &rec.allowed_symbols,
                    &rec.allowed_venues,
                    rec.min_notional_usd,
                    rec.max_notional_usd,
                    rec.horizon_ms,
                    &rec.runtime_strategy_cfg_sha256,
                )
        {
            return None;
        }
        let primary_sym = opp.legs.first()?.symbol.trim().to_ascii_uppercase();
        if !opp.legs.iter().all(|l| {
            let s = l.symbol.trim().to_ascii_uppercase();
            rec.allowed_symbols
                .iter()
                .any(|a| a.trim().eq_ignore_ascii_case(&s))
        }) {
            return None;
        }
        if !opp
            .legs
            .iter()
            .all(|l| rec.allowed_venues.contains(&l.exchange))
        {
            return None;
        }
        let live_regime = classify_live_book_regime(books)?;
        if !rec.allowed_regimes.iter().any(|a| a == &live_regime) {
            return None;
        }
        let cost_table = validation_store.get_cost_table(&rec.cost_model_version)?;
        let is_public_prior = rec.cost_table_origin == CostTableOrigin::ConservativePublicPrior
            || cost_table.origin() == CostTableOrigin::ConservativePublicPrior
            || rec.data_fidelity.requires_canary_stage_cap();
        if is_public_prior
            && (lease.stage_key != "canary_live"
                || opp.notional_usd > MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD)
        {
            return None;
        }
        let algo = opp.resolved_algorithm();
        let is_round_trip = opp.effective_position_lifecycle() != PositionLifecycle::None;
        let queries: Vec<CostLegQuery> = opp
            .legs
            .iter()
            .enumerate()
            .map(|(idx, leg)| {
                let entry_order_type = if algo.is_single_leg_passive_maker()
                    || (algo.is_maker_first_hedge() && idx == 0)
                {
                    OrderType::PostOnly
                } else {
                    OrderType::IocLimit
                };
                CostLegQuery {
                    exchange: leg.exchange,
                    symbol: leg.symbol.clone(),
                    instrument: leg.instrument,
                    entry_side: leg.side,
                    entry_order_type,
                    exit_order_type: OrderType::IocLimit,
                    round_trip: is_round_trip,
                }
            })
            .collect();
        let cost_est = cost_table.estimate_round_trip(&queries, opp.notional_usd, now_ms)?;
        // P0-5: 严格按 (live_regime, |raw_spread_bps|) 匹配多桶条件校准表；桶外或未达单桶样本门槛一律 Fail-Closed，绝不退回全局常数
        let sig_abs = opp.raw_spread_bps.abs();
        let bin = rec.calibration_bins.iter().find(|b| {
            b.regime_tag == live_regime
                && sig_abs >= b.min_signal_abs_bps
                && sig_abs <= b.max_signal_abs_bps
                && b.sample_n >= MIN_CALIBRATION_BIN_SAMPLES
                && b.independent_clusters >= MIN_CALIBRATION_BIN_CLUSTERS
        })?;
        let mean_net_bps = (bin.oos_mean_gross_bps - cost_est.p90_bps).round_dp(4);
        let lower_net_bps = (bin.oos_lower_gross_bps - cost_est.p90_bps).round_dp(4);
        let cond_p_win = bin.oos_p_win;
        let cond_n = bin.sample_n;
        let cond_clusters = bin.independent_clusters;
        let live_regime = Some(live_regime);
        let mut venues: Vec<ExchangeId> = opp.legs.iter().map(|l| l.exchange).collect();
        venues.sort();
        venues.dedup();
        let recv_ts_ms = books
            .iter()
            .map(|b| b.book_ts_ms)
            .max()
            .unwrap_or(opp.detected_at_ms);
        let snap_hash = compute_opportunity_snapshot_hash(opp, books);
        let edge = EdgeEstimate {
            opportunity_id: opp.id,
            algorithm: algo,
            symbol: primary_sym,
            venues,
            min_notional_usd: rec.min_notional_usd,
            calibrated_notional_usd: opp.notional_usd,
            max_notional_usd: rec.max_notional_usd,
            feature_snapshot_hash: snap_hash,
            model_id: rec.model_id.clone(),
            model_hash: rec.model_hash.clone(),
            strategy_code_sha256: rec.strategy_code_sha256.clone(),
            strategy_params_hash: rec.strategy_params_hash.clone(),
            strategy_config_hash: rec.strategy_config_hash.clone(),
            cost_model_version: cost_est.version.clone(),
            data_fidelity: rec.data_fidelity,
            created_at_ms: now_ms,
            decision_ts_ms: now_ms,
            recv_ts_ms: recv_ts_ms.min(now_ms),
            valid_until_ms: rec.valid_until_ms.min(cost_est.valid_until_ms),
            horizon_ms: rec.horizon_ms,
            mean_net_bps,
            lower_net_bps,
            p_win: cond_p_win,
            sample_n: cond_n.min(cost_est.sample_n),
            independent_clusters: cond_clusters,
            regime_tag: live_regime,
        };
        Some((edge, cost_est))
    }

    /// 基于已核准模型、T2 经验成本表与实时盘口快照尝试生成可审计 `EdgeEstimate`。
    pub fn produce_edge_estimate(
        opp: &ArbitrageOpportunity,
        lease: &StrategyAssignmentLease,
        books: &[LegBookHashInput],
        validation_store: &ValidationStore,
        now_ms: i64,
    ) -> Option<EdgeEstimate> {
        Self::produce_edge_and_cost(opp, lease, books, validation_store, now_ms)
            .map(|(edge, _)| edge)
    }
}

/// 决策时刻关联盘口与汇率健康度快照（由调用方从实时行情库采样构造，严禁隐式读取系统墙钟）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataHealth {
    pub all_books_fresh: bool,
    pub max_observed_book_age_ms: i64,
    pub max_allowed_book_age_ms: i64,
    pub latest_recv_ts_ms: i64,
    pub fx_rates_valid: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_regime: Option<String>,
    /// 由实时行情库盘口重算得到的期望 SHA-256 特征快照哈希（`entry_admission` 强制比对）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_snapshot_hash: Option<String>,
    /// 当前运行二进制对应策略算法的源码 SHA-256 指纹（用于与已验证模型强比对）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_strategy_code_sha256: Option<String>,
    /// 当前运行期 `SystemConfig.strategies.*` 对应策略算法的决策配置指纹（用于与已验证模型强比对）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_runtime_strategy_cfg_sha256: Option<String>,
}

/// 新开仓总闸拒绝原因枚举（覆盖所有必检不变量，支持状态聚合与可观测查询）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DenyReason {
    NotAnEntryIntent,
    PausedNewOrders,
    StageNotPermitted,
    NoEvidence,
    NoCalibration,
    ModelMismatch,
    StaleModel,
    StaleCost,
    StaleData,
    UnsupportedRegime,
    BelowLowerBound,
    TargetMismatch,
    NotionalOutOfCalibration,
    HorizonMismatch,
}

impl DenyReason {
    /// 返回用于监控指标、日志与门禁通知的稳定蛇形错误码。
    pub const fn code(self) -> &'static str {
        match self {
            Self::NotAnEntryIntent => "not_an_entry_intent",
            Self::PausedNewOrders => "paused_new_orders",
            Self::StageNotPermitted => "stage_not_permitted",
            Self::NoEvidence => "no_evidence",
            Self::NoCalibration => "no_calibration",
            Self::ModelMismatch => "model_mismatch",
            Self::StaleModel => "stale_model",
            Self::StaleCost => "stale_cost",
            Self::StaleData => "stale_data",
            Self::UnsupportedRegime => "unsupported_regime",
            Self::BelowLowerBound => "below_lower_bound",
            Self::TargetMismatch => "target_mismatch",
            Self::NotionalOutOfCalibration => "notional_out_of_calibration",
            Self::HorizonMismatch => "horizon_mismatch",
        }
    }
}

impl fmt::Display for DenyReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

/// 仅可由 `entry_admission` 颁发的不可伪造实盘新开仓准入凭证。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryTicket {
    instance_id: String,
    opportunity_id: Uuid,
    model_id: String,
    model_hash: String,
    cost_model_version: String,
    mean_net_bps: Decimal,
    lower_net_bps: Decimal,
    admitted_at_ms: i64,
}

impl EntryTicket {
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub fn opportunity_id(&self) -> Uuid {
        self.opportunity_id
    }

    pub fn model_id(&self) -> &str {
        &self.model_id
    }

    pub fn model_hash(&self) -> &str {
        &self.model_hash
    }

    pub fn cost_model_version(&self) -> &str {
        &self.cost_model_version
    }

    pub fn mean_net_bps(&self) -> Decimal {
        self.mean_net_bps
    }

    pub fn lower_net_bps(&self) -> Decimal {
        self.lower_net_bps
    }

    pub fn admitted_at_ms(&self) -> i64 {
        self.admitted_at_ms
    }
}

/// 实盘新开仓唯一准入总闸（不可通过配置开关绕过）：
/// 按顺序强制核验开仓意图、租约状态、行情/汇率新鲜度与因果性、`EdgeEstimate` 存在性与有效期、
/// 模型哈希与算法匹配、样本量与 `RawL2` 保真度、成本模型版本有效期、市场状态与净收益下置信界 `> 0`。
pub fn entry_admission(
    opp: &ArbitrageOpportunity,
    now_ms: i64,
    lease: &StrategyAssignmentLease,
    validation_store: &ValidationStore,
    data_health: &DataHealth,
) -> Result<EntryTicket, DenyReason> {
    validate_lease_and_health(opp, now_ms, lease, data_health)?;
    let est = opp.edge_estimate.as_ref().ok_or(DenyReason::NoEvidence)?;
    validate_estimate_timestamps_and_binding(opp, est, now_ms, lease, data_health)?;
    let rec = validate_model_and_cost(opp, est, now_ms, lease, validation_store, data_health)?;
    if est.lower_net_bps <= Decimal::ZERO || est.mean_net_bps <= Decimal::ZERO {
        return Err(DenyReason::BelowLowerBound);
    }
    Ok(EntryTicket {
        instance_id: lease.instance_id.clone(),
        opportunity_id: opp.id,
        model_id: rec.model_id.clone(),
        model_hash: rec.model_hash.clone(),
        cost_model_version: rec.cost_model_version.clone(),
        mean_net_bps: est.mean_net_bps,
        lower_net_bps: est.lower_net_bps,
        admitted_at_ms: now_ms,
    })
}

fn validate_lease_and_health(
    opp: &ArbitrageOpportunity,
    now_ms: i64,
    lease: &StrategyAssignmentLease,
    data_health: &DataHealth,
) -> Result<(), DenyReason> {
    if opp.intent_kind != OpportunityIntentKind::Entry {
        return Err(DenyReason::NotAnEntryIntent);
    }
    if !lease.enabled || lease.pause_new_orders {
        return Err(DenyReason::PausedNewOrders);
    }
    if !matches!(lease.stage_key.as_str(), "canary_live" | "production_live") {
        return Err(DenyReason::StageNotPermitted);
    }
    let data_stale = !data_health.all_books_fresh
        || !data_health.fx_rates_valid
        || data_health.max_observed_book_age_ms > data_health.max_allowed_book_age_ms
        || data_health.latest_recv_ts_ms > now_ms;
    if data_stale {
        return Err(DenyReason::StaleData);
    }
    Ok(())
}

fn validate_estimate_timestamps_and_binding(
    opp: &ArbitrageOpportunity,
    est: &EdgeEstimate,
    now_ms: i64,
    lease: &StrategyAssignmentLease,
    data_health: &DataHealth,
) -> Result<(), DenyReason> {
    let causal_or_stale = est.created_at_ms <= 0
        || est.recv_ts_ms <= 0
        || est.created_at_ms > est.decision_ts_ms
        || est.recv_ts_ms > est.decision_ts_ms
        || est.recv_ts_ms > now_ms
        || est.decision_ts_ms > now_ms
        || now_ms.saturating_sub(est.recv_ts_ms) > data_health.max_allowed_book_age_ms;
    if causal_or_stale {
        return Err(DenyReason::StaleData);
    }
    if est.valid_until_ms <= now_ms {
        return Err(DenyReason::StaleModel);
    }
    if !est.matches_opportunity_target(opp) {
        return Err(DenyReason::TargetMismatch);
    }
    let hash_valid_format = est.feature_snapshot_hash.starts_with("sha256:")
        && est.feature_snapshot_hash.len() == 71;
    let hash_matches_live = data_health
        .expected_snapshot_hash
        .as_deref()
        .is_some_and(|exp| exp == est.feature_snapshot_hash);
    if !hash_valid_format || !hash_matches_live {
        return Err(DenyReason::TargetMismatch);
    }
    if !est.supports_notional(opp.notional_usd) {
        return Err(DenyReason::NotionalOutOfCalibration);
    }
    if !est.matches_exit_horizon(opp) {
        return Err(DenyReason::HorizonMismatch);
    }
    let lease_hash = lease
        .approved_model_hash
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or(DenyReason::NoCalibration)?;
    if lease_hash != est.model_hash {
        return Err(DenyReason::ModelMismatch);
    }
    Ok(())
}

fn validate_model_and_cost<'a>(
    opp: &ArbitrageOpportunity,
    est: &EdgeEstimate,
    now_ms: i64,
    lease: &StrategyAssignmentLease,
    validation_store: &'a ValidationStore,
    data_health: &DataHealth,
) -> Result<&'a ApprovedModelRecord, DenyReason> {
    let rec = validation_store
        .get_model(&est.model_hash)
        .ok_or(DenyReason::NoCalibration)?;
    if rec.revoked {
        return Err(DenyReason::StaleModel);
    }
    if rec.model_id != est.model_id
        || rec.algorithm != est.algorithm
        || !AlgorithmId::lease_accepts_opportunity(rec.algorithm, opp.resolved_algorithm())
    {
        return Err(DenyReason::ModelMismatch);
    }
    if rec.valid_until_ms <= now_ms {
        return Err(DenyReason::StaleModel);
    }
    let calibration_ok = est.data_fidelity == rec.data_fidelity
        && rec.data_fidelity.is_promotable_for_algorithm(rec.algorithm)
        && est.sample_n >= rec.min_sample_n.max(1)
        && est.independent_clusters >= rec.min_independent_clusters.max(1);
    if !calibration_ok {
        return Err(DenyReason::NoCalibration);
    }
    let cost_exp = validation_store
        .cost_version_valid_until(&est.cost_model_version)
        .ok_or(DenyReason::StaleCost)?;
    let lease_cost_matches = lease
        .approved_cost_model_version
        .as_deref()
        .is_some_and(|v| v == est.cost_model_version);
    if cost_exp <= now_ms || rec.cost_model_version != est.cost_model_version || !lease_cost_matches
    {
        return Err(DenyReason::StaleCost);
    }
    let is_public_prior = rec.cost_table_origin == CostTableOrigin::ConservativePublicPrior
        || rec.data_fidelity.requires_canary_stage_cap()
        || validation_store
            .get_cost_table(&est.cost_model_version)
            .is_some_and(|t| t.origin() == CostTableOrigin::ConservativePublicPrior);
    if is_public_prior {
        if lease.stage_key != "canary_live" {
            return Err(DenyReason::StageNotPermitted);
        }
        if opp.notional_usd > MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD {
            return Err(DenyReason::NotionalOutOfCalibration);
        }
    }
    // P0-6: 严禁空白名单隐式扩权为全市场放行
    if rec.allowed_symbols.is_empty()
        || !opp.legs.iter().all(|l| {
            let s = l.symbol.trim().to_ascii_uppercase();
            rec.allowed_symbols
                .iter()
                .any(|a| a.trim().eq_ignore_ascii_case(&s))
        })
    {
        return Err(DenyReason::TargetMismatch);
    }
    if rec.allowed_venues.is_empty()
        || !opp
            .legs
            .iter()
            .all(|l| rec.allowed_venues.contains(&l.exchange))
    {
        return Err(DenyReason::TargetMismatch);
    }
    // 严禁回退到 `est.regime_tag` 自证，且严禁空 allowed_regimes 放行：必须由实时盘口观测出明确状态并命中非空白名单
    let supported = !rec.allowed_regimes.is_empty()
        && data_health
            .active_regime
            .as_ref()
            .is_some_and(|r| rec.allowed_regimes.iter().any(|a| a == r));
    if !supported {
        return Err(DenyReason::UnsupportedRegime);
    }
    let expected_params_hash =
        compute_strategy_params_hash(rec.algorithm, lease.min_net_spread_bps);
    let expected_cfg_hash = compute_strategy_config_hash(
        rec.algorithm,
        &rec.allowed_symbols,
        &rec.allowed_venues,
        rec.min_notional_usd,
        rec.max_notional_usd,
        rec.horizon_ms,
        &rec.runtime_strategy_cfg_sha256,
    );
    let code_ok = is_valid_sha256_digest(&rec.strategy_code_sha256)
        && is_valid_sha256_digest(&est.strategy_code_sha256)
        && rec.strategy_code_sha256 == est.strategy_code_sha256
        && data_health.active_strategy_code_sha256.as_deref()
            == Some(rec.strategy_code_sha256.as_str());
    let params_ok = is_valid_sha256_digest(&rec.strategy_params_hash)
        && is_valid_sha256_digest(&est.strategy_params_hash)
        && rec.strategy_params_hash == est.strategy_params_hash
        && rec.strategy_params_hash == expected_params_hash;
    let rt_cfg_ok = is_valid_sha256_digest(&rec.runtime_strategy_cfg_sha256)
        && data_health.active_runtime_strategy_cfg_sha256.as_deref()
            == Some(rec.runtime_strategy_cfg_sha256.as_str());
    let cfg_ok = is_valid_sha256_digest(&rec.strategy_config_hash)
        && is_valid_sha256_digest(&est.strategy_config_hash)
        && rec.strategy_config_hash == est.strategy_config_hash
        && rec.strategy_config_hash == expected_cfg_hash;
    if !code_ok || !params_ok || !rt_cfg_ok || !cfg_ok {
        return Err(DenyReason::ModelMismatch);
    }
    Ok(rec)
}

/// 单 `(instance_id, reason)` 聚合拒绝统计快照（供诊断接口与单测查询）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionRejectionSummary {
    pub instance_id: String,
    pub reason: DenyReason,
    pub count: u64,
    pub first_seen_ms: i64,
    pub last_seen_ms: i64,
    pub last_route_key: String,
}

#[derive(Debug, Clone)]
struct RejectionBucket {
    count: u64,
    first_seen_ms: i64,
    last_seen_ms: i64,
    last_logged_ms: i64,
    last_route_key: String,
}

/// 按 `(instance_id, DenyReason)` 聚合新开仓拒绝计数并抑制逐 tick 告警风暴的状态机。
#[derive(Debug, Default, Clone)]
pub struct AdmissionRejectionTracker {
    buckets: BTreeMap<(String, DenyReason), RejectionBucket>,
}

impl AdmissionRejectionTracker {
    /// 记录一次拒绝事件；仅在首次进入该拒绝状态或距上次日志已满冷却间隔时返回 `true`（允许输出一条聚合日志）。
    pub fn record(
        &mut self,
        instance_id: &str,
        reason: DenyReason,
        route_key: &str,
        now_ms: i64,
    ) -> bool {
        let key = (instance_id.to_string(), reason);
        match self.buckets.get_mut(&key) {
            Some(bucket) => {
                bucket.count = bucket.count.saturating_add(1);
                bucket.last_seen_ms = now_ms;
                bucket.last_route_key = route_key.to_string();
                if now_ms.saturating_sub(bucket.last_logged_ms) >= REJECTION_LOG_COOLDOWN_MS {
                    bucket.last_logged_ms = now_ms;
                    true
                } else {
                    false
                }
            }
            None => {
                self.buckets.insert(
                    key,
                    RejectionBucket {
                        count: 1,
                        first_seen_ms: now_ms,
                        last_seen_ms: now_ms,
                        last_logged_ms: now_ms,
                        last_route_key: route_key.to_string(),
                    },
                );
                true
            }
        }
    }

    /// 返回当前全部聚合拒绝计数的有序快照。
    pub fn snapshot(&self) -> Vec<AdmissionRejectionSummary> {
        self.buckets
            .iter()
            .map(|((inst, reason), b)| AdmissionRejectionSummary {
                instance_id: inst.clone(),
                reason: *reason,
                count: b.count,
                first_seen_ms: b.first_seen_ms,
                last_seen_ms: b.last_seen_ms,
                last_route_key: b.last_route_key.clone(),
            })
            .collect()
    }

    /// 查询指定实例与原因的累计拒绝次数。
    pub fn count_for(&self, instance_id: &str, reason: DenyReason) -> u64 {
        self.buckets
            .get(&(instance_id.to_string(), reason))
            .map_or(0, |b| b.count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fleet::PlacementPolicy;
    use crate::market::{ExchangeId, InstrumentType};
    use crate::lifecycle::ExitPlan;
    use crate::order::{CURRENT_SCHEMA_VERSION, Side};
    use crate::strategy::{PlannedLeg, StrategyKind};

    fn sample_lease(model_hash: Option<&str>, cost_ver: Option<&str>) -> StrategyAssignmentLease {
        StrategyAssignmentLease {
            instance_id: "live-carry-1".to_string(),
            strategy_name: "Carry".to_string(),
            archetype_key: "derivatives_funding_lifecycle".to_string(),
            stage_key: "canary_live".to_string(),
            assigned_node_id: Some("worker-1".to_string()),
            pinned_node_id: None,
            placement_policy: PlacementPolicy::LatencyAffinity,
            primary_venue_affinity: ExchangeId::Binance,
            lease_epoch: 1,
            lease_expires_at_ms: 2_000_000,
            lease_ttl_remaining_ms: 30_000,
            symbols: vec!["BTC/USDT".to_string()],
            account_ids: Vec::new(),
            primary_exchange: None,
            target_exchanges: Vec::new(),
            allowed_exchanges: vec![ExchangeId::Binance],
            symbol_routing_rules: Vec::new(),
            depth_tier_key: "bbo".to_string(),
            min_net_spread_bps: dec!(1.0),
            order_notional_usd: dec!(25),
            allocated_capital_usd: dec!(50),
            enabled: true,
            max_loss_usd: dec!(8),
            remaining_loss_budget_usd: Some(dec!(8)),
            target_leverage: dec!(2),
            pause_new_orders: false,
            claimed_accounts: BTreeMap::new(),
            approved_model_hash: model_hash.map(str::to_string),
            approved_cost_model_version: cost_ver.map(str::to_string),
            kline_live_seal: None,
        }
    }

    const TEST_SNAPSHOT_HASH: &str =
        "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const TEST_CODE_HASH: &str =
        "sha256:1111111111111111111111111111111111111111111111111111111111111111";
    const TEST_RT_CFG_HASH: &str =
        "sha256:3333333333333333333333333333333333333333333333333333333333333333";

    fn sample_edge(opp_id: Uuid, now_ms: i64, lower_bps: Decimal) -> EdgeEstimate {
        let params_hash =
            compute_strategy_params_hash(AlgorithmId::DerivativesFundingLifecycle, dec!(1.0));
        let config_hash = compute_strategy_config_hash(
            AlgorithmId::DerivativesFundingLifecycle,
            &["BTC/USDT".to_string()],
            &[ExchangeId::Binance],
            dec!(500),
            dec!(2000),
            28_800_000,
            TEST_RT_CFG_HASH,
        );
        EdgeEstimate {
            opportunity_id: opp_id,
            algorithm: AlgorithmId::DerivativesFundingLifecycle,
            symbol: "BTC/USDT".to_string(),
            venues: vec![ExchangeId::Binance],
            min_notional_usd: dec!(500),
            calibrated_notional_usd: dec!(1000),
            max_notional_usd: dec!(2000),
            feature_snapshot_hash: TEST_SNAPSHOT_HASH.to_string(),
            model_id: "carry-v1".to_string(),
            model_hash: "sha256:abc123".to_string(),
            strategy_code_sha256: TEST_CODE_HASH.to_string(),
            strategy_params_hash: params_hash,
            strategy_config_hash: config_hash,
            cost_model_version: "cost-v1".to_string(),
            data_fidelity: DataFidelity::RawL2,
            created_at_ms: now_ms - 10_000,
            decision_ts_ms: now_ms,
            recv_ts_ms: now_ms - 100,
            valid_until_ms: now_ms + 3_600_000,
            horizon_ms: 28_800_000,
            mean_net_bps: dec!(12.5),
            lower_net_bps: lower_bps,
            p_win: dec!(0.64),
            sample_n: 420,
            independent_clusters: 310,
            regime_tag: Some("normal".to_string()),
        }
    }

    fn sample_exit_plan() -> ExitPlan {
        ExitPlan {
            lifecycle: crate::lifecycle::PositionLifecycle::Hedged,
            max_hold_ms: 28_800_000,
            net_take_profit_bps: Some(dec!(18)),
            net_stop_loss_bps: Some(dec!(-25)),
            target_exit_basis_bps: Some(dec!(2)),
            max_adverse_basis_widening_bps: Some(dec!(25)),
            trailing_activation_net_bps: None,
            trailing_retrace_bps: None,
            round_trip_fee_bps: dec!(15),
            normal_exit_collar_bps: dec!(35),
        }
    }

    fn sample_opp(now_ms: i64, edge: Option<EdgeEstimate>) -> ArbitrageOpportunity {
        let id = edge.as_ref().map_or_else(Uuid::new_v4, |e| e.opportunity_id);
        ArbitrageOpportunity {
            schema_version: CURRENT_SCHEMA_VERSION,
            id,
            strategy: StrategyKind::FundingRate,
            algorithm: AlgorithmId::DerivativesFundingLifecycle,
            route_key: "funding:BTC/USDT:binance".to_string(),
            summary: "Carry".to_string(),
            raw_spread_bps: dec!(45),
            estimated_cost_bps: dec!(15),
            factor_score_bps: dec!(30),
            notional_usd: dec!(1000),
            edge_estimate: edge,
            annualized_yield_pct: Some(dec!(30)),
            legs: vec![PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(95000),
                quantity: dec!(0.01),
                client_order_id: None,
                reduce_only: false,
            }],
            detected_at_ms: now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: Some(sample_exit_plan()),
            cost_breakdown: None,
            cost_estimate: None,
        }
    }

    fn sample_store(now_ms: i64) -> ValidationStore {
        let mut store = ValidationStore::new();
        let params_hash =
            compute_strategy_params_hash(AlgorithmId::DerivativesFundingLifecycle, dec!(1.0));
        let config_hash = compute_strategy_config_hash(
            AlgorithmId::DerivativesFundingLifecycle,
            &["BTC/USDT".to_string()],
            &[ExchangeId::Binance],
            dec!(500),
            dec!(2000),
            28_800_000,
            TEST_RT_CFG_HASH,
        );
        store
            .register_model(ApprovedModelRecord {
                model_id: "carry-v1".to_string(),
                model_hash: "sha256:abc123".to_string(),
                algorithm: AlgorithmId::DerivativesFundingLifecycle,
                strategy_code_sha256: TEST_CODE_HASH.to_string(),
                strategy_params_hash: params_hash,
                strategy_config_hash: config_hash,
                runtime_strategy_cfg_sha256: TEST_RT_CFG_HASH.to_string(),
                cost_model_version: "cost-v1".to_string(),
                cost_table_origin: CostTableOrigin::LiveExecutionHarvest,
                data_fidelity: DataFidelity::RawL2,
                valid_until_ms: now_ms + 86_400_000,
                min_sample_n: 300,
                min_independent_clusters: 100,
                allowed_regimes: vec!["normal".to_string()],
                allowed_symbols: vec!["BTC/USDT".to_string()],
                allowed_venues: vec![ExchangeId::Binance],
                validation_report_id: Some("wfo-carry-v1".to_string()),
                validation_report_sha256: None,
                oos_start_ms: now_ms - 30 * 86_400_000,
                oos_end_ms: now_ms - 86_400_000,
                revoked: false,
                min_notional_usd: dec!(500),
                max_notional_usd: dec!(2000),
                horizon_ms: 28_800_000,
                oos_mean_gross_bps: dec!(27.5),
                oos_lower_gross_bps: dec!(19.2),
                oos_p_win: dec!(0.64),
                sample_n: 420,
                independent_clusters: 310,
                calibration_bins: Vec::new(),
            })
            .expect("register sample model");
        store.register_cost_model_version("cost-v1", now_ms + 86_400_000);
        store
    }

    fn fresh_health(now_ms: i64) -> DataHealth {
        DataHealth {
            all_books_fresh: true,
            max_observed_book_age_ms: 250,
            max_allowed_book_age_ms: 5_000,
            latest_recv_ts_ms: now_ms - 100,
            fx_rates_valid: true,
            active_regime: Some("normal".to_string()),
            expected_snapshot_hash: Some(TEST_SNAPSHOT_HASH.to_string()),
            active_strategy_code_sha256: Some(TEST_CODE_HASH.to_string()),
            active_runtime_strategy_cfg_sha256: Some(TEST_RT_CFG_HASH.to_string()),
        }
    }

    #[test]
    fn admission_enforces_every_invariant_and_aggregates_rejections() {
        let now = 1_760_000_000_000i64;
        let lease = sample_lease(Some("sha256:abc123"), Some("cost-v1"));
        let store = sample_store(now);
        let health = fresh_health(now);

        // 1. Valid calibrated edge passes and derives exact USD EV
        let ok_id = Uuid::new_v4();
        let ok_opp = sample_opp(now, Some(sample_edge(ok_id, now, dec!(4.2))));
        assert_eq!(ok_opp.calibrated_ev_usd(), Some(dec!(1.2500)));
        let ticket = entry_admission(&ok_opp, now, &lease, &store, &health).expect("must admit");
        assert_eq!(ticket.model_hash(), "sha256:abc123");

        // 2. Missing EdgeEstimate -> NoEvidence
        let no_ev = sample_opp(now, None);
        assert_eq!(
            entry_admission(&no_ev, now, &lease, &store, &health),
            Err(DenyReason::NoEvidence)
        );

        // 3. Expired estimate -> StaleModel
        let mut stale_est = sample_edge(Uuid::new_v4(), now, dec!(4.2));
        stale_est.valid_until_ms = now;
        assert_eq!(
            entry_admission(&sample_opp(now, Some(stale_est)), now, &lease, &store, &health),
            Err(DenyReason::StaleModel)
        );

        // 4. Lower bound <= 0 even when mean > 0 and factor_score = +30 bps -> BelowLowerBound
        let neg_lb = sample_opp(now, Some(sample_edge(Uuid::new_v4(), now, dec!(0.0))));
        assert_eq!(
            entry_admission(&neg_lb, now, &lease, &store, &health),
            Err(DenyReason::BelowLowerBound)
        );

        // 5. Unsupported regime -> UnsupportedRegime
        let mut bad_health = health.clone();
        bad_health.active_regime = Some("panic_vol".to_string());
        assert_eq!(
            entry_admission(&ok_opp, now, &lease, &store, &bad_health),
            Err(DenyReason::UnsupportedRegime)
        );

        // 6. Synthetic data fidelity -> NoCalibration
        let mut synth = sample_edge(Uuid::new_v4(), now, dec!(4.2));
        synth.data_fidelity = DataFidelity::Synthetic;
        assert_eq!(
            entry_admission(&sample_opp(now, Some(synth)), now, &lease, &store, &health),
            Err(DenyReason::NoCalibration)
        );

        // 7. Mismatched opportunity_id / symbol / venue / empty snapshot hash -> TargetMismatch
        let mut wrong_id_opp = ok_opp.clone();
        wrong_id_opp.id = Uuid::new_v4();
        assert_eq!(
            entry_admission(&wrong_id_opp, now, &lease, &store, &health),
            Err(DenyReason::TargetMismatch)
        );
        let mut wrong_sym = sample_edge(Uuid::new_v4(), now, dec!(4.2));
        wrong_sym.symbol = "ETH/USDT".to_string();
        assert_eq!(
            entry_admission(&sample_opp(now, Some(wrong_sym)), now, &lease, &store, &health),
            Err(DenyReason::TargetMismatch)
        );
        let mut wrong_venue = sample_edge(Uuid::new_v4(), now, dec!(4.2));
        wrong_venue.venues = vec![ExchangeId::Hyperliquid];
        assert_eq!(
            entry_admission(&sample_opp(now, Some(wrong_venue)), now, &lease, &store, &health),
            Err(DenyReason::TargetMismatch)
        );
        let mut empty_hash = sample_edge(Uuid::new_v4(), now, dec!(4.2));
        empty_hash.feature_snapshot_hash.clear();
        assert_eq!(
            entry_admission(&sample_opp(now, Some(empty_hash)), now, &lease, &store, &health),
            Err(DenyReason::TargetMismatch)
        );

        // 8. Notional exceeding max_notional_usd -> NotionalOutOfCalibration
        let mut oversize_opp = ok_opp.clone();
        oversize_opp.notional_usd = dec!(2500);
        assert_eq!(
            entry_admission(&oversize_opp, now, &lease, &store, &health),
            Err(DenyReason::NotionalOutOfCalibration)
        );

        // 9. Non-causal created_at_ms > decision_ts_ms -> StaleData
        let mut non_causal = sample_edge(Uuid::new_v4(), now, dec!(4.2));
        non_causal.created_at_ms = non_causal.decision_ts_ms + 1;
        assert_eq!(
            entry_admission(&sample_opp(now, Some(non_causal)), now, &lease, &store, &health),
            Err(DenyReason::StaleData)
        );

        // 10. Rejection tracker suppresses WARN storm within 60s window
        let mut tracker = AdmissionRejectionTracker::default();
        assert!(tracker.record("live-carry-1", DenyReason::NoEvidence, "r1", now));
        assert!(!tracker.record("live-carry-1", DenyReason::NoEvidence, "r1", now + 1_000));
        assert!(tracker.record(
            "live-carry-1",
            DenyReason::NoEvidence,
            "r1",
            now + REJECTION_LOG_COOLDOWN_MS
        ));
        assert_eq!(tracker.count_for("live-carry-1", DenyReason::NoEvidence), 3);

        // 11. §2.3 Notional below min_notional_usd -> NotionalOutOfCalibration
        let mut undersize_opp = ok_opp.clone();
        undersize_opp.notional_usd = dec!(100);
        assert_eq!(
            entry_admission(&undersize_opp, now, &lease, &store, &health),
            Err(DenyReason::NotionalOutOfCalibration)
        );

        // 12. §2.3 Missing ExitPlan or horizon > 2x max_hold_ms -> HorizonMismatch
        let mut no_exit_opp = ok_opp.clone();
        no_exit_opp.exit_plan = None;
        assert_eq!(
            entry_admission(&no_exit_opp, now, &lease, &store, &health),
            Err(DenyReason::HorizonMismatch)
        );
        let mut bad_horizon_opp = ok_opp.clone();
        bad_horizon_opp.exit_plan.as_mut().unwrap().max_hold_ms = 60_000;
        assert_eq!(
            entry_admission(&bad_horizon_opp, now, &lease, &store, &health),
            Err(DenyReason::HorizonMismatch)
        );

        // 13. §2.3 Snapshot hash mismatch -> TargetMismatch
        let mut wrong_hash_health = health.clone();
        wrong_hash_health.expected_snapshot_hash = Some("sha256:tampered".to_string());
        assert_eq!(
            entry_admission(&ok_opp, now, &lease, &store, &wrong_hash_health),
            Err(DenyReason::TargetMismatch)
        );

        // 14. Strict Schema v2 rejects unknown legacy JSON keys
        let legacy_json = r#"{"id":"00000000-0000-0000-0000-000000000001","expected_net_profit_bps":"12.0"}"#;
        assert!(serde_json::from_str::<ArbitrageOpportunity>(legacy_json).is_err());

        // 15. Regime self-proof loop eliminated: active_regime=None MUST fail even if est.regime_tag="normal"
        let mut missing_regime_health = health.clone();
        missing_regime_health.active_regime = None;
        assert_eq!(
            entry_admission(&ok_opp, now, &lease, &store, &missing_regime_health),
            Err(DenyReason::UnsupportedRegime)
        );

        // 16. classify_live_book_regime classifies tight/normal/wide deterministically and fails closed on empty/crossed
        assert_eq!(classify_live_book_regime(&[]), None);
        let tight = vec![LegBookHashInput {
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Perp,
            best_bid: dec!(100000),
            best_ask: dec!(100020),
            sequence: 1,
            book_ts_ms: now,
        }];
        assert_eq!(classify_live_book_regime(&tight).as_deref(), Some("tight_liquid"));
        let wide = vec![LegBookHashInput {
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Perp,
            best_bid: dec!(100000),
            best_ask: dec!(100400),
            sequence: 1,
            book_ts_ms: now,
        }];
        assert_eq!(classify_live_book_regime(&wide).as_deref(), Some("wide_volatile"));

        // 17. B-01: VerifiedExchangeArchive MUST NOT be promotable for any algorithm
        for &algo in &AlgorithmId::ALL {
            assert!(
                !DataFidelity::VerifiedExchangeArchive.is_promotable_for_algorithm(algo),
                "VerifiedExchangeArchive must be blocked for {:?}",
                algo
            );
        }

        // 18. B-04: Code fingerprint or params mismatch MUST fail entry_admission with ModelMismatch
        let mut changed_code_health = health.clone();
        changed_code_health.active_strategy_code_sha256 = Some(
            "sha256:2222222222222222222222222222222222222222222222222222222222222222".to_string(),
        );
        assert_eq!(
            entry_admission(&ok_opp, now, &lease, &store, &changed_code_health),
            Err(DenyReason::ModelMismatch)
        );
        let mut changed_params_lease = lease.clone();
        changed_params_lease.min_net_spread_bps = dec!(9.9);
        assert_eq!(
            entry_admission(&ok_opp, now, &changed_params_lease, &store, &health),
            Err(DenyReason::ModelMismatch)
        );
        let mut changed_rt_cfg_health = health.clone();
        changed_rt_cfg_health.active_runtime_strategy_cfg_sha256 = Some(
            "sha256:4444444444444444444444444444444444444444444444444444444444444444".to_string(),
        );
        assert_eq!(
            entry_admission(&ok_opp, now, &lease, &store, &changed_rt_cfg_health),
            Err(DenyReason::ModelMismatch)
        );
    }

    #[test]
    fn verifiable_validation_report_enforces_provenance_non_empty_whitelists_multi_bins_and_append_only() {
        let now = 1_760_000_000_000i64;
        let provenance = ValidationRunProvenance {
            server_run_id: Uuid::new_v4(),
            executor_binary_version: "arb-control-plane/1.0.0".to_string(),
            strategy_code_sha256: TEST_CODE_HASH.to_string(),
            strategy_params_hash: compute_strategy_params_hash(
                AlgorithmId::DerivativesFundingLifecycle,
                dec!(1.0),
            ),
            strategy_config_hash: compute_strategy_config_hash(
                AlgorithmId::DerivativesFundingLifecycle,
                &["BTC/USDT".to_string()],
                &[ExchangeId::Binance],
                dec!(500),
                dec!(2000),
                28_800_000,
                TEST_RT_CFG_HASH,
            ),
            runtime_strategy_cfg_sha256: TEST_RT_CFG_HASH.to_string(),
            dataset_shards: vec![DatasetShardDigest {
                file_name: "raw_l2_part0.jsonl".to_string(),
                byte_len: 1024,
                sha256: "sha256:0000000000000000000000000000000000000000000000000000000000000001"
                    .to_string(),
                tick_count: 1000,
                min_ts_ms: now - 35 * 86_400_000,
                max_ts_ms: now - 86_400_000,
            }],
            dataset_manifest_sha256:
                "sha256:0000000000000000000000000000000000000000000000000000000000000002".to_string(),
            evaluation_methodology: "purged_expanding_oos_block_eval_v2".to_string(),
            cost_model_version: "cost-v1".to_string(),
            cost_table_sha256:
                "sha256:0000000000000000000000000000000000000000000000000000000000000003".to_string(),
            executed_at_ms: now,
            server_seal_hmac: "hmac-sha256:test-seal".to_string(),
        };
        let report = VerifiableValidationReport {
            report_id: "wfo-r1-001".to_string(),
            report_sha256: String::new(),
            algorithm: AlgorithmId::DerivativesFundingLifecycle,
            data_fidelity: DataFidelity::RawL2,
            cost_model_version: "cost-v1".to_string(),
            cost_table_origin: CostTableOrigin::LiveExecutionHarvest,
            allowed_symbols: vec!["BTC/USDT".to_string()],
            allowed_venues: vec![ExchangeId::Binance],
            allowed_regimes: vec!["tight_liquid".to_string()],
            min_notional_usd: dec!(500),
            max_notional_usd: dec!(2000),
            horizon_ms: 28_800_000,
            oos_start_ms: now - 35 * 86_400_000,
            oos_end_ms: now - 86_400_000,
            valid_folds: 4,
            oos_total_trades: 350,
            oos_independent_clusters: 120,
            oos_mean_gross_bps: dec!(48.0),
            oos_lower_gross_bps: dec!(40.0),
            oos_p_win: dec!(0.65),
            oos_net_1x_bps: dec!(16.0),
            oos_lower_ci_net_1x_bps: dec!(8.0),
            oos_net_2x_bps: dec!(4.0),
            oos_net_pnl_ex_top5_usd: dec!(120.0),
            oos_net_pnl_ex_top1_symbol_usd: dec!(80.0),
            deflated_sharpe_prob: dec!(0.95),
            fold_rank_instability_ratio: dec!(0.20),
            final_holdout_trades: 80,
            final_holdout_net_pnl_usd: dec!(45.0),
            calibration_bins: vec![
                SignalCalibrationBin {
                    regime_tag: "tight_liquid".to_string(),
                    min_signal_abs_bps: dec!(20),
                    max_signal_abs_bps: dec!(40),
                    oos_coverage_ratio: dec!(0.50),
                    sample_n: 175,
                    independent_clusters: 60,
                    oos_mean_gross_bps: dec!(42.0),
                    oos_lower_gross_bps: dec!(35.0),
                    oos_p_win: dec!(0.62),
                },
                SignalCalibrationBin {
                    regime_tag: "tight_liquid".to_string(),
                    min_signal_abs_bps: dec!(40.01),
                    max_signal_abs_bps: dec!(80),
                    oos_coverage_ratio: dec!(0.50),
                    sample_n: 175,
                    independent_clusters: 60,
                    oos_mean_gross_bps: dec!(54.0),
                    oos_lower_gross_bps: dec!(45.0),
                    oos_p_win: dec!(0.68),
                },
            ],
            provenance,
            is_promotable: true,
            rejection_reasons: Vec::new(),
            revoked: false,
        }
        .with_canonical_sha256();
        assert!(report.verify_promotion_gates().is_ok());

        // 1. Tampering breaks SHA verification
        let mut tampered = report.clone();
        tampered.oos_mean_gross_bps = dec!(99.0);
        assert!(tampered
            .verify_promotion_gates()
            .unwrap_err()
            .iter()
            .any(|e| e == "report_sha256_mismatch"));

        // 2. P0-5: Single constant bin is rejected
        let mut one_bin = report.clone();
        one_bin.calibration_bins.truncate(1);
        let one_bin = one_bin.with_canonical_sha256();
        assert!(one_bin
            .verify_promotion_gates()
            .unwrap_err()
            .iter()
            .any(|e| e.starts_with("insufficient_conditional_calibration_bins")));

        // 3. P0-6: Empty allowed_symbols / allowed_venues / allowed_regimes are rejected
        let mut empty_wl = report.clone();
        empty_wl.allowed_symbols.clear();
        empty_wl.allowed_venues.clear();
        empty_wl.allowed_regimes.clear();
        let empty_wl = empty_wl.with_canonical_sha256();
        let errs = empty_wl.verify_promotion_gates().unwrap_err();
        assert!(errs.iter().any(|e| e == "empty_allowed_symbols"));
        assert!(errs.iter().any(|e| e == "empty_allowed_venues"));
        assert!(errs.iter().any(|e| e == "empty_allowed_regimes"));

        // 4. P0-4: Missing server seal or dataset shards is rejected
        let mut no_prov = report.clone();
        no_prov.provenance.dataset_shards.clear();
        let no_prov = no_prov.with_canonical_sha256();
        assert!(no_prov
            .verify_promotion_gates()
            .unwrap_err()
            .iter()
            .any(|e| e == "invalid_or_missing_server_provenance"));

        // 5. P1: ValidationStore is strictly append-only
        let mut vs = ValidationStore::new();
        vs.register_report(report.clone()).expect("first insert");
        assert!(vs.register_report(report).is_err());
    }
}
