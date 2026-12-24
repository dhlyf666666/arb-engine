//! 真实历史盘口事件驱动回测引擎与 `50ms / 150ms` 信号存活率衰减实验室。
//! 1. 彻底删除一切硬编码正弦波或随机伪造行情生成器：空历史输入诚实返回 `0` 帧、`0` 交易报告；
//! 2. Parquet 还原 `HistoricalMarketTick` 保留有符号 `lead_lag_div_bps` 真实市场方向（禁止 `.abs()` 伪造 100% 倒挂套利）；
//! 3. 删除 `||` 旁路短路，100% 统一经由 `StrategyPluginRegistry` 驱动全量 22 套算法评估；
//! 4. 在 `t + network_latency_ms` 延迟盘口逐腿检验可成交性：单腿踏空触发已成腿市价紧急平仓计入真实滑点+双倍手续费亏损，绝不将负收益交易篡改隐藏进 `missed_by_latency_decay`；
//! 5. 全链路采用 `Decimal` 精确核算毛利、手续费、净利、净值曲线、最大回撤，并按真实回放时间跨度归一化年化夏普比率。

use std::collections::{HashMap, VecDeque};
use std::env;
use std::path::Path;
use std::sync::Arc;

use chrono::Utc;
use parking_lot::RwLock;
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::{SystemConfig, TriangularCycleConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::plugin::{MarketSpecProvider, StrategyPluginEvalContext, StrategyPluginRegistry};
use crate::quant::ml_trainer::QuantAutoTrainer;
use crate::quant::parquet_writer::{
    read_parquet_historical_snapshots, LabeledFeatureRow,
};
use crate::quant::strategy::QuantAlphaEngine;
use crate::strategy::triangular::discover_cycles_from_symbols;
use crate::types::{
    compute_tight_entry_ioc_collar_bps, split_symbol, AlgorithmId, ArbitrageOpportunity,
    ExchangeId, ExitPlan, FeedSource, FundingRateTick, InstrumentType, MarketKey,
    OnchainPerpTelemetry, OrderBookSnapshot, PlannedLeg, PositionLifecycle, PriceLevel, Side,
    StrategyFamily,
};

const DECAY_PROBE_FIRST_MS: u64 = 50;
const DECAY_PROBE_SECOND_DELTA_MS: u64 = 100;
const MAX_DECAY_SAMPLES: usize = 60;
const RECENT_SUMMARY_SAMPLES: usize = 20;
const BPS_SCALE: Decimal = dec!(10000);
const MAX_MAKER_BOOK_SPREAD_BPS: Decimal = dec!(22.0);
const EXPIRED_MAKER_SIGNAL_PENALTY_BPS: Decimal = dec!(-5.0);
const MAX_FUNDING_TICK_AGE_MS: i64 = 180_000;
const FUNDING_SETTLEMENT_WINDOW_MS: i64 = 25 * 60_000;
const DEFAULT_BOOK_LEVEL_QTY: Decimal = dec!(500);
const MS_PER_DAY_F64: f64 = 86_400_000.0;
const DAYS_PER_YEAR_F64: f64 = 365.25;
/// 因果延迟执行帧允许的最大离散采样间隔上界（毫秒）：超过该间隔（如 60s 粗粒度 K 线测试 20ms 延迟）严格 Fail-Closed 返回 `NoMarketData`（P0 #5）。
const MAX_CAUSAL_EXEC_FRAME_GAP_MS: i64 = 5_500;
/// 被动 Maker 限价挂单在跨所对冲回测中的最长驻留等待成交窗口（毫秒）。
const REPLAY_MAKER_RESTING_WINDOW_MS: i64 = 5_000;
/// 单腿震荡/被动做市 `Post-Only` 挂单在 5s 切片回测中的最长有效驻留窗口（毫秒）。
const REPLAY_SINGLE_PASSIVE_RESTING_WINDOW_MS: i64 = 20_000;
/// 同一路由两次触发之间的最小冷却间隔（毫秒）。
const REPLAY_SIGNAL_COOLDOWN_MS: i64 = 250;
/// Parquet 回测样本外（OOS）切分前的训练集 + 验证集占比百分数（前 80% 严禁回测泄漏）。
const PARQUET_OOS_SPLIT_PCT: usize = 80;
/// Parquet 样本外切分处的标准 Purged-Embargo 隔离窗口（15m + 30s 抖动 = 930s，与 `ml_trainer` 对齐）。
const PARQUET_PURGED_EMBARGO_MS: i64 = 930_000;

fn default_tick_depth_qty() -> Decimal {
    DEFAULT_BOOK_LEVEL_QTY
}

/// 单腿交易所原始多档 WebSocket L2 采集溯源凭证。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawL2LegProvenance {
    pub ws_channel: String,
    pub exch_ts_ms: i64,
    pub recv_ts_us: i64,
    pub book_seq_id: u64,
    pub raw_frame_sha256: String,
}

/// 双腿配对 Tick 的服务端原始 L2 采集溯源与链式 HMAC 封签凭证。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawL2TickProvenance {
    pub capture_session_id: String,
    pub buy_leg: RawL2LegProvenance,
    pub sell_leg: RawL2LegProvenance,
    pub capture_chain_hmac: String,
}

/// 单条双边历史盘口、微观挂单厚度、资金费率与链上 OI 时间切片。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoricalMarketTick {
    pub timestamp_ms: i64,
    pub symbol: String,
    pub buy_exchange: ExchangeId,
    pub buy_instrument: InstrumentType,
    pub buy_bid: Decimal,
    pub buy_ask: Decimal,
    pub sell_exchange: ExchangeId,
    pub sell_instrument: InstrumentType,
    pub sell_bid: Decimal,
    pub sell_ask: Decimal,
    pub funding_rate_bps: Decimal,
    #[serde(default = "default_tick_depth_qty")]
    pub buy_bid_qty: Decimal,
    #[serde(default = "default_tick_depth_qty")]
    pub buy_ask_qty: Decimal,
    #[serde(default = "default_tick_depth_qty")]
    pub sell_bid_qty: Decimal,
    #[serde(default = "default_tick_depth_qty")]
    pub sell_ask_qty: Decimal,
    #[serde(default)]
    pub buy_funding_rate_bps: Option<Decimal>,
    #[serde(default)]
    pub next_funding_time_ms: Option<i64>,
    #[serde(default)]
    pub open_interest_base: Option<Decimal>,
    #[serde(default)]
    pub hl_oracle_premium_bps: Option<Decimal>,
    #[serde(default)]
    pub hl_impact_spread_bps: Option<Decimal>,
    #[serde(default)]
    pub hl_hourly_funding_bps: Option<Decimal>,
    #[serde(default)]
    pub taker_buy_notional_usd: Option<Decimal>,
    #[serde(default)]
    pub taker_sell_notional_usd: Option<Decimal>,
    /// 显式多档 L2 买盘深度（默认为空，表示仅 1 档 BBO 数据；非空时按真实多档阶梯构建盘口）。
    #[serde(default)]
    pub buy_bids_l2: Vec<PriceLevel>,
    #[serde(default)]
    pub buy_asks_l2: Vec<PriceLevel>,
    #[serde(default)]
    pub sell_bids_l2: Vec<PriceLevel>,
    #[serde(default)]
    pub sell_asks_l2: Vec<PriceLevel>,
    /// 仅限离线单元测试标记：为 `true` 表示多档深度由 BBO 合成，受控 `RawL2` 封签与验证管线一律硬拒绝。
    #[serde(default)]
    pub synthetic_l2: bool,
    /// 服务端采集的逐 Tick 原始 WebSocket L2 溯源与链式 HMAC 封签凭证（`RawL2` 验证强制校验）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_l2_provenance: Option<RawL2TickProvenance>,
}

impl HistoricalMarketTick {
    /// 仅用于离线确定性单元测试重放：显式附加 5 档等距均分深度阶梯并标记 `synthetic_l2 = true`；
    /// 受控服务端 `RawL2` 封签与验证管线一律硬拒绝该标记或等距均分特征。
    pub fn with_explicit_five_level_l2(mut self) -> Self {
        let mk_ladder = |top_px: Decimal, total_qty: Decimal, is_bid: bool| -> Vec<PriceLevel> {
            let per_lvl = (total_qty.max(Decimal::ZERO) / dec!(5)).normalize();
            let step = (top_px * dec!(0.0001)).max(dec!(0.000001));
            (0..5i64)
                .map(|i| {
                    let delta = step * Decimal::from(i);
                    let px = if is_bid {
                        (top_px - delta).max(dec!(0.000001))
                    } else {
                        top_px + delta
                    };
                    PriceLevel::new(px.normalize(), per_lvl)
                })
                .collect()
        };
        if self.buy_bids_l2.is_empty() {
            self.buy_bids_l2 = mk_ladder(self.buy_bid, self.buy_bid_qty, true);
        }
        if self.buy_asks_l2.is_empty() {
            self.buy_asks_l2 = mk_ladder(self.buy_ask, self.buy_ask_qty, false);
        }
        if self.sell_bids_l2.is_empty() {
            self.sell_bids_l2 = mk_ladder(self.sell_bid, self.sell_bid_qty, true);
        }
        if self.sell_asks_l2.is_empty() {
            self.sell_asks_l2 = mk_ladder(self.sell_ask, self.sell_ask_qty, false);
        }
        self.synthetic_l2 = true;
        self
    }
}

impl Default for HistoricalMarketTick {
    fn default() -> Self {
        Self {
            timestamp_ms: 0,
            symbol: "BTC/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Spot,
            buy_bid: dec!(100),
            buy_ask: dec!(100.02),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Spot,
            sell_bid: dec!(100),
            sell_ask: dec!(100.02),
            funding_rate_bps: Decimal::ZERO,
            buy_bid_qty: DEFAULT_BOOK_LEVEL_QTY,
            buy_ask_qty: DEFAULT_BOOK_LEVEL_QTY,
            sell_bid_qty: DEFAULT_BOOK_LEVEL_QTY,
            sell_ask_qty: DEFAULT_BOOK_LEVEL_QTY,
            buy_funding_rate_bps: None,
            next_funding_time_ms: None,
            open_interest_base: None,
            hl_oracle_premium_bps: None,
            hl_impact_spread_bps: None,
            hl_hourly_funding_bps: None,
            taker_buy_notional_usd: None,
            taker_sell_notional_usd: None,
            buy_bids_l2: Vec::new(),
            buy_asks_l2: Vec::new(),
            sell_bids_l2: Vec::new(),
            sell_asks_l2: Vec::new(),
            synthetic_l2: false,
            raw_l2_provenance: None,
        }
    }
}

/// 单笔线上机会在 `t+50ms` 与 `t+150ms` 的真实盘口边际衰减采样点。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlphaDecaySample {
    pub opportunity_id: Uuid,
    pub symbol: String,
    pub route_key: String,
    pub initial_factor_score_bps: Decimal,
    pub edge_after_50ms_bps: Decimal,
    pub edge_after_150ms_bps: Decimal,
    pub survived_50ms: bool,
    pub timestamp_ms: i64,
}

/// 线上信号存活率与边际衰减聚合摘要。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlphaDecaySummary {
    pub total_samples: usize,
    pub survival_rate_50ms_pct: Decimal,
    pub avg_initial_edge_bps: Decimal,
    pub avg_decay_50ms_bps: Decimal,
    pub recent_samples: Vec<AlphaDecaySample>,
}

/// 事件驱动历史盘口回测请求参数。
#[derive(Debug, Clone, Deserialize)]
pub struct BacktestRequest {
    pub symbol: String,
    pub archetype: String,
    pub initial_capital_usd: Decimal,
    pub order_notional_usd: Decimal,
    pub min_net_spread_bps: Decimal,
    pub network_latency_ms: u64,
    pub fee_bps_per_leg: Decimal,
    pub ticks_count: usize,
}

/// 单笔已闭环回测交易样本（用于按单笔真实名义金额归一化 bps、自动推导观测白名单与嵌套样本外条件校准）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayTradeSample {
    pub symbol: String,
    /// 全部已成交腿规范化大写币对（双币配对策略用于完整推导 `allowed_symbols` 白名单）。
    #[serde(default)]
    pub leg_symbols: Vec<String>,
    pub venues: Vec<ExchangeId>,
    pub regime_tag: String,
    pub signal_abs_bps: Decimal,
    pub notional_usd: Decimal,
    /// 入场决策时的机会名义规模（`opp.notional_usd`，与 T0 `CalibratedEdgeProducer` 规模校验 1:1 同源）。
    #[serde(default)]
    pub requested_notional_usd: Decimal,
    /// 入场决策时刻预先估算的全摩擦往返成本（bps，严格因果、零平仓未来信息，与 T0 `cost_est.p90_bps` 同源）。
    #[serde(default)]
    pub entry_estimated_cost_bps: Decimal,
    pub gross_pnl_usd: Decimal,
    pub net_pnl_usd: Decimal,
    pub entry_ts_ms: i64,
    pub exit_ts_ms: i64,
}

/// 事件驱动历史盘口回测结果报告。
#[derive(Debug, Clone, Serialize)]
pub struct BacktestReport {
    pub run_id: Uuid,
    pub symbol: String,
    pub archetype: String,
    pub ticks_replayed: usize,
    pub network_latency_ms: u64,
    pub total_signals: u64,
    pub executed_trades: u64,
    pub missed_by_latency_decay: u64,
    pub win_rate_pct: Decimal,
    pub gross_pnl_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub net_pnl_usd: Decimal,
    pub return_pct: Decimal,
    pub max_drawdown_usd: Decimal,
    pub sharpe_ratio: Decimal,
    pub equity_curve: Vec<Decimal>,
    /// 复式分项 PnL 归因（价差 / 资金费 / 手续费 / 滑点 / 汇兑 / 盯市严格守恒）。
    #[serde(default)]
    pub pnl_attribution: arb_types::PnlAttributionBreakdown,
    /// Bailey-Lopez de Prado 折减夏普概率（Deflated Sharpe Ratio Probability ∈ [0, 1]）。
    #[serde(default)]
    pub deflated_sharpe_prob: Decimal,
    /// 样本外回测过拟合概率（Probability of Backtest Overfitting ∈ [0, 1]）。
    #[serde(default)]
    pub pbo_overfitting_prob: Decimal,
    /// 回测数据保真度标签（`FeatureOnly` / `Synthetic` 永不可晋升实盘）。
    pub data_fidelity: arb_types::DataFidelity,
    /// 是否满足实盘晋升前提（必须为 `RawL2` 且净盈亏为正且有独立样本簇）。
    pub is_promotable: bool,
    /// 非重叠 15 分钟时间簇内的独立事件数。
    pub independent_clusters: u32,
    /// 逐笔净盈亏明细（USD，供多折 OOS 校验剔除 top-5 交易后的稳健性）。
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub trade_net_pnls_usd: Vec<Decimal>,
    /// 逐笔完整交易样本（含真实单笔名义金额、入场盘口状态、信号强度与币种/交易所集合）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trade_samples: Vec<ReplayTradeSample>,
}

/// 单折 Purged Expanding OOS 块验证摘要。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalkForwardFoldOutcome {
    pub fold_index: usize,
    pub train_start_ms: i64,
    pub train_end_ms: i64,
    pub oos_start_ms: i64,
    pub oos_end_ms: i64,
    pub oos_trades: u64,
    pub oos_net_pnl_usd: Decimal,
    pub oos_sharpe: Decimal,
}

/// 完整 T3 固定规则多折 Purged OOS 块验证报告：
/// 明确区分于带每折参数寻优的 Walk-Forward Model Selection（无折内参数拟合，采用固定规则扩展锚点 OOS 块验证），
/// 含 `>= 4` 折 purged/embargoed OOS、精确 `2×` 成本压力、按单笔真实名义金额归一化 bps、多桶条件校准与未触碰 `final_holdout`。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PurgedOosBlockValidationReport {
    pub algorithm: AlgorithmId,
    pub data_fidelity: arb_types::DataFidelity,
    pub evaluation_methodology: String,
    pub folds: Vec<WalkForwardFoldOutcome>,
    pub oos_start_ms: i64,
    pub oos_end_ms: i64,
    pub oos_total_trades: u64,
    pub oos_independent_clusters: u32,
    pub oos_net_pnl_usd: Decimal,
    pub oos_net_2x_pnl_usd: Decimal,
    pub oos_mean_gross_bps: Decimal,
    pub oos_lower_gross_bps: Decimal,
    pub oos_net_1x_bps: Decimal,
    pub oos_lower_ci_net_1x_bps: Decimal,
    pub oos_net_2x_bps: Decimal,
    pub oos_p_win: Decimal,
    pub oos_net_pnl_ex_top5_usd: Decimal,
    pub oos_net_pnl_ex_top1_symbol_usd: Decimal,
    pub oos_sharpe: Decimal,
    pub deflated_sharpe_prob: Decimal,
    /// 4 折 IS/OOS 排名退化比率（显式区分于多变体 CSCV PBO）。
    pub fold_rank_instability_ratio: Decimal,
    pub final_holdout_trades: u64,
    pub final_holdout_net_pnl_usd: Decimal,
    pub observed_symbols: Vec<String>,
    pub observed_venues: Vec<ExchangeId>,
    pub observed_regimes: Vec<String>,
    /// 由实际 OOS 成交样本推导的最小/最大单笔名义金额与 P90 持有期（ms），杜绝外部请求任意指定校准边界。
    pub observed_min_notional_usd: Decimal,
    pub observed_max_notional_usd: Decimal,
    pub observed_p90_hold_ms: i64,
    pub calibration_bins: Vec<arb_types::SignalCalibrationBin>,
    pub is_promotable: bool,
    pub rejection_reasons: Vec<String>,
}

impl PurgedOosBlockValidationReport {
    /// 转换为带服务端不可伪造溯源 `ValidationRunProvenance` 的 `VerifiableValidationReport`：
    /// `allowed_symbols` / `allowed_venues` / `allowed_regimes` / `min_notional_usd` / `max_notional_usd` / `horizon_ms`
    /// 全部严格由实际 OOS 样本观测集合推导（P0-6 + 校准边界绑定，杜绝调用方任意指定）。
    pub fn to_verifiable_report(
        &self,
        report_id: impl Into<String>,
        cost_model_version: impl Into<String>,
        cost_table_origin: arb_types::CostTableOrigin,
        provenance: arb_types::ValidationRunProvenance,
    ) -> arb_types::VerifiableValidationReport {
        let derived_horizon_ms = if self.algorithm.position_lifecycle() == PositionLifecycle::None {
            self.observed_p90_hold_ms.clamp(1_000, 60_000)
        } else {
            self.observed_p90_hold_ms.max(1_000)
        };
        arb_types::VerifiableValidationReport {
            report_id: report_id.into(),
            report_sha256: String::new(),
            algorithm: self.algorithm,
            data_fidelity: self.data_fidelity,
            cost_model_version: cost_model_version.into(),
            cost_table_origin,
            allowed_symbols: self.observed_symbols.clone(),
            allowed_venues: self.observed_venues.clone(),
            allowed_regimes: self.observed_regimes.clone(),
            min_notional_usd: self.observed_min_notional_usd,
            max_notional_usd: self.observed_max_notional_usd,
            horizon_ms: derived_horizon_ms,
            oos_start_ms: self.oos_start_ms,
            oos_end_ms: self.oos_end_ms,
            valid_folds: self.folds.len() as u32,
            oos_total_trades: self.oos_total_trades,
            oos_independent_clusters: self.oos_independent_clusters,
            oos_mean_gross_bps: self.oos_mean_gross_bps,
            oos_lower_gross_bps: self.oos_lower_gross_bps,
            oos_p_win: self.oos_p_win,
            oos_net_1x_bps: self.oos_net_1x_bps,
            oos_lower_ci_net_1x_bps: self.oos_lower_ci_net_1x_bps,
            oos_net_2x_bps: self.oos_net_2x_bps,
            oos_net_pnl_ex_top5_usd: self.oos_net_pnl_ex_top5_usd,
            oos_net_pnl_ex_top1_symbol_usd: self.oos_net_pnl_ex_top1_symbol_usd,
            deflated_sharpe_prob: self.deflated_sharpe_prob,
            fold_rank_instability_ratio: self.fold_rank_instability_ratio,
            final_holdout_trades: self.final_holdout_trades,
            final_holdout_net_pnl_usd: self.final_holdout_net_pnl_usd,
            calibration_bins: self.calibration_bins.clone(),
            provenance,
            is_promotable: self.is_promotable,
            rejection_reasons: self.rejection_reasons.clone(),
            revoked: false,
        }
        .with_canonical_sha256()
    }
}

/// P0-5: 从真实 OOS 成交样本按 `(regime_tag, signal_abs_bps)` 分位数拟合多桶条件校准表：
/// 仅保留满足 `sample_n >= 30` 且 `independent_clusters >= 15` 的分桶，严格按四舍五入后信号值切分并避开同值平局，
/// 保证每桶 `[min_signal_abs_bps, max_signal_abs_bps]` 精确等于桶内观测极值且同 regime 相邻桶严格不重叠（桶外 Fail-Closed）。
/// 仅基于因果训练样本拟合连续、互不重叠的条件分桶边界 `(regime_tag, min_signal_abs_bps, max_signal_abs_bps)`：
/// 内部相邻分位桶连续衔接以防未见连续信号落入离散裂缝，外部严格封闭在训练观测支集 `[group_min, group_max]` 内（零外推）。
fn fit_contiguous_bin_boundaries(
    train_trades: &[ReplayTradeSample],
) -> Vec<(String, Decimal, Decimal)> {
    if train_trades.is_empty() {
        return Vec::new();
    }
    let mut by_regime: std::collections::BTreeMap<String, Vec<(Decimal, i64)>> =
        std::collections::BTreeMap::new();
    for t in train_trades {
        let regime = t.regime_tag.trim();
        if matches!(regime, "tight_liquid" | "normal_liquid" | "wide_volatile")
            && t.notional_usd > Decimal::ZERO
        {
            let sig = t.signal_abs_bps.abs().round_dp(4);
            by_regime
                .entry(regime.to_string())
                .or_default()
                .push((sig, t.entry_ts_ms));
        }
    }
    let min_n = arb_types::MIN_CALIBRATION_BIN_SAMPLES as usize;
    let power_chunk_n = 180usize;
    let valid_regimes_count = by_regime.values().filter(|g| g.len() >= min_n).count();
    let mut boundaries = Vec::new();
    for (regime_tag, mut group) in by_regime {
        if group.len() < min_n {
            continue;
        }
        group.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        // 统计功率分桶：多 regime 存在时按 ~180 样本/桶切分避免小桶置信区间虚宽；单 regime 时保证 >= 2 桶。
        let target_bins = if valid_regimes_count >= 2 {
            (group.len() / power_chunk_n).clamp(1, 4)
        } else if group.len() >= min_n * 2 {
            (group.len() / power_chunk_n).clamp(2, 4)
        } else {
            1
        };
        let target_chunk = group.len() / target_bins;

        let mut ranges: Vec<(usize, usize)> = Vec::with_capacity(target_bins);
        let mut cursor = 0usize;
        while cursor < group.len() {
            let remaining = group.len() - cursor;
            if remaining < min_n * 2 || ranges.len() + 1 == target_bins {
                ranges.push((cursor, group.len()));
                break;
            }
            let mut split = (cursor + target_chunk).min(group.len());
            let boundary_sig = group[split - 1].0;
            while split < group.len() && group[split].0 == boundary_sig {
                split += 1;
            }
            if group.len() - split < min_n {
                ranges.push((cursor, group.len()));
                break;
            }
            ranges.push((cursor, split));
            cursor = split;
        }

        let mut prev_max: Option<Decimal> = None;
        for (start, end) in ranges {
            let slice = &group[start..end];
            if slice.len() < min_n {
                continue;
            }
            let raw_min = slice.first().map_or(Decimal::ZERO, |(s, _)| *s);
            let max_sig = slice.last().map_or(Decimal::ZERO, |(s, _)| *s);
            let min_sig = match prev_max {
                Some(pm) => (pm + dec!(0.0001)).max(raw_min.min(pm + dec!(0.0001))),
                None => raw_min,
            };
            if min_sig > max_sig {
                continue;
            }
            boundaries.push((regime_tag.clone(), min_sig, max_sig));
            prev_max = Some(max_sig);
        }
    }
    boundaries
}

/// 在独立样本集 `eval_trades` 上评估给定分桶边界的簇稳健毛/净收益分布：
/// 当 `require_positive_net_lower = true` 时，仅保留样本外 15m 簇稳健净收益 95% 下界 `> 0` 的分桶。
fn evaluate_bins_on_samples(
    boundaries: &[(String, Decimal, Decimal)],
    eval_trades: &[ReplayTradeSample],
    require_positive_net_lower: bool,
) -> Vec<arb_types::SignalCalibrationBin> {
    if boundaries.is_empty() || eval_trades.is_empty() {
        return Vec::new();
    }
    let total_n = eval_trades.len() as f64;
    let min_n = arb_types::MIN_CALIBRATION_BIN_SAMPLES as usize;
    let min_c = arb_types::MIN_CALIBRATION_BIN_CLUSTERS;
    let mut bins = Vec::new();

    for (regime_tag, min_sig, max_sig) in boundaries {
        let mut by_cluster_gross: std::collections::BTreeMap<i64, Vec<f64>> =
            std::collections::BTreeMap::new();
        let mut by_cluster_net: std::collections::BTreeMap<i64, Vec<f64>> =
            std::collections::BTreeMap::new();
        let mut matched_n = 0usize;
        let mut wins = 0usize;
        for t in eval_trades {
            if t.regime_tag.trim() != regime_tag || t.notional_usd <= Decimal::ZERO {
                continue;
            }
            let sig = t.signal_abs_bps.abs().round_dp(4);
            if sig < *min_sig || sig > *max_sig {
                continue;
            }
            matched_n += 1;
            let denom = t.notional_usd.max(dec!(1));
            let g_bps = ((t.gross_pnl_usd / denom) * dec!(10000))
                .to_f64()
                .unwrap_or(0.0);
            let n_bps = ((t.net_pnl_usd / denom) * dec!(10000))
                .to_f64()
                .unwrap_or(0.0);
            let bucket = t.exit_ts_ms.div_euclid(900_000);
            by_cluster_gross.entry(bucket).or_default().push(g_bps);
            by_cluster_net.entry(bucket).or_default().push(n_bps);
            if t.net_pnl_usd > Decimal::ZERO {
                wins += 1;
            }
        }
        if matched_n < min_n {
            continue;
        }
        let clusters = by_cluster_gross.len() as u32;
        if clusters < min_c {
            continue;
        }
        let cluster_mean_and_se = |map: &std::collections::BTreeMap<i64, Vec<f64>>| -> (f64, f64) {
            let means: Vec<f64> = map
                .values()
                .map(|v| v.iter().sum::<f64>() / v.len() as f64)
                .collect();
            let mean = means.iter().sum::<f64>() / means.len() as f64;
            if means.len() <= 1 {
                return (mean, 0.0);
            }
            let var = means.iter().map(|x| (x - mean).powi(2)).sum::<f64>()
                / (means.len() - 1) as f64;
            (mean, (var / means.len() as f64).sqrt())
        };
        let (mean_gross, se_gross) = cluster_mean_and_se(&by_cluster_gross);
        let (mean_net, se_net) = cluster_mean_and_se(&by_cluster_net);
        let lower_gross = mean_gross - 1.96 * se_gross;
        let lower_net = mean_net - 1.96 * se_net;
        if require_positive_net_lower && lower_net <= 0.0 {
            continue;
        }
        let p_win = wins as f64 / matched_n as f64;
        let coverage = matched_n as f64 / total_n;
        bins.push(arb_types::SignalCalibrationBin {
            regime_tag: regime_tag.clone(),
            min_signal_abs_bps: *min_sig,
            max_signal_abs_bps: *max_sig,
            oos_coverage_ratio: Decimal::from_f64(coverage)
                .unwrap_or(Decimal::ZERO)
                .round_dp(4),
            sample_n: matched_n as u32,
            independent_clusters: clusters,
            oos_mean_gross_bps: Decimal::from_f64(mean_gross)
                .unwrap_or(Decimal::ZERO)
                .round_dp(4),
            oos_lower_gross_bps: Decimal::from_f64(lower_gross)
                .unwrap_or(Decimal::ZERO)
                .round_dp(4),
            oos_p_win: Decimal::from_f64(p_win)
                .unwrap_or(Decimal::ZERO)
                .round_dp(4),
        });
    }
    bins
}

/// 按 `(regime_tag, signal_abs_bps)` 在给定样本集上拟合互不重叠的多桶条件校准表（供单折训练先验与单测使用）。
pub fn build_conditional_calibration_bins(
    trades: &[ReplayTradeSample],
) -> Vec<arb_types::SignalCalibrationBin> {
    let boundaries = fit_contiguous_bin_boundaries(trades);
    evaluate_bins_on_samples(&boundaries, trades, false)
}

/// 严格因果 T0 同源准入门禁（与实盘 `CalibratedEdgeProducer` + `entry_admission` 完全一致）：
/// 仅依赖历史训练样本派生的白名单、名义区间与先验条件分桶，按入场预估成本核验 `mean_net > 0 && lower_net > 0`。
struct CausalPriorGate {
    allowed_symbols: std::collections::BTreeSet<String>,
    allowed_venues: std::collections::BTreeSet<ExchangeId>,
    allowed_regimes: std::collections::BTreeSet<String>,
    min_notional_usd: Decimal,
    max_notional_usd: Decimal,
    bins: Vec<arb_types::SignalCalibrationBin>,
}

impl CausalPriorGate {
    fn from_samples(
        prior_samples: &[ReplayTradeSample],
        bins: Vec<arb_types::SignalCalibrationBin>,
    ) -> Self {
        let mut allowed_symbols = std::collections::BTreeSet::new();
        let mut allowed_venues = std::collections::BTreeSet::new();
        let mut allowed_regimes = std::collections::BTreeSet::new();
        let mut min_notional = Decimal::MAX;
        let mut max_notional = Decimal::ZERO;
        for s in prior_samples {
            if !s.symbol.trim().is_empty() {
                allowed_symbols.insert(s.symbol.trim().to_ascii_uppercase());
            }
            for ls in &s.leg_symbols {
                if !ls.trim().is_empty() {
                    allowed_symbols.insert(ls.trim().to_ascii_uppercase());
                }
            }
            for v in &s.venues {
                allowed_venues.insert(*v);
            }
            if matches!(
                s.regime_tag.as_str(),
                "tight_liquid" | "normal_liquid" | "wide_volatile"
            ) {
                allowed_regimes.insert(s.regime_tag.clone());
            }
            let req_n = if s.requested_notional_usd > Decimal::ZERO {
                s.requested_notional_usd
            } else {
                s.notional_usd
            };
            if req_n > Decimal::ZERO {
                min_notional = min_notional.min(req_n);
                max_notional = max_notional.max(req_n);
            }
        }
        if min_notional == Decimal::MAX {
            min_notional = Decimal::ZERO;
        }
        Self {
            allowed_symbols,
            allowed_venues,
            allowed_regimes,
            min_notional_usd: min_notional.round_dp(2),
            max_notional_usd: max_notional.round_dp(2),
            bins,
        }
    }

    fn admits_sample(&self, s: &ReplayTradeSample) -> bool {
        if self.bins.is_empty()
            || self.allowed_symbols.is_empty()
            || self.allowed_venues.is_empty()
            || self.allowed_regimes.is_empty()
        {
            return false;
        }
        let sym = s.symbol.trim().to_ascii_uppercase();
        if !self.allowed_symbols.contains(&sym)
            || !s.venues.iter().all(|v| self.allowed_venues.contains(v))
            || !self.allowed_regimes.contains(s.regime_tag.trim())
        {
            return false;
        }
        let req_n = if s.requested_notional_usd > Decimal::ZERO {
            s.requested_notional_usd
        } else {
            s.notional_usd
        }
        .round_dp(2);
        if req_n < self.min_notional_usd || req_n > self.max_notional_usd {
            return false;
        }
        let sig = s.signal_abs_bps.abs().round_dp(4);
        let Some(bin) = self.bins.iter().find(|b| {
            b.regime_tag == s.regime_tag.trim()
                && sig >= b.min_signal_abs_bps
                && sig <= b.max_signal_abs_bps
                && b.sample_n >= arb_types::MIN_CALIBRATION_BIN_SAMPLES
                && b.independent_clusters >= arb_types::MIN_CALIBRATION_BIN_CLUSTERS
        }) else {
            return false;
        };
        let mean_net = bin.oos_mean_gross_bps - s.entry_estimated_cost_bps;
        let lower_net = bin.oos_lower_gross_bps - s.entry_estimated_cost_bps;
        mean_net > Decimal::ZERO && lower_net > Decimal::ZERO
    }
}

/// 模块级便捷函数：基于当前实时新鲜盘口、完整 L2 VWAP 深度与单周期资金费重算机会剩余净边际（bps）。
pub fn measure_opportunity_current_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    BacktestAndDecayLab::measure_opportunity_current_net_bps(store, opp)
}

/// 模块级显式时钟入口：在给定 `now_ms` 下校验盘口新鲜度、L2 深度与单周期资金费净边际（bps）。
pub fn measure_opportunity_current_net_bps_at(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
    now_ms: i64,
) -> Option<Decimal> {
    BacktestAndDecayLab::measure_opportunity_current_net_bps_at(store, opp, now_ms)
}

/// 真实历史行情回测与线上信号存活衰减实验室。
#[derive(Clone, Default)]
pub struct BacktestAndDecayLab {
    decay_samples: Arc<RwLock<VecDeque<AlphaDecaySample>>>,
    last_backtest: Arc<RwLock<Option<BacktestReport>>>,
    ml_trainer: Arc<RwLock<Option<QuantAutoTrainer>>>,
    spec_provider: Arc<RwLock<Option<Arc<dyn MarketSpecProvider>>>>,
    cost_table: Arc<RwLock<Option<arb_types::EmpiricalCostTable>>>,
}

impl BacktestAndDecayLab {
    /// 创建空状态回测与信号衰减实验室。
    pub fn new() -> Self {
        Self::default()
    }

    /// 绑定 T2 经验成本表（绑定后回测优先采用分桶经验 P90 全成本而非统一常数费率）。
    pub fn bind_cost_table(&self, table: arb_types::EmpiricalCostTable) {
        *self.cost_table.write() = Some(table);
    }

    /// 绑定已训练或已热加载 GBDT 模型的自动训练器，供 `QuantMlGbdt` 回测推理使用。
    pub fn bind_ml_trainer(&self, trainer: QuantAutoTrainer) {
        *self.ml_trainer.write() = Some(trainer);
    }

    /// 绑定零 I/O 交易所精度规格提供器，使回测与实盘共享完全一致的 `price_tick / qty_step` 前置量化约束。
    pub fn bind_spec_provider(&self, provider: Arc<dyn MarketSpecProvider>) {
        *self.spec_provider.write() = Some(provider);
    }

    /// 判断指定机会 ID 是否已存在采样完成的信号衰减记录。
    pub fn has_decay_sample(&self, opportunity_id: Uuid) -> bool {
        self.decay_samples
            .read()
            .iter()
            .any(|s| s.opportunity_id == opportunity_id)
    }

    /// 写入或覆盖单条信号衰减样本。
    pub fn upsert_decay_sample(&self, sample: AlphaDecaySample) {
        let mut guard = self.decay_samples.write();
        if let Some(existing) = guard
            .iter_mut()
            .find(|s| s.opportunity_id == sample.opportunity_id)
        {
            *existing = sample;
            return;
        }
        if guard.len() >= MAX_DECAY_SAMPLES {
            guard.pop_back();
        }
        guard.push_front(sample);
    }

    /// 批量接收执行节点在信号诞生时刻原位测量的 `50ms / 150ms` 零跳衰减样本。
    pub fn ingest_remote_decay_samples(&self, samples: Vec<AlphaDecaySample>) {
        for sample in samples {
            self.upsert_decay_sample(sample);
        }
    }

    /// 在后台对新捕获机会调度真实的 `t+50ms` 与 `t+150ms` 盘口存活率复测。
    pub fn spawn_post_signal_decay_probe(&self, opp: ArbitrageOpportunity, store: MarketStore) {
        let is_quant = matches!(
            opp.resolved_algorithm(),
            AlgorithmId::QuantXsMomentum
                | AlgorithmId::QuantObiReversal
                | AlgorithmId::QuantVolBreakout
                | AlgorithmId::QuantMlGbdt
                | AlgorithmId::QuantHlCascade
                | AlgorithmId::QuantFundingSnapback
                | AlgorithmId::QuantOfiLeadLag
        );
        let valid_legs = !opp.legs.is_empty() && (opp.legs.len() >= 2 || is_quant);
        if !valid_legs || self.has_decay_sample(opp.id) {
            return;
        }
        let lab = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(DECAY_PROBE_FIRST_MS)).await;
            if lab.has_decay_sample(opp.id) {
                return;
            }
            let Some(edge_50) = Self::measure_opportunity_current_net_bps(&store, &opp) else {
                return;
            };
            tokio::time::sleep(std::time::Duration::from_millis(
                DECAY_PROBE_SECOND_DELTA_MS,
            ))
            .await;
            if lab.has_decay_sample(opp.id) {
                return;
            }
            let edge_150 =
                Self::measure_opportunity_current_net_bps(&store, &opp).unwrap_or(edge_50);
            let primary_symbol = opp
                .legs
                .first()
                .map(|l| l.symbol.clone())
                .unwrap_or_default();
            let sample = AlphaDecaySample {
                opportunity_id: opp.id,
                symbol: primary_symbol,
                route_key: opp.route_key.clone(),
                initial_factor_score_bps: opp.effective_ranking_bps(),
                edge_after_50ms_bps: edge_50.round_dp(2),
                edge_after_150ms_bps: edge_150.round_dp(2),
                survived_50ms: edge_50 > Decimal::ZERO,
                timestamp_ms: Utc::now().timestamp_millis(),
            };
            if !lab.has_decay_sample(opp.id) {
                lab.upsert_decay_sample(sample);
            }
        });
    }

    /// 基于当前实时新鲜盘口、完整 L2 VWAP 深度及单周期资金费结算规则重算机会剩余净边际（bps）。
    pub fn measure_opportunity_current_net_bps(
        store: &MarketStore,
        opp: &ArbitrageOpportunity,
    ) -> Option<Decimal> {
        let now_ms = Self::resolve_edge_eval_now_ms(store, opp);
        Self::measure_opportunity_current_net_bps_at(store, opp, now_ms)
    }

    /// 在显式基准时间戳 `now_ms` 下校验每条腿盘口新鲜度、汇率有效性、全量 `leg.quantity` L2 VWAP 深度及单结算周期净资金费边际。
    pub fn measure_opportunity_current_net_bps_at(
        store: &MarketStore,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
    ) -> Option<Decimal> {
        match opp.resolved_algorithm() {
            AlgorithmId::QuantXsMomentum
            | AlgorithmId::QuantObiReversal
            | AlgorithmId::QuantVolBreakout
            | AlgorithmId::QuantMlGbdt
            | AlgorithmId::QuantHlCascade
            | AlgorithmId::QuantFundingSnapback
            | AlgorithmId::QuantOfiLeadLag
            | AlgorithmId::QuantPairMeanReversion
            | AlgorithmId::QuantMtfTrendTrailing
            | AlgorithmId::QuantOiFundingSqueeze => {
                Self::measure_quant_entry_survival_net_bps(store, opp, now_ms)
            }
            AlgorithmId::QuantAdaptiveGrid
            | AlgorithmId::QuantBollingerLimitFade
            | AlgorithmId::QuantAsMarketMaker
            | AlgorithmId::QuantCvdAbsorptionDivergence => {
                Self::measure_passive_maker_quant_survival_net_bps(store, opp, now_ms)
            }
            AlgorithmId::CrossPerpFundingArb => {
                Self::measure_cross_funding_net_bps(store, opp, now_ms)
            }
            AlgorithmId::DerivativesFundingLifecycle => {
                Self::measure_single_funding_net_bps(store, opp, now_ms)
            }
            AlgorithmId::SpatialMakerTaker => {
                Self::measure_maker_taker_net_bps(store, opp, now_ms)
            }
            AlgorithmId::PerpBasisMeanReversion | AlgorithmId::LeadLagMakerBasisMr => {
                Self::measure_basis_mr_net_bps(store, opp, now_ms)
            }
            AlgorithmId::AutoGraphTriangular | AlgorithmId::StablecoinBridgeFx => {
                if opp.legs.len() == 2 {
                    Self::measure_dual_taker_net_bps(store, opp, now_ms)
                } else {
                    Self::measure_three_leg_cycle_net_bps(store, opp, now_ms)
                }
            }
            AlgorithmId::SpatialTakerTaker
            | AlgorithmId::PerpSpatialTaker
            | AlgorithmId::VipVolumeRebalanceAssist
            | AlgorithmId::DislocationWickSniper => {
                Self::measure_dual_taker_net_bps(store, opp, now_ms)
            }
        }
    }

    /// 解析发单前边际重算时钟：实盘行情或近 24h 时间戳强制对齐真实系统时间，历史离线纪元夹具对齐事件时间上界。
    fn resolve_edge_eval_now_ms(store: &MarketStore, opp: &ArbitrageOpportunity) -> i64 {
        let wall_now = Utc::now().timestamp_millis();
        let any_live_ws = opp.legs.iter().any(|leg| {
            store
                .get_book(leg.exchange, &leg.symbol, leg.instrument)
                .is_some_and(|b| b.source == FeedSource::LiveWs)
        });
        if any_live_ws || (wall_now - opp.detected_at_ms).abs() <= 86_400_000 {
            return wall_now.max(opp.detected_at_ms);
        }
        let latest_book_ts = opp
            .legs
            .iter()
            .filter_map(|leg| {
                store
                    .get_book(leg.exchange, &leg.symbol, leg.instrument)
                    .map(|b| b.timestamp_ms)
            })
            .max()
            .unwrap_or(opp.detected_at_ms);
        opp.detected_at_ms.max(latest_book_ts)
    }

    /// 获取经过新鲜度门禁与 Fail-Closed 汇率校验的单腿盘口快照及 `Quote -> USDT` 汇率。
    fn fresh_leg_book_and_fx(
        store: &MarketStore,
        leg: &PlannedLeg,
        now_ms: i64,
        is_funding_scan: bool,
    ) -> Option<(Arc<OrderBookSnapshot>, Decimal)> {
        if leg.quantity <= Decimal::ZERO {
            return None;
        }
        let book = store.get_fresh_strategy_book(
            leg.exchange,
            &leg.symbol,
            leg.instrument,
            now_ms,
            is_funding_scan,
        )?;
        let fx = store.try_venue_quote_to_usdt_rate_at(
            leg.exchange,
            &leg.symbol,
            leg.instrument,
            now_ms,
        )?;
        if fx <= Decimal::ZERO {
            return None;
        }
        Some((book, fx))
    }

    /// 穿透全量 `leg.quantity` L2 深度计算吃单腿 VWAP 折合 `USDT` 单价；若盘口过期、汇率缺失或 L2 厚度不足则返回 `None`。
    fn fresh_taker_vwap_usdt(
        store: &MarketStore,
        leg: &PlannedLeg,
        now_ms: i64,
        is_funding_scan: bool,
    ) -> Option<Decimal> {
        let (book, fx) = Self::fresh_leg_book_and_fx(store, leg, now_ms, is_funding_scan)?;
        let avg_native = match leg.side {
            Side::Buy => book.vwap_buy_base(leg.quantity)?.avg_price,
            Side::Sell => book.vwap_sell_base(leg.quantity)?.avg_price,
        };
        if avg_native <= Decimal::ZERO {
            return None;
        }
        Some(avg_native * fx)
    }

    fn measure_quant_entry_survival_net_bps(
        store: &MarketStore,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
    ) -> Option<Decimal> {
        if opp.legs.is_empty() {
            return None;
        }
        let mut sum_drift = Decimal::ZERO;
        for leg in &opp.legs {
            if leg.expected_price <= Decimal::ZERO {
                return None;
            }
            let (book, _fx) = Self::fresh_leg_book_and_fx(store, leg, now_ms, false)?;
            let drift_bps = match leg.side {
                Side::Buy => {
                    let cur_ask = book.vwap_buy_base(leg.quantity)?.avg_price;
                    ((leg.expected_price - cur_ask) / leg.expected_price) * BPS_SCALE
                }
                Side::Sell => {
                    let cur_bid = book.vwap_sell_base(leg.quantity)?.avg_price;
                    ((cur_bid - leg.expected_price) / leg.expected_price) * BPS_SCALE
                }
            };
            sum_drift += drift_bps;
        }
        Some(opp.effective_ranking_bps() + (sum_drift / Decimal::from(opp.legs.len() as u64)))
    }

    /// 评估单腿 `Post-Only` 被动挂单在当前盘口是否仍满足不穿价挂单条件并扣除同侧最优报价漂移损耗。
    fn measure_passive_maker_quant_survival_net_bps(
        store: &MarketStore,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
    ) -> Option<Decimal> {
        let leg = opp.legs.first()?;
        if leg.expected_price <= Decimal::ZERO {
            return None;
        }
        let (book, _fx) = Self::fresh_leg_book_and_fx(store, leg, now_ms, false)?;
        let (best_bid, best_ask) = (book.best_bid()?.price, book.best_ask()?.price);
        let drift_bps = match leg.side {
            Side::Buy => {
                if best_ask <= leg.expected_price {
                    return Some(EXPIRED_MAKER_SIGNAL_PENALTY_BPS);
                }
                -((best_bid - leg.expected_price).max(Decimal::ZERO) / leg.expected_price)
                    * BPS_SCALE
            }
            Side::Sell => {
                if best_bid >= leg.expected_price {
                    return Some(EXPIRED_MAKER_SIGNAL_PENALTY_BPS);
                }
                -((leg.expected_price - best_ask).max(Decimal::ZERO) / leg.expected_price)
                    * BPS_SCALE
            }
        };
        Some(opp.effective_ranking_bps() + drift_bps)
    }

    /// 基于单个基准结算周期（`min(long_hrs, short_hrs)`）评估跨所双永续净资金费差（扣除摊销双边四腿成本与额外恶化的贴水，严禁乘 48h 或把正价差当即时利润）。
    fn measure_cross_funding_net_bps(
        store: &MarketStore,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
    ) -> Option<Decimal> {
        let long_leg = opp.legs.iter().find(|l| l.side == Side::Buy)?;
        let short_leg = opp.legs.iter().find(|l| l.side == Side::Sell)?;
        let long_tick = store.get_funding(long_leg.exchange, &long_leg.symbol)?;
        let short_tick = store.get_funding(short_leg.exchange, &short_leg.symbol)?;
        if now_ms.saturating_sub(long_tick.timestamp_ms) > MAX_FUNDING_TICK_AGE_MS
            || now_ms.saturating_sub(short_tick.timestamp_ms) > MAX_FUNDING_TICK_AGE_MS
        {
            return None;
        }
        let (_, long_fx) = Self::fresh_leg_book_and_fx(store, long_leg, now_ms, true)?;
        let (_, short_fx) = Self::fresh_leg_book_and_fx(store, short_leg, now_ms, true)?;
        let long_ask = Self::fresh_taker_vwap_usdt(store, long_leg, now_ms, true)?;
        let short_bid = Self::fresh_taker_vwap_usdt(store, short_leg, now_ms, true)?;
        if long_ask <= Decimal::ZERO {
            return None;
        }

        let long_hrs = store
            .funding_interval_hours(long_leg.exchange, &long_leg.symbol)
            .max(1);
        let short_hrs = store
            .funding_interval_hours(short_leg.exchange, &short_leg.symbol)
            .max(1);
        let ref_hrs = long_hrs.min(short_hrs).max(1);
        let net_interval_funding_bps = Self::compute_cross_interval_funding_bps(
            store,
            long_leg,
            short_leg,
            &long_tick,
            &short_tick,
            long_hrs,
            short_hrs,
            ref_hrs,
            now_ms,
        );
        let eff_cycles = match ref_hrs {
            1 => dec!(18),
            2 => dec!(12),
            h => (dec!(36) / Decimal::from(h)).max(Decimal::ONE),
        };
        let amortized_fee_bps = opp.estimated_cost_bps / eff_cycles;
        let extra_adverse_spread_bps = Self::extra_adverse_spread_bps(
            long_leg.expected_price * long_fx,
            short_leg.expected_price * short_fx,
            long_ask,
            short_bid,
        );
        Some(net_interval_funding_bps - amortized_fee_bps - extra_adverse_spread_bps)
    }

    #[allow(clippy::too_many_arguments)]
    fn compute_cross_interval_funding_bps(
        store: &MarketStore,
        long_leg: &PlannedLeg,
        short_leg: &PlannedLeg,
        long_tick: &FundingRateTick,
        short_tick: &FundingRateTick,
        long_hrs: u32,
        short_hrs: u32,
        ref_hrs: u32,
        now_ms: i64,
    ) -> Decimal {
        let short_raw = short_tick.funding_rate_bps();
        let short_rate = store
            .smoothed_funding_rate(short_leg.exchange, &short_leg.symbol)
            .map_or(short_raw, |ema| short_raw.min(ema * BPS_SCALE));
        let long_raw = long_tick.funding_rate_bps();
        let long_rate = store
            .smoothed_funding_rate(long_leg.exchange, &long_leg.symbol)
            .map_or(long_raw, |ema| long_raw.max(ema * BPS_SCALE));

        let short_in_window = {
            let dt = short_tick.next_funding_time_ms - now_ms;
            dt > 0 && dt <= FUNDING_SETTLEMENT_WINDOW_MS
        };
        let long_in_window = {
            let dt = long_tick.next_funding_time_ms - now_ms;
            dt > 0 && dt <= FUNDING_SETTLEMENT_WINDOW_MS
        };
        let short_contrib = if short_rate > Decimal::ZERO && !short_in_window && short_hrs > ref_hrs {
            Decimal::ZERO
        } else {
            short_rate * (Decimal::from(ref_hrs) / Decimal::from(short_hrs))
        };
        let long_cost = if long_rate < Decimal::ZERO && !long_in_window && long_hrs > ref_hrs {
            Decimal::ZERO
        } else {
            long_rate * (Decimal::from(ref_hrs) / Decimal::from(long_hrs))
        };
        short_contrib - long_cost
    }

    /// 基于单个真实结算周期评估同所期现吃息净边际（扣除单周期摊销往返摩擦与新增贴水损耗，严禁乘 24/48h 或将正升水计作即时盈利）。
    fn measure_single_funding_net_bps(
        store: &MarketStore,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
    ) -> Option<Decimal> {
        let buy_leg = opp.legs.iter().find(|l| l.side == Side::Buy)?;
        let sell_leg = opp.legs.iter().find(|l| l.side == Side::Sell)?;
        let tick = store.get_funding(sell_leg.exchange, &sell_leg.symbol)?;
        if now_ms.saturating_sub(tick.timestamp_ms) > MAX_FUNDING_TICK_AGE_MS {
            return None;
        }
        let (_, buy_fx) = Self::fresh_leg_book_and_fx(store, buy_leg, now_ms, true)?;
        let (_, sell_fx) = Self::fresh_leg_book_and_fx(store, sell_leg, now_ms, true)?;
        let buy_ask = Self::fresh_taker_vwap_usdt(store, buy_leg, now_ms, true)?;
        let sell_bid = Self::fresh_taker_vwap_usdt(store, sell_leg, now_ms, true)?;
        if buy_ask <= Decimal::ZERO {
            return None;
        }

        let interval_hrs = store
            .funding_interval_hours(sell_leg.exchange, &sell_leg.symbol)
            .max(1);
        let raw_bps = tick.funding_rate_bps();
        let one_interval_funding_bps = store
            .smoothed_funding_rate(sell_leg.exchange, &sell_leg.symbol)
            .map_or(raw_bps, |ema| raw_bps.min(ema * BPS_SCALE));
        let eff_cycles_24h = match interval_hrs {
            1 => dec!(12),
            2 => dec!(8),
            h => (dec!(24) / Decimal::from(h)).max(Decimal::ONE),
        };
        let amortized_fee_bps = opp.estimated_cost_bps / eff_cycles_24h;
        let extra_adverse_basis_bps = Self::extra_adverse_spread_bps(
            buy_leg.expected_price * buy_fx,
            sell_leg.expected_price * sell_fx,
            buy_ask,
            sell_bid,
        );
        Some(one_interval_funding_bps - amortized_fee_bps - extra_adverse_basis_bps)
    }

    /// 计算相较信号生成时刻新增的逆向贴水恶化量（正基差/正升水严格返回 `0`，绝不计入即时收益）。
    fn extra_adverse_spread_bps(
        init_buy_usdt: Decimal,
        init_sell_usdt: Decimal,
        cur_buy_usdt: Decimal,
        cur_sell_usdt: Decimal,
    ) -> Decimal {
        if cur_buy_usdt <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let cur_basis_bps = ((cur_sell_usdt - cur_buy_usdt) / cur_buy_usdt) * BPS_SCALE;
        let cur_adverse_bps = (-cur_basis_bps).max(Decimal::ZERO);
        let init_adverse_bps = if init_buy_usdt > Decimal::ZERO {
            let init_basis = ((init_sell_usdt - init_buy_usdt) / init_buy_usdt) * BPS_SCALE;
            (-init_basis).max(Decimal::ZERO)
        } else {
            Decimal::ZERO
        };
        (cur_adverse_bps - init_adverse_bps).max(Decimal::ZERO)
    }

    /// 严格按 `legs[0] == Maker`、`legs[1] == Anchor` 评估存活净边际：主盘 L2 VWAP 必须严格跨越从盘买卖价差外侧（禁止在宽点差内盲挂）。
    fn measure_maker_taker_net_bps(
        store: &MarketStore,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
    ) -> Option<Decimal> {
        let maker_leg = opp.legs.first()?;
        let anchor_leg = opp.legs.get(1)?;
        let (maker_book, maker_fx) = Self::fresh_leg_book_and_fx(store, maker_leg, now_ms, false)?;
        let (anchor_book, anchor_fx) =
            Self::fresh_leg_book_and_fx(store, anchor_leg, now_ms, false)?;
        let maker_bid = maker_book.best_bid()?.price * maker_fx;
        let maker_ask = maker_book.best_ask()?.price * maker_fx;
        let maker_spread = maker_book.spread_bps()?;
        if maker_bid <= Decimal::ZERO || maker_ask <= Decimal::ZERO {
            return None;
        }
        if maker_spread < Decimal::ZERO || maker_spread > MAX_MAKER_BOOK_SPREAD_BPS {
            return Some(EXPIRED_MAKER_SIGNAL_PENALTY_BPS);
        }

        match maker_leg.side {
            Side::Buy => {
                let anchor_sell_vwap =
                    anchor_book.vwap_sell_base(anchor_leg.quantity)?.avg_price * anchor_fx;
                if anchor_sell_vwap <= maker_ask {
                    return Some(EXPIRED_MAKER_SIGNAL_PENALTY_BPS);
                }
                let gross_bps = ((anchor_sell_vwap - maker_bid) / maker_bid) * BPS_SCALE;
                Some(gross_bps - opp.estimated_cost_bps)
            }
            Side::Sell => {
                let anchor_buy_vwap =
                    anchor_book.vwap_buy_base(anchor_leg.quantity)?.avg_price * anchor_fx;
                if anchor_buy_vwap <= Decimal::ZERO || anchor_buy_vwap >= maker_bid {
                    return Some(EXPIRED_MAKER_SIGNAL_PENALTY_BPS);
                }
                let gross_bps = ((maker_ask - anchor_buy_vwap) / anchor_buy_vwap) * BPS_SCALE;
                Some(gross_bps - opp.estimated_cost_bps)
            }
        }
    }

    fn measure_basis_mr_net_bps(
        store: &MarketStore,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
    ) -> Option<Decimal> {
        let buy_leg = opp.legs.iter().find(|l| l.side == Side::Buy)?;
        let sell_leg = opp.legs.iter().find(|l| l.side == Side::Sell)?;
        let (buy_book, buy_fx) = Self::fresh_leg_book_and_fx(store, buy_leg, now_ms, false)?;
        let (sell_book, sell_fx) = Self::fresh_leg_book_and_fx(store, sell_leg, now_ms, false)?;
        let init_buy_px = buy_leg.expected_price * buy_fx;
        let init_sell_px = sell_leg.expected_price * sell_fx;
        if init_buy_px <= Decimal::ZERO {
            return None;
        }
        let init_exec_spread_bps = ((init_sell_px - init_buy_px) / init_buy_px) * BPS_SCALE;
        let baseline_mean_bps = init_exec_spread_bps - opp.raw_spread_bps;

        let is_maker_buy = opp.resolved_algorithm() == AlgorithmId::LeadLagMakerBasisMr
            && opp.legs[0].side == Side::Buy;
        let is_maker_sell = opp.resolved_algorithm() == AlgorithmId::LeadLagMakerBasisMr
            && opp.legs[0].side == Side::Sell;

        let cur_buy_px = if is_maker_buy {
            buy_book.best_bid()?.price * buy_fx
        } else {
            buy_book.vwap_buy_base(buy_leg.quantity)?.avg_price * buy_fx
        };
        let cur_sell_px = if is_maker_sell {
            sell_book.best_ask()?.price * sell_fx
        } else {
            sell_book.vwap_sell_base(sell_leg.quantity)?.avg_price * sell_fx
        };
        if cur_buy_px <= Decimal::ZERO {
            return None;
        }
        // LeadLagMakerBasisMr 衰减复核同步严守跨点差外侧与历史均值校准非穿透边界
        if is_maker_buy {
            let maker_outer_ask = buy_book.best_ask()?.price * buy_fx;
            let basis_mult = Decimal::ONE + (baseline_mean_bps / BPS_SCALE);
            if basis_mult <= Decimal::ZERO
                || cur_sell_px <= maker_outer_ask
                || (cur_sell_px / basis_mult) <= maker_outer_ask
            {
                return Some(EXPIRED_MAKER_SIGNAL_PENALTY_BPS);
            }
        } else if is_maker_sell {
            let maker_outer_bid = sell_book.best_bid()?.price * sell_fx;
            let basis_mult = Decimal::ONE + (baseline_mean_bps / BPS_SCALE);
            if basis_mult <= Decimal::ZERO
                || cur_buy_px >= maker_outer_bid
                || (cur_buy_px * basis_mult) >= maker_outer_bid
            {
                return Some(EXPIRED_MAKER_SIGNAL_PENALTY_BPS);
            }
        }
        let cur_spread_bps = ((cur_sell_px - cur_buy_px) / cur_buy_px) * BPS_SCALE;
        Some((cur_spread_bps - baseline_mean_bps) - opp.estimated_cost_bps)
    }

    fn measure_three_leg_cycle_net_bps(
        store: &MarketStore,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
    ) -> Option<Decimal> {
        if opp.legs.len() != 3 {
            return None;
        }
        let mut gross_mult = Decimal::ONE;
        for leg in &opp.legs {
            if leg.quantity <= Decimal::ZERO {
                return None;
            }
            if leg.symbol.ends_with("/USDC") {
                store.try_usdc_to_usdt_rate_at(now_ms)?;
            }
            let book = store.get_fresh_strategy_book(
                leg.exchange,
                &leg.symbol,
                leg.instrument,
                now_ms,
                false,
            )?;
            match leg.side {
                Side::Buy => {
                    let ask_vwap = book.vwap_buy_base(leg.quantity)?.avg_price;
                    if ask_vwap <= Decimal::ZERO {
                        return None;
                    }
                    gross_mult /= ask_vwap;
                }
                Side::Sell => {
                    let bid_vwap = book.vwap_sell_base(leg.quantity)?.avg_price;
                    if bid_vwap <= Decimal::ZERO {
                        return None;
                    }
                    gross_mult *= bid_vwap;
                }
            }
        }
        Some((gross_mult - Decimal::ONE) * BPS_SCALE - opp.estimated_cost_bps)
    }

    fn measure_dual_taker_net_bps(
        store: &MarketStore,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
    ) -> Option<Decimal> {
        let buy_leg = opp.legs.iter().find(|l| l.side == Side::Buy)?;
        let sell_leg = opp.legs.iter().find(|l| l.side == Side::Sell)?;
        let b_ask = Self::fresh_taker_vwap_usdt(store, buy_leg, now_ms, false)?;
        let s_bid = Self::fresh_taker_vwap_usdt(store, sell_leg, now_ms, false)?;
        if b_ask <= Decimal::ZERO {
            return None;
        }
        Some(((s_bid - b_ask) / b_ask) * BPS_SCALE - opp.estimated_cost_bps)
    }

    /// 返回线上 `50ms` 信号存活率聚合摘要。
    pub fn decay_summary(&self) -> AlphaDecaySummary {
        let guard = self.decay_samples.read();
        let n = guard.len();
        if n == 0 {
            return AlphaDecaySummary {
                total_samples: 0,
                survival_rate_50ms_pct: Decimal::ZERO,
                avg_initial_edge_bps: Decimal::ZERO,
                avg_decay_50ms_bps: Decimal::ZERO,
                recent_samples: Vec::new(),
            };
        }
        let survived = guard.iter().filter(|s| s.survived_50ms).count();
        let sum_init: Decimal = guard.iter().map(|s| s.initial_factor_score_bps).sum();
        let sum_decay: Decimal = guard
            .iter()
            .map(|s| (s.initial_factor_score_bps - s.edge_after_50ms_bps).max(Decimal::ZERO))
            .sum();
        let n_dec = Decimal::from(n as u64);

        AlphaDecaySummary {
            total_samples: n,
            survival_rate_50ms_pct: ((Decimal::from(survived as u64) / n_dec) * dec!(100))
                .round_dp(1),
            avg_initial_edge_bps: (sum_init / n_dec).round_dp(2),
            avg_decay_50ms_bps: (sum_decay / n_dec).round_dp(2),
            recent_samples: guard.iter().take(RECENT_SUMMARY_SAMPLES).cloned().collect(),
        }
    }

    /// 执行真实历史盘口回放回测：仅从 `ARB_FEATURE_STORE_DIR` 读取真实 Parquet 样本湖；若无历史文件则诚实返回 `0` 交易回测报告（严禁正弦波伪造信号）。
    pub fn run_event_driven_backtest(&self, req: BacktestRequest) -> BacktestReport {
        let pq_dir = env::var("ARB_FEATURE_STORE_DIR")
            .unwrap_or_else(|_| "./data/feature_store".to_string());
        self.run_parquet_replay_backtest(req, Path::new(&pq_dir))
    }

    /// 从指定官方 Apache Parquet 特征湖目录加载真实历史快照并驱动隔离 `MarketStore` + `StrategyPluginRegistry` 回测；无历史快照时返回空报告。
    pub fn run_parquet_replay_backtest(
        &self,
        req: BacktestRequest,
        parquet_dir: &Path,
    ) -> BacktestReport {
        let algo = AlgorithmId::from_archetype_key(&req.archetype)
            .unwrap_or(AlgorithmId::SpatialTakerTaker);
        let max_ticks = if req.ticks_count == 0 {
            if algo.is_swing_trailing_signal() {
                60_000
            } else {
                10_000
            }
        } else {
            req.ticks_count.min(250_000)
        };
        let pq_ticks = load_ticks_from_parquet_dir(parquet_dir, &req.symbol, max_ticks, algo);
        if self.ml_trainer.read().is_none() && parquet_dir.is_dir() {
            let disk_trainer = QuantAutoTrainer::from_env(parquet_dir.to_path_buf());
            if disk_trainer.active_model().is_some() {
                *self.ml_trainer.write() = Some(disk_trainer);
            }
        }
        self.run_historical_tick_replay_with_fidelity(
            req,
            &pq_ticks,
            arb_types::DataFidelity::FeatureOnly,
            Decimal::ONE,
        )
    }

    /// 在隔离 `MarketStore`、`AccountPortfolio` 与 `QuantAlphaEngine` 上逐时间帧回放 `HistoricalMarketTick` 序列（默认标注为 `RawL2`）。
    pub fn run_historical_tick_replay(
        &self,
        req: BacktestRequest,
        ticks: &[HistoricalMarketTick],
    ) -> BacktestReport {
        self.run_historical_tick_replay_with_fidelity(
            req,
            ticks,
            arb_types::DataFidelity::RawL2,
            Decimal::ONE,
        )
    }

    /// 显式指定数据保真度（`DataFidelity`）与成本倍率（`1×/2×/3×`）的事件驱动历史回放入口：
    /// 若已绑定 T2 `EmpiricalCostTable`，优先用该表覆盖统一常数 `fee_bps_per_leg`；
    /// 任何 `FeatureOnly` 或 `Synthetic` 数据源回放的 `is_promotable` 恒为 `false`。
    pub fn run_historical_tick_replay_with_fidelity(
        &self,
        req: BacktestRequest,
        ticks: &[HistoricalMarketTick],
        data_fidelity: arb_types::DataFidelity,
        cost_multiplier: Decimal,
    ) -> BacktestReport {
        self.run_historical_tick_replay_with_entry_gate(
            req,
            ticks,
            data_fidelity,
            cost_multiplier,
            i64::MIN,
        )
    }

    /// 带只读因果特征预热门禁的历史回放入口：`timestamp_ms < entry_min_ts_ms` 的帧仅推进行情与滚动特征窗口，绝不开仓。
    fn run_historical_tick_replay_with_entry_gate(
        &self,
        mut req: BacktestRequest,
        ticks: &[HistoricalMarketTick],
        data_fidelity: arb_types::DataFidelity,
        cost_multiplier: Decimal,
        entry_min_ts_ms: i64,
    ) -> BacktestReport {
        let eff_mult = if cost_multiplier > Decimal::ZERO {
            cost_multiplier
        } else {
            Decimal::ONE
        };
        let bound_cost_table = self.cost_table.read().clone();
        if bound_cost_table.is_none() {
            // P0-3: 无经验成本表时统一在单点按 cost_multiplier 缩放一次
            req.fee_bps_per_leg = (req.fee_bps_per_leg.max(Decimal::ZERO) * eff_mult).round_dp(4);
        }
        let cost_ctx = ReplayCostContext {
            cost_table: bound_cost_table.as_ref(),
            cost_multiplier: eff_mult,
        };
        if ticks.is_empty() {
            let empty = ReplayDecimalAccumulator::new(req.initial_capital_usd, 0)
                .finalize(req, 0, 0, data_fidelity);
            *self.last_backtest.write() = Some(empty.clone());
            return empty;
        }

        let store = MarketStore::new();
        let registry = StrategyPluginRegistry::with_builtin_25();
        let Some(algo) = AlgorithmId::from_archetype_key(&req.archetype) else {
            let empty = ReplayDecimalAccumulator::new(req.initial_capital_usd, 0)
                .finalize(req, 0, 0, data_fidelity);
            *self.last_backtest.write() = Some(empty.clone());
            return empty;
        };

        let sys_cfg = configure_replay_system_config(&req, ticks);
        let portfolio = build_replay_portfolio(&req, &sys_cfg, algo, ticks);
        let quant_engine = QuantAlphaEngine::new();
        if let Some(trainer) = self.ml_trainer.read().clone() {
            quant_engine.bind_auto_trainer(trainer);
        }
        let spec_provider_arc = self.spec_provider.read().clone();

        let frames = group_ticks_into_time_frames(ticks);
        let mut timeline_books = FrameBookWindow::new(&frames);
        let mut active_symbols: Vec<String> = Vec::new();
        let mut discovered_cycles: Vec<TriangularCycleConfig> =
            sys_cfg.strategies.triangular.cycles.clone();

        let mut acc = ReplayDecimalAccumulator::new(req.initial_capital_usd, frames.len());
        let mut active_positions: Vec<ActiveReplayPosition> = Vec::new();
        let mut cooldown_until_ms = i64::MIN;
        let last_frame_idx = frames.len().saturating_sub(1);

        for (frame_idx, (frame_ts, frame_ticks)) in frames.iter().enumerate() {
            timeline_books.advance_base(frame_idx);
            acc.current_frame_ts_ms = *frame_ts;
            let mut added_new_symbol = false;
            for (sub_i, tick) in frame_ticks.iter().enumerate() {
                let seq = ((frame_idx as u64) << 16) + (sub_i as u64) + 1;
                apply_historical_tick_to_store(&store, tick, seq);
                let include_in_eval = req.symbol.trim().is_empty()
                    || algo.is_pair_stat_arb()
                    || matches!(
                        algo,
                        AlgorithmId::AutoGraphTriangular
                            | AlgorithmId::StablecoinBridgeFx
                            | AlgorithmId::QuantXsMomentum
                    )
                    || tick.symbol.eq_ignore_ascii_case(&req.symbol);
                if include_in_eval && !active_symbols.contains(&tick.symbol) {
                    active_symbols.push(tick.symbol.clone());
                    added_new_symbol = true;
                }
            }
            if added_new_symbol {
                discovered_cycles = discover_cycles_from_symbols(
                    &active_symbols,
                    &["USDT", "USDC", "FDUSD", "BTC", "ETH"],
                );
            }

            // 1. 先按当前帧推进所有在途/持仓中的生命周期头寸（离散整点资金费结算 + ExitPlan 净收益三屏障退出 + 末帧强平），
            // 确保实现盈亏严格记账于真实退场帧而非信号入场帧（P0 #5）。
            let is_last_frame = frame_idx == last_frame_idx;
            advance_active_replay_positions(
                &mut active_positions,
                &timeline_books[frame_idx],
                &store,
                &sys_cfg,
                cost_ctx,
                &portfolio,
                *frame_ts,
                is_last_frame,
                &mut acc,
            );

            // 2. 每帧无条件推进策略滚动特征采样（避免 cooldown_until_ms 吞掉整根 1h 闭合桶）；
            //    预热前缀帧（< entry_min_ts_ms）与冷却帧（< cooldown_until_ms）仅更新特征不触发开仓。
            let ctx = StrategyPluginEvalContext {
                sys_cfg: &sys_cfg,
                symbols: &active_symbols,
                triangular_cycles: &discovered_cycles,
                store: &store,
                portfolio: Some(&portfolio),
                quant_engine: Some(&quant_engine),
                spec_provider: spec_provider_arc.as_deref(),
                instance_params: None,
                instance_order_notional_usd: None,
                now_ms: *frame_ts,
            };
            let opps = registry.evaluate_algorithm(algo, &ctx);
            if *frame_ts >= entry_min_ts_ms && *frame_ts >= cooldown_until_ms {
                let mut frame_dispatched = 0usize;
                let max_frame_dispatches = if algo == AlgorithmId::QuantMtfTrendTrailing {
                    6
                } else {
                    1
                };
                for raw_opp in &opps {
                    if frame_dispatched >= max_frame_dispatches {
                        break;
                    }
                    let has_overlap = active_positions.iter().any(|p| {
                        p.route_key == raw_opp.route_key
                            || (p.lifecycle != PositionLifecycle::None
                                && raw_opp.legs.iter().any(|l| {
                                    l.symbol == p.symbol
                                        || p.legs.iter().any(|pl| pl.leg.symbol == l.symbol)
                                }))
                    });
                    if has_overlap {
                        continue;
                    }
                    let mut scaled_opp = raw_opp.clone();
                    let jittered_target =
                        apply_deterministic_replay_notional_jitter(
                            req.order_notional_usd,
                            *frame_ts,
                            &raw_opp.route_key,
                        );
                    scale_replay_opportunity_notional(&mut scaled_opp, jittered_target);
                    let exec_idx_opt = find_first_causal_exec_frame(
                        &frames,
                        frame_idx,
                        req.network_latency_ms,
                        MAX_CAUSAL_EXEC_FRAME_GAP_MS,
                    );
                    match exec_idx_opt {
                        None => {
                            acc.record_execution_outcome(
                                DelayedExecutionOutcome::AllLegsMissedByLatency,
                            );
                        }
                        Some(exec_frame_idx) => {
                            let max_resting_ms = REPLAY_SINGLE_PASSIVE_RESTING_WINDOW_MS
                                .max(REPLAY_MAKER_RESTING_WINDOW_MS);
                            let lookahead_deadline_ts = frames[exec_frame_idx]
                                .0
                                .saturating_add(MAX_CAUSAL_EXEC_FRAME_GAP_MS)
                                .saturating_add(max_resting_ms);
                            let lookahead_count = frames[exec_frame_idx..]
                                .partition_point(|(ts, _)| *ts <= lookahead_deadline_ts);
                            let lookahead_end_idx =
                                exec_frame_idx + lookahead_count.saturating_sub(1);
                            timeline_books.ensure_through(lookahead_end_idx);
                            dispatch_replay_opportunity_entry(
                                &scaled_opp,
                                algo,
                                *frame_ts,
                                req.network_latency_ms,
                                &store,
                                &sys_cfg,
                                cost_ctx,
                                spec_provider_arc.as_deref(),
                                &portfolio,
                                &frames,
                                &timeline_books,
                                exec_frame_idx,
                                &mut active_positions,
                                &mut acc,
                                &mut cooldown_until_ms,
                            );
                            frame_dispatched += 1;
                        }
                    }
                }
            }

            // 末帧若新开了持仓型头寸，立即按末帧悲观市价强平闭环，确保账本零悬空持仓。
            if is_last_frame && !active_positions.is_empty() {
                advance_active_replay_positions(
                    &mut active_positions,
                    &timeline_books[frame_idx],
                    &store,
                    &sys_cfg,
                    cost_ctx,
                    &portfolio,
                    *frame_ts,
                    true,
                    &mut acc,
                );
            }

            // 3. 逐帧计算未实现 MTM 净盈亏并更新实时净值曲线与最大回撤（P0 #5）。
            let unrealized_mtm_usd = compute_active_positions_mtm_usd(
                &active_positions,
                &timeline_books[frame_idx],
                *frame_ts,
                &sys_cfg,
                cost_ctx,
            );
            acc.observe_mtm_equity(unrealized_mtm_usd, frame_idx, frames.len());
        }

        let first_ts = frames.first().map_or(0, |(ts, _)| *ts);
        let last_ts = frames.last().map_or(0, |(ts, _)| *ts);
        let elapsed_ms = last_ts.saturating_sub(first_ts);
        let report = acc.finalize(req, ticks.len(), elapsed_ms, data_fidelity);
        *self.last_backtest.write() = Some(report.clone());
        report
    }

    /// 按经济逻辑家族（`StrategyFamily`）执行统一 Anchored Rolling Walk-Forward 多重检验评估（T3 / P1 #11）：
    /// 每个家族成员均走多折 Purged/Embargoed 滚动 WFO（绝不退化为单次对半切分），并叠加家族多重检验门禁。
    pub fn evaluate_family_walk_forward(
        &self,
        family: StrategyFamily,
        ticks: &[HistoricalMarketTick],
        base_req: &BacktestRequest,
    ) -> FamilyWalkForwardReport {
        let members: Vec<AlgorithmId> = AlgorithmId::ALL
            .iter()
            .copied()
            .filter(|a| a.family() == family)
            .collect();
        let m = members.len().max(1) as f64;
        // Holm-Bonferroni / Šidák 家族多重检验调整后最低夏普/显著性门槛
        let required_sharpe = (1.25 + 0.35 * m.ln()).min(2.8);
        let mut variants = Vec::with_capacity(members.len());
        let mut promoted = Vec::new();
        let mut decommissioned = Vec::new();

        let mut max_pbo = 0.0f64;
        for algo in members {
            let wfo = self.evaluate_purged_oos_block_validation(
                algo,
                ticks,
                base_req,
                arb_types::DataFidelity::FeatureOnly,
                4,
                900_000,
                0.20,
            );
            let sharpe_f = wfo.oos_sharpe.to_f64().unwrap_or(0.0);
            let dsr_f = wfo.deflated_sharpe_prob.to_f64().unwrap_or(0.0);
            let pbo_f = wfo.fold_rank_instability_ratio.to_f64().unwrap_or(1.0);
            if pbo_f > max_pbo {
                max_pbo = pbo_f;
            }
            let passed = wfo.is_promotable
                && sharpe_f >= required_sharpe
                && dsr_f >= 0.90
                && pbo_f <= 0.45;
            if passed {
                promoted.push(algo);
            } else {
                decommissioned.push(algo);
            }
            variants.push(FamilyVariantOutcome {
                algorithm: algo,
                executed_trades: wfo.oos_total_trades,
                net_pnl_usd: wfo.oos_net_pnl_usd,
                max_drawdown_usd: Decimal::ZERO,
                sharpe_ratio: wfo.oos_sharpe,
                deflated_sharpe_prob: wfo.deflated_sharpe_prob,
                passed_family_gate: passed,
            });
        }
        if max_pbo > 0.45 {
            for v in &mut variants {
                v.passed_family_gate = false;
            }
            decommissioned.append(&mut promoted);
        }

        FamilyWalkForwardReport {
            family,
            required_sharpe: Decimal::from_f64(required_sharpe)
                .unwrap_or(dec!(1.5))
                .round_dp(2),
            pbo_overfitting_prob: Decimal::from_f64(max_pbo)
                .unwrap_or(Decimal::ONE)
                .round_dp(4),
            variants,
            promoted_algorithms: promoted,
            decommissioned_algorithms: decommissioned,
        }
    }

    /// T3 嵌套多折 Purged Expanding OOS 块验证器（P0-2/P0-3/P0-5/P0-6/P1）：
    /// 1. 保留末尾 `holdout_fraction`（默认 `0.20`，且与 `dev_ticks` 间隔 `>= purge_ms`）为绝不参与拟合的 `final_holdout`；
    /// 2. 折 0 训练锚点冻结条件分桶边界（严格早于全部 OOS 折与 `final_holdout`）；每折仅用因果训练成交（`exit_ts_ms <= train_last_ts`）构建 T0 同源 `CausalPriorGate` 过滤后续 OOS 折交易；
    /// 3. 导出 `calibration_bins` 的统计量全部在脱离边界拟合集的 OOS 折上计算并要求样本外 15m 簇净下界 `> 0`，最后在 `final_holdout` 上按 T0 同源门禁逐桶复核并剔除亏损/零成交分桶。
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_purged_oos_block_validation(
        &self,
        algo: AlgorithmId,
        ticks: &[HistoricalMarketTick],
        base_req: &BacktestRequest,
        data_fidelity: arb_types::DataFidelity,
        folds: usize,
        purge_ms: i64,
        holdout_fraction: f64,
    ) -> PurgedOosBlockValidationReport {
        let methodology = "nested_purged_expanding_oos_t0_gated_v2".to_string();
        let mut rejection_reasons = Vec::new();
        if !data_fidelity.is_promotable_for_algorithm(algo) {
            rejection_reasons.push(format!("non_promotable_data_fidelity:{:?}", data_fidelity));
        }
        let target_folds = folds.max(4);
        let holdout_frac = holdout_fraction.clamp(0.10, 0.40);
        let dev_len = ((ticks.len() as f64) * (1.0 - holdout_frac)).floor() as usize;
        if ticks.len() < target_folds * 4 || dev_len < target_folds * 3 {
            rejection_reasons.push("insufficient_samples_for_purged_oos_blocks".to_string());
            return PurgedOosBlockValidationReport {
                algorithm: algo,
                data_fidelity,
                evaluation_methodology: methodology,
                folds: Vec::new(),
                oos_start_ms: 0,
                oos_end_ms: 0,
                oos_total_trades: 0,
                oos_independent_clusters: 0,
                oos_net_pnl_usd: Decimal::ZERO,
                oos_net_2x_pnl_usd: Decimal::ZERO,
                oos_mean_gross_bps: Decimal::ZERO,
                oos_lower_gross_bps: Decimal::ZERO,
                oos_net_1x_bps: Decimal::ZERO,
                oos_lower_ci_net_1x_bps: Decimal::ZERO,
                oos_net_2x_bps: Decimal::ZERO,
                oos_p_win: Decimal::ZERO,
                oos_net_pnl_ex_top5_usd: Decimal::ZERO,
                oos_net_pnl_ex_top1_symbol_usd: Decimal::ZERO,
                oos_sharpe: Decimal::ZERO,
                deflated_sharpe_prob: Decimal::ZERO,
                fold_rank_instability_ratio: Decimal::ONE,
                final_holdout_trades: 0,
                final_holdout_net_pnl_usd: Decimal::ZERO,
                observed_symbols: Vec::new(),
                observed_venues: Vec::new(),
                observed_regimes: Vec::new(),
                observed_min_notional_usd: Decimal::ZERO,
                observed_max_notional_usd: Decimal::ZERO,
                observed_p90_hold_ms: 0,
                calibration_bins: Vec::new(),
                is_promotable: false,
                rejection_reasons,
            };
        }

        let is_sorted = ticks.windows(2).all(|w| w[0].timestamp_ms <= w[1].timestamp_ms);
        let unique_frame_ts: Vec<i64> = if is_sorted {
            let mut ts_vec: Vec<i64> = Vec::new();
            for t in ticks {
                if ts_vec.last().copied() != Some(t.timestamp_ms) {
                    ts_vec.push(t.timestamp_ms);
                }
            }
            ts_vec
        } else {
            Vec::new()
        };
        let use_frame_slicing = is_sorted && unique_frame_ts.len() >= target_folds * 4;
        let dev_frames = if use_frame_slicing {
            ((unique_frame_ts.len() as f64) * (1.0 - holdout_frac)).floor() as usize
        } else {
            0
        };
        let dev_len = if use_frame_slicing {
            let dev_cutoff_ts = unique_frame_ts[dev_frames.saturating_sub(1)];
            ticks.partition_point(|t| t.timestamp_ms <= dev_cutoff_ts)
        } else {
            dev_len
        };
        let dev_ticks = &ticks[..dev_len];
        let dev_last_ts = dev_ticks.last().map_or(0, |t| t.timestamp_ms);
        let holdout_min_ts = dev_last_ts.saturating_add(purge_ms.max(0));
        let holdout_ticks_cow: std::borrow::Cow<'_, [HistoricalMarketTick]> = if is_sorted {
            let tail = &ticks[dev_len..];
            let offset = tail.partition_point(|t| t.timestamp_ms < holdout_min_ts);
            std::borrow::Cow::Borrowed(&tail[offset..])
        } else {
            std::borrow::Cow::Owned(
                ticks[dev_len..]
                    .iter()
                    .filter(|t| t.timestamp_ms >= holdout_min_ts)
                    .cloned()
                    .collect(),
            )
        };
        let _holdout_ticks = holdout_ticks_cow.as_ref();
        let fold_step = (dev_ticks.len() / (target_folds + 1)).max(2);
        let frame_step = if use_frame_slicing {
            (dev_frames / (target_folds + 1)).max(2)
        } else {
            0
        };
        let req = BacktestRequest {
            archetype: algo.archetype_key().to_string(),
            ..base_req.clone()
        };

        let mut fold_outcomes = Vec::with_capacity(target_folds);
        let mut is_oos_pairs = Vec::with_capacity(target_folds);
        let mut anchor_bin_boundaries: Vec<(String, Decimal, Decimal)> = Vec::new();
        let mut all_oos_samples: Vec<ReplayTradeSample> = Vec::new();
        let mut all_oos_samples_2x: Vec<ReplayTradeSample> = Vec::new();
        let mut oos_pnl_by_symbol: std::collections::BTreeMap<String, Decimal> =
            std::collections::BTreeMap::new();
        let mut oos_clusters_set: std::collections::BTreeSet<i64> =
            std::collections::BTreeSet::new();
        let mut oos_total_trades = 0u64;
        let mut oos_net_pnl = Decimal::ZERO;
        let mut oos_net_2x_pnl = Decimal::ZERO;
        let mut oos_sharpe_sum = 0.0f64;
        let mut oos_start_ms = i64::MAX;
        let mut oos_end_ms = i64::MIN;

        for f in 0..target_folds {
            let train_end_idx = if use_frame_slicing {
                let tr_cutoff =
                    unique_frame_ts[((f + 1) * frame_step).min(dev_frames).saturating_sub(1)];
                dev_ticks.partition_point(|t| t.timestamp_ms <= tr_cutoff)
            } else {
                ((f + 1) * fold_step).min(dev_ticks.len())
            };
            let train_slice = &dev_ticks[..train_end_idx];
            let Some(train_last_ts) = train_slice.last().map(|t| t.timestamp_ms) else {
                continue;
            };
            let oos_min_ts = train_last_ts.saturating_add(purge_ms.max(0));
            let oos_end_idx = if f + 1 == target_folds {
                dev_ticks.len()
            } else if use_frame_slicing {
                let oos_cutoff =
                    unique_frame_ts[((f + 2) * frame_step).min(dev_frames).saturating_sub(1)];
                dev_ticks.partition_point(|t| t.timestamp_ms <= oos_cutoff)
            } else {
                ((f + 2) * fold_step).min(dev_ticks.len())
            };
            let oos_slice_cow: std::borrow::Cow<'_, [HistoricalMarketTick]> = if is_sorted {
                let sub = &dev_ticks[train_end_idx..oos_end_idx];
                let offset = sub.partition_point(|t| t.timestamp_ms < oos_min_ts);
                std::borrow::Cow::Borrowed(&sub[offset..])
            } else {
                std::borrow::Cow::Owned(
                    dev_ticks[train_end_idx..oos_end_idx]
                        .iter()
                        .filter(|t| t.timestamp_ms >= oos_min_ts)
                        .cloned()
                        .collect(),
                )
            };
            let oos_slice = oos_slice_cow.as_ref();
            if oos_slice.len() < 2 {
                continue;
            }
            let f_start = oos_slice.first().map_or(0, |t| t.timestamp_ms);
            let f_end = oos_slice.last().map_or(0, |t| t.timestamp_ms);
            oos_start_ms = oos_start_ms.min(f_start);
            oos_end_ms = oos_end_ms.max(f_end);

            let is_rep = self.run_historical_tick_replay_with_fidelity(
                req.clone(),
                train_slice,
                data_fidelity,
                Decimal::ONE,
            );
            // 严格因果：仅使用在 `train_last_ts` 及之前已闭环的训练成交拟合先验分桶与 T0 门禁
            let causal_train_samples: Vec<ReplayTradeSample> = is_rep
                .trade_samples
                .iter()
                .filter(|s| s.exit_ts_ms <= train_last_ts)
                .cloned()
                .collect();
            if f == 0 {
                anchor_bin_boundaries = fit_contiguous_bin_boundaries(&causal_train_samples);
            }
            let fold_prior_bins = build_conditional_calibration_bins(&causal_train_samples);
            let fold_prior_gate =
                CausalPriorGate::from_samples(&causal_train_samples, fold_prior_bins);

            let warmup_ms: i64 = if algo == AlgorithmId::QuantMtfTrendTrailing {
                760 * 3_600_000
            } else {
                0
            };
            let oos_eval_slice_cow: std::borrow::Cow<'_, [HistoricalMarketTick]> =
                if is_sorted && warmup_ms > 0 {
                    let warmup_start_ts = oos_min_ts.saturating_sub(warmup_ms);
                    let start_idx = ticks.partition_point(|t| t.timestamp_ms < warmup_start_ts);
                    let end_idx = ticks[..oos_end_idx]
                        .len()
                        .max(start_idx);
                    std::borrow::Cow::Borrowed(&ticks[start_idx..end_idx])
                } else {
                    oos_slice_cow.clone()
                };
            let oos_rep_raw = self.run_historical_tick_replay_with_entry_gate(
                req.clone(),
                oos_eval_slice_cow.as_ref(),
                data_fidelity,
                Decimal::ONE,
                oos_min_ts,
            );
            // P0-3: 直接传 req.clone() 与 dec!(2)，严禁叠加 req_2x 导致无成本表时变成 4×
            let oos_rep_2x_raw = self.run_historical_tick_replay_with_entry_gate(
                req.clone(),
                oos_eval_slice_cow.as_ref(),
                data_fidelity,
                dec!(2),
                oos_min_ts,
            );

            // Stage 1: 与实盘 T0 同源的因果样本外准入过滤（只统计先验门禁放行的 OOS 成交）
            let mut admitted_keys: std::collections::HashSet<(i64, String)> =
                std::collections::HashSet::new();
            let mut gated_oos_1x: Vec<ReplayTradeSample> = Vec::new();
            let mut fold_oos_net = Decimal::ZERO;
            let mut fold_oos_rets: Vec<f64> = Vec::new();
            let init_cap = req.initial_capital_usd.max(dec!(1));
            for s in oos_rep_raw.trade_samples {
                if fold_prior_gate.admits_sample(&s) {
                    admitted_keys.insert((s.entry_ts_ms, s.symbol.clone()));
                    fold_oos_net += s.net_pnl_usd;
                    fold_oos_rets.push((s.net_pnl_usd / init_cap).to_f64().unwrap_or(0.0));
                    gated_oos_1x.push(s);
                }
            }
            let mut gated_oos_2x: Vec<ReplayTradeSample> = Vec::new();
            let mut fold_oos_2x_net = Decimal::ZERO;
            for s in oos_rep_2x_raw.trade_samples {
                if admitted_keys.contains(&(s.entry_ts_ms, s.symbol.clone())) {
                    fold_oos_2x_net += s.net_pnl_usd;
                    gated_oos_2x.push(s);
                }
            }

            let is_s = is_rep.sharpe_ratio.to_f64().unwrap_or(0.0);
            let oos_s = compute_time_normalized_sharpe(&fold_oos_rets, f_end.saturating_sub(f_start));
            let fold_oos_trades = gated_oos_1x.len() as u64;
            is_oos_pairs.push((is_s, oos_s));
            oos_total_trades += fold_oos_trades;
            oos_net_pnl += fold_oos_net;
            oos_net_2x_pnl += fold_oos_2x_net;
            oos_sharpe_sum += oos_s;
            for sample in &gated_oos_1x {
                *oos_pnl_by_symbol
                    .entry(sample.symbol.clone())
                    .or_insert(Decimal::ZERO) += sample.net_pnl_usd;
                if sample.exit_ts_ms > 0 {
                    oos_clusters_set.insert(sample.exit_ts_ms.div_euclid(900_000));
                }
            }
            all_oos_samples.extend(gated_oos_1x);
            all_oos_samples_2x.extend(gated_oos_2x);
            fold_outcomes.push(WalkForwardFoldOutcome {
                fold_index: f,
                train_start_ms: train_slice.first().map_or(0, |t| t.timestamp_ms),
                train_end_ms: train_last_ts,
                oos_start_ms: f_start,
                oos_end_ms: f_end,
                oos_trades: fold_oos_trades,
                oos_net_pnl_usd: fold_oos_net.round_dp(2),
                oos_sharpe: Decimal::from_f64(oos_s)
                    .unwrap_or(Decimal::ZERO)
                    .round_dp(2),
            });
        }
        if oos_start_ms == i64::MAX {
            oos_start_ms = 0;
            oos_end_ms = 0;
        }
        let oos_clusters = oos_clusters_set.len() as u32;

        // Stage 2: 脱离边界拟合集的真实样本外分桶评估（边界源自 Anchor Train 0，统计量源自 OOS Folds 0..K-1，且要求样本外净下界 > 0）
        let dev_oos_bins = evaluate_bins_on_samples(&anchor_bin_boundaries, &all_oos_samples, true);

        // Stage 3: 在独立 final_holdout 上按与实盘 T0 完全同源的门禁逐桶复核并剔除亏损/零成交分桶
        let holdout_warmup_ms: i64 = if algo == AlgorithmId::QuantMtfTrendTrailing {
            760 * 3_600_000
        } else {
            0
        };
        let holdout_eval_cow: std::borrow::Cow<'_, [HistoricalMarketTick]> =
            if is_sorted && holdout_warmup_ms > 0 {
                let warmup_start_ts = holdout_min_ts.saturating_sub(holdout_warmup_ms);
                let start_idx = ticks.partition_point(|t| t.timestamp_ms < warmup_start_ts);
                std::borrow::Cow::Borrowed(&ticks[start_idx..])
            } else {
                holdout_ticks_cow.clone()
            };
        let holdout_rep_raw = self.run_historical_tick_replay_with_entry_gate(
            req,
            holdout_eval_cow.as_ref(),
            data_fidelity,
            Decimal::ONE,
            holdout_min_ts,
        );
        let holdout_gate = CausalPriorGate::from_samples(&all_oos_samples, dev_oos_bins.clone());
        let admitted_holdout_all: Vec<ReplayTradeSample> = holdout_rep_raw
            .trade_samples
            .into_iter()
            .filter(|s| holdout_gate.admits_sample(s))
            .collect();
        let calibration_bins: Vec<arb_types::SignalCalibrationBin> = dev_oos_bins
            .into_iter()
            .filter(|b| {
                let mut bin_trades = 0usize;
                let mut bin_net = Decimal::ZERO;
                for s in &admitted_holdout_all {
                    let sig = s.signal_abs_bps.abs().round_dp(4);
                    if s.regime_tag.trim() == b.regime_tag
                        && sig >= b.min_signal_abs_bps
                        && sig <= b.max_signal_abs_bps
                    {
                        bin_trades += 1;
                        bin_net += s.net_pnl_usd;
                    }
                }
                bin_trades > 0 && bin_net > Decimal::ZERO
            })
            .collect();
        let final_verified_gate =
            CausalPriorGate::from_samples(&all_oos_samples, calibration_bins.clone());
        let verified_holdout_samples: Vec<&ReplayTradeSample> = admitted_holdout_all
            .iter()
            .filter(|s| final_verified_gate.admits_sample(s))
            .collect();
        let final_holdout_trades = verified_holdout_samples.len() as u64;
        let final_holdout_net_pnl_usd = verified_holdout_samples
            .iter()
            .map(|s| s.net_pnl_usd)
            .fold(Decimal::ZERO, |a, b| a + b)
            .round_dp(2);

        let mut sorted_pnls: Vec<Decimal> = all_oos_samples.iter().map(|s| s.net_pnl_usd).collect();
        sorted_pnls.sort_by(|a, b| b.cmp(a));
        let top5_sum: Decimal = sorted_pnls.iter().take(5).copied().sum();
        let oos_ex_top5 = (oos_net_pnl - top5_sum).round_dp(2);
        let top1_sym_pnl = oos_pnl_by_symbol
            .values()
            .copied()
            .max()
            .unwrap_or(Decimal::ZERO);
        let oos_ex_top1_sym = if oos_pnl_by_symbol.len() > 1 {
            (oos_net_pnl - top1_sym_pnl).round_dp(2)
        } else {
            oos_net_pnl.round_dp(2)
        };

        // P0-2: 所有 OOS bps 严格按单笔真实成交名义金额 sample.notional_usd 归一化，绝不使用 initial_capital_usd
        let mut net_1x_bps_by_cluster: std::collections::BTreeMap<i64, Vec<f64>> =
            std::collections::BTreeMap::new();
        let mut gross_bps_by_cluster: std::collections::BTreeMap<i64, Vec<f64>> =
            std::collections::BTreeMap::new();
        let mut trade_net_1x_bps: Vec<f64> = Vec::with_capacity(all_oos_samples.len());
        let mut trade_gross_bps: Vec<f64> = Vec::with_capacity(all_oos_samples.len());
        let mut ret_ratios: Vec<f64> = Vec::with_capacity(all_oos_samples.len());
        for s in &all_oos_samples {
            let denom = s.notional_usd.max(dec!(1));
            let net_bps = ((s.net_pnl_usd / denom) * dec!(10000))
                .to_f64()
                .unwrap_or(0.0);
            let gross_bps = ((s.gross_pnl_usd / denom) * dec!(10000))
                .to_f64()
                .unwrap_or(0.0);
            trade_net_1x_bps.push(net_bps);
            trade_gross_bps.push(gross_bps);
            ret_ratios.push((s.net_pnl_usd / denom).to_f64().unwrap_or(0.0));
            let bucket = s.exit_ts_ms.div_euclid(900_000);
            net_1x_bps_by_cluster
                .entry(bucket)
                .or_default()
                .push(net_bps);
            gross_bps_by_cluster
                .entry(bucket)
                .or_default()
                .push(gross_bps);
        }
        let mut net_2x_bps_by_cluster: std::collections::BTreeMap<i64, Vec<f64>> =
            std::collections::BTreeMap::new();
        for s in &all_oos_samples_2x {
            let denom = s.notional_usd.max(dec!(1));
            let net_2x = ((s.net_pnl_usd / denom) * dec!(10000))
                .to_f64()
                .unwrap_or(0.0);
            net_2x_bps_by_cluster
                .entry(s.exit_ts_ms.div_euclid(900_000))
                .or_default()
                .push(net_2x);
        }

        // P0-2: 点估计与标准误严格使用同一个 15 分钟等权簇级估计量（杜绝逐笔均值配簇 SE 的估计量错配）
        let compute_cluster_mean_and_se =
            |by_cluster: &std::collections::BTreeMap<i64, Vec<f64>>| -> (f64, f64) {
                let c_means: Vec<f64> = by_cluster
                    .values()
                    .filter(|v| !v.is_empty())
                    .map(|v| v.iter().sum::<f64>() / v.len() as f64)
                    .collect();
                if c_means.is_empty() {
                    return (0.0, 0.0);
                }
                let c_mean = c_means.iter().sum::<f64>() / c_means.len() as f64;
                if c_means.len() <= 1 {
                    return (c_mean, 0.0);
                }
                let var = c_means
                    .iter()
                    .map(|x| (x - c_mean).powi(2))
                    .sum::<f64>()
                    / (c_means.len() - 1) as f64;
                (c_mean, (var / c_means.len() as f64).sqrt())
            };
        let (mean_net_1x_bps_f, se_net_cluster_bps) =
            compute_cluster_mean_and_se(&net_1x_bps_by_cluster);
        let (mean_gross_bps_f, se_gross_cluster_bps) =
            compute_cluster_mean_and_se(&gross_bps_by_cluster);
        let (net_2x_bps_f, _) = compute_cluster_mean_and_se(&net_2x_bps_by_cluster);
        let lower_ci_net_1x_bps_f = mean_net_1x_bps_f - 1.96 * se_net_cluster_bps;
        let lower_gross_bps_f = mean_gross_bps_f - 1.96 * se_gross_cluster_bps;
        let n_trades_f = trade_net_1x_bps.len().max(1) as f64;
        let p_win_f = if trade_net_1x_bps.is_empty() {
            0.0
        } else {
            trade_net_1x_bps.iter().filter(|x| **x > 0.0).count() as f64 / n_trades_f
        };

        let dsr_f = compute_deflated_sharpe_probability(&ret_ratios, target_folds);
        let instability_f = compute_temporal_fold_instability_ratio(&is_oos_pairs);
        let mean_oos_sharpe = if fold_outcomes.is_empty() {
            0.0
        } else {
            oos_sharpe_sum / fold_outcomes.len() as f64
        };

        let oos_mean_gross_bps = Decimal::from_f64(mean_gross_bps_f)
            .unwrap_or(Decimal::ZERO)
            .round_dp(4);
        let oos_lower_gross_bps = Decimal::from_f64(lower_gross_bps_f)
            .unwrap_or(Decimal::ZERO)
            .round_dp(4);
        let oos_net_1x_bps = Decimal::from_f64(mean_net_1x_bps_f)
            .unwrap_or(Decimal::ZERO)
            .round_dp(4);
        let oos_lower_ci_net_1x_bps = Decimal::from_f64(lower_ci_net_1x_bps_f)
            .unwrap_or(Decimal::ZERO)
            .round_dp(4);
        let oos_net_2x_bps = Decimal::from_f64(net_2x_bps_f)
            .unwrap_or(Decimal::ZERO)
            .round_dp(4);
        let oos_p_win = Decimal::from_f64(p_win_f)
            .unwrap_or(Decimal::ZERO)
            .round_dp(4);

        // P0-6: 自动推导非空观测白名单与与 T0 同量纲的下单名义区间
        let mut sym_set: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        let mut venue_set: std::collections::BTreeSet<ExchangeId> =
            std::collections::BTreeSet::new();
        let mut regime_set: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for s in &all_oos_samples {
            if !s.symbol.trim().is_empty() {
                sym_set.insert(s.symbol.trim().to_ascii_uppercase());
            }
            for ls in &s.leg_symbols {
                if !ls.trim().is_empty() {
                    sym_set.insert(ls.trim().to_ascii_uppercase());
                }
            }
            for v in &s.venues {
                venue_set.insert(*v);
            }
            if matches!(
                s.regime_tag.as_str(),
                "tight_liquid" | "normal_liquid" | "wide_volatile"
            ) {
                regime_set.insert(s.regime_tag.clone());
            }
        }
        let observed_symbols: Vec<String> = sym_set.into_iter().collect();
        let observed_venues: Vec<ExchangeId> = venue_set.into_iter().collect();
        let observed_regimes: Vec<String> = regime_set.into_iter().collect();
        let observed_min_notional_usd = all_oos_samples
            .iter()
            .map(|s| {
                if s.requested_notional_usd > Decimal::ZERO {
                    s.requested_notional_usd
                } else {
                    s.notional_usd
                }
            })
            .filter(|n| *n > Decimal::ZERO)
            .min()
            .unwrap_or(Decimal::ZERO)
            .round_dp(2);
        let observed_max_notional_usd = all_oos_samples
            .iter()
            .map(|s| {
                if s.requested_notional_usd > Decimal::ZERO {
                    s.requested_notional_usd
                } else {
                    s.notional_usd
                }
            })
            .filter(|n| *n > Decimal::ZERO)
            .max()
            .unwrap_or(Decimal::ZERO)
            .round_dp(2);
        let mut hold_durations_ms: Vec<i64> = all_oos_samples
            .iter()
            .map(|s| s.exit_ts_ms.saturating_sub(s.entry_ts_ms).max(0))
            .collect();
        hold_durations_ms.sort_unstable();
        let observed_p90_hold_ms = if hold_durations_ms.is_empty() {
            0
        } else {
            let idx = ((hold_durations_ms.len() * 90).div_ceil(100))
                .saturating_sub(1)
                .min(hold_durations_ms.len() - 1);
            hold_durations_ms[idx]
        };

        if fold_outcomes.len() < 4 {
            rejection_reasons.push("fewer_than_4_valid_oos_folds".to_string());
        }
        if oos_total_trades < 300 {
            rejection_reasons.push(format!("oos_trades_below_300:{}", oos_total_trades));
        }
        if oos_clusters < 100 {
            rejection_reasons.push(format!("oos_clusters_below_100:{}", oos_clusters));
        }
        if oos_end_ms.saturating_sub(oos_start_ms) < arb_types::MIN_PROMOTABLE_OOS_SPAN_MS {
            rejection_reasons.push("oos_span_below_28_days".to_string());
        }
        if oos_net_pnl <= Decimal::ZERO || oos_lower_ci_net_1x_bps <= Decimal::ZERO {
            rejection_reasons.push("oos_lower_ci_net_1x_non_positive".to_string());
        }
        if oos_net_2x_pnl <= Decimal::ZERO || oos_net_2x_bps <= Decimal::ZERO {
            rejection_reasons.push("oos_net_2x_cost_non_positive".to_string());
        }
        if oos_ex_top5 <= Decimal::ZERO {
            rejection_reasons.push("oos_fails_top5_trade_removal".to_string());
        }
        if oos_pnl_by_symbol.len() > 1 && oos_ex_top1_sym <= Decimal::ZERO {
            rejection_reasons.push("oos_fails_top1_symbol_removal".to_string());
        }
        if dsr_f < 0.90 {
            rejection_reasons.push(format!("dsr_below_gate:{:.4}", dsr_f));
        }
        if instability_f > 0.45 {
            rejection_reasons.push(format!(
                "fold_rank_instability_above_gate:{:.4}",
                instability_f
            ));
        }
        if final_holdout_trades == 0 || final_holdout_net_pnl_usd <= Decimal::ZERO {
            rejection_reasons.push("final_holdout_non_positive".to_string());
        }
        if calibration_bins.len() < 2 {
            rejection_reasons.push(format!(
                "insufficient_holdout_verified_calibration_bins:{}",
                calibration_bins.len()
            ));
        }
        if observed_symbols.is_empty() || observed_venues.is_empty() || observed_regimes.is_empty() {
            rejection_reasons.push("empty_observed_whitelists".to_string());
        }

        let is_promotable = rejection_reasons.is_empty();
        PurgedOosBlockValidationReport {
            algorithm: algo,
            data_fidelity,
            evaluation_methodology: methodology,
            folds: fold_outcomes,
            oos_start_ms,
            oos_end_ms,
            oos_total_trades,
            oos_independent_clusters: oos_clusters,
            oos_net_pnl_usd: oos_net_pnl.round_dp(2),
            oos_net_2x_pnl_usd: oos_net_2x_pnl.round_dp(2),
            oos_mean_gross_bps,
            oos_lower_gross_bps,
            oos_net_1x_bps,
            oos_lower_ci_net_1x_bps,
            oos_net_2x_bps,
            oos_p_win,
            oos_net_pnl_ex_top5_usd: oos_ex_top5,
            oos_net_pnl_ex_top1_symbol_usd: oos_ex_top1_sym,
            oos_sharpe: Decimal::from_f64(mean_oos_sharpe)
                .unwrap_or(Decimal::ZERO)
                .round_dp(2),
            deflated_sharpe_prob: Decimal::from_f64(dsr_f)
                .unwrap_or(Decimal::ZERO)
                .round_dp(4),
            fold_rank_instability_ratio: Decimal::from_f64(instability_f)
                .unwrap_or(Decimal::ONE)
                .round_dp(4),
            final_holdout_trades,
            final_holdout_net_pnl_usd,
            observed_symbols,
            observed_venues,
            observed_regimes,
            observed_min_notional_usd,
            observed_max_notional_usd,
            observed_p90_hold_ms,
            calibration_bins,
            is_promotable,
            rejection_reasons,
        }
    }

    /// 1× / 2× / 3× 手续费压力测试套件：在同一历史行情上分别以 1 倍、2 倍、3 倍成本倍率重放（统一单点缩放），检验策略边际衰减单调性。
    pub fn run_fee_stress_suite(
        &self,
        base_req: BacktestRequest,
        ticks: &[HistoricalMarketTick],
    ) -> [BacktestReport; 3] {
        [
            self.run_historical_tick_replay_with_fidelity(
                base_req.clone(),
                ticks,
                arb_types::DataFidelity::RawL2,
                Decimal::ONE,
            ),
            self.run_historical_tick_replay_with_fidelity(
                base_req.clone(),
                ticks,
                arb_types::DataFidelity::RawL2,
                dec!(2),
            ),
            self.run_historical_tick_replay_with_fidelity(
                base_req,
                ticks,
                arb_types::DataFidelity::RawL2,
                dec!(3),
            ),
        ]
    }

    /// 获取最近一次执行的回测报告快照。
    pub fn latest_backtest(&self) -> Option<BacktestReport> {
        self.last_backtest.read().clone()
    }
}

/// 单个算法在家族级 Walk-Forward 多重检验中的评估结果（P1 #11）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FamilyVariantOutcome {
    pub algorithm: AlgorithmId,
    pub executed_trades: u64,
    pub net_pnl_usd: Decimal,
    pub max_drawdown_usd: Decimal,
    pub sharpe_ratio: Decimal,
    #[serde(default)]
    pub deflated_sharpe_prob: Decimal,
    pub passed_family_gate: bool,
}

/// 同经济逻辑家族统一 Walk-Forward 多重检验报告（P1 #11）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FamilyWalkForwardReport {
    pub family: StrategyFamily,
    pub required_sharpe: Decimal,
    #[serde(default)]
    pub pbo_overfitting_prob: Decimal,
    pub variants: Vec<FamilyVariantOutcome>,
    pub promoted_algorithms: Vec<AlgorithmId>,
    pub decommissioned_algorithms: Vec<AlgorithmId>,
}

/// 多帧状态机回测中的活跃生命周期头寸（与实盘 `PositionManager` 复用同一 `PositionLifecycle` 与 `ExitPlan`，P0 #5）。
struct ActiveReplayPosition {
    algo: AlgorithmId,
    lifecycle: PositionLifecycle,
    route_key: String,
    symbol: String,
    venues: Vec<ExchangeId>,
    entry_regime_tag: String,
    entry_signal_abs_bps: Decimal,
    opened_at_ms: i64,
    /// 单笔经济名义金额（与 `opp.notional_usd` 及 `EmpiricalCostTable::estimate_round_trip` 同量纲，用于 P0-2 bps 归一化）。
    trade_notional_usd: Decimal,
    /// 入场预检时使用的原始机会名义金额（`opp.notional_usd`），确保入场预检与平仓成本查表严格落在同一规模桶，杜绝滑点跨桶静默回退。
    calibrated_notional_usd: Decimal,
    /// 入场决策时刻预先估算的全摩擦往返成本（bps，供 T0 同源样本外门禁校验）。
    entry_estimated_cost_bps: Decimal,
    /// 对冲型仓位（`PositionLifecycle::Hedged`）建仓成交时的多空基差（bps，`((short_usd - long_usd) / long_usd) * 10000`，与实盘 `PositionManager` 1:1 同坐标系）。
    entry_basis_bps: Decimal,
    exit_plan: ExitPlan,
    legs: Vec<LegFillDetail>,
    peak_net_bps: Decimal,
    accrued_funding_usd: Decimal,
    next_funding_boundary_by_leg: HashMap<(ExchangeId, String), i64>,
    /// 记录结算边界前最近观测到的资金费率，确保跨过整点后即便新周期费率重置为 0 仍按结算前锁定费率精确计息。
    pending_funding_rate_by_leg: HashMap<(ExchangeId, String), Decimal>,
}

/// 延迟盘口逐腿撮合结算结果。
enum DelayedExecutionOutcome {
    /// 所有腿均因延迟滑点超出 IOC/被动限价而未成交（无敞口、零盈亏）。
    AllLegsMissedByLatency,
    /// 真实发生成交（包含全腿成交，以及部分腿成交踏空后立即市价强平止损的真实负盈亏）。
    Executed {
        gross_pnl_usd: Decimal,
        fees_usd: Decimal,
    },
}

#[derive(Clone)]
struct LegFillDetail {
    leg: PlannedLeg,
    fill_price_native: Decimal,
    quote_fx: Decimal,
    entry_fee_usd: Decimal,
    /// 与 `arb_types::build_opportunity_cost_leg_queries` 同源的组合成本权重（`Pair` 为 $w_i = N_i / \sum N_j$，其余为 `1`）。
    leg_weight: Decimal,
    /// 与 `arb_types::build_opportunity_cost_leg_queries` 同源的单腿成本桶查询名义金额（消除 `Pair` `$1,200 vs $600` 跨桶错配）。
    calibrated_leg_notional_usd: Decimal,
}

/// 全精确 `Decimal` 回测统计累加器（严禁抹除负收益交易，严禁无时间归一化的固定 `sqrt(365)` 逐笔乘子）。
struct ReplayDecimalAccumulator {
    init_cap_usd: Decimal,
    sample_stride: usize,
    total_signals: u64,
    executed_trades: u64,
    missed_by_latency: u64,
    winning_trades: u64,
    gross_pnl_usd: Decimal,
    price_spread_pnl_usd: Decimal,
    funding_cashflow_usd: Decimal,
    total_fees_usd: Decimal,
    cum_net_pnl_usd: Decimal,
    peak_net_pnl_usd: Decimal,
    max_drawdown_usd: Decimal,
    trade_returns_pct: Vec<f64>,
    trade_net_pnls_usd: Vec<Decimal>,
    trade_samples: Vec<ReplayTradeSample>,
    current_frame_ts_ms: i64,
    cluster_buckets_15m: std::collections::BTreeSet<i64>,
    equity_curve: Vec<Decimal>,
}

impl ReplayDecimalAccumulator {
    fn new(initial_capital_usd: Decimal, total_frames: usize) -> Self {
        let safe_cap = initial_capital_usd.max(dec!(1));
        Self {
            init_cap_usd: safe_cap,
            sample_stride: (total_frames / 60).max(1),
            total_signals: 0,
            executed_trades: 0,
            missed_by_latency: 0,
            winning_trades: 0,
            gross_pnl_usd: Decimal::ZERO,
            price_spread_pnl_usd: Decimal::ZERO,
            funding_cashflow_usd: Decimal::ZERO,
            total_fees_usd: Decimal::ZERO,
            cum_net_pnl_usd: Decimal::ZERO,
            peak_net_pnl_usd: Decimal::ZERO,
            max_drawdown_usd: Decimal::ZERO,
            trade_returns_pct: Vec::new(),
            trade_net_pnls_usd: Vec::new(),
            trade_samples: Vec::new(),
            current_frame_ts_ms: 0,
            cluster_buckets_15m: std::collections::BTreeSet::new(),
            equity_curve: if total_frames == 0 {
                vec![initial_capital_usd.round_dp(2)]
            } else {
                Vec::with_capacity(64)
            },
        }
    }

    fn record_trade_sample(&mut self, sample: ReplayTradeSample) {
        self.trade_samples.push(sample);
    }

    fn record_execution_outcome(&mut self, outcome: DelayedExecutionOutcome) {
        match outcome {
            DelayedExecutionOutcome::AllLegsMissedByLatency => {
                self.total_signals += 1;
                self.missed_by_latency += 1;
            }
            DelayedExecutionOutcome::Executed {
                gross_pnl_usd,
                fees_usd,
            } => {
                self.record_execution_outcome_attributed(gross_pnl_usd, Decimal::ZERO, fees_usd);
            }
        }
    }

    /// 复式分项记录成交盈亏：分离价差收益、资金费现金流与显式手续费，保证与总净盈亏逐笔守恒。
    fn record_execution_outcome_attributed(
        &mut self,
        price_spread_pnl_usd: Decimal,
        funding_cashflow_usd: Decimal,
        fees_usd: Decimal,
    ) {
        self.total_signals += 1;
        self.executed_trades += 1;
        let gross_pnl_usd = price_spread_pnl_usd + funding_cashflow_usd;
        let net_usd = gross_pnl_usd - fees_usd;
        if net_usd > Decimal::ZERO {
            self.winning_trades += 1;
        }
        self.gross_pnl_usd += gross_pnl_usd;
        self.price_spread_pnl_usd += price_spread_pnl_usd;
        self.funding_cashflow_usd += funding_cashflow_usd;
        self.total_fees_usd += fees_usd;
        self.cum_net_pnl_usd += net_usd;

        let ret_ratio = (net_usd / self.init_cap_usd).to_f64().unwrap_or(0.0);
        self.trade_returns_pct.push(ret_ratio);
        self.trade_net_pnls_usd.push(net_usd.round_dp(4));
        if self.current_frame_ts_ms > 0 {
            self.cluster_buckets_15m
                .insert(self.current_frame_ts_ms.div_euclid(900_000));
        }

        if self.cum_net_pnl_usd > self.peak_net_pnl_usd {
            self.peak_net_pnl_usd = self.cum_net_pnl_usd;
        }
        let dd = (self.peak_net_pnl_usd - self.cum_net_pnl_usd).max(Decimal::ZERO);
        if dd > self.max_drawdown_usd {
            self.max_drawdown_usd = dd;
        }
    }

    /// 逐帧将未实现 MTM 盈亏并入总权益，更新峰值与最大回撤并按步长采样净值曲线（P0 #5）。
    fn observe_mtm_equity(
        &mut self,
        unrealized_mtm_usd: Decimal,
        frame_idx: usize,
        total_frames: usize,
    ) {
        let total_net_usd = self.cum_net_pnl_usd + unrealized_mtm_usd;
        if total_net_usd > self.peak_net_pnl_usd {
            self.peak_net_pnl_usd = total_net_usd;
        }
        let dd = (self.peak_net_pnl_usd - total_net_usd).max(Decimal::ZERO);
        if dd > self.max_drawdown_usd {
            self.max_drawdown_usd = dd;
        }
        if frame_idx.is_multiple_of(self.sample_stride) || frame_idx + 1 == total_frames {
            self.equity_curve
                .push((self.init_cap_usd + total_net_usd).round_dp(2));
        }
    }

    fn finalize(
        self,
        req: BacktestRequest,
        ticks_replayed: usize,
        elapsed_ms: i64,
        data_fidelity: arb_types::DataFidelity,
    ) -> BacktestReport {
        let win_rate_pct = if self.executed_trades > 0 {
            ((Decimal::from(self.winning_trades) / Decimal::from(self.executed_trades))
                * dec!(100))
            .round_dp(1)
        } else {
            Decimal::ZERO
        };

        let sharpe_f = compute_time_normalized_sharpe(&self.trade_returns_pct, elapsed_ms);
        let sharpe_ratio = Decimal::from_f64(sharpe_f)
            .unwrap_or(Decimal::ZERO)
            .round_dp(2);
        let dsr_f = compute_deflated_sharpe_probability(&self.trade_returns_pct, 1);
        let deflated_sharpe_prob = Decimal::from_f64(dsr_f)
            .unwrap_or(Decimal::ZERO)
            .round_dp(4);

        let price_spread_rounded = self.price_spread_pnl_usd.round_dp(2);
        let funding_rounded = self.funding_cashflow_usd.round_dp(2);
        let gross_rounded = (price_spread_rounded + funding_rounded).round_dp(2);
        let fees_rounded = self.total_fees_usd.round_dp(2);
        let net_rounded = (gross_rounded - fees_rounded).round_dp(2);
        let pnl_attribution = arb_types::PnlAttributionBreakdown {
            price_spread_pnl_usd: price_spread_rounded,
            explicit_fees_usd: fees_rounded,
            funding_cashflow_usd: funding_rounded,
            slippage_and_impact_usd: Decimal::ZERO,
            fx_translation_pnl_usd: Decimal::ZERO,
            unrealized_mtm_usd: Decimal::ZERO,
        };
        let return_pct = if req.initial_capital_usd > Decimal::ZERO {
            ((net_rounded / req.initial_capital_usd) * dec!(100)).round_dp(2)
        } else {
            Decimal::ZERO
        };

        let independent_clusters = self.cluster_buckets_15m.len() as u32;
        // T3 铁律：单次连续回放永远不可直接晋级实盘（仅多折 Purged/Embargoed Rolling WFO 审计报告具备晋级资格）。
        let is_promotable = false;
        BacktestReport {
            run_id: Uuid::new_v4(),
            symbol: req.symbol,
            archetype: req.archetype,
            ticks_replayed,
            network_latency_ms: req.network_latency_ms,
            total_signals: self.total_signals,
            executed_trades: self.executed_trades,
            missed_by_latency_decay: self.missed_by_latency,
            win_rate_pct,
            gross_pnl_usd: gross_rounded,
            total_fees_usd: fees_rounded,
            net_pnl_usd: net_rounded,
            return_pct,
            max_drawdown_usd: self.max_drawdown_usd.round_dp(2),
            sharpe_ratio,
            equity_curve: self.equity_curve,
            pnl_attribution,
            deflated_sharpe_prob,
            pbo_overfitting_prob: Decimal::ZERO,
            data_fidelity,
            is_promotable,
            independent_clusters,
            trade_net_pnls_usd: self.trade_net_pnls_usd,
            trade_samples: self.trade_samples,
        }
    }
}

/// T3 严格因果净收益标签计算器：
/// 1. 信号在 `ticks[signal_idx]` 发出后，必须在首个 `ts >= signal_ts + decision_latency_ms` 的真实盘口帧按吃单价（买用 ask，卖用 bid）入场；
///    若后续无延迟窗内可达帧，严格 Fail-Closed 返回 `None`（绝不回退到信号帧）。
/// 2. 在 `[entry_ts, entry_ts + exit_plan.max_hold_ms]` 内按时间顺序检查扣费后净 MTM 是否触达止盈/止损，否则在到期帧按吃单价平仓。
pub fn compute_causal_net_label_bps(
    ticks: &[HistoricalMarketTick],
    signal_idx: usize,
    decision_latency_ms: u64,
    side: Side,
    exit_plan: &arb_types::ExitPlan,
    round_trip_cost_bps: Decimal,
) -> Option<Decimal> {
    let sig_tick = ticks.get(signal_idx)?;
    let min_entry_ts = sig_tick.timestamp_ms.saturating_add(decision_latency_ms as i64);
    let entry_idx = ticks
        .iter()
        .enumerate()
        .skip(signal_idx + 1)
        .find(|(_, t)| t.timestamp_ms >= min_entry_ts && t.symbol == sig_tick.symbol)?
        .0;
    let entry_tick = &ticks[entry_idx];
    let entry_px = match side {
        Side::Buy => entry_tick.buy_ask,
        Side::Sell => entry_tick.buy_bid,
    };
    if entry_px <= Decimal::ZERO {
        return None;
    }
    let max_exit_ts = entry_tick.timestamp_ms.saturating_add(exit_plan.max_hold_ms);
    let mut last_valid_net: Option<Decimal> = None;
    for tick in ticks.iter().skip(entry_idx + 1) {
        if tick.symbol != sig_tick.symbol {
            continue;
        }
        let exit_px = match side {
            Side::Buy => tick.buy_bid,
            Side::Sell => tick.buy_ask,
        };
        if exit_px <= Decimal::ZERO {
            continue;
        }
        let gross_bps = match side {
            Side::Buy => ((exit_px - entry_px) / entry_px) * dec!(10000),
            Side::Sell => ((entry_px - exit_px) / entry_px) * dec!(10000),
        };
        let net_bps = (gross_bps - round_trip_cost_bps).round_dp(4);
        last_valid_net = Some(net_bps);
        if let Some(tp) = exit_plan.net_take_profit_bps {
            if net_bps >= tp {
                return Some(net_bps);
            }
        }
        if let Some(sl) = exit_plan.net_stop_loss_bps {
            if net_bps <= sl {
                return Some(net_bps);
            }
        }
        if tick.timestamp_ms >= max_exit_ts {
            return Some(net_bps);
        }
    }
    last_valid_net
}

/// 标准正态分布累积分布函数（Abramowitz & Stegun 7.1.26 有理逼近，误差 < 1.5e-7）。
fn standard_normal_cdf(x: f64) -> f64 {
    if !x.is_finite() {
        return 0.0;
    }
    let sign = if x < 0.0 { -1.0 } else { 1.0 };
    let ax = x.abs() / std::f64::consts::SQRT_2;
    let t = 1.0 / (1.0 + 0.3275911 * ax);
    let poly = t
        * (0.254829592
            + t * (-0.284496736 + t * (1.421413741 + t * (-1.453152027 + t * 1.061405429))));
    let erf = 1.0 - poly * (-ax * ax).exp();
    0.5 * (1.0 + sign * erf)
}

/// 计算 Bailey-Lopez de Prado 折减夏普概率（Deflated Sharpe Ratio Probability ∈ [0, 1]）。
/// 同时校正非正态偏度/峰度与多重试验次数 `n_trials` 引起的极值选择偏差。
pub fn compute_deflated_sharpe_probability(trade_returns_pct: &[f64], n_trials: usize) -> f64 {
    let n = trade_returns_pct.len();
    if n < 5 {
        return 0.0;
    }
    let nf = n as f64;
    let mean = trade_returns_pct.iter().sum::<f64>() / nf;
    let var = trade_returns_pct
        .iter()
        .map(|r| (r - mean).powi(2))
        .sum::<f64>()
        / (nf - 1.0);
    let std = var.sqrt();
    if !std.is_finite() || std <= 1e-12 {
        return 0.0;
    }
    let sr = mean / std;
    let skew = trade_returns_pct
        .iter()
        .map(|r| ((r - mean) / std).powi(3))
        .sum::<f64>()
        / nf;
    let kurt = trade_returns_pct
        .iter()
        .map(|r| ((r - mean) / std).powi(4))
        .sum::<f64>()
        / nf;

    // 多次试验零假设期望最大夏普 SR* ≈ sqrt(2 * ln(n_trials)) / sqrt(n)
    let trials = (n_trials.max(1)) as f64;
    let sr_star = if trials <= 1.0 {
        0.0
    } else {
        (2.0 * trials.ln()).sqrt() / nf.sqrt()
    };
    let denom_inner = (1.0 - skew * sr + ((kurt - 1.0) / 4.0) * sr * sr).max(1e-6);
    let z = ((sr - sr_star) * (nf - 1.0).sqrt()) / denom_inner.sqrt();
    standard_normal_cdf(z).clamp(0.0, 1.0)
}

/// 计算样本外回测过拟合概率（Probability of Backtest Overfitting, PBO ∈ [0, 1]）。
/// 输入若干参数/变体在样本内与样本外的夏普对 `(is_sharpe, oos_sharpe)`；若样本内最优者在样本外跌落中位数以下，则记为过拟合。
pub fn compute_block_pbo_probability(is_oos_pairs: &[(f64, f64)]) -> f64 {
    if is_oos_pairs.len() < 2 {
        return 0.0;
    }
    let mut oos_sorted: Vec<f64> = is_oos_pairs.iter().map(|(_, o)| *o).collect();
    oos_sorted.sort_by(|a, b| a.total_cmp(b));
    let n = oos_sorted.len();
    let median_oos = if n % 2 == 1 {
        oos_sorted[n / 2]
    } else {
        0.5 * (oos_sorted[n / 2 - 1] + oos_sorted[n / 2])
    };

    let mut ranked: Vec<(usize, f64, f64)> = is_oos_pairs
        .iter()
        .enumerate()
        .map(|(i, (is_s, oos_s))| (i, *is_s, *oos_s))
        .collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1));

    let top_half = (ranked.len() / 2).max(1);
    let underperformers = ranked
        .iter()
        .take(top_half)
        .filter(|(_, _, oos_s)| *oos_s < median_oos || *oos_s <= 0.0)
        .count();
    (underperformers as f64 / top_half as f64).clamp(0.0, 1.0)
}

/// 计算单一固定策略在 K 个时序样本外折上的折间不稳定率（OOS 夏普 <= 0 的退化折占比）。
fn compute_temporal_fold_instability_ratio(is_oos_pairs: &[(f64, f64)]) -> f64 {
    if is_oos_pairs.is_empty() {
        return 1.0;
    }
    let failed = is_oos_pairs
        .iter()
        .filter(|(_, oos_s)| !oos_s.is_finite() || *oos_s <= 0.0)
        .count();
    (failed as f64 / is_oos_pairs.len() as f64).clamp(0.0, 1.0)
}

/// 按真实回放时间跨度 `elapsed_ms` 归一化计算年化夏普比率（将样本期实际成交频率换算为年成交笔数 `N_trades_per_year`，同时对短于 1 天的微观片段设定 1 天最小观测期下限以防止短窗口过度外推失真）。
fn compute_time_normalized_sharpe(trade_returns: &[f64], elapsed_ms: i64) -> f64 {
    if trade_returns.len() < 3 {
        return 0.0;
    }
    let n = trade_returns.len() as f64;
    let mean = trade_returns.iter().sum::<f64>() / n;
    let var = trade_returns
        .iter()
        .map(|r| {
            let d = *r - mean;
            d * d
        })
        .sum::<f64>()
        / (n - 1.0);
    let std_dev = var.sqrt();
    if std_dev <= 1e-12 {
        return 0.0;
    }
    let effective_days = ((elapsed_ms as f64) / MS_PER_DAY_F64).max(1.0);
    let trades_per_year = n * (DAYS_PER_YEAR_F64 / effective_days);
    ((mean / std_dev) * trades_per_year.sqrt()).clamp(-25.0, 25.0)
}

fn group_ticks_into_time_frames(
    ticks: &[HistoricalMarketTick],
) -> Vec<(i64, &[HistoricalMarketTick])> {
    let mut frames = Vec::new();
    let mut start = 0usize;
    while start < ticks.len() {
        let ts = ticks[start].timestamp_ms;
        let mut end = start + 1;
        while end < ticks.len() && ticks[end].timestamp_ms == ts {
            end += 1;
        }
        frames.push((ts, &ticks[start..end]));
        start = end;
    }
    frames
}

/// 滑动窗口懒加载时间轴盘口快照容器：仅保留 `[base_idx, next_build_idx)` 活跃前瞻帧，
/// 避免在 100k+ 帧回放时预物化全量 `HashMap` 导致内存暴涨。
struct FrameBookWindow<'a> {
    frames: &'a [(i64, &'a [HistoricalMarketTick])],
    base_idx: usize,
    next_build_idx: usize,
    running: HashMap<MarketKey, Arc<OrderBookSnapshot>>,
    window: VecDeque<HashMap<MarketKey, Arc<OrderBookSnapshot>>>,
}

impl<'a> FrameBookWindow<'a> {
    fn new(frames: &'a [(i64, &'a [HistoricalMarketTick])]) -> Self {
        Self {
            frames,
            base_idx: 0,
            next_build_idx: 0,
            running: HashMap::new(),
            window: VecDeque::new(),
        }
    }

    fn ensure_through(&mut self, target_idx: usize) {
        if self.frames.is_empty() {
            return;
        }
        let capped = target_idx.min(self.frames.len() - 1);
        while self.next_build_idx <= capped {
            let f_idx = self.next_build_idx;
            let slice = self.frames[f_idx].1;
            for (s_i, tick) in slice.iter().enumerate() {
                let seq = ((f_idx as u64) << 16) + (s_i as u64) + 1;
                let (b_book, s_book) = build_books_from_tick(tick, seq);
                self.running.insert(b_book.key(), Arc::new(b_book));
                self.running.insert(s_book.key(), Arc::new(s_book));
            }
            self.window.push_back(self.running.clone());
            self.next_build_idx += 1;
        }
    }

    fn advance_base(&mut self, new_base_idx: usize) {
        self.ensure_through(new_base_idx);
        while self.base_idx < new_base_idx {
            let _ = self.window.pop_front();
            self.base_idx += 1;
        }
    }
}

impl std::ops::Index<usize> for FrameBookWindow<'_> {
    type Output = HashMap<MarketKey, Arc<OrderBookSnapshot>>;

    fn index(&self, idx: usize) -> &Self::Output {
        &self.window[idx - self.base_idx]
    }
}

/// 回放因果盘口最大有效新鲜度窗口（5,000ms，与实盘/特征层 `MarketStore` 严格同源，彻底杜绝 62 分钟断流僵尸盘口撮合成交）。
const REPLAY_CAUSAL_BOOK_MAX_STALENESS_MS: i64 = 5_000;
/// 回放默认永续合约杠杆倍数（与 `AccountPortfolio` 标准 5x 保证金口径一致）。
const REPLAY_DEFAULT_PERP_LEVERAGE: Decimal = dec!(5);

/// 按当前回放帧参考时间戳 `ref_now_ms` 严格校验盘口因果性与 5 秒新鲜度（超过 `5,000ms` 未更新的断流死盘口直接返回 `None`）。
#[inline]
fn get_fresh_causal_frame_book<'a>(
    books: &'a HashMap<MarketKey, Arc<OrderBookSnapshot>>,
    key: &MarketKey,
    ref_now_ms: i64,
) -> Option<&'a Arc<OrderBookSnapshot>> {
    books.get(key).filter(|b| {
        b.timestamp_ms <= ref_now_ms
            && ref_now_ms.saturating_sub(b.timestamp_ms) <= REPLAY_CAUSAL_BOOK_MAX_STALENESS_MS
    })
}

/// 严格因果延迟帧查找：
/// - `latency_ms == 0` 返回信号帧本身；
/// - `latency_ms > 0` 强制要求执行帧时间戳 `exec_ts_ms >= signal_ts_ms + latency_ms`（严禁提前在 `< target_ts` 穿透成交），
///   且延迟间隙不得超过 `max_frame_gap_ms`，否则 Fail-Closed 返回 `None`。
fn find_first_causal_exec_frame(
    frames: &[(i64, &[HistoricalMarketTick])],
    signal_frame_idx: usize,
    latency_ms: u64,
    max_frame_gap_ms: i64,
) -> Option<usize> {
    if latency_ms == 0 {
        return Some(signal_frame_idx);
    }
    let signal_ts = frames[signal_frame_idx].0;
    let target_ts = signal_ts.saturating_add(latency_ms as i64);
    for (offset, (ts, _)) in frames[signal_frame_idx..].iter().enumerate().skip(1) {
        let idx = signal_frame_idx + offset;
        if *ts >= target_ts {
            return (ts.saturating_sub(target_ts) <= max_frame_gap_ms).then_some(idx);
        }
    }
    None
}

/// 针对单个目标成交腿 `(exchange, symbol, instrument)` 解析严格满足 `t >= signal_ts_ms + latency_ms` 的自身因果盘口与到达帧：
/// 彻底封死“另一币对在 `10ms` 或 `52ms` 推送 Tick 导致当前目标币对提前在 `0ms` 旧盘口偷跑成交”的跨币串帧漏洞！
fn resolve_causal_leg_exec_book<'a>(
    leg: &PlannedLeg,
    signal_ts_ms: i64,
    latency_ms: u64,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &'a FrameBookWindow<'_>,
    base_exec_idx: usize,
    max_frame_gap_ms: i64,
) -> Option<(usize, &'a Arc<OrderBookSnapshot>)> {
    let key = MarketKey::new(leg.exchange, leg.symbol.clone(), leg.instrument);
    if latency_ms == 0 {
        let frame_ts = frames[base_exec_idx].0;
        let book = get_fresh_causal_frame_book(&timeline_books[base_exec_idx], &key, frame_ts)?;
        return Some((base_exec_idx, book));
    }
    let min_arrival_ts = signal_ts_ms.saturating_add(latency_ms as i64);
    let max_arrival_ts = min_arrival_ts.saturating_add(max_frame_gap_ms);
    for idx in base_exec_idx..frames.len() {
        let frame_ts = frames[idx].0;
        if frame_ts < min_arrival_ts {
            continue;
        }
        if frame_ts > max_arrival_ts {
            break;
        }
        if let Some(book) = get_fresh_causal_frame_book(&timeline_books[idx], &key, frame_ts) {
            if book.timestamp_ms >= min_arrival_ts {
                return Some((idx, book));
            }
        }
    }
    None
}

/// 按实盘同源 SSOT (`classify_live_book_regime`) 从入场帧新鲜因果盘口确定性分类市场流动性状态。
fn classify_replay_entry_regime(
    opp: &ArbitrageOpportunity,
    books: &HashMap<MarketKey, Arc<OrderBookSnapshot>>,
    ref_now_ms: i64,
) -> String {
    let mut inputs = Vec::with_capacity(opp.legs.len());
    for leg in &opp.legs {
        let key = MarketKey::new(leg.exchange, leg.symbol.clone(), leg.instrument);
        let Some(b) = get_fresh_causal_frame_book(books, &key, ref_now_ms) else {
            return String::new();
        };
        let (Some(bid), Some(ask)) = (b.best_bid(), b.best_ask()) else {
            return String::new();
        };
        inputs.push(arb_types::LegBookHashInput {
            exchange: leg.exchange,
            symbol: leg.symbol.clone(),
            instrument: leg.instrument,
            best_bid: bid.price,
            best_ask: ask.price,
            sequence: b.sequence,
            book_ts_ms: b.timestamp_ms,
        });
    }
    arb_types::classify_live_book_regime(&inputs).unwrap_or_default()
}

/// 按交易结构计算单笔经济名义金额（与 `opp.notional_usd` 及 `ExitPlan` 分母保持 1:1 量纲统一）：
/// - 单腿方向仓：取该腿名义金额；
/// - 双币配对统计套利（`PositionLifecycle::Pair`）：统一取双腿总部署毛名义本金 `leg_a_usd + leg_b_usd`；
/// - 同币跨所/期现 1:1 对冲套利：取双腿名义金额均值（即单边套利名义本金）；
/// - 三角循环（3 腿）：取首腿投入名义金额 `committed_usd`。
fn compute_economic_trade_notional_usd(
    lifecycle: PositionLifecycle,
    filled_legs: &[LegFillDetail],
    fallback_notional_usd: Decimal,
) -> Decimal {
    if filled_legs.is_empty() {
        return fallback_notional_usd.max(dec!(1));
    }
    match filled_legs.len() {
        1 => (filled_legs[0].fill_price_native * filled_legs[0].leg.quantity * filled_legs[0].quote_fx)
            .max(dec!(1)),
        2 => {
            let sum = filled_legs
                .iter()
                .map(|d| d.fill_price_native * d.leg.quantity * d.quote_fx)
                .fold(Decimal::ZERO, |a, b| a + b);
            if lifecycle == PositionLifecycle::Pair {
                sum.max(dec!(1))
            } else {
                (sum / dec!(2)).max(dec!(1))
            }
        }
        _ => (filled_legs[0].fill_price_native * filled_legs[0].leg.quantity * filled_legs[0].quote_fx)
            .max(dec!(1)),
    }
}

/// T3 回放逐腿成本查询上下文（与 T4 `CalibratedEdgeProducer` 100% 同源）：
/// 当绑定 `EmpiricalCostTable` 时，严格按每笔每腿的 `(exchange, symbol, instrument, side, order_type, NotionalBucket)`
/// 查询 `estimate_round_trip` 并按 `cost_multiplier` 单点缩放；缺失对应桶一律 Fail-Closed 返回 `None`。
#[derive(Clone, Copy)]
struct ReplayCostContext<'a> {
    cost_table: Option<&'a arb_types::EmpiricalCostTable>,
    cost_multiplier: Decimal,
}

impl<'a> ReplayCostContext<'a> {
    fn resolve_order_type(algo: AlgorithmId, leg_idx: usize, is_exit: bool) -> arb_types::OrderType {
        if !is_exit
            && (algo.is_single_leg_passive_maker()
                || (algo.is_maker_first_hedge() && leg_idx == 0))
        {
            arb_types::OrderType::PostOnly
        } else {
            arb_types::OrderType::IocLimit
        }
    }

    fn leg_friction_rate(
        &self,
        sys_cfg: &SystemConfig,
        algo: AlgorithmId,
        leg: &PlannedLeg,
        leg_idx: usize,
        is_exit: bool,
        notional_usd: Decimal,
    ) -> Option<Decimal> {
        let order_type = Self::resolve_order_type(algo, leg_idx, is_exit);
        if let Some(table) = self.cost_table {
            let query_side = if is_exit { leg.side.opposite() } else { leg.side };
            let query = arb_types::CostLegQuery::unweighted(
                leg.exchange,
                leg.symbol.clone(),
                leg.instrument,
                query_side,
                order_type,
                arb_types::OrderType::IocLimit,
                false,
            );
            let probe_ts = table.valid_until_ms.saturating_sub(1);
            let est = table.estimate_round_trip(
                std::slice::from_ref(&query),
                notional_usd.max(dec!(1)),
                probe_ts,
            )?;
            return Some((est.p90_bps * self.cost_multiplier / BPS_SCALE).max(Decimal::ZERO));
        }
        Some(match order_type {
            arb_types::OrderType::PostOnly => sys_cfg
                .exchanges
                .maker_fee_rate_for(leg.exchange, &leg.symbol, leg.instrument),
            arb_types::OrderType::IocLimit | arb_types::OrderType::Market => {
                taker_fee_rate_for_leg(sys_cfg, leg)
            }
        })
    }

    /// 因果预估单次候选机会入场时刻的全摩擦往返成本（bps，直接委托 `arb_types::build_opportunity_cost_leg_queries` 全局唯一 SSOT）。
    fn estimate_opportunity_cost_bps(
        &self,
        sys_cfg: &SystemConfig,
        algo: AlgorithmId,
        opp: &ArbitrageOpportunity,
    ) -> Decimal {
        let queries = arb_types::build_opportunity_cost_leg_queries(opp);
        if let Some(table) = self.cost_table {
            let probe_ts = table.valid_until_ms.saturating_sub(1);
            if let Some(est) =
                table.estimate_round_trip(&queries, opp.notional_usd.max(dec!(1)), probe_ts)
            {
                return (est.p90_bps * self.cost_multiplier).round_dp(4);
            }
        }
        let mut total_rate = Decimal::ZERO;
        for (idx, (leg, q)) in opp.legs.iter().zip(queries.iter()).enumerate() {
            let leg_notional = q.leg_notional_usd.max(dec!(1));
            if let Some(r) = self.leg_friction_rate(sys_cfg, algo, leg, idx, false, leg_notional) {
                total_rate += r * q.leg_weight;
            }
            if q.round_trip {
                if let Some(r) = self.leg_friction_rate(sys_cfg, algo, leg, idx, true, leg_notional)
                {
                    total_rate += r * q.leg_weight;
                }
            }
        }
        let explicit_bps = (total_rate * BPS_SCALE).round_dp(4);
        if self.cost_table.is_some() {
            explicit_bps
        } else {
            explicit_bps
                .max(opp.estimated_cost_bps * self.cost_multiplier)
                .round_dp(4)
        }
    }
}

/// 从 `arb_types::build_opportunity_cost_leg_queries` 单一事实源提取每条腿的 `(leg_weight, calibrated_leg_notional_usd)`。
fn resolve_opportunity_leg_cost_sizing(opp: &ArbitrageOpportunity) -> Vec<(Decimal, Decimal)> {
    let queries = arb_types::build_opportunity_cost_leg_queries(opp);
    if queries.len() == opp.legs.len() {
        queries
            .into_iter()
            .map(|q| (q.leg_weight, q.leg_notional_usd.max(dec!(1))))
            .collect()
    } else {
        vec![(Decimal::ONE, opp.notional_usd.max(dec!(1))); opp.legs.len()]
    }
}

/// 计算已成交对冲双腿在建仓时刻的多空基差 `((short_px_usd - long_px_usd) / long_px_usd) * 10000`（与实盘 `PositionManager` 1:1 同源）。
fn compute_hedged_basis_bps_from_fills(filled_legs: &[LegFillDetail]) -> Decimal {
    let Some(buy_leg) = filled_legs.iter().find(|d| d.leg.side == Side::Buy) else {
        return Decimal::ZERO;
    };
    let Some(sell_leg) = filled_legs.iter().find(|d| d.leg.side == Side::Sell) else {
        return Decimal::ZERO;
    };
    let long_px_usd = buy_leg.fill_price_native * buy_leg.quote_fx;
    let short_px_usd = sell_leg.fill_price_native * sell_leg.quote_fx;
    if long_px_usd > Decimal::ZERO {
        (((short_px_usd - long_px_usd) / long_px_usd) * BPS_SCALE).round_dp(2)
    } else {
        Decimal::ZERO
    }
}

/// 计算已开仓对冲双腿在当前帧真实可成交出场价下的实时基差 `((cur_short_exit_usd - cur_long_exit_usd) / cur_long_exit_usd) * 10000`。
fn compute_hedged_exec_basis_bps_from_markout(
    legs: &[LegFillDetail],
    leg_exit_fills: &[(Decimal, Decimal)],
) -> Option<Decimal> {
    let mut long_exit_usd: Option<Decimal> = None;
    let mut short_exit_usd: Option<Decimal> = None;
    for (d, (exit_px, _)) in legs.iter().zip(leg_exit_fills.iter()) {
        match d.leg.side {
            Side::Buy => {
                if long_exit_usd.is_none() {
                    long_exit_usd = Some(*exit_px * d.quote_fx);
                }
            }
            Side::Sell => {
                if short_exit_usd.is_none() {
                    short_exit_usd = Some(*exit_px * d.quote_fx);
                }
            }
        }
    }
    let long_usd = long_exit_usd.filter(|p| *p > Decimal::ZERO)?;
    let short_usd = short_exit_usd.filter(|p| *p > Decimal::ZERO)?;
    Some((((short_usd - long_usd) / long_usd) * BPS_SCALE).round_dp(2))
}

/// 按当前 `ReplayCostContext`（含经验成本表 / `2×` 费率压力与 `Pair` 权重）计算头寸真实往返摩擦基点，用于对齐 `ExitPlan.round_trip_fee_bps`。
fn compute_cost_ctx_round_trip_bps_for_fills(
    sys_cfg: &SystemConfig,
    cost_ctx: ReplayCostContext<'_>,
    algo: AlgorithmId,
    filled_legs: &[LegFillDetail],
) -> Decimal {
    let mut total_rate = Decimal::ZERO;
    for (leg_idx, d) in filled_legs.iter().enumerate() {
        let entry_r = cost_ctx
            .leg_friction_rate(
                sys_cfg,
                algo,
                &d.leg,
                leg_idx,
                false,
                d.calibrated_leg_notional_usd,
            )
            .unwrap_or(Decimal::ZERO);
        let exit_r = cost_ctx
            .leg_friction_rate(
                sys_cfg,
                algo,
                &d.leg,
                leg_idx,
                true,
                d.calibrated_leg_notional_usd,
            )
            .unwrap_or(Decimal::ZERO);
        total_rate += (entry_r + exit_r) * d.leg_weight;
    }
    (total_rate * BPS_SCALE).max(Decimal::ZERO).round_dp(2)
}

/// 严格按交易规格步长向下对齐回测委托数量（绑定 `spec_provider` 时若低于 `min_qty` 或步长非法立即返回 `None`）。
fn quantize_replay_planned_leg(
    leg: &PlannedLeg,
    spec_provider: Option<&dyn crate::plugin::MarketSpecProvider>,
) -> Option<PlannedLeg> {
    if leg.quantity <= Decimal::ZERO {
        return None;
    }
    let spec = match spec_provider {
        Some(p) => {
            if let Some(s) = p.market_spec(leg.exchange, &leg.symbol, leg.instrument) {
                let valid = crate::plugin::validate_strict_market_spec(s)?;
                Some(valid)
            } else {
                None
            }
        }
        None => None,
    };
    let q = crate::plugin::quantize_leg_qty_floor(leg.quantity, spec);
    if q <= Decimal::ZERO {
        return None;
    }
    if let Some(s) = spec {
        if q < s.min_qty {
            return None;
        }
    }
    let mut out = leg.clone();
    out.quantity = q.normalize();
    Some(out)
}

/// 事前校验 `AccountPortfolio` 在并发双腿/单腿建仓前是否具备足额现货基础币、现货计价币及永续可用保证金（不足时严格拒单）。
fn check_replay_portfolio_entry_sufficiency(
    portfolio: &AccountPortfolio,
    fills: &[LegFillDetail],
    sys_cfg: &SystemConfig,
    algo: AlgorithmId,
    cost_ctx: ReplayCostContext<'_>,
) -> bool {
    let mut spot_demands: HashMap<(ExchangeId, String), Decimal> = HashMap::new();
    let mut perp_margin_demands: HashMap<(ExchangeId, String), Decimal> = HashMap::new();

    for (leg_idx, d) in fills.iter().enumerate() {
        let Some((base, quote)) = split_symbol(&d.leg.symbol) else {
            return false;
        };
        let base_up = base.trim().to_uppercase();
        let quote_up = quote.trim().to_uppercase();
        match d.leg.instrument {
            InstrumentType::Spot => {
                let eff_quote = if d.leg.exchange == ExchangeId::Hyperliquid && quote_up == "USDT" {
                    "USDC".to_string()
                } else {
                    quote_up
                };
                match d.leg.side {
                    Side::Buy => {
                        let quote_spent = d.leg.quantity * d.fill_price_native;
                        *spot_demands
                            .entry((d.leg.exchange, eff_quote))
                            .or_insert(Decimal::ZERO) += quote_spent;
                    }
                    Side::Sell => {
                        *spot_demands
                            .entry((d.leg.exchange, base_up))
                            .or_insert(Decimal::ZERO) += d.leg.quantity;
                    }
                }
            }
            InstrumentType::Perp => {
                let settle = if d.leg.exchange == ExchangeId::Hyperliquid {
                    "USDC".to_string()
                } else {
                    quote_up
                };
                let fee_rate = cost_ctx
                    .leg_friction_rate(
                        sys_cfg,
                        algo,
                        &d.leg,
                        leg_idx,
                        false,
                        d.calibrated_leg_notional_usd,
                    )
                    .unwrap_or(Decimal::ZERO);
                let quote_qty = d.leg.quantity * d.fill_price_native;
                let req_margin_native =
                    (quote_qty / REPLAY_DEFAULT_PERP_LEVERAGE) + (quote_qty * fee_rate);
                *perp_margin_demands
                    .entry((d.leg.exchange, settle))
                    .or_insert(Decimal::ZERO) += req_margin_native;
            }
        }
    }

    for ((ex, asset), req_amt) in &spot_demands {
        if portfolio.available_spot_balance_for_account("", *ex, asset) < *req_amt {
            return false;
        }
    }
    for ((ex, settle_asset), req_margin) in &perp_margin_demands {
        // 同所同时存在现货买单与永续开仓（如期现套利 Spot Buy + Perp Sell）时合并核验同一稳定币池可用额
        let co_spot_demand = spot_demands
            .get(&(*ex, settle_asset.clone()))
            .copied()
            .unwrap_or(Decimal::ZERO);
        let avail_col = portfolio.available_perp_collateral_for_account("", *ex, settle_asset);
        if avail_col < (*req_margin + co_spot_demand) {
            return false;
        }
    }
    true
}

/// 将单腿真实成交应用至 `AccountPortfolio`（同步更新现货基础币/计价币余额、现货买单基础币手续费扣减、永续已用保证金、方向头寸及已实现盈亏，显式传递 `quote_fx` 确保 `ETH/BTC` 等非 USD 计价币精确折算）。
fn commit_replay_fill_to_portfolio(
    portfolio: &AccountPortfolio,
    leg: &PlannedLeg,
    fill_price_native: Decimal,
    quote_fx: Decimal,
    fee_rate: Decimal,
) {
    let quote_qty = leg.quantity * fill_price_native;
    let clean_rate = fee_rate.max(Decimal::ZERO);
    let safe_fx = quote_fx.max(dec!(0.00000001));
    let (fee_usd, fee_in_base_qty) = match (leg.instrument, leg.side) {
        (InstrumentType::Spot, Side::Buy) => (Decimal::ZERO, leg.quantity * clean_rate),
        _ => (quote_qty * safe_fx * clean_rate, Decimal::ZERO),
    };
    portfolio.apply_account_fill_with_leverage_and_fx(
        None,
        leg.exchange,
        &leg.symbol,
        leg.instrument,
        leg.side,
        leg.quantity,
        fill_price_native,
        fee_usd,
        fee_in_base_qty,
        REPLAY_DEFAULT_PERP_LEVERAGE,
        Some(safe_fx),
    );
}

/// 针对三腿顺序现货三角闭环执行逐步库存校验与真实 `AccountPortfolio` 扣减/入账（首腿余额不足直接拒单返回 `false`）。
fn commit_sequential_three_leg_cycle_to_portfolio(
    portfolio: &AccountPortfolio,
    filled_legs: &[LegFillDetail],
    sys_cfg: &SystemConfig,
    cost_ctx: ReplayCostContext<'_>,
    algo: AlgorithmId,
) -> bool {
    let Some(first) = filled_legs.first() else {
        return false;
    };
    let Some((first_base, first_quote)) = split_symbol(&first.leg.symbol) else {
        return false;
    };
    match first.leg.side {
        Side::Buy => {
            let needed_quote = first.leg.quantity * first.fill_price_native;
            if portfolio.available_spot_balance_for_account("", first.leg.exchange, first_quote)
                < needed_quote
            {
                return false;
            }
        }
        Side::Sell => {
            if portfolio.available_spot_balance_for_account("", first.leg.exchange, first_base)
                < first.leg.quantity
            {
                return false;
            }
        }
    }
    // 预演校验三跳串行资产传递绝不透支任一中间币余额
    let mut sim_balances: HashMap<(ExchangeId, String), Decimal> = HashMap::new();
    for (idx, d) in filled_legs.iter().enumerate() {
        let Some((b, q)) = split_symbol(&d.leg.symbol) else {
            return false;
        };
        let b_up = b.trim().to_uppercase();
        let q_up = q.trim().to_uppercase();
        for asset in [&b_up, &q_up] {
            sim_balances
                .entry((d.leg.exchange, asset.clone()))
                .or_insert_with(|| portfolio.spot_balance(d.leg.exchange, asset));
        }
        let fee_rate = cost_ctx
            .leg_friction_rate(
                sys_cfg,
                algo,
                &d.leg,
                idx,
                false,
                d.calibrated_leg_notional_usd,
            )
            .unwrap_or(Decimal::ZERO)
            .max(Decimal::ZERO);
        match d.leg.side {
            Side::Buy => {
                let spend_q = d.leg.quantity * d.fill_price_native;
                let cur_q = sim_balances
                    .get_mut(&(d.leg.exchange, q_up))
                    .expect("seeded");
                if *cur_q + dec!(0.00000001) < spend_q {
                    return false;
                }
                *cur_q = (*cur_q - spend_q).max(Decimal::ZERO);
                let net_b = d.leg.quantity * (Decimal::ONE - fee_rate).max(Decimal::ZERO);
                *sim_balances
                    .get_mut(&(d.leg.exchange, b_up))
                    .expect("seeded") += net_b;
            }
            Side::Sell => {
                let cur_b = sim_balances
                    .get_mut(&(d.leg.exchange, b_up))
                    .expect("seeded");
                if *cur_b + dec!(0.00000001) < d.leg.quantity {
                    return false;
                }
                *cur_b = (*cur_b - d.leg.quantity).max(Decimal::ZERO);
                let net_q = d.leg.quantity
                    * d.fill_price_native
                    * (Decimal::ONE - fee_rate).max(Decimal::ZERO);
                *sim_balances
                    .get_mut(&(d.leg.exchange, q_up))
                    .expect("seeded") += net_q;
            }
        }
    }

    for (idx, d) in filled_legs.iter().enumerate() {
        let fee_rate = cost_ctx
            .leg_friction_rate(
                sys_cfg,
                algo,
                &d.leg,
                idx,
                false,
                d.calibrated_leg_notional_usd,
            )
            .unwrap_or(Decimal::ZERO);
        commit_replay_fill_to_portfolio(
            portfolio,
            &d.leg,
            d.fill_price_native,
            d.quote_fx,
            fee_rate,
        );
    }
    true
}

/// 将永续离散资金费结算现金流同步记入 `AccountPortfolio` 对应交易所结算稳定币余额。
fn apply_funding_cashflow_to_portfolio(
    portfolio: &AccountPortfolio,
    exchange: ExchangeId,
    symbol: &str,
    signed_cf_usd: Decimal,
    quote_fx: Decimal,
) {
    if signed_cf_usd.is_zero() {
        return;
    }
    let settle_asset = if exchange == ExchangeId::Hyperliquid {
        "USDC"
    } else {
        split_symbol(symbol)
            .map(|(_, q)| q)
            .unwrap_or("USDT")
    };
    let fx = quote_fx.max(dec!(0.0001));
    let native_delta = signed_cf_usd / fx;
    let cur = portfolio.spot_balance(exchange, settle_asset);
    portfolio.set_spot_balance(exchange, settle_asset, (cur + native_delta).max(Decimal::ZERO));
}

/// 在延迟帧执行建仓撮合：原子无持仓策略当帧结算，生命周期头寸策略打开 `ActiveReplayPosition`，全程驱动 `AccountPortfolio` 资金与库存守恒。
#[allow(clippy::too_many_arguments)]
fn dispatch_replay_opportunity_entry(
    opp: &ArbitrageOpportunity,
    algo: AlgorithmId,
    signal_ts_ms: i64,
    network_latency_ms: u64,
    store: &MarketStore,
    sys_cfg: &SystemConfig,
    cost_ctx: ReplayCostContext<'_>,
    spec_provider: Option<&dyn crate::plugin::MarketSpecProvider>,
    portfolio: &AccountPortfolio,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &FrameBookWindow<'_>,
    exec_frame_idx: usize,
    active_positions: &mut Vec<ActiveReplayPosition>,
    acc: &mut ReplayDecimalAccumulator,
    cooldown_until_ms: &mut i64,
) {
    let exec_ts = frames[exec_frame_idx].0;
    let lifecycle = opp.effective_position_lifecycle();
    let entry_regime_tag =
        classify_replay_entry_regime(opp, &timeline_books[exec_frame_idx], exec_ts);
    let entry_signal_abs_bps = opp.raw_spread_bps.abs().round_dp(4);
    let entry_estimated_cost_bps = cost_ctx.estimate_opportunity_cost_bps(sys_cfg, algo, opp);
    let requested_notional_usd = opp.notional_usd.max(dec!(1)).round_dp(4);
    let opp_symbol = opp
        .legs
        .first()
        .map(|l| l.symbol.trim().to_ascii_uppercase())
        .unwrap_or_default();
    let mut opp_leg_symbols: Vec<String> = opp
        .legs
        .iter()
        .map(|l| l.symbol.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .collect();
    opp_leg_symbols.sort();
    opp_leg_symbols.dedup();
    let mut opp_venues: Vec<ExchangeId> = opp.legs.iter().map(|l| l.exchange).collect();
    opp_venues.sort();
    opp_venues.dedup();

    if lifecycle == PositionLifecycle::None {
        let (outcome, done_ts) = simulate_atomic_opportunity_entry(
            opp,
            algo,
            signal_ts_ms,
            network_latency_ms,
            store,
            sys_cfg,
            cost_ctx,
            spec_provider,
            portfolio,
            frames,
            timeline_books,
            exec_frame_idx,
        );
        if let DelayedExecutionOutcome::Executed {
            gross_pnl_usd,
            fees_usd,
        } = &outcome
        {
            acc.record_trade_sample(ReplayTradeSample {
                symbol: opp_symbol,
                leg_symbols: opp_leg_symbols,
                venues: opp_venues,
                regime_tag: entry_regime_tag,
                signal_abs_bps: entry_signal_abs_bps,
                notional_usd: requested_notional_usd,
                requested_notional_usd,
                entry_estimated_cost_bps,
                gross_pnl_usd: gross_pnl_usd.round_dp(4),
                net_pnl_usd: (*gross_pnl_usd - *fees_usd).round_dp(4),
                entry_ts_ms: exec_ts,
                exit_ts_ms: done_ts,
            });
        }
        acc.record_execution_outcome(outcome);
        *cooldown_until_ms = done_ts.saturating_add(REPLAY_SIGNAL_COOLDOWN_MS);
        return;
    }

    let entry_res = simulate_lifecycle_opportunity_entry(
        opp,
        algo,
        signal_ts_ms,
        network_latency_ms,
        store,
        sys_cfg,
        cost_ctx,
        spec_provider,
        portfolio,
        frames,
        timeline_books,
        exec_frame_idx,
    );
    match entry_res {
        LifecycleEntryResult::Missed => {
            acc.record_execution_outcome(DelayedExecutionOutcome::AllLegsMissedByLatency);
        }
        LifecycleEntryResult::BrokenHedge(outcome, done_ts) => {
            if let DelayedExecutionOutcome::Executed {
                gross_pnl_usd,
                fees_usd,
            } = &outcome
            {
                acc.record_trade_sample(ReplayTradeSample {
                    symbol: opp_symbol,
                    leg_symbols: opp_leg_symbols,
                    venues: opp_venues,
                    regime_tag: entry_regime_tag,
                    signal_abs_bps: entry_signal_abs_bps,
                    notional_usd: requested_notional_usd,
                    requested_notional_usd,
                    entry_estimated_cost_bps,
                    gross_pnl_usd: gross_pnl_usd.round_dp(4),
                    net_pnl_usd: (*gross_pnl_usd - *fees_usd).round_dp(4),
                    entry_ts_ms: exec_ts,
                    exit_ts_ms: done_ts,
                });
            }
            acc.record_execution_outcome(outcome);
            *cooldown_until_ms = done_ts.saturating_add(REPLAY_SIGNAL_COOLDOWN_MS);
        }
        LifecycleEntryResult::Opened {
            fill_frame_idx,
            filled_legs,
        } => {
            let fill_ts = frames[fill_frame_idx].0;
            let trade_notional_usd =
                compute_economic_trade_notional_usd(lifecycle, &filled_legs, opp.notional_usd);
            let mut venues: Vec<ExchangeId> = filled_legs.iter().map(|d| d.leg.exchange).collect();
            venues.sort();
            venues.dedup();
            let fill_regime_tag =
                classify_replay_entry_regime(opp, &timeline_books[fill_frame_idx], fill_ts);
            let eff_regime_tag = if !fill_regime_tag.is_empty() {
                fill_regime_tag
            } else {
                entry_regime_tag
            };
            let entry_basis_bps = if lifecycle == PositionLifecycle::Hedged {
                compute_hedged_basis_bps_from_fills(&filled_legs)
            } else {
                Decimal::ZERO
            };
            let rt_fees_bps =
                compute_cost_ctx_round_trip_bps_for_fills(sys_cfg, cost_ctx, algo, &filled_legs);
            let mut exit_plan = opp
                .exit_plan
                .clone()
                .or_else(|| {
                    let basis_arg = (lifecycle == PositionLifecycle::Hedged)
                        .then_some(entry_basis_bps)
                        .or(Some(opp.raw_spread_bps));
                    ExitPlan::derive_for_opportunity(
                        algo,
                        opp.effective_ranking_bps(),
                        basis_arg,
                        rt_fees_bps,
                    )
                })
                .unwrap_or(ExitPlan {
                    lifecycle,
                    max_hold_ms: 900_000,
                    net_take_profit_bps: Some(dec!(12.0)),
                    net_stop_loss_bps: Some(-dec!(20.0)),
                    target_exit_basis_bps: None,
                    max_adverse_basis_widening_bps: Some(dec!(45.0)),
                    trailing_activation_net_bps: None,
                    trailing_retrace_bps: None,
                    round_trip_fee_bps: rt_fees_bps,
                    normal_exit_collar_bps: dec!(25.0),
                });
            exit_plan.round_trip_fee_bps = rt_fees_bps;
            let symbol = filled_legs
                .first()
                .map(|d| d.leg.symbol.clone())
                .unwrap_or_default();
            let mut next_funding_boundary_by_leg = HashMap::new();
            let mut pending_funding_rate_by_leg = HashMap::new();
            for d in &filled_legs {
                if d.leg.instrument != InstrumentType::Perp {
                    continue;
                }
                let interval_ms = i64::from(
                    store
                        .funding_interval_hours(d.leg.exchange, &d.leg.symbol)
                        .max(1),
                ) * 3_600_000;
                let (next_boundary, init_rate) = store
                    .get_funding(d.leg.exchange, &d.leg.symbol)
                    .map(|tick| {
                        let mut nft = tick.next_funding_time_ms;
                        if nft <= 0 {
                            (next_canonical_settlement_ms(fill_ts, interval_ms), tick.funding_rate)
                        } else {
                            while nft <= fill_ts {
                                nft = nft.saturating_add(interval_ms);
                            }
                            (nft, tick.funding_rate)
                        }
                    })
                    .unwrap_or_else(|| {
                        (next_canonical_settlement_ms(fill_ts, interval_ms), Decimal::ZERO)
                    });
                let key = (d.leg.exchange, d.leg.symbol.clone());
                next_funding_boundary_by_leg.insert(key.clone(), next_boundary);
                pending_funding_rate_by_leg.insert(key, init_rate);
            }
            for (leg_idx, d) in filled_legs.iter().enumerate() {
                let fee_rate = cost_ctx
                    .leg_friction_rate(
                        sys_cfg,
                        algo,
                        &d.leg,
                        leg_idx,
                        false,
                        d.calibrated_leg_notional_usd,
                    )
                    .unwrap_or(Decimal::ZERO);
                commit_replay_fill_to_portfolio(
                    portfolio,
                    &d.leg,
                    d.fill_price_native,
                    d.quote_fx,
                    fee_rate,
                );
            }
            active_positions.push(ActiveReplayPosition {
                algo,
                lifecycle,
                route_key: opp.route_key.clone(),
                symbol,
                venues,
                entry_regime_tag: eff_regime_tag,
                entry_signal_abs_bps,
                opened_at_ms: fill_ts,
                trade_notional_usd,
                calibrated_notional_usd: opp.notional_usd,
                entry_estimated_cost_bps,
                entry_basis_bps,
                exit_plan,
                legs: filled_legs,
                peak_net_bps: Decimal::ZERO,
                accrued_funding_usd: Decimal::ZERO,
                next_funding_boundary_by_leg,
                pending_funding_rate_by_leg,
            });
            *cooldown_until_ms = fill_ts.saturating_add(REPLAY_SIGNAL_COOLDOWN_MS);
        }
    }
}

enum LifecycleEntryResult {
    Missed,
    BrokenHedge(DelayedExecutionOutcome, i64),
    Opened {
        fill_frame_idx: usize,
        filled_legs: Vec<LegFillDetail>,
    },
}

#[allow(clippy::too_many_arguments)]
fn simulate_atomic_opportunity_entry(
    opp: &ArbitrageOpportunity,
    algo: AlgorithmId,
    signal_ts_ms: i64,
    network_latency_ms: u64,
    store: &MarketStore,
    sys_cfg: &SystemConfig,
    cost_ctx: ReplayCostContext<'_>,
    spec_provider: Option<&dyn crate::plugin::MarketSpecProvider>,
    portfolio: &AccountPortfolio,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &FrameBookWindow<'_>,
    exec_frame_idx: usize,
) -> (DelayedExecutionOutcome, i64) {
    let mut latest_exec_idx = exec_frame_idx;
    let mut latest_exec_ts = frames[exec_frame_idx].0;
    let collar_bps = compute_tight_entry_ioc_collar_bps(opp.effective_ranking_bps(), network_latency_ms);
    let mut quantized_legs = Vec::with_capacity(opp.legs.len());
    for leg in &opp.legs {
        let Some(ql) = quantize_replay_planned_leg(leg, spec_provider) else {
            return (DelayedExecutionOutcome::AllLegsMissedByLatency, latest_exec_ts);
        };
        quantized_legs.push(ql);
    }

    let leg_sizing = resolve_opportunity_leg_cost_sizing(opp);
    // 事前粗检验当前账户余额是否足以支撑本次原子委托（单边现货库存耗尽后直接拒单，绝不无限透支或制造无谓跛脚单）
    let is_three_leg_cycle = matches!(
        algo,
        AlgorithmId::AutoGraphTriangular | AlgorithmId::StablecoinBridgeFx
    ) && quantized_legs.len() == 3;
    if is_three_leg_cycle {
        let first = &quantized_legs[0];
        let Some((b, q)) = split_symbol(&first.symbol) else {
            return (DelayedExecutionOutcome::AllLegsMissedByLatency, latest_exec_ts);
        };
        let has_start_balance = match first.side {
            Side::Buy => {
                portfolio.available_spot_balance_for_account("", first.exchange, q)
                    >= first.quantity * first.expected_price
            }
            Side::Sell => {
                portfolio.available_spot_balance_for_account("", first.exchange, b)
                    >= first.quantity
            }
        };
        if !has_start_balance {
            return (DelayedExecutionOutcome::AllLegsMissedByLatency, latest_exec_ts);
        }
    } else {
        let prelim_fills: Vec<LegFillDetail> = quantized_legs
            .iter()
            .enumerate()
            .map(|(idx, ql)| {
                let (w, leg_not) = leg_sizing[idx];
                LegFillDetail {
                    leg: ql.clone(),
                    fill_price_native: ql.expected_price,
                    quote_fx: Decimal::ONE,
                    entry_fee_usd: Decimal::ZERO,
                    leg_weight: w,
                    calibrated_leg_notional_usd: leg_not,
                }
            })
            .collect();
        if !check_replay_portfolio_entry_sufficiency(
            portfolio,
            &prelim_fills,
            sys_cfg,
            algo,
            cost_ctx,
        ) {
            return (DelayedExecutionOutcome::AllLegsMissedByLatency, latest_exec_ts);
        }
    }

    let mut filled_legs = Vec::with_capacity(quantized_legs.len());
    for (leg_idx, leg) in quantized_legs.iter().enumerate() {
        let (leg_weight, calibrated_leg_notional_usd) = leg_sizing[leg_idx];
        let Some((leg_frame_idx, book)) = resolve_causal_leg_exec_book(
            leg,
            signal_ts_ms,
            network_latency_ms,
            frames,
            timeline_books,
            exec_frame_idx,
            MAX_CAUSAL_EXEC_FRAME_GAP_MS,
        ) else {
            continue;
        };
        latest_exec_idx = latest_exec_idx.max(leg_frame_idx);
        latest_exec_ts = frames[latest_exec_idx].0;
        let leg_books = &timeline_books[leg_frame_idx];
        if let Some(fill_px) = try_fill_ioc_leg_with_collar(leg, book, collar_bps) {
            let Some(fx) = resolve_quote_usd_rate(&leg.symbol, leg.exchange, leg_books, store) else {
                return (DelayedExecutionOutcome::AllLegsMissedByLatency, latest_exec_ts);
            };
            let leg_notional = fill_px * leg.quantity * fx;
            let Some(fee_rate) = cost_ctx.leg_friction_rate(
                sys_cfg,
                algo,
                leg,
                leg_idx,
                false,
                calibrated_leg_notional_usd,
            ) else {
                return (DelayedExecutionOutcome::AllLegsMissedByLatency, latest_exec_ts);
            };
            let entry_fee_usd = leg_notional * fee_rate;
            filled_legs.push(LegFillDetail {
                leg: leg.clone(),
                fill_price_native: fill_px,
                quote_fx: fx,
                entry_fee_usd,
                leg_weight,
                calibrated_leg_notional_usd,
            });
        }
    }
    if filled_legs.is_empty() {
        return (DelayedExecutionOutcome::AllLegsMissedByLatency, latest_exec_ts);
    }
    let final_books = &timeline_books[latest_exec_idx];
    if filled_legs.len() < quantized_legs.len() {
        if !is_three_leg_cycle
            && !check_replay_portfolio_entry_sufficiency(
                portfolio,
                &filled_legs,
                sys_cfg,
                algo,
                cost_ctx,
            )
        {
            return (DelayedExecutionOutcome::AllLegsMissedByLatency, latest_exec_ts);
        }
        return (
            unwind_broken_hedge_immediately(
                &filled_legs,
                final_books,
                latest_exec_ts,
                portfolio,
                sys_cfg,
                cost_ctx,
                algo,
            ),
            latest_exec_ts,
        );
    }
    if is_three_leg_cycle {
        if !commit_sequential_three_leg_cycle_to_portfolio(
            portfolio,
            &filled_legs,
            sys_cfg,
            cost_ctx,
            algo,
        ) {
            return (DelayedExecutionOutcome::AllLegsMissedByLatency, latest_exec_ts);
        }
        let settled = settle_three_leg_spot_cycle(
            &filled_legs,
            sys_cfg,
            cost_ctx,
            algo,
        );
        return (settled, latest_exec_ts);
    }

    if !check_replay_portfolio_entry_sufficiency(
        portfolio,
        &filled_legs,
        sys_cfg,
        algo,
        cost_ctx,
    ) {
        return (DelayedExecutionOutcome::AllLegsMissedByLatency, latest_exec_ts);
    }
    for (leg_idx, d) in filled_legs.iter().enumerate() {
        let fee_rate = cost_ctx
            .leg_friction_rate(
                sys_cfg,
                algo,
                &d.leg,
                leg_idx,
                false,
                d.calibrated_leg_notional_usd,
            )
            .unwrap_or(Decimal::ZERO);
        commit_replay_fill_to_portfolio(
            portfolio,
            &d.leg,
            d.fill_price_native,
            d.quote_fx,
            fee_rate,
        );
    }
    (settle_one_way_spot_spatial(&filled_legs), latest_exec_ts)
}

#[allow(clippy::too_many_arguments)]
fn simulate_lifecycle_opportunity_entry(
    opp: &ArbitrageOpportunity,
    algo: AlgorithmId,
    signal_ts_ms: i64,
    network_latency_ms: u64,
    store: &MarketStore,
    sys_cfg: &SystemConfig,
    cost_ctx: ReplayCostContext<'_>,
    spec_provider: Option<&dyn crate::plugin::MarketSpecProvider>,
    portfolio: &AccountPortfolio,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &FrameBookWindow<'_>,
    exec_frame_idx: usize,
) -> LifecycleEntryResult {
    if opp.legs.is_empty() {
        return LifecycleEntryResult::Missed;
    }
    let leg_sizing = resolve_opportunity_leg_cost_sizing(opp);
    let mut quantized_legs = Vec::with_capacity(opp.legs.len());
    for leg in &opp.legs {
        let Some(ql) = quantize_replay_planned_leg(leg, spec_provider) else {
            return LifecycleEntryResult::Missed;
        };
        quantized_legs.push(ql);
    }
    let prelim_fills: Vec<LegFillDetail> = quantized_legs
        .iter()
        .enumerate()
        .map(|(idx, ql)| {
            let (w, leg_not) = leg_sizing[idx];
            LegFillDetail {
                leg: ql.clone(),
                fill_price_native: ql.expected_price,
                quote_fx: Decimal::ONE,
                entry_fee_usd: Decimal::ZERO,
                leg_weight: w,
                calibrated_leg_notional_usd: leg_not,
            }
        })
        .collect();
    if !check_replay_portfolio_entry_sufficiency(
        portfolio,
        &prelim_fills,
        sys_cfg,
        algo,
        cost_ctx,
    ) {
        return LifecycleEntryResult::Missed;
    }

    if algo.is_maker_first_hedge() && quantized_legs.len() == 2 {
        let maker_leg = &quantized_legs[0];
        let anchor_leg = &quantized_legs[1];
        let (w0, leg_not0) = leg_sizing[0];
        let (w1, leg_not1) = leg_sizing[1];
        if maker_leg.exchange == ExchangeId::Hyperliquid {
            return LifecycleEntryResult::Missed;
        }
        let maker_key =
            MarketKey::new(maker_leg.exchange, maker_leg.symbol.clone(), maker_leg.instrument);
        let anchor_key = MarketKey::new(
            anchor_leg.exchange,
            anchor_leg.symbol.clone(),
            anchor_leg.instrument,
        );
        // GTX 非交叉入簿校验（强制目标腿自身满足因果到达后盘口）
        let Some((maker_arrive_idx, entry_book)) = resolve_causal_leg_exec_book(
            maker_leg,
            signal_ts_ms,
            network_latency_ms,
            frames,
            timeline_books,
            exec_frame_idx,
            MAX_CAUSAL_EXEC_FRAME_GAP_MS,
        ) else {
            return LifecycleEntryResult::Missed;
        };
        let maker_arrive_ts = frames[maker_arrive_idx].0;
        let gtx_ok = match maker_leg.side {
            Side::Buy => entry_book
                .best_ask()
                .is_some_and(|a| a.price > maker_leg.expected_price),
            Side::Sell => entry_book
                .best_bid()
                .is_some_and(|b| b.price < maker_leg.expected_price),
        };
        if !gtx_ok {
            return LifecycleEntryResult::Missed;
        }
        let deadline_ts = maker_arrive_ts.saturating_add(REPLAY_MAKER_RESTING_WINDOW_MS);
        let Some(fill_frame_idx) = find_strict_maker_trade_through_frame(
            maker_leg,
            &maker_key,
            frames,
            timeline_books,
            maker_arrive_idx,
            deadline_ts,
        ) else {
            return LifecycleEntryResult::Missed;
        };
        let fill_ts = frames[fill_frame_idx].0;
        let fill_books = &timeline_books[fill_frame_idx];
        let Some(fx0) = resolve_quote_usd_rate(&maker_leg.symbol, maker_leg.exchange, fill_books, store) else {
            return LifecycleEntryResult::Missed;
        };
        let maker_notional = maker_leg.expected_price * maker_leg.quantity * fx0;
        let Some(maker_rate) =
            cost_ctx.leg_friction_rate(sys_cfg, algo, maker_leg, 0, false, leg_not0)
        else {
            return LifecycleEntryResult::Missed;
        };
        if cost_ctx
            .leg_friction_rate(sys_cfg, algo, maker_leg, 0, true, leg_not0)
            .is_none()
        {
            return LifecycleEntryResult::Missed;
        }
        let maker_fee = maker_notional * maker_rate;
        let maker_detail = LegFillDetail {
            leg: maker_leg.clone(),
            fill_price_native: maker_leg.expected_price,
            quote_fx: fx0,
            entry_fee_usd: maker_fee,
            leg_weight: w0,
            calibrated_leg_notional_usd: leg_not0,
        };
        let anchor_px_opt = get_fresh_causal_frame_book(fill_books, &anchor_key, fill_ts)
            .and_then(|ab| match anchor_leg.side {
                Side::Buy => ab.vwap_buy_base(anchor_leg.quantity).map(|f| f.avg_price),
                Side::Sell => ab.vwap_sell_base(anchor_leg.quantity).map(|f| f.avg_price),
            });
        let Some(anchor_px) = anchor_px_opt else {
            if !check_replay_portfolio_entry_sufficiency(
                portfolio,
                std::slice::from_ref(&maker_detail),
                sys_cfg,
                algo,
                cost_ctx,
            ) {
                return LifecycleEntryResult::Missed;
            }
            let broken = unwind_broken_hedge_immediately(
                &[maker_detail],
                fill_books,
                fill_ts,
                portfolio,
                sys_cfg,
                cost_ctx,
                algo,
            );
            return LifecycleEntryResult::BrokenHedge(broken, fill_ts);
        };
        let Some(fx1) = resolve_quote_usd_rate(&anchor_leg.symbol, anchor_leg.exchange, fill_books, store) else {
            return LifecycleEntryResult::Missed;
        };
        let anchor_notional = anchor_px * anchor_leg.quantity * fx1;
        let Some(anchor_rate) =
            cost_ctx.leg_friction_rate(sys_cfg, algo, anchor_leg, 1, false, leg_not1)
        else {
            return LifecycleEntryResult::Missed;
        };
        if cost_ctx
            .leg_friction_rate(sys_cfg, algo, anchor_leg, 1, true, leg_not1)
            .is_none()
        {
            return LifecycleEntryResult::Missed;
        }
        let anchor_fee = anchor_notional * anchor_rate;
        let both = vec![
            maker_detail,
            LegFillDetail {
                leg: anchor_leg.clone(),
                fill_price_native: anchor_px,
                quote_fx: fx1,
                entry_fee_usd: anchor_fee,
                leg_weight: w1,
                calibrated_leg_notional_usd: leg_not1,
            },
        ];
        if !check_replay_portfolio_entry_sufficiency(
            portfolio,
            &both,
            sys_cfg,
            algo,
            cost_ctx,
        ) {
            return LifecycleEntryResult::Missed;
        }
        return LifecycleEntryResult::Opened {
            fill_frame_idx,
            filled_legs: both,
        };
    }

    if algo.is_single_leg_passive_maker() && quantized_legs.len() == 1 {
        let maker_leg = &quantized_legs[0];
        let (w0, leg_not0) = leg_sizing[0];
        if maker_leg.exchange == ExchangeId::Hyperliquid {
            return LifecycleEntryResult::Missed;
        }
        let key =
            MarketKey::new(maker_leg.exchange, maker_leg.symbol.clone(), maker_leg.instrument);
        let Some((maker_arrive_idx, entry_book)) = resolve_causal_leg_exec_book(
            maker_leg,
            signal_ts_ms,
            network_latency_ms,
            frames,
            timeline_books,
            exec_frame_idx,
            MAX_CAUSAL_EXEC_FRAME_GAP_MS,
        ) else {
            return LifecycleEntryResult::Missed;
        };
        let maker_arrive_ts = frames[maker_arrive_idx].0;
        let rests_valid = match maker_leg.side {
            Side::Buy => entry_book
                .best_ask()
                .is_some_and(|a| a.price > maker_leg.expected_price),
            Side::Sell => entry_book
                .best_bid()
                .is_some_and(|b| b.price < maker_leg.expected_price),
        };
        if !rests_valid {
            return LifecycleEntryResult::Missed;
        }
        let deadline_ts = maker_arrive_ts.saturating_add(REPLAY_SINGLE_PASSIVE_RESTING_WINDOW_MS);
        let Some(fill_frame_idx) = find_strict_maker_trade_through_frame(
            maker_leg,
            &key,
            frames,
            timeline_books,
            maker_arrive_idx,
            deadline_ts,
        ) else {
            return LifecycleEntryResult::Missed;
        };
        let fill_books = &timeline_books[fill_frame_idx];
        let Some(fx) = resolve_quote_usd_rate(&maker_leg.symbol, maker_leg.exchange, fill_books, store) else {
            return LifecycleEntryResult::Missed;
        };
        let maker_notional = maker_leg.expected_price * maker_leg.quantity * fx;
        let Some(maker_rate) =
            cost_ctx.leg_friction_rate(sys_cfg, algo, maker_leg, 0, false, leg_not0)
        else {
            return LifecycleEntryResult::Missed;
        };
        if cost_ctx
            .leg_friction_rate(sys_cfg, algo, maker_leg, 0, true, leg_not0)
            .is_none()
        {
            return LifecycleEntryResult::Missed;
        }
        let maker_fee = maker_notional * maker_rate;
        let fills = vec![LegFillDetail {
            leg: maker_leg.clone(),
            fill_price_native: maker_leg.expected_price,
            quote_fx: fx,
            entry_fee_usd: maker_fee,
            leg_weight: w0,
            calibrated_leg_notional_usd: leg_not0,
        }];
        if !check_replay_portfolio_entry_sufficiency(
            portfolio,
            &fills,
            sys_cfg,
            algo,
            cost_ctx,
        ) {
            return LifecycleEntryResult::Missed;
        }
        return LifecycleEntryResult::Opened {
            fill_frame_idx,
            filled_legs: fills,
        };
    }

    let collar_bps = compute_tight_entry_ioc_collar_bps(opp.effective_ranking_bps(), network_latency_ms);
    let mut latest_exec_idx = exec_frame_idx;
    let mut filled_legs = Vec::with_capacity(quantized_legs.len());
    for (leg_idx, leg) in quantized_legs.iter().enumerate() {
        let (leg_weight, calibrated_leg_notional_usd) = leg_sizing[leg_idx];
        let Some((leg_frame_idx, book)) = resolve_causal_leg_exec_book(
            leg,
            signal_ts_ms,
            network_latency_ms,
            frames,
            timeline_books,
            exec_frame_idx,
            MAX_CAUSAL_EXEC_FRAME_GAP_MS,
        ) else {
            continue;
        };
        latest_exec_idx = latest_exec_idx.max(leg_frame_idx);
        let leg_books = &timeline_books[leg_frame_idx];
        if let Some(fill_px) = try_fill_ioc_leg_with_collar(leg, book, collar_bps) {
            let Some(fx) = resolve_quote_usd_rate(&leg.symbol, leg.exchange, leg_books, store) else {
                return LifecycleEntryResult::Missed;
            };
            let leg_notional = fill_px * leg.quantity * fx;
            let Some(fee_rate) = cost_ctx.leg_friction_rate(
                sys_cfg,
                algo,
                leg,
                leg_idx,
                false,
                calibrated_leg_notional_usd,
            ) else {
                return LifecycleEntryResult::Missed;
            };
            if cost_ctx
                .leg_friction_rate(
                    sys_cfg,
                    algo,
                    leg,
                    leg_idx,
                    true,
                    calibrated_leg_notional_usd,
                )
                .is_none()
            {
                return LifecycleEntryResult::Missed;
            }
            let entry_fee_usd = leg_notional * fee_rate;
            filled_legs.push(LegFillDetail {
                leg: leg.clone(),
                fill_price_native: fill_px,
                quote_fx: fx,
                entry_fee_usd,
                leg_weight,
                calibrated_leg_notional_usd,
            });
        }
    }
    if filled_legs.is_empty() {
        return LifecycleEntryResult::Missed;
    }
    let final_ts = frames[latest_exec_idx].0;
    let final_books = &timeline_books[latest_exec_idx];
    if filled_legs.len() < quantized_legs.len() {
        if !check_replay_portfolio_entry_sufficiency(
            portfolio,
            &filled_legs,
            sys_cfg,
            algo,
            cost_ctx,
        ) {
            return LifecycleEntryResult::Missed;
        }
        let broken = unwind_broken_hedge_immediately(
            &filled_legs,
            final_books,
            final_ts,
            portfolio,
            sys_cfg,
            cost_ctx,
            algo,
        );
        return LifecycleEntryResult::BrokenHedge(broken, final_ts);
    }
    if !check_replay_portfolio_entry_sufficiency(
        portfolio,
        &filled_legs,
        sys_cfg,
        algo,
        cost_ctx,
    ) {
        return LifecycleEntryResult::Missed;
    }
    LifecycleEntryResult::Opened {
        fill_frame_idx: latest_exec_idx,
        filled_legs,
    }
}

/// 在延迟盘口上按紧入场 IOC 护栏校验可成交性（与 `ExecutionCoordinator` 严格同源，P0 #4/#5）。
fn try_fill_ioc_leg_with_collar(
    leg: &PlannedLeg,
    book: &OrderBookSnapshot,
    collar_bps: Decimal,
) -> Option<Decimal> {
    if leg.quantity <= Decimal::ZERO || leg.expected_price <= Decimal::ZERO {
        return None;
    }
    let mult = collar_bps.max(Decimal::ZERO) / BPS_SCALE;
    match leg.side {
        Side::Buy => {
            let fill = book.vwap_buy_base(leg.quantity)?;
            let max_px = leg.expected_price * (Decimal::ONE + mult);
            (fill.worst_price <= max_px).then_some(fill.avg_price)
        }
        Side::Sell => {
            let fill = book.vwap_sell_base(leg.quantity)?;
            let min_px = leg.expected_price * (Decimal::ONE - mult);
            (fill.worst_price >= min_px).then_some(fill.avg_price)
        }
    }
}

/// 在当前帧推进所有活跃回测头寸：离散资金费结算 + 复用唯一 `ExitPlan` 净收益屏障判断退出 + 末帧强平（P0 #5）。
#[allow(clippy::too_many_arguments)]
fn advance_active_replay_positions(
    active_positions: &mut Vec<ActiveReplayPosition>,
    cur_books: &HashMap<MarketKey, Arc<OrderBookSnapshot>>,
    store: &MarketStore,
    sys_cfg: &SystemConfig,
    cost_ctx: ReplayCostContext<'_>,
    portfolio: &AccountPortfolio,
    now_ms: i64,
    is_last_frame: bool,
    acc: &mut ReplayDecimalAccumulator,
) {
    let mut still_open = Vec::with_capacity(active_positions.len());
    for mut pos in active_positions.drain(..) {
        // 1. 仅在跨过真实离散结算边界（优先采用行情 `next_funding_time_ms`）时幂等计息
        for d in &pos.legs {
            if d.leg.instrument != InstrumentType::Perp {
                continue;
            }
            let Some(tick) = store.get_funding(d.leg.exchange, &d.leg.symbol) else {
                continue;
            };
            let interval_ms = i64::from(
                store
                    .funding_interval_hours(d.leg.exchange, &d.leg.symbol)
                    .max(1),
            ) * 3_600_000;
            let leg_key = (d.leg.exchange, d.leg.symbol.clone());
            let next_boundary = pos
                .next_funding_boundary_by_leg
                .entry(leg_key.clone())
                .or_insert_with(|| next_canonical_settlement_ms(pos.opened_at_ms, interval_ms));
            if now_ms < *next_boundary {
                // 结算前持续刷新当期锁定费率
                pos.pending_funding_rate_by_leg
                    .insert(leg_key, tick.funding_rate);
            } else {
                let settled_rate = pos
                    .pending_funding_rate_by_leg
                    .get(&leg_key)
                    .copied()
                    .filter(|r| !r.is_zero())
                    .unwrap_or(tick.funding_rate);
                while now_ms >= *next_boundary {
                    let notional_usd = d.fill_price_native * d.leg.quantity * d.quote_fx;
                    let signed_cf = match d.leg.side {
                        Side::Sell => notional_usd * settled_rate,
                        Side::Buy => -notional_usd * settled_rate,
                    };
                    pos.accrued_funding_usd += signed_cf;
                    apply_funding_cashflow_to_portfolio(
                        portfolio,
                        d.leg.exchange,
                        &d.leg.symbol,
                        signed_cf,
                        d.quote_fx,
                    );
                    *next_boundary = next_boundary.saturating_add(interval_ms);
                }
                pos.pending_funding_rate_by_leg
                    .insert(leg_key, tick.funding_rate);
            }
        }

        // 2. 按当前帧 5 秒新鲜度因果盘口评估净盈亏与退出屏障：
        //    中间帧若任一持仓腿盘口已断流过期（> 5,000ms），严禁在死盘口上伪造平仓成交，保留持仓等待新鲜盘口或末帧保守清算。
        let markout_opt = evaluate_position_markout_usd(
            &pos,
            cur_books,
            now_ms,
            !is_last_frame,
            sys_cfg,
            cost_ctx,
        );
        let Some((price_pnl_usd, entry_fees_usd, est_exit_fees_usd, leg_exit_fills)) = markout_opt
        else {
            if !is_last_frame {
                still_open.push(pos);
                continue;
            }
            for (leg_idx, d) in pos.legs.iter().enumerate() {
                let exit_rate = cost_ctx
                    .leg_friction_rate(
                        sys_cfg,
                        pos.algo,
                        &d.leg,
                        leg_idx,
                        true,
                        d.calibrated_leg_notional_usd,
                    )
                    .unwrap_or(Decimal::ZERO);
                let mut close_leg = d.leg.clone();
                close_leg.side = d.leg.side.opposite();
                commit_replay_fill_to_portfolio(
                    portfolio,
                    &close_leg,
                    d.fill_price_native,
                    d.quote_fx,
                    exit_rate,
                );
            }
            acc.record_execution_outcome(DelayedExecutionOutcome::AllLegsMissedByLatency);
            continue;
        };
        let denom_notional_usd = pos.trade_notional_usd.max(dec!(1));
        let gross_bps = ((price_pnl_usd + pos.accrued_funding_usd) / denom_notional_usd) * BPS_SCALE;
        let net_pnl_usd =
            price_pnl_usd + pos.accrued_funding_usd - entry_fees_usd - est_exit_fees_usd;
        let net_bps = (net_pnl_usd / denom_notional_usd) * BPS_SCALE;
        if net_bps > pos.peak_net_bps {
            pos.peak_net_bps = net_bps;
        }
        let held_ms = now_ms.saturating_sub(pos.opened_at_ms).max(0);

        let should_exit = if is_last_frame {
            true
        } else {
            match pos.lifecycle {
                PositionLifecycle::Directional | PositionLifecycle::Pair => pos
                    .exit_plan
                    .evaluate_directional_net_barrier(gross_bps, pos.peak_net_bps, held_ms)
                    .is_some(),
                PositionLifecycle::Hedged => compute_hedged_exec_basis_bps_from_markout(
                    &pos.legs,
                    &leg_exit_fills,
                )
                .map_or_else(
                    || pos.exit_plan.max_hold_ms > 0 && held_ms >= pos.exit_plan.max_hold_ms,
                    |current_exec_basis_bps| {
                        pos.exit_plan
                            .evaluate_hedged_spread_barrier(
                                pos.entry_basis_bps,
                                current_exec_basis_bps,
                                held_ms,
                                true,
                            )
                            .is_some()
                    },
                ),
                PositionLifecycle::None => true,
            }
        };

        if should_exit {
            for (d, (exit_px, exit_rate)) in pos.legs.iter().zip(leg_exit_fills.iter()) {
                let mut close_leg = d.leg.clone();
                close_leg.side = d.leg.side.opposite();
                commit_replay_fill_to_portfolio(
                    portfolio,
                    &close_leg,
                    *exit_px,
                    d.quote_fx,
                    *exit_rate,
                );
            }
            let total_fees = entry_fees_usd + est_exit_fees_usd;
            let gross_usd = price_pnl_usd + pos.accrued_funding_usd;
            let net_usd = gross_usd - total_fees;
            let mut pos_leg_symbols: Vec<String> = pos
                .legs
                .iter()
                .map(|d| d.leg.symbol.trim().to_ascii_uppercase())
                .filter(|s| !s.is_empty())
                .collect();
            pos_leg_symbols.sort();
            pos_leg_symbols.dedup();
            acc.record_trade_sample(ReplayTradeSample {
                symbol: pos.symbol.trim().to_ascii_uppercase(),
                leg_symbols: pos_leg_symbols,
                venues: pos.venues.clone(),
                regime_tag: pos.entry_regime_tag.clone(),
                signal_abs_bps: pos.entry_signal_abs_bps,
                notional_usd: pos.trade_notional_usd.max(dec!(1)).round_dp(4),
                requested_notional_usd: pos.calibrated_notional_usd.max(dec!(1)).round_dp(4),
                entry_estimated_cost_bps: pos.entry_estimated_cost_bps,
                gross_pnl_usd: gross_usd.round_dp(4),
                net_pnl_usd: net_usd.round_dp(4),
                entry_ts_ms: pos.opened_at_ms,
                exit_ts_ms: now_ms,
            });
            acc.record_execution_outcome_attributed(
                price_pnl_usd,
                pos.accrued_funding_usd,
                total_fees,
            );
        } else {
            still_open.push(pos);
        }
    }
    *active_positions = still_open;
}

type PositionMarkoutEvaluation = (Decimal, Decimal, Decimal, Vec<(Decimal, Decimal)>);

fn evaluate_position_markout_usd(
    pos: &ActiveReplayPosition,
    cur_books: &HashMap<MarketKey, Arc<OrderBookSnapshot>>,
    ref_now_ms: i64,
    require_fresh_book: bool,
    sys_cfg: &SystemConfig,
    cost_ctx: ReplayCostContext<'_>,
) -> Option<PositionMarkoutEvaluation> {
    let mut price_pnl_usd = Decimal::ZERO;
    let mut entry_fees_usd = Decimal::ZERO;
    let mut exit_fees_usd = Decimal::ZERO;
    let mut leg_exit_fills = Vec::with_capacity(pos.legs.len());
    for (leg_idx, d) in pos.legs.iter().enumerate() {
        let key = MarketKey::new(d.leg.exchange, d.leg.symbol.clone(), d.leg.instrument);
        let exit_side = d.leg.side.opposite();
        let fresh_book = get_fresh_causal_frame_book(cur_books, &key, ref_now_ms);
        if require_fresh_book && fresh_book.is_none() {
            return None;
        }
        let fallback_adverse_px = match exit_side {
            Side::Buy => d.fill_price_native * dec!(1.0020),
            Side::Sell => d.fill_price_native * dec!(0.9980),
        };
        let exit_px = fresh_book
            .and_then(|b| pessimistic_market_sweep_price(b, exit_side, d.leg.quantity))
            .unwrap_or(fallback_adverse_px);
        let leg_pnl = match d.leg.side {
            Side::Buy => (exit_px - d.fill_price_native) * d.leg.quantity * d.quote_fx,
            Side::Sell => (d.fill_price_native - exit_px) * d.leg.quantity * d.quote_fx,
        };
        let exit_notional = exit_px * d.leg.quantity * d.quote_fx;
        let exit_rate = cost_ctx.leg_friction_rate(
            sys_cfg,
            pos.algo,
            &d.leg,
            leg_idx,
            true,
            d.calibrated_leg_notional_usd,
        )?;
        let exit_fee = exit_notional * exit_rate;
        price_pnl_usd += leg_pnl;
        entry_fees_usd += d.entry_fee_usd;
        exit_fees_usd += exit_fee;
        leg_exit_fills.push((exit_px, exit_rate));
    }
    Some((price_pnl_usd, entry_fees_usd, exit_fees_usd, leg_exit_fills))
}

fn compute_active_positions_mtm_usd(
    active_positions: &[ActiveReplayPosition],
    cur_books: &HashMap<MarketKey, Arc<OrderBookSnapshot>>,
    ref_now_ms: i64,
    sys_cfg: &SystemConfig,
    cost_ctx: ReplayCostContext<'_>,
) -> Decimal {
    let mut total = Decimal::ZERO;
    for pos in active_positions {
        if let Some((price_pnl, entry_fees, exit_fees, _)) =
            evaluate_position_markout_usd(pos, cur_books, ref_now_ms, false, sys_cfg, cost_ctx)
        {
            total += price_pnl + pos.accrued_funding_usd - entry_fees - exit_fees;
        }
    }
    total
}

/// 在被动挂单驻留窗口 `[exec_frame_idx + 1, deadline_ts]` 内检索严格击穿（Trade-Through）的真实新鲜成交帧，并校验盘口深度满足挂单量。
fn find_strict_maker_trade_through_frame(
    maker_leg: &PlannedLeg,
    maker_key: &MarketKey,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &FrameBookWindow<'_>,
    exec_frame_idx: usize,
    deadline_ts: i64,
) -> Option<usize> {
    if maker_leg.quantity <= Decimal::ZERO || maker_leg.expected_price <= Decimal::ZERO {
        return None;
    }
    let min_post_ts = frames[exec_frame_idx].0;
    for (offset, (ts, _)) in frames[exec_frame_idx..].iter().enumerate().skip(1) {
        if *ts > deadline_ts {
            break;
        }
        let idx = exec_frame_idx + offset;
        let Some(book) = get_fresh_causal_frame_book(&timeline_books[idx], maker_key, *ts) else {
            continue;
        };
        if book.timestamp_ms <= min_post_ts {
            continue;
        }
        let crossed = match maker_leg.side {
            Side::Buy => book
                .best_ask()
                .is_some_and(|ask| ask.price < maker_leg.expected_price && ask.quantity >= maker_leg.quantity),
            Side::Sell => book
                .best_bid()
                .is_some_and(|bid| bid.price > maker_leg.expected_price && bid.quantity >= maker_leg.quantity),
        };
        if crossed {
            return Some(idx);
        }
    }
    None
}

fn pessimistic_market_sweep_price(
    book: &OrderBookSnapshot,
    side: Side,
    qty: Decimal,
) -> Option<Decimal> {
    match side {
        Side::Buy => book
            .vwap_buy_base(qty)
            .map(|f| f.avg_price)
            .or_else(|| book.asks.last().map(|w| w.price * dec!(1.0020))),
        Side::Sell => book
            .vwap_sell_base(qty)
            .map(|f| f.avg_price)
            .or_else(|| book.bids.last().map(|w| w.price * dec!(0.9980))),
    }
}

#[allow(clippy::too_many_arguments)]
fn unwind_broken_hedge_immediately(
    filled_legs: &[LegFillDetail],
    exec_books: &HashMap<MarketKey, Arc<OrderBookSnapshot>>,
    ref_now_ms: i64,
    portfolio: &AccountPortfolio,
    sys_cfg: &SystemConfig,
    cost_ctx: ReplayCostContext<'_>,
    algo: AlgorithmId,
) -> DelayedExecutionOutcome {
    let mut gross_pnl = Decimal::ZERO;
    let mut total_fees = Decimal::ZERO;
    let mut planned_unwinds = Vec::with_capacity(filled_legs.len());
    for (leg_idx, detail) in filled_legs.iter().enumerate() {
        let key = MarketKey::new(
            detail.leg.exchange,
            detail.leg.symbol.clone(),
            detail.leg.instrument,
        );
        let exit_side = detail.leg.side.opposite();
        let fallback_penalty_px = match exit_side {
            Side::Buy => detail.fill_price_native * dec!(1.0050),
            Side::Sell => detail.fill_price_native * dec!(0.9950),
        };
        let exit_px = get_fresh_causal_frame_book(exec_books, &key, ref_now_ms)
            .and_then(|b| pessimistic_market_sweep_price(b, exit_side, detail.leg.quantity))
            .unwrap_or(fallback_penalty_px);
        let leg_pnl = match detail.leg.side {
            Side::Buy => {
                (exit_px - detail.fill_price_native) * detail.leg.quantity * detail.quote_fx
            }
            Side::Sell => {
                (detail.fill_price_native - exit_px) * detail.leg.quantity * detail.quote_fx
            }
        };
        let exit_notional = exit_px * detail.leg.quantity * detail.quote_fx;
        let Some(exit_rate) = cost_ctx.leg_friction_rate(
            sys_cfg,
            algo,
            &detail.leg,
            leg_idx,
            true,
            detail.calibrated_leg_notional_usd,
        ) else {
            return DelayedExecutionOutcome::AllLegsMissedByLatency;
        };
        let entry_rate = cost_ctx
            .leg_friction_rate(
                sys_cfg,
                algo,
                &detail.leg,
                leg_idx,
                false,
                detail.calibrated_leg_notional_usd,
            )
            .unwrap_or(Decimal::ZERO);
        let exit_fee = exit_notional * exit_rate;
        gross_pnl += leg_pnl;
        total_fees += detail.entry_fee_usd + exit_fee;
        planned_unwinds.push((detail, entry_rate, exit_px, exit_rate));
    }
    for (detail, entry_rate, exit_px, exit_rate) in planned_unwinds {
        commit_replay_fill_to_portfolio(
            portfolio,
            &detail.leg,
            detail.fill_price_native,
            detail.quote_fx,
            entry_rate,
        );
        let mut close_leg = detail.leg.clone();
        close_leg.side = detail.leg.side.opposite();
        commit_replay_fill_to_portfolio(portfolio, &close_leg, exit_px, detail.quote_fx, exit_rate);
    }
    DelayedExecutionOutcome::Executed {
        gross_pnl_usd: gross_pnl,
        fees_usd: total_fees,
    }
}

/// 对回测单笔名义金额施加与实盘微抖动同源的确定性缩放（覆盖 `[0.80, 1.10]` 并夹紧在当前 `NotionalBucket` 安全范围内）。
fn apply_deterministic_replay_notional_jitter(
    base_usd: Decimal,
    frame_ts_ms: i64,
    route_key: &str,
) -> Decimal {
    if base_usd < dec!(15) {
        return base_usd;
    }
    let Some(bucket) = arb_types::NotionalBucket::classify(base_usd) else {
        return base_usd;
    };
    let (b_min, b_max) = bucket.bounds_usd();
    let mut h: u64 = frame_ts_ms as u64;
    for byte in route_key.as_bytes() {
        h = h.wrapping_mul(1_099_511_628_211).wrapping_add(*byte as u64);
    }
    // 映射到 [8000, 11000] bps 即 [0.80, 1.10]
    let offset_bps = (h % 3_001) as i64 + 8_000;
    let factor = Decimal::new(offset_bps, 4);
    let floor_usd = b_min.max(dec!(11));
    (base_usd * factor).round_dp(2).clamp(floor_usd, b_max)
}

fn scale_replay_opportunity_notional(opp: &mut ArbitrageOpportunity, target_usd: Decimal) {
    if target_usd <= Decimal::ZERO || opp.notional_usd <= Decimal::ZERO {
        return;
    }
    if !opp.route_key.starts_with("quant_") {
        return;
    }
    let ratio = target_usd / opp.notional_usd;
    opp.notional_usd = target_usd.round_dp(2);
    for leg in &mut opp.legs {
        leg.quantity = (leg.quantity * ratio).round_dp(8).normalize();
    }
}

fn settle_one_way_spot_spatial(filled_legs: &[LegFillDetail]) -> DelayedExecutionOutcome {
    let mut cashflow_usd = Decimal::ZERO;
    let mut fees_usd = Decimal::ZERO;
    for d in filled_legs {
        let leg_usd = d.fill_price_native * d.leg.quantity * d.quote_fx;
        match d.leg.side {
            Side::Buy => cashflow_usd -= leg_usd,
            Side::Sell => cashflow_usd += leg_usd,
        }
        fees_usd += d.entry_fee_usd;
    }
    DelayedExecutionOutcome::Executed {
        gross_pnl_usd: cashflow_usd,
        fees_usd,
    }
}

/// 按真实延迟成交价顺序兑付三腿现货三角闭环：消除旧版 `expected_price / fill_price` 将 IOC 限价垫反向虚增为假盈利的符号缺陷，严格保证任意腿逆向滑点单调降低闭环收益。
fn settle_three_leg_spot_cycle(
    filled_legs: &[LegFillDetail],
    sys_cfg: &SystemConfig,
    cost_ctx: ReplayCostContext<'_>,
    algo: AlgorithmId,
) -> DelayedExecutionOutcome {
    let Some(first) = filled_legs.first() else {
        return DelayedExecutionOutcome::AllLegsMissedByLatency;
    };
    let committed_usd = first.fill_price_native * first.leg.quantity * first.quote_fx;
    if committed_usd <= Decimal::ZERO {
        return DelayedExecutionOutcome::AllLegsMissedByLatency;
    }

    let mut gross_mult = Decimal::ONE;
    let mut fee_retention = Decimal::ONE;
    for (leg_idx, fill) in filled_legs.iter().enumerate() {
        if fill.fill_price_native <= Decimal::ZERO {
            return DelayedExecutionOutcome::AllLegsMissedByLatency;
        }
        match fill.leg.side {
            Side::Buy => gross_mult /= fill.fill_price_native,
            Side::Sell => gross_mult *= fill.fill_price_native,
        }
        let Some(fee_rate) = cost_ctx.leg_friction_rate(
            sys_cfg,
            algo,
            &fill.leg,
            leg_idx,
            false,
            fill.calibrated_leg_notional_usd,
        ) else {
            return DelayedExecutionOutcome::AllLegsMissedByLatency;
        };
        fee_retention *= (Decimal::ONE - fee_rate).max(Decimal::ZERO);
    }

    let net_mult = gross_mult * fee_retention;
    let gross_pnl_usd = committed_usd * (gross_mult - Decimal::ONE);
    let net_pnl_usd = committed_usd * (net_mult - Decimal::ONE);
    let fees_usd = (gross_pnl_usd - net_pnl_usd).max(Decimal::ZERO);
    DelayedExecutionOutcome::Executed {
        gross_pnl_usd,
        fees_usd,
    }
}

fn next_canonical_settlement_ms(ts_ms: i64, cycle_ms: i64) -> i64 {
    let safe_cycle = cycle_ms.max(3_600_000);
    (ts_ms.div_euclid(safe_cycle) + 1) * safe_cycle
}

fn taker_fee_rate_for_leg(sys_cfg: &SystemConfig, leg: &PlannedLeg) -> Decimal {
    sys_cfg
        .exchanges
        .taker_fee_rate_for(leg.exchange, &leg.symbol, leg.instrument)
}

/// 严格故障闭合解析计价币兑美元实时汇率：非 USDT 计价币缺失有效汇率时返回 `None`，严禁静默回退 `1.0`。
fn resolve_quote_usd_rate(
    symbol: &str,
    exchange: ExchangeId,
    books: &HashMap<MarketKey, Arc<OrderBookSnapshot>>,
    store: &MarketStore,
) -> Option<Decimal> {
    let (_, quote) = split_symbol(symbol)?;
    let ref_ts = books.values().map(|b| b.timestamp_ms).max().unwrap_or(0);
    if quote.eq_ignore_ascii_case("USDT") {
        if exchange == ExchangeId::Hyperliquid {
            return store.try_usdc_to_usdt_rate_at(ref_ts);
        }
        return Some(Decimal::ONE);
    }
    if quote.eq_ignore_ascii_case("USDC") {
        return store.try_usdc_to_usdt_rate_at(ref_ts);
    }
    let pair = format!("{}/USDT", quote.to_uppercase());
    for ex in ExchangeId::ALL {
        let key = MarketKey::new(ex, pair.clone(), InstrumentType::Spot);
        if let Some(b) = books.get(&key) {
            if let Some(mid) = b.mid_price().filter(|p| *p > Decimal::ZERO) {
                return Some(mid);
            }
        }
    }
    store
        .estimate_usd_price(quote)
        .filter(|p| *p > Decimal::ZERO)
}

fn configure_replay_system_config(
    req: &BacktestRequest,
    ticks: &[HistoricalMarketTick],
) -> SystemConfig {
    let mut cfg = SystemConfig::paper_sandbox_default();
    let per_leg = req.fee_bps_per_leg.max(Decimal::ZERO);
    for ex_cfg in [
        &mut cfg.exchanges.binance,
        &mut cfg.exchanges.okx,
        &mut cfg.exchanges.bybit,
        &mut cfg.exchanges.astralx,
        &mut cfg.exchanges.hotcoin,
        &mut cfg.exchanges.hyperliquid,
    ] {
        ex_cfg.enabled = true;
        ex_cfg.taker_fee_bps = per_leg;
        ex_cfg.perp_taker_fee_bps = per_leg;
        let maker_bps = (per_leg * dec!(0.4)).min(dec!(2.0));
        ex_cfg.maker_fee_bps = maker_bps;
        ex_cfg.perp_maker_fee_bps = Some(maker_bps);
    }

    let mut unique_syms = Vec::new();
    for t in ticks {
        if !unique_syms.contains(&t.symbol) {
            unique_syms.push(t.symbol.clone());
        }
    }
    if unique_syms.is_empty() && !req.symbol.is_empty() {
        unique_syms.push(req.symbol.clone());
    }

    cfg.symbols = unique_syms.clone();
    // 回测显式指定某个策略 archetype 时仅在本次离线重放上下文中启用对应策略开关（绝不修改 SystemConfig::default()）
    if let Some(req_algo) = AlgorithmId::from_archetype_key(&req.archetype) {
        match req_algo {
            AlgorithmId::SpatialTakerTaker
            | AlgorithmId::VipVolumeRebalanceAssist
            | AlgorithmId::PerpSpatialTaker
            | AlgorithmId::SpatialMakerTaker
            | AlgorithmId::PerpBasisMeanReversion
            | AlgorithmId::LeadLagMakerBasisMr => cfg.strategies.spatial.enabled = true,
            AlgorithmId::AutoGraphTriangular | AlgorithmId::StablecoinBridgeFx => {
                cfg.strategies.triangular.enabled = true;
            }
            AlgorithmId::DislocationWickSniper => cfg.strategies.dislocation.enabled = true,
            AlgorithmId::DerivativesFundingLifecycle | AlgorithmId::CrossPerpFundingArb => {
                cfg.strategies.funding.enabled = true;
            }
            _ => {}
        }
    }
    cfg.strategies.spatial.symbols = unique_syms.clone();
    cfg.strategies.spatial.target_notional_usd = req.order_notional_usd;
    cfg.strategies.spatial.min_net_spread_bps = req.min_net_spread_bps;
    cfg.strategies.spatial.slippage_buffer_bps = dec!(0.5);

    cfg.strategies.funding.symbols = unique_syms.clone();
    cfg.strategies.funding.target_notional_usd = req.order_notional_usd;

    cfg.strategies.triangular.target_notional_usd = req.order_notional_usd;
    cfg.strategies.triangular.min_net_profit_bps = req.min_net_spread_bps.max(dec!(1.0));

    cfg.strategies.dislocation.symbols = unique_syms;
    cfg.strategies.dislocation.target_notional_usd = req.order_notional_usd;
    if req.min_net_spread_bps > dec!(20.0) {
        cfg.strategies.dislocation.min_dislocation_bps = req.min_net_spread_bps;
    }
    cfg
}

/// 按 `req.initial_capital_usd` 与回放行情实际出现的交易所/现货标的初始化严格有限且守恒的 `AccountPortfolio`（彻底终结回测无限现货库存）。
fn build_replay_portfolio(
    req: &BacktestRequest,
    sys_cfg: &SystemConfig,
    algo: AlgorithmId,
    ticks: &[HistoricalMarketTick],
) -> AccountPortfolio {
    let enabled = sys_cfg.exchanges.enabled_exchanges();
    let zero_paper = crate::config::PaperConfig {
        initial_usdt: Decimal::ZERO,
        initial_btc: Decimal::ZERO,
        initial_eth: Decimal::ZERO,
        initial_sol: Decimal::ZERO,
    };
    let pf = AccountPortfolio::new_paper(&zero_paper, &enabled);
    let total_cap = req.initial_capital_usd.max(Decimal::ZERO);
    if total_cap <= Decimal::ZERO {
        return pf;
    }

    if algo == AlgorithmId::VipVolumeRebalanceAssist {
        if let Some(first) = ticks.first() {
            if let Some((base, quote)) = split_symbol(&first.symbol) {
                let ref_px = first.buy_ask.max(dec!(0.000001));
                let buy_venue_cap = total_cap * dec!(0.50);
                let sell_venue_cap = total_cap - buy_venue_cap;
                pf.set_spot_balance(first.buy_exchange, quote, (buy_venue_cap * dec!(0.85)).round_dp(4));
                pf.set_spot_balance(
                    first.buy_exchange,
                    base,
                    ((buy_venue_cap * dec!(0.15)) / ref_px).round_dp(6),
                );
                pf.set_spot_balance(
                    first.sell_exchange,
                    quote,
                    (sell_venue_cap * dec!(0.15)).round_dp(4),
                );
                pf.set_spot_balance(
                    first.sell_exchange,
                    base,
                    ((sell_venue_cap * dec!(0.85)) / ref_px).round_dp(6),
                );
                return pf;
            }
        }
    }

    let mut active_venues: Vec<ExchangeId> = Vec::new();
    let mut spot_base_ref_usd: HashMap<String, Decimal> = HashMap::new();
    let mut direct_usdt_px: HashMap<String, Decimal> = HashMap::new();
    for t in ticks {
        if !active_venues.contains(&t.buy_exchange) {
            active_venues.push(t.buy_exchange);
        }
        if !active_venues.contains(&t.sell_exchange) {
            active_venues.push(t.sell_exchange);
        }
        if let Some((base, quote)) = split_symbol(&t.symbol) {
            let b_up = base.trim().to_uppercase();
            let q_up = quote.trim().to_uppercase();
            let mid = ((t.buy_bid + t.buy_ask) * dec!(0.5)).max(Decimal::ZERO);
            if mid > Decimal::ZERO && (q_up == "USDT" || q_up == "USDC" || q_up == "FDUSD") {
                direct_usdt_px.entry(b_up.clone()).or_insert(mid);
            }
            if t.buy_instrument == InstrumentType::Spot || t.sell_instrument == InstrumentType::Spot
            {
                spot_base_ref_usd.entry(b_up).or_insert(Decimal::ZERO);
            }
        }
    }
    for (asset, slot) in &mut spot_base_ref_usd {
        if matches!(asset.as_str(), "USDT" | "USDC" | "FDUSD" | "DAI") {
            *slot = Decimal::ONE;
        } else if let Some(&px) = direct_usdt_px.get(asset) {
            *slot = px;
        }
    }
    if active_venues.is_empty() {
        active_venues = enabled;
    }
    if active_venues.is_empty() {
        return pf;
    }

    let per_venue_cap = total_cap / Decimal::from(active_venues.len() as u64);
    let is_pure_quote_cycle = algo == AlgorithmId::AutoGraphTriangular;
    let non_quote_spot_bases: Vec<(String, Decimal)> = spot_base_ref_usd
        .into_iter()
        .filter(|(a, px)| *px > Decimal::ZERO && a != "USDT")
        .collect();

    for ex in active_venues {
        if ex == ExchangeId::Hyperliquid {
            pf.set_spot_balance(ex, "USDC", per_venue_cap.round_dp(4));
            continue;
        }
        if is_pure_quote_cycle || non_quote_spot_bases.is_empty() {
            let uses_usdc = ticks.iter().any(|t| {
                (t.buy_exchange == ex || t.sell_exchange == ex) && t.symbol.ends_with("/USDC")
            });
            let uses_usdt = ticks.iter().any(|t| {
                (t.buy_exchange == ex || t.sell_exchange == ex) && t.symbol.ends_with("/USDT")
            });
            if uses_usdc && uses_usdt {
                pf.set_spot_balance(ex, "USDT", (per_venue_cap * dec!(0.5)).round_dp(4));
                pf.set_spot_balance(ex, "USDC", (per_venue_cap * dec!(0.5)).round_dp(4));
            } else if uses_usdc {
                pf.set_spot_balance(ex, "USDC", per_venue_cap.round_dp(4));
            } else {
                pf.set_spot_balance(ex, "USDT", per_venue_cap.round_dp(4));
            }
        } else {
            let quote_budget = per_venue_cap * dec!(0.50);
            let base_budget_each =
                (per_venue_cap - quote_budget) / Decimal::from(non_quote_spot_bases.len() as u64);
            pf.set_spot_balance(ex, "USDT", quote_budget.round_dp(4));
            for (asset, px) in &non_quote_spot_bases {
                let qty = (base_budget_each / *px).round_dp(6);
                pf.set_spot_balance(ex, asset, qty);
            }
        }
    }
    pf
}

fn build_books_from_tick(
    tick: &HistoricalMarketTick,
    seq: u64,
) -> (OrderBookSnapshot, OrderBookSnapshot) {
    let buy_bids = if tick.buy_bids_l2.is_empty() {
        vec![PriceLevel {
            price: tick.buy_bid,
            quantity: tick.buy_bid_qty.max(Decimal::ZERO),
        }]
    } else {
        tick.buy_bids_l2.clone()
    };
    let buy_asks = if tick.buy_asks_l2.is_empty() {
        vec![PriceLevel {
            price: tick.buy_ask,
            quantity: tick.buy_ask_qty.max(Decimal::ZERO),
        }]
    } else {
        tick.buy_asks_l2.clone()
    };
    let sell_bids = if tick.sell_bids_l2.is_empty() {
        vec![PriceLevel {
            price: tick.sell_bid,
            quantity: tick.sell_bid_qty.max(Decimal::ZERO),
        }]
    } else {
        tick.sell_bids_l2.clone()
    };
    let sell_asks = if tick.sell_asks_l2.is_empty() {
        vec![PriceLevel {
            price: tick.sell_ask,
            quantity: tick.sell_ask_qty.max(Decimal::ZERO),
        }]
    } else {
        tick.sell_asks_l2.clone()
    };
    let buy_book = OrderBookSnapshot {
        exchange: tick.buy_exchange,
        symbol: tick.symbol.clone(),
        instrument: tick.buy_instrument,
        bids: buy_bids,
        asks: buy_asks,
        timestamp_ms: tick.timestamp_ms,
        sequence: seq,
        source: FeedSource::Simulated,
    };
    let sell_book = OrderBookSnapshot {
        exchange: tick.sell_exchange,
        symbol: tick.symbol.clone(),
        instrument: tick.sell_instrument,
        bids: sell_bids,
        asks: sell_asks,
        timestamp_ms: tick.timestamp_ms,
        sequence: seq,
        source: FeedSource::Simulated,
    };
    (buy_book, sell_book)
}

fn apply_historical_tick_to_store(store: &MarketStore, tick: &HistoricalMarketTick, seq: u64) {
    let (buy_book, sell_book) = build_books_from_tick(tick, seq);
    store.update_book(buy_book);
    store.update_book(sell_book);

    let sell_hrs = store
        .funding_interval_hours(tick.sell_exchange, &tick.symbol)
        .max(1);
    let sell_next_fund_ms = tick
        .next_funding_time_ms
        .unwrap_or_else(|| next_canonical_settlement_ms(tick.timestamp_ms, (sell_hrs as i64) * 3_600_000));
    if !tick.funding_rate_bps.is_zero() || tick.next_funding_time_ms.is_some() {
        store.update_funding(FundingRateTick {
            exchange: tick.sell_exchange,
            symbol: tick.symbol.clone(),
            funding_rate: tick.funding_rate_bps / BPS_SCALE,
            mark_price: tick.sell_bid,
            index_price: tick.buy_ask,
            next_funding_time_ms: sell_next_fund_ms,
            timestamp_ms: tick.timestamp_ms,
            source: FeedSource::Simulated,
        });
    }
    if let Some(buy_fund_bps) = tick.buy_funding_rate_bps {
        let buy_hrs = store
            .funding_interval_hours(tick.buy_exchange, &tick.symbol)
            .max(1);
        let buy_next_fund_ms = tick
            .next_funding_time_ms
            .filter(|_| buy_hrs == sell_hrs)
            .unwrap_or_else(|| next_canonical_settlement_ms(tick.timestamp_ms, (buy_hrs as i64) * 3_600_000));
        let buy_mid = (tick.buy_bid + tick.buy_ask) / dec!(2);
        store.update_funding(FundingRateTick {
            exchange: tick.buy_exchange,
            symbol: tick.symbol.clone(),
            funding_rate: buy_fund_bps / BPS_SCALE,
            mark_price: buy_mid,
            index_price: buy_mid,
            next_funding_time_ms: buy_next_fund_ms,
            timestamp_ms: tick.timestamp_ms,
            source: FeedSource::Simulated,
        });
    }
    if let Some(oi_base) = tick.open_interest_base {
        let hl_ex = if tick.sell_exchange == ExchangeId::Hyperliquid
            || tick.buy_exchange == ExchangeId::Hyperliquid
        {
            ExchangeId::Hyperliquid
        } else {
            tick.sell_exchange
        };
        let (bid, ask) = if hl_ex == tick.sell_exchange {
            (tick.sell_bid, tick.sell_ask)
        } else {
            (tick.buy_bid, tick.buy_ask)
        };
        let mid = (bid + ask) / dec!(2);
        let prem_bps = tick.hl_oracle_premium_bps.unwrap_or(Decimal::ZERO);
        let oracle_px = mid / (Decimal::ONE + prem_bps / BPS_SCALE).max(dec!(0.2));
        let (imp_bid, imp_ask) = if let Some(imp_spr_bps) = tick.hl_impact_spread_bps {
            let half = (imp_spr_bps.max(Decimal::ZERO) / dec!(20000)).min(dec!(0.1));
            (mid * (Decimal::ONE - half), mid * (Decimal::ONE + half))
        } else {
            (bid, ask)
        };
        let telemetry = OnchainPerpTelemetry {
            exchange: ExchangeId::Hyperliquid,
            symbol: tick.symbol.clone(),
            open_interest_base: oi_base,
            day_notional_volume_usd: dec!(50000000),
            oracle_price: oracle_px,
            mark_price: mid,
            oracle_premium_bps: prem_bps,
            impact_bid_price: imp_bid,
            impact_ask_price: imp_ask,
            hourly_funding_bps: tick.hl_hourly_funding_bps.unwrap_or(tick.funding_rate_bps),
            funding_interval_hours: 1,
            timestamp_ms: tick.timestamp_ms,
        };
        store.update_onchain_telemetry(telemetry.clone());
        if hl_ex != ExchangeId::Hyperliquid {
            let mut venue_tel = telemetry;
            venue_tel.exchange = hl_ex;
            store.update_onchain_telemetry(venue_tel);
        }
    }
    let trade_mid = ((tick.sell_bid + tick.sell_ask) / dec!(2)).max(dec!(1));
    if let Some(buy_usd) = tick.taker_buy_notional_usd.filter(|v| *v > Decimal::ZERO) {
        store.record_taker_trade(
            tick.sell_exchange,
            &tick.symbol,
            Side::Buy,
            trade_mid,
            (buy_usd / trade_mid).round_dp(6),
            Decimal::ONE,
            tick.timestamp_ms,
        );
    }
    if let Some(sell_usd) = tick.taker_sell_notional_usd.filter(|v| *v > Decimal::ZERO) {
        store.record_taker_trade(
            tick.sell_exchange,
            &tick.symbol,
            Side::Sell,
            trade_mid,
            (sell_usd / trade_mid).round_dp(6),
            Decimal::ONE,
            tick.timestamp_ms,
        );
    }
}

/// 从 Parquet 特征湖严格切取尾部 20% 样本外（Held-Out OOS）窗口并施加 Purged-Embargo 边界隔离，严禁从前 80% 训练/验证集抽取回测样本。
fn load_ticks_from_parquet_dir(
    parquet_dir: &Path,
    symbol: &str,
    max_ticks: usize,
    algo: AlgorithmId,
) -> Vec<HistoricalMarketTick> {
    if !parquet_dir.exists() {
        return Vec::new();
    }
    let Ok(mut all_rows) = read_parquet_historical_snapshots(parquet_dir) else {
        return Vec::new();
    };
    if all_rows.is_empty() {
        return Vec::new();
    }
    all_rows.sort_by(|a, b| {
        a.timestamp_ms
            .cmp(&b.timestamp_ms)
            .then_with(|| a.symbol.cmp(&b.symbol))
    });

    let oos_slice = slice_held_out_oos_rows(&all_rows);
    let want_all_symbols = symbol.trim().is_empty() || algo.is_pair_stat_arb();
    let filtered: Vec<&LabeledFeatureRow> = oos_slice
        .iter()
        .filter(|r| {
            want_all_symbols
                || r.symbol.eq_ignore_ascii_case(symbol)
                || r.symbol.eq_ignore_ascii_case("BTC/USDT")
                || r.symbol.eq_ignore_ascii_case("BTC/USDC")
        })
        .collect();
    let skip_n = filtered.len().saturating_sub(max_ticks);
    let mut oi_state: HashMap<String, (i64, f64)> = HashMap::new();
    filtered
        .into_iter()
        .skip(skip_n)
        .filter_map(|r| {
            let mut tick = parquet_row_to_historical_tick(r, algo)?;
            let has_hl_onchain = r.hl_oi_change_1m_pct.abs() > 1e-6
                || r.hl_oi_change_5m_pct.abs() > 1e-6
                || r.hl_hourly_funding_bps.abs() > 1e-6
                || r.hl_oracle_premium_bps.abs() > 1e-6;
            if has_hl_onchain {
                let entry = oi_state
                    .entry(r.symbol.clone())
                    .or_insert((r.timestamp_ms, 10_000.0));
                let dt_ms = r.timestamp_ms.saturating_sub(entry.0).clamp(0, 60_000);
                let step_factor = 1.0
                    + ((r.hl_oi_change_1m_pct as f64) / 100.0) * ((dt_ms as f64) / 60_000.0);
                entry.1 = (entry.1 * step_factor.clamp(0.85, 1.15)).clamp(100.0, 10_000_000.0);
                entry.0 = r.timestamp_ms;
                tick.open_interest_base = Decimal::from_f64(entry.1).map(|d| d.round_dp(4));
            }
            Some(tick)
        })
        .collect()
}

/// 严格按时间顺序切分尾部 20% 样本外窗口：剔除前 80% 训练+验证样本、同时间戳边界样本及（当样本外跨度充足时的）15 分钟 Purged-Embargo 禁区。
fn slice_held_out_oos_rows(sorted_rows: &[LabeledFeatureRow]) -> &[LabeledFeatureRow] {
    let n = sorted_rows.len();
    if n == 0 {
        return &[];
    }
    let split_idx = (n * PARQUET_OOS_SPLIT_PCT) / 100;
    if split_idx == 0 {
        return sorted_rows;
    }
    if split_idx >= n {
        return &[];
    }
    let boundary_ts = sorted_rows[split_idx - 1].timestamp_ms;
    let last_ts = sorted_rows[n - 1].timestamp_ms;
    let post_split_span_ms = last_ts.saturating_sub(boundary_ts);
    let min_oos_ts = if post_split_span_ms > PARQUET_PURGED_EMBARGO_MS {
        boundary_ts.saturating_add(PARQUET_PURGED_EMBARGO_MS)
    } else {
        boundary_ts
    };
    let mut oos_start = split_idx;
    while oos_start < n && sorted_rows[oos_start].timestamp_ms <= min_oos_ts {
        oos_start += 1;
    }
    &sorted_rows[oos_start..]
}

fn parse_exchange_or_default(raw: &str, fallback: ExchangeId) -> ExchangeId {
    match raw.trim().to_lowercase().as_str() {
        "binance" => ExchangeId::Binance,
        "okx" => ExchangeId::Okx,
        "bybit" => ExchangeId::Bybit,
        "astralx" => ExchangeId::Astralx,
        "hotcoin" => ExchangeId::Hotcoin,
        "hyperliquid" => ExchangeId::Hyperliquid,
        _ => fallback,
    }
}

/// 将单所 Parquet 历史特征行诚实还原为 `HistoricalMarketTick`（P0 #5）：
/// - 单所特征行不包含第二家交易所的原始 L2 盘口，**严禁**用 `lead_lag_div_bps` 反推伪造从盘价格（“用答案造盘口”）；
/// - 因此对跨所套利算法严格 Fail-Closed 返回 `None`（跨所回测必须传入真实双所 L2 `HistoricalMarketTick`），仅还原单所期现或单所量化行情。
pub fn parquet_row_to_historical_tick(
    r: &LabeledFeatureRow,
    algo: AlgorithmId,
) -> Option<HistoricalMarketTick> {
    if !r.mid_price_usd.is_finite() || r.mid_price_usd <= 0.0 {
        return None;
    }
    // 跨所策略及微结构/被动做市策略需要真实原始 L2 盘口与逐笔成交流，拒绝用 5s 单所 Parquet 特征列反推合成盘口。
    if matches!(
        algo,
        AlgorithmId::SpatialTakerTaker
            | AlgorithmId::SpatialMakerTaker
            | AlgorithmId::PerpSpatialTaker
            | AlgorithmId::PerpBasisMeanReversion
            | AlgorithmId::LeadLagMakerBasisMr
            | AlgorithmId::VipVolumeRebalanceAssist
            | AlgorithmId::CrossPerpFundingArb
            | AlgorithmId::DislocationWickSniper
            | AlgorithmId::QuantOfiLeadLag
            | AlgorithmId::QuantObiReversal
            | AlgorithmId::QuantCvdAbsorptionDivergence
            | AlgorithmId::QuantAsMarketMaker
            | AlgorithmId::QuantAdaptiveGrid
            | AlgorithmId::QuantBollingerLimitFade
    ) {
        return None;
    }
    let leader_ex = parse_exchange_or_default(&r.primary_exchange, ExchangeId::Binance);
    let leader_mid = Decimal::from_f32(r.mid_price_usd)?;
    let half_spr =
        Decimal::from_f32((r.spread_bps.max(0.2)) / 20_000.0).unwrap_or(dec!(0.00005));

    let leader_bid = leader_mid * (Decimal::ONE - half_spr);
    let leader_ask = leader_mid * (Decimal::ONE + half_spr);

    let obi = r.obi_top5.clamp(-0.90, 0.90);
    let half_depth_base = if r.depth_top5_usd_log.is_finite() && r.depth_top5_usd_log > 1.0 {
        let total_usd = (r.depth_top5_usd_log.exp() - 1.0).clamp(1_000.0, 5_000_000.0);
        (0.5 * total_usd) / r.mid_price_usd.max(1e-8)
    } else {
        500.0
    };
    let bid_qty = Decimal::from_f32(half_depth_base * (1.0 + obi))
        .unwrap_or(DEFAULT_BOOK_LEVEL_QTY)
        .round_dp(4);
    let ask_qty = Decimal::from_f32(half_depth_base * (1.0 - obi))
        .unwrap_or(DEFAULT_BOOK_LEVEL_QTY)
        .round_dp(4);
    let next_funding_time_ms = if r.minutes_to_next_funding.is_finite()
        && r.minutes_to_next_funding > 0.0
    {
        Some(r.timestamp_ms + (r.minutes_to_next_funding * 60_000.0).round() as i64)
    } else {
        None
    };
    let hl_oracle_premium_bps = Decimal::from_f32(r.hl_oracle_premium_bps)
        .filter(|v| !v.is_zero());
    let hl_impact_spread_bps = Decimal::from_f32(r.hl_impact_spread_bps)
        .filter(|v| *v > Decimal::ZERO);

    if algo == AlgorithmId::DerivativesFundingLifecycle {
        let basis_ratio =
            Decimal::from_f32(r.spot_perp_basis_bps / 10_000.0).unwrap_or(Decimal::ZERO);
        let spot_mid = leader_mid / (Decimal::ONE + basis_ratio).max(dec!(0.2));
        return Some(HistoricalMarketTick {
            timestamp_ms: r.timestamp_ms,
            symbol: r.symbol.clone(),
            buy_exchange: leader_ex,
            buy_instrument: InstrumentType::Spot,
            buy_bid: spot_mid * (Decimal::ONE - half_spr),
            buy_ask: spot_mid * (Decimal::ONE + half_spr),
            sell_exchange: leader_ex,
            sell_instrument: InstrumentType::Perp,
            sell_bid: leader_bid,
            sell_ask: leader_ask,
            funding_rate_bps: Decimal::from_f32(r.funding_rate_bps).unwrap_or(Decimal::ZERO),
            buy_bid_qty: bid_qty,
            buy_ask_qty: ask_qty,
            sell_bid_qty: bid_qty,
            sell_ask_qty: ask_qty,
            buy_funding_rate_bps: None,
            next_funding_time_ms,
            open_interest_base: None,
            hl_oracle_premium_bps,
            hl_impact_spread_bps,
            hl_hourly_funding_bps: Decimal::from_f32(r.hl_hourly_funding_bps)
                .filter(|v| !v.is_zero()),
            taker_buy_notional_usd: None,
            taker_sell_notional_usd: None,
            buy_bids_l2: Vec::new(),
            buy_asks_l2: Vec::new(),
            sell_bids_l2: Vec::new(),
            sell_asks_l2: Vec::new(),
            synthetic_l2: false,
            raw_l2_provenance: None,
        });
    }

    let inst = match algo {
        AlgorithmId::AutoGraphTriangular | AlgorithmId::StablecoinBridgeFx => InstrumentType::Spot,
        _ => InstrumentType::Perp,
    };

    Some(HistoricalMarketTick {
        timestamp_ms: r.timestamp_ms,
        symbol: r.symbol.clone(),
        buy_exchange: leader_ex,
        buy_instrument: inst,
        buy_bid: leader_bid,
        buy_ask: leader_ask,
        sell_exchange: leader_ex,
        sell_instrument: inst,
        sell_bid: leader_bid,
        sell_ask: leader_ask,
        funding_rate_bps: Decimal::from_f32(r.funding_rate_bps).unwrap_or(Decimal::ZERO),
        buy_bid_qty: bid_qty,
        buy_ask_qty: ask_qty,
        sell_bid_qty: bid_qty,
        sell_ask_qty: ask_qty,
        buy_funding_rate_bps: None,
        next_funding_time_ms,
        open_interest_base: None,
        hl_oracle_premium_bps,
        hl_impact_spread_bps,
        hl_hourly_funding_bps: Decimal::from_f32(r.hl_hourly_funding_bps)
            .filter(|v| !v.is_zero()),
        taker_buy_notional_usd: None,
        taker_sell_notional_usd: None,
        buy_bids_l2: Vec::new(),
        buy_asks_l2: Vec::new(),
        sell_bids_l2: Vec::new(),
        sell_asks_l2: Vec::new(),
        synthetic_l2: false,
        raw_l2_provenance: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_history_produces_zero_trades_and_parquet_refuses_synthetic_cross_venue_books() {
        let lab = BacktestAndDecayLab::new();
        let empty_dir = std::env::temp_dir().join(format!("bt_empty_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&empty_dir).unwrap();

        let req = BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: "spatial_taker_taker".to_string(),
            initial_capital_usd: dec!(50000),
            order_notional_usd: dec!(1000),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 50,
            fee_bps_per_leg: dec!(4),
            ticks_count: 200,
        };
        let empty_rep = lab.run_parquet_replay_backtest(req.clone(), &empty_dir);
        assert_eq!(empty_rep.ticks_replayed, 0);
        assert_eq!(empty_rep.total_signals, 0);
        assert_eq!(empty_rep.executed_trades, 0);
        assert_eq!(empty_rep.net_pnl_usd, Decimal::ZERO);
        let _ = std::fs::remove_dir_all(&empty_dir);

        // 单所 Parquet 特征行严禁用 lead_lag_div_bps 反推第二所盘口，跨所策略必须 Fail-Closed 返回 None（P0 #5）
        let row = LabeledFeatureRow {
            timestamp_ms: 1_780_000_000_000,
            symbol: "SOL/USDT".to_string(),
            primary_exchange: "binance".to_string(),
            mid_price_usd: 150.0,
            spread_bps: 4.0,
            lead_lag_div_bps: 24.0,
            ..Default::default()
        };
        assert!(parquet_row_to_historical_tick(&row, AlgorithmId::SpatialTakerTaker).is_none());
        assert!(parquet_row_to_historical_tick(&row, AlgorithmId::PerpSpatialTaker).is_none());

        // 真实双所 HistoricalMarketTick 延迟衰减测试（100ms 采样帧，50ms 因果下一帧成交 vs 250ms 错过价差窗口）
        let t0 = 1_780_000_000_000i64;
        let mut ticks = Vec::new();
        for i in 0..24i64 {
            let spread_open = (i % 6) <= 1; // 仅连续 2 帧（100ms）价差存在，250ms 延迟必错过（双边盘口均已回归）
            ticks.push(HistoricalMarketTick {
                timestamp_ms: t0 + i * 100,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Spot,
                buy_bid: if spread_open { dec!(149.95) } else { dec!(150.45) },
                buy_ask: if spread_open { dec!(150.00) } else { dec!(150.50) },
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Spot,
                sell_bid: if spread_open { dec!(150.45) } else { dec!(150.01) },
                sell_ask: if spread_open { dec!(150.50) } else { dec!(150.05) },
                ..Default::default()
            }
            .with_explicit_five_level_l2());
        }
        let fast_rep = lab.run_historical_tick_replay(req.clone(), &ticks);
        let slow_rep = lab.run_historical_tick_replay(
            BacktestRequest {
                network_latency_ms: 250,
                ..req
            },
            &ticks,
        );
        assert!(fast_rep.executed_trades > 0);
        assert!(fast_rep.net_pnl_usd > slow_rep.net_pnl_usd);
        assert!(slow_rep.missed_by_latency_decay > 0);

        // 60s 粗粒度 K 线测试 20ms 延迟必须 Fail-Closed 返回 NoMarketData（绝不可静默清零为 0ms！）
        let coarse_ticks = vec![
            HistoricalMarketTick {
                timestamp_ms: t0,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Spot,
                buy_bid: dec!(149.95),
                buy_ask: dec!(150.00),
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Spot,
                sell_bid: dec!(150.45),
                sell_ask: dec!(150.50),
                ..Default::default()
            }
            .with_explicit_five_level_l2(),
            HistoricalMarketTick {
                timestamp_ms: t0 + 60_000,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Spot,
                buy_bid: dec!(149.95),
                buy_ask: dec!(150.00),
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Spot,
                sell_bid: dec!(150.45),
                sell_ask: dec!(150.50),
                ..Default::default()
            }
            .with_explicit_five_level_l2(),
        ];
        let coarse_rep = lab.run_historical_tick_replay(
            BacktestRequest {
                symbol: "SOL/USDT".to_string(),
                archetype: "spatial_taker_taker".to_string(),
                initial_capital_usd: dec!(50000),
                order_notional_usd: dec!(1000),
                min_net_spread_bps: dec!(5),
                network_latency_ms: 20,
                fee_bps_per_leg: dec!(4),
                ticks_count: 2,
            },
            &coarse_ticks,
        );
        assert_eq!(coarse_rep.executed_trades, 0);
        assert!(coarse_rep.missed_by_latency_decay > 0);
    }

    #[test]
    fn t3_feature_only_never_promotable_and_causal_label_future_poisoning_invariant() {
        // 1. FeatureOnly Parquet 特征行拒绝反推合成微结构/做市/跨所算法盘口
        let sample_row = LabeledFeatureRow {
            timestamp_ms: 1_780_000_000_000,
            symbol: "SOL/USDT".to_string(),
            primary_exchange: "binance".to_string(),
            mid_price_usd: 150.0,
            spread_bps: 2.0,
            obi_top5: 0.4,
            depth_top5_usd_log: 12.0,
            ..Default::default()
        };
        for blocked in [
            AlgorithmId::QuantOfiLeadLag,
            AlgorithmId::QuantObiReversal,
            AlgorithmId::QuantCvdAbsorptionDivergence,
            AlgorithmId::QuantAsMarketMaker,
            AlgorithmId::QuantAdaptiveGrid,
            AlgorithmId::QuantBollingerLimitFade,
            AlgorithmId::SpatialTakerTaker,
        ] {
            assert!(
                parquet_row_to_historical_tick(&sample_row, blocked).is_none(),
                "parquet_row_to_historical_tick must reject {:?} without raw L2",
                blocked
            );
        }

        // 2. 未来毒化测试（Future-Poisoning）：在 k 帧之后篡改行情绝不能影响 <= k 的因果特征与入场点，
        //    且缺少 t + latency 帧时必须返回 None（绝不回退到信号帧）。
        let t0 = 1_780_000_000_000i64;
        let ticks = vec![
            HistoricalMarketTick {
                timestamp_ms: t0,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Binance,
                buy_instrument: InstrumentType::Perp,
                buy_bid: dec!(100.00),
                buy_ask: dec!(100.02),
                ..Default::default()
            },
            HistoricalMarketTick {
                timestamp_ms: t0 + 50,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Binance,
                buy_instrument: InstrumentType::Perp,
                buy_bid: dec!(100.10),
                buy_ask: dec!(100.12),
                ..Default::default()
            },
            HistoricalMarketTick {
                timestamp_ms: t0 + 1_000,
                symbol: "SOL/USDT".to_string(),
                buy_exchange: ExchangeId::Binance,
                buy_instrument: InstrumentType::Perp,
                buy_bid: dec!(100.50),
                buy_ask: dec!(100.52),
                ..Default::default()
            },
        ];
        let plan = arb_types::ExitPlan {
            lifecycle: PositionLifecycle::Directional,
            max_hold_ms: 5_000,
            net_take_profit_bps: Some(dec!(20)),
            net_stop_loss_bps: Some(dec!(-25)),
            target_exit_basis_bps: None,
            max_adverse_basis_widening_bps: None,
            trailing_activation_net_bps: None,
            trailing_retrace_bps: None,
            round_trip_fee_bps: dec!(10),
            normal_exit_collar_bps: dec!(25),
        };
        // 延迟 50ms -> 必须在 ticks[1] (ask=100.12) 入场并在 ticks[2] (bid=100.50) 触达 TP
        let lbl = compute_causal_net_label_bps(&ticks, 0, 50, Side::Buy, &plan, dec!(10))
            .expect("causal label");
        assert!(lbl > dec!(20));
        // 在最后一帧触发信号无后续帧 -> 严格返回 None (NoMarketData)
        assert!(compute_causal_net_label_bps(&ticks, 2, 50, Side::Buy, &plan, dec!(10)).is_none());

        // 3. Purged OOS Block Validation 对 FeatureOnly 数据源永远返回 is_promotable = false
        let lab = BacktestAndDecayLab::new();
        let wfo = lab.evaluate_purged_oos_block_validation(
            AlgorithmId::DerivativesFundingLifecycle,
            &ticks,
            &BacktestRequest {
                symbol: "SOL/USDT".to_string(),
                archetype: "derivatives_funding_lifecycle".to_string(),
                initial_capital_usd: dec!(50000),
                order_notional_usd: dec!(1000),
                min_net_spread_bps: dec!(5),
                network_latency_ms: 50,
                fee_bps_per_leg: dec!(5),
                ticks_count: 3,
            },
            arb_types::DataFidelity::FeatureOnly,
            4,
            60_000,
            0.20,
        );
        assert!(!wfo.is_promotable);
        assert_eq!(
            wfo.evaluation_methodology,
            "nested_purged_expanding_oos_t0_gated_v2"
        );
        assert!(wfo
            .rejection_reasons
            .iter()
            .any(|r| r.contains("non_promotable_data_fidelity")));
    }

    #[test]
    fn p0_2_and_p0_3_bps_invariant_to_initial_capital_and_exact_2x_cost_stress() {
        let lab = BacktestAndDecayLab::new();
        let t0 = 1_780_000_000_000i64;
        // 构造双所双向交替回流（满足真实 AccountPortfolio 现货库存守恒）且满足每折独立 15m 簇门槛的 5 档 L2 序列
        let mut ticks = Vec::with_capacity(400);
        for i in 0..400i64 {
            let spread_offset = if i % 2 == 0 { dec!(0.30) } else { dec!(0.50) };
            let (buy_ex, sell_ex) = if i % 2 == 0 {
                (ExchangeId::Okx, ExchangeId::Binance)
            } else {
                (ExchangeId::Binance, ExchangeId::Okx)
            };
            ticks.push(
                HistoricalMarketTick {
                    timestamp_ms: t0 + i * 900_000,
                    symbol: "SOL/USDT".to_string(),
                    buy_exchange: buy_ex,
                    buy_instrument: InstrumentType::Spot,
                    buy_bid: dec!(99.98),
                    buy_ask: dec!(100.00),
                    sell_exchange: sell_ex,
                    sell_instrument: InstrumentType::Spot,
                    sell_bid: dec!(100.00) + spread_offset,
                    sell_ask: dec!(100.02) + spread_offset,
                    ..Default::default()
                }
                .with_explicit_five_level_l2(),
            );
        }
        let req_10k = BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: "spatial_taker_taker".to_string(),
            initial_capital_usd: dec!(10_000),
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 0,
            fee_bps_per_leg: dec!(5),
            ticks_count: ticks.len(),
        };
        let req_100k = BacktestRequest {
            initial_capital_usd: dec!(100_000),
            ..req_10k.clone()
        };
        let r_10k = lab.evaluate_purged_oos_block_validation(
            AlgorithmId::SpatialTakerTaker,
            &ticks,
            &req_10k,
            arb_types::DataFidelity::RawL2,
            4,
            0,
            0.20,
        );
        let r_100k = lab.evaluate_purged_oos_block_validation(
            AlgorithmId::SpatialTakerTaker,
            &ticks,
            &req_100k,
            arb_types::DataFidelity::RawL2,
            4,
            0,
            0.20,
        );
        assert!(r_10k.oos_total_trades > 0, "expected OOS trades");
        // P0-2: bps 严格按单笔成交名义金额归一化，改变 initial_capital_usd 10× 时 bps 必须完全不变
        assert_eq!(r_10k.oos_mean_gross_bps, r_100k.oos_mean_gross_bps);
        assert_eq!(r_10k.oos_net_1x_bps, r_100k.oos_net_1x_bps);
        assert_eq!(r_10k.oos_net_2x_bps, r_100k.oos_net_2x_bps);

        // P0-3: 无成本表时 2× 成本压力只乘一次（绝非 req_2x + mult=2 叠加的 4×）
        let stress = lab.run_fee_stress_suite(req_10k.clone(), &ticks);
        let ratio_2x_1x = stress[1].total_fees_usd / stress[0].total_fees_usd.max(dec!(0.0001));
        assert!(
            ratio_2x_1x >= dec!(1.98) && ratio_2x_1x <= dec!(2.02),
            "expected exact 2x total_fees_usd ratio, got {} (1x={} 2x={})",
            ratio_2x_1x,
            stress[0].total_fees_usd,
            stress[1].total_fees_usd
        );
        let delta_bps = (r_10k.oos_net_1x_bps - r_10k.oos_net_2x_bps).abs();
        assert!(
            delta_bps >= dec!(8) && delta_bps <= dec!(18) && r_10k.oos_net_2x_bps > Decimal::ZERO,
            "expected single 2x cost stress delta (never 4x), got delta={} (1x={} 2x={})",
            delta_bps,
            r_10k.oos_net_1x_bps,
            r_10k.oos_net_2x_bps
        );
        // P0-6: 观测白名单自动推导非空
        assert_eq!(r_10k.observed_symbols, vec!["SOL/USDT".to_string()]);
        assert_eq!(
            r_10k.observed_venues,
            vec![ExchangeId::Binance, ExchangeId::Okx]
        );
        assert!(!r_10k.observed_regimes.is_empty());
    }

    #[test]
    fn p0_5_conditional_calibration_bins_are_disjoint_and_cover_exact_observed_bounds() {
        let t0 = 1_780_000_000_000i64;
        let mut samples = Vec::new();
        for i in 0..80i64 {
            let sig = dec!(10) + Decimal::from(i); // 10..=89 bps，严格递增
            samples.push(ReplayTradeSample {
                symbol: "SOL/USDT".to_string(),
                leg_symbols: vec!["SOL/USDT".to_string()],
                venues: vec![ExchangeId::Binance, ExchangeId::Okx],
                regime_tag: "tight_liquid".to_string(),
                signal_abs_bps: sig,
                notional_usd: dec!(1000),
                requested_notional_usd: dec!(1000),
                entry_estimated_cost_bps: dec!(8),
                gross_pnl_usd: (sig * dec!(0.10)).round_dp(4),
                net_pnl_usd: ((sig - dec!(8)) * dec!(0.10)).round_dp(4),
                entry_ts_ms: t0 + i * 900_000, // 每笔独立 15m 簇
                exit_ts_ms: t0 + i * 900_000 + 60_000,
            });
        }
        let bins = build_conditional_calibration_bins(&samples);
        assert!(bins.len() >= 2, "expected >= 2 quantile bins, got {}", bins.len());
        for w in bins.windows(2) {
            assert_eq!(w[0].regime_tag, "tight_liquid");
            assert!(
                w[1].min_signal_abs_bps > w[0].max_signal_abs_bps,
                "adjacent bins must be strictly disjoint: {:?} vs {:?}",
                w[0],
                w[1]
            );
            assert!(w[0].sample_n >= arb_types::MIN_CALIBRATION_BIN_SAMPLES);
            assert!(w[0].independent_clusters >= arb_types::MIN_CALIBRATION_BIN_CLUSTERS);
        }
        // 桶外高信号（如 250 bps）不会被任何桶覆盖
        assert!(!bins
            .iter()
            .any(|b| dec!(250) >= b.min_signal_abs_bps && dec!(250) <= b.max_signal_abs_bps));
    }

    #[test]
    fn t3_per_trade_cost_table_lookup_matches_t4_order_type_and_venue_isolation() {
        let now_ms = 1_780_000_000_000i64;
        let bucket = arb_types::NotionalBucket::classify(dec!(1000)).unwrap();
        let mk_obs = |ex: ExchangeId, sym: &str, side: Side, ot: arb_types::OrderType, fee: Decimal| {
            arb_types::CostObservation {
                key: arb_types::CostBucketKey::new(ex, sym, InstrumentType::Spot, side, ot, bucket),
                timestamp_ms: now_ms,
                explicit_fee_bps: fee,
                half_spread_bps: Decimal::ZERO,
                vwap_impact_bps: Decimal::ZERO,
                realization_slippage_bps: Decimal::ZERO,
                fx_drag_bps: Decimal::ZERO,
            }
        };
        // SOL/USDT 低成本 (2+3=5 bps)，ETH/USDT 高成本 (10+12=22 bps)，验证逐笔查表绝不混成均值
        let mut obs = Vec::new();
        for _ in 0..25 {
            obs.push(mk_obs(ExchangeId::Okx, "SOL/USDT", Side::Buy, arb_types::OrderType::IocLimit, dec!(2)));
            obs.push(mk_obs(ExchangeId::Binance, "SOL/USDT", Side::Sell, arb_types::OrderType::IocLimit, dec!(3)));
            obs.push(mk_obs(ExchangeId::Okx, "ETH/USDT", Side::Buy, arb_types::OrderType::IocLimit, dec!(10)));
            obs.push(mk_obs(ExchangeId::Binance, "ETH/USDT", Side::Sell, arb_types::OrderType::IocLimit, dec!(12)));
        }
        let table = arb_types::EmpiricalCostTable::from_observations(
            "parity_v1",
            now_ms + 86_400_000,
            arb_types::DEFAULT_COST_BUCKET_MIN_SAMPLES,
            &obs,
        );
        let lab = BacktestAndDecayLab::new();
        lab.bind_cost_table(table.clone());

        let ticks = vec![
            HistoricalMarketTick {
                timestamp_ms: now_ms,
                symbol: "SOL/USDT".into(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Spot,
                buy_bid: dec!(99.98),
                buy_ask: dec!(100.00),
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Spot,
                sell_bid: dec!(100.40),
                sell_ask: dec!(100.42),
                ..Default::default()
            }
            .with_explicit_five_level_l2(),
        ];
        let rep = lab.run_historical_tick_replay_with_fidelity(
            BacktestRequest {
                symbol: "SOL/USDT".into(),
                archetype: "spatial_taker_taker".into(),
                initial_capital_usd: dec!(50_000),
                order_notional_usd: dec!(1_000),
                min_net_spread_bps: dec!(5),
                network_latency_ms: 0,
                fee_bps_per_leg: Decimal::ZERO,
                ticks_count: 1,
            },
            &ticks,
            arb_types::DataFidelity::RawL2,
            Decimal::ONE,
        );
        assert_eq!(rep.executed_trades, 1);
        // SOL 两腿精确成本 = 2 + 3 = 5 bps（~$0.50），绝不会被 ETH 的 22 bps 拉高到 ~13.5 bps ($1.35)
        let t4_est = table
            .estimate_round_trip(
                &[
                    arb_types::CostLegQuery::unweighted(
                        ExchangeId::Okx,
                        "SOL/USDT",
                        InstrumentType::Spot,
                        Side::Buy,
                        arb_types::OrderType::IocLimit,
                        arb_types::OrderType::IocLimit,
                        false,
                    ),
                    arb_types::CostLegQuery::unweighted(
                        ExchangeId::Binance,
                        "SOL/USDT",
                        InstrumentType::Spot,
                        Side::Sell,
                        arb_types::OrderType::IocLimit,
                        arb_types::OrderType::IocLimit,
                        false,
                    ),
                ],
                dec!(1000),
                now_ms,
            )
            .expect("t4 estimate");
        assert_eq!(t4_est.p90_bps, dec!(5));
        let realized_fee_bps = (rep.total_fees_usd / rep.trade_samples[0].notional_usd) * dec!(10000);
        assert!(
            (realized_fee_bps - t4_est.p90_bps).abs() <= dec!(0.3),
            "T3 per-trade fee bps ({}) must match T4 estimate_round_trip ({})",
            realized_fee_bps,
            t4_est.p90_bps
        );
    }

    #[test]
    fn t3_bound_cost_table_missing_exit_bucket_and_cross_bucket_slippage_fail_closed() {
        let now_ms = 1_780_000_000_000i64;
        let mk_obs = |ex: ExchangeId,
                      inst: InstrumentType,
                      side: Side,
                      bucket: arb_types::NotionalBucket,
                      fee: Decimal| {
            arb_types::CostObservation {
                key: arb_types::CostBucketKey::new(
                    ex,
                    "SOL/USDT",
                    inst,
                    side,
                    arb_types::OrderType::IocLimit,
                    bucket,
                ),
                timestamp_ms: now_ms,
                explicit_fee_bps: fee,
                half_spread_bps: Decimal::ZERO,
                vwap_impact_bps: Decimal::ZERO,
                realization_slippage_bps: Decimal::ZERO,
                fx_drag_bps: Decimal::ZERO,
            }
        };

        // 1. 生命周期策略：仅提供入场桶 (Okx Buy / Binance Sell)，缺失离场桶 (Okx Sell / Binance Buy) -> 必须 Fail-Closed 为 Missed，严禁退回配置费率
        let mut entry_only_obs = Vec::new();
        for _ in 0..25 {
            entry_only_obs.push(mk_obs(
                ExchangeId::Okx,
                InstrumentType::Perp,
                Side::Buy,
                arb_types::NotionalBucket::Medium500,
                dec!(3),
            ));
            entry_only_obs.push(mk_obs(
                ExchangeId::Binance,
                InstrumentType::Perp,
                Side::Sell,
                arb_types::NotionalBucket::Medium500,
                dec!(3),
            ));
        }
        let entry_only_table = arb_types::EmpiricalCostTable::from_observations(
            "entry_only_v1",
            now_ms + 86_400_000,
            arb_types::DEFAULT_COST_BUCKET_MIN_SAMPLES,
            &entry_only_obs,
        );
        let lifecycle_ticks = vec![
            HistoricalMarketTick {
                timestamp_ms: now_ms,
                symbol: "SOL/USDT".into(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Perp,
                buy_bid: dec!(99.98),
                buy_ask: dec!(100.00),
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Perp,
                sell_bid: dec!(100.50),
                sell_ask: dec!(100.52),
                ..Default::default()
            }
            .with_explicit_five_level_l2(),
            HistoricalMarketTick {
                timestamp_ms: now_ms + 1_000,
                symbol: "SOL/USDT".into(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Perp,
                buy_bid: dec!(100.40),
                buy_ask: dec!(100.42),
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Perp,
                sell_bid: dec!(100.41),
                sell_ask: dec!(100.43),
                ..Default::default()
            }
            .with_explicit_five_level_l2(),
        ];
        let lab_missing = BacktestAndDecayLab::new();
        lab_missing.bind_cost_table(entry_only_table);
        let rep_missing = lab_missing.run_historical_tick_replay_with_fidelity(
            BacktestRequest {
                symbol: "SOL/USDT".into(),
                archetype: "perp_spatial_taker".into(),
                initial_capital_usd: dec!(50_000),
                order_notional_usd: dec!(1_000),
                min_net_spread_bps: dec!(5),
                network_latency_ms: 0,
                fee_bps_per_leg: Decimal::ZERO,
                ticks_count: lifecycle_ticks.len(),
            },
            &lifecycle_ticks,
            arb_types::DataFidelity::RawL2,
            Decimal::ONE,
        );
        assert_eq!(
            rep_missing.executed_trades, 0,
            "Lifecycle trade with missing exit bucket MUST fail closed as Missed"
        );
        assert!(rep_missing.missed_by_latency_decay >= 1);
        assert!(rep_missing.trade_samples.is_empty());

        // 2. 生命周期跨桶边界滑点：仅存在 Medium500 (<= $1000) 桶（无 Standard2000），下单名义 $1000 且成交后腿名义因价差超过 $1000
        //    -> 入场与退出统一查 pos.calibrated_notional_usd ($1000 -> Medium500)，不跨桶且不静默退回 sys_cfg
        let mut full_med_obs = entry_only_obs;
        for _ in 0..25 {
            full_med_obs.push(mk_obs(
                ExchangeId::Okx,
                InstrumentType::Perp,
                Side::Sell,
                arb_types::NotionalBucket::Medium500,
                dec!(15),
            ));
            full_med_obs.push(mk_obs(
                ExchangeId::Binance,
                InstrumentType::Perp,
                Side::Buy,
                arb_types::NotionalBucket::Medium500,
                dec!(15),
            ));
        }
        let full_med_table = arb_types::EmpiricalCostTable::from_observations(
            "med_only_v1",
            now_ms + 86_400_000,
            arb_types::DEFAULT_COST_BUCKET_MIN_SAMPLES,
            &full_med_obs,
        );
        let lab_med = BacktestAndDecayLab::new();
        lab_med.bind_cost_table(full_med_table);
        let rep_med = lab_med.run_historical_tick_replay_with_fidelity(
            BacktestRequest {
                symbol: "SOL/USDT".into(),
                archetype: "perp_spatial_taker".into(),
                initial_capital_usd: dec!(50_000),
                order_notional_usd: dec!(1_000),
                min_net_spread_bps: dec!(5),
                network_latency_ms: 0,
                fee_bps_per_leg: Decimal::ZERO,
                ticks_count: lifecycle_ticks.len(),
            },
            &lifecycle_ticks,
            arb_types::DataFidelity::RawL2,
            Decimal::ONE,
        );
        assert_eq!(rep_med.executed_trades, 1);
        // 经验往返总费 = 3+3+15+15 = 36 bps（~$3.60），远高于 sys_cfg 默认费率（~16 bps），证明未发生配置回退
        let realized_bps = (rep_med.total_fees_usd / dec!(1000)) * dec!(10000);
        assert!(
            realized_bps >= dec!(34.0),
            "Exit must use Medium500 empirical P90 (36 bps), not sys_cfg fallback; got {} bps",
            realized_bps
        );

        // 3. 原子策略部分成交踏空（BrokenHedge）：缺离场强平桶时 unwind_broken_hedge_immediately 必须 Fail-Closed 为 Missed
        let mut atomic_entry_obs = Vec::new();
        for _ in 0..25 {
            atomic_entry_obs.push(mk_obs(
                ExchangeId::Okx,
                InstrumentType::Spot,
                Side::Buy,
                arb_types::NotionalBucket::Medium500,
                dec!(4),
            ));
            atomic_entry_obs.push(mk_obs(
                ExchangeId::Binance,
                InstrumentType::Spot,
                Side::Sell,
                arb_types::NotionalBucket::Medium500,
                dec!(4),
            ));
        }
        let atomic_table = arb_types::EmpiricalCostTable::from_observations(
            "atomic_no_exit_v1",
            now_ms + 86_400_000,
            arb_types::DEFAULT_COST_BUCKET_MIN_SAMPLES,
            &atomic_entry_obs,
        );
        // 信号帧有明显套利价差，50ms 延迟帧 Binance 卖价暴跌超过 IOC 护栏导致腿 1 踏空、仅腿 0 (Okx Buy) 成交触发 BrokenHedge
        let broken_ticks = vec![
            HistoricalMarketTick {
                timestamp_ms: now_ms,
                symbol: "SOL/USDT".into(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Spot,
                buy_bid: dec!(99.98),
                buy_ask: dec!(100.00),
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Spot,
                sell_bid: dec!(100.50),
                sell_ask: dec!(100.52),
                ..Default::default()
            }
            .with_explicit_five_level_l2(),
            HistoricalMarketTick {
                timestamp_ms: now_ms + 50,
                symbol: "SOL/USDT".into(),
                buy_exchange: ExchangeId::Okx,
                buy_instrument: InstrumentType::Spot,
                buy_bid: dec!(99.98),
                buy_ask: dec!(100.00),
                sell_exchange: ExchangeId::Binance,
                sell_instrument: InstrumentType::Spot,
                sell_bid: dec!(95.00),
                sell_ask: dec!(95.05),
                ..Default::default()
            }
            .with_explicit_five_level_l2(),
        ];
        let lab_atomic = BacktestAndDecayLab::new();
        lab_atomic.bind_cost_table(atomic_table);
        let rep_atomic = lab_atomic.run_historical_tick_replay_with_fidelity(
            BacktestRequest {
                symbol: "SOL/USDT".into(),
                archetype: "spatial_taker_taker".into(),
                initial_capital_usd: dec!(50_000),
                order_notional_usd: dec!(1_000),
                min_net_spread_bps: dec!(5),
                network_latency_ms: 50,
                fee_bps_per_leg: Decimal::ZERO,
                ticks_count: broken_ticks.len(),
            },
            &broken_ticks,
            arb_types::DataFidelity::RawL2,
            Decimal::ONE,
        );
        assert_eq!(
            rep_atomic.executed_trades, 0,
            "Atomic broken-hedge unwind with missing exit bucket MUST fail closed as Missed"
        );
        assert!(rep_atomic.missed_by_latency_decay >= 1);
    }

    #[test]
    fn p0_2_nested_out_of_fold_calibration_and_holdout_bin_gating_reject_in_sample_overfit_bins() {
        let lab = BacktestAndDecayLab::new();
        let t0 = 1_780_000_000_000i64;
        let step_ms = 50 * 86_400_000i64 / 600; // 2h/frame, 600 frames = 50 days

        // Case A: Anchor Train 0 (i < 96) 样本内暴利，但 OOS 折 (i >= 96) 在 50ms 延迟后反转亏损
        // -> 嵌套样本外分桶评估必须拒绝自证（is_promotable == false，calibration_bins 为空）
        let mut overfit_ticks = Vec::with_capacity(1200);
        for i in 0..600i64 {
            let ts = t0 + i * step_ms;
            let sig_sell = if i % 2 == 0 { dec!(101.40) } else { dec!(101.80) };
            let exec_sell = if i < 96 {
                sig_sell
            } else {
                // OOS 阶段信号发出后 50ms 价格回落至买价以下（仍处于宽 IOC 护栏内可成交但净亏损）
                dec!(99.96)
            };
            overfit_ticks.push(
                HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".into(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Spot,
                    buy_bid: dec!(99.98),
                    buy_ask: dec!(100.00),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Spot,
                    sell_bid: sig_sell,
                    sell_ask: sig_sell + dec!(0.02),
                    ..Default::default()
                }
                .with_explicit_five_level_l2(),
            );
            overfit_ticks.push(
                HistoricalMarketTick {
                    timestamp_ms: ts + 50,
                    symbol: "SOL/USDT".into(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Spot,
                    buy_bid: dec!(99.98),
                    buy_ask: dec!(100.00),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Spot,
                    sell_bid: exec_sell,
                    sell_ask: exec_sell + dec!(0.02),
                    ..Default::default()
                }
                .with_explicit_five_level_l2(),
            );
        }
        let req_a = BacktestRequest {
            symbol: "SOL/USDT".into(),
            archetype: "spatial_taker_taker".into(),
            initial_capital_usd: dec!(50_000),
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 50,
            fee_bps_per_leg: dec!(5),
            ticks_count: overfit_ticks.len(),
        };
        let wfo_a = lab.evaluate_purged_oos_block_validation(
            AlgorithmId::SpatialTakerTaker,
            &overfit_ticks,
            &req_a,
            arb_types::DataFidelity::RawL2,
            4,
            0,
            0.20,
        );
        assert!(
            !wfo_a.is_promotable,
            "Anchor-overfit strategy losing in OOS folds MUST NOT be promotable"
        );
        assert!(
            wfo_a.calibration_bins.is_empty(),
            "Unprofitable OOS bins must be pruned (got {:?})",
            wfo_a.calibration_bins
        );

        // Case B: Dev + OOS 折两个分桶均稳健盈利，但 Final Holdout 中 Bin 0 大赚而 Bin 1 反转亏损（总 Holdout 净利仍 > 0）
        // -> Stage 3 逐桶 Holdout 复核必须剔除亏损的 Bin 1 并因剩余分桶 < 2 拒绝晋级
        let mut holdout_bin_fail_ticks = Vec::with_capacity(1200);
        for i in 0..600i64 {
            let ts = t0 + i * step_ms;
            let is_bin1 = i % 2 == 1;
            let sig_sell = if is_bin1 { dec!(101.60) } else { dec!(100.80) };
            // Final Holdout (i >= 480) 中：Bin 0 (100.80 -> +80bps) 继续大赚，Bin 1 (101.60 -> 延迟帧跌到 100.05 < 扣费成本) 亏损
            let exec_sell = if i >= 480 && is_bin1 {
                dec!(100.04)
            } else {
                sig_sell
            };
            holdout_bin_fail_ticks.push(
                HistoricalMarketTick {
                    timestamp_ms: ts,
                    symbol: "SOL/USDT".into(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Spot,
                    buy_bid: dec!(99.98),
                    buy_ask: dec!(100.00),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Spot,
                    sell_bid: sig_sell,
                    sell_ask: sig_sell + dec!(0.02),
                    ..Default::default()
                }
                .with_explicit_five_level_l2(),
            );
            holdout_bin_fail_ticks.push(
                HistoricalMarketTick {
                    timestamp_ms: ts + 50,
                    symbol: "SOL/USDT".into(),
                    buy_exchange: ExchangeId::Okx,
                    buy_instrument: InstrumentType::Spot,
                    buy_bid: dec!(99.98),
                    buy_ask: dec!(100.00),
                    sell_exchange: ExchangeId::Binance,
                    sell_instrument: InstrumentType::Spot,
                    sell_bid: exec_sell,
                    sell_ask: exec_sell + dec!(0.02),
                    ..Default::default()
                }
                .with_explicit_five_level_l2(),
            );
        }
        let req_b = BacktestRequest {
            symbol: "SOL/USDT".into(),
            archetype: "spatial_taker_taker".into(),
            initial_capital_usd: dec!(50_000),
            order_notional_usd: dec!(1_000),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 50,
            fee_bps_per_leg: dec!(5),
            ticks_count: holdout_bin_fail_ticks.len(),
        };
        let wfo_b = lab.evaluate_purged_oos_block_validation(
            AlgorithmId::SpatialTakerTaker,
            &holdout_bin_fail_ticks,
            &req_b,
            arb_types::DataFidelity::RawL2,
            4,
            0,
            0.20,
        );
        assert!(
            !wfo_b.is_promotable,
            "Strategy with a losing bin on final_holdout MUST fail promotion even when aggregate holdout PnL is positive"
        );
        assert!(
            wfo_b.calibration_bins.len() < 2,
            "Failing Bin 1 must be pruned on final_holdout, leaving < 2 bins (got {:?})",
            wfo_b.calibration_bins
        );
        assert!(
            wfo_b
                .rejection_reasons
                .iter()
                .any(|r| r.starts_with("insufficient_holdout_verified_calibration_bins")),
            "Expected insufficient_holdout_verified_calibration_bins in {:?}",
            wfo_b.rejection_reasons
        );
    }

    #[test]
    fn wave2a_apply_historical_tick_records_taker_flow_exactly_once() {
        let store = MarketStore::new();
        let ts = 1_783_000_000_000i64;
        let tick = HistoricalMarketTick {
            timestamp_ms: ts,
            symbol: "SOL/USDT".to_string(),
            buy_exchange: ExchangeId::Okx,
            buy_instrument: InstrumentType::Perp,
            buy_bid: dec!(99.95),
            buy_ask: dec!(100.05),
            sell_exchange: ExchangeId::Binance,
            sell_instrument: InstrumentType::Perp,
            sell_bid: dec!(99.95),
            sell_ask: dec!(100.05),
            taker_buy_notional_usd: Some(dec!(125_000)),
            taker_sell_notional_usd: Some(dec!(45_000)),
            ..Default::default()
        }
        .with_explicit_five_level_l2();

        apply_historical_tick_to_store(&store, &tick, 1);
        let (buy_tot, sell_tot, trade_cnt, last_ts) = store
            .taker_flow_totals(ExchangeId::Binance, "SOL/USDT")
            .expect("taker flow totals must be recorded on primary venue");
        assert!(
            (buy_tot - 125_000.0).abs() < 1.0,
            "taker_buy_notional_usd must be recorded 1x ($125,000), never 2x ($250,000): got {}",
            buy_tot
        );
        assert!(
            (sell_tot - 45_000.0).abs() < 1.0,
            "taker_sell_notional_usd must be recorded 1x ($45,000), never 2x ($90,000): got {}",
            sell_tot
        );
        assert_eq!(trade_cnt, 2);
        assert_eq!(last_ts, ts);
    }

    #[test]
    fn r2_hedged_replay_basis_barrier_never_false_triggers_loss_take_profit_on_frame_zero() {
        let store = MarketStore::new();
        let sys_cfg = SystemConfig::default();
        let cost_ctx = ReplayCostContext {
            cost_table: None,
            cost_multiplier: Decimal::ONE,
        };
        let pf = AccountPortfolio::new_paper(&sys_cfg.paper, &ExchangeId::ALL);
        let t0 = 1_783_000_000_000i64;

        // 建仓：OKX Buy 10 SOL @ $100.00，Binance Sell 10 SOL @ $100.30 -> entry_basis_bps = +30.00 bps，target_exit_basis_bps = +12.00 bps
        // 单边经济名义本金 trade_notional_usd = $1,000（而非两腿和 $2,000）
        let legs = vec![
            LegFillDetail {
                leg: PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Okx,
                    symbol: "SOL/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: dec!(100.00),
                    quantity: dec!(10),
                    client_order_id: None,
                    reduce_only: false,
                },
                fill_price_native: dec!(100.00),
                quote_fx: Decimal::ONE,
                entry_fee_usd: dec!(0.50),
                leg_weight: Decimal::ONE,
                calibrated_leg_notional_usd: dec!(1000),
            },
            LegFillDetail {
                leg: PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Binance,
                    symbol: "SOL/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: dec!(100.30),
                    quantity: dec!(10),
                    client_order_id: None,
                    reduce_only: false,
                },
                fill_price_native: dec!(100.30),
                quote_fx: Decimal::ONE,
                entry_fee_usd: dec!(0.50),
                leg_weight: Decimal::ONE,
                calibrated_leg_notional_usd: dec!(1000),
            },
        ];
        for d in &legs {
            commit_replay_fill_to_portfolio(&pf, &d.leg, d.fill_price_native, d.quote_fx, dec!(0.0005));
        }
        let entry_basis_bps = compute_hedged_basis_bps_from_fills(&legs);
        assert_eq!(entry_basis_bps, dec!(30.00));

        let exit_plan = ExitPlan {
            lifecycle: PositionLifecycle::Hedged,
            max_hold_ms: 1_800_000,
            net_take_profit_bps: None,
            net_stop_loss_bps: None,
            target_exit_basis_bps: Some(dec!(12.00)),
            max_adverse_basis_widening_bps: Some(dec!(45.00)),
            trailing_activation_net_bps: None,
            trailing_retrace_bps: None,
            round_trip_fee_bps: dec!(20.00),
            normal_exit_collar_bps: dec!(25.00),
        };
        let mut active = vec![ActiveReplayPosition {
            algo: AlgorithmId::PerpBasisMeanReversion,
            lifecycle: PositionLifecycle::Hedged,
            route_key: "basis_mr:SOL/USDT".to_string(),
            symbol: "SOL/USDT".to_string(),
            venues: vec![ExchangeId::Binance, ExchangeId::Okx],
            entry_regime_tag: "tight_liquid".to_string(),
            entry_signal_abs_bps: dec!(30.00),
            opened_at_ms: t0,
            trade_notional_usd: dec!(1000),
            calibrated_notional_usd: dec!(1000),
            entry_estimated_cost_bps: dec!(20.00),
            entry_basis_bps,
            exit_plan,
            legs,
            peak_net_bps: Decimal::ZERO,
            accrued_funding_usd: Decimal::ZERO,
            next_funding_boundary_by_leg: HashMap::new(),
            pending_funding_rate_by_leg: HashMap::new(),
        }];
        let mut acc = ReplayDecimalAccumulator::new(dec!(10_000), 4);

        // 第 1 帧（t0 + 1s）：基差仍为 +32 bps（立即平仓卖 OKX bid=99.99、买回 Binance ask=100.31 将亏损 -$2.20）。
        // 旧代码传 (0, -net_bps = +22) 或轻微亏损 net_bps=-8 -> -net_bps=+8 <= +12 会误触 TAKE_PROFIT 亏损平仓！
        let mut frame1_books = HashMap::new();
        frame1_books.insert(
            MarketKey::new(ExchangeId::Okx, "SOL/USDT", InstrumentType::Perp),
            Arc::new(OrderBookSnapshot {
                exchange: ExchangeId::Okx,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Perp,
                bids: vec![PriceLevel::new(dec!(99.99), dec!(50))],
                asks: vec![PriceLevel::new(dec!(100.01), dec!(50))],
                timestamp_ms: t0 + 1_000,
                sequence: 1,
                source: FeedSource::LiveWs,
            }),
        );
        frame1_books.insert(
            MarketKey::new(ExchangeId::Binance, "SOL/USDT", InstrumentType::Perp),
            Arc::new(OrderBookSnapshot {
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Perp,
                bids: vec![PriceLevel::new(dec!(100.28), dec!(50))],
                asks: vec![PriceLevel::new(dec!(100.28), dec!(50))],
                timestamp_ms: t0 + 1_000,
                sequence: 1,
                source: FeedSource::LiveWs,
            }),
        );
        advance_active_replay_positions(
            &mut active,
            &frame1_books,
            &store,
            &sys_cfg,
            cost_ctx,
            &pf,
            t0 + 1_000,
            false,
            &mut acc,
        );
        assert_eq!(
            active.len(),
            1,
            "Hedged position MUST remain open while executable basis (+29 bps) > target (+12 bps)"
        );

        // 第 2 帧（t0 + 5s）：基差真实收敛至 +5 bps <= +12 bps（OKX bid=100.00，Binance ask=100.05 -> 毛利 +$2.50，净利 > 0）-> 真实触发 TAKE_PROFIT！
        let mut frame2_books = frame1_books;
        frame2_books.insert(
            MarketKey::new(ExchangeId::Okx, "SOL/USDT", InstrumentType::Perp),
            Arc::new(OrderBookSnapshot {
                exchange: ExchangeId::Okx,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Perp,
                bids: vec![PriceLevel::new(dec!(100.00), dec!(50))],
                asks: vec![PriceLevel::new(dec!(100.02), dec!(50))],
                timestamp_ms: t0 + 5_000,
                sequence: 2,
                source: FeedSource::LiveWs,
            }),
        );
        frame2_books.insert(
            MarketKey::new(ExchangeId::Binance, "SOL/USDT", InstrumentType::Perp),
            Arc::new(OrderBookSnapshot {
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Perp,
                bids: vec![PriceLevel::new(dec!(100.03), dec!(50))],
                asks: vec![PriceLevel::new(dec!(100.05), dec!(50))],
                timestamp_ms: t0 + 5_000,
                sequence: 2,
                source: FeedSource::LiveWs,
            }),
        );
        advance_active_replay_positions(
            &mut active,
            &frame2_books,
            &store,
            &sys_cfg,
            cost_ctx,
            &pf,
            t0 + 5_000,
            false,
            &mut acc,
        );
        assert!(active.is_empty(), "Hedged position must close on true basis convergence");
        assert_eq!(acc.executed_trades, 1);
        assert!(acc.trade_samples[0].net_pnl_usd > Decimal::ZERO);
        assert_eq!(acc.trade_samples[0].notional_usd, dec!(1000));
    }

    #[test]
    fn r2_pair_replay_cost_context_queries_per_leg_notional_bucket_with_beta_weights() {
        let sys_cfg = SystemConfig::default();
        let now_ms = 1_765_000_000_000i64;
        // 仅在单腿 Medium500 ($600 落入 Medium500) 注入样本，Standard2000 ($1,200) 故意留空桶！
        let bucket_600 = arb_types::NotionalBucket::classify(dec!(600));
        let bucket_1200 = arb_types::NotionalBucket::classify(dec!(1200));
        assert_ne!(bucket_600, bucket_1200);
        let mut obs = Vec::new();
        for _ in 0..25 {
            for side in [Side::Buy, Side::Sell] {
                obs.push(arb_types::CostObservation {
                    key: arb_types::CostBucketKey::new(
                        ExchangeId::Binance,
                        "BTC/USDT",
                        InstrumentType::Perp,
                        side,
                        arb_types::OrderType::IocLimit,
                        bucket_600.expect("600 USD must classify into Medium500"),
                    ),
                    timestamp_ms: now_ms,
                    explicit_fee_bps: dec!(5.0),
                    half_spread_bps: dec!(0.6),
                    vwap_impact_bps: dec!(0.4),
                    realization_slippage_bps: Decimal::ZERO,
                    fx_drag_bps: Decimal::ZERO,
                });
                obs.push(arb_types::CostObservation {
                    key: arb_types::CostBucketKey::new(
                        ExchangeId::Binance,
                        "ETH/USDT",
                        InstrumentType::Perp,
                        side,
                        arb_types::OrderType::IocLimit,
                        bucket_600.expect("600 USD must classify into Medium500"),
                    ),
                    timestamp_ms: now_ms,
                    explicit_fee_bps: dec!(5.0),
                    half_spread_bps: dec!(2.2),
                    vwap_impact_bps: dec!(1.8),
                    realization_slippage_bps: Decimal::ZERO,
                    fx_drag_bps: Decimal::ZERO,
                });
            }
        }
        let table = arb_types::EmpiricalCostTable::from_observations(
            "pair_replay_v1",
            now_ms + 3_600_000,
            20,
            &obs,
        );
        let cost_ctx = ReplayCostContext {
            cost_table: Some(&table),
            cost_multiplier: Decimal::ONE,
        };
        let opp = ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::nil(),
            strategy: arb_types::StrategyKind::Spatial,
            algorithm: AlgorithmId::QuantPairMeanReversion,
            route_key: "pair:BTC-ETH".to_string(),
            summary: "Pair MR".to_string(),
            raw_spread_bps: dec!(30.0),
            estimated_cost_bps: Decimal::ZERO,
            factor_score_bps: Decimal::ZERO,
            notional_usd: dec!(1200),
            edge_estimate: None,
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "BTC/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: dec!(60000),
                    quantity: dec!(0.01), // $600 (w_0 = 0.5)
                    client_order_id: None,
                    reduce_only: false,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: dec!(3000),
                    quantity: dec!(0.20), // $600 (w_1 = 0.5)
                    client_order_id: None,
                    reduce_only: false,
                },
            ],
            detected_at_ms: now_ms,
            intent_kind: arb_types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };

        let sizing = resolve_opportunity_leg_cost_sizing(&opp);
        assert_eq!(sizing.len(), 2);
        assert_eq!(sizing[0], (dec!(0.5), dec!(600)));
        assert_eq!(sizing[1], (dec!(0.5), dec!(600)));

        // BTC 往返 2 * (5.0 + 0.6 + 0.4) = 12.0 bps，ETH 往返 2 * (5.0 + 2.2 + 1.8) = 18.0 bps；
        // 按 w_0 = 0.5, w_1 = 0.5 加权且命中单腿 $600 经验桶 -> 0.5 * 12 + 0.5 * 18 = 15.0 bps（绝非 30 bps，更不因 $1,200 落空桶退化）！
        let pair_cost_bps = cost_ctx.estimate_opportunity_cost_bps(
            &sys_cfg,
            AlgorithmId::QuantPairMeanReversion,
            &opp,
        );
        assert_eq!(pair_cost_bps, dec!(15));
    }
}
