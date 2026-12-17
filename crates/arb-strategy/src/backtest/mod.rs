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
}

impl HistoricalMarketTick {
    /// 显式附加 5 档 L2 深度阶梯（总深度严格等于原 Top-1 数量，用于 L2 策略确定性重放测试；默认不自动开启）。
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
        }
    }
}

/// 单笔线上机会在 `t+50ms` 与 `t+150ms` 的真实盘口边际衰减采样点。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlphaDecaySample {
    pub opportunity_id: Uuid,
    pub symbol: String,
    pub route_key: String,
    pub initial_net_edge_bps: Decimal,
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
}

impl BacktestAndDecayLab {
    /// 创建空状态回测与信号衰减实验室。
    pub fn new() -> Self {
        Self::default()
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
                initial_net_edge_bps: opp.net_edge_bps,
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
        let fx = store.try_venue_quote_to_usdt_rate_at(leg.exchange, &leg.symbol, now_ms)?;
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
        Some(opp.net_edge_bps + (sum_drift / Decimal::from(opp.legs.len() as u64)))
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
        Some(opp.net_edge_bps + drift_bps)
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
        let amortized_fee_bps = opp.estimated_fees_bps / eff_cycles;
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
        let amortized_fee_bps = opp.estimated_fees_bps / eff_cycles_24h;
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
                Some(gross_bps - opp.estimated_fees_bps)
            }
            Side::Sell => {
                let anchor_buy_vwap =
                    anchor_book.vwap_buy_base(anchor_leg.quantity)?.avg_price * anchor_fx;
                if anchor_buy_vwap <= Decimal::ZERO || anchor_buy_vwap >= maker_bid {
                    return Some(EXPIRED_MAKER_SIGNAL_PENALTY_BPS);
                }
                let gross_bps = ((maker_ask - anchor_buy_vwap) / anchor_buy_vwap) * BPS_SCALE;
                Some(gross_bps - opp.estimated_fees_bps)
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
        let baseline_mean_bps = init_exec_spread_bps - opp.gross_edge_bps;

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
        let cur_spread_bps = ((cur_sell_px - cur_buy_px) / cur_buy_px) * BPS_SCALE;
        Some((cur_spread_bps - baseline_mean_bps) - opp.estimated_fees_bps)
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
        Some((gross_mult - Decimal::ONE) * BPS_SCALE - opp.estimated_fees_bps)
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
        Some(((s_bid - b_ask) / b_ask) * BPS_SCALE - opp.estimated_fees_bps)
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
        let sum_init: Decimal = guard.iter().map(|s| s.initial_net_edge_bps).sum();
        let sum_decay: Decimal = guard
            .iter()
            .map(|s| (s.initial_net_edge_bps - s.edge_after_50ms_bps).max(Decimal::ZERO))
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
        self.run_historical_tick_replay(req, &pq_ticks)
    }

    /// 在隔离 `MarketStore`、`AccountPortfolio` 与 `QuantAlphaEngine` 上逐时间帧回放 `HistoricalMarketTick` 序列：
    /// 仅当 `StrategyPluginRegistry::evaluate_algorithm` 真实产出 `ArbitrageOpportunity` 时才在 `t + network_latency_ms` 延迟帧逐腿撮合。
    pub fn run_historical_tick_replay(
        &self,
        req: BacktestRequest,
        ticks: &[HistoricalMarketTick],
    ) -> BacktestReport {
        if ticks.is_empty() {
            let empty = ReplayDecimalAccumulator::new(req.initial_capital_usd, 0).finalize(req, 0, 0);
            *self.last_backtest.write() = Some(empty.clone());
            return empty;
        }

        let store = MarketStore::new();
        let registry = StrategyPluginRegistry::with_builtin_25();
        let Some(algo) = AlgorithmId::from_archetype_key(&req.archetype) else {
            let empty =
                ReplayDecimalAccumulator::new(req.initial_capital_usd, 0).finalize(req, 0, 0);
            *self.last_backtest.write() = Some(empty.clone());
            return empty;
        };

        let sys_cfg = configure_replay_system_config(&req, ticks);
        let portfolio = build_replay_portfolio(&sys_cfg, algo, ticks);
        let quant_engine = QuantAlphaEngine::new();
        if let Some(trainer) = self.ml_trainer.read().clone() {
            quant_engine.bind_auto_trainer(trainer);
        }
        let spec_provider_arc = self.spec_provider.read().clone();

        let frames = group_ticks_into_time_frames(ticks);
        let timeline_books = precompute_frame_books(&frames);
        let mut active_symbols: Vec<String> = Vec::new();
        let mut discovered_cycles: Vec<TriangularCycleConfig> =
            sys_cfg.strategies.triangular.cycles.clone();

        let mut acc = ReplayDecimalAccumulator::new(req.initial_capital_usd, frames.len());
        let mut active_positions: Vec<ActiveReplayPosition> = Vec::new();
        let mut cooldown_until_ms = i64::MIN;
        let last_frame_idx = frames.len().saturating_sub(1);

        for (frame_idx, (frame_ts, frame_ticks)) in frames.iter().enumerate() {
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
                &portfolio,
                *frame_ts,
                is_last_frame,
                &mut acc,
            );

            // 2. 在当前帧评估策略信号，严格使用因果延迟帧并复用 PositionLifecycle / ExitPlan。
            if *frame_ts >= cooldown_until_ms {
                let ctx = StrategyPluginEvalContext {
                    sys_cfg: &sys_cfg,
                    symbols: &active_symbols,
                    triangular_cycles: &discovered_cycles,
                    store: &store,
                    portfolio: Some(&portfolio),
                    quant_engine: Some(&quant_engine),
                    spec_provider: spec_provider_arc.as_deref(),
                    now_ms: *frame_ts,
                };
                let opps = registry.evaluate_algorithm(algo, &ctx);
                if let Some(raw_opp) = opps.first() {
                    let has_overlap = active_positions.iter().any(|p| {
                        p.route_key == raw_opp.route_key
                            || (p.lifecycle != PositionLifecycle::None
                                && raw_opp.legs.first().is_some_and(|l| l.symbol == p.symbol))
                    });
                    if !has_overlap {
                        let mut scaled_opp = raw_opp.clone();
                        scale_replay_opportunity_notional(&mut scaled_opp, req.order_notional_usd);
                        let exec_idx_opt = find_first_causal_exec_frame(
                            &frames,
                            frame_idx,
                            req.network_latency_ms,
                        );
                        match exec_idx_opt {
                            None => {
                                acc.record_execution_outcome(
                                    DelayedExecutionOutcome::AllLegsMissedByLatency,
                                );
                            }
                            Some(exec_frame_idx) => {
                                dispatch_replay_opportunity_entry(
                                    &scaled_opp,
                                    algo,
                                    req.network_latency_ms,
                                    &store,
                                    &sys_cfg,
                                    &portfolio,
                                    &frames,
                                    &timeline_books,
                                    exec_frame_idx,
                                    &mut active_positions,
                                    &mut acc,
                                    &mut cooldown_until_ms,
                                );
                            }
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
                &sys_cfg,
            );
            acc.observe_mtm_equity(unrealized_mtm_usd, frame_idx, frames.len());
        }

        let first_ts = frames.first().map_or(0, |(ts, _)| *ts);
        let last_ts = frames.last().map_or(0, |(ts, _)| *ts);
        let elapsed_ms = last_ts.saturating_sub(first_ts);
        let report = acc.finalize(req, ticks.len(), elapsed_ms);
        *self.last_backtest.write() = Some(report.clone());
        report
    }

    /// 按经济逻辑家族（`StrategyFamily`）执行统一 Walk-Forward 多重检验评估（P1 #11）：
    /// 对同族全部变体施加家族规模多重检验 `t-stat` 门槛，淘汰过拟合变体并输出晋升/下架清单。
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

        let mut is_oos_pairs = Vec::with_capacity(members.len());
        let mid_split = ticks.len() / 2;
        for algo in members {
            let req = BacktestRequest {
                archetype: algo.archetype_key().to_string(),
                ..base_req.clone()
            };
            let rep = self.run_historical_tick_replay(req.clone(), ticks);
            let is_sharpe = if mid_split >= 4 {
                self.run_historical_tick_replay(req.clone(), &ticks[..mid_split])
                    .sharpe_ratio
                    .to_f64()
                    .unwrap_or(0.0)
            } else {
                rep.sharpe_ratio.to_f64().unwrap_or(0.0)
            };
            let oos_sharpe = if mid_split >= 4 {
                self.run_historical_tick_replay(req, &ticks[mid_split..])
                    .sharpe_ratio
                    .to_f64()
                    .unwrap_or(0.0)
            } else {
                rep.sharpe_ratio.to_f64().unwrap_or(0.0)
            };
            is_oos_pairs.push((is_sharpe, oos_sharpe));

            let sharpe_f = rep.sharpe_ratio.to_f64().unwrap_or(0.0);
            let dsr_f = rep.deflated_sharpe_prob.to_f64().unwrap_or(0.0);
            let passed = rep.executed_trades >= 6
                && rep.net_pnl_usd > Decimal::ZERO
                && sharpe_f >= required_sharpe
                && dsr_f >= 0.90;
            if passed {
                promoted.push(algo);
            } else {
                decommissioned.push(algo);
            }
            variants.push(FamilyVariantOutcome {
                algorithm: algo,
                executed_trades: rep.executed_trades,
                net_pnl_usd: rep.net_pnl_usd,
                max_drawdown_usd: rep.max_drawdown_usd,
                sharpe_ratio: rep.sharpe_ratio,
                deflated_sharpe_prob: rep.deflated_sharpe_prob,
                passed_family_gate: passed,
            });
        }
        let family_pbo = compute_block_pbo_probability(&is_oos_pairs);
        if family_pbo > 0.45 {
            for v in &mut variants {
                v.passed_family_gate = false;
            }
            decommissioned.extend(promoted.drain(..));
        }

        FamilyWalkForwardReport {
            family,
            required_sharpe: Decimal::from_f64(required_sharpe)
                .unwrap_or(dec!(1.5))
                .round_dp(2),
            pbo_overfitting_prob: Decimal::from_f64(family_pbo)
                .unwrap_or(Decimal::ONE)
                .round_dp(4),
            variants,
            promoted_algorithms: promoted,
            decommissioned_algorithms: decommissioned,
        }
    }

    /// 1× / 2× / 3× 手续费压力测试套件：在同一历史行情上分别以 1 倍、2 倍、3 倍费率重放，检验策略边际衰减单调性。
    pub fn run_fee_stress_suite(
        &self,
        base_req: BacktestRequest,
        ticks: &[HistoricalMarketTick],
    ) -> [BacktestReport; 3] {
        let mut req_1x = base_req.clone();
        req_1x.fee_bps_per_leg = base_req.fee_bps_per_leg.max(Decimal::ZERO);
        let mut req_2x = base_req.clone();
        req_2x.fee_bps_per_leg = req_1x.fee_bps_per_leg * dec!(2);
        let mut req_3x = base_req;
        req_3x.fee_bps_per_leg = req_1x.fee_bps_per_leg * dec!(3);
        [
            self.run_historical_tick_replay(req_1x, ticks),
            self.run_historical_tick_replay(req_2x, ticks),
            self.run_historical_tick_replay(req_3x, ticks),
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
    opened_at_ms: i64,
    entry_notional_usd: Decimal,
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
            equity_curve: if total_frames == 0 {
                vec![initial_capital_usd.round_dp(2)]
            } else {
                Vec::with_capacity(64)
            },
        }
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

    fn finalize(self, req: BacktestRequest, ticks_replayed: usize, elapsed_ms: i64) -> BacktestReport {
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
        }
    }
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
    let median_oos = oos_sorted[oos_sorted.len() / 2];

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
        .filter(|(_, _, oos_s)| *oos_s <= median_oos)
        .count();
    (underperformers as f64 / top_half as f64).clamp(0.0, 1.0)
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

fn precompute_frame_books(
    frames: &[(i64, &[HistoricalMarketTick])],
) -> Vec<HashMap<MarketKey, OrderBookSnapshot>> {
    let mut running: HashMap<MarketKey, OrderBookSnapshot> = HashMap::new();
    let mut snapshots = Vec::with_capacity(frames.len());
    for (f_idx, (_, slice)) in frames.iter().enumerate() {
        for (s_i, tick) in slice.iter().enumerate() {
            let seq = ((f_idx as u64) << 16) + (s_i as u64) + 1;
            let (b_book, s_book) = build_books_from_tick(tick, seq);
            running.insert(b_book.key(), b_book);
            running.insert(s_book.key(), s_book);
        }
        snapshots.push(running.clone());
    }
    snapshots
}

/// 严格因果延迟帧查找（P0 #5）：
/// - `latency_ms == 0` 返回信号帧本身；
/// - `latency_ms > 0` 绝不回落到 `0ms` 信号帧：优先返回严格位于 `(signal_ts, target_ts]` 内的最新帧；
///   若该区间无更新，则取严格晚于 `target_ts` 的首帧（前提是采样间隔 `<= MAX_CAUSAL_EXEC_FRAME_GAP_MS`），
///   否则 Fail-Closed 返回 `None`（`NoMarketData` / `MissedByLatency`）。
fn find_first_causal_exec_frame(
    frames: &[(i64, &[HistoricalMarketTick])],
    signal_frame_idx: usize,
    latency_ms: u64,
) -> Option<usize> {
    if latency_ms == 0 {
        return Some(signal_frame_idx);
    }
    let signal_ts = frames[signal_frame_idx].0;
    let target_ts = signal_ts.saturating_add(latency_ms as i64);
    let mut latest_in_window: Option<usize> = None;
    for (offset, (ts, _)) in frames[signal_frame_idx..].iter().enumerate().skip(1) {
        let idx = signal_frame_idx + offset;
        if *ts <= target_ts {
            latest_in_window = Some(idx);
        } else {
            if latest_in_window.is_some() {
                return latest_in_window;
            }
            return (ts.saturating_sub(target_ts) <= MAX_CAUSAL_EXEC_FRAME_GAP_MS).then_some(idx);
        }
    }
    latest_in_window
}

/// 在延迟帧执行建仓撮合：原子无持仓策略当帧结算，生命周期头寸策略打开 `ActiveReplayPosition` 并同步 `AccountPortfolio` 库存（P0 #5）。
#[allow(clippy::too_many_arguments)]
fn dispatch_replay_opportunity_entry(
    opp: &ArbitrageOpportunity,
    algo: AlgorithmId,
    network_latency_ms: u64,
    store: &MarketStore,
    sys_cfg: &SystemConfig,
    portfolio: &AccountPortfolio,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &[HashMap<MarketKey, OrderBookSnapshot>],
    exec_frame_idx: usize,
    active_positions: &mut Vec<ActiveReplayPosition>,
    acc: &mut ReplayDecimalAccumulator,
    cooldown_until_ms: &mut i64,
) {
    let _exec_ts = frames[exec_frame_idx].0;
    let lifecycle = opp.effective_position_lifecycle();

    if lifecycle == PositionLifecycle::None {
        let (outcome, done_ts) = simulate_atomic_opportunity_entry(
            opp,
            algo,
            network_latency_ms,
            store,
            sys_cfg,
            frames,
            timeline_books,
            exec_frame_idx,
        );
        acc.record_execution_outcome(outcome);
        *cooldown_until_ms = done_ts.saturating_add(REPLAY_SIGNAL_COOLDOWN_MS);
        return;
    }

    let entry_res = simulate_lifecycle_opportunity_entry(
        opp,
        algo,
        network_latency_ms,
        store,
        sys_cfg,
        frames,
        timeline_books,
        exec_frame_idx,
    );
    match entry_res {
        LifecycleEntryResult::Missed => {
            acc.record_execution_outcome(DelayedExecutionOutcome::AllLegsMissedByLatency);
        }
        LifecycleEntryResult::BrokenHedge(outcome, done_ts) => {
            acc.record_execution_outcome(outcome);
            *cooldown_until_ms = done_ts.saturating_add(REPLAY_SIGNAL_COOLDOWN_MS);
        }
        LifecycleEntryResult::Opened {
            fill_frame_idx,
            filled_legs,
        } => {
            let fill_ts = frames[fill_frame_idx].0;
            let entry_notional_usd = filled_legs
                .iter()
                .map(|d| d.fill_price_native * d.leg.quantity * d.quote_fx)
                .fold(Decimal::ZERO, |a, b| a + b)
                .max(dec!(1));
            let rt_fees_bps = opp
                .cost_breakdown
                .map(|c| c.explicit_fee_bps())
                .unwrap_or_else(|| opp.estimated_fees_bps.max(dec!(4.0)));
            let exit_plan = opp
                .exit_plan
                .clone()
                .or_else(|| {
                    ExitPlan::derive_for_opportunity(
                        algo,
                        opp.net_edge_bps,
                        Some(opp.gross_edge_bps),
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
            update_replay_portfolio_perp_delta(portfolio, &filled_legs, true);
            active_positions.push(ActiveReplayPosition {
                algo,
                lifecycle,
                route_key: opp.route_key.clone(),
                symbol,
                opened_at_ms: fill_ts,
                entry_notional_usd,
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

fn update_replay_portfolio_perp_delta(
    portfolio: &AccountPortfolio,
    legs: &[LegFillDetail],
    is_open: bool,
) {
    let mut updates: Vec<(ExchangeId, String, Decimal)> = Vec::new();
    for d in legs {
        if d.leg.instrument != InstrumentType::Perp {
            continue;
        }
        let signed = match d.leg.side {
            Side::Buy => d.leg.quantity,
            Side::Sell => -d.leg.quantity,
        };
        let delta = if is_open { signed } else { -signed };
        let cur = portfolio.perp_position(d.leg.exchange, &d.leg.symbol);
        updates.push((d.leg.exchange, d.leg.symbol.clone(), cur + delta));
    }
    if !updates.is_empty() {
        portfolio.sync_live_perp_positions(&updates);
    }
}

#[allow(clippy::too_many_arguments)]
fn simulate_atomic_opportunity_entry(
    opp: &ArbitrageOpportunity,
    algo: AlgorithmId,
    network_latency_ms: u64,
    store: &MarketStore,
    sys_cfg: &SystemConfig,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &[HashMap<MarketKey, OrderBookSnapshot>],
    exec_frame_idx: usize,
) -> (DelayedExecutionOutcome, i64) {
    let exec_ts = frames[exec_frame_idx].0;
    let exec_books = &timeline_books[exec_frame_idx];
    let collar_bps = compute_tight_entry_ioc_collar_bps(opp.net_edge_bps, network_latency_ms);
    let mut filled_legs = Vec::with_capacity(opp.legs.len());
    for leg in &opp.legs {
        let key = MarketKey::new(leg.exchange, leg.symbol.clone(), leg.instrument);
        let Some(book) = exec_books.get(&key) else {
            continue;
        };
        if let Some(fill_px) = try_fill_ioc_leg_with_collar(leg, book, collar_bps) {
            let Some(fx) = resolve_quote_usd_rate(&leg.symbol, leg.exchange, exec_books, store) else {
                return (DelayedExecutionOutcome::AllLegsMissedByLatency, exec_ts);
            };
            let fee_rate = taker_fee_rate_for_leg(sys_cfg, leg);
            let entry_fee_usd = fill_px * leg.quantity * fx * fee_rate;
            filled_legs.push(LegFillDetail {
                leg: leg.clone(),
                fill_price_native: fill_px,
                quote_fx: fx,
                entry_fee_usd,
            });
        }
    }
    if filled_legs.is_empty() {
        return (DelayedExecutionOutcome::AllLegsMissedByLatency, exec_ts);
    }
    if filled_legs.len() < opp.legs.len() {
        return (
            unwind_broken_hedge_immediately(&filled_legs, exec_books, sys_cfg),
            exec_ts,
        );
    }
    let settled = match algo {
        AlgorithmId::AutoGraphTriangular | AlgorithmId::StablecoinBridgeFx => {
            if filled_legs.len() == 3 {
                settle_three_leg_spot_cycle(&filled_legs, sys_cfg)
            } else {
                settle_one_way_spot_spatial(&filled_legs)
            }
        }
        _ => settle_one_way_spot_spatial(&filled_legs),
    };
    (settled, exec_ts)
}

#[allow(clippy::too_many_arguments)]
fn simulate_lifecycle_opportunity_entry(
    opp: &ArbitrageOpportunity,
    algo: AlgorithmId,
    network_latency_ms: u64,
    store: &MarketStore,
    sys_cfg: &SystemConfig,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &[HashMap<MarketKey, OrderBookSnapshot>],
    exec_frame_idx: usize,
) -> LifecycleEntryResult {
    let exec_ts = frames[exec_frame_idx].0;
    if opp.legs.is_empty() {
        return LifecycleEntryResult::Missed;
    }

    if algo.is_maker_first_hedge() && opp.legs.len() == 2 {
        let maker_leg = &opp.legs[0];
        let anchor_leg = &opp.legs[1];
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
        // GTX 非交叉入簿校验
        let Some(entry_book) = timeline_books[exec_frame_idx].get(&maker_key) else {
            return LifecycleEntryResult::Missed;
        };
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
        let deadline_ts = exec_ts.saturating_add(REPLAY_MAKER_RESTING_WINDOW_MS);
        let Some(fill_frame_idx) = find_strict_maker_trade_through_frame(
            maker_leg,
            &maker_key,
            frames,
            timeline_books,
            exec_frame_idx,
            deadline_ts,
        ) else {
            return LifecycleEntryResult::Missed;
        };
        let fill_books = &timeline_books[fill_frame_idx];
        let Some(fx0) = resolve_quote_usd_rate(&maker_leg.symbol, maker_leg.exchange, fill_books, store) else {
            return LifecycleEntryResult::Missed;
        };
        let maker_fee = maker_leg.expected_price
            * maker_leg.quantity
            * fx0
            * sys_cfg
                .exchanges
                .maker_fee_rate(maker_leg.exchange, maker_leg.instrument);
        let maker_detail = LegFillDetail {
            leg: maker_leg.clone(),
            fill_price_native: maker_leg.expected_price,
            quote_fx: fx0,
            entry_fee_usd: maker_fee,
        };
        let anchor_px_opt = fill_books.get(&anchor_key).and_then(|ab| match anchor_leg.side {
            Side::Buy => ab.vwap_buy_base(anchor_leg.quantity).map(|f| f.avg_price),
            Side::Sell => ab.vwap_sell_base(anchor_leg.quantity).map(|f| f.avg_price),
        });
        let Some(anchor_px) = anchor_px_opt else {
            let broken = unwind_broken_hedge_immediately(&[maker_detail], fill_books, sys_cfg);
            return LifecycleEntryResult::BrokenHedge(broken, frames[fill_frame_idx].0);
        };
        let Some(fx1) = resolve_quote_usd_rate(&anchor_leg.symbol, anchor_leg.exchange, fill_books, store) else {
            return LifecycleEntryResult::Missed;
        };
        let anchor_fee =
            anchor_px * anchor_leg.quantity * fx1 * taker_fee_rate_for_leg(sys_cfg, anchor_leg);
        return LifecycleEntryResult::Opened {
            fill_frame_idx,
            filled_legs: vec![
                maker_detail,
                LegFillDetail {
                    leg: anchor_leg.clone(),
                    fill_price_native: anchor_px,
                    quote_fx: fx1,
                    entry_fee_usd: anchor_fee,
                },
            ],
        };
    }

    if algo.is_single_leg_passive_maker() && opp.legs.len() == 1 {
        let maker_leg = &opp.legs[0];
        if maker_leg.exchange == ExchangeId::Hyperliquid {
            return LifecycleEntryResult::Missed;
        }
        let key =
            MarketKey::new(maker_leg.exchange, maker_leg.symbol.clone(), maker_leg.instrument);
        let Some(entry_book) = timeline_books[exec_frame_idx].get(&key) else {
            return LifecycleEntryResult::Missed;
        };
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
        let deadline_ts = exec_ts.saturating_add(REPLAY_SINGLE_PASSIVE_RESTING_WINDOW_MS);
        let Some(fill_frame_idx) = find_strict_maker_trade_through_frame(
            maker_leg,
            &key,
            frames,
            timeline_books,
            exec_frame_idx,
            deadline_ts,
        ) else {
            return LifecycleEntryResult::Missed;
        };
        let fill_books = &timeline_books[fill_frame_idx];
        let Some(fx) = resolve_quote_usd_rate(&maker_leg.symbol, maker_leg.exchange, fill_books, store) else {
            return LifecycleEntryResult::Missed;
        };
        let maker_fee = maker_leg.expected_price
            * maker_leg.quantity
            * fx
            * sys_cfg
                .exchanges
                .maker_fee_rate(maker_leg.exchange, maker_leg.instrument);
        return LifecycleEntryResult::Opened {
            fill_frame_idx,
            filled_legs: vec![LegFillDetail {
                leg: maker_leg.clone(),
                fill_price_native: maker_leg.expected_price,
                quote_fx: fx,
                entry_fee_usd: maker_fee,
            }],
        };
    }

    let exec_books = &timeline_books[exec_frame_idx];
    let collar_bps = compute_tight_entry_ioc_collar_bps(opp.net_edge_bps, network_latency_ms);
    let mut filled_legs = Vec::with_capacity(opp.legs.len());
    for leg in &opp.legs {
        let key = MarketKey::new(leg.exchange, leg.symbol.clone(), leg.instrument);
        let Some(book) = exec_books.get(&key) else {
            continue;
        };
        if let Some(fill_px) = try_fill_ioc_leg_with_collar(leg, book, collar_bps) {
            let Some(fx) = resolve_quote_usd_rate(&leg.symbol, leg.exchange, exec_books, store) else {
                return LifecycleEntryResult::Missed;
            };
            let fee_rate = taker_fee_rate_for_leg(sys_cfg, leg);
            let entry_fee_usd = fill_px * leg.quantity * fx * fee_rate;
            filled_legs.push(LegFillDetail {
                leg: leg.clone(),
                fill_price_native: fill_px,
                quote_fx: fx,
                entry_fee_usd,
            });
        }
    }
    if filled_legs.is_empty() {
        return LifecycleEntryResult::Missed;
    }
    if filled_legs.len() < opp.legs.len() {
        let broken = unwind_broken_hedge_immediately(&filled_legs, exec_books, sys_cfg);
        return LifecycleEntryResult::BrokenHedge(broken, exec_ts);
    }
    LifecycleEntryResult::Opened {
        fill_frame_idx: exec_frame_idx,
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
    cur_books: &HashMap<MarketKey, OrderBookSnapshot>,
    store: &MarketStore,
    sys_cfg: &SystemConfig,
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
                    *next_boundary = next_boundary.saturating_add(interval_ms);
                }
                pos.pending_funding_rate_by_leg
                    .insert(leg_key, tick.funding_rate);
            }
        }

        // 2. 按当前帧悲观市价扫盘评估净盈亏与退出屏障
        let (price_pnl_usd, entry_fees_usd, est_exit_fees_usd) =
            evaluate_position_markout_usd(&pos, cur_books, sys_cfg);
        let gross_bps =
            ((price_pnl_usd + pos.accrued_funding_usd) / pos.entry_notional_usd.max(dec!(1)))
                * BPS_SCALE;
        let net_pnl_usd =
            price_pnl_usd + pos.accrued_funding_usd - entry_fees_usd - est_exit_fees_usd;
        let net_bps = (net_pnl_usd / pos.entry_notional_usd.max(dec!(1))) * BPS_SCALE;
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
                PositionLifecycle::Hedged => {
                    if matches!(
                        pos.algo,
                        AlgorithmId::DerivativesFundingLifecycle | AlgorithmId::CrossPerpFundingArb
                    ) {
                        held_ms >= pos.exit_plan.max_hold_ms
                    } else {
                        // 对冲仓当前可执行净收益对应的相对基差收敛度：使用 `entry_basis = 0`, `current_basis = -net_bps`
                        pos.exit_plan
                            .evaluate_hedged_spread_barrier(Decimal::ZERO, -net_bps, held_ms, true)
                            .is_some()
                    }
                }
                PositionLifecycle::None => true,
            }
        };

        if should_exit {
            update_replay_portfolio_perp_delta(portfolio, &pos.legs, false);
            acc.record_execution_outcome_attributed(
                price_pnl_usd,
                pos.accrued_funding_usd,
                entry_fees_usd + est_exit_fees_usd,
            );
        } else {
            still_open.push(pos);
        }
    }
    *active_positions = still_open;
}

fn evaluate_position_markout_usd(
    pos: &ActiveReplayPosition,
    cur_books: &HashMap<MarketKey, OrderBookSnapshot>,
    sys_cfg: &SystemConfig,
) -> (Decimal, Decimal, Decimal) {
    let mut price_pnl_usd = Decimal::ZERO;
    let mut entry_fees_usd = Decimal::ZERO;
    let mut exit_fees_usd = Decimal::ZERO;
    for d in &pos.legs {
        let key = MarketKey::new(d.leg.exchange, d.leg.symbol.clone(), d.leg.instrument);
        let exit_side = d.leg.side.opposite();
        let exit_px = cur_books
            .get(&key)
            .and_then(|b| pessimistic_market_sweep_price(b, exit_side, d.leg.quantity))
            .unwrap_or(d.fill_price_native);
        let leg_pnl = match d.leg.side {
            Side::Buy => (exit_px - d.fill_price_native) * d.leg.quantity * d.quote_fx,
            Side::Sell => (d.fill_price_native - exit_px) * d.leg.quantity * d.quote_fx,
        };
        let exit_fee =
            exit_px * d.leg.quantity * d.quote_fx * taker_fee_rate_for_leg(sys_cfg, &d.leg);
        price_pnl_usd += leg_pnl;
        entry_fees_usd += d.entry_fee_usd;
        exit_fees_usd += exit_fee;
    }
    (price_pnl_usd, entry_fees_usd, exit_fees_usd)
}

fn compute_active_positions_mtm_usd(
    active_positions: &[ActiveReplayPosition],
    cur_books: &HashMap<MarketKey, OrderBookSnapshot>,
    sys_cfg: &SystemConfig,
) -> Decimal {
    let mut total = Decimal::ZERO;
    for pos in active_positions {
        let (price_pnl, entry_fees, exit_fees) =
            evaluate_position_markout_usd(pos, cur_books, sys_cfg);
        total += price_pnl + pos.accrued_funding_usd - entry_fees - exit_fees;
    }
    total
}

/// 在被动挂单驻留窗口 `[exec_frame_idx + 1, deadline_ts]` 内检索严格击穿（Trade-Through）的真实成交帧，并校验盘口深度满足挂单量。
fn find_strict_maker_trade_through_frame(
    maker_leg: &PlannedLeg,
    maker_key: &MarketKey,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &[HashMap<MarketKey, OrderBookSnapshot>],
    exec_frame_idx: usize,
    deadline_ts: i64,
) -> Option<usize> {
    if maker_leg.quantity <= Decimal::ZERO || maker_leg.expected_price <= Decimal::ZERO {
        return None;
    }
    for (offset, (ts, _)) in frames[exec_frame_idx..].iter().enumerate().skip(1) {
        if *ts > deadline_ts {
            break;
        }
        let idx = exec_frame_idx + offset;
        let Some(book) = timeline_books[idx].get(maker_key) else {
            continue;
        };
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

fn unwind_broken_hedge_immediately(
    filled_legs: &[LegFillDetail],
    exec_books: &HashMap<MarketKey, OrderBookSnapshot>,
    sys_cfg: &SystemConfig,
) -> DelayedExecutionOutcome {
    let mut gross_pnl = Decimal::ZERO;
    let mut total_fees = Decimal::ZERO;
    for detail in filled_legs {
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
        let exit_px = exec_books
            .get(&key)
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
        let exit_fee = exit_px
            * detail.leg.quantity
            * detail.quote_fx
            * taker_fee_rate_for_leg(sys_cfg, &detail.leg);
        gross_pnl += leg_pnl;
        total_fees += detail.entry_fee_usd + exit_fee;
    }
    DelayedExecutionOutcome::Executed {
        gross_pnl_usd: gross_pnl,
        fees_usd: total_fees,
    }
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
    opp.expected_profit_usd = (opp.expected_profit_usd * ratio).round_dp(4);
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
    for fill in filled_legs {
        if fill.fill_price_native <= Decimal::ZERO {
            return DelayedExecutionOutcome::AllLegsMissedByLatency;
        }
        match fill.leg.side {
            Side::Buy => gross_mult /= fill.fill_price_native,
            Side::Sell => gross_mult *= fill.fill_price_native,
        }
        let fee_rate = taker_fee_rate_for_leg(sys_cfg, &fill.leg);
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
        .taker_fee_rate(leg.exchange, leg.instrument)
}

/// 严格故障闭合解析计价币兑美元实时汇率：非 USDT 计价币缺失有效汇率时返回 `None`，严禁静默回退 `1.0`。
fn resolve_quote_usd_rate(
    symbol: &str,
    exchange: ExchangeId,
    books: &HashMap<MarketKey, OrderBookSnapshot>,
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

fn build_replay_portfolio(
    sys_cfg: &SystemConfig,
    algo: AlgorithmId,
    ticks: &[HistoricalMarketTick],
) -> AccountPortfolio {
    let enabled = sys_cfg.exchanges.enabled_exchanges();
    let pf = AccountPortfolio::new_paper(&sys_cfg.paper, &enabled);
    if algo == AlgorithmId::VipVolumeRebalanceAssist {
        if let Some(first) = ticks.first() {
            if let Some((base, quote)) = split_symbol(&first.symbol) {
                let ref_px = first.buy_ask.max(dec!(1));
                let rich_quote = (sys_cfg.strategies.spatial.target_notional_usd * dec!(6))
                    .max(dec!(30000));
                let poor_quote = rich_quote * dec!(0.15);
                let rich_base = (rich_quote / ref_px).round_dp(4);
                let poor_base = (poor_quote / ref_px).round_dp(4);
                pf.set_spot_balance(first.buy_exchange, quote, rich_quote);
                pf.set_spot_balance(first.buy_exchange, base, poor_base);
                pf.set_spot_balance(first.sell_exchange, quote, poor_quote);
                pf.set_spot_balance(first.sell_exchange, base, rich_base);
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
            .unwrap_or_else(|| next_canonical_settlement_ms(tick.timestamp_ms, (buy_hrs as i64) * 3_600_000));
        store.update_funding(FundingRateTick {
            exchange: tick.buy_exchange,
            symbol: tick.symbol.clone(),
            funding_rate: buy_fund_bps / BPS_SCALE,
            mark_price: tick.buy_bid,
            index_price: tick.buy_ask,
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
    // 跨所策略需要真实多所原始 L2 盘口，拒绝用单所 Parquet 特征列反推合成第二交易所盘口。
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
}
