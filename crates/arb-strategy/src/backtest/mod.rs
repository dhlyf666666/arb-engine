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
    split_symbol, AlgorithmId, ArbitrageOpportunity, ExchangeId, FeedSource, FundingRateTick,
    InstrumentType, MarketKey, OnchainPerpTelemetry, OrderBookSnapshot, PlannedLeg, PriceLevel,
    Side,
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
/// 常规价差、均值回归与方向性量化信号在回测中的目标到期平仓评估窗口（毫秒）。
const REPLAY_LIFECYCLE_HOLD_HORIZON_MS: u64 = 15_000;
/// 期现资金费率套利在回测中的目标持仓窗口（24 小时，仅跨越真实离散结算时刻才计息）。
const REPLAY_SINGLE_FUNDING_HOLD_MS: u64 = 24 * 3_600_000;
/// 跨所永续资金费率套利在回测中的目标持仓窗口（36 小时，仅跨越真实离散结算时刻才计息）。
const REPLAY_CROSS_FUNDING_HOLD_MS: u64 = 36 * 3_600_000;
/// 被动 Maker 限价挂单在跨所对冲回测中的最长驻留等待成交窗口（毫秒）。
const REPLAY_MAKER_RESTING_WINDOW_MS: i64 = 5_000;
/// 单腿震荡/被动做市 `Post-Only` 挂单在 5s 切片回测中的最长有效驻留窗口（毫秒）。
const REPLAY_SINGLE_PASSIVE_RESTING_WINDOW_MS: i64 = 20_000;
/// 震荡均值回归策略在回测中的标准持仓评估窗口（5 分钟，对齐实盘三屏障周期）。
const REPLAY_RANGING_HOLD_HORIZON_MS: u64 = 300_000;
/// 同板块双币协整配对回归在回测中的标准持仓评估窗口（10 分钟，对齐实盘 15m 配对收敛周期）。
const REPLAY_PAIR_MR_HOLD_HORIZON_MS: u64 = 600_000;
/// 同一路由两次触发之间的最小冷却间隔（毫秒）。
const REPLAY_SIGNAL_COOLDOWN_MS: i64 = 250;
/// Parquet 回测样本外（OOS）切分前的训练集 + 验证集占比百分数（前 80% 严禁回测泄漏）。
const PARQUET_OOS_SPLIT_PCT: usize = 80;
/// Parquet 样本外切分处的标准 Purged-Embargo 隔离窗口（15 分钟，毫秒）。
const PARQUET_PURGED_EMBARGO_MS: i64 = 900_000;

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
        let mut cooldown_until_ms = i64::MIN;

        for (frame_idx, (frame_ts, frame_ticks)) in frames.iter().enumerate() {
            let mut added_new_symbol = false;
            for (sub_i, tick) in frame_ticks.iter().enumerate() {
                let seq = ((frame_idx as u64) << 16) + (sub_i as u64) + 1;
                apply_historical_tick_to_store(&store, tick, seq);
                let include_in_eval = req.symbol.trim().is_empty()
                    || algo.is_pair_stat_arb()
                    || matches!(
                        algo,
                        AlgorithmId::AutoGraphTriangular | AlgorithmId::StablecoinBridgeFx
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

            if *frame_ts < cooldown_until_ms {
                acc.maybe_push_equity_point(frame_idx, frames.len());
                continue;
            }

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
                let mut scaled_opp = raw_opp.clone();
                scale_replay_opportunity_notional(&mut scaled_opp, req.order_notional_usd);
                let exec_frame_idx =
                    find_latest_frame_at_or_before(&frames, frame_idx, req.network_latency_ms);
                let (outcome, done_ts) = simulate_delayed_opportunity_execution(
                    &scaled_opp,
                    algo,
                    &store,
                    &sys_cfg,
                    &frames,
                    &timeline_books,
                    exec_frame_idx,
                );
                acc.record_execution_outcome(outcome);
                cooldown_until_ms = done_ts.saturating_add(REPLAY_SIGNAL_COOLDOWN_MS);
            }
            acc.maybe_push_equity_point(frame_idx, frames.len());
        }

        let first_ts = frames.first().map_or(0, |(ts, _)| *ts);
        let last_ts = frames.last().map_or(0, |(ts, _)| *ts);
        let elapsed_ms = last_ts.saturating_sub(first_ts);
        let report = acc.finalize(req, ticks.len(), elapsed_ms);
        *self.last_backtest.write() = Some(report.clone());
        report
    }

    /// 获取最近一次执行的回测报告快照。
    pub fn latest_backtest(&self) -> Option<BacktestReport> {
        self.last_backtest.read().clone()
    }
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
        self.total_signals += 1;
        match outcome {
            DelayedExecutionOutcome::AllLegsMissedByLatency => {
                self.missed_by_latency += 1;
            }
            DelayedExecutionOutcome::Executed {
                gross_pnl_usd,
                fees_usd,
            } => {
                self.executed_trades += 1;
                let net_usd = gross_pnl_usd - fees_usd;
                if net_usd > Decimal::ZERO {
                    self.winning_trades += 1;
                }
                self.gross_pnl_usd += gross_pnl_usd;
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
        }
    }

    fn maybe_push_equity_point(&mut self, frame_idx: usize, total_frames: usize) {
        if frame_idx.is_multiple_of(self.sample_stride) || frame_idx + 1 == total_frames {
            self.equity_curve
                .push((self.init_cap_usd + self.cum_net_pnl_usd).round_dp(2));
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

        let gross_rounded = self.gross_pnl_usd.round_dp(2);
        let fees_rounded = self.total_fees_usd.round_dp(2);
        let net_rounded = (self.gross_pnl_usd - self.total_fees_usd).round_dp(2);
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
        }
    }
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

/// 查找在因果时刻 `t_signal + offset_ms` 交易所端已生效的最新历史帧下标（即满足 `frame_ts <= target_ts` 的最大下标，严禁穿越读取未来尚未到达的行情帧）。
fn find_latest_frame_at_or_before(
    frames: &[(i64, &[HistoricalMarketTick])],
    signal_frame_idx: usize,
    offset_ms: u64,
) -> usize {
    let target_ts = frames[signal_frame_idx]
        .0
        .saturating_add(offset_ms as i64);
    let mut best_idx = signal_frame_idx;
    for (offset, (ts, _)) in frames[signal_frame_idx..].iter().enumerate() {
        if *ts <= target_ts {
            best_idx = signal_frame_idx + offset;
        } else {
            break;
        }
    }
    best_idx
}

/// 在 `t_signal + network_latency_ms` 的延迟盘口上逐腿执行真实可成交性检验与破敞口紧急平仓核算，返回结算结果及占用结束时间戳。
fn simulate_delayed_opportunity_execution(
    opp: &ArbitrageOpportunity,
    algo: AlgorithmId,
    store: &MarketStore,
    sys_cfg: &SystemConfig,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &[HashMap<MarketKey, OrderBookSnapshot>],
    exec_frame_idx: usize,
) -> (DelayedExecutionOutcome, i64) {
    let exec_ts = frames[exec_frame_idx].0;
    if opp.legs.is_empty() {
        return (DelayedExecutionOutcome::AllLegsMissedByLatency, exec_ts);
    }
    let exec_books = &timeline_books[exec_frame_idx];

    if algo.is_maker_first_hedge() && opp.legs.len() == 2 {
        return simulate_maker_first_execution(
            opp,
            algo,
            store,
            sys_cfg,
            frames,
            timeline_books,
            exec_frame_idx,
        );
    }
    if algo.is_single_leg_passive_maker() && opp.legs.len() == 1 {
        return simulate_single_leg_passive_maker_execution(
            opp,
            algo,
            store,
            sys_cfg,
            frames,
            timeline_books,
            exec_frame_idx,
        );
    }

    let mut filled_legs: Vec<LegFillDetail> = Vec::with_capacity(opp.legs.len());
    for leg in &opp.legs {
        let key = MarketKey::new(leg.exchange, leg.symbol.clone(), leg.instrument);
        let Some(book) = exec_books.get(&key) else {
            continue;
        };
        if let Some(fill_px) = try_fill_ioc_leg_on_delayed_book(leg, book) {
            let fx = resolve_quote_usd_rate(&leg.symbol, leg.exchange, exec_books, store);
            let fee_rate = taker_fee_rate_for_leg(sys_cfg, leg);
            let notional_usd = fill_px * leg.quantity * fx;
            let entry_fee_usd = notional_usd * fee_rate;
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
        let broken = unwind_broken_hedge_immediately(&filled_legs, exec_books, sys_cfg);
        return (broken, exec_ts);
    }

    let (settled, settle_done_ts) = settle_fully_filled_opportunity(
        opp,
        algo,
        &filled_legs,
        store,
        sys_cfg,
        frames,
        timeline_books,
        exec_frame_idx,
    );
    (settled, settle_done_ts)
}

/// 模拟被动 Maker 首腿挂单：严格要求驻留窗口内对手盘击穿挂单价（买挂单要求 `delayed_ask < maker_bid`，卖挂单要求 `delayed_bid > maker_ask`），严禁在静止盘口上虚构 100% 即时被动成交。
fn simulate_maker_first_execution(
    opp: &ArbitrageOpportunity,
    algo: AlgorithmId,
    store: &MarketStore,
    sys_cfg: &SystemConfig,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &[HashMap<MarketKey, OrderBookSnapshot>],
    exec_frame_idx: usize,
) -> (DelayedExecutionOutcome, i64) {
    let exec_ts = frames[exec_frame_idx].0;
    let deadline_ts = exec_ts.saturating_add(REPLAY_MAKER_RESTING_WINDOW_MS);
    let maker_leg = &opp.legs[0];
    let anchor_leg = &opp.legs[1];
    let maker_key = MarketKey::new(
        maker_leg.exchange,
        maker_leg.symbol.clone(),
        maker_leg.instrument,
    );
    let anchor_key = MarketKey::new(
        anchor_leg.exchange,
        anchor_leg.symbol.clone(),
        anchor_leg.instrument,
    );

    let Some(fill_frame_idx) = find_strict_maker_trade_through_frame(
        maker_leg,
        &maker_key,
        frames,
        timeline_books,
        exec_frame_idx,
        deadline_ts,
    ) else {
        return (DelayedExecutionOutcome::AllLegsMissedByLatency, exec_ts);
    };

    let fill_books = &timeline_books[fill_frame_idx];
    let fx0 = resolve_quote_usd_rate(&maker_leg.symbol, maker_leg.exchange, fill_books, store);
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

    let anchor_px_opt = fill_books.get(&anchor_key).and_then(|anchor_book| {
        match anchor_leg.side {
            Side::Buy => anchor_book.vwap_buy_base(anchor_leg.quantity).map(|f| f.avg_price),
            Side::Sell => anchor_book.vwap_sell_base(anchor_leg.quantity).map(|f| f.avg_price),
        }
    });
    let Some(anchor_px) = anchor_px_opt else {
        let broken = unwind_broken_hedge_immediately(&[maker_detail], fill_books, sys_cfg);
        return (broken, frames[fill_frame_idx].0);
    };

    let fx1 = resolve_quote_usd_rate(&anchor_leg.symbol, anchor_leg.exchange, fill_books, store);
    let anchor_fee =
        anchor_px * anchor_leg.quantity * fx1 * taker_fee_rate_for_leg(sys_cfg, anchor_leg);
    let filled = vec![
        maker_detail,
        LegFillDetail {
            leg: anchor_leg.clone(),
            fill_price_native: anchor_px,
            quote_fx: fx1,
            entry_fee_usd: anchor_fee,
        },
    ];
    let (settled, settle_done_ts) = settle_fully_filled_opportunity(
        opp,
        algo,
        &filled,
        store,
        sys_cfg,
        frames,
        timeline_books,
        fill_frame_idx,
    );
    (settled, settle_done_ts)
}

/// 模拟单腿 `Post-Only` 被动震荡/做市挂单：在 `exec_frame_idx` 校验不穿价入簿（否则按 `GTX` 拒单记未成交），随后仅当驻留窗口内未来行情触及/击穿挂单价且未发生毒流暴跌时才按 Maker 费率成交，并在持仓期内检验三屏障（被动止盈 / 主动止损 / 到期平仓）。
fn simulate_single_leg_passive_maker_execution(
    opp: &ArbitrageOpportunity,
    algo: AlgorithmId,
    store: &MarketStore,
    sys_cfg: &SystemConfig,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &[HashMap<MarketKey, OrderBookSnapshot>],
    exec_frame_idx: usize,
) -> (DelayedExecutionOutcome, i64) {
    let exec_ts = frames[exec_frame_idx].0;
    let maker_leg = &opp.legs[0];
    let key = MarketKey::new(
        maker_leg.exchange,
        maker_leg.symbol.clone(),
        maker_leg.instrument,
    );
    let Some(entry_book) = timeline_books[exec_frame_idx].get(&key) else {
        return (DelayedExecutionOutcome::AllLegsMissedByLatency, exec_ts);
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
        return (DelayedExecutionOutcome::AllLegsMissedByLatency, exec_ts);
    }

    let deadline_ts = exec_ts.saturating_add(REPLAY_SINGLE_PASSIVE_RESTING_WINDOW_MS);
    let mut fill_idx_opt = None;
    for (offset, (ts, _)) in frames[exec_frame_idx..].iter().enumerate().skip(1) {
        if *ts > deadline_ts {
            break;
        }
        let idx = exec_frame_idx + offset;
        let Some(b) = timeline_books[idx].get(&key) else {
            continue;
        };
        let touched = match maker_leg.side {
            Side::Buy => b
                .best_ask()
                .is_some_and(|a| a.price <= maker_leg.expected_price),
            Side::Sell => b
                .best_bid()
                .is_some_and(|bd| bd.price >= maker_leg.expected_price),
        };
        if touched {
            fill_idx_opt = Some(idx);
            break;
        }
    }
    let Some(fill_frame_idx) = fill_idx_opt else {
        return (DelayedExecutionOutcome::AllLegsMissedByLatency, exec_ts);
    };

    let fill_books = &timeline_books[fill_frame_idx];
    let fx = resolve_quote_usd_rate(&maker_leg.symbol, maker_leg.exchange, fill_books, store);
    let maker_fee = maker_leg.expected_price
        * maker_leg.quantity
        * fx
        * sys_cfg
            .exchanges
            .maker_fee_rate(maker_leg.exchange, maker_leg.instrument);
    let detail = LegFillDetail {
        leg: maker_leg.clone(),
        fill_price_native: maker_leg.expected_price,
        quote_fx: fx,
        entry_fee_usd: maker_fee,
    };
    let (settled, exit_ts) = settle_passive_ranging_barrier_position(
        opp,
        algo,
        &detail,
        sys_cfg,
        frames,
        timeline_books,
        fill_frame_idx,
    );
    (settled, exit_ts)
}

/// 中周期波段策略的 Chandelier 追踪止盈与三屏障规格（与实盘 `PositionManager` 1:1 严格同源）。
fn swing_trailing_spec(
    algo: AlgorithmId,
) -> Option<(u64, Decimal, Decimal, Decimal, Decimal)> {
    match algo {
        AlgorithmId::QuantMtfTrendTrailing => {
            Some((7_200_000, dec!(260.0), -dec!(36.0), dec!(26.0), dec!(14.0)))
        }
        AlgorithmId::QuantOiFundingSqueeze => {
            Some((5_400_000, dec!(220.0), -dec!(34.0), dec!(24.0), dec!(13.0)))
        }
        AlgorithmId::QuantCvdAbsorptionDivergence => {
            Some((3_600_000, dec!(180.0), -dec!(28.0), dec!(20.0), dec!(10.5)))
        }
        _ => None,
    }
}

fn settle_passive_ranging_barrier_position(
    opp: &ArbitrageOpportunity,
    algo: AlgorithmId,
    d: &LegFillDetail,
    sys_cfg: &SystemConfig,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &[HashMap<MarketKey, OrderBookSnapshot>],
    fill_frame_idx: usize,
) -> (DelayedExecutionOutcome, i64) {
    let trailing_spec = swing_trailing_spec(algo);
    let horizon_ms = if let Some((h, _, _, _, _)) = trailing_spec {
        h
    } else if algo == AlgorithmId::QuantAsMarketMaker {
        360_000
    } else {
        REPLAY_RANGING_HOLD_HORIZON_MS
    };
    let end_idx = find_latest_frame_at_or_before(frames, fill_frame_idx, horizon_ms);
    let (tp_bps, sl_bps) = if let Some((_, tp, sl, _, _)) = trailing_spec {
        (tp, sl)
    } else {
        match algo {
            AlgorithmId::QuantAsMarketMaker => (
                (opp.gross_edge_bps * dec!(0.78)).clamp(dec!(8.5), dec!(22.0)),
                -dec!(22.0),
            ),
            AlgorithmId::QuantAdaptiveGrid => (
                (opp.gross_edge_bps * dec!(0.78)).clamp(dec!(8.0), dec!(26.0)),
                -(opp.gross_edge_bps * dec!(0.80)).clamp(dec!(12.0), dec!(32.0)),
            ),
            _ => (
                (opp.gross_edge_bps * dec!(0.80)).max(dec!(8.0)),
                -(opp.gross_edge_bps * dec!(0.85)).clamp(dec!(12.0), dec!(38.0)),
            ),
        }
    };
    let key = MarketKey::new(d.leg.exchange, d.leg.symbol.clone(), d.leg.instrument);
    let exit_side = d.leg.side.opposite();
    let mut peak_bps = Decimal::ZERO;

    for idx in (fill_frame_idx + 1)..=end_idx {
        let Some(book) = timeline_books[idx].get(&key) else {
            continue;
        };
        let Some(mark_px) = pessimistic_market_sweep_price(book, exit_side, d.leg.quantity) else {
            continue;
        };
        let ret_bps = match d.leg.side {
            Side::Buy => ((mark_px - d.fill_price_native) / d.fill_price_native) * BPS_SCALE,
            Side::Sell => ((d.fill_price_native - mark_px) / d.fill_price_native) * BPS_SCALE,
        };
        if ret_bps > peak_bps {
            peak_bps = ret_bps;
        }
        let trailing_hit = trailing_spec.is_some_and(|(_, _, _, act_bps, retrace_bps)| {
            if peak_bps < act_bps {
                return false;
            }
            let dynamic_retrace = retrace_bps.max((peak_bps * dec!(0.36)).round_dp(2));
            let trail_floor = (peak_bps - dynamic_retrace).max(dec!(6.0));
            ret_bps <= trail_floor
        });
        if ret_bps <= sl_bps || trailing_hit {
            let pnl = (ret_bps / BPS_SCALE) * d.fill_price_native * d.leg.quantity * d.quote_fx;
            let exit_fee =
                mark_px * d.leg.quantity * d.quote_fx * taker_fee_rate_for_leg(sys_cfg, &d.leg);
            return (
                DelayedExecutionOutcome::Executed {
                    gross_pnl_usd: pnl,
                    fees_usd: d.entry_fee_usd + exit_fee,
                },
                frames[idx].0,
            );
        }
        if ret_bps >= tp_bps {
            let is_maker_tp = matches!(
                algo,
                AlgorithmId::QuantAdaptiveGrid | AlgorithmId::QuantAsMarketMaker
            );
            let exit_fee_rate = if is_maker_tp {
                sys_cfg
                    .exchanges
                    .maker_fee_rate(d.leg.exchange, d.leg.instrument)
            } else {
                taker_fee_rate_for_leg(sys_cfg, &d.leg)
            };
            let pnl = (ret_bps / BPS_SCALE) * d.fill_price_native * d.leg.quantity * d.quote_fx;
            let exit_fee = mark_px * d.leg.quantity * d.quote_fx * exit_fee_rate;
            return (
                DelayedExecutionOutcome::Executed {
                    gross_pnl_usd: pnl,
                    fees_usd: d.entry_fee_usd + exit_fee,
                },
                frames[idx].0,
            );
        }
    }

    let exit_px = timeline_books[end_idx]
        .get(&key)
        .and_then(|b| pessimistic_market_sweep_price(b, exit_side, d.leg.quantity))
        .unwrap_or(d.fill_price_native);
    let pnl = match d.leg.side {
        Side::Buy => (exit_px - d.fill_price_native) * d.leg.quantity * d.quote_fx,
        Side::Sell => (d.fill_price_native - exit_px) * d.leg.quantity * d.quote_fx,
    };
    let exit_fee = exit_px * d.leg.quantity * d.quote_fx * taker_fee_rate_for_leg(sys_cfg, &d.leg);
    (
        DelayedExecutionOutcome::Executed {
            gross_pnl_usd: pnl,
            fees_usd: d.entry_fee_usd + exit_fee,
        },
        frames[end_idx].0,
    )
}

/// 在被动挂单驻留窗口 `[exec_frame_idx, deadline_ts]` 内检索严格击穿（Trade-Through）的真实成交帧。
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
    for (offset, (ts, _)) in frames[exec_frame_idx..].iter().enumerate() {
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
                .is_some_and(|ask| ask.price < maker_leg.expected_price),
            Side::Sell => book
                .best_bid()
                .is_some_and(|bid| bid.price > maker_leg.expected_price),
        };
        if crossed {
            return Some(idx);
        }
    }
    None
}

/// 在延迟盘口上校验 IOC 限价腿可成交性：L2 深度不足以覆盖 `leg.quantity` 或边际成交价突破 `leg.expected_price` 时严格返回 `None`（绝不回退最优第一档）。
fn try_fill_ioc_leg_on_delayed_book(leg: &PlannedLeg, book: &OrderBookSnapshot) -> Option<Decimal> {
    if leg.quantity <= Decimal::ZERO || leg.expected_price <= Decimal::ZERO {
        return None;
    }
    match leg.side {
        Side::Buy => {
            let fill = book.vwap_buy_base(leg.quantity)?;
            if fill.worst_price <= leg.expected_price {
                Some(fill.avg_price)
            } else {
                None
            }
        }
        Side::Sell => {
            let fill = book.vwap_sell_base(leg.quantity)?;
            if fill.worst_price >= leg.expected_price {
                Some(fill.avg_price)
            } else {
                None
            }
        }
    }
}

/// 紧急止损或到期平仓市价扫单均价：若 L2 深度不足则按最深档位附加 `20 bps` 冲击惩罚悲观结算（严禁回退第一档美化成本）。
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

#[allow(clippy::too_many_arguments)]
fn settle_fully_filled_opportunity(
    opp: &ArbitrageOpportunity,
    algo: AlgorithmId,
    filled_legs: &[LegFillDetail],
    store: &MarketStore,
    sys_cfg: &SystemConfig,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &[HashMap<MarketKey, OrderBookSnapshot>],
    exec_frame_idx: usize,
) -> (DelayedExecutionOutcome, i64) {
    let exec_ts = frames[exec_frame_idx].0;
    match algo {
        AlgorithmId::SpatialTakerTaker | AlgorithmId::VipVolumeRebalanceAssist => {
            (settle_one_way_spot_spatial(filled_legs), exec_ts)
        }
        AlgorithmId::AutoGraphTriangular | AlgorithmId::StablecoinBridgeFx => {
            let out = if filled_legs.len() == 2 {
                settle_one_way_spot_spatial(filled_legs)
            } else {
                settle_three_leg_spot_cycle(filled_legs, sys_cfg)
            };
            (out, exec_ts)
        }
        AlgorithmId::SpatialMakerTaker
        | AlgorithmId::PerpSpatialTaker
        | AlgorithmId::PerpBasisMeanReversion
        | AlgorithmId::LeadLagMakerBasisMr
        | AlgorithmId::DerivativesFundingLifecycle
        | AlgorithmId::CrossPerpFundingArb
        | AlgorithmId::DislocationWickSniper
        | AlgorithmId::QuantXsMomentum
        | AlgorithmId::QuantObiReversal
        | AlgorithmId::QuantVolBreakout
        | AlgorithmId::QuantMlGbdt
        | AlgorithmId::QuantHlCascade
        | AlgorithmId::QuantFundingSnapback
        | AlgorithmId::QuantOfiLeadLag
        | AlgorithmId::QuantAdaptiveGrid
        | AlgorithmId::QuantPairMeanReversion
        | AlgorithmId::QuantBollingerLimitFade
        | AlgorithmId::QuantAsMarketMaker
        | AlgorithmId::QuantMtfTrendTrailing
        | AlgorithmId::QuantOiFundingSqueeze
        | AlgorithmId::QuantCvdAbsorptionDivergence => settle_round_trip_markout_position(
            opp,
            algo,
            filled_legs,
            store,
            sys_cfg,
            frames,
            timeline_books,
            exec_frame_idx,
        ),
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

#[allow(clippy::too_many_arguments)]
fn settle_round_trip_markout_position(
    opp: &ArbitrageOpportunity,
    algo: AlgorithmId,
    filled_legs: &[LegFillDetail],
    store: &MarketStore,
    sys_cfg: &SystemConfig,
    frames: &[(i64, &[HistoricalMarketTick])],
    timeline_books: &[HashMap<MarketKey, OrderBookSnapshot>],
    exec_frame_idx: usize,
) -> (DelayedExecutionOutcome, i64) {
    let swing_spec = swing_trailing_spec(algo);
    let hold_horizon_ms = if let Some((h, _, _, _, _)) = swing_spec {
        h
    } else {
        match algo {
            AlgorithmId::DerivativesFundingLifecycle => REPLAY_SINGLE_FUNDING_HOLD_MS,
            AlgorithmId::CrossPerpFundingArb => REPLAY_CROSS_FUNDING_HOLD_MS,
            AlgorithmId::QuantPairMeanReversion => REPLAY_PAIR_MR_HOLD_HORIZON_MS,
            AlgorithmId::QuantAdaptiveGrid | AlgorithmId::QuantBollingerLimitFade => {
                REPLAY_RANGING_HOLD_HORIZON_MS
            }
            _ => REPLAY_LIFECYCLE_HOLD_HORIZON_MS,
        }
    };
    let max_exit_idx = find_latest_frame_at_or_before(frames, exec_frame_idx, hold_horizon_ms);
    let exit_frame_idx = if let Some((_, tp_bps, sl_bps, act_bps, retrace_bps)) = swing_spec {
        find_swing_trailing_exit_frame(
            filled_legs,
            timeline_books,
            exec_frame_idx,
            max_exit_idx,
            tp_bps,
            sl_bps,
            act_bps,
            retrace_bps,
        )
    } else if algo == AlgorithmId::QuantPairMeanReversion {
        find_pair_barrier_exit_frame(
            opp,
            filled_legs,
            timeline_books,
            exec_frame_idx,
            max_exit_idx,
        )
    } else {
        max_exit_idx
    };
    let exit_books = &timeline_books[exit_frame_idx];
    let mut price_pnl_usd = Decimal::ZERO;
    let mut total_fees_usd = Decimal::ZERO;

    for d in filled_legs {
        let key = MarketKey::new(d.leg.exchange, d.leg.symbol.clone(), d.leg.instrument);
        let exit_side = d.leg.side.opposite();
        let exit_px = exit_books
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
        total_fees_usd += d.entry_fee_usd + exit_fee;
    }

    let funding_pnl_usd = if matches!(
        algo,
        AlgorithmId::DerivativesFundingLifecycle | AlgorithmId::CrossPerpFundingArb
    ) {
        compute_realized_funding_accrual_usd(
            filled_legs,
            store,
            frames,
            exec_frame_idx,
            exit_frame_idx,
        )
    } else {
        Decimal::ZERO
    };

    let done_ts = if algo == AlgorithmId::QuantPairMeanReversion || swing_spec.is_some() {
        frames[exit_frame_idx].0
    } else {
        frames[exec_frame_idx].0
    };
    (
        DelayedExecutionOutcome::Executed {
            gross_pnl_usd: price_pnl_usd + funding_pnl_usd,
            fees_usd: total_fees_usd,
        },
        done_ts,
    )
}

#[allow(clippy::too_many_arguments)]
fn find_swing_trailing_exit_frame(
    filled_legs: &[LegFillDetail],
    timeline_books: &[HashMap<MarketKey, OrderBookSnapshot>],
    exec_frame_idx: usize,
    max_exit_idx: usize,
    tp_bps: Decimal,
    sl_bps: Decimal,
    act_bps: Decimal,
    retrace_bps: Decimal,
) -> usize {
    let Some(d) = filled_legs.first() else {
        return max_exit_idx;
    };
    let key = MarketKey::new(d.leg.exchange, d.leg.symbol.clone(), d.leg.instrument);
    let exit_side = d.leg.side.opposite();
    let mut peak_bps = Decimal::ZERO;
    for idx in (exec_frame_idx + 1)..=max_exit_idx {
        let Some(book) = timeline_books[idx].get(&key) else {
            continue;
        };
        let Some(px) = pessimistic_market_sweep_price(book, exit_side, d.leg.quantity) else {
            continue;
        };
        let ret_bps = match d.leg.side {
            Side::Buy => ((px - d.fill_price_native) / d.fill_price_native) * BPS_SCALE,
            Side::Sell => ((d.fill_price_native - px) / d.fill_price_native) * BPS_SCALE,
        };
        if ret_bps > peak_bps {
            peak_bps = ret_bps;
        }
        if ret_bps >= tp_bps || ret_bps <= sl_bps {
            return idx;
        }
        if peak_bps >= act_bps {
            let dynamic_retrace = retrace_bps.max((peak_bps * dec!(0.36)).round_dp(2));
            let trail_floor = (peak_bps - dynamic_retrace).max(dec!(6.0));
            if ret_bps <= trail_floor {
                return idx;
            }
        }
    }
    max_exit_idx
}

fn find_pair_barrier_exit_frame(
    opp: &ArbitrageOpportunity,
    filled_legs: &[LegFillDetail],
    timeline_books: &[HashMap<MarketKey, OrderBookSnapshot>],
    exec_frame_idx: usize,
    max_exit_idx: usize,
) -> usize {
    let tp_bps = (opp.gross_edge_bps * dec!(0.68)).clamp(dec!(9.0), dec!(24.0));
    let sl_bps = -(opp.gross_edge_bps * dec!(0.70)).clamp(dec!(12.0), dec!(30.0));
    for idx in (exec_frame_idx + 1)..=max_exit_idx {
        let books = &timeline_books[idx];
        let mut weighted_bps = Decimal::ZERO;
        let mut total_notional = Decimal::ZERO;
        let mut all_ok = true;
        for d in filled_legs {
            let key = MarketKey::new(d.leg.exchange, d.leg.symbol.clone(), d.leg.instrument);
            let exit_side = d.leg.side.opposite();
            let Some(px) = books
                .get(&key)
                .and_then(|b| pessimistic_market_sweep_price(b, exit_side, d.leg.quantity))
            else {
                all_ok = false;
                break;
            };
            let leg_bps = match d.leg.side {
                Side::Buy => ((px - d.fill_price_native) / d.fill_price_native) * BPS_SCALE,
                Side::Sell => ((d.fill_price_native - px) / d.fill_price_native) * BPS_SCALE,
            };
            let w = (d.fill_price_native * d.leg.quantity * d.quote_fx).max(Decimal::ONE);
            weighted_bps += leg_bps * w;
            total_notional += w;
        }
        if all_ok && total_notional > Decimal::ZERO {
            let pair_bps = weighted_bps / total_notional;
            if pair_bps >= tp_bps || pair_bps <= sl_bps {
                return idx;
            }
        }
    }
    max_exit_idx
}

/// 严格按离散资金费结算时间戳核算实收/实付资金费：仅当持仓区间 `(entry_ts, exit_ts]` 真实跨越结算边界时才触发结算，彻底废除 15 秒连续按比例计息幻觉。
fn compute_realized_funding_accrual_usd(
    filled_legs: &[LegFillDetail],
    store: &MarketStore,
    frames: &[(i64, &[HistoricalMarketTick])],
    exec_frame_idx: usize,
    exit_frame_idx: usize,
) -> Decimal {
    let entry_ts = frames[exec_frame_idx].0;
    let exit_ts = frames[exit_frame_idx].0;
    if exit_ts <= entry_ts {
        return Decimal::ZERO;
    }

    let mut accrued = Decimal::ZERO;
    for d in filled_legs {
        if d.leg.instrument != InstrumentType::Perp {
            continue;
        }
        let hrs = store
            .funding_interval_hours(d.leg.exchange, &d.leg.symbol)
            .max(1);
        let cycle_ms = (hrs as i64) * 3_600_000;
        let mut settle_ts = resolve_first_settlement_after_entry(
            frames,
            exec_frame_idx,
            d.leg.exchange,
            &d.leg.symbol,
            entry_ts,
            cycle_ms,
        );
        while settle_ts <= exit_ts {
            let settle_frame_idx =
                find_latest_frame_at_or_before_ts(frames, exec_frame_idx, exit_frame_idx, settle_ts);
            let (rate_bps, mark_px) = lookup_funding_state_at_frame(
                frames,
                settle_frame_idx,
                d.leg.exchange,
                &d.leg.symbol,
                d.fill_price_native,
            );
            let notional_usd = mark_px * d.leg.quantity * d.quote_fx;
            let leg_carry_bps = match d.leg.side {
                Side::Sell => rate_bps,
                Side::Buy => -rate_bps,
            };
            accrued += notional_usd * (leg_carry_bps / BPS_SCALE);
            settle_ts = settle_ts.saturating_add(cycle_ms);
        }
    }
    accrued
}

fn resolve_first_settlement_after_entry(
    frames: &[(i64, &[HistoricalMarketTick])],
    exec_frame_idx: usize,
    ex: ExchangeId,
    symbol: &str,
    entry_ts: i64,
    cycle_ms: i64,
) -> i64 {
    for idx in (0..=exec_frame_idx).rev() {
        for tick in frames[idx].1.iter().rev() {
            if tick.symbol != symbol || (tick.sell_exchange != ex && tick.buy_exchange != ex) {
                continue;
            }
            if let Some(mut nft) = tick.next_funding_time_ms {
                while nft <= entry_ts {
                    nft = nft.saturating_add(cycle_ms);
                }
                return nft;
            }
        }
    }
    next_canonical_settlement_ms(entry_ts, cycle_ms)
}

fn next_canonical_settlement_ms(ts_ms: i64, cycle_ms: i64) -> i64 {
    let safe_cycle = cycle_ms.max(3_600_000);
    (ts_ms.div_euclid(safe_cycle) + 1) * safe_cycle
}

fn find_latest_frame_at_or_before_ts(
    frames: &[(i64, &[HistoricalMarketTick])],
    start_idx: usize,
    end_idx: usize,
    target_ts: i64,
) -> usize {
    let mut best = start_idx;
    for (idx, (ts, _)) in frames.iter().enumerate().take(end_idx + 1).skip(start_idx) {
        if *ts <= target_ts {
            best = idx;
        } else {
            break;
        }
    }
    best
}

fn lookup_funding_state_at_frame(
    frames: &[(i64, &[HistoricalMarketTick])],
    frame_idx: usize,
    ex: ExchangeId,
    symbol: &str,
    fallback_px: Decimal,
) -> (Decimal, Decimal) {
    for idx in (0..=frame_idx).rev() {
        for t in frames[idx].1.iter().rev() {
            if t.symbol != symbol {
                continue;
            }
            if t.sell_exchange == ex {
                return (t.funding_rate_bps, t.sell_bid);
            }
            if t.buy_exchange == ex {
                if let Some(buy_bps) = t.buy_funding_rate_bps {
                    return (buy_bps, t.buy_bid);
                }
            }
        }
    }
    (Decimal::ZERO, fallback_px)
}

fn taker_fee_rate_for_leg(sys_cfg: &SystemConfig, leg: &PlannedLeg) -> Decimal {
    match leg.instrument {
        InstrumentType::Spot => {
            crate::strategy::triangular::spot_leg_taker_fee_bps(
                &sys_cfg.exchanges,
                leg.exchange,
                &leg.symbol,
            ) / BPS_SCALE
        }
        InstrumentType::Perp => sys_cfg
            .exchanges
            .taker_fee_rate(leg.exchange, InstrumentType::Perp),
    }
}

fn resolve_quote_usd_rate(
    symbol: &str,
    exchange: ExchangeId,
    books: &HashMap<MarketKey, OrderBookSnapshot>,
    store: &MarketStore,
) -> Decimal {
    let Some((_, quote)) = split_symbol(symbol) else {
        return Decimal::ONE;
    };
    if quote.eq_ignore_ascii_case("USDT") {
        if exchange == ExchangeId::Hyperliquid {
            return store.usdc_to_usdt_rate();
        }
        return Decimal::ONE;
    }
    if quote.eq_ignore_ascii_case("USDC") {
        return store.usdc_to_usdt_rate();
    }
    let pair = format!("{}/USDT", quote.to_uppercase());
    for ex in ExchangeId::ALL {
        let key = MarketKey::new(ex, pair.clone(), InstrumentType::Spot);
        if let Some(b) = books.get(&key) {
            if let Some(mid) = b.mid_price() {
                return mid;
            }
        }
    }
    store.estimate_usd_price(quote).unwrap_or(Decimal::ONE)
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
    let buy_book = OrderBookSnapshot {
        exchange: tick.buy_exchange,
        symbol: tick.symbol.clone(),
        instrument: tick.buy_instrument,
        bids: vec![PriceLevel {
            price: tick.buy_bid,
            quantity: tick.buy_bid_qty.max(Decimal::ZERO),
        }],
        asks: vec![PriceLevel {
            price: tick.buy_ask,
            quantity: tick.buy_ask_qty.max(Decimal::ZERO),
        }],
        timestamp_ms: tick.timestamp_ms,
        sequence: seq,
        source: FeedSource::Simulated,
    };
    let sell_book = OrderBookSnapshot {
        exchange: tick.sell_exchange,
        symbol: tick.symbol.clone(),
        instrument: tick.sell_instrument,
        bids: vec![PriceLevel {
            price: tick.sell_bid,
            quantity: tick.sell_bid_qty.max(Decimal::ZERO),
        }],
        asks: vec![PriceLevel {
            price: tick.sell_ask,
            quantity: tick.sell_ask_qty.max(Decimal::ZERO),
        }],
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

/// 将 Parquet 历史特征行无失真还原为有方向 `HistoricalMarketTick`（保留完整 `Decimal` 精度，禁止 `.round_dp(6)` 截断低价币或对 `lead_lag_div_bps` 取 `.abs()`）。
pub fn parquet_row_to_historical_tick(
    r: &LabeledFeatureRow,
    algo: AlgorithmId,
) -> Option<HistoricalMarketTick> {
    if !r.mid_price_usd.is_finite() || r.mid_price_usd <= 0.0 {
        return None;
    }
    let leader_ex = parse_exchange_or_default(&r.primary_exchange, ExchangeId::Binance);
    let peer_ex = if leader_ex == ExchangeId::Okx {
        ExchangeId::Binance
    } else {
        ExchangeId::Okx
    };
    let leader_mid = Decimal::from_f32(r.mid_price_usd)?;
    let half_spr =
        Decimal::from_f32((r.spread_bps.max(0.2)) / 20_000.0).unwrap_or(dec!(0.00005));

    let signed_div_ratio =
        Decimal::from_f32(r.lead_lag_div_bps / 10_000.0).unwrap_or(Decimal::ZERO);
    let denom = (Decimal::ONE + signed_div_ratio).max(dec!(0.2));
    let follower_mid = leader_mid / denom;

    let leader_bid = leader_mid * (Decimal::ONE - half_spr);
    let leader_ask = leader_mid * (Decimal::ONE + half_spr);
    let follower_bid = follower_mid * (Decimal::ONE - half_spr);
    let follower_ask = follower_mid * (Decimal::ONE + half_spr);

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
        });
    }

    let inst = match algo {
        AlgorithmId::SpatialTakerTaker
        | AlgorithmId::VipVolumeRebalanceAssist
        | AlgorithmId::AutoGraphTriangular
        | AlgorithmId::StablecoinBridgeFx => InstrumentType::Spot,
        _ => InstrumentType::Perp,
    };

    Some(HistoricalMarketTick {
        timestamp_ms: r.timestamp_ms,
        symbol: r.symbol.clone(),
        buy_exchange: peer_ex,
        buy_instrument: inst,
        buy_bid: follower_bid,
        buy_ask: follower_ask,
        sell_exchange: leader_ex,
        sell_instrument: inst,
        sell_bid: leader_bid,
        sell_ask: leader_ask,
        funding_rate_bps: Decimal::from_f32(r.funding_rate_bps).unwrap_or(Decimal::ZERO),
        buy_bid_qty: DEFAULT_BOOK_LEVEL_QTY,
        buy_ask_qty: DEFAULT_BOOK_LEVEL_QTY,
        sell_bid_qty: bid_qty,
        sell_ask_qty: ask_qty,
        buy_funding_rate_bps: Some(
            Decimal::from_f32(r.funding_rate_bps - r.cross_funding_spread_bps)
                .unwrap_or(Decimal::ZERO),
        ),
        next_funding_time_ms,
        open_interest_base: None,
        hl_oracle_premium_bps,
        hl_impact_spread_bps,
        hl_hourly_funding_bps: Decimal::from_f32(r.hl_hourly_funding_bps)
            .filter(|v| !v.is_zero()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::quant::parquet_writer::{append_rows_to_daily_parquet, ActiveParquetDayCursor};

    #[test]
    fn empty_history_produces_zero_trades_and_parquet_signed_divergence_is_honest() {
        let lab = BacktestAndDecayLab::new();
        let empty_dir = std::env::temp_dir().join(format!("bt_empty_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&empty_dir).unwrap();

        let req = BacktestRequest {
            symbol: "SOL/USDT".to_string(),
            archetype: "spatial_taker_taker".to_string(),
            initial_capital_usd: dec!(50000),
            order_notional_usd: dec!(1000),
            min_net_spread_bps: dec!(5),
            network_latency_ms: 10,
            fee_bps_per_leg: dec!(4),
            ticks_count: 200,
        };
        let empty_rep = lab.run_parquet_replay_backtest(req.clone(), &empty_dir);
        assert_eq!(empty_rep.ticks_replayed, 0);
        assert_eq!(empty_rep.total_signals, 0);
        assert_eq!(empty_rep.executed_trades, 0);
        assert_eq!(empty_rep.net_pnl_usd, Decimal::ZERO);
        let _ = std::fs::remove_dir_all(&empty_dir);

        // Signed negative divergence (-1.5 bps within normal 3 bps spread) MUST NOT fabricate arb via .abs()
        let row_uncrossed = LabeledFeatureRow {
            timestamp_ms: 1_780_000_000_000,
            symbol: "SOL/USDT".to_string(),
            primary_exchange: "binance".to_string(),
            mid_price_usd: 150.0,
            spread_bps: 4.0,
            lead_lag_div_bps: -1.5,
            ..Default::default()
        };
        let tick =
            parquet_row_to_historical_tick(&row_uncrossed, AlgorithmId::SpatialTakerTaker).unwrap();
        assert!(
            tick.sell_bid < tick.buy_ask && tick.buy_bid < tick.sell_ask,
            "Small negative mid divergence inside spread must remain uncrossed, not .abs()-inverted"
        );

        // Parquet replay with real +24 bps divergence and latency comparison
        let pq_dir = std::env::temp_dir().join(format!("bt_pq_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&pq_dir).unwrap();
        let mut cursor = ActiveParquetDayCursor::default();
        let mut rows = Vec::with_capacity(40);
        for i in 0..40usize {
            let mid_px = if i % 8 == 0 { 150.0 } else { 149.90 };
            rows.push(LabeledFeatureRow {
                timestamp_ms: 1_780_000_000_000 + (i as i64) * 100,
                symbol: "SOL/USDT".to_string(),
                primary_exchange: "binance".to_string(),
                mid_price_usd: mid_px,
                spread_bps: 1.0,
                lead_lag_div_bps: if i % 8 == 0 {
                    24.0
                } else {
                    0.0
                },
                funding_rate_bps: 1.5,
                ..Default::default()
            });
        }
        let _ =
            append_rows_to_daily_parquet(&pq_dir, "2026-12-14", 1, &mut cursor, &rows).unwrap();
        let fast_rep = lab.run_parquet_replay_backtest(req.clone(), &pq_dir);
        let slow_rep = lab.run_parquet_replay_backtest(
            BacktestRequest {
                network_latency_ms: 150,
                ..req
            },
            &pq_dir,
        );
        assert_eq!(
            fast_rep.ticks_replayed, 8,
            "40 Parquet rows must strictly replay only the tail 20% (8 rows) held-out OOS window"
        );
        assert!(fast_rep.executed_trades > 0);
        assert!(fast_rep.net_pnl_usd > slow_rep.net_pnl_usd);
        assert!(slow_rep.missed_by_latency_decay > 0);
        let _ = std::fs::remove_dir_all(&pq_dir);
    }
}
