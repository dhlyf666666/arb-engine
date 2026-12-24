//! 七套规则与机器学习量化 Alpha 信号评估与到期盘口验真引擎。
//! 1. 彻底删除薄盘口 BBO 回退（L2 深度无法吃满目标名义金额时严格 Fail-Closed 拒单）；
//! 2. 彻底删除人为 `gross_bps >= 14..16 bps` 保底钳位，完全按真实微观因子强度与摩擦成本核算净边际；
//! 3. 保留完整 `Decimal` / `price_tick` 限价与 `qty_step` 步长精度（根除 `.round_dp(6)` 截断失真）。

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use parking_lot::Mutex;
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::ExchangesConfig;
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::plugin::{
    quantize_leg_price, quantize_leg_qty_floor, validate_strict_market_spec, MarketSpecProvider,
};
use crate::quant::feature_store::QuantFeatureCollector;
use crate::quant::ml_trainer::{
    extract_ml_features_from_snapshot, QuantAutoTrainer, QuantGbdtModel,
};
use crate::quant::ranging::{
    evaluate_adaptive_atr_grid_ladder, evaluate_avellaneda_stoikov_quotes,
    evaluate_bollinger_limit_fade, evaluate_cointegrated_pair_mr, RangingEvalContext,
};
use crate::quant::swing::{
    evaluate_cvd_absorption_divergence, evaluate_mtf_trend_trailing, evaluate_oi_funding_squeeze,
};
use crate::quant::{
    QuantPaperStrategyStat, RollingFeatureTracker, SymbolFeatureSnapshot,
    FEATURE_SAMPLE_INTERVAL_MS, LABEL_HORIZON_15M_MS, LABEL_HORIZON_5M_MS,
};
use crate::types::{
    split_symbol, AlgorithmId, ArbitrageOpportunity, ExchangeId, ExitPlan, InstrumentType,
    OpportunityIntentKind, PlannedLeg, RoundTripCost, Side, StrategyKind,
};

const MIN_WARM_BARS_FOR_SIGNALS: usize = 4;
pub(super) const DEFAULT_QUANT_NOTIONAL_USD: f64 = 1000.0;
/// 单笔量化信号默认风险预算（美元），用于 `notional = risk_budget / (SL_bps / 10_000)` 动态仓位缩放（P1 #11）。
const DEFAULT_QUANT_RISK_BUDGET_USD: f64 = 2.0;

/// 基于止损幅度 `sl_bps` 计算风险预算名义本金（替代固定 `$1,000` 一刀切，钳位 `[100, 2500]` USD）。
pub(super) fn compute_risk_budget_notional_usd(sl_bps: f64) -> f64 {
    let sl_frac = (sl_bps.abs().max(10.0)) / BPS_SCALE_F64;
    (DEFAULT_QUANT_RISK_BUDGET_USD / sl_frac).clamp(100.0, 2_500.0)
}
/// Hyperliquid 链上强平瀑布与拥挤反转策略在中市值合约前 5 档盘口下的严格 L2 VWAP 最低探测名义金额（美元，严禁回退 BBO；下游实盘租约缩放阶段会按策略真实 `order_notional_usd` 二次穿透复核）。
const MIN_HL_CASCADE_L2_NOTIONAL_USD: f64 = 100.0;
pub(super) const CROSS_STABLE_QUANT_FX_CUSHION_BPS: Decimal = dec!(0.50);
const OBI_ZSCORE_THRESHOLD: f32 = 2.15;
const OBI_MIN_1M_MOVE_BPS: f32 = 14.0;
const OBI_BOOK_RATIO_THRESHOLD: f32 = 0.24;
const OBI_MIN_NET_BPS_DEC: Decimal = dec!(5.0);
const BREAKOUT_VOL_MULT: f32 = 2.0;
const BREAKOUT_MIN_5M_MOVE_BPS: f32 = 18.0;
const BREAKOUT_OBI_CONFIRM: f32 = 0.14;
const BREAKOUT_MAX_CROWDED_FUNDING_BPS: f32 = 5.0;
const BREAKOUT_MIN_NET_BPS_DEC: Decimal = dec!(6.0);
const CASCADE_FLUSH_MIN_1M_MOVE_BPS: f32 = 16.0;
const CASCADE_FLUSH_MIN_OI_DROP_PCT: f32 = 0.60;
const CASCADE_FLUSH_OBI_ABSORB: f32 = 0.15;
const CASCADE_CROWDED_HOURLY_FUNDING_BPS: f32 = 0.90;
const CASCADE_CROWDED_5M_OI_BUILD_PCT: f32 = 0.80;
const CASCADE_CROWDED_1M_REVERSAL_BPS: f32 = 8.0;
const CASCADE_MIN_NET_BPS_DEC: Decimal = dec!(5.0);
const SNAPBACK_MIN_POST_FUNDING_MINS: f32 = 0.08;
const SNAPBACK_MAX_POST_FUNDING_MINS: f32 = 3.50;
const SNAPBACK_MIN_8H_FUNDING_BPS: f32 = 5.0;
const SNAPBACK_MIN_1H_HL_FUNDING_BPS: f32 = 1.5;
const SNAPBACK_MIN_OFI_CONFIRM: f32 = 0.18;
const SNAPBACK_MIN_15S_MOVE_BPS: f32 = 3.5;
const SNAPBACK_MIN_NET_BPS_DEC: Decimal = dec!(5.0);
const OFI_LEAD_LAG_MIN_BASIS_BPS: f32 = 6.0;
const OFI_LEAD_LAG_MIN_COMPOSITE_OFI: f32 = 0.26;
const OFI_LEAD_LAG_STRONG_OFI: f32 = 0.48;
const OFI_LEAD_LAG_MIN_VAMP_BPS: f32 = 0.40;
const OFI_LEAD_LAG_MIN_NET_BPS_DEC: Decimal = dec!(5.0);
const ML_MAX_SIGNALS_PER_CYCLE: usize = 2;
const ML_MIN_NET_FLOOR_BPS: f32 = 4.0;
const MAX_OPEN_PAPER_TICKETS: usize = 512;
const GBDT_TOXIC_VETO_NET_BPS: f32 = 10.0;
const GBDT_TOXIC_OBI5_CONFIRM: f32 = 0.35;
const GBDT_SHIELD_MAX_FEATURE_AGE_MS: i64 = 30_000;
pub(super) const BPS_SCALE_F64: f64 = 10_000.0;

struct PaperMarkoutTicket {
    algo_key: &'static str,
    route_key: String,
    due_at_ms: i64,
    notional_usd: f64,
    /// 仅包含往返手续费 + FX + tick drag（不含已体现在入场/退场 VWAP 中的点差，避免重复扣费，P0 #6）。
    round_trip_fees_bps: f64,
    legs: Vec<PlannedLeg>,
    /// 复用唯一 `ExitPlan` 决定 TP/SL/超时，彻底消除 Paper 与 OMS 四套周期分裂。
    exit_plan: Option<ExitPlan>,
    /// 单调棘轮维护的持仓期历史最高扣费净浮盈（bps），供 Chandelier 追踪止盈真实触发。
    peak_net_bps: Decimal,
    /// 被动 Maker 票据在未触发真实穿价成交前保持 `false`，到期未成交直接作废不计假收益。
    is_passive_maker: bool,
    passive_filled: bool,
    passive_expire_at_ms: i64,
}

#[derive(Default)]
struct PaperAlgoLedger {
    signals_emitted: u64,
    closed_trades: u64,
    winning_trades: u64,
    sum_realized_net_bps: f64,
    sum_realized_pnl_usd: f64,
}

struct QuantEngineInner {
    tracker: RollingFeatureTracker,
    last_eval_ms: i64,
    last_cycle_signals: Vec<ArbitrageOpportunity>,
    consumed_plugin_mask: u32,
    open_tickets: VecDeque<PaperMarkoutTicket>,
    ledgers: HashMap<&'static str, PaperAlgoLedger>,
    latest_features: HashMap<String, SymbolFeatureSnapshot>,
    ml_trainer: Option<QuantAutoTrainer>,
    outcome_collector: Option<QuantFeatureCollector>,
}

/// 经真实多档 L2 VWAP 穿透与交易规格步长校验后的定点量化执行报价（含开仓与平仓双侧 L2 深度冲击，全边界 `Decimal` 定点精度）。
pub(crate) struct QuantExecVenueQuote {
    pub(super) exchange: ExchangeId,
    pub(super) limit_px_dec: Decimal,
    pub(super) avg_px_dec: Decimal,
    pub(super) qty_dec: Decimal,
    pub(super) quote_fx_dec: Decimal,
    pub(super) fee_bps: Decimal,
    pub(super) spread_bps: Decimal,
    pub(super) tick_drag_bps: Decimal,
    /// 开仓穿透多档相对 BBO 的额外 L2 VWAP 滑点（bps）。
    pub(super) entry_vwap_impact_bps: Decimal,
    /// 反向平仓穿透多档相对 BBO 的额外 L2 VWAP 滑点（bps）。
    pub(super) exit_vwap_impact_bps: Decimal,
}

impl QuantExecVenueQuote {
    /// 计算单所 Taker 开平仓全口径摩擦成本（`2×手续费 + 盘口点差 + 开平仓双侧 L2 VWAP 冲击 + Tick 损耗 + 汇率缓冲`），供最优净边际选所器比较。
    #[inline]
    pub(super) fn round_trip_friction_bps(&self, fx_cushion_bps: Decimal) -> Decimal {
        (self.fee_bps * dec!(2))
            + self.spread_bps.max(Decimal::ZERO)
            + self.entry_vwap_impact_bps.max(Decimal::ZERO)
            + self.exit_vwap_impact_bps.max(Decimal::ZERO)
            + self.tick_drag_bps.max(Decimal::ZERO)
            + fx_cushion_bps.max(Decimal::ZERO)
    }
}

/// 由 `QuantExecVenueQuote` 构造唯一 `RoundTripCost` 定点成本账单（含开平仓双边费、点差、双侧 L2 VWAP 冲击、资金费、FX 与 tick 损耗）。
pub(super) fn build_taker_round_trip_cost(
    quote: &QuantExecVenueQuote,
    fx_bps: Decimal,
    funding_drag_bps: Decimal,
) -> RoundTripCost {
    RoundTripCost {
        entry_fee_bps: quote.fee_bps.max(Decimal::ZERO).round_dp(4),
        exit_fee_bps: quote.fee_bps.max(Decimal::ZERO).round_dp(4),
        entry_vwap_impact_bps: quote.entry_vwap_impact_bps.max(Decimal::ZERO).round_dp(4),
        exit_vwap_impact_bps: quote.exit_vwap_impact_bps.max(Decimal::ZERO).round_dp(4),
        spread_crossing_bps: quote.spread_bps.max(Decimal::ZERO).round_dp(4),
        funding_or_carry_drag_bps: funding_drag_bps.max(Decimal::ZERO).round_dp(4),
        fx_cushion_bps: fx_bps.max(Decimal::ZERO).round_dp(4),
        tick_lot_drag_bps: quote.tick_drag_bps.max(Decimal::ZERO).round_dp(4),
        adverse_selection_bps: Decimal::ZERO,
    }
}

pub(super) fn venue_settles_in_usdc(ex: ExchangeId, symbol: &str) -> bool {
    ex == ExchangeId::Hyperliquid
        || split_symbol(symbol).is_some_and(|(_, q)| q.eq_ignore_ascii_case("USDC"))
}

fn quant_algo_bit(algo: AlgorithmId) -> Option<u32> {
    match algo {
        AlgorithmId::QuantXsMomentum => Some(1 << 0),
        AlgorithmId::QuantObiReversal => Some(1 << 1),
        AlgorithmId::QuantVolBreakout => Some(1 << 2),
        AlgorithmId::QuantMlGbdt => Some(1 << 3),
        AlgorithmId::QuantHlCascade => Some(1 << 4),
        AlgorithmId::QuantFundingSnapback => Some(1 << 5),
        AlgorithmId::QuantOfiLeadLag => Some(1 << 6),
        AlgorithmId::QuantAdaptiveGrid => Some(1 << 7),
        AlgorithmId::QuantPairMeanReversion => Some(1 << 8),
        AlgorithmId::QuantBollingerLimitFade => Some(1 << 9),
        AlgorithmId::QuantAsMarketMaker => Some(1 << 10),
        AlgorithmId::QuantMtfTrendTrailing => Some(1 << 11),
        AlgorithmId::QuantOiFundingSqueeze => Some(1 << 12),
        AlgorithmId::QuantCvdAbsorptionDivergence => Some(1 << 13),
        _ => None,
    }
}

/// 构造保留完整 `Decimal` / `price_tick` 精度的量化执行腿（禁止 `.round_dp(6)` 截断低价币）。
pub(super) fn build_quant_leg(
    leg_index: usize,
    exchange: ExchangeId,
    symbol: &str,
    side: Side,
    limit_px: Decimal,
    quantity: Decimal,
) -> PlannedLeg {
    PlannedLeg {
        leg_index,
        exchange,
        symbol: symbol.to_string(),
        instrument: InstrumentType::Perp,
        side,
        expected_price: limit_px.normalize(),
        quantity: quantity.normalize(),
        client_order_id: None,
        reduce_only: false,
    }
}

/// 基于多交易所实时滚动行情特征评估七套规则与 GBDT 量化策略信号（支持无锁热切换管控面广播的远程晋升模型）。
#[derive(Clone)]
pub struct QuantAlphaEngine {
    horizon_obi_ms: i64,
    horizon_trend_ms: i64,
    remote_model: Arc<arc_swap::ArcSwapOption<crate::quant::ml_trainer::QuantGbdtModel>>,
    inner: Arc<Mutex<QuantEngineInner>>,
}

impl Default for QuantAlphaEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl QuantAlphaEngine {
    /// 创建标准持仓周期（微观反转 5 分钟、截面与突破 15 分钟）的量化策略引擎。
    pub fn new() -> Self {
        Self::new_with_horizons(LABEL_HORIZON_5M_MS, LABEL_HORIZON_15M_MS)
    }

    /// 使用自定义持仓验真周期创建量化策略引擎。
    pub fn new_with_horizons(horizon_obi_ms: i64, horizon_trend_ms: i64) -> Self {
        Self {
            horizon_obi_ms: horizon_obi_ms.max(100),
            horizon_trend_ms: horizon_trend_ms.max(200),
            remote_model: Arc::new(arc_swap::ArcSwapOption::empty()),
            inner: Arc::new(Mutex::new(QuantEngineInner {
                tracker: RollingFeatureTracker::default(),
                last_eval_ms: 0,
                last_cycle_signals: Vec::new(),
                consumed_plugin_mask: 0,
                open_tickets: VecDeque::with_capacity(128),
                ledgers: HashMap::new(),
                latest_features: HashMap::new(),
                ml_trainer: None,
                outcome_collector: None,
            })),
        }
    }

    /// 绑定自动机器学习训练器句柄。
    pub fn bind_auto_trainer(&self, trainer: QuantAutoTrainer) {
        self.inner.lock().ml_trainer = Some(trainer);
    }

    /// 无锁热加载由专职 `arb-data-node` 训练并通过管控面广播的新一代 GBDT 模型（强制通过 OOS 显著性门禁校验且仅允许代数单调递增）。
    pub fn apply_promoted_gbdt_model(
        &self,
        model: crate::quant::ml_trainer::QuantGbdtModel,
    ) -> anyhow::Result<u64> {
        model.validate_for_activation()?;
        let cur_gen = self.active_gbdt_generation();
        if model.generation <= cur_gen {
            return Ok(cur_gen);
        }
        let next_gen = model.generation;
        self.remote_model.store(Some(Arc::new(model)));
        Ok(next_gen)
    }

    /// 返回当前生效的 GBDT 模型代数（优先取本地训练器模型，否则读取广播模型槽位）。
    pub fn active_gbdt_generation(&self) -> u64 {
        let local = self
            .inner
            .lock()
            .ml_trainer
            .as_ref()
            .and_then(|t| t.active_model());
        if let Some(m) = local {
            return m.generation;
        }
        self.remote_model.load_full().map_or(0, |m| m.generation)
    }

    /// 注入外部冷平面启动预热的已闭合 `1h` 历史 K 线桶 `(symbol, bucket_ms, close_usd, quote_vol_usd, funding_bps)`。
    pub fn hydrate_external_hourly_bars(&self, bars: &[(String, i64, f64, f64, f32)]) {
        let mut g = self.inner.lock();
        for (sym, bucket_ms, close_usd, quote_vol_usd, funding_bps) in bars {
            g.tracker
                .hydrate_external_hourly_bar(sym, *bucket_ms, *close_usd, *quote_vol_usd, *funding_bps);
        }
    }

    /// 绑定特征与交易结果收集器句柄，并从本地 Parquet 特征分片倒序扫描至 `now_ms - 260m` 因果回填 1 分钟波段 K 线（强制 `<= now_ms` 上界，移除 48 文件硬截断，P1 #10）。
    pub fn bind_outcome_collector(&self, collector: QuantFeatureCollector) {
        let storage_dir = collector.storage_dir().to_path_buf();
        if storage_dir.exists() {
            let now_ms = chrono::Utc::now().timestamp_millis();
            let min_ts = now_ms.saturating_sub(260 * 60_000);
            let files = crate::quant::parquet_writer::list_chronological_parquet_files(&storage_dir);
            let mut rows = Vec::new();
            for path in files.iter().rev() {
                let Ok(part) = crate::quant::parquet_writer::read_parquet_historical_snapshots(path)
                else {
                    continue;
                };
                let part_max = part.iter().map(|r| r.timestamp_ms).max().unwrap_or(0);
                let part_min = part.iter().map(|r| r.timestamp_ms).min().unwrap_or(i64::MAX);
                if part_max < min_ts {
                    break;
                }
                rows.extend(
                    part.into_iter()
                        .filter(|r| r.timestamp_ms >= min_ts && r.timestamp_ms <= now_ms),
                );
                if part_min <= min_ts {
                    break;
                }
            }
            if !rows.is_empty() {
                rows.sort_by_key(|r| r.timestamp_ms);
                let mut guard = self.inner.lock();
                let _ = guard.tracker.hydrate_from_labeled_rows(&rows, min_ts, now_ms);
            }
        }
        self.inner.lock().outcome_collector = Some(collector);
    }

    /// 按 5 秒采样间隔推进全追踪币池滚动特征窗口、结算到期模拟盘仓位，并返回最新特征切片与量化信号（强制传入实时 `AccountPortfolio`，P0 #3）。
    pub fn poll_cycle(
        &self,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        portfolio: &AccountPortfolio,
        now_ms: i64,
    ) -> Option<(Vec<SymbolFeatureSnapshot>, Vec<ArbitrageOpportunity>)> {
        self.poll_cycle_with_specs(symbols, store, exchanges, portfolio, None, now_ms)
    }

    /// 支持注入 `MarketSpecProvider` 与强制实时 `AccountPortfolio` 的 5 秒采样评估入口（P0 #3）。
    pub fn poll_cycle_with_specs(
        &self,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        portfolio: &AccountPortfolio,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Option<(Vec<SymbolFeatureSnapshot>, Vec<ArbitrageOpportunity>)> {
        let mut g = self.inner.lock();
        if g.last_eval_ms > 0
            && now_ms.saturating_sub(g.last_eval_ms) < FEATURE_SAMPLE_INTERVAL_MS - 200
        {
            return None;
        }
        let ranging_ctx = RangingEvalContext {
            store,
            exchanges,
            portfolio,
            spec_provider,
            instance_order_notional_usd: None,
            instance_min_net_spread_bps: None,
            now_ms,
        };
        let (snapshots, signals) = self.advance_cycle_locked(&mut g, symbols, &ranging_ctx);
        Some((snapshots, signals))
    }

    /// 供 `StrategyPluginRegistry` 按单个 `AlgorithmId` 无饥饿评估（强制传入 `AccountPortfolio`）。
    pub fn evaluate_for_algorithm(
        &self,
        algo: AlgorithmId,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        portfolio: &AccountPortfolio,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        self.evaluate_for_algorithm_with_specs(
            algo,
            symbols,
            store,
            exchanges,
            portfolio,
            None,
            now_ms,
        )
    }

    /// 支持注入 `MarketSpecProvider` 与实时 `AccountPortfolio` 的无饥饿单插件量化评估入口。
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_for_algorithm_with_specs(
        &self,
        algo: AlgorithmId,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        portfolio: &AccountPortfolio,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let ranging_ctx = RangingEvalContext {
            store,
            exchanges,
            portfolio,
            spec_provider,
            instance_order_notional_usd: None,
            instance_min_net_spread_bps: None,
            now_ms,
        };
        self.evaluate_for_algorithm_in_context(algo, symbols, &ranging_ctx)
    }

    /// 支持注入账户实时合约库存（供 A-S 库存偏斜做市与动态网格饱和抑制读取）、实例级覆盖参数及交易规格目录的单插件量化评估入口。
    pub(crate) fn evaluate_for_algorithm_in_context(
        &self,
        algo: AlgorithmId,
        symbols: &[String],
        ctx: &RangingEvalContext<'_>,
    ) -> Vec<ArbitrageOpportunity> {
        let Some(bit) = quant_algo_bit(algo) else {
            return Vec::new();
        };
        let has_instance_override = ctx.instance_order_notional_usd.is_some()
            || ctx.instance_min_net_spread_bps.is_some();
        let mut g = self.inner.lock();
        let cycle_due = g.last_eval_ms == 0
            || ctx.now_ms.saturating_sub(g.last_eval_ms) >= FEATURE_SAMPLE_INTERVAL_MS - 200;
        if cycle_due || has_instance_override {
            let _ = self.advance_cycle_locked(&mut g, symbols, ctx);
        }
        if !has_instance_override && (g.consumed_plugin_mask & bit) != 0 {
            return Vec::new();
        }
        if !has_instance_override {
            g.consumed_plugin_mask |= bit;
        }
        g.last_cycle_signals
            .iter()
            .filter(|opp| opp.resolved_algorithm() == algo)
            .cloned()
            .collect()
    }

    fn advance_cycle_locked(
        &self,
        g: &mut QuantEngineInner,
        symbols: &[String],
        ctx: &RangingEvalContext<'_>,
    ) -> (Vec<SymbolFeatureSnapshot>, Vec<ArbitrageOpportunity>) {
        let (store, exchanges, now_ms) = (ctx.store, ctx.exchanges, ctx.now_ms);
        g.last_eval_ms = now_ms;
        g.consumed_plugin_mask = 0;
        self.settle_due_tickets_locked(g, store, now_ms);

        let snapshots = g.tracker.sample_universe(symbols, store, exchanges, now_ms);
        if snapshots.is_empty() {
            g.last_cycle_signals.clear();
            return (snapshots, Vec::new());
        }
        for snap in &snapshots {
            g.latest_features.insert(snap.symbol.clone(), snap.clone());
        }

        // 严格物理时间因果门禁：若 GBDT 模型训练截止时刻晚于当前评估时刻（未来模型），强制屏蔽以阻断回测前视泄漏。
        let active_ml = g
            .ml_trainer
            .as_ref()
            .and_then(|t| t.active_model())
            .or_else(|| self.remote_model.load_full())
            .filter(|m| m.is_causal_at(now_ms));
        let mut signals = Vec::new();
        if let Some(xs_opp) = evaluate_cross_sectional_momentum(
            &snapshots,
            &g.tracker,
            ctx,
        ) {
            signals.push(xs_opp);
        }
        if let Some(pair_opp) = evaluate_cointegrated_pair_mr(&snapshots, &g.tracker, ctx) {
            signals.push(pair_opp);
        }
        // 1h 多日 BTC 趋势共振突破独立于 5s 切片计数，自带 >= 170h 已闭合小时桶预热门禁，按因子得分降序输出。
        let mut mtf_signals = Vec::new();
        for snap in &snapshots {
            if let Some(mtf_opp) = evaluate_mtf_trend_trailing(snap, &g.tracker, ctx) {
                mtf_signals.push(mtf_opp);
            }
        }
        mtf_signals.sort_by_key(|o| std::cmp::Reverse(o.effective_ranking_bps()));
        signals.extend(mtf_signals);
        for snap in &snapshots {
            if snap.bars_count < MIN_WARM_BARS_FOR_SIGNALS {
                continue;
            }
            if snap.has_l2_depth() {
                if let Some(obi_opp) = evaluate_micro_obi_reversal(snap, ctx) {
                    let first_side = obi_opp.legs.first().map_or(Side::Buy, |l| l.side);
                    let against_waterfall = store
                        .detect_adverse_toxic_jump(
                            snap.primary_exchange,
                            &snap.symbol,
                            first_side.opposite(),
                            now_ms,
                        )
                        .is_some();
                    if !against_waterfall {
                        signals.push(obi_opp);
                    }
                }
            }
            if let Some(brk_opp) = evaluate_volatility_breakout(snap, ctx) {
                signals.push(brk_opp);
            }
            if snap.has_l2_depth() {
                if let Some(hl_opp) = evaluate_onchain_liquidation_cascade_ctx(snap, ctx) {
                    signals.push(hl_opp);
                }
                if let Some(snap_opp) = evaluate_post_funding_snapback_ctx(snap, ctx) {
                    signals.push(snap_opp);
                }
                if let Some(ofi_opp) = evaluate_ofi_lead_lag_alpha_ctx(snap, ctx) {
                    signals.push(ofi_opp);
                }
            }
            if let Some(oi_opp) = evaluate_oi_funding_squeeze(snap, &g.tracker, ctx) {
                signals.push(oi_opp);
            }
            if snap.has_l2_depth() {
                let mut passive_candidates = evaluate_adaptive_atr_grid_ladder(snap, ctx);
                if let Some(bb) = evaluate_bollinger_limit_fade(snap, Some(&g.tracker), ctx) {
                    passive_candidates.push(bb);
                }
                passive_candidates.extend(evaluate_avellaneda_stoikov_quotes(snap, ctx));
                if let Some(cvd) = evaluate_cvd_absorption_divergence(snap, &g.tracker, ctx) {
                    passive_candidates.push(cvd);
                }
                for passive_opp in passive_candidates {
                    if !is_passive_quote_vetoed_by_gbdt(snap, &passive_opp, active_ml.as_deref()) {
                        signals.push(passive_opp);
                    }
                }
            }
        }
        if let Some(ref ml_model) = active_ml {
            let l2_snaps: Vec<SymbolFeatureSnapshot> = snapshots
                .iter()
                .filter(|s| s.has_l2_depth())
                .cloned()
                .collect();
            if !l2_snaps.is_empty() {
                signals.extend(evaluate_gbdt_ml_signals(&l2_snaps, ml_model, ctx));
            }
        }
        g.last_cycle_signals = signals.clone();
        (snapshots, signals)
    }

    /// 使用热加载生效的 GBDT 模型与五档盘口失衡对跨所套利机会执行微秒级逆向选择毒流拦截。
    pub fn is_adverse_for_arbitrage(&self, opp: &ArbitrageOpportunity, now_ms: i64) -> bool {
        if opp.legs.len() != 2 || opp.route_key.starts_with("quant_") {
            return false;
        }
        if !matches!(opp.strategy, StrategyKind::Spatial | StrategyKind::Dislocation) {
            return false;
        }
        let g = self.inner.lock();
        let Some(model) = g
            .ml_trainer
            .as_ref()
            .and_then(|t| t.active_model())
            .or_else(|| self.remote_model.load_full())
            .filter(|m| m.is_causal_at(now_ms))
        else {
            return false;
        };
        let first_leg = &opp.legs[0];
        let Some(snap) = g.latest_features.get(&first_leg.symbol) else {
            return false;
        };
        if now_ms.saturating_sub(snap.book_timestamp_ms) > GBDT_SHIELD_MAX_FEATURE_AGE_MS
            || snap.bars_count < MIN_WARM_BARS_FOR_SIGNALS
        {
            return false;
        }
        let feats = extract_ml_features_from_snapshot(snap);
        match first_leg.side {
            Side::Buy => {
                let pred_anchor_dump = model.predict_short_bps(&feats);
                pred_anchor_dump >= GBDT_TOXIC_VETO_NET_BPS
                    && snap.obi_top5 <= -GBDT_TOXIC_OBI5_CONFIRM
            }
            Side::Sell => {
                let pred_anchor_pump = model.predict_long_bps(&feats);
                pred_anchor_pump >= GBDT_TOXIC_VETO_NET_BPS
                    && snap.obi_top5 >= GBDT_TOXIC_OBI5_CONFIRM
            }
        }
    }

    /// 基于真实成交回执（`ExecutionReport`）登记 Paper 验真票据（使用真实成交均价与实付手续费，彻底消除未过风控假信号与点差重复扣费，P0 #6）。
    pub fn record_filled_execution_for_paper(
        &self,
        opp: &ArbitrageOpportunity,
        filled_legs: Vec<PlannedLeg>,
        actual_round_trip_fees_bps: f64,
        filled_at_ms: i64,
    ) {
        let Some(algo_key) = classify_quant_algo_key(&opp.route_key) else {
            return;
        };
        if filled_legs.is_empty() {
            return;
        }
        let mut g = self.inner.lock();
        g.ledgers.entry(algo_key).or_default().signals_emitted += 1;
        if g.open_tickets.iter().any(|t| t.route_key == opp.route_key) {
            return;
        }
        if g.open_tickets.len() >= MAX_OPEN_PAPER_TICKETS {
            g.open_tickets.pop_front();
        }
        let exit_plan = opp.exit_plan.clone().or_else(|| {
            ExitPlan::derive_for_opportunity(
                opp.resolved_algorithm(),
                opp.effective_ranking_bps(),
                None,
                f64_to_dec(actual_round_trip_fees_bps, 2),
            )
        });
        let horizon_ms = exit_plan
            .as_ref()
            .map(|p| p.max_hold_ms)
            .unwrap_or(self.horizon_trend_ms);
        g.open_tickets.push_back(PaperMarkoutTicket {
            algo_key,
            route_key: opp.route_key.clone(),
            due_at_ms: filled_at_ms + horizon_ms,
            notional_usd: decimal_to_f64(opp.notional_usd).max(100.0),
            round_trip_fees_bps: actual_round_trip_fees_bps.max(0.0),
            legs: filled_legs,
            exit_plan,
            peak_net_bps: Decimal::ZERO,
            is_passive_maker: false,
            passive_filled: true,
            passive_expire_at_ms: filled_at_ms,
        });
    }

    /// 为已通过风控与队列闸门准入的量化信号登记一笔待到期验真的盘口模拟单（统一复用 `ExitPlan` 周期与 TP/SL，被动单须真实穿价才激活，不重复扣点差，P0 #6）。
    pub fn record_accepted_quant_signal(&self, opp: &ArbitrageOpportunity) {
        let Some(algo_key) = classify_quant_algo_key(&opp.route_key) else {
            return;
        };
        let mut g = self.inner.lock();
        g.ledgers.entry(algo_key).or_default().signals_emitted += 1;
        if g.open_tickets.iter().any(|t| t.route_key == opp.route_key) {
            return;
        }
        if g.open_tickets.len() >= MAX_OPEN_PAPER_TICKETS {
            g.open_tickets.pop_front();
        }
        let fee_only_bps = opp
            .cost_breakdown
            .map(|c| {
                decimal_to_f64(c.explicit_fee_bps() + c.fx_cushion_bps + c.tick_lot_drag_bps)
            })
            .unwrap_or_else(|| decimal_to_f64(opp.estimated_cost_bps));
        let exit_plan = opp.exit_plan.clone().or_else(|| {
            ExitPlan::derive_for_opportunity(
                opp.resolved_algorithm(),
                opp.effective_ranking_bps(),
                None,
                f64_to_dec(fee_only_bps, 2),
            )
        });
        let horizon = exit_plan
            .as_ref()
            .map(|p| p.max_hold_ms)
            .unwrap_or_else(|| {
                if matches!(
                    algo_key,
                    "quant_obi"
                        | "quant_hl_cascade"
                        | "quant_snapback"
                        | "quant_ofi"
                        | "quant_grid"
                        | "quant_bb_fade"
                        | "quant_as_mm"
                ) {
                    self.horizon_obi_ms
                } else {
                    self.horizon_trend_ms
                }
            });
        let is_passive = opp.resolved_algorithm().is_single_leg_passive_maker();
        g.open_tickets.push_back(PaperMarkoutTicket {
            algo_key,
            route_key: opp.route_key.clone(),
            due_at_ms: opp.detected_at_ms + horizon,
            notional_usd: decimal_to_f64(opp.notional_usd).max(100.0),
            round_trip_fees_bps: fee_only_bps.max(0.0),
            legs: opp.legs.clone(),
            exit_plan,
            peak_net_bps: Decimal::ZERO,
            is_passive_maker: is_passive,
            passive_filled: !is_passive,
            passive_expire_at_ms: opp.detected_at_ms + 30_000,
        });
    }

    /// 触发到期模拟盘仓位按当前真实盘口结算，并返回当前追踪币种数与七套量化策略的验真统计。
    pub fn paper_verification_snapshot(
        &self,
        store: &MarketStore,
        now_ms: i64,
    ) -> (usize, Vec<QuantPaperStrategyStat>) {
        let mut g = self.inner.lock();
        self.settle_due_tickets_locked(&mut g, store, now_ms);
        let tracked = g.tracker.tracked_symbols_count();
        let descriptors = [
            (
                "quant_xs",
                "量化-多空截面强弱对冲",
                "Quant Cross-Sectional L/S",
                (self.horizon_trend_ms / 1000) as u64,
            ),
            (
                "quant_obi",
                "量化-微观盘口失衡反转",
                "Quant Micro OBI Reversal",
                (self.horizon_obi_ms / 1000) as u64,
            ),
            (
                "quant_breakout",
                "量化-波动率突破共振 CTA",
                "Quant Volatility Breakout",
                (self.horizon_trend_ms / 1000) as u64,
            ),
            (
                "quant_ml",
                "量化-机器学习自进化 GBDT",
                "Quant Self-Evolving GBDT",
                (self.horizon_trend_ms / 1000) as u64,
            ),
            (
                "quant_hl_cascade",
                "量化-链上强平瀑布与拥挤反转",
                "Quant On-Chain Liquidation Cascade",
                (self.horizon_obi_ms / 1000) as u64,
            ),
            (
                "quant_snapback",
                "量化-整点资金费结算瞬时回吐",
                "Quant Post-Funding Snapback",
                (self.horizon_obi_ms / 1000) as u64,
            ),
            (
                "quant_ofi",
                "量化-多档订单流与主从领航 (OFI)",
                "Quant CKS Multi-Level OFI Lead-Lag",
                (self.horizon_obi_ms / 1000) as u64,
            ),
            (
                "quant_grid",
                "震荡-ATR动态波动率熔断网格",
                "Quant Adaptive ATR Maker Grid",
                (self.horizon_obi_ms / 1000) as u64,
            ),
            (
                "quant_pair_mr",
                "震荡-同板块协整配对均值回归",
                "Quant Cointegrated Pair Stat-Arb",
                (self.horizon_trend_ms / 1000) as u64,
            ),
            (
                "quant_bb_fade",
                "震荡-通道极值挂单墙被动接针",
                "Quant Bollinger Passive Limit Fade",
                (self.horizon_obi_ms / 1000) as u64,
            ),
            (
                "quant_as_mm",
                "震荡-A-S库存偏斜被动做市",
                "Quant Avellaneda-Stoikov Passive MM",
                (self.horizon_obi_ms / 1000) as u64,
            ),
            (
                "quant_mtf_cta",
                "波段-多周期趋势共振追踪止盈",
                "Quant MTF Trend Trailing CTA",
                7_200,
            ),
            (
                "quant_oi_squeeze",
                "波段-OI持仓异动与资金费逼空",
                "Quant OI & Funding Squeeze Swing",
                5_400,
            ),
            (
                "quant_cvd_div",
                "波段-CVD主动成交吸收背离(Maker)",
                "Quant CVD Absorption Divergence Maker",
                3_600,
            ),
        ];

        let mut out = Vec::with_capacity(descriptors.len());
        for (key, zh, en, horizon_secs) in descriptors {
            let open_cnt = g.open_tickets.iter().filter(|t| t.algo_key == key).count();
            let led = g.ledgers.get(key);
            let closed = led.map_or(0, |l| l.closed_trades);
            let wins = led.map_or(0, |l| l.winning_trades);
            let win_pct = if closed > 0 {
                f64_to_dec(((wins as f64) / (closed as f64)) * 100.0, 1)
            } else {
                Decimal::ZERO
            };
            let avg_bps = if closed > 0 {
                f64_to_dec(
                    led.map_or(0.0, |l| l.sum_realized_net_bps / (closed as f64)),
                    2,
                )
            } else {
                Decimal::ZERO
            };
            let pnl_usd = f64_to_dec(led.map_or(0.0, |l| l.sum_realized_pnl_usd), 4);
            out.push(QuantPaperStrategyStat {
                algorithm_key: key.to_string(),
                label_zh: zh.to_string(),
                label_en: en.to_string(),
                horizon_secs,
                signals_emitted: led.map_or(0, |l| l.signals_emitted),
                open_tickets: open_cnt,
                closed_trades: closed,
                winning_trades: wins,
                win_rate_pct: win_pct,
                avg_realized_net_bps: avg_bps,
                cumulative_realized_pnl_usd: pnl_usd,
            });
        }
        (tracked, out)
    }

    fn settle_due_tickets_locked(
        &self,
        g: &mut QuantEngineInner,
        store: &MarketStore,
        now_ms: i64,
    ) {
        let mut remaining = VecDeque::with_capacity(g.open_tickets.len());
        while let Some(mut ticket) = g.open_tickets.pop_front() {
            // 被动 Maker 票据须在挂单生存窗内真实穿价（strict trade-through）才视作建仓成交，未成交到期直接作废。
            if ticket.is_passive_maker && !ticket.passive_filled {
                if did_passive_ticket_trade_through(&ticket, store) {
                    ticket.passive_filled = true;
                } else if now_ms >= ticket.passive_expire_at_ms {
                    continue;
                } else {
                    remaining.push_back(ticket);
                    continue;
                }
            }

            let gross_opt = compute_ticket_exit_gross_bps(&ticket, store);
            let barrier_hit = match (gross_opt, ticket.exit_plan.as_ref()) {
                (Some(gross_bps), Some(plan)) => {
                    let gross_dec = f64_to_dec(gross_bps, 2);
                    let net_dec = f64_to_dec(gross_bps - ticket.round_trip_fees_bps, 2);
                    ticket.peak_net_bps = ticket.peak_net_bps.max(net_dec);
                    let held_ms = now_ms
                        .saturating_sub(ticket.due_at_ms.saturating_sub(plan.max_hold_ms))
                        .max(0);
                    plan.evaluate_directional_net_barrier(gross_dec, ticket.peak_net_bps, held_ms)
                        .is_some()
                }
                _ => now_ms >= ticket.due_at_ms,
            };

            if !barrier_hit && now_ms < ticket.due_at_ms {
                remaining.push_back(ticket);
                continue;
            }
            if let Some(gross_bps) = gross_opt {
                let net_bps = gross_bps - ticket.round_trip_fees_bps;
                let net_usd = ticket.notional_usd * (net_bps / BPS_SCALE_F64);
                let led = g.ledgers.entry(ticket.algo_key).or_default();
                led.closed_trades += 1;
                if net_bps > 0.0 {
                    led.winning_trades += 1;
                }
                led.sum_realized_net_bps += net_bps;
                led.sum_realized_pnl_usd += net_usd;
            } else if now_ms <= ticket.due_at_ms + 120_000 {
                remaining.push_back(ticket);
            }
        }
        g.open_tickets = remaining;
    }
}

fn classify_quant_algo_key(route_key: &str) -> Option<&'static str> {
    if route_key.starts_with("quant_xs:") {
        Some("quant_xs")
    } else if route_key.starts_with("quant_obi:") {
        Some("quant_obi")
    } else if route_key.starts_with("quant_breakout:") {
        Some("quant_breakout")
    } else if route_key.starts_with("quant_ml:") {
        Some("quant_ml")
    } else if route_key.starts_with("quant_hl_cascade:") {
        Some("quant_hl_cascade")
    } else if route_key.starts_with("quant_snapback:") {
        Some("quant_snapback")
    } else if route_key.starts_with("quant_ofi:") {
        Some("quant_ofi")
    } else if route_key.starts_with("quant_grid:") {
        Some("quant_grid")
    } else if route_key.starts_with("quant_pair_mr:") {
        Some("quant_pair_mr")
    } else if route_key.starts_with("quant_bb_fade:") {
        Some("quant_bb_fade")
    } else if route_key.starts_with("quant_as_mm:") {
        Some("quant_as_mm")
    } else if route_key.starts_with("quant_mtf_cta:") {
        Some("quant_mtf_cta")
    } else if route_key.starts_with("quant_oi_squeeze:") {
        Some("quant_oi_squeeze")
    } else if route_key.starts_with("quant_cvd_div:") {
        Some("quant_cvd_div")
    } else {
        None
    }
}

fn is_passive_quote_vetoed_by_gbdt(
    snap: &SymbolFeatureSnapshot,
    opp: &ArbitrageOpportunity,
    model: Option<&QuantGbdtModel>,
) -> bool {
    let (Some(m), Some(leg)) = (model, opp.legs.first()) else {
        return false;
    };
    let feats = extract_ml_features_from_snapshot(snap);
    match leg.side {
        Side::Buy => m.predict_short_bps(&feats) >= GBDT_TOXIC_VETO_NET_BPS,
        Side::Sell => m.predict_long_bps(&feats) >= GBDT_TOXIC_VETO_NET_BPS,
    }
}

fn did_passive_ticket_trade_through(ticket: &PaperMarkoutTicket, store: &MarketStore) -> bool {
    let Some(leg) = ticket.legs.first() else {
        return false;
    };
    let Some(book) = store.get_book(leg.exchange, &leg.symbol, leg.instrument) else {
        return false;
    };
    match leg.side {
        Side::Buy => book
            .best_ask()
            .is_some_and(|a| a.price < leg.expected_price),
        Side::Sell => book
            .best_bid()
            .is_some_and(|b| b.price > leg.expected_price),
    }
}

/// 按各腿真实入场美元名义本金精确加权（即配对套利中的 $\frac{1}{1+\beta}$ 与 $\frac{\beta}{1+\beta}$）计算多腿总美元损益与总名义基点，
/// 彻底根治 $\beta \neq 1$ 时按 `0.5/0.5` 等权平均凭空算出假毛利的失真。
fn compute_ticket_exit_gross_bps(ticket: &PaperMarkoutTicket, store: &MarketStore) -> Option<f64> {
    if ticket.legs.is_empty() {
        return None;
    }
    let mut total_entry_usd = Decimal::ZERO;
    let mut total_pnl_usd = Decimal::ZERO;
    for leg in &ticket.legs {
        if leg.expected_price <= Decimal::ZERO || leg.quantity <= Decimal::ZERO {
            return None;
        }
        let book = store.get_book(leg.exchange, &leg.symbol, leg.instrument)?;
        let fx = store
            .try_venue_quote_to_usdt_rate_at(
                leg.exchange,
                &leg.symbol,
                leg.instrument,
                book.timestamp_ms,
            )
            .unwrap_or(Decimal::ONE)
            .max(Decimal::ZERO);
        if fx <= Decimal::ZERO {
            return None;
        }
        let entry_px_usd = leg.expected_price * fx;
        let leg_entry_usd = leg.quantity * entry_px_usd;
        let leg_pnl_usd = match leg.side {
            Side::Buy => {
                let exit_fill = book.vwap_sell_base(leg.quantity)?;
                let exit_px_usd = exit_fill.avg_price * fx;
                leg.quantity * (exit_px_usd - entry_px_usd)
            }
            Side::Sell => {
                let exit_fill = book.vwap_buy_base(leg.quantity)?;
                let exit_px_usd = exit_fill.avg_price * fx;
                leg.quantity * (entry_px_usd - exit_px_usd)
            }
        };
        total_entry_usd += leg_entry_usd;
        total_pnl_usd += leg_pnl_usd;
    }
    if total_entry_usd <= Decimal::ZERO {
        return None;
    }
    let gross_bps_dec = (total_pnl_usd / total_entry_usd) * dec!(10000);
    gross_bps_dec.to_f64()
}

/// 严格多档 L2 VWAP 深度校验报价：强制校验 `book.has_multi_level_l2()`，若缺乏多档 L2、盘口过期、汇率脱锚或深度不足以吃满目标名义金额，立即 Fail-Closed 返回 `None`。
#[allow(clippy::too_many_arguments)]
pub(super) fn quote_venue_perp_leg_strict(
    exchange: ExchangeId,
    symbol: &str,
    side: Side,
    notional_usd: f64,
    fee_bps: Decimal,
    store: &MarketStore,
    spec_provider: Option<&dyn MarketSpecProvider>,
    now_ms: i64,
) -> Option<QuantExecVenueQuote> {
    let book = store.get_fresh_strategy_book(exchange, symbol, InstrumentType::Perp, now_ms, false)?;
    if !book.has_multi_level_l2() {
        return None;
    }
    let fx_dec = store
        .try_venue_quote_to_usdt_rate_at(exchange, symbol, InstrumentType::Perp, now_ms)
        .filter(|v| *v > Decimal::ZERO)?;
    let notional_dec = Decimal::from_f64(notional_usd).filter(|v| *v > Decimal::ZERO)?;
    let native_notional = notional_dec / fx_dec;
    let spec = match spec_provider {
        Some(p) => Some(validate_strict_market_spec(p.market_spec(
            exchange,
            symbol,
            InstrumentType::Perp,
        )?)?),
        None => None,
    };

    let best_bid = book.best_bid()?.price;
    let best_ask = book.best_ask()?.price;
    if best_bid <= Decimal::ZERO || best_ask <= Decimal::ZERO || best_ask < best_bid {
        return None;
    }
    let (qty, fill, entry_impact_dec) = match side {
        Side::Buy => {
            let probe = book.vwap_buy_by_quote(native_notional)?;
            let q = quantize_leg_qty_floor(probe.base_qty, spec);
            if q <= Decimal::ZERO {
                return None;
            }
            let (exact, impact_bps) = book.quote_executable_base(
                Side::Buy,
                q,
                crate::types::DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
            )?;
            (q, exact, impact_bps)
        }
        Side::Sell => {
            let est_raw_qty = native_notional / best_bid;
            let q = quantize_leg_qty_floor(est_raw_qty, spec);
            if q <= Decimal::ZERO {
                return None;
            }
            let (exact, impact_bps) = book.quote_executable_base(
                Side::Sell,
                q,
                crate::types::DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
            )?;
            (q, exact, impact_bps)
        }
    };
    let (_, exit_impact_dec) = book.quote_executable_base(
        side.opposite(),
        qty,
        crate::types::DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
    )?;

    let (q_limit_px, tick_drag_px) =
        quantize_leg_price(fill.worst_price, side, false, spec)?;
    let actual_notional_usd = qty * fill.avg_price * fx_dec;
    if spec.is_some_and(|s| !s.meets_min_notional(actual_notional_usd)) {
        return None;
    }
    let tick_drag_bps = if fill.avg_price > Decimal::ZERO {
        ((tick_drag_px / fill.avg_price) * dec!(10000))
            .max(Decimal::ZERO)
            .round_dp(4)
    } else {
        Decimal::ZERO
    };
    let spread_bps = book
        .spread_bps()
        .unwrap_or(Decimal::ZERO)
        .max(Decimal::ZERO)
        .round_dp(4);

    Some(QuantExecVenueQuote {
        exchange,
        limit_px_dec: q_limit_px,
        avg_px_dec: fill.avg_price,
        qty_dec: qty,
        quote_fx_dec: fx_dec,
        fee_bps: fee_bps.max(Decimal::ZERO).round_dp(4),
        spread_bps,
        tick_drag_bps,
        entry_vwap_impact_bps: entry_impact_dec.max(Decimal::ZERO).round_dp(4),
        exit_vwap_impact_bps: exit_impact_dec.max(Decimal::ZERO).round_dp(4),
    })
}

fn quote_primary_perp_leg(
    s: &SymbolFeatureSnapshot,
    side: Side,
    notional_usd: f64,
    store: &MarketStore,
    spec_provider: Option<&dyn MarketSpecProvider>,
    now_ms: i64,
) -> Option<(QuantExecVenueQuote, Decimal)> {
    let fee_dec = f64_to_dec(s.perp_taker_fee_bps as f64, 4);
    let quote = quote_venue_perp_leg_strict(
        s.primary_exchange,
        &s.symbol,
        side,
        notional_usd,
        fee_dec,
        store,
        spec_provider,
        now_ms,
    )?;
    let fx_cushion = if venue_settles_in_usdc(s.primary_exchange, &s.symbol) {
        CROSS_STABLE_QUANT_FX_CUSHION_BPS
    } else {
        Decimal::ZERO
    };
    Some((quote, fx_cushion))
}

/// 慢频日线级横截面统计套利 (`quant_xs:`): 基于 BTC Beta 中性化多日特质残差 Z-Score 与 OU 半衰期，
/// 统一以双腿总部署毛名义本金 `total_usd = long_usd + short_usd` 为唯一分母折算 `gross_bps / cost_bps / net_bps`。
fn evaluate_cross_sectional_momentum(
    snapshots: &[SymbolFeatureSnapshot],
    tracker: &RollingFeatureTracker,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    let (store, spec_provider, now_ms) = (ctx.store, ctx.spec_provider, ctx.now_ms);
    let btc_snap = snapshots
        .iter()
        .find(|s| s.symbol == "BTC/USDT")
        .or_else(|| snapshots.iter().find(|s| s.symbol == "BTC/USDC"))?;
    let btc_mid_usd = 0.5 * (btc_snap.best_bid + btc_snap.best_ask) * btc_snap.quote_to_usdt_fx;
    if btc_mid_usd <= 1e-12 {
        return None;
    }

    let eligible: Vec<(&SymbolFeatureSnapshot, crate::quant::SlowBtcNeutralResidualStats)> =
        snapshots
            .iter()
            .filter_map(|s| {
                if s.best_ask <= 0.0 || s.best_bid <= 0.0 {
                    return None;
                }
                let mid_usd = 0.5 * (s.best_bid + s.best_ask) * s.quote_to_usdt_fx;
                let res = tracker.compute_btc_neutral_residual_stats(
                    &s.symbol,
                    mid_usd,
                    btc_mid_usd,
                    now_ms,
                )?;
                Some((s, res))
            })
            .collect();
    if eligible.len() < 2 {
        return None;
    }

    let (long_s, long_res) = eligible
        .iter()
        .copied()
        .min_by(|a, b| {
            a.1.residual_zscore
                .partial_cmp(&b.1.residual_zscore)
                .unwrap_or(std::cmp::Ordering::Equal)
        })?;
    let (short_s, short_res) = eligible
        .iter()
        .copied()
        .max_by(|a, b| {
            a.1.residual_zscore
                .partial_cmp(&b.1.residual_zscore)
                .unwrap_or(std::cmp::Ordering::Equal)
        })?;
    if long_s.symbol == short_s.symbol
        || long_res.residual_zscore > -2.0
        || short_res.residual_zscore < 2.0
    {
        return None;
    }

    let avg_half_life_hrs = 0.5 * (long_res.ou_half_life_hours + short_res.ou_half_life_hours);
    let hold_hrs = (avg_half_life_hrs * 2.0).clamp(4.0, 120.0);
    let avg_vol_bps = 0.5 * (long_res.residual_vol_bps + short_res.residual_vol_bps);
    let stop_bps_dec = f64_to_dec((avg_vol_bps as f64 * 2.0).clamp(40.0, 220.0), 2);
    let budgeted_total_usd = crate::types::compute_risk_budget_notional(
        crate::types::RiskBudgetSizingInput {
            equity_usd: dec!(20000),
            risk_fraction: crate::types::DEFAULT_PER_TRADE_RISK_FRACTION,
            stop_distance_bps: stop_bps_dec,
            realized_vol_bps: Some(f64_to_dec(avg_vol_bps as f64, 2)),
            max_notional_usd: dec!(1600),
        },
    )?;
    let total_budget_f64 = ctx.resolve_notional_usd(budgeted_total_usd.to_f64()?);
    let leg_notional = (total_budget_f64 * 0.5).max(50.0);
    let (long_q, long_fx_bps) =
        quote_primary_perp_leg(long_s, Side::Buy, leg_notional, store, spec_provider, now_ms)?;
    let (short_q, short_fx_bps) =
        quote_primary_perp_leg(short_s, Side::Sell, leg_notional, store, spec_provider, now_ms)?;
    let long_usd = long_q.qty_dec * long_q.avg_px_dec * long_q.quote_fx_dec;
    let short_usd = short_q.qty_dec * short_q.avg_px_dec * short_q.quote_fx_dec;
    let total_usd = long_usd + short_usd;
    if total_usd <= Decimal::ZERO {
        return None;
    }

    let w_long = long_usd / total_usd;
    let w_short = short_usd / total_usd;
    let hold_periods_8h = f64_to_dec(hold_hrs / 8.0, 6);
    let long_fund_8h = if long_s.funding_rate_bps.is_finite() {
        f64_to_dec(long_s.funding_rate_bps as f64, 4)
    } else {
        Decimal::ZERO
    };
    let short_fund_8h = if short_s.funding_rate_bps.is_finite() {
        f64_to_dec(short_s.funding_rate_bps as f64, 4)
    } else {
        Decimal::ZERO
    };
    let funding_drag_bps =
        ((w_long * long_fund_8h - w_short * short_fund_8h) * hold_periods_8h).max(Decimal::ZERO);
    let capital_drag_bps = f64_to_dec((800.0 * hold_hrs) / 8760.0, 4);

    let entry_fee_bps = (w_long * long_q.fee_bps + w_short * short_q.fee_bps).round_dp(4);
    let cost = RoundTripCost {
        entry_fee_bps,
        exit_fee_bps: entry_fee_bps,
        entry_vwap_impact_bps: (w_long * long_q.entry_vwap_impact_bps
            + w_short * short_q.entry_vwap_impact_bps)
            .round_dp(4),
        exit_vwap_impact_bps: (w_long * long_q.exit_vwap_impact_bps
            + w_short * short_q.exit_vwap_impact_bps)
            .round_dp(4),
        spread_crossing_bps: (w_long * long_q.spread_bps + w_short * short_q.spread_bps)
            .round_dp(4),
        funding_or_carry_drag_bps: (funding_drag_bps + capital_drag_bps).round_dp(4),
        fx_cushion_bps: (w_long * long_fx_bps + w_short * short_fx_bps).round_dp(4),
        tick_lot_drag_bps: (w_long * long_q.tick_drag_bps + w_short * short_q.tick_drag_bps)
            .round_dp(4),
        adverse_selection_bps: Decimal::ZERO,
    };
    let long_rev_bps =
        f64_to_dec(((0.60 * (-long_res.residual_dev_bps).max(0.0)) as f64).clamp(0.0, 400.0), 4);
    let short_rev_bps =
        f64_to_dec(((0.60 * short_res.residual_dev_bps.max(0.0)) as f64).clamp(0.0, 400.0), 4);
    let expected_gross_usd = (long_usd * long_rev_bps + short_usd * short_rev_bps) / dec!(10000);
    let gross_dec = ((expected_gross_usd / total_usd) * dec!(10000)).round_dp(4);
    let cost_total_dec = cost.total_bps();
    let net_dec = (gross_dec - cost_total_dec).round_dp(4);
    if !cost.passes_conservative_net_edge_gate(net_dec) {
        return None;
    }
    if let Some(min_override) = ctx.instance_min_net_spread_bps {
        if net_dec < min_override {
            return None;
        }
    }

    let total_notional = total_usd.round_dp(4);
    let ou_hl_ms = Some((avg_half_life_hrs * 3_600_000.0) as i64);
    let exit_plan = Some(ExitPlan::derive_slow_pair_with_half_life(
        net_dec,
        cost.explicit_fee_bps(),
        ou_hl_ms,
    ));

    Some(ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: AlgorithmId::QuantXsMomentum,
        route_key: format!(
            "quant_xs:{}:{}:{}",
            long_s.symbol,
            short_s.symbol,
            long_s.primary_exchange.as_str()
        ),
        summary: format!(
            "[慢频BTC中性截面套利] Long {} (Z={:+.2}) / Short {} (Z={:+.2}, HL={:.1}h, net={:.2}bps)",
            long_s.symbol,
            long_res.residual_zscore,
            short_s.symbol,
            short_res.residual_zscore,
            avg_half_life_hrs,
            net_dec
        ),
        raw_spread_bps: gross_dec,
        estimated_cost_bps: cost_total_dec,
        factor_score_bps: net_dec,
        edge_estimate: None,
        notional_usd: total_notional,
        annualized_yield_pct: None,
        legs: vec![
            build_quant_leg(
                0,
                long_q.exchange,
                &long_s.symbol,
                Side::Buy,
                long_q.limit_px_dec,
                long_q.qty_dec,
            ),
            build_quant_leg(
                1,
                short_q.exchange,
                &short_s.symbol,
                Side::Sell,
                short_q.limit_px_dec,
                short_q.qty_dec,
            ),
        ],
        detected_at_ms: now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan,
        cost_breakdown: Some(cost),
        cost_estimate: None,
    })
}

/// 规则量化策略 2 (`quant_obi:`): 微观盘口失衡与短时超调均值回归（无 `14 bps` 保底钳位、薄盘口严格阻断）。
fn evaluate_micro_obi_reversal(
    s: &SymbolFeatureSnapshot,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    if !s.has_full_5m_bars() {
        return None;
    }
    let is_long_rev = s.zscore_5m <= -OBI_ZSCORE_THRESHOLD
        && s.ret_1m_bps <= -OBI_MIN_1M_MOVE_BPS
        && s.obi_top10 >= OBI_BOOK_RATIO_THRESHOLD
        && s.book_pressure_bps >= 0.0;
    let is_short_rev = s.zscore_5m >= OBI_ZSCORE_THRESHOLD
        && s.ret_1m_bps >= OBI_MIN_1M_MOVE_BPS
        && s.obi_top10 <= -OBI_BOOK_RATIO_THRESHOLD
        && s.book_pressure_bps <= 0.0;
    if !is_long_rev && !is_short_rev {
        return None;
    }

    let (side, dir_key, dir_zh) = if is_long_rev {
        (Side::Buy, "long", "超跌买盘吸收做多")
    } else {
        (Side::Sell, "short", "超买卖墙压制做空")
    };
    let notional_target = ctx.resolve_notional_usd(compute_risk_budget_notional_usd(28.0));
    let (quote, fx_bps) = quote_primary_perp_leg(
        s,
        side,
        notional_target,
        ctx.store,
        ctx.spec_provider,
        ctx.now_ms,
    )?;
    let raw_overshoot_bps = (s.zscore_5m.abs() * s.realized_vol_5m_bps).max(s.ret_1m_bps.abs());
    let gross_dec = f64_to_dec(((raw_overshoot_bps * 0.48) as f64).clamp(0.0, 80.0), 4);
    let cost = build_taker_round_trip_cost(&quote, fx_bps, Decimal::ZERO);
    let cost_total_dec = cost.total_bps();
    let net_dec = (gross_dec - cost_total_dec).round_dp(4);
    if net_dec < ctx.resolve_min_net_bps(OBI_MIN_NET_BPS_DEC) {
        return None;
    }

    let notional_usd = (quote.qty_dec * quote.avg_px_dec * quote.quote_fx_dec).round_dp(2);
    let exit_plan = ExitPlan::derive_for_opportunity(
        AlgorithmId::QuantObiReversal,
        net_dec,
        None,
        cost.explicit_fee_bps(),
    );
    Some(ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::QuantObiReversal,
        route_key: format!(
            "quant_obi:{}:{}:{}",
            s.symbol,
            quote.exchange.as_str(),
            dir_key
        ),
        summary: format!(
            "{} {} {} @ {} (Z={:+.2}, OBI10={:+.2} => 预期 +{:.2} bps)",
            s.symbol,
            quote.exchange,
            dir_zh,
            quote.limit_px_dec.normalize(),
            s.zscore_5m,
            s.obi_top10,
            net_dec
        ),
        raw_spread_bps: gross_dec,
        estimated_cost_bps: cost_total_dec,
        factor_score_bps: net_dec,
        edge_estimate: None,
        notional_usd,
        annualized_yield_pct: None,
        legs: vec![build_quant_leg(
            0,
            quote.exchange,
            &s.symbol,
            side,
            quote.limit_px_dec,
            quote.qty_dec,
        )],
        detected_at_ms: ctx.now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan,
        cost_breakdown: Some(cost),
        cost_estimate: None,
    })
}

/// 规则量化策略 3 (`quant_breakout:`): 波动率通道突破 CTA 策略（无 `15 bps` 虚假保底钳位）。
fn evaluate_volatility_breakout(
    s: &SymbolFeatureSnapshot,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    if !s.has_full_5m_bars() {
        return None;
    }
    let cur_mid = s.mid_price_usd as f64;
    let req_move = (s.realized_vol_5m_bps * BREAKOUT_VOL_MULT).max(BREAKOUT_MIN_5M_MOVE_BPS);
    let is_up_break = cur_mid > s.prev_high_15m
        && s.ret_5m_bps >= req_move
        && s.obi_top5 >= BREAKOUT_OBI_CONFIRM
        && s.funding_rate_bps <= BREAKOUT_MAX_CROWDED_FUNDING_BPS;
    let is_down_break = cur_mid < s.prev_low_15m
        && s.ret_5m_bps <= -req_move
        && s.obi_top5 <= -BREAKOUT_OBI_CONFIRM
        && s.funding_rate_bps >= -BREAKOUT_MAX_CROWDED_FUNDING_BPS;
    if !is_up_break && !is_down_break {
        return None;
    }

    let (side, dir_key, dir_zh) = if is_up_break {
        (Side::Buy, "long", "向上突破通道做多")
    } else {
        (Side::Sell, "short", "向下跌破通道做空")
    };
    let notional_target = ctx.resolve_notional_usd(compute_risk_budget_notional_usd(32.0));
    let (quote, fx_bps) = quote_primary_perp_leg(
        s,
        side,
        notional_target,
        ctx.store,
        ctx.spec_provider,
        ctx.now_ms,
    )?;
    let gross_dec = f64_to_dec(((s.ret_5m_bps.abs() * 0.55) as f64).clamp(0.0, 95.0), 4);
    let cost = build_taker_round_trip_cost(&quote, fx_bps, Decimal::ZERO);
    let cost_total_dec = cost.total_bps();
    let net_dec = (gross_dec - cost_total_dec).round_dp(4);
    if net_dec < ctx.resolve_min_net_bps(BREAKOUT_MIN_NET_BPS_DEC) {
        return None;
    }

    let notional_usd = (quote.qty_dec * quote.avg_px_dec * quote.quote_fx_dec).round_dp(2);
    let exit_plan = ExitPlan::derive_for_opportunity(
        AlgorithmId::QuantVolBreakout,
        net_dec,
        None,
        cost.explicit_fee_bps(),
    );
    Some(ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::QuantVolBreakout,
        route_key: format!(
            "quant_breakout:{}:{}:{}",
            s.symbol,
            quote.exchange.as_str(),
            dir_key
        ),
        summary: format!(
            "{} {} {} @ {} (5m动量 {:+.1}bps, {}所共振 => 预期 +{:.2} bps)",
            s.symbol,
            quote.exchange,
            dir_zh,
            quote.limit_px_dec.normalize(),
            s.ret_5m_bps,
            s.consensus_venues.max(1),
            net_dec
        ),
        raw_spread_bps: gross_dec,
        estimated_cost_bps: cost_total_dec,
        factor_score_bps: net_dec,
        edge_estimate: None,
        notional_usd,
        annualized_yield_pct: None,
        legs: vec![build_quant_leg(
            0,
            quote.exchange,
            &s.symbol,
            side,
            quote.limit_px_dec,
            quote.qty_dec,
        )],
        detected_at_ms: ctx.now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan,
        cost_breakdown: Some(cost),
        cost_estimate: None,
    })
}

/// 规则量化策略 5 (`quant_hl_cascade:`): 链上 OI 强平瀑布与拥挤反转（无 `15..16 bps` 保底钳位、薄盘口严格阻断）。
pub fn evaluate_onchain_liquidation_cascade(
    s: &SymbolFeatureSnapshot,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    spec_provider: Option<&dyn MarketSpecProvider>,
    now_ms: i64,
) -> Option<ArbitrageOpportunity> {
    evaluate_onchain_liquidation_cascade_inner(
        s,
        store,
        exchanges,
        spec_provider,
        None,
        CASCADE_MIN_NET_BPS_DEC,
        now_ms,
    )
}

fn evaluate_onchain_liquidation_cascade_ctx(
    s: &SymbolFeatureSnapshot,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    evaluate_onchain_liquidation_cascade_inner(
        s,
        ctx.store,
        ctx.exchanges,
        ctx.spec_provider,
        ctx.instance_order_notional_usd.and_then(|d| d.to_f64()),
        ctx.resolve_min_net_bps(CASCADE_MIN_NET_BPS_DEC),
        ctx.now_ms,
    )
}

fn evaluate_onchain_liquidation_cascade_inner(
    s: &SymbolFeatureSnapshot,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    spec_provider: Option<&dyn MarketSpecProvider>,
    notional_override: Option<f64>,
    min_net_bps: Decimal,
    now_ms: i64,
) -> Option<ArbitrageOpportunity> {
    if !s.has_hl_onchain() {
        return None;
    }
    let long_flush_rebound = s.ret_1m_bps <= -CASCADE_FLUSH_MIN_1M_MOVE_BPS
        && s.hl_oi_change_1m_pct <= -CASCADE_FLUSH_MIN_OI_DROP_PCT
        && s.obi_top10 >= CASCADE_FLUSH_OBI_ABSORB;
    let short_flush_rebound = s.ret_1m_bps >= CASCADE_FLUSH_MIN_1M_MOVE_BPS
        && s.hl_oi_change_1m_pct <= -CASCADE_FLUSH_MIN_OI_DROP_PCT
        && s.obi_top10 <= -CASCADE_FLUSH_OBI_ABSORB;
    let crowded_long_unwind = s.hl_hourly_funding_bps >= CASCADE_CROWDED_HOURLY_FUNDING_BPS
        && s.hl_oi_change_5m_pct >= CASCADE_CROWDED_5M_OI_BUILD_PCT
        && s.ret_1m_bps <= -CASCADE_CROWDED_1M_REVERSAL_BPS;
    let crowded_short_unwind = s.hl_hourly_funding_bps <= -CASCADE_CROWDED_HOURLY_FUNDING_BPS
        && s.hl_oi_change_5m_pct >= CASCADE_CROWDED_5M_OI_BUILD_PCT
        && s.ret_1m_bps >= CASCADE_CROWDED_1M_REVERSAL_BPS;

    let (side, dir_key, reason_zh, raw_gross_bps) = if long_flush_rebound {
        let g = (s.ret_1m_bps.abs() * 0.55 + s.hl_oi_change_1m_pct.abs() * 4.5).clamp(0.0, 85.0);
        (Side::Buy, "long", "链上多头连环强平洗盘反转做多", g)
    } else if short_flush_rebound {
        let g = (s.ret_1m_bps.abs() * 0.55 + s.hl_oi_change_1m_pct.abs() * 4.5).clamp(0.0, 85.0);
        (Side::Sell, "short", "链上空头轧空衰竭反转做空", g)
    } else if crowded_long_unwind {
        let g =
            (s.hl_hourly_funding_bps.abs() * 8.0 + s.ret_1m_bps.abs() * 0.45).clamp(0.0, 75.0);
        (Side::Sell, "short", "1h高资金费多头拥挤踩踏做空", g)
    } else if crowded_short_unwind {
        let g =
            (s.hl_hourly_funding_bps.abs() * 8.0 + s.ret_1m_bps.abs() * 0.45).clamp(0.0, 75.0);
        (Side::Buy, "long", "1h负资金费空头拥挤逼空做多", g)
    } else {
        return None;
    };

    let quote = quote_hyperliquid_cascade_leg(
        s,
        side,
        notional_override,
        store,
        exchanges,
        spec_provider,
        now_ms,
    )?;
    let fx_cushion = if venue_settles_in_usdc(quote.exchange, &s.symbol) {
        CROSS_STABLE_QUANT_FX_CUSHION_BPS
    } else {
        Decimal::ZERO
    };
    let cost = build_taker_round_trip_cost(&quote, fx_cushion, Decimal::ZERO);
    let cost_total_dec = cost.total_bps();
    let gross_dec = f64_to_dec(raw_gross_bps as f64, 4);
    let net_dec = (gross_dec - cost_total_dec).round_dp(4);
    if net_dec < min_net_bps {
        return None;
    }

    let notional_usd = (quote.qty_dec * quote.avg_px_dec * quote.quote_fx_dec).round_dp(2);
    let exit_plan = ExitPlan::derive_for_opportunity(
        AlgorithmId::QuantHlCascade,
        net_dec,
        None,
        cost.explicit_fee_bps(),
    );
    Some(ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::QuantHlCascade,
        route_key: format!(
            "quant_hl_cascade:{}:{}:{}",
            s.symbol,
            quote.exchange.as_str(),
            dir_key
        ),
        summary: format!(
            "{} {} {} @ {} (OI_1m {:+.2}%, 1h费率 {:+.2}bps, 溢价 {:+.1}bps => 预期 +{:.2} bps)",
            s.symbol,
            quote.exchange,
            reason_zh,
            quote.avg_px_dec.normalize(),
            s.hl_oi_change_1m_pct,
            s.hl_hourly_funding_bps,
            s.hl_oracle_premium_bps,
            net_dec
        ),
        raw_spread_bps: gross_dec,
        estimated_cost_bps: cost_total_dec,
        factor_score_bps: net_dec,
        edge_estimate: None,
        notional_usd,
        annualized_yield_pct: None,
        legs: vec![build_quant_leg(
            0,
            quote.exchange,
            &s.symbol,
            side,
            quote.limit_px_dec,
            quote.qty_dec,
        )],
        detected_at_ms: now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan,
        cost_breakdown: Some(cost),
        cost_estimate: None,
    })
}

/// 为 Hyperliquid 链上 OI 强平瀑布与 1h 资金费拥挤反转策略生成专属 Hyperliquid 永续执行报价：
/// 1. 信号源完全来自 Hyperliquid L1 链上持仓量与 1h 结算费率微观失衡，严禁因跨所基差偏离被静默改道至未发生链上清算的其他中心化交易所；
/// 2. 优先按标准 `$1000` 探测多档 L2 VWAP 冲击，中市值币对前 5 档不足 `$1000` 时按 `$100` 严格校验 L2 VWAP（零 BBO 回退，盘口不足 `$100` 直接 Fail-Closed）。
fn quote_hyperliquid_cascade_leg(
    s: &SymbolFeatureSnapshot,
    side: Side,
    notional_override: Option<f64>,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    spec_provider: Option<&dyn MarketSpecProvider>,
    now_ms: i64,
) -> Option<QuantExecVenueQuote> {
    let hl_cfg = exchanges.get(ExchangeId::Hyperliquid);
    if !hl_cfg.enabled {
        return None;
    }
    let hl_fee = exchanges.fee_bps_for(ExchangeId::Hyperliquid, &s.symbol, InstrumentType::Perp, false);
    if let Some(target_n) = notional_override.filter(|v| *v > 0.0) {
        return quote_venue_perp_leg_strict(
            ExchangeId::Hyperliquid,
            &s.symbol,
            side,
            target_n,
            hl_fee,
            store,
            spec_provider,
            now_ms,
        );
    }
    quote_venue_perp_leg_strict(
        ExchangeId::Hyperliquid,
        &s.symbol,
        side,
        DEFAULT_QUANT_NOTIONAL_USD,
        hl_fee,
        store,
        spec_provider,
        now_ms,
    )
    .or_else(|| {
        quote_venue_perp_leg_strict(
            ExchangeId::Hyperliquid,
            &s.symbol,
            side,
            MIN_HL_CASCADE_L2_NOTIONAL_USD,
            hl_fee,
            store,
            spec_provider,
            now_ms,
        )
    })
}

/// 选择执行交易所并强制校验完整多档 L2 VWAP 深度（综合手续费、点差、双侧 L2 VWAP 冲击与价格偏离挑选净成本更优交易所）。
fn select_fx_aware_exec_venue(
    s: &SymbolFeatureSnapshot,
    side: Side,
    notional_usd: f64,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    spec_provider: Option<&dyn MarketSpecProvider>,
    now_ms: i64,
) -> Option<QuantExecVenueQuote> {
    let primary_fee_dec = f64_to_dec(s.perp_taker_fee_bps as f64, 4);
    let primary_quote = quote_venue_perp_leg_strict(
        s.primary_exchange,
        &s.symbol,
        side,
        notional_usd,
        primary_fee_dec,
        store,
        spec_provider,
        now_ms,
    );

    if !exchanges.get(ExchangeId::Hyperliquid).enabled {
        return primary_quote;
    }
    let hl_fee = exchanges.fee_bps_for(ExchangeId::Hyperliquid, &s.symbol, InstrumentType::Perp, false);
    let Some(hl_quote) = quote_venue_perp_leg_strict(
        ExchangeId::Hyperliquid,
        &s.symbol,
        side,
        notional_usd,
        hl_fee,
        store,
        spec_provider,
        now_ms,
    ) else {
        return primary_quote;
    };

    if s.primary_exchange != ExchangeId::Hyperliquid {
        if let Some(ref fb) = primary_quote {
            let hl_exec_usd = hl_quote.avg_px_dec * hl_quote.quote_fx_dec;
            let fb_exec_usd = fb.avg_px_dec * fb.quote_fx_dec;
            if fb_exec_usd <= Decimal::ZERO {
                return Some(hl_quote);
            }
            let adverse_bps = match side {
                Side::Buy => ((hl_exec_usd - fb_exec_usd) / fb_exec_usd) * dec!(10000),
                Side::Sell => ((fb_exec_usd - hl_exec_usd) / fb_exec_usd) * dec!(10000),
            };
            let hl_fx = if venue_settles_in_usdc(ExchangeId::Hyperliquid, &s.symbol) {
                CROSS_STABLE_QUANT_FX_CUSHION_BPS
            } else {
                Decimal::ZERO
            };
            let fb_fx = if venue_settles_in_usdc(fb.exchange, &s.symbol) {
                CROSS_STABLE_QUANT_FX_CUSHION_BPS
            } else {
                Decimal::ZERO
            };
            let hl_total = hl_quote.round_trip_friction_bps(hl_fx) + adverse_bps;
            let fb_total = fb.round_trip_friction_bps(fb_fx);
            if adverse_bps > dec!(4.0) || hl_total > fb_total {
                return primary_quote;
            }
        }
    }
    Some(hl_quote)
}

fn quote_hyperliquid_laggard_perp_leg(
    s: &SymbolFeatureSnapshot,
    side: Side,
    notional_override: Option<f64>,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    spec_provider: Option<&dyn MarketSpecProvider>,
    now_ms: i64,
) -> Option<QuantExecVenueQuote> {
    if !exchanges.get(ExchangeId::Hyperliquid).enabled {
        return None;
    }
    let hl_fee = exchanges.fee_bps_for(ExchangeId::Hyperliquid, &s.symbol, InstrumentType::Perp, false);
    let target_n = notional_override
        .filter(|v| *v > 0.0)
        .unwrap_or(MIN_HL_CASCADE_L2_NOTIONAL_USD);
    quote_venue_perp_leg_strict(
        ExchangeId::Hyperliquid,
        &s.symbol,
        side,
        target_n,
        hl_fee,
        store,
        spec_provider,
        now_ms,
    )
}

/// 规则量化策略 6 (`quant_snapback:`): 整点资金费结算瞬时回吐（按实际拥挤结算所严格对齐执行通道，禁止跨所错配回退）。
pub fn evaluate_post_funding_snapback(
    s: &SymbolFeatureSnapshot,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    spec_provider: Option<&dyn MarketSpecProvider>,
    now_ms: i64,
) -> Option<ArbitrageOpportunity> {
    evaluate_post_funding_snapback_inner(
        s,
        store,
        exchanges,
        spec_provider,
        None,
        SNAPBACK_MIN_NET_BPS_DEC,
        now_ms,
    )
}

fn evaluate_post_funding_snapback_ctx(
    s: &SymbolFeatureSnapshot,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    evaluate_post_funding_snapback_inner(
        s,
        ctx.store,
        ctx.exchanges,
        ctx.spec_provider,
        ctx.instance_order_notional_usd.and_then(|d| d.to_f64()),
        ctx.resolve_min_net_bps(SNAPBACK_MIN_NET_BPS_DEC),
        ctx.now_ms,
    )
}

fn evaluate_post_funding_snapback_inner(
    s: &SymbolFeatureSnapshot,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    spec_provider: Option<&dyn MarketSpecProvider>,
    notional_override: Option<f64>,
    min_net_bps: Decimal,
    now_ms: i64,
) -> Option<ArbitrageOpportunity> {
    let in_post_window = s.minutes_since_last_funding >= SNAPBACK_MIN_POST_FUNDING_MINS
        && s.minutes_since_last_funding <= SNAPBACK_MAX_POST_FUNDING_MINS;
    if !in_post_window {
        return None;
    }
    let primary_neg = s.funding_rate_bps <= -SNAPBACK_MIN_8H_FUNDING_BPS;
    let hl_neg = s.hl_hourly_funding_bps <= -SNAPBACK_MIN_1H_HL_FUNDING_BPS;
    let primary_pos = s.funding_rate_bps >= SNAPBACK_MIN_8H_FUNDING_BPS;
    let hl_pos = s.hl_hourly_funding_bps >= SNAPBACK_MIN_1H_HL_FUNDING_BPS;
    let long_harvester_dump = (primary_neg || hl_neg)
        && s.ofi_top5_norm <= -SNAPBACK_MIN_OFI_CONFIRM
        && s.ret_15s_bps <= -SNAPBACK_MIN_15S_MOVE_BPS;
    let short_harvester_cover = (primary_pos || hl_pos)
        && s.ofi_top5_norm >= SNAPBACK_MIN_OFI_CONFIRM
        && s.ret_15s_bps >= SNAPBACK_MIN_15S_MOVE_BPS;

    let (side, dir_key, reason_zh, primary_crowded) = if long_harvester_dump {
        (Side::Sell, "short", "负费率结算后吃息多头砸盘回吐做空", primary_neg)
    } else if short_harvester_cover {
        (Side::Buy, "long", "高正费率结算后吃息空头回补反抽做多", primary_pos)
    } else {
        return None;
    };
    let target_notional = notional_override
        .filter(|v| *v > 0.0)
        .unwrap_or(DEFAULT_QUANT_NOTIONAL_USD);
    let quote = if primary_crowded {
        select_fx_aware_exec_venue(s, side, target_notional, store, exchanges, spec_provider, now_ms)?
    } else {
        quote_hyperliquid_laggard_perp_leg(
            s,
            side,
            notional_override,
            store,
            exchanges,
            spec_provider,
            now_ms,
        )?
    };
    let equiv_8h_bps = if quote.exchange == ExchangeId::Hyperliquid {
        (s.hl_hourly_funding_bps.abs() * 4.0).max(if primary_crowded {
            s.funding_rate_bps.abs()
        } else {
            0.0
        })
    } else {
        s.funding_rate_bps.abs()
    };
    let gross_dec =
        f64_to_dec(((equiv_8h_bps * 1.6 + s.ret_15s_bps.abs() * 0.70) as f64).clamp(0.0, 75.0), 4);
    let fx_cushion = if venue_settles_in_usdc(quote.exchange, &s.symbol) {
        CROSS_STABLE_QUANT_FX_CUSHION_BPS
    } else {
        Decimal::ZERO
    };
    let cost = build_taker_round_trip_cost(&quote, fx_cushion, Decimal::ZERO);
    let cost_total_dec = cost.total_bps();
    let net_dec = (gross_dec - cost_total_dec).round_dp(4);
    if net_dec < min_net_bps {
        return None;
    }

    let notional_usd = (quote.qty_dec * quote.avg_px_dec * quote.quote_fx_dec).round_dp(2);
    let exit_plan = ExitPlan::derive_for_opportunity(
        AlgorithmId::QuantFundingSnapback,
        net_dec,
        None,
        cost.explicit_fee_bps(),
    );
    Some(ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::QuantFundingSnapback,
        route_key: format!(
            "quant_snapback:{}:{}:{}",
            s.symbol,
            quote.exchange.as_str(),
            dir_key
        ),
        summary: format!(
            "{} {} {} @ {} (结算后 {:.1}m, 等效费率 {:.1}bps, OFI5 {:+.2} => 预期 +{:.2} bps)",
            s.symbol,
            quote.exchange,
            reason_zh,
            quote.avg_px_dec.normalize(),
            s.minutes_since_last_funding,
            equiv_8h_bps,
            s.ofi_top5_norm,
            net_dec
        ),
        raw_spread_bps: gross_dec,
        estimated_cost_bps: cost_total_dec,
        factor_score_bps: net_dec,
        edge_estimate: None,
        notional_usd,
        annualized_yield_pct: None,
        legs: vec![build_quant_leg(
            0,
            quote.exchange,
            &s.symbol,
            side,
            quote.limit_px_dec,
            quote.qty_dec,
        )],
        detected_at_ms: now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan,
        cost_breakdown: Some(cost),
        cost_estimate: None,
    })
}

/// 规则量化策略 7 (`quant_ofi:`): 多档订单流失衡（OFI）+ VAMP 微观价格 + 主从跨所领航因子（跨所滞后信号严格锁定滞后从所执行，严禁把从所基差套在已走完行情的主所追单）。
pub fn evaluate_ofi_lead_lag_alpha(
    s: &SymbolFeatureSnapshot,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    spec_provider: Option<&dyn MarketSpecProvider>,
    now_ms: i64,
) -> Option<ArbitrageOpportunity> {
    evaluate_ofi_lead_lag_alpha_inner(
        s,
        store,
        exchanges,
        spec_provider,
        None,
        OFI_LEAD_LAG_MIN_NET_BPS_DEC,
        now_ms,
    )
}

fn evaluate_ofi_lead_lag_alpha_ctx(
    s: &SymbolFeatureSnapshot,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    evaluate_ofi_lead_lag_alpha_inner(
        s,
        ctx.store,
        ctx.exchanges,
        ctx.spec_provider,
        ctx.instance_order_notional_usd.and_then(|d| d.to_f64()),
        ctx.resolve_min_net_bps(OFI_LEAD_LAG_MIN_NET_BPS_DEC),
        ctx.now_ms,
    )
}

fn evaluate_ofi_lead_lag_alpha_inner(
    s: &SymbolFeatureSnapshot,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    spec_provider: Option<&dyn MarketSpecProvider>,
    notional_override: Option<f64>,
    min_net_bps: Decimal,
    now_ms: i64,
) -> Option<ArbitrageOpportunity> {
    if !s.has_full_5m_bars() || !s.has_btc_lead_1m() || s.zscore_5m.abs() > 2.4 {
        return None;
    }
    let composite_ofi = 0.45 * s.ofi_top1_norm + 0.55 * s.ofi_top5_norm;
    let cross_lag_long = s.hl_vs_binance_basis_bps <= -OFI_LEAD_LAG_MIN_BASIS_BPS
        && composite_ofi >= OFI_LEAD_LAG_MIN_COMPOSITE_OFI
        && s.vamp_pressure_bps >= OFI_LEAD_LAG_MIN_VAMP_BPS
        && s.btc_lead_ret_1m_bps >= -4.0;
    let cross_lag_short = s.hl_vs_binance_basis_bps >= OFI_LEAD_LAG_MIN_BASIS_BPS
        && composite_ofi <= -OFI_LEAD_LAG_MIN_COMPOSITE_OFI
        && s.vamp_pressure_bps <= -OFI_LEAD_LAG_MIN_VAMP_BPS
        && s.btc_lead_ret_1m_bps <= 4.0;
    let pure_ofi_long = composite_ofi >= OFI_LEAD_LAG_STRONG_OFI
        && s.vamp_pressure_bps >= 1.1
        && s.btc_lead_ret_1m_bps >= 6.0;
    let pure_ofi_short = composite_ofi <= -OFI_LEAD_LAG_STRONG_OFI
        && s.vamp_pressure_bps <= -1.1
        && s.btc_lead_ret_1m_bps <= -6.0;

    let (side, dir_key, reason_zh, is_pure_ofi) = if cross_lag_long || pure_ofi_long {
        (
            Side::Buy,
            "long",
            "多档买方OFI与主所领航共振做多",
            pure_ofi_long,
        )
    } else if cross_lag_short || pure_ofi_short {
        (
            Side::Sell,
            "short",
            "多档卖方OFI与主所领航共振做空",
            pure_ofi_short,
        )
    } else {
        return None;
    };

    let target_notional = notional_override
        .filter(|v| *v > 0.0)
        .unwrap_or(DEFAULT_QUANT_NOTIONAL_USD);
    let quote = if is_pure_ofi {
        select_fx_aware_exec_venue(s, side, target_notional, store, exchanges, spec_provider, now_ms)?
    } else {
        quote_hyperliquid_laggard_perp_leg(
            s,
            side,
            notional_override,
            store,
            exchanges,
            spec_provider,
            now_ms,
        )?
    };
    let lag_bonus = if quote.exchange == ExchangeId::Hyperliquid {
        match side {
            Side::Buy => (-s.hl_vs_binance_basis_bps).max(0.0),
            Side::Sell => s.hl_vs_binance_basis_bps.max(0.0),
        }
    } else {
        0.0
    };
    let gross_dec = f64_to_dec(
        ((lag_bonus * 0.75 + composite_ofi.abs() * 14.0 + s.vamp_pressure_bps.abs() * 2.0) as f64)
            .clamp(0.0, 72.0),
        4,
    );
    let fx_cushion = if venue_settles_in_usdc(quote.exchange, &s.symbol) {
        CROSS_STABLE_QUANT_FX_CUSHION_BPS
    } else {
        Decimal::ZERO
    };
    let cost = build_taker_round_trip_cost(&quote, fx_cushion, Decimal::ZERO);
    let cost_total_dec = cost.total_bps();
    let net_dec = (gross_dec - cost_total_dec).round_dp(4);
    if net_dec < min_net_bps {
        return None;
    }

    let notional_usd = (quote.qty_dec * quote.avg_px_dec * quote.quote_fx_dec).round_dp(2);
    let exit_plan = ExitPlan::derive_for_opportunity(
        AlgorithmId::QuantOfiLeadLag,
        net_dec,
        None,
        cost.explicit_fee_bps(),
    );
    Some(ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: AlgorithmId::QuantOfiLeadLag,
        route_key: format!(
            "quant_ofi:{}:{}:{}",
            s.symbol,
            quote.exchange.as_str(),
            dir_key
        ),
        summary: format!(
            "{} {} {} @ {} (OFI {:+.2}, VAMP {:+.1}bps, HL-BN基差 {:+.1}bps => 预期 +{:.2} bps)",
            s.symbol,
            quote.exchange,
            reason_zh,
            quote.avg_px_dec.normalize(),
            composite_ofi,
            s.vamp_pressure_bps,
            s.hl_vs_binance_basis_bps,
            net_dec
        ),
        raw_spread_bps: gross_dec,
        estimated_cost_bps: cost_total_dec,
        factor_score_bps: net_dec,
        edge_estimate: None,
        notional_usd,
        annualized_yield_pct: None,
        legs: vec![build_quant_leg(
            0,
            quote.exchange,
            &s.symbol,
            side,
            quote.limit_px_dec,
            quote.qty_dec,
        )],
        detected_at_ms: now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan,
        cost_breakdown: Some(cost),
        cost_estimate: None,
    })
}

/// 机器学习自进化策略 4 (`quant_ml:`): 使用通过去簇样本外显著性门禁且满足评估时刻因果律的 GBDT 模型推理 15m 扣费净收益。
fn evaluate_gbdt_ml_signals(
    snapshots: &[SymbolFeatureSnapshot],
    model: &QuantGbdtModel,
    ctx: &RangingEvalContext<'_>,
) -> Vec<ArbitrageOpportunity> {
    if !model.is_causal_at(ctx.now_ms) {
        return Vec::new();
    }
    let min_thr = model.entry_threshold_bps.max(ML_MIN_NET_FLOOR_BPS);
    let mut ranked: Vec<(&SymbolFeatureSnapshot, Side, f32)> = Vec::new();
    for s in snapshots {
        if s.bars_count < MIN_WARM_BARS_FOR_SIGNALS || s.best_ask <= 0.0 || s.best_bid <= 0.0 {
            continue;
        }
        let feats = extract_ml_features_from_snapshot(s);
        let pred_long = model.predict_long_bps(&feats);
        let pred_short = model.predict_short_bps(&feats);
        if pred_long >= min_thr && pred_long >= pred_short {
            ranked.push((s, Side::Buy, pred_long));
        } else if pred_short >= min_thr && pred_short > pred_long {
            ranked.push((s, Side::Sell, pred_short));
        }
    }
    ranked.sort_by(|a, b| b.2.partial_cmp(&a.2).unwrap_or(std::cmp::Ordering::Equal));

    ranked
        .into_iter()
        .take(ML_MAX_SIGNALS_PER_CYCLE)
        .filter_map(|(s, side, pred_net_bps)| {
            build_ml_opportunity(s, side, pred_net_bps, model, ctx)
        })
        .collect()
}

fn build_ml_opportunity(
    s: &SymbolFeatureSnapshot,
    side: Side,
    pred_net_bps: f32,
    model: &QuantGbdtModel,
    ctx: &RangingEvalContext<'_>,
) -> Option<ArbitrageOpportunity> {
    let (dir_key, dir_zh) = match side {
        Side::Buy => ("long", "GBDT预测做多"),
        Side::Sell => ("short", "GBDT预测做空"),
    };
    let target_notional = ctx.resolve_notional_usd(DEFAULT_QUANT_NOTIONAL_USD);
    let (quote, fx_bps) = quote_primary_perp_leg(
        s,
        side,
        target_notional,
        ctx.store,
        ctx.spec_provider,
        ctx.now_ms,
    )?;
    let cost = build_taker_round_trip_cost(&quote, fx_bps, Decimal::ZERO);
    let cost_total_dec = cost.total_bps();
    let pred_net_dec = f64_to_dec(pred_net_bps as f64, 4);
    let raw_net_dec = (pred_net_dec
        - fx_bps
        - quote.tick_drag_bps
        - quote.entry_vwap_impact_bps
        - quote.exit_vwap_impact_bps)
        .round_dp(4);
    let default_min_thr = f64_to_dec(model.entry_threshold_bps.max(ML_MIN_NET_FLOOR_BPS) as f64, 4);
    let min_thr_dec = ctx.resolve_min_net_bps(default_min_thr);
    if raw_net_dec < min_thr_dec {
        return None;
    }
    let net_dec = raw_net_dec.min(dec!(160.0));
    let gross_dec = (net_dec + cost_total_dec).round_dp(4);
    let notional_usd = (quote.qty_dec * quote.avg_px_dec * quote.quote_fx_dec).round_dp(2);
    let exit_plan = ExitPlan::derive_for_opportunity(
        AlgorithmId::QuantMlGbdt,
        net_dec,
        None,
        cost.explicit_fee_bps(),
    );
    Some(ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: AlgorithmId::QuantMlGbdt,
        route_key: format!(
            "quant_ml:{}:{}:{}",
            s.symbol,
            quote.exchange.as_str(),
            dir_key
        ),
        summary: format!(
            "[GBDT v{}] {} {} {} @ {} (样本外胜率 {:.1}% => 预测扣费净利 +{:.2} bps)",
            model.generation,
            s.symbol,
            quote.exchange,
            dir_zh,
            quote.limit_px_dec.normalize(),
            model.oos_win_rate_pct,
            net_dec
        ),
        raw_spread_bps: gross_dec,
        estimated_cost_bps: cost_total_dec,
        factor_score_bps: net_dec,
        edge_estimate: None,
        notional_usd,
        annualized_yield_pct: None,
        legs: vec![build_quant_leg(
            0,
            quote.exchange,
            &s.symbol,
            side,
            quote.limit_px_dec,
            quote.qty_dec,
        )],
        detected_at_ms: ctx.now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan,
        cost_breakdown: Some(cost),
        cost_estimate: None,
    })
}

fn decimal_to_f64(d: Decimal) -> f64 {
    d.to_f64().unwrap_or(0.0)
}

pub(super) fn f64_to_dec(v: f64, dp: u32) -> Decimal {
    if !v.is_finite() {
        return Decimal::ZERO;
    }
    Decimal::from_f64(v).unwrap_or(dec!(0)).round_dp(dp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{FeedSource, OrderBookSnapshot, PriceLevel};

    fn make_perp_book(
        exchange: ExchangeId,
        symbol: &str,
        bid_px: Decimal,
        ask_px: Decimal,
        qty: Decimal,
        ts_ms: i64,
    ) -> OrderBookSnapshot {
        let step = ((ask_px - bid_px).abs() / dec!(2)).max(dec!(0.0001));
        let per_lvl = (qty / dec!(5)).normalize();
        OrderBookSnapshot {
            exchange,
            symbol: symbol.to_string(),
            instrument: InstrumentType::Perp,
            bids: (0..5i64)
                .map(|i| PriceLevel {
                    price: (bid_px - step * Decimal::from(i)).max(dec!(0.0001)),
                    quantity: per_lvl,
                })
                .collect(),
            asks: (0..5i64)
                .map(|i| PriceLevel {
                    price: ask_px + step * Decimal::from(i),
                    quantity: per_lvl,
                })
                .collect(),
            timestamp_ms: ts_ms,
            sequence: 1,
            source: FeedSource::LiveWs,
        }
    }

    fn make_usdc_peg_book(ts_ms: i64) -> OrderBookSnapshot {
        OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "USDC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel {
                price: dec!(0.9999),
                quantity: dec!(100000),
            }],
            asks: vec![PriceLevel {
                price: dec!(1.0001),
                quantity: dec!(100000),
            }],
            timestamp_ms: ts_ms,
            sequence: 1,
            source: FeedSource::LiveWs,
        }
    }

    /// 验证链上强平瀑布与拥挤反转策略始终锁定 Hyperliquid 执行（即使中市值合约前 5 档深度介于 $100~$1000 或与 Binance 存在 >4bps 瀑布折价，也绝不静默漂移至 Binance；低于 $100 薄盘口则严格 Fail-Closed）。
    #[test]
    fn hl_cascade_stays_pinned_to_hyperliquid_and_fails_closed_on_thin_book() {
        let now_ms = 1_700_000_000_000i64;
        let store = MarketStore::new();
        store.update_book(make_usdc_peg_book(now_ms));
        // Binance 价格高于 Hyperliquid 12 bps（空头方向在旧逻辑下会因 adverse_bps > 4.0 被错误改道至 Binance），且 Hyperliquid 顶层深度为 $300（满足 $30 实盘单，低于 $1000）
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "DOT/USDT",
            dec!(5.006),
            dec!(5.007),
            dec!(1000),
            now_ms,
        ));
        store.update_book(make_perp_book(
            ExchangeId::Hyperliquid,
            "DOT/USDT",
            dec!(5.000),
            dec!(5.001),
            dec!(60),
            now_ms,
        ));

        let snap = SymbolFeatureSnapshot {
            timestamp_ms: now_ms,
            symbol: "DOT/USDT".to_string(),
            primary_exchange: ExchangeId::Binance,
            quote_to_usdt_fx: 1.0,
            best_bid: 5.000,
            best_ask: 5.001,
            mid_price_usd: 5.0005,
            perp_maker_fee_bps: 1.5,
            perp_taker_fee_bps: 4.0,
            spread_bps: 2.0,
            obi_top1: 0.0,
            obi_top5: 0.0,
            obi_top10: 0.0,
            book_pressure_bps: 0.0,
            depth_top5_usd_log: 5.7,
            ret_15s_bps: -6.0,
            ret_1m_bps: -18.0,
            ret_5m_bps: -22.0,
            ret_15m_bps: -10.0,
            realized_vol_5m_bps: 8.0,
            zscore_5m: -1.5,
            xs_momentum_rank: 0.2,
            lead_lag_div_bps: 0.0,
            spot_perp_basis_bps: 0.0,
            funding_rate_bps: 1.0,
            cross_funding_spread_bps: 1.2,
            hl_oi_change_1m_pct: -0.2,
            hl_oi_change_5m_pct: 1.5,
            hl_oracle_premium_bps: 3.0,
            hl_hourly_funding_bps: 2.2,
            hl_impact_spread_bps: 2.0,
            ofi_top1_norm: -0.2,
            ofi_top5_norm: -0.25,
            vamp_pressure_bps: -0.8,
            book_slope_asymmetry: 0.0,
            depth_top10_usd_log: 6.0,
            quote_intensity_log: 2.0,
            hl_vs_binance_basis_bps: -12.0,
            hl_vs_binance_zscore: -1.8,
            btc_lead_ret_1m_bps: -5.0,
            minutes_to_next_funding: 25.0,
            minutes_since_last_funding: 35.0,
            prev_high_15m: 5.05,
            prev_low_15m: 4.98,
            consensus_venues: 3,
            bars_count: 8,
            book_timestamp_ms: now_ms,
            availability_mask: crate::quant::FEAT_HAS_HL_ONCHAIN
                | crate::quant::FEAT_HAS_BTC_LEAD_1M
                | crate::quant::FEAT_HAS_FULL_1M_BARS
                | crate::quant::FEAT_HAS_FULL_5M_BARS,
        };

        let exchanges = crate::config::SystemConfig::default().exchanges;
        let opp = evaluate_onchain_liquidation_cascade(&snap, &store, &exchanges, None, now_ms)
            .expect("Hyperliquid $300 L2 depth must emit Hyperliquid-pinned cascade signal");
        assert_eq!(opp.legs.len(), 1);
        assert_eq!(opp.legs[0].exchange, ExchangeId::Hyperliquid);
        assert_eq!(opp.route_key, "quant_hl_cascade:DOT/USDT:hyperliquid:short");

        // 当 Hyperliquid 盘口极度枯竭（仅 $40 < $100 最低 L2 VWAP 探测线）时必须 Fail-Closed 拒单，绝不回退 Binance 或 BBO
        store.update_book(make_perp_book(
            ExchangeId::Hyperliquid,
            "DOT/USDT",
            dec!(5.000),
            dec!(5.001),
            dec!(8),
            now_ms + 10,
        ));
        assert!(
            evaluate_onchain_liquidation_cascade(&snap, &store, &exchanges, None, now_ms + 10)
                .is_none(),
            "Thin <$100 Hyperliquid book must strictly Fail-Closed instead of falling back to Binance"
        );
    }

    #[test]
    fn ofi_cross_lag_signal_pins_strictly_to_laggard_hyperliquid_and_never_chases_binance() {
        let now_ms = 1_780_000_000_000;
        let store = MarketStore::new();
        store.update_book(make_usdc_peg_book(now_ms));
        // Binance 深盘口（$2500），已先跌至 5.672；Hyperliquid 中等盘口（$300 < 旧版 $1000 探测阈值），滞后停在 5.678 (+10.6 bps)
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "AVAX/USDT",
            dec!(5.672),
            dec!(5.673),
            dec!(450),
            now_ms,
        ));
        store.update_book(make_perp_book(
            ExchangeId::Hyperliquid,
            "AVAX/USDT",
            dec!(5.685),
            dec!(5.686),
            dec!(55),
            now_ms,
        ));

        let mut snap = SymbolFeatureSnapshot {
            timestamp_ms: now_ms,
            symbol: "AVAX/USDT".to_string(),
            primary_exchange: ExchangeId::Binance,
            quote_to_usdt_fx: 1.0,
            best_bid: 5.672,
            best_ask: 5.673,
            mid_price_usd: 5.6725,
            perp_maker_fee_bps: 1.5,
            perp_taker_fee_bps: 4.0,
            spread_bps: 1.8,
            obi_top1: -0.3,
            obi_top5: -0.4,
            obi_top10: -0.35,
            book_pressure_bps: -0.9,
            depth_top5_usd_log: 5.5,
            ret_15s_bps: -5.0,
            ret_1m_bps: -9.0,
            ret_5m_bps: -8.0,
            ret_15m_bps: -6.0,
            realized_vol_5m_bps: 7.0,
            zscore_5m: -1.1,
            xs_momentum_rank: 0.3,
            lead_lag_div_bps: 0.0,
            spot_perp_basis_bps: 0.0,
            funding_rate_bps: 0.5,
            cross_funding_spread_bps: 0.5,
            hl_oi_change_1m_pct: 0.0,
            hl_oi_change_5m_pct: 0.0,
            hl_oracle_premium_bps: 0.0,
            hl_hourly_funding_bps: 0.1,
            hl_impact_spread_bps: 1.8,
            ofi_top1_norm: -0.65,
            ofi_top5_norm: -0.72,
            vamp_pressure_bps: -0.85,
            book_slope_asymmetry: 0.0,
            depth_top10_usd_log: 5.8,
            quote_intensity_log: 2.0,
            hl_vs_binance_basis_bps: 22.0,
            hl_vs_binance_zscore: 1.9,
            btc_lead_ret_1m_bps: -2.0,
            minutes_to_next_funding: 30.0,
            minutes_since_last_funding: 30.0,
            prev_high_15m: 5.72,
            prev_low_15m: 5.66,
            consensus_venues: 2,
            bars_count: 10,
            book_timestamp_ms: now_ms,
            availability_mask: crate::quant::FEAT_HAS_BTC_LEAD_1M
                | crate::quant::FEAT_HAS_FULL_1M_BARS
                | crate::quant::FEAT_HAS_FULL_5M_BARS
                | crate::quant::FEAT_HAS_L2_DEPTH
                | crate::quant::FEAT_HAS_HL_BN_BASIS,
        };

        let exchanges = crate::config::SystemConfig::default().exchanges;
        let opp = evaluate_ofi_lead_lag_alpha(&snap, &store, &exchanges, None, now_ms)
            .expect("Cross-lag OFI signal with $312 HL L2 depth must route to lagging Hyperliquid");
        assert_eq!(opp.legs[0].exchange, ExchangeId::Hyperliquid);
        assert_eq!(opp.route_key, "quant_ofi:AVAX/USDT:hyperliquid:short");

        // 若 Hyperliquid 盘口过期或深度不足 <$100，跨所滞后信号必须严格 Fail-Closed，严禁回退去已经跌完的 Binance 追空！
        store.update_book(make_perp_book(
            ExchangeId::Hyperliquid,
            "AVAX/USDT",
            dec!(5.678),
            dec!(5.679),
            dec!(10),
            now_ms + 10,
        ));
        assert!(
            evaluate_ofi_lead_lag_alpha(&snap, &store, &exchanges, None, now_ms + 10).is_none(),
            "Cross-lag OFI signal must NOT fall back to Binance when Hyperliquid depth is insufficient"
        );

        // 纯 OFI 强趋势分支（pure_ofi_short）若在 Binance 执行，严禁叠加 HL-BN 跨所滞后基差虚增毛空间
        snap.ofi_top1_norm = -0.80;
        snap.ofi_top5_norm = -0.85;
        snap.vamp_pressure_bps = -1.5;
        snap.btc_lead_ret_1m_bps = -8.0;
        if let Some(bn_opp) =
            evaluate_ofi_lead_lag_alpha(&snap, &store, &exchanges, None, now_ms + 10)
        {
            assert_eq!(bn_opp.legs[0].exchange, ExchangeId::Binance);
            // composite_ofi = 0.8275 -> 0.8275*14 + 1.5*2 = 14.585 bps (无 10.6*0.75 = 7.95 bps 虚增)
            assert!(bn_opp.raw_spread_bps <= dec!(15.0));
        }
    }

    #[test]
    fn wave2a_paper_markout_ticket_beta_1_8_eliminates_equal_weight_fake_profit() {
        let now_ms = 1_783_000_000_000i64;
        let store = MarketStore::new();
        // 入场：Long $1,000 OP @ $2.00 (500 OP) + Short $1,800 ARB @ $1.00 (1,800 ARB)，beta = 1.8，总部署毛名义本金 = $2,800
        let ticket = PaperMarkoutTicket {
            algo_key: "quant_pair_mr",
            route_key: "quant_pair_mr:OP/USDT:ARB/USDT:long_a".to_string(),
            due_at_ms: now_ms + 300_000,
            notional_usd: 2_800.0,
            round_trip_fees_bps: 10.0,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "OP/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: dec!(2.00),
                    quantity: dec!(500),
                    client_order_id: None,
                    reduce_only: false,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Binance,
                    symbol: "ARB/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: dec!(1.00),
                    quantity: dec!(1800),
                    client_order_id: None,
                    reduce_only: false,
                },
            ],
            exit_plan: None,
            peak_net_bps: Decimal::ZERO,
            is_passive_maker: false,
            passive_filled: true,
            passive_expire_at_ms: now_ms,
        };

        // 1. 横盘 0 波动：Long OP 平仓卖入 bid=2.00（bid=2.00 < ask=2.0002），Short ARB 平仓买入 ask=1.00（bid=0.9998 < ask=1.00）
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "OP/USDT",
            dec!(2.00),
            dec!(2.0002),
            dec!(10_000),
            now_ms + 60_000,
        ));
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "ARB/USDT",
            dec!(0.9998),
            dec!(1.00),
            dec!(10_000),
            now_ms + 60_000,
        ));
        let flat_bps = compute_ticket_exit_gross_bps(&ticket, &store).unwrap();
        assert!(
            flat_bps.abs() < 1e-9,
            "Flat market at beta=1.8 must produce exact 0.0 bps gross PnL, got {}",
            flat_bps
        );

        // 2. 纯大盘 beta=1.8 中性同向波动：OP 平仓卖入 bid=2.036 (+1.8% => +$18.00)，ARB 平仓买入 ask=1.010 (+1.0% => -$18.00)
        //    旧 0.5/0.5 等权错误公式会凭空算出 0.5*180 + 0.5*(-100) = +40 bps 假毛利；真实美元净和严格为 $0.00 (0.0 bps)！
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "OP/USDT",
            dec!(2.036),
            dec!(2.0362),
            dec!(10_000),
            now_ms + 120_000,
        ));
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "ARB/USDT",
            dec!(1.0098),
            dec!(1.010),
            dec!(10_000),
            now_ms + 120_000,
        ));
        let beta_neutral_bps = compute_ticket_exit_gross_bps(&ticket, &store).unwrap();
        assert!(
            beta_neutral_bps.abs() < 1e-6,
            "Market-neutral 1.8x/1.0x beta move (+$18 OP - $18 ARB = $0) must yield 0.0 bps, never +40 bps fake profit: got {}",
            beta_neutral_bps
        );
    }

    #[test]
    fn r2_paper_markout_ticket_ratchets_peak_net_bps_and_triggers_chandelier_trailing_stop() {
        let now_ms = 1_783_000_000_000i64;
        let store = MarketStore::new();
        let engine = QuantAlphaEngine::default();
        let plan = ExitPlan::derive_for_opportunity(
            AlgorithmId::QuantOiFundingSqueeze,
            dec!(60.0),
            None,
            dec!(10.0),
        )
        .expect("swing exit plan with trailing activation 48 bps / retrace 20 bps");

        {
            let mut g = engine.inner.lock();
            g.open_tickets.push_back(PaperMarkoutTicket {
                algo_key: "quant_oi_squeeze",
                route_key: "quant_oi_squeeze:SOL/USDT:long".to_string(),
                due_at_ms: now_ms + 5_400_000,
                notional_usd: 1_000.0,
                round_trip_fees_bps: 10.0,
                legs: vec![PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "SOL/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: dec!(100.00),
                    quantity: dec!(10),
                    client_order_id: None,
                    reduce_only: false,
                }],
                exit_plan: Some(plan),
                peak_net_bps: Decimal::ZERO,
                is_passive_maker: false,
                passive_filled: true,
                passive_expire_at_ms: now_ms,
            });
        }

        // 第 1 拍：价格冲高至 bid=100.70 -> gross=+70 bps, net=+60 bps >= activation(48 bps)，尚未回撤不平仓，但棘轮记录 peak_net_bps = +60 bps
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "SOL/USDT",
            dec!(100.70),
            dec!(100.72),
            dec!(500),
            now_ms + 10_000,
        ));
        let (_, stats1) = engine.paper_verification_snapshot(&store, now_ms + 10_000);
        let sq1 = stats1
            .iter()
            .find(|s| s.algorithm_key == "quant_oi_squeeze")
            .unwrap();
        assert_eq!(sq1.open_tickets, 1);
        assert_eq!(sq1.closed_trades, 0);

        // 第 2 拍：价格回落至 bid=100.45 -> gross=+45 bps, net=+35 bps <= 60 - max(20, 60*0.36=21.6) = 38.4 bps -> 触发 Chandelier TRAILING_STOP 锁定利润！
        store.update_book(make_perp_book(
            ExchangeId::Binance,
            "SOL/USDT",
            dec!(100.45),
            dec!(100.47),
            dec!(500),
            now_ms + 20_000,
        ));
        let (_, stats2) = engine.paper_verification_snapshot(&store, now_ms + 20_000);
        let sq2 = stats2
            .iter()
            .find(|s| s.algorithm_key == "quant_oi_squeeze")
            .unwrap();
        assert_eq!(sq2.open_tickets, 0);
        assert_eq!(sq2.closed_trades, 1);
        assert_eq!(sq2.winning_trades, 1);
    }
}
