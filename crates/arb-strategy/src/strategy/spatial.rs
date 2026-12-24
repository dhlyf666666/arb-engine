//! 跨所空间、衍生品价差、主从被动做市回归与跨所库存再平衡策略评估引擎。
//! 1. 彻底废除进程级全局静态 `OnceLock<DashMap>`，将 Z-Score 基差滚动窗口收敛为 `SpatialArbitrageStrategy` 实例级自有状态；
//! 2. 全链路消除硬编码 `.round_dp(6)` 价格截断，前置接入 `MarketSpecProvider` 核算 `price_tick`/`qty_step` 损耗与现货买单基础币手续费（`fee_in_base_qty`）；
//! 3. `SpatialMakerTaker` 严禁在主盘价格落于从盘宽买卖点差内部时盲挂被动单；
//! 4. 原生支持 `/USDT` 与 `/USDC` 双计价体系，汇率缺失或脱锚时严格 Fail-Closed。

use std::sync::Arc;

use dashmap::DashMap;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::{ExchangesConfig, SpatialStrategyConfig, SystemConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::plugin::{
    compute_matched_dual_leg_sizing, quantize_leg_price, quantize_leg_qty_floor,
    validate_strict_market_spec, MarketSpecProvider, StrategyMarketSpec,
};
use crate::positions::InventoryRebalancer;
use crate::strategy::ArbitrageStrategy;
use crate::types::{
    split_symbol, AlgorithmId, ArbitrageOpportunity, ExchangeId, ExitPlan, InstrumentType,
    OpportunityIntentKind, OrderBookSnapshot, PlannedLeg, RoundTripCost, Side, StrategyKind,
    DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
};

/// 衍生品与被动做市类策略的最大合理毛价差上限（bps）。
const MAX_RATIONAL_SPATIAL_SPREAD_BPS: Decimal = dec!(150.0);
/// 现货跨所搬砖行情畸形报价上限（bps）。
const MAX_SPOT_FEED_SANITY_SPREAD_BPS: Decimal = dec!(1000.0);
/// 被动做市挂单允许的目标所自身买卖盘口最大点差（bps）。
const MAX_MAKER_BOOK_SPREAD_BPS: Decimal = dec!(22.0);
/// 主从被动做市挂单逆向选择安全缓冲（bps）。
const MAKER_ADVERSE_SELECTION_BPS: Decimal = dec!(1.8);
/// 跨所永续基差均值回归环形采样窗口容量。
const SPREAD_RING_CAPACITY: usize = 48;
/// 跨所永续基差两次有效采样的最小时间间隔（毫秒）。
const SPREAD_SAMPLE_INTERVAL_MS: i64 = 1_500;
/// 触发永续基差 Z-Score 均值回归所需的最小历史样本数。
const MIN_ZSCORE_SAMPLES: usize = 12;
/// 触发双永续 Taker 基差均值回归的最小中间价 Z-Score 倍数。
const MIN_BASIS_ZSCORE: Decimal = dec!(2.2);
/// Z-Score 分母标准差下限（bps）。
const MIN_STD_DEV_FLOOR_BPS: Decimal = dec!(1.2);
/// 跨越 `USDC` 与 `USDT` 不同稳定币结算所建仓时的汇率摩擦缓冲（bps）。
const CROSS_STABLE_FX_CUSHION_BPS: Decimal = dec!(0.5);
/// 主所领航-从所被动回归做市触发所需的最小滚动中间价 Z-Score 倍数。
const MIN_LEAD_MAKER_BASIS_ZSCORE: Decimal = dec!(2.0);
/// 被动基差回归做市目标止盈收敛捕获比例。
const LEAD_MAKER_REVERSION_CAPTURE_RATIO: Decimal = dec!(0.82);
/// 从盘被动挂单撤单延迟安全缓冲（bps）。
const LEAD_MAKER_CANCEL_BUFFER_BPS: Decimal = dec!(1.2);
/// VIP 库存再平衡策略触发所需的最小跨所现货偏斜优势得分。
const MIN_VIP_REBALANCE_SKEW_SCORE: Decimal = dec!(0.18);
/// VIP 库存再平衡策略享受充提摩擦补贴后的最低净边际下限（bps）。
const VIP_REBALANCE_SUBSIDIZED_FLOOR_BPS: Decimal = dec!(0.30);
/// 基点换算常数 `10_000`。
const BPS_SCALE: Decimal = dec!(10000);
/// 双边平仓跨盘口半点差折算系数 `0.5`。
const HALF_SPREAD_FACTOR: Decimal = dec!(0.5);
/// 衍生品四腿全周期扣费后的最低净边际比例折算系数。
const DERIVATIVE_ROUND_TRIP_MIN_EDGE_RATIO: Decimal = dec!(0.35);

type SpreadPairKey = (ExchangeId, ExchangeId, String);

/// 固定容量的跨所永续中间价基差环形统计窗口，零堆分配维护滚动均值与标准差，并缓存统计结果以支持热路径无写锁并发读取。
#[derive(Clone)]
struct RollingSpreadWindow {
    samples: [f64; SPREAD_RING_CAPACITY],
    len: usize,
    cursor: usize,
    last_sample_ms: i64,
    cached_stats: Option<(Decimal, Decimal)>,
}

impl Default for RollingSpreadWindow {
    fn default() -> Self {
        Self {
            samples: [0.0; SPREAD_RING_CAPACITY],
            len: 0,
            cursor: 0,
            last_sample_ms: i64::MIN,
            cached_stats: None,
        }
    }
}

impl RollingSpreadWindow {
    /// 判断当前事件时间戳是否达到最小基差采样间隔，供热路径先走读锁短路避免 `DashMap` 分片写锁争用。
    #[inline]
    fn should_sample(&self, now_ms: i64) -> bool {
        now_ms.saturating_sub(self.last_sample_ms) >= SPREAD_SAMPLE_INTERVAL_MS
    }

    fn observe(&mut self, spread_bps: f64, now_ms: i64) {
        if !self.should_sample(now_ms) {
            return;
        }
        self.samples[self.cursor] = spread_bps;
        self.cursor = (self.cursor + 1) % SPREAD_RING_CAPACITY;
        if self.len < SPREAD_RING_CAPACITY {
            self.len += 1;
        }
        self.last_sample_ms = now_ms;
        self.cached_stats = self.compute_mean_and_std();
    }

    #[inline]
    fn mean_and_std(&self) -> Option<(Decimal, Decimal)> {
        self.cached_stats
    }

    fn compute_mean_and_std(&self) -> Option<(Decimal, Decimal)> {
        if self.len < MIN_ZSCORE_SAMPLES {
            return None;
        }
        let slice = &self.samples[..self.len];
        let count = self.len as f64;
        let mean = slice.iter().sum::<f64>() / count;
        let variance = slice
            .iter()
            .map(|v| {
                let diff = *v - mean;
                diff * diff
            })
            .sum::<f64>()
            / count;
        let std_dev = variance.sqrt();
        let mean_dec = Decimal::from_f64_retain(mean)?.round_dp(4);
        let std_dec = Decimal::from_f64_retain(std_dev)?.round_dp(4);
        Some((mean_dec, std_dec))
    }
}

fn decimal_to_f64(val: Decimal) -> f64 {
    (val.mantissa() as f64) / 10f64.powi(val.scale() as i32)
}

fn anchor_tier_rank(ex: ExchangeId) -> u8 {
    match ex {
        ExchangeId::Binance => 0,
        ExchangeId::Okx => 1,
        ExchangeId::Bybit => 2,
        ExchangeId::Astralx | ExchangeId::Hotcoin | ExchangeId::Hyperliquid => 3,
    }
}

/// 判断指定交易所在目标币对上是否以 `USDC` 作为实际保证金/结算货币。
fn venue_settles_in_usdc(ex: ExchangeId, symbol: &str) -> bool {
    ex == ExchangeId::Hyperliquid
        || split_symbol(symbol).is_some_and(|(_, q)| q.eq_ignore_ascii_case("USDC"))
}

/// 构造保留完整 `Decimal` / `price_tick` 精度的计划执行腿（彻底根除 `.round_dp(6)` 截断失真）。
fn build_planned_leg(
    leg_index: usize,
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
    side: Side,
    limit_price: Decimal,
    quantity: Decimal,
) -> PlannedLeg {
    PlannedLeg {
        leg_index,
        exchange,
        symbol: symbol.to_string(),
        instrument,
        side,
        expected_price: limit_price.normalize(),
        quantity: quantity.normalize(),
        client_order_id: None,
        reduce_only: false,
    }
}

/// 估算双腿衍生品或对冲头寸在平仓退出时跨越双所买卖盘口所需的预期半点差摩擦（bps）。
fn estimate_exit_half_spread_drag_bps(
    book_a: &OrderBookSnapshot,
    book_b: &OrderBookSnapshot,
) -> Decimal {
    let sp_a = book_a.spread_bps().unwrap_or(Decimal::ZERO).max(Decimal::ZERO);
    let sp_b = book_b.spread_bps().unwrap_or(Decimal::ZERO).max(Decimal::ZERO);
    (sp_a + sp_b) * HALF_SPREAD_FACTOR
}

/// 校验被动挂单所（`maker_ex`）与主动对冲锚定所（`anchor_ex`）的角色组合是否安全有效。
fn is_valid_maker_hedge_pair(
    maker_ex: ExchangeId,
    anchor_ex: ExchangeId,
    strict_sell_lag: bool,
) -> bool {
    if anchor_ex == ExchangeId::Hyperliquid {
        return anchor_tier_rank(maker_ex) <= 2;
    }
    if anchor_tier_rank(anchor_ex) > 2 {
        return false;
    }
    if strict_sell_lag {
        anchor_tier_rank(maker_ex) > anchor_tier_rank(anchor_ex)
    } else {
        anchor_tier_rank(maker_ex) >= anchor_tier_rank(anchor_ex)
    }
}

/// 跨所空间、主从做市对冲、双永续价差与库存再平衡扫描共享只读上下文（收敛方法入参）。
struct SpatialScanContext<'a> {
    cfg: &'a SpatialStrategyConfig,
    store: &'a MarketStore,
    exchanges: &'a ExchangesConfig,
    portfolio: Option<&'a AccountPortfolio>,
    spec_provider: Option<&'a dyn MarketSpecProvider>,
    spread_windows: &'a DashMap<SpreadPairKey, RollingSpreadWindow>,
    now_ms: i64,
}

impl<'a> SpatialScanContext<'a> {
    fn fresh_book(
        &self,
        ex: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<Arc<OrderBookSnapshot>> {
        self.store
            .get_fresh_strategy_book(ex, symbol, instrument, self.now_ms, false)
    }

    fn has_toxic_anchor_flow(&self, ex: ExchangeId, symbol: &str, side: Side) -> bool {
        self.store
            .detect_adverse_toxic_jump(ex, symbol, side, self.now_ms)
            .is_some()
    }

    /// 严格故障闭合（Fail-Closed）获取指定交易所与品种计价货币折合 `USDT/USD` 汇率。
    fn quote_fx(&self, ex: ExchangeId, symbol: &str, instrument: InstrumentType) -> Option<Decimal> {
        self.store
            .try_venue_quote_to_usdt_rate_at(ex, symbol, instrument, self.now_ms)
            .filter(|fx| *fx > Decimal::ZERO)
    }

    /// 当注入了 `MarketSpecProvider` 时严格 Fail-Closed：缺失或非法交易对规格直接返回 `None` 阻断发单，
    /// 避免实盘回落 8 位小数与跳过 `min_notional`。未注入提供器时返回 `Some(None)`（仅限无规格单测）。
    fn spec(
        &self,
        ex: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<Option<StrategyMarketSpec>> {
        match self.spec_provider {
            Some(p) => p
                .market_spec(ex, symbol, instrument)
                .and_then(validate_strict_market_spec)
                .map(Some),
            None => Some(None),
        }
    }

    fn verify_min_notional(
        spec: Option<StrategyMarketSpec>,
        notional_usd: Decimal,
    ) -> bool {
        spec.is_none_or(|s| s.meets_min_notional(notional_usd))
    }

    /// 跨所永续中间价基差采样与滚动均值/标准差读取：
    /// 1. 采样冷却窗口（`1,500ms`）内优先走 `DashMap::get` 共享读锁直接返回缓存统计值，彻底消除扫描热路径上的分片写锁争用；
    /// 2. 仅当首次建键或超过采样间隔时才获取分片写锁推进环形窗口并更新缓存统计值。
    fn query_and_observe_mid_basis(
        &self,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
        symbol: &str,
        mid_basis_bps: Decimal,
    ) -> Option<(Decimal, Decimal)> {
        let key = (buy_ex, sell_ex, symbol.to_string());
        if let Some(view) = self.spread_windows.get(&key) {
            if !view.should_sample(self.now_ms) {
                return view.mean_and_std();
            }
        }
        let mut entry = self.spread_windows.entry(key).or_default();
        let stats = entry.mean_and_std();
        entry.observe(decimal_to_f64(mid_basis_bps), self.now_ms);
        stats
    }

    fn cross_stable_fx_cushion_bps(ex_a: ExchangeId, ex_b: ExchangeId, symbol: &str) -> Decimal {
        if venue_settles_in_usdc(ex_a, symbol) != venue_settles_in_usdc(ex_b, symbol) {
            CROSS_STABLE_FX_CUSHION_BPS
        } else {
            Decimal::ZERO
        }
    }
}

/// 被动基差回归做市单次报价、跨点差外侧校准及双腿 L2 冲击滑点快照。
struct LeadMakerQuote {
    maker_limit_px: Decimal,
    anchor_avg_px: Decimal,
    anchor_worst_px: Decimal,
    exec_spread_bps: Decimal,
    outer_calibrated_reversion_bps: Decimal,
    anchor_entry_vwap_impact_bps: Decimal,
    maker_exit_vwap_impact_bps: Decimal,
    anchor_exit_vwap_impact_bps: Decimal,
    maker_qty: Decimal,
    anchor_qty: Decimal,
    rounding_drag_bps: Decimal,
    dir_tag: &'static str,
}

/// 实例级隔离的跨所空间与衍生品价差检测器：内部持有独立的 `spread_windows` 滚动统计状态，彻底消除回测与实盘间的全局状态污染。
#[derive(Clone, Default)]
pub struct SpatialArbitrageStrategy {
    override_cfg: Option<SpatialStrategyConfig>,
    spread_windows: Arc<DashMap<SpreadPairKey, RollingSpreadWindow>>,
}

/// 跨所空间套利检测器别名。
pub type SpatialArbitrageDetector = SpatialArbitrageStrategy;

impl SpatialArbitrageStrategy {
    /// 使用指定静态配置构造实例隔离的空间套利策略检测器。
    pub fn new(config: SpatialStrategyConfig) -> Self {
        Self {
            override_cfg: Some(config),
            spread_windows: Arc::new(DashMap::new()),
        }
    }

    /// 构造跟随运行时配置热更新且拥有独立基差滚动窗口的空间套利策略检测器。
    pub fn dynamic() -> Self {
        Self {
            override_cfg: None,
            spread_windows: Arc::new(DashMap::new()),
        }
    }

    /// 向当前检测器实例预热指定交易所对的永续历史中间价基差基线（零全局副作用）。
    pub fn seed_spread_history(
        &self,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
        symbol: &str,
        historical_spreads_bps: &[Decimal],
        base_ts_ms: i64,
    ) {
        let key = (buy_ex, sell_ex, symbol.to_string());
        let mut win = RollingSpreadWindow::default();
        for (idx, val) in historical_spreads_bps.iter().enumerate() {
            let ts = base_ts_ms + (idx as i64) * (SPREAD_SAMPLE_INTERVAL_MS + 10);
            win.observe(decimal_to_f64(*val), ts);
        }
        self.spread_windows.insert(key, win);
    }

    /// 清空当前检测器实例的跨所永续价差统计缓存（不影响任何其他 `StrategyEngine` 或回测实例）。
    pub fn clear_spread_history(&self) {
        self.spread_windows.clear();
    }

    /// 返回当前检测器实例缓存的跨所基差交易对数量。
    pub fn tracked_spread_pairs_len(&self) -> usize {
        self.spread_windows.len()
    }

    /// 在当前检测器实例上按指定 `AlgorithmId`、显式空间套利配置与可选规格目录执行隔离评估（支持实例级参数覆盖）。
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_algorithm_with_config_and_specs(
        &self,
        algo: AlgorithmId,
        cfg: &SpatialStrategyConfig,
        exchanges: &ExchangesConfig,
        symbols: &[String],
        store: &MarketStore,
        portfolio: Option<&AccountPortfolio>,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let ctx = SpatialScanContext {
            cfg,
            store,
            exchanges,
            portfolio,
            spec_provider,
            spread_windows: &self.spread_windows,
            now_ms,
        };
        Self::evaluate_slice(&ctx, symbols, Some(algo))
    }

    /// 在当前检测器实例上按指定 `AlgorithmId` 与可选规格目录执行隔离评估。
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_algorithm_with_specs(
        &self,
        algo: AlgorithmId,
        sys_cfg: &SystemConfig,
        symbols: &[String],
        store: &MarketStore,
        portfolio: Option<&AccountPortfolio>,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        self.evaluate_algorithm_with_config_and_specs(
            algo,
            &sys_cfg.strategies.spatial,
            &sys_cfg.exchanges,
            symbols,
            store,
            portfolio,
            spec_provider,
            now_ms,
        )
    }

    /// 在当前检测器实例上按给定配置与可选规格目录扫描全部配置交易对。
    pub fn evaluate_config_with_specs(
        &self,
        cfg: &SpatialStrategyConfig,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        portfolio: Option<&AccountPortfolio>,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let ctx = SpatialScanContext {
            cfg,
            store,
            exchanges,
            portfolio,
            spec_provider,
            spread_windows: &self.spread_windows,
            now_ms,
        };
        Self::evaluate_slice(&ctx, &cfg.symbols, None)
    }

    /// 使用无共享状态的独立临时实例扫描配置的全部交易对（零全局静态缓存）。
    pub fn evaluate_with_config(
        cfg: &SpatialStrategyConfig,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        Self::dynamic().evaluate_config_with_specs(cfg, store, exchanges, portfolio, None, now_ms)
    }

    /// 使用无共享状态的独立临时实例扫描指定币对切片（零全局静态缓存）。
    pub fn evaluate_for_symbols(
        sys_cfg: &SystemConfig,
        symbols: &[String],
        store: &MarketStore,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let inst = Self::dynamic();
        let ctx = SpatialScanContext {
            cfg: &sys_cfg.strategies.spatial,
            store,
            exchanges: &sys_cfg.exchanges,
            portfolio,
            spec_provider: None,
            spread_windows: &inst.spread_windows,
            now_ms,
        };
        Self::evaluate_slice(&ctx, symbols, None)
    }

    /// 使用无共享状态的独立临时实例评估单一指定空间子算法（含 Z-Score 历史需求的场景请调用实例方法 `evaluate_algorithm_with_specs`）。
    pub fn evaluate_for_algorithm(
        algo: AlgorithmId,
        sys_cfg: &SystemConfig,
        symbols: &[String],
        store: &MarketStore,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        Self::dynamic().evaluate_algorithm_with_specs(
            algo, sys_cfg, symbols, store, portfolio, None, now_ms,
        )
    }

    fn evaluate_slice(
        ctx: &SpatialScanContext<'_>,
        symbols: &[String],
        filter_algo: Option<AlgorithmId>,
    ) -> Vec<ArbitrageOpportunity> {
        let mut opportunities = Vec::new();
        let active_exchanges = ctx.exchanges.enabled_exchanges();
        if active_exchanges.len() < 2 || ctx.cfg.target_notional_usd <= Decimal::ZERO {
            return opportunities;
        }

        for symbol in symbols {
            for &buy_ex in &active_exchanges {
                for &sell_ex in &active_exchanges {
                    if buy_ex == sell_ex {
                        continue;
                    }
                    Self::evaluate_pair_algorithms(
                        ctx,
                        symbol,
                        buy_ex,
                        sell_ex,
                        filter_algo,
                        &mut opportunities,
                    );
                }
            }
        }

        opportunities.sort_by_key(|a| std::cmp::Reverse(a.effective_ranking_bps()));
        opportunities
    }

    fn evaluate_pair_algorithms(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
        filter: Option<AlgorithmId>,
        out: &mut Vec<ArbitrageOpportunity>,
    ) {
        let want = |target: AlgorithmId| filter.is_none_or(|f| f == target);
        let has_spot_l2 = ctx
            .store
            .get_book(buy_ex, symbol, InstrumentType::Spot)
            .is_some_and(|b| b.has_multi_level_l2())
            && ctx
                .store
                .get_book(sell_ex, symbol, InstrumentType::Spot)
                .is_some_and(|b| b.has_multi_level_l2());
        let has_perp_l2 = ctx
            .store
            .get_book(buy_ex, symbol, InstrumentType::Perp)
            .is_some_and(|b| b.has_multi_level_l2())
            && ctx
                .store
                .get_book(sell_ex, symbol, InstrumentType::Perp)
                .is_some_and(|b| b.has_multi_level_l2());

        if has_spot_l2 && want(AlgorithmId::SpatialTakerTaker) {
            if let Some(opp) = Self::evaluate_spot_taker_pair(ctx, symbol, buy_ex, sell_ex) {
                out.push(opp);
            }
        }
        if has_spot_l2 && want(AlgorithmId::VipVolumeRebalanceAssist) {
            if let Some(opp) = Self::evaluate_vip_volume_rebalance_pair(ctx, symbol, buy_ex, sell_ex)
            {
                out.push(opp);
            }
        }
        if has_perp_l2 && want(AlgorithmId::PerpSpatialTaker) {
            if let Some(opp) = Self::evaluate_perp_taker_pair(ctx, symbol, buy_ex, sell_ex) {
                out.push(opp);
            }
        }
        if want(AlgorithmId::SpatialMakerTaker) {
            if let Some(opp) = Self::evaluate_lead_lag_maker_taker(ctx, symbol, buy_ex, sell_ex) {
                out.push(opp);
            }
            if let Some(opp) =
                Self::evaluate_lead_lag_sell_maker_taker(ctx, symbol, buy_ex, sell_ex)
            {
                out.push(opp);
            }
        }
        if has_perp_l2 && want(AlgorithmId::PerpBasisMeanReversion) {
            if let Some(opp) = Self::evaluate_perp_basis_zscore_pair(ctx, symbol, buy_ex, sell_ex) {
                out.push(opp);
            }
        }
        if has_perp_l2 && want(AlgorithmId::LeadLagMakerBasisMr) {
            if let Some(opp) =
                Self::evaluate_lead_lag_maker_basis_reversion(ctx, symbol, buy_ex, sell_ex)
            {
                out.push(opp);
            }
        }
    }

    /// 算法 1 (`spatial:`): 跨所现货双边吃单套利（前置扣除买腿基础币手续费 `fee_in_base_qty` 与双边 `price_tick`/`qty_step` 截断损耗，保证 `0` 裸空头残差）。
    fn evaluate_spot_taker_pair(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        if ctx.has_toxic_anchor_flow(buy_ex, symbol, Side::Buy)
            || ctx.has_toxic_anchor_flow(sell_ex, symbol, Side::Sell)
        {
            return None;
        }
        let min_cov = ctx.cfg.min_depth_coverage_ratio.max(dec!(1.0));
        let buy_book = ctx.fresh_book(buy_ex, symbol, InstrumentType::Spot)?;
        let sell_book = ctx.fresh_book(sell_ex, symbol, InstrumentType::Spot)?;
        let buy_fx = ctx.quote_fx(buy_ex, symbol, InstrumentType::Spot)?;
        let sell_fx = ctx.quote_fx(sell_ex, symbol, InstrumentType::Spot)?;
        if buy_book.best_bid().is_none()
            || sell_book.best_bid()?.price * sell_fx <= buy_book.best_ask()?.price * buy_fx
        {
            return None;
        }
        let target_buy_native = ctx.cfg.target_notional_usd / buy_fx;
        if buy_book.total_ask_quote_depth() < target_buy_native * min_cov {
            return None;
        }

        let probe_buy = buy_book.vwap_buy_by_quote(target_buy_native)?;
        let buy_fee_rate = ctx.exchanges.taker_fee_rate_for(buy_ex, symbol, InstrumentType::Spot);
        let sell_fee_rate = ctx.exchanges.taker_fee_rate_for(sell_ex, symbol, InstrumentType::Spot);
        let buy_spec = ctx.spec(buy_ex, symbol, InstrumentType::Spot)?;
        let sell_spec = ctx.spec(sell_ex, symbol, InstrumentType::Spot)?;
        let sized = compute_matched_dual_leg_sizing(
            probe_buy.base_qty,
            InstrumentType::Spot,
            buy_fee_rate,
            buy_spec,
            sell_spec,
        )?;
        if sell_book.total_bid_base_depth() < sized.sell_order_qty * min_cov {
            return None;
        }

        let buy_fill = buy_book.vwap_buy_base(sized.buy_order_qty)?;
        let sell_fill = sell_book.vwap_sell_base(sized.sell_order_qty)?;
        let (q_buy_limit, buy_tick_drag) =
            quantize_leg_price(buy_fill.worst_price, Side::Buy, false, buy_spec)?;
        let (q_sell_limit, sell_tick_drag) =
            quantize_leg_price(sell_fill.worst_price, Side::Sell, false, sell_spec)?;
        if q_sell_limit > sell_book.best_bid()?.price {
            return None;
        }

        let eff_buy_px = buy_fill.avg_price + buy_tick_drag;
        let eff_sell_px = (sell_fill.avg_price - sell_tick_drag).max(Decimal::ZERO);
        let spent_buy_usdt = sized.buy_order_qty * eff_buy_px * buy_fx;
        let sell_gross_usdt = sized.sell_order_qty * eff_sell_px * sell_fx;
        if spent_buy_usdt <= Decimal::ZERO
            || !SpatialScanContext::verify_min_notional(buy_spec, spent_buy_usdt)
            || !SpatialScanContext::verify_min_notional(sell_spec, sell_gross_usdt)
        {
            return None;
        }

        let matched_buy_principal_usdt = sized.sell_order_qty * buy_fill.avg_price * buy_fx;
        let gross_usd = (sized.sell_order_qty * sell_fill.avg_price * sell_fx)
            - matched_buy_principal_usdt;
        let sell_fee_usd = sell_gross_usdt * sell_fee_rate;
        let fx_bps = SpatialScanContext::cross_stable_fx_cushion_bps(buy_ex, sell_ex, symbol);
        let slip_usd = spent_buy_usdt * ((ctx.cfg.slippage_buffer_bps + fx_bps) / BPS_SCALE);
        let net_usd = (sell_gross_usdt - sell_fee_usd) - spent_buy_usdt - slip_usd;
        let gross_bps = (gross_usd / matched_buy_principal_usdt.max(dec!(0.0001))) * BPS_SCALE;
        if gross_bps > MAX_SPOT_FEED_SANITY_SPREAD_BPS {
            return None;
        }
        let net_bps = (net_usd / spent_buy_usdt) * BPS_SCALE;
        let fees_bps = (gross_bps - net_bps).max(Decimal::ZERO);

        let skew_adj = ctx
            .portfolio
            .map(|pf| {
                InventoryRebalancer::route_skew_threshold_adjustment_bps(
                    pf,
                    buy_ex,
                    sell_ex,
                    symbol,
                    ctx.cfg.inventory_skew_bias_bps,
                )
            })
            .unwrap_or(Decimal::ZERO);
        let min_req_bps = (ctx.cfg.min_net_spread_bps + skew_adj).max(dec!(1.0));
        if net_bps < min_req_bps || net_usd <= Decimal::ZERO {
            return None;
        }

        let skew_note = if skew_adj.abs() >= dec!(0.1) {
            format!(" [skew {:+.2}bps]", skew_adj)
        } else {
            String::new()
        };
        Some(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::SpatialTakerTaker,
            route_key: format!("spatial:{}:{}:{}", symbol, buy_ex.as_str(), sell_ex.as_str()),
            summary: format!(
                "{} Buy {} @ {} -> Sell {} @ {} (+{:.2} bps net){}",
                symbol,
                buy_ex,
                buy_fill.avg_price.normalize(),
                sell_ex,
                sell_fill.avg_price.normalize(),
                net_bps,
                skew_note
            ),
            raw_spread_bps: gross_bps.round_dp(2),
            estimated_cost_bps: fees_bps.round_dp(2),
            factor_score_bps: net_bps.round_dp(2),
            edge_estimate: None,
            notional_usd: spent_buy_usdt.round_dp(2),
            annualized_yield_pct: None,
            legs: vec![
                build_planned_leg(
                    0,
                    buy_ex,
                    symbol,
                    InstrumentType::Spot,
                    Side::Buy,
                    q_buy_limit,
                    sized.buy_order_qty,
                ),
                build_planned_leg(
                    1,
                    sell_ex,
                    symbol,
                    InstrumentType::Spot,
                    Side::Sell,
                    q_sell_limit,
                    sized.sell_order_qty,
                ),
            ],
            detected_at_ms: ctx.now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        })
    }

    /// 算法 6 (`vip_rebalance:`): 跨所现货库存偏斜辅助再平衡（前置扣减现货买单基础币手续费与步长截断损耗）。
    fn evaluate_vip_volume_rebalance_pair(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        let pf = ctx.portfolio?;
        let (base_asset, quote_asset) = split_symbol(symbol)?;
        if ctx.has_toxic_anchor_flow(buy_ex, symbol, Side::Buy)
            || ctx.has_toxic_anchor_flow(sell_ex, symbol, Side::Sell)
        {
            return None;
        }
        let skew_score =
            compute_spot_rebalance_skew_score(pf, buy_ex, sell_ex, base_asset, quote_asset)?;
        if skew_score < MIN_VIP_REBALANCE_SKEW_SCORE {
            return None;
        }

        let buy_book = ctx.fresh_book(buy_ex, symbol, InstrumentType::Spot)?;
        let sell_book = ctx.fresh_book(sell_ex, symbol, InstrumentType::Spot)?;
        let buy_fx = ctx.quote_fx(buy_ex, symbol, InstrumentType::Spot)?;
        let sell_fx = ctx.quote_fx(sell_ex, symbol, InstrumentType::Spot)?;
        let target_buy_native = ctx.cfg.target_notional_usd / buy_fx;
        let probe_buy = buy_book.vwap_buy_by_quote(target_buy_native)?;
        let buy_fee_rate = ctx.exchanges.taker_fee_rate_for(buy_ex, symbol, InstrumentType::Spot);
        let sell_fee_rate = ctx.exchanges.taker_fee_rate_for(sell_ex, symbol, InstrumentType::Spot);
        let buy_spec = ctx.spec(buy_ex, symbol, InstrumentType::Spot)?;
        let sell_spec = ctx.spec(sell_ex, symbol, InstrumentType::Spot)?;
        let sized = compute_matched_dual_leg_sizing(
            probe_buy.base_qty,
            InstrumentType::Spot,
            buy_fee_rate,
            buy_spec,
            sell_spec,
        )?;
        let buy_fill = buy_book.vwap_buy_base(sized.buy_order_qty)?;
        if pf.spot_balance(sell_ex, base_asset) < sized.sell_order_qty
            || pf.spot_balance(buy_ex, quote_asset) < buy_fill.quote_qty
        {
            return None;
        }
        let sell_fill = sell_book.vwap_sell_base(sized.sell_order_qty)?;
        let (q_buy_limit, buy_tick_drag) =
            quantize_leg_price(buy_fill.worst_price, Side::Buy, false, buy_spec)?;
        let (q_sell_limit, sell_tick_drag) =
            quantize_leg_price(sell_fill.worst_price, Side::Sell, false, sell_spec)?;

        let spent_buy_usdt = sized.buy_order_qty * (buy_fill.avg_price + buy_tick_drag) * buy_fx;
        let sell_gross_usdt =
            sized.sell_order_qty * (sell_fill.avg_price - sell_tick_drag).max(Decimal::ZERO) * sell_fx;
        if spent_buy_usdt <= Decimal::ZERO
            || !SpatialScanContext::verify_min_notional(buy_spec, spent_buy_usdt)
            || !SpatialScanContext::verify_min_notional(sell_spec, sell_gross_usdt)
        {
            return None;
        }
        let matched_principal = sized.sell_order_qty * buy_fill.avg_price * buy_fx;
        let gross_usd = (sized.sell_order_qty * sell_fill.avg_price * sell_fx) - matched_principal;
        let sell_fee = sell_gross_usdt * sell_fee_rate;
        let fx_bps = SpatialScanContext::cross_stable_fx_cushion_bps(buy_ex, sell_ex, symbol);
        let slip_usd = spent_buy_usdt * ((ctx.cfg.slippage_buffer_bps + fx_bps) / BPS_SCALE);
        let net_usd = (sell_gross_usdt - sell_fee) - spent_buy_usdt - slip_usd;
        let gross_bps = (gross_usd / matched_principal.max(dec!(0.0001))) * BPS_SCALE;
        if gross_bps > MAX_SPOT_FEED_SANITY_SPREAD_BPS {
            return None;
        }
        let net_bps = (net_usd / spent_buy_usdt) * BPS_SCALE;
        let fees_bps = (gross_bps - net_bps).max(Decimal::ZERO);
        if net_bps < VIP_REBALANCE_SUBSIDIZED_FLOOR_BPS || net_usd <= Decimal::ZERO {
            return None;
        }

        Some(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::VipVolumeRebalanceAssist,
            route_key: format!(
                "vip_rebalance:{}:{}:{}",
                symbol,
                buy_ex.as_str(),
                sell_ex.as_str()
            ),
            summary: format!(
                "{} VIP Inventory Rebalance Buy {} @ {} -> Sell {} @ {} (skew={:.0}%, +{:.2} bps net)",
                symbol,
                buy_ex,
                buy_fill.avg_price.normalize(),
                sell_ex,
                sell_fill.avg_price.normalize(),
                skew_score * dec!(100),
                net_bps
            ),
            raw_spread_bps: gross_bps.round_dp(2),
            estimated_cost_bps: fees_bps.round_dp(2),
            factor_score_bps: net_bps.round_dp(2),
            edge_estimate: None,
            notional_usd: spent_buy_usdt.round_dp(2),
            annualized_yield_pct: None,
            legs: vec![
                build_planned_leg(
                    0,
                    buy_ex,
                    symbol,
                    InstrumentType::Spot,
                    Side::Buy,
                    q_buy_limit,
                    sized.buy_order_qty,
                ),
                build_planned_leg(
                    1,
                    sell_ex,
                    symbol,
                    InstrumentType::Spot,
                    Side::Sell,
                    q_sell_limit,
                    sized.sell_order_qty,
                ),
            ],
            detected_at_ms: ctx.now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        })
    }

    /// 算法 2 (`perp_spatial:`): 跨所双永续合约价差套利（前置扣除四腿手续费、平仓半点差及合约乘数/步长损耗）。
    fn evaluate_perp_taker_pair(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        if ctx.has_toxic_anchor_flow(buy_ex, symbol, Side::Buy)
            || ctx.has_toxic_anchor_flow(sell_ex, symbol, Side::Sell)
        {
            return None;
        }
        let min_cov = ctx.cfg.min_depth_coverage_ratio.max(dec!(1.0));
        let buy_book = ctx.fresh_book(buy_ex, symbol, InstrumentType::Perp)?;
        let sell_book = ctx.fresh_book(sell_ex, symbol, InstrumentType::Perp)?;
        let buy_fx = ctx.quote_fx(buy_ex, symbol, InstrumentType::Perp)?;
        let sell_fx = ctx.quote_fx(sell_ex, symbol, InstrumentType::Perp)?;
        if sell_book.best_bid()?.price * sell_fx <= buy_book.best_ask()?.price * buy_fx {
            return None;
        }
        let target_buy_native = ctx.cfg.target_notional_usd / buy_fx;
        if buy_book.total_ask_quote_depth() < target_buy_native * min_cov {
            return None;
        }

        let probe_buy = buy_book.vwap_buy_by_quote(target_buy_native)?;
        let buy_spec = ctx.spec(buy_ex, symbol, InstrumentType::Perp)?;
        let sell_spec = ctx.spec(sell_ex, symbol, InstrumentType::Perp)?;
        let sized = compute_matched_dual_leg_sizing(
            probe_buy.base_qty,
            InstrumentType::Perp,
            Decimal::ZERO,
            buy_spec,
            sell_spec,
        )?;
        let base_qty = sized.sell_order_qty;
        if base_qty != sized.buy_order_qty
            || base_qty <= Decimal::ZERO
            || sell_book.total_bid_base_depth() < base_qty * min_cov
        {
            return None;
        }
        let buy_fill = buy_book.vwap_buy_base(base_qty)?;
        let sell_fill = sell_book.vwap_sell_base(base_qty)?;
        let (q_buy_limit, buy_tick_drag) =
            quantize_leg_price(buy_fill.worst_price, Side::Buy, false, buy_spec)?;
        let (q_sell_limit, sell_tick_drag) =
            quantize_leg_price(sell_fill.worst_price, Side::Sell, false, sell_spec)?;

        let actual_quote = base_qty * (buy_fill.avg_price + buy_tick_drag) * buy_fx;
        let sell_quote_usdt =
            base_qty * (sell_fill.avg_price - sell_tick_drag).max(Decimal::ZERO) * sell_fx;
        if actual_quote <= Decimal::ZERO
            || !SpatialScanContext::verify_min_notional(buy_spec, actual_quote)
            || !SpatialScanContext::verify_min_notional(sell_spec, sell_quote_usdt)
        {
            return None;
        }
        let gross_usd = sell_quote_usdt - actual_quote;
        let gross_bps = (gross_usd / actual_quote) * BPS_SCALE;
        if gross_bps <= Decimal::ZERO || gross_bps > MAX_RATIONAL_SPATIAL_SPREAD_BPS {
            return None;
        }

        let buy_taker_bps = ctx.exchanges.fee_bps_for(buy_ex, symbol, InstrumentType::Perp, false);
        let sell_taker_bps = ctx.exchanges.fee_bps_for(sell_ex, symbol, InstrumentType::Perp, false);
        let open_and_close_fees_bps = (buy_taker_bps + sell_taker_bps) * dec!(2);
        let exit_spread_drag_bps = estimate_exit_half_spread_drag_bps(&buy_book, &sell_book);
        let fx_bps = SpatialScanContext::cross_stable_fx_cushion_bps(buy_ex, sell_ex, symbol);
        let round_trip_friction_bps = open_and_close_fees_bps
            + exit_spread_drag_bps
            + ctx.cfg.slippage_buffer_bps
            + fx_bps
            + sized.lot_rounding_drag_bps;
        let net_bps = gross_bps - round_trip_friction_bps;
        let min_req_bps =
            (ctx.cfg.min_net_spread_bps * DERIVATIVE_ROUND_TRIP_MIN_EDGE_RATIO).max(dec!(1.2));
        if net_bps < min_req_bps {
            return None;
        }
        let net_usd = actual_quote * (net_bps / BPS_SCALE);
        if net_usd <= Decimal::ZERO {
            return None;
        }

        Some(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::PerpSpatialTaker,
            route_key: format!(
                "perp_spatial:{}:{}:{}",
                symbol,
                buy_ex.as_str(),
                sell_ex.as_str()
            ),
            summary: format!(
                "{} Dual-Perp Long {} @ {} / Short {} @ {} (+{:.2} bps 4-leg net)",
                symbol,
                buy_ex,
                buy_fill.avg_price.normalize(),
                sell_ex,
                sell_fill.avg_price.normalize(),
                net_bps
            ),
            raw_spread_bps: gross_bps.round_dp(2),
            estimated_cost_bps: round_trip_friction_bps.round_dp(2),
            factor_score_bps: net_bps.round_dp(2),
            edge_estimate: None,
            notional_usd: actual_quote.round_dp(2),
            annualized_yield_pct: None,
            legs: vec![
                build_planned_leg(
                    0,
                    buy_ex,
                    symbol,
                    InstrumentType::Perp,
                    Side::Buy,
                    q_buy_limit,
                    base_qty,
                ),
                build_planned_leg(
                    1,
                    sell_ex,
                    symbol,
                    InstrumentType::Perp,
                    Side::Sell,
                    q_sell_limit,
                    base_qty,
                ),
            ],
            detected_at_ms: ctx.now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: ExitPlan::derive_for_opportunity(
                AlgorithmId::PerpSpatialTaker,
                net_bps,
                Some(gross_bps),
                open_and_close_fees_bps,
            ),
            cost_breakdown: None,
            cost_estimate: None,
        })
    }

    /// 算法 3 (`maker_taker:`): 主从所滞后被动买单做市对冲。
    /// 硬性微观结构门禁：主所可执行对冲卖价必须严格突破从盘卖一价（`anchor_sell_usdt > maker_ask_usdt`，绝不允许主盘价格处于从盘宽买卖点差内部时盲挂被动买单！）。
    fn evaluate_lead_lag_maker_taker(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        maker_ex: ExchangeId,
        anchor_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        if !is_valid_maker_hedge_pair(maker_ex, anchor_ex, false)
            || ctx.has_toxic_anchor_flow(anchor_ex, symbol, Side::Sell)
        {
            return None;
        }
        let anchor_perp = ctx.fresh_book(anchor_ex, symbol, InstrumentType::Perp)?;
        if !anchor_perp.has_multi_level_l2() {
            return None;
        }
        let (maker_inst, maker_book, maker_fee_bps) =
            Self::select_tight_maker_book(ctx, maker_ex, symbol)?;
        let maker_bid = maker_book.best_bid()?.price;
        let maker_ask = maker_book.best_ask()?.price;
        if maker_bid <= Decimal::ZERO || maker_ask < maker_bid {
            return None;
        }
        let maker_fx = ctx.quote_fx(maker_ex, symbol, maker_inst)?;
        let anchor_fx = ctx.quote_fx(anchor_ex, symbol, InstrumentType::Perp)?;
        let maker_spec = ctx.spec(maker_ex, symbol, maker_inst)?;
        let anchor_spec = ctx.spec(anchor_ex, symbol, InstrumentType::Perp)?;
        let (q_maker_bid, _) = quantize_leg_price(maker_bid, Side::Buy, true, maker_spec)?;
        let maker_bid_usdt = q_maker_bid * maker_fx;
        let maker_ask_usdt = maker_ask * maker_fx;
        if maker_bid_usdt <= Decimal::ZERO {
            return None;
        }

        let raw_qty = ctx.cfg.target_notional_usd / maker_bid_usdt;
        let maker_fee_rate = (maker_fee_bps / BPS_SCALE).max(Decimal::ZERO);
        let sized = compute_matched_dual_leg_sizing(
            raw_qty,
            maker_inst,
            maker_fee_rate,
            maker_spec,
            anchor_spec,
        )?;
        let anchor_sell = anchor_perp.vwap_sell_base(sized.sell_order_qty)?;
        let (q_anchor_limit, anchor_tick_drag) =
            quantize_leg_price(anchor_sell.worst_price, Side::Sell, false, anchor_spec)?;
        let anchor_sell_usdt =
            (anchor_sell.avg_price - anchor_tick_drag).max(Decimal::ZERO) * anchor_fx;
        // 严禁主盘价处于从盘 [maker_bid, maker_ask] 宽点差内部时盲挂被动买单
        if anchor_sell_usdt <= maker_ask_usdt {
            return None;
        }

        let gross_bps = ((anchor_sell_usdt - maker_bid_usdt) / maker_bid_usdt) * BPS_SCALE;
        if gross_bps <= Decimal::ZERO || gross_bps > MAX_RATIONAL_SPATIAL_SPREAD_BPS {
            return None;
        }
        let round_trip_cost = Self::compute_maker_taker_round_trip_cost(
            ctx,
            (maker_ex, maker_inst, maker_fee_bps, Side::Buy, sized.buy_order_qty),
            (anchor_ex, Side::Sell, sized.sell_order_qty),
            symbol,
            (&maker_book, &anchor_perp),
            sized.lot_rounding_drag_bps,
        );
        let total_cost_bps = round_trip_cost.total_bps();
        let net_bps = gross_bps - total_cost_bps;
        let min_req_bps =
            (ctx.cfg.min_net_spread_bps * DERIVATIVE_ROUND_TRIP_MIN_EDGE_RATIO).max(dec!(1.2));
        if net_bps < min_req_bps {
            return None;
        }

        let maker_notional_usd = sized.buy_order_qty * maker_bid_usdt;
        let anchor_notional_usd = sized.sell_order_qty * anchor_sell_usdt;
        if !SpatialScanContext::verify_min_notional(maker_spec, maker_notional_usd)
            || !SpatialScanContext::verify_min_notional(anchor_spec, anchor_notional_usd)
        {
            return None;
        }
        let notional_usd = maker_notional_usd.round_dp(2);
        Some(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::SpatialMakerTaker,
            route_key: format!(
                "maker_taker:{}:{}:{}",
                symbol,
                maker_ex.as_str(),
                anchor_ex.as_str()
            ),
            summary: format!(
                "{} Post-Only {:?} Buy {} @ {} -> Perp Hedge {} @ {} (+{:.2} bps round-trip net)",
                symbol,
                maker_inst,
                maker_ex,
                q_maker_bid.normalize(),
                anchor_ex,
                anchor_sell.avg_price.normalize(),
                net_bps
            ),
            raw_spread_bps: gross_bps.round_dp(2),
            estimated_cost_bps: total_cost_bps.round_dp(2),
            factor_score_bps: net_bps.round_dp(2),
            edge_estimate: None,
            notional_usd,
            annualized_yield_pct: None,
            legs: vec![
                build_planned_leg(
                    0,
                    maker_ex,
                    symbol,
                    maker_inst,
                    Side::Buy,
                    q_maker_bid,
                    sized.buy_order_qty,
                ),
                build_planned_leg(
                    1,
                    anchor_ex,
                    symbol,
                    InstrumentType::Perp,
                    Side::Sell,
                    q_anchor_limit,
                    sized.sell_order_qty,
                ),
            ],
            detected_at_ms: ctx.now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: ExitPlan::derive_for_opportunity(
                AlgorithmId::SpatialMakerTaker,
                net_bps,
                Some(gross_bps),
                total_cost_bps,
            ),
            cost_breakdown: Some(round_trip_cost),
            cost_estimate: None,
        })
    }

    /// 算法 3b (`maker_taker:...sell-...`): 主从所反向被动卖单做市对冲。
    /// 硬性微观结构门禁：主所可执行对冲买价必须严格低于从盘买一价（`anchor_buy_usdt < maker_bid_usdt`，绝不允许主盘价格处于从盘宽点差内部时盲挂被动卖单！）。
    fn evaluate_lead_lag_sell_maker_taker(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        anchor_ex: ExchangeId,
        maker_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        if !is_valid_maker_hedge_pair(maker_ex, anchor_ex, true)
            || ctx.has_toxic_anchor_flow(anchor_ex, symbol, Side::Buy)
        {
            return None;
        }
        let anchor_perp = ctx.fresh_book(anchor_ex, symbol, InstrumentType::Perp)?;
        if !anchor_perp.has_multi_level_l2() {
            return None;
        }
        let (maker_inst, maker_book, maker_fee_bps) =
            Self::select_tight_maker_book(ctx, maker_ex, symbol)?;
        let maker_bid = maker_book.best_bid()?.price;
        let maker_ask = maker_book.best_ask()?.price;
        if maker_ask <= Decimal::ZERO || maker_bid <= Decimal::ZERO || maker_ask < maker_bid {
            return None;
        }
        let maker_fx = ctx.quote_fx(maker_ex, symbol, maker_inst)?;
        let anchor_fx = ctx.quote_fx(anchor_ex, symbol, InstrumentType::Perp)?;
        let maker_spec = ctx.spec(maker_ex, symbol, maker_inst)?;
        let anchor_spec = ctx.spec(anchor_ex, symbol, InstrumentType::Perp)?;
        let (q_maker_ask, _) = quantize_leg_price(maker_ask, Side::Sell, true, maker_spec)?;
        let maker_bid_usdt = maker_bid * maker_fx;
        let maker_ask_usdt = q_maker_ask * maker_fx;

        let raw_qty = ctx.cfg.target_notional_usd / maker_ask_usdt;
        let sized = compute_matched_dual_leg_sizing(
            raw_qty,
            InstrumentType::Perp,
            Decimal::ZERO,
            anchor_spec,
            maker_spec,
        )?;
        let base_qty = sized.sell_order_qty;
        if base_qty <= Decimal::ZERO || base_qty != sized.buy_order_qty {
            return None;
        }
        if maker_inst == InstrumentType::Spot {
            if let Some(pf) = ctx.portfolio {
                let base_asset = split_symbol(symbol).map_or(symbol, |(b, _)| b);
                if pf.spot_balance(maker_ex, base_asset) < base_qty {
                    return None;
                }
            }
        }

        let anchor_buy = anchor_perp.vwap_buy_base(base_qty)?;
        let (q_anchor_limit, anchor_tick_drag) =
            quantize_leg_price(anchor_buy.worst_price, Side::Buy, false, anchor_spec)?;
        let anchor_buy_usdt = (anchor_buy.avg_price + anchor_tick_drag) * anchor_fx;
        if anchor_buy_usdt <= Decimal::ZERO || anchor_buy_usdt >= maker_bid_usdt {
            return None;
        }

        let gross_bps = ((maker_ask_usdt - anchor_buy_usdt) / anchor_buy_usdt) * BPS_SCALE;
        if gross_bps <= Decimal::ZERO || gross_bps > MAX_RATIONAL_SPATIAL_SPREAD_BPS {
            return None;
        }
        let round_trip_cost = Self::compute_maker_taker_round_trip_cost(
            ctx,
            (maker_ex, maker_inst, maker_fee_bps, Side::Sell, base_qty),
            (anchor_ex, Side::Buy, base_qty),
            symbol,
            (&maker_book, &anchor_perp),
            sized.lot_rounding_drag_bps,
        );
        let total_cost_bps = round_trip_cost.total_bps();
        let net_bps = gross_bps - total_cost_bps;
        let min_req_bps =
            (ctx.cfg.min_net_spread_bps * DERIVATIVE_ROUND_TRIP_MIN_EDGE_RATIO).max(dec!(1.2));
        if net_bps < min_req_bps {
            return None;
        }

        let maker_notional_usd = base_qty * maker_ask_usdt;
        let anchor_notional_usd = base_qty * anchor_buy_usdt;
        if !SpatialScanContext::verify_min_notional(maker_spec, maker_notional_usd)
            || !SpatialScanContext::verify_min_notional(anchor_spec, anchor_notional_usd)
        {
            return None;
        }
        let notional_usd = maker_notional_usd.round_dp(2);
        Some(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::SpatialMakerTaker,
            route_key: format!(
                "maker_taker:{}:sell-{}:buy-{}",
                symbol,
                maker_ex.as_str(),
                anchor_ex.as_str()
            ),
            summary: format!(
                "{} Post-Only {:?} Sell {} @ {} -> Perp Buy Hedge {} @ {} (+{:.2} bps round-trip net)",
                symbol,
                maker_inst,
                maker_ex,
                q_maker_ask.normalize(),
                anchor_ex,
                anchor_buy.avg_price.normalize(),
                net_bps
            ),
            raw_spread_bps: gross_bps.round_dp(2),
            estimated_cost_bps: total_cost_bps.round_dp(2),
            factor_score_bps: net_bps.round_dp(2),
            edge_estimate: None,
            notional_usd,
            annualized_yield_pct: None,
            legs: vec![
                build_planned_leg(
                    0,
                    maker_ex,
                    symbol,
                    maker_inst,
                    Side::Sell,
                    q_maker_ask,
                    base_qty,
                ),
                build_planned_leg(
                    1,
                    anchor_ex,
                    symbol,
                    InstrumentType::Perp,
                    Side::Buy,
                    q_anchor_limit,
                    base_qty,
                ),
            ],
            detected_at_ms: ctx.now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: ExitPlan::derive_for_opportunity(
                AlgorithmId::SpatialMakerTaker,
                net_bps,
                Some(gross_bps),
                total_cost_bps,
            ),
            cost_breakdown: Some(round_trip_cost),
            cost_estimate: None,
        })
    }

    /// 核算被动 Maker 开仓 + 主盘 Taker 对冲 + 双腿 Taker `IocLimit` 平仓的完整往返成本（含双腿平仓对手盘 L2 VWAP 冲击滑点）。
    fn compute_maker_taker_round_trip_cost(
        ctx: &SpatialScanContext<'_>,
        maker_leg: (ExchangeId, InstrumentType, Decimal, Side, Decimal),
        anchor_leg: (ExchangeId, Side, Decimal),
        symbol: &str,
        books: (&OrderBookSnapshot, &OrderBookSnapshot),
        lot_rounding_drag_bps: Decimal,
    ) -> RoundTripCost {
        let (maker_ex, maker_inst, maker_entry_bps, maker_entry_side, maker_qty) = maker_leg;
        let (anchor_ex, anchor_entry_side, anchor_qty) = anchor_leg;
        let anchor_taker_bps = ctx
            .exchanges
            .fee_bps_for(anchor_ex, symbol, InstrumentType::Perp, false);
        let maker_exit_bps = ctx
            .exchanges
            .fee_bps_for(maker_ex, symbol, maker_inst, false);
        let exit_spread_drag_bps = estimate_exit_half_spread_drag_bps(books.0, books.1);
        let maker_exit_impact_bps = books
            .0
            .quote_executable_base(
                maker_entry_side.opposite(),
                maker_qty,
                DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
            )
            .map_or(Decimal::ZERO, |(_, impact)| impact.max(Decimal::ZERO));
        let anchor_exit_impact_bps = books
            .1
            .quote_executable_base(
                anchor_entry_side.opposite(),
                anchor_qty,
                DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
            )
            .map_or(Decimal::ZERO, |(_, impact)| impact.max(Decimal::ZERO));
        let fx_bps = SpatialScanContext::cross_stable_fx_cushion_bps(maker_ex, anchor_ex, symbol);
        RoundTripCost {
            entry_fee_bps: maker_entry_bps + anchor_taker_bps,
            exit_fee_bps: maker_exit_bps + anchor_taker_bps,
            entry_vwap_impact_bps: Decimal::ZERO,
            exit_vwap_impact_bps: maker_exit_impact_bps + anchor_exit_impact_bps,
            spread_crossing_bps: exit_spread_drag_bps,
            funding_or_carry_drag_bps: Decimal::ZERO,
            fx_cushion_bps: fx_bps,
            tick_lot_drag_bps: lot_rounding_drag_bps,
            adverse_selection_bps: MAKER_ADVERSE_SELECTION_BPS,
        }
    }

    fn select_tight_maker_book(
        ctx: &SpatialScanContext<'_>,
        maker_ex: ExchangeId,
        symbol: &str,
    ) -> Option<(InstrumentType, Arc<OrderBookSnapshot>, Decimal)> {
        if let Some(perp_book) = ctx
            .fresh_book(maker_ex, symbol, InstrumentType::Perp)
            .filter(|b| b.has_multi_level_l2())
        {
            if perp_book
                .spread_bps()
                .is_some_and(|sp| sp >= Decimal::ZERO && sp <= MAX_MAKER_BOOK_SPREAD_BPS)
            {
                let perp_maker_bps =
                    ctx.exchanges
                        .fee_bps_for(maker_ex, symbol, InstrumentType::Perp, true);
                return Some((InstrumentType::Perp, perp_book, perp_maker_bps));
            }
        }
        let spot_book = ctx
            .fresh_book(maker_ex, symbol, InstrumentType::Spot)
            .filter(|b| b.has_multi_level_l2())?;
        let sp = spot_book.spread_bps()?;
        if sp < Decimal::ZERO || sp > MAX_MAKER_BOOK_SPREAD_BPS {
            return None;
        }
        let spot_maker_bps = ctx
            .exchanges
            .fee_bps_for(maker_ex, symbol, InstrumentType::Spot, true);
        Some((InstrumentType::Spot, spot_book, spot_maker_bps))
    }

    /// 算法 4 (`basis_mr:`): 跨所双永续基差 Z-Score 统计均值回归套利（使用实例级隔离 `spread_windows`）。
    fn evaluate_perp_basis_zscore_pair(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        let buy_book = ctx.fresh_book(buy_ex, symbol, InstrumentType::Perp)?;
        let sell_book = ctx.fresh_book(sell_ex, symbol, InstrumentType::Perp)?;
        let buy_fx = ctx.quote_fx(buy_ex, symbol, InstrumentType::Perp)?;
        let sell_fx = ctx.quote_fx(sell_ex, symbol, InstrumentType::Perp)?;
        let buy_mid = buy_book.mid_price()? * buy_fx;
        let sell_mid = sell_book.mid_price()? * sell_fx;
        if buy_mid <= Decimal::ZERO {
            return None;
        }
        let mid_spread_bps = ((sell_mid - buy_mid) / buy_mid) * BPS_SCALE;
        if mid_spread_bps.abs() > MAX_RATIONAL_SPATIAL_SPREAD_BPS {
            return None;
        }

        let (mean_bps, raw_std_bps) =
            ctx.query_and_observe_mid_basis(buy_ex, sell_ex, symbol, mid_spread_bps)?;
        let std_bps = raw_std_bps.max(MIN_STD_DEV_FLOOR_BPS);
        let mid_divergence_bps = mid_spread_bps - mean_bps;
        if mid_divergence_bps <= Decimal::ZERO
            || mid_divergence_bps > MAX_RATIONAL_SPATIAL_SPREAD_BPS
        {
            return None;
        }
        let z_score = mid_divergence_bps / std_bps;
        if z_score < MIN_BASIS_ZSCORE {
            return None;
        }

        let probe_buy = buy_book.vwap_buy_by_quote(ctx.cfg.target_notional_usd / buy_fx)?;
        let buy_spec = ctx.spec(buy_ex, symbol, InstrumentType::Perp)?;
        let sell_spec = ctx.spec(sell_ex, symbol, InstrumentType::Perp)?;
        let sized = compute_matched_dual_leg_sizing(
            probe_buy.base_qty,
            InstrumentType::Perp,
            Decimal::ZERO,
            buy_spec,
            sell_spec,
        )?;
        let base_qty = sized.sell_order_qty;
        if base_qty <= Decimal::ZERO || base_qty != sized.buy_order_qty {
            return None;
        }
        let buy_fill = buy_book.vwap_buy_base(base_qty)?;
        let sell_fill = sell_book.vwap_sell_base(base_qty)?;
        let (q_buy_limit, buy_tick_drag) =
            quantize_leg_price(buy_fill.worst_price, Side::Buy, false, buy_spec)?;
        let (q_sell_limit, sell_tick_drag) =
            quantize_leg_price(sell_fill.worst_price, Side::Sell, false, sell_spec)?;

        let buy_exec_usdt = (buy_fill.avg_price + buy_tick_drag) * buy_fx;
        let sell_exec_usdt =
            (sell_fill.avg_price - sell_tick_drag).max(Decimal::ZERO) * sell_fx;
        if !SpatialScanContext::verify_min_notional(buy_spec, base_qty * buy_exec_usdt)
            || !SpatialScanContext::verify_min_notional(sell_spec, base_qty * sell_exec_usdt)
        {
            return None;
        }
        let exec_spread_bps = ((sell_exec_usdt - buy_exec_usdt) / buy_exec_usdt) * BPS_SCALE;
        let reversion_bps = exec_spread_bps - mean_bps;
        if reversion_bps <= Decimal::ZERO || reversion_bps > MAX_RATIONAL_SPATIAL_SPREAD_BPS {
            return None;
        }

        let fx_bps = SpatialScanContext::cross_stable_fx_cushion_bps(buy_ex, sell_ex, symbol);
        let open_close_fees_bps = (ctx
            .exchanges
            .fee_bps_for(buy_ex, symbol, InstrumentType::Perp, false)
            + ctx
                .exchanges
                .fee_bps_for(sell_ex, symbol, InstrumentType::Perp, false))
            * dec!(2);
        let exit_spread_drag_bps = estimate_exit_half_spread_drag_bps(&buy_book, &sell_book);
        let round_trip_friction_bps = open_close_fees_bps
            + exit_spread_drag_bps
            + ctx.cfg.slippage_buffer_bps
            + fx_bps
            + sized.lot_rounding_drag_bps;
        let net_reversion_bps = reversion_bps - round_trip_friction_bps;
        let min_req_bps =
            (ctx.cfg.min_net_spread_bps * DERIVATIVE_ROUND_TRIP_MIN_EDGE_RATIO).max(dec!(1.5));
        if net_reversion_bps < min_req_bps {
            return None;
        }

        let notional_usd = (base_qty * buy_exec_usdt).round_dp(2);
        Some(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::PerpBasisMeanReversion,
            route_key: format!(
                "basis_mr:{}:{}:{}",
                symbol,
                buy_ex.as_str(),
                sell_ex.as_str()
            ),
            summary: format!(
                "{} Perp Z-Score={:.2} Long {} @ {} / Short {} @ {} (Mid {:+.1} vs Mean {:+.1} bps, +{:.2} bps 4-leg net)",
                symbol,
                z_score,
                buy_ex,
                buy_fill.avg_price.normalize(),
                sell_ex,
                sell_fill.avg_price.normalize(),
                mid_spread_bps,
                mean_bps,
                net_reversion_bps
            ),
            raw_spread_bps: reversion_bps.round_dp(2),
            estimated_cost_bps: round_trip_friction_bps.round_dp(2),
            factor_score_bps: net_reversion_bps.round_dp(2),
            edge_estimate: None,
            notional_usd,
            annualized_yield_pct: None,
            legs: vec![
                build_planned_leg(
                    0,
                    buy_ex,
                    symbol,
                    InstrumentType::Perp,
                    Side::Buy,
                    q_buy_limit,
                    base_qty,
                ),
                build_planned_leg(
                    1,
                    sell_ex,
                    symbol,
                    InstrumentType::Perp,
                    Side::Sell,
                    q_sell_limit,
                    base_qty,
                ),
            ],
            detected_at_ms: ctx.now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: ExitPlan::derive_for_opportunity(
                AlgorithmId::PerpBasisMeanReversion,
                net_reversion_bps,
                Some(exec_spread_bps),
                open_close_fees_bps,
            ),
            cost_breakdown: None,
            cost_estimate: None,
        })
    }

    /// 算法 5 (`lead_basis_mr:`): 主所领航-从所被动基差回归做市（实例隔离 Z-Score 门禁 + 步长对齐）。
    fn evaluate_lead_lag_maker_basis_reversion(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        let buy_is_lag_maker =
            anchor_tier_rank(buy_ex) > anchor_tier_rank(sell_ex) && anchor_tier_rank(sell_ex) <= 2;
        let sell_is_lag_maker =
            anchor_tier_rank(sell_ex) > anchor_tier_rank(buy_ex) && anchor_tier_rank(buy_ex) <= 2;
        if !buy_is_lag_maker && !sell_is_lag_maker {
            return None;
        }
        let (maker_ex, anchor_ex, maker_side) = if buy_is_lag_maker {
            (buy_ex, sell_ex, Side::Buy)
        } else {
            (sell_ex, buy_ex, Side::Sell)
        };
        if ctx.has_toxic_anchor_flow(anchor_ex, symbol, maker_side.opposite()) {
            return None;
        }

        let buy_book = ctx.fresh_book(buy_ex, symbol, InstrumentType::Perp)?;
        let sell_book = ctx.fresh_book(sell_ex, symbol, InstrumentType::Perp)?;
        if !buy_book.has_multi_level_l2() || !sell_book.has_multi_level_l2() {
            return None;
        }
        let (maker_book, anchor_book) = if buy_is_lag_maker {
            (&buy_book, &sell_book)
        } else {
            (&sell_book, &buy_book)
        };
        let maker_sp = maker_book.spread_bps()?;
        if maker_sp < Decimal::ZERO || maker_sp > MAX_MAKER_BOOK_SPREAD_BPS {
            return None;
        }

        let buy_mid = buy_book.mid_price()? * ctx.quote_fx(buy_ex, symbol, InstrumentType::Perp)?;
        let sell_mid = sell_book.mid_price()? * ctx.quote_fx(sell_ex, symbol, InstrumentType::Perp)?;
        if buy_mid <= Decimal::ZERO {
            return None;
        }
        let current_mid_basis_bps = ((sell_mid - buy_mid) / buy_mid) * BPS_SCALE;
        if current_mid_basis_bps.abs() > MAX_RATIONAL_SPATIAL_SPREAD_BPS {
            return None;
        }
        let (mean_mid_bps, raw_std_bps) =
            ctx.query_and_observe_mid_basis(buy_ex, sell_ex, symbol, current_mid_basis_bps)?;
        let mid_divergence_bps = current_mid_basis_bps - mean_mid_bps;
        if mid_divergence_bps <= Decimal::ZERO
            || mid_divergence_bps > MAX_RATIONAL_SPATIAL_SPREAD_BPS
        {
            return None;
        }
        let std_bps = raw_std_bps.max(MIN_STD_DEV_FLOOR_BPS);
        let z_score = mid_divergence_bps / std_bps;
        if z_score < MIN_LEAD_MAKER_BASIS_ZSCORE {
            return None;
        }

        Self::build_lead_maker_basis_opp(
            ctx,
            symbol,
            (maker_ex, anchor_ex, maker_side),
            (maker_book, anchor_book),
            (mean_mid_bps, mid_divergence_bps, z_score),
        )
    }

    /// 为 `LeadLagMakerBasisMr` 计算被动挂单与主所 Taker 对冲腿报价，并强制执行跨点差外侧与历史均值校准非穿透护栏：
    /// - 被动买单（`maker_bid`）：主所当前可执行对冲卖价与经历史基差均值校准后的公允卖价均须严格高于从盘外侧 `maker_ask`；
    /// - 被动卖单（`maker_ask`）：主所当前可执行对冲买价与经历史基差均值校准后的公允买价均须严格低于从盘外侧 `maker_bid`，
    ///   杜绝在从盘宽点差内部盲挂被动单或承受主盘劣价负期望对冲而暴露于突破毒流。
    fn quote_lead_maker_basis_legs(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        roles: (ExchangeId, ExchangeId, Side),
        books: (&OrderBookSnapshot, &OrderBookSnapshot),
        mean_mid_bps: Decimal,
    ) -> Option<LeadMakerQuote> {
        let (maker_ex, anchor_ex, maker_side) = roles;
        let (maker_book, anchor_book) = books;
        let maker_fx = ctx.quote_fx(maker_ex, symbol, InstrumentType::Perp)?;
        let anchor_fx = ctx.quote_fx(anchor_ex, symbol, InstrumentType::Perp)?;
        let maker_spec = ctx.spec(maker_ex, symbol, InstrumentType::Perp)?;
        let anchor_spec = ctx.spec(anchor_ex, symbol, InstrumentType::Perp)?;
        let basis_mult = Decimal::ONE + (mean_mid_bps / BPS_SCALE);
        if basis_mult <= Decimal::ZERO {
            return None;
        }
        let raw_bid = maker_book.best_bid()?.price;
        let raw_ask = maker_book.best_ask()?.price;
        if raw_bid <= Decimal::ZERO || raw_ask < raw_bid {
            return None;
        }

        match maker_side {
            Side::Buy => {
                let (m_bid, _) = quantize_leg_price(raw_bid, Side::Buy, true, maker_spec)?;
                let (m_ask_outer, _) = quantize_leg_price(raw_ask, Side::Sell, true, maker_spec)?;
                let m_bid_usdt = m_bid * maker_fx;
                let m_ask_outer_usdt = (m_ask_outer.max(raw_ask)) * maker_fx;
                if m_bid_usdt <= Decimal::ZERO || m_ask_outer_usdt < m_bid_usdt {
                    return None;
                }
                let raw_qty = ctx.cfg.target_notional_usd / m_bid_usdt;
                let sized = compute_matched_dual_leg_sizing(
                    raw_qty,
                    InstrumentType::Perp,
                    Decimal::ZERO,
                    maker_spec,
                    anchor_spec,
                )?;
                if sized.buy_order_qty != sized.sell_order_qty {
                    return None;
                }
                let qty = quantize_leg_qty_floor(sized.sell_order_qty, maker_spec);
                if qty <= Decimal::ZERO {
                    return None;
                }
                let a_sell = anchor_book.vwap_sell_base(qty)?;
                let (q_a_worst, a_drag) =
                    quantize_leg_price(a_sell.worst_price, Side::Sell, false, anchor_spec)?;
                let a_sell_usdt = (a_sell.avg_price - a_drag).max(Decimal::ZERO) * anchor_fx;
                let calibrated_a_sell_usdt = a_sell_usdt / basis_mult;
                if a_sell_usdt <= m_ask_outer_usdt || calibrated_a_sell_usdt <= m_ask_outer_usdt {
                    return None;
                }
                if !SpatialScanContext::verify_min_notional(maker_spec, qty * m_bid_usdt)
                    || !SpatialScanContext::verify_min_notional(anchor_spec, qty * a_sell_usdt)
                {
                    return None;
                }
                let a_entry_impact = anchor_book
                    .quote_executable_base(Side::Sell, qty, DEFAULT_MAX_BBO_TOP1_PARTICIPATION)
                    .map_or(Decimal::ZERO, |(_, impact)| impact.max(Decimal::ZERO));
                let m_exit_impact = maker_book
                    .quote_executable_base(Side::Sell, qty, DEFAULT_MAX_BBO_TOP1_PARTICIPATION)
                    .map_or(Decimal::ZERO, |(_, impact)| impact.max(Decimal::ZERO));
                let a_exit_impact = anchor_book
                    .quote_executable_base(Side::Buy, qty, DEFAULT_MAX_BBO_TOP1_PARTICIPATION)
                    .map_or(Decimal::ZERO, |(_, impact)| impact.max(Decimal::ZERO));
                let sp_bps = ((a_sell_usdt - m_bid_usdt) / m_bid_usdt) * BPS_SCALE;
                let calibrated_reversion_bps =
                    ((calibrated_a_sell_usdt - m_bid_usdt) / m_bid_usdt) * BPS_SCALE;
                Some(LeadMakerQuote {
                    maker_limit_px: m_bid,
                    anchor_avg_px: a_sell.avg_price,
                    anchor_worst_px: q_a_worst,
                    exec_spread_bps: sp_bps,
                    outer_calibrated_reversion_bps: calibrated_reversion_bps,
                    anchor_entry_vwap_impact_bps: a_entry_impact,
                    maker_exit_vwap_impact_bps: m_exit_impact,
                    anchor_exit_vwap_impact_bps: a_exit_impact,
                    maker_qty: qty,
                    anchor_qty: qty,
                    rounding_drag_bps: sized.lot_rounding_drag_bps,
                    dir_tag: "buy",
                })
            }
            Side::Sell => {
                let (m_ask, _) = quantize_leg_price(raw_ask, Side::Sell, true, maker_spec)?;
                let (m_bid_outer, _) = quantize_leg_price(raw_bid, Side::Buy, true, maker_spec)?;
                let m_ask_usdt = m_ask * maker_fx;
                let m_bid_outer_usdt = (m_bid_outer.min(raw_bid)) * maker_fx;
                if m_ask_usdt <= Decimal::ZERO
                    || m_bid_outer_usdt <= Decimal::ZERO
                    || m_ask_usdt < m_bid_outer_usdt
                {
                    return None;
                }
                let raw_qty = ctx.cfg.target_notional_usd / m_ask_usdt;
                let sized = compute_matched_dual_leg_sizing(
                    raw_qty,
                    InstrumentType::Perp,
                    Decimal::ZERO,
                    anchor_spec,
                    maker_spec,
                )?;
                if sized.buy_order_qty != sized.sell_order_qty {
                    return None;
                }
                let qty = quantize_leg_qty_floor(sized.sell_order_qty, maker_spec);
                if qty <= Decimal::ZERO {
                    return None;
                }
                let a_buy = anchor_book.vwap_buy_base(qty)?;
                let (q_a_worst, a_drag) =
                    quantize_leg_price(a_buy.worst_price, Side::Buy, false, anchor_spec)?;
                let a_buy_usdt = (a_buy.avg_price + a_drag) * anchor_fx;
                let calibrated_a_buy_usdt = a_buy_usdt * basis_mult;
                if a_buy_usdt <= Decimal::ZERO
                    || calibrated_a_buy_usdt <= Decimal::ZERO
                    || a_buy_usdt >= m_bid_outer_usdt
                    || calibrated_a_buy_usdt >= m_bid_outer_usdt
                {
                    return None;
                }
                if !SpatialScanContext::verify_min_notional(maker_spec, qty * m_ask_usdt)
                    || !SpatialScanContext::verify_min_notional(anchor_spec, qty * a_buy_usdt)
                {
                    return None;
                }
                let a_entry_impact = anchor_book
                    .quote_executable_base(Side::Buy, qty, DEFAULT_MAX_BBO_TOP1_PARTICIPATION)
                    .map_or(Decimal::ZERO, |(_, impact)| impact.max(Decimal::ZERO));
                let m_exit_impact = maker_book
                    .quote_executable_base(Side::Buy, qty, DEFAULT_MAX_BBO_TOP1_PARTICIPATION)
                    .map_or(Decimal::ZERO, |(_, impact)| impact.max(Decimal::ZERO));
                let a_exit_impact = anchor_book
                    .quote_executable_base(Side::Sell, qty, DEFAULT_MAX_BBO_TOP1_PARTICIPATION)
                    .map_or(Decimal::ZERO, |(_, impact)| impact.max(Decimal::ZERO));
                let sp_bps = ((m_ask_usdt - a_buy_usdt) / a_buy_usdt) * BPS_SCALE;
                let calibrated_reversion_bps =
                    ((m_ask_usdt - calibrated_a_buy_usdt) / calibrated_a_buy_usdt) * BPS_SCALE;
                Some(LeadMakerQuote {
                    maker_limit_px: m_ask,
                    anchor_avg_px: a_buy.avg_price,
                    anchor_worst_px: q_a_worst,
                    exec_spread_bps: sp_bps,
                    outer_calibrated_reversion_bps: calibrated_reversion_bps,
                    anchor_entry_vwap_impact_bps: a_entry_impact,
                    maker_exit_vwap_impact_bps: m_exit_impact,
                    anchor_exit_vwap_impact_bps: a_exit_impact,
                    maker_qty: qty,
                    anchor_qty: qty,
                    rounding_drag_bps: sized.lot_rounding_drag_bps,
                    dir_tag: "sell",
                })
            }
        }
    }

    fn build_lead_maker_basis_opp(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        roles: (ExchangeId, ExchangeId, Side),
        books: (&OrderBookSnapshot, &OrderBookSnapshot),
        basis_stats: (Decimal, Decimal, Decimal),
    ) -> Option<ArbitrageOpportunity> {
        let (maker_ex, anchor_ex, maker_side) = roles;
        let (mean_mid_bps, mid_divergence_bps, z_score) = basis_stats;
        let quote = Self::quote_lead_maker_basis_legs(ctx, symbol, roles, books, mean_mid_bps)?;
        if quote.maker_qty <= Decimal::ZERO {
            return None;
        }
        let exec_reversion_bps = quote.exec_spread_bps - mean_mid_bps;
        let true_reversion_bps = mid_divergence_bps
            .min(exec_reversion_bps)
            .min(quote.outer_calibrated_reversion_bps);
        if true_reversion_bps <= Decimal::ZERO
            || true_reversion_bps > MAX_RATIONAL_SPATIAL_SPREAD_BPS
        {
            return None;
        }

        let maker_entry_bps = ctx
            .exchanges
            .fee_bps_for(maker_ex, symbol, InstrumentType::Perp, true);
        let maker_exit_bps = ctx
            .exchanges
            .fee_bps_for(maker_ex, symbol, InstrumentType::Perp, false);
        let anchor_taker_bps = ctx
            .exchanges
            .fee_bps_for(anchor_ex, symbol, InstrumentType::Perp, false);
        let fx_bps = SpatialScanContext::cross_stable_fx_cushion_bps(maker_ex, anchor_ex, symbol);
        let exit_spread_drag_bps = estimate_exit_half_spread_drag_bps(books.0, books.1);
        let round_trip_cost = RoundTripCost {
            entry_fee_bps: maker_entry_bps + anchor_taker_bps,
            exit_fee_bps: maker_exit_bps + anchor_taker_bps,
            entry_vwap_impact_bps: quote.anchor_entry_vwap_impact_bps,
            exit_vwap_impact_bps: quote.maker_exit_vwap_impact_bps
                + quote.anchor_exit_vwap_impact_bps
                + ctx.cfg.slippage_buffer_bps.max(Decimal::ZERO),
            spread_crossing_bps: exit_spread_drag_bps,
            funding_or_carry_drag_bps: Decimal::ZERO,
            fx_cushion_bps: fx_bps,
            tick_lot_drag_bps: quote.rounding_drag_bps,
            adverse_selection_bps: MAKER_ADVERSE_SELECTION_BPS + LEAD_MAKER_CANCEL_BUFFER_BPS,
        };
        let lifecycle_fees_bps = round_trip_cost.total_bps();
        // 禁止在主盘当前可成交对冲价劣于从盘挂单价减去安全边际时盲挂单边等毒流狙击
        let direct_hedge_safety_margin_bps = round_trip_cost.entry_fee_bps
            + round_trip_cost.entry_vwap_impact_bps
            + round_trip_cost.adverse_selection_bps;
        if quote.exec_spread_bps < direct_hedge_safety_margin_bps {
            return None;
        }
        let capturable_gross_bps = true_reversion_bps * LEAD_MAKER_REVERSION_CAPTURE_RATIO;
        let net_bps = capturable_gross_bps - lifecycle_fees_bps;
        let min_req_bps =
            (ctx.cfg.min_net_spread_bps * DERIVATIVE_ROUND_TRIP_MIN_EDGE_RATIO).max(dec!(1.8));
        if net_bps < min_req_bps {
            return None;
        }

        let maker_fx = ctx.quote_fx(maker_ex, symbol, InstrumentType::Perp)?;
        let notional_usd = (quote.maker_qty * quote.maker_limit_px * maker_fx).round_dp(2);
        Some(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::LeadLagMakerBasisMr,
            route_key: format!(
                "lead_basis_mr:{}:{}:{}:{}",
                symbol,
                maker_ex.as_str(),
                anchor_ex.as_str(),
                quote.dir_tag
            ),
            summary: format!(
                "{} Lead-Basis Maker {:?} {} @ {} -> Hedge {} @ {} (MidZ={:.2}, MidRev {:.1}bps => +{:.2} bps full-cycle net)",
                symbol,
                maker_side,
                maker_ex,
                quote.maker_limit_px.normalize(),
                anchor_ex,
                quote.anchor_avg_px.normalize(),
                z_score,
                true_reversion_bps,
                net_bps
            ),
            raw_spread_bps: capturable_gross_bps.round_dp(2),
            estimated_cost_bps: lifecycle_fees_bps.round_dp(2),
            factor_score_bps: net_bps.round_dp(2),
            edge_estimate: None,
            notional_usd,
            annualized_yield_pct: None,
            legs: vec![
                build_planned_leg(
                    0,
                    maker_ex,
                    symbol,
                    InstrumentType::Perp,
                    maker_side,
                    quote.maker_limit_px,
                    quote.maker_qty,
                ),
                build_planned_leg(
                    1,
                    anchor_ex,
                    symbol,
                    InstrumentType::Perp,
                    maker_side.opposite(),
                    quote.anchor_worst_px,
                    quote.anchor_qty,
                ),
            ],
            detected_at_ms: ctx.now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: ExitPlan::derive_for_opportunity(
                AlgorithmId::LeadLagMakerBasisMr,
                net_bps,
                Some(quote.exec_spread_bps),
                lifecycle_fees_bps,
            ),
            cost_breakdown: Some(round_trip_cost),
            cost_estimate: None,
        })
    }

    /// 使用当前检测器实例绑定的配置与自有滚动基差窗口执行单次空间策略扫描。
    pub fn evaluate(
        &self,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let fallback = SystemConfig::default().strategies.spatial;
        let cfg = self.override_cfg.as_ref().unwrap_or(&fallback);
        self.evaluate_config_with_specs(cfg, store, exchanges, None, None, now_ms)
    }
}

fn compute_spot_rebalance_skew_score(
    portfolio: &AccountPortfolio,
    buy_ex: ExchangeId,
    sell_ex: ExchangeId,
    base_asset: &str,
    quote_asset: &str,
) -> Option<Decimal> {
    let buy_quote = portfolio.spot_balance(buy_ex, quote_asset);
    let sell_quote = portfolio.spot_balance(sell_ex, quote_asset);
    let quote_sum = buy_quote + sell_quote;
    let buy_base = portfolio.spot_balance(buy_ex, base_asset);
    let sell_base = portfolio.spot_balance(sell_ex, base_asset);
    let base_sum = buy_base + sell_base;
    if quote_sum <= Decimal::ZERO || base_sum <= Decimal::ZERO {
        return None;
    }
    let quote_adv = (buy_quote - sell_quote) / quote_sum;
    let base_adv = (sell_base - buy_base) / base_sum;
    if quote_adv <= Decimal::ZERO || base_adv <= Decimal::ZERO {
        return None;
    }
    Some(((quote_adv + base_adv) / dec!(2)).round_dp(4))
}

impl ArbitrageStrategy for SpatialArbitrageStrategy {
    fn kind(&self) -> StrategyKind {
        StrategyKind::Spatial
    }

    fn evaluate_dynamic(
        &self,
        store: &MarketStore,
        sys_cfg: &SystemConfig,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cfg = self
            .override_cfg
            .as_ref()
            .unwrap_or(&sys_cfg.strategies.spatial);
        self.evaluate_config_with_specs(cfg, store, &sys_cfg.exchanges, portfolio, None, now_ms)
    }
}
