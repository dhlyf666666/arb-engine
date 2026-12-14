//! 多交易所微观结构、收益率波动率、跨稳定币归一化基差与链上 OI 特征提取引擎。
//! 1. `RollingFeatureTracker` 自维护全量活跃追踪币池与 `BTC/USDT` 领航基准，彻底杜绝增量 `dirty_symbols` 饿死 5s 采样；
//! 2. `ret_15m_bps` 强制要求完整 `15m` 预热（`>= 180` 根 5s 切片或时间跨度 `>= 870_000ms`），预热期严格返回 `0.0`；
//! 3. 原生支持 `/USDT` 与 `/USDC` 交易对，并在汇率脱锚/缺失时严格 Fail-Closed。

pub mod feature_store;
pub mod ml_trainer;
pub mod parquet_writer;
pub mod strategy;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::config::ExchangesConfig;
use crate::market::store::MarketStore;
use crate::plugin::is_usd_stable_symbol;
use crate::quant::ml_trainer::MlAutoTrainStatusSnapshot;
use crate::quant::parquet_writer::ParquetFileEntry;
use crate::types::{ExchangeId, InstrumentType, OrderBookSnapshot};

pub const FEATURE_SAMPLE_INTERVAL_MS: i64 = 5_000;
pub const LABEL_HORIZON_30S_MS: i64 = 30_000;
pub const LABEL_HORIZON_1M_MS: i64 = 60_000;
pub const LABEL_HORIZON_5M_MS: i64 = 300_000;
pub const LABEL_HORIZON_15M_MS: i64 = 900_000;

/// 完整 15m 收益率所需的最小 5s K 线根数（`180 * 5s = 900s`）。
pub const MIN_FULL_15M_BARS: usize = 180;
/// 完整 15m 收益率所需的最小真实时间跨度毫秒数（允许最多 30s 采样抖动：`870_000ms`）。
pub const MIN_FULL_15M_SPAN_MS: i64 = 870_000;
/// 完整 5m 收益率所需的最小 5s K 线根数。
pub const MIN_FULL_5M_BARS: usize = 60;
/// 完整 5m 收益率所需的最小真实时间跨度毫秒数。
pub const MIN_FULL_5M_SPAN_MS: i64 = 285_000;
/// 完整 1m 收益率所需的最小 5s K 线根数。
pub const MIN_FULL_1M_BARS: usize = 12;
/// 完整 1m 收益率所需的最小真实时间跨度毫秒数。
pub const MIN_FULL_1M_SPAN_MS: i64 = 55_000;
/// 完整 15s 收益率所需的最小真实时间跨度毫秒数。
const MIN_FULL_15S_SPAN_MS: i64 = 12_000;

const MAX_SERIES_BARS: usize = 216;
const MAX_BOOK_STALENESS_MS: i64 = 25_000;
const MAX_ONCHAIN_TELEMETRY_STALENESS_MS: i64 = 90_000;
/// 区分逐笔高频事件 OFI 与多秒聚合截面 OFI 的采样时间阈值（毫秒）。
const TICK_EVENT_OFI_MAX_GAP_MS: i64 = 1_000;
const LIQUID_VENUE_PRIORITY: [ExchangeId; 6] = [
    ExchangeId::Binance,
    ExchangeId::Okx,
    ExchangeId::Bybit,
    ExchangeId::Hyperliquid,
    ExchangeId::Hotcoin,
    ExchangeId::Astralx,
];

/// 单套规则量化策略在到期持仓窗口后的真实盘口扣费模拟验真统计。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QuantPaperStrategyStat {
    pub algorithm_key: String,
    pub label_zh: String,
    pub label_en: String,
    pub horizon_secs: u64,
    pub signals_emitted: u64,
    pub open_tickets: usize,
    pub closed_trades: u64,
    pub winning_trades: u64,
    pub win_rate_pct: Decimal,
    pub avg_realized_net_bps: Decimal,
    pub cumulative_realized_pnl_usd: Decimal,
}

/// 嵌入式列式 Parquet 特征库与规则量化策略实盘验真汇总状态快照。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FeatureStoreStatusSnapshot {
    pub enabled: bool,
    pub storage_dir: String,
    pub sample_interval_secs: u64,
    pub label_horizon_secs: u64,
    pub feature_columns_count: usize,
    pub active_symbols_tracked: usize,
    pub pending_alignment_rows: usize,
    pub matured_rows_flushed_total: u64,
    pub parquet_files_count: usize,
    pub total_disk_bytes: u64,
    pub latest_file_name: Option<String>,
    pub last_flush_at_ms: Option<i64>,
    pub files: Vec<ParquetFileEntry>,
    pub quant_paper_stats: Vec<QuantPaperStrategyStat>,
    #[serde(default)]
    pub ml_auto_train: MlAutoTrainStatusSnapshot,
}

/// 单币种在 `t0` 时刻提取的标准化量化特征与可执行买卖盘口快照。
#[derive(Debug, Clone)]
pub struct SymbolFeatureSnapshot {
    pub timestamp_ms: i64,
    pub symbol: String,
    pub primary_exchange: ExchangeId,
    /// 主交易所原生计价单位折算为 `USDT/USD` 的实时汇率乘数。
    pub quote_to_usdt_fx: f64,
    pub best_bid: f64,
    pub best_ask: f64,
    pub mid_price_usd: f32,
    pub perp_taker_fee_bps: f32,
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
    pub hl_oi_change_1m_pct: f32,
    pub hl_oi_change_5m_pct: f32,
    pub hl_oracle_premium_bps: f32,
    pub hl_hourly_funding_bps: f32,
    pub hl_impact_spread_bps: f32,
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
    pub prev_high_15m: f64,
    pub prev_low_15m: f64,
    pub consensus_venues: usize,
    pub bars_count: usize,
}

#[derive(Clone, Copy)]
struct TimedBarPoint {
    ts_ms: i64,
    mid: f64,
}

#[derive(Clone, Copy)]
struct PrevLobMicroState {
    ts_ms: i64,
    seq: u64,
    bid1_px: f64,
    bid1_qty: f64,
    ask1_px: f64,
    ask1_qty: f64,
    bid5_qty: f64,
    ask5_qty: f64,
}

#[derive(Clone, Copy)]
struct OrderbookMicroFeatures {
    obi1: f32,
    obi5: f32,
    obi10: f32,
    pressure_bps: f32,
    vamp_pressure_bps: f32,
    slope_asymmetry: f32,
    depth5_log: f32,
    depth10_log: f32,
    ofi1_norm: f32,
    ofi5_norm: f32,
    quote_intensity_log: f32,
}

/// 维护全币池最近 18 分钟（216 个 5 秒高频切片）的价格、订单流、跨所基差与链上持仓量（OI）序列。
#[derive(Default)]
pub struct RollingFeatureTracker {
    tracked_order: Vec<String>,
    tracked_set: HashSet<String>,
    series: HashMap<String, VecDeque<TimedBarPoint>>,
    oi_series: HashMap<String, VecDeque<TimedBarPoint>>,
    basis_series: HashMap<String, VecDeque<TimedBarPoint>>,
    prev_lob: HashMap<String, PrevLobMicroState>,
}

impl RollingFeatureTracker {
    /// 注册并更新全量追踪币池（含 `BTC/USDT` / `BTC/USDC` 领航基准），即使上层仅传入增量 `dirty_symbols` 子集亦保证全币池 5s 同步采样。
    pub fn sample_universe(
        &mut self,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<SymbolFeatureSnapshot> {
        self.register_symbols(symbols);
        self.ensure_btc_lead_registered(store, exchanges);

        let universe = self.tracked_order.clone();
        let mut snaps = Vec::with_capacity(universe.len());
        for sym in &universe {
            if let Some(snap) = self.sample_single_symbol(sym, store, exchanges, now_ms) {
                snaps.push(snap);
            }
        }
        assign_cross_sectional_ranks(&mut snaps);
        snaps
    }

    fn register_symbols(&mut self, symbols: &[String]) {
        for sym in symbols {
            if !is_usd_stable_symbol(sym) {
                continue;
            }
            if self.tracked_set.insert(sym.clone()) {
                self.tracked_order.push(sym.clone());
            }
        }
    }

    fn ensure_btc_lead_registered(&mut self, store: &MarketStore, exchanges: &ExchangesConfig) {
        for btc_sym in ["BTC/USDT", "BTC/USDC"] {
            if self.tracked_set.contains(btc_sym) {
                continue;
            }
            let exists = LIQUID_VENUE_PRIORITY.iter().any(|&ex| {
                exchanges.get(ex).enabled
                    && store.get_book(ex, btc_sym, InstrumentType::Perp).is_some()
            });
            if exists && self.tracked_set.insert(btc_sym.to_string()) {
                self.tracked_order.push(btc_sym.to_string());
            }
        }
    }

    /// 返回当前已追踪的有效币对数量。
    pub fn tracked_symbols_count(&self) -> usize {
        self.series.len()
    }

    /// 判断指定币对的 15m 价格滚动序列是否已完成完整 15m 预热（`>= 180` 根 5s K 线或时间跨度 `>= 870_000ms`）。
    pub fn is_symbol_15m_warmed(&self, symbol: &str, now_ms: i64) -> bool {
        self.series
            .get(symbol)
            .is_some_and(|ring| is_ring_15m_warmed(ring, now_ms))
    }

    fn sample_single_symbol(
        &mut self,
        symbol: &str,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Option<SymbolFeatureSnapshot> {
        let (primary_ex, primary_fx, primary_book, venue_mids_usd) =
            select_primary_perp_and_peers(symbol, store, exchanges, now_ms)?;
        let bid = primary_book.best_bid()?.price.to_f64()?;
        let ask = primary_book.best_ask()?.price.to_f64()?;
        if bid <= 0.0 || ask <= 0.0 || ask < bid {
            return None;
        }
        let native_mid = 0.5 * (bid + ask);
        let mid_usd = native_mid * primary_fx;
        let spread_bps = (((ask - bid) / native_mid) * 10_000.0) as f32;
        let prev_state = self.prev_lob.get(symbol).copied();
        let (micro, next_lob_state) = compute_orderbook_micro_features(
            &primary_book,
            bid,
            ask,
            native_mid,
            primary_fx,
            now_ms,
            prev_state,
        );
        self.prev_lob.insert(symbol.to_string(), next_lob_state);

        let lead_lag_div_bps = compute_lead_lag_divergence_bps(&venue_mids_usd, mid_usd);
        let spot_perp_basis_bps =
            compute_spot_perp_basis_bps(primary_ex, symbol, mid_usd, store, now_ms);
        let (funding_bps, cross_funding_spread_bps, min_to_fund, min_since_fund) =
            compute_funding_features(primary_ex, symbol, store, exchanges, now_ms);
        let (hl_bn_basis_bps, hl_bn_zscore) =
            self.sample_hl_vs_binance_basis(symbol, store, exchanges, now_ms);

        let ring = self.series.entry(symbol.to_string()).or_default();
        let (prev_high_15m, prev_low_15m) = compute_prior_extremes(ring, mid_usd);
        let should_append = ring.back().is_none_or(|last| {
            now_ms.saturating_sub(last.ts_ms) >= FEATURE_SAMPLE_INTERVAL_MS - 500
        });
        if should_append {
            if ring.len() >= MAX_SERIES_BARS {
                ring.pop_front();
            }
            ring.push_back(TimedBarPoint {
                ts_ms: now_ms,
                mid: mid_usd,
            });
        }
        let (ret_15s, ret_1m, ret_5m, ret_15m, vol_5m, z_5m) =
            compute_rolling_return_stats(ring, mid_usd, now_ms);
        let bars_count = ring.len();
        let (hl_oi_1m, hl_oi_5m, hl_prem_bps, hl_hourly_bps, hl_impact_bps) =
            self.sample_hyperliquid_onchain_features(symbol, store, now_ms);
        let perp_fee_bps = exchanges
            .get(primary_ex)
            .perp_taker_fee_bps
            .to_f32()
            .unwrap_or(5.0);

        Some(SymbolFeatureSnapshot {
            timestamp_ms: now_ms,
            symbol: symbol.to_string(),
            primary_exchange: primary_ex,
            quote_to_usdt_fx: primary_fx,
            best_bid: bid,
            best_ask: ask,
            mid_price_usd: mid_usd as f32,
            perp_taker_fee_bps: perp_fee_bps,
            spread_bps,
            obi_top1: micro.obi1,
            obi_top5: micro.obi5,
            obi_top10: micro.obi10,
            book_pressure_bps: micro.pressure_bps,
            depth_top5_usd_log: micro.depth5_log,
            ret_15s_bps: ret_15s,
            ret_1m_bps: ret_1m,
            ret_5m_bps: ret_5m,
            ret_15m_bps: ret_15m,
            realized_vol_5m_bps: vol_5m,
            zscore_5m: z_5m,
            xs_momentum_rank: 0.5,
            lead_lag_div_bps,
            spot_perp_basis_bps,
            funding_rate_bps: funding_bps,
            cross_funding_spread_bps,
            hl_oi_change_1m_pct: hl_oi_1m,
            hl_oi_change_5m_pct: hl_oi_5m,
            hl_oracle_premium_bps: hl_prem_bps,
            hl_hourly_funding_bps: hl_hourly_bps,
            hl_impact_spread_bps: hl_impact_bps,
            ofi_top1_norm: micro.ofi1_norm,
            ofi_top5_norm: micro.ofi5_norm,
            vamp_pressure_bps: micro.vamp_pressure_bps,
            book_slope_asymmetry: micro.slope_asymmetry,
            depth_top10_usd_log: micro.depth10_log,
            quote_intensity_log: micro.quote_intensity_log,
            hl_vs_binance_basis_bps: hl_bn_basis_bps,
            hl_vs_binance_zscore: hl_bn_zscore,
            btc_lead_ret_1m_bps: 0.0,
            minutes_to_next_funding: min_to_fund,
            minutes_since_last_funding: min_since_fund,
            prev_high_15m,
            prev_low_15m,
            consensus_venues: venue_mids_usd.len(),
            bars_count,
        })
    }

    fn sample_hl_vs_binance_basis(
        &mut self,
        symbol: &str,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> (f32, f32) {
        if !exchanges.get(ExchangeId::Binance).enabled
            || !exchanges.get(ExchangeId::Hyperliquid).enabled
        {
            return (0.0, 0.0);
        }
        let (Some(bn_book), Some(hl_book)) = (
            store.get_book(ExchangeId::Binance, symbol, InstrumentType::Perp),
            store.get_book(ExchangeId::Hyperliquid, symbol, InstrumentType::Perp),
        ) else {
            return (0.0, 0.0);
        };
        if now_ms.saturating_sub(bn_book.timestamp_ms) > MAX_BOOK_STALENESS_MS
            || now_ms.saturating_sub(hl_book.timestamp_ms) > MAX_BOOK_STALENESS_MS
        {
            return (0.0, 0.0);
        }
        let (Some(bn_fx), Some(hl_fx)) = (
            store
                .try_venue_quote_to_usdt_rate_at(ExchangeId::Binance, symbol, now_ms)
                .and_then(|d| d.to_f64())
                .filter(|v| v.is_finite() && *v > 0.0),
            store
                .try_venue_quote_to_usdt_rate_at(ExchangeId::Hyperliquid, symbol, now_ms)
                .and_then(|d| d.to_f64())
                .filter(|v| v.is_finite() && *v > 0.0),
        ) else {
            return (0.0, 0.0);
        };
        let bn_mid = bn_book.mid_price().and_then(|d| d.to_f64()).unwrap_or(0.0) * bn_fx;
        let hl_mid = hl_book.mid_price().and_then(|d| d.to_f64()).unwrap_or(0.0) * hl_fx;
        if bn_mid <= 0.0 || hl_mid <= 0.0 {
            return (0.0, 0.0);
        }
        let basis_bps = (((hl_mid - bn_mid) / bn_mid) * 10_000.0).clamp(-300.0, 300.0);
        let ring = self.basis_series.entry(symbol.to_string()).or_default();
        let should_append = ring.back().is_none_or(|last| {
            now_ms.saturating_sub(last.ts_ms) >= FEATURE_SAMPLE_INTERVAL_MS - 500
        });
        if should_append {
            if ring.len() >= 96 {
                ring.pop_front();
            }
            ring.push_back(TimedBarPoint {
                ts_ms: now_ms,
                mid: basis_bps,
            });
        }
        if ring.len() < 8 {
            return (basis_bps as f32, 0.0);
        }
        let n = ring.len() as f64;
        let mean: f64 = ring.iter().map(|p| p.mid).sum::<f64>() / n;
        let var: f64 = ring
            .iter()
            .map(|p| (p.mid - mean) * (p.mid - mean))
            .sum::<f64>()
            / ((n - 1.0).max(1.0));
        let std = var.sqrt().max(1.5);
        let z = ((basis_bps - mean) / std).clamp(-8.0, 8.0);
        (basis_bps as f32, z as f32)
    }

    fn sample_hyperliquid_onchain_features(
        &mut self,
        symbol: &str,
        store: &MarketStore,
        now_ms: i64,
    ) -> (f32, f32, f32, f32, f32) {
        let Some(tel) = store.get_onchain_telemetry(ExchangeId::Hyperliquid, symbol) else {
            return (0.0, 0.0, 0.0, 0.0, 0.0);
        };
        if now_ms.saturating_sub(tel.timestamp_ms) > MAX_ONCHAIN_TELEMETRY_STALENESS_MS {
            return (0.0, 0.0, 0.0, 0.0, 0.0);
        }
        let cur_oi = tel.open_interest_base.to_f64().unwrap_or(0.0);
        let prem_bps = tel.oracle_premium_bps.to_f32().unwrap_or(0.0);
        let hourly_bps = tel.hourly_funding_bps.to_f32().unwrap_or(0.0);
        let mark_px = tel.mark_price.to_f64().unwrap_or(0.0);
        let imp_bid = tel.impact_bid_price.to_f64().unwrap_or(0.0);
        let imp_ask = tel.impact_ask_price.to_f64().unwrap_or(0.0);
        let impact_bps = if mark_px > 0.0 && imp_ask >= imp_bid && imp_bid > 0.0 {
            (((imp_ask - imp_bid) / mark_px) * 10_000.0).clamp(0.0, 300.0) as f32
        } else {
            0.0
        };
        if cur_oi <= 0.0 {
            return (0.0, 0.0, prem_bps, hourly_bps, impact_bps);
        }
        let oi_ring = self.oi_series.entry(symbol.to_string()).or_default();
        let should_append = oi_ring.back().is_none_or(|last| {
            now_ms.saturating_sub(last.ts_ms) >= FEATURE_SAMPLE_INTERVAL_MS - 500
        });
        if should_append {
            if oi_ring.len() >= MAX_SERIES_BARS {
                oi_ring.pop_front();
            }
            oi_ring.push_back(TimedBarPoint {
                ts_ms: now_ms,
                mid: cur_oi,
            });
        }
        let oi_1m = compute_pct_change_strict(
            oi_ring,
            cur_oi,
            now_ms,
            LABEL_HORIZON_1M_MS,
            MIN_FULL_1M_BARS,
            MIN_FULL_1M_SPAN_MS,
        );
        let oi_5m = compute_pct_change_strict(
            oi_ring,
            cur_oi,
            now_ms,
            LABEL_HORIZON_5M_MS,
            MIN_FULL_5M_BARS,
            MIN_FULL_5M_SPAN_MS,
        );
        (oi_1m, oi_5m, prem_bps, hourly_bps, impact_bps)
    }
}

fn is_ring_15m_warmed(ring: &VecDeque<TimedBarPoint>, now_ms: i64) -> bool {
    let span_ms = ring
        .front()
        .map_or(0, |first| now_ms.saturating_sub(first.ts_ms));
    ring.len() >= MIN_FULL_15M_BARS || span_ms >= MIN_FULL_15M_SPAN_MS
}

fn compute_pct_change_strict(
    ring: &VecDeque<TimedBarPoint>,
    cur_val: f64,
    now_ms: i64,
    horizon_ms: i64,
    min_bars: usize,
    min_span_ms: i64,
) -> f32 {
    let span_ms = ring
        .front()
        .map_or(0, |first| now_ms.saturating_sub(first.ts_ms));
    if ring.len() < min_bars && span_ms < min_span_ms {
        return 0.0;
    }
    let target_ts = now_ms - horizon_ms;
    let anchor = ring
        .iter()
        .rev()
        .find(|p| p.ts_ms <= target_ts + FEATURE_SAMPLE_INTERVAL_MS)
        .or_else(|| ring.front());
    match anchor {
        Some(p) if p.mid > 0.0 => (((cur_val - p.mid) / p.mid) * 100.0).clamp(-50.0, 50.0) as f32,
        _ => 0.0,
    }
}

type PrimaryPerpWithPeers = (
    ExchangeId,
    f64,
    Arc<OrderBookSnapshot>,
    Vec<(ExchangeId, f64)>,
);

/// 选择流动性最深的主参考永续盘口，并按严格故障闭合 `try_venue_quote_to_usdt_rate_at` 折算至 `USDT/USD` 量纲。
fn select_primary_perp_and_peers(
    symbol: &str,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    now_ms: i64,
) -> Option<PrimaryPerpWithPeers> {
    let mut primary: Option<(ExchangeId, f64, Arc<OrderBookSnapshot>)> = None;
    let mut peers = Vec::with_capacity(6);
    for ex in LIQUID_VENUE_PRIORITY {
        if !exchanges.get(ex).enabled {
            continue;
        }
        let Some(book) = store.get_book(ex, symbol, InstrumentType::Perp) else {
            continue;
        };
        if now_ms.saturating_sub(book.timestamp_ms) > MAX_BOOK_STALENESS_MS {
            continue;
        }
        let Some(fx) = store
            .try_venue_quote_to_usdt_rate_at(ex, symbol, now_ms)
            .and_then(|d| d.to_f64())
            .filter(|v| v.is_finite() && *v > 0.0)
        else {
            continue;
        };
        if let Some(mid_native) = book.mid_price().and_then(|d| d.to_f64()) {
            if mid_native > 0.0 {
                peers.push((ex, mid_native * fx));
                if primary.is_none() {
                    primary = Some((ex, fx, book));
                }
            }
        }
    }
    let (p_ex, p_fx, p_book) = primary?;
    Some((p_ex, p_fx, p_book, peers))
}

#[allow(clippy::too_many_arguments)]
fn compute_orderbook_micro_features(
    book: &OrderBookSnapshot,
    bid1: f64,
    ask1: f64,
    mid: f64,
    quote_fx: f64,
    now_ms: i64,
    prev: Option<PrevLobMicroState>,
) -> (OrderbookMicroFeatures, PrevLobMicroState) {
    let sum_qty_and_vwap = |levels: &[crate::types::PriceLevel], n: usize| -> (f64, f64) {
        let mut q_sum = 0.0;
        let mut pq_sum = 0.0;
        for l in levels.iter().take(n) {
            if let (Some(p), Some(q)) = (l.price.to_f64(), l.quantity.to_f64()) {
                q_sum += q;
                pq_sum += p * q;
            }
        }
        let vwap = if q_sum > 1e-12 { pq_sum / q_sum } else { mid };
        (q_sum, vwap)
    };
    let (b1, _) = sum_qty_and_vwap(&book.bids, 1);
    let (a1, _) = sum_qty_and_vwap(&book.asks, 1);
    let (b5, vwap_b5) = sum_qty_and_vwap(&book.bids, 5);
    let (a5, vwap_a5) = sum_qty_and_vwap(&book.asks, 5);
    let (b10, _) = sum_qty_and_vwap(&book.bids, 10);
    let (a10, _) = sum_qty_and_vwap(&book.asks, 10);

    let ratio = |b: f64, a: f64| -> f32 {
        let tot = b + a;
        if tot <= 1e-12 {
            0.0
        } else {
            ((b - a) / tot).clamp(-1.0, 1.0) as f32
        }
    };
    let microprice = if (b1 + a1) > 1e-12 {
        (bid1 * a1 + ask1 * b1) / (b1 + a1)
    } else {
        mid
    };
    let vamp5 = if (b5 + a5) > 1e-12 {
        (vwap_b5 * a5 + vwap_a5 * b5) / (b5 + a5)
    } else {
        mid
    };
    let pressure_bps = (((microprice - mid) / mid) * 10_000.0) as f32;
    let vamp_pressure_bps = (((vamp5 - mid) / mid) * 10_000.0).clamp(-150.0, 150.0) as f32;
    let slope_raw = (b10 / b1.max(1e-9)).ln() - (a10 / a1.max(1e-9)).ln();
    let slope_asymmetry = slope_raw.tanh() as f32;

    let (ofi1_norm, ofi5_norm, quote_intensity_log) =
        compute_adaptive_ofi_and_intensity(bid1, ask1, b1, a1, b5, a5, book.sequence, now_ms, prev);

    let mid_usd = mid * quote_fx;
    let next_state = PrevLobMicroState {
        ts_ms: now_ms,
        seq: book.sequence,
        bid1_px: bid1,
        bid1_qty: b1,
        ask1_px: ask1,
        ask1_qty: a1,
        bid5_qty: b5,
        ask5_qty: a5,
    };
    let out = OrderbookMicroFeatures {
        obi1: ratio(b1, a1),
        obi5: ratio(b5, a5),
        obi10: ratio(b10, a10),
        pressure_bps,
        vamp_pressure_bps,
        slope_asymmetry,
        depth5_log: (1.0 + ((b5 + a5) * mid_usd).max(0.0)).ln() as f32,
        depth10_log: (1.0 + ((b10 + a10) * mid_usd).max(0.0)).ln() as f32,
        ofi1_norm,
        ofi5_norm,
        quote_intensity_log,
    };
    (out, next_state)
}

#[allow(clippy::too_many_arguments)]
fn compute_adaptive_ofi_and_intensity(
    bid1: f64,
    ask1: f64,
    b1: f64,
    a1: f64,
    b5: f64,
    a5: f64,
    seq: u64,
    now_ms: i64,
    prev_opt: Option<PrevLobMicroState>,
) -> (f32, f32, f32) {
    let Some(p) = prev_opt else {
        return (0.0, 0.0, 0.0);
    };
    let dt_ms = now_ms.saturating_sub(p.ts_ms);
    let d_seq = seq.saturating_sub(p.seq);
    let denom1 = (b1 + a1 + p.bid1_qty + p.ask1_qty).max(1e-9);
    let denom5 = (b5 + a5 + p.bid5_qty + p.ask5_qty).max(1e-9);

    let (ofi1, ofi5) = if dt_ms <= TICK_EVENT_OFI_MAX_GAP_MS && d_seq <= 2 {
        let e_bid1 = if bid1 > p.bid1_px {
            b1
        } else if (bid1 - p.bid1_px).abs() <= 1e-12 {
            b1 - p.bid1_qty
        } else {
            -p.bid1_qty
        };
        let e_ask1 = if ask1 < p.ask1_px {
            a1
        } else if (ask1 - p.ask1_px).abs() <= 1e-12 {
            a1 - p.ask1_qty
        } else {
            -p.ask1_qty
        };
        let e_bid5 = if bid1 > p.bid1_px {
            b5
        } else if bid1 < p.bid1_px {
            (b5 - p.bid5_qty).min(0.0) - p.bid1_qty
        } else {
            b5 - p.bid5_qty
        };
        let e_ask5 = if ask1 < p.ask1_px {
            a5
        } else if ask1 > p.ask1_px {
            (a5 - p.ask5_qty).min(0.0) - p.ask1_qty
        } else {
            a5 - p.ask5_qty
        };
        (
            ((e_bid1 - e_ask1) / denom1).clamp(-1.0, 1.0) as f32,
            ((e_bid5 - e_ask5) / denom5).clamp(-1.0, 1.0) as f32,
        )
    } else {
        let prev_mid = (0.5 * (p.bid1_px + p.ask1_px)).max(1e-9);
        let cur_mid = 0.5 * (bid1 + ask1);
        let prev_spread = (p.ask1_px - p.bid1_px).max(prev_mid * 1e-4);
        let price_ticks_moved = ((cur_mid - prev_mid) / prev_spread).clamp(-3.0, 3.0);
        let net_imb_delta1 = (b1 - a1) - (p.bid1_qty - p.ask1_qty);
        let net_imb_delta5 = (b5 - a5) - (p.bid5_qty - p.ask5_qty);
        let avg_depth1 = 0.25 * denom1;
        let avg_depth5 = 0.25 * denom5;
        let bar_ofi1 = ((net_imb_delta1 + price_ticks_moved * avg_depth1) / denom1).clamp(-1.0, 1.0);
        let bar_ofi5 = ((net_imb_delta5 + price_ticks_moved * avg_depth5) / denom5).clamp(-1.0, 1.0);
        (bar_ofi1 as f32, bar_ofi5 as f32)
    };

    let dt_secs = (dt_ms.max(50) as f64) / 1000.0;
    let intensity = (1.0 + ((d_seq as f64) / dt_secs).max(0.0)).ln() as f32;
    (ofi1, ofi5, intensity)
}

fn compute_lead_lag_divergence_bps(peers: &[(ExchangeId, f64)], leader_mid: f64) -> f32 {
    if peers.len() < 2 || leader_mid <= 0.0 {
        return 0.0;
    }
    let follower_sum: f64 = peers.iter().skip(1).map(|(_, m)| *m).sum();
    let follower_avg = follower_sum / ((peers.len() - 1) as f64);
    if follower_avg <= 0.0 {
        return 0.0;
    }
    (((leader_mid - follower_avg) / follower_avg) * 10_000.0).clamp(-300.0, 300.0) as f32
}

fn compute_spot_perp_basis_bps(
    ex: ExchangeId,
    symbol: &str,
    perp_mid_usd: f64,
    store: &MarketStore,
    now_ms: i64,
) -> f32 {
    let Some(spot_book) = store.get_book(ex, symbol, InstrumentType::Spot) else {
        return 0.0;
    };
    if now_ms.saturating_sub(spot_book.timestamp_ms) > MAX_BOOK_STALENESS_MS {
        return 0.0;
    }
    let Some(spot_mid_native) = spot_book.mid_price().and_then(|d| d.to_f64()) else {
        return 0.0;
    };
    let Some(fx) = store
        .try_venue_quote_to_usdt_rate_at(ex, symbol, now_ms)
        .and_then(|d| d.to_f64())
        .filter(|v| v.is_finite() && *v > 0.0)
    else {
        return 0.0;
    };
    let spot_mid_usd = spot_mid_native * fx;
    if spot_mid_usd <= 0.0 {
        return 0.0;
    }
    (((perp_mid_usd - spot_mid_usd) / spot_mid_usd) * 10_000.0).clamp(-300.0, 300.0) as f32
}

fn compute_funding_features(
    primary_ex: ExchangeId,
    symbol: &str,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    now_ms: i64,
) -> (f32, f32, f32, f32) {
    let primary_tick = store.get_funding(primary_ex, symbol);
    let primary_hrs = store.funding_interval_hours(primary_ex, symbol).max(1);
    let primary_bps = primary_tick
        .as_ref()
        .and_then(|f| {
            let scale = Decimal::from(8) / Decimal::from(primary_hrs);
            (f.funding_rate_bps() * scale).to_f32()
        })
        .unwrap_or(0.0);

    let cycle_ms = i64::from(primary_hrs) * 3_600_000;
    let rem_ms = primary_tick
        .as_ref()
        .filter(|t| t.next_funding_time_ms > now_ms)
        .map(|t| (t.next_funding_time_ms - now_ms).min(cycle_ms))
        .unwrap_or_else(|| cycle_ms - now_ms.rem_euclid(cycle_ms));
    let min_to_next = ((rem_ms.max(0) as f64) / 60_000.0).clamp(0.0, 480.0) as f32;
    let min_since_last = (((cycle_ms - rem_ms).max(0) as f64) / 60_000.0).clamp(0.0, 480.0) as f32;

    let mut min_f = f32::MAX;
    let mut max_f = f32::MIN;
    let mut cnt = 0usize;
    for ex in LIQUID_VENUE_PRIORITY {
        if !exchanges.get(ex).enabled {
            continue;
        }
        let hrs = store.funding_interval_hours(ex, symbol).max(1);
        let scale = Decimal::from(8) / Decimal::from(hrs);
        if let Some(bps) = store
            .get_funding(ex, symbol)
            .and_then(|f| (f.funding_rate_bps() * scale).to_f32())
        {
            min_f = min_f.min(bps);
            max_f = max_f.max(bps);
            cnt += 1;
        }
    }
    let spread = if cnt >= 2 { max_f - min_f } else { 0.0 };
    (primary_bps, spread, min_to_next, min_since_last)
}

fn compute_prior_extremes(ring: &VecDeque<TimedBarPoint>, fallback_mid: f64) -> (f64, f64) {
    if ring.is_empty() {
        return (fallback_mid, fallback_mid);
    }
    let mut hi = f64::MIN;
    let mut lo = f64::MAX;
    for pt in ring.iter() {
        hi = hi.max(pt.mid);
        lo = lo.min(pt.mid);
    }
    (hi, lo)
}

/// 严格预热门禁多周期收益率计算：
/// - `ret_15m_bps` 必须满足 `ring.len() >= 180` 或时间跨度 `>= 870_000ms`，未完成完整 15m 预热时严格返回 `0.0`（彻底根除把 20s 涨跌幅伪装成 15m 涨跌幅的前视/尺度失真）。
fn compute_rolling_return_stats(
    ring: &VecDeque<TimedBarPoint>,
    cur_mid: f64,
    now_ms: i64,
) -> (f32, f32, f32, f32, f32, f32) {
    let span_ms = ring
        .front()
        .map_or(0, |first| now_ms.saturating_sub(first.ts_ms));

    let lookup_warmed_ret = |horizon_ms: i64, min_bars: usize, min_span_ms: i64| -> f32 {
        if ring.len() < min_bars && span_ms < min_span_ms {
            return 0.0;
        }
        let target_ts = now_ms - horizon_ms;
        let anchor = ring
            .iter()
            .rev()
            .find(|p| p.ts_ms <= target_ts + FEATURE_SAMPLE_INTERVAL_MS)
            .or_else(|| ring.front());
        match anchor {
            Some(p) if p.mid > 0.0 => (((cur_mid - p.mid) / p.mid) * 10_000.0) as f32,
            _ => 0.0,
        }
    };

    let r15s = lookup_warmed_ret(15_000, 3, MIN_FULL_15S_SPAN_MS);
    let r1m = lookup_warmed_ret(LABEL_HORIZON_1M_MS, MIN_FULL_1M_BARS, MIN_FULL_1M_SPAN_MS);
    let r5m = lookup_warmed_ret(LABEL_HORIZON_5M_MS, MIN_FULL_5M_BARS, MIN_FULL_5M_SPAN_MS);
    let r15m = lookup_warmed_ret(LABEL_HORIZON_15M_MS, MIN_FULL_15M_BARS, MIN_FULL_15M_SPAN_MS);

    let mut recent_pts: Vec<TimedBarPoint> = ring
        .iter()
        .rev()
        .take_while(|p| now_ms.saturating_sub(p.ts_ms) <= LABEL_HORIZON_5M_MS + 16_000)
        .take(65)
        .copied()
        .collect();
    recent_pts.reverse();
    if recent_pts.len() < 4 {
        return (r15s, r1m, r5m, r15m, 5.0, 0.0);
    }

    let prior_slice = &recent_pts[..recent_pts.len() - 1];
    let mut step_returns_bps = Vec::with_capacity(prior_slice.len().saturating_sub(1));
    let mut total_dt_ms = 0i64;
    for win in prior_slice.windows(2) {
        let p0 = win[0].mid;
        let p1 = win[1].mid;
        if p0 > 1e-12 && p1 > 1e-12 {
            step_returns_bps.push(((p1 - p0) / p0) * 10_000.0);
            total_dt_ms += (win[1].ts_ms - win[0].ts_ms).max(100);
        }
    }
    let (step_vol_bps, realized_vol_5m_bps) = if step_returns_bps.len() >= 2 {
        let m = step_returns_bps.len() as f64;
        let mean_r = step_returns_bps.iter().sum::<f64>() / m;
        let var_r = step_returns_bps
            .iter()
            .map(|r| (r - mean_r) * (r - mean_r))
            .sum::<f64>()
            / (m - 1.0);
        let sigma_step = var_r.sqrt();
        let avg_dt_ms = ((total_dt_ms as f64) / m).max(500.0);
        let horizon_steps = ((LABEL_HORIZON_5M_MS as f64) / avg_dt_ms).clamp(1.0, 60.0);
        (sigma_step, (sigma_step * horizon_steps.sqrt()).max(2.5))
    } else {
        (2.5, 5.0)
    };

    let mean_p: f64 =
        prior_slice.iter().map(|p| p.mid).sum::<f64>() / (prior_slice.len().max(1) as f64);
    let var_dev: f64 = if prior_slice.len() >= 2 {
        prior_slice
            .iter()
            .map(|p| {
                let d = ((p.mid - mean_p) / mean_p.max(1e-12)) * 10_000.0;
                d * d
            })
            .sum::<f64>()
            / ((prior_slice.len() - 1) as f64)
    } else {
        0.0
    };
    let z_denom = var_dev.sqrt().max(step_vol_bps).max(2.5);
    let cur_dev_bps = ((cur_mid - mean_p) / mean_p.max(1e-12)) * 10_000.0;
    let zscore = (cur_dev_bps / z_denom).clamp(-8.0, 8.0) as f32;
    (
        r15s,
        r1m,
        r5m,
        r15m,
        realized_vol_5m_bps as f32,
        zscore,
    )
}

fn assign_cross_sectional_ranks(snaps: &mut [SymbolFeatureSnapshot]) {
    let btc_1m = snaps
        .iter()
        .find(|s| s.symbol == "BTC/USDT")
        .or_else(|| snaps.iter().find(|s| s.symbol == "BTC/USDC"))
        .map_or(0.0, |s| s.ret_1m_bps);
    for s in snaps.iter_mut() {
        s.btc_lead_ret_1m_bps = btc_1m;
    }
    let n = snaps.len();
    if n <= 1 {
        return;
    }
    let mut scored: Vec<(usize, f32)> = snaps
        .iter()
        .enumerate()
        .map(|(i, s)| (i, s.ret_15m_bps / s.realized_vol_5m_bps.max(4.0)))
        .collect();
    scored.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
    let denom = (n - 1) as f32;
    for (rank, (orig_idx, _)) in scored.into_iter().enumerate() {
        snaps[orig_idx].xs_momentum_rank = (rank as f32) / denom;
    }
}
