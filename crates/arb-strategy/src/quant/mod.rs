//! 多交易所微观结构、收益率波动率、跨稳定币归一化基差与链上 OI 特征提取引擎。
//! 1. `RollingFeatureTracker` 自维护全量活跃追踪币池与 `BTC/USDT` 领航基准，彻底杜绝增量 `dirty_symbols` 饿死 5s 采样；
//! 2. `ret_15m_bps` 强制要求完整 `15m` 预热（`>= 180` 根 5s 切片或时间跨度 `>= 870_000ms`），预热期严格返回 `0.0`；
//! 3. 原生支持 `/USDT` 与 `/USDC` 交易对，并在汇率脱锚/缺失时严格 Fail-Closed。

pub mod feature_store;
pub mod ml_trainer;
pub mod parquet_writer;
pub mod ranging;
pub mod strategy;
pub mod swing;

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
use crate::types::{ExchangeId, FeedSource, InstrumentType, OrderBookSnapshot};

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
/// 中周期波段 1 分钟聚合 K 线环形窗口上限（256 根 = 4 小时 16 分钟，原生支撑 15m/1h/4h 多周期共振）。
const MAX_MINUTE_SWING_BARS: usize = 256;
/// 中周期波段信号（`15m` 基础周期）最小预热 1 分钟 K 线根数（15 根 = 15 分钟）。
const MIN_SWING_WARM_MINUTES: usize = 15;
/// 中周期波段信号（`15m` 基础周期）最小预热真实时间跨度（14 分钟 = `840_000ms`，容忍桶边界对齐）。
pub const MIN_SWING_WARM_SPAN_MS: i64 = 840_000;
/// `30m` 波段指标所需的最小真实时间跨度（29 分钟 = `1_740_000ms`）与最小 1 分钟桶数。
pub const MIN_SWING_30M_SPAN_MS: i64 = 1_740_000;
const MIN_SWING_30M_BARS: usize = 28;
/// `1h` 波段指标所需的最小真实时间跨度（58 分钟 = `3_480_000ms`）与最小 1 分钟桶数。
pub const MIN_SWING_1H_SPAN_MS: i64 = 3_480_000;
const MIN_SWING_1H_BARS: usize = 55;
/// `4h` 波段指标所需的最小真实时间跨度（236 分钟 = `14_160_000ms`）与最小 1 分钟桶数。
pub const MIN_SWING_4H_SPAN_MS: i64 = 14_160_000;
const MIN_SWING_4H_BARS: usize = 220;
const MINUTE_BUCKET_MS: i64 = 60_000;
/// 慢频日线级统计套利小时聚合桶间隔（1 小时 = `3_600_000ms`）。
const HOUR_BUCKET_MS: i64 = 3_600_000;
/// 慢频日线级统计套利小时 K 线环形窗口上限（1,080 小时 = 45 天，支持 30+ 天滚动协整与 Beta 估计）。
const MAX_HOURLY_STAT_BARS: usize = 1_080;
/// 慢频协整与截面统计套利所需的最小严格因果小时样本数（72 小时 = 3 天，彻底淘汰 10 点/35 秒玩具窗口）。
pub const MIN_SLOW_STAT_ARB_HOURLY_BARS: usize = 72;
/// 合法 OU 均值回归半衰期下限（小时）。
const MIN_OU_HALF_LIFE_HOURS: f64 = 2.0;
/// 合法 OU 均值回归半衰期上限（小时 = 5 天）。
const MAX_OU_HALF_LIFE_HOURS: f64 = 120.0;
/// 实盘非一级主所盘口特征最大陈旧毫秒数（与执行侧 4.5s 口径对齐，杜绝 25s 僵尸盘口）。
const MAX_LIVE_BOOK_STALENESS_MS: i64 = 4_500;
/// 实盘一级流动主所（Binance / OKX / Bybit）盘口特征最大陈旧毫秒数。
const MAX_TIER1_LIVE_BOOK_STALENESS_MS: i64 = 1_500;
/// 离线历史回放与仿真数据源允许的最大因果盘口陈旧毫秒数（与 `MarketStore` 5,000ms 口径严格统一，彻底终结 62 分钟僵尸盘口）。
const MAX_SIM_BOOK_STALENESS_MS: i64 = 5_000;
const MAX_ONCHAIN_TELEMETRY_STALENESS_MS: i64 = 90_000;

/// 特征可用性位掩码：`BTC` 1 分钟领航收益率已完成预热且可用。
pub const FEAT_HAS_BTC_LEAD_1M: u16 = 1 << 0;
/// 特征可用性位掩码：主所资金费率快照可用。
pub const FEAT_HAS_FUNDING: u16 = 1 << 1;
/// 特征可用性位掩码：同所期现基差可用。
pub const FEAT_HAS_SPOT_PERP_BASIS: u16 = 1 << 2;
/// 特征可用性位掩码：Hyperliquid 链上 OI/溢价遥测可用。
pub const FEAT_HAS_HL_ONCHAIN: u16 = 1 << 3;
/// 特征可用性位掩码：主所存在真实主动成交流（`@aggTrade`/`trades`）而非 OFI 代理。
pub const FEAT_HAS_TRUE_TAKER_CVD: u16 = 1 << 4;
/// 特征可用性位掩码：已完成完整 1 分钟价格序列预热（`>= 12` 根 5s 切片或跨度 `>= 55s`）。
pub const FEAT_HAS_FULL_1M_BARS: u16 = 1 << 5;
/// 特征可用性位掩码：已完成完整 5 分钟价格序列预热（`>= 60` 根 5s 切片或跨度 `>= 285s`）。
pub const FEAT_HAS_FULL_5M_BARS: u16 = 1 << 6;
/// 特征可用性位掩码：主参考永续盘口具备真实多档 L2 深度（`bids >= 5 && asks >= 5`，纯 BBO 时置 0 且多档特征置 `NaN`）。
pub const FEAT_HAS_L2_DEPTH: u16 = 1 << 7;
/// 特征可用性位掩码：至少 2 家交易所有效资金费率可用，跨所资金费率差特征有效。
pub const FEAT_HAS_CROSS_FUNDING: u16 = 1 << 8;
/// 特征可用性位掩码：Hyperliquid 与 Binance 永续双边基差及 Z-Score 已预热且有效。
pub const FEAT_HAS_HL_BN_BASIS: u16 = 1 << 9;

/// 判断盘口快照在特征提取层是否满足因果性与新鲜度硬门禁（实盘一级所 `1.5s`、非一级所 `4.5s`，仿真回放 `5.0s`）。
fn is_book_fresh_for_features(book: &OrderBookSnapshot, ex: ExchangeId, now_ms: i64) -> bool {
    let age_ms = now_ms.saturating_sub(book.timestamp_ms);
    if book.timestamp_ms > now_ms {
        return false;
    }
    let max_ms = if book.source == FeedSource::Simulated {
        MAX_SIM_BOOK_STALENESS_MS
    } else if matches!(ex, ExchangeId::Binance | ExchangeId::Okx | ExchangeId::Bybit) {
        MAX_TIER1_LIVE_BOOK_STALENESS_MS
    } else {
        MAX_LIVE_BOOK_STALENESS_MS
    };
    age_ms <= max_ms
}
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
    pub perp_maker_fee_bps: f32,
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
    /// 主参考盘口真实行情时间戳（毫秒），避免被 `timestamp_ms = now_ms` 掩盖陈旧度。
    pub book_timestamp_ms: i64,
    /// 特征可用性位掩码（`FEAT_HAS_*`），显式区分“真实 0 值”与“缺失不可用”，禁止缺失值静默放行门禁。
    pub availability_mask: u16,
}

impl SymbolFeatureSnapshot {
    /// 判断 `BTC` 1 分钟领航收益特征是否真实可用。
    #[inline]
    pub fn has_btc_lead_1m(&self) -> bool {
        (self.availability_mask & FEAT_HAS_BTC_LEAD_1M) != 0 && self.btc_lead_ret_1m_bps.is_finite()
    }

    /// 判断主所资金费率特征是否真实可用。
    #[inline]
    pub fn has_funding(&self) -> bool {
        (self.availability_mask & FEAT_HAS_FUNDING) != 0
    }

    /// 判断同所期现基差特征是否真实可用。
    #[inline]
    pub fn has_spot_perp_basis(&self) -> bool {
        (self.availability_mask & FEAT_HAS_SPOT_PERP_BASIS) != 0
    }

    /// 判断 Hyperliquid 链上遥测特征是否真实可用。
    #[inline]
    pub fn has_hl_onchain(&self) -> bool {
        (self.availability_mask & FEAT_HAS_HL_ONCHAIN) != 0
    }

    /// 判断当前主所是否具备真实主动成交流（`@aggTrade` / `trades`）而非 OFI 代理。
    #[inline]
    pub fn has_true_taker_cvd(&self) -> bool {
        (self.availability_mask & FEAT_HAS_TRUE_TAKER_CVD) != 0
    }

    /// 判断是否已完成完整 1m 价格序列预热。
    #[inline]
    pub fn has_full_1m_bars(&self) -> bool {
        (self.availability_mask & FEAT_HAS_FULL_1M_BARS) != 0
    }

    /// 判断是否已完成完整 5m 价格序列预热。
    #[inline]
    pub fn has_full_5m_bars(&self) -> bool {
        (self.availability_mask & FEAT_HAS_FULL_5M_BARS) != 0
    }

    /// 判断主参考永续盘口是否具备真实多档 L2 深度（纯 BBO 模式下严格返回 `false`）。
    #[inline]
    pub fn has_l2_depth(&self) -> bool {
        (self.availability_mask & FEAT_HAS_L2_DEPTH) != 0
    }

    /// 判断跨所资金费率差特征是否真实可用。
    #[inline]
    pub fn has_cross_funding(&self) -> bool {
        (self.availability_mask & FEAT_HAS_CROSS_FUNDING) != 0
    }

    /// 判断 Hyperliquid 对 Binance 基差与 Z-Score 特征是否真实可用。
    #[inline]
    pub fn has_hl_bn_basis(&self) -> bool {
        (self.availability_mask & FEAT_HAS_HL_BN_BASIS) != 0
    }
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

/// 时间对齐双币对滚动对数价差与协整回归统计快照。
#[derive(Debug, Clone, Copy)]
pub struct PairCointegrationStats {
    /// 基于历史增量对数收益率纯 OLS 估计并有界钳位的对冲弹性系数 `beta`。
    pub beta: f64,
    /// 双币对滚动增量对数收益率皮尔逊相关系数 `[-1, 1]`。
    pub return_corr: f64,
    /// 滚动协整残差标准差（基点 `bps`）。
    pub spread_std_bps: f32,
    /// 当前残差相对历史均值的偏离幅度（基点 `bps`，正值表示 `sym_a` 相对 `sym_b` 高估）。
    pub spread_dev_bps: f32,
    /// 当前残差的无前视标准化 `Z-Score`。
    pub zscore: f32,
    /// Ornstein-Uhlenbeck (OU) 均值回归半衰期（小时，严格位于 `[2.0, 120.0]`）。
    pub ou_half_life_hours: f64,
    /// 时间对齐成功的历史先验小时样本点数（严格 `>= 72` 小时）。
    pub aligned_bars: usize,
}

/// 单币对相对 BTC 基准剥离 Beta 后的慢频多日特质残差统计快照（零 L2 依赖，适用于纯 BBO 日线级横截面统计套利）。
#[derive(Debug, Clone, Copy)]
pub struct SlowBtcNeutralResidualStats {
    pub beta_btc: f64,
    pub residual_zscore: f32,
    pub residual_dev_bps: f32,
    pub residual_vol_bps: f32,
    pub ou_half_life_hours: f64,
    pub aligned_hours: usize,
}

/// 单币对 1 小时聚合因果统计桶（用于 3~45 天慢频协整、OU 半衰期与 1h 多日趋势突破策略）。
#[derive(Debug, Clone, Copy)]
struct HourlyStatBar {
    bucket_ms: i64,
    close_usd: f64,
    log_price: f64,
    quote_vol_usd: f64,
    funding_bps: f32,
}

/// 基于严格已闭合 `1h` 桶计算的大盘与个币双周期趋势确认及个币 12h 波动率归一化动量快照。
#[derive(Debug, Clone, Copy)]
pub struct HourlyMtfBreakoutStats {
    pub btc_ret720_bps: f64,
    pub btc_z72: f64,
    pub btc_z168: f64,
    /// 个币自身 30d（720h）对数收益率（bps）；历史桶不足 721 根时为 `NaN`（Fail-Closed）。
    pub coin_ret720_bps: f64,
    /// 个币自身 72h 波动率归一化趋势 Z-Score；历史桶不足 73 根时为 `NaN`（Fail-Closed）。
    pub coin_z72: f64,
    /// 个币自身 168h 波动率归一化趋势 Z-Score；历史桶不足 169 根时为 `NaN`（Fail-Closed）。
    pub coin_z168: f64,
    pub coin_z12: f64,
    pub coin_vol24_bps: f64,
    pub avg_vol24_usd: f64,
    pub completed_hour_bucket_ms: i64,
}

/// 单币对 1 分钟聚合 K 线与主动成交流/持仓量因果桶（用于 15m/1h/4h 波段共振与 CVD 背离核算）。
#[derive(Debug, Clone, Copy)]
struct MinuteSwingBar {
    bucket_ms: i64,
    high: f64,
    low: f64,
    close: f64,
    signed_flow_usd: f64,
    abs_flow_usd: f64,
    oi_base: f64,
    funding_bps: f32,
}

/// 中周期（15m / 30m / 1h / 4h）严格因果无前视多周期波段特征快照：
/// 未真实覆盖对应时间跨度的周期字段统一置为 `NaN`，严禁以短预热窗口冒充长周期共振。
#[derive(Debug, Clone, Copy)]
pub struct SwingHorizonSnapshot {
    pub ema_15m: f64,
    pub ema_1h: f64,
    pub ema_4h: f64,
    pub ret_15m_bps: f32,
    pub ret_30m_bps: f32,
    pub ret_1h_bps: f32,
    pub ret_4h_bps: f32,
    pub atr_15m_bps: f32,
    pub efficiency_ratio_30m: f32,
    pub donchian_high_30m: f64,
    pub donchian_low_30m: f64,
    pub oi_change_15m_pct: f32,
    pub oi_change_1h_pct: f32,
    pub cvd_5m_norm: f32,
    pub cvd_15m_norm: f32,
    /// 前半段与后半段 15m 价格动量与 CVD 净流入背离度（正值表示价格新低但主动买盘吸收，负值表示价格新高但主动卖盘派发）。
    pub cvd_half_divergence: f32,
    pub warm_minutes: usize,
    /// 首个分钟桶至当前评估时刻的真实时间跨度（毫秒）。
    pub span_ms: i64,
}

impl SwingHorizonSnapshot {
    /// 判断滚动分钟序列是否真实覆盖完整 `30m` 跨度。
    #[inline]
    pub fn has_30m_span(&self) -> bool {
        self.span_ms >= MIN_SWING_30M_SPAN_MS && self.warm_minutes >= MIN_SWING_30M_BARS
    }

    /// 判断滚动分钟序列是否真实覆盖完整 `1h` 跨度。
    #[inline]
    pub fn has_1h_span(&self) -> bool {
        self.span_ms >= MIN_SWING_1H_SPAN_MS && self.warm_minutes >= MIN_SWING_1H_BARS
    }

    /// 判断滚动分钟序列是否真实覆盖完整 `4h` 跨度。
    #[inline]
    pub fn has_4h_span(&self) -> bool {
        self.span_ms >= MIN_SWING_4H_SPAN_MS && self.warm_minutes >= MIN_SWING_4H_BARS
    }
}

/// 维护全币池最近 18 分钟（216 个 5 秒高频切片）与 4.2 小时（256 根 1 分钟聚合桶）的价格、订单流、主动成交 CVD 与链上持仓量（OI）序列。
#[derive(Default)]
pub struct RollingFeatureTracker {
    tracked_order: Vec<String>,
    tracked_set: HashSet<String>,
    series: HashMap<String, VecDeque<TimedBarPoint>>,
    oi_series: HashMap<String, VecDeque<TimedBarPoint>>,
    basis_series: HashMap<String, VecDeque<TimedBarPoint>>,
    prev_lob: HashMap<String, PrevLobMicroState>,
    minute_bars: HashMap<String, VecDeque<MinuteSwingBar>>,
    hourly_bars: HashMap<String, VecDeque<HourlyStatBar>>,
    prev_taker_flow: HashMap<(ExchangeId, String), (f64, f64)>,
    /// 上一观测点 `(ts_ms, leader_mid_usd, follower_avg_mid_usd)`，用于计算真正因果滞后收益率创新 `lead_lag_div_bps`。
    prev_peer_mids: HashMap<String, (i64, f64, f64)>,
    /// 记录各币对上一次采样绑定的主参考交易所，主所故障切换时立即清空旧所滚动基线以杜绝跨所假涨跌。
    last_primary_venue: HashMap<String, ExchangeId>,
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

    /// 因果追加或更新单币对 1 小时聚合统计桶（`ts_ms` 单调不减，供实时采样、Parquet 回填与小时级回放共享）。
    pub fn record_hourly_bar_point(
        &mut self,
        symbol: &str,
        mid_usd: f64,
        funding_bps: f32,
        ts_ms: i64,
    ) {
        self.record_hourly_bar_point_with_volume(symbol, mid_usd, funding_bps, 0.0, ts_ms);
    }

    /// 因果追加或更新单币对 1 小时聚合统计桶并累加本步真实美元成交额。
    pub fn record_hourly_bar_point_with_volume(
        &mut self,
        symbol: &str,
        mid_usd: f64,
        funding_bps: f32,
        delta_quote_vol_usd: f64,
        ts_ms: i64,
    ) {
        if !mid_usd.is_finite() || mid_usd <= 1e-12 {
            return;
        }
        let add_vol = if delta_quote_vol_usd.is_finite() && delta_quote_vol_usd > 0.0 {
            delta_quote_vol_usd
        } else {
            0.0
        };
        let bucket_ms = ts_ms - ts_ms.rem_euclid(HOUR_BUCKET_MS);
        let ring = self.hourly_bars.entry(symbol.to_string()).or_default();
        if let Some(last) = ring.back_mut() {
            if bucket_ms < last.bucket_ms {
                return;
            }
            if bucket_ms == last.bucket_ms {
                last.close_usd = mid_usd;
                last.log_price = mid_usd.ln();
                last.quote_vol_usd += add_vol;
                if funding_bps.is_finite() {
                    last.funding_bps = funding_bps;
                }
                return;
            }
        }
        if ring.len() >= MAX_HOURLY_STAT_BARS {
            ring.pop_front();
        }
        ring.push_back(HourlyStatBar {
            bucket_ms,
            close_usd: mid_usd,
            log_price: mid_usd.ln(),
            quote_vol_usd: add_vol,
            funding_bps,
        });
    }

    /// 由冷平面启动预热注入已完成的历史 `1h` K 线桶（按 `bucket_ms` 去重升序维护，不覆盖更晚的实时桶）。
    pub fn hydrate_external_hourly_bar(
        &mut self,
        symbol: &str,
        bucket_ms: i64,
        close_usd: f64,
        quote_vol_usd: f64,
        funding_bps: f32,
    ) {
        if !close_usd.is_finite() || close_usd <= 1e-12 {
            return;
        }
        let aligned = bucket_ms - bucket_ms.rem_euclid(HOUR_BUCKET_MS);
        let vol = if quote_vol_usd.is_finite() && quote_vol_usd > 0.0 {
            quote_vol_usd
        } else {
            0.0
        };
        let bar = HourlyStatBar {
            bucket_ms: aligned,
            close_usd,
            log_price: close_usd.ln(),
            quote_vol_usd: vol,
            funding_bps,
        };
        let ring = self.hourly_bars.entry(symbol.to_string()).or_default();
        if let Some(pos) = ring.iter().position(|b| b.bucket_ms == aligned) {
            ring[pos] = bar;
            return;
        }
        if let Some(pos) = ring.iter().position(|b| b.bucket_ms > aligned) {
            ring.insert(pos, bar);
        } else {
            ring.push_back(bar);
        }
        while ring.len() > MAX_HOURLY_STAT_BARS {
            ring.pop_front();
        }
    }

    /// 基于严格已闭合 `1h` 桶（`bucket_ms < cur_hour_bucket`）计算 BTC 72h/168h 趋势强度与个币 12h 突破 Z-Score。
    /// 任一时间序列预热不足或最新闭合桶陈旧（防停牌/下架币）时严格 Fail-Closed 返回 `None`。
    pub fn compute_hourly_mtf_breakout_stats(
        &self,
        symbol: &str,
        now_ms: i64,
    ) -> Option<HourlyMtfBreakoutStats> {
        if symbol.starts_with("BTC/") {
            return None;
        }
        let cur_hour_bucket = now_ms - now_ms.rem_euclid(HOUR_BUCKET_MS);
        let btc_sym = if self.hourly_bars.contains_key("BTC/USDT") {
            "BTC/USDT"
        } else if self.hourly_bars.contains_key("BTC/USDC") {
            "BTC/USDC"
        } else {
            return None;
        };
        let btc_ring = self.hourly_bars.get(btc_sym)?;
        let coin_ring = self.hourly_bars.get(symbol)?;
        let btc_closed: Vec<&HourlyStatBar> = btc_ring
            .iter()
            .filter(|b| b.bucket_ms < cur_hour_bucket && b.close_usd > 1e-12)
            .collect();
        let coin_closed: Vec<&HourlyStatBar> = coin_ring
            .iter()
            .filter(|b| b.bucket_ms < cur_hour_bucket && b.close_usd > 1e-12)
            .collect();
        if btc_closed.len() < 721 || coin_closed.len() < 26 {
            return None;
        }
        let last_btc = btc_closed[btc_closed.len() - 1];
        let last_coin = coin_closed[coin_closed.len() - 1];
        if cur_hour_bucket.saturating_sub(last_btc.bucket_ms) > HOUR_BUCKET_MS
            || cur_hour_bucket.saturating_sub(last_coin.bucket_ms) > HOUR_BUCKET_MS
        {
            return None;
        }
        let btc_vol24_bps = compute_hourly_log_ret_std_bps(&btc_closed, 24).max(1.0);
        let coin_vol24_bps = compute_hourly_log_ret_std_bps(&coin_closed, 24).max(4.0);
        let cn = coin_closed.len();
        let avg_vol24_usd = coin_closed[cn - 24..]
            .iter()
            .map(|b| b.quote_vol_usd)
            .sum::<f64>()
            / 24.0;
        Some(HourlyMtfBreakoutStats {
            btc_ret720_bps: compute_hourly_horizon_ret_bps(&btc_closed, 720),
            btc_z72: compute_hourly_horizon_zscore(&btc_closed, 72, btc_vol24_bps),
            btc_z168: compute_hourly_horizon_zscore(&btc_closed, 168, btc_vol24_bps),
            coin_ret720_bps: compute_hourly_horizon_ret_bps(&coin_closed, 720),
            coin_z72: compute_hourly_horizon_zscore(&coin_closed, 72, coin_vol24_bps),
            coin_z168: compute_hourly_horizon_zscore(&coin_closed, 168, coin_vol24_bps),
            coin_z12: compute_hourly_horizon_zscore(&coin_closed, 12, coin_vol24_bps),
            coin_vol24_bps,
            avg_vol24_usd,
            completed_hour_bucket_ms: last_coin.bucket_ms,
        })
    }

    /// 计算双币对严格无前视慢频小时级协整残差统计（`>= 72` 小时样本、纯 OLS `beta` 与 OU 均值回归半衰期 `[2h, 120h]`；样本不足或非平稳随机游走严格 Fail-Closed 返回 `None`）。
    pub fn compute_pair_cointegration_stats(
        &self,
        sym_a: &str,
        sym_b: &str,
        cur_mid_a_usd: f64,
        cur_mid_b_usd: f64,
        now_ms: i64,
    ) -> Option<PairCointegrationStats> {
        if sym_a == sym_b || cur_mid_a_usd <= 1e-12 || cur_mid_b_usd <= 1e-12 {
            return None;
        }
        let ring_a = self.hourly_bars.get(sym_a)?;
        let ring_b = self.hourly_bars.get(sym_b)?;
        let cur_bucket = now_ms - now_ms.rem_euclid(HOUR_BUCKET_MS);
        let aligned = align_prior_hourly_log_series(ring_a, ring_b, cur_bucket);
        if aligned.len() < MIN_SLOW_STAT_ARB_HOURLY_BARS {
            return None;
        }
        let (beta, return_corr) = estimate_log_return_beta_and_corr(&aligned)?;
        compute_residual_zscore_stats(&aligned, beta, return_corr, cur_mid_a_usd, cur_mid_b_usd)
    }

    /// 计算标的相对 `BTC/USDT`（或 `BTC/USDC`）剥离大盘 Beta 后的慢频多日特质残差 Z-Score 与 OU 半衰期（纯 BBO 兼容，零 L2 依赖）。
    pub fn compute_btc_neutral_residual_stats(
        &self,
        symbol: &str,
        cur_mid_usd: f64,
        cur_btc_mid_usd: f64,
        now_ms: i64,
    ) -> Option<SlowBtcNeutralResidualStats> {
        if symbol.starts_with("BTC/") || cur_mid_usd <= 1e-12 || cur_btc_mid_usd <= 1e-12 {
            return None;
        }
        let btc_sym = if self.hourly_bars.contains_key("BTC/USDT") {
            "BTC/USDT"
        } else if self.hourly_bars.contains_key("BTC/USDC") {
            "BTC/USDC"
        } else {
            return None;
        };
        let stats = self.compute_pair_cointegration_stats(
            symbol,
            btc_sym,
            cur_mid_usd,
            cur_btc_mid_usd,
            now_ms,
        )?;
        Some(SlowBtcNeutralResidualStats {
            beta_btc: stats.beta,
            residual_zscore: stats.zscore,
            residual_dev_bps: stats.spread_dev_bps,
            residual_vol_bps: stats.spread_std_bps,
            ou_half_life_hours: stats.ou_half_life_hours,
            aligned_hours: stats.aligned_bars,
        })
    }

    /// 启动时从本地 Parquet 特征库因果回填 `[min_ts_ms, max_ts_ms]` 区间内的 1 分钟波段 K 线与 5 秒序列；
    /// 强制执行 `<= max_ts_ms` 因果上界、主所切换重置（防跨所价差污染 EMA）与 `oi_base` 连续性递推。
    pub fn hydrate_from_labeled_rows(
        &mut self,
        rows: &[crate::quant::parquet_writer::LabeledFeatureRow],
        min_ts_ms: i64,
        max_ts_ms: i64,
    ) -> usize {
        let mut hydrated = 0usize;
        let mut last_primary_by_sym: HashMap<String, String> = HashMap::new();
        for s in rows {
            let mid_usd = s.mid_price_usd as f64;
            if s.timestamp_ms < min_ts_ms
                || s.timestamp_ms > max_ts_ms
                || !mid_usd.is_finite()
                || mid_usd <= 1e-12
            {
                continue;
            }
            let switched_venue = last_primary_by_sym
                .get(&s.symbol)
                .is_some_and(|prev| prev != &s.primary_exchange);
            if switched_venue {
                self.series.remove(&s.symbol);
                self.minute_bars.remove(&s.symbol);
                self.hourly_bars.remove(&s.symbol);
            }
            last_primary_by_sym.insert(s.symbol.clone(), s.primary_exchange.clone());
            self.record_hourly_bar_point(&s.symbol, mid_usd, s.funding_rate_bps, s.timestamp_ms);

            let s_ring = self.series.entry(s.symbol.clone()).or_default();
            if s_ring.back().is_none_or(|last| s.timestamp_ms > last.ts_ms) {
                if s_ring.len() >= MAX_SERIES_BARS {
                    s_ring.pop_front();
                }
                s_ring.push_back(TimedBarPoint {
                    ts_ms: s.timestamp_ms,
                    mid: mid_usd,
                });
            }
            let bucket_ms = s.timestamp_ms - s.timestamp_ms.rem_euclid(MINUTE_BUCKET_MS);
            let depth_proxy = ((s.depth_top5_usd_log as f64).exp() - 1.0).clamp(500.0, 2_000_000.0);
            let comp_ofi = (0.65_f64 * (s.ofi_top5_norm as f64)
                + 0.35_f64 * (s.ofi_top1_norm as f64))
                .clamp(-1.0_f64, 1.0_f64);
            let d_signed = comp_ofi * depth_proxy * 0.08;
            let d_abs = depth_proxy * 0.08;
            let m_ring = self.minute_bars.entry(s.symbol.clone()).or_default();
            let oi_delta_factor = if s.hl_oi_change_1m_pct.is_finite() {
                (1.0 + (s.hl_oi_change_1m_pct as f64) / 100.0).clamp(0.5, 1.5)
            } else {
                1.0
            };
            if let Some(last) = m_ring.back_mut() {
                if bucket_ms < last.bucket_ms {
                    continue;
                }
                if bucket_ms == last.bucket_ms {
                    last.high = last.high.max(mid_usd);
                    last.low = last.low.min(mid_usd);
                    last.close = mid_usd;
                    last.signed_flow_usd += d_signed;
                    last.abs_flow_usd += d_abs;
                    last.funding_bps = s.funding_rate_bps;
                    hydrated += 1;
                    continue;
                }
            }
            let next_oi = m_ring
                .back()
                .map(|prev| {
                    if prev.oi_base > 0.0 {
                        prev.oi_base * oi_delta_factor
                    } else {
                        1.0 * oi_delta_factor
                    }
                })
                .unwrap_or(1.0);
            if m_ring.len() >= MAX_MINUTE_SWING_BARS {
                m_ring.pop_front();
            }
            m_ring.push_back(MinuteSwingBar {
                bucket_ms,
                high: mid_usd,
                low: mid_usd,
                close: mid_usd,
                signed_flow_usd: d_signed,
                abs_flow_usd: d_abs,
                oi_base: next_oi,
                funding_bps: s.funding_rate_bps,
            });
            hydrated += 1;
        }
        hydrated
    }

    /// 计算单币对严格因果（仅使用 `<= now_ms` 1 分钟聚合桶）的 15m/30m/1h/4h 多周期波段特征；
    /// 真实样本跨度不足 `15m` 时严格 Fail-Closed 返回 `None`，且 `30m/1h/4h` 子指标仅在真实覆盖对应时间跨度时才赋有限值。
    pub fn compute_swing_horizon_snapshot(
        &self,
        symbol: &str,
        cur_mid_usd: f64,
        now_ms: i64,
    ) -> Option<SwingHorizonSnapshot> {
        if cur_mid_usd <= 1e-12 {
            return None;
        }
        let ring = self.minute_bars.get(symbol)?;
        let first_bucket = ring.front()?.bucket_ms;
        let span_ms = now_ms.saturating_sub(first_bucket);
        if ring.len() < MIN_SWING_WARM_MINUTES || span_ms < MIN_SWING_WARM_SPAN_MS {
            return None;
        }
        let snap = build_swing_horizon_snapshot(ring, cur_mid_usd, now_ms, span_ms);
        if !snap.ret_15m_bps.is_finite() {
            return None;
        }
        Some(snap)
    }

    /// 当主参考交易所发生故障切换（如 Binance 断流切向 OKX/Bybit）时清空该币对旧所滚动差分基线，杜绝跨所价格基差伪造涨跌突破信号。
    fn reset_symbol_rolling_baselines(&mut self, symbol: &str) {
        self.series.remove(symbol);
        self.oi_series.remove(symbol);
        self.basis_series.remove(symbol);
        self.prev_lob.remove(symbol);
        self.minute_bars.remove(symbol);
        self.hourly_bars.remove(symbol);
        self.prev_peer_mids.remove(symbol);
        self.prev_taker_flow.retain(|(_, sym), _| sym != symbol);
    }

    #[allow(clippy::too_many_arguments)]
    fn update_minute_swing_bar(
        &mut self,
        primary_ex: ExchangeId,
        symbol: &str,
        mid_usd: f64,
        micro: OrderbookMicroFeatures,
        cur_oi: f64,
        funding_bps: f32,
        store: &MarketStore,
        now_ms: i64,
    ) -> (bool, f64) {
        let (delta_signed_usd, delta_abs_usd, has_true_taker) =
            self.compute_causal_cvd_delta(primary_ex, symbol, micro, store);
        let bucket_ms = now_ms - now_ms.rem_euclid(MINUTE_BUCKET_MS);
        let ring = self.minute_bars.entry(symbol.to_string()).or_default();
        if let Some(last) = ring.back_mut().filter(|b| b.bucket_ms == bucket_ms) {
            last.high = last.high.max(mid_usd);
            last.low = last.low.min(mid_usd);
            last.close = mid_usd;
            last.signed_flow_usd += delta_signed_usd;
            last.abs_flow_usd += delta_abs_usd;
            if cur_oi > 0.0 {
                last.oi_base = cur_oi;
            }
            last.funding_bps = funding_bps;
            return (has_true_taker, delta_abs_usd);
        }
        if ring.len() >= MAX_MINUTE_SWING_BARS {
            ring.pop_front();
        }
        let fallback_oi = if cur_oi > 0.0 {
            cur_oi
        } else {
            ring.back().map_or(0.0, |b| b.oi_base)
        };
        ring.push_back(MinuteSwingBar {
            bucket_ms,
            high: mid_usd,
            low: mid_usd,
            close: mid_usd,
            signed_flow_usd: delta_signed_usd,
            abs_flow_usd: delta_abs_usd,
            oi_base: fallback_oi,
            funding_bps,
        });
        (has_true_taker, delta_abs_usd)
    }

    /// 计算因果主动成交量差（CVD），返回 `(signed_flow_usd, abs_flow_usd, is_true_taker_flow)`：
    /// 仅当主所存在真实 `@aggTrade`/`trades` 增量时置位 `is_true_taker_flow = true`；
    /// 代理模式移除 `max(0.05)` 分母饱和扭曲，保证小 OFI 线性反映真实强度。
    fn compute_causal_cvd_delta(
        &mut self,
        primary_ex: ExchangeId,
        symbol: &str,
        micro: OrderbookMicroFeatures,
        store: &MarketStore,
    ) -> (f64, f64, bool) {
        let key = (primary_ex, symbol.to_string());
        if let Some((buy_tot, sell_tot, _cnt, _ts)) = store.taker_flow_totals(primary_ex, symbol) {
            let (prev_b, prev_s) = self
                .prev_taker_flow
                .get(&key)
                .copied()
                .unwrap_or((buy_tot, sell_tot));
            self.prev_taker_flow.insert(key, (buy_tot, sell_tot));
            let db = (buy_tot - prev_b).max(0.0);
            let ds = (sell_tot - prev_s).max(0.0);
            if db + ds > 1e-6 {
                return (db - ds, db + ds, true);
            }
            if buy_tot + sell_tot > 1e-6 {
                return (0.0, 0.0, true);
            }
        }
        let depth_proxy_usd = ((micro.depth5_log as f64).exp() - 1.0).clamp(500.0, 2_000_000.0);
        let composite_ofi = (0.65 * (micro.ofi5_norm as f64) + 0.35 * (micro.ofi1_norm as f64))
            .clamp(-1.0, 1.0);
        let signed = composite_ofi * depth_proxy_usd * 0.08;
        let abs_v = depth_proxy_usd * 0.08;
        (signed, abs_v, false)
    }

    /// 计算严格因果滞后收益创新 `lead_lag_div_bps`（主所近期收益率减去从所均价收益率），避免退化为同刻静态价差。
    fn compute_causal_lead_lag_innovation(
        &mut self,
        symbol: &str,
        peers: &[(ExchangeId, f64)],
        leader_mid: f64,
        now_ms: i64,
    ) -> f32 {
        if peers.len() < 2 || leader_mid <= 0.0 {
            return 0.0;
        }
        let follower_sum: f64 = peers.iter().skip(1).map(|(_, m)| *m).sum();
        let follower_avg = follower_sum / ((peers.len() - 1) as f64);
        if follower_avg <= 0.0 {
            return 0.0;
        }
        let prev = self.prev_peer_mids.get(symbol).copied();
        let innovation_bps = match prev {
            Some((prev_ts, prev_leader, prev_follower))
                if now_ms.saturating_sub(prev_ts) >= 500
                    && now_ms.saturating_sub(prev_ts) <= 60_000
                    && prev_leader > 0.0
                    && prev_follower > 0.0 =>
            {
                let leader_ret = ((leader_mid - prev_leader) / prev_leader) * 10_000.0;
                let follower_ret = ((follower_avg - prev_follower) / prev_follower) * 10_000.0;
                (leader_ret - follower_ret).clamp(-300.0, 300.0) as f32
            }
            _ => 0.0,
        };
        if prev.is_none_or(|(ts, _, _)| now_ms.saturating_sub(ts) >= FEATURE_SAMPLE_INTERVAL_MS - 500)
        {
            self.prev_peer_mids
                .insert(symbol.to_string(), (now_ms, leader_mid, follower_avg));
        }
        innovation_bps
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
        if let Some(prev_ex) = self.last_primary_venue.insert(symbol.to_string(), primary_ex) {
            if prev_ex != primary_ex {
                self.reset_symbol_rolling_baselines(symbol);
            }
        }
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

        let lead_lag_div_bps =
            self.compute_causal_lead_lag_innovation(symbol, &venue_mids_usd, mid_usd, now_ms);
        let spot_perp_basis_opt =
            compute_spot_perp_basis_bps(primary_ex, symbol, mid_usd, store, now_ms);
        let spot_perp_basis_bps = spot_perp_basis_opt.unwrap_or(f32::NAN);
        let has_funding = store.get_funding(primary_ex, symbol).is_some();
        let (funding_bps, cross_funding_spread_bps, min_to_fund, min_since_fund, has_cross_funding) =
            compute_funding_features(primary_ex, symbol, store, exchanges, now_ms);
        let (hl_bn_basis_bps, hl_bn_zscore, has_hl_bn_basis) =
            self.sample_hl_vs_binance_basis(symbol, store, exchanges, now_ms);

        let ring = self.series.entry(symbol.to_string()).or_default();
        let (prev_high_15m, prev_low_15m) = compute_prior_extremes(ring, mid_usd, now_ms);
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
        let ring_span_ms = ring
            .front()
            .map_or(0, |first| now_ms.saturating_sub(first.ts_ms));
        let has_full_1m = bars_count >= MIN_FULL_1M_BARS || ring_span_ms >= MIN_FULL_1M_SPAN_MS;
        let has_full_5m = bars_count >= MIN_FULL_5M_BARS || ring_span_ms >= MIN_FULL_5M_SPAN_MS;
        let (hl_oi_1m, hl_oi_5m, hl_prem_bps, hl_hourly_bps, hl_impact_bps, has_hl_onchain) =
            self.sample_hyperliquid_onchain_features(symbol, store, now_ms);
        let cur_oi_base = store
            .get_onchain_telemetry(ExchangeId::Hyperliquid, symbol)
            .filter(|t| now_ms.saturating_sub(t.timestamp_ms) <= MAX_ONCHAIN_TELEMETRY_STALENESS_MS)
            .and_then(|t| t.open_interest_base.to_f64())
            .unwrap_or(0.0);
        let (has_true_taker, delta_abs_usd) = self.update_minute_swing_bar(
            primary_ex,
            symbol,
            mid_usd,
            micro,
            cur_oi_base,
            funding_bps,
            store,
            now_ms,
        );
        self.record_hourly_bar_point_with_volume(
            symbol,
            mid_usd,
            funding_bps,
            if has_true_taker { delta_abs_usd } else { 0.0 },
            now_ms,
        );
        let mut availability_mask: u16 = 0;
        if has_funding {
            availability_mask |= FEAT_HAS_FUNDING;
        }
        if spot_perp_basis_opt.is_some() {
            availability_mask |= FEAT_HAS_SPOT_PERP_BASIS;
        }
        if has_hl_onchain {
            availability_mask |= FEAT_HAS_HL_ONCHAIN;
        }
        if has_true_taker {
            availability_mask |= FEAT_HAS_TRUE_TAKER_CVD;
        }
        if has_full_1m {
            availability_mask |= FEAT_HAS_FULL_1M_BARS;
        }
        if has_full_5m {
            availability_mask |= FEAT_HAS_FULL_5M_BARS;
        }
        if primary_book.has_multi_level_l2() {
            availability_mask |= FEAT_HAS_L2_DEPTH;
        }
        if has_cross_funding {
            availability_mask |= FEAT_HAS_CROSS_FUNDING;
        }
        if has_hl_bn_basis {
            availability_mask |= FEAT_HAS_HL_BN_BASIS;
        }
        let perp_maker_fee_bps = exchanges
            .fee_bps_for(primary_ex, symbol, InstrumentType::Perp, true)
            .to_f32()?;
        let perp_fee_bps = exchanges
            .fee_bps_for(primary_ex, symbol, InstrumentType::Perp, false)
            .to_f32()?;

        Some(SymbolFeatureSnapshot {
            timestamp_ms: now_ms,
            symbol: symbol.to_string(),
            primary_exchange: primary_ex,
            quote_to_usdt_fx: primary_fx,
            best_bid: bid,
            best_ask: ask,
            mid_price_usd: mid_usd as f32,
            perp_maker_fee_bps,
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
            btc_lead_ret_1m_bps: f32::NAN,
            minutes_to_next_funding: min_to_fund,
            minutes_since_last_funding: min_since_fund,
            prev_high_15m,
            prev_low_15m,
            consensus_venues: venue_mids_usd.len(),
            bars_count,
            book_timestamp_ms: primary_book.timestamp_ms,
            availability_mask,
        })
    }

    fn sample_hl_vs_binance_basis(
        &mut self,
        symbol: &str,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> (f32, f32, bool) {
        if !exchanges.get(ExchangeId::Binance).enabled
            || !exchanges.get(ExchangeId::Hyperliquid).enabled
        {
            return (f32::NAN, f32::NAN, false);
        }
        let (Some(bn_book), Some(hl_book)) = (
            store.get_book(ExchangeId::Binance, symbol, InstrumentType::Perp),
            store.get_book(ExchangeId::Hyperliquid, symbol, InstrumentType::Perp),
        ) else {
            return (f32::NAN, f32::NAN, false);
        };
        if !is_book_fresh_for_features(&bn_book, ExchangeId::Binance, now_ms)
            || !is_book_fresh_for_features(&hl_book, ExchangeId::Hyperliquid, now_ms)
        {
            return (f32::NAN, f32::NAN, false);
        }
        let (Some(bn_fx), Some(hl_fx)) = (
            store
                .try_venue_quote_to_usdt_rate_at(
                    ExchangeId::Binance,
                    symbol,
                    InstrumentType::Perp,
                    now_ms,
                )
                .and_then(|d| d.to_f64())
                .filter(|v| v.is_finite() && *v > 0.0),
            store
                .try_venue_quote_to_usdt_rate_at(
                    ExchangeId::Hyperliquid,
                    symbol,
                    InstrumentType::Perp,
                    now_ms,
                )
                .and_then(|d| d.to_f64())
                .filter(|v| v.is_finite() && *v > 0.0),
        ) else {
            return (f32::NAN, f32::NAN, false);
        };
        let (Some(bn_mid_raw), Some(hl_mid_raw)) = (
            bn_book.mid_price().and_then(|d| d.to_f64()),
            hl_book.mid_price().and_then(|d| d.to_f64()),
        ) else {
            return (f32::NAN, f32::NAN, false);
        };
        let bn_mid = bn_mid_raw * bn_fx;
        let hl_mid = hl_mid_raw * hl_fx;
        if bn_mid <= 0.0 || hl_mid <= 0.0 {
            return (f32::NAN, f32::NAN, false);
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
            return (basis_bps as f32, f32::NAN, false);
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
        (basis_bps as f32, z as f32, true)
    }

    fn sample_hyperliquid_onchain_features(
        &mut self,
        symbol: &str,
        store: &MarketStore,
        now_ms: i64,
    ) -> (f32, f32, f32, f32, f32, bool) {
        let Some(tel) = store.get_onchain_telemetry(ExchangeId::Hyperliquid, symbol) else {
            return (f32::NAN, f32::NAN, f32::NAN, f32::NAN, f32::NAN, false);
        };
        if now_ms.saturating_sub(tel.timestamp_ms) > MAX_ONCHAIN_TELEMETRY_STALENESS_MS {
            return (f32::NAN, f32::NAN, f32::NAN, f32::NAN, f32::NAN, false);
        }
        let cur_oi = tel.open_interest_base.to_f64().unwrap_or(f64::NAN);
        let prem_bps = tel.oracle_premium_bps.to_f32().unwrap_or(f32::NAN);
        let hourly_bps = tel.hourly_funding_bps.to_f32().unwrap_or(f32::NAN);
        let mark_px = tel.mark_price.to_f64().unwrap_or(f64::NAN);
        let imp_bid = tel.impact_bid_price.to_f64().unwrap_or(f64::NAN);
        let imp_ask = tel.impact_ask_price.to_f64().unwrap_or(f64::NAN);
        let impact_bps = if mark_px.is_finite()
            && mark_px > 0.0
            && imp_bid.is_finite()
            && imp_ask.is_finite()
            && imp_ask >= imp_bid
            && imp_bid > 0.0
        {
            (((imp_ask - imp_bid) / mark_px) * 10_000.0).clamp(0.0, 300.0) as f32
        } else {
            f32::NAN
        };
        if !cur_oi.is_finite() || cur_oi <= 0.0 {
            return (f32::NAN, f32::NAN, prem_bps, hourly_bps, impact_bps, true);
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
        (oi_1m, oi_5m, prem_bps, hourly_bps, impact_bps, true)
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
        if !is_book_fresh_for_features(&book, ex, now_ms) {
            continue;
        }
        let Some(fx) = store
            .try_venue_quote_to_usdt_rate_at(ex, symbol, InstrumentType::Perp, now_ms)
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
    let has_l2 = book.has_multi_level_l2();
    let out = OrderbookMicroFeatures {
        obi1: ratio(b1, a1),
        obi5: if has_l2 { ratio(b5, a5) } else { f32::NAN },
        obi10: if has_l2 { ratio(b10, a10) } else { f32::NAN },
        pressure_bps,
        vamp_pressure_bps: if has_l2 { vamp_pressure_bps } else { f32::NAN },
        slope_asymmetry: if has_l2 { slope_asymmetry } else { f32::NAN },
        depth5_log: if has_l2 {
            (1.0 + ((b5 + a5) * mid_usd).max(0.0)).ln() as f32
        } else {
            f32::NAN
        },
        depth10_log: if has_l2 {
            (1.0 + ((b10 + a10) * mid_usd).max(0.0)).ln() as f32
        } else {
            f32::NAN
        },
        ofi1_norm,
        ofi5_norm: if has_l2 { ofi5_norm } else { f32::NAN },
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

fn compute_spot_perp_basis_bps(
    ex: ExchangeId,
    symbol: &str,
    perp_mid_usd: f64,
    store: &MarketStore,
    now_ms: i64,
) -> Option<f32> {
    let spot_book = store.get_book(ex, symbol, InstrumentType::Spot)?;
    if !is_book_fresh_for_features(&spot_book, ex, now_ms) {
        return None;
    }
    let spot_mid_native = spot_book.mid_price().and_then(|d| d.to_f64())?;
    let fx = store
        .try_venue_quote_to_usdt_rate_at(ex, symbol, InstrumentType::Spot, now_ms)
        .and_then(|d| d.to_f64())
        .filter(|v| v.is_finite() && *v > 0.0)?;
    let spot_mid_usd = spot_mid_native * fx;
    if spot_mid_usd <= 0.0 {
        return None;
    }
    Some((((perp_mid_usd - spot_mid_usd) / spot_mid_usd) * 10_000.0).clamp(-300.0, 300.0) as f32)
}

fn compute_funding_features(
    primary_ex: ExchangeId,
    symbol: &str,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    now_ms: i64,
) -> (f32, f32, f32, f32, bool) {
    let primary_tick = store.get_funding(primary_ex, symbol);
    let primary_hrs = store.funding_interval_hours(primary_ex, symbol).max(1);
    let primary_bps = primary_tick
        .as_ref()
        .and_then(|f| {
            let scale = Decimal::from(8) / Decimal::from(primary_hrs);
            (f.funding_rate_bps() * scale).to_f32()
        })
        .unwrap_or(f32::NAN);

    let cycle_ms = i64::from(primary_hrs) * 3_600_000;
    let (min_to_next, min_since_last) = if let Some(ref tick) = primary_tick {
        let rem_ms = if tick.next_funding_time_ms > now_ms {
            (tick.next_funding_time_ms - now_ms).min(cycle_ms)
        } else {
            cycle_ms - now_ms.rem_euclid(cycle_ms)
        };
        (
            ((rem_ms.max(0) as f64) / 60_000.0).clamp(0.0, 480.0) as f32,
            (((cycle_ms - rem_ms).max(0) as f64) / 60_000.0).clamp(0.0, 480.0) as f32,
        )
    } else {
        (f32::NAN, f32::NAN)
    };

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
    let has_cross = cnt >= 2;
    let spread = if has_cross { max_f - min_f } else { f32::NAN };
    (primary_bps, spread, min_to_next, min_since_last, has_cross)
}

fn compute_prior_extremes(
    ring: &VecDeque<TimedBarPoint>,
    fallback_mid: f64,
    now_ms: i64,
) -> (f64, f64) {
    if ring.is_empty() {
        return (fallback_mid, fallback_mid);
    }
    let mut hi = f64::MIN;
    let mut lo = f64::MAX;
    let mut matched = 0usize;
    for pt in ring.iter() {
        if now_ms <= pt.ts_ms || now_ms.saturating_sub(pt.ts_ms) <= 1_080_000 {
            hi = hi.max(pt.mid);
            lo = lo.min(pt.mid);
            matched += 1;
        }
    }
    if matched == 0 {
        (fallback_mid, fallback_mid)
    } else {
        (hi, lo)
    }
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
            return f32::NAN;
        }
        let target_ts = now_ms - horizon_ms;
        let anchor = ring
            .iter()
            .rev()
            .find(|p| p.ts_ms <= target_ts + FEATURE_SAMPLE_INTERVAL_MS)
            .or_else(|| ring.front());
        match anchor {
            Some(p) if p.mid > 0.0 => (((cur_mid - p.mid) / p.mid) * 10_000.0) as f32,
            _ => f32::NAN,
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
        return (r15s, r1m, r5m, r15m, f32::NAN, f32::NAN);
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
    let btc_warmed = snaps
        .iter()
        .find(|s| s.symbol == "BTC/USDT")
        .or_else(|| snaps.iter().find(|s| s.symbol == "BTC/USDC"))
        .filter(|s| s.has_full_1m_bars())
        .map(|s| s.ret_1m_bps);
    for s in snaps.iter_mut() {
        match btc_warmed {
            Some(ret_1m) => {
                s.btc_lead_ret_1m_bps = ret_1m;
                s.availability_mask |= FEAT_HAS_BTC_LEAD_1M;
            }
            None => {
                // BTC 1m 领航数据缺失或尚未完成 1m 预热时显式置 NaN 且清除可用位，强制下游冲击门 Fail-Closed。
                s.btc_lead_ret_1m_bps = f32::NAN;
                s.availability_mask &= !FEAT_HAS_BTC_LEAD_1M;
            }
        }
    }
    let n = snaps.len();
    if n <= 1 {
        return;
    }
    let mut scored: Vec<(usize, f32)> = snaps
        .iter()
        .enumerate()
        .filter(|(_, s)| s.ret_15m_bps.is_finite() && s.realized_vol_5m_bps.is_finite())
        .map(|(i, s)| (i, s.ret_15m_bps / s.realized_vol_5m_bps.max(4.0)))
        .collect();
    if scored.len() <= 1 {
        return;
    }
    scored.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
    let denom = (scored.len() - 1) as f32;
    for (rank, (orig_idx, _)) in scored.into_iter().enumerate() {
        snaps[orig_idx].xs_momentum_rank = (rank as f32) / denom;
    }
}

/// 计算指定小时跨度 `horizon_hours` 的对数收益率（bps）。
/// 入参为按时间升序排列的已闭合 `1h` 桶切片与回看小时数；历史不足时严格返回 `NaN`（Fail-Closed），绝不静默填 `0.0`。
fn compute_hourly_horizon_ret_bps(closed: &[&HourlyStatBar], horizon_hours: usize) -> f64 {
    if closed.len() <= horizon_hours || horizon_hours == 0 {
        return f64::NAN;
    }
    let last_idx = closed.len() - 1;
    (closed[last_idx].log_price - closed[last_idx - horizon_hours].log_price) * 10_000.0
}

/// 计算指定小时跨度 `horizon_hours` 的波动率归一化 Z-Score。
/// 入参为已闭合 `1h` 桶切片、回看小时数与 `24h` 收益率标准差（bps）；样本不足或标准差非法时自然传播 `NaN`。
fn compute_hourly_horizon_zscore(
    closed: &[&HourlyStatBar],
    horizon_hours: usize,
    vol24_bps: f64,
) -> f64 {
    let ret_bps = compute_hourly_horizon_ret_bps(closed, horizon_hours);
    ret_bps / (vol24_bps * (horizon_hours as f64).sqrt())
}

/// 计算最近 `window_len` 个已闭合 `1h` 对数收益率（bps）的样本标准差。
fn compute_hourly_log_ret_std_bps(closed: &[&HourlyStatBar], window_len: usize) -> f64 {
    if closed.len() <= window_len || window_len < 2 {
        return 0.0;
    }
    let start = closed.len() - window_len;
    let mut rets = Vec::with_capacity(window_len);
    for i in start..closed.len() {
        rets.push((closed[i].log_price - closed[i - 1].log_price) * 10_000.0);
    }
    let mean = rets.iter().sum::<f64>() / (rets.len() as f64);
    let var = rets
        .iter()
        .map(|x| (x - mean) * (x - mean))
        .sum::<f64>()
        / ((rets.len() - 1) as f64);
    var.max(0.0).sqrt()
}

/// 双指针严格因果对齐两币对在当前小时桶 `cur_hour_bucket_ms` 之前的 1 小时聚合对数价格序列（零前视泄漏）。
fn align_prior_hourly_log_series(
    ring_a: &VecDeque<HourlyStatBar>,
    ring_b: &VecDeque<HourlyStatBar>,
    cur_hour_bucket_ms: i64,
) -> Vec<(i64, f64, f64)> {
    let vec_a: Vec<HourlyStatBar> = ring_a
        .iter()
        .copied()
        .filter(|b| b.bucket_ms < cur_hour_bucket_ms && b.close_usd > 1e-12)
        .collect();
    let vec_b: Vec<HourlyStatBar> = ring_b
        .iter()
        .copied()
        .filter(|b| b.bucket_ms < cur_hour_bucket_ms && b.close_usd > 1e-12)
        .collect();
    let (mut i, mut j) = (0usize, 0usize);
    let mut out = Vec::with_capacity(vec_a.len().min(vec_b.len()));
    while i < vec_a.len() && j < vec_b.len() {
        let ta = vec_a[i].bucket_ms;
        let tb = vec_b[j].bucket_ms;
        if ta == tb {
            out.push((ta, vec_a[i].log_price, vec_b[j].log_price));
            i += 1;
            j += 1;
        } else if ta < tb {
            i += 1;
        } else {
            j += 1;
        }
    }
    out
}

/// 通过 AR(1)/OU 回归 `Δr_t = alpha + lambda * r_{t-1} + eps_t` 估计均值回归半衰期（小时）：
/// 仅当 `lambda < -1e-4` 且半衰期严格落在 `[MIN_OU_HALF_LIFE_HOURS, MAX_OU_HALF_LIFE_HOURS]` 时有效，随机游走或发散序列严格 Fail-Closed 返回 `None`。
fn estimate_ou_half_life_hours(residuals: &[f64]) -> Option<f64> {
    if residuals.len() < 12 {
        return None;
    }
    let m = (residuals.len() - 1) as f64;
    let mut sum_x = 0.0f64;
    let mut sum_y = 0.0f64;
    for win in residuals.windows(2) {
        sum_x += win[0];
        sum_y += win[1] - win[0];
    }
    let mean_x = sum_x / m;
    let mean_y = sum_y / m;
    let mut var_x = 0.0f64;
    let mut cov_xy = 0.0f64;
    for win in residuals.windows(2) {
        let cx = win[0] - mean_x;
        let cy = (win[1] - win[0]) - mean_y;
        var_x += cx * cx;
        cov_xy += cx * cy;
    }
    if var_x <= 1e-14 {
        return None;
    }
    let lambda = cov_xy / var_x;
    if !lambda.is_finite() || lambda >= -1e-4 || lambda <= -1.95 {
        return None;
    }
    let phi = 1.0 + lambda;
    if phi <= 1e-6 || phi >= 1.0 {
        return None;
    }
    let half_life = -std::f64::consts::LN_2 / phi.ln();
    if half_life.is_finite()
        && (MIN_OU_HALF_LIFE_HOURS..=MAX_OU_HALF_LIFE_HOURS).contains(&half_life)
    {
        Some(half_life)
    } else {
        None
    }
}

/// 基于对齐后的对数价格差分估计 OLS 对冲系数 `beta` 与收益率相关系数；任一腿出现零方差横盘时 Fail-Closed 返回 `None`。
fn estimate_log_return_beta_and_corr(aligned: &[(i64, f64, f64)]) -> Option<(f64, f64)> {
    if aligned.len() < 4 {
        return None;
    }
    let m = (aligned.len() - 1) as f64;
    let mut diffs = Vec::with_capacity(aligned.len() - 1);
    let (mut sum_a, mut sum_b) = (0.0f64, 0.0f64);
    for win in aligned.windows(2) {
        let da = win[1].1 - win[0].1;
        let db = win[1].2 - win[0].2;
        sum_a += da;
        sum_b += db;
        diffs.push((da, db));
    }
    let (mean_a, mean_b) = (sum_a / m, sum_b / m);
    let (mut var_a, mut var_b, mut cov_ab) = (0.0f64, 0.0f64, 0.0f64);
    for (da, db) in diffs {
        let ca = da - mean_a;
        let cb = db - mean_b;
        var_a += ca * ca;
        var_b += cb * cb;
        cov_ab += ca * cb;
    }
    if var_a <= 1e-14 || var_b <= 1e-14 {
        return None;
    }
    let beta = (cov_ab / var_b).clamp(0.35, 2.80);
    let corr = (cov_ab / (var_a.sqrt() * var_b.sqrt())).clamp(-1.0, 1.0);
    Some((beta, corr))
}

/// 计算协整残差 `ln(A) - beta * ln(B)` 的历史均值、标准差与当前样本外 `Z-Score`。
fn compute_residual_zscore_stats(
    aligned: &[(i64, f64, f64)],
    beta: f64,
    return_corr: f64,
    cur_mid_a_usd: f64,
    cur_mid_b_usd: f64,
) -> Option<PairCointegrationStats> {
    let n = aligned.len();
    if n < 2 {
        return None;
    }
    let n_f = n as f64;
    let residuals: Vec<f64> = aligned.iter().map(|(_, la, lb)| la - beta * lb).collect();
    let mean_s = residuals.iter().sum::<f64>() / n_f;
    let mut mean_crossings = 0usize;
    for win in residuals.windows(2) {
        let d0 = win[0] - mean_s;
        let d1 = win[1] - mean_s;
        if (d0 <= 0.0 && d1 > 0.0) || (d0 >= 0.0 && d1 < 0.0) {
            mean_crossings += 1;
        }
    }
    if mean_crossings < 2 {
        return None;
    }
    let ou_half_life_hours = estimate_ou_half_life_hours(&residuals)?;
    let var_s = residuals
        .iter()
        .map(|s| (s - mean_s) * (s - mean_s))
        .sum::<f64>()
        / ((n - 1) as f64);
    let std_s = var_s.sqrt();
    if !std_s.is_finite() {
        return None;
    }
    // 紧密协整币对在平静期残差标准差可低至 1~3 bps；使用 3.5 bps 最小分母避免微噪放大 Z-Score，绝不错误剔除强协整币对。
    let eff_std_s = std_s.max(0.00035);
    let spread_std_bps = (eff_std_s * 10_000.0) as f32;
    let cur_s = cur_mid_a_usd.ln() - beta * cur_mid_b_usd.ln();
    let spread_dev_bps = ((cur_s - mean_s) * 10_000.0) as f32;
    let zscore = ((cur_s - mean_s) / eff_std_s).clamp(-10.0, 10.0) as f32;
    Some(PairCointegrationStats {
        beta,
        return_corr,
        spread_std_bps,
        spread_dev_bps,
        zscore,
        ou_half_life_hours,
        aligned_bars: n,
    })
}

fn build_swing_horizon_snapshot(
    ring: &VecDeque<MinuteSwingBar>,
    cur_mid_usd: f64,
    now_ms: i64,
    span_ms: i64,
) -> SwingHorizonSnapshot {
    let has_30m = span_ms >= MIN_SWING_30M_SPAN_MS && ring.len() >= MIN_SWING_30M_BARS;
    let has_1h = span_ms >= MIN_SWING_1H_SPAN_MS && ring.len() >= MIN_SWING_1H_BARS;
    let has_4h = span_ms >= MIN_SWING_4H_SPAN_MS && ring.len() >= MIN_SWING_4H_BARS;

    let ema_15m = compute_ema_over_minutes(ring, 15, cur_mid_usd);
    let ema_1h = if has_1h {
        compute_ema_over_minutes(ring, 60, cur_mid_usd)
    } else {
        f64::NAN
    };
    let ema_4h = if has_4h {
        compute_ema_over_minutes(ring, 240, cur_mid_usd)
    } else {
        f64::NAN
    };
    let ret_15m_bps = minute_return_bps_by_span(ring, now_ms, MIN_SWING_WARM_SPAN_MS, cur_mid_usd);
    let ret_30m_bps = if has_30m {
        minute_return_bps_by_span(ring, now_ms, MIN_SWING_30M_SPAN_MS, cur_mid_usd)
    } else {
        f32::NAN
    };
    let ret_1h_bps = if has_1h {
        minute_return_bps_by_span(ring, now_ms, MIN_SWING_1H_SPAN_MS, cur_mid_usd)
    } else {
        f32::NAN
    };
    let ret_4h_bps = if has_4h {
        minute_return_bps_by_span(ring, now_ms, MIN_SWING_4H_SPAN_MS, cur_mid_usd)
    } else {
        f32::NAN
    };
    let atr_15m_bps = compute_minute_atr_bps(ring, 15, cur_mid_usd);
    let efficiency_ratio_30m = if has_30m {
        compute_kaufman_er(ring, 30)
    } else {
        f32::NAN
    };
    let (donchian_high_30m, donchian_low_30m) = if has_30m {
        compute_prior_donchian(ring, 30, cur_mid_usd)
    } else {
        (f64::NAN, f64::NAN)
    };
    let oi_change_15m_pct = compute_minute_oi_change_pct_by_span(ring, now_ms, MIN_SWING_WARM_SPAN_MS);
    let oi_change_1h_pct = if has_1h {
        compute_minute_oi_change_pct_by_span(ring, now_ms, MIN_SWING_1H_SPAN_MS)
    } else {
        f32::NAN
    };
    let cvd_5m_norm = compute_minute_cvd_norm(ring, 5);
    let cvd_15m_norm = compute_minute_cvd_norm(ring, 15);
    let cvd_half_divergence = compute_cvd_half_divergence(ring);

    SwingHorizonSnapshot {
        ema_15m,
        ema_1h,
        ema_4h,
        ret_15m_bps,
        ret_30m_bps,
        ret_1h_bps,
        ret_4h_bps,
        atr_15m_bps,
        efficiency_ratio_30m,
        donchian_high_30m,
        donchian_low_30m,
        oi_change_15m_pct,
        oi_change_1h_pct,
        cvd_5m_norm,
        cvd_15m_norm,
        cvd_half_divergence,
        warm_minutes: ring.len(),
        span_ms,
    }
}

fn compute_ema_over_minutes(
    ring: &VecDeque<MinuteSwingBar>,
    period: usize,
    fallback: f64,
) -> f64 {
    let Some(first) = ring.front() else {
        return fallback;
    };
    let alpha = 2.0 / ((period.max(2) as f64) + 1.0);
    let mut ema = first.close;
    for bar in ring.iter().skip(1) {
        ema = alpha * bar.close + (1.0 - alpha) * ema;
    }
    ema
}

/// 严格按真实时间跨度查找 `now_ms - bar.bucket_ms >= min_span_ms` 的最近历史分钟锚点计算涨跌幅（未覆盖真实跨度时返回 `NaN`，严禁回退 `ring[0]`）。
fn minute_return_bps_by_span(
    ring: &VecDeque<MinuteSwingBar>,
    now_ms: i64,
    min_span_ms: i64,
    cur_mid: f64,
) -> f32 {
    let anchor = ring
        .iter()
        .rev()
        .find(|b| now_ms.saturating_sub(b.bucket_ms) >= min_span_ms);
    let Some(anchor) = anchor else {
        return f32::NAN;
    };
    if anchor.close <= 1e-12 {
        return f32::NAN;
    }
    (((cur_mid - anchor.close) / anchor.close) * 10_000.0).clamp(-3_000.0, 3_000.0) as f32
}

fn compute_minute_atr_bps(ring: &VecDeque<MinuteSwingBar>, period: usize, cur_mid: f64) -> f32 {
    let n = ring.len();
    if n < 2 || cur_mid <= 1e-12 {
        return 0.0;
    }
    let start = n.saturating_sub(period.max(2));
    let mut tr_sum = 0.0;
    let mut cnt = 0usize;
    for i in start.max(1)..n {
        let cur = &ring[i];
        let prev = &ring[i - 1];
        let tr = (cur.high - cur.low)
            .max((cur.high - prev.close).abs())
            .max((cur.low - prev.close).abs());
        tr_sum += tr;
        cnt += 1;
    }
    if cnt == 0 {
        return 0.0;
    }
    let atr_usd = tr_sum / (cnt as f64);
    ((atr_usd / cur_mid) * 10_000.0).clamp(0.0, 1_000.0) as f32
}

fn compute_kaufman_er(ring: &VecDeque<MinuteSwingBar>, period: usize) -> f32 {
    let n = ring.len();
    if n < 3 {
        return 0.0;
    }
    let start = n.saturating_sub(period.max(3));
    let net_move = (ring[n - 1].close - ring[start].close).abs();
    let mut path_len = 0.0;
    for i in (start + 1)..n {
        path_len += (ring[i].close - ring[i - 1].close).abs();
    }
    if path_len <= 1e-12 {
        return 0.0;
    }
    (net_move / path_len).clamp(0.0, 1.0) as f32
}

/// 严格排除最新 1 根进行中分钟桶，仅计算前 `period` 根已闭合历史分钟桶的 Donchian 通道上下轨（杜绝自包含前视）。
fn compute_prior_donchian(ring: &VecDeque<MinuteSwingBar>, period: usize, fallback: f64) -> (f64, f64) {
    let n = ring.len();
    if n < 2 {
        return (fallback, fallback);
    }
    let end = n - 1;
    let start = end.saturating_sub(period.max(2));
    let mut hi = f64::MIN;
    let mut lo = f64::MAX;
    for bar in ring.iter().take(end).skip(start) {
        hi = hi.max(bar.high);
        lo = lo.min(bar.low);
    }
    if hi <= f64::MIN / 2.0 || lo >= f64::MAX / 2.0 {
        (fallback, fallback)
    } else {
        (hi, lo)
    }
}

/// 严格按真实时间跨度查找 `now_ms - bar.bucket_ms >= min_span_ms` 的历史 OI 锚点计算持仓变化率（未覆盖真实跨度时返回 `NaN`）。
fn compute_minute_oi_change_pct_by_span(
    ring: &VecDeque<MinuteSwingBar>,
    now_ms: i64,
    min_span_ms: i64,
) -> f32 {
    let Some(cur) = ring.back() else {
        return 0.0;
    };
    if cur.oi_base <= 1e-12 {
        return 0.0;
    }
    let anchor = ring
        .iter()
        .rev()
        .find(|b| now_ms.saturating_sub(b.bucket_ms) >= min_span_ms);
    let Some(anchor) = anchor else {
        return f32::NAN;
    };
    if anchor.oi_base <= 1e-12 {
        return 0.0;
    }
    (((cur.oi_base - anchor.oi_base) / anchor.oi_base) * 100.0).clamp(-60.0, 60.0) as f32
}

fn compute_minute_cvd_norm(ring: &VecDeque<MinuteSwingBar>, lookback: usize) -> f32 {
    let n = ring.len();
    let start = n.saturating_sub(lookback.max(1));
    let mut signed = 0.0;
    let mut abs_v = 0.0;
    for bar in ring.iter().skip(start) {
        signed += bar.signed_flow_usd;
        abs_v += bar.abs_flow_usd;
    }
    if abs_v <= 1e-9 {
        return 0.0;
    }
    (signed / abs_v).clamp(-1.0, 1.0) as f32
}

/// 计算 16 分钟两段式价格与 CVD 吸收背离度：
/// - 价格在后半段创出更低点但后半段 CVD 明显转强（正值）=> 买盘暗中吸收（看多背离）；
/// - 价格在后半段创出更高点但后半段 CVD 明显转弱（负值）=> 卖盘暗中派发（看空背离）。
fn compute_cvd_half_divergence(ring: &VecDeque<MinuteSwingBar>) -> f32 {
    let n = ring.len();
    if n < 10 {
        return 0.0;
    }
    let win = n.min(16);
    let half = win / 2;
    let start = n - win;
    let mid_idx = start + half;
    let (mut low1, mut high1, mut s1, mut a1) = (f64::MAX, f64::MIN, 0.0, 0.0);
    let (mut low2, mut high2, mut s2, mut a2) = (f64::MAX, f64::MIN, 0.0, 0.0);
    for bar in ring.iter().take(mid_idx).skip(start) {
        low1 = low1.min(bar.low);
        high1 = high1.max(bar.high);
        s1 += bar.signed_flow_usd;
        a1 += bar.abs_flow_usd;
    }
    for bar in ring.iter().take(n).skip(mid_idx) {
        low2 = low2.min(bar.low);
        high2 = high2.max(bar.high);
        s2 += bar.signed_flow_usd;
        a2 += bar.abs_flow_usd;
    }
    let cvd1 = if a1 > 1e-9 { s1 / a1 } else { 0.0 };
    let cvd2 = if a2 > 1e-9 { s2 / a2 } else { 0.0 };
    let cvd_shift = cvd2 - cvd1;
    if low2 < low1 && cvd_shift > 0.12 {
        cvd_shift.clamp(0.0, 2.0) as f32
    } else if high2 > high1 && cvd_shift < -0.12 {
        cvd_shift.clamp(-2.0, 0.0) as f32
    } else {
        0.0
    }
}
