//! K线回测筛选实验室与前向模拟试跑领域模型（纯数据结构，零 I/O / 零网络 / 零数据库）。
//! 包含 36 个正交策略家族枚举、TradingView 同源强类型参数规格、6 道硬门槛阈值及模拟账本状态。

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::types::ExchangeId;

/// K线周期枚举（统一支撑 15m / 1h / 4h；序列化为标准 `"15m"/"1h"/"4h"` 并兼容历史别名 `"m15"/"h1"/"h4"`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum KlineTimeframe {
    #[serde(rename = "15m", alias = "m15")]
    M15,
    #[serde(rename = "1h", alias = "h1")]
    H1,
    #[serde(rename = "4h", alias = "h4")]
    H4,
}

impl KlineTimeframe {
    /// 返回交易所 API 使用的周期字符串。
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::M15 => "15m",
            Self::H1 => "1h",
            Self::H4 => "4h",
        }
    }

    /// 返回单根 K 线的毫秒跨度。
    pub const fn duration_ms(self) -> i64 {
        match self {
            Self::M15 => 900_000,
            Self::H1 => 3_600_000,
            Self::H4 => 14_400_000,
        }
    }

    /// 返回一年大约包含的 K 线根数（用于夏普比率年化）。
    pub const fn bars_per_year(self) -> f64 {
        match self {
            Self::M15 => 35_040.0,
            Self::H1 => 8_760.0,
            Self::H4 => 2_190.0,
        }
    }
}

/// 标准已闭合 OHLCV K线切片（全部价格与成交量使用精确 `Decimal`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OhlcvCandle {
    pub open_ts_ms: i64,
    pub close_ts_ms: i64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume_base: Decimal,
    pub volume_quote: Decimal,
}

/// 归一化为「每小时资金费率小数」的时间采样点（跨所量纲统一：`0.0013%/h = 0.000013`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HourlyFundingSample {
    pub timestamp_ms: i64,
    pub hourly_rate: Decimal,
}

/// 36 个回测筛选策略家族枚举（顺序与标签 1:1 对齐实验室漏斗、家族对比表与前端筛选器）。
/// - R1–R3（1..=13）：既有 13 个核心家族（保持枚举序列化键完全不变以兼容在跑账本）。
/// - R4（14..=25）：对齐截图 25 家族中新增的 12 个主流家族。
/// - R5（26..=36）：追加 11 个面向加密永续合约的正交机构级家族。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LabStrategyFamily {
    // R1
    EmaTrend,
    DonchianBreakout,
    RsiBollingerRevert,
    AdxRegimeSwitch,
    FundingMomentum,
    // R2
    CrossSectionalPair,
    SqueezeBreakout,
    SupertrendAtr1x,
    RangeGrid,
    // R3
    Signal1OscillationLadder,
    Signal2SqueezeTrend,
    Signal3DivergenceSniper,
    SupertrendAtrHalf,
    // R4 (14..=25)
    FundingExtremeRevert,
    MtfResonance4h1h,
    RollingVwapBand,
    KeltnerBreakout,
    MultiAssetRotation,
    IchimokuCloud,
    MacdMomentumAccel,
    BollingerTrendBreakout,
    CciExtremeRevert,
    WilliamsRReversal,
    ObvVolumeBreakout,
    TurtleAtrBreakout,
    // R5 (26..=36)
    ChandelierAtrTrail,
    ParabolicSarAdx,
    KamaAdaptiveTrend,
    HalfTrendAtr,
    MfiVolumeRevert,
    CmfVwapTrend,
    ZScoreMeanRevert,
    ConnorsRsi2Pullback,
    AroonTrendBreakout,
    VortexTrendCross,
    FundingCarryTrend,
}

impl LabStrategyFamily {
    /// 全量 36 个策略家族顺序表。
    pub const ALL: [Self; 36] = [
        Self::EmaTrend,
        Self::DonchianBreakout,
        Self::RsiBollingerRevert,
        Self::AdxRegimeSwitch,
        Self::FundingMomentum,
        Self::CrossSectionalPair,
        Self::SqueezeBreakout,
        Self::SupertrendAtr1x,
        Self::RangeGrid,
        Self::Signal1OscillationLadder,
        Self::Signal2SqueezeTrend,
        Self::Signal3DivergenceSniper,
        Self::SupertrendAtrHalf,
        Self::FundingExtremeRevert,
        Self::MtfResonance4h1h,
        Self::RollingVwapBand,
        Self::KeltnerBreakout,
        Self::MultiAssetRotation,
        Self::IchimokuCloud,
        Self::MacdMomentumAccel,
        Self::BollingerTrendBreakout,
        Self::CciExtremeRevert,
        Self::WilliamsRReversal,
        Self::ObvVolumeBreakout,
        Self::TurtleAtrBreakout,
        Self::ChandelierAtrTrail,
        Self::ParabolicSarAdx,
        Self::KamaAdaptiveTrend,
        Self::HalfTrendAtr,
        Self::MfiVolumeRevert,
        Self::CmfVwapTrend,
        Self::ZScoreMeanRevert,
        Self::ConnorsRsi2Pullback,
        Self::AroonTrendBreakout,
        Self::VortexTrendCross,
        Self::FundingCarryTrend,
    ];

    /// 返回家族中文名称。
    pub const fn label_zh(self) -> &'static str {
        match self {
            Self::EmaTrend => "EMA 趋势跟踪",
            Self::DonchianBreakout => "Donchian 突破",
            Self::RsiBollingerRevert => "RSI+布林带回归",
            Self::AdxRegimeSwitch => "ADX 状态识别",
            Self::FundingMomentum => "资金费率 / 动量",
            Self::CrossSectionalPair => "跨币种强弱配对",
            Self::SqueezeBreakout => "挤压突破",
            Self::SupertrendAtr1x => "Supertrend+ATR控仓",
            Self::RangeGrid => "区间网格",
            Self::Signal1OscillationLadder => "信号一：主力震荡铺单",
            Self::Signal2SqueezeTrend => "信号二：缩口爆发顺势",
            Self::Signal3DivergenceSniper => "信号三：波段拐点狙击",
            Self::SupertrendAtrHalf => "Supertrend+ATR 半仓(0.5x)",
            Self::FundingExtremeRevert => "资金费率极值反转",
            Self::MtfResonance4h1h => "多周期共振 4h+1h",
            Self::RollingVwapBand => "滚动 VWAP 通道",
            Self::KeltnerBreakout => "Keltner 波动率突破",
            Self::MultiAssetRotation => "多币种动态轮动",
            Self::IchimokuCloud => "一目均衡表",
            Self::MacdMomentumAccel => "MACD 动能加速",
            Self::BollingerTrendBreakout => "布林带顺势突破",
            Self::CciExtremeRevert => "CCI 极值回归",
            Self::WilliamsRReversal => "Williams %R 反转",
            Self::ObvVolumeBreakout => "OBV 量能突破",
            Self::TurtleAtrBreakout => "海龟 ATR 突破",
            Self::ChandelierAtrTrail => "吊灯 ATR 顺势跟踪",
            Self::ParabolicSarAdx => "抛物线 SAR + ADX 顺势",
            Self::KamaAdaptiveTrend => "KAMA 考夫曼自适应均线",
            Self::HalfTrendAtr => "HalfTrend 波段趋势",
            Self::MfiVolumeRevert => "MFI 资金流极值回归",
            Self::CmfVwapTrend => "CMF 蔡金资金流顺势",
            Self::ZScoreMeanRevert => "Z-Score 统计均值回归",
            Self::ConnorsRsi2Pullback => "RSI(2) 顺势极值回调",
            Self::AroonTrendBreakout => "Aroon 阿隆趋势爆发",
            Self::VortexTrendCross => "Vortex 涡旋趋势交叉",
            Self::FundingCarryTrend => "资金费率套息顺势共振",
        }
    }

    /// 返回家族英文名称。
    pub const fn label_en(self) -> &'static str {
        match self {
            Self::EmaTrend => "EMA Trend",
            Self::DonchianBreakout => "Donchian Breakout",
            Self::RsiBollingerRevert => "RSI + BB Revert",
            Self::AdxRegimeSwitch => "ADX Regime Switch",
            Self::FundingMomentum => "Funding / Momentum",
            Self::CrossSectionalPair => "Cross-Asset Pair",
            Self::SqueezeBreakout => "Squeeze Breakout",
            Self::SupertrendAtr1x => "Supertrend+ATR 1x",
            Self::RangeGrid => "Range Grid",
            Self::Signal1OscillationLadder => "Signal 1: Oscillation Ladder",
            Self::Signal2SqueezeTrend => "Signal 2: Squeeze Trend",
            Self::Signal3DivergenceSniper => "Signal 3: Divergence Sniper",
            Self::SupertrendAtrHalf => "Supertrend+ATR 0.5x",
            Self::FundingExtremeRevert => "Funding Extreme Revert",
            Self::MtfResonance4h1h => "MTF Resonance 4h+1h",
            Self::RollingVwapBand => "Rolling VWAP Band",
            Self::KeltnerBreakout => "Keltner Breakout",
            Self::MultiAssetRotation => "Multi-Asset Rotation",
            Self::IchimokuCloud => "Ichimoku Cloud",
            Self::MacdMomentumAccel => "MACD Momentum Accel",
            Self::BollingerTrendBreakout => "Bollinger Trend Breakout",
            Self::CciExtremeRevert => "CCI Extreme Revert",
            Self::WilliamsRReversal => "Williams %R Reversal",
            Self::ObvVolumeBreakout => "OBV Volume Breakout",
            Self::TurtleAtrBreakout => "Turtle ATR Breakout",
            Self::ChandelierAtrTrail => "Chandelier ATR Trail",
            Self::ParabolicSarAdx => "Parabolic SAR + ADX",
            Self::KamaAdaptiveTrend => "KAMA Adaptive Trend",
            Self::HalfTrendAtr => "HalfTrend ATR Swing",
            Self::MfiVolumeRevert => "MFI Volume Revert",
            Self::CmfVwapTrend => "CMF VWAP Trend",
            Self::ZScoreMeanRevert => "Z-Score Mean Revert",
            Self::ConnorsRsi2Pullback => "RSI(2) Trend Pullback",
            Self::AroonTrendBreakout => "Aroon Trend Breakout",
            Self::VortexTrendCross => "Vortex Trend Cross",
            Self::FundingCarryTrend => "Funding Carry Trend",
        }
    }

    /// 返回家族稳定短键（供持久化与筛选器使用）。
    pub const fn as_key(self) -> &'static str {
        match self {
            Self::EmaTrend => "ema_trend",
            Self::DonchianBreakout => "donchian_breakout",
            Self::RsiBollingerRevert => "rsi_bollinger_revert",
            Self::AdxRegimeSwitch => "adx_regime_switch",
            Self::FundingMomentum => "funding_momentum",
            Self::CrossSectionalPair => "cross_sectional_pair",
            Self::SqueezeBreakout => "squeeze_breakout",
            Self::SupertrendAtr1x => "supertrend_atr1x",
            Self::RangeGrid => "range_grid",
            Self::Signal1OscillationLadder => "signal1_oscillation_ladder",
            Self::Signal2SqueezeTrend => "signal2_squeeze_trend",
            Self::Signal3DivergenceSniper => "signal3_divergence_sniper",
            Self::SupertrendAtrHalf => "supertrend_atr_half",
            Self::FundingExtremeRevert => "funding_extreme_revert",
            Self::MtfResonance4h1h => "mtf_resonance4h1h",
            Self::RollingVwapBand => "rolling_vwap_band",
            Self::KeltnerBreakout => "keltner_breakout",
            Self::MultiAssetRotation => "multi_asset_rotation",
            Self::IchimokuCloud => "ichimoku_cloud",
            Self::MacdMomentumAccel => "macd_momentum_accel",
            Self::BollingerTrendBreakout => "bollinger_trend_breakout",
            Self::CciExtremeRevert => "cci_extreme_revert",
            Self::WilliamsRReversal => "williams_r_reversal",
            Self::ObvVolumeBreakout => "obv_volume_breakout",
            Self::TurtleAtrBreakout => "turtle_atr_breakout",
            Self::ChandelierAtrTrail => "chandelier_atr_trail",
            Self::ParabolicSarAdx => "parabolic_sar_adx",
            Self::KamaAdaptiveTrend => "kama_adaptive_trend",
            Self::HalfTrendAtr => "half_trend_atr",
            Self::MfiVolumeRevert => "mfi_volume_revert",
            Self::CmfVwapTrend => "cmf_vwap_trend",
            Self::ZScoreMeanRevert => "z_score_mean_revert",
            Self::ConnorsRsi2Pullback => "connors_rsi2_pullback",
            Self::AroonTrendBreakout => "aroon_trend_breakout",
            Self::VortexTrendCross => "vortex_trend_cross",
            Self::FundingCarryTrend => "funding_carry_trend",
        }
    }

    /// 返回引入该家族的轮次编号（1..=5）。
    pub const fn round(self) -> u8 {
        match self {
            Self::EmaTrend
            | Self::DonchianBreakout
            | Self::RsiBollingerRevert
            | Self::AdxRegimeSwitch
            | Self::FundingMomentum => 1,
            Self::CrossSectionalPair
            | Self::SqueezeBreakout
            | Self::SupertrendAtr1x
            | Self::RangeGrid => 2,
            Self::Signal1OscillationLadder
            | Self::Signal2SqueezeTrend
            | Self::Signal3DivergenceSniper
            | Self::SupertrendAtrHalf => 3,
            Self::FundingExtremeRevert
            | Self::MtfResonance4h1h
            | Self::RollingVwapBand
            | Self::KeltnerBreakout
            | Self::MultiAssetRotation
            | Self::IchimokuCloud
            | Self::MacdMomentumAccel
            | Self::BollingerTrendBreakout
            | Self::CciExtremeRevert
            | Self::WilliamsRReversal
            | Self::ObvVolumeBreakout
            | Self::TurtleAtrBreakout => 4,
            Self::ChandelierAtrTrail
            | Self::ParabolicSarAdx
            | Self::KamaAdaptiveTrend
            | Self::HalfTrendAtr
            | Self::MfiVolumeRevert
            | Self::CmfVwapTrend
            | Self::ZScoreMeanRevert
            | Self::ConnorsRsi2Pullback
            | Self::AroonTrendBreakout
            | Self::VortexTrendCross
            | Self::FundingCarryTrend => 5,
        }
    }
}

/// 信号一止盈目标模式。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Signal1TpMode {
    Mid,
    Opposite,
}

/// 资金费率 / 动量家族子模式。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum FundingMomentumMode {
    ExtremeFundingRevert {
        ma_bars: usize,
        short_above_hourly_rate: Decimal,
        long_below_hourly_rate: Decimal,
    },
    RocVolFilter {
        roc_lookback: usize,
        threshold_pct: Decimal,
        vol_window: usize,
        sl_atr: Decimal,
    },
}

/// 36 个家族的强类型参数规格（消除字符串魔法解析）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StrategyParamSpec {
    // R1–R3
    EmaTrend {
        fast: usize,
        slow: usize,
        sl_atr: Decimal,
    },
    DonchianBreakout {
        entry_len: usize,
        exit_len: usize,
        trailing_sl_atr: Decimal,
    },
    RsiBollingerRevert {
        rsi_period: usize,
        rsi_low: f64,
        rsi_high: f64,
        bb_period: usize,
        bb_std: f64,
        sl_atr: Decimal,
    },
    AdxRegimeSwitch {
        adx_threshold: f64,
        donchian_entry: usize,
        donchian_exit: usize,
    },
    FundingMomentum(FundingMomentumMode),
    CrossSectionalPair {
        lookback_bars: usize,
        rebalance_bars: usize,
        side_weight: Decimal,
    },
    SqueezeBreakout {
        bb_period: usize,
        bb_std: f64,
        kc_period: usize,
        kc_mult: f64,
        sl_atr: Decimal,
    },
    SupertrendAtr {
        atr_period: usize,
        multiplier: f64,
        target_atr_pct: Decimal,
        min_lev: Decimal,
        max_lev: Decimal,
        sl_atr: Decimal,
    },
    RangeGrid {
        range_bars: usize,
        edge_pct: f64,
        break_sl_atr: Decimal,
    },
    Signal1OscillationLadder {
        bb_period: usize,
        bb_std: f64,
        oversold: f64,
        overbought: f64,
        touch_lookback: usize,
        adx_max: f64,
        tp_mode: Signal1TpMode,
        sl_atr: Decimal,
        ladder_rungs: u8,
        ladder_step_atr: Decimal,
    },
    Signal2SqueezeTrend {
        squeeze_kc: bool,
        bw_pctile: u8,
        st_period: usize,
        st_mult: f64,
        vol_mult: f64,
        trailing_sl_atr: Decimal,
    },
    Signal3DivergenceSniper {
        pivot_k: usize,
        max_span: usize,
        rsi_low: f64,
        rsi_high: f64,
        exit_rsi50: bool,
        sl_atr: Decimal,
    },
    // R4 (14..=25)
    FundingExtremeRevert {
        ma_bars: usize,
        zscore_entry: f64,
        sl_atr: Decimal,
        tp_atr: Decimal,
    },
    MtfResonance4h1h {
        htf_fast: usize,
        htf_slow: usize,
        ltf_fast: usize,
        ltf_slow: usize,
        adx_min: f64,
        sl_atr: Decimal,
    },
    RollingVwapBand {
        window: usize,
        band_mult: f64,
        adx_max: f64,
        sl_atr: Decimal,
    },
    KeltnerBreakout {
        kc_period: usize,
        kc_mult: f64,
        trailing_sl_atr: Decimal,
    },
    MultiAssetRotation {
        lookback_bars: usize,
        rebalance_bars: usize,
        momentum_floor_pct: Decimal,
        alloc_weight: Decimal,
    },
    IchimokuCloud {
        tenkan: usize,
        kijun: usize,
        senkou_b: usize,
        sl_atr: Decimal,
    },
    MacdMomentumAccel {
        fast: usize,
        slow: usize,
        signal: usize,
        trend_ema: usize,
        sl_atr: Decimal,
    },
    BollingerTrendBreakout {
        bb_period: usize,
        bb_std: f64,
        trend_ema: usize,
        trailing_sl_atr: Decimal,
    },
    CciExtremeRevert {
        cci_period: usize,
        threshold: f64,
        adx_max: f64,
        sl_atr: Decimal,
    },
    WilliamsRReversal {
        period: usize,
        oversold: f64,
        overbought: f64,
        sl_atr: Decimal,
    },
    ObvVolumeBreakout {
        obv_lookback: usize,
        price_lookback: usize,
        sl_atr: Decimal,
    },
    TurtleAtrBreakout {
        entry_len: usize,
        exit_len: usize,
        atr_period: usize,
        sl_atr: Decimal,
        max_lev: Decimal,
    },
    // R5 (26..=36)
    ChandelierAtrTrail {
        period: usize,
        atr_mult: f64,
        trend_ema: usize,
    },
    ParabolicSarAdx {
        af_start: f64,
        af_step: f64,
        af_max: f64,
        adx_min: f64,
        sl_atr: Decimal,
    },
    KamaAdaptiveTrend {
        er_period: usize,
        er_min: f64,
        sl_atr: Decimal,
    },
    HalfTrendAtr {
        amplitude: usize,
        channel_dev: f64,
        sl_atr: Decimal,
    },
    MfiVolumeRevert {
        mfi_period: usize,
        oversold: f64,
        overbought: f64,
        sl_atr: Decimal,
    },
    CmfVwapTrend {
        cmf_period: usize,
        vwap_window: usize,
        cmf_threshold: f64,
        sl_atr: Decimal,
    },
    ZScoreMeanRevert {
        window: usize,
        entry_z: f64,
        exit_z: f64,
        sl_atr: Decimal,
    },
    ConnorsRsi2Pullback {
        trend_ema: usize,
        rsi_low: f64,
        rsi_high: f64,
        exit_ema: usize,
        sl_atr: Decimal,
    },
    AroonTrendBreakout {
        period: usize,
        min_level: f64,
        sl_atr: Decimal,
    },
    VortexTrendCross {
        period: usize,
        adx_min: f64,
        sl_atr: Decimal,
    },
    FundingCarryTrend {
        ma_bars: usize,
        trend_ema: usize,
        max_abs_hourly_rate: Decimal,
        sl_atr: Decimal,
    },
}

/// 单个可回测、可晋升前向模拟试跑的策略候选规格。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KlineStrategyCandidate {
    pub strategy_id: String,
    pub title_zh: String,
    pub family: LabStrategyFamily,
    pub symbols: Vec<String>,
    pub timeframe: KlineTimeframe,
    pub params: StrategyParamSpec,
}

impl KlineStrategyCandidate {
    /// 计算候选策略的确定性参数指纹（`sha256:<64-hex>`），绑定家族、周期、规范化排序币对与全部参数 JSON。
    pub fn compute_params_sha256(&self) -> String {
        let mut syms: Vec<String> = self
            .symbols
            .iter()
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty())
            .collect();
        syms.sort();
        syms.dedup();
        let params_bytes = serde_json::to_vec(&self.params).unwrap_or_default();
        arb_types::compute_sha256_digest(
            b"arb_kline_params_v1:",
            &[
                self.family.as_key().as_bytes(),
                b"|",
                self.timeframe.as_str().as_bytes(),
                b"|",
                syms.join(",").as_bytes(),
                b"|",
                &params_bytes,
            ],
        )
    }

    /// 生成简明的中文参数摘要。
    pub fn param_summary_zh(&self) -> String {
        match &self.params {
            StrategyParamSpec::EmaTrend { fast, slow, sl_atr } => {
                format!("EMA {fast}/{slow} 多空 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::DonchianBreakout { entry_len, exit_len, trailing_sl_atr } => {
                format!("Donchian {entry_len}/{exit_len} 突破 · {trailing_sl_atr}×ATR 移动止损")
            }
            StrategyParamSpec::RsiBollingerRevert { rsi_period, rsi_low, rsi_high, bb_period, bb_std, sl_atr } => {
                format!("RSI({rsi_period}) {rsi_low:.0}/{rsi_high:.0} + BB({bb_period},{bb_std:.1}) · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::AdxRegimeSwitch { adx_threshold, donchian_entry, donchian_exit } => {
                format!("ADX<{adx_threshold:.0} 切震荡 / ≥{adx_threshold:.0} 走 Donchian {donchian_entry}/{donchian_exit}")
            }
            StrategyParamSpec::FundingMomentum(FundingMomentumMode::ExtremeFundingRevert { ma_bars, .. }) => {
                format!("资金费率极端反向({ma_bars}根均值, 空>0.0013%/h, 多<0)")
            }
            StrategyParamSpec::FundingMomentum(FundingMomentumMode::RocVolFilter { roc_lookback, threshold_pct, vol_window, sl_atr }) => {
                format!("ROC{roc_lookback} ±{threshold_pct}% · 波动窗口 {vol_window} · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::CrossSectionalPair { lookback_bars, rebalance_bars, side_weight } => {
                format!("回看 {lookback_bars}h · 每 {rebalance_bars}h 调仓 · 多强空弱各 {:.0}%", *side_weight * dec!(100))
            }
            StrategyParamSpec::SqueezeBreakout { bb_period, bb_std, kc_period, kc_mult, sl_atr } => {
                format!("BB({bb_period},{bb_std:.1})/KC({kc_period},{kc_mult:.1}) 挤压 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::SupertrendAtr { atr_period, multiplier, target_atr_pct, min_lev, max_lev, sl_atr } => {
                format!("ST({atr_period},{multiplier:.1}) · 目标ATR% {target_atr_pct}% · 仓位 {min_lev}x–{max_lev}x · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::RangeGrid { range_bars, edge_pct, break_sl_atr } => {
                format!("{range_bars}根区间 · 边缘{:.0}%入场 · 破位 {break_sl_atr}×ATR 重设", edge_pct * 100.0)
            }
            StrategyParamSpec::Signal1OscillationLadder { bb_period, bb_std, oversold, overbought, touch_lookback, adx_max, tp_mode, sl_atr, ladder_rungs, .. } => {
                let tp = match tp_mode {
                    Signal1TpMode::Mid => "回中轨止盈",
                    Signal1TpMode::Opposite => "对侧轨止盈",
                };
                let mode = if *ladder_rungs > 1 { format!("{ladder_rungs}档铺单") } else { "单笔直入".to_string() };
                format!("BB({bb_period},{bb_std:.1}) 近{touch_lookback}根触轨 + StochRSI {oversold:.0}/{overbought:.0} + ADX<{adx_max:.0} · {tp} · {mode} · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::Signal2SqueezeTrend { squeeze_kc, bw_pctile, st_period, st_mult, vol_mult, trailing_sl_atr } => {
                let sq = if *squeeze_kc { "BB缩进KC".to_string() } else { format!("带宽<{bw_pctile}%分位") };
                format!("{sq} 破轨 + ST({st_period},{st_mult:.1}) + 量>{vol_mult:.1}x · ST反转/{trailing_sl_atr}×ATR 移动止损")
            }
            StrategyParamSpec::Signal3DivergenceSniper { pivot_k, max_span, rsi_low, rsi_high, exit_rsi50, sl_atr } => {
                let ex = if *exit_rsi50 { "RSI50出场" } else { "反向背离出场" };
                format!("摆动k={pivot_k}(滞后{pivot_k}根) · 跨度≤{max_span} · RSI {rsi_low:.0}/{rsi_high:.0} + MACD衰减 · {ex} · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::FundingExtremeRevert { ma_bars, zscore_entry, sl_atr, tp_atr } => {
                format!("费率均值({ma_bars}h) |Z|>{zscore_entry:.1} 反转 · TP {tp_atr}×ATR / SL {sl_atr}×ATR")
            }
            StrategyParamSpec::MtfResonance4h1h { htf_fast, htf_slow, ltf_fast, ltf_slow, adx_min, sl_atr } => {
                format!("4h EMA {htf_fast}/{htf_slow} 定向 + 1h {ltf_fast}/{ltf_slow} ADX>{adx_min:.0} · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::RollingVwapBand { window, band_mult, adx_max, sl_atr } => {
                format!("滚动 VWAP({window}) ±{band_mult:.1}σ · ADX<{adx_max:.0} 回归 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::KeltnerBreakout { kc_period, kc_mult, trailing_sl_atr } => {
                format!("KC({kc_period},{kc_mult:.1}) 突破 · {trailing_sl_atr}×ATR 移动止损")
            }
            StrategyParamSpec::MultiAssetRotation { lookback_bars, rebalance_bars, momentum_floor_pct, alloc_weight } => {
                format!("动量回看 {lookback_bars}h · 每 {rebalance_bars}h 轮动最强(>{momentum_floor_pct}%) · 仓位 {:.0}%", *alloc_weight * dec!(100))
            }
            StrategyParamSpec::IchimokuCloud { tenkan, kijun, senkou_b, sl_atr } => {
                format!("一目均衡({tenkan}/{kijun}/{senkou_b}) 破云金叉 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::MacdMomentumAccel { fast, slow, signal, trend_ema, sl_atr } => {
                format!("MACD({fast},{slow},{signal}) 柱体加速 + EMA{trend_ema} 顺势 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::BollingerTrendBreakout { bb_period, bb_std, trend_ema, trailing_sl_atr } => {
                format!("BB({bb_period},{bb_std:.1}) 顺势破轨 + EMA{trend_ema} · {trailing_sl_atr}×ATR 移动止损")
            }
            StrategyParamSpec::CciExtremeRevert { cci_period, threshold, adx_max, sl_atr } => {
                format!("CCI({cci_period}) ±{threshold:.0} · ADX<{adx_max:.0} 回归 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::WilliamsRReversal { period, oversold, overbought, sl_atr } => {
                format!("Williams %R({period}) {oversold:.0}/{overbought:.0} 反转 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::ObvVolumeBreakout { obv_lookback, price_lookback, sl_atr } => {
                format!("OBV({obv_lookback}) + 价格({price_lookback}) 同步突破 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::TurtleAtrBreakout { entry_len, exit_len, atr_period, sl_atr, max_lev } => {
                format!("海龟 {entry_len}/{exit_len} · ATR({atr_period}) 波动控仓≤{max_lev}x · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::ChandelierAtrTrail { period, atr_mult, trend_ema } => {
                format!("吊灯退出({period},{atr_mult:.1}×ATR) + EMA{trend_ema} 趋势过滤")
            }
            StrategyParamSpec::ParabolicSarAdx { af_start, af_step, af_max, adx_min, sl_atr } => {
                format!("SAR({af_start:.2},{af_step:.2},{af_max:.2}) + ADX>{adx_min:.0} · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::KamaAdaptiveTrend { er_period, er_min, sl_atr } => {
                format!("KAMA(ER={er_period},≥{er_min:.2}) 自适应顺势 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::HalfTrendAtr { amplitude, channel_dev, sl_atr } => {
                format!("HalfTrend(amp={amplitude},dev={channel_dev:.1}) · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::MfiVolumeRevert { mfi_period, oversold, overbought, sl_atr } => {
                format!("MFI({mfi_period}) {oversold:.0}/{overbought:.0} 资金流回归 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::CmfVwapTrend { cmf_period, vwap_window, cmf_threshold, sl_atr } => {
                format!("CMF({cmf_period})±{cmf_threshold:.2} + VWAP({vwap_window}) 顺势 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::ZScoreMeanRevert { window, entry_z, exit_z, sl_atr } => {
                format!("Z-Score({window}) |Z|>{entry_z:.1} 入 / ≤{exit_z:.1} 出 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::ConnorsRsi2Pullback { trend_ema, rsi_low, rsi_high, exit_ema, sl_atr } => {
                format!("EMA{trend_ema} 顺势 + RSI(2) {rsi_low:.0}/{rsi_high:.0} 回调 · EMA{exit_ema} 出场 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::AroonTrendBreakout { period, min_level, sl_atr } => {
                format!("Aroon({period}) >{min_level:.0} 交叉爆发 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::VortexTrendCross { period, adx_min, sl_atr } => {
                format!("Vortex({period}) 交叉 + ADX>{adx_min:.0} · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::FundingCarryTrend { ma_bars, trend_ema, max_abs_hourly_rate, sl_atr } => {
                format!("EMA{trend_ema} 顺势 + 费率({ma_bars}h)≤{:.4}%/h · {sl_atr}×ATR 止损", *max_abs_hourly_rate * dec!(100))
            }
        }
    }
}

/// 6 道硬门槛阈值配置（默认严格对齐第三轮筛选实验室口径，支持部分字段缺省反序列化）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct GateThresholds {
    pub is_ratio_pct: usize,
    pub max_oos_drawdown_pct: Decimal,
    pub max_full_drawdown_pct: Decimal,
    pub min_full_trades: usize,
    pub min_oos_trades: usize,
    pub min_oos_sharpe: Decimal,
    pub max_oos_single_win_share_pct: Decimal,
}

impl Default for GateThresholds {
    fn default() -> Self {
        Self {
            is_ratio_pct: 70,
            max_oos_drawdown_pct: dec!(15.0),
            max_full_drawdown_pct: dec!(25.0),
            min_full_trades: 12,
            min_oos_trades: 4,
            min_oos_sharpe: dec!(0.5),
            max_oos_single_win_share_pct: dec!(60.0),
        }
    }
}

/// 批量回测执行参数配置（支持前端仅传部分覆盖字段，其余自动回落标准默认值）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ScreeningRunConfig {
    pub venue: ExchangeId,
    pub initial_capital_usd: Decimal,
    pub taker_fee_bps: Decimal,
    pub maker_fee_bps: Decimal,
    pub slippage_bps: Decimal,
    pub min_notional_usd: Decimal,
    /// 回测与前向模拟试跑统一硬回撤熔断阈值（默认 `15.0%`，达到后按收盘不利价强平并永久停用）。
    pub max_drawdown_circuit_breaker_pct: Decimal,
    pub split_timestamp_ms: Option<i64>,
    pub gates: GateThresholds,
}

impl Default for ScreeningRunConfig {
    fn default() -> Self {
        Self {
            venue: ExchangeId::Binance,
            initial_capital_usd: dec!(100.0),
            taker_fee_bps: dec!(5.0),
            maker_fee_bps: dec!(2.0),
            slippage_bps: dec!(3.0),
            min_notional_usd: dec!(10.0),
            max_drawdown_circuit_breaker_pct: dec!(15.0),
            split_timestamp_ms: None,
            gates: GateThresholds::default(),
        }
    }
}

impl ScreeningRunConfig {
    /// 强制执行研究初筛防作弊下限：禁止外部传入 0 手续费、0 滑点、关闭回撤熔断或放宽初筛门槛制造假通过。
    pub fn enforce_anti_gaming_floors(&mut self) {
        self.taker_fee_bps = self.taker_fee_bps.max(dec!(5.0));
        self.maker_fee_bps = self.maker_fee_bps.max(dec!(2.0));
        self.slippage_bps = self.slippage_bps.max(dec!(2.0));
        self.min_notional_usd = self.min_notional_usd.max(dec!(10.0));
        self.initial_capital_usd = self.initial_capital_usd.max(dec!(10.0));
        self.max_drawdown_circuit_breaker_pct =
            if self.max_drawdown_circuit_breaker_pct <= Decimal::ZERO {
                dec!(15.0)
            } else {
                self.max_drawdown_circuit_breaker_pct.min(dec!(15.0))
            };
        self.gates.is_ratio_pct = self.gates.is_ratio_pct.clamp(60, 80);
        self.gates.min_full_trades = self.gates.min_full_trades.max(12);
        self.gates.min_oos_trades = self.gates.min_oos_trades.max(4);
        self.gates.min_oos_sharpe = self.gates.min_oos_sharpe.max(dec!(0.5));
        self.gates.max_oos_drawdown_pct = self.gates.max_oos_drawdown_pct.min(dec!(15.0));
        self.gates.max_full_drawdown_pct = self.gates.max_full_drawdown_pct.min(dec!(25.0));
        self.gates.max_oos_single_win_share_pct =
            self.gates.max_oos_single_win_share_pct.min(dec!(60.0));
    }
}

/// 资金曲线采样点（含基准买入持有权益）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EquityCurvePoint {
    pub timestamp_ms: i64,
    pub equity_usd: Decimal,
    pub benchmark_usd: Decimal,
}

/// 单个候选策略完成研究初筛门槛检验后的结果明细。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CandidateScreeningResult {
    pub strategy_id: String,
    pub title_zh: String,
    pub family: LabStrategyFamily,
    pub symbols: Vec<String>,
    pub timeframe: KlineTimeframe,
    pub param_summary_zh: String,
    pub is_return_pct: Decimal,
    pub oos_return_pct: Decimal,
    pub oos_benchmark_return_pct: Decimal,
    pub oos_sharpe: Decimal,
    pub oos_max_drawdown_pct: Decimal,
    pub full_max_drawdown_pct: Decimal,
    pub full_trades: usize,
    pub oos_trades: usize,
    pub oos_max_single_win_share_pct: Option<Decimal>,
    pub gate_results: [bool; 6],
    pub gates_passed: u8,
    pub passed_first_four: bool,
    pub passed_all_six: bool,
    pub total_fees_usd: Decimal,
    pub funding_net_usd: Decimal,
    pub equity_curve: Vec<EquityCurvePoint>,
    pub candidate: KlineStrategyCandidate,
}

/// 单个策略家族横向汇总统计。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FamilyScreeningSummary {
    pub family: LabStrategyFamily,
    pub label_zh: String,
    pub round: u8,
    pub tested_count: usize,
    pub passed_first_four: usize,
    pub passed_all_six: usize,
    pub median_is_return_pct: Decimal,
    pub median_oos_return_pct: Decimal,
}

/// 完整 36 家族研究初筛实验室报告。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScreeningLabReport {
    pub run_id: String,
    pub venue: ExchangeId,
    pub lookback_days: u32,
    pub created_at_ms: i64,
    pub is_split_timestamp_ms: i64,
    pub total_candidates: usize,
    pub funnel_counts: [usize; 7],
    pub family_summaries: Vec<FamilyScreeningSummary>,
    pub leaderboard: Vec<CandidateScreeningResult>,
    pub config: ScreeningRunConfig,
    /// 初筛分级标签（固定为 `"preliminary_research_only"`，不可作为实盘准入依据）。
    #[serde(default = "default_screening_tier")]
    pub screening_tier: String,
    /// 本轮多重检验搜索候选总数。
    #[serde(default)]
    pub multiple_testing_trials: usize,
    /// 基于候选总数计算的 Bonferroni/极限夏普参考门槛 `sqrt(2 * ln(N))`。
    #[serde(default)]
    pub bonferroni_min_oos_sharpe: Decimal,
}

fn default_screening_tier() -> String {
    "preliminary_research_only".to_string()
}

/// 模拟试跑中的虚拟持仓腿。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrialVirtualPosition {
    pub symbol: String,
    /// `+1` 多头，`-1` 空头。
    pub direction: i8,
    pub quantity: Decimal,
    pub entry_price: Decimal,
    pub last_price: Decimal,
    pub notional_usd: Decimal,
    pub stop_price: Option<Decimal>,
    pub take_profit_price: Option<Decimal>,
    pub trailing_atr_mult: Option<Decimal>,
    /// 开仓时刻 ATR 绝对值（用于移动止损精确棘轮；存量行缺省时自动按 `0` 回退）。
    #[serde(default)]
    pub entry_atr: Decimal,
    pub peak_fav_price: Decimal,
    pub opened_at_ms: i64,
    pub opened_bar_close_ms: i64,
    pub ladder_filled_rungs: u8,
    /// 待成交的阶梯补仓挂单队列 `(trigger_price, quantity)`，与回测 `SimBook` 同源。
    #[serde(default)]
    pub ladder_pending: Vec<(Decimal, Decimal)>,
    /// 该笔持仓在开仓及阶梯补仓阶段累计已支付的开仓手续费（USD），平仓结转 `TrialTradeRecord` 时与平仓手续费合并计入单笔完整 `fee_usd` 与 `net_pnl_usd`。
    #[serde(default)]
    pub entry_fee_usd: Decimal,
    pub unrealized_pnl_usd: Decimal,
}

/// K线信号策略执行模式（默认 `Paper` 保障存量账本无损兼容）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KlineExecutionMode {
    #[default]
    Paper,
    Live,
}

/// 实盘委托执行审计记录（包含三态确定性与交易所真实订单号）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KlineLiveOrderRecord {
    pub timestamp_ms: i64,
    pub client_order_id: String,
    pub exchange_order_id: Option<String>,
    pub symbol: String,
    pub side: String,
    pub reduce_only: bool,
    pub requested_qty: Decimal,
    pub filled_qty: Decimal,
    pub avg_fill_price: Decimal,
    pub fee_usd: Decimal,
    pub certainty: String,
    pub reason: String,
    pub error: Option<String>,
}

/// 单笔试跑或实盘平仓成交审计记录。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrialTradeRecord {
    pub trade_id: String,
    pub symbol: String,
    pub direction: i8,
    pub entry_price: Decimal,
    pub exit_price: Decimal,
    pub quantity: Decimal,
    pub notional_usd: Decimal,
    pub gross_pnl_usd: Decimal,
    pub fee_usd: Decimal,
    pub net_pnl_usd: Decimal,
    pub opened_at_ms: i64,
    pub closed_at_ms: i64,
    pub exit_reason: String,
    #[serde(default)]
    pub exchange_order_id: Option<String>,
}

fn default_trial_maker_fee_bps() -> Decimal {
    dec!(2.0)
}

fn default_trial_slippage_bps() -> Decimal {
    dec!(3.0)
}

fn default_trial_min_notional_usd() -> Decimal {
    dec!(10.0)
}

/// 待在下一根已闭合 K 线开盘价执行的挂起开仓意图（与回测 `pending_entry` 严格同源）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PendingTrialEntry {
    pub entry_dir: i8,
    pub leverage_frac: Decimal,
    pub stop_price: Option<Decimal>,
    pub take_profit_price: Option<Decimal>,
    pub trailing_atr_mult: Option<Decimal>,
    pub atr_val: Decimal,
}

/// 单组模拟试跑或只读历史实盘独立账本（回撤 `>= max_drawdown_circuit_breaker_pct` 自动强平并熔断冻结）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KlineTrialLedgerState {
    pub strategy_id: String,
    pub title_zh: String,
    pub family: LabStrategyFamily,
    pub venue: ExchangeId,
    pub symbols: Vec<String>,
    pub timeframe: KlineTimeframe,
    /// `"preliminary_tier_a"` / `"preliminary_tier_b"` / `"promoted"`（历史数据可能含 `"passed_6_gates"` / `"passed_5_gates"` / `"live"`）。
    pub gate_tier: String,
    #[serde(default)]
    pub execution_mode: KlineExecutionMode,
    #[serde(default)]
    pub account_id: Option<String>,
    #[serde(default)]
    pub account_label: Option<String>,
    #[serde(default)]
    pub ambiguous_quarantined: bool,
    #[serde(default)]
    pub last_live_error: Option<String>,
    #[serde(default)]
    pub recent_live_orders: Vec<KlineLiveOrderRecord>,
    /// 用户自定义策略显示名（为空时按标题与执行模式自动派生）。
    #[serde(default)]
    pub custom_name: Option<String>,
    /// 只平不开收敛模式开关：开启后拒绝新开仓信号，但继续执行止盈/止损/信号平仓与回撤熔断。
    #[serde(default)]
    pub pause_new_orders: bool,
    /// 实盘阶段标记（`false` = 金丝雀 `canary_live`，`true` = 正式实盘 `production_live`）。
    #[serde(default)]
    pub is_production_stage: bool,
    pub enabled: bool,
    pub circuit_broken: bool,
    pub circuit_break_reason: Option<String>,
    pub circuit_broken_at_ms: Option<i64>,
    pub initial_capital_usd: Decimal,
    pub taker_fee_bps: Decimal,
    #[serde(default = "default_trial_maker_fee_bps")]
    pub maker_fee_bps: Decimal,
    #[serde(default = "default_trial_slippage_bps")]
    pub slippage_bps: Decimal,
    #[serde(default = "default_trial_min_notional_usd")]
    pub min_notional_usd: Decimal,
    pub max_drawdown_circuit_breaker_pct: Decimal,
    pub realized_pnl_usd: Decimal,
    pub fees_paid_usd: Decimal,
    pub funding_net_usd: Decimal,
    pub unrealized_pnl_usd: Decimal,
    pub equity_usd: Decimal,
    pub peak_equity_usd: Decimal,
    pub current_drawdown_pct: Decimal,
    pub max_drawdown_pct: Decimal,
    pub trades_count: u64,
    pub winning_trades_count: u64,
    pub last_evaluated_bar_close_ms: i64,
    pub last_funding_accrued_ms: i64,
    pub last_synced_at_ms: i64,
    pub deployed_at_ms: i64,
    pub latest_indicator_summary: String,
    pub positions: Vec<TrialVirtualPosition>,
    pub recent_trades: Vec<TrialTradeRecord>,
    pub param_summary_zh: String,
    pub candidate: KlineStrategyCandidate,
    /// `t` 收盘产生的挂起平仓意图，在下一根 `t+1` 开盘价成交（与回测严格同源）。
    #[serde(default)]
    pub pending_exit: bool,
    /// `t` 收盘产生的挂起开仓意图，在下一根 `t+1` 开盘价成交（与回测严格同源）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_entry: Option<PendingTrialEntry>,
    /// 跨币种强弱配对挂起调仓目标 `(long_symbol, short_symbol)`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_pair_rebalance: Option<(String, String)>,
    /// 多币种动态轮动挂起调仓目标。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_rotation_target: Option<Option<String>>,
    /// 已处理的闭合 K 线计数（用于跨周期调仓节奏与回测对齐）。
    #[serde(default)]
    pub bars_processed_count: usize,
}

impl KlineTrialLedgerState {
    /// 基于策略候选规格创建一个全新的 100 USDT 独立模拟盘账本。
    pub fn new_paper_ledger(
        candidate: KlineStrategyCandidate,
        gate_tier: &str,
        venue: ExchangeId,
        now_ms: i64,
    ) -> Self {
        let param_summary_zh = candidate.param_summary_zh();
        Self {
            strategy_id: candidate.strategy_id.clone(),
            title_zh: candidate.title_zh.clone(),
            family: candidate.family,
            venue,
            symbols: candidate.symbols.clone(),
            timeframe: candidate.timeframe,
            gate_tier: gate_tier.to_string(),
            execution_mode: KlineExecutionMode::Paper,
            account_id: None,
            account_label: None,
            ambiguous_quarantined: false,
            last_live_error: None,
            recent_live_orders: Vec::new(),
            custom_name: None,
            pause_new_orders: false,
            is_production_stage: false,
            enabled: true,
            circuit_broken: false,
            circuit_break_reason: None,
            circuit_broken_at_ms: None,
            initial_capital_usd: dec!(100),
            taker_fee_bps: dec!(5.0),
            maker_fee_bps: default_trial_maker_fee_bps(),
            slippage_bps: default_trial_slippage_bps(),
            min_notional_usd: default_trial_min_notional_usd(),
            max_drawdown_circuit_breaker_pct: dec!(15.0),
            realized_pnl_usd: Decimal::ZERO,
            fees_paid_usd: Decimal::ZERO,
            funding_net_usd: Decimal::ZERO,
            unrealized_pnl_usd: Decimal::ZERO,
            equity_usd: dec!(100),
            peak_equity_usd: dec!(100),
            current_drawdown_pct: Decimal::ZERO,
            max_drawdown_pct: Decimal::ZERO,
            trades_count: 0,
            winning_trades_count: 0,
            last_evaluated_bar_close_ms: 0,
            last_funding_accrued_ms: now_ms,
            last_synced_at_ms: now_ms,
            deployed_at_ms: now_ms,
            latest_indicator_summary: "等待 Binance K 线预热...".to_string(),
            positions: Vec::new(),
            recent_trades: Vec::new(),
            param_summary_zh,
            candidate,
            pending_exit: false,
            pending_entry: None,
            pending_pair_rebalance: None,
            pending_rotation_target: None,
            bars_processed_count: 0,
        }
    }

    /// 强制执行模拟试跑与回测一致的防作弊成本底线与回撤硬熔断上限（taker >= 5.0bps、maker >= 2.0bps、滑点 >= 2.0bps、min_notional >= 10 USDT、回撤熔断 <= 15%）。
    pub fn enforce_paper_cost_floors(&mut self) {
        self.taker_fee_bps = self.taker_fee_bps.max(dec!(5.0));
        self.maker_fee_bps = self.maker_fee_bps.max(dec!(2.0));
        self.slippage_bps = self.slippage_bps.max(dec!(2.0));
        self.min_notional_usd = self.min_notional_usd.max(dec!(10.0));
        self.max_drawdown_circuit_breaker_pct =
            if self.max_drawdown_circuit_breaker_pct <= Decimal::ZERO {
                dec!(15.0)
            } else {
                self.max_drawdown_circuit_breaker_pct.min(dec!(15.0))
            };
    }

    /// 返回扣除显式手续费与资金费率后的净已实现盈亏（保留 4 位小数）。
    pub fn net_realized_pnl_usd(&self) -> Decimal {
        (self.realized_pnl_usd - self.fees_paid_usd + self.funding_net_usd).round_dp(4)
    }

    /// 返回面向策略列表与运行看板的统一展示名称。
    pub fn display_name(&self) -> String {
        if let Some(custom) = self.custom_name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            return custom.to_string();
        }
        match self.execution_mode {
            KlineExecutionMode::Live => {
                format!("{} [历史旧 K 线账本 · 只读归档]", self.title_zh)
            }
            KlineExecutionMode::Paper => format!("{} [模拟试跑]", self.title_zh),
        }
    }

    /// 严格复式记账恒等式刷新账户权益与回撤指标（与回测 `SimBook` 统一 8 位小数精度）。
    pub fn recompute_equity_and_drawdown(&mut self) {
        self.unrealized_pnl_usd = self
            .positions
            .iter()
            .map(|p| p.unrealized_pnl_usd)
            .fold(Decimal::ZERO, |acc, v| acc + v)
            .round_dp(8);
        let raw_equity = self.initial_capital_usd
            + self.realized_pnl_usd
            - self.fees_paid_usd
            + self.funding_net_usd
            + self.unrealized_pnl_usd;
        self.equity_usd = raw_equity.max(Decimal::ZERO).round_dp(8);
        if self.equity_usd > self.peak_equity_usd {
            self.peak_equity_usd = self.equity_usd;
        }
        if self.peak_equity_usd > Decimal::ZERO {
            let dd = ((self.peak_equity_usd - self.equity_usd) / self.peak_equity_usd) * dec!(100);
            self.current_drawdown_pct = dd.max(Decimal::ZERO).round_dp(4);
            if self.current_drawdown_pct > self.max_drawdown_pct {
                self.max_drawdown_pct = self.current_drawdown_pct;
            }
        }
    }
}
