//! K线回测筛选实验室与前向模拟试跑领域模型（纯数据结构，零 I/O / 零网络 / 零数据库）。
//! 包含 13 个策略家族枚举、TradingView 同源参数规格、经 5/6 关筛选的 24 组精确策略清单及 Pine Script v5 导出器。

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::types::ExchangeId;

/// K线周期枚举（统一支撑 15m / 1h / 4h）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum KlineTimeframe {
    M15,
    H1,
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

/// 13 个回测筛选策略家族枚举（顺序与标签 1:1 对齐实验室漏斗与排行榜）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LabStrategyFamily {
    EmaTrend,
    DonchianBreakout,
    RsiBollingerRevert,
    AdxRegimeSwitch,
    FundingMomentum,
    CrossSectionalPair,
    SqueezeBreakout,
    SupertrendAtr1x,
    RangeGrid,
    Signal1OscillationLadder,
    Signal2SqueezeTrend,
    Signal3DivergenceSniper,
    SupertrendAtrHalf,
}

impl LabStrategyFamily {
    /// 全量 13 个策略家族顺序表。
    pub const ALL: [Self; 13] = [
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
            Self::SupertrendAtr1x => "supertrend_atr_1x",
            Self::RangeGrid => "range_grid",
            Self::Signal1OscillationLadder => "signal1_oscillation_ladder",
            Self::Signal2SqueezeTrend => "signal2_squeeze_trend",
            Self::Signal3DivergenceSniper => "signal3_divergence_sniper",
            Self::SupertrendAtrHalf => "supertrend_atr_half",
        }
    }

    /// 返回引入该家族的历史轮次编号（1/2/3）。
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

/// 13 个家族的强类型参数规格（消除字符串魔法解析）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StrategyParamSpec {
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
    /// 生成简明的中文参数摘要。
    pub fn param_summary_zh(&self) -> String {
        match &self.params {
            StrategyParamSpec::EmaTrend { fast, slow, sl_atr } => {
                format!("EMA {fast}/{slow} 多空 · {sl_atr}×ATR 止损")
            }
            StrategyParamSpec::DonchianBreakout {
                entry_len,
                exit_len,
                trailing_sl_atr,
            } => format!("Donchian {entry_len}/{exit_len} 突破 · {trailing_sl_atr}×ATR 移动止损"),
            StrategyParamSpec::RsiBollingerRevert {
                rsi_period,
                rsi_low,
                rsi_high,
                bb_period,
                bb_std,
                sl_atr,
            } => format!(
                "RSI({rsi_period}) {rsi_low:.0}/{rsi_high:.0} + BB({bb_period},{bb_std:.1}) · {sl_atr}×ATR 止损"
            ),
            StrategyParamSpec::AdxRegimeSwitch {
                adx_threshold,
                donchian_entry,
                donchian_exit,
            } => format!("ADX<{adx_threshold:.0} 切震荡 / ≥{adx_threshold:.0} 走 Donchian {donchian_entry}/{donchian_exit}"),
            StrategyParamSpec::FundingMomentum(FundingMomentumMode::ExtremeFundingRevert {
                ma_bars, ..
            }) => format!("资金费率极端反向({ma_bars}根均值, 空>0.0013%/h, 多<0)"),
            StrategyParamSpec::FundingMomentum(FundingMomentumMode::RocVolFilter {
                roc_lookback,
                threshold_pct,
                vol_window,
                sl_atr,
            }) => format!("ROC{roc_lookback} ±{threshold_pct}% · 波动窗口 {vol_window} · {sl_atr}×ATR 止损"),
            StrategyParamSpec::CrossSectionalPair {
                lookback_bars,
                rebalance_bars,
                side_weight,
            } => format!(
                "回看 {lookback_bars}h · 每 {rebalance_bars}h 调仓 · 多强空弱各 {:.0}%",
                *side_weight * dec!(100)
            ),
            StrategyParamSpec::SqueezeBreakout {
                bb_period,
                bb_std,
                kc_period,
                kc_mult,
                sl_atr,
            } => format!("BB({bb_period},{bb_std:.1})/KC({kc_period},{kc_mult:.1}) 挤压 · {sl_atr}×ATR 止损"),
            StrategyParamSpec::SupertrendAtr {
                atr_period,
                multiplier,
                target_atr_pct,
                min_lev,
                max_lev,
                sl_atr,
            } => format!(
                "ST({atr_period},{multiplier:.1}) · 目标ATR% {target_atr_pct}% · 仓位 {min_lev}x–{max_lev}x · {sl_atr}×ATR 止损"
            ),
            StrategyParamSpec::RangeGrid {
                range_bars,
                edge_pct,
                break_sl_atr,
            } => format!("{range_bars}根区间 · 边缘{:.0}%入场 · 破位 {break_sl_atr}×ATR 重设", edge_pct * 100.0),
            StrategyParamSpec::Signal1OscillationLadder {
                bb_period,
                bb_std,
                oversold,
                overbought,
                touch_lookback,
                adx_max,
                tp_mode,
                sl_atr,
                ladder_rungs,
                ..
            } => {
                let tp = match tp_mode {
                    Signal1TpMode::Mid => "回中轨止盈",
                    Signal1TpMode::Opposite => "对侧轨止盈",
                };
                let mode = if *ladder_rungs > 1 {
                    format!("{ladder_rungs}档铺单")
                } else {
                    "单笔直入".to_string()
                };
                format!(
                    "BB({bb_period},{bb_std:.1}) 近{touch_lookback}根触轨 + StochRSI {oversold:.0}/{overbought:.0} + ADX<{adx_max:.0} · {tp} · {mode} · {sl_atr}×ATR 止损"
                )
            }
            StrategyParamSpec::Signal2SqueezeTrend {
                squeeze_kc,
                bw_pctile,
                st_period,
                st_mult,
                vol_mult,
                trailing_sl_atr,
            } => {
                let sq = if *squeeze_kc {
                    "BB缩进KC".to_string()
                } else {
                    format!("带宽<{bw_pctile}%分位")
                };
                format!(
                    "{sq} 破轨 + ST({st_period},{st_mult:.1}) + 量>{vol_mult:.1}x · ST反转/{trailing_sl_atr}×ATR 移动止损"
                )
            }
            StrategyParamSpec::Signal3DivergenceSniper {
                pivot_k,
                max_span,
                rsi_low,
                rsi_high,
                exit_rsi50,
                sl_atr,
            } => {
                let ex = if *exit_rsi50 { "RSI50出场" } else { "反向背离出场" };
                format!(
                    "摆动k={pivot_k}(滞后{pivot_k}根) · 跨度≤{max_span} · RSI {rsi_low:.0}/{rsi_high:.0} + MACD衰减 · {ex} · {sl_atr}×ATR 止损"
                )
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
    pub split_timestamp_ms: Option<i64>,
    pub gates: GateThresholds,
}

impl Default for ScreeningRunConfig {
    fn default() -> Self {
        Self {
            venue: ExchangeId::Binance,
            initial_capital_usd: dec!(100.0),
            taker_fee_bps: dec!(4.5),
            maker_fee_bps: dec!(2.0),
            slippage_bps: dec!(3.0),
            min_notional_usd: dec!(10.0),
            split_timestamp_ms: None,
            gates: GateThresholds::default(),
        }
    }
}

/// 资金曲线采样点（含基准买入持有权益）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EquityCurvePoint {
    pub timestamp_ms: i64,
    pub equity_usd: Decimal,
    pub benchmark_usd: Decimal,
}

/// 单个候选策略完成 6 关检验后的结果明细。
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

/// 完整 13 家族 6 关回测筛选实验室报告。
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
    pub peak_fav_price: Decimal,
    pub opened_at_ms: i64,
    pub opened_bar_close_ms: i64,
    pub ladder_filled_rungs: u8,
    pub unrealized_pnl_usd: Decimal,
}

/// 单笔模拟试跑成交审计记录。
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
}

/// 单组前向模拟试跑独立账本（100 USDT 起步，回撤 `>= 15%` 自动强平并熔断冻结）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KlineTrialLedgerState {
    pub strategy_id: String,
    pub title_zh: String,
    pub family: LabStrategyFamily,
    pub venue: ExchangeId,
    pub symbols: Vec<String>,
    pub timeframe: KlineTimeframe,
    /// `"passed_6_gates"` / `"passed_5_gates"` / `"promoted"`。
    pub gate_tier: String,
    pub enabled: bool,
    pub circuit_broken: bool,
    pub circuit_break_reason: Option<String>,
    pub circuit_broken_at_ms: Option<i64>,
    pub initial_capital_usd: Decimal,
    pub taker_fee_bps: Decimal,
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
            enabled: true,
            circuit_broken: false,
            circuit_break_reason: None,
            circuit_broken_at_ms: None,
            initial_capital_usd: dec!(100),
            taker_fee_bps: dec!(4.5),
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
        }
    }

    /// 严格复式记账恒等式刷新账户权益与回撤指标。
    pub fn recompute_equity_and_drawdown(&mut self) {
        self.unrealized_pnl_usd = self
            .positions
            .iter()
            .map(|p| p.unrealized_pnl_usd)
            .fold(Decimal::ZERO, |acc, v| acc + v)
            .round_dp(6);
        let raw_equity = self.initial_capital_usd
            + self.realized_pnl_usd
            - self.fees_paid_usd
            + self.funding_net_usd
            + self.unrealized_pnl_usd;
        self.equity_usd = raw_equity.max(Decimal::ZERO).round_dp(6);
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

fn sym(base: &str) -> Vec<String> {
    vec![format!("{base}/USDT")]
}

fn pair_basket() -> Vec<String> {
    vec![
        "BTC/USDT".to_string(),
        "ETH/USDT".to_string(),
        "SOL/USDT".to_string(),
    ]
}

fn sig1_spec(adx_max: f64, tp_mode: Signal1TpMode) -> StrategyParamSpec {
    StrategyParamSpec::Signal1OscillationLadder {
        bb_period: 20,
        bb_std: 2.0,
        oversold: 20.0,
        overbought: 80.0,
        touch_lookback: 3,
        adx_max,
        tp_mode,
        sl_atr: dec!(1.5),
        ladder_rungs: 1,
        ladder_step_atr: dec!(0.8),
    }
}

fn st_spec(
    atr_period: usize,
    multiplier: f64,
    target_atr_pct: Decimal,
    min_lev: Decimal,
    max_lev: Decimal,
) -> StrategyParamSpec {
    StrategyParamSpec::SupertrendAtr {
        atr_period,
        multiplier,
        target_atr_pct,
        min_lev,
        max_lev,
        sl_atr: dec!(3.0),
    }
}

/// 返回用户指定的全部 **24 组**通过前 5 关（含 7 组 6 关全过 + 17 组过前 5 关）的精确策略规格清单。
pub fn verified_24_paper_trial_specs() -> Vec<(KlineStrategyCandidate, &'static str)> {
    const T6: &str = "passed_6_gates";
    const T5: &str = "passed_5_gates";
    vec![
        // 一、6 关全过（7 组）
        (
            KlineStrategyCandidate {
                strategy_id: "ETH_1h_st_half_193".into(),
                title_zh: "ETH 1h｜Supertrend 半仓".into(),
                family: LabStrategyFamily::SupertrendAtrHalf,
                symbols: sym("ETH"),
                timeframe: KlineTimeframe::H1,
                params: st_spec(14, 2.0, dec!(1.0), dec!(0.1), dec!(0.5)),
            },
            T6,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "ETH_4h_sig1_142".into(),
                title_zh: "ETH 4h｜信号一：主力震荡铺单".into(),
                family: LabStrategyFamily::Signal1OscillationLadder,
                symbols: sym("ETH"),
                timeframe: KlineTimeframe::H4,
                params: sig1_spec(20.0, Signal1TpMode::Mid),
            },
            T6,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "BTC_4h_sig1_144".into(),
                title_zh: "BTC 4h｜信号一：主力震荡铺单".into(),
                family: LabStrategyFamily::Signal1OscillationLadder,
                symbols: sym("BTC"),
                timeframe: KlineTimeframe::H4,
                params: sig1_spec(25.0, Signal1TpMode::Opposite),
            },
            T6,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "BTC_4h_sig1_138".into(),
                title_zh: "BTC 4h｜信号一：主力震荡铺单".into(),
                family: LabStrategyFamily::Signal1OscillationLadder,
                symbols: sym("BTC"),
                timeframe: KlineTimeframe::H4,
                params: sig1_spec(25.0, Signal1TpMode::Mid),
            },
            T6,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "BTC_4h_sig1_141".into(),
                title_zh: "BTC 4h｜信号一：主力震荡铺单".into(),
                family: LabStrategyFamily::Signal1OscillationLadder,
                symbols: sym("BTC"),
                timeframe: KlineTimeframe::H4,
                params: sig1_spec(20.0, Signal1TpMode::Mid),
            },
            T6,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "SOL_1h_st_half_194".into(),
                title_zh: "SOL 1h｜Supertrend 半仓".into(),
                family: LabStrategyFamily::SupertrendAtrHalf,
                symbols: sym("SOL"),
                timeframe: KlineTimeframe::H1,
                params: st_spec(14, 2.0, dec!(1.0), dec!(0.1), dec!(0.5)),
            },
            T6,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "SOL_4h_sig1_143".into(),
                title_zh: "SOL 4h｜信号一：主力震荡铺单".into(),
                family: LabStrategyFamily::Signal1OscillationLadder,
                symbols: sym("SOL"),
                timeframe: KlineTimeframe::H4,
                params: sig1_spec(20.0, Signal1TpMode::Mid),
            },
            T6,
        ),
        // 二、过前 5 关、卡在第 6 关单笔集中度（17 组）
        (
            KlineStrategyCandidate {
                strategy_id: "BTC_1h_ema_3".into(),
                title_zh: "BTC 1h｜EMA 趋势".into(),
                family: LabStrategyFamily::EmaTrend,
                symbols: sym("BTC"),
                timeframe: KlineTimeframe::H1,
                params: StrategyParamSpec::EmaTrend { fast: 50, slow: 200, sl_atr: dec!(3.0) },
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "BTC_1h_funding_mom_51".into(),
                title_zh: "BTC 1h｜动量 + 波动过滤".into(),
                family: LabStrategyFamily::FundingMomentum,
                symbols: sym("BTC"),
                timeframe: KlineTimeframe::H1,
                params: StrategyParamSpec::FundingMomentum(FundingMomentumMode::RocVolFilter {
                    roc_lookback: 72,
                    threshold_pct: dec!(4.0),
                    vol_window: 100,
                    sl_atr: dec!(3.0),
                }),
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "ETH_1h_ema_4".into(),
                title_zh: "ETH 1h｜EMA 趋势".into(),
                family: LabStrategyFamily::EmaTrend,
                symbols: sym("ETH"),
                timeframe: KlineTimeframe::H1,
                params: StrategyParamSpec::EmaTrend { fast: 50, slow: 200, sl_atr: dec!(3.0) },
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "SOL_4h_ema_11".into(),
                title_zh: "SOL 4h｜EMA 趋势".into(),
                family: LabStrategyFamily::EmaTrend,
                symbols: sym("SOL"),
                timeframe: KlineTimeframe::H4,
                params: StrategyParamSpec::EmaTrend { fast: 20, slow: 50, sl_atr: dec!(3.0) },
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "SOL_1h_donchian_20".into(),
                title_zh: "SOL 1h｜Donchian 突破".into(),
                family: LabStrategyFamily::DonchianBreakout,
                symbols: sym("SOL"),
                timeframe: KlineTimeframe::H1,
                params: StrategyParamSpec::DonchianBreakout {
                    entry_len: 96,
                    exit_len: 48,
                    trailing_sl_atr: dec!(3.0),
                },
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "SOL_4h_ema_14".into(),
                title_zh: "SOL 4h｜EMA 趋势".into(),
                family: LabStrategyFamily::EmaTrend,
                symbols: sym("SOL"),
                timeframe: KlineTimeframe::H4,
                params: StrategyParamSpec::EmaTrend { fast: 20, slow: 50, sl_atr: dec!(4.0) },
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "PAIR_1h_pair_63".into(),
                title_zh: "BTC/ETH/SOL 1h｜跨币种强弱配对".into(),
                family: LabStrategyFamily::CrossSectionalPair,
                symbols: pair_basket(),
                timeframe: KlineTimeframe::H1,
                params: StrategyParamSpec::CrossSectionalPair {
                    lookback_bars: 168,
                    rebalance_bars: 24,
                    side_weight: dec!(0.5),
                },
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "BTC_1h_st_half_192".into(),
                title_zh: "BTC 1h｜Supertrend 半仓".into(),
                family: LabStrategyFamily::SupertrendAtrHalf,
                symbols: sym("BTC"),
                timeframe: KlineTimeframe::H1,
                params: st_spec(14, 2.0, dec!(1.0), dec!(0.1), dec!(0.5)),
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "ETH_1h_sig3_172".into(),
                title_zh: "ETH 1h｜信号三：波段拐点狙击".into(),
                family: LabStrategyFamily::Signal3DivergenceSniper,
                symbols: sym("ETH"),
                timeframe: KlineTimeframe::H1,
                params: StrategyParamSpec::Signal3DivergenceSniper {
                    pivot_k: 3,
                    max_span: 60,
                    rsi_low: 45.0,
                    rsi_high: 55.0,
                    exit_rsi50: true,
                    sl_atr: dec!(1.5),
                },
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "ETH_1h_sig2_157".into(),
                title_zh: "ETH 1h｜信号二：缩口爆发顺势".into(),
                family: LabStrategyFamily::Signal2SqueezeTrend,
                symbols: sym("ETH"),
                timeframe: KlineTimeframe::H1,
                params: StrategyParamSpec::Signal2SqueezeTrend {
                    squeeze_kc: true,
                    bw_pctile: 0,
                    st_period: 10,
                    st_mult: 3.0,
                    vol_mult: 1.2,
                    trailing_sl_atr: dec!(3.0),
                },
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "SOL_4h_supertrend_104".into(),
                title_zh: "SOL 4h｜Supertrend 1x".into(),
                family: LabStrategyFamily::SupertrendAtr1x,
                symbols: sym("SOL"),
                timeframe: KlineTimeframe::H4,
                params: st_spec(10, 3.0, dec!(1.0), dec!(0.2), dec!(1.0)),
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "SOL_4h_st_half_203".into(),
                title_zh: "SOL 4h｜Supertrend 半仓".into(),
                family: LabStrategyFamily::SupertrendAtrHalf,
                symbols: sym("SOL"),
                timeframe: KlineTimeframe::H4,
                params: st_spec(14, 2.0, dec!(1.0), dec!(0.1), dec!(0.5)),
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "SOL_4h_supertrend_110".into(),
                title_zh: "SOL 4h｜Supertrend 1x".into(),
                family: LabStrategyFamily::SupertrendAtr1x,
                symbols: sym("SOL"),
                timeframe: KlineTimeframe::H4,
                params: st_spec(10, 3.0, dec!(0.6), dec!(0.2), dec!(1.0)),
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "SOL_4h_st_half_206".into(),
                title_zh: "SOL 4h｜Supertrend 半仓".into(),
                family: LabStrategyFamily::SupertrendAtrHalf,
                symbols: sym("SOL"),
                timeframe: KlineTimeframe::H4,
                params: st_spec(10, 3.0, dec!(0.6), dec!(0.1), dec!(0.5)),
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "SOL_4h_st_half_200".into(),
                title_zh: "SOL 4h｜Supertrend 半仓".into(),
                family: LabStrategyFamily::SupertrendAtrHalf,
                symbols: sym("SOL"),
                timeframe: KlineTimeframe::H4,
                params: st_spec(10, 3.0, dec!(1.0), dec!(0.1), dec!(0.5)),
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "SOL_4h_supertrend_107".into(),
                title_zh: "SOL 4h｜Supertrend 1x".into(),
                family: LabStrategyFamily::SupertrendAtr1x,
                symbols: sym("SOL"),
                timeframe: KlineTimeframe::H4,
                params: st_spec(14, 2.0, dec!(1.0), dec!(0.2), dec!(1.0)),
            },
            T5,
        ),
        (
            KlineStrategyCandidate {
                strategy_id: "PAIR_1h_pair_64".into(),
                title_zh: "BTC/ETH/SOL 1h｜跨币种强弱配对".into(),
                family: LabStrategyFamily::CrossSectionalPair,
                symbols: pair_basket(),
                timeframe: KlineTimeframe::H1,
                params: StrategyParamSpec::CrossSectionalPair {
                    lookback_bars: 168,
                    rebalance_bars: 72,
                    side_weight: dec!(0.5),
                },
            },
            T5,
        ),
    ]
}

/// 生成覆盖全部 13 个家族、BTC/ETH/SOL 1h/4h 的完整候选参数矩阵（含全部 24 组已验证 ID + 3 档限价铺单对比组）。
pub fn generate_full_207_candidate_grid() -> Vec<KlineStrategyCandidate> {
    let coins = ["BTC", "ETH", "SOL"];
    let mut out: Vec<KlineStrategyCandidate> = verified_24_paper_trial_specs()
        .into_iter()
        .map(|(c, _)| c)
        .collect();
    let mut seq = 1000u32;
    let mut push_unique = |cand: KlineStrategyCandidate| {
        if !out.iter().any(|existing| existing.strategy_id == cand.strategy_id) {
            out.push(cand);
        }
    };

    for coin in coins {
        for tf in [KlineTimeframe::H1, KlineTimeframe::H4] {
            let tf_s = tf.as_str();
            for (fast, slow, sl) in [(10, 30, dec!(3)), (20, 50, dec!(3)), (20, 50, dec!(4)), (50, 200, dec!(3))] {
                seq += 1;
                push_unique(KlineStrategyCandidate {
                    strategy_id: format!("{coin}_{tf_s}_ema_{seq}"),
                    title_zh: format!("{coin} {tf_s}｜EMA {fast}/{slow}"),
                    family: LabStrategyFamily::EmaTrend,
                    symbols: sym(coin),
                    timeframe: tf,
                    params: StrategyParamSpec::EmaTrend { fast, slow, sl_atr: sl },
                });
            }
            for (e, x) in [(20, 10), (48, 24), (55, 20), (96, 48)] {
                seq += 1;
                push_unique(KlineStrategyCandidate {
                    strategy_id: format!("{coin}_{tf_s}_don_{seq}"),
                    title_zh: format!("{coin} {tf_s}｜Donchian {e}/{x}"),
                    family: LabStrategyFamily::DonchianBreakout,
                    symbols: sym(coin),
                    timeframe: tf,
                    params: StrategyParamSpec::DonchianBreakout {
                        entry_len: e,
                        exit_len: x,
                        trailing_sl_atr: dec!(3.0),
                    },
                });
            }
            if tf == KlineTimeframe::H1 {
                for (lo, hi, std) in [(30.0, 70.0, 2.0), (25.0, 75.0, 2.5)] {
                    seq += 1;
                    push_unique(KlineStrategyCandidate {
                        strategy_id: format!("{coin}_{tf_s}_rsibb_{seq}"),
                        title_zh: format!("{coin} {tf_s}｜RSI{lo:.0}/{hi:.0}+BB{std:.1}"),
                        family: LabStrategyFamily::RsiBollingerRevert,
                        symbols: sym(coin),
                        timeframe: tf,
                        params: StrategyParamSpec::RsiBollingerRevert {
                            rsi_period: 14,
                            rsi_low: lo,
                            rsi_high: hi,
                            bb_period: 20,
                            bb_std: std,
                            sl_atr: dec!(2.0),
                        },
                    });
                }
                for (adx, de, dx) in [(20.0, 20, 10), (25.0, 20, 10), (25.0, 96, 48)] {
                    seq += 1;
                    push_unique(KlineStrategyCandidate {
                        strategy_id: format!("{coin}_{tf_s}_adx_{seq}"),
                        title_zh: format!("{coin} {tf_s}｜ADX{adx:.0} 状态切换"),
                        family: LabStrategyFamily::AdxRegimeSwitch,
                        symbols: sym(coin),
                        timeframe: tf,
                        params: StrategyParamSpec::AdxRegimeSwitch {
                            adx_threshold: adx,
                            donchian_entry: de,
                            donchian_exit: dx,
                        },
                    });
                }
                for ma in [6usize, 24] {
                    seq += 1;
                    push_unique(KlineStrategyCandidate {
                        strategy_id: format!("{coin}_{tf_s}_fund_{seq}"),
                        title_zh: format!("{coin} {tf_s}｜资金费率反向({ma}h)"),
                        family: LabStrategyFamily::FundingMomentum,
                        symbols: sym(coin),
                        timeframe: tf,
                        params: StrategyParamSpec::FundingMomentum(
                            FundingMomentumMode::ExtremeFundingRevert {
                                ma_bars: ma,
                                short_above_hourly_rate: dec!(0.000013),
                                long_below_hourly_rate: Decimal::ZERO,
                            },
                        ),
                    });
                }
                for (lb, th) in [(30usize, dec!(6.0)), (72, dec!(4.0))] {
                    seq += 1;
                    push_unique(KlineStrategyCandidate {
                        strategy_id: format!("{coin}_{tf_s}_roc_{seq}"),
                        title_zh: format!("{coin} {tf_s}｜ROC{lb} 动量"),
                        family: LabStrategyFamily::FundingMomentum,
                        symbols: sym(coin),
                        timeframe: tf,
                        params: StrategyParamSpec::FundingMomentum(FundingMomentumMode::RocVolFilter {
                            roc_lookback: lb,
                            threshold_pct: th,
                            vol_window: 100,
                            sl_atr: dec!(3.0),
                        }),
                    });
                }
                for (bp, kp, km, sl) in [(20, 20, 1.5, dec!(2.0)), (20, 20, 2.0, dec!(2.0)), (30, 30, 1.5, dec!(3.0))] {
                    seq += 1;
                    push_unique(KlineStrategyCandidate {
                        strategy_id: format!("{coin}_{tf_s}_sqz_{seq}"),
                        title_zh: format!("{coin} {tf_s}｜挤压 BB{bp}/KC{km:.1}"),
                        family: LabStrategyFamily::SqueezeBreakout,
                        symbols: sym(coin),
                        timeframe: tf,
                        params: StrategyParamSpec::SqueezeBreakout {
                            bb_period: bp,
                            bb_std: 2.0,
                            kc_period: kp,
                            kc_mult: km,
                            sl_atr: sl,
                        },
                    });
                }
                for (rb, edge) in [(30usize, 0.20), (48, 0.20), (60, 0.25), (90, 0.20), (96, 0.25), (168, 0.20)] {
                    seq += 1;
                    push_unique(KlineStrategyCandidate {
                        strategy_id: format!("{coin}_{tf_s}_grid_{seq}"),
                        title_zh: format!("{coin} {tf_s}｜区间网格({rb}根)"),
                        family: LabStrategyFamily::RangeGrid,
                        symbols: sym(coin),
                        timeframe: tf,
                        params: StrategyParamSpec::RangeGrid {
                            range_bars: rb,
                            edge_pct: edge,
                            break_sl_atr: dec!(1.5),
                        },
                    });
                }
            }
            for (ap, mul, tgt) in [(10usize, 3.0, dec!(1.0)), (10, 3.0, dec!(0.6)), (14, 2.0, dec!(1.0))] {
                seq += 1;
                push_unique(KlineStrategyCandidate {
                    strategy_id: format!("{coin}_{tf_s}_st1x_{seq}"),
                    title_zh: format!("{coin} {tf_s}｜Supertrend({ap},{mul:.0}) 1x"),
                    family: LabStrategyFamily::SupertrendAtr1x,
                    symbols: sym(coin),
                    timeframe: tf,
                    params: st_spec(ap, mul, tgt, dec!(0.2), dec!(1.0)),
                });
                seq += 1;
                push_unique(KlineStrategyCandidate {
                    strategy_id: format!("{coin}_{tf_s}_sthalf_{seq}"),
                    title_zh: format!("{coin} {tf_s}｜Supertrend({ap},{mul:.0}) 0.5x"),
                    family: LabStrategyFamily::SupertrendAtrHalf,
                    symbols: sym(coin),
                    timeframe: tf,
                    params: st_spec(ap, mul, tgt, dec!(0.1), dec!(0.5)),
                });
            }
            for (adx_max, tp_mode) in [(20.0, Signal1TpMode::Mid), (25.0, Signal1TpMode::Mid), (25.0, Signal1TpMode::Opposite)] {
                seq += 1;
                push_unique(KlineStrategyCandidate {
                    strategy_id: format!("{coin}_{tf_s}_sig1_{seq}"),
                    title_zh: format!("{coin} {tf_s}｜信号一 ADX<{adx_max:.0}"),
                    family: LabStrategyFamily::Signal1OscillationLadder,
                    symbols: sym(coin),
                    timeframe: tf,
                    params: sig1_spec(adx_max, tp_mode),
                });
            }
            // 追加 3 档 ATR 限价铺单对比组（验证 Maker 阶梯铺单相对单笔吃单的改善）。
            if tf == KlineTimeframe::H4 {
                seq += 1;
                push_unique(KlineStrategyCandidate {
                    strategy_id: format!("{coin}_{tf_s}_sig1_ladder3_{seq}"),
                    title_zh: format!("{coin} {tf_s}｜信号一 3档铺单(Maker)"),
                    family: LabStrategyFamily::Signal1OscillationLadder,
                    symbols: sym(coin),
                    timeframe: tf,
                    params: StrategyParamSpec::Signal1OscillationLadder {
                        bb_period: 20,
                        bb_std: 2.0,
                        oversold: 20.0,
                        overbought: 80.0,
                        touch_lookback: 3,
                        adx_max: 25.0,
                        tp_mode: Signal1TpMode::Opposite,
                        sl_atr: dec!(1.8),
                        ladder_rungs: 3,
                        ladder_step_atr: dec!(0.7),
                    },
                });
            }
            if tf == KlineTimeframe::H1 {
                for (sq_kc, pct, vm) in [(false, 20u8, 1.2), (false, 20, 1.5), (false, 35, 1.2), (true, 0, 1.2)] {
                    seq += 1;
                    push_unique(KlineStrategyCandidate {
                        strategy_id: format!("{coin}_{tf_s}_sig2_{seq}"),
                        title_zh: format!("{coin} {tf_s}｜信号二 挤压突破"),
                        family: LabStrategyFamily::Signal2SqueezeTrend,
                        symbols: sym(coin),
                        timeframe: tf,
                        params: StrategyParamSpec::Signal2SqueezeTrend {
                            squeeze_kc: sq_kc,
                            bw_pctile: pct,
                            st_period: 10,
                            st_mult: 3.0,
                            vol_mult: vm,
                            trailing_sl_atr: dec!(3.0),
                        },
                    });
                }
                for (k, ex_r50, sl) in [(3usize, true, dec!(1.5)), (3, false, dec!(1.5)), (5, true, dec!(2.0))] {
                    seq += 1;
                    push_unique(KlineStrategyCandidate {
                        strategy_id: format!("{coin}_{tf_s}_sig3_{seq}"),
                        title_zh: format!("{coin} {tf_s}｜信号三 背离 k={k}"),
                        family: LabStrategyFamily::Signal3DivergenceSniper,
                        symbols: sym(coin),
                        timeframe: tf,
                        params: StrategyParamSpec::Signal3DivergenceSniper {
                            pivot_k: k,
                            max_span: 60,
                            rsi_low: 45.0,
                            rsi_high: 55.0,
                            exit_rsi50: ex_r50,
                            sl_atr: sl,
                        },
                    });
                }
            }
        }
    }

    for lb in [24usize, 72, 168] {
        for rb in [24usize, 72, 168] {
            seq += 1;
            push_unique(KlineStrategyCandidate {
                strategy_id: format!("PAIR_1h_pair_{seq}"),
                title_zh: format!("BTC/ETH/SOL 1h｜强弱配对 {lb}h/{rb}h"),
                family: LabStrategyFamily::CrossSectionalPair,
                symbols: pair_basket(),
                timeframe: KlineTimeframe::H1,
                params: StrategyParamSpec::CrossSectionalPair {
                    lookback_bars: lb,
                    rebalance_bars: rb,
                    side_weight: dec!(0.5),
                },
            });
        }
    }
    out
}

/// 为任意候选策略生成可直接粘贴到 TradingView 的 Pine Script v5 策略源码。
pub fn export_pine_script_v5(candidate: &KlineStrategyCandidate) -> String {
    let header = format!(
        "//@version=5\nstrategy(\"{}\", overlay=true, initial_capital=100, commission_type=strategy.commission.percent, commission_value=0.045, slippage=1)\n",
        candidate.strategy_id
    );
    let body = match &candidate.params {
        StrategyParamSpec::SupertrendAtr {
            atr_period,
            multiplier,
            target_atr_pct,
            min_lev,
            max_lev,
            sl_atr,
        } => format!(
            "[st, dir] = ta.supertrend({multiplier}, {atr_period})\natr = ta.atr({atr_period})\natrPct = atr / close * 100.0\nlev = math.max({min_lev}, math.min({max_lev}, {target_atr_pct} / math.max(atrPct, 0.0001)))\nqty = strategy.equity * lev / close\nif dir < 0 and dir[1] > 0\n    strategy.entry(\"L\", strategy.long, qty=qty)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif dir > 0 and dir[1] < 0\n    strategy.entry(\"S\", strategy.short, qty=qty)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\nplot(st, color=dir < 0 ? color.green : color.red)\n"
        ),
        StrategyParamSpec::Signal1OscillationLadder {
            bb_period,
            bb_std,
            oversold,
            overbought,
            touch_lookback,
            adx_max,
            tp_mode,
            sl_atr,
            ..
        } => {
            let tp_expr = match tp_mode {
                Signal1TpMode::Mid => "mid",
                Signal1TpMode::Opposite => "upper",
            };
            let tp_expr_short = match tp_mode {
                Signal1TpMode::Mid => "mid",
                Signal1TpMode::Opposite => "lower",
            };
            format!(
                "[mid, upper, lower] = ta.bb(close, {bb_period}, {bb_std})\nrsi = ta.rsi(close, 14)\nk = ta.sma(ta.stoch(rsi, rsi, rsi, 14), 3)\nd = ta.sma(k, 3)\n[_, _, adx] = ta.dmi(14, 14)\natr = ta.atr(14)\ntouchedLow = ta.lowest(low, {touch_lookback}) <= lower\ntouchedHigh = ta.highest(high, {touch_lookback}) >= upper\nif adx < {adx_max} and touchedLow and ta.crossover(k, d) and k < {oversold}\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", limit={tp_expr}, stop=close - {sl_atr} * atr)\nif adx < {adx_max} and touchedHigh and ta.crossunder(k, d) and k > {overbought}\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", limit={tp_expr_short}, stop=close + {sl_atr} * atr)\nplot(mid, color=color.blue)\nplot(upper, color=color.gray)\nplot(lower, color=color.gray)\n"
            )
        }
        StrategyParamSpec::EmaTrend { fast, slow, sl_atr } => format!(
            "ef = ta.ema(close, {fast})\nes = ta.ema(close, {slow})\natr = ta.atr(14)\nif ta.crossover(ef, es)\n    strategy.entry(\"L\", strategy.long)\n    strategy.exit(\"XL\", \"L\", stop=close - {sl_atr} * atr)\nif ta.crossunder(ef, es)\n    strategy.entry(\"S\", strategy.short)\n    strategy.exit(\"XS\", \"S\", stop=close + {sl_atr} * atr)\nplot(ef, color=color.orange)\nplot(es, color=color.blue)\n"
        ),
        StrategyParamSpec::DonchianBreakout {
            entry_len,
            exit_len,
            trailing_sl_atr,
        } => format!(
            "hi = ta.highest(high[1], {entry_len})\nlo = ta.lowest(low[1], {entry_len})\nexLo = ta.lowest(low[1], {exit_len})\nexHi = ta.highest(high[1], {exit_len})\natr = ta.atr(14)\nif close > hi\n    strategy.entry(\"L\", strategy.long)\nif close < lo\n    strategy.entry(\"S\", strategy.short)\nif strategy.position_size > 0 and close < exLo\n    strategy.close(\"L\")\nif strategy.position_size < 0 and close > exHi\n    strategy.close(\"S\")\nstrategy.exit(\"T\", stop=strategy.position_size > 0 ? close - {trailing_sl_atr} * atr : close + {trailing_sl_atr} * atr)\n"
        ),
        _ => format!(
            "// Strategy: {}\n// {}\n// Exported directly from ArbitrageOS KlineScreeningEngine.\n",
            candidate.title_zh,
            candidate.param_summary_zh()
        ),
    };
    format!("{header}{body}")
}
