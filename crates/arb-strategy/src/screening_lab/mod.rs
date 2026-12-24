//! 36 家族研究初筛实验室与前向模拟试跑确定性引擎（Sim-Live 同源内核）。

mod catalog;
mod engine;
mod indicators;
mod indicators_ext;
mod models;
mod pine;
mod signals;

#[cfg(test)]
mod tests;

pub use catalog::{generate_full_candidate_grid, verified_24_paper_trial_specs};
pub use engine::{ForwardTrialMarketContext, KlineScreeningEngine};
pub use models::{
    CandidateScreeningResult, EquityCurvePoint, FamilyScreeningSummary, FundingMomentumMode,
    GateThresholds, HourlyFundingSample, KlineExecutionMode, KlineLiveOrderRecord,
    KlineStrategyCandidate, KlineTimeframe, KlineTrialLedgerState, LabStrategyFamily, OhlcvCandle,
    ScreeningLabReport, ScreeningRunConfig, Signal1TpMode, StrategyParamSpec, TrialTradeRecord,
    TrialVirtualPosition,
};
pub use pine::export_pine_script_v5;
pub use signals::BarSignalDecision;

/// 计算 K 线信号筛选引擎全目录源码 SHA-256 指纹（由 `build.rs` 编译期自动纳入 `indicators_ext.rs` 等全部 `screening_lab` 生产模块，杜绝手工漏项）。
pub fn kline_screening_code_fingerprint() -> String {
    crate::fingerprint::compute_kline_screening_code_fingerprint()
}
