//! 36 家族 6 关历史回测筛选实验室与前向模拟试跑确定性引擎（Sim-Live 同源内核）。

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
