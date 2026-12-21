//! 13 家族 6 关历史回测筛选实验室与前向模拟试跑确定性引擎（Sim-Live 同源内核）。

mod engine;
mod indicators;
mod models;

#[cfg(test)]
mod tests;

pub use engine::KlineScreeningEngine;
pub use models::{
    export_pine_script_v5, generate_full_207_candidate_grid, verified_24_paper_trial_specs,
    CandidateScreeningResult, EquityCurvePoint, FamilyScreeningSummary, FundingMomentumMode,
    GateThresholds, HourlyFundingSample, KlineStrategyCandidate, KlineTimeframe,
    KlineTrialLedgerState, LabStrategyFamily, OhlcvCandle, ScreeningLabReport,
    ScreeningRunConfig, Signal1TpMode, StrategyParamSpec, TrialTradeRecord, TrialVirtualPosition,
};
