//! K线信号策略实盘禁用常量与历史只读汇总模型（物理零下单能力：严禁持有 `LiveRestExecutor` 或 `CredentialVault`）。
//!
//! 研究初筛策略仅限研究与前向模拟试跑（`ShadowPaper`）；实盘交易必须经由受控 RawL2 多折验证报告、
//! T0 `entry_admission`、主 OMS 风控预扣、崩溃恢复 WAL 与权威闭环账本统一执行。

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// K 线实盘旁路部署拒绝错误文案（统一 Fail-Closed）。
pub const KLINE_LIVE_BYPASS_BLOCKED_REASON: &str =
    "K线研究初筛策略仅限研究与模拟试跑（ShadowPaper），禁止绕过 T0/T3/T4 RawL2 验证报告、主 OMS 风控预扣与崩溃恢复 WAL 直接部署实盘";

/// 历史 K 线实盘账本只读汇总指标快照。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct KlineLivePortfolioSummary {
    pub total_strategies: usize,
    pub active_count: usize,
    pub open_positions_count: usize,
    pub circuit_broken_count: usize,
    pub quarantined_count: usize,
    pub total_initial_usd: Decimal,
    pub total_equity_usd: Decimal,
    pub total_net_pnl_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub total_funding_net_usd: Decimal,
}
