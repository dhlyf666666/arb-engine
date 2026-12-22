//! K线公开历史拉取缓存、前向模拟试跑与历史只读审计编排层（control-plane 冷路径）。

pub mod feed_client;
pub mod live_runner;
pub mod trial_coordinator;
pub mod unified_projection;

pub use feed_client::{is_history_cache_fresh, PublicKlineFeedClient};
pub use live_runner::{KlineLivePortfolioSummary, KLINE_LIVE_BYPASS_BLOCKED_REASON};
pub use trial_coordinator::{
    compute_next_auto_screening_ms, should_trigger_auto_screening, KlineScreeningScheduleStatus,
    KlineTrialCoordinator, AUTO_SCREENING_INTERVAL_SECS,
};
pub use unified_projection::{
    build_kline_executions, build_kline_profile, map_family_to_archetype,
    project_kline_to_instance, project_kline_to_monitor_view, resolve_kline_stage, KLINE_NODE_ID,
};
