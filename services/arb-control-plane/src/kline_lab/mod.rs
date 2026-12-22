//! K线公开历史拉取缓存、前向模拟试跑与真实实盘执行编排层（control-plane 冷路径）。

pub mod feed_client;
pub mod live_runner;
pub mod trial_coordinator;

pub use feed_client::PublicKlineFeedClient;
pub use live_runner::{
    DeployKlineLiveInput, KlineEligibleAccountView, KlineLiveExecutionDeps,
    KlineLivePortfolioSummary,
};
pub use trial_coordinator::KlineTrialCoordinator;
