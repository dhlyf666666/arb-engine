//! K线公开历史拉取缓存与 24 组 Binance 100U 前向模拟试跑编排层（control-plane 冷路径）。

pub mod feed_client;
pub mod trial_coordinator;

pub use feed_client::PublicKlineFeedClient;
pub use trial_coordinator::KlineTrialCoordinator;
