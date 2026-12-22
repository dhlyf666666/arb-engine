//! ArbitrageOS 纯计算套利策略、自进化量化模型与历史回测引擎（编译期物理隔离网络客户端与私钥金库）。

pub use arb_config::{config, persistence};
pub use arb_runtime as runtime;
pub use arb_types as types;

pub mod market {
    pub use arb_state::store;
    pub use arb_state::store::MarketStore;
}

pub mod execution {
    pub use arb_state::portfolio;
}

pub mod positions {
    pub use arb_state::inventory::*;
}

pub mod backtest;
pub mod fingerprint;
pub mod plugin;
pub mod quant;
pub mod screening_lab;
pub mod strategy;

pub use backtest::{
    measure_opportunity_current_net_bps, measure_opportunity_current_net_bps_at, AlphaDecaySample,
    AlphaDecaySummary, BacktestAndDecayLab, BacktestReport, BacktestRequest, HistoricalMarketTick,
};
pub use fingerprint::strategy_code_fingerprint;
pub use plugin::{
    MarketSpecProvider, MatchedDualLegSizing, StrategyMarketSpec, StrategyPlugin,
    StrategyPluginEvalContext, StrategyPluginRegistry,
};
pub use quant::parquet_writer::{
    read_parquet_historical_snapshots, scan_and_prune_parquet_dir, scan_parquet_dir,
};
pub use quant::strategy::QuantAlphaEngine;
pub use quant::FeatureStoreStatusSnapshot;
pub use strategy::StrategyEngine;
