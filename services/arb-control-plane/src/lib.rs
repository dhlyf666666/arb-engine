//! ArbitrageOS 控制面编排服务库（`arb-control-plane`）：
//! 聚合单向分层的 `arb-types` / `arb-runtime` / `arb-config` / `arb-security` / `arb-state` / `arb-strategy` / `arb-venues` / `arb-oms`，
//! 承载多驱动异步持久化、账户金库、币对与策略治理、财资 HLP、分布式租约权威及管理端 HTTP/WS 网关。

pub use arb_config::config;
pub use arb_oms::{oms, positions, risk};
pub use arb_runtime as runtime;
pub use arb_security as security;
pub use arb_state::subscription;
pub use arb_strategy::{backtest, quant, strategy};
pub use arb_types as types;
pub use arb_venues::{catalog, market};

pub mod accounts;
pub mod alerts;
pub mod engine;
pub mod execution;
pub mod fleet;
pub mod kline_lab;
pub mod observability;
pub mod persistence;
pub mod rules;
pub mod treasury;
pub mod web;
