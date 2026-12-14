//! ArbitrageOS 运行时配置与版本快照回滚层（零网络与零数据库驱动依赖）。

pub use arb_types as types;

pub mod config;
pub mod manager;

pub use manager as persistence;
pub use config::*;
pub use manager::*;
