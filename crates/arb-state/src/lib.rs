//! ArbitrageOS 纯内存行情与账面状态层（`arb-state`）：零 HTTP/WS/SQL 依赖。

pub use arb_config::config;
pub use arb_runtime as runtime;
pub use arb_types as types;

pub mod inventory;
pub mod portfolio;
pub mod store;
pub mod subscription;

pub use store::ReportedFillFeeInput;

pub mod market {
    pub use crate::store;
}
