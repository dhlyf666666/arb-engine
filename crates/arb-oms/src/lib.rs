//! ArbitrageOS 事前风控门禁、对冲持仓生命周期与双腿三态幂等执行协调层（`arb-oms`）。

pub use arb_config::{config, persistence};
pub use arb_runtime as runtime;
pub use arb_types as types;
pub use arb_venues::{catalog, market};

pub mod coordinator;
pub mod dispatcher;
pub mod oms;
pub mod order_fsm;
pub mod positions;
pub mod risk;
pub mod wal;

pub use crate::dispatcher::ExecutionLane;

pub mod execution {
    pub use arb_venues::execution::*;
    pub use crate::coordinator;
    pub use crate::dispatcher;
}
