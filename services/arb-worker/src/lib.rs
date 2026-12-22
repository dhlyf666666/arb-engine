//! ArbitrageOS 高频分布式执行节点服务（`arb-worker`）：
//! 仅链接单向分层的 `arb-types` / `arb-runtime` / `arb-config` / `arb-state` / `arb-strategy` / `arb-venues` / `arb-oms`，物理零数据库与零管理面依赖。

pub use arb_config::{config, persistence};
pub use arb_oms::{execution, oms, positions, risk};
pub use arb_runtime as runtime;
pub use arb_state::subscription;
pub use arb_strategy::{quant, strategy};
pub use arb_types as types;
pub use arb_venues::{catalog, market};

pub mod agent;
pub mod http_probe;
pub mod kline_live;
pub mod node;
pub mod observability;
