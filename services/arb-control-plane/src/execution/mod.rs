//! 控制面执行层：重导出 `arb-venues`、`arb-oms`、`arb-state` 与 `arb-ledger` 执行及账本适配器，并承载实盘永续杠杆校核服务（`leverage`）。

pub use arb_ledger as exchange_ledger;
pub use arb_oms::{coordinator, dispatcher};
pub use arb_state::portfolio;
pub use arb_venues::execution::{
    hyperliquid_signer, live, next_neutral_client_order_id, paper, venues, ws_trade,
    DynamicModeExecutor, ExchangeExecutor,
};

pub(crate) mod leverage;
