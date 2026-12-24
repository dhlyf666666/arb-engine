//! 管控面（`arb-admin-api`）与独立对账守护进程（`arb-reconciler`）之间的集群内部 v2 协议消息契约。

use std::collections::HashMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::realized::{Scope, Settlement};
use crate::types::ExchangeId;
use crate::AccountLedgerPullResult;

/// 单个待对账实盘/测试网交易所账户拉取上下文（仅通过 `ClusterPrincipalRole::Reconciler` 角色签名信道下发）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcilerSyncTarget {
    pub account_id: String,
    pub exchange: ExchangeId,
    pub is_testnet: bool,
    pub api_key: String,
    pub api_secret: String,
    pub passphrase: String,
    pub clock_offset_ms: i64,
    pub hint_symbols: Vec<String>,
    pub spot_assets: Vec<String>,
    pub previous_settlement: Option<Settlement>,
    /// 本轮是否需要同步该账户在交易所侧的最新 VIP 档位与四维手续费率。
    #[serde(default)]
    pub fee_sync_due: bool,
}

/// 管控面下发给 `arb-reconciler` 的本轮待同步账户与结算窗口快照。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReconcilerTargetsResponse {
    pub ok: bool,
    pub active_account_ids: Vec<String>,
    pub settlement_scope: Scope,
    pub targets: Vec<ReconcilerSyncTarget>,
    pub catalog_sync_due: bool,
}

/// 单个账户由 `arb-reconciler` 采集完成的账本、增量已实现结算与现货余额载荷。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcilerAccountPullPayload {
    pub pull: AccountLedgerPullResult,
    pub settlement: Option<Settlement>,
    pub spot_balances: Option<HashMap<String, Decimal>>,
    /// 不含未实现浮盈 `uPnL` 的合约已实现钱包现金余额（USD，供控制面与本地已实现账本精确对账）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_wallet_balance_usd: Option<Decimal>,
    /// 含未实现浮盈 `uPnL` 的合约账户总权益（USD）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_equity_usd: Option<Decimal>,
    /// 统一保证金/组合保证金账户级持仓初始保证金占用（USD，如 Bybit `totalPositionIM` / OKX `imr`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_initial_margin_usd: Option<Decimal>,
    /// 由 `arb-reconciler` 按周期从交易所签名接口拉取的实时 VIP 档位与四维费率。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detected_fees: Option<arb_types::DetectedAccountFeeProfile>,
}

/// `arb-reconciler` 推送回管控面的整轮对账快照上报请求。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcilerReportRequest {
    pub reconciler_id: String,
    pub reported_at_ms: i64,
    pub active_account_ids: Vec<String>,
    pub settlement_scope: Scope,
    pub accounts: Vec<ReconcilerAccountPullPayload>,
    #[serde(default)]
    pub trigger_catalog_sync: bool,
}

/// 管控面归并 `arb-reconciler` 对账快照后的确认响应。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcilerReportAck {
    pub ok: bool,
    pub ingested_accounts: usize,
    pub open_positions_count: usize,
    pub server_time_ms: i64,
}
