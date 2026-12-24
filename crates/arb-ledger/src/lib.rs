//! 六所实仓账本同步与已实现结算归因引擎（`arb-ledger`）：零 SQL 驱动耦合，供管控面与独立对账守护进程（`arb-reconciler`）共享。

pub mod realized;
pub mod reconciler_rpc;
pub mod round_trip;
pub mod venue_hyperliquid;
pub mod venues_cex;

pub use realized::{
    compute_spot_realized_trading_pnl_window, ExchangeFundingRecord, Scope, Settlement,
    TimedSettlementEntry,
};
pub use reconciler_rpc::{
    ReconcilerAccountPullPayload, ReconcilerReportAck, ReconcilerReportRequest,
    ReconcilerSyncTarget, ReconcilerTargetsResponse,
};
pub use round_trip::{
    compute_canonical_round_trip, AccountReconciliationReport, ArchivedAccountHourlySlice,
    ArchivedInstanceLedgerSummary, ArchivedRoundTripLedgerSnapshot, AuthoritativeFundingEvent,
    CanonicalRoundTrip, CanonicalRoundTripLedger, HistoricalRebuildInput,
    InstanceCanonicalProjection, LedgerIngestError, LedgerRebuildReport, RoundTripExecutionLink,
    RoundTripStatus, ARCHIVED_ACCOUNT_SLICE_BUCKET_MS, MAX_ARCHIVED_ACCOUNT_HOURLY_BUCKETS,
    MAX_ARCHIVED_EVENT_TOMBSTONES, MAX_RESIDENT_CLOSED_ROUND_TRIPS,
};
pub use venue_hyperliquid::{
    ensure_hyperliquid_spot_meta_warmed, parse_hyperliquid_historical_orders,
    parse_hyperliquid_open_orders, parse_hyperliquid_positions, parse_hyperliquid_user_fills,
    post_hl_info, pull_hyperliquid_account_ledger_at_info_url,
};
pub use venues_cex::{
    binance_get_json, bybit_get_json, okx_get_json, parse_binance_futures_positions,
    parse_binance_orders, parse_binance_trades, parse_bybit_executions, parse_bybit_orders,
    parse_bybit_positions, parse_okx_fills, parse_okx_orders, parse_okx_positions,
};

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use chrono::{SecondsFormat, Utc};
use parking_lot::RwLock;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use arb_types as types;
use arb_venues::execution::hyperliquid_signer::{normalize_eth_address, HyperliquidEip712Signer};
use arb_venues::execution::live::{
    extract_exchange_api_error, hotcoin_percent_encode, parse_json_decimal, sign_astralx_query,
    sign_binance_query, sign_bybit_v5_request, sign_hotcoin_v2, sign_okx_request,
    WalletBalanceQuery,
};
use types::{
    to_exchange_symbol, ExchangeAccountLedgerStatus, ExchangeClosedPosition, ExchangeId,
    ExchangeLedgerSnapshot, ExchangeSyncedOrder, ExchangeSyncedPosition, ExchangeSyncedTrade,
    InstrumentType, Side,
};

use venue_hyperliquid::{hyperliquid_info_target, pull_hyperliquid_account_ledger};
use venues_cex::{
    pull_astralx_account_ledger, pull_binance_account_ledger, pull_bybit_account_ledger,
    pull_hotcoin_account_ledger, pull_okx_account_ledger,
};

pub const LEDGER_RECV_WINDOW_MS: u64 = 10_000;
const PER_ACCOUNT_ORDERS_CAP: usize = 120;
/// 单账户成交明细有界时间窗保留跨度（30 天，与滚动结算窗口严格同源；彻底解除旧 150 条现货成交硬截断）。
pub const TRADE_RETENTION_WINDOW_MS: i64 = 30 * 86_400_000;
/// 30 天时间窗内的内存安全软上限（容纳高频单日上千笔现货/合约成交而不丢失）。
const MAX_WINDOW_TRADES_SAFETY_BOUND: usize = 50_000;
const PER_ACCOUNT_CLOSED_POSITIONS_CAP: usize = 80;
pub(crate) const MAX_BINANCE_ACTIVE_PERP_SYMBOLS: usize = 8;
pub(crate) const MAX_BINANCE_ACTIVE_SPOT_SYMBOLS: usize = 8;
pub(crate) const HL_HISTORICAL_ORDERS_FETCH_CAP: usize = 80;
pub(crate) const HL_USER_FILLS_FETCH_CAP: usize = 2_000;

/// WebSocket 实时快照帧中附带的最近委托订单条数上限。
pub const WS_LEDGER_ORDERS_CAP: usize = 60;
/// WebSocket 实时快照帧中附带的最近成交明细条数上限。
pub const WS_LEDGER_TRADES_CAP: usize = 60;
/// 完整 REST 账本接口返回的最近委托订单条数上限。
pub const REST_LEDGER_ORDERS_CAP: usize = 200;
/// 完整 REST 账本接口返回的最近成交明细条数上限。
pub const REST_LEDGER_TRADES_CAP: usize = 250;

/// 账本快照持久化后端抽象契约，解耦 `arb-ledger` 与 SQLite / PostgreSQL / MySQL 驱动。
pub trait LedgerStorageBackend: Send + Sync {
    fn load_exchange_ledgers_json(&self) -> anyhow::Result<Vec<String>>;
    fn upsert_exchange_ledger_json(
        &self,
        account_id: &str,
        exchange: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> anyhow::Result<()>;
    fn delete_exchange_ledger(&self, account_id: &str) -> anyhow::Result<bool>;
}

impl<T: LedgerStorageBackend + ?Sized> LedgerStorageBackend for Arc<T> {
    fn load_exchange_ledgers_json(&self) -> anyhow::Result<Vec<String>> {
        (**self).load_exchange_ledgers_json()
    }

    fn upsert_exchange_ledger_json(
        &self,
        account_id: &str,
        exchange: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> anyhow::Result<()> {
        (**self).upsert_exchange_ledger_json(account_id, exchange, updated_at_ms, payload_json)
    }

    fn delete_exchange_ledger(&self, account_id: &str) -> anyhow::Result<bool> {
        (**self).delete_exchange_ledger(account_id)
    }
}

/// 参与 30 天已实现损益结算归因的账户只读元数据契约。
pub trait SettlementAccountDescriptor {
    fn account_id(&self) -> &str;
    fn exchange(&self) -> ExchangeId;
    fn is_mainnet(&self) -> bool;
    fn physical_identity_key(&self) -> String;
}

/// 单次交易所账户订单、成交与仓位拉取请求上下文。
pub struct ExchangeLedgerQuery<'a> {
    pub account_id: &'a str,
    pub wallet: WalletBalanceQuery<'a>,
    pub hint_symbols: &'a [String],
    pub spot_assets: &'a [String],
}

/// 单次交易所账户订单、成交与仓位拉取结果（支持跨进程 JSON 序列化上报）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountLedgerPullResult {
    pub account_id: String,
    pub exchange: ExchangeId,
    pub synced_at_ms: i64,
    pub sync_ok: bool,
    pub error_message: Option<String>,
    /// 不含未实现盈亏 `uPnL` 的合约已实现钱包现金余额（USD）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_wallet_balance_usd: Option<Decimal>,
    /// 含未实现盈亏 `uPnL` 的合约账户总权益（USD）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_equity_usd: Option<Decimal>,
    /// 统一保证金/组合保证金账户级持仓初始保证金占用（USD，如 Bybit `totalPositionIM` / OKX `imr`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_initial_margin_usd: Option<Decimal>,
    pub positions: Vec<ExchangeSyncedPosition>,
    pub orders: Vec<ExchangeSyncedOrder>,
    pub trades: Vec<ExchangeSyncedTrade>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PersistedAccountLedger {
    #[serde(default)]
    pub(crate) settlement: Option<realized::Settlement>,
    pub(crate) status: ExchangeAccountLedgerStatus,
    pub(crate) positions: Vec<ExchangeSyncedPosition>,
    #[serde(default)]
    pub(crate) closed_positions: Vec<ExchangeClosedPosition>,
    pub(crate) orders: Vec<ExchangeSyncedOrder>,
    pub(crate) trades: Vec<ExchangeSyncedTrade>,
}

/// 维护各交易所账户已同步的真实委托订单、成交明细与合约仓位内存状态并委托后端落库。
#[derive(Clone, Default)]
pub struct ExchangeLedgerStore {
    settled: Arc<RwLock<(i64, Option<types::RealizedLedgerPnl>)>>,
    accounts: Arc<RwLock<HashMap<String, PersistedAccountLedger>>>,
    db: Option<Arc<dyn LedgerStorageBackend>>,
    market_store: Arc<RwLock<Option<arb_venues::market::store::MarketStore>>>,
}

impl ExchangeLedgerStore {
    /// 创建带可选持久化后端的交易所账本存储，并在启动时自动恢复历史已同步记录。
    pub fn new_with_db<B: LedgerStorageBackend + 'static>(db: Option<B>) -> Self {
        let dyn_db: Option<Arc<dyn LedgerStorageBackend>> =
            db.map(|b| Arc::new(b) as Arc<dyn LedgerStorageBackend>);
        Self::new_with_backend(dyn_db)
    }

    /// 使用动态分发后端构造交易所账本存储。
    pub fn new_with_backend(db: Option<Arc<dyn LedgerStorageBackend>>) -> Self {
        let store = Self {
            settled: Arc::default(),
            accounts: Arc::new(RwLock::new(HashMap::new())),
            db,
            market_store: Arc::new(RwLock::new(None)),
        };
        store.reload_from_db();
        store
    }

    /// 链式挂载实时 `MarketStore`，用于精确按实时标记价折算 `BNB` / 基础币等非稳定币手续费。
    pub fn with_market_store(self, store: arb_venues::market::store::MarketStore) -> Self {
        self.attach_market_store(store);
        self
    }

    /// 运行期挂载或更新实时 `MarketStore` 引用。
    pub fn attach_market_store(&self, store: arb_venues::market::store::MarketStore) {
        *self.market_store.write() = Some(store);
    }

    /// 获取当前挂载的 `MarketStore` 克隆句柄。
    pub fn market_store_snapshot(&self) -> Option<arb_venues::market::store::MarketStore> {
        self.market_store.read().clone()
    }

    /// 从持久化后端重新加载全部账户账本快照（用于旧表导入后热刷新内存账本）。
    pub fn reload_from_db(&self) {
        let Some(ref rel) = self.db else {
            return;
        };
        let Ok(rows) = rel.load_exchange_ledgers_json() else {
            return;
        };
        let mut guard = self.accounts.write();
        for raw in rows {
            if let Ok(entry) = serde_json::from_str::<PersistedAccountLedger>(&raw) {
                guard.insert(entry.status.account_id.clone(), entry);
            }
        }
    }

    /// 读取指定账户最近一次持久化的结算状态快照（供独立对账进程增量续传）。
    pub fn account_settlement(&self, account_id: &str) -> Option<realized::Settlement> {
        self.accounts
            .read()
            .get(account_id)
            .and_then(|entry| entry.settlement.clone())
    }

    /// 归并单个账户的最新拉取结果：成功时权威替换在途仓位并按唯一键合并委托与成交历史；失败时保留历史明细并记录告警原因。
    pub fn ingest_account_pull(&self, pull: AccountLedgerPullResult) {
        self.ingest_with_settlement(pull, None);
    }

    pub fn ingest_with_settlement(
        &self,
        pull: AccountLedgerPullResult,
        settlement: Option<realized::Settlement>,
    ) {
        let mut guard = self.accounts.write();
        let mut entry = if pull.sync_ok {
            Self::merge_successful_pull(guard.get(&pull.account_id), pull)
        } else {
            Self::record_failed_pull(guard.get(&pull.account_id), pull)
        };
        if let Some(next) = settlement {
            if entry.settlement.as_ref().is_none_or(|last| last.through_ms < next.through_ms) {
                entry.settlement = Some(next);
            }
        }
        if let Some(ref rel) = self.db {
            let saved = serde_json::to_string(&entry)
                .map_err(anyhow::Error::from)
                .and_then(|raw| {
                    rel.upsert_exchange_ledger_json(
                        &entry.status.account_id,
                        entry.status.exchange.as_str(),
                        entry.status.last_synced_at_ms,
                        &raw,
                    )
                });
            if saved.is_err() {
                tracing::warn!(exchange = %entry.status.exchange, "账本保存失败，暂停发布本批结算");
                entry.settlement = guard.get(&entry.status.account_id).and_then(|old| old.settlement.clone());
            }
        }
        guard.insert(entry.status.account_id.clone(), entry);
    }

    fn merge_successful_pull(
        prev: Option<&PersistedAccountLedger>,
        pull: AccountLedgerPullResult,
    ) -> PersistedAccountLedger {
        let mut order_map: HashMap<String, ExchangeSyncedOrder> = HashMap::new();
        if let Some(old) = prev {
            for ord in &old.orders {
                if !is_open_order_status(&ord.status) {
                    order_map.insert(ord.uid.clone(), ord.clone());
                }
            }
        }
        for ord in pull.orders {
            order_map.insert(ord.uid.clone(), ord);
        }
        let mut orders: Vec<ExchangeSyncedOrder> = order_map.into_values().collect();
        orders.sort_by(|a, b| {
            is_open_order_status(&b.status)
                .cmp(&is_open_order_status(&a.status))
                .then_with(|| b.updated_at_ms.cmp(&a.updated_at_ms))
        });
        orders.truncate(PER_ACCOUNT_ORDERS_CAP);

        let mut trade_map: HashMap<String, ExchangeSyncedTrade> = HashMap::new();
        if let Some(old) = prev {
            for tr in &old.trades {
                trade_map.insert(tr.uid.clone(), tr.clone());
            }
        }
        for tr in pull.trades {
            trade_map.insert(tr.uid.clone(), tr);
        }
        let retention_cutoff_ms = if pull.synced_at_ms > TRADE_RETENTION_WINDOW_MS {
            pull.synced_at_ms - TRADE_RETENTION_WINDOW_MS
        } else {
            0
        };
        let mut trades: Vec<ExchangeSyncedTrade> = trade_map
            .into_values()
            .filter(|tr| tr.timestamp_ms > 0 && tr.timestamp_ms >= retention_cutoff_ms)
            .collect();
        trades.sort_by_key(|a| std::cmp::Reverse(a.timestamp_ms));
        trades.truncate(MAX_WINDOW_TRADES_SAFETY_BOUND);

        let open_orders_count = orders.iter().filter(|o| is_open_order_status(&o.status)).count();
        let closed_positions = Self::merge_closed_positions_from_diff(
            prev,
            &pull.positions,
            &trades,
            pull.synced_at_ms,
        );
        let status = ExchangeAccountLedgerStatus {
            account_id: pull.account_id,
            exchange: pull.exchange,
            last_synced_at_ms: pull.synced_at_ms,
            sync_ok: true,
            open_orders_count,
            synced_orders_count: orders.len(),
            synced_trades_count: trades.len(),
            open_positions_count: pull.positions.len(),
            error_message: None,
            perp_wallet_balance_usd: pull
                .perp_wallet_balance_usd
                .or_else(|| prev.and_then(|old| old.status.perp_wallet_balance_usd)),
            perp_equity_usd: pull
                .perp_equity_usd
                .or_else(|| prev.and_then(|old| old.status.perp_equity_usd)),
            perp_initial_margin_usd: pull
                .perp_initial_margin_usd
                .or_else(|| prev.and_then(|old| old.status.perp_initial_margin_usd)),
        };
        PersistedAccountLedger {
            settlement: prev.and_then(|old| old.settlement.clone()),
            status,
            positions: pull.positions,
            closed_positions,
            orders,
            trades,
        }
    }

    fn merge_closed_positions_from_diff(
        prev: Option<&PersistedAccountLedger>,
        current_positions: &[ExchangeSyncedPosition],
        merged_trades: &[ExchangeSyncedTrade],
        synced_at_ms: i64,
    ) -> Vec<ExchangeClosedPosition> {
        let mut closed_map: HashMap<String, ExchangeClosedPosition> = HashMap::new();
        if let Some(old) = prev {
            for cp in &old.closed_positions {
                closed_map.insert(cp.uid.clone(), cp.clone());
            }
            for old_pos in &old.positions {
                let still_open = current_positions.iter().any(|cur| {
                    cur.symbol == old_pos.symbol
                        && cur.direction.eq_ignore_ascii_case(&old_pos.direction)
                });
                if still_open {
                    continue;
                }
                let close_side = if old_pos.direction.eq_ignore_ascii_case("LONG") {
                    Side::Sell
                } else {
                    Side::Buy
                };
                let matched_fill = merged_trades.iter().find(|t| {
                    t.symbol == old_pos.symbol
                        && t.side == close_side
                        && t.timestamp_ms >= old_pos.updated_at_ms.saturating_sub(120_000)
                });
                let exit_px = matched_fill.map_or(old_pos.mark_price, |t| t.price);
                let realized_pnl = matched_fill
                    .filter(|t| !t.realized_pnl_usd.is_zero())
                    .map_or(old_pos.unrealized_pnl_usd, |t| t.realized_pnl_usd);
                let closed_ms = matched_fill.map_or(synced_at_ms, |t| t.timestamp_ms.max(synced_at_ms));
                let uid = format!(
                    "{}:{}:{}:{}:{}",
                    old_pos.account_id,
                    old_pos.exchange.as_str(),
                    old_pos.symbol,
                    old_pos.direction,
                    closed_ms / 1000
                );
                closed_map.entry(uid.clone()).or_insert(ExchangeClosedPosition {
                    uid,
                    account_id: old_pos.account_id.clone(),
                    exchange: old_pos.exchange,
                    symbol: old_pos.symbol.clone(),
                    instrument: old_pos.instrument,
                    direction: old_pos.direction.clone(),
                    closed_qty: old_pos.quantity,
                    notional_usd: old_pos.notional_usd,
                    entry_price: old_pos.entry_price,
                    exit_price: exit_px,
                    realized_pnl_usd: realized_pnl,
                    cumulative_funding_usd: old_pos.cumulative_funding_usd,
                    close_reason: "交易所平仓同步归档".to_string(),
                    opened_at_ms: old_pos.updated_at_ms,
                    closed_at_ms: closed_ms,
                });
            }
        }
        let mut out: Vec<ExchangeClosedPosition> = closed_map.into_values().collect();
        out.sort_by_key(|a| std::cmp::Reverse(a.closed_at_ms));
        out.truncate(PER_ACCOUNT_CLOSED_POSITIONS_CAP);
        out
    }

    fn record_failed_pull(
        prev: Option<&PersistedAccountLedger>,
        pull: AccountLedgerPullResult,
    ) -> PersistedAccountLedger {
        if let Some(old) = prev {
            let mut cloned = old.clone();
            cloned.status.last_synced_at_ms = pull.synced_at_ms;
            cloned.status.sync_ok = false;
            cloned.status.error_message = pull.error_message;
            return cloned;
        }
        PersistedAccountLedger {
            settlement: None,
            status: ExchangeAccountLedgerStatus {
                account_id: pull.account_id,
                exchange: pull.exchange,
                last_synced_at_ms: pull.synced_at_ms,
                sync_ok: false,
                open_orders_count: 0,
                synced_orders_count: 0,
                synced_trades_count: 0,
                open_positions_count: 0,
                error_message: pull.error_message,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
            },
            positions: Vec::new(),
            closed_positions: Vec::new(),
            orders: Vec::new(),
            trades: Vec::new(),
        }
    }

    /// 在管理台执行手动单笔平仓或一键止损全平时，立即从内存移除对应在途仓位并写入已平仓历史归档。
    pub fn archive_manual_closed_positions(
        &self,
        exchange: ExchangeId,
        target_symbol: Option<&str>,
        reason: &str,
    ) -> Vec<ExchangeClosedPosition> {
        let now_ms = Utc::now().timestamp_millis();
        let mut archived = Vec::new();
        let mut guard = self.accounts.write();
        for entry in guard.values_mut() {
            if entry.status.exchange != exchange {
                continue;
            }
            let mut remaining = Vec::with_capacity(entry.positions.len());
            for pos in entry.positions.drain(..) {
                let matched = target_symbol
                    .is_none_or(|sym| pos.symbol.eq_ignore_ascii_case(sym.trim()));
                if matched {
                    let rec = ExchangeClosedPosition {
                        uid: format!(
                            "{}:{}:{}:{}:{}",
                            pos.account_id,
                            pos.exchange.as_str(),
                            pos.symbol,
                            pos.direction,
                            now_ms / 1000
                        ),
                        account_id: pos.account_id,
                        exchange: pos.exchange,
                        symbol: pos.symbol,
                        instrument: pos.instrument,
                        direction: pos.direction,
                        closed_qty: pos.quantity,
                        notional_usd: pos.notional_usd,
                        entry_price: pos.entry_price,
                        exit_price: pos.mark_price,
                        realized_pnl_usd: pos.unrealized_pnl_usd,
                        cumulative_funding_usd: pos.cumulative_funding_usd,
                        close_reason: reason.to_string(),
                        opened_at_ms: pos.updated_at_ms,
                        closed_at_ms: now_ms,
                    };
                    archived.push(rec.clone());
                    entry.closed_positions.insert(0, rec);
                    entry.closed_positions.truncate(PER_ACCOUNT_CLOSED_POSITIONS_CAP);
                } else {
                    remaining.push(pos);
                }
            }
            entry.positions = remaining;
            entry.status.open_positions_count = entry.positions.len();
            if let Some(ref rel) = self.db {
                if let Ok(raw) = serde_json::to_string(entry) {
                    let _ = rel.upsert_exchange_ledger_json(
                        &entry.status.account_id,
                        entry.status.exchange.as_str(),
                        now_ms,
                        &raw,
                    );
                }
            }
        }
        archived
    }

    /// 清理已停用或已删除账户的账本快照，防止残留过期仓位与挂单。
    pub fn retain_active_accounts(&self, active_ids: &HashSet<String>) {
        let removed_ids: Vec<String> = {
            let mut guard = self.accounts.write();
            let stale: Vec<String> = guard
                .keys()
                .filter(|k| !active_ids.contains(*k))
                .cloned()
                .collect();
            for id in &stale {
                guard.remove(id);
            }
            stale
        };
        if !removed_ids.is_empty() {
            self.settled.write().1 = None;
        }
        if let Some(ref rel) = self.db {
            for id in removed_ids {
                let _ = rel.delete_exchange_ledger(&id);
            }
        }
    }

    /// 更新指定账户物理分离的合约已实现钱包现金余额（不含 `uPnL`）与合约总权益（含 `uPnL`）。
    pub fn update_account_perp_wallet_balances(
        &self,
        account_id: &str,
        perp_wallet_balance_usd: Option<Decimal>,
        perp_equity_usd: Option<Decimal>,
    ) {
        self.update_account_perp_wallet_balances_and_margin(
            account_id,
            perp_wallet_balance_usd,
            perp_equity_usd,
            None,
        );
    }

    /// 更新指定账户的合约已实现钱包现金余额、合约总权益及可选组合保证金账户级持仓初始保证金占用。
    pub fn update_account_perp_wallet_balances_and_margin(
        &self,
        account_id: &str,
        perp_wallet_balance_usd: Option<Decimal>,
        perp_equity_usd: Option<Decimal>,
        perp_initial_margin_usd: Option<Decimal>,
    ) {
        let mut guard = self.accounts.write();
        if let Some(entry) = guard.get_mut(account_id) {
            if perp_wallet_balance_usd.is_some() {
                entry.status.perp_wallet_balance_usd = perp_wallet_balance_usd;
            }
            if perp_equity_usd.is_some() {
                entry.status.perp_equity_usd = perp_equity_usd;
            }
            if perp_initial_margin_usd.is_some() {
                entry.status.perp_initial_margin_usd = perp_initial_margin_usd;
            }
            if let Some(ref rel) = self.db {
                if let Ok(raw) = serde_json::to_string(entry) {
                    let _ = rel.upsert_exchange_ledger_json(
                        &entry.status.account_id,
                        entry.status.exchange.as_str(),
                        entry.status.last_synced_at_ms,
                        &raw,
                    );
                }
            }
        }
    }

    /// 清空全部内存账本缓存。
    pub fn clear_all(&self) {
        self.accounts.write().clear();
        *self.settled.write() = Default::default();
    }

    /// 返回指定账户已知的历史活跃币对集合，用于下轮按需定向增量拉取 Binance 订单与成交。
    pub fn known_symbols_for_account(&self, account_id: &str) -> Vec<String> {
        let guard = self.accounts.read();
        let Some(entry) = guard.get(account_id) else {
            return Vec::new();
        };
        let mut syms = Vec::new();
        for p in &entry.positions {
            if !syms.contains(&p.symbol) {
                syms.push(p.symbol.clone());
            }
        }
        for o in entry.orders.iter().take(20) {
            if !syms.contains(&o.symbol) {
                syms.push(o.symbol.clone());
            }
        }
        syms
    }

    /// 汇总指定交易所当前所有实盘账户的带符号永续净持仓量（多头为正、空头为负），用于同步驱动风控总敞口与钱包视图。
    pub fn signed_perp_positions_by_exchange(
        &self,
        exchange: ExchangeId,
    ) -> HashMap<String, Decimal> {
        let guard = self.accounts.read();
        let mut out = HashMap::new();
        for entry in guard.values() {
            if entry.status.exchange != exchange {
                continue;
            }
            for pos in &entry.positions {
                let signed = if pos.direction.eq_ignore_ascii_case("SHORT") {
                    -pos.quantity
                } else {
                    pos.quantity
                };
                *out.entry(pos.symbol.clone()).or_insert(Decimal::ZERO) += signed;
            }
        }
        out
    }

    /// 判断指定实盘账户在给定永续合约币对上是否仍存在未平持仓或未成交活跃挂单。
    pub fn account_has_active_perp_exposure(&self, account_id: &str, symbol: &str) -> bool {
        let guard = self.accounts.read();
        let Some(entry) = guard.get(account_id) else {
            return false;
        };
        let has_pos = entry
            .positions
            .iter()
            .any(|p| p.symbol == symbol && !p.quantity.is_zero());
        let has_open_ord = entry.orders.iter().any(|o| {
            o.instrument == InstrumentType::Perp
                && o.symbol == symbol
                && is_open_order_status(&o.status)
        });
        has_pos || has_open_ord
    }

    /// 同一读锁下提取关联所需的完整持仓与平仓记录，避免订单分页截断平仓证据。
    pub fn position_evidence(&self) -> ExchangeLedgerSnapshot {
        let accounts = self.accounts.read();
        let mut evidence = ExchangeLedgerSnapshot::default();
        for entry in accounts.values() {
            evidence.account_statuses.push(entry.status.clone());
            evidence.positions.extend_from_slice(&entry.positions);
            evidence.closed_positions.extend_from_slice(&entry.closed_positions);
        }
        evidence
    }

    /// 提取指定账户在当前权威同步快照同拍已观测到的每张订单累计成交量索引（同时建立 `cid:<client_order_id>` 与 `oid:<exchange_order_id>` 键，覆盖在挂 `0` 成交单、部分成交单、历史终态单及成交明细表）。
    pub fn account_synced_order_filled_qty(&self, account_id: &str) -> BTreeMap<String, Decimal> {
        let accounts = self.accounts.read();
        let Some(entry) = accounts.get(account_id) else {
            return BTreeMap::new();
        };
        if !entry.status.sync_ok || entry.status.last_synced_at_ms <= 0 {
            return BTreeMap::new();
        }
        let mut trades_by_oid: HashMap<String, Decimal> = HashMap::new();
        for tr in &entry.trades {
            let oid = tr.order_id.trim().to_ascii_lowercase();
            if !oid.is_empty() && tr.qty > Decimal::ZERO {
                *trades_by_oid.entry(oid).or_insert(Decimal::ZERO) += tr.qty;
            }
        }
        let mut out: BTreeMap<String, Decimal> = BTreeMap::new();
        for ord in &entry.orders {
            let oid = ord.order_id.trim().to_ascii_lowercase();
            let cid = ord.client_order_id.trim().to_ascii_lowercase();
            let trade_sum = if oid.is_empty() {
                Decimal::ZERO
            } else {
                trades_by_oid.get(&oid).copied().unwrap_or(Decimal::ZERO)
            };
            let observed = ord.executed_qty.max(Decimal::ZERO).max(trade_sum);
            if !oid.is_empty() {
                let k = format!("oid:{oid}");
                out.entry(k)
                    .and_modify(|prev| *prev = (*prev).max(observed))
                    .or_insert(observed);
            }
            if !cid.is_empty() {
                let k = format!("cid:{cid}");
                out.entry(k)
                    .and_modify(|prev| *prev = (*prev).max(observed))
                    .or_insert(observed);
            }
        }
        for (oid, trade_sum) in trades_by_oid {
            let k = format!("oid:{oid}");
            out.entry(k)
                .and_modify(|prev| *prev = (*prev).max(trade_sum))
                .or_insert(trade_sum);
        }
        out
    }

    /// 生成跨交易所聚合的委托订单、成交明细与实时仓位快照。
    pub fn snapshot(&self, max_orders: usize, max_trades: usize) -> ExchangeLedgerSnapshot {
        let guard = self.accounts.read();
        let mut statuses = Vec::with_capacity(guard.len());
        let mut positions = Vec::new();
        let mut closed_positions = Vec::new();
        let mut orders = Vec::new();
        let mut trades = Vec::new();
        let mut last_synced_at_ms = 0i64;

        for entry in guard.values() {
            last_synced_at_ms = last_synced_at_ms.max(entry.status.last_synced_at_ms);
            statuses.push(entry.status.clone());
            positions.extend(entry.positions.iter().cloned());
            closed_positions.extend(entry.closed_positions.iter().cloned());
            orders.extend(entry.orders.iter().cloned());
            trades.extend(entry.trades.iter().cloned());
        }

        statuses.sort_by(|a, b| a.account_id.cmp(&b.account_id));
        positions.sort_by_key(|a| std::cmp::Reverse(a.notional_usd));
        closed_positions.sort_by_key(|a| std::cmp::Reverse(a.closed_at_ms));
        orders.sort_by(|a, b| {
            is_open_order_status(&b.status)
                .cmp(&is_open_order_status(&a.status))
                .then_with(|| b.updated_at_ms.cmp(&a.updated_at_ms))
        });
        trades.sort_by_key(|a| std::cmp::Reverse(a.timestamp_ms));

        let open_orders_count = orders.iter().filter(|o| is_open_order_status(&o.status)).count();
        let total_orders_count = orders.len();
        let total_trades_count = trades.len();
        let open_positions_count = positions.len();
        let total_position_notional_usd = positions
            .iter()
            .fold(Decimal::ZERO, |acc, p| acc + p.notional_usd)
            .round_dp(2);
        let total_unrealized_pnl_usd = positions
            .iter()
            .fold(Decimal::ZERO, |acc, p| acc + p.unrealized_pnl_usd)
            .round_dp(4);
        let total_realized_pnl_usd = trades
            .iter()
            .fold(Decimal::ZERO, |acc, t| acc + t.realized_pnl_usd)
            .round_dp(4);
        let live_store = self.market_store.read().clone();
        let total_fees_usd = trades
            .iter()
            .fold(Decimal::ZERO, |acc, t| {
                acc + resolve_trade_fee_usd_with_store(t, live_store.as_ref())
                    .unwrap_or(Decimal::ZERO)
            })
            .round_dp(4);

        orders.truncate(max_orders);
        trades.truncate(max_trades);
        closed_positions.truncate(max_orders);

        ExchangeLedgerSnapshot {
            realized_pnl: self.settled.read().1.clone(),
            last_synced_at_ms,
            open_orders_count,
            total_orders_count,
            total_trades_count,
            open_positions_count,
            total_position_notional_usd,
            total_unrealized_pnl_usd,
            total_realized_pnl_usd,
            total_fees_usd,
            account_statuses: statuses,
            positions,
            closed_positions,
            orders,
            trades,
        }
    }
}

/// 统一通过实时 `MarketStore`（`{ASSET}/USDT`、`{ASSET}/USDC`）与本笔成交价精确折算任意币种手续费为 USD：
/// - 彻底废除 `BNB=$600, BTC=$85000, ETH=$2500` 过时硬编码猜测以及未知/空币种 `1:1 USD` 回退；
/// - 当 `fee_asset` 为空串时严格按 `(exchange, instrument, side, symbol)` 推导真实默认扣费币种；
/// - 无实时行情且无法由本笔成交价推导时严格 Fail-Closed 返回 `None`。
pub fn resolve_trade_fee_usd_with_store(
    t: &ExchangeSyncedTrade,
    store: Option<&arb_venues::market::store::MarketStore>,
) -> Option<Decimal> {
    if t.fee.is_zero() {
        return Some(Decimal::ZERO);
    }
    let resolved_asset = arb_venues::execution::venues::resolve_fee_asset_or_default(
        Some(t.fee_asset.as_str()),
        t.exchange,
        t.instrument,
        t.side,
        &t.symbol,
    )?;
    let trade_ts = t.timestamp_ms.max(1);
    if let Some(usd) = arb_venues::user_stream::try_normalize_commission_to_usd(
        t.fee.abs(),
        Some(resolved_asset.as_str()),
        &t.symbol,
        t.price,
        store,
        trade_ts,
    ) {
        let signed = if t.fee.is_sign_negative() { -usd } else { usd };
        return Some(signed.round_dp(6));
    }
    // 同步成交时间戳早于当前实时盘口最新快照时，用当前墙钟时刻二次匹配新鲜盘口标记价
    if store.is_some() {
        let wall_now = Utc::now().timestamp_millis().max(trade_ts);
        if let Some(usd) = arb_venues::user_stream::try_normalize_commission_to_usd(
            t.fee.abs(),
            Some(resolved_asset.as_str()),
            &t.symbol,
            t.price,
            store,
            wall_now,
        ) {
            let signed = if t.fee.is_sign_negative() { -usd } else { usd };
            return Some(signed.round_dp(6));
        }
    }
    None
}

/// 判断委托单状态是否仍处于挂单活跃态。
pub fn is_open_order_status(status: &str) -> bool {
    matches!(status, "OPEN" | "NEW" | "PARTIALLY_FILLED" | "LIVE")
}

/// 将各交易所原生合约或现货符号规范化为平台统一的 `BASE/QUOTE` 大写格式。
pub fn normalize_exchange_symbol(raw: &str, default_quote: &str) -> String {
    let up = raw.trim().to_uppercase();
    if up.is_empty() {
        return String::new();
    }
    if up.contains('/') {
        return up;
    }
    if up.contains('-') || up.contains('_') {
        let sep = if up.contains('-') { '-' } else { '_' };
        let parts: Vec<&str> = up.split(sep).filter(|s| !s.is_empty()).collect();
        if parts.len() >= 2 {
            return format!("{}/{}", parts[0], parts[1]);
        }
    }
    if up.len() > 4 && up.ends_with("PERP") {
        return format!("{}/USDC", &up[..up.len() - 4]);
    }
    for quote in ["FDUSD", "USDT", "USDC", "BUSD", "BTC", "ETH", "BNB"] {
        if up.len() > quote.len() && up.ends_with(quote) {
            return format!("{}/{}", &up[..up.len() - quote.len()], quote);
        }
    }
    format!("{}/{}", up, default_quote.trim().to_uppercase())
}

/// 将交易所原始秒/毫秒/微秒/纳秒时间戳统一归一化为 Unix 毫秒时间戳（`<= 0` 原样返回 `0`，严禁篡改为当前墙钟）。
#[inline]
pub(crate) fn normalize_venue_timestamp_ms(raw: i64) -> i64 {
    if raw <= 0 {
        0
    } else if (1_000_000_000..100_000_000_000).contains(&raw) {
        raw.saturating_mul(1_000)
    } else if raw >= 100_000_000_000_000_000 {
        raw / 1_000_000
    } else if raw >= 100_000_000_000_000 {
        raw / 1_000
    } else {
        raw
    }
}

fn parse_json_i64(val: Option<&Value>) -> i64 {
    let Some(v) = val else {
        return 0;
    };
    v.as_i64()
        .or_else(|| v.as_u64().map(|n| n as i64))
        .or_else(|| v.as_str()?.trim().parse::<i64>().ok())
        .unwrap_or(0)
}

fn parse_json_id_str(val: Option<&Value>) -> String {
    let Some(v) = val else {
        return String::new();
    };
    if let Some(s) = v.as_str() {
        return s.trim().to_string();
    }
    if let Some(n) = v.as_i64() {
        return n.to_string();
    }
    if let Some(n) = v.as_u64() {
        return n.to_string();
    }
    String::new()
}

/// 拉取单个实盘或测试网账户在目标交易所的真实委托订单、成交明细与合约仓位。
pub async fn fetch_account_exchange_ledger(
    client: &Client,
    query: &ExchangeLedgerQuery<'_>,
) -> AccountLedgerPullResult {
    let now_ms = Utc::now().timestamp_millis() + query.wallet.clock_offset_ms;
    let mut hl_balances: (Option<Decimal>, Option<Decimal>) = (None, None);
    let res = match query.wallet.exchange {
        ExchangeId::Binance => pull_binance_account_ledger(client, query).await,
        ExchangeId::Hyperliquid => {
            pull_hyperliquid_account_ledger(client, query, &mut hl_balances).await
        }
        ExchangeId::Okx => pull_okx_account_ledger(client, query).await,
        ExchangeId::Bybit => pull_bybit_account_ledger(client, query).await,
        ExchangeId::Astralx => pull_astralx_account_ledger(client, query).await,
        ExchangeId::Hotcoin => pull_hotcoin_account_ledger(client, query).await,
    };
    match res {
        Ok((positions, orders, trades)) => AccountLedgerPullResult {
            account_id: query.account_id.to_string(),
            exchange: query.wallet.exchange,
            synced_at_ms: now_ms,
            sync_ok: true,
            error_message: None,
            perp_wallet_balance_usd: hl_balances.0,
            perp_equity_usd: hl_balances.1,
            perp_initial_margin_usd: None,
            positions,
            orders,
            trades,
        },
        Err(err) => AccountLedgerPullResult {
            account_id: query.account_id.to_string(),
            exchange: query.wallet.exchange,
            synced_at_ms: now_ms,
            sync_ok: false,
            error_message: Some(err.to_string()),
            perp_wallet_balance_usd: None,
            perp_equity_usd: None,
            perp_initial_margin_usd: None,
            positions: Vec::new(),
            orders: Vec::new(),
            trades: Vec::new(),
        },
    }
}
