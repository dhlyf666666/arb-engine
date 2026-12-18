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
    compute_canonical_round_trip, AccountReconciliationReport, AuthoritativeFundingEvent,
    CanonicalRoundTrip, CanonicalRoundTripLedger, HistoricalRebuildInput,
    InstanceCanonicalProjection, LedgerIngestError, LedgerRebuildReport, RoundTripExecutionLink,
    RoundTripStatus,
};
pub use venue_hyperliquid::{
    parse_hyperliquid_historical_orders, parse_hyperliquid_open_orders,
    parse_hyperliquid_positions, parse_hyperliquid_user_fills, post_hl_info,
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

use venue_hyperliquid::{
    classify_hyperliquid_coin, hyperliquid_info_target, pull_hyperliquid_account_ledger,
};
use venues_cex::{
    pull_astralx_account_ledger, pull_binance_account_ledger, pull_bybit_account_ledger,
    pull_hotcoin_account_ledger, pull_okx_account_ledger,
};

pub const LEDGER_RECV_WINDOW_MS: u64 = 10_000;
const PER_ACCOUNT_ORDERS_CAP: usize = 120;
const PER_ACCOUNT_TRADES_CAP: usize = 150;
const PER_ACCOUNT_CLOSED_POSITIONS_CAP: usize = 80;
pub(crate) const MAX_BINANCE_ACTIVE_PERP_SYMBOLS: usize = 8;
pub(crate) const MAX_BINANCE_ACTIVE_SPOT_SYMBOLS: usize = 4;
pub(crate) const HL_HISTORICAL_ORDERS_FETCH_CAP: usize = 80;
pub(crate) const HL_USER_FILLS_FETCH_CAP: usize = 100;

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
        };
        store.reload_from_db();
        store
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
        let mut trades: Vec<ExchangeSyncedTrade> = trade_map.into_values().collect();
        trades.sort_by_key(|a| std::cmp::Reverse(a.timestamp_ms));
        trades.truncate(PER_ACCOUNT_TRADES_CAP);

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
        let total_fees_usd = trades
            .iter()
            .fold(Decimal::ZERO, |acc, t| acc + estimate_trade_fee_usd(t))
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

/// 按手续费计价资产将单笔成交手续费折算为 USD 量纲（消除基础币/BNB 手续费与 USDT 1:1 混加失真）。
fn estimate_trade_fee_usd(t: &ExchangeSyncedTrade) -> Decimal {
    if t.fee == Decimal::ZERO {
        return Decimal::ZERO;
    }
    let asset = t.fee_asset.trim().to_uppercase();
    if matches!(asset.as_str(), "USDT" | "USDC" | "FDUSD" | "BUSD" | "USD") {
        return t.fee;
    }
    if let Some((base, _)) = types::split_symbol(&t.symbol) {
        if base.eq_ignore_ascii_case(&asset) && t.price > Decimal::ZERO {
            return t.fee * t.price;
        }
    }
    if asset == "BNB" {
        return t.fee * dec!(600);
    }
    if asset == "BTC" {
        return t.fee * dec!(85000);
    }
    if asset == "ETH" {
        return t.fee * dec!(2500);
    }
    t.fee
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
    let now_ms = Utc::now().timestamp_millis();
    let res = match query.wallet.exchange {
        ExchangeId::Binance => pull_binance_account_ledger(client, query).await,
        ExchangeId::Hyperliquid => pull_hyperliquid_account_ledger(client, query).await,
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
            positions: Vec::new(),
            orders: Vec::new(),
            trades: Vec::new(),
        },
    }
}
