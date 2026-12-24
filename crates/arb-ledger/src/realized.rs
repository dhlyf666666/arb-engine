//! 实盘永续结算。按账户保留已核算的历史金额，重读最近的流水以吸收延迟入账。
use super::*;
use crate::types::RealizedLedgerPnl;
use crate::SettlementAccountDescriptor;
use anyhow::{ensure, Context, Result};

const DAY_MS: i64 = 86_400_000;
const INITIAL_HISTORY_MS: i64 = 30 * DAY_MS;
const BINANCE_MAX_GAP_MS: i64 = 89 * DAY_MS;
/// 币安 USD-M `/fapi/v1/income` 同时传入 `startTime` 与 `endTime` 时单次最大跨度为 7 天。
const BINANCE_INCOME_WINDOW_MS: i64 = 7 * DAY_MS;
const BINANCE_PAGE: usize = 1000;
const HL_PAGE: usize = 500;
const HL_FILL_HISTORY: usize = 10_000;
const OKX_BILLS_PAGE: usize = 100;
const BYBIT_WINDOW_MS: i64 = 7 * DAY_MS;
const BYBIT_TXLOG_PAGE: usize = 50;
const BYBIT_CLOSED_PNL_PAGE: usize = 100;
const MAX_REQUESTS_PER_STREAM: usize = 64;
/// 限制历史分页总耗时，避免结算接口拖住常规账户刷新。
const SETTLEMENT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(12);

/// 各金额保留交易所原始精度，仅在前端展示时舍入。
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Amounts {
    trading: Decimal,
    funding: Decimal,
    fees: Decimal,
}

impl Amounts {
    /// 并入互不重叠区间的金额。
    fn add(&mut self, other: &Self) {
        self.trading += other.trading;
        self.funding += other.funding;
        self.fees += other.fees;
    }

    /// 冲销已被幂等覆盖的历史分项金额。
    fn sub(&mut self, other: &Self) {
        self.trading -= other.trading;
        self.funding -= other.funding;
        self.fees -= other.fees;
    }
}

/// 构造确定性结算流水唯一键：`{exchange}:{account_id}:{category}:{symbol}:{unique_id}`（严禁使用容器当前长度或拉取批次序号！）。
pub fn canonical_settlement_key(
    exchange: ExchangeId,
    account_id: &str,
    category: &str,
    symbol: &str,
    unique_id: &str,
) -> String {
    let acct = {
        let t = account_id.trim();
        if t.is_empty() { "default" } else { t }
    };
    let cat = {
        let t = category.trim();
        if t.is_empty() { "general" } else { t }
    };
    let sym = {
        let t = symbol.trim();
        if t.is_empty() { "ALL" } else { t }
    };
    format!("{}:{}:{}:{}:{}", exchange.as_str(), acct, cat, sym, unique_id.trim())
}

/// 当交易所某类结算报文缺少原生唯一 ID 时，对固定不可变业务字段计算 128-bit 确定性摘要（跨进程/跨批次 100% 稳定一致）。
pub fn deterministic_settlement_digest(immutable_fields: &[&str]) -> String {
    let mut h1: u64 = 0xcbf29ce484222325;
    let mut h2: u64 = 0x84222325cbf29ce4;
    for field in immutable_fields {
        for &b in field.as_bytes() {
            h1 ^= b as u64;
            h1 = h1.wrapping_mul(0x100000001b3);
            h2 ^= (b ^ 0x5a) as u64;
            h2 = h2.wrapping_mul(0x100000001b3);
        }
        h1 ^= b'|' as u64;
        h1 = h1.wrapping_mul(0x100000001b3);
        h2 ^= b'#' as u64;
        h2 = h2.wrapping_mul(0x100000001b3);
    }
    format!("det-{h1:016x}{h2:016x}")
}

/// 交易所结算流水中解析出的单笔权威资金费结算记录（携带原生流水号与真实结算毫秒时间戳）。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExchangeFundingRecord {
    pub raw_event_id: String,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub funding_usd: Decimal,
    pub settled_at_ms: i64,
}

/// 交易所结算流水中按时间点记录的幂等金额分项（支持任意起点 `min_start_ms` 的精确窗口切片对账）。
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimedSettlementEntry {
    pub ts_ms: i64,
    pub trading_usd: Decimal,
    pub funding_usd: Decimal,
    pub fees_usd: Decimal,
}

/// 仅用于 `Settlement` 内部按需折算非美元手续费币种的可选实时 `MarketStore` 句柄（实现 `Debug` 兼容 `Settlement` 派生）。
#[derive(Clone, Default)]
struct OptionalMarketStore(Option<arb_venues::market::store::MarketStore>);

impl std::fmt::Debug for OptionalMarketStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.is_some() {
            "Some(MarketStore)"
        } else {
            "None"
        })
    }
}

/// 历史段为左闭右开区间，活动段每次覆盖重算；全量分项以确定性唯一键幂等收口于 `timed_entries`。
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Settlement {
    start_ms: i64,
    identity: String,
    #[serde(default)]
    account_id: String,
    replay_ms: i64,
    pub(super) through_ms: i64,
    history: Amounts,
    recent: Amounts,
    /// 窗口内按交易所原生唯一流水号幂等留存的权威资金费记录，供 `CanonicalRoundTripLedger` 归因至开仓或已平仓闭环。
    #[serde(default)]
    funding_records: BTreeMap<String, ExchangeFundingRecord>,
    /// 窗口内按 `{exchange}:{account_id}:{category}:{symbol}:{unique_id}` 幂等留存的带时间戳结算分项。
    #[serde(default)]
    timed_entries: BTreeMap<String, TimedSettlementEntry>,
    /// 跨重放窗口暂存的上一轮 `[from, old_through]` 已确认分项（仅当单页接口触顶未覆盖 `from` 时用于保护早于最老返回帧的历史条目不缩水，不持久化）。
    #[serde(skip)]
    prior_window_entries: BTreeMap<String, TimedSettlementEntry>,
    #[serde(skip)]
    prior_window_funding: BTreeMap<String, ExchangeFundingRecord>,
    /// 本轮币安结算拉取期间缓存的 `BNBUSDT` 实时美元价，仅用于折算 `BNB` 抵扣手续费（不持久化）。
    #[serde(skip)]
    bnb_usd_price: Option<Decimal>,
    /// 本轮 Hyperliquid 结算拉取的网络隔离标记（`Some(true)` 主网、`Some(false)` 测试网，防止 `@spot_idx` 跨网串扰）。
    #[serde(skip)]
    hl_is_mainnet: Option<bool>,
    /// 可选挂载的实时 `MarketStore` 引用，用于精确折算非美元手续费币种（不持久化）。
    #[serde(skip)]
    market_store: OptionalMarketStore,
}

impl Settlement {
    /// 将当前账户的累计结算金额转换为指定交易所的 `RealizedLedgerPnl` 视图。
    pub fn to_realized_pnl(&self, exchange: ExchangeId) -> RealizedLedgerPnl {
        let mut total = self.history.clone();
        total.add(&self.recent);
        RealizedLedgerPnl {
            start_ms: self.start_ms,
            through_ms: self.through_ms,
            trading_usd: total.trading,
            funding_usd: total.funding,
            fees_usd: total.fees,
            net_usd: total.trading + total.funding - total.fees,
            venues: vec![exchange],
        }
    }

    /// 构造带确定性窗口金额与权威资金费明细的 `Settlement`（供集成测试与离线回放驱动真实对账链路）。
    pub fn from_realized_pnl_and_funding(
        identity: impl Into<String>,
        pnl: &RealizedLedgerPnl,
        records: Vec<ExchangeFundingRecord>,
    ) -> Self {
        let mut funding_records = BTreeMap::new();
        for rec in records {
            funding_records.insert(rec.raw_event_id.clone(), rec);
        }
        let mut timed_entries = BTreeMap::new();
        timed_entries.insert(
            format!("seed:{}", pnl.through_ms),
            TimedSettlementEntry {
                ts_ms: pnl.through_ms,
                trading_usd: pnl.trading_usd,
                funding_usd: pnl.funding_usd,
                fees_usd: pnl.fees_usd,
            },
        );
        Self {
            start_ms: pnl.start_ms,
            identity: identity.into(),
            account_id: String::new(),
            replay_ms: pnl.start_ms,
            through_ms: pnl.through_ms,
            history: Amounts::default(),
            recent: Amounts {
                trading: pnl.trading_usd,
                funding: pnl.funding_usd,
                fees: pnl.fees_usd,
            },
            funding_records,
            timed_entries,
            prior_window_entries: BTreeMap::new(),
            prior_window_funding: BTreeMap::new(),
            bnb_usd_price: None,
            hl_is_mainnet: None,
            market_store: OptionalMarketStore(None),
        }
    }

    /// 按不早于 `min_start_ms` 的切分边界统计交易所权威结算金额，并叠加窗口内已配对现货成交的已实现价差损益。
    pub fn to_realized_pnl_since(
        &self,
        exchange: ExchangeId,
        min_start_ms: i64,
        synced_trades: &[ExchangeSyncedTrade],
    ) -> RealizedLedgerPnl {
        let eff_start_ms = self.start_ms.max(min_start_ms);
        let spot_pnl =
            compute_spot_realized_trading_pnl_window(synced_trades, eff_start_ms, self.through_ms);
        if eff_start_ms <= self.start_ms && self.timed_entries.is_empty() {
            let mut base = self.to_realized_pnl(exchange);
            base.trading_usd += spot_pnl;
            base.net_usd = base.trading_usd + base.funding_usd - base.fees_usd;
            return base;
        }
        let mut total = Amounts::default();
        if self.timed_entries.is_empty() {
            // 仅当持久化旧快照尚无逐笔时间戳分项且起点在窗口起点之后时，按 `funding_records` 聚合资金费
            for rec in self.funding_records.values() {
                if rec.settled_at_ms >= eff_start_ms && rec.settled_at_ms <= self.through_ms {
                    total.funding += rec.funding_usd;
                }
            }
        } else {
            for entry in self.timed_entries.values() {
                if entry.ts_ms >= eff_start_ms && entry.ts_ms <= self.through_ms {
                    total.trading += entry.trading_usd;
                    total.funding += entry.funding_usd;
                    total.fees += entry.fees_usd;
                }
            }
        }
        total.trading += spot_pnl;
        RealizedLedgerPnl {
            start_ms: eff_start_ms,
            through_ms: self.through_ms,
            trading_usd: total.trading,
            funding_usd: total.funding,
            fees_usd: total.fees,
            net_usd: total.trading + total.funding - total.fees,
            venues: vec![exchange],
        }
    }

    /// 返回窗口内按结算时间与流水号排序的权威资金费记录列表。
    pub fn funding_records_sorted(&self) -> Vec<ExchangeFundingRecord> {
        let mut out: Vec<ExchangeFundingRecord> = self.funding_records.values().cloned().collect();
        out.sort_by(|a, b| {
            a.settled_at_ms
                .cmp(&b.settled_at_ms)
                .then_with(|| a.raw_event_id.cmp(&b.raw_event_id))
        });
        out
    }

    fn record_funding_event(&mut self, rec: ExchangeFundingRecord) {
        if !rec.raw_event_id.trim().is_empty() && !rec.funding_usd.is_zero() {
            self.funding_records.insert(rec.raw_event_id.clone(), rec);
        }
    }
}

/// 同一快照的账户必须拥有相同的时间范围。
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Scope {
    ids: HashMap<String, String>,
    start_ms: i64,
    through_ms: i64,
}

impl Scope {
    /// 缺少任一账户的完整结果时不展示部分合计。
    pub(super) fn summary(
        &self,
        accounts: &HashMap<String, PersistedAccountLedger>,
    ) -> Option<RealizedLedgerPnl> {
        if self.ids.is_empty() {
            return None;
        }
        let mut total = Amounts::default();
        let mut venues = Vec::new();
        for (id, identity) in &self.ids {
            let entry = accounts.get(id)?;
            let item = entry.settlement.as_ref()?;
            let same_range = item.through_ms == self.through_ms && item.start_ms == self.start_ms;
            if !same_range || &item.identity != identity {
                return None;
            }
            total.add(&item.history);
            total.add(&item.recent);
            venues.push(entry.status.exchange);
        }
        venues.sort();
        venues.dedup();
        Some(RealizedLedgerPnl {
            start_ms: self.start_ms,
            through_ms: self.through_ms,
            trading_usd: total.trading,
            funding_usd: total.funding,
            fees_usd: total.fees,
            net_usd: total.trading + total.funding - total.fees,
            venues,
        })
    }
}

impl ExchangeLedgerStore {
    /// 首次回补近三十天，重启沿用原起点；全六大交易所（Binance / Hyperliquid / OKX / Bybit / AstralX / Hotcoin）主网账户 100% 纳入权威结算归因。
    pub fn settlement_scope<A: SettlementAccountDescriptor>(&self, accounts: &[A]) -> Scope {
        // 同一凭证可能登记在多个账户名下，固定选取一个账户避免重复计费。
        let mut unique: BTreeMap<String, String> = BTreeMap::new();
        for account in accounts {
            let supported = matches!(
                account.exchange(),
                ExchangeId::Binance
                    | ExchangeId::Hyperliquid
                    | ExchangeId::Okx
                    | ExchangeId::Bybit
                    | ExchangeId::Astralx
                    | ExchangeId::Hotcoin
            );
            if !supported || !account.is_mainnet() {
                continue;
            }
            let acc_id = account.account_id().to_string();
            let entry = unique
                .entry(account.physical_identity_key())
                .or_insert_with(|| acc_id.clone());
            if acc_id < *entry {
                *entry = acc_id;
            }
        }
        let ids: HashMap<_, _> = unique
            .into_iter()
            .map(|(key, id)| (id, key))
            .collect();
        let stored = self.accounts.read();
        let through_ms = Utc::now().timestamp_millis();
        let start_ms = ids
            .iter()
            .filter_map(|(id, key)| {
                stored
                    .get(id)?
                    .settlement
                    .as_ref()
                    .filter(|s| &s.identity == key)
            })
            .map(|s| s.start_ms)
            .min()
            .unwrap_or(through_ms - INITIAL_HISTORY_MS);
        Scope {
            ids,
            start_ms,
            through_ms,
        }
    }

    /// 独立拉取结算流水，结算失败不影响仓位同步。
    pub async fn sync_account(
        &self,
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        scope: &Scope,
    ) {
        let previous = self
            .accounts
            .read()
            .get(query.account_id)
            .and_then(|entry| entry.settlement.clone());
        let live_store = self.market_store_snapshot();
        let settlement = async {
            let key = scope.ids.get(query.account_id)?;
            let previous = previous.filter(|s| &s.identity == key);
            let pull = Settlement::pull_with_store(client, query, scope, previous, live_store);
            let result = tokio::time::timeout(SETTLEMENT_TIMEOUT, pull).await;
            let Ok(result) = result else {
                tracing::warn!(exchange = %query.wallet.exchange, "结算同步超时，暂停展示已实现净盈亏");
                return None;
            };
            match result {
                Ok(mut value) => {
                    value.identity = key.clone();
                    Some(value)
                }
                Err(error) => {
                    let (reason, detail) = classify_redacted_settlement_error(&error);
                    tracing::warn!(
                        exchange = %query.wallet.exchange,
                        reason,
                        detail = %detail,
                        "暂停展示已实现净盈亏"
                    );
                    None
                }
            }
        };
        let (pull, result) = tokio::join!(fetch_account_exchange_ledger(client, query), settlement);
        self.ingest_with_settlement(pull, result);
    }

    /// 无状态拉取单账户实盘账本与增量已实现结算流水（供独立对账守护进程 `arb-reconciler` 跨进程采集上报）。
    pub async fn pull_account_with_settlement(
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        scope: &Scope,
        previous: Option<Settlement>,
    ) -> (AccountLedgerPullResult, Option<Settlement>) {
        let settlement_fut = async {
            let key = scope.ids.get(query.account_id)?;
            let previous = previous.filter(|s| &s.identity == key);
            let pull = Settlement::pull(client, query, scope, previous);
            let Ok(result) = tokio::time::timeout(SETTLEMENT_TIMEOUT, pull).await else {
                tracing::warn!(exchange = %query.wallet.exchange, "结算同步超时，暂停展示已实现净盈亏");
                return None;
            };
            match result {
                Ok(mut value) => {
                    value.identity = key.clone();
                    Some(value)
                }
                Err(error) => {
                    let (reason, detail) = classify_redacted_settlement_error(&error);
                    tracing::warn!(
                        exchange = %query.wallet.exchange,
                        reason,
                        detail = %detail,
                        "暂停展示已实现净盈亏"
                    );
                    None
                }
            }
        };
        tokio::join!(fetch_account_exchange_ledger(client, query), settlement_fut)
    }

    /// 整轮结束后再切换统计区间，防止并发刷新回退。
    pub fn publish_settlement(&self, next: Scope) {
        let summary = next.summary(&self.accounts.read());
        let mut current = self.settled.write();
        if next.through_ms > current.0 {
            *current = (next.through_ms, summary);
        }
    }

    /// 读取单个同步成功账户的权威结算汇总（供控制面自动执行单账户结算对账守卫）。
    pub fn account_realized_pnl(&self, account_id: &str) -> Option<RealizedLedgerPnl> {
        let guard = self.accounts.read();
        let entry = guard.get(account_id)?;
        if !entry.status.sync_ok {
            return None;
        }
        entry
            .settlement
            .as_ref()
            .map(|s| s.to_realized_pnl(entry.status.exchange))
    }

    /// 读取单个同步成功账户窗口内的全量交易所权威资金费结算明细。
    pub fn account_funding_records(&self, account_id: &str) -> Vec<ExchangeFundingRecord> {
        let guard = self.accounts.read();
        let Some(entry) = guard.get(account_id) else {
            return Vec::new();
        };
        if !entry.status.sync_ok {
            return Vec::new();
        }
        entry
            .settlement
            .as_ref()
            .map(Settlement::funding_records_sorted)
            .unwrap_or_default()
    }

    /// 读取单个同步成功账户自 `min_start_ms` 起的权威结算汇总（包含窗口内现货已配对价差损益），
    /// 供控制面按历史切分边界对齐单账户对账窗口。
    pub fn account_realized_pnl_since(
        &self,
        account_id: &str,
        min_start_ms: i64,
    ) -> Option<RealizedLedgerPnl> {
        let guard = self.accounts.read();
        let entry = guard.get(account_id)?;
        if !entry.status.sync_ok {
            return None;
        }
        entry.settlement.as_ref().map(|s| {
            s.to_realized_pnl_since(entry.status.exchange, min_start_ms, &entry.trades)
        })
    }

    /// 读取单个同步成功账户自 `min_start_ms` 起的交易所权威资金费结算明细。
    pub fn account_funding_records_since(
        &self,
        account_id: &str,
        min_start_ms: i64,
    ) -> Vec<ExchangeFundingRecord> {
        self.account_funding_records(account_id)
            .into_iter()
            .filter(|r| r.settled_at_ms >= min_start_ms)
            .collect()
    }

    /// 读取单个同步成功账户的已同步成交明细（供权威手续费回灌）。
    pub fn account_synced_trades(&self, account_id: &str) -> Vec<ExchangeSyncedTrade> {
        let guard = self.accounts.read();
        let Some(entry) = guard.get(account_id) else {
            return Vec::new();
        };
        if !entry.status.sync_ok {
            return Vec::new();
        }
        entry.trades.clone()
    }
}

/// 基于已同步的现货成交明细计算 `[start_ms, end_ms]` 窗口内已配对买卖量的现货已实现交易损益（USD）。
pub fn compute_spot_realized_trading_pnl_window(
    trades: &[ExchangeSyncedTrade],
    start_ms: i64,
    end_ms: i64,
) -> Decimal {
    let mut by_sym: BTreeMap<String, (Decimal, Decimal, Decimal, Decimal)> = BTreeMap::new();
    for t in trades {
        if t.instrument != InstrumentType::Spot
            || t.timestamp_ms < start_ms
            || t.timestamp_ms > end_ms
            || t.qty <= Decimal::ZERO
            || t.quote_qty_usd <= Decimal::ZERO
        {
            continue;
        }
        let sym = t.symbol.trim().to_ascii_uppercase();
        let entry = by_sym.entry(sym).or_default();
        match t.side {
            Side::Buy => {
                entry.0 += t.qty;
                entry.1 += t.quote_qty_usd;
            }
            Side::Sell => {
                entry.2 += t.qty;
                entry.3 += t.quote_qty_usd;
            }
        }
    }
    let mut total = Decimal::ZERO;
    for (buy_qty, buy_usd, sell_qty, sell_usd) in by_sym.into_values() {
        let matched = buy_qty.min(sell_qty);
        if matched > Decimal::ZERO && buy_qty > Decimal::ZERO && sell_qty > Decimal::ZERO {
            let buy_vwap = buy_usd / buy_qty;
            let sell_vwap = sell_usd / sell_qty;
            total += (sell_vwap - buy_vwap) * matched;
        }
    }
    total.round_dp(6)
}

impl Settlement {
    /// 挂载实时 `MarketStore` 以支持非美元手续费币种精确折算。
    pub fn attach_market_store(&mut self, store: arb_venues::market::store::MarketStore) {
        self.market_store = OptionalMarketStore(Some(store));
    }

    /// 延迟一天封存，跨 UTC `00:00` 切换时从旧 `replay_ms`（`from`）开始重放：
    /// **严格只保留 `< from` 的历史明细与 `history` 汇总**（彻底修复此前保留 `< new_replay_ms` 却从 `from = old.replay_ms` 重放导致 `[D-2, D-1)` 整天双倍记账的缺陷）！
    fn begin(scope: &Scope, previous: Option<Self>) -> (Self, i64) {
        let old = previous.filter(|p| p.start_ms == scope.start_ms);
        let from = old.as_ref().map_or(scope.start_ms, |p| p.replay_ms);
        let yesterday = scope.through_ms.div_euclid(DAY_MS) * DAY_MS - DAY_MS;
        let new_replay_ms = yesterday.max(scope.start_ms);
        let (
            account_id,
            history,
            funding_records,
            timed_entries,
            prior_window_entries,
            prior_window_funding,
        ) = match old {
            Some(prev) => {
                let had_timed = !prev.timed_entries.is_empty();
                let mut retained_funding = BTreeMap::new();
                let mut prior_funding = BTreeMap::new();
                for (k, r) in prev.funding_records {
                    if r.settled_at_ms < from {
                        retained_funding.insert(k, r);
                    } else {
                        prior_funding.insert(k, r);
                    }
                }
                let mut retained_timed = BTreeMap::new();
                let mut prior_timed = BTreeMap::new();
                for (k, e) in prev.timed_entries {
                    if e.ts_ms < from {
                        retained_timed.insert(k, e);
                    } else {
                        prior_timed.insert(k, e);
                    }
                }
                let exact_history = if had_timed {
                    let mut h = Amounts::default();
                    for e in retained_timed.values() {
                        h.trading += e.trading_usd;
                        h.funding += e.funding_usd;
                        h.fees += e.fees_usd;
                    }
                    h
                } else {
                    prev.history
                };
                (
                    prev.account_id,
                    exact_history,
                    retained_funding,
                    retained_timed,
                    prior_timed,
                    prior_funding,
                )
            }
            None => (
                String::new(),
                Amounts::default(),
                BTreeMap::new(),
                BTreeMap::new(),
                BTreeMap::new(),
                BTreeMap::new(),
            ),
        };
        let value = Self {
            identity: String::new(),
            account_id,
            start_ms: scope.start_ms,
            through_ms: scope.through_ms,
            replay_ms: new_replay_ms,
            history,
            recent: Amounts::default(),
            funding_records,
            timed_entries,
            prior_window_entries,
            prior_window_funding,
            bnb_usd_price: None,
            hl_is_mainnet: None,
            market_store: OptionalMarketStore(None),
        };
        (value, from)
    }

    /// 当单页无游标接口（如 Hotcoin `count=100`）满页触顶且最老返回帧 `oldest_returned_ts > from` 时，
    /// 自动保留上一轮已确认且严格位于 `[from, oldest_returned_ts)` 区间内的同前缀历史分项，彻底杜绝跨零点窗口重放缩水。
    pub(crate) fn preserve_truncated_prior_entries(
        &mut self,
        exchange: ExchangeId,
        category_prefix: &str,
        symbol_filter: Option<&str>,
        from: i64,
        oldest_returned_ts: i64,
    ) {
        if oldest_returned_ts <= from {
            return;
        }
        let acct = if self.account_id.trim().is_empty() {
            "default"
        } else {
            self.account_id.trim()
        };
        let key_prefix = match symbol_filter {
            Some(sym) => format!("{}:{}:{}:{}:", exchange.as_str(), acct, category_prefix, sym),
            None => format!("{}:{}:{}:", exchange.as_str(), acct, category_prefix),
        };
        let to_restore: Vec<(String, TimedSettlementEntry)> = self
            .prior_window_entries
            .iter()
            .filter(|(k, e)| {
                k.starts_with(&key_prefix) && e.ts_ms >= from && e.ts_ms < oldest_returned_ts
            })
            .map(|(k, e)| (k.clone(), e.clone()))
            .collect();
        for (k, e) in to_restore {
            if !self.timed_entries.contains_key(&k) {
                self.record_canonical_entry(
                    k,
                    e.ts_ms,
                    &Amounts {
                        trading: e.trading_usd,
                        funding: e.funding_usd,
                        fees: e.fees_usd,
                    },
                );
            }
        }
        if category_prefix.contains("funding") || category_prefix == "perp_income" {
            let fund_restore: Vec<ExchangeFundingRecord> = self
                .prior_window_funding
                .values()
                .filter(|r| {
                    r.exchange == exchange
                        && symbol_filter.is_none_or(|s| r.symbol == s)
                        && r.settled_at_ms >= from
                        && r.settled_at_ms < oldest_returned_ts
                })
                .cloned()
                .collect();
            for rec in fund_restore {
                self.record_funding_event(rec);
            }
        }
    }

    /// 按确定性唯一键 `{exchange}:{account_id}:{category}:{symbol}:{unique_id}` 幂等写入或覆盖结算分项，
    /// 同步维护 `history`（`< replay_ms`）与 `recent`（`>= replay_ms`）严格等于 `timed_entries` 之和。
    fn record_canonical_entry(&mut self, canonical_key: String, ts: i64, amt: &Amounts) {
        if let Some(prev) = self.timed_entries.remove(&canonical_key) {
            let prev_amt = Amounts {
                trading: prev.trading_usd,
                funding: prev.funding_usd,
                fees: prev.fees_usd,
            };
            if prev.ts_ms < self.replay_ms {
                self.history.sub(&prev_amt);
            } else {
                self.recent.sub(&prev_amt);
            }
        }
        if ts < self.replay_ms {
            self.history.add(amt);
        } else {
            self.recent.add(amt);
        }
        self.timed_entries.insert(
            canonical_key,
            TimedSettlementEntry {
                ts_ms: ts,
                trading_usd: amt.trading,
                funding_usd: amt.funding,
                fees_usd: amt.fees,
            },
        );
    }

    fn convert_fee_asset_to_usd(
        &self,
        raw_fee: Decimal,
        fee_asset: &str,
        symbol: &str,
        trade_price: Decimal,
        ts_ms: i64,
    ) -> Result<Decimal> {
        if raw_fee.is_zero() {
            return Ok(Decimal::ZERO);
        }
        let clean_asset = fee_asset.trim().to_ascii_uppercase();
        if clean_asset.is_empty() {
            anyhow::bail!("结算流水手续费币种为空，拒绝按 1:1 USD 入账");
        }
        if is_usd_pegged_asset(&clean_asset) {
            return Ok(raw_fee);
        }
        if let Some((base, quote)) = arb_types::split_symbol(symbol) {
            if base.eq_ignore_ascii_case(&clean_asset)
                && trade_price > Decimal::ZERO
                && is_usd_pegged_asset(&quote.to_ascii_uppercase())
            {
                return Ok(raw_fee * trade_price);
            }
        }
        if clean_asset == "BNB" {
            if let Some(bnb_px) = self.bnb_usd_price.filter(|p| *p > Decimal::ZERO) {
                return Ok(raw_fee * bnb_px);
            }
        }
        if let Some(ref st) = self.market_store.0 {
            if let Some(usd) = arb_venues::user_stream::try_normalize_commission_to_usd(
                raw_fee.abs(),
                Some(clean_asset.as_str()),
                symbol,
                trade_price,
                Some(st),
                ts_ms.max(1),
            )
            .or_else(|| {
                arb_venues::user_stream::try_normalize_commission_to_usd(
                    raw_fee.abs(),
                    Some(clean_asset.as_str()),
                    symbol,
                    trade_price,
                    Some(st),
                    Utc::now().timestamp_millis().max(ts_ms),
                )
            }) {
                return Ok(if raw_fee.is_sign_negative() { -usd } else { usd });
            }
        }
        ensure_usd_pegged_settlement_asset(&clean_asset, raw_fee)
    }

    async fn pull(
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        scope: &Scope,
        previous: Option<Self>,
    ) -> Result<Self> {
        Self::pull_with_store(client, query, scope, previous, None).await
    }

    /// 六所统一权威已实现结算同步：覆盖 Binance、Hyperliquid、OKX、Bybit、AstralX 与 Hotcoin。
    async fn pull_with_store(
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        scope: &Scope,
        previous: Option<Self>,
        market_store: Option<arb_venues::market::store::MarketStore>,
    ) -> Result<Self> {
        let (mut value, from) = Self::begin(scope, previous);
        value.account_id = query.account_id.to_string();
        value.market_store = OptionalMarketStore(market_store);
        match query.wallet.exchange {
            ExchangeId::Binance => {
                ensure!(
                    scope.through_ms - from <= BINANCE_MAX_GAP_MS,
                    "超出收入查询期限"
                );
                value.bnb_usd_price = value
                    .market_store
                    .0
                    .as_ref()
                    .and_then(|st| st.estimate_usd_price("BNB"))
                    .filter(|p| *p > Decimal::ZERO)
                    .or(fetch_binance_bnb_usd_price(client, query.wallet.is_testnet).await);
                value
                    .read_binance_income_windowed(client, query, from)
                    .await?;
                value.pull_binance_spot_fees(client, query, from).await?;
            }
            ExchangeId::Hyperliquid => {
                let is_mainnet = !query.wallet.is_testnet;
                value.hl_is_mainnet = Some(is_mainnet);
                if let Ok((info_url, _)) = hyperliquid_info_target(query) {
                    super::venue_hyperliquid::ensure_hyperliquid_spot_meta_warmed(
                        client, &info_url, is_mainnet,
                    )
                    .await;
                }
                value
                    .read_stream(client, query, Stream::Fills, from)
                    .await?;
                value
                    .read_stream(client, query, Stream::Funding, from)
                    .await?;
            }
            ExchangeId::Okx => {
                value.pull_okx_bills_summary(client, query, from).await?;
            }
            ExchangeId::Bybit => {
                value.pull_bybit_txlog_summary(client, query, from).await?;
            }
            ExchangeId::Astralx => {
                value.pull_astralx_settlement(client, query, from).await?;
            }
            ExchangeId::Hotcoin => {
                value.pull_hotcoin_settlement(client, query, from).await?;
            }
        }
        Ok(value)
    }

    async fn pull_binance_spot_fees(
        &mut self,
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        from: i64,
    ) -> Result<()> {
        let mut spot_pairs: Vec<(String, String)> = Vec::new();
        for asset in query.spot_assets {
            let up = asset.trim().to_uppercase();
            if up.is_empty() || is_usd_pegged_asset(&up) || up == "BNB" {
                continue;
            }
            let raw = format!("{}USDT", up);
            if !spot_pairs.iter().any(|(s, _)| s == &raw) {
                spot_pairs.push((raw, up));
            }
        }
        for hint in query.hint_symbols {
            if let Some((b, q)) = arb_types::split_symbol(hint) {
                let b_up = b.trim().to_uppercase();
                let q_up = q.trim().to_uppercase();
                if is_usd_pegged_asset(&q_up) && !is_usd_pegged_asset(&b_up) {
                    let raw = format!("{}{}", b_up, q_up);
                    if !spot_pairs.iter().any(|(s, _)| s == &raw) {
                        spot_pairs.push((raw, b_up));
                    }
                }
            }
        }
        spot_pairs.truncate(MAX_BINANCE_ACTIVE_SPOT_SYMBOLS);
        if spot_pairs.is_empty() {
            return Ok(());
        }
        let spot_base = if query.wallet.is_testnet {
            "https://testnet.binance.vision"
        } else {
            "https://api.binance.com"
        };
        let mut seen = HashSet::new();
        let mut requests = 0usize;
        for (raw_sym, base_coin) in spot_pairs {
            self.pull_binance_spot_symbol_fees(
                client,
                spot_base,
                query,
                (&raw_sym, &base_coin),
                from,
                (&mut seen, &mut requests),
            )
            .await?;
        }
        Ok(())
    }

    /// 按单币对优先一次拉取最新 1000 笔现货成交，仅在满页且尚未覆盖 `from` 时按 `fromId` 向前翻页，避免 30 天逐日轮询拖慢结算同步。
    async fn pull_binance_spot_symbol_fees(
        &mut self,
        client: &Client,
        spot_base: &str,
        query: &ExchangeLedgerQuery<'_>,
        (raw_sym, base_coin): (&str, &str),
        from: i64,
        (seen, requests): (&mut HashSet<String>, &mut usize),
    ) -> Result<()> {
        let mut next_from_id: Option<i64> = None;
        loop {
            if *requests >= MAX_REQUESTS_PER_STREAM {
                break;
            }
            *requests += 1;
            let qs = match next_from_id {
                Some(fid) => format!("symbol={}&fromId={}&limit={}", raw_sym, fid, BINANCE_PAGE),
                None => format!("symbol={}&limit={}", raw_sym, BINANCE_PAGE),
            };
            let Ok(resp) =
                binance_get_json(client, spot_base, "/api/v3/myTrades", &qs, &query.wallet).await
            else {
                break;
            };
            let Some(arr) = resp.as_array() else {
                break;
            };
            if arr.is_empty() {
                break;
            }
            self.ingest_binance_spot_trade_fees(arr, raw_sym, base_coin, from, seen)?;
            if arr.len() < BINANCE_PAGE {
                break;
            }
            let min_time = arr
                .iter()
                .map(|r| parse_json_i64(r.get("time")))
                .filter(|&t| t > 0)
                .min()
                .unwrap_or(0);
            let min_id = arr
                .iter()
                .map(|r| parse_json_i64(r.get("id")))
                .filter(|&id| id > 0)
                .min()
                .unwrap_or(0);
            if min_time <= from || min_id <= 1 {
                break;
            }
            let prev_id = (min_id - BINANCE_PAGE as i64).max(0);
            if Some(prev_id) == next_from_id {
                break;
            }
            next_from_id = Some(prev_id);
        }
        Ok(())
    }

    fn ingest_binance_spot_trade_fees(
        &mut self,
        rows: &[Value],
        raw_sym: &str,
        base_coin: &str,
        from: i64,
        seen: &mut HashSet<String>,
    ) -> Result<()> {
        let norm_sym = normalize_exchange_symbol(raw_sym, "USDT");
        for row in rows {
            let tid = parse_json_id_str(row.get("id"));
            let ts = parse_json_i64(row.get("time"));
            if tid.is_empty() || ts < from || ts > self.through_ms {
                continue;
            }
            if !seen.insert(format!("{}:{}", raw_sym, tid)) {
                continue;
            }
            let fee_raw = parse_json_decimal(row.get("commission"));
            if fee_raw.is_zero() {
                continue;
            }
            let px = parse_json_decimal(row.get("price"));
            let is_buyer = row
                .get("isBuyer")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let side = if is_buyer { Side::Buy } else { Side::Sell };
            let resolved_asset = arb_venues::execution::venues::resolve_fee_asset_or_default(
                row.get("commissionAsset").and_then(Value::as_str),
                ExchangeId::Binance,
                InstrumentType::Spot,
                side,
                &norm_sym,
            )
            .unwrap_or_default();
            let fee_usd = if resolved_asset == base_coin {
                ensure!(px > Decimal::ZERO, "Binance 现货买单基础币手续费缺少成交价");
                fee_raw * px
            } else {
                self.convert_fee_asset_to_usd(fee_raw, &resolved_asset, &norm_sym, px, ts)?
            };
            let amt = Amounts {
                trading: Decimal::ZERO,
                funding: Decimal::ZERO,
                fees: fee_usd,
            };
            let key = canonical_settlement_key(
                ExchangeId::Binance,
                &self.account_id,
                "spot_fee",
                &norm_sym,
                &tid,
            );
            self.record_canonical_entry(key, ts, &amt);
        }
        Ok(())
    }

    async fn pull_okx_bills_summary(
        &mut self,
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        from: i64,
    ) -> Result<()> {
        let mut seen = HashSet::new();
        let mut requests = 0usize;
        // 1. 分页遍历近 30 天归档账单 `/api/v5/account/bills-archive`（不过滤 instType 以完整覆盖 SWAP + SPOT 手续费归因）
        self.paginate_okx_bills_endpoint(
            client,
            query,
            "/api/v5/account/bills-archive",
            from,
            &mut seen,
            &mut requests,
        )
        .await?;
        // 2. 分页遍历近 7 天实时热账单 `/api/v5/account/bills` 补齐尚未归档的最新流水，通过 `billId` 严格去重
        let recent_from = from.max(self.through_ms.saturating_sub(7 * DAY_MS));
        self.paginate_okx_bills_endpoint(
            client,
            query,
            "/api/v5/account/bills",
            recent_from,
            &mut seen,
            &mut requests,
        )
        .await?;
        Ok(())
    }

    async fn paginate_okx_bills_endpoint(
        &mut self,
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        endpoint: &str,
        begin_ms: i64,
        seen: &mut HashSet<String>,
        requests: &mut usize,
    ) -> Result<()> {
        let mut after_cursor: Option<String> = None;
        loop {
            *requests += 1;
            ensure!(*requests <= MAX_REQUESTS_PER_STREAM, "OKX 账单超过分页预算");
            let path = match after_cursor.as_deref() {
                Some(after_id) => format!(
                    "{}?begin={}&end={}&after={}&limit={}",
                    endpoint, begin_ms, self.through_ms, after_id, OKX_BILLS_PAGE
                ),
                None => format!(
                    "{}?begin={}&end={}&limit={}",
                    endpoint, begin_ms, self.through_ms, OKX_BILLS_PAGE
                ),
            };
            let resp = okx_get_json(client, &path, &query.wallet).await?;
            let Some(items) = resp.get("data").and_then(Value::as_array) else {
                break;
            };
            if items.is_empty() {
                break;
            }
            let last_cursor = self.ingest_okx_bill_rows(items, begin_ms, seen)?;
            if items.len() < OKX_BILLS_PAGE {
                break;
            }
            let Some(next_after) = last_cursor.filter(|c| Some(c.as_str()) != after_cursor.as_deref())
            else {
                break;
            };
            after_cursor = Some(next_after);
        }
        Ok(())
    }

    fn ingest_okx_bill_rows(
        &mut self,
        items: &[Value],
        from: i64,
        seen: &mut HashSet<String>,
    ) -> Result<Option<String>> {
        let mut last_bill_id = None;
        for row in items {
            let bill_id = parse_json_id_str(row.get("billId"));
            if bill_id.is_empty() {
                continue;
            }
            last_bill_id = Some(bill_id.clone());
            if !seen.insert(bill_id) {
                continue;
            }
            let ts = parse_json_i64(row.get("ts"));
            if ts < from || ts > self.through_ms {
                continue;
            }
            let inst_type = row
                .get("instType")
                .and_then(Value::as_str)
                .unwrap_or("SWAP");
            let bill_type = parse_json_id_str(row.get("type"));
            let ccy = row
                .get("ccy")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .context("OKX 账单缺少结算币种 ccy")?
                .to_uppercase();
            let raw_pnl = parse_json_decimal(row.get("pnl"));
            let raw_fee = parse_json_decimal(row.get("fee"));

            let inst_id = row
                .get("instId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_uppercase();
            let norm_sym = normalize_exchange_symbol(&inst_id, &ccy);

            if inst_type.eq_ignore_ascii_case("SPOT") {
                if raw_fee.is_zero() || (bill_type != "2" && !bill_type.is_empty()) {
                    continue;
                }
                let px = parse_json_decimal(row.get("px"));
                let fee_usd = if is_usd_pegged_asset(&ccy) {
                    -raw_fee
                } else if !ccy.is_empty() && inst_id.starts_with(&format!("{}-", ccy)) {
                    ensure!(px > Decimal::ZERO, "OKX 现货买单基础币手续费缺少成交价");
                    (-raw_fee) * px
                } else {
                    self.convert_fee_asset_to_usd(-raw_fee, &ccy, &norm_sym, px, ts)?
                };
                let bill_ref = last_bill_id.as_deref().unwrap_or_default();
                let key = canonical_settlement_key(
                    ExchangeId::Okx,
                    &self.account_id,
                    "spot_bill",
                    &norm_sym,
                    bill_ref,
                );
                self.record_canonical_entry(
                    key,
                    ts,
                    &Amounts {
                        trading: Decimal::ZERO,
                        funding: Decimal::ZERO,
                        fees: fee_usd,
                    },
                );
                continue;
            }

            if raw_pnl.is_zero() && raw_fee.is_zero() {
                continue;
            }
            let pnl_usd = if raw_pnl.is_zero() {
                Decimal::ZERO
            } else {
                ensure_usd_pegged_settlement_asset(&ccy, raw_pnl)?
            };
            let fee_usd = if raw_fee.is_zero() {
                Decimal::ZERO
            } else {
                self.convert_fee_asset_to_usd(
                    -raw_fee,
                    &ccy,
                    &norm_sym,
                    parse_json_decimal(row.get("px")),
                    ts,
                )?
            };
            let mut amt = Amounts::default();
            let category = if bill_type == "8" {
                amt.funding = pnl_usd;
                if !pnl_usd.is_zero() && !norm_sym.is_empty() {
                    let bill_ref = last_bill_id.as_deref().unwrap_or_default();
                    self.record_funding_event(ExchangeFundingRecord {
                        raw_event_id: format!("okx:bill:{bill_ref}"),
                        exchange: ExchangeId::Okx,
                        symbol: norm_sym.clone(),
                        funding_usd: pnl_usd,
                        settled_at_ms: ts,
                    });
                }
                "perp_funding"
            } else {
                amt.trading = pnl_usd;
                "perp_bill"
            };
            amt.fees = fee_usd;
            let bill_ref = last_bill_id.as_deref().unwrap_or_default();
            let key = canonical_settlement_key(
                ExchangeId::Okx,
                &self.account_id,
                category,
                &norm_sym,
                bill_ref,
            );
            self.record_canonical_entry(key, ts, &amt);
        }
        Ok(last_bill_id)
    }

    async fn pull_bybit_txlog_summary(
        &mut self,
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        from: i64,
    ) -> Result<()> {
        let base = if query.wallet.is_testnet {
            "https://api-testnet.bybit.com"
        } else {
            "https://api.bybit.com"
        };
        let mut seen_tx_ids = HashSet::new();
        let mut seen_linear_orders = HashSet::new();
        let mut seen_closed_keys = HashSet::new();
        let mut requests = 0usize;

        // 按 Bybit 官方 7 天最大查询跨度分段步进完整 30 天区间，逐窗口游标分页拉取 transaction-log（含 Spot 手续费）与 closed-pnl
        let mut win_start = from;
        while win_start <= self.through_ms {
            let win_end = (win_start + BYBIT_WINDOW_MS - 1).min(self.through_ms);
            self.paginate_bybit_txlog_window(
                client,
                base,
                query,
                (win_start, win_end, from),
                (&mut seen_tx_ids, &mut seen_linear_orders, &mut requests),
            )
            .await?;
            self.paginate_bybit_closed_pnl_window(
                client,
                base,
                query,
                (win_start, win_end, from),
                (&seen_linear_orders, &mut seen_closed_keys, &mut requests),
            )
            .await?;
            win_start = win_end + 1;
        }
        Ok(())
    }

    async fn paginate_bybit_txlog_window(
        &mut self,
        client: &Client,
        base: &str,
        query: &ExchangeLedgerQuery<'_>,
        window: (i64, i64, i64),
        state: (&mut HashSet<String>, &mut HashSet<String>, &mut usize),
    ) -> Result<()> {
        let (win_start, win_end, from) = window;
        let (seen_tx_ids, seen_linear_orders, requests) = state;
        let mut cursor: Option<String> = None;
        loop {
            *requests += 1;
            ensure!(*requests <= MAX_REQUESTS_PER_STREAM, "Bybit 结算流水超过分页预算");
            let qs = match cursor.as_deref() {
                Some(c) => format!(
                    "accountType=UNIFIED&startTime={}&endTime={}&limit={}&cursor={}",
                    win_start, win_end, BYBIT_TXLOG_PAGE, c
                ),
                None => format!(
                    "accountType=UNIFIED&startTime={}&endTime={}&limit={}",
                    win_start, win_end, BYBIT_TXLOG_PAGE
                ),
            };
            let resp =
                bybit_get_json(client, base, "/v5/account/transaction-log", &qs, &query.wallet)
                    .await?;
            let Some(items) = resp
                .get("result")
                .and_then(|r| r.get("list"))
                .and_then(Value::as_array)
            else {
                break;
            };
            if items.is_empty() {
                break;
            }
            self.ingest_bybit_txlog_rows(items, from, seen_tx_ids, seen_linear_orders)?;
            let next_cur = resp
                .get("result")
                .and_then(|r| r.get("nextPageCursor"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && Some(*s) != cursor.as_deref())
                .map(str::to_string);
            if items.len() < BYBIT_TXLOG_PAGE || next_cur.is_none() {
                break;
            }
            cursor = next_cur;
        }
        Ok(())
    }

    fn ingest_bybit_txlog_rows(
        &mut self,
        items: &[Value],
        from: i64,
        seen_tx_ids: &mut HashSet<String>,
        seen_linear_orders: &mut HashSet<String>,
    ) -> Result<()> {
        for row in items {
            let id = parse_json_id_str(row.get("id"));
            if id.is_empty() || !seen_tx_ids.insert(id.clone()) {
                continue;
            }
            let ts = parse_json_i64(row.get("transactionTime"));
            if ts < from || ts > self.through_ms {
                continue;
            }
            let category = row
                .get("category")
                .and_then(Value::as_str)
                .unwrap_or("linear");
            let tx_type = row.get("type").and_then(Value::as_str).unwrap_or("");
            let ccy = row
                .get("currency")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .context("Bybit 交易流水缺少结算币种 currency")?
                .to_uppercase();
            let raw_fee = parse_json_decimal(row.get("fee"));

            let raw_sym = row
                .get("symbol")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_uppercase();
            let norm_sym = normalize_exchange_symbol(&raw_sym, "USDT");

            if category.eq_ignore_ascii_case("spot") {
                if !tx_type.eq_ignore_ascii_case("TRADE") || raw_fee.is_zero() {
                    continue;
                }
                let px = parse_json_decimal(row.get("tradePrice"));
                let fee_usd = if is_usd_pegged_asset(&ccy) {
                    raw_fee
                } else if !ccy.is_empty() && raw_sym.starts_with(&ccy) {
                    ensure!(px > Decimal::ZERO, "Bybit 现货基础币手续费缺少成交价");
                    raw_fee * px
                } else {
                    self.convert_fee_asset_to_usd(raw_fee, &ccy, &norm_sym, px, ts)?
                };
                let key = canonical_settlement_key(
                    ExchangeId::Bybit,
                    &self.account_id,
                    "spot_txlog",
                    &norm_sym,
                    &id,
                );
                self.record_canonical_entry(
                    key,
                    ts,
                    &Amounts {
                        trading: Decimal::ZERO,
                        funding: Decimal::ZERO,
                        fees: fee_usd,
                    },
                );
                continue;
            }

            let cash_flow = parse_json_decimal(row.get("cashFlow"));
            let funding = parse_json_decimal(row.get("funding"));
            let mut amt = Amounts::default();
            let cat_tag = if tx_type.eq_ignore_ascii_case("SETTLEMENT") {
                if !funding.is_zero() {
                    amt.funding = ensure_usd_pegged_settlement_asset(&ccy, funding)?;
                    let sym = normalize_exchange_symbol(&raw_sym, &ccy);
                    if !sym.is_empty() {
                        self.record_funding_event(ExchangeFundingRecord {
                            raw_event_id: format!("bybit:txlog:{id}"),
                            exchange: ExchangeId::Bybit,
                            symbol: sym,
                            funding_usd: amt.funding,
                            settled_at_ms: ts,
                        });
                    }
                }
                "perp_funding"
            } else if tx_type.eq_ignore_ascii_case("TRADE")
                || tx_type.eq_ignore_ascii_case("LIQUIDATION")
            {
                if !cash_flow.is_zero() {
                    amt.trading = ensure_usd_pegged_settlement_asset(&ccy, cash_flow)?;
                }
                if !raw_fee.is_zero() {
                    amt.fees = self.convert_fee_asset_to_usd(
                        raw_fee,
                        &ccy,
                        &norm_sym,
                        parse_json_decimal(row.get("tradePrice")),
                        ts,
                    )?;
                }
                let ord_id = parse_json_id_str(row.get("orderId"));
                if !ord_id.is_empty() {
                    seen_linear_orders.insert(ord_id);
                }
                "perp_txlog"
            } else {
                "perp_other"
            };
            let key = canonical_settlement_key(
                ExchangeId::Bybit,
                &self.account_id,
                cat_tag,
                &norm_sym,
                &id,
            );
            self.record_canonical_entry(key, ts, &amt);
        }
        Ok(())
    }

    async fn paginate_bybit_closed_pnl_window(
        &mut self,
        client: &Client,
        base: &str,
        query: &ExchangeLedgerQuery<'_>,
        window: (i64, i64, i64),
        state: (&HashSet<String>, &mut HashSet<String>, &mut usize),
    ) -> Result<()> {
        let (win_start, win_end, from) = window;
        let (seen_linear_orders, seen_closed_keys, requests) = state;
        let mut cursor: Option<String> = None;
        loop {
            *requests += 1;
            ensure!(*requests <= MAX_REQUESTS_PER_STREAM, "Bybit 平仓损益超过分页预算");
            let qs = match cursor.as_deref() {
                Some(c) => format!(
                    "category=linear&startTime={}&endTime={}&limit={}&cursor={}",
                    win_start, win_end, BYBIT_CLOSED_PNL_PAGE, c
                ),
                None => format!(
                    "category=linear&startTime={}&endTime={}&limit={}",
                    win_start, win_end, BYBIT_CLOSED_PNL_PAGE
                ),
            };
            let Ok(resp) =
                bybit_get_json(client, base, "/v5/position/closed-pnl", &qs, &query.wallet).await
            else {
                break;
            };
            let Some(items) = resp
                .get("result")
                .and_then(|r| r.get("list"))
                .and_then(Value::as_array)
            else {
                break;
            };
            if items.is_empty() {
                break;
            }
            self.ingest_bybit_closed_pnl_rows(items, from, seen_linear_orders, seen_closed_keys);
            let next_cur = resp
                .get("result")
                .and_then(|r| r.get("nextPageCursor"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && Some(*s) != cursor.as_deref())
                .map(str::to_string);
            if items.len() < BYBIT_CLOSED_PNL_PAGE || next_cur.is_none() {
                break;
            }
            cursor = next_cur;
        }
        Ok(())
    }

    fn ingest_bybit_closed_pnl_rows(
        &mut self,
        items: &[Value],
        from: i64,
        seen_linear_orders: &HashSet<String>,
        seen_closed_keys: &mut HashSet<String>,
    ) {
        for row in items {
            let ord_id = parse_json_id_str(row.get("orderId"));
            if ord_id.is_empty() || seen_linear_orders.contains(&ord_id) {
                continue;
            }
            let ts = parse_json_i64(row.get("updatedTime").or_else(|| row.get("createdTime")));
            if ts < from || ts > self.through_ms {
                continue;
            }
            let unique_id = format!("{}:{}", ord_id, ts);
            if !seen_closed_keys.insert(unique_id.clone()) {
                continue;
            }
            let raw_sym = row
                .get("symbol")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let norm_sym = normalize_exchange_symbol(raw_sym, "USDT");
            let net_closed = parse_json_decimal(row.get("closedPnl"));
            let open_fee = parse_json_decimal(row.get("openFee"));
            let close_fee = parse_json_decimal(row.get("closeFee"));
            let total_fee = open_fee + close_fee;
            let amt = Amounts {
                trading: net_closed + total_fee,
                funding: Decimal::ZERO,
                fees: total_fee,
            };
            let key = canonical_settlement_key(
                ExchangeId::Bybit,
                &self.account_id,
                "perp_closed_pnl",
                &norm_sym,
                &unique_id,
            );
            self.record_canonical_entry(key, ts, &amt);
        }
    }

    /// AstralX 权威已实现结算同步：拉取合约收入/资金费流水与窗口内现货/永续成交明细，以确定性键幂等归因损益、资金费与手续费。
    async fn pull_astralx_settlement(
        &mut self,
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        from: i64,
    ) -> Result<()> {
        let base = "https://www.astralx.com";
        // 1. 先核验账户鉴权可达并提取活跃永续币对（Fail-Closed：若核心持仓端点鉴权/网络失败直接上浮 Err）
        let pos_val = super::venues_cex::astralx_get_json(
            client,
            base,
            "/openapi/contract/positions",
            &[],
            &query.wallet,
        )
        .await?;
        let positions = super::venues_cex::parse_astralx_perp_positions(query.account_id, &pos_val);
        let mut active_syms: Vec<String> = Vec::new();
        for p in &positions {
            if !active_syms.contains(&p.symbol) {
                active_syms.push(p.symbol.clone());
            }
        }
        for h in query.hint_symbols {
            let up = h.trim().to_ascii_uppercase();
            if !up.is_empty() && !active_syms.contains(&up) {
                active_syms.push(up);
            }
        }
        for asset in query.spot_assets {
            let up = asset.trim().to_ascii_uppercase();
            if !up.is_empty() && !is_usd_pegged_asset(&up) {
                let pair = format!("{}/USDT", up);
                if !active_syms.contains(&pair) {
                    active_syms.push(pair);
                }
            }
        }
        active_syms.truncate(8);

        // 2. 分页拉取合约收入与资金费流水 `/openapi/contract/income`（满 500 条时推进 `startTime` 续拉；触顶未覆盖 `from` 时保护已确认旧条目）
        let mut covered_perp_income = false;
        let mut inc_cursor_ms = from.max(0);
        let mut inc_oldest_ts: Option<i64> = None;
        let mut inc_truncated = false;
        for page_idx in 0..8usize {
            let income_params = [
                ("startTime", inc_cursor_ms.to_string()),
                ("endTime", self.through_ms.to_string()),
                ("limit", "500".to_string()),
            ];
            let Ok(inc_val) = super::venues_cex::astralx_get_json(
                client,
                base,
                "/openapi/contract/income",
                &income_params,
                &query.wallet,
            )
            .await
            else {
                break;
            };
            let Some(arr) = inc_val.get("data").unwrap_or(&inc_val).as_array() else {
                break;
            };
            if arr.is_empty() {
                break;
            }
            covered_perp_income = true;
            let mut page_min_ts = i64::MAX;
            let mut page_max_ts = i64::MIN;
            for r in arr {
                let t = normalize_venue_timestamp_ms(parse_json_i64(
                    r.get("time").or_else(|| r.get("timestamp")),
                ));
                if t > 0 {
                    page_min_ts = page_min_ts.min(t);
                    page_max_ts = page_max_ts.max(t);
                }
            }
            if page_min_ts < i64::MAX {
                inc_oldest_ts = Some(inc_oldest_ts.map_or(page_min_ts, |o| o.min(page_min_ts)));
            }
            self.ingest_astralx_income_rows(arr, from)?;
            if arr.len() < 500 || page_max_ts <= inc_cursor_ms || page_max_ts >= self.through_ms {
                break;
            }
            if page_idx == 7 {
                inc_truncated = true;
            }
            inc_cursor_ms = page_max_ts.saturating_add(1);
        }
        if let Some(oldest) = inc_oldest_ts.filter(|_| inc_truncated) {
            self.preserve_truncated_prior_entries(
                ExchangeId::Astralx,
                "perp_income",
                None,
                from,
                oldest,
            );
        }

        // 3. 按活跃币对分页同步现货手续费与（未由 income 覆盖时的）永续成交已实现损益/手续费
        for sym in &active_syms {
            let spot_code = to_exchange_symbol(ExchangeId::Astralx, sym, InstrumentType::Spot);
            let mut sp_cursor = from.max(0);
            let mut sp_oldest: Option<i64> = None;
            let mut sp_truncated = false;
            for page_idx in 0..8usize {
                let spot_params = [
                    ("symbol", spot_code.clone()),
                    ("startTime", sp_cursor.to_string()),
                    ("limit", "500".to_string()),
                ];
                let Ok(sp_val) = super::venues_cex::astralx_get_json(
                    client,
                    base,
                    "/openapi/myTrades",
                    &spot_params,
                    &query.wallet,
                )
                .await
                else {
                    break;
                };
                let arr = sp_val.get("data").unwrap_or(&sp_val);
                let trades = super::venues_cex::parse_binance_trades(
                    query.account_id,
                    InstrumentType::Spot,
                    arr,
                );
                if trades.is_empty() {
                    break;
                }
                let p_min = trades.iter().map(|t| t.timestamp_ms).min().unwrap_or(0);
                let p_max = trades.iter().map(|t| t.timestamp_ms).max().unwrap_or(0);
                if p_min > 0 {
                    sp_oldest = Some(sp_oldest.map_or(p_min, |o| o.min(p_min)));
                }
                self.ingest_astralx_trade_rows(&trades, from)?;
                if trades.len() < 500 || p_max <= sp_cursor || p_max >= self.through_ms {
                    break;
                }
                if page_idx == 7 {
                    sp_truncated = true;
                }
                sp_cursor = p_max.saturating_add(1);
            }
            if let Some(oldest) = sp_oldest.filter(|_| sp_truncated) {
                self.preserve_truncated_prior_entries(
                    ExchangeId::Astralx,
                    "spot_trade",
                    Some(sym),
                    from,
                    oldest,
                );
            }

            if !covered_perp_income {
                let perp_code = to_exchange_symbol(ExchangeId::Astralx, sym, InstrumentType::Perp);
                let mut pp_cursor = from.max(0);
                let mut pp_oldest: Option<i64> = None;
                let mut pp_truncated = false;
                for page_idx in 0..8usize {
                    let perp_params = [
                        ("symbol", perp_code.clone()),
                        ("startTime", pp_cursor.to_string()),
                        ("limit", "500".to_string()),
                    ];
                    let Ok(pp_val) = super::venues_cex::astralx_get_json(
                        client,
                        base,
                        "/openapi/contract/myTrades",
                        &perp_params,
                        &query.wallet,
                    )
                    .await
                    else {
                        break;
                    };
                    let arr = pp_val
                        .get("data")
                        .and_then(|d| d.get("list").or(Some(d)))
                        .unwrap_or(&pp_val);
                    let trades = super::venues_cex::parse_binance_trades(
                        query.account_id,
                        InstrumentType::Perp,
                        arr,
                    );
                    if trades.is_empty() {
                        break;
                    }
                    let p_min = trades.iter().map(|t| t.timestamp_ms).min().unwrap_or(0);
                    let p_max = trades.iter().map(|t| t.timestamp_ms).max().unwrap_or(0);
                    if p_min > 0 {
                        pp_oldest = Some(pp_oldest.map_or(p_min, |o| o.min(p_min)));
                    }
                    self.ingest_astralx_trade_rows(&trades, from)?;
                    if trades.len() < 500 || p_max <= pp_cursor || p_max >= self.through_ms {
                        break;
                    }
                    if page_idx == 7 {
                        pp_truncated = true;
                    }
                    pp_cursor = p_max.saturating_add(1);
                }
                if let Some(oldest) = pp_oldest.filter(|_| pp_truncated) {
                    self.preserve_truncated_prior_entries(
                        ExchangeId::Astralx,
                        "perp_trade",
                        Some(sym),
                        from,
                        oldest,
                    );
                }
            }
        }
        Ok(())
    }

    pub(crate) fn ingest_astralx_income_rows(&mut self, rows: &[Value], from: i64) -> Result<()> {
        let mut batch_ordinals: HashMap<String, usize> = HashMap::new();
        for row in rows {
            let ts = normalize_venue_timestamp_ms(parse_json_i64(
                row.get("time").or_else(|| row.get("timestamp")),
            ));
            if ts <= 0 || ts < from || ts > self.through_ms {
                continue;
            }
            let kind = row
                .get("incomeType")
                .or_else(|| row.get("type"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_ascii_uppercase();
            if !matches!(
                kind.as_str(),
                "REALIZED_PNL"
                    | "INSURANCE_CLEAR"
                    | "FUNDING_FEE"
                    | "COMMISSION"
                    | "COMMISSION_REBATE"
            ) {
                continue;
            }
            let raw_val = parse_json_decimal(row.get("income").or_else(|| row.get("amount")));
            if raw_val.is_zero() {
                continue;
            }
            let asset = row
                .get("asset")
                .or_else(|| row.get("currency"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .context("AstralX 收入流水缺少结算币种 asset/currency")?
                .to_ascii_uppercase();
            let raw_sym = row
                .get("symbol")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let norm_sym = normalize_exchange_symbol(raw_sym, &asset);
            let usd_val = self.convert_fee_asset_to_usd(
                raw_val,
                &asset,
                &norm_sym,
                Decimal::ZERO,
                ts,
            )?;
            let mut amt = Amounts::default();
            match kind.as_str() {
                "REALIZED_PNL" | "INSURANCE_CLEAR" => amt.trading = usd_val,
                "FUNDING_FEE" => amt.funding = usd_val,
                "COMMISSION" | "COMMISSION_REBATE" => amt.fees = -usd_val,
                _ => continue,
            }
            let native_id = parse_json_id_str(row.get("tranId").or_else(|| row.get("id")));
            let ord_id = parse_json_id_str(row.get("orderId").or_else(|| row.get("tradeId")));
            let side_str = row
                .get("side")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_ascii_uppercase();
            let ts_str = ts.to_string();
            let usd_str = usd_val.normalize().to_string();
            let unique_id = if !native_id.is_empty() {
                format!("{kind}:{native_id}")
            } else {
                let base_fp = deterministic_settlement_digest(&[
                    "astralx",
                    &self.account_id,
                    &kind,
                    &norm_sym,
                    &ord_id,
                    &side_str,
                    &ts_str,
                    &usd_str,
                ]);
                let ord_seq = {
                    let slot = batch_ordinals.entry(base_fp).or_insert(0);
                    let cur = *slot;
                    *slot += 1;
                    cur.to_string()
                };
                deterministic_settlement_digest(&[
                    "astralx",
                    &self.account_id,
                    &kind,
                    &norm_sym,
                    &ord_id,
                    &side_str,
                    &ts_str,
                    &usd_str,
                    &ord_seq,
                ])
            };
            if !amt.funding.is_zero() && !norm_sym.is_empty() {
                self.record_funding_event(ExchangeFundingRecord {
                    raw_event_id: format!("astralx:{unique_id}"),
                    exchange: ExchangeId::Astralx,
                    symbol: norm_sym.clone(),
                    funding_usd: amt.funding,
                    settled_at_ms: ts,
                });
            }
            let key = canonical_settlement_key(
                ExchangeId::Astralx,
                &self.account_id,
                "perp_income",
                &norm_sym,
                &unique_id,
            );
            self.record_canonical_entry(key, ts, &amt);
        }
        Ok(())
    }

    pub(crate) fn ingest_astralx_trade_rows(
        &mut self,
        trades: &[ExchangeSyncedTrade],
        from: i64,
    ) -> Result<()> {
        let mut batch_ordinals: HashMap<String, usize> = HashMap::new();
        for tr in trades {
            if tr.timestamp_ms <= 0 || tr.timestamp_ms < from || tr.timestamp_ms > self.through_ms {
                continue;
            }
            let resolved_asset = arb_venues::execution::venues::resolve_fee_asset_or_default(
                Some(tr.fee_asset.as_str()),
                ExchangeId::Astralx,
                tr.instrument,
                tr.side,
                &tr.symbol,
            )
            .unwrap_or_default();
            let fee_usd = if tr.fee.is_zero() {
                Decimal::ZERO
            } else {
                self.convert_fee_asset_to_usd(
                    tr.fee,
                    &resolved_asset,
                    &tr.symbol,
                    tr.price,
                    tr.timestamp_ms,
                )?
            };
            let trading_usd = if tr.instrument == InstrumentType::Perp {
                tr.realized_pnl_usd
            } else {
                Decimal::ZERO
            };
            if trading_usd.is_zero() && fee_usd.is_zero() {
                continue;
            }
            let cat = if tr.instrument == InstrumentType::Spot {
                "spot_trade"
            } else {
                "perp_trade"
            };
            let ts_str = tr.timestamp_ms.to_string();
            let px_str = tr.price.normalize().to_string();
            let qty_str = tr.qty.normalize().to_string();
            let side_tag = tr.side.as_upper();
            let unique_id = if !tr.trade_id.trim().is_empty() {
                tr.trade_id.trim().to_string()
            } else {
                let base_fp = deterministic_settlement_digest(&[
                    "astralx",
                    &self.account_id,
                    cat,
                    &tr.symbol,
                    &tr.order_id,
                    side_tag,
                    &ts_str,
                    &px_str,
                    &qty_str,
                ]);
                let ord_seq = {
                    let slot = batch_ordinals.entry(base_fp).or_insert(0);
                    let cur = *slot;
                    *slot += 1;
                    cur.to_string()
                };
                deterministic_settlement_digest(&[
                    "astralx",
                    &self.account_id,
                    cat,
                    &tr.symbol,
                    &tr.order_id,
                    side_tag,
                    &ts_str,
                    &px_str,
                    &qty_str,
                    &ord_seq,
                ])
            };
            let key = canonical_settlement_key(
                ExchangeId::Astralx,
                &self.account_id,
                cat,
                &tr.symbol,
                &unique_id,
            );
            self.record_canonical_entry(
                key,
                tr.timestamp_ms,
                &Amounts {
                    trading: trading_usd,
                    funding: Decimal::ZERO,
                    fees: fee_usd,
                },
            );
        }
        Ok(())
    }

    /// Hotcoin 权威已实现结算同步：拉取现货成交手续费、永续平仓已实现损益/手续费及资金费流水，消除零结算对账盲区。
    async fn pull_hotcoin_settlement(
        &mut self,
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        from: i64,
    ) -> Result<()> {
        let spot_base = "https://api.hotcoinfin.com";
        let perp_base = "https://api-ct.hotcoin.fit";
        let (spot_bal_res, perp_pos_res) = tokio::join!(
            super::venues_cex::hotcoin_get_json(
                client,
                spot_base,
                "api.hotcoinfin.com",
                "/v1/balance",
                InstrumentType::Spot,
                &[],
                &query.wallet,
            ),
            super::venues_cex::hotcoin_get_json(
                client,
                perp_base,
                "api-ct.hotcoin.fit",
                "/api/v1/perpetual/positions",
                InstrumentType::Perp,
                &[],
                &query.wallet,
            ),
        );
        let _ = spot_bal_res?;
        let positions =
            super::venues_cex::parse_hotcoin_perp_positions(query.account_id, &perp_pos_res?);

        let mut active_syms: Vec<String> = Vec::new();
        for p in &positions {
            if !active_syms.contains(&p.symbol) {
                active_syms.push(p.symbol.clone());
            }
        }
        for h in query.hint_symbols {
            let up = h.trim().to_ascii_uppercase();
            if !up.is_empty() && !active_syms.contains(&up) {
                active_syms.push(up);
            }
        }
        for asset in query.spot_assets {
            let up = asset.trim().to_ascii_uppercase();
            if !up.is_empty() && !is_usd_pegged_asset(&up) {
                let pair = format!("{}/USDT", up);
                if !active_syms.contains(&pair) {
                    active_syms.push(pair);
                }
            }
        }
        active_syms.truncate(8);

        for sym in &active_syms {
            let spot_code = to_exchange_symbol(ExchangeId::Hotcoin, sym, InstrumentType::Spot);
            let perp_code = to_exchange_symbol(ExchangeId::Hotcoin, sym, InstrumentType::Perp);
            let spot_extra = [("symbol", spot_code), ("count", "100".to_string())];
            let perp_fills_path = format!("/api/v1/perpetual/products/{}/fills", perp_code);
            let perp_fund_path =
                format!("/api/v1/perpetual/products/{}/funding-records", perp_code);

            let (sp_res, pp_res, fd_res) = tokio::join!(
                super::venues_cex::hotcoin_get_json(
                    client,
                    spot_base,
                    "api.hotcoinfin.com",
                    "/v1/order/matchresults",
                    InstrumentType::Spot,
                    &spot_extra,
                    &query.wallet,
                ),
                super::venues_cex::hotcoin_get_json(
                    client,
                    perp_base,
                    "api-ct.hotcoin.fit",
                    &perp_fills_path,
                    InstrumentType::Perp,
                    &[],
                    &query.wallet,
                ),
                super::venues_cex::hotcoin_get_json(
                    client,
                    perp_base,
                    "api-ct.hotcoin.fit",
                    &perp_fund_path,
                    InstrumentType::Perp,
                    &[],
                    &query.wallet,
                ),
            );
            if let Ok(sp_val) = sp_res {
                self.ingest_hotcoin_raw_trade_json(
                    &sp_val,
                    InstrumentType::Spot,
                    sym,
                    from,
                )?;
            }
            if let Ok(pp_val) = pp_res {
                self.ingest_hotcoin_raw_trade_json(
                    &pp_val,
                    InstrumentType::Perp,
                    sym,
                    from,
                )?;
            }
            if let Ok(fd_val) = fd_res {
                self.ingest_hotcoin_funding_rows(&fd_val, sym, from)?;
            }
        }
        Ok(())
    }

    pub(crate) fn ingest_hotcoin_raw_trade_json(
        &mut self,
        resp: &Value,
        instrument: InstrumentType,
        fallback_symbol: &str,
        from: i64,
    ) -> Result<()> {
        let arr_opt = resp
            .get("data")
            .and_then(|d| {
                d.get("list")
                    .or_else(|| d.get("trades"))
                    .or_else(|| d.get("matchResults"))
                    .or(Some(d))
            })
            .or(Some(resp))
            .and_then(Value::as_array);
        let Some(items) = arr_opt else {
            return Ok(());
        };
        const HOTCOIN_TRADE_PAGE_CAP: usize = 50;
        let mut oldest_ts = i64::MAX;
        let mut batch_ordinals: HashMap<String, usize> = HashMap::new();
        for item in items {
            let ts = normalize_venue_timestamp_ms(parse_json_i64(
                item.get("createdAt")
                    .or_else(|| item.get("ctime"))
                    .or_else(|| item.get("timestamp")),
            ));
            if ts <= 0 {
                continue;
            }
            oldest_ts = oldest_ts.min(ts);
            if ts < from || ts > self.through_ms {
                continue;
            }
            let raw_sym = item
                .get("contractCode")
                .or_else(|| item.get("symbol"))
                .and_then(Value::as_str)
                .unwrap_or(fallback_symbol);
            let symbol = normalize_exchange_symbol(raw_sym, "USDT");
            let side_raw = item
                .get("side")
                .or_else(|| item.get("types"))
                .or_else(|| item.get("type"))
                .and_then(Value::as_str)
                .unwrap_or("buy")
                .to_ascii_lowercase();
            let side = if side_raw.contains("sell")
                || side_raw == "open_short"
                || side_raw == "close_long"
            {
                Side::Sell
            } else {
                Side::Buy
            };
            let px = arb_venues::execution::venues::first_positive_json_decimal(
                item,
                &["filledPrice", "dealPrice", "price"],
            );
            let qty = arb_venues::execution::venues::first_positive_json_decimal(
                item,
                &["filledAmount", "dealAmount", "count", "amount"],
            );
            let fee_raw = parse_json_decimal(item.get("fees").or_else(|| item.get("fee"))).abs();
            let resolved_asset = arb_venues::execution::venues::resolve_fee_asset_or_default(
                item.get("feeCurrency")
                    .or_else(|| item.get("feeAsset"))
                    .and_then(Value::as_str),
                ExchangeId::Hotcoin,
                instrument,
                side,
                &symbol,
            )
            .unwrap_or_default();
            let fee_usd = if fee_raw.is_zero() {
                Decimal::ZERO
            } else {
                self.convert_fee_asset_to_usd(fee_raw, &resolved_asset, &symbol, px, ts)?
            };
            let trading_usd = if instrument == InstrumentType::Perp {
                parse_json_decimal(item.get("pnl").or_else(|| item.get("profit")))
            } else {
                Decimal::ZERO
            };
            if trading_usd.is_zero() && fee_usd.is_zero() {
                continue;
            }
            let cat = if instrument == InstrumentType::Spot {
                "spot_trade"
            } else {
                "perp_trade"
            };
            let native_tid = parse_json_id_str(item.get("id").or_else(|| item.get("tradeId")));
            let ord_id = parse_json_id_str(item.get("orderId").or_else(|| item.get("entrustId")));
            let side_tag = side.as_upper();
            let ts_str = ts.to_string();
            let px_str = px.normalize().to_string();
            let qty_str = qty.normalize().to_string();
            let fee_str = fee_usd.normalize().to_string();
            let unique_id = if !native_tid.is_empty() {
                native_tid
            } else {
                let base_fp = deterministic_settlement_digest(&[
                    "hotcoin",
                    &self.account_id,
                    cat,
                    &symbol,
                    &ord_id,
                    side_tag,
                    &ts_str,
                    &px_str,
                    &qty_str,
                    &fee_str,
                ]);
                let ord_seq = {
                    let slot = batch_ordinals.entry(base_fp).or_insert(0);
                    let cur = *slot;
                    *slot += 1;
                    cur.to_string()
                };
                deterministic_settlement_digest(&[
                    "hotcoin",
                    &self.account_id,
                    cat,
                    &symbol,
                    &ord_id,
                    side_tag,
                    &ts_str,
                    &px_str,
                    &qty_str,
                    &fee_str,
                    &ord_seq,
                ])
            };
            let key = canonical_settlement_key(
                ExchangeId::Hotcoin,
                &self.account_id,
                cat,
                &symbol,
                &unique_id,
            );
            self.record_canonical_entry(
                key,
                ts,
                &Amounts {
                    trading: trading_usd,
                    funding: Decimal::ZERO,
                    fees: fee_usd,
                },
            );
        }
        if items.len() >= HOTCOIN_TRADE_PAGE_CAP && oldest_ts < i64::MAX && oldest_ts > from {
            let cat = if instrument == InstrumentType::Spot {
                "spot_trade"
            } else {
                "perp_trade"
            };
            let norm_fallback = normalize_exchange_symbol(fallback_symbol, "USDT");
            self.preserve_truncated_prior_entries(
                ExchangeId::Hotcoin,
                cat,
                Some(&norm_fallback),
                from,
                oldest_ts,
            );
        }
        Ok(())
    }

    pub(crate) fn ingest_hotcoin_funding_rows(
        &mut self,
        resp: &Value,
        fallback_symbol: &str,
        from: i64,
    ) -> Result<()> {
        let arr_opt = resp
            .get("data")
            .and_then(|d| d.get("list").or(Some(d)))
            .or(Some(resp))
            .and_then(Value::as_array);
        let Some(items) = arr_opt else {
            return Ok(());
        };
        const HOTCOIN_FUNDING_PAGE_CAP: usize = 50;
        let mut oldest_ts = i64::MAX;
        let mut batch_ordinals: HashMap<String, usize> = HashMap::new();
        for row in items {
            let ts = normalize_venue_timestamp_ms(parse_json_i64(
                row.get("time")
                    .or_else(|| row.get("ctime"))
                    .or_else(|| row.get("createdAt")),
            ));
            if ts <= 0 {
                continue;
            }
            oldest_ts = oldest_ts.min(ts);
            if ts < from || ts > self.through_ms {
                continue;
            }
            let funding_raw = parse_json_decimal(
                row.get("funding")
                    .or_else(|| row.get("fundingFee"))
                    .or_else(|| row.get("amount")),
            );
            if funding_raw.is_zero() {
                continue;
            }
            let ccy = row
                .get("currency")
                .or_else(|| row.get("asset"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .context("Hotcoin 资金费流水缺少结算币种 currency/asset")?
                .to_ascii_uppercase();
            let raw_sym = row
                .get("contractCode")
                .or_else(|| row.get("symbol"))
                .and_then(Value::as_str)
                .unwrap_or(fallback_symbol);
            let norm_sym = normalize_exchange_symbol(raw_sym, &ccy);
            let funding_usd = ensure_usd_pegged_settlement_asset(&ccy, funding_raw)?;
            let native_id = parse_json_id_str(row.get("id").or_else(|| row.get("tranId")));
            let ord_id = parse_json_id_str(row.get("orderId").or_else(|| row.get("positionId")));
            let side_str = row
                .get("side")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_ascii_uppercase();
            let ts_str = ts.to_string();
            let fund_str = funding_usd.normalize().to_string();
            let unique_id = if !native_id.is_empty() {
                native_id
            } else {
                let base_fp = deterministic_settlement_digest(&[
                    "hotcoin",
                    &self.account_id,
                    "perp_funding",
                    &norm_sym,
                    &ord_id,
                    &side_str,
                    &ts_str,
                    &fund_str,
                ]);
                let ord_seq = {
                    let slot = batch_ordinals.entry(base_fp).or_insert(0);
                    let cur = *slot;
                    *slot += 1;
                    cur.to_string()
                };
                deterministic_settlement_digest(&[
                    "hotcoin",
                    &self.account_id,
                    "perp_funding",
                    &norm_sym,
                    &ord_id,
                    &side_str,
                    &ts_str,
                    &fund_str,
                    &ord_seq,
                ])
            };
            if !norm_sym.is_empty() {
                self.record_funding_event(ExchangeFundingRecord {
                    raw_event_id: format!("hotcoin:funding:{unique_id}"),
                    exchange: ExchangeId::Hotcoin,
                    symbol: norm_sym.clone(),
                    funding_usd,
                    settled_at_ms: ts,
                });
            }
            let key = canonical_settlement_key(
                ExchangeId::Hotcoin,
                &self.account_id,
                "perp_funding",
                &norm_sym,
                &unique_id,
            );
            self.record_canonical_entry(
                key,
                ts,
                &Amounts {
                    trading: Decimal::ZERO,
                    funding: funding_usd,
                    fees: Decimal::ZERO,
                },
            );
        }
        if items.len() >= HOTCOIN_FUNDING_PAGE_CAP && oldest_ts < i64::MAX && oldest_ts > from {
            let norm_fallback = normalize_exchange_symbol(fallback_symbol, "USDT");
            self.preserve_truncated_prior_entries(
                ExchangeId::Hotcoin,
                "perp_funding",
                Some(&norm_fallback),
                from,
                oldest_ts,
            );
        }
        Ok(())
    }

    /// 按币安 `/fapi/v1/income` 最大 7 天查询跨度分段拉取全量收入流水，全分段共享去重集与分页请求预算。
    async fn read_binance_income_windowed(
        &mut self,
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        from: i64,
    ) -> Result<()> {
        let mut seen = HashSet::new();
        let mut requests = 0usize;
        for (win_start, win_end) in binance_income_windows(from, self.through_ms) {
            self.read_stream_window(
                client,
                query,
                Stream::Income,
                (win_start, win_end),
                (&mut seen, &mut requests),
            )
            .await?;
        }
        Ok(())
    }

    /// 满页时对闭区间二分，防止同毫秒多笔成交跨页遗漏。无法证明完整时拒绝入账。
    async fn read_stream(
        &mut self,
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        stream: Stream,
        from: i64,
    ) -> Result<()> {
        let mut seen = HashSet::new();
        let mut requests = 0usize;
        self.read_stream_window(
            client,
            query,
            stream,
            (from, self.through_ms),
            (&mut seen, &mut requests),
        )
        .await
    }

    async fn read_stream_window(
        &mut self,
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        stream: Stream,
        initial: (i64, i64),
        (seen, requests): (&mut HashSet<String>, &mut usize),
    ) -> Result<()> {
        let mut windows = vec![initial];
        let mut count = 0usize;
        while let Some((start, end)) = windows.pop() {
            *requests += 1;
            ensure!(*requests <= MAX_REQUESTS_PER_STREAM, "超过分页预算");
            let response = stream.fetch(client, query, start, end).await?;
            let rows = response.as_array().context("流水格式错误")?;
            let limit = if stream == Stream::Income {
                BINANCE_PAGE
            } else {
                HL_PAGE
            };
            if rows.len() >= limit {
                ensure!(start < end, "单毫秒流水超限");
                let mid = start + (end - start) / 2;
                windows.extend([(mid + 1, end), (start, mid)]);
                continue;
            }
            count += rows.len();
            if stream == Stream::Fills {
                ensure!(count < HL_FILL_HISTORY, "成交历史可能已截断");
            }
            for row in rows {
                self.include(stream, row, start..=end, seen)?;
            }
        }
        Ok(())
    }

    /// 交易所唯一键仅在本账户本流水内去重，历史重放使用覆盖语义。
    fn include(
        &mut self,
        stream: Stream,
        row: &Value,
        range: std::ops::RangeInclusive<i64>,
        seen: &mut HashSet<String>,
    ) -> Result<()> {
        let time = row["time"].as_i64().context("缺少结算时间")?;
        ensure!(range.contains(&time), "结算时间超出请求区间");
        let Some((id, amount)) =
            stream.parse_with_context(row, self.bnb_usd_price, self.hl_is_mainnet)?
        else {
            return Ok(());
        };
        if seen.insert(id.clone()) {
            let (ex, cat, sym) = match stream {
                Stream::Income => {
                    let raw_sym = row
                        .get("symbol")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    (
                        ExchangeId::Binance,
                        "perp_income",
                        normalize_exchange_symbol(raw_sym, "USDT"),
                    )
                }
                Stream::Fills => {
                    let coin = row["coin"].as_str().unwrap_or_default();
                    let (sym, inst) = super::venue_hyperliquid::classify_hyperliquid_coin_for_network(
                        coin,
                        self.hl_is_mainnet,
                    );
                    let cat = if inst == InstrumentType::Spot {
                        "spot_fill"
                    } else {
                        "perp_fill"
                    };
                    (ExchangeId::Hyperliquid, cat, sym)
                }
                Stream::Funding => {
                    let coin = row["delta"]["coin"].as_str().unwrap_or_default();
                    let (sym, _) = super::venue_hyperliquid::classify_hyperliquid_coin_for_network(
                        coin,
                        self.hl_is_mainnet,
                    );
                    (ExchangeId::Hyperliquid, "perp_funding", sym)
                }
            };
            let key = canonical_settlement_key(ex, &self.account_id, cat, &sym, &id);
            self.record_canonical_entry(key, time, &amount);
            if !amount.funding.is_zero() && !sym.is_empty() {
                match stream {
                    Stream::Income => {
                        self.record_funding_event(ExchangeFundingRecord {
                            raw_event_id: format!("binance:{id}"),
                            exchange: ExchangeId::Binance,
                            symbol: sym,
                            funding_usd: amount.funding,
                            settled_at_ms: time,
                        });
                    }
                    Stream::Funding => {
                        self.record_funding_event(ExchangeFundingRecord {
                            raw_event_id: format!("hyperliquid:{id}"),
                            exchange: ExchangeId::Hyperliquid,
                            symbol: sym,
                            funding_usd: amount.funding,
                            settled_at_ms: time,
                        });
                    }
                    Stream::Fills => {}
                }
            }
        }
        Ok(())
    }
}

/// 将 `[from, through_ms]` 切分为不超过币安 7 天上限的闭区间分片。
fn binance_income_windows(from: i64, through_ms: i64) -> Vec<(i64, i64)> {
    if from > through_ms {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut win_start = from;
    while win_start <= through_ms {
        let win_end = win_start
            .saturating_add(BINANCE_INCOME_WINDOW_MS - 1)
            .min(through_ms);
        out.push((win_start, win_end));
        if win_end == through_ms {
            break;
        }
        win_start = win_end.saturating_add(1);
    }
    out
}

/// 对结算拉取错误做 URL/签名脱敏并归类，确保日志既可定位具体原因又绝不泄露凭据或签名查询串。
fn classify_redacted_settlement_error(error: &anyhow::Error) -> (&'static str, String) {
    let raw = format!("{:#}", error);
    let mut redacted = String::with_capacity(raw.len().min(180));
    for token in raw.split_whitespace() {
        if !redacted.is_empty() {
            redacted.push(' ');
        }
        if token.contains("http://")
            || token.contains("https://")
            || token.contains("signature=")
            || token.contains("apiKey=")
        {
            let prefix = token.split('?').next().unwrap_or("<redacted>");
            redacted.push_str(prefix);
            if token.contains('?') {
                redacted.push_str("?<redacted>");
            }
        } else {
            redacted.push_str(token);
        }
        if redacted.len() >= 180 {
            redacted.truncate(180);
            break;
        }
    }
    let lower = redacted.to_ascii_lowercase();
    let is_network = error.is::<reqwest::Error>()
        || lower.contains("transport error")
        || lower.contains("timed out")
        || lower.contains("http 5")
        || lower.contains("429")
        || lower.contains("502")
        || lower.contains("503")
        || lower.contains("504");
    let reason = if is_network {
        "网络请求失败"
    } else {
        "结算流水不完整"
    };
    (reason, redacted)
}

fn is_usd_pegged_asset(asset: &str) -> bool {
    matches!(
        asset,
        "USDT" | "USDC" | "FDUSD" | "BUSD" | "USD" | "USDE" | "DAI" | "USDH"
    )
}

fn ensure_usd_pegged_settlement_asset(asset: &str, amount: Decimal) -> Result<Decimal> {
    if is_usd_pegged_asset(asset) {
        Ok(amount)
    } else {
        anyhow::bail!("无法精确折算非美元计价结算币种: {}", asset)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[derive(Debug)]
enum Stream {
    Income,
    Fills,
    Funding,
}

impl Stream {
    /// 使用账户原有签名及地址读取指定毫秒区间。
    async fn fetch(
        self,
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        start: i64,
        end: i64,
    ) -> Result<Value> {
        if self == Self::Income {
            let params = format!("startTime={start}&endTime={end}&limit={BINANCE_PAGE}");
            return binance_get_json(
                client,
                "https://fapi.binance.com",
                "/fapi/v1/income",
                &params,
                &query.wallet,
            )
            .await;
        }
        let (url, user) = hyperliquid_info_target(query)?;
        let kind = if self == Self::Fills {
            "userFillsByTime"
        } else {
            "userFunding"
        };
        post_hl_info(
            client,
            &url,
            json!({"type":kind, "user":user, "startTime":start, "endTime":end}),
        )
        .await
    }

    /// 严格读取十进制金额，缺失字段或无法折算的费用币种会使当批失效。
    #[allow(dead_code)]
    fn parse(self, row: &Value) -> Result<Option<(String, Amounts)>> {
        self.parse_with_bnb_price(row, None)
    }

    /// 严格读取十进制金额；当币安合约佣金以 `BNB` 抵扣且传入有效实时 `BNBUSDT` 价格时按实时美元价精确折算，否则严格 Fail-Closed。
    fn parse_with_bnb_price(
        self,
        row: &Value,
        bnb_usd_price: Option<Decimal>,
    ) -> Result<Option<(String, Amounts)>> {
        self.parse_with_context(row, bnb_usd_price, None)
    }

    fn parse_with_context(
        self,
        row: &Value,
        bnb_usd_price: Option<Decimal>,
        hl_is_mainnet: Option<bool>,
    ) -> Result<Option<(String, Amounts)>> {
        let mut amount = Amounts::default();
        let key = match self {
            Self::Income => {
                let kind = row["incomeType"].as_str().context("缺少收入类型")?;
                if !matches!(
                    kind,
                    "REALIZED_PNL"
                        | "INSURANCE_CLEAR"
                        | "FUNDING_FEE"
                        | "COMMISSION"
                        | "COMMISSION_REBATE"
                ) {
                    return Ok(None);
                }
                let raw_val = money(&row["income"])?;
                let asset = row
                    .get("asset")
                    .and_then(Value::as_str)
                    .context("缺少结算币种")?
                    .trim()
                    .to_uppercase();
                let is_bnb_commission = matches!(kind, "COMMISSION" | "COMMISSION_REBATE")
                    && asset == "BNB";
                let usd_val = if is_bnb_commission {
                    if let Some(px) = bnb_usd_price.filter(|p| *p > Decimal::ZERO) {
                        raw_val * px
                    } else {
                        ensure_usd_pegged_settlement_asset(&asset, raw_val)?
                    }
                } else {
                    ensure_usd_pegged_settlement_asset(&asset, raw_val)?
                };
                match kind {
                    "REALIZED_PNL" | "INSURANCE_CLEAR" => amount.trading = usd_val,
                    "FUNDING_FEE" => amount.funding = usd_val,
                    "COMMISSION" | "COMMISSION_REBATE" => amount.fees = -usd_val,
                    _ => return Ok(None),
                }
                let id = parse_json_id_str(row.get("tranId"));
                ensure!(!id.is_empty(), "缺少流水号");
                format!("{kind}:{id}")
            }
            Self::Fills => {
                let coin = row["coin"].as_str().context("缺少合约")?;
                let (sym, inst) = super::venue_hyperliquid::classify_hyperliquid_coin_for_network(
                    coin,
                    hl_is_mainnet,
                );
                if inst == InstrumentType::Spot {
                    // 现货无衍生品已实现平仓盈亏（trading=0），但若携带成交号与手续费明细则必须计入套利双腿 Spot 手续费归因
                    if row.get("fee").is_none() || row.get("tid").is_none() {
                        return Ok(None);
                    }
                    let id = parse_json_id_str(row.get("tid"));
                    if id.is_empty() {
                        return Ok(None);
                    }
                    let raw_fee = money(&row["fee"])?;
                    let raw_fee_tok = row
                        .get("feeToken")
                        .and_then(Value::as_str)
                        .context("缺少手续费币种")?;
                    let fee_tok =
                        arb_venues::execution::venues::hyperliquid::canonical_hl_spot_token(
                            raw_fee_tok,
                        );
                    amount.fees = if is_usd_pegged_asset(&fee_tok) {
                        raw_fee
                    } else {
                        let px = parse_json_decimal(row.get("px"));
                        let can_mul_trade_px = match arb_types::split_symbol(&sym) {
                            Some((base, quote)) if !base.starts_with('@') => {
                                base.eq_ignore_ascii_case(&fee_tok)
                                    && is_usd_pegged_asset(&quote.to_ascii_uppercase())
                            }
                            _ => false,
                        };
                        if px > Decimal::ZERO && can_mul_trade_px {
                            raw_fee * px
                        } else {
                            ensure_usd_pegged_settlement_asset(&fee_tok, raw_fee)?
                        }
                    };
                    return Ok(Some((format!("spot:{coin}:{id}"), amount)));
                }
                let id = parse_json_id_str(row.get("tid"));
                ensure!(!id.is_empty(), "缺少成交号");
                amount.trading = money(&row["closedPnl"])?;
                let raw_fee = money(&row["fee"])?;
                let raw_fee_tok = row
                    .get("feeToken")
                    .and_then(Value::as_str)
                    .context("缺少手续费币种")?;
                let fee_tok =
                    arb_venues::execution::venues::hyperliquid::canonical_hl_spot_token(
                        raw_fee_tok,
                    );
                amount.fees = ensure_usd_pegged_settlement_asset(&fee_tok, raw_fee)?;
                format!("{coin}:{id}")
            }
            Self::Funding => {
                let delta = &row["delta"];
                ensure!(delta["type"] == "funding", "资金费类型错误");
                amount.funding = money(&delta["usdc"])?;
                let coin = delta["coin"].as_str().context("缺少资金费合约")?;
                let hash = row["hash"].as_str().context("缺少资金费流水号")?;
                format!("{}:{coin}:{hash}", row["time"])
            }
        };
        Ok(Some((key, amount)))
    }
}

/// 拉取币安公开 `BNBUSDT` 实时价格，供合约/现货 `BNB` 抵扣手续费精确折算为 USD；拉取失败时返回 `None` 维持 Fail-Closed。
async fn fetch_binance_bnb_usd_price(client: &Client, is_testnet: bool) -> Option<Decimal> {
    let base = if is_testnet {
        "https://testnet.binance.vision"
    } else {
        "https://api.binance.com"
    };
    let url = format!("{base}/api/v3/ticker/price?symbol=BNBUSDT");
    let resp = client.get(&url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let val: Value = resp.json().await.ok()?;
    let px = parse_json_decimal(val.get("price"));
    (px > Decimal::ZERO).then_some(px)
}

/// 按原始小数字符串入账，防止空值被当成零。
fn money(value: &Value) -> Result<Decimal> {
    Ok(value.as_str().context("缺少结算金额")?.trim().parse()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 同一窗口重复拉取、迟到入账及跨日切换都不能重复累计。
    #[test]
    fn replay_keeps_original_precision_and_handles_late_fees() {
        let mut scope = Scope {
            start_ms: 1,
            through_ms: 3 * DAY_MS,
            ..Default::default()
        };
        let (mut first, from) = Settlement::begin(&scope, None);
        let mut seen = HashSet::new();
        let profit = json!({"time":1,"tranId":5,"incomeType":"REALIZED_PNL","income":"1.12345678","asset":"USDT"});
        let fee = json!({"time":2*DAY_MS,"tranId":5,"incomeType":"COMMISSION","income":"-0.02","asset":"USDT"});
        for row in [&profit, &fee, &fee] {
            first
                .include(Stream::Income, row, from..=scope.through_ms, &mut seen)
                .unwrap();
        }
        assert_eq!(first.history.trading, dec!(1.12345678));
        assert_eq!(first.recent.fees, dec!(0.02));
        scope.through_ms += DAY_MS;
        let (mut next, since) = Settlement::begin(&scope, Some(first));
        assert_eq!(since, 2 * DAY_MS);
        let late = json!({"time":since,"tranId":8,"incomeType":"FUNDING_FEE","income":"-0.001","asset":"USDT"});
        let rebate = json!({"time":since,"tranId":7,"incomeType":"COMMISSION_REBATE","income":"0.005","asset":"USDT"});
        let mut seen = HashSet::new();
        for row in [&late, &rebate, &fee] {
            next.include(Stream::Income, row, since..=scope.through_ms, &mut seen)
                .unwrap();
        }
        assert_eq!(next.history.trading, dec!(1.12345678));
        assert_eq!(next.history.funding, dec!(-0.001));
        assert_eq!(next.history.fees, dec!(0.015));
        assert_eq!(next.recent.fees, Decimal::ZERO);
    }

    /// 用交易所原始符号验证未平仓手续费、负佣金和已结资金费。
    #[test]
    fn hl_open_close_funding_and_exclusions() {
        let mut value = Settlement::default();
        let mut seen = HashSet::new();
        let open =
            json!({"time":1,"coin":"LTC","tid":10,"closedPnl":"0","fee":"0.01","feeToken":"USDC"});
        let close = json!({"time":2,"coin":"LTC","tid":11,"closedPnl":"-0.3","fee":"-0.002","feeToken":" USDC"});
        let funding = json!({"time":3,"hash":"sample","delta":{"coin":"LTC","type":"funding","usdc":" 0.01"}});
        for row in [&open, &close, &close] {
            value.include(Stream::Fills, row, 1..=3, &mut seen).unwrap();
        }
        for _ in 0..2 {
            value
                .include(Stream::Funding, &funding, 1..=3, &mut seen)
                .unwrap();
        }
        assert_eq!(value.recent.trading, dec!(-0.3));
        assert_eq!(value.recent.fees, dec!(0.008));
        assert_eq!(value.recent.funding, dec!(0.01));
        assert!(Stream::Fills
            .parse(&json!({"coin":"@4"}))
            .unwrap()
            .is_none());
        assert!(Stream::Income
            .parse(&json!({"incomeType":"TRANSFER"}))
            .unwrap()
            .is_none());
        let bnb = json!({"incomeType":"COMMISSION","asset":"BNB","income":"-0.02","tranId":11});
        assert!(Stream::Income.parse(&bnb).is_err());
        assert!(Stream::Fills
            .parse(&json!({"coin":"LTC","tid":12}))
            .is_err());
    }

    /// 构造两所同一批次的空仓账本，确保用户看不到账户标识。
    fn pull(id: &str, exchange: ExchangeId) -> AccountLedgerPullResult {
        AccountLedgerPullResult {
            account_id: id.to_owned(),
            exchange,
            synced_at_ms: 100,
            sync_ok: true,
            error_message: None,
            perp_wallet_balance_usd: None,
            perp_equity_usd: None,
            perp_initial_margin_usd: None,
            positions: vec![],
            orders: vec![],
            trades: vec![],
        }
    }

    #[test]
    fn persisted_summary_is_independent_of_trade_caps_and_requires_all_accounts() {
        #[derive(Clone, Default)]
        struct MemLedgerDb(Arc<RwLock<HashMap<String, String>>>);
        impl crate::LedgerStorageBackend for MemLedgerDb {
            fn load_exchange_ledgers_json(&self) -> anyhow::Result<Vec<String>> {
                Ok(self.0.read().values().cloned().collect())
            }
            fn upsert_exchange_ledger_json(
                &self,
                account_id: &str,
                _exchange: &str,
                _updated_at_ms: i64,
                payload_json: &str,
            ) -> anyhow::Result<()> {
                self.0.write().insert(account_id.to_owned(), payload_json.to_owned());
                Ok(())
            }
            fn delete_exchange_ledger(&self, account_id: &str) -> anyhow::Result<bool> {
                Ok(self.0.write().remove(account_id).is_some())
            }
        }
        let db = MemLedgerDb::default();
        let store = ExchangeLedgerStore::new_with_db(Some(db.clone()));
        let mut scope = Scope {
            start_ms: 1,
            through_ms: 100,
            ..Default::default()
        };
        for (id, venue) in [
            ("first", ExchangeId::Binance),
            ("second", ExchangeId::Hyperliquid),
        ] {
            scope.ids.insert(id.to_owned(), id.to_owned());
            let (mut entry, _) = Settlement::begin(&scope, None);
            entry.identity = id.to_owned();
            entry.recent = Amounts {
                trading: dec!(-0.15),
                funding: dec!(-0.00615),
                fees: dec!(0.3493),
            };
            store.ingest_with_settlement(pull(id, venue), Some(entry));
        }
        let restored = ExchangeLedgerStore::new_with_db(Some(db));
        let failed_scope = Scope {
            ids: scope.ids.clone(),
            start_ms: 1,
            through_ms: 101,
        };
        restored.publish_settlement(scope);
        let pnl = restored.snapshot(0, 0).realized_pnl.unwrap();
        assert_eq!(pnl.net_usd, dec!(-1.0109));
        assert_eq!(pnl.venues.len(), 2);
        assert!(!serde_json::to_string(&pnl).unwrap().contains("first"));
        let (mut partial, _) = Settlement::begin(&failed_scope, None);
        partial.identity = "first".to_owned();
        restored.ingest_with_settlement(pull("first", ExchangeId::Binance), Some(partial));
        assert_eq!(
            restored.snapshot(0, 0).realized_pnl.unwrap().through_ms,
            100
        );
        restored.publish_settlement(failed_scope);
        assert!(restored.snapshot(0, 0).realized_pnl.is_none());
    }

    #[test]
    fn okx_bills_archive_pagination_and_spot_fee_attribution_work() {
        let scope = Scope {
            start_ms: 1_000,
            through_ms: 30 * DAY_MS,
            ..Default::default()
        };
        let (mut s, from) = Settlement::begin(&scope, None);
        let mut seen = HashSet::new();
        let page_1 = vec![
            json!({
                "billId": "9003",
                "ts": (29 * DAY_MS + 500).to_string(),
                "instType": "SWAP",
                "instId": "BTC-USDT-SWAP",
                "type": "2",
                "ccy": "USDT",
                "pnl": "12.50",
                "fee": "-0.45"
            }),
            json!({
                "billId": "9002",
                "ts": (15 * DAY_MS).to_string(),
                "instType": "SPOT",
                "instId": "ETH-USDT",
                "type": "2",
                "ccy": "ETH",
                "px": "2500",
                "pnl": "0",
                "fee": "-0.001"
            }),
        ];
        let page_2 = vec![
            // 重复 billId 9002（模拟 bills 与 bills-archive 重叠区间去重）
            json!({
                "billId": "9002",
                "ts": (15 * DAY_MS).to_string(),
                "instType": "SPOT",
                "instId": "ETH-USDT",
                "type": "2",
                "ccy": "ETH",
                "px": "2500",
                "pnl": "0",
                "fee": "-0.001"
            }),
            json!({
                "billId": "9001",
                "ts": (5 * DAY_MS).to_string(),
                "instType": "SWAP",
                "instId": "BTC-USDT-SWAP",
                "type": "8",
                "ccy": "USDT",
                "pnl": "3.20",
                "fee": "0"
            }),
        ];
        let c1 = s.ingest_okx_bill_rows(&page_1, from, &mut seen).unwrap();
        assert_eq!(c1.as_deref(), Some("9002"));
        let c2 = s.ingest_okx_bill_rows(&page_2, from, &mut seen).unwrap();
        assert_eq!(c2.as_deref(), Some("9001"));

        let total_trading = s.history.trading + s.recent.trading;
        let total_funding = s.history.funding + s.recent.funding;
        let total_fees = s.history.fees + s.recent.fees;
        assert_eq!(total_trading, dec!(12.50));
        assert_eq!(total_funding, dec!(3.20));
        // 0.45 USDT swap fee + 0.001 ETH * 2500 = 2.95 USD total fees
        assert_eq!(total_fees, dec!(2.95));
    }

    #[test]
    fn bybit_30d_txlog_and_closed_pnl_deduplicate_orders_and_attribute_spot_fees() {
        let scope = Scope {
            start_ms: 1_000,
            through_ms: 30 * DAY_MS,
            ..Default::default()
        };
        let (mut s, from) = Settlement::begin(&scope, None);
        let mut seen_tx = HashSet::new();
        let mut seen_orders = HashSet::new();
        let mut seen_closed = HashSet::new();

        let tx_rows = vec![
            // Spot 买入成交：cashFlow=-95000 是本金交割绝不能计入 trading PnL，但 fee=9.5 USDT 必须计入 fees！
            json!({
                "id": "tx-spot-1",
                "transactionTime": (10 * DAY_MS).to_string(),
                "category": "spot",
                "symbol": "BTCUSDT",
                "type": "TRADE",
                "currency": "USDT",
                "cashFlow": "-95000",
                "fee": "9.5"
            }),
            // Linear 合约平仓成交（orderId = ord-lin-1）
            json!({
                "id": "tx-lin-1",
                "transactionTime": (12 * DAY_MS).to_string(),
                "category": "linear",
                "symbol": "BTCUSDT",
                "orderId": "ord-lin-1",
                "type": "TRADE",
                "currency": "USDT",
                "cashFlow": "45.0",
                "fee": "5.0"
            }),
        ];
        s.ingest_bybit_txlog_rows(&tx_rows, from, &mut seen_tx, &mut seen_orders)
            .unwrap();

        let closed_rows = vec![
            // 已在 transaction-log 出现过的 ord-lin-1 必须被去重跳过，杜绝双重入账
            json!({
                "orderId": "ord-lin-1",
                "updatedTime": (12 * DAY_MS).to_string(),
                "closedPnl": "40.0",
                "openFee": "0",
                "closeFee": "5.0"
            }),
            // 仅在 25 天前 closed-pnl 归档出现的历史单 ord-lin-old
            json!({
                "orderId": "ord-lin-old",
                "updatedTime": (3 * DAY_MS).to_string(),
                "closedPnl": "18.0",
                "openFee": "1.0",
                "closeFee": "1.0"
            }),
        ];
        s.ingest_bybit_closed_pnl_rows(&closed_rows, from, &seen_orders, &mut seen_closed);

        let total_trading = s.history.trading + s.recent.trading;
        let total_fees = s.history.fees + s.recent.fees;
        // 45.0 (txlog linear) + (18.0 + 2.0) (closed-pnl gross) = 65.0
        assert_eq!(total_trading, dec!(65.0));
        // 9.5 (spot fee) + 5.0 (txlog linear fee) + 2.0 (closed-pnl fee) = 16.5
        assert_eq!(total_fees, dec!(16.5));
    }

    #[test]
    fn hyperliquid_spot_fill_attributes_fee_without_phantom_trading_pnl() {
        let spot_fill = json!({
            "time": 100,
            "coin": "@107",
            "tid": 77,
            "px": "25.0",
            "sz": "10.0",
            "closedPnl": "50.0",
            "fee": "0.0875",
            "feeToken": "USDC"
        });
        let (_, amt) = Stream::Fills.parse(&spot_fill).unwrap().expect("spot fee");
        assert_eq!(amt.trading, Decimal::ZERO);
        assert_eq!(amt.fees, dec!(0.0875));
    }

    #[test]
    fn binance_income_windows_enforce_7d_cap_and_redact_error_urls() {
        let from = 1_000_000;
        let through = from + 30 * DAY_MS;
        let wins = binance_income_windows(from, through);
        assert_eq!(wins.len(), 5);
        assert_eq!(wins.first().unwrap().0, from);
        assert_eq!(wins.last().unwrap().1, through);
        for pair in wins.windows(2) {
            assert_eq!(pair[0].1 + 1, pair[1].0);
        }
        for (s, e) in wins {
            assert!(e - s < BINANCE_INCOME_WINDOW_MS);
        }
        let err = anyhow::anyhow!(
            "GET https://fapi.binance.com/fapi/v1/income?startTime=1&signature=secret123 failed: HTTP 502"
        );
        let (reason, detail) = classify_redacted_settlement_error(&err);
        assert_eq!(reason, "网络请求失败");
        assert!(!detail.contains("secret123"));
        assert!(detail.contains("?<redacted>"));
    }

    #[test]
    fn bnb_commission_converts_with_live_price_and_fails_closed_without_price() {
        let bnb = json!({"incomeType":"COMMISSION","asset":"BNB","income":"-0.02","tranId":99});
        assert!(Stream::Income.parse(&bnb).is_err());
        let (_, amt) = Stream::Income
            .parse_with_bnb_price(&bnb, Some(dec!(600)))
            .unwrap()
            .expect("bnb commission converted");
        assert_eq!(amt.fees, dec!(12.0));
        assert_eq!(amt.trading, Decimal::ZERO);
    }

    /// 对抗性回归：跨 UTC `00:00` 切换前后连续两次重放 `[D-2, now]`（覆盖 Binance / OKX / Bybit / Hotcoin / AstralX），
    /// 验证 `[D-2, D-1)` 区间内净损益与手续费在 `to_realized_pnl` 与 `to_realized_pnl_since` 中均 100% 幂等零翻倍！
    #[test]
    fn cross_utc_midnight_replay_d_minus_2_to_now_is_100_percent_idempotent_zero_doubling() {
        let d0 = 1_780_000_000_000i64 - (1_780_000_000_000i64 % DAY_MS); // Day D 的 UTC 00:00:00
        let d_minus_2 = d0 - 2 * DAY_MS;
        let d_minus_1 = d0 - DAY_MS;
        let start_ms = d0 - 10 * DAY_MS;

        // 1. UTC 00:00 前（D-1 23:59:50）：replay_ms = D-2，录入 [D-2, D-1) 与 [D-1, D) 内的多类结算流水
        let scope_before_midnight = Scope {
            start_ms,
            through_ms: d0 - 10_000,
            ..Default::default()
        };
        let (mut s_before, from_1) = Settlement::begin(&scope_before_midnight, None);
        s_before.account_id = "acc-utc-01".to_string();
        assert_eq!(s_before.replay_ms, d_minus_2);
        assert_eq!(from_1, start_ms);

        let bn_spot_rows = vec![
            // 位于 [D-2, D-1) 区间：过去因 `evt:{ts}:{timed_entries.len()}` 会在跨零点后双倍记账！
            json!({
                "id": 70001,
                "time": d_minus_2 + 3_600_000,
                "price": "95000",
                "commission": "0.001",
                "commissionAsset": "BTC",
                "isBuyer": true
            }),
            // 位于 [D-1, D) 区间
            json!({
                "id": 70002,
                "time": d_minus_1 + 7_200_000,
                "price": "96000",
                "commission": "12.5",
                "commissionAsset": "USDT",
                "isBuyer": false
            }),
        ];
        let okx_bill_rows = vec![
            json!({
                "billId": "okx-b-1",
                "ts": (d_minus_2 + 5_000_000).to_string(),
                "instType": "SWAP",
                "instId": "BTC-USDT-SWAP",
                "type": "2",
                "ccy": "USDT",
                "pnl": "180.25",
                "fee": "-4.50"
            }),
            json!({
                "billId": "okx-b-2",
                "ts": (d_minus_1 + 8_000_000).to_string(),
                "instType": "SWAP",
                "instId": "BTC-USDT-SWAP",
                "type": "8",
                "ccy": "USDT",
                "pnl": "15.75",
                "fee": "0"
            }),
        ];
        let mut seen_bn = HashSet::new();
        let mut seen_okx = HashSet::new();
        s_before
            .ingest_binance_spot_trade_fees(&bn_spot_rows, "BTCUSDT", "BTC", from_1, &mut seen_bn)
            .unwrap();
        s_before
            .ingest_okx_bill_rows(&okx_bill_rows, from_1, &mut seen_okx)
            .unwrap();

        let pnl_before = s_before.to_realized_pnl(ExchangeId::Binance);
        let since_before =
            s_before.to_realized_pnl_since(ExchangeId::Binance, d_minus_2, &[]);
        // trading = 180.25, funding = 15.75, fees = 95.0 (0.001 BTC * 95000) + 12.5 + 4.5 = 112.0
        assert_eq!(pnl_before.trading_usd, dec!(180.25));
        assert_eq!(pnl_before.funding_usd, dec!(15.75));
        assert_eq!(pnl_before.fees_usd, dec!(112.0));
        assert_eq!(pnl_before.net_usd, dec!(84.0));
        assert_eq!(since_before.fees_usd, dec!(112.0));
        assert_eq!(since_before.net_usd, dec!(84.0));

        // 2. 跨过 UTC 00:00（Day D 00:00:05）：new_replay_ms 推进到 D-1，from = old.replay_ms = D-2，重放完整 [D-2, now]！
        let scope_after_midnight_1 = Scope {
            start_ms,
            through_ms: d0 + 5_000,
            ..Default::default()
        };
        let (mut s_after_1, from_2) =
            Settlement::begin(&scope_after_midnight_1, Some(s_before));
        assert_eq!(from_2, d_minus_2);
        assert_eq!(s_after_1.replay_ms, d_minus_1);

        let mut seen_bn_2 = HashSet::new();
        let mut seen_okx_2 = HashSet::new();
        s_after_1
            .ingest_binance_spot_trade_fees(
                &bn_spot_rows,
                "BTCUSDT",
                "BTC",
                from_2,
                &mut seen_bn_2,
            )
            .unwrap();
        s_after_1
            .ingest_okx_bill_rows(&okx_bill_rows, from_2, &mut seen_okx_2)
            .unwrap();

        let pnl_after_1 = s_after_1.to_realized_pnl(ExchangeId::Binance);
        let since_after_1 =
            s_after_1.to_realized_pnl_since(ExchangeId::Binance, d_minus_2, &[]);
        assert_eq!(pnl_after_1.trading_usd, dec!(180.25));
        assert_eq!(pnl_after_1.funding_usd, dec!(15.75));
        assert_eq!(
            pnl_after_1.fees_usd,
            dec!(112.0),
            "Cross-UTC 00:00 replay [D-2, now] MUST NOT double-count [D-2, D-1) fees"
        );
        assert_eq!(pnl_after_1.net_usd, dec!(84.0));
        assert_eq!(
            since_after_1.fees_usd,
            dec!(112.0),
            "timed_entries MUST NOT retain duplicate [D-2, D-1) entries across UTC 00:00"
        );
        assert_eq!(since_after_1.net_usd, dec!(84.0));

        // 3. 跨零点后第二次重放（甚至故意越界再次把 `[D-2, now]` 全量灌入同一 `Settlement`），依然 100% 幂等零翻倍！
        let scope_after_midnight_2 = Scope {
            start_ms,
            through_ms: d0 + 25_000,
            ..Default::default()
        };
        let (mut s_after_2, _from_3) =
            Settlement::begin(&scope_after_midnight_2, Some(s_after_1));
        let mut seen_bn_3 = HashSet::new();
        let mut seen_okx_3 = HashSet::new();
        // 故意用更早的 d_minus_2 模拟交易所接口重复返回已封存历史页
        s_after_2
            .ingest_binance_spot_trade_fees(
                &bn_spot_rows,
                "BTCUSDT",
                "BTC",
                d_minus_2,
                &mut seen_bn_3,
            )
            .unwrap();
        s_after_2
            .ingest_okx_bill_rows(&okx_bill_rows, d_minus_2, &mut seen_okx_3)
            .unwrap();

        let pnl_after_2 = s_after_2.to_realized_pnl(ExchangeId::Binance);
        let since_after_2 =
            s_after_2.to_realized_pnl_since(ExchangeId::Binance, d_minus_2, &[]);
        assert_eq!(pnl_after_2.net_usd, dec!(84.0));
        assert_eq!(pnl_after_2.fees_usd, dec!(112.0));
        assert_eq!(since_after_2.net_usd, dec!(84.0));
        assert_eq!(since_after_2.fees_usd, dec!(112.0));
    }

    /// 验证解除 `PER_ACCOUNT_TRADES_CAP = 150` 后单日 400 笔高频现货成交 100% 保留，且 Hotcoin + AstralX 全部纳入六所结算归因。
    #[test]
    fn high_frequency_spot_trades_above_150_retained_and_six_venues_settlement_covered() {
        struct DummyAcct(&'static str, ExchangeId);
        impl SettlementAccountDescriptor for DummyAcct {
            fn account_id(&self) -> &str {
                self.0
            }
            fn exchange(&self) -> ExchangeId {
                self.1
            }
            fn is_mainnet(&self) -> bool {
                true
            }
            fn physical_identity_key(&self) -> String {
                format!("{}:{}", self.1.as_str(), self.0)
            }
        }

        let store = ExchangeLedgerStore::default();
        let all_six = [
            DummyAcct("a-bn", ExchangeId::Binance),
            DummyAcct("a-hl", ExchangeId::Hyperliquid),
            DummyAcct("a-ok", ExchangeId::Okx),
            DummyAcct("a-by", ExchangeId::Bybit),
            DummyAcct("a-ax", ExchangeId::Astralx),
            DummyAcct("a-hc", ExchangeId::Hotcoin),
        ];
        let scope = store.settlement_scope(&all_six);
        assert_eq!(
            scope.ids.len(),
            6,
            "All 6 venues including AstralX and Hotcoin must be included in settlement_scope"
        );

        let base_ts = 1_780_000_000_000i64;
        let mut hf_trades = Vec::with_capacity(400);
        for i in 0..400usize {
            let is_buy = i % 2 == 0;
            hf_trades.push(ExchangeSyncedTrade {
                uid: format!("bn:spot:{i}"),
                account_id: "a-bn".to_string(),
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Spot,
                trade_id: i.to_string(),
                order_id: format!("ord-{i}"),
                side: if is_buy { Side::Buy } else { Side::Sell },
                role: "TAKER".to_string(),
                price: if is_buy { dec!(100) } else { dec!(101) },
                qty: Decimal::ONE,
                quote_qty_usd: if is_buy { dec!(100) } else { dec!(101) },
                fee: dec!(0.05),
                fee_asset: "USDT".to_string(),
                realized_pnl_usd: Decimal::ZERO,
                timestamp_ms: base_ts + (i as i64) * 100,
            });
        }
        store.ingest_account_pull(AccountLedgerPullResult {
            account_id: "a-bn".to_string(),
            exchange: ExchangeId::Binance,
            synced_at_ms: base_ts + 50_000,
            sync_ok: true,
            error_message: None,
            perp_wallet_balance_usd: Some(dec!(12_500)),
            perp_equity_usd: Some(dec!(12_640)),
            perp_initial_margin_usd: None,
            positions: Vec::new(),
            orders: Vec::new(),
            trades: hf_trades,
        });
        let retained = store.account_synced_trades("a-bn");
        assert_eq!(
            retained.len(),
            400,
            "All 400 single-day spot trades must be retained without 150-trade truncation"
        );
        let spot_pnl =
            compute_spot_realized_trading_pnl_window(&retained, base_ts, base_ts + 50_000);
        // 200 买 @ 100 + 200 卖 @ 101 -> +200 USD（若被截断到 150 笔则只会算出 +75 USD）
        assert_eq!(spot_pnl, dec!(200));

        // 验证 AstralX 与 Hotcoin 结算流水（含现货买单缺省基础币手续费按成交价折算）
        let s_scope = Scope {
            start_ms: base_ts - DAY_MS,
            through_ms: base_ts + DAY_MS,
            ..Default::default()
        };
        let (mut ax_settle, ax_from) = Settlement::begin(&s_scope, None);
        ax_settle.account_id = "a-ax".to_string();
        ax_settle
            .ingest_astralx_income_rows(
                &[
                    json!({"tranId": "ax-1", "time": base_ts, "symbol": "BTCUSDT", "incomeType": "REALIZED_PNL", "income": "42.5", "asset": "USDT"}),
                    json!({"tranId": "ax-2", "time": base_ts + 10, "symbol": "BTCUSDT", "incomeType": "FUNDING_FEE", "income": "-2.5", "asset": "USDT"}),
                ],
                ax_from,
            )
            .unwrap();
        let ax_pnl = ax_settle.to_realized_pnl(ExchangeId::Astralx);
        assert_eq!(ax_pnl.trading_usd, dec!(42.5));
        assert_eq!(ax_pnl.funding_usd, dec!(-2.5));

        let (mut hc_settle, hc_from) = Settlement::begin(&s_scope, None);
        hc_settle.account_id = "a-hc".to_string();
        let hc_spot_json = json!({
            "code": 200,
            "data": {
                "matchResults": [
                    // 现货买 BTC 未返回 feeCurrency -> 推导为 BTC 基础币，0.001 * 95000 = $95
                    {"id": 901, "symbol": "btc_usdt", "type": "buy-limit", "filledPrice": "95000", "filledAmount": "1.0", "fees": "0.001", "createdAt": base_ts}
                ]
            }
        });
        hc_settle
            .ingest_hotcoin_raw_trade_json(&hc_spot_json, InstrumentType::Spot, "BTC/USDT", hc_from)
            .unwrap();
        // 重复重放同一批 Hotcoin 现货成交零翻倍
        hc_settle
            .ingest_hotcoin_raw_trade_json(&hc_spot_json, InstrumentType::Spot, "BTC/USDT", hc_from)
            .unwrap();
        let hc_pnl = hc_settle.to_realized_pnl(ExchangeId::Hotcoin);
        assert_eq!(hc_pnl.fees_usd, dec!(95));
    }

    #[test]
    fn r2_same_ms_digest_ordinal_zero_collision_missing_ccy_fails_closed_and_truncated_page_preserved()
    {
        let base_ts = 1_780_100_000_000i64;
        let scope = Scope {
            start_ms: base_ts - 5 * DAY_MS,
            through_ms: base_ts + DAY_MS,
            ..Default::default()
        };
        let (mut s, from) = Settlement::begin(&scope, None);
        s.account_id = "acc-r2".to_string();

        // 1. 同毫秒两笔完全同价同量但缺失 tradeId 的 Hotcoin 分笔：必须因 occurrence_ordinal 生成两个互不冲突的确定性键，且二次重放零翻倍！
        let twin_fills = json!({
            "code": 200,
            "data": {
                "matchResults": [
                    {"orderId": "ord-88", "symbol": "eth_usdt", "type": "sell", "filledPrice": "3000", "filledAmount": "1.0", "fees": "1.50", "feeCurrency": "USDT", "createdAt": base_ts},
                    {"orderId": "ord-88", "symbol": "eth_usdt", "type": "sell", "filledPrice": "3000", "filledAmount": "1.0", "fees": "1.50", "feeCurrency": "USDT", "createdAt": base_ts}
                ]
            }
        });
        s.ingest_hotcoin_raw_trade_json(&twin_fills, InstrumentType::Spot, "ETH/USDT", from)
            .unwrap();
        assert_eq!(s.to_realized_pnl(ExchangeId::Hotcoin).fees_usd, dec!(3.00));
        // 重放同一批数据严格幂等（仍为 $3.00）
        s.ingest_hotcoin_raw_trade_json(&twin_fills, InstrumentType::Spot, "ETH/USDT", from)
            .unwrap();
        assert_eq!(s.to_realized_pnl(ExchangeId::Hotcoin).fees_usd, dec!(3.00));

        // 2. OKX / Bybit / AstralX / Hotcoin 缺失结算币种必须 Fail-Closed 返回 Err（绝不静默当成 USDT）
        let mut seen = HashSet::new();
        assert!(s
            .ingest_okx_bill_rows(
                &[json!({"billId": "b-noccy", "ts": base_ts.to_string(), "instType": "SWAP", "instId": "BTC-USDT-SWAP", "type": "2", "pnl": "10.0", "fee": "0"})],
                from,
                &mut seen
            )
            .is_err());
        let mut seen_tx = HashSet::new();
        let mut seen_ord = HashSet::new();
        assert!(s
            .ingest_bybit_txlog_rows(
                &[json!({"id": "tx-noccy", "transactionTime": base_ts.to_string(), "category": "linear", "symbol": "BTCUSDT", "type": "TRADE", "cashFlow": "10.0", "fee": "0.5"})],
                from,
                &mut seen_tx,
                &mut seen_ord
            )
            .is_err());
        assert!(s
            .ingest_astralx_income_rows(
                &[json!({"tranId": "ax-noccy", "time": base_ts, "symbol": "BTCUSDT", "incomeType": "REALIZED_PNL", "income": "5.0"})],
                from
            )
            .is_err());
        assert!(s
            .ingest_hotcoin_funding_rows(
                &json!({"data": [{"id": "hf-noccy", "time": base_ts, "contractCode": "btcusdt", "funding": "2.0"}]}),
                "BTC/USDT",
                from
            )
            .is_err());

        // 3. 跨零点单页触顶（>= 50 条）未覆盖 from 时，早于最老返回帧的已确认条目必须完整保留不缩水
        let d0 = 1_780_000_000_000i64 - (1_780_000_000_000i64 % DAY_MS);
        let scope_1 = Scope {
            start_ms: d0 - 5 * DAY_MS,
            through_ms: d0 - 1_000,
            ..Default::default()
        };
        let (mut hc1, f1) = Settlement::begin(&scope_1, None);
        hc1.account_id = "acc-hc-cap".to_string();
        let early_fill = json!({
            "data": [
                {"id": "early-1", "symbol": "btc_usdt", "type": "sell", "filledPrice": "95000", "filledAmount": "1.0", "fees": "10.0", "feeCurrency": "USDT", "createdAt": d0 - 2 * DAY_MS + 1_000}
            ]
        });
        hc1.ingest_hotcoin_raw_trade_json(&early_fill, InstrumentType::Spot, "BTC/USDT", f1)
            .unwrap();
        assert_eq!(hc1.to_realized_pnl(ExchangeId::Hotcoin).fees_usd, dec!(10.0));

        // 跨过 UTC 00:00 后返回满 55 条晚近成交（时间戳全部在 d0 - 3600_000 之后，未能触达 from = d0 - 2*DAY_MS）
        let scope_2 = Scope {
            start_ms: d0 - 5 * DAY_MS,
            through_ms: d0 + 10_000,
            ..Default::default()
        };
        let (mut hc2, f2) = Settlement::begin(&scope_2, Some(hc1));
        let mut capped_rows = Vec::with_capacity(55);
        for k in 0..55i64 {
            capped_rows.push(json!({
                "id": format!("recent-{k}"),
                "symbol": "btc_usdt",
                "type": "sell",
                "filledPrice": "95000",
                "filledAmount": "0.1",
                "fees": "1.0",
                "feeCurrency": "USDT",
                "createdAt": d0 - 3_600_000 + k * 1_000
            }));
        }
        hc2.ingest_hotcoin_raw_trade_json(
            &json!({ "data": capped_rows }),
            InstrumentType::Spot,
            "BTC/USDT",
            f2,
        )
        .unwrap();
        // 早先 $10.0 + 最新 55 * $1.0 = $65.0（绝不可因单页触顶丢失早先已确认的 $10.0！）
        assert_eq!(hc2.to_realized_pnl(ExchangeId::Hotcoin).fees_usd, dec!(65.0));

        // 4. R5: Hyperliquid 未解析 `@<spot_index>` 且 `feeToken` 为非 USD 基础币时必须严格 Fail-Closed（严禁盲乘 `px`）！
        arb_venues::execution::venues::hyperliquid::clear_hyperliquid_spot_meta_cache_for_network(
            true,
        );
        let unresolved_spot_fill = json!({
            "tid": 771122,
            "coin": "@999",
            "px": "95000.0",
            "sz": "0.1",
            "fee": "0.001",
            "feeToken": "PURR",
            "time": d0 + 2_000
        });
        assert!(
            Stream::Fills
                .parse_with_context(&unresolved_spot_fill, None, Some(true))
                .is_err(),
            "Unresolved @999 spot coin with non-USD feeToken MUST fail-closed instead of blindly multiplying raw_fee * px"
        );
    }
}
