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

/// 历史段为左闭右开区间，活动段每次覆盖重算。
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Settlement {
    start_ms: i64,
    identity: String,
    replay_ms: i64,
    pub(super) through_ms: i64,
    history: Amounts,
    recent: Amounts,
    /// 窗口内按交易所原生唯一流水号幂等留存的权威资金费记录，供 `CanonicalRoundTripLedger` 归因至开仓或已平仓闭环。
    #[serde(default)]
    funding_records: BTreeMap<String, ExchangeFundingRecord>,
    /// 窗口内按流水键幂等留存的带时间戳结算分项，供 `account_realized_pnl_since(min_start_ms)` 对齐切分边界。
    #[serde(default)]
    timed_entries: BTreeMap<String, TimedSettlementEntry>,
    /// 本轮币安结算拉取期间缓存的 `BNBUSDT` 实时美元价，仅用于折算 `BNB` 抵扣手续费（不持久化）。
    #[serde(skip)]
    bnb_usd_price: Option<Decimal>,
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
            bnb_usd_price: None,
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
    /// 首次回补近三十天，重启沿用原起点。仅统计已启用的主网支持账户。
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
        let settlement = async {
            let key = scope.ids.get(query.account_id)?;
            let previous = previous.filter(|s| &s.identity == key);
            let pull = Settlement::pull(client, query, scope, previous);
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
    /// 延迟一天封存，跨日时从旧边界开始重新分段，全批成功后才替换累计值。
    fn begin(scope: &Scope, previous: Option<Self>) -> (Self, i64) {
        let old = previous.filter(|p| p.start_ms == scope.start_ms);
        let from = old.as_ref().map_or(scope.start_ms, |p| p.replay_ms);
        let yesterday = scope.through_ms.div_euclid(DAY_MS) * DAY_MS - DAY_MS;
        let new_replay_ms = yesterday.max(scope.start_ms);
        let (history, funding_records, timed_entries) = match old {
            Some(prev) => {
                let retained_funding = prev
                    .funding_records
                    .into_iter()
                    .filter(|(_, r)| r.settled_at_ms < new_replay_ms)
                    .collect();
                let retained_timed = prev
                    .timed_entries
                    .into_iter()
                    .filter(|(_, e)| e.ts_ms < new_replay_ms)
                    .collect();
                (prev.history, retained_funding, retained_timed)
            }
            None => (Amounts::default(), BTreeMap::new(), BTreeMap::new()),
        };
        let value = Self {
            identity: String::new(),
            start_ms: scope.start_ms,
            through_ms: scope.through_ms,
            replay_ms: new_replay_ms,
            history,
            recent: Amounts::default(),
            funding_records,
            timed_entries,
            bnb_usd_price: None,
        };
        (value, from)
    }

    /// 币安收入流水已含交易佣金；Hyperliquid 将成交与结算资金费分别入账。
    async fn pull(
        client: &Client,
        query: &ExchangeLedgerQuery<'_>,
        scope: &Scope,
        previous: Option<Self>,
    ) -> Result<Self> {
        let (mut value, from) = Self::begin(scope, previous);
        match query.wallet.exchange {
            ExchangeId::Binance => {
                ensure!(
                    scope.through_ms - from <= BINANCE_MAX_GAP_MS,
                    "超出收入查询期限"
                );
                value.bnb_usd_price =
                    fetch_binance_bnb_usd_price(client, query.wallet.is_testnet).await;
                value
                    .read_binance_income_windowed(client, query, from)
                    .await?;
                value.pull_binance_spot_fees(client, query, from).await?;
            }
            ExchangeId::Hyperliquid => {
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
            _ => anyhow::bail!("不支持的结算来源"),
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
            let fee_asset = row
                .get("commissionAsset")
                .and_then(Value::as_str)
                .unwrap_or("USDT")
                .trim()
                .to_uppercase();
            let fee_usd = if is_usd_pegged_asset(&fee_asset) {
                fee_raw
            } else if fee_asset == base_coin {
                let px = parse_json_decimal(row.get("price"));
                ensure!(px > Decimal::ZERO, "Binance 现货买单基础币手续费缺少成交价");
                fee_raw * px
            } else if fee_asset == "BNB" {
                if let Some(bnb_px) = self.bnb_usd_price.filter(|p| *p > Decimal::ZERO) {
                    fee_raw * bnb_px
                } else {
                    ensure_usd_pegged_settlement_asset(&fee_asset, fee_raw)?
                }
            } else {
                ensure_usd_pegged_settlement_asset(&fee_asset, fee_raw)?
            };
            let amt = Amounts {
                trading: Decimal::ZERO,
                funding: Decimal::ZERO,
                fees: fee_usd,
            };
            self.record_timed_amount(ts, &amt);
        }
        Ok(())
    }

    fn record_timed_amount(&mut self, ts: i64, amt: &Amounts) {
        if ts < self.replay_ms {
            self.history.add(amt);
        } else {
            self.recent.add(amt);
        }
        let seq = self.timed_entries.len();
        self.timed_entries.insert(
            format!("evt:{ts}:{seq}"),
            TimedSettlementEntry {
                ts_ms: ts,
                trading_usd: amt.trading,
                funding_usd: amt.funding,
                fees_usd: amt.fees,
            },
        );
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
                .unwrap_or("USDT")
                .trim()
                .to_uppercase();
            let raw_pnl = parse_json_decimal(row.get("pnl"));
            let raw_fee = parse_json_decimal(row.get("fee"));

            if inst_type.eq_ignore_ascii_case("SPOT") {
                if raw_fee.is_zero() || (bill_type != "2" && !bill_type.is_empty()) {
                    continue;
                }
                let inst_id = row
                    .get("instId")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_uppercase();
                let fee_usd = if is_usd_pegged_asset(&ccy) {
                    -raw_fee
                } else if !ccy.is_empty() && inst_id.starts_with(&format!("{}-", ccy)) {
                    let px = parse_json_decimal(row.get("px"));
                    ensure!(px > Decimal::ZERO, "OKX 现货买单基础币手续费缺少成交价");
                    (-raw_fee) * px
                } else {
                    ensure_usd_pegged_settlement_asset(&ccy, -raw_fee)?
                };
                self.record_timed_amount(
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
                ensure_usd_pegged_settlement_asset(&ccy, -raw_fee)?
            };
            let mut amt = Amounts::default();
            if bill_type == "8" {
                amt.funding = pnl_usd;
                if !pnl_usd.is_zero() {
                    let inst_id = row
                        .get("instId")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let sym = normalize_exchange_symbol(inst_id, &ccy);
                    if !sym.is_empty() {
                        let bill_ref = last_bill_id.as_deref().unwrap_or_default();
                        self.record_funding_event(ExchangeFundingRecord {
                            raw_event_id: format!("okx:bill:{bill_ref}"),
                            exchange: ExchangeId::Okx,
                            symbol: sym,
                            funding_usd: pnl_usd,
                            settled_at_ms: ts,
                        });
                    }
                }
            } else {
                amt.trading = pnl_usd;
            }
            amt.fees = fee_usd;
            self.record_timed_amount(ts, &amt);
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
                .unwrap_or("USDT")
                .trim()
                .to_uppercase();
            let raw_fee = parse_json_decimal(row.get("fee"));

            if category.eq_ignore_ascii_case("spot") {
                if !tx_type.eq_ignore_ascii_case("TRADE") || raw_fee.is_zero() {
                    continue;
                }
                let sym = row
                    .get("symbol")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_uppercase();
                let fee_usd = if is_usd_pegged_asset(&ccy) {
                    raw_fee
                } else if !ccy.is_empty() && sym.starts_with(&ccy) {
                    let px = parse_json_decimal(row.get("tradePrice"));
                    ensure!(px > Decimal::ZERO, "Bybit 现货基础币手续费缺少成交价");
                    raw_fee * px
                } else {
                    ensure_usd_pegged_settlement_asset(&ccy, raw_fee)?
                };
                self.record_timed_amount(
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
            if tx_type.eq_ignore_ascii_case("SETTLEMENT") {
                if !funding.is_zero() {
                    amt.funding = ensure_usd_pegged_settlement_asset(&ccy, funding)?;
                    let raw_sym = row
                        .get("symbol")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let sym = normalize_exchange_symbol(raw_sym, &ccy);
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
            } else if tx_type.eq_ignore_ascii_case("TRADE")
                || tx_type.eq_ignore_ascii_case("LIQUIDATION")
            {
                if !cash_flow.is_zero() {
                    amt.trading = ensure_usd_pegged_settlement_asset(&ccy, cash_flow)?;
                }
                if !raw_fee.is_zero() {
                    amt.fees = ensure_usd_pegged_settlement_asset(&ccy, raw_fee)?;
                }
                let ord_id = parse_json_id_str(row.get("orderId"));
                if !ord_id.is_empty() {
                    seen_linear_orders.insert(ord_id);
                }
            }
            self.record_timed_amount(ts, &amt);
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
            if !seen_closed_keys.insert(format!("{}:{}", ord_id, ts)) {
                continue;
            }
            let net_closed = parse_json_decimal(row.get("closedPnl"));
            let open_fee = parse_json_decimal(row.get("openFee"));
            let close_fee = parse_json_decimal(row.get("closeFee"));
            let total_fee = open_fee + close_fee;
            let amt = Amounts {
                trading: net_closed + total_fee,
                funding: Decimal::ZERO,
                fees: total_fee,
            };
            self.record_timed_amount(ts, &amt);
        }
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
        let Some((id, amount)) = stream.parse_with_bnb_price(row, self.bnb_usd_price)? else {
            return Ok(());
        };
        if seen.insert(id.clone()) {
            if time < self.replay_ms {
                self.history.add(&amount);
            } else {
                self.recent.add(&amount);
            }
            self.timed_entries.insert(
                format!("{stream:?}:{id}"),
                TimedSettlementEntry {
                    ts_ms: time,
                    trading_usd: amount.trading,
                    funding_usd: amount.funding,
                    fees_usd: amount.fees,
                },
            );
            if !amount.funding.is_zero() {
                match stream {
                    Stream::Income => {
                        let raw_sym = row
                            .get("symbol")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let sym = normalize_exchange_symbol(raw_sym, "USDT");
                        if !sym.is_empty() {
                            self.record_funding_event(ExchangeFundingRecord {
                                raw_event_id: format!("binance:{id}"),
                                exchange: ExchangeId::Binance,
                                symbol: sym,
                                funding_usd: amount.funding,
                                settled_at_ms: time,
                            });
                        }
                    }
                    Stream::Funding => {
                        if let Some(coin) = row["delta"]["coin"].as_str() {
                            let (sym, _) = classify_hyperliquid_coin(coin);
                            if !sym.is_empty() {
                                self.record_funding_event(ExchangeFundingRecord {
                                    raw_event_id: format!("hyperliquid:{id}"),
                                    exchange: ExchangeId::Hyperliquid,
                                    symbol: sym,
                                    funding_usd: amount.funding,
                                    settled_at_ms: time,
                                });
                            }
                        }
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
    matches!(asset, "USDT" | "USDC" | "FDUSD" | "BUSD" | "USD" | "USDE" | "DAI")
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
                if classify_hyperliquid_coin(coin).1 == InstrumentType::Spot {
                    // 现货无衍生品已实现平仓盈亏（trading=0），但若携带成交号与手续费明细则必须计入套利双腿 Spot 手续费归因
                    if row.get("fee").is_none() || row.get("tid").is_none() {
                        return Ok(None);
                    }
                    let id = parse_json_id_str(row.get("tid"));
                    if id.is_empty() {
                        return Ok(None);
                    }
                    let raw_fee = money(&row["fee"])?;
                    let fee_tok = row
                        .get("feeToken")
                        .and_then(Value::as_str)
                        .context("缺少手续费币种")?
                        .trim()
                        .to_uppercase();
                    amount.fees = if is_usd_pegged_asset(&fee_tok) {
                        raw_fee
                    } else {
                        let px = parse_json_decimal(row.get("px"));
                        if px > Decimal::ZERO {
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
                let fee_tok = row
                    .get("feeToken")
                    .and_then(Value::as_str)
                    .context("缺少手续费币种")?
                    .trim()
                    .to_uppercase();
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
}
