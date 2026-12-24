//! 实盘多交易所统一执行门面：协调常驻 WebSocket 交易专线、预热 HTTP 连接池、六大交易所独立协议适配器、
//! 带时间桶裁剪的 `(exchange, trade_id)` 幂等成交去重器与断流/Lagged 自动 REST 补洞引擎。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use parking_lot::RwLock;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::catalog::{resolve_contract_multiplier, InstrumentCatalog};
use crate::config::{FeedMode, SystemConfig};
use crate::driver::{
    InternalWalletTransferDirection, InternalWalletTransferReceipt, VenueDriverContext,
    VenueRegistry,
};
use crate::execution::portfolio::AccountPortfolio;
use crate::execution::venues::account_ops::{
    execute_cancel_all_open_orders, execute_cancel_all_open_orders_checked, execute_scoped_flatten,
};
use crate::execution::venues::hyperliquid::{
    canonical_hl_spot_token, derive_hyperliquid_cloid_hex,
};
use crate::execution::venues::{
    extract_host_from_base_url, first_positive_json_decimal, infer_default_fee_asset,
    normalize_compact_quote_symbol, quantize_down_to_step, resolve_fee_asset_or_default,
    VenueOrderResult,
};
use crate::execution::ws_trade::WsTradeMultiplexer;
use crate::execution::ExchangeExecutor;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::types::{
    split_symbol, to_exchange_symbol, AccountFeeOverride, ArbitrageOpportunity, ExchangeId,
    InstrumentType, LegExecutionResult, MakerOrderProgress, OrderDeliveryCertainty, OrderRequest,
    OrderType, Side,
};
use crate::user_stream::{
    spawn_private_ws_streams, try_normalize_commission_to_usd, PrivateUserStreamEvent,
    PrivateUserStreamHub, PrivateWsStreamContext,
};

pub use crate::execution::venues::account_ops::{
    default_venue_fee_profile, execute_cancel_all_open_orders_checked as cancel_all_orders_checked,
    extract_exchange_api_error, fetch_exchange_account_fees,
    fetch_exchange_account_fees_with_symbols, fetch_exchange_wallet_balance_breakdown,
    fetch_exchange_wallet_balances, format_verified_balance_summary, verify_exchange_credentials,
    verify_exchange_credentials_with_endpoints, CancelAllOrdersReport, CredentialVerifyOutcome,
    CredentialVerifyReport, DetectedAccountFeeProfile, ExchangeWalletBalanceBreakdown,
    LiveFlattenReport, VenueVerifyEndpoints, WalletBalanceQuery,
};
pub use crate::execution::venues::astralx::{
    astralx_perp_contract_multiplier, parse_astralx_balances, sign_astralx_query,
    sign_astralx_user_ws_handshake,
};
pub use crate::execution::venues::binance::{
    parse_binance_futures_balances, parse_binance_spot_balances, sign_binance_query,
};
pub use crate::execution::venues::bybit::{parse_bybit_balances, sign_bybit_v5_request};
pub use crate::execution::venues::hotcoin::{
    hotcoin_percent_encode, parse_hotcoin_balances, sign_hotcoin_v2,
};
pub use crate::execution::venues::hyperliquid::{
    next_hyperliquid_nonce_ms, parse_hyperliquid_balances, parse_hyperliquid_order_response,
    parse_hyperliquid_order_status_progress, resolve_hyperliquid_asset_meta,
    resolve_hyperliquid_perp_max_leverage, round_hyperliquid_price_5sigfigs,
    verify_hyperliquid_agent_authorization, verify_hyperliquid_agent_authorization_cached,
};
pub use crate::execution::venues::okx::{parse_okx_balances, sign_okx_request};
pub use crate::execution::venues::parse_json_decimal;
pub use crate::execution::venues::vault::{
    CredentialVault, CredentialsStatusSnapshot, ExchangeCredentials, SubAccountCredential,
    UpdateCredentialsPayload,
};

const HTTP_CONNECT_TIMEOUT_SECS: u64 = 5;
const HTTP_ORDER_TIMEOUT_MS: u64 = 3_500;
const HTTP_TCP_KEEPALIVE_SECS: u64 = 30;
const HTTP_POOL_IDLE_SECS: u64 = 90;
const HTTP_PREWARM_INTERVAL_SECS: u64 = 20;
const SETTLED_MAKER_TTL_MS: i64 = 600_000;
/// 结算账本与别名表惰性清理最小时间间隔（毫秒）：通过 `AtomicI64` 节流至每 `30s` 最多触发一次，彻底消除每单全表分片加锁扫描。
const LEDGER_PRUNE_INTERVAL_MS: i64 = 30_000;
const TRADE_DEDUP_BUCKET_MS: i64 = 60_000;
const TRADE_DEDUP_TTL_MS: i64 = 900_000;
const GAP_HEAL_LOOKBACK_MS: i64 = 900_000;
const GAP_HEAL_MIN_INTERVAL_MS: i64 = 1_500;
const MAX_SANITY_FEE_BPS: Decimal = dec!(250);

/// 带时间桶（1 分钟粒度）裁剪的 `(ExchangeId, trade_id)` 幂等成交去重器：
/// 确保 WS 下单同步回执、私有账户成交流与断流 REST 补洞三路并发到达时，每笔唯一 `trade_id` 精确入账一次。
struct SettledTradeIdDeduper {
    seen_trades: DashMap<(ExchangeId, String), i64>,
    time_buckets: DashMap<i64, Vec<(ExchangeId, String)>>,
    last_prune_ms: AtomicI64,
}

impl SettledTradeIdDeduper {
    fn new() -> Self {
        Self {
            seen_trades: DashMap::new(),
            time_buckets: DashMap::new(),
            last_prune_ms: AtomicI64::new(0),
        }
    }

    /// 原子认领 `(exchange, trade_id)`：首次到达返回 `true`，重复到达返回 `false`；空 `trade_id` 返回 `true` 交由订单累计游标兜底。
    fn try_claim(&self, exchange: ExchangeId, trade_id: &str, now_ms: i64) -> bool {
        let clean_tid = trade_id.trim();
        if clean_tid.is_empty() {
            return true;
        }
        let key = (exchange, clean_tid.to_string());
        let bucket = now_ms.div_euclid(TRADE_DEDUP_BUCKET_MS);
        match self.seen_trades.entry(key.clone()) {
            Entry::Occupied(_) => false,
            Entry::Vacant(v) => {
                v.insert(bucket);
                self.time_buckets.entry(bucket).or_default().push(key);
                self.maybe_prune(now_ms);
                true
            }
        }
    }

    /// 按 `30s` `AtomicI64` 节流按整桶摘除过期时间桶，无需全表扫描活跃分片。
    fn maybe_prune(&self, now_ms: i64) {
        let prev = self.last_prune_ms.load(Ordering::Relaxed);
        if now_ms.saturating_sub(prev) < LEDGER_PRUNE_INTERVAL_MS {
            return;
        }
        if self
            .last_prune_ms
            .compare_exchange(prev, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let cutoff_bucket = now_ms
            .saturating_sub(TRADE_DEDUP_TTL_MS)
            .div_euclid(TRADE_DEDUP_BUCKET_MS);
        let expired_buckets: Vec<i64> = self
            .time_buckets
            .iter()
            .filter_map(|e| (*e.key() <= cutoff_bucket).then_some(*e.key()))
            .collect();
        for b in expired_buckets {
            if let Some((_, keys)) = self.time_buckets.remove(&b) {
                for key in keys {
                    let _ = self.seen_trades.remove_if(&key, |_, ts_b| *ts_b <= cutoff_bucket);
                }
            }
        }
    }
}

type CanonicalOrderKey = (ExchangeId, String);

/// 单笔订单统一结算状态：同时承载「带 `trade_id` 的已归因逐笔累计量（`attributed_trade_qty_sum`）」、「无 `trade_id` 累计快照残差（`unattributed_cum_qty` + `unattributed_snapshot_ts_ms`）」、「终态成交硬上限（`terminal_cum_qty`）」与「累计手续费差额游标」，彻底封死 `oid -> cid` 裂脑双倍记账、部分成交撤单终态翻倍与同毫秒多笔撮合吞单。
#[derive(Debug, Clone)]
struct OrderSettlementState {
    settled_qty: Decimal,
    attributed_trade_qty_sum: Decimal,
    unattributed_cum_qty: Decimal,
    unattributed_snapshot_ts_ms: i64,
    last_cum_reported_qty: Decimal,
    terminal_cum_qty: Option<Decimal>,
    settled_fee_usd: Decimal,
    settled_fee_in_base: Decimal,
    last_fee_asset: Option<String>,
    updated_at_ms: i64,
}

impl OrderSettlementState {
    fn new(now_ms: i64) -> Self {
        Self {
            settled_qty: Decimal::ZERO,
            attributed_trade_qty_sum: Decimal::ZERO,
            unattributed_cum_qty: Decimal::ZERO,
            unattributed_snapshot_ts_ms: 0,
            last_cum_reported_qty: Decimal::ZERO,
            terminal_cum_qty: None,
            settled_fee_usd: Decimal::ZERO,
            settled_fee_in_base: Decimal::ZERO,
            last_fee_asset: None,
            updated_at_ms: now_ms,
        }
    }

    /// 当 `(exchange, oid)` 首次关联到 `client_order_id` 时，将孤儿 `oid` 桶已入账数量、终态硬上限、手续费与高水位无损合并进 `cid` 桶。
    fn merge_orphan(&mut self, orphan: OrderSettlementState) {
        self.settled_qty += orphan.settled_qty;
        self.attributed_trade_qty_sum += orphan.attributed_trade_qty_sum;
        self.unattributed_cum_qty += orphan.unattributed_cum_qty;
        self.unattributed_snapshot_ts_ms = self
            .unattributed_snapshot_ts_ms
            .max(orphan.unattributed_snapshot_ts_ms);
        self.last_cum_reported_qty = self.last_cum_reported_qty.max(orphan.last_cum_reported_qty);
        self.terminal_cum_qty = match (self.terminal_cum_qty, orphan.terminal_cum_qty) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        if let Some(cap) = self.terminal_cum_qty {
            let combined = self.attributed_trade_qty_sum + self.unattributed_cum_qty;
            if combined > cap && self.unattributed_cum_qty > Decimal::ZERO {
                let overflow = (combined - cap).min(self.unattributed_cum_qty);
                self.unattributed_cum_qty -= overflow;
            }
        }
        self.settled_fee_usd += orphan.settled_fee_usd;
        self.settled_fee_in_base += orphan.settled_fee_in_base;
        if self.last_fee_asset.is_none() {
            self.last_fee_asset = orphan.last_fee_asset;
        }
        self.updated_at_ms = self.updated_at_ms.max(orphan.updated_at_ms);
    }
}

/// 已跟踪活跃委托快照（用于私有流断线重连或 `Lagged` 后定向对账补齐可能已终结脱离 `openOrders` 的委托）。
#[derive(Debug, Clone)]
struct TrackedInFlightOrder {
    req: OrderRequest,
    account_id: Option<String>,
    exchange_order_id: Option<String>,
    sent_at_ms: i64,
    is_terminal: bool,
}

/// 私有流断线重连或广播 `Lagged` 后执行的 REST 补洞结果摘要。
#[derive(Debug, Clone, Default)]
pub struct GapHealReport {
    pub open_orders_synced: usize,
    pub trades_replayed: usize,
    pub tracked_orders_reconciled: usize,
    pub errors: Vec<String>,
}

/// 订单累计结算入参：收敛来自 REST 下单、查单、撤单与未知单对账的数量、均价、原始手续费、成交单号列表、交易所更新时间与终态标记。
struct OrderMonotonicSettleInput<'a> {
    req: &'a OrderRequest,
    account_id: Option<&'a str>,
    exchange_order_id: &'a str,
    cum_filled_qty: Decimal,
    raw_fill_px: Decimal,
    reported_fee: Option<Decimal>,
    reported_fee_asset: Option<&'a str>,
    trade_ids: &'a [String],
    venue_updated_at_ms: Option<i64>,
    is_terminal: bool,
}

/// 实盘多交易所统一执行器：通过开闭原则 `VenueRegistry` 动态路由六大交易所驱动插件，维护热连接池、私有实时流总线与单调/逐笔幂等账本。
#[derive(Clone)]
pub struct LiveRestExecutor {
    pub(crate) client: Client,
    pub(crate) config_mgr: ConfigManager,
    pub(crate) vault: CredentialVault,
    pub(crate) store: MarketStore,
    portfolio: AccountPortfolio,
    catalog: Arc<RwLock<Option<InstrumentCatalog>>>,
    ws_trade: WsTradeMultiplexer,
    registry: VenueRegistry,
    user_stream_hub: PrivateUserStreamHub,
    /// 按 `(ExchangeId, canonical_order_key)` 复合键记录已落账的累计成交量与累计手续费游标。
    order_settlements: Arc<DashMap<CanonicalOrderKey, OrderSettlementState>>,
    /// 带时间桶裁剪的 `(exchange, trade_id)` 幂等成交去重器。
    trade_deduper: Arc<SettledTradeIdDeduper>,
    /// `(ExchangeId, exchange_order_id) -> (canonical_order_key, timestamp_ms)` 映射表，确保私有 WS 推送与 REST 查单共享同一单调游标。
    order_id_aliases: Arc<DashMap<CanonicalOrderKey, (String, i64)>>,
    /// `(ExchangeId, canonical_order_key) -> (Side, timestamp_ms)` 方向缓存，供缺少方向字段的私有 WS 事件识别买卖方向。
    order_sides: Arc<DashMap<CanonicalOrderKey, (Side, i64)>>,
    /// 近期发出的实盘订单上下文表，供私有流重连/Lagged 时通过 REST 补洞核实终态及解析真实杠杆倍数。
    tracked_orders: Arc<DashMap<CanonicalOrderKey, TrackedInFlightOrder>>,
    /// 子账户专属 VIP 费率覆盖表：`(normalized_account_id, exchange) -> AccountFeeOverride`。
    account_fee_overrides: Arc<DashMap<(String, ExchangeId), AccountFeeOverride>>,
    /// 子账户平台币（如 BNB）手续费抵扣开关缓存：`(normalized_account_id, exchange) -> enabled`。
    account_platform_token_discounts: Arc<DashMap<(String, ExchangeId), bool>>,
    /// 结算账本惰性清理节流时间戳（毫秒，`AtomicI64` CAS 每 `30s` 最多触发一次）。
    last_ledger_prune_ms: Arc<AtomicI64>,
    /// 各 `(ExchangeId, account_id)` 最近一次完成 REST 补洞的毫秒时间戳，防止抖动期风暴。
    last_gap_heal_ms: Arc<DashMap<(ExchangeId, String), i64>>,
    /// 断流补洞全局互斥锁：杜绝重连与 `Lagged` 并发重入轰炸交易所 REST 限频。
    gap_heal_mutex: Arc<tokio::sync::Mutex<()>>,
    gap_heal_runs: Arc<AtomicU64>,
}

impl LiveRestExecutor {
    /// 构造带 `TCP_NODELAY`、显式 `connect_timeout(5s)`、热连接池与 6 所插件注册表的实盘执行器。
    pub fn new(
        config_mgr: ConfigManager,
        vault: CredentialVault,
        store: MarketStore,
        portfolio: AccountPortfolio,
    ) -> Self {
        let client = Client::builder()
            .tcp_nodelay(true)
            .tcp_keepalive(Duration::from_secs(HTTP_TCP_KEEPALIVE_SECS))
            .connect_timeout(Duration::from_secs(HTTP_CONNECT_TIMEOUT_SECS))
            .timeout(Duration::from_millis(HTTP_ORDER_TIMEOUT_MS))
            .pool_idle_timeout(Duration::from_secs(HTTP_POOL_IDLE_SECS))
            .pool_max_idle_per_host(8)
            .build()
            .expect("failed to build reqwest client");
        let ws_trade = WsTradeMultiplexer::new(config_mgr.clone(), vault.clone());
        let user_stream_hub = PrivateUserStreamHub::default();
        user_stream_hub.attach_market_store(store.clone());
        Self {
            client,
            config_mgr,
            vault,
            store,
            portfolio,
            catalog: Arc::new(RwLock::new(None)),
            ws_trade,
            registry: VenueRegistry::with_builtin_six_venues(),
            user_stream_hub,
            order_settlements: Arc::new(DashMap::new()),
            trade_deduper: Arc::new(SettledTradeIdDeduper::new()),
            order_id_aliases: Arc::new(DashMap::new()),
            order_sides: Arc::new(DashMap::new()),
            tracked_orders: Arc::new(DashMap::new()),
            account_fee_overrides: Arc::new(DashMap::new()),
            account_platform_token_discounts: Arc::new(DashMap::new()),
            last_ledger_prune_ms: Arc::new(AtomicI64::new(0)),
            last_gap_heal_ms: Arc::new(DashMap::new()),
            gap_heal_mutex: Arc::new(tokio::sync::Mutex::new(())),
            gap_heal_runs: Arc::new(AtomicU64::new(0)),
        }
    }

    /// 链式挂载实时 `InstrumentCatalog`（同步注入 WS 交易专线与私有账户流解析器）。
    pub fn with_catalog(self, catalog: InstrumentCatalog) -> Self {
        self.attach_catalog(catalog);
        self
    }

    /// 运行期挂载或更新 `InstrumentCatalog` 权威合约规格目录。
    pub fn attach_catalog(&self, catalog: InstrumentCatalog) {
        self.ws_trade.attach_catalog(catalog.clone());
        self.user_stream_hub.attach_catalog(catalog.clone());
        *self.catalog.write() = Some(catalog);
    }

    /// 获取当前挂载的 `InstrumentCatalog` 快照。
    pub fn catalog_snapshot(&self) -> Option<InstrumentCatalog> {
        self.catalog.read().clone()
    }

    /// 同步管控面下发的子账户专属 VIP 费率覆盖表与平台币（如 BNB）手续费抵扣开关（避免 `align_live_opportunity_lots` 与结算环节用全局默认费率抹平 VIP 优势或误扣现货基础币）。
    pub fn sync_account_fee_overrides(&self, overrides: &[AccountFeeOverride]) {
        let mut keep_keys = HashSet::with_capacity(overrides.len());
        for ov in overrides {
            let norm_acc = ov.account_id.trim().to_ascii_lowercase();
            if norm_acc.is_empty() {
                continue;
            }
            let key = (norm_acc, ov.exchange);
            keep_keys.insert(key.clone());
            self.account_fee_overrides.insert(key.clone(), ov.clone());
            self.account_platform_token_discounts
                .insert(key, ov.platform_token_fee_discount);
        }
        self.account_fee_overrides
            .retain(|k, _| keep_keys.contains(k));
        self.account_platform_token_discounts
            .retain(|k, _| k.0 == "venue-default" || keep_keys.contains(k));
    }

    /// 登记或更新指定子账户是否启用平台币（如 Binance `BNB`）现货手续费抵扣。
    pub fn set_account_platform_token_discount(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        enabled: bool,
    ) {
        let norm = account_id.trim().to_ascii_lowercase();
        let key = (
            if norm.is_empty() {
                "venue-default".to_string()
            } else {
                norm
            },
            exchange,
        );
        self.account_platform_token_discounts.insert(key, enabled);
    }

    /// 判断目标账户是否已显式开启平台币（如 `BNB`）抵扣。
    pub fn is_account_platform_token_discount_enabled(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
    ) -> bool {
        if let Some(acc) = account_id.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(v) = self
                .account_platform_token_discounts
                .get(&(acc.to_ascii_lowercase(), exchange))
            {
                return *v.value();
            }
        }
        self.account_platform_token_discounts
            .get(&("venue-default".to_string(), exchange))
            .map(|v| *v.value())
            .unwrap_or(false)
    }

    /// 查询子账户专属 VIP 费率（返回原始比率 `bps / 10_000`；若无子账户覆盖则返回 `None`）。
    pub fn lookup_account_fee_rate(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        is_maker: bool,
    ) -> Option<Decimal> {
        let ov = if let Some(acc) = account_id.map(str::trim).filter(|s| !s.is_empty()) {
            self.account_fee_overrides
                .get(&(acc.to_ascii_lowercase(), exchange))
                .map(|e| e.value().clone())
        } else {
            let mut single: Option<AccountFeeOverride> = None;
            let mut count = 0usize;
            for entry in self.account_fee_overrides.iter() {
                if entry.key().1 == exchange {
                    count += 1;
                    if count == 1 {
                        single = Some(entry.value().clone());
                    } else {
                        break;
                    }
                }
            }
            (count == 1).then_some(single).flatten()
        }?;

        if let Some(sym_ov) = ov
            .symbol_overrides
            .iter()
            .find(|s| s.instrument == instrument && s.symbol.eq_ignore_ascii_case(symbol))
        {
            let bps = if is_maker {
                sym_ov.maker_bps
            } else {
                sym_ov.taker_bps
            };
            return Some(bps / dec!(10_000));
        }

        let bps_opt = match (instrument, is_maker) {
            (InstrumentType::Spot, true) => ov.spot_maker_bps,
            (InstrumentType::Spot, false) => ov.spot_taker_bps,
            (InstrumentType::Perp, true) => ov.perp_maker_bps,
            (InstrumentType::Perp, false) => ov.perp_taker_bps,
        };
        bps_opt.map(|bps| bps / dec!(10_000))
    }

    fn effective_fee_rate_for(
        &self,
        sys_cfg: &SystemConfig,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        is_maker: bool,
    ) -> Decimal {
        if let Some(vip_rate) =
            self.lookup_account_fee_rate(account_id, exchange, symbol, instrument, is_maker)
        {
            return vip_rate;
        }
        if is_maker {
            sys_cfg
                .exchanges
                .maker_fee_rate_for(exchange, symbol, instrument)
        } else {
            sys_cfg
                .exchanges
                .taker_fee_rate_for(exchange, symbol, instrument)
        }
    }

    /// 返回开闭原则交易所驱动注册表引用（支持运行期查询驱动能力或注册新所驱动）。
    pub fn venue_registry(&self) -> &VenueRegistry {
        &self.registry
    }

    /// 返回私有实时账户 WebSocket 事件广播中心句柄。
    pub fn user_stream_hub(&self) -> &PrivateUserStreamHub {
        &self.user_stream_hub
    }

    /// 返回累计触发的断流/Lagged 自动 REST 补洞次数。
    pub fn gap_heal_runs_total(&self) -> u64 {
        self.gap_heal_runs.load(Ordering::Relaxed)
    }

    /// 为原始 `client_order_id` 派生并双向登记 Hyperliquid `0x...` `cloid`，使 WS `orderUpdates`/`userFills` 与 REST 查单共享同一成交游标。
    pub fn register_hyperliquid_cloid(&self, client_order_id: &str, now_ms: i64) -> String {
        let cloid = derive_hyperliquid_cloid_hex(client_order_id);
        self.user_stream_hub
            .register_cloid_mapping(client_order_id, &cloid, now_ms);
        cloid
    }

    /// 将 Hyperliquid 推送或返回的 `0x...` `cloid` 逆向还原为原始 `client_order_id`（非 `cloid` 或未登记时原样返回）。
    pub fn resolve_client_order_id_from_cloid(&self, cloid_or_cid: &str) -> String {
        self.user_stream_hub.resolve_client_order_id(cloid_or_cid)
    }

    /// 查询原始 `client_order_id` 已登记的 Hyperliquid `0x...` `cloid`。
    pub fn lookup_cloid_for_client_order_id(&self, client_order_id: &str) -> Option<String> {
        self.user_stream_hub.lookup_cloid(client_order_id)
    }

    /// 执行零提币权限红线下的同账户现货 <-> 永续合约真实内部资金划转。
    pub async fn transfer_internal_wallet(
        &self,
        cred: &SubAccountCredential,
        direction: InternalWalletTransferDirection,
        asset: &str,
        amount: Decimal,
    ) -> anyhow::Result<InternalWalletTransferReceipt> {
        let sys_cfg = self.config_mgr.get_arc();
        let driver = self.registry.driver(cred.exchange)?;
        driver
            .transfer_internal_wallet(&self.client, &sys_cfg, cred, direction, asset, amount)
            .await
    }

    /// 暴露私有 WebSocket 成交通知唤醒句柄，供协调器在被动挂单驻留期间零轮询响应成交。
    pub fn ws_fill_notifier(&self) -> Arc<Notify> {
        self.ws_trade.fill_notifier()
    }

    /// 收集当前已启用交易所的轻量心跳探针 URL，用于定期预热保持 TLS 连接池处于热就绪态。
    pub fn active_prewarm_urls(&self) -> Vec<String> {
        let cfg = self.config_mgr.get_arc();
        if cfg.feed_mode == FeedMode::Simulated {
            return Vec::new();
        }
        let ex = &cfg.exchanges;
        let mut urls = Vec::with_capacity(7);
        if ex.binance.enabled {
            urls.push(format!(
                "{}/api/v3/ping",
                ex.binance.spot_rest_url.trim_end_matches('/')
            ));
            urls.push(format!(
                "{}/fapi/v1/ping",
                ex.binance.perp_rest_url.trim_end_matches('/')
            ));
        }
        if ex.okx.enabled {
            urls.push(format!(
                "{}/api/v5/public/time",
                ex.okx.spot_rest_url.trim_end_matches('/')
            ));
        }
        if ex.bybit.enabled {
            urls.push(format!(
                "{}/v5/market/time",
                ex.bybit.spot_rest_url.trim_end_matches('/')
            ));
        }
        if ex.astralx.enabled {
            urls.push(format!(
                "{}/openapi/v1/ping",
                ex.astralx.spot_rest_url.trim_end_matches('/')
            ));
        }
        if ex.hotcoin.enabled {
            urls.push(format!(
                "{}/v1/common/timestamp",
                ex.hotcoin.spot_rest_url.trim_end_matches('/')
            ));
            urls.push(format!(
                "{}/api/v1/perpetual/public/time",
                ex.hotcoin.perp_rest_url.trim_end_matches('/')
            ));
        }
        urls
    }

    /// 启动后台 `20s` TLS 连接池保活预热器、三大所常驻鉴权 WebSocket 交易专线与六大所私有账户实时流守护协程。
    pub fn spawn_low_latency_daemons(
        &self,
        shutdown: watch::Receiver<bool>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = self.ws_trade.spawn_sessions(shutdown.clone());
        handles.extend(spawn_private_ws_streams(
            PrivateWsStreamContext {
                config_mgr: self.config_mgr.clone(),
                vault: self.vault.clone(),
                store: self.store.clone(),
                hub: self.user_stream_hub.clone(),
                http: self.client.clone(),
            },
            shutdown.clone(),
        ));
        handles.push(self.spawn_private_ws_fill_consumer(shutdown.clone()));
        let exec = self.clone();
        let mut sd = shutdown;
        handles.push(tokio::spawn(async move {
            exec.warm_http_pool_once().await;
            let mut ticker = tokio::time::interval(Duration::from_secs(HTTP_PREWARM_INTERVAL_SECS));
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = sd.changed() => break,
                    _ = ticker.tick() => exec.warm_http_pool_once().await,
                }
            }
        }));
        handles
    }

    fn spawn_private_ws_fill_consumer(
        &self,
        mut shutdown: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let exec = self.clone();
        let mut rx = self.user_stream_hub.subscribe();
        let notifier = self.ws_fill_notifier();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    recv_res = rx.recv() => match recv_res {
                        Ok(PrivateUserStreamEvent::StreamResyncRequired {
                            account_id,
                            exchange,
                            instrument,
                            reason,
                            skipped_events,
                            ..
                        }) => {
                            if reason == "consumer_broadcast_lagged" {
                                continue;
                            }
                            info!(
                                exchange = %exchange,
                                account_id = %account_id,
                                instrument = ?instrument,
                                reason = %reason,
                                skipped_events,
                                "收到私有流重连补洞信号，启动 REST openOrders + 近期成交补洞"
                            );
                            let heal_exec = exec.clone();
                            let acc_opt = (!account_id.trim().is_empty()).then_some(account_id);
                            tokio::spawn(async move {
                                let _ = heal_exec
                                    .heal_private_stream_gap(Some(exchange), acc_opt.as_deref(), instrument)
                                    .await;
                            });
                        }
                        Ok(ev) => {
                            exec.ingest_private_ws_event(&ev, None);
                            notifier.notify_waiters();
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                            warn!(
                                skipped_events = skipped,
                                "Private user WS fill consumer lagged; emitting StreamResyncRequired and healing via REST"
                            );
                            let now_ms = Utc::now().timestamp_millis();
                            for ex in ExchangeId::ALL {
                                if !exec.vault.all_configured_accounts_for(ex).is_empty() {
                                    exec.user_stream_hub.publish(
                                        PrivateUserStreamEvent::StreamResyncRequired {
                                            account_id: String::new(),
                                            exchange: ex,
                                            instrument: None,
                                            reason: "consumer_broadcast_lagged".to_string(),
                                            skipped_events: skipped,
                                            timestamp_ms: now_ms,
                                        },
                                    );
                                }
                            }
                            let heal_exec = exec.clone();
                            tokio::spawn(async move {
                                let _ = heal_exec.heal_private_stream_gap(None, None, None).await;
                            });
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    },
                }
            }
        })
    }

    async fn warm_http_pool_once(&self) {
        let urls = self.active_prewarm_urls();
        let mut probes = Vec::with_capacity(urls.len());
        for url in urls {
            let client = self.client.clone();
            probes.push(tokio::spawn(async move {
                if let Ok(resp) = client.get(&url).send().await {
                    if let Err(err) = resp.bytes().await {
                        tracing::debug!("HTTP prewarm drain failed: {}", err);
                    }
                }
            }));
        }
        for probe in probes {
            if let Err(err) = probe.await {
                tracing::debug!("HTTP prewarm task join error: {}", err);
            }
        }
    }

    /// 在实盘发单前对全拓扑委托（单腿量化、双腿同币对套利、异币对截面多空、三腿闭环）强制执行最小步长与 `min_notional` 门槛预检；
    /// 同币对双腿严格调用 `arb_types::realign_same_symbol_dual_leg_sizing` 唯一事实源，并完整保留子账户专属 VIP 费率与平台币抵扣优势。
    pub async fn align_live_opportunity_lots(&self, opp: &mut ArbitrageOpportunity) -> bool {
        if opp.legs.is_empty() {
            return false;
        }
        let sys_cfg = self.config_mgr.get_arc();
        let mut leg_constraints = Vec::with_capacity(opp.legs.len());
        for leg in &opp.legs {
            let (step, min_qty, min_notional) = self
                .resolve_venue_lot_constraints(&sys_cfg, leg.exchange, leg.instrument, &leg.symbol)
                .await;
            leg_constraints.push((step, min_qty, min_notional));
        }

        if opp.legs.len() == 2
            && opp.legs[0].symbol == opp.legs[1].symbol
            && opp.legs[0].side != opp.legs[1].side
        {
            return self.align_same_symbol_dual_leg_ssot(opp, &sys_cfg, &leg_constraints);
        }

        for (leg, (step, min_qty, min_notional)) in
            opp.legs.iter_mut().zip(leg_constraints)
        {
            let aligned_qty = quantize_down_to_step(leg.quantity, step.max(dec!(0.00000001)));
            if aligned_qty <= Decimal::ZERO || aligned_qty < min_qty {
                return false;
            }
            if leg.expected_price > Decimal::ZERO {
                let leg_usd = self
                    .store
                    .quote_to_usd(&leg.symbol, aligned_qty * leg.expected_price);
                if leg_usd < min_notional {
                    return false;
                }
            }
            leg.quantity = aligned_qty;
        }
        if opp.legs.len() == 1 && opp.legs[0].expected_price > Decimal::ZERO {
            opp.notional_usd = self
                .store
                .quote_to_usd(
                    &opp.legs[0].symbol,
                    opp.legs[0].quantity * opp.legs[0].expected_price,
                )
                .round_dp(2);
        }
        true
    }

    fn align_same_symbol_dual_leg_ssot(
        &self,
        opp: &mut ArbitrageOpportunity,
        sys_cfg: &SystemConfig,
        leg_constraints: &[(Decimal, Decimal, Decimal)],
    ) -> bool {
        let (buy_idx, sell_idx) = if opp.legs[0].side == Side::Buy {
            (0usize, 1usize)
        } else {
            (1usize, 0usize)
        };
        let buy_leg = &opp.legs[buy_idx];
        let sell_leg = &opp.legs[sell_idx];
        let (b_step, b_min_qty, b_min_notional) = leg_constraints[buy_idx];
        let (s_step, s_min_qty, s_min_notional) = leg_constraints[sell_idx];

        let is_buy_maker = buy_idx == 0 && opp.resolved_algorithm().is_maker_first_hedge();
        let scoped_buy_acc = self.vault.active_scoped_account_id(buy_leg.exchange);
        let spot_buy_fee_rate = if buy_leg.instrument == InstrumentType::Spot {
            if self.is_account_platform_token_discount_enabled(
                scoped_buy_acc.as_deref(),
                buy_leg.exchange,
            ) {
                Decimal::ZERO
            } else if let Some(vip_rate) = self.lookup_account_fee_rate(
                scoped_buy_acc.as_deref(),
                buy_leg.exchange,
                &buy_leg.symbol,
                InstrumentType::Spot,
                is_buy_maker,
            ) {
                vip_rate.max(Decimal::ZERO)
            } else {
                let configured_rate = if is_buy_maker {
                    sys_cfg.exchanges.maker_fee_rate_for(
                        buy_leg.exchange,
                        &buy_leg.symbol,
                        InstrumentType::Spot,
                    )
                } else {
                    sys_cfg.exchanges.taker_fee_rate_for(
                        buy_leg.exchange,
                        &buy_leg.symbol,
                        InstrumentType::Spot,
                    )
                }
                .max(Decimal::ZERO);
                // 若上游执行节点（如 `tick_evaluator`）在进入 `with_scoped_accounts` 前已用子账户专属低 VIP 费率或 0 费率完成了
                // `realign_same_symbol_dual_leg_sizing`，严格保护上游 VIP 费率推导出的 gross-up 比例，禁止用全局默认 VIP0 费率反向削减卖腿数量！
                if buy_leg.quantity > sell_leg.quantity && sell_leg.quantity > Decimal::ZERO {
                    let implied_vip_rate =
                        (Decimal::ONE - (sell_leg.quantity / buy_leg.quantity)).max(Decimal::ZERO);
                    configured_rate.min(implied_vip_rate)
                } else if buy_leg.quantity == sell_leg.quantity
                    && buy_leg.quantity > Decimal::ZERO
                    && opp.cost_breakdown.is_some()
                {
                    Decimal::ZERO
                } else {
                    configured_rate
                }
            }
        } else {
            Decimal::ZERO
        };

        let buy_px_usd = if buy_leg.expected_price > Decimal::ZERO {
            self.store
                .quote_to_usd(&buy_leg.symbol, buy_leg.expected_price)
        } else {
            Decimal::ZERO
        };
        let sell_px_usd = if sell_leg.expected_price > Decimal::ZERO {
            self.store
                .quote_to_usd(&sell_leg.symbol, sell_leg.expected_price)
        } else {
            Decimal::ZERO
        };

        let Some(sized) = crate::types::realign_same_symbol_dual_leg_sizing(
            crate::types::DualLegRealignInput {
                buy_qty: buy_leg.quantity,
                sell_qty: sell_leg.quantity,
                buy_instrument: buy_leg.instrument,
                spot_buy_fee_rate,
                buy_price_usd: buy_px_usd,
                sell_price_usd: sell_px_usd,
                buy_spec: crate::types::StrategyMarketSpec::new(
                    Decimal::ZERO,
                    b_step.max(dec!(0.00000001)),
                    b_min_qty,
                    b_min_notional,
                    Decimal::ONE,
                ),
                sell_spec: crate::types::StrategyMarketSpec::new(
                    Decimal::ZERO,
                    s_step.max(dec!(0.00000001)),
                    s_min_qty,
                    s_min_notional,
                    Decimal::ONE,
                ),
            },
        ) else {
            return false;
        };

        opp.legs[buy_idx].quantity = sized.buy_order_qty;
        opp.legs[sell_idx].quantity = sized.sell_order_qty;
        if opp.legs[sell_idx].expected_price > Decimal::ZERO {
            opp.notional_usd = self
                .store
                .quote_to_usd(
                    &opp.legs[sell_idx].symbol,
                    sized.sell_order_qty * opp.legs[sell_idx].expected_price,
                )
                .round_dp(2);
        }
        true
    }

    async fn resolve_venue_lot_constraints(
        &self,
        sys_cfg: &SystemConfig,
        exchange: ExchangeId,
        instrument: InstrumentType,
        symbol: &str,
    ) -> (Decimal, Decimal, Decimal) {
        let Ok(driver) = self.registry.driver(exchange) else {
            return (dec!(0.0001), Decimal::ZERO, dec!(5));
        };
        let cat_snap = self.catalog_snapshot();
        let ctx = VenueDriverContext {
            client: &self.client,
            vault: &self.vault,
            sys_cfg,
            store: &self.store,
            ws_trade: &self.ws_trade,
            catalog: cat_snap.as_ref(),
        };
        driver.resolve_lot_constraints(&ctx, instrument, symbol).await
    }

    /// 紧急全平当前主凭据与所有已配置子账户下所有交易所的非零永续合约持仓。
    pub async fn flatten_all_live_perp_positions(&self) -> LiveFlattenReport {
        self.flatten_scoped_live_perp_positions(&ExchangeId::ALL, None, &[])
            .await
    }

    /// 按策略绑定的交易所与标的币对范围精准平掉对应实盘永续合约头寸。
    pub async fn flatten_scoped_live_perp_positions(
        &self,
        exchanges: &[ExchangeId],
        symbol_allowlist: Option<&[String]>,
        synced_positions: &[crate::types::ExchangeSyncedPosition],
    ) -> LiveFlattenReport {
        execute_scoped_flatten(self, exchanges, symbol_allowlist, synced_positions).await
    }

    /// 紧急撤销指定交易所与币对过滤范围内的全部实盘未结挂单（Kill-Switch `CancelAll` 逃生通道），返回已成功确认撤销的数量。
    pub async fn cancel_all_open_orders(
        &self,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
    ) -> usize {
        execute_cancel_all_open_orders(self, exchange_filter, symbol_filter).await
    }

    /// 紧急撤销指定范围内全部实盘未结挂单并逐笔核验响应码，任何单笔失败（如 OKX `sCode != "0"`）均通过 `Err(report)` 显式上浮。
    pub async fn cancel_all_open_orders_checked(
        &self,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
    ) -> std::result::Result<CancelAllOrdersReport, CancelAllOrdersReport> {
        execute_cancel_all_open_orders_checked(self, exchange_filter, symbol_filter).await
    }

    async fn dispatch_venue_place(
        &self,
        sys_cfg: &SystemConfig,
        req: &OrderRequest,
    ) -> VenueOrderResult {
        let driver = self
            .registry
            .driver(req.exchange)
            .map_err(crate::execution::venues::VenuePlaceError::rejected)?;
        let cat_snap = self.catalog_snapshot();
        let ctx = VenueDriverContext {
            client: &self.client,
            vault: &self.vault,
            sys_cfg,
            store: &self.store,
            ws_trade: &self.ws_trade,
            catalog: cat_snap.as_ref(),
        };
        driver.place_order(&ctx, req).await
    }

    async fn dispatch_order_lifecycle(
        &self,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> anyhow::Result<MakerOrderProgress> {
        let sys_cfg = self.config_mgr.get_arc();
        let driver = self.registry.driver(req.exchange)?;
        let cat_snap = self.catalog_snapshot();
        let ctx = VenueDriverContext {
            client: &self.client,
            vault: &self.vault,
            sys_cfg: &sys_cfg,
            store: &self.store,
            ws_trade: &self.ws_trade,
            catalog: cat_snap.as_ref(),
        };
        driver.order_lifecycle(&ctx, req, order_id, is_cancel).await
    }

    /// 解析 `(ExchangeId, canonical_order_key)` 复合结算键，并在首次建立 `(exchange, oid) -> cid` 绑定时原子移除合并孤儿 `(exchange, oid)` 桶。
    fn resolve_canonical_fill_key(
        &self,
        exchange: ExchangeId,
        client_order_id: &str,
        exchange_order_id: &str,
        now_ms: i64,
    ) -> CanonicalOrderKey {
        let resolved_cid = self.resolve_client_order_id_from_cloid(client_order_id);
        let cid = resolved_cid.trim();
        let oid = exchange_order_id.trim();
        if !cid.is_empty() {
            let canon = cid.replace(['-', '_'], "");
            if !oid.is_empty() {
                let oid_key = (exchange, oid.to_string());
                self.order_id_aliases
                    .insert(oid_key.clone(), (canon.clone(), now_ms));
                if oid != canon {
                    let target_key = (exchange, canon.clone());
                    if let Some((_, orphan_st)) = self.order_settlements.remove(&oid_key) {
                        match self.order_settlements.entry(target_key.clone()) {
                            Entry::Occupied(mut occ) => occ.get_mut().merge_orphan(orphan_st),
                            Entry::Vacant(vac) => {
                                vac.insert(orphan_st);
                            }
                        }
                    }
                    if let Some((_, (sd, ts))) = self.order_sides.remove(&oid_key) {
                        self.order_sides.entry(target_key).or_insert((sd, ts));
                    }
                }
            }
            return (exchange, canon);
        }
        if !oid.is_empty() {
            let oid_key = (exchange, oid.to_string());
            if let Some(hit) = self.order_id_aliases.get(&oid_key) {
                return (exchange, hit.value().0.clone());
            }
            return oid_key;
        }
        (exchange, "anon-order".to_string())
    }

    /// 解析订单真实目标杠杆：优先显式 > 规范键 `tracked_orders` > `exchange_order_id` 匹配 > 同账户同合约活跃在途委托（兼容孤儿 `oid` 先于 `cid` 到达的竞态）。
    fn resolve_order_effective_leverage(
        &self,
        key: &CanonicalOrderKey,
        account_id: Option<&str>,
        symbol: &str,
        instrument: InstrumentType,
        explicit_lev: Option<Decimal>,
    ) -> Decimal {
        if let Some(lev) = explicit_lev.filter(|&l| l > Decimal::ONE) {
            return lev;
        }
        if let Some(tr) = self.tracked_orders.get(key) {
            if tr.req.effective_leverage > Decimal::ZERO {
                return tr.req.effective_leverage;
            }
        }
        for entry in self.tracked_orders.iter() {
            let tr = entry.value();
            if tr.req.exchange == key.0
                && tr.exchange_order_id.as_deref() == Some(key.1.as_str())
                && tr.req.effective_leverage > Decimal::ZERO
            {
                return tr.req.effective_leverage;
            }
        }
        let acc_filter = account_id.map(str::trim).filter(|s| !s.is_empty());
        let mut candidate_lev: Option<Decimal> = None;
        for entry in self.tracked_orders.iter() {
            let tr = entry.value();
            if tr.is_terminal
                || tr.req.exchange != key.0
                || tr.req.instrument != instrument
                || !tr.req.symbol.eq_ignore_ascii_case(symbol)
                || tr.req.effective_leverage <= Decimal::ZERO
            {
                continue;
            }
            if let Some(target_acc) = acc_filter {
                if let Some(tr_acc) =
                    tr.account_id.as_deref().map(str::trim).filter(|s| !s.is_empty())
                {
                    if !tr_acc.eq_ignore_ascii_case(target_acc) {
                        continue;
                    }
                }
            }
            match candidate_lev {
                None => candidate_lev = Some(tr.req.effective_leverage),
                Some(prev) if prev == tr.req.effective_leverage => {}
                Some(_) => {
                    candidate_lev = None;
                    break;
                }
            }
        }
        if let Some(lev) = candidate_lev {
            return lev;
        }
        explicit_lev
            .filter(|&l| l > Decimal::ZERO)
            .unwrap_or(Decimal::ONE)
    }

    fn resolve_order_max_qty(&self, key: &CanonicalOrderKey) -> Option<Decimal> {
        self.tracked_orders
            .get(key)
            .map(|tr| tr.req.quantity)
            .filter(|&q| q > Decimal::ZERO)
    }

    /// 读取指定账户在交易所时钟同步阶段测得的 `clock_offset_ms`，用于将本地无 `trade_ids` 快照对齐至交易所时钟域。
    fn account_clock_offset_ms(&self, exchange: ExchangeId, account_id: Option<&str>) -> i64 {
        if let Some(acc) = account_id.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(cred) = self.vault.credential_for_account(acc) {
                if cred.exchange == exchange {
                    return cred.clock_offset_ms;
                }
            }
        }
        self.vault
            .active_credential_for(exchange)
            .map(|c| c.clock_offset_ms)
            .unwrap_or(0)
    }

    /// 按 `AtomicI64` `30s` 节流触发惰性过期清理，彻底杜绝原 `len >= 1024` 时每单全分片加锁扫描造成的尾延迟毛刺。
    fn prune_settled_ledgers_if_needed(&self, now_ms: i64) {
        self.trade_deduper.maybe_prune(now_ms);
        let prev = self.last_ledger_prune_ms.load(Ordering::Relaxed);
        if now_ms.saturating_sub(prev) < LEDGER_PRUNE_INTERVAL_MS {
            return;
        }
        if self
            .last_ledger_prune_ms
            .compare_exchange(prev, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        self.order_settlements
            .retain(|_, st| now_ms.saturating_sub(st.updated_at_ms) <= SETTLED_MAKER_TTL_MS);
        self.order_id_aliases
            .retain(|_, (_, ts)| now_ms.saturating_sub(*ts) <= SETTLED_MAKER_TTL_MS);
        self.order_sides
            .retain(|_, (_, ts)| now_ms.saturating_sub(*ts) <= SETTLED_MAKER_TTL_MS);
        self.tracked_orders
            .retain(|_, tr| now_ms.saturating_sub(tr.sent_at_ms) <= SETTLED_MAKER_TTL_MS);
        self.last_gap_heal_ms
            .retain(|_, ts| now_ms.saturating_sub(*ts) <= SETTLED_MAKER_TTL_MS);
    }

    /// 在极端缺少交易所成交均价时按委托类型解析安全参考价（仅 `PostOnly` 允许回退挂单限价；吃单仅允许回退 `5,000ms` 内新鲜对手盘 BBO/中间价）；否则严格 Fail-Closed 返回 `None`。
    fn resolve_degraded_fill_price(
        &self,
        req: &OrderRequest,
        raw_fill_px: Decimal,
    ) -> Option<Decimal> {
        if raw_fill_px > Decimal::ZERO {
            return Some(raw_fill_px);
        }
        let now_ms = Utc::now().timestamp_millis();
        let book_px = self
            .store
            .get_book(req.exchange, &req.symbol, req.instrument)
            .filter(|b| self.store.is_book_fresh_at(b.as_ref(), now_ms, 5_000))
            .and_then(|b| match req.side {
                Side::Buy => b.best_ask().map(|l| l.price).or_else(|| b.mid_price()),
                Side::Sell => b.best_bid().map(|l| l.price).or_else(|| b.mid_price()),
            })
            .filter(|p| *p > Decimal::ZERO);
        if req.order_type == OrderType::PostOnly {
            req.limit_price.filter(|p| *p > Decimal::ZERO).or(book_px)
        } else {
            book_px
        }
    }

    /// 严格按量纲安全与 `<= 250 bps` 异常护栏折算交易所上报的原始手续费至美元（同时兼容 `{ASSET}/USDT`、`{ASSET}/USDC` 与本笔基础币成交价）。
    #[allow(clippy::too_many_arguments)]
    fn resolve_verified_reported_fee_usd(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        filled_qty: Decimal,
        avg_fill_price: Decimal,
        reported_fee: Option<Decimal>,
        reported_fee_asset: Option<&str>,
        now_ms: i64,
    ) -> Option<Decimal> {
        if filled_qty <= Decimal::ZERO || avg_fill_price <= Decimal::ZERO {
            return None;
        }
        if let Some(usd) = self.store.resolve_reported_fee_usd(
            crate::market::store::ReportedFillFeeInput {
                exchange,
                symbol,
                instrument,
                filled_qty,
                avg_fill_price,
                reported_fee,
                reported_fee_asset,
                now_ms,
            },
        ) {
            return Some(usd);
        }
        let raw_fee = reported_fee?.abs();
        let usd = try_normalize_commission_to_usd(
            raw_fee,
            reported_fee_asset,
            symbol,
            avg_fill_price,
            Some(&self.store),
            now_ms,
        )?;
        let quote_fx = self
            .store
            .try_venue_quote_to_usdt_rate_at(exchange, symbol, instrument, now_ms)
            .filter(|r| *r > Decimal::ZERO)
            .or_else(|| {
                if exchange == ExchangeId::Hyperliquid && instrument == InstrumentType::Perp {
                    return None;
                }
                let (_, q) = split_symbol(symbol)?;
                (q.eq_ignore_ascii_case("USDT") || q.eq_ignore_ascii_case("USD"))
                    .then_some(Decimal::ONE)
            })?;
        let notional_usd = filled_qty * avg_fill_price * quote_fx;
        if notional_usd <= Decimal::ZERO {
            return None;
        }
        let bps = (usd / notional_usd) * dec!(10_000);
        (bps <= MAX_SANITY_FEE_BPS).then(|| usd.round_dp(6))
    }

    /// 计算现货买单应从到账基础资产中扣减的真实基础币手续费：
    /// **仅当真实扣费币种 `fee_asset == base_asset` 时才扣减**；
    /// 当开启平台币抵扣（如 `BNB` / `OKB`）、UTA 扣计价币（`USDT` / `USDC`）或 Maker 零费率时，严格返回 `0`（到账全额 `qty`）。
    #[allow(clippy::too_many_arguments)]
    fn compute_spot_buy_fee_in_base(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        side: Side,
        qty: Decimal,
        fee_rate: Decimal,
        raw_fee: Option<Decimal>,
        effective_fee_asset: Option<&str>,
    ) -> Decimal {
        if instrument != InstrumentType::Spot || side != Side::Buy || qty <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let Some((base_asset, _)) = split_symbol(symbol) else {
            return Decimal::ZERO;
        };
        if let Some(fa) = effective_fee_asset.map(str::trim).filter(|s| !s.is_empty()) {
            if !fa.eq_ignore_ascii_case(base_asset) {
                return Decimal::ZERO;
            }
            if let Some(rf) = raw_fee {
                return rf.abs().min(qty).normalize();
            }
            return if fee_rate > Decimal::ZERO {
                (qty * fee_rate).min(qty).normalize()
            } else {
                Decimal::ZERO
            };
        }
        if raw_fee == Some(Decimal::ZERO)
            || self.is_account_platform_token_discount_enabled(account_id, exchange)
            || fee_rate <= Decimal::ZERO
        {
            return Decimal::ZERO;
        }
        (qty * fee_rate).min(qty).normalize()
    }

    /// 以单调递增游标对订单累计成交量与累计手续费执行幂等差额入账（兼容 `execute_order` / `query` / `cancel` / `reconcile` / 补洞）。
    ///
    /// 返回 `(total_fee_usd, total_fee_in_base_qty, resolved_authoritative_fee_usd)`。
    fn settle_monotonic_order_fill_with_fees(
        &self,
        input: OrderMonotonicSettleInput<'_>,
    ) -> (Decimal, Decimal, Option<Decimal>) {
        let now_ms = Utc::now().timestamp_millis();
        let venue_now_ms = now_ms
            .saturating_add(self.account_clock_offset_ms(input.req.exchange, input.account_id));
        let key = self.resolve_canonical_fill_key(
            input.req.exchange,
            &input.req.client_order_id,
            input.exchange_order_id,
            now_ms,
        );
        self.order_sides
            .insert(key.clone(), (input.req.side, now_ms));

        let clean_cum_qty = input.cum_filled_qty.max(Decimal::ZERO);
        if clean_cum_qty <= Decimal::ZERO {
            if input.is_terminal {
                if let Some(mut tr) = self.tracked_orders.get_mut(&key) {
                    if !input.exchange_order_id.trim().is_empty() {
                        tr.exchange_order_id = Some(input.exchange_order_id.to_string());
                    }
                    tr.is_terminal = true;
                }
                let mut state = self
                    .order_settlements
                    .entry(key)
                    .or_insert_with(|| OrderSettlementState::new(now_ms));
                let locked = state.settled_qty.max(Decimal::ZERO);
                state.terminal_cum_qty =
                    Some(state.terminal_cum_qty.map_or(locked, |prev| prev.max(locked)));
                state.updated_at_ms = now_ms;
            }
            return (Decimal::ZERO, Decimal::ZERO, None);
        }

        // 非 PostOnly 订单缺少真实成交均价（raw_fill_px <= 0）时，无论 input.is_terminal 是否为 true，一律拒绝入账并禁止锁死 terminal_cum_qty！
        if input.raw_fill_px <= Decimal::ZERO && input.req.order_type != OrderType::PostOnly {
            return (Decimal::ZERO, Decimal::ZERO, None);
        }
        // 非终态且尚未回填真实成交均价、亦未携带 `trade_ids` 时，严禁用限价或盘口降级价抢先写入未归因份额。
        if !input.is_terminal && input.raw_fill_px <= Decimal::ZERO && input.trade_ids.is_empty() {
            return (Decimal::ZERO, Decimal::ZERO, None);
        }

        if input.is_terminal {
            if let Some(mut tr) = self.tracked_orders.get_mut(&key) {
                if !input.exchange_order_id.trim().is_empty() {
                    tr.exchange_order_id = Some(input.exchange_order_id.to_string());
                }
                tr.is_terminal = true;
            }
        }

        let sys_cfg = self.config_mgr.get_arc();
        let is_maker = input.req.order_type == OrderType::PostOnly;
        let fee_rate = self.effective_fee_rate_for(
            &sys_cfg,
            input.account_id,
            input.req.exchange,
            &input.req.symbol,
            input.req.instrument,
            is_maker,
        );
        let Some(fill_px) = self.resolve_degraded_fill_price(input.req, input.raw_fill_px) else {
            warn!(
                exchange = %input.req.exchange,
                symbol = %input.req.symbol,
                order_id = %input.exchange_order_id,
                "成交均价、限价与实时盘口全部缺失，拒绝伪造 $1.00 价格入账，等待权威对账核实"
            );
            return (Decimal::ZERO, Decimal::ZERO, None);
        };

        let hub_meta = self.user_stream_hub.lookup_observed_order_fee_meta(
            input.req.exchange,
            &input.req.client_order_id,
            input.exchange_order_id,
        );
        let cached_fee_asset = self
            .order_settlements
            .get(&key)
            .and_then(|s| s.last_fee_asset.clone());

        let explicit_fee_asset = input
            .reported_fee_asset
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                if input.req.exchange == ExchangeId::Hyperliquid {
                    canonical_hl_spot_token(s)
                } else {
                    s.to_ascii_uppercase()
                }
            })
            .or_else(|| {
                hub_meta
                    .as_ref()
                    .and_then(|m| m.fee_asset.as_deref())
                    .map(|s| {
                        if input.req.exchange == ExchangeId::Hyperliquid {
                            canonical_hl_spot_token(s)
                        } else {
                            s.to_ascii_uppercase()
                        }
                    })
            })
            .or(cached_fee_asset);

        let effective_raw_fee = input
            .reported_fee
            .or_else(|| hub_meta.as_ref().and_then(|m| m.raw_cum_fee));

        let effective_fee_asset = explicit_fee_asset.or_else(|| {
            if effective_raw_fee.is_some() {
                if input.req.instrument == InstrumentType::Spot
                    && input.req.side == Side::Buy
                    && self.is_account_platform_token_discount_enabled(
                        input.account_id,
                        input.req.exchange,
                    )
                {
                    None
                } else {
                    infer_default_fee_asset(
                        input.req.exchange,
                        input.req.instrument,
                        input.req.side,
                        &input.req.symbol,
                    )
                }
            } else {
                None
            }
        });

        let authoritative_fee_usd = self.resolve_verified_reported_fee_usd(
            input.req.exchange,
            &input.req.symbol,
            input.req.instrument,
            clean_cum_qty,
            fill_px,
            effective_raw_fee,
            effective_fee_asset.as_deref(),
            now_ms,
        );
        let total_notional_usd = self
            .store
            .quote_to_usd(&input.req.symbol, clean_cum_qty * fill_px);
        let estimated_fee_usd = (total_notional_usd * fee_rate.max(Decimal::ZERO)).round_dp(6);
        let total_fee_usd = authoritative_fee_usd.unwrap_or(estimated_fee_usd);
        let total_fee_in_base = self.compute_spot_buy_fee_in_base(
            input.account_id,
            input.req.exchange,
            &input.req.symbol,
            input.req.instrument,
            input.req.side,
            clean_cum_qty,
            fee_rate,
            effective_raw_fee,
            effective_fee_asset.as_deref(),
        );

        let mut newly_claimed_trades = false;
        for tid in input.trade_ids {
            if self.trade_deduper.try_claim(input.req.exchange, tid, now_ms) {
                newly_claimed_trades = true;
            }
        }
        let eff_leverage = self.resolve_order_effective_leverage(
            &key,
            input.account_id,
            &input.req.symbol,
            input.req.instrument,
            Some(input.req.effective_leverage),
        );
        let quote_fx = self
            .store
            .try_venue_quote_to_usdt_rate_at(
                input.req.exchange,
                &input.req.symbol,
                input.req.instrument,
                now_ms,
            )
            .filter(|r| *r > Decimal::ZERO);

        let (delta_qty, delta_fee_usd, delta_fee_in_base) = {
            let mut state = self
                .order_settlements
                .entry(key)
                .or_insert_with(|| OrderSettlementState::new(now_ms));
            if effective_fee_asset.is_some() {
                state.last_fee_asset = effective_fee_asset.clone();
            }
            state.last_cum_reported_qty = state.last_cum_reported_qty.max(clean_cum_qty);
            if input.is_terminal {
                let locked = clean_cum_qty.max(state.settled_qty);
                state.terminal_cum_qty =
                    Some(state.terminal_cum_qty.map_or(locked, |prev| prev.max(locked)));
            }
            let dq = (clean_cum_qty - state.settled_qty).max(Decimal::ZERO);
            if !input.trade_ids.is_empty() {
                if newly_claimed_trades {
                    let absorbed = dq.max(
                        (clean_cum_qty - state.attributed_trade_qty_sum)
                            .max(Decimal::ZERO)
                            .min(state.unattributed_cum_qty),
                    );
                    let unattr_reduce = absorbed.min(state.unattributed_cum_qty);
                    state.unattributed_cum_qty -= unattr_reduce;
                }
                state.attributed_trade_qty_sum =
                    state.attributed_trade_qty_sum.max(clean_cum_qty - state.unattributed_cum_qty);
            } else if dq > Decimal::ZERO {
                let snap_ts = input
                    .venue_updated_at_ms
                    .filter(|&ts| ts > 0)
                    .unwrap_or(venue_now_ms);
                state.unattributed_cum_qty += dq;
                state.unattributed_snapshot_ts_ms =
                    state.unattributed_snapshot_ts_ms.max(snap_ts);
            }
            let df_usd = if dq > Decimal::ZERO {
                if authoritative_fee_usd.is_some() || state.settled_qty > Decimal::ZERO {
                    (total_fee_usd - state.settled_fee_usd).max(Decimal::ZERO)
                } else {
                    let delta_notional = self.store.quote_to_usd(&input.req.symbol, dq * fill_px);
                    (delta_notional * fee_rate.max(Decimal::ZERO)).round_dp(6)
                }
            } else {
                Decimal::ZERO
            };
            let df_base = if dq > Decimal::ZERO {
                (total_fee_in_base - state.settled_fee_in_base).max(Decimal::ZERO)
            } else {
                Decimal::ZERO
            };
            if dq > Decimal::ZERO {
                state.settled_qty = clean_cum_qty;
                state.settled_fee_usd += df_usd;
                state.settled_fee_in_base += df_base;
                state.updated_at_ms = now_ms;
            } else if total_fee_usd > state.settled_fee_usd {
                state.settled_fee_usd = total_fee_usd;
                state.updated_at_ms = now_ms;
            }
            (dq, df_usd, df_base)
        };

        if delta_qty > Decimal::ZERO {
            self.portfolio.apply_account_fill_with_leverage_and_fx(
                input.account_id,
                input.req.exchange,
                &input.req.symbol,
                input.req.instrument,
                input.req.side,
                delta_qty,
                fill_px,
                delta_fee_usd,
                delta_fee_in_base,
                eff_leverage,
                quote_fx,
            );
        }
        self.prune_settled_ledgers_if_needed(now_ms);
        (total_fee_usd, total_fee_in_base, authoritative_fee_usd)
    }

    #[cfg(test)]
    fn settle_monotonic_order_fill(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
        cum_filled_qty: Decimal,
        raw_fill_px: Decimal,
    ) -> (Decimal, Decimal) {
        let scoped_acc = self.vault.active_scoped_account_id(req.exchange);
        let (fee_usd, fee_base, _) =
            self.settle_monotonic_order_fill_with_fees(OrderMonotonicSettleInput {
                req,
                account_id: scoped_acc.as_deref(),
                exchange_order_id,
                cum_filled_qty,
                raw_fill_px,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: &[],
                venue_updated_at_ms: None,
                is_terminal: false,
            });
        (fee_usd, fee_base)
    }

    /// 消费私有账户 WebSocket 推送的 `TradeFill`（逐笔增量，`trade_id` 幂等去重）与 `OrderUpdate`（订单累计汇总，差额入账防重复扣费）。
    pub fn ingest_private_ws_event(
        &self,
        event: &PrivateUserStreamEvent,
        fallback_side: Option<Side>,
    ) {
        match event {
            PrivateUserStreamEvent::TradeFill {
                account_id,
                exchange,
                symbol,
                instrument,
                trade_id,
                client_order_id,
                exchange_order_id,
                side,
                fill_qty,
                cum_filled_qty,
                fill_price,
                fee_usd,
                raw_fee,
                fee_asset,
                is_terminal,
                timestamp_ms,
            } => {
                if *fill_qty <= Decimal::ZERO || *fill_price <= Decimal::ZERO {
                    return;
                }
                let now_ms = Utc::now().timestamp_millis();
                if !self.trade_deduper.try_claim(*exchange, trade_id, now_ms) {
                    return;
                }
                let key = self.resolve_canonical_fill_key(
                    *exchange,
                    client_order_id,
                    exchange_order_id,
                    now_ms,
                );
                if let Some(s) = *side {
                    self.order_sides.insert(key.clone(), (s, now_ms));
                }
                let Some(resolved_side) = (*side)
                    .or_else(|| self.order_sides.get(&key).map(|e| e.value().0))
                    .or(fallback_side)
                else {
                    return;
                };
                if *is_terminal {
                    if let Some(mut tr) = self.tracked_orders.get_mut(&key) {
                        tr.is_terminal = true;
                    }
                }
                let acc_opt = (!account_id.trim().is_empty()).then_some(account_id.as_str());
                let max_order_qty = self.resolve_order_max_qty(&key);
                let eff_leverage = self.resolve_order_effective_leverage(
                    &key,
                    acc_opt,
                    symbol,
                    *instrument,
                    None,
                );
                let quote_fx = self
                    .store
                    .try_venue_quote_to_usdt_rate_at(*exchange, symbol, *instrument, now_ms)
                    .filter(|r| *r > Decimal::ZERO);

                let sys_cfg = self.config_mgr.get_arc();
                let fee_rate = self.effective_fee_rate_for(
                    &sys_cfg,
                    acc_opt,
                    *exchange,
                    symbol,
                    *instrument,
                    false,
                );
                let effective_fee_asset = fee_asset
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| {
                        if *exchange == ExchangeId::Hyperliquid {
                            canonical_hl_spot_token(s)
                        } else {
                            s.to_ascii_uppercase()
                        }
                    });

                let delta_qty = {
                    let mut state = self
                        .order_settlements
                        .entry(key.clone())
                        .or_insert_with(|| OrderSettlementState::new(now_ms));
                    if let Some(cum_qty) = cum_filled_qty.filter(|&q| q >= *fill_qty) {
                        // 携带原生同帧累计成交量（如 Binance `z`、Bybit `orderQty - leavesQty`）时，
                        // 直接按 `last_cum_reported_qty - attributed_trade_qty_sum` 精确重算未归因残差，彻底消除同毫秒多笔撮合吞单与时钟偏差翻倍！
                        state.attributed_trade_qty_sum += *fill_qty;
                        state.last_cum_reported_qty = state
                            .last_cum_reported_qty
                            .max(cum_qty)
                            .max(state.attributed_trade_qty_sum);
                        state.unattributed_cum_qty =
                            (state.last_cum_reported_qty - state.attributed_trade_qty_sum)
                                .max(Decimal::ZERO);
                        if *is_terminal {
                            let locked = cum_qty.max(state.settled_qty);
                            state.terminal_cum_qty = Some(
                                state
                                    .terminal_cum_qty
                                    .map_or(locked, |prev| prev.max(locked)),
                            );
                        }
                    } else {
                        // 无 `cum_filled_qty` 时，凡逐笔时间戳 `<=` 未归因快照时刻（含同毫秒 `OrderUpdate(ts=1000)` + `TradeFill(ts=1000)`）均精确吸收未归因残差；
                        // 同毫秒多笔成交 `T1(0.3)+T2(0.3)` 在 `T1` 将残差吸收归零后，`T2` 因 `unattributed_cum_qty == 0` 全额推进 `attributed_trade_qty_sum`，既零翻倍又零吞单！
                        if state.unattributed_cum_qty > Decimal::ZERO
                            && *timestamp_ms <= state.unattributed_snapshot_ts_ms
                        {
                            let absorbed = (*fill_qty).min(state.unattributed_cum_qty);
                            state.unattributed_cum_qty -= absorbed;
                        }
                        state.attributed_trade_qty_sum += *fill_qty;
                    }
                    if let Some(prev_cap) = state.terminal_cum_qty {
                        let unattr_cap = match max_order_qty {
                            Some(mq) => prev_cap.max(state.attributed_trade_qty_sum).min(mq),
                            None => prev_cap.max(state.attributed_trade_qty_sum),
                        };
                        let combined = state.attributed_trade_qty_sum + state.unattributed_cum_qty;
                        if combined > unattr_cap && state.unattributed_cum_qty > Decimal::ZERO {
                            let overflow =
                                (combined - unattr_cap).min(state.unattributed_cum_qty);
                            state.unattributed_cum_qty -= overflow;
                        }
                    } else if let Some(mq) = max_order_qty {
                        let combined = state.attributed_trade_qty_sum + state.unattributed_cum_qty;
                        if combined > mq && state.unattributed_cum_qty > Decimal::ZERO {
                            let overflow = (combined - mq).min(state.unattributed_cum_qty);
                            state.unattributed_cum_qty -= overflow;
                        }
                    }
                    if effective_fee_asset.is_some() {
                        state.last_fee_asset = effective_fee_asset.clone();
                    }
                    let raw_target = state.attributed_trade_qty_sum + state.unattributed_cum_qty;
                    let bounded_raw_target = match max_order_qty {
                        Some(mq) => raw_target.min(mq),
                        None => raw_target,
                    };
                    if let Some(prev_cap) = state.terminal_cum_qty {
                        state.terminal_cum_qty = Some(prev_cap.max(bounded_raw_target));
                    }
                    let effective_cap = state.terminal_cum_qty.or(max_order_qty);
                    let target_settled = match effective_cap {
                        Some(cap_qty) => raw_target.min(cap_qty),
                        None => raw_target,
                    };
                    let dq = (target_settled - state.settled_qty).max(Decimal::ZERO);
                    if dq > Decimal::ZERO {
                        state.settled_qty += dq;
                        state.updated_at_ms = now_ms;
                    }
                    dq
                };

                if delta_qty > Decimal::ZERO {
                    let scale = if *fill_qty > Decimal::ZERO {
                        delta_qty / *fill_qty
                    } else {
                        Decimal::ONE
                    };
                    let delta_fee_usd = if *fee_usd > Decimal::ZERO {
                        (*fee_usd * scale).round_dp(6)
                    } else if let Some(norm_usd) = try_normalize_commission_to_usd(
                        *raw_fee,
                        effective_fee_asset.as_deref(),
                        symbol,
                        *fill_price,
                        Some(&self.store),
                        now_ms,
                    )
                    .filter(|_| effective_fee_asset.is_some())
                    {
                        (norm_usd * scale).round_dp(6)
                    } else {
                        let notional = self.store.quote_to_usd(symbol, delta_qty * *fill_price);
                        (notional * fee_rate.max(Decimal::ZERO)).round_dp(6)
                    };
                    let scaled_raw_fee =
                        (effective_fee_asset.is_some() || *raw_fee > Decimal::ZERO)
                            .then(|| (*raw_fee).abs() * scale);
                    let delta_fee_in_base = self.compute_spot_buy_fee_in_base(
                        acc_opt,
                        *exchange,
                        symbol,
                        *instrument,
                        resolved_side,
                        delta_qty,
                        fee_rate,
                        scaled_raw_fee,
                        effective_fee_asset.as_deref(),
                    );
                    if let Some(mut state) = self.order_settlements.get_mut(&key) {
                        state.settled_fee_usd += delta_fee_usd;
                        state.settled_fee_in_base += delta_fee_in_base;
                    }
                    self.portfolio.apply_account_fill_with_leverage_and_fx(
                        acc_opt,
                        *exchange,
                        symbol,
                        *instrument,
                        resolved_side,
                        delta_qty,
                        *fill_price,
                        delta_fee_usd,
                        delta_fee_in_base,
                        eff_leverage,
                        quote_fx,
                    );
                }
                self.prune_settled_ledgers_if_needed(now_ms);
            }
            PrivateUserStreamEvent::OrderUpdate {
                account_id,
                exchange,
                symbol,
                instrument,
                client_order_id,
                exchange_order_id,
                venue_status,
                filled_qty,
                avg_fill_price,
                fee_usd,
                is_terminal,
                timestamp_ms,
            } => {
                let now_ms = Utc::now().timestamp_millis();
                let key = self.resolve_canonical_fill_key(
                    *exchange,
                    client_order_id,
                    exchange_order_id,
                    now_ms,
                );
                if *is_terminal {
                    if let Some(mut tr) = self.tracked_orders.get_mut(&key) {
                        tr.is_terminal = true;
                    }
                }
                let hub_meta = self.user_stream_hub.lookup_observed_order_fee_meta(
                    *exchange,
                    client_order_id,
                    exchange_order_id,
                );
                if let Some(s) = hub_meta.as_ref().and_then(|m| m.side) {
                    self.order_sides.insert(key.clone(), (s, now_ms));
                }
                let meta_fee_asset = hub_meta.as_ref().and_then(|m| {
                    m.fee_asset.as_deref().map(|fa| {
                        if *exchange == ExchangeId::Hyperliquid {
                            canonical_hl_spot_token(fa)
                        } else {
                            fa.to_ascii_uppercase()
                        }
                    })
                });
                // 对已同时订阅逐笔 `TradeFill` 私有流且无同帧累计量的 `Hotcoin / Astralx`（与 `Hyperliquid` 对齐）：
                // 非终态（`!is_terminal`）WS `OrderUpdate` 仅更新方向与扣费币种元数据，严禁抢跑推进 `unattributed_cum_qty`（仅在终态兜底补齐差额并锁死 `terminal_cum_qty`）。
                if !*is_terminal
                    && matches!(*exchange, ExchangeId::Hotcoin | ExchangeId::Astralx)
                {
                    if let Some(fa) = meta_fee_asset {
                        let mut state = self
                            .order_settlements
                            .entry(key)
                            .or_insert_with(|| OrderSettlementState::new(now_ms));
                        state.last_fee_asset = Some(fa);
                        state.updated_at_ms = now_ms;
                    }
                    return;
                }
                let clean_cum_qty = (*filled_qty).max(Decimal::ZERO);
                // Hyperliquid `orderUpdates` 的 `CANCELED` 帧在部分成交后撤单时仍将 `sz` 置 `0`，无法凭 `filled_qty == 0` 断言零成交；
                // 其他交易所终态零成交或任意携带有效 `avg_fill_price > 0` 的终态 `OrderUpdate` 均立即锁死 `terminal_cum_qty`。
                let hl_ambiguous_cancel_zero = *exchange == ExchangeId::Hyperliquid
                    && clean_cum_qty <= Decimal::ZERO
                    && venue_status.to_ascii_uppercase().contains("CANCEL");
                let can_lock_terminal_cap = *is_terminal
                    && !hl_ambiguous_cancel_zero
                    && (clean_cum_qty <= Decimal::ZERO || *avg_fill_price > Decimal::ZERO);
                if can_lock_terminal_cap && clean_cum_qty <= Decimal::ZERO {
                    let mut state = self
                        .order_settlements
                        .entry(key)
                        .or_insert_with(|| OrderSettlementState::new(now_ms));
                    let locked = state.settled_qty.max(Decimal::ZERO);
                    state.terminal_cum_qty =
                        Some(state.terminal_cum_qty.map_or(locked, |prev| prev.max(locked)));
                    state.updated_at_ms = now_ms;
                    return;
                }
                // 严禁无真实成交均价的订单状态帧（如 Hyperliquid `orderUpdates` 仅带滑点保护 `limitPx` 被清零为 0）抢先推进累计成交游标！
                if clean_cum_qty <= Decimal::ZERO || *avg_fill_price <= Decimal::ZERO {
                    return;
                }
                let Some(side) = self
                    .order_sides
                    .get(&key)
                    .map(|e| e.value().0)
                    .or_else(|| hub_meta.as_ref().and_then(|m| m.side))
                    .or(fallback_side)
                else {
                    if can_lock_terminal_cap {
                        let mut state = self
                            .order_settlements
                            .entry(key)
                            .or_insert_with(|| OrderSettlementState::new(now_ms));
                        let locked = clean_cum_qty.max(state.settled_qty);
                        state.terminal_cum_qty =
                            Some(state.terminal_cum_qty.map_or(locked, |prev| prev.max(locked)));
                        state.updated_at_ms = now_ms;
                    }
                    return;
                };
                let acc_opt = (!account_id.trim().is_empty()).then_some(account_id.as_str());
                let venue_now_ms =
                    now_ms.saturating_add(self.account_clock_offset_ms(*exchange, acc_opt));
                let eff_leverage = self.resolve_order_effective_leverage(
                    &key,
                    acc_opt,
                    symbol,
                    *instrument,
                    None,
                );
                let quote_fx = self
                    .store
                    .try_venue_quote_to_usdt_rate_at(*exchange, symbol, *instrument, now_ms)
                    .filter(|r| *r > Decimal::ZERO);

                let sys_cfg = self.config_mgr.get_arc();
                let fee_rate = self.effective_fee_rate_for(
                    &sys_cfg,
                    acc_opt,
                    *exchange,
                    symbol,
                    *instrument,
                    false,
                );
                let meta_raw_cum_fee = hub_meta.as_ref().and_then(|m| m.raw_cum_fee);

                let (delta_qty, delta_fee_usd, delta_fee_in_base) = {
                    let mut state = self
                        .order_settlements
                        .entry(key)
                        .or_insert_with(|| OrderSettlementState::new(now_ms));
                    let eff_fee_asset =
                        meta_fee_asset.or_else(|| state.last_fee_asset.clone());
                    if eff_fee_asset.is_some() {
                        state.last_fee_asset = eff_fee_asset.clone();
                    }
                    state.last_cum_reported_qty = state.last_cum_reported_qty.max(clean_cum_qty);
                    if can_lock_terminal_cap {
                        let locked = clean_cum_qty.max(state.settled_qty);
                        state.terminal_cum_qty =
                            Some(state.terminal_cum_qty.map_or(locked, |prev| prev.max(locked)));
                    }
                    let dq = (clean_cum_qty - state.settled_qty).max(Decimal::ZERO);
                    if dq <= Decimal::ZERO {
                        (Decimal::ZERO, Decimal::ZERO, Decimal::ZERO)
                    } else {
                        // `OrderUpdate.fee_usd`（OKX `accFillFee` / Bybit `cumExecFee`）是订单累计总手续费：
                        // 必须按 `(cum_fee_usd - state.settled_fee_usd).max(0)` 计算本次边际手续费差额，彻底根除分笔成交重复全额扣费！
                        let cum_reported_usd = if *fee_usd > Decimal::ZERO {
                            Some(*fee_usd)
                        } else if let Some(raw_cum) = meta_raw_cum_fee {
                            try_normalize_commission_to_usd(
                                raw_cum,
                                eff_fee_asset.as_deref(),
                                symbol,
                                *avg_fill_price,
                                Some(&self.store),
                                now_ms,
                            )
                        } else {
                            None
                        };
                        let df_usd = match cum_reported_usd {
                            Some(cum_usd) => {
                                (cum_usd - state.settled_fee_usd).max(Decimal::ZERO).round_dp(6)
                            }
                            None => {
                                let delta_notional =
                                    self.store.quote_to_usd(symbol, dq * *avg_fill_price);
                                (delta_notional * fee_rate.max(Decimal::ZERO)).round_dp(6)
                            }
                        };
                        let cum_fee_in_base = self.compute_spot_buy_fee_in_base(
                            acc_opt,
                            *exchange,
                            symbol,
                            *instrument,
                            side,
                            clean_cum_qty,
                            fee_rate,
                            meta_raw_cum_fee,
                            eff_fee_asset.as_deref(),
                        );
                        let df_base =
                            (cum_fee_in_base - state.settled_fee_in_base).max(Decimal::ZERO);
                        let snap_ts = if *timestamp_ms > 0 {
                            *timestamp_ms
                        } else {
                            venue_now_ms
                        };
                        state.unattributed_cum_qty += dq;
                        state.unattributed_snapshot_ts_ms =
                            state.unattributed_snapshot_ts_ms.max(snap_ts);
                        state.settled_qty = clean_cum_qty;
                        state.settled_fee_usd += df_usd;
                        state.settled_fee_in_base += df_base;
                        state.updated_at_ms = now_ms;
                        (dq, df_usd, df_base)
                    }
                };

                if delta_qty > Decimal::ZERO {
                    self.portfolio.apply_account_fill_with_leverage_and_fx(
                        acc_opt,
                        *exchange,
                        symbol,
                        *instrument,
                        side,
                        delta_qty,
                        *avg_fill_price,
                        delta_fee_usd,
                        delta_fee_in_base,
                        eff_leverage,
                        quote_fx,
                    );
                }
                self.prune_settled_ledgers_if_needed(now_ms);
            }
            _ => {}
        }
    }

    /// 私有流断线重连或广播 `RecvError::Lagged` 后的权威 REST 补洞引擎：
    /// 并发拉取各账户活跃 `openOrders`、断流窗口内近期逐笔成交（`myTrades` / `userTrades` / `fills` / `execution/list` / `userFillsByTime` / `matchresults`），
    /// 并对未终态在途委托执行对账，经 `(exchange, trade_id)` 去重与单调游标精确补齐漏单与成交。
    pub async fn heal_private_stream_gap(
        &self,
        exchange_filter: Option<ExchangeId>,
        account_filter: Option<&str>,
        instrument_filter: Option<InstrumentType>,
    ) -> GapHealReport {
        // 全局异步互斥防并发重入，并在补洞完成后写入节流时间戳
        let _heal_guard = self.gap_heal_mutex.lock().await;
        let now_ms = Utc::now().timestamp_millis();
        let since_ms = now_ms.saturating_sub(GAP_HEAL_LOOKBACK_MS);
        let venues: Vec<ExchangeId> = match exchange_filter {
            Some(ex) => vec![ex],
            None => ExchangeId::ALL.to_vec(),
        };
        let mut report = GapHealReport::default();
        self.gap_heal_runs.fetch_add(1, Ordering::Relaxed);

        for ex in venues {
            let accounts = self.vault.all_configured_accounts_for(ex);
            for acc in accounts {
                if let Some(target_acc) = account_filter.map(str::trim).filter(|s| !s.is_empty()) {
                    if !acc.account_id.eq_ignore_ascii_case(target_acc) {
                        continue;
                    }
                }
                let throttle_key = (ex, acc.account_id.to_ascii_lowercase());
                let cur_ms = Utc::now().timestamp_millis();
                if let Some(prev_ms) = self.last_gap_heal_ms.get(&throttle_key).map(|v| *v.value())
                {
                    if cur_ms.saturating_sub(prev_ms) < GAP_HEAL_MIN_INTERVAL_MS {
                        continue;
                    }
                }

                self.heal_single_account_gap(&acc, instrument_filter, since_ms, cur_ms, &mut report)
                    .await;
                self.last_gap_heal_ms
                    .insert(throttle_key, Utc::now().timestamp_millis());
            }
        }
        self.ws_fill_notifier().notify_waiters();
        report
    }

    fn collect_gap_heal_symbols(&self, exchange: ExchangeId, account_id: &str) -> Vec<String> {
        const GAP_HEAL_CONFIG_FILL_CAP: usize = 16;
        let mut active_set = std::collections::BTreeSet::new();
        let mut recent_terminal_set = std::collections::BTreeSet::new();
        for entry in self.tracked_orders.iter() {
            let tr = entry.value();
            if tr.req.exchange == exchange
                && tr
                    .account_id
                    .as_deref()
                    .is_none_or(|a| a.eq_ignore_ascii_case(account_id) || account_id.is_empty())
            {
                let sym = tr.req.symbol.trim().to_ascii_uppercase();
                if !sym.is_empty() {
                    if !tr.is_terminal {
                        active_set.insert(sym);
                    } else {
                        recent_terminal_set.insert(sym);
                    }
                }
            }
        }
        if active_set.len() < GAP_HEAL_CONFIG_FILL_CAP {
            for sym in recent_terminal_set {
                if active_set.len() >= GAP_HEAL_CONFIG_FILL_CAP {
                    break;
                }
                active_set.insert(sym);
            }
        }
        if active_set.len() < GAP_HEAL_CONFIG_FILL_CAP {
            let cfg_syms: std::collections::BTreeSet<String> = self
                .config_mgr
                .get_arc()
                .symbols
                .iter()
                .map(|s| s.trim().to_ascii_uppercase())
                .filter(|s| !s.is_empty())
                .collect();
            for sym in cfg_syms {
                if active_set.len() >= GAP_HEAL_CONFIG_FILL_CAP {
                    break;
                }
                active_set.insert(sym);
            }
        }
        active_set.into_iter().collect()
    }

    async fn heal_single_account_gap(
        &self,
        acc: &SubAccountCredential,
        instrument_filter: Option<InstrumentType>,
        since_ms: i64,
        now_ms: i64,
        report: &mut GapHealReport,
    ) {
        let symbols = self.collect_gap_heal_symbols(acc.exchange, &acc.account_id);
        let mut recovered_events: Vec<(PrivateUserStreamEvent, Option<Side>)> = Vec::new();

        match acc.exchange {
            ExchangeId::Binance => {
                self.fetch_binance_gap_events(
                    acc,
                    instrument_filter,
                    &symbols,
                    since_ms,
                    &mut recovered_events,
                    report,
                )
                .await;
            }
            ExchangeId::Okx => {
                self.fetch_okx_gap_events(
                    acc,
                    instrument_filter,
                    since_ms,
                    &mut recovered_events,
                    report,
                )
                .await;
            }
            ExchangeId::Bybit => {
                self.fetch_bybit_gap_events(
                    acc,
                    instrument_filter,
                    since_ms,
                    &mut recovered_events,
                    report,
                )
                .await;
            }
            ExchangeId::Hyperliquid => {
                self.fetch_hyperliquid_gap_events(
                    acc,
                    instrument_filter,
                    since_ms,
                    now_ms,
                    &mut recovered_events,
                    report,
                )
                .await;
            }
            ExchangeId::Astralx => {
                self.fetch_astralx_gap_events(
                    acc,
                    instrument_filter,
                    &symbols,
                    &mut recovered_events,
                    report,
                )
                .await;
            }
            ExchangeId::Hotcoin => {
                self.fetch_hotcoin_gap_events(
                    acc,
                    instrument_filter,
                    &symbols,
                    &mut recovered_events,
                    report,
                )
                .await;
            }
        }

        // 1. 先预绑定全部 `(exchange, oid) -> cid` 别名与方向，防止无 `cid` 的 `myTrades` 逐笔先落入孤儿桶；
        for (ev, side_hint) in &recovered_events {
            match ev {
                PrivateUserStreamEvent::OrderUpdate {
                    exchange,
                    client_order_id,
                    exchange_order_id,
                    ..
                }
                | PrivateUserStreamEvent::TradeFill {
                    exchange,
                    client_order_id,
                    exchange_order_id,
                    ..
                } if !client_order_id.trim().is_empty() && !exchange_order_id.trim().is_empty() => {
                    let key = self.resolve_canonical_fill_key(
                        *exchange,
                        client_order_id,
                        exchange_order_id,
                        now_ms,
                    );
                    if let Some(sd) = *side_hint {
                        self.order_sides.entry(key).or_insert((sd, now_ms));
                    }
                }
                _ => {}
            }
        }

        // 2. 先喂按时间戳升序排列的 `TradeFill` 逐笔成交，再喂按时间戳升序排列的 `OrderUpdate` 累计快照；
        //    严禁将数千条历史补洞事件重新倒灌回 `4096` `user_stream_hub` 广播环，彻底切断 `Lagged` 自激死循环！
        recovered_events.sort_by_key(|(ev, _)| match ev {
            PrivateUserStreamEvent::TradeFill { timestamp_ms, .. } => (0u8, *timestamp_ms),
            PrivateUserStreamEvent::OrderUpdate { timestamp_ms, .. } => (1u8, *timestamp_ms),
            _ => (2u8, 0i64),
        });
        for (ev, side_hint) in recovered_events {
            match &ev {
                PrivateUserStreamEvent::OrderUpdate { .. } => report.open_orders_synced += 1,
                PrivateUserStreamEvent::TradeFill { .. } => report.trades_replayed += 1,
                _ => {}
            }
            self.ingest_private_ws_event(&ev, side_hint);
        }

        // 对断流期间可能已成交或撤单从而脱离 `openOrders` 的在途委托执行定向对账
        let pending_tracked: Vec<TrackedInFlightOrder> = self
            .tracked_orders
            .iter()
            .filter_map(|e| {
                let tr = e.value();
                if tr.is_terminal || tr.req.exchange != acc.exchange {
                    return None;
                }
                let acc_matches = match tr.account_id.as_deref() {
                    Some(a) if !a.is_empty() => a.eq_ignore_ascii_case(&acc.account_id),
                    _ => true,
                };
                acc_matches.then(|| tr.clone())
            })
            .collect();

        for tr in pending_tracked {
            let scoped = if acc.account_id.trim().is_empty() {
                HashMap::new()
            } else {
                HashMap::from([(acc.exchange, acc.account_id.clone())])
            };
            let fut = async {
                if let Some(oid) = tr
                    .exchange_order_id
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                {
                    self.query_maker_order(&tr.req, oid).await
                } else {
                    self.reconcile_ambiguous_order(&tr.req, tr.sent_at_ms).await
                }
            };
            let prog_opt = if scoped.is_empty() {
                fut.await
            } else {
                self.vault.with_scoped_accounts(scoped, fut).await
            };
            if let Some(prog) = prog_opt {
                report.tracked_orders_reconciled += 1;
                if prog.is_terminal {
                    let key = self.resolve_canonical_fill_key(
                        tr.req.exchange,
                        &tr.req.client_order_id,
                        &prog.exchange_order_id,
                        now_ms,
                    );
                    if let Some(mut slot) = self.tracked_orders.get_mut(&key) {
                        slot.is_terminal = true;
                    }
                }
            }
        }
    }

    async fn fetch_binance_gap_events(
        &self,
        acc: &SubAccountCredential,
        instrument_filter: Option<InstrumentType>,
        symbols: &[String],
        since_ms: i64,
        out: &mut Vec<(PrivateUserStreamEvent, Option<Side>)>,
        report: &mut GapHealReport,
    ) {
        if acc.api_key.is_empty() || acc.api_secret.is_empty() {
            return;
        }
        let cfg = self.config_mgr.get_arc();
        let spot_cfg = cfg.exchanges.binance.spot_rest_url.trim_end_matches('/');
        let perp_cfg = cfg.exchanges.binance.perp_rest_url.trim_end_matches('/');
        let is_local = spot_cfg.contains("127.0.0.1") || spot_cfg.contains("localhost");
        let spot_base = if acc.is_testnet && !is_local {
            "https://testnet.binance.vision"
        } else {
            spot_cfg
        };
        let perp_base = if acc.is_testnet && !is_local {
            "https://testnet.binancefuture.com"
        } else {
            perp_cfg
        };

        for (inst, base, open_path, trades_path) in [
            (
                InstrumentType::Spot,
                spot_base,
                "/api/v3/openOrders",
                "/api/v3/myTrades",
            ),
            (
                InstrumentType::Perp,
                perp_base,
                "/fapi/v1/openOrders",
                "/fapi/v1/userTrades",
            ),
        ] {
            if instrument_filter.is_some_and(|f| f != inst) {
                continue;
            }
            let ts = Utc::now().timestamp_millis() + acc.clock_offset_ms;
            let qs = format!("recvWindow=5000&timestamp={}", ts);
            let sig = sign_binance_query(&acc.api_secret, &qs);
            let open_url = format!("{}{}?{}&signature={}", base, open_path, qs, sig);
            match self
                .client
                .get(&open_url)
                .header("X-MBX-APIKEY", &acc.api_key)
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    if let Ok(Value::Array(arr)) = resp.json::<Value>().await {
                        for item in arr {
                            let raw_sym = item["symbol"].as_str().unwrap_or_default();
                            if raw_sym.is_empty() {
                                continue;
                            }
                            let norm_sym = normalize_compact_quote_symbol(raw_sym, "USDT");
                            let oid = item["orderId"]
                                .as_i64()
                                .map(|n| n.to_string())
                                .or_else(|| item["orderId"].as_str().map(String::from))
                                .unwrap_or_default();
                            let cid = item["clientOrderId"].as_str().unwrap_or_default().to_string();
                            let filled = parse_json_decimal(item.get("executedQty"));
                            let cum_quote = parse_json_decimal(
                                item.get("cumQuote").or_else(|| item.get("cummulativeQuoteQty")),
                            );
                            let avg_px = {
                                let ap = parse_json_decimal(item.get("avgPrice"));
                                if ap > Decimal::ZERO {
                                    ap
                                } else if filled > Decimal::ZERO && cum_quote > Decimal::ZERO {
                                    cum_quote / filled
                                } else {
                                    Decimal::ZERO
                                }
                            };
                            let side = match item["side"].as_str().unwrap_or_default() {
                                "BUY" => Some(Side::Buy),
                                "SELL" => Some(Side::Sell),
                                _ => None,
                            };
                            let st = item["status"].as_str().unwrap_or("NEW").to_string();
                            let order_ts = item
                                .get("updateTime")
                                .or_else(|| item.get("time"))
                                .and_then(|v| {
                                    v.as_i64()
                                        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
                                })
                                .filter(|&t| t > 0)
                                .unwrap_or(ts);
                            out.push((
                                PrivateUserStreamEvent::OrderUpdate {
                                    account_id: acc.account_id.clone(),
                                    exchange: ExchangeId::Binance,
                                    symbol: norm_sym,
                                    instrument: inst,
                                    client_order_id: cid,
                                    exchange_order_id: oid,
                                    venue_status: st,
                                    filled_qty: filled,
                                    avg_fill_price: avg_px,
                                    fee_usd: Decimal::ZERO,
                                    is_terminal: false,
                                    timestamp_ms: order_ts,
                                },
                                side,
                            ));
                        }
                    }
                }
                Ok(resp) => report.errors.push(format!(
                    "Binance gap-heal {} HTTP {}",
                    open_path,
                    resp.status()
                )),
                Err(e) => report
                    .errors
                    .push(format!("Binance gap-heal {} error: {}", open_path, e)),
            }

            for sym in symbols {
                let ex_sym = to_exchange_symbol(ExchangeId::Binance, sym, inst);
                let ts_t = Utc::now().timestamp_millis() + acc.clock_offset_ms;
                let qt = format!(
                    "symbol={}&startTime={}&limit=200&recvWindow=5000&timestamp={}",
                    ex_sym,
                    since_ms.max(0),
                    ts_t
                );
                let sig_t = sign_binance_query(&acc.api_secret, &qt);
                let trades_url = format!("{}{}?{}&signature={}", base, trades_path, qt, sig_t);
                let Ok(resp) = self
                    .client
                    .get(&trades_url)
                    .header("X-MBX-APIKEY", &acc.api_key)
                    .send()
                    .await
                else {
                    continue;
                };
                if !resp.status().is_success() {
                    continue;
                }
                let Ok(Value::Array(arr)) = resp.json::<Value>().await else {
                    continue;
                };
                for tr in arr {
                    let tid = tr["id"]
                        .as_i64()
                        .map(|n| n.to_string())
                        .or_else(|| tr["id"].as_str().map(String::from))
                        .unwrap_or_default();
                    let oid = tr["orderId"]
                        .as_i64()
                        .map(|n| n.to_string())
                        .or_else(|| tr["orderId"].as_str().map(String::from))
                        .unwrap_or_default();
                    let qty = parse_json_decimal(tr.get("qty"));
                    let px = parse_json_decimal(tr.get("price"));
                    if tid.is_empty() || qty <= Decimal::ZERO || px <= Decimal::ZERO {
                        continue;
                    }
                    let is_buy = tr
                        .get("isBuyer")
                        .or_else(|| tr.get("buyer"))
                        .and_then(Value::as_bool)
                        .or_else(|| {
                            tr.get("side")
                                .and_then(Value::as_str)
                                .map(|s| s.eq_ignore_ascii_case("BUY"))
                        });
                    let side = is_buy.map(|b| if b { Side::Buy } else { Side::Sell });
                    let raw_fee = parse_json_decimal(tr.get("commission")).abs();
                    let explicit_asset = tr.get("commissionAsset").and_then(Value::as_str);
                    let fee_asset = match side {
                        Some(s) => resolve_fee_asset_or_default(
                            explicit_asset,
                            ExchangeId::Binance,
                            inst,
                            s,
                            sym,
                        ),
                        None => explicit_asset
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_ascii_uppercase),
                    };
                    let t_ms = tr["time"].as_i64().unwrap_or(ts_t);
                    let fee_usd = try_normalize_commission_to_usd(
                        raw_fee,
                        fee_asset.as_deref(),
                        sym,
                        px,
                        Some(&self.store),
                        t_ms,
                    )
                    .unwrap_or(Decimal::ZERO);
                    out.push((
                        PrivateUserStreamEvent::TradeFill {
                            account_id: acc.account_id.clone(),
                            exchange: ExchangeId::Binance,
                            symbol: sym.clone(),
                            instrument: inst,
                            trade_id: tid,
                            client_order_id: String::new(),
                            exchange_order_id: oid,
                            side,
                            fill_qty: qty,
                            cum_filled_qty: None,
                            fill_price: px,
                            fee_usd,
                            raw_fee,
                            fee_asset,
                            is_terminal: false,
                            timestamp_ms: t_ms,
                        },
                        side,
                    ));
                }
            }
        }
    }

    async fn fetch_okx_gap_events(
        &self,
        acc: &SubAccountCredential,
        instrument_filter: Option<InstrumentType>,
        since_ms: i64,
        out: &mut Vec<(PrivateUserStreamEvent, Option<Side>)>,
        report: &mut GapHealReport,
    ) {
        if acc.api_key.is_empty() || acc.api_secret.is_empty() || acc.passphrase.is_empty() {
            return;
        }
        let cfg = self.config_mgr.get_arc();
        let base = cfg.exchanges.okx.spot_rest_url.trim_end_matches('/');
        let cat = self.catalog_snapshot();

        for (inst, inst_type) in [
            (InstrumentType::Spot, "SPOT"),
            (InstrumentType::Perp, "SWAP"),
        ] {
            if instrument_filter.is_some_and(|f| f != inst) {
                continue;
            }
            let open_path = format!("/api/v5/trade/orders-pending?instType={}&limit=100", inst_type);
            if let Ok(val) = self.send_okx_gap_get(base, &open_path, acc).await {
                if let Some(items) = val["data"].as_array() {
                    for item in items {
                        let inst_id = item["instId"].as_str().unwrap_or_default();
                        if inst_id.is_empty() {
                            continue;
                        }
                        let norm_sym = normalize_compact_quote_symbol(inst_id, "USDT");
                        let mult = if inst == InstrumentType::Perp {
                            resolve_contract_multiplier(
                                cat.as_ref(),
                                ExchangeId::Okx,
                                &norm_sym,
                                InstrumentType::Perp,
                            )
                        } else {
                            Decimal::ONE
                        };
                        let filled = (parse_json_decimal(item.get("accFillSz")) * mult).normalize();
                        let avg_px = parse_json_decimal(item.get("avgPx"));
                        let side = match item["side"].as_str().unwrap_or_default() {
                            "buy" | "BUY" => Some(Side::Buy),
                            "sell" | "SELL" => Some(Side::Sell),
                            _ => None,
                        };
                        out.push((
                            PrivateUserStreamEvent::OrderUpdate {
                                account_id: acc.account_id.clone(),
                                exchange: ExchangeId::Okx,
                                symbol: norm_sym,
                                instrument: inst,
                                client_order_id: item["clOrdId"]
                                    .as_str()
                                    .unwrap_or_default()
                                    .to_string(),
                                exchange_order_id: item["ordId"]
                                    .as_str()
                                    .unwrap_or_default()
                                    .to_string(),
                                venue_status: item["state"]
                                    .as_str()
                                    .unwrap_or("live")
                                    .to_string(),
                                filled_qty: filled,
                                avg_fill_price: avg_px,
                                fee_usd: Decimal::ZERO,
                                is_terminal: false,
                                timestamp_ms: item["uTime"]
                                    .as_str()
                                    .and_then(|s| s.parse::<i64>().ok())
                                    .unwrap_or_else(|| Utc::now().timestamp_millis()),
                            },
                            side,
                        ));
                    }
                }
            } else {
                report
                    .errors
                    .push(format!("OKX gap-heal {} failed", open_path));
            }

            let fills_path = format!(
                "/api/v5/trade/fills?instType={}&begin={}&limit=100",
                inst_type,
                since_ms.max(0)
            );
            if let Ok(val) = self.send_okx_gap_get(base, &fills_path, acc).await {
                if let Some(items) = val["data"].as_array() {
                    for tr in items {
                        let inst_id = tr["instId"].as_str().unwrap_or_default();
                        let tid = tr["tradeId"].as_str().unwrap_or_default().to_string();
                        if inst_id.is_empty() || tid.is_empty() {
                            continue;
                        }
                        let norm_sym = normalize_compact_quote_symbol(inst_id, "USDT");
                        let mult = if inst == InstrumentType::Perp {
                            resolve_contract_multiplier(
                                cat.as_ref(),
                                ExchangeId::Okx,
                                &norm_sym,
                                InstrumentType::Perp,
                            )
                        } else {
                            Decimal::ONE
                        };
                        let qty = (parse_json_decimal(tr.get("fillSz")) * mult).normalize();
                        let px = parse_json_decimal(tr.get("fillPx"));
                        if qty <= Decimal::ZERO || px <= Decimal::ZERO {
                            continue;
                        }
                        let side = match tr["side"].as_str().unwrap_or_default() {
                            "buy" | "BUY" => Some(Side::Buy),
                            "sell" | "SELL" => Some(Side::Sell),
                            _ => None,
                        };
                        let raw_fee = parse_json_decimal(tr.get("fee")).abs();
                        let explicit_ccy = tr.get("feeCcy").and_then(Value::as_str);
                        let fee_asset = match side {
                            Some(s) => resolve_fee_asset_or_default(
                                explicit_ccy,
                                ExchangeId::Okx,
                                inst,
                                s,
                                &norm_sym,
                            ),
                            None => explicit_ccy
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_ascii_uppercase),
                        };
                        let ts_ms = tr["ts"]
                            .as_str()
                            .and_then(|s| s.parse::<i64>().ok())
                            .unwrap_or_else(|| Utc::now().timestamp_millis());
                        let fee_usd = try_normalize_commission_to_usd(
                            raw_fee,
                            fee_asset.as_deref(),
                            &norm_sym,
                            px,
                            Some(&self.store),
                            ts_ms,
                        )
                        .unwrap_or(Decimal::ZERO);
                        out.push((
                            PrivateUserStreamEvent::TradeFill {
                                account_id: acc.account_id.clone(),
                                exchange: ExchangeId::Okx,
                                symbol: norm_sym,
                                instrument: inst,
                                trade_id: tid,
                                client_order_id: tr["clOrdId"]
                                    .as_str()
                                    .unwrap_or_default()
                                    .to_string(),
                                exchange_order_id: tr["ordId"]
                                    .as_str()
                                    .unwrap_or_default()
                                    .to_string(),
                                side,
                                fill_qty: qty,
                                cum_filled_qty: None,
                                fill_price: px,
                                fee_usd,
                                raw_fee,
                                fee_asset,
                                is_terminal: false,
                                timestamp_ms: ts_ms,
                            },
                            side,
                        ));
                    }
                }
            }
        }
    }

    async fn send_okx_gap_get(
        &self,
        base: &str,
        path_and_query: &str,
        acc: &SubAccountCredential,
    ) -> anyhow::Result<Value> {
        let iso = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
            .to_rfc3339_opts(SecondsFormat::Millis, true);
        let sig = sign_okx_request(&acc.api_secret, &iso, "GET", path_and_query, "");
        let mut req = self
            .client
            .get(format!("{}{}", base, path_and_query))
            .header("OK-ACCESS-KEY", &acc.api_key)
            .header("OK-ACCESS-SIGN", sig)
            .header("OK-ACCESS-TIMESTAMP", &iso)
            .header("OK-ACCESS-PASSPHRASE", &acc.passphrase);
        if acc.is_testnet {
            req = req.header("x-simulated-trading", "1");
        }
        Ok(req.send().await?.error_for_status()?.json().await?)
    }

    async fn fetch_bybit_gap_events(
        &self,
        acc: &SubAccountCredential,
        instrument_filter: Option<InstrumentType>,
        since_ms: i64,
        out: &mut Vec<(PrivateUserStreamEvent, Option<Side>)>,
        report: &mut GapHealReport,
    ) {
        if acc.api_key.is_empty() || acc.api_secret.is_empty() {
            return;
        }
        let cfg = self.config_mgr.get_arc();
        let raw_base = cfg.exchanges.bybit.spot_rest_url.trim_end_matches('/');
        let is_local = raw_base.contains("127.0.0.1") || raw_base.contains("localhost");
        let base = if acc.is_testnet && !is_local {
            "https://api-testnet.bybit.com"
        } else {
            raw_base
        };

        for (inst, cat_str, open_query) in [
            (InstrumentType::Spot, "spot", "category=spot&limit=50"),
            (
                InstrumentType::Perp,
                "linear",
                "category=linear&settleCoin=USDT&limit=50",
            ),
        ] {
            if instrument_filter.is_some_and(|f| f != inst) {
                continue;
            }
            if let Ok(val) = self
                .send_bybit_gap_get(base, "/v5/order/realtime", open_query, acc)
                .await
            {
                if let Some(items) = val["result"]["list"].as_array() {
                    for item in items {
                        let raw_sym = item["symbol"].as_str().unwrap_or_default();
                        if raw_sym.is_empty() {
                            continue;
                        }
                        let norm_sym = normalize_compact_quote_symbol(raw_sym, "USDT");
                        let side = match item["side"].as_str().unwrap_or_default() {
                            "Buy" | "BUY" => Some(Side::Buy),
                            "Sell" | "SELL" => Some(Side::Sell),
                            _ => None,
                        };
                        out.push((
                            PrivateUserStreamEvent::OrderUpdate {
                                account_id: acc.account_id.clone(),
                                exchange: ExchangeId::Bybit,
                                symbol: norm_sym,
                                instrument: inst,
                                client_order_id: item["orderLinkId"]
                                    .as_str()
                                    .unwrap_or_default()
                                    .to_string(),
                                exchange_order_id: item["orderId"]
                                    .as_str()
                                    .unwrap_or_default()
                                    .to_string(),
                                venue_status: item["orderStatus"]
                                    .as_str()
                                    .unwrap_or("New")
                                    .to_string(),
                                filled_qty: parse_json_decimal(item.get("cumExecQty")),
                                avg_fill_price: parse_json_decimal(item.get("avgPrice")),
                                fee_usd: Decimal::ZERO,
                                is_terminal: false,
                                timestamp_ms: item["updatedTime"]
                                    .as_str()
                                    .and_then(|s| s.parse::<i64>().ok())
                                    .unwrap_or_else(|| Utc::now().timestamp_millis()),
                            },
                            side,
                        ));
                    }
                }
            } else {
                report
                    .errors
                    .push(format!("Bybit gap-heal realtime {} failed", cat_str));
            }

            let exec_query = format!(
                "category={}&startTime={}&limit=100",
                cat_str,
                since_ms.max(0)
            );
            if let Ok(val) = self
                .send_bybit_gap_get(base, "/v5/execution/list", &exec_query, acc)
                .await
            {
                if let Some(items) = val["result"]["list"].as_array() {
                    for tr in items {
                        let raw_sym = tr["symbol"].as_str().unwrap_or_default();
                        let tid = tr["execId"].as_str().unwrap_or_default().to_string();
                        if raw_sym.is_empty() || tid.is_empty() {
                            continue;
                        }
                        let norm_sym = normalize_compact_quote_symbol(raw_sym, "USDT");
                        let qty = parse_json_decimal(tr.get("execQty"));
                        let px = parse_json_decimal(tr.get("execPrice"));
                        if qty <= Decimal::ZERO || px <= Decimal::ZERO {
                            continue;
                        }
                        let side = match tr["side"].as_str().unwrap_or_default() {
                            "Buy" | "BUY" => Some(Side::Buy),
                            "Sell" | "SELL" => Some(Side::Sell),
                            _ => None,
                        };
                        let raw_fee = parse_json_decimal(tr.get("execFee")).abs();
                        let explicit_ccy = tr.get("feeCurrency").and_then(Value::as_str);
                        let fee_asset = match side {
                            Some(s) => resolve_fee_asset_or_default(
                                explicit_ccy,
                                ExchangeId::Bybit,
                                inst,
                                s,
                                &norm_sym,
                            ),
                            None => explicit_ccy
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_ascii_uppercase),
                        };
                        let ts_ms = tr["execTime"]
                            .as_str()
                            .and_then(|s| s.parse::<i64>().ok())
                            .unwrap_or_else(|| Utc::now().timestamp_millis());
                        let fee_usd = try_normalize_commission_to_usd(
                            raw_fee,
                            fee_asset.as_deref(),
                            &norm_sym,
                            px,
                            Some(&self.store),
                            ts_ms,
                        )
                        .unwrap_or(Decimal::ZERO);
                        let order_qty = parse_json_decimal(tr.get("orderQty"));
                        let has_leaves = tr.get("leavesQty").is_some();
                        let leaves_qty = parse_json_decimal(tr.get("leavesQty"));
                        let cum_filled_qty =
                            (has_leaves && order_qty > Decimal::ZERO && order_qty >= leaves_qty)
                                .then(|| (order_qty - leaves_qty).normalize())
                                .filter(|&c| c >= qty);
                        let is_full = has_leaves && order_qty > Decimal::ZERO && leaves_qty.is_zero();
                        out.push((
                            PrivateUserStreamEvent::TradeFill {
                                account_id: acc.account_id.clone(),
                                exchange: ExchangeId::Bybit,
                                symbol: norm_sym,
                                instrument: inst,
                                trade_id: tid,
                                client_order_id: tr["orderLinkId"]
                                    .as_str()
                                    .unwrap_or_default()
                                    .to_string(),
                                exchange_order_id: tr["orderId"]
                                    .as_str()
                                    .unwrap_or_default()
                                    .to_string(),
                                side,
                                fill_qty: qty,
                                cum_filled_qty,
                                fill_price: px,
                                fee_usd,
                                raw_fee,
                                fee_asset,
                                is_terminal: is_full,
                                timestamp_ms: ts_ms,
                            },
                            side,
                        ));
                    }
                }
            }
        }
    }

    async fn send_bybit_gap_get(
        &self,
        base: &str,
        path: &str,
        query: &str,
        acc: &SubAccountCredential,
    ) -> anyhow::Result<Value> {
        let ts = Utc::now().timestamp_millis() + acc.clock_offset_ms;
        let sig = sign_bybit_v5_request(&acc.api_secret, ts, &acc.api_key, 5_000, query);
        Ok(self
            .client
            .get(format!("{}{}?{}", base, path, query))
            .header("X-BAPI-API-KEY", &acc.api_key)
            .header("X-BAPI-SIGN", sig)
            .header("X-BAPI-TIMESTAMP", ts.to_string())
            .header("X-BAPI-RECV-WINDOW", "5000")
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    /// 解析 Hyperliquid 断流补洞返回的 `coin` 字段：凡以 `@` 开头的 `@<spot_index>` 一律归类为 `InstrumentType::Spot` 并通过 `spotMeta` 索引缓存还原为标准 `BASE/QUOTE`。
    async fn resolve_hyperliquid_gap_coin(
        &self,
        base: &str,
        is_mainnet: bool,
        coin: &str,
    ) -> (String, InstrumentType) {
        let trimmed = coin.trim();
        if let Some((b, q)) = split_symbol(trimmed) {
            (
                format!(
                    "{}/{}",
                    canonical_hl_spot_token(b),
                    canonical_hl_spot_token(q)
                ),
                InstrumentType::Spot,
            )
        } else if let Some(idx_str) = trimmed.strip_prefix('@') {
            let resolved = match idx_str.trim().parse::<u32>() {
                Ok(spot_idx) => {
                    crate::execution::venues::hyperliquid::resolve_hyperliquid_spot_symbol_by_index(
                        &self.client,
                        base,
                        is_mainnet,
                        spot_idx,
                    )
                    .await
                    .ok()
                    .flatten()
                }
                Err(_) => None,
            };
            (
                resolved.unwrap_or_else(|| format!("{}/USDC", trimmed.to_ascii_uppercase())),
                InstrumentType::Spot,
            )
        } else {
            (
                format!("{}/USDT", trimmed.to_ascii_uppercase()),
                InstrumentType::Perp,
            )
        }
    }

    async fn fetch_hyperliquid_gap_events(
        &self,
        acc: &SubAccountCredential,
        instrument_filter: Option<InstrumentType>,
        since_ms: i64,
        now_ms: i64,
        out: &mut Vec<(PrivateUserStreamEvent, Option<Side>)>,
        report: &mut GapHealReport,
    ) {
        let user_addr = if !acc.api_key.trim().is_empty() {
            let Ok(a) = crate::execution::venues::hyperliquid_signer::normalize_eth_address(
                acc.api_key.trim(),
            ) else {
                return;
            };
            a
        } else {
            let Ok(s) =
                crate::execution::venues::hyperliquid_signer::HyperliquidEip712Signer::from_private_key_hex(
                    acc.api_secret.trim(),
                )
            else {
                return;
            };
            s.address_hex().to_string()
        };
        let cfg = self.config_mgr.get_arc();
        let raw_base = cfg.exchanges.hyperliquid.perp_rest_url.trim_end_matches('/');
        let is_local = raw_base.contains("127.0.0.1") || raw_base.contains("localhost");
        let base = if acc.is_testnet && !is_local {
            "https://api.hyperliquid-testnet.xyz"
        } else {
            raw_base
        };
        let is_mainnet = !acc.is_testnet;
        let info_url = format!("{}/info", base);

        if let Ok(resp) = self
            .client
            .post(&info_url)
            .json(&json!({ "type": "openOrders", "user": user_addr }))
            .send()
            .await
        {
            if let Ok(Value::Array(items)) = resp.json::<Value>().await {
                for item in items {
                    let coin = item["coin"].as_str().unwrap_or_default();
                    if coin.is_empty() {
                        continue;
                    }
                    let (norm_sym, inst) =
                        self.resolve_hyperliquid_gap_coin(base, is_mainnet, coin).await;
                    if instrument_filter.is_some_and(|f| f != inst) {
                        continue;
                    }
                    let orig_sz = parse_json_decimal(item.get("origSz"));
                    let rem_sz = parse_json_decimal(item.get("sz"));
                    let filled = (orig_sz - rem_sz).max(Decimal::ZERO);
                    let side = match item["side"].as_str().unwrap_or_default() {
                        "B" | "buy" | "BUY" => Some(Side::Buy),
                        "A" | "sell" | "SELL" => Some(Side::Sell),
                        _ => None,
                    };
                    out.push((
                        PrivateUserStreamEvent::OrderUpdate {
                            account_id: acc.account_id.clone(),
                            exchange: ExchangeId::Hyperliquid,
                            symbol: norm_sym,
                            instrument: inst,
                            client_order_id: item["cloid"]
                                .as_str()
                                .unwrap_or_default()
                                .to_string(),
                            exchange_order_id: item["oid"]
                                .as_u64()
                                .map(|n| n.to_string())
                                .unwrap_or_default(),
                            venue_status: "OPEN".to_string(),
                            filled_qty: filled,
                            // 严禁把 Hyperliquid `openOrders` 的挂单限价 `limitPx` 当作成交均价
                            avg_fill_price: Decimal::ZERO,
                            fee_usd: Decimal::ZERO,
                            is_terminal: false,
                            timestamp_ms: item["timestamp"].as_i64().unwrap_or(now_ms),
                        },
                        side,
                    ));
                }
            }
        } else {
            report
                .errors
                .push("Hyperliquid gap-heal openOrders failed".to_string());
        }

        if let Ok(resp) = self
            .client
            .post(&info_url)
            .json(&json!({
                "type": "userFillsByTime",
                "user": user_addr,
                "startTime": since_ms.max(0),
                "aggregateByTime": false
            }))
            .send()
            .await
        {
            if let Ok(Value::Array(items)) = resp.json::<Value>().await {
                for tr in items {
                    let coin = tr["coin"].as_str().unwrap_or_default();
                    let qty = parse_json_decimal(tr.get("sz"));
                    let px = parse_json_decimal(tr.get("px"));
                    if coin.is_empty() || qty <= Decimal::ZERO || px <= Decimal::ZERO {
                        continue;
                    }
                    let (norm_sym, inst) =
                        self.resolve_hyperliquid_gap_coin(base, is_mainnet, coin).await;
                    if instrument_filter.is_some_and(|f| f != inst) {
                        continue;
                    }
                    let tid = tr["tid"]
                        .as_u64()
                        .map(|n| n.to_string())
                        .or_else(|| tr["tid"].as_str().map(String::from))
                        .or_else(|| tr["hash"].as_str().map(String::from))
                        .unwrap_or_default();
                    if tid.is_empty() {
                        continue;
                    }
                    let side = match tr["side"].as_str().unwrap_or_default() {
                        "B" | "buy" | "BUY" => Some(Side::Buy),
                        "A" | "sell" | "SELL" => Some(Side::Sell),
                        _ => None,
                    };
                    let raw_fee = parse_json_decimal(tr.get("fee")).abs();
                    let explicit_token = tr
                        .get("feeToken")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(canonical_hl_spot_token);
                    let fee_asset = match side {
                        Some(s) => resolve_fee_asset_or_default(
                            explicit_token.as_deref(),
                            ExchangeId::Hyperliquid,
                            inst,
                            s,
                            &norm_sym,
                        ),
                        None => explicit_token,
                    };
                    let ts_ms = tr["time"].as_i64().unwrap_or(now_ms);
                    let fee_usd = try_normalize_commission_to_usd(
                        raw_fee,
                        fee_asset.as_deref(),
                        &norm_sym,
                        px,
                        Some(&self.store),
                        ts_ms,
                    )
                    .unwrap_or(Decimal::ZERO);
                    out.push((
                        PrivateUserStreamEvent::TradeFill {
                            account_id: acc.account_id.clone(),
                            exchange: ExchangeId::Hyperliquid,
                            symbol: norm_sym,
                            instrument: inst,
                            trade_id: tid,
                            client_order_id: tr["cloid"]
                                .as_str()
                                .unwrap_or_default()
                                .to_string(),
                            exchange_order_id: tr["oid"]
                                .as_u64()
                                .map(|n| n.to_string())
                                .unwrap_or_default(),
                            side,
                            fill_qty: qty,
                            cum_filled_qty: None,
                            fill_price: px,
                            fee_usd,
                            raw_fee,
                            fee_asset,
                            is_terminal: false,
                            timestamp_ms: ts_ms,
                        },
                        side,
                    ));
                }
            }
        }
    }

    async fn fetch_astralx_gap_events(
        &self,
        acc: &SubAccountCredential,
        instrument_filter: Option<InstrumentType>,
        symbols: &[String],
        out: &mut Vec<(PrivateUserStreamEvent, Option<Side>)>,
        _report: &mut GapHealReport,
    ) {
        if acc.api_key.is_empty() {
            return;
        }
        let secret = if acc.api_secret.trim().is_empty() {
            acc.api_key.as_str()
        } else {
            acc.api_secret.as_str()
        };
        let cfg = self.config_mgr.get_arc();
        let cat = self.catalog_snapshot();
        let spot_base = cfg.exchanges.astralx.spot_rest_url.trim_end_matches('/');
        let perp_base = cfg.exchanges.astralx.perp_rest_url.trim_end_matches('/');

        for (inst, base, open_path, trades_path) in [
            (
                InstrumentType::Spot,
                spot_base,
                "/openapi/openOrders",
                "/openapi/myTrades",
            ),
            (
                InstrumentType::Perp,
                perp_base,
                "/openapi/contract/openOrders",
                "/openapi/contract/myTrades",
            ),
        ] {
            if instrument_filter.is_some_and(|f| f != inst) {
                continue;
            }
            let mut qp = BTreeMap::new();
            qp.insert("recvWindow".to_string(), "5000".to_string());
            qp.insert(
                "timestamp".to_string(),
                (Utc::now().timestamp_millis() + acc.clock_offset_ms).to_string(),
            );
            let (qs, sig) = sign_astralx_query(&qp, secret);
            if let Ok(resp) = self
                .client
                .get(format!("{}{}?{}&signature={}", base, open_path, qs, sig))
                .header("APIKEY-HEADER", &acc.api_key)
                .send()
                .await
            {
                if let Ok(val) = resp.json::<Value>().await {
                    if let Some(arr) = val.get("data").unwrap_or(&val).as_array() {
                        for item in arr {
                            let raw_sym = item["symbol"].as_str().unwrap_or_default();
                            if raw_sym.is_empty() {
                                continue;
                            }
                            let norm_sym = normalize_compact_quote_symbol(raw_sym, "USDT");
                            let side_raw = item["side"].as_str().unwrap_or_default().to_ascii_uppercase();
                            let side = if side_raw.contains("BUY") {
                                Some(Side::Buy)
                            } else if side_raw.contains("SELL") {
                                Some(Side::Sell)
                            } else {
                                None
                            };
                            let venue_now_ms =
                                Utc::now().timestamp_millis() + acc.clock_offset_ms;
                            let order_ts = item
                                .get("updateTime")
                                .or_else(|| item.get("updatedTime"))
                                .or_else(|| item.get("time"))
                                .and_then(|v| {
                                    v.as_i64()
                                        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
                                })
                                .filter(|&t| t > 0)
                                .unwrap_or(venue_now_ms);
                            let mult = resolve_contract_multiplier(
                                cat.as_ref(),
                                ExchangeId::Astralx,
                                &norm_sym,
                                inst,
                            );
                            let raw_exec_qty =
                                first_positive_json_decimal(item, &["executedQty", "executeQty"]);
                            let filled_qty = (raw_exec_qty * mult).normalize();
                            out.push((
                                PrivateUserStreamEvent::OrderUpdate {
                                    account_id: acc.account_id.clone(),
                                    exchange: ExchangeId::Astralx,
                                    symbol: norm_sym,
                                    instrument: inst,
                                    client_order_id: item["clientOrderId"]
                                        .as_str()
                                        .unwrap_or_default()
                                        .to_string(),
                                    exchange_order_id: item["orderId"]
                                        .as_str()
                                        .map(String::from)
                                        .or_else(|| item["orderId"].as_i64().map(|n| n.to_string()))
                                        .unwrap_or_default(),
                                    venue_status: item["status"]
                                        .as_str()
                                        .unwrap_or("NEW")
                                        .to_string(),
                                    filled_qty,
                                    avg_fill_price: parse_json_decimal(item.get("avgPrice")),
                                    fee_usd: Decimal::ZERO,
                                    is_terminal: false,
                                    timestamp_ms: order_ts,
                                },
                                side,
                            ));
                        }
                    }
                }
            }

            for sym in symbols {
                let mut tp = BTreeMap::new();
                tp.insert(
                    "symbol".to_string(),
                    to_exchange_symbol(ExchangeId::Astralx, sym, inst),
                );
                tp.insert("limit".to_string(), "100".to_string());
                tp.insert("recvWindow".to_string(), "5000".to_string());
                tp.insert(
                    "timestamp".to_string(),
                    (Utc::now().timestamp_millis() + acc.clock_offset_ms).to_string(),
                );
                let (tqs, tsig) = sign_astralx_query(&tp, secret);
                let Ok(resp) = self
                    .client
                    .get(format!("{}{}?{}&signature={}", base, trades_path, tqs, tsig))
                    .header("APIKEY-HEADER", &acc.api_key)
                    .send()
                    .await
                else {
                    continue;
                };
                let Ok(val) = resp.json::<Value>().await else {
                    continue;
                };
                let Some(arr) = val.get("data").unwrap_or(&val).as_array() else {
                    continue;
                };
                let mult =
                    resolve_contract_multiplier(cat.as_ref(), ExchangeId::Astralx, sym, inst);
                for tr in arr {
                    let tid = tr
                        .get("id")
                        .or_else(|| tr.get("tradeId"))
                        .and_then(|v| {
                            v.as_str()
                                .map(String::from)
                                .or_else(|| v.as_i64().map(|n| n.to_string()))
                        })
                        .unwrap_or_default();
                    let raw_qty =
                        first_positive_json_decimal(tr, &["qty", "executeQty", "executedQty"]);
                    let qty = (raw_qty * mult).normalize();
                    let px = parse_json_decimal(tr.get("price"));
                    if tid.is_empty() || qty <= Decimal::ZERO || px <= Decimal::ZERO {
                        continue;
                    }
                    let side = tr
                        .get("isBuyer")
                        .and_then(Value::as_bool)
                        .map(|b| if b { Side::Buy } else { Side::Sell })
                        .or_else(|| {
                            let s = tr["side"].as_str()?.to_ascii_uppercase();
                            if s.contains("BUY") {
                                Some(Side::Buy)
                            } else if s.contains("SELL") {
                                Some(Side::Sell)
                            } else {
                                None
                            }
                        });
                    let raw_fee = parse_json_decimal(tr.get("commission").or_else(|| tr.get("fee"))).abs();
                    let explicit_asset = tr
                        .get("commissionAsset")
                        .or_else(|| tr.get("feeCurrency"))
                        .and_then(Value::as_str);
                    let fee_asset = match side {
                        Some(s) => resolve_fee_asset_or_default(
                            explicit_asset,
                            ExchangeId::Astralx,
                            inst,
                            s,
                            sym,
                        ),
                        None => explicit_asset
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_ascii_uppercase),
                    };
                    let ts_ms = tr["time"]
                        .as_i64()
                        .unwrap_or_else(|| Utc::now().timestamp_millis());
                    let fee_usd = try_normalize_commission_to_usd(
                        raw_fee,
                        fee_asset.as_deref(),
                        sym,
                        px,
                        Some(&self.store),
                        ts_ms,
                    )
                    .unwrap_or(Decimal::ZERO);
                    out.push((
                        PrivateUserStreamEvent::TradeFill {
                            account_id: acc.account_id.clone(),
                            exchange: ExchangeId::Astralx,
                            symbol: sym.clone(),
                            instrument: inst,
                            trade_id: tid,
                            client_order_id: String::new(),
                            exchange_order_id: tr["orderId"]
                                .as_str()
                                .map(String::from)
                                .or_else(|| tr["orderId"].as_i64().map(|n| n.to_string()))
                                .unwrap_or_default(),
                            side,
                            fill_qty: qty,
                            cum_filled_qty: None,
                            fill_price: px,
                            fee_usd,
                            raw_fee,
                            fee_asset,
                            is_terminal: false,
                            timestamp_ms: ts_ms,
                        },
                        side,
                    ));
                }
            }
        }
    }

    async fn fetch_hotcoin_gap_events(
        &self,
        acc: &SubAccountCredential,
        instrument_filter: Option<InstrumentType>,
        symbols: &[String],
        out: &mut Vec<(PrivateUserStreamEvent, Option<Side>)>,
        _report: &mut GapHealReport,
    ) {
        if acc.api_key.is_empty() || acc.api_secret.is_empty() {
            return;
        }
        let cfg = self.config_mgr.get_arc();
        let spot_base = cfg.exchanges.hotcoin.spot_rest_url.trim_end_matches('/');
        let spot_host = extract_host_from_base_url(spot_base, "api.hotcoinfin.com");

        if instrument_filter.is_none_or(|f| f == InstrumentType::Spot) {
            for sym in symbols {
                let hc_sym = to_exchange_symbol(ExchangeId::Hotcoin, sym, InstrumentType::Spot);
                let iso = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
                    .to_rfc3339_opts(SecondsFormat::Secs, true);
                let mut mp = BTreeMap::new();
                mp.insert("AccessKeyId".to_string(), acc.api_key.clone());
                mp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
                mp.insert("SignatureVersion".to_string(), "2".to_string());
                mp.insert("Timestamp".to_string(), iso);
                mp.insert("symbol".to_string(), hc_sym);
                let (mq, ms) =
                    sign_hotcoin_v2("GET", &spot_host, "/v1/order/matchresults", &mp, &acc.api_secret);
                let Ok(resp) = self
                    .client
                    .get(format!(
                        "{}/v1/order/matchresults?{}&Signature={}",
                        spot_base,
                        mq,
                        hotcoin_percent_encode(&ms)
                    ))
                    .send()
                    .await
                else {
                    continue;
                };
                let Ok(val) = resp.json::<Value>().await else {
                    continue;
                };
                let arr_opt = val
                    .get("data")
                    .and_then(|d| {
                        d.as_array()
                            .or_else(|| d.get("matchResults").and_then(Value::as_array))
                            .or_else(|| d.get("list").and_then(Value::as_array))
                    });
                let Some(arr) = arr_opt else {
                    continue;
                };
                for tr in arr {
                    let tid = tr
                        .get("id")
                        .or_else(|| tr.get("tradeId"))
                        .and_then(|v| {
                            v.as_str()
                                .map(String::from)
                                .or_else(|| v.as_i64().map(|n| n.to_string()))
                        })
                        .unwrap_or_default();
                    let qty = first_positive_json_decimal(
                        tr,
                        &["filledAmount", "dealAmount", "count", "amount"],
                    );
                    let px =
                        first_positive_json_decimal(tr, &["filledPrice", "dealPrice", "price"]);
                    if tid.is_empty() || qty <= Decimal::ZERO || px <= Decimal::ZERO {
                        continue;
                    }
                    let side = tr
                        .get("type")
                        .or_else(|| tr.get("side"))
                        .and_then(Value::as_str)
                        .and_then(|s| {
                            let l = s.to_ascii_lowercase();
                            if l.contains("buy") {
                                Some(Side::Buy)
                            } else if l.contains("sell") {
                                Some(Side::Sell)
                            } else {
                                None
                            }
                        });
                    let raw_fee = parse_json_decimal(tr.get("fees").or_else(|| tr.get("fee"))).abs();
                    let explicit_asset = tr
                        .get("feeCurrency")
                        .or_else(|| tr.get("feeAsset"))
                        .and_then(Value::as_str);
                    let fee_asset = match side {
                        Some(s) => resolve_fee_asset_or_default(
                            explicit_asset,
                            ExchangeId::Hotcoin,
                            InstrumentType::Spot,
                            s,
                            sym,
                        ),
                        None => explicit_asset
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_ascii_uppercase),
                    };
                    let ts_ms = tr
                        .get("createdAt")
                        .and_then(Value::as_i64)
                        .unwrap_or_else(|| Utc::now().timestamp_millis());
                    let fee_usd = try_normalize_commission_to_usd(
                        raw_fee,
                        fee_asset.as_deref(),
                        sym,
                        px,
                        Some(&self.store),
                        ts_ms,
                    )
                    .unwrap_or(Decimal::ZERO);
                    out.push((
                        PrivateUserStreamEvent::TradeFill {
                            account_id: acc.account_id.clone(),
                            exchange: ExchangeId::Hotcoin,
                            symbol: sym.clone(),
                            instrument: InstrumentType::Spot,
                            trade_id: tid,
                            client_order_id: String::new(),
                            exchange_order_id: tr
                                .get("orderId")
                                .and_then(|v| {
                                    v.as_str()
                                        .map(String::from)
                                        .or_else(|| v.as_i64().map(|n| n.to_string()))
                                })
                                .unwrap_or_default(),
                            side,
                            fill_qty: qty,
                            cum_filled_qty: None,
                            fill_price: px,
                            fee_usd,
                            raw_fee,
                            fee_asset,
                            is_terminal: false,
                            timestamp_ms: ts_ms,
                        },
                        side,
                    ));
                }
            }
        }

        // Hotcoin 永续合约（Perp）断流补洞：拉取 `/orders` 活跃挂单与 `/history-orders` 近期终态委托
        if instrument_filter.is_none_or(|f| f == InstrumentType::Perp) {
            let perp_base = cfg.exchanges.hotcoin.perp_rest_url.trim_end_matches('/');
            let perp_host = extract_host_from_base_url(perp_base, "api-ct.hotcoin.fit");
            let cat = self.catalog_snapshot();
            for sym in symbols {
                let code = to_exchange_symbol(ExchangeId::Hotcoin, sym, InstrumentType::Perp);
                let mult = resolve_contract_multiplier(
                    cat.as_ref(),
                    ExchangeId::Hotcoin,
                    sym,
                    InstrumentType::Perp,
                );
                for (path, force_non_terminal) in [
                    (format!("/api/v1/perpetual/products/{}/orders", code), true),
                    (
                        format!("/api/v1/perpetual/products/{}/history-orders", code),
                        false,
                    ),
                ] {
                    let iso = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
                        .to_rfc3339_opts(SecondsFormat::Secs, true);
                    let mut qp = BTreeMap::new();
                    qp.insert("AccessKeyId".to_string(), acc.api_key.clone());
                    qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
                    qp.insert("SignatureVersion".to_string(), "2".to_string());
                    qp.insert("Timestamp".to_string(), iso);
                    let (qq, qs) =
                        sign_hotcoin_v2("GET", &perp_host, &path, &qp, &acc.api_secret);
                    let Ok(resp) = self
                        .client
                        .get(format!(
                            "{}{}?{}&Signature={}",
                            perp_base,
                            path,
                            qq,
                            hotcoin_percent_encode(&qs)
                        ))
                        .send()
                        .await
                    else {
                        continue;
                    };
                    let Ok(val) = resp.json::<Value>().await else {
                        continue;
                    };
                    let Some(arr) = val
                        .get("data")
                        .and_then(|d| d.get("list").or(Some(d)))
                        .and_then(Value::as_array)
                    else {
                        continue;
                    };
                    for item in arr {
                        let oid = item
                            .get("orderId")
                            .or_else(|| item.get("id"))
                            .and_then(|v| {
                                v.as_str()
                                    .map(String::from)
                                    .or_else(|| v.as_i64().map(|n| n.to_string()))
                            })
                            .unwrap_or_default();
                        let cid = item
                            .get("clientOid")
                            .or_else(|| item.get("clientOrderId"))
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        if oid.is_empty() && cid.is_empty() {
                            continue;
                        }
                        let parsed_st = crate::execution::venues::parse_hotcoin_order_status(
                            item,
                            InstrumentType::Perp,
                        );
                        let exec_c = crate::execution::venues::extract_order_filled_qty_with_remaining_fallback(
                            item,
                            &[
                                "filledAmount",
                                "dealAmount",
                                "executedQty",
                                "executeQty",
                                "filled_qty",
                                "cumExecQty",
                            ],
                            &["count", "amount", "tradeAmount", "origQty"],
                            &["leftCount", "remainAmount", "leavesQty"],
                            parsed_st.is_explicit_filled,
                            parsed_st.is_non_fill_terminal_or_canceling,
                        );
                        let filled = (exec_c * mult).normalize();
                        let avg_px = first_positive_json_decimal(
                            item,
                            &["filledPrice", "avgPrice", "dealPrice"],
                        );
                        let is_term = !force_non_terminal && parsed_st.is_terminal;
                        let side = item
                            .get("side")
                            .or_else(|| item.get("type"))
                            .and_then(Value::as_str)
                            .and_then(|s| {
                                let l = s.to_ascii_lowercase();
                                if l.contains("open_long")
                                    || l.contains("close_short")
                                    || l == "buy"
                                {
                                    Some(Side::Buy)
                                } else if l.contains("open_short")
                                    || l.contains("close_long")
                                    || l == "sell"
                                {
                                    Some(Side::Sell)
                                } else {
                                    None
                                }
                            });
                        let ts_ms = item
                            .get("mtime")
                            .or_else(|| item.get("ctime"))
                            .and_then(Value::as_i64)
                            .unwrap_or_else(|| Utc::now().timestamp_millis());
                        let raw_fee =
                            parse_json_decimal(item.get("fee").or_else(|| item.get("fees"))).abs();
                        let fee_asset = side.and_then(|sd| {
                            resolve_fee_asset_or_default(
                                item.get("feeCurrency")
                                    .or_else(|| item.get("feeAsset"))
                                    .and_then(Value::as_str),
                                ExchangeId::Hotcoin,
                                InstrumentType::Perp,
                                sd,
                                sym,
                            )
                        });
                        let fee_usd = try_normalize_commission_to_usd(
                            raw_fee,
                            fee_asset.as_deref(),
                            sym,
                            avg_px,
                            Some(&self.store),
                            ts_ms,
                        )
                        .unwrap_or(Decimal::ZERO);
                        out.push((
                            PrivateUserStreamEvent::OrderUpdate {
                                account_id: acc.account_id.clone(),
                                exchange: ExchangeId::Hotcoin,
                                symbol: sym.clone(),
                                instrument: InstrumentType::Perp,
                                client_order_id: cid,
                                exchange_order_id: oid,
                                venue_status: parsed_st.canonical_status,
                                filled_qty: filled,
                                avg_fill_price: avg_px,
                                fee_usd,
                                is_terminal: is_term,
                                timestamp_ms: ts_ms,
                            },
                            side,
                        ));
                    }
                }
            }
        }
    }
}

#[async_trait]
impl ExchangeExecutor for LiveRestExecutor {
    async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
        let start = Instant::now();
        let sys_cfg = self.config_mgr.get_arc();
        let pre_now_ms = Utc::now().timestamp_millis();
        let executed_account_id = self.vault.active_scoped_account_id(req.exchange);
        if req.exchange == ExchangeId::Hyperliquid && !req.client_order_id.trim().is_empty() {
            self.register_hyperliquid_cloid(&req.client_order_id, pre_now_ms);
        }
        let pre_key =
            self.resolve_canonical_fill_key(req.exchange, &req.client_order_id, "", pre_now_ms);
        self.order_sides
            .insert(pre_key.clone(), (req.side, pre_now_ms));
        self.tracked_orders.insert(
            pre_key.clone(),
            TrackedInFlightOrder {
                req: req.clone(),
                account_id: executed_account_id.clone(),
                exchange_order_id: None,
                sent_at_ms: pre_now_ms,
                is_terminal: false,
            },
        );
        let outcome = self.dispatch_venue_place(&sys_cfg, &req).await;
        let latency_us = start.elapsed().as_micros() as u64;

        match outcome {
            Ok(fill) => {
                let order_id = fill.exchange_order_id;
                let filled_qty = fill.filled_qty;
                let raw_avg_px = fill.avg_fill_price;
                let post_key = self.resolve_canonical_fill_key(
                    req.exchange,
                    &req.client_order_id,
                    &order_id,
                    Utc::now().timestamp_millis(),
                );
                if let Some(mut tr) = self.tracked_orders.get_mut(&post_key) {
                    tr.exchange_order_id = (!order_id.trim().is_empty()).then(|| order_id.clone());
                    if req.order_type != OrderType::PostOnly || filled_qty >= req.quantity {
                        tr.is_terminal = true;
                    }
                }
                // 非 PostOnly 的吃单（Market / IocLimit）若确认终态零成交，必须锁死终态上限为 0 并标记为失败零敞口，严禁伪装成 success=true！
                if req.order_type != OrderType::PostOnly && filled_qty <= Decimal::ZERO {
                    let now_zero_ms = Utc::now().timestamp_millis();
                    let mut st = self
                        .order_settlements
                        .entry(post_key)
                        .or_insert_with(|| OrderSettlementState::new(now_zero_ms));
                    let locked = st.settled_qty.max(Decimal::ZERO);
                    st.terminal_cum_qty =
                        Some(st.terminal_cum_qty.map_or(locked, |prev| prev.max(locked)));
                    st.updated_at_ms = now_zero_ms;
                    return LegExecutionResult {
                        leg_index,
                        client_order_id: req.client_order_id,
                        exchange: req.exchange,
                        account_id: executed_account_id,
                        symbol: req.symbol,
                        instrument: req.instrument,
                        side: req.side,
                        requested_qty: req.quantity,
                        filled_qty: Decimal::ZERO,
                        avg_fill_price: Decimal::ZERO,
                        fee_usd: Decimal::ZERO,
                        authoritative_fee_usd: None,
                        fee_in_base_qty: Decimal::ZERO,
                        quote_to_usd_fx: None,
                        success: false,
                        is_rollback: req.is_rollback,
                        certainty: OrderDeliveryCertainty::RejectedZeroExposure,
                        exchange_order_id: Some(order_id),
                        error: Some(
                            "Taker/IOC order expired or canceled with zero fill".to_string(),
                        ),
                        latency_us,
                        execution_microstructure: None,
                    };
                }

                let Some(fill_px) = self.resolve_degraded_fill_price(&req, raw_avg_px) else {
                    return LegExecutionResult {
                        leg_index,
                        client_order_id: req.client_order_id,
                        exchange: req.exchange,
                        account_id: executed_account_id,
                        symbol: req.symbol,
                        instrument: req.instrument,
                        side: req.side,
                        requested_qty: req.quantity,
                        filled_qty: filled_qty.normalize(),
                        avg_fill_price: Decimal::ZERO,
                        fee_usd: Decimal::ZERO,
                        authoritative_fee_usd: None,
                        fee_in_base_qty: Decimal::ZERO,
                        quote_to_usd_fx: None,
                        success: false,
                        is_rollback: req.is_rollback,
                        certainty: OrderDeliveryCertainty::AmbiguousTimeout,
                        exchange_order_id: Some(order_id),
                        error: Some(
                            "Exchange reported fill without valid fill price or fresh book; escalated to Ambiguous reconciliation".to_string(),
                        ),
                        latency_us,
                        execution_microstructure: None,
                    };
                };
                let is_sync_terminal =
                    req.order_type != OrderType::PostOnly || filled_qty >= req.quantity;
                let (fee_usd, fee_in_base_qty, authoritative_fee_usd) =
                    self.settle_monotonic_order_fill_with_fees(OrderMonotonicSettleInput {
                        req: &req,
                        account_id: executed_account_id.as_deref(),
                        exchange_order_id: &order_id,
                        cum_filled_qty: filled_qty,
                        raw_fill_px: fill_px,
                        reported_fee: fill.reported_fee,
                        reported_fee_asset: fill.reported_fee_asset.as_deref(),
                        trade_ids: &fill.trade_ids,
                        venue_updated_at_ms: fill.venue_updated_at_ms,
                        is_terminal: is_sync_terminal,
                    });

                let now_ms = Utc::now().timestamp_millis();
                let quote_to_usd_fx = self
                    .store
                    .try_venue_quote_to_usdt_rate_at(
                        req.exchange,
                        &req.symbol,
                        req.instrument,
                        now_ms,
                    )
                    .filter(|r| *r > Decimal::ZERO);
                if filled_qty > Decimal::ZERO && quote_to_usd_fx.is_none() {
                    tracing::error!(
                        exchange = %req.exchange,
                        symbol = %req.symbol,
                        filled_qty = %filled_qty,
                        "Fail-closed: live filled leg missing verified quote_to_usd_fx; canonical round-trip will be quarantined as Ambiguous"
                    );
                }

                LegExecutionResult {
                    leg_index,
                    client_order_id: req.client_order_id,
                    exchange: req.exchange,
                    account_id: executed_account_id,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: filled_qty.normalize(),
                    avg_fill_price: fill_px.normalize(),
                    fee_usd,
                    authoritative_fee_usd,
                    fee_in_base_qty,
                    quote_to_usd_fx,
                    success: true,
                    is_rollback: req.is_rollback,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some(order_id),
                    error: None,
                    latency_us,
                    execution_microstructure: None,
                }
            }
            Err(place_err) => {
                let certainty = if place_err.is_ambiguous() {
                    OrderDeliveryCertainty::AmbiguousTimeout
                } else {
                    if let Some(mut tr) = self.tracked_orders.get_mut(&pre_key) {
                        tr.is_terminal = true;
                    }
                    OrderDeliveryCertainty::RejectedZeroExposure
                };
                warn!(
                    "Live order failed on {} {} {:?} (certainty={:?}): {:#}",
                    req.exchange, req.symbol, req.side, certainty, place_err
                );
                LegExecutionResult {
                    leg_index,
                    client_order_id: req.client_order_id,
                    exchange: req.exchange,
                    account_id: executed_account_id,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: Decimal::ZERO,
                    avg_fill_price: Decimal::ZERO,
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    quote_to_usd_fx: None,
                    success: false,
                    is_rollback: req.is_rollback,
                    certainty,
                    exchange_order_id: None,
                    error: Some(place_err.to_string()),
                    latency_us,
                    execution_microstructure: None,
                }
            }
        }
    }

    async fn query_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        let prog = self
            .dispatch_order_lifecycle(req, exchange_order_id, false)
            .await
            .ok()?;
        let scoped_acc = self.vault.active_scoped_account_id(req.exchange);
        let _ = self.settle_monotonic_order_fill_with_fees(OrderMonotonicSettleInput {
            req,
            account_id: scoped_acc.as_deref(),
            exchange_order_id: &prog.exchange_order_id,
            cum_filled_qty: prog.filled_qty,
            raw_fill_px: prog.avg_fill_price,
            reported_fee: prog.reported_fee,
            reported_fee_asset: prog.reported_fee_asset.as_deref(),
            trade_ids: &prog.trade_ids,
            venue_updated_at_ms: prog.venue_updated_at_ms,
            is_terminal: prog.is_terminal,
        });
        Some(prog)
    }

    async fn cancel_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        let prog = self
            .dispatch_order_lifecycle(req, exchange_order_id, true)
            .await
            .ok()?;
        let scoped_acc = self.vault.active_scoped_account_id(req.exchange);
        let _ = self.settle_monotonic_order_fill_with_fees(OrderMonotonicSettleInput {
            req,
            account_id: scoped_acc.as_deref(),
            exchange_order_id: &prog.exchange_order_id,
            cum_filled_qty: prog.filled_qty,
            raw_fill_px: prog.avg_fill_price,
            reported_fee: prog.reported_fee,
            reported_fee_asset: prog.reported_fee_asset.as_deref(),
            trade_ids: &prog.trade_ids,
            venue_updated_at_ms: prog.venue_updated_at_ms,
            is_terminal: prog.is_terminal,
        });
        Some(prog)
    }

    async fn reconcile_ambiguous_order(
        &self,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Option<MakerOrderProgress> {
        let prog = self.probe_order_progress(req, sent_at_ms).await?;
        let scoped_acc = self.vault.active_scoped_account_id(req.exchange);
        let _ = self.settle_monotonic_order_fill_with_fees(OrderMonotonicSettleInput {
            req,
            account_id: scoped_acc.as_deref(),
            exchange_order_id: &prog.exchange_order_id,
            cum_filled_qty: prog.filled_qty,
            raw_fill_px: prog.avg_fill_price,
            reported_fee: prog.reported_fee,
            reported_fee_asset: prog.reported_fee_asset.as_deref(),
            trade_ids: &prog.trade_ids,
            venue_updated_at_ms: prog.venue_updated_at_ms,
            is_terminal: prog.is_terminal,
        });
        Some(prog)
    }

    async fn probe_order_progress(
        &self,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Option<MakerOrderProgress> {
        let sys_cfg = self.config_mgr.get_arc();
        let driver = self.registry.driver(req.exchange).ok()?;
        let cat_snap = self.catalog_snapshot();
        let ctx = VenueDriverContext {
            client: &self.client,
            vault: &self.vault,
            sys_cfg: &sys_cfg,
            store: &self.store,
            ws_trade: &self.ws_trade,
            catalog: cat_snap.as_ref(),
        };
        driver
            .reconcile_by_client_id(&ctx, req, sent_at_ms)
            .await
            .ok()
    }

    async fn cancel_order_progress_readonly(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        self.dispatch_order_lifecycle(req, exchange_order_id, true)
            .await
            .ok()
    }

    fn fill_notifier(&self) -> Option<Arc<Notify>> {
        Some(self.ws_fill_notifier())
    }

    async fn cancel_all_open_orders(
        &self,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
    ) -> usize {
        LiveRestExecutor::cancel_all_open_orders(self, exchange_filter, symbol_filter).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_test_live_executor() -> (LiveRestExecutor, AccountPortfolio) {
        let cfg = SystemConfig::default();
        let portfolio = AccountPortfolio::new_paper(&cfg.paper, &[]);
        let cfg_mgr = ConfigManager::new(cfg, None);
        let vault = CredentialVault::from_credentials(ExchangeCredentials::default());
        let store = MarketStore::new();
        let exec = LiveRestExecutor::new(cfg_mgr, vault, store, portfolio.clone());
        (exec, portfolio)
    }

    #[test]
    fn hyperliquid_cloid_bidirectional_map_prevents_ws_rest_double_counting() {
        let (exec, portfolio) = build_test_live_executor();
        let cid = "hl-live_cid-20261214-01";
        let cloid = exec.register_hyperliquid_cloid(cid, 1_765_000_000_000);
        assert!(cloid.starts_with("0x") && cloid.len() == 34);
        assert_eq!(exec.resolve_client_order_id_from_cloid(&cloid), cid);
        assert_eq!(
            exec.lookup_cloid_for_client_order_id(cid).as_deref(),
            Some(cloid.as_str())
        );

        let req = OrderRequest {
            client_order_id: cid.to_string(),
            exchange: ExchangeId::Hyperliquid,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::IocLimit,
            quantity: dec!(1.5),
            limit_price: Some(dec!(95_000)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: Decimal::ONE,
        };
        let pre_key = exec.resolve_canonical_fill_key(
            req.exchange,
            &req.client_order_id,
            "",
            1_765_000_000_000,
        );
        exec.order_sides
            .insert(pre_key, (Side::Buy, 1_765_000_000_000));

        // 1. 私有 WS 携带 `0x...` `cloid` 先推送 1.0 BTC 部分成交
        let ws_ev = PrivateUserStreamEvent::OrderUpdate {
            account_id: String::new(),
            exchange: ExchangeId::Hyperliquid,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            client_order_id: cloid,
            exchange_order_id: "9001".to_string(),
            venue_status: "OPEN".to_string(),
            filled_qty: dec!(1.0),
            avg_fill_price: dec!(95_000),
            fee_usd: dec!(33.25),
            is_terminal: false,
            timestamp_ms: 1_765_000_000_010,
        };
        exec.ingest_private_ws_event(&ws_ev, None);
        assert_eq!(
            portfolio.perp_position(ExchangeId::Hyperliquid, "BTC/USDT"),
            dec!(1.0)
        );

        // 2. REST 回执携带原始 `client_order_id` 返回终态累计成交 1.5 BTC -> 仅差额入账 +0.5 BTC（总仓位严格 1.5 而非 2.5）
        let _ = exec.settle_monotonic_order_fill(&req, "9001", dec!(1.5), dec!(95_000));
        assert_eq!(
            portfolio.perp_position(ExchangeId::Hyperliquid, "BTC/USDT"),
            dec!(1.5)
        );
    }

    #[tokio::test]
    async fn single_leg_quant_align_live_lots_rejects_sub_minimum_dust_orders() {
        let (exec, _) = build_test_live_executor();
        let mut dust_bn = ArbitrageOpportunity {
            schema_version: crate::types::CURRENT_SCHEMA_VERSION,
            id: uuid::Uuid::new_v4(),
            strategy: crate::types::StrategyKind::Spatial,
            algorithm: crate::types::AlgorithmId::QuantOfiLeadLag,
            route_key: "quant_ofi:ARB/USDT:binance:short".to_string(),
            summary: "dust order".to_string(),
            raw_spread_bps: dec!(18),
            estimated_cost_bps: dec!(9),
            factor_score_bps: dec!(9),
            edge_estimate: None,
            notional_usd: dec!(0.65),
            annualized_yield_pct: None,
            legs: vec![crate::types::PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "ARB/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(0.10),
                quantity: dec!(6.5),
                client_order_id: None,
                reduce_only: false,
            }],
            detected_at_ms: 1_780_000_000_000,
            intent_kind: crate::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        assert!(
            !exec.align_live_opportunity_lots(&mut dust_bn).await,
            "Single-leg $0.65 dust order must be rejected before exchange HTTP call"
        );

        let mut valid_bn = dust_bn;
        valid_bn.notional_usd = dec!(25.0);
        valid_bn.legs[0].quantity = dec!(250.0);
        assert!(exec.align_live_opportunity_lots(&mut valid_bn).await);
    }

    #[tokio::test]
    async fn dual_leg_spot_perp_align_preserves_spot_buy_fee_gross_up_and_subaccount_vip_override()
    {
        let mut cfg = SystemConfig::paper_sandbox_default();
        cfg.exchanges.binance.taker_fee_bps = dec!(7.5);
        let cfg_mgr = ConfigManager::new_in_memory(cfg);
        let store = MarketStore::new();
        let pf = AccountPortfolio::new_live();
        let cat = InstrumentCatalog::new();
        cat.upsert_spec(crate::catalog::InstrumentSpec {
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".to_string(),
            instrument: InstrumentType::Spot,
            base_asset: "SOL".to_string(),
            quote_asset: "USDT".to_string(),
            price_tick: dec!(0.01),
            qty_step: dec!(0.001),
            min_qty: dec!(0.001),
            min_notional_usd: dec!(5),
            contract_multiplier: Decimal::ONE,
            funding_interval_hours: 0,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        });
        cat.upsert_spec(crate::catalog::InstrumentSpec {
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".to_string(),
            instrument: InstrumentType::Perp,
            base_asset: "SOL".to_string(),
            quote_asset: "USDT".to_string(),
            price_tick: dec!(0.01),
            qty_step: dec!(0.01),
            min_qty: dec!(0.01),
            min_notional_usd: dec!(5),
            contract_multiplier: Decimal::ONE,
            funding_interval_hours: 8,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        });
        let exec = LiveRestExecutor::new(cfg_mgr, CredentialVault::default(), store, pf)
            .with_catalog(cat);
        let mut opp = ArbitrageOpportunity {
            schema_version: crate::types::CURRENT_SCHEMA_VERSION,
            id: uuid::Uuid::new_v4(),
            strategy: crate::types::StrategyKind::FundingRate,
            algorithm: crate::types::AlgorithmId::DerivativesFundingLifecycle,
            route_key: "funding:SOL/USDT:binance".to_string(),
            summary: "spot-perp gross-up test".to_string(),
            raw_spread_bps: dec!(25),
            estimated_cost_bps: dec!(15),
            factor_score_bps: dec!(10),
            edge_estimate: None,
            notional_usd: dec!(2000),
            annualized_yield_pct: Some(dec!(30)),
            legs: vec![
                crate::types::PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "SOL/USDT".to_string(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    expected_price: dec!(100),
                    quantity: dec!(20.02),
                    client_order_id: None,
                    reduce_only: false,
                },
                crate::types::PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Binance,
                    symbol: "SOL/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: dec!(100.1),
                    quantity: dec!(20.00),
                    client_order_id: None,
                    reduce_only: false,
                },
            ],
            detected_at_ms: 1_780_000_000_000,
            intent_kind: crate::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        assert!(exec.align_live_opportunity_lots(&mut opp).await);
        let buy_qty = opp.legs[0].quantity;
        let sell_qty = opp.legs[1].quantity;
        assert_eq!(sell_qty, dec!(20));
        assert!(
            buy_qty > sell_qty,
            "spot buy leg must NOT be flattened down to sell_qty"
        );
        assert!(
            buy_qty * (Decimal::ONE - dec!(0.00075)) >= sell_qty,
            "net received spot base ({}) must cover short perp ({})",
            buy_qty * (Decimal::ONE - dec!(0.00075)),
            sell_qty
        );

        // 子账户 VIP5（现货 Taker 2 bps < 全局 7.5 bps）：上游已对齐为 20.004 / 20.00 时严禁被全局 7.5 bps 削减卖腿
        let mut vip_opp = opp.clone();
        vip_opp.legs[0].quantity = dec!(20.005);
        vip_opp.legs[1].quantity = dec!(20.00);
        assert!(exec.align_live_opportunity_lots(&mut vip_opp).await);
        assert_eq!(
            vip_opp.legs[1].quantity,
            dec!(20.00),
            "subaccount lower VIP fee gross-up must NOT have sell leg slashed by global default fee"
        );
        assert_eq!(vip_opp.legs[0].quantity, dec!(20.005));
    }

    #[test]
    fn r2_orphan_oid_bucket_merge_unattributed_cum_plus_new_trade_and_5x_leverage_settlement() {
        let (exec, portfolio) = build_test_live_executor();
        let sub_acc = "bn-5x-sub";
        portfolio.replace_account_perp_collateral(sub_acc, ExchangeId::Binance, dec!(10_000));
        let initial_avail =
            portfolio.available_perp_collateral_for_account(sub_acc, ExchangeId::Binance, "USDT");
        assert_eq!(initial_avail, dec!(10_000));

        let t0 = Utc::now().timestamp_millis();
        // 登记一笔 5x 杠杆 0.2 BTC @ $90,000 ($18,000 名义，5x 锁仓 $3,600 而非 1x 耗光 $10,000！)
        let req = OrderRequest {
            client_order_id: "bn-5x-cid-01".to_string(),
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::IocLimit,
            quantity: dec!(0.20),
            limit_price: Some(dec!(90_000)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: dec!(5),
        };
        let cid_key = exec.resolve_canonical_fill_key(
            ExchangeId::Binance,
            &req.client_order_id,
            "",
            t0,
        );
        exec.order_sides.insert(cid_key.clone(), (Side::Buy, t0));
        exec.tracked_orders.insert(
            cid_key,
            TrackedInFlightOrder {
                req: req.clone(),
                account_id: Some(sub_acc.to_string()),
                exchange_order_id: None,
                sent_at_ms: t0,
                is_terminal: false,
            },
        );

        // 1. 先到达仅携带 `exchange_order_id = "778899"`、`client_order_id = ""` 的逐笔成交 0.05 BTC（落入孤儿 `(Binance, "778899")` 桶）
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::TradeFill {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                trade_id: "tid-orphan-1".to_string(),
                client_order_id: String::new(),
                exchange_order_id: "778899".to_string(),
                side: Some(Side::Buy),
                fill_qty: dec!(0.05),
                cum_filled_qty: None,
                fill_price: dec!(90_000),
                fee_usd: dec!(1.80),
                raw_fee: dec!(1.80),
                fee_asset: Some("USDT".to_string()),
                is_terminal: false,
                timestamp_ms: t0 + 5,
            },
            None,
        );
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Binance, "BTC/USDT"),
            dec!(0.05)
        );

        // 2. 随后到达同时携带 `cid + oid` 的无 `trade_id` 累计快照 `OrderUpdate(cum = 0.12)`：
        //    必须原子吸收孤儿桶的 0.05 BTC，仅增量入账 +0.07 BTC（总仓位严格 0.12 BTC 而非 0.17 BTC！）
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::OrderUpdate {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                client_order_id: "bn-5x-cid-01".to_string(),
                exchange_order_id: "778899".to_string(),
                venue_status: "PARTIALLY_FILLED".to_string(),
                filled_qty: dec!(0.12),
                avg_fill_price: dec!(90_000),
                fee_usd: dec!(4.32),
                is_terminal: false,
                timestamp_ms: t0 + 15,
            },
            None,
        );
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Binance, "BTC/USDT"),
            dec!(0.12),
            "oid->cid binding MUST merge orphan bucket without 2x double counting"
        );
        assert!(
            !exec
                .order_settlements
                .contains_key(&(ExchangeId::Binance, "778899".to_string())),
            "orphan oid bucket must be atomically removed on cid binding"
        );

        // 3. 接着在 `OrderUpdate(cum = 0.12, ts = t0 + 15)` 之后到达一笔全新分笔 `TradeFill(tid = T2, qty = 0.08, ts = t0 + 30)`：
        //    绝不可被早先的未归因累计快照 0.12 吞单！总仓位必须推进至 `0.12 + 0.08 = 0.20 BTC`！
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::TradeFill {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                trade_id: "tid-new-2".to_string(),
                client_order_id: "bn-5x-cid-01".to_string(),
                exchange_order_id: "778899".to_string(),
                side: Some(Side::Buy),
                fill_qty: dec!(0.08),
                cum_filled_qty: None,
                fill_price: dec!(90_000),
                fee_usd: dec!(2.88),
                raw_fee: dec!(2.88),
                fee_asset: Some("USDT".to_string()),
                is_terminal: true,
                timestamp_ms: t0 + 30,
            },
            None,
        );
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Binance, "BTC/USDT"),
            dec!(0.20),
            "New TradeFill(0.08) arriving after unattributed OrderUpdate(0.12) MUST NOT be swallowed"
        );

        // 4. REST 最终累计对账 `cum = 0.20` 再次到达时严格幂等（零增量重复入账），且 5x 杠杆仅占用 $3,600 保证金 + $7.20 手续费 = 剩余 $6,392.80！
        let _ = exec.settle_monotonic_order_fill_with_fees(OrderMonotonicSettleInput {
            req: &req,
            account_id: Some(sub_acc),
            exchange_order_id: "778899",
            cum_filled_qty: dec!(0.20),
            raw_fill_px: dec!(90_000),
            reported_fee: Some(dec!(7.20)),
            reported_fee_asset: Some("USDT"),
            trade_ids: &[],
            is_terminal: true,
            venue_updated_at_ms: None,
        });
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Binance, "BTC/USDT"),
            dec!(0.20)
        );
        assert_eq!(
            portfolio.available_perp_collateral_for_account(sub_acc, ExchangeId::Binance, "USDT"),
            dec!(6392.80),
            "5x leverage on $18,000 notional must lock exactly $3,600 margin + $7.20 fee (never hardcoded 1x!)"
        );

        // 5. 验证 `sync_account_fee_overrides` 同步平台币抵扣标记 `platform_token_fee_discount`
        exec.sync_account_fee_overrides(&[AccountFeeOverride {
            account_id: "bn-vip-sub".to_string(),
            exchange: ExchangeId::Binance,
            spot_maker_bps: Some(dec!(1.0)),
            spot_taker_bps: Some(dec!(3.0)),
            perp_maker_bps: None,
            perp_taker_bps: None,
            symbol_overrides: Vec::new(),
            platform_token_fee_discount: true,
        }]);
        assert!(exec.is_account_platform_token_discount_enabled(
            Some("bn-vip-sub"),
            ExchangeId::Binance
        ));
    }

    #[tokio::test]
    async fn r3_terminal_cum_qty_cap_same_ms_cum_fills_trade_id_preclaim_and_hl_gap_spot_index() {
        let (exec, portfolio) = build_test_live_executor();
        let sub_acc = "r3-cap-acc";
        portfolio.replace_account_perp_collateral(sub_acc, ExchangeId::Binance, dec!(50_000));

        // 1. 终态硬上限 `terminal_cum_qty`：委托 1.0 BTC，实成 0.4 BTC 即撤单（`is_terminal = true`）。
        //    即便无 `trade_ids` 的 REST 撤单先到，且迟到的 WS `TradeFill(0.4)` 因本地与交易所时钟相差 +10,000ms 晚于快照时间戳，
        //    总入账量也严格封顶在 0.4 BTC，绝不翻倍成 0.8 BTC！
        let t0 = Utc::now().timestamp_millis();
        let req_partial_cancel = OrderRequest {
            client_order_id: "r3-partial-cancel-01".to_string(),
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::PostOnly,
            quantity: dec!(1.0),
            limit_price: Some(dec!(90_000)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: dec!(5),
        };
        let key_pc = exec.resolve_canonical_fill_key(
            ExchangeId::Binance,
            &req_partial_cancel.client_order_id,
            "99001",
            t0,
        );
        exec.tracked_orders.insert(
            key_pc.clone(),
            TrackedInFlightOrder {
                req: req_partial_cancel.clone(),
                account_id: Some(sub_acc.to_string()),
                exchange_order_id: Some("99001".to_string()),
                sent_at_ms: t0,
                is_terminal: false,
            },
        );
        let _ = exec.settle_monotonic_order_fill_with_fees(OrderMonotonicSettleInput {
            req: &req_partial_cancel,
            account_id: Some(sub_acc),
            exchange_order_id: "99001",
            cum_filled_qty: dec!(0.4),
            raw_fill_px: dec!(90_000),
            reported_fee: Some(dec!(7.2)),
            reported_fee_asset: Some("USDT"),
            trade_ids: &[],
            is_terminal: true,
            venue_updated_at_ms: None,
        });
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Binance, "BTC/USDT"),
            dec!(0.4)
        );
        assert!(exec.tracked_orders.get(&key_pc).unwrap().is_terminal);

        // 随后到达时间戳大幅滞后（`t0 + 15_000`）且无 `cum_filled_qty` 的 WS `TradeFill(0.4)` -> 被 `terminal_cum_qty = Some(0.4)` 硬拦截！
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::TradeFill {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                trade_id: "tid-pc-late-1".to_string(),
                client_order_id: req_partial_cancel.client_order_id.clone(),
                exchange_order_id: "99001".to_string(),
                side: Some(Side::Buy),
                fill_qty: dec!(0.4),
                cum_filled_qty: None,
                fill_price: dec!(90_000),
                fee_usd: dec!(7.2),
                raw_fee: dec!(7.2),
                fee_asset: Some("USDT".to_string()),
                is_terminal: false,
                timestamp_ms: t0 + 15_000,
            },
            None,
        );
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Binance, "BTC/USDT"),
            dec!(0.4),
            "terminal_cum_qty=Some(0.4) MUST prevent partial-fill-cancel order from doubling to 0.8 under clock skew"
        );

        // 2. 同毫秒多笔撮合（携带同帧 `cum_filled_qty`）：在同一毫秒 `t_same` 先收到 `OrderUpdate(cum=0.3)`，
        //    紧接着在同一毫秒 `t_same` 收到第 2 笔 `TradeFill(qty=0.3, cum=0.6)` 与第 3 笔 `TradeFill(qty=0.4, cum=1.0)` -> 绝不吞单！
        let t_same = t0 + 20_000;
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::OrderUpdate {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Binance,
                symbol: "ETH/USDT".to_string(),
                instrument: InstrumentType::Perp,
                client_order_id: "r3-same-ms-02".to_string(),
                exchange_order_id: "99002".to_string(),
                venue_status: "PARTIALLY_FILLED".to_string(),
                filled_qty: dec!(0.3),
                avg_fill_price: dec!(3_000),
                fee_usd: dec!(0.36),
                is_terminal: false,
                timestamp_ms: t_same,
            },
            Some(Side::Buy),
        );
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::TradeFill {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Binance,
                symbol: "ETH/USDT".to_string(),
                instrument: InstrumentType::Perp,
                trade_id: "eth-tid-2".to_string(),
                client_order_id: "r3-same-ms-02".to_string(),
                exchange_order_id: "99002".to_string(),
                side: Some(Side::Buy),
                fill_qty: dec!(0.3),
                cum_filled_qty: Some(dec!(0.6)),
                fill_price: dec!(3_000),
                fee_usd: dec!(0.36),
                raw_fee: dec!(0.36),
                fee_asset: Some("USDT".to_string()),
                is_terminal: false,
                timestamp_ms: t_same,
            },
            None,
        );
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::TradeFill {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Binance,
                symbol: "ETH/USDT".to_string(),
                instrument: InstrumentType::Perp,
                trade_id: "eth-tid-3".to_string(),
                client_order_id: "r3-same-ms-02".to_string(),
                exchange_order_id: "99002".to_string(),
                side: Some(Side::Buy),
                fill_qty: dec!(0.4),
                cum_filled_qty: Some(dec!(1.0)),
                fill_price: dec!(3_000),
                fee_usd: dec!(0.48),
                raw_fee: dec!(0.48),
                fee_asset: Some("USDT".to_string()),
                is_terminal: true,
                timestamp_ms: t_same,
            },
            None,
        );
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Binance, "ETH/USDT"),
            dec!(1.0),
            "same-millisecond TradeFills with cum_filled_qty MUST settle full 1.0 ETH without swallowing"
        );

        // 3. REST `trade_ids` 预认领：查单返回 `trade_ids: ["sol-t1"]` 后，迟到的 WS `TradeFill("sol-t1")` 被 `trade_deduper` 精确幂等拦截！
        let req_sol = OrderRequest {
            client_order_id: "r3-preclaim-sol".to_string(),
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::PostOnly,
            quantity: dec!(10.0),
            limit_price: Some(dec!(150)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: dec!(5),
        };
        let preclaimed_tids = vec!["sol-t1".to_string()];
        let _ = exec.settle_monotonic_order_fill_with_fees(OrderMonotonicSettleInput {
            req: &req_sol,
            account_id: Some(sub_acc),
            exchange_order_id: "99003",
            cum_filled_qty: dec!(4.0),
            raw_fill_px: dec!(150),
            reported_fee: Some(dec!(0.24)),
            reported_fee_asset: Some("USDT"),
            trade_ids: &preclaimed_tids,
            is_terminal: false,
            venue_updated_at_ms: None,
        });
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::TradeFill {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Perp,
                trade_id: "sol-t1".to_string(),
                client_order_id: req_sol.client_order_id.clone(),
                exchange_order_id: "99003".to_string(),
                side: Some(Side::Buy),
                fill_qty: dec!(4.0),
                cum_filled_qty: None,
                fill_price: dec!(150),
                fee_usd: dec!(0.24),
                raw_fee: dec!(0.24),
                fee_asset: Some("USDT".to_string()),
                is_terminal: false,
                timestamp_ms: t_same + 5_000,
            },
            None,
        );
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Binance, "SOL/USDT"),
            dec!(4.0),
            "pre-claimed REST trade_ids MUST block duplicate WS TradeFill on open non-terminal order"
        );

        // 4. Hyperliquid 补洞 `@<spot_index>` 解析：命中 `spotMeta` 缓存还原为 `("HYPE/USDC", Spot)`，绝不误判为 `Perp`！
        crate::execution::venues::hyperliquid::cache_hyperliquid_spot_meta(
            &json!({
                "tokens": [
                    { "index": 0, "name": "USDC", "szDecimals": 8 },
                    { "index": 150, "name": "HYPE", "szDecimals": 2 }
                ],
                "universe": [
                    { "index": 107, "tokens": [150, 0] }
                ]
            }),
            true,
        );
        let (hl_sym, hl_inst) = exec
            .resolve_hyperliquid_gap_coin("http://127.0.0.1:9", true, "@107")
            .await;
        assert_eq!(hl_sym, "HYPE/USDC");
        assert_eq!(hl_inst, InstrumentType::Spot);
    }

    /// R4 终审对抗回归（第 1 组 & 第 2 组）：
    /// 1) 非终态 `OrderUpdate(0.4, ts=1000)` + 同毫秒 `TradeFill(0.4, ts=1000)` + 撤单终态 `0.4` -> 精确记 `0.4` 零翻倍；
    /// 2) 同毫秒 `OrderUpdate(0.3, ts=1000)` + `T1(0.3, ts=1000)` + `T2(0.3, ts=1000)` -> 精确记 `0.6` 零吞单；
    /// 3) `Hotcoin` / `Astralx` 非终态 `OrderUpdate` 禁抢跑 + 剔除挂单限价 `"price"` 冒充 `avg_fill_price`；
    /// 4) `VenueOrderFill::from_progress` 100% 保留 `trade_ids` + `collect_gap_heal_symbols` 零截断保留 >16 个在途币对；
    /// 5) Hyperliquid 包装现货 `"USDT0"`（卖出绝不乘 BTC 价放大 95,000x）、`"UBTC"`（买入精确扣减基础币手续费）与 `"USDH"` 精确计费。
    #[test]
    fn r4_same_ms_unattributed_absorption_zero_doubling_zero_swallowing_hl_wrapped_fee_tokens_and_gap_symbols()
    {
        let (exec, portfolio) = build_test_live_executor();
        let sub_acc = "r4-settle-acc";
        portfolio.replace_account_perp_collateral(sub_acc, ExchangeId::Okx, dec!(100_000));
        portfolio.replace_account_perp_collateral(sub_acc, ExchangeId::Hotcoin, dec!(100_000));
        portfolio.replace_account_spot_balances(
            sub_acc,
            ExchangeId::Hyperliquid,
            HashMap::from([
                ("BTC".to_string(), dec!(1.0)),
                ("USDC".to_string(), dec!(100_000)),
                ("USDT".to_string(), Decimal::ZERO),
            ]),
        );

        // ①a. 非终态 `OrderUpdate(0.4, ts=1000)` + 同毫秒无 `cum_filled_qty` 的 `TradeFill(0.4, ts=1000)` + 撤单终态 `0.4` -> 精确 0.4！
        let ts_match = 1_780_000_001_000i64;
        let req_okx_a = OrderRequest {
            client_order_id: "r4-same-ms-cancel-04".to_string(),
            exchange: ExchangeId::Okx,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::PostOnly,
            quantity: dec!(1.0),
            limit_price: Some(dec!(95_000)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: dec!(5),
        };
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::OrderUpdate {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Okx,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                client_order_id: req_okx_a.client_order_id.clone(),
                exchange_order_id: "okx-oid-04".to_string(),
                venue_status: "PARTIALLY_FILLED".to_string(),
                filled_qty: dec!(0.4),
                avg_fill_price: dec!(95_000),
                fee_usd: dec!(7.6),
                is_terminal: false,
                timestamp_ms: ts_match,
            },
            Some(Side::Buy),
        );
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::TradeFill {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Okx,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                trade_id: "okx-tid-04".to_string(),
                client_order_id: req_okx_a.client_order_id.clone(),
                exchange_order_id: "okx-oid-04".to_string(),
                side: Some(Side::Buy),
                fill_qty: dec!(0.4),
                cum_filled_qty: None,
                fill_price: dec!(95_000),
                fee_usd: dec!(7.6),
                raw_fee: dec!(7.6),
                fee_asset: Some("USDT".to_string()),
                is_terminal: false,
                timestamp_ms: ts_match,
            },
            None,
        );
        let preclaimed = vec!["okx-tid-04".to_string()];
        let _ = exec.settle_monotonic_order_fill_with_fees(OrderMonotonicSettleInput {
            req: &req_okx_a,
            account_id: Some(sub_acc),
            exchange_order_id: "okx-oid-04",
            cum_filled_qty: dec!(0.4),
            raw_fill_px: dec!(95_000),
            reported_fee: Some(dec!(7.6)),
            reported_fee_asset: Some("USDT"),
            trade_ids: &preclaimed,
            is_terminal: true,
            venue_updated_at_ms: Some(ts_match + 5),
        });
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Okx, "BTC/USDT"),
            dec!(0.4),
            "Same-ms OrderUpdate(0.4) + TradeFill(0.4) + cancel terminal(0.4) MUST settle 0.4, zero doubling!"
        );

        // ①b. 同毫秒 `OrderUpdate(0.3, ts=1000)` + `T1(0.3, ts=1000)` + `T2(0.3, ts=1000)` -> T1 吸收残差归零，T2 全额推进至 0.6！
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::OrderUpdate {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Okx,
                symbol: "ETH/USDT".to_string(),
                instrument: InstrumentType::Perp,
                client_order_id: "r4-same-ms-t1-t2".to_string(),
                exchange_order_id: "okx-oid-06".to_string(),
                venue_status: "PARTIALLY_FILLED".to_string(),
                filled_qty: dec!(0.3),
                avg_fill_price: dec!(3_000),
                fee_usd: dec!(0.18),
                is_terminal: false,
                timestamp_ms: ts_match,
            },
            Some(Side::Buy),
        );
        for (tid, px) in [("okx-eth-t1", dec!(3_000)), ("okx-eth-t2", dec!(3_000))] {
            exec.ingest_private_ws_event(
                &PrivateUserStreamEvent::TradeFill {
                    account_id: sub_acc.to_string(),
                    exchange: ExchangeId::Okx,
                    symbol: "ETH/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    trade_id: tid.to_string(),
                    client_order_id: "r4-same-ms-t1-t2".to_string(),
                    exchange_order_id: "okx-oid-06".to_string(),
                    side: Some(Side::Buy),
                    fill_qty: dec!(0.3),
                    cum_filled_qty: None,
                    fill_price: px,
                    fee_usd: dec!(0.18),
                    raw_fee: dec!(0.18),
                    fee_asset: Some("USDT".to_string()),
                    is_terminal: false,
                    timestamp_ms: ts_match,
                },
                None,
            );
        }
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Okx, "ETH/USDT"),
            dec!(0.6),
            "Same-ms OrderUpdate(0.3) + T1(0.3) + T2(0.3) MUST settle exact 0.6 ETH, zero swallowing!"
        );

        // ①c. Hotcoin 非终态 OrderUpdate 不抢跑推进 unattributed_cum_qty，仅由 TradeFill 逐笔精确推进
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::OrderUpdate {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Hotcoin,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Perp,
                client_order_id: "r4-hc-nonterm".to_string(),
                exchange_order_id: "hc-oid-1".to_string(),
                venue_status: "PARTIALLY_FILLED".to_string(),
                filled_qty: dec!(2.0),
                avg_fill_price: dec!(150),
                fee_usd: Decimal::ZERO,
                is_terminal: false,
                timestamp_ms: ts_match,
            },
            Some(Side::Buy),
        );
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Hotcoin, "SOL/USDT"),
            Decimal::ZERO,
            "Hotcoin non-terminal OrderUpdate MUST NOT front-run unattributed_cum_qty"
        );
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::TradeFill {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Hotcoin,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Perp,
                trade_id: "hc-tid-1".to_string(),
                client_order_id: "r4-hc-nonterm".to_string(),
                exchange_order_id: "hc-oid-1".to_string(),
                side: Some(Side::Buy),
                fill_qty: dec!(2.0),
                cum_filled_qty: None,
                fill_price: dec!(150),
                fee_usd: dec!(0.15),
                raw_fee: dec!(0.15),
                fee_asset: Some("USDT".to_string()),
                is_terminal: false,
                timestamp_ms: ts_match + 2_000,
            },
            None,
        );
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Hotcoin, "SOL/USDT"),
            dec!(2.0)
        );

        // ①d. `VenueOrderFill::from_progress` 保留 `trade_ids` + `collect_gap_heal_symbols` 100% 无截断保留 >16 个在途币对
        let prog_with_tids = MakerOrderProgress {
            exchange_order_id: "bybit-uta-1".to_string(),
            filled_qty: dec!(1.0),
            avg_fill_price: dec!(95_000),
            is_terminal: true,
            reported_fee: Some(dec!(19.0)),
            reported_fee_asset: Some("USDT".to_string()),
            trade_ids: vec!["exec-1".to_string(), "exec-2".to_string()],
            venue_updated_at_ms: Some(ts_match),
        };
        let fill_from_prog = crate::execution::venues::VenueOrderFill::from_progress(prog_with_tids);
        assert_eq!(fill_from_prog.trade_ids, vec!["exec-1", "exec-2"]);
        assert_eq!(fill_from_prog.venue_updated_at_ms, Some(ts_match));

        for idx in 0..20usize {
            let sym = format!("COIN{idx:02}/USDT");
            exec.tracked_orders.insert(
                (ExchangeId::Binance, format!("active-{idx}")),
                TrackedInFlightOrder {
                    req: OrderRequest {
                        client_order_id: format!("cid-{idx}"),
                        exchange: ExchangeId::Binance,
                        symbol: sym,
                        instrument: InstrumentType::Perp,
                        side: Side::Buy,
                        order_type: OrderType::PostOnly,
                        quantity: dec!(1.0),
                        limit_price: Some(dec!(10)),
                        decision_expected_price: None,
                        is_rollback: false,
                        reduce_only: false,
                        effective_leverage: Decimal::ONE,
                    },
                    account_id: Some(sub_acc.to_string()),
                    exchange_order_id: Some(format!("oid-{idx}")),
                    sent_at_ms: ts_match,
                    is_terminal: false,
                },
            );
        }
        let gap_syms = exec.collect_gap_heal_symbols(ExchangeId::Binance, sub_acc);
        assert_eq!(
            gap_syms.len(),
            20,
            "collect_gap_heal_symbols MUST retain 100% of active tracked_orders symbols without 16-cap truncation"
        );

        // ②. Hyperliquid 包装现货 `USDT0` / `UBTC` / `USDH` 手续费归一化精确入账
        // 卖出 1.0 UBTC/USDT0 (BTC/USDT) @ $95,000，`feeToken = "USDT0"`，`raw_fee = 33.25` -> 精确扣 $33.25（绝不乘 95,000 变 $3,158,750！）
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::TradeFill {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Hyperliquid,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Spot,
                trade_id: "hl-usdt0-sell-1".to_string(),
                client_order_id: "0x11112222333344445555666677778888".to_string(),
                exchange_order_id: "77001".to_string(),
                side: Some(Side::Sell),
                fill_qty: dec!(1.0),
                cum_filled_qty: None,
                fill_price: dec!(95_000),
                fee_usd: Decimal::ZERO,
                raw_fee: dec!(33.25),
                fee_asset: Some("USDT0".to_string()),
                is_terminal: true,
                timestamp_ms: ts_match,
            },
            None,
        );
        let sell_key = exec.resolve_canonical_fill_key(
            ExchangeId::Hyperliquid,
            "0x11112222333344445555666677778888",
            "77001",
            ts_match,
        );
        assert_eq!(
            exec.order_settlements
                .get(&sell_key)
                .unwrap()
                .settled_fee_usd,
            dec!(33.25),
            "USDT0 feeToken MUST normalize to USDT ($33.25), never multiplied by BTC price (95,000x)!"
        );
        assert_eq!(
            portfolio.spot_balance_for_account(sub_acc, ExchangeId::Hyperliquid, "USDT"),
            dec!(94_966.75),
            "Selling 1 BTC/USDT (UBTC/USDT0) @ $95,000 with 33.25 USDT0 fee MUST credit exact +$94,966.75 USDT!"
        );
        assert_eq!(
            portfolio.spot_balance_for_account(sub_acc, ExchangeId::Hyperliquid, "USDC"),
            dec!(100_000),
            "Selling BTC/USDT on Hyperliquid Spot must leave USDC untouched!"
        );

        // 买入 1.0 UBTC/USDC (BTC/USDC) @ $95,000，`feeToken = "UBTC"`，`raw_fee = 0.00035` -> 基础币净到账 `0.99965 BTC`！
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::TradeFill {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Hyperliquid,
                symbol: "BTC/USDC".to_string(),
                instrument: InstrumentType::Spot,
                trade_id: "hl-ubtc-buy-1".to_string(),
                client_order_id: "0x88887777666655554444333322221111".to_string(),
                exchange_order_id: "77002".to_string(),
                side: Some(Side::Buy),
                fill_qty: dec!(1.0),
                cum_filled_qty: None,
                fill_price: dec!(95_000),
                fee_usd: Decimal::ZERO,
                raw_fee: dec!(0.00035),
                fee_asset: Some("UBTC".to_string()),
                is_terminal: true,
                timestamp_ms: ts_match + 10,
            },
            None,
        );
        assert_eq!(
            portfolio.spot_balance_for_account(sub_acc, ExchangeId::Hyperliquid, "BTC"),
            dec!(0.99965),
            "Buying 1 BTC with 0.00035 UBTC feeToken MUST deduct base fee leaving exact 0.99965 BTC!"
        );
        assert_eq!(
            try_normalize_commission_to_usd(
                dec!(1.25),
                Some("USDH"),
                "HYPE/USDH",
                dec!(25),
                Some(&exec.store),
                ts_match,
            ),
            Some(dec!(1.25))
        );
    }

    #[tokio::test]
    async fn r5_non_terminal_zero_px_unattributed_guard_hl_spot_catalog_testnet_ws_isolation_and_hotcoin_astralx_fields()
    {
        use crate::catalog::sync::{
            default_hyperliquid_public_wallets, parse_hyperliquid_spot_specs_from_meta,
        };
        use crate::catalog::InstrumentCatalog;
        use crate::execution::venues::extract_order_filled_qty_with_remaining_fallback;
        use crate::execution::venues::hyperliquid::{
            cache_hyperliquid_spot_meta, clear_hyperliquid_spot_meta_cache_for_network,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // 1. `settle_monotonic_order_fill_with_fees` 入口守卫：
        //    模拟 Hyperliquid `reconcile_ambiguous_order` 在 `userFillsByTime` 索引延迟窗口收到 `!is_terminal && raw_fill_px == 0 && trade_ids.is_empty()`，
        //    严禁抢写 `req.limit_price` 降级价！随后 WS `userFills` 到达时精确入账 1 次（0.5 BTC，绝不翻倍为 1.0 BTC）！
        let (exec, portfolio) = build_test_live_executor();
        let hl_acc = "hl-r5-acc";
        portfolio.replace_account_perp_collateral(hl_acc, ExchangeId::Hyperliquid, dec!(50_000));
        let req_hl = OrderRequest {
            client_order_id: "r5-hl-lag-ord-1".to_string(),
            exchange: ExchangeId::Hyperliquid,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::PostOnly,
            quantity: dec!(1.0),
            limit_price: Some(dec!(94_500)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: dec!(5),
        };
        let hl_cloid =
            exec.register_hyperliquid_cloid(&req_hl.client_order_id, 1_780_000_000_000);
        let _ = exec.settle_monotonic_order_fill_with_fees(OrderMonotonicSettleInput {
            req: &req_hl,
            account_id: Some(hl_acc),
            exchange_order_id: "88001",
            cum_filled_qty: dec!(0.5),
            raw_fill_px: Decimal::ZERO,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: &[],
            venue_updated_at_ms: Some(1_780_000_000_100),
            is_terminal: false,
        });
        assert_eq!(
            portfolio.perp_position_for_account(hl_acc, ExchangeId::Hyperliquid, "BTC/USDT"),
            Decimal::ZERO,
            "Non-terminal zero-px unattributed progress MUST NOT settle degraded limit_price prematurely"
        );
        // 随后 WS `userFills`（缺少 side 字段，依赖刚才入口已登记的 `order_sides`！）到达，精确结算 0.5 BTC @ $94,480！
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::TradeFill {
                account_id: hl_acc.to_string(),
                exchange: ExchangeId::Hyperliquid,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                trade_id: "hl-tid-88001-a".to_string(),
                client_order_id: hl_cloid,
                exchange_order_id: "88001".to_string(),
                side: None,
                fill_qty: dec!(0.5),
                cum_filled_qty: None,
                fill_price: dec!(94_480),
                fee_usd: dec!(7.086),
                raw_fee: dec!(7.086),
                fee_asset: Some("USDC".to_string()),
                is_terminal: false,
                timestamp_ms: 1_780_000_005_000,
            },
            None,
        );
        assert_eq!(
            portfolio.perp_position_for_account(hl_acc, ExchangeId::Hyperliquid, "BTC/USDT"),
            dec!(0.5),
            "WS userFills must use registered order_sides and settle exact 0.5 BTC once (zero 2x doubling)"
        );

        // 2. Hyperliquid `spotMeta` 目录归一化与 `pub_wallets`（`USDC` / `USDT` / `USDH` / `HYPE`）
        let spot_meta = json!({
            "tokens": [
                { "index": 0, "name": "USDC", "szDecimals": 8 },
                { "index": 1, "name": "UBTC", "szDecimals": 5 },
                { "index": 2, "name": "UETH", "szDecimals": 4 },
                { "index": 3, "name": "USOL", "szDecimals": 2 },
                { "index": 4, "name": "USDT0", "szDecimals": 6 },
                { "index": 5, "name": "HYPE", "szDecimals": 2 },
                { "index": 6, "name": "USDH", "szDecimals": 6 }
            ],
            "universe": [
                { "index": 100, "tokens": [1, 0] },
                { "index": 101, "tokens": [1, 4] },
                { "index": 102, "tokens": [2, 0] },
                { "index": 103, "tokens": [3, 0] },
                { "index": 104, "tokens": [5, 4] }
            ]
        });
        let spot_specs = parse_hyperliquid_spot_specs_from_meta(&spot_meta);
        let cat = InstrumentCatalog::new();
        for sp in spot_specs {
            cat.upsert_spec(sp);
        }
        let pub_wallets = default_hyperliquid_public_wallets();
        assert!(pub_wallets.contains_key("USDC"));
        assert!(pub_wallets.contains_key("USDT"));
        assert!(pub_wallets.contains_key("USDH"));
        assert!(pub_wallets.contains_key("HYPE"));
        for expected_pair in ["BTC/USDC", "BTC/USDT", "ETH/USDC", "SOL/USDC", "HYPE/USDT"] {
            assert!(
                cat.is_pair_listed(ExchangeId::Hyperliquid, expected_pair, InstrumentType::Spot),
                "Hyperliquid catalog must list normalized spot pair {expected_pair}"
            );
            assert!(cat
                .get(ExchangeId::Hyperliquid, expected_pair, InstrumentType::Spot)
                .is_some());
        }

        // 3. Hyperliquid 私有 WS 主网/测试网 `spotMeta` 隔离（主网 `@107` = `HYPE/USDC`，测试网 `@107` = `BTC/USDT`）
        clear_hyperliquid_spot_meta_cache_for_network(true);
        clear_hyperliquid_spot_meta_cache_for_network(false);
        cache_hyperliquid_spot_meta(
            &json!({
                "tokens": [
                    { "index": 0, "name": "USDC", "szDecimals": 8 },
                    { "index": 150, "name": "HYPE", "szDecimals": 2 }
                ],
                "universe": [{ "index": 107, "tokens": [150, 0] }]
            }),
            true,
        );
        cache_hyperliquid_spot_meta(
            &json!({
                "tokens": [
                    { "index": 1, "name": "UBTC", "szDecimals": 5 },
                    { "index": 4, "name": "USDT0", "szDecimals": 6 }
                ],
                "universe": [{ "index": 107, "tokens": [1, 4] }]
            }),
            false,
        );
        let mut rx = exec.user_stream_hub().subscribe();
        let ws_frame = r#"{"channel":"orderUpdates","data":[{"order":{"coin":"@107","oid":501,"origSz":"2.0","sz":"0.0"},"status":"filled","statusTimestamp":1780000010000}]}"#;
        exec.user_stream_hub().ingest_raw_ws_frame_with_network(
            ExchangeId::Hyperliquid,
            "hl-testnet-acc",
            ws_frame,
            Some(false),
        );
        let ev_test = rx.recv().await.unwrap();
        match ev_test {
            PrivateUserStreamEvent::OrderUpdate { symbol, instrument, .. } => {
                assert_eq!(symbol, "BTC/USDT");
                assert_eq!(instrument, InstrumentType::Spot);
            }
            other => panic!("expected OrderUpdate, got {other:?}"),
        }
        exec.user_stream_hub().ingest_raw_ws_frame_with_network(
            ExchangeId::Hyperliquid,
            "hl-mainnet-acc",
            ws_frame,
            Some(true),
        );
        let ev_main = rx.recv().await.unwrap();
        match ev_main {
            PrivateUserStreamEvent::OrderUpdate { symbol, instrument, .. } => {
                assert_eq!(symbol, "HYPE/USDC");
                assert_eq!(instrument, InstrumentType::Spot);
            }
            other => panic!("expected OrderUpdate, got {other:?}"),
        }

        // 4. Hotcoin `"filledAmount": "0"` 不短路 `"dealAmount"` / `leftCount`，且 0 成交撤单 `leftCount=0` 绝不伪造满成
        let hc_zero_short = json!({
            "id": "901",
            "count": "10",
            "filledAmount": "0",
            "dealAmount": "3.75",
            "leftCount": "6.25",
            "status": 2
        });
        assert_eq!(
            extract_order_filled_qty_with_remaining_fallback(
                &hc_zero_short,
                &["filledAmount", "dealAmount"],
                &["count", "amount"],
                &["leftCount", "remainAmount"],
                false,
                false,
            ),
            dec!(3.75)
        );
        let hc_left_fallback = json!({
            "id": "902",
            "count": "10",
            "filledAmount": "0",
            "dealAmount": "0",
            "leftCount": "4.0",
            "status": 2
        });
        assert_eq!(
            extract_order_filled_qty_with_remaining_fallback(
                &hc_left_fallback,
                &["filledAmount", "dealAmount"],
                &["count", "amount"],
                &["leftCount", "remainAmount"],
                false,
                false,
            ),
            dec!(6.0)
        );
        let hc_canceled_zero = json!({
            "id": "903",
            "count": "10",
            "filledAmount": "0",
            "leftCount": "0",
            "status": 5
        });
        assert_eq!(
            extract_order_filled_qty_with_remaining_fallback(
                &hc_canceled_zero,
                &["filledAmount", "dealAmount"],
                &["count", "amount"],
                &["leftCount", "remainAmount"],
                false,
                true,
            ),
            Decimal::ZERO
        );
        let hc_ws_events = crate::user_stream::parse_private_ws_message(
            ExchangeId::Hotcoin,
            "hc-acc",
            r#"{"ch":"orders","data":{"id":"904","symbol":"eth_usdt","side":"buy","status":2,"count":"5.0","filledAmount":"0","dealAmount":"2.25","avgPrice":"3120.5"}}"#,
        );
        assert_eq!(hc_ws_events.len(), 1);
        match &hc_ws_events[0] {
            PrivateUserStreamEvent::OrderUpdate {
                filled_qty,
                avg_fill_price,
                ..
            } => {
                assert_eq!(*filled_qty, dec!(2.25));
                assert_eq!(*avg_fill_price, dec!(3120.5));
            }
            other => panic!("expected Hotcoin OrderUpdate, got {other:?}"),
        }

        // 5. AstralX 空 `status` 未满成必须轮询 `await_astralx_taker_settlement`，且 `myTrades` 真实 VWAP 不被挂单 `"price"` / `req.limit_price` 污染
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let Ok(n) = sock.read(&mut buf).await else {
                        return;
                    };
                    let req_line = String::from_utf8_lossy(&buf[..n])
                        .lines()
                        .next()
                        .unwrap_or("")
                        .to_string();
                    let body = if req_line.starts_with("POST /openapi/spot/order/create") {
                        json!({
                            "code": 0,
                            "data": {
                                "orderId": "ax-ord-77",
                                "status": "",
                                "executedQty": "0.4",
                                "price": "96000"
                            }
                        })
                        .to_string()
                    } else if req_line.starts_with("GET /openapi/myTrades") {
                        json!({
                            "code": 0,
                            "data": [
                                { "id": "ax-t1", "orderId": "ax-ord-77", "qty": "0.4", "price": "95100", "commission": "0.0", "commissionAsset": "USDT" },
                                { "id": "ax-t2", "orderId": "ax-ord-77", "qty": "0.6", "price": "95200", "commission": "0.0", "commissionAsset": "USDT" }
                            ]
                        })
                        .to_string()
                    } else {
                        json!({
                            "code": 0,
                            "data": {
                                "orderId": "ax-ord-77",
                                "status": "FILLED",
                                "executedQty": "1.0",
                                "avgPrice": "0",
                                "price": "96000"
                            }
                        })
                        .to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut ep_cfg = exec.config_mgr.get().exchanges.astralx.clone();
        ep_cfg.spot_rest_url = format!("http://{addr}");
        let vault = CredentialVault::from_credentials(ExchangeCredentials {
            astralx_key: Some("ax-key".to_string()),
            astralx_secret: Some("ax-sec".to_string()),
            ..Default::default()
        });
        let ax_req = OrderRequest {
            client_order_id: "ax-cid-77".to_string(),
            exchange: ExchangeId::Astralx,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            side: Side::Buy,
            order_type: OrderType::IocLimit,
            quantity: dec!(1.0),
            limit_price: Some(dec!(96_000)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: Decimal::ONE,
        };
        let fill = crate::execution::venues::astralx::place_astralx_order_with_catalog(
            None,
            &exec.client,
            &vault,
            &ep_cfg,
            &ax_req,
        )
        .await
        .expect("AstralX empty-status partial order must poll settlement to FILLED");
        srv.abort();
        // VWAP = (0.4 * 95100 + 0.6 * 95200) / 1.0 = 95160 (NOT 96000 limit_price!)
        assert_eq!(fill.filled_qty, dec!(1.0));
        assert_eq!(fill.avg_fill_price, dec!(95_160));
        assert_eq!(fill.trade_ids, vec!["ax-t1".to_string(), "ax-t2".to_string()]);
    }

    /// Round 6 Groups 2 & 3 综合回归：
    /// 1. 乱序 WS `OrderUpdate(CANCELED, filled=0)` 先锁 `terminal_cum_qty = 0` 后，新认领 `TradeFill`（`newly_claimed == true`）必须突破 0 上限推进至真实成交量；
    /// 2. 非 `PostOnly`（`IocLimit` / `Market`）在 `raw_fill_px <= 0` 时拒绝结算（不推进 `settled_qty`、不锁 `terminal_cum_qty`），而 `PostOnly` 允许回退 `req.limit_price`；
    /// 3. `MarketStore` `InstrumentType` 感知的计价币汇率：Hyperliquid `Spot` `BTC/USDT` (`USDT0`) FX = `1.0`，`Perp` `BTC/USDT` 映射 `USDC/USDT` FX = `0.998`；
    /// 4. `extract_order_filled_qty_with_remaining_fallback` 严防 `pos_fill == 0 && rem == 0` 伪造满成、`parse_hotcoin_order_status` SSOT 状态机（含 Spot `4 => PENDING_CANCEL` 非终态 vs Perp `3|4 => CANCELED` 终态）、以及 `fetch_astralx_gap_events` 永续张数乘 `contract_multiplier`！
    #[tokio::test]
    async fn round6_ws_cancel_cap_unclamp_zero_px_guard_hl_spot_fx_hotcoin_ssot_and_astralx_gap_multiplier()
    {
        use crate::execution::venues::{
            extract_order_filled_qty_with_remaining_fallback, parse_hotcoin_order_status,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let store = MarketStore::new();
        let now_ms = Utc::now().timestamp_millis();
        store.update_book(arb_types::OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "USDC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![arb_types::PriceLevel {
                price: dec!(0.9979),
                quantity: dec!(50_000),
            }],
            asks: vec![arb_types::PriceLevel {
                price: dec!(0.9981),
                quantity: dec!(50_000),
            }],
            sequence: 1,
            timestamp_ms: now_ms,
            source: arb_types::FeedSource::Simulated,
        });
        // Group 2.3: Hyperliquid Spot BTC/USDT (USDT0) 恒为 1.0，Perp BTC/USDT 走 USDC/USDT 中间价 0.998
        assert_eq!(
            store.try_venue_quote_to_usdt_rate_at(
                ExchangeId::Hyperliquid,
                "BTC/USDT",
                InstrumentType::Spot,
                now_ms,
            ),
            Some(Decimal::ONE)
        );
        assert_eq!(
            store.try_venue_quote_to_usdt_rate_at(
                ExchangeId::Hyperliquid,
                "BTC/USDT",
                InstrumentType::Perp,
                now_ms,
            ),
            Some(dec!(0.998))
        );

        let portfolio = AccountPortfolio::new_live();
        let sub_acc = "hl-r6-ws-sub";
        portfolio.replace_account_perp_collateral(sub_acc, ExchangeId::Hyperliquid, dec!(20_000));
        let cfg_mgr = ConfigManager::new_in_memory(SystemConfig::default());
        let vault = CredentialVault::from_credentials(ExchangeCredentials::default());
        let cat = InstrumentCatalog::new();
        cat.upsert_spec(crate::catalog::InstrumentSpec {
            exchange: ExchangeId::Astralx,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            base_asset: "BTC".to_string(),
            quote_asset: "USDT".to_string(),
            price_tick: dec!(0.1),
            qty_step: dec!(1),
            min_qty: dec!(1),
            min_notional_usd: dec!(5),
            contract_multiplier: dec!(0.01),
            funding_interval_hours: 8,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        });
        let exec = LiveRestExecutor::new(cfg_mgr, vault, store, portfolio.clone()).with_catalog(cat);

        // Group 2.2: 非 PostOnly 订单在 `raw_fill_px <= 0` 时拒绝结算且绝不锁死 `terminal_cum_qty`
        let ioc_req = OrderRequest {
            client_order_id: "r6-ioc-zero-px".to_string(),
            exchange: ExchangeId::Binance,
            symbol: "ETH/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::IocLimit,
            quantity: dec!(1.5),
            limit_price: Some(dec!(3_100)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: dec!(5),
        };
        let (d_qty, d_fee, d_auth) = exec.settle_monotonic_order_fill_with_fees(
            OrderMonotonicSettleInput {
                req: &ioc_req,
                account_id: Some(sub_acc),
                exchange_order_id: "oid-zero-px",
                cum_filled_qty: dec!(1.5),
                raw_fill_px: Decimal::ZERO,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: &[],
                venue_updated_at_ms: None,
                is_terminal: true,
            },
        );
        assert_eq!((d_qty, d_fee, d_auth), (Decimal::ZERO, Decimal::ZERO, None));
        assert!(
            !exec
                .order_settlements
                .contains_key(&(ExchangeId::Binance, "r6-ioc-zero-px".to_string())),
            "Zero-price non-PostOnly fill MUST NOT advance settled_qty or lock terminal_cum_qty"
        );

        // Group 2.1: 先到达 `OrderUpdate(CANCELED, filled_qty=0)` 后到达真实新 `TradeFill(0.4 BTC @ 95000)`，必须完整记账 +0.4 BTC
        let hl_cid = "hl-r6-race-order-1";
        let hl_cloid = exec.register_hyperliquid_cloid(hl_cid, now_ms);
        exec.tracked_orders.insert(
            (ExchangeId::Hyperliquid, hl_cid.to_string()),
            TrackedInFlightOrder {
                account_id: Some(sub_acc.to_string()),
                req: OrderRequest {
                    client_order_id: hl_cid.to_string(),
                    exchange: ExchangeId::Hyperliquid,
                    symbol: "BTC/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    order_type: OrderType::PostOnly,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(95_000)),
                    decision_expected_price: None,
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: dec!(5),
                },
                exchange_order_id: Some("991001".to_string()),
                sent_at_ms: now_ms,
                is_terminal: false,
            },
        );
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::OrderUpdate {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Hyperliquid,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                client_order_id: hl_cloid.clone(),
                exchange_order_id: "991001".to_string(),
                venue_status: "CANCELED".to_string(),
                filled_qty: Decimal::ZERO,
                avg_fill_price: Decimal::ZERO,
                fee_usd: Decimal::ZERO,
                is_terminal: true,
                timestamp_ms: now_ms + 10,
            },
            None,
        );
        exec.ingest_private_ws_event(
            &PrivateUserStreamEvent::TradeFill {
                account_id: sub_acc.to_string(),
                exchange: ExchangeId::Hyperliquid,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                trade_id: "hl-late-tid-1".to_string(),
                client_order_id: hl_cloid,
                exchange_order_id: "991001".to_string(),
                side: Some(Side::Buy),
                fill_qty: dec!(0.4),
                cum_filled_qty: None,
                fill_price: dec!(95_000),
                fee_usd: Decimal::ZERO,
                raw_fee: dec!(5.7),
                fee_asset: Some("USDC".to_string()),
                is_terminal: false,
                timestamp_ms: now_ms + 20,
            },
            None,
        );
        assert_eq!(
            portfolio.perp_position_for_account(sub_acc, ExchangeId::Hyperliquid, "BTC/USDT"),
            dec!(0.4),
            "Newly claimed TradeFill MUST NOT be clamped to 0 by an earlier 0-fill CANCELED OrderUpdate"
        );

        // Group 3.1 & 3.3: `pos_fill == 0 && rem == 0` 守卫 + Hotcoin SSOT 状态表 + AstralX EXPIRED 终态
        let open_zero_rem = json!({ "count": "5.0", "leftCount": "0" });
        assert_eq!(
            extract_order_filled_qty_with_remaining_fallback(
                &open_zero_rem,
                &["filledAmount", "dealAmount"],
                &["count"],
                &["leftCount"],
                false,
                false,
            ),
            Decimal::ZERO,
            "OPEN/NEW status without explicit FILLED MUST NEVER infer orig_qty from rem == 0"
        );
        assert_eq!(
            extract_order_filled_qty_with_remaining_fallback(
                &open_zero_rem,
                &["filledAmount", "dealAmount"],
                &["count"],
                &["leftCount"],
                true,
                false,
            ),
            dec!(5.0),
            "Explicit FILLED status without explicit zero fill field may recover orig_qty when rem == 0"
        );

        let hc_spot_pending_cancel =
            parse_hotcoin_order_status(&json!({"status": 4}), InstrumentType::Spot);
        assert!(!hc_spot_pending_cancel.is_terminal);
        assert!(hc_spot_pending_cancel.is_non_fill_terminal_or_canceling);
        let hc_perp_canceled_3 =
            parse_hotcoin_order_status(&json!({"status": "3"}), InstrumentType::Perp);
        assert_eq!(hc_perp_canceled_3.canonical_status, "CANCELED");
        assert!(hc_perp_canceled_3.is_terminal);
        assert!(hc_perp_canceled_3.is_non_fill_terminal_or_canceling);
        let hc_perp_canceled_4 =
            parse_hotcoin_order_status(&json!({"status": 4}), InstrumentType::Perp);
        assert_eq!(hc_perp_canceled_4.canonical_status, "CANCELED");
        assert!(hc_perp_canceled_4.is_terminal);

        let ax_spot_req = OrderRequest {
            client_order_id: "ax-exp-cid".to_string(),
            exchange: ExchangeId::Astralx,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            side: Side::Buy,
            order_type: OrderType::IocLimit,
            quantity: dec!(1.0),
            limit_price: Some(dec!(95_000)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: Decimal::ONE,
        };
        let ax_expired_prog = crate::execution::venues::astralx::parse_astralx_progress(
            None,
            &ax_spot_req,
            &json!({
                "code": 0,
                "data": {
                    "orderId": "ax-exp-1",
                    "status": "EXPIRED_IN_MATCH",
                    "executeQty": "0.35",
                    "avgPrice": "94500"
                }
            }),
            "ax-exp-1",
            false,
            false,
        )
        .expect("AstralX EXPIRED_IN_MATCH progress");
        assert!(ax_expired_prog.is_terminal);
        assert_eq!(ax_expired_prog.filled_qty, dec!(0.35));

        // Group 3.2: `fetch_astralx_gap_events` 永续张数 `15` × `0.01` = `0.15 BTC` 基础币数量转换
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let Ok(n) = sock.read(&mut buf).await else {
                        return;
                    };
                    let req_line = String::from_utf8_lossy(&buf[..n])
                        .lines()
                        .next()
                        .unwrap_or("")
                        .to_string();
                    let body = if req_line.starts_with("GET /openapi/contract/openOrders") {
                        json!({
                            "code": 0,
                            "data": [{
                                "orderId": "ax-p-ord-1",
                                "clientOrderId": "ax-p-cid-1",
                                "symbol": "BTCUSDT",
                                "side": "BUY",
                                "status": "PARTIALLY_FILLED",
                                "executeQty": "15",
                                "avgPrice": "95000",
                                "updateTime": now_ms
                            }]
                        })
                        .to_string()
                    } else if req_line.starts_with("GET /openapi/contract/myTrades") {
                        json!({
                            "code": 0,
                            "data": [{
                                "tradeId": "ax-p-tid-1",
                                "orderId": "ax-p-ord-1",
                                "clientOrderId": "ax-p-cid-1",
                                "side": "BUY",
                                "executeQty": "15",
                                "price": "95000",
                                "commission": "2.85",
                                "commissionAsset": "USDT",
                                "time": now_ms
                            }]
                        })
                        .to_string()
                    } else {
                        json!({"code": 0, "data": []}).to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        exec.config_mgr
            .update_with(false, |cfg| {
                cfg.exchanges.astralx.perp_rest_url = format!("http://{addr}");
                cfg.exchanges.astralx.spot_rest_url = format!("http://{addr}");
                Ok(())
            })
            .unwrap();
        let gap_acc = SubAccountCredential {
            account_id: "ax-perp-sub".to_string(),
            exchange: ExchangeId::Astralx,
            is_testnet: false,
            api_key: "ax-k".to_string(),
            api_secret: "ax-s".to_string(),
            passphrase: String::new(),
            clock_offset_ms: 0,
        };
        let mut gap_events = Vec::new();
        let mut gap_rep = GapHealReport::default();
        exec.fetch_astralx_gap_events(
            &gap_acc,
            Some(InstrumentType::Perp),
            &["BTC/USDT".to_string()],
            &mut gap_events,
            &mut gap_rep,
        )
        .await;
        srv.abort();
        let perp_update_qty = gap_events.iter().find_map(|(ev, _)| match ev {
            PrivateUserStreamEvent::OrderUpdate {
                instrument: InstrumentType::Perp,
                filled_qty,
                ..
            } => Some(*filled_qty),
            _ => None,
        });
        let perp_trade_qty = gap_events.iter().find_map(|(ev, _)| match ev {
            PrivateUserStreamEvent::TradeFill {
                instrument: InstrumentType::Perp,
                fill_qty,
                ..
            } => Some(*fill_qty),
            _ => None,
        });
        assert_eq!(perp_update_qty, Some(dec!(0.15)));
        assert_eq!(perp_trade_qty, Some(dec!(0.15)));
    }
}
