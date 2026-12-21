//! 实盘多交易所统一执行门面：协调常驻 WebSocket 交易专线、预热 HTTP 连接池与六大交易所独立协议适配器，输出三态确定性回执并支持按 `client_order_id` 幂等反查对账。

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use dashmap::DashMap;
use parking_lot::RwLock;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use tracing::warn;

use crate::catalog::InstrumentCatalog;
use crate::config::{FeedMode, SystemConfig};
use crate::driver::{
    InternalWalletTransferDirection, InternalWalletTransferReceipt, VenueDriverContext,
    VenueRegistry,
};
use crate::execution::portfolio::AccountPortfolio;
use crate::execution::venues::account_ops::{
    execute_cancel_all_open_orders, execute_scoped_flatten,
};
use crate::execution::venues::hyperliquid::derive_hyperliquid_cloid_hex;
use crate::execution::venues::{quantize_down_to_step, VenueOrderResult};
use crate::execution::ws_trade::WsTradeMultiplexer;
use crate::execution::ExchangeExecutor;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::types::{
    ArbitrageOpportunity, ExchangeId, InstrumentType, LegExecutionResult, MakerOrderProgress,
    OrderDeliveryCertainty, OrderRequest, OrderType, Side,
};
use crate::user_stream::{
    spawn_private_ws_streams, PrivateUserStreamEvent, PrivateUserStreamHub, PrivateWsStreamContext,
};

pub use crate::execution::venues::account_ops::{
    default_venue_fee_profile, extract_exchange_api_error, fetch_exchange_account_fees,
    fetch_exchange_account_fees_with_symbols, fetch_exchange_wallet_balances,
    format_verified_balance_summary, verify_exchange_credentials, CredentialVerifyOutcome,
    CredentialVerifyReport, DetectedAccountFeeProfile, LiveFlattenReport, WalletBalanceQuery,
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
pub use crate::execution::venues::parse_json_decimal;
pub use crate::execution::venues::okx::{parse_okx_balances, sign_okx_request};
pub use crate::execution::venues::vault::{
    CredentialVault, CredentialsStatusSnapshot, ExchangeCredentials, SubAccountCredential,
    UpdateCredentialsPayload,
};

const HTTP_ORDER_TIMEOUT_MS: u64 = 3_500;
const HTTP_TCP_KEEPALIVE_SECS: u64 = 30;
const HTTP_POOL_IDLE_SECS: u64 = 90;
const HTTP_PREWARM_INTERVAL_SECS: u64 = 20;
const SETTLED_MAKER_PRUNE_WATERMARK: usize = 1_024;
const SETTLED_MAKER_TTL_MS: i64 = 600_000;

/// 实盘多交易所统一执行器：通过开闭原则 `VenueRegistry` 动态路由六大交易所驱动插件，维护热连接池、私有实时流总线与单调累计成交幂等账本。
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
    /// 按规范化单号（`client_order_id` 优先）记录已落账的累计基础资产成交量，保留 `SETTLED_MAKER_TTL_MS` 严防任何 WS/REST 重复记账。
    settled_order_fills: Arc<DashMap<String, (Decimal, i64)>>,
    /// `exchange_order_id -> canonical_order_key` 双向别名表，确保私有 WS 推送与 REST 查单共享同一单调游标。
    order_id_aliases: Arc<DashMap<String, (String, i64)>>,
    /// `canonical_order_key -> (Side, timestamp_ms)` 方向缓存，供私有 WS `OrderUpdate` 增量入账识别买卖方向。
    order_sides: Arc<DashMap<String, (Side, i64)>>,
}

impl LiveRestExecutor {
    /// 构造带 `TCP_NODELAY`、热连接池与 6 所插件注册表的实盘执行器。
    pub fn new(
        config_mgr: ConfigManager,
        vault: CredentialVault,
        store: MarketStore,
        portfolio: AccountPortfolio,
    ) -> Self {
        let client = Client::builder()
            .tcp_nodelay(true)
            .tcp_keepalive(Duration::from_secs(HTTP_TCP_KEEPALIVE_SECS))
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
            settled_order_fills: Arc::new(DashMap::new()),
            order_id_aliases: Arc::new(DashMap::new()),
            order_sides: Arc::new(DashMap::new()),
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

    /// 返回开闭原则交易所驱动注册表引用（支持运行期查询驱动能力或注册新所驱动）。
    pub fn venue_registry(&self) -> &VenueRegistry {
        &self.registry
    }

    /// 返回私有实时账户 WebSocket 事件广播中心句柄。
    pub fn user_stream_hub(&self) -> &PrivateUserStreamHub {
        &self.user_stream_hub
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
            urls.push(format!("{}/api/v3/ping", ex.binance.spot_rest_url.trim_end_matches('/')));
            urls.push(format!("{}/fapi/v1/ping", ex.binance.perp_rest_url.trim_end_matches('/')));
        }
        if ex.okx.enabled {
            urls.push(format!("{}/api/v5/public/time", ex.okx.spot_rest_url.trim_end_matches('/')));
        }
        if ex.bybit.enabled {
            urls.push(format!("{}/v5/market/time", ex.bybit.spot_rest_url.trim_end_matches('/')));
        }
        if ex.astralx.enabled {
            urls.push(format!("{}/openapi/v1/ping", ex.astralx.spot_rest_url.trim_end_matches('/')));
        }
        if ex.hotcoin.enabled {
            urls.push(format!("{}/v1/common/timestamp", ex.hotcoin.spot_rest_url.trim_end_matches('/')));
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
                        Ok(ev) => {
                            exec.ingest_private_ws_event(&ev, None);
                            notifier.notify_waiters();
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                            warn!("Private user WS fill consumer lagged by {} events", skipped);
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
                    let _ = resp.bytes().await;
                }
            }));
        }
        for probe in probes {
            let _ = probe.await;
        }
    }

    /// 在实盘发单前对全拓扑委托（单腿量化、双腿同币对套利、异币对截面多空、三腿闭环）强制执行最小步长与 `min_notional` 门槛预检；
    /// 同币对双腿严格调用 `arb_types::realign_same_symbol_dual_leg_sizing` 唯一事实源，绝不抹平现货买腿基础币手续费 gross-up！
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
            opp.legs.iter_mut().zip(leg_constraints.into_iter())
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
        let spot_buy_fee_rate = if buy_leg.instrument == InstrumentType::Spot {
            if is_buy_maker {
                sys_cfg
                    .exchanges
                    .maker_fee_rate_for(buy_leg.exchange, &buy_leg.symbol, InstrumentType::Spot)
            } else {
                sys_cfg
                    .exchanges
                    .taker_fee_rate_for(buy_leg.exchange, &buy_leg.symbol, InstrumentType::Spot)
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

    /// 紧急撤销指定交易所与币对过滤范围内的全部实盘未结挂单（Kill-Switch `CancelAll` 逃生通道），返回已触发撤单数量。
    pub async fn cancel_all_open_orders(
        &self,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
    ) -> usize {
        execute_cancel_all_open_orders(self, exchange_filter, symbol_filter).await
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

    fn resolve_canonical_fill_key(
        &self,
        client_order_id: &str,
        exchange_order_id: &str,
        now_ms: i64,
    ) -> String {
        let resolved_cid = self.resolve_client_order_id_from_cloid(client_order_id);
        let cid = resolved_cid.trim();
        let oid = exchange_order_id.trim();
        if !cid.is_empty() {
            let key = cid.replace(['-', '_'], "");
            if !oid.is_empty() {
                self.order_id_aliases
                    .insert(oid.to_string(), (key.clone(), now_ms));
            }
            return key;
        }
        if !oid.is_empty() {
            if let Some(hit) = self.order_id_aliases.get(oid) {
                return hit.value().0.clone();
            }
            return oid.to_string();
        }
        "anon-order".to_string()
    }

    fn prune_settled_ledgers_if_needed(&self, now_ms: i64) {
        if self.settled_order_fills.len() >= SETTLED_MAKER_PRUNE_WATERMARK {
            self.settled_order_fills
                .retain(|_, (_, ts)| now_ms.saturating_sub(*ts) <= SETTLED_MAKER_TTL_MS);
        }
        if self.order_id_aliases.len() >= SETTLED_MAKER_PRUNE_WATERMARK {
            self.order_id_aliases
                .retain(|_, (_, ts)| now_ms.saturating_sub(*ts) <= SETTLED_MAKER_TTL_MS);
        }
        if self.order_sides.len() >= SETTLED_MAKER_PRUNE_WATERMARK {
            self.order_sides
                .retain(|_, (_, ts)| now_ms.saturating_sub(*ts) <= SETTLED_MAKER_TTL_MS);
        }
    }

    /// 在极端缺少交易所成交均价时按委托类型解析安全参考价（`PostOnly` 优先挂单限价；吃单优先实时对手盘 BBO）；若三者全缺则严格 Fail-Closed 返回 `None`，绝不伪造 `$1.00`。
    fn resolve_degraded_fill_price(&self, req: &OrderRequest, raw_fill_px: Decimal) -> Option<Decimal> {
        if raw_fill_px > Decimal::ZERO {
            return Some(raw_fill_px);
        }
        let book_px = self
            .store
            .get_book(req.exchange, &req.symbol, req.instrument)
            .and_then(|b| match req.side {
                Side::Buy => b.best_ask().map(|l| l.price).or_else(|| b.mid_price()),
                Side::Sell => b.best_bid().map(|l| l.price).or_else(|| b.mid_price()),
            })
            .filter(|p| *p > Decimal::ZERO);
        let limit_px = req.limit_price.filter(|p| *p > Decimal::ZERO);
        if req.order_type == OrderType::PostOnly {
            limit_px.or(book_px)
        } else {
            book_px.or(limit_px)
        }
    }

    /// 以单调递增游标对订单累计成交量执行幂等差额入账（兼容 `execute_order` / `query` / `cancel` / `reconcile` / 私有 WS 推送，绝不重复扣加）。
    ///
    /// 返回 `(total_fee_usd, total_fee_in_base_qty)`。
    fn settle_monotonic_order_fill(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
        cum_filled_qty: Decimal,
        raw_fill_px: Decimal,
    ) -> (Decimal, Decimal) {
        let sys_cfg = self.config_mgr.get_arc();
        let fee_rate = if req.order_type == OrderType::PostOnly {
            sys_cfg
                .exchanges
                .maker_fee_rate_for(req.exchange, &req.symbol, req.instrument)
        } else {
            sys_cfg
                .exchanges
                .taker_fee_rate_for(req.exchange, &req.symbol, req.instrument)
        };
        let Some(fill_px) = self.resolve_degraded_fill_price(req, raw_fill_px) else {
            warn!(
                exchange = %req.exchange,
                symbol = %req.symbol,
                order_id = %exchange_order_id,
                "成交均价、限价与实时盘口全部缺失，拒绝伪造 $1.00 价格入账，等待权威对账核实"
            );
            return (Decimal::ZERO, Decimal::ZERO);
        };
        let is_spot_buy = req.instrument == InstrumentType::Spot
            && req.side == Side::Buy
            && fee_rate > Decimal::ZERO;
        let total_notional_usd = self
            .store
            .quote_to_usd(&req.symbol, cum_filled_qty.max(Decimal::ZERO) * fill_px);
        let total_fee_usd = (total_notional_usd * fee_rate).round_dp(6);
        let total_fee_in_base = if is_spot_buy && cum_filled_qty > Decimal::ZERO {
            (cum_filled_qty * fee_rate).normalize()
        } else {
            Decimal::ZERO
        };

        if cum_filled_qty <= Decimal::ZERO {
            return (Decimal::ZERO, Decimal::ZERO);
        }

        let now_ms = Utc::now().timestamp_millis();
        let key = self.resolve_canonical_fill_key(&req.client_order_id, exchange_order_id, now_ms);
        self.order_sides.insert(key.clone(), (req.side, now_ms));
        let delta = {
            let mut entry = self
                .settled_order_fills
                .entry(key)
                .or_insert((Decimal::ZERO, now_ms));
            let d = (cum_filled_qty - entry.0).max(Decimal::ZERO);
            if d > Decimal::ZERO {
                entry.0 = cum_filled_qty;
                entry.1 = now_ms;
            }
            d
        };

        if delta > Decimal::ZERO {
            let delta_notional_usd = self.store.quote_to_usd(&req.symbol, delta * fill_px);
            let delta_fee_usd = (delta_notional_usd * fee_rate).round_dp(6);
            let delta_fee_in_base = if is_spot_buy {
                (delta * fee_rate).normalize()
            } else {
                Decimal::ZERO
            };
            let scoped_acc = self.vault.active_scoped_account_id(req.exchange);
            self.portfolio.apply_account_fill(
                scoped_acc.as_deref(),
                req.exchange,
                &req.symbol,
                req.instrument,
                req.side,
                delta,
                fill_px,
                delta_fee_usd,
                delta_fee_in_base,
            );
        }
        self.prune_settled_ledgers_if_needed(now_ms);
        (total_fee_usd, total_fee_in_base)
    }

    /// 消费私有账户 WebSocket 推送的 `OrderUpdate` 事件并按同一单调游标幂等入账（彻底杜绝与 REST 回执重复记账）。
    pub fn ingest_private_ws_event(
        &self,
        event: &PrivateUserStreamEvent,
        fallback_side: Option<Side>,
    ) {
        let PrivateUserStreamEvent::OrderUpdate {
            account_id,
            exchange,
            symbol,
            instrument,
            client_order_id,
            exchange_order_id,
            filled_qty,
            avg_fill_price,
            fee_usd,
            ..
        } = event
        else {
            return;
        };
        if *filled_qty <= Decimal::ZERO {
            return;
        }
        let now_ms = Utc::now().timestamp_millis();
        let key = self.resolve_canonical_fill_key(client_order_id, exchange_order_id, now_ms);
        let Some(side) = self
            .order_sides
            .get(&key)
            .map(|e| e.value().0)
            .or(fallback_side)
        else {
            return;
        };
        let delta = {
            let mut entry = self
                .settled_order_fills
                .entry(key)
                .or_insert((Decimal::ZERO, now_ms));
            let d = (*filled_qty - entry.0).max(Decimal::ZERO);
            if d > Decimal::ZERO {
                entry.0 = *filled_qty;
                entry.1 = now_ms;
            }
            d
        };
        if delta > Decimal::ZERO {
            let fee_rate = self
                .config_mgr
                .get_arc()
                .exchanges
                .taker_fee_rate_for(*exchange, symbol, *instrument);
            let effective_fee_usd = if *fee_usd > Decimal::ZERO {
                *fee_usd
            } else {
                let delta_notional_usd = self.store.quote_to_usd(symbol, delta * *avg_fill_price);
                (delta_notional_usd * fee_rate).round_dp(6)
            };
            let delta_fee_in_base = if *instrument == InstrumentType::Spot
                && side == Side::Buy
                && fee_rate > Decimal::ZERO
            {
                (delta * fee_rate).normalize()
            } else {
                Decimal::ZERO
            };
            let acc_opt = (!account_id.trim().is_empty()).then_some(account_id.as_str());
            self.portfolio.apply_account_fill(
                acc_opt,
                *exchange,
                symbol,
                *instrument,
                side,
                delta,
                *avg_fill_price,
                effective_fee_usd,
                delta_fee_in_base,
            );
        }
        self.prune_settled_ledgers_if_needed(now_ms);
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
        let pre_key = self.resolve_canonical_fill_key(&req.client_order_id, "", pre_now_ms);
        self.order_sides.insert(pre_key, (req.side, pre_now_ms));
        let outcome = self.dispatch_venue_place(&sys_cfg, &req).await;
        let latency_us = start.elapsed().as_micros() as u64;

        match outcome {
            Ok(fill) => {
                let order_id = fill.exchange_order_id;
                let filled_qty = fill.filled_qty;
                let raw_avg_px = fill.avg_fill_price;
                // 非 PostOnly 的吃单（Market / IocLimit）若确认终态零成交，必须标记为失败零敞口，严禁伪装成 success=true！
                if req.order_type != OrderType::PostOnly && filled_qty <= Decimal::ZERO {
                    return LegExecutionResult {
                        leg_index,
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
                let (fee_usd, fee_in_base_qty) =
                    self.settle_monotonic_order_fill(&req, &order_id, filled_qty, fill_px);

                let now_ms = Utc::now().timestamp_millis();
                let quote_to_usd_fx = self
                    .store
                    .try_venue_quote_to_usdt_rate_at(req.exchange, &req.symbol, now_ms)
                    .filter(|r| *r > Decimal::ZERO);
                if filled_qty > Decimal::ZERO && quote_to_usd_fx.is_none() {
                    tracing::error!(
                        exchange = %req.exchange,
                        symbol = %req.symbol,
                        filled_qty = %filled_qty,
                        "Fail-closed: live filled leg missing verified quote_to_usd_fx; canonical round-trip will be quarantined as Ambiguous"
                    );
                }
                let authoritative_fee_usd = self.store.resolve_reported_fee_usd(
                    crate::market::store::ReportedFillFeeInput {
                        exchange: req.exchange,
                        symbol: &req.symbol,
                        filled_qty,
                        avg_fill_price: fill_px,
                        reported_fee: fill.reported_fee,
                        reported_fee_asset: fill.reported_fee_asset.as_deref(),
                        now_ms,
                    },
                );

                LegExecutionResult {
                    leg_index,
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
                    OrderDeliveryCertainty::RejectedZeroExposure
                };
                warn!(
                    "Live order failed on {} {} {:?} (certainty={:?}): {:#}",
                    req.exchange, req.symbol, req.side, certainty, place_err
                );
                LegExecutionResult {
                    leg_index,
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
        let _ = self.settle_monotonic_order_fill(
            req,
            &prog.exchange_order_id,
            prog.filled_qty,
            prog.avg_fill_price,
        );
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
        let _ = self.settle_monotonic_order_fill(
            req,
            &prog.exchange_order_id,
            prog.filled_qty,
            prog.avg_fill_price,
        );
        Some(prog)
    }

    async fn reconcile_ambiguous_order(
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
        let prog = driver.reconcile_by_client_id(&ctx, req, sent_at_ms).await.ok()?;
        let _ = self.settle_monotonic_order_fill(
            req,
            &prog.exchange_order_id,
            prog.filled_qty,
            prog.avg_fill_price,
        );
        Some(prog)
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
        };
        let pre_key = exec.resolve_canonical_fill_key(&req.client_order_id, "", 1_765_000_000_000);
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
    async fn dual_leg_spot_perp_align_preserves_spot_buy_fee_gross_up() {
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
    }
}
