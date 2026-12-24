//! 故障隔离的独立后台六所实仓账本、现货余额与上架目录对账守护服务（`arb-reconciler`）。
//!
//! 职责：通过 HKDF `ClusterPrincipalRole::Reconciler` 角色签名从管控面拉取待同步账户上下文，
//! 在独立操作系统进程内并发执行外部交易所 REST 账本、30 天增量结算与现货钱包轮询，并将对账结果推送回管控面，
//! 使 `:8080` 控制面租约心跳与 WebSocket 遥测流完全不受外部交易所慢速 REST 接口阻塞。

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use chrono::Utc;
use parking_lot::RwLock;
use reqwest::Client;
use serde::Serialize;
use serde_json::json;
use tokio::sync::watch;
use tracing::{info, warn};

use arb_ledger::{
    ExchangeLedgerQuery, ExchangeLedgerStore, ReconcilerAccountPullPayload, ReconcilerReportAck,
    ReconcilerReportRequest, ReconcilerSyncTarget, ReconcilerTargetsResponse,
};
use arb_types::{
    decode_wire_v3_typed, encode_wire_v3_typed, sign_cluster_request_v2, ClusterPrincipalRole,
    ExchangeId, FeedSource, InstrumentType, OrderBookSnapshot, PriceLevel, WIRE_V3_MAGIC,
};
use arb_venues::execution::live::{fetch_exchange_account_fees_with_symbols, WalletBalanceQuery};
use arb_venues::market::store::MarketStore;

pub const RECONCILER_TARGETS_PATH: &str = "/api/v1/cluster/internal/reconciler/targets";
pub const RECONCILER_REPORT_PATH: &str = "/api/v1/cluster/internal/reconciler/report";
pub const RECONCILER_WIRE_V3_CONTENT_TYPE: &str = "application/x-arbitrageos-wire-v3";
const DEFAULT_DEV_CLUSTER_SECRET: &str = "arb-cluster-hmac-v3-default";
const HTTP_CONNECT_TIMEOUT_SECS: u64 = 5;
const CONTROL_HTTP_TIMEOUT_MS: u64 = 12_000;
const VENUE_HTTP_TIMEOUT_MS: u64 = 8_000;
const HOURLY_CATALOG_TICKS: u64 = 180;

/// 严格解码 `AW3\x01` Wire v3 二进制帧（物理移除任何明文 JSON 降级旁路，头魔数或 CRC-32C 失配直接报错阻断）。
pub fn decode_strict_reconciler_wire_v3<T: serde::de::DeserializeOwned>(
    frame: &[u8],
) -> Result<(u64, T)> {
    if frame.len() < WIRE_V3_MAGIC.len() || frame[..4] != WIRE_V3_MAGIC {
        anyhow::bail!(
            "Strict AW3\\x01 Wire v3 frame validation failed: non-AW3 binary magic (plaintext JSON downgrade is prohibited)"
        );
    }
    let decoded = decode_wire_v3_typed::<T>(frame).ok_or_else(|| {
        anyhow!("Strict AW3\\x01 Wire v3 frame validation failed: CRC-32C or payload decode error")
    })?;
    Ok((decoded.seq_id, decoded.payload))
}

/// 将任意强类型载荷编码为 `AW3\x01` Wire v3 二进制帧（Snappy + CRC-32C + `seq_id`）。
pub fn encode_strict_reconciler_wire_v3<T: serde::Serialize>(
    seq_id: u64,
    payload: &T,
) -> Result<Vec<u8>> {
    encode_wire_v3_typed(payload, seq_id, 0, Utc::now().timestamp_millis())
        .map_err(|e| anyhow!("AW3\\x01 Wire v3 frame encode failed: {e}"))
}

/// 独立对账守护进程运行配置。
#[derive(Debug, Clone)]
pub struct ReconcilerConfig {
    pub reconciler_id: String,
    pub control_url: String,
    pub cluster_secret: String,
    pub poll_interval_secs: u64,
}

impl ReconcilerConfig {
    /// 从环境变量加载集群主密钥并规范化控制面基础 URL。
    pub fn from_args(
        reconciler_id: String,
        control_url: String,
        poll_interval_secs: u64,
    ) -> Self {
        let cluster_secret = std::env::var("ARB_CLUSTER_SECRET")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_DEV_CLUSTER_SECRET.to_string());
        Self {
            reconciler_id,
            control_url: control_url.trim_end_matches('/').to_string(),
            cluster_secret,
            poll_interval_secs: poll_interval_secs.clamp(5, 3600),
        }
    }

    /// 判断当前是否仍在使用本地开发默认集群密钥。
    pub fn is_using_default_cluster_secret(&self) -> bool {
        self.cluster_secret == DEFAULT_DEV_CLUSTER_SECRET
    }
}

/// 对账守护进程运行时健康、实时标记价 `MarketStore` 与 Prometheus 指标状态。
#[derive(Clone)]
pub struct ReconcilerDaemonState {
    pub config: ReconcilerConfig,
    control_http: Client,
    venue_http: Client,
    market_store: MarketStore,
    wire_seq_id: Arc<AtomicU64>,
    cycles_completed: Arc<AtomicU64>,
    cycles_failed: Arc<AtomicU64>,
    accounts_reconciled: Arc<AtomicU64>,
    last_success_ms: Arc<AtomicI64>,
    last_error: Arc<RwLock<Option<String>>>,
}

/// 对外 `/api/health` 返回的只读健康快照。
#[derive(Debug, Clone, Serialize)]
pub struct ReconcilerHealthSnapshot {
    pub ok: bool,
    pub service: &'static str,
    pub reconciler_id: String,
    pub control_url: String,
    pub cycles_completed: u64,
    pub cycles_failed: u64,
    pub accounts_reconciled: u64,
    pub last_success_ms: i64,
    pub last_error: Option<String>,
}

impl ReconcilerDaemonState {
    /// 初始化控制面与交易所双隔离 HTTP 连接池（显式配置 5s 连接超时 + 请求总超时）及实时标记价 `MarketStore`。
    pub fn new(config: ReconcilerConfig) -> Result<Self> {
        let control_http = Client::builder()
            .connect_timeout(Duration::from_secs(HTTP_CONNECT_TIMEOUT_SECS))
            .timeout(Duration::from_millis(CONTROL_HTTP_TIMEOUT_MS))
            .build()
            .context("Failed to build control-plane HTTP client")?;
        let venue_http = Client::builder()
            .connect_timeout(Duration::from_secs(HTTP_CONNECT_TIMEOUT_SECS))
            .timeout(Duration::from_millis(VENUE_HTTP_TIMEOUT_MS))
            .build()
            .context("Failed to build venue reconciliation HTTP client")?;
        Ok(Self {
            config,
            control_http,
            venue_http,
            market_store: MarketStore::new(),
            wire_seq_id: Arc::new(AtomicU64::new(1)),
            cycles_completed: Arc::new(AtomicU64::new(0)),
            cycles_failed: Arc::new(AtomicU64::new(0)),
            accounts_reconciled: Arc::new(AtomicU64::new(0)),
            last_success_ms: Arc::new(AtomicI64::new(0)),
            last_error: Arc::<RwLock<Option<String>>>::default(),
        })
    }

    /// 返回对账进程挂载的实时标记价 `MarketStore`（供非稳定币手续费 USD 折算与测试注入使用）。
    pub fn market_store(&self) -> &MarketStore {
        &self.market_store
    }

    /// 刷新主流与目标非稳定币（`BNB`、`BTC`、`ETH`、`SOL` 等）公开标记价至本地 `MarketStore`，供 `arb-ledger` 精确折算手续费。
    async fn refresh_reference_mark_prices(&self, targets: &[ReconcilerSyncTarget]) {
        if let Ok(resp) = self
            .venue_http
            .get("https://api.binance.com/api/v3/ticker/bookTicker")
            .send()
            .await
        {
            if resp.status().is_success() {
                if let Ok(rows) = resp.json::<Vec<serde_json::Value>>().await {
                    let mut wanted: std::collections::HashSet<String> = ["BNB", "BTC", "ETH", "SOL"]
                        .into_iter()
                        .map(|a| format!("{a}USDT"))
                        .collect();
                    for t in targets {
                        for sym in &t.hint_symbols {
                            if let Some((base, _)) = sym.split_once('/') {
                                wanted.insert(format!("{}USDT", base.trim().to_uppercase()));
                            }
                        }
                        for asset in &t.spot_assets {
                            let up = asset.trim().to_uppercase();
                            if !matches!(up.as_str(), "USDT" | "USDC" | "FDUSD" | "BUSD" | "USD") {
                                wanted.insert(format!("{up}USDT"));
                            }
                        }
                    }
                    let now_ms = Utc::now().timestamp_millis();
                    for item in rows {
                        let Some(raw_sym) = item.get("symbol").and_then(|v| v.as_str()) else {
                            continue;
                        };
                        if !wanted.contains(raw_sym) {
                            continue;
                        }
                        let Some(base) = raw_sym.strip_suffix("USDT") else {
                            continue;
                        };
                        let bid = item
                            .get("bidPrice")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<rust_decimal::Decimal>().ok())
                            .unwrap_or_default();
                        let raw_ask = item
                            .get("askPrice")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<rust_decimal::Decimal>().ok())
                            .unwrap_or_default();
                        let ask = if raw_ask > bid {
                            raw_ask
                        } else {
                            bid * rust_decimal::Decimal::new(10001, 4)
                        };
                        if bid > rust_decimal::Decimal::ZERO && ask > bid {
                            self.market_store.update_book(OrderBookSnapshot {
                                exchange: ExchangeId::Binance,
                                symbol: format!("{base}/USDT"),
                                instrument: InstrumentType::Spot,
                                bids: vec![PriceLevel {
                                    price: bid,
                                    quantity: rust_decimal::Decimal::ONE,
                                }],
                                asks: vec![PriceLevel {
                                    price: ask,
                                    quantity: rust_decimal::Decimal::ONE,
                                }],
                                timestamp_ms: now_ms,
                                sequence: 1,
                                source: FeedSource::RestFallback,
                            });
                        }
                    }
                }
            }
        }
    }

    /// 采集当前守护进程健康快照。
    pub fn health_snapshot(&self) -> ReconcilerHealthSnapshot {
        let last_err = self.last_error.read().clone();
        ReconcilerHealthSnapshot {
            ok: last_err.is_none(),
            service: "arb-reconciler",
            reconciler_id: self.config.reconciler_id.clone(),
            control_url: self.config.control_url.clone(),
            cycles_completed: self.cycles_completed.load(Ordering::Relaxed),
            cycles_failed: self.cycles_failed.load(Ordering::Relaxed),
            accounts_reconciled: self.accounts_reconciled.load(Ordering::Relaxed),
            last_success_ms: self.last_success_ms.load(Ordering::Relaxed),
            last_error: last_err,
        }
    }

    /// 导出 OpenMetrics / Prometheus 格式监控指标。
    pub fn export_prometheus_metrics(&self) -> String {
        let snap = self.health_snapshot();
        format!(
            "# HELP arb_reconciler_cycles_completed_total Total successful reconciliation cycles\n\
             # TYPE arb_reconciler_cycles_completed_total counter\n\
             arb_reconciler_cycles_completed_total{{reconciler_id=\"{id}\"}} {ok_cnt}\n\
             # HELP arb_reconciler_cycles_failed_total Total failed reconciliation cycles\n\
             # TYPE arb_reconciler_cycles_failed_total counter\n\
             arb_reconciler_cycles_failed_total{{reconciler_id=\"{id}\"}} {err_cnt}\n\
             # HELP arb_reconciler_accounts_reconciled_total Total exchange accounts reconciled\n\
             # TYPE arb_reconciler_accounts_reconciled_total counter\n\
             arb_reconciler_accounts_reconciled_total{{reconciler_id=\"{id}\"}} {acc_cnt}\n\
             # HELP arb_reconciler_last_success_timestamp_ms Epoch ms of latest successful report\n\
             # TYPE arb_reconciler_last_success_timestamp_ms gauge\n\
             arb_reconciler_last_success_timestamp_ms{{reconciler_id=\"{id}\"}} {last_ms}\n",
            id = snap.reconciler_id,
            ok_cnt = snap.cycles_completed,
            err_cnt = snap.cycles_failed,
            acc_cnt = snap.accounts_reconciled,
            last_ms = snap.last_success_ms,
        )
    }

    /// 执行单轮「拉取待同步目标 -> 刷新实时标记价 -> 并发轮询六所账本与余额 -> 签名上报管控面」完整闭环。
    pub async fn run_single_cycle(&self, force_catalog_sync: bool) -> Result<ReconcilerReportAck> {
        let targets_resp = self.fetch_reconciler_targets().await?;
        if !targets_resp.targets.is_empty() {
            self.refresh_reference_mark_prices(&targets_resp.targets)
                .await;
        }
        let pulls = self
            .pull_all_target_accounts(&targets_resp.targets, &targets_resp.settlement_scope)
            .await;

        let report = ReconcilerReportRequest {
            reconciler_id: self.config.reconciler_id.clone(),
            reported_at_ms: Utc::now().timestamp_millis(),
            active_account_ids: targets_resp.active_account_ids,
            settlement_scope: targets_resp.settlement_scope,
            accounts: pulls,
            trigger_catalog_sync: force_catalog_sync || targets_resp.catalog_sync_due,
        };
        let ack = self.push_reconciler_report(&report).await?;
        self.cycles_completed.fetch_add(1, Ordering::Relaxed);
        self.accounts_reconciled
            .fetch_add(ack.ingested_accounts as u64, Ordering::Relaxed);
        self.last_success_ms
            .store(ack.server_time_ms, Ordering::Relaxed);
        *self.last_error.write() = None;
        Ok(ack)
    }

    /// 启动后台定时对账循环任务，在收到退出信号时优雅终止。
    pub fn spawn_reconcile_loop(&self, mut shutdown: watch::Receiver<bool>) -> tokio::task::JoinHandle<()> {
        let state = self.clone();
        tokio::spawn(async move {
            let mut ticker =
                tokio::time::interval(Duration::from_secs(state.config.poll_interval_secs));
            let mut tick_idx = 0u64;
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        tick_idx += 1;
                        let hourly_due = tick_idx == 1 || tick_idx.is_multiple_of(HOURLY_CATALOG_TICKS);
                        if let Err(err) = state.run_single_cycle(hourly_due).await {
                            state.cycles_failed.fetch_add(1, Ordering::Relaxed);
                            let msg = format!("{:#}", err);
                            warn!(error = %msg, "本轮跨所账本对账同步失败");
                            *state.last_error.write() = Some(msg);
                        } else if tick_idx == 1 {
                            info!("首轮跨所实仓账本与钱包余额对账上报完成");
                        }
                    }
                }
            }
        })
    }

    async fn fetch_reconciler_targets(&self) -> Result<ReconcilerTargetsResponse> {
        let now_ms = Utc::now().timestamp_millis();
        let signed = sign_cluster_request_v2(
            &self.config.cluster_secret,
            ClusterPrincipalRole::Reconciler,
            &self.config.reconciler_id,
            now_ms,
            "GET",
            RECONCILER_TARGETS_PATH,
            b"",
        )
        .map_err(|e| anyhow!(e))?;

        let url = format!("{}{}", self.config.control_url, RECONCILER_TARGETS_PATH);
        let mut req = self
            .control_http
            .get(&url)
            .header(header::ACCEPT, RECONCILER_WIRE_V3_CONTENT_TYPE);
        for (k, v) in signed.as_header_pairs() {
            req = req.header(k, v);
        }
        let resp = req
            .send()
            .await
            .context("GET reconciler targets transport error")?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            anyhow::bail!("GET reconciler targets HTTP {}: {}", status, text);
        }
        let raw_bytes = resp
            .bytes()
            .await
            .context("Failed to read ReconcilerTargetsResponse body")?;
        let (_seq, decoded) = decode_strict_reconciler_wire_v3(&raw_bytes)?;
        Ok(decoded)
    }

    async fn pull_all_target_accounts(
        &self,
        targets: &[ReconcilerSyncTarget],
        scope: &arb_ledger::Scope,
    ) -> Vec<ReconcilerAccountPullPayload> {
        // 严格限制并发对账请求水位（全局 <= 3 并发 + 单所串行 120ms 间隔），严防与同机实盘 arb-worker 争抢公网 IP 限频权重诱发 HTTP 418 封禁！
        let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(3));
        let mut handles = Vec::with_capacity(targets.len());
        for (idx, target) in targets.iter().cloned().enumerate() {
            let sem_cl = std::sync::Arc::clone(&sem);
            let client = self.venue_http.clone();
            let market_store = self.market_store.clone();
            let scope_cl = scope.clone();
            let secret = self.config.cluster_secret.clone();
            let rec_id = self.config.reconciler_id.clone();
            handles.push(tokio::spawn(async move {
                let _permit = sem_cl.acquire_owned().await;
                if idx > 0 {
                    tokio::time::sleep(Duration::from_millis(120)).await;
                }
                pull_single_target_account(
                    &client,
                    &market_store,
                    &target,
                    &scope_cl,
                    &secret,
                    &rec_id,
                )
                .await
            }));
        }
        let mut results = Vec::with_capacity(handles.len());
        for h in handles {
            if let Ok(payload) = h.await {
                results.push(payload);
            }
        }
        results
    }

    async fn push_reconciler_report(
        &self,
        report: &ReconcilerReportRequest,
    ) -> Result<ReconcilerReportAck> {
        let seq = self.wire_seq_id.fetch_add(1, Ordering::Relaxed);
        let body = encode_strict_reconciler_wire_v3(seq, report)
            .context("Failed to encode ReconcilerReportRequest as AW3\\x01 Wire v3")?;
        let now_ms = Utc::now().timestamp_millis();
        let signed = sign_cluster_request_v2(
            &self.config.cluster_secret,
            ClusterPrincipalRole::Reconciler,
            &self.config.reconciler_id,
            now_ms,
            "POST",
            RECONCILER_REPORT_PATH,
            &body,
        )
        .map_err(|e| anyhow!(e))?;

        let url = format!("{}{}", self.config.control_url, RECONCILER_REPORT_PATH);
        let mut req = self
            .control_http
            .post(&url)
            .header(header::CONTENT_TYPE, RECONCILER_WIRE_V3_CONTENT_TYPE)
            .header(header::ACCEPT, RECONCILER_WIRE_V3_CONTENT_TYPE)
            .body(body);
        for (k, v) in signed.as_header_pairs() {
            req = req.header(k, v);
        }
        let resp = req
            .send()
            .await
            .context("POST reconciler report transport error")?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            anyhow::bail!("POST reconciler report HTTP {}: {}", status, text);
        }
        let raw_bytes = resp
            .bytes()
            .await
            .context("Failed to read ReconcilerReportAck body")?;
        let (_ack_seq, decoded) = decode_strict_reconciler_wire_v3(&raw_bytes)?;
        Ok(decoded)
    }
}

/// 并发拉取单个交易所账户的现货钱包余额、实盘委托/成交/永续仓位与增量已实现损益流水（注入 `MarketStore` 精确折算非稳定币手续费）。
async fn pull_single_target_account(
    client: &Client,
    market_store: &MarketStore,
    target: &ReconcilerSyncTarget,
    scope: &arb_ledger::Scope,
    cluster_secret: &str,
    reconciler_id: &str,
) -> ReconcilerAccountPullPayload {
    let opened_secret = match arb_types::open_cluster_secret_v2(
        cluster_secret,
        ClusterPrincipalRole::Reconciler,
        reconciler_id,
        &target.api_secret,
    ) {
        Ok(s) => s,
        Err(err) => {
            return ReconcilerAccountPullPayload {
                pull: arb_ledger::AccountLedgerPullResult {
                    account_id: target.account_id.clone(),
                    exchange: target.exchange,
                    synced_at_ms: Utc::now().timestamp_millis(),
                    sync_ok: false,
                    error_message: Some(format!("Credential envelope open failed: {}", err)),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    positions: Vec::new(),
                    orders: Vec::new(),
                    trades: Vec::new(),
                },
                settlement: None,
                spot_balances: None,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                detected_fees: None,
            };
        }
    };
    let opened_passphrase = match arb_types::open_cluster_secret_v2(
        cluster_secret,
        ClusterPrincipalRole::Reconciler,
        reconciler_id,
        &target.passphrase,
    ) {
        Ok(p) => p,
        Err(err) => {
            return ReconcilerAccountPullPayload {
                pull: arb_ledger::AccountLedgerPullResult {
                    account_id: target.account_id.clone(),
                    exchange: target.exchange,
                    synced_at_ms: Utc::now().timestamp_millis(),
                    sync_ok: false,
                    error_message: Some(format!("Passphrase envelope open failed: {}", err)),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_initial_margin_usd: None,
                    positions: Vec::new(),
                    orders: Vec::new(),
                    trades: Vec::new(),
                },
                settlement: None,
                spot_balances: None,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                detected_fees: None,
            };
        }
    };
    let wallet = WalletBalanceQuery {
        exchange: target.exchange,
        is_testnet: target.is_testnet,
        api_key: &target.api_key,
        api_secret: &opened_secret,
        passphrase: &opened_passphrase,
        clock_offset_ms: target.clock_offset_ms,
    };
    let query = ExchangeLedgerQuery {
        account_id: &target.account_id,
        wallet: WalletBalanceQuery {
            exchange: target.exchange,
            is_testnet: target.is_testnet,
            api_key: &target.api_key,
            api_secret: &opened_secret,
            passphrase: &opened_passphrase,
            clock_offset_ms: target.clock_offset_ms,
        },
        hint_symbols: &target.hint_symbols,
        spot_assets: &target.spot_assets,
    };
    let local_store =
        ExchangeLedgerStore::new_with_backend(None).with_market_store(market_store.clone());
    if let Some(prev) = target.previous_settlement.clone() {
        local_store.ingest_with_settlement(
            arb_ledger::AccountLedgerPullResult {
                account_id: target.account_id.clone(),
                exchange: target.exchange,
                synced_at_ms: Utc::now().timestamp_millis(),
                sync_ok: true,
                error_message: None,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                positions: Vec::new(),
                orders: Vec::new(),
                trades: Vec::new(),
            },
            Some(prev),
        );
    }
    let (_, bal_res, detected_fees) = tokio::join!(
        local_store.sync_account(client, &query, scope),
        arb_venues::execution::live::fetch_exchange_wallet_balance_breakdown(client, &wallet),
        async {
            if target.fee_sync_due {
                fetch_exchange_account_fees_with_symbols(client, &wallet, &target.hint_symbols).await
            } else {
                None
            }
        },
    );
    let snap = local_store.snapshot(usize::MAX, usize::MAX);
    let status = snap
        .account_statuses
        .into_iter()
        .find(|s| s.account_id == target.account_id);
    for pos in &snap.positions {
        if pos.mark_price > rust_decimal::Decimal::ZERO {
            let pos_ts = pos.updated_at_ms.max(1);
            let half_bps = pos.mark_price * rust_decimal::Decimal::new(5, 5);
            let bid_px = (pos.mark_price - half_bps).max(rust_decimal::Decimal::new(1, 8));
            let ask_px = pos.mark_price + half_bps.max(rust_decimal::Decimal::new(1, 8));
            market_store.update_book(OrderBookSnapshot {
                exchange: pos.exchange,
                symbol: pos.symbol.clone(),
                instrument: pos.instrument,
                bids: vec![PriceLevel {
                    price: bid_px,
                    quantity: rust_decimal::Decimal::ONE,
                }],
                asks: vec![PriceLevel {
                    price: ask_px,
                    quantity: rust_decimal::Decimal::ONE,
                }],
                timestamp_ms: pos_ts,
                sequence: 1,
                source: FeedSource::RestFallback,
            });
        }
    }
    let (spot_balances, perp_wallet_balance_usd, perp_equity_usd, perp_initial_margin_usd) =
        match bal_res {
            Ok(bd) => (
                Some(bd.spot_wallet_balances),
                bd.perp_wallet_balance_usd
                    .or_else(|| status.as_ref().and_then(|s| s.perp_wallet_balance_usd)),
                bd.perp_equity_usd
                    .or_else(|| status.as_ref().and_then(|s| s.perp_equity_usd)),
                bd.perp_initial_margin_usd
                    .or_else(|| status.as_ref().and_then(|s| s.perp_initial_margin_usd)),
            ),
            Err(err) => {
                let safe_err = if let Some(req_err) = err.downcast_ref::<reqwest::Error>() {
                    req_err.clone_without_url_message()
                } else {
                    "wallet balance pull error".to_string()
                };
                warn!(
                    account_id = %target.account_id,
                    exchange = %target.exchange,
                    reason = %safe_err,
                    "对账进程拉取现货钱包余额失败（保留上轮水合余额，不置零）"
                );
                (
                    None,
                    status.as_ref().and_then(|s| s.perp_wallet_balance_usd),
                    status.as_ref().and_then(|s| s.perp_equity_usd),
                    status.as_ref().and_then(|s| s.perp_initial_margin_usd),
                )
            }
        };
    let pull = arb_ledger::AccountLedgerPullResult {
        account_id: target.account_id.clone(),
        exchange: target.exchange,
        synced_at_ms: status
            .as_ref()
            .map_or_else(|| Utc::now().timestamp_millis(), |s| s.last_synced_at_ms),
        sync_ok: status.as_ref().is_some_and(|s| s.sync_ok),
        error_message: status.and_then(|s| s.error_message),
        perp_wallet_balance_usd,
        perp_equity_usd,
        perp_initial_margin_usd,
        positions: snap.positions,
        orders: snap.orders,
        trades: snap.trades,
    };
    let settlement = local_store.account_settlement(&target.account_id);
    ReconcilerAccountPullPayload {
        pull,
        settlement,
        spot_balances,
        perp_wallet_balance_usd,
        perp_equity_usd,
        perp_initial_margin_usd,
        detected_fees,
    }
}

trait RedactedReqwestErrorExt {
    fn clone_without_url_message(&self) -> String;
}

impl RedactedReqwestErrorExt for reqwest::Error {
    fn clone_without_url_message(&self) -> String {
        format!("status={:?}, timeout={}, connect={}", self.status(), self.is_timeout(), self.is_connect())
    }
}

/// 构建 `arb-reconciler` 本地健康探针与 Prometheus 指标路由（默认监听 `:9092`）。
pub fn build_reconciler_router(state: ReconcilerDaemonState) -> Router {
    Router::new()
        .route("/", get(reconciler_discovery))
        .route("/api/health", get(reconciler_health))
        .route("/metrics", get(reconciler_metrics))
        .with_state(state)
}

async fn reconciler_discovery(State(state): State<ReconcilerDaemonState>) -> impl IntoResponse {
    Json(json!({
        "service": "arb-reconciler",
        "role": "reconciler",
        "reconciler_id": state.config.reconciler_id,
        "endpoints": ["/api/health", "/metrics"]
    }))
}

async fn reconciler_health(State(state): State<ReconcilerDaemonState>) -> impl IntoResponse {
    Json(state.health_snapshot())
}

async fn reconciler_metrics(State(state): State<ReconcilerDaemonState>) -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        state.export_prometheus_metrics(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arb_types::{verify_cluster_request_v2, ClusterInboundHeaderView, ClusterNonceTracker};

    #[test]
    fn reconciler_role_subkey_is_cryptographically_isolated_from_worker_and_desk() {
        let secret = "unit-test-reconciler-cluster-secret-2026";
        let now_ms = 1_780_000_000_000i64;
        let signed = sign_cluster_request_v2(
            secret,
            ClusterPrincipalRole::Reconciler,
            "reconciler-sg-01",
            now_ms,
            "GET",
            RECONCILER_TARGETS_PATH,
            b"",
        )
        .expect("sign v2");

        let view = ClusterInboundHeaderView {
            version: Some(signed.version),
            principal: Some(&signed.principal),
            timestamp: Some(&signed.timestamp_ms),
            nonce: Some(&signed.nonce_hex),
            body_sha256: Some(&signed.body_sha256_hex),
            signature: Some(&signed.signature_hex),
            legacy_cleartext_token: None,
        };

        let mut tracker = ClusterNonceTracker::default();
        assert!(verify_cluster_request_v2(
            secret,
            ClusterPrincipalRole::Worker,
            view,
            "GET",
            RECONCILER_TARGETS_PATH,
            Some(b""),
            now_ms,
            Some(&mut tracker),
        )
        .is_err());

        assert!(verify_cluster_request_v2(
            secret,
            ClusterPrincipalRole::Desk,
            view,
            "GET",
            RECONCILER_TARGETS_PATH,
            Some(b""),
            now_ms,
            Some(&mut tracker),
        )
        .is_err());

        let verified_id = verify_cluster_request_v2(
            secret,
            ClusterPrincipalRole::Reconciler,
            view,
            "GET",
            RECONCILER_TARGETS_PATH,
            Some(b""),
            now_ms,
            Some(&mut tracker),
        )
        .expect("reconciler role verifies");
        assert_eq!(verified_id, "reconciler-sg-01");
    }

    #[test]
    fn strict_wire_v3_rejects_plaintext_json_and_market_store_values_non_stable_fee_assets() {
        use rust_decimal::Decimal;

        // 1. 明文 JSON 降级帧必须被严格阻断，仅合法 `AW3\x01` + CRC-32C 二进制帧允许通过
        assert!(
            decode_strict_reconciler_wire_v3::<serde_json::Value>(br#"{"ok":true}"#).is_err(),
            "plaintext JSON must be rejected on strict AW3\\x01 cluster sync channel"
        );
        let ack = ReconcilerReportAck {
            ok: true,
            ingested_accounts: 3,
            open_positions_count: 2,
            server_time_ms: 1_780_000_000_000,
        };
        let mut encoded = encode_strict_reconciler_wire_v3(17, &ack).expect("encode wire v3");
        assert_eq!(&encoded[..4], &WIRE_V3_MAGIC);
        let (seq, decoded): (u64, ReconcilerReportAck) =
            decode_strict_reconciler_wire_v3(&encoded).expect("decode wire v3");
        assert_eq!(seq, 17);
        assert_eq!(decoded.ingested_accounts, 3);

        let last_idx = encoded.len() - 1;
        encoded[last_idx] ^= 0x55;
        assert!(
            decode_strict_reconciler_wire_v3::<ReconcilerReportAck>(&encoded).is_err(),
            "corrupted CRC-32C payload must be rejected"
        );

        // 2. 注入 BNB/USDT 实时标记价后，`MarketStore` 可供账本精确折算非稳定币手续费
        let state = ReconcilerDaemonState::new(ReconcilerConfig {
            reconciler_id: "rec-test".into(),
            control_url: "http://127.0.0.1:8080".into(),
            cluster_secret: "test-secret".into(),
            poll_interval_secs: 15,
        })
        .expect("init daemon state");
        let fresh_ts = Utc::now().timestamp_millis();
        state.market_store().update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "BNB/USDT".into(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel {
                price: Decimal::from(599),
                quantity: Decimal::from(10),
            }],
            asks: vec![PriceLevel {
                price: Decimal::from(601),
                quantity: Decimal::from(10),
            }],
            timestamp_ms: fresh_ts,
            sequence: 1,
            source: FeedSource::RestFallback,
        });
        assert_eq!(
            state.market_store().estimate_usd_price("BNB"),
            Some(Decimal::from(600))
        );
    }
}
