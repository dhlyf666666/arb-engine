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
use arb_types::{sign_cluster_request_v2, ClusterPrincipalRole};
use arb_venues::execution::live::{
    fetch_exchange_account_fees_with_symbols, fetch_exchange_wallet_balances, WalletBalanceQuery,
};

pub const RECONCILER_TARGETS_PATH: &str = "/api/v1/cluster/internal/reconciler/targets";
pub const RECONCILER_REPORT_PATH: &str = "/api/v1/cluster/internal/reconciler/report";
const DEFAULT_DEV_CLUSTER_SECRET: &str = "arb-cluster-hmac-v3-default";
const CONTROL_HTTP_TIMEOUT_MS: u64 = 12_000;
const VENUE_HTTP_TIMEOUT_MS: u64 = 8_000;
const HOURLY_CATALOG_TICKS: u64 = 180;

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

/// 对账守护进程运行时健康与 Prometheus 指标状态。
#[derive(Clone)]
pub struct ReconcilerDaemonState {
    pub config: ReconcilerConfig,
    control_http: Client,
    venue_http: Client,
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
    /// 初始化控制面与交易所双隔离 HTTP 连接池状态。
    pub fn new(config: ReconcilerConfig) -> Result<Self> {
        let control_http = Client::builder()
            .timeout(Duration::from_millis(CONTROL_HTTP_TIMEOUT_MS))
            .build()
            .context("Failed to build control-plane HTTP client")?;
        let venue_http = Client::builder()
            .timeout(Duration::from_millis(VENUE_HTTP_TIMEOUT_MS))
            .build()
            .context("Failed to build venue reconciliation HTTP client")?;
        Ok(Self {
            config,
            control_http,
            venue_http,
            cycles_completed: Arc::new(AtomicU64::new(0)),
            cycles_failed: Arc::new(AtomicU64::new(0)),
            accounts_reconciled: Arc::new(AtomicU64::new(0)),
            last_success_ms: Arc::new(AtomicI64::new(0)),
            last_error: Arc::new(RwLock::new(None)),
        })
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

    /// 执行单轮「拉取待同步目标 -> 并发轮询六所账本与余额 -> 签名上报管控面」完整闭环。
    pub async fn run_single_cycle(&self, force_catalog_sync: bool) -> Result<ReconcilerReportAck> {
        let targets_resp = self.fetch_reconciler_targets().await?;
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
        let mut req = self.control_http.get(&url);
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
        resp.json::<ReconcilerTargetsResponse>()
            .await
            .context("Failed to decode ReconcilerTargetsResponse")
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
            let scope_cl = scope.clone();
            let secret = self.config.cluster_secret.clone();
            let rec_id = self.config.reconciler_id.clone();
            handles.push(tokio::spawn(async move {
                let _permit = sem_cl.acquire_owned().await;
                if idx > 0 {
                    tokio::time::sleep(Duration::from_millis(120)).await;
                }
                pull_single_target_account(&client, &target, &scope_cl, &secret, &rec_id).await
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
        let body = serde_json::to_vec(report).context("Failed to encode ReconcilerReportRequest")?;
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
            .header(header::CONTENT_TYPE, "application/json")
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
        resp.json::<ReconcilerReportAck>()
            .await
            .context("Failed to decode ReconcilerReportAck")
    }
}

/// 并发拉取单个交易所账户的现货钱包余额、实盘委托/成交/永续仓位与增量已实现损益流水（解封定向 `cseal:v2:` 密钥，绝不记录 URL 签名参数）。
async fn pull_single_target_account(
    client: &Client,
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
                    positions: Vec::new(),
                    orders: Vec::new(),
                    trades: Vec::new(),
                },
                settlement: None,
                spot_balances: None,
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
                    positions: Vec::new(),
                    orders: Vec::new(),
                    trades: Vec::new(),
                },
                settlement: None,
                spot_balances: None,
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
    let ((pull, settlement), bal_res, detected_fees) = tokio::join!(
        ExchangeLedgerStore::pull_account_with_settlement(
            client,
            &query,
            scope,
            target.previous_settlement.clone(),
        ),
        fetch_exchange_wallet_balances(client, &wallet),
        async {
            if target.fee_sync_due {
                fetch_exchange_account_fees_with_symbols(client, &wallet, &target.hint_symbols).await
            } else {
                None
            }
        },
    );
    let spot_balances = match bal_res {
        Ok(bal) => Some(bal),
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
            None
        }
    };
    ReconcilerAccountPullPayload {
        pull,
        settlement,
        spot_balances,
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
}
