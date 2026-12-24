//! 独立专用 OS 线程隔离 Tokio Runtime PostgreSQL 持久化内核（`arb-v7` 归一化强类型 Schema）：
//! 将 `PgPool` 执行器物理托管于独立 `arb-pg-authority-rt` 线程与隔离 Runtime，对外同时暴露 `oneshot` 原生异步接口与零 `block_on` 重入的安全同步桥接。

mod blotter_repo;
mod governance_repo;

use std::collections::{BTreeMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{QueryBuilder, Row};
use tokio::sync::mpsc;
use tracing::warn;

use crate::alerts::SystemAlert;
use crate::config::{mask_database_url, DatabaseConfig, DatabaseDriver};
use crate::persistence::{AuditEntry, ConfigVersionRecord, WalPersistenceOp};
use crate::positions::HedgedPosition;
use crate::types::{ArbitrageOpportunity, ExecutionReport};

pub const MS_PER_UTC_DAY: i64 = 86_400_000;
pub const OPPORTUNITY_RETENTION_DAYS: i64 = 14;
/// 进程常驻内存中已闭合历史项（已完结成交、已闭合对冲仓、已闭合 RoundTrip）的有界热缓存滑窗上限。
pub const HOT_CLOSED_HISTORY_CAP: usize = 4_096;
const PG_OPPORTUNITY_PRECREATE_FUTURE_DAYS: i64 = 3;
const CLOUD_QUERY_EXECUTION_TIMEOUT_SECS: u64 = 20;
const MAX_WAL_MULTI_ROW_CHUNK: usize = 250;
const ASYNC_MUTATION_CHANNEL_CAP: usize = 4_096;
const GOVERNANCE_WRITE_MAX_ATTEMPTS: usize = 3;

/// 乐观锁（CAS）版本号冲突错误（映射为 HTTP `409 Conflict`）。
#[derive(Debug, Clone, thiserror::Error)]
#[error("Optimistic lock conflict on {entity} '{id}': expected version {expected}, current version {actual}")]
pub struct OptimisticLockError {
    pub entity: &'static str,
    pub id: String,
    pub expected: u64,
    pub actual: u64,
}

/// 将毫秒级 UTC 时间戳映射为按日分区的整数天桶编号。
pub fn opportunity_utc_day_bucket(ts_ms: i64) -> i64 {
    ts_ms.div_euclid(MS_PER_UTC_DAY)
}

/// 生成指定 UTC 天桶对应的 PostgreSQL `arb_v7_opportunities` 子分区表名与建表 DDL。
pub fn format_pg_opportunity_partition_ddl(day_bucket: i64) -> (String, String) {
    let start_ms = day_bucket * MS_PER_UTC_DAY;
    let end_ms = (day_bucket + 1) * MS_PER_UTC_DAY;
    let table_name = if day_bucket >= 0 {
        let ymd = chrono::DateTime::from_timestamp_millis(start_ms)
            .map(|dt| dt.format("%Y%m%d").to_string())
            .unwrap_or_else(|| day_bucket.to_string());
        format!("arb_v7_opportunities_p{}", ymd)
    } else {
        format!("arb_v7_opportunities_pn{}", day_bucket.unsigned_abs())
    };
    let ddl = format!(
        "CREATE TABLE IF NOT EXISTS {} PARTITION OF arb_v7_opportunities FOR VALUES FROM ({}) TO ({})",
        table_name, start_ms, end_ms
    );
    (table_name, ddl)
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DatabaseTableCounts {
    pub rbac_users: u64,
    pub exchange_accounts: u64,
    pub routing_rules: u64,
    pub strategy_instances: u64,
    pub config_versions: u64,
    pub executions: u64,
    pub audit_logs: u64,
    #[serde(default)]
    pub opportunities: u64,
}

fn strip_inline_whitespace(raw: &str) -> String {
    raw.trim()
        .chars()
        .filter(|c| !matches!(c, '\r' | '\n' | '\t'))
        .collect()
}

fn is_loopback_url(raw: &str) -> bool {
    if let Ok(parsed) = url::Url::parse(raw) {
        if let Some(host) = parsed.host_str() {
            return matches!(
                host.to_lowercase().as_str(),
                "localhost" | "127.0.0.1" | "::1" | "[::1]"
            );
        }
    }
    raw.contains("127.0.0.1") || raw.contains("localhost")
}

/// 清洗云端 PostgreSQL 连接串（剥离 ORM 专属查询参数并为托管云域名补齐 `sslmode=require`）。
pub fn sanitize_postgres_url(raw: &str) -> String {
    let cleaned_ws = strip_inline_whitespace(raw);
    let Ok(mut parsed) = url::Url::parse(&cleaned_ws) else {
        return cleaned_ws;
    };
    let host_lc = parsed.host_str().unwrap_or_default().to_lowercase();
    let is_cloud_host = !host_lc.is_empty()
        && !matches!(host_lc.as_str(), "localhost" | "127.0.0.1" | "::1" | "[::1]");

    let mut kept_pairs: Vec<(String, String)> = Vec::new();
    let mut has_sslmode = false;
    for (k, v) in parsed.query_pairs() {
        let kl = k.to_lowercase();
        if matches!(
            kl.as_str(),
            "pgbouncer" | "connection_limit" | "pool_timeout" | "schema" | "channel_binding"
        ) {
            continue;
        }
        if kl == "sslmode" {
            has_sslmode = true;
        }
        kept_pairs.push((k.into_owned(), v.into_owned()));
    }
    if is_cloud_host && !has_sslmode {
        kept_pairs.push(("sslmode".to_string(), "require".to_string()));
    }
    parsed.set_query(None);
    if !kept_pairs.is_empty() {
        let mut qp = parsed.query_pairs_mut();
        for (k, v) in kept_pairs {
            qp.append_pair(&k, &v);
        }
    }
    parsed.to_string()
}

/// 保留纯字符串 DSN 清洗工具函数（兼容历史连接串规范校验单测）。
pub fn sanitize_mysql_url(raw: &str) -> String {
    let cleaned_ws = strip_inline_whitespace(raw);
    let Ok(mut parsed) = url::Url::parse(&cleaned_ws) else {
        return cleaned_ws;
    };
    let host_lc = parsed.host_str().unwrap_or_default().to_lowercase();
    let is_cloud_host = !host_lc.is_empty()
        && !matches!(host_lc.as_str(), "localhost" | "127.0.0.1" | "::1" | "[::1]");
    let mut kept_pairs: Vec<(String, String)> = Vec::new();
    let mut has_ssl = false;
    for (k, v) in parsed.query_pairs() {
        let kl = k.to_lowercase();
        if matches!(kl.as_str(), "connection_limit" | "pool_timeout") {
            continue;
        }
        if kl == "sslaccept" {
            has_ssl = true;
            let mapped = if v.eq_ignore_ascii_case("strict") {
                "VERIFY_IDENTITY".to_string()
            } else {
                "REQUIRED".to_string()
            };
            kept_pairs.push(("ssl-mode".to_string(), mapped));
            continue;
        }
        if kl == "ssl-mode" || kl == "sslmode" {
            has_ssl = true;
            kept_pairs.push(("ssl-mode".to_string(), v.into_owned()));
            continue;
        }
        kept_pairs.push((k.into_owned(), v.into_owned()));
    }
    if is_cloud_host && !has_ssl {
        kept_pairs.push(("ssl-mode".to_string(), "REQUIRED".to_string()));
    }
    parsed.set_query(None);
    if !kept_pairs.is_empty() {
        let mut qp = parsed.query_pairs_mut();
        for (k, v) in kept_pairs {
            qp.append_pair(&k, &v);
        }
    }
    parsed.to_string()
}

/// 冷启动预水合与零阻塞穿透写入内存镜像。
#[derive(Default)]
pub(super) struct HydratedGovernanceCache {
    pub(super) rbac_users: BTreeMap<String, String>,
    pub(super) rbac_sessions: BTreeMap<String, (String, i64, String)>,
    pub(super) accounts: BTreeMap<String, String>,
    pub(super) rules: BTreeMap<String, String>,
    pub(super) instances: BTreeMap<String, String>,
    pub(super) catalogs: BTreeMap<String, String>,
    pub(super) ledgers: BTreeMap<String, String>,
    pub(super) positions: BTreeMap<String, HedgedPosition>,
    pub(super) alerts: Vec<SystemAlert>,
    pub(super) audits: Vec<AuditEntry>,
    pub(super) config_versions: Vec<ConfigVersionRecord>,
    pub(super) governance_state: BTreeMap<String, String>,
    pub(super) recent_executions: Vec<ExecutionReport>,
    pub(super) all_executions: BTreeMap<uuid::Uuid, ExecutionReport>,
    pub(super) recent_opportunities: Vec<ArbitrageOpportunity>,
    pub(super) round_trips: BTreeMap<uuid::Uuid, arb_ledger::CanonicalRoundTrip>,
    pub(super) round_trip_links: BTreeMap<uuid::Uuid, arb_ledger::RoundTripExecutionLink>,
    pub(super) round_trip_funding_events: BTreeMap<String, arb_ledger::AuthoritativeFundingEvent>,
    /// 已在单一事务内完成归档落盘并物理删除的闭环墓碑集合，彻底阻断滞后写请求死灰复燃。
    pub(super) archived_round_trip_tombstones: HashSet<uuid::Uuid>,
    pub(super) validation_models: BTreeMap<String, arb_types::ApprovedModelRecord>,
    pub(super) cost_models: BTreeMap<String, arb_types::EmpiricalCostTable>,
    pub(super) validation_reports: BTreeMap<String, arb_types::VerifiableValidationReport>,
    pub(super) kline_trial_ledgers: BTreeMap<String, arb_strategy::screening_lab::KlineTrialLedgerState>,
    pub(super) latest_kline_lab_run: Option<arb_strategy::screening_lab::ScreeningLabReport>,
    pub(super) last_counts: DatabaseTableCounts,
}

impl HydratedGovernanceCache {
    /// 强制执行常驻内存有界热滑窗：活跃未平仓项（`Open` 对冲仓、`Open`/`Ambiguous` 闭环及其关联成交）100% 驻留，
    /// 已完结历史项严格裁剪至最近 `HOT_CLOSED_HISTORY_CAP`（4,096）条，彻底根治 7×24 运行 OOM。
    pub(super) fn enforce_hot_history_bounds(&mut self) {
        if self.recent_executions.len() > HOT_CLOSED_HISTORY_CAP {
            self.recent_executions.truncate(HOT_CLOSED_HISTORY_CAP);
        }

        // 1. 裁剪已闭合对冲仓位，100% 保留活跃敞口仓位
        let closed_pos_count = self
            .positions
            .values()
            .filter(|p| !p.status.is_active_exposure())
            .count();
        if closed_pos_count > HOT_CLOSED_HISTORY_CAP {
            let mut closed_keys: Vec<(i64, String)> = self
                .positions
                .iter()
                .filter(|(_, p)| !p.status.is_active_exposure())
                .map(|(k, p)| (p.opened_at_ms, k.clone()))
                .collect();
            closed_keys.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            for (_, key) in closed_keys
                .into_iter()
                .take(closed_pos_count - HOT_CLOSED_HISTORY_CAP)
            {
                self.positions.remove(&key);
            }
        }

        // 2. `round_trips` / `round_trip_links` / `round_trip_funding_events` 严格仅在 `archive_and_prune_round_trips`
        //    单一 ACID 数据库事务成功持久化归档摘要后才从内存与表中同步移除，严禁在归档提交前提前驱逐未归档闭环！
        self.round_trip_links
            .retain(|_, lk| self.round_trips.contains_key(&lk.round_trip_id));
        self.round_trip_funding_events
            .retain(|_, ev| self.round_trips.contains_key(&ev.round_trip_id));

        // 3. 裁剪 all_executions 至 `pinned_exec_ids ∪ latest 4,096`：
        //    100% 保留归属于当前驻留（活跃 `Open` 或热保留 `Closed`）RoundTrip 的全部原始成交，同时保留全局最近 4,096 条成交；
        //    仅当 `archived_instance_ledger_summaries` 归档基线已建立落盘后才启用裁剪，确保首次归档前 >4,096 条未建链历史成交 100% 完整进入水合！
        if self
            .governance_state
            .contains_key("archived_instance_ledger_summaries")
            && self.all_executions.len() > HOT_CLOSED_HISTORY_CAP
        {
            let pinned_exec_ids: HashSet<uuid::Uuid> = self
                .round_trip_links
                .values()
                .filter(|lk| self.round_trips.contains_key(&lk.round_trip_id))
                .map(|lk| lk.execution_id)
                .collect();
            let mut all_ordered: Vec<(i64, uuid::Uuid)> = self
                .all_executions
                .values()
                .map(|ex| (ex.timestamp_ms, ex.execution_id))
                .collect();
            all_ordered.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            let cutoff_idx = all_ordered.len() - HOT_CLOSED_HISTORY_CAP;
            for (_, exec_id) in all_ordered.into_iter().take(cutoff_idx) {
                if !pinned_exec_ids.contains(&exec_id) {
                    self.all_executions.remove(&exec_id);
                }
            }
        }
    }
}

/// 交由主 Tokio Runtime 有界背压后台通道异步刷库的非治理态流水指令（治理态已 100% 升级为 Write-Through 强一致落库）。
pub(super) enum AsyncPgMutation {
    UpsertCatalog {
        exchange: String,
        updated_at_ms: i64,
        payload_json: String,
    },
    UpsertLedger {
        account_id: String,
        exchange: String,
        updated_at_ms: i64,
        payload_json: String,
    },
    DeleteLedger {
        account_id: String,
    },
    UpsertPosition {
        pos: Box<HedgedPosition>,
    },
    InsertAlert {
        alert: Box<SystemAlert>,
    },
    AckAllAlerts,
    InsertAudit {
        entry: AuditEntry,
    },
    FlushBarrier {
        ack: tokio::sync::oneshot::Sender<()>,
    },
    InsertExecution {
        report: Box<ExecutionReport>,
    },
    UpsertKlineTrialLedger {
        ledger: Box<arb_strategy::screening_lab::KlineTrialLedgerState>,
    },
    UpsertKlineTrialLedgersBatch {
        ledgers: Vec<arb_strategy::screening_lab::KlineTrialLedgerState>,
    },
    InsertKlineLabRun {
        report: Box<arb_strategy::screening_lab::ScreeningLabReport>,
    },
    InsertOpportunity {
        opp: Box<ArbitrageOpportunity>,
    },
    ClearOpportunities,
    ClearRuntimeHistory,
}

/// 独立专用 OS 线程（`arb-pg-authority-rt`）托管的隔离 PostgreSQL Tokio Runtime：
/// - 原生异步接口通过 `tokio::sync::oneshot` `.await` 零阻塞桥接 Axum 工作线程；
/// - 同步接口在锁外通过 `std::sync::mpsc::Receiver::recv_timeout` 等待独立 PG 线程返回，绝对不调用调用方线程 Tokio Runtime 的 `block_on` 或 `block_in_place`，在 `CurrentThread` 与 `MultiThread` 下均 100% 零 Panic。
pub(super) struct PgAuthorityRuntime {
    handle: tokio::runtime::Handle,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    thread_id: std::thread::ThreadId,
    join_handle: Option<std::thread::JoinHandle<()>>,
}

impl PgAuthorityRuntime {
    pub(super) fn spawn() -> Result<Self> {
        let (init_tx, init_rx) =
            std::sync::mpsc::sync_channel::<Result<tokio::runtime::Handle>>(1);
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let join_handle = std::thread::Builder::new()
            .name("arb-pg-authority-rt".to_string())
            .spawn(move || {
                let rt = match tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .thread_name("arb-pg-authority-worker")
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(e) => {
                        let _ = init_tx
                            .send(Err(anyhow!("failed to build arb-pg-authority-rt: {e}")));
                        return;
                    }
                };
                if init_tx.send(Ok(rt.handle().clone())).is_err() {
                    rt.shutdown_background();
                    return;
                }
                rt.block_on(async move {
                    let _ = shutdown_rx.await;
                });
                rt.shutdown_timeout(Duration::from_secs(2));
            })
            .context("failed to spawn dedicated OS thread arb-pg-authority-rt")?;
        let thread_id = join_handle.thread().id();
        let handle = init_rx
            .recv()
            .context("arb-pg-authority-rt exited before delivering runtime handle")??;
        Ok(Self {
            handle,
            shutdown_tx: Some(shutdown_tx),
            thread_id,
            join_handle: Some(join_handle),
        })
    }

    pub(super) fn handle(&self) -> &tokio::runtime::Handle {
        &self.handle
    }

    /// 原生异步派发：在独立 `arb-pg-authority-rt` 上执行数据库 Future 并经 `tokio::sync::oneshot` `.await` 零阻塞等待结果。
    pub(super) async fn run_async<F, T>(&self, scope: &'static str, fut: F) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<T>>();
        self.handle.spawn(async move {
            let res = fut.await;
            let _ = tx.send(res);
        });
        rx.await
            .map_err(|_| anyhow!("arb-pg-authority-rt cancelled async operation ({scope})"))?
    }

    /// 安全同步桥接：在锁外将任务派发至独立 `arb-pg-authority-rt` 并经有界超时通道等待，零调用方 Runtime `block_on` 重入。
    pub(super) fn run_blocking<F, T>(
        &self,
        scope: &'static str,
        timeout: Duration,
        fut: F,
    ) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<T>>(1);
        self.handle.spawn(async move {
            let res = fut.await;
            let _ = tx.send(res);
        });
        match rx.recv_timeout(timeout) {
            Ok(res) => res,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => Err(anyhow!(
                "arb-pg-authority-rt blocking bridge timed out after {}s ({scope})",
                timeout.as_secs()
            )),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(anyhow!(
                "arb-pg-authority-rt worker channel disconnected ({scope})"
            )),
        }
    }
}

impl Drop for PgAuthorityRuntime {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(jh) = self.join_handle.take() {
            let on_same_thread = std::thread::current().id() == self.thread_id;
            let on_same_runtime = tokio::runtime::Handle::try_current()
                .is_ok_and(|h| h.id() == self.handle.id());
            if !on_same_thread && !on_same_runtime {
                let _ = jh.join();
            }
        }
    }
}

/// 仅供后台异步遥测写协程持有的最小无环上下文句柄（物理不含 `write_tx`、`pg_rt` 或 `Arc<CloudSqlPool>`，彻底阻断强引用自环泄漏）。
#[derive(Clone)]
pub(super) struct PgWriteWorkerCtx {
    pub(super) pool: PgPool,
    pub(super) pg_opp_day_buckets: Arc<RwLock<HashSet<i64>>>,
    pub(super) observability: Arc<RwLock<Option<crate::observability::SystemObservability>>>,
}

impl PgWriteWorkerCtx {
    pub(super) fn record_pg_error(&self, scope: &str, detail: impl Into<String>) {
        let msg = detail.into();
        if let Some(ref obs) = *self.observability.read() {
            obs.record_db_error(scope, msg.clone());
        }
        warn!(scope = %scope, error = %msg, "PostgreSQL persistence error recorded");
    }
}

/// 隔离 Runtime PostgreSQL 连接池：
/// 治理态（账户/规则/实例/RBAC/风控/配置版本/封条/闭环归档裁剪）走并发 `PgPool` 强一致 Write-Through，
/// 遥测与成交机会流水走独立有界背压队列异步落库。
/// 字段声明顺序严格固定 `write_tx` 在 `pg_rt` 之前（Rust 按声明顺序析构：先关闭 `write_tx` 结束写协程，再释放 `pool` 并触发 `PgAuthorityRuntime::drop` 回收全部 3 个 OS 线程）。
pub struct CloudSqlPool {
    pub(super) write_tx: mpsc::Sender<AsyncPgMutation>,
    pub(super) pool: PgPool,
    pub(super) cache: Arc<RwLock<HydratedGovernanceCache>>,
    pub(super) masked_endpoint: String,
    max_connections: u32,
    pub(super) pg_opp_day_buckets: Arc<RwLock<HashSet<i64>>>,
    pub(super) observability: Arc<RwLock<Option<crate::observability::SystemObservability>>>,
    pub(super) pg_rt: Arc<PgAuthorityRuntime>,
}

impl CloudSqlPool {
    /// 在独立 `arb-pg-authority-rt` 上建立 PostgreSQL 连接池、执行 `sqlx::migrate!` 并预水合缓存，对调用方通过 `oneshot` 原生异步返回。
    pub async fn connect_async(cfg: &DatabaseConfig) -> Result<Arc<Self>> {
        let driver = cfg.effective_driver();
        if driver != DatabaseDriver::Postgres {
            anyhow::bail!(
                "Production CloudSqlPool exclusively locks onto PostgreSQL (found {:?})",
                driver
            );
        }
        let cleaned_input = strip_inline_whitespace(&cfg.url);
        let raw_url = cleaned_input.as_str();
        if raw_url.is_empty() {
            anyhow::bail!("PostgreSQL database URL cannot be empty");
        }
        if raw_url.contains("CLICK_TO:REVEAL_PASSWORD") || raw_url.contains("REVEAL_PASSWORD@") {
            anyhow::bail!("PostgreSQL URL still contains placeholder 'REVEAL_PASSWORD'");
        }

        let max_conns = cfg.max_connections.clamp(1, 64);
        let min_conns = cfg.min_connections.min(max_conns);
        let effective_timeout_ms = if !is_loopback_url(raw_url) && cfg.connect_timeout_ms == 5000 {
            15_000
        } else {
            cfg.connect_timeout_ms.clamp(500, 60_000)
        };
        let timeout = Duration::from_millis(effective_timeout_ms);
        let masked = mask_database_url(raw_url);
        let cleaned = sanitize_postgres_url(raw_url);
        let opts = PgConnectOptions::from_str(&cleaned)
            .with_context(|| format!("invalid PostgreSQL connection URL ({})", masked))?
            .statement_cache_capacity(0);

        let pg_rt = Arc::new(PgAuthorityRuntime::spawn()?);
        let masked_for_connect = masked.clone();
        let pool = pg_rt
            .run_async("connect_and_migrate", async move {
                let pool = PgPoolOptions::new()
                    .max_connections(max_conns)
                    .min_connections(min_conns)
                    .acquire_timeout(timeout)
                    .idle_timeout(Duration::from_secs(120))
                    .max_lifetime(Duration::from_secs(600))
                    .test_before_acquire(false)
                    .connect_with(opts)
                    .await
                    .with_context(|| {
                        format!("failed to connect to PostgreSQL ({})", masked_for_connect)
                    })?;

                sqlx::migrate!("./migrations")
                    .run(&pool)
                    .await
                    .context("failed to apply sqlx::migrate! v7 PostgreSQL schema")?;
                Ok(pool)
            })
            .await?;

        let (write_tx, write_rx) = mpsc::channel(ASYNC_MUTATION_CHANNEL_CAP);
        let instance = Arc::new(Self {
            write_tx,
            pool,
            cache: Arc::new(RwLock::new(HydratedGovernanceCache::default())),
            masked_endpoint: masked,
            max_connections: max_conns,
            pg_opp_day_buckets: Arc::new(RwLock::new(HashSet::new())),
            observability: Arc::new(RwLock::new(None)),
            pg_rt: Arc::clone(&pg_rt),
        });

        let boot_ctx = instance.worker_ctx();
        let boot_cache = Arc::clone(&instance.cache);
        let boot_masked = instance.masked_endpoint.clone();
        pg_rt
            .run_async("bootstrap_partitions_and_hydrate", async move {
                boot_ctx
                    .maintain_pg_opportunity_partitions_async(Utc::now().timestamp_millis())
                    .await?;
                let hydrated =
                    Self::hydrate_cache_on_pool_async(&boot_ctx.pool, &boot_masked).await?;
                *boot_cache.write() = hydrated;
                Ok(())
            })
            .await?;

        Self::spawn_pg_write_worker(&pg_rt, instance.worker_ctx(), write_rx);
        Ok(instance)
    }

    pub fn driver(&self) -> DatabaseDriver {
        DatabaseDriver::Postgres
    }

    pub fn masked_endpoint(&self) -> &str {
        &self.masked_endpoint
    }

    pub fn max_connections(&self) -> u32 {
        self.max_connections
    }

    pub(super) async fn with_query_timeout_endpoint<F, T>(
        masked_endpoint: &str,
        fut: F,
    ) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>>,
    {
        let timeout_dur = Duration::from_secs(CLOUD_QUERY_EXECUTION_TIMEOUT_SECS);
        tokio::time::timeout(timeout_dur, fut)
            .await
            .map_err(|_| {
                anyhow!(
                    "PostgreSQL query timed out after {}s ({})",
                    CLOUD_QUERY_EXECUTION_TIMEOUT_SECS,
                    masked_endpoint
                )
            })?
    }

    fn build_governance_write_future<F, Fut, T>(
        &self,
        scope: &'static str,
        mut op: F,
    ) -> impl std::future::Future<Output = Result<T>> + Send + 'static
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let masked_endpoint = self.masked_endpoint.clone();
        let observability = Arc::clone(&self.observability);
        async move {
            let mut last_err: Option<anyhow::Error> = None;
            for attempt in 1..=GOVERNANCE_WRITE_MAX_ATTEMPTS {
                match Self::with_query_timeout_endpoint(&masked_endpoint, op()).await {
                    Ok(val) => return Ok(val),
                    Err(err) => {
                        if err.downcast_ref::<OptimisticLockError>().is_some() {
                            return Err(err);
                        }
                        if attempt < GOVERNANCE_WRITE_MAX_ATTEMPTS {
                            let backoff_ms = if attempt == 1 { 25 } else { 75 };
                            warn!(
                                scope = %scope,
                                attempt = attempt,
                                backoff_ms = backoff_ms,
                                error = %err,
                                "Transient PostgreSQL governance write error; retrying before fail-closed"
                            );
                            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        }
                        last_err = Some(err);
                    }
                }
            }
            let final_err =
                last_err.unwrap_or_else(|| anyhow!("governance write-through failed ({scope})"));
            let msg = final_err.to_string();
            if let Some(ref obs) = *observability.read() {
                obs.record_db_error(scope, msg.clone());
            }
            warn!(scope = %scope, error = %msg, "PostgreSQL persistence error recorded");
            Err(final_err)
        }
    }

    /// 原生异步治理态强一致 `PgPool` 写入（经 `tokio::sync::oneshot` `.await` 等待独立 `arb-pg-authority-rt` 返回，零阻塞调用方 Tokio 线程）。
    #[allow(dead_code)]
    pub(super) async fn execute_governance_write_through_async<F, Fut, T>(
        &self,
        scope: &'static str,
        op: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let fut = self.build_governance_write_future(scope, op);
        self.pg_rt.run_async(scope, fut).await
    }

    /// 锁外安全同步桥接治理态强一致 `PgPool` 写入：投递至独立 `arb-pg-authority-rt` 并经 `recv_timeout` 等待，
    /// 彻底根除调用方线程 Tokio Runtime `block_on` / `block_in_place` 重入 Panic（`OptimisticLockError` 绝不重试）。
    pub(super) fn execute_governance_write_through<F, Fut, T>(
        &self,
        scope: &'static str,
        op: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let bridge_timeout = Duration::from_secs(
            CLOUD_QUERY_EXECUTION_TIMEOUT_SECS * (GOVERNANCE_WRITE_MAX_ATTEMPTS as u64) + 5,
        );
        let fut = self.build_governance_write_future(scope, op);
        self.pg_rt.run_blocking(scope, bridge_timeout, fut)
    }

    /// 投递高频遥测/流水指令至有界背压队列（满载时主动丢弃非关键遥测并计数，绝不无限积压 OOM，亦绝不承载治理事务）。
    pub(super) fn enqueue_mutation(&self, cmd: AsyncPgMutation) {
        if self.write_tx.try_send(cmd).is_err() {
            self.record_pg_error(
                "pg_telemetry_backpressure",
                "PostgreSQL bounded telemetry queue full; shedding non-governance op",
            );
        }
    }

    /// 优雅停机刷盘栅栏：等待有界遥测队列中的全部在途流水刷入 PostgreSQL。
    pub async fn flush_pending_writes_async(&self) {
        const FLUSH_BARRIER_TIMEOUT: Duration = Duration::from_secs(60);

        let (tx, rx) = tokio::sync::oneshot::channel();
        if self
            .write_tx
            .send(AsyncPgMutation::FlushBarrier { ack: tx })
            .await
            .is_ok()
        {
            match tokio::time::timeout(FLUSH_BARRIER_TIMEOUT, rx).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    warn!("PostgreSQL telemetry flush barrier dropped before acknowledgement");
                }
                Err(_) => {
                    warn!(
                        timeout_secs = FLUSH_BARRIER_TIMEOUT.as_secs(),
                        "PostgreSQL telemetry flush barrier timed out before completing"
                    );
                }
            }
        } else {
            warn!("PostgreSQL telemetry write worker closed before flush barrier");
        }
    }

    pub fn attach_observability(&self, obs: crate::observability::SystemObservability) {
        *self.observability.write() = Some(obs);
    }

    pub(super) fn worker_ctx(&self) -> PgWriteWorkerCtx {
        PgWriteWorkerCtx {
            pool: self.pool.clone(),
            pg_opp_day_buckets: Arc::clone(&self.pg_opp_day_buckets),
            observability: Arc::clone(&self.observability),
        }
    }

    pub(super) fn record_pg_error(&self, scope: &str, detail: impl Into<String>) {
        self.worker_ctx().record_pg_error(scope, detail);
    }

    fn spawn_pg_write_worker(
        pg_rt: &PgAuthorityRuntime,
        ctx: PgWriteWorkerCtx,
        mut rx: mpsc::Receiver<AsyncPgMutation>,
    ) {
        let handle = pg_rt.handle().clone();
        handle.spawn(async move {
            while let Some(cmd) = rx.recv().await {
                if let Err(err) = ctx.apply_async_mutation(cmd).await {
                    ctx.record_pg_error("pg_write_behind", err.to_string());
                }
            }
        });
    }

    pub async fn ping_and_version_async(&self) -> Result<(u64, String)> {
        let pool = self.pool.clone();
        let masked = self.masked_endpoint.clone();
        self.pg_rt
            .run_async("ping_and_version", async move {
                let started = Instant::now();
                let ver: String = Self::with_query_timeout_endpoint(&masked, async {
                    let r = sqlx::query("SELECT version()").fetch_one(&pool).await?;
                    Ok(r.try_get::<String, _>(0)
                        .unwrap_or_else(|_| "PostgreSQL".to_string()))
                })
                .await?;
                let rtt_ms = started.elapsed().as_millis() as u64;
                let short_ver = ver.split(',').next().unwrap_or(&ver).trim().to_string();
                Ok((rtt_ms, short_ver))
            })
            .await
    }

    pub(super) async fn query_table_counts_on_pool(
        pool: &PgPool,
        masked_endpoint: &str,
    ) -> Result<DatabaseTableCounts> {
        Self::with_query_timeout_endpoint(masked_endpoint, async {
            let row = sqlx::query(
                "SELECT
                    (SELECT COUNT(*) FROM arb_v7_rbac_users),
                    (SELECT COUNT(*) FROM arb_v7_exchange_accounts),
                    (SELECT COUNT(*) FROM arb_v7_routing_rules),
                    (SELECT COUNT(*) FROM arb_v7_strategy_instances),
                    (SELECT COUNT(*) FROM arb_v7_config_versions),
                    (SELECT COUNT(*) FROM arb_v7_executions),
                    (SELECT COUNT(*) FROM arb_v7_audit_logs),
                    (SELECT COALESCE(SUM(GREATEST(c.reltuples, 0))::BIGINT, 0)
                     FROM pg_inherits i
                     JOIN pg_class p ON p.oid = i.inhparent
                     JOIN pg_class c ON c.oid = i.inhrelid
                     WHERE p.relname = 'arb_v7_opportunities')",
            )
            .fetch_one(pool)
            .await?;
            Ok(DatabaseTableCounts {
                rbac_users: row.try_get::<i64, _>(0).unwrap_or(0).max(0) as u64,
                exchange_accounts: row.try_get::<i64, _>(1).unwrap_or(0).max(0) as u64,
                routing_rules: row.try_get::<i64, _>(2).unwrap_or(0).max(0) as u64,
                strategy_instances: row.try_get::<i64, _>(3).unwrap_or(0).max(0) as u64,
                config_versions: row.try_get::<i64, _>(4).unwrap_or(0).max(0) as u64,
                executions: row.try_get::<i64, _>(5).unwrap_or(0).max(0) as u64,
                audit_logs: row.try_get::<i64, _>(6).unwrap_or(0).max(0) as u64,
                opportunities: row.try_get::<i64, _>(7).unwrap_or(0).max(0) as u64,
            })
        })
        .await
    }

    pub async fn table_counts_async(&self) -> Result<DatabaseTableCounts> {
        let pool = self.pool.clone();
        let masked = self.masked_endpoint.clone();
        let counts = self
            .pg_rt
            .run_async("table_counts", async move {
                Self::query_table_counts_on_pool(&pool, &masked).await
            })
            .await?;
        self.cache.write().last_counts = counts.clone();
        Ok(counts)
    }

    pub fn cached_counts(&self) -> DatabaseTableCounts {
        self.cache.read().last_counts.clone()
    }
}

#[cfg(test)]
mod r3_drop_tests {
    use super::*;

    /// R3 回归单测：验证 `spawn_pg_write_worker` 仅持有 `PgWriteWorkerCtx`（绝不持有 `Arc<CloudSqlPool>` 强引用），
    /// 且 `CloudSqlPool` 释放时按 `write_tx -> pool -> pg_rt` 顺序确定性关闭写协程并回收 `PgAuthorityRuntime` 全部 3 个 OS 线程，零阻塞零泄漏。
    #[tokio::test]
    async fn r3_cloud_sql_pool_breaks_strong_self_cycle_and_pg_authority_runtime_drops_cleanly() {
        let pg_rt = Arc::new(PgAuthorityRuntime::spawn().expect("spawn arb-pg-authority-rt"));
        let opts = PgConnectOptions::from_str("postgres://localhost:5432/arb_r3_drop_test")
            .unwrap()
            .statement_cache_capacity(0);
        let pool = pg_rt
            .run_async("connect_lazy_for_drop_test", async move {
                Ok(PgPoolOptions::new().max_connections(1).connect_lazy_with(opts))
            })
            .await
            .unwrap();

        let (write_tx, write_rx) = mpsc::channel(ASYNC_MUTATION_CHANNEL_CAP);
        let instance = Arc::new(CloudSqlPool {
            write_tx,
            pool,
            cache: Arc::new(RwLock::new(HydratedGovernanceCache::default())),
            masked_endpoint: "postgres://localhost:5432/arb_r3_drop_test".to_string(),
            max_connections: 1,
            pg_opp_day_buckets: Arc::new(RwLock::new(HashSet::new())),
            observability: Arc::new(RwLock::new(None)),
            pg_rt: Arc::clone(&pg_rt),
        });
        CloudSqlPool::spawn_pg_write_worker(&pg_rt, instance.worker_ctx(), write_rx);
        drop(pg_rt);

        assert_eq!(
            Arc::strong_count(&instance),
            1,
            "spawn_pg_write_worker MUST NOT retain a strong Arc<CloudSqlPool> reference cycle"
        );
        let weak_pool = Arc::downgrade(&instance);
        let weak_rt = Arc::downgrade(&instance.pg_rt);

        // 验证写协程正在 `arb-pg-authority-rt` 上正常工作
        instance.flush_pending_writes_async().await;

        // 确定性 Drop：先释放 `write_tx` 结束写协程，再触发 `PgAuthorityRuntime::drop` join 线程退出
        let started = Instant::now();
        tokio::task::spawn_blocking(move || {
            drop(instance);
        })
        .await
        .expect("CloudSqlPool drop join");
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "CloudSqlPool + PgAuthorityRuntime::drop must exit promptly without deadlock"
        );
        assert!(weak_pool.upgrade().is_none());
        assert!(
            weak_rt.upgrade().is_none(),
            "PgAuthorityRuntime Arc must drop to 0 and join all OS threads cleanly"
        );
    }

    #[test]
    fn r5_enforce_hot_history_bounds_preserves_above_4096_unlinked_executions_before_first_archive_baseline()
    {
        let mut cache = HydratedGovernanceCache::default();
        for idx in 0..4_500i64 {
            let eid = uuid::Uuid::from_u128((idx + 1) as u128);
            let rep = ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_instance_id: Some("inst-cold-boot".to_string()),
                execution_id: eid,
                opportunity_id: eid,
                round_trip_id: eid,
                execution_role: arb_types::ExecutionRole::Atomic,
                cost_model_version: None,
                strategy: arb_types::StrategyKind::Spatial,
                summary: "spatial:BTC/USDT".to_string(),
                status: arb_types::ExecutionStatus::Filled,
                notional_usd: rust_decimal_macros::dec!(1000.0),
                calibrated_ev_usd: None,
                realized_pnl_usd: rust_decimal_macros::dec!(1.0),
                total_fees_usd: rust_decimal::Decimal::ZERO,
                leg_results: Vec::new(),
                rollback_results: Vec::new(),
                total_latency_us: 10,
                timestamp_ms: 1_780_000_000_000 + idx,
                notes: String::new(),
            };
            cache.all_executions.insert(eid, rep);
        }

        // 首次归档基线建立前（`archived_instance_ledger_summaries` 不存在）：4,500 条未建链历史成交必须 100% 完整保留！
        cache.enforce_hot_history_bounds();
        assert_eq!(
            cache.all_executions.len(),
            4_500,
            "Before archived_instance_ledger_summaries baseline exists, >4,096 unlinked historical executions MUST NOT be evicted"
        );

        // 一旦归档基线建立写入 `governance_state`，热滑窗裁剪立即生效并严格封顶 `HOT_CLOSED_HISTORY_CAP` (4,096)！
        cache.governance_state.insert(
            "archived_instance_ledger_summaries".to_string(),
            "{}".to_string(),
        );
        cache.enforce_hot_history_bounds();
        assert_eq!(cache.all_executions.len(), HOT_CLOSED_HISTORY_CAP);
    }
}
