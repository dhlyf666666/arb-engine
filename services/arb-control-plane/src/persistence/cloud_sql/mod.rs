//! 原生全异步单 Tokio Runtime PostgreSQL 持久化内核（`arb-v7` 归一化强类型 Schema）：
//! 彻底废除隐藏的第二 `current_thread` Runtime、`std::thread::scope` 每查询建线程桥接及 MySQL 冗余驱动。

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
const PG_OPPORTUNITY_PRECREATE_FUTURE_DAYS: i64 = 3;
const CLOUD_QUERY_EXECUTION_TIMEOUT_SECS: u64 = 20;
const MAX_WAL_MULTI_ROW_CHUNK: usize = 250;
const ASYNC_MUTATION_CHANNEL_CAP: usize = 4_096;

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
    pub(super) validation_models: BTreeMap<String, arb_types::ApprovedModelRecord>,
    pub(super) cost_models: BTreeMap<String, arb_types::EmpiricalCostTable>,
    pub(super) validation_reports: BTreeMap<String, arb_types::VerifiableValidationReport>,
    pub(super) kline_trial_ledgers: BTreeMap<String, arb_strategy::screening_lab::KlineTrialLedgerState>,
    pub(super) latest_kline_lab_run: Option<arb_strategy::screening_lab::ScreeningLabReport>,
    pub(super) last_counts: DatabaseTableCounts,
}

/// 交由主 Tokio Runtime 后台异步落盘的写后指令（零线程阻塞）。
pub(super) enum AsyncPgMutation {
    UpsertRbacUser {
        username: String,
        payload_json: String,
    },
    DeleteRbacUser {
        username: String,
    },
    UpsertRbacSession {
        hmac_key: String,
        username: String,
        expires_at_ms: i64,
        payload_json: String,
    },
    DeleteRbacSession {
        hmac_key: String,
    },
    DeleteRbacSessionsByUser {
        username: String,
    },
    UpsertAccount {
        account_id: String,
        exchange: String,
        updated_at_ms: i64,
        payload_json: String,
    },
    DeleteAccount {
        account_id: String,
    },
    UpsertRule {
        symbol: String,
        enabled: bool,
        updated_at_ms: i64,
        payload_json: String,
    },
    DeleteRule {
        symbol: String,
    },
    UpsertInstance {
        instance_id: String,
        archetype: String,
        updated_at_ms: i64,
        payload_json: String,
    },
    DeleteInstance {
        instance_id: String,
    },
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
    InsertConfigVersion {
        rec: ConfigVersionRecord,
    },
    UpsertGovernanceState {
        state_key: String,
        updated_at_ms: i64,
        payload_json: String,
    },
    FlushBarrier {
        ack: tokio::sync::oneshot::Sender<()>,
    },
    InsertExecution {
        report: Box<ExecutionReport>,
    },
    UpsertRoundTrip {
        rt: Box<arb_ledger::CanonicalRoundTrip>,
        link: Option<arb_ledger::RoundTripExecutionLink>,
    },
    UpsertRoundTripFundingEvent {
        rt: Box<arb_ledger::CanonicalRoundTrip>,
        ev: Box<arb_ledger::AuthoritativeFundingEvent>,
    },
    ReplaceAllRoundTrips {
        rts: Vec<arb_ledger::CanonicalRoundTrip>,
        links: Vec<arb_ledger::RoundTripExecutionLink>,
        events: Vec<arb_ledger::AuthoritativeFundingEvent>,
    },
    InsertValidationModel {
        rec: Box<arb_types::ApprovedModelRecord>,
    },
    RevokeValidationModel {
        rec: Box<arb_types::ApprovedModelRecord>,
    },
    InsertCostModel {
        table: Box<arb_types::EmpiricalCostTable>,
    },
    RevokeCostModel {
        table: Box<arb_types::EmpiricalCostTable>,
    },
    InsertValidationReport {
        report: Box<arb_types::VerifiableValidationReport>,
    },
    UpsertKlineTrialLedger {
        ledger: Box<arb_strategy::screening_lab::KlineTrialLedgerState>,
    },
    UpsertKlineTrialLedgersBatch {
        ledgers: Vec<arb_strategy::screening_lab::KlineTrialLedgerState>,
    },
    DeleteKlineTrialLedger {
        strategy_id: String,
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

/// 单 Tokio Runtime 原生全异步 PostgreSQL 连接池与预水合治理仓储（高优先级治理通道与低优遥测通道物理隔离）。
pub struct CloudSqlPool {
    pub(super) pool: PgPool,
    pub(super) cache: Arc<RwLock<HydratedGovernanceCache>>,
    pub(super) gov_write_tx: mpsc::UnboundedSender<AsyncPgMutation>,
    pub(super) write_tx: mpsc::Sender<AsyncPgMutation>,
    masked_endpoint: String,
    max_connections: u32,
    pub(super) pg_opp_day_buckets: Arc<RwLock<HashSet<i64>>>,
    pub(super) observability: RwLock<Option<crate::observability::SystemObservability>>,
}

impl CloudSqlPool {
    /// 在主 Tokio Runtime 上原生异步建立 PostgreSQL 连接池、执行 `sqlx::migrate!`、自动检测导入存量旧表并预水合缓存。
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

        let pool = PgPoolOptions::new()
            .max_connections(max_conns)
            .min_connections(min_conns)
            .acquire_timeout(timeout)
            .idle_timeout(Duration::from_secs(120))
            .max_lifetime(Duration::from_secs(600))
            .test_before_acquire(false)
            .connect_with(opts)
            .await
            .with_context(|| format!("failed to connect to PostgreSQL ({})", masked))?;

        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .context("failed to apply sqlx::migrate! v7 PostgreSQL schema")?;

        let (gov_write_tx, gov_write_rx) = mpsc::unbounded_channel();
        let (write_tx, write_rx) = mpsc::channel(ASYNC_MUTATION_CHANNEL_CAP);
        let instance = Arc::new(Self {
            pool,
            cache: Arc::new(RwLock::new(HydratedGovernanceCache::default())),
            gov_write_tx,
            write_tx,
            masked_endpoint: masked,
            max_connections: max_conns,
            pg_opp_day_buckets: Arc::new(RwLock::new(HashSet::new())),
            observability: RwLock::new(None),
        });

        instance
            .maintain_pg_opportunity_partitions_async(Utc::now().timestamp_millis())
            .await?;

        instance.hydrate_cache_async().await?;
        Self::spawn_pg_write_worker(Arc::clone(&instance), gov_write_rx, write_rx);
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

    pub(super) async fn with_query_timeout<F, T>(&self, fut: F) -> Result<T>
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
                    self.masked_endpoint
                )
            })?
    }

    /// 投递不可丢弃的高优先级治理/安全/风控状态变更指令（独立于高频行情遥测通道，杜绝 `try_send` 丢弃会话吊销或停机指令）。
    pub(super) fn enqueue_governance_mutation(&self, cmd: AsyncPgMutation) {
        if self.gov_write_tx.send(cmd).is_err() {
            warn!("PostgreSQL governance write worker closed unexpectedly");
        }
    }

    pub(super) fn enqueue_mutation(&self, cmd: AsyncPgMutation) {
        if self.write_tx.try_send(cmd).is_err() {
            warn!("PostgreSQL async write-behind queue full; shedding non-critical background op");
        }
    }

    /// 优雅停机刷盘栅栏：等待当前排队的全部高优先级治理变更与遥测批次写入云端 PostgreSQL；超时或通道关闭时记录告警日志。
    pub async fn flush_pending_writes_async(&self) {
        const FLUSH_BARRIER_TIMEOUT: Duration = Duration::from_secs(60);

        let (tx1, rx1) = tokio::sync::oneshot::channel();
        if self
            .gov_write_tx
            .send(AsyncPgMutation::FlushBarrier { ack: tx1 })
            .is_ok()
        {
            match tokio::time::timeout(FLUSH_BARRIER_TIMEOUT, rx1).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    warn!("PostgreSQL governance flush barrier dropped before acknowledgement");
                }
                Err(_) => {
                    warn!(
                        timeout_secs = FLUSH_BARRIER_TIMEOUT.as_secs(),
                        "PostgreSQL governance flush barrier timed out before completing"
                    );
                }
            }
        } else {
            warn!("PostgreSQL governance write worker closed before flush barrier");
        }

        let (tx2, rx2) = tokio::sync::oneshot::channel();
        if self
            .write_tx
            .send(AsyncPgMutation::FlushBarrier { ack: tx2 })
            .await
            .is_ok()
        {
            match tokio::time::timeout(FLUSH_BARRIER_TIMEOUT, rx2).await {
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

    pub(super) fn record_pg_error(&self, scope: &str, detail: impl Into<String>) {
        let msg = detail.into();
        if let Some(ref obs) = *self.observability.read() {
            obs.record_db_error(scope, msg.clone());
        }
        warn!(scope = %scope, error = %msg, "PostgreSQL persistence error recorded");
    }

    fn spawn_pg_write_worker(
        this: Arc<Self>,
        mut gov_rx: mpsc::UnboundedReceiver<AsyncPgMutation>,
        mut rx: mpsc::Receiver<AsyncPgMutation>,
    ) {
        tokio::spawn(async move {
            let mut gov_pending: std::collections::VecDeque<AsyncPgMutation> =
                std::collections::VecDeque::new();
            loop {
                let next_cmd = if let Some(buffered) = gov_pending.pop_front() {
                    Some(buffered)
                } else {
                    tokio::select! {
                        biased;
                        Some(gov_cmd) = gov_rx.recv() => {
                            // 将积压队列中同一 state_key 的旧 UpsertGovernanceState（如 cluster_lease_epoch）合并为最新值，严禁越过 FlushBarrier。
                            let mut batch = vec![gov_cmd];
                            let mut hit_barrier = matches!(batch[0], AsyncPgMutation::FlushBarrier { .. });
                            while !hit_barrier {
                                match gov_rx.try_recv() {
                                    Ok(c) => {
                                        if matches!(c, AsyncPgMutation::FlushBarrier { .. }) {
                                            hit_barrier = true;
                                        }
                                        batch.push(c);
                                    }
                                    Err(_) => break,
                                }
                            }
                            let mut last_gov_idx: std::collections::HashMap<String, usize> =
                                std::collections::HashMap::new();
                            for (idx, item) in batch.iter().enumerate() {
                                if let AsyncPgMutation::UpsertGovernanceState { state_key, .. } = item {
                                    last_gov_idx.insert(state_key.clone(), idx);
                                }
                            }
                            for (idx, item) in batch.into_iter().enumerate() {
                                if let AsyncPgMutation::UpsertGovernanceState { ref state_key, .. } = item {
                                    if last_gov_idx.get(state_key).copied() != Some(idx) {
                                        continue;
                                    }
                                }
                                gov_pending.push_back(item);
                            }
                            gov_pending.pop_front()
                        }
                        other = rx.recv() => other,
                    }
                };
                let Some(cmd) = next_cmd else {
                    break;
                };
                if let Err(err) = this.apply_async_mutation(cmd).await {
                    this.record_pg_error("pg_write_behind", err.to_string());
                }
            }
        });
    }

    pub async fn ping_and_version_async(&self) -> Result<(u64, String)> {
        let started = Instant::now();
        let ver: String = self
            .with_query_timeout(async {
                let r = sqlx::query("SELECT version()").fetch_one(&self.pool).await?;
                Ok(r.try_get::<String, _>(0)
                    .unwrap_or_else(|_| "PostgreSQL".to_string()))
            })
            .await?;
        let rtt_ms = started.elapsed().as_millis() as u64;
        let short_ver = ver.split(',').next().unwrap_or(&ver).trim().to_string();
        Ok((rtt_ms, short_ver))
    }

    pub async fn table_counts_async(&self) -> Result<DatabaseTableCounts> {
        let counts = self
            .with_query_timeout(async {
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
                .fetch_one(&self.pool)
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
            .await?;
        self.cache.write().last_counts = counts.clone();
        Ok(counts)
    }

    pub fn cached_counts(&self) -> DatabaseTableCounts {
        self.cache.read().last_counts.clone()
    }
}
