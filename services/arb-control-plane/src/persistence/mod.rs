//! 管控面持久化门面（`RelationalStore`）：
//! 生产环境唯一锁定单 Tokio Runtime 原生异步 PostgreSQL（`arb_v7_*` 强类型表 + `sqlx::migrate!` + 旧表无损导入）；
//! 本地离线开发与重启恢复单测采用纯 Rust 嵌入式 `redb` B+Tree（彻底消除 `rusqlite` C 依赖、第二 Runtime 与 `std::thread::scope`）。

pub mod cloud_sql;
pub mod embedded_redb;

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::Result;
use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};
use uuid::Uuid;

use crate::alerts::SystemAlert;
use crate::catalog::CatalogPersistHook;
use crate::config::{mask_database_url, DatabaseConfig, DatabaseDriver, SystemConfig};
use crate::persistence::cloud_sql::{
    CloudSqlPool, DatabaseTableCounts, OptimisticLockError, MS_PER_UTC_DAY,
    OPPORTUNITY_RETENTION_DAYS,
};
use crate::persistence::embedded_redb::EmbeddedRedbBackend;
use crate::positions::{HedgedPosition, PositionPersistHook};
use crate::types::{ArbitrageOpportunity, ExecutionReport};

pub use arb_config::manager::{
    sanitize_system_config, ConfigManager, ConfigValidatorFn, ConfigVersionPersistHook,
    ConfigVersionRecord,
};
pub use cloud_sql::OptimisticLockError as CasVersionConflictError;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEntry {
    pub id: Uuid,
    pub timestamp_ms: i64,
    pub actor: String,
    pub category: String,
    pub action: String,
    pub summary: String,
    pub config_version: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseStatusSnapshot {
    pub configured_driver: DatabaseDriver,
    pub active_driver: DatabaseDriver,
    pub connected: bool,
    pub endpoint_masked: String,
    pub max_connections: u32,
    pub fallback_to_sqlite: bool,
    pub ping_ms: u64,
    pub server_version: String,
    pub status_note: String,
    pub counts: DatabaseTableCounts,
}

enum StorageBackend {
    Postgres(Arc<CloudSqlPool>),
    Embedded {
        inner: Arc<EmbeddedRedbBackend>,
        status_reason: String,
    },
}

/// 统一持久化句柄（无 C 依赖、治理态强一致 Write-Through、高频遥测有界背压异步批写）。
#[derive(Clone)]
pub struct RelationalStore {
    backend: Arc<RwLock<StorageBackend>>,
}

impl Default for RelationalStore {
    fn default() -> Self {
        Self::new_in_memory().expect("in-memory EmbeddedRedbBackend initialization must succeed")
    }
}

impl RelationalStore {
    pub fn new_in_memory() -> Result<Self> {
        let emb = EmbeddedRedbBackend::new_in_memory()?;
        Ok(Self {
            backend: Arc::new(RwLock::new(StorageBackend::Embedded {
                inner: Arc::new(emb),
                status_reason: String::new(),
            })),
        })
    }

    pub fn open(data_dir: Option<&Path>) -> Result<Self> {
        let emb = EmbeddedRedbBackend::open_path(data_dir)?;
        Ok(Self {
            backend: Arc::new(RwLock::new(StorageBackend::Embedded {
                inner: Arc::new(emb),
                status_reason: String::new(),
            })),
        })
    }

    /// 生产级原生全异步初始化入口：直接在主 Tokio Runtime 建立 `PgPool`、执行 `sqlx::migrate!` 与缓存预水合。
    pub async fn open_from_config_async(
        db_cfg: &DatabaseConfig,
        data_dir: Option<&Path>,
    ) -> Result<Self> {
        let effective = db_cfg.effective_driver();
        let trimmed_url = db_cfg.url.trim();

        if effective == DatabaseDriver::Sqlite || trimmed_url.is_empty() {
            if effective != DatabaseDriver::Sqlite && !db_cfg.fallback_to_sqlite {
                anyhow::bail!(
                    "PostgreSQL driver requires a non-empty DATABASE_URL when fallback_to_sqlite=false"
                );
            }
            let emb = EmbeddedRedbBackend::open_path(data_dir)?;
            let is_dev_empty_url = effective != DatabaseDriver::Sqlite;
            return Ok(Self {
                backend: Arc::new(RwLock::new(StorageBackend::Embedded {
                    inner: Arc::new(emb),
                    status_reason: if is_dev_empty_url {
                        "DATABASE_URL empty; running on embedded redb dev store".to_string()
                    } else {
                        String::new()
                    },
                })),
            });
        }

        match CloudSqlPool::connect_async(db_cfg).await {
            Ok(pool) => {
                info!(
                    "Connected native async PostgreSQL v7 pool ({}, max_conns={})",
                    pool.masked_endpoint(),
                    pool.max_connections()
                );
                Ok(Self {
                    backend: Arc::new(RwLock::new(StorageBackend::Postgres(pool))),
                })
            }
            Err(err) => Err(err),
        }
    }

    /// 同步冷启动入口（仅用于未配置远程 URL 的单测与本地嵌入式目录初始化；禁止在生产配置远程 URL 时同步阻塞建连）。
    pub fn open_from_config(db_cfg: &DatabaseConfig, data_dir: Option<&Path>) -> Result<Self> {
        let trimmed_url = db_cfg.url.trim();
        if trimmed_url.is_empty() || db_cfg.effective_driver() == DatabaseDriver::Sqlite {
            if db_cfg.effective_driver() != DatabaseDriver::Sqlite && !db_cfg.fallback_to_sqlite {
                anyhow::bail!(
                    "PostgreSQL driver requires open_from_config_async with a valid DATABASE_URL"
                );
            }
            return Self::open(data_dir);
        }
        anyhow::bail!(
            "Remote PostgreSQL URL configured: use try_new_with_persistence_async on the main Tokio runtime"
        )
    }

    /// 将系统可观测性计数器挂载到 PostgreSQL 存储池，以便异步落库与降级回退失败时实时计量。
    pub fn attach_observability(&self, obs: crate::observability::SystemObservability) {
        if let Ok(pool) = self.clone_active() {
            pool.attach_observability(obs);
        }
    }

    pub fn active_driver(&self) -> DatabaseDriver {
        match &*self.backend.read() {
            StorageBackend::Postgres(_) => DatabaseDriver::Postgres,
            StorageBackend::Embedded { .. } => DatabaseDriver::Sqlite,
        }
    }

    pub fn db_path(&self) -> String {
        match &*self.backend.read() {
            StorageBackend::Postgres(pool) => pool.masked_endpoint().to_string(),
            StorageBackend::Embedded { inner, .. } => inner.db_path_label.clone(),
        }
    }

    pub fn lightweight_status_snapshot(
        &self,
        configured: &DatabaseConfig,
    ) -> DatabaseStatusSnapshot {
        let guard = self.backend.read();
        match &*guard {
            StorageBackend::Postgres(pool) => DatabaseStatusSnapshot {
                configured_driver: configured.driver,
                active_driver: DatabaseDriver::Postgres,
                connected: true,
                endpoint_masked: pool.masked_endpoint().to_string(),
                max_connections: pool.max_connections(),
                fallback_to_sqlite: false,
                ping_ms: 0,
                server_version: "PostgreSQL (Native Async v7 Write-Through)".to_string(),
                status_note: "Managed via environment (POSTGRES v7 Write-Through SSOT)".to_string(),
                counts: pool.cached_counts(),
            },
            StorageBackend::Embedded {
                inner,
                status_reason,
            } => DatabaseStatusSnapshot {
                configured_driver: configured.driver,
                active_driver: DatabaseDriver::Sqlite,
                connected: true,
                endpoint_masked: if configured.url.trim().is_empty() {
                    inner.db_path_label.clone()
                } else {
                    mask_database_url(&configured.url)
                },
                max_connections: configured.max_connections,
                fallback_to_sqlite: configured.fallback_to_sqlite,
                ping_ms: 0,
                server_version: "Embedded Pure-Rust redb v2".to_string(),
                status_note: if !status_reason.is_empty() {
                    status_reason.clone()
                } else {
                    format!("Embedded Pure-Rust redb ({})", inner.db_path_label)
                },
                counts: inner.table_counts().unwrap_or_default(),
            },
        }
    }

    /// 原生异步获取包含实时 RTT 探针与精确行数的数据库健康快照。
    pub async fn status_snapshot_async(
        &self,
        configured: &DatabaseConfig,
    ) -> DatabaseStatusSnapshot {
        match self.clone_active() {
            Ok(pool) => {
                let (connected, ping_ms, server_version, status_note) =
                    match pool.ping_and_version_async().await {
                        Ok((ms, ver)) => (
                            true,
                            ms,
                            ver,
                            format!("Active Async PostgreSQL v7 Write-Through Pool ({} ms RTT)", ms),
                        ),
                        Err(e) => (false, 0, String::new(), format!("Connection degraded: {}", e)),
                    };
                let counts = pool.table_counts_async().await.unwrap_or_default();
                DatabaseStatusSnapshot {
                    configured_driver: configured.driver,
                    active_driver: DatabaseDriver::Postgres,
                    connected,
                    endpoint_masked: pool.masked_endpoint().to_string(),
                    max_connections: pool.max_connections(),
                    fallback_to_sqlite: false,
                    ping_ms,
                    server_version,
                    status_note,
                    counts,
                }
            }
            Err(_) => self.lightweight_status_snapshot(configured),
        }
    }

    /// 供对抗性混沌测试注入指定次数的治理态写库故障（模拟数据库断连/写事务失败，验证内存缓存零超前毒化）。
    pub fn inject_governance_write_failures(&self, count: usize) {
        if let Err(emb) = self.clone_active() {
            emb.inject_governance_write_failures(count);
        }
    }

    /// 供对抗性混沌测试注入指定次数的闭环建链写库故障（模拟 `insert_execution` 成功而 `upsert_round_trip*` 失败）。
    pub fn inject_round_trip_write_failures(&self, count: usize) {
        if let Err(emb) = self.clone_active() {
            emb.inject_round_trip_write_failures(count);
        }
    }

    /// 供对抗性混沌测试模拟外部进程/并发控制面绕过本地内存直接推进持久层 CAS 版本号。
    pub fn force_raw_persisted_instance_json_for_test(
        &self,
        instance_id: &str,
        payload_json: &str,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(_) => anyhow::bail!("raw test override is supported on embedded test backend only"),
            Err(emb) => emb.force_raw_kv_for_test("strategy_instances", instance_id, payload_json),
        }
    }

    pub fn status_snapshot(&self, configured: &DatabaseConfig) -> DatabaseStatusSnapshot {
        self.lightweight_status_snapshot(configured)
    }

    fn clone_active(&self) -> Result<Arc<CloudSqlPool>, Arc<EmbeddedRedbBackend>> {
        match &*self.backend.read() {
            StorageBackend::Postgres(pool) => Ok(Arc::clone(pool)),
            StorageBackend::Embedded { inner, .. } => Err(Arc::clone(inner)),
        }
    }

    pub fn insert_execution(&self, report: &ExecutionReport) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.insert_execution(report),
            Err(emb) => emb.insert_execution(report),
        }
    }

    pub async fn insert_wal_batch_async(&self, batch: Vec<WalPersistenceOp>) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        match self.clone_active() {
            Ok(pool) => pool.insert_wal_batch_async(&batch).await,
            Err(emb) => emb.insert_wal_batch(&batch),
        }
    }

    pub fn insert_wal_batch(&self, batch: &[WalPersistenceOp]) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        match self.clone_active() {
            Ok(pool) => {
                for op in batch {
                    match op {
                        WalPersistenceOp::Execution(r) => {
                            let _ = pool.insert_execution(r);
                        }
                        WalPersistenceOp::Audit(a) => {
                            let _ = pool.insert_audit(a);
                        }
                        WalPersistenceOp::Opportunity(o) => {
                            let _ = pool.insert_opportunity(o);
                        }
                    }
                }
                Ok(())
            }
            Err(emb) => emb.insert_wal_batch(batch),
        }
    }

    pub async fn query_executions_async(
        &self,
        strategy_filter: Option<&str>,
        status_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ExecutionReport>> {
        let strat_norm = strategy_filter.map(str::to_lowercase);
        let status_norm = status_filter.map(str::to_lowercase);
        match self.clone_active() {
            Ok(pool) => {
                pool.query_executions_async(strat_norm.as_deref(), status_norm.as_deref(), limit)
                    .await
            }
            Err(emb) => {
                emb.query_executions(strat_norm.as_deref(), status_norm.as_deref(), limit)
            }
        }
    }

    pub fn query_executions(
        &self,
        strategy_filter: Option<&str>,
        status_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ExecutionReport>> {
        let strat_norm = strategy_filter.map(str::to_lowercase);
        let status_norm = status_filter.map(str::to_lowercase);
        match self.clone_active() {
            Ok(pool) => Ok(pool.query_executions_cached(
                strat_norm.as_deref(),
                status_norm.as_deref(),
                limit,
            )),
            Err(emb) => {
                emb.query_executions(strat_norm.as_deref(), status_norm.as_deref(), limit)
            }
        }
    }

    pub fn upsert_position(&self, pos: &HedgedPosition) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.upsert_position(pos),
            Err(emb) => emb.upsert_position(pos),
        }
    }

    pub fn load_positions(&self, limit: usize) -> Result<Vec<HedgedPosition>> {
        match self.clone_active() {
            Ok(pool) => pool.load_positions(limit),
            Err(emb) => emb.load_positions(limit),
        }
    }

    pub fn insert_alert(&self, alert: &SystemAlert) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.insert_alert(alert),
            Err(emb) => emb.insert_alert(alert),
        }
    }

    pub fn acknowledge_all_alerts(&self) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.acknowledge_all_alerts(),
            Err(emb) => emb.acknowledge_all_alerts(),
        }
    }

    pub fn load_recent_alerts(&self, limit: usize) -> Result<Vec<SystemAlert>> {
        match self.clone_active() {
            Ok(pool) => pool.load_recent_alerts(limit),
            Err(emb) => emb.load_recent_alerts(limit),
        }
    }

    pub fn insert_audit(&self, entry: &AuditEntry) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.insert_audit(entry),
            Err(emb) => emb.insert_audit(entry),
        }
    }

    pub fn load_recent_audits(&self, limit: usize) -> Result<Vec<AuditEntry>> {
        match self.clone_active() {
            Ok(pool) => pool.load_recent_audits(limit),
            Err(emb) => emb.load_recent_audits(limit),
        }
    }

    pub fn insert_config_version(&self, rec: &ConfigVersionRecord) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.insert_config_version(rec),
            Err(emb) => emb.insert_config_version(rec),
        }
    }

    pub fn load_config_versions(&self, limit: usize) -> Result<Vec<ConfigVersionRecord>> {
        match self.clone_active() {
            Ok(pool) => pool.load_config_versions(limit),
            Err(emb) => emb.load_config_versions(limit),
        }
    }

    pub fn upsert_rbac_user_json(&self, username: &str, payload_json: &str) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.upsert_rbac_user_json(username, payload_json),
            Err(emb) => emb.upsert_rbac_user_json(username, payload_json),
        }
    }

    pub fn delete_rbac_user(&self, username: &str) -> Result<bool> {
        match self.clone_active() {
            Ok(pool) => pool.delete_rbac_user(username),
            Err(emb) => emb.delete_rbac_user(username),
        }
    }

    pub fn load_rbac_users_json(&self) -> Result<Vec<String>> {
        match self.clone_active() {
            Ok(pool) => pool.load_rbac_users_json(),
            Err(emb) => emb.load_rbac_users_json(),
        }
    }

    pub fn upsert_rbac_session_json(
        &self,
        hmac_key: &str,
        username: &str,
        expires_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.upsert_rbac_session_json(hmac_key, username, expires_at_ms, payload_json),
            Err(emb) => emb.upsert_rbac_session_json(hmac_key, username, expires_at_ms, payload_json),
        }
    }

    pub fn delete_rbac_session(&self, hmac_key: &str) -> Result<bool> {
        match self.clone_active() {
            Ok(pool) => pool.delete_rbac_session(hmac_key),
            Err(emb) => emb.delete_rbac_session(hmac_key),
        }
    }

    pub fn delete_rbac_sessions_by_username(&self, username: &str) -> Result<u64> {
        match self.clone_active() {
            Ok(pool) => pool.delete_rbac_sessions_by_username(username),
            Err(emb) => emb.delete_rbac_sessions_by_username(username),
        }
    }

    pub fn load_active_rbac_sessions_json(&self, now_ms: i64) -> Result<Vec<(String, String)>> {
        match self.clone_active() {
            Ok(pool) => pool.load_active_rbac_sessions_json(now_ms),
            Err(emb) => emb.load_active_rbac_sessions_json(now_ms),
        }
    }

    pub fn upsert_account_json(
        &self,
        account_id: &str,
        exchange: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.upsert_account_json(account_id, exchange, updated_at_ms, payload_json),
            Err(emb) => emb.upsert_account_json(account_id, payload_json),
        }
    }

    pub fn delete_account(&self, account_id: &str) -> Result<bool> {
        match self.clone_active() {
            Ok(pool) => pool.delete_account(account_id),
            Err(emb) => emb.delete_account(account_id),
        }
    }

    pub fn load_accounts_json(&self) -> Result<Vec<String>> {
        match self.clone_active() {
            Ok(pool) => pool.load_accounts_json(),
            Err(emb) => emb.load_accounts_json(),
        }
    }

    pub fn upsert_catalog_snapshot_json(
        &self,
        exchange: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.upsert_catalog_snapshot_json(exchange, updated_at_ms, payload_json),
            Err(emb) => emb.upsert_catalog_snapshot_json(exchange, payload_json),
        }
    }

    pub fn load_catalog_snapshots_json(&self) -> Result<Vec<String>> {
        match self.clone_active() {
            Ok(pool) => pool.load_catalog_snapshots_json(),
            Err(emb) => emb.load_catalog_snapshots_json(),
        }
    }

    pub fn upsert_exchange_ledger_json(
        &self,
        account_id: &str,
        exchange: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => {
                pool.upsert_exchange_ledger_json(account_id, exchange, updated_at_ms, payload_json)
            }
            Err(emb) => emb.upsert_exchange_ledger_json(account_id, payload_json),
        }
    }

    pub fn load_exchange_ledgers_json(&self) -> Result<Vec<String>> {
        match self.clone_active() {
            Ok(pool) => pool.load_exchange_ledgers_json(),
            Err(emb) => emb.load_exchange_ledgers_json(),
        }
    }

    pub fn delete_exchange_ledger(&self, account_id: &str) -> Result<bool> {
        match self.clone_active() {
            Ok(pool) => pool.delete_exchange_ledger(account_id),
            Err(emb) => emb.delete_exchange_ledger(account_id),
        }
    }

    pub fn upsert_rule_json(
        &self,
        symbol: &str,
        enabled: bool,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.upsert_rule_json(symbol, enabled, updated_at_ms, payload_json),
            Err(emb) => emb.upsert_rule_json(symbol, payload_json),
        }
    }

    pub fn delete_rule(&self, symbol: &str) -> Result<bool> {
        match self.clone_active() {
            Ok(pool) => pool.delete_rule(symbol),
            Err(emb) => emb.delete_rule(symbol),
        }
    }

    pub fn load_rules_json(&self) -> Result<Vec<String>> {
        match self.clone_active() {
            Ok(pool) => pool.load_rules_json(),
            Err(emb) => emb.load_rules_json(),
        }
    }

    pub fn upsert_instance_json(
        &self,
        instance_id: &str,
        archetype: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => {
                pool.upsert_instance_json(instance_id, archetype, updated_at_ms, payload_json)
            }
            Err(emb) => emb.upsert_instance_json(instance_id, payload_json),
        }
    }

    pub fn delete_instance(&self, instance_id: &str) -> Result<bool> {
        match self.clone_active() {
            Ok(pool) => pool.delete_instance(instance_id),
            Err(emb) => emb.delete_instance(instance_id),
        }
    }

    pub fn load_instances_json(&self) -> Result<Vec<String>> {
        match self.clone_active() {
            Ok(pool) => pool.load_instances_json(),
            Err(emb) => emb.load_instances_json(),
        }
    }

    pub fn upsert_governance_state_json(
        &self,
        state_key: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.upsert_governance_state_json(state_key, updated_at_ms, payload_json),
            Err(emb) => emb.upsert_governance_state_json(state_key, payload_json),
        }
    }

    pub fn load_governance_state_json(&self, state_key: &str) -> Result<Option<String>> {
        match self.clone_active() {
            Ok(pool) => pool.load_governance_state_json(state_key),
            Err(emb) => emb.load_governance_state_json(state_key),
        }
    }

    pub async fn flush_pending_writes_async(&self) {
        if let Ok(pool) = self.clone_active() {
            pool.flush_pending_writes_async().await;
        }
    }

    /// 单事务原子提交 `executions` + `round_trips` + `round_trip_executions`，并同步维护内存热滑窗上限（消除未建链孤儿成交与倒置崩溃窗口）。
    pub fn persist_execution_with_round_trip(
        &self,
        exec: &ExecutionReport,
        rt_and_link: Option<(
            &arb_ledger::CanonicalRoundTrip,
            &arb_ledger::RoundTripExecutionLink,
        )>,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.persist_execution_with_round_trip(exec, rt_and_link),
            Err(emb) => emb.persist_execution_with_round_trip(exec, rt_and_link),
        }
    }

    /// 单事务原子持久化成交回报及可选闭环实体与关联链接（支持开平仓建链、未归属成交及权威手续费回灌更新）。
    pub fn persist_execution_and_round_trip(
        &self,
        exec: &ExecutionReport,
        rt: Option<&arb_ledger::CanonicalRoundTrip>,
        link: Option<&arb_ledger::RoundTripExecutionLink>,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.persist_execution_and_round_trip(exec, rt, link),
            Err(emb) => emb.persist_execution_and_round_trip(exec, rt, link),
        }
    }

    /// 强制对底层水合内存缓存（`HydratedGovernanceCache` / `EmbeddedRedbBackend` `mem.v7`）执行 `pinned_exec_ids ∪ latest 4,096` 热滑窗裁剪。
    pub fn enforce_hot_history_bounds(&self) {
        match self.clone_active() {
            Ok(pool) => pool.enforce_hot_history_bounds(),
            Err(emb) => emb.enforce_hot_history_bounds(),
        }
    }

    pub fn upsert_round_trip(
        &self,
        rt: &arb_ledger::CanonicalRoundTrip,
        link: Option<&arb_ledger::RoundTripExecutionLink>,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.upsert_round_trip(rt, link),
            Err(emb) => emb.upsert_round_trip(rt, link),
        }
    }

    /// 单事务批量持久化驻留规范闭环与关联成交链接（供启动水合 Step 2 一次性钉住活跃及热保留闭环）。
    pub fn batch_upsert_round_trips(
        &self,
        rts: &[arb_ledger::CanonicalRoundTrip],
        links: &[arb_ledger::RoundTripExecutionLink],
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.batch_upsert_round_trips(rts, links),
            Err(emb) => emb.batch_upsert_round_trips(rts, links),
        }
    }

    pub fn upsert_round_trip_funding_event(
        &self,
        rt: &arb_ledger::CanonicalRoundTrip,
        ev: &arb_ledger::AuthoritativeFundingEvent,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.upsert_round_trip_funding_event(rt, ev),
            Err(emb) => emb.upsert_round_trip_funding_event(rt, ev),
        }
    }

    pub fn load_round_trips(&self) -> Result<Vec<arb_ledger::CanonicalRoundTrip>> {
        match self.clone_active() {
            Ok(pool) => pool.load_round_trips(),
            Err(emb) => emb.load_round_trips(),
        }
    }

    pub fn load_round_trip_execution_links(
        &self,
    ) -> Result<Vec<arb_ledger::RoundTripExecutionLink>> {
        match self.clone_active() {
            Ok(pool) => pool.load_round_trip_execution_links(),
            Err(emb) => emb.load_round_trip_execution_links(),
        }
    }

    pub fn load_round_trip_funding_events(
        &self,
    ) -> Result<Vec<arb_ledger::AuthoritativeFundingEvent>> {
        match self.clone_active() {
            Ok(pool) => pool.load_round_trip_funding_events(),
            Err(emb) => emb.load_round_trip_funding_events(),
        }
    }

    pub fn load_all_executions_unbounded(&self) -> Result<Vec<ExecutionReport>> {
        match self.clone_active() {
            Ok(pool) => pool.load_all_executions_unbounded(),
            Err(emb) => emb.load_all_executions_unbounded(),
        }
    }

    pub async fn load_all_executions_unbounded_async(&self) -> Result<Vec<ExecutionReport>> {
        match self.clone_active() {
            Ok(pool) => pool.load_all_executions_unbounded_async().await,
            Err(emb) => emb.load_all_executions_unbounded(),
        }
    }

    /// 热启动专用成交加载：PostgreSQL 与嵌入式 `redb` 模式下均直接返回水合内存热滑窗缓存（`pinned_exec_ids ∪ latest 4,096`，零全表 SQL / 全盘 `redb` 扫描）。
    pub fn load_hot_executions_for_hydration(&self) -> Result<Vec<ExecutionReport>> {
        match self.clone_active() {
            Ok(pool) => Ok(pool.load_hot_executions_cached()),
            Err(emb) => Ok(emb.load_hot_executions_cached()),
        }
    }

    /// 单事务原子落盘已归档闭环快照（含实例摘要、账户小时桶切片与事件墓碑）并按 `evicted_round_trip_ids` 精准删除已驱逐闭环及关联记录。
    pub fn archive_and_prune_round_trips(
        &self,
        updated_at_ms: i64,
        archived_snapshot_json: &str,
        evicted_round_trip_ids: &[Uuid],
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.archive_and_prune_round_trips(
                updated_at_ms,
                archived_snapshot_json,
                evicted_round_trip_ids,
            ),
            Err(emb) => {
                emb.archive_and_prune_round_trips(archived_snapshot_json, evicted_round_trip_ids)
            }
        }
    }

    /// 仅供离线全量重建使用：单事务原子替换闭环表与已归档账本摘要基线。
    pub fn replace_all_round_trips(
        &self,
        updated_at_ms: i64,
        rts: &[arb_ledger::CanonicalRoundTrip],
        links: &[arb_ledger::RoundTripExecutionLink],
        events: &[arb_ledger::AuthoritativeFundingEvent],
        archived_snapshot_json: &str,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.replace_all_round_trips(
                updated_at_ms,
                rts,
                links,
                events,
                archived_snapshot_json,
            ),
            Err(emb) => emb.replace_all_round_trips(rts, links, events, archived_snapshot_json),
        }
    }

    /// 仅追加持久化已核准模型记录（禁止覆盖既有 `model_hash`）。
    pub fn insert_validation_model(&self, rec: &arb_types::ApprovedModelRecord) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.insert_validation_model(rec),
            Err(emb) => emb.insert_validation_model(rec),
        }
    }

    /// 唯一允许的单向变更：永久撤销指定已登记模型。
    pub fn revoke_validation_model_status(&self, model_hash: &str) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.revoke_validation_model_status(model_hash),
            Err(emb) => emb.revoke_validation_model_status(model_hash),
        }
    }

    pub fn load_validation_models(&self) -> Result<Vec<arb_types::ApprovedModelRecord>> {
        match self.clone_active() {
            Ok(pool) => pool.load_validation_models(),
            Err(emb) => emb.load_validation_models(),
        }
    }

    /// 仅追加持久化经验成本表（禁止覆盖既有 `version`）。
    pub fn insert_cost_model(&self, table: &arb_types::EmpiricalCostTable) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.insert_cost_model(table),
            Err(emb) => emb.insert_cost_model(table),
        }
    }

    /// 唯一允许的单向变更：永久撤销指定经验成本表并置过期。
    pub fn revoke_cost_model_status(&self, version: &str) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.revoke_cost_model_status(version),
            Err(emb) => emb.revoke_cost_model_status(version),
        }
    }

    pub fn load_cost_models(&self) -> Result<Vec<arb_types::EmpiricalCostTable>> {
        match self.clone_active() {
            Ok(pool) => pool.load_cost_models(),
            Err(emb) => emb.load_cost_models(),
        }
    }

    /// 仅追加持久化服务端签封验证报告（禁止覆盖既有 `report_id`）。
    pub fn insert_validation_report(
        &self,
        report: &arb_types::VerifiableValidationReport,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.insert_validation_report(report),
            Err(emb) => emb.insert_validation_report(report),
        }
    }

    pub fn load_validation_reports(&self) -> Result<Vec<arb_types::VerifiableValidationReport>> {
        match self.clone_active() {
            Ok(pool) => pool.load_validation_reports(),
            Err(emb) => emb.load_validation_reports(),
        }
    }

    /// 列出全部 K 线前向模拟试跑账本。
    pub fn list_kline_trial_ledgers(
        &self,
    ) -> Result<Vec<arb_strategy::screening_lab::KlineTrialLedgerState>> {
        match self.clone_active() {
            Ok(pool) => pool.list_kline_trial_ledgers(),
            Err(emb) => emb.list_kline_trial_ledgers(),
        }
    }

    /// 新增或更新单个 K 线前向模拟试跑账本。
    pub fn upsert_kline_trial_ledger(
        &self,
        ledger: &arb_strategy::screening_lab::KlineTrialLedgerState,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.upsert_kline_trial_ledger(ledger),
            Err(emb) => emb.upsert_kline_trial_ledger(ledger),
        }
    }

    /// 批量原子写入多个 K 线前向模拟试跑账本（单条多行 SQL，避免公网 PG 逐行往返积压）。
    pub fn upsert_kline_trial_ledgers_batch(
        &self,
        ledgers: &[arb_strategy::screening_lab::KlineTrialLedgerState],
    ) -> Result<()> {
        if ledgers.is_empty() {
            return Ok(());
        }
        match self.clone_active() {
            Ok(pool) => pool.upsert_kline_trial_ledgers_batch(ledgers),
            Err(emb) => {
                for l in ledgers {
                    emb.upsert_kline_trial_ledger(l)?;
                }
                Ok(())
            }
        }
    }

    /// 删除指定 K 线前向模拟试跑账本。
    pub fn delete_kline_trial_ledger(&self, strategy_id: &str) -> Result<bool> {
        match self.clone_active() {
            Ok(pool) => pool.delete_kline_trial_ledger(strategy_id),
            Err(emb) => emb.delete_kline_trial_ledger(strategy_id),
        }
    }

    /// 获取最近一次已落库的研究初筛实验室报告。
    pub fn latest_kline_lab_run(
        &self,
    ) -> Result<Option<arb_strategy::screening_lab::ScreeningLabReport>> {
        match self.clone_active() {
            Ok(pool) => pool.latest_kline_lab_run(),
            Err(emb) => emb.latest_kline_lab_run(),
        }
    }

    /// 保存一次完整的 36 家族研究初筛实验室报告。
    pub fn save_kline_lab_run(
        &self,
        report: &arb_strategy::screening_lab::ScreeningLabReport,
    ) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.save_kline_lab_run(report),
            Err(emb) => emb.save_kline_lab_run(report),
        }
    }

    pub fn insert_opportunity(&self, opp: &ArbitrageOpportunity) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.insert_opportunity(opp),
            Err(emb) => emb.insert_opportunity(opp),
        }
    }

    pub fn load_recent_opportunities(&self, limit: usize) -> Result<Vec<ArbitrageOpportunity>> {
        match self.clone_active() {
            Ok(pool) => pool.load_recent_opportunities(limit),
            Err(emb) => emb.load_recent_opportunities(limit),
        }
    }

    pub fn count_opportunities(&self) -> Result<u64> {
        match self.clone_active() {
            Ok(pool) => pool.count_opportunities(),
            Err(emb) => emb.count_opportunities(),
        }
    }

    pub async fn maintain_opportunity_retention_async(&self) -> Result<usize> {
        match self.clone_active() {
            Ok(pool) => pool.maintain_opportunity_retention_async().await,
            Err(emb) => {
                let cutoff_ms =
                    Utc::now().timestamp_millis() - OPPORTUNITY_RETENTION_DAYS * MS_PER_UTC_DAY;
                emb.maintain_opportunity_retention(cutoff_ms)
            }
        }
    }

    pub fn clear_opportunities(&self) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.clear_opportunities(),
            Err(emb) => emb.clear_opportunities(),
        }
    }

    pub fn clear_runtime_history(&self) -> Result<()> {
        match self.clone_active() {
            Ok(pool) => pool.clear_runtime_history(),
            Err(emb) => emb.clear_runtime_history(),
        }
    }
}

impl ConfigVersionPersistHook for RelationalStore {
    fn load_config_versions(&self, limit: usize) -> Result<Vec<ConfigVersionRecord>> {
        RelationalStore::load_config_versions(self, limit)
    }

    fn insert_config_version(&self, record: &ConfigVersionRecord) -> Result<()> {
        RelationalStore::insert_config_version(self, record)
    }
}

impl CatalogPersistHook for RelationalStore {
    fn load_catalog_snapshots_json(&self) -> Result<Vec<String>> {
        RelationalStore::load_catalog_snapshots_json(self)
    }

    fn upsert_catalog_snapshot_json(
        &self,
        exchange: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        RelationalStore::upsert_catalog_snapshot_json(self, exchange, updated_at_ms, payload_json)
    }
}

impl PositionPersistHook for RelationalStore {
    fn load_positions(&self, limit: usize) -> Result<Vec<HedgedPosition>> {
        RelationalStore::load_positions(self, limit)
    }

    fn upsert_position(&self, pos: &HedgedPosition) -> Result<()> {
        RelationalStore::upsert_position(self, pos)
    }
}

pub fn validate_control_plane_outbound_urls(cfg: &SystemConfig) -> Result<()> {
    for ep in [
        &cfg.exchanges.binance,
        &cfg.exchanges.okx,
        &cfg.exchanges.bybit,
        &cfg.exchanges.astralx,
        &cfg.exchanges.hotcoin,
        &cfg.exchanges.hyperliquid,
    ] {
        crate::security::validate_outbound_exchange_url(&ep.spot_rest_url, false)?;
        crate::security::validate_outbound_exchange_url(&ep.perp_rest_url, false)?;
        crate::security::validate_outbound_exchange_url(&ep.spot_ws_url, true)?;
        crate::security::validate_outbound_exchange_url(&ep.perp_ws_url, true)?;
    }
    crate::security::validate_webhook_url(&cfg.alerts.feishu_webhook_url, "feishu")?;
    crate::security::validate_webhook_url(&cfg.alerts.slack_webhook_url, "slack")?;
    Ok(())
}

#[derive(Debug, Clone)]
pub enum WalPersistenceOp {
    Execution(Box<ExecutionReport>),
    Audit(AuditEntry),
    Opportunity(Box<ArbitrageOpportunity>),
}

#[derive(Clone)]
pub struct AuditStore {
    entries: Arc<Mutex<VecDeque<AuditEntry>>>,
    db: RelationalStore,
    async_wal: Arc<RwLock<Option<arb_runtime::AsyncBatchWriter<WalPersistenceOp>>>>,
    observability: Option<crate::observability::SystemObservability>,
    /// 异步 WAL 队列满载主动丢弃计数（严禁满载时回退为同步 `redb` / DB 阻塞写盘）。
    shed_count: Arc<AtomicU64>,
}

impl Default for AuditStore {
    fn default() -> Self {
        Self::new_with_db(RelationalStore::default())
    }
}

impl AuditStore {
    pub fn new_with_db(db: RelationalStore) -> Self {
        let initial = db.load_recent_audits(200).unwrap_or_default();
        let mut loaded = VecDeque::with_capacity(200);
        for item in initial {
            loaded.push_back(item);
        }
        Self {
            entries: Arc::new(Mutex::new(loaded)),
            db,
            async_wal: Arc::new(RwLock::new(None)),
            observability: None,
            shed_count: Arc::new(AtomicU64::new(0)),
        }
    }

    /// 返回异步 WAL 通道满载时主动丢弃的非治理流水累计次数。
    pub fn shed_count(&self) -> u64 {
        self.shed_count.load(Ordering::Relaxed)
    }

    fn record_wal_queue_full(&self, op_kind: &'static str) {
        let total_shed = self.shed_count.fetch_add(1, Ordering::Relaxed) + 1;
        let msg = format!(
            "AsyncBatchWriter queue saturated; shed {op_kind} (total_shed={total_shed}) without synchronous disk fallback"
        );
        if let Some(ref obs) = self.observability {
            obs.record_db_error("async_wal_queue_full", msg.clone());
        }
        if total_shed == 1 || total_shed.is_multiple_of(128) {
            warn!(op_kind = %op_kind, total_shed = total_shed, "{msg}");
        }
    }

    pub fn reload_from_db(&self) {
        if let Ok(rows) = self.db.load_recent_audits(200) {
            let mut guard = self.entries.lock();
            guard.clear();
            for item in rows {
                guard.push_back(item);
            }
        }
    }

    pub fn attach_observability(&mut self, obs: crate::observability::SystemObservability) {
        self.observability = Some(obs);
    }

    pub fn start_async_wal_pipeline(
        &self,
        capacity: usize,
        max_batch_size: usize,
        flush_interval_ms: u64,
    ) -> arb_runtime::AsyncWalTelemetry {
        let db_bg = self.db.clone();
        let obs_bg = self.observability.clone();
        let writer = arb_runtime::AsyncBatchWriter::spawn_async(
            capacity,
            max_batch_size,
            flush_interval_ms,
            move |batch| {
                let db_task = db_bg.clone();
                let obs_task = obs_bg.clone();
                async move {
                    if let Err(err) = db_task.insert_wal_batch_async(batch).await {
                        if let Some(ref obs) = obs_task {
                            obs.record_db_error("wal_batch_commit", err.to_string());
                        } else {
                            warn!("Async WAL batch commit error: {}", err);
                        }
                    }
                }
            },
        );
        let tel = writer.telemetry().clone();
        *self.async_wal.write() = Some(writer);
        tel
    }

    pub fn record(
        &self,
        actor: impl Into<String>,
        category: impl Into<String>,
        action: impl Into<String>,
        summary: impl Into<String>,
        config_version: u64,
    ) -> AuditEntry {
        let entry = AuditEntry {
            id: Uuid::new_v4(),
            timestamp_ms: Utc::now().timestamp_millis(),
            actor: actor.into(),
            category: category.into(),
            action: action.into(),
            summary: summary.into(),
            config_version,
        };
        {
            let mut guard = self.entries.lock();
            if guard.len() >= 200 {
                guard.pop_back();
            }
            guard.push_front(entry.clone());
        }
        let writer_opt = self.async_wal.read().clone();
        if let Some(writer) = writer_opt {
            if writer
                .try_enqueue(WalPersistenceOp::Audit(entry.clone()))
                .is_err()
            {
                self.record_wal_queue_full("audit_entry");
            }
        } else {
            let _ = self.db.insert_audit(&entry);
        }
        entry
    }

    pub fn persist_execution(&self, report: &ExecutionReport) {
        let writer_opt = self.async_wal.read().clone();
        if let Some(writer) = writer_opt {
            if writer
                .try_enqueue(WalPersistenceOp::Execution(Box::new(report.clone())))
                .is_err()
            {
                self.record_wal_queue_full("execution_report");
            }
        } else {
            let _ = self.db.insert_execution(report);
        }
    }

    pub fn persist_opportunity(&self, opp: &ArbitrageOpportunity) {
        let writer_opt = self.async_wal.read().clone();
        if let Some(writer) = writer_opt {
            if writer
                .try_enqueue(WalPersistenceOp::Opportunity(Box::new(opp.clone())))
                .is_err()
            {
                static SHED_COUNT: AtomicU64 = AtomicU64::new(0);
                let dropped = SHED_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
                if dropped == 1 || dropped.is_multiple_of(500) {
                    warn!(
                        shed_opportunities_total = dropped,
                        "Async WAL queue saturated; shedding transient opportunity DB write"
                    );
                }
            }
        } else {
            let _ = self.db.insert_opportunity(opp);
        }
    }

    pub fn recent_entries(&self) -> Vec<AuditEntry> {
        self.entries.lock().iter().cloned().collect()
    }

    /// 优雅停机前排空异步 WAL 队列：释放写入端句柄唤醒后台刷盘协程，并等待在途批次清零。
    pub async fn shutdown_and_flush_async(&self) {
        let writer_opt = self.async_wal.write().take();
        let Some(writer) = writer_opt else {
            return;
        };
        let tel = writer.telemetry().clone();
        drop(writer);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while tel.snapshot().pending_queue_depth > 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}

/// 以 `0600` 权限临时文件 + `fsync` + 原子 `rename` 持久化已脱敏的 `runtime_config.toml`。
pub fn write_sanitized_toml_atomic(target_path: &Path, sanitized_toml: &str) -> Result<()> {
    use anyhow::Context;
    use std::io::Write;

    if let Some(parent) = target_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!("failed to create runtime config directory {}", parent.display())
            })?;
        }
    }
    let file_name = target_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("runtime_config.toml");
    let tmp_name = format!(".{}.tmp.{}", file_name, Uuid::new_v4().simple());
    let tmp_path = target_path.with_file_name(tmp_name);

    let mut open_opts = std::fs::OpenOptions::new();
    open_opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open_opts.mode(0o600);
    }
    let write_res = (|| -> Result<()> {
        let mut file = open_opts
            .open(&tmp_path)
            .with_context(|| format!("failed to open temp config {}", tmp_path.display()))?;
        file.write_all(sanitized_toml.as_bytes())?;
        file.sync_all()?;
        drop(file);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600));
        }
        std::fs::rename(&tmp_path, target_path).with_context(|| {
            format!(
                "failed to atomically rename {} -> {}",
                tmp_path.display(),
                target_path.display()
            )
        })?;
        Ok(())
    })();
    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    write_res
}

impl arb_security::RbacStorageBackend for RelationalStore {
    fn load_rbac_users_json(&self) -> anyhow::Result<Vec<String>> {
        RelationalStore::load_rbac_users_json(self)
    }

    fn upsert_rbac_user_json(&self, username: &str, payload_json: &str) -> anyhow::Result<()> {
        RelationalStore::upsert_rbac_user_json(self, username, payload_json)
    }

    fn delete_rbac_user(&self, username: &str) -> anyhow::Result<()> {
        RelationalStore::delete_rbac_user(self, username).map(|_| ())
    }

    fn load_active_rbac_sessions_json(&self, now_ms: i64) -> anyhow::Result<Vec<(String, String)>> {
        RelationalStore::load_active_rbac_sessions_json(self, now_ms)
    }

    fn upsert_rbac_session_json(
        &self,
        token_hmac: &str,
        username: &str,
        expires_at_ms: i64,
        payload_json: &str,
    ) -> anyhow::Result<()> {
        RelationalStore::upsert_rbac_session_json(
            self,
            token_hmac,
            username,
            expires_at_ms,
            payload_json,
        )
    }

    fn delete_rbac_session(&self, token_hmac: &str) -> anyhow::Result<()> {
        RelationalStore::delete_rbac_session(self, token_hmac).map(|_| ())
    }

    fn delete_rbac_sessions_by_username(&self, username: &str) -> anyhow::Result<()> {
        RelationalStore::delete_rbac_sessions_by_username(self, username).map(|_| ())
    }

    fn load_deleted_rbac_usernames(&self) -> anyhow::Result<Vec<String>> {
        const TOMBSTONE_KEY: &str = "rbac_deleted_usernames_v1";
        let Some(raw) = RelationalStore::load_governance_state_json(self, TOMBSTONE_KEY)? else {
            return Ok(Vec::new());
        };
        let map: std::collections::BTreeMap<String, i64> = serde_json::from_str(&raw)?;
        Ok(map.into_keys().collect())
    }

    fn insert_deleted_rbac_username(
        &self,
        username: &str,
        deleted_at_ms: i64,
    ) -> anyhow::Result<()> {
        const TOMBSTONE_KEY: &str = "rbac_deleted_usernames_v1";
        let mut map: std::collections::BTreeMap<String, i64> =
            match RelationalStore::load_governance_state_json(self, TOMBSTONE_KEY)? {
                Some(raw) => serde_json::from_str(&raw).unwrap_or_default(),
                None => std::collections::BTreeMap::new(),
            };
        map.insert(username.trim().to_lowercase(), deleted_at_ms);
        let raw = serde_json::to_string(&map)?;
        RelationalStore::upsert_governance_state_json(self, TOMBSTONE_KEY, deleted_at_ms, &raw)
    }

    fn remove_deleted_rbac_username(&self, username: &str) -> anyhow::Result<()> {
        const TOMBSTONE_KEY: &str = "rbac_deleted_usernames_v1";
        let Some(existing) = RelationalStore::load_governance_state_json(self, TOMBSTONE_KEY)?
        else {
            return Ok(());
        };
        let mut map: std::collections::BTreeMap<String, i64> =
            serde_json::from_str(&existing).unwrap_or_default();
        if map.remove(&username.trim().to_lowercase()).is_some() {
            let raw = serde_json::to_string(&map)?;
            let now_ms = chrono::Utc::now().timestamp_millis();
            RelationalStore::upsert_governance_state_json(self, TOMBSTONE_KEY, now_ms, &raw)?;
        }
        Ok(())
    }
}

impl arb_ledger::LedgerStorageBackend for RelationalStore {
    fn load_exchange_ledgers_json(&self) -> anyhow::Result<Vec<String>> {
        RelationalStore::load_exchange_ledgers_json(self)
    }

    fn upsert_exchange_ledger_json(
        &self,
        account_id: &str,
        exchange: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> anyhow::Result<()> {
        RelationalStore::upsert_exchange_ledger_json(
            self,
            account_id,
            exchange,
            updated_at_ms,
            payload_json,
        )
    }

    fn delete_exchange_ledger(&self, account_id: &str) -> anyhow::Result<bool> {
        RelationalStore::delete_exchange_ledger(self, account_id)
    }
}

/// 辅助校验乐观锁（CAS）版本号：当调用方显式携带 `expected_version` 且与当前版本不一致时拒绝写入。
pub fn verify_cas_version(
    entity: &'static str,
    id: &str,
    current_version: u64,
    expected_version: Option<u64>,
) -> std::result::Result<u64, OptimisticLockError> {
    if let Some(exp) = expected_version {
        if exp != current_version {
            return Err(OptimisticLockError {
                entity,
                id: id.to_string(),
                expected: exp,
                actual: current_version,
            });
        }
    }
    Ok(current_version.saturating_add(1))
}
