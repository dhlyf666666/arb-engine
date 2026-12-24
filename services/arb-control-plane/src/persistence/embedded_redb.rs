//! 纯 Rust 嵌入式 ACID 存储后端（基于 `redb` B+Tree 与内存索引）：
//! 彻底取代 C 语言依赖 `rusqlite`（`libsqlite3-sys`），供离线开发、确定性重启恢复单测及新旧表导入单测使用。

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use anyhow::{Context, Result};
use parking_lot::RwLock;
use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};

use crate::alerts::SystemAlert;
use crate::persistence::cloud_sql::{DatabaseTableCounts, OptimisticLockError, HOT_CLOSED_HISTORY_CAP};
use crate::persistence::{AuditEntry, ConfigVersionRecord, WalPersistenceOp};
use crate::positions::{HedgedPosition, PositionStatus};
use crate::types::{ArbitrageOpportunity, ExecutionReport};

const V7_KV_TABLE: TableDefinition<&str, &str> = TableDefinition::new("arb_v7_kv");

/// 单张表在内存与 `redb` 中的复合键命名空间列表。
const ALL_NAMESPACES: &[&str] = &[
    "rbac_users",
    "rbac_sessions",
    "exchange_accounts",
    "routing_rules",
    "strategy_instances",
    "catalog_snapshots",
    "exchange_ledgers",
    "hedged_positions",
    "executions",
    "system_alerts",
    "audit_logs",
    "config_versions",
    "governance_state",
    "opportunities",
    "round_trips",
    "round_trip_executions",
    "round_trip_funding_events",
    "kline_trial_ledgers",
    "kline_lab_runs",
];

#[derive(Default)]
struct InMemoryTables {
    v7: BTreeMap<(String, String), String>,
}

/// 纯 Rust 嵌入式存储引擎（无 `data_dir` 时为纯内存模式，指定 `data_dir` 时强一致先提交 `arbitrage_v7.redb` 再更新内存索引）。
pub struct EmbeddedRedbBackend {
    db: Option<Database>,
    mem: RwLock<InMemoryTables>,
    injected_gov_write_failures: AtomicUsize,
    injected_rt_write_failures: AtomicUsize,
    pub db_path_label: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredSessionEnvelope {
    username: String,
    expires_at_ms: i64,
    payload_json: String,
}

impl EmbeddedRedbBackend {
    /// 创建纯内存模式后端（零磁盘 I/O，适用于高频并发单测）。
    pub fn new_in_memory() -> Result<Self> {
        Ok(Self {
            db: None,
            mem: RwLock::new(InMemoryTables::default()),
            injected_gov_write_failures: AtomicUsize::new(0),
            injected_rt_write_failures: AtomicUsize::new(0),
            db_path_label: "redb://:memory:".to_string(),
        })
    }

    /// 在指定目录打开或创建持久化 `arbitrage_v7.redb` 数据库并加载全量键值到内存索引。
    pub fn open_path(data_dir: Option<&Path>) -> Result<Self> {
        let Some(dir) = data_dir else {
            return Self::new_in_memory();
        };
        fs::create_dir_all(dir)?;
        let db_file = dir.join("arbitrage_v7.redb");
        let db = Database::create(&db_file)
            .with_context(|| format!("failed to open redb database {}", db_file.display()))?;
        {
            let write_txn = db.begin_write()?;
            let _ = write_txn.open_table(V7_KV_TABLE)?;
            write_txn.commit()?;
        }
        let mut tables = InMemoryTables::default();
        {
            let read_txn = db.begin_read()?;
            let tbl = read_txn.open_table(V7_KV_TABLE)?;
            for entry in tbl.iter()? {
                let (k, v) = entry?;
                if let Some((ns, id)) = k.value().split_once("::") {
                    tables
                        .v7
                        .insert((ns.to_string(), id.to_string()), v.value().to_string());
                }
            }
        }
        Self::enforce_hot_history_bounds_on_map(&mut tables.v7);
        Ok(Self {
            db: Some(db),
            mem: RwLock::new(tables),
            injected_gov_write_failures: AtomicUsize::new(0),
            injected_rt_write_failures: AtomicUsize::new(0),
            db_path_label: db_file.to_string_lossy().to_string(),
        })
    }

    /// 注入指定次数的治理态写故障（用于混沌回归测试验证写库失败时内存绝不提前毒化）。
    pub fn inject_governance_write_failures(&self, count: usize) {
        self.injected_gov_write_failures
            .store(count, Ordering::SeqCst);
    }

    /// 注入指定次数的闭环建链写故障（模拟 `insert_execution` 成功后 `upsert_round_trip*` 失败的崩溃前部分提交场景）。
    pub fn inject_round_trip_write_failures(&self, count: usize) {
        self.injected_rt_write_failures
            .store(count, Ordering::SeqCst);
    }

    fn check_injected_round_trip_failure(&self) -> Result<()> {
        let mut cur = self.injected_rt_write_failures.load(Ordering::SeqCst);
        while cur > 0 {
            match self.injected_rt_write_failures.compare_exchange(
                cur,
                cur - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    anyhow::bail!("injected round-trip storage write failure");
                }
                Err(next) => cur = next,
            }
        }
        Ok(())
    }

    fn check_injected_governance_failure(&self) -> Result<()> {
        let mut cur = self.injected_gov_write_failures.load(Ordering::SeqCst);
        while cur > 0 {
            match self.injected_gov_write_failures.compare_exchange(
                cur,
                cur - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    anyhow::bail!("injected governance storage write failure (fail-closed)");
                }
                Err(next) => cur = next,
            }
        }
        Ok(())
    }

    /// 仅供混沌测试直接写入底层持久层以模拟外部进程推进 CAS 版本号。
    pub fn force_raw_kv_for_test(&self, ns: &str, key: &str, val: &str) -> Result<()> {
        self.put_kv(ns, key, val)
    }

    /// 先完成持久化 `redb` 事务提交，成功后再更新进程内存索引（杜绝磁盘提交失败而内存提前脏写）。
    fn put_kv(&self, ns: &str, key: &str, val: &str) -> Result<()> {
        if let Some(ref db) = self.db {
            let composite = format!("{}::{}", ns, key);
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                tbl.insert(composite.as_str(), val)?;
            }
            write_txn.commit()?;
        }
        self.mem
            .write()
            .v7
            .insert((ns.to_string(), key.to_string()), val.to_string());
        Ok(())
    }

    /// 带严格 `version` 乐观锁（CAS）校验的治理实体写入：先核验底层权威版本匹配 `target_version - 1` 并提交 `redb` 事务，
    /// 失败时将内存索引对齐至底层权威记录并返回 `OptimisticLockError`。
    fn put_kv_cas_versioned(
        &self,
        entity: &'static str,
        ns: &str,
        key: &str,
        payload_json: &str,
    ) -> Result<()> {
        self.check_injected_governance_failure()?;
        let parsed: serde_json::Value =
            serde_json::from_str(payload_json).context("invalid governance JSON payload")?;
        let target_ver = parsed
            .get("version")
            .and_then(|v| v.as_u64())
            .unwrap_or(1)
            .max(1);

        let mut guard = self.mem.write();
        let composite = format!("{}::{}", ns, key);
        let authoritative_existing: Option<String> = if let Some(ref db) = self.db {
            let read_txn = db.begin_read()?;
            let tbl = read_txn.open_table(V7_KV_TABLE)?;
            let found = tbl.get(composite.as_str())?.map(|g| g.value().to_string());
            found
        } else {
            guard.v7.get(&(ns.to_string(), key.to_string())).cloned()
        };

        if let Some(ref raw_existing) = authoritative_existing {
            let actual_ver = serde_json::from_str::<serde_json::Value>(raw_existing)
                .ok()
                .and_then(|v| v.get("version").and_then(|n| n.as_u64()))
                .unwrap_or(1)
                .max(1);
            let expected_prev = target_ver.saturating_sub(1);
            if actual_ver != expected_prev {
                guard
                    .v7
                    .insert((ns.to_string(), key.to_string()), raw_existing.clone());
                return Err(OptimisticLockError {
                    entity,
                    id: key.to_string(),
                    expected: expected_prev,
                    actual: actual_ver,
                }
                .into());
            }
        }

        if let Some(ref db) = self.db {
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                tbl.insert(composite.as_str(), payload_json)?;
            }
            write_txn.commit()?;
        }
        guard
            .v7
            .insert((ns.to_string(), key.to_string()), payload_json.to_string());
        Ok(())
    }

    /// 仅追加写入（append-only）：若同命名空间键已存在则直接报错拒绝覆盖。
    fn put_kv_append_only(&self, ns: &str, key: &str, val: &str) -> Result<()> {
        self.check_injected_governance_failure()?;
        let mut guard = self.mem.write();
        let k = (ns.to_string(), key.to_string());
        if guard.v7.contains_key(&k) {
            anyhow::bail!("append-only violation: key '{}::{}' already exists", ns, key);
        }
        if let Some(ref db) = self.db {
            let composite = format!("{}::{}", ns, key);
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                tbl.insert(composite.as_str(), val)?;
            }
            write_txn.commit()?;
        }
        guard.v7.insert(k, val.to_string());
        Ok(())
    }

    fn remove_kv(&self, ns: &str, key: &str) -> Result<bool> {
        if let Some(ref db) = self.db {
            let composite = format!("{}::{}", ns, key);
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                let _ = tbl.remove(composite.as_str())?;
            }
            write_txn.commit()?;
        }
        let existed = self
            .mem
            .write()
            .v7
            .remove(&(ns.to_string(), key.to_string()))
            .is_some();
        Ok(existed)
    }

    fn list_ns_values(&self, ns: &str) -> Vec<(String, String)> {
        let guard = self.mem.read();
        let start = (ns.to_string(), String::new());
        guard
            .v7
            .range(start..)
            .take_while(|((n, _), _)| n == ns)
            .map(|((_, k), v)| (k.clone(), v.clone()))
            .collect()
    }

    fn clear_ns(&self, namespaces: &[&str]) -> Result<()> {
        let keys_to_remove: Vec<(String, String)> = {
            let mut guard = self.mem.write();
            let found: Vec<(String, String)> = guard
                .v7
                .keys()
                .filter(|(n, _)| namespaces.contains(&n.as_str()))
                .cloned()
                .collect();
            for k in &found {
                guard.v7.remove(k);
            }
            found
        };
        if let Some(ref db) = self.db {
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                for (n, k) in keys_to_remove {
                    let composite = format!("{}::{}", n, k);
                    let _ = tbl.remove(composite.as_str())?;
                }
            }
            write_txn.commit()?;
        }
        Ok(())
    }

    pub fn ping_and_version(&self) -> Result<(u64, String)> {
        let started = Instant::now();
        let _ = ALL_NAMESPACES.len();
        let rtt_ms = started.elapsed().as_millis() as u64;
        Ok((rtt_ms, "Embedded Pure-Rust redb v2 (ACID)".to_string()))
    }

    pub fn table_counts(&self) -> Result<DatabaseTableCounts> {
        let count_ns = |ns: &str| self.list_ns_values(ns).len() as u64;
        Ok(DatabaseTableCounts {
            rbac_users: count_ns("rbac_users"),
            exchange_accounts: count_ns("exchange_accounts"),
            routing_rules: count_ns("routing_rules"),
            strategy_instances: count_ns("strategy_instances"),
            config_versions: count_ns("config_versions"),
            executions: count_ns("executions"),
            audit_logs: count_ns("audit_logs"),
            opportunities: count_ns("opportunities"),
        })
    }

    pub fn insert_execution(&self, report: &ExecutionReport) -> Result<()> {
        let key = format!("{:020}:{}", report.timestamp_ms, report.execution_id);
        self.put_kv("executions", &key, &serde_json::to_string(report)?)?;
        self.enforce_hot_history_bounds();
        Ok(())
    }

    /// 强制对内存热缓存 `mem.v7` 执行有界滑窗裁剪：
    /// - 仅当 `governance_state::archived_instance_ledger_summaries` 归档基线已建立落盘后才启用裁剪，保障首次归档前 >4,096 条未建链历史成交 100% 完整进入启动水合；
    /// - 基线建立后，100% 钉住当前驻留闭环（含 `T = 1` 跨日 `Open` 闭环与热保留 `Closed` 闭环）关联的全部成交，其余非钉住成交严格裁剪至最近 `HOT_CLOSED_HISTORY_CAP`（4,096）条（磁盘 `redb` 仍保留全量冷历史供离线全量重建）。
    pub fn enforce_hot_history_bounds(&self) {
        let mut guard = self.mem.write();
        Self::enforce_hot_history_bounds_on_map(&mut guard.v7);
    }

    fn enforce_hot_history_bounds_on_map(v7: &mut BTreeMap<(String, String), String>) {
        // 1. 裁剪已完结对冲仓位，100% 保留活跃敞口仓位
        let pos_start = ("hedged_positions".to_string(), String::new());
        let mut closed_pos_keys: Vec<(i64, (String, String))> = Vec::new();
        for ((ns, k), raw) in v7.range(pos_start..) {
            if ns != "hedged_positions" {
                break;
            }
            if let Ok(pos) = serde_json::from_str::<HedgedPosition>(raw) {
                if !pos.status.is_active_exposure() {
                    closed_pos_keys.push((pos.opened_at_ms, (ns.clone(), k.clone())));
                }
            }
        }
        if closed_pos_keys.len() > HOT_CLOSED_HISTORY_CAP {
            closed_pos_keys.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            for (_, k) in closed_pos_keys
                .into_iter()
                .take(
                    v7.range(("hedged_positions".to_string(), String::new())..)
                        .take_while(|((ns, _), _)| ns == "hedged_positions")
                        .filter(|(_, raw)| {
                            serde_json::from_str::<HedgedPosition>(raw)
                                .is_ok_and(|p| !p.status.is_active_exposure())
                        })
                        .count()
                        .saturating_sub(HOT_CLOSED_HISTORY_CAP),
                )
            {
                v7.remove(&k);
            }
        }

        // 2. 仅在 `archived_instance_ledger_summaries` 归档基线存在后裁剪 `mem.v7` 中的 `executions` 至 `pinned_exec_ids ∪ latest 4,096`
        if !v7.contains_key(&(
            "governance_state".to_string(),
            "archived_instance_ledger_summaries".to_string(),
        )) {
            return;
        }
        let all_exec_entries: Vec<((String, String), Option<uuid::Uuid>)> = v7
            .range(("executions".to_string(), String::new())..)
            .take_while(|((ns, _), _)| ns == "executions")
            .map(|((ns, k), raw)| {
                let eid = k
                    .rsplit_once(':')
                    .and_then(|(_, u)| uuid::Uuid::parse_str(u).ok())
                    .or_else(|| {
                        serde_json::from_str::<ExecutionReport>(raw)
                            .ok()
                            .map(|r| r.execution_id)
                    });
                ((ns.clone(), k.clone()), eid)
            })
            .collect();
        if all_exec_entries.len() <= HOT_CLOSED_HISTORY_CAP {
            return;
        }
        let retained_rt_ids: std::collections::HashSet<uuid::Uuid> = v7
            .range(("round_trips".to_string(), String::new())..)
            .take_while(|((ns, _), _)| ns == "round_trips")
            .filter_map(|((_, k), _)| uuid::Uuid::parse_str(k).ok())
            .collect();
        let pinned_exec_ids: std::collections::HashSet<uuid::Uuid> = v7
            .range(("round_trip_executions".to_string(), String::new())..)
            .take_while(|((ns, _), _)| ns == "round_trip_executions")
            .filter_map(|((_, _), raw)| {
                serde_json::from_str::<arb_ledger::RoundTripExecutionLink>(raw)
                    .ok()
                    .filter(|lk| retained_rt_ids.contains(&lk.round_trip_id))
                    .map(|lk| lk.execution_id)
            })
            .collect();
        let cutoff_idx = all_exec_entries.len() - HOT_CLOSED_HISTORY_CAP;
        for (k, eid_opt) in all_exec_entries.into_iter().take(cutoff_idx) {
            if !eid_opt.is_some_and(|id| pinned_exec_ids.contains(&id)) {
                v7.remove(&k);
            }
        }
    }

    pub fn insert_wal_batch(&self, batch: &[WalPersistenceOp]) -> Result<()> {
        let mut staged = Vec::with_capacity(batch.len());
        for op in batch {
            match op {
                WalPersistenceOp::Execution(r) => {
                    let key = format!("{:020}:{}", r.timestamp_ms, r.execution_id);
                    if let Ok(s) = serde_json::to_string(r) {
                        staged.push(("executions", key, s));
                    }
                }
                WalPersistenceOp::Audit(a) => {
                    let key = format!("{:020}:{}", a.timestamp_ms, a.id);
                    if let Ok(s) = serde_json::to_string(a) {
                        staged.push(("audit_logs", key, s));
                    }
                }
                WalPersistenceOp::Opportunity(o) => {
                    let key = format!("{:020}:{}", o.detected_at_ms, o.id);
                    if let Ok(s) = serde_json::to_string(o) {
                        staged.push(("opportunities", key, s));
                    }
                }
            }
        }
        {
            let mut guard = self.mem.write();
            for (ns, k, v) in &staged {
                guard.v7.insert(((*ns).to_string(), k.clone()), v.clone());
            }
            Self::enforce_hot_history_bounds_on_map(&mut guard.v7);
        }
        if let Some(ref db) = self.db {
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                for (ns, k, v) in &staged {
                    let composite = format!("{}::{}", ns, k);
                    tbl.insert(composite.as_str(), v.as_str())?;
                }
            }
            write_txn.commit()?;
        }
        Ok(())
    }

    pub fn query_executions(
        &self,
        strategy_filter: Option<&str>,
        status_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ExecutionReport>> {
        let mut rows: Vec<ExecutionReport> = self
            .list_ns_values("executions")
            .into_iter()
            .rev()
            .filter_map(|(_, raw)| serde_json::from_str::<ExecutionReport>(&raw).ok())
            .filter(|r| {
                let s_ok = strategy_filter.is_none_or(|sf| {
                    format!("{:?}", r.strategy).eq_ignore_ascii_case(sf)
                });
                let st_ok = status_filter.is_none_or(|stf| {
                    format!("{:?}", r.status).eq_ignore_ascii_case(stf)
                });
                s_ok && st_ok
            })
            .take(limit)
            .collect();
        rows.sort_by_key(|r| std::cmp::Reverse(r.timestamp_ms));
        Ok(rows)
    }

    pub fn upsert_position(&self, pos: &HedgedPosition) -> Result<()> {
        self.put_kv(
            "hedged_positions",
            &pos.id.to_string(),
            &serde_json::to_string(pos)?,
        )
    }

    pub fn load_positions(&self, limit: usize) -> Result<Vec<HedgedPosition>> {
        let mut out: Vec<HedgedPosition> = self
            .list_ns_values("hedged_positions")
            .into_iter()
            .filter_map(|(_, raw)| serde_json::from_str::<HedgedPosition>(&raw).ok())
            .collect();
        out.sort_by(|a, b| {
            let a_open = a.status == PositionStatus::Open;
            let b_open = b.status == PositionStatus::Open;
            b_open
                .cmp(&a_open)
                .then_with(|| b.opened_at_ms.cmp(&a.opened_at_ms))
        });
        out.truncate(limit);
        Ok(out)
    }

    pub fn insert_alert(&self, alert: &SystemAlert) -> Result<()> {
        let key = format!("{:020}:{}", alert.timestamp_ms, alert.id);
        self.put_kv("system_alerts", &key, &serde_json::to_string(alert)?)
    }

    pub fn acknowledge_all_alerts(&self) -> Result<()> {
        let existing = self.list_ns_values("system_alerts");
        for (key, raw) in existing {
            if let Ok(mut parsed) = serde_json::from_str::<SystemAlert>(&raw) {
                if !parsed.acknowledged {
                    parsed.acknowledged = true;
                    let _ = self.put_kv("system_alerts", &key, &serde_json::to_string(&parsed)?);
                }
            }
        }
        Ok(())
    }

    pub fn load_recent_alerts(&self, limit: usize) -> Result<Vec<SystemAlert>> {
        Ok(self
            .list_ns_values("system_alerts")
            .into_iter()
            .rev()
            .filter_map(|(_, raw)| serde_json::from_str::<SystemAlert>(&raw).ok())
            .take(limit)
            .collect())
    }

    pub fn insert_audit(&self, entry: &AuditEntry) -> Result<()> {
        let key = format!("{:020}:{}", entry.timestamp_ms, entry.id);
        self.put_kv("audit_logs", &key, &serde_json::to_string(entry)?)
    }

    pub fn load_recent_audits(&self, limit: usize) -> Result<Vec<AuditEntry>> {
        Ok(self
            .list_ns_values("audit_logs")
            .into_iter()
            .rev()
            .filter_map(|(_, raw)| serde_json::from_str::<AuditEntry>(&raw).ok())
            .take(limit)
            .collect())
    }

    pub fn insert_config_version(&self, rec: &ConfigVersionRecord) -> Result<()> {
        self.check_injected_governance_failure()?;
        let key = format!("{:020}", rec.version);
        self.put_kv("config_versions", &key, &serde_json::to_string(rec)?)
    }

    pub fn load_config_versions(&self, limit: usize) -> Result<Vec<ConfigVersionRecord>> {
        Ok(self
            .list_ns_values("config_versions")
            .into_iter()
            .rev()
            .filter_map(|(_, raw)| serde_json::from_str::<ConfigVersionRecord>(&raw).ok())
            .take(limit)
            .collect())
    }

    pub fn upsert_rbac_user_json(&self, username: &str, payload_json: &str) -> Result<()> {
        self.check_injected_governance_failure()?;
        self.put_kv("rbac_users", username, payload_json)
    }

    pub fn delete_rbac_user(&self, username: &str) -> Result<bool> {
        self.check_injected_governance_failure()?;
        self.remove_kv("rbac_users", username)
    }

    pub fn load_rbac_users_json(&self) -> Result<Vec<String>> {
        Ok(self
            .list_ns_values("rbac_users")
            .into_iter()
            .map(|(_, v)| v)
            .collect())
    }

    pub fn upsert_rbac_session_json(
        &self,
        hmac_key: &str,
        username: &str,
        expires_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        self.check_injected_governance_failure()?;
        let env = StoredSessionEnvelope {
            username: username.to_string(),
            expires_at_ms,
            payload_json: payload_json.to_string(),
        };
        self.put_kv("rbac_sessions", hmac_key, &serde_json::to_string(&env)?)
    }

    pub fn delete_rbac_session(&self, hmac_key: &str) -> Result<bool> {
        self.check_injected_governance_failure()?;
        self.remove_kv("rbac_sessions", hmac_key)
    }

    pub fn delete_rbac_sessions_by_username(&self, username: &str) -> Result<u64> {
        self.check_injected_governance_failure()?;
        let mut removed = 0u64;
        for (hmac_key, raw) in self.list_ns_values("rbac_sessions") {
            let matched = serde_json::from_str::<StoredSessionEnvelope>(&raw)
                .map(|e| e.username == username)
                .unwrap_or_else(|_| {
                    serde_json::from_str::<serde_json::Value>(&raw)
                        .ok()
                        .and_then(|v| v["username"].as_str().map(|u| u == username))
                        .unwrap_or(false)
                });
            if matched && self.remove_kv("rbac_sessions", &hmac_key)? {
                removed += 1;
            }
        }
        Ok(removed)
    }

    pub fn load_active_rbac_sessions_json(&self, now_ms: i64) -> Result<Vec<(String, String)>> {
        let mut active = Vec::new();
        for (hmac_key, raw) in self.list_ns_values("rbac_sessions") {
            if let Ok(env) = serde_json::from_str::<StoredSessionEnvelope>(&raw) {
                if env.expires_at_ms > now_ms {
                    active.push((hmac_key, env.payload_json));
                } else {
                    let _ = self.remove_kv("rbac_sessions", &hmac_key);
                }
            } else if let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) {
                if v["expires_at_ms"].as_i64().unwrap_or(0) > now_ms {
                    active.push((hmac_key, raw));
                }
            }
        }
        Ok(active)
    }

    pub fn upsert_account_json(&self, account_id: &str, payload_json: &str) -> Result<()> {
        self.put_kv_cas_versioned("exchange_account", "exchange_accounts", account_id, payload_json)
    }

    pub fn delete_account(&self, account_id: &str) -> Result<bool> {
        self.check_injected_governance_failure()?;
        self.remove_kv("exchange_accounts", account_id)
    }

    pub fn load_accounts_json(&self) -> Result<Vec<String>> {
        Ok(self
            .list_ns_values("exchange_accounts")
            .into_iter()
            .map(|(_, v)| v)
            .collect())
    }

    pub fn upsert_catalog_snapshot_json(&self, exchange: &str, payload_json: &str) -> Result<()> {
        self.put_kv("catalog_snapshots", exchange, payload_json)
    }

    pub fn load_catalog_snapshots_json(&self) -> Result<Vec<String>> {
        Ok(self
            .list_ns_values("catalog_snapshots")
            .into_iter()
            .map(|(_, v)| v)
            .collect())
    }

    pub fn upsert_exchange_ledger_json(&self, account_id: &str, payload_json: &str) -> Result<()> {
        self.put_kv("exchange_ledgers", account_id, payload_json)
    }

    pub fn load_exchange_ledgers_json(&self) -> Result<Vec<String>> {
        Ok(self
            .list_ns_values("exchange_ledgers")
            .into_iter()
            .map(|(_, v)| v)
            .collect())
    }

    pub fn upsert_governance_state_json(&self, state_key: &str, payload_json: &str) -> Result<()> {
        self.check_injected_governance_failure()?;
        self.put_kv("governance_state", state_key, payload_json)
    }

    pub fn load_governance_state_json(&self, state_key: &str) -> Result<Option<String>> {
        Ok(self
            .mem
            .read()
            .v7
            .get(&("governance_state".to_string(), state_key.to_string()))
            .cloned())
    }

    pub fn delete_exchange_ledger(&self, account_id: &str) -> Result<bool> {
        self.remove_kv("exchange_ledgers", account_id)
    }

    pub fn upsert_rule_json(&self, symbol: &str, payload_json: &str) -> Result<()> {
        self.put_kv_cas_versioned("routing_rule", "routing_rules", symbol, payload_json)
    }

    pub fn delete_rule(&self, symbol: &str) -> Result<bool> {
        self.check_injected_governance_failure()?;
        self.remove_kv("routing_rules", symbol)
    }

    pub fn load_rules_json(&self) -> Result<Vec<String>> {
        Ok(self
            .list_ns_values("routing_rules")
            .into_iter()
            .map(|(_, v)| v)
            .collect())
    }

    pub fn upsert_instance_json(&self, instance_id: &str, payload_json: &str) -> Result<()> {
        self.put_kv_cas_versioned(
            "strategy_instance",
            "strategy_instances",
            instance_id,
            payload_json,
        )
    }

    pub fn delete_instance(&self, instance_id: &str) -> Result<bool> {
        self.check_injected_governance_failure()?;
        self.remove_kv("strategy_instances", instance_id)
    }

    pub fn load_instances_json(&self) -> Result<Vec<String>> {
        Ok(self
            .list_ns_values("strategy_instances")
            .into_iter()
            .map(|(_, v)| v)
            .collect())
    }

    pub fn insert_opportunity(&self, opp: &ArbitrageOpportunity) -> Result<()> {
        let key = format!("{:020}:{}", opp.detected_at_ms, opp.id);
        self.put_kv("opportunities", &key, &serde_json::to_string(opp)?)
    }

    pub fn load_recent_opportunities(&self, limit: usize) -> Result<Vec<ArbitrageOpportunity>> {
        Ok(self
            .list_ns_values("opportunities")
            .into_iter()
            .rev()
            .filter_map(|(_, raw)| serde_json::from_str::<ArbitrageOpportunity>(&raw).ok())
            .take(limit)
            .collect())
    }

    pub fn count_opportunities(&self) -> Result<u64> {
        Ok(self.list_ns_values("opportunities").len() as u64)
    }

    pub fn maintain_opportunity_retention(&self, cutoff_ms: i64) -> Result<usize> {
        let mut removed = 0usize;
        for (key, raw) in self.list_ns_values("opportunities") {
            let ts = serde_json::from_str::<ArbitrageOpportunity>(&raw)
                .map(|o| o.detected_at_ms)
                .unwrap_or(i64::MAX);
            if ts < cutoff_ms && self.remove_kv("opportunities", &key)? {
                removed += 1;
            }
        }
        Ok(removed)
    }

    pub fn clear_opportunities(&self) -> Result<()> {
        self.clear_ns(&["opportunities"])
    }

    pub fn clear_runtime_history(&self) -> Result<()> {
        self.clear_ns(&[
            "executions",
            "opportunities",
            "hedged_positions",
            "exchange_ledgers",
            "system_alerts",
            "audit_logs",
            "config_versions",
            "round_trips",
            "round_trip_executions",
            "round_trip_funding_events",
        ])
    }

    /// 在单一 `redb` ACID 写事务与单把内存锁内原子提交 `executions` + `round_trips` + `round_trip_executions`，
    /// 彻底杜绝部分提交导致的未建链孤儿成交或倒置崩溃窗口。
    pub fn persist_execution_with_round_trip(
        &self,
        exec: &ExecutionReport,
        rt_and_link: Option<(
            &arb_ledger::CanonicalRoundTrip,
            &arb_ledger::RoundTripExecutionLink,
        )>,
    ) -> Result<()> {
        match rt_and_link {
            Some((rt, lk)) => self.persist_execution_and_round_trip(exec, Some(rt), Some(lk)),
            None => self.persist_execution_and_round_trip(exec, None, None),
        }
    }

    /// 在单一 `redb` ACID 写事务内原子写入成交回报及可选的闭环实体与关联链接，并立即维护内存热滑窗上限。
    pub fn persist_execution_and_round_trip(
        &self,
        exec: &ExecutionReport,
        rt: Option<&arb_ledger::CanonicalRoundTrip>,
        link: Option<&arb_ledger::RoundTripExecutionLink>,
    ) -> Result<()> {
        if rt.is_some() {
            self.check_injected_round_trip_failure()?;
        }
        let exec_key = format!("{:020}:{}", exec.timestamp_ms, exec.execution_id);
        let exec_json = serde_json::to_string(exec)?;
        let rt_entry = match rt {
            Some(r) => Some((r.round_trip_id.to_string(), serde_json::to_string(r)?)),
            None => None,
        };
        let link_entry = match link {
            Some(lk) => Some((lk.execution_id.to_string(), serde_json::to_string(lk)?)),
            None => None,
        };

        if let Some(ref db) = self.db {
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                let comp_exec = format!("executions::{exec_key}");
                tbl.insert(comp_exec.as_str(), exec_json.as_str())?;
                if let Some((ref rk, ref rv)) = rt_entry {
                    let comp_rt = format!("round_trips::{rk}");
                    tbl.insert(comp_rt.as_str(), rv.as_str())?;
                }
                if let Some((ref lk, ref lv)) = link_entry {
                    let comp_lk = format!("round_trip_executions::{lk}");
                    tbl.insert(comp_lk.as_str(), lv.as_str())?;
                }
            }
            write_txn.commit()?;
        }

        let mut guard = self.mem.write();
        guard
            .v7
            .insert(("executions".to_string(), exec_key), exec_json);
        if let Some((rk, rv)) = rt_entry {
            guard.v7.insert(("round_trips".to_string(), rk), rv);
        }
        if let Some((lk, lv)) = link_entry {
            guard
                .v7
                .insert(("round_trip_executions".to_string(), lk), lv);
        }
        Self::enforce_hot_history_bounds_on_map(&mut guard.v7);
        Ok(())
    }

    pub fn upsert_round_trip(
        &self,
        rt: &arb_ledger::CanonicalRoundTrip,
        link: Option<&arb_ledger::RoundTripExecutionLink>,
    ) -> Result<()> {
        self.check_injected_round_trip_failure()?;
        let rt_key = rt.round_trip_id.to_string();
        let rt_json = serde_json::to_string(rt)?;
        let link_entry = match link {
            Some(lk) => Some((lk.execution_id.to_string(), serde_json::to_string(lk)?)),
            None => None,
        };
        if let Some(ref db) = self.db {
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                let comp_rt = format!("round_trips::{rt_key}");
                tbl.insert(comp_rt.as_str(), rt_json.as_str())?;
                if let Some((ref lk, ref lv)) = link_entry {
                    let comp_lk = format!("round_trip_executions::{lk}");
                    tbl.insert(comp_lk.as_str(), lv.as_str())?;
                }
            }
            write_txn.commit()?;
        }
        let mut guard = self.mem.write();
        guard.v7.insert(("round_trips".to_string(), rt_key), rt_json);
        if let Some((lk, lv)) = link_entry {
            guard
                .v7
                .insert(("round_trip_executions".to_string(), lk), lv);
        }
        Ok(())
    }

    /// 单一 `redb` ACID 写事务批量回补驻留规范闭环及关联成交链接（消除启动期逐条 fsync 停顿）。
    pub fn batch_upsert_round_trips(
        &self,
        rts: &[arb_ledger::CanonicalRoundTrip],
        links: &[arb_ledger::RoundTripExecutionLink],
    ) -> Result<()> {
        if rts.is_empty() && links.is_empty() {
            return Ok(());
        }
        self.check_injected_round_trip_failure()?;
        let mut rt_entries = Vec::with_capacity(rts.len());
        for r in rts {
            rt_entries.push((r.round_trip_id.to_string(), serde_json::to_string(r)?));
        }
        let mut link_entries = Vec::with_capacity(links.len());
        for lk in links {
            link_entries.push((lk.execution_id.to_string(), serde_json::to_string(lk)?));
        }
        if let Some(ref db) = self.db {
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                for (rk, rv) in &rt_entries {
                    let comp_rt = format!("round_trips::{rk}");
                    tbl.insert(comp_rt.as_str(), rv.as_str())?;
                }
                for (lk, lv) in &link_entries {
                    let comp_lk = format!("round_trip_executions::{lk}");
                    tbl.insert(comp_lk.as_str(), lv.as_str())?;
                }
            }
            write_txn.commit()?;
        }
        let mut guard = self.mem.write();
        for (rk, rv) in rt_entries {
            guard.v7.insert(("round_trips".to_string(), rk), rv);
        }
        for (lk, lv) in link_entries {
            guard
                .v7
                .insert(("round_trip_executions".to_string(), lk), lv);
        }
        Ok(())
    }

    pub fn upsert_round_trip_funding_event(
        &self,
        rt: &arb_ledger::CanonicalRoundTrip,
        ev: &arb_ledger::AuthoritativeFundingEvent,
    ) -> Result<()> {
        self.check_injected_round_trip_failure()?;
        self.put_kv(
            "round_trips",
            &rt.round_trip_id.to_string(),
            &serde_json::to_string(rt)?,
        )?;
        self.put_kv(
            "round_trip_funding_events",
            &ev.exchange_event_id,
            &serde_json::to_string(ev)?,
        )
    }

    pub fn load_round_trips(&self) -> Result<Vec<arb_ledger::CanonicalRoundTrip>> {
        let mut out: Vec<arb_ledger::CanonicalRoundTrip> = self
            .list_ns_values("round_trips")
            .into_iter()
            .filter_map(|(_, raw)| serde_json::from_str(&raw).ok())
            .collect();
        out.sort_by_key(|a| std::cmp::Reverse(a.updated_at_ms));
        Ok(out)
    }

    pub fn load_round_trip_execution_links(
        &self,
    ) -> Result<Vec<arb_ledger::RoundTripExecutionLink>> {
        let mut out: Vec<arb_ledger::RoundTripExecutionLink> = self
            .list_ns_values("round_trip_executions")
            .into_iter()
            .filter_map(|(_, raw)| serde_json::from_str(&raw).ok())
            .collect();
        out.sort_by_key(|l| (l.created_at_ms, l.execution_id));
        Ok(out)
    }

    pub fn load_round_trip_funding_events(
        &self,
    ) -> Result<Vec<arb_ledger::AuthoritativeFundingEvent>> {
        let mut out: Vec<arb_ledger::AuthoritativeFundingEvent> = self
            .list_ns_values("round_trip_funding_events")
            .into_iter()
            .filter_map(|(_, raw)| serde_json::from_str(&raw).ok())
            .collect();
        out.sort_by_key(|e| (e.settled_at_ms, e.exchange_event_id.clone()));
        Ok(out)
    }

    /// 读取常驻内存热滑窗内的成交记录（零全盘 `redb` 扫描，包含全部钉住的活跃/热保留闭环成交 + 最近 4,096 条历史成交）。
    pub fn load_hot_executions_cached(&self) -> Vec<ExecutionReport> {
        let mut out: Vec<ExecutionReport> = self
            .list_ns_values("executions")
            .into_iter()
            .filter_map(|(_, raw)| serde_json::from_str(&raw).ok())
            .collect();
        out.sort_by_key(|e| (e.timestamp_ms, e.execution_id));
        out
    }

    pub fn load_all_executions_unbounded(&self) -> Result<Vec<ExecutionReport>> {
        let raw_entries: Vec<String> = if let Some(ref db) = self.db {
            let read_txn = db.begin_read()?;
            let tbl = read_txn.open_table(V7_KV_TABLE)?;
            let mut out = Vec::new();
            for entry in tbl.iter()? {
                let (k, v) = entry?;
                if k.value().starts_with("executions::") {
                    out.push(v.value().to_string());
                }
            }
            out
        } else {
            self.list_ns_values("executions")
                .into_iter()
                .map(|(_, raw)| raw)
                .collect()
        };
        let mut out: Vec<ExecutionReport> = raw_entries
            .into_iter()
            .filter_map(|raw| serde_json::from_str(&raw).ok())
            .collect();
        out.sort_by_key(|e| (e.timestamp_ms, e.execution_id));
        Ok(out)
    }

    /// 单一 `redb` 写事务原子落盘已归档闭环快照并精准按 `evicted_round_trip_ids` 级联删除已驱逐闭环及关联成交/资金费键（绝不清空在途或热保留闭环）。
    pub fn archive_and_prune_round_trips(
        &self,
        archived_snapshot_json: &str,
        evicted_round_trip_ids: &[uuid::Uuid],
    ) -> Result<()> {
        self.check_injected_governance_failure()?;
        let _: serde_json::Value = serde_json::from_str(archived_snapshot_json)
            .context("invalid archived_instance_ledger_summaries JSON")?;
        let evicted_set: std::collections::HashSet<uuid::Uuid> =
            evicted_round_trip_ids.iter().copied().collect();

        let mut guard = self.mem.write();
        let mut keys_to_remove: Vec<(String, String)> = Vec::new();
        if !evicted_set.is_empty() {
            for rt_id in &evicted_set {
                let k = ("round_trips".to_string(), rt_id.to_string());
                if guard.v7.contains_key(&k) {
                    keys_to_remove.push(k);
                }
            }
            let link_start = ("round_trip_executions".to_string(), String::new());
            for ((ns, k), raw) in guard.v7.range(link_start..) {
                if ns != "round_trip_executions" {
                    break;
                }
                if serde_json::from_str::<arb_ledger::RoundTripExecutionLink>(raw)
                    .is_ok_and(|lk| evicted_set.contains(&lk.round_trip_id))
                {
                    keys_to_remove.push((ns.clone(), k.clone()));
                }
            }
            let fund_start = ("round_trip_funding_events".to_string(), String::new());
            for ((ns, k), raw) in guard.v7.range(fund_start..) {
                if ns != "round_trip_funding_events" {
                    break;
                }
                if serde_json::from_str::<arb_ledger::AuthoritativeFundingEvent>(raw)
                    .is_ok_and(|ev| evicted_set.contains(&ev.round_trip_id))
                {
                    keys_to_remove.push((ns.clone(), k.clone()));
                }
            }
        }

        if let Some(ref db) = self.db {
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                tbl.insert(
                    "governance_state::archived_instance_ledger_summaries",
                    archived_snapshot_json,
                )?;
                for (ns, k) in &keys_to_remove {
                    let composite = format!("{}::{}", ns, k);
                    let _ = tbl.remove(composite.as_str())?;
                }
            }
            write_txn.commit()?;
        }

        guard.v7.insert(
            (
                "governance_state".to_string(),
                "archived_instance_ledger_summaries".to_string(),
            ),
            archived_snapshot_json.to_string(),
        );
        for k in keys_to_remove {
            guard.v7.remove(&k);
        }
        Self::enforce_hot_history_bounds_on_map(&mut guard.v7);
        Ok(())
    }

    /// 仅供离线全量重建使用：在单一 `redb` 写事务内原子替换全部闭环、成交关联、资金费记录及已归档账本摘要基线。
    pub fn replace_all_round_trips(
        &self,
        rts: &[arb_ledger::CanonicalRoundTrip],
        links: &[arb_ledger::RoundTripExecutionLink],
        events: &[arb_ledger::AuthoritativeFundingEvent],
        archived_snapshot_json: &str,
    ) -> Result<()> {
        self.check_injected_governance_failure()?;
        let _: serde_json::Value = serde_json::from_str(archived_snapshot_json)
            .context("invalid archived_instance_ledger_summaries JSON")?;
        let mut new_entries: Vec<(String, String, String)> =
            Vec::with_capacity(rts.len() + links.len() + events.len() + 1);
        new_entries.push((
            "governance_state".to_string(),
            "archived_instance_ledger_summaries".to_string(),
            archived_snapshot_json.to_string(),
        ));
        for rt in rts {
            new_entries.push((
                "round_trips".to_string(),
                rt.round_trip_id.to_string(),
                serde_json::to_string(rt)?,
            ));
        }
        for lk in links {
            new_entries.push((
                "round_trip_executions".to_string(),
                lk.execution_id.to_string(),
                serde_json::to_string(lk)?,
            ));
        }
        for ev in events {
            new_entries.push((
                "round_trip_funding_events".to_string(),
                ev.exchange_event_id.clone(),
                serde_json::to_string(ev)?,
            ));
        }

        let mut guard = self.mem.write();
        let target_ns = [
            "round_trips",
            "round_trip_executions",
            "round_trip_funding_events",
        ];
        let old_keys: Vec<(String, String)> = guard
            .v7
            .keys()
            .filter(|(ns, _)| target_ns.contains(&ns.as_str()))
            .cloned()
            .collect();

        if let Some(ref db) = self.db {
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                for (ns, k) in &old_keys {
                    let composite = format!("{}::{}", ns, k);
                    let _ = tbl.remove(composite.as_str())?;
                }
                for (ns, k, val) in &new_entries {
                    let composite = format!("{}::{}", ns, k);
                    tbl.insert(composite.as_str(), val.as_str())?;
                }
            }
            write_txn.commit()?;
        }

        for k in old_keys {
            guard.v7.remove(&k);
        }
        for (ns, k, val) in new_entries {
            guard.v7.insert((ns, k), val);
        }
        Self::enforce_hot_history_bounds_on_map(&mut guard.v7);
        Ok(())
    }

    /// 仅追加写入已核准模型记录（严禁覆盖既有 `model_hash`）。
    pub fn insert_validation_model(&self, rec: &arb_types::ApprovedModelRecord) -> Result<()> {
        self.put_kv_append_only(
            "validation_models",
            &rec.model_hash,
            &serde_json::to_string(rec)?,
        )
    }

    /// 唯一允许的状态单向变更：将已登记模型的 `revoked` 永久置为 `true`。
    pub fn revoke_validation_model_status(&self, model_hash: &str) -> Result<()> {
        let mut rec: arb_types::ApprovedModelRecord = {
            let guard = self.mem.read();
            let raw = guard
                .v7
                .get(&("validation_models".to_string(), model_hash.to_string()))
                .ok_or_else(|| anyhow::anyhow!("validation model '{}' not found", model_hash))?;
            serde_json::from_str(raw)?
        };
        rec.revoked = true;
        self.put_kv(
            "validation_models",
            model_hash,
            &serde_json::to_string(&rec)?,
        )
    }

    pub fn load_validation_models(&self) -> Result<Vec<arb_types::ApprovedModelRecord>> {
        Ok(self
            .list_ns_values("validation_models")
            .into_iter()
            .filter_map(|(_, raw)| serde_json::from_str(&raw).ok())
            .collect())
    }

    /// 仅追加写入经验成本表（严禁覆盖既有 `version`）。
    pub fn insert_cost_model(&self, table: &arb_types::EmpiricalCostTable) -> Result<()> {
        self.put_kv_append_only("cost_models", &table.version, &serde_json::to_string(table)?)
    }

    /// 唯一允许的状态单向变更：将已登记经验成本表的 `revoked` 永久置为 `true`（保持已签封 `valid_until_ms` 原值不变以维持 HMAC 完整性）。
    pub fn revoke_cost_model_status(&self, version: &str) -> Result<()> {
        let mut tbl: arb_types::EmpiricalCostTable = {
            let guard = self.mem.read();
            let raw = guard
                .v7
                .get(&("cost_models".to_string(), version.to_string()))
                .ok_or_else(|| anyhow::anyhow!("cost model '{}' not found", version))?;
            serde_json::from_str(raw)?
        };
        tbl.revoked = true;
        self.put_kv("cost_models", version, &serde_json::to_string(&tbl)?)
    }

    pub fn load_cost_models(&self) -> Result<Vec<arb_types::EmpiricalCostTable>> {
        Ok(self
            .list_ns_values("cost_models")
            .into_iter()
            .filter_map(|(_, raw)| serde_json::from_str(&raw).ok())
            .collect())
    }

    /// 仅追加写入服务端签封验证报告（严禁覆盖既有 `report_id`）。
    pub fn insert_validation_report(
        &self,
        report: &arb_types::VerifiableValidationReport,
    ) -> Result<()> {
        self.put_kv_append_only(
            "validation_reports",
            &report.report_id,
            &serde_json::to_string(report)?,
        )
    }

    pub fn load_validation_reports(&self) -> Result<Vec<arb_types::VerifiableValidationReport>> {
        Ok(self
            .list_ns_values("validation_reports")
            .into_iter()
            .filter_map(|(_, raw)| serde_json::from_str(&raw).ok())
            .collect())
    }

    pub fn list_kline_trial_ledgers(
        &self,
    ) -> Result<Vec<arb_strategy::screening_lab::KlineTrialLedgerState>> {
        Ok(self
            .list_ns_values("kline_trial_ledgers")
            .into_iter()
            .filter_map(|(_, raw)| serde_json::from_str(&raw).ok())
            .collect())
    }

    pub fn upsert_kline_trial_ledger(
        &self,
        ledger: &arb_strategy::screening_lab::KlineTrialLedgerState,
    ) -> Result<()> {
        self.put_kv(
            "kline_trial_ledgers",
            &ledger.strategy_id,
            &serde_json::to_string(ledger)?,
        )
    }

    pub fn delete_kline_trial_ledger(&self, strategy_id: &str) -> Result<bool> {
        self.check_injected_governance_failure()?;
        self.remove_kv("kline_trial_ledgers", strategy_id)
    }

    pub fn latest_kline_lab_run(
        &self,
    ) -> Result<Option<arb_strategy::screening_lab::ScreeningLabReport>> {
        let mut runs: Vec<arb_strategy::screening_lab::ScreeningLabReport> = self
            .list_ns_values("kline_lab_runs")
            .into_iter()
            .filter_map(|(_, raw)| serde_json::from_str(&raw).ok())
            .collect();
        runs.sort_by_key(|r| r.created_at_ms);
        Ok(runs.pop())
    }

    /// 持久化一次研究初筛报告，并仅保留最新 24 条历史记录防止定时重算无界增长。
    pub fn save_kline_lab_run(
        &self,
        report: &arb_strategy::screening_lab::ScreeningLabReport,
    ) -> Result<()> {
        const MAX_RETAINED_KLINE_LAB_RUNS: usize = 24;
        self.put_kv(
            "kline_lab_runs",
            &report.run_id,
            &serde_json::to_string(report)?,
        )?;
        let rows = self.list_ns_values("kline_lab_runs");
        if rows.len() <= MAX_RETAINED_KLINE_LAB_RUNS {
            return Ok(());
        }
        let mut indexed: Vec<(i64, String)> = rows
            .into_iter()
            .filter_map(|(key, raw)| {
                let ts = serde_json::from_str::<serde_json::Value>(&raw)
                    .ok()?
                    .get("created_at_ms")?
                    .as_i64()?;
                Some((ts, key))
            })
            .collect();
        indexed.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let excess = indexed.len().saturating_sub(MAX_RETAINED_KLINE_LAB_RUNS);
        for (_, key) in indexed.into_iter().take(excess) {
            let _ = self.remove_kv("kline_lab_runs", &key);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn kline_lab_runs_count(&self) -> usize {
        self.list_ns_values("kline_lab_runs").len()
    }
}
