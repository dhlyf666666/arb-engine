//! 纯 Rust 嵌入式 ACID 存储后端（基于 `redb` B+Tree 与内存索引）：
//! 彻底取代 C 语言依赖 `rusqlite`（`libsqlite3-sys`），供离线开发、确定性重启恢复单测及新旧表导入单测使用。

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::time::Instant;

use anyhow::{Context, Result};
use parking_lot::RwLock;
use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};

use crate::alerts::SystemAlert;
use crate::persistence::cloud_sql::DatabaseTableCounts;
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

/// 纯 Rust 嵌入式存储引擎（无 `data_dir` 时为纯内存模式，指定 `data_dir` 时实时落盘 `arbitrage_v7.redb`）。
pub struct EmbeddedRedbBackend {
    db: Option<Database>,
    mem: RwLock<InMemoryTables>,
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
        Ok(Self {
            db: Some(db),
            mem: RwLock::new(tables),
            db_path_label: db_file.to_string_lossy().to_string(),
        })
    }

    fn put_kv(&self, ns: &str, key: &str, val: &str) -> Result<()> {
        self.mem
            .write()
            .v7
            .insert((ns.to_string(), key.to_string()), val.to_string());
        if let Some(ref db) = self.db {
            let composite = format!("{}::{}", ns, key);
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                tbl.insert(composite.as_str(), val)?;
            }
            write_txn.commit()?;
        }
        Ok(())
    }

    /// 仅追加写入（append-only）：若同命名空间键已存在则直接报错拒绝覆盖。
    fn put_kv_append_only(&self, ns: &str, key: &str, val: &str) -> Result<()> {
        {
            let mut guard = self.mem.write();
            let k = (ns.to_string(), key.to_string());
            if guard.v7.contains_key(&k) {
                anyhow::bail!("append-only violation: key '{}::{}' already exists", ns, key);
            }
            guard.v7.insert(k, val.to_string());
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
        Ok(())
    }

    fn remove_kv(&self, ns: &str, key: &str) -> Result<bool> {
        let existed = self
            .mem
            .write()
            .v7
            .remove(&(ns.to_string(), key.to_string()))
            .is_some();
        if let Some(ref db) = self.db {
            let composite = format!("{}::{}", ns, key);
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(V7_KV_TABLE)?;
                let _ = tbl.remove(composite.as_str())?;
            }
            write_txn.commit()?;
        }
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
        self.put_kv("executions", &key, &serde_json::to_string(report)?)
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
        self.put_kv("rbac_users", username, payload_json)
    }

    pub fn delete_rbac_user(&self, username: &str) -> Result<bool> {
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
        let env = StoredSessionEnvelope {
            username: username.to_string(),
            expires_at_ms,
            payload_json: payload_json.to_string(),
        };
        self.put_kv("rbac_sessions", hmac_key, &serde_json::to_string(&env)?)
    }

    pub fn delete_rbac_session(&self, hmac_key: &str) -> Result<bool> {
        self.remove_kv("rbac_sessions", hmac_key)
    }

    pub fn delete_rbac_sessions_by_username(&self, username: &str) -> Result<u64> {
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
        self.put_kv("exchange_accounts", account_id, payload_json)
    }

    pub fn delete_account(&self, account_id: &str) -> Result<bool> {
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
        self.put_kv("routing_rules", symbol, payload_json)
    }

    pub fn delete_rule(&self, symbol: &str) -> Result<bool> {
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
        self.put_kv("strategy_instances", instance_id, payload_json)
    }

    pub fn delete_instance(&self, instance_id: &str) -> Result<bool> {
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

    pub fn upsert_round_trip(
        &self,
        rt: &arb_ledger::CanonicalRoundTrip,
        link: Option<&arb_ledger::RoundTripExecutionLink>,
    ) -> Result<()> {
        self.put_kv(
            "round_trips",
            &rt.round_trip_id.to_string(),
            &serde_json::to_string(rt)?,
        )?;
        if let Some(lk) = link {
            self.put_kv(
                "round_trip_executions",
                &lk.execution_id.to_string(),
                &serde_json::to_string(lk)?,
            )?;
        }
        Ok(())
    }

    pub fn upsert_round_trip_funding_event(
        &self,
        rt: &arb_ledger::CanonicalRoundTrip,
        ev: &arb_ledger::AuthoritativeFundingEvent,
    ) -> Result<()> {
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
        out.sort_by(|a, b| b.updated_at_ms.cmp(&a.updated_at_ms));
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

    pub fn load_all_executions_unbounded(&self) -> Result<Vec<ExecutionReport>> {
        let mut out: Vec<ExecutionReport> = self
            .list_ns_values("executions")
            .into_iter()
            .filter_map(|(_, raw)| serde_json::from_str(&raw).ok())
            .collect();
        out.sort_by_key(|e| (e.timestamp_ms, e.execution_id));
        Ok(out)
    }

    pub fn replace_all_round_trips(
        &self,
        rts: &[arb_ledger::CanonicalRoundTrip],
        links: &[arb_ledger::RoundTripExecutionLink],
        events: &[arb_ledger::AuthoritativeFundingEvent],
    ) -> Result<()> {
        self.clear_ns(&["round_trips", "round_trip_executions"])?;
        for rt in rts {
            self.put_kv(
                "round_trips",
                &rt.round_trip_id.to_string(),
                &serde_json::to_string(rt)?,
            )?;
        }
        for lk in links {
            self.put_kv(
                "round_trip_executions",
                &lk.execution_id.to_string(),
                &serde_json::to_string(lk)?,
            )?;
        }
        for ev in events {
            self.put_kv(
                "round_trip_funding_events",
                &ev.exchange_event_id,
                &serde_json::to_string(ev)?,
            )?;
        }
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
