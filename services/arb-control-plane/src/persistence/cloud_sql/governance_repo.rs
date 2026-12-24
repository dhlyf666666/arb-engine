//! `arb_v7_*` 归一化治理仓储（原生单 Runtime 异步 PostgreSQL + 内存水合零阻塞读写 + `version` 乐观锁 CAS）。

use super::*;

fn parse_json_value(raw: &str) -> Result<Value> {
    serde_json::from_str::<Value>(raw).context("invalid governance JSON payload")
}

/// 将数据库权威 SQL `version` 列回填到 JSON 载荷中，防止旧数据缺失 `"version"` 字段时退回 `1` 引发 CAS 冲突死循环。
fn stamp_json_authoritative_version(raw_json: &str, sql_version: i64) -> String {
    let auth_ver = sql_version.max(1) as u64;
    let Ok(mut val) = serde_json::from_str::<Value>(raw_json) else {
        return raw_json.to_string();
    };
    if let Some(obj) = val.as_object_mut() {
        obj.insert("version".to_string(), Value::from(auth_ver));
        return serde_json::to_string(&val).unwrap_or_else(|_| raw_json.to_string());
    }
    raw_json.to_string()
}

fn json_dec_or_zero(v: &Value, key: &str) -> Decimal {
    match v.get(key) {
        Some(Value::String(s)) => s.parse::<Decimal>().unwrap_or(Decimal::ZERO),
        Some(Value::Number(n)) => n.to_string().parse::<Decimal>().unwrap_or(Decimal::ZERO),
        _ => Decimal::ZERO,
    }
}

fn json_opt_dec_field(v: &Value, key: &str) -> Option<Decimal> {
    let node = v.get(key)?;
    if node.is_null() {
        return None;
    }
    match node {
        Value::String(s) => s.parse::<Decimal>().ok(),
        Value::Number(n) => n.to_string().parse::<Decimal>().ok(),
        _ => None,
    }
}

impl CloudSqlPool {
    /// 冷启动或旧表导入后一次性并发水合全部治理配置与近期运行快照到内存镜像。
    #[allow(dead_code)]
    pub(super) async fn hydrate_cache_async(&self) -> Result<()> {
        let next = Self::hydrate_cache_on_pool_async(&self.pool, &self.masked_endpoint).await?;
        *self.cache.write() = next;
        Ok(())
    }

    /// 零 `Arc<CloudSqlPool>` 捕获的纯连接池冷启动水合逻辑：
    /// `archive_and_prune_round_trips` 已物理删除已归档行，`arb_v7_round_trips*` 留存行即为全部活跃 + 未归档闭环，100% 无截断加载！
    pub(super) async fn hydrate_cache_on_pool_async(
        pool: &PgPool,
        masked_endpoint: &str,
    ) -> Result<HydratedGovernanceCache> {
        let now_ms = Utc::now().timestamp_millis();
        let _ = sqlx::query("DELETE FROM arb_v7_rbac_sessions WHERE expires_at_ms <= $1")
            .bind(now_ms)
            .execute(pool)
            .await;

        let (
            users_rows,
            sess_rows,
            acc_rows,
            rule_rows,
            inst_rows,
            cat_rows,
            led_rows,
            pos_rows,
            alert_rows,
            audit_rows,
            cfg_rows,
            gov_rows,
            exec_rows,
            opp_rows,
        ) = tokio::try_join!(
            sqlx::query("SELECT username, payload::TEXT FROM arb_v7_rbac_users ORDER BY username ASC")
                .fetch_all(pool),
            sqlx::query("SELECT hmac_key, username, expires_at_ms, payload::TEXT FROM arb_v7_rbac_sessions WHERE expires_at_ms > $1")
                .bind(now_ms)
                .fetch_all(pool),
            sqlx::query("SELECT account_id, version, payload::TEXT FROM arb_v7_exchange_accounts ORDER BY account_id ASC")
                .fetch_all(pool),
            sqlx::query("SELECT symbol, version, payload::TEXT FROM arb_v7_routing_rules ORDER BY symbol ASC")
                .fetch_all(pool),
            sqlx::query("SELECT instance_id, version, payload::TEXT FROM arb_v7_strategy_instances ORDER BY instance_id ASC")
                .fetch_all(pool),
            sqlx::query("SELECT exchange, payload::TEXT FROM arb_v7_catalog_snapshots ORDER BY exchange ASC")
                .fetch_all(pool),
            sqlx::query("SELECT account_id, payload::TEXT FROM arb_v7_exchange_ledgers ORDER BY account_id ASC")
                .fetch_all(pool),
            sqlx::query(
                "SELECT payload::TEXT FROM arb_v7_hedged_positions WHERE status = 'open'
                 UNION ALL
                 SELECT payload::TEXT FROM (
                     SELECT payload::TEXT FROM arb_v7_hedged_positions
                     WHERE status != 'open'
                     ORDER BY opened_at_ms DESC
                     LIMIT 4096
                 ) closed_pos",
            )
            .fetch_all(pool),
            sqlx::query("SELECT payload::TEXT FROM arb_v7_system_alerts ORDER BY timestamp_ms DESC LIMIT 200")
                .fetch_all(pool),
            sqlx::query("SELECT payload::TEXT FROM arb_v7_audit_logs ORDER BY timestamp_ms DESC LIMIT 250")
                .fetch_all(pool),
            sqlx::query("SELECT version, timestamp_ms, actor, note, toml_snapshot FROM arb_v7_config_versions ORDER BY version DESC LIMIT 100")
                .fetch_all(pool),
            sqlx::query("SELECT state_key, payload::TEXT FROM arb_v7_governance_state ORDER BY state_key ASC")
                .fetch_all(pool),
            sqlx::query(
                "SELECT payload::TEXT FROM (
                     SELECT e.execution_id, e.timestamp_ms, e.payload
                     FROM arb_v7_executions e
                     WHERE EXISTS (
                         SELECT 1
                         FROM arb_v7_round_trip_executions l
                         INNER JOIN arb_v7_round_trips rt ON rt.round_trip_id = l.round_trip_id
                         WHERE l.execution_id::TEXT = e.execution_id
                     )
                     OR NOT EXISTS (
                         SELECT 1
                         FROM arb_v7_governance_state
                         WHERE state_key = 'archived_instance_ledger_summaries'
                     )
                     UNION
                     SELECT execution_id, timestamp_ms, payload
                     FROM (
                         SELECT execution_id, timestamp_ms, payload
                         FROM arb_v7_executions
                         ORDER BY timestamp_ms DESC
                         LIMIT 4096
                     ) recent
                 ) hot_execs
                 ORDER BY timestamp_ms ASC",
            )
            .fetch_all(pool),
            sqlx::query("SELECT payload::TEXT FROM arb_v7_opportunities ORDER BY detected_at_ms DESC LIMIT 200")
                .fetch_all(pool),
        )?;
        let (rt_rows, rt_link_rows, rt_fund_rows, val_model_rows, cost_model_rows, val_report_rows, kline_trial_rows, kline_lab_rows) =
            tokio::try_join!(
                sqlx::query(
                    "SELECT payload::TEXT FROM arb_v7_round_trips ORDER BY updated_at_ms ASC"
                )
                .fetch_all(pool),
                sqlx::query(
                    "SELECT l.round_trip_id, l.execution_id, l.role, l.created_at_ms
                     FROM arb_v7_round_trip_executions l
                     INNER JOIN arb_v7_round_trips rt ON rt.round_trip_id = l.round_trip_id"
                )
                .fetch_all(pool),
                sqlx::query(
                    "SELECT f.payload::TEXT
                     FROM arb_v7_round_trip_funding_events f
                     INNER JOIN arb_v7_round_trips rt ON rt.round_trip_id = f.round_trip_id
                     ORDER BY f.settled_at_ms ASC",
                )
                .fetch_all(pool),
                sqlx::query("SELECT payload::TEXT FROM arb_v7_validation_models")
                    .fetch_all(pool),
                sqlx::query("SELECT payload::TEXT FROM arb_v7_cost_models")
                    .fetch_all(pool),
                sqlx::query("SELECT payload::TEXT FROM arb_v7_validation_reports")
                    .fetch_all(pool),
                sqlx::query("SELECT payload::TEXT FROM arb_v7_kline_trial_ledgers ORDER BY strategy_id ASC")
                    .fetch_all(pool),
                sqlx::query("SELECT payload::TEXT FROM arb_v7_kline_lab_runs ORDER BY created_at_ms DESC LIMIT 1")
                    .fetch_all(pool),
            )?;

        let counts = Self::query_table_counts_on_pool(pool, masked_endpoint)
            .await
            .unwrap_or_default();
        let mut next = HydratedGovernanceCache {
            last_counts: counts,
            ..Default::default()
        };
        for r in users_rows {
            if let (Ok(k), Ok(v)) = (r.try_get::<String, _>(0), r.try_get::<String, _>(1)) {
                next.rbac_users.insert(k, v);
            }
        }
        for r in sess_rows {
            if let (Ok(hk), Ok(u), Ok(exp), Ok(v)) = (
                r.try_get::<String, _>(0),
                r.try_get::<String, _>(1),
                r.try_get::<i64, _>(2),
                r.try_get::<String, _>(3),
            ) {
                next.rbac_sessions.insert(hk, (u, exp, v));
            }
        }
        for r in acc_rows {
            if let (Ok(k), Ok(ver), Ok(v)) = (
                r.try_get::<String, _>(0),
                r.try_get::<i64, _>(1),
                r.try_get::<String, _>(2),
            ) {
                next.accounts
                    .insert(k, stamp_json_authoritative_version(&v, ver));
            }
        }
        for r in rule_rows {
            if let (Ok(k), Ok(ver), Ok(v)) = (
                r.try_get::<String, _>(0),
                r.try_get::<i64, _>(1),
                r.try_get::<String, _>(2),
            ) {
                next.rules
                    .insert(k, stamp_json_authoritative_version(&v, ver));
            }
        }
        for r in inst_rows {
            if let (Ok(k), Ok(ver), Ok(v)) = (
                r.try_get::<String, _>(0),
                r.try_get::<i64, _>(1),
                r.try_get::<String, _>(2),
            ) {
                next.instances
                    .insert(k, stamp_json_authoritative_version(&v, ver));
            }
        }
        for r in cat_rows {
            if let (Ok(k), Ok(v)) = (r.try_get::<String, _>(0), r.try_get::<String, _>(1)) {
                next.catalogs.insert(k, v);
            }
        }
        for r in led_rows {
            if let (Ok(k), Ok(v)) = (r.try_get::<String, _>(0), r.try_get::<String, _>(1)) {
                next.ledgers.insert(k, v);
            }
        }
        for r in pos_rows {
            if let Ok(raw) = r.try_get::<String, _>(0) {
                if let Ok(pos) = serde_json::from_str::<HedgedPosition>(&raw) {
                    next.positions.insert(pos.id.to_string(), pos);
                }
            }
        }
        for r in alert_rows {
            if let Ok(raw) = r.try_get::<String, _>(0) {
                if let Ok(al) = serde_json::from_str::<SystemAlert>(&raw) {
                    next.alerts.push(al);
                }
            }
        }
        for r in audit_rows {
            if let Ok(raw) = r.try_get::<String, _>(0) {
                if let Ok(au) = serde_json::from_str::<AuditEntry>(&raw) {
                    next.audits.push(au);
                }
            }
        }
        for r in cfg_rows {
            if let (Ok(ver), Ok(ts), Ok(actor), Ok(note), Ok(toml_snapshot)) = (
                r.try_get::<i64, _>(0),
                r.try_get::<i64, _>(1),
                r.try_get::<String, _>(2),
                r.try_get::<String, _>(3),
                r.try_get::<String, _>(4),
            ) {
                next.config_versions.push(ConfigVersionRecord {
                    version: ver.max(0) as u64,
                    timestamp_ms: ts,
                    actor,
                    note,
                    toml_snapshot,
                });
            }
        }
        for r in gov_rows {
            if let (Ok(k), Ok(v)) = (r.try_get::<String, _>(0), r.try_get::<String, _>(1)) {
                next.governance_state.insert(k, v);
            }
        }
        let mut all_exec_vec = Vec::with_capacity(exec_rows.len());
        for r in exec_rows {
            if let Ok(raw) = r.try_get::<String, _>(0) {
                if let Ok(ex) = serde_json::from_str::<ExecutionReport>(&raw) {
                    next.all_executions.insert(ex.execution_id, ex.clone());
                    all_exec_vec.push(ex);
                }
            }
        }
        for ex in all_exec_vec.into_iter().rev().take(2000) {
            next.recent_executions.push(ex);
        }
        for r in rt_rows {
            if let Ok(raw) = r.try_get::<String, _>(0) {
                if let Ok(rt) = serde_json::from_str::<arb_ledger::CanonicalRoundTrip>(&raw) {
                    next.round_trips.insert(rt.round_trip_id, rt);
                }
            }
        }
        for r in rt_link_rows {
            if let (Ok(rt_id), Ok(exec_id), Ok(role_s), Ok(created_at_ms)) = (
                r.try_get::<uuid::Uuid, _>(0),
                r.try_get::<uuid::Uuid, _>(1),
                r.try_get::<String, _>(2),
                r.try_get::<i64, _>(3),
            ) {
                let role = match role_s.as_str() {
                    "exit" => arb_types::ExecutionRole::Exit,
                    "rollback" => arb_types::ExecutionRole::Rollback,
                    "atomic" => arb_types::ExecutionRole::Atomic,
                    _ => arb_types::ExecutionRole::Entry,
                };
                next.round_trip_links.insert(
                    exec_id,
                    arb_ledger::RoundTripExecutionLink {
                        round_trip_id: rt_id,
                        execution_id: exec_id,
                        role,
                        created_at_ms,
                    },
                );
            }
        }
        for r in rt_fund_rows {
            if let Ok(raw) = r.try_get::<String, _>(0) {
                if let Ok(ev) = serde_json::from_str::<arb_ledger::AuthoritativeFundingEvent>(&raw) {
                    next.round_trip_funding_events
                        .insert(ev.exchange_event_id.clone(), ev);
                }
            }
        }
        for r in val_model_rows {
            if let Ok(raw) = r.try_get::<String, _>(0) {
                if let Ok(rec) = serde_json::from_str::<arb_types::ApprovedModelRecord>(&raw) {
                    next.validation_models.insert(rec.model_hash.clone(), rec);
                }
            }
        }
        for r in cost_model_rows {
            if let Ok(raw) = r.try_get::<String, _>(0) {
                if let Ok(tbl) = serde_json::from_str::<arb_types::EmpiricalCostTable>(&raw) {
                    next.cost_models.insert(tbl.version.clone(), tbl);
                }
            }
        }
        for r in val_report_rows {
            if let Ok(raw) = r.try_get::<String, _>(0) {
                if let Ok(rep) = serde_json::from_str::<arb_types::VerifiableValidationReport>(&raw)
                {
                    next.validation_reports.insert(rep.report_id.clone(), rep);
                }
            }
        }
        for r in kline_trial_rows {
            if let Ok(raw) = r.try_get::<String, _>(0) {
                if let Ok(ledger) =
                    serde_json::from_str::<arb_strategy::screening_lab::KlineTrialLedgerState>(&raw)
                {
                    next.kline_trial_ledgers
                        .insert(ledger.strategy_id.clone(), ledger);
                }
            }
        }
        for r in kline_lab_rows {
            if let Ok(raw) = r.try_get::<String, _>(0) {
                if let Ok(rep) =
                    serde_json::from_str::<arb_strategy::screening_lab::ScreeningLabReport>(&raw)
                {
                    next.latest_kline_lab_run = Some(rep);
                }
            }
        }
        for r in opp_rows {
            if let Ok(raw) = r.try_get::<String, _>(0) {
                if let Ok(op) = serde_json::from_str::<ArbitrageOpportunity>(&raw) {
                    next.recent_opportunities.push(op);
                }
            }
        }
        next.enforce_hot_history_bounds();
        Ok(next)
    }

    #[allow(dead_code)]
    pub(super) async fn apply_async_mutation(&self, cmd: AsyncPgMutation) -> Result<()> {
        self.worker_ctx().apply_async_mutation(cmd).await
    }
}

impl PgWriteWorkerCtx {
    /// 在独立 `arb-pg-authority-rt` 有界后台协程中执行单条非治理态流水写入命令（仅持有无环 `PgWriteWorkerCtx`）。
    pub(super) async fn apply_async_mutation(&self, cmd: AsyncPgMutation) -> Result<()> {
        let now_ms = Utc::now().timestamp_millis();
        match cmd {
            AsyncPgMutation::UpsertCatalog {
                exchange,
                updated_at_ms,
                payload_json,
            } => {
                let val = parse_json_value(&payload_json)?;
                sqlx::query(
                    "INSERT INTO arb_v7_catalog_snapshots (exchange, updated_at_ms, payload)
                     VALUES ($1, $2, $3)
                     ON CONFLICT (exchange) DO UPDATE SET updated_at_ms = EXCLUDED.updated_at_ms, payload = EXCLUDED.payload",
                )
                .bind(&exchange)
                .bind(updated_at_ms)
                .bind(&val)
                .execute(&self.pool)
                .await?;
            }
            AsyncPgMutation::UpsertLedger {
                account_id,
                exchange,
                updated_at_ms,
                payload_json,
            } => {
                let val = parse_json_value(&payload_json)?;
                sqlx::query(
                    "INSERT INTO arb_v7_exchange_ledgers (account_id, exchange, updated_at_ms, payload)
                     VALUES ($1, $2, $3, $4)
                     ON CONFLICT (account_id) DO UPDATE SET exchange = EXCLUDED.exchange, updated_at_ms = EXCLUDED.updated_at_ms, payload = EXCLUDED.payload",
                )
                .bind(&account_id)
                .bind(&exchange)
                .bind(updated_at_ms)
                .bind(&val)
                .execute(&self.pool)
                .await?;
            }
            AsyncPgMutation::DeleteLedger { account_id } => {
                sqlx::query("DELETE FROM arb_v7_exchange_ledgers WHERE account_id = $1")
                    .bind(&account_id)
                    .execute(&self.pool)
                    .await?;
            }
            AsyncPgMutation::UpsertPosition { pos } => {
                self.upsert_position_pg_async(&pos).await?;
            }
            AsyncPgMutation::InsertAlert { alert } => {
                let val = serde_json::to_value(&*alert)?;
                sqlx::query(
                    "INSERT INTO arb_v7_system_alerts (alert_id, timestamp_ms, severity, acknowledged, payload)
                     VALUES ($1, $2, $3, $4, $5)
                     ON CONFLICT (alert_id) DO UPDATE SET acknowledged = EXCLUDED.acknowledged, payload = EXCLUDED.payload",
                )
                .bind(alert.id.to_string())
                .bind(alert.timestamp_ms)
                .bind(alert.severity.as_str())
                .bind(alert.acknowledged)
                .bind(&val)
                .execute(&self.pool)
                .await?;
            }
            AsyncPgMutation::AckAllAlerts => {
                sqlx::query(
                    "UPDATE arb_v7_system_alerts
                     SET acknowledged = TRUE,
                         payload = jsonb_set(payload, '{acknowledged}', 'true'::jsonb, true)
                     WHERE acknowledged = FALSE",
                )
                .execute(&self.pool)
                .await?;
            }
            AsyncPgMutation::InsertAudit { entry } => {
                let val = serde_json::to_value(&entry)?;
                sqlx::query(
                    "INSERT INTO arb_v7_audit_logs (id, timestamp_ms, actor, category, config_version, payload)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     ON CONFLICT (id) DO NOTHING",
                )
                .bind(entry.id.to_string())
                .bind(entry.timestamp_ms)
                .bind(&entry.actor)
                .bind(&entry.category)
                .bind(entry.config_version as i64)
                .bind(&val)
                .execute(&self.pool)
                .await?;
            }
            AsyncPgMutation::FlushBarrier { ack } => {
                let _ = ack.send(());
            }
            AsyncPgMutation::InsertExecution { report } => {
                self.insert_execution_pg_async(&report).await?;
            }
            AsyncPgMutation::UpsertKlineTrialLedger { ledger } => {
                let payload = serde_json::to_string(&*ledger)?;
                sqlx::query(
                    "INSERT INTO arb_v7_kline_trial_ledgers (
                        strategy_id, family, venue, timeframe, gate_tier, enabled, circuit_broken,
                        equity_usd, max_drawdown_pct, trades_count, last_evaluated_bar_close_ms,
                        version, updated_at_ms, payload
                    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 1, $12, $13::jsonb)
                    ON CONFLICT (strategy_id) DO UPDATE SET
                        enabled = EXCLUDED.enabled,
                        circuit_broken = EXCLUDED.circuit_broken,
                        equity_usd = EXCLUDED.equity_usd,
                        max_drawdown_pct = EXCLUDED.max_drawdown_pct,
                        trades_count = EXCLUDED.trades_count,
                        last_evaluated_bar_close_ms = EXCLUDED.last_evaluated_bar_close_ms,
                        version = arb_v7_kline_trial_ledgers.version + 1,
                        updated_at_ms = EXCLUDED.updated_at_ms,
                        payload = EXCLUDED.payload",
                )
                .bind(&ledger.strategy_id)
                .bind(ledger.family.as_key())
                .bind(ledger.venue.as_str())
                .bind(ledger.timeframe.as_str())
                .bind(&ledger.gate_tier)
                .bind(ledger.enabled)
                .bind(ledger.circuit_broken)
                .bind(ledger.equity_usd)
                .bind(ledger.max_drawdown_pct)
                .bind(ledger.trades_count as i64)
                .bind(ledger.last_evaluated_bar_close_ms)
                .bind(now_ms)
                .bind(&payload)
                .execute(&self.pool)
                .await?;
            }
            AsyncPgMutation::UpsertKlineTrialLedgersBatch { ledgers } => {
                if !ledgers.is_empty() {
                    let mut qb: QueryBuilder<'_, sqlx::Postgres> = QueryBuilder::new(
                        "INSERT INTO arb_v7_kline_trial_ledgers (
                            strategy_id, family, venue, timeframe, gate_tier, enabled, circuit_broken,
                            equity_usd, max_drawdown_pct, trades_count, last_evaluated_bar_close_ms,
                            version, updated_at_ms, payload
                        ) ",
                    );
                    qb.push_values(ledgers.iter(), |mut b, ledger| {
                        let payload =
                            serde_json::to_string(ledger).unwrap_or_else(|_| "{}".to_string());
                        b.push_bind(&ledger.strategy_id)
                            .push_bind(ledger.family.as_key())
                            .push_bind(ledger.venue.as_str())
                            .push_bind(ledger.timeframe.as_str())
                            .push_bind(&ledger.gate_tier)
                            .push_bind(ledger.enabled)
                            .push_bind(ledger.circuit_broken)
                            .push_bind(ledger.equity_usd)
                            .push_bind(ledger.max_drawdown_pct)
                            .push_bind(ledger.trades_count as i64)
                            .push_bind(ledger.last_evaluated_bar_close_ms)
                            .push_bind(1i64)
                            .push_bind(now_ms)
                            .push_bind(payload)
                            .push_unseparated("::jsonb");
                    });
                    qb.push(
                        " ON CONFLICT (strategy_id) DO UPDATE SET
                            enabled = EXCLUDED.enabled,
                            circuit_broken = EXCLUDED.circuit_broken,
                            equity_usd = EXCLUDED.equity_usd,
                            max_drawdown_pct = EXCLUDED.max_drawdown_pct,
                            trades_count = EXCLUDED.trades_count,
                            last_evaluated_bar_close_ms = EXCLUDED.last_evaluated_bar_close_ms,
                            version = arb_v7_kline_trial_ledgers.version + 1,
                            updated_at_ms = EXCLUDED.updated_at_ms,
                            payload = EXCLUDED.payload",
                    );
                    qb.build().execute(&self.pool).await?;
                }
            }
            AsyncPgMutation::InsertKlineLabRun { report } => {
                let payload = serde_json::to_string(&*report)?;
                let passed_all = report.funnel_counts.get(6).copied().unwrap_or(0) as i32;
                sqlx::query(
                    "INSERT INTO arb_v7_kline_lab_runs (
                        run_id, venue, lookback_days, candidates_count, passed_all_count, created_at_ms, payload
                    ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
                    ON CONFLICT (run_id) DO NOTHING",
                )
                .bind(&report.run_id)
                .bind(report.venue.as_str())
                .bind(report.lookback_days as i32)
                .bind(report.total_candidates as i32)
                .bind(passed_all)
                .bind(report.created_at_ms)
                .bind(&payload)
                .execute(&self.pool)
                .await?;
                sqlx::query(
                    "DELETE FROM arb_v7_kline_lab_runs
                     WHERE run_id IN (
                         SELECT run_id
                         FROM arb_v7_kline_lab_runs
                         ORDER BY created_at_ms DESC
                         OFFSET 24
                     )",
                )
                .execute(&self.pool)
                .await?;
            }
            AsyncPgMutation::InsertOpportunity { opp } => {
                self.insert_opportunity_pg_async(&opp).await?;
            }
            AsyncPgMutation::ClearOpportunities => {
                sqlx::query("TRUNCATE TABLE arb_v7_opportunities")
                    .execute(&self.pool)
                    .await?;
            }
            AsyncPgMutation::ClearRuntimeHistory => {
                sqlx::raw_sql(
                    "TRUNCATE TABLE arb_v7_executions;
                     TRUNCATE TABLE arb_v7_opportunities;
                     TRUNCATE TABLE arb_v7_hedged_positions;
                     TRUNCATE TABLE arb_v7_exchange_ledgers;
                     TRUNCATE TABLE arb_v7_system_alerts;
                     TRUNCATE TABLE arb_v7_audit_logs;
                     TRUNCATE TABLE arb_v7_config_versions;
                     TRUNCATE TABLE arb_v7_round_trip_executions;
                     TRUNCATE TABLE arb_v7_round_trips CASCADE;
                     TRUNCATE TABLE arb_v7_round_trip_funding_events;",
                )
                .execute(&self.pool)
                .await?;
            }
        }
        Ok(())
    }
}

impl CloudSqlPool {
    // --- 治理态 Write-Through PG 权威源接口（先提交 PostgreSQL 并核验 CAS `rows_affected() == 1`，成功后再更新内存镜像） ---

    pub fn upsert_rbac_user_json(&self, username: &str, payload_json: &str) -> Result<()> {
        let val = parse_json_value(payload_json)?;
        let role = val["role"].as_str().unwrap_or("viewer").to_string();
        let enabled = val["enabled"].as_bool().unwrap_or(true);
        let explicit_ver = val.get("version").and_then(|v| v.as_u64()).map(|v| v as i64);
        let now_ms = Utc::now().timestamp_millis();

        let username_owned = username.to_string();
        let cache = Arc::clone(&self.cache);
        let pool_ref = self.pool.clone();
        self.execute_governance_write_through("upsert_rbac_user", move || {
            let pool = pool_ref.clone();
            let cache = Arc::clone(&cache);
            let username = username_owned.clone();
            let val = val.clone();
            let role = role.clone();
            async move {
                let res = sqlx::query(
                    "INSERT INTO arb_v7_rbac_users (username, role, enabled, version, updated_at_ms, payload)
                     VALUES ($1, $2, $3, COALESCE($4, 1), $5, $6)
                     ON CONFLICT (username) DO UPDATE SET
                        role = EXCLUDED.role,
                        enabled = EXCLUDED.enabled,
                        version = CASE
                            WHEN $4 IS NOT NULL THEN EXCLUDED.version
                            ELSE arb_v7_rbac_users.version + 1
                        END,
                        updated_at_ms = EXCLUDED.updated_at_ms,
                        payload = EXCLUDED.payload
                     WHERE $4 IS NULL OR arb_v7_rbac_users.version = EXCLUDED.version - 1",
                )
                .bind(&username)
                .bind(&role)
                .bind(enabled)
                .bind(explicit_ver)
                .bind(now_ms)
                .bind(&val)
                .execute(&pool)
                .await?;
                if res.rows_affected() != 1 {
                    let row = sqlx::query(
                        "SELECT version, payload::TEXT FROM arb_v7_rbac_users WHERE username = $1",
                    )
                    .bind(&username)
                    .fetch_optional(&pool)
                    .await?;
                    let actual = if let Some(r) = row {
                        let ver = r.try_get::<i64, _>(0).unwrap_or(1).max(0) as u64;
                        if let Ok(raw) = r.try_get::<String, _>(1) {
                            cache.write().rbac_users.insert(username.clone(), raw);
                        }
                        ver
                    } else {
                        cache.write().rbac_users.remove(&username);
                        0
                    };
                    let exp = explicit_ver.unwrap_or(1).max(1) as u64 - 1;
                    return Err(OptimisticLockError {
                        entity: "rbac_user",
                        id: username,
                        expected: exp,
                        actual,
                    }
                    .into());
                }
                Ok(())
            }
        })?;
        self.cache
            .write()
            .rbac_users
            .insert(username.to_string(), payload_json.to_string());
        Ok(())
    }

    pub fn delete_rbac_user(&self, username: &str) -> Result<bool> {
        let username_owned = username.to_string();
        let pool_ref = self.pool.clone();
        let deleted = self.execute_governance_write_through("delete_rbac_user", move || {
            let pool = pool_ref.clone();
            let uname = username_owned.clone();
            async move {
                let res = sqlx::query("DELETE FROM arb_v7_rbac_users WHERE username = $1")
                    .bind(&uname)
                    .execute(&pool)
                    .await?;
                Ok(res.rows_affected() > 0)
            }
        })?;
        let removed_mem = self.cache.write().rbac_users.remove(username).is_some();
        Ok(deleted || removed_mem)
    }

    pub fn load_rbac_users_json(&self) -> Result<Vec<String>> {
        Ok(self.cache.read().rbac_users.values().cloned().collect())
    }

    pub fn upsert_rbac_session_json(
        &self,
        hmac_key: &str,
        username: &str,
        expires_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        let val = parse_json_value(payload_json)?;
        let hmac_owned = hmac_key.to_string();
        let username_owned = username.to_string();
        let pool_ref = self.pool.clone();
        self.execute_governance_write_through("upsert_rbac_session", move || {
            let pool = pool_ref.clone();
            let hk = hmac_owned.clone();
            let uname = username_owned.clone();
            let val = val.clone();
            async move {
                sqlx::query(
                    "INSERT INTO arb_v7_rbac_sessions (hmac_key, username, expires_at_ms, payload)
                     VALUES ($1, $2, $3, $4)
                     ON CONFLICT (hmac_key) DO UPDATE SET
                        username = EXCLUDED.username,
                        expires_at_ms = EXCLUDED.expires_at_ms,
                        payload = EXCLUDED.payload",
                )
                .bind(&hk)
                .bind(&uname)
                .bind(expires_at_ms)
                .bind(&val)
                .execute(&pool)
                .await?;
                Ok(())
            }
        })?;
        self.cache.write().rbac_sessions.insert(
            hmac_key.to_string(),
            (
                username.to_string(),
                expires_at_ms,
                payload_json.to_string(),
            ),
        );
        Ok(())
    }

    pub fn delete_rbac_session(&self, hmac_key: &str) -> Result<bool> {
        let hmac_owned = hmac_key.to_string();
        let pool_ref = self.pool.clone();
        let deleted = self.execute_governance_write_through("delete_rbac_session", move || {
            let pool = pool_ref.clone();
            let hk = hmac_owned.clone();
            async move {
                let res = sqlx::query("DELETE FROM arb_v7_rbac_sessions WHERE hmac_key = $1")
                    .bind(&hk)
                    .execute(&pool)
                    .await?;
                Ok(res.rows_affected() > 0)
            }
        })?;
        let removed_mem = self.cache.write().rbac_sessions.remove(hmac_key).is_some();
        Ok(deleted || removed_mem)
    }

    pub fn delete_rbac_sessions_by_username(&self, username: &str) -> Result<u64> {
        let username_owned = username.to_string();
        let pool_ref = self.pool.clone();
        let pg_deleted =
            self.execute_governance_write_through("delete_rbac_sessions_by_user", move || {
                let pool = pool_ref.clone();
                let uname = username_owned.clone();
                async move {
                    let res = sqlx::query("DELETE FROM arb_v7_rbac_sessions WHERE username = $1")
                        .bind(&uname)
                        .execute(&pool)
                        .await?;
                    Ok(res.rows_affected())
                }
            })?;
        let mut guard = self.cache.write();
        let before = guard.rbac_sessions.len();
        guard
            .rbac_sessions
            .retain(|_, (u, _, _)| u.as_str() != username);
        let removed_mem = before.saturating_sub(guard.rbac_sessions.len()) as u64;
        Ok(pg_deleted.max(removed_mem))
    }

    pub fn load_active_rbac_sessions_json(&self, now_ms: i64) -> Result<Vec<(String, String)>> {
        let mut guard = self.cache.write();
        guard.rbac_sessions.retain(|_, (_, exp, _)| *exp > now_ms);
        Ok(guard
            .rbac_sessions
            .iter()
            .map(|(k, (_, _, payload))| (k.clone(), payload.clone()))
            .collect())
    }

    pub fn upsert_account_json(
        &self,
        account_id: &str,
        exchange: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        let val = parse_json_value(payload_json)?;
        let env = val["environment"].as_str().unwrap_or("mainnet").to_string();
        let enabled = val["enabled"].as_bool().unwrap_or(true);
        let target_ver = val["version"].as_u64().unwrap_or(1).max(1);

        let account_id_owned = account_id.to_string();
        let exchange_owned = exchange.to_string();
        let cache = Arc::clone(&self.cache);
        let pool_ref = self.pool.clone();
        self.execute_governance_write_through("upsert_account", move || {
            let pool = pool_ref.clone();
            let cache = Arc::clone(&cache);
            let account_id = account_id_owned.clone();
            let exchange = exchange_owned.clone();
            let val = val.clone();
            let env = env.clone();
            async move {
                let res = sqlx::query(
                    "INSERT INTO arb_v7_exchange_accounts (account_id, exchange, environment, enabled, version, updated_at_ms, payload)
                     VALUES ($1, $2, $3, $4, $5, $6, $7)
                     ON CONFLICT (account_id) DO UPDATE SET
                        exchange = EXCLUDED.exchange,
                        environment = EXCLUDED.environment,
                        enabled = EXCLUDED.enabled,
                        version = EXCLUDED.version,
                        updated_at_ms = EXCLUDED.updated_at_ms,
                        payload = EXCLUDED.payload
                     WHERE arb_v7_exchange_accounts.version = EXCLUDED.version - 1",
                )
                .bind(&account_id)
                .bind(&exchange)
                .bind(&env)
                .bind(enabled)
                .bind(target_ver as i64)
                .bind(updated_at_ms)
                .bind(&val)
                .execute(&pool)
                .await?;
                if res.rows_affected() != 1 {
                    let row = sqlx::query(
                        "SELECT version, payload::TEXT FROM arb_v7_exchange_accounts WHERE account_id = $1",
                    )
                    .bind(&account_id)
                    .fetch_optional(&pool)
                    .await?;
                    let actual = if let Some(r) = row {
                        let ver = r.try_get::<i64, _>(0).unwrap_or(1).max(0) as u64;
                        if let Ok(raw) = r.try_get::<String, _>(1) {
                            let stamped = stamp_json_authoritative_version(&raw, ver as i64);
                            cache.write().accounts.insert(account_id.clone(), stamped);
                        }
                        ver
                    } else {
                        cache.write().accounts.remove(&account_id);
                        0
                    };
                    return Err(OptimisticLockError {
                        entity: "exchange_account",
                        id: account_id,
                        expected: target_ver.saturating_sub(1),
                        actual,
                    }
                    .into());
                }
                Ok(())
            }
        })?;
        self.cache
            .write()
            .accounts
            .insert(account_id.to_string(), payload_json.to_string());
        Ok(())
    }

    pub fn delete_account(&self, account_id: &str) -> Result<bool> {
        let account_id_owned = account_id.to_string();
        let pool_ref = self.pool.clone();
        let deleted = self.execute_governance_write_through("delete_account", move || {
            let pool = pool_ref.clone();
            let aid = account_id_owned.clone();
            async move {
                let res =
                    sqlx::query("DELETE FROM arb_v7_exchange_accounts WHERE account_id = $1")
                        .bind(&aid)
                        .execute(&pool)
                        .await?;
                Ok(res.rows_affected() > 0)
            }
        })?;
        let removed_mem = self.cache.write().accounts.remove(account_id).is_some();
        Ok(deleted || removed_mem)
    }

    pub fn load_accounts_json(&self) -> Result<Vec<String>> {
        Ok(self.cache.read().accounts.values().cloned().collect())
    }

    pub fn upsert_catalog_snapshot_json(
        &self,
        exchange: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        self.cache
            .write()
            .catalogs
            .insert(exchange.to_string(), payload_json.to_string());
        self.enqueue_mutation(AsyncPgMutation::UpsertCatalog {
            exchange: exchange.to_string(),
            updated_at_ms,
            payload_json: payload_json.to_string(),
        });
        Ok(())
    }

    pub fn load_catalog_snapshots_json(&self) -> Result<Vec<String>> {
        Ok(self.cache.read().catalogs.values().cloned().collect())
    }

    pub fn upsert_rule_json(
        &self,
        symbol: &str,
        enabled: bool,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        let val = parse_json_value(payload_json)?;
        let min_spread = json_opt_dec_field(&val, "min_net_spread_bps_override");
        let max_ord = json_opt_dec_field(&val, "max_order_usd_override");
        let target_ver = val["version"].as_u64().unwrap_or(1).max(1);

        let symbol_owned = symbol.to_string();
        let cache = Arc::clone(&self.cache);
        let pool_ref = self.pool.clone();
        self.execute_governance_write_through("upsert_rule", move || {
            let pool = pool_ref.clone();
            let cache = Arc::clone(&cache);
            let symbol = symbol_owned.clone();
            let val = val.clone();
            async move {
                let res = sqlx::query(
                    "INSERT INTO arb_v7_routing_rules (symbol, enabled, min_net_spread_bps, max_order_usd, version, updated_at_ms, payload)
                     VALUES ($1, $2, $3, $4, $5, $6, $7)
                     ON CONFLICT (symbol) DO UPDATE SET
                        enabled = EXCLUDED.enabled,
                        min_net_spread_bps = EXCLUDED.min_net_spread_bps,
                        max_order_usd = EXCLUDED.max_order_usd,
                        version = EXCLUDED.version,
                        updated_at_ms = EXCLUDED.updated_at_ms,
                        payload = EXCLUDED.payload
                     WHERE arb_v7_routing_rules.version = EXCLUDED.version - 1",
                )
                .bind(&symbol)
                .bind(enabled)
                .bind(min_spread)
                .bind(max_ord)
                .bind(target_ver as i64)
                .bind(updated_at_ms)
                .bind(&val)
                .execute(&pool)
                .await?;
                if res.rows_affected() != 1 {
                    let row = sqlx::query(
                        "SELECT version, payload::TEXT FROM arb_v7_routing_rules WHERE symbol = $1",
                    )
                    .bind(&symbol)
                    .fetch_optional(&pool)
                    .await?;
                    let actual = if let Some(r) = row {
                        let ver = r.try_get::<i64, _>(0).unwrap_or(1).max(0) as u64;
                        if let Ok(raw) = r.try_get::<String, _>(1) {
                            let stamped = stamp_json_authoritative_version(&raw, ver as i64);
                            cache.write().rules.insert(symbol.clone(), stamped);
                        }
                        ver
                    } else {
                        cache.write().rules.remove(&symbol);
                        0
                    };
                    return Err(OptimisticLockError {
                        entity: "routing_rule",
                        id: symbol,
                        expected: target_ver.saturating_sub(1),
                        actual,
                    }
                    .into());
                }
                Ok(())
            }
        })?;
        self.cache
            .write()
            .rules
            .insert(symbol.to_string(), payload_json.to_string());
        Ok(())
    }

    pub fn delete_rule(&self, symbol: &str) -> Result<bool> {
        let symbol_owned = symbol.to_string();
        let pool_ref = self.pool.clone();
        let deleted = self.execute_governance_write_through("delete_rule", move || {
            let pool = pool_ref.clone();
            let sym = symbol_owned.clone();
            async move {
                let res = sqlx::query("DELETE FROM arb_v7_routing_rules WHERE symbol = $1")
                    .bind(&sym)
                    .execute(&pool)
                    .await?;
                Ok(res.rows_affected() > 0)
            }
        })?;
        let removed_mem = self.cache.write().rules.remove(symbol).is_some();
        Ok(deleted || removed_mem)
    }

    pub fn load_rules_json(&self) -> Result<Vec<String>> {
        Ok(self.cache.read().rules.values().cloned().collect())
    }

    pub fn upsert_instance_json(
        &self,
        instance_id: &str,
        archetype: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        let val = parse_json_value(payload_json)?;
        let stage = val["stage"].as_str().unwrap_or("shadow_paper").to_string();
        let enabled = val["enabled"].as_bool().unwrap_or(false);
        let alloc = json_dec_or_zero(&val, "allocated_capital_usd");
        let notional = json_dec_or_zero(&val, "order_notional_usd");
        let target_ver = val["version"].as_u64().unwrap_or(1).max(1);

        let instance_id_owned = instance_id.to_string();
        let archetype_owned = archetype.to_string();
        let cache = Arc::clone(&self.cache);
        let pool_ref = self.pool.clone();
        self.execute_governance_write_through("upsert_instance", move || {
            let pool = pool_ref.clone();
            let cache = Arc::clone(&cache);
            let instance_id = instance_id_owned.clone();
            let archetype = archetype_owned.clone();
            let val = val.clone();
            let stage = stage.clone();
            async move {
                let res = sqlx::query(
                    "INSERT INTO arb_v7_strategy_instances (instance_id, archetype, stage, enabled, allocated_capital_usd, order_notional_usd, version, updated_at_ms, payload)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                     ON CONFLICT (instance_id) DO UPDATE SET
                        archetype = EXCLUDED.archetype,
                        stage = EXCLUDED.stage,
                        enabled = EXCLUDED.enabled,
                        allocated_capital_usd = EXCLUDED.allocated_capital_usd,
                        order_notional_usd = EXCLUDED.order_notional_usd,
                        version = EXCLUDED.version,
                        updated_at_ms = EXCLUDED.updated_at_ms,
                        payload = EXCLUDED.payload
                     WHERE arb_v7_strategy_instances.version = EXCLUDED.version - 1",
                )
                .bind(&instance_id)
                .bind(&archetype)
                .bind(&stage)
                .bind(enabled)
                .bind(alloc)
                .bind(notional)
                .bind(target_ver as i64)
                .bind(updated_at_ms)
                .bind(&val)
                .execute(&pool)
                .await?;
                if res.rows_affected() != 1 {
                    let row = sqlx::query(
                        "SELECT version, payload::TEXT FROM arb_v7_strategy_instances WHERE instance_id = $1",
                    )
                    .bind(&instance_id)
                    .fetch_optional(&pool)
                    .await?;
                    let actual = if let Some(r) = row {
                        let ver = r.try_get::<i64, _>(0).unwrap_or(1).max(0) as u64;
                        if let Ok(raw) = r.try_get::<String, _>(1) {
                            let stamped = stamp_json_authoritative_version(&raw, ver as i64);
                            cache.write().instances.insert(instance_id.clone(), stamped);
                        }
                        ver
                    } else {
                        cache.write().instances.remove(&instance_id);
                        0
                    };
                    return Err(OptimisticLockError {
                        entity: "strategy_instance",
                        id: instance_id,
                        expected: target_ver.saturating_sub(1),
                        actual,
                    }
                    .into());
                }
                Ok(())
            }
        })?;
        self.cache
            .write()
            .instances
            .insert(instance_id.to_string(), payload_json.to_string());
        Ok(())
    }

    pub fn delete_instance(&self, instance_id: &str) -> Result<bool> {
        let instance_id_owned = instance_id.to_string();
        let pool_ref = self.pool.clone();
        let deleted = self.execute_governance_write_through("delete_instance", move || {
            let pool = pool_ref.clone();
            let iid = instance_id_owned.clone();
            async move {
                let res =
                    sqlx::query("DELETE FROM arb_v7_strategy_instances WHERE instance_id = $1")
                        .bind(&iid)
                        .execute(&pool)
                        .await?;
                Ok(res.rows_affected() > 0)
            }
        })?;
        let removed_mem = self.cache.write().instances.remove(instance_id).is_some();
        Ok(deleted || removed_mem)
    }

    pub fn load_instances_json(&self) -> Result<Vec<String>> {
        Ok(self.cache.read().instances.values().cloned().collect())
    }

    pub fn upsert_exchange_ledger_json(
        &self,
        account_id: &str,
        exchange: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        self.cache
            .write()
            .ledgers
            .insert(account_id.to_string(), payload_json.to_string());
        self.enqueue_mutation(AsyncPgMutation::UpsertLedger {
            account_id: account_id.to_string(),
            exchange: exchange.to_string(),
            updated_at_ms,
            payload_json: payload_json.to_string(),
        });
        Ok(())
    }

    pub fn load_exchange_ledgers_json(&self) -> Result<Vec<String>> {
        Ok(self.cache.read().ledgers.values().cloned().collect())
    }

    pub fn delete_exchange_ledger(&self, account_id: &str) -> Result<bool> {
        let existed = self.cache.write().ledgers.remove(account_id).is_some();
        self.enqueue_mutation(AsyncPgMutation::DeleteLedger {
            account_id: account_id.to_string(),
        });
        Ok(existed)
    }

    pub fn insert_alert(&self, alert: &SystemAlert) -> Result<()> {
        let mut guard = self.cache.write();
        guard.alerts.insert(0, alert.clone());
        guard.alerts.truncate(200);
        drop(guard);
        self.enqueue_mutation(AsyncPgMutation::InsertAlert {
            alert: Box::new(alert.clone()),
        });
        Ok(())
    }

    pub fn acknowledge_all_alerts(&self) -> Result<()> {
        for al in &mut self.cache.write().alerts {
            al.acknowledged = true;
        }
        self.enqueue_mutation(AsyncPgMutation::AckAllAlerts);
        Ok(())
    }

    pub fn load_recent_alerts(&self, limit: usize) -> Result<Vec<SystemAlert>> {
        Ok(self
            .cache
            .read()
            .alerts
            .iter()
            .take(limit)
            .cloned()
            .collect())
    }

    pub fn insert_audit(&self, entry: &AuditEntry) -> Result<()> {
        let mut guard = self.cache.write();
        guard.audits.insert(0, entry.clone());
        guard.audits.truncate(250);
        drop(guard);
        self.enqueue_mutation(AsyncPgMutation::InsertAudit {
            entry: entry.clone(),
        });
        Ok(())
    }

    pub fn load_recent_audits(&self, limit: usize) -> Result<Vec<AuditEntry>> {
        Ok(self
            .cache
            .read()
            .audits
            .iter()
            .take(limit)
            .cloned()
            .collect())
    }

    pub fn insert_config_version(&self, rec: &ConfigVersionRecord) -> Result<()> {
        let rec_owned = rec.clone();
        let pool_ref = self.pool.clone();
        self.execute_governance_write_through("insert_config_version", move || {
            let pool = pool_ref.clone();
            let rec = rec_owned.clone();
            async move {
                sqlx::query(
                    "INSERT INTO arb_v7_config_versions (version, timestamp_ms, actor, note, toml_snapshot)
                     VALUES ($1, $2, $3, $4, $5)
                     ON CONFLICT (version) DO UPDATE SET timestamp_ms = EXCLUDED.timestamp_ms, actor = EXCLUDED.actor, note = EXCLUDED.note, toml_snapshot = EXCLUDED.toml_snapshot",
                )
                .bind(rec.version as i64)
                .bind(rec.timestamp_ms)
                .bind(&rec.actor)
                .bind(&rec.note)
                .bind(&rec.toml_snapshot)
                .execute(&pool)
                .await?;
                Ok(())
            }
        })?;
        let mut guard = self.cache.write();
        guard.config_versions.retain(|v| v.version != rec.version);
        guard.config_versions.insert(0, rec.clone());
        guard.config_versions.truncate(100);
        Ok(())
    }

    pub fn upsert_governance_state_json(
        &self,
        state_key: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()> {
        let val = parse_json_value(payload_json)?;
        let state_key_owned = state_key.to_string();
        let pool_ref = self.pool.clone();
        self.execute_governance_write_through("upsert_governance_state", move || {
            let pool = pool_ref.clone();
            let sk = state_key_owned.clone();
            let val = val.clone();
            async move {
                sqlx::query(
                    "INSERT INTO arb_v7_governance_state (state_key, version, updated_at_ms, payload)
                     VALUES ($1, 1, $2, $3)
                     ON CONFLICT (state_key) DO UPDATE SET
                        version = arb_v7_governance_state.version + 1,
                        updated_at_ms = EXCLUDED.updated_at_ms,
                        payload = EXCLUDED.payload",
                )
                .bind(&sk)
                .bind(updated_at_ms)
                .bind(&val)
                .execute(&pool)
                .await?;
                Ok(())
            }
        })?;
        self.cache
            .write()
            .governance_state
            .insert(state_key.to_string(), payload_json.to_string());
        Ok(())
    }

    /// 单一 PostgreSQL 显式事务（`BEGIN ... COMMIT`）原子落盘已归档闭环快照并精准按 `round_trip_id = ANY($1::uuid[])` 裁剪已驱逐闭环及关联明细表（绝不执行全表 `TRUNCATE`）。
    pub fn archive_and_prune_round_trips(
        &self,
        updated_at_ms: i64,
        archived_snapshot_json: &str,
        evicted_round_trip_ids: &[uuid::Uuid],
    ) -> Result<()> {
        let val = parse_json_value(archived_snapshot_json)?;
        let evicted_owned: Vec<uuid::Uuid> = evicted_round_trip_ids.to_vec();
        let pool_ref = self.pool.clone();
        self.execute_governance_write_through("archive_and_prune_round_trips", move || {
            let pool = pool_ref.clone();
            let val = val.clone();
            let evicted_ids = evicted_owned.clone();
            async move {
                let mut tx = pool.begin().await?;
                sqlx::query(
                    "INSERT INTO arb_v7_governance_state (state_key, version, updated_at_ms, payload)
                     VALUES ('archived_instance_ledger_summaries', 1, $1, $2)
                     ON CONFLICT (state_key) DO UPDATE SET
                        version = arb_v7_governance_state.version + 1,
                        updated_at_ms = EXCLUDED.updated_at_ms,
                        payload = EXCLUDED.payload",
                )
                .bind(updated_at_ms)
                .bind(&val)
                .execute(&mut *tx)
                .await?;
                if !evicted_ids.is_empty() {
                    sqlx::query(
                        "DELETE FROM arb_v7_round_trip_funding_events WHERE round_trip_id = ANY($1)",
                    )
                    .bind(&evicted_ids)
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query(
                        "DELETE FROM arb_v7_round_trip_executions WHERE round_trip_id = ANY($1)",
                    )
                    .bind(&evicted_ids)
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query("DELETE FROM arb_v7_round_trips WHERE round_trip_id = ANY($1)")
                        .bind(&evicted_ids)
                        .execute(&mut *tx)
                        .await?;
                }
                tx.commit().await?;
                Ok(())
            }
        })?;

        let evicted_set: HashSet<uuid::Uuid> = evicted_round_trip_ids.iter().copied().collect();
        let mut guard = self.cache.write();
        guard.governance_state.insert(
            "archived_instance_ledger_summaries".to_string(),
            archived_snapshot_json.to_string(),
        );
        if !evicted_set.is_empty() {
            if guard.archived_round_trip_tombstones.len() > 32_768 {
                guard.archived_round_trip_tombstones.clear();
            }
            for id in &evicted_set {
                guard.archived_round_trip_tombstones.insert(*id);
                guard.round_trips.remove(id);
            }
            guard
                .round_trip_links
                .retain(|_, lk| !evicted_set.contains(&lk.round_trip_id));
            guard
                .round_trip_funding_events
                .retain(|_, ev| !evicted_set.contains(&ev.round_trip_id));
        }
        guard.enforce_hot_history_bounds();
        Ok(())
    }

    pub fn load_governance_state_json(&self, state_key: &str) -> Result<Option<String>> {
        Ok(self.cache.read().governance_state.get(state_key).cloned())
    }

    pub fn load_config_versions(&self, limit: usize) -> Result<Vec<ConfigVersionRecord>> {
        Ok(self
            .cache
            .read()
            .config_versions
            .iter()
            .take(limit)
            .cloned()
            .collect())
    }

    pub fn list_kline_trial_ledgers(
        &self,
    ) -> Result<Vec<arb_strategy::screening_lab::KlineTrialLedgerState>> {
        Ok(self
            .cache
            .read()
            .kline_trial_ledgers
            .values()
            .cloned()
            .collect())
    }

    pub fn upsert_kline_trial_ledger(
        &self,
        ledger: &arb_strategy::screening_lab::KlineTrialLedgerState,
    ) -> Result<()> {
        self.cache
            .write()
            .kline_trial_ledgers
            .insert(ledger.strategy_id.clone(), ledger.clone());
        self.enqueue_mutation(AsyncPgMutation::UpsertKlineTrialLedger {
            ledger: Box::new(ledger.clone()),
        });
        Ok(())
    }

    pub fn upsert_kline_trial_ledgers_batch(
        &self,
        ledgers: &[arb_strategy::screening_lab::KlineTrialLedgerState],
    ) -> Result<()> {
        if ledgers.is_empty() {
            return Ok(());
        }
        {
            let mut guard = self.cache.write();
            for ledger in ledgers {
                guard
                    .kline_trial_ledgers
                    .insert(ledger.strategy_id.clone(), ledger.clone());
            }
        }
        self.enqueue_mutation(AsyncPgMutation::UpsertKlineTrialLedgersBatch {
            ledgers: ledgers.to_vec(),
        });
        Ok(())
    }

    pub fn delete_kline_trial_ledger(&self, strategy_id: &str) -> Result<bool> {
        let strategy_id_owned = strategy_id.to_string();
        let pool_ref = self.pool.clone();
        let deleted = self.execute_governance_write_through("delete_kline_trial_ledger", move || {
            let pool = pool_ref.clone();
            let sid = strategy_id_owned.clone();
            async move {
                let res =
                    sqlx::query("DELETE FROM arb_v7_kline_trial_ledgers WHERE strategy_id = $1")
                        .bind(&sid)
                        .execute(&pool)
                        .await?;
                Ok(res.rows_affected() > 0)
            }
        })?;
        let removed_mem = self
            .cache
            .write()
            .kline_trial_ledgers
            .remove(strategy_id)
            .is_some();
        Ok(deleted || removed_mem)
    }

    pub fn latest_kline_lab_run(
        &self,
    ) -> Result<Option<arb_strategy::screening_lab::ScreeningLabReport>> {
        Ok(self.cache.read().latest_kline_lab_run.clone())
    }

    pub fn save_kline_lab_run(
        &self,
        report: &arb_strategy::screening_lab::ScreeningLabReport,
    ) -> Result<()> {
        self.cache.write().latest_kline_lab_run = Some(report.clone());
        self.enqueue_mutation(AsyncPgMutation::InsertKlineLabRun {
            report: Box::new(report.clone()),
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stamp_json_authoritative_version_overwrites_missing_or_stale_version() {
        let missing = r#"{"account_id":"hyperliquid-main","enabled":true}"#;
        let stamped: Value =
            serde_json::from_str(&stamp_json_authoritative_version(missing, 7)).unwrap();
        assert_eq!(stamped["version"].as_u64(), Some(7));

        let stale = r#"{"account_id":"hyperliquid-main","version":1}"#;
        let stamped2: Value =
            serde_json::from_str(&stamp_json_authoritative_version(stale, 3)).unwrap();
        assert_eq!(stamped2["version"].as_u64(), Some(3));
    }
}
