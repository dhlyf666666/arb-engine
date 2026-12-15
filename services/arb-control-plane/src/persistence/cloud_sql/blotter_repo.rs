//! `arb_v7_*` 高吞吐成交、对冲仓位与按日分区套利机会流水仓储（原生单 Runtime 异步 PostgreSQL，精确 `NUMERIC(28,10)` + `JSONB`）。

use super::*;

pub(super) struct PreparedExecRow {
    pub id: String,
    pub instance_id: Option<String>,
    pub ts: i64,
    pub strat: String,
    pub status: String,
    pub notional: Decimal,
    pub pnl: Decimal,
    pub fees: Decimal,
    pub payload: Value,
}

pub(super) struct PreparedAuditRow {
    pub id: String,
    pub ts: i64,
    pub actor: String,
    pub cat: String,
    pub cfg_ver: i64,
    pub payload: Value,
}

pub(super) struct PreparedOppRow {
    pub id: String,
    pub ts: i64,
    pub strat: String,
    pub route: String,
    pub edge: Decimal,
    pub profit: Decimal,
    pub payload: Value,
}

fn partition_and_dedup_wal_rows(
    batch: &[WalPersistenceOp],
) -> (
    Vec<PreparedExecRow>,
    Vec<PreparedAuditRow>,
    Vec<PreparedOppRow>,
) {
    let mut execs = Vec::new();
    let mut audits = Vec::new();
    let mut opps = Vec::new();
    let mut seen_exec = HashSet::new();
    let mut seen_audit = HashSet::new();
    let mut seen_opp = HashSet::new();

    for op in batch.iter().rev() {
        match op {
            WalPersistenceOp::Execution(r) => {
                let id = r.execution_id.to_string();
                if seen_exec.insert(id.clone()) {
                    if let Ok(payload) = serde_json::to_value(&**r) {
                        execs.push(PreparedExecRow {
                            id,
                            instance_id: r.execution_instance_id.clone(),
                            ts: r.timestamp_ms,
                            strat: format!("{:?}", r.strategy).to_lowercase(),
                            status: format!("{:?}", r.status).to_lowercase(),
                            notional: r.notional_usd,
                            pnl: r.realized_pnl_usd,
                            fees: r.total_fees_usd,
                            payload,
                        });
                    }
                }
            }
            WalPersistenceOp::Audit(a) => {
                let id = a.id.to_string();
                if seen_audit.insert(id.clone()) {
                    if let Ok(payload) = serde_json::to_value(a) {
                        audits.push(PreparedAuditRow {
                            id,
                            ts: a.timestamp_ms,
                            actor: a.actor.clone(),
                            cat: a.category.clone(),
                            cfg_ver: a.config_version as i64,
                            payload,
                        });
                    }
                }
            }
            WalPersistenceOp::Opportunity(o) => {
                let id = o.id.to_string();
                if seen_opp.insert((o.detected_at_ms, id.clone())) {
                    if let Ok(payload) = serde_json::to_value(&**o) {
                        opps.push(PreparedOppRow {
                            id,
                            ts: o.detected_at_ms,
                            strat: format!("{:?}", o.strategy).to_lowercase(),
                            route: o.route_key.clone(),
                            edge: o.net_edge_bps,
                            profit: o.expected_profit_usd,
                            payload,
                        });
                    }
                }
            }
        }
    }
    execs.reverse();
    audits.reverse();
    opps.reverse();
    (execs, audits, opps)
}

impl CloudSqlPool {
    pub(super) async fn insert_execution_pg_async(&self, report: &ExecutionReport) -> Result<()> {
        let payload = serde_json::to_value(report)?;
        sqlx::query(
            "INSERT INTO arb_v7_executions (execution_id, instance_id, timestamp_ms, strategy, status, notional_usd, realized_pnl_usd, total_fees_usd, payload)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             ON CONFLICT (execution_id) DO UPDATE SET
                status = EXCLUDED.status,
                realized_pnl_usd = EXCLUDED.realized_pnl_usd,
                total_fees_usd = EXCLUDED.total_fees_usd,
                payload = EXCLUDED.payload",
        )
        .bind(report.execution_id.to_string())
        .bind(report.execution_instance_id.as_deref())
        .bind(report.timestamp_ms)
        .bind(format!("{:?}", report.strategy).to_lowercase())
        .bind(format!("{:?}", report.status).to_lowercase())
        .bind(report.notional_usd)
        .bind(report.realized_pnl_usd)
        .bind(report.total_fees_usd)
        .bind(&payload)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub(super) async fn upsert_position_pg_async(&self, pos: &HedgedPosition) -> Result<()> {
        let payload = serde_json::to_value(pos)?;
        let status_str = pos.status.as_str();
        sqlx::query(
            "INSERT INTO arb_v7_hedged_positions (position_id, symbol, status, notional_usd, accrued_funding_usd, version, opened_at_ms, payload)
             VALUES ($1, $2, $3, $4, $5, 1, $6, $7)
             ON CONFLICT (position_id) DO UPDATE SET
                status = EXCLUDED.status,
                notional_usd = EXCLUDED.notional_usd,
                accrued_funding_usd = EXCLUDED.accrued_funding_usd,
                version = arb_v7_hedged_positions.version + 1,
                payload = EXCLUDED.payload",
        )
        .bind(pos.id.to_string())
        .bind(&pos.symbol)
        .bind(status_str)
        .bind(pos.notional_usd)
        .bind(pos.accrued_funding_usd)
        .bind(pos.opened_at_ms)
        .bind(&payload)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub(super) async fn insert_opportunity_pg_async(
        &self,
        opp: &ArbitrageOpportunity,
    ) -> Result<()> {
        self.ensure_pg_partition_for_ts(opp.detected_at_ms).await;
        let payload = serde_json::to_value(opp)?;
        sqlx::query(
            "INSERT INTO arb_v7_opportunities (opportunity_id, detected_at_ms, strategy, route_key, net_edge_bps, expected_profit_usd, payload)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (detected_at_ms, opportunity_id) DO NOTHING",
        )
        .bind(opp.id.to_string())
        .bind(opp.detected_at_ms)
        .bind(format!("{:?}", opp.strategy).to_lowercase())
        .bind(&opp.route_key)
        .bind(opp.net_edge_bps)
        .bind(opp.expected_profit_usd)
        .bind(&payload)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub fn insert_execution(&self, report: &ExecutionReport) -> Result<()> {
        let mut guard = self.cache.write();
        guard.recent_executions.insert(0, report.clone());
        guard.recent_executions.truncate(2000);
        drop(guard);
        self.enqueue_mutation(AsyncPgMutation::InsertExecution {
            report: Box::new(report.clone()),
        });
        Ok(())
    }

    /// 原生单 Runtime 异步事务批量落盘 WAL（零线程创建、零阻塞）。
    pub async fn insert_wal_batch_async(&self, batch: &[WalPersistenceOp]) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let (execs, audits, opps) = partition_and_dedup_wal_rows(batch);
        if execs.is_empty() && audits.is_empty() && opps.is_empty() {
            return Ok(());
        }
        for row in &opps {
            self.ensure_pg_partition_for_ts(row.ts).await;
        }
        let batch_res = self
            .with_query_timeout(async {
                let mut tx = self.pool.begin().await?;
                for chunk in execs.chunks(MAX_WAL_MULTI_ROW_CHUNK) {
                    let mut qb = QueryBuilder::new(
                        "INSERT INTO arb_v7_executions (execution_id, instance_id, timestamp_ms, strategy, status, notional_usd, realized_pnl_usd, total_fees_usd, payload) ",
                    );
                    qb.push_values(chunk, |mut b, r| {
                        b.push_bind(&r.id)
                            .push_bind(r.instance_id.as_deref())
                            .push_bind(r.ts)
                            .push_bind(&r.strat)
                            .push_bind(&r.status)
                            .push_bind(r.notional)
                            .push_bind(r.pnl)
                            .push_bind(r.fees)
                            .push_bind(&r.payload);
                    });
                    qb.push(
                        " ON CONFLICT (execution_id) DO UPDATE SET status = EXCLUDED.status, realized_pnl_usd = EXCLUDED.realized_pnl_usd, total_fees_usd = EXCLUDED.total_fees_usd, payload = EXCLUDED.payload",
                    );
                    qb.build().execute(&mut *tx).await?;
                }
                for chunk in audits.chunks(MAX_WAL_MULTI_ROW_CHUNK) {
                    let mut qb = QueryBuilder::new(
                        "INSERT INTO arb_v7_audit_logs (id, timestamp_ms, actor, category, config_version, payload) ",
                    );
                    qb.push_values(chunk, |mut b, r| {
                        b.push_bind(&r.id)
                            .push_bind(r.ts)
                            .push_bind(&r.actor)
                            .push_bind(&r.cat)
                            .push_bind(r.cfg_ver)
                            .push_bind(&r.payload);
                    });
                    qb.push(" ON CONFLICT (id) DO NOTHING");
                    qb.build().execute(&mut *tx).await?;
                }
                for chunk in opps.chunks(MAX_WAL_MULTI_ROW_CHUNK) {
                    let mut qb = QueryBuilder::new(
                        "INSERT INTO arb_v7_opportunities (opportunity_id, detected_at_ms, strategy, route_key, net_edge_bps, expected_profit_usd, payload) ",
                    );
                    qb.push_values(chunk, |mut b, r| {
                        b.push_bind(&r.id)
                            .push_bind(r.ts)
                            .push_bind(&r.strat)
                            .push_bind(&r.route)
                            .push_bind(r.edge)
                            .push_bind(r.profit)
                            .push_bind(&r.payload);
                    });
                    qb.push(" ON CONFLICT (detected_at_ms, opportunity_id) DO NOTHING");
                    qb.build().execute(&mut *tx).await?;
                }
                tx.commit().await?;
                Ok(())
            })
            .await;

        let batch_err = match batch_res {
            Ok(()) => return Ok(()),
            Err(err) => err,
        };
        self.record_pg_error("wal_batch_txn", batch_err.to_string());
        // 单行故障舱壁隔离：批量事务若因极端数值行异常失败，自动降级逐条写入以确保其余有效成交落盘，并统计上报任何逐行失败
        let mut row_failures = 0usize;
        let mut first_row_err: Option<String> = None;
        for op in batch {
            let res = match op {
                WalPersistenceOp::Execution(r) => self.insert_execution_pg_async(r).await,
                WalPersistenceOp::Audit(a) => {
                    self.apply_async_mutation(AsyncPgMutation::InsertAudit { entry: a.clone() })
                        .await
                }
                WalPersistenceOp::Opportunity(o) => self.insert_opportunity_pg_async(o).await,
            };
            if let Err(err) = res {
                row_failures += 1;
                let msg = err.to_string();
                self.record_pg_error("wal_row_fallback", msg.clone());
                if first_row_err.is_none() {
                    first_row_err = Some(msg);
                }
            }
        }
        if let Some(err_msg) = first_row_err {
            anyhow::bail!(
                "WAL per-row fallback failed on {} of {} record(s): {}",
                row_failures,
                batch.len(),
                err_msg
            );
        }
        Ok(())
    }

    pub async fn query_executions_async(
        &self,
        strategy_filter: Option<&str>,
        status_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ExecutionReport>> {
        let rows: Vec<String> = self
            .with_query_timeout(async {
                let fetched = sqlx::query(
                    "SELECT payload::TEXT FROM arb_v7_executions
                     WHERE ($1::TEXT IS NULL OR strategy = $1)
                       AND ($2::TEXT IS NULL OR status = $2)
                     ORDER BY timestamp_ms DESC
                     LIMIT $3",
                )
                .bind(strategy_filter)
                .bind(status_filter)
                .bind(limit as i64)
                .fetch_all(&self.pool)
                .await?;
                Ok(fetched
                    .into_iter()
                    .filter_map(|r| r.try_get::<String, _>(0).ok())
                    .collect())
            })
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|s| serde_json::from_str::<ExecutionReport>(&s).ok())
            .collect())
    }

    pub fn query_executions_cached(
        &self,
        strategy_filter: Option<&str>,
        status_filter: Option<&str>,
        limit: usize,
    ) -> Vec<ExecutionReport> {
        self.cache
            .read()
            .recent_executions
            .iter()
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
            .cloned()
            .collect()
    }

    pub fn upsert_position(&self, pos: &HedgedPosition) -> Result<()> {
        self.cache
            .write()
            .positions
            .insert(pos.id.to_string(), pos.clone());
        self.enqueue_governance_mutation(AsyncPgMutation::UpsertPosition {
            pos: Box::new(pos.clone()),
        });
        Ok(())
    }

    pub fn load_positions(&self, limit: usize) -> Result<Vec<HedgedPosition>> {
        let mut list: Vec<HedgedPosition> = self.cache.read().positions.values().cloned().collect();
        list.sort_by(|a, b| {
            let a_open = a.status.is_active_exposure();
            let b_open = b.status.is_active_exposure();
            b_open
                .cmp(&a_open)
                .then_with(|| b.opened_at_ms.cmp(&a.opened_at_ms))
        });
        list.truncate(limit);
        Ok(list)
    }

    /// 在创建 `arb_v7_opportunities` 指定天桶分区前，先在同一事务内排空 `arb_v7_opportunities_default` 中落入该区间 `[start_ms, end_ms)` 的记录并在建表后迁回，
    /// 彻底消除 PostgreSQL `check_default_partition_contents` 导致的启动与跨日建分区崩溃。
    async fn create_opportunity_partition_evacuating_default(&self, day_bucket: i64) -> Result<()> {
        let start_ms = day_bucket * MS_PER_UTC_DAY;
        let end_ms = (day_bucket + 1) * MS_PER_UTC_DAY;
        let (_, ddl) = format_pg_opportunity_partition_ddl(day_bucket);
        let mut tx = self.pool.begin().await?;
        let evacuated = sqlx::query(
            "DELETE FROM ONLY arb_v7_opportunities_default
             WHERE detected_at_ms >= $1 AND detected_at_ms < $2
             RETURNING opportunity_id, detected_at_ms, strategy, route_key, net_edge_bps, expected_profit_usd, payload",
        )
        .bind(start_ms)
        .bind(end_ms)
        .fetch_all(&mut *tx)
        .await
        .unwrap_or_default();

        sqlx::query(&ddl).execute(&mut *tx).await?;

        for row in evacuated {
            let Ok(opp_id) = row.try_get::<String, _>(0) else {
                continue;
            };
            let detected_ms = row.try_get::<i64, _>(1).unwrap_or(start_ms);
            let strat = row.try_get::<String, _>(2).unwrap_or_default();
            let route = row.try_get::<String, _>(3).unwrap_or_default();
            let edge = row.try_get::<Decimal, _>(4).unwrap_or(Decimal::ZERO);
            let profit = row.try_get::<Decimal, _>(5).unwrap_or(Decimal::ZERO);
            let payload = row.try_get::<Value, _>(6).unwrap_or(Value::Null);
            sqlx::query(
                "INSERT INTO arb_v7_opportunities (opportunity_id, detected_at_ms, strategy, route_key, net_edge_bps, expected_profit_usd, payload)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                 ON CONFLICT (detected_at_ms, opportunity_id) DO NOTHING",
            )
            .bind(opp_id)
            .bind(detected_ms)
            .bind(strat)
            .bind(route)
            .bind(edge)
            .bind(profit)
            .bind(payload)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        self.pg_opp_day_buckets.write().insert(day_bucket);
        Ok(())
    }

    pub(super) async fn maintain_pg_opportunity_partitions_async(
        &self,
        now_ms: i64,
    ) -> Result<usize> {
        let today = opportunity_utc_day_bucket(now_ms);
        let retain_from = today - OPPORTUNITY_RETENTION_DAYS;
        for bucket in retain_from..=(today + PG_OPPORTUNITY_PRECREATE_FUTURE_DAYS) {
            let already_known = self.pg_opp_day_buckets.read().contains(&bucket);
            if already_known {
                continue;
            }
            self.create_opportunity_partition_evacuating_default(bucket)
                .await?;
        }

        let child_rows = sqlx::query(
            "SELECT c.relname::TEXT
             FROM pg_inherits i
             JOIN pg_class p ON p.oid = i.inhparent
             JOIN pg_class c ON c.oid = i.inhrelid
             WHERE p.relname = 'arb_v7_opportunities'
               AND c.relname LIKE 'arb_v7_opportunities_p%'",
        )
        .fetch_all(&self.pool)
        .await?;

        let mut dropped = 0usize;
        for row in child_rows {
            let Ok(child_name) = row.try_get::<String, _>(0) else {
                continue;
            };
            let Some(ymd_str) = child_name.strip_prefix("arb_v7_opportunities_p") else {
                continue;
            };
            if ymd_str.len() == 8 && ymd_str.chars().all(|ch| ch.is_ascii_digit()) {
                if let Ok(naive) = chrono::NaiveDate::parse_from_str(ymd_str, "%Y%m%d") {
                    let part_ms = naive
                        .and_hms_opt(0, 0, 0)
                        .expect("midnight")
                        .and_utc()
                        .timestamp_millis();
                    let bucket = opportunity_utc_day_bucket(part_ms);
                    if bucket < retain_from {
                        let drop_sql = format!("DROP TABLE IF EXISTS {}", child_name);
                        sqlx::query(&drop_sql).execute(&self.pool).await?;
                        self.pg_opp_day_buckets.write().remove(&bucket);
                        dropped += 1;
                    }
                }
            }
        }
        Ok(dropped)
    }

    async fn ensure_pg_partition_for_ts(&self, ts_ms: i64) {
        let bucket = opportunity_utc_day_bucket(ts_ms);
        let already_known = self.pg_opp_day_buckets.read().contains(&bucket);
        if already_known {
            return;
        }
        if let Err(err) = self
            .create_opportunity_partition_evacuating_default(bucket)
            .await
        {
            self.record_pg_error("create_opp_partition", err.to_string());
        }
    }

    pub async fn maintain_opportunity_retention_async(&self) -> Result<usize> {
        let now_ms = Utc::now().timestamp_millis();
        self.with_query_timeout(self.maintain_pg_opportunity_partitions_async(now_ms))
            .await
    }

    pub fn insert_opportunity(&self, opp: &ArbitrageOpportunity) -> Result<()> {
        let mut guard = self.cache.write();
        guard.recent_opportunities.insert(0, opp.clone());
        guard.recent_opportunities.truncate(200);
        drop(guard);
        self.enqueue_mutation(AsyncPgMutation::InsertOpportunity {
            opp: Box::new(opp.clone()),
        });
        Ok(())
    }

    pub fn load_recent_opportunities(&self, limit: usize) -> Result<Vec<ArbitrageOpportunity>> {
        Ok(self
            .cache
            .read()
            .recent_opportunities
            .iter()
            .take(limit)
            .cloned()
            .collect())
    }

    pub fn count_opportunities(&self) -> Result<u64> {
        let cached = self.cache.read();
        Ok(cached
            .last_counts
            .opportunities
            .max(cached.recent_opportunities.len() as u64))
    }

    pub fn clear_opportunities(&self) -> Result<()> {
        self.cache.write().recent_opportunities.clear();
        self.enqueue_mutation(AsyncPgMutation::ClearOpportunities);
        Ok(())
    }

    pub fn clear_runtime_history(&self) -> Result<()> {
        {
            let mut guard = self.cache.write();
            guard.recent_executions.clear();
            guard.recent_opportunities.clear();
            guard.positions.clear();
            guard.ledgers.clear();
            guard.alerts.clear();
            guard.audits.clear();
            guard.config_versions.clear();
        }
        self.enqueue_mutation(AsyncPgMutation::ClearRuntimeHistory);
        Ok(())
    }
}
