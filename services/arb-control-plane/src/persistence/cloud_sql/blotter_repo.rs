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
    pub factor_score: Decimal,
    pub calibrated_ev: Option<Decimal>,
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
                            factor_score: o.factor_score_bps,
                            calibrated_ev: o.calibrated_ev_usd(),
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
            "INSERT INTO arb_v7_opportunities (opportunity_id, detected_at_ms, strategy, route_key, factor_score_bps, calibrated_ev_usd, payload)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (detected_at_ms, opportunity_id) DO NOTHING",
        )
        .bind(opp.id.to_string())
        .bind(opp.detected_at_ms)
        .bind(format!("{:?}", opp.strategy).to_lowercase())
        .bind(&opp.route_key)
        .bind(opp.factor_score_bps)
        .bind(opp.calibrated_ev_usd())
        .bind(&payload)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub fn insert_execution(&self, report: &ExecutionReport) -> Result<()> {
        let mut guard = self.cache.write();
        guard
            .all_executions
            .insert(report.execution_id, report.clone());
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
        {
            let mut guard = self.cache.write();
            for op in batch {
                if let WalPersistenceOp::Execution(r) = op {
                    let rep = (**r).clone();
                    guard.all_executions.insert(rep.execution_id, rep.clone());
                    if !guard
                        .recent_executions
                        .iter()
                        .any(|e| e.execution_id == rep.execution_id)
                    {
                        guard.recent_executions.insert(0, rep);
                    }
                }
            }
            guard.recent_executions.truncate(2000);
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
                        "INSERT INTO arb_v7_opportunities (opportunity_id, detected_at_ms, strategy, route_key, factor_score_bps, calibrated_ev_usd, payload) ",
                    );
                    qb.push_values(chunk, |mut b, r| {
                        b.push_bind(&r.id)
                            .push_bind(r.ts)
                            .push_bind(&r.strat)
                            .push_bind(&r.route)
                            .push_bind(r.factor_score)
                            .push_bind(r.calibrated_ev)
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
             RETURNING opportunity_id, detected_at_ms, strategy, route_key, factor_score_bps, calibrated_ev_usd, payload",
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
                "INSERT INTO arb_v7_opportunities (opportunity_id, detected_at_ms, strategy, route_key, factor_score_bps, calibrated_ev_usd, payload)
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
            guard.round_trips.clear();
            guard.round_trip_funding_events.clear();
        }
        self.enqueue_mutation(AsyncPgMutation::ClearRuntimeHistory);
        Ok(())
    }

    pub(super) async fn upsert_round_trip_pg_async(
        &self,
        rt: &arb_ledger::CanonicalRoundTrip,
        link: Option<&arb_ledger::RoundTripExecutionLink>,
    ) -> Result<()> {
        let payload = serde_json::to_value(rt)?;
        sqlx::query(
            "INSERT INTO arb_v7_round_trips (
                round_trip_id, instance_id, algorithm, symbol, side, status,
                opened_at_ms, closed_at_ms, entry_notional_usd, exit_notional_usd,
                price_pnl_usd, fee_usd, funding_usd, fx_pnl_usd, net_pnl_usd,
                funding_settlements_count, close_reason, cost_model_version,
                ambiguity_reason, payload, created_at_ms, updated_at_ms
             ) VALUES (
                $1, $2, $3, $4, $5, $6,
                $7, $8, $9, $10,
                $11, $12, $13, $14, $15,
                $16, $17, $18,
                $19, $20, $21, $22
             )
             ON CONFLICT (round_trip_id) DO UPDATE SET
                instance_id = EXCLUDED.instance_id,
                algorithm = EXCLUDED.algorithm,
                symbol = EXCLUDED.symbol,
                side = EXCLUDED.side,
                status = EXCLUDED.status,
                opened_at_ms = EXCLUDED.opened_at_ms,
                closed_at_ms = EXCLUDED.closed_at_ms,
                entry_notional_usd = EXCLUDED.entry_notional_usd,
                exit_notional_usd = EXCLUDED.exit_notional_usd,
                price_pnl_usd = EXCLUDED.price_pnl_usd,
                fee_usd = EXCLUDED.fee_usd,
                funding_usd = EXCLUDED.funding_usd,
                fx_pnl_usd = EXCLUDED.fx_pnl_usd,
                net_pnl_usd = EXCLUDED.net_pnl_usd,
                funding_settlements_count = EXCLUDED.funding_settlements_count,
                close_reason = EXCLUDED.close_reason,
                cost_model_version = EXCLUDED.cost_model_version,
                ambiguity_reason = EXCLUDED.ambiguity_reason,
                payload = EXCLUDED.payload,
                updated_at_ms = EXCLUDED.updated_at_ms",
        )
        .bind(rt.round_trip_id)
        .bind(&rt.instance_id)
        .bind(&rt.algorithm)
        .bind(&rt.symbol)
        .bind(rt.side.as_deref())
        .bind(rt.status.as_str())
        .bind(rt.opened_at_ms)
        .bind(rt.closed_at_ms)
        .bind(rt.entry_notional_usd)
        .bind(rt.exit_notional_usd)
        .bind(rt.price_pnl_usd)
        .bind(rt.fee_usd)
        .bind(rt.funding_usd)
        .bind(rt.fx_pnl_usd)
        .bind(rt.net_pnl_usd)
        .bind(rt.funding_settlements_count as i64)
        .bind(rt.close_reason.as_deref())
        .bind(rt.cost_model_version.as_deref())
        .bind(rt.ambiguity_reason.as_deref())
        .bind(&payload)
        .bind(rt.created_at_ms)
        .bind(rt.updated_at_ms)
        .execute(&self.pool)
        .await?;

        if let Some(lk) = link {
            sqlx::query(
                "INSERT INTO arb_v7_round_trip_executions (execution_id, round_trip_id, role, created_at_ms)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (execution_id) DO NOTHING",
            )
            .bind(lk.execution_id)
            .bind(lk.round_trip_id)
            .bind(lk.role.as_str())
            .bind(lk.created_at_ms)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    pub(super) async fn upsert_round_trip_funding_event_pg_async(
        &self,
        rt: &arb_ledger::CanonicalRoundTrip,
        ev: &arb_ledger::AuthoritativeFundingEvent,
    ) -> Result<()> {
        self.upsert_round_trip_pg_async(rt, None).await?;
        let payload = serde_json::to_value(ev)?;
        sqlx::query(
            "INSERT INTO arb_v7_round_trip_funding_events (
                exchange_event_id, round_trip_id, instance_id, account_id,
                exchange, symbol, funding_usd, settled_at_ms, payload
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             ON CONFLICT (exchange_event_id) DO NOTHING",
        )
        .bind(&ev.exchange_event_id)
        .bind(ev.round_trip_id)
        .bind(&ev.instance_id)
        .bind(ev.account_id.as_deref())
        .bind(ev.exchange.as_str())
        .bind(&ev.symbol)
        .bind(ev.funding_usd)
        .bind(ev.settled_at_ms)
        .bind(&payload)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub(super) async fn replace_all_round_trips_pg_async(
        &self,
        rts: &[arb_ledger::CanonicalRoundTrip],
        links: &[arb_ledger::RoundTripExecutionLink],
        events: &[arb_ledger::AuthoritativeFundingEvent],
    ) -> Result<()> {
        sqlx::raw_sql(
            "TRUNCATE TABLE arb_v7_round_trip_executions;
             TRUNCATE TABLE arb_v7_round_trips CASCADE;",
        )
        .execute(&self.pool)
        .await?;
        for rt in rts {
            self.upsert_round_trip_pg_async(rt, None).await?;
        }
        for lk in links {
            sqlx::query(
                "INSERT INTO arb_v7_round_trip_executions (execution_id, round_trip_id, role, created_at_ms)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (execution_id) DO NOTHING",
            )
            .bind(lk.execution_id)
            .bind(lk.round_trip_id)
            .bind(lk.role.as_str())
            .bind(lk.created_at_ms)
            .execute(&self.pool)
            .await?;
        }
        for ev in events {
            let payload = serde_json::to_value(ev)?;
            sqlx::query(
                "INSERT INTO arb_v7_round_trip_funding_events (
                    exchange_event_id, round_trip_id, instance_id, account_id,
                    exchange, symbol, funding_usd, settled_at_ms, payload
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                 ON CONFLICT (exchange_event_id) DO NOTHING",
            )
            .bind(&ev.exchange_event_id)
            .bind(ev.round_trip_id)
            .bind(&ev.instance_id)
            .bind(ev.account_id.as_deref())
            .bind(ev.exchange.as_str())
            .bind(&ev.symbol)
            .bind(ev.funding_usd)
            .bind(ev.settled_at_ms)
            .bind(&payload)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    pub fn upsert_round_trip(
        &self,
        rt: &arb_ledger::CanonicalRoundTrip,
        link: Option<&arb_ledger::RoundTripExecutionLink>,
    ) -> Result<()> {
        {
            let mut guard = self.cache.write();
            guard.round_trips.insert(rt.round_trip_id, rt.clone());
            if let Some(lk) = link {
                guard.round_trip_links.insert(lk.execution_id, lk.clone());
            }
        }
        self.enqueue_governance_mutation(AsyncPgMutation::UpsertRoundTrip {
            rt: Box::new(rt.clone()),
            link: link.cloned(),
        });
        Ok(())
    }

    pub fn upsert_round_trip_funding_event(
        &self,
        rt: &arb_ledger::CanonicalRoundTrip,
        ev: &arb_ledger::AuthoritativeFundingEvent,
    ) -> Result<()> {
        {
            let mut guard = self.cache.write();
            guard.round_trips.insert(rt.round_trip_id, rt.clone());
            guard
                .round_trip_funding_events
                .insert(ev.exchange_event_id.clone(), ev.clone());
        }
        self.enqueue_governance_mutation(AsyncPgMutation::UpsertRoundTripFundingEvent {
            rt: Box::new(rt.clone()),
            ev: Box::new(ev.clone()),
        });
        Ok(())
    }

    pub fn load_round_trips(&self) -> Result<Vec<arb_ledger::CanonicalRoundTrip>> {
        let mut list: Vec<arb_ledger::CanonicalRoundTrip> =
            self.cache.read().round_trips.values().cloned().collect();
        list.sort_by(|a, b| b.updated_at_ms.cmp(&a.updated_at_ms));
        Ok(list)
    }

    pub fn load_round_trip_execution_links(
        &self,
    ) -> Result<Vec<arb_ledger::RoundTripExecutionLink>> {
        let mut list: Vec<arb_ledger::RoundTripExecutionLink> = self
            .cache
            .read()
            .round_trip_links
            .values()
            .cloned()
            .collect();
        list.sort_by_key(|l| (l.created_at_ms, l.execution_id));
        Ok(list)
    }

    pub fn load_round_trip_funding_events(
        &self,
    ) -> Result<Vec<arb_ledger::AuthoritativeFundingEvent>> {
        let mut list: Vec<arb_ledger::AuthoritativeFundingEvent> = self
            .cache
            .read()
            .round_trip_funding_events
            .values()
            .cloned()
            .collect();
        list.sort_by_key(|e| (e.settled_at_ms, e.exchange_event_id.clone()));
        Ok(list)
    }

    pub fn load_all_executions_unbounded(&self) -> Result<Vec<ExecutionReport>> {
        let mut list: Vec<ExecutionReport> = self
            .cache
            .read()
            .all_executions
            .values()
            .cloned()
            .collect();
        list.sort_by_key(|e| (e.timestamp_ms, e.execution_id));
        Ok(list)
    }

    pub fn replace_all_round_trips(
        &self,
        rts: &[arb_ledger::CanonicalRoundTrip],
        links: &[arb_ledger::RoundTripExecutionLink],
        events: &[arb_ledger::AuthoritativeFundingEvent],
    ) -> Result<()> {
        {
            let mut guard = self.cache.write();
            guard.round_trips.clear();
            guard.round_trip_links.clear();
            for rt in rts {
                guard.round_trips.insert(rt.round_trip_id, rt.clone());
            }
            for lk in links {
                guard.round_trip_links.insert(lk.execution_id, lk.clone());
            }
            for ev in events {
                guard
                    .round_trip_funding_events
                    .insert(ev.exchange_event_id.clone(), ev.clone());
            }
        }
        self.enqueue_governance_mutation(AsyncPgMutation::ReplaceAllRoundTrips {
            rts: rts.to_vec(),
            links: links.to_vec(),
            events: events.to_vec(),
        });
        Ok(())
    }

    /// 仅追加登记模型记录（严禁覆盖既有 `model_hash`）。
    pub fn insert_validation_model(&self, rec: &arb_types::ApprovedModelRecord) -> Result<()> {
        {
            let mut guard = self.cache.write();
            if guard.validation_models.contains_key(&rec.model_hash) {
                anyhow::bail!(
                    "append-only violation: validation model '{}' already exists",
                    rec.model_hash
                );
            }
            guard
                .validation_models
                .insert(rec.model_hash.clone(), rec.clone());
        }
        self.enqueue_governance_mutation(AsyncPgMutation::InsertValidationModel {
            rec: Box::new(rec.clone()),
        });
        Ok(())
    }

    /// 唯一允许的状态单向变更：永久撤销指定模型记录。
    pub fn revoke_validation_model_status(&self, model_hash: &str) -> Result<()> {
        let updated = {
            let mut guard = self.cache.write();
            let rec = guard
                .validation_models
                .get_mut(model_hash)
                .ok_or_else(|| anyhow::anyhow!("validation model '{}' not found", model_hash))?;
            rec.revoked = true;
            rec.clone()
        };
        self.enqueue_governance_mutation(AsyncPgMutation::RevokeValidationModel {
            rec: Box::new(updated),
        });
        Ok(())
    }

    pub fn load_validation_models(&self) -> Result<Vec<arb_types::ApprovedModelRecord>> {
        Ok(self.cache.read().validation_models.values().cloned().collect())
    }

    /// 仅追加登记经验成本表（严禁覆盖既有 `version`）。
    pub fn insert_cost_model(&self, table: &arb_types::EmpiricalCostTable) -> Result<()> {
        {
            let mut guard = self.cache.write();
            if guard.cost_models.contains_key(&table.version) {
                anyhow::bail!(
                    "append-only violation: cost model '{}' already exists",
                    table.version
                );
            }
            guard
                .cost_models
                .insert(table.version.clone(), table.clone());
        }
        self.enqueue_governance_mutation(AsyncPgMutation::InsertCostModel {
            table: Box::new(table.clone()),
        });
        Ok(())
    }

    /// 唯一允许的状态单向变更：永久撤销指定经验成本表（保持已签封 `valid_until_ms` 原值不变，关系列由异步 SQL 更新为 `0`）。
    pub fn revoke_cost_model_status(&self, version: &str) -> Result<()> {
        let updated = {
            let mut guard = self.cache.write();
            let tbl = guard
                .cost_models
                .get_mut(version)
                .ok_or_else(|| anyhow::anyhow!("cost model '{}' not found", version))?;
            tbl.revoked = true;
            tbl.clone()
        };
        self.enqueue_governance_mutation(AsyncPgMutation::RevokeCostModel {
            table: Box::new(updated),
        });
        Ok(())
    }

    pub fn load_cost_models(&self) -> Result<Vec<arb_types::EmpiricalCostTable>> {
        Ok(self.cache.read().cost_models.values().cloned().collect())
    }

    /// 仅追加登记服务端签封验证报告（严禁覆盖既有 `report_id`）。
    pub fn insert_validation_report(
        &self,
        report: &arb_types::VerifiableValidationReport,
    ) -> Result<()> {
        {
            let mut guard = self.cache.write();
            if guard.validation_reports.contains_key(&report.report_id) {
                anyhow::bail!(
                    "append-only violation: validation report '{}' already exists",
                    report.report_id
                );
            }
            guard
                .validation_reports
                .insert(report.report_id.clone(), report.clone());
        }
        self.enqueue_governance_mutation(AsyncPgMutation::InsertValidationReport {
            report: Box::new(report.clone()),
        });
        Ok(())
    }

    pub fn load_validation_reports(&self) -> Result<Vec<arb_types::VerifiableValidationReport>> {
        Ok(self
            .cache
            .read()
            .validation_reports
            .values()
            .cloned()
            .collect())
    }
}
