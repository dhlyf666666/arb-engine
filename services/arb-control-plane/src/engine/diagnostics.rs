//! 全链路运行期健康诊断看门狗、Prometheus OpenMetrics 指标导出与执行流水 CSV 导出服务。

use super::*;

/// 运行期健康巡检发现的单项问题与修复建议。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiagnosticIssue {
    pub code: String,
    pub severity: String,
    pub component: String,
    pub summary: String,
    pub recommendation: String,
}

/// 系统全链路实时自检报告，汇总行情流、执行节点、数据库持久化、系统性能与全类别系统错误健康度。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeDiagnosticsReport {
    pub overall_status: String,
    pub timestamp_ms: i64,
    pub uptime_secs: i64,
    pub feed_mode: String,
    pub execution_mode: String,
    pub online_workers: usize,
    pub enabled_strategies: usize,
    pub live_books_total: usize,
    pub live_funding_total: usize,
    pub db_driver: String,
    pub db_connected: bool,
    pub db_ping_ms: u64,
    pub host_performance: crate::observability::HostPerformanceSnapshot,
    pub pipeline_performance: crate::observability::PipelinePerformanceSnapshot,
    pub error_summary: crate::observability::SystemErrorSummary,
    pub venue_health: Vec<VenueHealthSnapshot>,
    pub issues: Vec<DiagnosticIssue>,
}

impl ArbitrageEngine {
    /// 提取近期执行流水中出现过的全部腿与回滚腿绑定 `account_id`，供只读观测台脱敏器构建完整敏感账户字典。
    pub(crate) fn recent_execution_account_ids(&self) -> Vec<String> {
        let tel = self.telemetry.read();
        let mut out = Vec::new();
        for ex in &tel.recent_executions {
            for leg in &ex.leg_results {
                if let Some(ref aid) = leg.account_id {
                    out.push(aid.clone());
                }
            }
            for leg in &ex.rollback_results {
                if let Some(ref aid) = leg.account_id {
                    out.push(aid.clone());
                }
            }
        }
        out
    }

    /// 导出近期执行流水，保留原始状态及列顺序，追加实际执行实例和逐腿回报。
    /// 面向只读观测台（Desk）导出单向 HMAC 脱敏后的历史执行 CSV（剥离内部 `instance_id` 线索、自定义子账户名、外部订单号与链上 `0x...` 地址）。
    pub fn export_desk_executions_csv(&self) -> String {
        let known_account_ids = crate::web::desk_read_model::collect_engine_known_account_ids(self);
        let reports = self.telemetry.read().recent_executions.clone();
        let mut out = String::from(concat!(
            "execution_id,timestamp_ms,strategy,status,notional_usd,calibrated_ev_usd,",
            "realized_pnl_usd,total_fees_usd,latency_us,summary,execution_instance_id,leg_results,rollback_results\n"
        ));
        for ex in reports.iter().rev() {
            let public_ex =
                crate::web::desk_read_model::scrub_execution_report_for_desk(ex, &known_account_ids);
            let leg_vals: Vec<serde_json::Value> = public_ex
                .leg_results
                .iter()
                .filter_map(|l| serde_json::to_value(l).ok())
                .collect();
            let rb_vals: Vec<serde_json::Value> = public_ex
                .rollback_results
                .iter()
                .filter_map(|l| serde_json::to_value(l).ok())
                .collect();
            let fields = [
                public_ex.execution_id.to_string(),
                public_ex.timestamp_ms.to_string(),
                format!("{:?}", public_ex.strategy),
                format!("{:?}", public_ex.status),
                public_ex.notional_usd.to_string(),
                public_ex
                    .calibrated_ev_usd
                    .map(|v| v.to_string())
                    .unwrap_or_default(),
                public_ex.realized_pnl_usd.to_string(),
                public_ex.total_fees_usd.to_string(),
                public_ex.total_latency_us.to_string(),
                Self::csv_text(&public_ex.summary),
                Self::csv_text(public_ex.execution_instance_id.as_deref().unwrap_or_default()),
                Self::csv_text(&serde_json::Value::Array(leg_vals).to_string()),
                Self::csv_text(&serde_json::Value::Array(rb_vals).to_string()),
            ];
            out.push_str(&fields.join(","));
            out.push('\n');
        }
        out
    }

    pub fn export_executions_csv(&self) -> String {
        let reports = self.telemetry.read().recent_executions.clone();
        let mut out = String::from(concat!(
            "execution_id,timestamp_ms,strategy,status,notional_usd,calibrated_ev_usd,",
            "realized_pnl_usd,total_fees_usd,latency_us,summary,execution_instance_id,leg_results,rollback_results\n"
        ));
        for ex in reports.iter().rev() {
            let fields = [
                ex.execution_id.to_string(),
                ex.timestamp_ms.to_string(),
                format!("{:?}", ex.strategy),
                format!("{:?}", ex.status),
                ex.notional_usd.to_string(),
                ex.calibrated_ev_usd
                    .map(|v| v.to_string())
                    .unwrap_or_default(),
                ex.realized_pnl_usd.to_string(),
                ex.total_fees_usd.to_string(),
                ex.total_latency_us.to_string(),
                Self::csv_text(&ex.summary),
                Self::csv_text(ex.execution_instance_id.as_deref().unwrap_or_default()),
                Self::csv_legs(&ex.leg_results, false),
                Self::csv_legs(&ex.rollback_results, true),
            ];
            out.push_str(&fields.join(","));
            out.push('\n');
        }
        out
    }

    /// 将成交和回滚腿编码为可逐笔解析的 JSON 数组，仅导出对账字段。
    fn csv_legs(legs: &[crate::types::LegExecutionResult], rollback: bool) -> String {
        let values = legs
            .iter()
            .map(|leg| strategy_records::execution_leg(leg, rollback))
            .collect();
        Self::csv_text(&serde_json::Value::Array(values).to_string())
    }

    /// 双写文本内的引号，避免外部文本被电子表格当成公式执行。
    fn csv_text(value: &str) -> String {
        let formula = value.trim_start().starts_with(['=', '+', '-', '@']);
        let prefix = if formula { "'" } else { "" };
        format!("\"{prefix}{}\"", value.replace('"', "\"\""))
    }

    /// Exports Prometheus OpenMetrics text format for institutional Grafana scraping (`GET /metrics`).
    pub fn export_prometheus_metrics(&self) -> String {
        let snap = self.dashboard_snapshot();
        let conflated_total: u64 = snap
            .cluster
            .shards
            .iter()
            .map(|s| s.conflated_ticks_total)
            .sum();
        let panics_total: u64 = snap
            .cluster
            .sandboxes
            .iter()
            .map(|s| s.panics_caught_total)
            .sum();

        let mut out = format!(
            "# HELP arbitrage_net_pnl_usd Cumulative realized net PnL in USD\n\
             # TYPE arbitrage_net_pnl_usd gauge\n\
             arbitrage_net_pnl_usd {}\n\
             # HELP arbitrage_trades_filled_total Total atomic multi-leg executions filled\n\
             # TYPE arbitrage_trades_filled_total counter\n\
             arbitrage_trades_filled_total {}\n\
             # HELP arbitrage_rollbacks_total Total single-leg emergency rollbacks executed\n\
             # TYPE arbitrage_rollbacks_total counter\n\
             arbitrage_rollbacks_total {}\n\
             # HELP arbitrage_opportunities_detected_total Total net-positive arbitrage signals detected\n\
             # TYPE arbitrage_opportunities_detected_total counter\n\
             arbitrage_opportunities_detected_total {}\n\
             # HELP arbitrage_protected_nav_usd Total portfolio NAV including in-flight cross-chain transfers\n\
             # TYPE arbitrage_protected_nav_usd gauge\n\
             arbitrage_protected_nav_usd {}\n\
             # HELP arbitrage_in_flight_usd Value of assets currently in cross-chain transit\n\
             # TYPE arbitrage_in_flight_usd gauge\n\
             arbitrage_in_flight_usd {}\n\
             # HELP arbitrage_active_ws_topics Active market data WebSocket topics subscribed\n\
             # TYPE arbitrage_active_ws_topics gauge\n\
             arbitrage_active_ws_topics {}\n\
             # HELP arbitrage_pruned_ws_topics_total Idle market data topics pruned to save bandwidth\n\
             # TYPE arbitrage_pruned_ws_topics_total gauge\n\
             arbitrage_pruned_ws_topics_total {}\n\
             # HELP arbitrage_circuit_breaker_active 1 if risk circuit breaker is tripped, else 0\n\
             # TYPE arbitrage_circuit_breaker_active gauge\n\
             arbitrage_circuit_breaker_active {}\n\
             # HELP arbitrage_cluster_worker_shards Active consistent-hash partitioned worker shards\n\
             # TYPE arbitrage_cluster_worker_shards gauge\n\
             arbitrage_cluster_worker_shards {}\n\
             # HELP arbitrage_conflated_ticks_total Stale intermediate market ticks coalesced under burst backpressure\n\
             # TYPE arbitrage_conflated_ticks_total counter\n\
             arbitrage_conflated_ticks_total {}\n\
             # HELP arbitrage_sandbox_panics_caught_total Strategy panics isolated by catch_unwind without crashing runtime\n\
             # TYPE arbitrage_sandbox_panics_caught_total counter\n\
             arbitrage_sandbox_panics_caught_total {}\n\
             # HELP arbitrage_wal_flushed_records_total Records committed asynchronously via write-behind WAL batcher\n\
             # TYPE arbitrage_wal_flushed_records_total counter\n\
             arbitrage_wal_flushed_records_total {}\n\
             # HELP arbitrage_inverted_index_pruned_pct Percentage of redundant O(N*M) strategy scans pruned by O(1) index\n\
             # TYPE arbitrage_inverted_index_pruned_pct gauge\n\
             arbitrage_inverted_index_pruned_pct {}\n",
            snap.stats.cumulative_pnl_usd,
            snap.stats.trades_filled,
            snap.stats.trades_rolled_back,
            snap.stats.opportunities_detected,
            snap.treasury.total_protected_nav_usd,
            snap.treasury.in_flight_usd,
            snap.subscriptions.active_topics_count,
            snap.subscriptions.pruned_idle_topics_count,
            if snap.risk.circuit_breaker_active { 1 } else { 0 },
            snap.cluster.worker_shards_count,
            conflated_total,
            panics_total,
            snap.cluster.wal_writer.flushed_records_total,
            snap.cluster.inverted_index_pruned_pct,
        );
        out.push_str("# HELP arbitrage_venue_live_books Active live orderbooks per exchange\n# TYPE arbitrage_venue_live_books gauge\n");
        for vh in &snap.venue_health {
            out.push_str(&format!(
                "arbitrage_venue_live_books{{exchange=\"{}\",status=\"{}\"}} {}\n",
                vh.exchange.as_str(),
                vh.status,
                vh.live_pairs_count
            ));
        }
        self.append_perf_and_error_prometheus(&mut out, &snap, panics_total);
        out.push_str(&self.cluster.latency_histograms.format_prometheus_metrics());
        out
    }

    /// 向 Prometheus 导出缓冲区追加主机资源性能、HTTP 网关延迟及分类系统错误指标。
    fn append_perf_and_error_prometheus(
        &self,
        out: &mut String,
        snap: &DashboardStatePayload,
        sandbox_panics: u64,
    ) {
        let host = self.observability.sample_host_performance();
        let (http_reqs, http_avg_ms, http_max_ms, http_slow) =
            self.observability.http_latency_stats();
        let ws_disc: u64 = snap.venue_health.iter().map(|v| v.disconnect_count).sum();
        let quarantined = snap
            .cluster
            .sandboxes
            .iter()
            .filter(|s| s.status == crate::types::SandboxStatus::QuarantinedPanic)
            .count();
        let errs = self.observability.error_summary(
            sandbox_panics,
            quarantined,
            snap.cluster.wal_writer.dropped_overflow_total,
            snap.stats.trades_rolled_back,
            ws_disc,
        );
        out.push_str(&format!(
            "# HELP arbitrage_host_cpu_load_1m 1-minute OS load average\n\
             # TYPE arbitrage_host_cpu_load_1m gauge\n\
             arbitrage_host_cpu_load_1m {}\n\
             # HELP arbitrage_host_memory_used_pct Host physical memory utilization percent\n\
             # TYPE arbitrage_host_memory_used_pct gauge\n\
             arbitrage_host_memory_used_pct {}\n\
             # HELP arbitrage_host_memory_available_mb Host available physical memory in MB\n\
             # TYPE arbitrage_host_memory_available_mb gauge\n\
             arbitrage_host_memory_available_mb {}\n\
             # HELP arbitrage_host_swap_used_mb Host swap memory used in MB\n\
             # TYPE arbitrage_host_swap_used_mb gauge\n\
             arbitrage_host_swap_used_mb {}\n\
             # HELP arbitrage_process_rss_mb Process resident set size in MB\n\
             # TYPE arbitrage_process_rss_mb gauge\n\
             arbitrage_process_rss_mb {}\n\
             # HELP arbitrage_process_open_fds Open file descriptors count\n\
             # TYPE arbitrage_process_open_fds gauge\n\
             arbitrage_process_open_fds {}\n\
             # HELP arbitrage_http_requests_total Total HTTP API requests processed\n\
             # TYPE arbitrage_http_requests_total counter\n\
             arbitrage_http_requests_total {}\n\
             # HELP arbitrage_http_avg_latency_ms Average HTTP API latency in ms\n\
             # TYPE arbitrage_http_avg_latency_ms gauge\n\
             arbitrage_http_avg_latency_ms {}\n\
             # HELP arbitrage_http_max_latency_ms Peak HTTP API latency in ms\n\
             # TYPE arbitrage_http_max_latency_ms gauge\n\
             arbitrage_http_max_latency_ms {}\n\
             # HELP arbitrage_http_slow_requests_total HTTP API requests exceeding slow threshold\n\
             # TYPE arbitrage_http_slow_requests_total counter\n\
             arbitrage_http_slow_requests_total {}\n\
             # HELP arbitrage_system_errors_total Categorized system runtime errors\n\
             # TYPE arbitrage_system_errors_total counter\n\
             arbitrage_system_errors_total{{category=\"runtime_panic\"}} {}\n\
             arbitrage_system_errors_total{{category=\"sandbox_panic\"}} {}\n\
             arbitrage_system_errors_total{{category=\"http_5xx\"}} {}\n\
             arbitrage_system_errors_total{{category=\"database\"}} {}\n\
             arbitrage_system_errors_total{{category=\"wal_drop\"}} {}\n\
             arbitrage_system_errors_total{{category=\"execution\"}} {}\n\
             arbitrage_system_errors_total{{category=\"ws_disconnect\"}} {}\n",
            host.cpu_load_1m,
            host.host_mem_used_pct,
            host.host_mem_available_mb,
            host.host_swap_used_mb,
            host.process_rss_mb,
            host.open_fds_count,
            http_reqs,
            http_avg_ms,
            http_max_ms,
            http_slow,
            errs.runtime_panics_total,
            errs.sandbox_panics_total,
            errs.http_5xx_total,
            errs.db_errors_total,
            errs.wal_dropped_overflow_total,
            errs.execution_errors_total,
            errs.ws_disconnects_total,
        ));
    }

    /// 汇总行情网关、执行节点集群、持久化存储、主机/链路系统性能与全类别系统错误的实时自检诊断报告。
    pub fn collect_runtime_diagnostics(&self) -> RuntimeDiagnosticsReport {
        let cfg = self.config_mgr.get();
        let db_status = self.db.status_snapshot(&cfg.database);
        self.assemble_runtime_diagnostics_with_db_status(&cfg, db_status)
    }

    /// 原生异步全链路自检报告（直接在主 Tokio Runtime 执行 `PgPool` 探活与 `arb_v7_*` 统计，零 `spawn_blocking` 线程切换）。
    pub async fn collect_runtime_diagnostics_async(&self) -> RuntimeDiagnosticsReport {
        let cfg = self.config_mgr.get();
        let db_status = self.db.status_snapshot_async(&cfg.database).await;
        self.assemble_runtime_diagnostics_with_db_status(&cfg, db_status)
    }

    fn assemble_runtime_diagnostics_with_db_status(
        &self,
        cfg: &SystemConfig,
        db_status: crate::persistence::DatabaseStatusSnapshot,
    ) -> RuntimeDiagnosticsReport {
        let now_ms = Utc::now().timestamp_millis();
        let uptime_secs = ((now_ms - self.started_at_ms) / 1000).max(0);
        let enabled_ex = cfg.exchanges.enabled_exchanges();
        let venue_health = self.store.venue_health(&enabled_ex);
        let online_workers = self.fleet.online_worker_count();
        let enabled_strategies = self
            .rule_engine
            .list_instances()
            .iter()
            .filter(|i| i.enabled)
            .count();

        let host_perf = self.observability.sample_host_performance();
        let (pipe_perf, err_summary) =
            self.build_pipeline_perf_and_errors(cfg, &db_status, &venue_health);

        let mut issues = Vec::new();
        if uptime_secs >= MIN_UPTIME_FOR_FEED_CHECK_SECS {
            self.inspect_venue_feed_issues(&venue_health, &mut issues);
        }
        self.inspect_cluster_and_storage_issues(
            uptime_secs,
            online_workers,
            enabled_strategies,
            &db_status,
            &mut issues,
        );
        self.inspect_performance_issues(&host_perf, &pipe_perf, &mut issues);
        self.inspect_system_error_issues(&err_summary, &mut issues);

        let has_critical = issues.iter().any(|i| i.severity == "critical");
        let overall_status = if has_critical {
            "critical"
        } else if !issues.is_empty() {
            "degraded"
        } else {
            "healthy"
        };

        RuntimeDiagnosticsReport {
            overall_status: overall_status.to_string(),
            timestamp_ms: now_ms,
            uptime_secs,
            feed_mode: format!("{:?}", cfg.feed_mode).to_lowercase(),
            execution_mode: format!("{:?}", cfg.execution_mode).to_lowercase(),
            online_workers,
            enabled_strategies,
            live_books_total: self.store.all_books().len(),
            live_funding_total: self.store.all_funding().len(),
            db_driver: db_status.active_driver.as_str().to_string(),
            db_connected: db_status.connected,
            db_ping_ms: db_status.ping_ms,
            host_performance: host_perf,
            pipeline_performance: pipe_perf,
            error_summary: err_summary,
            venue_health,
            issues,
        }
    }

    /// 组装热路径分片、异步 WAL、数据库 RTT、交易所网络 RTT 与系统错误汇总快照。
    fn build_pipeline_perf_and_errors(
        &self,
        cfg: &SystemConfig,
        db_status: &crate::persistence::DatabaseStatusSnapshot,
        venue_health: &[VenueHealthSnapshot],
    ) -> (
        crate::observability::PipelinePerformanceSnapshot,
        crate::observability::SystemErrorSummary,
    ) {
        let cluster_snap = self
            .fleet
            .aggregated_cluster_runtime(self.cluster.snapshot());
        let fleet_snap = self.fleet.snapshot(self);
        let live_ex: std::collections::HashSet<ExchangeId> = venue_health
            .iter()
            .filter(|v| v.status == "LIVE_WS")
            .map(|v| v.exchange)
            .collect();
        let active_ex_by_node: std::collections::HashMap<
            String,
            std::collections::HashSet<ExchangeId>,
        > = {
            let mut map: std::collections::HashMap<String, std::collections::HashSet<ExchangeId>> =
                std::collections::HashMap::new();
            for inst in self.rule_engine.list_instances() {
                // 仅统计已启用、未暂停开新单且处于实盘阶段（CanaryLive/ProductionLive）的交易所 RTT。
                if !inst.enabled
                    || inst.pause_new_orders
                    || !matches!(
                        inst.stage,
                        crate::rules::InstanceLifecycleStage::CanaryLive
                            | crate::rules::InstanceLifecycleStage::ProductionLive
                    )
                {
                    continue;
                }
                if let Some(node_id) = fleet_snap
                    .assignments
                    .iter()
                    .find(|a| a.instance_id == inst.instance_id)
                    .and_then(|a| a.assigned_node_id.clone())
                {
                    let entry = map.entry(node_id).or_default();
                    for aid in &inst.account_ids {
                        if let Some(acc) = self.account_registry.get(aid) {
                            entry.insert(acc.exchange);
                        }
                    }
                }
            }
            map
        };
        let _ = &live_ex;
        let max_ex_rtt = fleet_snap
            .nodes
            .iter()
            .filter(|n| n.status == crate::types::WorkerNodeStatus::Online)
            .flat_map(|n| {
                let assigned = active_ex_by_node.get(&n.node_id);
                n.venue_latencies.iter().filter(move |p| {
                    assigned.is_some_and(|set| set.contains(&p.exchange))
                })
            })
            .filter(|p| {
                let limit = if p.exchange == ExchangeId::Hyperliquid {
                    crate::observability::HIGH_L1_EXCHANGE_RTT_THRESHOLD_MS
                } else {
                    crate::observability::HIGH_EXCHANGE_RTT_THRESHOLD_MS
                };
                p.rtt_ms >= limit
            })
            .map(|p| p.rtt_ms)
            .max()
            .unwrap_or(0);
        let (http_reqs, http_avg_ms, http_max_ms, http_slow) =
            self.observability.http_latency_stats();

        let hot_budget = cfg.cluster.strategy_sla_budget_us.max(500);
        let pipe = crate::observability::PipelinePerformanceSnapshot {
            // 热路径 P99 / 峰值统计仅纳入预算 <= hot_budget 的逐笔策略沙箱，避免冷平面批量推理（如 250ms 预算）掩盖或污染热路径 SLA 指标
            strategy_p99_eval_us: cluster_snap
                .sandboxes
                .iter()
                .filter(|s| s.sla_budget_us == 0 || s.sla_budget_us <= hot_budget)
                .map(|s| s.p99_eval_us)
                .max()
                .unwrap_or(0),
            strategy_max_eval_us: cluster_snap
                .sandboxes
                .iter()
                .filter(|s| s.sla_budget_us == 0 || s.sla_budget_us <= hot_budget)
                .map(|s| s.max_eval_us)
                .max()
                .unwrap_or(0),
            strategy_sla_budget_us: cfg.cluster.strategy_sla_budget_us,
            strategy_sla_breaches_total: cluster_snap
                .sandboxes
                .iter()
                .map(|s| s.sla_breaches_total)
                .sum(),
            shard_pending_symbols: cluster_snap
                .shards
                .iter()
                .map(|s| s.pending_dirty_symbols)
                .sum(),
            shard_conflated_ticks_total: cluster_snap
                .shards
                .iter()
                .map(|s| s.conflated_ticks_total)
                .sum(),
            wal_pending_depth: cluster_snap.wal_writer.pending_queue_depth,
            wal_queue_capacity: cluster_snap.wal_writer.queue_capacity,
            wal_last_flush_us: cluster_snap.wal_writer.last_batch_flush_us,
            db_ping_ms: db_status.ping_ms,
            max_exchange_rtt_ms: max_ex_rtt,
            http_requests_total: http_reqs,
            http_avg_latency_ms: http_avg_ms,
            http_max_latency_ms: http_max_ms,
            http_slow_requests_total: http_slow,
        };

        let sandbox_panics: u64 = cluster_snap
            .sandboxes
            .iter()
            .map(|s| s.panics_caught_total)
            .sum();
        let quarantined = cluster_snap
            .sandboxes
            .iter()
            .filter(|s| s.status == crate::types::SandboxStatus::QuarantinedPanic)
            .count();
        let ws_disc: u64 = venue_health.iter().map(|v| v.disconnect_count).sum();
        let rollbacks = self.telemetry.read().trades_rolled_back;
        let errs = self.observability.error_summary(
            sandbox_panics,
            quarantined,
            cluster_snap.wal_writer.dropped_overflow_total,
            rollbacks,
            ws_disc,
        );
        (pipe, errs)
    }

    /// 检查各已启用交易所的行情连接状态、鉴权错误及主体盘口大面积过期问题。
    fn inspect_venue_feed_issues(
        &self,
        venue_health: &[VenueHealthSnapshot],
        issues: &mut Vec<DiagnosticIssue>,
    ) {
        let has_astralx_creds = self.account_registry.list().iter().any(|a| {
            a.exchange == ExchangeId::Astralx
                && a.enabled
                && a.environment != crate::accounts::AccountEnvironment::LocalPaper
                && a.has_api_credentials()
        });
        let is_control_plane =
            self.config_mgr.get().cluster.node_role == crate::types::NodeRole::ControlPlane;
        for vh in venue_health.iter().filter(|v| v.enabled) {
            let ex_name = vh.exchange.to_string();
            if vh.exchange == ExchangeId::Astralx && !has_astralx_creds {
                continue;
            }
            if is_control_plane
                && (self.fleet.has_online_worker_for_exchange(vh.exchange)
                    || self.data_lake.has_online_data_node_for_exchange(
                        vh.exchange,
                        Utc::now().timestamp_millis(),
                    ))
            {
                continue;
            }
            if vh.status == "AUTH_REQUIRED" {
                issues.push(DiagnosticIssue {
                    code: format!("feed_auth_{}", vh.exchange.as_str()),
                    severity: "warning".to_string(),
                    component: format!("market_feed:{}", vh.exchange.as_str()),
                    summary: format!("{} 行情网关要求 API Key 鉴权 (HTTP 401/403)", ex_name),
                    recommendation: format!(
                        "若需参与 {} 套利，请在管理后台配置该所 API Key；未配置前系统已自动跳过该所盘口",
                        ex_name
                    ),
                });
            } else if vh.live_pairs_count == 0 {
                if is_control_plane
                    && (self.fleet.has_online_worker_for_exchange(vh.exchange)
                        || self
                            .data_lake
                            .has_online_data_node_for_exchange(
                                vh.exchange,
                                Utc::now().timestamp_millis(),
                            ))
                {
                    continue;
                }
                let err_tail = vh.last_error.as_deref().unwrap_or("无实时盘口推送");
                issues.push(DiagnosticIssue {
                    code: format!("feed_down_{}", vh.exchange.as_str()),
                    severity: "warning".to_string(),
                    component: format!("market_feed:{}", vh.exchange.as_str()),
                    summary: format!("{} 实时行情流未就绪 ({})", ex_name, err_tail),
                    recommendation: format!(
                        "检查新加坡节点到 {} WebSocket 网关连通性或防火墙策略",
                        ex_name
                    ),
                });
            } else if vh.status == "STALE_FEED"
                || (vh.stale_pairs_count > 0 && vh.stale_pairs_count * 2 >= vh.live_pairs_count)
            {
                issues.push(DiagnosticIssue {
                    code: format!("feed_stale_{}", vh.exchange.as_str()),
                    severity: "warning".to_string(),
                    component: format!("market_feed:{}", vh.exchange.as_str()),
                    summary: format!(
                        "{} 存在 {}/{} 个盘口超过 12 秒未刷新（策略层已自动屏蔽过期盘口防假信号）",
                        ex_name, vh.stale_pairs_count, vh.live_pairs_count
                    ),
                    recommendation:
                        "检查该交易所 WebSocket 推流是否卡顿或对应交叉币对流动性是否枯竭"
                            .to_string(),
                });
            }
        }
    }

    /// 检查工作节点在线状态、数据库连接降级与风控熔断异常。
    fn inspect_cluster_and_storage_issues(
        &self,
        uptime_secs: i64,
        online_workers: usize,
        enabled_strategies: usize,
        db_status: &crate::persistence::DatabaseStatusSnapshot,
        issues: &mut Vec<DiagnosticIssue>,
    ) {
        if uptime_secs >= MIN_UPTIME_FOR_FEED_CHECK_SECS
            && enabled_strategies > 0
            && online_workers == 0
            && self.config_mgr.get().cluster.node_role == crate::types::NodeRole::ControlPlane
        {
            issues.push(DiagnosticIssue {
                code: "fleet_no_online_workers".to_string(),
                severity: "critical".to_string(),
                component: "worker_fleet".to_string(),
                summary: format!(
                    "当前已启用 {} 个策略，但在线 arb-worker 执行节点数为 0",
                    enabled_strategies
                ),
                recommendation:
                    "检查 arb-worker systemd 服务状态与 ARB_CLUSTER_SECRET 集群令牌一致性"
                        .to_string(),
            });
        }
        if !db_status.connected {
            issues.push(DiagnosticIssue {
                code: "db_disconnected".to_string(),
                severity: "critical".to_string(),
                component: "database".to_string(),
                summary: format!("云数据库连接异常 ({})", db_status.status_note),
                recommendation: "检查 ARB_DATABASE_URL / Aiven PostgreSQL 网络白名单与 TLS 证书状态".to_string(),
            });
        }
        let rk = self
            .risk_engine
            .status_snapshot_with_store(Some(&self.store));
        if rk.circuit_breaker_active {
            issues.push(DiagnosticIssue {
                code: "risk_circuit_breaker".to_string(),
                severity: "critical".to_string(),
                component: "risk_engine".to_string(),
                summary: format!(
                    "全局风控紧急熔断已激活 ({})",
                    rk.circuit_breaker_reason
                        .unwrap_or_else(|| "人工或自动触发".to_string())
                ),
                recommendation: "排查单腿失败或回撤原因后，在管理后台手动解除熔断".to_string(),
            });
        }
        if !rk.stablecoin_peg_healthy {
            issues.push(DiagnosticIssue {
                code: "risk_stablecoin_depeg".to_string(),
                severity: "critical".to_string(),
                component: "risk_engine".to_string(),
                summary: format!(
                    "检测到稳定币汇率偏离告警 (USDC={}, FDUSD={})",
                    rk.usdc_usdt_peg, rk.fdusd_usdt_peg
                ),
                recommendation: "核实稳定币市场脱锚风险，保护盾已自动拦截新开仓".to_string(),
            });
        }
        self.inspect_worker_capability_skew(issues);
        self.inspect_live_delta_and_orphan_orders(issues);
    }

    /// 巡检实盘同步账本中的跨所净敞口单边偏离（`>= $10`）与长时间未成交滞留挂单（`> 60s`）。
    /// 对明确归属已启用/近期活跃单腿方向性量化策略（`is_intentional_unhedged_perp_strategy`）且无回滚失败的正常持仓予以豁免。
    fn inspect_live_delta_and_orphan_orders(&self, issues: &mut Vec<DiagnosticIssue>) {
        if self.config_mgr.get().execution_mode != ExecutionMode::Live {
            return;
        }
        let snap = self.exchange_ledger.snapshot(50, 20);
        let now_ms = Utc::now().timestamp_millis();
        let sym_net_usd = self.compute_unexempted_perp_net_delta_usd(&snap.positions);
        let unhedged: Vec<String> = sym_net_usd
            .into_iter()
            .filter(|(_, net_usd)| net_usd.abs() >= dec!(10))
            .map(|(sym, net_usd)| format!("{} ({:+.1}U)", sym, net_usd))
            .collect();
        if !unhedged.is_empty() {
            issues.push(DiagnosticIssue {
                code: "execution_unhedged_perp_delta".to_string(),
                severity: "warning".to_string(),
                component: "execution:delta_reconciler".to_string(),
                summary: format!(
                    "检测到 {} 个币对跨所合约净头寸未完全对冲：{}",
                    unhedged.len(),
                    unhedged.join(", ")
                ),
                recommendation:
                    "前往「策略详情 -> 当前仓位」或「交易所订单与仓位」平掉单边多余差额敞口"
                        .to_string(),
            });
        }
        let stale_open_cnt = snap
            .orders
            .iter()
            .filter(|o| {
                matches!(
                    o.status.to_ascii_uppercase().as_str(),
                    "NEW" | "OPEN" | "PARTIALLY_FILLED"
                ) && now_ms.saturating_sub(o.created_at_ms) > 60_000
            })
            .count();
        if stale_open_cnt > 0 {
            issues.push(DiagnosticIssue {
                code: "execution_orphan_open_orders".to_string(),
                severity: "warning".to_string(),
                component: "execution:order_hygiene".to_string(),
                summary: format!(
                    "检测到 {} 笔驻留超过 60 秒的未成交活跃限价挂单占用保证金",
                    stale_open_cnt
                ),
                recommendation: "检查并撤销交易所上残留的历史 Post-Only / 限价未成交挂单"
                    .to_string(),
            });
        }
    }

    /// 计算剔除合法单腿方向性量化仓位后的各币对永续净敞口（USD）。
    fn compute_unexempted_perp_net_delta_usd(
        &self,
        positions: &[crate::types::ExchangeSyncedPosition],
    ) -> std::collections::BTreeMap<String, Decimal> {
        let mut rollback_failed_symbols: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        let mut recent_exec_instances: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        for rep in &self.telemetry.read().recent_executions {
            if let Some(inst_id) = rep.execution_instance_id.as_deref() {
                recent_exec_instances.insert(inst_id.to_string());
            }
            if rep.status == crate::types::ExecutionStatus::RollbackFailed {
                for leg in rep.leg_results.iter().chain(rep.rollback_results.iter()) {
                    rollback_failed_symbols.insert(leg.symbol.to_ascii_uppercase());
                }
            }
        }
        let open_hedged_symbols: std::collections::HashSet<String> = self
            .position_mgr
            .all_positions()
            .into_iter()
            .filter(|p| p.status.is_active_exposure())
            .map(|p| p.symbol.to_ascii_uppercase())
            .collect();
        let directional_instances: Vec<crate::rules::StrategyInstance> = self
            .rule_engine
            .list_instances()
            .into_iter()
            .filter(|inst| {
                inst.archetype.is_intentional_unhedged_perp_strategy()
                    && (inst.enabled || recent_exec_instances.contains(&inst.instance_id))
            })
            .collect();

        let mut sym_net_usd: std::collections::BTreeMap<String, Decimal> =
            std::collections::BTreeMap::new();
        for pos in positions {
            let sym_up = pos.symbol.to_ascii_uppercase();
            let covered_directional = !rollback_failed_symbols.contains(&sym_up)
                && !open_hedged_symbols.contains(&sym_up)
                && self.is_position_covered_by_directional_quant(pos, &directional_instances);
            if covered_directional {
                continue;
            }
            let sign = if pos.direction.eq_ignore_ascii_case("SHORT") {
                dec!(-1)
            } else {
                Decimal::ONE
            };
            *sym_net_usd.entry(pos.symbol.clone()).or_default() += pos.notional_usd * sign;
        }
        sym_net_usd
    }

    fn is_position_covered_by_directional_quant(
        &self,
        pos: &crate::types::ExchangeSyncedPosition,
        directional_instances: &[crate::rules::StrategyInstance],
    ) -> bool {
        let sym_up = pos.symbol.to_ascii_uppercase();
        directional_instances.iter().any(|inst| {
            let sym_ok = inst.symbols.is_empty()
                || inst.symbols.iter().any(|s| s.eq_ignore_ascii_case(&sym_up));
            if !sym_ok {
                return false;
            }
            let budget = inst
                .allocated_capital_usd
                .max(inst.order_notional_usd * dec!(2));
            if budget > Decimal::ZERO && pos.notional_usd > budget {
                return false;
            }
            let has_explicit_acc =
                !inst.account_ids.is_empty() || !inst.target_account_ids.is_empty();
            if has_explicit_acc && !pos.account_id.is_empty() {
                return inst.account_ids.iter().any(|a| a == &pos.account_id)
                    || inst.target_account_ids.iter().any(|a| a == &pos.account_id);
            }
            inst.allowed_exchanges(Some(&self.account_registry))
                .contains(&pos.exchange)
                || inst
                    .target_exchanges(Some(&self.account_registry))
                    .contains(&pos.exchange)
        })
    }

    /// 检查在线执行节点所支持的交易所集合是否落后于当前已启用策略所配置的交易所列表，防止版本不一致时被静默裁剪。
    fn inspect_worker_capability_skew(&self, issues: &mut Vec<DiagnosticIssue>) {
        let active_exchanges: std::collections::BTreeSet<ExchangeId> = self
            .rule_engine
            .list_instances()
            .into_iter()
            .filter(|inst| inst.enabled)
            .flat_map(|inst| {
                inst.allowed_exchanges(Some(&self.account_registry))
                    .into_iter()
                    .chain(inst.target_exchanges(Some(&self.account_registry)))
            })
            .collect();
        if active_exchanges.is_empty() {
            return;
        }
        let fleet_snap = self.fleet.snapshot(self);
        for node in fleet_snap
            .nodes
            .iter()
            .filter(|n| n.status == crate::types::WorkerNodeStatus::Online)
        {
            for ex in [
                ExchangeId::Astralx,
                ExchangeId::Hotcoin,
                ExchangeId::Hyperliquid,
            ] {
                if active_exchanges.contains(&ex)
                    && !node.venue_latencies.iter().any(|p| p.exchange == ex)
                {
                    issues.push(DiagnosticIssue {
                        code: format!("worker_missing_exchange_{}_{}", node.node_id, ex.as_str()),
                        severity: "warning".to_string(),
                        component: format!("worker:{}", node.node_id),
                        summary: format!(
                            "执行节点 {} 尚未上报 {} 交易所能力，租约下发时该交易所已被兼容层裁剪",
                            node.node_id,
                            ex.display_name()
                        ),
                        recommendation: format!(
                            "升级并重启 {} 节点的 arb-worker 二进制以启用 {} 实时行情与套利评估",
                            node.node_id,
                            ex.display_name()
                        ),
                    });
                }
            }
        }
    }

    /// 检查主机 CPU/内存/Swap/句柄压力及热路径分片、WAL 队列、数据库与交易所网络延迟退化问题。
    fn inspect_performance_issues(
        &self,
        host: &crate::observability::HostPerformanceSnapshot,
        pipe: &crate::observability::PipelinePerformanceSnapshot,
        issues: &mut Vec<DiagnosticIssue>,
    ) {
        use crate::observability::{
            HIGH_CPU_LOAD_PER_CORE_PCT, HIGH_EXCHANGE_RTT_THRESHOLD_MS, HIGH_MEMORY_USED_PCT,
            HIGH_OPEN_FDS_THRESHOLD, HIGH_SWAP_USED_PCT, LOW_MEMORY_AVAILABLE_MB,
            SLOW_DB_PING_THRESHOLD_MS, WAL_QUEUE_PRESSURE_PCT,
        };
        let cpu_cores = host.cpu_cores.max(1) as f64;
        let load_5m_pct = (host.cpu_load_5m / cpu_cores) * 100.0;
        // 仅当 1m 与 5m 单核平均负载持续偏高时告警，过滤整点研究任务短时峰值误报
        if host.cpu_load_per_core_pct >= HIGH_CPU_LOAD_PER_CORE_PCT
            && load_5m_pct >= HIGH_CPU_LOAD_PER_CORE_PCT
        {
            issues.push(DiagnosticIssue {
                code: "perf_high_cpu_load".to_string(),
                severity: "warning".to_string(),
                component: "system_perf:cpu".to_string(),
                summary: format!(
                    "主机 CPU 单核负载率持续偏高 (1m={:.1}% / load={:.2}, 5m={:.1}% / load={:.2})",
                    host.cpu_load_per_core_pct, host.cpu_load_1m, load_5m_pct, host.cpu_load_5m
                ),
                recommendation: "检查突发流量或考虑升级实例 CPU 规格以留足计算余量"
                    .to_string(),
            });
        }
        if host.host_mem_total_mb > 0
            && (host.host_mem_used_pct >= HIGH_MEMORY_USED_PCT
                || host.host_mem_available_mb <= LOW_MEMORY_AVAILABLE_MB)
        {
            issues.push(DiagnosticIssue {
                code: "perf_high_memory_pressure".to_string(),
                severity: "critical".to_string(),
                component: "system_perf:memory".to_string(),
                summary: format!(
                    "主机可用物理内存紧张 (已用 {:.1}%, 剩余 {}MB, 进程 RSS={}MB)",
                    host.host_mem_used_pct, host.host_mem_available_mb, host.process_rss_mb
                ),
                recommendation: "排查内存增长或扩容实例内存，防止触发 Linux OOM Killer".to_string(),
            });
        }
        if host.host_swap_total_mb > 0 && host.host_swap_used_pct >= HIGH_SWAP_USED_PCT {
            issues.push(DiagnosticIssue {
                code: "perf_high_swap_usage".to_string(),
                severity: "warning".to_string(),
                component: "system_perf:swap".to_string(),
                summary: format!(
                    "主机 Swap 交换分区占用偏高 ({}MB / {:.1}%)",
                    host.host_swap_used_mb, host.host_swap_used_pct
                ),
                recommendation: "高频套利对页交换延迟敏感，建议释放内存或升级实例内存规格"
                    .to_string(),
            });
        }
        if host.open_fds_count >= HIGH_OPEN_FDS_THRESHOLD {
            issues.push(DiagnosticIssue {
                code: "perf_fd_exhaustion_risk".to_string(),
                severity: "warning".to_string(),
                component: "system_perf:fds".to_string(),
                summary: format!("进程打开的文件句柄数较高 ({})", host.open_fds_count),
                recommendation: "检查连接泄漏或调高 systemd LimitNOFILE 上限".to_string(),
            });
        }
        self.inspect_pipeline_latency_issues(
            pipe,
            WAL_QUEUE_PRESSURE_PCT,
            SLOW_DB_PING_THRESHOLD_MS,
            HIGH_EXCHANGE_RTT_THRESHOLD_MS,
            issues,
        );
    }

    fn inspect_pipeline_latency_issues(
        &self,
        pipe: &crate::observability::PipelinePerformanceSnapshot,
        wal_pct_limit: f64,
        db_ms_limit: u64,
        rtt_ms_limit: u64,
        issues: &mut Vec<DiagnosticIssue>,
    ) {
        let agg = self.fleet.aggregated_cluster_runtime(self.cluster.snapshot());
        let sla_quarantined_count = agg
            .sandboxes
            .iter()
            .filter(|s| s.status == crate::types::SandboxStatus::QuarantinedLatencySla)
            .count();
        let breaching_sandboxes: Vec<&crate::types::StrategySandboxSnapshot> = agg
            .sandboxes
            .iter()
            .filter(|s| {
                let budget = if s.sla_budget_us > 0 {
                    s.sla_budget_us
                } else {
                    pipe.strategy_sla_budget_us
                };
                budget > 0 && s.p99_eval_us > budget
            })
            .collect();
        if let Some(worst) = breaching_sandboxes.iter().copied().max_by_key(|s| {
            let budget = if s.sla_budget_us > 0 {
                s.sla_budget_us
            } else {
                pipe.strategy_sla_budget_us
            };
            s.p99_eval_us.saturating_sub(budget)
        }) {
            let worst_budget = if worst.sla_budget_us > 0 {
                worst.sla_budget_us
            } else {
                pipe.strategy_sla_budget_us
            };
            issues.push(DiagnosticIssue {
                code: "perf_strategy_sla_breach".to_string(),
                severity: "warning".to_string(),
                component: "pipeline_perf:strategy".to_string(),
                summary: format!(
                    "策略沙箱 '{}' 评估实时延迟超出自身 SLA 预算 (当前 P99 {}µs > 预算 {}µs，累计超时 {} 次 / 历史峰值 {}µs)",
                    worst.strategy_id,
                    worst.p99_eval_us,
                    worst_budget,
                    worst.sla_breaches_total,
                    worst.max_eval_us,
                ),
                recommendation: "增加 worker_shards 分片并发度或收窄单策略订阅币对数量".to_string(),
            });
        } else if agg.sandboxes.is_empty() && pipe.strategy_p99_eval_us > pipe.strategy_sla_budget_us
        {
            issues.push(DiagnosticIssue {
                code: "perf_strategy_sla_breach".to_string(),
                severity: "warning".to_string(),
                component: "pipeline_perf:strategy".to_string(),
                summary: format!(
                    "策略评估实时延迟超出 SLA 预算 (当前 P99 {}µs > 预算 {}µs，累计超时 {} 次 / 历史峰值 {}µs)",
                    pipe.strategy_p99_eval_us,
                    pipe.strategy_sla_budget_us,
                    pipe.strategy_sla_breaches_total,
                    pipe.strategy_max_eval_us,
                ),
                recommendation: "增加 worker_shards 分片并发度或收窄单策略订阅币对数量".to_string(),
            });
        } else if sla_quarantined_count > 0 {
            issues.push(DiagnosticIssue {
                code: "perf_strategy_sla_breach".to_string(),
                severity: "warning".to_string(),
                component: "pipeline_perf:strategy".to_string(),
                summary: format!(
                    "有 {} 个策略沙箱因瞬时连续超时处于 60s 自动冷却恢复期 (当前实时 P99 {}µs / 预算 {}µs)",
                    sla_quarantined_count,
                    pipe.strategy_p99_eval_us,
                    pipe.strategy_sla_budget_us,
                ),
                recommendation: "冷却期满将自动恢复 50% 采样探测并在健康评估后回归正常状态".to_string(),
            });
        }
        let wal_pct = if pipe.wal_queue_capacity > 0 {
            (pipe.wal_pending_depth as f64 / pipe.wal_queue_capacity as f64) * 100.0
        } else {
            0.0
        };
        if wal_pct >= wal_pct_limit {
            issues.push(DiagnosticIssue {
                code: "perf_wal_backpressure".to_string(),
                severity: "warning".to_string(),
                component: "pipeline_perf:wal".to_string(),
                summary: format!(
                    "异步数据库 WAL 队列积压达 {:.1}% ({}/{})",
                    wal_pct, pipe.wal_pending_depth, pipe.wal_queue_capacity
                ),
                recommendation: "检查云数据库写入吞吐与跨区网络延迟".to_string(),
            });
        }
        if pipe.db_ping_ms >= db_ms_limit {
            issues.push(DiagnosticIssue {
                code: "perf_slow_database_rtt".to_string(),
                severity: "warning".to_string(),
                component: "pipeline_perf:database".to_string(),
                summary: format!("云数据库探测延迟偏高 ({}ms)", pipe.db_ping_ms),
                recommendation: "建议将云数据库实例迁移至与执行节点相同的亚太区域以降低持久化延迟"
                    .to_string(),
            });
        }
        if pipe.max_exchange_rtt_ms >= rtt_ms_limit {
            let detail = self
                .fleet
                .snapshot(self)
                .nodes
                .into_iter()
                .filter(|n| n.status == crate::types::WorkerNodeStatus::Online)
                .flat_map(|n| {
                    let nid = n.node_id;
                    n.venue_latencies
                        .into_iter()
                        .map(move |p| (nid.clone(), p.exchange, p.rtt_ms))
                })
                .max_by_key(|(_, _, rtt)| *rtt)
                .map(|(nid, ex, rtt)| format!("node={}, exchange={}, rtt={}ms", nid, ex, rtt))
                .unwrap_or_else(|| format!("rtt={}ms", pipe.max_exchange_rtt_ms));
            issues.push(DiagnosticIssue {
                code: "perf_high_exchange_rtt".to_string(),
                severity: "warning".to_string(),
                component: "pipeline_perf:exchange_rtt".to_string(),
                summary: format!(
                    "执行节点到活跃交易所最大网络 RTT 偏高 ({})",
                    detail
                ),
                recommendation: "建议将对应交易所策略亲和调度至东京/新加坡就近节点".to_string(),
            });
        }
    }

    /// 检查进程运行时崩溃、策略沙箱隔离崩溃、HTTP 5xx 错误、数据库写入异常及 WAL 溢出丢包。
    fn inspect_system_error_issues(
        &self,
        errs: &crate::observability::SystemErrorSummary,
        issues: &mut Vec<DiagnosticIssue>,
    ) {
        if errs.runtime_panics_total > 0 {
            issues.push(DiagnosticIssue {
                code: "err_runtime_panic".to_string(),
                severity: "critical".to_string(),
                component: "system_error:panic".to_string(),
                summary: format!(
                    "检测到 {} 次运行时线程或异步任务 Panic 崩溃",
                    errs.runtime_panics_total
                ),
                recommendation: "立即查看 recent_errors 与 journalctl 错误堆栈定位崩溃代码位置"
                    .to_string(),
            });
        }
        if errs.quarantined_sandboxes_count > 0 {
            issues.push(DiagnosticIssue {
                code: "err_strategy_sandbox_quarantined".to_string(),
                severity: "critical".to_string(),
                component: "system_error:sandbox".to_string(),
                summary: format!(
                    "有 {} 个策略沙箱因异常崩溃被自动隔离停机 (累计捕获 {} 次)",
                    errs.quarantined_sandboxes_count, errs.sandbox_panics_total
                ),
                recommendation: "检查策略异常详情后在集群管理页重置对应策略沙箱".to_string(),
            });
        }
        if errs.http_5xx_total > 0 {
            issues.push(DiagnosticIssue {
                code: "err_http_5xx".to_string(),
                severity: "warning".to_string(),
                component: "system_error:http_api".to_string(),
                summary: format!(
                    "管理端 API 累计发生 {} 次 HTTP 5xx 服务端异常响应",
                    errs.http_5xx_total
                ),
                recommendation: "查看 diagnostics.error_summary.recent_errors 中记录的出错接口路径"
                    .to_string(),
            });
        }
        if errs.recent_db_errors_window > 0 || errs.wal_dropped_overflow_total > 0 {
            issues.push(DiagnosticIssue {
                code: "err_database_persistence".to_string(),
                severity: "critical".to_string(),
                component: "system_error:database".to_string(),
                summary: format!(
                    "数据库持久化出现异常 (近15分钟 SQL 错误={} 次 / 累计={} 次, WAL 溢出丢弃={} 条)",
                    errs.recent_db_errors_window, errs.db_errors_total, errs.wal_dropped_overflow_total
                ),
                recommendation:
                    "检查 Aiven PostgreSQL 连接数上限、磁盘配额及 recent_errors 错误明细"
                        .to_string(),
            });
        }
    }

    /// 执行单次后台健康巡检：输出结构化运行脉冲日志，并将新发现的异常同步写入系统告警面板。
    pub fn run_health_watchdog_tick(&self, tick_seq: u64) -> RuntimeDiagnosticsReport {
        let report = self.collect_runtime_diagnostics();
        let decay = self.backtest_lab.decay_summary();
        let opps_total = self.telemetry.read().opportunities_detected;

        if tick_seq.is_multiple_of(2) {
            let live_venues = report
                .venue_health
                .iter()
                .filter(|v| v.status == "LIVE_WS")
                .count();
            tracing::info!(
                status = %report.overall_status,
                live_venues = live_venues,
                books = report.live_books_total,
                funding = report.live_funding_total,
                workers = report.online_workers,
                worker_ticks = self.fleet.total_worker_ticks(),
                opps_total = opps_total,
                decay_50ms_pct = %decay.survival_rate_50ms_pct,
                cpu_pct = report.host_performance.cpu_load_per_core_pct,
                mem_pct = report.host_performance.host_mem_used_pct,
                mem_avail_mb = report.host_performance.host_mem_available_mb,
                swap_mb = report.host_performance.host_swap_used_mb,
                rss_mb = report.host_performance.process_rss_mb,
                fds = report.host_performance.open_fds_count,
                db_ping_ms = report.db_ping_ms,
                http_5xx = report.error_summary.http_5xx_total,
                db_errs = report.error_summary.db_errors_total,
                panics = report.error_summary.runtime_panics_total + report.error_summary.sandbox_panics_total,
                issues = report.issues.len(),
                "系统运行期全链路健康与性能巡检脉冲"
            );
        }

        for issue in &report.issues {
            if self
                .observability
                .should_log_issue(&issue.code, ALERT_DEDUP_COOLDOWN_MS)
            {
                tracing::warn!(
                    code = %issue.code,
                    severity = %issue.severity,
                    component = %issue.component,
                    summary = %issue.summary,
                    "运行期健康巡检发现异常"
                );
            }
            let sev = if issue.severity == "critical" {
                AlertSeverity::Critical
            } else {
                AlertSeverity::Warning
            };
            self.alert_mgr.emit_deduped(
                &issue.code,
                ALERT_DEDUP_COOLDOWN_MS,
                sev,
                issue.component.clone(),
                issue.summary.clone(),
                issue.recommendation.clone(),
            );
        }
        if !report.issues.is_empty() {
            self.publish_rcu_snapshot();
        }
        report
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rules::{StrategyArchetype, StrategyInstance};
    use crate::types::ExchangeSyncedPosition;
    use arb_ledger::AccountLedgerPullResult;

    #[test]
    fn delta_patrol_exempts_directional_quant_positions_but_flags_unhedged_arb_legs() {
        let cfg = crate::config::SystemConfig {
            execution_mode: ExecutionMode::Live,
            ..Default::default()
        };
        let engine = ArbitrageEngine::new(cfg);

        let quant_inst = StrategyInstance {
            instance_id: "inst-bb-fade".to_string(),
            name: "实盘布林接针".to_string(),
            archetype: StrategyArchetype::QuantBollingerLimitFade,
            enabled: true,
            symbols: vec!["ARB/USDT".to_string()],
            account_ids: vec!["acc-bn".to_string()],
            allocated_capital_usd: dec!(100),
            order_notional_usd: dec!(25),
            ..StrategyInstance::default()
        };
        engine
            .rule_engine
            .upsert_instance_cas(quant_inst, None)
            .unwrap();

        let arb_inst = StrategyInstance {
            instance_id: "inst-perp-arb".to_string(),
            name: "跨所永续对冲".to_string(),
            archetype: StrategyArchetype::PerpSpatialTaker,
            enabled: true,
            symbols: vec!["BTC/USDT".to_string()],
            account_ids: vec!["acc-bn".to_string()],
            allocated_capital_usd: dec!(100),
            order_notional_usd: dec!(25),
            ..StrategyInstance::default()
        };
        engine
            .rule_engine
            .upsert_instance_cas(arb_inst, None)
            .unwrap();

        let mk_pos = |sym: &str, notional: Decimal| ExchangeSyncedPosition {
            uid: format!("acc-bn:binance:{sym}:LONG"),
            account_id: "acc-bn".to_string(),
            exchange: ExchangeId::Binance,
            symbol: sym.to_string(),
            instrument: InstrumentType::Perp,
            direction: "LONG".to_string(),
            quantity: dec!(10),
            notional_usd: notional,
            entry_price: dec!(1),
            mark_price: dec!(1),
            liquidation_price: None,
            unrealized_pnl_usd: Decimal::ZERO,
            cumulative_funding_usd: Decimal::ZERO,
            leverage: dec!(3),
            margin_mode: "cross".to_string(),
            margin_used_usd: dec!(8),
            updated_at_ms: Utc::now().timestamp_millis(),
        };

        engine
            .exchange_ledger
            .ingest_account_pull(AccountLedgerPullResult {
                account_id: "acc-bn".to_string(),
                exchange: ExchangeId::Binance,
                synced_at_ms: Utc::now().timestamp_millis(),
                sync_ok: true,
                error_message: None,
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_initial_margin_usd: None,
                positions: vec![mk_pos("ARB/USDT", dec!(24.5)), mk_pos("BTC/USDT", dec!(25.0))],
                orders: vec![],
                trades: vec![],
            });

        let mut issues = Vec::new();
        engine.inspect_live_delta_and_orphan_orders(&mut issues);
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].code, "execution_unhedged_perp_delta");
        assert!(issues[0].summary.contains("BTC/USDT"));
        assert!(!issues[0].summary.contains("ARB/USDT"));
    }
}
