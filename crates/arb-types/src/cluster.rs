use std::fmt;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Deployment role of an ArbitrageOS v2.0 process node.
/// Supports single-binary `AllInOne` local execution as well as horizontally split distributed planes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum NodeRole {
    #[default]
    AllInOne,
    MdGateway,
    StrategyShard,
    OmsExecutor,
    ControlPlane,
}

impl NodeRole {
    pub fn as_str(&self) -> &'static str {
        match self {
            NodeRole::AllInOne => "all-in-one",
            NodeRole::MdGateway => "md-gateway",
            NodeRole::StrategyShard => "strategy-shard",
            NodeRole::OmsExecutor => "oms-executor",
            NodeRole::ControlPlane => "control-plane",
        }
    }
}

impl fmt::Display for NodeRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Fault-isolation state of an individual strategy sandbox supervised by `StrategySandboxSupervisor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxStatus {
    Healthy,
    ThrottledSla,
    QuarantinedPanic,
    QuarantinedLatencySla,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardWorkerSnapshot {
    pub shard_id: usize,
    pub assigned_symbols_count: usize,
    pub sample_symbols: Vec<String>,
    pub pending_dirty_symbols: usize,
    pub max_queue_depth_seen: usize,
    pub enqueued_ticks_total: u64,
    pub conflated_ticks_total: u64,
    pub conflation_saved_pct: Decimal,
    pub evaluations_run_total: u64,
    pub last_eval_us: u64,
    pub p99_eval_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategySandboxSnapshot {
    pub strategy_id: String,
    pub label: String,
    pub status: SandboxStatus,
    pub evaluations_total: u64,
    pub panics_caught_total: u64,
    pub sla_breaches_total: u64,
    pub sla_budget_us: u64,
    pub last_eval_us: u64,
    pub p99_eval_us: u64,
    pub max_eval_us: u64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalWriterSnapshot {
    pub queue_capacity: usize,
    pub pending_queue_depth: usize,
    pub enqueued_records_total: u64,
    pub flushed_records_total: u64,
    pub flushed_batches_total: u64,
    pub dropped_overflow_total: u64,
    pub last_batch_flush_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RcuBroadcasterSnapshot {
    pub active_ws_subscribers: usize,
    pub frames_published_total: u64,
    pub last_payload_bytes: usize,
    pub serialized_books_capped_at: usize,
    pub total_books_in_store: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaneNodeHealth {
    pub plane_id: String,
    pub role: NodeRole,
    pub status: String,
    pub isolation_mode: String,
    pub last_heartbeat_ms: i64,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StressBenchmarkReport {
    pub simulated_pairs: usize,
    pub simulated_strategies: usize,
    pub worker_shards: usize,
    pub burst_ticks_injected: u64,
    pub conflated_stale_ticks: u64,
    pub conflation_ratio_pct: Decimal,
    pub actual_strategy_evals: u64,
    pub naive_monolith_evals: u64,
    pub inverted_index_pruned_pct: Decimal,
    pub elapsed_ms: u64,
    pub throughput_ticks_per_sec: u64,
    pub p50_shard_eval_us: u64,
    pub p99_shard_eval_us: u64,
    pub shard_distribution: Vec<u64>,
    pub timestamp_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterRuntimeSnapshot {
    pub architecture_version: String,
    pub active_node_role: NodeRole,
    pub worker_shards_count: usize,
    pub indexed_symbols_count: usize,
    pub indexed_strategy_bindings: usize,
    pub inverted_index_pruned_pct: Decimal,
    pub planes: Vec<PlaneNodeHealth>,
    pub shards: Vec<ShardWorkerSnapshot>,
    pub sandboxes: Vec<StrategySandboxSnapshot>,
    pub wal_writer: WalWriterSnapshot,
    pub rcu_broadcaster: RcuBroadcasterSnapshot,
    pub last_benchmark: Option<StressBenchmarkReport>,
}
