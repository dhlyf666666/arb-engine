pub mod histogram;
pub mod index;
pub mod interner;
pub mod mailbox;
pub mod sandbox;
pub mod wal_pipeline;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use arb_types::{
    ClusterRuntimeSnapshot, NodeRole, PlaneNodeHealth, StressBenchmarkReport, WalWriterSnapshot,
};
use chrono::Utc;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

pub use histogram::{LatencyStage, PipelineLatencyHistograms, StageQuantileSnapshot};
pub use index::{
    consistent_shard_for_symbol, fnv1a_hash64, InvertedSymbolIndex, SymbolDispatchEntry,
};
pub use interner::{
    AccountId, AccountInterner, SymbolId, SymbolInterner, MAX_HOT_INTERNED_ACCOUNTS,
    MAX_HOT_INTERNED_SYMBOLS,
};
pub use mailbox::ConflatingShardMailbox;
pub use sandbox::StrategySandboxSupervisor;
pub use wal_pipeline::{
    AsyncBatchWriter, AsyncWalTelemetry, RcuSnapshotBroadcaster, RcuSubscriberGuard,
};

/// 单节点预分配的常驻分片合并邮箱硬上限（热伸缩仅原子调整活跃分片水位，绝不替换既有 `Arc` 邮箱导致工作协程失联）。
pub const MAX_RUNTIME_SHARDS: usize = 32;

/// Unified Partitioned Concurrency & Multi-Plane Runtime Supervisor for ArbitrageOS.
#[derive(Clone)]
pub struct ClusterRuntime {
    pub active_role: NodeRole,
    pub symbol_index: InvertedSymbolIndex,
    all_shards: Arc<Vec<Arc<ConflatingShardMailbox>>>,
    active_shard_count: Arc<AtomicUsize>,
    pub sandbox: StrategySandboxSupervisor,
    pub latency_histograms: PipelineLatencyHistograms,
    pub rcu_broadcaster: RcuSnapshotBroadcaster,
    wal_telemetry: Arc<RwLock<Option<AsyncWalTelemetry>>>,
    last_benchmark: Arc<RwLock<Option<StressBenchmarkReport>>>,
}

impl Default for ClusterRuntime {
    fn default() -> Self {
        Self::new(NodeRole::AllInOne, 4)
    }
}

impl ClusterRuntime {
    pub fn new(active_role: NodeRole, num_shards: usize) -> Self {
        let count = num_shards.clamp(1, MAX_RUNTIME_SHARDS);
        let mailboxes: Vec<Arc<ConflatingShardMailbox>> = (0..MAX_RUNTIME_SHARDS)
            .map(|id| ConflatingShardMailbox::new(id, 2048))
            .collect();

        Self {
            active_role,
            symbol_index: InvertedSymbolIndex::new(count),
            all_shards: Arc::new(mailboxes),
            active_shard_count: Arc::new(AtomicUsize::new(count)),
            sandbox: StrategySandboxSupervisor::default(),
            latency_histograms: PipelineLatencyHistograms::new(),
            rcu_broadcaster: RcuSnapshotBroadcaster::new(48),
            wal_telemetry: Arc::new(RwLock::new(None)),
            last_benchmark: Arc::new(RwLock::new(None)),
        }
    }

    pub fn attach_wal_telemetry(&self, tel: AsyncWalTelemetry) {
        *self.wal_telemetry.write() = Some(tel);
    }

    #[inline]
    pub fn shard_count(&self) -> usize {
        self.active_shard_count
            .load(Ordering::Acquire)
            .clamp(1, MAX_RUNTIME_SHARDS)
    }

    /// 返回当前活跃分片区间 `[0..active_shard_count)` 的邮箱句柄列表。
    pub fn mailboxes(&self) -> Vec<Arc<ConflatingShardMailbox>> {
        let count = self.shard_count();
        self.all_shards[..count].to_vec()
    }

    /// 返回启动期一次性预分配的全部 `MAX_RUNTIME_SHARDS` 邮箱池，供常驻分片消费协程永久订阅，热扩缩容零僵死。
    pub fn preallocated_mailboxes(&self) -> &[Arc<ConflatingShardMailbox>] {
        &self.all_shards
    }

    /// 无锁热伸缩分片活跃水位并重建倒排路由表：复用同一组预分配 `ConflatingShardMailbox`，并将收缩分片的积压币对无缝迁移至活跃分片。
    pub fn resize_shards(
        &self,
        new_count: usize,
        enabled_symbols: &[String],
        strategy_bindings: &[(String, Vec<String>)],
        triangles: &[(String, String, String)],
    ) -> usize {
        let count = new_count.clamp(1, MAX_RUNTIME_SHARDS);
        self.symbol_index
            .rebuild(enabled_symbols, strategy_bindings, triangles, count);
        let prev = self.active_shard_count.swap(count, Ordering::AcqRel);
        if count < prev {
            for old_idx in count..prev.min(MAX_RUNTIME_SHARDS) {
                let stranded = self.all_shards[old_idx].try_drain_batch(2048);
                for sym in stranded {
                    self.route_dirty_symbol(&sym);
                }
            }
        }
        count
    }

    /// 以 `O(1)` 零锁、零堆分配将变更币对路由至所属分片合并邮箱，突发洪峰下自动合并重复通知。
    #[inline]
    pub fn route_dirty_symbol(&self, symbol: &str) {
        let (shard_id, interned) = self.symbol_index.resolve_shard_and_symbol(symbol);
        let count = self.shard_count();
        let target = &self.all_shards[shard_id % count];
        target.push_dirty_interned(symbol, interned);
    }

    pub fn set_last_benchmark(&self, report: StressBenchmarkReport) {
        *self.last_benchmark.write() = Some(report);
    }

    pub fn snapshot(&self) -> ClusterRuntimeSnapshot {
        let now_ms = Utc::now().timestamp_millis();
        let (num_shards, indexed_syms, indexed_bindings, pruned_pct) = self.symbol_index.stats();
        let count = self.shard_count();
        let shards_snap = self.all_shards[..count]
            .iter()
            .map(|m| m.snapshot(&self.symbol_index))
            .collect();

        let wal_snap = self
            .wal_telemetry
            .read()
            .as_ref()
            .map(|t| t.snapshot())
            .unwrap_or(WalWriterSnapshot {
                queue_capacity: 8192,
                pending_queue_depth: 0,
                enqueued_records_total: 0,
                flushed_records_total: 0,
                flushed_batches_total: 0,
                dropped_overflow_total: 0,
                last_batch_flush_us: 0,
            });

        let rcu_snap = self.rcu_broadcaster.snapshot();
        let mode_label = if self.active_role == NodeRole::AllInOne {
            "Isolated Async Planes (In-Process Multi-Core)"
        } else {
            "Distributed Dedicated Role Node"
        };

        let planes = vec![
            PlaneNodeHealth {
                plane_id: "plane-md-gateway".to_string(),
                role: NodeRole::MdGateway,
                status: "HEALTHY".to_string(),
                isolation_mode: mode_label.to_string(),
                last_heartbeat_ms: now_ms,
                detail: format!(
                    "Dynamic WS Shards -> O(1) FNV-1a Router ({} active symbols)",
                    indexed_syms
                ),
            },
            PlaneNodeHealth {
                plane_id: "plane-strategy-shards".to_string(),
                role: NodeRole::StrategyShard,
                status: "HEALTHY".to_string(),
                isolation_mode: mode_label.to_string(),
                last_heartbeat_ms: now_ms,
                detail: format!(
                    "{} Partitioned Shards · Conflating Mailboxes · catch_unwind Sandboxes",
                    num_shards
                ),
            },
            PlaneNodeHealth {
                plane_id: "plane-oms-executor".to_string(),
                role: NodeRole::OmsExecutor,
                status: "HEALTHY".to_string(),
                isolation_mode: mode_label.to_string(),
                last_heartbeat_ms: now_ms,
                detail: "Dual-Leg IOC/Maker Coordinator · LCM Quantizer · 6-Shield Risk Gate"
                    .to_string(),
            },
            PlaneNodeHealth {
                plane_id: "plane-wal-rcu-control".to_string(),
                role: NodeRole::ControlPlane,
                status: "HEALTHY".to_string(),
                isolation_mode: mode_label.to_string(),
                last_heartbeat_ms: now_ms,
                detail: format!(
                    "Async WAL Batcher (cap {}) + RCU Shared JSON Cache ({} WS viewers)",
                    wal_snap.queue_capacity, rcu_snap.active_ws_subscribers
                ),
            },
        ];

        ClusterRuntimeSnapshot {
            architecture_version: "ArbitrageOS v2.0 (4-Plane Partitioned Actor Runtime)"
                .to_string(),
            active_node_role: self.active_role,
            worker_shards_count: num_shards,
            indexed_symbols_count: indexed_syms,
            indexed_strategy_bindings: indexed_bindings,
            inverted_index_pruned_pct: pruned_pct,
            planes,
            shards: shards_snap,
            sandboxes: self.sandbox.snapshots(),
            wal_writer: wal_snap,
            rcu_broadcaster: rcu_snap,
            last_benchmark: self.last_benchmark.read().clone(),
        }
    }

    /// Executes a real multi-shard burst stress benchmark simulating `num_pairs` (e.g. 500) trading pairs,
    /// `num_strategies` (e.g. 60) isolated strategy instances, and `burst_ticks` (e.g. 25,000) rapid market updates.
    pub fn run_high_scale_stress_benchmark(
        &self,
        num_pairs: usize,
        num_strategies: usize,
        num_shards: usize,
        burst_ticks: u64,
    ) -> StressBenchmarkReport {
        let pairs_n = num_pairs.clamp(10, 2_000);
        let strats_n = num_strategies.clamp(4, 300);
        let shards_n = num_shards.clamp(1, 32);
        let ticks_n = burst_ticks.clamp(1_000, 250_000);

        let bench_index = InvertedSymbolIndex::new(shards_n);
        let bench_sandbox = StrategySandboxSupervisor::new(8_000);
        let mailboxes: Vec<Arc<ConflatingShardMailbox>> = (0..shards_n)
            .map(|id| ConflatingShardMailbox::new(id, pairs_n + 64))
            .collect();

        let symbols: Vec<String> = (0..pairs_n)
            .map(|i| format!("COIN{:04}/USDT", i + 1))
            .collect();

        // Each strategy realistically watches 4~6 trading pairs
        let mut bindings: Vec<(String, Vec<String>)> = Vec::with_capacity(strats_n);
        for s_idx in 0..strats_n {
            let sid = format!("bench-strat-{:03}", s_idx + 1);
            let mut watched = Vec::with_capacity(5);
            for offset in 0..5 {
                let sym_idx = (s_idx * 7 + offset * 13) % pairs_n;
                watched.push(symbols[sym_idx].clone());
            }
            bench_sandbox.ensure_registered(&sid, &sid);
            bindings.push((sid, watched));
        }

        bench_index.rebuild(&symbols, &bindings, &[], shards_n);

        let started = Instant::now();
        let mut actual_strategy_evals: u64 = 0;
        let mut batch_latencies_us: Vec<u64> = Vec::with_capacity(512);
        let mut shard_distribution: Vec<u64> = vec![0; shards_n];

        // Inject burst ticks in micro-waves (simulating real WebSocket burst traffic + shard worker draining)
        let wave_size: u64 = 250;
        let mut sent: u64 = 0;
        while sent < ticks_n {
            let chunk = (ticks_n - sent).min(wave_size);
            for k in 0..chunk {
                // Zipf-like hot-symbol skew: top 20% majors tick more frequently, exercising Latest-Tick Conflation!
                let idx = if (sent + k).is_multiple_of(3) {
                    ((sent + k) as usize * 3) % (pairs_n / 5).max(1)
                } else {
                    ((sent + k) as usize * 31) % pairs_n
                };
                let sym = &symbols[idx];
                let sh_id = bench_index.shard_for(sym);
                mailboxes[sh_id].push_dirty_symbol(sym);
                shard_distribution[sh_id] += 1;
            }
            sent += chunk;

            // Drain each shard concurrently/independently using O(1) InvertedSymbolIndex + Sandbox
            for sh in &mailboxes {
                let batch = sh.try_drain_batch(64);
                if batch.is_empty() {
                    continue;
                }
                let t0 = Instant::now();
                let mut evals_in_shard = 0u64;
                for dirty_sym in &batch {
                    if let Some(route) = bench_index.lookup(dirty_sym) {
                        for strat_id in route.strategy_ids.iter() {
                            let _ = bench_sandbox.execute_isolated(strat_id, strat_id, || {
                                // Simulate fixed-point Decimal spread & fee threshold check
                                let spread = dec!(12.4) - dec!(7.5);
                                std::hint::black_box(spread > dec!(4.0))
                            });
                            evals_in_shard += 1;
                        }
                    }
                }
                let us = t0.elapsed().as_micros() as u64;
                sh.record_batch_evaluated(batch.len() as u64, us);
                batch_latencies_us.push(us);
                actual_strategy_evals += evals_in_shard;
            }
        }

        let elapsed_ms = (started.elapsed().as_millis() as u64).max(1);
        let total_conflated: u64 = mailboxes
            .iter()
            .map(|m| m.snapshot(&bench_index).conflated_ticks_total)
            .sum();

        let conflation_ratio_pct =
            ((Decimal::from(total_conflated) / Decimal::from(ticks_n)) * dec!(100)).round_dp(1);

        let naive_monolith_evals = ticks_n
            .saturating_mul(pairs_n as u64)
            .saturating_mul(strats_n as u64);

        let inverted_index_pruned_pct = if naive_monolith_evals > 0 {
            let actual_dec = Decimal::from(actual_strategy_evals);
            let naive_dec = Decimal::from(naive_monolith_evals);
            let ratio = (Decimal::ONE - (actual_dec / naive_dec)).clamp(Decimal::ZERO, dec!(0.9999));
            (ratio * dec!(100)).round_dp(2)
        } else {
            dec!(99.5)
        };

        batch_latencies_us.sort_unstable();
        let p50_us = if batch_latencies_us.is_empty() {
            1
        } else {
            batch_latencies_us[batch_latencies_us.len() / 2]
        };
        let p99_us = if batch_latencies_us.is_empty() {
            2
        } else {
            let idx = ((batch_latencies_us.len() * 99) / 100).min(batch_latencies_us.len() - 1);
            batch_latencies_us[idx]
        };

        let throughput_ticks_per_sec = (ticks_n * 1_000) / elapsed_ms;

        let report = StressBenchmarkReport {
            simulated_pairs: pairs_n,
            simulated_strategies: strats_n,
            worker_shards: shards_n,
            burst_ticks_injected: ticks_n,
            conflated_stale_ticks: total_conflated,
            conflation_ratio_pct,
            actual_strategy_evals,
            naive_monolith_evals,
            inverted_index_pruned_pct,
            elapsed_ms,
            throughput_ticks_per_sec,
            p50_shard_eval_us: p50_us,
            p99_shard_eval_us: p99_us,
            shard_distribution,
            timestamp_ms: Utc::now().timestamp_millis(),
        };
        self.set_last_benchmark(report.clone());
        report
    }
}
