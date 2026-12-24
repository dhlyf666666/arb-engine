use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use arb_types::{SandboxStatus, StrategySandboxSnapshot};
use crossbeam_utils::CachePadded;
use dashmap::DashMap;
use parking_lot::RwLock;

const LATENCY_RING_SIZE: usize = 256;
/// 仅对最近 120 秒窗口内的评估样本计算 P99，避免单次启动或 CPU 抖动尖峰永久钉死告警。
const RECENT_SLA_WINDOW_SECS: u32 = 120;
const STATUS_HEALTHY: u8 = 0;
const STATUS_THROTTLED_SLA: u8 = 1;
const STATUS_QUARANTINED_SLA: u8 = 2;
const STATUS_QUARANTINED_PANIC: u8 = 3;
/// SLA 超时隔离自动冷却恢复时长（秒）：冷却期满转入 50% 限流探测态，健康评估立即恢复。
const SLA_QUARANTINE_COOLDOWN_SECS: u32 = 60;

static MONOTONIC_EPOCH: OnceLock<Instant> = OnceLock::new();

#[inline]
fn monotonic_rel_secs() -> u32 {
    let origin = MONOTONIC_EPOCH.get_or_init(Instant::now);
    origin.elapsed().as_secs().min(u32::MAX as u64) as u32
}

#[inline]
fn pack_latency_sample(rel_secs: u32, elapsed_us: u64) -> u64 {
    let us = elapsed_us.clamp(1, u32::MAX as u64);
    ((rel_secs as u64) << 32) | us
}

#[inline]
fn unpack_latency_sample(packed: u64) -> (u32, u64) {
    ((packed >> 32) as u32, packed & (u32::MAX as u64))
}

fn encode_status(status: SandboxStatus) -> u8 {
    match status {
        SandboxStatus::Healthy => STATUS_HEALTHY,
        SandboxStatus::ThrottledSla => STATUS_THROTTLED_SLA,
        SandboxStatus::QuarantinedLatencySla => STATUS_QUARANTINED_SLA,
        SandboxStatus::QuarantinedPanic => STATUS_QUARANTINED_PANIC,
    }
}

fn decode_status(code: u8) -> SandboxStatus {
    match code {
        STATUS_THROTTLED_SLA => SandboxStatus::ThrottledSla,
        STATUS_QUARANTINED_SLA => SandboxStatus::QuarantinedLatencySla,
        STATUS_QUARANTINED_PANIC => SandboxStatus::QuarantinedPanic,
        _ => SandboxStatus::Healthy,
    }
}

struct SandboxMeta {
    label: String,
    last_error: Option<String>,
}

struct SandboxEntry {
    strategy_id: String,
    status_code: CachePadded<AtomicU8>,
    quarantined_sla_until_rel_secs: AtomicU32,
    sla_budget_us: AtomicU64,
    evaluations_total: CachePadded<AtomicU64>,
    throttle_gate_counter: CachePadded<AtomicU64>,
    panics_caught_total: AtomicU64,
    sla_breaches_total: CachePadded<AtomicU64>,
    consecutive_sla_breaches: CachePadded<AtomicU32>,
    last_eval_us: CachePadded<AtomicU64>,
    max_eval_us: CachePadded<AtomicU64>,
    ring_cursor: CachePadded<AtomicU64>,
    latencies_ring: [CachePadded<AtomicU64>; LATENCY_RING_SIZE],
    arm_panic_drill: AtomicBool,
    meta: RwLock<SandboxMeta>,
}

/// 无锁热路径策略隔离沙箱监督器：通过 `catch_unwind` 隔离崩溃，并使用原子环形缓冲统计微秒级耗时，彻底消除多分片并发评估时的互斥锁争用。
#[derive(Clone)]
pub struct StrategySandboxSupervisor {
    entries: Arc<DashMap<String, Arc<SandboxEntry>>>,
    default_sla_budget_us: u64,
}

impl Default for StrategySandboxSupervisor {
    fn default() -> Self {
        Self::new(8_000)
    }
}

impl StrategySandboxSupervisor {
    pub fn new(default_sla_budget_us: u64) -> Self {
        Self {
            entries: Arc::new(DashMap::new()),
            default_sla_budget_us: default_sla_budget_us.max(500),
        }
    }

    /// 注册或更新带自定义 SLA 预算（微秒）的策略沙箱条目，供冷平面批量任务与热路径逐笔任务隔离计时。
    pub fn ensure_registered_with_budget(
        &self,
        strategy_id: &str,
        label: &str,
        sla_budget_us: u64,
    ) {
        let clamped_budget = sla_budget_us.max(500);
        if let Some(existing) = self.entries.get(strategy_id) {
            existing
                .sla_budget_us
                .store(clamped_budget, Ordering::Relaxed);
            return;
        }
        let ring = std::array::from_fn(|_| CachePadded::new(AtomicU64::new(0)));
        let entry = Arc::new(SandboxEntry {
            strategy_id: strategy_id.to_string(),
            status_code: CachePadded::new(AtomicU8::new(STATUS_HEALTHY)),
            quarantined_sla_until_rel_secs: AtomicU32::new(0),
            sla_budget_us: AtomicU64::new(clamped_budget),
            evaluations_total: CachePadded::new(AtomicU64::new(0)),
            throttle_gate_counter: CachePadded::new(AtomicU64::new(0)),
            panics_caught_total: AtomicU64::new(0),
            sla_breaches_total: CachePadded::new(AtomicU64::new(0)),
            consecutive_sla_breaches: CachePadded::new(AtomicU32::new(0)),
            last_eval_us: CachePadded::new(AtomicU64::new(0)),
            max_eval_us: CachePadded::new(AtomicU64::new(0)),
            ring_cursor: CachePadded::new(AtomicU64::new(0)),
            latencies_ring: ring,
            arm_panic_drill: AtomicBool::new(false),
            meta: RwLock::new(SandboxMeta {
                label: label.to_string(),
                last_error: None,
            }),
        });
        self.entries.entry(strategy_id.to_string()).or_insert(entry);
    }

    pub fn ensure_registered(&self, strategy_id: &str, label: &str) {
        self.ensure_registered_with_budget(strategy_id, label, self.default_sla_budget_us);
    }

    fn effective_status_code(entry: &SandboxEntry, now_secs: u32) -> u8 {
        let code = entry.status_code.load(Ordering::Relaxed);
        if code == STATUS_QUARANTINED_SLA {
            let until = entry.quarantined_sla_until_rel_secs.load(Ordering::Relaxed);
            if until > 0 && now_secs >= until {
                if entry
                    .status_code
                    .compare_exchange(
                        STATUS_QUARANTINED_SLA,
                        STATUS_THROTTLED_SLA,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    entry.quarantined_sla_until_rel_secs.store(0, Ordering::Relaxed);
                    entry.consecutive_sla_breaches.store(3, Ordering::Relaxed);
                    entry.meta.write().last_error = None;
                }
                return entry.status_code.load(Ordering::Relaxed);
            }
        }
        code
    }

    pub fn is_runnable(&self, strategy_id: &str) -> bool {
        let Some(entry) = self.entries.get(strategy_id) else {
            return true;
        };
        let code = Self::effective_status_code(&entry, monotonic_rel_secs());
        code != STATUS_QUARANTINED_PANIC && code != STATUS_QUARANTINED_SLA
    }

    /// 注入单次故障演练崩溃标记，用于在线验证 `catch_unwind` 沙箱隔离能力。
    pub fn arm_fault_drill(&self, strategy_id: &str, label: &str) {
        self.ensure_registered(strategy_id, label);
        if let Some(entry) = self.entries.get(strategy_id) {
            entry.arm_panic_drill.store(true, Ordering::SeqCst);
        }
    }

    pub fn reset_sandbox(&self, strategy_id: &str) -> bool {
        let Some(entry) = self.entries.get(strategy_id) else {
            return false;
        };
        entry.arm_panic_drill.store(false, Ordering::SeqCst);
        entry.status_code.store(STATUS_HEALTHY, Ordering::Relaxed);
        entry.quarantined_sla_until_rel_secs.store(0, Ordering::Relaxed);
        entry.consecutive_sla_breaches.store(0, Ordering::Relaxed);
        entry.ring_cursor.store(0, Ordering::Relaxed);
        for slot in &entry.latencies_ring {
            slot.store(0, Ordering::Relaxed);
        }
        entry.meta.write().last_error = None;
        true
    }

    /// 在零互斥锁争用的崩溃隔离与微秒级 SLA 计时沙箱内执行策略闭包（使用默认热路径预算）。
    pub fn execute_isolated<F, R>(
        &self,
        strategy_id: &str,
        label: &str,
        f: F,
    ) -> Result<Option<R>, String>
    where
        F: FnOnce() -> R,
    {
        self.execute_isolated_with_budget(strategy_id, label, self.default_sla_budget_us, f)
    }

    /// 在指定 `sla_budget_us` 预算的崩溃隔离沙箱内执行策略闭包，避免冷平面批量推理误触发热路径 8ms 自熔断。
    pub fn execute_isolated_with_budget<F, R>(
        &self,
        strategy_id: &str,
        label: &str,
        sla_budget_us: u64,
        f: F,
    ) -> Result<Option<R>, String>
    where
        F: FnOnce() -> R,
    {
        let clamped_budget = sla_budget_us.max(500);
        let entry = match self.entries.get(strategy_id) {
            Some(existing) => {
                existing
                    .sla_budget_us
                    .store(clamped_budget, Ordering::Relaxed);
                Arc::clone(existing.value())
            }
            None => {
                self.ensure_registered_with_budget(strategy_id, label, clamped_budget);
                Arc::clone(self.entries.get(strategy_id).expect("registered").value())
            }
        };

        let cur_status = Self::effective_status_code(&entry, monotonic_rel_secs());
        if cur_status == STATUS_QUARANTINED_PANIC || cur_status == STATUS_QUARANTINED_SLA {
            return Ok(None);
        }
        // SLA 限流态（连续 3~7 次超预算）：强制执行 50% 采样削峰降频，避免慢策略拖垮同分片热循环
        if cur_status == STATUS_THROTTLED_SLA
            && !entry.arm_panic_drill.load(Ordering::Relaxed)
            && (entry.throttle_gate_counter.fetch_add(1, Ordering::Relaxed) & 1) == 1
        {
            return Ok(None);
        }

        let started = Instant::now();
        let drill_triggered = entry.arm_panic_drill.swap(false, Ordering::SeqCst);

        let outcome = catch_unwind(AssertUnwindSafe(|| {
            if drill_triggered {
                panic!(
                    "Fault-Drill Injected Panic in strategy '{}' (isolated via catch_unwind)",
                    entry.strategy_id
                );
            }
            f()
        }));

        let elapsed_us = started.elapsed().as_micros() as u64;
        entry.evaluations_total.fetch_add(1, Ordering::Relaxed);
        entry.last_eval_us.store(elapsed_us, Ordering::Relaxed);

        match outcome {
            Ok(val) => {
                Self::record_normal_completion(&entry, elapsed_us);
                Ok(Some(val))
            }
            Err(payload) => Err(Self::record_panic_quarantine(&entry, payload)),
        }
    }

    #[inline]
    fn record_normal_completion(entry: &SandboxEntry, elapsed_us: u64) {
        let slot = (entry.ring_cursor.fetch_add(1, Ordering::Relaxed) as usize) % LATENCY_RING_SIZE;
        let packed = pack_latency_sample(monotonic_rel_secs(), elapsed_us);
        entry.latencies_ring[slot].store(packed, Ordering::Relaxed);
        entry.max_eval_us.fetch_max(elapsed_us, Ordering::Relaxed);

        let budget = entry.sla_budget_us.load(Ordering::Relaxed);
        if elapsed_us > budget {
            entry.sla_breaches_total.fetch_add(1, Ordering::Relaxed);
            let consec = entry
                .consecutive_sla_breaches
                .fetch_add(1, Ordering::Relaxed)
                + 1;
            if consec >= 8 {
                entry.quarantined_sla_until_rel_secs.store(
                    monotonic_rel_secs().saturating_add(SLA_QUARANTINE_COOLDOWN_SECS),
                    Ordering::Relaxed,
                );
                entry.status_code.store(
                    encode_status(SandboxStatus::QuarantinedLatencySla),
                    Ordering::Relaxed,
                );
                entry.meta.write().last_error = Some(format!(
                    "Auto-quarantined: 8 consecutive evals exceeded {} µs SLA budget (last={} µs)",
                    budget, elapsed_us
                ));
            } else if consec >= 3 {
                let _ = entry.status_code.compare_exchange(
                    STATUS_HEALTHY,
                    STATUS_THROTTLED_SLA,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
            }
        } else {
            entry.consecutive_sla_breaches.store(0, Ordering::Relaxed);
            let _ = entry.status_code.compare_exchange(
                STATUS_THROTTLED_SLA,
                STATUS_HEALTHY,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
    }

    fn record_panic_quarantine(
        entry: &SandboxEntry,
        payload: Box<dyn std::any::Any + Send>,
    ) -> String {
        entry.panics_caught_total.fetch_add(1, Ordering::Relaxed);
        let msg = if let Some(s) = payload.downcast_ref::<&str>() {
            (*s).to_string()
        } else if let Some(s) = payload.downcast_ref::<String>() {
            s.clone()
        } else {
            "Unknown strategy thread panic".to_string()
        };
        entry
            .status_code
            .store(STATUS_QUARANTINED_PANIC, Ordering::Relaxed);
        entry.meta.write().last_error = Some(msg.clone());
        msg
    }

    pub fn snapshots(&self) -> Vec<StrategySandboxSnapshot> {
        let now_secs = monotonic_rel_secs();
        // 先克隆 Arc<SandboxEntry> 释放 DashMap 分片锁，避免与条目内部 meta RwLock 嵌套加锁
        let entries: Vec<Arc<SandboxEntry>> = self
            .entries
            .iter()
            .map(|item| Arc::clone(item.value()))
            .collect();
        let mut out: Vec<StrategySandboxSnapshot> = entries
            .into_iter()
            .map(|e| {
                let filled =
                    (e.ring_cursor.load(Ordering::Relaxed) as usize).min(LATENCY_RING_SIZE);
                let p99 = if filled == 0 {
                    0
                } else {
                    let mut samples: Vec<u64> = e.latencies_ring[..filled]
                        .iter()
                        .filter_map(|a| {
                            let packed = a.load(Ordering::Relaxed);
                            if packed == 0 {
                                return None;
                            }
                            let (ts_secs, us) = unpack_latency_sample(packed);
                            if now_secs.saturating_sub(ts_secs) <= RECENT_SLA_WINDOW_SECS {
                                Some(us)
                            } else {
                                None
                            }
                        })
                        .collect();
                    if samples.is_empty() {
                        0
                    } else if samples.len() < 16 {
                        // 样本稀疏（< 16）时取次高值过滤单次偶发抖动；仅 1 条样本时返回 0 避免孤点误报
                        samples.sort_unstable();
                        if samples.len() >= 2 {
                            samples[samples.len() - 2]
                        } else {
                            0
                        }
                    } else {
                        samples.sort_unstable();
                        let idx = ((samples.len() * 99) / 100).min(samples.len() - 1);
                        samples[idx]
                    }
                };
                // 必须在获取 meta 读锁之前先推进 SLA 冷却状态机（内部会获取 meta 写锁清空 last_error），杜绝同线程读转写自死锁
                let status = decode_status(Self::effective_status_code(&e, now_secs));
                let (label, last_error) = {
                    let meta = e.meta.read();
                    (meta.label.clone(), meta.last_error.clone())
                };
                StrategySandboxSnapshot {
                    strategy_id: e.strategy_id.clone(),
                    label,
                    status,
                    evaluations_total: e.evaluations_total.load(Ordering::Relaxed),
                    panics_caught_total: e.panics_caught_total.load(Ordering::Relaxed),
                    sla_breaches_total: e.sla_breaches_total.load(Ordering::Relaxed),
                    sla_budget_us: e.sla_budget_us.load(Ordering::Relaxed),
                    last_eval_us: e.last_eval_us.load(Ordering::Relaxed),
                    p99_eval_us: p99,
                    max_eval_us: e.max_eval_us.load(Ordering::Relaxed),
                    last_error,
                }
            })
            .collect();
        out.sort_by(|a, b| a.strategy_id.cmp(&b.strategy_id));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sandbox_p99_suppresses_single_outlier_and_clears_ring_on_reset() {
        let sup = StrategySandboxSupervisor::new(8_000);
        sup.ensure_registered("s1", "Strategy 1");
        let _ = sup.execute_isolated("s1", "Strategy 1", || 1u32);
        let snap_one = sup.snapshots().into_iter().find(|s| s.strategy_id == "s1").unwrap();
        assert_eq!(snap_one.p99_eval_us, 0);

        assert!(sup.reset_sandbox("s1"));
        let entry = sup.entries.get("s1").unwrap();
        assert_eq!(entry.ring_cursor.load(Ordering::Relaxed), 0);
        assert_eq!(entry.latencies_ring[0].load(Ordering::Relaxed), 0);
    }

    #[test]
    fn sandbox_sla_cooldown_expiry_inside_snapshots_never_deadlocks_and_clears_error() {
        let sup = StrategySandboxSupervisor::new(8_000);
        sup.ensure_registered("core-quant-alpha", "Quant Alpha");
        // 确保 monotonic_rel_secs() >= 1，使 until=1 必然命中冷却到期写锁分支
        let start = monotonic_rel_secs();
        if start == 0 {
            std::thread::sleep(std::time::Duration::from_millis(1050));
        }
        {
            let entry = sup.entries.get("core-quant-alpha").unwrap();
            entry
                .status_code
                .store(STATUS_QUARANTINED_SLA, Ordering::Relaxed);
            entry
                .quarantined_sla_until_rel_secs
                .store(1, Ordering::Relaxed);
            entry.meta.write().last_error =
                Some("Auto-quarantined: simulated SLA breach".to_string());
        }
        let snap = sup
            .snapshots()
            .into_iter()
            .find(|s| s.strategy_id == "core-quant-alpha")
            .expect("sandbox snapshot present");
        assert_eq!(snap.status, SandboxStatus::ThrottledSla);
        assert!(snap.last_error.is_none());
    }

    #[test]
    fn execute_isolated_with_budget_isolates_cold_batch_sla_from_hot_default() {
        let sup = StrategySandboxSupervisor::new(8_000);
        let res = sup
            .execute_isolated_with_budget("core-quant-alpha", "Quant Alpha", 250_000, || {
                std::thread::sleep(std::time::Duration::from_millis(15));
                7u32
            })
            .unwrap();
        assert_eq!(res, Some(7));
        let snaps = sup.snapshots();
        let cold = snaps
            .iter()
            .find(|s| s.strategy_id == "core-quant-alpha")
            .expect("cold sandbox present");
        assert_eq!(cold.sla_budget_us, 250_000);
        assert_eq!(cold.sla_breaches_total, 0);
        assert_eq!(cold.status, SandboxStatus::Healthy);

        let _ = sup.execute_isolated("hot-spatial", "Hot Spatial", || 1u32);
        let hot = sup
            .snapshots()
            .into_iter()
            .find(|s| s.strategy_id == "hot-spatial")
            .expect("hot sandbox present");
        assert_eq!(hot.sla_budget_us, 8_000);
    }
}
