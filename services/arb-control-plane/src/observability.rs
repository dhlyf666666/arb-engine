use std::collections::VecDeque;
use std::fs;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use chrono::Utc;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

const MAX_RECENT_SYSTEM_ERRORS: usize = 50;
pub const HTTP_SLOW_REQUEST_THRESHOLD_MS: u64 = 1_500;
pub const HIGH_CPU_LOAD_PER_CORE_PCT: f64 = 85.0;
pub const HIGH_MEMORY_USED_PCT: f64 = 88.0;
pub const LOW_MEMORY_AVAILABLE_MB: u64 = 110;
pub const HIGH_SWAP_USED_PCT: f64 = 50.0;
pub const HIGH_OPEN_FDS_THRESHOLD: usize = 3_000;
pub const SLOW_DB_PING_THRESHOLD_MS: u64 = 1_200;
pub const HIGH_EXCHANGE_RTT_THRESHOLD_MS: u64 = 600;
/// 跨太平洋链上 L1（Hyperliquid）RPC 延迟告警阈值（毫秒）。
pub const HIGH_L1_EXCHANGE_RTT_THRESHOLD_MS: u64 = 1_000;
pub const WAL_QUEUE_PRESSURE_PCT: f64 = 70.0;
/// 数据库错误告警滑动窗口长度（15 分钟），避免历史偶发单次超时永久触发 CRITICAL。
pub const RECENT_DB_ERROR_WINDOW_MS: i64 = 15 * 60 * 1_000;

static GLOBAL_PANIC_SINK: OnceLock<SystemObservability> = OnceLock::new();

/// 操作系统与当前进程级资源性能快照（零外部依赖读取 Linux `/proc` 并在非 Linux 环境安全回退）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HostPerformanceSnapshot {
    pub cpu_cores: usize,
    pub cpu_load_1m: f64,
    pub cpu_load_5m: f64,
    pub cpu_load_15m: f64,
    pub cpu_load_per_core_pct: f64,
    pub host_mem_total_mb: u64,
    pub host_mem_used_mb: u64,
    pub host_mem_available_mb: u64,
    pub host_mem_used_pct: f64,
    pub host_swap_total_mb: u64,
    pub host_swap_used_mb: u64,
    pub host_swap_used_pct: f64,
    pub process_rss_mb: u64,
    pub open_fds_count: usize,
}

/// 交易热路径、异步持久化队列与 HTTP API 网关延迟性能快照。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PipelinePerformanceSnapshot {
    pub strategy_p99_eval_us: u64,
    pub strategy_max_eval_us: u64,
    pub strategy_sla_budget_us: u64,
    pub strategy_sla_breaches_total: u64,
    pub shard_pending_symbols: usize,
    pub shard_conflated_ticks_total: u64,
    pub wal_pending_depth: usize,
    pub wal_queue_capacity: usize,
    pub wal_last_flush_us: u64,
    pub db_ping_ms: u64,
    pub max_exchange_rtt_ms: u64,
    pub http_requests_total: u64,
    pub http_avg_latency_ms: u64,
    pub http_max_latency_ms: u64,
    pub http_slow_requests_total: u64,
}

/// 单条系统级错误事件记录，用于快速回溯最近发生的崩溃、接口 5xx、数据库失败或执行回滚。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemErrorEvent {
    pub timestamp_ms: i64,
    pub category: String,
    pub component: String,
    pub message: String,
}

/// 全类别系统错误计数汇总与最近错误环形缓冲区快照。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SystemErrorSummary {
    pub runtime_panics_total: u64,
    pub sandbox_panics_total: u64,
    pub quarantined_sandboxes_count: usize,
    pub http_5xx_total: u64,
    pub db_errors_total: u64,
    pub recent_db_errors_window: u64,
    pub last_db_error_at_ms: i64,
    pub wal_dropped_overflow_total: u64,
    pub execution_errors_total: u64,
    pub rollbacks_total: u64,
    pub ws_disconnects_total: u64,
    pub recent_errors: Vec<SystemErrorEvent>,
}

/// 负责采集主机与引擎链路性能指标，并统一追踪进程 Panic、接口 5xx、数据库与执行错误的监控中心。
#[derive(Clone, Default)]
pub struct SystemObservability {
    inner: Arc<ObservabilityInner>,
}

#[derive(Default)]
struct ObservabilityInner {
    runtime_panics: AtomicU64,
    http_requests: AtomicU64,
    http_total_latency_ms: AtomicU64,
    http_max_latency_ms: AtomicU64,
    http_slow_requests: AtomicU64,
    http_5xx_errors: AtomicU64,
    db_errors: AtomicU64,
    last_db_error_at_ms: AtomicI64,
    execution_errors: AtomicU64,
    recent_errors: Mutex<VecDeque<SystemErrorEvent>>,
    log_cooldowns: Mutex<std::collections::HashMap<String, i64>>,
}

impl SystemObservability {
    /// 创建监控采集器实例。
    pub fn new() -> Self {
        Self::default()
    }

    /// 注册进程全局 Panic 钩子，确保后台任何线程或异步任务发生未捕获崩溃时立即落盘错误日志并计入系统错误监控。
    pub fn install_global_panic_hook(&self) {
        let _ = GLOBAL_PANIC_SINK.set(self.clone());
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let loc = info
                .location()
                .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
                .unwrap_or_else(|| "unknown_location".to_string());
            let payload = if let Some(s) = info.payload().downcast_ref::<&str>() {
                (*s).to_string()
            } else if let Some(s) = info.payload().downcast_ref::<String>() {
                s.clone()
            } else {
                "non-string panic payload".to_string()
            };
            tracing::error!(
                location = %loc,
                panic = %payload,
                "捕获到运行时线程或异步任务 Panic 崩溃"
            );
            if let Some(sink) = GLOBAL_PANIC_SINK.get() {
                sink.record_runtime_panic(&loc, &payload);
            }
            prev(info);
        }));
    }

    /// 记录一次未在策略沙箱内拦截的全局线程或异步任务 Panic。
    pub fn record_runtime_panic(&self, location: &str, payload: &str) {
        self.inner.runtime_panics.fetch_add(1, Ordering::Relaxed);
        self.push_error_event("panic", location, format!("运行时任务崩溃: {}", payload));
    }

    /// 记录单次 HTTP 请求的处理耗时与状态码，自动统计慢请求与服务端 5xx 错误。
    pub fn record_http_response(&self, method: &str, path: &str, status: u16, elapsed_ms: u64) {
        self.inner.http_requests.fetch_add(1, Ordering::Relaxed);
        self.inner
            .http_total_latency_ms
            .fetch_add(elapsed_ms, Ordering::Relaxed);
        self.inner
            .http_max_latency_ms
            .fetch_max(elapsed_ms, Ordering::Relaxed);

        if elapsed_ms >= HTTP_SLOW_REQUEST_THRESHOLD_MS {
            self.inner
                .http_slow_requests
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                method = method,
                path = path,
                status = status,
                elapsed_ms = elapsed_ms,
                "检测到慢 HTTP 接口请求"
            );
        }

        if status >= 500 {
            self.inner.http_5xx_errors.fetch_add(1, Ordering::Relaxed);
            let msg = format!(
                "{} {} 返回 HTTP {} ({}ms)",
                method, path, status, elapsed_ms
            );
            tracing::error!(
                method = method,
                path = path,
                status = status,
                elapsed_ms = elapsed_ms,
                "HTTP 服务端 5xx 响应错误"
            );
            self.push_error_event("http_5xx", path, msg);
        }
    }

    /// 记录数据库读写或异步 WAL 批量刷盘失败，便于及时发现云数据库连接抖动、超时或约束冲突。
    pub fn record_db_error(&self, operation: &str, err_msg: impl Into<String>) {
        self.inner.db_errors.fetch_add(1, Ordering::Relaxed);
        self.inner
            .last_db_error_at_ms
            .store(Utc::now().timestamp_millis(), Ordering::Relaxed);
        let msg = err_msg.into();
        tracing::error!(
            operation = operation,
            error = %msg,
            "数据库持久化操作异常"
        );
        self.push_error_event("database", operation, msg);
    }

    /// 记录交易执行失败或单腿紧急回滚错误。
    pub fn record_execution_error(&self, route_or_id: &str, err_msg: impl Into<String>) {
        self.inner.execution_errors.fetch_add(1, Ordering::Relaxed);
        self.push_error_event("execution", route_or_id, err_msg.into());
    }

    /// 判断某个诊断问题代码是否到达结构化日志打印窗口，避免已知告警每 30 秒刷屏日志。
    pub fn should_log_issue(&self, code: &str, cooldown_ms: i64) -> bool {
        let now = Utc::now().timestamp_millis();
        let mut guard = self.inner.log_cooldowns.lock();
        if let Some(&last_ts) = guard.get(code) {
            if now.saturating_sub(last_ts) < cooldown_ms {
                return false;
            }
        }
        guard.insert(code.to_string(), now);
        true
    }

    /// 采集当前主机 CPU 负载、物理内存、Swap 交换区、进程常驻内存 RSS 与打开文件句柄数。
    pub fn sample_host_performance(&self) -> HostPerformanceSnapshot {
        let cpu_cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        let (l1, l5, l15) = read_linux_loadavg();
        let cpu_pct = ((l1 / cpu_cores as f64) * 100.0 * 10.0).round() / 10.0;
        let (mem_total, mem_avail, swap_total, swap_free) = read_linux_meminfo();
        let mem_used = mem_total.saturating_sub(mem_avail);
        let mem_pct = if mem_total > 0 {
            ((mem_used as f64 / mem_total as f64) * 1000.0).round() / 10.0
        } else {
            0.0
        };
        let swap_used = swap_total.saturating_sub(swap_free);
        let swap_pct = if swap_total > 0 {
            ((swap_used as f64 / swap_total as f64) * 1000.0).round() / 10.0
        } else {
            0.0
        };

        HostPerformanceSnapshot {
            cpu_cores,
            cpu_load_1m: l1,
            cpu_load_5m: l5,
            cpu_load_15m: l15,
            cpu_load_per_core_pct: cpu_pct,
            host_mem_total_mb: mem_total / 1024,
            host_mem_used_mb: mem_used / 1024,
            host_mem_available_mb: mem_avail / 1024,
            host_mem_used_pct: mem_pct,
            host_swap_total_mb: swap_total / 1024,
            host_swap_used_mb: swap_used / 1024,
            host_swap_used_pct: swap_pct,
            process_rss_mb: read_process_rss_kb() / 1024,
            open_fds_count: read_open_fds_count(),
        }
    }

    /// 导出 HTTP 网关延迟统计（总请求数、平均耗时、峰值耗时、慢请求数）。
    pub fn http_latency_stats(&self) -> (u64, u64, u64, u64) {
        let reqs = self.inner.http_requests.load(Ordering::Relaxed);
        let total_ms = self.inner.http_total_latency_ms.load(Ordering::Relaxed);
        let max_ms = self.inner.http_max_latency_ms.load(Ordering::Relaxed);
        let slow = self.inner.http_slow_requests.load(Ordering::Relaxed);
        let avg_ms = total_ms.checked_div(reqs).unwrap_or(0);
        (reqs, avg_ms, max_ms, slow)
    }

    /// 结合策略沙箱、WAL 队列、行情网关与执行统计，生成完整的系统错误汇总快照。
    pub fn error_summary(
        &self,
        sandbox_panics: u64,
        quarantined_sandboxes: usize,
        wal_dropped: u64,
        rollbacks_total: u64,
        ws_disconnects_total: u64,
    ) -> SystemErrorSummary {
        let now_ms = Utc::now().timestamp_millis();
        let guard = self.inner.recent_errors.lock();
        let recent_db_errors_window = guard
            .iter()
            .filter(|e| {
                e.category == "database"
                    && now_ms.saturating_sub(e.timestamp_ms) <= RECENT_DB_ERROR_WINDOW_MS
            })
            .count() as u64;
        let recent = guard.iter().cloned().collect();
        drop(guard);
        SystemErrorSummary {
            runtime_panics_total: self.inner.runtime_panics.load(Ordering::Relaxed),
            sandbox_panics_total: sandbox_panics,
            quarantined_sandboxes_count: quarantined_sandboxes,
            http_5xx_total: self.inner.http_5xx_errors.load(Ordering::Relaxed),
            db_errors_total: self.inner.db_errors.load(Ordering::Relaxed),
            recent_db_errors_window,
            last_db_error_at_ms: self.inner.last_db_error_at_ms.load(Ordering::Relaxed),
            wal_dropped_overflow_total: wal_dropped,
            execution_errors_total: self.inner.execution_errors.load(Ordering::Relaxed),
            rollbacks_total,
            ws_disconnects_total,
            recent_errors: recent,
        }
    }

    fn push_error_event(&self, category: &str, component: &str, message: String) {
        let evt = SystemErrorEvent {
            timestamp_ms: Utc::now().timestamp_millis(),
            category: category.to_string(),
            component: component.to_string(),
            message,
        };
        let mut guard = self.inner.recent_errors.lock();
        if guard.len() >= MAX_RECENT_SYSTEM_ERRORS {
            guard.pop_back();
        }
        guard.push_front(evt);
    }
}

fn read_linux_loadavg() -> (f64, f64, f64) {
    let Ok(raw) = fs::read_to_string("/proc/loadavg") else {
        return (0.0, 0.0, 0.0);
    };
    let mut parts = raw.split_whitespace();
    let l1 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0.0);
    let l5 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0.0);
    let l15 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0.0);
    (l1, l5, l15)
}

fn read_linux_meminfo() -> (u64, u64, u64, u64) {
    let Ok(raw) = fs::read_to_string("/proc/meminfo") else {
        return (0, 0, 0, 0);
    };
    let mut mem_total = 0u64;
    let mut mem_avail = 0u64;
    let mut mem_free = 0u64;
    let mut swap_total = 0u64;
    let mut swap_free = 0u64;
    for line in raw.lines() {
        let mut it = line.split_whitespace();
        let Some(key) = it.next() else { continue };
        let Some(val) = it.next().and_then(|v| v.parse::<u64>().ok()) else {
            continue;
        };
        match key {
            "MemTotal:" => mem_total = val,
            "MemAvailable:" => mem_avail = val,
            "MemFree:" => mem_free = val,
            "SwapTotal:" => swap_total = val,
            "SwapFree:" => swap_free = val,
            _ => {}
        }
    }
    if mem_avail == 0 {
        mem_avail = mem_free;
    }
    (mem_total, mem_avail, swap_total, swap_free)
}

fn read_process_rss_kb() -> u64 {
    let Ok(raw) = fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            return rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
        }
    }
    0
}

fn read_open_fds_count() -> usize {
    fs::read_dir("/proc/self/fd")
        .or_else(|_| fs::read_dir("/dev/fd"))
        .map(|entries| entries.count())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observability_tracks_recent_db_error_window() {
        let obs = SystemObservability::new();
        assert_eq!(obs.error_summary(0, 0, 0, 0, 0).recent_db_errors_window, 0);
        obs.record_db_error("wal_batch_txn", "simulated timeout");
        let snap = obs.error_summary(0, 0, 0, 0, 0);
        assert_eq!(snap.db_errors_total, 1);
        assert_eq!(snap.recent_db_errors_window, 1);
        assert!(snap.last_db_error_at_ms > 0);
    }
}
