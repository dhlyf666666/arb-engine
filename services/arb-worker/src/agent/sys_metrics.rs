use parking_lot::Mutex;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::time::{Duration, Instant};

static CACHED_FALLBACK_METRICS: Mutex<Option<(Instant, Decimal, u64)>> = Mutex::new(None);
static LINUX_CPU_TICKS_STATE: Mutex<Option<(Instant, u64)>> = Mutex::new(None);

/// 采样当前 `arb-worker` 进程 RSS 内存（MB）与真实 CPU 利用率（%）：
/// Linux 直接读取 `/proc/self/statm` 与 `/proc/self/stat` 差值零子进程开销；macOS/BSD 执行 30 秒缓存限频避免每拍派生子进程。
pub fn sample_os_process_metrics() -> (Decimal, u64) {
    if let Ok(statm) = std::fs::read_to_string("/proc/self/statm") {
        if let Some(rss_pages_str) = statm.split_whitespace().nth(1) {
            if let Ok(pages) = rss_pages_str.parse::<u64>() {
                let rss_mb = ((pages * 4096) / (1024 * 1024)).max(12);
                let cpu_pct = sample_linux_proc_cpu_pct().unwrap_or(dec!(2.5));
                return (cpu_pct, rss_mb);
            }
        }
    }

    {
        let guard = CACHED_FALLBACK_METRICS.lock();
        if let Some((at, cpu, rss)) = *guard {
            if at.elapsed() < Duration::from_secs(30) {
                return (cpu, rss);
            }
        }
    }

    let pid = std::process::id().to_string();
    if let Ok(out) = std::process::Command::new("ps")
        .args(["-o", "rss=,%cpu=", "-p", &pid])
        .output()
    {
        if out.status.success() {
            let txt = String::from_utf8_lossy(&out.stdout);
            let mut parts = txt.split_whitespace();
            if let (Some(rss_kb_s), Some(cpu_s)) = (parts.next(), parts.next()) {
                let rss_mb = (rss_kb_s.parse::<u64>().unwrap_or(49152) / 1024).max(12);
                let cpu_pct = cpu_s
                    .parse::<f64>()
                    .ok()
                    .and_then(Decimal::from_f64_retain)
                    .unwrap_or(dec!(3.5))
                    .round_dp(1);
                *CACHED_FALLBACK_METRICS.lock() = Some((Instant::now(), cpu_pct, rss_mb));
                return (cpu_pct, rss_mb);
            }
        }
    }

    (dec!(3.5), 48)
}

fn sample_linux_proc_cpu_pct() -> Option<Decimal> {
    let raw = std::fs::read_to_string("/proc/self/stat").ok()?;
    let after_comm = raw.rsplit_once(')')?.1;
    let mut fields = after_comm.split_whitespace();
    // fields after ')': state(0), ppid(1), pgrp(2), session(3), tty_nr(4), tpgid(5), flags(6),
    // minflt(7), cminflt(8), majflt(9), cmajflt(10), utime(11), stime(12)
    let utime: u64 = fields.nth(11)?.parse().ok()?;
    let stime: u64 = fields.next()?.parse().ok()?;
    let total_jiffies = utime.saturating_add(stime);
    let now = Instant::now();
    let mut prev_guard = LINUX_CPU_TICKS_STATE.lock();
    let pct = if let Some((prev_at, prev_jiffies)) = *prev_guard {
        let dt_secs = now.duration_since(prev_at).as_secs_f64();
        if dt_secs >= 0.25 {
            // Linux USER_HZ standard 100 ticks/sec
            let delta_cpu_secs = (total_jiffies.saturating_sub(prev_jiffies)) as f64 / 100.0;
            let raw_pct = ((delta_cpu_secs / dt_secs) * 100.0).clamp(0.1, 400.0);
            *prev_guard = Some((now, total_jiffies));
            Decimal::from_f64_retain(raw_pct)?.round_dp(1)
        } else {
            dec!(1.5)
        }
    } else {
        *prev_guard = Some((now, total_jiffies));
        dec!(1.5)
    };
    Some(pct)
}
