//! 基于 `hdrhistogram` 的端到端微秒级热路径分段尾延迟直方图（`P50 / P95 / P99 / P99.9 / Max`）。
//! 覆盖行情摄入、分片排队、策略评估、风控门禁、交易所订单确认与 `Tick-to-Trade` 全链路六个核心阶段。

use std::fmt::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crossbeam_utils::CachePadded;
use hdrhistogram::Histogram;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

const HISTOGRAM_LOW_US: u64 = 1;
const HISTOGRAM_HIGH_US: u64 = 60_000_000;
const HISTOGRAM_SIGFIG: u8 = 3;
const NUM_HISTOGRAM_STRIPES: usize = 8;

/// 热路径延迟观测的六个标准阶段枚举。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LatencyStage {
    FeedIngest,
    ShardQueue,
    StrategyEval,
    RiskGate,
    VenueOrderAck,
    TickToTradeTotal,
}

impl LatencyStage {
    /// 全量六个标准延迟阶段常量表。
    pub const ALL: [LatencyStage; 6] = [
        LatencyStage::FeedIngest,
        LatencyStage::ShardQueue,
        LatencyStage::StrategyEval,
        LatencyStage::RiskGate,
        LatencyStage::VenueOrderAck,
        LatencyStage::TickToTradeTotal,
    ];

    /// 返回对应的阶段序号（`0..6`），用于定长数组 `O(1)` 直接寻址。
    #[inline]
    pub const fn index(self) -> usize {
        match self {
            LatencyStage::FeedIngest => 0,
            LatencyStage::ShardQueue => 1,
            LatencyStage::StrategyEval => 2,
            LatencyStage::RiskGate => 3,
            LatencyStage::VenueOrderAck => 4,
            LatencyStage::TickToTradeTotal => 5,
        }
    }

    /// 返回 Prometheus OpenMetrics 标签与 JSON 诊断快照的标准蛇形键名。
    pub const fn as_str(self) -> &'static str {
        match self {
            LatencyStage::FeedIngest => "feed_ingest",
            LatencyStage::ShardQueue => "shard_queue",
            LatencyStage::StrategyEval => "strategy_eval",
            LatencyStage::RiskGate => "risk_gate",
            LatencyStage::VenueOrderAck => "venue_order_ack",
            LatencyStage::TickToTradeTotal => "tick_to_trade_total",
        }
    }
}

/// 单个热路径阶段的微秒级尾延迟分位数快照。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageQuantileSnapshot {
    pub stage: String,
    pub samples: u64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub p999_us: u64,
    pub max_us: u64,
}

type StageHistogramStripes = [CachePadded<Mutex<Histogram<u64>>>; NUM_HISTOGRAM_STRIPES];
type StageHistogramMatrix = [StageHistogramStripes; 6];

/// 六阶段分条带（`CachePadded` 8 条带隔离伪共享）高动态范围微秒级尾延迟直方图收集器。
#[derive(Clone)]
pub struct PipelineLatencyHistograms {
    buckets: Arc<StageHistogramMatrix>,
    stripe_rr: Arc<[CachePadded<AtomicUsize>; 6]>,
}

impl Default for PipelineLatencyHistograms {
    fn default() -> Self {
        Self::new()
    }
}

fn new_bounded_histogram() -> Histogram<u64> {
    Histogram::<u64>::new_with_bounds(HISTOGRAM_LOW_US, HISTOGRAM_HIGH_US, HISTOGRAM_SIGFIG)
        .expect("valid hdrhistogram bounds")
}

impl PipelineLatencyHistograms {
    /// 初始化覆盖 `1 µs ~ 60 s`（3 位有效数字精度）的六阶段 8 条带隔离直方图数组。
    pub fn new() -> Self {
        let make_stage =
            || std::array::from_fn(|_| CachePadded::new(Mutex::new(new_bounded_histogram())));
        Self {
            buckets: Arc::new(std::array::from_fn(|_| make_stage())),
            stripe_rr: Arc::new(std::array::from_fn(|_| CachePadded::new(AtomicUsize::new(0)))),
        }
    }

    /// 记录指定阶段的耗时（微秒）：优先使用 `try_lock` 非阻塞写入分片条带，彻底消除热分片跨核互斥等待。
    #[inline]
    pub fn record_us(&self, stage: LatencyStage, micros: u64) {
        let clamped = micros.clamp(HISTOGRAM_LOW_US, HISTOGRAM_HIGH_US);
        let st_idx = stage.index();
        let start_stripe =
            self.stripe_rr[st_idx].fetch_add(1, Ordering::Relaxed) & (NUM_HISTOGRAM_STRIPES - 1);
        let stage_stripes = &self.buckets[st_idx];
        for offset in 0..NUM_HISTOGRAM_STRIPES {
            let stripe = &stage_stripes[(start_stripe + offset) & (NUM_HISTOGRAM_STRIPES - 1)];
            if let Some(mut guard) = stripe.try_lock() {
                let _ = guard.record(clamped);
                return;
            }
        }
        let _ = stage_stripes[start_stripe].lock().record(clamped);
    }

    /// 记录指定阶段的 `Duration` 耗时（自动按微秒取整钳位）。
    #[inline]
    pub fn record_duration(&self, stage: LatencyStage, elapsed: Duration) {
        let us = elapsed.as_micros().min(HISTOGRAM_HIGH_US as u128) as u64;
        self.record_us(stage, us.max(1));
    }

    /// 在冷路径合并该阶段全部 8 个分片条带并计算精确分位数快照。
    pub fn snapshot_stage(&self, stage: LatencyStage) -> StageQuantileSnapshot {
        let mut merged = new_bounded_histogram();
        for stripe in &self.buckets[stage.index()] {
            let guard = stripe.lock();
            let _ = merged.add(&*guard);
        }
        let samples = merged.len();
        if samples == 0 {
            return StageQuantileSnapshot {
                stage: stage.as_str().to_string(),
                samples: 0,
                p50_us: 0,
                p95_us: 0,
                p99_us: 0,
                p999_us: 0,
                max_us: 0,
            };
        }
        StageQuantileSnapshot {
            stage: stage.as_str().to_string(),
            samples,
            p50_us: merged.value_at_quantile(0.50),
            p95_us: merged.value_at_quantile(0.95),
            p99_us: merged.value_at_quantile(0.99),
            p999_us: merged.value_at_quantile(0.999),
            max_us: merged.max(),
        }
    }

    /// 导出全部六个阶段的分位数快照列表。
    pub fn snapshot_all(&self) -> Vec<StageQuantileSnapshot> {
        LatencyStage::ALL
            .into_iter()
            .map(|st| self.snapshot_stage(st))
            .collect()
    }

    /// 渲染符合 Prometheus OpenMetrics 规范的 `arbitrage_stage_latency_us` 分位数与样本数指标文本。
    pub fn format_prometheus_metrics(&self) -> String {
        let mut out = String::with_capacity(1536);
        let _ = writeln!(
            out,
            "# HELP arbitrage_stage_latency_us End-to-end hot-path stage tail latency quantiles in microseconds."
        );
        let _ = writeln!(out, "# TYPE arbitrage_stage_latency_us gauge");
        let _ = writeln!(
            out,
            "# HELP arbitrage_stage_latency_samples_total Total latency observations recorded per stage."
        );
        let _ = writeln!(out, "# TYPE arbitrage_stage_latency_samples_total counter");

        for snap in self.snapshot_all() {
            for (q, val) in [
                ("0.50", snap.p50_us),
                ("0.95", snap.p95_us),
                ("0.99", snap.p99_us),
                ("0.999", snap.p999_us),
                ("max", snap.max_us),
            ] {
                let _ = writeln!(
                    out,
                    "arbitrage_stage_latency_us{{stage=\"{}\",quantile=\"{}\"}} {}",
                    snap.stage, q, val
                );
            }
            let _ = writeln!(
                out,
                "arbitrage_stage_latency_samples_total{{stage=\"{}\"}} {}",
                snap.stage, snap.samples
            );
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hdrhistogram_tracks_p50_p99_p999_and_exports_openmetrics() {
        let hist = PipelineLatencyHistograms::new();
        for i in 1..=1_000u64 {
            hist.record_us(LatencyStage::StrategyEval, i * 10);
        }
        let snap = hist.snapshot_stage(LatencyStage::StrategyEval);
        assert_eq!(snap.samples, 1_000);
        assert!((4_900..=5_100).contains(&snap.p50_us));
        assert!((9_850..=9_950).contains(&snap.p99_us));
        assert!(snap.p999_us >= 9_980);
        assert!(snap.max_us >= 10_000);

        let prom = hist.format_prometheus_metrics();
        assert!(prom.contains("arbitrage_stage_latency_us{stage=\"strategy_eval\",quantile=\"0.999\"}"));
    }
}
