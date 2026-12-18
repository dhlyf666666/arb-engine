use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use parking_lot::Mutex;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, Notify};
use tracing::info;
use uuid::Uuid;

use crate::market::store::MarketStore;
use crate::types::{ArbitrageOpportunity, ExecutionReport, Side, StrategyKind};

const DECAY_PROBE_FIRST_MS: u64 = 50;
const DECAY_PROBE_SECOND_DELTA_MS: u64 = 100;
const BPS_SCALE: Decimal = dec!(10000);
const MAKER_ANCHOR_LEAD_FLOOR: Decimal = dec!(0.9992);
const MAX_MAKER_BOOK_SPREAD_BPS: Decimal = dec!(22.0);
const EXPIRED_MAKER_SIGNAL_PENALTY_BPS: Decimal = dec!(-5.0);
/// 热分片机会上报无锁环形缓冲上限：满载时直接丢弃非关键机会遥测，绝不反压量化执行线程。
const HOT_OPP_INGRESS_CAPACITY: usize = 4096;
/// 热分片实盘/模拟成交回报无锁缓冲上限。
const HOT_EXEC_INGRESS_CAPACITY: usize = 512;
/// 单轮批量衰减调度器最大挂起样本上限，消除极端行情下的 `tokio::spawn` 协程风暴。
const MAX_INFLIGHT_DECAY_PROBES: usize = 1024;
/// 单次排空允许打印逐条信号详情的最大条数，超出部分自动聚合为单行摘要防日志 I/O 阻塞。
const MAX_SIGNAL_LOGS_PER_DRAIN: usize = 4;

/// 执行节点在信号诞生时刻原位复测的 `t+50ms / t+150ms` 盘口存活率样本。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlphaDecaySample {
    pub opportunity_id: Uuid,
    pub symbol: String,
    pub route_key: String,
    pub initial_factor_score_bps: Decimal,
    pub edge_after_50ms_bps: Decimal,
    pub edge_after_150ms_bps: Decimal,
    pub survived_50ms: bool,
    pub timestamp_ms: i64,
}

/// 同一次加锁读取的待发送快照，携带精确条目唯一标识以便在流水线乱序/重传确认时按 ID 幂等淘汰，绝不误删未发送实盘成交。
#[derive(Default)]
pub struct PendingBatch {
    pub opportunities: Vec<ArbitrageOpportunity>,
    pub executions: Vec<ExecutionReport>,
    pub execution_owners: std::collections::HashMap<Uuid, String>,
    pub opp_ids: Vec<Uuid>,
    pub exec_ids: Vec<Uuid>,
}

struct OutboxInner {
    opps: VecDeque<ArbitrageOpportunity>,
    execs: VecDeque<(ExecutionReport, Option<String>)>,
    decays: VecDeque<AlphaDecaySample>,
    seen_opps: HashSet<Uuid>,
    seen_opps_fifo: VecDeque<Uuid>,
    seen_execs: HashSet<Uuid>,
    seen_execs_fifo: VecDeque<Uuid>,
    max_capacity: usize,
    seen_capacity: usize,
}

/// 单线程批量两阶段时间轮衰减调度器：以 `O(1)` 有界队列批量完成 `t+50ms` 与 `t+150ms` 原位盘口复测，零异步任务派生。
#[derive(Default)]
struct DecayProbeScheduler {
    stage_50ms: VecDeque<(Instant, ArbitrageOpportunity, MarketStore)>,
    stage_150ms: VecDeque<(Instant, ArbitrageOpportunity, MarketStore, Decimal)>,
}

impl DecayProbeScheduler {
    fn schedule(&mut self, now: Instant, opp: ArbitrageOpportunity, store: MarketStore) {
        if opp.legs.is_empty() || (opp.legs.len() < 2 && !opp.route_key.starts_with("quant_")) {
            return;
        }
        if self.stage_50ms.len() + self.stage_150ms.len() >= MAX_INFLIGHT_DECAY_PROBES {
            return;
        }
        let due_50 = now + Duration::from_millis(DECAY_PROBE_FIRST_MS);
        self.stage_50ms.push_back((due_50, opp, store));
    }

    fn poll_due(&mut self, now: Instant, ready_out: &mut Vec<AlphaDecaySample>) {
        while let Some((due, _, _)) = self.stage_50ms.front() {
            if now < *due {
                break;
            }
            let Some((_, opp, store)) = self.stage_50ms.pop_front() else {
                break;
            };
            if let Some(edge_50) = measure_opportunity_current_net_bps(&store, &opp) {
                let due_150 = now + Duration::from_millis(DECAY_PROBE_SECOND_DELTA_MS);
                self.stage_150ms.push_back((due_150, opp, store, edge_50));
            }
        }
        while let Some((due, _, _, _)) = self.stage_150ms.front() {
            if now < *due {
                break;
            }
            let Some((_, opp, store, edge_50)) = self.stage_150ms.pop_front() else {
                break;
            };
            let edge_150 = measure_opportunity_current_net_bps(&store, &opp).unwrap_or(edge_50);
            let primary_symbol = opp
                .legs
                .first()
                .map(|l| l.symbol.clone())
                .unwrap_or_default();
            let initial_score = opp.effective_ranking_bps();
            ready_out.push(AlphaDecaySample {
                opportunity_id: opp.id,
                symbol: primary_symbol,
                route_key: opp.route_key,
                initial_factor_score_bps: initial_score,
                edge_after_50ms_bps: edge_50.round_dp(2),
                edge_after_150ms_bps: edge_150.round_dp(2),
                survived_50ms: edge_50 > Decimal::ZERO,
                timestamp_ms: Utc::now().timestamp_millis(),
            });
        }
    }

    fn clear(&mut self) {
        self.stage_50ms.clear();
        self.stage_150ms.clear();
    }
}

struct OutboxIngressRx {
    opp_rx: mpsc::Receiver<(ArbitrageOpportunity, Option<MarketStore>)>,
    exec_rx: mpsc::Receiver<(ExecutionReport, Option<String>)>,
}

/// 具备热路径无锁非阻塞入队（满载自动泄压丢弃机会遥测）、有界 FIFO 去重与单轮衰减调度的工作节点遥测发件箱。
#[derive(Clone)]
pub struct ResilientOutbox {
    inner: Arc<Mutex<OutboxInner>>,
    opp_tx: mpsc::Sender<(ArbitrageOpportunity, Option<MarketStore>)>,
    exec_tx: mpsc::Sender<(ExecutionReport, Option<String>)>,
    ingress_rx: Arc<Mutex<OutboxIngressRx>>,
    decay_wheel: Arc<Mutex<DecayProbeScheduler>>,
    urgent_flush_notify: Arc<Notify>,
    dropped_opps_total: Arc<AtomicU64>,
}

impl ResilientOutbox {
    /// 创建指定容量的无锁入口 + 有界 FIFO 去重遥测发送缓冲区。
    pub fn new(max_capacity: usize) -> Self {
        let cap = max_capacity.max(32);
        let seen_cap = cap.saturating_mul(4);
        let (opp_tx, opp_rx) = mpsc::channel(HOT_OPP_INGRESS_CAPACITY);
        let (exec_tx, exec_rx) = mpsc::channel(HOT_EXEC_INGRESS_CAPACITY);
        Self {
            inner: Arc::new(Mutex::new(OutboxInner {
                opps: VecDeque::with_capacity(cap),
                execs: VecDeque::with_capacity(cap),
                decays: VecDeque::with_capacity(cap),
                seen_opps: HashSet::with_capacity(seen_cap),
                seen_opps_fifo: VecDeque::with_capacity(seen_cap),
                seen_execs: HashSet::with_capacity(seen_cap),
                seen_execs_fifo: VecDeque::with_capacity(seen_cap),
                max_capacity: cap,
                seen_capacity: seen_cap,
            })),
            opp_tx,
            exec_tx,
            ingress_rx: Arc::new(Mutex::new(OutboxIngressRx { opp_rx, exec_rx })),
            decay_wheel: Arc::new(Mutex::new(DecayProbeScheduler::default())),
            urgent_flush_notify: Arc::new(Notify::new()),
            dropped_opps_total: Arc::new(AtomicU64::new(0)),
        }
    }

    /// 供量化/套利热分片调用的无锁非阻塞入队接口：零 `Mutex` 争用、零热运行时派生，通道满时立即丢弃遥测保执行。
    pub fn try_enqueue_opportunity_with_probe(
        &self,
        opp: ArbitrageOpportunity,
        store: MarketStore,
    ) -> bool {
        match self.opp_tx.try_send((opp, Some(store))) {
            Ok(()) => true,
            Err(_) => {
                self.dropped_opps_total.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    /// 返回因突发极端行情超出遥测通道上限而被无损泄压丢弃的机会遥测条数。
    pub fn dropped_opportunities_total(&self) -> u64 {
        self.dropped_opps_total.load(Ordering::Relaxed)
    }

    /// 返回实盘/模拟成交事件紧急刷新通知器，供独立遥测线程毫秒级唤醒上报。
    pub fn urgent_flush_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.urgent_flush_notify)
    }

    /// 在独立遥测线程批量抽干无锁入口队列，并将新信号登记至有界两阶段时间轮衰减调度器（零 `tokio::spawn` 协程风暴、聚合限频日志）。
    pub fn drain_ingress_and_spawn_probes(&self, schedule_probes_and_log: bool) {
        let mut drained_opps = Vec::new();
        let mut drained_execs = Vec::new();
        {
            let mut rx_guard = self.ingress_rx.lock();
            while let Ok(item) = rx_guard.opp_rx.try_recv() {
                drained_opps.push(item);
            }
            while let Ok(item) = rx_guard.exec_rx.try_recv() {
                drained_execs.push(item);
            }
        }
        if schedule_probes_and_log {
            self.tick_decay_probes();
        }
        if drained_opps.is_empty() && drained_execs.is_empty() {
            return;
        }

        let mut accepted_for_probe = Vec::new();
        {
            let mut g = self.inner.lock();
            for (opp, store_opt) in drained_opps {
                if Self::insert_opportunity_locked(&mut g, opp.clone()) && schedule_probes_and_log {
                    accepted_for_probe.push((opp, store_opt));
                }
            }
            for (exec, owner) in drained_execs {
                Self::insert_execution_locked(&mut g, exec, owner);
            }
        }

        if !accepted_for_probe.is_empty() {
            self.log_and_schedule_accepted_probes(accepted_for_probe);
        }
    }

    /// 限频输出信号捕获日志并批量压入单线程衰减时间轮，避免高吞吐行情下标准输出 I/O 成为瓶颈。
    fn log_and_schedule_accepted_probes(
        &self,
        accepted: Vec<(ArbitrageOpportunity, Option<MarketStore>)>,
    ) {
        let total = accepted.len();
        for (opp, _) in accepted.iter().take(MAX_SIGNAL_LOGS_PER_DRAIN) {
            info!(
                strategy = ?opp.strategy,
                route = %opp.route_key,
                factor_score_bps = %opp.factor_score_bps,
                calibrated_ev_usd = ?opp.calibrated_ev_usd(),
                "arb-worker 捕获到符合租约条件的实时套利/量化信号"
            );
        }
        if total > MAX_SIGNAL_LOGS_PER_DRAIN {
            info!(
                batch_signals = total,
                suppressed_logs = total - MAX_SIGNAL_LOGS_PER_DRAIN,
                "arb-worker 高频行情突发批次合并入队完成（已自动折叠逐条信号日志防 I/O 阻塞）"
            );
        }
        let now = Instant::now();
        let mut wheel = self.decay_wheel.lock();
        for (opp, store_opt) in accepted {
            if let Some(store) = store_opt {
                wheel.schedule(now, opp, store);
            }
        }
    }

    /// 推进单线程两阶段时间轮衰减采样器，将所有已到期的 `t+50ms / t+150ms` 复测样本批量写入待发队列。
    pub fn tick_decay_probes(&self) {
        let mut ready = Vec::new();
        self.decay_wheel.lock().poll_due(Instant::now(), &mut ready);
        for sample in ready {
            self.enqueue_decay_sample(sample);
        }
    }

    fn insert_bounded_uuid(
        set: &mut HashSet<Uuid>,
        fifo: &mut VecDeque<Uuid>,
        cap: usize,
        id: Uuid,
    ) -> bool {
        if !set.insert(id) {
            return false;
        }
        if fifo.len() >= cap {
            if let Some(evicted) = fifo.pop_front() {
                set.remove(&evicted);
            }
        }
        fifo.push_back(id);
        true
    }

    fn insert_opportunity_locked(g: &mut OutboxInner, opp: ArbitrageOpportunity) -> bool {
        if !Self::insert_bounded_uuid(&mut g.seen_opps, &mut g.seen_opps_fifo, g.seen_capacity, opp.id) {
            return false;
        }
        // 队列超过半满时若已存在相同 route_key 的未发送旧信号，原地刷新为最新盘口机会以提升高吞吐有效信号密度
        if g.opps.len() >= g.max_capacity / 2 {
            if let Some(slot) = g.opps.iter_mut().find(|prev| prev.route_key == opp.route_key) {
                *slot = opp;
                return true;
            }
        }
        if g.opps.len() >= g.max_capacity {
            g.opps.pop_front();
        }
        g.opps.push_back(opp);
        true
    }

    fn insert_execution_locked(
        g: &mut OutboxInner,
        exec: ExecutionReport,
        owner: Option<String>,
    ) {
        if Self::insert_bounded_uuid(
            &mut g.seen_execs,
            &mut g.seen_execs_fifo,
            g.seen_capacity,
            exec.execution_id,
        ) {
            if g.execs.len() >= g.max_capacity {
                // 成交回报缓冲满载时扩容保留（有界上限 8192），严禁静默丢弃真实交易所成交事实
                if g.execs.len() >= 8_192 {
                    g.execs.pop_front();
                }
            }
            g.execs.push_back((exec, owner));
        }
    }

    /// 将新捕获的套利机会去重写入待上报队列；返回是否为首次入队的新机会。
    pub fn enqueue_opportunity(&self, opp: ArbitrageOpportunity) -> bool {
        let mut g = self.inner.lock();
        Self::insert_opportunity_locked(&mut g, opp)
    }

    /// 将回报和实际执行租约一起非阻塞入队并唤醒遥测流立即推送；无锁通道满时降级直写确保成交零丢失。
    pub fn enqueue_execution(&self, exec: ExecutionReport, instance: Option<&str>) {
        let owned_inst = instance.map(str::to_owned);
        if let Err(mpsc::error::TrySendError::Full((exec_back, inst_back)))
        | Err(mpsc::error::TrySendError::Closed((exec_back, inst_back))) =
            self.exec_tx.try_send((exec, owned_inst))
        {
            let mut g = self.inner.lock();
            Self::insert_execution_locked(&mut g, exec_back, inst_back);
        }
        self.urgent_flush_notify.notify_one();
    }

    /// 将原位采样完成的 `50ms / 150ms` 信号衰减样本写入待上报队列。
    pub fn enqueue_decay_sample(&self, sample: AlphaDecaySample) {
        let mut g = self.inner.lock();
        if g.decays.len() >= g.max_capacity {
            g.decays.pop_front();
        }
        g.decays.push_back(sample);
    }

    /// 获取待上报的机会、执行回报及按执行编号关联的策略实例。
    pub fn pending_batch(&self) -> PendingBatch {
        self.pending_batch_capped(usize::MAX, usize::MAX)
    }

    /// 按单帧条数上限平滑切片读取待上报机会与执行回报，避免重连后单次大包阻塞。
    pub fn pending_batch_capped(&self, max_opps: usize, max_execs: usize) -> PendingBatch {
        self.pending_batch_windowed(0, max_opps, 0, max_execs)
    }

    /// 按滑动窗口偏移量（跳过已在网络飞行待确认的前缀条目）切片读取下一帧待发送的机会与成交回报。
    pub fn pending_batch_windowed(
        &self,
        skip_opps: usize,
        max_opps: usize,
        skip_execs: usize,
        max_execs: usize,
    ) -> PendingBatch {
        self.drain_ingress_and_spawn_probes(false);
        let g = self.inner.lock();
        let opps: Vec<ArbitrageOpportunity> =
            g.opps.iter().skip(skip_opps).take(max_opps).cloned().collect();
        let opp_ids: Vec<Uuid> = opps.iter().map(|o| o.id).collect();
        let mut batch = PendingBatch {
            opportunities: opps,
            opp_ids,
            ..Default::default()
        };
        for (report, owner) in g.execs.iter().skip(skip_execs).take(max_execs) {
            batch.exec_ids.push(report.execution_id);
            batch.executions.push(report.clone());
            if let Some(id) = owner {
                batch
                    .execution_owners
                    .insert(report.execution_id, id.clone());
            }
        }
        batch
    }

    /// 获取当前待上报的原位信号衰减样本快照。
    pub fn pending_decay_samples(&self) -> Vec<AlphaDecaySample> {
        self.pending_decay_samples_capped(usize::MAX)
    }

    /// 按单帧上限获取当前待上报的原位信号衰减样本切片。
    pub fn pending_decay_samples_capped(&self, max_decays: usize) -> Vec<AlphaDecaySample> {
        self.pending_decay_samples_windowed(0, max_decays)
    }

    /// 按滑动窗口偏移量读取尚未进入飞行窗口的信号衰减样本切片。
    pub fn pending_decay_samples_windowed(
        &self,
        skip_decays: usize,
        max_decays: usize,
    ) -> Vec<AlphaDecaySample> {
        let g = self.inner.lock();
        g.decays
            .iter()
            .skip(skip_decays)
            .take(max_decays)
            .cloned()
            .collect()
    }

    /// 返回当前待上报的遥测条目总数。
    pub fn len(&self) -> usize {
        self.drain_ingress_and_spawn_probes(false);
        let g = self.inner.lock();
        g.opps.len() + g.execs.len() + g.decays.len()
    }

    /// 返回扣除飞行中待确认条目后，仍需立即打包发送的未发积压总数与未发成交数。
    pub fn unflushed_counts_after_inflight(
        &self,
        inflight_opps: usize,
        inflight_execs: usize,
        inflight_decays: usize,
    ) -> (usize, usize) {
        let g = self.inner.lock();
        let rem_opps = g.opps.len().saturating_sub(inflight_opps);
        let rem_execs = g.execs.len().saturating_sub(inflight_execs);
        let rem_decays = g.decays.len().saturating_sub(inflight_decays);
        (rem_opps + rem_execs + rem_decays, rem_execs)
    }

    /// 返回无需加锁排空的队列近似积压深度，供独立遥测线程快速判断是否达到批量冲刷水位。
    pub fn buffered_count_fast(&self) -> usize {
        let g = self.inner.lock();
        g.opps.len() + g.execs.len() + g.decays.len()
    }

    /// 返回当前已缓存的去重 UUID 集合总大小（供有界内存不变量单测断言使用）。
    pub fn seen_dedup_len(&self) -> usize {
        let g = self.inner.lock();
        g.seen_opps.len() + g.seen_execs.len()
    }

    /// 判断当前是否存在待立即上报的实盘/模拟成交回报。
    pub fn has_pending_executions(&self) -> bool {
        let g = self.inner.lock();
        !g.execs.is_empty()
    }

    /// 判断缓冲区当前是否为空。
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 按管控面确认的精确 `opportunity_id` 与 `execution_id` 集合幂等淘汰已确认条目，彻底消除流水线乱序回执或原地更新导致的误删。
    pub fn acknowledge_flushed_ids(
        &self,
        acked_opp_ids: &[Uuid],
        acked_exec_ids: &[Uuid],
        decays_sent: usize,
    ) {
        let mut g = self.inner.lock();
        if !acked_opp_ids.is_empty() {
            let opp_set: HashSet<Uuid> = acked_opp_ids.iter().copied().collect();
            g.opps.retain(|o| !opp_set.contains(&o.id));
        }
        if !acked_exec_ids.is_empty() {
            let exec_set: HashSet<Uuid> = acked_exec_ids.iter().copied().collect();
            g.execs.retain(|(e, _)| !exec_set.contains(&e.execution_id));
        }
        for _ in 0..decays_sent.min(g.decays.len()) {
            g.decays.pop_front();
        }
    }

    /// 按本次已成功推送并获控制面确认的条数精确弹出队首元素，保留飞行期间新入队的条目。
    pub fn clear_flushed_counts(&self, opps_sent: usize, execs_sent: usize, decays_sent: usize) {
        let mut g = self.inner.lock();
        for _ in 0..opps_sent.min(g.opps.len()) {
            g.opps.pop_front();
        }
        for _ in 0..execs_sent.min(g.execs.len()) {
            g.execs.pop_front();
        }
        for _ in 0..decays_sent.min(g.decays.len()) {
            g.decays.pop_front();
        }
    }

    /// 遭遇租约脑裂围栏（`stale_lease_fenced`）时仅丢弃过期的非关键机会与衰减探针，100% 保留已在交易所真实发生的 `ExecutionReport` 以便重注册后对账落库！
    pub fn clear_non_critical_on_fence(&self) {
        self.drain_ingress_and_spawn_probes(false);
        self.decay_wheel.lock().clear();
        let mut g = self.inner.lock();
        g.opps.clear();
        g.decays.clear();
    }

    /// 清空全部待上报缓冲队列（仅限模拟测试重置）。
    pub fn clear_flushed(&self) {
        self.drain_ingress_and_spawn_probes(false);
        self.decay_wheel.lock().clear();
        let mut g = self.inner.lock();
        g.opps.clear();
        g.execs.clear();
        g.decays.clear();
    }
}

/// 在执行节点信号诞生时刻启动异步 `t+50ms / t+150ms` 零跳盘口复测任务，完成后推入遥测发送队列。
pub fn spawn_worker_decay_probe(
    outbox: ResilientOutbox,
    opp: ArbitrageOpportunity,
    store: MarketStore,
) {
    if opp.legs.is_empty() || (opp.legs.len() < 2 && !opp.route_key.starts_with("quant_")) {
        return;
    }
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(DECAY_PROBE_FIRST_MS)).await;
        let Some(edge_50) = measure_opportunity_current_net_bps(&store, &opp) else {
            return;
        };
        tokio::time::sleep(Duration::from_millis(DECAY_PROBE_SECOND_DELTA_MS)).await;
        let edge_150 = measure_opportunity_current_net_bps(&store, &opp).unwrap_or(edge_50);
        let primary_symbol = opp
            .legs
            .first()
            .map(|l| l.symbol.clone())
            .unwrap_or_default();
        outbox.enqueue_decay_sample(AlphaDecaySample {
            opportunity_id: opp.id,
            symbol: primary_symbol,
            route_key: opp.route_key.clone(),
            initial_factor_score_bps: opp.effective_ranking_bps(),
            edge_after_50ms_bps: edge_50.round_dp(2),
            edge_after_150ms_bps: edge_150.round_dp(2),
            survived_50ms: edge_50 > Decimal::ZERO,
            timestamp_ms: Utc::now().timestamp_millis(),
        });
    });
}

/// 按套利机会所属算法及各腿真实市场类型（Spot/Perp），基于执行节点本地实时盘口与费率重算剩余净边际（bps）。
pub fn measure_opportunity_current_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    if opp.route_key.starts_with("quant_") {
        measure_quant_entry_survival_net_bps(store, opp)
    } else if opp.route_key.starts_with("cross_funding:") {
        measure_cross_funding_net_bps(store, opp)
    } else if opp.route_key.starts_with("funding:") || opp.strategy == StrategyKind::FundingRate {
        measure_single_funding_net_bps(store, opp)
    } else if opp.route_key.starts_with("maker_taker:") {
        measure_maker_taker_net_bps(store, opp)
    } else if opp.route_key.starts_with("basis_mr:")
        || opp.route_key.starts_with("lead_basis_mr:")
    {
        measure_basis_mr_net_bps(store, opp)
    } else if opp.legs.len() == 3 {
        measure_three_leg_cycle_net_bps(store, opp)
    } else {
        measure_dual_taker_net_bps(store, opp)
    }
}

fn measure_quant_entry_survival_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    if opp.legs.is_empty() {
        return None;
    }
    let mut sum_drift = Decimal::ZERO;
    for leg in &opp.legs {
        if leg.expected_price <= Decimal::ZERO {
            return None;
        }
        let book = store.get_book(leg.exchange, &leg.symbol, leg.instrument)?;
        let drift_bps = match leg.side {
            Side::Buy => {
                let cur_ask = book.best_ask()?.price;
                ((leg.expected_price - cur_ask) / leg.expected_price) * BPS_SCALE
            }
            Side::Sell => {
                let cur_bid = book.best_bid()?.price;
                ((cur_bid - leg.expected_price) / leg.expected_price) * BPS_SCALE
            }
        };
        sum_drift += drift_bps;
    }
    let avg_drift = sum_drift / Decimal::from(opp.legs.len() as u64);
    Some(opp.effective_ranking_bps() + avg_drift)
}

fn measure_cross_funding_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    let long_leg = opp.legs.iter().find(|l| l.side == Side::Buy)?;
    let short_leg = opp.legs.iter().find(|l| l.side == Side::Sell)?;
    let long_tick = store.get_funding(long_leg.exchange, &long_leg.symbol)?;
    let short_tick = store.get_funding(short_leg.exchange, &short_leg.symbol)?;
    let long_ask = store
        .get_book(long_leg.exchange, &long_leg.symbol, long_leg.instrument)?
        .best_ask()?
        .price;
    let short_bid = store
        .get_book(short_leg.exchange, &short_leg.symbol, short_leg.instrument)?
        .best_bid()?
        .price;
    if long_ask <= Decimal::ZERO {
        return None;
    }
    let long_hrs = store.funding_interval_hours(long_leg.exchange, &long_leg.symbol);
    let short_hrs = store.funding_interval_hours(short_leg.exchange, &short_leg.symbol);
    let short_48h_bps =
        short_tick.funding_rate_bps() * (Decimal::from(48) / Decimal::from(short_hrs));
    let long_48h_bps = long_tick.funding_rate_bps() * (Decimal::from(48) / Decimal::from(long_hrs));
    let entry_spread_bps = ((short_bid - long_ask) / long_ask) * BPS_SCALE;
    Some((short_48h_bps - long_48h_bps) + entry_spread_bps - opp.estimated_cost_bps)
}

fn measure_single_funding_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    let buy_leg = opp.legs.iter().find(|l| l.side == Side::Buy)?;
    let sell_leg = opp.legs.iter().find(|l| l.side == Side::Sell)?;
    let tick = store.get_funding(sell_leg.exchange, &sell_leg.symbol)?;
    let buy_ask = store
        .get_book(buy_leg.exchange, &buy_leg.symbol, buy_leg.instrument)?
        .best_ask()?
        .price;
    let sell_bid = store
        .get_book(sell_leg.exchange, &sell_leg.symbol, sell_leg.instrument)?
        .best_bid()?
        .price;
    if buy_ask <= Decimal::ZERO {
        return None;
    }
    let hours = store.funding_interval_hours(sell_leg.exchange, &sell_leg.symbol);
    let cycles_24h = Decimal::from(24) / Decimal::from(hours);
    let basis_bps = ((sell_bid - buy_ask) / buy_ask) * BPS_SCALE;
    Some(tick.funding_rate_bps() * cycles_24h + basis_bps - opp.estimated_cost_bps)
}

pub fn measure_maker_taker_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    let maker_leg = opp.legs.first()?;
    let anchor_leg = opp.legs.get(1)?;
    let maker_book = store.get_book(maker_leg.exchange, &maker_leg.symbol, maker_leg.instrument)?;
    let maker_bid = maker_book.best_bid()?.price;
    let maker_ask = maker_book.best_ask()?.price;
    let maker_spread = maker_book.spread_bps()?;
    let anchor_book = store.get_book(
        anchor_leg.exchange,
        &anchor_leg.symbol,
        anchor_leg.instrument,
    )?;
    if maker_bid <= Decimal::ZERO || maker_ask <= Decimal::ZERO {
        return None;
    }
    let is_spread_wide = maker_spread < Decimal::ZERO || maker_spread > MAX_MAKER_BOOK_SPREAD_BPS;
    match maker_leg.side {
        Side::Buy => {
            let anchor_bid = anchor_book.best_bid()?.price;
            let is_lead_lost = anchor_bid < maker_ask * MAKER_ANCHOR_LEAD_FLOOR;
            if is_spread_wide || is_lead_lost {
                return Some(EXPIRED_MAKER_SIGNAL_PENALTY_BPS);
            }
            let gross_bps = ((anchor_bid - maker_bid) / maker_bid) * BPS_SCALE;
            Some(gross_bps - opp.estimated_cost_bps)
        }
        Side::Sell => {
            let anchor_ask = anchor_book.best_ask()?.price;
            if anchor_ask <= Decimal::ZERO {
                return None;
            }
            let is_lead_lost = anchor_ask * MAKER_ANCHOR_LEAD_FLOOR > maker_bid;
            if is_spread_wide || is_lead_lost {
                return Some(EXPIRED_MAKER_SIGNAL_PENALTY_BPS);
            }
            let gross_bps = ((maker_ask - anchor_ask) / anchor_ask) * BPS_SCALE;
            Some(gross_bps - opp.estimated_cost_bps)
        }
    }
}

fn measure_basis_mr_net_bps(store: &MarketStore, opp: &ArbitrageOpportunity) -> Option<Decimal> {
    let buy_leg = opp.legs.iter().find(|l| l.side == Side::Buy)?;
    let sell_leg = opp.legs.iter().find(|l| l.side == Side::Sell)?;
    if buy_leg.expected_price <= Decimal::ZERO {
        return None;
    }
    let init_exec_spread_bps =
        ((sell_leg.expected_price - buy_leg.expected_price) / buy_leg.expected_price) * BPS_SCALE;
    let baseline_mean_bps = init_exec_spread_bps - opp.raw_spread_bps;
    let buy_ask = store
        .get_book(buy_leg.exchange, &buy_leg.symbol, buy_leg.instrument)?
        .best_ask()?
        .price;
    let sell_bid = store
        .get_book(sell_leg.exchange, &sell_leg.symbol, sell_leg.instrument)?
        .best_bid()?
        .price;
    if buy_ask <= Decimal::ZERO {
        return None;
    }
    let cur_spread_bps = ((sell_bid - buy_ask) / buy_ask) * BPS_SCALE;
    Some((cur_spread_bps - baseline_mean_bps) - opp.estimated_cost_bps)
}

fn measure_three_leg_cycle_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    let mut gross_mult = Decimal::ONE;
    for leg in &opp.legs {
        let book = store.get_book(leg.exchange, &leg.symbol, leg.instrument)?;
        match leg.side {
            Side::Buy => {
                let ask = book.best_ask()?.price;
                if ask <= Decimal::ZERO {
                    return None;
                }
                gross_mult /= ask;
            }
            Side::Sell => {
                let bid = book.best_bid()?.price;
                if bid <= Decimal::ZERO {
                    return None;
                }
                gross_mult *= bid;
            }
        }
    }
    let gross_bps = (gross_mult - Decimal::ONE) * BPS_SCALE;
    Some(gross_bps - opp.estimated_cost_bps)
}

fn measure_dual_taker_net_bps(store: &MarketStore, opp: &ArbitrageOpportunity) -> Option<Decimal> {
    let buy_leg = opp.legs.iter().find(|l| l.side == Side::Buy)?;
    let sell_leg = opp.legs.iter().find(|l| l.side == Side::Sell)?;
    let b_ask = store
        .get_book(buy_leg.exchange, &buy_leg.symbol, buy_leg.instrument)?
        .best_ask()?
        .price;
    let s_bid = store
        .get_book(sell_leg.exchange, &sell_leg.symbol, sell_leg.instrument)?
        .best_bid()?
        .price;
    if b_ask <= Decimal::ZERO {
        return None;
    }
    let gross_bps = ((s_bid - b_ask) / b_ask) * BPS_SCALE;
    Some(gross_bps - opp.estimated_cost_bps)
}

#[cfg(test)]
mod attribution_tests {
    use super::*;
    use serde_json::json;

    /// 同一成交重试时保留首次入队的实例，确认后一起移除。
    #[test]
    fn retry_retains_original_execution_owner() {
        let id = Uuid::new_v4();
        let report: ExecutionReport = serde_json::from_value(json!({
            "schema_version": arb_types::CURRENT_SCHEMA_VERSION,
            "execution_id": id,
            "opportunity_id": Uuid::new_v4(),
            "round_trip_id": id,
            "execution_role": "entry",
            "strategy": "funding_rate",
            "summary": "",
            "status": "filled",
            "notional_usd": "1",
            "realized_pnl_usd": "0",
            "total_fees_usd": "0",
            "leg_results": [],
            "rollback_results": [],
            "total_latency_us": 1,
            "timestamp_ms": 1,
            "notes": ""
        }))
        .unwrap();
        let outbox = ResilientOutbox::new(32);
        outbox.enqueue_execution(report.clone(), Some("first"));
        outbox.enqueue_execution(report, Some("other"));
        assert_eq!(outbox.pending_batch().executions.len(), 1);
        assert_eq!(outbox.pending_batch().execution_owners[&id], "first");
        outbox.clear_flushed_counts(0, 1, 0);
        assert!(outbox.pending_batch().execution_owners.is_empty());
    }

    /// 验证热分片无锁非阻塞通道满载时自动丢弃溢出机会遥测而不阻塞调用线程，且成交回报零丢失。
    #[test]
    fn nonblocking_hot_ingress_sheds_excess_opportunities_without_losing_executions() {
        let outbox = ResilientOutbox::new(256);
        let store = MarketStore::new();
        for idx in 0..(HOT_OPP_INGRESS_CAPACITY + 40) {
            let opp: ArbitrageOpportunity = serde_json::from_value(json!({
                "schema_version": arb_types::CURRENT_SCHEMA_VERSION,
                "id": Uuid::new_v4(),
                "strategy": "spatial",
                "algorithm": "perp_spatial_taker",
                "route_key": format!("spatial:ETH/USDT:binance:okx:{idx}"),
                "summary": "t",
                "legs": [],
                "notional_usd": "25",
                "raw_spread_bps": "10",
                "estimated_cost_bps": "4",
                "factor_score_bps": "6",
                "edge_estimate": null,
                "annualized_yield_pct": null,
                "detected_at_ms": 1,
                "intent_kind": "entry",
                "exit_plan": null,
                "cost_breakdown": null,
                "cost_estimate": null
            }))
            .unwrap();
            let _ = outbox.try_enqueue_opportunity_with_probe(opp, store.clone());
        }
        assert_eq!(outbox.dropped_opportunities_total(), 40);

        let exec_id = Uuid::new_v4();
        let report: ExecutionReport = serde_json::from_value(json!({
            "schema_version": arb_types::CURRENT_SCHEMA_VERSION,
            "execution_id": exec_id,
            "opportunity_id": Uuid::new_v4(),
            "round_trip_id": exec_id,
            "execution_role": "entry",
            "strategy": "spatial",
            "summary": "",
            "status": "filled",
            "notional_usd": "25",
            "realized_pnl_usd": "0.02",
            "total_fees_usd": "0.005",
            "leg_results": [],
            "rollback_results": [],
            "total_latency_us": 100,
            "timestamp_ms": 2,
            "notes": ""
        }))
        .unwrap();
        outbox.enqueue_execution(report, Some("live-inst"));

        let capped = outbox.pending_batch_capped(64, 32);
        assert_eq!(capped.opportunities.len(), 64);
        assert_eq!(capped.executions.len(), 1);
        assert_eq!(capped.execution_owners[&exec_id], "live-inst");
    }
}
