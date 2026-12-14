//! 异步非阻塞订单调度器：将微秒级分片信号评估与高延迟网络下单 I/O 物理隔离，并提供按腿/路由原子在途互斥锁。

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use dashmap::DashSet;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::types::{ArbitrageOpportunity, ExchangeId, InstrumentType};

/// 节点级最大并发在途执行任务上限，防止极端行情下网络慢连接耗尽文件描述符或触发交易所并发限频。
pub const MAX_CONCURRENT_EXECUTIONS: usize = 16;

type LegReservationKey = (ExchangeId, InstrumentType, String);

/// 单次异步执行任务的在途腿与路由原子占用守卫（析构时自动释放占用并扣减在途腿计数，异常/取消安全）。
pub struct ExecutionReservationGuard {
    _permit: OwnedSemaphorePermit,
    route_key: String,
    leg_keys: Vec<LegReservationKey>,
    active_routes: Arc<DashSet<String>>,
    active_legs: Arc<DashSet<LegReservationKey>>,
    in_flight_legs: Arc<AtomicUsize>,
}

impl Drop for ExecutionReservationGuard {
    fn drop(&mut self) {
        self.active_routes.remove(&self.route_key);
        for key in &self.leg_keys {
            self.active_legs.remove(key);
        }
        self.in_flight_legs
            .fetch_sub(self.leg_keys.len(), Ordering::Relaxed);
    }
}

/// 分片与网络执行解耦调度器：提供 `O(1)` 非阻塞路由/交易腿冲突预占与并发背压控制。
#[derive(Clone)]
pub struct AsyncExecutionDispatcher {
    semaphore: Arc<Semaphore>,
    active_routes: Arc<DashSet<String>>,
    active_legs: Arc<DashSet<LegReservationKey>>,
    in_flight_legs: Arc<AtomicUsize>,
}

impl Default for AsyncExecutionDispatcher {
    fn default() -> Self {
        Self::new(MAX_CONCURRENT_EXECUTIONS)
    }
}

impl AsyncExecutionDispatcher {
    /// 创建具备指定最大并发执行槽位数的非阻塞执行调度器。
    pub fn new(max_concurrent: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max_concurrent.max(1))),
            active_routes: Arc::new(DashSet::new()),
            active_legs: Arc::new(DashSet::new()),
            in_flight_legs: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// 在分片热路径零等待尝试预占信号所需的并发槽位、路由锁与全部交易腿互斥锁；冲突或满载时立即返回 `None`。
    pub fn try_reserve(&self, opp: &ArbitrageOpportunity) -> Option<ExecutionReservationGuard> {
        let Ok(permit) = Arc::clone(&self.semaphore).try_acquire_owned() else {
            return None;
        };
        if !self.active_routes.insert(opp.route_key.clone()) {
            return None;
        }
        let mut acquired_legs = Vec::with_capacity(opp.legs.len());
        for leg in &opp.legs {
            let key = (leg.exchange, leg.instrument, leg.symbol.clone());
            if acquired_legs.contains(&key) {
                continue;
            }
            if !self.active_legs.insert(key.clone()) {
                for prev in &acquired_legs {
                    self.active_legs.remove(prev);
                }
                self.active_routes.remove(&opp.route_key);
                return None;
            }
            acquired_legs.push(key);
        }
        self.in_flight_legs
            .fetch_add(acquired_legs.len(), Ordering::Relaxed);
        Some(ExecutionReservationGuard {
            _permit: permit,
            route_key: opp.route_key.clone(),
            leg_keys: acquired_legs,
            active_routes: Arc::clone(&self.active_routes),
            active_legs: Arc::clone(&self.active_legs),
            in_flight_legs: Arc::clone(&self.in_flight_legs),
        })
    }

    /// 返回当前节点正在网络飞行或驻留挂单中的真实交易腿总数。
    #[inline]
    pub fn in_flight_legs_count(&self) -> usize {
        self.in_flight_legs.load(Ordering::Relaxed)
    }
}
