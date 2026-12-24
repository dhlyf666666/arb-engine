//! 异步非阻塞双通道物理隔离订单调度器：
//! 将微秒级分片信号评估与高延迟网络下单 I/O 物理隔离，提供 `ExecutionLane::NormalEntry` 与 `ExecutionLane::EscapeReduceOnly`
//! 独立并发信号量与按腿/路由原子在途互斥锁，确保新开仓流量满载时绝不饥饿阻塞撤单、只减仓平仓与紧急回滚指令。

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use dashmap::DashSet;
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::types::{ArbitrageOpportunity, ExchangeId, InstrumentType, OrderRequest};

/// 节点级常规新开仓最大并发在途执行任务上限。
pub const MAX_CONCURRENT_EXECUTIONS: usize = 16;
/// 节点级独立预留的逃生减仓通道专用并发槽位上限（与常规新开仓物理隔离）。
pub const DEFAULT_RESERVED_ESCAPE_EXECUTIONS: usize = 8;

type LegReservationKey = (ExchangeId, InstrumentType, String);

/// 执行意图通道优先级契约（供执行调度器、事前风控门禁与 `arb-worker` 常驻逃生 Actor 池共享）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionLane {
    /// 常规新开仓执行通道（受事前硬风控、熔断器与常规新单限频约束，满载时执行非阻塞背压丢弃）。
    NormalEntry,
    /// 最高优先级逃生通道（专供撤单、`Reduce-Only` 平仓、强平与紧急残腿回滚；独享预留并发槽位与逃生限频预算）。
    EscapeReduceOnly,
}

impl ExecutionLane {
    /// 根据套利/退场机会意图自动判定所属执行通道。
    #[inline]
    pub fn classify_opportunity(opp: &ArbitrageOpportunity) -> Self {
        if opp.is_reduce_only_exit() {
            Self::EscapeReduceOnly
        } else {
            Self::NormalEntry
        }
    }

    /// 根据底层单腿委托属性判定所属执行通道。
    #[inline]
    pub fn classify_order(req: &OrderRequest) -> Self {
        if req.is_rollback || req.reduce_only {
            Self::EscapeReduceOnly
        } else {
            Self::NormalEntry
        }
    }

    /// 判断当前通道是否享有绕过新开仓熔断与新单限频的逃生特权。
    #[inline]
    pub const fn is_escape(self) -> bool {
        matches!(self, Self::EscapeReduceOnly)
    }
}

/// 单次异步执行任务的在途腿与路由原子占用守卫（析构时自动按所属通道对称释放占用并扣减计数，异常/取消安全）。
pub struct ExecutionReservationGuard {
    _permit: OwnedSemaphorePermit,
    lane: ExecutionLane,
    route_key: String,
    leg_keys: Vec<LegReservationKey>,
    active_routes: Arc<DashSet<String>>,
    active_legs: Arc<DashSet<LegReservationKey>>,
    in_flight_total_legs: Arc<AtomicUsize>,
    in_flight_lane_legs: Arc<AtomicUsize>,
}

impl ExecutionReservationGuard {
    /// 返回当前在途占用守卫绑定的物理执行通道类别。
    #[inline]
    pub const fn lane(&self) -> ExecutionLane {
        self.lane
    }
}

impl Drop for ExecutionReservationGuard {
    fn drop(&mut self) {
        self.active_routes.remove(&self.route_key);
        for key in &self.leg_keys {
            self.active_legs.remove(key);
        }
        let released = self.leg_keys.len();
        self.in_flight_total_legs
            .fetch_sub(released, Ordering::Relaxed);
        self.in_flight_lane_legs
            .fetch_sub(released, Ordering::Relaxed);
    }
}

/// 分片与网络执行解耦双通道调度器：提供 `O(1)` 非阻塞路由/交易腿冲突预占以及常规开仓与逃生减仓物理隔离背压控制。
#[derive(Clone)]
pub struct AsyncExecutionDispatcher {
    normal_semaphore: Arc<Semaphore>,
    escape_semaphore: Arc<Semaphore>,
    active_normal_routes: Arc<DashSet<String>>,
    active_normal_legs: Arc<DashSet<LegReservationKey>>,
    active_escape_routes: Arc<DashSet<String>>,
    active_escape_legs: Arc<DashSet<LegReservationKey>>,
    in_flight_legs: Arc<AtomicUsize>,
    in_flight_normal_legs: Arc<AtomicUsize>,
    in_flight_escape_legs: Arc<AtomicUsize>,
}

impl Default for AsyncExecutionDispatcher {
    fn default() -> Self {
        Self::new(MAX_CONCURRENT_EXECUTIONS)
    }
}

impl AsyncExecutionDispatcher {
    /// 创建具备指定常规开仓并发槽位数（并默认额外配齐独立预留逃生槽位）的非阻塞执行调度器。
    pub fn new(max_concurrent: usize) -> Self {
        Self::new_with_escape_lanes(max_concurrent, DEFAULT_RESERVED_ESCAPE_EXECUTIONS)
    }

    /// 显式指定常规开仓并发槽位数与独立逃生减仓并发槽位数构造双通道调度器。
    pub fn new_with_escape_lanes(max_normal_concurrent: usize, max_escape_concurrent: usize) -> Self {
        Self {
            normal_semaphore: Arc::new(Semaphore::new(max_normal_concurrent.max(1))),
            escape_semaphore: Arc::new(Semaphore::new(max_escape_concurrent.max(1))),
            active_normal_routes: Arc::new(DashSet::new()),
            active_normal_legs: Arc::new(DashSet::new()),
            active_escape_routes: Arc::new(DashSet::new()),
            active_escape_legs: Arc::new(DashSet::new()),
            in_flight_legs: Arc::new(AtomicUsize::new(0)),
            in_flight_normal_legs: Arc::new(AtomicUsize::new(0)),
            in_flight_escape_legs: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// 自动按机会意图识别通道（`NormalEntry` 或 `EscapeReduceOnly`）并零等待尝试预占并发槽位与腿锁。
    pub fn try_reserve(&self, opp: &ArbitrageOpportunity) -> Option<ExecutionReservationGuard> {
        let lane = ExecutionLane::classify_opportunity(opp);
        self.try_reserve_for_lane(opp, lane)
    }

    /// 按显式指定的执行通道零等待预占槽位与互斥锁：
    /// 即使 `NormalEntry` 槽位与腿锁 100% 满载，`EscapeReduceOnly` 仍可通过独立逃生信号量与逃生腿表立即放行！
    pub fn try_reserve_for_lane(
        &self,
        opp: &ArbitrageOpportunity,
        lane: ExecutionLane,
    ) -> Option<ExecutionReservationGuard> {
        let (sem, routes, legs_set, lane_counter) = match lane {
            ExecutionLane::NormalEntry => (
                &self.normal_semaphore,
                &self.active_normal_routes,
                &self.active_normal_legs,
                &self.in_flight_normal_legs,
            ),
            ExecutionLane::EscapeReduceOnly => (
                &self.escape_semaphore,
                &self.active_escape_routes,
                &self.active_escape_legs,
                &self.in_flight_escape_legs,
            ),
        };

        let Ok(permit) = Arc::clone(sem).try_acquire_owned() else {
            return None;
        };
        if !routes.insert(opp.route_key.clone()) {
            return None;
        }
        let mut acquired_legs = Vec::with_capacity(opp.legs.len());
        for leg in &opp.legs {
            let key = (leg.exchange, leg.instrument, leg.symbol.clone());
            if acquired_legs.contains(&key) {
                continue;
            }
            if !legs_set.insert(key.clone()) {
                for prev in &acquired_legs {
                    legs_set.remove(prev);
                }
                routes.remove(&opp.route_key);
                return None;
            }
            acquired_legs.push(key);
        }
        let added = acquired_legs.len();
        self.in_flight_legs.fetch_add(added, Ordering::Relaxed);
        lane_counter.fetch_add(added, Ordering::Relaxed);
        Some(ExecutionReservationGuard {
            _permit: permit,
            lane,
            route_key: opp.route_key.clone(),
            leg_keys: acquired_legs,
            active_routes: Arc::clone(routes),
            active_legs: Arc::clone(legs_set),
            in_flight_total_legs: Arc::clone(&self.in_flight_legs),
            in_flight_lane_legs: Arc::clone(lane_counter),
        })
    }

    /// 返回当前节点正在网络飞行或驻留挂单中的真实交易腿总数（常规 + 逃生）。
    #[inline]
    pub fn in_flight_legs_count(&self) -> usize {
        self.in_flight_legs.load(Ordering::Relaxed)
    }

    /// 返回当前逃生减仓通道正在执行中的交易腿数量。
    #[inline]
    pub fn in_flight_escape_legs_count(&self) -> usize {
        self.in_flight_escape_legs.load(Ordering::Relaxed)
    }

    /// 返回当前逃生减仓通道剩余可用并发槽位数。
    #[inline]
    pub fn available_escape_permits(&self) -> usize {
        self.escape_semaphore.available_permits()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{AlgorithmId, OpportunityIntentKind, PlannedLeg, Side, StrategyKind};
    use rust_decimal_macros::dec;
    use uuid::Uuid;

    fn make_opp(route_key: &str, symbol: &str, is_exit: bool) -> ArbitrageOpportunity {
        ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::PerpSpatialTaker,
            route_key: route_key.to_string(),
            summary: route_key.to_string(),
            raw_spread_bps: dec!(20),
            estimated_cost_bps: dec!(8),
            factor_score_bps: dec!(12),
            edge_estimate: None,
            notional_usd: dec!(1000),
            annualized_yield_pct: None,
            legs: vec![PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: symbol.to_string(),
                instrument: InstrumentType::Perp,
                side: if is_exit { Side::Sell } else { Side::Buy },
                quantity: dec!(0.5),
                expected_price: dec!(2000),
                client_order_id: None,
                reduce_only: is_exit,
            }],
            detected_at_ms: 1_000,
            intent_kind: if is_exit {
                OpportunityIntentKind::ReduceOnlyExit
            } else {
                OpportunityIntentKind::Entry
            },
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        }
    }

    #[test]
    fn escape_lane_never_starves_when_normal_entry_slots_and_legs_are_saturated() {
        let disp = AsyncExecutionDispatcher::new_with_escape_lanes(1, 2);
        let entry1 = make_opp("entry:ETH/USDT", "ETH/USDT", false);
        let entry2 = make_opp("entry:BTC/USDT", "BTC/USDT", false);
        let g1 = disp.try_reserve(&entry1).expect("first normal entry reserves slot");
        assert_eq!(g1.lane(), ExecutionLane::NormalEntry);
        assert!(
            disp.try_reserve(&entry2).is_none(),
            "second normal entry must be backpressured when normal lane (cap=1) is full"
        );

        // 即使同币对 ETH/USDT 已被 NormalEntry 锁住且常规槽位耗尽，EscapeReduceOnly 仍必须立即通过独立逃生槽位放行！
        let escape_exit = make_opp("exit:ETH/USDT", "ETH/USDT", true);
        let esc_guard = disp
            .try_reserve(&escape_exit)
            .expect("EscapeReduceOnly must never be blocked by NormalEntry saturation");
        assert_eq!(esc_guard.lane(), ExecutionLane::EscapeReduceOnly);
        assert_eq!(disp.in_flight_escape_legs_count(), 1);
        drop(esc_guard);
        drop(g1);
        assert_eq!(disp.in_flight_legs_count(), 0);
    }
}
