//! `OrderDeliveryCertainty::Ambiguous` 未决在途敞口与币对互斥锁跨周期托管引擎（`ambiguous_escrow`）：
//! 当委托在首轮探针后仍处于 `Ambiguous` 未知态时：
//! 1. 严禁随执行函数退出提前 `Drop` 释放子账户在途敞口/保证金预扣（`InflightLegsGuard` + `PortfolioInflightReservationGuard`）与币对路由互斥锁（`ExecutionReservationGuard`）；
//! 2. 移交 `RiskEngine::escrow_if_report_ambiguous` 与本地后台持续权威查单托管池，并冻结出事策略实例的新开仓；
//! 3. 严格执行 `AccountPortfolio` 单一写源（SSOT）：`LiveRestExecutor` 实盘路径由其单调账本统一结算（托管层绝不二次双写），纯离线 Mock/Paper 执行器在 `plan_arc.lock()` 同一临界区原子推进 `settled_filled_qty`；
//! 4. 支持三出口完备闭环：① 权威成交/部分成交终态确认；② 连续双次零成交终态确认；③ 超过 `MAX_AMBIGUOUS_ESCROW_WAIT_MS`（`90s`）仍无法确认终态时触发局部 `Reduce-Only` 风控冻结并释放托管槽位与互斥锁，彻底杜绝永久锁死泄漏。

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use parking_lot::Mutex;
use rust_decimal::Decimal;
use tracing::{error, info, warn};

use arb_oms::dispatcher::ExecutionReservationGuard;
use arb_oms::order_fsm::{OrderFsmUpdateInput, OrderLifecycleState};
use arb_oms::risk::InflightLegsGuard;
use arb_state::portfolio::PortfolioInflightReservationGuard;

use super::*;
use crate::types::{
    ArbitrageOpportunity, ExchangeId, ExecutionReport, InstrumentType, OrderRequest, OrderType,
};

/// 零成交终态反查防交易所主从读写延迟的最小连续确认次数。
const REQUIRED_CONSECUTIVE_ZERO_TERMINAL_PROBES: u8 = 2;

/// `Ambiguous` 未知态托管最大容忍等待时长（90 秒）：超时仍无权威终态时触发局部 `Reduce-Only` 风控冻结并释放派发槽位与在途预扣守卫。
pub const MAX_AMBIGUOUS_ESCROW_WAIT_MS: i64 = 90_000;

/// 单条处于 `Ambiguous` 未知态待后台持续权威查单确认的委托记录。
#[derive(Debug, Clone)]
pub(crate) struct PendingAmbiguousLeg {
    pub req: OrderRequest,
    pub account_id: Option<String>,
    pub sent_at_ms: i64,
    pub settled_filled_qty: Decimal,
    pub consecutive_zero_terminal_probes: u8,
}

/// 跨周期托管的未知态执行计划上下文（同时锁定 `_dispatcher_guard` 币对/路由互斥锁与动态永续开仓槽位锁直至全部未知腿闭环或 90s 超时熔断）。
pub(crate) struct EscrowedAmbiguousPlan {
    pub instance_id: Option<String>,
    pub escrowed_at_ms: i64,
    pub target_leverage: Decimal,
    pub scoped_accounts: HashMap<ExchangeId, String>,
    pub pending_legs: HashMap<String, PendingAmbiguousLeg>,
    pub _dispatcher_guard: ExecutionReservationGuard,
    pub _perp_slot_guard: Option<arb_state::portfolio::PerpSlotEntryGuard>,
}

impl WorkerExecutionNode {
    /// 检查执行回报是否包含 `Ambiguous` 未知腿：
    /// - 若包含：原子托管 `InflightLegsGuard`、`PortfolioInflightReservationGuard` 与 `ExecutionReservationGuard`（币对互斥锁）至后台持续查单队列，绝不提前释放，并返回 `true`；
    /// - 若全部腿均已确认终态：当场释放全部守卫并返回 `false`。
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_escrow_ambiguous_execution(
        &self,
        opp: &ArbitrageOpportunity,
        report: &ExecutionReport,
        instance_id: Option<String>,
        target_leverage: Decimal,
        scoped_accounts: HashMap<ExchangeId, String>,
        dispatcher_guard: ExecutionReservationGuard,
        risk_guard: Option<InflightLegsGuard>,
        portfolio_guard: PortfolioInflightReservationGuard,
        perp_slot_guard: Option<arb_state::portfolio::PerpSlotEntryGuard>,
    ) -> bool {
        let eff_leverage = target_leverage.max(Decimal::ONE);
        let has_report_ambiguous = report
            .leg_results
            .iter()
            .chain(report.rollback_results.iter())
            .any(|r| r.is_ambiguous());

        let fsm_records = self
            .coordinator
            .order_fsm()
            .active_open_orders(instance_id.as_deref());
        let opp_coids: std::collections::HashSet<&str> = opp
            .legs
            .iter()
            .filter_map(|l| l.client_order_id.as_deref())
            .collect();
        let report_ambig_coids: std::collections::HashSet<&str> = report
            .leg_results
            .iter()
            .chain(report.rollback_results.iter())
            .filter(|r| r.is_ambiguous() && !r.client_order_id.trim().is_empty())
            .map(|r| r.client_order_id.trim())
            .collect();

        let mut pending_legs: HashMap<String, PendingAmbiguousLeg> = HashMap::new();

        for rec in &fsm_records {
            let belongs_to_opp = opp_coids.contains(rec.client_order_id.as_str())
                || report_ambig_coids.contains(rec.client_order_id.as_str())
                || (has_report_ambiguous
                    && rec.state == OrderLifecycleState::Ambiguous
                    && opp.legs.iter().any(|l| {
                        l.exchange == rec.exchange && l.symbol.eq_ignore_ascii_case(&rec.symbol)
                    }));
            if belongs_to_opp && rec.state == OrderLifecycleState::Ambiguous {
                let acct = scoped_accounts
                    .get(&rec.exchange)
                    .cloned()
                    .or_else(|| {
                        (!rec.account_id.is_empty() && rec.account_id != "venue-default")
                            .then(|| rec.account_id.clone())
                    });
                let mut req = rec.to_order_request();
                if req.instrument == InstrumentType::Perp && req.effective_leverage <= Decimal::ONE {
                    req.effective_leverage = eff_leverage;
                }
                pending_legs.insert(
                    rec.client_order_id.clone(),
                    PendingAmbiguousLeg {
                        req,
                        account_id: acct,
                        sent_at_ms: rec.created_at_ms.max(opp.detected_at_ms),
                        settled_filled_qty: rec.cumulative_filled_qty.max(Decimal::ZERO),
                        consecutive_zero_terminal_probes: 0,
                    },
                );
            }
        }

        if has_report_ambiguous {
            for res in &report.leg_results {
                if !res.is_ambiguous() {
                    continue;
                }
                let planned_opt = opp
                    .legs
                    .iter()
                    .find(|l| l.leg_index == res.leg_index)
                    .or_else(|| opp.legs.get(res.leg_index));
                // 直接读取真实幂等 client_order_id，物理废除伪造 "ambig-..." ID 兜底
                let Some(coid) = (!res.client_order_id.trim().is_empty())
                    .then(|| res.client_order_id.trim().to_string())
                    .or_else(|| {
                        planned_opt
                            .and_then(|l| l.client_order_id.as_deref())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
                    })
                else {
                    let acct = res
                        .account_id
                        .as_deref()
                        .or_else(|| scoped_accounts.get(&res.exchange).map(String::as_str));
                    error!(
                        opp_id = %opp.id,
                        exchange = %res.exchange,
                        symbol = %res.symbol,
                        "Ambiguous 入场腿缺失真实 client_order_id，立即冻结该子账户标的为 Reduce-Only"
                    );
                    self.risk_engine.freeze_scope_reduce_only(
                        acct,
                        res.exchange,
                        &res.symbol,
                        "Ambiguous leg missing authoritative client_order_id",
                    );
                    continue;
                };
                pending_legs.entry(coid.clone()).or_insert_with(|| {
                    let req = OrderRequest {
                        client_order_id: coid,
                        exchange: res.exchange,
                        symbol: res.symbol.clone(),
                        instrument: res.instrument,
                        side: res.side,
                        order_type: OrderType::IocLimit,
                        quantity: res.requested_qty,
                        limit_price: planned_opt
                            .map(|l| l.expected_price)
                            .filter(|p| *p > Decimal::ZERO),
                        decision_expected_price: planned_opt
                            .map(|l| l.expected_price)
                            .filter(|p| *p > Decimal::ZERO),
                        is_rollback: res.is_rollback,
                        reduce_only: planned_opt.is_some_and(|l| l.reduce_only),
                        effective_leverage: if res.instrument == InstrumentType::Perp {
                            eff_leverage
                        } else {
                            Decimal::ONE
                        },
                    };
                    PendingAmbiguousLeg {
                        req,
                        account_id: res
                            .account_id
                            .clone()
                            .or_else(|| scoped_accounts.get(&res.exchange).cloned()),
                        sent_at_ms: report.timestamp_ms.max(opp.detected_at_ms),
                        settled_filled_qty: res.filled_qty.max(Decimal::ZERO),
                        consecutive_zero_terminal_probes: 0,
                    }
                });
            }

            for res in &report.rollback_results {
                if !res.is_ambiguous() {
                    continue;
                }
                // 直接读取回滚腿真实 'r...' client_order_id，物理废除伪造 "ambig-rb-..." ID 兜底
                let coid_trimmed = res.client_order_id.trim();
                if coid_trimmed.is_empty() {
                    let acct = res
                        .account_id
                        .as_deref()
                        .or_else(|| scoped_accounts.get(&res.exchange).map(String::as_str));
                    error!(
                        opp_id = %opp.id,
                        exchange = %res.exchange,
                        symbol = %res.symbol,
                        "Ambiguous 回滚腿缺失真实 client_order_id，立即冻结该子账户标的为 Reduce-Only"
                    );
                    self.risk_engine.freeze_scope_reduce_only(
                        acct,
                        res.exchange,
                        &res.symbol,
                        "Ambiguous rollback leg missing authoritative client_order_id",
                    );
                    continue;
                }
                let coid = coid_trimmed.to_string();
                pending_legs.entry(coid.clone()).or_insert_with(|| PendingAmbiguousLeg {
                    req: OrderRequest {
                        client_order_id: coid,
                        exchange: res.exchange,
                        symbol: res.symbol.clone(),
                        instrument: res.instrument,
                        side: res.side,
                        order_type: OrderType::IocLimit,
                        quantity: res.requested_qty,
                        limit_price: (res.avg_fill_price > Decimal::ZERO)
                            .then_some(res.avg_fill_price),
                        decision_expected_price: None,
                        is_rollback: true,
                        reduce_only: res.instrument == InstrumentType::Perp,
                        effective_leverage: if res.instrument == InstrumentType::Perp {
                            eff_leverage
                        } else {
                            Decimal::ONE
                        },
                    },
                    account_id: res
                        .account_id
                        .clone()
                        .or_else(|| scoped_accounts.get(&res.exchange).cloned()),
                    sent_at_ms: report.timestamp_ms.max(opp.detected_at_ms),
                    settled_filled_qty: res.filled_qty.max(Decimal::ZERO),
                    consecutive_zero_terminal_probes: 0,
                });
            }
        }

        if pending_legs.is_empty() {
            return false;
        }

        let ambiguous_coids: Vec<String> = pending_legs.keys().cloned().collect();
        let escrowed_in_risk = self.risk_engine.escrow_if_report_ambiguous(
            report,
            ambiguous_coids.clone(),
            risk_guard,
            portfolio_guard,
        );
        if !escrowed_in_risk {
            return false;
        }

        let escrow_key = report.opportunity_id.to_string();
        let escrowed_at_ms = report.timestamp_ms.max(opp.detected_at_ms);
        for coid in &ambiguous_coids {
            self.ambiguous_coid_index
                .insert(coid.clone(), escrow_key.clone());
        }
        if let Some(ref inst_id) = instance_id {
            self.pause_instance_new_orders(inst_id);
            self.record_instance_gate_notice(
                inst_id,
                "ambiguous_order_escrowed",
                format!(
                    "{} 存在状态未知(Ambiguous)委托 {:?}，在途敞口预扣与币对互斥锁已跨周期冻结等待权威查单确认",
                    opp.route_key, ambiguous_coids
                ),
                report.timestamp_ms,
            );
        }
        warn!(
            escrow_key = %escrow_key,
            instance = ?instance_id,
            ambiguous_coids = ?ambiguous_coids,
            "订单处于 Ambiguous 未知态：已跨周期托管在途敞口预扣与币对互斥锁至后台持续查单队列"
        );
        self.ambiguous_escrow_plans.insert(
            escrow_key,
            Arc::new(Mutex::new(EscrowedAmbiguousPlan {
                instance_id,
                escrowed_at_ms,
                target_leverage: eff_leverage,
                scoped_accounts,
                pending_legs,
                _dispatcher_guard: dispatcher_guard,
                _perp_slot_guard: perp_slot_guard,
            })),
        );
        true
    }

    /// 返回当前在 `WorkerExecutionNode` 后台查单队列中保持币对锁与敞口预扣冻结的 `Ambiguous` 计划数量。
    pub fn escrowed_ambiguous_plans_count(&self) -> usize {
        self.ambiguous_escrow_plans.len()
    }

    /// 供私有实时账户流（`PrivateUserStreamHub`）在收到带有效均价的权威终态 `OrderUpdate` 时立即解冻未知单在途预扣与币对互斥锁：
    /// - 入口统一通过 `resolve_client_order_id_from_cloid` 归一化 Hyperliquid `0x...` `cloid`；
    /// - 凡 `exchange == Hyperliquid`（`orderUpdates` 不含真实成交均价且 `CANCELED` `sz=0` 无法区分部分成交后撤单）或 `(filled_qty > 0 && avg_fill_price <= 0)` 一律严格返回 `false` 保持冻结等待 `TradeFill` 或 REST VWAP 对账；
    /// - 当 `executor_manages_portfolio_settlement() == true` 时，`LiveRestExecutor` 已通过同一广播流自主结算 `AccountPortfolio`，严禁在此伪造带 `req.limit_price` 的 `OrderUpdate` 二次重注入 `live_executor`！
    pub fn handle_terminal_ws_order_for_ambiguous_escrow(
        &self,
        client_order_id: &str,
        filled_qty: Decimal,
        avg_fill_price: Decimal,
        fee_usd: Decimal,
        now_ms: i64,
    ) -> bool {
        let resolved_coid = self
            .live_executor
            .resolve_client_order_id_from_cloid(client_order_id);
        let client_order_id = resolved_coid.as_str();
        let Some(escrow_key) = self
            .ambiguous_coid_index
            .get(client_order_id)
            .map(|v| v.value().clone())
        else {
            return false;
        };
        let Some(plan_arc) = self
            .ambiguous_escrow_plans
            .get(&escrow_key)
            .map(|v| Arc::clone(v.value()))
        else {
            return false;
        };

        let executor_settles = self.executor_manages_portfolio_settlement();
        let (should_drop_plan, settle_action) = {
            let mut plan = plan_arc.lock();
            let Some(slot) = plan.pending_legs.get_mut(client_order_id) else {
                return false;
            };
            let clean_filled = filled_qty.max(Decimal::ZERO);
            if slot.req.exchange == ExchangeId::Hyperliquid
                || (clean_filled > Decimal::ZERO && avg_fill_price <= Decimal::ZERO)
            {
                return false;
            }
            let delta_qty = (clean_filled - slot.settled_filled_qty).max(Decimal::ZERO);
            let fill_action = if delta_qty > Decimal::ZERO {
                slot.settled_filled_qty = slot.settled_filled_qty.max(clean_filled);
                Some((slot.clone(), delta_qty, avg_fill_price, plan.target_leverage))
            } else {
                None
            };
            plan.pending_legs.remove(client_order_id);
            (plan.pending_legs.is_empty(), fill_action)
        };

        if !executor_settles {
            if let Some((leg, delta_qty, fill_px, target_leverage)) = settle_action {
                self.apply_reconciled_ambiguous_fill_to_portfolio(
                    &leg,
                    delta_qty,
                    fill_px,
                    fee_usd,
                    target_leverage,
                    now_ms,
                );
            }
        }

        self.ambiguous_coid_index.remove(client_order_id);
        let _ = self
            .risk_engine
            .resolve_ambiguous_client_order(client_order_id);
        if should_drop_plan {
            self.ambiguous_escrow_plans.remove(&escrow_key);
            info!(
                escrow_key = %escrow_key,
                coid = %client_order_id,
                "私有 WS 终态回报已确认全部未知腿结果，成功释放托管在途敞口与币对互斥锁"
            );
        }
        true
    }

    /// 执行一轮单飞互斥的后台权威查单（以当前墙钟时间戳驱动）。
    pub async fn reconcile_escrowed_ambiguous_orders_once(&self) -> usize {
        self.reconcile_escrowed_ambiguous_orders_at(Utc::now().timestamp_millis())
            .await
    }

    /// 在指定毫秒时间戳 `now_ms` 下执行一轮单飞防重入的后台权威查单（`reconcile_ambiguous_order`）：
    /// 1. `tokio::sync::Mutex<()>` 单飞锁杜绝多定时器/手动触发并发重入；
    /// 2. `LiveRestExecutor` 实盘路径下严禁二次调用 `apply_reconciled_ambiguous_fill_to_portfolio` 双倍记账；
    /// 3. 托管超过 `MAX_AMBIGUOUS_ESCROW_WAIT_MS`（`90s`）仍未确认终态时触发局部 `Reduce-Only` 风控冻结并释放全部托管守卫！
    pub async fn reconcile_escrowed_ambiguous_orders_at(&self, now_ms: i64) -> usize {
        let _single_flight_guard = self.ambiguous_reconcile_mutex.lock().await;
        if self.ambiguous_escrow_plans.is_empty() {
            return 0;
        }
        let snapshot_plans: Vec<(String, Arc<Mutex<EscrowedAmbiguousPlan>>)> = self
            .ambiguous_escrow_plans
            .iter()
            .map(|e| (e.key().clone(), Arc::clone(e.value())))
            .collect();
        let dyn_exec = self.dynamic_executor();
        let executor_settles = dyn_exec.manages_portfolio_settlement();
        let mut resolved_coids = 0usize;

        for (escrow_key, plan_arc) in snapshot_plans {
            let (escrowed_at_ms, scoped_accounts, target_leverage, legs_to_probe) = {
                let g = plan_arc.lock();
                (
                    g.escrowed_at_ms,
                    g.scoped_accounts.clone(),
                    g.target_leverage,
                    g.pending_legs
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect::<Vec<_>>(),
                )
            };
            if legs_to_probe.is_empty() {
                continue;
            }

            let mut any_still_unresolved = false;

            for (coid, leg) in legs_to_probe {
                let probe_fut = dyn_exec.reconcile_ambiguous_order(&leg.req, leg.sent_at_ms);
                let prog_opt = if scoped_accounts.is_empty() {
                    probe_fut.await
                } else {
                    self.credential_vault
                        .with_scoped_accounts(scoped_accounts.clone(), probe_fut)
                        .await
                };

                let Some(prog) = prog_opt else {
                    let mut g = plan_arc.lock();
                    if let Some(slot) = g.pending_legs.get_mut(&coid) {
                        slot.consecutive_zero_terminal_probes = 0;
                        any_still_unresolved = true;
                    }
                    continue;
                };

                if !prog.is_terminal {
                    let mut g = plan_arc.lock();
                    if let Some(slot) = g.pending_legs.get_mut(&coid) {
                        slot.consecutive_zero_terminal_probes = 0;
                        if executor_settles && prog.filled_qty > Decimal::ZERO {
                            slot.settled_filled_qty = slot.settled_filled_qty.max(prog.filled_qty);
                        }
                        any_still_unresolved = true;
                    }
                    continue;
                }

                if prog.filled_qty > Decimal::ZERO {
                    if prog.avg_fill_price <= Decimal::ZERO
                        && leg.req.order_type != OrderType::PostOnly
                    {
                        warn!(
                            coid = %coid,
                            exchange = %leg.req.exchange,
                            symbol = %leg.req.symbol,
                            filled_qty = %prog.filled_qty,
                            "非 PostOnly 未知单查单确认有成交但缺失权威成交均价（avg_fill_price <= 0），保持托管等待下一轮对账或 90s 熔断，严禁用滑点限价或陈旧盘口结单"
                        );
                        any_still_unresolved = true;
                        continue;
                    }
                    let Some(fill_px) = self.resolve_authoritative_fill_price(
                        &leg.req,
                        prog.avg_fill_price,
                        now_ms,
                    ) else {
                        error!(
                            coid = %coid,
                            "REST 查单确认未知单成交但缺失有效成交价，保持在途预扣冻结 Fail-Closed"
                        );
                        any_still_unresolved = true;
                        continue;
                    };
                    // 在 plan_arc.lock() 同一临界区内原子计算并推进 settled_filled_qty
                    let mock_settle_opt = {
                        let mut g = plan_arc.lock();
                        if let Some(slot) = g.pending_legs.get_mut(&coid) {
                            let clean_filled = prog.filled_qty.max(Decimal::ZERO);
                            let dq = (clean_filled - slot.settled_filled_qty).max(Decimal::ZERO);
                            slot.settled_filled_qty = slot.settled_filled_qty.max(clean_filled);
                            (!executor_settles && dq > Decimal::ZERO)
                                .then(|| (slot.clone(), dq))
                        } else {
                            None
                        }
                    };
                    if let Some((leg_snap, delta_qty)) = mock_settle_opt {
                        self.apply_reconciled_ambiguous_fill_to_portfolio(
                            &leg_snap,
                            delta_qty,
                            fill_px,
                            Decimal::ZERO,
                            target_leverage,
                            now_ms,
                        );
                    }
                    let next_state =
                        if leg.req.quantity > Decimal::ZERO && prog.filled_qty >= leg.req.quantity {
                            OrderLifecycleState::Filled
                        } else {
                            OrderLifecycleState::Canceled
                        };
                    let _ = self.coordinator.order_fsm().apply_update_input(
                        &coid,
                        OrderFsmUpdateInput {
                            exchange_order_id: (!prog.exchange_order_id.is_empty())
                                .then_some(prog.exchange_order_id.as_str()),
                            next_state,
                            reported_cum_filled: prog.filled_qty,
                            reported_avg_px: fill_px,
                            reported_cum_fee_usd: Decimal::ZERO,
                            event_ts_ms: now_ms,
                        },
                    );
                    if self.finalize_resolved_ambiguous_leg(&escrow_key, &plan_arc, &coid) {
                        resolved_coids += 1;
                    }
                    continue;
                }

                // prog.is_terminal && prog.filled_qty == 0：要求连续双次终态零成交确认防交易所读写延迟
                let probes_now = {
                    let mut g = plan_arc.lock();
                    if let Some(slot) = g.pending_legs.get_mut(&coid) {
                        slot.consecutive_zero_terminal_probes =
                            slot.consecutive_zero_terminal_probes.saturating_add(1);
                        slot.consecutive_zero_terminal_probes
                    } else {
                        0
                    }
                };
                if probes_now >= REQUIRED_CONSECUTIVE_ZERO_TERMINAL_PROBES {
                    let _ = self.coordinator.order_fsm().apply_update_input(
                        &coid,
                        OrderFsmUpdateInput {
                            exchange_order_id: (!prog.exchange_order_id.is_empty())
                                .then_some(prog.exchange_order_id.as_str()),
                            next_state: OrderLifecycleState::Canceled,
                            reported_cum_filled: Decimal::ZERO,
                            reported_avg_px: Decimal::ZERO,
                            reported_cum_fee_usd: Decimal::ZERO,
                            event_ts_ms: now_ms,
                        },
                    );
                    if self.finalize_resolved_ambiguous_leg(&escrow_key, &plan_arc, &coid) {
                        resolved_coids += 1;
                    }
                } else {
                    any_still_unresolved = true;
                }
            }

            // 第 ③ 出口：托管超过 MAX_AMBIGUOUS_ESCROW_WAIT_MS (90s) 仍无法从交易所确认终态，局部 Reduce-Only 冻结并释放全部托管守卫！
            if any_still_unresolved
                && now_ms.saturating_sub(escrowed_at_ms) >= MAX_AMBIGUOUS_ESCROW_WAIT_MS
            {
                resolved_coids += self.trip_ambiguous_escrow_timeout_breaker(
                    &escrow_key,
                    &plan_arc,
                    now_ms.saturating_sub(escrowed_at_ms),
                );
            }
        }
        resolved_coids
    }

    /// 触发 `90s` 超长未决 `Ambiguous` 托管熔断：
    /// 1) 对每条仍未决腿对应的 `(account_id, exchange, symbol)` 激活 `RiskEngine::freeze_scope_reduce_only`；
    /// 2) 输出 `tracing::error!` 告警；
    /// 3) 调用 `RiskEngine::release_escrowed_reservation` 并移除 `EscrowedAmbiguousPlan` 释放派发槽位、币对锁与在途保证金守卫。
    fn trip_ambiguous_escrow_timeout_breaker(
        &self,
        escrow_key: &str,
        plan_arc: &Arc<Mutex<EscrowedAmbiguousPlan>>,
        elapsed_ms: i64,
    ) -> usize {
        let (scoped_accounts, timed_out_legs) = {
            let mut g = plan_arc.lock();
            let drained: Vec<(String, PendingAmbiguousLeg)> = g.pending_legs.drain().collect();
            (g.scoped_accounts.clone(), drained)
        };
        if timed_out_legs.is_empty() {
            return 0;
        }
        let count = timed_out_legs.len();
        for (coid, leg) in timed_out_legs {
            let acct_scope = leg
                .account_id
                .as_deref()
                .or_else(|| scoped_accounts.get(&leg.req.exchange).map(String::as_str));
            error!(
                escrow_key = %escrow_key,
                coid = %coid,
                account = ?acct_scope,
                exchange = %leg.req.exchange,
                symbol = %leg.req.symbol,
                elapsed_ms = elapsed_ms,
                "Ambiguous 未知委托托管超过 90s 仍无法确认终态：触发局部 Reduce-Only 风控冻结并释放托管槽位与在途保证金守卫！"
            );
            self.risk_engine.freeze_scope_reduce_only(
                acct_scope,
                leg.req.exchange,
                &leg.req.symbol,
                format!(
                    "Ambiguous order '{}' exceeded {}ms escrow wait ({elapsed_ms}ms) without terminal confirmation",
                    coid, MAX_AMBIGUOUS_ESCROW_WAIT_MS
                ),
            );
            self.ambiguous_coid_index.remove(&coid);
        }
        let _ = self.risk_engine.release_escrowed_reservation(escrow_key);
        self.ambiguous_escrow_plans.remove(escrow_key);
        count
    }

    fn finalize_resolved_ambiguous_leg(
        &self,
        escrow_key: &str,
        plan_arc: &Arc<Mutex<EscrowedAmbiguousPlan>>,
        coid: &str,
    ) -> bool {
        let should_drop_plan = {
            let mut g = plan_arc.lock();
            if g.pending_legs.remove(coid).is_none() {
                return false;
            }
            g.pending_legs.is_empty()
        };
        self.ambiguous_coid_index.remove(coid);
        let _ = self.risk_engine.resolve_ambiguous_client_order(coid);
        if should_drop_plan {
            self.ambiguous_escrow_plans.remove(escrow_key);
            info!(
                escrow_key = %escrow_key,
                coid = %coid,
                "后台权威查单已确认全部 Ambiguous 未知腿终态，释放托管在途敞口预扣与币对互斥锁"
            );
        }
        true
    }

    fn resolve_authoritative_fill_price(
        &self,
        req: &OrderRequest,
        reported_avg_px: Decimal,
        now_ms: i64,
    ) -> Option<Decimal> {
        if reported_avg_px > Decimal::ZERO {
            return Some(reported_avg_px);
        }
        if req.order_type == OrderType::PostOnly {
            if let Some(lim) = req.limit_price.filter(|p| *p > Decimal::ZERO) {
                return Some(lim);
            }
        }
        self.store
            .get_book(req.exchange, &req.symbol, req.instrument)
            .filter(|b| self.store.is_book_fresh_at(b.as_ref(), now_ms, 5_000))
            .and_then(|b| b.mid_price())
            .filter(|p| *p > Decimal::ZERO)
    }

    fn apply_reconciled_ambiguous_fill_to_portfolio(
        &self,
        leg: &PendingAmbiguousLeg,
        delta_qty: Decimal,
        fill_px: Decimal,
        explicit_fee_usd: Decimal,
        target_leverage: Decimal,
        now_ms: i64,
    ) {
        let is_maker = leg.req.order_type == OrderType::PostOnly;
        let fee_bps = self.effective_leg_fee_bps(
            leg.account_id.as_deref(),
            leg.req.exchange,
            &leg.req.symbol,
            leg.req.instrument,
            is_maker,
        );
        let fx = self
            .store
            .try_venue_quote_to_usdt_rate_at(
                leg.req.exchange,
                &leg.req.symbol,
                leg.req.instrument,
                now_ms,
            )
            .filter(|r| *r > Decimal::ZERO)
            .unwrap_or(Decimal::ONE);
        let est_fee_usd = if explicit_fee_usd > Decimal::ZERO {
            explicit_fee_usd
        } else {
            (delta_qty * fill_px * fx * fee_bps.max(Decimal::ZERO) / rust_decimal_macros::dec!(10000))
                .round_dp(6)
        };
        let fee_in_base_qty = if leg.req.instrument == InstrumentType::Spot
            && leg.req.side == crate::types::Side::Buy
            && fee_bps > Decimal::ZERO
        {
            (delta_qty * fee_bps / rust_decimal_macros::dec!(10000)).normalize()
        } else {
            Decimal::ZERO
        };
        self.portfolio.apply_account_fill_with_leverage(
            leg.account_id.as_deref(),
            leg.req.exchange,
            &leg.req.symbol,
            leg.req.instrument,
            leg.req.side,
            delta_qty,
            fill_px,
            est_fee_usd,
            fee_in_base_qty,
            target_leverage,
        );
    }
}
