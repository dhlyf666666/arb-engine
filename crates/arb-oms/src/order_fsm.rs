//! 确定性严格单调订单有限状态机（`OrderFsm` / `OrderFsmRegistry`）：
//! 统一协调 REST 发单回执、私有 WebSocket 毫秒级 `OrderUpdate` 推送与超时对账结果，
//! 严格保证偏序层级 `PendingNew < Open < PartiallyFilled < PendingCancel < Ambiguous < Terminal` 单调前向跃迁：
//! - 终态（`Filled` / `Canceled` / `Rejected` / `Expired`）绝对不可被迟到乱序报文回退；
//! - `PendingCancel` / `Ambiguous` 绝对不可被迟到 `PendingNew` / `Open` / `PartiallyFilled` 倒退；
//! - 外部 `"CLOSED"` / `"CANCELED"` 且 `0 <= filled_qty < orig_qty` 精确映射为 `Canceled` 并保留已成交量，严禁误标为 `Filled`。

use std::sync::Arc;

use chrono::Utc;
use dashmap::DashMap;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::types::{ExchangeId, InstrumentType, OrderRequest, OrderType, Side};
use arb_venues::user_stream::PrivateUserStreamEvent;

const FSM_PRUNE_WATERMARK: usize = 8_192;
const FSM_TERMINAL_RETENTION_MS: i64 = 600_000;

/// 订单确定性生命周期状态枚举（严格偏序单调前向跃迁）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderLifecycleState {
    PendingNew,
    Open,
    PartiallyFilled,
    PendingCancel,
    Ambiguous,
    Filled,
    Canceled,
    Rejected,
    Expired,
}

impl OrderLifecycleState {
    /// 判断当前状态是否已进入不可逆吸收终态。
    #[inline]
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Filled | Self::Canceled | Self::Rejected | Self::Expired
        )
    }

    /// 返回状态在单调偏序格中的层级秩（低秩报文绝不可覆盖高秩在途或终态节点）。
    #[inline]
    pub const fn monotonic_rank(self) -> u8 {
        match self {
            Self::PendingNew => 0,
            Self::Open => 1,
            Self::PartiallyFilled => 2,
            Self::PendingCancel => 3,
            Self::Ambiguous => 4,
            Self::Filled | Self::Canceled | Self::Rejected | Self::Expired => 5,
        }
    }

    /// 将交易所原始状态字符串映射为标准状态机节点：
    /// 当外部状态为 `"CLOSED"` / `"CANCELED"` 且 `0 <= filled_qty < requested_qty` 时严格映射为 `Canceled`，绝不误判满额 `Filled`。
    pub fn from_venue_status(
        raw_status: &str,
        filled_qty: Decimal,
        requested_qty: Decimal,
    ) -> Self {
        let clean_filled = filled_qty.max(Decimal::ZERO);
        if requested_qty > Decimal::ZERO && clean_filled >= requested_qty {
            return Self::Filled;
        }
        match raw_status.trim().to_ascii_uppercase().as_str() {
            "FILLED" => {
                if requested_qty > Decimal::ZERO && clean_filled < requested_qty {
                    if clean_filled > Decimal::ZERO {
                        Self::PartiallyFilled
                    } else {
                        Self::Open
                    }
                } else {
                    Self::Filled
                }
            }
            "PARTIALLY_FILLED" | "PARTIAL_FILL" | "PARTIALLY-FILLED" => {
                if clean_filled > Decimal::ZERO {
                    Self::PartiallyFilled
                } else {
                    Self::Open
                }
            }
            "CLOSED" | "CANCELED" | "CANCELLED" | "MMP_CANCELED" | "MARGINCANCELED"
            | "USER_CANCELED" | "SYSTEM_CANCELED" => Self::Canceled,
            "EXPIRED" | "EXPIRED_IN_MATCH" | "IOC_EXPIRED" | "FOK_EXPIRED" => Self::Expired,
            "REJECTED" | "FAILED" => {
                if clean_filled > Decimal::ZERO {
                    Self::Canceled
                } else {
                    Self::Rejected
                }
            }
            "PENDING_CANCEL" | "CANCELING" => Self::PendingCancel,
            "AMBIGUOUS" | "UNKNOWN" => Self::Ambiguous,
            "PENDING_NEW" => {
                if clean_filled > Decimal::ZERO {
                    Self::PartiallyFilled
                } else {
                    Self::PendingNew
                }
            }
            _ => {
                if clean_filled > Decimal::ZERO {
                    Self::PartiallyFilled
                } else {
                    Self::Open
                }
            }
        }
    }

    /// 结合交易所终态布尔标记与状态字符串进行安全映射：即使 `is_venue_terminal == true` 且存在部分成交，只要 `filled_qty < requested_qty` 也绝不误标为 `Filled`。
    pub fn from_venue_report(
        raw_status: &str,
        filled_qty: Decimal,
        requested_qty: Decimal,
        is_venue_terminal: bool,
    ) -> Self {
        let mapped = Self::from_venue_status(raw_status, filled_qty, requested_qty);
        if mapped.is_terminal() || !is_venue_terminal {
            return mapped;
        }
        let clean_filled = filled_qty.max(Decimal::ZERO);
        if requested_qty > Decimal::ZERO && clean_filled >= requested_qty {
            Self::Filled
        } else {
            Self::Canceled
        }
    }
}

/// 单笔订单在 `OrderFsmRegistry` 中的确定性快照与增量成交游标。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderFsmRecord {
    pub client_order_id: String,
    pub account_id: String,
    #[serde(default)]
    pub instance_id: Option<String>,
    pub exchange_order_id: Option<String>,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub side: Side,
    #[serde(default = "default_fsm_order_type")]
    pub order_type: OrderType,
    #[serde(default)]
    pub limit_price: Option<Decimal>,
    #[serde(default)]
    pub is_rollback: bool,
    #[serde(default)]
    pub reduce_only: bool,
    #[serde(default = "default_fsm_leverage")]
    pub effective_leverage: Decimal,
    pub requested_qty: Decimal,
    pub cumulative_filled_qty: Decimal,
    pub avg_fill_price: Decimal,
    pub cumulative_fee_usd: Decimal,
    pub state: OrderLifecycleState,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

fn default_fsm_order_type() -> OrderType {
    OrderType::IocLimit
}

fn default_fsm_leverage() -> Decimal {
    Decimal::ONE
}

impl OrderFsmRecord {
    /// 从状态机记录还原用于紧急撤单或超时反查的 `OrderRequest`。
    pub fn to_order_request(&self) -> OrderRequest {
        OrderRequest {
            client_order_id: self.client_order_id.clone(),
            exchange: self.exchange,
            symbol: self.symbol.clone(),
            instrument: self.instrument,
            side: self.side,
            order_type: self.order_type,
            quantity: self.requested_qty,
            limit_price: self.limit_price,
            decision_expected_price: None,
            is_rollback: self.is_rollback,
            reduce_only: self.reduce_only,
            effective_leverage: self.effective_leverage.max(Decimal::ONE),
        }
    }
}

/// 单次状态推进请求载荷（收敛 `apply_update` 入参个数 `<= 5`）。
#[derive(Debug, Clone, Copy)]
pub struct OrderFsmUpdateInput<'a> {
    pub exchange_order_id: Option<&'a str>,
    pub next_state: OrderLifecycleState,
    pub reported_cum_filled: Decimal,
    pub reported_avg_px: Decimal,
    pub reported_cum_fee_usd: Decimal,
    pub event_ts_ms: i64,
}

/// 单次事件推进 `OrderFsm` 后产生的净新增成交增量（供 `AccountPortfolio` 幂等入账，绝不重复加减仓位）。
#[derive(Debug, Clone)]
pub struct OrderFsmTransition {
    pub record: OrderFsmRecord,
    pub newly_filled_delta: Decimal,
    pub newly_charged_fee_usd: Decimal,
    pub entered_terminal: bool,
}

/// 并发分片无锁订单状态机注册表（以 `client_order_id` 为主键，消除 WS 与 REST 乱序竞态双计）。
#[derive(Clone, Default)]
pub struct OrderFsmRegistry {
    orders: Arc<DashMap<String, OrderFsmRecord>>,
}

impl OrderFsmRegistry {
    /// 创建预分配容量的无锁单调订单状态机注册表。
    pub fn new() -> Self {
        Self {
            orders: Arc::new(DashMap::with_capacity(512)),
        }
    }

    /// 在向交易所发出网络数据包前预先登记 `PendingNew` 状态（无策略实例上下文）。
    pub fn register_pending_order(&self, account_id: &str, req: &OrderRequest, now_ms: i64) {
        self.register_pending_order_for_instance(account_id, None, req, now_ms);
    }

    /// 在向交易所发出网络数据包前预先登记绑定策略实例的 `PendingNew` 状态。
    pub fn register_pending_order_for_instance(
        &self,
        account_id: &str,
        instance_id: Option<&str>,
        req: &OrderRequest,
        now_ms: i64,
    ) {
        self.prune_expired_terminals_if_needed(now_ms);
        let inst_owned = instance_id
            .filter(|s| !s.is_empty() && *s != "unleased")
            .map(str::to_string);
        self.orders
            .entry(req.client_order_id.clone())
            .or_insert_with(|| OrderFsmRecord {
                client_order_id: req.client_order_id.clone(),
                account_id: account_id.to_string(),
                instance_id: inst_owned,
                exchange_order_id: None,
                exchange: req.exchange,
                symbol: req.symbol.clone(),
                instrument: req.instrument,
                side: req.side,
                order_type: req.order_type,
                limit_price: req.limit_price,
                is_rollback: req.is_rollback,
                reduce_only: req.reduce_only,
                effective_leverage: req.effective_leverage.max(Decimal::ONE),
                requested_qty: req.quantity,
                cumulative_filled_qty: Decimal::ZERO,
                avg_fill_price: Decimal::ZERO,
                cumulative_fee_usd: Decimal::ZERO,
                state: OrderLifecycleState::PendingNew,
                created_at_ms: now_ms,
                updated_at_ms: now_ms,
            });
    }

    /// 标记订单进入撤单在途态（`PendingCancel`），仅当当前状态秩严格低于 `PendingCancel` 时单调晋升（终态与 `Ambiguous` 不回退）。
    pub fn mark_pending_cancel(
        &self,
        client_order_id: &str,
        now_ms: i64,
    ) -> Option<OrderFsmRecord> {
        let mut entry = self.orders.get_mut(client_order_id)?;
        if entry.state.monotonic_rank() < OrderLifecycleState::PendingCancel.monotonic_rank() {
            entry.state = OrderLifecycleState::PendingCancel;
            entry.updated_at_ms = entry.updated_at_ms.max(now_ms);
        }
        Some(entry.clone())
    }

    /// 标记订单进入网络超时未知状态（`Ambiguous`），仅当尚未进入吸收终态时单调晋升。
    pub fn mark_ambiguous(&self, client_order_id: &str, now_ms: i64) -> Option<OrderFsmRecord> {
        let mut entry = self.orders.get_mut(client_order_id)?;
        if entry.state.monotonic_rank() < OrderLifecycleState::Ambiguous.monotonic_rank() {
            entry.state = OrderLifecycleState::Ambiguous;
            entry.updated_at_ms = entry.updated_at_ms.max(now_ms);
        }
        Some(entry.clone())
    }

    /// 按收敛参数结构应用订单状态更新，保证终态与高秩在途态绝不回退，并返回本次严格单调新增的成交量 `newly_filled_delta`。
    pub fn apply_update_input(
        &self,
        client_order_id: &str,
        input: OrderFsmUpdateInput<'_>,
    ) -> Option<OrderFsmTransition> {
        let mut rec = self.orders.get_mut(client_order_id)?;
        let was_terminal = rec.state.is_terminal();

        if let Some(oid) = input.exchange_order_id.filter(|s| !s.is_empty()) {
            if rec.exchange_order_id.is_none() {
                rec.exchange_order_id = Some(oid.to_string());
            }
        }

        if was_terminal {
            rec.updated_at_ms = rec.updated_at_ms.max(input.event_ts_ms);
            return Some(OrderFsmTransition {
                record: rec.clone(),
                newly_filled_delta: Decimal::ZERO,
                newly_charged_fee_usd: Decimal::ZERO,
                entered_terminal: false,
            });
        }

        let clean_filled = if rec.requested_qty > Decimal::ZERO {
            input
                .reported_cum_filled
                .max(Decimal::ZERO)
                .min(rec.requested_qty)
        } else {
            input.reported_cum_filled.max(Decimal::ZERO)
        };
        let newly_filled_delta = if clean_filled > rec.cumulative_filled_qty {
            let delta = clean_filled - rec.cumulative_filled_qty;
            rec.cumulative_filled_qty = clean_filled;
            if input.reported_avg_px > Decimal::ZERO {
                rec.avg_fill_price = input.reported_avg_px;
            }
            delta
        } else {
            Decimal::ZERO
        };

        let clean_fee = input.reported_cum_fee_usd.max(Decimal::ZERO);
        let newly_charged_fee_usd = if clean_fee > rec.cumulative_fee_usd {
            let delta_fee = clean_fee - rec.cumulative_fee_usd;
            rec.cumulative_fee_usd = clean_fee;
            delta_fee
        } else {
            Decimal::ZERO
        };

        Self::advance_non_terminal_state(&mut rec, input.next_state);
        rec.updated_at_ms = rec.updated_at_ms.max(input.event_ts_ms);
        let entered_terminal = rec.state.is_terminal();
        Some(OrderFsmTransition {
            record: rec.clone(),
            newly_filled_delta,
            newly_charged_fee_usd,
            entered_terminal,
        })
    }

    /// 严格按偏序秩推进非终态订单：
    /// 1. 累计成交达到请求量自动晋升 `Filled`；
    /// 2. 外部报告 `Filled` 但已知 `cumulative_filled_qty < requested_qty` 时降级保护为 `PartiallyFilled`/`Open`，防止部分成交误判满成；
    /// 3. 任何低秩非终态（如旧 `Open` / `PartiallyFilled`）绝不可将 `PendingCancel` 或 `Ambiguous` 倒退回低秩状态。
    fn advance_non_terminal_state(rec: &mut OrderFsmRecord, next_state: OrderLifecycleState) {
        if rec.requested_qty > Decimal::ZERO && rec.cumulative_filled_qty >= rec.requested_qty {
            rec.state = OrderLifecycleState::Filled;
            return;
        }
        let sanitized_next = match next_state {
            OrderLifecycleState::Filled
                if rec.requested_qty > Decimal::ZERO
                    && rec.cumulative_filled_qty < rec.requested_qty =>
            {
                if rec.cumulative_filled_qty > Decimal::ZERO {
                    OrderLifecycleState::PartiallyFilled
                } else {
                    OrderLifecycleState::Open
                }
            }
            OrderLifecycleState::Rejected if rec.cumulative_filled_qty > Decimal::ZERO => {
                OrderLifecycleState::Canceled
            }
            OrderLifecycleState::PendingNew | OrderLifecycleState::Open
                if rec.cumulative_filled_qty > Decimal::ZERO =>
            {
                OrderLifecycleState::PartiallyFilled
            }
            other => other,
        };

        if sanitized_next.is_terminal()
            || sanitized_next.monotonic_rank() >= rec.state.monotonic_rank()
        {
            rec.state = sanitized_next;
        }
    }

    /// 应用来自私有 WebSocket 或 REST 回执的订单状态更新，返回本次严格单调新增的成交数量 `newly_filled_delta`。
    #[allow(clippy::too_many_arguments)]
    pub fn apply_update(
        &self,
        client_order_id: &str,
        exchange_order_id: Option<&str>,
        next_state: OrderLifecycleState,
        reported_cum_filled: Decimal,
        reported_avg_px: Decimal,
        reported_cum_fee_usd: Decimal,
        event_ts_ms: i64,
    ) -> Option<OrderFsmTransition> {
        self.apply_update_input(
            client_order_id,
            OrderFsmUpdateInput {
                exchange_order_id,
                next_state,
                reported_cum_filled,
                reported_avg_px,
                reported_cum_fee_usd,
                event_ts_ms,
            },
        )
    }

    /// 直接消费私有 WebSocket `PrivateUserStreamEvent::OrderUpdate` 推进状态机。
    pub fn ingest_private_ws_event(
        &self,
        event: &PrivateUserStreamEvent,
    ) -> Option<OrderFsmTransition> {
        let PrivateUserStreamEvent::OrderUpdate {
            client_order_id,
            exchange_order_id,
            venue_status,
            filled_qty,
            avg_fill_price,
            fee_usd,
            is_terminal,
            timestamp_ms,
            ..
        } = event
        else {
            return None;
        };
        if client_order_id.is_empty() {
            return None;
        }
        let req_qty = self
            .orders
            .get(client_order_id)
            .map(|r| r.requested_qty)
            .unwrap_or(Decimal::ZERO);
        let mapped = OrderLifecycleState::from_venue_report(
            venue_status,
            *filled_qty,
            req_qty,
            *is_terminal,
        );
        self.apply_update_input(
            client_order_id,
            OrderFsmUpdateInput {
                exchange_order_id: Some(exchange_order_id.as_str()),
                next_state: mapped,
                reported_cum_filled: *filled_qty,
                reported_avg_px: *avg_fill_price,
                reported_cum_fee_usd: *fee_usd,
                event_ts_ms: *timestamp_ms,
            },
        )
    }

    /// 按客户端单号查询当前状态机快照。
    pub fn get(&self, client_order_id: &str) -> Option<OrderFsmRecord> {
        self.orders.get(client_order_id).map(|e| e.value().clone())
    }

    /// 返回当前全部未进入终态（`PendingNew` / `Open` / `PartiallyFilled` / `PendingCancel` / `Ambiguous`）的活跃驻留订单，支持按策略实例过滤以执行毫秒级全撤。
    pub fn active_open_orders(&self, instance_filter: Option<&str>) -> Vec<OrderFsmRecord> {
        self.orders
            .iter()
            .filter_map(|entry| {
                let rec = entry.value();
                if rec.state.is_terminal() {
                    return None;
                }
                if let Some(inst) = instance_filter {
                    if rec.instance_id.as_deref() != Some(inst) {
                        return None;
                    }
                }
                Some(rec.clone())
            })
            .collect()
    }

    /// 返回当前已登记订单总数（含保留期内的终态记录）。
    pub fn len(&self) -> usize {
        self.orders.len()
    }

    /// 判断注册表是否为空。
    pub fn is_empty(&self) -> bool {
        self.orders.is_empty()
    }

    fn prune_expired_terminals_if_needed(&self, now_ms: i64) {
        if self.orders.len() >= FSM_PRUNE_WATERMARK {
            let cutoff = now_ms - FSM_TERMINAL_RETENTION_MS;
            let now_fallback = Utc::now().timestamp_millis() - FSM_TERMINAL_RETENTION_MS;
            let effective_cutoff = cutoff.min(now_fallback);
            self.orders
                .retain(|_, v| !v.state.is_terminal() || v.updated_at_ms >= effective_cutoff);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn sample_order_req(coid: &str, qty: Decimal) -> OrderRequest {
        OrderRequest {
            client_order_id: coid.into(),
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::PostOnly,
            quantity: qty,
            limit_price: Some(dec!(95000)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: Decimal::ONE,
        }
    }

    #[test]
    fn order_fsm_is_monotonic_against_out_of_order_ws_and_rest_races() {
        let fsm = OrderFsmRegistry::new();
        let req = sample_order_req("cl-race-001", dec!(0.10));
        fsm.register_pending_order_for_instance("bn-sub-01", Some("inst-1"), &req, 1_000);
        assert_eq!(fsm.active_open_orders(Some("inst-1")).len(), 1);
        assert_eq!(fsm.active_open_orders(Some("inst-2")).len(), 0);

        let ws_evt = PrivateUserStreamEvent::OrderUpdate {
            account_id: "bn-sub-01".into(),
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Perp,
            client_order_id: "cl-race-001".into(),
            exchange_order_id: "ord-999".into(),
            venue_status: "FILLED".into(),
            filled_qty: dec!(0.10),
            avg_fill_price: dec!(94995),
            fee_usd: dec!(1.90),
            is_terminal: true,
            timestamp_ms: 1_001,
        };
        let t1 = fsm.ingest_private_ws_event(&ws_evt).unwrap();
        assert_eq!(t1.newly_filled_delta, dec!(0.10));
        assert_eq!(t1.record.state, OrderLifecycleState::Filled);
        assert!(t1.entered_terminal);
        assert!(fsm.active_open_orders(None).is_empty());

        let t2 = fsm
            .apply_update(
                "cl-race-001",
                Some("ord-999"),
                OrderLifecycleState::PartiallyFilled,
                dec!(0.04),
                dec!(94995),
                dec!(0.76),
                1_012,
            )
            .unwrap();
        assert_eq!(t2.newly_filled_delta, Decimal::ZERO);
        assert_eq!(t2.newly_charged_fee_usd, Decimal::ZERO);
        assert_eq!(t2.record.state, OrderLifecycleState::Filled);
        assert!(!t2.entered_terminal);
    }

    #[test]
    fn order_fsm_rejects_pending_cancel_and_ambiguous_regression_and_maps_closed_partial_fill_to_canceled() {
        let fsm = OrderFsmRegistry::new();

        // 1. PendingCancel 收到迟到的旧 Open / PartiallyFilled 报文绝不可倒退回 Open / PartiallyFilled
        let req1 = sample_order_req("cl-pc-001", dec!(1.0));
        fsm.register_pending_order("acc-1", &req1, 1_000);
        fsm.apply_update("cl-pc-001", Some("ex-1"), OrderLifecycleState::Open, Decimal::ZERO, Decimal::ZERO, Decimal::ZERO, 1_005);
        fsm.mark_pending_cancel("cl-pc-001", 1_010).unwrap();
        let stale_open = fsm
            .apply_update(
                "cl-pc-001",
                Some("ex-1"),
                OrderLifecycleState::Open,
                Decimal::ZERO,
                Decimal::ZERO,
                Decimal::ZERO,
                1_002,
            )
            .unwrap();
        assert_eq!(stale_open.record.state, OrderLifecycleState::PendingCancel);

        // 撤单在途期间产生 0.4 部分成交：累计成交增量正常入账，但状态仍锁定 PendingCancel 不倒退
        let in_cancel_partial = fsm
            .apply_update(
                "cl-pc-001",
                Some("ex-1"),
                OrderLifecycleState::PartiallyFilled,
                dec!(0.4),
                dec!(95000),
                dec!(0.5),
                1_015,
            )
            .unwrap();
        assert_eq!(in_cancel_partial.newly_filled_delta, dec!(0.4));
        assert_eq!(in_cancel_partial.record.state, OrderLifecycleState::PendingCancel);

        // 2. 外部回报 "CLOSED" 且 filled_qty = 0.4 < 1.0 (is_terminal = true) -> 必须映射为 Canceled 且保留 filled_qty = 0.4，严禁误判 Filled！
        let closed_ws = PrivateUserStreamEvent::OrderUpdate {
            account_id: "acc-1".into(),
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Perp,
            client_order_id: "cl-pc-001".into(),
            exchange_order_id: "ex-1".into(),
            venue_status: "CLOSED".into(),
            filled_qty: dec!(0.4),
            avg_fill_price: dec!(95000),
            fee_usd: dec!(0.5),
            is_terminal: true,
            timestamp_ms: 1_020,
        };
        let closed_tr = fsm.ingest_private_ws_event(&closed_ws).unwrap();
        assert_eq!(closed_tr.record.state, OrderLifecycleState::Canceled);
        assert_eq!(closed_tr.record.cumulative_filled_qty, dec!(0.4));
        assert_eq!(closed_tr.newly_filled_delta, Decimal::ZERO);
        assert!(closed_tr.entered_terminal);

        // 3. Ambiguous 收到旧 Open / PendingCancel 绝不可倒退，且 Expired / Canceled / Rejected / Filled 全终态不可回退
        let req2 = sample_order_req("cl-ambig-002", dec!(1.0));
        fsm.register_pending_order("acc-1", &req2, 2_000);
        fsm.mark_ambiguous("cl-ambig-002", 2_010).unwrap();
        fsm.mark_pending_cancel("cl-ambig-002", 2_015).unwrap();
        assert_eq!(fsm.get("cl-ambig-002").unwrap().state, OrderLifecycleState::Ambiguous);
        let stale_after_ambig = fsm
            .apply_update(
                "cl-ambig-002",
                Some("ex-2"),
                OrderLifecycleState::Open,
                Decimal::ZERO,
                Decimal::ZERO,
                Decimal::ZERO,
                2_012,
            )
            .unwrap();
        assert_eq!(stale_after_ambig.record.state, OrderLifecycleState::Ambiguous);

        // IOC 过期终态 Expired 不可被旧 Open 回退
        let expired_ws = PrivateUserStreamEvent::OrderUpdate {
            account_id: "acc-1".into(),
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Perp,
            client_order_id: "cl-ambig-002".into(),
            exchange_order_id: "ex-2".into(),
            venue_status: "EXPIRED".into(),
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            fee_usd: Decimal::ZERO,
            is_terminal: true,
            timestamp_ms: 2_030,
        };
        let exp_tr = fsm.ingest_private_ws_event(&expired_ws).unwrap();
        assert_eq!(exp_tr.record.state, OrderLifecycleState::Expired);
        assert!(exp_tr.record.state.is_terminal());
        let post_exp = fsm
            .apply_update(
                "cl-ambig-002",
                Some("ex-2"),
                OrderLifecycleState::Open,
                Decimal::ZERO,
                Decimal::ZERO,
                Decimal::ZERO,
                2_040,
            )
            .unwrap();
        assert_eq!(post_exp.record.state, OrderLifecycleState::Expired);
    }
}
