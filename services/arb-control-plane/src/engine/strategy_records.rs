use super::{
    ArbitrageEngine, ExchangeId, ExecutionReport, InstanceLiveMonitorView, StrategyInstance,
};
use crate::types::{ExchangeLedgerSnapshot, InstrumentType};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

/// 单策略监控范围，仅用于按市场筛选。
pub(super) struct StrategyScope {
    exchanges: Vec<ExchangeId>,
    symbols: HashSet<String>,
}

impl StrategyScope {
    /// 从策略配置及生效交易所构建范围，空币对集合表示覆盖全部币对。
    pub(super) fn new(inst: &StrategyInstance, exchanges: Vec<ExchangeId>) -> Self {
        Self {
            exchanges,
            symbols: inst
                .symbols
                .iter()
                .map(|s| s.trim().to_uppercase())
                .filter(|s| !s.is_empty())
                .collect(),
        }
    }

    /// 判断交易所和币对是否在策略当前监控范围内。
    pub(super) fn matches(&self, exchange: ExchangeId, symbol: &str) -> bool {
        self.exchanges.contains(&exchange)
            && (self.symbols.is_empty() || self.symbols.contains(&symbol.trim().to_uppercase()))
    }
}

/// 订单号只在同一交易所、市场与币对内比较。冲突的回报不推断归属。
type OrderKey = (ExchangeId, InstrumentType, String, String);

/// 根据实际回报建立委托与成交的归属索引，包含回滚订单。
fn execution_owners<'a>(
    reports: impl Iterator<Item = &'a ExecutionReport>,
) -> HashMap<OrderKey, Option<String>> {
    let mut owners = HashMap::new();
    for report in reports {
        for leg in report.leg_results.iter().chain(&report.rollback_results) {
            let Some(order) = leg.exchange_order_id.as_ref().filter(|id| !id.is_empty()) else {
                continue;
            };
            let key = (
                leg.exchange,
                leg.instrument,
                leg.symbol.clone(),
                order.clone(),
            );
            owners
                .entry(key)
                .and_modify(|owner| {
                    if *owner != report.execution_instance_id {
                        *owner = None;
                    }
                })
                .or_insert_with(|| report.execution_instance_id.clone());
        }
    }
    owners
}

/// 移除账户标识和可能含账户信息的内部编号，只保留有执行证据的实例。
fn ledger_record(mut row: Value, owner: Option<&String>) -> Value {
    let fields = row.as_object_mut().expect("账本记录必须是对象");
    for key in ["account_id", "uid", "client_order_id"] {
        fields.remove(key);
    }
    fields.insert("strategy_ids".into(), json!(owner.as_slice()));
    row
}

/// 生成单腿对账字段，按回报中的分组标明回滚，保留失败时的实际成交量。
pub(super) fn execution_leg(leg: &crate::types::LegExecutionResult, rollback: bool) -> Value {
    json!({
        "exchange": leg.exchange, "instrument": leg.instrument,
        "symbol": leg.symbol, "side": leg.side, "success": leg.success,
        "avg_fill_price": leg.avg_fill_price, "filled_qty": leg.filled_qty,
        "is_rollback": rollback || leg.is_rollback, "exchange_order_id": leg.exchange_order_id,
    })
}

/// 按执行顺序返回成交和回滚腿，只保留可展示的市场数据与订单关联信息。
fn execution_record(execution: &ExecutionReport) -> Value {
    let fills = execution.leg_results.iter().map(|leg| execution_leg(leg, false));
    let rollbacks = execution.rollback_results.iter().map(|leg| execution_leg(leg, true));
    let legs: Vec<_> = fills.chain(rollbacks).collect();
    json!({
        "execution_instance_id": execution.execution_instance_id,
        "execution_id": execution.execution_id, "timestamp_ms": execution.timestamp_ms,
        "legs": legs, "status": execution.status, "total_latency_us": execution.total_latency_us,
        "total_fees_usd": execution.total_fees_usd, "realized_pnl_usd": execution.realized_pnl_usd,
    })
}

/// 汇总单策略运行记录，候选保留各腿和判断触发条件所需的数值。
fn strategy_activity(view: InstanceLiveMonitorView) -> Value {
    let executions: Vec<_> = view
        .recent_executions
        .iter()
        .filter(|report| report.execution_instance_id.as_ref() == Some(&view.instance_id))
        .map(execution_record)
        .collect();
    let candidates: Vec<_> = view
        .recent_candidates
        .iter()
        .map(|candidate| {
            json!({
                "legs": candidate.legs, "detected_at_ms": candidate.detected_at_ms,
                "net_edge_bps": candidate.net_edge_bps, "notional_usd": candidate.notional_usd,
            })
        })
        .collect();
    json!({
        "instance_id": view.instance_id, "name": view.name, "stage": view.stage,
        "min_net_spread_bps": view.min_net_spread_bps,
        "recent_executions": executions, "recent_candidates": candidates,
    })
}

/// 同一订单键跨账户出现时取消归属，避免将另一账户的成交归给同一实例。
fn order_records(
    ledger: &ExchangeLedgerSnapshot,
    mut owners: HashMap<OrderKey, Option<String>>,
) -> (Vec<Value>, Vec<Value>) {
    let mut accounts = HashMap::new();
    let orders = ledger.orders.iter().map(|row| {
        let key = (
            row.exchange,
            row.instrument,
            row.symbol.clone(),
            row.order_id.clone(),
        );
        (key, &row.account_id, row)
    });
    let trades = ledger.trades.iter().map(|row| {
        let key = (
            row.exchange,
            row.instrument,
            row.symbol.clone(),
            row.order_id.clone(),
        );
        (key, &row.account_id, row)
    });
    let keys = orders
        .clone()
        .map(|(key, account, _)| (key, account))
        .chain(trades.clone().map(|(key, account, _)| (key, account)));
    for (key, account) in keys {
        if owners.contains_key(&key) && *accounts.entry(key.clone()).or_insert(account) != account {
            owners.remove(&key);
        }
    }
    let owner = |key: &OrderKey| owners.get(key).and_then(Option::as_ref);
    let orders = orders
        .map(|(key, _, row)| ledger_record(json!(row), owner(&key)))
        .collect();
    let trades = trades
        .map(|(key, _, row)| ledger_record(json!(row), owner(&key)))
        .collect();
    (orders, trades)
}

/// 仅提供核对持仓所需的交易所同步状态，避免暴露账户标识和错误详情。
pub(super) fn venue_sync(ledger: &ExchangeLedgerSnapshot, exchanges: &[ExchangeId]) -> Vec<Value> {
    ledger.account_statuses.iter()
        .filter(|status| exchanges.contains(&status.exchange))
        .map(|status| json!({"exchange": status.exchange, "sync_ok": status.sync_ok}))
        .collect()
}

/// 观测台与管理台策略明细接口单次最多克隆的账本订单/成交条数硬上限（彻底消灭 `usize::MAX` 全量克隆 OOM 风险）。
pub const MAX_STRATEGY_RECORDS_LIMIT: usize = 200;
const STRATEGY_RECORDS_CACHE_TTL_MS: i64 = 1_500;

impl ArbitrageEngine {
    /// 按执行编号合并各实例与全局回报，返回脱敏流水和订单归属。
    fn record_activity(
        &self,
        views: &[InstanceLiveMonitorView],
    ) -> (Vec<Value>, HashMap<OrderKey, Option<String>>) {
        let mut reports = HashMap::new();
        for view in views {
            for report in &view.recent_executions {
                reports.insert(report.execution_id, report);
            }
        }
        // 补入没有匹配到运行实例的近期回报，避免旧回报或已删除实例的成交消失。
        let recent = self.telemetry.read().recent_executions.clone();
        for report in &recent {
            reports.insert(report.execution_id, report);
        }
        let owners = execution_owners(reports.values().copied());
        let executions: Vec<_> = reports
            .values()
            .map(|report| execution_record(report))
            .collect();
        (executions, owners)
    }

    /// 按有界上限（`limit <= 200`）与 `1.5s` 版本键缓存组装策略运行及账本归因明细，防止高频轮询触发大对象重复克隆。
    pub fn strategy_records_bounded(&self, requested_limit: Option<usize>) -> std::sync::Arc<Value> {
        let limit = requested_limit
            .unwrap_or(MAX_STRATEGY_RECORDS_LIMIT)
            .clamp(1, MAX_STRATEGY_RECORDS_LIMIT);
        let now_ms = chrono::Utc::now().timestamp_millis();
        let ledger_synced_at_ms = self.exchange_ledger.snapshot(0, 0).last_synced_at_ms;
        let telemetry_rev = {
            let g = self.telemetry.read();
            g.trades_filled
                .wrapping_add(g.trades_rolled_back)
                .wrapping_add(g.opportunities_detected)
        };
        if let Some(cached) = self.strategy_records_cache.read().as_ref() {
            if now_ms.saturating_sub(cached.cached_at_ms) < STRATEGY_RECORDS_CACHE_TTL_MS
                && cached.ledger_synced_at_ms == Some(ledger_synced_at_ms)
                && cached.telemetry_rev == telemetry_rev
                && cached.limit == limit
            {
                return std::sync::Arc::clone(&cached.payload);
            }
        }

        let built = std::sync::Arc::new(self.build_strategy_records_uncached(limit));
        *self.strategy_records_cache.write() = Some(super::StrategyRecordsCacheSlot {
            cached_at_ms: now_ms,
            ledger_synced_at_ms: Some(ledger_synced_at_ms),
            telemetry_rev,
            limit,
            payload: std::sync::Arc::clone(&built),
        });
        built
    }

    fn build_strategy_records_uncached(&self, limit: usize) -> Value {
        let views = self.rule_engine.build_live_monitor_views(
            &self.account_registry,
            &self.fleet.snapshot(self),
            false,
        );
        let (mut executions, owners) = self.record_activity(&views);
        if executions.len() > limit {
            executions.truncate(limit);
        }
        let strategies: Vec<_> = views.into_iter().map(strategy_activity).collect();
        let ledger = self.exchange_ledger.snapshot(limit, limit);
        let positions: Vec<_> = ledger
            .positions
            .iter()
            .take(limit)
            .map(|p| ledger_record(json!(p), None))
            .collect();
        let history: Vec<_> = ledger
            .closed_positions
            .iter()
            .take(limit)
            .map(|p| ledger_record(json!(p), None))
            .collect();
        let (orders, trades) = order_records(&ledger, owners);
        let hedges: Vec<_> = self
            .position_mgr
            .all_positions()
            .iter()
            .take(limit)
            .map(|p| {
                let mut row = json!(p);
                row["strategy_ids"] = json!(p.opening_strategy_ids);
                row
            })
            .collect();
        let mut balances = self.collect_strategy_spot_balances(&ExchangeId::ALL, &[]);
        for balance in &mut balances {
            balance["strategy_ids"] = json!([]);
        }
        json!({
            "ok": true,
            "limit": limit,
            "attribution": "execution",
            "updated_at_ms": chrono::Utc::now().timestamp_millis(),
            "strategies": strategies,
            "positions": positions,
            "hedges": hedges,
            "history": history,
            "orders": orders,
            "trades": trades,
            "balances": balances,
            "executions": executions,
            "account_statuses": venue_sync(&ledger, &ExchangeId::ALL),
            "last_synced_at_ms": ledger.last_synced_at_ms,
        })
    }

    /// 按默认有界上限（200 条）与 1.5s 缓存返回全部策略及账本归因明细。
    pub fn strategy_records(&self) -> Value {
        (*self.strategy_records_bounded(Some(MAX_STRATEGY_RECORDS_LIMIT))).clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 账本没有执行证据时保留未归属，剔除内部标识。
    #[test]
    fn ledger_owner_requires_execution() {
        let record = json!({"account_id":"first", "uid":"internal", "client_order_id":"internal", "trade_id":"1"});
        let row = ledger_record(record.clone(), None);
        assert_eq!(row, json!({"strategy_ids":[], "trade_id":"1"}));
        let owned = ledger_record(record, Some(&"actual".to_string()));
        assert_eq!(owned, json!({"strategy_ids":["actual"], "trade_id":"1"}));
    }

    /// 回滚单也按真实执行实例关联。不同账户使用相同订单号时保留未归属。
    #[test]
    fn rollback_order_requires_unique_account_and_owner() {
        let mut report: ExecutionReport = serde_json::from_value(json!({
            "execution_id": uuid::Uuid::new_v4(), "opportunity_id": uuid::Uuid::new_v4(),
            "strategy": "funding_rate", "summary": "", "status": "rolled_back", "notional_usd": "1",
            "expected_profit_usd": "0", "realized_pnl_usd": "0", "total_fees_usd": "0",
            "leg_results": [], "total_latency_us": 1, "timestamp_ms": 1, "notes": "",
            "rollback_results": [{
                "leg_index": 0, "exchange": "binance", "symbol": "OP/USDT", "instrument": "perp",
                "side": "sell", "requested_qty": "1", "filled_qty": "1", "avg_fill_price": "1",
                "fee_usd": "0", "success": true, "is_rollback": true, "exchange_order_id": "42", "latency_us": 1
            }]
        })).unwrap();
        assert!(report.execution_instance_id.is_none());
        report.execution_instance_id = Some("carry".into());
        let trade = |account: &str| {
            serde_json::from_value(json!({
            "uid": "internal", "account_id": account, "exchange": "binance", "symbol": "OP/USDT",
            "instrument": "perp", "trade_id": "1", "order_id": "42", "side": "sell", "role": "taker",
            "price": "1", "qty": "1", "quote_qty_usd": "1", "fee": "0", "fee_asset": "USDT",
            "realized_pnl_usd": "0", "timestamp_ms": 1
        })).unwrap()
        };
        let mut ledger = ExchangeLedgerSnapshot::default();
        ledger.trades.push(trade("first"));
        let owners = execution_owners([&report].into_iter());
        let (_, trades) = order_records(&ledger, owners.clone());
        assert_eq!(trades[0]["strategy_ids"], json!(["carry"]));
        let mut conflict = report.clone();
        conflict.execution_instance_id = Some("other".into());
        let (_, ambiguous) =
            order_records(&ledger, execution_owners([&report, &conflict].into_iter()));
        assert_eq!(ambiguous[0]["strategy_ids"], json!([]));
        ledger.trades.push(trade("second"));
        let (_, trades) = order_records(&ledger, owners);
        assert!(trades.iter().all(|row| row["strategy_ids"] == json!([])));
    }
}
