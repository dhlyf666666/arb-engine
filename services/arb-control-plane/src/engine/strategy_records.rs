use super::{
    ArbitrageEngine, ExchangeId, ExecutionReport, InstanceLiveMonitorView, StrategyInstance,
};
use crate::types::{ExchangeLedgerSnapshot, InstrumentType};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// 热路径内存归因成交滑窗硬上限（未平仓闭环关联成交 100% 保留 + 最近 4,096 笔历史成交热缓存）。
pub const HOT_ATTRIBUTION_EXECUTIONS_CAP: usize = 4_096;

/// 预构建的订单策略归属映射与市场成交归因索引二元组。
pub(super) type AttributedOwnersAndFills = (
    HashMap<OrderKey, Option<String>>,
    HashMap<MarketAccountKey, Vec<(i64, String)>>,
);

/// 按账本同步时间戳、成交修订号与未平仓数量缓存的实仓市场成交归因槽位，避免单轮 RCU 快照对多套策略重复构建归因索引。
#[derive(Clone)]
pub(super) struct AttributedMarketCacheSlot {
    pub(super) ledger_synced_at_ms: i64,
    pub(super) ledger_trades_count: usize,
    pub(super) telemetry_rev: u64,
    pub(super) open_positions_count: usize,
    pub(super) instances_count: usize,
    pub(super) market_fills: Arc<HashMap<MarketAccountKey, Vec<(i64, String)>>>,
}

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
pub(super) type OrderKey = (ExchangeId, InstrumentType, String, String);

/// 根据实际回报建立委托与成交的归属索引，包含回滚订单。
pub(super) fn execution_owners<'a>(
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

/// 生成单腿对账字段，按回报中的分组标明回滚，保留失败时的实际成交量与手续费/耗时。
pub(super) fn execution_leg(leg: &crate::types::LegExecutionResult, rollback: bool) -> Value {
    json!({
        "exchange": leg.exchange,
        "instrument": leg.instrument,
        "symbol": leg.symbol,
        "side": leg.side,
        "success": leg.success,
        "requested_qty": leg.requested_qty,
        "avg_fill_price": leg.avg_fill_price,
        "filled_qty": leg.filled_qty,
        "fee_usd": leg.fee_usd,
        "latency_us": leg.latency_us,
        "is_rollback": rollback || leg.is_rollback,
        "exchange_order_id": leg.exchange_order_id,
    })
}

/// 按执行顺序返回成交和回滚腿，保留完整展示摘要、名义金额与订单关联信息。
fn execution_record(execution: &ExecutionReport) -> Value {
    let fills = execution.leg_results.iter().map(|leg| execution_leg(leg, false));
    let rollbacks = execution.rollback_results.iter().map(|leg| execution_leg(leg, true));
    let legs: Vec<_> = fills.chain(rollbacks).collect();
    json!({
        "execution_instance_id": execution.execution_instance_id,
        "execution_id": execution.execution_id,
        "timestamp_ms": execution.timestamp_ms,
        "strategy": execution.strategy,
        "summary": execution.summary,
        "notional_usd": execution.notional_usd,
        "round_trip_id": execution.round_trip_id,
        "execution_role": execution.execution_role,
        "cost_model_version": execution.cost_model_version,
        "calibrated_ev_usd": execution.calibrated_ev_usd,
        "legs": legs,
        "status": execution.status,
        "total_latency_us": execution.total_latency_us,
        "total_fees_usd": execution.total_fees_usd,
        "realized_pnl_usd": execution.realized_pnl_usd,
    })
}

/// 汇总单策略运行记录，候选完整保留标识、路由、摘要、毛/净差价与各腿行情。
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
                "id": candidate.id,
                "strategy": candidate.strategy,
                "algorithm": candidate.algorithm,
                "route_key": candidate.route_key,
                "summary": candidate.summary,
                "legs": candidate.legs,
                "detected_at_ms": candidate.detected_at_ms,
                "raw_spread_bps": candidate.raw_spread_bps,
                "estimated_cost_bps": candidate.estimated_cost_bps,
                "factor_score_bps": candidate.factor_score_bps,
                "edge_estimate": candidate.edge_estimate,
                "notional_usd": candidate.notional_usd,
                "calibrated_ev_usd": candidate.calibrated_ev_usd(),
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
pub(super) fn disambiguate_order_owners(
    ledger: &ExchangeLedgerSnapshot,
    mut owners: HashMap<OrderKey, Option<String>>,
) -> HashMap<OrderKey, Option<String>> {
    let mut accounts = HashMap::new();
    let order_keys = ledger.orders.iter().map(|row| {
        (
            (row.exchange, row.instrument, row.symbol.clone(), row.order_id.clone()),
            &row.account_id,
        )
    });
    let trade_keys = ledger.trades.iter().map(|row| {
        (
            (row.exchange, row.instrument, row.symbol.clone(), row.order_id.clone()),
            &row.account_id,
        )
    });
    for (key, account) in order_keys.chain(trade_keys) {
        if owners.contains_key(&key) && *accounts.entry(key.clone()).or_insert(account) != account {
            owners.remove(&key);
        }
    }
    owners
}

/// 同一订单键跨账户出现时取消归属，避免将另一账户的成交归给同一实例。
fn order_records(
    ledger: &ExchangeLedgerSnapshot,
    owners: HashMap<OrderKey, Option<String>>,
) -> (Vec<Value>, Vec<Value>) {
    let disambiguated = disambiguate_order_owners(ledger, owners);
    let owner = |key: &OrderKey| disambiguated.get(key).and_then(Option::as_ref);
    let orders = ledger
        .orders
        .iter()
        .map(|row| {
            let key = (row.exchange, row.instrument, row.symbol.clone(), row.order_id.clone());
            ledger_record(json!(row), owner(&key))
        })
        .collect();
    let trades = ledger
        .trades
        .iter()
        .map(|row| {
            let key = (row.exchange, row.instrument, row.symbol.clone(), row.order_id.clone());
            ledger_record(json!(row), owner(&key))
        })
        .collect();
    (orders, trades)
}

/// 按 `(account_id, exchange, instrument, uppercase_symbol)` 索引同账户已核验成交归属，供单腿永续实仓与历史平仓精准归因。
pub(super) type MarketAccountKey = (String, ExchangeId, InstrumentType, String);

pub(super) fn collect_attributed_market_fills(
    ledger: &ExchangeLedgerSnapshot,
    owners: &HashMap<OrderKey, Option<String>>,
) -> HashMap<MarketAccountKey, Vec<(i64, String)>> {
    let mut fills: HashMap<MarketAccountKey, Vec<(i64, String)>> = HashMap::new();
    for tr in &ledger.trades {
        let key = (tr.exchange, tr.instrument, tr.symbol.clone(), tr.order_id.clone());
        let Some(owner_id) = owners.get(&key).and_then(Option::as_ref) else {
            continue;
        };
        let mkey = (
            tr.account_id.clone(),
            tr.exchange,
            tr.instrument,
            tr.symbol.trim().to_uppercase(),
        );
        fills.entry(mkey).or_default().push((tr.timestamp_ms, owner_id.clone()));
    }
    for list in fills.values_mut() {
        list.sort_by_key(|(ts, _)| *ts);
    }
    fills
}

/// 为当前活跃永续实仓推断唯一归属策略：仅采信同账户最新已核验成交归属，冲突或无证据时返回 `None`。
pub(super) fn resolve_open_position_owner(
    account_id: &str,
    exchange: ExchangeId,
    instrument: InstrumentType,
    symbol: &str,
    market_fills: &HashMap<MarketAccountKey, Vec<(i64, String)>>,
) -> Option<String> {
    let sym_up = symbol.trim().to_uppercase();
    let mkey = (account_id.to_string(), exchange, instrument, sym_up);
    let list = market_fills.get(&mkey)?;
    let (latest_ts, latest_owner) = list.last()?;
    let conflict = list
        .iter()
        .any(|(ts, id)| ts == latest_ts && id != latest_owner);
    (!conflict).then(|| latest_owner.clone())
}

/// 为历史平仓归档记录推断归属策略：精确生命周期已知时仅采信窗口内唯一策略成交，多策略冲突或窗口外无证据时 Fail-Closed 返回 `None`。
pub(super) fn resolve_closed_position_owner(
    account_id: &str,
    exchange: ExchangeId,
    instrument: InstrumentType,
    symbol: &str,
    opened_at_ms: i64,
    closed_at_ms: i64,
    market_fills: &HashMap<MarketAccountKey, Vec<(i64, String)>>,
) -> Option<String> {
    let mkey = (
        account_id.to_string(),
        exchange,
        instrument,
        symbol.trim().to_uppercase(),
    );
    let list = market_fills.get(&mkey)?;
    let window_start = if opened_at_ms > 0 {
        opened_at_ms.saturating_sub(60_000)
    } else {
        closed_at_ms.saturating_sub(6 * 3_600_000)
    };
    let window_end = closed_at_ms.saturating_add(60_000);
    let mut in_window: Vec<&str> = list
        .iter()
        .filter(|(ts, _)| *ts >= window_start && *ts <= window_end)
        .map(|(_, id)| id.as_str())
        .collect();
    in_window.sort_unstable();
    in_window.dedup();
    if in_window.len() == 1 {
        return Some(in_window[0].to_string());
    }
    if !in_window.is_empty() || opened_at_ms > 0 {
        return None;
    }
    let (latest_ts, latest_owner) = list.iter().rev().find(|(ts, _)| *ts <= window_end)?;
    let conflict = list
        .iter()
        .any(|(ts, id)| ts == latest_ts && id != latest_owner);
    (!conflict).then(|| latest_owner.clone())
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
    /// 读取或增量刷新单次共享的市场成交归因索引（单轮 RCU 快照内全部实盘策略 `O(1)` 共享同一 `Arc`）。
    pub(super) fn cached_attributed_market_fills(
        &self,
    ) -> Arc<HashMap<MarketAccountKey, Vec<(i64, String)>>> {
        let pos_ev = self.exchange_ledger.position_evidence();
        let telemetry_rev = {
            let tel = self.telemetry.read();
            tel.trades_filled.wrapping_add(tel.trades_rolled_back)
        };
        let open_positions_count = self.position_mgr.open_count();
        let instances_count = self.rule_engine.list_instances().len();

        if let Some(slot) = self.attributed_market_cache.read().as_ref() {
            if slot.ledger_synced_at_ms == pos_ev.last_synced_at_ms
                && slot.ledger_trades_count == pos_ev.total_trades_count
                && slot.telemetry_rev == telemetry_rev
                && slot.open_positions_count == open_positions_count
                && slot.instances_count == instances_count
            {
                return Arc::clone(&slot.market_fills);
            }
        }

        let ledger = self.exchange_ledger.snapshot(
            crate::execution::exchange_ledger::REST_LEDGER_ORDERS_CAP,
            crate::execution::exchange_ledger::REST_LEDGER_TRADES_CAP,
        );
        let views = self.rule_engine.build_live_monitor_views(
            &self.account_registry,
            &self.fleet.snapshot(self),
            false,
        );
        let (_, fills) = self.build_attributed_owners_and_fills(&ledger, &views);
        let arc_fills = Arc::new(fills);
        *self.attributed_market_cache.write() = Some(AttributedMarketCacheSlot {
            ledger_synced_at_ms: ledger.last_synced_at_ms,
            ledger_trades_count: ledger.total_trades_count,
            telemetry_rev,
            open_positions_count,
            instances_count,
            market_fills: Arc::clone(&arc_fills),
        });
        arc_fills
    }

    /// 合并运行态视图、全局遥测环形缓冲与规范闭环账本中的有界热窗口成交回报（活跃未闭合闭环 100% 驻留 + 最近 4,096 条历史），按执行编号去重并按时间倒序排列。
    pub(super) fn collect_all_known_executions(
        &self,
        views: &[InstanceLiveMonitorView],
    ) -> Vec<ExecutionReport> {
        let mut reports: HashMap<uuid::Uuid, ExecutionReport> = HashMap::new();
        for view in views {
            for report in &view.recent_executions {
                reports.insert(report.execution_id, report.clone());
            }
        }
        for report in self.telemetry.read().recent_executions.iter() {
            reports.insert(report.execution_id, report.clone());
        }

        let rt_ledger = self.rule_engine.round_trip_ledger();
        let active_rt_ids: HashSet<uuid::Uuid> = rt_ledger
            .list_round_trips()
            .into_iter()
            .filter(|rt| rt.status != arb_ledger::RoundTripStatus::Closed)
            .map(|rt| rt.round_trip_id)
            .collect();
        let mut pinned_exec_ids: HashSet<uuid::Uuid> = HashSet::new();
        if !active_rt_ids.is_empty() {
            for link in rt_ledger.list_execution_links() {
                if active_rt_ids.contains(&link.round_trip_id) {
                    pinned_exec_ids.insert(link.execution_id);
                }
            }
        }

        let mut ledger_execs = rt_ledger.list_executions();
        if ledger_execs.len() > HOT_ATTRIBUTION_EXECUTIONS_CAP {
            ledger_execs.sort_by(|a, b| {
                b.timestamp_ms
                    .cmp(&a.timestamp_ms)
                    .then_with(|| a.execution_id.cmp(&b.execution_id))
            });
            for (idx, report) in ledger_execs.into_iter().enumerate() {
                if idx < HOT_ATTRIBUTION_EXECUTIONS_CAP
                    || pinned_exec_ids.contains(&report.execution_id)
                {
                    reports.insert(report.execution_id, report);
                }
            }
        } else {
            for report in ledger_execs {
                reports.insert(report.execution_id, report);
            }
        }

        let mut list: Vec<ExecutionReport> = reports.into_values().collect();
        list.sort_by(|a, b| {
            b.timestamp_ms
                .cmp(&a.timestamp_ms)
                .then_with(|| a.execution_id.cmp(&b.execution_id))
        });
        list
    }

    /// 按执行编号合并各实例、全局回报及规范闭环账本回报，返回脱敏流水和订单归属。
    pub(super) fn record_activity(
        &self,
        views: &[InstanceLiveMonitorView],
    ) -> (Vec<Value>, HashMap<OrderKey, Option<String>>) {
        let all_reports = self.collect_all_known_executions(views);
        let owners = execution_owners(all_reports.iter());
        let executions: Vec<_> = all_reports.iter().map(execution_record).collect();
        (executions, owners)
    }

    /// 基于全量持久化成交回报、交易所已核验成交及唯一归属对冲头寸，统一构建订单归属与市场成交归因索引。
    pub(super) fn build_attributed_owners_and_fills(
        &self,
        ledger: &ExchangeLedgerSnapshot,
        views: &[InstanceLiveMonitorView],
    ) -> AttributedOwnersAndFills {
        let all_reports = self.collect_all_known_executions(views);
        let raw_owners = execution_owners(all_reports.iter());
        let disambiguated_owners = disambiguate_order_owners(ledger, raw_owners);
        let mut fills = collect_attributed_market_fills(ledger, &disambiguated_owners);

        // 预先收集交易所内出现的唯一已知账户，用于在腿级 `account_id` 缺失时安全解析归属账户。
        let mut known_accounts_by_ex: HashMap<ExchangeId, HashSet<String>> = HashMap::new();
        for p in &ledger.positions {
            if !p.account_id.trim().is_empty() {
                known_accounts_by_ex
                    .entry(p.exchange)
                    .or_default()
                    .insert(p.account_id.clone());
            }
        }
        for cp in &ledger.closed_positions {
            if !cp.account_id.trim().is_empty() {
                known_accounts_by_ex
                    .entry(cp.exchange)
                    .or_default()
                    .insert(cp.account_id.clone());
            }
        }
        for st in &ledger.account_statuses {
            if !st.account_id.trim().is_empty() {
                known_accounts_by_ex
                    .entry(st.exchange)
                    .or_default()
                    .insert(st.account_id.clone());
            }
        }

        let instances_by_id: HashMap<String, StrategyInstance> = self
            .unified_instances()
            .into_iter()
            .map(|inst| (inst.instance_id.clone(), inst))
            .collect();

        for report in &all_reports {
            if report.status == crate::types::ExecutionStatus::RejectedByRisk {
                continue;
            }
            let Some(owner_id) = report
                .execution_instance_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            for leg in report.leg_results.iter().chain(&report.rollback_results) {
                if !leg.success || leg.filled_qty <= rust_decimal::Decimal::ZERO {
                    continue;
                }
                let mut acc_ids: Vec<String> = Vec::new();
                if let Some(leg_acc) = leg.account_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    acc_ids.push(leg_acc.to_string());
                } else if let Some(inst) = instances_by_id.get(owner_id) {
                    for aid in &inst.account_ids {
                        if self
                            .account_registry
                            .get(aid)
                            .is_some_and(|acc| acc.exchange == leg.exchange)
                        {
                            acc_ids.push(aid.clone());
                        }
                    }
                    if acc_ids.is_empty() {
                        if let Some(set) = known_accounts_by_ex.get(&leg.exchange) {
                            if set.len() == 1 {
                                acc_ids.extend(set.iter().cloned());
                            }
                        }
                    }
                } else if let Some(set) = known_accounts_by_ex.get(&leg.exchange) {
                    if set.len() == 1 {
                        acc_ids.extend(set.iter().cloned());
                    }
                }
                let sym_up = leg.symbol.trim().to_uppercase();
                for acc_id in acc_ids {
                    let mkey = (acc_id, leg.exchange, leg.instrument, sym_up.clone());
                    fills
                        .entry(mkey)
                        .or_default()
                        .push((report.timestamp_ms, owner_id.to_string()));
                }
            }
        }

        // 将唯一归属策略的对冲头寸永续腿并入归因索引，保证持久化对冲仓与其永续腿归属一致。
        for hp in self.position_mgr.all_positions() {
            if hp.opening_strategy_ids.len() != 1 {
                continue;
            }
            let owner_id = &hp.opening_strategy_ids[0];
            let sym_up = hp.symbol.trim().to_uppercase();
            if let Some(acc_id) = hp.scoped_accounts.get(&hp.short_venue()) {
                if !acc_id.trim().is_empty() {
                    let mkey = (
                        acc_id.clone(),
                        hp.short_venue(),
                        InstrumentType::Perp,
                        sym_up.clone(),
                    );
                    fills
                        .entry(mkey)
                        .or_default()
                        .push((hp.opened_at_ms, owner_id.clone()));
                }
            }
            if hp.long_instrument == InstrumentType::Perp {
                if let Some(acc_id) = hp.scoped_accounts.get(&hp.exchange) {
                    if !acc_id.trim().is_empty() {
                        let mkey = (
                            acc_id.clone(),
                            hp.exchange,
                            InstrumentType::Perp,
                            sym_up.clone(),
                        );
                        fills
                            .entry(mkey)
                            .or_default()
                            .push((hp.opened_at_ms, owner_id.clone()));
                    }
                }
            }
        }

        for list in fills.values_mut() {
            list.sort();
            list.dedup();
        }
        (disambiguated_owners, fills)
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
                .wrapping_add(self.kline_trials.revision())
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
        let (mut executions, _) = self.record_activity(&views);
        if executions.len() > limit {
            executions.truncate(limit);
        }
        let ledger = self.exchange_ledger.snapshot(limit, limit);
        let (disambiguated_owners, market_fills) =
            self.build_attributed_owners_and_fills(&ledger, &views);
        let strategies: Vec<_> = views.into_iter().map(strategy_activity).collect();
        let positions: Vec<_> = ledger
            .positions
            .iter()
            .take(limit)
            .map(|p| {
                let owner = resolve_open_position_owner(
                    &p.account_id,
                    p.exchange,
                    p.instrument,
                    &p.symbol,
                    &market_fills,
                );
                ledger_record(json!(p), owner.as_ref())
            })
            .collect();
        let history: Vec<_> = ledger
            .closed_positions
            .iter()
            .take(limit)
            .map(|p| {
                let owner = resolve_closed_position_owner(
                    &p.account_id,
                    p.exchange,
                    p.instrument,
                    &p.symbol,
                    p.opened_at_ms,
                    p.closed_at_ms,
                    &market_fills,
                );
                ledger_record(json!(p), owner.as_ref())
            })
            .collect();
        let (orders, trades) = order_records(&ledger, disambiguated_owners);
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

    /// 面向只读观测台（`arb-desk-api`）返回彻底剥离 `account_id`、`scoped_accounts`、链上 `0x...` 地址、自定义子账户名及内部 `instance_id` 线索的脱敏策略记录明细。
    pub fn desk_strategy_records_bounded(&self, requested_limit: Option<usize>) -> Value {
        let known_account_ids = crate::web::desk_read_model::collect_engine_known_account_ids(self);
        let mut root = (*self.strategy_records_bounded(requested_limit)).clone();
        sanitize_strategy_records_value_for_desk(&mut root, &known_account_ids);
        root
    }
}

/// 递归清洗策略归因明细 JSON，物理删除一切子账户标识、平仓委托原件与钱包地址，并对实例 ID、自定义子账户名、外部订单号及链上地址执行单向 HMAC 脱敏。
fn sanitize_strategy_records_value_for_desk(val: &mut Value, known_account_ids: &[String]) {
    match val {
        Value::Object(map) => {
            for forbidden_key in [
                "account_id",
                "account_ids",
                "primary_account_id",
                "target_account_ids",
                "claimed_accounts",
                "scoped_accounts",
                "pending_exit_legs",
                "user_wallet_address",
                "account_label",
                "candidate",
                "kline_live_seal",
                "shared_account_id",
            ] {
                map.remove(forbidden_key);
            }
            for (k, v) in map.iter_mut() {
                match k.as_str() {
                    "instance_id"
                    | "execution_instance_id"
                    | "owner_instance_id"
                    | "source_paper_strategy_id"
                    | "promoted_live_instance_id" => {
                        if let Some(s) = v.as_str() {
                            *v = Value::String(
                                crate::web::desk_read_model::scrub_desk_instance_id_with_accounts(
                                    s,
                                    known_account_ids,
                                ),
                            );
                        }
                    }
                    "strategy_ids" | "opening_strategy_ids" => {
                        if let Some(arr) = v.as_array_mut() {
                            for item in arr {
                                if let Some(s) = item.as_str() {
                                    *item = Value::String(
                                        crate::web::desk_read_model::scrub_desk_instance_id_with_accounts(
                                            s,
                                            known_account_ids,
                                        ),
                                    );
                                }
                            }
                        }
                    }
                    "order_id" | "exchange_order_id" => {
                        if let Some(s) = v.as_str().filter(|s| !s.trim().is_empty()) {
                            *v = Value::String(arb_types::anonymize_desk_uid("oid", s));
                        }
                    }
                    "trade_id" => {
                        if let Some(s) = v.as_str().filter(|s| !s.trim().is_empty()) {
                            *v = Value::String(arb_types::anonymize_desk_uid("tid", s));
                        }
                    }
                    "client_order_id" => {
                        if let Some(s) = v.as_str().filter(|s| !s.trim().is_empty()) {
                            *v = Value::String(arb_types::anonymize_desk_uid("cid", s));
                        }
                    }
                    _ => sanitize_strategy_records_value_for_desk(v, known_account_ids),
                }
            }
        }
        Value::Array(arr) => {
            for item in arr {
                sanitize_strategy_records_value_for_desk(item, known_account_ids);
            }
        }
        Value::String(s) => {
            let scrubbed =
                crate::web::desk_read_model::scrub_text_with_account_ids(s, known_account_ids);
            if scrubbed != *s {
                *s = scrubbed;
            }
        }
        _ => {}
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
        let exec_id = uuid::Uuid::new_v4();
        let mut report: ExecutionReport = serde_json::from_value(json!({
            "schema_version": arb_types::CURRENT_SCHEMA_VERSION,
            "execution_id": exec_id,
            "opportunity_id": uuid::Uuid::new_v4(),
            "round_trip_id": exec_id,
            "execution_role": "rollback",
            "strategy": "funding_rate",
            "summary": "",
            "status": "rolled_back",
            "notional_usd": "1",
            "realized_pnl_usd": "0",
            "total_fees_usd": "0",
            "leg_results": [],
            "total_latency_us": 1,
            "timestamp_ms": 1,
            "notes": "",
            "rollback_results": [{
                "leg_index": 0,
                "exchange": "binance",
                "symbol": "OP/USDT",
                "instrument": "perp",
                "side": "sell",
                "requested_qty": "1",
                "filled_qty": "1",
                "avg_fill_price": "1",
                "fee_usd": "0",
                "fee_in_base_qty": "0",
                "authoritative_fee_usd": null,
                "quote_to_usd_fx": "1",
                "success": true,
                "is_rollback": true,
                "exchange_order_id": "42",
                "account_id": null,
                "certainty": "confirmed",
                "error": null,
                "latency_us": 1
            }]
        }))
        .unwrap();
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

    /// 核验单腿永续实仓与历史平仓按同账户已核验成交归属，不串用其他账户，且执行/候选摘要字段完整保留。
    #[test]
    fn single_leg_position_attribution_and_rich_records_preserve_fields() {
        let exec_id = uuid::Uuid::new_v4();
        let report: ExecutionReport = serde_json::from_value(json!({
            "schema_version": arb_types::CURRENT_SCHEMA_VERSION,
            "execution_id": exec_id,
            "execution_instance_id": "live-bb-fade",
            "opportunity_id": uuid::Uuid::new_v4(),
            "round_trip_id": exec_id,
            "execution_role": "entry",
            "strategy": "dislocation",
            "summary": "[通道极值接针] ARB/USDT Buy Hyperliquid",
            "status": "filled",
            "notional_usd": "25.00",
            "calibrated_ev_usd": "0.05",
            "realized_pnl_usd": "-0.01",
            "total_fees_usd": "0.01",
            "leg_results": [{
                "leg_index": 0,
                "exchange": "hyperliquid",
                "symbol": "ARB/USDT",
                "instrument": "perp",
                "side": "buy",
                "requested_qty": "80",
                "filled_qty": "80",
                "avg_fill_price": "0.3125",
                "fee_usd": "0.01",
                "fee_in_base_qty": "0",
                "authoritative_fee_usd": null,
                "quote_to_usd_fx": "1",
                "success": true,
                "is_rollback": false,
                "exchange_order_id": "hl-99",
                "account_id": null,
                "certainty": "confirmed",
                "error": null,
                "latency_us": 420
            }],
            "rollback_results": [],
            "total_latency_us": 420,
            "timestamp_ms": 1_760_000_010_000_i64,
            "notes": ""
        }))
        .unwrap();
        let exec_json = execution_record(&report);
        assert_eq!(exec_json["summary"], "[通道极值接针] ARB/USDT Buy Hyperliquid");
        assert_eq!(exec_json["notional_usd"], "25.00");
        assert_eq!(exec_json["legs"][0]["fee_usd"], "0.01");

        let mut ledger = ExchangeLedgerSnapshot::default();
        ledger.trades.push(
            serde_json::from_value(json!({
                "uid": "t1", "account_id": "hl-main", "exchange": "hyperliquid", "symbol": "ARB/USDT",
                "instrument": "perp", "trade_id": "t1", "order_id": "hl-99", "side": "buy", "role": "maker",
                "price": "0.3125", "qty": "80", "quote_qty_usd": "25", "fee": "0.00375", "fee_asset": "USDC",
                "realized_pnl_usd": "0", "timestamp_ms": 1_760_000_010_000_i64
            }))
            .unwrap(),
        );
        let owners = disambiguate_order_owners(&ledger, execution_owners([&report].into_iter()));
        let fills = collect_attributed_market_fills(&ledger, &owners);
        assert_eq!(
            resolve_open_position_owner("hl-main", ExchangeId::Hyperliquid, InstrumentType::Perp, "ARB/USDT", &fills),
            Some("live-bb-fade".to_string())
        );
        assert_eq!(
            resolve_open_position_owner("other-acc", ExchangeId::Hyperliquid, InstrumentType::Perp, "ARB/USDT", &fills),
            None
        );
        assert_eq!(
            resolve_closed_position_owner(
                "hl-main",
                ExchangeId::Hyperliquid,
                InstrumentType::Perp,
                "ARB/USDT",
                1_760_000_005_000_i64,
                1_760_000_050_000_i64,
                &fills
            ),
            Some("live-bb-fade".to_string())
        );
    }
}
