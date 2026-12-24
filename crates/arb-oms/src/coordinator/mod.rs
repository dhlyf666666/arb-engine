//! 多腿套利确定性执行协调器：统一编排单调 `OrderFsmRegistry`、本地 `ExecutionCrashWal` 发前强落盘、并发双腿吃单、被动 Maker 增量对冲、三角套利序列执行、超时未知单幂等对账与有界 `±150 bps` `IocLimit` 残差配平。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::catalog::InstrumentCatalog;
use crate::config::{ExecutionMode, ExchangesConfig, SystemConfig};
use crate::execution::live::CredentialVault;
use crate::execution::portfolio::PortfolioInflightReservationGuard;
use crate::execution::ExchangeExecutor;
use crate::market::rtt_prober::ExchangeRttProber;
use crate::market::store::MarketStore;
use crate::oms::OmsAccountingEngine;
use crate::order_fsm::{OrderFsmRegistry, OrderFsmUpdateInput, OrderLifecycleState};
use crate::persistence::ConfigManager;
use crate::positions::{DegradedOrphanLegRegistration, PositionManager};
use crate::risk::{InflightLegsGuard, RiskEngine, DEFAULT_ACCOUNT_SCOPE};
use crate::types::{
    AlgorithmId, ArbitrageOpportunity, ExchangeId, ExecutionReport, ExecutionStatus,
    InstrumentType, LegExecutionResult, MakerOrderProgress, OrderDeliveryCertainty, OrderRequest,
    OrderType, PlannedLeg, Side, StrategyKind,
};
use crate::wal::{ExecutionCrashWal, InFlightDualLegWalRecord, WalIntentPhase};

const PAPER_MAKER_MAX_REST_MS: u64 = 1_100;
const LIVE_MAKER_BASE_MAX_REST_MS: u64 = 2_800;
const LIVE_MAKER_REST_JITTER_SPAN_MS: u64 = 700;
const LIVE_MAKER_MIN_SOFT_CANCEL_REST_MS: u64 = 1_500;
/// 本地内存锚定盘毒性跳变检查步长（25ms 纯内存零网络 I/O）。
const MAKER_GUARD_POLL_MS: u64 = 25;
/// 被动挂单驻留期间 REST 主动查单的最小间隔（`>= 250ms`，彻底根除 60ms REST 轮询风暴与 IP 权重争抢）。
const MIN_MAKER_REST_POLL_INTERVAL_MS: u64 = 250;
const MAKER_CANCEL_FLOOR_NET_BPS: Decimal = dec!(-0.5);
const LIVE_MAKER_EMERGENCY_TOXIC_FLOOR_BPS: Decimal = dec!(-3.0);
const TAKER_IOC_SLIPPAGE_CAP_BPS: Decimal = dec!(25.0);
const HIGH_RTT_EXTRA_IOC_SLIPPAGE_MAX_BPS: Decimal = dec!(25.0);
const HIGH_RTT_ADAPTIVE_THRESHOLD_MS: u64 = 120;
const MAX_RTT_CANCEL_LEAD_CUSHION_BPS: Decimal = dec!(2.5);
const HIGH_LATENCY_ASYMMETRY_THRESHOLD_MS: u64 = 80;
const MAX_RTT_LEAD_STAGGER_MS: u64 = 250;
/// 紧急回滚、残差削平与被套对冲的有界 `IocLimit` 最大滑点保护领口（`±150 bps`，严禁发射无上限裸 `Market` 单砸穿空盘口）。
pub const EMERGENCY_COLLAR_SLIPPAGE_BPS: Decimal = dec!(150.0);
/// 薄盘口紧急回滚与残差中性化有界阶梯递进价格保护带（最多 3 轮 IOC 扫单：`±50 -> ±100 -> ±150 bps`）。
pub const EMERGENCY_STEPPED_COLLAR_SCHEDULE_BPS: [Decimal; 3] =
    [dec!(50.0), dec!(100.0), dec!(150.0)];
/// 超时/网关 5xx 状态未知订单发起幂等反查的阶梯退避间隔（毫秒，首轮强制 `>= 80ms` 规避读写分离从库延迟）。
const AMBIGUOUS_RECONCILE_BACKOFF_MS: [u64; 4] = [85, 160, 300, 500];
/// 触发双腿非对称部分成交残差自动配平的最小绝对数量差阈值。
const RESIDUAL_DELTA_TOLERANCE_QTY: Decimal = dec!(0.000001);
/// 交易所配平单最低名义金额安全门槛（低于此门槛或低于交易所 `min_notional_usd` 的亚步长残差绝不发单触发误熔断）。
const MIN_EXCHANGE_TRIM_NOTIONAL_USD: Decimal = dec!(5.5);

/// 单次套利执行周期共享上下文（收敛方法入参 `<= 5` 个）。
pub(super) struct ExecCycleContext<'a> {
    opp: &'a ArbitrageOpportunity,
    instance_id: Option<&'a str>,
    exec_id: Uuid,
    now_ms: i64,
    start: Instant,
}

impl<'a> ExecCycleContext<'a> {
    pub(super) fn new(opp: &'a ArbitrageOpportunity, instance_id: Option<&'a str>) -> Self {
        Self {
            opp,
            instance_id: instance_id.filter(|s| !s.is_empty() && *s != "unleased"),
            exec_id: Uuid::new_v4(),
            now_ms: Utc::now().timestamp_millis(),
            start: Instant::now(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn report(
        &self,
        status: ExecutionStatus,
        notional_usd: Decimal,
        realized_pnl_usd: Decimal,
        total_fees_usd: Decimal,
        leg_results: Vec<LegExecutionResult>,
        rollback_results: Vec<LegExecutionResult>,
        notes: impl Into<String>,
    ) -> ExecutionReport {
        let execution_role = if self.opp.is_reduce_only_exit() {
            crate::types::ExecutionRole::Exit
        } else if matches!(
            status,
            ExecutionStatus::RolledBack | ExecutionStatus::RollbackFailed
        ) {
            crate::types::ExecutionRole::Rollback
        } else if self.opp.resolved_algorithm().position_lifecycle()
            == crate::types::PositionLifecycle::None
        {
            crate::types::ExecutionRole::Atomic
        } else {
            crate::types::ExecutionRole::Entry
        };
        ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: self.exec_id,
            execution_instance_id: self.instance_id.map(str::to_string),
            opportunity_id: self.opp.id,
            round_trip_id: self.exec_id,
            execution_role,
            cost_model_version: self
                .opp
                .edge_estimate
                .as_ref()
                .map(|e| e.cost_model_version.clone()),
            strategy: self.opp.strategy,
            summary: self.opp.summary.clone(),
            status,
            notional_usd,
            calibrated_ev_usd: self.opp.calibrated_ev_usd(),
            realized_pnl_usd: realized_pnl_usd.round_dp(4),
            total_fees_usd: total_fees_usd.round_dp(4),
            leg_results,
            rollback_results,
            total_latency_us: self.start.elapsed().as_micros() as u64,
            timestamp_ms: self.now_ms,
            notes: notes.into(),
        }
    }
}

/// 全 OMS 唯一微观结构采集入口（入场与平仓同源 SSOT）：在发单前采集实时 BBO 与多档 L2 深度 VWAP。
pub(crate) fn capture_pre_dispatch_microstructure_from_store(
    store: &MarketStore,
    req: &OrderRequest,
) -> Option<arb_types::LegExecutionMicrostructure> {
    let book = store.get_book(req.exchange, &req.symbol, req.instrument)?;
    let decision_best_bid = book.best_bid()?.price;
    let decision_best_ask = book.best_ask()?.price;
    if decision_best_bid <= Decimal::ZERO || decision_best_ask < decision_best_bid {
        return None;
    }
    let book_vwap_price = match req.order_type {
        OrderType::PostOnly => req.limit_price.filter(|p| *p > Decimal::ZERO)?,
        OrderType::IocLimit | OrderType::Market => match req.side {
            Side::Buy => book.vwap_buy_base(req.quantity)?.avg_price,
            Side::Sell => book.vwap_sell_base(req.quantity)?.avg_price,
        },
    };
    let decision_expected_price = req
        .decision_expected_price
        .or(req.limit_price)
        .filter(|p| *p > Decimal::ZERO)
        .unwrap_or(book_vwap_price);
    Some(arb_types::LegExecutionMicrostructure {
        order_type: req.order_type,
        decision_expected_price,
        decision_best_bid,
        decision_best_ask,
        book_vwap_price,
        fill_best_bid: None,
        fill_best_ask: None,
    })
}

/// 全 OMS 唯一成交后微观结构补全入口（入场与平仓同源 SSOT）：成交确认后刷新成交时刻实时 BBO。
pub(crate) fn finalize_leg_microstructure_from_store(
    store: &MarketStore,
    pre: Option<arb_types::LegExecutionMicrostructure>,
    req: &OrderRequest,
    res: &LegExecutionResult,
) -> Option<arb_types::LegExecutionMicrostructure> {
    let mut micro = pre?;
    if res.filled_qty > Decimal::ZERO {
        if let Some(book) = store.get_book(req.exchange, &req.symbol, req.instrument) {
            micro.fill_best_bid = book.best_bid().map(|l| l.price);
            micro.fill_best_ask = book.best_ask().map(|l| l.price);
        }
    }
    Some(micro)
}

/// 多腿套利原子执行协调器。
#[derive(Clone)]
pub struct ExecutionCoordinator {
    executor: Arc<dyn ExchangeExecutor>,
    risk: RiskEngine,
    store: MarketStore,
    config_mgr: ConfigManager,
    order_fsm: OrderFsmRegistry,
    rtt_prober: Arc<RwLock<Option<ExchangeRttProber>>>,
    crash_wal: Arc<RwLock<Option<ExecutionCrashWal>>>,
    credential_vault: Arc<RwLock<Option<CredentialVault>>>,
    position_mgr: Arc<RwLock<Option<PositionManager>>>,
    oms_engine: Arc<RwLock<Option<OmsAccountingEngine>>>,
    catalog: Arc<RwLock<Option<InstrumentCatalog>>>,
    instance_target_leverages: Arc<dashmap::DashMap<String, Decimal>>,
    cancel_failure_count: Arc<AtomicU64>,
}

impl ExecutionCoordinator {
    /// 基于动态配置管理器构造执行协调器（内建单调幂等 `OrderFsmRegistry`）。
    pub fn new_with_manager(
        executor: Arc<dyn ExchangeExecutor>,
        risk: RiskEngine,
        store: MarketStore,
        config_mgr: ConfigManager,
    ) -> Self {
        Self {
            executor,
            risk,
            store,
            config_mgr,
            order_fsm: OrderFsmRegistry::new(),
            rtt_prober: Arc::new(RwLock::new(None)),
            crash_wal: Arc::new(RwLock::new(None)),
            credential_vault: Arc::new(RwLock::new(None)),
            position_mgr: Arc::new(RwLock::new(None)),
            oms_engine: Arc::new(RwLock::new(None)),
            catalog: Arc::new(RwLock::new(None)),
            instance_target_leverages: Arc::new(dashmap::DashMap::new()),
            cancel_failure_count: Arc::new(AtomicU64::new(0)),
        }
    }

    /// 同步策略租约目标杠杆，使该实例发出的永续委托自动携带真实 `effective_leverage`。
    pub fn set_instance_target_leverage(&self, instance_id: &str, leverage: Decimal) {
        let inst = instance_id.trim();
        if !inst.is_empty() {
            self.instance_target_leverages
                .insert(inst.to_string(), leverage.max(Decimal::ONE));
        }
    }

    /// 基于静态交易所配置构造执行协调器。
    pub fn new(
        executor: Arc<dyn ExchangeExecutor>,
        risk: RiskEngine,
        store: MarketStore,
        exchanges: ExchangesConfig,
    ) -> Self {
        let sys = SystemConfig {
            exchanges,
            ..Default::default()
        };
        Self::new_with_manager(executor, risk, store, ConfigManager::new(sys, None))
    }

    /// 返回单调订单状态机注册表引用，供私有 WS 增量流注入及紧急停机全量撤单使用。
    #[inline]
    pub fn order_fsm(&self) -> &OrderFsmRegistry {
        &self.order_fsm
    }

    /// 返回累计被动挂单撤单异常计数。
    #[inline]
    pub fn cancel_failure_count(&self) -> u64 {
        self.cancel_failure_count.load(Ordering::Relaxed)
    }

    /// 绑定实时无锁交易所 RTT 探测器。
    pub fn attach_rtt_prober(&self, prober: ExchangeRttProber) {
        *self.rtt_prober.write() = Some(prober);
    }

    /// 挂载本地 `redb` 崩溃恢复预写日志。
    pub fn attach_crash_wal(&self, wal: ExecutionCrashWal) {
        wal.attach_market_store(self.store.clone());
        wal.attach_config_manager(self.config_mgr.clone());
        if let Some(ref cat) = *self.catalog.read() {
            wal.attach_catalog(cat.clone());
        }
        if let Some(ref mgr) = *self.position_mgr.read() {
            wal.attach_position_manager(mgr);
        }
        *self.crash_wal.write() = Some(wal);
    }

    /// 挂载实盘凭据金库句柄。
    pub fn attach_credential_vault(&self, vault: CredentialVault) {
        *self.credential_vault.write() = Some(vault);
    }

    /// 挂载对冲持仓生命周期管理器句柄（同步注入 `RiskEngine` 与 `ExecutionCrashWal` 以支撑 `Degraded` 孤腿只减仓冻结）。
    pub fn attach_position_manager(&self, mgr: PositionManager) {
        mgr.attach_risk_engine(self.risk.clone());
        if let Some(ref wal) = *self.crash_wal.read() {
            wal.attach_position_manager(&mgr);
        }
        *self.position_mgr.write() = Some(mgr);
    }

    /// 挂载 OMS 碎股与归因核算引擎。
    pub fn attach_oms_accounting(&self, oms: OmsAccountingEngine) {
        *self.oms_engine.write() = Some(oms);
    }

    /// 挂载交易对规格目录。
    pub fn attach_catalog(&self, catalog: InstrumentCatalog) {
        if let Some(ref wal) = *self.crash_wal.read() {
            wal.attach_catalog(catalog.clone());
        }
        *self.catalog.write() = Some(catalog);
    }

    /// 查询当前协程任务在指定交易所上绑定的子账户作用域标识。
    pub(super) fn active_account_scope_for(&self, exchange: ExchangeId) -> String {
        self.credential_vault
            .read()
            .as_ref()
            .and_then(|v| v.active_scoped_account_id(exchange))
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_ACCOUNT_SCOPE.to_string())
    }

    /// 并发/顺序撤销 `OrderFsmRegistry` 中所有尚未进入终态的活跃驻留挂单（支持按策略 `instance_id` 定向撤单或全局 `None` 全撤）。
    pub async fn cancel_active_orders(&self, instance_filter: Option<&str>) -> usize {
        let active = self.order_fsm.active_open_orders(instance_filter);
        if active.is_empty() {
            return 0;
        }
        let vault_opt = self.credential_vault.read().clone();
        let mut canceled_count = 0usize;
        for rec in active {
            let req = rec.to_order_request();
            let ex_oid = rec.exchange_order_id.as_deref().unwrap_or("");
            let cancel_fut = self.cancel_tracked_maker_order(&req, ex_oid);
            let prog_opt = match vault_opt.as_ref() {
                Some(vault)
                    if !rec.account_id.is_empty() && rec.account_id != DEFAULT_ACCOUNT_SCOPE =>
                {
                    let scoped = HashMap::from([(rec.exchange, rec.account_id.clone())]);
                    vault.with_scoped_accounts(scoped, cancel_fut).await
                }
                _ => cancel_fut.await,
            };
            if prog_opt.is_some() {
                canceled_count += 1;
            }
        }
        canceled_count
    }

    /// 在发出任何入场订单前将完整意图通过专用 OS 写线程 Group-Commit 异步强一致落盘（零阻塞 Tokio 工作线程）；失败必须 Fail-Closed 拒单！
    pub(super) async fn persist_wal_intent(
        &self,
        ctx: &ExecCycleContext<'_>,
        mut legs: Vec<OrderRequest>,
    ) -> anyhow::Result<()> {
        for leg in &mut legs {
            self.stamp_instance_effective_leverage(ctx.instance_id, leg);
        }
        let wal_opt = self.crash_wal.read().clone();
        let Some(wal) = wal_opt else {
            return Ok(());
        };
        let scoped_accounts = self
            .credential_vault
            .read()
            .as_ref()
            .map(|v| v.active_scoped_accounts_btree())
            .unwrap_or_default();
        let existing_rollbacks = wal
            .list_inflight_intents()
            .into_iter()
            .find(|r| r.intent_id == ctx.opp.id)
            .map(|r| r.rollback_legs)
            .unwrap_or_default();
        let rec = InFlightDualLegWalRecord {
            intent_id: ctx.opp.id,
            instance_id: ctx.instance_id.map(str::to_string),
            strategy: ctx.opp.strategy,
            algorithm: ctx.opp.resolved_algorithm(),
            exit_plan: ctx.opp.exit_plan.clone(),
            is_exit_intent: ctx.opp.is_reduce_only_exit(),
            target_position_id: None,
            route_key: ctx.opp.route_key.clone(),
            expected_legs_count: ctx.opp.legs.len(),
            scoped_accounts,
            legs,
            rollback_legs: existing_rollbacks,
            dispatched_at_ms: ctx.now_ms,
            updated_at_ms: Utc::now().timestamp_millis(),
            phase: WalIntentPhase::DispatchedInFlight,
            recovery_note: None,
        };
        wal.record_intent_before_dispatch_async(&rec).await
    }

    /// 在发出任何回滚或残差配平委托前通过 Group-Commit 异步追加落盘至本地 WAL（零阻塞 Tokio 工作线程）。
    pub(super) async fn persist_wal_rollback(
        &self,
        intent_id: Uuid,
        rb_req: &OrderRequest,
        now_ms: i64,
    ) -> anyhow::Result<()> {
        let wal_opt = self.crash_wal.read().clone();
        let Some(wal) = wal_opt else {
            return Ok(());
        };
        wal.record_rollback_before_dispatch_async(intent_id, rb_req, now_ms)
            .await
    }

    pub(super) fn fail_closed_on_wal_error(
        &self,
        ctx: &ExecCycleContext<'_>,
        err: anyhow::Error,
    ) -> ExecutionReport {
        let msg = format!(
            "FAIL-CLOSED: Local redb Crash-WAL write failed before dispatching orders ({err})"
        );
        error!("{}", msg);
        self.risk.trip_circuit_breaker(msg.clone());
        ctx.report(
            ExecutionStatus::RejectedByRisk,
            ctx.opp.notional_usd,
            Decimal::ZERO,
            Decimal::ZERO,
            Vec::new(),
            Vec::new(),
            msg,
        )
    }

    async fn finalize_wal_after_report(&self, intent_id: Uuid, report: &ExecutionReport) {
        let wal_opt = self.crash_wal.read().clone();
        let Some(wal) = wal_opt else {
            return;
        };
        let has_ambiguous_leg = report
            .leg_results
            .iter()
            .chain(report.rollback_results.iter())
            .any(|r| r.is_ambiguous());
        if report.status != ExecutionStatus::RollbackFailed && !has_ambiguous_leg {
            if let Err(err) = wal.mark_intent_completed_clean_async(intent_id).await {
                error!(%intent_id, error = %err, "Failed to archive completed WAL intent cleanly");
            }
        }
    }

    /// 当有界阶梯 IOC 回滚重试耗尽仍残留可交易未对冲净敞口时，显式激活局部只减仓冻结并登记为 `PositionStatus::Degraded` 孤腿持仓，严禁静默弃置裸敞口！
    pub(super) fn register_unhedged_degraded_residual(
        &self,
        ctx: &ExecCycleContext<'_>,
        leg: &PlannedLeg,
        filled_res: &LegExecutionResult,
        remaining_qty: Decimal,
    ) {
        if remaining_qty <= RESIDUAL_DELTA_TOLERANCE_QTY {
            return;
        }
        let acc_scope = self.active_account_scope_for(filled_res.exchange);
        let reason = format!(
            "Stepped IOC emergency rollback exhausted on {} {} {:?}: unhedged residual {} remains",
            filled_res.exchange, filled_res.symbol, filled_res.side, remaining_qty
        );
        self.risk.freeze_scope_reduce_only(
            Some(&acc_scope),
            filled_res.exchange,
            &filled_res.symbol,
            reason,
        );
        let entry_px = if filled_res.avg_fill_price > Decimal::ZERO {
            filled_res.avg_fill_price
        } else {
            leg.expected_price
        };
        let notional_usd = self
            .quote_notional_to_usd(
                filled_res.exchange,
                &filled_res.symbol,
                filled_res.instrument,
                remaining_qty * entry_px,
                ctx.now_ms,
            )
            .unwrap_or_else(|| remaining_qty * entry_px);
        let scoped_accounts = self
            .credential_vault
            .read()
            .as_ref()
            .map(|v| v.active_scoped_accounts_btree())
            .unwrap_or_default();
        if let Some(ref mgr) = *self.position_mgr.read() {
            mgr.register_degraded_orphan_leg(DegradedOrphanLegRegistration {
                position_id: ctx.opp.id,
                opening_strategy_id: ctx.instance_id.map(str::to_string),
                scoped_accounts,
                strategy: ctx.opp.strategy,
                algorithm: ctx.opp.resolved_algorithm(),
                route_key: format!("degraded_orphan:{}", ctx.opp.route_key),
                exchange: filled_res.exchange,
                symbol: filled_res.symbol.clone(),
                instrument: filled_res.instrument,
                side: filled_res.side,
                remaining_base_qty: remaining_qty,
                entry_price: entry_px,
                notional_usd,
                opened_at_ms: ctx.now_ms,
            });
        }
    }

    /// 在发单前采集实时 BBO 与多档 L2 深度 VWAP（缺失深度或无有效盘口时返回 `None`，Fail-Closed 不填 0）。
    pub(super) fn capture_pre_dispatch_microstructure(
        &self,
        req: &OrderRequest,
    ) -> Option<arb_types::LegExecutionMicrostructure> {
        capture_pre_dispatch_microstructure_from_store(&self.store, req)
    }

    /// 成交确认后补充成交时刻实时 BBO，供 T2 经验成本表计算被动 Maker 逆向选择与 Taker 真实实现滑点。
    pub(super) fn finalize_leg_microstructure(
        &self,
        pre: Option<arb_types::LegExecutionMicrostructure>,
        req: &OrderRequest,
        res: &LegExecutionResult,
    ) -> Option<arb_types::LegExecutionMicrostructure> {
        finalize_leg_microstructure_from_store(&self.store, pre, req, res)
    }

    /// 将策略实例绑定的真实目标杠杆前置注入 `OrderRequest.effective_leverage`（早于一切 `persist_wal_intent` / `persist_wal_rollback` 落盘与 `resolve_ambiguous_leg_outcome` 调用，彻底根除退化为 `1x` 抽干保证金）。
    pub(super) fn stamp_instance_effective_leverage(
        &self,
        instance_id: Option<&str>,
        req: &mut OrderRequest,
    ) {
        if req.instrument == InstrumentType::Perp && req.effective_leverage <= Decimal::ONE {
            if let Some(inst) = instance_id.map(str::trim).filter(|s| !s.is_empty()) {
                if let Some(lev) = self.instance_target_leverages.get(inst) {
                    req.effective_leverage = (*lev.value()).max(Decimal::ONE);
                }
            }
        }
    }

    /// 统一订单下发网关：自动推进 `OrderFsmRegistry`（`PendingNew -> Open/PartiallyFilled/Filled/Canceled/Rejected/Ambiguous`），并为回滚/只减仓单扣减独立逃生配额。
    pub(super) async fn dispatch_tracked_order(
        &self,
        instance_id: Option<&str>,
        leg_index: usize,
        mut req: OrderRequest,
        sent_ms: i64,
    ) -> LegExecutionResult {
        self.stamp_instance_effective_leverage(instance_id, &mut req);
        let acc_scope = self.active_account_scope_for(req.exchange);
        if req.is_rollback || req.reduce_only {
            if let Err(reason) = self.risk.check_and_consume_escape_quota(
                Some(&acc_scope),
                req.exchange,
                &req.symbol,
                sent_ms,
            ) {
                warn!(
                    exchange = %req.exchange,
                    symbol = %req.symbol,
                    reason = %reason,
                    "逃生限频配额耗尽，Fail-Closed 阻断本次撤单/回滚/减仓外发"
                );
                return LegExecutionResult {
                    leg_index,
                    client_order_id: req.client_order_id,
                    exchange: req.exchange,
                    account_id: self
                        .credential_vault
                        .read()
                        .as_ref()
                        .and_then(|v| v.active_scoped_account_id(req.exchange)),
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: Decimal::ZERO,
                    avg_fill_price: Decimal::ZERO,
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    quote_to_usd_fx: None,
                    success: false,
                    is_rollback: req.is_rollback,
                    certainty: OrderDeliveryCertainty::RejectedZeroExposure,
                    exchange_order_id: None,
                    error: Some(reason.to_string()),
                    latency_us: 0,
                    execution_microstructure: None,
                };
            }
        }
        let pre_micro = self.capture_pre_dispatch_microstructure(&req);
        self.order_fsm.register_pending_order_for_instance(
            &acc_scope,
            instance_id,
            &req,
            sent_ms,
        );
        let mut res = self.executor.execute_order(leg_index, req.clone()).await;
        if res.client_order_id.is_empty() {
            res.client_order_id = req.client_order_id.clone();
        }
        if res.execution_microstructure.is_none() {
            res.execution_microstructure =
                self.finalize_leg_microstructure(pre_micro, &req, &res);
        }
        if res.account_id.is_none() {
            res.account_id = self
                .credential_vault
                .read()
                .as_ref()
                .and_then(|v| v.active_scoped_account_id(res.exchange));
        }
        let done_ms = Utc::now().timestamp_millis();
        if res.is_ambiguous() {
            let _ = self.order_fsm.mark_ambiguous(&req.client_order_id, done_ms);
            return res;
        }
        let next_state = if res.success {
            if req.order_type == OrderType::PostOnly && res.filled_qty < req.quantity {
                if res.filled_qty > Decimal::ZERO {
                    OrderLifecycleState::PartiallyFilled
                } else {
                    OrderLifecycleState::Open
                }
            } else if res.filled_qty >= req.quantity {
                OrderLifecycleState::Filled
            } else {
                OrderLifecycleState::Canceled
            }
        } else {
            OrderLifecycleState::Rejected
        };
        let _ = self.order_fsm.apply_update_input(
            &req.client_order_id,
            OrderFsmUpdateInput {
                exchange_order_id: res.exchange_order_id.as_deref(),
                next_state,
                reported_cum_filled: res.filled_qty,
                reported_avg_px: res.avg_fill_price,
                reported_cum_fee_usd: res.fee_usd,
                event_ts_ms: done_ms,
            },
        );
        res
    }

    /// 统一被动挂单查单网关：将最新累计成交进度实时同步至 `OrderFsmRegistry`。
    pub(super) async fn poll_tracked_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        let prog = self
            .executor
            .query_maker_order(req, exchange_order_id)
            .await?;
        self.sync_maker_progress_to_fsm(req, &prog);
        Some(prog)
    }

    /// 统一被动挂单撤单网关：扣减独立逃生配额，支持 `exchange_order_id` 为空时直接按 `client_order_id` 撤单，并同步 `OrderFsmRegistry`。
    pub(super) async fn cancel_tracked_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        let now_ms = Utc::now().timestamp_millis();
        let acc_scope = self.active_account_scope_for(req.exchange);
        if let Err(reason) = self.risk.check_and_consume_escape_quota(
            Some(&acc_scope),
            req.exchange,
            &req.symbol,
            now_ms,
        ) {
            warn!(
                exchange = %req.exchange,
                symbol = %req.symbol,
                reason = %reason,
                "撤单逃生限频配额已满，跳过本轮撤单请求等待退避"
            );
            return None;
        }
        let _ = self
            .order_fsm
            .mark_pending_cancel(&req.client_order_id, now_ms);
        let Some(prog) = self
            .executor
            .cancel_maker_order(req, exchange_order_id)
            .await
        else {
            self.cancel_failure_count.fetch_add(1, Ordering::Relaxed);
            error!(
                exchange = %req.exchange,
                symbol = %req.symbol,
                coid = %req.client_order_id,
                exchange_order_id,
                "被动挂单撤单请求失败或超时（cancel_maker_order 返回 None），已计入撤单异常并交由状态反查兜底"
            );
            return None;
        };
        self.sync_maker_progress_to_fsm(req, &prog);
        Some(prog)
    }

    pub(super) fn sync_maker_progress_to_fsm(
        &self,
        req: &OrderRequest,
        prog: &MakerOrderProgress,
    ) {
        let next_state = if req.quantity > Decimal::ZERO && prog.filled_qty >= req.quantity {
            OrderLifecycleState::Filled
        } else if prog.is_terminal {
            OrderLifecycleState::Canceled
        } else if prog.filled_qty > Decimal::ZERO {
            OrderLifecycleState::PartiallyFilled
        } else {
            OrderLifecycleState::Open
        };
        let _ = self.order_fsm.apply_update_input(
            &req.client_order_id,
            OrderFsmUpdateInput {
                exchange_order_id: (!prog.exchange_order_id.is_empty())
                    .then_some(prog.exchange_order_id.as_str()),
                next_state,
                reported_cum_filled: prog.filled_qty,
                reported_avg_px: prog.avg_fill_price,
                reported_cum_fee_usd: Decimal::ZERO,
                event_ts_ms: Utc::now().timestamp_millis(),
            },
        );
    }

    pub(super) fn record_leg_outcome(&self, res: &LegExecutionResult, now_ms: i64) {
        let scope = self.active_account_scope_for(res.exchange);
        self.risk
            .record_leg_order_outcome_for_account(Some(&scope), res, now_ms);
    }

    /// 单源计价金额转美元（按 `InstrumentType` 精确区分 Hyperliquid 永续 `USDC` 结算别名与现货原生 `USDT0` `1.0` 计价）。
    pub(super) fn quote_notional_to_usd(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        quote_amount: Decimal,
        now_ms: i64,
    ) -> Option<Decimal> {
        if exchange == ExchangeId::Hyperliquid
            && instrument == InstrumentType::Perp
            && symbol.to_ascii_uppercase().ends_with("/USDT")
        {
            return self
                .store
                .try_usdc_to_usdt_rate_at(now_ms)
                .map(|fx| quote_amount * fx);
        }
        self.store.try_quote_to_usd(symbol, quote_amount)
    }

    /// 查询指定交易对在目录中的 `(min_base_qty, min_notional_usd)` 限制，用于安全识别不可发单的微残差。
    pub(super) fn venue_min_order_thresholds(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> (Decimal, Decimal) {
        if let Some(ref cat) = *self.catalog.read() {
            if let Some(spec) = cat.get(exchange, symbol, instrument) {
                return (
                    spec.effective_min_base_qty(),
                    spec.min_notional_usd.max(MIN_EXCHANGE_TRIM_NOTIONAL_USD),
                );
            }
        }
        (RESIDUAL_DELTA_TOLERANCE_QTY, MIN_EXCHANGE_TRIM_NOTIONAL_USD)
    }

    pub(super) fn quantize_qty_for_venue(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        raw_qty: Decimal,
    ) -> Decimal {
        if raw_qty <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        if let Some(ref cat) = *self.catalog.read() {
            if let Some(spec) = cat.get(exchange, symbol, instrument) {
                return spec.floor_base_qty(raw_qty);
            }
        }
        arb_venues::execution::venues::quantize_down_to_step(raw_qty, dec!(0.00000001))
    }

    pub(super) fn quantize_limit_price_for_venue(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        side: Side,
        raw_px: Decimal,
    ) -> Decimal {
        if let Some(ref cat) = *self.catalog.read() {
            if let Some(spec) = cat.get(exchange, symbol, instrument) {
                if spec.price_tick > Decimal::ZERO {
                    let quantized = match side {
                        Side::Buy => (raw_px / spec.price_tick).ceil() * spec.price_tick,
                        Side::Sell => (raw_px / spec.price_tick).floor() * spec.price_tick,
                    };
                    return quantized.normalize();
                }
            }
        }
        let dp = if raw_px < dec!(0.01) { 10 } else { 6 };
        raw_px.round_dp(dp).normalize()
    }

    /// 按交易所权威 `reported_fee_asset` 精确核算现货买单基础币扣减量：
    /// 当 `reported_fee_asset` 非空且不等于基础币（如 `"BNB"` 平台币抵扣或 `"USDT"` 计价币扣费）时严格返回 `0`。
    pub fn compute_reconciled_spot_buy_fee_in_base(
        req: &OrderRequest,
        filled_qty: Decimal,
        fee_rate: Decimal,
        prog: &MakerOrderProgress,
    ) -> Decimal {
        if req.instrument != InstrumentType::Spot
            || req.side != Side::Buy
            || filled_qty <= Decimal::ZERO
        {
            return Decimal::ZERO;
        }
        let base_opt = crate::types::split_symbol(&req.symbol).map(|(b, _)| b);
        if let Some(fa) = prog
            .reported_fee_asset
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !base_opt.is_some_and(|b| fa.eq_ignore_ascii_case(b)) {
                return Decimal::ZERO;
            }
            if let Some(rf) = prog.reported_fee {
                return rf.abs().min(filled_qty).normalize();
            }
        }
        if prog.reported_fee == Some(Decimal::ZERO) || fee_rate <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        (filled_qty * fee_rate).min(filled_qty).normalize()
    }

    pub(super) fn effective_unwindable_qty(&self, res: &LegExecutionResult) -> Decimal {
        if res.instrument == InstrumentType::Spot && res.side == Side::Buy {
            let net = (res.filled_qty - res.fee_in_base_qty).max(Decimal::ZERO);
            return self.quantize_qty_for_venue(res.exchange, &res.symbol, res.instrument, net);
        }
        res.filled_qty.normalize()
    }

    pub(super) fn venue_rtt_ms(&self, exchange: ExchangeId) -> u64 {
        self.rtt_prober
            .read()
            .as_ref()
            .map_or(0, |p| p.venue_rtt_ms(exchange))
    }

    pub(super) fn observe_live_leg_latency(&self, res: &LegExecutionResult) {
        if self.config_mgr.get_arc().execution_mode != ExecutionMode::Live || res.latency_us == 0 {
            return;
        }
        if let Some(ref prober) = *self.rtt_prober.read() {
            prober.observe_order_rtt(res.exchange, (res.latency_us / 1_000).max(1));
        }
    }

    /// 按强类型 `AlgorithmId` 与腿拓扑路由执行套利机会。
    pub async fn execute_opportunity(&self, opp: &ArbitrageOpportunity) -> ExecutionReport {
        self.execute_opportunity_for_instance(opp, None).await
    }

    /// 带显式策略实例标识的套利机会执行入口（自动为独立调用方加锁在途守卫）。
    pub async fn execute_opportunity_for_instance(
        &self,
        opp: &ArbitrageOpportunity,
        instance_id: Option<String>,
    ) -> ExecutionReport {
        let scoped = self
            .credential_vault
            .read()
            .as_ref()
            .map(|v| v.active_scoped_accounts_btree().into_iter().collect::<HashMap<_, _>>())
            .unwrap_or_default();
        let perp_gross = RiskEngine::compute_opportunity_perp_gross_notional(opp);
        let _inflight_guard = self.risk.acquire_live_inflight_guard_for_accounts(
            &opp.legs,
            (!scoped.is_empty()).then_some(&scoped),
            perp_gross,
        );
        self.execute_opportunity_pre_reserved(opp, instance_id)
            .await
    }

    /// 供已在事前风控门禁原子获取了 `InflightLegsGuard` + `PortfolioInflightReservationGuard` 的工作节点执行 Actor 直接调用，消除重复加锁。
    pub async fn execute_opportunity_pre_reserved(
        &self,
        opp: &ArbitrageOpportunity,
        instance_id: Option<String>,
    ) -> ExecutionReport {
        let inst_ref = instance_id.as_deref();
        let mut report = if opp.legs.len() == 1 {
            if opp.resolved_algorithm().is_single_leg_passive_maker() {
                self.execute_single_leg_passive_maker(opp, inst_ref).await
            } else {
                self.execute_single_leg_directional(opp, inst_ref).await
            }
        } else if opp.resolved_algorithm().is_maker_first_hedge() && opp.legs.len() == 2 {
            self.execute_maker_first_hedge(opp, inst_ref).await
        } else {
            let is_live = self.config_mgr.get_arc().execution_mode == ExecutionMode::Live;
            if is_live && opp.strategy == StrategyKind::FundingRate && opp.legs.len() == 2 {
                self.execute_live_funding_maker_hedge(opp, inst_ref).await
            } else {
                match opp.strategy {
                    StrategyKind::Spatial
                    | StrategyKind::FundingRate
                    | StrategyKind::Dislocation => {
                        self.execute_concurrent_two_leg(opp, inst_ref).await
                    }
                    StrategyKind::Triangular => {
                        self.execute_sequential_triangular(opp, inst_ref).await
                    }
                }
            }
        };
        if report.execution_instance_id.is_none() {
            report.execution_instance_id = instance_id;
        }
        if report.status != ExecutionStatus::RejectedByRisk {
            self.risk
                .record_realized_pnl(report.realized_pnl_usd, report.timestamp_ms);
        }
        self.finalize_wal_after_report(opp.id, &report).await;
        report
    }

    /// 携带已预扣的 `InflightLegsGuard` 与 `PortfolioInflightReservationGuard` 执行机会：
    /// 若任一腿最终处于 `OrderDeliveryCertainty::Ambiguous`，自动将子账户在途预扣句柄移交 `RiskEngine` 托管池持有，绝不提前释放！
    pub async fn execute_opportunity_with_reservation(
        &self,
        opp: &ArbitrageOpportunity,
        instance_id: Option<String>,
        risk_guard: Option<InflightLegsGuard>,
        portfolio_guard: PortfolioInflightReservationGuard,
    ) -> ExecutionReport {
        let report = self
            .execute_opportunity_pre_reserved(opp, instance_id.clone())
            .await;
        let ambiguous_coids: Vec<String> = self
            .order_fsm
            .active_open_orders(instance_id.as_deref())
            .into_iter()
            .filter(|rec| rec.state == OrderLifecycleState::Ambiguous)
            .map(|rec| rec.client_order_id)
            .collect();
        let _ = self.risk.escrow_if_report_ambiguous(
            &report,
            ambiguous_coids,
            risk_guard,
            portfolio_guard,
        );
        report
    }

    pub(super) async fn execute_single_leg_directional(
        &self,
        opp: &ArbitrageOpportunity,
        instance_id: Option<&str>,
    ) -> ExecutionReport {
        let ctx = ExecCycleContext::new(opp, instance_id);
        let leg0 = &opp.legs[0];
        let mut req0 = self.build_edge_bounded_taker_request(
            leg0,
            leg0.quantity,
            opp.effective_ranking_bps(),
            false,
        );
        self.stamp_instance_effective_leverage(ctx.instance_id, &mut req0);
        if let Err(err) = self.persist_wal_intent(&ctx, vec![req0.clone()]).await {
            return self.fail_closed_on_wal_error(&ctx, err);
        }
        let raw_res0 = self
            .dispatch_tracked_order(ctx.instance_id, 0, req0.clone(), ctx.now_ms)
            .await;
        let res0 = self
            .resolve_ambiguous_leg_outcome(&req0, raw_res0, ctx.now_ms)
            .await;
        self.observe_live_leg_latency(&res0);
        self.record_leg_outcome(&res0, Utc::now().timestamp_millis());
        if res0.is_ambiguous() {
            self.risk.trip_circuit_breaker(
                "Single-leg directional order remained ambiguous after client_order_id reconciliation",
            );
            return ctx.report(
                ExecutionStatus::RollbackFailed,
                opp.notional_usd,
                Decimal::ZERO,
                Decimal::ZERO,
                vec![res0],
                Vec::new(),
                "Ambiguous directional order state unconfirmed; circuit breaker engaged",
            );
        }
        let status = if res0.success {
            self.risk.record_execution_success();
            ExecutionStatus::Filled
        } else {
            self.risk
                .record_execution_failure("Single-leg directional quant order failed");
            ExecutionStatus::RolledBack
        };
        let total_fees = res0.fee_usd.round_dp(4);
        ctx.report(
            status,
            opp.notional_usd,
            -total_fees,
            total_fees,
            vec![res0],
            Vec::new(),
            "Directional quant Perp leg executed",
        )
    }

    /// 构造最大紧急滑点领口（`±150 bps` `OrderType::IocLimit`）的回滚/残差配平请求。
    pub(super) fn build_bounded_emergency_rollback_request(
        &self,
        leg: &PlannedLeg,
        qty: Decimal,
        fallback_fill_px: Decimal,
    ) -> Option<OrderRequest> {
        self.build_stepped_emergency_rollback_request(
            leg,
            qty,
            fallback_fill_px,
            EMERGENCY_COLLAR_SLIPPAGE_BPS,
        )
    }

    /// 按显式阶梯滑点领口（上限严格锁死 `±150 bps` `EMERGENCY_COLLAR_SLIPPAGE_BPS`）构造 `OrderType::IocLimit` 紧急回滚/残差配平委托。
    pub(super) fn build_stepped_emergency_rollback_request(
        &self,
        leg: &PlannedLeg,
        qty: Decimal,
        fallback_fill_px: Decimal,
        collar_bps: Decimal,
    ) -> Option<OrderRequest> {
        let unwind_side = leg.side.opposite();
        let ref_px = self
            .store
            .get_book(leg.exchange, &leg.symbol, leg.instrument)
            .and_then(|book| match unwind_side {
                Side::Buy => book.best_ask().map(|l| l.price),
                Side::Sell => book.best_bid().map(|l| l.price),
            })
            .filter(|px| *px > Decimal::ZERO)
            .or_else(|| (fallback_fill_px > Decimal::ZERO).then_some(fallback_fill_px))
            .or_else(|| (leg.expected_price > Decimal::ZERO).then_some(leg.expected_price))?;

        let eff_collar = collar_bps.clamp(dec!(5.0), EMERGENCY_COLLAR_SLIPPAGE_BPS);
        let collar = eff_collar / dec!(10000);
        let raw_limit = match unwind_side {
            Side::Buy => ref_px * (Decimal::ONE + collar),
            Side::Sell => ref_px * (Decimal::ONE - collar),
        };
        let limit_px = self.quantize_limit_price_for_venue(
            leg.exchange,
            &leg.symbol,
            leg.instrument,
            unwind_side,
            raw_limit,
        );
        Some(OrderRequest {
            client_order_id: crate::execution::next_neutral_client_order_id('r'),
            exchange: leg.exchange,
            symbol: leg.symbol.clone(),
            instrument: leg.instrument,
            side: unwind_side,
            order_type: OrderType::IocLimit,
            quantity: qty,
            limit_price: Some(limit_px),
            decision_expected_price: Some(ref_px),
            is_rollback: true,
            reduce_only: leg.instrument == InstrumentType::Perp,
            effective_leverage: Decimal::ONE,
        })
    }

    pub(super) fn effective_taker_slip_bps(&self, exchange: ExchangeId) -> Decimal {
        let rtt_ms = self.venue_rtt_ms(exchange);
        let extra_bps = if rtt_ms > HIGH_RTT_ADAPTIVE_THRESHOLD_MS {
            Decimal::from((rtt_ms - HIGH_RTT_ADAPTIVE_THRESHOLD_MS) / 20)
                .min(HIGH_RTT_EXTRA_IOC_SLIPPAGE_MAX_BPS)
        } else {
            Decimal::ZERO
        };
        TAKER_IOC_SLIPPAGE_CAP_BPS + extra_bps
    }

    pub(super) fn build_adaptive_taker_request(
        &self,
        leg: &PlannedLeg,
        qty: Decimal,
        is_rollback: bool,
        refresh_live_bbo: bool,
    ) -> OrderRequest {
        if is_rollback {
            if let Some(bounded) =
                self.build_bounded_emergency_rollback_request(leg, qty, leg.expected_price)
            {
                return bounded;
            }
        }
        let mut adjusted = leg.clone();
        if refresh_live_bbo {
            if let Some(book) = self
                .store
                .get_book(leg.exchange, &leg.symbol, leg.instrument)
            {
                let live_px = match leg.side {
                    Side::Buy => book.best_ask().map(|l| l.price),
                    Side::Sell => book.best_bid().map(|l| l.price),
                };
                if let Some(px) = live_px.filter(|p| *p > Decimal::ZERO) {
                    adjusted.expected_price = px;
                }
            }
        }
        let slip_bps = self.effective_taker_slip_bps(leg.exchange);
        let mut req = Self::build_request_with_slip_bps(&adjusted, qty, false, slip_bps);
        if let Some(raw_lim) = req.limit_price {
            req.limit_price = Some(self.quantize_limit_price_for_venue(
                leg.exchange,
                &leg.symbol,
                leg.instrument,
                req.side,
                raw_lim,
            ));
        }
        req
    }

    /// 按策略边际与链路 RTT 构建紧约束开仓 IOC 限价委托（严禁开仓滑点领口大于策略自身边际）。
    pub(super) fn build_edge_bounded_taker_request(
        &self,
        leg: &PlannedLeg,
        qty: Decimal,
        ranking_edge_bps: Decimal,
        refresh_live_bbo: bool,
    ) -> OrderRequest {
        let mut adjusted = leg.clone();
        if refresh_live_bbo {
            if let Some(book) = self
                .store
                .get_book(leg.exchange, &leg.symbol, leg.instrument)
            {
                let live_px = match leg.side {
                    Side::Buy => book.best_ask().map(|l| l.price),
                    Side::Sell => book.best_bid().map(|l| l.price),
                };
                if let Some(px) = live_px.filter(|p| *p > Decimal::ZERO) {
                    adjusted.expected_price = px;
                }
            }
        }
        let rtt_ms = self.venue_rtt_ms(leg.exchange);
        let slip_bps = crate::types::compute_tight_entry_ioc_collar_bps(ranking_edge_bps, rtt_ms);
        let mut req = Self::build_request_with_slip_bps(&adjusted, qty, false, slip_bps);
        if let Some(raw_lim) = req.limit_price {
            req.limit_price = Some(self.quantize_limit_price_for_venue(
                leg.exchange,
                &leg.symbol,
                leg.instrument,
                req.side,
                raw_lim,
            ));
        }
        req
    }

    pub(super) fn build_request_with_slip_bps(
        leg: &PlannedLeg,
        qty: Decimal,
        is_rollback: bool,
        slip_cap_bps: Decimal,
    ) -> OrderRequest {
        let eff_side = if is_rollback {
            leg.side.opposite()
        } else {
            leg.side
        };
        let eff_slip_bps = if is_rollback {
            slip_cap_bps.max(EMERGENCY_COLLAR_SLIPPAGE_BPS)
        } else {
            slip_cap_bps
        };
        let limit_price = (leg.expected_price > Decimal::ZERO).then(|| {
            let slip = eff_slip_bps / dec!(10000);
            let raw_cap = match eff_side {
                Side::Buy => leg.expected_price * (Decimal::ONE + slip),
                Side::Sell => leg.expected_price * (Decimal::ONE - slip),
            };
            let dp = if leg.expected_price < dec!(0.01) { 10 } else { 6 };
            raw_cap.round_dp(dp).normalize()
        });
        let client_order_id = if is_rollback {
            crate::execution::next_neutral_client_order_id('r')
        } else {
            leg.client_order_id
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| crate::execution::next_neutral_client_order_id('n'))
        };
        let reduce_only =
            leg.instrument == InstrumentType::Perp && (is_rollback || leg.reduce_only);
        OrderRequest {
            client_order_id,
            exchange: leg.exchange,
            symbol: leg.symbol.clone(),
            instrument: leg.instrument,
            side: eff_side,
            order_type: OrderType::IocLimit,
            quantity: qty,
            limit_price,
            decision_expected_price: (leg.expected_price > Decimal::ZERO)
                .then_some(leg.expected_price),
            is_rollback,
            reduce_only,
            effective_leverage: Decimal::ONE,
        }
    }

    pub(super) fn build_post_only_request(leg: &PlannedLeg) -> OrderRequest {
        let client_order_id = leg
            .client_order_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| crate::execution::next_neutral_client_order_id('p'));
        OrderRequest {
            client_order_id,
            exchange: leg.exchange,
            symbol: leg.symbol.clone(),
            instrument: leg.instrument,
            side: leg.side,
            order_type: OrderType::PostOnly,
            quantity: leg.quantity,
            limit_price: Some(leg.expected_price),
            decision_expected_price: (leg.expected_price > Decimal::ZERO)
                .then_some(leg.expected_price),
            is_rollback: false,
            reduce_only: leg.instrument == InstrumentType::Perp && leg.reduce_only,
            effective_leverage: Decimal::ONE,
        }
    }
}

mod ambiguous_resolver;
mod maker_triangular;
#[cfg(test)]
mod tests;
