//! 高频多分片工作节点核心容器（`WorkerExecutionNode`）：负责无锁行情分片编排、有界背压执行 Actor 池、单调围栏逃生退场、幂等控制指令与优雅停机排空。

mod lease_router;
mod tick_evaluator;
pub use lease_router::{lease_matches_opportunity, StrategyGateNotice};

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use chrono::Utc;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{info, warn};
use uuid::Uuid;

use crate::agent::lease_fencer::LeaseFencer;
use crate::agent::outbox::{measure_opportunity_current_net_bps, ResilientOutbox};
use crate::catalog::InstrumentCatalog;
use crate::config::{ExecutionMode, SystemConfig};
use crate::execution::coordinator::ExecutionCoordinator;
use crate::execution::dispatcher::{AsyncExecutionDispatcher, ExecutionReservationGuard};
use crate::execution::live::{CredentialVault, LiveRestExecutor};
use crate::execution::paper::PaperExecutor;
use crate::execution::portfolio::AccountPortfolio;
use crate::execution::{DynamicModeExecutor, ExchangeExecutor};
use crate::market::rtt_prober::ExchangeRttProber;
use crate::market::simulator::SimulationController;
use crate::market::store::MarketStore;
use crate::oms::OmsAccountingEngine;
use crate::persistence::ConfigManager;
use crate::positions::PositionManager;
use crate::quant::strategy::QuantAlphaEngine;
use crate::risk::RiskEngine;
use crate::runtime::{ClusterRuntime, LatencyStage};
use crate::strategy::StrategyEngine;
use crate::types::{
    AccountFeeOverride, ArbitrageOpportunity, ExchangeId, ExecutionReport,
    ExecutionStatus, InstrumentType, LegExecutionResult, NodeRole, OrderDeliveryCertainty,
    StrategyAssignmentLease, StrategyKind, WorkerControlCommand, WorkerControlCommandAck,
};
use arb_oms::order_fsm::{OrderFsmUpdateInput, OrderLifecycleState};
use arb_venues::user_stream::PrivateUserStreamEvent;

const CANARY_LIVE_MAX_NOTIONAL_USD: i64 = 250;
/// 实盘单笔开仓名义金额随机微抖动幅度上限（`±300 bps` 即 `±3.00%`），消除固定整数金额机械套利指纹。
const LIVE_NOTIONAL_JITTER_MAX_BPS: i64 = 300;
/// 实盘单笔名义金额微抖动下探底线（美元），避免抖动后跌破主流交易所最小名义金额限制。
const LIVE_MIN_JITTERED_NOTIONAL_USD: i64 = 11;
const MAX_LIVE_EXECUTIONS_PER_BATCH: usize = 2;
const MAX_OUTBOX_LOGGED_OPPS_PER_BATCH: usize = 8;
/// 分片信号去重表触发过期回收的条目水位，防止长稳运行无限增长。
const SIGNAL_DEDUP_PRUNE_WATERMARK: usize = 4_096;
/// 分片信号去重表条目最大保留时长（5 分钟）。
const SIGNAL_DEDUP_RETENTION_MS: i64 = 300_000;
/// 异步步长对齐或调度耗时超过该阈值（毫秒）时，发单前零跳复测盘口剩余净边际以防过期打空。
const PREFLIGHT_SURVIVAL_RECHECK_MS: i64 = 25;
const RESIDENT_EXEC_ACTORS: usize = 4;
const RESIDENT_EXEC_QUEUE_CAP: usize = 64;
const MAX_CACHED_COMMAND_ACKS: usize = 512;
/// 单腿方向型量化仓位触发 `[STOP_LOSS]` 后的同币对再入场冷却窗口（5 分钟，覆盖 5m Z-Score 惯性期防连续接飞刀）。
const DIRECTIONAL_STOP_LOSS_COOLDOWN_MS: i64 = 300_000;

pub(super) type VerifiedPerps = HashMap<String, HashMap<ExchangeId, HashSet<String>>>;

/// 高频多分片执行工作节点（`arb-worker`）。
#[derive(Clone)]
pub struct WorkerExecutionNode {
    pub config_mgr: ConfigManager,
    pub credential_vault: CredentialVault,
    pub store: MarketStore,
    pub portfolio: AccountPortfolio,
    pub catalog: InstrumentCatalog,
    pub risk_engine: RiskEngine,
    pub strategy_engine: StrategyEngine,
    pub coordinator: ExecutionCoordinator,
    pub exec_dispatcher: AsyncExecutionDispatcher,
    pub paper_executor: PaperExecutor,
    pub live_executor: LiveRestExecutor,
    pub position_mgr: PositionManager,
    pub oms: OmsAccountingEngine,
    pub sim_controller: SimulationController,
    pub quant_engine: QuantAlphaEngine,
    pub cluster: ClusterRuntime,
    pub fencer: LeaseFencer,
    pub outbox: ResilientOutbox,
    pub exec_wal: arb_oms::wal::ExecutionCrashWal,
    pub observability: crate::observability::WorkerObservability,
    leased_instances: Arc<ArcSwapOption<Vec<StrategyAssignmentLease>>>,
    /// T0 实盘准入唯一只读样本外模型与成本版本注册表（默认空，无模型绑定一律 Fail-Closed）。
    validation_store: Arc<arc_swap::ArcSwap<arb_types::ValidationStore>>,
    /// T0 实盘新开仓拒绝聚合统计器（按 `(instance_id, reason)` 聚合计数并 60s 节流日志）。
    admission_rejections: Arc<Mutex<arb_types::AdmissionRejectionTracker>>,
    resident_exec_tx: Arc<RwLock<Option<mpsc::Sender<tick_evaluator::PreparedExecutionPlan>>>>,
    verified_perps: Arc<RwLock<VerifiedPerps>>,
    paused_new_order_instances: Arc<RwLock<HashSet<String>>>,
    /// 本地故障触发的新单暂停锁（`instance_id -> acked_by_control_plane`）：
    /// 管控面尚未感知前保持锁定，管控面确认暂停后再收到恢复接单同步（或策略停用/撤销）时干净解锁。
    locally_fault_paused_instances: Arc<RwLock<HashMap<String, bool>>>,
    revoked_lease_instances: Arc<RwLock<HashSet<String>>>,
    account_fee_overrides: Arc<RwLock<HashMap<(String, ExchangeId), AccountFeeOverride>>>,
    lease_claimed_accounts: Arc<RwLock<HashMap<String, HashMap<String, String>>>>,
    lease_loss_budgets: Arc<RwLock<HashMap<String, Decimal>>>,
    lease_capital_limits: Arc<RwLock<HashMap<String, Decimal>>>,
    lease_window_pnl: Arc<RwLock<HashMap<String, Decimal>>>,
    instance_gate_notices: Arc<RwLock<HashMap<String, StrategyGateNotice>>>,
    /// 新开仓暂停门禁（与 `escape_exits_allowed` 物理隔离解耦！）。
    new_entries_paused: Arc<AtomicBool>,
    /// 只减仓/强平护盾（`<15%` 距离）/三屏障逃生退场允许标志（Kill-Switch、排空或控制面断连期间保持 `true`）。
    escape_exits_allowed: Arc<AtomicBool>,
    remote_kill_switch_latched: Arc<AtomicBool>,
    boot_wal_recovered: Arc<AtomicBool>,
    active_ws_streams: Arc<AtomicUsize>,
    ticks_processed: Arc<AtomicU64>,
    opportunities_detected: Arc<AtomicU64>,
    fills_total: Arc<AtomicU64>,
    rollbacks_total: Arc<AtomicU64>,
    queue_shed_total: Arc<AtomicU64>,
    realized_pnl_usd: Arc<RwLock<Decimal>>,
    signal_dedup: Arc<DashMap<String, (i64, Decimal)>>,
    /// 单腿方向型策略止损后同 `(instance_id, symbol)` 冷却截止时间戳（仅拦截新开仓，不影响逃生平仓）。
    directional_stop_cooldowns: Arc<DashMap<(String, String), i64>>,
    /// 实盘节点上纯 `shadow_paper` 核心扫描与跨洋发件箱节流时间戳，防止海量观测机会打满 2 核 CPU 与 Snappy 心跳流。
    last_shadow_core_scan_ms: Arc<std::sync::atomic::AtomicI64>,
    last_shadow_outbox_ms: Arc<std::sync::atomic::AtomicI64>,
    processed_command_acks: Arc<RwLock<BTreeMap<Uuid, WorkerControlCommandAck>>>,
    pending_command_acks: Arc<Mutex<Vec<WorkerControlCommandAck>>>,
    exec_actor_handles: Arc<Mutex<Vec<JoinHandle<()>>>>,
    mailbox_handles: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl WorkerExecutionNode {
    /// 创建纯内存 WAL 模式工作节点（仅限离线仿真/单测；`--mode live` 启动门禁必须调用 `try_new_with_wal_path`）。
    pub fn new(config_mgr: ConfigManager) -> Self {
        Self::new_with_wal_path(config_mgr, None)
    }

    /// 创建工作节点（当显式传入 `wal_path` 时绑定本地 `redb` 崩溃恢复 WAL 与持仓持久化钩子）。
    pub fn new_with_wal_path(config_mgr: ConfigManager, wal_path: Option<&Path>) -> Self {
        let wal = arb_oms::wal::ExecutionCrashWal::open(wal_path)
            .unwrap_or_else(|_| arb_oms::wal::ExecutionCrashWal::new_in_memory());
        Self::build_with_wal_instance(config_mgr, wal)
    }

    /// 严格故障闭合（Fail-Closed）构造工作节点：当 `redb` Crash-WAL 文件路径不可写或锁冲突时直接返回错误阻断实盘启动！
    pub fn try_new_with_wal_path(
        config_mgr: ConfigManager,
        wal_path: Option<&Path>,
    ) -> anyhow::Result<Self> {
        let wal = arb_oms::wal::ExecutionCrashWal::open(wal_path)?;
        Ok(Self::build_with_wal_instance(config_mgr, wal))
    }

    fn build_with_wal_instance(
        config_mgr: ConfigManager,
        exec_wal: arb_oms::wal::ExecutionCrashWal,
    ) -> Self {
        let cfg = config_mgr.get();
        let credential_vault = CredentialVault::from_env();
        let store = MarketStore::new();
        let enabled_ex = cfg.exchanges.enabled_exchanges();
        let is_live = cfg.execution_mode == ExecutionMode::Live;
        let portfolio = if is_live {
            AccountPortfolio::new_live()
        } else {
            AccountPortfolio::new_paper(&cfg.paper, &enabled_ex)
        };
        portfolio.set_live_mode_strict(is_live);

        let catalog = InstrumentCatalog::new();
        let risk_engine =
            RiskEngine::new_with_manager_and_catalog(config_mgr.clone(), Some(catalog.clone()));
        let strategy_engine = StrategyEngine::new(config_mgr.clone());

        let paper_executor =
            PaperExecutor::new_with_manager(store.clone(), config_mgr.clone(), portfolio.clone());
        let live_executor = LiveRestExecutor::new(
            config_mgr.clone(),
            credential_vault.clone(),
            store.clone(),
            portfolio.clone(),
        )
        .with_catalog(catalog.clone());
        let dynamic_exec = DynamicModeExecutor::new(
            config_mgr.clone(),
            paper_executor.clone(),
            live_executor.clone(),
        );
        let position_mgr = PositionManager::new_in_memory();
        position_mgr.attach_portfolio(portfolio.clone());
        position_mgr.attach_catalog(catalog.clone());
        if let Some(hook) = exec_wal.position_persist_hook() {
            position_mgr.attach_persist_hook(hook);
        }

        let oms = OmsAccountingEngine::new();
        let coordinator = ExecutionCoordinator::new_with_manager(
            Arc::new(dynamic_exec),
            risk_engine.clone(),
            store.clone(),
            config_mgr.clone(),
        );
        coordinator.attach_crash_wal(exec_wal.clone());
        coordinator.attach_credential_vault(credential_vault.clone());
        coordinator.attach_position_manager(position_mgr.clone());
        coordinator.attach_oms_accounting(oms.clone());
        coordinator.attach_catalog(catalog.clone());
        // 统一退场门禁：将 Crash-WAL、独立逃生限频与 OrderFsmRegistry 注入 PositionManager（P0 #8）
        position_mgr.attach_crash_wal(exec_wal.clone());
        position_mgr.attach_risk_engine(risk_engine.clone());
        position_mgr.attach_order_fsm(coordinator.order_fsm().clone());

        let cluster = ClusterRuntime::new(NodeRole::StrategyShard, cfg.cluster.worker_shards);
        let triangles: Vec<(String, String, String)> = cfg
            .strategies
            .triangular
            .cycles
            .iter()
            .map(|c| {
                (
                    c.leg1_symbol.clone(),
                    c.leg2_symbol.clone(),
                    c.leg3_symbol.clone(),
                )
            })
            .collect();
        let default_bindings = vec![
            ("core-spatial".to_string(), cfg.symbols.clone()),
            ("core-funding".to_string(), cfg.symbols.clone()),
            ("core-triangular".to_string(), cfg.symbols.clone()),
            ("core-dislocation".to_string(), cfg.symbols.clone()),
        ];
        cluster.symbol_index.rebuild(
            &cfg.symbols,
            &default_bindings,
            &triangles,
            cfg.cluster.worker_shards,
        );

        let active_streams_init = cfg.symbols.len() * enabled_ex.len();
        let ticks_processed = Arc::new(AtomicU64::new(0));
        store.attach_direct_router(cluster.clone(), Arc::clone(&ticks_processed));

        let quant_engine = QuantAlphaEngine::new();
        let needs_wal_gate =
            exec_wal.is_persistent() || !exec_wal.list_inflight_intents().is_empty();

        let node = Self {
            config_mgr,
            credential_vault,
            store,
            portfolio,
            catalog,
            risk_engine,
            strategy_engine,
            coordinator,
            exec_dispatcher: AsyncExecutionDispatcher::default(),
            paper_executor,
            live_executor,
            position_mgr,
            oms,
            sim_controller: SimulationController::new(),
            quant_engine,
            cluster,
            fencer: LeaseFencer::new(),
            outbox: ResilientOutbox::new(2048),
            exec_wal,
            observability: crate::observability::WorkerObservability::new(),
            leased_instances: Arc::new(ArcSwapOption::empty()),
            validation_store: Arc::new(arc_swap::ArcSwap::from_pointee(
                arb_types::ValidationStore::new(),
            )),
            admission_rejections: Arc::new(Mutex::new(
                arb_types::AdmissionRejectionTracker::default(),
            )),
            resident_exec_tx: Arc::new(RwLock::new(None)),
            verified_perps: Arc::default(),
            paused_new_order_instances: Arc::new(RwLock::new(HashSet::new())),
            locally_fault_paused_instances: Arc::new(RwLock::new(HashMap::new())),
            revoked_lease_instances: Arc::new(RwLock::new(HashSet::new())),
            account_fee_overrides: Arc::new(RwLock::new(HashMap::new())),
            lease_claimed_accounts: Arc::new(RwLock::new(HashMap::new())),
            lease_loss_budgets: Arc::new(RwLock::new(HashMap::new())),
            lease_capital_limits: Arc::new(RwLock::new(HashMap::new())),
            lease_window_pnl: Arc::new(RwLock::new(HashMap::new())),
            instance_gate_notices: Arc::new(RwLock::new(HashMap::new())),
            new_entries_paused: Arc::new(AtomicBool::new(needs_wal_gate)),
            escape_exits_allowed: Arc::new(AtomicBool::new(true)),
            remote_kill_switch_latched: Arc::new(AtomicBool::new(false)),
            boot_wal_recovered: Arc::new(AtomicBool::new(!needs_wal_gate)),
            active_ws_streams: Arc::new(AtomicUsize::new(active_streams_init)),
            ticks_processed,
            opportunities_detected: Arc::new(AtomicU64::new(0)),
            fills_total: Arc::new(AtomicU64::new(0)),
            rollbacks_total: Arc::new(AtomicU64::new(0)),
            queue_shed_total: Arc::new(AtomicU64::new(0)),
            realized_pnl_usd: Arc::new(RwLock::new(Decimal::ZERO)),
            signal_dedup: Arc::new(DashMap::new()),
            directional_stop_cooldowns: Arc::new(DashMap::new()),
            last_shadow_core_scan_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            last_shadow_outbox_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            processed_command_acks: Arc::new(RwLock::new(BTreeMap::new())),
            pending_command_acks: Arc::new(Mutex::new(Vec::new())),
            exec_actor_handles: Arc::new(Mutex::new(Vec::new())),
            mailbox_handles: Arc::new(Mutex::new(Vec::new())),
        };
        node.sync_catalog_funding_intervals_to_store();
        node
    }

    /// 绑定实时无锁交易所 RTT 探测器。
    pub fn attach_rtt_prober(&self, prober: ExchangeRttProber) {
        self.coordinator.attach_rtt_prober(prober);
    }

    /// 原子同步控制面下发的样本外验证与成本模型注册表（供 T0 `entry_admission` 无锁读取）。
    pub fn sync_validation_store(&self, store: arb_types::ValidationStore) {
        self.validation_store.store(Arc::new(store));
    }

    /// 读取当前生效的样本外模型与成本版本注册表快照。
    pub fn validation_store(&self) -> Arc<arb_types::ValidationStore> {
        self.validation_store.load_full()
    }

    /// 导出按 `(instance_id, reason)` 聚合的实盘开仓拒绝计数快照。
    pub fn admission_rejection_snapshot(&self) -> Vec<arb_types::AdmissionRejectionSummary> {
        self.admission_rejections.lock().snapshot()
    }

    /// 返回当前节点正在异步执行或驻留挂单中的真实交易腿数量。
    pub fn in_flight_legs_count(&self) -> usize {
        self.exec_dispatcher.in_flight_legs_count()
    }

    /// 返回因 64 槽有界执行队列打满而被背压安全丢弃的机会总数（零无界 `tokio::spawn`）。
    pub fn queue_shed_total(&self) -> u64 {
        self.queue_shed_total.load(Ordering::Relaxed)
    }

    /// 将合约目录同步到的真实资金费率结算周期（1h / 2h / 4h / 8h）镜像写入 `MarketStore`。
    pub fn sync_catalog_funding_intervals_to_store(&self) {
        for sp in self.catalog.list_specs() {
            if sp.instrument == InstrumentType::Perp && sp.funding_interval_hours > 0 {
                self.store.set_funding_interval_hours(
                    sp.exchange,
                    &sp.symbol,
                    sp.funding_interval_hours,
                );
            }
        }
    }

    pub fn from_system_config(cfg: SystemConfig) -> Self {
        Self::new(ConfigManager::new_in_memory(cfg))
    }

    /// 设置新开仓暂停开关（与 `escape_exits_allowed` 物理隔离；启动期 Crash-WAL 未恢复完成前强制保持 `true` 拒绝提前解封！）。
    pub fn set_paused(&self, paused: bool) {
        self.set_new_entries_paused(paused);
    }

    /// 设置新开仓暂停状态；若本地存在未决 Crash-WAL 条目且尚未执行启动恢复，拒绝解封新单！
    pub fn set_new_entries_paused(&self, paused: bool) {
        if !paused && self.requires_boot_wal_gate() {
            self.new_entries_paused.store(true, Ordering::SeqCst);
            return;
        }
        self.new_entries_paused.store(paused, Ordering::SeqCst);
    }

    fn requires_boot_wal_gate(&self) -> bool {
        !self.boot_wal_recovered.load(Ordering::SeqCst)
            && (self.exec_wal.is_persistent() || !self.exec_wal.list_inflight_intents().is_empty())
    }

    /// 判断当前节点是否已暂停一切新开仓（不影响 `<15%` 强平护盾与 `Reduce-Only` 只减仓逃生通道）。
    pub fn is_paused(&self) -> bool {
        self.is_new_entries_paused()
    }

    /// 判断新开仓门禁是否处于暂停态。
    pub fn is_new_entries_paused(&self) -> bool {
        self.new_entries_paused.load(Ordering::SeqCst)
    }

    /// 设置是否允许 `<15%` 强平护盾与 `Reduce-Only` 逃生退场（默认恒为 `true`，独立于 `new_entries_paused`）。
    pub fn set_escape_exits_allowed(&self, allowed: bool) {
        self.escape_exits_allowed.store(allowed, Ordering::SeqCst);
    }

    /// 判断当前节点是否允许执行只减仓风控逃生退场。
    pub fn are_escape_exits_allowed(&self) -> bool {
        self.escape_exits_allowed.load(Ordering::SeqCst)
    }

    /// 同步管控面全局紧急停机开关：开启时立即封锁新开仓、保持逃生退场畅通并异步撤销活跃驻留挂单；解除时绝不抹除 24h 真实回撤账本！
    pub fn sync_remote_kill_switch(&self, remote_active: bool, reason: Option<String>) {
        if remote_active {
            let was_latched = self
                .remote_kill_switch_latched
                .swap(true, Ordering::SeqCst);
            self.set_new_entries_paused(true);
            self.set_escape_exits_allowed(true);
            if !self.risk_engine.is_circuit_breaker_active() {
                self.risk_engine.trip_circuit_breaker(
                    reason.unwrap_or_else(|| "Cluster-wide global kill switch".to_string()),
                );
            }
            if !was_latched {
                self.spawn_immediate_resting_order_cancel(None);
            }
        } else if self
            .remote_kill_switch_latched
            .swap(false, Ordering::SeqCst)
            && self.risk_engine.is_circuit_breaker_active()
        {
            self.risk_engine.reset_circuit_breaker();
        }
    }

    /// 当处于 Tokio 运行时上下文且 `OrderFsmRegistry` 存在活跃开放挂单时，立即异步触发紧急撤单。
    pub fn spawn_immediate_resting_order_cancel(&self, instance_filter: Option<String>) {
        if self
            .coordinator
            .order_fsm()
            .active_open_orders(instance_filter.as_deref())
            .is_empty()
        {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let node = self.clone();
            handle.spawn(async move {
                let _ = node
                    .cancel_all_resting_orders(instance_filter.as_deref())
                    .await;
            });
        }
    }

    /// 并发撤销 `OrderFsmRegistry` 追踪的全部活跃驻留挂单（以及全局模式下的交易所开放挂单）。
    pub async fn cancel_all_resting_orders(&self, instance_filter: Option<&str>) -> usize {
        let mut canceled = self.coordinator.cancel_active_orders(instance_filter).await;
        if instance_filter.is_none() {
            let dyn_exec = self.dynamic_executor();
            canceled += dyn_exec.cancel_all_open_orders(None, None).await;
        }
        canceled
    }

    pub(super) fn dynamic_executor(&self) -> DynamicModeExecutor {
        DynamicModeExecutor::new(
            self.config_mgr.clone(),
            self.paper_executor.clone(),
            self.live_executor.clone(),
        )
    }

    /// 确保在水合 `CredentialVault` 子账户密钥之后、解封新开仓之前执行一次幂等的 `redb` Crash-WAL 崩溃恢复对账。
    pub async fn ensure_boot_wal_recovered_once(&self) {
        if !self.boot_wal_recovered.load(Ordering::SeqCst) {
            let recovered = self.recover_crash_wal_on_boot().await;
            if !recovered.is_empty() {
                info!(
                    recovered_intents = recovered.len(),
                    "Completed post-credential-hydration redb Crash-WAL reconciliation & orphan neutralization"
                );
            }
        }
    }

    /// 取出待随下一帧心跳或遥测上报给管控面的幂等控制指令确认回执列表。
    pub fn take_pending_command_acks(&self) -> Vec<WorkerControlCommandAck> {
        std::mem::take(&mut *self.pending_command_acks.lock())
    }

    /// 判断是否存在尚未上报给管控面的控制指令确认回执。
    pub fn has_pending_command_acks(&self) -> bool {
        !self.pending_command_acks.lock().is_empty()
    }

    /// 当心跳或遥测网络发送失败时，将未送达的控制指令确认回执无损放回队首等待重试。
    pub fn requeue_command_acks(&self, mut acks: Vec<WorkerControlCommandAck>) {
        if acks.is_empty() {
            return;
        }
        let mut guard = self.pending_command_acks.lock();
        for existing in guard.drain(..) {
            if !acks.iter().any(|a| a.command_id == existing.command_id) {
                acks.push(existing);
            }
        }
        *guard = acks;
    }

    /// 按 `command_id` 严格幂等执行管控面下推的毫秒级控制指令（`EmergencyKillSwitch` / `RevokeStrategyLease` / `UnwindPositions`），并将 `WorkerControlCommandAck` 入队回传！
    pub async fn process_control_commands(
        &self,
        node_id: &str,
        commands: &[WorkerControlCommand],
    ) -> Vec<WorkerControlCommandAck> {
        if commands.is_empty() {
            return Vec::new();
        }
        let mut out_acks = Vec::with_capacity(commands.len());
        for cmd in commands {
            let cmd_id = Self::command_id_of(cmd);
            if let Some(cached) = self.processed_command_acks.read().get(&cmd_id).cloned() {
                self.enqueue_command_ack(cached.clone());
                out_acks.push(cached);
                continue;
            }
            let ack = self.execute_single_control_command(node_id, cmd).await;
            {
                let mut cache = self.processed_command_acks.write();
                if cache.len() >= MAX_CACHED_COMMAND_ACKS {
                    if let Some(first_key) = cache.keys().next().copied() {
                        cache.remove(&first_key);
                    }
                }
                cache.insert(cmd_id, ack.clone());
            }
            self.enqueue_command_ack(ack.clone());
            out_acks.push(ack);
        }
        self.outbox.urgent_flush_notifier().notify_one();
        out_acks
    }

    fn command_id_of(cmd: &WorkerControlCommand) -> Uuid {
        match cmd {
            WorkerControlCommand::EmergencyKillSwitch { command_id, .. }
            | WorkerControlCommand::RevokeStrategyLease { command_id, .. }
            | WorkerControlCommand::UnwindPositions { command_id, .. } => *command_id,
        }
    }

    fn enqueue_command_ack(&self, ack: WorkerControlCommandAck) {
        let mut guard = self.pending_command_acks.lock();
        if !guard.iter().any(|a| a.command_id == ack.command_id) {
            guard.push(ack);
        }
    }

    async fn execute_single_control_command(
        &self,
        node_id: &str,
        cmd: &WorkerControlCommand,
    ) -> WorkerControlCommandAck {
        match cmd {
            WorkerControlCommand::EmergencyKillSwitch {
                command_id,
                active,
                cancel_all_open_orders,
                reason,
            } => {
                self.sync_remote_kill_switch(*active, Some(reason.clone()));
                if *active {
                    self.set_new_entries_paused(true);
                    self.set_escape_exits_allowed(true);
                }
                let canceled = if *active && *cancel_all_open_orders {
                    self.cancel_all_resting_orders(None).await
                } else {
                    0
                };
                WorkerControlCommandAck {
                    command_id: *command_id,
                    node_id: node_id.to_string(),
                    node_lease_epoch: self.fencer.current_epoch(),
                    instance_id: None,
                    revoked_lease_epoch: None,
                    success: true,
                    closed_legs_count: 0,
                    canceled_orders_count: canceled,
                    message: format!(
                        "EmergencyKillSwitch(active={}) applied; escape exits remain enabled",
                        active
                    ),
                    completed_at_ms: Utc::now().timestamp_millis(),
                }
            }
            WorkerControlCommand::RevokeStrategyLease {
                command_id,
                instance_id,
                revoked_lease_epoch,
                cancel_resting_orders,
                reason,
            } => {
                self.revoked_lease_instances
                    .write()
                    .insert(instance_id.clone());
                self.locally_fault_paused_instances
                    .write()
                    .remove(instance_id);
                self.paused_new_order_instances
                    .write()
                    .insert(instance_id.clone());
                self.verified_perps.write().remove(instance_id);
                self.portfolio.release_perp_claims_for_instance(instance_id);
                let now_ms = Utc::now().timestamp_millis();
                self.record_instance_gate_notice(
                    instance_id,
                    "lease_revoked_fenced",
                    reason.clone(),
                    now_ms,
                );
                let canceled = if *cancel_resting_orders {
                    self.cancel_all_resting_orders(Some(instance_id)).await
                } else {
                    0
                };
                let drain_deadline = Instant::now() + Duration::from_millis(500);
                while self.in_flight_legs_count() > 0 && Instant::now() < drain_deadline {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                WorkerControlCommandAck {
                    command_id: *command_id,
                    node_id: node_id.to_string(),
                    node_lease_epoch: self.fencer.current_epoch(),
                    instance_id: Some(instance_id.clone()),
                    revoked_lease_epoch: Some(*revoked_lease_epoch),
                    success: true,
                    closed_legs_count: 0,
                    canceled_orders_count: canceled,
                    message: format!(
                        "Strategy lease {} fenced and drained at epoch {}",
                        instance_id, revoked_lease_epoch
                    ),
                    completed_at_ms: Utc::now().timestamp_millis(),
                }
            }
            WorkerControlCommand::UnwindPositions {
                command_id,
                instance_id,
                account_id,
                exchange,
                symbol,
                close_perp,
                liquidate_spot,
                max_slippage_bps: _,
                reason,
            } => {
                self.execute_unwind_positions_command(
                    node_id,
                    *command_id,
                    instance_id.as_deref(),
                    account_id.as_deref(),
                    *exchange,
                    symbol.as_deref(),
                    (*close_perp, *liquidate_spot),
                    reason,
                )
                .await
            }
        }
    }

    /// 返回当前已挂载策略实例租约快照，供后台冷平面执行器只读遍历。
    pub(crate) fn leased_instances_snapshot(&self) -> Option<Arc<Vec<StrategyAssignmentLease>>> {
        self.leased_instances.load_full()
    }

    /// 针对 K 线实盘信号触发的出场或反手，按单腿 `reduceOnly` 平仓并统一回写成交、风控亏损预算与发件箱。
    ///
    /// 返回仍未确认清零的同实例同币对方向型持仓数量。
    pub(crate) async fn close_kline_live_directional_position(
        &self,
        instance_id: &str,
        venue: ExchangeId,
        symbol: &str,
    ) -> usize {
        let (fallback_scoped, _) = self.resolve_exclusive_unwind_scopes(
            Some(instance_id),
            None,
            Some(venue),
            Some(symbol),
        );
        let dyn_exec: Arc<dyn ExchangeExecutor> = Arc::new(self.dynamic_executor());
        let (dir_reports, remaining_dir) = self
            .position_mgr
            .force_close_directional_positions_with_vault(
                Some(instance_id),
                Some(venue),
                Some(symbol),
                (true, false),
                &self.store,
                dyn_exec,
                Some(&self.credential_vault),
                &fallback_scoped,
                "KLINE_SIGNAL_EXIT",
            )
            .await;
        for rep in dir_reports {
            self.record_closed_directional_outcome(rep);
        }
        remaining_dir
    }

    /// 为强制平仓解析策略关联的子账户映射以及可安全执行交易所级直连撤单/清仓的独占 `(交易所, 子账户, 币对列表)` 作用域。
    fn resolve_exclusive_unwind_scopes(
        &self,
        instance_id: Option<&str>,
        account_id: Option<&str>,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
    ) -> (
        std::collections::BTreeMap<ExchangeId, String>,
        Vec<(ExchangeId, String, Vec<String>)>,
    ) {
        let mut fallback_scoped = std::collections::BTreeMap::new();
        let mut exclusive_scopes: Vec<(ExchangeId, String, Vec<String>)> = Vec::new();
        let leases_arc = self.leased_instances.load_full();
        let leases_slice: &[StrategyAssignmentLease] =
            leases_arc.as_deref().map(Vec::as_slice).unwrap_or(&[]);

        if let Some(inst) = instance_id {
            let target_lease = leases_slice.iter().find(|l| l.instance_id == inst);
            let mut ex_to_acc: std::collections::BTreeMap<ExchangeId, String> =
                std::collections::BTreeMap::new();
            let mut candidate_syms: Vec<String> = Vec::new();
            if let Some(lease) = target_lease {
                candidate_syms = lease.symbols.clone();
                for (k, acc) in &lease.claimed_accounts {
                    if let Some((ex_raw, _)) = k.split_once(':') {
                        if let Some(ex) = ExchangeId::ALL
                            .iter()
                            .copied()
                            .find(|e| e.as_str().eq_ignore_ascii_case(ex_raw))
                        {
                            ex_to_acc.entry(ex).or_insert_with(|| acc.clone());
                        }
                    }
                }
                for acc in &lease.account_ids {
                    for ex in &lease.allowed_exchanges {
                        if self
                            .credential_vault
                            .all_configured_accounts_for(*ex)
                            .iter()
                            .any(|c| c.account_id == *acc)
                        {
                            ex_to_acc.entry(*ex).or_insert_with(|| acc.clone());
                        }
                    }
                }
            }
            if let Some(explicit_acc) = account_id.filter(|s| !s.trim().is_empty()) {
                for ex in ExchangeId::ALL {
                    if exchange_filter.is_none_or(|f| f == ex)
                        && self
                            .credential_vault
                            .all_configured_accounts_for(ex)
                            .iter()
                            .any(|c| c.account_id == explicit_acc)
                    {
                        ex_to_acc.insert(ex, explicit_acc.to_string());
                    }
                }
            }
            if let Some(sym) = symbol_filter.filter(|s| !s.trim().is_empty()) {
                candidate_syms = vec![sym.to_uppercase()];
            }
            for (ex, acc) in &ex_to_acc {
                if exchange_filter.is_some_and(|f| f != *ex) {
                    continue;
                }
                fallback_scoped.insert(*ex, acc.clone());
                let exclusive_syms: Vec<String> = candidate_syms
                    .iter()
                    .filter(|sym| {
                        !leases_slice.iter().any(|other| {
                            other.instance_id != inst
                                && other.enabled
                                && other.symbols.iter().any(|s| s.eq_ignore_ascii_case(sym))
                                && (other.account_ids.iter().any(|a| a == acc)
                                    || other.claimed_accounts.values().any(|a| a == acc))
                        })
                    })
                    .cloned()
                    .collect();
                if !exclusive_syms.is_empty() {
                    exclusive_scopes.push((*ex, acc.clone(), exclusive_syms));
                }
            }
        } else if let Some(explicit_acc) = account_id.filter(|s| !s.trim().is_empty()) {
            let syms = symbol_filter
                .filter(|s| !s.trim().is_empty())
                .map(|s| vec![s.to_uppercase()])
                .unwrap_or_default();
            for ex in ExchangeId::ALL {
                if exchange_filter.is_none_or(|f| f == ex)
                    && self
                        .credential_vault
                        .all_configured_accounts_for(ex)
                        .iter()
                        .any(|c| c.account_id == explicit_acc)
                {
                    fallback_scoped.insert(ex, explicit_acc.to_string());
                    exclusive_scopes.push((ex, explicit_acc.to_string(), syms.clone()));
                }
            }
        }
        (fallback_scoped, exclusive_scopes)
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_unwind_positions_command(
        &self,
        node_id: &str,
        command_id: Uuid,
        instance_id: Option<&str>,
        account_id: Option<&str>,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
        (close_perp, liquidate_spot): (bool, bool),
        reason: &str,
    ) -> WorkerControlCommandAck {
        if let Some(inst) = instance_id {
            // 管控面下发平仓指令前已在数据库将 pause_new_orders 置为 true；此处仅做瞬态本地围栏，绝不写入永久故障锁以免阻断后续恢复接单。
            self.pause_instance_new_orders_transient(inst);
        }
        let is_live = self.config_mgr.get().execution_mode == arb_config::ExecutionMode::Live;
        let (fallback_scoped, exclusive_scopes) = self.resolve_exclusive_unwind_scopes(
            instance_id,
            account_id,
            exchange_filter,
            symbol_filter,
        );
        let mut canceled = self.cancel_all_resting_orders(instance_id).await;
        if is_live && instance_id.is_some() {
            for (ex, acc_id, syms) in &exclusive_scopes {
                let scope_map = HashMap::from([(*ex, acc_id.clone())]);
                for sym in syms {
                    canceled += self
                        .credential_vault
                        .with_scoped_accounts(
                            scope_map.clone(),
                            self.live_executor
                                .cancel_all_open_orders(Some(*ex), Some(sym.as_str())),
                        )
                        .await;
                }
            }
        }
        let dyn_exec: Arc<dyn ExchangeExecutor> = Arc::new(self.dynamic_executor());
        let mut closed_legs = 0usize;
        let mut all_ok = true;
        let mut err_notes: Vec<String> = Vec::new();

        let open_hedged = self.position_mgr.all_positions();
        for pos in open_hedged {
            if pos.status != arb_oms::positions::PositionStatus::Open {
                continue;
            }
            if let Some(inst) = instance_id {
                if !pos.opening_strategy_ids.iter().any(|s| s == inst) {
                    continue;
                }
            }
            if let Some(ex) = exchange_filter {
                if pos.exchange != ex && pos.short_venue() != ex {
                    continue;
                }
            }
            if let Some(sym) = symbol_filter {
                if !pos.symbol.eq_ignore_ascii_case(sym) {
                    continue;
                }
            }
            if !close_perp && pos.long_instrument == InstrumentType::Perp {
                continue;
            }
            if !liquidate_spot && pos.long_instrument == InstrumentType::Spot && !close_perp {
                continue;
            }
            let mut scoped = self.resolve_scoped_accounts_for_hedged_position(&pos);
            if let Some(acc) = account_id.filter(|s| !s.trim().is_empty()) {
                for ex in [pos.exchange, pos.short_venue()] {
                    if exchange_filter.is_none_or(|f| f == ex) {
                        scoped.insert(ex, acc.to_string());
                    }
                }
            }
            let close_fut = self.position_mgr.close_position_with_vault(
                pos.id,
                Arc::clone(&dyn_exec),
                Some(&self.store),
                Some(&self.portfolio),
                Some(&self.credential_vault),
                format!("ControlCommand::UnwindPositions: {reason}"),
            );
            let res = if scoped.is_empty() {
                close_fut.await
            } else {
                self.credential_vault
                    .with_scoped_accounts(scoped, close_fut)
                    .await
            };
            match res {
                Ok((closed, rep)) => {
                    closed_legs += rep.leg_results.len();
                    self.record_closed_position_outcome(&closed, rep);
                }
                Err(err) => {
                    all_ok = false;
                    err_notes.push(format!("hedged {}: {}", pos.symbol, err));
                }
            }
        }

        let (dir_reports, remaining_dir) = self
            .position_mgr
            .force_close_directional_positions_with_vault(
                instance_id,
                exchange_filter,
                symbol_filter,
                (close_perp, liquidate_spot),
                &self.store,
                Arc::clone(&dyn_exec),
                Some(&self.credential_vault),
                &fallback_scoped,
                "FORCE_UNWIND",
            )
            .await;
        for rep in dir_reports {
            closed_legs += rep.leg_results.len();
            self.record_closed_directional_outcome(rep);
        }
        if remaining_dir > 0 {
            all_ok = false;
            err_notes.push(format!("remaining_directional_positions={}", remaining_dir));
        }

        if is_live && close_perp {
            for (ex, acc_id, syms) in &exclusive_scopes {
                let sym_allow = (!syms.is_empty()).then_some(syms.as_slice());
                let scope_map = HashMap::from([(*ex, acc_id.clone())]);
                let flatten_rep = self
                    .credential_vault
                    .with_scoped_accounts(
                        scope_map,
                        self.live_executor
                            .flatten_scoped_live_perp_positions(&[*ex], sym_allow, &[]),
                    )
                    .await;
                closed_legs += flatten_rep.binance_closed
                    + flatten_rep.hyperliquid_closed
                    + flatten_rep.other_closed;
                if !flatten_rep.errors.is_empty() {
                    all_ok = false;
                    err_notes.extend(flatten_rep.errors);
                }
            }
        }

        let detail_suffix = if err_notes.is_empty() {
            String::new()
        } else {
            format!("; errors=[{}]", err_notes.join(" | "))
        };
        WorkerControlCommandAck {
            command_id,
            node_id: node_id.to_string(),
            node_lease_epoch: self.fencer.current_epoch(),
            instance_id: instance_id.map(str::to_string),
            revoked_lease_epoch: None,
            success: all_ok,
            closed_legs_count: closed_legs,
            canceled_orders_count: canceled,
            message: format!(
                "UnwindPositions finished (closed_legs={}, canceled_orders={}, remaining_dir={}, ok={}){}",
                closed_legs, canceled, remaining_dir, all_ok, detail_suffix
            ),
            completed_at_ms: Utc::now().timestamp_millis(),
        }
    }

    pub fn arm_rollback_drill(&self) {
        self.paper_executor.arm_one_shot_leg_failure(1);
    }

    pub fn processed_ticks_total(&self) -> u64 {
        self.ticks_processed.load(Ordering::Relaxed)
    }

    pub fn opportunities_total(&self) -> u64 {
        self.opportunities_detected.load(Ordering::Relaxed)
    }

    pub fn fills_total(&self) -> u64 {
        self.fills_total.load(Ordering::Relaxed)
    }

    pub fn rollbacks_total(&self) -> u64 {
        self.rollbacks_total.load(Ordering::Relaxed)
    }

    pub fn cumulative_pnl_usd(&self) -> Decimal {
        *self.realized_pnl_usd.read()
    }

    pub fn active_ws_streams_count(&self) -> usize {
        self.active_ws_streams.load(Ordering::Relaxed)
    }

    /// 返回本节点当前无锁生效的 GBDT 模型代数（模型由 `arb-data-node` 训练并经管控面广播下发）。
    pub fn active_gbdt_generation(&self) -> u64 {
        self.quant_engine.active_gbdt_generation()
    }

    pub fn rebuild_shard_index(
        &self,
        leased_symbols: &[String],
        strategy_bindings: &[(String, Vec<String>)],
    ) {
        let cfg = self.config_mgr.get();
        let triangles: Vec<(String, String, String)> = cfg
            .strategies
            .triangular
            .cycles
            .iter()
            .map(|c| {
                (
                    c.leg1_symbol.clone(),
                    c.leg2_symbol.clone(),
                    c.leg3_symbol.clone(),
                )
            })
            .collect();
        self.cluster.symbol_index.rebuild(
            leased_symbols,
            strategy_bindings,
            &triangles,
            self.cluster.shard_count(),
        );
        let venue_cnt = cfg.exchanges.enabled_exchanges().len().max(1);
        self.active_ws_streams
            .store(leased_symbols.len() * venue_cnt, Ordering::Relaxed);
    }

    /// 启动期执行 `redb` 崩溃恢复日志对账：平掉孤儿残腿、冻结出事策略，并将已完整建仓的遗留单腿/双腿头寸回灌至 `PositionManager` 与 `ResilientOutbox`！
    pub async fn recover_crash_wal_on_boot(&self) -> Vec<arb_oms::wal::OrphanRecoveryReport> {
        let dyn_exec = self.dynamic_executor();
        let reports = self
            .exec_wal
            .recover_orphaned_intents_on_boot_with_vault(&dyn_exec, Some(&self.credential_vault))
            .await;
        let now_ms = Utc::now().timestamp_millis();
        let leases_snap = self.leased_instances.load_full();
        for rep in &reports {
            if rep.paused_instance {
                if let Some(ref inst_id) = rep.instance_id {
                    self.pause_instance_new_orders(inst_id);
                    self.record_instance_gate_notice(
                        inst_id,
                        "crash_wal_orphan_paused",
                        rep.summary.clone(),
                        now_ms,
                    );
                }
            }
            let target_lev = rep
                .instance_id
                .as_deref()
                .and_then(|id| {
                    leases_snap
                        .as_deref()
                        .and_then(|list| list.iter().find(|l| l.instance_id == id))
                        .map(|l| l.target_leverage)
                })
                .unwrap_or(Decimal::ONE);
            if !rep.recovered_open_legs.is_empty() {
                self.position_mgr
                    .rehydrate_recovered_wal_intent(rep, &self.store, target_lev);
            }
            if rep.flattened_qty > Decimal::ZERO
                || rep.critical_alert
                || !rep.recovered_open_legs.is_empty()
            {
                let wal_exec_rep = self.build_wal_recovery_execution_report(rep, now_ms);
                self.outbox
                    .enqueue_execution(wal_exec_rep, rep.instance_id.as_deref());
            }
        }
        self.boot_wal_recovered.store(true, Ordering::SeqCst);
        reports
    }

    fn build_wal_recovery_execution_report(
        &self,
        rep: &arb_oms::wal::OrphanRecoveryReport,
        now_ms: i64,
    ) -> ExecutionReport {
        let legs: Vec<LegExecutionResult> = rep
            .recovered_open_legs
            .iter()
            .enumerate()
            .map(|(idx, l)| LegExecutionResult {
                leg_index: idx,
                exchange: l.request.exchange,
                account_id: rep
                    .scoped_accounts
                    .get(&l.request.exchange)
                    .filter(|s| !s.trim().is_empty())
                    .cloned(),
                symbol: l.request.symbol.clone(),
                instrument: l.request.instrument,
                side: l.request.side,
                requested_qty: l.request.quantity,
                filled_qty: l.net_filled_qty,
                avg_fill_price: l.avg_fill_price,
                fee_usd: Decimal::ZERO,
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                quote_to_usd_fx: self
                    .store
                    .try_venue_quote_to_usdt_rate_at(l.request.exchange, &l.request.symbol, now_ms)
                    .filter(|r| *r > Decimal::ZERO),
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: None,
                error: None,
                latency_us: 0,
                execution_microstructure: None,
            })
            .collect();
        let status = match rep.final_phase {
            arb_oms::wal::WalIntentPhase::CompletedClean => ExecutionStatus::Filled,
            arb_oms::wal::WalIntentPhase::OrphanFlattenedOnRecovery => ExecutionStatus::RolledBack,
            _ => ExecutionStatus::RollbackFailed,
        };
        ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: Uuid::new_v4(),
            execution_instance_id: rep.instance_id.clone(),
            opportunity_id: rep.intent_id,
            round_trip_id: rep.intent_id,
            execution_role: arb_types::ExecutionRole::Rollback,
            cost_model_version: None,
            strategy: rep.strategy,
            summary: format!("[CRASH_WAL_RECOVERY] {}", rep.summary),
            status,
            notional_usd: Decimal::ZERO,
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: Decimal::ZERO,
            leg_results: legs,
            rollback_results: Vec::new(),
            total_latency_us: 0,
            timestamp_ms: now_ms,
            notes: format!("[CRASH_WAL_RECOVERY:{:?}] {}", rep.final_phase, rep.summary),
        }
    }

    /// 惰性确保 64 槽有界常驻执行 Actor 池已启动，彻底消除热路径无界 `tokio::spawn` 回退！
    pub(super) fn ensure_resident_actor_pool(&self) -> Option<mpsc::Sender<tick_evaluator::PreparedExecutionPlan>> {
        if let Some(tx) = self.resident_exec_tx.read().clone() {
            if !tx.is_closed() {
                return Some(tx);
            }
        }
        let Ok(rt_handle) = tokio::runtime::Handle::try_current() else {
            return None;
        };
        let mut tx_guard = self.resident_exec_tx.write();
        if let Some(ref existing) = *tx_guard {
            if !existing.is_closed() {
                return Some(existing.clone());
            }
        }
        let (tx, rx) =
            mpsc::channel::<tick_evaluator::PreparedExecutionPlan>(RESIDENT_EXEC_QUEUE_CAP);
        *tx_guard = Some(tx.clone());
        let shared_rx = Arc::new(tokio::sync::Mutex::new(rx));
        let mut actor_guard = self.exec_actor_handles.lock();
        actor_guard.retain(|h| !h.is_finished());
        for _ in 0..RESIDENT_EXEC_ACTORS {
            let actor_node = self.clone();
            let actor_rx = Arc::clone(&shared_rx);
            actor_guard.push(rt_handle.spawn(async move {
                loop {
                    let next_plan = {
                        let mut lock = actor_rx.lock().await;
                        lock.recv().await
                    };
                    let Some(plan) = next_plan else {
                        break;
                    };
                    actor_node.execute_prepared_plan(plan).await;
                }
            }));
        }
        Some(tx)
    }

    pub(super) fn spawn_shard_workers(&self) {
        {
            let mut mb_guard = self.mailbox_handles.lock();
            for h in mb_guard.drain(..) {
                h.abort();
            }
        }
        let _ = self.ensure_resident_actor_pool();
        let mut mb_guard = self.mailbox_handles.lock();
        for mailbox in self.cluster.preallocated_mailboxes().iter() {
            let node = self.clone();
            let mb = Arc::clone(mailbox);
            mb_guard.push(tokio::spawn(async move {
                loop {
                    let dirty_batch = mb.wait_for_dirty_batch(24).await;
                    let t0 = Instant::now();
                    node.dispatch_dirty_batch_to_resident_pool(&dirty_batch);
                    mb.record_batch_evaluated(
                        dirty_batch.len() as u64,
                        t0.elapsed().as_micros() as u64,
                    );
                }
            }));
        }
    }

    /// 优雅停机（`SIGTERM` / `SIGINT`）排空协议：
    /// 1) 立即锁死租约围栏与新开仓门禁；
    /// 2) 停止分片邮箱取数并关闭 64 槽有界执行队列入口；
    /// 3) 并发撤销 `OrderFsmRegistry` 中全部驻留挂单；
    /// 4) 等待正在对冲中的常驻双腿执行 Actor 在 `grace_timeout`（如 `3,000ms`）内自然收敛（严禁在对冲半途暴力 `abort()`！）；
    /// 5) 排空遥测入口队列并同步刷盘列式 Parquet 特征写入器。
    pub async fn graceful_shutdown_drain(&self, grace_timeout: Duration) {
        info!(
            grace_ms = grace_timeout.as_millis() as u64,
            in_flight_legs = self.in_flight_legs_count(),
            "Initiating graceful worker shutdown drain: fencing new entries, canceling resting orders & awaiting in-flight actors"
        );
        self.fencer.fence_immediately();
        self.set_new_entries_paused(true);

        {
            let mut mb_guard = self.mailbox_handles.lock();
            for h in mb_guard.drain(..) {
                h.abort();
            }
        }
        let _ = self.resident_exec_tx.write().take();

        let _ = self.cancel_all_resting_orders(None).await;

        let actor_handles: Vec<JoinHandle<()>> = {
            let mut ag = self.exec_actor_handles.lock();
            ag.drain(..).collect()
        };
        let drain_fut = async move {
            for mut h in actor_handles {
                let _ = (&mut h).await;
            }
        };
        if tokio::time::timeout(grace_timeout, drain_fut).await.is_err() {
            warn!(
                remaining_in_flight_legs = self.in_flight_legs_count(),
                "Graceful shutdown drain reached timeout ceiling"
            );
        }

        self.outbox.drain_ingress_and_spawn_probes(false);
    }

    /// 启动实盘执行引擎后台守护任务，并将 6 所私有实时账户流（`PrivateUserStreamHub`）桥接驱动至 `OrderFsmRegistry`！
    pub fn spawn_execution_daemons(&self, shutdown: watch::Receiver<bool>) -> Vec<JoinHandle<()>> {
        let mut handles = self.live_executor.spawn_low_latency_daemons(shutdown.clone());
        let mut ws_rx = self.live_executor.user_stream_hub().subscribe();
        let mut ws_sd = shutdown;
        let fsm = self.coordinator.order_fsm().clone();
        handles.push(tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = ws_sd.changed() => break,
                    evt_res = ws_rx.recv() => {
                        match evt_res {
                            Ok(PrivateUserStreamEvent::OrderUpdate {
                                client_order_id,
                                exchange_order_id,
                                venue_status,
                                filled_qty,
                                avg_fill_price,
                                fee_usd,
                                is_terminal,
                                timestamp_ms,
                                ..
                            }) => {
                                let next_state = map_ws_venue_status_to_fsm(
                                    &venue_status,
                                    filled_qty,
                                    is_terminal,
                                );
                                let _ = fsm.apply_update_input(
                                    &client_order_id,
                                    OrderFsmUpdateInput {
                                        exchange_order_id: (!exchange_order_id.is_empty())
                                            .then_some(exchange_order_id.as_str()),
                                        next_state,
                                        reported_cum_filled: filled_qty,
                                        reported_avg_px: avg_fill_price,
                                        reported_cum_fee_usd: fee_usd,
                                        event_ts_ms: timestamp_ms,
                                    },
                                );
                            }
                            Ok(_) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            }
        }));
        handles
    }

    /// 立即处置对账发现的单腿强平/ADL 非对称裸露警报：暂停出事策略并平掉残存裸腿！
    pub async fn process_pending_asymmetric_unwinds(&self) -> Vec<ExecutionReport> {
        let alerts = self.position_mgr.drain_asymmetric_leg_alerts();
        if alerts.is_empty() {
            return Vec::new();
        }
        let now_ms = Utc::now().timestamp_millis();
        let dyn_exec: Arc<dyn ExchangeExecutor> = Arc::new(self.dynamic_executor());
        let mut reports = Vec::with_capacity(alerts.len());
        for mut alert in alerts {
            for inst_id in &alert.opening_strategy_ids {
                self.pause_instance_new_orders(inst_id);
                self.record_instance_gate_notice(
                    inst_id,
                    "asymmetric_single_leg_adl_paused",
                    format!(
                        "{} 检测到单腿强平/ADL 消失（缺失={}，残存={}），已暂停新单并紧急平掉残存裸腿",
                        alert.symbol, alert.missing_exchange, alert.surviving_exchange
                    ),
                    now_ms,
                );
                let _ = self.cancel_all_resting_orders(Some(inst_id)).await;
            }
            if !self.are_escape_exits_allowed() {
                continue;
            }
            if alert
                .opening_strategy_ids
                .iter()
                .any(|id| self.is_instance_lease_revoked(id))
            {
                continue;
            }
            if alert.scoped_accounts.is_empty() {
                if let Some(pos) = self
                    .position_mgr
                    .all_positions()
                    .into_iter()
                    .find(|p| p.id == alert.position_id)
                {
                    alert.scoped_accounts = self
                        .resolve_scoped_accounts_for_hedged_position(&pos)
                        .into_iter()
                        .collect();
                }
            }
            let rep = self
                .position_mgr
                .unwind_asymmetric_surviving_leg(
                    &alert,
                    &self.store,
                    Arc::clone(&dyn_exec),
                    Some(&self.credential_vault),
                )
                .await;
            *self.realized_pnl_usd.write() += rep.realized_pnl_usd;
            self.oms.record_execution_attribution(&rep);
            let owner = alert.opening_strategy_ids.first().map(String::as_str);
            self.outbox.enqueue_execution(rep.clone(), owner);
            reports.push(rep);
        }
        reports
    }

    /// 执行一轮完整的持仓盯市与逃生退场检查：即使 `new_entries_paused == true`（Kill-Switch / 排空 / 控制面断连），`<15%` 强平护盾、单腿 ADL 残腿平仓与 `Reduce-Only` 风险收敛退场依然保持畅通！
    pub async fn evaluate_and_execute_lifecycle_exits(&self) {
        let _ = self.process_pending_asymmetric_unwinds().await;
        if !self.are_escape_exits_allowed() {
            return;
        }
        // 按 `(position_id, settlement_ts)` 幂等结算整点离散资金费，避免 Worker 侧 `accrued_funding_usd` 恒为 0 且杜绝高频脉冲重复计息（P0 #7）
        let _ = self
            .position_mgr
            .settle_funding_interval(&self.store, &self.portfolio);
        let auto_exit_ids = self.position_mgr.mark_to_market(
            &self.store,
            self.config_mgr
                .get()
                .strategies
                .funding
                .auto_exit_annualized_yield_pct,
        );
        let entries_paused = self.is_new_entries_paused();
        let dyn_exec: Arc<dyn ExchangeExecutor> = Arc::new(self.dynamic_executor());
        let all_open = self.position_mgr.all_positions();

        for pos_id in auto_exit_ids {
            let Some(pos) = all_open.iter().find(|p| p.id == pos_id) else {
                continue;
            };
            if pos
                .opening_strategy_ids
                .iter()
                .any(|id| self.is_instance_lease_revoked(id))
            {
                continue;
            }
            // 在 Kill-Switch / 排空 / 控制面失联暂停新单期间，放行 <15% 强平护盾与全部非吃息对冲仓（基差/双永续/挂单/插针）的 ExitPlan 只减仓收敛退场
            if entries_paused
                && pos.distance_to_liq_pct >= dec!(15.0)
                && pos.is_funding()
            {
                continue;
            }
            let scoped_accounts = self.resolve_scoped_accounts_for_hedged_position(pos);
            let close_fut = self.position_mgr.close_position_with_vault(
                pos_id,
                Arc::clone(&dyn_exec),
                Some(&self.store),
                Some(&self.portfolio),
                Some(&self.credential_vault),
                "Auto-lifecycle exit: basis converged/stopped, APR collapsed, or Perp Margin Shield (<15% dist)",
            );
            let close_res = if scoped_accounts.is_empty() {
                close_fut.await
            } else {
                self.credential_vault
                    .with_scoped_accounts(scoped_accounts, close_fut)
                    .await
            };
            if let Ok((closed, close_report)) = close_res {
                self.record_closed_position_outcome(&closed, close_report);
                info!(
                    position_id = %closed.id,
                    symbol = %closed.symbol,
                    archetype = %closed.position_archetype,
                    net_pnl_usd = %closed.net_pnl_usd,
                    "arb-worker 自动完成对冲持仓收敛/强平护盾逃生平仓闭环"
                );
            }
        }

        let dir_closes = self
            .position_mgr
            .settle_due_directional_positions_with_vault(
                &self.store,
                dyn_exec,
                Some(&self.credential_vault),
            )
            .await;
        for dir_rep in dir_closes {
            info!(
                summary = %dir_rep.summary,
                pnl_usd = %dir_rep.realized_pnl_usd,
                "arb-worker 自动完成单腿量化持仓三屏障子账户平仓闭环"
            );
            self.record_closed_directional_outcome(dir_rep);
        }
    }

    /// 启动分片执行工作池与后台盯市/健康脉冲守护协程。
    pub fn spawn_runtime_loop(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        self.spawn_shard_workers();
        let node = self.clone();
        tokio::spawn(async move {
            info!(
                shards = node.cluster.shard_count(),
                "arb-worker 4-Plane Sharded Execution Loop started (Direct-to-Shard Zero-Copy Router)"
            );
            let mut pulse_ticks = 0u64;
            let mut pulse_interval = tokio::time::interval(Duration::from_secs(2));
            pulse_interval.tick().await;
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        let mut mb_guard = node.mailbox_handles.lock();
                        for h in mb_guard.drain(..) {
                            h.abort();
                        }
                        break;
                    }
                    _ = pulse_interval.tick() => {
                        pulse_ticks += 1;
                        node.evaluate_and_execute_lifecycle_exits().await;
                        if pulse_ticks.is_multiple_of(30) {
                            node.emit_health_pulse_log();
                        }
                    }
                }
            }
        })
    }

    pub(super) fn emit_health_pulse_log(&self) {
        let leased_cnt = self
            .leased_instances
            .load()
            .as_ref()
            .map_or(0, |v| v.len());
        let hp = self.observability.sample_host_perf();
        let c_snap = self.cluster.snapshot();
        let max_eval_us = c_snap
            .sandboxes
            .iter()
            .map(|s| s.max_eval_us)
            .max()
            .unwrap_or(0);
        let sla_breaches: u64 = c_snap.sandboxes.iter().map(|s| s.sla_breaches_total).sum();
        let sb_panics: u64 = c_snap.sandboxes.iter().map(|s| s.panics_caught_total).sum();
        info!(
            ticks_processed = self.processed_ticks_total(),
            live_books = self.store.books_len(),
            live_funding = self.store.funding_len(),
            leased_strategies = leased_cnt,
            opportunities_detected = self.opportunities_total(),
            fills_total = self.fills_total(),
            queue_shed = self.queue_shed_total(),
            cpu_pct = hp.cpu_load_per_core_pct,
            mem_pct = hp.host_mem_used_pct,
            swap_mb = hp.host_swap_used_mb,
            rss_mb = hp.process_rss_mb,
            fds = hp.open_fds_count,
            max_eval_us = max_eval_us,
            sla_breaches = sla_breaches,
            panics = self.observability.runtime_panics_total() + sb_panics,
            lagged = self.observability.broadcast_lagged_total(),
            new_entries_paused = self.is_new_entries_paused(),
            escape_exits_allowed = self.are_escape_exits_allowed(),
            "arb-worker 执行节点运行健康与性能脉冲"
        );
    }

    pub fn export_prometheus_metrics(&self, node_id: &str, region: &str) -> String {
        let hp = self.observability.sample_host_perf();
        let sb_panics: u64 = self
            .cluster
            .snapshot()
            .sandboxes
            .iter()
            .map(|s| s.panics_caught_total)
            .sum();
        format!(
            "# TYPE arb_worker_shards gauge\n\
             arb_worker_shards{{node_id=\"{node_id}\",region=\"{region}\"}} {shards}\n\
             # TYPE arb_worker_lease_epoch gauge\n\
             arb_worker_lease_epoch{{node_id=\"{node_id}\"}} {epoch}\n\
             # TYPE arb_worker_ticks_processed_total counter\n\
             arb_worker_ticks_processed_total{{node_id=\"{node_id}\"}} {ticks}\n\
             # TYPE arb_worker_opportunities_total counter\n\
             arb_worker_opportunities_total{{node_id=\"{node_id}\"}} {opps}\n\
             # TYPE arb_worker_fills_total counter\n\
             arb_worker_fills_total{{node_id=\"{node_id}\"}} {fills}\n\
             # TYPE arb_worker_exec_queue_shed_total counter\n\
             arb_worker_exec_queue_shed_total{{node_id=\"{node_id}\"}} {shed}\n\
             # TYPE arb_worker_realized_pnl_usd gauge\n\
             arb_worker_realized_pnl_usd{{node_id=\"{node_id}\"}} {pnl}\n\
             # TYPE arb_worker_process_rss_mb gauge\n\
             arb_worker_process_rss_mb{{node_id=\"{node_id}\"}} {rss}\n\
             # TYPE arb_worker_host_memory_used_pct gauge\n\
             arb_worker_host_memory_used_pct{{node_id=\"{node_id}\"}} {mem_pct}\n\
             # TYPE arb_worker_panics_total counter\n\
             arb_worker_panics_total{{node_id=\"{node_id}\"}} {panics}\n\
             # TYPE arb_worker_broadcast_lagged_total counter\n\
             arb_worker_broadcast_lagged_total{{node_id=\"{node_id}\"}} {lagged}\n",
            node_id = node_id,
            region = region,
            shards = self.cluster.shard_count(),
            epoch = self.fencer.current_epoch(),
            ticks = self.processed_ticks_total(),
            opps = self.opportunities_total(),
            fills = self.fills_total(),
            shed = self.queue_shed_total(),
            pnl = self.cumulative_pnl_usd(),
            rss = hp.process_rss_mb,
            mem_pct = hp.host_mem_used_pct,
            panics = self.observability.runtime_panics_total() + sb_panics,
            lagged = self.observability.broadcast_lagged_total(),
        ) + &self.cluster.latency_histograms.format_prometheus_metrics()
    }
}

fn map_ws_venue_status_to_fsm(
    venue_status: &str,
    filled_qty: Decimal,
    is_terminal: bool,
) -> OrderLifecycleState {
    let up = venue_status.trim().to_ascii_uppercase();
    if up.contains("REJECT") && filled_qty <= Decimal::ZERO {
        OrderLifecycleState::Rejected
    } else if up.contains("EXPIRE") || up.contains("CANCEL") {
        OrderLifecycleState::Canceled
    } else if up == "FILLED" || (is_terminal && filled_qty > Decimal::ZERO) {
        OrderLifecycleState::Filled
    } else if is_terminal {
        OrderLifecycleState::Canceled
    } else if filled_qty > Decimal::ZERO {
        OrderLifecycleState::PartiallyFilled
    } else {
        OrderLifecycleState::Open
    }
}

#[cfg(test)]
mod leverage_tests {
    use super::*;
    use crate::types::{PlannedLeg, Side};

    /// 两腿必须同时命中策略、币对和交易所，租约撤销后拒绝旧合约授权，纯现货同样受单调租约围栏保护。
    #[test]
    fn all_perp_legs_require_current_grants() {
        let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
        node.fencer.acquire_or_renew(1, i64::MAX);
        let instance = "funding";
        let leg = |exchange, symbol: &str| PlannedLeg {
            exchange,
            symbol: symbol.into(),
            instrument: InstrumentType::Perp,
            leg_index: 0,
            side: Side::Buy,
            expected_price: Decimal::ONE,
            quantity: Decimal::ONE,
            client_order_id: None,
            reduce_only: false,
        };
        let mut opp = ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: uuid::Uuid::new_v4(),
            strategy: StrategyKind::FundingRate,
            algorithm: crate::types::AlgorithmId::CrossPerpFundingArb,
            route_key: "cross_funding:ATOM".into(),
            summary: String::new(),
            raw_spread_bps: Decimal::ZERO,
            estimated_cost_bps: Decimal::ZERO,
            factor_score_bps: Decimal::ZERO,
            edge_estimate: None,
            notional_usd: Decimal::ONE,
            annualized_yield_pct: None,
            legs: vec![
                leg(ExchangeId::Binance, "ATOM/USDT"),
                leg(ExchangeId::Hyperliquid, "ATOM/USDT"),
            ],
            detected_at_ms: 0,
            intent_kind: crate::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        let first = (instance.into(), ExchangeId::Binance, "ATOM/USDT".into());
        let second = (instance.into(), ExchangeId::Hyperliquid, "ATOM/USDT".into());
        node.sync_verified_perps(vec![first.clone()]);
        assert!(!node.permits_perp_entry(instance, &opp));
        node.sync_verified_perps(vec![first, second]);
        assert!(node.permits_perp_entry(instance, &opp));
        assert!(!node.permits_perp_entry("other", &opp));
        opp.legs[1].symbol = "WIF/USDT".into();
        assert!(!node.permits_perp_entry(instance, &opp));
        opp.legs[1].instrument = InstrumentType::Spot;
        assert!(node.permits_perp_entry(instance, &opp));
        node.fencer.fence_immediately();
        assert!(!node.permits_perp_entry(instance, &opp));
        node.fencer.acquire_or_renew(2, i64::MAX);
        node.set_leased_instances(Vec::new());
        assert!(!node.permits_perp_entry(instance, &opp));
        opp.legs[0].instrument = InstrumentType::Spot;
        assert!(node.permits_perp_entry(instance, &opp));
        node.fencer.fence_immediately();
        assert!(
            !node.permits_perp_entry(instance, &opp),
            "Even pure Spot orders MUST be immediately fenced when LeaseFencer is invalid"
        );
    }

    /// 验证「暂停新单」拦截新开仓且子账户上下文按异步任务隔离路由凭据。
    #[tokio::test]
    async fn pause_new_orders_and_task_local_subaccount_routing_work() {
        let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
        node.sync_paused_new_order_instances(HashSet::from(["funding".to_string()]));
        assert!(node.is_lease_new_orders_paused("funding"));
        assert!(!node.is_lease_new_orders_paused("maker"));

        // 1. 管控面 UnwindPositions 瞬态暂停在收到恢复接单空集合同步后必须立即解锁
        node.pause_instance_new_orders_transient("live-ofi");
        assert!(node.is_lease_new_orders_paused("live-ofi"));
        node.sync_paused_new_order_instances(HashSet::new());
        assert!(
            !node.is_lease_new_orders_paused("live-ofi"),
            "Transient pause from UnwindPositions must clear once control-plane syncs pause_new_orders=false"
        );

        // 2. 本地故障锁在管控面未确认前抵御陈旧空同步；待管控面确认暂停后再收到恢复接单同步时干净解锁
        node.pause_instance_new_orders("fault-inst");
        node.sync_paused_new_order_instances(HashSet::new());
        assert!(
            node.is_lease_new_orders_paused("fault-inst"),
            "Unacknowledged local fault pause must survive stale pre-ack empty sync"
        );
        node.sync_paused_new_order_instances(HashSet::from(["fault-inst".to_string()]));
        assert!(node.is_lease_new_orders_paused("fault-inst"));
        node.sync_paused_new_order_instances(HashSet::new());
        assert!(
            !node.is_lease_new_orders_paused("fault-inst"),
            "Acknowledged local fault pause must unlatch when operator resumes new orders on control-plane"
        );

        node.credential_vault.sync_sub_accounts(HashMap::from([(
            "bn-sub1".to_string(),
            crate::execution::live::SubAccountCredential {
                account_id: "bn-sub1".to_string(),
                exchange: ExchangeId::Binance,
                is_testnet: false,
                api_key: "sub1-key".to_string(),
                api_secret: "sub1-sec".to_string(),
                passphrase: String::new(),
                clock_offset_ms: 0,
            },
        )]));
        let scoped = HashMap::from([(ExchangeId::Binance, "bn-sub1".to_string())]);
        let (k, is_sub) = node
            .credential_vault
            .with_scoped_accounts(scoped, async {
                (
                    node.credential_vault.get().binance_key,
                    node.credential_vault
                        .has_scoped_subaccount_override(ExchangeId::Binance),
                )
            })
            .await;
        assert_eq!(k.as_deref(), Some("sub1-key"));
        assert!(is_sub);
        assert!(!node
            .credential_vault
            .has_scoped_subaccount_override(ExchangeId::Binance));
    }
}
