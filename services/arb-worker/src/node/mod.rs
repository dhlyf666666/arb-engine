//! 高频多分片工作节点核心容器（`WorkerExecutionNode`）：负责无锁行情分片编排、物理隔离双通道（常规开仓 + 专职逃生）常驻 Actor 池、`Ambiguous` 在途预扣托管、单调围栏逃生退场、幂等控制指令与优雅停机排空。

mod ambiguous_escrow;
mod lease_router;
mod leverage_sync;
mod tick_evaluator;
pub use ambiguous_escrow::MAX_AMBIGUOUS_ESCROW_WAIT_MS;
pub use lease_router::{lease_matches_opportunity, StrategyGateNotice};

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::{ArcSwap, ArcSwapOption};
use async_trait::async_trait;
use chrono::Utc;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::task::JoinHandle;
use tracing::{info, warn};
use uuid::Uuid;

use crate::agent::lease_fencer::LeaseFencer;
use crate::agent::outbox::{measure_opportunity_current_net_bps, ResilientOutbox};
use crate::catalog::{InstrumentCatalog, InstrumentSpec};
use crate::config::{ExecutionMode, SystemConfig};
use crate::execution::coordinator::ExecutionCoordinator;
use crate::execution::dispatcher::{
    AsyncExecutionDispatcher, ExecutionLane, ExecutionReservationGuard,
};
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
use crate::subscription::{
    DepthTier, PushSpeed, SubscriptionGovernor, SubscriptionGovernorConfig, SubscriptionTopic,
};
use crate::types::{
    AccountFeeOverride, ArbitrageOpportunity, CatalogSpecOverrideSync, ExchangeId, ExecutionReport,
    ExecutionStatus, InstrumentType, LegExecutionResult, MakerOrderProgress, NodeRole,
    OrderDeliveryCertainty, OrderRequest, StrategyAssignmentLease, StrategyKind,
    SubscriptionGovernorSync, WorkerControlCommand, WorkerControlCommandAck,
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
/// 常规新开仓常驻 Actor 数量（适度扩容以防少数被动 Maker 驻留等待阻塞其他开仓，且严格有界零动态派生）。
const NORMAL_RESIDENT_EXEC_ACTORS: usize = 8;
const NORMAL_EXEC_QUEUE_CAP: usize = 64;
/// 物理隔离的专职高优逃生常驻 Actor 数量（仅消费 `ExecutionLane::EscapeReduceOnly`，绝不处理任何常规开仓或被动 Maker 等待！）。
const ESCAPE_RESIDENT_EXEC_ACTORS: usize = 4;
const ESCAPE_EXEC_QUEUE_CAP: usize = 64;
const MAX_CACHED_COMMAND_ACKS: usize = 512;
const AMBIGUOUS_RECONCILE_DAEMON_INTERVAL_MS: u64 = 500;
/// 单腿方向型量化仓位触发 `[STOP_LOSS]` 后的同币对再入场冷却窗口（5 分钟，覆盖 5m Z-Score 惯性期防连续接飞刀）。
const DIRECTIONAL_STOP_LOSS_COOLDOWN_MS: i64 = 300_000;

pub(super) type VerifiedPerps = HashMap<String, HashMap<ExchangeId, HashSet<String>>>;
type ExclusiveUnwindScopes = (
    BTreeMap<ExchangeId, String>,
    Vec<(ExchangeId, String, Vec<String>)>,
);
pub use leverage_sync::VenueLeverageSetter;

/// 支持生产零锁直通 `DynamicModeExecutor` 与确定性对抗单测注入自定义执行器的轻量委托网关。
#[derive(Clone)]
pub(crate) struct NodeDelegatedExecutor {
    config_mgr: ConfigManager,
    default_exec: DynamicModeExecutor,
    custom_override: Arc<ArcSwapOption<Arc<dyn ExchangeExecutor>>>,
}

impl NodeDelegatedExecutor {
    fn new(
        config_mgr: ConfigManager,
        default_exec: DynamicModeExecutor,
        custom_override: Arc<ArcSwapOption<Arc<dyn ExchangeExecutor>>>,
    ) -> Self {
        Self {
            config_mgr,
            default_exec,
            custom_override,
        }
    }

    /// 判断当前激活的执行器是否由 `LiveRestExecutor` 内部单调账本自主结算 `AccountPortfolio`（实盘默认路径为 `true`，防托管层二次双写）。
    pub(crate) fn manages_portfolio_settlement(&self) -> bool {
        self.custom_override.load().is_none()
            && self.config_mgr.get_arc().execution_mode == ExecutionMode::Live
    }
}

#[async_trait]
impl ExchangeExecutor for NodeDelegatedExecutor {
    async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
        if let Some(custom) = self.custom_override.load_full() {
            return custom.execute_order(leg_index, req).await;
        }
        self.default_exec.execute_order(leg_index, req).await
    }

    async fn query_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        if let Some(custom) = self.custom_override.load_full() {
            return custom.query_maker_order(req, exchange_order_id).await;
        }
        self.default_exec
            .query_maker_order(req, exchange_order_id)
            .await
    }

    async fn cancel_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        if let Some(custom) = self.custom_override.load_full() {
            return custom.cancel_maker_order(req, exchange_order_id).await;
        }
        self.default_exec
            .cancel_maker_order(req, exchange_order_id)
            .await
    }

    async fn reconcile_ambiguous_order(
        &self,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Option<MakerOrderProgress> {
        if let Some(custom) = self.custom_override.load_full() {
            return custom.reconcile_ambiguous_order(req, sent_at_ms).await;
        }
        self.default_exec
            .reconcile_ambiguous_order(req, sent_at_ms)
            .await
    }

    async fn probe_order_progress(
        &self,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Option<MakerOrderProgress> {
        if let Some(custom) = self.custom_override.load_full() {
            return custom.probe_order_progress(req, sent_at_ms).await;
        }
        self.default_exec
            .probe_order_progress(req, sent_at_ms)
            .await
    }

    async fn cancel_order_progress_readonly(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        if let Some(custom) = self.custom_override.load_full() {
            return custom
                .cancel_order_progress_readonly(req, exchange_order_id)
                .await;
        }
        self.default_exec
            .cancel_order_progress_readonly(req, exchange_order_id)
            .await
    }

    fn fill_notifier(&self) -> Option<Arc<Notify>> {
        if let Some(custom) = self.custom_override.load_full() {
            return custom.fill_notifier();
        }
        self.default_exec.fill_notifier()
    }

    async fn cancel_all_open_orders(
        &self,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
    ) -> usize {
        if let Some(custom) = self.custom_override.load_full() {
            return custom
                .cancel_all_open_orders(exchange_filter, symbol_filter)
                .await;
        }
        self.default_exec
            .cancel_all_open_orders(exchange_filter, symbol_filter)
            .await
    }
}

/// 高频多分片执行工作节点（`arb-worker`）。
#[derive(Clone)]
pub struct WorkerExecutionNode {
    pub config_mgr: ConfigManager,
    pub credential_vault: CredentialVault,
    pub store: MarketStore,
    pub portfolio: AccountPortfolio,
    pub catalog: InstrumentCatalog,
    pub subscription_governor: SubscriptionGovernor,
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
    custom_executor_override: Arc<ArcSwapOption<Arc<dyn ExchangeExecutor>>>,
    custom_leverage_setter_override: Arc<ArcSwapOption<Arc<dyn VenueLeverageSetter>>>,
    /// 与管控面同源的集群共享根密钥，供工作节点执行 `KlineLiveAdmissionSeal::verify_hmac_sha256` 常量时间验签（未配置时为空触发 Fail-Closed）。
    cluster_secret: Arc<RwLock<String>>,
    leased_instances: Arc<ArcSwapOption<Vec<StrategyAssignmentLease>>>,
    /// 控制面同步下发的实例级自定义策略参数缓存（`instance_id -> JSON Value`，无锁注入 `StrategyPluginEvalContext`）。
    instance_params_store: Arc<ArcSwap<BTreeMap<String, serde_json::Value>>>,
    /// T0 实盘准入唯一只读样本外模型与成本版本注册表（默认空，无模型绑定一律 Fail-Closed）。
    validation_store: Arc<ArcSwap<arb_types::ValidationStore>>,
    /// T0 实盘新开仓拒绝聚合统计器（按 `(instance_id, reason)` 聚合计数并 60s 节流日志）。
    admission_rejections: Arc<Mutex<arb_types::AdmissionRejectionTracker>>,
    /// 常规新开仓有界通道发送端（由 8 个常规常驻 Actor 消费）。
    normal_exec_tx: Arc<RwLock<Option<mpsc::Sender<tick_evaluator::PreparedExecutionPlan>>>>,
    /// 物理隔离的专职逃生减仓有界通道发送端（由 4 个专职 Escape Actor 消费，绝不处理任何被动 Maker 开仓等待！）。
    escape_exec_tx: Arc<RwLock<Option<mpsc::Sender<tick_evaluator::PreparedExecutionPlan>>>>,
    /// 跨周期托管中的 `Ambiguous` 未知态执行计划表（锁定币对互斥锁与未知委托元数据直至终态闭环）。
    pub(super) ambiguous_escrow_plans:
        Arc<DashMap<String, Arc<Mutex<ambiguous_escrow::EscrowedAmbiguousPlan>>>>,
    pub(super) ambiguous_coid_index: Arc<DashMap<String, String>>,
    /// `reconcile_escrowed_ambiguous_orders_at` 单飞防重入互斥锁。
    pub(super) ambiguous_reconcile_mutex: Arc<tokio::sync::Mutex<()>>,
    /// 按 `(account_id, exchange, symbol)` 幂等缓存已对齐的租约 `target_leverage`。
    pub(super) synced_perp_leverages: Arc<DashMap<leverage_sync::LeverageSyncKey, Decimal>>,
    /// 杠杆同步失败退避记录表（键为 `(LeverageSyncKey, target_leverage_str)`，300s 冷却期内不重复打扰交易所 REST 接口）。
    pub(super) failed_leverage_backoff: Arc<DashMap<(leverage_sync::LeverageSyncKey, String), Instant>>,
    pub(super) leverage_sync_running: Arc<AtomicBool>,
    /// 围栏或撤回租约期间存量未平仓位的子账户路由保险箱（仅在持仓平净后释放）。
    pub(super) fenced_position_account_routing:
        Arc<RwLock<lease_router::FencedPositionAccountRouting>>,
    /// 各 `(normalized_account_id, exchange)` 最近一次完成 `FullSync` 水合的权威快照时间戳（毫秒）。
    pub(crate) hydrated_account_sync_ts: Arc<DashMap<(String, ExchangeId), i64>>,
    /// 各交易所默认主账户池最近一次完成 `FullSync` 水合的权威快照时间戳（毫秒）。
    pub(crate) hydrated_exchange_sync_ts: Arc<DashMap<ExchangeId, i64>>,
    /// 各 `(normalized_account_id, exchange)` 最近一次 `FullSync` 同拍同步的订单级累计成交量（`cid:<cid>` / `oid:<oid>` -> `filled_qty`）。
    pub(crate) hydrated_account_order_fills:
        Arc<DashMap<(String, ExchangeId), BTreeMap<String, Decimal>>>,
    /// 各交易所默认主账户池最近一次 `FullSync` 同拍汇总的订单级累计成交量（`cid:<cid>` / `oid:<oid>` -> `filled_qty`）。
    pub(crate) hydrated_exchange_order_fills: Arc<DashMap<ExchangeId, BTreeMap<String, Decimal>>>,
    /// 各 `(normalized_account_id_or_venue_default, exchange)` 在启动 Crash-WAL 恢复期间产生本地成交补齐或补平单的最新围栏时间戳（拦截滞后旧 `FullSync` 反向覆盖）。
    pub(crate) wal_recovery_fence_ts: Arc<DashMap<(String, ExchangeId), i64>>,
    verified_perps: Arc<RwLock<VerifiedPerps>>,
    paused_new_order_instances: Arc<RwLock<HashSet<String>>>,
    /// 本地故障触发的新单暂停锁（`instance_id -> acked_by_control_plane`）。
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
    autonomous_fence_cancel_latched: Arc<AtomicBool>,
    boot_wal_recovered: Arc<AtomicBool>,
    /// `quant_engine` 4.8s 全宇宙特征与 GBDT 批量推理无锁冷热剥离状态。
    pub(super) quant_next_eval_due_ms: Arc<AtomicI64>,
    pub(super) quant_eval_in_progress: Arc<AtomicBool>,
    pub(super) quant_bg_worker_active: Arc<AtomicBool>,
    pub(super) quant_refresh_notify: Arc<Notify>,
    pub(super) quant_staged_batch: Arc<ArcSwapOption<tick_evaluator::StagedQuantSignals>>,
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
    /// 实盘节点上纯 `shadow_paper` 观察租约按符号无锁 1Hz 节流槽位与跨洋发件箱节流时间戳。
    shadow_symbol_scan_slots_ms: Arc<[AtomicI64; tick_evaluator::SHADOW_SYMBOL_THROTTLE_SLOTS]>,
    last_shadow_outbox_ms: Arc<AtomicI64>,
    processed_command_acks: Arc<RwLock<BTreeMap<Uuid, WorkerControlCommandAck>>>,
    pending_command_acks: Arc<Mutex<Vec<WorkerControlCommandAck>>>,
    normal_actor_handles: Arc<Mutex<Vec<JoinHandle<()>>>>,
    escape_actor_handles: Arc<Mutex<Vec<JoinHandle<()>>>>,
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
        let subscription_governor = SubscriptionGovernor::new(SubscriptionGovernorConfig {
            default_depth_tier: DepthTier::L2Top5,
            ..Default::default()
        });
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
        let custom_executor_override: Arc<ArcSwapOption<Arc<dyn ExchangeExecutor>>> =
            Arc::new(ArcSwapOption::empty());
        let delegated_exec = NodeDelegatedExecutor::new(
            config_mgr.clone(),
            dynamic_exec,
            Arc::clone(&custom_executor_override),
        );

        let position_mgr = PositionManager::new_in_memory();
        position_mgr.attach_portfolio(portfolio.clone());
        position_mgr.attach_catalog(catalog.clone());
        if let Some(hook) = exec_wal.position_persist_hook() {
            position_mgr.attach_persist_hook(hook);
        }

        let oms = OmsAccountingEngine::new();
        let coordinator = ExecutionCoordinator::new_with_manager(
            Arc::new(delegated_exec),
            risk_engine.clone(),
            store.clone(),
            config_mgr.clone(),
        );
        coordinator.attach_crash_wal(exec_wal.clone());
        coordinator.attach_credential_vault(credential_vault.clone());
        coordinator.attach_position_manager(position_mgr.clone());
        coordinator.attach_oms_accounting(oms.clone());
        coordinator.attach_catalog(catalog.clone());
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

        // 严禁在 ARB_CLUSTER_SECRET 缺失时默认回退硬编码弱密钥；空字符串将触发 KlineLiveAdmissionSeal 100% Fail-Closed！
        let initial_cluster_secret = std::env::var("ARB_CLUSTER_SECRET")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_default();

        let node = Self {
            config_mgr,
            credential_vault,
            store,
            portfolio,
            catalog,
            subscription_governor,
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
            custom_executor_override,
            custom_leverage_setter_override: Arc::new(ArcSwapOption::empty()),
            cluster_secret: Arc::new(RwLock::new(initial_cluster_secret)),
            leased_instances: Arc::new(ArcSwapOption::empty()),
            instance_params_store: Arc::new(ArcSwap::from_pointee(BTreeMap::new())),
            validation_store: Arc::new(ArcSwap::from_pointee(arb_types::ValidationStore::new())),
            admission_rejections: Arc::new(Mutex::new(
                arb_types::AdmissionRejectionTracker::default(),
            )),
            normal_exec_tx: Arc::new(RwLock::new(None)),
            escape_exec_tx: Arc::new(RwLock::new(None)),
            ambiguous_escrow_plans: Arc::new(DashMap::new()),
            ambiguous_coid_index: Arc::new(DashMap::new()),
            ambiguous_reconcile_mutex: Arc::new(tokio::sync::Mutex::new(())),
            synced_perp_leverages: Arc::new(DashMap::new()),
            failed_leverage_backoff: Arc::new(DashMap::new()),
            leverage_sync_running: Arc::new(AtomicBool::new(false)),
            fenced_position_account_routing: Arc::new(RwLock::new(
                lease_router::FencedPositionAccountRouting::default(),
            )),
            hydrated_account_sync_ts: Arc::new(DashMap::new()),
            hydrated_exchange_sync_ts: Arc::new(DashMap::new()),
            hydrated_account_order_fills: Arc::new(DashMap::new()),
            hydrated_exchange_order_fills: Arc::new(DashMap::new()),
            wal_recovery_fence_ts: Arc::new(DashMap::new()),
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
            autonomous_fence_cancel_latched: Arc::new(AtomicBool::new(false)),
            boot_wal_recovered: Arc::new(AtomicBool::new(!needs_wal_gate)),
            quant_next_eval_due_ms: Arc::new(AtomicI64::new(0)),
            quant_eval_in_progress: Arc::new(AtomicBool::new(false)),
            quant_bg_worker_active: Arc::new(AtomicBool::new(false)),
            quant_refresh_notify: Arc::new(Notify::new()),
            quant_staged_batch: Arc::new(ArcSwapOption::empty()),
            active_ws_streams: Arc::new(AtomicUsize::new(active_streams_init)),
            ticks_processed,
            opportunities_detected: Arc::new(AtomicU64::new(0)),
            fills_total: Arc::new(AtomicU64::new(0)),
            rollbacks_total: Arc::new(AtomicU64::new(0)),
            queue_shed_total: Arc::new(AtomicU64::new(0)),
            realized_pnl_usd: Arc::new(RwLock::new(Decimal::ZERO)),
            signal_dedup: Arc::new(DashMap::new()),
            directional_stop_cooldowns: Arc::new(DashMap::new()),
            shadow_symbol_scan_slots_ms: Arc::new(std::array::from_fn(|_| AtomicI64::new(0))),
            last_shadow_outbox_ms: Arc::new(AtomicI64::new(0)),
            processed_command_acks: Arc::new(RwLock::new(BTreeMap::new())),
            pending_command_acks: Arc::new(Mutex::new(Vec::new())),
            normal_actor_handles: Arc::new(Mutex::new(Vec::new())),
            escape_actor_handles: Arc::new(Mutex::new(Vec::new())),
            mailbox_handles: Arc::new(Mutex::new(Vec::new())),
        };
        node.install_wal_historical_portfolio_alignment_hook();
        node.warm_fenced_routing_from_active_positions();
        node.sync_catalog_funding_intervals_to_store();
        node
    }

    /// 挂载启动期历史 Crash-WAL 只读查单后的订单级幂等 `AccountPortfolio` 对齐钩子（物理废除净持仓启发式猜测）：
    /// 1. 若该订单（按 `client_order_id` 或 `exchange_order_id`）命中当前水合快照同拍同步的 `synced_order_filled_qty`（记为 `snap_filled`），
    ///    则待补记差额精确等于 `(prog.filled_qty - snap_filled).max(ZERO)`（对开仓、`ReduceOnly` 平仓、回滚、现货买、现货卖与多批网格 100% 精确统一）；
    /// 2. 若未命中 `synced_order_filled_qty`，将成交拆为「崩溃前已成交份额 `pre_cancel`」与「启动现场撤单期间新增成交份额 `boot_delta`」：
    ///    `boot_delta` 发生于 `boot_probe_at_ms` 之后，当 `last_sync_ts < boot_probe_at_ms` 时必补记；
    ///    `pre_cancel` 严格按因果序 `last_sync_ts > causal_fill_upper_ms` 判定是否已入快照。
    fn install_wal_historical_portfolio_alignment_hook(&self) {
        let portfolio = self.portfolio.clone();
        let store = self.store.clone();
        let config_mgr = self.config_mgr.clone();
        let leases_holder = Arc::clone(&self.leased_instances);
        let sync_ts_map = Arc::clone(&self.hydrated_account_sync_ts);
        let ex_sync_ts_map = Arc::clone(&self.hydrated_exchange_sync_ts);
        let acc_order_fills_map = Arc::clone(&self.hydrated_account_order_fills);
        let ex_order_fills_map = Arc::clone(&self.hydrated_exchange_order_fills);
        let fence_ts_map = Arc::clone(&self.wal_recovery_fence_ts);

        self.exec_wal.attach_historical_probed_hook(Arc::new(
            move |rec, entries, rollbacks| {
                let leased_lev = rec
                    .instance_id
                    .as_deref()
                    .and_then(|id| {
                        leases_holder
                            .load_full()
                            .and_then(|list| list.iter().find(|l| l.instance_id == id).map(|l| l.target_leverage))
                    })
                    .unwrap_or(Decimal::ONE)
                    .max(Decimal::ONE);
                let sys_cfg = config_mgr.get_arc();
                let now_ms = Utc::now().timestamp_millis();

                for reconciled_leg in entries.iter().chain(rollbacks.iter()) {
                    let leg_req = &reconciled_leg.request;
                    let prog = &reconciled_leg.progress;
                    if prog.filled_qty <= Decimal::ZERO {
                        continue;
                    }
                    let acc_opt = rec
                        .scoped_accounts
                        .get(&leg_req.exchange)
                        .map(String::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("venue-default"));
                    let fence_key = match acc_opt {
                        Some(a) => (a.to_ascii_lowercase(), leg_req.exchange),
                        None => ("venue-default".to_string(), leg_req.exchange),
                    };
                    let last_sync_ts = match acc_opt {
                        Some(a) => sync_ts_map
                            .get(&(a.to_ascii_lowercase(), leg_req.exchange))
                            .map(|v| *v.value()),
                        None => ex_sync_ts_map
                            .get(&leg_req.exchange)
                            .map(|v| *v.value()),
                    };

                    let is_maker = leg_req.order_type == arb_types::OrderType::PostOnly;
                    let fee_rate = if is_maker {
                        sys_cfg.exchanges.maker_fee_rate_for(
                            leg_req.exchange,
                            &leg_req.symbol,
                            leg_req.instrument,
                        )
                    } else {
                        sys_cfg.exchanges.taker_fee_rate_for(
                            leg_req.exchange,
                            &leg_req.symbol,
                            leg_req.instrument,
                        )
                    }
                    .max(Decimal::ZERO);

                    let matched_snap_filled = if last_sync_ts.is_some_and(|ts| ts > 0) {
                        match acc_opt {
                            Some(a) => acc_order_fills_map
                                .get(&(a.to_ascii_lowercase(), leg_req.exchange))
                                .and_then(|m| lookup_synced_order_filled_qty(m.value(), leg_req, prog)),
                            None => ex_order_fills_map
                                .get(&leg_req.exchange)
                                .and_then(|m| lookup_synced_order_filled_qty(m.value(), leg_req, prog)),
                        }
                    } else {
                        None
                    };

                    let backfill_qty = if let Some(snap_filled) = matched_snap_filled {
                        (prog.filled_qty - snap_filled.max(Decimal::ZERO)).max(Decimal::ZERO)
                    } else {
                        let pre_cancel = reconciled_leg
                            .pre_boot_cancel_filled_qty
                            .max(Decimal::ZERO)
                            .min(prog.filled_qty);
                        let boot_delta = (prog.filled_qty - pre_cancel).max(Decimal::ZERO);
                        let explicit_venue_upper_ms = reconciled_leg
                            .pre_boot_cancel_venue_updated_at_ms
                            .or(if !reconciled_leg.settled_during_boot_cancel {
                                prog.venue_updated_at_ms
                            } else {
                                None
                            })
                            .filter(|&t| t > 0);
                        let pre_cancel_in_sync = if let Some(venue_ts) = explicit_venue_upper_ms {
                            last_sync_ts.is_some_and(|ts| ts > venue_ts)
                        } else if !reconciled_leg.settled_during_boot_cancel
                            && reconciled_leg.wal_record_updated_at_ms > 0
                        {
                            let causal_fill_upper_ms = reconciled_leg.wal_record_updated_at_ms;
                            last_sync_ts.is_some_and(|ts| ts >= causal_fill_upper_ms)
                        } else {
                            let causal_fill_upper_ms = reconciled_leg.boot_probe_at_ms;
                            last_sync_ts.is_some_and(|ts| ts > causal_fill_upper_ms)
                        };
                        let boot_cancel_upper_ms = prog
                            .venue_updated_at_ms
                            .filter(|&t| t > 0)
                            .map_or(reconciled_leg.boot_settled_at_ms, |vt| {
                                vt.max(reconciled_leg.boot_settled_at_ms)
                            });
                        let boot_delta_in_sync = last_sync_ts.is_some_and(|ts| {
                            ts >= reconciled_leg.boot_probe_at_ms && ts > boot_cancel_upper_ms
                        });
                        let rem_pre = if pre_cancel_in_sync {
                            Decimal::ZERO
                        } else {
                            pre_cancel
                        };
                        let rem_boot = if boot_delta_in_sync {
                            Decimal::ZERO
                        } else {
                            boot_delta
                        };
                        rem_pre + rem_boot
                    };

                    if backfill_qty <= Decimal::ZERO {
                        continue;
                    }

                    let fill_px = if prog.avg_fill_price > Decimal::ZERO {
                        prog.avg_fill_price
                    } else if let Some(lim) = leg_req.limit_price.filter(|&p| p > Decimal::ZERO) {
                        lim
                    } else if let Some(mid) = store
                        .get_book(leg_req.exchange, &leg_req.symbol, leg_req.instrument)
                        .and_then(|b| b.mid_price())
                        .filter(|&p| p > Decimal::ZERO)
                    {
                        mid
                    } else {
                        continue;
                    };
                    let quote_fx = store
                        .try_venue_quote_to_usdt_rate_at(
                            leg_req.exchange,
                            &leg_req.symbol,
                            leg_req.instrument,
                            now_ms,
                        )
                        .filter(|r| *r > Decimal::ZERO);
                    let notional_usd = store.quote_to_usd(&leg_req.symbol, backfill_qty * fill_px);
                    let fee_usd = (notional_usd * fee_rate).round_dp(6);
                    let fee_in_base =
                        arb_oms::coordinator::ExecutionCoordinator::compute_reconciled_spot_buy_fee_in_base(
                            leg_req,
                            backfill_qty,
                            fee_rate,
                            prog,
                        );
                    let eff_lev = leg_req.effective_leverage.max(leased_lev).max(Decimal::ONE);
                    portfolio.apply_account_fill_with_leverage_and_fx(
                        acc_opt,
                        leg_req.exchange,
                        &leg_req.symbol,
                        leg_req.instrument,
                        leg_req.side,
                        backfill_qty,
                        fill_px,
                        fee_usd,
                        fee_in_base,
                        eff_lev,
                        quote_fx,
                    );
                    let fence_ms = now_ms
                        .max(rec.dispatched_at_ms)
                        .max(reconciled_leg.boot_settled_at_ms);
                    fence_ts_map
                        .entry(fence_key)
                        .and_modify(|prev| *prev = (*prev).max(fence_ms))
                        .or_insert(fence_ms);
                }
            },
        ));
    }

    /// 遍历 `PositionManager` 全部非 `Closed` 活跃对冲与方向型（含 `Degraded`）持仓的 `scoped_accounts`，预热写入 `fenced_position_account_routing`（防止重启后租约尚未抵达或围栏撤回期间逃生退场丢失原绑定子账户）。
    pub fn warm_fenced_routing_from_active_positions(&self) {
        for pos in self.position_mgr.all_positions() {
            if pos.status == arb_oms::positions::PositionStatus::Closed {
                continue;
            }
            for (&ex, acc) in &pos.scoped_accounts {
                let clean_acc = acc.trim();
                if clean_acc.is_empty() || clean_acc.eq_ignore_ascii_case("venue-default") {
                    continue;
                }
                if pos.opening_strategy_ids.is_empty() {
                    self.record_fenced_position_routing_binding(None, ex, &pos.symbol, clean_acc);
                } else {
                    for inst_id in &pos.opening_strategy_ids {
                        self.record_fenced_position_routing_binding(
                            Some(inst_id.as_str()),
                            ex,
                            &pos.symbol,
                            clean_acc,
                        );
                    }
                }
            }
        }
        for dpos in self.position_mgr.all_directional_positions() {
            if dpos.status == arb_oms::positions::PositionStatus::Closed
                || dpos.base_qty <= Decimal::ZERO
            {
                continue;
            }
            for (&ex, acc) in &dpos.scoped_accounts {
                let clean_acc = acc.trim();
                if clean_acc.is_empty() || clean_acc.eq_ignore_ascii_case("venue-default") {
                    continue;
                }
                self.record_fenced_position_routing_binding(
                    dpos.opening_strategy_id.as_deref(),
                    ex,
                    &dpos.symbol,
                    clean_acc,
                );
            }
        }
    }

    /// 挂载确定性仿真/对抗性单测专用 `ExchangeExecutor`（覆盖 `ExecutionCoordinator`、`PositionManager` 与 `Ambiguous` 对账通道）。
    pub fn install_custom_executor(&self, executor: Arc<dyn ExchangeExecutor>) {
        self.custom_executor_override.store(Some(Arc::new(executor)));
    }

    /// 挂载确定性单测专用目标杠杆设置器（零网络套接字验证 `(account_id, exchange, symbol)` 幂等缓存与按需同步逻辑）。
    pub fn install_custom_leverage_setter(&self, setter: Arc<dyn VenueLeverageSetter>) {
        self.custom_leverage_setter_override
            .store(Some(Arc::new(setter)));
    }

    /// 绑定实时无锁交易所 RTT 探测器。
    pub fn attach_rtt_prober(&self, prober: ExchangeRttProber) {
        self.coordinator.attach_rtt_prober(prober);
    }

    /// 同步工作节点当前使用的集群共享签名根密钥（支持显式置空以验证 Fail-Closed 拒单门禁）。
    pub fn set_cluster_secret(&self, secret: &str) {
        *self.cluster_secret.write() = secret.trim().to_string();
    }

    /// 读取工作节点当前集群共享签名根密钥副本。
    pub fn cluster_secret(&self) -> String {
        self.cluster_secret.read().clone()
    }

    /// 无锁原子替换控制面同步下发的实例级自定义参数字典（`instance_id -> params JSON`）。
    pub fn sync_instance_params(&self, params: BTreeMap<String, serde_json::Value>) {
        self.instance_params_store.store(Arc::new(params));
    }

    /// 读取当前生效的实例级策略参数快照。
    pub fn instance_params_snapshot(&self) -> Arc<BTreeMap<String, serde_json::Value>> {
        self.instance_params_store.load_full()
    }

    /// 动态热应用控制面下发的 `SubscriptionGovernorSync` 订阅治理配置并按当前活跃币对重平衡订阅计划。
    pub fn apply_subscription_governor_sync(&self, sync_gov: &SubscriptionGovernorSync) {
        let depth_tier = match sync_gov.default_depth_tier.trim().to_ascii_lowercase().as_str() {
            "bbo" => DepthTier::Bbo,
            "l2_top20" | "l2_20" => DepthTier::L2Top20,
            "l2_incremental50" | "l2_50" => DepthTier::L2Incremental50,
            _ => DepthTier::L2Top5,
        };
        let push_speed = match sync_gov.default_push_speed.trim().to_ascii_lowercase().as_str() {
            "realtime" | "0ms" => PushSpeed::Realtime,
            "ms1000" | "1000ms" => PushSpeed::Ms1000,
            _ => PushSpeed::Ms100,
        };
        let next_cfg = SubscriptionGovernorConfig {
            default_depth_tier: depth_tier,
            default_push_speed: push_speed,
            max_streams_per_ws_shard: sync_gov.max_streams_per_ws_shard.clamp(1, 200),
            subscribe_batch_size: sync_gov.subscribe_batch_size.clamp(1, 100),
            subscribe_batch_interval_ms: sync_gov.subscribe_batch_interval_ms.clamp(50, 10_000),
            auto_prune_unused_topics: sync_gov.auto_prune_unused_topics,
        };
        self.subscription_governor.update_config(next_cfg.clone());
        let sys_cfg = self.config_mgr.get_arc();
        let perp_candidates: Vec<String> = sys_cfg
            .symbols
            .iter()
            .filter(|s| s.ends_with("/USDT") || s.ends_with("/USDC"))
            .cloned()
            .collect();
        let mut desired = BTreeSet::new();
        for ex in sys_cfg.exchanges.enabled_exchanges() {
            if ex != ExchangeId::Hyperliquid {
                for sym in self.catalog.filter_listed_symbols(
                    ex,
                    &sys_cfg.symbols,
                    InstrumentType::Spot,
                ) {
                    desired.insert(SubscriptionTopic::new(
                        ex,
                        sym,
                        InstrumentType::Spot,
                        next_cfg.default_depth_tier,
                        next_cfg.default_push_speed,
                    ));
                }
            }
            for sym in
                self.catalog
                    .filter_listed_symbols(ex, &perp_candidates, InstrumentType::Perp)
            {
                desired.insert(SubscriptionTopic::new(
                    ex,
                    sym,
                    InstrumentType::Perp,
                    next_cfg.default_depth_tier,
                    next_cfg.default_push_speed,
                ));
            }
        }
        let universe_total = desired.len().max(sys_cfg.symbols.len());
        let _ = self
            .subscription_governor
            .reconcile_desired_topics_with_channel_diff(desired, universe_total);
    }

    /// 批量应用控制面手工覆盖的合约规格与乘数列表（`catalog_spec_overrides`），并同步刷新资金费率周期至 `MarketStore`。
    pub fn apply_catalog_spec_overrides(&self, overrides: &[CatalogSpecOverrideSync]) {
        if overrides.is_empty() {
            return;
        }
        for ov in overrides {
            self.catalog.upsert_spec(InstrumentSpec {
                exchange: ov.exchange,
                symbol: ov.symbol.clone(),
                instrument: ov.instrument,
                base_asset: ov.base_asset.clone(),
                quote_asset: ov.quote_asset.clone(),
                price_tick: ov.price_tick,
                qty_step: ov.qty_step,
                min_qty: ov.min_qty,
                min_notional_usd: ov.min_notional_usd,
                contract_multiplier: ov.contract_multiplier,
                funding_interval_hours: ov.funding_interval_hours,
                deposit_enabled: true,
                withdraw_enabled: true,
                quote_deposit_enabled: true,
                quote_withdraw_enabled: true,
            });
        }
        self.sync_catalog_funding_intervals_to_store();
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

    /// 返回心跳上报使用的全口径在途腿数（综合 `AsyncExecutionDispatcher`、`ExecutionCrashWal` 与 `ambiguous_escrow` 未决腿）。
    pub fn active_in_flight_legs_count(&self) -> usize {
        let wal_legs: usize = self
            .exec_wal
            .list_inflight_intents()
            .into_iter()
            .map(|r| r.expected_legs_count.max(1))
            .sum();
        let ambig_legs: usize = self
            .ambiguous_escrow_plans
            .iter()
            .map(|e| e.value().lock().pending_legs.len())
            .sum();
        self.exec_dispatcher
            .in_flight_legs_count()
            .max(wal_legs)
            .max(ambig_legs)
    }

    /// 实时汇总本节点全部持有活跃对冲仓、单腿方向仓、`ExecutionCrashWal` 未决意图、`ambiguous_escrow` 托管单及 `OrderFsm` 驻留单的策略实例 ID 列表（供管控面执行零盲区在仓节点粘性保护）。
    pub fn active_exposure_instance_ids(&self) -> Vec<String> {
        let mut ids = BTreeSet::new();
        let mut insert_clean = |opt: Option<&str>| {
            if let Some(s) = opt.map(str::trim).filter(|s| !s.is_empty() && *s != "unleased") {
                ids.insert(s.to_string());
            }
        };

        for pos in self.position_mgr.all_positions() {
            if pos.status != arb_oms::positions::PositionStatus::Closed {
                if pos.opening_strategy_ids.is_empty() {
                    let resolved = self.resolve_hedged_position_instance_id(&pos);
                    insert_clean(resolved.as_deref());
                } else {
                    for id in &pos.opening_strategy_ids {
                        insert_clean(Some(id.as_str()));
                    }
                }
            }
        }
        for dpos in self.position_mgr.all_directional_positions() {
            if dpos.status != arb_oms::positions::PositionStatus::Closed
                && dpos.base_qty > Decimal::ZERO
            {
                insert_clean(dpos.opening_strategy_id.as_deref());
            }
        }
        for wal_rec in self.exec_wal.list_inflight_intents() {
            insert_clean(wal_rec.instance_id.as_deref());
        }
        for entry in self.ambiguous_escrow_plans.iter() {
            let inst_opt = entry.value().lock().instance_id.clone();
            insert_clean(inst_opt.as_deref());
        }
        for rec in self.coordinator.order_fsm().active_open_orders(None) {
            insert_clean(rec.instance_id.as_deref());
        }

        ids.into_iter().collect()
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
        if !paused {
            self.autonomous_fence_cancel_latched
                .store(false, Ordering::Release);
        }
        self.new_entries_paused.store(paused, Ordering::SeqCst);
    }

    /// 重置自主围栏撤单触发闩锁（在成功续期单调租约时调用，确保下一次 TTL 超时再次边沿触发全量撤单）。
    pub(crate) fn reset_autonomous_fence_cancel_latch(&self) {
        self.autonomous_fence_cancel_latched
            .store(false, Ordering::Release);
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
                self.spawn_immediate_resting_order_cancel_force(None);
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
        let has_fsm_open = !self
            .coordinator
            .order_fsm()
            .active_open_orders(instance_filter.as_deref())
            .is_empty();
        let first_fence_edge = instance_filter.is_none()
            && !self
                .autonomous_fence_cancel_latched
                .swap(true, Ordering::AcqRel);
        if !has_fsm_open && !first_fence_edge {
            return;
        }
        self.spawn_immediate_resting_order_cancel_force(instance_filter);
    }

    fn spawn_immediate_resting_order_cancel_force(&self, instance_filter: Option<String>) {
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

    pub(super) fn dynamic_executor(&self) -> NodeDelegatedExecutor {
        NodeDelegatedExecutor::new(
            self.config_mgr.clone(),
            DynamicModeExecutor::new(
                self.config_mgr.clone(),
                self.paper_executor.clone(),
                self.live_executor.clone(),
            ),
            Arc::clone(&self.custom_executor_override),
        )
    }

    /// 判断当前激活的执行器是否由 `LiveRestExecutor` 内部单调账本自主结算 `AccountPortfolio`。
    pub(crate) fn executor_manages_portfolio_settlement(&self) -> bool {
        self.custom_executor_override.load().is_none()
            && self.config_mgr.get_arc().execution_mode == ExecutionMode::Live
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
            | WorkerControlCommand::UnwindPositions { command_id, .. }
            | WorkerControlCommand::ResetP99Sandbox { command_id, .. } => *command_id,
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
                reason: _,
            } => {
                // 撤回前快照存量持仓子账户映射，确保 <15% 救命强平在迁移过渡窗口内绝不丢失子账户路由！
                self.snapshot_active_routing_into_fenced_table();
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
                self.instance_gate_notices.write().remove(instance_id);
                let canceled = if *cancel_resting_orders {
                    self.cancel_all_resting_orders(Some(instance_id)).await
                } else {
                    0
                };
                let drain_deadline = Instant::now() + Duration::from_millis(500);
                while self.in_flight_legs_count() > 0 && Instant::now() < drain_deadline {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                self.prune_settled_fenced_account_routing();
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
            WorkerControlCommand::ResetP99Sandbox {
                command_id,
                sandbox_id,
                reason,
            } => {
                let reset_ok = self.cluster.sandbox.reset_sandbox(sandbox_id);
                WorkerControlCommandAck {
                    command_id: *command_id,
                    node_id: node_id.to_string(),
                    node_lease_epoch: self.fencer.current_epoch(),
                    instance_id: Some(sandbox_id.clone()),
                    revoked_lease_epoch: None,
                    success: true,
                    closed_legs_count: 0,
                    canceled_orders_count: 0,
                    message: format!(
                        "ResetP99Sandbox('{}', cleared={}): {}",
                        sandbox_id, reset_ok, reason
                    ),
                    completed_at_ms: Utc::now().timestamp_millis(),
                }
            }
        }
    }

    /// 返回当前已挂载策略实例租约快照，供后台冷平面执行器只读遍历。
    pub(crate) fn leased_instances_snapshot(&self) -> Option<Arc<Vec<StrategyAssignmentLease>>> {
        self.leased_instances.load_full()
    }

    /// 针对 K 线实盘信号触发的出场或反手，按单腿 `reduceOnly` 平仓并统一回写成交、风控亏损预算与发件箱。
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
        self.prune_settled_fenced_account_routing();
        remaining_dir
    }

    /// 为强制平仓解析策略关联的子账户映射以及可安全执行交易所级直连撤单/清仓的独占 `(交易所, 子账户, 币对列表)` 作用域。
    fn resolve_exclusive_unwind_scopes(
        &self,
        instance_id: Option<&str>,
        account_id: Option<&str>,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
    ) -> ExclusiveUnwindScopes {
        let mut fallback_scoped = BTreeMap::new();
        let mut exclusive_scopes: Vec<(ExchangeId, String, Vec<String>)> = Vec::new();
        let leases_arc = self.leased_instances.load_full();
        let leases_slice: &[StrategyAssignmentLease] =
            leases_arc.as_deref().map(Vec::as_slice).unwrap_or(&[]);

        if let Some(inst) = instance_id {
            let target_lease = leases_slice.iter().find(|l| l.instance_id == inst);
            let mut ex_to_acc: BTreeMap<ExchangeId, String> = BTreeMap::new();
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
            } else {
                // 若租约已被围栏清空或撤回，从 fenced_position_account_routing 还原该实例的子账户映射！
                let fenced = self.fenced_position_account_routing.read();
                if let Some(map) = fenced.by_instance.get(inst) {
                    for (k, acc) in map {
                        if let Some((ex_raw, sym_part)) = k.split_once(':') {
                            if let Some(ex) = Self::parse_exchange_key(ex_raw) {
                                ex_to_acc.entry(ex).or_insert_with(|| acc.clone());
                                if sym_part != "*" && !candidate_syms.contains(&sym_part.to_string())
                                {
                                    candidate_syms.push(sym_part.to_string());
                                }
                            }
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
                for ex in ExchangeId::ALL {
                    if exchange_filter.is_none_or(|f| f == ex) && !ex_to_acc.contains_key(&ex) {
                        if let Some(fenced_acc) = self.fenced_account_for_position(Some(inst), ex, sym) {
                            ex_to_acc.insert(ex, fenced_acc);
                        }
                    }
                }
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
        self.prune_settled_fenced_account_routing();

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

    /// 重建倒排分片路由表，并支持按控制面动态治理参数 `target_worker_shards` 热伸缩活跃分片水位。
    pub fn rebuild_shard_index_with_target_shards(
        &self,
        leased_symbols: &[String],
        strategy_bindings: &[(String, Vec<String>)],
        target_worker_shards: Option<usize>,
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
        if let Some(target) = target_worker_shards {
            let clamped = target.clamp(1, arb_runtime::MAX_RUNTIME_SHARDS);
            let _ = self.config_mgr.update_with(false, |c| {
                c.cluster.worker_shards = clamped;
                Ok(())
            });
            self.cluster.resize_shards(
                clamped,
                leased_symbols,
                strategy_bindings,
                &triangles,
            );
        } else {
            self.cluster.symbol_index.rebuild(
                leased_symbols,
                strategy_bindings,
                &triangles,
                self.cluster.shard_count(),
            );
        }
        let venue_cnt = cfg.exchanges.enabled_exchanges().len().max(1);
        self.active_ws_streams
            .store(leased_symbols.len() * venue_cnt, Ordering::Relaxed);
    }

    pub fn rebuild_shard_index(
        &self,
        leased_symbols: &[String],
        strategy_bindings: &[(String, Vec<String>)],
    ) {
        self.rebuild_shard_index_with_target_shards(leased_symbols, strategy_bindings, None);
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
                for l in &rep.recovered_open_legs {
                    if let Some(acc) = rep.scoped_accounts.get(&l.request.exchange) {
                        self.record_fenced_position_routing_binding(
                            rep.instance_id.as_deref(),
                            l.request.exchange,
                            &l.request.symbol,
                            acc,
                        );
                    }
                }
                self.position_mgr
                    .rehydrate_recovered_wal_intent(rep, &self.store, target_lev);
            }
            if self.custom_executor_override.load().is_some()
                && !rep.recovery_dispatched_fills.is_empty()
            {
                let sys_cfg = self.config_mgr.get_arc();
                for rf in &rep.recovery_dispatched_fills {
                    if rf.net_filled_qty <= Decimal::ZERO {
                        continue;
                    }
                    let acc_opt = rep
                        .scoped_accounts
                        .get(&rf.request.exchange)
                        .map(String::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("venue-default"));
                    let fill_px = if rf.avg_fill_price > Decimal::ZERO {
                        rf.avg_fill_price
                    } else if let Some(lim) = rf.request.limit_price.filter(|&p| p > Decimal::ZERO)
                    {
                        lim
                    } else {
                        continue;
                    };
                    let fee_rate = sys_cfg
                        .exchanges
                        .taker_fee_rate_for(
                            rf.request.exchange,
                            &rf.request.symbol,
                            rf.request.instrument,
                        )
                        .max(Decimal::ZERO);
                    let quote_fx = self
                        .store
                        .try_venue_quote_to_usdt_rate_at(
                            rf.request.exchange,
                            &rf.request.symbol,
                            rf.request.instrument,
                            now_ms,
                        )
                        .filter(|r| *r > Decimal::ZERO);
                    let notional_usd = self
                        .store
                        .quote_to_usd(&rf.request.symbol, rf.net_filled_qty * fill_px);
                    let fee_usd = (notional_usd * fee_rate).round_dp(6);
                    let fee_in_base = if rf.request.instrument == InstrumentType::Spot
                        && rf.request.side == arb_types::Side::Buy
                    {
                        (rf.net_filled_qty * fee_rate).max(Decimal::ZERO)
                    } else {
                        Decimal::ZERO
                    };
                    let eff_lev = rf
                        .request
                        .effective_leverage
                        .max(target_lev)
                        .max(Decimal::ONE);
                    self.portfolio.apply_account_fill_with_leverage_and_fx(
                        acc_opt,
                        rf.request.exchange,
                        &rf.request.symbol,
                        rf.request.instrument,
                        rf.request.side,
                        rf.net_filled_qty,
                        fill_px,
                        fee_usd,
                        fee_in_base,
                        eff_lev,
                        quote_fx,
                    );
                }
            }
            let should_stamp_recovery_fence = rep.flattened_qty > Decimal::ZERO
                || rep.final_phase == arb_oms::wal::WalIntentPhase::ManualInterventionRequired
                || matches!(
                    rep.exit_outcome,
                    Some(
                        arb_oms::wal::ExitWalRecoveryOutcome::ResidualExitCompletedOnRecovery
                            | arb_oms::wal::ExitWalRecoveryOutcome::PartiallyExitedResidualManaged { .. }
                            | arb_oms::wal::ExitWalRecoveryOutcome::ReconciliationUnreachable
                    )
                );
            if should_stamp_recovery_fence {
                let fence_ms = now_ms.max(rep.dispatched_at_ms);
                let mut touched_exchanges = rep.involved_exchanges.clone();
                for &ex in rep.scoped_accounts.keys() {
                    if !touched_exchanges.contains(&ex) {
                        touched_exchanges.push(ex);
                    }
                }
                for ex in touched_exchanges {
                    let acc_opt = rep
                        .scoped_accounts
                        .get(&ex)
                        .map(String::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("venue-default"));
                    let fence_key = match acc_opt {
                        Some(clean_acc) => (clean_acc.to_ascii_lowercase(), ex),
                        None => ("venue-default".to_string(), ex),
                    };
                    self.wal_recovery_fence_ts
                        .entry(fence_key)
                        .and_modify(|prev| *prev = (*prev).max(fence_ms))
                        .or_insert(fence_ms);
                }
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
        self.warm_fenced_routing_from_active_positions();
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
                client_order_id: l.request.client_order_id.clone(),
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
                    .try_venue_quote_to_usdt_rate_at(
                        l.request.exchange,
                        &l.request.symbol,
                        l.request.instrument,
                        now_ms,
                    )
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

    /// 惰性确保「常规开仓 Actor 池（8 槽）」与「物理隔离专职逃生 Actor 池（4 槽）」均已启动：
    /// 即使常规开仓队列 64 槽与全部常规 Actor 被被动驻留 Maker（睡眠 `2.8s ~ 3.5s`）100% 占满，
    /// `ExecutionLane::EscapeReduceOnly` 任务仍通过独立 `escape_exec_tx` 由专职 Escape Actor 毫秒级直达交易所！
    pub(super) fn ensure_resident_actor_pools(
        &self,
    ) -> Option<(
        mpsc::Sender<tick_evaluator::PreparedExecutionPlan>,
        mpsc::Sender<tick_evaluator::PreparedExecutionPlan>,
    )> {
        let existing_pair = {
            let n_opt = self.normal_exec_tx.read().clone();
            let e_opt = self.escape_exec_tx.read().clone();
            match (n_opt, e_opt) {
                (Some(ntx), Some(etx)) if !ntx.is_closed() && !etx.is_closed() => {
                    Some((ntx, etx))
                }
                _ => None,
            }
        };
        if let Some(pair) = existing_pair {
            return Some(pair);
        }
        let Ok(rt_handle) = tokio::runtime::Handle::try_current() else {
            return None;
        };

        let normal_tx = self.ensure_lane_actor_pool(
            &rt_handle,
            &self.normal_exec_tx,
            &self.normal_actor_handles,
            NORMAL_EXEC_QUEUE_CAP,
            NORMAL_RESIDENT_EXEC_ACTORS,
        );
        let escape_tx = self.ensure_lane_actor_pool(
            &rt_handle,
            &self.escape_exec_tx,
            &self.escape_actor_handles,
            ESCAPE_EXEC_QUEUE_CAP,
            ESCAPE_RESIDENT_EXEC_ACTORS,
        );
        Some((normal_tx, escape_tx))
    }

    fn ensure_lane_actor_pool(
        &self,
        rt_handle: &tokio::runtime::Handle,
        tx_slot: &RwLock<Option<mpsc::Sender<tick_evaluator::PreparedExecutionPlan>>>,
        handles_slot: &Mutex<Vec<JoinHandle<()>>>,
        queue_cap: usize,
        actor_count: usize,
    ) -> mpsc::Sender<tick_evaluator::PreparedExecutionPlan> {
        let mut tx_guard = tx_slot.write();
        if let Some(ref existing) = *tx_guard {
            if !existing.is_closed() {
                return existing.clone();
            }
        }
        let (tx, rx) = mpsc::channel::<tick_evaluator::PreparedExecutionPlan>(queue_cap);
        *tx_guard = Some(tx.clone());
        let shared_rx = Arc::new(tokio::sync::Mutex::new(rx));
        let mut actor_guard = handles_slot.lock();
        actor_guard.retain(|h| !h.is_finished());
        for _ in 0..actor_count {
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
        tx
    }

    pub(super) fn spawn_shard_workers(&self) {
        {
            let mut mb_guard = self.mailbox_handles.lock();
            for h in mb_guard.drain(..) {
                h.abort();
            }
        }
        let _ = self.ensure_resident_actor_pools();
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
    /// 1) 立即锁死租约围栏与新开仓门禁，关闭常规开仓队列入口；
    /// 2) 停止分片邮箱取数并并发撤销 `OrderFsmRegistry` 中全部驻留挂单；
    /// 3) 关闭逃生通道入口并等待常规与专职逃生两组 Actor 在 `grace_timeout` 内自然收敛；
    /// 4) 排空遥测入口队列。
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
        let _ = self.normal_exec_tx.write().take();

        let _ = self.cancel_all_resting_orders(None).await;
        let _ = self.escape_exec_tx.write().take();

        let mut actor_handles: Vec<JoinHandle<()>> = {
            let mut ng = self.normal_actor_handles.lock();
            ng.drain(..).collect()
        };
        actor_handles.extend(self.escape_actor_handles.lock().drain(..));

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

    /// 启动实盘执行引擎后台守护任务：
    /// 1) 将 6 所私有实时账户流（`PrivateUserStreamHub`）桥接驱动至 `OrderFsmRegistry` 并实时解冻终态 `Ambiguous` 预扣；
    /// 2) 启动每 `500ms` 周期权威查单协程持续反查所有跨周期托管的 `Ambiguous` 未知委托！
    pub fn spawn_execution_daemons(&self, shutdown: watch::Receiver<bool>) -> Vec<JoinHandle<()>> {
        let mut handles = self.live_executor.spawn_low_latency_daemons(shutdown.clone());
        let mut ws_rx = self.live_executor.user_stream_hub().subscribe();
        let mut ws_sd = shutdown.clone();
        let ws_node = self.clone();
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
                                let resolved_coid = ws_node
                                    .live_executor
                                    .resolve_client_order_id_from_cloid(&client_order_id);
                                let req_qty = fsm
                                    .get(&resolved_coid)
                                    .map(|r| r.requested_qty)
                                    .unwrap_or(Decimal::ZERO);
                                let next_state = OrderLifecycleState::from_venue_report(
                                    &venue_status,
                                    filled_qty,
                                    req_qty,
                                    is_terminal,
                                );
                                let _ = fsm.apply_update_input(
                                    &resolved_coid,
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
                                if is_terminal || next_state.is_terminal() {
                                    let _ = ws_node.handle_terminal_ws_order_for_ambiguous_escrow(
                                        &resolved_coid,
                                        filled_qty,
                                        avg_fill_price,
                                        fee_usd,
                                        timestamp_ms,
                                    );
                                }
                            }
                            Ok(_) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                                ws_node.observability.record_broadcast_lag(skipped);
                                continue;
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            }
        }));

        let mut ambig_sd = shutdown;
        let ambig_node = self.clone();
        handles.push(tokio::spawn(async move {
            let mut ticker =
                tokio::time::interval(Duration::from_millis(AMBIGUOUS_RECONCILE_DAEMON_INTERVAL_MS));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = ambig_sd.changed() => break,
                    _ = ticker.tick() => {
                        let _ = ambig_node.reconcile_escrowed_ambiguous_orders_once().await;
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
                } else {
                    let inst_hint = alert.opening_strategy_ids.first().map(String::as_str);
                    if let Some(acc) = self.fenced_account_for_position(
                        inst_hint,
                        alert.surviving_exchange,
                        &alert.symbol,
                    ) {
                        alert.scoped_accounts.insert(alert.surviving_exchange, acc);
                    }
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
        self.prune_settled_fenced_account_routing();
        reports
    }

    /// 执行一轮完整的持仓盯市与逃生退场检查：
    /// 即使 `new_entries_paused == true` 或租约已被围栏清空（`leased_instances` 为空），
    /// `<15%` 强平护盾依然通过 `fenced_position_account_routing` 精准路由至原持仓子账户完成救命只减仓强平！
    pub async fn evaluate_and_execute_lifecycle_exits(&self) {
        let _ = self.process_pending_asymmetric_unwinds().await;
        if !self.are_escape_exits_allowed() {
            return;
        }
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
            let is_emergency_liq_shield = pos.distance_to_liq_pct < dec!(15.0);
            // 普通收敛退场在两阶段租约已迁移其他节点时避让；但 <15% 爆仓距离救命强平无条件放行防穿仓！
            if !is_emergency_liq_shield
                && pos
                    .opening_strategy_ids
                    .iter()
                    .any(|id| self.is_instance_lease_revoked(id))
            {
                continue;
            }
            if entries_paused && !is_emergency_liq_shield && pos.is_funding() {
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

        // 若单腿方向仓未持久化 scoped_accounts 且处于围栏期，统一构建围栏期回退子账户作用域执行三屏障平仓
        let dir_fallback_scope: HashMap<ExchangeId, String> = {
            let mut m = HashMap::new();
            for dpos in self.position_mgr.all_directional_positions() {
                if dpos.scoped_accounts.is_empty() && !m.contains_key(&dpos.exchange) {
                    if let Some(acc) = self.fenced_account_for_position(
                        dpos.opening_strategy_id.as_deref(),
                        dpos.exchange,
                        &dpos.symbol,
                    ) {
                        m.insert(dpos.exchange, acc);
                    }
                }
            }
            m
        };
        let dir_fut = self
            .position_mgr
            .settle_due_directional_positions_with_vault(
                &self.store,
                dyn_exec,
                Some(&self.credential_vault),
            );
        let dir_closes = if dir_fallback_scope.is_empty() {
            dir_fut.await
        } else {
            self.credential_vault
                .with_scoped_accounts(dir_fallback_scope, dir_fut)
                .await
        };
        for dir_rep in dir_closes {
            info!(
                summary = %dir_rep.summary,
                pnl_usd = %dir_rep.realized_pnl_usd,
                "arb-worker 自动完成单腿量化持仓三屏障子账户平仓闭环"
            );
            self.record_closed_directional_outcome(dir_rep);
        }
        self.prune_settled_fenced_account_routing();
    }

    /// 启动分片执行工作池、冷平面无锁量化特征/GBDT 沙箱刷新协程与后台盯市/健康脉冲守护协程。
    pub fn spawn_runtime_loop(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        self.spawn_shard_workers();
        let quant_bg_handle = self.spawn_background_quant_refresh_worker(shutdown.clone());
        let node = self.clone();
        tokio::spawn(async move {
            info!(
                shards = node.cluster.shard_count(),
                normal_actors = NORMAL_RESIDENT_EXEC_ACTORS,
                escape_actors = ESCAPE_RESIDENT_EXEC_ACTORS,
                "arb-worker 4-Plane Sharded Execution Loop started (Physically Isolated Escape Lane + Lock-Free Quant Refresh)"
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
            let _ = quant_bg_handle.await;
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
            escrowed_ambiguous = self.escrowed_ambiguous_plans_count(),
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

/// 在控制面同拍同步的 `synced_order_filled_qty` 中按交易所订单号（`oid:<oid>`）与客户端幂等单号（含 OKX 净化 `clOrdId`、AstralX 去连字符单号及 Hyperliquid `0x...` `cloid`）精确检索快照已覆盖累计成交量。
fn lookup_synced_order_filled_qty(
    synced_map: &BTreeMap<String, Decimal>,
    leg_req: &arb_types::OrderRequest,
    prog: &arb_types::MakerOrderProgress,
) -> Option<Decimal> {
    if synced_map.is_empty() {
        return None;
    }
    let mut matched: Option<Decimal> = None;
    let mut check_key = |key: String| {
        if let Some(&qty) = synced_map.get(&key) {
            matched = Some(matched.map_or(qty, |prev| prev.max(qty)));
        }
    };
    let oid_trim = prog.exchange_order_id.trim();
    if !oid_trim.is_empty() {
        check_key(format!("oid:{}", oid_trim.to_ascii_lowercase()));
        if matches!(leg_req.exchange, ExchangeId::Astralx | ExchangeId::Hotcoin) {
            let oid_no_hyphen = oid_trim.replace('-', "");
            if !oid_no_hyphen.is_empty() {
                check_key(format!("oid:{}", oid_no_hyphen.to_ascii_lowercase()));
            }
        }
    }
    let cid_trim = leg_req.client_order_id.trim();
    if !cid_trim.is_empty() {
        check_key(format!("cid:{}", cid_trim.to_ascii_lowercase()));
        match leg_req.exchange {
            ExchangeId::Okx => {
                let okx_cid = arb_venues::execution::venues::sanitize_okx_cl_ord_id(cid_trim);
                if !okx_cid.is_empty() {
                    check_key(format!("cid:{}", okx_cid.to_ascii_lowercase()));
                }
            }
            ExchangeId::Astralx | ExchangeId::Hotcoin => {
                let clean_cid = cid_trim.replace('-', "");
                if !clean_cid.is_empty() {
                    check_key(format!("cid:{}", clean_cid.to_ascii_lowercase()));
                }
            }
            ExchangeId::Hyperliquid => {
                let hl_cloid =
                    arb_venues::execution::venues::hyperliquid::derive_hyperliquid_cloid_hex(
                        cid_trim,
                    );
                check_key(format!("cid:{}", hl_cloid.to_ascii_lowercase()));
            }
            _ => {}
        }
    }
    matched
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

        node.pause_instance_new_orders_transient("live-ofi");
        assert!(node.is_lease_new_orders_paused("live-ofi"));
        node.sync_paused_new_order_instances(HashSet::new());
        assert!(!node.is_lease_new_orders_paused("live-ofi"));

        node.pause_instance_new_orders("fault-inst");
        node.sync_paused_new_order_instances(HashSet::new());
        assert!(node.is_lease_new_orders_paused("fault-inst"));
        node.sync_paused_new_order_instances(HashSet::from(["fault-inst".to_string()]));
        assert!(node.is_lease_new_orders_paused("fault-inst"));
        node.sync_paused_new_order_instances(HashSet::new());
        assert!(!node.is_lease_new_orders_paused("fault-inst"));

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
