//! 分布式工作节点集群协调器（`ClusterFleetCoordinator`）：管理节点注册、心跳租约续期、遥测归并、失联围栏接管（Fencing Watchdog）与集群全景快照。

mod auth_guard;
pub mod data_lake;
mod leverage;
mod placement;
pub use auth_guard::{
    CLUSTER_SIGNATURE_HEADER, CLUSTER_TIMESTAMP_HEADER, CLUSTER_TOKEN_HEADER,
};
pub use data_lake::{
    DataLakeCoordinator, DATA_NODE_HEARTBEAT_TIMEOUT_MS, DATA_NODE_LEASE_TTL_MS,
};
pub use leverage::{AccountClaimedStrategySummary, AccountPoolUsageView, StrategyPoolConflict};
pub use crate::types::AssignStrategyNodeRequest;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::env;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use chrono::Utc;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::warn;
use uuid::Uuid;

use crate::config::{ExecutionMode, FeedMode, RiskConfig};
use crate::engine::ArbitrageEngine;
use crate::rules::{StrategyArchetype, StrategyInstance};
use crate::types::{
    AccountFeeOverride, ClusterInboundHeaderView, ClusterNonceTracker,
    ClusterPrincipalRole, ClusterRuntimeSnapshot, ExchangeId, ExecutionStatus,
    FailoverAuditEvent, FleetClusterSnapshot, FleetPolicyUpdateRequest, HydratedAccountBalance,
    NodeRiskQuota, PlacementPolicy, PlaneNodeHealth, ShardWorkerSnapshot,
    StrategyAssignmentLease, StrategyKind, StrategySandboxSnapshot, WorkerCommandSyncResponse,
    WorkerControlCommand, WorkerControlCommandAck, WorkerHeartbeatRequest, WorkerNodeInfo,
    WorkerNodeStatus, WorkerRegisterRequest, WorkerRuntimeConfigSync, WorkerTelemetryAckResponse,
    WorkerTelemetryPushRequest,
};

use auth_guard::DEFAULT_DEV_CLUSTER_SECRET;

/// 两阶段策略租约迁移挂起记录：
/// - 唯有旧节点 `from_node_id` 明确确认 `ack.success == true` 或旧节点已进入 `Offline` 且其本机单调租约 TTL（`+500ms` 时钟偏斜护栏）已归零后，方可解除并放行 `to_node_id`；
/// - 收到 `ack.success == false` 时按 `250ms -> 500ms -> 1s -> 2s` 指数退避重发，严禁 500Hz WS 撤单风暴与 `6.5s` 超时对仍在线节点盲目双主解锁！
#[derive(Debug, Clone)]
pub struct PendingLeaseHandoff {
    pub instance_id: String,
    pub from_node_id: String,
    pub to_node_id: String,
    pub revoked_lease_epoch: u64,
    pub command_id: Uuid,
    pub fence_deadline_ms: i64,
    pub retry_count: u32,
    pub next_retry_not_before_ms: i64,
    pub retry_dispatched: bool,
    pub timed_out_quarantined: bool,
}

const CLUSTER_EPOCH_RESTART_STEP: u64 = 1_000;
/// 集群租约世代号 Hi-Low 内存预分配块大小：消除高频注册/切换路径在写锁内同步跨洋写 PG 引发的租约超时。
const LEASE_EPOCH_RESERVATION_BLOCK: u64 = 1_024;
/// 剩余预分配世代号低于该阈值时触发异步后台续块，避免阻塞热路径。
const LEASE_EPOCH_REFILL_THRESHOLD: u64 = 64;
const RECENT_EXECUTION_DEDUP_CAP: usize = 16_384;
const MAX_PENDING_COMMANDS_PER_NODE: usize = 256;
const RECENT_COMMAND_ACKS_CAP: usize = 128;

/// Central Control-Plane Coordinator managing distributed `arb-worker` execution nodes,
/// fencing leases (`lease_epoch`), RTT latency-affinity placement, sliced risk budgets,
/// graceful node draining, and dead-node automatic failover.
#[derive(Clone)]
pub struct ClusterFleetCoordinator {
    cluster_secret: String,
    nonce_tracker: Arc<Mutex<ClusterNonceTracker>>,
    leverage_checks: Arc<RwLock<Vec<leverage::Check>>>,
    nodes: Arc<DashMap<String, WorkerNodeInfo>>,
    worker_runtimes: Arc<DashMap<String, ClusterRuntimeSnapshot>>,
    assignments: Arc<RwLock<HashMap<String, StrategyAssignmentLease>>>,
    failover_events: Arc<RwLock<VecDeque<FailoverAuditEvent>>>,
    pending_scenarios: Arc<DashMap<String, Vec<String>>>,
    pending_commands: Arc<DashMap<String, Vec<WorkerControlCommand>>>,
    deferred_strategy_commands: Arc<RwLock<Vec<(String, WorkerControlCommand)>>>,
    pending_handoffs: Arc<DashMap<String, PendingLeaseHandoff>>,
    recent_command_acks: Arc<RwLock<VecDeque<WorkerControlCommandAck>>>,
    ack_waiters: Arc<DashMap<Uuid, Vec<tokio::sync::oneshot::Sender<WorkerControlCommandAck>>>>,
    recent_execution_ids: Arc<Mutex<(VecDeque<Uuid>, HashSet<Uuid>)>>,
    recent_instance_leases: Arc<DashMap<(String, String), i64>>,
    cluster_lease_epoch: Arc<AtomicU64>,
    persisted_epoch_ceiling: Arc<AtomicU64>,
    epoch_refill_in_flight: Arc<AtomicBool>,
    governance_db: Arc<RwLock<Option<crate::persistence::RelationalStore>>>,
    control_wakeup_tx: Arc<watch::Sender<u64>>,
    control_wakeup_rx: watch::Receiver<u64>,
    auto_failover_enabled: Arc<AtomicBool>,
    cluster_paused: Arc<AtomicBool>,
    lease_ttl_ms: Arc<AtomicI64>,
    heartbeat_timeout_ms: Arc<AtomicI64>,
    admin_api_origin: Arc<RwLock<String>>,
    desk_api_origin: Arc<RwLock<String>>,
    /// 当前持有活跃对冲头寸（`HedgedPosition`）、未闭合 `CanonicalRoundTrip` 或未决挂单的策略实例集合（开启跨地域防迁移粘性）。
    sticky_in_position_instances: Arc<RwLock<HashSet<String>>>,
    /// 控制面下发的目标活跃执行分片数治理上限（持久化于 `governance_state` 并随 `WorkerRuntimeConfigSync` 下发）。
    target_worker_shards: Arc<RwLock<Option<usize>>>,
    /// 控制面手工覆盖的交易对合约乘数与步长规格列表（持久化于 `governance_state` 并随 `WorkerRuntimeConfigSync` 下发）。
    catalog_spec_overrides: Arc<RwLock<Vec<arb_types::CatalogSpecOverrideSync>>>,
    /// 控制面统一下发的订阅治理配置快照（持久化于 `governance_state` 并随 `WorkerRuntimeConfigSync` 下发）。
    subscription_governor_sync: Arc<RwLock<Option<arb_types::SubscriptionGovernorSync>>>,
}

impl Default for ClusterFleetCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl ClusterFleetCoordinator {
    pub fn new() -> Self {
        let secret = match env::var("ARB_CLUSTER_SECRET")
            .ok()
            .filter(|s| !s.trim().is_empty())
        {
            Some(s) => s,
            None => {
                warn!(
                    "ARB_CLUSTER_SECRET is not set — falling back to local development cluster secret. Always configure a strong ARB_CLUSTER_SECRET in production!"
                );
                DEFAULT_DEV_CLUSTER_SECRET.to_string()
            }
        };

        let (control_wakeup_tx, control_wakeup_rx) = watch::channel(0u64);

        Self {
            cluster_secret: secret,
            nonce_tracker: Arc::new(Mutex::new(ClusterNonceTracker::default())),
            leverage_checks: Arc::default(),
            nodes: Arc::new(DashMap::new()),
            worker_runtimes: Arc::new(DashMap::new()),
            assignments: Arc::new(RwLock::new(HashMap::new())),
            failover_events: Arc::new(RwLock::new(VecDeque::with_capacity(64))),
            pending_scenarios: Arc::new(DashMap::new()),
            pending_commands: Arc::new(DashMap::new()),
            deferred_strategy_commands: Arc::new(RwLock::new(Vec::new())),
            pending_handoffs: Arc::new(DashMap::new()),
            recent_command_acks: Arc::new(RwLock::new(VecDeque::with_capacity(
                RECENT_COMMAND_ACKS_CAP,
            ))),
            ack_waiters: Arc::new(DashMap::new()),
            recent_execution_ids: Arc::new(Mutex::new((
                VecDeque::with_capacity(crate::persistence::cloud_sql::HOT_CLOSED_HISTORY_CAP),
                HashSet::with_capacity(crate::persistence::cloud_sql::HOT_CLOSED_HISTORY_CAP),
            ))),
            recent_instance_leases: Arc::new(DashMap::new()),
            cluster_lease_epoch: Arc::new(AtomicU64::new(CLUSTER_EPOCH_RESTART_STEP)),
            persisted_epoch_ceiling: Arc::new(AtomicU64::new(CLUSTER_EPOCH_RESTART_STEP)),
            epoch_refill_in_flight: Arc::new(AtomicBool::new(false)),
            governance_db: Arc::new(RwLock::new(None)),
            control_wakeup_tx: Arc::new(control_wakeup_tx),
            control_wakeup_rx,
            auto_failover_enabled: Arc::new(AtomicBool::new(true)),
            cluster_paused: Arc::new(AtomicBool::new(false)),
            lease_ttl_ms: Arc::new(AtomicI64::new(12_000)),
            heartbeat_timeout_ms: Arc::new(AtomicI64::new(16_000)),
            admin_api_origin: Arc::new(RwLock::new("http://127.0.0.1:8080".to_string())),
            desk_api_origin: Arc::new(RwLock::new("http://127.0.0.1:8081".to_string())),
            sticky_in_position_instances: Arc::new(RwLock::new(HashSet::new())),
            target_worker_shards: Arc::new(RwLock::new(None)),
            catalog_spec_overrides: Arc::new(RwLock::new(Vec::new())),
            subscription_governor_sync: Arc::new(RwLock::new(None)),
        }
    }

    /// 绑定治理存储并在管控面启动时水合集群分片/订阅治理/规格覆盖项，同时将全局单调租约世代号向上跨步递增 `+1_000` 并立即落盘。
    pub fn attach_governance_db(&self, db: crate::persistence::RelationalStore) {
        let loaded = db
            .load_governance_state_json("cluster_lease_epoch")
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
            .and_then(|v| v.get("epoch").and_then(|e| e.as_u64()))
            .unwrap_or(0);
        let bumped = loaded
            .saturating_add(CLUSTER_EPOCH_RESTART_STEP)
            .max(CLUSTER_EPOCH_RESTART_STEP);
        let initial_ceiling = bumped.saturating_add(LEASE_EPOCH_RESERVATION_BLOCK);
        self.cluster_lease_epoch.store(bumped, Ordering::SeqCst);
        self.persisted_epoch_ceiling
            .store(initial_ceiling, Ordering::SeqCst);

        if let Some(raw_shards) = db
            .load_governance_state_json("target_worker_shards")
            .ok()
            .flatten()
        {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw_shards) {
                if let Some(n) = val.get("worker_shards").and_then(|x| x.as_u64()) {
                    *self.target_worker_shards.write() = Some((n as usize).clamp(1, 32));
                }
            }
        }
        if let Some(raw_specs) = db
            .load_governance_state_json("catalog_spec_overrides")
            .ok()
            .flatten()
        {
            if let Ok(specs) =
                serde_json::from_str::<Vec<arb_types::CatalogSpecOverrideSync>>(&raw_specs)
            {
                *self.catalog_spec_overrides.write() = specs;
            }
        }
        if let Some(raw_sub) = db
            .load_governance_state_json("subscription_governor_config")
            .ok()
            .flatten()
        {
            if let Ok(sub) = serde_json::from_str::<arb_types::SubscriptionGovernorSync>(&raw_sub) {
                *self.subscription_governor_sync.write() = Some(sub);
            }
        }

        *self.governance_db.write() = Some(db);
        self.persist_cluster_lease_epoch(initial_ceiling);
    }

    /// 更新并持久化目标工作节点活跃分片数上限，同时唤醒集群同步。
    pub fn set_target_worker_shards(&self, shards: usize) -> anyhow::Result<()> {
        let clamped = shards.clamp(1, 32);
        if let Some(db) = self.governance_db.read().clone() {
            let raw = serde_json::json!({ "worker_shards": clamped }).to_string();
            db.upsert_governance_state_json(
                "target_worker_shards",
                Utc::now().timestamp_millis(),
                &raw,
            )?;
        }
        *self.target_worker_shards.write() = Some(clamped);
        self.notify_control_change();
        Ok(())
    }

    pub fn target_worker_shards(&self) -> Option<usize> {
        *self.target_worker_shards.read()
    }

    /// 更新并持久化订阅治理下发配置快照，同时唤醒集群同步。
    pub fn set_subscription_governor_sync(
        &self,
        sync: arb_types::SubscriptionGovernorSync,
    ) -> anyhow::Result<()> {
        if let Some(db) = self.governance_db.read().clone() {
            let raw = serde_json::to_string(&sync)?;
            db.upsert_governance_state_json(
                "subscription_governor_config",
                Utc::now().timestamp_millis(),
                &raw,
            )?;
        }
        *self.subscription_governor_sync.write() = Some(sync);
        self.notify_control_change();
        Ok(())
    }

    pub fn subscription_governor_sync(&self) -> Option<arb_types::SubscriptionGovernorSync> {
        self.subscription_governor_sync.read().clone()
    }

    /// 新增或更新单个合约规格手工覆盖项并持久化于 `governance_state`，同时唤醒集群同步。
    pub fn upsert_catalog_spec_override(
        &self,
        spec: arb_types::CatalogSpecOverrideSync,
    ) -> anyhow::Result<()> {
        let mut next = self.catalog_spec_overrides.read().clone();
        next.retain(|item| {
            !(item.exchange == spec.exchange
                && item.instrument == spec.instrument
                && item.symbol.eq_ignore_ascii_case(&spec.symbol))
        });
        next.push(spec);
        if let Some(db) = self.governance_db.read().clone() {
            let raw = serde_json::to_string(&next)?;
            db.upsert_governance_state_json(
                "catalog_spec_overrides",
                Utc::now().timestamp_millis(),
                &raw,
            )?;
        }
        *self.catalog_spec_overrides.write() = next;
        self.notify_control_change();
        Ok(())
    }

    pub fn catalog_spec_overrides(&self) -> Vec<arb_types::CatalogSpecOverrideSync> {
        self.catalog_spec_overrides.read().clone()
    }

    /// 显式标记或清除指定策略实例的在仓防迁移节点粘性（供实时成交/平仓与回归测试精确驱动）。
    pub fn set_instance_in_position_sticky(&self, instance_id: &str, sticky: bool) {
        let mut guard = self.sticky_in_position_instances.write();
        if sticky {
            guard.insert(instance_id.to_string());
        } else {
            guard.remove(instance_id);
        }
    }

    pub fn is_instance_in_position_sticky(&self, instance_id: &str) -> bool {
        self.sticky_in_position_instances.read().contains(instance_id)
    }

    /// 从 `PositionManager` 活跃敞口对冲仓（含 `Open / Closing / Degraded / ManualInterventionRequired`）、`CanonicalRoundTripLedger` 未闭合闭环及 `ExchangeLedgerStore` 在途持仓/未成交挂单刷新全量策略在仓粘性集合。
    pub fn sync_sticky_in_position_instances(&self, engine: &ArbitrageEngine) {
        let mut next: HashSet<String> = HashSet::new();
        for hp in engine.position_mgr.all_positions() {
            if !hp.status.is_active_exposure() {
                continue;
            }
            for sid in hp.opening_strategy_ids {
                if !sid.trim().is_empty() {
                    next.insert(sid);
                }
            }
        }
        for rt in engine.rule_engine.round_trip_ledger().list_round_trips() {
            if rt.status != arb_ledger::RoundTripStatus::Closed
                && !rt.instance_id.trim().is_empty()
                && rt.instance_id != arb_ledger::round_trip::UNATTRIBUTED_INSTANCE_ID
            {
                next.insert(rt.instance_id);
            }
        }
        let ledger_snap = engine.exchange_ledger.position_evidence();
        if !ledger_snap.positions.is_empty() || ledger_snap.open_orders_count > 0 {
            let assigns = self.assignments.read();
            for inst in engine.rule_engine.list_instances() {
                if !inst.enabled {
                    continue;
                }
                if let Some(lease) = assigns.get(&inst.instance_id) {
                    let has_exp = inst.symbols.iter().any(|sym| {
                        Self::instance_has_live_symbol_exposure(engine, &inst, lease, sym)
                    });
                    if has_exp {
                        next.insert(inst.instance_id);
                    }
                }
            }
        }
        *self.sticky_in_position_instances.write() = next;
    }

    /// 向所有在线/排空中的工作节点广播 `ResetP99Sandbox` 隔离沙盒复位指令。
    pub fn enqueue_reset_p99_sandbox_all(&self, strategy_id: &str) -> usize {
        let targets: Vec<String> = self
            .nodes
            .iter()
            .filter(|e| {
                matches!(
                    e.value().status,
                    WorkerNodeStatus::Online | WorkerNodeStatus::Draining
                )
            })
            .map(|e| e.key().clone())
            .collect();
        for nid in &targets {
            self.enqueue_worker_command(
                nid,
                WorkerControlCommand::ResetP99Sandbox {
                    command_id: Uuid::new_v4(),
                    sandbox_id: strategy_id.to_string(),
                    reason: "Operator reset P99 sandbox via Admin Console".to_string(),
                },
            );
        }
        self.notify_control_change();
        targets.len()
    }

    /// 查询当前占用指定子账户 `account_id` 且处于活跃运行态（非暂停新单）的实盘策略实例 ID 列表（供内部保证金划转并发安全门禁核验）。
    pub fn active_unpaused_live_leases_using_account(&self, account_id: &str) -> Vec<String> {
        let target = account_id.trim();
        if target.is_empty() {
            return Vec::new();
        }
        let mut holders = Vec::new();
        for lease in self.assignments.read().values() {
            if !lease.enabled
                || lease.pause_new_orders
                || !matches!(lease.stage_key.as_str(), "canary_live" | "production_live")
                || lease.assigned_node_id.is_none()
            {
                continue;
            }
            let uses_acc = lease.account_ids.iter().any(|a| a == target)
                || lease.claimed_accounts.values().any(|a| a == target);
            if uses_acc {
                holders.push(lease.instance_id.clone());
            }
        }
        holders.sort();
        holders
    }

    fn persist_cluster_lease_epoch(&self, epoch: u64) {
        let Some(db) = self.governance_db.read().clone() else {
            return;
        };
        let raw = serde_json::json!({ "epoch": epoch }).to_string();
        let _ = db.upsert_governance_state_json(
            "cluster_lease_epoch",
            Utc::now().timestamp_millis(),
            &raw,
        );
    }

    fn maybe_refill_epoch_ceiling_async(&self, current_epoch: u64) {
        let ceiling = self.persisted_epoch_ceiling.load(Ordering::Acquire);
        if ceiling.saturating_sub(current_epoch) > LEASE_EPOCH_REFILL_THRESHOLD {
            return;
        }
        if self
            .epoch_refill_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let Some(db) = self.governance_db.read().clone() else {
            self.epoch_refill_in_flight.store(false, Ordering::Release);
            return;
        };
        let ceiling_atomic = Arc::clone(&self.persisted_epoch_ceiling);
        let in_flight = Arc::clone(&self.epoch_refill_in_flight);
        let next_target = ceiling
            .max(current_epoch)
            .saturating_add(LEASE_EPOCH_RESERVATION_BLOCK);
        let spawned = std::thread::Builder::new()
            .name("arb-epoch-refill".to_string())
            .spawn(move || {
                let raw = serde_json::json!({ "epoch": next_target }).to_string();
                if let Err(err) = db.upsert_governance_state_json(
                    "cluster_lease_epoch",
                    Utc::now().timestamp_millis(),
                    &raw,
                ) {
                    tracing::warn!(
                        error = %err,
                        target_epoch = next_target,
                        "Failed to asynchronously advance persisted cluster_lease_epoch ceiling"
                    );
                } else {
                    ceiling_atomic.fetch_max(next_target, Ordering::Release);
                }
                in_flight.store(false, Ordering::Release);
            });
        if spawned.is_err() {
            self.epoch_refill_in_flight.store(false, Ordering::Release);
        }
    }

    /// 分配下一个全局严格单调递增的集群/策略租约世代号（Hi-Low 内存块 `O(1)` 零 I/O，逼近上限时异步后台续块）。
    pub fn next_monotonic_epoch(&self) -> u64 {
        let next = self.cluster_lease_epoch.fetch_add(1, Ordering::SeqCst) + 1;
        self.maybe_refill_epoch_ceiling_async(next);
        next
    }

    /// 读取当前全局单调租约世代高水位。
    pub fn current_cluster_lease_epoch(&self) -> u64 {
        self.cluster_lease_epoch.load(Ordering::SeqCst)
    }

    /// 订阅控制面主动推送唤醒信号（供常驻工作节点 WebSocket 流在 `< 5ms` 内推送熔断、撤单、平仓或租约变更）。
    pub fn subscribe_control_wakeup(&self) -> watch::Receiver<u64> {
        self.control_wakeup_rx.clone()
    }

    /// 触发全集群已连接工作节点 WebSocket 流立即主动推送最新 `WorkerCommandSyncResponse`。
    pub fn notify_control_change(&self) {
        self.control_wakeup_tx.send_modify(|rev| {
            *rev = rev.wrapping_add(1);
        });
    }

    /// 判断指定工作节点是否已在当前协调器完成注册。
    pub fn is_node_registered(&self, node_id: &str) -> bool {
        self.nodes.contains_key(node_id)
    }

    /// 向指定工作节点入队一条强类型控制指令（自动去重并限制队列上界），并立即唤醒 `< 5ms` 主动推送通道。
    pub(crate) fn control_command_id(cmd: &WorkerControlCommand) -> Uuid {
        match cmd {
            WorkerControlCommand::EmergencyKillSwitch { command_id, .. }
            | WorkerControlCommand::RevokeStrategyLease { command_id, .. }
            | WorkerControlCommand::UnwindPositions { command_id, .. }
            | WorkerControlCommand::ResetP99Sandbox { command_id, .. } => *command_id,
        }
    }

    #[inline]
    pub(crate) fn is_critical_fencing_command(cmd: &WorkerControlCommand) -> bool {
        matches!(
            cmd,
            WorkerControlCommand::EmergencyKillSwitch { .. }
                | WorkerControlCommand::RevokeStrategyLease { .. }
                | WorkerControlCommand::UnwindPositions { .. }
        )
    }

    /// 向指定工作节点入队控制指令：满载时严禁淘汰 `EmergencyKillSwitch / RevokeStrategyLease / UnwindPositions` 高优围栏/逃生指令！
    pub fn enqueue_worker_command(&self, node_id: &str, cmd: WorkerControlCommand) {
        {
            let mut entry = self
                .pending_commands
                .entry(node_id.to_string())
                .or_default();
            if let WorkerControlCommand::EmergencyKillSwitch { .. } = cmd {
                entry.retain(|c| !matches!(c, WorkerControlCommand::EmergencyKillSwitch { .. }));
            } else if let WorkerControlCommand::RevokeStrategyLease {
                ref instance_id,
                revoked_lease_epoch,
                ..
            } = cmd
            {
                // 合并同一策略实例更早世代的重复吊销指令，避免挤占队列槽位
                entry.retain(|c| {
                    !matches!(
                        c,
                        WorkerControlCommand::RevokeStrategyLease {
                            instance_id: prev_id,
                            revoked_lease_epoch: prev_ep,
                            ..
                        } if prev_id == instance_id && *prev_ep <= revoked_lease_epoch
                    )
                });
            }
            let target_id = Self::control_command_id(&cmd);
            if !entry
                .iter()
                .any(|c| Self::control_command_id(c) == target_id)
            {
                if entry.len() >= MAX_PENDING_COMMANDS_PER_NODE {
                    if let Some(low_idx) = entry
                        .iter()
                        .position(|c| !Self::is_critical_fencing_command(c))
                    {
                        entry.remove(low_idx);
                    } else if !Self::is_critical_fencing_command(&cmd) {
                        // 队列内全部为高优围栏/平仓指令时，直接丢弃低优指令（如 ResetP99Sandbox），绝不挤出围栏逃生通道！
                        return;
                    }
                }
                entry.push(cmd);
            }
        }
        self.notify_control_change();
    }

    /// 在全局紧急熔断（Kill-Switch）触发或解除时，向所有在线及优雅排空中的工作节点自动下发 `EmergencyKillSwitch` 撤单停机指令并毫秒级唤醒推送。
    pub fn enqueue_emergency_kill_switch_all(&self, active: bool, reason: &str) -> usize {
        let targets: Vec<String> = self
            .nodes
            .iter()
            .filter(|e| {
                matches!(
                    e.value().status,
                    WorkerNodeStatus::Online | WorkerNodeStatus::Draining
                )
            })
            .map(|e| e.key().clone())
            .collect();
        for nid in &targets {
            self.enqueue_worker_command(
                nid,
                WorkerControlCommand::EmergencyKillSwitch {
                    command_id: Uuid::new_v4(),
                    active,
                    cancel_all_open_orders: active,
                    reason: reason.to_string(),
                },
            );
        }
        self.notify_control_change();
        targets.len()
    }

    /// 向集群内全部在线/排空工作节点广播一键平仓/清扫指令（管控面实盘零直接下单）。
    pub fn enqueue_unwind_all_workers(
        &self,
        exchange: Option<ExchangeId>,
        symbol: Option<String>,
        close_perp: bool,
        liquidate_spot: bool,
        max_slippage_bps: Decimal,
        reason: &str,
    ) -> Vec<Uuid> {
        let targets: Vec<String> = self
            .nodes
            .iter()
            .filter(|e| {
                matches!(
                    e.value().status,
                    WorkerNodeStatus::Online | WorkerNodeStatus::Draining
                )
            })
            .map(|e| e.key().clone())
            .collect();
        let mut ids = Vec::with_capacity(targets.len());
        for nid in targets {
            let cid = Uuid::new_v4();
            ids.push(cid);
            self.enqueue_worker_command(
                &nid,
                WorkerControlCommand::UnwindPositions {
                    command_id: cid,
                    instance_id: None,
                    account_id: None,
                    exchange,
                    symbol: symbol.clone(),
                    close_perp,
                    liquidate_spot,
                    max_slippage_bps,
                    reason: reason.to_string(),
                },
            );
        }
        self.notify_control_change();
        ids
    }

    /// 查询指定策略实例当前在租约表中分配的目标执行节点 ID。
    pub fn assigned_node_for_instance(&self, instance_id: &str) -> Option<String> {
        self.assignments
            .read()
            .get(instance_id)
            .and_then(|l| l.assigned_node_id.clone())
    }

    /// 按策略租约归属向持有该策略的工作节点入队 `UnwindPositions` 平仓/卖币指令；支持传入租约吊销前捕获的 `preferred_node_id` 以防吊销后误路由至无关在线节点。
    #[allow(clippy::too_many_arguments)]
    pub fn enqueue_strategy_unwind_to_preferred_node(
        &self,
        instance_id: &str,
        preferred_node_id: Option<&str>,
        account_id: Option<String>,
        exchange: Option<ExchangeId>,
        symbol: Option<String>,
        close_perp: bool,
        liquidate_spot: bool,
        max_slippage_bps: Decimal,
        reason: &str,
    ) -> (Option<String>, Uuid) {
        let cid = Uuid::new_v4();
        let cmd = WorkerControlCommand::UnwindPositions {
            command_id: cid,
            instance_id: Some(instance_id.to_string()),
            account_id,
            exchange,
            symbol,
            close_perp,
            liquidate_spot,
            max_slippage_bps,
            reason: reason.to_string(),
        };
        let is_node_live = |nid: &str| -> bool {
            self.nodes.get(nid).is_some_and(|n| {
                matches!(
                    n.status,
                    WorkerNodeStatus::Online | WorkerNodeStatus::Draining
                )
            })
        };
        let assigned_opt = preferred_node_id
            .filter(|nid| is_node_live(nid))
            .map(str::to_string)
            .or_else(|| {
                self.assignments
                    .read()
                    .get(instance_id)
                    .and_then(|l| l.assigned_node_id.clone())
                    .filter(|nid| is_node_live(nid))
            });
        let target_node = assigned_opt
            .or_else(|| {
                self.pending_handoffs
                    .get(instance_id)
                    .map(|h| h.from_node_id.clone())
                    .filter(|nid| is_node_live(nid))
            })
            .or_else(|| {
                self.nodes
                    .iter()
                    .find(|e| {
                        e.value().status == WorkerNodeStatus::Online
                            && exchange
                                .is_none_or(|ex| Self::worker_supports_exchange(e.value(), ex))
                    })
                    .map(|e| e.key().clone())
            });
        if let Some(ref nid) = target_node {
            self.enqueue_worker_command(nid, cmd);
        } else {
            let mut guard = self.deferred_strategy_commands.write();
            if guard.len() >= MAX_PENDING_COMMANDS_PER_NODE {
                if let Some(low_idx) = guard
                    .iter()
                    .position(|(_, c)| !Self::is_critical_fencing_command(c))
                {
                    guard.remove(low_idx);
                }
            }
            guard.push((instance_id.to_string(), cmd));
            self.notify_control_change();
        }
        (target_node, cid)
    }

    /// 按策略租约归属向持有该策略的工作节点入队 `UnwindPositions` 平仓/卖币指令；若当前无在线节点持有租约则暂存待节点重连后即时派发。
    #[allow(clippy::too_many_arguments)]
    pub fn enqueue_strategy_unwind(
        &self,
        instance_id: &str,
        account_id: Option<String>,
        exchange: Option<ExchangeId>,
        symbol: Option<String>,
        close_perp: bool,
        liquidate_spot: bool,
        max_slippage_bps: Decimal,
        reason: &str,
    ) -> (Option<String>, Uuid) {
        self.enqueue_strategy_unwind_to_preferred_node(
            instance_id,
            None,
            account_id,
            exchange,
            symbol,
            close_perp,
            liquidate_spot,
            max_slippage_bps,
            reason,
        )
    }

    /// 处理工作节点回传的 `command_acks`：
    /// 收到 `RevokeStrategyLease` 回执时严格校验 `ack.success == true` 方可解除 `pending_handoffs` 放行新节点；
    /// 若 `ack.success == false`，保持租约移交冻结并按 `250ms -> 500ms -> 1s -> 2s` 指数退避调度重试，根除 500Hz WS 撤单风暴。
    pub fn process_command_acks(&self, node_id: &str, acks: &[WorkerControlCommandAck]) {
        if acks.is_empty() {
            return;
        }
        let now_ms = Utc::now().timestamp_millis();
        let mut unlocked_handoff = false;
        if let Some(mut entry) = self.pending_commands.get_mut(node_id) {
            for ack in acks {
                entry.retain(|cmd| Self::control_command_id(cmd) != ack.command_id);
            }
        }
        for ack in acks {
            let matched_inst = self
                .pending_handoffs
                .iter()
                .find(|h| {
                    h.value().from_node_id == node_id
                        && (h.value().command_id == ack.command_id
                            || (ack
                                .instance_id
                                .as_deref()
                                .is_some_and(|id| id == h.value().instance_id)
                                && ack
                                    .revoked_lease_epoch
                                    .is_none_or(|ep| ep >= h.value().revoked_lease_epoch)))
                })
                .map(|h| h.key().clone());
            if let Some(inst_id) = matched_inst {
                if ack.success {
                    self.pending_handoffs.remove(&inst_id);
                    if let Some(lease) = self.assignments.write().get_mut(&inst_id) {
                        lease.pause_new_orders = false;
                    }
                    unlocked_handoff = true;
                } else if let Some(mut handoff) = self.pending_handoffs.get_mut(&inst_id) {
                    let backoff_ms = (250_i64 << handoff.retry_count.min(3)).min(2_000);
                    handoff.retry_count = handoff.retry_count.saturating_add(1);
                    handoff.command_id = Uuid::new_v4();
                    handoff.next_retry_not_before_ms = now_ms.saturating_add(backoff_ms);
                    handoff.retry_dispatched = false;
                    warn!(
                        node_id = %node_id,
                        instance_id = %inst_id,
                        revoked_lease_epoch = handoff.revoked_lease_epoch,
                        retry_count = handoff.retry_count,
                        backoff_ms = backoff_ms,
                        detail = %ack.message,
                        "RevokeStrategyLease ACK returned success=false; keeping pending_handoffs frozen with exponential backoff"
                    );
                }
            }
            {
                let mut recent = self.recent_command_acks.write();
                if !recent.iter().any(|x| x.command_id == ack.command_id) {
                    if recent.len() >= RECENT_COMMAND_ACKS_CAP {
                        recent.pop_back();
                    }
                    recent.push_front(ack.clone());
                }
            }
            if let Some((_, waiters)) = self.ack_waiters.remove(&ack.command_id) {
                for tx in waiters {
                    let _ = tx.send(ack.clone());
                }
            }
        }
        self.flush_due_handoff_retries(now_ms);
        if unlocked_handoff {
            self.notify_control_change();
        }
    }

    /// 将已到达指数退避到期时间的 `RevokeStrategyLease` 挂起重试指令重新投递给仍在线的源工作节点。
    pub fn flush_due_handoff_retries(&self, now_ms: i64) -> usize {
        let mut due_cmds: Vec<(String, WorkerControlCommand)> = Vec::new();
        for mut entry in self.pending_handoffs.iter_mut() {
            let handoff = entry.value_mut();
            if handoff.retry_dispatched || now_ms < handoff.next_retry_not_before_ms {
                continue;
            }
            let source_alive = self.nodes.get(&handoff.from_node_id).is_some_and(|n| {
                matches!(
                    n.status,
                    WorkerNodeStatus::Online | WorkerNodeStatus::Draining
                )
            });
            if !source_alive {
                continue;
            }
            handoff.retry_dispatched = true;
            due_cmds.push((
                handoff.from_node_id.clone(),
                WorkerControlCommand::RevokeStrategyLease {
                    command_id: handoff.command_id,
                    instance_id: handoff.instance_id.clone(),
                    revoked_lease_epoch: handoff.revoked_lease_epoch,
                    cancel_resting_orders: true,
                    reason: format!(
                        "Exponential backoff retry #{} fencing revocation on {}",
                        handoff.retry_count, handoff.from_node_id
                    ),
                },
            ));
        }
        let count = due_cmds.len();
        for (nid, cmd) in due_cmds {
            self.enqueue_worker_command(&nid, cmd);
        }
        count
    }

    /// 异步等待指定控制指令 `command_id` 的工作节点执行回执，超时后清理等待者并返回 `None`。
    pub async fn await_command_ack(
        &self,
        command_id: Uuid,
        timeout: Duration,
    ) -> Option<WorkerControlCommandAck> {
        if let Some(found) = self
            .recent_command_acks
            .read()
            .iter()
            .find(|a| a.command_id == command_id)
            .cloned()
        {
            return Some(found);
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.ack_waiters.entry(command_id).or_default().push(tx);
        // 注册后再复查一次，消除与并发 process_command_acks 之间的竞态窗口
        if let Some(found) = self
            .recent_command_acks
            .read()
            .iter()
            .find(|a| a.command_id == command_id)
            .cloned()
        {
            self.ack_waiters.remove(&command_id);
            return Some(found);
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(ack)) => Some(ack),
            _ => {
                self.ack_waiters.remove(&command_id);
                None
            }
        }
    }

    /// 查询最近已确认的工作节点控制指令回执快照。
    pub fn recent_command_acks_snapshot(&self) -> Vec<WorkerControlCommandAck> {
        self.recent_command_acks.read().iter().cloned().collect()
    }

    /// 查询指定策略当前是否存在尚未完成旧节点撤销确认的两阶段挂起迁移记录。
    pub fn pending_handoff_for_instance(&self, instance_id: &str) -> Option<PendingLeaseHandoff> {
        let now_ms = Utc::now().timestamp_millis();
        self.prune_expired_handoffs(now_ms);
        self.pending_handoffs
            .get(instance_id)
            .map(|e| e.value().clone())
    }

    /// 查询指定策略实例当前在租约分配表中获配的子账户集合（用于精确界定单策略浮盈亏与平仓账户范围）。
    pub fn leased_accounts_for_instance(&self, instance_id: &str) -> HashSet<String> {
        let mut out = HashSet::new();
        if let Some(lease) = self.assignments.read().get(instance_id) {
            for id in &lease.account_ids {
                out.insert(id.clone());
            }
            for id in lease.claimed_accounts.values() {
                out.insert(id.clone());
            }
        }
        out
    }

    /// 为常驻 WebSocket 主动推送构造指定工作节点的最新同步载荷。
    pub fn build_push_sync_for_worker(
        &self,
        node_id: &str,
        engine: &ArbitrageEngine,
    ) -> Result<WorkerCommandSyncResponse> {
        self.build_sync_response(node_id, engine)
    }


    pub fn set_api_origins(&self, admin_origin: String, desk_origin: String) {
        *self.admin_api_origin.write() = admin_origin;
        *self.desk_api_origin.write() = desk_origin;
    }

    pub fn set_cluster_paused(&self, paused: bool) {
        let prev = self.cluster_paused.swap(paused, Ordering::SeqCst);
        if prev != paused {
            self.notify_control_change();
        }
    }

    pub fn is_cluster_paused(&self) -> bool {
        self.cluster_paused.load(Ordering::Relaxed)
    }

    /// 判断当前集群是否存在支持指定交易所的在线 `arb-worker` 执行节点。
    pub fn has_online_worker_for_exchange(&self, ex: ExchangeId) -> bool {
        self.nodes.iter().any(|entry| {
            entry.value().status == WorkerNodeStatus::Online
                && Self::worker_supports_exchange(entry.value(), ex)
        })
    }

    pub fn enqueue_sim_scenario(&self, scenario: &str) {
        let wanted_prefix = match scenario {
            "funding" => "derivatives_funding_lifecycle",
            "triangular" => "auto_graph_triangular",
            "wick_sniper" => "dislocation_wick_sniper",
            _ => "spatial_",
        };

        let online_ids: HashSet<String> = self
            .nodes
            .iter()
            .filter(|e| e.value().status == WorkerNodeStatus::Online)
            .map(|e| e.key().clone())
            .collect();

        let lease_matched_node = self
            .assignments
            .read()
            .values()
            .find(|l| {
                l.enabled
                    && l.archetype_key.starts_with(wanted_prefix)
                    && l.assigned_node_id
                        .as_deref()
                        .is_some_and(|nid| online_ids.contains(nid))
            })
            .and_then(|l| l.assigned_node_id.clone());

        let target_opt = lease_matched_node
            .or_else(|| {
                self.nodes
                    .iter()
                    .find(|e| {
                        e.value().status == WorkerNodeStatus::Online
                            && !e.value().assigned_instance_ids.is_empty()
                    })
                    .map(|e| e.key().clone())
            })
            .or_else(|| {
                self.nodes
                    .iter()
                    .find(|e| e.value().status == WorkerNodeStatus::Online)
                    .map(|e| e.key().clone())
            });

        if let Some(nid) = target_opt {
            self.pending_scenarios
                .entry(nid)
                .or_default()
                .push(scenario.to_string());
        }
    }

    /// 向当前所有在线工作节点广播一条一次性内部控制指令（如触发节点本地样本库立即重训模型）。
    pub fn broadcast_worker_command(&self, cmd: &str) -> usize {
        let online_ids: Vec<String> = self
            .nodes
            .iter()
            .filter(|e| e.value().status == WorkerNodeStatus::Online)
            .map(|e| e.key().clone())
            .collect();
        let count = online_ids.len();
        for nid in online_ids {
            self.pending_scenarios
                .entry(nid)
                .or_default()
                .push(cmd.to_string());
        }
        count
    }

    pub fn online_worker_count(&self) -> usize {
        self.nodes
            .iter()
            .filter(|n| n.value().status == WorkerNodeStatus::Online)
            .count()
    }

    /// 从当前在线执行节点上报的交易所实测延迟中，选出指定交易所延迟最低的节点区域 `(region, node_id, rtt_ms)`。
    pub fn lowest_rtt_region_for_exchange(
        &self,
        exchange: ExchangeId,
    ) -> Option<(String, String, u64)> {
        self.nodes
            .iter()
            .filter(|entry| entry.value().status == WorkerNodeStatus::Online)
            .filter_map(|entry| {
                let info = entry.value();
                let rtt = info
                    .venue_latencies
                    .iter()
                    .find(|probe| probe.exchange == exchange)?
                    .rtt_ms;
                Some((info.region.clone(), info.node_id.clone(), rtt))
            })
            .min_by_key(|(_, _, rtt)| *rtt)
    }

    /// 汇总当前在线节点对各交易所的最低实测热连接 RTT，实时刷新账户注册表的内存延迟快照。
    pub(super) fn sync_best_latencies_to_accounts(&self, engine: &ArbitrageEngine) {
        let best_list: Vec<(ExchangeId, String, String, u64)> = ExchangeId::ALL
            .iter()
            .filter_map(|&ex| {
                let (reg, nid, rtt) = self.lowest_rtt_region_for_exchange(ex)?;
                Some((ex, reg, nid, rtt))
            })
            .collect();
        engine
            .account_registry
            .sync_live_venue_latencies(&best_list);
    }


    pub fn register_worker(
        &self,
        req: WorkerRegisterRequest,
        engine: &ArbitrageEngine,
    ) -> Result<WorkerCommandSyncResponse> {
        let now_ms = Utc::now().timestamp_millis();
        let ttl = self.lease_ttl_ms.load(Ordering::Relaxed);
        let next_epoch = self.next_monotonic_epoch();
        self.pending_commands.remove(&req.node_id);

        let info = WorkerNodeInfo {
            node_id: req.node_id.clone(),
            hostname: req.hostname,
            region: req.region,
            zone: req.zone,
            listen_addr: req.listen_addr,
            status: WorkerNodeStatus::Online,
            worker_shards: req.worker_shards.clamp(1, 32),
            cpu_usage_pct: Decimal::ZERO,
            memory_mb: 0,
            active_ws_streams: 0,
            venue_latencies: req.venue_latencies,
            tags: req.tags,
            assigned_instance_ids: Vec::new(),
            lease_epoch: next_epoch,
            lease_expires_at_ms: now_ms + ttl,
            last_heartbeat_ms: now_ms,
            registered_at_ms: now_ms,
            risk_quota: NodeRiskQuota::default(),
            processed_ticks_total: 0,
            opportunities_total: 0,
            fills_total: 0,
            realized_pnl_usd: Decimal::ZERO,
            current_exposure_usd: Decimal::ZERO,
            outbox_buffered: 0,
            in_flight_legs: 0,
            active_exposure_instance_ids: Vec::new(),
            binary_version: req.binary_version,
        };
        self.nodes.insert(req.node_id.clone(), info);
        self.sync_best_latencies_to_accounts(engine);

        let cfg = engine.config_mgr.get();
        let rk_snap = engine.risk_engine.status_snapshot();
        let _ = self.reconcile_assignments_with_registry(
            &engine.rule_engine.list_instances(),
            Some(&engine.account_registry),
            &cfg.risk,
            rk_snap.circuit_breaker_active,
            rk_snap.circuit_breaker_reason,
            Some("Worker node joined cluster"),
        );

        self.build_sync_response(&req.node_id, engine)
    }

    /// 计算剔除滑动租约过期时间戳后的确定性控制状态 64 位 FNV-1a 摘要，用于双工长连接增量续租。
    pub fn compute_worker_sync_digest(sync: &WorkerCommandSyncResponse) -> u64 {
        const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
        const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
        let mut normalized = sync.clone();
        normalized.lease_expires_at_ms = 0;
        normalized.lease_ttl_remaining_ms = 0;
        for lease in &mut normalized.assigned_leases {
            lease.lease_expires_at_ms = 0;
            lease.lease_ttl_remaining_ms = 0;
        }
        if let Some(ref mut rt) = normalized.runtime_config {
            for hydrated in &mut rt.hydrated_accounts {
                hydrated.synced_at_ms = 0;
            }
        }
        let Ok(bytes) = serde_json::to_vec(&normalized) else {
            return 0;
        };
        let mut hash = FNV_OFFSET_BASIS;
        for byte in bytes {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        hash
    }

    pub fn heartbeat_worker(
        &self,
        req: WorkerHeartbeatRequest,
        engine: &ArbitrageEngine,
    ) -> Result<WorkerCommandSyncResponse> {
        let now_ms = Utc::now().timestamp_millis();
        let ttl = self.lease_ttl_ms.load(Ordering::Relaxed);
        self.process_command_acks(&req.node_id, &req.command_acks);
        if let Some(rt) = req.shard_runtime {
            self.worker_runtimes.insert(req.node_id.clone(), rt);
        }

        let revived = {
            let Some(mut node) = self.nodes.get_mut(&req.node_id) else {
                return Err(anyhow!(
                    "Unknown worker node '{}'; must call /register first",
                    req.node_id
                ));
            };
            let was_offline = node.status == WorkerNodeStatus::Offline;
            if was_offline {
                node.status = WorkerNodeStatus::Online;
                node.lease_epoch = self.next_monotonic_epoch();
            }
            node.cpu_usage_pct = req.cpu_usage_pct;
            node.memory_mb = req.memory_mb;
            node.worker_shards = req.worker_shards.clamp(1, 32);
            node.active_ws_streams = req.active_ws_streams;
            if !req.venue_latencies.is_empty() {
                node.venue_latencies = req.venue_latencies;
            }
            node.processed_ticks_total = req.processed_ticks_total;
            node.opportunities_total = req.opportunities_total;
            node.fills_total = req.fills_total;
            node.realized_pnl_usd = req.realized_pnl_usd;
            node.current_exposure_usd = req.current_exposure_usd;
            node.outbox_buffered = req.outbox_buffered;
            node.in_flight_legs = req.in_flight_legs;
            node.active_exposure_instance_ids = req.active_exposure_instance_ids.clone();
            node.last_heartbeat_ms = now_ms;
            node.lease_expires_at_ms = now_ms + ttl;

            if node.status == WorkerNodeStatus::Draining
                && req.in_flight_legs == 0
                && req.active_exposure_instance_ids.is_empty()
                && node.assigned_instance_ids.is_empty()
            {
                node.status = WorkerNodeStatus::Drained;
            }
            was_offline
        };
        self.flush_due_handoff_retries(now_ms);
        self.enforce_handoff_fencing_timeouts(Some(engine), now_ms);
        self.sync_best_latencies_to_accounts(engine);

        let cfg = engine.config_mgr.get();
        let rk_snap = engine.risk_engine.status_snapshot();
        let _ = self.reconcile_assignments_with_registry(
            &engine.rule_engine.list_instances(),
            Some(&engine.account_registry),
            &cfg.risk,
            rk_snap.circuit_breaker_active,
            rk_snap.circuit_breaker_reason,
            if revived {
                Some("Worker node recovered from offline partition")
            } else {
                None
            },
        );

        self.build_sync_response(&req.node_id, engine)
    }

    /// Enforces Split-Brain Fencing on incoming worker telemetry & trade fills.
    /// Requires exact `req.node_lease_epoch == node.lease_epoch` (`!=` rejected), deduplicates `execution_id`,
    /// processes incoming `command_acks`, and attributes PnL strictly by `execution_instance_id`.
    pub fn ingest_worker_telemetry(
        &self,
        req: WorkerTelemetryPushRequest,
        engine: &ArbitrageEngine,
    ) -> WorkerTelemetryAckResponse {
        if !req.command_acks.is_empty()
            && self
                .nodes
                .get(&req.node_id)
                .is_some_and(|n| n.status != WorkerNodeStatus::Offline)
        {
            self.process_command_acks(&req.node_id, &req.command_acks);
        }

        let Some(mut node) = self.nodes.get_mut(&req.node_id) else {
            return WorkerTelemetryAckResponse {
                ok: false,
                stale_lease_fenced: true,
                expected_lease_epoch: 0,
                message: format!("Unregistered node '{}'", req.node_id),
            };
        };

        if node.status == WorkerNodeStatus::Offline || req.node_lease_epoch != node.lease_epoch {
            return WorkerTelemetryAckResponse {
                ok: false,
                stale_lease_fenced: true,
                expected_lease_epoch: node.lease_epoch,
                message: format!(
                    "Fencing rejection: reported lease_epoch {} != active epoch {} (node status {:?})",
                    req.node_lease_epoch, node.lease_epoch, node.status
                ),
            };
        }

        let mut unique_execs = Vec::with_capacity(req.executions.len());
        {
            let mut dedup = self.recent_execution_ids.lock();
            for exec in req.executions {
                if dedup.1.insert(exec.execution_id) {
                    if dedup.0.len() >= RECENT_EXECUTION_DEDUP_CAP {
                        if let Some(evicted) = dedup.0.pop_front() {
                            dedup.1.remove(&evicted);
                        }
                    }
                    dedup.0.push_back(exec.execution_id);
                    unique_execs.push(exec);
                }
            }
        }

        let now_ms = Utc::now().timestamp_millis();
        let mut authorized_inst_ids = node.assigned_instance_ids.clone();
        for item in self.recent_instance_leases.iter() {
            let (nid, iid) = item.key();
            if nid == &req.node_id
                && now_ms.saturating_sub(*item.value()) <= 60_000
                && !authorized_inst_ids.contains(iid)
            {
                authorized_inst_ids.push(iid.clone());
            }
        }
        node.processed_ticks_total = req.processed_ticks_total;
        node.active_ws_streams = req.active_ws_streams;
        node.current_exposure_usd = req.current_exposure_usd;
        node.realized_pnl_usd = req.realized_pnl_usd;
        node.fills_total += unique_execs.len() as u64;
        drop(node);

        let sys_cfg = engine.config_mgr.get();
        let mut accepted_opps = 0u64;

        // 汇总工作节点上报的去重有效套利机会，并同步归因至各实盘与影子策略实例的运行态遥测
        for opp in req.opportunities {
            if engine.ingest_remote_opportunity(opp.clone()) {
                accepted_opps += 1;
                engine.rule_engine.observe_opportunity_for_instances(
                    &opp,
                    Some(&engine.account_registry),
                    Some(&authorized_inst_ids),
                    true,
                );
            }
        }
        if accepted_opps > 0 {
            if let Some(mut node_mut) = self.nodes.get_mut(&req.node_id) {
                node_mut.opportunities_total += accepted_opps;
            }
        }
        for mut exec in unique_execs {
            exec.execution_instance_id = exec
                .execution_instance_id
                .filter(|id| authorized_inst_ids.contains(id));
            if !exec.notes.contains(&req.node_id) {
                exec.notes = format!("[node:{}] {}", req.node_id, exec.notes);
            }

            let bound_inst = exec
                .execution_instance_id
                .as_deref()
                .and_then(|id| engine.rule_engine.get_instance(id));
            let target_lev = bound_inst
                .as_ref()
                .map(|i| i.effective_target_leverage())
                .unwrap_or(Decimal::ONE);

            for leg in exec.leg_results.iter().chain(exec.rollback_results.iter()) {
                if !leg.success
                    || leg.filled_qty <= Decimal::ZERO
                    || leg.certainty == arb_types::OrderDeliveryCertainty::AmbiguousTimeout
                {
                    continue;
                }
                if sys_cfg.execution_mode == ExecutionMode::Paper {
                    engine.portfolio.apply_fill(
                        leg.exchange,
                        &leg.symbol,
                        leg.instrument,
                        leg.side,
                        leg.filled_qty,
                        leg.avg_fill_price,
                        leg.fee_usd,
                    );
                } else {
                    // Live 模式同样按幂等 execution_id 将已确认实盘成交同步累加至控制面期望账本基线，
                    // 杜绝正常实盘 >$10 成交在下一轮 arb-reconciler 权威快照到达时被误判为外部未归因漂移误熔断！
                    let resolved_acc = leg
                        .account_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .or_else(|| {
                            bound_inst.as_ref().and_then(|inst| {
                                let matching: Vec<&String> = inst
                                    .account_ids
                                    .iter()
                                    .filter(|aid| {
                                        engine
                                            .account_registry
                                            .get(aid)
                                            .is_some_and(|a| a.exchange == leg.exchange)
                                    })
                                    .collect();
                                (matching.len() == 1).then(|| matching[0].clone())
                            })
                        });
                    let sub_hydrated = resolved_acc
                        .as_deref()
                        .is_some_and(|aid| engine.portfolio.is_subaccount_hydrated(aid, leg.exchange));
                    let eff_fee_usd = arb_ledger::round_trip::effective_leg_fee_usd(leg);
                    if leg.instrument == arb_types::InstrumentType::Spot {
                        if sub_hydrated {
                            engine.portfolio.apply_account_fill_with_leverage(
                                resolved_acc.as_deref(),
                                leg.exchange,
                                &leg.symbol,
                                leg.instrument,
                                leg.side,
                                leg.filled_qty,
                                leg.avg_fill_price,
                                eff_fee_usd,
                                leg.fee_in_base_qty,
                                target_lev,
                            );
                            if let Some(ref aid) = resolved_acc {
                                engine.treasury.apply_confirmed_live_uta_spot_cash_delta(
                                    aid,
                                    leg.exchange,
                                    -eff_fee_usd,
                                );
                            }
                        }
                    } else {
                        // 永续合约实盘成交期望账本：
                        // 1. 开仓仅扣减已实现手续费（绝不从现货/总权益中扣减冻结初始保证金！）；
                        // 2. 平仓按保留的真实 avg_entry_price 结算已实现价差损益并扣减手续费；
                        // 3. 物理分仓交易所（Binance / Hyperliquid）严格不改动现货余额，UTA 交易所（OKX / Bybit）仅将已实现现金净变动同步至统一现金余额。
                        if let Some(ref aid) = resolved_acc {
                            let prev_pos = engine.portfolio.perp_position_for_account(
                                aid,
                                leg.exchange,
                                &leg.symbol,
                            );
                            let prev_ep = engine.portfolio.perp_position_entry_price_for_account(
                                aid,
                                leg.exchange,
                                &leg.symbol,
                            );
                            let (realized_cash_delta, next_qty, next_ep) =
                                engine.treasury.apply_confirmed_live_perp_fill(
                                    aid,
                                    leg.exchange,
                                    &leg.symbol,
                                    leg.side,
                                    leg.filled_qty,
                                    leg.avg_fill_price,
                                    eff_fee_usd,
                                    prev_pos,
                                    prev_ep,
                                );
                            let mut cur_details: HashMap<
                                String,
                                arb_state::portfolio::HydratedPerpPositionDetail,
                            > = HashMap::new();
                            let sym_up = leg.symbol.trim().to_uppercase();
                            for w in engine.portfolio.snapshot_wallets(&engine.store) {
                                if w.exchange == leg.exchange {
                                    for sym in w.perp_positions.keys() {
                                        let su = sym.trim().to_uppercase();
                                        if su != sym_up {
                                            let q = engine.portfolio.perp_position_for_account(
                                                aid,
                                                leg.exchange,
                                                &su,
                                            );
                                            if q.abs() > rust_decimal_macros::dec!(0.0000001) {
                                                let ep = engine
                                                    .portfolio
                                                    .perp_position_entry_price_for_account(
                                                        aid,
                                                        leg.exchange,
                                                        &su,
                                                    );
                                                cur_details.insert(
                                                    su,
                                                    arb_state::portfolio::HydratedPerpPositionDetail {
                                                        signed_qty: q,
                                                        entry_price: ep,
                                                        used_margin_usd: None,
                                                    },
                                                );
                                            }
                                        }
                                    }
                                }
                            }
                            if next_qty.abs() > rust_decimal_macros::dec!(0.0000001) {
                                let next_used_margin =
                                    (next_qty.abs() * next_ep) / target_lev.max(Decimal::ONE);
                                cur_details.insert(
                                    sym_up,
                                    arb_state::portfolio::HydratedPerpPositionDetail {
                                        signed_qty: next_qty,
                                        entry_price: (next_ep > Decimal::ZERO).then_some(next_ep),
                                        used_margin_usd: Some(next_used_margin),
                                    },
                                );
                            }
                            engine.portfolio.replace_account_perp_positions_with_details(
                                aid,
                                leg.exchange,
                                cur_details,
                            );
                            if crate::treasury::TreasuryEngine::is_unified_cash_pool_exchange(
                                leg.exchange,
                            ) {
                                if sub_hydrated && !realized_cash_delta.is_zero() {
                                    let settle_asset = leg
                                        .symbol
                                        .split('/')
                                        .nth(1)
                                        .unwrap_or("USDT")
                                        .trim()
                                        .to_uppercase();
                                    let mut spot_map = HashMap::new();
                                    for w in engine.portfolio.snapshot_wallets(&engine.store) {
                                        if w.exchange == leg.exchange {
                                            for asset in w.spot_balances.keys() {
                                                let q = engine
                                                    .portfolio
                                                    .spot_balance_for_account(aid, leg.exchange, asset);
                                                if q > Decimal::ZERO {
                                                    spot_map.insert(asset.to_uppercase(), q);
                                                }
                                            }
                                        }
                                    }
                                    let cur_q = spot_map
                                        .get(&settle_asset)
                                        .copied()
                                        .unwrap_or(Decimal::ZERO);
                                    let next_q = (cur_q + realized_cash_delta).max(Decimal::ZERO);
                                    spot_map.insert(settle_asset, next_q);
                                    engine.portfolio.replace_account_spot_balances(
                                        aid,
                                        leg.exchange,
                                        spot_map,
                                    );
                                }
                            } else if let Some(exp_cash) = engine
                                .treasury
                                .expected_perp_wallet_balance_usd(aid, leg.exchange)
                            {
                                let used_m = engine
                                    .portfolio
                                    .perp_used_margin_for_account(aid, leg.exchange);
                                engine.portfolio.replace_account_perp_collateral(
                                    aid,
                                    leg.exchange,
                                    (exp_cash - used_m).max(Decimal::ZERO),
                                );
                            }
                        } else {
                            engine.portfolio.apply_account_fill_with_leverage(
                                None,
                                leg.exchange,
                                &leg.symbol,
                                leg.instrument,
                                leg.side,
                                leg.filled_qty,
                                leg.avg_fill_price,
                                eff_fee_usd,
                                leg.fee_in_base_qty,
                                target_lev,
                            );
                        }
                    }
                }
            }

            if exec.status == ExecutionStatus::Filled {
                if engine.harvest_fees_from_execution_report(&exec) {
                    let _ = engine.sync_account_fees_to_runtime_and_workers();
                }
                let is_unwind =
                    !exec.leg_results.is_empty() && exec.leg_results.iter().all(|l| l.is_rollback);
                if is_unwind
                    && matches!(
                        exec.strategy,
                        StrategyKind::FundingRate | StrategyKind::Spatial
                    )
                {
                    engine
                        .position_mgr
                        .apply_worker_funding_close(&exec, &engine.store);
                } else if !is_unwind && exec.strategy == StrategyKind::FundingRate {
                    let f_hours = Self::resolve_exec_funding_interval_hours(&exec, engine);
                    let live_apr = Self::resolve_exec_live_funding_apr(
                        &exec,
                        engine,
                        sys_cfg.strategies.funding.min_annualized_yield_pct,
                    );
                    engine
                        .position_mgr
                        .record_funding_entry_with_interval(&exec, live_apr, f_hours);
                }
            }

            engine.rule_engine.attribute_execution_to_instances(
                &exec,
                Some(&engine.account_registry),
                Some(&authorized_inst_ids),
                true,
            );

            engine.record_execution(exec);
        }
        self.sync_sticky_in_position_instances(engine);

        // Cluster-Wide Aggregate Exposure & Drawdown Check
        let cluster_pnl: Decimal = self.nodes.iter().map(|n| n.value().realized_pnl_usd).sum();
        let effective_dd_limit = sys_cfg
            .risk
            .max_daily_drawdown_usd
            .min(engine.risk_engine.master_ceiling().ceiling_max_daily_drawdown_usd);
        if cluster_pnl <= -effective_dd_limit && !engine.risk_engine.is_circuit_breaker_active() {
            let reason = format!(
                "Cluster-wide aggregate net loss -${:.2} breached global limit ${:.2}",
                cluster_pnl.abs(),
                effective_dd_limit
            );
            engine.risk_engine.trip_circuit_breaker(reason.clone());
            engine.persist_risk_governance_state();
            self.enqueue_emergency_kill_switch_all(true, &reason);
        }

        WorkerTelemetryAckResponse {
            ok: true,
            stale_lease_fenced: false,
            expected_lease_epoch: req.node_lease_epoch,
            message: "Telemetry ingested".to_string(),
        }
    }

    /// 解析资金费率成交回报中各永续合约腿的最短结算周期（融合 `MarketStore` 实时周期与 `InstrumentCatalog` 规格）。
    pub(super) fn resolve_exec_funding_interval_hours(
        exec: &crate::types::ExecutionReport,
        engine: &ArbitrageEngine,
    ) -> u32 {
        exec.leg_results
            .iter()
            .filter(|l| l.instrument == crate::types::InstrumentType::Perp)
            .map(|l| {
                let store_hrs = engine
                    .store
                    .funding_interval_hours(l.exchange, &l.symbol)
                    .max(1);
                engine
                    .catalog
                    .get(l.exchange, &l.symbol, crate::types::InstrumentType::Perp)
                    .map(|s| s.funding_interval_hours.max(1).min(store_hrs))
                    .unwrap_or(store_hrs)
            })
            .min()
            .unwrap_or(8)
    }

    /// 根据控制面实时资金费率行情估算建仓当刻的真实年化收益率，缺失行情时回退配置门槛。
    pub(super) fn resolve_exec_live_funding_apr(
        exec: &crate::types::ExecutionReport,
        engine: &ArbitrageEngine,
        fallback_apr: Decimal,
    ) -> Decimal {
        if exec.leg_results.len() < 2 {
            return fallback_apr;
        }
        let (long_leg, short_leg) = if exec.leg_results[0].side == crate::types::Side::Buy {
            (&exec.leg_results[0], &exec.leg_results[1])
        } else {
            (&exec.leg_results[1], &exec.leg_results[0])
        };
        let short_hrs = engine
            .store
            .funding_interval_hours(short_leg.exchange, &short_leg.symbol)
            .max(1);
        let Some(sft) = engine.store.get_funding(short_leg.exchange, &short_leg.symbol) else {
            return fallback_apr;
        };
        let short_apr = sft.annualized_yield_pct_for_interval(short_hrs);
        if long_leg.instrument != crate::types::InstrumentType::Perp {
            return short_apr.round_dp(2);
        }
        let long_hrs = engine
            .store
            .funding_interval_hours(long_leg.exchange, &long_leg.symbol)
            .max(1);
        engine
            .store
            .get_funding(long_leg.exchange, &long_leg.symbol)
            .map(|lft| (short_apr - lft.annualized_yield_pct_for_interval(long_hrs)).round_dp(2))
            .unwrap_or(fallback_apr)
    }


    /// 更新集群租约与故障切换策略：强制执行单调租约安全边界 `heartbeat_timeout_ms >= lease_ttl_ms + 2_000`，从数学上根绝新旧节点租约重叠脑裂。
    pub fn update_policy(&self, req: FleetPolicyUpdateRequest) {
        const LEASE_FENCING_SAFETY_MARGIN_MS: i64 = 2_000;
        self.auto_failover_enabled
            .store(req.auto_failover_enabled, Ordering::Relaxed);
        let ttl_ms = req.lease_ttl_ms.clamp(3_000, 30_000);
        let min_timeout_ms = ttl_ms + LEASE_FENCING_SAFETY_MARGIN_MS;
        let timeout_ms = req.heartbeat_timeout_ms.clamp(min_timeout_ms, 60_000);
        self.lease_ttl_ms.store(ttl_ms, Ordering::Relaxed);
        self.heartbeat_timeout_ms
            .store(timeout_ms, Ordering::Relaxed);
    }

    /// Periodic watchdog checking for missed worker heartbeats and executing automated fencing failover
    /// strictly AFTER the stale worker's local lease TTL + clock-skew guard (`500ms`) has elapsed.
    pub fn check_heartbeat_timeouts(&self, engine: &ArbitrageEngine) -> Vec<FailoverAuditEvent> {
        const CLOCK_DRIFT_FENCE_GUARD_MS: i64 = 500;
        let now_ms = Utc::now().timestamp_millis();
        let timeout_ms = self.heartbeat_timeout_ms.load(Ordering::Relaxed);
        let mut timed_out_nodes = Vec::new();

        for mut entry in self.nodes.iter_mut() {
            if entry.status == WorkerNodeStatus::Online
                && now_ms.saturating_sub(entry.last_heartbeat_ms) > timeout_ms
                && now_ms > entry.lease_expires_at_ms.saturating_add(CLOCK_DRIFT_FENCE_GUARD_MS)
            {
                entry.status = WorkerNodeStatus::Offline;
                entry.lease_epoch = self.next_monotonic_epoch();
                entry.lease_expires_at_ms = 0;
                timed_out_nodes.push(entry.node_id.clone());
            }
        }
        let had_expired_handoffs = self.prune_expired_handoffs(now_ms);
        if had_expired_handoffs {
            self.notify_control_change();
        }

        if timed_out_nodes.is_empty() {
            return Vec::new();
        }

        let cfg = engine.config_mgr.get();
        let rk_snap = engine.risk_engine.status_snapshot();
        let events = self.reconcile_assignments_with_registry(
            &engine.rule_engine.list_instances(),
            Some(&engine.account_registry),
            &cfg.risk,
            rk_snap.circuit_breaker_active,
            rk_snap.circuit_breaker_reason,
            Some("Heartbeat timeout -> automated fencing failover"),
        );

        for dead_id in timed_out_nodes {
            engine.alert_mgr.emit(
                crate::alerts::AlertSeverity::Critical,
                "fleet_node_offline",
                format!("Worker Node Offline ({}) — Lease Fenced & Failed Over", dead_id),
                format!(
                    "Node '{}' missed heartbeats > {}ms. Fencing epoch incremented and strategies migrated to surviving workers.",
                    dead_id, timeout_ms
                ),
            );
        }

        events
    }

    pub fn spawn_watchdog(
        &self,
        engine: ArbitrageEngine,
        mut shutdown: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let coord = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(1_000));
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        let events = coord.check_heartbeat_timeouts(&engine);
                        if !events.is_empty() {
                            engine.publish_rcu_snapshot();
                        }
                    }
                }
            }
        })
    }

    pub fn snapshot(&self, engine: &ArbitrageEngine) -> FleetClusterSnapshot {
        let cfg = engine.config_mgr.get();
        let rk_snap = engine.risk_engine.status_snapshot();
        if self.assignments.read().is_empty() {
            let _ = self.reconcile_assignments_with_registry(
                &engine.rule_engine.list_instances(),
                Some(&engine.account_registry),
                &cfg.risk,
                rk_snap.circuit_breaker_active,
                rk_snap.circuit_breaker_reason,
                None,
            );
        }

        let mut nodes: Vec<WorkerNodeInfo> = self.nodes.iter().map(|e| e.value().clone()).collect();
        nodes.sort_by(|a, b| a.node_id.cmp(&b.node_id));

        let mut assignments: Vec<StrategyAssignmentLease> =
            self.assignments.read().values().cloned().collect();
        assignments.sort_by(|a, b| a.instance_id.cmp(&b.instance_id));

        let online_workers_count = nodes
            .iter()
            .filter(|n| n.status == WorkerNodeStatus::Online)
            .count();
        let draining_workers_count = nodes
            .iter()
            .filter(|n| {
                matches!(
                    n.status,
                    WorkerNodeStatus::Draining | WorkerNodeStatus::Drained
                )
            })
            .count();
        let offline_workers_count = nodes
            .iter()
            .filter(|n| n.status == WorkerNodeStatus::Offline)
            .count();

        let cluster_exposure_used_usd: Decimal = nodes.iter().map(|n| n.current_exposure_usd).sum();
        let cluster_realized_pnl_usd: Decimal = if nodes.is_empty() {
            engine.cumulative_pnl_usd()
        } else {
            nodes.iter().map(|n| n.realized_pnl_usd).sum()
        };

        FleetClusterSnapshot {
            architecture_mode:
                "ArbitrageOS v4.0 (5-Repository Physically Separated Admin/Desk/Worker Suite)"
                    .to_string(),
            separated_frontend_ready: true,
            admin_api_origin: self.admin_api_origin.read().clone(),
            desk_api_origin: self.desk_api_origin.read().clone(),
            online_workers_count,
            draining_workers_count,
            offline_workers_count,
            auto_failover_enabled: self.auto_failover_enabled.load(Ordering::Relaxed),
            global_trading_paused: self.cluster_paused.load(Ordering::Relaxed),
            lease_ttl_ms: self.lease_ttl_ms.load(Ordering::Relaxed),
            heartbeat_timeout_ms: self.heartbeat_timeout_ms.load(Ordering::Relaxed),
            cluster_exposure_used_usd,
            cluster_exposure_limit_usd: cfg.risk.max_total_exposure_usd,
            cluster_realized_pnl_usd,
            nodes,
            assignments,
            recent_failovers: self.failover_events.read().iter().cloned().collect(),
        }
    }

    pub fn total_worker_ticks(&self) -> u64 {
        self.nodes
            .iter()
            .map(|n| n.value().processed_ticks_total)
            .sum()
    }

    /// Aggregates live `ClusterRuntimeSnapshot` shard & sandbox metrics reported by online `arb-worker` nodes
    /// so Control-Plane and Observation Desk display true distributed multi-core shard throughput.
    pub fn aggregated_cluster_runtime(
        &self,
        mut base: ClusterRuntimeSnapshot,
    ) -> ClusterRuntimeSnapshot {
        let mut online_ids: Vec<String> = self
            .nodes
            .iter()
            .filter(|n| n.value().status == WorkerNodeStatus::Online)
            .map(|n| n.key().clone())
            .collect();
        online_ids.sort();

        if online_ids.is_empty() {
            return base;
        }

        let mut agg_shards: Vec<ShardWorkerSnapshot> = Vec::new();
        let mut sandbox_map: HashMap<String, StrategySandboxSnapshot> = HashMap::new();
        let mut total_shards = 0usize;
        let mut max_indexed_syms = 0usize;
        let mut total_bindings = 0usize;
        let mut planes: Vec<PlaneNodeHealth> = Vec::new();

        for nid in &online_ids {
            if let Some(node_info) = self.nodes.get(nid) {
                planes.push(PlaneNodeHealth {
                    plane_id: format!("worker:{}", nid),
                    role: crate::types::NodeRole::StrategyShard,
                    status: "ONLINE".to_string(),
                    isolation_mode: format!(
                        "{} ({} shards)",
                        node_info.region, node_info.worker_shards
                    ),
                    last_heartbeat_ms: node_info.last_heartbeat_ms,
                    detail: format!(
                        "Epoch #{} · {} ticks · {} active WS streams",
                        node_info.lease_epoch,
                        node_info.processed_ticks_total,
                        node_info.active_ws_streams
                    ),
                });
            }
            if let Some(rt) = self.worker_runtimes.get(nid) {
                total_shards += rt.worker_shards_count;
                max_indexed_syms = max_indexed_syms.max(rt.indexed_symbols_count);
                total_bindings += rt.indexed_strategy_bindings;

                for sh in &rt.shards {
                    let mut cloned = sh.clone();
                    cloned.shard_id = agg_shards.len();
                    if let Some(first_sym) = cloned.sample_symbols.first_mut() {
                        *first_sym = format!("[{}] {}", nid, first_sym);
                    }
                    agg_shards.push(cloned);
                }

                for sb in &rt.sandboxes {
                    let entry = sandbox_map
                        .entry(sb.strategy_id.clone())
                        .or_insert_with(|| StrategySandboxSnapshot {
                            strategy_id: sb.strategy_id.clone(),
                            label: sb.label.clone(),
                            status: sb.status,
                            evaluations_total: 0,
                            panics_caught_total: 0,
                            sla_breaches_total: 0,
                            sla_budget_us: sb.sla_budget_us,
                            last_eval_us: sb.last_eval_us,
                            p99_eval_us: sb.p99_eval_us,
                            max_eval_us: sb.max_eval_us,
                            last_error: sb.last_error.clone(),
                        });
                    entry.evaluations_total += sb.evaluations_total;
                    entry.panics_caught_total += sb.panics_caught_total;
                    entry.sla_breaches_total += sb.sla_breaches_total;
                    entry.last_eval_us = entry.last_eval_us.max(sb.last_eval_us);
                    entry.p99_eval_us = entry.p99_eval_us.max(sb.p99_eval_us);
                    entry.max_eval_us = entry.max_eval_us.max(sb.max_eval_us);
                    if sb.status != crate::types::SandboxStatus::Healthy {
                        entry.status = sb.status;
                    }
                    if sb.last_error.is_some() {
                        entry.last_error = sb.last_error.clone();
                    }
                }
            }
        }

        if !agg_shards.is_empty() {
            base.worker_shards_count = total_shards;
            base.indexed_symbols_count = max_indexed_syms;
            base.indexed_strategy_bindings = total_bindings.max(base.indexed_strategy_bindings);
            base.shards = agg_shards;
        }
        if !sandbox_map.is_empty() {
            let mut sbs: Vec<StrategySandboxSnapshot> = sandbox_map.into_values().collect();
            sbs.sort_by(|a, b| a.strategy_id.cmp(&b.strategy_id));
            base.sandboxes = sbs;
        }
        if !planes.is_empty() {
            base.planes.extend(planes);
        }
        base
    }
}

#[cfg(test)]
mod command_ack_waiter_tests {
    use super::*;

    #[tokio::test]
    async fn await_command_ack_resolves_immediately_on_worker_ack() {
        let fleet = ClusterFleetCoordinator::new();
        let cmd_id = Uuid::new_v4();
        let fleet_bg = fleet.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            fleet_bg.process_command_acks(
                "worker-tyo-01",
                &[WorkerControlCommandAck {
                    command_id: cmd_id,
                    node_id: "worker-tyo-01".to_string(),
                    node_lease_epoch: 1001,
                    instance_id: Some("live-bb-fade".to_string()),
                    revoked_lease_epoch: None,
                    success: true,
                    closed_legs_count: 1,
                    canceled_orders_count: 2,
                    message: "UnwindPositions finished".to_string(),
                    completed_at_ms: Utc::now().timestamp_millis(),
                }],
            );
        });
        let ack = fleet
            .await_command_ack(cmd_id, Duration::from_secs(2))
            .await
            .expect("must receive worker ack");
        assert!(ack.success);
        assert_eq!(ack.closed_legs_count, 1);
        assert_eq!(ack.canceled_orders_count, 2);
    }
}
