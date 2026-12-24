//! 执行节点本地崩溃恢复预写日志与组提交持久化引擎（`ExecutionCrashWal`，基于纯 Rust `redb` ACID B+Tree）：
//! 1. **专用 OS 写盘线程 + Group-Commit 批量 `fsync`**：所有 `redb` 写事务严格收口至独立后台 OS 线程 `"arb-oms-wal-writer"`，
//!    每次唤醒最多合并 `128` 条写指令共享单次 `WriteTransaction::commit()`，彻底根除 Tokio 异步工作线程同步刷盘阻塞；
//! 2. **`Entry` 与 `Exit` 物理分离崩溃恢复状态机**：开仓崩溃按净残差中性化回滚或重建在途仓位；平仓（`is_exit_intent == true`）崩溃
//!    严格按退场方向补平未平残腿（严禁反向买回已平头寸！）、双零成交安全解锁 `Closing -> Open`、双腿已平闭合 `Closed`；
//! 3. **活跃持仓表无损全量恢复**：`HEDGED_POS_TABLE` 严格仅驻留非 `Closed` 活跃持仓，`Closed` 仓位物理删除并迁入按时间裁剪的独立归档表
//!    `CLOSED_HEDGED_POS_ARCHIVE_TABLE`，启动恢复 100% 全量扫描活跃实仓，彻底根除按随机 UUID 字典序 200 条截断丢仓缺陷。

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use anyhow::{anyhow, Result};
use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use redb::{Database, ReadableTable, ReadableTableMetadata, TableDefinition};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::catalog::InstrumentCatalog;
use crate::execution::live::CredentialVault;
use crate::execution::ExchangeExecutor;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::positions::{
    DirectionalLivePosition, HedgedPosition, PositionManager, PositionManagerWeak,
    PositionPersistHook, PositionStatus,
};
use crate::types::{
    split_symbol, AlgorithmId, ExchangeId, ExitPlan, InstrumentType, MakerOrderProgress,
    OrderDeliveryCertainty, OrderRequest, OrderType, Side, StrategyKind,
};

const EXEC_WAL_TABLE: TableDefinition<&str, &str> = TableDefinition::new("arb_worker_exec_wal_v7");
const HEDGED_POS_TABLE: TableDefinition<&str, &str> =
    TableDefinition::new("arb_worker_hedged_pos_v7");
const CLOSED_HEDGED_POS_ARCHIVE_TABLE: TableDefinition<&str, &str> =
    TableDefinition::new("arb_worker_closed_hedged_pos_archive_v7");
const DIR_POS_TABLE: TableDefinition<&str, &str> = TableDefinition::new("arb_worker_dir_pos_v7");
const KLINE_BAR_CURSOR_TABLE: TableDefinition<&str, i64> =
    TableDefinition::new("arb_worker_kline_cursor_v7");

/// 专用 OS 写盘线程有界提交队列容量。
const WAL_WRITER_QUEUE_CAPACITY: usize = 2_048;
/// 单次 `redb::WriteTransaction` 组提交最大合并写操作条数（共享 1 次 `fsync`）。
const GROUP_COMMIT_MAX_BATCH: usize = 128;
/// 本地已平仓归档表保留的最大历史条数（超出部分在组提交事务内按最早时间戳自动裁剪）。
const MAX_CLOSED_POS_ARCHIVE_ENTRIES: usize = 256;
/// 异步生产者遭遇有界队列瞬时满载时的非阻塞退避上限轮数（每轮 `250us`，总计 `50ms`）。
const ASYNC_ENQUEUE_MAX_RETRIES: usize = 200;

const RESIDUAL_DELTA_EPSILON: Decimal = dec!(0.0000001);
/// 崩溃恢复紧急平仓最大滑点保护领口上限（`±150 bps`），防止空盘口裸市价单无限滑点穿仓。
const WAL_FLATTEN_COLLAR_BPS: Decimal = dec!(150.0);
/// 崩溃恢复薄盘口退场/平仓有界阶梯价格保护带（bps，最多 3 轮递进 IOC 扫单）。
const WAL_STEPPED_COLLAR_SCHEDULE_BPS: [Decimal; 3] = [dec!(50.0), dec!(100.0), dec!(150.0)];
/// 未挂载配置管理器时现货买单基础币扣费的保守默认费率（`10 bps = 0.001`）。
const DEFAULT_SPOT_BUY_FEE_RATE: Decimal = dec!(0.001);

/// 双腿/多腿执行意图在本地崩溃恢复 WAL 中的持久化阶段。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WalIntentPhase {
    /// 发单前已落盘，尚未确认全部腿与回滚单收敛。
    DispatchedInFlight,
    /// 全部腿均已正常完成（对称成交、全零敞口拒单，或已在运行期完成回滚）。
    CompletedClean,
    /// 崩溃重启后检测到孤儿或残余退场敞口，已自动执行有界限价平仓收敛。
    OrphanFlattenedOnRecovery,
    /// 崩溃重启后交易所对账不可达或薄盘口仍留有残余，需人工或降级管控介入。
    ManualInterventionRequired,
}

/// 退场平仓意图（`is_exit_intent == true`）崩溃恢复状态机的精确收敛分类结果。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitWalRecoveryOutcome {
    /// 全部退场腿均已在崩溃前完成平仓：目标持仓闭合为 `Closed` 并从活跃表物理删除（严禁反向重开）。
    AllLegsClosed,
    /// 全部退场腿均确认 `0` 成交且挂单已撤净：目标持仓从 `Closing` 安全恢复为 `Open` 解除僵尸死锁。
    ZeroFillRevertedToOpen,
    /// 非对称退场残余未平腿已在恢复期沿退场方向补平完成：目标持仓闭合为 `Closed` 并从活跃表物理删除。
    ResidualExitCompletedOnRecovery,
    /// 薄盘口未能 100% 平净残余退场腿：剩余真实头寸已扣减已平部分并更新至 `Degraded` / `Open` 状态持续纳管。
    PartiallyExitedResidualManaged {
        remaining_leg_qtys: Vec<Decimal>,
    },
    /// 退场腿对账不可达或挂单未进入终态：严格 Fail-Closed 锁定 `ManualInterventionRequired`。
    ReconciliationUnreachable,
}

/// 单笔多腿（1 / 2 / 3 腿）执行意图及回滚/补平委托在 `redb` 本地 WAL 中的完整持久化记录。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InFlightDualLegWalRecord {
    pub intent_id: Uuid,
    pub instance_id: Option<String>,
    pub strategy: StrategyKind,
    /// 强类型子策略算法枚举（用于重启后严格按 `PositionLifecycle` 还原持仓，绝不靠字符串前缀猜）。
    pub algorithm: AlgorithmId,
    /// 建仓时锁定的扣费感知 `ExitPlan`（重启恢复原样重建，绝不硬编码 18 bps）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_plan: Option<ExitPlan>,
    /// 标识本条 WAL 是否为退场平仓意图（决定走 `Exit` 还是 `Entry` 恢复状态机）。
    #[serde(default)]
    pub is_exit_intent: bool,
    /// 若为退场平仓 WAL，关联被平持仓 ID。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_position_id: Option<Uuid>,
    pub route_key: String,
    /// 本次交易机会计划总腿数（`1` / `2` / `3`），彻底封死 Maker 首腿或三角第 0 跳崩溃漏平。
    #[serde(default)]
    pub expected_legs_count: usize,
    #[serde(default)]
    pub scoped_accounts: BTreeMap<ExchangeId, String>,
    pub legs: Vec<OrderRequest>,
    /// 运行期或恢复期任何回滚/补平单发出前预先落盘的委托列表，杜绝崩溃重启双倍发单。
    #[serde(default)]
    pub rollback_legs: Vec<OrderRequest>,
    pub dispatched_at_ms: i64,
    pub updated_at_ms: i64,
    pub phase: WalIntentPhase,
    pub recovery_note: Option<String>,
}

/// `InFlightDualLegWalRecord` 的统一标准别名。
pub type WalExecutionRecord = InFlightDualLegWalRecord;

impl InFlightDualLegWalRecord {
    /// 解析该意图的真实预期总腿数。
    pub fn resolved_expected_legs_count(&self) -> usize {
        if self.expected_legs_count > 0 {
            return self.expected_legs_count;
        }
        if self.strategy == StrategyKind::Triangular {
            return 3;
        }
        if self.legs.len() == 1 && (self.is_exit_intent || self.route_key.starts_with("quant_")) {
            return 1;
        }
        self.legs.len().max(2)
    }
}

/// 启动期只读探测历史 Crash-WAL 单腿的终态成交结果与因果结算上下文。
#[derive(Debug, Clone)]
pub struct ReconciledHistoricalWalLeg {
    pub request: OrderRequest,
    pub progress: MakerOrderProgress,
    /// 启动撤单前的只读探测已成交量（若崩溃前已终态则等于 `progress.filled_qty`；若崩溃时仍挂单则为撤单前已成交份额）。
    pub pre_boot_cancel_filled_qty: Decimal,
    /// 启动撤单前探测帧携带的交易所原生更新时间戳（供拆分 `pre_cancel` 严格因果上界）。
    pub pre_boot_cancel_venue_updated_at_ms: Option<i64>,
    /// 启动期首次只读探测该历史腿的本地时刻（毫秒），早于任何现场撤单动作。
    pub boot_probe_at_ms: i64,
    /// 崩溃前本地 WAL 记录的最后持久化时间戳（`rec.updated_at_ms.max(rec.dispatched_at_ms)`，当交易所订单回执缺失原生 `venue_updated_at_ms` 且订单在崩溃前已终态时作为严格因果上界）。
    pub wal_record_updated_at_ms: i64,
    /// 该腿是否在本次进程冷启动现场经 `cancel_order_progress_readonly` 撤单才进入终态（而非崩溃前已终态）。
    pub settled_during_boot_cancel: bool,
    /// 启动期现场撤单/探测确认终态的本地时间戳（毫秒）。
    pub boot_settled_at_ms: i64,
}

/// 崩溃恢复确认已在交易所真实成交、需回灌至 `PositionManager` 与 `AccountPortfolio` 的单腿明细。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveredConfirmedLeg {
    pub request: OrderRequest,
    pub net_filled_qty: Decimal,
    pub avg_fill_price: Decimal,
}

/// 节点重启扫描未决 WAL 条目后执行的单条自动恢复处置报告。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrphanRecoveryReport {
    pub intent_id: Uuid,
    pub instance_id: Option<String>,
    pub strategy: StrategyKind,
    pub algorithm: AlgorithmId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_plan: Option<ExitPlan>,
    #[serde(default)]
    pub is_exit_intent: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_position_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_outcome: Option<ExitWalRecoveryOutcome>,
    #[serde(default)]
    pub dispatched_at_ms: i64,
    pub route_key: String,
    pub expected_legs_count: usize,
    pub scoped_accounts: BTreeMap<ExchangeId, String>,
    /// 本条 WAL 意图涉及的全部交易所（供默认主池在无显式 `scoped_accounts` 时同步更新 `wal_recovery_fence_ts`）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub involved_exchanges: Vec<ExchangeId>,
    /// 启动恢复期新发出的补平/退场委托已确认成交明细（供单测 `custom_executor_override` 对齐 `AccountPortfolio`）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recovery_dispatched_fills: Vec<RecoveredConfirmedLeg>,
    pub final_phase: WalIntentPhase,
    pub paused_instance: bool,
    pub critical_alert: bool,
    pub flattened_qty: Decimal,
    pub recovered_open_legs: Vec<RecoveredConfirmedLeg>,
    pub summary: String,
}

/// 内部单条恢复报告收敛载荷（收敛参数个数 `<= 5`）。
struct RecoveryReportDraft {
    final_phase: WalIntentPhase,
    paused_instance: bool,
    critical_alert: bool,
    flattened_qty: Decimal,
    recovered_open_legs: Vec<RecoveredConfirmedLeg>,
    recovery_dispatched_fills: Vec<RecoveredConfirmedLeg>,
    exit_outcome: Option<ExitWalRecoveryOutcome>,
    summary: String,
}

/// 提交至专用 OS 写盘线程 `"arb-oms-wal-writer"` 的原子持久化指令集。
enum WalWriteMutation {
    UpsertWalEntry {
        key: String,
        raw_json: String,
    },
    RemoveWalEntry {
        key: String,
    },
    UpsertActiveHedgedPosition {
        id_key: String,
        raw_json: String,
    },
    ArchiveClosedHedgedPosition {
        id_key: String,
        archive_key: String,
        raw_json: String,
    },
    PurgeLegacyClosedHedgedPositions {
        entries: Vec<(String, String, String)>,
    },
    UpsertDirectionalPosition {
        id_key: String,
        raw_json: String,
    },
    RemoveDirectionalPosition {
        id_key: String,
    },
    SaveKlineBarCursor {
        cursor_key: String,
        bar_close_ms: i64,
    },
    FlushBarrier,
}

enum WalCommitAck {
    FireAndForget,
    Async(oneshot::Sender<std::result::Result<(), String>>),
    Sync(SyncSender<std::result::Result<(), String>>),
}

struct WalGroupCommitCmd {
    mutation: WalWriteMutation,
    ack: WalCommitAck,
}

impl WalGroupCommitCmd {
    fn notify(self, outcome: std::result::Result<(), String>) {
        match self.ack {
            WalCommitAck::FireAndForget => {}
            WalCommitAck::Async(tx) => {
                let _ = tx.send(outcome);
            }
            WalCommitAck::Sync(tx) => {
                let _ = tx.send(outcome);
            }
        }
    }
}

/// 专用 OS 写盘线程句柄：所有写操作通过无争用读锁入队至 `"arb-oms-wal-writer"` 合并单次 `fsync`；
/// 析构时优雅关闭通道并等待后台线程排空落盘及释放 `redb` 文件锁。
struct RedbGroupCommitWriter {
    db: Arc<Database>,
    sender: RwLock<Option<SyncSender<WalGroupCommitCmd>>>,
    worker_join: Mutex<Option<JoinHandle<()>>>,
    error_count: Arc<AtomicU64>,
}

impl RedbGroupCommitWriter {
    fn spawn(
        db: Arc<Database>,
        batch_count: Arc<AtomicU64>,
        op_count: Arc<AtomicU64>,
        error_count: Arc<AtomicU64>,
    ) -> Result<Arc<Self>> {
        let (tx, rx) = mpsc::sync_channel::<WalGroupCommitCmd>(WAL_WRITER_QUEUE_CAPACITY);
        let db_for_thread = Arc::clone(&db);
        let batch_for_thread = Arc::clone(&batch_count);
        let op_for_thread = Arc::clone(&op_count);
        let err_for_thread = Arc::clone(&error_count);

        let handle = std::thread::Builder::new()
            .name("arb-oms-wal-writer".to_string())
            .spawn(move || {
                Self::run_writer_loop(
                    db_for_thread,
                    rx,
                    batch_for_thread,
                    op_for_thread,
                    err_for_thread,
                );
            })
            .map_err(|e| anyhow!("Failed to spawn dedicated arb-oms-wal-writer OS thread: {e}"))?;

        Ok(Arc::new(Self {
            db,
            sender: RwLock::new(Some(tx)),
            worker_join: Mutex::new(Some(handle)),
            error_count,
        }))
    }

    fn run_writer_loop(
        db: Arc<Database>,
        rx: Receiver<WalGroupCommitCmd>,
        batch_count: Arc<AtomicU64>,
        op_count: Arc<AtomicU64>,
        error_count: Arc<AtomicU64>,
    ) {
        let mut batch = Vec::with_capacity(GROUP_COMMIT_MAX_BATCH);
        while let Ok(first) = rx.recv() {
            batch.clear();
            batch.push(first);
            while batch.len() < GROUP_COMMIT_MAX_BATCH {
                match rx.try_recv() {
                    Ok(next) => batch.push(next),
                    Err(_) => break,
                }
            }
            let real_mutations = batch
                .iter()
                .filter(|c| !matches!(c.mutation, WalWriteMutation::FlushBarrier))
                .count() as u64;
            if real_mutations == 0 {
                for cmd in batch.drain(..) {
                    cmd.notify(Ok(()));
                }
                continue;
            }
            match Self::commit_batch_transaction(&db, &batch) {
                Ok(()) => {
                    batch_count.fetch_add(1, Ordering::Relaxed);
                    op_count.fetch_add(real_mutations, Ordering::Relaxed);
                    for cmd in batch.drain(..) {
                        cmd.notify(Ok(()));
                    }
                }
                Err(err) => {
                    error_count.fetch_add(1, Ordering::Relaxed);
                    let msg = format!("arb-oms-wal-writer group-commit fsync failed: {err}");
                    error!("{}", msg);
                    for cmd in batch.drain(..) {
                        cmd.notify(Err(msg.clone()));
                    }
                }
            }
        }
    }

    /// 将同一唤醒批次内的最多 `128` 条持久化指令合并至单个 `redb::WriteTransaction` 执行单次磁盘 `commit()`。
    fn commit_batch_transaction(db: &Database, batch: &[WalGroupCommitCmd]) -> Result<()> {
        let write_txn = db.begin_write()?;
        {
            let mut archive_touched = false;
            for cmd in batch {
                match &cmd.mutation {
                    WalWriteMutation::UpsertWalEntry { key, raw_json } => {
                        let mut tbl = write_txn.open_table(EXEC_WAL_TABLE)?;
                        tbl.insert(key.as_str(), raw_json.as_str())?;
                    }
                    WalWriteMutation::RemoveWalEntry { key } => {
                        let mut tbl = write_txn.open_table(EXEC_WAL_TABLE)?;
                        let _ = tbl.remove(key.as_str())?;
                    }
                    WalWriteMutation::UpsertActiveHedgedPosition { id_key, raw_json } => {
                        let mut tbl = write_txn.open_table(HEDGED_POS_TABLE)?;
                        tbl.insert(id_key.as_str(), raw_json.as_str())?;
                    }
                    WalWriteMutation::ArchiveClosedHedgedPosition {
                        id_key,
                        archive_key,
                        raw_json,
                    } => {
                        {
                            let mut active_tbl = write_txn.open_table(HEDGED_POS_TABLE)?;
                            let _ = active_tbl.remove(id_key.as_str())?;
                        }
                        {
                            let mut arch_tbl =
                                write_txn.open_table(CLOSED_HEDGED_POS_ARCHIVE_TABLE)?;
                            arch_tbl.insert(archive_key.as_str(), raw_json.as_str())?;
                            archive_touched = true;
                        }
                    }
                    WalWriteMutation::PurgeLegacyClosedHedgedPositions { entries } => {
                        let mut active_tbl = write_txn.open_table(HEDGED_POS_TABLE)?;
                        let mut arch_tbl =
                            write_txn.open_table(CLOSED_HEDGED_POS_ARCHIVE_TABLE)?;
                        for (id_key, archive_key, raw_json) in entries {
                            let _ = active_tbl.remove(id_key.as_str())?;
                            arch_tbl.insert(archive_key.as_str(), raw_json.as_str())?;
                        }
                        archive_touched = true;
                    }
                    WalWriteMutation::UpsertDirectionalPosition { id_key, raw_json } => {
                        let mut tbl = write_txn.open_table(DIR_POS_TABLE)?;
                        tbl.insert(id_key.as_str(), raw_json.as_str())?;
                    }
                    WalWriteMutation::RemoveDirectionalPosition { id_key } => {
                        let mut tbl = write_txn.open_table(DIR_POS_TABLE)?;
                        let _ = tbl.remove(id_key.as_str())?;
                    }
                    WalWriteMutation::SaveKlineBarCursor {
                        cursor_key,
                        bar_close_ms,
                    } => {
                        let mut tbl = write_txn.open_table(KLINE_BAR_CURSOR_TABLE)?;
                        let next_val = tbl
                            .get(cursor_key.as_str())?
                            .map(|g| g.value().max(*bar_close_ms))
                            .unwrap_or(*bar_close_ms);
                        tbl.insert(cursor_key.as_str(), next_val)?;
                    }
                    WalWriteMutation::FlushBarrier => {}
                }
            }
            if archive_touched {
                Self::prune_closed_archive_table(&write_txn)?;
            }
        }
        write_txn.commit()?;
        Ok(())
    }

    fn prune_closed_archive_table(write_txn: &redb::WriteTransaction) -> Result<()> {
        let mut arch_tbl = write_txn.open_table(CLOSED_HEDGED_POS_ARCHIVE_TABLE)?;
        let total_len = arch_tbl.len()? as usize;
        if total_len <= MAX_CLOSED_POS_ARCHIVE_ENTRIES {
            return Ok(());
        }
        let excess = total_len - MAX_CLOSED_POS_ARCHIVE_ENTRIES;
        let mut stale_keys = Vec::with_capacity(excess);
        for item in arch_tbl.iter()? {
            let (k, _) = item?;
            stale_keys.push(k.value().to_string());
            if stale_keys.len() >= excess {
                break;
            }
        }
        for key in stale_keys {
            let _ = arch_tbl.remove(key.as_str())?;
        }
        Ok(())
    }

    /// 异步零阻塞提交写指令并 `.await` 等待 Group-Commit `oneshot` 落盘确认（绝不阻塞 Tokio 工作线程）。
    async fn submit_async(&self, mutation: WalWriteMutation) -> Result<()> {
        let (ack_tx, ack_rx) = oneshot::channel();
        let mut cmd = WalGroupCommitCmd {
            mutation,
            ack: WalCommitAck::Async(ack_tx),
        };
        let mut retries = 0usize;
        loop {
            let try_res = {
                let guard = self.sender.read();
                let Some(ref tx) = *guard else {
                    self.error_count.fetch_add(1, Ordering::Relaxed);
                    return Err(anyhow!("arb-oms-wal-writer channel already closed"));
                };
                tx.try_send(cmd)
            };
            match try_res {
                Ok(()) => break,
                Err(TrySendError::Full(returned)) => {
                    retries += 1;
                    if retries >= ASYNC_ENQUEUE_MAX_RETRIES {
                        self.error_count.fetch_add(1, Ordering::Relaxed);
                        error!(
                            queue_capacity = WAL_WRITER_QUEUE_CAPACITY,
                            "arb-oms-wal-writer bounded group-commit queue saturated; failing closed"
                        );
                        return Err(anyhow!(
                            "arb-oms-wal-writer bounded queue ({WAL_WRITER_QUEUE_CAPACITY}) saturated"
                        ));
                    }
                    cmd = returned;
                    tokio::time::sleep(Duration::from_micros(250)).await;
                }
                Err(TrySendError::Disconnected(_)) => {
                    self.error_count.fetch_add(1, Ordering::Relaxed);
                    return Err(anyhow!("arb-oms-wal-writer OS thread disconnected"));
                }
            }
        }
        match ack_rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(msg)) => Err(anyhow!("{msg}")),
            Err(_) => {
                self.error_count.fetch_add(1, Ordering::Relaxed);
                Err(anyhow!(
                    "arb-oms-wal-writer dropped oneshot ack before commit"
                ))
            }
        }
    }

    /// 非阻塞入队同步持久化钩子指令（零磁盘等待；队列满或写线程异常时显式记录错误并递增错误计数器）。
    fn submit_nonblocking(&self, mutation: WalWriteMutation) -> Result<()> {
        let cmd = WalGroupCommitCmd {
            mutation,
            ack: WalCommitAck::FireAndForget,
        };
        let guard = self.sender.read();
        let Some(ref tx) = *guard else {
            self.error_count.fetch_add(1, Ordering::Relaxed);
            error!("arb-oms-wal-writer channel closed during nonblocking persist");
            return Err(anyhow!("arb-oms-wal-writer channel closed"));
        };
        match tx.try_send(cmd) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => {
                self.error_count.fetch_add(1, Ordering::Relaxed);
                error!(
                    queue_capacity = WAL_WRITER_QUEUE_CAPACITY,
                    "arb-oms-wal-writer bounded queue full during sync hook enqueue"
                );
                Err(anyhow!(
                    "arb-oms-wal-writer bounded queue ({WAL_WRITER_QUEUE_CAPACITY}) full"
                ))
            }
            Err(TrySendError::Disconnected(_)) => {
                self.error_count.fetch_add(1, Ordering::Relaxed);
                error!("arb-oms-wal-writer thread disconnected during sync hook enqueue");
                Err(anyhow!("arb-oms-wal-writer OS thread disconnected"))
            }
        }
    }

    /// 供非异步测试或同步边界等待 OS 写线程确认落盘（自身仍绝不在调用线程触碰 `db.begin_write()`）。
    fn submit_sync_wait(&self, mutation: WalWriteMutation) -> Result<()> {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        let cmd = WalGroupCommitCmd {
            mutation,
            ack: WalCommitAck::Sync(ack_tx),
        };
        {
            let guard = self.sender.read();
            let Some(ref tx) = *guard else {
                self.error_count.fetch_add(1, Ordering::Relaxed);
                return Err(anyhow!("arb-oms-wal-writer channel closed"));
            };
            tx.send(cmd).map_err(|_| {
                self.error_count.fetch_add(1, Ordering::Relaxed);
                anyhow!("arb-oms-wal-writer OS thread disconnected")
            })?;
        }
        let wait_fn = || match ack_rx.recv() {
            Ok(Ok(())) => Ok(()),
            Ok(Err(msg)) => Err(anyhow!("{msg}")),
            Err(_) => {
                self.error_count.fetch_add(1, Ordering::Relaxed);
                Err(anyhow!("arb-oms-wal-writer dropped sync ack"))
            }
        };
        if tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
        {
            tokio::task::block_in_place(wait_fn)
        } else {
            wait_fn()
        }
    }
}

impl Drop for RedbGroupCommitWriter {
    fn drop(&mut self) {
        let _ = self.sender.write().take();
        if let Some(handle) = self.worker_join.lock().take() {
            if let Err(panic_payload) = handle.join() {
                error!(
                    ?panic_payload,
                    "arb-oms-wal-writer OS thread panicked while draining on shutdown"
                );
            }
        }
    }
}

/// 基于工作节点共享 `RedbGroupCommitWriter` 的持仓持久化钩子：
/// - `HEDGED_POS_TABLE` 严格仅保存非 `Closed` 活跃持仓；
/// - `Closed` 持仓立即从 `HEDGED_POS_TABLE` 物理删除并迁入按时间裁剪的 `CLOSED_HEDGED_POS_ARCHIVE_TABLE`；
/// - `load_positions` 100% 无截断扫描全部活跃对冲实仓，并自动清洗旧版磁盘遗留 `Closed` 记录。
pub struct RedbWorkerPositionHook {
    writer: Arc<RedbGroupCommitWriter>,
}

impl RedbWorkerPositionHook {
    fn build_closed_archive_key(pos: &HedgedPosition) -> String {
        let closed_ts = pos
            .closed_at_ms
            .unwrap_or_else(|| Utc::now().timestamp_millis())
            .max(0);
        format!("{closed_ts:020}:{}", pos.id)
    }
}

impl PositionPersistHook for RedbWorkerPositionHook {
    fn load_positions(&self, _limit: usize) -> Result<Vec<HedgedPosition>> {
        let read_txn = self.writer.db.begin_read()?;
        let tbl = read_txn.open_table(HEDGED_POS_TABLE)?;
        let mut active_out = Vec::new();
        let mut legacy_closed_to_purge = Vec::new();

        for item in tbl.iter()? {
            let (raw_key, val) = item?;
            let raw_json = val.value();
            match serde_json::from_str::<HedgedPosition>(raw_json) {
                Ok(pos) => {
                    if pos.status == PositionStatus::Closed {
                        let arch_key = Self::build_closed_archive_key(&pos);
                        legacy_closed_to_purge.push((
                            raw_key.value().to_string(),
                            arch_key,
                            raw_json.to_string(),
                        ));
                    } else {
                        active_out.push(pos);
                    }
                }
                Err(err) => {
                    self.writer.error_count.fetch_add(1, Ordering::Relaxed);
                    error!(
                        key = raw_key.value(),
                        error = %err,
                        "Failed to deserialize HedgedPosition from HEDGED_POS_TABLE"
                    );
                }
            }
        }
        if !legacy_closed_to_purge.is_empty() {
            info!(
                purged_legacy_closed_count = legacy_closed_to_purge.len(),
                "Evicting legacy Closed rows from active HEDGED_POS_TABLE into CLOSED_HEDGED_POS_ARCHIVE_TABLE"
            );
            if let Err(err) = self.writer.submit_nonblocking(
                WalWriteMutation::PurgeLegacyClosedHedgedPositions {
                    entries: legacy_closed_to_purge,
                },
            ) {
                error!(error = %err, "Failed to enqueue legacy Closed position migration");
            }
        }
        active_out.sort_by_key(|a| std::cmp::Reverse(a.opened_at_ms));
        Ok(active_out)
    }

    fn load_all_active_positions(&self) -> Result<Vec<HedgedPosition>> {
        self.load_positions(usize::MAX)
    }

    fn upsert_position(&self, pos: &HedgedPosition) -> Result<()> {
        let id_key = pos.id.to_string();
        let raw_json = serde_json::to_string(pos)?;
        if pos.status == PositionStatus::Closed {
            let archive_key = Self::build_closed_archive_key(pos);
            self.writer
                .submit_nonblocking(WalWriteMutation::ArchiveClosedHedgedPosition {
                    id_key,
                    archive_key,
                    raw_json,
                })
        } else {
            self.writer
                .submit_nonblocking(WalWriteMutation::UpsertActiveHedgedPosition {
                    id_key,
                    raw_json,
                })
        }
    }

    fn load_directional_positions(&self) -> Result<Vec<DirectionalLivePosition>> {
        let read_txn = self.writer.db.begin_read()?;
        let tbl = read_txn.open_table(DIR_POS_TABLE)?;
        let mut out = Vec::new();
        for item in tbl.iter()? {
            let (raw_key, val) = item?;
            match serde_json::from_str::<DirectionalLivePosition>(val.value()) {
                Ok(pos) if pos.status != PositionStatus::Closed => out.push(pos),
                Ok(_) => {}
                Err(err) => {
                    self.writer.error_count.fetch_add(1, Ordering::Relaxed);
                    error!(
                        key = raw_key.value(),
                        error = %err,
                        "Failed to deserialize DirectionalLivePosition from DIR_POS_TABLE"
                    );
                }
            }
        }
        Ok(out)
    }

    fn upsert_directional_position(&self, pos: &DirectionalLivePosition) -> Result<()> {
        let id_key = pos.id.to_string();
        if pos.status == PositionStatus::Closed {
            return self
                .writer
                .submit_nonblocking(WalWriteMutation::RemoveDirectionalPosition { id_key });
        }
        let raw_json = serde_json::to_string(pos)?;
        self.writer
            .submit_nonblocking(WalWriteMutation::UpsertDirectionalPosition {
                id_key,
                raw_json,
            })
    }

    fn remove_directional_position(&self, id: Uuid) -> Result<()> {
        self.writer
            .submit_nonblocking(WalWriteMutation::RemoveDirectionalPosition {
                id_key: id.to_string(),
            })
    }
}

/// 启动恢复历史 WAL 查明崩溃前已确认成交后、发出任何恢复补平单前的账本同步钩子：
/// 供工作节点在 `FullSync` 早于崩溃前成交时补齐 `AccountPortfolio`，或在 `FullSync` 已包含崩溃前成交时仅对齐真实杠杆保证金而不二次叠加仓位。
pub type HistoricalWalProbedHook = Arc<
    dyn Fn(
            &InFlightDualLegWalRecord,
            &[ReconciledHistoricalWalLeg],
            &[ReconciledHistoricalWalLeg],
        ) + Send
        + Sync,
>;

/// 工作节点本地 `redb` 崩溃恢复执行 WAL（专用 OS 线程 Group-Commit 落盘 + 单测纯内存模式）。
#[derive(Clone)]
pub struct ExecutionCrashWal {
    writer: Option<Arc<RedbGroupCommitWriter>>,
    mem_mirror: Arc<Mutex<BTreeMap<String, InFlightDualLegWalRecord>>>,
    kline_cursor_mirror: Arc<Mutex<BTreeMap<String, i64>>>,
    catalog: Arc<RwLock<Option<InstrumentCatalog>>>,
    store: Arc<RwLock<Option<MarketStore>>>,
    config_mgr: Arc<RwLock<Option<ConfigManager>>>,
    position_mgr: Arc<RwLock<Option<PositionManagerWeak>>>,
    historical_probed_hook: Arc<RwLock<Option<HistoricalWalProbedHook>>>,
    write_error_count: Arc<AtomicU64>,
    cancel_error_count: Arc<AtomicU64>,
    group_commit_batch_count: Arc<AtomicU64>,
    group_commit_op_count: Arc<AtomicU64>,
}

impl Default for ExecutionCrashWal {
    fn default() -> Self {
        Self::new_in_memory()
    }
}

impl ExecutionCrashWal {
    /// 创建纯内存 WAL（仅限离线轻量单测）。
    pub fn new_in_memory() -> Self {
        Self {
            writer: None,
            mem_mirror: Arc::new(Mutex::new(BTreeMap::new())),
            kline_cursor_mirror: Arc::new(Mutex::new(BTreeMap::new())),
            catalog: Arc::new(RwLock::new(None)),
            store: Arc::new(RwLock::new(None)),
            config_mgr: Arc::new(RwLock::new(None)),
            position_mgr: Arc::new(RwLock::new(None)),
            historical_probed_hook: Arc::new(RwLock::new(None)),
            write_error_count: Arc::new(AtomicU64::new(0)),
            cancel_error_count: Arc::new(AtomicU64::new(0)),
            group_commit_batch_count: Arc::new(AtomicU64::new(0)),
            group_commit_op_count: Arc::new(AtomicU64::new(0)),
        }
    }

    /// 打开或创建工作节点本地 `redb` 崩溃恢复数据库，初始化表结构、装载历史未决意图并启动专用 `"arb-oms-wal-writer"` OS 组提交线程。
    pub fn open(wal_file_path: Option<&Path>) -> Result<Self> {
        let Some(path) = wal_file_path else {
            return Ok(Self::new_in_memory());
        };
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let db = Database::create(path)?;
        {
            let write_txn = db.begin_write()?;
            let _ = write_txn.open_table(EXEC_WAL_TABLE)?;
            let _ = write_txn.open_table(HEDGED_POS_TABLE)?;
            let _ = write_txn.open_table(CLOSED_HEDGED_POS_ARCHIVE_TABLE)?;
            let _ = write_txn.open_table(DIR_POS_TABLE)?;
            let _ = write_txn.open_table(KLINE_BAR_CURSOR_TABLE)?;
            write_txn.commit()?;
        }
        let mut hydrated = BTreeMap::new();
        let mut hydrated_cursors = BTreeMap::new();
        {
            let read_txn = db.begin_read()?;
            let tbl = read_txn.open_table(EXEC_WAL_TABLE)?;
            for item in tbl.iter()? {
                let (k, v) = item?;
                let rec = serde_json::from_str::<InFlightDualLegWalRecord>(v.value())?;
                hydrated.insert(k.value().to_string(), rec);
            }
            if let Ok(ctbl) = read_txn.open_table(KLINE_BAR_CURSOR_TABLE) {
                for item in ctbl.iter()? {
                    let (k, v) = item?;
                    hydrated_cursors.insert(k.value().to_string(), v.value());
                }
            }
        }

        let write_error_count = Arc::new(AtomicU64::new(0));
        let cancel_error_count = Arc::new(AtomicU64::new(0));
        let group_commit_batch_count = Arc::new(AtomicU64::new(0));
        let group_commit_op_count = Arc::new(AtomicU64::new(0));
        let writer = RedbGroupCommitWriter::spawn(
            Arc::new(db),
            Arc::clone(&group_commit_batch_count),
            Arc::clone(&group_commit_op_count),
            Arc::clone(&write_error_count),
        )?;

        Ok(Self {
            writer: Some(writer),
            mem_mirror: Arc::new(Mutex::new(hydrated)),
            kline_cursor_mirror: Arc::new(Mutex::new(hydrated_cursors)),
            catalog: Arc::new(RwLock::new(None)),
            store: Arc::new(RwLock::new(None)),
            config_mgr: Arc::new(RwLock::new(None)),
            position_mgr: Arc::new(RwLock::new(None)),
            historical_probed_hook: Arc::new(RwLock::new(None)),
            write_error_count,
            cancel_error_count,
            group_commit_batch_count,
            group_commit_op_count,
        })
    }

    /// 挂载启动期历史 WAL 只读查单完成后的 `AccountPortfolio` 对齐钩子。
    pub fn attach_historical_probed_hook(&self, hook: HistoricalWalProbedHook) {
        *self.historical_probed_hook.write() = Some(hook);
    }

    /// 读取指定 K 线实盘游标键最近已持久化的已闭合 Bar 收盘时间戳（毫秒）。
    pub fn load_kline_bar_cursor(&self, cursor_key: &str) -> Option<i64> {
        self.kline_cursor_mirror.lock().get(cursor_key).copied()
    }

    /// 非阻塞入队 K 线实盘游标单调落盘指令（同步更新内存镜像并由专用 OS 写线程组提交刷盘，零阻塞 Tokio 线程）。
    pub fn save_kline_bar_cursor(&self, cursor_key: &str, bar_close_ms: i64) -> Result<()> {
        if let Some(ref writer) = self.writer {
            writer.submit_nonblocking(WalWriteMutation::SaveKlineBarCursor {
                cursor_key: cursor_key.to_string(),
                bar_close_ms,
            })?;
        }
        self.advance_kline_cursor_mirror(cursor_key, bar_close_ms);
        Ok(())
    }

    /// 异步强一致落盘 K 线实盘游标（等待 Group-Commit `oneshot` 落盘确认）。
    pub async fn save_kline_bar_cursor_async(
        &self,
        cursor_key: &str,
        bar_close_ms: i64,
    ) -> Result<()> {
        if let Some(ref writer) = self.writer {
            writer
                .submit_async(WalWriteMutation::SaveKlineBarCursor {
                    cursor_key: cursor_key.to_string(),
                    bar_close_ms,
                })
                .await?;
        }
        self.advance_kline_cursor_mirror(cursor_key, bar_close_ms);
        Ok(())
    }

    fn advance_kline_cursor_mirror(&self, cursor_key: &str, bar_close_ms: i64) {
        let mut mem = self.kline_cursor_mirror.lock();
        let entry = mem.entry(cursor_key.to_string()).or_insert(bar_close_ms);
        if bar_close_ms > *entry {
            *entry = bar_close_ms;
        }
    }

    /// 判断当前 WAL 是否绑定了持久化磁盘 `redb` 实例。
    pub fn is_persistent(&self) -> bool {
        self.writer.is_some()
    }

    /// 基于当前专用组提交写线程构造持仓持久化钩子。
    pub fn position_persist_hook(&self) -> Option<Arc<dyn PositionPersistHook>> {
        self.writer.as_ref().map(|w| {
            Arc::new(RedbWorkerPositionHook {
                writer: Arc::clone(w),
            }) as Arc<dyn PositionPersistHook>
        })
    }

    /// 读取本地已平仓归档表（按闭合时间倒序返回最近 `limit` 笔归档记录）。
    pub fn load_closed_positions_archive(&self, limit: usize) -> Result<Vec<HedgedPosition>> {
        let Some(ref writer) = self.writer else {
            return Ok(Vec::new());
        };
        let read_txn = writer.db.begin_read()?;
        let tbl = read_txn.open_table(CLOSED_HEDGED_POS_ARCHIVE_TABLE)?;
        let mut out = Vec::new();
        for item in tbl.iter()?.rev() {
            let (_, val) = item?;
            if let Ok(pos) = serde_json::from_str::<HedgedPosition>(val.value()) {
                out.push(pos);
                if out.len() >= limit {
                    break;
                }
            }
        }
        Ok(out)
    }

    /// 查询磁盘 `HEDGED_POS_TABLE` 当前物理残留记录总行数（用于验证 `Closed` 仓位已被物理剔除）。
    pub fn active_hedged_table_count(&self) -> Result<usize> {
        let Some(ref writer) = self.writer else {
            return Ok(0);
        };
        let read_txn = writer.db.begin_read()?;
        let tbl = read_txn.open_table(HEDGED_POS_TABLE)?;
        Ok(tbl.len()? as usize)
    }

    /// 异步等待此前已入队的全部组提交指令刷盘完成。
    pub async fn flush_group_commit_async(&self) -> Result<()> {
        if let Some(ref writer) = self.writer {
            writer.submit_async(WalWriteMutation::FlushBarrier).await?;
        }
        Ok(())
    }

    /// 同步等待此前已入队的全部组提交指令刷盘完成。
    pub fn flush_group_commit(&self) -> Result<()> {
        if let Some(ref writer) = self.writer {
            writer.submit_sync_wait(WalWriteMutation::FlushBarrier)?;
        }
        Ok(())
    }

    /// 返回累计 WAL / 持仓持久化写盘异常计数。
    #[inline]
    pub fn write_error_count(&self) -> u64 {
        self.write_error_count.load(Ordering::Relaxed)
    }

    /// 返回崩溃恢复期间撤单失败计数。
    #[inline]
    pub fn cancel_error_count(&self) -> u64 {
        self.cancel_error_count.load(Ordering::Relaxed)
    }

    /// 返回 `"arb-oms-wal-writer"` 已完成的组提交 `fsync` 总批次数。
    #[inline]
    pub fn group_commit_batch_count(&self) -> u64 {
        self.group_commit_batch_count.load(Ordering::Relaxed)
    }

    /// 返回 `"arb-oms-wal-writer"` 已合并提交的写指令总条数。
    #[inline]
    pub fn group_commit_op_count(&self) -> u64 {
        self.group_commit_op_count.load(Ordering::Relaxed)
    }

    /// 挂载合约规格目录，用于平仓数量按 `qty_step` / `price_tick` 精确向下取整。
    pub fn attach_catalog(&self, catalog: InstrumentCatalog) {
        *self.catalog.write() = Some(catalog);
    }

    /// 挂载实时行情库，用于崩溃恢复平仓单按最新 BBO 计算有界限价保护领口。
    pub fn attach_market_store(&self, store: MarketStore) {
        *self.store.write() = Some(store);
    }

    /// 挂载运行时配置管理器，用于精确读取各所现货买单手续费率。
    pub fn attach_config_manager(&self, config_mgr: ConfigManager) {
        *self.config_mgr.write() = Some(config_mgr);
    }

    /// 挂载无环弱引用 `PositionManager` 句柄，使启动期 `Exit` WAL 崩溃恢复能直接闭环更新在途 `Closing` 持仓状态。
    pub fn attach_position_manager(&self, mgr: &PositionManager) {
        *self.position_mgr.write() = Some(mgr.downgrade_weak());
    }

    /// 生成全平台（含 OKX 纯字母数字 `<= 32` 位硬规范）100% 兼容的崩溃恢复平仓单 `client_order_id`。
    pub fn build_recovery_flatten_client_order_id(
        intent_id: Uuid,
        leg_idx: usize,
        attempt: usize,
    ) -> String {
        let hex = intent_id.simple().to_string();
        let cid = format!("wflat{}{:02}{}", leg_idx % 10, attempt % 100, &hex[..19]);
        debug_assert!(cid.len() <= 32 && cid.chars().all(|c| c.is_ascii_alphanumeric()));
        cid
    }

    /// 交易热路径发单前异步强一致登记 `DispatchedInFlight` 意图：通过 Group-Commit `oneshot` `.await` 等待 `fsync` 成功，零阻塞 Tokio 线程。
    pub async fn record_intent_before_dispatch_async(
        &self,
        record: &InFlightDualLegWalRecord,
    ) -> Result<()> {
        let key = record.intent_id.to_string();
        let raw_json = serde_json::to_string(record)?;
        if let Some(ref writer) = self.writer {
            writer
                .submit_async(WalWriteMutation::UpsertWalEntry {
                    key: key.clone(),
                    raw_json,
                })
                .await?;
        }
        self.mem_mirror.lock().insert(key, record.clone());
        Ok(())
    }

    /// 同步边界发单前登记 `DispatchedInFlight` 意图（交由专用 `"arb-oms-wal-writer"` OS 线程组提交，失败返回 `Err` Fail-Closed）。
    pub fn record_intent_before_dispatch(&self, record: &InFlightDualLegWalRecord) -> Result<()> {
        let key = record.intent_id.to_string();
        let raw_json = serde_json::to_string(record)?;
        if let Some(ref writer) = self.writer {
            writer.submit_sync_wait(WalWriteMutation::UpsertWalEntry {
                key: key.clone(),
                raw_json,
            })?;
        }
        self.mem_mirror.lock().insert(key, record.clone());
        Ok(())
    }

    /// 在回滚单或退场补平单发出前异步强一致追加持久化至 `rollback_legs`（零阻塞 Tokio 工作线程）。
    pub async fn record_rollback_before_dispatch_async(
        &self,
        intent_id: Uuid,
        rollback_req: &OrderRequest,
        now_ms: i64,
    ) -> Result<()> {
        let Some((key, next_rec, raw_json)) =
            self.prepare_rollback_append(intent_id, rollback_req, now_ms)?
        else {
            return Ok(());
        };
        if let Some(ref writer) = self.writer {
            writer
                .submit_async(WalWriteMutation::UpsertWalEntry {
                    key: key.clone(),
                    raw_json,
                })
                .await?;
        }
        self.merge_rollback_into_mirror(key, next_rec, rollback_req, now_ms);
        Ok(())
    }

    /// 同步边界追加回滚委托持久化（交由专用 `"arb-oms-wal-writer"` OS 线程组提交）。
    pub fn record_rollback_before_dispatch(
        &self,
        intent_id: Uuid,
        rollback_req: &OrderRequest,
        now_ms: i64,
    ) -> Result<()> {
        let Some((key, next_rec, raw_json)) =
            self.prepare_rollback_append(intent_id, rollback_req, now_ms)?
        else {
            return Ok(());
        };
        if let Some(ref writer) = self.writer {
            writer.submit_sync_wait(WalWriteMutation::UpsertWalEntry {
                key: key.clone(),
                raw_json,
            })?;
        }
        self.merge_rollback_into_mirror(key, next_rec, rollback_req, now_ms);
        Ok(())
    }

    fn prepare_rollback_append(
        &self,
        intent_id: Uuid,
        rollback_req: &OrderRequest,
        now_ms: i64,
    ) -> Result<Option<(String, InFlightDualLegWalRecord, String)>> {
        let key = intent_id.to_string();
        let Some(mut rec) = self.mem_mirror.lock().get(&key).cloned() else {
            return Ok(None);
        };
        if rec
            .rollback_legs
            .iter()
            .any(|r| r.client_order_id == rollback_req.client_order_id)
        {
            return Ok(None);
        }
        rec.rollback_legs.push(rollback_req.clone());
        rec.updated_at_ms = now_ms;
        let raw_json = serde_json::to_string(&rec)?;
        Ok(Some((key, rec, raw_json)))
    }

    fn merge_rollback_into_mirror(
        &self,
        key: String,
        fallback_rec: InFlightDualLegWalRecord,
        rollback_req: &OrderRequest,
        now_ms: i64,
    ) {
        let mut guard = self.mem_mirror.lock();
        if let Some(existing) = guard.get_mut(&key) {
            if !existing
                .rollback_legs
                .iter()
                .any(|r| r.client_order_id == rollback_req.client_order_id)
            {
                existing.rollback_legs.push(rollback_req.clone());
            }
            existing.updated_at_ms = existing.updated_at_ms.max(now_ms);
        } else {
            guard.insert(key, fallback_rec);
        }
    }

    /// 异步将已正常收敛的在途意图从活跃 WAL 表归档移除（零阻塞 Tokio 工作线程）。
    pub async fn mark_intent_completed_clean_async(&self, intent_id: Uuid) -> Result<()> {
        let key = intent_id.to_string();
        if let Some(ref writer) = self.writer {
            writer
                .submit_async(WalWriteMutation::RemoveWalEntry { key: key.clone() })
                .await?;
        }
        self.mem_mirror.lock().remove(&key);
        Ok(())
    }

    /// 同步将已正常收敛的在途意图从活跃 WAL 表归档移除（委托专用 OS 写线程组提交）。
    pub fn mark_intent_completed_clean(&self, intent_id: Uuid) -> Result<()> {
        let key = intent_id.to_string();
        if let Some(ref writer) = self.writer {
            writer.submit_sync_wait(WalWriteMutation::RemoveWalEntry { key: key.clone() })?;
        }
        self.mem_mirror.lock().remove(&key);
        Ok(())
    }

    async fn persist_recovery_outcome_async(
        &self,
        mut rec: InFlightDualLegWalRecord,
        phase: WalIntentPhase,
        note: String,
    ) -> Result<()> {
        rec.phase = phase;
        rec.updated_at_ms = Utc::now().timestamp_millis();
        rec.recovery_note = Some(note);
        if phase == WalIntentPhase::CompletedClean {
            return self.mark_intent_completed_clean_async(rec.intent_id).await;
        }
        let key = rec.intent_id.to_string();
        let raw_json = serde_json::to_string(&rec)?;
        if let Some(ref writer) = self.writer {
            writer
                .submit_async(WalWriteMutation::UpsertWalEntry {
                    key: key.clone(),
                    raw_json,
                })
                .await?;
        }
        self.mem_mirror.lock().insert(key, rec);
        Ok(())
    }

    /// 返回当前处于 `DispatchedInFlight` 未决状态的全部在途意图快照。
    pub fn list_inflight_intents(&self) -> Vec<InFlightDualLegWalRecord> {
        self.mem_mirror
            .lock()
            .values()
            .filter(|r| r.phase == WalIntentPhase::DispatchedInFlight)
            .cloned()
            .collect()
    }

    /// 进程冷启动崩溃自愈引擎（无子账户金库便捷入口）。
    pub async fn recover_orphaned_intents_on_boot(
        &self,
        executor: &dyn ExchangeExecutor,
    ) -> Vec<OrphanRecoveryReport> {
        self.recover_orphaned_intents_on_boot_with_vault(executor, None)
            .await
    }

    /// 进程冷启动崩溃自愈引擎（绑定 `CredentialVault` 还原策略租约子账户上下文，显式分流 `Entry` 与 `Exit` 状态机）。
    pub async fn recover_orphaned_intents_on_boot_with_vault(
        &self,
        executor: &dyn ExchangeExecutor,
        vault: Option<&CredentialVault>,
    ) -> Vec<OrphanRecoveryReport> {
        let inflight = self.list_inflight_intents();
        if inflight.is_empty() {
            return Vec::new();
        }
        warn!(
            inflight_count = inflight.len(),
            "Detected incomplete in-flight intents in redb Crash WAL; starting Entry/Exit Fail-Closed reconciliation"
        );

        let mut reports = Vec::with_capacity(inflight.len());
        for rec in inflight {
            let scoped_map: HashMap<ExchangeId, String> = rec
                .scoped_accounts
                .iter()
                .map(|(k, v)| (*k, v.clone()))
                .collect();
            let rep = match vault {
                Some(v) if !scoped_map.is_empty() => {
                    v.with_scoped_accounts(
                        scoped_map,
                        self.reconcile_and_neutralize_single_intent(rec, executor),
                    )
                    .await
                }
                _ => {
                    self.reconcile_and_neutralize_single_intent(rec, executor)
                        .await
                }
            };
            reports.push(rep);
        }
        reports
    }

    fn build_report(
        rec: &InFlightDualLegWalRecord,
        draft: RecoveryReportDraft,
    ) -> OrphanRecoveryReport {
        let mut involved_exchanges: Vec<ExchangeId> = rec
            .legs
            .iter()
            .chain(rec.rollback_legs.iter())
            .map(|l| l.exchange)
            .chain(rec.scoped_accounts.keys().copied())
            .collect();
        involved_exchanges.sort();
        involved_exchanges.dedup();
        OrphanRecoveryReport {
            intent_id: rec.intent_id,
            instance_id: rec.instance_id.clone(),
            strategy: rec.strategy,
            algorithm: rec.algorithm,
            exit_plan: rec.exit_plan.clone(),
            is_exit_intent: rec.is_exit_intent,
            target_position_id: rec.target_position_id,
            exit_outcome: draft.exit_outcome,
            dispatched_at_ms: rec.dispatched_at_ms,
            route_key: rec.route_key.clone(),
            expected_legs_count: rec.resolved_expected_legs_count(),
            scoped_accounts: rec.scoped_accounts.clone(),
            involved_exchanges,
            recovery_dispatched_fills: draft.recovery_dispatched_fills,
            final_phase: draft.final_phase,
            paused_instance: draft.paused_instance,
            critical_alert: draft.critical_alert,
            flattened_qty: draft.flattened_qty,
            recovered_open_legs: draft.recovered_open_legs,
            summary: draft.summary,
        }
    }

    async fn finalize_report_and_persist(
        &self,
        rec: InFlightDualLegWalRecord,
        draft: RecoveryReportDraft,
    ) -> OrphanRecoveryReport {
        let final_phase = draft.final_phase;
        let summary_copy = draft.summary.clone();
        let mut report = Self::build_report(&rec, draft);
        if let Err(err) = self
            .persist_recovery_outcome_async(rec, final_phase, summary_copy)
            .await
        {
            self.write_error_count.fetch_add(1, Ordering::Relaxed);
            error!(
                intent_id = %report.intent_id,
                error = %err,
                "CRITICAL: Failed to persist WAL recovery outcome to redb"
            );
            report.critical_alert = true;
            report.paused_instance = true;
        }
        if report.is_exit_intent {
            if let Some(mgr) = self
                .position_mgr
                .read()
                .as_ref()
                .and_then(PositionManagerWeak::upgrade)
            {
                mgr.apply_recovered_exit_wal_report(&report);
            }
        }
        report
    }

    async fn fail_closed_manual_report(
        &self,
        rec: InFlightDualLegWalRecord,
        flattened_qty: Decimal,
        exit_outcome: Option<ExitWalRecoveryOutcome>,
        summary: String,
    ) -> OrphanRecoveryReport {
        self.fail_closed_manual_report_with_fills(
            rec,
            flattened_qty,
            Vec::new(),
            exit_outcome,
            summary,
        )
        .await
    }

    async fn fail_closed_manual_report_with_fills(
        &self,
        rec: InFlightDualLegWalRecord,
        flattened_qty: Decimal,
        recovery_dispatched_fills: Vec<RecoveredConfirmedLeg>,
        exit_outcome: Option<ExitWalRecoveryOutcome>,
        summary: String,
    ) -> OrphanRecoveryReport {
        error!("{}", summary);
        self.finalize_report_and_persist(
            rec,
            RecoveryReportDraft {
                final_phase: WalIntentPhase::ManualInterventionRequired,
                paused_instance: true,
                critical_alert: true,
                flattened_qty,
                recovered_open_legs: Vec::new(),
                recovery_dispatched_fills,
                exit_outcome,
                summary,
            },
        )
        .await
    }

    async fn clean_archived_report(
        &self,
        rec: InFlightDualLegWalRecord,
        recovered_open_legs: Vec<RecoveredConfirmedLeg>,
        exit_outcome: Option<ExitWalRecoveryOutcome>,
        summary: String,
    ) -> OrphanRecoveryReport {
        info!("{}", summary);
        self.finalize_report_and_persist(
            rec,
            RecoveryReportDraft {
                final_phase: WalIntentPhase::CompletedClean,
                paused_instance: false,
                critical_alert: false,
                flattened_qty: Decimal::ZERO,
                recovered_open_legs,
                recovery_dispatched_fills: Vec::new(),
                exit_outcome,
                summary,
            },
        )
        .await
    }

    /// 纯只读探测崩溃前已落盘历史 WAL 订单的终态成交进度（调用 `probe_order_progress` / `cancel_order_progress_readonly`，并显式记录启动撤单前已成交量 `pre_boot_cancel_filled_qty` 与探测时刻 `boot_probe_at_ms`）。
    async fn reconcile_single_wal_leg(
        &self,
        executor: &dyn ExchangeExecutor,
        leg_req: &OrderRequest,
        dispatched_at_ms: i64,
        wal_record_updated_at_ms: i64,
    ) -> Option<ReconciledHistoricalWalLeg> {
        let boot_probe_at_ms = Utc::now().timestamp_millis();
        let mut prog = executor
            .probe_order_progress(leg_req, dispatched_at_ms)
            .await?;
        let pre_boot_cancel_filled_qty = prog.filled_qty.max(Decimal::ZERO);
        let pre_boot_cancel_venue_updated_at_ms = prog.venue_updated_at_ms;
        let mut settled_during_boot_cancel = false;
        if !prog.is_terminal {
            settled_during_boot_cancel = true;
            match executor
                .cancel_order_progress_readonly(leg_req, &prog.exchange_order_id)
                .await
            {
                Some(canceled) if canceled.is_terminal => {
                    return Some(ReconciledHistoricalWalLeg {
                        request: leg_req.clone(),
                        progress: canceled,
                        pre_boot_cancel_filled_qty,
                        pre_boot_cancel_venue_updated_at_ms,
                        boot_probe_at_ms,
                        wal_record_updated_at_ms,
                        settled_during_boot_cancel: true,
                        boot_settled_at_ms: Utc::now().timestamp_millis().max(boot_probe_at_ms),
                    });
                }
                Some(non_term) => {
                    self.cancel_error_count.fetch_add(1, Ordering::Relaxed);
                    warn!(
                        coid = %leg_req.client_order_id,
                        exchange = %leg_req.exchange,
                        filled_qty = %non_term.filled_qty,
                        "Crash WAL cancel_order_progress_readonly returned non-terminal progress; re-probing authoritative order state"
                    );
                }
                None => {
                    self.cancel_error_count.fetch_add(1, Ordering::Relaxed);
                    error!(
                        coid = %leg_req.client_order_id,
                        exchange = %leg_req.exchange,
                        "Crash WAL cancel_order_progress_readonly failed on non-terminal resting leg; re-probing authoritative order state"
                    );
                }
            }
            prog = executor
                .probe_order_progress(leg_req, dispatched_at_ms)
                .await?;
            if !prog.is_terminal {
                return None;
            }
        }
        Some(ReconciledHistoricalWalLeg {
            request: leg_req.clone(),
            progress: prog,
            pre_boot_cancel_filled_qty,
            pre_boot_cancel_venue_updated_at_ms,
            boot_probe_at_ms,
            wal_record_updated_at_ms,
            settled_during_boot_cancel,
            boot_settled_at_ms: Utc::now().timestamp_millis().max(boot_probe_at_ms),
        })
    }

    /// 对恢复期间**新发出**的补平/退场委托遭遇 `AmbiguousTimeout` 时执行带 `AccountPortfolio` 记账的对账反查。
    async fn reconcile_new_recovery_order_leg(
        &self,
        executor: &dyn ExchangeExecutor,
        leg_req: &OrderRequest,
        dispatched_at_ms: i64,
    ) -> Option<MakerOrderProgress> {
        let mut prog = executor
            .reconcile_ambiguous_order(leg_req, dispatched_at_ms)
            .await?;
        if !prog.is_terminal {
            match executor
                .cancel_maker_order(leg_req, &prog.exchange_order_id)
                .await
            {
                Some(canceled) if canceled.is_terminal => return Some(canceled),
                Some(_) | None => {
                    self.cancel_error_count.fetch_add(1, Ordering::Relaxed);
                }
            }
            prog = executor
                .reconcile_ambiguous_order(leg_req, dispatched_at_ms)
                .await?;
            if !prog.is_terminal {
                return None;
            }
        }
        Some(prog)
    }

    /// 顶层意图恢复分发器：严格按 `rec.is_exit_intent` 将平仓恢复状态机与开仓恢复状态机物理隔离！
    async fn reconcile_and_neutralize_single_intent(
        &self,
        rec: InFlightDualLegWalRecord,
        executor: &dyn ExchangeExecutor,
    ) -> OrphanRecoveryReport {
        if rec.is_exit_intent {
            self.reconcile_exit_intent(rec, executor).await
        } else {
            self.reconcile_entry_intent(rec, executor).await
        }
    }

    /// 退场平仓意图（`is_exit_intent == true`）崩溃恢复状态机：
    /// 1. 全部退场腿均已平完 -> `AllLegsClosed`（闭合 `Closed` 并从活跃表物理删除，绝不反向重开）；
    /// 2. 全部退场腿 `0` 成交且挂单已撤净 -> `ZeroFillRevertedToOpen`（解锁 `Closing -> Open` 解除僵尸锁）；
    /// 3. 单腿或部分已平、另一腿未平 -> **沿原退场方向（`leg.side` + `ReduceOnly`）继续平掉剩余未平腿**（绝不反向买回已平腿！）；
    ///    若薄盘口未能 100% 平净残余腿，将剩余真实头寸更新至 `Degraded` / `Open` 持续纳管。
    async fn reconcile_exit_intent(
        &self,
        rec: InFlightDualLegWalRecord,
        executor: &dyn ExchangeExecutor,
    ) -> OrphanRecoveryReport {
        if rec.legs.is_empty() {
            let msg = format!(
                "Crash WAL EXIT intent {} had zero dispatched legs -> reverting target position Closing -> Open",
                rec.intent_id
            );
            return self
                .clean_archived_report(
                    rec,
                    Vec::new(),
                    Some(ExitWalRecoveryOutcome::ZeroFillRevertedToOpen),
                    msg,
                )
                .await;
        }

        let Some((reconciled_exits, reconciled_followups)) =
            self.reconcile_all_recorded_legs(&rec, executor).await
        else {
            let msg = format!(
                "FAIL-CLOSED Crash WAL EXIT intent {} ({}): exit leg reconciliation unreachable/non-terminal; locking ManualInterventionRequired",
                rec.intent_id, rec.route_key
            );
            return self
                .fail_closed_manual_report(
                    rec,
                    Decimal::ZERO,
                    Some(ExitWalRecoveryOutcome::ReconciliationUnreachable),
                    msg,
                )
                .await;
        };

        let mut exited_qtys = Vec::with_capacity(reconciled_exits.len());
        let mut remaining_qtys = Vec::with_capacity(reconciled_exits.len());
        let mut followups_pool: Vec<(OrderRequest, Decimal)> = reconciled_followups
            .iter()
            .filter(|(_, p)| p.filled_qty > RESIDUAL_DELTA_EPSILON)
            .map(|(r, p)| {
                let eff_qty = if r.instrument == InstrumentType::Spot && r.side == Side::Buy {
                    self.post_fee_leg_exposure_qty(r, p.filled_qty)
                } else {
                    p.filled_qty
                };
                (r.clone(), eff_qty)
            })
            .collect();

        for (exit_req, exit_prog) in &reconciled_exits {
            let mut exited = exit_prog.filled_qty.max(Decimal::ZERO);
            for (fu_req, fu_rem) in &mut followups_pool {
                if *fu_rem <= RESIDUAL_DELTA_EPSILON {
                    continue;
                }
                let same_instrument = fu_req.exchange == exit_req.exchange
                    && fu_req.symbol.eq_ignore_ascii_case(&exit_req.symbol)
                    && fu_req.instrument == exit_req.instrument;
                if !same_instrument {
                    continue;
                }
                if fu_req.side == exit_req.side {
                    let needed = (exit_req.quantity - exited).max(Decimal::ZERO);
                    let add = needed.min(*fu_rem);
                    exited += add;
                    *fu_rem -= add;
                } else {
                    let sub = exited.min(*fu_rem);
                    exited = (exited - sub).max(Decimal::ZERO);
                    *fu_rem -= sub;
                }
            }
            let rem = (exit_req.quantity - exited).max(Decimal::ZERO);
            exited_qtys.push(exited);
            remaining_qtys.push(rem);
        }

        // 1. 双腿/全腿均已平仓完成 -> 直接闭合为 Closed，严禁反向重开！
        let all_closed = reconciled_exits
            .iter()
            .zip(remaining_qtys.iter())
            .all(|((req, _), &rem)| self.quantize_flatten_qty(req, rem) <= RESIDUAL_DELTA_EPSILON);
        if all_closed {
            let msg = format!(
                "Crash WAL EXIT intent {} ({}) confirmed all {} exit legs fully closed -> transitioning position to Closed & evicting from active table",
                rec.intent_id,
                rec.route_key,
                reconciled_exits.len()
            );
            return self
                .clean_archived_report(
                    rec,
                    Vec::new(),
                    Some(ExitWalRecoveryOutcome::AllLegsClosed),
                    msg,
                )
                .await;
        }

        // 2. 双腿/全腿均 0 成交且挂单已撤净 -> 安全回退 Closing -> Open，解除僵尸死锁！
        let all_zero_fill = exited_qtys.iter().all(|&q| q <= RESIDUAL_DELTA_EPSILON);
        if all_zero_fill {
            let msg = format!(
                "Crash WAL EXIT intent {} ({}) confirmed 0 fill across all {} exit legs -> safely reverting Closing -> Open",
                rec.intent_id,
                rec.route_key,
                reconciled_exits.len()
            );
            return self
                .clean_archived_report(
                    rec,
                    Vec::new(),
                    Some(ExitWalRecoveryOutcome::ZeroFillRevertedToOpen),
                    msg,
                )
                .await;
        }

        // 3. 部分平仓或单腿已平、另一腿未成交 -> 沿退场方向（ReduceOnly / 现货卖出）阶梯补平剩余未平腿，绝对禁止反向买回已平腿！
        self.complete_partial_exit_along_unwind_direction(
            rec,
            &reconciled_exits,
            remaining_qtys,
            executor,
        )
        .await
    }

    /// 沿原退场方向对尚未平完的残余退场腿执行有界阶梯 IOC 补平（最多 3 轮递进价格保护带 `50 -> 100 -> 150 bps`）。
    async fn complete_partial_exit_along_unwind_direction(
        &self,
        rec: InFlightDualLegWalRecord,
        reconciled_exits: &[(OrderRequest, MakerOrderProgress)],
        mut remaining_qtys: Vec<Decimal>,
        executor: &dyn ExchangeExecutor,
    ) -> OrphanRecoveryReport {
        let mut total_completed_on_recovery = Decimal::ZERO;
        let mut recovery_dispatched_fills = Vec::new();
        let mut attempt_counter = rec.rollback_legs.len();
        let mut details = Vec::new();

        for (leg_idx, (exit_req, exit_prog)) in reconciled_exits.iter().enumerate() {
            for &collar_bps in &WAL_STEPPED_COLLAR_SCHEDULE_BPS {
                let step_qty = self.quantize_flatten_qty(exit_req, remaining_qtys[leg_idx]);
                if step_qty <= RESIDUAL_DELTA_EPSILON {
                    remaining_qtys[leg_idx] = Decimal::ZERO;
                    break;
                }
                let completion_req = self.build_directional_collar_request(
                    rec.intent_id,
                    leg_idx,
                    attempt_counter,
                    exit_req,
                    exit_prog,
                    exit_req.side,
                    step_qty,
                    collar_bps,
                );
                attempt_counter += 1;

                let sent_ms = Utc::now().timestamp_millis();
                if let Err(err) = self
                    .record_rollback_before_dispatch_async(rec.intent_id, &completion_req, sent_ms)
                    .await
                {
                    return self
                        .fail_closed_manual_report_with_fills(
                            rec,
                            total_completed_on_recovery,
                            recovery_dispatched_fills,
                            Some(ExitWalRecoveryOutcome::ReconciliationUnreachable),
                            format!(
                                "Failed to persist EXIT recovery completion leg into redb WAL before dispatch: {err}"
                            ),
                        )
                        .await;
                }

                let mut res = executor.execute_order(leg_idx, completion_req.clone()).await;
                if res.is_ambiguous() {
                    let Some(reconciled) = self
                        .reconcile_new_recovery_order_leg(executor, &completion_req, sent_ms)
                        .await
                    else {
                        return self
                            .fail_closed_manual_report_with_fills(
                                rec,
                                total_completed_on_recovery,
                                recovery_dispatched_fills,
                                Some(ExitWalRecoveryOutcome::ReconciliationUnreachable),
                                format!(
                                    "FAIL-CLOSED: EXIT recovery completion leg {} {} returned Ambiguous and reconciliation was unreachable",
                                    exit_req.exchange, exit_req.symbol
                                ),
                            )
                            .await;
                    };
                    res.filled_qty = reconciled.filled_qty;
                    res.avg_fill_price = reconciled.avg_fill_price;
                    res.success = reconciled.filled_qty > Decimal::ZERO;
                    res.certainty = if reconciled.filled_qty > Decimal::ZERO {
                        OrderDeliveryCertainty::Confirmed
                    } else {
                        OrderDeliveryCertainty::RejectedZeroExposure
                    };
                }

                let filled = res.filled_qty.max(Decimal::ZERO);
                if filled > Decimal::ZERO {
                    recovery_dispatched_fills.push(RecoveredConfirmedLeg {
                        request: completion_req,
                        net_filled_qty: filled,
                        avg_fill_price: res.avg_fill_price,
                    });
                }
                total_completed_on_recovery += filled;
                remaining_qtys[leg_idx] = (remaining_qtys[leg_idx] - filled).max(Decimal::ZERO);
                details.push(format!(
                    "exit_leg#{} {} {} {:?} collar={}bps filled={}/{} rem={}",
                    leg_idx,
                    exit_req.exchange,
                    exit_req.symbol,
                    exit_req.side,
                    collar_bps,
                    filled,
                    step_qty,
                    remaining_qtys[leg_idx]
                ));

                if self.quantize_flatten_qty(exit_req, remaining_qtys[leg_idx])
                    <= RESIDUAL_DELTA_EPSILON
                {
                    remaining_qtys[leg_idx] = Decimal::ZERO;
                    break;
                }
            }
        }

        let all_converged = reconciled_exits
            .iter()
            .zip(remaining_qtys.iter())
            .all(|((req, _), &rem)| self.quantize_flatten_qty(req, rem) <= RESIDUAL_DELTA_EPSILON);

        if all_converged {
            let summary = format!(
                "Crash-WAL EXIT Recovery converged: remaining unclosed exit leg(s) unwound along exit direction ({}) -> Closed",
                details.join("; ")
            );
            info!("{}", summary);
            return self
                .finalize_report_and_persist(
                    rec,
                    RecoveryReportDraft {
                        final_phase: WalIntentPhase::OrphanFlattenedOnRecovery,
                        paused_instance: false,
                        critical_alert: false,
                        flattened_qty: total_completed_on_recovery,
                        recovered_open_legs: Vec::new(),
                        recovery_dispatched_fills,
                        exit_outcome: Some(ExitWalRecoveryOutcome::ResidualExitCompletedOnRecovery),
                        summary,
                    },
                )
                .await;
        }

        let summary = format!(
            "Crash-WAL EXIT Recovery partial on thin book ({}); updating surviving exposure to Degraded/Open for continued management",
            details.join("; ")
        );
        warn!("{}", summary);
        self.finalize_report_and_persist(
            rec,
            RecoveryReportDraft {
                final_phase: WalIntentPhase::ManualInterventionRequired,
                paused_instance: true,
                critical_alert: true,
                flattened_qty: total_completed_on_recovery,
                recovered_open_legs: Vec::new(),
                recovery_dispatched_fills,
                exit_outcome: Some(ExitWalRecoveryOutcome::PartiallyExitedResidualManaged {
                    remaining_leg_qtys: remaining_qtys,
                }),
                summary,
            },
        )
        .await
    }

    /// 开仓意图（`is_exit_intent == false`）崩溃恢复状态机。
    async fn reconcile_entry_intent(
        &self,
        rec: InFlightDualLegWalRecord,
        executor: &dyn ExchangeExecutor,
    ) -> OrphanRecoveryReport {
        if rec.legs.is_empty() {
            let msg = format!(
                "Crash WAL intent {} contained zero dispatched legs -> clean archive",
                rec.intent_id
            );
            return self
                .clean_archived_report(rec, Vec::new(), None, msg)
                .await;
        }

        let Some((reconciled_entries, reconciled_rollbacks)) =
            self.reconcile_all_recorded_legs(&rec, executor).await
        else {
            let msg = format!(
                "FAIL-CLOSED Crash WAL intent {} ({}): entry or rollback leg reconciliation unreachable/non-terminal; halting blind flatten and pausing strategy",
                rec.intent_id, rec.route_key
            );
            return self
                .fail_closed_manual_report(rec, Decimal::ZERO, None, msg)
                .await;
        };

        let net_entries =
            self.compute_net_entry_exposures(&reconciled_entries, &reconciled_rollbacks);
        if net_entries
            .iter()
            .all(|(_, _, net_q)| *net_q <= RESIDUAL_DELTA_EPSILON)
        {
            let msg = format!(
                "Crash WAL intent {} ({}) reconciled zero net exposure across {} legs ({} rollbacks applied) -> clean archive",
                rec.intent_id,
                rec.route_key,
                net_entries.len(),
                reconciled_rollbacks.len()
            );
            return self
                .clean_archived_report(rec, Vec::new(), None, msg)
                .await;
        }

        let expected_legs = rec.resolved_expected_legs_count();
        if expected_legs == 1 && net_entries.len() == 1 {
            let (ref req0, ref prog0, net0) = net_entries[0];
            let recovered = vec![RecoveredConfirmedLeg {
                request: req0.clone(),
                net_filled_qty: net0,
                avg_fill_price: prog0.avg_fill_price,
            }];
            let msg = format!(
                "Crash WAL single-leg directional intent {} ({}) confirmed filled={} -> rehydrating position & archiving",
                rec.intent_id, rec.route_key, net0
            );
            return self
                .clean_archived_report(rec, recovered, None, msg)
                .await;
        }

        let is_same_base_opposite_dual_hedge = expected_legs == 2
            && net_entries.len() == 2
            && net_entries[0].0.side != net_entries[1].0.side
            && split_symbol(&net_entries[0].0.symbol).map(|(b, _)| b.to_ascii_uppercase())
                == split_symbol(&net_entries[1].0.symbol).map(|(b, _)| b.to_ascii_uppercase());

        if is_same_base_opposite_dual_hedge {
            return self
                .neutralize_same_base_dual_leg(rec, &net_entries, executor)
                .await;
        }

        if rec.strategy == StrategyKind::Triangular
            && expected_legs == 3
            && net_entries.len() == 3
            && net_entries
                .iter()
                .all(|(_, _, q)| *q > RESIDUAL_DELTA_EPSILON)
        {
            let msg = format!(
                "Crash WAL 3-leg triangular intent {} ({}) confirmed all 3 hops terminal -> clean archive",
                rec.intent_id, rec.route_key
            );
            return self
                .clean_archived_report(rec, Vec::new(), None, msg)
                .await;
        }

        self.neutralize_heterogeneous_legs(rec, &net_entries, executor)
            .await
    }

    async fn reconcile_all_recorded_legs(
        &self,
        rec: &InFlightDualLegWalRecord,
        executor: &dyn ExchangeExecutor,
    ) -> Option<(
        Vec<(OrderRequest, MakerOrderProgress)>,
        Vec<(OrderRequest, MakerOrderProgress)>,
    )> {
        let wal_updated_ms = rec.updated_at_ms.max(rec.dispatched_at_ms);
        let mut entry_legs = Vec::with_capacity(rec.legs.len());
        for leg_req in &rec.legs {
            let reconciled = self
                .reconcile_single_wal_leg(
                    executor,
                    leg_req,
                    rec.dispatched_at_ms,
                    wal_updated_ms,
                )
                .await?;
            entry_legs.push(reconciled);
        }
        let mut rollback_legs = Vec::with_capacity(rec.rollback_legs.len());
        for rb_req in &rec.rollback_legs {
            let reconciled = self
                .reconcile_single_wal_leg(
                    executor,
                    rb_req,
                    rec.dispatched_at_ms,
                    wal_updated_ms,
                )
                .await?;
            rollback_legs.push(reconciled);
        }
        if let Some(ref hook) = *self.historical_probed_hook.read() {
            hook(rec, &entry_legs, &rollback_legs);
        }
        let entries = entry_legs
            .into_iter()
            .map(|l| (l.request, l.progress))
            .collect();
        let rollbacks = rollback_legs
            .into_iter()
            .map(|l| (l.request, l.progress))
            .collect();
        Some((entries, rollbacks))
    }

    /// 计算扣除已执行回滚单与现货买入手续费后的各开仓腿剩余真实净敞口数量。
    fn compute_net_entry_exposures(
        &self,
        reconciled_entries: &[(OrderRequest, MakerOrderProgress)],
        reconciled_rollbacks: &[(OrderRequest, MakerOrderProgress)],
    ) -> Vec<(OrderRequest, MakerOrderProgress, Decimal)> {
        let mut remaining_rollbacks: Vec<(OrderRequest, Decimal)> = reconciled_rollbacks
            .iter()
            .filter(|(_, p)| p.filled_qty > RESIDUAL_DELTA_EPSILON)
            .map(|(r, p)| (r.clone(), p.filled_qty))
            .collect();

        let mut net_entries = Vec::with_capacity(reconciled_entries.len());
        for (req, prog) in reconciled_entries {
            let mut post_fee_qty = self.post_fee_leg_exposure_qty(req, prog.filled_qty);
            for (rb_req, rb_rem) in &mut remaining_rollbacks {
                if *rb_rem <= RESIDUAL_DELTA_EPSILON {
                    continue;
                }
                let matches_leg = rb_req.exchange == req.exchange
                    && rb_req.symbol.eq_ignore_ascii_case(&req.symbol)
                    && rb_req.instrument == req.instrument
                    && rb_req.side == req.side.opposite();
                if matches_leg {
                    let offset = post_fee_qty.min(*rb_rem);
                    post_fee_qty = (post_fee_qty - offset).max(Decimal::ZERO);
                    *rb_rem = (*rb_rem - offset).max(Decimal::ZERO);
                }
            }
            net_entries.push((req.clone(), prog.clone(), post_fee_qty));
        }
        net_entries
    }

    fn post_fee_leg_exposure_qty(&self, req: &OrderRequest, filled_qty: Decimal) -> Decimal {
        if filled_qty <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        if req.instrument == InstrumentType::Spot && req.side == Side::Buy {
            let fee_rate = self
                .config_mgr
                .read()
                .as_ref()
                .map(|m| {
                    let cfg = m.get_arc();
                    if req.order_type == OrderType::PostOnly {
                        cfg.exchanges
                            .maker_fee_rate_for(req.exchange, &req.symbol, req.instrument)
                    } else {
                        cfg.exchanges
                            .taker_fee_rate_for(req.exchange, &req.symbol, req.instrument)
                    }
                })
                .unwrap_or(DEFAULT_SPOT_BUY_FEE_RATE)
                .max(Decimal::ZERO);
            return (filled_qty * (Decimal::ONE - fee_rate)).max(Decimal::ZERO);
        }
        filled_qty
    }

    fn quantize_flatten_qty(&self, req: &OrderRequest, raw_qty: Decimal) -> Decimal {
        if raw_qty <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        if let Some(ref cat) = *self.catalog.read() {
            if let Some(spec) = cat.get(req.exchange, &req.symbol, req.instrument) {
                return spec.floor_base_qty(raw_qty);
            }
        }
        arb_venues::execution::venues::quantize_down_to_step(raw_qty, dec!(0.00000001))
    }

    /// 构造指定方向与显式滑点领口（上限 `±150 bps` `IocLimit`）的恢复平仓/退场补平委托。
    #[allow(clippy::too_many_arguments)]
    fn build_directional_collar_request(
        &self,
        intent_id: Uuid,
        leg_idx: usize,
        attempt: usize,
        base_req: &OrderRequest,
        base_prog: &MakerOrderProgress,
        order_side: Side,
        target_qty: Decimal,
        collar_bps: Decimal,
    ) -> OrderRequest {
        let eff_collar_bps = collar_bps.clamp(dec!(5.0), WAL_FLATTEN_COLLAR_BPS);
        let ref_px = self
            .store
            .read()
            .as_ref()
            .and_then(|s| s.get_book(base_req.exchange, &base_req.symbol, base_req.instrument))
            .and_then(|b| match order_side {
                Side::Buy => b.best_ask().map(|l| l.price),
                Side::Sell => b.best_bid().map(|l| l.price),
            })
            .filter(|p| *p > Decimal::ZERO)
            .or_else(|| {
                (base_prog.avg_fill_price > Decimal::ZERO).then_some(base_prog.avg_fill_price)
            })
            .or_else(|| base_req.limit_price.filter(|p| *p > Decimal::ZERO));

        let (order_type, limit_price) = match ref_px {
            Some(px) => {
                let slip = eff_collar_bps / dec!(10000);
                let raw_limit = match order_side {
                    Side::Buy => px * (Decimal::ONE + slip),
                    Side::Sell => px * (Decimal::ONE - slip),
                };
                let dp = if px < dec!(0.01) { 10 } else { 6 };
                let quantized_px = self
                    .catalog
                    .read()
                    .as_ref()
                    .and_then(|cat| {
                        cat.get(base_req.exchange, &base_req.symbol, base_req.instrument)
                    })
                    .filter(|sp| sp.price_tick > Decimal::ZERO)
                    .map(|sp| match order_side {
                        Side::Buy => {
                            ((raw_limit / sp.price_tick).ceil() * sp.price_tick).normalize()
                        }
                        Side::Sell => {
                            ((raw_limit / sp.price_tick).floor() * sp.price_tick).normalize()
                        }
                    })
                    .unwrap_or_else(|| raw_limit.round_dp(dp).normalize());
                (OrderType::IocLimit, Some(quantized_px))
            }
            None => (OrderType::IocLimit, base_req.limit_price),
        };

        OrderRequest {
            client_order_id: Self::build_recovery_flatten_client_order_id(
                intent_id, leg_idx, attempt,
            ),
            exchange: base_req.exchange,
            symbol: base_req.symbol.clone(),
            instrument: base_req.instrument,
            side: order_side,
            order_type,
            quantity: target_qty,
            limit_price,
            decision_expected_price: ref_px,
            is_rollback: true,
            reduce_only: base_req.instrument == InstrumentType::Perp,
            effective_leverage: base_req.effective_leverage.max(Decimal::ONE),
        }
    }

    async fn neutralize_same_base_dual_leg(
        &self,
        rec: InFlightDualLegWalRecord,
        net_entries: &[(OrderRequest, MakerOrderProgress, Decimal)],
        executor: &dyn ExchangeExecutor,
    ) -> OrphanRecoveryReport {
        let fill0 = net_entries[0].2;
        let fill1 = net_entries[1].2;
        let residual_diff = (fill0 - fill1).abs();
        if residual_diff <= RESIDUAL_DELTA_EPSILON {
            let recovered = net_entries
                .iter()
                .map(|(r, p, q)| RecoveredConfirmedLeg {
                    request: r.clone(),
                    net_filled_qty: *q,
                    avg_fill_price: p.avg_fill_price,
                })
                .collect();
            let summary = format!(
                "Crash WAL intent {} ({}) reconciled balanced (net0={}, net1={}) -> rehydrating hedged position & archiving",
                rec.intent_id, rec.route_key, fill0, fill1
            );
            return self
                .clean_archived_report(rec, recovered, None, summary)
                .await;
        }

        let (over_idx, overfilled_req, overfilled_prog, mut rem_orphan_delta) = if fill0 > fill1 {
            (0usize, &net_entries[0].0, &net_entries[0].1, fill0 - fill1)
        } else {
            (1usize, &net_entries[1].0, &net_entries[1].1, fill1 - fill0)
        };
        if self.quantize_flatten_qty(overfilled_req, rem_orphan_delta) <= RESIDUAL_DELTA_EPSILON {
            let summary = format!(
                "Crash WAL intent {} ({}) residual {} below venue lot step -> clean archive",
                rec.intent_id, rec.route_key, rem_orphan_delta
            );
            return self
                .clean_archived_report(rec, Vec::new(), None, summary)
                .await;
        }

        let mut total_unwound = Decimal::ZERO;
        let mut recovery_dispatched_fills = Vec::new();
        let mut last_avg_px = Decimal::ZERO;
        let mut last_err = None;
        let base_attempt = rec.rollback_legs.len();

        for (round, &collar_bps) in WAL_STEPPED_COLLAR_SCHEDULE_BPS.iter().enumerate() {
            let target_qty = self.quantize_flatten_qty(overfilled_req, rem_orphan_delta);
            if target_qty <= RESIDUAL_DELTA_EPSILON {
                rem_orphan_delta = Decimal::ZERO;
                break;
            }
            let unwind_req = self.build_directional_collar_request(
                rec.intent_id,
                over_idx,
                base_attempt + round,
                overfilled_req,
                overfilled_prog,
                overfilled_req.side.opposite(),
                target_qty,
                collar_bps,
            );
            let sent_ms = Utc::now().timestamp_millis();
            if let Err(err) = self
                .record_rollback_before_dispatch_async(rec.intent_id, &unwind_req, sent_ms)
                .await
            {
                return self
                    .fail_closed_manual_report_with_fills(
                        rec,
                        total_unwound,
                        recovery_dispatched_fills,
                        None,
                        format!(
                            "Failed to persist recovery rollback leg into redb WAL before dispatch: {err}"
                        ),
                    )
                    .await;
            }

            let mut unwind_res = executor.execute_order(over_idx, unwind_req.clone()).await;
            if unwind_res.is_ambiguous() {
                let Some(reconciled) = self
                    .reconcile_new_recovery_order_leg(executor, &unwind_req, sent_ms)
                    .await
                else {
                    return self
                        .fail_closed_manual_report_with_fills(
                            rec,
                            total_unwound,
                            recovery_dispatched_fills,
                            None,
                            format!(
                                "FAIL-CLOSED: Entry orphan recovery flatten leg {} {} returned Ambiguous and reconciliation was unreachable ({:?})",
                                overfilled_req.exchange, overfilled_req.symbol, unwind_res.error
                            ),
                        )
                        .await;
                };
                unwind_res.filled_qty = reconciled.filled_qty;
                unwind_res.avg_fill_price = reconciled.avg_fill_price;
                unwind_res.success = reconciled.filled_qty > Decimal::ZERO;
                unwind_res.error = None;
                unwind_res.certainty = if reconciled.filled_qty > Decimal::ZERO {
                    OrderDeliveryCertainty::Confirmed
                } else {
                    OrderDeliveryCertainty::RejectedZeroExposure
                };
            }
            if unwind_res.filled_qty > Decimal::ZERO {
                total_unwound += unwind_res.filled_qty;
                rem_orphan_delta = (rem_orphan_delta - unwind_res.filled_qty).max(Decimal::ZERO);
                last_avg_px = unwind_res.avg_fill_price;
                recovery_dispatched_fills.push(RecoveredConfirmedLeg {
                    request: unwind_req,
                    net_filled_qty: unwind_res.filled_qty,
                    avg_fill_price: unwind_res.avg_fill_price,
                });
            }
            if unwind_res.error.is_some() {
                last_err = unwind_res.error;
            }
            if self.quantize_flatten_qty(overfilled_req, rem_orphan_delta) <= RESIDUAL_DELTA_EPSILON
            {
                rem_orphan_delta = Decimal::ZERO;
                break;
            }
        }

        if rem_orphan_delta <= RESIDUAL_DELTA_EPSILON {
            let matched_qty = fill0.min(fill1);
            let recovered = if matched_qty > RESIDUAL_DELTA_EPSILON {
                net_entries
                    .iter()
                    .map(|(r, p, _)| RecoveredConfirmedLeg {
                        request: r.clone(),
                        net_filled_qty: matched_qty,
                        avg_fill_price: p.avg_fill_price,
                    })
                    .collect()
            } else {
                Vec::new()
            };
            let summary = format!(
                "CRITICAL Crash-WAL Recovery: Orphaned leg on {} {} ({}) auto-flattened ({} {:?} @ {}) and strategy paused!",
                overfilled_req.exchange,
                overfilled_req.symbol,
                rec.route_key,
                total_unwound,
                overfilled_req.side.opposite(),
                last_avg_px
            );
            warn!("{}", summary);
            return self
                .finalize_report_and_persist(
                    rec,
                    RecoveryReportDraft {
                        final_phase: WalIntentPhase::OrphanFlattenedOnRecovery,
                        paused_instance: true,
                        critical_alert: true,
                        flattened_qty: total_unwound,
                        recovered_open_legs: recovered,
                        recovery_dispatched_fills,
                        exit_outcome: None,
                        summary,
                    },
                )
                .await;
        }

        let summary = format!(
            "CRITICAL Crash-WAL Recovery FAILED to fully flatten orphan {} {} (rem {}, unwound {}): {:?}; manual intervention required!",
            overfilled_req.exchange,
            overfilled_req.symbol,
            rem_orphan_delta,
            total_unwound,
            last_err
        );
        self.fail_closed_manual_report_with_fills(
            rec,
            total_unwound,
            recovery_dispatched_fills,
            None,
            summary,
        )
        .await
    }

    async fn neutralize_heterogeneous_legs(
        &self,
        rec: InFlightDualLegWalRecord,
        net_entries: &[(OrderRequest, MakerOrderProgress, Decimal)],
        executor: &dyn ExchangeExecutor,
    ) -> OrphanRecoveryReport {
        let mut total_flattened = Decimal::ZERO;
        let mut recovery_dispatched_fills = Vec::new();
        let mut all_ok = true;
        let mut details = Vec::new();
        let mut attempt_counter = rec.rollback_legs.len();

        for (idx, (leg_req, prog, net_qty)) in net_entries.iter().enumerate().rev() {
            let mut rem_leg = *net_qty;
            if self.quantize_flatten_qty(leg_req, rem_leg) <= RESIDUAL_DELTA_EPSILON {
                continue;
            }
            for &collar_bps in &WAL_STEPPED_COLLAR_SCHEDULE_BPS {
                let target_qty = self.quantize_flatten_qty(leg_req, rem_leg);
                if target_qty <= RESIDUAL_DELTA_EPSILON {
                    rem_leg = Decimal::ZERO;
                    break;
                }
                let unwind_req = self.build_directional_collar_request(
                    rec.intent_id,
                    idx,
                    attempt_counter,
                    leg_req,
                    prog,
                    leg_req.side.opposite(),
                    target_qty,
                    collar_bps,
                );
                attempt_counter += 1;
                let sent_ms = Utc::now().timestamp_millis();
                if let Err(err) = self
                    .record_rollback_before_dispatch_async(rec.intent_id, &unwind_req, sent_ms)
                    .await
                {
                    return self
                        .fail_closed_manual_report_with_fills(
                            rec,
                            total_flattened,
                            recovery_dispatched_fills,
                            None,
                            format!(
                                "Failed to persist heterogeneous recovery rollback leg into redb WAL: {err}"
                            ),
                        )
                        .await;
                }
                let mut res = executor.execute_order(idx, unwind_req.clone()).await;
                if res.is_ambiguous() {
                    let Some(reconciled) = self
                        .reconcile_new_recovery_order_leg(executor, &unwind_req, sent_ms)
                        .await
                    else {
                        return self
                            .fail_closed_manual_report_with_fills(
                                rec,
                                total_flattened,
                                recovery_dispatched_fills,
                                None,
                                format!(
                                    "FAIL-CLOSED: Heterogeneous Entry recovery flatten leg#{} {} {} returned Ambiguous and reconciliation was unreachable ({:?})",
                                    idx, leg_req.exchange, leg_req.symbol, res.error
                                ),
                            )
                            .await;
                    };
                    res.filled_qty = reconciled.filled_qty;
                    res.avg_fill_price = reconciled.avg_fill_price;
                    res.success = reconciled.filled_qty > Decimal::ZERO;
                    res.error = None;
                    res.certainty = if reconciled.filled_qty > Decimal::ZERO {
                        OrderDeliveryCertainty::Confirmed
                    } else {
                        OrderDeliveryCertainty::RejectedZeroExposure
                    };
                }
                let filled = res.filled_qty.max(Decimal::ZERO);
                if filled > Decimal::ZERO {
                    recovery_dispatched_fills.push(RecoveredConfirmedLeg {
                        request: unwind_req,
                        net_filled_qty: filled,
                        avg_fill_price: res.avg_fill_price,
                    });
                }
                total_flattened += filled;
                rem_leg = (rem_leg - filled).max(Decimal::ZERO);
                if self.quantize_flatten_qty(leg_req, rem_leg) <= RESIDUAL_DELTA_EPSILON {
                    rem_leg = Decimal::ZERO;
                    break;
                }
            }
            let leg_ok = rem_leg <= RESIDUAL_DELTA_EPSILON;
            if !leg_ok {
                all_ok = false;
            }
            details.push(format!(
                "leg#{} {} {} rem={} ok={}",
                idx, leg_req.exchange, leg_req.symbol, rem_leg, leg_ok
            ));
        }

        if all_ok {
            let summary = format!(
                "CRITICAL Crash-WAL Recovery: Multi-leg/maker-leg0/triangular orphan intent {} ({}) unwound ({})",
                rec.intent_id,
                rec.route_key,
                details.join(", ")
            );
            warn!("{}", summary);
            return self
                .finalize_report_and_persist(
                    rec,
                    RecoveryReportDraft {
                        final_phase: WalIntentPhase::OrphanFlattenedOnRecovery,
                        paused_instance: true,
                        critical_alert: true,
                        flattened_qty: total_flattened,
                        recovered_open_legs: Vec::new(),
                        recovery_dispatched_fills,
                        exit_outcome: None,
                        summary,
                    },
                )
                .await;
        }

        let summary = format!(
            "CRITICAL Crash-WAL Recovery incomplete on heterogeneous intent {} ({}): {}",
            rec.intent_id,
            rec.route_key,
            details.join(", ")
        );
        self.fail_closed_manual_report_with_fills(
            rec,
            total_flattened,
            recovery_dispatched_fills,
            None,
            summary,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::InstrumentSpec;
    use crate::types::{InstrumentType, LegExecutionResult, MakerOrderProgress};
    use async_trait::async_trait;

    struct MockCrashRecoveryExecutor {
        fills_by_cid: HashMap<String, Decimal>,
        unwinds_executed: Mutex<Vec<OrderRequest>>,
    }

    #[async_trait]
    impl ExchangeExecutor for MockCrashRecoveryExecutor {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            let qty = req.quantity;
            self.unwinds_executed.lock().push(req.clone());
            LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id,
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: qty,
                filled_qty: qty,
                avg_fill_price: dec!(95010),
                fee_usd: dec!(0.95),
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: req.is_rollback,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("unwind-ord-1".into()),
                error: None,
                latency_us: 150,
                execution_microstructure: None,
            }
        }

        async fn reconcile_ambiguous_order(
            &self,
            req: &OrderRequest,
            _sent_at_ms: i64,
        ) -> Option<MakerOrderProgress> {
            let filled = self
                .fills_by_cid
                .get(&req.client_order_id)
                .copied()
                .unwrap_or(Decimal::ZERO);
            Some(MakerOrderProgress {
                exchange_order_id: format!("ex-{}", req.client_order_id),
                filled_qty: filled,
                avg_fill_price: dec!(95000),
                is_terminal: true,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: Vec::new(),
                venue_updated_at_ms: None,
            })
        }
    }

    #[tokio::test]
    async fn redb_crash_wal_persists_across_disk_reopen_and_auto_flattens_orphaned_single_leg() {
        let tmp_dir = std::env::temp_dir().join(format!("arb_exec_wal_test_{}", Uuid::new_v4()));
        let _ = std::fs::create_dir_all(&tmp_dir);
        let wal_path = tmp_dir.join("worker_exec_wal.redb");
        let intent_id = Uuid::new_v4();

        {
            let wal_boot1 = ExecutionCrashWal::open(Some(&wal_path)).unwrap();
            let rec = InFlightDualLegWalRecord {
                intent_id,
                instance_id: Some("inst-spatial-btc-live".into()),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::PerpSpatialTaker,
                exit_plan: None,
                is_exit_intent: false,
                target_position_id: None,
                route_key: "spatial:binance->okx:BTC/USDT".into(),
                expected_legs_count: 2,
                scoped_accounts: BTreeMap::new(),
                legs: vec![
                    OrderRequest {
                        client_order_id: "cl-crash-leg0".into(),
                        exchange: ExchangeId::Binance,
                        symbol: "BTC/USDT".into(),
                        instrument: InstrumentType::Perp,
                        side: Side::Buy,
                        order_type: OrderType::IocLimit,
                        quantity: dec!(0.25),
                        limit_price: Some(dec!(95000)),
                        decision_expected_price: None,
                        is_rollback: false,
                        reduce_only: false,
                        effective_leverage: Decimal::ONE,
                    },
                    OrderRequest {
                        client_order_id: "cl-crash-leg1".into(),
                        exchange: ExchangeId::Okx,
                        symbol: "BTC/USDT".into(),
                        instrument: InstrumentType::Perp,
                        side: Side::Sell,
                        order_type: OrderType::IocLimit,
                        quantity: dec!(0.25),
                        limit_price: Some(dec!(95050)),
                        decision_expected_price: None,
                        is_rollback: false,
                        reduce_only: false,
                        effective_leverage: Decimal::ONE,
                    },
                ],
                rollback_legs: Vec::new(),
                dispatched_at_ms: 1_765_000_000_000,
                updated_at_ms: 1_765_000_000_000,
                phase: WalIntentPhase::DispatchedInFlight,
                recovery_note: None,
            };
            wal_boot1
                .record_intent_before_dispatch_async(&rec)
                .await
                .unwrap();
        }

        let wal_boot2 = ExecutionCrashWal::open(Some(&wal_path)).unwrap();
        assert_eq!(wal_boot2.list_inflight_intents().len(), 1);

        let mock_exec = MockCrashRecoveryExecutor {
            fills_by_cid: HashMap::from([
                ("cl-crash-leg0".into(), dec!(0.25)),
                ("cl-crash-leg1".into(), dec!(0.05)),
            ]),
            unwinds_executed: Mutex::new(Vec::new()),
        };
        let reports = wal_boot2.recover_orphaned_intents_on_boot(&mock_exec).await;
        assert_eq!(reports.len(), 1);
        let rep = &reports[0];
        assert_eq!(rep.final_phase, WalIntentPhase::OrphanFlattenedOnRecovery);
        assert!(rep.paused_instance);
        assert!(rep.critical_alert);
        assert_eq!(rep.flattened_qty, dec!(0.20));
        assert_eq!(rep.instance_id.as_deref(), Some("inst-spatial-btc-live"));

        let unwinds = mock_exec.unwinds_executed.lock();
        assert_eq!(unwinds.len(), 1);
        assert!(unwinds[0].client_order_id.starts_with("wflat"));
        assert!(unwinds[0].client_order_id.len() <= 32);
        assert!(unwinds[0]
            .client_order_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric()));
        assert_eq!(unwinds[0].exchange, ExchangeId::Binance);
        assert_eq!(unwinds[0].side, Side::Sell);
        assert_eq!(unwinds[0].order_type, OrderType::IocLimit);
        assert_eq!(unwinds[0].quantity, dec!(0.20));
        assert!(unwinds[0].is_rollback);
        assert!(wal_boot2.list_inflight_intents().is_empty());

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn maker_leg0_and_spot_buy_orphan_deducts_base_fee_and_never_skips_as_single_leg() {
        let wal = ExecutionCrashWal::new_in_memory();
        let cat = InstrumentCatalog::new();
        cat.upsert_spec(InstrumentSpec {
            exchange: ExchangeId::Okx,
            symbol: "ETH/USDT".into(),
            base_asset: "ETH".into(),
            quote_asset: "USDT".into(),
            instrument: InstrumentType::Spot,
            price_tick: dec!(0.01),
            qty_step: dec!(0.01),
            min_qty: dec!(0.01),
            min_notional_usd: dec!(5.0),
            contract_multiplier: Decimal::ONE,
            funding_interval_hours: 8,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        });
        wal.attach_catalog(cat);

        let rec = InFlightDualLegWalRecord {
            intent_id: Uuid::new_v4(),
            instance_id: Some("inst-maker-okx".into()),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::SpatialMakerTaker,
            exit_plan: None,
            is_exit_intent: false,
            target_position_id: None,
            route_key: "maker_taker:ETH/USDT:okx:binance".into(),
            expected_legs_count: 2,
            scoped_accounts: BTreeMap::new(),
            legs: vec![OrderRequest {
                client_order_id: "makerleg0".into(),
                exchange: ExchangeId::Okx,
                symbol: "ETH/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                order_type: OrderType::PostOnly,
                quantity: dec!(1.0),
                limit_price: Some(dec!(2000)),
                decision_expected_price: None,
                is_rollback: false,
                reduce_only: false,
                effective_leverage: Decimal::ONE,
            }],
            rollback_legs: Vec::new(),
            dispatched_at_ms: 1_765_000_000_000,
            updated_at_ms: 1_765_000_000_000,
            phase: WalIntentPhase::DispatchedInFlight,
            recovery_note: None,
        };
        wal.record_intent_before_dispatch_async(&rec).await.unwrap();

        let mock_exec = MockCrashRecoveryExecutor {
            fills_by_cid: HashMap::from([("makerleg0".into(), dec!(1.0))]),
            unwinds_executed: Mutex::new(Vec::new()),
        };
        let reports = wal.recover_orphaned_intents_on_boot(&mock_exec).await;
        assert_eq!(reports.len(), 1);
        assert_eq!(
            reports[0].final_phase,
            WalIntentPhase::OrphanFlattenedOnRecovery
        );
        assert!(reports[0].paused_instance);
        let unwinds = mock_exec.unwinds_executed.lock();
        assert_eq!(unwinds.len(), 1);
        assert_eq!(unwinds[0].quantity, dec!(0.99));
        assert!(unwinds[0]
            .client_order_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric()));
    }

    #[tokio::test]
    async fn crash_mid_rollback_reconciles_rollback_leg_and_prevents_double_flatten() {
        let wal = ExecutionCrashWal::new_in_memory();
        let intent_id = Uuid::new_v4();
        let rec = InFlightDualLegWalRecord {
            intent_id,
            instance_id: Some("inst-rb-safe".into()),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::PerpSpatialTaker,
            exit_plan: None,
            is_exit_intent: false,
            target_position_id: None,
            route_key: "spatial:binance->okx:BTC/USDT".into(),
            expected_legs_count: 2,
            scoped_accounts: BTreeMap::new(),
            legs: vec![
                OrderRequest {
                    client_order_id: "entryleg0".into(),
                    exchange: ExchangeId::Binance,
                    symbol: "BTC/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    order_type: OrderType::IocLimit,
                    quantity: dec!(0.50),
                    limit_price: Some(dec!(95000)),
                    decision_expected_price: None,
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: Decimal::ONE,
                },
                OrderRequest {
                    client_order_id: "entryleg1".into(),
                    exchange: ExchangeId::Okx,
                    symbol: "BTC/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    order_type: OrderType::IocLimit,
                    quantity: dec!(0.50),
                    limit_price: Some(dec!(95050)),
                    decision_expected_price: None,
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: Decimal::ONE,
                },
            ],
            rollback_legs: Vec::new(),
            dispatched_at_ms: 1_765_000_000_000,
            updated_at_ms: 1_765_000_000_000,
            phase: WalIntentPhase::DispatchedInFlight,
            recovery_note: None,
        };
        wal.record_intent_before_dispatch_async(&rec).await.unwrap();
        let rb_req = OrderRequest {
            client_order_id: "rbleg0already".into(),
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Sell,
            order_type: OrderType::IocLimit,
            quantity: dec!(0.50),
            limit_price: Some(dec!(93575)),
            decision_expected_price: None,
            is_rollback: true,
            reduce_only: true,
            effective_leverage: Decimal::ONE,
        };
        wal.record_rollback_before_dispatch_async(intent_id, &rb_req, 1_765_000_000_100)
            .await
            .unwrap();

        let mock_exec = MockCrashRecoveryExecutor {
            fills_by_cid: HashMap::from([
                ("entryleg0".into(), dec!(0.50)),
                ("entryleg1".into(), Decimal::ZERO),
                ("rbleg0already".into(), dec!(0.50)),
            ]),
            unwinds_executed: Mutex::new(Vec::new()),
        };
        let reports = wal.recover_orphaned_intents_on_boot(&mock_exec).await;
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].final_phase, WalIntentPhase::CompletedClean);
        assert!(
            mock_exec.unwinds_executed.lock().is_empty(),
            "Must NEVER double-flatten when persisted rollback leg already neutralized entry leg!"
        );
    }

    struct NetworkSplitCrashExecutor {
        leg0_prog: Option<MakerOrderProgress>,
        leg1_prog: Option<MakerOrderProgress>,
        unwinds_executed: Mutex<Vec<OrderRequest>>,
    }

    #[async_trait]
    impl ExchangeExecutor for NetworkSplitCrashExecutor {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            self.unwinds_executed.lock().push(req.clone());
            LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id,
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: req.quantity,
                avg_fill_price: dec!(2000),
                fee_usd: dec!(0.5),
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: req.is_rollback,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("flat-1".into()),
                error: None,
                latency_us: 100,
                execution_microstructure: None,
            }
        }

        async fn reconcile_ambiguous_order(
            &self,
            req: &OrderRequest,
            _sent_at_ms: i64,
        ) -> Option<MakerOrderProgress> {
            if req.client_order_id.contains("leg0") {
                self.leg0_prog.clone()
            } else {
                self.leg1_prog.clone()
            }
        }
    }

    #[tokio::test]
    async fn crash_wal_fails_closed_when_any_leg_reconciliation_returns_none() {
        let wal = ExecutionCrashWal::open(None).unwrap();
        let rec = InFlightDualLegWalRecord {
            intent_id: Uuid::new_v4(),
            instance_id: Some("inst-fail-closed".into()),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::PerpSpatialTaker,
            exit_plan: None,
            is_exit_intent: false,
            target_position_id: None,
            route_key: "spatial:binance->okx:ETH/USDT".into(),
            expected_legs_count: 2,
            scoped_accounts: BTreeMap::new(),
            legs: vec![
                OrderRequest {
                    client_order_id: "cl-fc-leg0".into(),
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    order_type: OrderType::IocLimit,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(2000)),
                    decision_expected_price: None,
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: Decimal::ONE,
                },
                OrderRequest {
                    client_order_id: "cl-fc-leg1".into(),
                    exchange: ExchangeId::Okx,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    order_type: OrderType::IocLimit,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(2005)),
                    decision_expected_price: None,
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: Decimal::ONE,
                },
            ],
            rollback_legs: Vec::new(),
            dispatched_at_ms: 1_765_000_000_000,
            updated_at_ms: 1_765_000_000_000,
            phase: WalIntentPhase::DispatchedInFlight,
            recovery_note: None,
        };
        wal.record_intent_before_dispatch_async(&rec).await.unwrap();

        let exec = NetworkSplitCrashExecutor {
            leg0_prog: Some(MakerOrderProgress {
                exchange_order_id: "bn-ok-1".into(),
                filled_qty: dec!(1.0),
                avg_fill_price: dec!(2000),
                is_terminal: true,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: Vec::new(),
                venue_updated_at_ms: None,
            }),
            leg1_prog: None,
            unwinds_executed: Mutex::new(Vec::new()),
        };
        let reports = wal.recover_orphaned_intents_on_boot(&exec).await;
        assert_eq!(reports.len(), 1);
        assert_eq!(
            reports[0].final_phase,
            WalIntentPhase::ManualInterventionRequired
        );
        assert!(exec.unwinds_executed.lock().is_empty());
    }

    #[test]
    fn kline_bar_cursor_persists_monotonically_across_redb_restart() {
        let dir = std::env::temp_dir().join(format!("arb_kline_cursor_{}", Uuid::new_v4()));
        let wal_path = dir.join("worker.redb");
        let key = "oms-kline-BTC_4h_sig1_138:binance:BTC/USDT:4h";
        {
            let wal = ExecutionCrashWal::open(Some(&wal_path)).expect("open wal");
            assert_eq!(wal.load_kline_bar_cursor(key), None);
            wal.save_kline_bar_cursor(key, 1_700_000_000_000).unwrap();
            wal.save_kline_bar_cursor(key, 1_699_999_000_000).unwrap();
            assert_eq!(wal.load_kline_bar_cursor(key), Some(1_700_000_000_000));
        }
        {
            let reopened = ExecutionCrashWal::open(Some(&wal_path)).expect("reopen wal");
            assert_eq!(reopened.load_kline_bar_cursor(key), Some(1_700_000_000_000));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 验证 Group-Commit WAL 高并发 32 个 Tokio 任务同时写入意图：零死锁、全部 `oneshot` 精确收到持久化确认且磁盘 100% 真实落盘。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn group_commit_wal_32_concurrent_tokio_tasks_persist_all_intents_without_deadlock() {
        let tmp_dir =
            std::env::temp_dir().join(format!("arb_group_commit_32_{}", Uuid::new_v4()));
        let wal_path = tmp_dir.join("group_commit.redb");
        let expected_ids: Vec<Uuid> = (0..32).map(|_| Uuid::new_v4()).collect();

        {
            let wal = ExecutionCrashWal::open(Some(&wal_path)).unwrap();
            let barrier = Arc::new(tokio::sync::Barrier::new(32));
            let mut handles = Vec::with_capacity(32);

            for (idx, &intent_id) in expected_ids.iter().enumerate() {
                let wal_clone = wal.clone();
                let bar_clone = Arc::clone(&barrier);
                handles.push(tokio::spawn(async move {
                    bar_clone.wait().await;
                    let rec = InFlightDualLegWalRecord {
                        intent_id,
                        instance_id: Some(format!("inst-gc-{idx}")),
                        strategy: StrategyKind::Spatial,
                        algorithm: AlgorithmId::PerpSpatialTaker,
                        exit_plan: None,
                        is_exit_intent: false,
                        target_position_id: None,
                        route_key: format!("spatial:gc:{idx}"),
                        expected_legs_count: 2,
                        scoped_accounts: BTreeMap::new(),
                        legs: vec![OrderRequest {
                            client_order_id: format!("gcleg0{idx:03}"),
                            exchange: ExchangeId::Binance,
                            symbol: "BTC/USDT".into(),
                            instrument: InstrumentType::Perp,
                            side: Side::Buy,
                            order_type: OrderType::IocLimit,
                            quantity: dec!(0.1),
                            limit_price: Some(dec!(95000)),
                            decision_expected_price: None,
                            is_rollback: false,
                            reduce_only: false,
                            effective_leverage: Decimal::ONE,
                        }],
                        rollback_legs: Vec::new(),
                        dispatched_at_ms: 1_765_000_000_000 + idx as i64,
                        updated_at_ms: 1_765_000_000_000 + idx as i64,
                        phase: WalIntentPhase::DispatchedInFlight,
                        recovery_note: None,
                    };
                    wal_clone
                        .record_intent_before_dispatch_async(&rec)
                        .await
                        .expect("group-commit oneshot ack must succeed");
                }));
            }

            for h in handles {
                h.await.expect("concurrent writer task panicked");
            }

            assert_eq!(wal.write_error_count(), 0);
            assert_eq!(wal.group_commit_op_count(), 32);
            assert!(
                wal.group_commit_batch_count() >= 1 && wal.group_commit_batch_count() <= 32,
                "batches={} must cover 32 ops",
                wal.group_commit_batch_count()
            );
            assert_eq!(wal.list_inflight_intents().len(), 32);
        }

        // 重新从磁盘打开验证全部 32 笔意图 100% 物理落盘零丢失
        let reopened = ExecutionCrashWal::open(Some(&wal_path)).unwrap();
        let loaded = reopened.list_inflight_intents();
        assert_eq!(loaded.len(), 32);
        for id in &expected_ids {
            assert!(
                loaded.iter().any(|r| r.intent_id == *id),
                "missing persisted intent {id} after reopen"
            );
        }
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    /// 验证 `Exit` 平仓 WAL 崩溃恢复状态机（审计项 2.5.1）：
    /// 1) 双腿平仓一腿已平（Binance Long 已卖出 1.0）、一腿未成交（OKX Short 0.0）崩溃重启 -> 沿退场方向补买平掉 OKX Short 并置 `Closed`（物理移出活跃表），绝不反向买回已平掉的 Binance Long！
    /// 2) 双腿平仓双腿均 `0` 成交崩溃重启 -> 持仓从 `Closing` 安全恢复回 `Open` 解除僵尸死锁！
    /// 3) 双腿平仓双腿均已在崩溃前平完 -> 零发单直接闭合 `Closed` 并从活跃表物理移除！
    #[tokio::test]
    async fn exit_wal_crash_recovery_completes_remaining_exit_leg_never_reopens_and_reverts_zero_fill_closing_to_open() {
        let tmp_dir = std::env::temp_dir().join(format!("arb_exit_wal_fsm_{}", Uuid::new_v4()));
        let wal_path = tmp_dir.join("exit_recovery.redb");

        let pos_asymmetric_id = Uuid::new_v4();
        let pos_zero_fill_id = Uuid::new_v4();
        let pos_both_filled_id = Uuid::new_v4();

        let make_closing_hedged = |id: Uuid, sym: &str| HedgedPosition {
            opening_strategy_ids: vec!["inst-funding-live".into()],
            scoped_accounts: BTreeMap::new(),
            id,
            exchange: ExchangeId::Binance,
            short_exchange: Some(ExchangeId::Okx),
            long_instrument: InstrumentType::Perp,
            position_archetype: "cross_perp_funding".into(),
            algorithm: AlgorithmId::CrossPerpFundingArb,
            exit_plan: None,
            target_exit_basis_bps: None,
            symbol: sym.into(),
            status: PositionStatus::Closing,
            base_qty: dec!(1.0),
            notional_usd: dec!(2000),
            entry_spot_price: dec!(2000),
            entry_perp_price: dec!(2004),
            entry_basis_bps: dec!(20),
            current_spot_price: dec!(2001),
            current_perp_price: dec!(2002),
            current_basis_bps: dec!(5),
            current_apr_pct: dec!(2.0),
            leverage: dec!(3.0),
            margin_ratio_pct: dec!(18.0),
            distance_to_liq_pct: dec!(30.0),
            adl_lights: 1,
            breakeven_days: dec!(1.0),
            funding_interval_hours: 8,
            unrealized_basis_pnl_usd: Decimal::ZERO,
            accrued_funding_usd: Decimal::ZERO,
            funding_settlements_count: 0,
            last_settled_funding_ts_by_venue: BTreeMap::new(),
            last_authoritative_cum_funding_usd: None,
            pending_exit_legs: Vec::new(),
            pending_exit_sent_at_ms: Some(1_765_000_000_000),
            total_fees_usd: dec!(1.2),
            net_pnl_usd: dec!(-1.2),
            pnl_attribution: arb_types::PnlAttributionBreakdown::default(),
            opened_at_ms: 1_764_990_000_000,
            closed_at_ms: None,
            close_reason: None,
        };

        let make_exit_wal_rec = |pos_id: Uuid, sym: &str, tag: &str| InFlightDualLegWalRecord {
            intent_id: pos_id,
            instance_id: Some("inst-funding-live".into()),
            strategy: StrategyKind::FundingRate,
            algorithm: AlgorithmId::CrossPerpFundingArb,
            exit_plan: None,
            is_exit_intent: true,
            target_position_id: Some(pos_id),
            route_key: format!("exit:cross_perp_funding:{sym}"),
            expected_legs_count: 2,
            scoped_accounts: BTreeMap::new(),
            legs: vec![
                OrderRequest {
                    client_order_id: format!("exitleg0{tag}"),
                    exchange: ExchangeId::Binance,
                    symbol: sym.into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell, // 平掉 Binance 多头
                    order_type: OrderType::IocLimit,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(1970)),
                    decision_expected_price: None,
                    is_rollback: false,
                    reduce_only: true,
                    effective_leverage: Decimal::ONE,
                },
                OrderRequest {
                    client_order_id: format!("exitleg1{tag}"),
                    exchange: ExchangeId::Okx,
                    symbol: sym.into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy, // 平掉 OKX 空头
                    order_type: OrderType::IocLimit,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(2030)),
                    decision_expected_price: None,
                    is_rollback: false,
                    reduce_only: true,
                    effective_leverage: Decimal::ONE,
                },
            ],
            rollback_legs: Vec::new(),
            dispatched_at_ms: 1_765_000_000_000,
            updated_at_ms: 1_765_000_000_000,
            phase: WalIntentPhase::DispatchedInFlight,
            recovery_note: None,
        };

        {
            let wal_boot1 = ExecutionCrashWal::open(Some(&wal_path)).unwrap();
            let hook = wal_boot1.position_persist_hook().unwrap();
            hook.upsert_position(&make_closing_hedged(pos_asymmetric_id, "ETH/USDT"))
                .unwrap();
            hook.upsert_position(&make_closing_hedged(pos_zero_fill_id, "SOL/USDT"))
                .unwrap();
            hook.upsert_position(&make_closing_hedged(pos_both_filled_id, "BTC/USDT"))
                .unwrap();

            wal_boot1
                .record_intent_before_dispatch_async(&make_exit_wal_rec(
                    pos_asymmetric_id,
                    "ETH/USDT",
                    "asym",
                ))
                .await
                .unwrap();
            wal_boot1
                .record_intent_before_dispatch_async(&make_exit_wal_rec(
                    pos_zero_fill_id,
                    "SOL/USDT",
                    "zero",
                ))
                .await
                .unwrap();
            wal_boot1
                .record_intent_before_dispatch_async(&make_exit_wal_rec(
                    pos_both_filled_id,
                    "BTC/USDT",
                    "full",
                ))
                .await
                .unwrap();
        }

        // 模拟崩溃后重启
        let wal_boot2 = ExecutionCrashWal::open(Some(&wal_path)).unwrap();
        let mgr_boot2 = PositionManager::new_in_memory();
        mgr_boot2.attach_persist_hook(wal_boot2.position_persist_hook().unwrap());
        mgr_boot2.attach_crash_wal(wal_boot2.clone());
        assert_eq!(mgr_boot2.all_positions().len(), 3);

        let mock_exec = MockCrashRecoveryExecutor {
            fills_by_cid: HashMap::from([
                // 场景 1 (ETH/USDT): Binance 多头已卖平 1.0，OKX 空头 0.0 未平
                ("exitleg0asym".into(), dec!(1.0)),
                ("exitleg1asym".into(), Decimal::ZERO),
                // 场景 2 (SOL/USDT): 双腿均 0 成交
                ("exitleg0zero".into(), Decimal::ZERO),
                ("exitleg1zero".into(), Decimal::ZERO),
                // 场景 3 (BTC/USDT): 双腿均已 1.0 平完
                ("exitleg0full".into(), dec!(1.0)),
                ("exitleg1full".into(), dec!(1.0)),
            ]),
            unwinds_executed: Mutex::new(Vec::new()),
        };

        let reports = wal_boot2.recover_orphaned_intents_on_boot(&mock_exec).await;
        assert_eq!(reports.len(), 3);
        wal_boot2.flush_group_commit_async().await.unwrap();

        // 仅应发出 1 笔补平单：在 OKX 沿退场方向 Buy 1.0 ETH/USDT (reduce_only=true) 平掉剩余空头！绝不允许在 Binance 反向买回已平掉的多头！
        let dispatched = mock_exec.unwinds_executed.lock().clone();
        assert_eq!(
            dispatched.len(),
            1,
            "Only the 1 unclosed exit leg on OKX should be dispatched, got: {dispatched:?}"
        );
        assert_eq!(dispatched[0].exchange, ExchangeId::Okx);
        assert_eq!(dispatched[0].symbol, "ETH/USDT");
        assert_eq!(dispatched[0].side, Side::Buy);
        assert_eq!(dispatched[0].quantity, dec!(1.0));
        assert!(dispatched[0].reduce_only);

        // 核验持仓状态：ETH 与 BTC 已闭合 Closed，SOL 已从 Closing 恢复为 Open（无死锁）！
        let mem_positions = mgr_boot2.all_positions();
        let eth_pos = mem_positions.iter().find(|p| p.id == pos_asymmetric_id).unwrap();
        let sol_pos = mem_positions.iter().find(|p| p.id == pos_zero_fill_id).unwrap();
        let btc_pos = mem_positions.iter().find(|p| p.id == pos_both_filled_id).unwrap();
        assert_eq!(eth_pos.status, PositionStatus::Closed);
        assert_eq!(btc_pos.status, PositionStatus::Closed);
        assert_eq!(
            sol_pos.status,
            PositionStatus::Open,
            "0-fill exit crash MUST revert Closing -> Open to eliminate zombie deadlock"
        );
        assert_eq!(mgr_boot2.open_count(), 1);

        // 物理存储核验：活跃表 HEDGED_POS_TABLE 仅剩 1 条活跃 SOL 仓位，2 条已平仓位已物理删除并迁入归档表！
        assert_eq!(wal_boot2.active_hedged_table_count().unwrap(), 1);
        assert_eq!(wal_boot2.load_closed_positions_archive(10).unwrap().len(), 2);
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    /// 验证活跃对冲仓表无损全量恢复（审计项 2.5.2）：
    /// 连续写入 250 笔 `Closed` 历史仓位（UUID 以 `0000...` 排在字典序最前）+ 5 笔排在字典序最末尾（`ffff...`）的 `Open` 活跃实仓后重启：
    /// 5 笔 `Open` 实仓 100% 全部恢复加载零丢失，且活跃表零 `Closed` 积压！
    #[tokio::test]
    async fn active_hedged_positions_table_evicts_250_closed_and_loads_100_percent_of_tail_uuid_open_positions() {
        let tmp_dir =
            std::env::temp_dir().join(format!("arb_pos_250_tail_uuid_{}", Uuid::new_v4()));
        let wal_path = tmp_dir.join("positions_250.redb");

        let tail_open_ids: Vec<Uuid> = (0..5u128)
            .map(|i| {
                Uuid::parse_str(&format!("ffffffff-ffff-4fff-8fff-fffffffffff{i}")).unwrap()
            })
            .collect();

        {
            let wal = ExecutionCrashWal::open(Some(&wal_path)).unwrap();
            let hook = wal.position_persist_hook().unwrap();

            // 写入 250 笔字典序最靠前 (00000000-...) 的 Closed 历史仓位
            for i in 0..250u32 {
                let closed_id =
                    Uuid::parse_str(&format!("00000000-0000-4000-8000-{i:012x}")).unwrap();
                let pos = HedgedPosition {
                    opening_strategy_ids: vec!["inst-hist".into()],
                    scoped_accounts: BTreeMap::new(),
                    id: closed_id,
                    exchange: ExchangeId::Binance,
                    short_exchange: Some(ExchangeId::Okx),
                    long_instrument: InstrumentType::Perp,
                    position_archetype: "cross_perp_funding".into(),
                    algorithm: AlgorithmId::CrossPerpFundingArb,
                    exit_plan: None,
                    target_exit_basis_bps: None,
                    symbol: format!("HIST{i}/USDT"),
                    status: PositionStatus::Closed,
                    base_qty: dec!(1.0),
                    notional_usd: dec!(100),
                    entry_spot_price: dec!(100),
                    entry_perp_price: dec!(100),
                    entry_basis_bps: Decimal::ZERO,
                    current_spot_price: dec!(100),
                    current_perp_price: dec!(100),
                    current_basis_bps: Decimal::ZERO,
                    current_apr_pct: Decimal::ZERO,
                    leverage: Decimal::ONE,
                    margin_ratio_pct: dec!(10),
                    distance_to_liq_pct: dec!(90),
                    adl_lights: 1,
                    breakeven_days: dec!(1),
                    funding_interval_hours: 8,
                    unrealized_basis_pnl_usd: Decimal::ZERO,
                    accrued_funding_usd: Decimal::ZERO,
                    funding_settlements_count: 0,
                    last_settled_funding_ts_by_venue: BTreeMap::new(),
                    last_authoritative_cum_funding_usd: None,
                    pending_exit_legs: Vec::new(),
                    pending_exit_sent_at_ms: None,
                    total_fees_usd: Decimal::ZERO,
                    net_pnl_usd: Decimal::ZERO,
                    pnl_attribution: arb_types::PnlAttributionBreakdown::default(),
                    opened_at_ms: 1_760_000_000_000 + i as i64,
                    closed_at_ms: Some(1_760_000_100_000 + i as i64),
                    close_reason: Some("historical_closed".into()),
                };
                hook.upsert_position(&pos).unwrap();
            }

            // 额外模拟旧版本遗留在磁盘 HEDGED_POS_TABLE 内的 220 条 Closed 脏记录（先写 Open 再模拟旧版未删表直接覆盖 JSON）：
            // 同时写入 5 笔字典序最末尾 (ffffffff-...) 的真实 Open 实仓
            for (idx, &open_id) in tail_open_ids.iter().enumerate() {
                let open_pos = HedgedPosition {
                    opening_strategy_ids: vec!["inst-live-tail".into()],
                    scoped_accounts: BTreeMap::new(),
                    id: open_id,
                    exchange: ExchangeId::Binance,
                    short_exchange: Some(ExchangeId::Hyperliquid),
                    long_instrument: InstrumentType::Perp,
                    position_archetype: "cross_perp_funding".into(),
                    algorithm: AlgorithmId::CrossPerpFundingArb,
                    exit_plan: None,
                    target_exit_basis_bps: None,
                    symbol: format!("LIVE{idx}/USDT"),
                    status: PositionStatus::Open,
                    base_qty: dec!(2.5),
                    notional_usd: dec!(5000),
                    entry_spot_price: dec!(2000),
                    entry_perp_price: dec!(2005),
                    entry_basis_bps: dec!(25),
                    current_spot_price: dec!(2000),
                    current_perp_price: dec!(2005),
                    current_basis_bps: dec!(25),
                    current_apr_pct: dec!(18),
                    leverage: dec!(3),
                    margin_ratio_pct: dec!(18),
                    distance_to_liq_pct: dec!(30),
                    adl_lights: 2,
                    breakeven_days: dec!(1),
                    funding_interval_hours: 8,
                    unrealized_basis_pnl_usd: Decimal::ZERO,
                    accrued_funding_usd: Decimal::ZERO,
                    funding_settlements_count: 0,
                    last_settled_funding_ts_by_venue: BTreeMap::new(),
                    last_authoritative_cum_funding_usd: None,
                    pending_exit_legs: Vec::new(),
                    pending_exit_sent_at_ms: None,
                    total_fees_usd: dec!(1.0),
                    net_pnl_usd: dec!(-1.0),
                    pnl_attribution: arb_types::PnlAttributionBreakdown::default(),
                    opened_at_ms: 1_765_000_000_000 + idx as i64,
                    closed_at_ms: None,
                    close_reason: None,
                };
                hook.upsert_position(&open_pos).unwrap();
            }
        }

        // 重启重新打开 redb 并挂载至 PositionManager：5 笔排在字典序最末尾的 Open 实仓必须 100% 全部恢复加载零丢失！
        let wal_reopened = ExecutionCrashWal::open(Some(&wal_path)).unwrap();
        assert_eq!(wal_reopened.active_hedged_table_count().unwrap(), 5);
        assert_eq!(
            wal_reopened.load_closed_positions_archive(300).unwrap().len(),
            250
        );

        let mgr_reopened = PositionManager::new_in_memory();
        mgr_reopened.attach_persist_hook(wal_reopened.position_persist_hook().unwrap());
        assert_eq!(mgr_reopened.open_count(), 5);
        let recovered_all = mgr_reopened.all_positions();
        assert_eq!(recovered_all.len(), 5);
        for expected_id in &tail_open_ids {
            assert!(
                recovered_all
                    .iter()
                    .any(|p| p.id == *expected_id && p.status == PositionStatus::Open),
                "Tail-UUID active Open position {expected_id} MUST be 100% loaded without 200-cap truncation!"
            );
        }

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    /// 验证：
    /// 1) 即使旧版磁盘文件在 `HEDGED_POS_TABLE` 内直接残留了 230 条 `Closed` 脏记录，启动恢复亦先过滤并物理迁入归档表，100% 无遗漏加载排在 UUID 末尾的 5 笔 `Open` 实仓；
    /// 2) `Exit` WAL 恢复遇到薄盘口未能 100% 平净未平腿（仅成交 `0.4 / 1.0`）时，自动将剩余 `0.6` 真实头寸更新至 `PositionStatus::Degraded` 持续纳管并激活局部只减仓冻结！
    #[tokio::test]
    async fn legacy_closed_rows_in_hedged_table_are_purged_and_thin_book_partial_exit_updates_to_degraded() {
        struct ThinBookExitRecoveryExecutor {
            remaining_liquidity: Mutex<Decimal>,
            orders_sent: Mutex<Vec<OrderRequest>>,
        }

        #[async_trait]
        impl ExchangeExecutor for ThinBookExitRecoveryExecutor {
            async fn execute_order(
                &self,
                leg_index: usize,
                req: OrderRequest,
            ) -> LegExecutionResult {
                self.orders_sent.lock().push(req.clone());
                let mut rem = self.remaining_liquidity.lock();
                let filled = (*rem).min(req.quantity).max(Decimal::ZERO);
                *rem = (*rem - filled).max(Decimal::ZERO);
                LegExecutionResult {
                    leg_index,
                    client_order_id: req.client_order_id,
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: filled,
                    avg_fill_price: dec!(2010),
                    fee_usd: dec!(0.2),
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: filled > Decimal::ZERO,
                    is_rollback: req.is_rollback,
                    certainty: if filled > Decimal::ZERO {
                        OrderDeliveryCertainty::Confirmed
                    } else {
                        OrderDeliveryCertainty::RejectedZeroExposure
                    },
                    exchange_order_id: Some("thin-exit-1".into()),
                    error: (filled <= Decimal::ZERO).then(|| "thin book".into()),
                    latency_us: 100,
                    execution_microstructure: None,
                }
            }

            async fn reconcile_ambiguous_order(
                &self,
                req: &OrderRequest,
                _sent_at_ms: i64,
            ) -> Option<MakerOrderProgress> {
                let filled = if req.client_order_id == "thinleg0" {
                    dec!(1.0)
                } else {
                    Decimal::ZERO
                };
                Some(MakerOrderProgress {
                    exchange_order_id: format!("ex-{}", req.client_order_id),
                    filled_qty: filled,
                    avg_fill_price: dec!(2000),
                    is_terminal: true,
                    reported_fee: None,
                    reported_fee_asset: None,
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: None,
                })
            }
        }

        let tmp_dir =
            std::env::temp_dir().join(format!("arb_legacy_closed_thin_exit_{}", Uuid::new_v4()));
        let _ = std::fs::create_dir_all(&tmp_dir);
        let wal_path = tmp_dir.join("legacy_worker.redb");
        let closing_pos_id =
            Uuid::parse_str("ffffffff-ffff-4fff-8fff-fffffffffff9").unwrap();

        // 直接用底层 redb::Database 模拟升级前旧版在 HEDGED_POS_TABLE 残留 230 条 Closed + 5 条末尾 Open + 1 条 Closing
        {
            let raw_db = Database::create(&wal_path).unwrap();
            let wtxn = raw_db.begin_write().unwrap();
            {
                let mut tbl = wtxn.open_table(HEDGED_POS_TABLE).unwrap();
                for i in 0..230u32 {
                    let cid =
                        Uuid::parse_str(&format!("00000000-0000-4000-8000-{i:012x}")).unwrap();
                    let p = HedgedPosition {
                        opening_strategy_ids: vec!["legacy".into()],
                        scoped_accounts: BTreeMap::new(),
                        id: cid,
                        exchange: ExchangeId::Binance,
                        short_exchange: Some(ExchangeId::Okx),
                        long_instrument: InstrumentType::Perp,
                        position_archetype: "cross_perp_funding".into(),
                        algorithm: AlgorithmId::CrossPerpFundingArb,
                        exit_plan: None,
                        target_exit_basis_bps: None,
                        symbol: format!("LEG{i}/USDT"),
                        status: PositionStatus::Closed,
                        base_qty: dec!(1.0),
                        notional_usd: dec!(100),
                        entry_spot_price: dec!(100),
                        entry_perp_price: dec!(100),
                        entry_basis_bps: Decimal::ZERO,
                        current_spot_price: dec!(100),
                        current_perp_price: dec!(100),
                        current_basis_bps: Decimal::ZERO,
                        current_apr_pct: Decimal::ZERO,
                        leverage: Decimal::ONE,
                        margin_ratio_pct: dec!(10),
                        distance_to_liq_pct: dec!(90),
                        adl_lights: 1,
                        breakeven_days: dec!(1),
                        funding_interval_hours: 8,
                        unrealized_basis_pnl_usd: Decimal::ZERO,
                        accrued_funding_usd: Decimal::ZERO,
                        funding_settlements_count: 0,
                        last_settled_funding_ts_by_venue: BTreeMap::new(),
                        last_authoritative_cum_funding_usd: None,
                        pending_exit_legs: Vec::new(),
                        pending_exit_sent_at_ms: None,
                        total_fees_usd: Decimal::ZERO,
                        net_pnl_usd: Decimal::ZERO,
                        pnl_attribution: arb_types::PnlAttributionBreakdown::default(),
                        opened_at_ms: 1_760_000_000_000 + i as i64,
                        closed_at_ms: Some(1_760_000_050_000 + i as i64),
                        close_reason: Some("legacy_in_active_table".into()),
                    };
                    tbl.insert(cid.to_string().as_str(), serde_json::to_string(&p).unwrap().as_str())
                        .unwrap();
                }
                for k in 0..5u32 {
                    let oid =
                        Uuid::parse_str(&format!("ffffffff-ffff-4fff-8fff-fffffffffff{k}"))
                            .unwrap();
                    let mut p = serde_json::from_str::<HedgedPosition>(
                        tbl.get("00000000-0000-4000-8000-000000000000")
                            .unwrap()
                            .unwrap()
                            .value(),
                    )
                    .unwrap();
                    p.id = oid;
                    p.symbol = format!("TAIL{k}/USDT");
                    p.status = PositionStatus::Open;
                    p.closed_at_ms = None;
                    p.close_reason = None;
                    tbl.insert(oid.to_string().as_str(), serde_json::to_string(&p).unwrap().as_str())
                        .unwrap();
                }
                let mut closing_p = serde_json::from_str::<HedgedPosition>(
                    tbl.get("00000000-0000-4000-8000-000000000000")
                        .unwrap()
                        .unwrap()
                        .value(),
                )
                .unwrap();
                closing_p.id = closing_pos_id;
                closing_p.symbol = "ETH/USDT".into();
                closing_p.status = PositionStatus::Closing;
                closing_p.base_qty = dec!(1.0);
                closing_p.closed_at_ms = None;
                closing_p.close_reason = None;
                tbl.insert(
                    closing_pos_id.to_string().as_str(),
                    serde_json::to_string(&closing_p).unwrap().as_str(),
                )
                .unwrap();
            }
            wtxn.commit().unwrap();
        }

        let wal = ExecutionCrashWal::open(Some(&wal_path)).unwrap();
        let risk = crate::risk::RiskEngine::new(
            crate::config::SystemConfig::default().risk,
            crate::config::ExecutionMode::Paper,
        );
        let mgr = PositionManager::new_in_memory();
        mgr.attach_risk_engine(risk.clone());
        mgr.attach_persist_hook(wal.position_persist_hook().unwrap());
        mgr.attach_crash_wal(wal.clone());
        wal.flush_group_commit_async().await.unwrap();

        // 230 条旧版遗留 Closed 必须已被自动过滤并物理迁出 HEDGED_POS_TABLE，6 条活跃仓（5 Open + 1 Closing）100% 加载！
        assert_eq!(mgr.all_positions().len(), 6);
        assert_eq!(wal.active_hedged_table_count().unwrap(), 6);

        // 注入该 Closing 仓位的 Exit WAL：Binance 已卖平 1.0，OKX 0.0 未平，且恢复期薄盘口仅能平掉 0.4（残留 0.6）
        wal.record_intent_before_dispatch_async(&InFlightDualLegWalRecord {
            intent_id: closing_pos_id,
            instance_id: Some("inst-thin-exit".into()),
            strategy: StrategyKind::FundingRate,
            algorithm: AlgorithmId::CrossPerpFundingArb,
            exit_plan: None,
            is_exit_intent: true,
            target_position_id: Some(closing_pos_id),
            route_key: "exit:cross_perp_funding:ETH/USDT".into(),
            expected_legs_count: 2,
            scoped_accounts: BTreeMap::new(),
            legs: vec![
                OrderRequest {
                    client_order_id: "thinleg0".into(),
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    order_type: OrderType::IocLimit,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(1980)),
                    decision_expected_price: None,
                    is_rollback: false,
                    reduce_only: true,
                    effective_leverage: Decimal::ONE,
                },
                OrderRequest {
                    client_order_id: "thinleg1".into(),
                    exchange: ExchangeId::Okx,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    order_type: OrderType::IocLimit,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(2020)),
                    decision_expected_price: None,
                    is_rollback: false,
                    reduce_only: true,
                    effective_leverage: Decimal::ONE,
                },
            ],
            rollback_legs: Vec::new(),
            dispatched_at_ms: 1_765_000_000_000,
            updated_at_ms: 1_765_000_000_000,
            phase: WalIntentPhase::DispatchedInFlight,
            recovery_note: None,
        })
        .await
        .unwrap();

        let thin_exec = ThinBookExitRecoveryExecutor {
            remaining_liquidity: Mutex::new(dec!(0.4)),
            orders_sent: Mutex::new(Vec::new()),
        };
        let reps = wal.recover_orphaned_intents_on_boot(&thin_exec).await;
        assert_eq!(reps.len(), 1);
        let sent = thin_exec.orders_sent.lock();
        assert_eq!(sent.len(), 3, "must attempt all 3 stepped exit collars on OKX");
        assert!(sent.iter().all(|o| o.exchange == ExchangeId::Okx && o.side == Side::Buy));
        drop(sent);

        let closed_hedged_pos = mgr
            .all_positions()
            .into_iter()
            .find(|p| p.id == closing_pos_id)
            .unwrap();
        assert_eq!(
            closed_hedged_pos.status,
            PositionStatus::Closed,
            "Original HedgedPosition MUST be closed and archived once single-leg residual is converted to DirectionalLivePosition(Degraded)"
        );
        let dir_degraded = mgr
            .all_directional_positions()
            .into_iter()
            .find(|d| d.id == closing_pos_id)
            .expect("Single-leg residual MUST be registered as DirectionalLivePosition(Degraded) for escape channel management");
        assert_eq!(dir_degraded.status, PositionStatus::Degraded);
        assert_eq!(dir_degraded.exchange, ExchangeId::Okx);
        assert_eq!(dir_degraded.side, Side::Sell);
        assert_eq!(dir_degraded.base_qty, dec!(0.6));
        assert!(risk.is_scope_frozen_reduce_only(None, ExchangeId::Okx, "ETH/USDT"));
        assert!(
            !risk.is_scope_frozen_reduce_only(None, ExchangeId::Binance, "ETH/USDT"),
            "Already-flat Binance leg must NOT remain frozen in reduce-only"
        );

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn r3_historical_wal_recovery_uses_readonly_probe_order_progress_without_settling_portfolio()
    {
        use std::sync::atomic::AtomicUsize;

        struct ProbeVsReconcileCountingExecutor {
            probe_calls: AtomicUsize,
            settling_reconcile_calls: AtomicUsize,
        }

        #[async_trait]
        impl ExchangeExecutor for ProbeVsReconcileCountingExecutor {
            async fn execute_order(
                &self,
                leg_index: usize,
                req: OrderRequest,
            ) -> LegExecutionResult {
                LegExecutionResult {
                    leg_index,
                    client_order_id: req.client_order_id,
                    exchange: req.exchange,
                    account_id: None,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: req.quantity,
                    avg_fill_price: dec!(95_000),
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: req.is_rollback,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("flat-1".into()),
                    error: None,
                    latency_us: 50,
                    execution_microstructure: None,
                }
            }

            async fn reconcile_ambiguous_order(
                &self,
                _req: &OrderRequest,
                _sent_at_ms: i64,
            ) -> Option<MakerOrderProgress> {
                self.settling_reconcile_calls.fetch_add(1, Ordering::SeqCst);
                panic!("historical boot WAL recovery MUST call read-only probe_order_progress, NEVER settling reconcile_ambiguous_order!");
            }

            async fn probe_order_progress(
                &self,
                req: &OrderRequest,
                _sent_at_ms: i64,
            ) -> Option<MakerOrderProgress> {
                self.probe_calls.fetch_add(1, Ordering::SeqCst);
                Some(MakerOrderProgress {
                    exchange_order_id: format!("probe-{}", req.client_order_id),
                    filled_qty: req.quantity,
                    avg_fill_price: dec!(95_000),
                    is_terminal: true,
                    reported_fee: None,
                    reported_fee_asset: None,
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: None,
                })
            }
        }

        let wal = ExecutionCrashWal::new_in_memory();
        let rec = InFlightDualLegWalRecord {
            intent_id: Uuid::new_v4(),
            instance_id: Some("inst-perp-10x".into()),
            strategy: StrategyKind::Spatial,
            algorithm: crate::types::AlgorithmId::QuantOfiLeadLag,
            exit_plan: None,
            is_exit_intent: false,
            target_position_id: None,
            route_key: "quant_ofi:BTC/USDT:binance:long".into(),
            expected_legs_count: 1,
            scoped_accounts: BTreeMap::from([(ExchangeId::Binance, "bn-sub-01".into())]),
            legs: vec![OrderRequest {
                client_order_id: "crashed-10x-leg".into(),
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                order_type: OrderType::IocLimit,
                quantity: dec!(0.5),
                limit_price: Some(dec!(95_000)),
                decision_expected_price: None,
                is_rollback: false,
                reduce_only: false,
                effective_leverage: dec!(10),
            }],
            rollback_legs: Vec::new(),
            dispatched_at_ms: 1_765_000_000_000,
            updated_at_ms: 1_765_000_000_000,
            phase: WalIntentPhase::DispatchedInFlight,
            recovery_note: None,
        };
        wal.record_intent_before_dispatch_async(&rec).await.unwrap();

        let exec = ProbeVsReconcileCountingExecutor {
            probe_calls: AtomicUsize::new(0),
            settling_reconcile_calls: AtomicUsize::new(0),
        };
        let reps = wal.recover_orphaned_intents_on_boot(&exec).await;
        assert_eq!(reps.len(), 1);
        assert_eq!(exec.probe_calls.load(Ordering::SeqCst), 1);
        assert_eq!(exec.settling_reconcile_calls.load(Ordering::SeqCst), 0);
        assert_eq!(reps[0].recovered_open_legs.len(), 1);
        assert_eq!(reps[0].recovered_open_legs[0].request.effective_leverage, dec!(10));
    }
}
