//! 执行节点本地崩溃恢复预写日志（`ExecutionCrashWal`，基于纯 Rust `redb` ACID B+Tree）：
//! 在任何多腿套利委托或回滚配平委托发出网络报文前，先强制持久化 `DispatchedInFlight` 意图、`expected_legs_count`、`instance_id`、`rollback_legs` 与确定性 `client_order_id`；
//! 当节点进程遭遇 `kill -9`、OOM 或宿主机断电重启时，`recover_orphaned_intents_on_boot_with_vault` 自动凭 `client_order_id` 向各所对账（含已发出的回滚单去重扣减）：
//! - 若确认发生未配平孤儿头寸（含 Maker 首腿或三角首跳崩溃），立即扣除现货买单基础币手续费并按步长向下取整，以有界 `±150 bps` `IocLimit` 保护领口自动平仓、暂停出事策略并发出告警；
//! - 若确认单腿方向仓位或双腿生命周期对冲仓位已完整成交，自动产出 `recovered_open_legs` 供 `PositionManager` / `AccountPortfolio` 回灌重建持仓监控！

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use redb::{Database, ReadableTable, TableDefinition};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::catalog::InstrumentCatalog;
use crate::execution::live::CredentialVault;
use crate::execution::ExchangeExecutor;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::positions::{DirectionalLivePosition, HedgedPosition, PositionPersistHook};
use crate::types::{
    split_symbol, AlgorithmId, ExchangeId, ExitPlan, InstrumentType, MakerOrderProgress,
    OrderDeliveryCertainty, OrderRequest, OrderType, Side, StrategyKind,
};

const EXEC_WAL_TABLE: TableDefinition<&str, &str> = TableDefinition::new("arb_worker_exec_wal_v7");
const HEDGED_POS_TABLE: TableDefinition<&str, &str> =
    TableDefinition::new("arb_worker_hedged_pos_v7");
const DIR_POS_TABLE: TableDefinition<&str, &str> = TableDefinition::new("arb_worker_dir_pos_v7");
const KLINE_BAR_CURSOR_TABLE: TableDefinition<&str, i64> =
    TableDefinition::new("arb_worker_kline_cursor_v7");
const RESIDUAL_DELTA_EPSILON: Decimal = dec!(0.0000001);
/// 崩溃恢复紧急平仓限价保护领口（`±150 bps`），防止空盘口裸市价单无限滑点穿仓。
const WAL_FLATTEN_COLLAR_BPS: Decimal = dec!(150.0);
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
    /// 崩溃重启后检测到孤儿敞口，已自动执行有界限价对冲平仓并冻结该策略新开单。
    OrphanFlattenedOnRecovery,
    /// 崩溃重启后交易所对账或自动平仓仍失败，需人工介入核查。
    ManualInterventionRequired,
}

/// 单笔多腿（1 / 2 / 3 腿）执行意图及回滚委托在 `redb` 本地 WAL 中的完整持久化记录。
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
    /// 标识本条 WAL 是否为退场平仓意图（崩溃重启时用于核销目标持仓的 `Closing` 状态）。
    #[serde(default)]
    pub is_exit_intent: bool,
    /// 若为退场平仓 WAL，关联被平持仓 ID。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_position_id: Option<Uuid>,
    pub route_key: String,
    /// 本次交易机会计划总腿数（`1` / `2` / `3`），彻底封死 Maker 首腿或三角第 0 跳崩溃时因 `legs.len() == 1` 被误判为单腿策略漏平！
    #[serde(default)]
    pub expected_legs_count: usize,
    #[serde(default)]
    pub scoped_accounts: BTreeMap<ExchangeId, String>,
    pub legs: Vec<OrderRequest>,
    /// 运行期或恢复期任何回滚/配平单发出前预先落盘的委托列表，杜绝回滚途中崩溃重启引发双倍反向开裸仓！
    #[serde(default)]
    pub rollback_legs: Vec<OrderRequest>,
    pub dispatched_at_ms: i64,
    pub updated_at_ms: i64,
    pub phase: WalIntentPhase,
    pub recovery_note: Option<String>,
}

/// `InFlightDualLegWalRecord` 的统一标准别名（兼容 `WalExecutionRecord` 命名契约）。
pub type WalExecutionRecord = InFlightDualLegWalRecord;

impl InFlightDualLegWalRecord {
    /// 解析该意图的真实预期总腿数（若旧序列化夹具未显式填值且非单腿 `quant_` 路由，按至少 2 腿保守闭合判定）。
    pub fn resolved_expected_legs_count(&self) -> usize {
        if self.expected_legs_count > 0 {
            return self.expected_legs_count;
        }
        if self.strategy == StrategyKind::Triangular {
            return 3;
        }
        if self.legs.len() == 1 && self.route_key.starts_with("quant_") {
            return 1;
        }
        self.legs.len().max(2)
    }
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
    #[serde(default)]
    pub dispatched_at_ms: i64,
    pub route_key: String,
    pub expected_legs_count: usize,
    pub scoped_accounts: BTreeMap<ExchangeId, String>,
    pub final_phase: WalIntentPhase,
    pub paused_instance: bool,
    pub critical_alert: bool,
    pub flattened_qty: Decimal,
    pub recovered_open_legs: Vec<RecoveredConfirmedLeg>,
    pub summary: String,
}

/// 基于工作节点同一 `redb::Database` 实例的对冲与单腿方向性持仓持久化钩子（零额外数据库文件开销）。
pub struct RedbWorkerPositionHook {
    db: Arc<Database>,
}

impl PositionPersistHook for RedbWorkerPositionHook {
    fn load_positions(&self, limit: usize) -> Result<Vec<HedgedPosition>> {
        let read_txn = self.db.begin_read()?;
        let tbl = read_txn.open_table(HEDGED_POS_TABLE)?;
        let mut out = Vec::new();
        for item in tbl.iter()? {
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

    fn upsert_position(&self, pos: &HedgedPosition) -> Result<()> {
        let key = pos.id.to_string();
        let raw = serde_json::to_string(pos)?;
        let write_txn = self.db.begin_write()?;
        {
            let mut tbl = write_txn.open_table(HEDGED_POS_TABLE)?;
            tbl.insert(key.as_str(), raw.as_str())?;
        }
        write_txn.commit()?;
        Ok(())
    }

    fn load_directional_positions(&self) -> Result<Vec<DirectionalLivePosition>> {
        let read_txn = self.db.begin_read()?;
        let tbl = read_txn.open_table(DIR_POS_TABLE)?;
        let mut out = Vec::new();
        for item in tbl.iter()? {
            let (_, val) = item?;
            if let Ok(pos) = serde_json::from_str::<DirectionalLivePosition>(val.value()) {
                out.push(pos);
            }
        }
        Ok(out)
    }

    fn upsert_directional_position(&self, pos: &DirectionalLivePosition) -> Result<()> {
        let key = pos.id.to_string();
        let raw = serde_json::to_string(pos)?;
        let write_txn = self.db.begin_write()?;
        {
            let mut tbl = write_txn.open_table(DIR_POS_TABLE)?;
            tbl.insert(key.as_str(), raw.as_str())?;
        }
        write_txn.commit()?;
        Ok(())
    }

    fn remove_directional_position(&self, id: Uuid) -> Result<()> {
        let key = id.to_string();
        let write_txn = self.db.begin_write()?;
        {
            let mut tbl = write_txn.open_table(DIR_POS_TABLE)?;
            let _ = tbl.remove(key.as_str())?;
        }
        write_txn.commit()?;
        Ok(())
    }
}

/// 工作节点本地 `redb` 崩溃恢复执行 WAL（支持 ACID 磁盘落盘及单测内存故障注入）。
#[derive(Clone)]
pub struct ExecutionCrashWal {
    db: Option<Arc<Database>>,
    mem_mirror: Arc<Mutex<BTreeMap<String, InFlightDualLegWalRecord>>>,
    kline_cursor_mirror: Arc<Mutex<BTreeMap<String, i64>>>,
    catalog: Arc<RwLock<Option<InstrumentCatalog>>>,
    store: Arc<RwLock<Option<MarketStore>>>,
    config_mgr: Arc<RwLock<Option<ConfigManager>>>,
}

impl Default for ExecutionCrashWal {
    fn default() -> Self {
        Self::new_in_memory()
    }
}

impl ExecutionCrashWal {
    /// 创建纯内存 WAL（仅限离线轻量单测；`--mode live` 启动门禁严禁无磁盘路径运行）。
    pub fn new_in_memory() -> Self {
        Self {
            db: None,
            mem_mirror: Arc::new(Mutex::new(BTreeMap::new())),
            kline_cursor_mirror: Arc::new(Mutex::new(BTreeMap::new())),
            catalog: Arc::new(RwLock::new(None)),
            store: Arc::new(RwLock::new(None)),
            config_mgr: Arc::new(RwLock::new(None)),
        }
    }

    /// 打开或创建工作节点本地 `redb` 崩溃恢复数据库（同时初始化 WAL 表与本地持仓表），并装载全部历史未决条目。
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
        Ok(Self {
            db: Some(Arc::new(db)),
            mem_mirror: Arc::new(Mutex::new(hydrated)),
            kline_cursor_mirror: Arc::new(Mutex::new(hydrated_cursors)),
            catalog: Arc::new(RwLock::new(None)),
            store: Arc::new(RwLock::new(None)),
            config_mgr: Arc::new(RwLock::new(None)),
        })
    }

    /// 读取指定 K 线实盘游标键最近已持久化的已闭合 Bar 收盘时间戳（毫秒）。
    pub fn load_kline_bar_cursor(&self, cursor_key: &str) -> Option<i64> {
        self.kline_cursor_mirror.lock().get(cursor_key).copied()
    }

    /// 在发出任何 K 线实盘开/平仓委托前将已闭合 Bar 游标原子落盘至 `redb`，防止重启重复触发同一根 K 线信号。
    pub fn save_kline_bar_cursor(&self, cursor_key: &str, bar_close_ms: i64) -> Result<()> {
        if let Some(ref db) = self.db {
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(KLINE_BAR_CURSOR_TABLE)?;
                let next_val = tbl
                    .get(cursor_key)?
                    .map(|g| g.value().max(bar_close_ms))
                    .unwrap_or(bar_close_ms);
                tbl.insert(cursor_key, next_val)?;
            }
            write_txn.commit()?;
        }
        let mut mem = self.kline_cursor_mirror.lock();
        let entry = mem.entry(cursor_key.to_string()).or_insert(bar_close_ms);
        if bar_close_ms > *entry {
            *entry = bar_close_ms;
        }
        Ok(())
    }

    /// 判断当前 WAL 是否绑定了持久化磁盘 `redb` 实例。
    pub fn is_persistent(&self) -> bool {
        self.db.is_some()
    }

    /// 基于当前 `redb` 实例构造持仓持久化钩子，使对冲仓位与单腿方向性仓位跨进程重启零丢失。
    pub fn position_persist_hook(&self) -> Option<Arc<dyn PositionPersistHook>> {
        self.db
            .as_ref()
            .map(|db| Arc::new(RedbWorkerPositionHook { db: Arc::clone(db) }) as Arc<dyn PositionPersistHook>)
    }

    /// 挂载合约规格目录，用于孤儿现货买单扣费后按 `qty_step` / `price_tick` 精确向下取整。
    pub fn attach_catalog(&self, catalog: InstrumentCatalog) {
        *self.catalog.write() = Some(catalog);
    }

    /// 挂载实时行情库，用于崩溃恢复平仓单按最新 BBO 计算 `±150 bps` 有界限价保护领口。
    pub fn attach_market_store(&self, store: MarketStore) {
        *self.store.write() = Some(store);
    }

    /// 挂载运行时配置管理器，用于精确读取各所现货买单吃单/挂单手续费率。
    pub fn attach_config_manager(&self, config_mgr: ConfigManager) {
        *self.config_mgr.write() = Some(config_mgr);
    }

    /// 生成全平台（含 OKX 纯字母数字 `<= 32` 位硬规范）100% 兼容的崩溃恢复平仓单 `client_order_id`。
    pub fn build_recovery_flatten_client_order_id(
        intent_id: Uuid,
        leg_idx: usize,
        attempt: usize,
    ) -> String {
        let hex = intent_id.simple().to_string();
        let cid = format!("wflat{}{}{}", leg_idx % 10, attempt % 10, &hex[..20]);
        debug_assert!(cid.len() <= 32 && cid.chars().all(|c| c.is_ascii_alphanumeric()));
        cid
    }

    /// 在网络发单前强制同步刷盘登记 `DispatchedInFlight` 意图；写盘失败必须向上返回 `Err` 触发 Fail-Closed 阻断发单！
    pub fn record_intent_before_dispatch(&self, record: &InFlightDualLegWalRecord) -> Result<()> {
        let key = record.intent_id.to_string();
        let raw_json = serde_json::to_string(record)?;
        if let Some(ref db) = self.db {
            self.write_raw_entry_to_db(db, &key, &raw_json)?;
        }
        self.mem_mirror.lock().insert(key, record.clone());
        Ok(())
    }

    /// 在任何回滚单或残差配平单发出前预先将其追加持久化至 `rollback_legs`，彻底封死回滚途中崩溃导致重启双倍平仓反手开裸仓！
    pub fn record_rollback_before_dispatch(
        &self,
        intent_id: Uuid,
        rollback_req: &OrderRequest,
        now_ms: i64,
    ) -> Result<()> {
        let key = intent_id.to_string();
        let updated_opt = {
            let g = self.mem_mirror.lock();
            g.get(&key).cloned()
        };
        let Some(mut rec) = updated_opt else {
            return Ok(());
        };
        if !rec
            .rollback_legs
            .iter()
            .any(|r| r.client_order_id == rollback_req.client_order_id)
        {
            rec.rollback_legs.push(rollback_req.clone());
            rec.updated_at_ms = now_ms;
            let raw_json = serde_json::to_string(&rec)?;
            if let Some(ref db) = self.db {
                self.write_raw_entry_to_db(db, &key, &raw_json)?;
            }
            self.mem_mirror.lock().insert(key, rec);
        }
        Ok(())
    }

    fn write_raw_entry_to_db(&self, db: &Arc<Database>, key: &str, raw_json: &str) -> Result<()> {
        let commit_fn = || -> Result<()> {
            let write_txn = db.begin_write()?;
            {
                let mut tbl = write_txn.open_table(EXEC_WAL_TABLE)?;
                tbl.insert(key, raw_json)?;
            }
            write_txn.commit()?;
            Ok(())
        };
        if tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
        {
            tokio::task::block_in_place(commit_fn)
        } else {
            commit_fn()
        }
    }

    /// 多腿正常收敛完成后将已落盘意图原子归档（从活跃未决表中移除，防止 WAL 文件无限膨胀）。
    pub fn mark_intent_completed_clean(&self, intent_id: Uuid) -> Result<()> {
        let key = intent_id.to_string();
        if let Some(ref db) = self.db {
            let remove_fn = || -> Result<()> {
                let write_txn = db.begin_write()?;
                {
                    let mut tbl = write_txn.open_table(EXEC_WAL_TABLE)?;
                    let _ = tbl.remove(key.as_str())?;
                }
                write_txn.commit()?;
                Ok(())
            };
            if tokio::runtime::Handle::try_current()
                .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
            {
                tokio::task::block_in_place(remove_fn)?;
            } else {
                remove_fn()?;
            }
        }
        self.mem_mirror.lock().remove(&key);
        Ok(())
    }

    fn persist_recovery_outcome(
        &self,
        mut rec: InFlightDualLegWalRecord,
        phase: WalIntentPhase,
        note: String,
    ) -> Result<()> {
        rec.phase = phase;
        rec.updated_at_ms = Utc::now().timestamp_millis();
        rec.recovery_note = Some(note);
        if phase == WalIntentPhase::CompletedClean {
            return self.mark_intent_completed_clean(rec.intent_id);
        }
        let key = rec.intent_id.to_string();
        let raw_json = serde_json::to_string(&rec)?;
        if let Some(ref db) = self.db {
            self.write_raw_entry_to_db(db, &key, &raw_json)?;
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

    /// 进程冷启动崩溃自愈引擎（绑定 `CredentialVault` 还原策略租约子账户上下文，严格悲观故障闭合 Fail-Closed）。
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
            "Detected incomplete in-flight intents in redb Crash WAL; starting Fail-Closed client_order_id reconciliation"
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
        final_phase: WalIntentPhase,
        paused_instance: bool,
        critical_alert: bool,
        flattened_qty: Decimal,
        recovered_open_legs: Vec<RecoveredConfirmedLeg>,
        summary: String,
    ) -> OrphanRecoveryReport {
        OrphanRecoveryReport {
            intent_id: rec.intent_id,
            instance_id: rec.instance_id.clone(),
            strategy: rec.strategy,
            algorithm: rec.algorithm,
            exit_plan: rec.exit_plan.clone(),
            is_exit_intent: rec.is_exit_intent,
            target_position_id: rec.target_position_id,
            dispatched_at_ms: rec.dispatched_at_ms,
            route_key: rec.route_key.clone(),
            expected_legs_count: rec.resolved_expected_legs_count(),
            scoped_accounts: rec.scoped_accounts.clone(),
            final_phase,
            paused_instance,
            critical_alert,
            flattened_qty,
            recovered_open_legs,
            summary,
        }
    }

    fn fail_closed_manual_report(
        &self,
        rec: InFlightDualLegWalRecord,
        flattened_qty: Decimal,
        summary: String,
    ) -> OrphanRecoveryReport {
        error!("{}", summary);
        let report = Self::build_report(
            &rec,
            WalIntentPhase::ManualInterventionRequired,
            true,
            true,
            flattened_qty,
            Vec::new(),
            summary.clone(),
        );
        let _ = self.persist_recovery_outcome(rec, WalIntentPhase::ManualInterventionRequired, summary);
        report
    }

    fn clean_archived_report(
        &self,
        rec: InFlightDualLegWalRecord,
        recovered_open_legs: Vec<RecoveredConfirmedLeg>,
        summary: String,
    ) -> OrphanRecoveryReport {
        info!("{}", summary);
        let report = Self::build_report(
            &rec,
            WalIntentPhase::CompletedClean,
            false,
            false,
            Decimal::ZERO,
            recovered_open_legs,
            summary.clone(),
        );
        let _ = self.persist_recovery_outcome(rec, WalIntentPhase::CompletedClean, summary);
        report
    }

    async fn reconcile_single_wal_leg(
        executor: &dyn ExchangeExecutor,
        leg_req: &OrderRequest,
        dispatched_at_ms: i64,
    ) -> Option<MakerOrderProgress> {
        let mut prog = executor
            .reconcile_ambiguous_order(leg_req, dispatched_at_ms)
            .await?;
        if !prog.is_terminal {
            if let Some(canceled) = executor
                .cancel_maker_order(leg_req, &prog.exchange_order_id)
                .await
            {
                if canceled.is_terminal {
                    return Some(canceled);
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

    /// 计算扣除已执行回滚单与现货买入手续费后的各腿剩余真实净敞口数量。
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
                        cfg.exchanges.maker_fee_rate_for(req.exchange, &req.symbol, req.instrument)
                    } else {
                        cfg.exchanges.taker_fee_rate_for(req.exchange, &req.symbol, req.instrument)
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

    /// 构造有界滑点保护（`±150 bps` `IocLimit`）与 OKX 兼容纯字母数字单号的恢复平仓请求。
    fn build_bounded_flatten_request(
        &self,
        intent_id: Uuid,
        leg_idx: usize,
        attempt: usize,
        entry_req: &OrderRequest,
        entry_prog: &MakerOrderProgress,
        target_qty: Decimal,
    ) -> OrderRequest {
        let unwind_side = entry_req.side.opposite();
        let ref_px = self
            .store
            .read()
            .as_ref()
            .and_then(|s| s.get_book(entry_req.exchange, &entry_req.symbol, entry_req.instrument))
            .and_then(|b| match unwind_side {
                Side::Buy => b.best_ask().map(|l| l.price),
                Side::Sell => b.best_bid().map(|l| l.price),
            })
            .filter(|p| *p > Decimal::ZERO)
            .or_else(|| (entry_prog.avg_fill_price > Decimal::ZERO).then_some(entry_prog.avg_fill_price))
            .or_else(|| entry_req.limit_price.filter(|p| *p > Decimal::ZERO));

        let (order_type, limit_price) = match ref_px {
            Some(px) => {
                let slip = WAL_FLATTEN_COLLAR_BPS / dec!(10000);
                let raw_limit = match unwind_side {
                    Side::Buy => px * (Decimal::ONE + slip),
                    Side::Sell => px * (Decimal::ONE - slip),
                };
                let dp = if px < dec!(0.01) { 10 } else { 6 };
                let quantized_px = self
                    .catalog
                    .read()
                    .as_ref()
                    .and_then(|cat| cat.get(entry_req.exchange, &entry_req.symbol, entry_req.instrument))
                    .filter(|sp| sp.price_tick > Decimal::ZERO)
                    .map(|sp| match unwind_side {
                        Side::Buy => ((raw_limit / sp.price_tick).ceil() * sp.price_tick).normalize(),
                        Side::Sell => ((raw_limit / sp.price_tick).floor() * sp.price_tick).normalize(),
                    })
                    .unwrap_or_else(|| raw_limit.round_dp(dp).normalize());
                (OrderType::IocLimit, Some(quantized_px))
            }
            None => (OrderType::IocLimit, entry_req.limit_price),
        };

        OrderRequest {
            client_order_id: Self::build_recovery_flatten_client_order_id(
                intent_id, leg_idx, attempt,
            ),
            exchange: entry_req.exchange,
            symbol: entry_req.symbol.clone(),
            instrument: entry_req.instrument,
            side: unwind_side,
            order_type,
            quantity: target_qty,
            limit_price,
            decision_expected_price: ref_px,
            is_rollback: true,
            reduce_only: entry_req.instrument == InstrumentType::Perp,
        }
    }

    async fn reconcile_and_neutralize_single_intent(
        &self,
        rec: InFlightDualLegWalRecord,
        executor: &dyn ExchangeExecutor,
    ) -> OrphanRecoveryReport {
        if rec.legs.is_empty() {
            let msg = format!(
                "Crash WAL intent {} contained zero dispatched legs -> clean archive",
                rec.intent_id
            );
            return self.clean_archived_report(rec, Vec::new(), msg);
        }

        let Some((reconciled_entries, reconciled_rollbacks)) =
            self.reconcile_all_recorded_legs(&rec, executor).await
        else {
            let msg = format!(
                "FAIL-CLOSED Crash WAL intent {} ({}): entry or rollback leg reconciliation unreachable/non-terminal; halting blind flatten and pausing strategy",
                rec.intent_id, rec.route_key
            );
            return self.fail_closed_manual_report(rec, Decimal::ZERO, msg);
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
            return self.clean_archived_report(rec, Vec::new(), msg);
        }

        let expected_legs = rec.resolved_expected_legs_count();
        // 严格按 `expected_legs_count == 1` 判定单腿方向策略，彻底封死 Maker 首腿或三角第 0 跳（`expected_legs == 2/3` 但 `legs.len() == 1`）漏平！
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
            return self.clean_archived_report(rec, recovered, msg);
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
            return self.clean_archived_report(rec, Vec::new(), msg);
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
        let mut entries = Vec::with_capacity(rec.legs.len());
        for leg_req in &rec.legs {
            let prog =
                Self::reconcile_single_wal_leg(executor, leg_req, rec.dispatched_at_ms).await?;
            entries.push((leg_req.clone(), prog));
        }
        let mut rollbacks = Vec::with_capacity(rec.rollback_legs.len());
        for rb_req in &rec.rollback_legs {
            let prog =
                Self::reconcile_single_wal_leg(executor, rb_req, rec.dispatched_at_ms).await?;
            rollbacks.push((rb_req.clone(), prog));
        }
        Some((entries, rollbacks))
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
            return self.clean_archived_report(rec, recovered, summary);
        }

        let (over_idx, overfilled_req, overfilled_prog, orphan_delta) = if fill0 > fill1 {
            (0usize, &net_entries[0].0, &net_entries[0].1, fill0 - fill1)
        } else {
            (1usize, &net_entries[1].0, &net_entries[1].1, fill1 - fill0)
        };
        let target_qty = self.quantize_flatten_qty(overfilled_req, orphan_delta);
        if target_qty <= RESIDUAL_DELTA_EPSILON {
            let summary = format!(
                "Crash WAL intent {} ({}) residual {} below venue lot step -> clean archive",
                rec.intent_id, rec.route_key, orphan_delta
            );
            return self.clean_archived_report(rec, Vec::new(), summary);
        }

        let attempt = rec.rollback_legs.len();
        let unwind_req = self.build_bounded_flatten_request(
            rec.intent_id,
            over_idx,
            attempt,
            overfilled_req,
            overfilled_prog,
            target_qty,
        );
        if let Err(err) =
            self.record_rollback_before_dispatch(rec.intent_id, &unwind_req, Utc::now().timestamp_millis())
        {
            return self.fail_closed_manual_report(
                rec,
                Decimal::ZERO,
                format!("Failed to persist recovery rollback leg into redb WAL before dispatch: {err}"),
            );
        }

        let unwind_res = executor.execute_order(over_idx, unwind_req).await;
        let unwind_ok = unwind_res.success
            && unwind_res.certainty == OrderDeliveryCertainty::Confirmed
            && (unwind_res.filled_qty + RESIDUAL_DELTA_EPSILON >= target_qty);

        if unwind_ok {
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
                unwind_res.filled_qty,
                overfilled_req.side.opposite(),
                unwind_res.avg_fill_price
            );
            warn!("{}", summary);
            let report = Self::build_report(
                &rec,
                WalIntentPhase::OrphanFlattenedOnRecovery,
                true,
                true,
                unwind_res.filled_qty,
                recovered,
                summary.clone(),
            );
            let _ = self.persist_recovery_outcome(rec, WalIntentPhase::OrphanFlattenedOnRecovery, summary);
            return report;
        }

        let summary = format!(
            "CRITICAL Crash-WAL Recovery FAILED to fully flatten orphan {} {} (needed {}, filled {}): {:?}; manual intervention required!",
            overfilled_req.exchange,
            overfilled_req.symbol,
            target_qty,
            unwind_res.filled_qty,
            unwind_res.error
        );
        self.fail_closed_manual_report(rec, unwind_res.filled_qty, summary)
    }

    async fn neutralize_heterogeneous_legs(
        &self,
        rec: InFlightDualLegWalRecord,
        net_entries: &[(OrderRequest, MakerOrderProgress, Decimal)],
        executor: &dyn ExchangeExecutor,
    ) -> OrphanRecoveryReport {
        let mut total_flattened = Decimal::ZERO;
        let mut all_ok = true;
        let mut details = Vec::new();
        let base_attempt = rec.rollback_legs.len();

        for (idx, (leg_req, prog, net_qty)) in net_entries.iter().enumerate().rev() {
            if *net_qty <= RESIDUAL_DELTA_EPSILON {
                continue;
            }
            let target_qty = self.quantize_flatten_qty(leg_req, *net_qty);
            if target_qty <= RESIDUAL_DELTA_EPSILON {
                continue;
            }
            let unwind_req = self.build_bounded_flatten_request(
                rec.intent_id,
                idx,
                base_attempt + idx,
                leg_req,
                prog,
                target_qty,
            );
            if let Err(err) = self.record_rollback_before_dispatch(
                rec.intent_id,
                &unwind_req,
                Utc::now().timestamp_millis(),
            ) {
                return self.fail_closed_manual_report(
                    rec,
                    total_flattened,
                    format!("Failed to persist heterogeneous recovery rollback leg into redb WAL: {err}"),
                );
            }
            let res = executor.execute_order(idx, unwind_req).await;
            total_flattened += res.filled_qty;
            let leg_ok = res.success
                && res.certainty == OrderDeliveryCertainty::Confirmed
                && (res.filled_qty + RESIDUAL_DELTA_EPSILON >= target_qty);
            if !leg_ok {
                all_ok = false;
            }
            details.push(format!(
                "leg#{} {} {} filled={}/{} ok={}",
                idx, leg_req.exchange, leg_req.symbol, res.filled_qty, target_qty, leg_ok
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
            let report = Self::build_report(
                &rec,
                WalIntentPhase::OrphanFlattenedOnRecovery,
                true,
                true,
                total_flattened,
                Vec::new(),
                summary.clone(),
            );
            let _ = self.persist_recovery_outcome(rec, WalIntentPhase::OrphanFlattenedOnRecovery, summary);
            return report;
        }

        let summary = format!(
            "CRITICAL Crash-WAL Recovery incomplete on heterogeneous intent {} ({}): {}",
            rec.intent_id,
            rec.route_key,
            details.join(", ")
        );
        self.fail_closed_manual_report(rec, total_flattened, summary)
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
                    },
                ],
                rollback_legs: Vec::new(),
                dispatched_at_ms: 1_765_000_000_000,
                updated_at_ms: 1_765_000_000_000,
                phase: WalIntentPhase::DispatchedInFlight,
                recovery_note: None,
            };
            wal_boot1.record_intent_before_dispatch(&rec).unwrap();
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

    /// 验证 Maker 首腿（`expected_legs_count = 2` 但 `legs.len() == 1`）或三角首跳（`expected_legs_count = 3, legs.len() == 1`）崩溃时绝不误判为单腿策略归档，且现货买单平仓严格扣除买入手续费并向下对齐 `qty_step`！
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
            }],
            rollback_legs: Vec::new(),
            dispatched_at_ms: 1_765_000_000_000,
            updated_at_ms: 1_765_000_000_000,
            phase: WalIntentPhase::DispatchedInFlight,
            recovery_note: None,
        };
        wal.record_intent_before_dispatch(&rec).unwrap();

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
        // 1.0 ETH * (1 - 0.001) = 0.999 ETH -> floored to 0.01 qty_step = 0.99 ETH
        assert_eq!(unwinds[0].quantity, dec!(0.99));
        assert!(unwinds[0]
            .client_order_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric()));
    }

    /// 验证回滚单已在崩溃前落盘并成交时，重启对账自动冲抵入口成交量，绝不发射第二笔反向平仓单造成裸反向头寸！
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
                },
            ],
            rollback_legs: Vec::new(),
            dispatched_at_ms: 1_765_000_000_000,
            updated_at_ms: 1_765_000_000_000,
            phase: WalIntentPhase::DispatchedInFlight,
            recovery_note: None,
        };
        wal.record_intent_before_dispatch(&rec).unwrap();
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
        };
        wal.record_rollback_before_dispatch(intent_id, &rb_req, 1_765_000_000_100)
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

    /// 验证 Crash WAL 恢复时：若 Leg A 已成交 1.0 而 Leg B 网络不可达返回 `None`，严格 Fail-Closed 转入 `ManualInterventionRequired` 绝不误砸盘平掉 Leg A！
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
                },
            ],
            rollback_legs: Vec::new(),
            dispatched_at_ms: 1_765_000_000_000,
            updated_at_ms: 1_765_000_000_000,
            phase: WalIntentPhase::DispatchedInFlight,
            recovery_note: None,
        };
        wal.record_intent_before_dispatch(&rec).unwrap();

        let exec = NetworkSplitCrashExecutor {
            leg0_prog: Some(MakerOrderProgress {
                exchange_order_id: "bn-ok-1".into(),
                filled_qty: dec!(1.0),
                avg_fill_price: dec!(2000),
                is_terminal: true,
                reported_fee: None,
                reported_fee_asset: None,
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
            // 倒退时间戳不得覆盖更高游标
            wal.save_kline_bar_cursor(key, 1_699_999_000_000).unwrap();
            assert_eq!(wal.load_kline_bar_cursor(key), Some(1_700_000_000_000));
        }
        {
            let reopened = ExecutionCrashWal::open(Some(&wal_path)).expect("reopen wal");
            assert_eq!(reopened.load_kline_bar_cursor(key), Some(1_700_000_000_000));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
