//! ArbitrageOS 控制面编排引擎核心：维护多域状态容器、遥测汇聚、按需 RCU 大盘快照发布与分片仿真评估，按职责委托账户同步、策略运维、排行榜与运行诊断子模块。

mod account_sync;
mod diagnostics;
mod leaderboard;
mod strategy_ops;
mod strategy_records;

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::info;
use uuid::Uuid;

use crate::accounts::{AccountRegistry, ExchangeAccount};
use crate::alerts::{AlertManager, AlertSeverity, SystemAlert};
use crate::backtest::{AlphaDecaySummary, BacktestAndDecayLab};
use crate::catalog::InstrumentCatalog;
use crate::config::{ExecutionMode, FeedMode, SystemConfig, TriangularCycleConfig};
use crate::execution::coordinator::ExecutionCoordinator;
use crate::execution::live::{CredentialVault, LiveRestExecutor};
use crate::execution::paper::PaperExecutor;
use crate::execution::portfolio::{AccountPortfolio, ExchangeWalletView};
use crate::execution::{DynamicModeExecutor, ExchangeExecutor};
use crate::fleet::ClusterFleetCoordinator;
use crate::market::simulator::{InjectedScenario, SimulationController};
use crate::market::store::{MarketStore, VenueHealthSnapshot};
use crate::oms::{DustItemView, OmsAccountingEngine, PnlWaterfallSnapshot};
use crate::persistence::{AuditStore, ConfigManager, RelationalStore};
use crate::positions::{HedgedPosition, InventoryRebalancer, InventorySkewReport, PositionManager};
use crate::quant::feature_store::QuantFeatureCollector;
use crate::quant::strategy::QuantAlphaEngine;
use crate::quant::FeatureStoreStatusSnapshot;
use crate::risk::{RiskEngine, RiskStatusSnapshot};
use crate::rules::{
    discover_triangular_cycles, InstanceLifecycleStage, InstanceLiveMonitorView,
    RuleAndInstanceEngine, StrategyInstance, SymbolRoutingRule,
};
use crate::security::{RbacManager, SecretCipher};
use crate::strategy::StrategyEngine;
use crate::subscription::{SubscriptionGovernor, SubscriptionPlanSnapshot, SubscriptionTopic};
use crate::treasury::{TreasuryEngine, TreasurySnapshot};
use crate::types::{
    ArbitrageOpportunity, ClusterRuntimeSnapshot, ExchangeId, ExecutionReport, ExecutionStatus,
    FleetClusterSnapshot, FundingRateTick, InstrumentType, MarketEvent, OrderBookSnapshot,
    StrategyKind,
};
use arb_runtime::ClusterRuntime;
use tokio::task::AbortHandle;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PnlPoint {
    pub timestamp_ms: i64,
    pub cumulative_pnl_usd: Decimal,
    pub drawdown_usd: Decimal,
}


pub use diagnostics::{DiagnosticIssue, RuntimeDiagnosticsReport};
pub use leaderboard::{classify_opportunity_algorithm_key, AlgorithmOpportunityStat};
use leaderboard::{build_algorithm_leaderboard, AlgorithmStatAccumulator};


/// 控制面 `EngineTelemetry` 短临界区快照副本，用于在释放读锁后安全组装大盘状态。
struct TelemetrySnapshotSlice {
    opportunities_detected: u64,
    trades_filled: u64,
    trades_rolled_back: u64,
    cumulative_pnl_usd: Decimal,
    cumulative_fees_usd: Decimal,
    peak_pnl_usd: Decimal,
    max_drawdown_usd: Decimal,
    last_latency_us: u64,
    avg_latency_us: u64,
    win_rate_pct: Decimal,
    profit_factor: Decimal,
    edge_capture_ratio_pct: Decimal,
    recent_opportunities: Vec<ArbitrageOpportunity>,
    algorithm_stats: Vec<AlgorithmOpportunityStat>,
    recent_executions: Vec<ExecutionReport>,
    pnl_curve: Vec<PnlPoint>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineStatsSnapshot {
    pub execution_mode: ExecutionMode,
    pub feed_mode: FeedMode,
    pub config_version: u64,
    pub engine_paused: bool,
    pub uptime_secs: i64,
    pub market_updates_total: u64,
    pub opportunities_detected: u64,
    pub trades_filled: u64,
    pub trades_rolled_back: u64,
    pub cumulative_pnl_usd: Decimal,
    pub cumulative_fees_usd: Decimal,
    pub peak_pnl_usd: Decimal,
    pub max_drawdown_usd: Decimal,
    pub win_rate_pct: Decimal,
    pub profit_factor: Decimal,
    pub edge_capture_ratio_pct: Decimal,
    pub open_positions_count: usize,
    pub unacknowledged_alerts_count: usize,
    pub last_latency_us: u64,
    pub avg_latency_us: u64,
    pub enabled_strategies: Vec<StrategyKind>,
    pub enabled_exchanges: Vec<ExchangeId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardStatePayload {
    #[serde(default)]
    pub boot_epoch_id: String,
    #[serde(default)]
    pub snapshot_seq: u64,
    #[serde(default)]
    pub generated_at_ms: i64,
    pub stats: EngineStatsSnapshot,
    pub risk: RiskStatusSnapshot,
    pub venue_health: Vec<VenueHealthSnapshot>,
    pub inventory_skew: InventorySkewReport,
    pub positions: Vec<HedgedPosition>,
    pub alerts: Vec<SystemAlert>,
    pub books: Vec<OrderBookSnapshot>,
    pub funding: Vec<FundingRateTick>,
    pub wallets: Vec<ExchangeWalletView>,
    pub recent_opportunities: Vec<ArbitrageOpportunity>,
    #[serde(default)]
    pub algorithm_stats: Vec<AlgorithmOpportunityStat>,
    pub recent_executions: Vec<ExecutionReport>,
    pub pnl_curve: Vec<PnlPoint>,
    // v1.0 ~ v3.0 Enterprise Domain, Partitioned Runtime & Distributed Worker Fleet Snapshots
    pub accounts: Vec<ExchangeAccount>,
    pub rules: Vec<SymbolRoutingRule>,
    pub instances: Vec<StrategyInstance>,
    #[serde(default)]
    pub live_strategies: Vec<InstanceLiveMonitorView>,
    #[serde(default)]
    pub exchange_ledger: crate::types::ExchangeLedgerSnapshot,
    pub subscriptions: SubscriptionPlanSnapshot,
    pub waterfall: PnlWaterfallSnapshot,
    pub dust: Vec<DustItemView>,
    pub treasury: TreasurySnapshot,
    pub alpha_decay: AlphaDecaySummary,
    pub discovered_triangles: Vec<TriangularCycleConfig>,
    pub cluster: ClusterRuntimeSnapshot,
    pub fleet: FleetClusterSnapshot,
    #[serde(default)]
    pub quant_feature_store: FeatureStoreStatusSnapshot,
    #[serde(default)]
    pub data_lake: crate::types::DataLakeStatusSnapshot,
    #[serde(default)]
    pub pool_conflicts: Vec<crate::fleet::StrategyPoolConflict>,
    #[serde(default)]
    pub account_pool_usage: Vec<crate::fleet::AccountPoolUsageView>,
    /// 近期审计日志切片（供 `adm-system` WebSocket 作用域实时同步治理事件）。
    #[serde(default)]
    pub audit_logs: Vec<crate::persistence::AuditEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_cutover: Option<crate::types::HistoryCutoverManifest>,
}

struct TelemetryInner {
    opportunities_detected: u64,
    trades_filled: u64,
    trades_rolled_back: u64,
    winning_trades: u64,
    gross_wins_usd: Decimal,
    gross_losses_usd: Decimal,
    cumulative_calibrated_ev_usd: Decimal,
    cumulative_pnl_usd: Decimal,
    cumulative_fees_usd: Decimal,
    peak_pnl_usd: Decimal,
    max_drawdown_usd: Decimal,
    peak_protected_nav_usd: Decimal,
    last_latency_us: u64,
    total_latency_us: u64,
    recent_opportunities: VecDeque<ArbitrageOpportunity>,
    algorithm_accumulators: std::collections::HashMap<&'static str, AlgorithmStatAccumulator>,
    recent_executions: VecDeque<ExecutionReport>,
    pnl_curve: VecDeque<PnlPoint>,
}

const SIGNAL_DEDUP_WINDOW_MS: i64 = 1_500;
const SIGNAL_EDGE_JUMP_BPS: Decimal = dec!(0.5);
const FUNDING_SIGNAL_DEDUP_WINDOW_MS: i64 = 120_000;
const FUNDING_SIGNAL_EDGE_JUMP_BPS: Decimal = dec!(3.0);
const ALERT_DEDUP_COOLDOWN_MS: i64 = 600_000;
const MIN_UPTIME_FOR_FEED_CHECK_SECS: i64 = 25;



#[derive(Clone)]
struct StrategyRecordsCacheSlot {
    cached_at_ms: i64,
    ledger_synced_at_ms: Option<i64>,
    telemetry_rev: u64,
    limit: usize,
    payload: Arc<serde_json::Value>,
}

#[derive(Clone)]
pub struct ArbitrageEngine {
    pub config_mgr: ConfigManager,
    pub db: RelationalStore,
    pub observability: crate::observability::SystemObservability,
    pub audit_store: AuditStore,
    pub alert_mgr: AlertManager,
    pub position_mgr: PositionManager,
    pub credential_vault: CredentialVault,
    pub rbac: RbacManager,
    pub account_registry: AccountRegistry,
    pub catalog: InstrumentCatalog,
    pub sub_governor: SubscriptionGovernor,
    pub rule_engine: RuleAndInstanceEngine,
    pub oms: OmsAccountingEngine,
    pub treasury: TreasuryEngine,
    pub backtest_lab: BacktestAndDecayLab,
    pub cluster: ClusterRuntime,
    pub fleet: ClusterFleetCoordinator,
    pub data_lake: crate::fleet::DataLakeCoordinator,
    pub kline_trials: crate::kline_lab::KlineTrialCoordinator,
    /// 序列化跨模块实盘独占性检查与实例写入，消除 TOCTOU 并发竞争窗口。
    live_exclusivity_lock: Arc<parking_lot::Mutex<()>>,
    pub store: MarketStore,
    pub sim_controller: SimulationController,
    pub quant_engine: QuantAlphaEngine,
    pub feature_collector: QuantFeatureCollector,
    remote_feature_store: Arc<RwLock<Option<FeatureStoreStatusSnapshot>>>,
    pub strategy_engine: StrategyEngine,
    pub risk_engine: RiskEngine,
    pub portfolio: AccountPortfolio,
    pub exchange_ledger: crate::execution::exchange_ledger::ExchangeLedgerStore,
    pub coordinator: ExecutionCoordinator,
    dynamic_executor: Arc<dyn ExchangeExecutor>,
    paper_executor: PaperExecutor,
    paused: Arc<AtomicBool>,
    worker_lease_mode: Arc<AtomicBool>,
    started_at_ms: i64,
    telemetry: Arc<RwLock<TelemetryInner>>,
    shard_worker_handles: Arc<parking_lot::Mutex<Vec<AbortHandle>>>,
    signal_dedup: Arc<parking_lot::Mutex<std::collections::HashMap<String, (i64, Decimal)>>>,
    exec_gate: Arc<tokio::sync::Mutex<()>>,
    last_rcu_publish_ms: Arc<AtomicI64>,
    rcu_dirty: Arc<AtomicBool>,
    /// 控制面当前进程启动纪元唯一标识（随 `DashboardStatePayload`、`ws_scope` 与 `DeskPublicReadModel` 顶层水位下发）。
    boot_epoch_id: String,
    /// 当前进程纪元内严格单调递增的管理台快照序列号。
    admin_snapshot_seq: Arc<AtomicU64>,
    /// 最近一次通过 RCU 广播发布的管理台快照序列号。
    last_rcu_snapshot_seq: Arc<AtomicU64>,
    /// 串行化 RCU 快照生成与广播提交的发布互斥锁，配合 `last_rcu_snapshot_seq` 单调水位守卫彻底封死慢线程旧序号倒退覆盖。
    rcu_publish_lock: Arc<parking_lot::Mutex<()>>,
    /// 按 `((boot_epoch_id, snapshot_seq), view_id)` 惰性缓存单次裁剪序列化结果的共享槽位。
    pub(crate) scoped_ws_frame_cache: Arc<RwLock<crate::web::ws_scope::ScopedSnapshotFrameCache>>,
    /// 按账本版本与成交计数缓存的实仓策略归因索引，消除每 500ms `O(N_live * E log E)` 重复克隆排序风暴。
    attributed_market_cache: Arc<RwLock<Option<strategy_records::AttributedMarketCacheSlot>>>,
    /// 当前进程纪元内严格单调递增的只读观测台快照序列号。
    desk_snapshot_seq: Arc<AtomicU64>,
    cached_desk_snapshot_json: Arc<RwLock<Arc<String>>>,
    strategy_records_cache: Arc<RwLock<Option<StrategyRecordsCacheSlot>>>,
    history_cutover: Arc<RwLock<Option<crate::types::HistoryCutoverManifest>>>,
    reconciliation_break_active: Arc<dashmap::DashMap<String, Decimal>>,
}

impl ArbitrageEngine {
    pub fn new(config: SystemConfig) -> Self {
        Self::new_with_persistence(ConfigManager::new(config, None), None)
    }

    pub fn new_with_persistence(config_mgr: ConfigManager, data_dir: Option<&Path>) -> Self {
        let fallback_mgr = config_mgr.clone();
        Self::try_new_with_persistence(config_mgr, data_dir).unwrap_or_else(|err| {
            tracing::error!(
                "Database initialization error ({}); falling back to embedded redb store",
                err
            );
            let db = RelationalStore::open(data_dir).unwrap_or_default();
            Self::build_with_store(fallback_mgr, db)
        })
    }

    pub fn try_new_with_persistence(
        config_mgr: ConfigManager,
        data_dir: Option<&Path>,
    ) -> anyhow::Result<Self> {
        let initial_cfg = config_mgr.get();
        let db = RelationalStore::open_from_config(&initial_cfg.database, data_dir)?;
        Ok(Self::build_with_store(config_mgr, db))
    }

    /// 生产级原生全异步初始化入口：直接在主 Tokio Runtime 建立 `PgPool` 并执行 `sqlx::migrate!`，不发生任何静默降级。
    pub async fn try_new_with_persistence_async(
        config_mgr: ConfigManager,
        data_dir: Option<&Path>,
    ) -> anyhow::Result<Self> {
        let initial_cfg = config_mgr.get();
        let db = RelationalStore::open_from_config_async(&initial_cfg.database, data_dir).await?;
        Ok(Self::build_with_store(config_mgr, db))
    }

    /// 启动时优先从持久层（PG / `redb`）最新 `config_versions` 快照水合运行时配置，同时保留进程启动参数（数据库 DSN、监听端口、节点角色与未脱敏告警凭据）。
    fn hydrate_config_manager_from_persisted_store(
        config_mgr: &ConfigManager,
        db: &RelationalStore,
    ) {
        let Ok(loaded) = db.load_config_versions(64) else {
            return;
        };
        let Some(latest) = loaded.iter().max_by_key(|r| r.version) else {
            return;
        };
        // 仅当持久层存在真实提交的运行时治理修订（`version > 1` 或非初始自动引导记录）时才覆盖启动静态 TOML，
        // 既保证线上后台热改配置重启不丢失，又允许未发生运行时热改时通过更新启动配置触发 `runtime_strategy_cfg_sha256` 漂移吊销。
        if latest.version <= 1
            && latest.actor == "system"
            && latest.note == "Initial system configuration loaded"
        {
            return;
        }
        let Ok(mut persisted_cfg) = toml::from_str::<SystemConfig>(&latest.toml_snapshot) else {
            return;
        };
        let boot_cfg = config_mgr.get();
        persisted_cfg.database = boot_cfg.database;
        persisted_cfg.server = boot_cfg.server;
        persisted_cfg.cluster.node_role = boot_cfg.cluster.node_role;
        persisted_cfg.seed_demo_data = boot_cfg.seed_demo_data;
        if persisted_cfg.alerts.feishu_webhook_url.contains("****") {
            persisted_cfg.alerts.feishu_webhook_url = boot_cfg.alerts.feishu_webhook_url;
        }
        if persisted_cfg.alerts.slack_webhook_url.contains("****") {
            persisted_cfg.alerts.slack_webhook_url = boot_cfg.alerts.slack_webhook_url;
        }
        if persisted_cfg.alerts.telegram_bot_token.contains("****") {
            persisted_cfg.alerts.telegram_bot_token = boot_cfg.alerts.telegram_bot_token;
        }
        let _ = config_mgr.update_with(false, |cfg| {
            *cfg = persisted_cfg;
            Ok(())
        });
    }

    fn build_with_store(config_mgr: ConfigManager, db: RelationalStore) -> Self {
        Self::hydrate_config_manager_from_persisted_store(&config_mgr, &db);
        config_mgr.attach_validator(Arc::new(
            crate::persistence::validate_control_plane_outbound_urls,
        ));
        config_mgr.attach_store(db.clone());
        let initial_cfg = config_mgr.get();

        let observability = crate::observability::SystemObservability::new();
        db.attach_observability(observability.clone());
        let mut audit_store = AuditStore::new_with_db(db.clone());
        audit_store.attach_observability(observability.clone());
        let alert_mgr = AlertManager::new(config_mgr.clone(), db.clone());
        let position_mgr = PositionManager::new(db.clone());
        let credential_vault = CredentialVault::from_env();
        let cipher = SecretCipher::from_env();
        let rbac = RbacManager::new_with_db(db.clone());
        let account_registry = AccountRegistry::new_with_db_and_seed(
            cipher,
            Some(db.clone()),
            initial_cfg.seed_demo_data,
        );
        let catalog = InstrumentCatalog::new_with_db(Some(db.clone()));
        let sub_governor = SubscriptionGovernor::default();
        let rule_engine = RuleAndInstanceEngine::new_with_db_config_and_seed(
            Some(db.clone()),
            Some(config_mgr.clone()),
            initial_cfg.seed_demo_data,
        );
        let oms = OmsAccountingEngine::new();
        let treasury = TreasuryEngine::new();
        treasury
            .hlp_vault
            .set_live_execution_mode(initial_cfg.execution_mode == ExecutionMode::Live);
        let backtest_lab = BacktestAndDecayLab::new();
        backtest_lab.bind_spec_provider(Arc::new(crate::rules::CatalogMarketSpecProvider(
            catalog.clone(),
        )));
        let fleet = ClusterFleetCoordinator::new();
        fleet.attach_governance_db(db.clone());
        let startup_shards = fleet
            .target_worker_shards()
            .unwrap_or(initial_cfg.cluster.worker_shards);
        let cluster = ClusterRuntime::new(initial_cfg.cluster.node_role, startup_shards);
        rule_engine.set_cluster_secret(fleet.cluster_secret());
        rule_engine.attach_account_registry(account_registry.clone());
        rule_engine.attach_catalog(catalog.clone());
        for ov in fleet.catalog_spec_overrides() {
            let mut base = catalog
                .get(ov.exchange, &ov.symbol, ov.instrument)
                .unwrap_or(crate::catalog::InstrumentSpec {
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
            base.base_asset = ov.base_asset;
            base.quote_asset = ov.quote_asset;
            base.price_tick = ov.price_tick;
            base.qty_step = ov.qty_step;
            base.min_qty = ov.min_qty;
            base.min_notional_usd = ov.min_notional_usd;
            base.contract_multiplier = ov.contract_multiplier;
            base.funding_interval_hours = ov.funding_interval_hours;
            catalog.upsert_spec(base);
        }
        if let Some(sub_sync) = fleet.subscription_governor_sync() {
            let mut cur = sub_governor.config();
            if let Ok(dt) = serde_json::from_value(serde_json::Value::String(
                sub_sync.default_depth_tier.clone(),
            )) {
                cur.default_depth_tier = dt;
            }
            if let Ok(ps) = serde_json::from_value(serde_json::Value::String(
                sub_sync.default_push_speed.clone(),
            )) {
                cur.default_push_speed = ps;
            }
            cur.max_streams_per_ws_shard = sub_sync.max_streams_per_ws_shard;
            cur.subscribe_batch_size = sub_sync.subscribe_batch_size;
            cur.subscribe_batch_interval_ms = sub_sync.subscribe_batch_interval_ms;
            cur.auto_prune_unused_topics = sub_sync.auto_prune_unused_topics;
            sub_governor.update_config(cur);
        }

        let store = MarketStore::new();
        rule_engine.round_trip_ledger().attach_market_store(store.clone());
        let sim_controller = SimulationController::new();
        let strategy_engine = StrategyEngine::new(config_mgr.clone());
        let risk_engine =
            RiskEngine::new_with_manager_and_catalog(config_mgr.clone(), Some(catalog.clone()));
        let portfolio = if initial_cfg.execution_mode == ExecutionMode::Live {
            AccountPortfolio::new_live()
        } else {
            AccountPortfolio::new_paper(
                &initial_cfg.paper,
                &initial_cfg.exchanges.enabled_exchanges(),
            )
        };
        let exchange_ledger =
            crate::execution::exchange_ledger::ExchangeLedgerStore::new_with_db(Some(db.clone()))
                .with_market_store(store.clone());
        treasury.attach_exchange_ledger(exchange_ledger.clone());
        for ex in ExchangeId::ALL {
            let hydrated_perp = exchange_ledger.signed_perp_positions_by_exchange(ex);
            if !hydrated_perp.is_empty() {
                portfolio.replace_exchange_perp_positions(ex, hydrated_perp);
            }
        }
        // 仅在显式开启演示种子模式时注入 ARB/USDT 沙盒测试库存
        if initial_cfg.seed_demo_data {
            for ex in initial_cfg.exchanges.enabled_exchanges() {
                portfolio.set_spot_balance(ex, "ARB", dec!(3000));
            }
        }

        position_mgr.attach_portfolio(portfolio.clone());
        position_mgr.attach_catalog(catalog.clone());

        let paper_executor =
            PaperExecutor::new_with_manager(store.clone(), config_mgr.clone(), portfolio.clone());
        let live_executor = LiveRestExecutor::new(
            config_mgr.clone(),
            credential_vault.clone(),
            store.clone(),
            portfolio.clone(),
        )
        .with_catalog(catalog.clone());
        let dynamic_exec: Arc<dyn ExchangeExecutor> = Arc::new(DynamicModeExecutor::new(
            config_mgr.clone(),
            paper_executor.clone(),
            live_executor,
        ));

        let coordinator = ExecutionCoordinator::new_with_manager(
            Arc::clone(&dynamic_exec),
            risk_engine.clone(),
            store.clone(),
            config_mgr.clone(),
        );
        coordinator.attach_credential_vault(credential_vault.clone());
        coordinator.attach_position_manager(position_mgr.clone());
        coordinator.attach_oms_accounting(oms.clone());
        coordinator.attach_catalog(catalog.clone());

        // P0-C / §2.2 / R2-4 #5.1: 启动时按热窗口加载持久化成交与权威资金费；若持久层已恢复终身归档摘要基线，
        // 则仅将仍在活跃/热保留闭环表 `persisted_rts` 中的记录送入 `CanonicalRoundTripLedger`，严防归档闭环跨重启双倍累加。
        let persisted_rts = db.load_round_trips().unwrap_or_default();
        let persisted_links = db.load_round_trip_execution_links().unwrap_or_default();
        let persisted_execs = db.load_hot_executions_for_hydration().unwrap_or_default();
        let persisted_funding = db.load_round_trip_funding_events().unwrap_or_default();
        let (execs_for_ledger, funding_for_ledger) =
            if rule_engine.has_restored_archived_summaries() {
                let retained_rt_ids: std::collections::HashSet<Uuid> =
                    persisted_rts.iter().map(|rt| rt.round_trip_id).collect();
                let linked_exec_ids: std::collections::HashSet<Uuid> =
                    persisted_links.iter().map(|l| l.execution_id).collect();
                let ledger_ref = rule_engine.round_trip_ledger();
                let evicted_tombstone_cutoff_ms = ledger_ref.evicted_tombstone_max_ts_ms();
                let filtered_execs: Vec<ExecutionReport> = persisted_execs
                    .iter()
                    .filter(|e| {
                        retained_rt_ids.contains(&e.round_trip_id)
                            || (!linked_exec_ids.contains(&e.execution_id)
                                && !ledger_ref.is_archived_execution_id(&e.execution_id)
                                && (evicted_tombstone_cutoff_ms <= 0
                                    || e.timestamp_ms > evicted_tombstone_cutoff_ms))
                    })
                    .cloned()
                    .collect();
                let filtered_funding: Vec<arb_ledger::AuthoritativeFundingEvent> =
                    persisted_funding
                        .into_iter()
                        .filter(|f| retained_rt_ids.contains(&f.round_trip_id))
                        .collect();
                (filtered_execs, filtered_funding)
            } else {
                (persisted_execs.clone(), persisted_funding)
            };
        rule_engine.hydrate_canonical_ledger_batch(
            &execs_for_ledger,
            &funding_for_ledger,
            Some(&account_registry),
        );
        let history_cutover_manifest: Option<crate::types::HistoryCutoverManifest> = db
            .load_governance_state_json("history_cutover_manifest")
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str(&raw).ok());
        let mut recent_execs = VecDeque::with_capacity(80);
        for e in persisted_execs.into_iter().rev().take(60) {
            recent_execs.push_back(e);
        }

        let persisted_opps = db.load_recent_opportunities(2000).unwrap_or_default();
        for opp in persisted_opps.iter().rev() {
            rule_engine.observe_opportunity_for_instances(
                opp,
                Some(&account_registry),
                None,
                false,
            );
        }
        let persisted_opp_total = db.count_opportunities().unwrap_or(0);
        let mut recent_opps = VecDeque::with_capacity(64);
        let mut initial_algo_acc: std::collections::HashMap<
            &'static str,
            AlgorithmStatAccumulator,
        > = std::collections::HashMap::new();
        for (idx, opp) in persisted_opps.into_iter().enumerate() {
            let algo_key = classify_opportunity_algorithm_key(&opp);
            initial_algo_acc.entry(algo_key).or_default().observe(&opp);
            if idx < 60 {
                recent_opps.push_back(opp);
            }
        }
        let hydrated_algo_total: u64 = initial_algo_acc.values().map(|a| a.count).sum();
        let initial_opps_detected = persisted_opp_total.max(hydrated_algo_total);

        let now_ms = Utc::now().timestamp_millis();
        let mut initial_curve = VecDeque::with_capacity(200);
        initial_curve.push_back(PnlPoint {
            timestamp_ms: now_ms,
            cumulative_pnl_usd: Decimal::ZERO,
            drawdown_usd: Decimal::ZERO,
        });

        let is_pure_control_plane =
            initial_cfg.cluster.node_role == crate::types::NodeRole::ControlPlane;
        let quant_engine = QuantAlphaEngine::new();
        let feature_collector = if is_pure_control_plane {
            QuantFeatureCollector::new_control_plane_readonly()
        } else {
            QuantFeatureCollector::from_env()
        };
        if !is_pure_control_plane {
            quant_engine.bind_auto_trainer(feature_collector.auto_trainer().clone());
            quant_engine.bind_outcome_collector(feature_collector.clone());
        }

        let engine = Self {
            config_mgr,
            db: db.clone(),
            observability,
            audit_store,
            alert_mgr,
            position_mgr,
            credential_vault,
            rbac,
            account_registry,
            catalog,
            sub_governor,
            rule_engine,
            oms,
            treasury,
            backtest_lab,
            cluster,
            fleet,
            data_lake: crate::fleet::DataLakeCoordinator::new(),
            kline_trials: crate::kline_lab::KlineTrialCoordinator::new(
                db.clone(),
                std::path::Path::new("/opt/arbitrage/system/data")
                    .exists()
                    .then(|| std::path::PathBuf::from("/opt/arbitrage/system/data/kline_cache")),
            ),
            live_exclusivity_lock: Arc::new(parking_lot::Mutex::new(())),
            store,
            sim_controller,
            quant_engine,
            feature_collector,
            remote_feature_store: Arc::new(RwLock::new(None)),
            strategy_engine,
            risk_engine,
            portfolio,
            exchange_ledger,
            coordinator,
            dynamic_executor: dynamic_exec,
            paper_executor,
            paused: Arc::new(AtomicBool::new(is_pure_control_plane)),
            worker_lease_mode: Arc::new(AtomicBool::new(is_pure_control_plane)),
            started_at_ms: now_ms,
            telemetry: Arc::new(RwLock::new(TelemetryInner {
                opportunities_detected: initial_opps_detected,
                trades_filled: 0,
                trades_rolled_back: 0,
                winning_trades: 0,
                gross_wins_usd: Decimal::ZERO,
                gross_losses_usd: Decimal::ZERO,
                cumulative_calibrated_ev_usd: Decimal::ZERO,
                cumulative_pnl_usd: Decimal::ZERO,
                cumulative_fees_usd: Decimal::ZERO,
                peak_pnl_usd: Decimal::ZERO,
                max_drawdown_usd: Decimal::ZERO,
                peak_protected_nav_usd: Decimal::ZERO,
                last_latency_us: 0,
                total_latency_us: 0,
                recent_opportunities: recent_opps,
                algorithm_accumulators: initial_algo_acc,
                recent_executions: recent_execs,
                pnl_curve: initial_curve,
            })),
            shard_worker_handles: Arc::new(parking_lot::Mutex::new(Vec::new())),
            signal_dedup: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
            exec_gate: Arc::new(tokio::sync::Mutex::new(())),
            last_rcu_publish_ms: Arc::new(AtomicI64::new(0)),
            rcu_dirty: Arc::new(AtomicBool::new(true)),
            boot_epoch_id: format!(
                "cp-epoch-{}-{}",
                now_ms,
                &Uuid::new_v4().simple().to_string()[..12]
            ),
            admin_snapshot_seq: Arc::new(AtomicU64::new(1)),
            last_rcu_snapshot_seq: Arc::new(AtomicU64::new(0)),
            rcu_publish_lock: Arc::new(parking_lot::Mutex::new(())),
            scoped_ws_frame_cache: Arc::new(RwLock::new(
                crate::web::ws_scope::ScopedSnapshotFrameCache::default(),
            )),
            attributed_market_cache: Arc::new(RwLock::new(None)),
            desk_snapshot_seq: Arc::new(AtomicU64::new(1)),
            cached_desk_snapshot_json: Arc::new(RwLock::new(Arc::new(String::new()))),
            strategy_records_cache: Arc::new(RwLock::new(None)),
            history_cutover: Arc::new(RwLock::new(history_cutover_manifest)),
            reconciliation_break_active: Arc::new(dashmap::DashMap::new()),
        };

        engine.restore_encrypted_alert_secrets();
        engine.restore_risk_governance_state();
        engine.sync_registry_credentials_to_vault();
        engine.sync_account_fees_to_runtime_and_workers();
        engine.kline_trials.attach_rcu_dirty_flag(engine.rcu_dirty.clone());
        engine
            .kline_trials
            .attach_alert_dispatcher(engine.config_mgr.clone(), engine.alert_mgr.clone());
        // 启动水合完成后立即同步活跃敞口双腿持仓的节点粘性集合，消除控制面重启窗口孤儿仓位跨节点漂移盲区。
        engine.fleet.sync_sticky_in_position_instances(&engine);
        let _ = engine.reconcile_subscriptions();
        engine
    }

    /// 校验策略实例在启用且处于实盘/灰度阶段时的跨模块 `(account_id, symbol)` 独占性。
    /// 获取跨模块实盘独占校验与实例写入的串行锁。
    pub fn lock_live_exclusivity(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.live_exclusivity_lock.lock()
    }

    pub fn validate_live_instance_exclusivity(&self, inst: &StrategyInstance) -> anyhow::Result<()> {
        if !inst.enabled
            || !matches!(
                inst.stage,
                InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
            )
        {
            return Ok(());
        }
        anyhow::ensure!(
            !self.kline_trials.has_ledger(&inst.instance_id)
                && !inst.instance_id.trim().starts_with("live::"),
            "主 OMS 实例 ID '{}' 不得与历史 K 线账本命名空间冲突",
            inst.instance_id
        );
        let uses_perp = inst.archetype.uses_perp();
        let target_lev = inst.effective_target_leverage();
        for acc_id in &inst.account_ids {
            let ex = self
                .account_registry
                .get(acc_id)
                .map(|a| a.exchange)
                .unwrap_or(ExchangeId::Binance);
            self.validate_account_symbol_sharing_rules(
                acc_id,
                ex,
                &inst.symbols,
                uses_perp,
                target_lev,
                Some(&inst.instance_id),
            )?;
        }
        Ok(())
    }

    /// 跨模块校验目标 `(account_id, exchange, symbol)` 共享与独占规则：
    /// - 历史遗留 K 线实盘账本与纯现货策略维持独占拦截；
    /// - 主 OMS 永续合约策略允许同账户同币对共享监听（运行期动态持仓互斥抢占），但要求目标杠杆严格一致防互踩。
    pub fn validate_account_symbol_sharing_rules(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        symbols: &[String],
        uses_perp: bool,
        target_leverage: Decimal,
        self_instance_id: Option<&str>,
    ) -> anyhow::Result<()> {
        let acc_trimmed = account_id.trim();
        anyhow::ensure!(!acc_trimmed.is_empty(), "account_id must be non-empty");
        for inst in self.rule_engine.list_instances() {
            if self_instance_id == Some(inst.instance_id.as_str()) {
                continue;
            }
            if !inst.enabled
                || !matches!(
                    inst.stage,
                    InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
                )
            {
                continue;
            }
            if !inst.account_ids.iter().any(|a| a == acc_trimmed) {
                continue;
            }
            for sym in symbols {
                if !inst.symbols.iter().any(|s| s.eq_ignore_ascii_case(sym)) {
                    continue;
                }
                let both_perp = uses_perp && inst.archetype.uses_perp();
                if both_perp {
                    let other_lev = inst.effective_target_leverage();
                    if other_lev != target_leverage {
                        anyhow::bail!(
                            "同账户同币种杠杆冲突：账户 '{}' ({} {}) 已有实盘实例 '{}' 使用 {}x 杠杆，请将目标杠杆对齐为 {}x 后再共享监听",
                            acc_trimmed,
                            exchange,
                            sym,
                            inst.instance_id,
                            other_lev,
                            other_lev
                        );
                    }
                    continue;
                }
                anyhow::bail!(
                    "同账户同币种独占拦截：账户 '{}' ({}) 已有主 OMS 实例 '{}' 占用 {}",
                    acc_trimmed,
                    exchange,
                    inst.instance_id,
                    sym
                );
            }
        }
        for ledger in self.kline_trials.list_all_ledgers() {
            if ledger.execution_mode != arb_strategy::screening_lab::KlineExecutionMode::Live {
                continue;
            }
            if ledger.account_id.as_deref() != Some(acc_trimmed) {
                continue;
            }
            if !ledger.enabled && ledger.positions.is_empty() {
                continue;
            }
            for sym in symbols {
                if ledger.symbols.iter().any(|s| s.eq_ignore_ascii_case(sym)) {
                    anyhow::bail!(
                        "同账户同币种独占拦截：账户 '{}' ({}) 已有历史 K 线实盘账本 '{}' 占用 {}",
                        acc_trimmed,
                        exchange,
                        ledger.strategy_id,
                        sym
                    );
                }
            }
        }
        Ok(())
    }

    /// 兼容旧调用签名的严格独占校验封装（现货与历史账本场景）。
    pub fn validate_account_symbol_exclusivity(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        symbols: &[String],
        self_instance_id: Option<&str>,
    ) -> anyhow::Result<()> {
        self.validate_account_symbol_sharing_rules(
            account_id,
            exchange,
            symbols,
            false,
            Decimal::ONE,
            self_instance_id,
        )
    }

    /// 统一收尾运行期配置变更：原子落盘脱敏配置、立即撤销失配模型并暂停关联实盘/灰度实例、通知集群节点并记录审计日志。
    pub fn finalize_runtime_config_mutation(
        &self,
        actor: impl Into<String>,
        category: &str,
        action: &str,
        detail: impl Into<String>,
        version: u64,
    ) {
        let _ = self.persist_sanitized_runtime_config_atomic();
        self.rule_engine.quarantine_instances_on_runtime_config_drift();
        self.fleet.notify_control_change();
        self.audit_store
            .record(actor.into(), category, action, detail.into(), version);
    }

    /// 将当前全局风控硬上限（`MasterRiskCeiling`）、场馆黑天鹅隔离名单、全局紧急熔断与集群暂停状态持久化至 `arb_v7_governance_state`，确保管控面重启绝不自动解封故障场馆或解除紧急停机。
    pub fn persist_risk_governance_state(&self) {
        let rk_snap = self.risk_engine.status_snapshot();
        let payload = serde_json::json!({
            "master_ceiling": self.risk_engine.master_ceiling(),
            "isolated_venues": rk_snap.isolated_venues,
            "circuit_breaker_active": rk_snap.circuit_breaker_active,
            "circuit_breaker_reason": rk_snap.circuit_breaker_reason,
            "cluster_paused": self.fleet.is_cluster_paused(),
        });
        if let Ok(raw) = serde_json::to_string(&payload) {
            let _ = self.db.upsert_governance_state_json(
                "risk_governance",
                Utc::now().timestamp_millis(),
                &raw,
            );
        }
    }

    /// 冷启动或导入后从持久化存储恢复风控硬上限、隔离场馆、全局熔断与集群暂停状态。
    pub fn restore_risk_governance_state(&self) {
        let Ok(Some(raw)) = self.db.load_governance_state_json("risk_governance") else {
            return;
        };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
            return;
        };
        if let Some(mc_val) = val.get("master_ceiling") {
            if let Ok(ceiling) =
                serde_json::from_value::<crate::risk::MasterRiskCeiling>(mc_val.clone())
            {
                let _ = self.risk_engine.update_master_ceiling(ceiling);
            }
        }
        if let Some(arr) = val.get("isolated_venues").and_then(|v| v.as_array()) {
            for item in arr {
                if let Ok(ex) = serde_json::from_value::<ExchangeId>(item.clone()) {
                    self.risk_engine.set_venue_isolated(ex, true);
                }
            }
        }
        if val
            .get("circuit_breaker_active")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            let reason = val
                .get("circuit_breaker_reason")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or("Restored persisted emergency circuit breaker on startup")
                .to_string();
            self.risk_engine.trip_circuit_breaker(reason);
        }
        if let Some(cp) = val.get("cluster_paused").and_then(|v| v.as_bool()) {
            self.fleet.set_cluster_paused(cp);
        }
    }



    /// Rebuilds the O(1) FNV-1a Inverted Symbol Dispatch Index & registers isolated strategy sandboxes
    /// whenever active routing rules, strategy instances, or shard count changes.
    pub fn sync_cluster_index(&self) {
        let mut enabled_symbols: Vec<String> = self
            .rule_engine
            .list_rules()
            .into_iter()
            .filter(|r| r.enabled)
            .map(|r| r.symbol)
            .collect();
        let cfg = self.config_mgr.get();
        for sym in &cfg.strategies.spatial.symbols {
            if !enabled_symbols.contains(sym) {
                enabled_symbols.push(sym.clone());
            }
        }
        for sym in &cfg.strategies.dislocation.symbols {
            if !enabled_symbols.contains(sym) {
                enabled_symbols.push(sym.clone());
            }
        }

        let instances = self.rule_engine.list_instances();
        let bindings: Vec<(String, Vec<String>)> = instances
            .iter()
            .filter(|i| i.enabled)
            .map(|i| (i.instance_id.clone(), i.symbols.clone()))
            .collect();

        let discovered = discover_triangular_cycles(&enabled_symbols, &["USDT"]);
        let tri_tuples: Vec<(String, String, String)> = discovered
            .iter()
            .map(|c| {
                (
                    c.leg1_symbol.clone(),
                    c.leg2_symbol.clone(),
                    c.leg3_symbol.clone(),
                )
            })
            .collect();

        let num_shards = self.cluster.shard_count();
        self.cluster
            .symbol_index
            .rebuild(&enabled_symbols, &bindings, &tri_tuples, num_shards);

        // Ensure core execution sandboxes are pre-registered for real-time watchdog visibility
        self.cluster
            .sandbox
            .ensure_registered("core-spatial", "Cross-CEX Spatial Engine");
        self.cluster
            .sandbox
            .ensure_registered("core-funding", "Spot-Perp Funding Engine");
        self.cluster
            .sandbox
            .ensure_registered("core-triangular", "Auto-Graph Triangular Engine");
        self.cluster.sandbox.ensure_registered(
            "core-dislocation-sniper",
            "Dislocation & Wick Sniper Engine",
        );
    }

    /// Hot-resizes the partitioned worker shard pool, rebuilds the O(1) symbol routing table,
    /// and seamlessly restarts active async shard worker tasks if the runtime loop is running.
    pub fn resize_cluster_shards(&self, new_count: usize) -> usize {
        let mut enabled_symbols: Vec<String> = self
            .rule_engine
            .list_rules()
            .into_iter()
            .filter(|r| r.enabled)
            .map(|r| r.symbol)
            .collect();
        let cfg = self.config_mgr.get();
        for sym in &cfg.strategies.spatial.symbols {
            if !enabled_symbols.contains(sym) {
                enabled_symbols.push(sym.clone());
            }
        }
        let bindings: Vec<(String, Vec<String>)> = self
            .rule_engine
            .list_instances()
            .into_iter()
            .filter(|i| i.enabled)
            .map(|i| (i.instance_id, i.symbols))
            .collect();
        let discovered = discover_triangular_cycles(&enabled_symbols, &["USDT"]);
        let tri_tuples: Vec<(String, String, String)> = discovered
            .iter()
            .map(|c| {
                (
                    c.leg1_symbol.clone(),
                    c.leg2_symbol.clone(),
                    c.leg3_symbol.clone(),
                )
            })
            .collect();

        let applied =
            self.cluster
                .resize_shards(new_count, &enabled_symbols, &bindings, &tri_tuples);
        let _ = self.config_mgr.update_with(false, |c| {
            c.cluster.worker_shards = applied;
            Ok(())
        });
        let _ = self.fleet.set_target_worker_shards(applied);
        let _ = self.persist_sanitized_runtime_config_atomic();
        self.fleet.notify_control_change();

        let had_running_workers = !self.shard_worker_handles.lock().is_empty();
        if had_running_workers {
            self.spawn_partitioned_shard_workers();
        }
        applied
    }

    /// Recomputes dynamic WebSocket topic subscriptions & connection shards whenever rules, instances,
    /// accounts, or subscription governor settings change.
    pub fn reconcile_subscriptions(&self) -> (Vec<SubscriptionTopic>, Vec<SubscriptionTopic>) {
        self.sync_cluster_index();
        if !self.is_worker_lease_mode() {
            let cfg = self.config_mgr.get();
            let rk = self.risk_engine.status_snapshot();
            let _ = self.fleet.reconcile_assignments_with_registry(
                &self.rule_engine.list_instances(),
                Some(&self.account_registry),
                &cfg.risk,
                rk.circuit_breaker_active,
                rk.circuit_breaker_reason,
                None,
            );
        }
        self.fleet.refresh_leverage_scopes(self);
        let sub_cfg = self.sub_governor.config();
        let mut desired = self.rule_engine.build_desired_subscription_set(
            &self.account_registry,
            sub_cfg.default_depth_tier,
            sub_cfg.default_push_speed,
        );
        desired.retain(|topic| {
            self.catalog
                .is_pair_listed(topic.exchange, &topic.symbol, topic.instrument)
        });
        let total_catalog = self.catalog.list_specs().len();
        self.sub_governor
            .reconcile_desired_topics(desired, total_catalog)
    }


    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::SeqCst);
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }

    pub fn set_worker_lease_mode(&self, enabled: bool) {
        self.worker_lease_mode.store(enabled, Ordering::SeqCst);
    }

    pub fn is_worker_lease_mode(&self) -> bool {
        self.worker_lease_mode.load(Ordering::SeqCst)
    }

    pub fn cumulative_pnl_usd(&self) -> Decimal {
        self.telemetry.read().cumulative_pnl_usd
    }

    /// 返回统一委托执行器动态引用（供人工平仓与可交易残余现货真实市价清扫复用）。
    pub fn executor_ref(&self) -> &dyn ExchangeExecutor {
        self.dynamic_executor.as_ref()
    }

    /// 执行零提币权限红线下的同账户现货钱包 <-> 永续合约钱包真实内部资金划转（划转前强制校验无活跃实盘策略租约并发占用该子账户保证金）。
    pub async fn execute_internal_wallet_transfer(
        &self,
        account_id: &str,
        direction: arb_venues::driver::InternalWalletTransferDirection,
        asset: &str,
        amount: Decimal,
    ) -> anyhow::Result<arb_venues::driver::InternalWalletTransferReceipt> {
        if self.config_mgr.get().execution_mode == ExecutionMode::Live {
            let active_leases = self
                .fleet
                .active_unpaused_live_leases_using_account(account_id);
            if !active_leases.is_empty() {
                anyhow::bail!(
                    "Subaccount '{}' is actively leased by unpaused live strategy instance(s) {:?}; pause new orders or stop the strategy before transferring wallet margin",
                    account_id,
                    active_leases
                );
            }
        }
        let acc = self
            .account_registry
            .get(account_id)
            .ok_or_else(|| anyhow::anyhow!("Exchange account '{}' not found", account_id))?;
        let (api_key, api_secret, passphrase) =
            self.account_registry.decrypt_credentials(account_id)?;
        let cred = crate::execution::live::SubAccountCredential {
            account_id: acc.account_id.clone(),
            exchange: acc.exchange,
            is_testnet: acc.environment == crate::accounts::AccountEnvironment::ExchangeTestnet,
            api_key,
            api_secret,
            passphrase,
            clock_offset_ms: acc.clock_offset_ms,
        };
        let registry = arb_venues::driver::VenueRegistry::with_builtin_six_venues();
        let driver = registry.driver(acc.exchange)?;
        let http = reqwest::Client::builder()
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_millis(5000))
            .build()?;
        let sys_cfg = self.config_mgr.get();
        driver
            .transfer_internal_wallet(&http, &sys_cfg, &cred, direction, asset, amount)
            .await
    }

    /// 返回当前按捕获次数降序排列的 9 大套利算法机会对比统计榜。
    pub fn algorithm_opportunity_stats(&self) -> Vec<AlgorithmOpportunityStat> {
        let guard = self.telemetry.read();
        build_algorithm_leaderboard(&guard.algorithm_accumulators)
    }

    /// 接收分布式工作节点推送的实时套利或量化信号，执行有界路由窗口去重、限频日志与异步批量落盘；返回是否为新有效信号。
    pub fn ingest_remote_opportunity(&self, opp: ArbitrageOpportunity) -> bool {
        const CONTROL_DEDUP_PRUNE_WATERMARK: usize = 4_096;
        const CONTROL_DEDUP_RETENTION_MS: i64 = 300_000;
        const MAX_REMOTE_OPP_INFO_LOGS_PER_SEC: u64 = 6;
        static LOG_SEC_BUCKET: std::sync::atomic::AtomicU64 =
            std::sync::atomic::AtomicU64::new(0);
        static LOG_SEC_COUNT: std::sync::atomic::AtomicU64 =
            std::sync::atomic::AtomicU64::new(0);

        let now_ms = Utc::now().timestamp_millis();
        {
            let rk = opp.route_key.as_str();
            let (win_ms, jump_bps) = if rk.starts_with("quant_xs:") || rk.starts_with("quant_pair_mr:") {
                (180_000i64, dec!(3.5))
            } else if rk.starts_with("quant_breakout:") || rk.starts_with("quant_ml:") {
                (60_000i64, dec!(3.5))
            } else if rk.starts_with("quant_hl_cascade:")
                || rk.starts_with("quant_snapback:")
                || rk.starts_with("quant_bb_fade:")
            {
                (45_000i64, dec!(3.0))
            } else if rk.starts_with("quant_obi:")
                || rk.starts_with("quant_ofi:")
                || rk.starts_with("quant_grid:")
            {
                (20_000i64, dec!(2.5))
            } else if rk.starts_with("quant_as_mm:") {
                (12_000i64, dec!(2.0))
            } else if rk.starts_with("quant_mtf_cta:")
                || rk.starts_with("quant_oi_squeeze:")
                || rk.starts_with("quant_cvd_div:")
            {
                (60_000i64, dec!(5.0))
            } else if opp.strategy == StrategyKind::FundingRate {
                (FUNDING_SIGNAL_DEDUP_WINDOW_MS, FUNDING_SIGNAL_EDGE_JUMP_BPS)
            } else {
                (SIGNAL_DEDUP_WINDOW_MS, SIGNAL_EDGE_JUMP_BPS)
            };
            let mut dedup = self.signal_dedup.lock();
            if dedup.len() >= CONTROL_DEDUP_PRUNE_WATERMARK {
                dedup.retain(|_, (ts, _)| now_ms.saturating_sub(*ts) <= CONTROL_DEDUP_RETENTION_MS);
            }
            if let Some(&(prev_ms, prev_bps)) = dedup.get(&opp.route_key) {
                let elapsed = now_ms.saturating_sub(prev_ms);
                let delta = opp.effective_ranking_bps() - prev_bps;
                if elapsed < win_ms && delta < jump_bps {
                    return false;
                }
                let static_win = win_ms.max(60_000);
                if elapsed < static_win && delta.abs() < jump_bps {
                    return false;
                }
            }
            dedup.insert(opp.route_key.clone(), (now_ms, opp.effective_ranking_bps()));
        }

        let mut guard = self.telemetry.write();
        if guard
            .recent_opportunities
            .iter()
            .any(|prev| prev.id == opp.id)
        {
            return false;
        }
        guard.opportunities_detected += 1;
        let algo_key = classify_opportunity_algorithm_key(&opp);
        guard
            .algorithm_accumulators
            .entry(algo_key)
            .or_default()
            .observe(&opp);
        if guard.recent_opportunities.len() >= 60 {
            guard.recent_opportunities.pop_back();
        }
        guard.recent_opportunities.push_front(opp.clone());
        drop(guard);

        self.audit_store.persist_opportunity(&opp);

        let sec_now = (now_ms.max(0) as u64) / 1_000;
        let prev_sec = LOG_SEC_BUCKET.swap(sec_now, Ordering::Relaxed);
        let seq_in_sec = if prev_sec != sec_now {
            LOG_SEC_COUNT.store(1, Ordering::Relaxed);
            1
        } else {
            LOG_SEC_COUNT.fetch_add(1, Ordering::Relaxed) + 1
        };
        if seq_in_sec <= MAX_REMOTE_OPP_INFO_LOGS_PER_SEC {
            tracing::info!(
                strategy = ?opp.strategy,
                route = %opp.route_key,
                factor_score_bps = %opp.factor_score_bps,
                calibrated_ev_usd = ?opp.calibrated_ev_usd(),
                "捕获有效实时套利机会"
            );
        }
        if !self.is_worker_lease_mode() && tokio::runtime::Handle::try_current().is_ok() {
            self.backtest_lab
                .spawn_post_signal_decay_probe(opp, self.store.clone());
        }
        true
    }

    /// 判断当前管控面是否必须严格禁止本地直发交易所订单（实盘模式或工作节点租约模式下恒为 `true`）。
    pub fn should_delegate_live_orders_to_worker(&self) -> bool {
        self.config_mgr.get().execution_mode == ExecutionMode::Live || self.is_worker_lease_mode()
    }

    /// 以 `0600` 权限临时文件 + `sync_all` + 原子 `rename` 方式持久化已脱敏的 `runtime_config.toml`（磁盘零明文密钥）。
    /// 仅当内存中存在任意非空告警通道配置时顺带同步加密金库，防止无关参数热更新用空值覆盖既有告警凭据。
    pub fn persist_sanitized_runtime_config_atomic(&self) -> anyhow::Result<()> {
        if has_any_alert_channel(&self.config_mgr.get().alerts) {
            self.persist_alert_channels_vault_explicit();
        }
        let Some(target_path) = self.config_mgr.runtime_file_path() else {
            return Ok(());
        };
        let sanitized_toml = self.config_mgr.export_toml()?;
        crate::persistence::write_sanitized_toml_atomic(
            std::path::Path::new(&target_path),
            &sanitized_toml,
        )
    }

    /// 显式将当前告警通道凭据（含 `telegram_chat_id`）及告警开关加密写入治理状态金库。
    pub fn persist_alert_channels_vault_explicit(&self) {
        let alerts = self.config_mgr.get().alerts;
        let cipher = SecretCipher::from_env();
        let enc_field = |raw: &str| -> String {
            let trimmed = raw.trim();
            if trimmed.is_empty() || trimmed.contains("****") {
                String::new()
            } else {
                cipher.encrypt(trimmed).unwrap_or_default()
            }
        };
        let vault_json = serde_json::json!({
            "enabled": alerts.enabled,
            "feishu_webhook_url": enc_field(&alerts.feishu_webhook_url),
            "slack_webhook_url": enc_field(&alerts.slack_webhook_url),
            "telegram_bot_token": enc_field(&alerts.telegram_bot_token),
            "telegram_chat_id": enc_field(&alerts.telegram_chat_id),
            "notify_on_rollback": alerts.notify_on_rollback,
            "notify_on_circuit_breaker": alerts.notify_on_circuit_breaker,
            "notify_on_skew": alerts.notify_on_skew,
            "notify_on_kline_trial": alerts.notify_on_kline_trial,
            "notify_on_kline_screening": alerts.notify_on_kline_screening,
        });
        if let Ok(raw) = serde_json::to_string(&vault_json) {
            let _ = self.db.upsert_governance_state_json(
                "alerts_secrets_vault",
                Utc::now().timestamp_millis(),
                &raw,
            );
        }
    }

    /// 冷启动从治理状态表解密恢复告警通道密钥、Chat ID 与开关状态。
    fn restore_encrypted_alert_secrets(&self) {
        let Ok(Some(raw)) = self.db.load_governance_state_json("alerts_secrets_vault") else {
            return;
        };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
            return;
        };
        let cipher = SecretCipher::from_env();
        let dec_field = |key: &str| -> Option<String> {
            let raw_val = val.get(key)?.as_str()?.trim();
            if raw_val.is_empty() {
                return None;
            }
            if let Ok(plain) = cipher.decrypt(raw_val) {
                let trimmed = plain.trim();
                return (!trimmed.is_empty()).then(|| trimmed.to_string());
            }
            (!raw_val.starts_with("enc:") && !raw_val.contains("****"))
                .then(|| raw_val.to_string())
        };
        let feishu = dec_field("feishu_webhook_url");
        let slack = dec_field("slack_webhook_url");
        let tg_tok = dec_field("telegram_bot_token");
        let tg_chat = dec_field("telegram_chat_id");
        let _ = self.config_mgr.update_with(false, |cfg| {
            apply_restored_alert_field(&mut cfg.alerts.feishu_webhook_url, feishu.as_deref());
            apply_restored_alert_field(&mut cfg.alerts.slack_webhook_url, slack.as_deref());
            apply_restored_alert_field(&mut cfg.alerts.telegram_bot_token, tg_tok.as_deref());
            apply_restored_alert_field(&mut cfg.alerts.telegram_chat_id, tg_chat.as_deref());
            apply_restored_bool(&mut cfg.alerts.enabled, &val, "enabled");
            apply_restored_bool(&mut cfg.alerts.notify_on_rollback, &val, "notify_on_rollback");
            apply_restored_bool(
                &mut cfg.alerts.notify_on_circuit_breaker,
                &val,
                "notify_on_circuit_breaker",
            );
            apply_restored_bool(&mut cfg.alerts.notify_on_skew, &val, "notify_on_skew");
            apply_restored_bool(
                &mut cfg.alerts.notify_on_kline_trial,
                &val,
                "notify_on_kline_trial",
            );
            apply_restored_bool(
                &mut cfg.alerts.notify_on_kline_screening,
                &val,
                "notify_on_kline_screening",
            );
            Ok(())
        });
    }

    /// 一次性从历史 `config_versions` 恢复最近一条含未脱敏告警通道凭据的配置，写入加密金库并发送连通性测试消息。
    /// 返回结果绝不包含任何 Token、Chat ID 或 Webhook URL 原文。
    pub async fn restore_historical_alert_channels_and_test(
        &self,
    ) -> anyhow::Result<serde_json::Value> {
        let mut versions = self.db.load_config_versions(256)?;
        versions.sort_by_key(|a| std::cmp::Reverse(a.version));
        let mut recovered: Option<(u64, crate::config::AlertsConfig)> = None;
        for rec in &versions {
            let Ok(parsed) = toml::from_str::<crate::config::SystemConfig>(&rec.toml_snapshot)
            else {
                continue;
            };
            if has_valid_unmasked_alert_channel(&parsed.alerts) {
                recovered = Some((rec.version, parsed.alerts));
                break;
            }
        }
        let Some((src_ver, hist_alerts)) = recovered else {
            anyhow::bail!("No historical config version with unmasked alert channels was found");
        };
        self.config_mgr.update_with_note(
            false,
            "system",
            &format!("Restored alert channel configuration from historical v{src_ver}"),
            |cfg| {
                cfg.alerts.enabled = true;
                cfg.alerts.feishu_webhook_url = hist_alerts.feishu_webhook_url.clone();
                cfg.alerts.slack_webhook_url = hist_alerts.slack_webhook_url.clone();
                cfg.alerts.telegram_bot_token = hist_alerts.telegram_bot_token.clone();
                cfg.alerts.telegram_chat_id = hist_alerts.telegram_chat_id.clone();
                cfg.alerts.notify_on_kline_trial = true;
                cfg.alerts.notify_on_kline_screening = true;
                Ok(())
            },
        )?;
        self.persist_alert_channels_vault_explicit();
        self.persist_sanitized_runtime_config_atomic()?;
        let delivered = self
            .alert_mgr
            .verify_channels_and_emit_test(&self.config_mgr.get().alerts)
            .await
            .map_err(|e| anyhow::anyhow!(e))?;
        Ok(serde_json::json!({
            "ok": true,
            "restored_from_config_version": src_ver,
            "delivered_channels": delivered,
        }))
    }

    pub async fn close_hedged_position(
        &self,
        position_id: Uuid,
        reason: impl Into<String>,
    ) -> anyhow::Result<HedgedPosition> {
        let reason_str = reason.into();
        if self.should_delegate_live_orders_to_worker() {
            let hp = self
                .position_mgr
                .all_positions()
                .into_iter()
                .find(|p| p.id == position_id && p.status == crate::positions::PositionStatus::Open)
                .ok_or_else(|| anyhow::anyhow!("Open hedged position '{}' not found", position_id))?;
            let owner_id = hp.opening_strategy_ids.first().cloned();
            if let Some(ref inst_id) = owner_id {
                let _ = self.rule_engine.set_instance_pause_new_orders_with_cause(
                    inst_id,
                    true,
                    Some(crate::rules::PauseNewOrdersCause::ManualPositionUnwind),
                );
                let _ = self.reconcile_subscriptions();
                let _ = self.fleet.enqueue_strategy_unwind(
                    inst_id,
                    None,
                    Some(hp.short_venue()),
                    Some(hp.symbol.clone()),
                    true,
                    hp.long_instrument == InstrumentType::Spot,
                    dec!(50),
                    &reason_str,
                );
                if hp.long_instrument == InstrumentType::Perp && hp.exchange != hp.short_venue() {
                    let _ = self.fleet.enqueue_strategy_unwind(
                        inst_id,
                        None,
                        Some(hp.exchange),
                        Some(hp.symbol.clone()),
                        true,
                        false,
                        dec!(50),
                        &reason_str,
                    );
                }
            } else {
                let _ = self.fleet.enqueue_unwind_all_workers(
                    Some(hp.short_venue()),
                    Some(hp.symbol.clone()),
                    true,
                    hp.long_instrument == InstrumentType::Spot,
                    dec!(50),
                    &reason_str,
                );
            }
            let mut delegated = hp;
            delegated.close_reason = Some(format!(
                "Delegated to arb-worker UnwindPositions ({reason_str})"
            ));
            return Ok(delegated);
        }

        let (closed, close_report) = self
            .position_mgr
            .close_position_with_report(
                position_id,
                Arc::clone(&self.dynamic_executor),
                Some(&self.store),
                reason_str,
            )
            .await?;
        if let Some(inst_id) = closed.opening_strategy_ids.first() {
            self.rule_engine
                .record_instance_execution(inst_id, &close_report, true);
        }
        self.record_execution(close_report);

        self.alert_mgr.emit(
            AlertSeverity::Info,
            "positions",
            format!(
                "Closed {} {} Hedged Position",
                closed.exchange, closed.symbol
            ),
            format!(
                "Dual-leg unwind completed. Realized Net PnL: ${:.4} (Funding: ${:.4})",
                closed.net_pnl_usd, closed.accrued_funding_usd
            ),
        );
        Ok(closed)
    }

    pub fn settle_open_funding(&self) -> Decimal {
        let open_before = self.position_mgr.all_positions();
        let collected = self
            .position_mgr
            .settle_funding_interval(&self.store, &self.portfolio);
        if !collected.is_zero() {
            let first_open = open_before
                .into_iter()
                .find(|p| p.status == crate::positions::PositionStatus::Open);
            if let Some(p) = first_open {
                self.oms
                    .record_funding_settlement(p.exchange, &p.symbol, collected);
            } else {
                self.oms
                    .record_funding_settlement(ExchangeId::Okx, "ETH/USDT", collected);
            }

            let mut guard = self.telemetry.write();
            guard.cumulative_pnl_usd = (guard.cumulative_pnl_usd + collected).round_dp(4);
            if guard.cumulative_pnl_usd > guard.peak_pnl_usd {
                guard.peak_pnl_usd = guard.cumulative_pnl_usd;
            }
            let dd = (guard.peak_pnl_usd - guard.cumulative_pnl_usd).max(Decimal::ZERO);
            let cum = guard.cumulative_pnl_usd;
            guard.pnl_curve.push_back(PnlPoint {
                timestamp_ms: Utc::now().timestamp_millis(),
                cumulative_pnl_usd: cum,
                drawdown_usd: dd,
            });
        }
        collected
    }

    pub fn trigger_rollback_demo(&self) {
        self.paper_executor.arm_one_shot_leg_failure(1);
        self.risk_engine.clear_cooldown();
        self.sim_controller.inject(
            InjectedScenario::SpatialDislocation {
                symbol: "BTC/USDT".to_string(),
                cheap_exchange: ExchangeId::Binance,
                rich_exchange: ExchangeId::Okx,
                spread_bps: Decimal::new(42, 0),
            },
            1_800,
        );
    }

    pub fn clear_telemetry_history(&self) {
        self.oms.reset();
        self.rule_engine.clear_runtime_telemetry();
        let _ = self.db.clear_opportunities();
        let mut guard = self.telemetry.write();
        guard.opportunities_detected = 0;
        guard.trades_filled = 0;
        guard.trades_rolled_back = 0;
        guard.winning_trades = 0;
        guard.gross_wins_usd = Decimal::ZERO;
        guard.gross_losses_usd = Decimal::ZERO;
        guard.cumulative_calibrated_ev_usd = Decimal::ZERO;
        guard.cumulative_pnl_usd = Decimal::ZERO;
        guard.cumulative_fees_usd = Decimal::ZERO;
        guard.peak_pnl_usd = Decimal::ZERO;
        guard.max_drawdown_usd = Decimal::ZERO;
        guard.last_latency_us = 0;
        guard.total_latency_us = 0;
        guard.recent_opportunities.clear();
        guard.algorithm_accumulators.clear();
        guard.recent_executions.clear();
        guard.pnl_curve.clear();
        guard.pnl_curve.push_back(PnlPoint {
            timestamp_ms: Utc::now().timestamp_millis(),
            cumulative_pnl_usd: Decimal::ZERO,
            drawdown_usd: Decimal::ZERO,
        });
    }


    /// 标记控制面状态已变更，交由后台 RCU 节流定时器按 `500ms` 窗口合并刷新，避免高频集群 RPC 同步阻塞事件循环。
    pub fn mark_rcu_dirty(&self) {
        self.rcu_dirty.store(true, Ordering::Release);
    }

    /// 返回最近一次单趟预序列化的脱敏只读观测快照 JSON（冷启动缓存为空时立即构建一次）。
    pub fn latest_desk_snapshot_json(&self) -> Arc<String> {
        {
            let cached = self.cached_desk_snapshot_json.read();
            if !cached.is_empty() {
                return Arc::clone(&cached);
            }
        }
        self.publish_rcu_snapshot();
        Arc::clone(&self.cached_desk_snapshot_json.read())
    }

    /// 按需发布 RCU 快照：存在活跃订阅者时按 `1,000ms` 常规刷新（置脏时最快 `500ms` 合并刷新）；
    /// 无任何订阅者时自动降频至 `5,000ms` 低功耗维护，彻底消除高频全量 JSON 序列化风暴。
    pub fn publish_rcu_snapshot_on_demand(&self) {
        const DIRTY_MIN_INTERVAL_MS: i64 = 500;
        const ACTIVE_MIN_INTERVAL_MS: i64 = 1_000;
        const IDLE_REFRESH_INTERVAL_MS: i64 = 5_000;

        let now_ms = Utc::now().timestamp_millis();
        let last_ms = self.last_rcu_publish_ms();
        let elapsed_ms = now_ms.saturating_sub(last_ms);
        let has_subs = self.cluster.rcu_broadcaster.subscriber_count() > 0;
        let cache_empty = self.cluster.rcu_broadcaster.latest_cached_json().is_empty()
            || self.cached_desk_snapshot_json.read().is_empty();
        if cache_empty {
            self.publish_rcu_snapshot();
            return;
        }
        let is_dirty = self.rcu_dirty.load(Ordering::Acquire);
        let should_publish = (is_dirty && elapsed_ms >= DIRTY_MIN_INTERVAL_MS)
            || (has_subs && elapsed_ms >= ACTIVE_MIN_INTERVAL_MS)
            || elapsed_ms >= IDLE_REFRESH_INTERVAL_MS;
        if should_publish {
            self.publish_rcu_snapshot();
        }
    }

    /// 返回控制面当前启动纪元唯一标识。
    pub fn boot_epoch_id(&self) -> &str {
        &self.boot_epoch_id
    }

    /// 返回最近一次通过 RCU 广播发布的管理台快照单调序列号。
    pub fn last_rcu_snapshot_seq(&self) -> u64 {
        self.last_rcu_snapshot_seq.load(Ordering::Relaxed)
    }

    /// 原子分配下一帧只读观测快照顶层单调水位。
    pub fn next_desk_snapshot_watermark(
        &self,
        generated_at_ms: i64,
    ) -> arb_types::DeskPublicSnapshotWatermark {
        let seq = self.desk_snapshot_seq.fetch_add(1, Ordering::Relaxed);
        arb_types::DeskPublicSnapshotWatermark {
            boot_epoch_id: self.boot_epoch_id.clone(),
            snapshot_seq: seq,
            generated_at_ms,
        }
    }

    /// 单趟构建大盘快照并同步预序列化管理端与只读观测端共享 `Arc<String>` JSON 帧（RCU 模式），
    /// 通过 `rcu_publish_lock` + `last_rcu_snapshot_seq` 单调水位守卫彻底根除并发慢线程以旧 `snapshot_seq` 倒退覆盖新快照。
    pub fn publish_rcu_snapshot(&self) {
        let _publish_guard = self.rcu_publish_lock.lock();
        let now_ms = Utc::now().timestamp_millis();
        self.rcu_dirty.store(false, Ordering::Release);
        self.last_rcu_publish_ms.store(now_ms, Ordering::Relaxed);
        let snap = self.dashboard_snapshot();
        let _ = self.publish_rcu_snapshot_locked(snap, now_ms);
    }

    /// 尝试发布预先组装的大盘快照帧：若 `snap.snapshot_seq <= last_rcu_snapshot_seq` 则直接拒绝倒退并返回 `false`。
    pub fn try_publish_rcu_snapshot_frame(&self, snap: DashboardStatePayload) -> bool {
        let _publish_guard = self.rcu_publish_lock.lock();
        let now_ms = snap.generated_at_ms.max(Utc::now().timestamp_millis());
        self.publish_rcu_snapshot_locked(snap, now_ms)
    }

    fn publish_rcu_snapshot_locked(&self, snap: DashboardStatePayload, now_ms: i64) -> bool {
        let prev_seq = self.last_rcu_snapshot_seq.load(Ordering::Acquire);
        if snap.snapshot_seq <= prev_seq {
            return false;
        }
        let total_books = snap.books.len();
        let watermark = self.next_desk_snapshot_watermark(now_ms);
        let mut desk_model =
            crate::web::desk_read_model::build_desk_public_read_model_with_watermark(
                &snap, watermark,
            );
        if let Ok(mut desk_json) = serde_json::to_string(&desk_model) {
            if desk_json.len() > 2 * 1024 * 1024 {
                desk_model.books.truncate(60);
                desk_model.recent_opportunities.truncate(40);
                desk_model.recent_executions.truncate(40);
                if let Ok(shrunk) = serde_json::to_string(&desk_model) {
                    desk_json = shrunk;
                }
            }
            *self.cached_desk_snapshot_json.write() = Arc::new(desk_json);
        }
        if let Ok(json_frame) = serde_json::to_string(&snap) {
            self.last_rcu_snapshot_seq
                .store(snap.snapshot_seq, Ordering::Release);
            self.cluster
                .rcu_broadcaster
                .publish_frame(json_frame, total_books);
            let published_arc = self.cluster.rcu_broadcaster.latest_cached_json();
            self.scoped_ws_frame_cache.write().bind_published_frame(
                published_arc,
                &snap.boot_epoch_id,
                snap.snapshot_seq,
                snap.generated_at_ms,
            );
            return true;
        }
        false
    }

    /// 返回最近一次发布 RCU 快照帧的毫秒级时间戳，用于定时循环防抖与新连接新鲜度校验。
    pub fn last_rcu_publish_ms(&self) -> i64 {
        self.last_rcu_publish_ms.load(Ordering::Relaxed)
    }

    /// Spawns (or hot-restarts on shard resize) the `N` consistent-hash partitioned strategy shard worker tasks.
    pub fn spawn_partitioned_shard_workers(&self) {
        if self.config_mgr.get_arc().cluster.node_role == crate::types::NodeRole::ControlPlane {
            return;
        }
        let mut guard = self.shard_worker_handles.lock();
        for old in guard.drain(..) {
            old.abort();
        }

        let mailboxes = self.cluster.mailboxes();
        for mailbox in mailboxes {
            let eng = self.clone();
            let jh = tokio::spawn(async move {
                loop {
                    let dirty_batch = mailbox.wait_for_dirty_batch(32).await;
                    if dirty_batch.is_empty() {
                        continue;
                    }
                    let t0 = std::time::Instant::now();
                    eng.evaluate_shard_dirty_batch(&dirty_batch).await;
                    let elapsed_us = t0.elapsed().as_micros() as u64;
                    mailbox.record_batch_evaluated(dirty_batch.len() as u64, elapsed_us);
                }
            });
            guard.push(jh.abort_handle());
        }
    }

    pub fn spawn_loop(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        self.sync_cluster_index();
        let sys_cfg = self.config_mgr.get();
        let wal_tel = self.audit_store.start_async_wal_pipeline(
            sys_cfg.cluster.wal_queue_capacity,
            sys_cfg.cluster.wal_batch_size,
            sys_cfg.cluster.wal_flush_interval_ms,
        );
        self.cluster.attach_wal_telemetry(wal_tel);
        self.publish_rcu_snapshot();
        self.spawn_partitioned_shard_workers();

        let engine = self.clone();
        tokio::spawn(async move {
            let mut rx = engine.store.subscribe();
            let ws_ms = engine.config_mgr.get().server.ws_push_interval_ms.max(500);
            let mut rcu_timer = tokio::time::interval(Duration::from_millis(ws_ms));
            let mut mtm_timer = tokio::time::interval(Duration::from_secs(1));
            let mut funding_timer = tokio::time::interval(Duration::from_secs(45));
            funding_timer.tick().await;

            info!(
                shards = engine.cluster.shard_count(),
                role = ?engine.cluster.active_role,
                "ArbitrageOS v2.0 4-Plane Partitioned Runtime (O(1) Router + Conflating Shards + Async WAL + RCU Broadcaster) started"
            );

            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        let mut guard = engine.shard_worker_handles.lock();
                        for h in guard.drain(..) {
                            h.abort();
                        }
                        break;
                    }
                    evt_res = rx.recv() => {
                        match evt_res {
                            Ok(MarketEvent::OrderBookUpdated(key)) => {
                                engine.cluster.route_dirty_symbol(&key.symbol);
                            }
                            Ok(MarketEvent::FundingUpdated(_, symbol)) => {
                                engine.cluster.route_dirty_symbol(&symbol);
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                        // Drain any immediately buffered events in O(1) into ConflatingShardMailboxes
                        while let Ok(ev) = rx.try_recv() {
                            match ev {
                                MarketEvent::OrderBookUpdated(k) => engine.cluster.route_dirty_symbol(&k.symbol),
                                MarketEvent::FundingUpdated(_, s) => engine.cluster.route_dirty_symbol(&s),
                            }
                        }
                    }
                    _ = rcu_timer.tick() => {
                        const RCU_TIMER_COALESCE_WINDOW_MS: i64 = 900;
                        if engine.cluster.rcu_broadcaster.subscriber_count() > 0 {
                            let elapsed_ms = Utc::now()
                                .timestamp_millis()
                                .saturating_sub(engine.last_rcu_publish_ms());
                            if elapsed_ms >= RCU_TIMER_COALESCE_WINDOW_MS {
                                engine.publish_rcu_snapshot();
                            }
                        }
                    }
                    _ = mtm_timer.tick() => {
                        let _ = engine.rule_engine.flush_dirty_persistence_outbox();
                        let auto_exit_ids = engine.position_mgr.mark_to_market(
                            &engine.store,
                            engine.config_mgr.get().strategies.funding.auto_exit_annualized_yield_pct,
                        );
                        for pos_id in auto_exit_ids {
                            let _ = engine
                                .close_hedged_position(
                                    pos_id,
                                    "Auto-lifecycle unwind: funding APR below threshold or Perp Liquidation Shield (<15% dist)",
                                )
                                .await;
                        }
                    }
                    _ = funding_timer.tick() => {
                        if engine.config_mgr.get().execution_mode == ExecutionMode::Paper
                            && engine.position_mgr.open_count() > 0
                        {
                            let _ = engine.settle_open_funding();
                        }
                    }
                }
            }
        })
    }

    /// Evaluates ONLY the dirty symbols assigned to a single consistent-hash shard inside fault-isolated sandboxes.
    pub async fn evaluate_shard_dirty_batch(&self, dirty_symbols: &[String]) {
        if self.config_mgr.get_arc().cluster.node_role == crate::types::NodeRole::ControlPlane {
            return;
        }
        let now_ms = Utc::now().timestamp_millis();
        let active_rule_syms: Vec<String> = self
            .rule_engine
            .list_rules()
            .into_iter()
            .filter(|r| r.enabled)
            .map(|r| r.symbol)
            .collect();
        let discovered_cycles = discover_triangular_cycles(&active_rule_syms, &["USDT"]);

        let spec_provider = crate::rules::CatalogMarketSpecProvider(self.catalog.clone());
        let (opportunities, caught_panics) =
            self.strategy_engine.scan_dirty_batch_with_specs_sandboxed(
                dirty_symbols,
                &self.cluster,
                &discovered_cycles,
                &self.store,
                Some(&self.portfolio),
                None,
                Some(&spec_provider),
                now_ms,
            );

        for (sandbox_id, panic_msg) in caught_panics {
            self.alert_mgr.emit(
                AlertSeverity::Critical,
                "strategy_sandbox_panic",
                format!("Strategy Sandbox Quarantined ({})", sandbox_id),
                format!(
                    "catch_unwind isolated fatal panic without crashing worker shard: {}",
                    panic_msg
                ),
            );
        }

        if !opportunities.is_empty() {
            self.process_detected_opportunities(opportunities, now_ms)
                .await;
        }
    }

    pub async fn evaluate_step(&self) {
        if self.config_mgr.get_arc().cluster.node_role == crate::types::NodeRole::ControlPlane {
            return;
        }
        let now_ms = Utc::now().timestamp_millis();
        let sys_cfg = self.config_mgr.get();

        // 1. Mark-to-market open Spot-Perp positions & execute auto-exits (yield collapse OR <15% liquidation distance!)
        let auto_exit_ids = self.position_mgr.mark_to_market(
            &self.store,
            sys_cfg.strategies.funding.auto_exit_annualized_yield_pct,
        );
        for pos_id in auto_exit_ids {
            let _ = self
                .close_hedged_position(
                    pos_id,
                    "Auto-lifecycle unwind: funding APR below threshold or Perp Liquidation Shield (<15% dist)",
                )
                .await;
        }

        // 2. Scan active strategies + any extra enabled SymbolRoutingRule symbols (e.g. ARB/USDT)
        let spec_provider = crate::rules::CatalogMarketSpecProvider(self.catalog.clone());
        let mut opportunities = self.strategy_engine.scan_all_with_specs(
            &self.store,
            Some(&self.portfolio),
            None,
            Some(&spec_provider),
            now_ms,
        );

        if sys_cfg.strategies.spatial.enabled {
            let extra_rule_symbols: Vec<String> = self
                .rule_engine
                .list_rules()
                .into_iter()
                .filter(|r| {
                    r.enabled
                        && r.symbol.ends_with("/USDT")
                        && !sys_cfg.strategies.spatial.symbols.contains(&r.symbol)
                })
                .map(|r| r.symbol)
                .collect();

            if !extra_rule_symbols.is_empty() {
                let mut ext_spatial = sys_cfg.strategies.spatial.clone();
                ext_spatial.symbols = extra_rule_symbols;
                let extra_opps = self
                    .strategy_engine
                    .spatial_detector()
                    .evaluate_config_with_specs(
                        &ext_spatial,
                        &self.store,
                        &sys_cfg.exchanges,
                        Some(&self.portfolio),
                        Some(&spec_provider),
                        now_ms,
                    );
                opportunities.extend(extra_opps);
                opportunities.sort_by_key(|a| std::cmp::Reverse(a.effective_ranking_bps()));
            }
        }

        if !self.is_worker_lease_mode() && self.fleet.online_worker_count() == 0 {
            let mut quant_syms = sys_cfg.symbols.clone();
            for r in self.rule_engine.list_rules() {
                if r.enabled && r.symbol.ends_with("/USDT") && !quant_syms.contains(&r.symbol) {
                    quant_syms.push(r.symbol);
                }
            }
            if let Some((feature_snaps, quant_signals)) = self.quant_engine.poll_cycle(
                &quant_syms,
                &self.store,
                &sys_cfg.exchanges,
                &self.portfolio,
                now_ms,
            ) {
                self.feature_collector
                    .ingest_snapshots(&feature_snaps, now_ms);
                opportunities.extend(quant_signals);
            }
        }

        if !opportunities.is_empty() {
            self.process_detected_opportunities(opportunities, now_ms)
                .await;
        }
    }

    async fn process_detected_opportunities(
        &self,
        mut opportunities: Vec<ArbitrageOpportunity>,
        now_ms: i64,
    ) {
        let sys_cfg = self.config_mgr.get();

        // Filter through granular SymbolRoutingRule Matrix (Spot/Perp account mapping, directional blocks, spread overrides)
        opportunities.retain(|opp| {
            self.rule_engine
                .rule_allows_opportunity(opp, &self.account_registry)
        });

        let active_instances = self.rule_engine.list_instances();
        if !active_instances.is_empty() {
            opportunities.retain(|opp| {
                active_instances
                    .iter()
                    .any(|inst| inst.matches_opportunity(opp, Some(&self.account_registry)))
            });
        }

        if opportunities.is_empty() {
            return;
        }

        let mut newly_logged: Vec<ArbitrageOpportunity> = Vec::new();
        {
            let mut guard = self.telemetry.write();
            for opp in opportunities.iter().take(3) {
                let recently_logged = guard.recent_opportunities.iter().take(6).any(|prev| {
                    prev.route_key == opp.route_key
                        && crate::types::is_signal_suppressed_by_dedup(
                            opp.resolved_algorithm(),
                            opp.is_reduce_only_exit(),
                            prev.detected_at_ms,
                            prev.effective_ranking_bps(),
                            now_ms,
                            opp.effective_ranking_bps(),
                        )
                });
                if !recently_logged {
                    guard.opportunities_detected += 1;
                    let algo_key = classify_opportunity_algorithm_key(opp);
                    guard
                        .algorithm_accumulators
                        .entry(algo_key)
                        .or_default()
                        .observe(opp);
                    if guard.recent_opportunities.len() >= 60 {
                        guard.recent_opportunities.pop_back();
                    }
                    guard.recent_opportunities.push_front(opp.clone());
                    newly_logged.push(opp.clone());
                }
            }
        }
        for opp in &newly_logged {
            self.audit_store.persist_opportunity(opp);
            self.rule_engine.observe_opportunity_for_instances(
                opp,
                Some(&self.account_registry),
                None,
                false,
            );
        }

        if self.is_paused() || self.should_delegate_live_orders_to_worker() {
            return;
        }

        for mut opp in opportunities.into_iter().take(3) {
            if opp.strategy == StrategyKind::FundingRate
                && self.position_mgr.funding_open_count()
                    >= sys_cfg.strategies.funding.max_open_positions
            {
                continue;
            }

            let primary_sym = opp
                .legs
                .first()
                .map(|l| l.symbol.clone())
                .unwrap_or_default();

            // Match 3D (Exchange/Account × Symbol × StrategyArchetype) StrategyInstances
            let matching_insts: Vec<&StrategyInstance> = active_instances
                .iter()
                .filter(|inst| inst.matches_opportunity(&opp, Some(&self.account_registry)))
                .collect();

            let mut matched_live_instance_id: Option<String> = None;
            if matching_insts.is_empty()
                && (!active_instances.is_empty() || self.is_worker_lease_mode())
            {
                continue;
            }
            if !matching_insts.is_empty() {
                let live_inst = matching_insts.iter().find(|i| {
                    !i.pause_new_orders
                        && matches!(
                            i.stage,
                            InstanceLifecycleStage::CanaryLive
                                | InstanceLifecycleStage::ProductionLive
                        )
                });
                if let Some(inst) = live_inst {
                    matched_live_instance_id = Some(inst.instance_id.clone());
                    let target_usd = if inst.stage == InstanceLifecycleStage::CanaryLive {
                        if inst.order_notional_usd > Decimal::ZERO {
                            inst.order_notional_usd.min(dec!(250))
                        } else {
                            dec!(250)
                        }
                    } else if inst.order_notional_usd > Decimal::ZERO {
                        inst.order_notional_usd
                    } else {
                        opp.notional_usd
                    };

                    if target_usd > Decimal::ZERO
                        && opp.notional_usd > Decimal::ZERO
                        && (target_usd - opp.notional_usd).abs() > dec!(0.01)
                    {
                        let scale = target_usd / opp.notional_usd;
                        opp.notional_usd = target_usd.round_dp(2);
                        for leg in &mut opp.legs {
                            leg.quantity = (leg.quantity * scale).round_dp(6);
                        }
                    }
                    if sys_cfg.execution_mode == ExecutionMode::Live && !opp.is_reduce_only_exit() {
                        let synth_lease = crate::types::StrategyAssignmentLease {
                            instance_id: inst.instance_id.clone(),
                            strategy_name: inst.name.clone(),
                            archetype_key: inst.archetype.as_key().to_string(),
                            stage_key: match inst.stage {
                                InstanceLifecycleStage::CanaryLive => "canary_live",
                                InstanceLifecycleStage::ProductionLive => "production_live",
                                InstanceLifecycleStage::ShadowPaper => "shadow_paper",
                                InstanceLifecycleStage::Backtest => "backtest",
                            }
                            .to_string(),
                            assigned_node_id: None,
                            pinned_node_id: None,
                            placement_policy: crate::types::PlacementPolicy::LatencyAffinity,
                            primary_venue_affinity: ExchangeId::Binance,
                            lease_epoch: 1,
                            lease_expires_at_ms: now_ms + 30_000,
                            lease_ttl_remaining_ms: 30_000,
                            symbols: inst.symbols.clone(),
                            account_ids: inst.account_ids.clone(),
                            primary_exchange: None,
                            target_exchanges: Vec::new(),
                            allowed_exchanges: Vec::new(),
                            depth_tier_key: "bbo".to_string(),
                            min_net_spread_bps: inst.min_net_spread_bps,
                            order_notional_usd: inst.order_notional_usd,
                            allocated_capital_usd: inst.allocated_capital_usd,
                            enabled: inst.enabled,
                            max_loss_usd: inst.max_loss_usd,
                            remaining_loss_budget_usd: None,
                            target_leverage: inst.effective_target_leverage(),
                            pause_new_orders: inst.pause_new_orders,
                            approved_model_hash: inst.approved_model_hash.clone(),
                            approved_cost_model_version: inst.approved_cost_model_version.clone(),
                            kline_live_seal: inst.kline_live_seal.clone(),
                            claimed_accounts: std::collections::BTreeMap::new(),
                            symbol_routing_rules: Vec::new(),
                        };
                        let mut hash_inputs = Vec::with_capacity(opp.legs.len());
                        let mut all_books_fresh = !opp.legs.is_empty();
                        for l in &opp.legs {
                            if let Some(b) = self.store.get_book(l.exchange, &l.symbol, l.instrument) {
                                if now_ms.saturating_sub(b.timestamp_ms)
                                    > sys_cfg.risk.max_book_staleness_ms
                                {
                                    all_books_fresh = false;
                                }
                                if let (Some(bid), Some(ask)) = (b.best_bid(), b.best_ask()) {
                                    hash_inputs.push(crate::types::LegBookHashInput {
                                        exchange: l.exchange,
                                        symbol: l.symbol.clone(),
                                        instrument: l.instrument,
                                        best_bid: bid.price,
                                        best_ask: ask.price,
                                        sequence: b.sequence,
                                        book_ts_ms: b.timestamp_ms,
                                    });
                                } else {
                                    all_books_fresh = false;
                                }
                            } else {
                                all_books_fresh = false;
                            }
                        }
                        let expected_snapshot_hash = all_books_fresh
                            .then(|| crate::types::compute_opportunity_snapshot_hash(&opp, &hash_inputs));
                        let health = crate::types::DataHealth {
                            all_books_fresh,
                            max_observed_book_age_ms: 0,
                            max_allowed_book_age_ms: sys_cfg.risk.max_book_staleness_ms,
                            latest_recv_ts_ms: now_ms,
                            fx_rates_valid: opp.legs.iter().all(|l| {
                                self.store
                                    .try_venue_quote_to_usdt_rate_at(
                                        l.exchange,
                                        &l.symbol,
                                        l.instrument,
                                        now_ms,
                                    )
                                    .is_some()
                            }),
                            active_regime: crate::types::classify_live_book_regime(&hash_inputs),
                            expected_snapshot_hash,
                            active_strategy_code_sha256: Some(
                                arb_strategy::strategy_code_fingerprint(opp.resolved_algorithm()),
                            ),
                            active_runtime_strategy_cfg_sha256: Some(
                                sys_cfg
                                    .strategies
                                    .runtime_decision_fingerprint(opp.resolved_algorithm()),
                            ),
                        };
                        let vstore = self.rule_engine.validation_store_snapshot();
                        if crate::types::entry_admission(&opp, now_ms, &synth_lease, &vstore, &health)
                            .is_err()
                        {
                            continue;
                        }
                    }
                } else {
                    // Only ShadowPaper / Backtest instances matched: run live 50ms/150ms Alpha Decay probe without sending orders!
                    for s_inst in matching_insts
                        .iter()
                        .filter(|i| i.stage == InstanceLifecycleStage::ShadowPaper)
                    {
                        self.rule_engine
                            .record_shadow_signal_observed(&s_inst.instance_id);
                    }
                    self.backtest_lab
                        .spawn_post_signal_decay_probe(opp, self.store.clone());
                    continue;
                }
            }

            // Apply SSOT Dual-Leg Step & Spot Fee-in-Base Gross-Up Realignment for same-symbol 2-leg routes
            let mut pending_dust: Option<(ExchangeId, String, Decimal)> = None;
            if !opp.is_reduce_only_exit()
                && opp.legs.len() == 2
                && opp.legs[0].symbol.eq_ignore_ascii_case(&opp.legs[1].symbol)
                && opp.legs[0].side != opp.legs[1].side
            {
                let buy_idx = if opp.legs[0].side == crate::types::Side::Buy {
                    0
                } else {
                    1
                };
                let sell_idx = 1 - buy_idx;
                let buy_leg = opp.legs[buy_idx].clone();
                let sell_leg = opp.legs[sell_idx].clone();
                if let (Some(b_cat), Some(s_cat)) = (
                    self.catalog
                        .get(buy_leg.exchange, &buy_leg.symbol, buy_leg.instrument),
                    self.catalog
                        .get(sell_leg.exchange, &sell_leg.symbol, sell_leg.instrument),
                ) {
                    let (Some(b_fx), Some(s_fx)) = (
                        self.store
                            .try_venue_quote_to_usdt_rate_at(
                                buy_leg.exchange,
                                &buy_leg.symbol,
                                buy_leg.instrument,
                                now_ms,
                            )
                            .filter(|r| *r > Decimal::ZERO),
                        self.store
                            .try_venue_quote_to_usdt_rate_at(
                                sell_leg.exchange,
                                &sell_leg.symbol,
                                sell_leg.instrument,
                                now_ms,
                            )
                            .filter(|r| *r > Decimal::ZERO),
                    ) else {
                        continue;
                    };
                    let spot_buy_fee_rate = if buy_leg.instrument == InstrumentType::Spot {
                        sys_cfg
                            .exchanges
                            .taker_fee_rate_for(buy_leg.exchange, &buy_leg.symbol, InstrumentType::Spot)
                    } else {
                        Decimal::ZERO
                    };
                    let buy_spec = crate::types::StrategyMarketSpec::new(
                        b_cat.price_tick,
                        b_cat.qty_step,
                        b_cat.min_qty,
                        b_cat.min_notional_usd,
                        b_cat.contract_multiplier,
                    );
                    let sell_spec = crate::types::StrategyMarketSpec::new(
                        s_cat.price_tick,
                        s_cat.qty_step,
                        s_cat.min_qty,
                        s_cat.min_notional_usd,
                        s_cat.contract_multiplier,
                    );
                    let Some(aligned) = crate::types::realign_same_symbol_dual_leg_sizing(
                        crate::types::DualLegRealignInput {
                            buy_qty: buy_leg.quantity,
                            sell_qty: sell_leg.quantity,
                            buy_instrument: buy_leg.instrument,
                            spot_buy_fee_rate,
                            buy_price_usd: buy_leg.expected_price * b_fx,
                            sell_price_usd: sell_leg.expected_price * s_fx,
                            buy_spec,
                            sell_spec,
                        },
                    ) else {
                        continue;
                    };
                    opp.legs[buy_idx].quantity = aligned.buy_order_qty;
                    opp.legs[sell_idx].quantity = aligned.sell_order_qty;
                    opp.notional_usd =
                        (aligned.sell_order_qty * buy_leg.expected_price * b_fx).round_dp(2);
                    let fee_keep = if buy_leg.instrument == InstrumentType::Spot {
                        Decimal::ONE - spot_buy_fee_rate
                    } else {
                        Decimal::ONE
                    };
                    let dust =
                        ((aligned.buy_order_qty * fee_keep) - aligned.sell_order_qty).max(Decimal::ZERO);
                    if dust > Decimal::ZERO {
                        pending_dust =
                            Some((buy_leg.exchange, b_cat.base_asset.clone(), dust.round_dp(8)));
                    }
                }
            }

            // Serialize OMS validation + order dispatch across concurrent shards to prevent double-spending margin
            let _oms_lock = self.exec_gate.lock().await;
            // 在整组订单进入执行器前核验所有永续腿，避免一侧已成交才发现另一侧尚未就绪。
            if sys_cfg.execution_mode == ExecutionMode::Live && !self.fleet.permits_perp_entry(matched_live_instance_id.as_deref(), &opp) {
                continue;
            }
            if let Ok((risk_guard, pf_guard)) = self
                .risk_engine
                .validate_and_reserve_opportunity(&opp, &self.store, &self.portfolio, None, now_ms)
            {
                if matches!(
                    opp.strategy,
                    StrategyKind::Spatial | StrategyKind::Dislocation
                ) {
                    self.backtest_lab
                        .spawn_post_signal_decay_probe(opp.clone(), self.store.clone());
                }

                let apr_opt = opp.annualized_yield_pct.unwrap_or(Decimal::ZERO);
                let f_hours = opp
                    .legs
                    .iter()
                    .filter(|l| l.instrument == InstrumentType::Perp)
                    .filter_map(|l| {
                        self.catalog
                            .get(l.exchange, &primary_sym, InstrumentType::Perp)
                            .map(|s| s.funding_interval_hours)
                    })
                    .min()
                    .unwrap_or(8);

                let mut report = self.coordinator.execute_opportunity(&opp).await;
                report.execution_instance_id = matched_live_instance_id.clone();
                let _ = self.risk_engine.escrow_if_report_ambiguous(
                    &report,
                    Vec::new(),
                    risk_guard,
                    pf_guard,
                );
                if report.status == ExecutionStatus::Filled {
                    if let Some((d_ex, d_asset, d_qty)) = pending_dust {
                        self.oms.record_dust(d_ex, &d_asset, d_qty);
                    }
                    if opp.is_reduce_only_exit() {
                        self.position_mgr
                            .apply_worker_funding_close(&report, &self.store);
                    } else {
                        let filled_legs: Vec<crate::types::PlannedLeg> = report
                            .leg_results
                            .iter()
                            .filter(|l| l.success && !l.is_rollback && l.filled_qty > Decimal::ZERO)
                            .map(|l| crate::types::PlannedLeg {
                                leg_index: l.leg_index,
                                exchange: l.exchange,
                                symbol: l.symbol.clone(),
                                instrument: l.instrument,
                                side: l.side,
                                expected_price: l.avg_fill_price,
                                quantity: l.filled_qty,
                                client_order_id: None,
                                reduce_only: false,
                            })
                            .collect();
                        let rt_fees_bps = opp
                            .cost_breakdown
                            .map(|c| c.explicit_fee_bps())
                            .unwrap_or(opp.estimated_cost_bps);
                        self.quant_engine.record_filled_execution_for_paper(
                            &opp,
                            filled_legs,
                            rust_decimal::prelude::ToPrimitive::to_f64(&rt_fees_bps).unwrap_or(8.0),
                            report.timestamp_ms,
                        );
                        if report.strategy == StrategyKind::FundingRate {
                            self.position_mgr
                                .record_funding_entry_with_interval(&report, apr_opt, f_hours);
                        } else if opp.effective_position_lifecycle()
                            != crate::types::PositionLifecycle::None
                        {
                            self.position_mgr.record_hedged_opportunity_entry(
                                &opp,
                                &report,
                                &self.store,
                            );
                        }
                    }
                }
                if let Some(inst_id) = matched_live_instance_id {
                    self.rule_engine
                        .record_instance_execution(&inst_id, &report, true);
                }
                self.record_execution(report);
                let _ = self.evaluate_all_strategies_loss_protection().await;
                break;
            }
        }
    }

    /// 从持久化成交记录与权威资金费事件幂等重建规范闭环账本（`arb_v7_round_trips*`），并刷新全部策略实例投影卡片。
    pub fn rebuild_round_trip_ledger(
        &self,
        from_ms: Option<i64>,
    ) -> anyhow::Result<arb_ledger::LedgerRebuildReport> {
        let execs = self.db.load_all_executions_unbounded()?;
        let funding = self.db.load_round_trip_funding_events()?;
        self.rule_engine
            .rebuild_canonical_ledger_from_history(&execs, &funding, from_ms)
            .map_err(|e| anyhow::anyhow!("round-trip ledger rebuild failed: {e}"))
    }

    pub fn record_execution(&self, report: ExecutionReport) {
        if !self
            .rule_engine
            .is_execution_persisted_or_queued(&report.execution_id)
        {
            self.rule_engine
                .persist_standalone_execution_or_enqueue(&report);
        }
        self.oms.record_execution_attribution(&report);
        let _ = self.evaluate_protected_nav_drawdown_usd();
        let sys_cfg = self.config_mgr.get();

        let (tripped_dd, current_dd) = {
            let mut guard = self.telemetry.write();
            match report.status {
                ExecutionStatus::Filled => guard.trades_filled += 1,
                ExecutionStatus::RolledBack | ExecutionStatus::RollbackFailed => {
                    guard.trades_rolled_back += 1;
                }
                ExecutionStatus::RejectedByRisk => {}
            }

            if report.realized_pnl_usd > Decimal::ZERO {
                guard.winning_trades += 1;
                guard.gross_wins_usd += report.realized_pnl_usd;
            } else if report.realized_pnl_usd < Decimal::ZERO {
                guard.gross_losses_usd += report.realized_pnl_usd.abs();
            }

            if let Some(ev) = report.calibrated_ev_usd.filter(|v| *v > Decimal::ZERO) {
                guard.cumulative_calibrated_ev_usd += ev;
            }

            guard.cumulative_pnl_usd =
                (guard.cumulative_pnl_usd + report.realized_pnl_usd).round_dp(4);
            guard.cumulative_fees_usd =
                (guard.cumulative_fees_usd + report.total_fees_usd).round_dp(4);

            if guard.cumulative_pnl_usd > guard.peak_pnl_usd {
                guard.peak_pnl_usd = guard.cumulative_pnl_usd;
            }
            let drawdown = (guard.peak_pnl_usd - guard.cumulative_pnl_usd).max(Decimal::ZERO);
            if drawdown > guard.max_drawdown_usd {
                guard.max_drawdown_usd = drawdown;
            }

            guard.last_latency_us = report.total_latency_us;
            guard.total_latency_us += report.total_latency_us;

            let cum_pnl = guard.cumulative_pnl_usd;
            let ts = report.timestamp_ms;

            if guard.pnl_curve.len() >= 180 {
                guard.pnl_curve.pop_front();
            }
            guard.pnl_curve.push_back(PnlPoint {
                timestamp_ms: ts,
                cumulative_pnl_usd: cum_pnl,
                drawdown_usd: drawdown.round_dp(4),
            });

            if guard.recent_executions.len() >= 60 {
                guard.recent_executions.pop_back();
            }
            guard.recent_executions.push_front(report.clone());

            let effective_dd_limit = sys_cfg.risk.max_daily_drawdown_usd.min(
                self.risk_engine
                    .master_ceiling()
                    .ceiling_max_daily_drawdown_usd,
            );

            (drawdown >= effective_dd_limit, drawdown)
        };

        if matches!(
            report.status,
            ExecutionStatus::RolledBack | ExecutionStatus::RollbackFailed
        ) {
            self.observability.record_execution_error(
                &format!("{:?}", report.strategy),
                format!("单腿执行异常回滚: {}", report.notes),
            );
        }
        if matches!(
            report.status,
            ExecutionStatus::RolledBack | ExecutionStatus::RollbackFailed
        ) && sys_cfg.alerts.notify_on_rollback
        {
            self.alert_mgr.emit(
                AlertSeverity::Warning,
                "execution_rollback",
                format!("Emergency Single-Leg Unwind ({:?})", report.strategy),
                format!(
                    "{} | Net Scratch PnL: ${:.4}",
                    report.notes, report.realized_pnl_usd
                ),
            );
        }

        if tripped_dd && !self.risk_engine.is_circuit_breaker_active() {
            let msg = format!(
                "Session trading drawdown ${:.2} exceeded max_daily_drawdown_usd limit ${:.2}",
                current_dd, sys_cfg.risk.max_daily_drawdown_usd
            );
            self.risk_engine.trip_circuit_breaker(msg.clone());
            self.persist_risk_governance_state();
            self.fleet.enqueue_emergency_kill_switch_all(true, &msg);
            self.alert_mgr.emit(
                AlertSeverity::Critical,
                "daily_drawdown_stop",
                "Daily Max Drawdown Kill-Switch Triggered",
                msg,
            );
        } else if self.risk_engine.is_circuit_breaker_active()
            && sys_cfg.alerts.notify_on_circuit_breaker
            && matches!(
                report.status,
                ExecutionStatus::RolledBack | ExecutionStatus::RollbackFailed
            )
        {
            self.alert_mgr.emit(
                AlertSeverity::Critical,
                "circuit_breaker",
                "Risk Circuit Breaker Engaged",
                "Automated order dispatch halted due to consecutive leg failures",
            );
        }
    }

    /// 在极短临界区内拷贝控制面遥测指标与近期队列并立即释放 `telemetry` 读锁，防止后续跨模块快照产生重入死锁。
    fn read_telemetry_snapshot_slice(&self) -> TelemetrySnapshotSlice {
        let guard = self.telemetry.read();
        let total_execs = guard.trades_filled + guard.trades_rolled_back;
        let avg_latency_us = guard.total_latency_us.checked_div(total_execs).unwrap_or(0);
        let win_rate_pct = if total_execs > 0 {
            ((Decimal::from(guard.winning_trades) / Decimal::from(total_execs)) * dec!(100))
                .round_dp(1)
        } else {
            Decimal::ZERO
        };
        let profit_factor = if guard.gross_losses_usd > Decimal::ZERO {
            (guard.gross_wins_usd / guard.gross_losses_usd).round_dp(2)
        } else if guard.gross_wins_usd > Decimal::ZERO {
            dec!(99.99)
        } else {
            Decimal::ZERO
        };
        let edge_capture_ratio_pct = if guard.cumulative_calibrated_ev_usd > Decimal::ZERO {
            ((guard.cumulative_pnl_usd / guard.cumulative_calibrated_ev_usd) * dec!(100))
                .round_dp(1)
        } else {
            Decimal::ZERO
        };

        TelemetrySnapshotSlice {
            opportunities_detected: guard.opportunities_detected,
            trades_filled: guard.trades_filled,
            trades_rolled_back: guard.trades_rolled_back,
            cumulative_pnl_usd: guard.cumulative_pnl_usd,
            cumulative_fees_usd: guard.cumulative_fees_usd,
            peak_pnl_usd: guard.peak_pnl_usd,
            max_drawdown_usd: guard.max_drawdown_usd.round_dp(4),
            last_latency_us: guard.last_latency_us,
            avg_latency_us,
            win_rate_pct,
            profit_factor,
            edge_capture_ratio_pct,
            recent_opportunities: guard.recent_opportunities.iter().cloned().collect(),
            algorithm_stats: build_algorithm_leaderboard(&guard.algorithm_accumulators),
            recent_executions: guard.recent_executions.iter().cloned().collect(),
            pnl_curve: guard.pnl_curve.iter().cloned().collect(),
        }
    }

    /// 组装无锁嵌套的全量管理端与观测端实时状态快照。
    pub fn dashboard_snapshot(&self) -> DashboardStatePayload {
        let now_ms = Utc::now().timestamp_millis();
        let cfg = self.config_mgr.get();
        let enabled_exchanges = cfg.exchanges.enabled_exchanges();
        let _ = self.position_mgr.mark_to_market(
            &self.store,
            cfg.strategies.funding.auto_exit_annualized_yield_pct,
        );
        let tel = self.read_telemetry_snapshot_slice();
        let inventory_skew = InventoryRebalancer::analyze(
            &self.portfolio,
            &self.store,
            &enabled_exchanges,
            cfg.risk.max_inventory_skew_pct,
        );
        let active_rule_syms: Vec<String> = self
            .rule_engine
            .list_rules()
            .into_iter()
            .filter(|r| r.enabled)
            .map(|r| r.symbol)
            .collect();
        let discovered_triangles = discover_triangular_cycles(&active_rule_syms, &["USDT"]);
        let effective_paused = if self.is_worker_lease_mode() || self.fleet.online_worker_count() > 0 {
            self.fleet.is_cluster_paused()
        } else {
            self.is_paused()
        };

        let stats = EngineStatsSnapshot {
            execution_mode: cfg.execution_mode,
            feed_mode: cfg.feed_mode,
            config_version: self.config_mgr.version(),
            engine_paused: effective_paused,
            uptime_secs: ((now_ms - self.started_at_ms) / 1000).max(0),
            market_updates_total: self.store.total_updates() + self.fleet.total_worker_ticks(),
            opportunities_detected: tel.opportunities_detected,
            trades_filled: tel.trades_filled,
            trades_rolled_back: tel.trades_rolled_back,
            cumulative_pnl_usd: tel.cumulative_pnl_usd,
            cumulative_fees_usd: tel.cumulative_fees_usd,
            peak_pnl_usd: tel.peak_pnl_usd,
            max_drawdown_usd: tel.max_drawdown_usd,
            win_rate_pct: tel.win_rate_pct,
            profit_factor: tel.profit_factor,
            edge_capture_ratio_pct: tel.edge_capture_ratio_pct,
            open_positions_count: self.position_mgr.open_count(),
            unacknowledged_alerts_count: self.alert_mgr.unacknowledged_count(),
            last_latency_us: tel.last_latency_us,
            avg_latency_us: tel.avg_latency_us,
            enabled_strategies: self.strategy_engine.enabled_strategies(),
            enabled_exchanges: enabled_exchanges.clone(),
        };

        const WS_SNAPSHOT_BOOKS_CAP: usize = 32;
        const WS_SNAPSHOT_BOOK_DEPTH_CAP: usize = 5;
        const WS_SNAPSHOT_ALERTS_CAP: usize = 30;
        const WS_SNAPSHOT_OPPORTUNITIES_CAP: usize = 30;
        const WS_SNAPSHOT_EXECUTIONS_CAP: usize = 30;
        const WS_SNAPSHOT_PNL_CURVE_CAP: usize = 80;
        const WS_SNAPSHOT_AUDIT_LOGS_CAP: usize = 50;

        let books_cap = self
            .cluster
            .rcu_broadcaster
            .serialized_books_cap()
            .min(WS_SNAPSHOT_BOOKS_CAP);
        let mut capped_books = self.store.all_books();
        capped_books.truncate(books_cap);
        for book in &mut capped_books {
            book.bids.truncate(WS_SNAPSHOT_BOOK_DEPTH_CAP);
            book.asks.truncate(WS_SNAPSHOT_BOOK_DEPTH_CAP);
        }

        let mut capped_alerts = self.alert_mgr.recent_alerts();
        capped_alerts.truncate(WS_SNAPSHOT_ALERTS_CAP);
        let mut capped_opps = tel.recent_opportunities;
        capped_opps.truncate(WS_SNAPSHOT_OPPORTUNITIES_CAP);
        let mut capped_execs = tel.recent_executions;
        capped_execs.sort_by_key(|a| std::cmp::Reverse(a.timestamp_ms));
        capped_execs.truncate(WS_SNAPSHOT_EXECUTIONS_CAP);
        let mut capped_pnl_curve = tel.pnl_curve;
        if capped_pnl_curve.len() > WS_SNAPSHOT_PNL_CURVE_CAP {
            let drain_count = capped_pnl_curve.len() - WS_SNAPSHOT_PNL_CURVE_CAP;
            capped_pnl_curve.drain(0..drain_count);
        }
        let mut capped_audit_logs = self.audit_store.recent_entries();
        capped_audit_logs.truncate(WS_SNAPSHOT_AUDIT_LOGS_CAP);

        let fleet_snap = self.fleet.snapshot(self);
        let (pool_conflicts, account_pool_usage) = self.fleet.pool_conflicts_and_account_usage(self);
        let live_strategies = self.unified_live_monitor_views(&fleet_snap, &pool_conflicts, true);

        let snapshot_seq = self.admin_snapshot_seq.fetch_add(1, Ordering::Relaxed);
        DashboardStatePayload {
            boot_epoch_id: self.boot_epoch_id.clone(),
            snapshot_seq,
            generated_at_ms: now_ms,
            stats,
            risk: self
                .risk_engine
                .status_snapshot_with_store(Some(&self.store)),
            venue_health: self.store.venue_health(&enabled_exchanges),
            inventory_skew,
            positions: self.position_mgr.all_positions(),
            alerts: capped_alerts,
            books: capped_books,
            funding: self.store.all_funding(),
            wallets: self.portfolio.snapshot_wallets(&self.store),
            recent_opportunities: capped_opps,
            algorithm_stats: tel.algorithm_stats,
            recent_executions: capped_execs,
            pnl_curve: capped_pnl_curve,
            accounts: self.account_registry.list(),
            rules: self.rule_engine.list_rules(),
            instances: self.unified_instances(),
            live_strategies,
            exchange_ledger: self.exchange_ledger.snapshot(
                crate::execution::exchange_ledger::WS_LEDGER_ORDERS_CAP,
                crate::execution::exchange_ledger::WS_LEDGER_TRADES_CAP,
            ),
            subscriptions: self.sub_governor.compact_ws_snapshot(),
            waterfall: self.oms.waterfall_snapshot(),
            dust: self.oms.list_dust(&self.store),
            treasury: self.treasury.snapshot(&self.portfolio, &self.store),
            alpha_decay: self.backtest_lab.decay_summary(),
            discovered_triangles,
            cluster: self
                .fleet
                .aggregated_cluster_runtime(self.cluster.snapshot()),
            fleet: fleet_snap,
            quant_feature_store: self.feature_store_status(),
            data_lake: self.data_lake.status_snapshot(Utc::now().timestamp_millis()),
            pool_conflicts,
            account_pool_usage,
            audit_logs: capped_audit_logs,
            history_cutover: self.history_cutover.read().clone(),
        }
    }

    /// 返回当前历史账本切分与归档清单（若系统已执行 Clean-Slate Cutover）。
    pub fn history_cutover_manifest(&self) -> Option<crate::types::HistoryCutoverManifest> {
        self.history_cutover.read().clone()
    }

    /// 返回历史切分边界时间戳（毫秒），供对账窗口与观测台使用。
    pub fn history_cutover_ts_ms(&self) -> Option<i64> {
        self.history_cutover
            .read()
            .as_ref()
            .map(|m| m.history_cutover_ts_ms)
    }

    /// 更新内存及治理持久化表中的历史切分清单（供测试与离线迁移后重载）。
    pub fn set_history_cutover_manifest(
        &self,
        manifest: Option<crate::types::HistoryCutoverManifest>,
    ) {
        if let Some(ref m) = manifest {
            if let Ok(json) = serde_json::to_string(m) {
                let _ = self.db.upsert_governance_state_json(
                    "history_cutover_manifest",
                    Utc::now().timestamp_millis(),
                    &json,
                );
            }
        }
        *self.history_cutover.write() = manifest;
    }

    /// 缓存执行节点遥测上报的嵌入式列式特征库与规则量化策略验真状态。
    pub fn update_remote_feature_store_status(&self, status: FeatureStoreStatusSnapshot) {
        *self.remote_feature_store.write() = Some(status);
    }

    /// 返回当前集群或单机模式下的列式 Parquet 特征库状态及三套量化策略实盘验真统计。
    pub fn feature_store_status(&self) -> FeatureStoreStatusSnapshot {
        if let Some(remote) = self.remote_feature_store.read().clone() {
            return remote;
        }
        let now_ms = Utc::now().timestamp_millis();
        let (tracked, paper_stats) = self
            .quant_engine
            .paper_verification_snapshot(&self.store, now_ms);
        self.feature_collector.status_snapshot(tracked, paper_stats)
    }
}

fn has_any_alert_channel(alerts: &crate::config::AlertsConfig) -> bool {
    !alerts.feishu_webhook_url.trim().is_empty()
        || !alerts.slack_webhook_url.trim().is_empty()
        || !alerts.telegram_bot_token.trim().is_empty()
        || !alerts.telegram_chat_id.trim().is_empty()
}

fn has_valid_unmasked_alert_channel(alerts: &crate::config::AlertsConfig) -> bool {
    let feishu = alerts.feishu_webhook_url.trim();
    let slack = alerts.slack_webhook_url.trim();
    let tg_tok = alerts.telegram_bot_token.trim();
    let tg_chat = alerts.telegram_chat_id.trim();
    (!feishu.is_empty() && !feishu.contains("****"))
        || (!slack.is_empty() && !slack.contains("****"))
        || (!tg_tok.is_empty() && !tg_tok.contains("****") && !tg_chat.is_empty())
}

fn apply_restored_alert_field(target: &mut String, restored: Option<&str>) {
    if (target.trim().is_empty() || target.contains("****")) && restored.is_some() {
        *target = restored.unwrap_or_default().to_string();
    }
}

fn apply_restored_bool(target: &mut bool, val: &serde_json::Value, key: &str) {
    if let Some(b) = val.get(key).and_then(serde_json::Value::as_bool) {
        *target = b;
    }
}
