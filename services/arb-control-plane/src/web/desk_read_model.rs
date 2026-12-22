//! 只读观测台（`arb-desk-api` / `desk-web`）编译期白名单只读视图模型（`DeskPublicReadModel`）：
//! 物理不含 `accounts`、`rules`、`account_pool_usage`、`account_id`、`shared_account_id` 及任何凭据字段，
//! 从类型系统根源杜绝运行期 `Value::remove` 黑名单脱敏漏删导致的敏感信息泄露。

use rust_decimal::Decimal;
use serde::Serialize;

use crate::alerts::SystemAlert;
use crate::backtest::AlphaDecaySummary;
use crate::config::TriangularCycleConfig;
use crate::engine::{AlgorithmOpportunityStat, ArbitrageEngine, EngineStatsSnapshot, PnlPoint};
use crate::execution::portfolio::ExchangeWalletView;
use crate::fleet::StrategyPoolConflict;
use crate::market::store::VenueHealthSnapshot;
use crate::oms::{DustItemView, PnlWaterfallSnapshot};
use crate::positions::{HedgedPosition, InventorySkewReport};
use crate::quant::FeatureStoreStatusSnapshot;
use crate::risk::RiskStatusSnapshot;
use crate::rules::{
    InstanceLifecycleStage, InstanceLiveMonitorView, KlineInstanceProfile, LossProtectionAction,
    StrategyArchetype, StrategyInstance,
};
use crate::subscription::{DepthTier, SubscriptionPlanSnapshot};
use crate::treasury::TreasurySnapshot;
use crate::types::{
    ArbitrageOpportunity, ClusterRuntimeSnapshot, DeskPublicExchangeLedger, ExchangeId,
    ExecutionReport, FleetClusterSnapshot, FundingRateTick, OrderBookSnapshot,
};

/// 面向观测台的脱敏策略实例摘要（编译期物理不含 `account_ids`、`primary_account_id`、`target_account_ids`）。
#[derive(Debug, Clone, Serialize)]
pub struct DeskPublicStrategyInstance {
    pub instance_id: String,
    pub name: String,
    pub archetype: StrategyArchetype,
    pub stage: InstanceLifecycleStage,
    pub enabled: bool,
    pub allocated_capital_usd: Decimal,
    pub symbols: Vec<String>,
    pub depth_tier: DepthTier,
    pub min_net_spread_bps: Decimal,
    pub order_notional_usd: Decimal,
    pub maker_timeout_ms: u64,
    pub twap_slice_usd: Decimal,
    pub max_breakeven_days: Decimal,
    pub daily_fee_budget_usd: Decimal,
    pub realized_pnl_usd: Decimal,
    pub trades_count: u64,
    pub shadow_signals_count: u64,
    pub alpha_decay_50ms_survival_pct: Decimal,
    pub max_loss_usd: Decimal,
    pub loss_protection_action: LossProtectionAction,
    pub loss_guard_tripped: bool,
    pub loss_guard_reason: Option<String>,
    pub target_leverage: Decimal,
    pub pause_new_orders: bool,
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kline_profile: Option<KlineInstanceProfile>,
}

/// 将含账户标识的 `live::...` K 线实例 ID 单向脱敏，防止 `account_id` 经观测台泄露。
pub fn scrub_desk_instance_id(instance_id: &str) -> String {
    if instance_id.starts_with("live::") {
        arb_types::anonymize_desk_uid("kl", instance_id)
    } else {
        instance_id.to_string()
    }
}

/// 剥离 K 线附加档案中的账户标签与原始参数快照，供只读观测台安全展示。
fn scrub_desk_kline_profile(profile: Option<&KlineInstanceProfile>) -> Option<KlineInstanceProfile> {
    profile.map(|p| {
        let mut clean = p.clone();
        clean.account_label = None;
        clean.candidate = None;
        clean
    })
}

impl From<&StrategyInstance> for DeskPublicStrategyInstance {
    fn from(s: &StrategyInstance) -> Self {
        Self {
            instance_id: scrub_desk_instance_id(&s.instance_id),
            name: s.name.clone(),
            archetype: s.archetype,
            stage: s.stage,
            enabled: s.enabled,
            allocated_capital_usd: s.allocated_capital_usd,
            symbols: s.symbols.clone(),
            depth_tier: s.depth_tier,
            min_net_spread_bps: s.min_net_spread_bps,
            order_notional_usd: s.order_notional_usd,
            maker_timeout_ms: s.maker_timeout_ms,
            twap_slice_usd: s.twap_slice_usd,
            max_breakeven_days: s.max_breakeven_days,
            daily_fee_budget_usd: s.daily_fee_budget_usd,
            realized_pnl_usd: s.realized_pnl_usd,
            trades_count: s.trades_count,
            shadow_signals_count: s.shadow_signals_count,
            alpha_decay_50ms_survival_pct: s.alpha_decay_50ms_survival_pct,
            max_loss_usd: s.max_loss_usd,
            loss_protection_action: s.loss_protection_action,
            loss_guard_tripped: s.loss_guard_tripped,
            loss_guard_reason: s.loss_guard_reason.clone(),
            target_leverage: s.effective_target_leverage(),
            pause_new_orders: s.pause_new_orders,
            version: s.version,
            kline_profile: scrub_desk_kline_profile(s.kline_profile.as_ref()),
        }
    }
}

/// 面向观测台的脱敏同池杠杆冲突视图（编译期物理不含 `shared_account_id`）。
#[derive(Debug, Clone, Serialize)]
pub struct DeskPublicPoolConflict {
    pub instance_id: String,
    pub owner_instance_id: String,
    pub owner_instance_name: String,
    pub my_target_leverage: Decimal,
    pub owner_target_leverage: Decimal,
    pub exchange: ExchangeId,
    pub shared_account_label: String,
    pub conflicted_symbols: Vec<String>,
    pub active_symbols_count: usize,
    pub fully_blocked: bool,
}

impl From<&StrategyPoolConflict> for DeskPublicPoolConflict {
    fn from(c: &StrategyPoolConflict) -> Self {
        Self {
            instance_id: c.instance_id.clone(),
            owner_instance_id: c.owner_instance_id.clone(),
            owner_instance_name: c.owner_instance_name.clone(),
            my_target_leverage: c.my_target_leverage,
            owner_target_leverage: c.owner_target_leverage,
            exchange: c.exchange,
            shared_account_label: "共用实盘主账户".to_string(),
            conflicted_symbols: c.conflicted_symbols.clone(),
            active_symbols_count: c.active_symbols_count,
            fully_blocked: c.fully_blocked,
        }
    }
}

/// 面向只读观测台（`arb-desk-api`）的编译期白名单全量只读状态模型。
#[derive(Debug, Clone, Serialize)]
pub struct DeskPublicReadModel {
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
    pub algorithm_stats: Vec<AlgorithmOpportunityStat>,
    pub recent_executions: Vec<ExecutionReport>,
    pub pnl_curve: Vec<PnlPoint>,
    pub instances: Vec<DeskPublicStrategyInstance>,
    pub live_strategies: Vec<InstanceLiveMonitorView>,
    pub exchange_ledger: DeskPublicExchangeLedger,
    pub subscriptions: SubscriptionPlanSnapshot,
    pub waterfall: PnlWaterfallSnapshot,
    pub dust: Vec<DustItemView>,
    pub treasury: TreasurySnapshot,
    pub alpha_decay: AlphaDecaySummary,
    pub discovered_triangles: Vec<TriangularCycleConfig>,
    pub cluster: ClusterRuntimeSnapshot,
    pub fleet: FleetClusterSnapshot,
    pub quant_feature_store: FeatureStoreStatusSnapshot,
    pub data_lake: crate::types::DataLakeStatusSnapshot,
    pub pool_conflicts: Vec<DeskPublicPoolConflict>,
}

/// 脱敏工作节点主机名，清除裸 IP 字面量与云主机私网主机名（如 `ip-10-0-1-8`），仅向只读观测端暴露节点逻辑标识。
fn scrub_worker_hostname(hostname: &str, fallback_node_id: &str) -> String {
    let trimmed = hostname.trim();
    if trimmed.is_empty() {
        return fallback_node_id.to_string();
    }
    let host_without_port = trimmed.split(':').next().unwrap_or(trimmed);
    if trimmed.parse::<std::net::IpAddr>().is_ok()
        || host_without_port.parse::<std::net::IpAddr>().is_ok()
    {
        return fallback_node_id.to_string();
    }
    let lc = trimmed.to_ascii_lowercase();
    if lc == "localhost"
        || lc.starts_with("ip-10-")
        || lc.starts_with("ip-172-")
        || lc.starts_with("ip-192-168-")
        || lc.contains(".internal")
        || lc.contains(".local")
    {
        return fallback_node_id.to_string();
    }
    trimmed.to_string()
}

/// 从管控面状态直接组装编译期白名单观测视图（委托 `build_desk_public_read_model_from_snapshot`）。
pub fn build_desk_public_read_model(engine: &ArbitrageEngine) -> DeskPublicReadModel {
    let snap = engine.dashboard_snapshot();
    build_desk_public_read_model_from_snapshot(&snap)
}

/// 基于已构建的大盘快照单趟派生编译期白名单观测视图（清洗节点账户映射、内部监听地址与磁盘绝对路径）。
pub fn build_desk_public_read_model_from_snapshot(
    snap: &crate::engine::DashboardStatePayload,
) -> DeskPublicReadModel {
    let mut sanitized_fleet = snap.fleet.clone();
    sanitized_fleet.admin_api_origin.clear();
    sanitized_fleet.desk_api_origin.clear();
    for node in &mut sanitized_fleet.nodes {
        node.listen_addr = "cluster-internal".to_string();
        node.hostname = scrub_worker_hostname(&node.hostname, &node.node_id);
    }
    for lease in &mut sanitized_fleet.assignments {
        lease.account_ids.clear();
        lease.claimed_accounts.clear();
    }
    let mut sanitized_fs = snap.quant_feature_store.clone();
    sanitized_fs.storage_dir = "columnar://apache-arrow-parquet-snappy".to_string();
    let mut sanitized_lake = snap.data_lake.clone();
    sanitized_lake.oss_bucket_masked = if sanitized_lake.oss_enabled {
        "oss://managed-lake".to_string()
    } else {
        "disabled".to_string()
    };
    sanitized_lake.recent_objects.clear();

    let mut bounded_books = snap.books.clone();
    bounded_books.truncate(180);
    for b in &mut bounded_books {
        b.bids.truncate(5);
        b.asks.truncate(5);
    }
    let mut bounded_opps = snap.recent_opportunities.clone();
    bounded_opps.truncate(120);
    let mut bounded_execs = snap.recent_executions.clone();
    bounded_execs.truncate(120);
    for ex in &mut bounded_execs {
        if let Some(ref mut eid) = ex.execution_instance_id {
            if eid.starts_with("live::") {
                *eid = scrub_desk_instance_id(eid);
            }
        }
        for leg in ex.leg_results.iter_mut().chain(&mut ex.rollback_results) {
            if leg.account_id.is_some() {
                leg.account_id = None;
            }
        }
    }
    let sanitized_live_strategies: Vec<InstanceLiveMonitorView> = snap
        .live_strategies
        .iter()
        .map(|lv| {
            let mut clean = lv.clone();
            clean.instance_id = scrub_desk_instance_id(&clean.instance_id);
            clean.kline_profile = scrub_desk_kline_profile(clean.kline_profile.as_ref());
            for ex in &mut clean.recent_executions {
                if let Some(ref mut eid) = ex.execution_instance_id {
                    if eid.starts_with("live::") {
                        *eid = scrub_desk_instance_id(eid);
                    }
                }
            }
            clean
        })
        .collect();
    let mut bounded_pnl = snap.pnl_curve.clone();
    if bounded_pnl.len() > 240 {
        let skip = bounded_pnl.len() - 240;
        bounded_pnl.drain(0..skip);
    }

    DeskPublicReadModel {
        stats: snap.stats.clone(),
        risk: snap.risk.clone(),
        venue_health: snap.venue_health.clone(),
        inventory_skew: snap.inventory_skew.clone(),
        positions: snap.positions.clone(),
        alerts: snap.alerts.clone(),
        books: bounded_books,
        funding: snap.funding.clone(),
        wallets: snap.wallets.clone(),
        recent_opportunities: bounded_opps,
        algorithm_stats: snap.algorithm_stats.clone(),
        recent_executions: bounded_execs,
        pnl_curve: bounded_pnl,
        instances: snap
            .instances
            .iter()
            .map(DeskPublicStrategyInstance::from)
            .collect(),
        live_strategies: sanitized_live_strategies,
        exchange_ledger: DeskPublicExchangeLedger::from(&snap.exchange_ledger),
        subscriptions: snap.subscriptions.clone(),
        waterfall: snap.waterfall.clone(),
        dust: snap.dust.clone(),
        treasury: snap.treasury.clone(),
        alpha_decay: snap.alpha_decay.clone(),
        discovered_triangles: snap.discovered_triangles.clone(),
        cluster: snap.cluster.clone(),
        fleet: sanitized_fleet,
        quant_feature_store: sanitized_fs,
        data_lake: sanitized_lake,
        pool_conflicts: snap
            .pool_conflicts
            .iter()
            .map(DeskPublicPoolConflict::from)
            .collect(),
    }
}
