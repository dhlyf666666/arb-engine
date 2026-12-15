//! 对冲与方向型量化持仓生命周期管理内核（`PositionManager`）：负责开仓建档、三屏障到期结算与持久化钩子编排。

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::execution::live::CredentialVault;
use crate::execution::portfolio::AccountPortfolio;
use crate::execution::ExchangeExecutor;
use crate::market::store::MarketStore;
use crate::types::{
    AlgorithmId, ArbitrageOpportunity, ExchangeId, ExchangeLedgerSnapshot, ExecutionReport,
    ExecutionStatus, InstrumentType, LegExecutionResult, OrderDeliveryCertainty, OrderRequest,
    OrderType, Side, StrategyKind,
};
use crate::wal::OrphanRecoveryReport;

/// 对冲与单腿方向型持仓持久化钩子接口，将内存持仓生命周期引擎与具体存储驱动（PostgreSQL / `redb`）解耦。
pub trait PositionPersistHook: Send + Sync {
    /// 加载历史对冲持仓列表。
    fn load_positions(&self, limit: usize) -> anyhow::Result<Vec<HedgedPosition>>;
    /// 新增或更新单条对冲持仓记录。
    fn upsert_position(&self, pos: &HedgedPosition) -> anyhow::Result<()>;
    /// 加载全部未平仓单腿方向型量化持仓（默认返回空列表以兼容仅存储对冲组合的关系库）。
    fn load_directional_positions(&self) -> anyhow::Result<Vec<DirectionalLivePosition>> {
        Ok(Vec::new())
    }
    /// 新增或更新单腿方向型量化持仓记录。
    fn upsert_directional_position(&self, _pos: &DirectionalLivePosition) -> anyhow::Result<()> {
        Ok(())
    }
    /// 删除已完全平仓的单腿方向型量化持仓记录。
    fn remove_directional_position(&self, _id: Uuid) -> anyhow::Result<()> {
        Ok(())
    }
}

/// 持仓自动退出策略角色：高频实盘节点执行 4 小时锁仓防折腾与基差回归止盈，控制面/模拟沙盒按短窗口更新与回收。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PositionExitPolicy {
    LiveWorker,
    ControlPlane,
}

const CONTROL_PLANE_MIN_HOLD_BEFORE_YIELD_EXIT_MS: i64 = 10_000;

/// 跨所永续基差均值回归持仓的最大驻留毫秒数（30 分钟超时强制收敛回收资金）。
const MAX_BASIS_MR_HOLD_MS: i64 = 1_800_000;
/// 跨所永续基差均值回归持仓的最大逆向扩口止损阈值（45 bps）。
const MAX_BASIS_MR_ADVERSE_STOP_LOSS_BPS: Decimal = dec!(45.0);
/// 现货多头因买单基础资产扣费导致的平仓可卖余额容差下限（99.5%，即最大 0.5% 买入手续费）。
const SPOT_FEE_CLAMP_FLOOR_RATIO: Decimal = dec!(0.995);
/// 永续合约单腿触发防强平紧急双边减仓的距离阈值（15%）。
const MIN_SAFE_LIQ_DISTANCE_PCT: Decimal = dec!(15.0);
/// 资金费率持仓在非负息状态下允许因无息（`<= 0% APR`）退出的最短锁仓时间（4 小时，避免未跨结算周期提前割肉手续费）。
const MIN_HOLD_BEFORE_ZERO_YIELD_EXIT_MS: i64 = 14_400_000;
/// 资金费率持仓发生费率反转严重倒贴利息时允许止损退出的最短持有时间（45 分钟）。
const MIN_HOLD_BEFORE_NEGATIVE_BLEED_EXIT_MS: i64 = 2_700_000;
/// 判定资金费率持仓进入严重倒贴负息状态的平滑净年化阈值（`-8.0% APR`）。
const NEGATIVE_BLEED_EXIT_APR_PCT: Decimal = dec!(-8.0);
/// 永续合约维持保证金安全缓冲比例（1.8%）。
const PERP_MAINT_MARGIN_BUFFER: Decimal = dec!(0.018);
/// 平仓与紧急回补限价保护领口（`±150 bps`），彻底消除空盘口裸市价单无限滑点穿仓风险。
pub(super) const EXIT_COLLAR_BPS: Decimal = dec!(150.0);
/// 判定退场委托完整成交的数量精度容差。
pub(super) const EXIT_FILL_EPSILON: Decimal = dec!(0.0000001);
/// 平仓委托触发 `AmbiguousTimeout` 后执行权威反查的退避间隔（`85ms`）。
pub(super) const EXIT_AMBIGUOUS_BACKOFF_MS: u64 = 85;
/// 平仓委托触发 `AmbiguousTimeout` 后执行权威反查的最大探测轮数。
pub(super) const EXIT_AMBIGUOUS_PROBES: usize = 2;
/// 基差均值回归止盈/逆向扩口止损允许的最大双腿盘口新鲜度上限（`3,000ms`），阻断单所断流虚跳假止损。
pub(super) const EXIT_SPREAD_BOOK_MAX_AGE_MS: i64 = 3_000;
/// 持仓允许的最低有效杠杆倍数。
const MIN_POSITION_LEVERAGE: Decimal = Decimal::ONE;
/// 持仓允许的最高有效杠杆倍数。
const MAX_POSITION_LEVERAGE: Decimal = dec!(20.0);

pub(super) struct HedgedEntryParams<'a> {
    report: &'a ExecutionReport,
    long_leg: &'a LegExecutionResult,
    short_leg: &'a LegExecutionResult,
    store: Option<&'a MarketStore>,
    apr_pct: Decimal,
    funding_interval_hours: u32,
    position_archetype: String,
    target_exit_basis_bps: Option<Decimal>,
    target_leverage: Decimal,
    scoped_accounts: BTreeMap<ExchangeId, String>,
}

/// 对冲或方向型开仓建档的可选扩展上下文（携带租约真实目标杠杆与子账户作用域）。
#[derive(Debug, Clone)]
pub struct PositionEntryContext {
    pub target_leverage: Decimal,
    pub scoped_accounts: BTreeMap<ExchangeId, String>,
}

impl Default for PositionEntryContext {
    fn default() -> Self {
        Self {
            target_leverage: Decimal::ONE,
            scoped_accounts: BTreeMap::new(),
        }
    }
}

/// 对账发现双腿对冲组合出现单腿强平或 ADL 非对称消失时触发的紧急暂停与残腿平仓警报。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AsymmetricLegAlert {
    pub position_id: Uuid,
    pub opening_strategy_ids: Vec<String>,
    #[serde(default)]
    pub scoped_accounts: BTreeMap<ExchangeId, String>,
    pub symbol: String,
    pub missing_exchange: ExchangeId,
    pub surviving_exchange: ExchangeId,
    pub surviving_instrument: InstrumentType,
    pub unwind_side: Side,
    pub unwind_qty: Decimal,
    pub detected_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionStatus {
    /// 正常双腿对冲在途持仓。
    Open,
    /// 已原子加锁进入双腿退场执行流程（禁止定时器与并发请求重复发平仓单）。
    Closing,
    /// 双腿平仓出现单边成交另一边失败或不确定态，已熔断自动重试等待人工或对账介入。
    ManualInterventionRequired,
    /// 双腿均已确认安全平仓归档。
    Closed,
}

impl PositionStatus {
    /// 判断持仓是否仍占用活跃敞口槽位（防止单边平仓失败后同币对重复建新仓）。
    pub fn is_active_exposure(self) -> bool {
        matches!(
            self,
            Self::Open | Self::Closing | Self::ManualInterventionRequired
        )
    }

    /// 返回持久化与 API 序列化使用的稳定小写状态字符串。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Closing => "closing",
            Self::ManualInterventionRequired => "manual_intervention_required",
            Self::Closed => "closed",
        }
    }
}

fn default_leverage() -> Decimal {
    Decimal::ONE
}
fn default_margin_ratio() -> Decimal {
    dec!(18.5)
}
fn default_liq_dist() -> Decimal {
    dec!(98.2)
}
fn default_adl() -> u8 {
    2
}
fn default_breakeven() -> Decimal {
    dec!(1.1)
}
fn default_funding_hours() -> u32 {
    8
}
fn default_long_instrument() -> InstrumentType {
    InstrumentType::Spot
}
fn default_position_archetype() -> String {
    "spot_perp_funding".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HedgedPosition {
    #[serde(default)]
    pub opening_strategy_ids: Vec<String>,
    #[serde(default)]
    pub scoped_accounts: BTreeMap<ExchangeId, String>,
    pub id: Uuid,
    pub exchange: ExchangeId,
    #[serde(default)]
    pub short_exchange: Option<ExchangeId>,
    #[serde(default = "default_long_instrument")]
    pub long_instrument: InstrumentType,
    #[serde(default = "default_position_archetype")]
    pub position_archetype: String,
    #[serde(default)]
    pub target_exit_basis_bps: Option<Decimal>,
    pub symbol: String,
    pub status: PositionStatus,
    pub base_qty: Decimal,
    pub notional_usd: Decimal,
    pub entry_spot_price: Decimal,
    pub entry_perp_price: Decimal,
    pub entry_basis_bps: Decimal,
    pub current_spot_price: Decimal,
    pub current_perp_price: Decimal,
    pub current_basis_bps: Decimal,
    pub current_apr_pct: Decimal,
    #[serde(default = "default_leverage")]
    pub leverage: Decimal,
    #[serde(default = "default_margin_ratio")]
    pub margin_ratio_pct: Decimal,
    #[serde(default = "default_liq_dist")]
    pub distance_to_liq_pct: Decimal,
    #[serde(default = "default_adl")]
    pub adl_lights: u8,
    #[serde(default = "default_breakeven")]
    pub breakeven_days: Decimal,
    #[serde(default = "default_funding_hours")]
    pub funding_interval_hours: u32,
    pub unrealized_basis_pnl_usd: Decimal,
    pub accrued_funding_usd: Decimal,
    pub funding_settlements_count: u32,
    pub total_fees_usd: Decimal,
    pub net_pnl_usd: Decimal,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub close_reason: Option<String>,
}

mod spatial;

impl HedgedPosition {
    /// 判断是否为资金费率类长期套息持仓。
    pub fn is_funding(&self) -> bool {
        matches!(
            self.position_archetype.as_str(),
            "spot_perp_funding" | "cross_perp_funding"
        )
    }

    /// 返回空头永续腿所在交易所（同所期现时与 `exchange` 一致，跨所双永续时返回 `short_exchange`）。
    pub fn short_venue(&self) -> ExchangeId {
        self.short_exchange.unwrap_or(self.exchange)
    }

    /// 判断当前对冲持仓是否属于跨所永续基差均值回归类（含主动双吃 `perp_basis_mr` 与被动挂单 `lead_basis_mr`）。
    pub fn is_basis_reversion(&self) -> bool {
        matches!(
            self.position_archetype.as_str(),
            "perp_basis_mr" | "lead_basis_mr"
        )
    }
}

/// 单腿方向型或双币协整配对量化策略实盘持仓三屏障（止盈 / 止损 / 最大持仓时间）持久化生命周期记录。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectionalLivePosition {
    pub id: Uuid,
    /// 双币统计配对组标识（同组两腿联合按名义金额加权协整收敛度判定三屏障并原子同步平仓；单腿策略为 `None`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pair_group_id: Option<Uuid>,
    pub opening_strategy_id: Option<String>,
    #[serde(default)]
    pub scoped_accounts: BTreeMap<ExchangeId, String>,
    pub strategy: StrategyKind,
    pub route_key: String,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub side: Side,
    pub base_qty: Decimal,
    pub entry_price: Decimal,
    pub notional_usd: Decimal,
    pub take_profit_bps: Decimal,
    pub stop_loss_bps: Decimal,
    pub max_hold_ms: i64,
    /// Chandelier 追踪止盈启动阈值（基点）；`None` 表示不启用追踪止盈。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trailing_activation_bps: Option<Decimal>,
    /// Chandelier 追踪止盈最小回撤距离（基点）；峰值继续扩大时动态放宽至 `max(retrace, peak * 0.36)`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trailing_retrace_bps: Option<Decimal>,
    /// 持仓存续期间曾达到的最高有利浮盈高水位（基点，单调递增并持久化至本地 `redb`）。
    #[serde(default)]
    pub peak_favorable_bps: Decimal,
    pub opened_at_ms: i64,
    /// 标识异步对账快照是否已至少观测到一次该实盘头寸在所内建仓成功（防止开仓后 `1~30s` 内陈旧对账快照提前误删活跃持仓）。
    #[serde(default)]
    pub exchange_sighted: bool,
}

#[derive(Clone)]
pub struct PositionManager {
    positions: Arc<RwLock<Vec<HedgedPosition>>>,
    directional_positions: Arc<RwLock<Vec<DirectionalLivePosition>>>,
    asymmetric_alerts: Arc<RwLock<Vec<AsymmetricLegAlert>>>,
    persist_hook: Arc<RwLock<Option<Arc<dyn PositionPersistHook>>>>,
    exit_policy: PositionExitPolicy,
    portfolio: Arc<RwLock<Option<AccountPortfolio>>>,
    catalog: Arc<RwLock<Option<crate::catalog::InstrumentCatalog>>>,
}

impl PositionManager {
    pub fn new_in_memory() -> Self {
        Self {
            positions: Arc::new(RwLock::new(Vec::new())),
            directional_positions: Arc::new(RwLock::new(Vec::new())),
            asymmetric_alerts: Arc::new(RwLock::new(Vec::new())),
            persist_hook: Arc::new(RwLock::new(None)),
            exit_policy: PositionExitPolicy::LiveWorker,
            portfolio: Arc::new(RwLock::new(None)),
            catalog: Arc::new(RwLock::new(None)),
        }
    }

    /// 泛型持久化后端便捷构造器（管控面模式）。
    pub fn new<H: PositionPersistHook + 'static>(hook: H) -> Self {
        Self::new_with_hook(Arc::new(hook))
    }

    /// 以持久化钩子初始化管控面持仓管理器，启动时自动恢复历史对冲与方向型持仓快照。
    pub fn new_with_hook(hook: Arc<dyn PositionPersistHook>) -> Self {
        let loaded = hook.load_positions(100).unwrap_or_default();
        let loaded_dir = hook.load_directional_positions().unwrap_or_default();
        Self {
            positions: Arc::new(RwLock::new(loaded)),
            directional_positions: Arc::new(RwLock::new(loaded_dir)),
            asymmetric_alerts: Arc::new(RwLock::new(Vec::new())),
            persist_hook: Arc::new(RwLock::new(Some(hook))),
            exit_policy: PositionExitPolicy::ControlPlane,
            portfolio: Arc::new(RwLock::new(None)),
            catalog: Arc::new(RwLock::new(None)),
        }
    }

    /// 为工作节点动态挂载 `redb` 本地持仓持久化钩子，并立即装载重启前遗留的对冲与单腿方向型持仓。
    pub fn attach_persist_hook(&self, hook: Arc<dyn PositionPersistHook>) {
        if let Ok(loaded) = hook.load_positions(200) {
            let mut guard = self.positions.write();
            for pos in loaded {
                if !guard.iter().any(|existing| existing.id == pos.id) {
                    guard.push(pos);
                }
            }
        }
        if let Ok(loaded_dir) = hook.load_directional_positions() {
            let mut guard = self.directional_positions.write();
            for pos in loaded_dir {
                if !guard.iter().any(|existing| existing.id == pos.id) {
                    guard.push(pos);
                }
            }
        }
        *self.persist_hook.write() = Some(hook);
    }

    /// 挂载账户资产账本句柄，使现货腿平仓自动按扣费后真实可用余额截断，消除 `Insufficient balance` 单边裸露。
    pub fn attach_portfolio(&self, portfolio: AccountPortfolio) {
        *self.portfolio.write() = Some(portfolio);
    }

    /// 挂载交易对规格目录句柄，用于平仓数量步长与限价 Tick 对齐。
    pub fn attach_catalog(&self, catalog: crate::catalog::InstrumentCatalog) {
        *self.catalog.write() = Some(catalog);
    }

    /// 从持久化钩子热重载历史对冲与方向型持仓快照。
    pub fn reload_from_db(&self) {
        let hook_opt = self.persist_hook.read().clone();
        if let Some(ref hook) = hook_opt {
            if let Ok(loaded) = hook.load_positions(200) {
                *self.positions.write() = loaded;
            }
            if let Ok(loaded_dir) = hook.load_directional_positions() {
                *self.directional_positions.write() = loaded_dir;
            }
        }
    }

    pub(crate) fn persist_position(&self, pos: &HedgedPosition) -> anyhow::Result<()> {
        let hook_opt = self.persist_hook.read().clone();
        if let Some(ref hook) = hook_opt {
            hook.upsert_position(pos)?;
        }
        Ok(())
    }

    pub(crate) fn persist_directional_position(
        &self,
        pos: &DirectionalLivePosition,
    ) -> anyhow::Result<()> {
        let hook_opt = self.persist_hook.read().clone();
        if let Some(ref hook) = hook_opt {
            hook.upsert_directional_position(pos)?;
        }
        Ok(())
    }

    pub(crate) fn delete_directional_position(&self, id: Uuid) -> anyhow::Result<()> {
        let hook_opt = self.persist_hook.read().clone();
        if let Some(ref hook) = hook_opt {
            hook.remove_directional_position(id)?;
        }
        Ok(())
    }

    /// 返回当前全部在途单腿方向型量化持仓快照。
    pub fn all_directional_positions(&self) -> Vec<DirectionalLivePosition> {
        self.directional_positions.read().clone()
    }

    /// 查看待处置的单腿强平/ADL 非对称消失警报快照（不清空队列）。
    pub fn peek_asymmetric_leg_alerts(&self) -> Vec<AsymmetricLegAlert> {
        self.asymmetric_alerts.read().clone()
    }

    /// 原子取出并清空全部待处置的单腿强平/ADL 非对称消失警报。
    pub fn drain_asymmetric_leg_alerts(&self) -> Vec<AsymmetricLegAlert> {
        std::mem::take(&mut *self.asymmetric_alerts.write())
    }

    /// 统计占用资金费率策略持仓额度的在途组合数量。
    pub fn funding_open_count(&self) -> usize {
        self.positions
            .read()
            .iter()
            .filter(|p| p.status.is_active_exposure() && p.is_funding())
            .count()
    }

    /// 提供允许工作节点恢复资金费率管理的跨所实仓范围。
    pub fn funding_perp_pairs(&self) -> Vec<(String, ExchangeId, ExchangeId, Decimal)> {
        self.positions
            .read()
            .iter()
            .filter(|p| {
                p.status.is_active_exposure() && p.position_archetype == "cross_perp_funding"
            })
            .map(|p| (p.symbol.clone(), p.exchange, p.short_venue(), p.base_qty))
            .collect()
    }


    pub fn open_count(&self) -> usize {
        self.positions
            .read()
            .iter()
            .filter(|p| p.status.is_active_exposure())
            .count()
    }

    pub fn has_open_position(&self, exchange: ExchangeId, symbol: &str) -> bool {
        self.positions.read().iter().any(|p| {
            p.status.is_active_exposure()
                && (p.exchange == exchange || p.short_venue() == exchange)
                && p.symbol == symbol
        })
    }

    /// 检查候选资金费率、基差均值回归、双币协整配对或单腿量化机会是否已存在任一腿同币对在途持仓，防止重复叠加敞口。
    pub fn has_open_opportunity_position(&self, opp: &ArbitrageOpportunity) -> bool {
        if opp.legs.is_empty() {
            return false;
        }
        let hedged_guard = self.positions.read();
        let dir_guard = self.directional_positions.read();
        opp.legs.iter().any(|leg| {
            hedged_guard
                .iter()
                .any(|p| p.status.is_active_exposure() && p.symbol == leg.symbol)
                || dir_guard.iter().any(|d| d.symbol == leg.symbol)
        })
    }


    /// 统一记录同所期现 (`funding:`)、跨所双永续吃息 (`cross_funding:`) 及跨所基差均值回归 (`basis_mr:` / `lead_basis_mr:`) 对冲持仓。
    pub fn record_hedged_opportunity_entry(
        &self,
        opp: &ArbitrageOpportunity,
        report: &ExecutionReport,
        store: &MarketStore,
    ) {
        self.record_hedged_opportunity_entry_with_context(
            opp,
            report,
            store,
            PositionEntryContext::default(),
        );
    }

    /// 按租约真实目标杠杆登记对冲或方向型持仓。
    pub fn record_hedged_opportunity_entry_with_leverage(
        &self,
        opp: &ArbitrageOpportunity,
        report: &ExecutionReport,
        store: &MarketStore,
        target_leverage: Decimal,
    ) {
        self.record_hedged_opportunity_entry_with_context(
            opp,
            report,
            store,
            PositionEntryContext {
                target_leverage,
                scoped_accounts: BTreeMap::new(),
            },
        );
    }

    /// 按租约真实目标杠杆与子账户映射统一记录对冲持仓或单腿方向型量化持仓。
    pub fn record_hedged_opportunity_entry_with_context(
        &self,
        opp: &ArbitrageOpportunity,
        report: &ExecutionReport,
        store: &MarketStore,
        ctx: PositionEntryContext,
    ) {
        if opp.legs.len() == 1 && opp.route_key.starts_with("quant_") {
            self.record_directional_quant_entry_with_accounts(opp, report, ctx.scoped_accounts);
            return;
        }
        if opp.resolved_algorithm().is_pair_stat_arb() && opp.legs.len() == 2 {
            self.record_paired_quant_entry_with_accounts(opp, report, store, ctx.scoped_accounts);
            return;
        }
        let is_lead_basis_mr = opp.route_key.starts_with("lead_basis_mr:");
        let is_basis_mr = opp.route_key.starts_with("basis_mr:") || is_lead_basis_mr;
        if report.strategy != StrategyKind::FundingRate && !is_basis_mr {
            return;
        }
        if report.leg_results.len() < 2 {
            return;
        }
        let (long_leg, short_leg) = if report.leg_results[0].side == Side::Buy {
            (&report.leg_results[0], &report.leg_results[1])
        } else {
            (&report.leg_results[1], &report.leg_results[0])
        };
        if !long_leg.success
            || !short_leg.success
            || long_leg.is_rollback
            || short_leg.is_rollback
        {
            return;
        }
        let apr_pct = opp.annualized_yield_pct.unwrap_or(Decimal::ZERO);
        let long_hrs = store.funding_interval_hours(long_leg.exchange, &long_leg.symbol);
        let short_hrs = store.funding_interval_hours(short_leg.exchange, &short_leg.symbol);
        let eff_interval = if long_leg.instrument == InstrumentType::Perp {
            long_hrs.min(short_hrs)
        } else {
            short_hrs
        };
        let long_fx = store.venue_quote_to_usdt_rate(long_leg.exchange, &long_leg.symbol);
        let short_fx = store.venue_quote_to_usdt_rate(short_leg.exchange, &short_leg.symbol);
        let (archetype, target_basis) = if is_basis_mr {
            let long_px_usdt = long_leg.avg_fill_price * long_fx;
            let short_px_usdt = short_leg.avg_fill_price * short_fx;
            let entry_basis = if long_px_usdt > Decimal::ZERO {
                ((short_px_usdt - long_px_usdt) / long_px_usdt) * dec!(10000)
            } else {
                Decimal::ZERO
            };
            let (target, arch_name) = if is_lead_basis_mr {
                ((entry_basis - opp.gross_edge_bps).round_dp(2), "lead_basis_mr")
            } else {
                (
                    (entry_basis - opp.gross_edge_bps * dec!(0.75)).round_dp(2),
                    "perp_basis_mr",
                )
            };
            (arch_name.to_string(), Some(target))
        } else if opp.route_key.starts_with("cross_funding:")
            || long_leg.instrument == InstrumentType::Perp
        {
            ("cross_perp_funding".to_string(), None)
        } else {
            ("spot_perp_funding".to_string(), None)
        };
        self.upsert_hedged_entry(HedgedEntryParams {
            report,
            long_leg,
            short_leg,
            store: Some(store),
            apr_pct,
            funding_interval_hours: eff_interval,
            position_archetype: archetype,
            target_exit_basis_bps: target_basis,
            target_leverage: ctx.target_leverage,
            scoped_accounts: ctx.scoped_accounts,
        });
    }

    pub fn record_funding_entry(&self, report: &ExecutionReport, apr_pct: Decimal) {
        self.record_funding_entry_with_interval(report, apr_pct, 8);
    }

    pub fn record_funding_entry_with_interval(
        &self,
        report: &ExecutionReport,
        apr_pct: Decimal,
        funding_interval_hours: u32,
    ) {
        if report.strategy != StrategyKind::FundingRate || report.leg_results.len() < 2 {
            return;
        }
        let (long_leg, short_leg) = if report.leg_results[0].side == Side::Buy {
            (&report.leg_results[0], &report.leg_results[1])
        } else {
            (&report.leg_results[1], &report.leg_results[0])
        };
        if !long_leg.success
            || !short_leg.success
            || long_leg.is_rollback
            || short_leg.is_rollback
        {
            return;
        }
        let archetype = if long_leg.instrument == InstrumentType::Perp {
            "cross_perp_funding".to_string()
        } else {
            "spot_perp_funding".to_string()
        };
        self.upsert_hedged_entry(HedgedEntryParams {
            report,
            long_leg,
            short_leg,
            store: None,
            apr_pct,
            funding_interval_hours,
            position_archetype: archetype,
            target_exit_basis_bps: None,
            target_leverage: Decimal::ONE,
            scoped_accounts: BTreeMap::new(),
        });
    }

    /// 将真实目标杠杆规整至安全区间 `[1x, 20x]`（未指定或 `<= 0` 时回退保守 `1x`）。
    pub(super) fn normalize_position_leverage(raw_leverage: Decimal) -> Decimal {
        if raw_leverage <= Decimal::ZERO {
            return MIN_POSITION_LEVERAGE;
        }
        raw_leverage.clamp(MIN_POSITION_LEVERAGE, MAX_POSITION_LEVERAGE)
    }

    pub(super) fn build_entry(params: HedgedEntryParams<'_>) -> Option<HedgedPosition> {
        let HedgedEntryParams {
            report,
            long_leg,
            short_leg,
            store,
            apr_pct,
            funding_interval_hours,
            position_archetype,
            target_exit_basis_bps,
            target_leverage,
            scoped_accounts,
        } = params;
        let qty = long_leg.filled_qty.min(short_leg.filled_qty);
        if qty <= Decimal::ZERO || long_leg.avg_fill_price <= Decimal::ZERO {
            return None;
        }
        let eff_leverage = Self::normalize_position_leverage(target_leverage);
        let long_fx = store
            .and_then(|s| s.try_venue_quote_to_usdt_rate_at(long_leg.exchange, &long_leg.symbol, report.timestamp_ms))
            .unwrap_or(Decimal::ONE);
        let short_fx = store
            .and_then(|s| s.try_venue_quote_to_usdt_rate_at(short_leg.exchange, &short_leg.symbol, report.timestamp_ms))
            .unwrap_or(Decimal::ONE);
        let long_px_usdt = long_leg.avg_fill_price * long_fx;
        let short_px_usdt = short_leg.avg_fill_price * short_fx;
        let entry_basis_bps = if long_px_usdt > Decimal::ZERO {
            ((short_px_usdt - long_px_usdt) / long_px_usdt) * dec!(10000)
        } else {
            Decimal::ZERO
        };
        let fees = long_leg.fee_usd + short_leg.fee_usd;
        let est_round_trip_fees = fees * dec!(2);
        let daily_yield_usd =
            report.notional_usd * (apr_pct.max(dec!(1.0)) / dec!(100)) / dec!(365);
        let breakeven_days = if daily_yield_usd > Decimal::ZERO {
            (est_round_trip_fees / daily_yield_usd).round_dp(2)
        } else {
            dec!(99.0)
        };
        let adl_lights = if apr_pct >= dec!(80) {
            4
        } else if apr_pct >= dec!(50) {
            3
        } else if apr_pct >= dec!(20) {
            2
        } else {
            1
        };
        let short_ex_opt = (short_leg.exchange != long_leg.exchange).then_some(short_leg.exchange);
        let mut pos = HedgedPosition {
            opening_strategy_ids: report.execution_instance_id.iter().cloned().collect(),
            scoped_accounts,
            id: Uuid::new_v4(),
            exchange: long_leg.exchange,
            short_exchange: short_ex_opt,
            long_instrument: long_leg.instrument,
            position_archetype,
            target_exit_basis_bps,
            symbol: long_leg.symbol.clone(),
            status: PositionStatus::Open,
            base_qty: qty.normalize(),
            notional_usd: report.notional_usd,
            entry_spot_price: long_leg.avg_fill_price,
            entry_perp_price: short_leg.avg_fill_price,
            entry_basis_bps: entry_basis_bps.round_dp(2),
            current_spot_price: long_leg.avg_fill_price,
            current_perp_price: short_leg.avg_fill_price,
            current_basis_bps: entry_basis_bps.round_dp(2),
            current_apr_pct: apr_pct.round_dp(2),
            leverage: eff_leverage,
            margin_ratio_pct: dec!(18.5),
            distance_to_liq_pct: dec!(98.2),
            adl_lights,
            breakeven_days,
            funding_interval_hours: funding_interval_hours.max(1),
            unrealized_basis_pnl_usd: Decimal::ZERO,
            accrued_funding_usd: Decimal::ZERO,
            funding_settlements_count: 0,
            total_fees_usd: fees.round_dp(4),
            net_pnl_usd: (-fees).round_dp(4),
            opened_at_ms: report.timestamp_ms,
            closed_at_ms: None,
            close_reason: None,
        };
        Self::refresh_position_risk_and_pnl(&mut pos, store);
        Some(pos)
    }

    pub(super) fn upsert_hedged_entry(&self, params: HedgedEntryParams<'_>) {
        let Some(pos) = Self::build_entry(params) else {
            return;
        };
        let mut guard = self.positions.write();
        if let Some(existing) = guard.iter_mut().find(|p| {
            p.status == PositionStatus::Open
                && p.exchange == pos.exchange
                && p.short_venue() == pos.short_venue()
                && p.long_instrument == pos.long_instrument
                && p.symbol == pos.symbol
        }) {
            for sid in &pos.opening_strategy_ids {
                if !existing.opening_strategy_ids.contains(sid) {
                    existing.opening_strategy_ids.push(sid.clone());
                }
            }
            let total_qty = existing.base_qty + pos.base_qty;
            existing.entry_spot_price = ((existing.entry_spot_price * existing.base_qty)
                + (pos.entry_spot_price * pos.base_qty))
                / total_qty;
            existing.entry_perp_price = ((existing.entry_perp_price * existing.base_qty)
                + (pos.entry_perp_price * pos.base_qty))
                / total_qty;
            existing.base_qty = total_qty.round_dp(6);
            existing.notional_usd = (existing.notional_usd + pos.notional_usd).round_dp(2);
            existing.total_fees_usd = (existing.total_fees_usd + pos.total_fees_usd).round_dp(4);
            existing.leverage = existing.leverage.max(pos.leverage);
            for (ex, acct) in pos.scoped_accounts {
                existing.scoped_accounts.entry(ex).or_insert(acct);
            }
            Self::refresh_position_risk_and_pnl(existing, None);
            let _ = self.persist_position(existing);
            return;
        }
        let _ = self.persist_position(&pos);
        guard.insert(0, pos);
    }

    pub fn all_positions(&self) -> Vec<HedgedPosition> {
        self.positions.read().clone()
    }

    pub fn clear_all(&self) {
        self.positions.write().clear();
        self.directional_positions.write().clear();
        self.asymmetric_alerts.write().clear();
    }

    /// 登记单腿方向型规则/机器学习量化策略实盘持仓，绑定三屏障（止盈、止损、5m/15m 到期时间屏障）自动退出参数。
    pub fn record_directional_quant_entry(
        &self,
        opp: &ArbitrageOpportunity,
        report: &ExecutionReport,
    ) {
        self.record_directional_quant_entry_with_accounts(opp, report, BTreeMap::new());
    }

    /// 携带子账户作用域登记单腿方向型量化实盘持仓并同步落盘持久化，确保重启不丢且退场命中同一子账户。
    pub fn record_directional_quant_entry_with_accounts(
        &self,
        opp: &ArbitrageOpportunity,
        report: &ExecutionReport,
        scoped_accounts: BTreeMap<ExchangeId, String>,
    ) {
        if report.status != ExecutionStatus::Filled || report.leg_results.len() != 1 {
            return;
        }
        let leg = &report.leg_results[0];
        if !leg.success || leg.filled_qty <= Decimal::ZERO || leg.avg_fill_price <= Decimal::ZERO {
            return;
        }
        let (max_hold_ms, tp_bps, sl_bps) =
            Self::compute_directional_barriers(&opp.route_key, opp.gross_edge_bps);
        let (trailing_activation_bps, trailing_retrace_bps) =
            Self::compute_directional_trailing_spec(&opp.route_key);
        let pos = DirectionalLivePosition {
            id: report.execution_id,
            pair_group_id: None,
            opening_strategy_id: report.execution_instance_id.clone(),
            scoped_accounts,
            strategy: report.strategy,
            route_key: opp.route_key.clone(),
            exchange: leg.exchange,
            symbol: leg.symbol.clone(),
            instrument: leg.instrument,
            side: leg.side,
            base_qty: leg.filled_qty,
            entry_price: leg.avg_fill_price,
            notional_usd: report.notional_usd,
            take_profit_bps: tp_bps,
            stop_loss_bps: sl_bps,
            max_hold_ms,
            trailing_activation_bps,
            trailing_retrace_bps,
            peak_favorable_bps: Decimal::ZERO,
            opened_at_ms: report.timestamp_ms,
            exchange_sighted: false,
        };
        let _ = self.persist_directional_position(&pos);
        let mut guard = self.directional_positions.write();
        if let Some(slot) = guard.iter_mut().find(|d| d.id == pos.id) {
            *slot = pos;
        } else {
            guard.push(pos);
        }
    }

    /// 登记双币协整/截面配对实盘持仓（两条成交腿共享 `pair_group_id = Some(report.execution_id)` 并分别落盘，支持重启恢复、实仓对账及三屏障同步平仓）。
    pub fn record_paired_quant_entry_with_accounts(
        &self,
        opp: &ArbitrageOpportunity,
        report: &ExecutionReport,
        store: &MarketStore,
        scoped_accounts: BTreeMap<ExchangeId, String>,
    ) {
        if report.status != ExecutionStatus::Filled || report.leg_results.len() != 2 {
            return;
        }
        let valid_legs: Vec<&LegExecutionResult> = report
            .leg_results
            .iter()
            .filter(|l| {
                l.success
                    && !l.is_rollback
                    && l.filled_qty > Decimal::ZERO
                    && l.avg_fill_price > Decimal::ZERO
            })
            .collect();
        if valid_legs.len() != 2 {
            return;
        }
        let (max_hold_ms, tp_bps, sl_bps) =
            Self::compute_directional_barriers(&opp.route_key, opp.gross_edge_bps);
        let group_id = report.execution_id;
        for (idx, leg) in valid_legs.into_iter().enumerate() {
            let fx = store
                .try_venue_quote_to_usdt_rate_at(leg.exchange, &leg.symbol, report.timestamp_ms)
                .unwrap_or(Decimal::ONE);
            let leg_notional_usd = (leg.filled_qty * leg.avg_fill_price * fx).round_dp(2);
            let leg_id = if idx == 0 { group_id } else { Uuid::new_v4() };
            let pos = DirectionalLivePosition {
                id: leg_id,
                pair_group_id: Some(group_id),
                opening_strategy_id: report.execution_instance_id.clone(),
                scoped_accounts: scoped_accounts.clone(),
                strategy: report.strategy,
                route_key: opp.route_key.clone(),
                exchange: leg.exchange,
                symbol: leg.symbol.clone(),
                instrument: leg.instrument,
                side: leg.side,
                base_qty: leg.filled_qty,
                entry_price: leg.avg_fill_price,
                notional_usd: leg_notional_usd,
                take_profit_bps: tp_bps,
                stop_loss_bps: sl_bps,
                max_hold_ms,
                trailing_activation_bps: None,
                trailing_retrace_bps: None,
                peak_favorable_bps: Decimal::ZERO,
                opened_at_ms: report.timestamp_ms,
                exchange_sighted: false,
            };
            let _ = self.persist_directional_position(&pos);
            let mut guard = self.directional_positions.write();
            if let Some(slot) = guard.iter_mut().find(|d| d.id == pos.id) {
                *slot = pos;
            } else {
                guard.push(pos);
            }
        }
    }

    fn compute_directional_barriers(route_key: &str, gross_edge_bps: Decimal) -> (i64, Decimal, Decimal) {
        if route_key.starts_with("quant_as_mm:") {
            let tp = (gross_edge_bps * dec!(0.78)).clamp(dec!(8.5), dec!(22.0));
            return (360_000, tp, -dec!(22.0));
        }
        if route_key.starts_with("quant_grid:") {
            let tp = (gross_edge_bps * dec!(0.78)).clamp(dec!(8.0), dec!(26.0));
            let sl = -(gross_edge_bps * dec!(0.80)).clamp(dec!(12.0), dec!(32.0));
            return (600_000, tp, sl);
        }
        if let Some((hold_ms, tp, sl, _, _)) =
            Self::resolve_swing_algo_by_route_key(route_key)
                .and_then(AlgorithmId::swing_trailing_barrier_spec)
        {
            return (hold_ms as i64, tp, sl);
        }
        if route_key.starts_with("quant_pair_mr:") {
            let tp = (gross_edge_bps * dec!(0.68)).clamp(dec!(9.0), dec!(24.0));
            let sl = -(gross_edge_bps * dec!(0.70)).clamp(dec!(12.0), dec!(30.0));
            return (900_000, tp, sl);
        }
        let max_hold_ms = if route_key.starts_with("quant_obi:")
            || route_key.starts_with("quant_snapback:")
            || route_key.starts_with("quant_ofi:")
        {
            300_000
        } else {
            900_000
        };
        let eff_gross = gross_edge_bps.max(dec!(16.0));
        let tp_bps = (eff_gross * dec!(0.85)).max(dec!(14.0));
        let sl_bps = -(eff_gross * dec!(0.70)).clamp(dec!(12.0), dec!(35.0));
        (max_hold_ms, tp_bps, sl_bps)
    }

    /// 按 `route_key` 前缀映射启用统一三屏障与追踪止盈的策略算法枚举，确保实盘与回测共享 `AlgorithmId::swing_trailing_barrier_spec` 单一事实源。
    fn resolve_swing_algo_by_route_key(route_key: &str) -> Option<AlgorithmId> {
        if route_key.starts_with("quant_mtf_cta:") {
            Some(AlgorithmId::QuantMtfTrendTrailing)
        } else if route_key.starts_with("quant_oi_squeeze:") {
            Some(AlgorithmId::QuantOiFundingSqueeze)
        } else if route_key.starts_with("quant_cvd_div:") {
            Some(AlgorithmId::QuantCvdAbsorptionDivergence)
        } else if route_key.starts_with("quant_bb_fade:") {
            Some(AlgorithmId::QuantBollingerLimitFade)
        } else if route_key.starts_with("quant_hl_cascade:") {
            Some(AlgorithmId::QuantHlCascade)
        } else {
            None
        }
    }

    /// 返回中周期波段策略的 Chandelier 追踪止盈参数 `(启动阈值 bps, 最小回撤距离 bps)`；非波段策略返回 `(None, None)`。
    fn compute_directional_trailing_spec(route_key: &str) -> (Option<Decimal>, Option<Decimal>) {
        match Self::resolve_swing_algo_by_route_key(route_key)
            .and_then(AlgorithmId::swing_trailing_barrier_spec)
        {
            Some((_, _, _, act, retrace)) => (Some(act), Some(retrace)),
            None => (None, None),
        }
    }

    /// 推进所有启用追踪止盈的活跃方向仓位最高浮盈高水位（单调棘轮递增，增幅 `>= 1.0 bps` 时落盘防崩溃丢失）。
    fn ratchet_trailing_watermarks(&self, store: &MarketStore) {
        let mut to_persist = Vec::new();
        {
            let mut guard = self.directional_positions.write();
            for pos in guard.iter_mut() {
                if pos.trailing_activation_bps.is_none() || pos.entry_price <= Decimal::ZERO {
                    continue;
                }
                let Some(book) = store.get_book(pos.exchange, &pos.symbol, pos.instrument) else {
                    continue;
                };
                let mark_opt = match pos.side {
                    Side::Buy => book.best_bid().map(|l| l.price),
                    Side::Sell => book.best_ask().map(|l| l.price),
                };
                let Some(mark_px) = mark_opt.filter(|p| *p > Decimal::ZERO) else {
                    continue;
                };
                let cur_bps = match pos.side {
                    Side::Buy => ((mark_px - pos.entry_price) / pos.entry_price) * dec!(10000),
                    Side::Sell => ((pos.entry_price - mark_px) / pos.entry_price) * dec!(10000),
                };
                if cur_bps > pos.peak_favorable_bps {
                    let prev = pos.peak_favorable_bps;
                    pos.peak_favorable_bps = cur_bps.round_dp(2);
                    if pos.peak_favorable_bps - prev >= Decimal::ONE {
                        to_persist.push(pos.clone());
                    }
                }
            }
        }
        for updated in to_persist {
            let _ = self.persist_directional_position(&updated);
        }
    }

    /// 将崩溃恢复（`ExecutionCrashWal`）对账确认已在交易所完整建仓但尚未登记的意图回灌重建至持仓监控与本地持久化表。
    pub fn rehydrate_recovered_wal_intent(
        &self,
        rep: &OrphanRecoveryReport,
        store: &MarketStore,
        target_leverage: Decimal,
    ) {
        if rep.recovered_open_legs.is_empty() {
            return;
        }
        let now_ms = Utc::now().timestamp_millis();
        if rep.expected_legs_count == 1 && rep.recovered_open_legs.len() == 1 {
            let leg = &rep.recovered_open_legs[0];
            if self
                .directional_positions
                .read()
                .iter()
                .any(|d| d.id == rep.intent_id)
            {
                return;
            }
            let (max_hold_ms, tp_bps, sl_bps) =
                Self::compute_directional_barriers(&rep.route_key, dec!(18.0));
            let (trailing_activation_bps, trailing_retrace_bps) =
                Self::compute_directional_trailing_spec(&rep.route_key);
            let fx = store
                .try_venue_quote_to_usdt_rate_at(leg.request.exchange, &leg.request.symbol, now_ms)
                .unwrap_or(Decimal::ONE);
            let pos = DirectionalLivePosition {
                id: rep.intent_id,
                pair_group_id: None,
                opening_strategy_id: rep.instance_id.clone(),
                scoped_accounts: rep.scoped_accounts.clone(),
                strategy: rep.strategy,
                route_key: rep.route_key.clone(),
                exchange: leg.request.exchange,
                symbol: leg.request.symbol.clone(),
                instrument: leg.request.instrument,
                side: leg.request.side,
                base_qty: leg.net_filled_qty.normalize(),
                entry_price: leg.avg_fill_price,
                notional_usd: (leg.net_filled_qty * leg.avg_fill_price * fx).round_dp(2),
                take_profit_bps: tp_bps,
                stop_loss_bps: sl_bps,
                max_hold_ms,
                trailing_activation_bps,
                trailing_retrace_bps,
                peak_favorable_bps: Decimal::ZERO,
                opened_at_ms: now_ms,
                exchange_sighted: true,
            };
            let _ = self.persist_directional_position(&pos);
            self.directional_positions.write().push(pos);
            return;
        }

        let is_lifecycle = rep.strategy == StrategyKind::FundingRate
            || rep.route_key.starts_with("basis_mr:")
            || rep.route_key.starts_with("lead_basis_mr:")
            || rep.route_key.starts_with("funding:")
            || rep.route_key.starts_with("cross_funding:");
        if rep.expected_legs_count == 2 && rep.recovered_open_legs.len() == 2 && is_lifecycle {
            self.rehydrate_recovered_hedged_legs(rep, store, target_leverage, now_ms);
        }
    }

    fn rehydrate_recovered_hedged_legs(
        &self,
        rep: &OrphanRecoveryReport,
        store: &MarketStore,
        target_leverage: Decimal,
        now_ms: i64,
    ) {
        let (long_rec, short_rec) = if rep.recovered_open_legs[0].request.side == Side::Buy {
            (&rep.recovered_open_legs[0], &rep.recovered_open_legs[1])
        } else {
            (&rep.recovered_open_legs[1], &rep.recovered_open_legs[0])
        };
        let qty = long_rec
            .net_filled_qty
            .min(short_rec.net_filled_qty)
            .normalize();
        if qty <= Decimal::ZERO {
            return;
        }
        let already = self.positions.read().iter().any(|p| {
            p.status.is_active_exposure()
                && p.symbol == long_rec.request.symbol
                && p.exchange == long_rec.request.exchange
                && p.short_venue() == short_rec.request.exchange
        });
        if already {
            return;
        }
        let archetype = if rep.route_key.starts_with("lead_basis_mr:") {
            "lead_basis_mr"
        } else if rep.route_key.starts_with("basis_mr:") {
            "perp_basis_mr"
        } else if long_rec.request.instrument == InstrumentType::Perp {
            "cross_perp_funding"
        } else {
            "spot_perp_funding"
        };
        let fx = store
            .try_venue_quote_to_usdt_rate_at(
                long_rec.request.exchange,
                &long_rec.request.symbol,
                now_ms,
            )
            .unwrap_or(Decimal::ONE);
        let mut pos = HedgedPosition {
            opening_strategy_ids: rep.instance_id.iter().cloned().collect(),
            scoped_accounts: rep.scoped_accounts.clone(),
            id: rep.intent_id,
            exchange: long_rec.request.exchange,
            short_exchange: (short_rec.request.exchange != long_rec.request.exchange)
                .then_some(short_rec.request.exchange),
            long_instrument: long_rec.request.instrument,
            position_archetype: archetype.to_string(),
            target_exit_basis_bps: archetype.ends_with("basis_mr").then_some(Decimal::ZERO),
            symbol: long_rec.request.symbol.clone(),
            status: PositionStatus::Open,
            base_qty: qty,
            notional_usd: (qty * long_rec.avg_fill_price * fx).round_dp(2),
            entry_spot_price: long_rec.avg_fill_price,
            entry_perp_price: short_rec.avg_fill_price,
            entry_basis_bps: Decimal::ZERO,
            current_spot_price: long_rec.avg_fill_price,
            current_perp_price: short_rec.avg_fill_price,
            current_basis_bps: Decimal::ZERO,
            current_apr_pct: Decimal::ZERO,
            leverage: Self::normalize_position_leverage(target_leverage),
            margin_ratio_pct: dec!(18.5),
            distance_to_liq_pct: dec!(98.2),
            adl_lights: 1,
            breakeven_days: Decimal::ZERO,
            funding_interval_hours: default_funding_hours(),
            unrealized_basis_pnl_usd: Decimal::ZERO,
            accrued_funding_usd: Decimal::ZERO,
            funding_settlements_count: 0,
            total_fees_usd: Decimal::ZERO,
            net_pnl_usd: Decimal::ZERO,
            opened_at_ms: now_ms,
            closed_at_ms: None,
            close_reason: None,
        };
        Self::refresh_position_risk_and_pnl(&mut pos, Some(store));
        let _ = self.persist_position(&pos);
        self.positions.write().insert(0, pos);
    }

    /// 检查全部单腿方向型量化实盘持仓的三屏障条件，对触发止盈、止损或到期的持仓自动平仓并返回平仓回报。
    pub async fn settle_due_directional_positions(
        &self,
        store: &MarketStore,
        executor: Arc<dyn ExchangeExecutor>,
    ) -> Vec<ExecutionReport> {
        self.settle_due_directional_positions_with_vault(store, executor, None)
            .await
    }

    /// 在持仓绑定的子账户作用域（`with_scoped_accounts`）下以有界 `±150 bps` `IocLimit` 平掉到期单腿持仓；部分成交仅扣减剩余数量并落盘，绝不丢弃未平残仓！
    pub async fn settle_due_directional_positions_with_vault(
        &self,
        store: &MarketStore,
        executor: Arc<dyn ExchangeExecutor>,
        vault: Option<&CredentialVault>,
    ) -> Vec<ExecutionReport> {
        let now_ms = Utc::now().timestamp_millis();
        self.ratchet_trailing_watermarks(store);
        let due_list: Vec<(DirectionalLivePosition, Decimal, &'static str)> = {
            let guard = self.directional_positions.read();
            Self::collect_due_directional_and_paired_positions(&guard, store, now_ms)
        };
        let mut reports = Vec::new();
        for (pos, ref_px, barrier_tag) in due_list {
            let exit_side = pos.side.opposite();
            let collar_px = self.compute_bounded_exit_limit_price(
                pos.exchange,
                &pos.symbol,
                pos.instrument,
                exit_side,
                ref_px,
            );
            let close_req = OrderRequest {
                client_order_id: crate::execution::next_neutral_client_order_id('q'),
                exchange: pos.exchange,
                symbol: pos.symbol.clone(),
                instrument: pos.instrument,
                side: exit_side,
                order_type: OrderType::IocLimit,
                quantity: pos.base_qty,
                limit_price: Some(collar_px),
                is_rollback: false,
                reduce_only: pos.instrument == InstrumentType::Perp,
            };
            let exit_res = Self::execute_scoped_exit_leg(
                &executor,
                vault,
                &pos.scoped_accounts,
                0,
                close_req,
            )
            .await;
            if !exit_res.success || exit_res.is_ambiguous() || exit_res.filled_qty <= Decimal::ZERO {
                continue;
            }
            let filled = exit_res.filled_qty.min(pos.base_qty);
            let remaining = (pos.base_qty - filled).max(Decimal::ZERO).normalize();
            let closed_slice = self.apply_directional_exit_fill(&pos, filled, remaining);
            reports.push(Self::build_directional_close_report(
                &closed_slice,
                exit_res,
                store,
                barrier_tag,
            ));
        }
        reports
    }

    fn matches_directional_unwind_scope(
        pos: &DirectionalLivePosition,
        instance_id: Option<&str>,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
        (close_perp, liquidate_spot): (bool, bool),
    ) -> bool {
        let inst_ok = instance_id
            .is_none_or(|inst| pos.opening_strategy_id.as_deref() == Some(inst));
        let ex_ok = exchange_filter.is_none_or(|ex| pos.exchange == ex);
        let sym_ok = symbol_filter.is_none_or(|sym| pos.symbol.eq_ignore_ascii_case(sym));
        let kind_ok = (pos.instrument == InstrumentType::Perp && close_perp)
            || (pos.instrument == InstrumentType::Spot && liquidate_spot);
        inst_ok && ex_ok && sym_ok && kind_ok
    }

    /// 无视止盈/止损/时间屏障，立即以有界滑点 `IocLimit` 强制平掉匹配范围内的全部单腿及配对方向型持仓，返回 `(已成交平仓回报列表, 仍残留未平仓数量)`。
    #[allow(clippy::too_many_arguments)]
    pub async fn force_close_directional_positions_with_vault(
        &self,
        instance_id: Option<&str>,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
        (close_perp, liquidate_spot): (bool, bool),
        store: &MarketStore,
        executor: Arc<dyn ExchangeExecutor>,
        vault: Option<&CredentialVault>,
        fallback_scoped_accounts: &BTreeMap<ExchangeId, String>,
        reason_tag: &str,
    ) -> (Vec<ExecutionReport>, usize) {
        let targets: Vec<DirectionalLivePosition> = {
            let guard = self.directional_positions.read();
            let mut matched_groups: Vec<Uuid> = Vec::new();
            let mut out: Vec<DirectionalLivePosition> = Vec::new();
            for pos in guard.iter() {
                if Self::matches_directional_unwind_scope(
                    pos,
                    instance_id,
                    exchange_filter,
                    symbol_filter,
                    (close_perp, liquidate_spot),
                ) {
                    if exchange_filter.is_none() && symbol_filter.is_none() {
                        if let Some(gid) = pos.pair_group_id {
                            if !matched_groups.contains(&gid) {
                                matched_groups.push(gid);
                            }
                        }
                    }
                    out.push(pos.clone());
                }
            }
            if !matched_groups.is_empty() {
                for pos in guard.iter() {
                    if pos
                        .pair_group_id
                        .is_some_and(|gid| matched_groups.contains(&gid))
                        && !out.iter().any(|existing| existing.id == pos.id)
                    {
                        out.push(pos.clone());
                    }
                }
            }
            out
        };

        let mut reports = Vec::new();
        for pos in targets {
            let exit_side = pos.side.opposite();
            let ref_px = store
                .get_book(pos.exchange, &pos.symbol, pos.instrument)
                .and_then(|b| match pos.side {
                    Side::Buy => b.best_bid().map(|l| l.price),
                    Side::Sell => b.best_ask().map(|l| l.price),
                })
                .filter(|px| *px > Decimal::ZERO)
                .unwrap_or(pos.entry_price);
            let collar_px = self.compute_bounded_exit_limit_price(
                pos.exchange,
                &pos.symbol,
                pos.instrument,
                exit_side,
                ref_px,
            );
            let close_req = OrderRequest {
                client_order_id: crate::execution::next_neutral_client_order_id('u'),
                exchange: pos.exchange,
                symbol: pos.symbol.clone(),
                instrument: pos.instrument,
                side: exit_side,
                order_type: OrderType::IocLimit,
                quantity: pos.base_qty,
                limit_price: Some(collar_px),
                is_rollback: false,
                reduce_only: pos.instrument == InstrumentType::Perp,
            };
            let chosen_accounts = if pos.scoped_accounts.is_empty() {
                fallback_scoped_accounts
            } else {
                &pos.scoped_accounts
            };
            let exit_res = Self::execute_scoped_exit_leg(
                &executor,
                vault,
                chosen_accounts,
                0,
                close_req,
            )
            .await;
            if !exit_res.success || exit_res.is_ambiguous() || exit_res.filled_qty <= Decimal::ZERO
            {
                continue;
            }
            let filled = exit_res.filled_qty.min(pos.base_qty);
            let remaining = (pos.base_qty - filled).max(Decimal::ZERO).normalize();
            let closed_slice = self.apply_directional_exit_fill(&pos, filled, remaining);
            reports.push(Self::build_directional_close_report(
                &closed_slice,
                exit_res,
                store,
                reason_tag,
            ));
        }

        let remaining_count = self
            .directional_positions
            .read()
            .iter()
            .filter(|pos| {
                Self::matches_directional_unwind_scope(
                    pos,
                    instance_id,
                    exchange_filter,
                    symbol_filter,
                    (close_perp, liquidate_spot),
                )
            })
            .count();
        (reports, remaining_count)
    }

    fn apply_directional_exit_fill(
        &self,
        pos: &DirectionalLivePosition,
        filled_qty: Decimal,
        remaining_qty: Decimal,
    ) -> DirectionalLivePosition {
        let mut closed_slice = pos.clone();
        closed_slice.base_qty = filled_qty;
        if pos.base_qty > Decimal::ZERO {
            closed_slice.notional_usd =
                (pos.notional_usd * (filled_qty / pos.base_qty)).round_dp(2);
        }
        if remaining_qty <= EXIT_FILL_EPSILON {
            self.directional_positions
                .write()
                .retain(|d| d.id != pos.id);
            let _ = self.delete_directional_position(pos.id);
        } else {
            let mut updated_opt = None;
            {
                let mut guard = self.directional_positions.write();
                if let Some(slot) = guard.iter_mut().find(|d| d.id == pos.id) {
                    let ratio = (remaining_qty / slot.base_qty).max(Decimal::ZERO);
                    slot.base_qty = remaining_qty;
                    slot.notional_usd = (slot.notional_usd * ratio).round_dp(2);
                    updated_opt = Some(slot.clone());
                }
            }
            if let Some(ref updated) = updated_opt {
                let _ = self.persist_directional_position(updated);
            }
        }
        closed_slice
    }

    /// 在可选 `CredentialVault` 子账户上下文中执行退场单，并在命中 `AmbiguousTimeout` 时自动执行退避权威反查。
    pub(super) async fn execute_scoped_exit_leg(
        executor: &Arc<dyn ExchangeExecutor>,
        vault: Option<&CredentialVault>,
        scoped_accounts: &BTreeMap<ExchangeId, String>,
        leg_index: usize,
        req: OrderRequest,
    ) -> LegExecutionResult {
        let exec = Arc::clone(executor);
        let sent_at_ms = Utc::now().timestamp_millis();
        let fut = async move {
            let mut res = exec.execute_order(leg_index, req.clone()).await;
            Self::reconcile_exit_leg_if_ambiguous(&exec, &req, sent_at_ms, &mut res).await;
            res
        };
        if let Some(v) = vault.filter(|_| !scoped_accounts.is_empty()) {
            let map: HashMap<ExchangeId, String> = scoped_accounts
                .iter()
                .map(|(&ex, acct)| (ex, acct.clone()))
                .collect();
            v.with_scoped_accounts(map, fut).await
        } else {
            fut.await
        }
    }

    pub(super) async fn reconcile_exit_leg_if_ambiguous(
        executor: &Arc<dyn ExchangeExecutor>,
        req: &OrderRequest,
        sent_at_ms: i64,
        res: &mut LegExecutionResult,
    ) {
        if !res.is_ambiguous() {
            return;
        }
        for _ in 0..EXIT_AMBIGUOUS_PROBES {
            tokio::time::sleep(Duration::from_millis(EXIT_AMBIGUOUS_BACKOFF_MS)).await;
            let Some(prog) = executor.reconcile_ambiguous_order(req, sent_at_ms).await else {
                continue;
            };
            if prog.filled_qty > Decimal::ZERO {
                let px_opt = (prog.avg_fill_price > Decimal::ZERO)
                    .then_some(prog.avg_fill_price)
                    .or_else(|| req.limit_price.filter(|p| *p > Decimal::ZERO));
                if let Some(px) = px_opt {
                    res.filled_qty = prog.filled_qty;
                    res.avg_fill_price = px;
                    res.success = true;
                    res.certainty = OrderDeliveryCertainty::Confirmed;
                    res.error = None;
                }
                return;
            }
            if prog.is_terminal {
                res.filled_qty = Decimal::ZERO;
                res.success = false;
                res.certainty = OrderDeliveryCertainty::RejectedZeroExposure;
                return;
            }
        }
    }

    /// 计算带 `±150 bps` 滑点保护领口并按交易所 `price_tick` 对齐的退场 `IocLimit` 限价。
    pub(super) fn compute_bounded_exit_limit_price(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        side: Side,
        ref_px: Decimal,
    ) -> Decimal {
        let base_px = ref_px.max(dec!(0.00000001));
        let raw_px = match side {
            Side::Buy => base_px * (Decimal::ONE + EXIT_COLLAR_BPS / dec!(10000)),
            Side::Sell => base_px * (Decimal::ONE - EXIT_COLLAR_BPS / dec!(10000)),
        };
        if let Some(ref cat) = *self.catalog.read() {
            if let Some(spec) = cat.get(exchange, symbol, instrument) {
                let tick = spec.price_tick;
                if tick > Decimal::ZERO {
                    let steps = match side {
                        Side::Buy => (raw_px / tick).ceil(),
                        Side::Sell => (raw_px / tick).floor(),
                    };
                    let aligned = (steps * tick).normalize();
                    if aligned > Decimal::ZERO {
                        return aligned;
                    }
                }
            }
        }
        raw_px.round_dp(8).normalize()
    }

    /// 统一评估单腿方向型持仓与 `pair_group_id` 双币协整配对组的三屏障退出条件；配对组按名义金额加权联合收益判定，触发时整组两腿同步退场。
    pub(super) fn collect_due_directional_and_paired_positions(
        positions: &[DirectionalLivePosition],
        store: &MarketStore,
        now_ms: i64,
    ) -> Vec<(DirectionalLivePosition, Decimal, &'static str)> {
        let mut due = Vec::new();
        let mut visited_groups: Vec<Uuid> = Vec::new();
        for pos in positions {
            let Some(gid) = pos.pair_group_id else {
                if let Some(hit) = Self::check_directional_barrier(pos, store, now_ms) {
                    due.push(hit);
                }
                continue;
            };
            if visited_groups.contains(&gid) {
                continue;
            }
            visited_groups.push(gid);
            let members: Vec<&DirectionalLivePosition> = positions
                .iter()
                .filter(|p| p.pair_group_id == Some(gid))
                .collect();
            if members.len() == 1 {
                if let Some(hit) = Self::check_directional_barrier(members[0], store, now_ms) {
                    due.push(hit);
                }
                continue;
            }
            due.extend(Self::check_paired_group_barrier(&members, store, now_ms));
        }
        due
    }

    fn check_paired_group_barrier(
        members: &[&DirectionalLivePosition],
        store: &MarketStore,
        now_ms: i64,
    ) -> Vec<(DirectionalLivePosition, Decimal, &'static str)> {
        let Some(first) = members.first() else {
            return Vec::new();
        };
        let timed_out = members
            .iter()
            .any(|m| (now_ms - m.opened_at_ms) >= m.max_hold_ms);
        let mut weighted_bps = Decimal::ZERO;
        let mut total_notional = Decimal::ZERO;
        let mut marks: Vec<Decimal> = Vec::with_capacity(members.len());
        let mut all_quoted = true;

        for m in members {
            let mark_opt = store
                .get_book(m.exchange, &m.symbol, m.instrument)
                .and_then(|b| match m.side {
                    Side::Buy => b.best_bid().map(|l| l.price),
                    Side::Sell => b.best_ask().map(|l| l.price),
                })
                .filter(|px| *px > Decimal::ZERO);
            match mark_opt {
                Some(px) if m.entry_price > Decimal::ZERO => {
                    let leg_bps = match m.side {
                        Side::Buy => ((px - m.entry_price) / m.entry_price) * dec!(10000),
                        Side::Sell => ((m.entry_price - px) / m.entry_price) * dec!(10000),
                    };
                    let w = m.notional_usd.max(Decimal::ONE);
                    weighted_bps += leg_bps * w;
                    total_notional += w;
                    marks.push(px);
                }
                _ => {
                    all_quoted = false;
                    marks.push(m.entry_price);
                }
            }
        }

        let tag_opt = if all_quoted && total_notional > Decimal::ZERO {
            let pair_bps = weighted_bps / total_notional;
            if pair_bps >= first.take_profit_bps {
                Some("TAKE_PROFIT")
            } else if pair_bps <= first.stop_loss_bps {
                Some("STOP_LOSS")
            } else if timed_out {
                Some("TIME_HORIZON")
            } else {
                None
            }
        } else if timed_out {
            Some("TIME_HORIZON")
        } else {
            None
        };

        let Some(tag) = tag_opt else {
            return Vec::new();
        };
        members
            .iter()
            .zip(marks)
            .map(|(m, px)| ((*m).clone(), px, tag))
            .collect()
    }

    /// 评估单腿量化实盘持仓是否触及止盈、止损或时间屏障。
    pub(super) fn check_directional_barrier(
        pos: &DirectionalLivePosition,
        store: &MarketStore,
        now_ms: i64,
    ) -> Option<(DirectionalLivePosition, Decimal, &'static str)> {
        let timed_out = (now_ms - pos.opened_at_ms) >= pos.max_hold_ms;
        let book = store.get_book(pos.exchange, &pos.symbol, pos.instrument);
        let mark_opt = book.and_then(|b| match pos.side {
            Side::Buy => b.best_bid().map(|l| l.price),
            Side::Sell => b.best_ask().map(|l| l.price),
        });
        if let Some(mark_px) = mark_opt.filter(|p| *p > Decimal::ZERO) {
            let cur_bps = match pos.side {
                Side::Buy => ((mark_px - pos.entry_price) / pos.entry_price) * dec!(10000),
                Side::Sell => ((pos.entry_price - mark_px) / pos.entry_price) * dec!(10000),
            };
            if cur_bps >= pos.take_profit_bps {
                return Some((pos.clone(), mark_px, "TAKE_PROFIT"));
            }
            if cur_bps <= pos.stop_loss_bps {
                return Some((pos.clone(), mark_px, "STOP_LOSS"));
            }
            if let (Some(act_bps), Some(retrace_bps)) =
                (pos.trailing_activation_bps, pos.trailing_retrace_bps)
            {
                let eff_peak = pos.peak_favorable_bps.max(cur_bps);
                if eff_peak >= act_bps {
                    let dynamic_retrace = retrace_bps.max((eff_peak * dec!(0.36)).round_dp(2));
                    let trail_floor = (eff_peak - dynamic_retrace).max(dec!(6.0));
                    if cur_bps <= trail_floor {
                        return Some((pos.clone(), mark_px, "TRAILING_STOP"));
                    }
                }
            }
            if timed_out {
                return Some((pos.clone(), mark_px, "TIME_HORIZON"));
            }
        } else if timed_out {
            return Some((pos.clone(), pos.entry_price, "TIME_HORIZON"));
        }
        None
    }

    /// 构造单腿方向型量化实盘持仓平仓回报，按结算计价币一次精确折算 USD 损益并扣除平仓手续费（严禁二次汇率乘算）。
    pub(super) fn build_directional_close_report(
        pos: &DirectionalLivePosition,
        exit_res: LegExecutionResult,
        store: &MarketStore,
        barrier_tag: &str,
    ) -> ExecutionReport {
        let now_ms = Utc::now().timestamp_millis();
        let fx_to_usd = store
            .try_venue_quote_to_usdt_rate_at(pos.exchange, &pos.symbol, now_ms)
            .unwrap_or_else(|| store.venue_quote_to_usdt_rate_at(pos.exchange, &pos.symbol, now_ms));
        let gross_pnl_usd = match pos.side {
            Side::Buy => (exit_res.avg_fill_price - pos.entry_price) * pos.base_qty * fx_to_usd,
            Side::Sell => (pos.entry_price - exit_res.avg_fill_price) * pos.base_qty * fx_to_usd,
        };
        let exit_fee = exit_res.fee_usd.round_dp(4);
        let close_realized_pnl = (gross_pnl_usd - exit_fee).round_dp(4);
        ExecutionReport {
            execution_id: Uuid::new_v4(),
            execution_instance_id: pos.opening_strategy_id.clone(),
            opportunity_id: pos.pair_group_id.unwrap_or(pos.id),
            strategy: pos.strategy,
            summary: format!(
                "{} Directional Unwind [{}] {:?} {} @ {} (PnL {:+.4} USD)",
                pos.symbol,
                barrier_tag,
                exit_res.side,
                pos.exchange,
                exit_res.avg_fill_price.round_dp(4),
                close_realized_pnl
            ),
            status: ExecutionStatus::Filled,
            notional_usd: pos.notional_usd,
            expected_profit_usd: Decimal::ZERO,
            realized_pnl_usd: close_realized_pnl,
            total_fees_usd: exit_fee,
            leg_results: vec![exit_res.clone()],
            rollback_results: Vec::new(),
            total_latency_us: exit_res.latency_us,
            timestamp_ms: now_ms,
            notes: format!(
                "[CLOSE_DIRECTIONAL:{}:{}] {}",
                pos.id, barrier_tag, pos.route_key
            ),
        }
    }
}

mod exit_evaluator;
mod reconciliation;

// --- Cross-Exchange Inventory Skew & Rebalancing Planner ---

pub use arb_state::inventory::{AssetSkewRow, InventoryRebalancer, InventorySkewReport, RebalanceTransferPlan};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{FeedSource, FundingRateTick, OrderBookSnapshot, PriceLevel};

    fn sample_book(
        ex: ExchangeId,
        sym: &str,
        bid: Decimal,
        ask: Decimal,
        ts: i64,
    ) -> OrderBookSnapshot {
        OrderBookSnapshot {
            exchange: ex,
            symbol: sym.to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(bid, dec!(100))],
            asks: vec![PriceLevel::new(ask, dec!(100))],
            sequence: 1,
            timestamp_ms: ts,
            source: FeedSource::LiveWs,
        }
    }

    /// 验证重启恢复存量持仓时：盘口未就绪前不伪造 $1 价格，费率未就绪前不因默认 0% 年化误触发自动平仓。
    #[test]
    pub(super) fn reconciled_position_waits_for_books_and_skips_yield_exit_until_funding_ready() {
        let store = MarketStore::new();
        let mgr = PositionManager::new_in_memory();
        let live_legs = vec![
            (ExchangeId::Hyperliquid, "ATOM/USDT".to_string(), dec!(25)),
            (ExchangeId::Binance, "ATOM/USDT".to_string(), dec!(-25)),
        ];

        let pairs = vec![("ATOM/USDT".to_string(), ExchangeId::Hyperliquid, ExchangeId::Binance, dec!(25))];
        // 1. 盘口尚未到达时暂缓重建，防止退化为 $1 价格误触发强平距离保护
        mgr.reconcile_from_live_perp_positions(&live_legs, &store, &pairs);
        assert_eq!(mgr.open_count(), 0);

        // 2. 双腿盘口到达但资金费率尚未到达：正常重建持仓，且即使超过 10s 宽限期也不得误触发低年化平仓
        let now_ms = Utc::now().timestamp_millis();
        store.update_book(sample_book(
            ExchangeId::Hyperliquid,
            "ATOM/USDT",
            dec!(1.006),
            dec!(1.007),
            now_ms,
        ));
        store.update_book(sample_book(
            ExchangeId::Binance,
            "ATOM/USDT",
            dec!(1.007),
            dec!(1.008),
            now_ms,
        ));
        mgr.reconcile_from_live_perp_positions(&live_legs, &store, &[]);
        assert_eq!(mgr.open_count(), 0);
        mgr.reconcile_from_live_perp_positions(&live_legs, &store, &pairs);
        assert_eq!(mgr.open_count(), 1);
        mgr.positions.write()[0].opened_at_ms = now_ms - 30_000;
        assert!(mgr.mark_to_market(&store, dec!(8.0)).is_empty());

        // 3. 即使真实费率降为 0%，未满 4 小时锁仓期（例如仅持有 30 秒）也绝不提前折腾平仓亏手续费；满 4 小时无息或满 45 分钟严重倒贴才平仓
        for ex in [ExchangeId::Hyperliquid, ExchangeId::Binance] {
            store.update_funding(FundingRateTick {
                exchange: ex,
                symbol: "ATOM/USDT".to_string(),
                funding_rate: Decimal::ZERO,
                mark_price: dec!(1.007),
                index_price: dec!(1.007),
                next_funding_time_ms: now_ms + 3_600_000,
                timestamp_ms: now_ms,
                source: FeedSource::LiveWs,
            });
        }
        assert!(
            mgr.mark_to_market(&store, dec!(8.0)).is_empty(),
            "0% APR within 4h minimum lock window must hold to avoid churning round-trip fees"
        );
        mgr.positions.write()[0].opened_at_ms = now_ms - (MIN_HOLD_BEFORE_ZERO_YIELD_EXIT_MS + 5_000);
        assert_eq!(mgr.mark_to_market(&store, dec!(8.0)).len(), 1);
    }

    struct UnwindTestExecutor {
        mgr: PositionManager,
        pos_id: Uuid,
        fail_spot_leg: bool,
        observed_closing_status: parking_lot::Mutex<bool>,
        dispatched: parking_lot::Mutex<Vec<OrderRequest>>,
    }

    #[async_trait::async_trait]
    impl ExchangeExecutor for UnwindTestExecutor {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            let st = self
                .mgr
                .all_positions()
                .into_iter()
                .find(|p| p.id == self.pos_id)
                .map(|p| p.status);
            if st == Some(PositionStatus::Closing) {
                *self.observed_closing_status.lock() = true;
            }
            self.dispatched.lock().push(req.clone());
            let ok = !(self.fail_spot_leg && req.instrument == InstrumentType::Spot);
            LegExecutionResult {
                leg_index,
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: if ok { req.quantity } else { Decimal::ZERO },
                avg_fill_price: dec!(2000),
                fee_usd: if ok { dec!(0.4) } else { Decimal::ZERO },
                fee_in_base_qty: Decimal::ZERO,
                success: ok,
                is_rollback: req.is_rollback,
                certainty: if ok {
                    crate::types::OrderDeliveryCertainty::Confirmed
                } else {
                    crate::types::OrderDeliveryCertainty::RejectedZeroExposure
                },
                exchange_order_id: ok.then(|| format!("unwind-{}", leg_index)),
                error: (!ok).then(|| "Filter failure: LOT_SIZE".to_string()),
                latency_us: 80,
            }
        }
    }

    fn seed_spot_perp_funding_report(qty: Decimal) -> ExecutionReport {
        ExecutionReport {
            execution_id: Uuid::new_v4(),
            execution_instance_id: Some("inst-fund-eth".into()),
            opportunity_id: Uuid::new_v4(),
            strategy: StrategyKind::FundingRate,
            summary: "ETH Spot-Perp Funding".into(),
            status: ExecutionStatus::Filled,
            notional_usd: qty * dec!(2000),
            expected_profit_usd: dec!(5),
            realized_pnl_usd: dec!(-1.2),
            total_fees_usd: dec!(1.2),
            leg_results: vec![
                LegExecutionResult {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    requested_qty: qty,
                    filled_qty: qty,
                    avg_fill_price: dec!(2000),
                    fee_usd: dec!(0.6),
                    fee_in_base_qty: dec!(0.001),
                    success: true,
                    is_rollback: false,
                    certainty: crate::types::OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("spot-1".into()),
                    error: None,
                    latency_us: 90,
                },
                LegExecutionResult {
                    leg_index: 1,
                    exchange: ExchangeId::Okx,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    requested_qty: qty,
                    filled_qty: qty,
                    avg_fill_price: dec!(2002),
                    fee_usd: dec!(0.6),
                    fee_in_base_qty: Decimal::ZERO,
                    success: true,
                    is_rollback: false,
                    certainty: crate::types::OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("perp-1".into()),
                    error: None,
                    latency_us: 95,
                },
            ],
            rollback_results: Vec::new(),
            total_latency_us: 100,
            timestamp_ms: Utc::now().timestamp_millis(),
            notes: String::new(),
        }
    }

    /// 验证双腿平仓原子置 `Closing`、按扣费后现货余额 `0.999 ETH` 截断、永续腿传 `reduce_only=true`，且单边失败转入 `ManualInterventionRequired` 绝不重复市价砸盘。
    #[tokio::test]
    async fn dual_leg_unwind_clamps_post_fee_spot_sets_reduce_only_and_halts_on_partial_failure() {
        let mgr = PositionManager::new_in_memory();
        let pf = AccountPortfolio::new_paper(&crate::config::SystemConfig::default().paper, &[]);
        pf.set_spot_balance(ExchangeId::Binance, "ETH", dec!(0.999));
        mgr.attach_portfolio(pf);
        mgr.attach_catalog(arb_venues::catalog::InstrumentCatalog::new());

        mgr.record_funding_entry(&seed_spot_perp_funding_report(dec!(1.0)), dec!(25));
        let pos_id = mgr.all_positions()[0].id;
        let exec_ok = Arc::new(UnwindTestExecutor {
            mgr: mgr.clone(),
            pos_id,
            fail_spot_leg: false,
            observed_closing_status: parking_lot::Mutex::new(false),
            dispatched: parking_lot::Mutex::new(Vec::new()),
        });
        let (closed, _) = mgr
            .close_position_with_report(pos_id, exec_ok.clone(), None, "target_exit")
            .await
            .expect("clean dual-leg unwind");
        assert!(*exec_ok.observed_closing_status.lock());
        assert_eq!(closed.status, PositionStatus::Closed);
        let sent = exec_ok.dispatched.lock().clone();
        let spot_req = sent.iter().find(|r| r.instrument == InstrumentType::Spot).unwrap();
        let perp_req = sent.iter().find(|r| r.instrument == InstrumentType::Perp).unwrap();
        assert_eq!(spot_req.quantity, dec!(0.999));
        assert!(!spot_req.reduce_only);
        assert_eq!(perp_req.quantity, dec!(1.0));
        assert!(perp_req.reduce_only);
        assert!(!perp_req.is_rollback);

        // 第二笔持仓：模拟现货腿平仓拒单、永续腿已成交 -> 必须立即发射 1 笔有界限价回补单中性化裸敞口并转入 ManualInterventionRequired，且二次调用零发单
        let mgr2 = PositionManager::new_in_memory();
        mgr2.record_funding_entry(&seed_spot_perp_funding_report(dec!(1.0)), dec!(25));
        let pos2_id = mgr2.all_positions()[0].id;
        let exec_fail = Arc::new(UnwindTestExecutor {
            mgr: mgr2.clone(),
            pos_id: pos2_id,
            fail_spot_leg: true,
            observed_closing_status: parking_lot::Mutex::new(false),
            dispatched: parking_lot::Mutex::new(Vec::new()),
        });
        assert!(mgr2
            .close_position_with_report(pos2_id, exec_fail.clone(), None, "auto_exit")
            .await
            .is_err());
        let fail_orders = exec_fail.dispatched.lock().clone();
        assert_eq!(fail_orders.len(), 3);
        assert!(fail_orders[2].is_rollback);
        assert_eq!(fail_orders[2].instrument, InstrumentType::Perp);
        assert_eq!(fail_orders[2].side, Side::Sell);
        assert_eq!(fail_orders[2].order_type, OrderType::IocLimit);
        assert_eq!(
            mgr2.all_positions()[0].status,
            PositionStatus::ManualInterventionRequired
        );
        // 再次触发平仓必须被原子锁立即拦截，绝不向已锁定的持仓重复发单！
        assert!(mgr2
            .close_position_with_report(pos2_id, exec_fail.clone(), None, "timer_retry")
            .await
            .is_err());
        assert_eq!(exec_fail.dispatched.lock().len(), 3);
    }

    /// 验证跨所永续部分成交配平后按真实杠杆计算强平距离（严禁硬编码 `3.0x`），且仅在双腿盘口均新鲜时触发逆向扩口止损。
    #[test]
    fn basis_mr_entry_computes_real_leverage_liq_distance_and_adverse_stop_loss_fires() {
        let store = MarketStore::new();
        let mgr = PositionManager::new_in_memory();
        let now_ms = Utc::now().timestamp_millis();
        let mut rep = seed_spot_perp_funding_report(dec!(1.0));
        rep.timestamp_ms = now_ms - 20_000;
        rep.strategy = StrategyKind::Spatial;
        rep.leg_results[0].instrument = InstrumentType::Perp;
        rep.leg_results[0].filled_qty = dec!(0.6);
        rep.leg_results[1].filled_qty = dec!(0.6);
        let opp = ArbitrageOpportunity {
            id: rep.opportunity_id,
            strategy: StrategyKind::Spatial,
            algorithm: Some(crate::types::AlgorithmId::PerpBasisMeanReversion),
            route_key: "basis_mr:ETH/USDT:binance->okx".into(),
            summary: "Basis MR".into(),
            gross_edge_bps: dec!(20),
            estimated_fees_bps: dec!(8),
            net_edge_bps: dec!(12),
            expected_profit_usd: dec!(2.4),
            notional_usd: dec!(1200),
            annualized_yield_pct: None,
            legs: Vec::new(),
            detected_at_ms: rep.timestamp_ms,
        };
        mgr.record_hedged_opportunity_entry_with_leverage(&opp, &rep, &store, dec!(5.0));
        assert_eq!(mgr.open_count(), 1);
        assert_eq!(mgr.all_positions()[0].base_qty, dec!(0.6));
        assert_eq!(mgr.all_positions()[0].leverage, dec!(5.0));
        assert!(
            mgr.all_positions()[0].distance_to_liq_pct < dec!(19.0)
                && mgr.all_positions()[0].distance_to_liq_pct > dec!(17.0),
            "5x leverage liquidation distance must reflect ~18.2%, never hardcoded 3.0x (~31.5%)"
        );

        // 单所盘口陈旧超过新鲜度上限时，必须阻断 45 bps 假价差止损！
        store.update_book(sample_book(
            ExchangeId::Binance,
            "ETH/USDT",
            dec!(2000),
            dec!(2000.5),
            now_ms - 10_000,
        ));
        store.update_book(sample_book(
            ExchangeId::Okx,
            "ETH/USDT",
            dec!(2013),
            dec!(2013.5),
            now_ms,
        ));
        assert!(
            mgr.mark_to_market(&store, dec!(8.0)).is_empty(),
            "stale book on one leg must suppress false spread stop-loss"
        );

        // 双所盘口均新鲜且基差逆向扩大 > 45 bps 止损线 -> 正常触发止损退出
        store.update_book(sample_book(ExchangeId::Binance, "ETH/USDT", dec!(2000), dec!(2000.5), now_ms));
        store.update_book(sample_book(ExchangeId::Okx, "ETH/USDT", dec!(2013), dec!(2013.5), now_ms));
        let due = mgr.mark_to_market(&store, dec!(8.0));
        assert_eq!(due.len(), 1);
    }

    /// 验证单腿方向型仓位（3.4.1）：跨 `redb` 重启持久化不丢失、退场严格包裹 `with_scoped_accounts` 路由至子账户，且部分成交仅扣减剩余数量绝不删丢未平残仓！
    #[tokio::test]
    async fn directional_exit_uses_scoped_subaccount_decrements_partial_fill_and_persists_across_redb_restart() {
        use crate::execution::live::{CredentialVault, SubAccountCredential};
        use crate::wal::ExecutionCrashWal;

        struct ScopedPartialExitExecutor {
            vault: CredentialVault,
            first_partial_qty: Decimal,
            call_count: parking_lot::Mutex<usize>,
            observed_keys: parking_lot::Mutex<Vec<Option<String>>>,
            observed_reqs: parking_lot::Mutex<Vec<OrderRequest>>,
        }

        #[async_trait::async_trait]
        impl ExchangeExecutor for ScopedPartialExitExecutor {
            async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
                let mut calls = self.call_count.lock();
                *calls += 1;
                let idx = *calls;
                drop(calls);
                self.observed_keys.lock().push(self.vault.get().binance_key);
                self.observed_reqs.lock().push(req.clone());
                let fill_qty = if idx == 1 {
                    self.first_partial_qty.min(req.quantity)
                } else {
                    req.quantity
                };
                LegExecutionResult {
                    leg_index,
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: fill_qty,
                    avg_fill_price: dec!(2050),
                    fee_usd: dec!(0.25),
                    fee_in_base_qty: Decimal::ZERO,
                    success: true,
                    is_rollback: req.is_rollback,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some(format!("dir-exit-{idx}")),
                    error: None,
                    latency_us: 50,
                }
            }
        }

        let tmp_dir = std::env::temp_dir().join(format!("arb_dir_pos_wal_{}", Uuid::new_v4()));
        let wal_path = tmp_dir.join("worker_pos.redb");
        let now_ms = Utc::now().timestamp_millis();

        {
            let wal = ExecutionCrashWal::open(Some(&wal_path)).unwrap();
            let mgr = PositionManager::new_in_memory();
            mgr.attach_persist_hook(wal.position_persist_hook().unwrap());

            let opp = ArbitrageOpportunity {
                id: Uuid::new_v4(),
                strategy: StrategyKind::Spatial,
                algorithm: Some(crate::types::AlgorithmId::QuantOfiLeadLag),
                route_key: "quant_ofi:ETH/USDT:binance:long".into(),
                summary: "Quant OFI Long".into(),
                gross_edge_bps: dec!(20),
                estimated_fees_bps: dec!(8),
                net_edge_bps: dec!(12),
                expected_profit_usd: dec!(4.8),
                notional_usd: dec!(4000),
                annualized_yield_pct: None,
                legs: vec![crate::types::PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: dec!(2000),
                    quantity: dec!(2.0),
                    client_order_id: None,
                    reduce_only: false,
                }],
                detected_at_ms: now_ms - 5_000,
            };
            let rep = ExecutionReport {
                execution_id: Uuid::new_v4(),
                execution_instance_id: Some("inst-quant-sub9".into()),
                opportunity_id: opp.id,
                strategy: StrategyKind::Spatial,
                summary: "Quant OFI".into(),
                status: ExecutionStatus::Filled,
                notional_usd: dec!(4000),
                expected_profit_usd: dec!(4.8),
                realized_pnl_usd: dec!(-0.8),
                total_fees_usd: dec!(0.8),
                leg_results: vec![LegExecutionResult {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    requested_qty: dec!(2.0),
                    filled_qty: dec!(2.0),
                    avg_fill_price: dec!(2000),
                    fee_usd: dec!(0.8),
                    fee_in_base_qty: Decimal::ZERO,
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("entry-1".into()),
                    error: None,
                    latency_us: 40,
                }],
                rollback_results: Vec::new(),
                total_latency_us: 40,
                timestamp_ms: now_ms - 5_000,
                notes: String::new(),
            };
            mgr.record_directional_quant_entry_with_accounts(
                &opp,
                &rep,
                BTreeMap::from([(ExchangeId::Binance, "bn-quant-sub9".to_string())]),
            );
            assert_eq!(mgr.all_directional_positions().len(), 1);
        }

        // 模拟进程重启重新打开同一 redb 数据库：单腿方向型仓位与子账户映射 100% 恢复！
        let wal_reopened = ExecutionCrashWal::open(Some(&wal_path)).unwrap();
        let mgr_reopened = PositionManager::new_in_memory();
        mgr_reopened.attach_persist_hook(wal_reopened.position_persist_hook().unwrap());
        assert_eq!(mgr_reopened.all_directional_positions().len(), 1);
        assert_eq!(mgr_reopened.all_directional_positions()[0].base_qty, dec!(2.0));

        let vault = CredentialVault::default();
        vault.sync_sub_accounts(HashMap::from([(
            "bn-quant-sub9".to_string(),
            SubAccountCredential {
                account_id: "bn-quant-sub9".to_string(),
                exchange: ExchangeId::Binance,
                is_testnet: false,
                api_key: "sub9-live-key".to_string(),
                api_secret: "sub9-live-sec".to_string(),
                passphrase: String::new(),
                clock_offset_ms: 0,
            },
        )]));

        let store = MarketStore::new();
        store.update_book(sample_book(
            ExchangeId::Binance,
            "ETH/USDT",
            dec!(2050),
            dec!(2051),
            now_ms,
        ));

        let exec = Arc::new(ScopedPartialExitExecutor {
            vault: vault.clone(),
            first_partial_qty: dec!(0.8),
            call_count: parking_lot::Mutex::new(0),
            observed_keys: parking_lot::Mutex::new(Vec::new()),
            observed_reqs: parking_lot::Mutex::new(Vec::new()),
        });

        // 第 1 次止盈仅部分成交 0.8 ETH -> 必须保留剩余 1.2 ETH 并同步更新 redb！
        let r1 = mgr_reopened
            .settle_due_directional_positions_with_vault(&store, exec.clone(), Some(&vault))
            .await;
        assert_eq!(r1.len(), 1);
        assert_eq!(
            exec.observed_keys.lock()[0].as_deref(),
            Some("sub9-live-key"),
            "Directional exit MUST execute inside with_scoped_accounts for subaccount bn-quant-sub9"
        );
        assert_eq!(exec.observed_reqs.lock()[0].order_type, OrderType::IocLimit);
        assert!(exec.observed_reqs.lock()[0].reduce_only);
        assert_eq!(mgr_reopened.all_directional_positions().len(), 1);
        assert_eq!(mgr_reopened.all_directional_positions()[0].base_qty, dec!(1.2));

        // 第 2 次平掉剩余 1.2 ETH -> 内存与 redb 同步归档清空！
        let r2 = mgr_reopened
            .settle_due_directional_positions_with_vault(&store, exec.clone(), Some(&vault))
            .await;
        assert_eq!(r2.len(), 1);
        assert!(mgr_reopened.all_directional_positions().is_empty());
        drop(mgr_reopened);
        drop(wal_reopened);

        let wal_final = ExecutionCrashWal::open(Some(&wal_path)).unwrap();
        let mgr_final = PositionManager::new_in_memory();
        mgr_final.attach_persist_hook(wal_final.position_persist_hook().unwrap());
        assert!(mgr_final.all_directional_positions().is_empty());
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    /// 验证对冲退场 Ambiguous 对账、单腿部分成交禁止标 `Closed`（紧急回补中性化）、缺失资金费率严禁伪造 `+0.0003` 及单腿强平/ADL 非对称残腿自动平仓（3.4.2–3.4.4）！
    #[tokio::test]
    async fn hedged_exit_reconciles_ambiguous_rejects_partial_close_skips_fake_funding_and_unwinds_adl_asymmetry() {
        struct AmbiguousAndPartialUnwindExecutor {
            ambiguous_first_perp: bool,
            partial_long_ratio: Option<Decimal>,
            dispatched: parking_lot::Mutex<Vec<OrderRequest>>,
        }

        #[async_trait::async_trait]
        impl ExchangeExecutor for AmbiguousAndPartialUnwindExecutor {
            async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
                self.dispatched.lock().push(req.clone());
                if self.ambiguous_first_perp
                    && !req.is_rollback
                    && req.instrument == InstrumentType::Perp
                    && leg_index == 1
                {
                    return LegExecutionResult {
                        leg_index,
                        exchange: req.exchange,
                        symbol: req.symbol,
                        instrument: req.instrument,
                        side: req.side,
                        requested_qty: req.quantity,
                        filled_qty: Decimal::ZERO,
                        avg_fill_price: Decimal::ZERO,
                        fee_usd: Decimal::ZERO,
                        fee_in_base_qty: Decimal::ZERO,
                        success: false,
                        is_rollback: false,
                        certainty: OrderDeliveryCertainty::AmbiguousTimeout,
                        exchange_order_id: None,
                        error: Some("gateway 504 timeout".into()),
                        latency_us: 1200,
                    };
                }
                let fill_qty = if !req.is_rollback && leg_index == 0 {
                    self.partial_long_ratio
                        .map(|r| (req.quantity * r).normalize())
                        .unwrap_or(req.quantity)
                } else {
                    req.quantity
                };
                LegExecutionResult {
                    leg_index,
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: fill_qty,
                    avg_fill_price: dec!(2005),
                    fee_usd: dec!(0.3),
                    fee_in_base_qty: Decimal::ZERO,
                    success: true,
                    is_rollback: req.is_rollback,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some(format!("oid-{leg_index}")),
                    error: None,
                    latency_us: 60,
                }
            }

            async fn reconcile_ambiguous_order(
                &self,
                req: &OrderRequest,
                _sent_at_ms: i64,
            ) -> Option<crate::types::MakerOrderProgress> {
                Some(crate::types::MakerOrderProgress {
                    exchange_order_id: "reconciled-perp-oid".into(),
                    filled_qty: req.quantity,
                    avg_fill_price: dec!(2004),
                    is_terminal: true,
                })
            }
        }

        let store = MarketStore::new();
        let pf = AccountPortfolio::new_live();
        let mgr = PositionManager::new_in_memory();
        mgr.record_funding_entry(&seed_spot_perp_funding_report(dec!(1.0)), dec!(22));

        // 1. 缺失真实资金费率行情时，settle_funding_interval 必须严格跳过（返回 0），严禁伪造 +0.0003！
        let fake_collected = mgr.settle_funding_interval(&store, &pf);
        assert_eq!(fake_collected, Decimal::ZERO);
        assert_eq!(mgr.all_positions()[0].funding_settlements_count, 0);

        // 2. 平仓遇到 AmbiguousTimeout 时先权威反查，确认已全成后正常归档 Closed
        let pos1_id = mgr.all_positions()[0].id;
        let exec_ambig = Arc::new(AmbiguousAndPartialUnwindExecutor {
            ambiguous_first_perp: true,
            partial_long_ratio: None,
            dispatched: parking_lot::Mutex::new(Vec::new()),
        });
        let (closed1, _) = mgr
            .close_position_with_vault(pos1_id, exec_ambig, Some(&store), None, None, "ambig_test")
            .await
            .expect("Ambiguous exit leg reconciled as filled must close cleanly");
        assert_eq!(closed1.status, PositionStatus::Closed);

        // 3. 单腿部分成交（success == true, filled = 0.4 < 1.0）绝不能标 Closed！必须发射 0.6 回补单并锁定 ManualInterventionRequired
        let mgr_partial = PositionManager::new_in_memory();
        mgr_partial.record_funding_entry(&seed_spot_perp_funding_report(dec!(1.0)), dec!(22));
        let pos2_id = mgr_partial.all_positions()[0].id;
        let exec_partial = Arc::new(AmbiguousAndPartialUnwindExecutor {
            ambiguous_first_perp: false,
            partial_long_ratio: Some(dec!(0.4)),
            dispatched: parking_lot::Mutex::new(Vec::new()),
        });
        assert!(mgr_partial
            .close_position_with_vault(pos2_id, exec_partial.clone(), Some(&store), None, None, "partial_exit")
            .await
            .is_err());
        assert_eq!(
            mgr_partial.all_positions()[0].status,
            PositionStatus::ManualInterventionRequired
        );
        let sent_partial = exec_partial.dispatched.lock().clone();
        assert_eq!(sent_partial.len(), 3);
        assert!(sent_partial[2].is_rollback);
        assert_eq!(sent_partial[2].quantity, dec!(0.6));

        // 4. 双永续对冲组合发生单腿强平/ADL 非对称消失（has_long != has_short）-> 立即锁定警报并平掉残存裸腿！
        let mgr_adl = PositionManager::new_in_memory();
        let mut dual_perp_rep = seed_spot_perp_funding_report(dec!(1.5));
        dual_perp_rep.leg_results[0].instrument = InstrumentType::Perp;
        mgr_adl.record_funding_entry(&dual_perp_rep, dec!(30));
        let now_ms = Utc::now().timestamp_millis();
        store.update_book(sample_book(ExchangeId::Binance, "ETH/USDT", dec!(2000), dec!(2001), now_ms));

        // Okx 空头腿被 ADL 消失，仅剩 Binance 多头 1.5 ETH 裸奔
        let live_after_adl = vec![(ExchangeId::Binance, "ETH/USDT".to_string(), dec!(1.5))];
        mgr_adl.reconcile_from_live_perp_positions(&live_after_adl, &store, &[]);
        let alerts = mgr_adl.drain_asymmetric_leg_alerts();
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].missing_exchange, ExchangeId::Okx);
        assert_eq!(alerts[0].surviving_exchange, ExchangeId::Binance);
        assert_eq!(alerts[0].unwind_side, Side::Sell);
        assert_eq!(alerts[0].unwind_qty, dec!(1.5));

        let exec_adl = Arc::new(AmbiguousAndPartialUnwindExecutor {
            ambiguous_first_perp: false,
            partial_long_ratio: None,
            dispatched: parking_lot::Mutex::new(Vec::new()),
        });
        let adl_rep = mgr_adl
            .unwind_asymmetric_surviving_leg(&alerts[0], &store, exec_adl.clone(), None)
            .await;
        assert_eq!(adl_rep.status, ExecutionStatus::Filled);
        assert!(adl_rep.notes.contains("[PAUSE_STRATEGY_ALERT]"));
        assert_eq!(mgr_adl.all_positions()[0].status, PositionStatus::Closed);
        assert!(exec_adl.dispatched.lock()[0].reduce_only);
    }

    /// 验证单腿方向型实盘持仓刚建仓后遭遇滞后的空对账快照时不会被误删，一旦对账快照观测到该实仓后再归零则立即清理。
    #[test]
    fn directional_position_survives_pre_sighting_stale_reconcile_then_evicts_after_sighted_close() {
        let store = MarketStore::new();
        let mgr = PositionManager::new_in_memory();
        let now_ms = Utc::now().timestamp_millis();
        let opp = ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: Some(crate::types::AlgorithmId::QuantOfiLeadLag),
            route_key: "quant_ofi:AAVE/USDT:hyperliquid:short".to_string(),
            summary: "Quant OFI Short AAVE/USDT".to_string(),
            gross_edge_bps: dec!(18.6),
            estimated_fees_bps: dec!(9.0),
            net_edge_bps: dec!(9.6),
            expected_profit_usd: dec!(0.24),
            notional_usd: dec!(25.16),
            annualized_yield_pct: None,
            legs: vec![crate::types::PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Hyperliquid,
                symbol: "AAVE/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(89.659),
                quantity: dec!(0.28),
                client_order_id: None,
                reduce_only: false,
            }],
            detected_at_ms: now_ms,
        };
        let rep = ExecutionReport {
            execution_id: Uuid::new_v4(),
            execution_instance_id: Some("live-tyo-hl-bn-quant-ofi".to_string()),
            opportunity_id: opp.id,
            strategy: StrategyKind::Spatial,
            summary: "AAVE/USDT short entry".to_string(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(25.16),
            expected_profit_usd: dec!(0.24),
            realized_pnl_usd: dec!(-0.0113),
            total_fees_usd: dec!(0.0113),
            total_latency_us: 15_000,
            leg_results: vec![LegExecutionResult {
                leg_index: 0,
                exchange: ExchangeId::Hyperliquid,
                symbol: "AAVE/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                requested_qty: dec!(0.28),
                filled_qty: dec!(0.28),
                avg_fill_price: dec!(89.866),
                fee_usd: dec!(0.0113),
                fee_in_base_qty: Decimal::ZERO,
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("634255895465".to_string()),
                error: None,
                latency_us: 15_000,
            }],
            rollback_results: Vec::new(),
            notes: String::new(),
            timestamp_ms: now_ms,
        };
        mgr.record_directional_quant_entry(&opp, &rep);
        assert_eq!(mgr.all_directional_positions().len(), 1);
        assert!(!mgr.all_directional_positions()[0].exchange_sighted);

        // 1. 建仓后 1~15s 内控制面同步旧版空对账列表 -> 未曾 sighted 且在宽限期内，必须保留三屏障监控！
        mgr.reconcile_from_live_perp_positions(&[], &store, &[]);
        assert_eq!(mgr.all_directional_positions().len(), 1);

        // 2. 随后对账器扫到 Hyperliquid AAVE/USDT -0.28 空头 -> 单调晋升为 `exchange_sighted = true`
        mgr.reconcile_from_live_perp_positions(
            &[(ExchangeId::Hyperliquid, "AAVE/USDT".to_string(), dec!(-0.28))],
            &store,
            &[],
        );
        assert_eq!(mgr.all_directional_positions().len(), 1);
        assert!(mgr.all_directional_positions()[0].exchange_sighted);

        // 3. 实仓随后在外部平掉归零 -> 已 sighted 的头寸立即同步移除
        mgr.reconcile_from_live_perp_positions(&[], &store, &[]);
        assert!(mgr.all_directional_positions().is_empty());
    }

    #[tokio::test]
    async fn cointegrated_pair_mean_reversion_records_paired_group_and_unwinds_both_legs_atomically() {
        struct PairExitExecutor {
            closed_orders: parking_lot::Mutex<Vec<OrderRequest>>,
        }

        #[async_trait::async_trait]
        impl ExchangeExecutor for PairExitExecutor {
            async fn execute_order(
                &self,
                leg_index: usize,
                req: OrderRequest,
            ) -> LegExecutionResult {
                self.closed_orders.lock().push(req.clone());
                let fill_px = if req.symbol == "OP/USDT" {
                    dec!(2.04)
                } else {
                    dec!(0.99)
                };
                LegExecutionResult {
                    leg_index,
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: req.quantity,
                    avg_fill_price: fill_px,
                    fee_usd: dec!(0.01),
                    fee_in_base_qty: Decimal::ZERO,
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some(format!("exit-{}", req.client_order_id)),
                    error: None,
                    latency_us: 500,
                }
            }
        }

        let store = MarketStore::new();
        let mgr = PositionManager::new_in_memory();
        let now_ms = Utc::now().timestamp_millis();
        store.update_book(sample_book(
            ExchangeId::Binance,
            "OP/USDT",
            dec!(1.999),
            dec!(2.001),
            now_ms,
        ));
        store.update_book(sample_book(
            ExchangeId::Binance,
            "ARB/USDT",
            dec!(0.999),
            dec!(1.001),
            now_ms,
        ));

        let opp = ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: Some(crate::types::AlgorithmId::QuantPairMeanReversion),
            route_key: "quant_pair_mr:OP/USDT:ARB/USDT:binance".to_string(),
            summary: "Pair MR Long OP / Short ARB".to_string(),
            gross_edge_bps: dec!(18.0),
            estimated_fees_bps: dec!(8.0),
            net_edge_bps: dec!(10.0),
            notional_usd: dec!(50.0),
            expected_profit_usd: dec!(0.05),
            annualized_yield_pct: None,
            legs: vec![
                crate::types::PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "OP/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: dec!(2.00),
                    quantity: dec!(12.5),
                    client_order_id: None,
                    reduce_only: false,
                },
                crate::types::PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Binance,
                    symbol: "ARB/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: dec!(1.00),
                    quantity: dec!(25.0),
                    client_order_id: None,
                    reduce_only: false,
                },
            ],
            detected_at_ms: now_ms,
        };
        let exec_id = Uuid::new_v4();
        let rep = ExecutionReport {
            execution_id: exec_id,
            opportunity_id: opp.id,
            execution_instance_id: Some("live-pair-mr".to_string()),
            strategy: StrategyKind::Spatial,
            status: ExecutionStatus::Filled,
            summary: "Filled 2-leg pair".to_string(),
            notional_usd: dec!(50.0),
            expected_profit_usd: dec!(0.05),
            realized_pnl_usd: dec!(-0.02),
            total_fees_usd: dec!(0.02),
            total_latency_us: 1200,
            leg_results: vec![
                LegExecutionResult {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "OP/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    requested_qty: dec!(12.5),
                    filled_qty: dec!(12.5),
                    avg_fill_price: dec!(2.00),
                    fee_usd: dec!(0.01),
                    fee_in_base_qty: Decimal::ZERO,
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("op-1".to_string()),
                    error: None,
                    latency_us: 1000,
                },
                LegExecutionResult {
                    leg_index: 1,
                    exchange: ExchangeId::Binance,
                    symbol: "ARB/USDT".to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    requested_qty: dec!(25.0),
                    filled_qty: dec!(25.0),
                    avg_fill_price: dec!(1.00),
                    fee_usd: dec!(0.01),
                    fee_in_base_qty: Decimal::ZERO,
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("arb-1".to_string()),
                    error: None,
                    latency_us: 1100,
                },
            ],
            rollback_results: Vec::new(),
            notes: String::new(),
            timestamp_ms: now_ms,
        };

        mgr.record_hedged_opportunity_entry(&opp, &rep, &store);
        let tracked = mgr.all_directional_positions();
        assert_eq!(tracked.len(), 2);
        assert!(tracked.iter().all(|p| p.pair_group_id == Some(exec_id)));
        assert!(mgr.has_open_opportunity_position(&opp));

        let exit_exec = Arc::new(PairExitExecutor {
            closed_orders: parking_lot::Mutex::new(Vec::new()),
        });
        // 价差尚未收敛时绝不提前平仓
        assert!(
            mgr.settle_due_directional_positions(&store, exit_exec.clone())
                .await
                .is_empty()
        );
        assert_eq!(mgr.all_directional_positions().len(), 2);

        // OP 回升至 2.04 (+200 bps) 且 ARB 回落至 0.99 (+100 bps) -> 组合联合收益 +150 bps >= TP，双腿必须原子同步 reduce-only 平仓！
        let mut op_conv = sample_book(
            ExchangeId::Binance,
            "OP/USDT",
            dec!(2.040),
            dec!(2.042),
            now_ms + 50,
        );
        op_conv.sequence = 2;
        store.update_book(op_conv);
        let mut arb_conv = sample_book(
            ExchangeId::Binance,
            "ARB/USDT",
            dec!(0.988),
            dec!(0.990),
            now_ms + 50,
        );
        arb_conv.sequence = 2;
        store.update_book(arb_conv);
        let close_reps = mgr
            .settle_due_directional_positions(&store, exit_exec.clone())
            .await;
        assert_eq!(close_reps.len(), 2);
        assert!(mgr.all_directional_positions().is_empty());
        let closed = exit_exec.closed_orders.lock();
        assert_eq!(closed.len(), 2);
        assert!(closed.iter().all(|r| r.reduce_only));
    }

    #[tokio::test]
    async fn chandelier_trailing_stop_ratchets_watermark_and_locks_swing_profit() {
        #[derive(Default)]
        struct TrailingExitExec;
        #[async_trait::async_trait]
        impl ExchangeExecutor for TrailingExitExec {
            async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
                LegExecutionResult {
                    leg_index,
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: req.quantity,
                    avg_fill_price: dec!(100.45),
                    fee_usd: dec!(0.045),
                    fee_in_base_qty: Decimal::ZERO,
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("exit-trail".to_string()),
                    error: None,
                    latency_us: 400,
                }
            }
        }

        let store = MarketStore::new();
        let now_ms = Utc::now().timestamp_millis();
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "USDC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel::new(dec!(0.9999), dec!(100_000))],
            asks: vec![PriceLevel::new(dec!(1.0001), dec!(100_000))],
            sequence: 1,
            timestamp_ms: now_ms,
            source: FeedSource::LiveWs,
        });
        store.update_book(sample_book(
            ExchangeId::Hyperliquid,
            "SOL/USDT",
            dec!(100.00),
            dec!(100.02),
            now_ms,
        ));
        let mgr = PositionManager::new_in_memory();
        let opp = ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Dislocation,
            algorithm: Some(crate::types::AlgorithmId::QuantMtfTrendTrailing),
            route_key: "quant_mtf_cta:SOL/USDT:hyperliquid:long".to_string(),
            summary: "MTF CTA Long".to_string(),
            gross_edge_bps: dec!(60.0),
            estimated_fees_bps: dec!(9.0),
            net_edge_bps: dec!(51.0),
            notional_usd: dec!(100),
            expected_profit_usd: dec!(0.51),
            annualized_yield_pct: None,
            legs: vec![],
            detected_at_ms: now_ms,
        };
        let open_rep = ExecutionReport {
            execution_id: Uuid::new_v4(),
            execution_instance_id: Some("live-tyo-hl-swing-signal".to_string()),
            opportunity_id: opp.id,
            strategy: StrategyKind::Dislocation,
            summary: "open".to_string(),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(100),
            expected_profit_usd: dec!(0.51),
            realized_pnl_usd: dec!(-0.045),
            total_fees_usd: dec!(0.045),
            total_latency_us: 10_000,
            leg_results: vec![LegExecutionResult {
                leg_index: 0,
                exchange: ExchangeId::Hyperliquid,
                symbol: "SOL/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(1.0),
                filled_qty: dec!(1.0),
                avg_fill_price: dec!(100.00),
                fee_usd: dec!(0.045),
                fee_in_base_qty: Decimal::ZERO,
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("e1".to_string()),
                error: None,
                latency_us: 10_000,
            }],
            rollback_results: vec![],
            notes: String::new(),
            timestamp_ms: now_ms,
        };
        mgr.record_directional_quant_entry(&opp, &open_rep);
        assert_eq!(mgr.all_directional_positions().len(), 1);
        assert_eq!(
            mgr.all_directional_positions()[0].trailing_activation_bps,
            Some(dec!(55.0))
        );

        let exit_exec = Arc::new(TrailingExitExec);
        // 1. 拉升至 100.80 (+80 bps) => 棘轮推高 peak_favorable_bps = 80.0，但尚未回撤，不平仓
        let mut rally = sample_book(
            ExchangeId::Hyperliquid,
            "SOL/USDT",
            dec!(100.80),
            dec!(100.82),
            now_ms + 50,
        );
        rally.sequence = 2;
        store.update_book(rally);
        let reps_rally = mgr
            .settle_due_directional_positions(&store, exit_exec.clone())
            .await;
        assert!(reps_rally.is_empty());
        assert_eq!(
            mgr.all_directional_positions()[0].peak_favorable_bps,
            dec!(80.00)
        );

        // 2. 从高点回撤至 100.45 (+45 bps <= 80 - 28.8 = 51.2 bps) => 触发 TRAILING_STOP 锁定正向收益！
        let mut retrace = sample_book(
            ExchangeId::Hyperliquid,
            "SOL/USDT",
            dec!(100.45),
            dec!(100.47),
            now_ms + 100,
        );
        retrace.sequence = 3;
        store.update_book(retrace);
        let reps_trail = mgr
            .settle_due_directional_positions(&store, exit_exec.clone())
            .await;
        assert_eq!(reps_trail.len(), 1);
        assert!(reps_trail[0].summary.contains("[TRAILING_STOP]"));
        assert!(reps_trail[0].realized_pnl_usd > Decimal::ZERO);
        assert!(mgr.all_directional_positions().is_empty());
    }

    #[tokio::test]
    async fn force_close_directional_positions_exits_immediately_before_barrier() {
        struct ForceExitExec;
        #[async_trait::async_trait]
        impl ExchangeExecutor for ForceExitExec {
            async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
                LegExecutionResult {
                    leg_index,
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: req.quantity,
                    avg_fill_price: dec!(80.00),
                    fee_usd: dec!(0.01),
                    fee_in_base_qty: Decimal::ZERO,
                    exchange_order_id: Some("force-exit-1".to_string()),
                    success: true,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    is_rollback: false,
                    error: None,
                    latency_us: 1000,
                }
            }
        }

        let store = MarketStore::new();
        let mgr = PositionManager::new_in_memory();
        let now_ms = Utc::now().timestamp_millis();
        store.update_book(sample_book(
            ExchangeId::Hyperliquid,
            "LTC/USDT",
            dec!(80.00),
            dec!(80.02),
            now_ms,
        ));
        let pos_id = Uuid::new_v4();
        let pos = DirectionalLivePosition {
            id: pos_id,
            pair_group_id: None,
            opening_strategy_id: Some("live-tyo-hl-quant-bb-fade".to_string()),
            scoped_accounts: BTreeMap::new(),
            strategy: StrategyKind::Dislocation,
            route_key: "quant_bb_fade:hyperliquid:LTC/USDT:LONG".to_string(),
            exchange: ExchangeId::Hyperliquid,
            symbol: "LTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            base_qty: dec!(0.30),
            entry_price: dec!(80.01),
            notional_usd: dec!(24.00),
            take_profit_bps: dec!(25.0),
            stop_loss_bps: dec!(-20.0),
            max_hold_ms: 600_000,
            trailing_activation_bps: None,
            trailing_retrace_bps: None,
            peak_favorable_bps: Decimal::ZERO,
            opened_at_ms: now_ms,
            exchange_sighted: true,
        };
        mgr.directional_positions.write().push(pos);

        let exit_exec: Arc<dyn ExchangeExecutor> = Arc::new(ForceExitExec);
        // 价格与时间均未触及任何屏障：settle_due 不会平仓
        let due_reps = mgr
            .settle_due_directional_positions(&store, Arc::clone(&exit_exec))
            .await;
        assert!(due_reps.is_empty());
        assert_eq!(mgr.all_directional_positions().len(), 1);

        // force_close_directional_positions_with_vault 必须无视屏障立即平掉该单腿持仓
        let (force_reps, remaining) = mgr
            .force_close_directional_positions_with_vault(
                Some("live-tyo-hl-quant-bb-fade"),
                None,
                None,
                (true, false),
                &store,
                exit_exec,
                None,
                &BTreeMap::new(),
                "FORCE_UNWIND",
            )
            .await;
        assert_eq!(remaining, 0);
        assert_eq!(force_reps.len(), 1);
        assert!(force_reps[0]
            .notes
            .contains(&format!("[CLOSE_DIRECTIONAL:{pos_id}:FORCE_UNWIND]")));
        assert!(mgr.all_directional_positions().is_empty());
    }

    #[test]
    fn bb_fade_and_hl_cascade_barriers_match_ssot_trailing_spec() {
        let (bb_hold, bb_tp, bb_sl) =
            PositionManager::compute_directional_barriers("quant_bb_fade:ETH/USDT:long:binance", dec!(20));
        let (bb_act, bb_ret) =
            PositionManager::compute_directional_trailing_spec("quant_bb_fade:ETH/USDT:long:binance");
        assert_eq!(bb_hold, 1_800_000);
        assert_eq!(bb_tp, dec!(36.0));
        assert_eq!(bb_sl, -dec!(50.0));
        assert_eq!(bb_act, Some(dec!(20.0)));
        assert_eq!(bb_ret, Some(dec!(8.0)));

        let (cas_hold, cas_tp, cas_sl) =
            PositionManager::compute_directional_barriers("quant_hl_cascade:SOL/USDT:long:hyperliquid", dec!(25));
        let (cas_act, cas_ret) =
            PositionManager::compute_directional_trailing_spec("quant_hl_cascade:SOL/USDT:long:hyperliquid");
        assert_eq!(cas_hold, 1_800_000);
        assert_eq!(cas_tp, dec!(120.0));
        assert_eq!(cas_sl, -dec!(45.0));
        assert_eq!(cas_act, Some(dec!(28.0)));
        assert_eq!(cas_ret, Some(dec!(11.0)));
    }
}
