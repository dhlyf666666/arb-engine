//! 事前硬风控门禁、最坏在途敞口原子预扣、真实杠杆保证金校验与 24 小时滚动日内回撤保护引擎（`RiskEngine`）。

pub mod anti_ban;

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;

use anyhow::Result;
use arc_swap::ArcSwap;
use chrono::Utc;
use dashmap::DashMap;
use parking_lot::Mutex;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::error;

pub use self::anti_ban::{EscapeQuotaSnapshot, OrderOutcomeFeedback, DEFAULT_ACCOUNT_SCOPE};
use self::anti_ban::{
    normalize_account_scope, resolve_leg_account_scope, AntiBanGuard, ScopedLegMutexKey,
};

/// 交易所返回 401 / -2015 等确定性鉴权或 IP 白名单拒绝后的子账户作用域自动冷却时长（5 分钟）。
const AUTH_ERROR_COOLDOWN_MS: i64 = 300_000;
/// 路由最近执行时间戳字典触发过期清理的容量水位。
const ROUTE_COOLDOWN_PRUNE_WATERMARK: usize = 4_096;
/// 路由最近执行时间戳最大保留毫秒数（10 分钟）。
const ROUTE_COOLDOWN_RETENTION_MS: i64 = 600_000;
/// 滚动日内最大回撤统计时间窗（24 小时，熔断复位亦绝不擦除！）。
const DAILY_DRAWDOWN_WINDOW_MS: i64 = 86_400_000;
/// 稳定币锚定盘口允许的最大有效点差阈值（120 bps）。
const MAX_VALID_PEG_BOOK_SPREAD_BPS: Decimal = dec!(120);
/// 非 FDUSD 策略触发 FDUSD 系统性传染全局脱锚熔断的最低偏离阈值（55 bps）：
/// 直接涉及 FDUSD 的交易腿仍严守 `max_stablecoin_depeg_bps`（默认 35 bps）；
/// 不涉及 FDUSD 的纯 USDT/USDC 策略仅在 FDUSD 偏离超过 55 bps 黑天鹅时才连坐拦截，避免日常 36~45 bps 折价误杀。
const FDUSD_SYSTEMIC_CONTAGION_DEPEG_BPS: Decimal = dec!(55);
/// 永续合约允许的最小有效杠杆倍数（未显式指定时保守按 `1x` 全额保证金核算，绝不硬编码 `4x`）。
const MIN_EFFECTIVE_PERP_LEVERAGE: Decimal = Decimal::ONE;
/// 永续合约允许的最大有效杠杆倍数上限（`20x`）。
const MAX_EFFECTIVE_PERP_LEVERAGE: Decimal = dec!(20);

use crate::catalog::InstrumentCatalog;
use crate::config::{ExecutionMode, RiskConfig, SystemConfig};
use crate::dispatcher::ExecutionLane;
use crate::execution::portfolio::{AccountPortfolio, PortfolioInflightReservationGuard};
use crate::market::store::{MarketStore, MAX_FRESH_FX_PEG_AGE_MS};
use crate::persistence::ConfigManager;
use crate::types::{
    split_symbol, AlgorithmId, ArbitrageOpportunity, ExchangeId, ExecutionReport, InstrumentType,
    LegExecutionResult, PlannedLeg, Side, StrategyKind,
};

/// 单次策略租约事前风控与最坏在途敞口原子预扣上下文（收敛参数 `<= 5` 个）。
#[derive(Debug, Clone, Default)]
pub struct LeaseRiskValidationContext<'a> {
    pub instance_id: Option<&'a str>,
    pub allocated_capital_usd: Decimal,
    pub current_instance_exposure_usd: Decimal,
    pub target_leverage: Option<Decimal>,
    pub scoped_accounts: Option<&'a HashMap<ExchangeId, String>>,
}

#[derive(Debug, Error, Clone, Serialize, Deserialize)]
pub enum RiskRejectionReason {
    #[error("Circuit breaker active: {0}")]
    CircuitBreakerTripped(String),
    #[error("Venue '{0}' is isolated by Venue Isolation Shield")]
    VenueIsolated(String),
    #[error("Route '{0}' is in cooldown window")]
    RouteInCooldown(String),
    #[error("Order notional ${actual} exceeds limit ${limit}")]
    MaxNotionalExceeded { actual: Decimal, limit: Decimal },
    #[error("Total exposure ${projected} exceeds limit ${limit}")]
    MaxExposureExceeded { projected: Decimal, limit: Decimal },
    #[error("Orderbook stale on {exchange} {symbol} ({age_ms}ms > {max_ms}ms)")]
    StaleMarketData {
        exchange: String,
        symbol: String,
        age_ms: i64,
        max_ms: i64,
    },
    #[error(
        "Black-Swan Shield [Suspicious Spread / Frozen Wallet] on {symbol} ({spread_bps} bps): {reason}"
    )]
    SuspiciousSpreadTrap {
        symbol: String,
        spread_bps: Decimal,
        reason: String,
    },
    #[error(
        "Black-Swan Shield [Stablecoin Depeg] on {pair}: mid={mid_price} ({deviation_bps} bps > {max_bps} bps)"
    )]
    StablecoinDepegDetected {
        pair: String,
        mid_price: Decimal,
        deviation_bps: Decimal,
        max_bps: Decimal,
    },
    #[error(
        "Black-Swan Shield [Volatility Toxicity]: {current_bps_per_sec} bps/s exceeds {max_bps_per_sec} bps/s"
    )]
    VolatilityToxicityHigh {
        current_bps_per_sec: Decimal,
        max_bps_per_sec: Decimal,
    },
    #[error(
        "Insufficient {asset} balance on {exchange}: required {required}, available {available}"
    )]
    InsufficientBalance {
        exchange: String,
        asset: String,
        required: Decimal,
        available: Decimal,
    },
    #[error("Non-positive net expected profit (${0})")]
    NonPositiveProfit(Decimal),
    #[error("Daily drawdown ${observed_usd} reached limit ${limit_usd}")]
    DailyDrawdownExceeded {
        observed_usd: Decimal,
        limit_usd: Decimal,
    },
    #[error("Exchange Anti-Ban Shield [{rule}] on {exchange} {symbol}: {detail}")]
    ExchangeAntiBanShield {
        exchange: String,
        symbol: String,
        rule: String,
        detail: String,
    },
}

/// Hard Risk Ceilings & Black-Swan Shield thresholds governed exclusively by `RiskOfficer` / `SuperAdmin`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MasterRiskCeiling {
    pub ceiling_max_order_usd: Decimal,
    pub ceiling_max_exposure_usd: Decimal,
    pub ceiling_max_daily_drawdown_usd: Decimal,
    pub max_rational_spread_bps: Decimal,
    pub max_stablecoin_depeg_bps: Decimal,
    pub max_volatility_bps_per_sec: Decimal,
}

impl Default for MasterRiskCeiling {
    fn default() -> Self {
        Self {
            ceiling_max_order_usd: dec!(25000),
            ceiling_max_exposure_usd: dec!(150000),
            ceiling_max_daily_drawdown_usd: dec!(2500),
            max_rational_spread_bps: dec!(150),
            max_stablecoin_depeg_bps: dec!(35),
            max_volatility_bps_per_sec: dec!(85),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskEventLog {
    pub timestamp_ms: i64,
    pub route_key: String,
    pub strategy: StrategyKind,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskStatusSnapshot {
    pub circuit_breaker_active: bool,
    pub circuit_breaker_reason: Option<String>,
    pub consecutive_failures: u32,
    pub max_consecutive_failures: u32,
    pub max_order_notional_usd: Decimal,
    pub max_total_exposure_usd: Decimal,
    pub max_book_staleness_ms: i64,
    pub cooldown_ms_per_route: i64,
    pub simulated_leg_failure_rate: f64,
    pub master_ceiling: MasterRiskCeiling,
    pub isolated_venues: Vec<ExchangeId>,
    pub stablecoin_peg_healthy: bool,
    pub usdc_usdt_peg: Decimal,
    pub fdusd_usdt_peg: Decimal,
    pub current_volatility_bps_per_sec: Decimal,
    pub total_rejected_count: u64,
    pub recent_rejections: Vec<RiskEventLog>,
}

#[inline]
const fn venue_bit(ex: ExchangeId) -> u8 {
    match ex {
        ExchangeId::Binance => 1 << 0,
        ExchangeId::Okx => 1 << 1,
        ExchangeId::Bybit => 1 << 2,
        ExchangeId::Astralx => 1 << 3,
        ExchangeId::Hotcoin => 1 << 4,
        ExchangeId::Hyperliquid => 1 << 5,
    }
}

/// 24 小时滚动损益滑窗中的单笔已实现损益节点（携带单调序号以配合单调最大双端队列实现 `O(1)` 峰值回撤维护）。
#[derive(Debug, Clone, Copy)]
struct RollingPnlEvent {
    seq: u64,
    ts_ms: i64,
    pnl_usd: Decimal,
}

struct RiskState {
    circuit_breaker_active: bool,
    circuit_breaker_reason: Option<String>,
    consecutive_failures: u32,
    isolated_venues: BTreeSet<ExchangeId>,
    anti_ban: AntiBanGuard,
    manual_volatility_override: Option<Decimal>,
    last_live_volatility_bps_per_sec: Decimal,
    inflight_perp_notional_usd: Decimal,
    manual_daily_drawdown_usd: Option<Decimal>,
    /// 按时间戳升序排列的 24 小时滑窗损益明细队列。
    daily_pnl_events: VecDeque<RollingPnlEvent>,
    /// 增量精确维护的 24 小时滚动已实现净损益（入尾累加、滑出 24h 窗口头部精确扣减，查询恒定 `O(1)`）。
    rolling_24h_pnl_usd: Decimal,
    /// 自启动以来单调递增的前缀累计损益基准（配合 `peak_cum_pnl_deque` 实现 `O(1)` 窗口峰值回撤计算）。
    lifetime_cum_pnl_usd: Decimal,
    next_pnl_event_seq: u64,
    /// 维护窗口内前缀累计损益单调递减包络线 `(event_seq, prefix_cum_pnl_usd)`，队首恒为当前 24h 窗口最高权益点。
    peak_cum_pnl_deque: VecDeque<(u64, Decimal)>,
    total_rejected_count: u64,
    recent_rejections: VecDeque<RiskEventLog>,
}

/// 实盘同账户同所同币对在途订单互斥与最坏在途敞口预扣 RAII 守卫，析构时自动释放占用（包含长达 15s+ 的未知单对账全生命周期）。
pub struct InflightLegsGuard {
    risk: RiskEngine,
    leg_keys: Vec<ScopedLegMutexKey>,
    reserved_notional_usd: Decimal,
}

impl Drop for InflightLegsGuard {
    fn drop(&mut self) {
        let mut guard = self.risk.state.lock();
        if !self.leg_keys.is_empty() {
            guard.anti_ban.release_inflight_leg_keys(&self.leg_keys);
        }
        guard.inflight_perp_notional_usd =
            (guard.inflight_perp_notional_usd - self.reserved_notional_usd).max(Decimal::ZERO);
    }
}

/// 处于 `OrderDeliveryCertainty::Ambiguous` 未知态订单的跨异步查单周期在途预扣托管句柄：
/// 在权威查单或私有流确认全部未知腿进入终态前，持续持有 `InflightLegsGuard` 与 `PortfolioInflightReservationGuard` 绝不提前释放子账户保证金与敞口冻结！
pub struct EscrowedInflightReservation {
    pub escrow_key: String,
    pub pending_client_order_ids: BTreeSet<String>,
    pub instance_id: Option<String>,
    pub escrowed_at_ms: i64,
    _risk_guard: Option<InflightLegsGuard>,
    portfolio_guard: PortfolioInflightReservationGuard,
}

/// 高频分片风控护盾：热路径使用 `ArcSwap<MasterRiskCeiling>`、原子位图熔断、`O(1)` 24h 滚动损益滑窗与按 `(account_scope, ExchangeId)` 隔离的冷却及在途托管表。
#[derive(Clone)]
pub struct RiskEngine {
    config_mgr: ConfigManager,
    catalog: Option<InstrumentCatalog>,
    master_ceiling: Arc<ArcSwap<MasterRiskCeiling>>,
    circuit_breaker_flag: Arc<AtomicBool>,
    isolated_venue_mask: Arc<AtomicU8>,
    route_cooldowns: Arc<DashMap<String, i64>>,
    auth_cooldowns: Arc<DashMap<(String, ExchangeId), i64>>,
    account_venue_cooldowns: Arc<DashMap<(String, ExchangeId), i64>>,
    /// 局部只减仓风控冻结表：`(account_scope, ExchangeId, UPPER_SYMBOL) -> reason`（阻断新开仓，放行逃生减仓）。
    reduce_only_frozen_scopes: Arc<DashMap<(String, ExchangeId, String), String>>,
    /// `Ambiguous` 未知态订单跨周期在途敞口/保证金预扣托管表：`escrow_key -> EscrowedInflightReservation`。
    ambiguous_escrow: Arc<DashMap<String, EscrowedInflightReservation>>,
    /// `client_order_id -> escrow_key` 反向索引，支持单笔未知单由 WS/REST 确认终态时 `O(1)` 定位并解冻。
    coid_to_escrow_key: Arc<DashMap<String, String>>,
    state: Arc<Mutex<RiskState>>,
}

/// 一线锚定所稳定币现货盘口（`USDC/USDT`、`FDUSD/USDT`）联合中位数与微观健康度评估快照。
#[derive(Debug, Clone, Copy)]
struct StablecoinPegInspection {
    present_count: usize,
    fresh_median_opt: Option<Decimal>,
    fallback_mid: Decimal,
    worst_spread_bps: Decimal,
    has_pathological_spread: bool,
}

impl RiskEngine {
    pub fn new_with_manager(config_mgr: ConfigManager) -> Self {
        Self::new_with_manager_and_catalog(config_mgr, None)
    }

    pub fn new_with_manager_and_catalog(
        config_mgr: ConfigManager,
        catalog: Option<InstrumentCatalog>,
    ) -> Self {
        let init_vol = if config_mgr.get_arc().seed_demo_data {
            dec!(4.2)
        } else {
            Decimal::ZERO
        };
        Self {
            config_mgr,
            catalog,
            master_ceiling: Arc::new(ArcSwap::from_pointee(MasterRiskCeiling::default())),
            circuit_breaker_flag: Arc::new(AtomicBool::new(false)),
            isolated_venue_mask: Arc::new(AtomicU8::new(0)),
            route_cooldowns: Arc::new(DashMap::with_capacity(256)),
            auth_cooldowns: Arc::new(DashMap::with_capacity(32)),
            account_venue_cooldowns: Arc::new(DashMap::with_capacity(64)),
            reduce_only_frozen_scopes: Arc::new(DashMap::with_capacity(32)),
            ambiguous_escrow: Arc::new(DashMap::with_capacity(32)),
            coid_to_escrow_key: Arc::new(DashMap::with_capacity(64)),
            state: Arc::new(Mutex::new(RiskState {
                circuit_breaker_active: false,
                circuit_breaker_reason: None,
                consecutive_failures: 0,
                isolated_venues: BTreeSet::new(),
                anti_ban: AntiBanGuard::default(),
                manual_volatility_override: None,
                last_live_volatility_bps_per_sec: init_vol,
                inflight_perp_notional_usd: Decimal::ZERO,
                manual_daily_drawdown_usd: None,
                daily_pnl_events: VecDeque::with_capacity(256),
                rolling_24h_pnl_usd: Decimal::ZERO,
                lifetime_cum_pnl_usd: Decimal::ZERO,
                next_pnl_event_seq: 1,
                peak_cum_pnl_deque: VecDeque::with_capacity(64),
                total_rejected_count: 0,
                recent_rejections: VecDeque::with_capacity(64),
            })),
        }
    }

    pub fn new(config: RiskConfig, execution_mode: ExecutionMode) -> Self {
        let sys = SystemConfig {
            risk: config,
            execution_mode,
            ..Default::default()
        };
        Self::new_with_manager(ConfigManager::new(sys, None))
    }

    pub fn master_ceiling(&self) -> MasterRiskCeiling {
        (**self.master_ceiling.load()).clone()
    }

    pub fn update_master_ceiling(&self, next: MasterRiskCeiling) -> Result<MasterRiskCeiling> {
        if next.ceiling_max_order_usd <= Decimal::ZERO
            || next.ceiling_max_exposure_usd < next.ceiling_max_order_usd
            || next.ceiling_max_daily_drawdown_usd <= Decimal::ZERO
        {
            anyhow::bail!("Invalid MasterRiskCeiling bounds");
        }
        self.master_ceiling.store(Arc::new(next.clone()));
        Ok(next)
    }

    pub fn enforce_ceiling_on_risk_config(&self, candidate: &RiskConfig) -> Result<()> {
        let c = self.master_ceiling.load();
        if candidate.max_order_notional_usd > c.ceiling_max_order_usd {
            anyhow::bail!(
                "RBAC Risk Ceiling violation: max_order_notional_usd (${}) exceeds RiskOfficer ceiling (${})",
                candidate.max_order_notional_usd,
                c.ceiling_max_order_usd
            );
        }
        if candidate.max_total_exposure_usd > c.ceiling_max_exposure_usd {
            anyhow::bail!(
                "RBAC Risk Ceiling violation: max_total_exposure_usd (${}) exceeds RiskOfficer ceiling (${})",
                candidate.max_total_exposure_usd,
                c.ceiling_max_exposure_usd
            );
        }
        if candidate.max_daily_drawdown_usd > c.ceiling_max_daily_drawdown_usd {
            anyhow::bail!(
                "RBAC Risk Ceiling violation: max_daily_drawdown_usd (${}) exceeds RiskOfficer ceiling (${})",
                candidate.max_daily_drawdown_usd,
                c.ceiling_max_daily_drawdown_usd
            );
        }
        Ok(())
    }

    pub fn set_venue_isolated(&self, exchange: ExchangeId, isolated: bool) {
        let bit = venue_bit(exchange);
        if isolated {
            self.isolated_venue_mask.fetch_or(bit, Ordering::Release);
            self.state.lock().isolated_venues.insert(exchange);
        } else {
            self.isolated_venue_mask.fetch_and(!bit, Ordering::Release);
            self.state.lock().isolated_venues.remove(&exchange);
        }
    }

    /// 按 `(AccountId, ExchangeId)` 细粒度隔离单个子账户通道（不会误伤同交易所下其他健康独立子账户）。
    pub fn record_subaccount_cooldown(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        cooldown_ms: i64,
    ) {
        let until_ms = Utc::now().timestamp_millis() + cooldown_ms.max(0);
        self.account_venue_cooldowns
            .insert((account_id.trim().to_lowercase(), exchange), until_ms);
    }

    /// 无锁检查指定 `(AccountId, ExchangeId)` 子账户是否处于限频/鉴权冷却窗口。
    #[inline]
    pub fn is_subaccount_cooled_down(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        now_ms: i64,
    ) -> bool {
        let key = (normalize_account_scope(Some(account_id)), exchange);
        let in_manual = self
            .account_venue_cooldowns
            .get(&key)
            .is_some_and(|u| now_ms < *u.value());
        let in_auth = self
            .auth_cooldowns
            .get(&key)
            .is_some_and(|u| now_ms < *u.value());
        in_manual || in_auth
    }

    pub fn set_volatility_bps_per_sec(&self, bps_per_sec: Decimal) {
        let mut guard = self.state.lock();
        if bps_per_sec <= Decimal::ZERO {
            guard.manual_volatility_override = None;
            guard.last_live_volatility_bps_per_sec = Decimal::ZERO;
        } else {
            guard.manual_volatility_override = Some(bps_per_sec);
            guard.last_live_volatility_bps_per_sec = bps_per_sec;
        }
    }

    /// 记录单次已实现净损益（美元）至 `O(1)` 增量维护的 24 小时滚动日内损益滑窗；若累计回撤触及上限则自动拉闸熔断。
    pub fn record_realized_pnl(&self, pnl_usd: Decimal, now_ms: i64) {
        let sys_cfg = self.config_mgr.get_arc();
        let ceiling = self.master_ceiling.load();
        let limit = sys_cfg
            .risk
            .max_daily_drawdown_usd
            .min(ceiling.ceiling_max_daily_drawdown_usd);
        let mut guard = self.state.lock();
        let is_monotonic_ts = guard
            .daily_pnl_events
            .back()
            .is_none_or(|last| now_ms >= last.ts_ms);
        if is_monotonic_ts {
            Self::evict_expired_24h_pnl_locked(&mut guard, now_ms);
            let seq = guard.next_pnl_event_seq;
            guard.next_pnl_event_seq += 1;
            guard.rolling_24h_pnl_usd += pnl_usd;
            guard.lifetime_cum_pnl_usd += pnl_usd;
            let cur_cum = guard.lifetime_cum_pnl_usd;
            while guard
                .peak_cum_pnl_deque
                .back()
                .is_some_and(|&(_, prev_peak)| prev_peak <= cur_cum)
            {
                guard.peak_cum_pnl_deque.pop_back();
            }
            guard.peak_cum_pnl_deque.push_back((seq, cur_cum));
            guard.daily_pnl_events.push_back(RollingPnlEvent {
                seq,
                ts_ms: now_ms,
                pnl_usd,
            });
        } else {
            Self::insert_out_of_order_pnl_locked(&mut guard, pnl_usd, now_ms);
        }

        let dd = Self::current_rolling_drawdown_o1(&guard);
        if limit > Decimal::ZERO && dd >= limit && !guard.circuit_breaker_active {
            self.circuit_breaker_flag.store(true, Ordering::Release);
            guard.circuit_breaker_active = true;
            guard.circuit_breaker_reason = Some(format!(
                "Daily drawdown ${} reached limit ${}",
                dd.round_dp(2),
                limit
            ));
        }
    }

    /// 滑出所有已超过 24 小时时间窗的队首历史损益事件，并增量精确扣减 `rolling_24h_pnl_usd`（均摊 `O(1)`）。
    #[inline]
    fn evict_expired_24h_pnl_locked(guard: &mut RiskState, now_ms: i64) {
        while let Some(&front) = guard.daily_pnl_events.front() {
            if now_ms.saturating_sub(front.ts_ms) > DAILY_DRAWDOWN_WINDOW_MS {
                guard.daily_pnl_events.pop_front();
                guard.rolling_24h_pnl_usd -= front.pnl_usd;
                if guard
                    .peak_cum_pnl_deque
                    .front()
                    .is_some_and(|&(seq, _)| seq == front.seq)
                {
                    guard.peak_cum_pnl_deque.pop_front();
                }
            } else {
                break;
            }
        }
        if guard.daily_pnl_events.is_empty() {
            guard.rolling_24h_pnl_usd = Decimal::ZERO;
            guard.peak_cum_pnl_deque.clear();
        }
    }

    /// 处理极罕见的乱序时间戳损益补录：保持 `daily_pnl_events` 按时间戳有序并重建单调峰值包络，使后续热路径查询恒为 `O(1)`。
    fn insert_out_of_order_pnl_locked(guard: &mut RiskState, pnl_usd: Decimal, event_ts_ms: i64) {
        let newest_ts = guard
            .daily_pnl_events
            .back()
            .map_or(event_ts_ms, |b| b.ts_ms.max(event_ts_ms));
        Self::evict_expired_24h_pnl_locked(guard, newest_ts);
        if newest_ts.saturating_sub(event_ts_ms) > DAILY_DRAWDOWN_WINDOW_MS {
            return;
        }
        let seq = guard.next_pnl_event_seq;
        guard.next_pnl_event_seq += 1;
        let insert_idx = guard
            .daily_pnl_events
            .partition_point(|e| e.ts_ms <= event_ts_ms);
        guard.daily_pnl_events.insert(
            insert_idx,
            RollingPnlEvent {
                seq,
                ts_ms: event_ts_ms,
                pnl_usd,
            },
        );
        guard.rolling_24h_pnl_usd += pnl_usd;
        guard.lifetime_cum_pnl_usd += pnl_usd;
        let window_base = guard.lifetime_cum_pnl_usd - guard.rolling_24h_pnl_usd;
        guard.peak_cum_pnl_deque.clear();
        let mut running = window_base;
        for evt in &guard.daily_pnl_events {
            running += evt.pnl_usd;
            while guard
                .peak_cum_pnl_deque
                .back()
                .is_some_and(|&(_, prev_peak)| prev_peak <= running)
            {
                guard.peak_cum_pnl_deque.pop_back();
            }
            guard.peak_cum_pnl_deque.push_back((evt.seq, running));
        }
    }

    pub fn set_observed_daily_drawdown_usd(&self, drawdown_usd: Decimal) {
        let mut guard = self.state.lock();
        if drawdown_usd <= Decimal::ZERO {
            guard.manual_daily_drawdown_usd = None;
        } else {
            guard.manual_daily_drawdown_usd = Some(drawdown_usd);
        }
    }

    /// `O(1)` 精确查询当前 24 小时滚动窗口内的累计已实现净损益（美元）。
    pub fn rolling_24h_pnl_usd(&self, now_ms: i64) -> Decimal {
        let mut guard = self.state.lock();
        Self::evict_expired_24h_pnl_locked(&mut guard, now_ms);
        guard.rolling_24h_pnl_usd
    }

    /// `O(1)` 精确查询当前 24 小时滚动窗口内的日内回撤（美元）。
    pub fn observed_daily_drawdown_usd(&self, now_ms: i64) -> Decimal {
        let mut guard = self.state.lock();
        Self::evict_expired_24h_pnl_locked(&mut guard, now_ms);
        Self::current_rolling_drawdown_o1(&guard)
    }

    /// 基于增量 `rolling_24h_pnl_usd` 与单调峰值双端队列队首在 `O(1)` 常数时间读取当前 24h 回撤（零线性遍历）。
    #[inline]
    fn current_rolling_drawdown_o1(guard: &RiskState) -> Decimal {
        let window_base = guard.lifetime_cum_pnl_usd - guard.rolling_24h_pnl_usd;
        let window_peak = guard
            .peak_cum_pnl_deque
            .front()
            .map_or(window_base, |&(_, peak)| peak.max(window_base));
        let live_dd = (window_peak - guard.lifetime_cum_pnl_usd).max(Decimal::ZERO);
        live_dd.max(guard.manual_daily_drawdown_usd.unwrap_or(Decimal::ZERO))
    }

    /// 独立高优逃生限频校验（专供撤单、`Reduce-Only` 平仓与紧急回滚单调用，无视新开仓熔断与新单限频）。
    pub fn check_and_consume_escape_quota(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        let is_live = self.config_mgr.get_arc().execution_mode == ExecutionMode::Live;
        if !is_live {
            return Ok(());
        }
        let scope = normalize_account_scope(account_id);
        self.state
            .lock()
            .anti_ban
            .check_and_consume_escape_budget(&scope, exchange, symbol, now_ms)
    }

    /// 只读探测指定子账户与交易所在独立逃生通道上的剩余限频水位（供 `arb-worker` 专用逃生池监控调度）。
    pub fn escape_quota_snapshot(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        now_ms: i64,
    ) -> EscapeQuotaSnapshot {
        let scope = normalize_account_scope(account_id);
        self.state
            .lock()
            .anti_ban
            .escape_quota_snapshot(&scope, exchange, now_ms)
    }

    /// 按执行通道优先级校验单腿准入：`EscapeReduceOnly` 直通独立逃生配额门禁，`NormalEntry` 校验熔断、交易所隔离与局部只减仓冻结。
    pub fn validate_for_execution_lane(
        &self,
        lane: ExecutionLane,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        if lane.is_escape() {
            return self.check_and_consume_escape_quota(account_id, exchange, symbol, now_ms);
        }
        if self.circuit_breaker_flag.load(Ordering::Acquire) {
            let reason = self
                .state
                .lock()
                .circuit_breaker_reason
                .clone()
                .unwrap_or_else(|| "Manual kill-switch".to_string());
            return Err(RiskRejectionReason::CircuitBreakerTripped(reason));
        }
        if (self.isolated_venue_mask.load(Ordering::Acquire) & venue_bit(exchange)) != 0 {
            return Err(RiskRejectionReason::VenueIsolated(exchange.to_string()));
        }
        let scope = normalize_account_scope(account_id);
        if self.is_subaccount_cooled_down(&scope, exchange, now_ms) {
            return Err(RiskRejectionReason::VenueIsolated(format!(
                "{} subaccount '{}' cooling down",
                exchange, scope
            )));
        }
        let freeze_key = (scope.clone(), exchange, symbol.trim().to_ascii_uppercase());
        if let Some(reason_ref) = self.reduce_only_frozen_scopes.get(&freeze_key) {
            return Err(RiskRejectionReason::ExchangeAntiBanShield {
                exchange: exchange.to_string(),
                symbol: symbol.to_string(),
                rule: "degraded_orphan_reduce_only_freeze".to_string(),
                detail: reason_ref.value().clone(),
            });
        }
        Ok(())
    }

    /// 对存在未对冲 `Degraded` 残腿的 `(account_scope, exchange, symbol)` 激活局部只减仓风控冻结（拦截一切新开仓，放行平仓逃生单）。
    pub fn freeze_scope_reduce_only(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        reason: impl Into<String>,
    ) {
        let scope = normalize_account_scope(account_id);
        let key = (scope.clone(), exchange, symbol.trim().to_ascii_uppercase());
        let reason_str = reason.into();
        error!(
            account = %scope,
            exchange = %exchange,
            symbol = symbol,
            reason = %reason_str,
            "激活局部只减仓风控冻结（Reduce-Only Freeze）：该子账户标的禁止新开仓直至残余敞口平净"
        );
        self.reduce_only_frozen_scopes.insert(key, reason_str);
    }

    /// 解除已确认平仓收敛的 `(account_scope, exchange, symbol)` 局部只减仓风控冻结。
    pub fn clear_scope_reduce_only_freeze(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
    ) -> bool {
        let scope = normalize_account_scope(account_id);
        let key = (scope, exchange, symbol.trim().to_ascii_uppercase());
        self.reduce_only_frozen_scopes.remove(&key).is_some()
    }

    /// 判断指定 `(account_scope, exchange, symbol)` 是否处于局部只减仓冻结状态。
    pub fn is_scope_frozen_reduce_only(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
    ) -> bool {
        let scope = normalize_account_scope(account_id);
        let key = (scope, exchange, symbol.trim().to_ascii_uppercase());
        self.reduce_only_frozen_scopes.contains_key(&key)
    }

    /// 将处于 `OrderDeliveryCertainty::Ambiguous` 未知态订单的在途互斥与 `AccountPortfolio` 子账户预扣守卫移交托管池持有，
    /// 防止异步执行协程栈退出时过早 `Drop` 释放尚未确认终态的子账户保证金与毛敞口！
    pub fn escrow_ambiguous_reservation(
        &self,
        escrow_key: impl Into<String>,
        client_order_ids: Vec<String>,
        instance_id: Option<String>,
        risk_guard: Option<InflightLegsGuard>,
        portfolio_guard: PortfolioInflightReservationGuard,
        now_ms: i64,
    ) {
        let key = escrow_key.into();
        let pending_coids: BTreeSet<String> = client_order_ids
            .into_iter()
            .filter(|c| !c.trim().is_empty())
            .collect();
        for coid in &pending_coids {
            self.coid_to_escrow_key.insert(coid.clone(), key.clone());
        }
        self.ambiguous_escrow.insert(
            key.clone(),
            EscrowedInflightReservation {
                escrow_key: key,
                pending_client_order_ids: pending_coids,
                instance_id,
                escrowed_at_ms: now_ms,
                _risk_guard: risk_guard,
                portfolio_guard,
            },
        );
    }

    /// 检查执行回报是否包含 `Ambiguous` 未知腿：若是则自动托管在途预扣句柄并返回 `true`；若全部腿已确认终态则当场释放预扣并返回 `false`。
    pub fn escrow_if_report_ambiguous(
        &self,
        report: &ExecutionReport,
        ambiguous_client_order_ids: Vec<String>,
        risk_guard: Option<InflightLegsGuard>,
        portfolio_guard: PortfolioInflightReservationGuard,
    ) -> bool {
        let has_ambiguous = !ambiguous_client_order_ids.is_empty()
            || report
                .leg_results
                .iter()
                .chain(report.rollback_results.iter())
                .any(|r| r.is_ambiguous());
        if !has_ambiguous {
            return false;
        }
        self.escrow_ambiguous_reservation(
            report.opportunity_id.to_string(),
            ambiguous_client_order_ids,
            report.execution_instance_id.clone(),
            risk_guard,
            portfolio_guard,
            report.timestamp_ms,
        );
        true
    }

    /// 当后台异步查单或私有 WS 终态回报确认某笔未知 `client_order_id` 已进入终态（且成交已记入 `AccountPortfolio`）时调用：
    /// 若所属执行计划的全部未知腿均已确认终态，立即释放托管的 `PortfolioInflightReservationGuard` 与 `InflightLegsGuard`。
    pub fn resolve_ambiguous_client_order(&self, client_order_id: &str) -> bool {
        let Some((_, escrow_key)) = self.coid_to_escrow_key.remove(client_order_id) else {
            return false;
        };
        let should_release = self
            .ambiguous_escrow
            .get_mut(&escrow_key)
            .is_some_and(|mut entry| {
                entry.pending_client_order_ids.remove(client_order_id);
                entry.pending_client_order_ids.is_empty()
            });
        if should_release {
            if let Some((_, mut escrowed)) = self.ambiguous_escrow.remove(&escrow_key) {
                let _ = escrowed.portfolio_guard.release();
                return true;
            }
        }
        false
    }

    /// 按托管主键（如 `opportunity_id`）显式释放整笔在途预扣托管条目（用于权威全量账本对账水合完成后回收）。
    pub fn release_escrowed_reservation(&self, escrow_key: &str) -> bool {
        let Some((_, mut escrowed)) = self.ambiguous_escrow.remove(escrow_key) else {
            return false;
        };
        for coid in &escrowed.pending_client_order_ids {
            self.coid_to_escrow_key.remove(coid);
        }
        let _ = escrowed.portfolio_guard.release();
        true
    }

    /// 返回当前正在跨周期托管中的 `Ambiguous` 执行计划总数。
    #[inline]
    pub fn escrowed_ambiguous_count(&self) -> usize {
        self.ambiguous_escrow.len()
    }

    /// 判断指定 `client_order_id` 是否仍处于 `Ambiguous` 在途敞口/保证金冻结托管中。
    #[inline]
    pub fn has_escrowed_client_order(&self, client_order_id: &str) -> bool {
        self.coid_to_escrow_key.contains_key(client_order_id)
    }

    /// 计算单笔机会新开永续合约毛敞口（双永续跨所套利两腿同开新仓，严格按 `2x notional_usd` 核算毛敞口！）。
    pub fn compute_opportunity_perp_gross_notional(opp: &ArbitrageOpportunity) -> Decimal {
        let open_perp_legs = opp
            .legs
            .iter()
            .filter(|l| l.instrument == InstrumentType::Perp && !l.reduce_only)
            .count();
        if open_perp_legs > 0 {
            opp.notional_usd.max(Decimal::ZERO) * Decimal::from(open_perp_legs as u64)
        } else {
            Decimal::ZERO
        }
    }

    /// 计算单笔机会全部新开仓腿（含现货与永续，不含 `reduce_only` 平仓腿）的总毛敞口（美元）：
    /// 期现双腿套利与双永续跨所套利均按 `2x notional_usd` 核算毛资金/毛敞口占用，单腿或瞬时现货搬砖按 `1x` 核算。
    pub fn compute_opportunity_total_gross_notional(opp: &ArbitrageOpportunity) -> Decimal {
        if opp.is_reduce_only_exit() {
            return Decimal::ZERO;
        }
        let open_legs = opp.legs.iter().filter(|l| !l.reduce_only).count();
        if open_legs == 0 {
            return Decimal::ZERO;
        }
        let mult = match opp.effective_position_lifecycle() {
            crate::types::PositionLifecycle::Hedged | crate::types::PositionLifecycle::Pair => {
                Decimal::from(open_legs.min(2) as u64)
            }
            crate::types::PositionLifecycle::Directional
            | crate::types::PositionLifecycle::None => Decimal::ONE,
        };
        opp.notional_usd.max(Decimal::ZERO) * mult
    }

    pub fn validate_opportunity(
        &self,
        opp: &ArbitrageOpportunity,
        store: &MarketStore,
        portfolio: &AccountPortfolio,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        self.validate_opportunity_for_accounts(opp, store, portfolio, None, now_ms)
    }

    /// 按策略绑定的显式子账户作用域执行全量事前硬风控门禁。
    pub fn validate_opportunity_for_accounts(
        &self,
        opp: &ArbitrageOpportunity,
        store: &MarketStore,
        portfolio: &AccountPortfolio,
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        self.validate_opportunity_with_context(
            opp,
            store,
            portfolio,
            &LeaseRiskValidationContext {
                scoped_accounts,
                ..Default::default()
            },
            now_ms,
        )
    }

    /// 按完整租约上下文（含目标杠杆与子账户映射）执行全量事前硬风控门禁。
    pub fn validate_opportunity_with_context(
        &self,
        opp: &ArbitrageOpportunity,
        store: &MarketStore,
        portfolio: &AccountPortfolio,
        ctx: &LeaseRiskValidationContext<'_>,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        let sys_cfg = self.config_mgr.get_arc();
        let res = if opp.is_reduce_only_exit() {
            self.validate_reduce_only_exit_escape(&sys_cfg, opp, ctx.scoped_accounts, now_ms)
        } else {
            self.validate_readonly_gates(&sys_cfg, opp, (store, portfolio, ctx), now_ms)
                .and_then(|_| {
                    self.commit_entry_pacing_and_route_cooldown(
                        &sys_cfg,
                        opp,
                        ctx.scoped_accounts,
                        now_ms,
                    )
                })
        };
        if let Err(ref reason) = res {
            self.record_rejection_event(opp, reason, now_ms);
        }
        res
    }

    fn record_rejection_event(
        &self,
        opp: &ArbitrageOpportunity,
        reason: &RiskRejectionReason,
        now_ms: i64,
    ) {
        if matches!(reason, RiskRejectionReason::RouteInCooldown(_)) {
            return;
        }
        let mut guard = self.state.lock();
        guard.total_rejected_count += 1;
        if guard.recent_rejections.len() >= 50 {
            guard.recent_rejections.pop_back();
        }
        guard.recent_rejections.push_front(RiskEventLog {
            timestamp_ms: now_ms,
            route_key: opp.route_key.clone(),
            strategy: opp.strategy,
            reason: reason.to_string(),
        });
    }

    /// 只减仓退场意图直通独立逃生配额门禁，绝不受新开仓熔断、防重复开仓或最低净利门禁阻拦。
    fn validate_reduce_only_exit_escape(
        &self,
        sys_cfg: &SystemConfig,
        opp: &ArbitrageOpportunity,
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        if sys_cfg.execution_mode != ExecutionMode::Live {
            return Ok(());
        }
        for leg in &opp.legs {
            let scope = resolve_leg_account_scope(scoped_accounts, leg.exchange);
            self.check_and_consume_escape_quota(Some(&scope), leg.exchange, &leg.symbol, now_ms)?;
        }
        Ok(())
    }

    /// 原子完成事前硬风控校验并按最坏在途敞口（无策略实例上下文）同步预扣在途额度。
    pub fn validate_and_reserve_opportunity(
        &self,
        opp: &ArbitrageOpportunity,
        store: &MarketStore,
        portfolio: &AccountPortfolio,
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
        now_ms: i64,
    ) -> Result<(Option<InflightLegsGuard>, PortfolioInflightReservationGuard), RiskRejectionReason>
    {
        self.validate_and_reserve_opportunity_with_context(
            opp,
            store,
            portfolio,
            LeaseRiskValidationContext {
                scoped_accounts,
                ..Default::default()
            },
            now_ms,
        )
    }

    /// 原子完成全部 25 套策略的事前硬风控校验、单策略配额预扣、全口径毛敞口预扣（含现货+永续双腿 `2x`）与事务型限频提交：
    /// 任何敞口预扣失败均在限频与冷却提交之前返回，绝不泄漏限频配额或污染路由冷却！
    pub fn validate_and_reserve_opportunity_with_context(
        &self,
        opp: &ArbitrageOpportunity,
        store: &MarketStore,
        portfolio: &AccountPortfolio,
        ctx: LeaseRiskValidationContext<'_>,
        now_ms: i64,
    ) -> Result<(Option<InflightLegsGuard>, PortfolioInflightReservationGuard), RiskRejectionReason>
    {
        let sys_cfg = self.config_mgr.get_arc();
        if opp.is_reduce_only_exit() {
            if let Err(reason) =
                self.validate_reduce_only_exit_escape(&sys_cfg, opp, ctx.scoped_accounts, now_ms)
            {
                self.record_rejection_event(opp, &reason, now_ms);
                return Err(reason);
            }
            let pf_guard = portfolio
                .try_reserve_inflight_exposure(
                    store,
                    arb_state::portfolio::InflightExposureReservationSpec::default(),
                )
                .map_err(|detail| RiskRejectionReason::InsufficientBalance {
                    exchange: "portfolio".to_string(),
                    asset: detail,
                    required: Decimal::ZERO,
                    available: Decimal::ZERO,
                })?;
            return Ok((None, pf_guard));
        }

        // 1. 纯只读单策略资金配额校验
        if let Some(inst_id) = ctx
            .instance_id
            .filter(|s| !s.is_empty() && *s != "unleased")
        {
            let inst_inflight = portfolio.inflight_notional_for_instance(inst_id);
            if let Err(quota_err) = AccountPortfolio::validate_strategy_quota_slice(
                ctx.allocated_capital_usd,
                ctx.current_instance_exposure_usd + inst_inflight,
                opp.notional_usd,
            ) {
                let sample_ex = opp
                    .legs
                    .first()
                    .map(|l| l.exchange.to_string())
                    .unwrap_or_else(|| "portfolio".to_string());
                return Err(RiskRejectionReason::InsufficientBalance {
                    exchange: sample_ex,
                    asset: quota_err,
                    required: opp.notional_usd,
                    available: (ctx.allocated_capital_usd
                        - ctx.current_instance_exposure_usd
                        - inst_inflight)
                        .max(Decimal::ZERO),
                });
            }
        }

        // 2. 纯只读风控门禁校验（绝不提前消耗 anti-ban 限频令牌或写入 route_cooldowns！）
        if let Err(reason) =
            self.validate_readonly_gates(&sys_cfg, opp, (store, portfolio, &ctx), now_ms)
        {
            self.record_rejection_event(opp, &reason, now_ms);
            return Err(reason);
        }

        // 3. 在 AccountPortfolio 原子锁内直接从内部权威已确认毛敞口叠加活跃在途预扣、三维集中度及子账户余额/保证金冻结（彻底废除锁外读 cur_total_gross 的 TOCTOU 漏洞）
        let ceiling = self.master_ceiling.load();
        let max_exp = sys_cfg
            .risk
            .max_total_exposure_usd
            .min(ceiling.ceiling_max_exposure_usd);
        let gross_added = Self::compute_opportunity_total_gross_notional(opp);
        let reservation_key = opp.id.to_string();
        let strategy_key = ctx
            .instance_id
            .filter(|s| !s.is_empty() && *s != "unleased")
            .unwrap_or_else(|| opp.resolved_algorithm().archetype_key());
        let leg_demands =
            Self::build_inflight_leg_demands(opp, ctx.scoped_accounts, ctx.target_leverage);

        let pf_guard = portfolio
            .try_reserve_inflight_exposure(
                store,
                arb_state::portfolio::InflightExposureReservationSpec {
                    reservation_key: Some(&reservation_key),
                    instance_id: ctx.instance_id,
                    strategy_key: Some(strategy_key),
                    allocated_capital_usd: ctx.allocated_capital_usd,
                    current_instance_exposure_usd: ctx.current_instance_exposure_usd,
                    order_notional_usd: opp.notional_usd,
                    perp_notional_usd: gross_added,
                    max_total_perp_exposure_usd: (max_exp > Decimal::ZERO).then_some(max_exp),
                    max_single_symbol_exposure_usd: (sys_cfg.risk.max_single_symbol_exposure_usd
                        > Decimal::ZERO)
                        .then_some(sys_cfg.risk.max_single_symbol_exposure_usd),
                    max_single_venue_exposure_usd: (sys_cfg.risk.max_single_venue_exposure_usd
                        > Decimal::ZERO)
                        .then_some(sys_cfg.risk.max_single_venue_exposure_usd),
                    max_venue_symbol_strategy_exposure_usd: (sys_cfg
                        .risk
                        .max_venue_symbol_strategy_exposure_usd
                        > Decimal::ZERO)
                        .then_some(sys_cfg.risk.max_venue_symbol_strategy_exposure_usd),
                    max_net_directional_exposure_usd: (sys_cfg
                        .risk
                        .max_net_directional_exposure_usd
                        > Decimal::ZERO)
                        .then_some(sys_cfg.risk.max_net_directional_exposure_usd),
                    leg_demands,
                },
            )
            .map_err(|detail| {
                let sample_ex = opp
                    .legs
                    .first()
                    .map(|l| l.exchange.to_string())
                    .unwrap_or_else(|| "portfolio".to_string());
                let reason = if detail.contains("Missing valid market price") {
                    RiskRejectionReason::StaleMarketData {
                        exchange: "portfolio".to_string(),
                        symbol: detail,
                        age_ms: i64::MAX,
                        max_ms: sys_cfg.risk.max_book_staleness_ms,
                    }
                } else if detail.contains("Worst-case in-flight") {
                    let confirmed = portfolio
                        .confirmed_total_gross_exposure_usd(store)
                        .unwrap_or(Decimal::ZERO);
                    let limit = if detail.contains("single-symbol") {
                        sys_cfg.risk.max_single_symbol_exposure_usd
                    } else if detail.contains("single-venue") {
                        sys_cfg.risk.max_single_venue_exposure_usd
                    } else if detail.contains("3D concentration") {
                        sys_cfg.risk.max_venue_symbol_strategy_exposure_usd
                    } else if detail.contains("net directional") {
                        sys_cfg.risk.max_net_directional_exposure_usd
                    } else {
                        max_exp
                    };
                    RiskRejectionReason::MaxExposureExceeded {
                        projected: (confirmed
                            + portfolio.inflight_total_gross_exposure_usd()
                            + gross_added)
                            .round_dp(2),
                        limit,
                    }
                } else {
                    RiskRejectionReason::InsufficientBalance {
                        exchange: sample_ex,
                        asset: detail,
                        required: opp.notional_usd,
                        available: Decimal::ZERO,
                    }
                };
                self.record_rejection_event(opp, &reason, now_ms);
                reason
            })?;

        // 4. 敞口预扣成功后才提交防封号限频与路由冷却（若此处失败，pf_guard 析构自动回滚预扣敞口！）
        if let Err(reason) =
            self.commit_entry_pacing_and_route_cooldown(&sys_cfg, opp, ctx.scoped_accounts, now_ms)
        {
            self.record_rejection_event(opp, &reason, now_ms);
            return Err(reason);
        }

        let risk_guard = self.acquire_live_inflight_guard_for_accounts(
            &opp.legs,
            ctx.scoped_accounts,
            gross_added,
        );
        Ok((risk_guard, pf_guard))
    }

    fn inspect_tier1_stablecoin_books(
        store: &MarketStore,
        pair: &str,
        now_ms: i64,
        max_staleness_ms: i64,
    ) -> StablecoinPegInspection {
        const PEG_ANCHOR_EXCHANGES: [ExchangeId; 3] =
            [ExchangeId::Binance, ExchangeId::Okx, ExchangeId::Bybit];
        let peg_window_ms = max_staleness_ms.max(MAX_FRESH_FX_PEG_AGE_MS);
        let mut present_count = 0usize;
        let mut mids = Vec::with_capacity(3);
        let mut fallback_mid = dec!(1.0);
        let mut worst_spread_bps = Decimal::ZERO;
        let mut has_pathological_spread = false;

        for ex in PEG_ANCHOR_EXCHANGES {
            let Some(book) = store.get_book(ex, pair, InstrumentType::Spot) else {
                continue;
            };
            present_count += 1;
            if let Some(m) = book.mid_price().filter(|m| *m > Decimal::ZERO) {
                fallback_mid = m;
            }
            match book.spread_bps() {
                Some(sp) => {
                    if sp.abs() > worst_spread_bps {
                        worst_spread_bps = sp.abs();
                    }
                    if sp < Decimal::ZERO || sp > MAX_VALID_PEG_BOOK_SPREAD_BPS {
                        has_pathological_spread = true;
                        continue;
                    }
                }
                None => {
                    has_pathological_spread = true;
                    continue;
                }
            }
            if now_ms < book.timestamp_ms
                || now_ms.saturating_sub(book.timestamp_ms) > peg_window_ms
            {
                continue;
            }
            if let Some(mid) = book.mid_price().filter(|m| *m > Decimal::ZERO) {
                mids.push(mid);
            }
        }
        if mids.is_empty() {
            return StablecoinPegInspection {
                present_count,
                fresh_median_opt: None,
                fallback_mid,
                worst_spread_bps,
                has_pathological_spread,
            };
        }
        mids.sort();
        StablecoinPegInspection {
            present_count,
            fresh_median_opt: Some(mids[mids.len() / 2]),
            fallback_mid,
            worst_spread_bps,
            has_pathological_spread,
        }
    }

    fn opportunity_involves_stablecoin(
        opp: &ArbitrageOpportunity,
        stable_coin: &str,
        peg_feed_present: bool,
    ) -> bool {
        if stable_coin == "USDC" {
            if opp.resolved_algorithm() == AlgorithmId::StablecoinBridgeFx {
                return true;
            }
            if peg_feed_present
                && opp
                    .legs
                    .iter()
                    .any(|leg| leg.exchange == ExchangeId::Hyperliquid)
            {
                return true;
            }
        }
        opp.legs.iter().any(|leg| {
            split_symbol(&leg.symbol).is_some_and(|(base, quote)| {
                base.eq_ignore_ascii_case(stable_coin) || quote.eq_ignore_ascii_case(stable_coin)
            })
        })
    }

    fn effective_stablecoin_depeg_ceiling_bps(
        coin: &str,
        opp_touches_coin: bool,
        base_max_depeg_bps: Decimal,
    ) -> Decimal {
        if coin.eq_ignore_ascii_case("FDUSD") && !opp_touches_coin {
            base_max_depeg_bps.max(FDUSD_SYSTEMIC_CONTAGION_DEPEG_BPS)
        } else {
            base_max_depeg_bps
        }
    }

    fn check_stablecoin_pegs(
        &self,
        opp: &ArbitrageOpportunity,
        store: &MarketStore,
        max_depeg_bps: Decimal,
        now_ms: i64,
        max_staleness_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        for (pair, coin) in [("USDC/USDT", "USDC"), ("FDUSD/USDT", "FDUSD")] {
            let snap = Self::inspect_tier1_stablecoin_books(store, pair, now_ms, max_staleness_ms);
            let opp_touches_coin =
                Self::opportunity_involves_stablecoin(opp, coin, snap.present_count > 0);
            let eff_max_bps =
                Self::effective_stablecoin_depeg_ceiling_bps(coin, opp_touches_coin, max_depeg_bps);
            match snap.fresh_median_opt {
                Some(mid) => {
                    let dev_bps = ((mid - dec!(1)).abs() * dec!(10000)).round_dp(2);
                    if dev_bps > eff_max_bps {
                        return Err(RiskRejectionReason::StablecoinDepegDetected {
                            pair: pair.to_string(),
                            mid_price: mid.round_dp(4),
                            deviation_bps: dev_bps,
                            max_bps: eff_max_bps,
                        });
                    }
                }
                None => {
                    let fallback_dev_bps = ((snap.fallback_mid - dec!(1)).abs() * dec!(10000)).round_dp(2);
                    let active_anomaly =
                        snap.has_pathological_spread || fallback_dev_bps > eff_max_bps;
                    if active_anomaly || opp_touches_coin {
                        let synthetic_dev = snap
                            .worst_spread_bps
                            .max(fallback_dev_bps)
                            .max(eff_max_bps + dec!(1));
                        return Err(RiskRejectionReason::StablecoinDepegDetected {
                            pair: pair.to_string(),
                            mid_price: snap.fallback_mid.round_dp(4),
                            deviation_bps: synthetic_dev,
                            max_bps: eff_max_bps,
                        });
                    }
                }
            }
        }
        Ok(())
    }

    fn validate_fast_atomic_flags(
        &self,
        opp: &ArbitrageOpportunity,
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
        cooldown_ms_per_route: i64,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        if self.circuit_breaker_flag.load(Ordering::Acquire) {
            let reason = self
                .state
                .lock()
                .circuit_breaker_reason
                .clone()
                .unwrap_or_else(|| "Manual kill-switch".to_string());
            return Err(RiskRejectionReason::CircuitBreakerTripped(reason));
        }
        let iso_mask = self.isolated_venue_mask.load(Ordering::Acquire);
        for leg in &opp.legs {
            if (iso_mask & venue_bit(leg.exchange)) != 0 {
                return Err(RiskRejectionReason::VenueIsolated(leg.exchange.to_string()));
            }
            let scope = resolve_leg_account_scope(scoped_accounts, leg.exchange);
            if let Some(until_ref) = self.auth_cooldowns.get(&(scope.clone(), leg.exchange)) {
                let until_ms = *until_ref.value();
                if now_ms < until_ms {
                    let rem_secs = (until_ms - now_ms) / 1000;
                    return Err(RiskRejectionReason::VenueIsolated(format!(
                        "{} account '{}' auth/whitelist cooldown ({}s left)",
                        leg.exchange, scope, rem_secs
                    )));
                }
            }
            if self.is_subaccount_cooled_down(&scope, leg.exchange, now_ms) {
                return Err(RiskRejectionReason::VenueIsolated(format!(
                    "{} subaccount '{}' cooling down",
                    leg.exchange, scope
                )));
            }
            let freeze_key = (
                scope,
                leg.exchange,
                leg.symbol.trim().to_ascii_uppercase(),
            );
            if let Some(reason_ref) = self.reduce_only_frozen_scopes.get(&freeze_key) {
                return Err(RiskRejectionReason::ExchangeAntiBanShield {
                    exchange: leg.exchange.to_string(),
                    symbol: leg.symbol.clone(),
                    rule: "degraded_orphan_reduce_only_freeze".to_string(),
                    detail: reason_ref.value().clone(),
                });
            }
        }
        if let Some(last_ref) = self.route_cooldowns.get(&opp.route_key) {
            if now_ms - *last_ref.value() < cooldown_ms_per_route {
                return Err(RiskRejectionReason::RouteInCooldown(opp.route_key.clone()));
            }
        }
        Ok(())
    }

    fn validate_strategy_spread_and_wallets(
        &self,
        sys_cfg: &SystemConfig,
        opp: &ArbitrageOpportunity,
        max_rational_spread_bps: Decimal,
    ) -> Result<(), RiskRejectionReason> {
        match opp.strategy {
            StrategyKind::Spatial => {
                if opp.raw_spread_bps > max_rational_spread_bps {
                    let sym = opp
                        .legs
                        .first()
                        .map(|l| l.symbol.clone())
                        .unwrap_or_default();
                    return Err(RiskRejectionReason::SuspiciousSpreadTrap {
                        symbol: sym,
                        spread_bps: opp.raw_spread_bps,
                        reason: format!(
                            "Raw spread {} bps exceeds rational CEX cap {} bps (likely frozen wallet or isolated ticker)",
                            opp.raw_spread_bps, max_rational_spread_bps
                        ),
                    });
                }
                self.check_catalog_wallet_health(opp, "Wallet transfer suspended")
            }
            StrategyKind::Dislocation => {
                let max_disloc = sys_cfg.strategies.dislocation.max_dislocation_bps;
                if opp.raw_spread_bps > max_disloc {
                    let sym = opp
                        .legs
                        .first()
                        .map(|l| l.symbol.clone())
                        .unwrap_or_default();
                    return Err(RiskRejectionReason::SuspiciousSpreadTrap {
                        symbol: sym,
                        spread_bps: opp.raw_spread_bps,
                        reason: format!(
                            "Dislocation {} bps exceeds exploit safety cap {} bps (possible smart-contract exploit or insolvency)",
                            opp.raw_spread_bps, max_disloc
                        ),
                    });
                }
                self.check_catalog_wallet_health(
                    opp,
                    "Dislocation Sniper blocked: Wallet transfer suspended",
                )
            }
            StrategyKind::FundingRate => self.check_catalog_wallet_health(
                opp,
                "Funding Carry blocked: Wallet transfer suspended",
            ),
            StrategyKind::Triangular => Ok(()),
        }
    }

    fn check_catalog_wallet_health(
        &self,
        opp: &ArbitrageOpportunity,
        prefix: &str,
    ) -> Result<(), RiskRejectionReason> {
        let Some(ref cat) = self.catalog else {
            return Ok(());
        };
        for leg in &opp.legs {
            if let Some(diag) = cat.leg_wallet_diagnosis(leg.exchange, &leg.symbol, leg.instrument)
            {
                return Err(RiskRejectionReason::SuspiciousSpreadTrap {
                    symbol: leg.symbol.clone(),
                    spread_bps: opp.raw_spread_bps,
                    reason: format!("{} on {} for {} ({})", prefix, leg.exchange, leg.symbol, diag),
                });
            }
        }
        Ok(())
    }

    /// 纯只读事前风控门禁（零限频消耗、零冷却写入），保证敞口预扣失败时不污染任何状态。
    fn validate_readonly_gates(
        &self,
        sys_cfg: &SystemConfig,
        opp: &ArbitrageOpportunity,
        env: (
            &MarketStore,
            &AccountPortfolio,
            &LeaseRiskValidationContext<'_>,
        ),
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        let (store, portfolio, ctx) = env;
        let scoped_accounts = ctx.scoped_accounts;
        let risk_cfg = &sys_cfg.risk;
        let ceiling = self.master_ceiling.load_full();

        self.validate_fast_atomic_flags(
            opp,
            scoped_accounts,
            risk_cfg.cooldown_ms_per_route,
            now_ms,
        )?;

        let live_vol = store
            .peak_anchor_velocity_bps_per_sec(now_ms)
            .unwrap_or(Decimal::ZERO);
        let (current_vol, observed_dd, local_inflight_perp) = {
            let mut guard = self.state.lock();
            guard.last_live_volatility_bps_per_sec = live_vol;
            let eff_vol = guard
                .manual_volatility_override
                .unwrap_or(Decimal::ZERO)
                .max(live_vol);
            Self::evict_expired_24h_pnl_locked(&mut guard, now_ms);
            let dd = Self::current_rolling_drawdown_o1(&guard);
            (eff_vol, dd, guard.inflight_perp_notional_usd)
        };

        let effective_max_dd = risk_cfg
            .max_daily_drawdown_usd
            .min(ceiling.ceiling_max_daily_drawdown_usd);
        if effective_max_dd > Decimal::ZERO && observed_dd >= effective_max_dd {
            return Err(RiskRejectionReason::DailyDrawdownExceeded {
                observed_usd: observed_dd.round_dp(2),
                limit_usd: effective_max_dd,
            });
        }

        if current_vol > ceiling.max_volatility_bps_per_sec {
            return Err(RiskRejectionReason::VolatilityToxicityHigh {
                current_bps_per_sec: current_vol,
                max_bps_per_sec: ceiling.max_volatility_bps_per_sec,
            });
        }
        if matches!(opp.strategy, StrategyKind::Spatial | StrategyKind::Dislocation)
            && !opp.route_key.starts_with("quant_")
        {
            for leg in &opp.legs {
                if let Some(jump_bps) =
                    store.detect_adverse_toxic_jump(leg.exchange, &leg.symbol, leg.side, now_ms)
                {
                    return Err(RiskRejectionReason::VolatilityToxicityHigh {
                        current_bps_per_sec: (jump_bps * dec!(4))
                            .max(ceiling.max_volatility_bps_per_sec + dec!(1)),
                        max_bps_per_sec: ceiling.max_volatility_bps_per_sec,
                    });
                }
            }
        }

        self.check_stablecoin_pegs(
            opp,
            store,
            ceiling.max_stablecoin_depeg_bps,
            now_ms,
            risk_cfg.max_book_staleness_ms,
        )?;
        self.validate_strategy_spread_and_wallets(sys_cfg, opp, ceiling.max_rational_spread_bps)?;

        let ranking_bps = opp.effective_ranking_bps();
        if sys_cfg.execution_mode == crate::config::ExecutionMode::Live && !opp.is_reduce_only_exit()
        {
            // T0 纵深防御：实盘新开仓必须携带下置信界严格 > 0 且目标/规模桶完全匹配的样本外校准 EdgeEstimate
            let valid_live_est = opp.edge_estimate.as_ref().is_some_and(|est| {
                est.lower_net_bps > Decimal::ZERO
                    && est.matches_opportunity_target(opp)
                    && est.supports_notional(opp.notional_usd)
            });
            if !valid_live_est {
                return Err(RiskRejectionReason::NonPositiveProfit(
                    opp.calibrated_ev_usd().unwrap_or(Decimal::ZERO),
                ));
            }
        }
        if ranking_bps <= Decimal::ZERO
            || opp
                .calibrated_ev_usd()
                .is_some_and(|ev| ev <= Decimal::ZERO)
        {
            return Err(RiskRejectionReason::NonPositiveProfit(
                opp.calibrated_ev_usd().unwrap_or(Decimal::ZERO),
            ));
        }

        // 对核心 Carry 与慢频统计套利强制执行 `净边际 > 2× 保守往返成本` 风控边界门禁
        let algo = opp.resolved_algorithm();
        let enforces_two_x_gate = matches!(
            algo,
            AlgorithmId::DerivativesFundingLifecycle
                | AlgorithmId::CrossPerpFundingArb
                | AlgorithmId::QuantPairMeanReversion
                | AlgorithmId::QuantXsMomentum
        );
        if enforces_two_x_gate {
            if let Some(ref cost) = opp.cost_breakdown {
                if !cost.passes_conservative_net_edge_gate(ranking_bps) {
                    return Err(RiskRejectionReason::NonPositiveProfit(
                        opp.calibrated_ev_usd().unwrap_or(Decimal::ZERO),
                    ));
                }
            }
        }

        let effective_max_order = risk_cfg
            .max_order_notional_usd
            .min(ceiling.ceiling_max_order_usd);
        if opp.notional_usd > effective_max_order {
            return Err(RiskRejectionReason::MaxNotionalExceeded {
                actual: opp.notional_usd,
                limit: effective_max_order,
            });
        }

        // 单笔止损风险预算硬上限校验（默认 `<= 0.50%` 权益/配额）
        if risk_cfg.max_per_trade_risk_pct > Decimal::ZERO {
            let stop_bps_opt = opp.exit_plan.as_ref().and_then(|p| {
                p.net_stop_loss_bps
                    .map(|v| v.abs())
                    .or(p.max_adverse_basis_widening_bps)
            });
            if let Some(stop_bps) = stop_bps_opt.filter(|v| *v > Decimal::ZERO) {
                let ref_equity = if ctx.allocated_capital_usd > Decimal::ZERO {
                    ctx.allocated_capital_usd
                } else {
                    risk_cfg
                        .max_total_exposure_usd
                        .min(ceiling.ceiling_max_exposure_usd)
                };
                if ref_equity > Decimal::ZERO {
                    let max_risk_usd = ref_equity * (risk_cfg.max_per_trade_risk_pct / dec!(100));
                    let trade_risk_usd = opp.notional_usd * (stop_bps / dec!(10000));
                    if trade_risk_usd > max_risk_usd * dec!(1.05) {
                        return Err(RiskRejectionReason::MaxNotionalExceeded {
                            actual: opp.notional_usd,
                            limit: (max_risk_usd / (stop_bps / dec!(10000))).round_dp(2),
                        });
                    }
                }
            }
        }

        // 严格采用全口径 `confirmed_total_gross_exposure_usd`（覆盖永续 + 非稳定币现货）与全开仓腿毛敞口
        let effective_max_exp = risk_cfg
            .max_total_exposure_usd
            .min(ceiling.ceiling_max_exposure_usd);
        let confirmed_gross =
            portfolio
                .confirmed_total_gross_exposure_usd(store)
                .map_err(|detail| RiskRejectionReason::StaleMarketData {
                    exchange: "portfolio".to_string(),
                    symbol: detail,
                    age_ms: i64::MAX,
                    max_ms: risk_cfg.max_book_staleness_ms,
                })?;
        let active_inflight = portfolio
            .inflight_total_gross_exposure_usd()
            .max(local_inflight_perp);
        let effective_added = Self::compute_opportunity_total_gross_notional(opp);
        if confirmed_gross + active_inflight + effective_added > effective_max_exp {
            return Err(RiskRejectionReason::MaxExposureExceeded {
                projected: (confirmed_gross + active_inflight + effective_added).round_dp(2),
                limit: effective_max_exp,
            });
        }

        Self::validate_portfolio_concentration_limits(
            risk_cfg,
            opp,
            portfolio,
            store,
            ctx.instance_id,
        )?;

        let is_funding = opp.strategy == StrategyKind::FundingRate;
        for leg in &opp.legs {
            if let Err((age_ms, max_ms)) = store.validate_leg_freshness(
                leg.exchange,
                &leg.symbol,
                leg.instrument,
                now_ms,
                is_funding,
                risk_cfg.max_book_staleness_ms,
            ) {
                return Err(RiskRejectionReason::StaleMarketData {
                    exchange: leg.exchange.to_string(),
                    symbol: leg.symbol.clone(),
                    age_ms,
                    max_ms,
                });
            }
        }

        Self::validate_balances_and_margin(opp, portfolio, scoped_accounts, ctx.target_leverage)?;
        Ok(())
    }

    /// 校验组合级单币毛敞口、单交易所毛敞口、三维 `(venue, symbol, strategy)` 集中度与全组合净方向敞口硬上限（覆盖现货、永续及活跃在途预扣）。
    fn validate_portfolio_concentration_limits(
        risk_cfg: &RiskConfig,
        opp: &ArbitrageOpportunity,
        portfolio: &AccountPortfolio,
        store: &MarketStore,
        instance_id: Option<&str>,
    ) -> Result<(), RiskRejectionReason> {
        let conc = portfolio
            .try_concentration_snapshot(store)
            .map_err(|detail| RiskRejectionReason::StaleMarketData {
                exchange: "portfolio".to_string(),
                symbol: detail,
                age_ms: i64::MAX,
                max_ms: risk_cfg.max_book_staleness_ms,
            })?;
        let strategy_dim = instance_id
            .filter(|s| !s.is_empty() && *s != "unleased")
            .unwrap_or_else(|| opp.resolved_algorithm().archetype_key())
            .to_string();
        let mut add_by_sym: HashMap<String, Decimal> = HashMap::new();
        let mut add_by_venue: HashMap<ExchangeId, Decimal> = HashMap::new();
        let mut add_by_3d: HashMap<(ExchangeId, String, String), Decimal> = HashMap::new();
        let mut add_net_dir = Decimal::ZERO;
        let open_legs_cnt = opp.legs.iter().filter(|l| !l.reduce_only).count().max(1);
        let per_leg_usd = if opp.legs.len() == 2 && opp.effective_position_lifecycle() == crate::types::PositionLifecycle::Pair {
            opp.notional_usd / dec!(2)
        } else if opp.legs.len() == 2 && opp.effective_position_lifecycle() == crate::types::PositionLifecycle::Hedged {
            opp.notional_usd
        } else {
            opp.notional_usd / Decimal::from(open_legs_cnt as u64)
        };

        for leg in opp.legs.iter().filter(|l| !l.reduce_only) {
            let base = split_symbol(&leg.symbol)
                .map(|(b, _)| b.to_ascii_uppercase())
                .unwrap_or_else(|| leg.symbol.to_ascii_uppercase());
            *add_by_sym.entry(base.clone()).or_insert(Decimal::ZERO) += per_leg_usd;
            *add_by_venue.entry(leg.exchange).or_insert(Decimal::ZERO) += per_leg_usd;
            *add_by_3d
                .entry((leg.exchange, base, strategy_dim.clone()))
                .or_insert(Decimal::ZERO) += per_leg_usd;
            match leg.side {
                Side::Buy => add_net_dir += per_leg_usd,
                Side::Sell => add_net_dir -= per_leg_usd,
            }
        }

        if risk_cfg.max_single_symbol_exposure_usd > Decimal::ZERO {
            for (sym, add_usd) in add_by_sym {
                let cur = conc
                    .by_symbol_gross_usd
                    .get(&sym)
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                if cur + add_usd > risk_cfg.max_single_symbol_exposure_usd {
                    return Err(RiskRejectionReason::MaxExposureExceeded {
                        projected: (cur + add_usd).round_dp(2),
                        limit: risk_cfg.max_single_symbol_exposure_usd,
                    });
                }
            }
        }
        if risk_cfg.max_single_venue_exposure_usd > Decimal::ZERO {
            for (venue, add_usd) in add_by_venue {
                let cur = conc
                    .by_venue_gross_usd
                    .get(&venue)
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                if cur + add_usd > risk_cfg.max_single_venue_exposure_usd {
                    return Err(RiskRejectionReason::MaxExposureExceeded {
                        projected: (cur + add_usd).round_dp(2),
                        limit: risk_cfg.max_single_venue_exposure_usd,
                    });
                }
            }
        }
        if risk_cfg.max_venue_symbol_strategy_exposure_usd > Decimal::ZERO {
            for (k3, add_usd) in add_by_3d {
                let cur = conc
                    .by_3d_venue_symbol_strategy_usd
                    .get(&k3)
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                if cur + add_usd > risk_cfg.max_venue_symbol_strategy_exposure_usd {
                    return Err(RiskRejectionReason::MaxExposureExceeded {
                        projected: (cur + add_usd).round_dp(2),
                        limit: risk_cfg.max_venue_symbol_strategy_exposure_usd,
                    });
                }
            }
        }
        if risk_cfg.max_net_directional_exposure_usd > Decimal::ZERO {
            let projected_net = (conc.net_directional_usd + add_net_dir).abs();
            if projected_net > risk_cfg.max_net_directional_exposure_usd {
                return Err(RiskRejectionReason::MaxExposureExceeded {
                    projected: projected_net.round_dp(2),
                    limit: risk_cfg.max_net_directional_exposure_usd,
                });
            }
        }
        Ok(())
    }

    /// 仅在只读风控与在途敞口预扣均成功后才提交防封号限频令牌与路由冷却。
    fn commit_entry_pacing_and_route_cooldown(
        &self,
        sys_cfg: &SystemConfig,
        opp: &ArbitrageOpportunity,
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        let risk_cfg = &sys_cfg.risk;
        let is_live = sys_cfg.execution_mode == ExecutionMode::Live;
        let jitter_ms = {
            let mut guard = self.state.lock();
            guard.anti_ban.check_and_commit_entry(
                &opp.legs,
                scoped_accounts,
                is_live,
                now_ms,
            )?;
            if is_live && risk_cfg.cooldown_ms_per_route > 0 {
                guard.anti_ban.next_route_cooldown_jitter_ms(now_ms)
            } else {
                0
            }
        };
        if self.route_cooldowns.len() >= ROUTE_COOLDOWN_PRUNE_WATERMARK {
            let retain_window =
                ROUTE_COOLDOWN_RETENTION_MS.max(risk_cfg.cooldown_ms_per_route * 2);
            self.route_cooldowns
                .retain(|_, ts| now_ms.saturating_sub(*ts) <= retain_window);
        }
        self.route_cooldowns
            .insert(opp.route_key.clone(), now_ms + jitter_ms);
        Ok(())
    }

    fn resolve_effective_perp_leverage(target_leverage: Option<Decimal>) -> Decimal {
        target_leverage
            .filter(|lev| *lev > Decimal::ZERO)
            .unwrap_or(MIN_EFFECTIVE_PERP_LEVERAGE)
            .clamp(MIN_EFFECTIVE_PERP_LEVERAGE, MAX_EFFECTIVE_PERP_LEVERAGE)
    }

    /// 构建候选机会各开仓腿的子账户现货冻结、永续初始保证金冻结及三维集中度在途需求列表。
    fn build_inflight_leg_demands(
        opp: &ArbitrageOpportunity,
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
        target_leverage: Option<Decimal>,
    ) -> Vec<arb_state::portfolio::InflightLegResourceDemand> {
        let eff_leverage = Self::resolve_effective_perp_leverage(target_leverage);
        let lookup_acc = |ex: ExchangeId| -> String {
            scoped_accounts
                .and_then(|m| m.get(&ex))
                .cloned()
                .unwrap_or_default()
        };
        let open_legs_cnt = opp.legs.iter().filter(|l| !l.reduce_only).count().max(1);
        let per_leg_usd = if opp.legs.len() == 2
            && opp.effective_position_lifecycle() == crate::types::PositionLifecycle::Pair
        {
            opp.notional_usd / dec!(2)
        } else if opp.legs.len() == 2
            && opp.effective_position_lifecycle() == crate::types::PositionLifecycle::Hedged
        {
            opp.notional_usd
        } else {
            opp.notional_usd / Decimal::from(open_legs_cnt as u64)
        };

        let is_triangular = opp.strategy == StrategyKind::Triangular;
        let mut demands = Vec::with_capacity(opp.legs.len());
        for (idx, leg) in opp.legs.iter().enumerate() {
            if leg.reduce_only {
                continue;
            }
            let acc_id = lookup_acc(leg.exchange);
            let mut spot_freeze = None;
            let mut perp_margin_freeze = None;

            if !is_triangular || idx == 0 {
                if let Some((base, quote)) = split_symbol(&leg.symbol) {
                    match (leg.instrument, leg.side) {
                        (InstrumentType::Spot, Side::Buy) => {
                            let req =
                                (leg.quantity * leg.expected_price * dec!(1.005)).round_dp(4);
                            spot_freeze = Some((quote.to_string(), req));
                        }
                        (InstrumentType::Spot, Side::Sell) => {
                            spot_freeze = Some((base.to_string(), leg.quantity));
                        }
                        (InstrumentType::Perp, _) => {
                            let req_margin =
                                ((leg.quantity * leg.expected_price) / eff_leverage).round_dp(2);
                            let settle =
                                AccountPortfolio::perp_settlement_asset(leg.exchange, &leg.symbol);
                            perp_margin_freeze = Some((settle, req_margin));
                        }
                    }
                }
            }

            let signed_dir = if is_triangular {
                Decimal::ZERO
            } else {
                match leg.side {
                    Side::Buy => per_leg_usd,
                    Side::Sell => -per_leg_usd,
                }
            };

            demands.push(arb_state::portfolio::InflightLegResourceDemand {
                account_id: acc_id,
                exchange: leg.exchange,
                symbol: leg.symbol.clone(),
                instrument: leg.instrument,
                side: leg.side,
                spot_freeze,
                perp_margin_freeze,
                leg_gross_usd: per_leg_usd,
                leg_signed_directional_usd: signed_dir,
            });
        }
        demands
    }

    fn resolve_available_perp_collateral(
        portfolio: &AccountPortfolio,
        acc_id: &str,
        exchange: ExchangeId,
        symbol: &str,
    ) -> (Decimal, String) {
        let settle_asset = AccountPortfolio::perp_settlement_asset(exchange, symbol);
        let avail =
            portfolio.available_perp_collateral_for_account(acc_id, exchange, &settle_asset);
        let label = if portfolio.perp_collateral_for_account(acc_id, exchange).is_some() {
            format!("{settle_asset} (Perp Collateral)")
        } else if exchange == ExchangeId::Hyperliquid {
            "USDC (Hyperliquid Perp Margin)".to_string()
        } else {
            format!("{settle_asset} (Perp Margin)")
        };
        (avail, label)
    }

    fn validate_balances_and_margin(
        opp: &ArbitrageOpportunity,
        portfolio: &AccountPortfolio,
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
        target_leverage: Option<Decimal>,
    ) -> Result<(), RiskRejectionReason> {
        let eff_leverage = Self::resolve_effective_perp_leverage(target_leverage);
        let lookup_acc = |ex: ExchangeId| -> &str {
            scoped_accounts
                .and_then(|m| m.get(&ex))
                .map(String::as_str)
                .unwrap_or("")
        };
        let lookup_bal = |ex: ExchangeId, asset: &str| -> Decimal {
            portfolio.available_spot_balance_for_account(lookup_acc(ex), ex, asset)
        };

        if opp.strategy == StrategyKind::Triangular {
            if let Some(first_leg) = opp.legs.first() {
                if let Some((base, quote)) = split_symbol(&first_leg.symbol) {
                    match first_leg.side {
                        Side::Buy => {
                            let required =
                                (first_leg.quantity * first_leg.expected_price * dec!(1.005))
                                    .round_dp(4);
                            let avail = lookup_bal(first_leg.exchange, quote);
                            if avail < required {
                                return Err(RiskRejectionReason::InsufficientBalance {
                                    exchange: first_leg.exchange.to_string(),
                                    asset: quote.to_string(),
                                    required,
                                    available: avail.round_dp(4),
                                });
                            }
                        }
                        Side::Sell => {
                            let required = first_leg.quantity;
                            let avail = lookup_bal(first_leg.exchange, base);
                            if avail < required {
                                return Err(RiskRejectionReason::InsufficientBalance {
                                    exchange: first_leg.exchange.to_string(),
                                    asset: base.to_string(),
                                    required,
                                    available: avail.round_dp(6),
                                });
                            }
                        }
                    }
                }
            }
            return Ok(());
        }

        for leg in &opp.legs {
            let Some((base, quote)) = split_symbol(&leg.symbol) else {
                continue;
            };
            match (leg.instrument, leg.side) {
                (InstrumentType::Spot, Side::Buy) => {
                    let required = (leg.quantity * leg.expected_price * dec!(1.005)).round_dp(4);
                    let avail = lookup_bal(leg.exchange, quote);
                    if avail < required {
                        return Err(RiskRejectionReason::InsufficientBalance {
                            exchange: leg.exchange.to_string(),
                            asset: quote.to_string(),
                            required,
                            available: avail.round_dp(4),
                        });
                    }
                }
                (InstrumentType::Spot, Side::Sell) => {
                    let required = leg.quantity;
                    let avail = lookup_bal(leg.exchange, base);
                    if avail < required {
                        return Err(RiskRejectionReason::InsufficientBalance {
                            exchange: leg.exchange.to_string(),
                            asset: base.to_string(),
                            required,
                            available: avail.round_dp(6),
                        });
                    }
                }
                (InstrumentType::Perp, _) if !leg.reduce_only => {
                    let required_margin =
                        ((leg.quantity * leg.expected_price) / eff_leverage).round_dp(2);
                    let acc_id = lookup_acc(leg.exchange);
                    let (avail, margin_label) = Self::resolve_available_perp_collateral(
                        portfolio,
                        acc_id,
                        leg.exchange,
                        &leg.symbol,
                    );
                    if avail < required_margin {
                        return Err(RiskRejectionReason::InsufficientBalance {
                            exchange: leg.exchange.to_string(),
                            asset: margin_label,
                            required: required_margin,
                            available: avail.round_dp(2),
                        });
                    }
                }
                (InstrumentType::Perp, _) => {}
            }
        }
        Ok(())
    }

    pub fn record_execution_success(&self) {
        let mut guard = self.state.lock();
        guard.consecutive_failures = 0;
    }

    pub fn record_execution_failure(&self, reason: &str) {
        let max_fails = self.config_mgr.get().risk.max_consecutive_failures;
        let mut guard = self.state.lock();
        guard.consecutive_failures += 1;
        if guard.consecutive_failures >= max_fails {
            self.circuit_breaker_flag.store(true, Ordering::Release);
            guard.circuit_breaker_active = true;
            guard.circuit_breaker_reason = Some(format!(
                "Auto-tripped after {} consecutive leg/rollback failures (last: {})",
                guard.consecutive_failures, reason
            ));
        }
    }

    pub fn trip_circuit_breaker(&self, reason: impl Into<String>) {
        self.circuit_breaker_flag.store(true, Ordering::Release);
        let mut guard = self.state.lock();
        guard.circuit_breaker_active = true;
        guard.circuit_breaker_reason = Some(reason.into());
    }

    /// 按 `(account_scope, ExchangeId)` 细粒度隔离返回 `401 / -2015` 鉴权失败的特定子账户通道（绝不封杀同所其他健康子账户）。
    pub fn record_account_auth_failure(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        err_msg: &str,
    ) {
        let lower = err_msg.to_lowercase();
        let is_auth_err = lower.contains("-2015")
            || lower.contains("401 unauthorized")
            || lower.contains("\"status\":401")
            || lower.contains("invalid api-key")
            || lower.contains("invalid signature")
            || lower.contains("403 forbidden");
        if !is_auth_err {
            return;
        }
        let scope = normalize_account_scope(account_id);
        let until_ms = Utc::now().timestamp_millis() + AUTH_ERROR_COOLDOWN_MS;
        self.auth_cooldowns
            .insert((scope.clone(), exchange), until_ms);
        error!(
            account = %scope,
            exchange = %exchange,
            cooldown_secs = AUTH_ERROR_COOLDOWN_MS / 1000,
            error = %err_msg,
            "触发子账户鉴权/白名单自动熔断：仅隔离该子账户 5 分钟，不影响同所其他健康子账户"
        );
    }

    /// 默认主账户作用域的鉴权失败记录入口。
    pub fn record_venue_auth_failure(&self, exchange: ExchangeId, err_msg: &str) {
        self.record_account_auth_failure(None, exchange, err_msg);
    }

    pub fn acquire_live_inflight_guard(
        &self,
        legs: &[PlannedLeg],
        now_ms: i64,
    ) -> Option<InflightLegsGuard> {
        let _ = now_ms;
        let open_perp_legs = legs
            .iter()
            .filter(|l| l.instrument == InstrumentType::Perp && !l.reduce_only)
            .count();
        let single_notional: Decimal = legs
            .iter()
            .filter(|l| l.instrument == InstrumentType::Perp && !l.reduce_only)
            .map(|l| l.quantity * l.expected_price)
            .max()
            .unwrap_or(Decimal::ZERO);
        let est_notional = single_notional * Decimal::from(open_perp_legs as u64);
        self.acquire_live_inflight_guard_for_accounts(legs, None, est_notional)
    }

    pub fn acquire_live_inflight_guard_with_notional(
        &self,
        legs: &[PlannedLeg],
        notional_usd: Decimal,
        _now_ms: i64,
    ) -> Option<InflightLegsGuard> {
        let open_perp_legs = legs
            .iter()
            .filter(|l| l.instrument == InstrumentType::Perp && !l.reduce_only)
            .count();
        let gross_perp = if open_perp_legs > 0 {
            notional_usd.max(Decimal::ZERO) * Decimal::from(open_perp_legs as u64)
        } else {
            Decimal::ZERO
        };
        self.acquire_live_inflight_guard_for_accounts(legs, None, gross_perp)
    }

    /// 为绑定子账户作用域的待执行交易腿登记 RAII 在途互斥锁并预扣最坏在途永续敞口。
    pub fn acquire_live_inflight_guard_for_accounts(
        &self,
        legs: &[PlannedLeg],
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
        perp_notional_usd: Decimal,
    ) -> Option<InflightLegsGuard> {
        if legs.is_empty() {
            return None;
        }
        let is_live = self.config_mgr.get_arc().execution_mode == ExecutionMode::Live;
        let reserved = perp_notional_usd.max(Decimal::ZERO);
        if !is_live && reserved <= Decimal::ZERO {
            return None;
        }
        let leg_keys = {
            let mut guard = self.state.lock();
            let keys = if is_live {
                guard.anti_ban.acquire_inflight_legs(legs, scoped_accounts)
            } else {
                Vec::new()
            };
            guard.inflight_perp_notional_usd += reserved;
            keys
        };
        Some(InflightLegsGuard {
            risk: self.clone(),
            leg_keys,
            reserved_notional_usd: reserved,
        })
    }

    /// 记录指定子账户作用域下的单腿真实报单回报。
    pub fn record_leg_order_outcome_for_account(
        &self,
        account_id: Option<&str>,
        res: &LegExecutionResult,
        now_ms: i64,
    ) {
        if let Some(err) = res.error.as_deref() {
            self.record_account_auth_failure(account_id, res.exchange, err);
        }
        let filled = res.success && res.filled_qty > Decimal::ZERO;
        self.record_order_outcome_feedback_for_account(
            account_id,
            OrderOutcomeFeedback {
                exchange: res.exchange,
                symbol: &res.symbol,
                instrument: res.instrument,
                side: res.side,
                is_rollback: res.is_rollback,
                filled,
                error_msg: res.error.as_deref(),
                now_ms,
            },
        );
    }

    /// 记录默认主账户作用域下的单腿报单回报。
    pub fn record_leg_order_outcome(&self, res: &LegExecutionResult, now_ms: i64) {
        self.record_leg_order_outcome_for_account(None, res, now_ms);
    }

    /// 按显式子账户作用域与反馈结构更新防封号状态。
    pub fn record_order_outcome_feedback_for_account(
        &self,
        account_id: Option<&str>,
        fb: OrderOutcomeFeedback<'_>,
    ) {
        self.state
            .lock()
            .anti_ban
            .record_order_outcome_for_account(account_id, fb);
    }

    pub fn record_order_outcome_feedback(&self, fb: OrderOutcomeFeedback<'_>) {
        self.record_order_outcome_feedback_for_account(None, fb);
    }

    /// 复位全局熔断开关：严格保留 `anti_ban` 防封号冷却期**以及 24 小时滚动损益历史账本 `daily_pnl_events`**，绝不因切换远端停机开关擦除当日真实亏损！
    pub fn reset_circuit_breaker(&self) {
        self.circuit_breaker_flag.store(false, Ordering::Release);
        self.auth_cooldowns.clear();
        self.account_venue_cooldowns.clear();
        let mut guard = self.state.lock();
        guard.circuit_breaker_active = false;
        guard.circuit_breaker_reason = None;
        guard.consecutive_failures = 0;
        guard.manual_daily_drawdown_usd = None;
    }

    #[inline]
    pub fn is_circuit_breaker_active(&self) -> bool {
        self.circuit_breaker_flag.load(Ordering::Acquire)
    }

    pub fn status_snapshot(&self) -> RiskStatusSnapshot {
        self.status_snapshot_with_store(None)
    }

    pub fn status_snapshot_with_store(
        &self,
        store_opt: Option<&MarketStore>,
    ) -> RiskStatusSnapshot {
        let risk_cfg = self.config_mgr.get().risk;
        let ceiling = (**self.master_ceiling.load()).clone();
        let guard = self.state.lock();

        let now_snap_ms = Self::now_ms();
        let (usdc_peg, fdusd_peg, peg_ok, snap_vol) = if let Some(st) = store_opt {
            let u_snap = Self::inspect_tier1_stablecoin_books(
                st,
                "USDC/USDT",
                now_snap_ms,
                risk_cfg.max_book_staleness_ms,
            );
            let f_snap = Self::inspect_tier1_stablecoin_books(
                st,
                "FDUSD/USDT",
                now_snap_ms,
                risk_cfg.max_book_staleness_ms,
            );
            let usdc = u_snap.fresh_median_opt.unwrap_or(if u_snap.present_count > 0 {
                u_snap.fallback_mid
            } else {
                dec!(1.0000)
            });
            let fdusd = f_snap.fresh_median_opt.unwrap_or(if f_snap.present_count > 0 {
                f_snap.fallback_mid
            } else {
                dec!(1.0000)
            });
            let u_healthy = !u_snap.has_pathological_spread
                && (u_snap.present_count == 0 || u_snap.fresh_median_opt.is_some())
                && ((usdc - dec!(1)).abs() * dec!(10000)) <= ceiling.max_stablecoin_depeg_bps;
            let fdusd_global_limit = ceiling
                .max_stablecoin_depeg_bps
                .max(FDUSD_SYSTEMIC_CONTAGION_DEPEG_BPS);
            let f_healthy = !f_snap.has_pathological_spread
                && ((fdusd - dec!(1)).abs() * dec!(10000)) <= fdusd_global_limit;
            let live_v = st
                .peak_anchor_velocity_bps_per_sec(now_snap_ms)
                .unwrap_or(Decimal::ZERO);
            let eff_v = guard
                .manual_volatility_override
                .unwrap_or(Decimal::ZERO)
                .max(live_v);
            (
                usdc.round_dp(4),
                fdusd.round_dp(4),
                u_healthy && f_healthy,
                eff_v,
            )
        } else {
            let eff_v = guard
                .manual_volatility_override
                .unwrap_or(guard.last_live_volatility_bps_per_sec);
            (dec!(1.0000), dec!(1.0000), true, eff_v)
        };

        let mut active_isolated = guard.isolated_venues.clone();
        for item in self.auth_cooldowns.iter() {
            if item.key().0 == DEFAULT_ACCOUNT_SCOPE && now_snap_ms < *item.value() {
                active_isolated.insert(item.key().1);
            }
        }
        for ex in guard.anti_ban.active_cooled_venues(now_snap_ms) {
            active_isolated.insert(ex);
        }

        RiskStatusSnapshot {
            circuit_breaker_active: self.is_circuit_breaker_active(),
            circuit_breaker_reason: guard.circuit_breaker_reason.clone(),
            consecutive_failures: guard.consecutive_failures,
            max_consecutive_failures: risk_cfg.max_consecutive_failures,
            max_order_notional_usd: risk_cfg.max_order_notional_usd,
            max_total_exposure_usd: risk_cfg.max_total_exposure_usd,
            max_book_staleness_ms: risk_cfg.max_book_staleness_ms,
            cooldown_ms_per_route: risk_cfg.cooldown_ms_per_route,
            simulated_leg_failure_rate: risk_cfg.simulated_leg_failure_rate,
            master_ceiling: ceiling,
            isolated_venues: active_isolated.into_iter().collect(),
            stablecoin_peg_healthy: peg_ok,
            usdc_usdt_peg: usdc_peg,
            fdusd_usdt_peg: fdusd_peg,
            current_volatility_bps_per_sec: snap_vol,
            total_rejected_count: guard.total_rejected_count,
            recent_rejections: guard.recent_rejections.iter().cloned().collect(),
        }
    }

    pub fn clear_cooldown(&self) {
        self.route_cooldowns.clear();
        self.account_venue_cooldowns.clear();
        self.state.lock().anti_ban.clear_all();
    }

    pub fn now_ms() -> i64 {
        Utc::now().timestamp_millis()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{FeedSource, OrderBookSnapshot, PriceLevel};

    fn make_book(
        ex: ExchangeId,
        sym: &str,
        inst: InstrumentType,
        bid: Decimal,
        ask: Decimal,
        ts: i64,
    ) -> OrderBookSnapshot {
        OrderBookSnapshot {
            exchange: ex,
            symbol: sym.to_string(),
            instrument: inst,
            bids: vec![PriceLevel::new(bid, dec!(50))],
            asks: vec![PriceLevel::new(ask, dec!(50))],
            sequence: 1,
            timestamp_ms: ts,
            source: FeedSource::LiveWs,
        }
    }

    fn attach_test_live_calibrated_edge(
        opp: &mut ArbitrageOpportunity,
        now_ms: i64,
        mean_bps: Decimal,
    ) {
        let mut venues: Vec<ExchangeId> = opp.legs.iter().map(|l| l.exchange).collect();
        venues.sort();
        venues.dedup();
        let sym = opp
            .legs
            .first()
            .map(|l| l.symbol.clone())
            .unwrap_or_else(|| "BTC/USDT".into());
        opp.edge_estimate = Some(crate::types::EdgeEstimate {
            opportunity_id: opp.id,
            algorithm: opp.resolved_algorithm(),
            symbol: sym,
            venues,
            min_notional_usd: dec!(10),
            calibrated_notional_usd: opp.notional_usd.max(dec!(100)),
            max_notional_usd: opp.notional_usd.max(dec!(100)) * dec!(2),
            feature_snapshot_hash: "snap:risk_test_v1".into(),
            model_id: "risk_test_v1".into(),
            model_hash: "sha256:risk_test_v1".into(),
            strategy_code_sha256: String::new(),
            strategy_params_hash: String::new(),
            strategy_config_hash: String::new(),
            cost_model_version: "vip0_bbo_v1".into(),
            data_fidelity: crate::types::DataFidelity::RawL2,
            created_at_ms: now_ms - 1_000,
            decision_ts_ms: now_ms,
            recv_ts_ms: now_ms,
            valid_until_ms: now_ms + 60_000,
            horizon_ms: 60_000,
            mean_net_bps: mean_bps,
            lower_net_bps: (mean_bps * dec!(0.5)).max(dec!(1.0)),
            p_win: dec!(0.65),
            sample_n: 300,
            independent_clusters: 40,
            regime_tag: Some("normal".into()),
        });
    }

    fn make_usdc_spatial_opp(now_ms: i64) -> ArbitrageOpportunity {
        let mut opp = ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: uuid::Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::SpatialTakerTaker,
            route_key: "spatial:ETH/USDC->ETH/USDT".into(),
            summary: "ETH USDC/USDT Spatial".into(),
            raw_spread_bps: dec!(28),
            estimated_cost_bps: dec!(10),
            factor_score_bps: dec!(18),
            edge_estimate: None,
            notional_usd: dec!(2000),
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDC".into(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    quantity: dec!(1.0),
                    expected_price: dec!(2000),
                    client_order_id: None,
                    reduce_only: false,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Okx,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    quantity: dec!(1.0),
                    expected_price: dec!(2006),
                    client_order_id: None,
                    reduce_only: false,
                },
            ],
            detected_at_ms: now_ms,
            intent_kind: crate::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        attach_test_live_calibrated_edge(&mut opp, now_ms, dec!(18));
        opp
    }

    #[test]
    fn live_mode_enforces_real_leverage_margin_and_fails_closed_on_wide_usdc_spread() {
        let now_ms = RiskEngine::now_ms();
        let sys = SystemConfig::default();
        let risk = RiskEngine::new(sys.risk.clone(), ExecutionMode::Live);
        let store = MarketStore::new();
        store.update_book(make_book(
            ExchangeId::Binance,
            "ETH/USDC",
            InstrumentType::Spot,
            dec!(1999.5),
            dec!(2000.0),
            now_ms,
        ));
        store.update_book(make_book(
            ExchangeId::Okx,
            "ETH/USDT",
            InstrumentType::Perp,
            dec!(2006.0),
            dec!(2006.5),
            now_ms,
        ));

        let pf = AccountPortfolio::new_live();
        let opp = make_usdc_spatial_opp(now_ms);

        // 1. 缺失 USDC/USDT 锚定盘口时涉及 USDC 的交易必须 Fail-Closed
        assert!(matches!(
            risk.validate_opportunity(&opp, &store, &pf, now_ms),
            Err(RiskRejectionReason::StablecoinDepegDetected { .. })
        ));

        // 2. 点差 > 120 bps 的病态 USDC/USDT 盘口 -> Fail-Closed
        store.update_book(make_book(
            ExchangeId::Binance,
            "USDC/USDT",
            InstrumentType::Spot,
            dec!(0.9850),
            dec!(1.0050),
            now_ms,
        ));
        assert!(matches!(
            risk.validate_opportunity(&opp, &store, &pf, now_ms),
            Err(RiskRejectionReason::StablecoinDepegDetected { .. })
        ));

        // 3. 修复 USDC/USDT 锚定盘口，但默认保守 1x 杠杆下 $1,000 USDT 不足以开 $2,006 Perp（彻底废除硬编码 0.25 4x！）
        store.update_book(make_book(
            ExchangeId::Binance,
            "USDC/USDT",
            InstrumentType::Spot,
            dec!(0.9999),
            dec!(1.0001),
            now_ms,
        ));
        pf.replace_exchange_spot_balances(
            ExchangeId::Binance,
            HashMap::from([("USDC".to_string(), dec!(2500))]),
        );
        pf.replace_exchange_spot_balances(
            ExchangeId::Okx,
            HashMap::from([("USDT".to_string(), dec!(1000))]),
        );
        assert!(matches!(
            risk.validate_opportunity(&opp, &store, &pf, now_ms),
            Err(RiskRejectionReason::InsufficientBalance { .. })
        ));

        // 4. 当租约显式配置 target_leverage = 4x 时，$2,006 / 4 = $501.5 <= $1,000 放行；或 1x 下补足 $2,500 放行
        assert!(risk
            .validate_opportunity_with_context(
                &opp,
                &store,
                &pf,
                &LeaseRiskValidationContext {
                    target_leverage: Some(dec!(4)),
                    ..Default::default()
                },
                now_ms
            )
            .is_ok());
    }

    /// 验证：
    /// 1) `reset_circuit_breaker()` 绝不清空 24h 滚动亏损账本 `daily_pnl_events`；
    /// 2) Hyperliquid Perp 严格只认 USDC 保证金，绝不把现货 USDT 混算为合约保证金；
    /// 3) 子账户 401 鉴权失败与 6s+ 未知单对账 RAII 互斥锁严格隔离，且新开仓限频耗尽时逃生配额始终畅通！
    #[test]
    fn rolling_24h_pnl_preserved_on_reset_hl_usdc_strict_and_subaccount_raii_escape_quota() {
        let now_ms = RiskEngine::now_ms() - 12_000;
        let mut sys = SystemConfig::default();
        sys.risk.max_daily_drawdown_usd = dec!(100);
        sys.risk.cooldown_ms_per_route = 0;
        let risk = RiskEngine::new(sys.risk.clone(), ExecutionMode::Live);
        let store = MarketStore::new();
        for ex in [ExchangeId::Binance, ExchangeId::Okx, ExchangeId::Hyperliquid] {
            store.update_book(make_book(
                ex,
                "ETH/USDT",
                InstrumentType::Perp,
                dec!(2000.0),
                dec!(2001.0),
                now_ms,
            ));
        }
        store.update_book(make_book(
            ExchangeId::Binance,
            "USDC/USDT",
            InstrumentType::Spot,
            dec!(1.0000),
            dec!(1.0001),
            now_ms,
        ));

        // 1. 记录 $110 真实已实现亏损触发日内回撤熔断；复位熔断开关后，24h 滚动亏损仍为 $110，必须继续阻断新单！
        risk.record_realized_pnl(dec!(-110), now_ms);
        assert!(risk.is_circuit_breaker_active());
        risk.reset_circuit_breaker();
        assert!(!risk.is_circuit_breaker_active());
        assert_eq!(risk.observed_daily_drawdown_usd(now_ms + 1_000), dec!(110));

        // 2. Hyperliquid Perp 仅有 $50,000 USDT 但 $0 USDC -> 必须拒单！
        let risk2 = RiskEngine::new(SystemConfig::default().risk, ExecutionMode::Live);
        let pf = AccountPortfolio::new_live();
        pf.replace_account_spot_balances(
            "hl-sub-1",
            ExchangeId::Hyperliquid,
            HashMap::from([("USDT".to_string(), dec!(50000))]),
        );
        pf.replace_account_spot_balances(
            "bn-sub-1",
            ExchangeId::Binance,
            HashMap::from([("USDT".to_string(), dec!(50000))]),
        );
        let mut hl_opp = ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: uuid::Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::PerpSpatialTaker,
            route_key: "perp_spatial:ETH/USDT:binance:hyperliquid".into(),
            summary: "ETH Perp".into(),
            raw_spread_bps: dec!(25),
            estimated_cost_bps: dec!(10),
            factor_score_bps: dec!(15),
            edge_estimate: None,
            notional_usd: dec!(2000),
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    quantity: dec!(1.0),
                    expected_price: dec!(2001),
                    client_order_id: None,
                    reduce_only: false,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Hyperliquid,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    quantity: dec!(1.0),
                    expected_price: dec!(2006),
                    client_order_id: None,
                    reduce_only: false,
                },
            ],
            detected_at_ms: now_ms,
            intent_kind: crate::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        attach_test_live_calibrated_edge(&mut hl_opp, now_ms, dec!(15));
        let scoped1 = HashMap::from([
            (ExchangeId::Binance, "bn-sub-1".to_string()),
            (ExchangeId::Hyperliquid, "hl-sub-1".to_string()),
        ]);
        assert!(
            matches!(
                risk2.validate_opportunity_for_accounts(&hl_opp, &store, &pf, Some(&scoped1), now_ms),
                Err(RiskRejectionReason::InsufficientBalance { .. })
            ),
            "Hyperliquid Perp MUST reject when account holds USDT instead of USDC"
        );

        // 水合真实 Perp USDC 保证金后通过，且双永续必须原子预扣 2x = $4,000 永续在途敞口！
        pf.replace_account_perp_collateral("hl-sub-1", ExchangeId::Hyperliquid, dec!(5000));
        pf.replace_account_perp_collateral("bn-sub-1", ExchangeId::Binance, dec!(5000));
        let (risk_guard, pf_guard) = risk2
            .validate_and_reserve_opportunity_with_context(
                &hl_opp,
                &store,
                &pf,
                LeaseRiskValidationContext {
                    instance_id: Some("inst-dual-perp"),
                    allocated_capital_usd: dec!(10000),
                    current_instance_exposure_usd: Decimal::ZERO,
                    target_leverage: Some(dec!(2)),
                    scoped_accounts: Some(&scoped1),
                },
                now_ms,
            )
            .expect("atomic validate_and_reserve must succeed");
        assert_eq!(pf.inflight_total_perp_exposure_usd(), dec!(4000));

        // 3. 模拟长达 12 秒（超过旧版 6s 过早解锁阈值！）的 Ambiguous 对账期间：RAII 守卫未释放前同子账户必须持续保持互斥锁！
        let t_12s = now_ms + 12_000;
        for ex in [ExchangeId::Binance, ExchangeId::Hyperliquid] {
            store.update_book(make_book(
                ex,
                "ETH/USDT",
                InstrumentType::Perp,
                dec!(2000.0),
                dec!(2001.0),
                t_12s,
            ));
        }
        store.update_book(make_book(
            ExchangeId::Binance,
            "USDC/USDT",
            InstrumentType::Spot,
            dec!(1.0000),
            dec!(1.0001),
            t_12s,
        ));
        let mut hl_opp_dup = hl_opp.clone();
        hl_opp_dup.route_key = "perp_spatial:ETH/USDT:binance:hyperliquid:dup".into();
        assert!(matches!(
            risk2.validate_opportunity_for_accounts(&hl_opp_dup, &store, &pf, Some(&scoped1), t_12s),
            Err(RiskRejectionReason::ExchangeAntiBanShield { ref rule, .. }) if rule == "inflight_symbol_mutex"
        ));

        // 4. 子账户 bn-sub-bad 发生 401 鉴权报错，绝不封杀兄弟子账户 bn-sub-good；且逃生通道始终可用！
        risk2.record_account_auth_failure(Some("bn-sub-bad"), ExchangeId::Binance, "HTTP 401 Unauthorized");
        assert!(risk2.is_subaccount_cooled_down("bn-sub-bad", ExchangeId::Binance, t_12s));
        assert!(!risk2.is_subaccount_cooled_down("bn-sub-1", ExchangeId::Binance, t_12s));
        assert!(risk2
            .check_and_consume_escape_quota(Some("bn-sub-bad"), ExchangeId::Binance, "ETH/USDT", t_12s)
            .is_ok());

        drop(risk_guard);
        drop(pf_guard);
        assert_eq!(pf.inflight_total_perp_exposure_usd(), Decimal::ZERO);
    }

    /// 回归验证：当 `FDUSD/USDT` 报价正常（如 `0.9978`，偏离 22bps <= 35bps）但横盘静默超过 12s（甚至超过 120s）时，
    /// 不涉及 `FDUSD` 的常规 `USDT`/`USDC` 交易绝不能被误拦截；而真实涉及 `FDUSD` 的过期交易或真实 `>35bps` 脱锚必须严格 Fail-Closed。
    #[test]
    fn quiet_fdusd_book_does_not_false_block_non_fdusd_trades_while_real_depeg_fails_closed() {
        let risk = RiskEngine::new(SystemConfig::default().risk, ExecutionMode::Live);
        let store = MarketStore::new();
        let pf = AccountPortfolio::new_live();
        let now_ms = Utc::now().timestamp_millis();

        for ex in [ExchangeId::Binance, ExchangeId::Okx] {
            pf.replace_exchange_spot_balances(
                ex,
                HashMap::from([("USDT".to_string(), dec!(10000))]),
            );
        }
        store.update_book(make_book(
            ExchangeId::Binance,
            "USDC/USDT",
            InstrumentType::Spot,
            dec!(1.0005),
            dec!(1.0007),
            now_ms - 30_000,
        ));
        // FDUSD/USDT 在 0.9978 窄幅横盘静默了 180 秒（超过 120s 汇率窗口，但报价与点差均健康）
        store.update_book(make_book(
            ExchangeId::Binance,
            "FDUSD/USDT",
            InstrumentType::Spot,
            dec!(0.9977),
            dec!(0.9979),
            now_ms - 180_000,
        ));
        store.update_book(make_book(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            dec!(150.00),
            dec!(150.05),
            now_ms,
        ));
        store.update_book(make_book(
            ExchangeId::Okx,
            "SOL/USDT",
            InstrumentType::Perp,
            dec!(150.40),
            dec!(150.45),
            now_ms,
        ));

        let mut non_fdusd_opp = ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: uuid::Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::PerpSpatialTaker,
            route_key: "perp_spatial:SOL/USDT:binance:okx".into(),
            summary: "SOL Dual Perp".into(),
            raw_spread_bps: dec!(23.3),
            estimated_cost_bps: dec!(10.0),
            factor_score_bps: dec!(13.3),
            edge_estimate: None,
            notional_usd: dec!(150.05),
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "SOL/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: dec!(150.05),
                    quantity: dec!(1.0),
                    client_order_id: None,
                    reduce_only: false,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Okx,
                    symbol: "SOL/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: dec!(150.40),
                    quantity: dec!(1.0),
                    client_order_id: None,
                    reduce_only: false,
                },
            ],
            detected_at_ms: now_ms,
            intent_kind: crate::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        attach_test_live_calibrated_edge(&mut non_fdusd_opp, now_ms, dec!(13.3));
        assert!(
            risk.validate_opportunity(&non_fdusd_opp, &store, &pf, now_ms)
                .is_ok(),
            "Non-FDUSD SOL/USDT trade must NOT be false-blocked by quiet 0.9978 FDUSD/USDT book"
        );

        // 涉及 FDUSD 的交易在 FDUSD/USDT 超过 120s 未刷新时必须严格 Fail-Closed
        let mut fdusd_opp = non_fdusd_opp.clone();
        fdusd_opp.route_key = "spatial:SOL/FDUSD:binance:okx".into();
        fdusd_opp.legs[0].symbol = "SOL/FDUSD".into();
        store.update_book(make_book(
            ExchangeId::Binance,
            "SOL/FDUSD",
            InstrumentType::Perp,
            dec!(150.00),
            dec!(150.05),
            now_ms,
        ));
        assert!(matches!(
            risk.validate_opportunity(&fdusd_opp, &store, &pf, now_ms),
            Err(RiskRejectionReason::StablecoinDepegDetected { ref pair, .. }) if pair == "FDUSD/USDT"
        ));

        // 新鲜 FDUSD/USDT 处于日常 36 bps 折价（0.9964）时：不涉及 FDUSD 的纯 USDT/USDC 交易正常放行且全局健康度为 true；
        // 但直接涉及 FDUSD 的交易腿仍按 35 bps 严守 Fail-Closed 拦截！
        risk.clear_cooldown();
        store.update_book(make_book(
            ExchangeId::Binance,
            "FDUSD/USDT",
            InstrumentType::Spot,
            dec!(0.9963),
            dec!(0.9965),
            now_ms,
        ));
        assert!(
            risk.validate_opportunity(&non_fdusd_opp, &store, &pf, now_ms)
                .is_ok(),
            "Non-FDUSD USDT/USDC trade must NOT be false-blocked by routine 36bps FDUSD discount"
        );
        assert!(
            risk.status_snapshot_with_store(Some(&store))
                .stablecoin_peg_healthy,
            "Global health snapshot must stay healthy during routine 36bps FDUSD drift when USDC is pegged"
        );
        assert!(matches!(
            risk.validate_opportunity(&fdusd_opp, &store, &pf, now_ms),
            Err(RiskRejectionReason::StablecoinDepegDetected { ref pair, .. }) if pair == "FDUSD/USDT"
        ));

        // 当 FDUSD/USDT 真实跌破 55bps 系统性脱锚阈值（如 0.9940 = 60bps）时，必须触发全局黑天鹅脱锚护盾拦截一切新开仓
        risk.clear_cooldown();
        store.update_book(make_book(
            ExchangeId::Binance,
            "FDUSD/USDT",
            InstrumentType::Spot,
            dec!(0.9939),
            dec!(0.9941),
            now_ms,
        ));
        assert!(matches!(
            risk.validate_opportunity(&non_fdusd_opp, &store, &pf, now_ms),
            Err(RiskRejectionReason::StablecoinDepegDetected { ref pair, .. }) if pair == "FDUSD/USDT"
        ));
        assert!(
            !risk
                .status_snapshot_with_store(Some(&store))
                .stablecoin_peg_healthy
        );
    }

    /// 验证 `RiskEngine` 24h 增量损益滑窗：10,000 笔损益高频滑入滑出过程中，增量维护的 `rolling_24h_pnl_usd` 与活跃窗口全量精确求和 100% 零误差，且峰值回撤精确吻合。
    #[test]
    fn rolling_24h_pnl_o1_window_matches_exact_full_sum_across_10000_events_with_zero_drift() {
        let mut sys = SystemConfig::default();
        sys.risk.max_daily_drawdown_usd = dec!(10_000_000);
        let risk = RiskEngine::new(sys.risk, ExecutionMode::Paper);

        let base_ts: i64 = 1_760_000_000_000;
        let step_ms: i64 = 30_000; // 每 30 秒 1 笔 -> 24h 窗口容纳 2,880 笔，10,000 笔完整跨越 ~3.5 个 24h 周期
        let mut reference_window: VecDeque<(i64, Decimal)> = VecDeque::new();
        let mut rng_state: u64 = 0x5EED_CAFE_1234_5678;

        for idx in 0..10_000u64 {
            rng_state = rng_state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let raw_cents = ((rng_state >> 32) as i64 % 500_001) - 245_000; // [-24.5000, +25.5000] USD
            let pnl = Decimal::new(raw_cents, 4);
            let ts = base_ts + (idx as i64) * step_ms;

            risk.record_realized_pnl(pnl, ts);
            reference_window.push_back((ts, pnl));
            while reference_window
                .front()
                .is_some_and(|&(old_ts, _)| ts.saturating_sub(old_ts) > DAILY_DRAWDOWN_WINDOW_MS)
            {
                reference_window.pop_front();
            }

            if idx % 97 == 0 || idx == 9_999 {
                let exact_sum: Decimal = reference_window.iter().map(|&(_, v)| v).sum();
                let o1_sum = risk.rolling_24h_pnl_usd(ts);
                assert_eq!(
                    o1_sum, exact_sum,
                    "24h O(1) rolling PnL drifted at step {idx}: o1={o1_sum} vs exact={exact_sum}"
                );

                // 核验 O(1) 单调最大队列计算的当前 24h 峰值回撤与全量前缀扫描 100% 一致
                let mut cum = Decimal::ZERO;
                let mut peak = Decimal::ZERO;
                for &(_, d) in &reference_window {
                    cum += d;
                    if cum > peak {
                        peak = cum;
                    }
                }
                let exact_current_dd = (peak - cum).max(Decimal::ZERO);
                assert_eq!(risk.observed_daily_drawdown_usd(ts), exact_current_dd);
            }
        }

        // 再向前推进超过 24 小时，确认全部 10,000 笔事件滑出窗口后精确归零（零残留残差！）
        let after_all_expired = base_ts + 10_000 * step_ms + DAILY_DRAWDOWN_WINDOW_MS + 1;
        assert_eq!(risk.rolling_24h_pnl_usd(after_all_expired), Decimal::ZERO);
        assert_eq!(
            risk.observed_daily_drawdown_usd(after_all_expired),
            Decimal::ZERO
        );
    }

    /// 验证 `Ambiguous` 未知态订单跨周期在途预扣托管：执行函数返回后子账户保证金与在途互斥绝不提前释放，直至全未知腿确认终态才精准解冻。
    #[test]
    fn ambiguous_order_escrow_retains_subaccount_reservation_until_all_legs_resolve_terminal() {
        let now_ms = RiskEngine::now_ms();
        let risk = RiskEngine::new(SystemConfig::default().risk, ExecutionMode::Live);
        let store = MarketStore::new();
        for ex in [ExchangeId::Binance, ExchangeId::Okx] {
            store.update_book(make_book(
                ex,
                "ETH/USDT",
                InstrumentType::Perp,
                dec!(2000),
                dec!(2001),
                now_ms,
            ));
        }
        store.update_book(make_book(
            ExchangeId::Binance,
            "USDC/USDT",
            InstrumentType::Spot,
            dec!(1.0),
            dec!(1.0001),
            now_ms,
        ));

        let pf = AccountPortfolio::new_live();
        pf.replace_account_perp_collateral("bn-escrow-1", ExchangeId::Binance, dec!(3000));
        pf.replace_account_perp_collateral("okx-escrow-1", ExchangeId::Okx, dec!(3000));
        let scoped = HashMap::from([
            (ExchangeId::Binance, "bn-escrow-1".to_string()),
            (ExchangeId::Okx, "okx-escrow-1".to_string()),
        ]);

        let mut opp = ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: uuid::Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::PerpSpatialTaker,
            route_key: "perp_spatial:ETH/USDT:binance:okx".into(),
            summary: "ETH Perp".into(),
            raw_spread_bps: dec!(25),
            estimated_cost_bps: dec!(10),
            factor_score_bps: dec!(15),
            edge_estimate: None,
            notional_usd: dec!(2000),
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    quantity: dec!(1.0),
                    expected_price: dec!(2000),
                    client_order_id: Some("coid-ambig-0".into()),
                    reduce_only: false,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Okx,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    quantity: dec!(1.0),
                    expected_price: dec!(2005),
                    client_order_id: Some("coid-ambig-1".into()),
                    reduce_only: false,
                },
            ],
            detected_at_ms: now_ms,
            intent_kind: crate::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        attach_test_live_calibrated_edge(&mut opp, now_ms, dec!(15));

        {
            let (risk_guard, pf_guard) = risk
                .validate_and_reserve_opportunity_with_context(
                    &opp,
                    &store,
                    &pf,
                    LeaseRiskValidationContext {
                        instance_id: Some("inst-escrow"),
                        allocated_capital_usd: dec!(10000),
                        current_instance_exposure_usd: Decimal::ZERO,
                        target_leverage: Some(dec!(2)),
                        scoped_accounts: Some(&scoped),
                    },
                    now_ms,
                )
                .unwrap();

            // 模拟异步执行栈退出前检测到两腿或单腿 Ambiguous，移交 RiskEngine 跨周期托管
            risk.escrow_ambiguous_reservation(
                opp.id.to_string(),
                vec!["coid-ambig-0".into(), "coid-ambig-1".into()],
                Some("inst-escrow".into()),
                risk_guard,
                pf_guard,
                now_ms,
            );
        }

        // 执行栈已退出，但托管机制必须继续锁死子账户初始保证金（$1000 / 腿）与 $4000 双永续毛敞口！
        assert_eq!(risk.escrowed_ambiguous_count(), 1);
        assert!(risk.has_escrowed_client_order("coid-ambig-0"));
        assert_eq!(pf.inflight_total_perp_exposure_usd(), dec!(4000));
        assert_eq!(
            pf.available_perp_collateral_for_account("bn-escrow-1", ExchangeId::Binance, "USDT"),
            dec!(2000)
        );

        // 仅第 1 条未知腿终态确认时，因第 2 条腿仍未知，托管冻结不可提前释放
        assert!(!risk.resolve_ambiguous_client_order("coid-ambig-0"));
        assert_eq!(pf.inflight_total_perp_exposure_usd(), dec!(4000));

        // 第 2 条未知腿也确认终态后，整笔在途预扣精确释放归零！
        assert!(risk.resolve_ambiguous_client_order("coid-ambig-1"));
        assert_eq!(risk.escrowed_ambiguous_count(), 0);
        assert_eq!(pf.inflight_total_perp_exposure_usd(), Decimal::ZERO);
        assert_eq!(
            pf.available_perp_collateral_for_account("bn-escrow-1", ExchangeId::Binance, "USDT"),
            dec!(3000)
        );
    }
}
