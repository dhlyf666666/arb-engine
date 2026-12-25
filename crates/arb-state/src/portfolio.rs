use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::config::PaperConfig;
use crate::market::store::MarketStore;
use crate::types::{split_symbol, ExchangeId, InstrumentType, Side};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeWalletView {
    pub exchange: ExchangeId,
    pub spot_balances: HashMap<String, Decimal>,
    pub perp_positions: HashMap<String, Decimal>,
    pub estimated_equity_usd: Decimal,
}

/// 子账户级一等公民资产与合约头寸视图（按 `account_id` 独立隔离核算，杜绝多子账户余额混同）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubAccountWalletView {
    pub account_id: String,
    pub exchange: ExchangeId,
    pub spot_balances: HashMap<String, Decimal>,
    pub perp_positions: HashMap<String, Decimal>,
    pub estimated_equity_usd: Decimal,
}

/// 单合约持仓均价与已占用初始保证金状态（满足开平仓保证金冻结、释放与复式记账损益守恒）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct PerpPositionMarginState {
    signed_qty: Decimal,
    avg_entry_price: Decimal,
    used_margin_usd: Decimal,
}

/// 对账水合层传入的单合约带权威开仓均价与已占用保证金明细。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HydratedPerpPositionDetail {
    pub signed_qty: Decimal,
    pub entry_price: Option<Decimal>,
    pub used_margin_usd: Option<Decimal>,
}

/// 单腿资源与三维集中度预扣需求描述（随 `InflightExposureReservationSpec` 原子校验并冻结）。
#[derive(Debug, Clone)]
pub struct InflightLegResourceDemand {
    pub account_id: String,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub side: Side,
    /// 现货需冻结的资产币种与数量（买单冻结计价币含滑点费率缓冲，卖单冻结基础币）。
    pub spot_freeze: Option<(String, Decimal)>,
    /// 永续新开仓需冻结的结算稳定币与初始保证金（USD/结算币）。
    pub perp_margin_freeze: Option<(String, Decimal)>,
    /// 该腿新增毛敞口（USD），用于单币、单所及 `(venue, symbol, strategy)` 三维集中度预扣。
    pub leg_gross_usd: Decimal,
    /// 该腿带符号方向敞口（买正卖负，USD），用于全组合净方向敞口预扣。
    pub leg_signed_directional_usd: Decimal,
}

#[derive(Debug, Clone, Default)]
struct ActiveReservationRecord {
    reservation_key: Option<String>,
    instance_id: Option<String>,
    instance_notional_usd: Decimal,
    perp_notional_usd: Decimal,
    gross_notional_usd: Decimal,
    net_directional_usd: Decimal,
    spot_freezes: Vec<((String, ExchangeId, String), Decimal)>,
    perp_margin_freezes: Vec<((String, ExchangeId, String), Decimal)>,
    symbol_gross_adds: Vec<(String, Decimal)>,
    venue_gross_adds: Vec<(ExchangeId, Decimal)>,
    conc_3d_adds: Vec<((ExchangeId, String, String), Decimal)>,
}

/// 全局唯一原子在途预扣账本（消除锁外读敞口再反推实仓的 TOCTOU 代数抵消漏洞）。
#[derive(Debug, Default)]
struct InflightReservationLedger {
    total_perp_notional_usd: Decimal,
    total_gross_notional_usd: Decimal,
    net_directional_usd: Decimal,
    by_instance_notional: HashMap<String, Decimal>,
    spot_frozen: HashMap<(String, ExchangeId, String), Decimal>,
    perp_margin_frozen: HashMap<(String, ExchangeId, String), Decimal>,
    by_symbol_gross_usd: HashMap<String, Decimal>,
    by_venue_gross_usd: HashMap<ExchangeId, Decimal>,
    by_3d_concentration_usd: HashMap<(ExchangeId, String, String), Decimal>,
    active_by_id: HashMap<u64, ActiveReservationRecord>,
    key_to_id: HashMap<String, u64>,
}

impl InflightReservationLedger {
    fn release_by_id(&mut self, reservation_id: u64) -> bool {
        let Some(rec) = self.active_by_id.remove(&reservation_id) else {
            return false;
        };
        if let Some(ref key) = rec.reservation_key {
            self.key_to_id.remove(key);
        }
        self.total_perp_notional_usd =
            (self.total_perp_notional_usd - rec.perp_notional_usd).max(Decimal::ZERO);
        self.total_gross_notional_usd =
            (self.total_gross_notional_usd - rec.gross_notional_usd).max(Decimal::ZERO);
        self.net_directional_usd -= rec.net_directional_usd;

        if let Some(ref inst_id) = rec.instance_id {
            if let Some(slot) = self.by_instance_notional.get_mut(inst_id) {
                *slot = (*slot - rec.instance_notional_usd).max(Decimal::ZERO);
                if slot.is_zero() {
                    self.by_instance_notional.remove(inst_id);
                }
            }
        }
        for (k, amt) in rec.spot_freezes {
            if let Some(slot) = self.spot_frozen.get_mut(&k) {
                *slot = (*slot - amt).max(Decimal::ZERO);
                if slot.is_zero() {
                    self.spot_frozen.remove(&k);
                }
            }
        }
        for (k, amt) in rec.perp_margin_freezes {
            if let Some(slot) = self.perp_margin_frozen.get_mut(&k) {
                *slot = (*slot - amt).max(Decimal::ZERO);
                if slot.is_zero() {
                    self.perp_margin_frozen.remove(&k);
                }
            }
        }
        for (sym, amt) in rec.symbol_gross_adds {
            if let Some(slot) = self.by_symbol_gross_usd.get_mut(&sym) {
                *slot = (*slot - amt).max(Decimal::ZERO);
                if slot.is_zero() {
                    self.by_symbol_gross_usd.remove(&sym);
                }
            }
        }
        for (ex, amt) in rec.venue_gross_adds {
            if let Some(slot) = self.by_venue_gross_usd.get_mut(&ex) {
                *slot = (*slot - amt).max(Decimal::ZERO);
                if slot.is_zero() {
                    self.by_venue_gross_usd.remove(&ex);
                }
            }
        }
        for (k3, amt) in rec.conc_3d_adds {
            if let Some(slot) = self.by_3d_concentration_usd.get_mut(&k3) {
                *slot = (*slot - amt).max(Decimal::ZERO);
                if slot.is_zero() {
                    self.by_3d_concentration_usd.remove(&k3);
                }
            }
        }
        true
    }
}

/// 同子账户永续合约动态活跃槽位锁类型别名。
type PerpSlotKey = (String, ExchangeId, String);
type PerpActiveSlotMap = Arc<Mutex<HashMap<PerpSlotKey, ActivePerpSlot>>>;

/// 内存态账户余额与实时仓位账本，按交易所与子账户严格隔离。
#[derive(Clone)]
pub struct AccountPortfolio {
    inner: Arc<RwLock<PortfolioInner>>,
    /// 子账户级细粒度现货余额表：`(account_id, exchange, asset) -> qty`
    subaccount_spot: Arc<DashMap<(String, ExchangeId, String), Decimal>>,
    /// 子账户级细粒度永续净持仓表：`(account_id, exchange, symbol) -> signed_qty`
    subaccount_perp: Arc<DashMap<(String, ExchangeId, String), Decimal>>,
    /// 子账户级独立永续合约可用保证金（USD 折算）：`(account_id, exchange) -> available_collateral_usd`
    subaccount_perp_collateral: Arc<DashMap<(String, ExchangeId), Decimal>>,
    /// 子账户级每合约均价与已占用初始保证金表：`(account_id, exchange, symbol) -> PerpPositionMarginState`
    subaccount_perp_margin: Arc<DashMap<(String, ExchangeId, String), PerpPositionMarginState>>,
    /// 已注册或已水合的子账户集合：确保 `$0` 空子账户或未水合子账户绝不向上穿透盗用全交易所共享总资金池（Fail-Closed）。
    hydrated_subaccounts: Arc<DashMap<(String, ExchangeId), bool>>,
    /// 实盘模式标记：开启后若交易所级共享池尚未经真实对账水合，一律按 `0` 处理，严禁读取 `PaperConfig` 仿真假钱。
    live_mode_strict: Arc<AtomicBool>,
    hydrated_exchanges: Arc<DashMap<ExchangeId, bool>>,
    /// 同子账户永续合约动态活跃槽位锁：`(account_norm, exchange, symbol_upper) -> ActivePerpSlot`（空仓时多策略共享竞争，在途或持仓期单策略独占）
    perp_active_slots: PerpActiveSlotMap,
    /// 单调递增在途预扣流水号生成器。
    next_reservation_id: Arc<AtomicU64>,
    /// 统一原子在途敞口、三维集中度、子账户现货余额与永续保证金预扣账本。
    reservation_ledger: Arc<Mutex<InflightReservationLedger>>,
    /// 可选挂载的实时行情库引用，用于在非 USD 计价币成交扣费未显式提供汇率时做因果折算（缺失时严格 Fail-Closed）。
    market_store: Arc<RwLock<Option<MarketStore>>>,
}

/// 同子账户同永续币对动态活跃槽位状态（同一时刻最多由单一策略持有在途开仓或未平仓位）。
#[derive(Debug, Clone)]
pub struct ActivePerpSlot {
    pub owner_instance_id: String,
    pub inflight_entries: usize,
    pub has_open_position: bool,
}

/// 动态永续开仓槽位 RAII 守卫：在途期间锁定槽位，析构时自动递减 `inflight_entries`；仅当无在途且未标记开仓时释放槽位。
pub struct PerpSlotEntryGuard {
    portfolio: AccountPortfolio,
    slot_keys: Vec<(String, ExchangeId, String)>,
    owner_instance_id: String,
}

impl std::fmt::Debug for PerpSlotEntryGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PerpSlotEntryGuard")
            .field("owner_instance_id", &self.owner_instance_id)
            .field("slot_keys", &self.slot_keys)
            .finish()
    }
}

impl Drop for PerpSlotEntryGuard {
    fn drop(&mut self) {
        if self.slot_keys.is_empty() {
            return;
        }
        let mut slots = self.portfolio.perp_active_slots.lock();
        for key in &self.slot_keys {
            let should_remove = if let Some(slot) = slots.get_mut(key) {
                if slot.owner_instance_id == self.owner_instance_id {
                    slot.inflight_entries = slot.inflight_entries.saturating_sub(1);
                    slot.inflight_entries == 0 && !slot.has_open_position
                } else {
                    false
                }
            } else {
                false
            };
            if should_remove {
                slots.remove(key);
            }
        }
    }
}

/// 策略、全局毛敞口、三维集中度与子账户余额/保证金未决在途预扣 RAII 守卫：支持按单号幂等提前释放，析构时自动归还未释放额度。
pub struct PortfolioInflightReservationGuard {
    portfolio: AccountPortfolio,
    reservation_id: u64,
    released: bool,
}

impl PortfolioInflightReservationGuard {
    /// 返回本次原子预扣分配的唯一流水号（零在途退场单返回 `0`）。
    pub fn reservation_id(&self) -> u64 {
        self.reservation_id
    }

    /// 在成交入账或终态撤单确认时刻幂等显式释放本次预扣冻结额度。
    pub fn release(&mut self) -> bool {
        if self.released || self.reservation_id == 0 {
            self.released = true;
            return false;
        }
        self.released = true;
        self.portfolio
            .reservation_ledger
            .lock()
            .release_by_id(self.reservation_id)
    }
}

impl Drop for PortfolioInflightReservationGuard {
    fn drop(&mut self) {
        if !self.released && self.reservation_id != 0 {
            self.portfolio
                .reservation_ledger
                .lock()
                .release_by_id(self.reservation_id);
            self.released = true;
        }
    }
}

struct PortfolioInner {
    spot_balances: HashMap<(ExchangeId, String), Decimal>,
    /// Paper 沙箱初始工作底仓基线（仅用于区分模拟预设底仓与真实成交敞口；实盘或已水合交易所恒为空）。
    paper_baseline_spot: HashMap<(ExchangeId, String), Decimal>,
    /// 风控毛敞口权威聚合表：按各子账户绝对持仓之和 `sum(|subaccount_pos_qty|)` 聚合，严禁同所多子账户多空正负抵消归零！
    perp_gross_positions: HashMap<(ExchangeId, String), Decimal>,
    /// 宏观净方向敞口表：`sum(subaccount_signed_qty)`，与风控毛敞口 `perp_gross_positions` 物理隔离命名。
    perp_net_delta_positions: HashMap<(ExchangeId, String), Decimal>,
    /// 未拆分单账户模式下的每合约均价与已占用保证金账本。
    venue_perp_margin: HashMap<(ExchangeId, String), PerpPositionMarginState>,
}

/// 最坏在途敞口、三维集中度与子账户资金/保证金原子预扣请求上下文（物理移除外部预读 `current_total_perp_exposure_usd`，由内部锁直接核对权威 `confirmed_gross_exposure`）。
#[derive(Debug, Clone, Default)]
pub struct InflightExposureReservationSpec<'a> {
    /// 可选幂等预扣单号（如机会 ID / 客户端订单号），防止同一意图重复冻结，并支持终态按单号精确释放。
    pub reservation_key: Option<&'a str>,
    pub instance_id: Option<&'a str>,
    /// 三维集中度 `(venue, symbol, strategy)` 的策略维度键（缺省回退 `instance_id`）。
    pub strategy_key: Option<&'a str>,
    pub allocated_capital_usd: Decimal,
    pub current_instance_exposure_usd: Decimal,
    pub order_notional_usd: Decimal,
    pub perp_notional_usd: Decimal,
    pub max_total_perp_exposure_usd: Option<Decimal>,
    pub max_single_symbol_exposure_usd: Option<Decimal>,
    pub max_single_venue_exposure_usd: Option<Decimal>,
    pub max_venue_symbol_strategy_exposure_usd: Option<Decimal>,
    pub max_net_directional_exposure_usd: Option<Decimal>,
    pub leg_demands: Vec<InflightLegResourceDemand>,
}

impl AccountPortfolio {
    pub fn new_paper(paper_cfg: &PaperConfig, enabled_exchanges: &[ExchangeId]) -> Self {
        let portfolio = Self {
            inner: Arc::new(RwLock::new(PortfolioInner {
                spot_balances: HashMap::new(),
                paper_baseline_spot: HashMap::new(),
                perp_gross_positions: HashMap::new(),
                perp_net_delta_positions: HashMap::new(),
                venue_perp_margin: HashMap::new(),
            })),
            subaccount_spot: Arc::new(DashMap::new()),
            subaccount_perp: Arc::new(DashMap::new()),
            subaccount_perp_collateral: Arc::new(DashMap::new()),
            subaccount_perp_margin: Arc::new(DashMap::new()),
            hydrated_subaccounts: Arc::new(DashMap::new()),
            live_mode_strict: Arc::new(AtomicBool::new(false)),
            hydrated_exchanges: Arc::new(DashMap::new()),
            perp_active_slots: Arc::new(Mutex::new(HashMap::new())),
            next_reservation_id: Arc::new(AtomicU64::new(1)),
            reservation_ledger: Arc::new(Mutex::new(InflightReservationLedger::default())),
            market_store: Arc::new(RwLock::new(None)),
        };
        portfolio.reset_to_paper_config(paper_cfg, enabled_exchanges);
        portfolio
    }

    /// 挂载实时 `MarketStore` 句柄，供非 USD 计价现货/合约成交按因果实时盘口折算计价币手续费。
    pub fn attach_market_store(&self, store: MarketStore) {
        *self.market_store.write() = Some(store);
    }

    /// 链式挂载实时 `MarketStore` 句柄。
    pub fn with_market_store(self, store: MarketStore) -> Self {
        self.attach_market_store(store);
        self
    }

    /// 返回指定交易所与合约标的的真实永续结算稳定币（Hyperliquid L1 恒为 `"USDC"`，其余交易所按合约真实计价币种解析，严禁硬编码 `"USDT"`）。
    pub fn perp_settlement_asset(exchange: ExchangeId, symbol: &str) -> String {
        if exchange == ExchangeId::Hyperliquid {
            return "USDC".to_string();
        }
        split_symbol(symbol)
            .map(|(_, quote)| quote.trim().to_ascii_uppercase())
            .filter(|q| !q.is_empty())
            .unwrap_or_else(|| "USDT".to_string())
    }

    /// 构造严格实盘模式的初始全零资产账本：未经真实对账水合前所有账户与交易所余额恒为 `0`（Fail-Closed）。
    pub fn new_live() -> Self {
        let pf = Self::new_paper(&PaperConfig::zero(), &[]);
        pf.set_live_mode_strict(true);
        pf
    }

    /// 切换实盘严格水合隔离模式：切入 `true` 时若某交易所尚未经实盘对账水合，立即清空其内存模拟余额。
    pub fn set_live_mode_strict(&self, strict_live: bool) {
        let prev = self.live_mode_strict.swap(strict_live, Ordering::SeqCst);
        if strict_live && !prev {
            let mut guard = self.inner.write();
            guard.paper_baseline_spot.clear();
            guard
                .spot_balances
                .retain(|(ex, _), _| self.hydrated_exchanges.contains_key(ex));
        }
    }

    pub fn is_live_mode_strict(&self) -> bool {
        self.live_mode_strict.load(Ordering::Relaxed)
    }

    /// 原子更新指定子账户的真实永续合约可用保证金（USD）。
    pub fn replace_account_perp_collateral(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        collateral_usd: Decimal,
    ) {
        let acc_norm = account_id.trim().to_lowercase();
        if acc_norm.is_empty() || acc_norm == "venue-default" {
            return;
        }
        self.hydrated_subaccounts
            .insert((acc_norm.clone(), exchange), true);
        self.hydrated_exchanges.insert(exchange, true);
        self.subaccount_perp_collateral
            .insert((acc_norm, exchange), collateral_usd.max(Decimal::ZERO));
    }

    /// 移除指定统一保证金（UTA / 共享现金池）子账户的独立永续保证金隔离槽位，使现货买卖与永续保证金锁定/释放 `1:1` 共享同一 `subaccount_spot` 稳定币自由现金池。
    pub fn clear_account_perp_collateral(&self, account_id: &str, exchange: ExchangeId) {
        let acc_norm = account_id.trim().to_lowercase();
        if acc_norm.is_empty() || acc_norm == "venue-default" {
            return;
        }
        self.hydrated_subaccounts
            .insert((acc_norm.clone(), exchange), true);
        self.hydrated_exchanges.insert(exchange, true);
        self.subaccount_perp_collateral.remove(&(acc_norm, exchange));
    }

    /// 当请求默认主池（`account_id` 为空或 `"venue-default"`）且目标交易所恰好仅水合了唯一主账户时，返回该唯一水合账户规范键以保持主池与单主账户账本 1:1 严格同源。
    fn sole_hydrated_subaccount_for_exchange(&self, exchange: ExchangeId) -> Option<String> {
        let mut found: Option<String> = None;
        for entry in self.hydrated_subaccounts.iter() {
            if entry.key().1 == exchange {
                if found.is_some() {
                    return None;
                }
                found = Some(entry.key().0.clone());
            }
        }
        found
    }

    /// 查询指定子账户已水合的独立永续合约可用保证金（USD）。
    pub fn perp_collateral_for_account(
        &self,
        account_id: &str,
        exchange: ExchangeId,
    ) -> Option<Decimal> {
        let acc_norm = account_id.trim().to_lowercase();
        if acc_norm.is_empty() || acc_norm == "venue-default" {
            let sole = self.sole_hydrated_subaccount_for_exchange(exchange)?;
            return self
                .subaccount_perp_collateral
                .get(&(sole, exchange))
                .map(|v| *v.value());
        }
        self.subaccount_perp_collateral
            .get(&(acc_norm, exchange))
            .map(|v| *v.value())
    }

    /// 原子替换指定子账户（`account_id`）的真实现货余额快照，并同步重算所属交易所聚合余额视图。
    pub fn replace_account_spot_balances(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        balances: HashMap<String, Decimal>,
    ) {
        let acc_norm = account_id.trim().to_lowercase();
        if !acc_norm.is_empty() && acc_norm != "venue-default" {
            self.hydrated_subaccounts
                .insert((acc_norm.clone(), exchange), true);
            self.hydrated_exchanges.insert(exchange, true);
        }
        self.subaccount_spot
            .retain(|(aid, ex, _), _| !(aid == &acc_norm && *ex == exchange));
        for (asset, qty) in balances {
            if qty > Decimal::ZERO {
                self.subaccount_spot.insert(
                    (acc_norm.clone(), exchange, asset.trim().to_uppercase()),
                    qty,
                );
            }
        }
        self.recompute_exchange_spot_aggregate(exchange);
    }

    /// 原子替换指定子账户（`account_id`）的真实永续合约净头寸快照，并同步重算所属交易所聚合持仓视图：
    /// 仅移除已归零消失（或方向翻转）的 `symbol`，对继续存活的同向仓位严格保留既有 `avg_entry_price` 与按持仓比例缩放的 `used_margin_usd`。
    pub fn replace_account_perp_positions(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        signed_positions: HashMap<String, Decimal>,
    ) {
        let details = signed_positions
            .into_iter()
            .map(|(sym, qty)| {
                (
                    sym,
                    HydratedPerpPositionDetail {
                        signed_qty: qty,
                        entry_price: None,
                        used_margin_usd: None,
                    },
                )
            })
            .collect();
        self.replace_account_perp_positions_with_details(account_id, exchange, details);
    }

    /// 带权威 `entry_price` 与可选 `used_margin_usd` 原子水合指定子账户的永续合约持仓状态：
    /// - 已平仓归零或翻转方向的标的自动清理历史保证金槽位；
    /// - 同向存活标的优先更新交易所权威 `entry_price` / `used_margin_usd`，未携带时无损保留本地 `avg_entry_price` 并按新旧绝对持仓比缩放 `used_margin_usd`。
    pub fn replace_account_perp_positions_with_details(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        positions: HashMap<String, HydratedPerpPositionDetail>,
    ) {
        let acc_norm = account_id.trim().to_lowercase();
        if !acc_norm.is_empty() && acc_norm != "venue-default" {
            self.hydrated_subaccounts
                .insert((acc_norm.clone(), exchange), true);
            self.hydrated_exchanges.insert(exchange, true);
        }
        let active_syms: HashMap<String, HydratedPerpPositionDetail> = positions
            .into_iter()
            .filter(|(_, d)| d.signed_qty.abs() > dec!(0.0000001))
            .map(|(s, d)| (s.trim().to_uppercase(), d))
            .collect();

        self.subaccount_perp.retain(|(aid, ex, sym), _| {
            !(aid == &acc_norm && *ex == exchange && !active_syms.contains_key(sym))
        });
        self.subaccount_perp_margin.retain(|(aid, ex, sym), st| {
            if aid != &acc_norm || *ex != exchange {
                return true;
            }
            let Some(next) = active_syms.get(sym) else {
                return false;
            };
            st.signed_qty.is_zero()
                || (st.signed_qty > Decimal::ZERO) == (next.signed_qty > Decimal::ZERO)
        });

        for (sym_up, detail) in active_syms {
            let signed_qty = detail.signed_qty;
            let auth_entry = detail.entry_price.filter(|p| *p > Decimal::ZERO);
            let auth_margin = detail.used_margin_usd.filter(|m| *m >= Decimal::ZERO);
            self.subaccount_perp
                .insert((acc_norm.clone(), exchange, sym_up.clone()), signed_qty);
            self.subaccount_perp_margin
                .entry((acc_norm.clone(), exchange, sym_up))
                .and_modify(|st| {
                    let prev_abs = st.signed_qty.abs();
                    let next_used = if let Some(m) = auth_margin {
                        m
                    } else if prev_abs > dec!(0.0000001) {
                        st.used_margin_usd * (signed_qty.abs() / prev_abs)
                    } else {
                        st.used_margin_usd
                    };
                    st.signed_qty = signed_qty;
                    if let Some(ep) = auth_entry {
                        st.avg_entry_price = ep;
                    }
                    st.used_margin_usd = next_used;
                })
                .or_insert(PerpPositionMarginState {
                    signed_qty,
                    avg_entry_price: auth_entry.unwrap_or(Decimal::ZERO),
                    used_margin_usd: auth_margin.unwrap_or(Decimal::ZERO),
                });
        }
        self.recompute_exchange_perp_aggregate(exchange);
    }

    /// 查询指定子账户某永续合约当前记录的持仓均价（不存在或均价未初始化时返回 `None`）。
    pub fn perp_position_entry_price_for_account(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        symbol: &str,
    ) -> Option<Decimal> {
        let acc_norm = account_id.trim().to_lowercase();
        let sym_up = symbol.trim().to_uppercase();
        if acc_norm.is_empty() || acc_norm == "venue-default" {
            return self
                .inner
                .read()
                .venue_perp_margin
                .get(&(exchange, sym_up))
                .map(|st| st.avg_entry_price)
                .filter(|p| *p > Decimal::ZERO);
        }
        self.subaccount_perp_margin
            .get(&(acc_norm, exchange, sym_up))
            .map(|e| e.value().avg_entry_price)
            .filter(|p| *p > Decimal::ZERO)
    }

    /// 判断指定 `(account_id, exchange)` 是否已完成独立子账户资产水合（未水合时余额位于交易所聚合池或处于 Fail-Closed 初始态）。
    pub fn is_subaccount_hydrated(&self, account_id: &str, exchange: ExchangeId) -> bool {
        let acc_norm = account_id.trim().to_lowercase();
        if acc_norm.is_empty() || acc_norm == "venue-default" {
            return false;
        }
        self.hydrated_subaccounts.contains_key(&(acc_norm, exchange))
    }

    fn recompute_exchange_spot_aggregate(&self, exchange: ExchangeId) {
        let has_hydrated = self
            .hydrated_subaccounts
            .iter()
            .any(|e| e.key().1 == exchange);
        if !has_hydrated {
            return;
        }
        let mut agg: HashMap<String, Decimal> = HashMap::new();
        for item in self.subaccount_spot.iter() {
            let (_, ex, asset) = item.key();
            if *ex == exchange {
                *agg.entry(asset.clone()).or_insert(Decimal::ZERO) += *item.value();
            }
        }
        self.replace_exchange_spot_balances(exchange, agg);
    }

    /// 按各子账户绝对持仓之和 `sum(|subaccount_pos_qty|)` 重算风控毛敞口，并与宏观净方向敞口 `net_delta` 物理分离，杜绝同所多子账户多空对锁归零失明！
    fn recompute_exchange_perp_aggregate(&self, exchange: ExchangeId) {
        let has_hydrated = self
            .hydrated_subaccounts
            .iter()
            .any(|e| e.key().1 == exchange);
        if !has_hydrated {
            return;
        }
        let mut gross_agg: HashMap<String, Decimal> = HashMap::new();
        let mut net_delta_agg: HashMap<String, Decimal> = HashMap::new();
        let mut margin_agg: HashMap<String, (Decimal, Decimal, Decimal)> = HashMap::new();
        for item in self.subaccount_perp.iter() {
            let (aid, ex, sym) = item.key();
            if *ex == exchange {
                let signed_qty = *item.value();
                if signed_qty.abs() > dec!(0.0000001) {
                    *gross_agg.entry(sym.clone()).or_insert(Decimal::ZERO) += signed_qty.abs();
                    *net_delta_agg.entry(sym.clone()).or_insert(Decimal::ZERO) += signed_qty;
                    if let Some(mst) = self
                        .subaccount_perp_margin
                        .get(&(aid.clone(), *ex, sym.clone()))
                    {
                        let entry = margin_agg.entry(sym.clone()).or_insert((
                            Decimal::ZERO,
                            Decimal::ZERO,
                            Decimal::ZERO,
                        ));
                        entry.0 += signed_qty.abs() * mst.avg_entry_price;
                        entry.1 += signed_qty.abs();
                        entry.2 += mst.used_margin_usd.max(Decimal::ZERO);
                    }
                }
            }
        }
        let mut guard = self.inner.write();
        guard
            .perp_gross_positions
            .retain(|(ex, _), _| *ex != exchange);
        guard
            .perp_net_delta_positions
            .retain(|(ex, _), _| *ex != exchange);
        guard
            .venue_perp_margin
            .retain(|(ex, _), _| *ex != exchange);
        for (sym, gross_qty) in gross_agg {
            if gross_qty > dec!(0.0000001) {
                guard.perp_gross_positions.insert((exchange, sym), gross_qty);
            }
        }
        for (sym, net_qty) in net_delta_agg {
            if net_qty.abs() > dec!(0.0000001) {
                let (notional_sum, abs_sum, used_sum) = margin_agg
                    .get(&sym)
                    .copied()
                    .unwrap_or((Decimal::ZERO, Decimal::ZERO, Decimal::ZERO));
                let avg_ep = if abs_sum > dec!(0.0000001) {
                    notional_sum / abs_sum
                } else {
                    Decimal::ZERO
                };
                guard
                    .perp_net_delta_positions
                    .insert((exchange, sym.clone()), net_qty);
                guard.venue_perp_margin.insert(
                    (exchange, sym),
                    PerpPositionMarginState {
                        signed_qty: net_qty,
                        avg_entry_price: avg_ep,
                        used_margin_usd: used_sum,
                    },
                );
            } else if let Some((_, _, used_sum)) = margin_agg.get(&sym).copied() {
                if used_sum > Decimal::ZERO {
                    guard.venue_perp_margin.insert(
                        (exchange, sym),
                        PerpPositionMarginState {
                            signed_qty: Decimal::ZERO,
                            avg_entry_price: Decimal::ZERO,
                            used_margin_usd: used_sum,
                        },
                    );
                }
            }
        }
    }

    /// 精确查询指定子账户（`account_id`）下的已确认现货余额：
    /// 显式指定非默认子账户时严格遵守 Fail-Closed 隔离边界，未水合或余额为 0 时直接返回 `0`，绝不回退盗用全交易所共享总资金池！
    pub fn spot_balance_for_account(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        asset: &str,
    ) -> Decimal {
        let acc_norm = account_id.trim().to_lowercase();
        if acc_norm.is_empty() || acc_norm == "venue-default" {
            return self.spot_balance(exchange, asset);
        }
        let asset_up = asset.trim().to_uppercase();
        self.subaccount_spot
            .get(&(acc_norm, exchange, asset_up))
            .map(|v| *v.value())
            .unwrap_or(Decimal::ZERO)
    }

    /// 查询指定子账户当前被未决在途订单冻结的现货数量。
    pub fn inflight_spot_frozen_for_account(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        asset: &str,
    ) -> Decimal {
        let acc_norm = normalize_account_scope_key(account_id);
        let asset_up = asset.trim().to_uppercase();
        self.reservation_ledger
            .lock()
            .spot_frozen
            .get(&(acc_norm, exchange, asset_up))
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    /// 权威查询指定子账户（`account_id`）扣除未决卖单/买单在途冻结（统一现金池账户同时扣除同结算币在途永续保证金冻结）后的真实可用现货余额。
    pub fn available_spot_balance_for_account(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        asset: &str,
    ) -> Decimal {
        let confirmed = self.spot_balance_for_account(account_id, exchange, asset);
        let spot_frozen = self.inflight_spot_frozen_for_account(account_id, exchange, asset);
        let shared_perp_frozen = if self.perp_collateral_for_account(account_id, exchange).is_none()
        {
            self.inflight_perp_margin_frozen_for_account(account_id, exchange, asset)
        } else {
            Decimal::ZERO
        };
        (confirmed - spot_frozen - shared_perp_frozen).max(Decimal::ZERO)
    }

    /// 查询指定子账户当前被未决永续开仓单冻结的初始保证金金额。
    pub fn inflight_perp_margin_frozen_for_account(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        settlement_asset: &str,
    ) -> Decimal {
        let acc_norm = normalize_account_scope_key(account_id);
        let asset_up = settlement_asset.trim().to_uppercase();
        self.reservation_ledger
            .lock()
            .perp_margin_frozen
            .get(&(acc_norm, exchange, asset_up))
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    /// 查询指定子账户当前已开仓永续合约累计锁定的初始保证金（USD）。
    pub fn perp_used_margin_for_account(&self, account_id: &str, exchange: ExchangeId) -> Decimal {
        let acc_norm = account_id.trim().to_lowercase();
        if acc_norm.is_empty() || acc_norm == "venue-default" {
            return self
                .inner
                .read()
                .venue_perp_margin
                .iter()
                .filter(|((ex, _), _)| *ex == exchange)
                .map(|(_, st)| st.used_margin_usd)
                .sum();
        }
        self.subaccount_perp_margin
            .iter()
            .filter(|e| e.key().0 == acc_norm && e.key().1 == exchange)
            .map(|e| e.value().used_margin_usd)
            .sum()
    }

    fn raw_perp_margin_backing_balance(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        settlement_asset: &str,
    ) -> Decimal {
        if let Some(col) = self.perp_collateral_for_account(account_id, exchange) {
            return col;
        }
        let eff_asset = if exchange == ExchangeId::Hyperliquid {
            "USDC"
        } else {
            settlement_asset
        };
        self.spot_balance_for_account(account_id, exchange, eff_asset)
    }

    /// 权威查询指定子账户扣除未决在途永续冻结（统一现金池账户同时扣除同结算币在途现货买单冻结）后的可用永续保证金余额（Hyperliquid 永续严格锁定 `USDC`）。
    pub fn available_perp_collateral_for_account(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        settlement_asset: &str,
    ) -> Decimal {
        let eff_asset = if exchange == ExchangeId::Hyperliquid {
            "USDC"
        } else {
            settlement_asset
        };
        let confirmed = self.raw_perp_margin_backing_balance(account_id, exchange, eff_asset);
        let perp_frozen =
            self.inflight_perp_margin_frozen_for_account(account_id, exchange, eff_asset);
        let shared_spot_frozen = if self.perp_collateral_for_account(account_id, exchange).is_none()
        {
            self.inflight_spot_frozen_for_account(account_id, exchange, eff_asset)
        } else {
            Decimal::ZERO
        };
        (confirmed - perp_frozen - shared_spot_frozen).max(Decimal::ZERO)
    }

    /// 精确查询指定子账户（`account_id`）下的永续合约带符号持仓（显式子账户未水合或无仓位时严格返回 `0`，不回退主池）。
    pub fn perp_position_for_account(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        symbol: &str,
    ) -> Decimal {
        let acc_norm = account_id.trim().to_lowercase();
        if acc_norm.is_empty() || acc_norm == "venue-default" {
            return self.perp_position(exchange, symbol);
        }
        let sym_up = symbol.trim().to_uppercase();
        self.subaccount_perp
            .get(&(acc_norm, exchange, sym_up))
            .map(|e| *e.value())
            .unwrap_or(Decimal::ZERO)
    }

    /// 原子抢占一组 `(account_id, exchange, symbol)` 永续合约的动态开仓槽位：
    /// 1. 阶段 A：对已无在途且原持有者已平仓归零的旧槽位自动自愈清理；对未跟踪的既有活跃仓位（如崩溃恢复后）自动补登锁；
    /// 2. 若任意一腿正被其他策略占用（在途或持仓），零副作用返回 `Err(owner_instance_id)`；
    /// 3. 阶段 B：全部通过后原子递增 `inflight_entries` 并返回 `PerpSlotEntryGuard`。
    pub fn try_acquire_perp_entry_slots<FCheck, FDiscover>(
        &self,
        legs: &[(String, ExchangeId, String)],
        instance_id: &str,
        mut is_owner_still_open: FCheck,
        mut discover_untracked_owner: FDiscover,
    ) -> Result<PerpSlotEntryGuard, String>
    where
        FCheck: FnMut(&str, &str, ExchangeId, &str) -> bool,
        FDiscover: FnMut(&str, ExchangeId, &str) -> Option<String>,
    {
        let mut unique_keys: Vec<(String, ExchangeId, String)> = Vec::with_capacity(legs.len());
        for (acc, ex, sym) in legs {
            let acc_norm = normalize_account_scope_key(acc);
            let sym_up = sym.trim().to_uppercase();
            if sym_up.is_empty() {
                continue;
            }
            let key = (acc_norm, *ex, sym_up);
            if !unique_keys.contains(&key) {
                unique_keys.push(key);
            }
        }
        if unique_keys.is_empty() {
            return Ok(PerpSlotEntryGuard {
                portfolio: self.clone(),
                slot_keys: Vec::new(),
                owner_instance_id: instance_id.to_string(),
            });
        }

        let mut slots = self.perp_active_slots.lock();
        // 阶段 A：自愈释放已平仓旧槽位、发现未登记持仓并检查异策略冲突
        for key in &unique_keys {
            let (acc_norm, ex, sym_up) = key;
            let stale = slots.get(key).is_some_and(|slot| {
                slot.inflight_entries == 0
                    && !is_owner_still_open(&slot.owner_instance_id, acc_norm, *ex, sym_up)
            });
            if stale {
                slots.remove(key);
            }
            if !slots.contains_key(key) {
                if let Some(existing_owner) = discover_untracked_owner(acc_norm, *ex, sym_up) {
                    slots.insert(
                        key.clone(),
                        ActivePerpSlot {
                            owner_instance_id: existing_owner,
                            inflight_entries: 0,
                            has_open_position: true,
                        },
                    );
                }
            }
            if let Some(slot) = slots.get(key) {
                if slot.owner_instance_id != instance_id {
                    return Err(slot.owner_instance_id.clone());
                }
            }
        }
        // 阶段 B：全部腿无冲突后原子递增在途计数
        for key in &unique_keys {
            let entry = slots.entry(key.clone()).or_insert_with(|| ActivePerpSlot {
                owner_instance_id: instance_id.to_string(),
                inflight_entries: 0,
                has_open_position: false,
            });
            entry.inflight_entries = entry.inflight_entries.saturating_add(1);
        }
        Ok(PerpSlotEntryGuard {
            portfolio: self.clone(),
            slot_keys: unique_keys,
            owner_instance_id: instance_id.to_string(),
        })
    }

    /// 在成交写入持仓管理器后，将对应 `(account_id, exchange, symbol)` 槽位无缝升级为 `has_open_position = true`（必须在释放 `PerpSlotEntryGuard` 前调用）。
    pub fn mark_perp_slot_position_open(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        symbol: &str,
        instance_id: &str,
    ) {
        let key = (
            normalize_account_scope_key(account_id),
            exchange,
            symbol.trim().to_uppercase(),
        );
        let mut slots = self.perp_active_slots.lock();
        let entry = slots.entry(key).or_insert_with(|| ActivePerpSlot {
            owner_instance_id: instance_id.to_string(),
            inflight_entries: 0,
            has_open_position: true,
        });
        entry.owner_instance_id = instance_id.to_string();
        entry.has_open_position = true;
    }

    /// 在持仓确认平净归零后释放槽位持仓标记；若无在途开仓单则立即移除该槽位恢复公平竞争。
    pub fn release_perp_slot_position(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        symbol: &str,
        instance_id: Option<&str>,
    ) {
        let key = (
            normalize_account_scope_key(account_id),
            exchange,
            symbol.trim().to_uppercase(),
        );
        let mut slots = self.perp_active_slots.lock();
        let should_remove = if let Some(slot) = slots.get_mut(&key) {
            if instance_id.is_none_or(|id| slot.owner_instance_id == id) {
                slot.has_open_position = false;
                slot.inflight_entries == 0
            } else {
                false
            }
        } else {
            false
        };
        if should_remove {
            slots.remove(&key);
        }
    }

    /// 按自定义存活校验回调批量扫描并释放所有已无在途且已平净归零的永续槽位。
    pub fn release_settled_perp_slots<FCheck>(&self, mut is_owner_still_open: FCheck)
    where
        FCheck: FnMut(&str, &str, ExchangeId, &str) -> bool,
    {
        let mut slots = self.perp_active_slots.lock();
        slots.retain(|(acc_norm, ex, sym_up), slot| {
            slot.inflight_entries > 0
                || is_owner_still_open(&slot.owner_instance_id, acc_norm, *ex, sym_up)
        });
    }

    /// 只读查询指定 `(account_id, exchange, symbol)` 当前活跃永续槽位的占用策略 ID。
    pub fn active_perp_slot_owner(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        symbol: &str,
    ) -> Option<String> {
        let key = (
            normalize_account_scope_key(account_id),
            exchange,
            symbol.trim().to_uppercase(),
        );
        self.perp_active_slots
            .lock()
            .get(&key)
            .map(|slot| slot.owner_instance_id.clone())
    }

    /// 释放指定策略实例在子账户上已无在途且无持仓的闲置永续槽位记录（策略停用或租约迁移时调用）。
    pub fn release_perp_claims_for_instance(&self, instance_id: &str) {
        self.perp_active_slots.lock().retain(|_, slot| {
            !(slot.owner_instance_id == instance_id
                && slot.inflight_entries == 0
                && !slot.has_open_position)
        });
    }

    /// 查询单套策略当前未决在途订单预扣名义敞口。
    pub fn inflight_notional_for_instance(&self, instance_id: &str) -> Decimal {
        self.reservation_ledger
            .lock()
            .by_instance_notional
            .get(instance_id)
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    /// 查询全节点未决在途永续订单预扣总名义敞口。
    pub fn inflight_total_perp_exposure_usd(&self) -> Decimal {
        self.reservation_ledger.lock().total_perp_notional_usd
    }

    /// 查询全节点未决在途全品种（现货 + 永续）总名义敞口。
    pub fn inflight_total_gross_exposure_usd(&self) -> Decimal {
        self.reservation_ledger.lock().total_gross_notional_usd
    }

    /// 按显式幂等预扣单号（如机会 ID / 客户端订单号）精确释放对应的在途敞口与资金/保证金冻结。
    pub fn release_inflight_reservation_by_key(&self, reservation_key: &str) -> bool {
        let trimmed = reservation_key.trim();
        if trimmed.is_empty() {
            return false;
        }
        let mut ledger = self.reservation_ledger.lock();
        let Some(id) = ledger.key_to_id.get(trimmed).copied() else {
            return false;
        };
        ledger.release_by_id(id)
    }

    /// 在单一原子锁内直接从内部权威已确认毛敞口（`confirmed_gross_exposure`）叠加活跃在途预扣（`active_inflight_exposure`）与候选单最坏增量，
    /// 一趟校验并原子预扣全局总敞口、策略配额切片、单币/单所/`(venue, symbol, strategy)` 三维集中度、子账户现货余额及永续初始保证金！
    pub fn try_reserve_inflight_exposure(
        &self,
        store: &MarketStore,
        spec: InflightExposureReservationSpec<'_>,
    ) -> Result<PortfolioInflightReservationGuard, String> {
        let clean_notional = spec.order_notional_usd.max(Decimal::ZERO);
        let clean_perp = spec.perp_notional_usd.max(Decimal::ZERO);
        let effective_gross = clean_perp.max(clean_notional);
        let clean_res_key = spec
            .reservation_key
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        if effective_gross.is_zero() && spec.leg_demands.is_empty() && spec.instance_id.is_none() {
            return Ok(PortfolioInflightReservationGuard {
                portfolio: self.clone(),
                reservation_id: 0,
                released: false,
            });
        }

        let mut ledger = self.reservation_ledger.lock();
        if let Some(ref rk) = clean_res_key {
            if ledger.key_to_id.contains_key(rk) {
                return Err(format!(
                    "Duplicate in-flight reservation key '{rk}' rejected (idempotent guard active)"
                ));
            }
        }

        // 1. 原子锁内直接核算内部权威已确认毛敞口 + 活跃在途毛敞口 + 本单最坏增量（彻底消除 TOCTOU 代数抵消！）
        if let Some(max_total) = spec.max_total_perp_exposure_usd.filter(|m| *m > Decimal::ZERO) {
            let confirmed_gross = self.confirmed_total_gross_exposure_usd(store)?;
            let projected_gross =
                confirmed_gross + ledger.total_gross_notional_usd + effective_gross;
            if projected_gross > max_total {
                return Err(format!(
                    "Worst-case in-flight total exposure exceeded: confirmed=${:.2} + inflight=${:.2} + added=${:.2} = ${:.2} > ceiling ${:.2}",
                    confirmed_gross,
                    ledger.total_gross_notional_usd,
                    effective_gross,
                    projected_gross,
                    max_total
                ));
            }
        }

        // 2. 单策略资金配额切片校验
        let clean_inst_id = spec
            .instance_id
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "unleased");
        if let Some(inst_id) = clean_inst_id {
            let inst_inflight = ledger
                .by_instance_notional
                .get(inst_id)
                .copied()
                .unwrap_or(Decimal::ZERO);
            Self::validate_strategy_quota_slice(
                spec.allocated_capital_usd,
                spec.current_instance_exposure_usd + inst_inflight,
                clean_notional,
            )?;
        }

        // 3. 汇总候选单各腿资源与三维集中度增量
        let strategy_dim = spec
            .strategy_key
            .or(clean_inst_id)
            .unwrap_or("global")
            .trim()
            .to_string();
        let mut spot_demands: HashMap<(String, ExchangeId, String), Decimal> = HashMap::new();
        let mut margin_demands: HashMap<(String, ExchangeId, String), Decimal> = HashMap::new();
        let mut sym_adds: HashMap<String, Decimal> = HashMap::new();
        let mut venue_adds: HashMap<ExchangeId, Decimal> = HashMap::new();
        let mut conc_3d_adds: HashMap<(ExchangeId, String, String), Decimal> = HashMap::new();
        let mut net_dir_add = Decimal::ZERO;

        for leg in &spec.leg_demands {
            let acc_norm = normalize_account_scope_key(&leg.account_id);
            if let Some((ref asset, qty)) = leg.spot_freeze {
                if qty > Decimal::ZERO {
                    let k = (acc_norm.clone(), leg.exchange, asset.trim().to_uppercase());
                    *spot_demands.entry(k).or_insert(Decimal::ZERO) += qty;
                }
            }
            if let Some((ref settle_asset, margin_usd)) = leg.perp_margin_freeze {
                if margin_usd > Decimal::ZERO {
                    let eff_settle = if leg.exchange == ExchangeId::Hyperliquid {
                        "USDC".to_string()
                    } else {
                        settle_asset.trim().to_uppercase()
                    };
                    let k = (acc_norm, leg.exchange, eff_settle);
                    *margin_demands.entry(k).or_insert(Decimal::ZERO) += margin_usd;
                }
            }
            if leg.leg_gross_usd > Decimal::ZERO {
                let base_sym = split_symbol(&leg.symbol)
                    .map(|(b, _)| b.to_ascii_uppercase())
                    .unwrap_or_else(|| leg.symbol.trim().to_ascii_uppercase());
                *sym_adds.entry(base_sym.clone()).or_insert(Decimal::ZERO) += leg.leg_gross_usd;
                *venue_adds.entry(leg.exchange).or_insert(Decimal::ZERO) += leg.leg_gross_usd;
                *conc_3d_adds
                    .entry((leg.exchange, base_sym, strategy_dim.clone()))
                    .or_insert(Decimal::ZERO) += leg.leg_gross_usd;
            }
            net_dir_add += leg.leg_signed_directional_usd;
        }

        // 4. 组合集中度上限（单币 / 单所 / 三维 `(venue, symbol, strategy)` / 净方向）含在途原子校验
        let needs_conc_check = spec
            .max_single_symbol_exposure_usd
            .is_some_and(|v| v > Decimal::ZERO)
            || spec
                .max_single_venue_exposure_usd
                .is_some_and(|v| v > Decimal::ZERO)
            || spec
                .max_venue_symbol_strategy_exposure_usd
                .is_some_and(|v| v > Decimal::ZERO)
            || spec
                .max_net_directional_exposure_usd
                .is_some_and(|v| v > Decimal::ZERO);
        if needs_conc_check {
            let confirmed_conc = self.try_confirmed_concentration_snapshot(store)?;
            if let Some(max_sym) = spec
                .max_single_symbol_exposure_usd
                .filter(|v| *v > Decimal::ZERO)
            {
                for (sym, add_usd) in &sym_adds {
                    let cur = confirmed_conc
                        .by_symbol_gross_usd
                        .get(sym)
                        .copied()
                        .unwrap_or(Decimal::ZERO)
                        + ledger
                            .by_symbol_gross_usd
                            .get(sym)
                            .copied()
                            .unwrap_or(Decimal::ZERO);
                    if cur + *add_usd > max_sym {
                        return Err(format!(
                            "Worst-case in-flight single-symbol exposure exceeded for {sym}: projected ${:.2} > ceiling ${:.2}",
                            cur + *add_usd,
                            max_sym
                        ));
                    }
                }
            }
            if let Some(max_venue) = spec
                .max_single_venue_exposure_usd
                .filter(|v| *v > Decimal::ZERO)
            {
                for (venue, add_usd) in &venue_adds {
                    let cur = confirmed_conc
                        .by_venue_gross_usd
                        .get(venue)
                        .copied()
                        .unwrap_or(Decimal::ZERO)
                        + ledger
                            .by_venue_gross_usd
                            .get(venue)
                            .copied()
                            .unwrap_or(Decimal::ZERO);
                    if cur + *add_usd > max_venue {
                        return Err(format!(
                            "Worst-case in-flight single-venue exposure exceeded for {venue}: projected ${:.2} > ceiling ${:.2}",
                            cur + *add_usd,
                            max_venue
                        ));
                    }
                }
            }
            if let Some(max_3d) = spec
                .max_venue_symbol_strategy_exposure_usd
                .filter(|v| *v > Decimal::ZERO)
            {
                for (k3, add_usd) in &conc_3d_adds {
                    let cur = confirmed_conc
                        .by_3d_venue_symbol_strategy_usd
                        .get(k3)
                        .copied()
                        .unwrap_or(Decimal::ZERO)
                        + ledger
                            .by_3d_concentration_usd
                            .get(k3)
                            .copied()
                            .unwrap_or(Decimal::ZERO);
                    if cur + *add_usd > max_3d {
                        return Err(format!(
                            "Worst-case in-flight 3D concentration ({}, {}, {}) exceeded: projected ${:.2} > ceiling ${:.2}",
                            k3.0,
                            k3.1,
                            k3.2,
                            cur + *add_usd,
                            max_3d
                        ));
                    }
                }
            }
            if let Some(max_net) = spec
                .max_net_directional_exposure_usd
                .filter(|v| *v > Decimal::ZERO)
            {
                let projected_net =
                    (confirmed_conc.net_directional_usd + ledger.net_directional_usd + net_dir_add)
                        .abs();
                if projected_net > max_net {
                    return Err(format!(
                        "Worst-case in-flight net directional exposure exceeded: projected ${:.2} > ceiling ${:.2}",
                        projected_net, max_net
                    ));
                }
            }
        }

        // 5. 子账户现货余额与永续可用保证金原子校验（统一现金池账户合并同结算币现货与永续在途冻结，严防 200% 双花！）
        for ((acc_norm, ex, asset), req_qty) in &spot_demands {
            let confirmed_bal = self.spot_balance_for_account(acc_norm, *ex, asset);
            let shared_pool = self.perp_collateral_for_account(acc_norm, *ex).is_none();
            let frozen_spot = ledger
                .spot_frozen
                .get(&(acc_norm.clone(), *ex, asset.clone()))
                .copied()
                .unwrap_or(Decimal::ZERO);
            let frozen_perp = if shared_pool {
                ledger
                    .perp_margin_frozen
                    .get(&(acc_norm.clone(), *ex, asset.clone()))
                    .copied()
                    .unwrap_or(Decimal::ZERO)
            } else {
                Decimal::ZERO
            };
            let frozen_bal = frozen_spot + frozen_perp;
            let avail = (confirmed_bal - frozen_bal).max(Decimal::ZERO);
            if avail < *req_qty {
                return Err(format!(
                    "Insufficient available spot balance on {ex} account '{acc_norm}' {asset}: required {req_qty}, available {avail} (confirmed={confirmed_bal}, inflight_frozen={frozen_bal})"
                ));
            }
        }
        for ((acc_norm, ex, settle_asset), req_margin) in &margin_demands {
            let confirmed_col = self.raw_perp_margin_backing_balance(acc_norm, *ex, settle_asset);
            let shared_pool = self.perp_collateral_for_account(acc_norm, *ex).is_none();
            let frozen_perp = ledger
                .perp_margin_frozen
                .get(&(acc_norm.clone(), *ex, settle_asset.clone()))
                .copied()
                .unwrap_or(Decimal::ZERO);
            let same_bundle_spot_req = if shared_pool {
                spot_demands
                    .get(&(acc_norm.clone(), *ex, settle_asset.clone()))
                    .copied()
                    .unwrap_or(Decimal::ZERO)
            } else {
                Decimal::ZERO
            };
            let frozen_spot = if shared_pool {
                ledger
                    .spot_frozen
                    .get(&(acc_norm.clone(), *ex, settle_asset.clone()))
                    .copied()
                    .unwrap_or(Decimal::ZERO)
            } else {
                Decimal::ZERO
            };
            let frozen_col = frozen_perp + frozen_spot + same_bundle_spot_req;
            let avail = (confirmed_col - frozen_col).max(Decimal::ZERO);
            if avail < *req_margin {
                return Err(format!(
                    "Insufficient available perp margin on {ex} account '{acc_norm}' {settle_asset}: required {req_margin}, available {avail} (confirmed={confirmed_col}, inflight_frozen={frozen_col})"
                ));
            }
        }

        // 6. 全部风控与余额条件通过，原子写入预扣账本
        let reservation_id = self.next_reservation_id.fetch_add(1, Ordering::Relaxed);
        ledger.total_perp_notional_usd += clean_perp;
        ledger.total_gross_notional_usd += effective_gross;
        ledger.net_directional_usd += net_dir_add;
        if let Some(inst_id) = clean_inst_id {
            *ledger
                .by_instance_notional
                .entry(inst_id.to_string())
                .or_insert(Decimal::ZERO) += clean_notional;
        }
        let spot_freezes: Vec<((String, ExchangeId, String), Decimal)> =
            spot_demands.into_iter().collect();
        for (k, amt) in &spot_freezes {
            *ledger.spot_frozen.entry(k.clone()).or_insert(Decimal::ZERO) += *amt;
        }
        let perp_margin_freezes: Vec<((String, ExchangeId, String), Decimal)> =
            margin_demands.into_iter().collect();
        for (k, amt) in &perp_margin_freezes {
            *ledger
                .perp_margin_frozen
                .entry(k.clone())
                .or_insert(Decimal::ZERO) += *amt;
        }
        let symbol_gross_adds: Vec<(String, Decimal)> = sym_adds.into_iter().collect();
        for (sym, amt) in &symbol_gross_adds {
            *ledger
                .by_symbol_gross_usd
                .entry(sym.clone())
                .or_insert(Decimal::ZERO) += *amt;
        }
        let venue_gross_adds: Vec<(ExchangeId, Decimal)> = venue_adds.into_iter().collect();
        for (venue, amt) in &venue_gross_adds {
            *ledger
                .by_venue_gross_usd
                .entry(*venue)
                .or_insert(Decimal::ZERO) += *amt;
        }
        let conc_3d_vec: Vec<((ExchangeId, String, String), Decimal)> =
            conc_3d_adds.into_iter().collect();
        for (k3, amt) in &conc_3d_vec {
            *ledger
                .by_3d_concentration_usd
                .entry(k3.clone())
                .or_insert(Decimal::ZERO) += *amt;
        }
        if let Some(ref rk) = clean_res_key {
            ledger.key_to_id.insert(rk.clone(), reservation_id);
        }
        ledger.active_by_id.insert(
            reservation_id,
            ActiveReservationRecord {
                reservation_key: clean_res_key,
                instance_id: clean_inst_id.map(str::to_string),
                instance_notional_usd: if clean_inst_id.is_some() {
                    clean_notional
                } else {
                    Decimal::ZERO
                },
                perp_notional_usd: clean_perp,
                gross_notional_usd: effective_gross,
                net_directional_usd: net_dir_add,
                spot_freezes,
                perp_margin_freezes,
                symbol_gross_adds,
                venue_gross_adds,
                conc_3d_adds: conc_3d_vec,
            },
        );

        Ok(PortfolioInflightReservationGuard {
            portfolio: self.clone(),
            reservation_id,
            released: false,
        })
    }

    /// 校验单套策略实例的 `allocated_capital_usd` 配额切片硬上限（零或负配额一律 Fail-Closed 拒绝放行，严禁当作无限额度！）。
    pub fn validate_strategy_quota_slice(
        allocated_capital_usd: Decimal,
        current_instance_exposure_usd: Decimal,
        order_notional_usd: Decimal,
    ) -> Result<(), String> {
        if allocated_capital_usd <= Decimal::ZERO {
            return Err(
                "Strategy allocated_capital_usd must be > 0 before opening live/leased exposure (fail-closed)"
                    .to_string(),
            );
        }
        let projected = current_instance_exposure_usd + order_notional_usd;
        if projected > allocated_capital_usd {
            return Err(format!(
                "Strategy allocated_capital_usd quota exceeded: projected ${:.2} > quota ${:.2}",
                projected, allocated_capital_usd
            ));
        }
        Ok(())
    }

    pub fn reset_to_paper_config(&self, paper_cfg: &PaperConfig, exchanges: &[ExchangeId]) {
        let mut guard = self.inner.write();
        guard.spot_balances.clear();
        guard.paper_baseline_spot.clear();
        guard.perp_gross_positions.clear();
        guard.perp_net_delta_positions.clear();
        guard.venue_perp_margin.clear();
        let initial = paper_cfg.initial_balances();
        let targets = if exchanges.is_empty() {
            &ExchangeId::ALL[..]
        } else {
            exchanges
        };
        for &ex in targets {
            for (asset, qty) in &initial {
                if *qty > Decimal::ZERO {
                    guard.spot_balances.insert((ex, asset.clone()), *qty);
                    guard.paper_baseline_spot.insert((ex, asset.clone()), *qty);
                }
            }
        }
    }

    /// 原子替换指定交易所的全部现货资产真实余额快照（零余额币种自动移除，并标记该交易所已完成实盘水合）。
    pub fn replace_exchange_spot_balances(
        &self,
        exchange: ExchangeId,
        balances: HashMap<String, Decimal>,
    ) {
        self.hydrated_exchanges.insert(exchange, true);
        let mut guard = self.inner.write();
        guard.spot_balances.retain(|(ex, _), _| *ex != exchange);
        guard.paper_baseline_spot.retain(|(ex, _), _| *ex != exchange);
        for (asset, qty) in balances {
            if qty > Decimal::ZERO {
                guard
                    .spot_balances
                    .insert((exchange, asset.trim().to_uppercase()), qty);
            }
        }
    }

    /// 原子替换指定交易所（未拆分子账户时）的全部实时永续合约头寸快照；若该交易所已存在水合子账户，则以子账户绝对毛敞口聚合为准，禁止净额抵消覆盖！
    pub fn replace_exchange_perp_positions(
        &self,
        exchange: ExchangeId,
        signed_positions: HashMap<String, Decimal>,
    ) {
        let has_hydrated_sub = self
            .hydrated_subaccounts
            .iter()
            .any(|e| e.key().1 == exchange);
        if has_hydrated_sub {
            self.recompute_exchange_perp_aggregate(exchange);
            return;
        }
        let mut guard = self.inner.write();
        guard
            .perp_gross_positions
            .retain(|(ex, _), _| *ex != exchange);
        guard
            .perp_net_delta_positions
            .retain(|(ex, _), _| *ex != exchange);
        for (symbol, signed_qty) in signed_positions {
            if signed_qty.abs() > dec!(0.0000001) {
                let sym_up = symbol.trim().to_uppercase();
                guard
                    .perp_gross_positions
                    .insert((exchange, sym_up.clone()), signed_qty.abs());
                guard
                    .perp_net_delta_positions
                    .insert((exchange, sym_up), signed_qty);
            }
        }
    }

    pub fn spot_balance(&self, exchange: ExchangeId, asset: &str) -> Decimal {
        if self.live_mode_strict.load(Ordering::Relaxed)
            && !self.hydrated_exchanges.contains_key(&exchange)
        {
            return Decimal::ZERO;
        }
        self.inner
            .read()
            .spot_balances
            .get(&(exchange, asset.to_uppercase()))
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    pub fn set_spot_balance(&self, exchange: ExchangeId, asset: &str, amount: Decimal) {
        let clean_amt = amount.max(Decimal::ZERO);
        let key = (exchange, asset.to_uppercase());
        let mut guard = self.inner.write();
        guard.spot_balances.insert(key.clone(), clean_amt);
        if !self.is_live_mode_strict() && !self.hydrated_exchanges.contains_key(&exchange) {
            guard.paper_baseline_spot.insert(key, clean_amt);
        }
    }

    /// 查询指定交易所与币对的风控绝对毛持仓量 `sum(|subaccount_pos_qty|)`（物理独立于 `perp_net_delta_position`）。
    pub fn perp_gross_position(&self, exchange: ExchangeId, symbol: &str) -> Decimal {
        let sym_up = symbol.trim().to_uppercase();
        self.inner
            .read()
            .perp_gross_positions
            .get(&(exchange, sym_up))
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    /// 查询指定交易所与币对的宏观净方向持仓量 `sum(subaccount_signed_qty)`（正多负空，仅供宏观对冲/偏斜参考，严禁用于风控毛敞口上限）。
    pub fn perp_net_delta_position(&self, exchange: ExchangeId, symbol: &str) -> Decimal {
        let sym_up = symbol.trim().to_uppercase();
        self.inner
            .read()
            .perp_net_delta_positions
            .get(&(exchange, sym_up))
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    pub fn perp_position(&self, exchange: ExchangeId, symbol: &str) -> Decimal {
        self.perp_net_delta_position(exchange, symbol)
    }

    pub fn clear_perp_positions(&self) {
        self.subaccount_perp.clear();
        self.subaccount_perp_margin.clear();
        let mut guard = self.inner.write();
        guard.perp_gross_positions.clear();
        guard.perp_net_delta_positions.clear();
        guard.venue_perp_margin.clear();
    }

    /// 用控制面同步的交易所真实永续合约头寸快照更新未拆分子账户池的交易所视图；对已水合独立子账户的交易所保留子账户绝对毛敞口聚合，防止多子账户多空抵消！
    pub fn sync_live_perp_positions(&self, positions: &[(ExchangeId, String, Decimal)]) {
        let hydrated_sub_venues: std::collections::HashSet<ExchangeId> = self
            .hydrated_subaccounts
            .iter()
            .map(|e| e.key().1)
            .collect();
        {
            let mut guard = self.inner.write();
            guard
                .perp_gross_positions
                .retain(|(ex, _), _| hydrated_sub_venues.contains(ex));
            guard
                .perp_net_delta_positions
                .retain(|(ex, _), _| hydrated_sub_venues.contains(ex));
            for (ex, sym, qty) in positions {
                if hydrated_sub_venues.contains(ex) || qty.is_zero() {
                    continue;
                }
                let sym_up = sym.trim().to_uppercase();
                guard
                    .perp_gross_positions
                    .insert((*ex, sym_up.clone()), qty.abs());
                guard
                    .perp_net_delta_positions
                    .insert((*ex, sym_up), *qty);
            }
        }
        for ex in hydrated_sub_venues {
            self.recompute_exchange_perp_aggregate(ex);
        }
    }

    /// 严格故障闭合（Fail-Closed）计算指定策略租约绑定交易所与监控币对范围内的单边对冲已占用持仓名义金额：
    /// 逐子账户分别累计多空敞口（严禁同所多子账户先正负抵消），任一非零在仓永续合约缺失有效盘口/估值价格时直接返回 `Err`。
    pub fn try_single_side_perp_exposure_for_scope(
        &self,
        allowed_exchanges: &[ExchangeId],
        symbols: &[String],
        store: &MarketStore,
    ) -> Result<Decimal, String> {
        let hydrated_sub_venues: std::collections::HashSet<ExchangeId> = self
            .hydrated_subaccounts
            .iter()
            .map(|e| e.key().1)
            .collect();
        let mut per_sym: HashMap<String, (Decimal, Decimal)> = HashMap::new();

        for item in self.subaccount_perp.iter() {
            let (_, ex, sym) = item.key();
            let qty = *item.value();
            if qty.is_zero() {
                continue;
            }
            if !allowed_exchanges.is_empty() && !allowed_exchanges.contains(ex) {
                continue;
            }
            if !symbols.is_empty() && !symbols.iter().any(|s| s.eq_ignore_ascii_case(sym)) {
                continue;
            }
            let Some(px) = store
                .get_book(*ex, sym, InstrumentType::Perp)
                .and_then(|b| b.mid_price())
                .or_else(|| split_symbol(sym).and_then(|(base, _)| store.estimate_usd_price(base)))
                .filter(|p| *p > Decimal::ZERO)
            else {
                return Err(format!(
                    "Missing valid market price to value subaccount perp exposure {} {} (qty={})",
                    ex, sym, qty
                ));
            };
            let leg_usd = qty.abs() * px;
            let entry = per_sym
                .entry(sym.clone())
                .or_insert((Decimal::ZERO, Decimal::ZERO));
            if qty > Decimal::ZERO {
                entry.0 += leg_usd;
            } else {
                entry.1 += leg_usd;
            }
        }

        let guard = self.inner.read();
        for ((ex, sym), &qty) in &guard.perp_net_delta_positions {
            if hydrated_sub_venues.contains(ex) || qty.is_zero() {
                continue;
            }
            if !allowed_exchanges.is_empty() && !allowed_exchanges.contains(ex) {
                continue;
            }
            if !symbols.is_empty() && !symbols.iter().any(|s| s.eq_ignore_ascii_case(sym)) {
                continue;
            }
            let Some(px) = store
                .get_book(*ex, sym, InstrumentType::Perp)
                .and_then(|b| b.mid_price())
                .or_else(|| split_symbol(sym).and_then(|(base, _)| store.estimate_usd_price(base)))
                .filter(|p| *p > Decimal::ZERO)
            else {
                return Err(format!(
                    "Missing valid market price to value perp exposure {} {} (qty={})",
                    ex, sym, qty
                ));
            };
            let leg_usd = qty.abs() * px;
            let entry = per_sym
                .entry(sym.clone())
                .or_insert((Decimal::ZERO, Decimal::ZERO));
            if qty > Decimal::ZERO {
                entry.0 += leg_usd;
            } else {
                entry.1 += leg_usd;
            }
        }
        Ok(per_sym
            .values()
            .map(|(long_usd, short_usd)| (*long_usd).max(*short_usd))
            .sum())
    }

    /// 兼容只读遥测展示的域内单边敞口汇总（风控与准入必须调用 `try_single_side_perp_exposure_for_scope`）。
    pub fn single_side_perp_exposure_for_scope(
        &self,
        allowed_exchanges: &[ExchangeId],
        symbols: &[String],
        store: &MarketStore,
    ) -> Decimal {
        self.try_single_side_perp_exposure_for_scope(allowed_exchanges, symbols, store)
            .unwrap_or(Decimal::ZERO)
    }

    /// 汇总全交易所同一基础币种的永续合约跨所宏观净方向头寸（正=净多，负=净空），供 A-S 库存偏斜与网格/CVD 库存饱和门统一读取。
    pub fn net_symbol_delta_across_venues(&self, symbol: &str) -> Decimal {
        let target_base = split_symbol(symbol)
            .map(|(b, _)| b.to_ascii_uppercase())
            .unwrap_or_else(|| symbol.trim().to_ascii_uppercase());
        let guard = self.inner.read();
        let mut net = Decimal::ZERO;
        for ((_, sym), &qty) in &guard.perp_net_delta_positions {
            if qty.is_zero() {
                continue;
            }
            let base = split_symbol(sym)
                .map(|(b, _)| b.to_ascii_uppercase())
                .unwrap_or_else(|| sym.trim().to_ascii_uppercase());
            if base == target_base {
                net += qty;
            }
        }
        net.normalize()
    }

    /// 严格故障闭合（Fail-Closed）计算已确认非稳定币现货库存风险敞口（美元）：
    /// - 实盘模式或已水合交易所：100% 核算全部非零非稳定币现货库存，任一缺失有效价格即 Fail-Closed 返回 `Err`；
    /// - 未水合 Paper 沙箱模式：按各非稳定币相对初始预设工作底仓的跨所净成交增量核算敞口，既完整计入期现/单边现货成交风险（含 2x 期现毛敞口），又避免未触及的沙箱底仓阻塞单币种测试。
    pub fn confirmed_non_stable_spot_exposure_usd(
        &self,
        store: &MarketStore,
    ) -> Result<Decimal, String> {
        let is_strict_live = self.is_live_mode_strict();
        let guard = self.inner.read();
        let mut total = Decimal::ZERO;
        let mut paper_net_delta_by_asset: HashMap<String, (ExchangeId, Decimal)> = HashMap::new();

        for ((ex, asset), &qty) in &guard.spot_balances {
            let up = asset.trim().to_ascii_uppercase();
            if is_stablecoin_asset(&up) {
                continue;
            }
            if is_strict_live || self.hydrated_exchanges.contains_key(ex) {
                if qty <= Decimal::ZERO {
                    continue;
                }
                let price = resolve_spot_asset_usd_price(store, *ex, &up).ok_or_else(|| {
                    format!(
                        "Missing valid market price to value spot inventory {} {} (qty={}) — fail-closed",
                        ex, up, qty
                    )
                })?;
                total += qty * price;
            } else {
                let base_qty = guard
                    .paper_baseline_spot
                    .get(&(*ex, asset.clone()))
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                let delta = qty - base_qty;
                let entry = paper_net_delta_by_asset
                    .entry(up)
                    .or_insert((*ex, Decimal::ZERO));
                entry.1 += delta;
            }
        }

        if !is_strict_live {
            for ((ex, asset), &base_qty) in &guard.paper_baseline_spot {
                if self.hydrated_exchanges.contains_key(ex)
                    || guard.spot_balances.contains_key(&(*ex, asset.clone()))
                {
                    continue;
                }
                let up = asset.trim().to_ascii_uppercase();
                if is_stablecoin_asset(&up) || base_qty <= Decimal::ZERO {
                    continue;
                }
                let entry = paper_net_delta_by_asset
                    .entry(up)
                    .or_insert((*ex, Decimal::ZERO));
                entry.1 -= base_qty;
            }
            for (up, (sample_ex, net_delta)) in paper_net_delta_by_asset {
                let abs_delta = net_delta.abs();
                if abs_delta <= dec!(0.000001) {
                    continue;
                }
                let price = resolve_spot_asset_usd_price(store, sample_ex, &up).ok_or_else(|| {
                    format!(
                        "Missing valid market price to value traded paper spot delta {} (qty={}) — fail-closed",
                        up, abs_delta
                    )
                })?;
                total += abs_delta * price;
            }
        }
        Ok(total)
    }

    /// 仅针对已确认实仓（不含未决在途预扣）构建组合集中度快照：
    /// 单币/单所/三维集中度严格使用子账户绝对毛敞口 `perp_gross_positions`，净方向敞口使用 `perp_net_delta_positions`。
    pub fn try_confirmed_concentration_snapshot(
        &self,
        store: &MarketStore,
    ) -> Result<PortfolioConcentrationSnapshot, String> {
        let guard = self.inner.read();
        let is_strict_live = !self.hydrated_exchanges.is_empty();
        let mut by_symbol_gross: HashMap<String, Decimal> = HashMap::new();
        let mut by_venue_gross: HashMap<ExchangeId, Decimal> = HashMap::new();
        let mut by_3d_gross: HashMap<(ExchangeId, String, String), Decimal> = HashMap::new();
        let mut net_directional_usd = Decimal::ZERO;

        for ((ex, sym), &gross_qty) in &guard.perp_gross_positions {
            if gross_qty <= Decimal::ZERO {
                continue;
            }
            let Some(px) = store
                .get_book(*ex, sym, InstrumentType::Perp)
                .and_then(|b| b.mid_price())
                .or_else(|| split_symbol(sym).and_then(|(base, _)| store.estimate_usd_price(base)))
                .filter(|p| *p > Decimal::ZERO)
            else {
                return Err(format!(
                    "Missing valid market price to value perp concentration {} {} (gross_qty={})",
                    ex, sym, gross_qty
                ));
            };
            let base = split_symbol(sym)
                .map(|(b, _)| b.to_ascii_uppercase())
                .unwrap_or_else(|| sym.to_ascii_uppercase());
            let gross_usd = gross_qty.abs() * px;
            *by_symbol_gross.entry(base).or_insert(Decimal::ZERO) += gross_usd;
            *by_venue_gross.entry(*ex).or_insert(Decimal::ZERO) += gross_usd;
        }

        for ((ex, sym), &net_qty) in &guard.perp_net_delta_positions {
            if net_qty.is_zero() {
                continue;
            }
            let Some(px) = store
                .get_book(*ex, sym, InstrumentType::Perp)
                .and_then(|b| b.mid_price())
                .or_else(|| split_symbol(sym).and_then(|(base, _)| store.estimate_usd_price(base)))
                .filter(|p| *p > Decimal::ZERO)
            else {
                return Err(format!(
                    "Missing valid market price to value perp net delta {} {} (net_qty={})",
                    ex, sym, net_qty
                ));
            };
            net_directional_usd += net_qty * px;
        }

        for item in self.subaccount_perp.iter() {
            let (acc_id, ex, sym) = item.key();
            let qty = *item.value();
            if qty.is_zero() {
                continue;
            }
            if let Some(owner) = self.active_perp_slot_owner(acc_id, *ex, sym) {
                let Some(px) = store
                    .get_book(*ex, sym, InstrumentType::Perp)
                    .and_then(|b| b.mid_price())
                    .or_else(|| {
                        split_symbol(sym).and_then(|(base, _)| store.estimate_usd_price(base))
                    })
                    .filter(|p| *p > Decimal::ZERO)
                else {
                    continue;
                };
                let base = split_symbol(sym)
                    .map(|(b, _)| b.to_ascii_uppercase())
                    .unwrap_or_else(|| sym.to_ascii_uppercase());
                *by_3d_gross.entry((*ex, base, owner)).or_insert(Decimal::ZERO) += qty.abs() * px;
            }
        }

        if is_strict_live {
            for ((ex, asset), &qty) in &guard.spot_balances {
                let up = asset.trim().to_ascii_uppercase();
                if is_stablecoin_asset(&up) || qty <= dec!(0.000001) {
                    continue;
                }
                let price = resolve_spot_asset_usd_price(store, *ex, &up).ok_or_else(|| {
                    format!(
                        "Missing valid market price to value spot concentration {} {} (qty={})",
                        ex, up, qty
                    )
                })?;
                let usd = qty * price;
                *by_symbol_gross.entry(up).or_insert(Decimal::ZERO) += usd;
                *by_venue_gross.entry(*ex).or_insert(Decimal::ZERO) += usd;
                net_directional_usd += usd;
            }
        }

        Ok(PortfolioConcentrationSnapshot {
            by_symbol_gross_usd: by_symbol_gross,
            by_venue_gross_usd: by_venue_gross,
            by_3d_venue_symbol_strategy_usd: by_3d_gross,
            net_directional_usd: net_directional_usd.round_dp(2),
        })
    }

    /// 汇总全账户已确认持仓叠加当前活跃未决在途预扣的组合级集中度快照（单币毛敞口、单所毛敞口、三维 `(venue, symbol, strategy)` 毛敞口与净方向敞口）。
    pub fn try_concentration_snapshot(
        &self,
        store: &MarketStore,
    ) -> Result<PortfolioConcentrationSnapshot, String> {
        let mut snap = self.try_confirmed_concentration_snapshot(store)?;
        let ledger = self.reservation_ledger.lock();
        for (sym, add) in &ledger.by_symbol_gross_usd {
            *snap.by_symbol_gross_usd.entry(sym.clone()).or_insert(Decimal::ZERO) += *add;
        }
        for (ex, add) in &ledger.by_venue_gross_usd {
            *snap.by_venue_gross_usd.entry(*ex).or_insert(Decimal::ZERO) += *add;
        }
        for (k3, add) in &ledger.by_3d_concentration_usd {
            *snap
                .by_3d_venue_symbol_strategy_usd
                .entry(k3.clone())
                .or_insert(Decimal::ZERO) += *add;
        }
        snap.net_directional_usd = (snap.net_directional_usd + ledger.net_directional_usd).round_dp(2);
        Ok(snap)
    }
}

/// 组合级敞口集中度快照（单币毛敞口、单交易所毛敞口、`(venue, symbol, strategy)` 三维毛敞口、全组合净多空方向敞口）。
#[derive(Debug, Clone, Default)]
pub struct PortfolioConcentrationSnapshot {
    pub by_symbol_gross_usd: HashMap<String, Decimal>,
    pub by_venue_gross_usd: HashMap<ExchangeId, Decimal>,
    pub by_3d_venue_symbol_strategy_usd: HashMap<(ExchangeId, String, String), Decimal>,
    pub net_directional_usd: Decimal,
}

fn is_stablecoin_asset(asset_up: &str) -> bool {
    matches!(
        asset_up,
        "USDT" | "USDC" | "FDUSD" | "USD" | "BUSD" | "DAI" | "TUSD" | "USDE" | "USDH"
    )
}

fn resolve_spot_asset_usd_price(
    store: &MarketStore,
    ex: ExchangeId,
    asset_up: &str,
) -> Option<Decimal> {
    let sym_usdt = format!("{}/USDT", asset_up);
    let sym_usdc = format!("{}/USDC", asset_up);
    store
        .get_book(ex, &sym_usdt, InstrumentType::Spot)
        .and_then(|b| b.mid_price())
        .or_else(|| {
            store
                .get_book(ex, &sym_usdc, InstrumentType::Spot)
                .and_then(|b| b.mid_price())
        })
        .or_else(|| store.estimate_usd_price(asset_up))
        .filter(|px| *px > Decimal::ZERO)
}

impl AccountPortfolio {

    /// 严格故障闭合计算已确认永续合约与非稳定币现货库存总毛敞口（美元），消除纯现货头寸游离于风险上限之外的漏洞。
    pub fn confirmed_total_gross_exposure_usd(
        &self,
        store: &MarketStore,
    ) -> Result<Decimal, String> {
        let perp = self.confirmed_total_perp_exposure_usd(store)?;
        let spot = self.confirmed_non_stable_spot_exposure_usd(store)?;
        Ok(perp + spot)
    }

    /// 严格故障闭合计算全口径总毛敞口（`已确认永续 + 已确认非稳定币现货 + 未决在途预扣`）。
    pub fn try_total_gross_exposure_usd(&self, store: &MarketStore) -> Result<Decimal, String> {
        let confirmed = self.confirmed_total_gross_exposure_usd(store)?;
        Ok(confirmed + self.inflight_total_gross_exposure_usd())
    }

    /// 严格故障闭合（Fail-Closed）计算已确认永续合约总毛敞口（按各子账户绝对敞口之和 `perp_gross_positions` 核算，不含在途预扣；缺失行情价格时立即返回 `Err`）。
    pub fn confirmed_total_perp_exposure_usd(&self, store: &MarketStore) -> Result<Decimal, String> {
        let guard = self.inner.read();
        let mut total = Decimal::ZERO;
        for ((ex, sym), &gross_qty) in &guard.perp_gross_positions {
            if gross_qty <= Decimal::ZERO {
                continue;
            }
            let Some(price) = store
                .get_book(*ex, sym, InstrumentType::Perp)
                .and_then(|b| b.mid_price())
                .or_else(|| {
                    let (base, _) = split_symbol(sym)?;
                    store.estimate_usd_price(base)
                })
                .filter(|px| *px > Decimal::ZERO)
            else {
                return Err(format!(
                    "Missing valid market price to value open perp position {} {} (gross_qty={}) — fail-closed",
                    ex, sym, gross_qty
                ));
            };
            total += gross_qty.abs() * price;
        }
        Ok(total)
    }

    /// 严格故障闭合计算总永续敞口（`已确认绝对毛敞口 + 未决在途永续预扣`，仅加总 1 次在途额）。
    pub fn try_total_perp_exposure_usd(&self, store: &MarketStore) -> Result<Decimal, String> {
        let confirmed = self.confirmed_total_perp_exposure_usd(store)?;
        Ok(confirmed + self.inflight_total_perp_exposure_usd())
    }

    pub fn total_perp_exposure_usd(&self, store: &MarketStore) -> Decimal {
        let inflight = self.inflight_total_perp_exposure_usd();
        let guard = self.inner.read();
        let mut total = inflight;
        for ((ex, sym), &gross_qty) in &guard.perp_gross_positions {
            if gross_qty <= Decimal::ZERO {
                continue;
            }
            let price = store
                .get_book(*ex, sym, InstrumentType::Perp)
                .and_then(|b| b.mid_price())
                .or_else(|| {
                    let (base, _) = split_symbol(sym)?;
                    store.estimate_usd_price(base)
                })
                .unwrap_or(Decimal::ZERO);
            total += gross_qty.abs() * price;
        }
        total
    }

    /// 按显式目标杠杆与计价币汇率精确应用单笔成交（严格故障闭合 Fail-Closed）：
    /// - 当扣费币为非 USD 计价币（如 `ETH/BTC` 卖单的 `"BTC"`）时，强制将 `fee_usd` 按 `quote_usd_rate` 折算为原生计价币数量 `fee_usd / quote_usd_rate`，无有效汇率且无法由成交价推导时直接返回 `Err` 阻断，绝不允许从 `"BTC"` 余额中直接减去美元数值；
    /// - 永续合约开平仓严格执行 `actual_locked_margin` 与 `available_collateral` 扣减量 `1:1` 复式守恒，杜绝可用保证金不足被截断为 `0` 后平仓凭空印出幽灵保证金。
    #[allow(clippy::too_many_arguments)]
    pub fn try_apply_account_fill_with_leverage_and_fx(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        side: Side,
        base_qty: Decimal,
        avg_price: Decimal,
        fee_usd: Decimal,
        fee_in_base_qty: Decimal,
        leverage: Decimal,
        quote_to_usd_fx: Option<Decimal>,
    ) -> Result<(), String> {
        if base_qty <= Decimal::ZERO || avg_price <= Decimal::ZERO {
            return Ok(());
        }
        let Some((base, quote)) = split_symbol(symbol) else {
            return Err(format!("invalid symbol format '{symbol}'"));
        };
        let eff_leverage = leverage.max(Decimal::ONE);
        let clean_base_fee = fee_in_base_qty.max(Decimal::ZERO).min(base_qty);
        let net_base_credited = (base_qty - clean_base_fee).max(Decimal::ZERO);
        let quote_qty = base_qty * avg_price;
        let deduct_quote_fee_usd = if instrument == InstrumentType::Spot
            && side == Side::Buy
            && clean_base_fee > Decimal::ZERO
        {
            Decimal::ZERO
        } else {
            fee_usd.max(Decimal::ZERO)
        };
        let base_up = base.trim().to_uppercase();
        let quote_up = quote.trim().to_uppercase();
        let spot_fee_asset = quote_up.clone();
        let perp_settle_asset = Self::perp_settlement_asset(exchange, symbol);

        // 将美元手续费精确折算为扣费资产原生数量（非 USD 计价币缺失汇率时严格 Fail-Closed）
        let fee_target_asset = match instrument {
            InstrumentType::Spot => &spot_fee_asset,
            InstrumentType::Perp => &perp_settle_asset,
        };
        let deduct_fee_native_qty = if deduct_quote_fee_usd <= Decimal::ZERO {
            Decimal::ZERO
        } else if is_stablecoin_asset(fee_target_asset) {
            let fx = quote_to_usd_fx
                .filter(|r| *r > Decimal::ZERO)
                .or_else(|| {
                    self.market_store
                        .read()
                        .as_ref()
                        .and_then(|s| s.estimate_usd_price(fee_target_asset))
                        .filter(|r| *r > Decimal::ZERO)
                })
                .unwrap_or(Decimal::ONE);
            deduct_quote_fee_usd / fx
        } else {
            let resolved_quote_usd_rate = quote_to_usd_fx
                .filter(|r| *r > Decimal::ZERO)
                .or_else(|| {
                    self.market_store
                        .read()
                        .as_ref()
                        .and_then(|s| s.estimate_usd_price(fee_target_asset))
                        .filter(|r| *r > Decimal::ZERO)
                })
                .or_else(|| {
                    // 若基础币本身为 USD 稳定币（如 USDT/BTC），1 基础币 = $1 = avg_price 计价币 => 1 计价币 = $(1 / avg_price)
                    (is_stablecoin_asset(&base_up) && avg_price > Decimal::ZERO)
                        .then(|| Decimal::ONE / avg_price)
                })
                .ok_or_else(|| {
                    format!(
                        "Fail-Closed: missing quote_usd_rate to convert ${} fee into non-USD asset '{}' on {} {}",
                        deduct_quote_fee_usd, fee_target_asset, exchange, symbol
                    )
                })?;
            deduct_quote_fee_usd / resolved_quote_usd_rate
        };

        let resolved_subaccount_norm = account_id
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty() && s != "venue-default")
            .or_else(|| self.sole_hydrated_subaccount_for_exchange(exchange));

        if let Some(acc_norm) = resolved_subaccount_norm {
            {
                self.hydrated_subaccounts
                    .insert((acc_norm.clone(), exchange), true);
                match instrument {
                    InstrumentType::Spot => {
                        let eff_spot_quote = quote_up;
                        match side {
                            Side::Buy => {
                                let mut q = self
                                    .subaccount_spot
                                    .entry((acc_norm.clone(), exchange, eff_spot_quote))
                                    .or_insert(Decimal::ZERO);
                                *q = (*q - quote_qty).max(Decimal::ZERO);
                                drop(q);
                                let mut b = self
                                    .subaccount_spot
                                    .entry((acc_norm.clone(), exchange, base_up))
                                    .or_insert(Decimal::ZERO);
                                *b += net_base_credited;
                            }
                            Side::Sell => {
                                let mut b = self
                                    .subaccount_spot
                                    .entry((acc_norm.clone(), exchange, base_up))
                                    .or_insert(Decimal::ZERO);
                                *b = (*b - base_qty).max(Decimal::ZERO);
                                drop(b);
                                let mut q = self
                                    .subaccount_spot
                                    .entry((acc_norm.clone(), exchange, eff_spot_quote))
                                    .or_insert(Decimal::ZERO);
                                *q += quote_qty;
                            }
                        }
                        if deduct_fee_native_qty > Decimal::ZERO {
                            let mut f = self
                                .subaccount_spot
                                .entry((acc_norm, exchange, spot_fee_asset))
                                .or_insert(Decimal::ZERO);
                            *f = (*f - deduct_fee_native_qty).max(Decimal::ZERO);
                        }
                        self.recompute_exchange_spot_aggregate(exchange);
                        return Ok(());
                    }
                    InstrumentType::Perp => {
                        let sym_up = symbol.trim().to_uppercase();
                        let prev_state = self
                            .subaccount_perp_margin
                            .get(&(acc_norm.clone(), exchange, sym_up.clone()))
                            .map(|e| *e.value())
                            .unwrap_or_else(|| PerpPositionMarginState {
                                signed_qty: self
                                    .subaccount_perp
                                    .get(&(acc_norm.clone(), exchange, sym_up.clone()))
                                    .map(|v| *v.value())
                                    .unwrap_or(Decimal::ZERO),
                                avg_entry_price: avg_price,
                                used_margin_usd: Decimal::ZERO,
                            });
                        let has_isolated_col = self
                            .subaccount_perp_collateral
                            .contains_key(&(acc_norm.clone(), exchange));
                        let avail_before = if has_isolated_col {
                            self.subaccount_perp_collateral
                                .get(&(acc_norm.clone(), exchange))
                                .map(|v| *v.value())
                                .unwrap_or(Decimal::ZERO)
                        } else {
                            self.subaccount_spot
                                .get(&(acc_norm.clone(), exchange, perp_settle_asset.clone()))
                                .map(|v| *v.value())
                                .unwrap_or(Decimal::ZERO)
                        };
                        let (next_state, next_avail) =
                            compute_conserved_perp_fill_margin_transition(
                                prev_state,
                                avail_before,
                                side,
                                base_qty,
                                avg_price,
                                deduct_fee_native_qty,
                                eff_leverage,
                            );
                        if next_state.signed_qty.abs() <= dec!(0.0000001) {
                            self.subaccount_perp
                                .remove(&(acc_norm.clone(), exchange, sym_up.clone()));
                            self.subaccount_perp_margin
                                .remove(&(acc_norm.clone(), exchange, sym_up));
                        } else {
                            self.subaccount_perp.insert(
                                (acc_norm.clone(), exchange, sym_up.clone()),
                                next_state.signed_qty,
                            );
                            self.subaccount_perp_margin
                                .insert((acc_norm.clone(), exchange, sym_up), next_state);
                        }
                        if has_isolated_col {
                            self.subaccount_perp_collateral
                                .insert((acc_norm, exchange), next_avail);
                        } else {
                            self.subaccount_spot
                                .insert((acc_norm, exchange, perp_settle_asset), next_avail);
                        }
                        self.recompute_exchange_perp_aggregate(exchange);
                        self.recompute_exchange_spot_aggregate(exchange);
                        return Ok(());
                    }
                }
            }
        }

        let mut guard = self.inner.write();
        match instrument {
            InstrumentType::Spot => {
                let eff_spot_quote = quote_up;
                match side {
                    Side::Buy => {
                        let q_bal = guard
                            .spot_balances
                            .entry((exchange, eff_spot_quote))
                            .or_insert(Decimal::ZERO);
                        *q_bal = (*q_bal - quote_qty).max(Decimal::ZERO);

                        let b_bal = guard
                            .spot_balances
                            .entry((exchange, base_up))
                            .or_insert(Decimal::ZERO);
                        *b_bal += net_base_credited;
                    }
                    Side::Sell => {
                        let b_bal = guard
                            .spot_balances
                            .entry((exchange, base_up))
                            .or_insert(Decimal::ZERO);
                        *b_bal = (*b_bal - base_qty).max(Decimal::ZERO);

                        let q_bal = guard
                            .spot_balances
                            .entry((exchange, eff_spot_quote))
                            .or_insert(Decimal::ZERO);
                        *q_bal += quote_qty;
                    }
                }
                if deduct_fee_native_qty > Decimal::ZERO {
                    let fee_bal = guard
                        .spot_balances
                        .entry((exchange, spot_fee_asset))
                        .or_insert(Decimal::ZERO);
                    *fee_bal = (*fee_bal - deduct_fee_native_qty).max(Decimal::ZERO);
                }
            }
            InstrumentType::Perp => {
                let sym_up = symbol.trim().to_uppercase();
                let prev_state = guard
                    .venue_perp_margin
                    .get(&(exchange, sym_up.clone()))
                    .copied()
                    .unwrap_or_else(|| PerpPositionMarginState {
                        signed_qty: guard
                            .perp_net_delta_positions
                            .get(&(exchange, sym_up.clone()))
                            .copied()
                            .unwrap_or(Decimal::ZERO),
                        avg_entry_price: avg_price,
                        used_margin_usd: Decimal::ZERO,
                    });
                let avail_before = guard
                    .spot_balances
                    .get(&(exchange, perp_settle_asset.clone()))
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                let (next_state, next_avail) = compute_conserved_perp_fill_margin_transition(
                    prev_state,
                    avail_before,
                    side,
                    base_qty,
                    avg_price,
                    deduct_fee_native_qty,
                    eff_leverage,
                );
                if next_state.signed_qty.abs() <= dec!(0.0000001) {
                    guard.perp_gross_positions.remove(&(exchange, sym_up.clone()));
                    guard
                        .perp_net_delta_positions
                        .remove(&(exchange, sym_up.clone()));
                    guard.venue_perp_margin.remove(&(exchange, sym_up));
                } else {
                    guard
                        .perp_gross_positions
                        .insert((exchange, sym_up.clone()), next_state.signed_qty.abs());
                    guard
                        .perp_net_delta_positions
                        .insert((exchange, sym_up.clone()), next_state.signed_qty);
                    guard.venue_perp_margin.insert((exchange, sym_up), next_state);
                }
                guard
                    .spot_balances
                    .insert((exchange, perp_settle_asset), next_avail);
            }
        }
        Ok(())
    }

    /// 按显式目标杠杆与可选计价币汇率精确应用单笔成交。
    #[allow(clippy::too_many_arguments)]
    pub fn apply_account_fill_with_leverage_and_fx(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        side: Side,
        base_qty: Decimal,
        avg_price: Decimal,
        fee_usd: Decimal,
        fee_in_base_qty: Decimal,
        leverage: Decimal,
        quote_to_usd_fx: Option<Decimal>,
    ) {
        let _ = self.try_apply_account_fill_with_leverage_and_fx(
            account_id,
            exchange,
            symbol,
            instrument,
            side,
            base_qty,
            avg_price,
            fee_usd,
            fee_in_base_qty,
            leverage,
            quote_to_usd_fx,
        );
    }

    /// 按显式目标杠杆精确应用单笔成交至指定子账户（可选）与交易所聚合账本。
    #[allow(clippy::too_many_arguments)]
    pub fn apply_account_fill_with_leverage(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        side: Side,
        base_qty: Decimal,
        avg_price: Decimal,
        fee_usd: Decimal,
        fee_in_base_qty: Decimal,
        leverage: Decimal,
    ) {
        self.apply_account_fill_with_leverage_and_fx(
            account_id,
            exchange,
            symbol,
            instrument,
            side,
            base_qty,
            avg_price,
            fee_usd,
            fee_in_base_qty,
            leverage,
            None,
        );
    }

    /// 精确应用单笔成交至指定子账户（可选）与交易所聚合账本（默认 1x 全额保证金保守扣减；带杠杆场景调用 `apply_account_fill_with_leverage`）。
    #[allow(clippy::too_many_arguments)]
    pub fn apply_account_fill(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        side: Side,
        base_qty: Decimal,
        avg_price: Decimal,
        fee_usd: Decimal,
        fee_in_base_qty: Decimal,
    ) {
        self.apply_account_fill_with_leverage(
            account_id,
            exchange,
            symbol,
            instrument,
            side,
            base_qty,
            avg_price,
            fee_usd,
            fee_in_base_qty,
            Decimal::ONE,
        );
    }

    /// Updates virtual balances/positions upon a confirmed leg fill.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_fill(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        side: Side,
        base_qty: Decimal,
        avg_price: Decimal,
        fee_usd: Decimal,
    ) {
        self.apply_account_fill(
            None,
            exchange,
            symbol,
            instrument,
            side,
            base_qty,
            avg_price,
            fee_usd,
            Decimal::ZERO,
        );
    }

    pub fn snapshot_wallets(&self, store: &MarketStore) -> Vec<ExchangeWalletView> {
        let guard = self.inner.read();
        let mut views = Vec::new();

        for ex in ExchangeId::ALL {
            let mut spot_map = HashMap::new();
            let mut perp_map = HashMap::new();
            let mut equity_usd = Decimal::ZERO;

            for ((e, asset), &qty) in &guard.spot_balances {
                if *e == ex {
                    spot_map.insert(asset.clone(), qty.round_dp(6));
                    let px = store.estimate_usd_price(asset).unwrap_or(Decimal::ZERO);
                    equity_usd += qty * px;
                }
            }

            for ((e, sym), &qty) in &guard.perp_net_delta_positions {
                if *e == ex && qty.abs() > dec!(0.0000001) {
                    perp_map.insert(sym.clone(), qty.round_dp(6));
                }
            }

            if !spot_map.is_empty() || !perp_map.is_empty() {
                views.push(ExchangeWalletView {
                    exchange: ex,
                    spot_balances: spot_map,
                    perp_positions: perp_map,
                    estimated_equity_usd: equity_usd.round_dp(2),
                });
            }
        }

        views
    }
}

fn normalize_account_scope_key(account_id: &str) -> String {
    let trimmed = account_id.trim().to_lowercase();
    if trimmed.is_empty() {
        "venue-default".to_string()
    } else {
        trimmed
    }
}

/// 永续合约单笔成交的持仓均价、已用初始保证金与可用保证金严格复式守恒转移函数：
/// 锁定的 `actual_locked_margin` 恒等于从 `avail_before` 中实际扣减的保证金额度（`1:1` 复式守恒），
/// 彻底封死可用保证金单边截断 `max(0)` 后在 `used_margin_usd` 记入未截断全额导致平仓凭空印出幽灵保证金的漏洞。
fn compute_conserved_perp_fill_margin_transition(
    prev: PerpPositionMarginState,
    avail_before: Decimal,
    side: Side,
    fill_qty: Decimal,
    fill_price: Decimal,
    fee_in_settle_qty: Decimal,
    eff_leverage: Decimal,
) -> (PerpPositionMarginState, Decimal) {
    let lev = eff_leverage.max(Decimal::ONE);
    let clean_avail = avail_before.max(Decimal::ZERO);
    let clean_fee = fee_in_settle_qty.max(Decimal::ZERO);
    let signed_fill = match side {
        Side::Buy => fill_qty,
        Side::Sell => -fill_qty,
    };
    let same_dir = prev.signed_qty.is_zero()
        || (prev.signed_qty > Decimal::ZERO) == (signed_fill > Decimal::ZERO);
    if same_dir {
        let avail_after_fee = (clean_avail - clean_fee).max(Decimal::ZERO);
        let desired_added_margin = (fill_qty * fill_price) / lev;
        let actual_locked_margin = desired_added_margin.min(avail_after_fee).max(Decimal::ZERO);
        let next_avail = avail_after_fee - actual_locked_margin;
        let new_qty = prev.signed_qty + signed_fill;
        let prev_abs = prev.signed_qty.abs();
        let new_avg = if new_qty.is_zero() {
            Decimal::ZERO
        } else if prev_abs.is_zero() || prev.avg_entry_price <= Decimal::ZERO {
            fill_price
        } else {
            (prev_abs * prev.avg_entry_price + fill_qty * fill_price) / new_qty.abs()
        };
        return (
            PerpPositionMarginState {
                signed_qty: new_qty,
                avg_entry_price: new_avg,
                used_margin_usd: prev.used_margin_usd + actual_locked_margin,
            },
            next_avail,
        );
    }

    let prev_abs = prev.signed_qty.abs();
    let closed_qty = prev_abs.min(fill_qty);
    let rem_open_qty = (fill_qty - closed_qty).max(Decimal::ZERO);
    let released_margin = if prev.used_margin_usd <= Decimal::ZERO || prev_abs.is_zero() {
        Decimal::ZERO
    } else if closed_qty >= prev_abs {
        prev.used_margin_usd
    } else {
        prev.used_margin_usd * (closed_qty / prev_abs)
    };
    let realized_pnl = if prev.avg_entry_price <= Decimal::ZERO {
        Decimal::ZERO
    } else if prev.signed_qty > Decimal::ZERO {
        closed_qty * (fill_price - prev.avg_entry_price)
    } else {
        closed_qty * (prev.avg_entry_price - fill_price)
    };

    if rem_open_qty <= dec!(0.0000001) {
        let new_qty = prev.signed_qty + signed_fill;
        let rem_used = (prev.used_margin_usd - released_margin).max(Decimal::ZERO);
        let next_avail = (clean_avail + released_margin + realized_pnl - clean_fee).max(Decimal::ZERO);
        return (
            PerpPositionMarginState {
                signed_qty: new_qty,
                avg_entry_price: if new_qty.abs() <= dec!(0.0000001) {
                    Decimal::ZERO
                } else {
                    prev.avg_entry_price
                },
                used_margin_usd: rem_used,
            },
            next_avail,
        );
    }

    let avail_mid = (clean_avail + prev.used_margin_usd + realized_pnl - clean_fee).max(Decimal::ZERO);
    let desired_flip_margin = (rem_open_qty * fill_price) / lev;
    let actual_flip_margin = desired_flip_margin.min(avail_mid).max(Decimal::ZERO);
    let next_avail = avail_mid - actual_flip_margin;
    let new_qty = if signed_fill > Decimal::ZERO {
        rem_open_qty
    } else {
        -rem_open_qty
    };
    (
        PerpPositionMarginState {
            signed_qty: new_qty,
            avg_entry_price: fill_price,
            used_margin_usd: actual_flip_margin,
        },
        next_avail,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{FeedSource, OrderBookSnapshot, PriceLevel};

    #[test]
    fn subaccount_isolation_perp_exclusivity_quota_and_hot_book_slots_work() {
        let store = MarketStore::new();
        let sym_id = store
            .symbol_interner()
            .intern("BTC/USDT")
            .expect("intern symbol");
        let snap = OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel {
                price: dec!(65000),
                quantity: dec!(2.5),
            }],
            asks: vec![PriceLevel {
                price: dec!(65001),
                quantity: dec!(3.0),
            }],
            timestamp_ms: 1_780_000_000_000,
            sequence: 42,
            source: FeedSource::LiveWs,
        };
        store.update_book(snap);
        let fast = store
            .get_book_by_id(ExchangeId::Binance, sym_id, InstrumentType::Perp)
            .expect("lock-free hot slot hit");
        assert_eq!(fast.best_bid().unwrap().price, dec!(65000));

        let portfolio =
            AccountPortfolio::new_paper(&PaperConfig::sandbox_default(), &ExchangeId::ALL);
        portfolio.replace_account_spot_balances(
            "acc-alpha",
            ExchangeId::Binance,
            HashMap::from([("USDT".to_string(), dec!(12000))]),
        );
        portfolio.replace_account_spot_balances(
            "acc-beta",
            ExchangeId::Binance,
            HashMap::from([("USDT".to_string(), dec!(3000))]),
        );
        assert_eq!(
            portfolio.spot_balance_for_account("acc-alpha", ExchangeId::Binance, "USDT"),
            dec!(12000)
        );
        assert_eq!(
            portfolio.spot_balance_for_account("acc-beta", ExchangeId::Binance, "USDT"),
            dec!(3000)
        );
        assert_eq!(portfolio.spot_balance(ExchangeId::Binance, "USDT"), dec!(15000));

        let leg_key = vec![("acc-alpha".to_string(), ExchangeId::Binance, "BTC/USDT".to_string())];
        // 1. 策略 1 抢占在途期间，策略 2 必须礼让被拒
        let guard_1 = portfolio
            .try_acquire_perp_entry_slots(&leg_key, "inst-1", |_, _, _, _| true, |_, _, _| None)
            .expect("first strategy acquires dynamic perp slot");
        assert_eq!(
            portfolio.try_acquire_perp_entry_slots(
                &leg_key,
                "inst-2",
                |_, _, _, _| true,
                |_, _, _| None,
            ).unwrap_err(),
            "inst-1",
            "second strategy on same subaccount + contract must be blocked while inst-1 is in flight"
        );
        // 2. 策略 1 零成交 Drop guard 后，槽位立即释放，策略 2 成功抢占
        drop(guard_1);
        assert_eq!(portfolio.active_perp_slot_owner("acc-alpha", ExchangeId::Binance, "BTC/USDT"), None);
        let guard_2 = portfolio
            .try_acquire_perp_entry_slots(&leg_key, "inst-2", |_, _, _, _| true, |_, _, _| None)
            .expect("after zero-fill drop, inst-2 can acquire");
        // 3. 策略 2 成交后标记持仓打开，即使 Drop guard 槽位仍保持独占锁定
        portfolio.mark_perp_slot_position_open("acc-alpha", ExchangeId::Binance, "BTC/USDT", "inst-2");
        drop(guard_2);
        assert_eq!(
            portfolio.active_perp_slot_owner("acc-alpha", ExchangeId::Binance, "BTC/USDT").as_deref(),
            Some("inst-2")
        );
        assert_eq!(
            portfolio.try_acquire_perp_entry_slots(
                &leg_key,
                "inst-1",
                |_, _, _, _| true,
                |_, _, _| None,
            ).unwrap_err(),
            "inst-2",
            "slot must remain locked while inst-2 has an open position"
        );
        // 4. 策略 2 平仓后（回调返回 false），策略 1 立即自愈抢占成功
        let guard_1_again = portfolio
            .try_acquire_perp_entry_slots(&leg_key, "inst-1", |_, _, _, _| false, |_, _, _| None)
            .expect("after inst-2 closes position, inst-1 can reclaim slot");
        drop(guard_1_again);
        // 5. 主动 release_perp_slot_position 也可立即释放槽位
        portfolio.mark_perp_slot_position_open("acc-alpha", ExchangeId::Binance, "BTC/USDT", "inst-1");
        portfolio.release_perp_slot_position("acc-alpha", ExchangeId::Binance, "BTC/USDT", Some("inst-1"));
        assert_eq!(portfolio.active_perp_slot_owner("acc-alpha", ExchangeId::Binance, "BTC/USDT"), None);

        assert!(AccountPortfolio::validate_strategy_quota_slice(
            dec!(5000),
            dec!(4200),
            dec!(1000)
        )
        .is_err());
        assert!(
            AccountPortfolio::validate_strategy_quota_slice(dec!(5000), dec!(3500), dec!(1000))
                .is_ok()
        );
        assert!(
            AccountPortfolio::validate_strategy_quota_slice(Decimal::ZERO, Decimal::ZERO, dec!(100))
                .is_err(),
            "zero allocated_capital_usd must fail-closed instead of granting infinite quota"
        );
    }

    #[test]
    fn market_store_reconnect_seq_reset_depeg_fail_closed_bbo_l2_and_velocity_invariants() {
        use crate::market::store::BboUpdate;
        use crate::subscription::{DepthTier, PushSpeed, SubscriptionGovernor, SubscriptionTopic};
        use chrono::Utc;
        use std::collections::BTreeSet;

        let store = MarketStore::new();
        let t0 = 1_780_000_000_000i64;

        // 1. 写入高序列号盘口 (seq=50_000)，随后模拟 WS 断线 3 秒重连后序列号归 1：新盘口必须立即生效，绝不能被 try_backfill_deeper_levels 冻结旧 BBO！
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Hyperliquid,
            symbol: "ETH/USDT".to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![
                PriceLevel::new(dec!(3000), dec!(10)),
                PriceLevel::new(dec!(2999), dec!(15)),
            ],
            asks: vec![
                PriceLevel::new(dec!(3001), dec!(10)),
                PriceLevel::new(dec!(3002), dec!(15)),
            ],
            timestamp_ms: t0,
            sequence: 50_000,
            source: FeedSource::LiveWs,
        });
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Hyperliquid,
            symbol: "ETH/USDT".to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(dec!(3150), dec!(8))],
            asks: vec![PriceLevel::new(dec!(3151), dec!(8))],
            timestamp_ms: t0 + 3_000,
            sequence: 1,
            source: FeedSource::LiveWs,
        });
        let post_reconnect = store
            .get_book(ExchangeId::Hyperliquid, "ETH/USDT", InstrumentType::Perp)
            .unwrap();
        assert_eq!(post_reconnect.best_bid().unwrap().price, dec!(3150));
        assert_eq!(post_reconnect.timestamp_ms, t0 + 3_000);

        // 2. BBO 价格改善时，原第 1 档必须被完整保留为第 2 档深度（修复 .skip(1) 误删第 2 档 Bug）
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![
                PriceLevel::new(dec!(150.00), dec!(20)),
                PriceLevel::new(dec!(149.90), dec!(30)),
            ],
            asks: vec![
                PriceLevel::new(dec!(150.20), dec!(20)),
                PriceLevel::new(dec!(150.30), dec!(30)),
            ],
            timestamp_ms: t0,
            sequence: 10,
            source: FeedSource::LiveWs,
        });
        store.update_bbo(BboUpdate {
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT",
            instrument: InstrumentType::Spot,
            best_bid: PriceLevel::new(dec!(150.05), dec!(5)),
            best_ask: PriceLevel::new(dec!(150.15), dec!(5)),
            timestamp_ms: t0 + 50,
            sequence: 11,
        });
        let merged = store
            .get_book(ExchangeId::Binance, "SOL/USDT", InstrumentType::Spot)
            .unwrap();
        assert_eq!(merged.bids[0].price, dec!(150.05));
        assert_eq!(
            merged.bids[1].price,
            dec!(150.00),
            "former best bid must become level 2 when BBO improves"
        );
        assert_eq!(merged.asks[0].price, dec!(150.15));
        assert_eq!(merged.asks[1].price, dec!(150.20));

        // 3. O(1) 无锁主盘峰值速率桶必须在多帧价格跳变后返回精确 bps/s，且交叉盘/空盘口立即清空快照
        store.update_bbo(BboUpdate {
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT",
            instrument: InstrumentType::Spot,
            best_bid: PriceLevel::new(dec!(151.55), dec!(5)),
            best_ask: PriceLevel::new(dec!(151.65), dec!(5)),
            timestamp_ms: t0 + 550,
            sequence: 12,
        });
        let vel = store
            .peak_anchor_velocity_bps_per_sec(t0 + 550)
            .expect("lock-free velocity bucket populated");
        assert!(vel > dec!(100));

        // 交叉盘到达时必须立即清空陈旧快照（Fail-Closed）
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel::new(dec!(152.00), dec!(1))],
            asks: vec![PriceLevel::new(dec!(151.00), dec!(1))],
            timestamp_ms: t0 + 600,
            sequence: 13,
            source: FeedSource::LiveWs,
        });
        assert!(store
            .get_book(ExchangeId::Binance, "SOL/USDT", InstrumentType::Spot)
            .is_none());

        // 4. USDC 脱锚 (0.88) 与 ETH/BTC 缺失 BTC/USDT 汇率时必须严格返回 None (Fail-Closed，严禁回退 $1.00！)
        let fx_store = MarketStore::new();
        assert!(
            fx_store.try_quote_to_usd("ETH/BTC", dec!(1.0)).is_none(),
            "missing BTC/USDT must NEVER value 1 BTC at $1.00"
        );
        fx_store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "USDC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel::new(dec!(0.879), dec!(1000))],
            asks: vec![PriceLevel::new(dec!(0.881), dec!(1000))],
            timestamp_ms: Utc::now().timestamp_millis(),
            sequence: 1,
            source: FeedSource::Simulated,
        });
        assert!(
            fx_store
                .try_usdc_to_usdt_rate_at(Utc::now().timestamp_millis())
                .is_none(),
            "SVB-style 0.88 USDC depeg must fail-closed (None), never 1.00"
        );
        assert!(fx_store.try_quote_to_usd("BTC/USDC", dec!(1000)).is_none());

        // 5. SubscriptionGovernor 共享原生 WS 频道引用计数：Bybit L2Top5 -> L2Top20 共享 `orderbook.50.BTCUSDT` 时不得产生退订指令
        let gov = SubscriptionGovernor::default();
        let t_top5 = SubscriptionTopic::new(
            ExchangeId::Bybit,
            "BTC/USDT",
            InstrumentType::Perp,
            DepthTier::L2Top5,
            PushSpeed::Ms100,
        );
        let t_top20 = SubscriptionTopic::new(
            ExchangeId::Bybit,
            "BTC/USDT",
            InstrumentType::Perp,
            DepthTier::L2Top20,
            PushSpeed::Ms100,
        );
        assert_eq!(t_top5.native_channel, t_top20.native_channel);
        let _ = gov.reconcile_desired_topics(BTreeSet::from([t_top5]), 10);
        let (_, safe_removed) = gov.reconcile_desired_topics(BTreeSet::from([t_top20]), 10);
        assert!(
            safe_removed.is_empty(),
            "upgrading depth tier on shared native channel must not emit UNSUBSCRIBE"
        );

        // 6. AccountPortfolio 严格实盘未水合归零、缺失价格持仓估值 Fail-Closed 与在途单倍核算
        let live_pf = AccountPortfolio::new_paper(&PaperConfig::sandbox_default(), &ExchangeId::ALL);
        assert_eq!(live_pf.spot_balance(ExchangeId::Binance, "USDT"), dec!(50000));
        live_pf.set_live_mode_strict(true);
        assert_eq!(
            live_pf.spot_balance(ExchangeId::Binance, "USDT"),
            Decimal::ZERO,
            "strict live mode must never expose fake PaperConfig balances before reconciliation"
        );
        live_pf.sync_live_perp_positions(&[(ExchangeId::Okx, "AVAX/USDT".to_string(), dec!(10))]);
        let empty_store = MarketStore::new();
        assert!(
            live_pf
                .confirmed_total_perp_exposure_usd(&empty_store)
                .is_err(),
            "open perp position with missing mark price must fail-closed instead of valuing at $0"
        );
    }

    #[test]
    fn concurrent_5_shards_inflight_exposure_never_breaches_ceiling_no_toctou_cancellation() {
        use std::sync::Barrier;

        let store = MarketStore::new();
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(dec!(59999), dec!(10))],
            asks: vec![PriceLevel::new(dec!(60001), dec!(10))],
            timestamp_ms: 1_780_000_000_000,
            sequence: 1,
            source: FeedSource::LiveWs,
        });

        let pf = AccountPortfolio::new_live();
        // 已确认实仓 $60,000 (1 BTC @ $60,000)，全局上限 $100,000
        pf.replace_account_perp_positions(
            "acc-1",
            ExchangeId::Binance,
            HashMap::from([("BTC/USDT".to_string(), dec!(1))]),
        );
        assert_eq!(pf.confirmed_total_gross_exposure_usd(&store).unwrap(), dec!(60000));

        let barrier = Arc::new(Barrier::new(5));
        let mut handles = Vec::new();
        for i in 0..5 {
            let b = Arc::clone(&barrier);
            let pf_c = pf.clone();
            let store_c = store.clone();
            handles.push(std::thread::spawn(move || {
                b.wait();
                let key = format!("shard-order-{i}");
                pf_c.try_reserve_inflight_exposure(
                    &store_c,
                    InflightExposureReservationSpec {
                        reservation_key: Some(&key),
                        instance_id: Some("inst-alpha"),
                        strategy_key: Some("spatial_taker"),
                        allocated_capital_usd: dec!(200000),
                        current_instance_exposure_usd: dec!(60000),
                        order_notional_usd: dec!(20000),
                        perp_notional_usd: dec!(20000),
                        max_total_perp_exposure_usd: Some(dec!(100000)),
                        ..Default::default()
                    },
                )
            }));
        }

        let guards: Vec<PortfolioInflightReservationGuard> = handles
            .into_iter()
            .filter_map(|h| h.join().unwrap().ok())
            .collect();
        assert_eq!(
            guards.len(),
            2,
            "5 concurrent $20k shards on $60k confirmed / $100k ceiling must admit AT MOST 2 ($100k total)"
        );
        assert_eq!(pf.try_total_gross_exposure_usd(&store).unwrap(), dec!(100000));

        drop(guards);
        assert_eq!(pf.try_total_gross_exposure_usd(&store).unwrap(), dec!(60000));
    }

    #[test]
    fn same_venue_two_subaccounts_long_short_5_btc_gross_exposure_is_10_btc_not_zero() {
        let store = MarketStore::new();
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(dec!(59999), dec!(20))],
            asks: vec![PriceLevel::new(dec!(60001), dec!(20))],
            timestamp_ms: 1_780_000_000_000,
            sequence: 1,
            source: FeedSource::LiveWs,
        });

        let pf = AccountPortfolio::new_live();
        pf.replace_account_perp_positions(
            "sub-long",
            ExchangeId::Binance,
            HashMap::from([("BTC/USDT".to_string(), dec!(5))]),
        );
        pf.replace_account_perp_positions(
            "sub-short",
            ExchangeId::Binance,
            HashMap::from([("BTC/USDT".to_string(), dec!(-5))]),
        );

        assert_eq!(pf.perp_gross_position(ExchangeId::Binance, "BTC/USDT"), dec!(10));
        assert_eq!(pf.perp_net_delta_position(ExchangeId::Binance, "BTC/USDT"), Decimal::ZERO);
        assert_eq!(
            pf.confirmed_total_perp_exposure_usd(&store).unwrap(),
            dec!(600000),
            "subaccount A +5 BTC and subaccount B -5 BTC must report 10 BTC ($600k) gross exposure, never $0"
        );
        let conc = pf.try_concentration_snapshot(&store).unwrap();
        assert_eq!(conc.by_symbol_gross_usd.get("BTC").copied(), Some(dec!(600000)));
        assert_eq!(
            conc.by_venue_gross_usd.get(&ExchangeId::Binance).copied(),
            Some(dec!(600000))
        );
        assert_eq!(conc.net_directional_usd, Decimal::ZERO);
    }

    #[test]
    fn subaccount_spot_margin_and_3d_concentration_atomic_inflight_and_hyperliquid_usdc_accounting() {
        let store = MarketStore::new();
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "ETH/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel::new(dec!(2999), dec!(50))],
            asks: vec![PriceLevel::new(dec!(3001), dec!(50))],
            timestamp_ms: 1_780_000_000_000,
            sequence: 1,
            source: FeedSource::LiveWs,
        });

        let pf = AccountPortfolio::new_live();
        pf.replace_account_spot_balances(
            "acc-spot",
            ExchangeId::Binance,
            HashMap::from([("ETH".to_string(), dec!(2.5))]),
        );

        // 1. 子账户现货卖单在途冻结后 available_spot_balance_for_account 精确扣减，第二笔超卖被原子拦截
        let g1 = pf
            .try_reserve_inflight_exposure(
                &store,
                InflightExposureReservationSpec {
                    reservation_key: Some("ord-sell-eth-1"),
                    instance_id: Some("inst-spot"),
                    strategy_key: Some("strat-alpha"),
                    allocated_capital_usd: dec!(50000),
                    current_instance_exposure_usd: Decimal::ZERO,
                    order_notional_usd: dec!(6000),
                    perp_notional_usd: Decimal::ZERO,
                    max_venue_symbol_strategy_exposure_usd: Some(dec!(10000)),
                    leg_demands: vec![InflightLegResourceDemand {
                        account_id: "acc-spot".to_string(),
                        exchange: ExchangeId::Binance,
                        symbol: "ETH/USDT".to_string(),
                        instrument: InstrumentType::Spot,
                        side: Side::Sell,
                        spot_freeze: Some(("ETH".to_string(), dec!(1.0))),
                        perp_margin_freeze: None,
                        leg_gross_usd: dec!(6000),
                        leg_signed_directional_usd: dec!(-6000),
                    }],
                    ..Default::default()
                },
            )
            .expect("first 1.0 ETH spot sell reserves cleanly");
        assert_eq!(
            pf.available_spot_balance_for_account("acc-spot", ExchangeId::Binance, "ETH"),
            dec!(1.5)
        );
        // 超卖 2.0 ETH 必须拒绝
        assert!(pf
            .try_reserve_inflight_exposure(
                &store,
                InflightExposureReservationSpec {
                    leg_demands: vec![InflightLegResourceDemand {
                        account_id: "acc-spot".to_string(),
                        exchange: ExchangeId::Binance,
                        symbol: "ETH/USDT".to_string(),
                        instrument: InstrumentType::Spot,
                        side: Side::Sell,
                        spot_freeze: Some(("ETH".to_string(), dec!(2.0))),
                        perp_margin_freeze: None,
                        leg_gross_usd: dec!(3000),
                        leg_signed_directional_usd: dec!(-3000),
                    }],
                    ..Default::default()
                },
            )
            .is_err());

        // 同三维 (Binance, ETH, strat-alpha) 再加 $6,000 ($6k + $6k = $12k > $10k) 必须因 3D 集中度上限被拦截
        assert!(pf
            .try_reserve_inflight_exposure(
                &store,
                InflightExposureReservationSpec {
                    strategy_key: Some("strat-alpha"),
                    max_venue_symbol_strategy_exposure_usd: Some(dec!(10000)),
                    leg_demands: vec![InflightLegResourceDemand {
                        account_id: "acc-spot".to_string(),
                        exchange: ExchangeId::Binance,
                        symbol: "ETH/USDT".to_string(),
                        instrument: InstrumentType::Spot,
                        side: Side::Sell,
                        spot_freeze: Some(("ETH".to_string(), dec!(0.5))),
                        perp_margin_freeze: None,
                        leg_gross_usd: dec!(6000),
                        leg_signed_directional_usd: dec!(-6000),
                    }],
                    ..Default::default()
                },
            )
            .is_err());

        assert!(pf.release_inflight_reservation_by_key("ord-sell-eth-1"));
        assert_eq!(
            pf.available_spot_balance_for_account("acc-spot", ExchangeId::Binance, "ETH"),
            dec!(2.5)
        );
        drop(g1);

        // 2. Hyperliquid 永续开平仓严格以 USDC 结算（3x 杠杆，复式守恒：10000 + 30 - 1.5 - 1.5 = 10027 USDC）
        pf.replace_account_spot_balances(
            "hl-sub-1",
            ExchangeId::Hyperliquid,
            HashMap::from([("USDC".to_string(), dec!(10000))]),
        );
        pf.apply_account_fill_with_leverage(
            Some("hl-sub-1"),
            ExchangeId::Hyperliquid,
            "ETH/USDT",
            InstrumentType::Perp,
            Side::Buy,
            dec!(1.0),
            dec!(3000),
            dec!(1.50),
            Decimal::ZERO,
            dec!(3),
        );
        assert_eq!(
            pf.perp_used_margin_for_account("hl-sub-1", ExchangeId::Hyperliquid),
            dec!(1000)
        );
        assert_eq!(
            pf.spot_balance_for_account("hl-sub-1", ExchangeId::Hyperliquid, "USDC"),
            dec!(8998.50)
        );
        assert_eq!(
            pf.spot_balance_for_account("hl-sub-1", ExchangeId::Hyperliquid, "USDT"),
            Decimal::ZERO
        );

        pf.apply_account_fill_with_leverage(
            Some("hl-sub-1"),
            ExchangeId::Hyperliquid,
            "ETH/USDT",
            InstrumentType::Perp,
            Side::Sell,
            dec!(1.0),
            dec!(3030),
            dec!(1.50),
            Decimal::ZERO,
            dec!(3),
        );
        assert_eq!(
            pf.perp_used_margin_for_account("hl-sub-1", ExchangeId::Hyperliquid),
            Decimal::ZERO
        );
        assert_eq!(
            pf.spot_balance_for_account("hl-sub-1", ExchangeId::Hyperliquid, "USDC"),
            dec!(10027.00)
        );
    }

    #[test]
    fn l2_invalidate_book_blocks_l1_bbo_revival_and_simulated_enforces_5000ms_causal_freshness() {
        use crate::market::store::BboUpdate;

        let store = MarketStore::new();
        let t0 = 1_780_000_000_000i64;

        // 1. 多档 L2 流接管后断序 invalidate_book：在多档 L2 快照到达前，1 档 BBO 严禁写活残缺盘口！
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Okx,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![
                PriceLevel::new(dec!(95000), dec!(2)),
                PriceLevel::new(dec!(94999), dec!(5)),
            ],
            asks: vec![
                PriceLevel::new(dec!(95001), dec!(2)),
                PriceLevel::new(dec!(95002), dec!(5)),
            ],
            timestamp_ms: t0,
            sequence: 100,
            source: FeedSource::LiveWs,
        });
        assert!(store
            .get_book(ExchangeId::Okx, "BTC/USDT", InstrumentType::Perp)
            .is_some());

        store.invalidate_book(
            ExchangeId::Okx,
            "BTC/USDT",
            InstrumentType::Perp,
            "sequence_gap_detected",
        );
        assert!(store.is_awaiting_l2_resync(
            ExchangeId::Okx,
            "BTC/USDT",
            InstrumentType::Perp
        ));
        assert!(store
            .get_book(ExchangeId::Okx, "BTC/USDT", InstrumentType::Perp)
            .is_none());

        // 1 档 L1 BBO 到达：必须被围栏拦截，盘口保持 None！
        store.update_bbo(BboUpdate {
            exchange: ExchangeId::Okx,
            symbol: "BTC/USDT",
            instrument: InstrumentType::Perp,
            best_bid: PriceLevel::new(dec!(95010), dec!(1)),
            best_ask: PriceLevel::new(dec!(95011), dec!(1)),
            timestamp_ms: t0 + 50,
            sequence: 101,
        });
        assert!(store
            .get_book(ExchangeId::Okx, "BTC/USDT", InstrumentType::Perp)
            .is_none());

        // 合法的多档 L2 重同步快照到达：围栏自动解除并恢复盘口！
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Okx,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![
                PriceLevel::new(dec!(95020), dec!(3)),
                PriceLevel::new(dec!(95019), dec!(6)),
            ],
            asks: vec![
                PriceLevel::new(dec!(95021), dec!(3)),
                PriceLevel::new(dec!(95022), dec!(6)),
            ],
            timestamp_ms: t0 + 120,
            sequence: 200,
            source: FeedSource::LiveWs,
        });
        assert!(!store.is_awaiting_l2_resync(
            ExchangeId::Okx,
            "BTC/USDT",
            InstrumentType::Perp
        ));
        assert_eq!(
            store
                .get_book(ExchangeId::Okx, "BTC/USDT", InstrumentType::Perp)
                .unwrap()
                .best_bid()
                .unwrap()
                .price,
            dec!(95020)
        );

        // 2. FeedSource::Simulated 严格执行 5,000ms 因果新鲜度（绝不允许 62 分钟放宽，也绝不允许未来时间戳前视！）
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Bybit,
            symbol: "ETH/USDT".to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(dec!(3200), dec!(10))],
            asks: vec![PriceLevel::new(dec!(3201), dec!(10))],
            timestamp_ms: t0,
            sequence: 1,
            source: FeedSource::Simulated,
        });
        assert!(store
            .get_fresh_strategy_book(ExchangeId::Bybit, "ETH/USDT", InstrumentType::Perp, t0 + 4_999, false)
            .is_some());
        assert!(
            store
                .get_fresh_strategy_book(
                    ExchangeId::Bybit,
                    "ETH/USDT",
                    InstrumentType::Perp,
                    t0 + 5_001,
                    false
                )
                .is_none(),
            "Simulated book older than 5,000ms against reference_now_ms must be rejected"
        );
        assert!(
            store
                .get_fresh_strategy_book(
                    ExchangeId::Bybit,
                    "ETH/USDT",
                    InstrumentType::Perp,
                    t0 - 1,
                    false
                )
                .is_none(),
            "Simulated future book ahead of reference_now_ms must be rejected (no lookahead)"
        );
    }

    #[test]
    fn r2_perp_margin_double_entry_conservation_non_usd_quote_fee_and_future_fx_block() {
        let now_ms = 1_780_000_000_000i64;
        let pf = AccountPortfolio::new_live();

        // 1. 5x 杠杆永续开平仓与不足额可用保证金严格 1:1 复式守恒（零幽灵印钞）
        pf.replace_account_perp_collateral("acc-perp-5x", ExchangeId::Binance, dec!(300));
        // 5x 杠杆开 $1,500 名义仓位（1.5 ETH @ $1,000），初始保证金 = $300，手续费 = $0
        pf.apply_account_fill_with_leverage(
            Some("acc-perp-5x"),
            ExchangeId::Binance,
            "ETH/USDT",
            InstrumentType::Perp,
            Side::Buy,
            dec!(1.5),
            dec!(1000),
            Decimal::ZERO,
            Decimal::ZERO,
            dec!(5),
        );
        assert_eq!(
            pf.perp_collateral_for_account("acc-perp-5x", ExchangeId::Binance),
            Some(Decimal::ZERO)
        );
        assert_eq!(
            pf.perp_used_margin_for_account("acc-perp-5x", ExchangeId::Binance),
            dec!(300)
        );

        // 对账水合 replace_account_perp_positions 不得抹零 avg_entry_price 与 used_margin_usd！
        pf.replace_account_perp_positions(
            "acc-perp-5x",
            ExchangeId::Binance,
            HashMap::from([("ETH/USDT".to_string(), dec!(1.5))]),
        );
        assert_eq!(
            pf.perp_used_margin_for_account("acc-perp-5x", ExchangeId::Binance),
            dec!(300),
            "hydration must preserve used_margin_usd for surviving same-direction position"
        );
        assert_eq!(
            pf.perp_position_entry_price_for_account("acc-perp-5x", ExchangeId::Binance, "ETH/USDT"),
            Some(dec!(1000)),
            "hydration must preserve avg_entry_price for surviving same-direction position"
        );

        // 平仓归零（原价 $1,000）：释放保证金必须严格等于 $300，绝不能印出 $1,500！
        pf.apply_account_fill_with_leverage(
            Some("acc-perp-5x"),
            ExchangeId::Binance,
            "ETH/USDT",
            InstrumentType::Perp,
            Side::Sell,
            dec!(1.5),
            dec!(1000),
            Decimal::ZERO,
            Decimal::ZERO,
            dec!(5),
        );
        assert_eq!(
            pf.perp_collateral_for_account("acc-perp-5x", ExchangeId::Binance),
            Some(dec!(300))
        );
        assert_eq!(
            pf.perp_used_margin_for_account("acc-perp-5x", ExchangeId::Binance),
            Decimal::ZERO
        );

        // 即使误按 1x 传入在 $300 可用保证金上开 $1,500 仓位，actual_locked_margin 也硬钳位至 $300，平仓后可用保证金仍为 $300（绝不印出 300% 幽灵保证金）！
        pf.apply_account_fill_with_leverage(
            Some("acc-perp-5x"),
            ExchangeId::Binance,
            "ETH/USDT",
            InstrumentType::Perp,
            Side::Buy,
            dec!(1.5),
            dec!(1000),
            Decimal::ZERO,
            Decimal::ZERO,
            Decimal::ONE,
        );
        assert_eq!(
            pf.perp_used_margin_for_account("acc-perp-5x", ExchangeId::Binance),
            dec!(300)
        );
        pf.apply_account_fill_with_leverage(
            Some("acc-perp-5x"),
            ExchangeId::Binance,
            "ETH/USDT",
            InstrumentType::Perp,
            Side::Sell,
            dec!(1.5),
            dec!(1000),
            Decimal::ZERO,
            Decimal::ZERO,
            Decimal::ONE,
        );
        assert_eq!(
            pf.perp_collateral_for_account("acc-perp-5x", ExchangeId::Binance),
            Some(dec!(300)),
            "closing position with clamped collateral must never print phantom margin"
        );

        // 2. 非 USD 计价现货卖单（ETH/BTC 卖出 10 ETH @ 0.05 BTC，BTC=$100,000，手续费 $50 = 0.0005 BTC）
        pf.replace_account_spot_balances(
            "acc-tri",
            ExchangeId::Binance,
            HashMap::from([("ETH".to_string(), dec!(10))]),
        );
        // 缺失汇率时必须 Fail-Closed 报错，绝不能从 0.5 BTC 中减去 50 USD！
        assert!(pf
            .try_apply_account_fill_with_leverage_and_fx(
                Some("acc-tri"),
                ExchangeId::Binance,
                "ETH/BTC",
                InstrumentType::Spot,
                Side::Sell,
                dec!(10),
                dec!(0.05),
                dec!(50),
                Decimal::ZERO,
                Decimal::ONE,
                None,
            )
            .is_err());
        assert_eq!(
            pf.spot_balance_for_account("acc-tri", ExchangeId::Binance, "ETH"),
            dec!(10)
        );

        // 挂载 MarketStore（先测试未来时间戳盘口被 estimate_usd_price_at 严格拦截）
        let store = MarketStore::new();
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel::new(dec!(99999), dec!(5))],
            asks: vec![PriceLevel::new(dec!(100001), dec!(5))],
            timestamp_ms: now_ms + 5_000,
            sequence: 1,
            source: FeedSource::LiveWs,
        });
        assert!(
            store.estimate_usd_price_at("BTC", now_ms).is_none(),
            "future timestamp book must be blocked from FX estimation"
        );

        // 提供有效 quote_to_usd_fx = $100,000 -> 卖得 0.5 BTC，扣除 50 / 100,000 = 0.0005 BTC -> 净得 0.4995 BTC
        pf.try_apply_account_fill_with_leverage_and_fx(
            Some("acc-tri"),
            ExchangeId::Binance,
            "ETH/BTC",
            InstrumentType::Spot,
            Side::Sell,
            dec!(10),
            dec!(0.05),
            dec!(50),
            Decimal::ZERO,
            Decimal::ONE,
            Some(dec!(100000)),
        )
        .expect("valid quote_to_usd_fx converts USD fee to native BTC");
        assert_eq!(
            pf.spot_balance_for_account("acc-tri", ExchangeId::Binance, "ETH"),
            Decimal::ZERO
        );
        assert_eq!(
            pf.spot_balance_for_account("acc-tri", ExchangeId::Binance, "BTC"),
            dec!(0.4995)
        );
    }

    #[test]
    fn r5_hyperliquid_spot_usdt0_settles_in_usdt_and_unified_cash_pool_prevents_double_spend() {
        let now_ms = 1_780_000_500_000i64;
        let store = MarketStore::new();
        // USDC/USDT slightly below 1.00 (0.998) to detect any erroneous USDC->USDT FX scaling on HL Spot */USDT
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "USDC/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel::new(dec!(0.9979), dec!(10_000))],
            asks: vec![PriceLevel::new(dec!(0.9981), dec!(10_000))],
            timestamp_ms: now_ms,
            sequence: 1,
            source: FeedSource::LiveWs,
        });
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Hyperliquid,
            symbol: "HYPE/USDT".to_string(),
            instrument: InstrumentType::Spot,
            bids: vec![PriceLevel::new(dec!(24.99), dec!(500))],
            asks: vec![PriceLevel::new(dec!(25.01), dec!(500))],
            timestamp_ms: now_ms,
            sequence: 1,
            source: FeedSource::LiveWs,
        });
        assert_eq!(
            store.estimate_usd_price_at("HYPE", now_ms),
            Some(dec!(25.00)),
            "Hyperliquid Spot */USDT (USDT0) book is natively USDT-quoted and must NOT be scaled by USDC->USDT FX"
        );

        let pf = AccountPortfolio::new_live().with_market_store(store.clone());
        pf.replace_account_spot_balances(
            "hl-spot-acc",
            ExchangeId::Hyperliquid,
            HashMap::from([
                ("USDT".to_string(), dec!(1_000)),
                ("USDC".to_string(), dec!(500)),
            ]),
        );
        // Hyperliquid Spot HYPE/USDT (HYPE/USDT0) buy & sell must debit/credit USDT, never USDC!
        pf.apply_account_fill_with_leverage_and_fx(
            Some("hl-spot-acc"),
            ExchangeId::Hyperliquid,
            "HYPE/USDT",
            InstrumentType::Spot,
            Side::Buy,
            dec!(10),
            dec!(25),
            dec!(0.25),
            dec!(0.01),
            Decimal::ONE,
            Some(Decimal::ONE),
        );
        assert_eq!(
            pf.spot_balance_for_account("hl-spot-acc", ExchangeId::Hyperliquid, "USDT"),
            dec!(750),
            "Hyperliquid Spot HYPE/USDT buy must debit USDT, not USDC"
        );
        assert_eq!(
            pf.spot_balance_for_account("hl-spot-acc", ExchangeId::Hyperliquid, "USDC"),
            dec!(500),
            "Hyperliquid Spot HYPE/USDT buy must leave USDC untouched"
        );
        assert_eq!(
            pf.spot_balance_for_account("hl-spot-acc", ExchangeId::Hyperliquid, "HYPE"),
            dec!(9.99)
        );
        pf.apply_account_fill_with_leverage_and_fx(
            Some("hl-spot-acc"),
            ExchangeId::Hyperliquid,
            "HYPE/USDT",
            InstrumentType::Spot,
            Side::Sell,
            dec!(4),
            dec!(25),
            dec!(0.10),
            Decimal::ZERO,
            Decimal::ONE,
            Some(Decimal::ONE),
        );
        assert_eq!(
            pf.spot_balance_for_account("hl-spot-acc", ExchangeId::Hyperliquid, "USDT"),
            dec!(849.90),
            "Hyperliquid Spot HYPE/USDT sell must credit USDT and deduct quote fee from USDT"
        );
        assert_eq!(
            pf.spot_balance_for_account("hl-spot-acc", ExchangeId::Hyperliquid, "USDC"),
            dec!(500)
        );

        // Unified Cash Pool (OKX UTA): $20,000 total cash - $9,500 used margin = $10,500 single free USDT bucket
        pf.clear_account_perp_collateral("okx-uta-1", ExchangeId::Okx);
        pf.replace_account_spot_balances(
            "okx-uta-1",
            ExchangeId::Okx,
            HashMap::from([("USDT".to_string(), dec!(10_500))]),
        );
        pf.replace_account_perp_positions_with_details(
            "okx-uta-1",
            ExchangeId::Okx,
            HashMap::from([(
                "BTC/USDT".to_string(),
                HydratedPerpPositionDetail {
                    signed_qty: dec!(1.0),
                    entry_price: Some(dec!(95_000)),
                    used_margin_usd: Some(dec!(9_500)),
                },
            )]),
        );
        assert_eq!(pf.perp_collateral_for_account("okx-uta-1", ExchangeId::Okx), None);
        assert_eq!(
            pf.available_spot_balance_for_account("okx-uta-1", ExchangeId::Okx, "USDT"),
            dec!(10_500)
        );
        assert_eq!(
            pf.available_perp_collateral_for_account("okx-uta-1", ExchangeId::Okx, "USDT"),
            dec!(10_500)
        );

        // Reserving $8,000 Spot Buy + $4,000 Perp Margin ($12,000 > $10,500) MUST fail-closed on unified pool!
        assert!(
            pf.try_reserve_inflight_exposure(
                &store,
                InflightExposureReservationSpec {
                    reservation_key: Some("uta-double-spend-attempt"),
                    instance_id: Some("inst-uta"),
                    allocated_capital_usd: dec!(50_000),
                    order_notional_usd: dec!(12_000),
                    perp_notional_usd: dec!(20_000),
                    leg_demands: vec![
                        InflightLegResourceDemand {
                            account_id: "okx-uta-1".to_string(),
                            exchange: ExchangeId::Okx,
                            symbol: "ETH/USDT".to_string(),
                            instrument: InstrumentType::Spot,
                            side: Side::Buy,
                            spot_freeze: Some(("USDT".to_string(), dec!(8_000))),
                            perp_margin_freeze: None,
                            leg_gross_usd: dec!(8_000),
                            leg_signed_directional_usd: dec!(8_000),
                        },
                        InflightLegResourceDemand {
                            account_id: "okx-uta-1".to_string(),
                            exchange: ExchangeId::Okx,
                            symbol: "ETH/USDT".to_string(),
                            instrument: InstrumentType::Perp,
                            side: Side::Sell,
                            spot_freeze: None,
                            perp_margin_freeze: Some(("USDT".to_string(), dec!(4_000))),
                            leg_gross_usd: dec!(20_000),
                            leg_signed_directional_usd: dec!(-20_000),
                        },
                    ],
                    ..Default::default()
                },
            )
            .is_err(),
            "Unified cash pool MUST block Spot Buy ($8k) + Perp Margin ($4k) exceeding $10.5k free USDT"
        );

        // Closing the 1.0 BTC Perp position at $95,000 (0 fee) releases $9,500 1:1 back into unified USDT -> exact $20,000!
        pf.apply_account_fill_with_leverage(
            Some("okx-uta-1"),
            ExchangeId::Okx,
            "BTC/USDT",
            InstrumentType::Perp,
            Side::Sell,
            dec!(1.0),
            dec!(95_000),
            Decimal::ZERO,
            Decimal::ZERO,
            dec!(10),
        );
        assert_eq!(
            pf.spot_balance_for_account("okx-uta-1", ExchangeId::Okx, "USDT"),
            dec!(20_000),
            "Closing UTA perp position must release $9,500 1:1 back to $20,000 total cash (zero money printing)"
        );
    }
}
