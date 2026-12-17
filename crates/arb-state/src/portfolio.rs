use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::RwLock;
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

#[derive(Clone)]
pub struct AccountPortfolio {
    inner: Arc<RwLock<PortfolioInner>>,
    /// 子账户级细粒度现货余额表：`(account_id, exchange, asset) -> qty`
    subaccount_spot: Arc<DashMap<(String, ExchangeId, String), Decimal>>,
    /// 子账户级细粒度永续净持仓表：`(account_id, exchange, symbol) -> signed_qty`
    subaccount_perp: Arc<DashMap<(String, ExchangeId, String), Decimal>>,
    /// 子账户级独立永续合约可用保证金（USD 折算）：`(account_id, exchange) -> collateral_usd`（严禁混同现货钱包与 Hyperliquid USDC 专户）
    subaccount_perp_collateral: Arc<DashMap<(String, ExchangeId), Decimal>>,
    /// 已注册或已水合的子账户集合：确保 `$0` 空子账户或未水合子账户绝不向上穿透盗用全交易所共享总资金池（Fail-Closed）。
    hydrated_subaccounts: Arc<DashMap<(String, ExchangeId), bool>>,
    /// 实盘模式标记：开启后若交易所级共享池尚未经真实对账水合，一律按 `0` 处理，严禁读取 `PaperConfig` 仿真假钱。
    live_mode_strict: Arc<AtomicBool>,
    hydrated_exchanges: Arc<DashMap<ExchangeId, bool>>,
    /// 同子账户下永续合约独占归属登记表：`(account_id, exchange, symbol) -> instance_id`（严禁两套策略在同一子账户碰撞同一永续合约）
    perp_contract_owners: Arc<DashMap<(String, ExchangeId, String), String>>,
    /// 单策略未决在途订单预扣名义敞口：`instance_id -> reserved_notional_usd`（按最坏在途敞口实时预扣，杜绝并发分片击穿配额）。
    inflight_instance_notional: Arc<DashMap<String, Decimal>>,
    /// 全节点未决在途永续订单预扣总名义敞口（与 `RiskEngine` 配合封死并发击穿 `max_total_exposure_usd`）。
    inflight_total_perp_notional: Arc<RwLock<Decimal>>,
    /// 全节点未决在途全品种（含纯现货与永续）总名义敞口，封死纯现货策略绕过全局总敞口上限。
    inflight_total_gross_notional: Arc<RwLock<Decimal>>,
}

/// 策略与全局未决在途名义敞口预扣 RAII 守卫：析构时自动归还在途预扣额度，确保异常退出或 panic 绝不泄漏冻结额度。
pub struct PortfolioInflightReservationGuard {
    portfolio: AccountPortfolio,
    instance_id: Option<String>,
    notional_usd: Decimal,
    perp_notional_usd: Decimal,
    gross_notional_usd: Decimal,
}

impl Drop for PortfolioInflightReservationGuard {
    fn drop(&mut self) {
        if let Some(ref inst_id) = self.instance_id {
            if self.notional_usd > Decimal::ZERO {
                if let Some(mut entry) = self.portfolio.inflight_instance_notional.get_mut(inst_id) {
                    *entry = (*entry - self.notional_usd).max(Decimal::ZERO);
                }
            }
        }
        if self.perp_notional_usd > Decimal::ZERO {
            let mut g = self.portfolio.inflight_total_perp_notional.write();
            *g = (*g - self.perp_notional_usd).max(Decimal::ZERO);
        }
        if self.gross_notional_usd > Decimal::ZERO {
            let mut g = self.portfolio.inflight_total_gross_notional.write();
            *g = (*g - self.gross_notional_usd).max(Decimal::ZERO);
        }
    }
}

struct PortfolioInner {
    spot_balances: HashMap<(ExchangeId, String), Decimal>,
    /// Paper 沙箱初始工作底仓基线（仅用于区分模拟预设底仓与真实成交敞口；实盘或已水合交易所恒为空）。
    paper_baseline_spot: HashMap<(ExchangeId, String), Decimal>,
    perp_positions: HashMap<(ExchangeId, String), Decimal>,
}

/// 最坏在途敞口原子预扣请求上下文（消除多组同类型 `Decimal` 位置参数混淆）。
#[derive(Debug, Clone, Copy)]
pub struct InflightExposureReservationSpec<'a> {
    pub instance_id: Option<&'a str>,
    pub allocated_capital_usd: Decimal,
    pub current_instance_exposure_usd: Decimal,
    pub order_notional_usd: Decimal,
    pub perp_notional_usd: Decimal,
    pub max_total_perp_exposure_usd: Option<Decimal>,
    pub current_total_perp_exposure_usd: Decimal,
}

impl AccountPortfolio {
    pub fn new_paper(paper_cfg: &PaperConfig, enabled_exchanges: &[ExchangeId]) -> Self {
        let portfolio = Self {
            inner: Arc::new(RwLock::new(PortfolioInner {
                spot_balances: HashMap::new(),
                paper_baseline_spot: HashMap::new(),
                perp_positions: HashMap::new(),
            })),
            subaccount_spot: Arc::new(DashMap::new()),
            subaccount_perp: Arc::new(DashMap::new()),
            subaccount_perp_collateral: Arc::new(DashMap::new()),
            hydrated_subaccounts: Arc::new(DashMap::new()),
            live_mode_strict: Arc::new(AtomicBool::new(false)),
            hydrated_exchanges: Arc::new(DashMap::new()),
            perp_contract_owners: Arc::new(DashMap::new()),
            inflight_instance_notional: Arc::new(DashMap::new()),
            inflight_total_perp_notional: Arc::new(RwLock::new(Decimal::ZERO)),
            inflight_total_gross_notional: Arc::new(RwLock::new(Decimal::ZERO)),
        };
        portfolio.reset_to_paper_config(paper_cfg, enabled_exchanges);
        portfolio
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

    /// 查询指定子账户已水合的独立永续合约可用保证金（USD）。
    pub fn perp_collateral_for_account(
        &self,
        account_id: &str,
        exchange: ExchangeId,
    ) -> Option<Decimal> {
        let acc_norm = account_id.trim().to_lowercase();
        if acc_norm.is_empty() || acc_norm == "venue-default" {
            return None;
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

    /// 原子替换指定子账户（`account_id`）的真实永续合约净头寸快照，并同步重算所属交易所聚合持仓视图。
    pub fn replace_account_perp_positions(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        signed_positions: HashMap<String, Decimal>,
    ) {
        let acc_norm = account_id.trim().to_lowercase();
        if !acc_norm.is_empty() && acc_norm != "venue-default" {
            self.hydrated_subaccounts
                .insert((acc_norm.clone(), exchange), true);
            self.hydrated_exchanges.insert(exchange, true);
        }
        self.subaccount_perp
            .retain(|(aid, ex, _), _| !(aid == &acc_norm && *ex == exchange));
        for (symbol, signed_qty) in signed_positions {
            if signed_qty.abs() > dec!(0.0000001) {
                self.subaccount_perp.insert(
                    (acc_norm.clone(), exchange, symbol.trim().to_uppercase()),
                    signed_qty,
                );
            }
        }
        self.recompute_exchange_perp_aggregate(exchange);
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

    fn recompute_exchange_perp_aggregate(&self, exchange: ExchangeId) {
        let has_hydrated = self
            .hydrated_subaccounts
            .iter()
            .any(|e| e.key().1 == exchange);
        if !has_hydrated {
            return;
        }
        let mut agg: HashMap<String, Decimal> = HashMap::new();
        for item in self.subaccount_perp.iter() {
            let (_, ex, sym) = item.key();
            if *ex == exchange {
                *agg.entry(sym.clone()).or_insert(Decimal::ZERO) += *item.value();
            }
        }
        self.replace_exchange_perp_positions(exchange, agg);
    }

    /// 精确查询指定子账户（`account_id`）下的现货可用余额：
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

    /// 校验并登记同一 `(AccountId, ExchangeId, Symbol)` 永续合约的策略独占权：
    /// 即使多套策略允许共享同一 `AccountId` 资金池，也绝不允许两套策略在同一子账户操作同一永续合约（防杠杆与净头寸互相踩踏）。
    pub fn claim_perp_contract_exclusivity(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        symbol: &str,
        instance_id: &str,
    ) -> Result<(), String> {
        let key = (
            account_id.trim().to_lowercase(),
            exchange,
            symbol.trim().to_uppercase(),
        );
        match self.perp_contract_owners.entry(key) {
            dashmap::mapref::entry::Entry::Occupied(occ) => {
                if occ.get() == instance_id {
                    Ok(())
                } else {
                    Err(format!(
                        "Perp exclusivity conflict on account '{}' ({} {}): already owned by strategy '{}'",
                        account_id,
                        exchange,
                        symbol,
                        occ.get()
                    ))
                }
            }
            dashmap::mapref::entry::Entry::Vacant(vac) => {
                vac.insert(instance_id.to_string());
                Ok(())
            }
        }
    }

    /// 释放指定策略实例在子账户上持有的全部永续合约独占锁（策略停用或租约迁移时调用）。
    pub fn release_perp_claims_for_instance(&self, instance_id: &str) {
        self.perp_contract_owners
            .retain(|_, owner| owner != instance_id);
    }

    /// 查询单套策略当前未决在途订单预扣名义敞口。
    pub fn inflight_notional_for_instance(&self, instance_id: &str) -> Decimal {
        self.inflight_instance_notional
            .get(instance_id)
            .map(|e| *e.value())
            .unwrap_or(Decimal::ZERO)
    }

    /// 查询全节点未决在途永续订单预扣总名义敞口。
    pub fn inflight_total_perp_exposure_usd(&self) -> Decimal {
        *self.inflight_total_perp_notional.read()
    }

    /// 查询全节点未决在途全品种（现货 + 永续）总名义敞口。
    pub fn inflight_total_gross_exposure_usd(&self) -> Decimal {
        *self.inflight_total_gross_notional.read()
    }

    /// 按最坏在途敞口原则（`已确认净头寸敞口 + 未决在途敞口 + 本单毛敞口 <= 配额硬上限`）原子校验并预扣额度（消除 2 倍重复加总，并同时纳管纯现货与永续策略）。
    pub fn try_reserve_inflight_exposure(
        &self,
        spec: InflightExposureReservationSpec<'_>,
    ) -> Result<PortfolioInflightReservationGuard, String> {
        let clean_notional = spec.order_notional_usd.max(Decimal::ZERO);
        let clean_perp = spec.perp_notional_usd.max(Decimal::ZERO);
        let effective_gross = clean_perp.max(clean_notional);

        let mut reserved_perp = Decimal::ZERO;
        let mut reserved_gross = Decimal::ZERO;

        if let Some(max_total) = spec.max_total_perp_exposure_usd {
            let mut total_perp_inflight = self.inflight_total_perp_notional.write();
            let mut total_gross_inflight = self.inflight_total_gross_notional.write();
            let confirmed_base =
                (spec.current_total_perp_exposure_usd - *total_perp_inflight).max(Decimal::ZERO);
            let projected_gross = confirmed_base + *total_gross_inflight + effective_gross;
            if projected_gross > max_total {
                return Err(format!(
                    "Worst-case in-flight total exposure exceeded: projected ${:.2} > ceiling ${:.2}",
                    projected_gross, max_total
                ));
            }
            if clean_perp > Decimal::ZERO {
                *total_perp_inflight += clean_perp;
                reserved_perp = clean_perp;
            }
            if effective_gross > Decimal::ZERO {
                *total_gross_inflight += effective_gross;
                reserved_gross = effective_gross;
            }
        }

        if let Some(inst_id) = spec
            .instance_id
            .filter(|s| !s.is_empty() && *s != "unleased")
        {
            let mut inst_inflight = self
                .inflight_instance_notional
                .entry(inst_id.to_string())
                .or_insert(Decimal::ZERO);
            if let Err(err) = Self::validate_strategy_quota_slice(
                spec.allocated_capital_usd,
                spec.current_instance_exposure_usd + *inst_inflight,
                clean_notional,
            ) {
                if reserved_perp > Decimal::ZERO {
                    let mut total_inflight = self.inflight_total_perp_notional.write();
                    *total_inflight = (*total_inflight - reserved_perp).max(Decimal::ZERO);
                }
                if reserved_gross > Decimal::ZERO {
                    let mut total_gross = self.inflight_total_gross_notional.write();
                    *total_gross = (*total_gross - reserved_gross).max(Decimal::ZERO);
                }
                return Err(err);
            }
            *inst_inflight += clean_notional;
            return Ok(PortfolioInflightReservationGuard {
                portfolio: self.clone(),
                instance_id: Some(inst_id.to_string()),
                notional_usd: clean_notional,
                perp_notional_usd: reserved_perp,
                gross_notional_usd: reserved_gross,
            });
        }

        Ok(PortfolioInflightReservationGuard {
            portfolio: self.clone(),
            instance_id: None,
            notional_usd: Decimal::ZERO,
            perp_notional_usd: reserved_perp,
            gross_notional_usd: reserved_gross,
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
        guard.perp_positions.clear();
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

    /// 原子替换指定交易所的全部实时永续合约净头寸快照（正数为多头、负数为空头，平仓归零自动移除）。
    pub fn replace_exchange_perp_positions(
        &self,
        exchange: ExchangeId,
        signed_positions: HashMap<String, Decimal>,
    ) {
        let mut guard = self.inner.write();
        guard.perp_positions.retain(|(ex, _), _| *ex != exchange);
        for (symbol, signed_qty) in signed_positions {
            if signed_qty.abs() > dec!(0.0000001) {
                guard
                    .perp_positions
                    .insert((exchange, symbol.trim().to_uppercase()), signed_qty);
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

    pub fn perp_position(&self, exchange: ExchangeId, symbol: &str) -> Decimal {
        self.inner
            .read()
            .perp_positions
            .get(&(exchange, symbol.to_string()))
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    pub fn clear_perp_positions(&self) {
        self.inner.write().perp_positions.clear();
    }

    /// 用控制面同步的交易所真实永续合约净头寸快照覆盖本地持仓视图，保障重启后防重复开仓与配额计算精确一致。
    pub fn sync_live_perp_positions(&self, positions: &[(ExchangeId, String, Decimal)]) {
        let mut guard = self.inner.write();
        guard.perp_positions.clear();
        for (ex, sym, qty) in positions {
            if !qty.is_zero() {
                guard.perp_positions.insert((*ex, sym.clone()), *qty);
            }
        }
    }

    /// 严格故障闭合（Fail-Closed）计算指定策略租约绑定交易所与监控币对范围内的单边对冲已占用持仓名义金额：
    /// 任一非零在仓永续合约缺失有效盘口/估值价格时直接返回 `Err`，绝不以 `0` 掩盖真实敞口。
    pub fn try_single_side_perp_exposure_for_scope(
        &self,
        allowed_exchanges: &[ExchangeId],
        symbols: &[String],
        store: &MarketStore,
    ) -> Result<Decimal, String> {
        let guard = self.inner.read();
        let mut per_sym: HashMap<&str, (Decimal, Decimal)> = HashMap::new();
        for ((ex, sym), &qty) in &guard.perp_positions {
            if qty.is_zero() {
                continue;
            }
            if !allowed_exchanges.is_empty() && !allowed_exchanges.contains(ex) {
                continue;
            }
            if !symbols.is_empty() && !symbols.contains(sym) {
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
                .entry(sym.as_str())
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

    /// 汇总全交易所同一基础币种的永续合约跨所净方向头寸（正=净多，负=净空），供 A-S 库存偏斜与网格/CVD 库存饱和门统一读取。
    pub fn net_symbol_delta_across_venues(&self, symbol: &str) -> Decimal {
        let target_base = split_symbol(symbol)
            .map(|(b, _)| b.to_ascii_uppercase())
            .unwrap_or_else(|| symbol.trim().to_ascii_uppercase());
        let guard = self.inner.read();
        let mut net = Decimal::ZERO;
        for ((_, sym), &qty) in &guard.perp_positions {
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

    /// 汇总全账户已确认持仓（覆盖非稳定币现货与全部永续合约）的组合级集中度快照（单币毛敞口、单所毛敞口与净方向敞口），供风控事前硬门禁实时校验。
    pub fn try_concentration_snapshot(
        &self,
        store: &MarketStore,
    ) -> Result<PortfolioConcentrationSnapshot, String> {
        let guard = self.inner.read();
        let is_strict_live = !self.hydrated_exchanges.is_empty();
        let mut by_symbol_gross: HashMap<String, Decimal> = HashMap::new();
        let mut by_venue_gross: HashMap<ExchangeId, Decimal> = HashMap::new();
        let mut net_directional_usd = Decimal::ZERO;

        for ((ex, sym), &qty) in &guard.perp_positions {
            if qty.is_zero() {
                continue;
            }
            let Some(px) = store
                .get_book(*ex, sym, InstrumentType::Perp)
                .and_then(|b| b.mid_price())
                .or_else(|| split_symbol(sym).and_then(|(base, _)| store.estimate_usd_price(base)))
                .filter(|p| *p > Decimal::ZERO)
            else {
                return Err(format!(
                    "Missing valid market price to value perp concentration {} {} (qty={})",
                    ex, sym, qty
                ));
            };
            let base = split_symbol(sym)
                .map(|(b, _)| b.to_ascii_uppercase())
                .unwrap_or_else(|| sym.to_ascii_uppercase());
            let signed_usd = qty * px;
            let gross_usd = signed_usd.abs();
            *by_symbol_gross.entry(base).or_insert(Decimal::ZERO) += gross_usd;
            *by_venue_gross.entry(*ex).or_insert(Decimal::ZERO) += gross_usd;
            net_directional_usd += signed_usd;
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
            net_directional_usd: net_directional_usd.round_dp(2),
        })
    }
}

/// 组合级敞口集中度快照（单币毛敞口、单交易所毛敞口、全组合净多空方向敞口）。
#[derive(Debug, Clone, Default)]
pub struct PortfolioConcentrationSnapshot {
    pub by_symbol_gross_usd: HashMap<String, Decimal>,
    pub by_venue_gross_usd: HashMap<ExchangeId, Decimal>,
    pub net_directional_usd: Decimal,
}

fn is_stablecoin_asset(asset_up: &str) -> bool {
    matches!(
        asset_up,
        "USDT" | "USDC" | "FDUSD" | "USD" | "BUSD" | "DAI" | "TUSD"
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

    /// 严格故障闭合（Fail-Closed）计算已确认永续合约净头寸总名义敞口（不含在途预扣；任何非零持仓缺失有效行情价格时立即返回 `Err`，绝不当作 `$0`！）。
    pub fn confirmed_total_perp_exposure_usd(&self, store: &MarketStore) -> Result<Decimal, String> {
        let guard = self.inner.read();
        let mut total = Decimal::ZERO;
        for ((ex, sym), &qty) in &guard.perp_positions {
            if qty.is_zero() {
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
                    "Missing valid market price to value open perp position {} {} (qty={}) — fail-closed",
                    ex, sym, qty
                ));
            };
            total += qty.abs() * price;
        }
        Ok(total)
    }

    /// 严格故障闭合计算总永续敞口（`已确认持仓 + 未决在途永续预扣`，仅加总 1 次在途额）。
    pub fn try_total_perp_exposure_usd(&self, store: &MarketStore) -> Result<Decimal, String> {
        let confirmed = self.confirmed_total_perp_exposure_usd(store)?;
        Ok(confirmed + *self.inflight_total_perp_notional.read())
    }

    pub fn total_perp_exposure_usd(&self, store: &MarketStore) -> Decimal {
        let guard = self.inner.read();
        let mut total = *self.inflight_total_perp_notional.read();
        for ((ex, sym), &qty) in &guard.perp_positions {
            if qty.is_zero() {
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
            total += qty.abs() * price;
        }
        total
    }

    /// 精确应用单笔成交至指定子账户（可选）与交易所聚合账本，并正确扣除现货买入基础币手续费（如买入 `1.0 ETH` 扣 `0.001 ETH` 实入 `0.999 ETH`）。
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
        let Some((base, quote)) = split_symbol(symbol) else {
            return;
        };
        let clean_base_fee = fee_in_base_qty.max(Decimal::ZERO).min(base_qty);
        let net_base_credited = (base_qty - clean_base_fee).max(Decimal::ZERO);
        let quote_qty = base_qty * avg_price;
        let deduct_usdt_fee = if instrument == InstrumentType::Spot
            && side == Side::Buy
            && clean_base_fee > Decimal::ZERO
        {
            Decimal::ZERO
        } else {
            fee_usd.max(Decimal::ZERO)
        };

        if let Some(acc_raw) = account_id {
            let acc_norm = acc_raw.trim().to_lowercase();
            if !acc_norm.is_empty() && acc_norm != "venue-default" {
                self.hydrated_subaccounts
                    .insert((acc_norm.clone(), exchange), true);
                let base_up = base.to_uppercase();
                let quote_up = quote.to_uppercase();
                match instrument {
                    InstrumentType::Spot => {
                        match side {
                            Side::Buy => {
                                let mut q = self
                                    .subaccount_spot
                                    .entry((acc_norm.clone(), exchange, quote_up))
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
                                    .entry((acc_norm.clone(), exchange, quote_up))
                                    .or_insert(Decimal::ZERO);
                                *q += quote_qty;
                            }
                        }
                        if deduct_usdt_fee > Decimal::ZERO {
                            let mut u = self
                                .subaccount_spot
                                .entry((acc_norm, exchange, "USDT".to_string()))
                                .or_insert(Decimal::ZERO);
                            *u = (*u - deduct_usdt_fee).max(Decimal::ZERO);
                        }
                        self.recompute_exchange_spot_aggregate(exchange);
                        return;
                    }
                    InstrumentType::Perp => {
                        let mut p = self
                            .subaccount_perp
                            .entry((acc_norm.clone(), exchange, symbol.trim().to_uppercase()))
                            .or_insert(Decimal::ZERO);
                        match side {
                            Side::Buy => *p += base_qty,
                            Side::Sell => *p -= base_qty,
                        }
                        drop(p);
                        if deduct_usdt_fee > Decimal::ZERO {
                            let mut u = self
                                .subaccount_spot
                                .entry((acc_norm, exchange, "USDT".to_string()))
                                .or_insert(Decimal::ZERO);
                            *u = (*u - deduct_usdt_fee).max(Decimal::ZERO);
                        }
                        self.recompute_exchange_perp_aggregate(exchange);
                        self.recompute_exchange_spot_aggregate(exchange);
                        return;
                    }
                }
            }
        }

        let mut guard = self.inner.write();
        match instrument {
            InstrumentType::Spot => {
                match side {
                    Side::Buy => {
                        let q_bal = guard
                            .spot_balances
                            .entry((exchange, quote.to_string()))
                            .or_insert(Decimal::ZERO);
                        *q_bal = (*q_bal - quote_qty).max(Decimal::ZERO);

                        let b_bal = guard
                            .spot_balances
                            .entry((exchange, base.to_string()))
                            .or_insert(Decimal::ZERO);
                        *b_bal += net_base_credited;
                    }
                    Side::Sell => {
                        let b_bal = guard
                            .spot_balances
                            .entry((exchange, base.to_string()))
                            .or_insert(Decimal::ZERO);
                        *b_bal = (*b_bal - base_qty).max(Decimal::ZERO);

                        let q_bal = guard
                            .spot_balances
                            .entry((exchange, quote.to_string()))
                            .or_insert(Decimal::ZERO);
                        *q_bal += quote_qty;
                    }
                }
                if deduct_usdt_fee > Decimal::ZERO {
                    let usdt_bal = guard
                        .spot_balances
                        .entry((exchange, "USDT".to_string()))
                        .or_insert(Decimal::ZERO);
                    *usdt_bal = (*usdt_bal - deduct_usdt_fee).max(Decimal::ZERO);
                }
            }
            InstrumentType::Perp => {
                let pos = guard
                    .perp_positions
                    .entry((exchange, symbol.to_string()))
                    .or_insert(Decimal::ZERO);
                match side {
                    Side::Buy => *pos += base_qty,
                    Side::Sell => *pos -= base_qty,
                }
                if deduct_usdt_fee > Decimal::ZERO {
                    let usdt_bal = guard
                        .spot_balances
                        .entry((exchange, "USDT".to_string()))
                        .or_insert(Decimal::ZERO);
                    *usdt_bal = (*usdt_bal - deduct_usdt_fee).max(Decimal::ZERO);
                }
            }
        }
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

            for ((e, sym), &qty) in &guard.perp_positions {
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

        portfolio
            .claim_perp_contract_exclusivity("acc-alpha", ExchangeId::Binance, "BTC/USDT", "inst-1")
            .expect("first strategy claims exclusivity");
        assert!(
            portfolio
                .claim_perp_contract_exclusivity(
                    "acc-alpha",
                    ExchangeId::Binance,
                    "BTC/USDT",
                    "inst-2"
                )
                .is_err(),
            "second strategy on same subaccount + contract must be rejected"
        );
        portfolio.release_perp_claims_for_instance("inst-1");
        portfolio
            .claim_perp_contract_exclusivity("acc-alpha", ExchangeId::Binance, "BTC/USDT", "inst-2")
            .expect("after release, inst-2 can claim");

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
}
