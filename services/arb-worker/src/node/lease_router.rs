//! 分布式策略租约四维匹配、实盘合约授权与独占校验、子账户路由绑定（含围栏期存量仓位路由保留 `fenced_position_account_routing`）及全量策略本金/亏损预算门禁。

use super::*;
use crate::types::AccountFeeOverride;

/// 校验分布式租约是否与候选套利信号在「强类型 `AlgorithmId` × 交易币对 × 交易所角色 × 净利门槛」四维完全匹配（单源委托 `StrategyAssignmentLease::matches_opportunity`）。
pub fn lease_matches_opportunity(
    lease: &StrategyAssignmentLease,
    opp: &ArbitrageOpportunity,
) -> bool {
    lease.matches_opportunity(opp)
}

/// 单套策略最近一次被风控或执行门禁拦截的诊断记录（随遥测流低频同步至控制面展示在策略详情页）。
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StrategyGateNotice {
    pub code: String,
    pub message: String,
    pub updated_at_ms: i64,
}

/// 租约围栏或撤回期间存量未平仓位的子账户路由保险箱：
/// 记录已持仓实例与 `(exchange, symbol)` 绑定的真实 `account_id`，绝不随 `leased_instances` 清空而丢失，仅在持仓完全平净后释放。
#[derive(Debug, Default, Clone)]
pub(crate) struct FencedPositionAccountRouting {
    pub by_instance: HashMap<String, HashMap<String, String>>,
    pub by_venue_symbol: HashMap<(ExchangeId, String), String>,
}

impl FencedPositionAccountRouting {
    fn record_claim_map(
        &mut self,
        instance_id: &str,
        claims: &HashMap<String, String>,
        fallback_symbols: &[String],
    ) {
        if claims.is_empty() {
            return;
        }
        let inst_entry = self
            .by_instance
            .entry(instance_id.to_string())
            .or_default();
        for (scope_key, acc_id) in claims {
            let trimmed_acc = acc_id.trim();
            if trimmed_acc.is_empty() {
                continue;
            }
            inst_entry.insert(scope_key.clone(), trimmed_acc.to_string());
            let Some((ex_raw, sym_part)) = scope_key.split_once(':') else {
                continue;
            };
            let Some(ex) = WorkerExecutionNode::parse_exchange_key(ex_raw) else {
                continue;
            };
            if sym_part == "*" {
                for sym in fallback_symbols {
                    self.by_venue_symbol
                        .insert((ex, sym.trim().to_ascii_uppercase()), trimmed_acc.to_string());
                }
            } else {
                self.by_venue_symbol.insert(
                    (ex, sym_part.trim().to_ascii_uppercase()),
                    trimmed_acc.to_string(),
                );
            }
        }
    }

    fn lookup(&self, instance_id: Option<&str>, exchange: ExchangeId, symbol: &str) -> Option<String> {
        let sym_upper = symbol.trim().to_ascii_uppercase();
        if let Some(inst) = instance_id.filter(|s| !s.is_empty() && *s != "unleased") {
            if let Some(map) = self.by_instance.get(inst) {
                let exact_key = format!("{}:{}", exchange.as_str(), symbol);
                let upper_key = format!("{}:{}", exchange.as_str(), sym_upper);
                let wildcard_key = format!("{}:*", exchange.as_str());
                if let Some(acc) = map
                    .get(&exact_key)
                    .or_else(|| map.get(&upper_key))
                    .or_else(|| map.get(&wildcard_key))
                {
                    return Some(acc.clone());
                }
            }
        }
        self.by_venue_symbol.get(&(exchange, sym_upper)).cloned()
    }
}

impl WorkerExecutionNode {
    /// 按最新核验清单整体替换开仓授权，移除已停用、核验失败或被删除的币对。
    #[cfg(test)]
    pub(super) fn sync_verified_perps(&self, verified: Vec<(String, ExchangeId, String)>) {
        self.sync_verified_perps_with_accounts(verified, Vec::new());
    }

    /// 结合账户级合约授权同步开仓白名单，强制核验同账户同币对活跃永续租约的目标杠杆一致性（同杠杆允许共享抢占，异杠杆冻结冲突策略）。
    pub(crate) fn sync_verified_perps_with_accounts(
        &self,
        verified: Vec<(String, ExchangeId, String)>,
        verified_accounts: Vec<(String, ExchangeId, String, String)>,
    ) {
        let now_ms = Utc::now().timestamp_millis();
        let mut conflicted_triples: HashSet<(String, ExchangeId, String)> = HashSet::new();
        let mut claimed_perp_levs: HashMap<(String, ExchangeId, String), (String, Decimal)> =
            HashMap::new();
        let lease_lev_map: HashMap<String, Decimal> = self
            .leased_instances
            .load()
            .as_ref()
            .map(|list| {
                list.iter()
                    .map(|l| (l.instance_id.clone(), l.target_leverage.max(Decimal::ONE)))
                    .collect()
            })
            .unwrap_or_default();

        for (instance, exchange, symbol, account_id) in verified_accounts {
            let eff_acct = if account_id.trim().is_empty() {
                "venue-default"
            } else {
                account_id.trim()
            };
            if eff_acct != "venue-default" {
                self.record_fenced_position_routing_binding(
                    Some(&instance),
                    exchange,
                    &symbol,
                    eff_acct,
                );
            }
            let lev = lease_lev_map.get(&instance).copied().unwrap_or(Decimal::ONE);
            let key = (
                eff_acct.to_ascii_lowercase(),
                exchange,
                symbol.trim().to_ascii_uppercase(),
            );
            if let Some((owner_id, owner_lev)) = claimed_perp_levs.get(&key) {
                if owner_id != &instance && *owner_lev != lev {
                    let conflict_msg = format!(
                        "Perp leverage conflict on account '{}' ({} {}): '{}' uses {}x while '{}' uses {}x",
                        eff_acct, exchange, symbol, owner_id, owner_lev, instance, lev
                    );
                    warn!(
                        instance = %instance,
                        account = %eff_acct,
                        exchange = %exchange,
                        symbol = %symbol,
                        reason = %conflict_msg,
                        "拦截同子账户同币对异杠杆永续策略冲突，自动冻结冲突策略合约授权"
                    );
                    conflicted_triples.insert((instance.clone(), exchange, symbol.clone()));
                    self.pause_instance_new_orders(&instance);
                    self.record_instance_gate_notice(
                        &instance,
                        "perp_leverage_conflict",
                        conflict_msg,
                        now_ms,
                    );
                }
            } else {
                claimed_perp_levs.insert(key, (instance.clone(), lev));
            }
        }

        let claimed_snap = self.lease_claimed_accounts.read().clone();
        let mut index = VerifiedPerps::new();
        for (instance, exchange, symbol) in verified {
            if conflicted_triples.contains(&(instance.clone(), exchange, symbol.clone())) {
                continue;
            }
            let acct = Self::lookup_claimed_account_in_map(&claimed_snap, &instance, exchange, &symbol)
                .unwrap_or_else(|| "venue-default".to_string());
            let lev = lease_lev_map.get(&instance).copied().unwrap_or(Decimal::ONE);
            let key = (
                acct.trim().to_ascii_lowercase(),
                exchange,
                symbol.trim().to_ascii_uppercase(),
            );
            if let Some((owner_id, owner_lev)) = claimed_perp_levs.get(&key) {
                if owner_id != &instance && *owner_lev != lev {
                    let conflict_msg = format!(
                        "Perp leverage conflict on account '{}' ({} {}): '{}' uses {}x while '{}' uses {}x",
                        acct, exchange, symbol, owner_id, owner_lev, instance, lev
                    );
                    warn!(
                        instance = %instance,
                        account = %acct,
                        exchange = %exchange,
                        symbol = %symbol,
                        reason = %conflict_msg,
                        "拦截永续合约异杠杆冲突，拒绝授予合约开仓白名单"
                    );
                    self.pause_instance_new_orders(&instance);
                    self.record_instance_gate_notice(
                        &instance,
                        "perp_leverage_conflict",
                        conflict_msg,
                        now_ms,
                    );
                    continue;
                }
            } else {
                claimed_perp_levs.insert(key, (instance.clone(), lev));
            }
            index
                .entry(instance)
                .or_default()
                .entry(exchange)
                .or_default()
                .insert(symbol);
        }
        *self.verified_perps.write() = index;
    }

    fn lookup_claimed_account_in_map(
        claimed: &HashMap<String, HashMap<String, String>>,
        instance_id: &str,
        exchange: ExchangeId,
        symbol: &str,
    ) -> Option<String> {
        let map = claimed.get(instance_id)?;
        let exact_key = format!("{}:{}", exchange.as_str(), symbol);
        let wildcard_key = format!("{}:*", exchange.as_str());
        map.get(&exact_key)
            .or_else(|| map.get(&wildcard_key))
            .cloned()
    }

    /// 将单条 `(instance_id, exchange, symbol) -> account_id` 路由绑定登记进围栏期存量仓位路由保险箱。
    pub fn record_fenced_position_routing_binding(
        &self,
        instance_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        account_id: &str,
    ) {
        let trimmed = account_id.trim();
        if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("venue-default") {
            return;
        }
        let sym_upper = symbol.trim().to_ascii_uppercase();
        let mut guard = self.fenced_position_account_routing.write();
        guard
            .by_venue_symbol
            .insert((exchange, sym_upper.clone()), trimmed.to_string());
        if let Some(inst) = instance_id.filter(|s| !s.is_empty() && *s != "unleased") {
            guard
                .by_instance
                .entry(inst.to_string())
                .or_default()
                .insert(format!("{}:{}", exchange.as_str(), sym_upper), trimmed.to_string());
        }
    }

    /// 查询指定实例与 `(exchange, symbol)` 在租约围栏保险箱中保留的子账户 ID（供救命强平与对抗性单测使用）。
    pub fn fenced_account_for_position(
        &self,
        instance_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
    ) -> Option<String> {
        self.fenced_position_account_routing
            .read()
            .lookup(instance_id, exchange, symbol)
    }

    /// 将当前活跃租约与 `lease_claimed_accounts` 中的子账户绑定快照同步至 `fenced_position_account_routing`。
    pub(super) fn snapshot_active_routing_into_fenced_table(&self) {
        let leases_opt = self.leased_instances.load_full();
        let claimed_snap = self.lease_claimed_accounts.read().clone();
        let mut guard = self.fenced_position_account_routing.write();
        if let Some(ref leases) = leases_opt {
            for lease in leases.iter() {
                let btree_as_hash: HashMap<String, String> = lease
                    .claimed_accounts
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                guard.record_claim_map(&lease.instance_id, &btree_as_hash, &lease.symbols);
                if let Some(extra) = claimed_snap.get(&lease.instance_id) {
                    guard.record_claim_map(&lease.instance_id, extra, &lease.symbols);
                }
                for acc_id in &lease.account_ids {
                    for &ex in &lease.allowed_exchanges {
                        let matches_ex = self
                            .credential_vault
                            .credential_for_account(acc_id)
                            .is_some_and(|c| c.exchange == ex)
                            || self
                                .credential_vault
                                .all_configured_accounts_for(ex)
                                .iter()
                                .any(|c| c.account_id == *acc_id);
                        if matches_ex {
                            for sym in &lease.symbols {
                                let sym_up = sym.trim().to_ascii_uppercase();
                                guard
                                    .by_venue_symbol
                                    .entry((ex, sym_up.clone()))
                                    .or_insert_with(|| acc_id.clone());
                                guard
                                    .by_instance
                                    .entry(lease.instance_id.clone())
                                    .or_default()
                                    .entry(format!("{}:{}", ex.as_str(), sym_up))
                                    .or_insert_with(|| acc_id.clone());
                            }
                        }
                    }
                }
            }
        }
        for (inst_id, map) in &claimed_snap {
            guard.record_claim_map(inst_id, map, &[]);
        }
    }

    /// 清理已完全平净且已无活跃租约引用的 `fenced_position_account_routing` 条目（尚有未平仓头寸的路由 100% 保留！）。
    pub fn prune_settled_fenced_account_routing(&self) {
        let active_lease_ids: HashSet<String> = self
            .leased_instances
            .load()
            .as_ref()
            .map(|list| {
                list.iter()
                    .filter(|l| l.enabled)
                    .map(|l| l.instance_id.clone())
                    .collect()
            })
            .unwrap_or_default();

        let mut open_inst_ids: HashSet<String> = HashSet::new();
        let mut open_venue_syms: HashSet<(ExchangeId, String)> = HashSet::new();

        for pos in self.position_mgr.all_positions() {
            if pos.status != arb_oms::positions::PositionStatus::Closed {
                for id in &pos.opening_strategy_ids {
                    open_inst_ids.insert(id.clone());
                }
                let sym_up = pos.symbol.trim().to_ascii_uppercase();
                open_venue_syms.insert((pos.exchange, sym_up.clone()));
                open_venue_syms.insert((pos.short_venue(), sym_up));
            }
        }
        for dpos in self.position_mgr.all_directional_positions() {
            if dpos.status != arb_oms::positions::PositionStatus::Closed
                && dpos.base_qty > Decimal::ZERO
            {
                if let Some(ref id) = dpos.opening_strategy_id {
                    open_inst_ids.insert(id.clone());
                }
                open_venue_syms.insert((dpos.exchange, dpos.symbol.trim().to_ascii_uppercase()));
            }
        }

        let active_leased_venue_syms: HashSet<(ExchangeId, String)> = self
            .leased_instances
            .load()
            .as_ref()
            .map(|list| {
                let mut set = HashSet::new();
                for l in list.iter().filter(|l| l.enabled) {
                    let exs: Vec<ExchangeId> = if l.allowed_exchanges.is_empty() {
                        ExchangeId::ALL.to_vec()
                    } else {
                        l.allowed_exchanges.clone()
                    };
                    for ex in exs {
                        for sym in &l.symbols {
                            set.insert((ex, sym.trim().to_ascii_uppercase()));
                        }
                    }
                }
                set
            })
            .unwrap_or_default();

        let mut guard = self.fenced_position_account_routing.write();
        guard
            .by_instance
            .retain(|inst_id, _| active_lease_ids.contains(inst_id) || open_inst_ids.contains(inst_id));
        guard.by_venue_symbol.retain(|(ex, sym_up), acc_id| {
            active_leased_venue_syms.contains(&(*ex, sym_up.clone()))
                || open_venue_syms.contains(&(*ex, sym_up.clone()))
                || !self
                    .portfolio
                    .perp_position_for_account(acc_id, *ex, sym_up)
                    .is_zero()
                || !self.portfolio.perp_position(*ex, sym_up).is_zero()
        });
    }

    /// 同步控制面下发的「暂停新单 · 仅维护存量」策略集合，并与本地故障锁执行因果确认握手：
    /// 仅在控制面尚未感知本地故障时维持本地锁；一旦控制面确认暂停且随后管理员显式恢复接单（不再包含该实例），立即解锁并清理陈旧门禁提示。
    pub fn sync_paused_new_order_instances(&self, mut paused_ids: HashSet<String>) {
        let mut unlatched_ids: Vec<String> = Vec::new();
        {
            let mut local_guard = self.locally_fault_paused_instances.write();
            local_guard.retain(|inst_id, acked_by_control_plane| {
                if paused_ids.contains(inst_id) {
                    *acked_by_control_plane = true;
                    true
                } else if *acked_by_control_plane {
                    unlatched_ids.push(inst_id.clone());
                    false
                } else {
                    paused_ids.insert(inst_id.clone());
                    true
                }
            });
        }
        if !unlatched_ids.is_empty() {
            let mut notices = self.instance_gate_notices.write();
            for inst_id in unlatched_ids {
                notices.remove(&inst_id);
            }
        }
        *self.paused_new_order_instances.write() = paused_ids;
    }

    /// 瞬态暂停指定策略实例的新开仓（仅写入当前运行期暂停集，不写入本地故障锁；用于管控面 `UnwindPositions` 等已由管控面持久化暂停的指令）。
    pub fn pause_instance_new_orders_transient(&self, instance_id: &str) {
        if instance_id.is_empty() || instance_id == "unleased" {
            return;
        }
        self.paused_new_order_instances
            .write()
            .insert(instance_id.to_string());
    }

    /// 本地风控/崩溃恢复/ADL 异常立即锁定暂停指定策略实例的新开仓（待管控面确认暂停后再恢复接单，或策略停用/撤销时自动解锁）。
    pub fn pause_instance_new_orders(&self, instance_id: &str) {
        if instance_id.is_empty() || instance_id == "unleased" {
            return;
        }
        self.locally_fault_paused_instances
            .write()
            .entry(instance_id.to_string())
            .or_insert(false);
        self.paused_new_order_instances
            .write()
            .insert(instance_id.to_string());
    }

    /// 判断指定策略租约是否已开启「暂停新单 · 仅维护存量」或已被撤销迁移。
    pub fn is_lease_new_orders_paused(&self, instance_id: &str) -> bool {
        self.paused_new_order_instances.read().contains(instance_id)
            || self.revoked_lease_instances.read().contains(instance_id)
    }

    /// 判断指定策略租约是否已被管控面显式撤销（两阶段迁移已移交其他节点，本节点禁止再发任何常规新单或普通退场单）。
    pub fn is_instance_lease_revoked(&self, instance_id: &str) -> bool {
        self.revoked_lease_instances.read().contains(instance_id)
    }

    /// 同步子账户专属 VIP 手续费率覆盖配置，并转发至 `LiveRestExecutor` 使平台币抵扣（`platform_token_fee_discount`）与 VIP 费率在实盘结算中 100% 同源生效。
    pub fn sync_account_fee_overrides(&self, overrides: Vec<AccountFeeOverride>) {
        self.live_executor.sync_account_fee_overrides(&overrides);
        let mut map = HashMap::new();
        for item in overrides {
            map.insert(
                (item.account_id.trim().to_lowercase(), item.exchange),
                item,
            );
        }
        *self.account_fee_overrides.write() = map;
    }

    /// 查询单腿在目标子账户「币对精准覆盖 -> 账户四维基准」或全局交易所「币对精准覆盖 -> 四维基准」下的真实费率（bps）。
    pub fn effective_leg_fee_bps(
        &self,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        is_maker: bool,
    ) -> Decimal {
        if let Some(acc) = account_id.filter(|s| !s.trim().is_empty()) {
            let key = (acc.trim().to_lowercase(), exchange);
            if let Some(ov) = self.account_fee_overrides.read().get(&key) {
                if let Some(sym_ov) = ov.symbol_overrides.iter().find(|item| {
                    item.instrument == instrument && item.symbol.eq_ignore_ascii_case(symbol)
                }) {
                    return if is_maker {
                        sym_ov.maker_bps
                    } else {
                        sym_ov.taker_bps
                    };
                }
                let candidate = match (instrument, is_maker) {
                    (InstrumentType::Spot, true) => ov.spot_maker_bps,
                    (InstrumentType::Spot, false) => ov.spot_taker_bps,
                    (InstrumentType::Perp, true) => ov.perp_maker_bps,
                    (InstrumentType::Perp, false) => ov.perp_taker_bps,
                };
                if let Some(bps) = candidate {
                    return bps;
                }
            }
        }
        self.config_mgr
            .get_arc()
            .exchanges
            .fee_bps_for(exchange, symbol, instrument, is_maker)
    }

    /// 同步控制面账户池为各策略分配的 `"exchange:symbol" -> "account_id"` 路由映射，并备份存量持仓绑定。
    pub fn sync_lease_claimed_accounts(
        &self,
        claimed: HashMap<String, HashMap<String, String>>,
    ) {
        {
            let mut fenced = self.fenced_position_account_routing.write();
            for (inst_id, map) in &claimed {
                fenced.record_claim_map(inst_id, map, &[]);
            }
        }
        *self.lease_claimed_accounts.write() = claimed;
        self.prune_settled_fenced_account_routing();
    }

    pub(crate) fn resolve_scoped_accounts_for_opp(
        &self,
        instance_id: &str,
        opp: &ArbitrageOpportunity,
    ) -> HashMap<ExchangeId, String> {
        let guard = self.lease_claimed_accounts.read();
        if let Some(map) = guard.get(instance_id) {
            let mut out = HashMap::new();
            for leg in &opp.legs {
                let exact_key = format!("{}:{}", leg.exchange.as_str(), leg.symbol);
                let wildcard_key = format!("{}:*", leg.exchange.as_str());
                if let Some(acc_id) = map.get(&exact_key).or_else(|| map.get(&wildcard_key)) {
                    out.insert(leg.exchange, acc_id.clone());
                }
            }
            if !out.is_empty() {
                return out;
            }
        }
        drop(guard);

        if let Some(ref leases) = *self.leased_instances.load() {
            if let Some(lease) = leases.iter().find(|l| l.instance_id == instance_id) {
                let mut out = HashMap::new();
                for leg in &opp.legs {
                    let exact_key = format!("{}:{}", leg.exchange.as_str(), leg.symbol);
                    let wildcard_key = format!("{}:*", leg.exchange.as_str());
                    if let Some(acc_id) = lease
                        .claimed_accounts
                        .get(&exact_key)
                        .or_else(|| lease.claimed_accounts.get(&wildcard_key))
                    {
                        out.insert(leg.exchange, acc_id.clone());
                    }
                }
                if !out.is_empty() {
                    return out;
                }
            }
        }

        if opp.is_reduce_only_exit() {
            let fenced = self.fenced_position_account_routing.read();
            let mut out = HashMap::new();
            for leg in &opp.legs {
                if let Some(acc_id) = fenced.lookup(Some(instance_id), leg.exchange, &leg.symbol) {
                    out.insert(leg.exchange, acc_id);
                }
            }
            return out;
        }
        HashMap::new()
    }

    /// 为后台自动退场与 `<15%` 爆仓距离救命强平解析对冲仓位归属策略实例的子账户路由映射：
    /// 依次读取「持仓持久化 `scoped_accounts` -> 当前 `lease_claimed_accounts` -> 当前 `leased_instances` -> 围栏保险箱 `fenced_position_account_routing`」！
    pub(super) fn resolve_scoped_accounts_for_hedged_position(
        &self,
        pos: &crate::positions::HedgedPosition,
    ) -> HashMap<ExchangeId, String> {
        if !pos.scoped_accounts.is_empty() {
            return pos
                .scoped_accounts
                .iter()
                .map(|(&ex, acct)| (ex, acct.clone()))
                .collect();
        }
        let inst_opt = pos
            .opening_strategy_ids
            .first()
            .cloned()
            .or_else(|| self.resolve_hedged_position_instance_id(pos));
        let short_ex = pos.short_venue();
        let mut out = HashMap::new();

        if let Some(ref inst_id) = inst_opt {
            let guard = self.lease_claimed_accounts.read();
            if let Some(map) = guard.get(inst_id) {
                for ex in [pos.exchange, short_ex] {
                    let exact_key = format!("{}:{}", ex.as_str(), pos.symbol);
                    let wildcard_key = format!("{}:*", ex.as_str());
                    if let Some(acc_id) = map.get(&exact_key).or_else(|| map.get(&wildcard_key)) {
                        out.insert(ex, acc_id.clone());
                    }
                }
            }
            drop(guard);

            if out.is_empty() {
                if let Some(ref leases) = *self.leased_instances.load() {
                    if let Some(lease) = leases.iter().find(|l| l.instance_id == *inst_id) {
                        for ex in [pos.exchange, short_ex] {
                            let exact_key = format!("{}:{}", ex.as_str(), pos.symbol);
                            let wildcard_key = format!("{}:*", ex.as_str());
                            if let Some(acc_id) = lease
                                .claimed_accounts
                                .get(&exact_key)
                                .or_else(|| lease.claimed_accounts.get(&wildcard_key))
                            {
                                out.insert(ex, acc_id.clone());
                            }
                        }
                    }
                }
            }
        }

        // 租约已被围栏清空或撤回时，从 fenced_position_account_routing 精准找回原持仓子账户！
        if out.len() < 2 {
            let fenced = self.fenced_position_account_routing.read();
            for ex in [pos.exchange, short_ex] {
                if let std::collections::hash_map::Entry::Vacant(entry) = out.entry(ex) {
                    if let Some(acc_id) = fenced.lookup(inst_opt.as_deref(), ex, &pos.symbol) {
                        entry.insert(acc_id);
                    }
                }
            }
        }
        out
    }

    /// 对所有实盘订单强制执行单调 `LeaseFencer` 租约有效性、策略未撤销校验、合约杠杆白名单核验及 `AccountPortfolio` 合约独占校验！
    pub(super) fn permits_order_entry(
        &self,
        instance: &str,
        opp: &ArbitrageOpportunity,
        now_ms: i64,
    ) -> bool {
        if !self.fencer.is_lease_valid(now_ms) || self.is_instance_lease_revoked(instance) {
            return false;
        }
        if opp
            .legs
            .iter()
            .all(|leg| leg.instrument == InstrumentType::Spot)
        {
            return true;
        }
        let scoped = self.resolve_scoped_accounts_for_opp(instance, opp);
        let index = self.verified_perps.read();
        let venues = index.get(instance);
        for leg in opp
            .legs
            .iter()
            .filter(|leg| leg.instrument == InstrumentType::Perp)
        {
            let verified_ok = venues
                .and_then(|v| v.get(&leg.exchange))
                .is_some_and(|symbols| symbols.contains(&leg.symbol));
            if !verified_ok {
                return false;
            }
            let acct_scope = scoped
                .get(&leg.exchange)
                .map(String::as_str)
                .unwrap_or("venue-default");
            if let Some(holder) =
                self.portfolio
                    .active_perp_slot_owner(acct_scope, leg.exchange, &leg.symbol)
            {
                let acc_norm = acct_scope.trim().to_ascii_lowercase();
                let sym_up = leg.symbol.trim().to_ascii_uppercase();
                if holder != instance
                    && self.is_instance_holding_perp_exposure(&holder, &acc_norm, leg.exchange, &sym_up)
                {
                    return false;
                }
            }
        }
        true
    }

    /// 核验同账户同币对上是否已存在其他同币对活跃永续租约使用了不同目标杠杆。
    pub(crate) fn find_conflicting_perp_leverage_owner(
        &self,
        instance_id: &str,
        account_id: &str,
        exchange: ExchangeId,
        symbol: &str,
        target_leverage: Decimal,
    ) -> Option<String> {
        let eff_lev = target_leverage.max(Decimal::ONE);
        let acc_norm = account_id.trim().to_ascii_lowercase();
        let leases_arc = self.leased_instances.load_full()?;
        for other in leases_arc.iter() {
            if other.instance_id == instance_id
                || !other.enabled
                || other.pause_new_orders
                || !matches!(other.stage_key.as_str(), "canary_live" | "production_live")
            {
                continue;
            }
            if !other.symbols.iter().any(|s| s.eq_ignore_ascii_case(symbol)) {
                continue;
            }
            let exact = format!("{}:{}", exchange.as_str(), symbol);
            let wild = format!("{}:*", exchange.as_str());
            let other_acc = other
                .claimed_accounts
                .get(&exact)
                .or_else(|| other.claimed_accounts.get(&wild))
                .map(|s| s.trim().to_ascii_lowercase())
                .unwrap_or_else(|| "venue-default".to_string());
            if other_acc == acc_norm && other.target_leverage.max(Decimal::ONE) != eff_lev {
                return Some(format!(
                    "Perp leverage conflict on account '{}' ({} {}): '{}' uses {}x while '{}' uses {}x",
                    account_id,
                    exchange,
                    symbol,
                    other.instance_id,
                    other.target_leverage.max(Decimal::ONE),
                    instance_id,
                    eff_lev
                ));
            }
        }
        None
    }

    fn position_account_matches_scope(
        &self,
        scoped_accounts: &BTreeMap<ExchangeId, String>,
        owner_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
        acc_norm: &str,
    ) -> bool {
        if let Some(pos_acc) = scoped_accounts.get(&exchange) {
            return pos_acc.trim().to_ascii_lowercase() == acc_norm;
        }
        let fallback = self
            .resolve_scoped_account_for_instance_leg(owner_id, exchange, symbol)
            .unwrap_or_else(|| "venue-default".to_string());
        fallback.trim().to_ascii_lowercase() == acc_norm
    }

    fn resolve_scoped_account_for_instance_leg(
        &self,
        instance_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
    ) -> Option<String> {
        let inst = instance_id?;
        let map = self.lease_claimed_accounts.read();
        Self::lookup_claimed_account_in_map(&map, inst, exchange, symbol)
            .or_else(|| self.fenced_account_for_position(Some(inst), exchange, symbol))
    }

    /// 扫描当前 `PositionManager`、活跃挂单与实盘水合永续仓位，返回指定 `(acc_norm, exchange, sym_up)` 上的活跃持仓占用策略 ID。
    pub fn find_active_perp_exposure_owner(
        &self,
        acc_norm: &str,
        exchange: ExchangeId,
        sym_up: &str,
    ) -> Option<String> {
        for dpos in self.position_mgr.all_directional_positions() {
            if dpos.status != arb_oms::positions::PositionStatus::Closed
                && dpos.instrument == InstrumentType::Perp
                && dpos.exchange == exchange
                && dpos.symbol.eq_ignore_ascii_case(sym_up)
                && self.position_account_matches_scope(
                    &dpos.scoped_accounts,
                    dpos.opening_strategy_id.as_deref(),
                    exchange,
                    sym_up,
                    acc_norm,
                )
            {
                return Some(
                    dpos.opening_strategy_id
                        .unwrap_or_else(|| "__unattributed_directional__".to_string()),
                );
            }
        }
        for pos in self.position_mgr.all_positions() {
            if pos.status == arb_oms::positions::PositionStatus::Closed
                || !pos.symbol.eq_ignore_ascii_case(sym_up)
            {
                continue;
            }
            let long_hit = pos.long_instrument == InstrumentType::Perp && pos.exchange == exchange;
            let short_hit = pos.short_venue() == exchange;
            if (long_hit || short_hit)
                && self.position_account_matches_scope(
                    &pos.scoped_accounts,
                    pos.opening_strategy_ids.first().map(String::as_str),
                    exchange,
                    sym_up,
                    acc_norm,
                )
            {
                return Some(
                    pos.opening_strategy_ids
                        .first()
                        .cloned()
                        .unwrap_or_else(|| "__unattributed_hedged__".to_string()),
                );
            }
        }
        for ord in self.coordinator.order_fsm().active_open_orders(None) {
            if ord.instrument == InstrumentType::Perp
                && ord.exchange == exchange
                && ord.symbol.eq_ignore_ascii_case(sym_up)
            {
                let ord_acc = if ord.account_id.trim().is_empty() {
                    "venue-default".to_string()
                } else {
                    ord.account_id.trim().to_ascii_lowercase()
                };
                if ord_acc == acc_norm {
                    return Some(
                        ord.instance_id
                            .unwrap_or_else(|| "__unattributed_order__".to_string()),
                    );
                }
            }
        }
        if self.config_mgr.get_arc().execution_mode == ExecutionMode::Live
            && acc_norm != "venue-default"
            && !self
                .portfolio
                .perp_position_for_account(acc_norm, exchange, sym_up)
                .is_zero()
        {
            return Some("__unattributed_exchange_position__".to_string());
        }
        None
    }

    /// 校验指定策略 `owner_id` 在 `(acc_norm, exchange, sym_up)` 上是否仍持有未闭合永续仓位或活跃挂单。
    pub fn is_instance_holding_perp_exposure(
        &self,
        owner_id: &str,
        acc_norm: &str,
        exchange: ExchangeId,
        sym_up: &str,
    ) -> bool {
        if owner_id == "__unattributed_exchange_position__" {
            return self.config_mgr.get_arc().execution_mode == ExecutionMode::Live
                && acc_norm != "venue-default"
                && !self
                    .portfolio
                    .perp_position_for_account(acc_norm, exchange, sym_up)
                    .is_zero();
        }
        for dpos in self.position_mgr.all_directional_positions() {
            if dpos.status != arb_oms::positions::PositionStatus::Closed
                && dpos.instrument == InstrumentType::Perp
                && dpos.exchange == exchange
                && dpos.symbol.eq_ignore_ascii_case(sym_up)
                && dpos.opening_strategy_id.as_deref() == Some(owner_id)
                && self.position_account_matches_scope(
                    &dpos.scoped_accounts,
                    Some(owner_id),
                    exchange,
                    sym_up,
                    acc_norm,
                )
            {
                return true;
            }
        }
        for pos in self.position_mgr.all_positions() {
            if pos.status == arb_oms::positions::PositionStatus::Closed
                || !pos.symbol.eq_ignore_ascii_case(sym_up)
                || !pos.opening_strategy_ids.iter().any(|id| id == owner_id)
            {
                continue;
            }
            let long_hit = pos.long_instrument == InstrumentType::Perp && pos.exchange == exchange;
            let short_hit = pos.short_venue() == exchange;
            if (long_hit || short_hit)
                && self.position_account_matches_scope(
                    &pos.scoped_accounts,
                    Some(owner_id),
                    exchange,
                    sym_up,
                    acc_norm,
                )
            {
                return true;
            }
        }
        for ord in self.coordinator.order_fsm().active_open_orders(Some(owner_id)) {
            if ord.instrument == InstrumentType::Perp
                && ord.exchange == exchange
                && ord.symbol.eq_ignore_ascii_case(sym_up)
            {
                let ord_acc = if ord.account_id.trim().is_empty() {
                    "venue-default".to_string()
                } else {
                    ord.account_id.trim().to_ascii_lowercase()
                };
                if ord_acc == acc_norm {
                    return true;
                }
            }
        }
        false
    }

    /// 主动扫描并释放所有已无在途且已平净归零的动态永续槽位。
    pub fn sync_release_settled_perp_slots(&self) {
        self.portfolio.release_settled_perp_slots(|owner, acc, ex, sym| {
            self.is_instance_holding_perp_exposure(owner, acc, ex, sym)
        });
    }

    /// 检查指定 K 线租约的目标 `(account_id, exchange, symbol)` 当前是否正被其他共享策略持仓或在途占用。
    pub(crate) fn check_shared_perp_slot_busy(
        &self,
        instance_id: &str,
        account_id: Option<&str>,
        exchange: ExchangeId,
        symbol: &str,
    ) -> Option<String> {
        let eff_acc = account_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("venue-default");
        let acc_norm = eff_acc.to_ascii_lowercase();
        let sym_up = symbol.trim().to_ascii_uppercase();
        if let Some(holder) = self.portfolio.active_perp_slot_owner(eff_acc, exchange, symbol) {
            if holder != instance_id {
                if self.is_instance_holding_perp_exposure(&holder, &acc_norm, exchange, &sym_up) {
                    return Some(holder);
                }
                self.portfolio
                    .release_perp_slot_position(eff_acc, exchange, symbol, Some(&holder));
            }
        }
        self.find_active_perp_exposure_owner(&acc_norm, exchange, &sym_up)
            .filter(|holder| holder != instance_id)
    }

    /// 对整组新订单逐腿核验租约有效性与永续合约杠杆对齐授权（供单元测试断言调用）。
    #[cfg(test)]
    pub(super) fn permits_perp_entry(&self, instance: &str, opp: &ArbitrageOpportunity) -> bool {
        self.permits_order_entry(instance, opp, Utc::now().timestamp_millis())
    }

    /// 提取当前节点上所有已启用生命周期持仓型策略（资金费率套利 / 基差回归）绑定的币对集合，用于物理隔离无状态做市策略仓位。
    pub fn active_lifecycle_leased_symbols(&self) -> HashSet<String> {
        let guard = self.leased_instances.load();
        let Some(ref leases) = *guard else {
            return HashSet::new();
        };
        let mut out = HashSet::new();
        for lease in leases.iter().filter(|l| l.enabled) {
            let is_lifecycle = matches!(
                lease.archetype_key.as_str(),
                "spot_perp_funding"
                    | "derivatives_funding_lifecycle"
                    | "cross_perp_funding_arb"
                    | "perp_basis_mean_reversion"
                    | "lead_lag_maker_basis_mr"
            );
            if is_lifecycle {
                for sym in &lease.symbols {
                    out.insert(sym.clone());
                }
            }
        }
        out
    }

    /// 替换策略租约：
    /// 1) 在清空或卸任租约前先将存量未平仓位的子账户绑定快照进 `fenced_position_account_routing`；
    /// 2) 释放已停用/移除策略的合约独占锁与孤立杠杆缓存；
    /// 3) 为活跃租约预声明独占权并按需触发 `(account_id, exchange, symbol)` 幂等目标杠杆同步！
    pub fn set_leased_instances(&self, leases: Vec<StrategyAssignmentLease>) {
        self.snapshot_active_routing_into_fenced_table();

        let prev_ids: HashSet<String> = self
            .leased_instances
            .load()
            .as_ref()
            .map(|list| list.iter().map(|l| l.instance_id.clone()).collect())
            .unwrap_or_default();
        let active_new_ids: HashSet<String> = leases
            .iter()
            .filter(|l| l.enabled)
            .map(|l| l.instance_id.clone())
            .collect();
        for prev_id in prev_ids {
            if !active_new_ids.contains(&prev_id) {
                self.portfolio.release_perp_claims_for_instance(&prev_id);
                self.locally_fault_paused_instances.write().remove(&prev_id);
                self.instance_gate_notices.write().remove(&prev_id);
            }
        }

        self.prune_unleased_leverage_cache(&leases);
        let leases_arc = Arc::new(leases);
        self.leased_instances.store(Some(Arc::clone(&leases_arc)));

        if leases_arc.is_empty() {
            self.verified_perps.write().clear();
            self.paused_new_order_instances.write().clear();
            self.locally_fault_paused_instances.write().clear();
            self.lease_claimed_accounts.write().clear();
            self.lease_loss_budgets.write().clear();
            self.lease_capital_limits.write().clear();
            self.lease_window_pnl.write().clear();
            self.instance_gate_notices.write().clear();
        } else {
            let mut revoked_guard = self.revoked_lease_instances.write();
            let mut cap_guard = self.lease_capital_limits.write();
            let mut accepted_perp_levs: HashMap<(String, ExchangeId, String), (String, Decimal)> =
                HashMap::new();
            let now_ms = Utc::now().timestamp_millis();
            for lease in leases_arc.iter() {
                self.coordinator.set_instance_target_leverage(
                    &lease.instance_id,
                    lease.target_leverage.max(Decimal::ONE),
                );
                if lease.enabled {
                    revoked_guard.remove(&lease.instance_id);
                    if lease.allocated_capital_usd > Decimal::ZERO {
                        cap_guard.insert(lease.instance_id.clone(), lease.allocated_capital_usd);
                    }
                    self.claim_perp_exclusivity_for_lease(lease, &mut accepted_perp_levs, now_ms);
                } else {
                    self.portfolio
                        .release_perp_claims_for_instance(&lease.instance_id);
                    self.locally_fault_paused_instances
                        .write()
                        .remove(&lease.instance_id);
                    self.instance_gate_notices
                        .write()
                        .remove(&lease.instance_id);
                }
            }
        }

        self.snapshot_active_routing_into_fenced_table();
        self.prune_settled_fenced_account_routing();
        self.trigger_background_leverage_sync_if_needed();
    }

    fn claim_perp_exclusivity_for_lease(
        &self,
        lease: &StrategyAssignmentLease,
        accepted_perp_levs: &mut HashMap<(String, ExchangeId, String), (String, Decimal)>,
        now_ms: i64,
    ) {
        if !Self::lease_requires_perp_leverage(lease) {
            return;
        }
        let eff_lev = lease.target_leverage.max(Decimal::ONE);
        for (scope_key, acct_id) in &lease.claimed_accounts {
            let Some((ex_str, sym_part)) = scope_key.split_once(':') else {
                continue;
            };
            let Some(ex) = Self::parse_exchange_key(ex_str) else {
                continue;
            };
            let syms: Vec<&str> = if sym_part == "*" {
                lease.symbols.iter().map(String::as_str).collect()
            } else {
                vec![sym_part]
            };
            for sym in syms {
                self.record_fenced_position_routing_binding(
                    Some(&lease.instance_id),
                    ex,
                    sym,
                    acct_id,
                );
                let key = (
                    acct_id.trim().to_ascii_lowercase(),
                    ex,
                    sym.trim().to_ascii_uppercase(),
                );
                if let Some((owner_id, owner_lev)) = accepted_perp_levs.get(&key) {
                    if owner_id != &lease.instance_id && *owner_lev != eff_lev {
                        let conflict_msg = format!(
                            "Perp leverage conflict on account '{}' ({} {}): '{}' uses {}x while '{}' uses {}x",
                            acct_id, ex, sym, owner_id, owner_lev, lease.instance_id, eff_lev
                        );
                        self.pause_instance_new_orders(&lease.instance_id);
                        self.record_instance_gate_notice(
                            &lease.instance_id,
                            "perp_leverage_conflict",
                            conflict_msg,
                            now_ms,
                        );
                        continue;
                    }
                } else {
                    accepted_perp_levs.insert(key, (lease.instance_id.clone(), eff_lev));
                }
            }
        }
    }

    /// 仅真实实盘阶段（`canary_live` / `production_live`）且未暂停开新单的永续租约需要同步杠杆，严禁 `shadow_paper` 观察策略写入实盘账户杠杆。
    pub(super) fn lease_requires_perp_leverage(lease: &StrategyAssignmentLease) -> bool {
        matches!(lease.stage_key.as_str(), "canary_live" | "production_live")
            && !lease.pause_new_orders
            && (lease.kline_live_seal.is_some() || Self::archetype_uses_perp(&lease.archetype_key))
    }

    pub(super) fn archetype_uses_perp(archetype_key: &str) -> bool {
        matches!(
            archetype_key,
            "perp_spatial_taker"
                | "perp_basis_mean_reversion"
                | "lead_lag_maker_basis_mr"
                | "derivatives_funding_lifecycle"
                | "cross_perp_funding_arb"
                | "spot_perp_funding"
                | "quant_hl_cascade"
                | "quant_onchain_liquidation_cascade"
                | "quant_funding_snapback"
                | "quant_ofi_lead_lag"
                | "quant_obi_reversal"
                | "quant_micro_obi_reversal"
                | "quant_vol_breakout"
                | "quant_volatility_breakout"
                | "quant_xs_momentum"
                | "quant_ml_gbdt"
                | "quant_adaptive_grid"
                | "quant_pair_mean_reversion"
                | "quant_bollinger_limit_fade"
                | "quant_as_market_maker"
                | "quant_mtf_trend_trailing"
                | "quant_oi_funding_squeeze"
                | "quant_cvd_absorption_divergence"
        )
    }

    pub(super) fn parse_exchange_key(raw: &str) -> Option<ExchangeId> {
        ExchangeId::ALL
            .into_iter()
            .find(|ex| ex.as_str().eq_ignore_ascii_case(raw.trim()))
    }

    /// 记录指定策略实例最新一次被风控或资金门禁拦截的原因，供遥测线程同步至策略详情页展示。
    pub fn record_instance_gate_notice(
        &self,
        instance_id: &str,
        code: &str,
        message: impl Into<String>,
        now_ms: i64,
    ) {
        if instance_id.is_empty() || instance_id == "unleased" {
            return;
        }
        self.instance_gate_notices.write().insert(
            instance_id.to_string(),
            StrategyGateNotice {
                code: code.to_string(),
                message: message.into(),
                updated_at_ms: now_ms,
            },
        );
    }

    /// 返回当前各策略实例最新门禁拦截诊断的快照副本。
    pub fn snapshot_instance_gate_notices(&self) -> HashMap<String, StrategyGateNotice> {
        let active_ids: HashSet<String> = self
            .leased_instances
            .load()
            .as_ref()
            .map(|list| {
                list.iter()
                    .filter(|l| l.enabled)
                    .map(|l| l.instance_id.clone())
                    .collect()
            })
            .unwrap_or_default();
        let mut guard = self.instance_gate_notices.write();
        guard.retain(|inst_id, notice| {
            active_ids.contains(inst_id) && notice.code != "lease_revoked_fenced"
        });
        guard.clone()
    }

    /// 同步控制面下发的各策略单边总分配资金上限（`allocated_capital_usd`）。
    pub fn sync_lease_capital_limits(&self, mut limits: HashMap<String, Decimal>) {
        if let Some(ref leases) = *self.leased_instances.load() {
            for lease in leases.iter() {
                if lease.allocated_capital_usd > Decimal::ZERO {
                    limits
                        .entry(lease.instance_id.clone())
                        .or_insert(lease.allocated_capital_usd);
                }
            }
        }
        *self.lease_capital_limits.write() = limits;
    }

    /// 解析指定策略租约的真实分配本金配额（`allocated_capital_usd`）。
    pub fn resolved_lease_allocated_capital(&self, lease: &StrategyAssignmentLease) -> Decimal {
        if lease.allocated_capital_usd > Decimal::ZERO {
            return lease.allocated_capital_usd;
        }
        self.lease_capital_limits
            .read()
            .get(&lease.instance_id)
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    /// 严格故障闭合计算指定策略租约当前已确认占用敞口（任一活跃永续仓位缺失有效盘口价格时返回 `Err`）。
    pub fn try_confirmed_instance_exposure_usd(
        &self,
        lease: &StrategyAssignmentLease,
    ) -> Result<Decimal, String> {
        let perp_used = self.portfolio.try_single_side_perp_exposure_for_scope(
            &lease.allowed_exchanges,
            &lease.symbols,
            &self.store,
        )?;
        let dir_used: Decimal = self
            .position_mgr
            .all_directional_positions()
            .into_iter()
            .filter(|d| {
                d.opening_strategy_id.as_deref() == Some(lease.instance_id.as_str())
                    && d.instrument == InstrumentType::Spot
            })
            .map(|d| d.notional_usd)
            .sum();
        Ok((perp_used + dir_used).round_dp(2))
    }

    /// 计算指定策略租约当前已确认占用敞口（永续单边实仓 + 本策略单腿方向型持仓），供事前原子配额切片统一核算！
    pub fn confirmed_instance_exposure_usd(&self, lease: &StrategyAssignmentLease) -> Decimal {
        self.try_confirmed_instance_exposure_usd(lease)
            .unwrap_or(Decimal::MAX)
    }

    /// 校验全量策略任一租约当前已确认敞口 + 未决在途敞口叠加本笔是否超出 `allocated_capital_usd`（若 `allocated_capital_usd <= 0` 或存在无法估值的在仓头寸，直接 Fail-Closed 视为溢出！）。
    pub fn check_lease_capital_overflow(
        &self,
        lease: &StrategyAssignmentLease,
        order_notional_usd: Decimal,
    ) -> Option<(Decimal, Decimal)> {
        let cap = self.resolved_lease_allocated_capital(lease);
        if cap <= Decimal::ZERO {
            return Some((Decimal::ZERO, Decimal::ZERO));
        }
        let Ok(confirmed_used) = self.try_confirmed_instance_exposure_usd(lease) else {
            return Some((cap, cap));
        };
        let inflight_used = self
            .portfolio
            .inflight_notional_for_instance(&lease.instance_id);
        let total_used = confirmed_used + inflight_used;
        (total_used + order_notional_usd > cap).then_some((total_used.round_dp(2), cap.round_dp(2)))
    }

    /// 同步控制面下发的各策略剩余亏损保护预算；若本地遥测发件箱已清空，则一并重置心跳窗口内累计盈亏。
    pub fn sync_lease_loss_budgets(
        &self,
        budgets: HashMap<String, Decimal>,
        reset_window_pnl: bool,
    ) {
        *self.lease_loss_budgets.write() = budgets;
        if reset_window_pnl {
            self.lease_window_pnl.write().clear();
        }
    }

    /// 判断指定策略实例在当前心跳窗口内的剩余亏损保护预算是否已耗尽（未开启保护的策略返回 `false`）。
    pub fn is_lease_loss_budget_exhausted(&self, instance_id: &str) -> bool {
        let Some(&budget) = self.lease_loss_budgets.read().get(instance_id) else {
            return false;
        };
        let window_pnl = self
            .lease_window_pnl
            .read()
            .get(instance_id)
            .copied()
            .unwrap_or(Decimal::ZERO);
        (budget + window_pnl) <= Decimal::ZERO
    }

    /// 记录指定策略在当前心跳周期内的本地成交盈亏增量，用于亚秒级单策略亏损熔断拦截。
    pub fn record_lease_window_pnl(&self, instance_id: &str, pnl_delta: Decimal) {
        let mut guard = self.lease_window_pnl.write();
        let entry = guard
            .entry(instance_id.to_string())
            .or_insert(Decimal::ZERO);
        *entry += pnl_delta;
    }
}
