//! 实盘账户池自动抢占、同密钥物理冲突仲裁（方案 C + 自动降级方案 A）及按策略最优杠杆空仓双向对齐。

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use futures_util::future::try_join_all;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::{ClusterFleetCoordinator, StrategyAssignmentLease};
use crate::accounts::{AccountEnvironment, AccountRegistry, ExchangeAccount};
use crate::alerts::AlertSeverity;
use crate::config::ExecutionMode;
use crate::engine::ArbitrageEngine;
use crate::execution::leverage::{Leverage, PerpConfig};
use crate::execution::live::WalletBalanceQuery;
use crate::rules::{InstanceLifecycleStage, StrategyArchetype, StrategyInstance};
use crate::types::{ArbitrageOpportunity, ExchangeId, InstrumentType, LeasedAccountCredentials};

const MAX_LEVERAGE_CAP: Decimal = dec!(20);
const POLL_INTERVAL: Duration = Duration::from_secs(2);
const RECHECK: Duration = Duration::from_secs(120);
const RETRY: Duration = Duration::from_secs(25);
const MAX_AGE: Duration = Duration::from_secs(240);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(8);
const ALERT_COOLDOWN_MS: i64 = 300_000;
const SYMBOL_INTERVAL: Duration = Duration::from_millis(350);

/// 实盘策略在账户池无空闲子账户、自动降级为「方案 A（同物理账户同币对互斥避让）」时的结构化冲突记录。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyPoolConflict {
    pub instance_id: String,
    pub owner_instance_id: String,
    pub owner_instance_name: String,
    pub my_target_leverage: Decimal,
    pub owner_target_leverage: Decimal,
    pub exchange: ExchangeId,
    pub shared_account_id: String,
    pub shared_account_label: String,
    pub conflicted_symbols: Vec<String>,
    pub active_symbols_count: usize,
    pub fully_blocked: bool,
}

/// 单个实盘账户当前被策略抢占使用的摘要信息。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountClaimedStrategySummary {
    pub instance_id: String,
    pub instance_name: String,
    pub target_leverage: Decimal,
    pub claimed_symbols: Vec<String>,
    pub pause_new_orders: bool,
}

/// 交易所账户池占用视图（含底层同密钥/同主钱包重复配置识别）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountPoolUsageView {
    pub account_id: String,
    pub physical_identity: String,
    pub duplicate_of_account_ids: Vec<String>,
    pub active_instances: Vec<AccountClaimedStrategySummary>,
}

#[derive(Clone)]
struct ClaimOwner {
    instance_id: String,
    instance_name: String,
    target_leverage: Decimal,
    account_id: String,
    account_label: String,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct ConflictKey {
    instance_id: String,
    owner_instance_id: String,
    exchange: ExchangeId,
    shared_account_id: String,
}

struct ConflictBucket {
    owner: ClaimOwner,
    my_target_leverage: Decimal,
    symbols: BTreeSet<String>,
}

#[derive(Default)]
struct PoolPlan {
    scopes: Vec<Scope>,
    conflicts: Vec<StrategyPoolConflict>,
    account_usage: HashMap<String, BTreeMap<String, AccountClaimedStrategySummary>>,
    errors: Vec<(String, anyhow::Error)>,
}

/// 单套策略在单个币对上抢占到的实盘账户集合及目标最优杠杆。
pub(super) struct Scope {
    pub(super) instance_id: String,
    pub(super) symbol: String,
    pub(super) uses_perp: bool,
    pub(super) desired_leverage: Decimal,
    pub(super) pause_new_orders: bool,
    pub(super) accounts: BTreeMap<ExchangeId, ExchangeAccount>,
}

impl Scope {
    /// 币对、所属策略、品种性质、目标杠杆、暂停新单状态及抢占账户凭据全部一致时复用上一次核验结果。
    fn matches(&self, other: &Self) -> bool {
        if self.instance_id != other.instance_id
            || self.symbol != other.symbol
            || self.uses_perp != other.uses_perp
            || self.desired_leverage != other.desired_leverage
            || self.pause_new_orders != other.pause_new_orders
            || self.accounts.len() != other.accounts.len()
        {
            return false;
        }
        self.accounts.iter().all(|(ex, acc)| {
            other
                .accounts
                .get(ex)
                .is_some_and(|a| a.account_id == acc.account_id && a.same_credentials(acc))
        })
    }

    /// 计算当前策略在该币对上兼顾风控上限与各参与所单币最高杠杆后的实际对齐目标倍数。
    pub(super) fn effective_target(
        desired_leverage: Decimal,
        readings: &[Leverage],
        risk_ceiling_cap: Decimal,
    ) -> Decimal {
        let ceiling = if risk_ceiling_cap >= Decimal::ONE {
            risk_ceiling_cap.min(MAX_LEVERAGE_CAP)
        } else {
            MAX_LEVERAGE_CAP
        };
        let base = desired_leverage.clamp(Decimal::ONE, ceiling);
        readings
            .iter()
            .filter_map(|r| r.max_leverage)
            .fold(base, Decimal::min)
            .max(Decimal::ONE)
    }
}

/// 记录单个策略币对账户组的最近一次杠杆对齐核验状态。
pub(super) struct Check {
    pub(super) scope: Arc<Scope>,
    pub(super) last: Option<(Instant, bool)>,
}

impl Check {
    fn due(&self) -> bool {
        self.last
            .is_none_or(|(at, ok)| at.elapsed() >= if ok { RECHECK } else { RETRY })
    }

    pub(super) fn ready(&self) -> bool {
        !self.scope.pause_new_orders
            && self
                .last
                .is_some_and(|(at, ok)| ok && at.elapsed() < MAX_AGE)
    }
}

/// 已核验通过的实盘合约授权与抢占子账户凭据打包结果。
#[derive(Default)]
pub(super) struct VerifiedPerpBundle {
    pub verified_perps: Vec<(String, ExchangeId, String)>,
    pub verified_perp_accounts: Vec<(String, ExchangeId, String, String)>,
    pub account_credentials: BTreeMap<String, LeasedAccountCredentials>,
}

struct DecryptedScopeCredential {
    api_key: String,
    api_secret: String,
    passphrase: String,
    clock_offset_ms: i64,
}

struct PrecomputedAccountPools {
    mainnet_by_ex: HashMap<ExchangeId, Vec<ExchangeAccount>>,
    enabled_by_ex: HashMap<ExchangeId, Vec<ExchangeAccount>>,
    primary_id_by_ex: HashMap<ExchangeId, String>,
    by_id: HashMap<String, ExchangeAccount>,
    has_any_mainnet: bool,
}

impl PrecomputedAccountPools {
    fn from_registry(registry: &AccountRegistry) -> Self {
        let all = registry.list();
        let mut mainnet_by_ex: HashMap<ExchangeId, Vec<ExchangeAccount>> = HashMap::new();
        let mut enabled_by_ex: HashMap<ExchangeId, Vec<ExchangeAccount>> = HashMap::new();
        let mut primary_id_by_ex: HashMap<ExchangeId, String> = HashMap::new();
        let mut by_id = HashMap::with_capacity(all.len());
        let mut has_any_mainnet = false;

        for ex in ExchangeId::ALL {
            let pool: Vec<ExchangeAccount> = registry
                .mainnet_pool_for_exchange(ex)
                .into_iter()
                .filter(|a| !a.withdraw_permission_warning)
                .collect();
            if !pool.is_empty() {
                has_any_mainnet = true;
            }
            mainnet_by_ex.insert(ex, pool);
            if let Some(p) = registry.primary_for_exchange(ex) {
                primary_id_by_ex.insert(ex, p.account_id);
            }
        }
        for acc in all {
            if acc.enabled {
                enabled_by_ex
                    .entry(acc.exchange)
                    .or_default()
                    .push(acc.clone());
            }
            by_id.insert(acc.account_id.clone(), acc);
        }
        Self {
            mainnet_by_ex,
            enabled_by_ex,
            primary_id_by_ex,
            by_id,
            has_any_mainnet,
        }
    }
}

impl ClusterFleetCoordinator {
    /// 判断指定账户在某币对上是否存在未平永续仓位或活跃挂单（用于优先锁住存量持仓及禁止持仓中途改杠杆）。
    fn account_symbol_has_live_exposure(
        engine: &ArbitrageEngine,
        acc: &ExchangeAccount,
        symbol: &str,
    ) -> bool {
        if engine
            .exchange_ledger
            .account_has_active_perp_exposure(&acc.account_id, symbol)
        {
            return true;
        }
        if !engine
            .portfolio
            .perp_position_for_account(&acc.account_id, acc.exchange, symbol)
            .is_zero()
        {
            return true;
        }
        let primary_match = engine
            .account_registry
            .primary_for_exchange(acc.exchange)
            .is_some_and(|p| p.account_id == acc.account_id);
        primary_match && !engine.portfolio.perp_position(acc.exchange, symbol).is_zero()
    }

    /// 解析某交易所下可供当前策略在给定币对上尝试抢占的有序正式网账户候选池（复用单轮预快照账户池，消除内层锁竞争与重复克隆）。
    fn candidate_pool_for_venue(
        engine: &ArbitrageEngine,
        pools: &PrecomputedAccountPools,
        rules_by_sym: &HashMap<String, crate::rules::SymbolRoutingRule>,
        inst: &StrategyInstance,
        ex: ExchangeId,
        symbol: &str,
    ) -> Result<Option<Vec<ExchangeAccount>>> {
        let registry = &engine.account_registry;
        let rule = rules_by_sym.get(&symbol.to_uppercase());
        let uses_perp = inst.archetype.uses_perp();
        if uses_perp {
            if rule.is_some_and(|r| !r.allows_perp_exchange(ex, registry)) {
                return Ok(None);
            }
            if !engine
                .catalog
                .is_pair_listed(ex, symbol, InstrumentType::Perp)
            {
                return Ok(None);
            }
        } else {
            if rule.is_some_and(|r| !r.allows_spot_exchange(ex, registry)) {
                return Ok(None);
            }
            if !engine
                .catalog
                .is_pair_listed(ex, symbol, InstrumentType::Spot)
            {
                return Ok(None);
            }
        }

        let mainnet_pool = pools
            .mainnet_by_ex
            .get(&ex)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        if mainnet_pool.is_empty() {
            let any_enabled = pools
                .enabled_by_ex
                .get(&ex)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            ensure!(!any_enabled.is_empty(), "{ex} 无执行账户");
            ensure!(
                !any_enabled.iter().all(|a| a.withdraw_permission_warning),
                "{ex} 账户开启了提币权限（违反零提币密钥红线），禁止实盘调度"
            );
            ensure!(
                any_enabled
                    .iter()
                    .any(|a| a.environment == AccountEnvironment::Mainnet),
                "{ex} 非正式交易账户"
            );
            anyhow::bail!("{ex} 缺少执行凭据");
        }

        if !inst.account_ids.is_empty() {
            let mut ordered: Vec<ExchangeAccount> = mainnet_pool
                .iter()
                .filter(|acc| inst.account_ids.contains(&acc.account_id))
                .cloned()
                .collect();
            if ordered.is_empty() {
                return Ok(None);
            }
            let is_canary = inst.stage == InstanceLifecycleStage::CanaryLive;
            let includes_primary_pool = pools
                .primary_id_by_ex
                .get(&ex)
                .is_some_and(|pid| ordered.iter().any(|a| &a.account_id == pid));
            if !is_canary && includes_primary_pool {
                for acc in mainnet_pool {
                    let id_low = acc.account_id.to_lowercase();
                    let is_explicit_master = id_low.contains("main") || id_low.contains("master");
                    if !is_explicit_master
                        && !ordered.iter().any(|x| x.account_id == acc.account_id)
                    {
                        ordered.push(acc.clone());
                    }
                }
            }
            return Ok(Some(ordered));
        }

        Ok(Some(mainnet_pool.to_vec()))
    }

    /// 校验抢占到的交易场所集合是否满足对应策略模型的最少腿数与主从角色约束。
    fn meets_archetype_venue_quorum(
        archetype: StrategyArchetype,
        primary_ex: Option<ExchangeId>,
        claimed: &BTreeMap<ExchangeId, ExchangeAccount>,
    ) -> bool {
        if archetype.is_cross_exchange() {
            primary_ex.is_some_and(|pex| claimed.contains_key(&pex)) && claimed.len() >= 2
        } else if archetype.is_multi_venue_mesh() {
            claimed.len() >= 2
        } else {
            !claimed.is_empty()
        }
    }

    /// 汇总所有启用的实盘合约策略，按「在途持仓优先 -> 正式实盘优先 -> 先启动优先」执行账户池抢占与方案 A 冲突降级。
    fn plan_pool_allocations(&self, engine: &ArbitrageEngine) -> PoolPlan {
        let mut plan = PoolPlan::default();
        let assignments: Vec<_> = self
            .assignments
            .read()
            .values()
            .filter(|l| l.enabled)
            .cloned()
            .collect();

        let mut candidates: Vec<(StrategyInstance, StrategyAssignmentLease)> = Vec::new();
        for assignment in assignments {
            if !matches!(
                assignment.stage_key.as_str(),
                "production_live" | "canary_live"
            ) {
                continue;
            }
            let Some(inst) = engine.rule_engine.get_instance(&assignment.instance_id) else {
                continue;
            };
            let live_stage = matches!(
                inst.stage,
                InstanceLifecycleStage::ProductionLive | InstanceLifecycleStage::CanaryLive
            );
            if !live_stage
                || !inst.enabled
                || (!inst.archetype.uses_perp() && !inst.archetype.uses_spot())
            {
                continue;
            }
            let Some(lease) = engine
                .rule_engine
                .filter_lease_by_rules(&assignment, &engine.account_registry)
            else {
                continue;
            };
            if inst.account_ids != lease.account_ids || inst.symbols != assignment.symbols {
                continue;
            }
            candidates.push((inst, lease));
        }

        candidates.sort_by(|(a, _), (b, _)| {
            let stage_rank = |s: InstanceLifecycleStage| -> u8 {
                if s == InstanceLifecycleStage::ProductionLive {
                    0
                } else {
                    1
                }
            };
            stage_rank(a.stage)
                .cmp(&stage_rank(b.stage))
                .then_with(|| a.activated_at_ms.cmp(&b.activated_at_ms))
                .then_with(|| a.instance_id.cmp(&b.instance_id))
        });

        let pools = PrecomputedAccountPools::from_registry(&engine.account_registry);
        let rules_by_sym: HashMap<String, crate::rules::SymbolRoutingRule> = engine
            .rule_engine
            .list_rules()
            .into_iter()
            .map(|r| (r.symbol.to_uppercase(), r))
            .collect();

        // 在途实仓防抢占硬锁：任何当前持有未平实盘合约头寸的子账户，严禁被后到的高优阶段或更早 activated_at_ms 的其他策略中途抢占！
        let mut live_exposure_locks: HashMap<(String, String), String> = HashMap::new();
        if pools.has_any_mainnet {
            for (inst, lease) in &candidates {
                if !inst.archetype.uses_perp() {
                    continue;
                }
                for symbol in &lease.symbols {
                    for &ex in &lease.allowed_exchanges {
                        let prev_claimed_id = lease
                            .claimed_accounts
                            .get(&format!("{}:{}", ex.as_str(), symbol))
                            .or_else(|| lease.claimed_accounts.get(&format!("{}:*", ex.as_str())));
                        let Some(ex_pool) = pools.mainnet_by_ex.get(&ex) else {
                            continue;
                        };
                        for acc in ex_pool {
                            if !Self::account_symbol_has_live_exposure(engine, acc, symbol) {
                                continue;
                            }
                            let explicitly_bound = !inst.account_ids.is_empty()
                                && inst.account_ids.contains(&acc.account_id);
                            let already_claimed = prev_claimed_id == Some(&acc.account_id);
                            if already_claimed || explicitly_bound {
                                live_exposure_locks
                                    .entry((acc.physical_identity_key(), symbol.clone()))
                                    .or_insert_with(|| inst.instance_id.clone());
                            }
                        }
                    }
                }
            }
            for stopped_inst in engine.rule_engine.list_instances() {
                if stopped_inst.enabled || stopped_inst.account_ids.is_empty() {
                    continue;
                }
                for sym in &stopped_inst.symbols {
                    for aid in &stopped_inst.account_ids {
                        let Some(acc) = pools.by_id.get(aid) else {
                            continue;
                        };
                        if acc.environment == AccountEnvironment::Mainnet
                            && Self::account_symbol_has_live_exposure(engine, acc, sym)
                        {
                            live_exposure_locks
                                .entry((acc.physical_identity_key(), sym.clone()))
                                .or_insert_with(|| stopped_inst.instance_id.clone());
                        }
                    }
                }
            }
        }

        let mut claims: HashMap<(String, String), ClaimOwner> = HashMap::new();
        let mut spot_claimed: HashSet<(String, String)> = HashSet::new();
        let mut raw_conflicts: BTreeMap<ConflictKey, ConflictBucket> = BTreeMap::new();
        let mut active_sym_counts: HashMap<String, usize> = HashMap::new();

        for (inst, lease) in &candidates {
            let uses_perp = inst.archetype.uses_perp();
            let target_lev = inst.effective_target_leverage();
            for symbol in &lease.symbols {
                if inst.pause_new_orders
                    && !Self::instance_has_live_symbol_exposure(engine, inst, lease, symbol)
                {
                    continue;
                }
                let mut venue_claimed = BTreeMap::new();
                let mut symbol_conflicts = Vec::new();
                let mut venue_err: Option<anyhow::Error> = None;

                for &ex in &lease.allowed_exchanges {
                    match Self::candidate_pool_for_venue(
                        engine,
                        &pools,
                        &rules_by_sym,
                        inst,
                        ex,
                        symbol,
                    ) {
                        Ok(None) => continue,
                        Err(e) => {
                            if uses_perp {
                                venue_err = Some(e);
                                break;
                            }
                            continue;
                        }
                        Ok(Some(pool)) => {
                            if uses_perp {
                                let picked = pool.iter().find(|acc| {
                                    let key = (acc.physical_identity_key(), symbol.clone());
                                    !claims.contains_key(&key)
                                        && live_exposure_locks
                                            .get(&key)
                                            .is_none_or(|holder| holder == &inst.instance_id)
                                });
                                if let Some(acc) = picked {
                                    venue_claimed.insert(ex, acc.clone());
                                } else if let Some(first_acc) = pool.first() {
                                    let key = (first_acc.physical_identity_key(), symbol.clone());
                                    if let Some(owner) = claims.get(&key) {
                                        symbol_conflicts.push((ex, first_acc.clone(), owner.clone()));
                                    } else if let Some(locked_id) = live_exposure_locks.get(&key) {
                                        symbol_conflicts.push((
                                            ex,
                                            first_acc.clone(),
                                            ClaimOwner {
                                                instance_id: locked_id.clone(),
                                                instance_name: locked_id.clone(),
                                                target_leverage: Decimal::ONE,
                                                account_id: first_acc.account_id.clone(),
                                                account_label: first_acc.label.clone(),
                                            },
                                        ));
                                    }
                                }
                            } else {
                                let picked = pool
                                    .iter()
                                    .find(|acc| {
                                        let key = (acc.physical_identity_key(), symbol.clone());
                                        !claims.contains_key(&key) && !spot_claimed.contains(&key)
                                    })
                                    .or_else(|| {
                                        pool.iter().find(|acc| {
                                            let key = (acc.physical_identity_key(), symbol.clone());
                                            !claims.contains_key(&key)
                                        })
                                    })
                                    .or_else(|| pool.first());
                                if let Some(acc) = picked {
                                    venue_claimed.insert(ex, acc.clone());
                                }
                            }
                        }
                    }
                }

                if let Some(err) = venue_err {
                    plan.errors.push((symbol.clone(), err));
                    continue;
                }

                if Self::meets_archetype_venue_quorum(
                    inst.archetype,
                    lease.primary_exchange,
                    &venue_claimed,
                ) {
                    for acc in venue_claimed.values() {
                        let key = (acc.physical_identity_key(), symbol.clone());
                        if uses_perp {
                            claims.insert(
                                key,
                                ClaimOwner {
                                    instance_id: inst.instance_id.clone(),
                                    instance_name: inst.name.clone(),
                                    target_leverage: target_lev,
                                    account_id: acc.account_id.clone(),
                                    account_label: acc.label.clone(),
                                },
                            );
                        } else {
                            spot_claimed.insert(key);
                        }
                        let entry = plan
                            .account_usage
                            .entry(acc.account_id.clone())
                            .or_default()
                            .entry(inst.instance_id.clone())
                            .or_insert_with(|| AccountClaimedStrategySummary {
                                instance_id: inst.instance_id.clone(),
                                instance_name: inst.name.clone(),
                                target_leverage: target_lev,
                                claimed_symbols: Vec::new(),
                                pause_new_orders: inst.pause_new_orders,
                            });
                        if !entry.claimed_symbols.contains(symbol) {
                            entry.claimed_symbols.push(symbol.clone());
                        }
                    }
                    *active_sym_counts.entry(inst.instance_id.clone()).or_insert(0) += 1;
                    plan.scopes.push(Scope {
                        instance_id: inst.instance_id.clone(),
                        symbol: symbol.clone(),
                        uses_perp,
                        desired_leverage: target_lev,
                        pause_new_orders: inst.pause_new_orders,
                        accounts: venue_claimed,
                    });
                } else if uses_perp
                    && symbol_conflicts.is_empty()
                    && lease.archetype_key == "spatial_maker_taker"
                {
                    plan.errors
                        .push((symbol.clone(), anyhow::anyhow!("主交易所无可用对冲合约")));
                }

                for (ex, _shared_acc, owner) in symbol_conflicts {
                    let ckey = ConflictKey {
                        instance_id: inst.instance_id.clone(),
                        owner_instance_id: owner.instance_id.clone(),
                        exchange: ex,
                        shared_account_id: owner.account_id.clone(),
                    };
                    let bucket = raw_conflicts.entry(ckey).or_insert_with(|| ConflictBucket {
                        owner,
                        my_target_leverage: target_lev,
                        symbols: BTreeSet::new(),
                    });
                    bucket.symbols.insert(symbol.clone());
                }
            }
        }

        for (ckey, bucket) in raw_conflicts {
            let active_cnt = active_sym_counts.get(&ckey.instance_id).copied().unwrap_or(0);
            plan.conflicts.push(StrategyPoolConflict {
                instance_id: ckey.instance_id,
                owner_instance_id: ckey.owner_instance_id,
                owner_instance_name: bucket.owner.instance_name,
                my_target_leverage: bucket.my_target_leverage,
                owner_target_leverage: bucket.owner.target_leverage,
                exchange: ckey.exchange,
                shared_account_id: bucket.owner.account_id,
                shared_account_label: bucket.owner.account_label,
                conflicted_symbols: bucket.symbols.into_iter().collect(),
                active_symbols_count: active_cnt,
                fully_blocked: active_cnt == 0,
            });
        }
        plan
    }

    fn instance_has_live_symbol_exposure(
        engine: &ArbitrageEngine,
        inst: &StrategyInstance,
        lease: &StrategyAssignmentLease,
        symbol: &str,
    ) -> bool {
        for &ex in &lease.allowed_exchanges {
            for acc in engine.account_registry.mainnet_pool_for_exchange(ex) {
                if (inst.account_ids.is_empty() || inst.account_ids.contains(&acc.account_id))
                    && Self::account_symbol_has_live_exposure(engine, &acc, symbol)
                {
                    return true;
                }
            }
        }
        false
    }

    /// 单轮计算并同时返回账户池冲突列表与各账户占用视图（消除 `dashboard_snapshot` 中对 `plan_pool_allocations` 的 3 倍重复执行）。
    pub fn pool_conflicts_and_account_usage(
        &self,
        engine: &ArbitrageEngine,
    ) -> (Vec<StrategyPoolConflict>, Vec<AccountPoolUsageView>) {
        let plan = self.plan_pool_allocations(engine);
        let dup_map = engine.account_registry.duplicate_credential_peers();
        let usage = engine
            .account_registry
            .list()
            .into_iter()
            .map(|acc| {
                let active_instances = plan
                    .account_usage
                    .get(&acc.account_id)
                    .map(|m| m.values().cloned().collect())
                    .unwrap_or_default();
                AccountPoolUsageView {
                    physical_identity: acc.physical_identity_key(),
                    duplicate_of_account_ids: dup_map
                        .get(&acc.account_id)
                        .cloned()
                        .unwrap_or_default(),
                    account_id: acc.account_id,
                    active_instances,
                }
            })
            .collect();
        (plan.conflicts, usage)
    }

    /// 返回当前所有实盘策略因缺少空闲子账户而自动降级至「方案 A」的冲突清单（供策略列表与状态快照展示提醒）。
    pub fn strategy_pool_conflicts(&self, engine: &ArbitrageEngine) -> Vec<StrategyPoolConflict> {
        self.plan_pool_allocations(engine).conflicts
    }

    /// 返回所有注册账户的实盘策略池占用状态及底层同密钥重复配置检测结果（供交易所管理界面展示）。
    pub fn account_pool_usage(&self, engine: &ArbitrageEngine) -> Vec<AccountPoolUsageView> {
        self.pool_conflicts_and_account_usage(engine).1
    }

    /// 刷新实盘模式下的杠杆对齐核验任务集合，自动淘汰已停用、切换为暂停新单或变更了杠杆/账户范围的旧授权。
    pub(crate) fn refresh_leverage_scopes(&self, engine: &ArbitrageEngine) {
        if engine.config_mgr.get().execution_mode != ExecutionMode::Live {
            self.leverage_checks.write().clear();
            return;
        }
        let plan = self.plan_pool_allocations(engine);
        for (sym, err) in &plan.errors {
            Self::leverage_alert(engine, sym, err);
        }
        let active_scopes: Vec<Scope> = plan
            .scopes
            .into_iter()
            .filter(|s| s.uses_perp && !s.pause_new_orders)
            .collect();
        let mut checks = self.leverage_checks.write();
        checks.retain(|c| active_scopes.iter().any(|g| g.matches(&c.scope)));
        for group in active_scopes {
            if !checks.iter().any(|c| group.matches(&c.scope)) {
                checks.push(Check {
                    scope: Arc::new(group),
                    last: None,
                });
            }
        }
    }

    /// 向 `arb-worker` 组装已通过杠杆对齐且未处于「暂停新单」及未冲突的合约开仓授权与对应抢占子账户凭据。
    pub(super) fn verified_perp_bundle(
        &self,
        engine: &ArbitrageEngine,
        leases: &mut [StrategyAssignmentLease],
        checks_legs: bool,
    ) -> VerifiedPerpBundle {
        self.refresh_leverage_scopes(engine);
        let plan = self.plan_pool_allocations(engine);
        let checks = self.leverage_checks.read();
        let mut bundle = VerifiedPerpBundle::default();

        for lease in leases {
            let mut is_spot_only = false;
            if let Some(inst) = engine.rule_engine.get_instance(&lease.instance_id) {
                lease.target_leverage = inst.effective_target_leverage();
                lease.pause_new_orders = inst.pause_new_orders;
                is_spot_only = !inst.archetype.uses_perp();
            }
            if !matches!(lease.stage_key.as_str(), "production_live" | "canary_live") {
                continue;
            }
            if is_spot_only {
                if !lease.pause_new_orders {
                    for spot_scope in plan
                        .scopes
                        .iter()
                        .filter(|s| !s.uses_perp && s.instance_id == lease.instance_id)
                    {
                        if !lease.symbols.contains(&spot_scope.symbol) {
                            continue;
                        }
                        for (&ex, acc) in &spot_scope.accounts {
                            if !lease.allowed_exchanges.contains(&ex)
                                || acc.withdraw_permission_warning
                            {
                                continue;
                            }
                            lease.claimed_accounts.insert(
                                format!("{}:{}", ex.as_str(), spot_scope.symbol),
                                acc.account_id.clone(),
                            );
                            lease
                                .claimed_accounts
                                .entry(format!("{}:*", ex.as_str()))
                                .or_insert_with(|| acc.account_id.clone());
                            if !bundle.account_credentials.contains_key(&acc.account_id) {
                                if let Ok((k, s, p)) =
                                    engine.account_registry.decrypt_credentials(&acc.account_id)
                                {
                                    bundle.account_credentials.insert(
                                        acc.account_id.clone(),
                                        LeasedAccountCredentials {
                                            account_id: acc.account_id.clone(),
                                            exchange: ex,
                                            is_testnet: acc.environment
                                                == AccountEnvironment::ExchangeTestnet,
                                            api_key: k,
                                            api_secret: s,
                                            passphrase: p,
                                            clock_offset_ms: acc.clock_offset_ms,
                                        },
                                    );
                                }
                            }
                        }
                    }
                }
                continue;
            }
            if !checks_legs {
                lease.symbols.clear();
                continue;
            }
            if lease.pause_new_orders {
                continue;
            }
            for check in checks.iter().filter(|check| check.ready()) {
                if check.scope.instance_id != lease.instance_id
                    || !lease.symbols.contains(&check.scope.symbol)
                {
                    continue;
                }
                for (&ex, acc) in &check.scope.accounts {
                    if !lease.allowed_exchanges.contains(&ex) || acc.withdraw_permission_warning {
                        continue;
                    }
                    bundle.verified_perps.push((
                        lease.instance_id.clone(),
                        ex,
                        check.scope.symbol.clone(),
                    ));
                    bundle.verified_perp_accounts.push((
                        lease.instance_id.clone(),
                        ex,
                        check.scope.symbol.clone(),
                        acc.account_id.clone(),
                    ));
                    lease.claimed_accounts.insert(
                        format!("{}:{}", ex.as_str(), check.scope.symbol),
                        acc.account_id.clone(),
                    );
                    lease
                        .claimed_accounts
                        .entry(format!("{}:*", ex.as_str()))
                        .or_insert_with(|| acc.account_id.clone());

                    if !bundle.account_credentials.contains_key(&acc.account_id) {
                        if let Ok((k, s, p)) =
                            engine.account_registry.decrypt_credentials(&acc.account_id)
                        {
                            bundle.account_credentials.insert(
                                acc.account_id.clone(),
                                LeasedAccountCredentials {
                                    account_id: acc.account_id.clone(),
                                    exchange: ex,
                                    is_testnet: acc.environment
                                        == AccountEnvironment::ExchangeTestnet,
                                    api_key: k,
                                    api_secret: s,
                                    passphrase: p,
                                    clock_offset_ms: acc.clock_offset_ms,
                                },
                            );
                        }
                    }
                }
            }
        }
        bundle
    }

    #[cfg(test)]
    pub(super) fn verified_perps(
        &self,
        engine: &ArbitrageEngine,
        leases: &mut [StrategyAssignmentLease],
        checks_legs: bool,
    ) -> Vec<(String, ExchangeId, String)> {
        self.verified_perp_bundle(engine, leases, checks_legs)
            .verified_perps
    }

    /// 本地实盘执行入口逐腿核验当前策略是否持有该币对已对齐的开仓授权。
    pub(crate) fn permits_perp_entry(
        &self,
        instance: Option<&str>,
        opp: &ArbitrageOpportunity,
    ) -> bool {
        let checks = self.leverage_checks.read();
        opp.legs
            .iter()
            .filter(|leg| leg.instrument == InstrumentType::Perp)
            .all(|leg| {
                checks.iter().any(|check| {
                    check.ready()
                        && instance.is_some_and(|id| check.scope.instance_id == id)
                        && check.scope.symbol == leg.symbol
                        && check.scope.accounts.contains_key(&leg.exchange)
                })
            })
    }

    /// 启动单一后台杠杆对齐任务，按币对限速串行推进，单币对跨交易所并发查询。
    pub fn spawn_leverage_checks(
        &self,
        engine: ArbitrageEngine,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<JoinHandle<()>> {
        let client = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let fleet = self.clone();
        Ok(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(POLL_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => fleet.check_due_leverage(&engine, &client, &shutdown).await,
                }
            }
        }))
    }

    async fn check_due_leverage(
        &self,
        engine: &ArbitrageEngine,
        client: &Client,
        shutdown: &watch::Receiver<bool>,
    ) {
        self.refresh_leverage_scopes(engine);
        let due: Vec<_> = self
            .leverage_checks
            .read()
            .iter()
            .filter(|c| c.due())
            .map(|c| c.scope.clone())
            .collect();
        let total_due = due.len();
        for (idx, scope) in due.into_iter().enumerate() {
            if *shutdown.borrow()
                || self.is_cluster_paused()
                || engine.risk_engine.is_circuit_breaker_active()
            {
                break;
            }
            if !self.scope_active(&scope) {
                continue;
            }
            let mut stop = shutdown.clone();
            let outcome = tokio::select! {
                _ = stop.changed() => break,
                result = self.align_leverage(engine, client, &scope) => result,
            };
            self.record_check(&scope, outcome.is_ok());
            if let Err(error) = outcome {
                Self::leverage_alert(engine, &scope.symbol, &error);
            }
            if idx + 1 < total_due {
                tokio::time::sleep(SYMBOL_INTERVAL).await;
            }
        }
    }

    fn scope_active(&self, scope: &Arc<Scope>) -> bool {
        self.leverage_checks
            .read()
            .iter()
            .any(|c| Arc::ptr_eq(&c.scope, scope))
    }

    pub(super) fn record_check(&self, scope: &Arc<Scope>, success: bool) {
        let mut checks = self.leverage_checks.write();
        if let Some(check) = checks.iter_mut().find(|c| Arc::ptr_eq(&c.scope, scope)) {
            check.last = Some((Instant::now(), success));
        }
    }

    /// 解密并校验当前策略币对作用域内全部参与账户的正式网执行凭据与时钟偏移。
    fn decrypt_scope_credentials(
        engine: &ArbitrageEngine,
        scope: &Scope,
    ) -> Result<Vec<DecryptedScopeCredential>> {
        let mut keys = Vec::with_capacity(scope.accounts.len());
        for acc in scope.accounts.values() {
            let current = engine
                .account_registry
                .get(&acc.account_id)
                .filter(|a| a.enabled && a.environment == AccountEnvironment::Mainnet)
                .context("执行账户已禁用或切出正式网")?;
            ensure!(current.same_credentials(acc), "执行账户凭据已变化");
            let (api_key, api_secret, passphrase) = engine
                .account_registry
                .decrypt_credentials(&acc.account_id)
                .map_err(|_| anyhow::anyhow!("账户凭据不可用"))?;
            keys.push(DecryptedScopeCredential {
                api_key,
                api_secret,
                passphrase,
                clock_offset_ms: current.clock_offset_ms,
            });
        }
        Ok(keys)
    }

    /// 读取抢占账户组当前杠杆并计算策略实际对齐目标，仅在空仓无挂单时双向调升/调降并回读全组确认。
    async fn align_leverage(
        &self,
        engine: &ArbitrageEngine,
        client: &Client,
        scope: &Arc<Scope>,
    ) -> Result<()> {
        let cfg = engine.config_mgr.get();
        let keys = Self::decrypt_scope_credentials(engine, scope)?;
        let mut configs = Vec::with_capacity(scope.accounts.len());
        for (acc, cred) in scope.accounts.values().zip(&keys) {
            if acc.exchange == ExchangeId::Astralx {
                // AstralX Perp 在每笔委托请求体中随单下发目标杠杆倍数，无需调用独立预设杠杆接口
                continue;
            }
            let base = cfg
                .exchanges
                .get(acc.exchange)
                .perp_rest_url
                .trim_end_matches('/');
            let wallet = WalletBalanceQuery {
                exchange: acc.exchange,
                is_testnet: false,
                api_key: cred.api_key.trim(),
                api_secret: cred.api_secret.trim(),
                passphrase: cred.passphrase.trim(),
                clock_offset_ms: cred.clock_offset_ms,
            };
            configs.push((
                acc,
                PerpConfig {
                    client,
                    wallet,
                    base,
                    symbol: &scope.symbol,
                },
            ));
        }

        if configs.is_empty() {
            return Ok(());
        }
        let mut readings = Self::read_leverage(&configs).await?;
        for ((_, perp_cfg), reading) in configs.iter().zip(readings.iter_mut()) {
            if !reading.aligned(scope.desired_leverage) {
                perp_cfg.enrich_max_leverage(reading).await;
            }
        }
        let raw_target =
            Scope::effective_target(scope.desired_leverage, &readings, MAX_LEVERAGE_CAP);
        let whole_only = scope.accounts.keys().any(|ex| {
            matches!(
                ex,
                ExchangeId::Binance | ExchangeId::Hyperliquid | ExchangeId::Hotcoin
            )
        });
        let target = if whole_only {
            raw_target.trunc().max(Decimal::ONE)
        } else {
            raw_target
        };
        if readings.iter().all(|v| v.aligned(target)) {
            return Ok(());
        }
        self.record_check(scope, false);
        self.apply_venue_leverage_updates(engine, scope, &configs, readings, target)
            .await?;

        let confirmed = Self::read_leverage(&configs).await?;
        ensure!(
            confirmed.iter().all(|v| v.aligned(target)),
            "交易所杠杆回读不一致"
        );
        Ok(())
    }

    /// 逐交易所在确认空仓无挂单后向远端提交杠杆对齐请求。
    async fn apply_venue_leverage_updates(
        &self,
        engine: &ArbitrageEngine,
        scope: &Arc<Scope>,
        configs: &[(&ExchangeAccount, PerpConfig<'_>)],
        readings: Vec<Leverage>,
        target: Decimal,
    ) -> Result<()> {
        for ((acc, perp_cfg), observed) in configs.iter().zip(readings) {
            if observed.aligned(target) {
                continue;
            }
            ensure!(
                !Self::account_symbol_has_live_exposure(engine, acc, &scope.symbol),
                "{} {} 存在在途持仓或未成交挂单，待空仓后再切换至 {}x 杠杆",
                acc.exchange,
                scope.symbol,
                target
            );
            let flat_and_active = || {
                self.refresh_leverage_scopes(engine);
                let paused =
                    self.is_cluster_paused() || engine.risk_engine.is_circuit_breaker_active();
                self.scope_active(scope)
                    && !paused
                    && !Self::account_symbol_has_live_exposure(engine, acc, &scope.symbol)
            };
            perp_cfg
                .align(observed, target, flat_and_active)
                .await
                .with_context(|| format!("{} 对齐 {}x 杠杆失败", perp_cfg.wallet.exchange, target))?;
            tracing::info!(
                instance = %scope.instance_id,
                account = %acc.account_id,
                symbol = %scope.symbol,
                exchange = %perp_cfg.wallet.exchange,
                %target,
                "已完成策略最优合约杠杆对齐提交，等待全组回读确认"
            );
        }
        Ok(())
    }

    async fn read_leverage(configs: &[(&ExchangeAccount, PerpConfig<'_>)]) -> Result<Vec<Leverage>> {
        try_join_all(configs.iter().map(|(_, cfg)| async move {
            cfg.read()
                .await
                .with_context(|| format!("{} 查询失败", cfg.wallet.exchange))
        }))
        .await
    }

    fn leverage_alert(engine: &ArbitrageEngine, symbol: &str, error: &anyhow::Error) {
        let key = format!("leverage:{symbol}");
        let message = format!("{symbol} 杠杆核对未通过，暂停相关新开仓。{error:#}");
        engine.alert_mgr.emit_deduped(
            &key,
            ALERT_COOLDOWN_MS,
            AlertSeverity::Warning,
            "leverage",
            "合约杠杆核对失败",
            message,
        );
    }
}

#[cfg(test)]
mod tests;
