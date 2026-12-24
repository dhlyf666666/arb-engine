//! 账户分片隔离的交易所防封号合规风控与独立限频逃生配额引擎（`AntiBanGuard`）：
//! - 所有冷却、限频滑窗、UFR 报撤比、连续硬拒单与在途互斥均按 `(account_scope, ExchangeId)` 舱壁隔离，单一子账户异常绝不株连同所健康子账户；
//! - 在途同币对互斥锁由 `InflightLegsGuard` RAII 引用计数严格守护直至未知态对账完全收敛，彻底废除 6 秒硬超时提前解锁漏洞；
//! - 为 `Cancel` 与 `Reduce-Only` 平仓指令预留独立高优逃生限频配额池，新开仓流量任何情况下无法耗尽逃生通道。

use std::collections::{HashMap, VecDeque};

use tracing::{error, warn};

use crate::risk::RiskRejectionReason;
use crate::types::{ExchangeId, InstrumentType, PlannedLeg, Side};

/// 默认主池账户作用域键（当未绑定显式子账户时使用）。
pub const DEFAULT_ACCOUNT_SCOPE: &str = "venue-default";

/// 单账户单交易所每秒允许下发的新开仓订单上限。
const LIVE_VENUE_MAX_ORDERS_PER_SEC: usize = 5;
/// 单账户单交易所每 60 秒允许下发的新开仓订单上限。
const LIVE_VENUE_MAX_ORDERS_PER_MIN: usize = 48;

/// 单账户单交易所独立预留的每秒高优逃生通道配额（专供 `Cancel` / `Reduce-Only` / `Rollback`，与新开仓池物理隔离）。
const ESCAPE_HATCH_MAX_ORDERS_PER_SEC: usize = 25;
/// 单账户单交易所独立预留的每分钟高优逃生通道配额。
const ESCAPE_HATCH_MAX_ORDERS_PER_MIN: usize = 300;

/// 秒级发单滑窗时长（毫秒）。
const RATE_WINDOW_SEC_MS: i64 = 1_000;
/// 分钟级发单滑窗时长（毫秒）。
const RATE_WINDOW_MIN_MS: i64 = 60_000;

/// 报撤比与未成交率（UFR）滚动统计时间窗（10 分钟，对齐币安 `-4400` 量化规则考核周期）。
const UFR_WINDOW_MS: i64 = 600_000;
/// 单所单币对在 10 分钟窗口内触发 UFR 考核的最小开仓报单样本数。
const SYMBOL_UFR_MIN_SAMPLES: usize = 12;
/// 单所单币对在 10 分钟窗口内的最低安全成交率百分比（15%，即未成交率 `UFR <= 85%`）。
const SYMBOL_MIN_FILL_RATIO_PCT: usize = 15;
/// 单交易所全局在 10 分钟窗口内触发 UFR 考核的最小开仓报单样本数。
const VENUE_UFR_MIN_SAMPLES: usize = 28;
/// 单交易所全局在 10 分钟窗口内的最低安全成交率百分比（12%，即未成交率 `UFR <= 88%`）。
const VENUE_MIN_FILL_RATIO_PCT: usize = 12;
/// Hyperliquid 链上 L1 动作预算保护的 10 分钟最小样本数。
const HL_ACTION_BUDGET_MIN_SAMPLES: usize = 12;
/// Hyperliquid 链上 L1 最低安全成交率百分比（20%）。
const HL_MIN_FILL_RATIO_PCT: usize = 20;
/// 触发单币对或常规交易所 UFR 熔断后的冷却时长（3 分钟）。
const UFR_BREACH_COOLDOWN_MS: i64 = 180_000;
/// 触发 Hyperliquid 链上动作预算保护后的冷却时长（4 分钟）。
const HL_UFR_BREACH_COOLDOWN_MS: i64 = 240_000;

/// 同账户同所同市场同币对新开仓成交后，拦截反向新开仓对倒的最小冷却窗口（15 秒）。
const ANTI_WASH_FLIP_COOLDOWN_MS: i64 = 15_000;

/// 命中 HTTP `418`、IP 封禁或 `-4400` 量化规则违规后的强隔离冷却时长（15 分钟）。
const SEVERE_BAN_COOLDOWN_MS: i64 = 900_000;
/// 命中 HTTP `429`、`-1003`、`-1015`、`50011`、`10006` 网关限流后的基础退避时长（90 秒）。
const RATE_LIMIT_BASE_COOLDOWN_MS: i64 = 90_000;
/// 网关限流退避随机正抖动跨度（`0..25` 秒）。
const RATE_LIMIT_JITTER_SPAN_MS: i64 = 25_000;

/// 连续硬拒单滚动判定窗口（60 秒）。
const CONSECUTIVE_REJECT_WINDOW_MS: i64 = 60_000;
/// 同账户同所同币对触发暂停冷却的连续硬拒单阈值（3 次）。
const MAX_CONSECUTIVE_SYMBOL_REJECTS: u32 = 3;
/// 同账户同所同币对连续硬拒单后的自动冷却时长（120 秒）。
const SYMBOL_REJECT_COOLDOWN_MS: i64 = 120_000;
/// 实盘同路由发单冷却的随机微抖动跨度（`0..450` 毫秒）。
const LIVE_ROUTE_COOLDOWN_JITTER_SPAN_MS: i64 = 450;

type ScopedVenueKey = (String, ExchangeId);
type ScopedVenueSymbolKey = (String, ExchangeId, String);
pub(crate) type ScopedLegMutexKey = (String, ExchangeId, InstrumentType, String);

/// 规范化子账户作用域标识（空值或空白统一收敛为 `"venue-default"`）。
pub(crate) fn normalize_account_scope(account_id: Option<&str>) -> String {
    match account_id.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => raw.to_ascii_lowercase(),
        None => DEFAULT_ACCOUNT_SCOPE.to_string(),
    }
}

/// 从路由子账户映射表中提取指定交易所的作用域标识。
pub(crate) fn resolve_leg_account_scope(
    scoped_accounts: Option<&HashMap<ExchangeId, String>>,
    exchange: ExchangeId,
) -> String {
    normalize_account_scope(scoped_accounts.and_then(|m| m.get(&exchange)).map(String::as_str))
}

/// 记录单次报单执行结果的参数载体。
#[derive(Debug, Clone, Copy)]
pub struct OrderOutcomeFeedback<'a> {
    pub exchange: ExchangeId,
    pub symbol: &'a str,
    pub instrument: InstrumentType,
    pub side: Side,
    pub is_rollback: bool,
    pub filled: bool,
    pub error_msg: Option<&'a str>,
    pub now_ms: i64,
}

/// 单子账户单交易所独立预留逃生限频预算实时水位快照（只读探测，不消耗配额）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EscapeQuotaSnapshot {
    pub used_per_sec: usize,
    pub used_per_min: usize,
    pub remaining_per_sec: usize,
    pub remaining_per_min: usize,
    pub cap_per_sec: usize,
    pub cap_per_min: usize,
}

#[derive(Debug, Clone, Copy, Default)]
struct ConsecutiveRejectCounter {
    count: u32,
    last_reject_ms: i64,
}

#[derive(Debug, Clone, Copy)]
struct LastEntryFillStamp {
    side: Side,
    filled_at_ms: i64,
}

/// 维护按 `(account_scope, ExchangeId)` 隔离的防封号合规风控状态与独立逃生配额池。
#[derive(Default)]
pub(crate) struct AntiBanGuard {
    venue_cooldown_until_ms: HashMap<ScopedVenueKey, (i64, String)>,
    symbol_cooldown_until_ms: HashMap<ScopedVenueSymbolKey, (i64, String)>,
    venue_order_timestamps_ms: HashMap<ScopedVenueKey, VecDeque<i64>>,
    escape_order_timestamps_ms: HashMap<ScopedVenueKey, VecDeque<i64>>,
    venue_ufr_window: HashMap<ScopedVenueKey, VecDeque<(i64, bool)>>,
    symbol_ufr_window: HashMap<ScopedVenueSymbolKey, VecDeque<(i64, bool)>>,
    symbol_reject_counters: HashMap<ScopedVenueSymbolKey, ConsecutiveRejectCounter>,
    last_entry_fill: HashMap<ScopedLegMutexKey, LastEntryFillStamp>,
    /// 严格由 RAII `InflightLegsGuard` 维护引用计数的在途互斥表（无超时早释漏洞）。
    inflight_entry_legs: HashMap<ScopedLegMutexKey, usize>,
    jitter_nonce: u64,
}

impl AntiBanGuard {
    /// 校验候选新开仓套利机会在绑定子账户作用域下是否命中冷却、在途互斥、防对倒或新单限频阈值。
    pub(crate) fn check_and_commit_entry(
        &mut self,
        legs: &[PlannedLeg],
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
        enforce_live_pacing: bool,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        self.check_active_cooldowns(legs, scoped_accounts, now_ms)?;
        if !enforce_live_pacing {
            return Ok(());
        }
        self.check_inflight_and_wash_flip(legs, scoped_accounts, now_ms)?;
        self.check_and_consume_entry_rate_budget(legs, scoped_accounts, now_ms)
    }

    /// 独立高优逃生通道限频校验（专供 `Cancel`、`Reduce-Only` 平仓与紧急回滚单调用，完全不受新开仓限频或熔断影响）。
    pub(crate) fn check_and_consume_escape_budget(
        &mut self,
        account_scope: &str,
        exchange: ExchangeId,
        symbol: &str,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        let key = (normalize_account_scope(Some(account_scope)), exchange);
        let q = self.escape_order_timestamps_ms.entry(key).or_default();
        while q
            .front()
            .is_some_and(|&ts| now_ms.saturating_sub(ts) >= RATE_WINDOW_MIN_MS)
        {
            q.pop_front();
        }
        let min_count = q.len();
        let sec_count = q
            .iter()
            .rev()
            .take_while(|&&ts| now_ms.saturating_sub(ts) < RATE_WINDOW_SEC_MS)
            .count();
        if sec_count + 1 > ESCAPE_HATCH_MAX_ORDERS_PER_SEC
            || min_count + 1 > ESCAPE_HATCH_MAX_ORDERS_PER_MIN
        {
            return Err(RiskRejectionReason::ExchangeAntiBanShield {
                exchange: exchange.to_string(),
                symbol: symbol.to_string(),
                rule: "escape_hatch_rate_limiter".to_string(),
                detail: format!(
                    "escape quota saturated ({}/s, {}/min)",
                    sec_count, min_count
                ),
            });
        }
        q.push_back(now_ms);
        Ok(())
    }

    /// 无消耗查询指定子账户与交易所当前独立逃生通道剩余限频预算（供逃生调度器观测水位）。
    pub(crate) fn escape_quota_snapshot(
        &mut self,
        account_scope: &str,
        exchange: ExchangeId,
        now_ms: i64,
    ) -> EscapeQuotaSnapshot {
        let key = (normalize_account_scope(Some(account_scope)), exchange);
        let (used_sec, used_min) = match self.escape_order_timestamps_ms.get_mut(&key) {
            Some(q) => {
                while q
                    .front()
                    .is_some_and(|&ts| now_ms.saturating_sub(ts) >= RATE_WINDOW_MIN_MS)
                {
                    q.pop_front();
                }
                let min_cnt = q.len();
                let sec_cnt = q
                    .iter()
                    .rev()
                    .take_while(|&&ts| now_ms.saturating_sub(ts) < RATE_WINDOW_SEC_MS)
                    .count();
                (sec_cnt, min_cnt)
            }
            None => (0, 0),
        };
        EscapeQuotaSnapshot {
            used_per_sec: used_sec,
            used_per_min: used_min,
            remaining_per_sec: ESCAPE_HATCH_MAX_ORDERS_PER_SEC.saturating_sub(used_sec),
            remaining_per_min: ESCAPE_HATCH_MAX_ORDERS_PER_MIN.saturating_sub(used_min),
            cap_per_sec: ESCAPE_HATCH_MAX_ORDERS_PER_SEC,
            cap_per_min: ESCAPE_HATCH_MAX_ORDERS_PER_MIN,
        }
    }

    fn check_active_cooldowns(
        &self,
        legs: &[PlannedLeg],
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        for leg in legs {
            let scope = resolve_leg_account_scope(scoped_accounts, leg.exchange);
            let venue_key = (scope.clone(), leg.exchange);
            if let Some((until_ms, rule)) = self.venue_cooldown_until_ms.get(&venue_key) {
                if now_ms < *until_ms {
                    let rem_secs = ((*until_ms - now_ms) + 999) / 1000;
                    return Err(RiskRejectionReason::ExchangeAntiBanShield {
                        exchange: leg.exchange.to_string(),
                        symbol: leg.symbol.clone(),
                        rule: rule.clone(),
                        detail: format!("account '{}' cooling down ({}s remaining)", scope, rem_secs),
                    });
                }
            }
            let sym_key = (scope, leg.exchange, leg.symbol.clone());
            if let Some((until_ms, rule)) = self.symbol_cooldown_until_ms.get(&sym_key) {
                if now_ms < *until_ms {
                    let rem_secs = ((*until_ms - now_ms) + 999) / 1000;
                    return Err(RiskRejectionReason::ExchangeAntiBanShield {
                        exchange: leg.exchange.to_string(),
                        symbol: leg.symbol.clone(),
                        rule: rule.clone(),
                        detail: format!("symbol cooling down ({}s remaining)", rem_secs),
                    });
                }
            }
        }
        Ok(())
    }

    /// 检查实盘新开仓各腿是否仍在在途 RAII 锁保护中（含 15 秒未知单对账窗口），或触发 15 秒内同账户反向对倒红线。
    fn check_inflight_and_wash_flip(
        &self,
        legs: &[PlannedLeg],
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        for leg in legs {
            let scope = resolve_leg_account_scope(scoped_accounts, leg.exchange);
            let key = (scope, leg.exchange, leg.instrument, leg.symbol.clone());
            if self.inflight_entry_legs.get(&key).copied().unwrap_or(0) > 0 {
                return Err(RiskRejectionReason::ExchangeAntiBanShield {
                    exchange: leg.exchange.to_string(),
                    symbol: leg.symbol.clone(),
                    rule: "inflight_symbol_mutex".to_string(),
                    detail: "concurrent entry or ambiguous reconciliation still in flight on same account/venue/symbol"
                        .to_string(),
                });
            }
            if let Some(last) = self.last_entry_fill.get(&key) {
                let elapsed = now_ms.saturating_sub(last.filled_at_ms);
                if last.side != leg.side && elapsed < ANTI_WASH_FLIP_COOLDOWN_MS {
                    return Err(RiskRejectionReason::ExchangeAntiBanShield {
                        exchange: leg.exchange.to_string(),
                        symbol: leg.symbol.clone(),
                        rule: "anti_wash_flip_15s".to_string(),
                        detail: format!(
                            "opposite entry {}ms after {:?} fill blocked to prevent wash-trade flag",
                            elapsed, last.side
                        ),
                    });
                }
            }
        }
        Ok(())
    }

    fn check_and_consume_entry_rate_budget(
        &mut self,
        legs: &[PlannedLeg],
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        let mut needed_per_scope: HashMap<ScopedVenueKey, (usize, String)> = HashMap::new();
        for leg in legs {
            let scope = resolve_leg_account_scope(scoped_accounts, leg.exchange);
            let entry = needed_per_scope
                .entry((scope, leg.exchange))
                .or_insert_with(|| (0, leg.symbol.clone()));
            entry.0 += 1;
        }
        for (scope_key, (needed, sample_sym)) in &needed_per_scope {
            let q = self
                .venue_order_timestamps_ms
                .entry(scope_key.clone())
                .or_default();
            while q
                .front()
                .is_some_and(|&ts| now_ms.saturating_sub(ts) >= RATE_WINDOW_MIN_MS)
            {
                q.pop_front();
            }
            let min_count = q.len();
            let sec_count = q
                .iter()
                .rev()
                .take_while(|&&ts| now_ms.saturating_sub(ts) < RATE_WINDOW_SEC_MS)
                .count();
            if sec_count + needed > LIVE_VENUE_MAX_ORDERS_PER_SEC
                || min_count + needed > LIVE_VENUE_MAX_ORDERS_PER_MIN
            {
                return Err(RiskRejectionReason::ExchangeAntiBanShield {
                    exchange: scope_key.1.to_string(),
                    symbol: sample_sym.clone(),
                    rule: "proactive_order_rate_limiter".to_string(),
                    detail: format!(
                        "entry rate cap reached ({}/s, {}/min, need +{}; escape quota remains intact)",
                        sec_count, min_count, needed
                    ),
                });
            }
        }
        for (scope_key, (needed, _)) in needed_per_scope {
            let q = self.venue_order_timestamps_ms.entry(scope_key).or_default();
            for _ in 0..needed {
                q.push_back(now_ms);
            }
        }
        Ok(())
    }

    /// 登记即将发出的实盘开仓各腿 RAII 在途引用计数，并返回精确作用域键供 `InflightLegsGuard::drop` 对称释放。
    pub(crate) fn acquire_inflight_legs(
        &mut self,
        legs: &[PlannedLeg],
        scoped_accounts: Option<&HashMap<ExchangeId, String>>,
    ) -> Vec<ScopedLegMutexKey> {
        let mut keys = Vec::with_capacity(legs.len());
        for leg in legs {
            let scope = resolve_leg_account_scope(scoped_accounts, leg.exchange);
            let key = (scope, leg.exchange, leg.instrument, leg.symbol.clone());
            *self.inflight_entry_legs.entry(key.clone()).or_insert(0) += 1;
            keys.push(key);
        }
        keys
    }

    /// 对称递减并释放在途各腿 RAII 引用计数（仅当最后一个在途守卫析构时解锁该交易对）。
    pub(crate) fn release_inflight_leg_keys(&mut self, keys: &[ScopedLegMutexKey]) {
        for key in keys {
            if let Some(cnt) = self.inflight_entry_legs.get_mut(key) {
                if *cnt <= 1 {
                    self.inflight_entry_legs.remove(key);
                } else {
                    *cnt -= 1;
                }
            }
        }
    }

    /// 汇总指定子账户作用域下的交易所报单执行结果。
    pub(crate) fn record_order_outcome_for_account(
        &mut self,
        account_id: Option<&str>,
        fb: OrderOutcomeFeedback<'_>,
    ) {
        let scope = normalize_account_scope(account_id);
        if let Some(err) = fb.error_msg {
            self.classify_and_apply_error_backoff(&scope, &fb, err);
        }
        if fb.is_rollback {
            return;
        }
        if fb.filled {
            self.symbol_reject_counters
                .remove(&(scope.clone(), fb.exchange, fb.symbol.to_string()));
            self.last_entry_fill.insert(
                (scope.clone(), fb.exchange, fb.instrument, fb.symbol.to_string()),
                LastEntryFillStamp {
                    side: fb.side,
                    filled_at_ms: fb.now_ms,
                },
            );
        }
        self.record_ufr_sample_and_trip_if_high(&scope, &fb);
    }

    fn classify_and_apply_error_backoff(
        &mut self,
        scope: &str,
        fb: &OrderOutcomeFeedback<'_>,
        err: &str,
    ) {
        let lower = err.to_lowercase();
        let venue_key = (scope.to_string(), fb.exchange);
        if Self::is_severe_ban_or_quant_violation(&lower) {
            let until_ms = fb.now_ms + SEVERE_BAN_COOLDOWN_MS;
            self.venue_cooldown_until_ms.insert(
                venue_key,
                (until_ms, "http_418_or_quant_rule_4400".to_string()),
            );
            error!(
                account = scope,
                exchange = %fb.exchange,
                symbol = fb.symbol,
                cooldown_secs = SEVERE_BAN_COOLDOWN_MS / 1000,
                error = err,
                "触发交易所 418 / -4400 量化风控红线熔断：暂停该账户新开仓 15 分钟"
            );
            return;
        }
        if Self::is_rate_limit_error(&lower) {
            let jitter = self.next_jitter_ms(RATE_LIMIT_JITTER_SPAN_MS, fb.now_ms);
            let cooldown_ms = RATE_LIMIT_BASE_COOLDOWN_MS + jitter;
            self.venue_cooldown_until_ms.insert(
                venue_key,
                (fb.now_ms + cooldown_ms, "http_429_rate_limit_backoff".to_string()),
            );
            warn!(
                account = scope,
                exchange = %fb.exchange,
                cooldown_secs = cooldown_ms / 1000,
                error = err,
                "检测到交易所 429 / 频率限制响应：自动对该账户作用域启动退避冷却"
            );
            return;
        }
        if fb.is_rollback || Self::is_benign_maker_or_ioc_miss(&lower) {
            return;
        }
        self.bump_consecutive_symbol_reject(scope, fb.exchange, fb.symbol, fb.now_ms, err);
    }

    fn bump_consecutive_symbol_reject(
        &mut self,
        scope: &str,
        exchange: ExchangeId,
        symbol: &str,
        now_ms: i64,
        err: &str,
    ) {
        let key = (scope.to_string(), exchange, symbol.to_string());
        let counter = self.symbol_reject_counters.entry(key.clone()).or_default();
        if now_ms.saturating_sub(counter.last_reject_ms) > CONSECUTIVE_REJECT_WINDOW_MS {
            counter.count = 0;
        }
        counter.count += 1;
        counter.last_reject_ms = now_ms;
        if counter.count >= MAX_CONSECUTIVE_SYMBOL_REJECTS {
            counter.count = 0;
            self.symbol_cooldown_until_ms.insert(
                key,
                (
                    now_ms + SYMBOL_REJECT_COOLDOWN_MS,
                    "consecutive_order_reject_fuse".to_string(),
                ),
            );
            warn!(
                account = scope,
                exchange = %exchange,
                symbol = symbol,
                cooldown_secs = SYMBOL_REJECT_COOLDOWN_MS / 1000,
                error = err,
                "同账户同币对 60 秒内连续 3 次硬拒单：已自动暂停该账户下该币对新开仓 120 秒"
            );
        }
    }

    fn record_ufr_sample_and_trip_if_high(
        &mut self,
        scope: &str,
        fb: &OrderOutcomeFeedback<'_>,
    ) {
        let sym_key = (scope.to_string(), fb.exchange, fb.symbol.to_string());
        let sym_q = self.symbol_ufr_window.entry(sym_key.clone()).or_default();
        Self::push_and_trim_ufr_window(sym_q, fb.now_ms, fb.filled);
        if Self::is_fill_ratio_breached(sym_q, SYMBOL_UFR_MIN_SAMPLES, SYMBOL_MIN_FILL_RATIO_PCT) {
            self.symbol_cooldown_until_ms.insert(
                sym_key,
                (
                    fb.now_ms + UFR_BREACH_COOLDOWN_MS,
                    "ufr_unfilled_ratio_guard".to_string(),
                ),
            );
            warn!(
                account = scope,
                exchange = %fb.exchange,
                symbol = fb.symbol,
                total_10m = sym_q.len(),
                cooldown_secs = UFR_BREACH_COOLDOWN_MS / 1000,
                "单币对 10 分钟报撤未成交率（UFR）超过 85% 安全阈值：自动冷却 180 秒"
            );
        }

        let venue_key = (scope.to_string(), fb.exchange);
        let venue_q = self.venue_ufr_window.entry(venue_key.clone()).or_default();
        Self::push_and_trim_ufr_window(venue_q, fb.now_ms, fb.filled);
        let (min_samples, min_fill_pct, cooldown_ms) = if fb.exchange == ExchangeId::Hyperliquid {
            (
                HL_ACTION_BUDGET_MIN_SAMPLES,
                HL_MIN_FILL_RATIO_PCT,
                HL_UFR_BREACH_COOLDOWN_MS,
            )
        } else {
            (
                VENUE_UFR_MIN_SAMPLES,
                VENUE_MIN_FILL_RATIO_PCT,
                UFR_BREACH_COOLDOWN_MS,
            )
        };
        if Self::is_fill_ratio_breached(venue_q, min_samples, min_fill_pct) {
            self.venue_cooldown_until_ms.insert(
                venue_key,
                (fb.now_ms + cooldown_ms, "venue_ufr_action_budget_guard".to_string()),
            );
            warn!(
                account = scope,
                exchange = %fb.exchange,
                total_10m = venue_q.len(),
                cooldown_secs = cooldown_ms / 1000,
                "账户级 10 分钟未成交率或链上动作消耗超标：自动冷却新开仓以保护账户信誉"
            );
        }
    }

    fn push_and_trim_ufr_window(q: &mut VecDeque<(i64, bool)>, now_ms: i64, filled: bool) {
        while q
            .front()
            .is_some_and(|&(ts, _)| now_ms.saturating_sub(ts) > UFR_WINDOW_MS)
        {
            q.pop_front();
        }
        q.push_back((now_ms, filled));
    }

    fn is_fill_ratio_breached(
        q: &VecDeque<(i64, bool)>,
        min_samples: usize,
        min_fill_pct: usize,
    ) -> bool {
        if q.len() < min_samples {
            return false;
        }
        let filled_cnt = q.iter().filter(|&&(_, ok)| ok).count();
        filled_cnt * 100 < q.len() * min_fill_pct
    }

    fn is_severe_ban_or_quant_violation(lower: &str) -> bool {
        lower.contains("http 418")
            || lower.contains("\"status\":418")
            || lower.contains("i'm a teapot")
            || lower.contains("ip banned")
            || lower.contains("way too much request weight")
            || lower.contains("-4400")
            || lower.contains("quantitative rules violated")
            || lower.contains("too many cumulative actions")
    }

    fn is_rate_limit_error(lower: &str) -> bool {
        lower.contains("http 429")
            || lower.contains("\"status\":429")
            || lower.contains("429 too many")
            || lower.contains("too many requests")
            || lower.contains("too many new orders")
            || lower.contains("-1003")
            || lower.contains("-1015")
            || lower.contains("\"50011\"")
            || lower.contains("code\":50011")
            || lower.contains("retcode\":10006")
            || lower.contains("rate limit")
    }

    fn is_benign_maker_or_ioc_miss(lower: &str) -> bool {
        lower.contains("-5022")
            || lower.contains("executed as maker")
            || lower.contains("would have immediately matched")
            || lower.contains("post only")
            || lower.contains("post_only")
            || lower.contains("zero fill")
    }

    /// 生成 `[0, span_ms)` 区间内的轻量伪随机毫秒偏移。
    pub(crate) fn next_jitter_ms(&mut self, span_ms: i64, now_ms: i64) -> i64 {
        if span_ms <= 0 {
            return 0;
        }
        self.jitter_nonce = self
            .jitter_nonce
            .wrapping_add(0x9E37_79B9_7F4A_7C15)
            .wrapping_mul(0xBF58_476D_1CE4_E5B9)
            ^ (now_ms as u64);
        (self.jitter_nonce % (span_ms as u64)) as i64
    }

    /// 返回实盘同路由发单冷却的随机正抖动毫秒数（`0..450ms`）。
    pub(crate) fn next_route_cooldown_jitter_ms(&mut self, now_ms: i64) -> i64 {
        self.next_jitter_ms(LIVE_ROUTE_COOLDOWN_JITTER_SPAN_MS, now_ms)
    }

    /// 汇总默认主通道处于防封号临时冷却期的交易所集合（子账户局部冷却不会污染全局交易所隔离视图）。
    pub(crate) fn active_cooled_venues(&self, now_ms: i64) -> Vec<ExchangeId> {
        self.venue_cooldown_until_ms
            .iter()
            .filter_map(|((scope, ex), &(until_ms, _))| {
                (scope == DEFAULT_ACCOUNT_SCOPE && now_ms < until_ms).then_some(*ex)
            })
            .collect()
    }

    /// 清空全部临时冷却、滑窗计数与防对倒时间戳（供测试重置使用）。
    pub(crate) fn clear_all(&mut self) {
        self.venue_cooldown_until_ms.clear();
        self.symbol_cooldown_until_ms.clear();
        self.venue_order_timestamps_ms.clear();
        self.escape_order_timestamps_ms.clear();
        self.venue_ufr_window.clear();
        self.symbol_ufr_window.clear();
        self.symbol_reject_counters.clear();
        self.last_entry_fill.clear();
        self.inflight_entry_legs.clear();
    }
}
