//! K线信号策略前向模拟试跑（Binance 100U 纸面账本）与 36 家族研究初筛编排器。
//! K线策略实盘下单路径已物理移除；历史 `live` 账本仅作只读归档保留。

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use chrono::Utc;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use arb_strategy::screening_lab::{
    export_pine_script_v5, generate_full_candidate_grid, verified_24_paper_trial_specs,
    ForwardTrialMarketContext, HourlyFundingSample, KlineExecutionMode, KlineScreeningEngine,
    KlineStrategyCandidate, KlineTimeframe, KlineTrialLedgerState, OhlcvCandle,
    ScreeningLabReport, ScreeningRunConfig,
};

use super::feed_client::PublicKlineFeedClient;
use super::live_runner::{KlineLivePortfolioSummary, KLINE_LIVE_BYPASS_BLOCKED_REASON};
use crate::persistence::RelationalStore;
use crate::types::ExchangeId;

const TRIAL_SUPERVISOR_INTERVAL_SECS: u64 = 20;
const TRIAL_SYMBOLS: [&str; 3] = ["BTC/USDT", "ETH/USDT", "SOL/USDT"];
const OPEN_POS_CHECKPOINT_INTERVAL_MS: i64 = 300_000;
const HOUR_MS: i64 = 3_600_000;
/// 36 家族研究初筛定时自动重算周期（秒）。
pub const AUTO_SCREENING_INTERVAL_SECS: u64 = 3_600;
const AUTO_SCREENING_CHECK_SECS: u64 = 30;
/// 整点 K 线闭合后等待交易所数据落稳的缓冲毫秒数。
pub const AUTO_SCREENING_SETTLE_DELAY_MS: i64 = 25_000;
/// 单次初筛失败后的退避重试间隔（毫秒）。
pub const AUTO_SCREENING_RETRY_BACKOFF_MS: i64 = 120_000;
const DEFAULT_SCREENING_LOOKBACK_DAYS: u32 = 190;

/// 研究初筛定时自动重算状态快照。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KlineScreeningScheduleStatus {
    pub auto_enabled: bool,
    pub interval_secs: u64,
    pub running: bool,
    pub venue: ExchangeId,
    pub lookback_days: u32,
    pub last_run_at_ms: Option<i64>,
    pub next_run_at_ms: i64,
    pub last_error: Option<String>,
}

struct RunningFlagGuard(Arc<AtomicBool>);

impl RunningFlagGuard {
    fn enter(flag: Arc<AtomicBool>) -> Self {
        flag.store(true, Ordering::Release);
        Self(flag)
    }
}

impl Drop for RunningFlagGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// 纯函数判定当前时刻是否应触发一次新的每小时整点研究初筛。
pub fn should_trigger_auto_screening(
    now_ms: i64,
    last_report_ms: Option<i64>,
    last_attempt_ms: i64,
) -> bool {
    if last_attempt_ms > 0 && now_ms.saturating_sub(last_attempt_ms) < AUTO_SCREENING_RETRY_BACKOFF_MS {
        return false;
    }
    match last_report_ms {
        None => true,
        Some(rep_ms) => {
            let settled_hour = (now_ms - AUTO_SCREENING_SETTLE_DELAY_MS).div_euclid(HOUR_MS);
            let report_hour = rep_ms.div_euclid(HOUR_MS);
            settled_hour > report_hour
                || now_ms.saturating_sub(rep_ms) >= (AUTO_SCREENING_INTERVAL_SECS as i64) * 1_000
        }
    }
}

/// 纯函数计算下一次研究初筛自动执行的时间戳（毫秒）。
pub fn compute_next_auto_screening_ms(
    now_ms: i64,
    last_report_ms: Option<i64>,
    last_attempt_ms: i64,
) -> i64 {
    let base_next = match last_report_ms {
        Some(rep_ms) => (rep_ms.div_euclid(HOUR_MS) + 1) * HOUR_MS + AUTO_SCREENING_SETTLE_DELAY_MS,
        None => now_ms,
    };
    let backoff_until = if last_attempt_ms > 0 {
        last_attempt_ms.saturating_add(AUTO_SCREENING_RETRY_BACKOFF_MS)
    } else {
        0
    };
    base_next.max(backoff_until).max(now_ms)
}

/// 前向模拟试跑组合汇总统计快照。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct KlineTrialPortfolioSummary {
    pub total_strategies: usize,
    pub passed_6_count: usize,
    pub passed_5_count: usize,
    pub active_count: usize,
    pub open_positions_count: usize,
    pub circuit_broken_count: usize,
    pub total_initial_usd: Decimal,
    pub total_equity_usd: Decimal,
    pub total_net_pnl_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub total_funding_net_usd: Decimal,
    pub last_binance_sync_ms: i64,
}

/// 编排模拟试跑账本、历史只读 `live` 归档账本与 36 家族研究初筛报告的统一控制面门面。
#[derive(Clone)]
pub struct KlineTrialCoordinator {
    db: RelationalStore,
    feed: PublicKlineFeedClient,
    ledgers: Arc<RwLock<HashMap<String, KlineTrialLedgerState>>>,
    latest_report: Arc<RwLock<Option<ScreeningLabReport>>>,
    last_sync_ms: Arc<AtomicI64>,
    last_live_prices: Arc<RwLock<HashMap<String, Decimal>>>,
    last_persisted_ms: Arc<RwLock<HashMap<String, i64>>>,
    revision: Arc<AtomicU64>,
    rcu_dirty: Arc<RwLock<Option<Arc<AtomicBool>>>>,
    alert_sink: Arc<RwLock<Option<(crate::persistence::ConfigManager, crate::alerts::AlertManager)>>>,
    screening_run_lock: Arc<tokio::sync::Mutex<()>>,
    screening_running: Arc<AtomicBool>,
    last_screening_attempt_ms: Arc<AtomicI64>,
    last_auto_screening_error: Arc<RwLock<Option<String>>>,
}

impl KlineTrialCoordinator {
    /// 基于持久化仓储与可选 K 线缓存目录构造编排器；历史 `Live` 账本水合时一律在内存强制锁定为停用/只减仓。
    pub fn new(db: RelationalStore, cache_dir: Option<PathBuf>) -> Self {
        let mut map = HashMap::new();
        if let Ok(rows) = db.list_kline_trial_ledgers() {
            for mut r in rows {
                if r.execution_mode == KlineExecutionMode::Live {
                    r.enabled = false;
                    r.pause_new_orders = true;
                } else {
                    r.enforce_paper_cost_floors();
                }
                map.insert(r.strategy_id.clone(), r);
            }
        }
        let latest = db.latest_kline_lab_run().ok().flatten();
        Self {
            db,
            feed: PublicKlineFeedClient::new(cache_dir),
            ledgers: Arc::new(RwLock::new(map)),
            latest_report: Arc::new(RwLock::new(latest)),
            last_sync_ms: Arc::new(AtomicI64::new(0)),
            last_live_prices: Arc::new(RwLock::new(HashMap::new())),
            last_persisted_ms: Arc::new(RwLock::new(HashMap::new())),
            revision: Arc::new(AtomicU64::new(1)),
            rcu_dirty: Arc::new(RwLock::new(None)),
            alert_sink: Arc::new(RwLock::new(None)),
            screening_run_lock: Arc::new(tokio::sync::Mutex::new(())),
            screening_running: Arc::new(AtomicBool::new(false)),
            last_screening_attempt_ms: Arc::new(AtomicI64::new(0)),
            last_auto_screening_error: Arc::new(RwLock::new(None)),
        }
    }

    /// 绑定控制面 RCU 脏标记，在 K 线账本发生状态变更时自动触发快照合并刷新。
    pub fn attach_rcu_dirty_flag(&self, dirty: Arc<AtomicBool>) {
        *self.rcu_dirty.write() = Some(dirty);
    }

    /// 绑定告警推送渠道（`ConfigManager` + `AlertManager`），用于 K 线模拟开平仓/熔断与整点初筛摘要推送。
    pub fn attach_alert_dispatcher(
        &self,
        config_mgr: crate::persistence::ConfigManager,
        alert_mgr: crate::alerts::AlertManager,
    ) {
        *self.alert_sink.write() = Some((config_mgr, alert_mgr));
    }

    /// 递增账本修订号并通知 RCU 快照置脏。
    pub fn bump_revision(&self) {
        self.revision.fetch_add(1, Ordering::Relaxed);
        if let Some(flag) = self.rcu_dirty.read().as_ref() {
            flag.store(true, Ordering::Release);
        }
    }

    /// 返回当前 K 线账本单调修订号（供明细缓存键校验）。
    pub fn revision(&self) -> u64 {
        self.revision.load(Ordering::Relaxed)
    }

    /// 判断指定 `strategy_id` 是否归属于 K 线信号账本。
    pub fn has_ledger(&self, strategy_id: &str) -> bool {
        self.ledgers.read().contains_key(strategy_id)
    }

    /// 查询单个 K 线信号账本快照。
    pub fn get_ledger(&self, strategy_id: &str) -> Option<KlineTrialLedgerState> {
        self.ledgers.read().get(strategy_id).cloned()
    }

    /// 列出全部 K 线信号账本（实盘优先按部署时间倒序，其次模拟试跑按过关等级排序）。
    pub fn list_all_ledgers(&self) -> Vec<KlineTrialLedgerState> {
        let mut live = Vec::new();
        let mut paper = Vec::new();
        for l in self.ledgers.read().values() {
            if l.execution_mode == KlineExecutionMode::Live {
                live.push(l.clone());
            } else {
                paper.push(l.clone());
            }
        }
        live.sort_by(|a, b| b.deployed_at_ms.cmp(&a.deployed_at_ms).then_with(|| a.strategy_id.cmp(&b.strategy_id)));
        paper.sort_by(|a, b| {
            tier_rank(&a.gate_tier)
                .cmp(&tier_rank(&b.gate_tier))
                .then_with(|| b.positions.len().min(1).cmp(&a.positions.len().min(1)))
                .then_with(|| (b.equity_usd - b.initial_capital_usd).cmp(&(a.equity_usd - a.initial_capital_usd)))
                .then_with(|| a.strategy_id.cmp(&b.strategy_id))
        });
        live.extend(paper);
        live
    }

    /// 幂等补齐全部 24 组已验证模拟试跑策略（保留既有账本盈亏与持仓，绝不覆写历史状态）。
    pub fn ensure_verified_24_seeded(&self) -> usize {
        let now_ms = Utc::now().timestamp_millis();
        let specs = verified_24_paper_trial_specs();
        let mut inserted = Vec::new();
        {
            let mut guard = self.ledgers.write();
            for (cand, tier) in specs {
                if guard.contains_key(&cand.strategy_id) {
                    continue;
                }
                let ledger = KlineTrialLedgerState::new_paper_ledger(cand, tier, ExchangeId::Binance, now_ms);
                inserted.push(ledger.clone());
                guard.insert(ledger.strategy_id.clone(), ledger);
            }
        }
        if !inserted.is_empty() {
            let _ = self.db.upsert_kline_trial_ledgers_batch(&inserted);
            let mut p_guard = self.last_persisted_ms.write();
            for l in &inserted {
                p_guard.insert(l.strategy_id.clone(), now_ms);
            }
        }
        inserted.len()
    }

    /// 启动后台常驻监控协程（仅在已有显式播种的模拟试跑账本时每 20 秒同步已闭合 K 线与资金费率，零自动播种、零实盘发单）。
    pub fn spawn_binance_trial_supervisor(&self, mut shutdown_rx: watch::Receiver<bool>) -> JoinHandle<()> {
        let this = self.clone();
        tokio::spawn(async move {
            if !this.list_ledgers().is_empty() {
                if let Err(err) = this.sync_binance_once().await {
                    warn!(error = %err, "启动期首次 Binance K线模拟试跑同步异常");
                }
            }
            let mut ticker = tokio::time::interval(Duration::from_secs(TRIAL_SUPERVISOR_INTERVAL_SECS));
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    _ = ticker.tick() => {
                        if this.list_ledgers().is_empty() {
                            continue;
                        }
                        if let Err(err) = this.sync_binance_once().await {
                            warn!(error = %err, "周期 K线模拟试跑同步异常");
                        }
                    }
                }
            }
        })
    }

    async fn fetch_venue_market_snapshot(
        &self,
        venue: ExchangeId,
        symbols: &[String],
    ) -> Result<(
        HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
        HashMap<String, Vec<HourlyFundingSample>>,
        HashMap<String, Decimal>,
    )> {
        let mut candles_by_key = HashMap::new();
        let mut funding_by_symbol = HashMap::new();
        let mut live_prices = HashMap::new();
        for sym in symbols {
            let (b1, p1) = self.feed.fetch_recent_closed_candles(venue, sym, KlineTimeframe::H1, 320).await?;
            let (b4, p4) = self.feed.fetch_recent_closed_candles(venue, sym, KlineTimeframe::H4, 240).await?;
            let funds = self.feed.fetch_recent_hourly_funding(venue, sym, 48).await.unwrap_or_default();
            if let Some(px) = p1.or(p4) {
                live_prices.insert(sym.clone(), px);
            }
            candles_by_key.insert((sym.clone(), KlineTimeframe::H1), b1);
            candles_by_key.insert((sym.clone(), KlineTimeframe::H4), b4);
            funding_by_symbol.insert(sym.clone(), funds);
        }
        Ok((candles_by_key, funding_by_symbol, live_prices))
    }

    /// 执行一次 Binance 模拟试跑同步，并按需同步所有存在活跃实盘策略的其他交易所（OKX / Bybit / Hyperliquid）。
    pub async fn sync_binance_once(&self) -> Result<KlineTrialPortfolioSummary> {
        let now_ms = Utc::now().timestamp_millis();
        let binance_syms: Vec<String> = TRIAL_SYMBOLS.iter().map(|s| (*s).to_string()).collect();
        let (candles_by_key, funding_by_symbol, live_prices) =
            self.fetch_venue_market_snapshot(ExchangeId::Binance, &binance_syms).await?;

        let bn_ctx = ForwardTrialMarketContext {
            candles_by_key: &candles_by_key,
            funding_by_symbol: &funding_by_symbol,
            live_prices: &live_prices,
            now_ms,
        };
        let (dirty_batch, trial_events, has_breaker): (Vec<KlineTrialLedgerState>, Vec<String>, bool) = {
            let mut guard = self.ledgers.write();
            let mut p_guard = self.last_persisted_ms.write();
            let mut dirty = Vec::new();
            let mut events = Vec::new();
            let mut breaker_hit = false;
            for ledger in guard.values_mut() {
                if ledger.execution_mode != KlineExecutionMode::Paper {
                    continue;
                }
                let prev_bar = ledger.last_evaluated_bar_close_ms;
                let prev_trades = ledger.trades_count;
                let prev_pos_len = ledger.positions.len();
                let prev_cb = ledger.circuit_broken;
                let prev_enabled = ledger.enabled;
                let prev_funding = ledger.funding_net_usd;
                let prev_pos_keys = snapshot_pos_keys(ledger);
                KlineScreeningEngine::step_forward_trial_on_closed_bar(ledger, &bn_ctx);
                collect_ledger_step_events(
                    ledger,
                    prev_bar,
                    prev_trades,
                    prev_cb,
                    &prev_pos_keys,
                    &mut events,
                    &mut breaker_hit,
                );
                let state_changed = ledger.last_evaluated_bar_close_ms != prev_bar
                    || ledger.trades_count != prev_trades
                    || ledger.positions.len() != prev_pos_len
                    || ledger.circuit_broken != prev_cb
                    || ledger.enabled != prev_enabled
                    || ledger.funding_net_usd != prev_funding;
                let last_p = p_guard.get(&ledger.strategy_id).copied().unwrap_or(0);
                let checkpoint_due = !ledger.positions.is_empty()
                    && now_ms.saturating_sub(last_p) >= OPEN_POS_CHECKPOINT_INTERVAL_MS;
                if state_changed || checkpoint_due {
                    p_guard.insert(ledger.strategy_id.clone(), now_ms);
                    dirty.push(ledger.clone());
                }
            }
            (dirty, events, breaker_hit)
        };

        *self.last_live_prices.write() = live_prices;
        self.last_sync_ms.store(now_ms, Ordering::Relaxed);
        let summary = self.portfolio_summary();
        if !trial_events.is_empty() {
            self.emit_kline_trial_events(&trial_events, has_breaker);
        }
        if !dirty_batch.is_empty() {
            let _ = self.db.upsert_kline_trial_ledgers_batch(&dirty_batch);
            self.bump_revision();
            info!(
                total = summary.total_strategies,
                active = summary.active_count,
                open_pos = summary.open_positions_count,
                flushed = dirty_batch.len(),
                "K线信号模拟试跑账本批量同步完成"
            );
        }
        Ok(summary)
    }

    /// 运行完整 36 家族 591+ 组研究初筛回测并持久化结果（手动入口，单飞互斥）。
    pub async fn run_screening_lab(
        &self,
        venue: ExchangeId,
        lookback_days: u32,
        cfg: ScreeningRunConfig,
    ) -> Result<ScreeningLabReport> {
        self.run_screening_lab_with_mode(venue, lookback_days, cfg, false).await
    }

    /// 运行完整 36 家族研究初筛回测并在完成后推送汇总摘要（`is_auto` 区分整点自动/手动）。
    pub async fn run_screening_lab_with_mode(
        &self,
        venue: ExchangeId,
        lookback_days: u32,
        cfg: ScreeningRunConfig,
        is_auto: bool,
    ) -> Result<ScreeningLabReport> {
        let _run_guard = self.screening_run_lock.lock().await;
        let _flag = RunningFlagGuard::enter(self.screening_running.clone());
        let attempt_ms = Utc::now().timestamp_millis();
        self.last_screening_attempt_ms.store(attempt_ms, Ordering::Relaxed);
        match self.execute_screening_unlocked(venue, lookback_days, cfg).await {
            Ok(report) => {
                *self.last_auto_screening_error.write() = None;
                *self.latest_report.write() = Some(report.clone());
                let _ = self.db.save_kline_lab_run(&report);
                self.bump_revision();
                self.emit_kline_screening_summary(&report, is_auto);
                Ok(report)
            }
            Err(err) => {
                *self.last_auto_screening_error.write() = Some(err.to_string());
                Err(err)
            }
        }
    }

    async fn execute_screening_unlocked(
        &self,
        venue: ExchangeId,
        lookback_days: u32,
        mut cfg: ScreeningRunConfig,
    ) -> Result<ScreeningLabReport> {
        cfg.venue = venue;
        let days = lookback_days.clamp(60, 365);
        let mut candles_by_key = HashMap::new();
        let mut funding_by_symbol = HashMap::new();

        for sym in TRIAL_SYMBOLS {
            let (b1, f1) = self.feed.fetch_history_with_cache(venue, sym, KlineTimeframe::H1, days).await?;
            let (b4, _f4) = self.feed.fetch_history_with_cache(venue, sym, KlineTimeframe::H4, days).await?;
            candles_by_key.insert((sym.to_string(), KlineTimeframe::H1), b1);
            candles_by_key.insert((sym.to_string(), KlineTimeframe::H4), b4);
            funding_by_symbol.insert(sym.to_string(), f1);
        }

        let candidates = generate_full_candidate_grid();
        let now_ms = Utc::now().timestamp_millis();
        let report = tokio::task::spawn_blocking(move || {
            KlineScreeningEngine::run_screening(&candidates, &candles_by_key, &funding_by_symbol, &cfg, now_ms)
        })
        .await?;
        Ok(report)
    }

    /// 返回当前 36 家族研究初筛定时自动重算状态快照。
    pub fn screening_schedule_status(&self) -> KlineScreeningScheduleStatus {
        let now_ms = Utc::now().timestamp_millis();
        let last_rep = self.latest_report.read().clone();
        let last_run_at_ms = last_rep.as_ref().map(|r| r.created_at_ms);
        let venue = last_rep.as_ref().map(|r| r.venue).unwrap_or(ExchangeId::Binance);
        let lookback_days = last_rep
            .as_ref()
            .map(|r| r.lookback_days)
            .unwrap_or(DEFAULT_SCREENING_LOOKBACK_DAYS);
        let last_attempt_ms = self.last_screening_attempt_ms.load(Ordering::Relaxed);
        KlineScreeningScheduleStatus {
            auto_enabled: true,
            interval_secs: AUTO_SCREENING_INTERVAL_SECS,
            running: self.screening_running.load(Ordering::Acquire),
            venue,
            lookback_days,
            last_run_at_ms,
            next_run_at_ms: compute_next_auto_screening_ms(now_ms, last_run_at_ms, last_attempt_ms),
            last_error: self.last_auto_screening_error.read().clone(),
        }
    }

    /// 启动后台冷路径定时研究初筛调度器（每小时 `HH:00:25 UTC` 自动滚动重算，启动时若无当期报告立即补算）。
    pub fn spawn_auto_screening_scheduler(&self, mut shutdown_rx: watch::Receiver<bool>) -> JoinHandle<()> {
        let this = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(AUTO_SCREENING_CHECK_SECS));
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    _ = ticker.tick() => {
                        if this.screening_running.load(Ordering::Acquire) {
                            continue;
                        }
                        let now_ms = Utc::now().timestamp_millis();
                        let last_rep = this.latest_report();
                        let last_run_at_ms = last_rep.as_ref().map(|r| r.created_at_ms);
                        let last_attempt_ms = this.last_screening_attempt_ms.load(Ordering::Relaxed);
                        if !should_trigger_auto_screening(now_ms, last_run_at_ms, last_attempt_ms) {
                            continue;
                        }
                        let (venue, days, mut cfg) = match last_rep {
                            Some(rep) => (rep.venue, rep.lookback_days.clamp(60, 365), rep.config),
                            None => (ExchangeId::Binance, DEFAULT_SCREENING_LOOKBACK_DAYS, ScreeningRunConfig::default()),
                        };
                        cfg.split_timestamp_ms = None;
                        match this.run_screening_lab_with_mode(venue, days, cfg, true).await {
                            Ok(report) => info!(
                                run_id = %report.run_id,
                                venue = venue.as_str(),
                                lookback_days = days,
                                total = report.total_candidates,
                                passed_all = report.funnel_counts[6],
                                "定时 36 家族研究初筛自动重算完成"
                            ),
                            Err(err) => warn!(error = %err, "定时 36 家族研究初筛自动重算异常"),
                        }
                    }
                }
            }
        })
    }

    /// 将排行榜中的任意候选策略晋升为新的 100 USDT Binance 模拟盘试跑账本。
    pub fn promote_candidate(&self, candidate: KlineStrategyCandidate, gate_tier: &str) -> Result<KlineTrialLedgerState> {
        let now_ms = Utc::now().timestamp_millis();
        let ledger = KlineTrialLedgerState::new_paper_ledger(candidate, gate_tier, ExchangeId::Binance, now_ms);
        self.ledgers.write().insert(ledger.strategy_id.clone(), ledger.clone());
        self.db.upsert_kline_trial_ledger(&ledger)?;
        self.bump_revision();
        Ok(ledger)
    }

    /// 移除指定 K 线策略账本（历史实盘账本须确认空仓后才能删除；先落盘删库确认成功后再摘除内存缓存，杜绝删库失败导致内存与持久化分裂）。
    pub fn delete_ledger(&self, strategy_id: &str) -> Result<bool> {
        {
            let guard = self.ledgers.read();
            let Some(ledger) = guard.get(strategy_id) else {
                return Ok(false);
            };
            if ledger.execution_mode == KlineExecutionMode::Live && !ledger.positions.is_empty() {
                bail!("该历史实盘账本仍有记录持仓，请先人工核对平仓后再移除");
            }
        }
        let _ = self.db.delete_kline_trial_ledger(strategy_id)?;
        let removed = self.ledgers.write().remove(strategy_id).is_some();
        if removed {
            self.bump_revision();
        }
        Ok(removed)
    }

    /// 切换指定 K 线模拟试跑策略的「只平不开收敛模式」（历史只读 `live` 账本禁止解除暂停）。
    pub fn set_pause_new_orders(&self, strategy_id: &str, pause: bool) -> Result<KlineTrialLedgerState> {
        let updated = {
            let mut guard = self.ledgers.write();
            let ledger = guard
                .get_mut(strategy_id)
                .ok_or_else(|| anyhow::anyhow!("strategy trial '{}' not found", strategy_id))?;
            if ledger.execution_mode == KlineExecutionMode::Live && !pause {
                bail!("{KLINE_LIVE_BYPASS_BLOCKED_REASON}");
            }
            ledger.pause_new_orders = if ledger.execution_mode == KlineExecutionMode::Live {
                true
            } else {
                pause
            };
            ledger.clone()
        };
        self.db.upsert_kline_trial_ledger(&updated)?;
        self.bump_revision();
        Ok(updated)
    }

    /// 编辑既有 K 线策略的名称、分配本金、回撤熔断百分比、阶段与启停状态（本金变动同步平移权益高水位）。
    #[allow(clippy::too_many_arguments)]
    pub fn update_ledger_settings(
        &self,
        strategy_id: &str,
        custom_name: Option<String>,
        allocated_capital_usd: Decimal,
        max_drawdown_pct: Option<Decimal>,
        is_production_stage: bool,
        enabled: bool,
    ) -> Result<KlineTrialLedgerState> {
        let updated = {
            let mut guard = self.ledgers.write();
            let existing = guard
                .get(strategy_id)
                .ok_or_else(|| anyhow::anyhow!("strategy trial '{}' not found", strategy_id))?
                .clone();
            if enabled && existing.execution_mode == KlineExecutionMode::Live {
                bail!("{KLINE_LIVE_BYPASS_BLOCKED_REASON}");
            }
            let ledger = guard.get_mut(strategy_id).unwrap();
            if let Some(name) = custom_name {
                let trimmed = name.trim();
                ledger.custom_name = (!trimmed.is_empty()).then(|| trimmed.to_string());
            }
            let next_cap = allocated_capital_usd.max(Decimal::from(10)).round_dp(4);
            let delta = next_cap - ledger.initial_capital_usd;
            if delta != Decimal::ZERO {
                ledger.initial_capital_usd = next_cap;
                ledger.peak_equity_usd = (ledger.peak_equity_usd + delta).max(Decimal::ZERO);
            }
            if let Some(dd) = max_drawdown_pct {
                if dd > Decimal::ZERO {
                    ledger.max_drawdown_circuit_breaker_pct = dd.clamp(Decimal::from(1), Decimal::from(80));
                }
            }
            if ledger.execution_mode == KlineExecutionMode::Live {
                ledger.is_production_stage = is_production_stage;
            }
            if enabled && ledger.ambiguous_quarantined {
                bail!("策略处于未知单隔离态，请先核对交易所仓位并解除隔离");
            }
            if enabled && ledger.circuit_broken {
                bail!("策略处于回撤熔断态，请先重置熔断锁后再启用");
            }
            if ledger.execution_mode == KlineExecutionMode::Live {
                ledger.enabled = false;
                ledger.pause_new_orders = true;
            } else {
                ledger.enabled = enabled;
                if !enabled {
                    ledger.pause_new_orders = false;
                }
            }
            ledger.recompute_equity_and_drawdown();
            ledger.clone()
        };
        self.db.upsert_kline_trial_ledger(&updated)?;
        self.bump_revision();
        Ok(updated)
    }

    /// 启停指定试跑或实盘策略，支持显式重置回撤熔断锁与未知单隔离态。
    pub fn toggle_trial(
        &self,
        strategy_id: &str,
        enabled: bool,
        reset_circuit_breaker: bool,
        clear_quarantine: bool,
    ) -> Result<KlineTrialLedgerState> {
        let updated = {
            let mut guard = self.ledgers.write();
            let existing = guard
                .get(strategy_id)
                .ok_or_else(|| anyhow::anyhow!("strategy trial '{}' not found", strategy_id))?
                .clone();
            if enabled && existing.execution_mode == KlineExecutionMode::Live {
                bail!("{KLINE_LIVE_BYPASS_BLOCKED_REASON}");
            }
            let ledger = guard.get_mut(strategy_id).unwrap();
            if clear_quarantine {
                ledger.ambiguous_quarantined = false;
                ledger.last_live_error = None;
            }
            if reset_circuit_breaker {
                ledger.circuit_broken = false;
                ledger.circuit_break_reason = None;
                ledger.circuit_broken_at_ms = None;
                ledger.peak_equity_usd = ledger.equity_usd;
                ledger.current_drawdown_pct = Decimal::ZERO;
            }
            if ledger.ambiguous_quarantined && enabled {
                bail!("策略处于未知单隔离态，请先核对交易所仓位并勾选解除隔离");
            }
            if ledger.circuit_broken && enabled {
                bail!("策略处于回撤熔断态，请先勾选重置熔断锁");
            }
            ledger.enabled = enabled;
            ledger.clone()
        };
        self.db.upsert_kline_trial_ledger(&updated)?;
        self.bump_revision();
        Ok(updated)
    }

    /// 立即平掉指定策略持仓（模拟策略执行虚拟平仓，实盘策略向交易所发送真实 `reduceOnly` 市价平仓）。
    pub async fn close_ledger_positions(&self, strategy_id: &str) -> Result<KlineTrialLedgerState> {
        let (updated, _) = self.close_ledger_positions_scoped(strategy_id, None).await?;
        Ok(updated)
    }

    /// 按可选币对范围立即平掉指定 K 线策略持仓，返回更新后的账本与实际平掉的腿数。
    pub async fn close_ledger_positions_scoped(
        &self,
        strategy_id: &str,
        symbol: Option<&str>,
    ) -> Result<(KlineTrialLedgerState, usize)> {
        let prices = self.last_live_prices.read().clone();
        let now_ms = Utc::now().timestamp_millis();
        let snapshot = self
            .ledgers
            .read()
            .get(strategy_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("strategy trial '{}' not found", strategy_id))?;
        let (updated, closed_count, close_events) = if snapshot.execution_mode == KlineExecutionMode::Live {
            bail!(
                "历史 K 线实盘账本已禁止旁路下单；若交易所仍有真实持仓，请在交易所或主 OMS 核验并执行 reduceOnly 平仓"
            );
        } else {
            let mut guard = self.ledgers.write();
            let ledger = guard
                .get_mut(strategy_id)
                .ok_or_else(|| anyhow::anyhow!("strategy trial '{}' not found", strategy_id))?;
            let prev_bar = ledger.last_evaluated_bar_close_ms.max(1);
            let prev_trades = ledger.trades_count;
            let prev_cb = ledger.circuit_broken;
            let prev_pos_keys = snapshot_pos_keys(ledger);
            let before = ledger.positions.len();
            if let Some(sym) = symbol.map(|s| s.trim().to_uppercase()).filter(|s| !s.is_empty()) {
                let target_positions: Vec<_> = ledger
                    .positions
                    .iter()
                    .filter(|p| p.symbol.trim().to_uppercase() == sym)
                    .cloned()
                    .collect();
                let mut rest: Vec<_> = ledger
                    .positions
                    .iter()
                    .filter(|p| p.symbol.trim().to_uppercase() != sym)
                    .cloned()
                    .collect();
                ledger.positions = target_positions;
                KlineScreeningEngine::force_flatten_trial(ledger, &prices, now_ms, "管理员手动平仓");
                ledger.positions.append(&mut rest);
                ledger.recompute_equity_and_drawdown();
            } else {
                KlineScreeningEngine::force_flatten_trial(ledger, &prices, now_ms, "管理员手动平仓");
            }
            let closed = before.saturating_sub(ledger.positions.len());
            let mut events = Vec::new();
            let mut breaker_hit = false;
            if closed > 0 {
                collect_ledger_step_events(
                    ledger,
                    prev_bar,
                    prev_trades,
                    prev_cb,
                    &prev_pos_keys,
                    &mut events,
                    &mut breaker_hit,
                );
            }
            (ledger.clone(), closed, (events, breaker_hit))
        };
        self.db.upsert_kline_trial_ledger(&updated)?;
        self.bump_revision();
        if !close_events.0.is_empty() {
            self.emit_kline_trial_events(&close_events.0, close_events.1);
        }
        Ok((updated, closed_count))
    }

    /// 列出全部模拟试跑账本（优先初筛 A 组 -> 初筛 B 组 -> 其他，按 `strategy_id` 稳定排序）。
    pub fn list_ledgers(&self) -> Vec<KlineTrialLedgerState> {
        let mut list: Vec<KlineTrialLedgerState> = self
            .ledgers
            .read()
            .values()
            .filter(|l| l.execution_mode == KlineExecutionMode::Paper)
            .cloned()
            .collect();
        list.sort_by(|a, b| {
            tier_rank(&a.gate_tier)
                .cmp(&tier_rank(&b.gate_tier))
                .then_with(|| b.positions.len().min(1).cmp(&a.positions.len().min(1)))
                .then_with(|| (b.equity_usd - b.initial_capital_usd).cmp(&(a.equity_usd - a.initial_capital_usd)))
                .then_with(|| a.strategy_id.cmp(&b.strategy_id))
        });
        list
    }

    /// 列出全部历史只读 `live` K 线归档账本。
    pub fn list_live_ledgers(&self) -> Vec<KlineTrialLedgerState> {
        let mut list: Vec<KlineTrialLedgerState> = self
            .ledgers
            .read()
            .values()
            .filter(|l| l.execution_mode == KlineExecutionMode::Live)
            .cloned()
            .collect();
        list.sort_by(|a, b| b.deployed_at_ms.cmp(&a.deployed_at_ms).then_with(|| a.strategy_id.cmp(&b.strategy_id)));
        list
    }

    /// 计算当前全部模拟试跑账本汇总指标。
    pub fn portfolio_summary(&self) -> KlineTrialPortfolioSummary {
        let guard = self.ledgers.read();
        let mut sum = KlineTrialPortfolioSummary {
            last_binance_sync_ms: self.last_sync_ms.load(Ordering::Relaxed),
            ..Default::default()
        };
        for l in guard.values().filter(|l| l.execution_mode == KlineExecutionMode::Paper) {
            sum.total_strategies += 1;
            match l.gate_tier.as_str() {
                "preliminary_tier_a" | "passed_6_gates" => sum.passed_6_count += 1,
                "preliminary_tier_b" | "passed_5_gates" => sum.passed_5_count += 1,
                _ => {}
            }
            if l.enabled && !l.circuit_broken { sum.active_count += 1; }
            if l.circuit_broken { sum.circuit_broken_count += 1; }
            sum.open_positions_count += l.positions.len();
            sum.total_initial_usd += l.initial_capital_usd;
            sum.total_equity_usd += l.equity_usd;
            sum.total_fees_usd += l.fees_paid_usd;
            sum.total_funding_net_usd += l.funding_net_usd;
        }
        sum.total_net_pnl_usd = (sum.total_equity_usd - sum.total_initial_usd).round_dp(4);
        sum
    }

    /// 计算全部历史只读 `live` K 线归档账本汇总指标。
    pub fn live_portfolio_summary(&self) -> KlineLivePortfolioSummary {
        let guard = self.ledgers.read();
        let mut sum = KlineLivePortfolioSummary::default();
        for l in guard.values().filter(|l| l.execution_mode == KlineExecutionMode::Live) {
            sum.total_strategies += 1;
            if l.enabled && !l.circuit_broken && !l.ambiguous_quarantined { sum.active_count += 1; }
            if l.circuit_broken { sum.circuit_broken_count += 1; }
            if l.ambiguous_quarantined { sum.quarantined_count += 1; }
            sum.open_positions_count += l.positions.len();
            sum.total_initial_usd += l.initial_capital_usd;
            sum.total_equity_usd += l.equity_usd;
            sum.total_fees_usd += l.fees_paid_usd;
            sum.total_funding_net_usd += l.funding_net_usd;
        }
        sum.total_net_pnl_usd = (sum.total_equity_usd - sum.total_initial_usd).round_dp(4);
        sum
    }

    /// 获取最近一次已完成的研究初筛报告。
    pub fn latest_report(&self) -> Option<ScreeningLabReport> {
        self.latest_report.read().clone()
    }

    /// Write-Through 持久化并更新当前权威 36 家族研究初筛报告（供自动初筛与实盘准入核验使用）。
    pub fn record_screening_report(&self, report: ScreeningLabReport) -> Result<()> {
        self.db.save_kline_lab_run(&report)?;
        *self.latest_report.write() = Some(report);
        self.bump_revision();
        Ok(())
    }

    /// 根据策略 ID 或模板 ID 导出 TradingView Pine Script v5 与规则摘要。
    pub fn export_pine_script(&self, strategy_id: &str) -> Option<(String, String, String)> {
        if let Some(l) = self.ledgers.read().values().find(|l| l.strategy_id == strategy_id || l.candidate.strategy_id == strategy_id) {
            return Some((l.title_zh.clone(), l.param_summary_zh.clone(), export_pine_script_v5(&l.candidate)));
        }
        if let Some(rep) = self.latest_report.read().as_ref() {
            if let Some(r) = rep.leaderboard.iter().find(|r| r.strategy_id == strategy_id) {
                return Some((r.title_zh.clone(), r.param_summary_zh.clone(), export_pine_script_v5(&r.candidate)));
            }
        }
        let cand = generate_full_candidate_grid().into_iter().find(|c| c.strategy_id == strategy_id)?;
        Some((cand.title_zh.clone(), cand.param_summary_zh(), export_pine_script_v5(&cand)))
    }
}

fn tier_rank(tier: &str) -> u8 {
    match tier {
        "preliminary_tier_a" | "passed_6_gates" => 0,
        "preliminary_tier_b" | "passed_5_gates" => 1,
        _ => 2,
    }
}

fn snapshot_pos_keys(ledger: &KlineTrialLedgerState) -> Vec<(String, i8, i64, u8)> {
    ledger
        .positions
        .iter()
        .map(|p| (p.symbol.clone(), p.direction, p.opened_at_ms, p.ladder_filled_rungs))
        .collect()
}

fn collect_ledger_step_events(
    ledger: &KlineTrialLedgerState,
    prev_bar: i64,
    prev_trades: u64,
    prev_cb: bool,
    prev_pos_keys: &[(String, i8, i64, u8)],
    out_events: &mut Vec<String>,
    has_breaker: &mut bool,
) {
    if prev_bar == 0 {
        return;
    }
    if !prev_cb && ledger.circuit_broken {
        *has_breaker = true;
        out_events.push(format!(
            "[回撤熔断] {} 回撤 {:.2}% 触发强平熔断 | 权益 ${:.2}",
            ledger.strategy_id, ledger.current_drawdown_pct, ledger.equity_usd
        ));
    }
    let closed_delta = ledger.trades_count.saturating_sub(prev_trades) as usize;
    if closed_delta > 0 {
        for tr in ledger.recent_trades.iter().take(closed_delta).rev() {
            let dir_zh = if tr.direction > 0 { "多" } else { "空" };
            out_events.push(format!(
                "[模拟平{}] {} {} {:.4}->{:.4} | 净盈亏 {:+.4}U ({}) | 权益 ${:.2}",
                dir_zh,
                ledger.strategy_id,
                tr.symbol,
                tr.entry_price,
                tr.exit_price,
                tr.net_pnl_usd,
                tr.exit_reason,
                ledger.equity_usd
            ));
        }
    }
    for pos in &ledger.positions {
        let key = (pos.symbol.clone(), pos.direction, pos.opened_at_ms, pos.ladder_filled_rungs);
        if prev_pos_keys.iter().any(|k| k == &key) {
            continue;
        }
        let dir_zh = if pos.direction > 0 { "多" } else { "空" };
        out_events.push(format!(
            "[模拟开{}] {} {} @ {:.4} (名义 ${:.2}, 第{}档) | 权益 ${:.2}",
            dir_zh,
            ledger.strategy_id,
            pos.symbol,
            pos.entry_price,
            pos.notional_usd,
            pos.ladder_filled_rungs,
            ledger.equity_usd
        ));
    }
}

impl KlineTrialCoordinator {
    fn emit_kline_trial_events(&self, events: &[String], has_breaker: bool) {
        if events.is_empty() {
            return;
        }
        let sink = self.alert_sink.read().clone();
        let Some((cfg_mgr, alert_mgr)) = sink else {
            return;
        };
        let alerts_cfg = cfg_mgr.get().alerts;
        if !alerts_cfg.enabled || !alerts_cfg.notify_on_kline_trial {
            return;
        }
        let severity = if has_breaker {
            crate::alerts::AlertSeverity::Warning
        } else {
            crate::alerts::AlertSeverity::Info
        };
        let title = if has_breaker {
            format!("K线模拟试跑触发回撤熔断（{} 条事件）", events.len())
        } else {
            format!("K线模拟试跑成交动态（{} 条）", events.len())
        };
        alert_mgr.emit(severity, "kline_trial", title, events.join("\n"));
    }

    fn emit_kline_screening_summary(&self, report: &ScreeningLabReport, is_auto: bool) {
        let sink = self.alert_sink.read().clone();
        let Some((cfg_mgr, alert_mgr)) = sink else {
            return;
        };
        let alerts_cfg = cfg_mgr.get().alerts;
        if !alerts_cfg.enabled || !alerts_cfg.notify_on_kline_screening {
            return;
        }
        let mode_zh = if is_auto { "整点自动" } else { "手动触发" };
        let passed_6 = report.funnel_counts[6];
        let passed_5 = report.funnel_counts[5];
        let mut top_rows: Vec<_> = report.leaderboard.iter().filter(|r| r.passed_all_six).collect();
        if top_rows.is_empty() {
            top_rows = report.leaderboard.iter().collect();
        }
        let top_text = if top_rows.is_empty() {
            "暂无候选".to_string()
        } else {
            top_rows
                .into_iter()
                .take(3)
                .map(|r| {
                    format!(
                        "{} (OOS {:+.2}%, IS {:+.2}%, {}关)",
                        r.strategy_id, r.oos_return_pct, r.is_return_pct, r.gates_passed
                    )
                })
                .collect::<Vec<_>>()
                .join(" | ")
        };
        let title = format!(
            "36家族研究初筛完成（{} · {} {}d）",
            mode_zh,
            report.venue.as_str().to_uppercase(),
            report.lookback_days
        );
        let msg = format!(
            "总候选 {} 组，过 5 关 {} 组，6 关全过 {} 组；Top3：{}",
            report.total_candidates, passed_5, passed_6, top_text
        );
        alert_mgr.emit(crate::alerts::AlertSeverity::Info, "kline_screening", title, msg);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_report(run_id: &str, created_at_ms: i64) -> ScreeningLabReport {
        ScreeningLabReport {
            run_id: run_id.to_string(),
            venue: ExchangeId::Binance,
            lookback_days: 190,
            created_at_ms,
            is_split_timestamp_ms: 0,
            total_candidates: 0,
            funnel_counts: [0; 7],
            family_summaries: Vec::new(),
            leaderboard: Vec::new(),
            config: ScreeningRunConfig::default(),
            screening_tier: "preliminary_research_only".to_string(),
            multiple_testing_trials: 0,
            bonferroni_min_oos_sharpe: Decimal::ZERO,
        }
    }

    #[test]
    fn auto_screening_trigger_respects_hour_settle_delay_and_backoff() {
        let h17 = 1_760_000_400_000_i64;
        let h17_m45 = h17 + 45 * 60 * 1_000;
        let h18_s10 = h17 + HOUR_MS + 10_000;
        let h18_s26 = h17 + HOUR_MS + 26_000;
        let h18_m30 = h17 + HOUR_MS + 30 * 60 * 1_000;

        assert!(should_trigger_auto_screening(h17_m45, None, 0));
        assert!(!should_trigger_auto_screening(h18_s10, Some(h17_m45), 0));
        assert!(should_trigger_auto_screening(h18_s26, Some(h17_m45), 0));
        assert!(!should_trigger_auto_screening(h18_m30, Some(h18_s26), 0));
        assert!(!should_trigger_auto_screening(
            h18_s26 + 30_000,
            None,
            h18_s26
        ));
        assert!(should_trigger_auto_screening(
            h18_s26 + AUTO_SCREENING_RETRY_BACKOFF_MS,
            None,
            h18_s26
        ));
        assert_eq!(
            compute_next_auto_screening_ms(h18_m30, Some(h18_s26), 0),
            h17 + 2 * HOUR_MS + AUTO_SCREENING_SETTLE_DELAY_MS
        );
    }

    #[test]
    fn embedded_redb_prunes_kline_lab_runs_to_latest_24() {
        let db = crate::persistence::embedded_redb::EmbeddedRedbBackend::new_in_memory()
            .expect("open in-memory redb");
        for i in 0..30_i64 {
            let rep = sample_report(&format!("run_{i:02}"), 1_760_000_000_000 + i * 1_000);
            db.save_kline_lab_run(&rep).expect("save run");
        }
        assert_eq!(db.kline_lab_runs_count(), 24);
        let latest = db.latest_kline_lab_run().expect("query latest").expect("some");
        assert_eq!(latest.run_id, "run_29");
    }

    #[test]
    fn kline_trial_and_screening_alerts_respect_config_switches() {
        let dir = std::env::temp_dir().join(format!(
            "arb_kline_alerts_test_{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).expect("mkdir");
        let cfg_mgr = crate::persistence::ConfigManager::new(
            crate::config::SystemConfig::default(),
            Some(&dir),
        );
        let engine = crate::engine::ArbitrageEngine::try_new_with_persistence(
            cfg_mgr.clone(),
            Some(&dir),
        )
        .expect("engine");
        engine.kline_trials.emit_kline_trial_events(
            &["[模拟开多] BTC_4h_sig1_138 BTC/USDT @ 90000.0000".to_string()],
            false,
        );
        engine
            .kline_trials
            .emit_kline_screening_summary(&sample_report("run_alert", 1_760_000_000_000), true);
        let cats: Vec<String> = engine
            .alert_mgr
            .recent_alerts()
            .into_iter()
            .map(|a| a.category)
            .collect();
        assert!(cats.contains(&"kline_trial".to_string()));
        assert!(cats.contains(&"kline_screening".to_string()));

        // 关闭两个开关后不应再生成新告警
        let before_count = engine.alert_mgr.recent_alerts().len();
        cfg_mgr
            .update_with(false, |cfg| {
                cfg.alerts.notify_on_kline_trial = false;
                cfg.alerts.notify_on_kline_screening = false;
                Ok(())
            })
            .expect("disable kline alerts");
        engine
            .kline_trials
            .emit_kline_trial_events(&["[模拟平多] BTC_4h_sig1_138".to_string()], false);
        engine
            .kline_trials
            .emit_kline_screening_summary(&sample_report("run_alert_2", 1_760_000_005_000), true);
        assert_eq!(engine.alert_mgr.recent_alerts().len(), before_count);

        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn alert_vault_persists_chat_id_and_refuses_empty_overwrite_on_unrelated_save() {
        let dir = std::env::temp_dir().join(format!(
            "arb_alert_vault_test_{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).expect("mkdir");
        {
            let mut init_cfg = crate::config::SystemConfig::default();
            init_cfg.alerts.telegram_bot_token = "123456:TEST_TOKEN_SECRET_XYZ".to_string();
            init_cfg.alerts.telegram_chat_id = "9876543210".to_string();
            init_cfg.alerts.notify_on_kline_trial = false;
            let cfg_mgr = crate::persistence::ConfigManager::new(init_cfg, Some(&dir));
            let engine = crate::engine::ArbitrageEngine::try_new_with_persistence(
                cfg_mgr.clone(),
                Some(&dir),
            )
            .expect("engine1");
            engine.persist_alert_channels_vault_explicit();
            engine.persist_sanitized_runtime_config_atomic().expect("persist1");

            // 模拟无关配置路径下内存告警字段为空，不得覆盖金库
            cfg_mgr
                .update_with(false, |cfg| {
                    cfg.alerts.telegram_bot_token.clear();
                    cfg.alerts.telegram_chat_id.clear();
                    Ok(())
                })
                .expect("clear mem");
            engine.persist_sanitized_runtime_config_atomic().expect("persist2");
        }
        {
            let (cfg_mgr2, _) =
                crate::persistence::ConfigManager::load_with_runtime_persistence(None, Some(&dir))
                    .expect("reload");
            let engine2 =
                crate::engine::ArbitrageEngine::try_new_with_persistence(cfg_mgr2, Some(&dir))
                    .expect("engine2");
            let al = engine2.config_mgr.get().alerts;
            assert_eq!(al.telegram_bot_token, "123456:TEST_TOKEN_SECRET_XYZ");
            assert_eq!(al.telegram_chat_id, "9876543210");
            assert!(!al.notify_on_kline_trial);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
