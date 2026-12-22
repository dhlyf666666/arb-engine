//! K线信号策略前向模拟试跑（24+ 组 Binance 100U）、实盘自动交易（绑定真实 `ExchangeAccount`）与 36 家族 6 关回测筛选编排器。

use std::collections::{HashMap, HashSet};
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
    KlineStrategyCandidate, KlineTimeframe, KlineTrialLedgerState, LabStrategyFamily, OhlcvCandle,
    ScreeningLabReport, ScreeningRunConfig,
};

use super::feed_client::PublicKlineFeedClient;
use super::live_runner::{
    flatten_live_positions_scoped, list_eligible_accounts as build_eligible_accounts,
    step_live_ledger_on_tick, validate_live_account_and_exclusivity, DeployKlineLiveInput,
    KlineEligibleAccountView, KlineLiveExecutionDeps, KlineLivePortfolioSummary,
};
use crate::persistence::RelationalStore;
use crate::types::ExchangeId;

const TRIAL_SUPERVISOR_INTERVAL_SECS: u64 = 20;
const TRIAL_SYMBOLS: [&str; 3] = ["BTC/USDT", "ETH/USDT", "SOL/USDT"];
const OPEN_POS_CHECKPOINT_INTERVAL_MS: i64 = 300_000;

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

/// 编排模拟试跑账本、实盘自动交易账本与 36 家族 6 关回测筛选报告的统一控制面门面。
#[derive(Clone)]
pub struct KlineTrialCoordinator {
    db: RelationalStore,
    feed: PublicKlineFeedClient,
    ledgers: Arc<RwLock<HashMap<String, KlineTrialLedgerState>>>,
    latest_report: Arc<RwLock<Option<ScreeningLabReport>>>,
    last_sync_ms: Arc<AtomicI64>,
    last_live_prices: Arc<RwLock<HashMap<String, Decimal>>>,
    last_persisted_ms: Arc<RwLock<HashMap<String, i64>>>,
    live_deps: Arc<RwLock<Option<KlineLiveExecutionDeps>>>,
    revision: Arc<AtomicU64>,
    rcu_dirty: Arc<RwLock<Option<Arc<AtomicBool>>>>,
}

impl KlineTrialCoordinator {
    /// 基于持久化仓储与可选 K 线缓存目录构造编排器，并从存储水合既有账本与最近一次回测报告。
    pub fn new(db: RelationalStore, cache_dir: Option<PathBuf>) -> Self {
        let mut map = HashMap::new();
        if let Ok(rows) = db.list_kline_trial_ledgers() {
            for r in rows {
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
            live_deps: Arc::new(RwLock::new(None)),
            revision: Arc::new(AtomicU64::new(1)),
            rcu_dirty: Arc::new(RwLock::new(None)),
        }
    }

    /// 绑定控制面 RCU 脏标记，在 K 线账本发生状态变更时自动触发快照合并刷新。
    pub fn attach_rcu_dirty_flag(&self, dirty: Arc<AtomicBool>) {
        *self.rcu_dirty.write() = Some(dirty);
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
        paper.sort_by(|a, b| tier_rank(&a.gate_tier).cmp(&tier_rank(&b.gate_tier)).then_with(|| a.strategy_id.cmp(&b.strategy_id)));
        live.extend(paper);
        live
    }

    /// 注入实盘下单执行依赖（`LiveRestExecutor`、`CredentialVault`、`AccountRegistry` 等）。
    pub fn attach_live_deps(&self, deps: KlineLiveExecutionDeps) {
        *self.live_deps.write() = Some(deps);
    }

    /// 列出全部可用于部署 K 线实盘策略的交易所账户。
    pub fn list_eligible_accounts(&self) -> Vec<KlineEligibleAccountView> {
        let Some(deps) = self.live_deps.read().clone() else {
            return Vec::new();
        };
        build_eligible_accounts(&deps.account_registry)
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

    /// 启动后台常驻监控协程（每 20 秒同步已闭合 K 线与资金费率，驱动模拟试跑与已启用实盘策略）。
    pub fn spawn_binance_trial_supervisor(&self, mut shutdown_rx: watch::Receiver<bool>) -> JoinHandle<()> {
        let this = self.clone();
        tokio::spawn(async move {
            if this.ledgers.read().is_empty() {
                let seeded = this.ensure_verified_24_seeded();
                if seeded > 0 {
                    this.bump_revision();
                    info!(seeded_count = seeded, "数据库为空，已自动播种 24 组 Binance 100U 前向模拟试跑策略");
                }
            }
            if let Err(err) = this.sync_binance_once().await {
                warn!(error = %err, "启动期首次 Binance K线模拟试跑同步异常");
            }
            let needs_screening = this
                .latest_report()
                .is_none_or(|rep| rep.family_summaries.len() < LabStrategyFamily::ALL.len());
            if needs_screening {
                match this.run_screening_lab(ExchangeId::Binance, 190, ScreeningRunConfig::default()).await {
                    Ok(rep) => {
                        info!(
                            families = rep.family_summaries.len(),
                            candidates = rep.total_candidates,
                            passed_all_6 = rep.funnel_counts[6],
                            "启动期全量 36 家族 6 关历史回测筛选报告生成并落库完成"
                        );
                    }
                    Err(err) => warn!(error = %err, "启动期 36 家族 6 关回测筛选异常"),
                }
            }
            let mut ticker = tokio::time::interval(Duration::from_secs(TRIAL_SUPERVISOR_INTERVAL_SECS));
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    _ = ticker.tick() => {
                        if let Err(err) = this.sync_binance_once().await {
                            warn!(error = %err, "周期 K线信号模拟与实盘同步异常");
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
        let mut dirty_batch: Vec<KlineTrialLedgerState> = {
            let mut guard = self.ledgers.write();
            let mut p_guard = self.last_persisted_ms.write();
            let mut dirty = Vec::new();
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
                KlineScreeningEngine::step_forward_trial_on_closed_bar(ledger, &bn_ctx);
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
            dirty
        };

        // 推进真实实盘账本（在锁外执行交易所网络请求，避免阻塞读写接口）
        let live_deps_opt = self.live_deps.read().clone();
        if let Some(deps) = live_deps_opt {
            let live_ids: Vec<(String, ExchangeId, Vec<String>)> = self
                .ledgers
                .read()
                .values()
                .filter(|l| l.execution_mode == KlineExecutionMode::Live)
                .map(|l| (l.strategy_id.clone(), l.venue, l.symbols.clone()))
                .collect();

            if !live_ids.is_empty() {
                let mut extra_cache: HashMap<
                    ExchangeId,
                    (
                        HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
                        HashMap<String, Vec<HourlyFundingSample>>,
                        HashMap<String, Decimal>,
                    ),
                > = HashMap::new();
                let mut needed_venues: HashMap<ExchangeId, HashSet<String>> = HashMap::new();
                for (_, venue, syms) in &live_ids {
                    if *venue != ExchangeId::Binance {
                        needed_venues.entry(*venue).or_default().extend(syms.iter().cloned());
                    }
                }
                for (venue, sym_set) in needed_venues {
                    let sym_vec: Vec<String> = sym_set.into_iter().collect();
                    match self.fetch_venue_market_snapshot(venue, &sym_vec).await {
                        Ok(snap) => { extra_cache.insert(venue, snap); }
                        Err(err) => warn!(venue = %venue, error = %err, "实盘 K 线抓取失败"),
                    }
                }
                for (id, venue, _) in live_ids {
                    let Some(mut snap_ledger) = self.ledgers.read().get(&id).cloned() else { continue; };
                    let changed = if venue == ExchangeId::Binance {
                        step_live_ledger_on_tick(&mut snap_ledger, &deps, &bn_ctx).await
                    } else if let Some((ck, fs, lp)) = extra_cache.get(&venue) {
                        let ctx = ForwardTrialMarketContext {
                            candles_by_key: ck,
                            funding_by_symbol: fs,
                            live_prices: lp,
                            now_ms,
                        };
                        step_live_ledger_on_tick(&mut snap_ledger, &deps, &ctx).await
                    } else {
                        false
                    };
                    if changed {
                        self.ledgers.write().insert(id.clone(), snap_ledger.clone());
                        self.last_persisted_ms.write().insert(id, now_ms);
                        dirty_batch.push(snap_ledger);
                    }
                }
            }
        }

        *self.last_live_prices.write() = live_prices;
        self.last_sync_ms.store(now_ms, Ordering::Relaxed);
        let summary = self.portfolio_summary();
        if !dirty_batch.is_empty() {
            let _ = self.db.upsert_kline_trial_ledgers_batch(&dirty_batch);
            self.bump_revision();
            info!(
                total = summary.total_strategies,
                active = summary.active_count,
                open_pos = summary.open_positions_count,
                flushed = dirty_batch.len(),
                "K线信号模拟与实盘账本批量同步完成"
            );
        }
        Ok(summary)
    }

    /// 运行完整 36 家族 591+ 组 6 关历史回测筛选并持久化结果。
    pub async fn run_screening_lab(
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

        *self.latest_report.write() = Some(report.clone());
        let _ = self.db.save_kline_lab_run(&report);
        Ok(report)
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

    /// 将任意候选策略部署到真实交易所账户（强制执行密钥校验与同账户同币种独占性）。
    pub fn deploy_live_candidate(&self, req: DeployKlineLiveInput) -> Result<KlineTrialLedgerState> {
        if matches!(
            req.candidate.family,
            LabStrategyFamily::CrossSectionalPair | LabStrategyFamily::MultiAssetRotation
        ) {
            bail!("组合配对/动态轮动家族暂仅开放模拟试跑，实盘请先选择单币种信号策略");
        }
        let deps = self
            .live_deps
            .read()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("实盘执行引擎未挂载"))?;
        let now_ms = Utc::now().timestamp_millis();
        let ledger = {
            let mut guard = self.ledgers.write();
            let live_id = format!("live::{}::{}", req.account_id, req.candidate.strategy_id);
            if guard.contains_key(&live_id) {
                bail!("策略 '{}' 已部署至账户 '{}'，请勿重复创建", req.candidate.strategy_id, req.account_id);
            }
            let acc = validate_live_account_and_exclusivity(
                &deps.account_registry,
                &guard,
                &req.account_id,
                &req.candidate.symbols,
                Some(&live_id),
                req.allocated_capital_usd,
            )?;
            let ledger = KlineTrialLedgerState::new_live_ledger(
                req.candidate,
                acc.exchange,
                acc.account_id,
                acc.label,
                req.allocated_capital_usd,
                req.max_drawdown_circuit_breaker_pct,
                acc.perp_taker_bps.max(Decimal::ZERO),
                req.enabled,
                now_ms,
            );
            guard.insert(ledger.strategy_id.clone(), ledger.clone());
            ledger
        };
        self.db.upsert_kline_trial_ledger(&ledger)?;
        self.bump_revision();
        Ok(ledger)
    }

    /// 移除指定 K 线策略账本（实盘策略须确认空仓后才能删除；模拟试跑策略可直接删除）。
    pub fn delete_ledger(&self, strategy_id: &str) -> Result<bool> {
        {
            let mut guard = self.ledgers.write();
            let Some(ledger) = guard.get(strategy_id) else {
                return Ok(false);
            };
            if ledger.execution_mode == KlineExecutionMode::Live && !ledger.positions.is_empty() {
                bail!("该实盘策略仍有未平仓头寸，请先执行实盘平仓后再移除");
            }
            guard.remove(strategy_id);
        }
        let _ = self.db.delete_kline_trial_ledger(strategy_id)?;
        self.bump_revision();
        Ok(true)
    }

    /// 移除指定已空仓的实盘 K 线策略账本（模拟试跑账本不允许通过此旧入口删除）。
    pub fn delete_live_ledger(&self, strategy_id: &str) -> Result<()> {
        {
            let mut guard = self.ledgers.write();
            let Some(ledger) = guard.get(strategy_id) else {
                bail!("strategy '{}' not found", strategy_id);
            };
            if ledger.execution_mode != KlineExecutionMode::Live {
                bail!("仅支持移除实盘策略账本");
            }
            if !ledger.positions.is_empty() {
                bail!("该实盘策略仍有未平仓头寸，请先执行实盘平仓后再移除");
            }
            guard.remove(strategy_id);
        }
        let _ = self.db.delete_kline_trial_ledger(strategy_id)?;
        self.bump_revision();
        Ok(())
    }

    /// 切换指定 K 线策略的「只平不开收敛模式」。
    pub fn set_pause_new_orders(&self, strategy_id: &str, pause: bool) -> Result<KlineTrialLedgerState> {
        let updated = {
            let mut guard = self.ledgers.write();
            let ledger = guard
                .get_mut(strategy_id)
                .ok_or_else(|| anyhow::anyhow!("strategy trial '{}' not found", strategy_id))?;
            ledger.pause_new_orders = pause;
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
        let deps_opt = self.live_deps.read().clone();
        let updated = {
            let mut guard = self.ledgers.write();
            let existing = guard
                .get(strategy_id)
                .ok_or_else(|| anyhow::anyhow!("strategy trial '{}' not found", strategy_id))?
                .clone();
            if enabled && existing.execution_mode == KlineExecutionMode::Live {
                let deps = deps_opt.ok_or_else(|| anyhow::anyhow!("实盘执行引擎未挂载"))?;
                let acc_id = existing
                    .account_id
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("实盘策略未绑定账户"))?;
                validate_live_account_and_exclusivity(
                    &deps.account_registry,
                    &guard,
                    acc_id,
                    &existing.symbols,
                    Some(strategy_id),
                    allocated_capital_usd.max(Decimal::from(20)),
                )?;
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
            ledger.enabled = enabled;
            if !enabled {
                ledger.pause_new_orders = false;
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
        let deps_opt = self.live_deps.read().clone();
        let updated = {
            let mut guard = self.ledgers.write();
            let existing = guard
                .get(strategy_id)
                .ok_or_else(|| anyhow::anyhow!("strategy trial '{}' not found", strategy_id))?
                .clone();
            if enabled && existing.execution_mode == KlineExecutionMode::Live {
                let deps = deps_opt.ok_or_else(|| anyhow::anyhow!("实盘执行引擎未挂载"))?;
                let acc_id = existing
                    .account_id
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("实盘策略未绑定账户"))?;
                validate_live_account_and_exclusivity(
                    &deps.account_registry,
                    &guard,
                    acc_id,
                    &existing.symbols,
                    Some(strategy_id),
                    existing.initial_capital_usd.max(Decimal::from(20)),
                )?;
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
        let (updated, closed_count) = if snapshot.execution_mode == KlineExecutionMode::Live {
            let deps = self
                .live_deps
                .read()
                .clone()
                .ok_or_else(|| anyhow::anyhow!("实盘执行引擎未挂载"))?;
            let mut ledger = snapshot;
            let closed = flatten_live_positions_scoped(&mut ledger, &deps, &prices, symbol, now_ms, "管理员手动实盘平仓").await;
            self.ledgers.write().insert(strategy_id.to_string(), ledger.clone());
            (ledger, closed)
        } else {
            let mut guard = self.ledgers.write();
            let ledger = guard
                .get_mut(strategy_id)
                .ok_or_else(|| anyhow::anyhow!("strategy trial '{}' not found", strategy_id))?;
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
            (ledger.clone(), closed)
        };
        self.db.upsert_kline_trial_ledger(&updated)?;
        self.bump_revision();
        Ok((updated, closed_count))
    }

    /// 列出全部模拟试跑账本（优先 6 关全过 -> 过前 5 关 -> 其他，按 `strategy_id` 稳定排序）。
    pub fn list_ledgers(&self) -> Vec<KlineTrialLedgerState> {
        let mut list: Vec<KlineTrialLedgerState> = self
            .ledgers
            .read()
            .values()
            .filter(|l| l.execution_mode == KlineExecutionMode::Paper)
            .cloned()
            .collect();
        list.sort_by(|a, b| tier_rank(&a.gate_tier).cmp(&tier_rank(&b.gate_tier)).then_with(|| a.strategy_id.cmp(&b.strategy_id)));
        list
    }

    /// 列出全部实盘 K 线信号策略账本。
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
                "passed_6_gates" => sum.passed_6_count += 1,
                "passed_5_gates" => sum.passed_5_count += 1,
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

    /// 计算当前全部实盘 K 线信号策略汇总指标。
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

    /// 获取最近一次已完成的 6 关回测筛选报告。
    pub fn latest_report(&self) -> Option<ScreeningLabReport> {
        self.latest_report.read().clone()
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
        "passed_6_gates" => 0,
        "passed_5_gates" => 1,
        _ => 2,
    }
}
