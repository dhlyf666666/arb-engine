//! 24 组 Binance 100U 前向模拟试跑与 13 家族 6 关回测筛选实验室编排器（`KlineTrialCoordinator`）。
//! 启动时幂等补齐全部 24 组策略账本，后台每 20 秒拉取最新 Binance K 线与资金费率，驱动与回测 100% 同源的确定性内核并异步落库。

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use arb_strategy::screening_lab::{
    export_pine_script_v5, generate_full_candidate_grid, verified_24_paper_trial_specs,
    ForwardTrialMarketContext, HourlyFundingSample, KlineScreeningEngine, KlineStrategyCandidate,
    KlineTimeframe, KlineTrialLedgerState, LabStrategyFamily, OhlcvCandle, ScreeningLabReport,
    ScreeningRunConfig,
};

use super::feed_client::PublicKlineFeedClient;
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

/// 编排 24 组 Binance 100U 模拟盘账本与 13 家族 6 关回测筛选报告的统一控制面门面。
#[derive(Clone)]
pub struct KlineTrialCoordinator {
    db: RelationalStore,
    feed: PublicKlineFeedClient,
    ledgers: Arc<RwLock<HashMap<String, KlineTrialLedgerState>>>,
    latest_report: Arc<RwLock<Option<ScreeningLabReport>>>,
    last_sync_ms: Arc<AtomicI64>,
    last_live_prices: Arc<RwLock<HashMap<String, Decimal>>>,
    last_persisted_ms: Arc<RwLock<HashMap<String, i64>>>,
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
        }
    }

    /// 幂等补齐全部 24 组已验证策略（保留既有账本盈亏与持仓，绝不覆写历史状态）。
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
                let ledger =
                    KlineTrialLedgerState::new_paper_ledger(cand, tier, ExchangeId::Binance, now_ms);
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

    /// 启动后台常驻 Binance 模拟盘监控协程（启动立即预热一次，随后每 20 秒同步最新已闭合 K 线与资金费率）。
    pub fn spawn_binance_trial_supervisor(&self, mut shutdown_rx: watch::Receiver<bool>) -> JoinHandle<()> {
        let this = self.clone();
        tokio::spawn(async move {
            let seeded = this.ensure_verified_24_seeded();
            if seeded > 0 {
                info!(seeded_count = seeded, "已幂等播种 24 组 Binance 100U 前向模拟试跑策略至数据库");
            }
            if let Err(err) = this.sync_binance_once().await {
                warn!(error = %err, "启动期首次 Binance K线模拟试跑同步异常");
            }
            let needs_screening = this
                .latest_report()
                .is_none_or(|rep| rep.family_summaries.len() < LabStrategyFamily::ALL.len());
            if needs_screening {
                match this
                    .run_screening_lab(ExchangeId::Binance, 190, ScreeningRunConfig::default())
                    .await
                {
                    Ok(rep) => {
                        info!(
                            families = rep.family_summaries.len(),
                            candidates = rep.total_candidates,
                            passed_all_6 = rep.funnel_counts[6],
                            "启动期全量 36 家族 6 关历史回测筛选报告生成并落库完成"
                        );
                    }
                    Err(err) => {
                        warn!(error = %err, "启动期 36 家族 6 关回测筛选异常");
                    }
                }
            }
            let mut ticker = tokio::time::interval(Duration::from_secs(TRIAL_SUPERVISOR_INTERVAL_SECS));
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    _ = ticker.tick() => {
                        if let Err(err) = this.sync_binance_once().await {
                            warn!(error = %err, "周期 Binance K线模拟试跑同步异常");
                        }
                    }
                }
            }
        })
    }

    /// 执行一次 Binance `1h`/`4h` 最新已闭合 K 线、资金费率抓取与全部账本的确定性推进。
    pub async fn sync_binance_once(&self) -> Result<KlineTrialPortfolioSummary> {
        let now_ms = Utc::now().timestamp_millis();
        let mut candles_by_key: HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>> = HashMap::new();
        let mut funding_by_symbol: HashMap<String, Vec<HourlyFundingSample>> = HashMap::new();
        let mut live_prices: HashMap<String, Decimal> = HashMap::new();

        for sym in TRIAL_SYMBOLS {
            let (b1, p1) = self
                .feed
                .fetch_recent_closed_candles(ExchangeId::Binance, sym, KlineTimeframe::H1, 320)
                .await?;
            let (b4, p4) = self
                .feed
                .fetch_recent_closed_candles(ExchangeId::Binance, sym, KlineTimeframe::H4, 240)
                .await?;
            let funds = self
                .feed
                .fetch_recent_hourly_funding(ExchangeId::Binance, sym, 48)
                .await
                .unwrap_or_default();
            if let Some(px) = p1.or(p4) {
                live_prices.insert(sym.to_string(), px);
            }
            candles_by_key.insert((sym.to_string(), KlineTimeframe::H1), b1);
            candles_by_key.insert((sym.to_string(), KlineTimeframe::H4), b4);
            funding_by_symbol.insert(sym.to_string(), funds);
        }

        let market_ctx = ForwardTrialMarketContext {
            candles_by_key: &candles_by_key,
            funding_by_symbol: &funding_by_symbol,
            live_prices: &live_prices,
            now_ms,
        };
        let dirty_batch: Vec<KlineTrialLedgerState> = {
            let mut guard = self.ledgers.write();
            let mut p_guard = self.last_persisted_ms.write();
            let mut dirty = Vec::new();
            for ledger in guard.values_mut() {
                let prev_bar = ledger.last_evaluated_bar_close_ms;
                let prev_trades = ledger.trades_count;
                let prev_pos_len = ledger.positions.len();
                let prev_cb = ledger.circuit_broken;
                let prev_enabled = ledger.enabled;
                let prev_funding = ledger.funding_net_usd;
                KlineScreeningEngine::step_forward_trial_on_closed_bar(ledger, &market_ctx);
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
        *self.last_live_prices.write() = live_prices;
        self.last_sync_ms.store(now_ms, Ordering::Relaxed);
        let summary = self.portfolio_summary();
        if !dirty_batch.is_empty() {
            let _ = self.db.upsert_kline_trial_ledgers_batch(&dirty_batch);
            info!(
                total = summary.total_strategies,
                active = summary.active_count,
                open_pos = summary.open_positions_count,
                flushed = dirty_batch.len(),
                "Binance K线模拟试跑批量同步完成"
            );
        }
        Ok(summary)
    }

    /// 运行完整 13 家族 207+ 组 6 关历史回测筛选并持久化结果。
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
            let (b1, f1) = self
                .feed
                .fetch_history_with_cache(venue, sym, KlineTimeframe::H1, days)
                .await?;
            let (b4, _f4) = self
                .feed
                .fetch_history_with_cache(venue, sym, KlineTimeframe::H4, days)
                .await?;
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
        self.ledgers
            .write()
            .insert(ledger.strategy_id.clone(), ledger.clone());
        self.db.upsert_kline_trial_ledger(&ledger)?;
        Ok(ledger)
    }

    /// 启停指定试跑策略，或显式重置 `>= 15%` 回撤熔断锁。
    pub fn toggle_trial(
        &self,
        strategy_id: &str,
        enabled: bool,
        reset_circuit_breaker: bool,
    ) -> Result<KlineTrialLedgerState> {
        let updated = {
            let mut guard = self.ledgers.write();
            let ledger = guard
                .get_mut(strategy_id)
                .ok_or_else(|| anyhow::anyhow!("strategy trial '{}' not found", strategy_id))?;
            if reset_circuit_breaker {
                ledger.circuit_broken = false;
                ledger.circuit_break_reason = None;
                ledger.circuit_broken_at_ms = None;
                ledger.peak_equity_usd = ledger.equity_usd;
                ledger.current_drawdown_pct = Decimal::ZERO;
            }
            if ledger.circuit_broken && enabled {
                anyhow::bail!("策略处于回撤熔断态，请先勾选重置熔断锁");
            }
            ledger.enabled = enabled;
            ledger.clone()
        };
        self.db.upsert_kline_trial_ledger(&updated)?;
        Ok(updated)
    }

    /// 手动立即平掉指定试跑策略的虚拟持仓。
    pub fn close_trial_positions(&self, strategy_id: &str) -> Result<KlineTrialLedgerState> {
        let prices = self.last_live_prices.read().clone();
        let now_ms = Utc::now().timestamp_millis();
        let updated = {
            let mut guard = self.ledgers.write();
            let ledger = guard
                .get_mut(strategy_id)
                .ok_or_else(|| anyhow::anyhow!("strategy trial '{}' not found", strategy_id))?;
            KlineScreeningEngine::force_flatten_trial(ledger, &prices, now_ms, "管理员手动平仓");
            ledger.clone()
        };
        self.db.upsert_kline_trial_ledger(&updated)?;
        Ok(updated)
    }

    /// 列出全部模拟试跑账本（优先 6 关全过 -> 过前 5 关 -> 其他，按 `strategy_id` 稳定排序）。
    pub fn list_ledgers(&self) -> Vec<KlineTrialLedgerState> {
        let mut list: Vec<KlineTrialLedgerState> = self.ledgers.read().values().cloned().collect();
        list.sort_by(|a, b| {
            tier_rank(&a.gate_tier)
                .cmp(&tier_rank(&b.gate_tier))
                .then_with(|| a.strategy_id.cmp(&b.strategy_id))
        });
        list
    }

    /// 计算当前全部模拟试跑账本汇总指标。
    pub fn portfolio_summary(&self) -> KlineTrialPortfolioSummary {
        let guard = self.ledgers.read();
        let mut sum = KlineTrialPortfolioSummary {
            total_strategies: guard.len(),
            last_binance_sync_ms: self.last_sync_ms.load(Ordering::Relaxed),
            ..Default::default()
        };
        for l in guard.values() {
            match l.gate_tier.as_str() {
                "passed_6_gates" => sum.passed_6_count += 1,
                "passed_5_gates" => sum.passed_5_count += 1,
                _ => {}
            }
            if l.enabled && !l.circuit_broken {
                sum.active_count += 1;
            }
            if l.circuit_broken {
                sum.circuit_broken_count += 1;
            }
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

    /// 根据策略 ID 导出 TradingView Pine Script v5 与规则摘要。
    pub fn export_pine_script(&self, strategy_id: &str) -> Option<(String, String, String)> {
        if let Some(l) = self.ledgers.read().get(strategy_id) {
            return Some((
                l.title_zh.clone(),
                l.param_summary_zh.clone(),
                export_pine_script_v5(&l.candidate),
            ));
        }
        if let Some(rep) = self.latest_report.read().as_ref() {
            if let Some(r) = rep.leaderboard.iter().find(|r| r.strategy_id == strategy_id) {
                return Some((
                    r.title_zh.clone(),
                    r.param_summary_zh.clone(),
                    export_pine_script_v5(&r.candidate),
                ));
            }
        }
        let grid = generate_full_candidate_grid();
        let cand = grid.into_iter().find(|c| c.strategy_id == strategy_id)?;
        Some((
            cand.title_zh.clone(),
            cand.param_summary_zh(),
            export_pine_script_v5(&cand),
        ))
    }
}

fn tier_rank(tier: &str) -> u8 {
    match tier {
        "passed_6_gates" => 0,
        "passed_5_gates" => 1,
        _ => 2,
    }
}
