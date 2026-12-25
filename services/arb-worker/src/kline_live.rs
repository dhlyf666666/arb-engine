//! 冷平面 K 线闭环实盘执行守护协程（`arb-worker` 专属）：
//! 仅消费携带服务端常量时间 HMAC 签封 `KlineLiveAdmissionSeal` 的活跃 `canary_live` / `production_live` 租约，
//! 严格遵循全风控合规契约（零短路后门）：
//! 1. 常量时间 `seal.verify_hmac_sha256` 全字段验签（`cluster_secret` 缺失、签名伪造、过期、跨所/跨币对、超 `max_notional_usd` 一律 Fail-Closed）；
//! 2. 资金费率类策略严格读取**目标执行交易所 `venue` 自身**的真实资金费率（严禁借用 Binance 驱动其他交易所），缺失或陈旧时 Fail-Closed；
//! 3. 强制核验目标盘口 `5,000ms` 因果新鲜度与 `book.quote_executable_base` 多档 L2 / 保守 BBO 深度冲击并纳入净边际准入；
//! 4. 强制从 `InstrumentCatalog` 查询权威 `InstrumentSpec`（缺失时 Fail-Closed），使用 `spec.floor_base_qty`、`spec.round_price_to_tick` 并校验 `min_qty` 与 `min_notional_usd`，随后统一经由 `prepare_and_admit_live_entry`（含经验成本表）与 `RiskEngine` 原子在途敞口预扣派发！

use std::collections::HashMap;
use std::time::Duration;

use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};
use uuid::Uuid;

use arb_strategy::screening_lab::{
    HourlyFundingSample, KlineScreeningEngine, KlineStrategyCandidate, KlineTimeframe,
    LabStrategyFamily, OhlcvCandle,
};
use arb_types::{
    AlgorithmId, ArbitrageOpportunity, ExchangeId, ExitPlan, InstrumentType,
    KlineLiveAdmissionSeal, OpportunityIntentKind, PlannedLeg, PositionLifecycle, RoundTripCost,
    Side, StrategyAssignmentLease, StrategyKind, KLINE_OMS_ROUTE_PREFIX,
};

use crate::node::WorkerExecutionNode;

const KLINE_POLL_INTERVAL_SECS: u64 = 5;
const HTTP_CONNECT_TIMEOUT_SECS: u64 = 5;
const HTTP_REQUEST_TIMEOUT_SECS: u64 = 10;
const MAX_LIVE_BAR_SIGNAL_DELAY_MS: i64 = 180_000;
/// K 线转实盘目标盘口因果新鲜度硬上限（`5,000ms`）。
pub const KLINE_MAX_BOOK_STALENESS_MS: i64 = 5_000;
/// 实时 `MarketStore` 资金费率快照最大允许陈旧度（15 分钟）。
const MAX_STORE_FUNDING_STALENESS_MS: i64 = 900_000;
const BAR_FETCH_LIMIT: usize = 320;
const DEFAULT_KLINE_MAX_HOLD_MS: i64 = 14 * 86_400_000;
const DEFAULT_KLINE_ROUND_TRIP_FEE_BPS: Decimal = dec!(10.0);
const DEFAULT_KLINE_EXIT_COLLAR_BPS: Decimal = dec!(35.0);

struct CachedBars {
    next_fetch_after_ms: i64,
    bars: Vec<OhlcvCandle>,
}

/// 启动 `arb-worker` 冷平面 K 线实盘租约调度循环（零热路径锁争用，零控制面下单）。
pub fn spawn_kline_live_runner(
    node: WorkerExecutionNode,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let Ok(client) = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(HTTP_CONNECT_TIMEOUT_SECS))
            .timeout(Duration::from_secs(HTTP_REQUEST_TIMEOUT_SECS))
            .build()
        else {
            warn!("kline_live_runner failed to build bounded HTTP client");
            return;
        };
        let mut bar_cache: HashMap<(ExchangeId, String, KlineTimeframe), CachedBars> =
            HashMap::new();
        let mut interval = tokio::time::interval(Duration::from_secs(KLINE_POLL_INTERVAL_SECS));
        interval.tick().await;
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = interval.tick() => {
                    step_all_kline_live_leases(&node, &client, &mut bar_cache).await;
                }
            }
        }
    })
}

async fn step_all_kline_live_leases(
    node: &WorkerExecutionNode,
    client: &reqwest::Client,
    bar_cache: &mut HashMap<(ExchangeId, String, KlineTimeframe), CachedBars>,
) {
    let Some(leases_arc) = node.leased_instances_snapshot() else {
        return;
    };
    let mut live_kline_leases: Vec<StrategyAssignmentLease> = leases_arc
        .iter()
        .filter(|l| {
            l.enabled
                && matches!(l.stage_key.as_str(), "canary_live" | "production_live")
                && l.kline_live_seal.is_some()
        })
        .cloned()
        .collect();
    if live_kline_leases.is_empty() {
        return;
    }
    // 将当前已有持仓的 K 线租约排在空仓租约之前先评估，确保同根 Bar 上先平仓释放槽位、兄弟策略可随即接力。
    live_kline_leases.sort_by_key(|l| {
        let Some(ref seal) = l.kline_live_seal else {
            return 1u8;
        };
        if current_open_direction(node, &l.instance_id, seal.venue, &seal.symbol) != 0 {
            0u8
        } else {
            1u8
        }
    });
    let now_ms = Utc::now().timestamp_millis();
    for lease in live_kline_leases {
        let Some(ref seal) = lease.kline_live_seal else {
            continue;
        };
        if let Err(err) =
            step_single_kline_live_lease(node, client, &lease, seal, bar_cache, now_ms).await
        {
            warn!(
                instance = %lease.instance_id,
                symbol = %seal.symbol,
                venue = %seal.venue.as_str(),
                error = %err,
                "K线实盘租约本轮评估拒绝（Fail-Closed）"
            );
        }
    }
}

async fn step_single_kline_live_lease(
    node: &WorkerExecutionNode,
    client: &reqwest::Client,
    lease: &StrategyAssignmentLease,
    seal: &KlineLiveAdmissionSeal,
    bar_cache: &mut HashMap<(ExchangeId, String, KlineTimeframe), CachedBars>,
    now_ms: i64,
) -> anyhow::Result<()> {
    // 前置封条密码学初审：阻断伪造/过期/无集群密钥租约触发任何外部交易所 HTTP 拉取
    let prelim_notional = prelim_check_notional(lease, seal);
    seal.verify_hmac_sha256(
        &lease.instance_id,
        &node.cluster_secret(),
        seal.venue,
        &seal.symbol,
        prelim_notional,
        now_ms,
    )
    .map_err(|e| anyhow::anyhow!(e))?;

    let cand: KlineStrategyCandidate = serde_json::from_str(&seal.candidate_json)?;
    if cand.compute_params_sha256() != seal.kline_params_sha256 {
        anyhow::bail!("kline_params_sha256 mismatch");
    }
    let bars =
        fetch_closed_bars_cached(node, client, seal.venue, &seal.symbol, cand.timeframe, bar_cache, now_ms)
            .await?;
    let htf_4h = if cand.family == LabStrategyFamily::MtfResonance4h1h {
        Some(
            fetch_closed_bars_cached(
                node,
                client,
                seal.venue,
                &seal.symbol,
                KlineTimeframe::H4,
                bar_cache,
                now_ms,
            )
            .await?,
        )
    } else {
        None
    };

    let _dispatched = evaluate_kline_live_lease_with_bars(
        node,
        Some(client),
        lease,
        seal,
        &bars,
        htf_4h.as_deref(),
        now_ms,
    )
    .await?;
    Ok(())
}

fn prelim_check_notional(
    lease: &StrategyAssignmentLease,
    seal: &KlineLiveAdmissionSeal,
) -> Decimal {
    let cap = if lease.stage_key == "canary_live" {
        seal.max_notional_usd.min(dec!(250))
    } else {
        seal.max_notional_usd
    };
    if lease.order_notional_usd > Decimal::ZERO {
        lease.order_notional_usd.min(cap)
    } else {
        cap
    }
}

/// 在给定已闭合 K 线序列上执行单笔 K 线转实盘租约的完整评估、风控准入与执行派发（供生产调度器与离线确定性对抗单测同源调用）。
///
/// 返回 `Ok(true)` 表示已通过全部封条、资金费率隔离、5s 盘口新鲜度、权威 `InstrumentSpec`、L2 深度冲击、经验成本表与 `RiskEngine` 门禁并成功派发执行。
pub async fn evaluate_kline_live_lease_with_bars(
    node: &WorkerExecutionNode,
    client: Option<&reqwest::Client>,
    lease: &StrategyAssignmentLease,
    seal: &KlineLiveAdmissionSeal,
    bars: &[OhlcvCandle],
    htf_4h: Option<&[OhlcvCandle]>,
    now_ms: i64,
) -> anyhow::Result<bool> {
    if !lease.enabled {
        anyhow::bail!("kline live lease '{}' is disabled", lease.instance_id);
    }
    if !matches!(lease.stage_key.as_str(), "canary_live" | "production_live") {
        anyhow::bail!(
            "kline live lease '{}' stage '{}' is not permitted for live orders",
            lease.instance_id,
            lease.stage_key
        );
    }

    let prelim_notional = prelim_check_notional(lease, seal);
    let cluster_secret = node.cluster_secret();
    seal.verify_hmac_sha256(
        &lease.instance_id,
        &cluster_secret,
        seal.venue,
        &seal.symbol,
        prelim_notional,
        now_ms,
    )
    .map_err(|e| anyhow::anyhow!(e))?;

    if seal.kline_code_sha256 != arb_strategy::screening_lab::kline_screening_code_fingerprint() {
        anyhow::bail!("kline_code_sha256 fingerprint mismatch");
    }
    let cand: KlineStrategyCandidate = serde_json::from_str(&seal.candidate_json)?;
    if cand.compute_params_sha256() != seal.kline_params_sha256 {
        anyhow::bail!("kline_params_sha256 mismatch");
    }

    let Some(last_bar) = bars.last() else {
        return Ok(false);
    };
    let cursor_key = format!(
        "{}:{}:{}:{}",
        lease.instance_id,
        seal.venue.as_str(),
        seal.symbol,
        seal.timeframe
    );
    let prev_cursor = node
        .exec_wal
        .load_kline_bar_cursor(&cursor_key)
        .unwrap_or(0)
        .max(seal.anchor_bar_close_ms);
    if last_bar.close_ts_ms <= prev_cursor {
        return Ok(false);
    }

    // 审计项 1.3.1：严格读取目标执行交易所 `seal.venue` 自身的真实资金费率，绝不拉取 Binance 驱动其他交易所！
    let funding = if family_requires_funding(cand.family) {
        resolve_target_venue_funding_samples(
            node,
            client,
            seal.venue,
            &seal.symbol,
            bars,
            now_ms,
        )
        .await?
    } else {
        Vec::new()
    };

    let pos_dir = current_open_direction(node, &lease.instance_id, seal.venue, &seal.symbol);
    let (bar_close_ms, _close_px, _summary, Some(decision)) =
        KlineScreeningEngine::evaluate_latest_single_signal(
            &cand,
            bars,
            &funding,
            htf_4h,
            pos_dir,
        )
    else {
        return Ok(false);
    };
    if bar_close_ms <= prev_cursor {
        return Ok(false);
    }

    let needs_exit = pos_dir != 0
        && (decision.force_exit || (decision.entry_dir != 0 && decision.entry_dir != pos_dir));
    if needs_exit {
        let remaining = node
            .close_kline_live_directional_position(&lease.instance_id, seal.venue, &seal.symbol)
            .await;
        node.sync_release_settled_perp_slots();
        if remaining > 0
            || current_open_direction(node, &lease.instance_id, seal.venue, &seal.symbol) != 0
        {
            anyhow::bail!(
                "K线实盘信号平仓尚未完全清零 (remaining={remaining})，保留游标以便下轮重试 reduceOnly 平仓"
            );
        }
    }

    let flat_now = current_open_direction(node, &lease.instance_id, seal.venue, &seal.symbol) == 0;
    if !flat_now || decision.entry_dir == 0 || lease.pause_new_orders {
        node.exec_wal.save_kline_bar_cursor(&cursor_key, bar_close_ms)?;
        return Ok(false);
    }
    let claimed_acc_pre = lookup_lease_account_for_venue(lease, seal.venue, &seal.symbol);
    if let Some(holder) = node.check_shared_perp_slot_busy(
        &lease.instance_id,
        claimed_acc_pre.as_deref(),
        seal.venue,
        &seal.symbol,
    ) {
        node.record_instance_gate_notice(
            &lease.instance_id,
            "shared_symbol_busy",
            format!(
                "同账户 {} {} 当前由策略 {} 持仓/在途占用，本根 K 线信号礼让跳过",
                seal.venue, seal.symbol, holder
            ),
            now_ms,
        );
        node.exec_wal.save_kline_bar_cursor(&cursor_key, bar_close_ms)?;
        return Ok(false);
    }
    if now_ms.saturating_sub(bar_close_ms) > MAX_LIVE_BAR_SIGNAL_DELAY_MS {
        node.exec_wal.save_kline_bar_cursor(&cursor_key, bar_close_ms)?;
        info!(
            instance = %lease.instance_id,
            bar_close_ms,
            delay_ms = now_ms.saturating_sub(bar_close_ms),
            "K线闭合信号已超过 180s 时效窗口，放弃追单"
        );
        return Ok(false);
    }

    // 审计项 1.3.2：强制校验目标盘口 5,000ms 因果新鲜度（缺失、陈旧 > 5,000ms 或未来时间戳一律 Fail-Closed）
    let book = node
        .store
        .get_book(seal.venue, &seal.symbol, InstrumentType::Perp)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "target orderbook missing for {} {} Perp (Fail-Closed)",
                seal.venue,
                seal.symbol
            )
        })?;
    if book.timestamp_ms > now_ms {
        anyhow::bail!(
            "target orderbook timestamp {} violates causality (> now_ms={})",
            book.timestamp_ms,
            now_ms
        );
    }
    let book_age_ms = now_ms.saturating_sub(book.timestamp_ms);
    if book_age_ms > KLINE_MAX_BOOK_STALENESS_MS {
        anyhow::bail!(
            "target orderbook stale: age={}ms > {}ms limit (Fail-Closed)",
            book_age_ms,
            KLINE_MAX_BOOK_STALENESS_MS
        );
    }
    let fx = node
        .store
        .try_venue_quote_to_usdt_rate_at(seal.venue, &seal.symbol, InstrumentType::Perp, now_ms)
        .filter(|r| *r > Decimal::ZERO)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "missing fresh quote-to-USD FX rate for {} {} (Fail-Closed)",
                seal.venue,
                seal.symbol
            )
        })?;

    let (Some(bid), Some(ask)) = (book.best_bid(), book.best_ask()) else {
        anyhow::bail!("target orderbook has empty BBO levels (Fail-Closed)");
    };
    if bid.price <= Decimal::ZERO || ask.price < bid.price {
        anyhow::bail!("target orderbook has crossed or non-positive BBO (Fail-Closed)");
    }

    // 审计项 1.3.3：强制从 InstrumentCatalog 查询权威 InstrumentSpec（缺失时 Fail-Closed，严禁硬编码 .round_dp(6)）
    let spec = node
        .catalog
        .get(seal.venue, &seal.symbol, InstrumentType::Perp)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "missing authoritative InstrumentSpec in InstrumentCatalog for ({}, {}, Perp)",
                seal.venue,
                seal.symbol
            )
        })?;

    let side = if decision.entry_dir > 0 {
        Side::Buy
    } else {
        Side::Sell
    };
    let raw_ref_px = match side {
        Side::Buy => ask.price,
        Side::Sell => bid.price,
    };
    let aligned_ref_px = spec.round_price_to_tick(raw_ref_px, side == Side::Buy);
    if aligned_ref_px <= Decimal::ZERO {
        anyhow::bail!("aligned reference price <= 0");
    }

    let stage_cap = if lease.stage_key == "canary_live" {
        seal.max_notional_usd.min(dec!(250))
    } else {
        seal.max_notional_usd
    };
    let base_usd = if lease.order_notional_usd > Decimal::ZERO {
        lease.order_notional_usd.min(stage_cap)
    } else {
        stage_cap
    };
    let lev_frac = decision.leverage_frac.clamp(dec!(0.05), Decimal::ONE);
    let target_usd = (base_usd * lev_frac).round_dp(2);
    if target_usd <= Decimal::ZERO {
        anyhow::bail!("computed target_usd <= 0");
    }

    let raw_base_qty = target_usd / (aligned_ref_px * fx);
    let qty = spec.floor_base_qty(raw_base_qty);
    let min_base_qty = spec.effective_min_base_qty();
    if qty <= Decimal::ZERO || qty < min_base_qty {
        anyhow::bail!(
            "floored base qty {} below authoritative min_qty {} for {} {}",
            qty,
            min_base_qty,
            seal.venue,
            seal.symbol
        );
    }

    // 强制调用 book.quote_executable_base 核算多档 L2 / 保守 BBO 真实深度冲击滑点
    let (vwap, entry_impact_bps) = book
        .quote_executable_base(
            side,
            qty,
            arb_types::DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
        )
        .ok_or_else(|| {
            anyhow::anyhow!(
                "insufficient L2/BBO executable depth for {} {} qty={} (Fail-Closed)",
                seal.venue,
                seal.symbol,
                qty
            )
        })?;
    let exit_impact_bps = book
        .quote_executable_base(
            side.opposite(),
            qty,
            arb_types::DEFAULT_MAX_BBO_TOP1_PARTICIPATION,
        )
        .map(|(_, imp)| imp)
        .unwrap_or(entry_impact_bps);

    let aligned_limit_px = spec.round_price_to_tick(vwap.worst_price, side == Side::Buy);
    let actual_notional_usd = (qty * vwap.avg_price * fx).round_dp(2);
    let eff_min_notional = if seal.venue == ExchangeId::Hyperliquid {
        spec.min_notional_usd.max(dec!(10.5))
    } else {
        spec.min_notional_usd
    };
    if actual_notional_usd < eff_min_notional {
        anyhow::bail!(
            "aligned order notional ${} below authoritative min_notional_usd ${}",
            actual_notional_usd,
            eff_min_notional
        );
    }
    if actual_notional_usd > stage_cap {
        anyhow::bail!(
            "aligned order notional ${} exceeds stage/seal cap ${}",
            actual_notional_usd,
            stage_cap
        );
    }

    // 使用步长对齐后的真实下单名义金额执行最终常量时间全字段 HMAC-SHA256 验签
    seal.verify_hmac_sha256(
        &lease.instance_id,
        &cluster_secret,
        seal.venue,
        &seal.symbol,
        actual_notional_usd,
        now_ms,
    )
    .map_err(|e| anyhow::anyhow!(e))?;

    // 核算包含真实 L2 冲击滑点、子账户真实手续费率及半点差的往返摩擦，并校验样本外期望净边际准入
    let claimed_acc = lookup_lease_account_for_venue(lease, seal.venue, &seal.symbol);
    let taker_fee_bps = node
        .effective_leg_fee_bps(
            claimed_acc.as_deref(),
            seal.venue,
            &seal.symbol,
            InstrumentType::Perp,
            false,
        )
        .max(Decimal::ZERO);
    let half_spread_bps = book
        .spread_bps()
        .filter(|s| *s > Decimal::ZERO)
        .map(|s| s * dec!(0.5))
        .unwrap_or(Decimal::ZERO);
    let cost_breakdown = RoundTripCost {
        entry_vwap_impact_bps: entry_impact_bps.round_dp(4),
        exit_vwap_impact_bps: exit_impact_bps.round_dp(4),
        entry_fee_bps: taker_fee_bps.round_dp(4),
        exit_fee_bps: taker_fee_bps.round_dp(4),
        spread_crossing_bps: half_spread_bps.round_dp(4),
        ..Default::default()
    };
    let total_cost_bps = cost_breakdown
        .total_bps()
        .max(DEFAULT_KLINE_ROUND_TRIP_FEE_BPS)
        .round_dp(4);
    let expected_gross_bps = compute_seal_expected_gross_bps(seal, aligned_ref_px, &decision);
    let net_edge_bps = (expected_gross_bps - total_cost_bps).round_dp(4);
    let min_req_bps = lease.min_net_spread_bps.max(Decimal::ZERO);
    if net_edge_bps <= Decimal::ZERO || net_edge_bps < min_req_bps {
        anyhow::bail!(
            "net edge {} bps after L2 slippage & fees ({} bps) below required floor {} bps (Fail-Closed)",
            net_edge_bps,
            total_cost_bps,
            min_req_bps
        );
    }

    let exit_plan = build_kline_exit_plan(decision.entry_dir, aligned_ref_px, total_cost_bps, &decision);
    let opp_id = deterministic_kline_opp_id(&lease.instance_id, &seal.symbol, bar_close_ms);
    let opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: opp_id,
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::from_archetype_key(&lease.archetype_key)
            .unwrap_or(AlgorithmId::QuantMtfTrendTrailing),
        route_key: format!(
            "{KLINE_OMS_ROUTE_PREFIX}{}:{}:{}:{}",
            lease.instance_id,
            seal.venue.as_str(),
            seal.timeframe,
            seal.symbol
        ),
        summary: format!(
            "[K线实盘·{}] {} {} @ {} ({})",
            seal.family_key,
            if decision.entry_dir > 0 { "开多" } else { "开空" },
            seal.symbol,
            aligned_limit_px,
            decision.indicator_summary
        ),
        raw_spread_bps: expected_gross_bps,
        estimated_cost_bps: total_cost_bps,
        factor_score_bps: net_edge_bps,
        notional_usd: actual_notional_usd,
        edge_estimate: None,
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: seal.venue,
            symbol: seal.symbol.clone(),
            instrument: InstrumentType::Perp,
            side,
            expected_price: aligned_limit_px,
            quantity: qty,
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan: Some(exit_plan),
        cost_breakdown: Some(cost_breakdown),
        cost_estimate: None,
    };

    // 仅在准入与 RiskEngine 预扣接纳并完成派发后才推进闭合 Bar 游标；但为防止崩溃重复触发同一 Bar，先由幂等 client_order_id 保护并在成功派发时持久化游标。
    let accepted = node.dispatch_kline_live_entry_opportunity(opp).await;
    if !accepted {
        anyhow::bail!("kline live opportunity rejected by admission or RiskEngine pre-trade gate");
    }
    node.exec_wal.save_kline_bar_cursor(&cursor_key, bar_close_ms)?;
    Ok(true)
}

fn family_requires_funding(family: LabStrategyFamily) -> bool {
    matches!(
        family,
        LabStrategyFamily::FundingMomentum
            | LabStrategyFamily::FundingExtremeRevert
            | LabStrategyFamily::FundingCarryTrend
    )
}

fn lookup_lease_account_for_venue(
    lease: &StrategyAssignmentLease,
    venue: ExchangeId,
    symbol: &str,
) -> Option<String> {
    let exact = format!("{}:{}", venue.as_str(), symbol);
    let wildcard = format!("{}:*", venue.as_str());
    lease
        .claimed_accounts
        .get(&exact)
        .or_else(|| lease.claimed_accounts.get(&wildcard))
        .cloned()
}

fn compute_seal_expected_gross_bps(
    seal: &KlineLiveAdmissionSeal,
    ref_px: Decimal,
    decision: &arb_strategy::screening_lab::BarSignalDecision,
) -> Decimal {
    if seal.oos_trades > 0 && seal.oos_net_return_pct > Decimal::ZERO {
        let oos_avg_net_bps =
            (seal.oos_net_return_pct * dec!(100)) / Decimal::from(seal.oos_trades);
        return (oos_avg_net_bps + DEFAULT_KLINE_ROUND_TRIP_FEE_BPS).round_dp(4);
    }
    if let Some(tp) = decision.take_profit_price.filter(|p| *p > Decimal::ZERO) {
        if ref_px > Decimal::ZERO {
            let tp_bps = ((tp - ref_px).abs() / ref_px * dec!(10_000)).round_dp(4);
            return (tp_bps * dec!(0.35)).round_dp(4);
        }
    }
    // 趋势/突破类策略无固定止盈目标且无历史 OOS 报告时，按当前 ATR 波动空间估算保守期望毛边际
    if decision.atr_val > Decimal::ZERO && ref_px > Decimal::ZERO {
        return ((decision.atr_val / ref_px) * dec!(10_000)).round_dp(4);
    }
    if let Some(sl) = decision.stop_price.filter(|p| *p > Decimal::ZERO) {
        if ref_px > Decimal::ZERO {
            let sl_bps = ((sl - ref_px).abs() / ref_px * dec!(10_000)).round_dp(4);
            return (sl_bps * dec!(0.5)).round_dp(4);
        }
    }
    Decimal::ZERO
}

/// 严格按**目标执行交易所 `venue` 自身**读取历史与实时资金费率样本：
/// - 绝不跨所回退或借用 Binance 资金费率驱动其他交易所信号；
/// - 校验时间戳因果性与新鲜度，目标所缺失或陈旧时一律返回 `Err` 触发 Fail-Closed！
pub async fn resolve_target_venue_funding_samples(
    node: &WorkerExecutionNode,
    client: Option<&reqwest::Client>,
    venue: ExchangeId,
    symbol: &str,
    bars: &[OhlcvCandle],
    now_ms: i64,
) -> anyhow::Result<Vec<HourlyFundingSample>> {
    let interval_hours = node
        .catalog
        .get(venue, symbol, InstrumentType::Perp)
        .map(|s| s.funding_interval_hours)
        .filter(|h| *h > 0)
        .unwrap_or_else(|| {
            let h = node.store.funding_interval_hours(venue, symbol);
            if h > 0 {
                h
            } else if venue == ExchangeId::Hyperliquid {
                1
            } else {
                8
            }
        });
    let max_rest_sample_age_ms =
        (i64::from(interval_hours) * 3_600_000).saturating_add(MAX_STORE_FUNDING_STALENESS_MS);

    let mut samples = Vec::new();
    if let Some(http) = client {
        if let Ok(fetched) =
            fetch_venue_native_funding_history(node, http, venue, symbol, interval_hours, now_ms)
                .await
        {
            samples = fetched;
        }
    }

    // 融合目标交易所 `venue` 自身在本地 `MarketStore` 中的新鲜实时资金费率（严格匹配同一 `venue`！）
    if let Some(live_tick) = node.store.get_funding(venue, symbol) {
        if live_tick.exchange == venue
            && live_tick.timestamp_ms <= now_ms
            && now_ms.saturating_sub(live_tick.timestamp_ms) <= MAX_STORE_FUNDING_STALENESS_MS
        {
            let hourly = live_tick.funding_rate / Decimal::from(interval_hours.max(1));
            if samples.is_empty() {
                // 离线单测或仅通过原生 WS 持续水合目标所自身资金费率时，对齐闭合 Bar 序列时间戳窗口
                for b in bars {
                    if b.close_ts_ms <= now_ms {
                        samples.push(HourlyFundingSample {
                            timestamp_ms: b.open_ts_ms,
                            hourly_rate: hourly,
                        });
                    }
                }
            }
            samples.push(HourlyFundingSample {
                timestamp_ms: live_tick.timestamp_ms,
                hourly_rate: hourly,
            });
        }
    }

    samples.retain(|s| s.timestamp_ms > 0 && s.timestamp_ms <= now_ms);
    samples.sort_by_key(|s| s.timestamp_ms);
    samples.dedup_by_key(|s| s.timestamp_ms);

    let Some(latest) = samples.last() else {
        anyhow::bail!(
            "missing funding rate samples for target venue '{}' symbol '{}' (cross-venue Binance fallback is strictly forbidden; Fail-Closed)",
            venue,
            symbol
        );
    };
    if now_ms.saturating_sub(latest.timestamp_ms) > max_rest_sample_age_ms {
        anyhow::bail!(
            "stale funding rate on target venue '{}' symbol '{}': latest_ts={} age={}ms > {}ms (Fail-Closed)",
            venue,
            symbol,
            latest.timestamp_ms,
            now_ms.saturating_sub(latest.timestamp_ms),
            max_rest_sample_age_ms
        );
    }
    Ok(samples)
}

async fn fetch_venue_native_funding_history(
    node: &WorkerExecutionNode,
    client: &reqwest::Client,
    venue: ExchangeId,
    symbol: &str,
    interval_hours: u32,
    now_ms: i64,
) -> anyhow::Result<Vec<HourlyFundingSample>> {
    let cfg = node.config_mgr.get_arc();
    let divisor = Decimal::from(interval_hours.max(1));
    match venue {
        ExchangeId::Binance => {
            let base = cfg.exchanges.binance.perp_rest_url.trim_end_matches('/');
            let raw_sym = symbol.replace('/', "");
            let url = format!("{base}/fapi/v1/fundingRate?symbol={raw_sym}&limit=100");
            let rows: Vec<Value> = client
                .get(&url)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            Ok(rows
                .into_iter()
                .filter_map(|r| {
                    let ts = r["fundingTime"].as_i64()?;
                    let rate: Decimal = r["fundingRate"].as_str()?.parse().ok()?;
                    Some(HourlyFundingSample {
                        timestamp_ms: ts,
                        hourly_rate: rate / divisor,
                    })
                })
                .collect())
        }
        ExchangeId::Okx => {
            let base = cfg.exchanges.okx.perp_rest_url.trim_end_matches('/');
            let inst_id = format!("{}-SWAP", symbol.replace('/', "-"));
            let url = format!(
                "{base}/api/v5/public/funding-rate-history?instId={inst_id}&limit=100"
            );
            let body: Value = client
                .get(&url)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let arr = body["data"]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("OKX funding history missing data array"))?;
            Ok(arr
                .iter()
                .filter_map(|r| {
                    let ts: i64 = r["fundingTime"].as_str()?.parse().ok()?;
                    let rate: Decimal = r["realizedRate"]
                        .as_str()
                        .or_else(|| r["fundingRate"].as_str())?
                        .parse()
                        .ok()?;
                    Some(HourlyFundingSample {
                        timestamp_ms: ts,
                        hourly_rate: rate / divisor,
                    })
                })
                .collect())
        }
        ExchangeId::Bybit => {
            let base = cfg.exchanges.bybit.perp_rest_url.trim_end_matches('/');
            let raw_sym = symbol.replace('/', "");
            let url = format!(
                "{base}/v5/market/funding/history?category=linear&symbol={raw_sym}&limit=100"
            );
            let body: Value = client
                .get(&url)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let arr = body["result"]["list"]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("Bybit funding history missing result.list"))?;
            Ok(arr
                .iter()
                .filter_map(|r| {
                    let ts: i64 = r["fundingRateTimestamp"].as_str()?.parse().ok()?;
                    let rate: Decimal = r["fundingRate"].as_str()?.parse().ok()?;
                    Some(HourlyFundingSample {
                        timestamp_ms: ts,
                        hourly_rate: rate / divisor,
                    })
                })
                .collect())
        }
        ExchangeId::Hyperliquid => {
            let base = cfg.exchanges.hyperliquid.perp_rest_url.trim_end_matches('/');
            let coin = symbol.split('/').next().unwrap_or(symbol);
            let start_ms = now_ms.saturating_sub(120 * 3_600_000);
            let payload = serde_json::json!({
                "type": "fundingHistory",
                "coin": coin,
                "startTime": start_ms,
                "endTime": now_ms,
            });
            let rows: Vec<Value> = client
                .post(format!("{base}/info"))
                .json(&payload)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            Ok(rows
                .into_iter()
                .filter_map(|r| {
                    let ts = r["time"].as_i64()?;
                    let rate: Decimal = r["fundingRate"].as_str()?.parse().ok()?;
                    // Hyperliquid 原生每 1 小时结算一次资金费率
                    Some(HourlyFundingSample {
                        timestamp_ms: ts,
                        hourly_rate: rate,
                    })
                })
                .collect())
        }
        other => anyhow::bail!(
            "venue '{other}' has no verified public funding history endpoint; refusing cross-venue fallback"
        ),
    }
}

fn current_open_direction(
    node: &WorkerExecutionNode,
    instance_id: &str,
    venue: ExchangeId,
    symbol: &str,
) -> i8 {
    for pos in node.position_mgr.all_directional_positions() {
        if pos.opening_strategy_id.as_deref() == Some(instance_id)
            && pos.exchange == venue
            && pos.symbol.eq_ignore_ascii_case(symbol)
        {
            return match pos.side {
                Side::Buy => 1,
                Side::Sell => -1,
            };
        }
    }
    0
}

fn build_kline_exit_plan(
    entry_dir: i8,
    ref_px: Decimal,
    round_trip_fee_bps: Decimal,
    decision: &arb_strategy::screening_lab::BarSignalDecision,
) -> ExitPlan {
    let sl_bps = decision
        .stop_price
        .filter(|p| *p > Decimal::ZERO)
        .map(|sl| {
            let raw = if entry_dir > 0 {
                (sl - ref_px) / ref_px * dec!(10_000)
            } else {
                (ref_px - sl) / ref_px * dec!(10_000)
            };
            raw.clamp(dec!(-1500.0), dec!(-15.0)).round_dp(2)
        })
        .unwrap_or(dec!(-250.0));
    let tp_bps = decision
        .take_profit_price
        .filter(|p| *p > Decimal::ZERO)
        .map(|tp| {
            let raw = if entry_dir > 0 {
                (tp - ref_px) / ref_px * dec!(10_000)
            } else {
                (ref_px - tp) / ref_px * dec!(10_000)
            };
            raw.clamp(dec!(20.0), dec!(5000.0)).round_dp(2)
        });
    let trail_retrace_bps = decision
        .trailing_atr_mult
        .filter(|m| *m > Decimal::ZERO && decision.atr_val > Decimal::ZERO)
        .map(|mult| {
            ((mult * decision.atr_val / ref_px) * dec!(10_000))
                .clamp(dec!(20.0), dec!(1200.0))
                .round_dp(2)
        });
    let trail_act_bps = trail_retrace_bps.map(|r| (r * dec!(1.2)).round_dp(2));

    ExitPlan {
        lifecycle: PositionLifecycle::Directional,
        max_hold_ms: DEFAULT_KLINE_MAX_HOLD_MS,
        net_take_profit_bps: tp_bps,
        net_stop_loss_bps: Some(sl_bps),
        target_exit_basis_bps: None,
        max_adverse_basis_widening_bps: None,
        trailing_activation_net_bps: trail_act_bps,
        trailing_retrace_bps: trail_retrace_bps,
        round_trip_fee_bps: round_trip_fee_bps.max(DEFAULT_KLINE_ROUND_TRIP_FEE_BPS),
        normal_exit_collar_bps: DEFAULT_KLINE_EXIT_COLLAR_BPS,
    }
}

fn deterministic_kline_opp_id(instance_id: &str, symbol: &str, bar_close_ms: i64) -> Uuid {
    let mut hasher = Sha256::new();
    hasher.update(b"arb_kline_oms_opp_v1:");
    hasher.update(instance_id.as_bytes());
    hasher.update(b":");
    hasher.update(symbol.as_bytes());
    hasher.update(b":");
    hasher.update(bar_close_ms.to_le_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(bytes)
}

async fn fetch_closed_bars_cached(
    node: &WorkerExecutionNode,
    client: &reqwest::Client,
    venue: ExchangeId,
    symbol: &str,
    tf: KlineTimeframe,
    cache: &mut HashMap<(ExchangeId, String, KlineTimeframe), CachedBars>,
    now_ms: i64,
) -> anyhow::Result<Vec<OhlcvCandle>> {
    let key = (venue, symbol.to_string(), tf);
    if let Some(hit) = cache.get(&key) {
        if now_ms < hit.next_fetch_after_ms && !hit.bars.is_empty() {
            return Ok(hit.bars.clone());
        }
    }
    let cfg = node.config_mgr.get_arc();
    let bars = match venue {
        ExchangeId::Binance => {
            fetch_binance_bars(
                client,
                cfg.exchanges.binance.perp_rest_url.trim_end_matches('/'),
                symbol,
                tf,
                now_ms,
            )
            .await?
        }
        ExchangeId::Okx => {
            fetch_okx_bars(
                client,
                cfg.exchanges.okx.perp_rest_url.trim_end_matches('/'),
                symbol,
                tf,
                now_ms,
            )
            .await?
        }
        ExchangeId::Bybit => {
            fetch_bybit_bars(
                client,
                cfg.exchanges.bybit.perp_rest_url.trim_end_matches('/'),
                symbol,
                tf,
                now_ms,
            )
            .await?
        }
        ExchangeId::Hyperliquid => {
            fetch_hyperliquid_bars(
                client,
                cfg.exchanges.hyperliquid.perp_rest_url.trim_end_matches('/'),
                symbol,
                tf,
                now_ms,
            )
            .await?
        }
        other => anyhow::bail!("venue '{other}' does not support live Kline bar feed"),
    };
    let tf_ms = tf.duration_ms();
    let next_boundary = ((now_ms / tf_ms) + 1) * tf_ms + 1_500;
    cache.insert(
        key,
        CachedBars {
            next_fetch_after_ms: next_boundary,
            bars: bars.clone(),
        },
    );
    Ok(bars)
}

async fn fetch_binance_bars(
    client: &reqwest::Client,
    base_url: &str,
    symbol: &str,
    tf: KlineTimeframe,
    now_ms: i64,
) -> anyhow::Result<Vec<OhlcvCandle>> {
    let raw_sym = symbol.replace('/', "");
    let url = format!(
        "{base_url}/fapi/v1/klines?symbol={raw_sym}&interval={}&limit={BAR_FETCH_LIMIT}",
        tf.as_str()
    );
    let rows: Vec<Vec<Value>> = client
        .get(&url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        if r.len() < 8 {
            continue;
        }
        let open_ts_ms = r[0].as_i64().unwrap_or(0);
        let close_ts_ms = r[6].as_i64().unwrap_or(open_ts_ms + tf.duration_ms() - 1);
        if close_ts_ms >= now_ms {
            continue;
        }
        let parse_d = |v: &Value| {
            v.as_str()
                .and_then(|s| s.parse::<Decimal>().ok())
                .unwrap_or(Decimal::ZERO)
        };
        let close = parse_d(&r[4]);
        if close <= Decimal::ZERO {
            continue;
        }
        out.push(OhlcvCandle {
            open_ts_ms,
            close_ts_ms,
            open: parse_d(&r[1]),
            high: parse_d(&r[2]),
            low: parse_d(&r[3]),
            close,
            volume_base: parse_d(&r[5]),
            volume_quote: parse_d(&r[7]),
        });
    }
    Ok(out)
}

async fn fetch_okx_bars(
    client: &reqwest::Client,
    base_url: &str,
    symbol: &str,
    tf: KlineTimeframe,
    now_ms: i64,
) -> anyhow::Result<Vec<OhlcvCandle>> {
    let inst_id = format!("{}-SWAP", symbol.replace('/', "-"));
    let bar = match tf {
        KlineTimeframe::M15 => "15m",
        KlineTimeframe::H1 => "1H",
        KlineTimeframe::H4 => "4H",
    };
    let url = format!("{base_url}/api/v5/market/candles?instId={inst_id}&bar={bar}&limit=300");
    let body: Value = client
        .get(&url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut out = Vec::new();
    if let Some(arr) = body["data"].as_array() {
        for r in arr {
            let Some(row) = r.as_array() else {
                continue;
            };
            if row.len() < 9 || row[8].as_str() != Some("1") {
                continue;
            }
            let open_ts_ms: i64 = row[0].as_str().and_then(|s| s.parse().ok()).unwrap_or(0);
            let close_ts_ms = open_ts_ms + tf.duration_ms() - 1;
            if close_ts_ms >= now_ms {
                continue;
            }
            let parse_d = |v: &Value| {
                v.as_str()
                    .and_then(|s| s.parse::<Decimal>().ok())
                    .unwrap_or(Decimal::ZERO)
            };
            let close = parse_d(&row[4]);
            if close <= Decimal::ZERO {
                continue;
            }
            out.push(OhlcvCandle {
                open_ts_ms,
                close_ts_ms,
                open: parse_d(&row[1]),
                high: parse_d(&row[2]),
                low: parse_d(&row[3]),
                close,
                volume_base: parse_d(&row[5]),
                volume_quote: parse_d(&row[7]),
            });
        }
    }
    out.sort_by_key(|b| b.open_ts_ms);
    out.dedup_by_key(|b| b.open_ts_ms);
    Ok(out)
}

async fn fetch_bybit_bars(
    client: &reqwest::Client,
    base_url: &str,
    symbol: &str,
    tf: KlineTimeframe,
    now_ms: i64,
) -> anyhow::Result<Vec<OhlcvCandle>> {
    let raw_sym = symbol.replace('/', "");
    let interval = match tf {
        KlineTimeframe::M15 => "15",
        KlineTimeframe::H1 => "60",
        KlineTimeframe::H4 => "240",
    };
    let url = format!(
        "{base_url}/v5/market/kline?category=linear&symbol={raw_sym}&interval={interval}&limit=300"
    );
    let body: Value = client
        .get(&url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut out = Vec::new();
    if let Some(arr) = body["result"]["list"].as_array() {
        for r in arr {
            let Some(row) = r.as_array() else {
                continue;
            };
            if row.len() < 7 {
                continue;
            }
            let open_ts_ms: i64 = row[0].as_str().and_then(|s| s.parse().ok()).unwrap_or(0);
            let close_ts_ms = open_ts_ms + tf.duration_ms() - 1;
            if close_ts_ms >= now_ms {
                continue;
            }
            let parse_d = |v: &Value| {
                v.as_str()
                    .and_then(|s| s.parse::<Decimal>().ok())
                    .unwrap_or(Decimal::ZERO)
            };
            let close = parse_d(&row[4]);
            if close <= Decimal::ZERO {
                continue;
            }
            out.push(OhlcvCandle {
                open_ts_ms,
                close_ts_ms,
                open: parse_d(&row[1]),
                high: parse_d(&row[2]),
                low: parse_d(&row[3]),
                close,
                volume_base: parse_d(&row[5]),
                volume_quote: parse_d(&row[6]),
            });
        }
    }
    out.sort_by_key(|b| b.open_ts_ms);
    out.dedup_by_key(|b| b.open_ts_ms);
    Ok(out)
}

async fn fetch_hyperliquid_bars(
    client: &reqwest::Client,
    base_url: &str,
    symbol: &str,
    tf: KlineTimeframe,
    now_ms: i64,
) -> anyhow::Result<Vec<OhlcvCandle>> {
    let coin = symbol.split('/').next().unwrap_or(symbol);
    let start_ms = now_ms - tf.duration_ms() * (BAR_FETCH_LIMIT as i64);
    let payload = serde_json::json!({
        "type": "candleSnapshot",
        "req": { "coin": coin, "interval": tf.as_str(), "startTime": start_ms, "endTime": now_ms }
    });
    let rows: Vec<Value> = client
        .post(format!("{base_url}/info"))
        .json(&payload)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let open_ts_ms = r["t"].as_i64().unwrap_or(0);
        let close_ts_ms = r["T"].as_i64().unwrap_or(open_ts_ms + tf.duration_ms() - 1);
        if close_ts_ms >= now_ms {
            continue;
        }
        let parse_d = |v: &Value| {
            v.as_str()
                .and_then(|s| s.parse::<Decimal>().ok())
                .unwrap_or(Decimal::ZERO)
        };
        let close = parse_d(&r["c"]);
        if close <= Decimal::ZERO {
            continue;
        }
        let vol = parse_d(&r["v"]);
        out.push(OhlcvCandle {
            open_ts_ms,
            close_ts_ms,
            open: parse_d(&r["o"]),
            high: parse_d(&r["h"]),
            low: parse_d(&r["l"]),
            close,
            volume_base: vol,
            volume_quote: (vol * close).round_dp(4),
        });
    }
    out.sort_by_key(|b| b.open_ts_ms);
    out.dedup_by_key(|b| b.open_ts_ms);
    Ok(out)
}
