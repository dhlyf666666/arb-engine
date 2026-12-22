//! 冷平面 K 线闭环实盘执行守护协程（`arb-worker` 专属）：
//! 仅消费携带服务端 HMAC 签封 `KlineLiveAdmissionSeal` 的活跃 `canary_live` / `production_live` 租约，
//! 严格按已闭合 K 线（`close_ts_ms < now_ms`）与本地 `redb` `ExecutionCrashWal` 持久化游标驱动开/平仓：
//! - 信号平仓/反手直接调用 `PositionManager::force_close_directional_positions_with_vault`（`reduceOnly`），未确认平仓前严禁反手；
//! - 新开仓组装 `kline_oms:<instance_id>:...` 机会并走完整 `dispatch_kline_live_entry_opportunity`（租约 -> 封条验真 -> `RiskEngine` 预扣 -> 64 槽常驻 Actor -> `ExecutionCrashWal` -> `DirectionalLivePosition` 三屏障护盾）。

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
    KlineLiveAdmissionSeal, OpportunityIntentKind, PlannedLeg, PositionLifecycle, Side,
    StrategyAssignmentLease, StrategyKind, KLINE_OMS_ROUTE_PREFIX,
};

use crate::node::WorkerExecutionNode;

const KLINE_POLL_INTERVAL_SECS: u64 = 5;
const MAX_LIVE_BAR_SIGNAL_DELAY_MS: i64 = 180_000;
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
            .timeout(Duration::from_secs(10))
            .build()
        else {
            warn!("kline_live_runner failed to build HTTP client");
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
    let live_kline_leases: Vec<StrategyAssignmentLease> = leases_arc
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
    let now_ms = Utc::now().timestamp_millis();
    for lease in live_kline_leases {
        let Some(ref seal) = lease.kline_live_seal else {
            continue;
        };
        if let Err(err) = step_single_kline_live_lease(node, client, &lease, seal, bar_cache, now_ms).await {
            warn!(
                instance = %lease.instance_id,
                symbol = %seal.symbol,
                venue = %seal.venue.as_str(),
                error = %err,
                "K线实盘租约本轮评估跳过（Fail-Closed）"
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
    let cand: KlineStrategyCandidate = serde_json::from_str(&seal.candidate_json)?;
    if cand.compute_params_sha256() != seal.kline_params_sha256 {
        anyhow::bail!("kline_params_sha256 mismatch");
    }
    let bars = fetch_closed_bars_cached(client, seal.venue, &seal.symbol, cand.timeframe, bar_cache, now_ms).await?;
    let Some(last_bar) = bars.last() else {
        return Ok(());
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
        return Ok(());
    }

    let htf_4h = if cand.family == LabStrategyFamily::MtfResonance4h1h {
        Some(
            fetch_closed_bars_cached(client, seal.venue, &seal.symbol, KlineTimeframe::H4, bar_cache, now_ms)
                .await?,
        )
    } else {
        None
    };
    let funding = if matches!(
        cand.family,
        LabStrategyFamily::FundingMomentum
            | LabStrategyFamily::FundingExtremeRevert
            | LabStrategyFamily::FundingCarryTrend
    ) {
        fetch_binance_funding_samples(client, &seal.symbol).await
    } else {
        Vec::new()
    };

    let pos_dir = current_open_direction(node, &lease.instance_id, seal.venue, &seal.symbol);
    let (bar_close_ms, _close_px, _summary, Some(decision)) =
        KlineScreeningEngine::evaluate_latest_single_signal(
            &cand,
            &bars,
            &funding,
            htf_4h.as_deref(),
            pos_dir,
        )
    else {
        return Ok(());
    };
    if bar_close_ms <= prev_cursor {
        return Ok(());
    }

    let needs_exit = pos_dir != 0
        && (decision.force_exit || (decision.entry_dir != 0 && decision.entry_dir != pos_dir));
    if needs_exit {
        let remaining = node
            .close_kline_live_directional_position(&lease.instance_id, seal.venue, &seal.symbol)
            .await;
        // 未确认平空前严禁推进游标或反手开新仓，确保 5s 轮询持续重试 reduceOnly 平仓。
        if remaining > 0 || current_open_direction(node, &lease.instance_id, seal.venue, &seal.symbol) != 0 {
            anyhow::bail!(
                "K线实盘信号平仓尚未完全清零 (remaining={remaining})，保留游标以便下轮重试 reduceOnly 平仓"
            );
        }
    }

    let flat_now = current_open_direction(node, &lease.instance_id, seal.venue, &seal.symbol) == 0;
    if !flat_now || decision.entry_dir == 0 || lease.pause_new_orders {
        node.exec_wal.save_kline_bar_cursor(&cursor_key, bar_close_ms)?;
        return Ok(());
    }
    if now_ms.saturating_sub(bar_close_ms) > MAX_LIVE_BAR_SIGNAL_DELAY_MS {
        node.exec_wal.save_kline_bar_cursor(&cursor_key, bar_close_ms)?;
        info!(
            instance = %lease.instance_id,
            bar_close_ms,
            delay_ms = now_ms.saturating_sub(bar_close_ms),
            "K线闭合信号已超过 180s 时效窗口，放弃追单"
        );
        return Ok(());
    }
    let Some(book) = node.store.get_book(seal.venue, &seal.symbol, InstrumentType::Perp) else {
        return Ok(());
    };
    let (Some(bid), Some(ask)) = (book.best_bid(), book.best_ask()) else {
        return Ok(());
    };
    let (side, ref_px) = if decision.entry_dir > 0 {
        (Side::Buy, ask.price)
    } else {
        (Side::Sell, bid.price)
    };
    if ref_px <= Decimal::ZERO {
        return Ok(());
    }

    let stage_cap = if lease.stage_key == "canary_live" {
        seal.max_notional_usd.min(dec!(250))
    } else {
        seal.max_notional_usd
    };
    let base_usd = lease.order_notional_usd.min(stage_cap);
    let lev_frac = decision.leverage_frac.clamp(dec!(0.05), Decimal::ONE);
    let target_usd = (base_usd * lev_frac).round_dp(2);
    if target_usd <= Decimal::ZERO {
        return Ok(());
    }
    let qty = (target_usd / ref_px).round_dp(6);
    if qty <= Decimal::ZERO {
        return Ok(());
    }

    let exit_plan = build_kline_exit_plan(decision.entry_dir, ref_px, &decision);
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
            ref_px.round_dp(4),
            decision.indicator_summary
        ),
        raw_spread_bps: Decimal::ZERO,
        estimated_cost_bps: DEFAULT_KLINE_ROUND_TRIP_FEE_BPS,
        factor_score_bps: lease.min_net_spread_bps.max(Decimal::ZERO),
        notional_usd: target_usd,
        edge_estimate: None,
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: seal.venue,
            symbol: seal.symbol.clone(),
            instrument: InstrumentType::Perp,
            side,
            expected_price: ref_px,
            quantity: qty,
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan: Some(exit_plan),
        cost_breakdown: None,
        cost_estimate: None,
    };
    // 派发前持久化闭合 Bar 游标至 `redb` WAL，确保进程崩溃重启后绝不重复触发同一根 K 线开仓。
    node.exec_wal.save_kline_bar_cursor(&cursor_key, bar_close_ms)?;
    node.dispatch_kline_live_entry_opportunity(opp).await;
    Ok(())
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
        .map(|mult| ((mult * decision.atr_val / ref_px) * dec!(10_000)).clamp(dec!(20.0), dec!(1200.0)).round_dp(2));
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
        round_trip_fee_bps: DEFAULT_KLINE_ROUND_TRIP_FEE_BPS,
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
    let bars = match venue {
        ExchangeId::Binance => fetch_binance_bars(client, symbol, tf, now_ms).await?,
        ExchangeId::Okx => fetch_okx_bars(client, symbol, tf, now_ms).await?,
        ExchangeId::Bybit => fetch_bybit_bars(client, symbol, tf, now_ms).await?,
        ExchangeId::Hyperliquid => fetch_hyperliquid_bars(client, symbol, tf, now_ms).await?,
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
    symbol: &str,
    tf: KlineTimeframe,
    now_ms: i64,
) -> anyhow::Result<Vec<OhlcvCandle>> {
    let raw_sym = symbol.replace('/', "");
    let url = format!(
        "https://fapi.binance.com/fapi/v1/klines?symbol={raw_sym}&interval={}&limit={BAR_FETCH_LIMIT}",
        tf.as_str()
    );
    let rows: Vec<Vec<Value>> = client.get(&url).send().await?.error_for_status()?.json().await?;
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
        let parse_d = |v: &Value| v.as_str().and_then(|s| s.parse::<Decimal>().ok()).unwrap_or(Decimal::ZERO);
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
    let url = format!(
        "https://www.okx.com/api/v5/market/candles?instId={inst_id}&bar={bar}&limit=300"
    );
    let body: Value = client.get(&url).send().await?.error_for_status()?.json().await?;
    let mut out = Vec::new();
    if let Some(arr) = body["data"].as_array() {
        for r in arr {
            let Some(row) = r.as_array() else { continue };
            if row.len() < 9 { continue; }
            if row[8].as_str() != Some("1") { continue; }
            let open_ts_ms: i64 = row[0].as_str().and_then(|s| s.parse().ok()).unwrap_or(0);
            let close_ts_ms = open_ts_ms + tf.duration_ms() - 1;
            if close_ts_ms >= now_ms { continue; }
            let parse_d = |v: &Value| v.as_str().and_then(|s| s.parse::<Decimal>().ok()).unwrap_or(Decimal::ZERO);
            let close = parse_d(&row[4]);
            if close <= Decimal::ZERO { continue; }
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
        "https://api.bybit.com/v5/market/kline?category=linear&symbol={raw_sym}&interval={interval}&limit=300"
    );
    let body: Value = client.get(&url).send().await?.error_for_status()?.json().await?;
    let mut out = Vec::new();
    if let Some(arr) = body["result"]["list"].as_array() {
        for r in arr {
            let Some(row) = r.as_array() else { continue };
            if row.len() < 7 { continue; }
            let open_ts_ms: i64 = row[0].as_str().and_then(|s| s.parse().ok()).unwrap_or(0);
            let close_ts_ms = open_ts_ms + tf.duration_ms() - 1;
            if close_ts_ms >= now_ms { continue; }
            let parse_d = |v: &Value| v.as_str().and_then(|s| s.parse::<Decimal>().ok()).unwrap_or(Decimal::ZERO);
            let close = parse_d(&row[4]);
            if close <= Decimal::ZERO { continue; }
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
        .post("https://api.hyperliquid.xyz/info")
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
        let parse_d = |v: &Value| v.as_str().and_then(|s| s.parse::<Decimal>().ok()).unwrap_or(Decimal::ZERO);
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

async fn fetch_binance_funding_samples(
    client: &reqwest::Client,
    symbol: &str,
) -> Vec<HourlyFundingSample> {
    let raw_sym = symbol.replace('/', "");
    let url = format!("https://fapi.binance.com/fapi/v1/fundingRate?symbol={raw_sym}&limit=100");
    let Ok(resp) = client.get(&url).send().await else {
        return Vec::new();
    };
    let Ok(rows) = resp.json::<Vec<Value>>().await else {
        return Vec::new();
    };
    rows.into_iter()
        .filter_map(|r| {
            let ts = r["fundingTime"].as_i64()?;
            let rate: Decimal = r["fundingRate"].as_str()?.parse().ok()?;
            Some(HourlyFundingSample {
                timestamp_ms: ts,
                hourly_rate: rate / dec!(8),
            })
        })
        .collect()
}
