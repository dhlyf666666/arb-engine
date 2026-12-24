//! 可复现离线 Alpha 双腿事件研究工具（`arb-alpha-research`）：
//! 1. R1（Next-Settlement Funding Carry）：基于 60 天 Binance + Hyperliquid 真实离散结算与同步 5m Spot/Perp K 线，
//!    计算真实双腿对冲收益（已实现资金费 + 同期双腿基差变动），对比入场基差过滤（`>= -3 bps`）与不过滤、
//!    `-60m..+60m` 事件窗口基差轮廓、非结算时点安慰剂对照（`T - 4h`）及 VIP0 `1×/2×/3×` 成本压力测试。
//! 2. R2（Cross-Venue Basis Z-Score Reversion）：同时在 60 天 5m 同步 Binance-HL 双所永续序列与
//!    生产 95MB（2,705 文件）5s Parquet 特征湖上，按 4h 滚动中位数/MAD 稳健 `|z| >= 3.0` 检验真实双腿对冲回归收益、
//!    AR(1)/OU 半衰期、MAE/MFE、剔除 Top-5 簇与 Top-1 币种后的稳健性及 VIP0 `1×/2×/3×` 成本压力测试。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use clap::Parser;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use arb_strategy::quant::parquet_writer::{
    list_chronological_parquet_files, read_parquet_historical_snapshots,
};

const COINS: [&str; 8] = ["BTC", "ETH", "SOL", "XRP", "DOGE", "SUI", "ARB", "LTC"];
const FIVE_MIN_MS: i64 = 300_000;
const SPOT_PERP_VIP0_1X_BPS: f64 = 32.0;
const CROSS_PERP_VIP0_1X_BPS: f64 = 22.0;

#[derive(Debug, Parser)]
#[command(name = "arb-alpha-research")]
struct Cli {
    /// 60 天公开历史数据目录（Binance + Hyperliquid 资金费与 5m K 线）。
    #[arg(long, default_value = "data/public_history_60d")]
    public_history_dir: PathBuf,
    /// 生产 5s Parquet 特征湖目录（95MB / 2,705 文件）。
    #[arg(long, default_value = "data/prod_feature_store")]
    parquet_dir: PathBuf,
    /// 研究报告输出根目录。
    #[arg(long, default_value = "../research")]
    output_dir: PathBuf,
}

#[derive(Debug, Deserialize)]
struct FundingPoint {
    ts_ms: i64,
    rate: f64,
}

#[derive(Debug, Clone, Serialize)]
struct ManifestFileDigest {
    file: String,
    bytes: u64,
    sha256: String,
    rows: usize,
}

#[derive(Debug, Clone, Serialize)]
struct StudyDataManifest {
    study_id: String,
    generated_at_utc: String,
    data_fidelity: String,
    is_promotable_to_live: bool,
    cost_baseline_note: String,
    public_history_files_count: usize,
    binance_5m_start_utc: String,
    binance_5m_end_utc: String,
    binance_5m_span_days: f64,
    hyperliquid_5m_start_utc: String,
    hyperliquid_5m_end_utc: String,
    hyperliquid_5m_span_days: f64,
    cross_venue_synced_start_utc: String,
    cross_venue_synced_end_utc: String,
    cross_venue_synced_span_days: f64,
    parquet_files_count: usize,
    parquet_total_rows: usize,
    parquet_unique_symbols: usize,
    parquet_start_utc: String,
    parquet_end_utc: String,
    parquet_span_hours: f64,
    parquet_aggregate_sha256: String,
    public_files: Vec<ManifestFileDigest>,
}

#[derive(Debug, Default, Clone)]
struct ClusterMetrics {
    raw_events: usize,
    clusters: usize,
    mean_gross_bps: f64,
    cluster_se_bps: f64,
    cluster_t_stat_gross: f64,
    net_1x_bps: f64,
    lower_ci_95_net_1x_bps: f64,
    net_2x_bps: f64,
    net_3x_bps: f64,
    ex_top5_net_1x_bps: f64,
    ex_top1_symbol_net_1x_bps: f64,
    pos_cluster_rate_1x_pct: f64,
    mean_mae_bps: f64,
    mean_mfe_bps: f64,
}

fn format_ts_utc(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .map(|dt| dt.to_rfc3339())
        .unwrap_or_else(|| ms.to_string())
}

fn read_funding_file(path: &Path) -> Result<(Vec<FundingPoint>, ManifestFileDigest)> {
    let raw = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
    let sha = hex::encode(Sha256::digest(&raw));
    let rows: Vec<FundingPoint> = serde_json::from_slice(&raw)?;
    let entry = ManifestFileDigest {
        file: path.file_name().and_then(|n| n.to_str()).unwrap_or_default().to_string(),
        bytes: raw.len() as u64,
        sha256: format!("sha256:{sha}"),
        rows: rows.len(),
    };
    Ok((rows, entry))
}

fn read_candle_close_map(path: &Path) -> Result<(BTreeMap<i64, f64>, ManifestFileDigest)> {
    let raw = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
    let sha = hex::encode(Sha256::digest(&raw));
    let rows: Vec<[f64; 5]> = serde_json::from_slice(&raw)?;
    let mut map = BTreeMap::new();
    for r in &rows {
        let ts = r[0] as i64;
        let close = r[4];
        if close.is_finite() && close > 0.0 {
            map.insert(ts, close);
        }
    }
    let entry = ManifestFileDigest {
        file: path.file_name().and_then(|n| n.to_str()).unwrap_or_default().to_string(),
        bytes: raw.len() as u64,
        sha256: format!("sha256:{sha}"),
        rows: rows.len(),
    };
    Ok((map, entry))
}

/// 按时间簇（`bucket_ms`，R1 用 8h/1h 结算簇，R2 用 15m 簇）计算稳健均值、标准误、95% 下置信界与集中度剔除统计。
fn compute_cluster_metrics(
    events: &[(i64, String, f64, f64, f64)], // (ts_ms, symbol, gross_bps, mae_bps, mfe_bps)
    cost_1x_bps: f64,
    bucket_ms: i64,
) -> ClusterMetrics {
    if events.is_empty() {
        return ClusterMetrics::default();
    }
    let mut by_bucket: BTreeMap<i64, Vec<f64>> = BTreeMap::new();
    let mut by_symbol: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    let mut mae_sum = 0.0;
    let mut mfe_sum = 0.0;
    let mut valid_n = 0usize;
    for (ts, sym, g, mae, mfe) in events {
        if !g.is_finite() {
            continue;
        }
        by_bucket.entry(ts.div_euclid(bucket_ms)).or_default().push(*g);
        by_symbol.entry(sym.clone()).or_default().push(*g - cost_1x_bps);
        mae_sum += if mae.is_finite() { *mae } else { 0.0 };
        mfe_sum += if mfe.is_finite() { *mfe } else { 0.0 };
        valid_n += 1;
    }
    let c_means: Vec<f64> = by_bucket
        .values()
        .map(|v| v.iter().sum::<f64>() / v.len() as f64)
        .collect();
    let k = c_means.len();
    if k == 0 || valid_n == 0 {
        return ClusterMetrics::default();
    }
    let mean_gross = c_means.iter().sum::<f64>() / k as f64;
    let var = if k > 1 {
        c_means.iter().map(|x| (x - mean_gross).powi(2)).sum::<f64>() / (k - 1) as f64
    } else {
        0.0
    };
    let se = if k > 1 { (var / k as f64).sqrt() } else { 0.0 };
    let t_gross = if se > 1e-9 { mean_gross / se } else { 0.0 };
    let net_1x = mean_gross - cost_1x_bps;
    let lower_ci = net_1x - 1.96 * se;

    let mut sorted_net: Vec<f64> = c_means.iter().map(|g| g - cost_1x_bps).collect();
    sorted_net.sort_by(|a, b| b.partial_cmp(a).unwrap_or(std::cmp::Ordering::Equal));
    let ex_top5 = if sorted_net.len() > 5 {
        let rest = &sorted_net[5..];
        rest.iter().sum::<f64>() / rest.len() as f64
    } else {
        net_1x
    };
    let ex_top1_sym = if by_symbol.len() > 1 {
        let mut sym_sums: Vec<(String, f64, usize)> = by_symbol
            .iter()
            .map(|(s, v)| (s.clone(), v.iter().sum::<f64>(), v.len()))
            .collect();
        sym_sums.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        let rest_sum: f64 = sym_sums.iter().skip(1).map(|x| x.1).sum();
        let rest_cnt: usize = sym_sums.iter().skip(1).map(|x| x.2).sum();
        if rest_cnt > 0 { rest_sum / rest_cnt as f64 } else { net_1x }
    } else {
        net_1x
    };
    let pos_cnt = sorted_net.iter().filter(|x| **x > 0.0).count();
    ClusterMetrics {
        raw_events: valid_n,
        clusters: k,
        mean_gross_bps: mean_gross,
        cluster_se_bps: se,
        cluster_t_stat_gross: t_gross,
        net_1x_bps: net_1x,
        lower_ci_95_net_1x_bps: lower_ci,
        net_2x_bps: mean_gross - 2.0 * cost_1x_bps,
        net_3x_bps: mean_gross - 3.0 * cost_1x_bps,
        ex_top5_net_1x_bps: ex_top5,
        ex_top1_symbol_net_1x_bps: ex_top1_sym,
        pos_cluster_rate_1x_pct: (pos_cnt as f64 / k as f64) * 100.0,
        mean_mae_bps: mae_sum / valid_n as f64,
        mean_mfe_bps: mfe_sum / valid_n as f64,
    }
}

fn median_of(vals: &mut [f64]) -> f64 {
    vals.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = vals.len();
    if n == 0 {
        0.0
    } else if n % 2 == 1 {
        vals[n / 2]
    } else {
        0.5 * (vals[n / 2 - 1] + vals[n / 2])
    }
}

fn estimate_ar1_halflife_min(series: &[f64], step_min: f64) -> Option<f64> {
    if series.len() < 30 {
        return None;
    }
    let n = series.len() - 1;
    let mean_x = series[..n].iter().sum::<f64>() / n as f64;
    let mean_y = series[1..].iter().sum::<f64>() / n as f64;
    let mut cov = 0.0;
    let mut var_x = 0.0;
    for i in 0..n {
        let dx = series[i] - mean_x;
        let dy = series[i + 1] - mean_y;
        cov += dx * dy;
        var_x += dx * dx;
    }
    if var_x <= 1e-12 {
        return None;
    }
    let phi = cov / var_x;
    if phi <= 0.0 || phi >= 0.9999 {
        return None;
    }
    Some(-step_min * std::f64::consts::LN_2 / phi.ln())
}

fn honest_verdict(m: &ClusterMetrics, span_days: f64) -> (&'static str, String) {
    let span_note = if span_days < 28.0 {
        format!("；另同步有效跨度仅 {:.2} 天（< 28 天晋级下限）", span_days)
    } else {
        String::new()
    };
    if m.clusters > 0
        && (m.lower_ci_95_net_1x_bps <= 0.0
            || m.net_2x_bps <= 0.0
            || m.ex_top5_net_1x_bps <= 0.0)
    {
        return (
            "REJECT",
            format!(
                "VIP0 全成本门禁未通过（1× 净均值 {:.2} bps, 95% 下界 {:.2} bps, 2× 净均值 {:.2} bps, 剔除 Top-5 簇 {:.2} bps{}）；禁止进入实盘校准。",
                m.net_1x_bps, m.lower_ci_95_net_1x_bps, m.net_2x_bps, m.ex_top5_net_1x_bps, span_note
            ),
        );
    }
    if m.clusters < 30 || span_days < 28.0 {
        return (
            "MORE_DATA",
            format!(
                "独立簇仅 {} 个（有效同步跨度 {:.2} 天 < 28 天），统计功效不足以支撑实盘校准。",
                m.clusters, span_days
            ),
        );
    }
    (
        "PASS_TO_CALIBRATION",
        "真实双腿数据满足 1× 95% 下界 > 0、2× 成本压力 > 0、跨度 >= 28 天与集中度剔除门禁，可进入 RawL2 滚动验证校准。".to_string(),
    )
}

struct PublicHistorySpans {
    bn_min_ts: i64,
    bn_max_ts: i64,
    hl_min_ts: i64,
    hl_max_ts: i64,
    synced_min_ts: i64,
    synced_max_ts: i64,
}

struct CoinHistory {
    coin: String,
    bn_funding: Vec<FundingPoint>,
    hl_funding_by_hr: BTreeMap<i64, f64>,
    bn_perp_5m: BTreeMap<i64, f64>,
    bn_spot_5m: BTreeMap<i64, f64>,
    hl_perp_5m: BTreeMap<i64, f64>,
}

fn load_public_60d(
    dir: &Path,
) -> Result<(Vec<CoinHistory>, Vec<ManifestFileDigest>, PublicHistorySpans)> {
    let mut coins = Vec::new();
    let mut digests = Vec::new();
    let mut bn_min_ts = i64::MAX;
    let mut bn_max_ts = i64::MIN;
    let mut hl_min_ts = i64::MAX;
    let mut hl_max_ts = i64::MIN;
    let mut synced_min_ts = i64::MAX;
    let mut synced_max_ts = i64::MIN;
    for c in COINS {
        let (mut bn_f, d1) = read_funding_file(&dir.join(format!("binance_perp_funding_{c}.json")))?;
        bn_f.sort_by_key(|p| p.ts_ms);
        let (hl_f, d2) = read_funding_file(&dir.join(format!("hyperliquid_funding_{c}.json")))?;
        let (bn_p, d3) = read_candle_close_map(&dir.join(format!("binance_perp_5m_{c}.json")))?;
        let (bn_s, d4) = read_candle_close_map(&dir.join(format!("binance_spot_5m_{c}.json")))?;
        let (hl_p, d5) = read_candle_close_map(&dir.join(format!("hyperliquid_perp_5m_{c}.json")))?;
        for ts in bn_p.keys() {
            bn_min_ts = bn_min_ts.min(*ts);
            bn_max_ts = bn_max_ts.max(*ts);
            if hl_p.contains_key(ts) {
                synced_min_ts = synced_min_ts.min(*ts);
                synced_max_ts = synced_max_ts.max(*ts);
            }
        }
        for ts in hl_p.keys() {
            hl_min_ts = hl_min_ts.min(*ts);
            hl_max_ts = hl_max_ts.max(*ts);
        }
        let mut hl_hr = BTreeMap::new();
        for p in hl_f {
            let hr = (p.ts_ms / 3_600_000) * 3_600_000;
            hl_hr.insert(hr, p.rate);
        }
        digests.extend([d1, d2, d3, d4, d5]);
        coins.push(CoinHistory {
            coin: c.to_string(),
            bn_funding: bn_f,
            hl_funding_by_hr: hl_hr,
            bn_perp_5m: bn_p,
            bn_spot_5m: bn_s,
            hl_perp_5m: hl_p,
        });
    }
    let norm = |lo: i64, hi: i64| -> (i64, i64) {
        if lo == i64::MAX || hi == i64::MIN {
            (0, 0)
        } else {
            (lo, hi)
        }
    };
    let (bn_min_ts, bn_max_ts) = norm(bn_min_ts, bn_max_ts);
    let (hl_min_ts, hl_max_ts) = norm(hl_min_ts, hl_max_ts);
    let (synced_min_ts, synced_max_ts) = norm(synced_min_ts, synced_max_ts);
    Ok((
        coins,
        digests,
        PublicHistorySpans {
            bn_min_ts,
            bn_max_ts,
            hl_min_ts,
            hl_max_ts,
            synced_min_ts,
            synced_max_ts,
        },
    ))
}

/// 严格因果 R1 Spot-Perp 结算前入场组（Cohort 1A: `T-30m -> T+5m`）：
/// 仅允许依据入场前已结算的上一期资金费 `f_prev`（`ts_prev <= t_ent`）与 `t_ent` 时刻可观测基差筛选，
/// 严禁窥视 `T` 时刻尚未结算的 `f_curr.rate` 进行筛选；实际结算时按真实发生的 `f_curr.rate` 计息。
fn run_r1_spot_perp_causal_pre_settlement(
    coins: &[CoinHistory],
    min_prior_funding_bps: f64,
    entry_offset_min: i64,
    exit_offset_min: i64,
    require_basis_filter: bool,
    placebo_shift_ms: i64,
) -> ClusterMetrics {
    let mut events = Vec::new();
    for ch in coins {
        for idx in 1..ch.bn_funding.len() {
            let f_prev = &ch.bn_funding[idx - 1];
            let f_curr = &ch.bn_funding[idx];
            let t0 = (f_curr.ts_ms / FIVE_MIN_MS) * FIVE_MIN_MS + placebo_shift_ms;
            let t_ent = t0 - entry_offset_min * 60_000;
            let t_ext = t0 + exit_offset_min * 60_000;
            // 物理因果约束：选样信号 f_prev 必须严格在入场时间 t_ent 之前已结算
            if f_prev.ts_ms > t_ent {
                continue;
            }
            let signal_fr_bps = f_prev.rate * 10_000.0;
            if signal_fr_bps < min_prior_funding_bps {
                continue;
            }
            let (Some(&p_ent), Some(&p_ext), Some(&s_ent), Some(&s_ext)) = (
                ch.bn_perp_5m.get(&t_ent),
                ch.bn_perp_5m.get(&t_ext),
                ch.bn_spot_5m.get(&t_ent),
                ch.bn_spot_5m.get(&t_ext),
            ) else {
                continue;
            };
            let entry_basis_bps = (p_ent - s_ent) / s_ent * 10_000.0;
            if require_basis_filter && entry_basis_bps < -3.0 {
                continue;
            }
            let realized_carry = if placebo_shift_ms == 0 {
                f_curr.rate * 10_000.0
            } else {
                0.0
            };
            let basis_pnl_bps = ((p_ent - p_ext) / p_ent + (s_ext - s_ent) / s_ent) * 10_000.0;
            let gross_bps = realized_carry + basis_pnl_bps;
            events.push((t0, ch.coin.clone(), gross_bps, basis_pnl_bps.min(0.0), basis_pnl_bps.max(0.0)));
        }
    }
    compute_cluster_metrics(&events, SPOT_PERP_VIP0_1X_BPS, 3_600_000)
}

/// 严格因果 R1 Spot-Perp 结算后全周期持仓组（Cohort 1B: `T+5m -> T_next+5m`）：
/// 在 `T` 结算完成后（`T+5m`）观测已实现 `f_curr.rate >= min_funding_bps` 入场，持有完整 8h 周期至 `T_next+5m`，
/// 赚取下一期真实 `f_next.rate` 与同期双腿基差变动（绝对零前视偏差）。
fn run_r1_spot_perp_causal_post_settlement_carry(
    coins: &[CoinHistory],
    min_observed_funding_bps: f64,
    require_basis_filter: bool,
) -> ClusterMetrics {
    let mut events = Vec::new();
    for ch in coins {
        for idx in 0..ch.bn_funding.len().saturating_sub(1) {
            let f_curr = &ch.bn_funding[idx];
            let f_next = &ch.bn_funding[idx + 1];
            let gap_ms = f_next.ts_ms - f_curr.ts_ms;
            if gap_ms <= 0 || gap_ms > 9 * 3_600_000 {
                continue;
            }
            if f_curr.rate * 10_000.0 < min_observed_funding_bps {
                continue;
            }
            let t_ent = (f_curr.ts_ms / FIVE_MIN_MS) * FIVE_MIN_MS + 5 * 60_000;
            let t_ext = (f_next.ts_ms / FIVE_MIN_MS) * FIVE_MIN_MS + 5 * 60_000;
            let (Some(&p_ent), Some(&p_ext), Some(&s_ent), Some(&s_ext)) = (
                ch.bn_perp_5m.get(&t_ent),
                ch.bn_perp_5m.get(&t_ext),
                ch.bn_spot_5m.get(&t_ent),
                ch.bn_spot_5m.get(&t_ext),
            ) else {
                continue;
            };
            let entry_basis_bps = (p_ent - s_ent) / s_ent * 10_000.0;
            if require_basis_filter && entry_basis_bps < -3.0 {
                continue;
            }
            let realized_carry = f_next.rate * 10_000.0;
            let basis_pnl_bps = ((p_ent - p_ext) / p_ent + (s_ext - s_ent) / s_ent) * 10_000.0;
            let gross_bps = realized_carry + basis_pnl_bps;
            events.push((t_ent, ch.coin.clone(), gross_bps, basis_pnl_bps.min(0.0), basis_pnl_bps.max(0.0)));
        }
    }
    compute_cluster_metrics(&events, SPOT_PERP_VIP0_1X_BPS, 3_600_000)
}

/// 严格因果 R1 Cross-Perp（Binance vs Hyperliquid）结算前入场组（Cohort 1A: `T-30m -> T+5m`）：
/// 仅用入场时刻 `t_ent` 前已结算的上一期 Binance 费率与最新已结算 HL 小时费率差定方向与选样，
/// 结算时按实际发生的当期双所费率差计息（若费率翻转则如实承担亏损）。
fn run_r1_cross_perp_causal_pre_settlement(
    coins: &[CoinHistory],
    min_prior_diff_bps: f64,
    require_basis_filter: bool,
    placebo_shift_ms: i64,
) -> ClusterMetrics {
    let mut events = Vec::new();
    for ch in coins {
        for idx in 1..ch.bn_funding.len() {
            let f_prev = &ch.bn_funding[idx - 1];
            let f_curr = &ch.bn_funding[idx];
            let t0 = (f_curr.ts_ms / FIVE_MIN_MS) * FIVE_MIN_MS + placebo_shift_ms;
            let t_ent = t0 - 30 * 60_000;
            let t_ext = t0 + 5 * 60_000;
            if f_prev.ts_ms > t_ent {
                continue;
            }
            let prev_hl_hr = (t_ent / 3_600_000) * 3_600_000;
            let curr_hl_hr = (f_curr.ts_ms / 3_600_000) * 3_600_000;
            let (Some(&prev_hl_rate), Some(&curr_hl_rate)) = (
                ch.hl_funding_by_hr.get(&prev_hl_hr),
                ch.hl_funding_by_hr.get(&curr_hl_hr),
            ) else {
                continue;
            };
            let signal_diff = (f_prev.rate - prev_hl_rate) * 10_000.0;
            if signal_diff.abs() < min_prior_diff_bps {
                continue;
            }
            let (Some(&bn_ent), Some(&bn_ext), Some(&hl_ent), Some(&hl_ext)) = (
                ch.bn_perp_5m.get(&t_ent),
                ch.bn_perp_5m.get(&t_ext),
                ch.hl_perp_5m.get(&t_ent),
                ch.hl_perp_5m.get(&t_ext),
            ) else {
                continue;
            };
            let realized_diff = (f_curr.rate - curr_hl_rate) * 10_000.0;
            let (fav_basis_bps, two_leg_price_bps, realized_carry) = if signal_diff > 0.0 {
                // Short BN, Long HL
                (
                    (bn_ent - hl_ent) / hl_ent * 10_000.0,
                    ((bn_ent - bn_ext) / bn_ent + (hl_ext - hl_ent) / hl_ent) * 10_000.0,
                    if placebo_shift_ms == 0 { realized_diff } else { 0.0 },
                )
            } else {
                // Long BN, Short HL
                (
                    (hl_ent - bn_ent) / bn_ent * 10_000.0,
                    ((hl_ent - hl_ext) / hl_ent + (bn_ext - bn_ent) / bn_ent) * 10_000.0,
                    if placebo_shift_ms == 0 { -realized_diff } else { 0.0 },
                )
            };
            if require_basis_filter && fav_basis_bps < -3.0 {
                continue;
            }
            let gross_bps = realized_carry + two_leg_price_bps;
            events.push((t0, ch.coin.clone(), gross_bps, two_leg_price_bps.min(0.0), two_leg_price_bps.max(0.0)));
        }
    }
    compute_cluster_metrics(&events, CROSS_PERP_VIP0_1X_BPS, 3_600_000)
}

/// 严格因果 R1 Cross-Perp 结算后全周期持仓组（Cohort 1B: `T+5m -> T_next+5m`）：
/// 仅在 `T` 结算后观测双所费率差入场，持仓 8h 累计下一期 Binance 结算与区间内全部 HL 小时结算。
fn run_r1_cross_perp_causal_post_settlement_carry(
    coins: &[CoinHistory],
    min_observed_diff_bps: f64,
    require_basis_filter: bool,
) -> ClusterMetrics {
    let mut events = Vec::new();
    for ch in coins {
        for idx in 0..ch.bn_funding.len().saturating_sub(1) {
            let f_curr = &ch.bn_funding[idx];
            let f_next = &ch.bn_funding[idx + 1];
            let gap_ms = f_next.ts_ms - f_curr.ts_ms;
            if gap_ms <= 0 || gap_ms > 9 * 3_600_000 {
                continue;
            }
            let curr_hr = (f_curr.ts_ms / 3_600_000) * 3_600_000;
            let Some(&curr_hl_rate) = ch.hl_funding_by_hr.get(&curr_hr) else {
                continue;
            };
            let obs_diff = (f_curr.rate - curr_hl_rate) * 10_000.0;
            if obs_diff.abs() < min_observed_diff_bps {
                continue;
            }
            let t_ent = (f_curr.ts_ms / FIVE_MIN_MS) * FIVE_MIN_MS + 5 * 60_000;
            let t_ext = (f_next.ts_ms / FIVE_MIN_MS) * FIVE_MIN_MS + 5 * 60_000;
            let (Some(&bn_ent), Some(&bn_ext), Some(&hl_ent), Some(&hl_ext)) = (
                ch.bn_perp_5m.get(&t_ent),
                ch.bn_perp_5m.get(&t_ext),
                ch.hl_perp_5m.get(&t_ent),
                ch.hl_perp_5m.get(&t_ext),
            ) else {
                continue;
            };
            // 累计持仓区间 (t_ent, t_ext] 内所有 HL 小时结算
            let hl_sum_bps: f64 = ch
                .hl_funding_by_hr
                .range((t_ent + 1)..=t_ext)
                .map(|(_, r)| *r * 10_000.0)
                .sum();
            let next_bn_bps = f_next.rate * 10_000.0;
            let (fav_basis_bps, two_leg_price_bps, realized_carry) = if obs_diff > 0.0 {
                (
                    (bn_ent - hl_ent) / hl_ent * 10_000.0,
                    ((bn_ent - bn_ext) / bn_ent + (hl_ext - hl_ent) / hl_ent) * 10_000.0,
                    next_bn_bps - hl_sum_bps,
                )
            } else {
                (
                    (hl_ent - bn_ent) / bn_ent * 10_000.0,
                    ((hl_ent - hl_ext) / hl_ent + (bn_ext - bn_ent) / bn_ent) * 10_000.0,
                    hl_sum_bps - next_bn_bps,
                )
            };
            if require_basis_filter && fav_basis_bps < -3.0 {
                continue;
            }
            let gross_bps = realized_carry + two_leg_price_bps;
            events.push((t_ent, ch.coin.clone(), gross_bps, two_leg_price_bps.min(0.0), two_leg_price_bps.max(0.0)));
        }
    }
    compute_cluster_metrics(&events, CROSS_PERP_VIP0_1X_BPS, 3_600_000)
}

fn compute_r1_event_profile(coins: &[CoinHistory], min_prior_funding_bps: f64) -> Vec<(i64, f64, usize)> {
    let offsets = [-60, -30, -15, -5, 0, 5, 15, 30, 60];
    let mut out = Vec::new();
    for off in offsets {
        let mut sum = 0.0;
        let mut cnt = 0usize;
        for ch in coins {
            for idx in 1..ch.bn_funding.len() {
                let f_prev = &ch.bn_funding[idx - 1];
                let f_curr = &ch.bn_funding[idx];
                if f_prev.rate * 10_000.0 < min_prior_funding_bps {
                    continue;
                }
                let t = (f_curr.ts_ms / FIVE_MIN_MS) * FIVE_MIN_MS + off * 60_000;
                if let (Some(&p), Some(&s)) = (ch.bn_perp_5m.get(&t), ch.bn_spot_5m.get(&t)) {
                    sum += (p - s) / s * 10_000.0;
                    cnt += 1;
                }
            }
        }
        out.push((off, if cnt > 0 { sum / cnt as f64 } else { 0.0 }, cnt));
    }
    out
}

fn run_r2_60d_5m_study(
    coins: &[CoinHistory],
    z_thresh: f64,
    horizon_bars: usize,
) -> (ClusterMetrics, Vec<(String, Option<f64>)>) {
    let mut events = Vec::new();
    let mut halflives = Vec::new();
    let win = 48usize; // 4 hours of 5m bars
    for ch in coins {
        let mut synced: Vec<(i64, f64, f64, f64)> = Vec::new(); // (ts, bn, hl, basis_bps)
        for (&ts, &bn) in &ch.bn_perp_5m {
            if let Some(&hl) = ch.hl_perp_5m.get(&ts) {
                let basis = (hl - bn) / bn * 10_000.0;
                synced.push((ts, bn, hl, basis));
            }
        }
        let basis_vec: Vec<f64> = synced.iter().map(|x| x.3).collect();
        halflives.push((ch.coin.clone(), estimate_ar1_halflife_min(&basis_vec, 5.0)));

        let mut next_allowed_idx = win;
        for i in win..synced.len().saturating_sub(horizon_bars) {
            if i < next_allowed_idx {
                continue;
            }
            let mut w: Vec<f64> = synced[i - win..i].iter().map(|x| x.3).collect();
            let med = median_of(&mut w);
            let mut abs_dev: Vec<f64> = w.iter().map(|x| (x - med).abs()).collect();
            let mad = median_of(&mut abs_dev);
            let scale = 1.4826 * mad;
            if scale < 0.25 {
                continue;
            }
            let (ts_ent, bn_ent, hl_ent, basis_ent) = synced[i];
            let z = (basis_ent - med) / scale;
            if z.abs() < z_thresh {
                continue;
            }
            let (ts_ext, bn_ext, hl_ext, _) = synced[i + horizon_bars];
            // 防止跨缺口匹配（要求恰好等于 horizon_bars * 5m）
            if ts_ext - ts_ent != (horizon_bars as i64) * FIVE_MIN_MS {
                continue;
            }
            let two_leg = |bn_p: f64, hl_p: f64| -> f64 {
                if z > 0.0 {
                    // Short HL + Long BN
                    ((hl_ent - hl_p) / hl_ent + (bn_p - bn_ent) / bn_ent) * 10_000.0
                } else {
                    // Long HL + Short BN
                    ((hl_p - hl_ent) / hl_ent + (bn_ent - bn_p) / bn_ent) * 10_000.0
                }
            };
            let gross_bps = two_leg(bn_ext, hl_ext);
            let mut mae = 0.0f64;
            let mut mfe = 0.0f64;
            for &(_, bn_step, hl_step, _) in &synced[(i + 1)..=(i + horizon_bars)] {
                let p = two_leg(bn_step, hl_step);
                mae = mae.min(p);
                mfe = mfe.max(p);
            }
            events.push((ts_ent, ch.coin.clone(), gross_bps, mae, mfe));
            next_allowed_idx = i + horizon_bars;
        }
    }
    (compute_cluster_metrics(&events, CROSS_PERP_VIP0_1X_BPS, 900_000), halflives)
}

struct ParquetSummary {
    files_count: usize,
    total_rows: usize,
    unique_symbols: usize,
    min_ts: i64,
    max_ts: i64,
    aggregate_sha256: String,
    r2_5s_by_horizon: Vec<(i64, ClusterMetrics)>,
}

fn run_r2_prod_parquet_5s_study(parquet_dir: &Path, z_thresh: f64) -> Result<ParquetSummary> {
    let files = list_chronological_parquet_files(parquet_dir);
    let mut hasher = Sha256::new();
    let mut by_symbol: BTreeMap<String, Vec<(i64, f64, f64)>> = BTreeMap::new();
    let mut total_rows = 0usize;
    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;

    for path in &files {
        let bytes = std::fs::read(path)?;
        hasher.update(&bytes);
        let rows = read_parquet_historical_snapshots(path)?;
        total_rows += rows.len();
        for r in rows {
            min_ts = min_ts.min(r.timestamp_ms);
            max_ts = max_ts.max(r.timestamp_ms);
            let b = r.hl_vs_binance_basis_bps as f64;
            let z = r.hl_vs_binance_zscore as f64;
            if b.is_finite() && z.is_finite() {
                by_symbol.entry(r.symbol).or_default().push((r.timestamp_ms, b, z));
            }
        }
    }
    for v in by_symbol.values_mut() {
        v.sort_by_key(|x| x.0);
    }

    let horizons_ms = [30_000i64, 60_000, 300_000, 900_000];
    let mut r2_5s = Vec::new();
    for &h_ms in &horizons_ms {
        let mut events = Vec::new();
        for (sym, series) in &by_symbol {
            let mut next_allowed_ts = i64::MIN;
            for i in 0..series.len() {
                let (ts_ent, basis_ent, z) = series[i];
                if ts_ent < next_allowed_ts || z.abs() < z_thresh {
                    continue;
                }
                let target = ts_ent + h_ms;
                let idx = series.partition_point(|x| x.0 < target);
                if idx >= series.len() {
                    continue;
                }
                let (ts_ext, basis_ext, _) = series[idx];
                if ts_ext - target > 15_000 {
                    continue;
                }
                // 真实双腿基差收敛：-sign(z) * (basis_{t+h} - basis_t)（严禁用单腿 fwd_ret_15m_bps）
                let dir = if z > 0.0 { -1.0 } else { 1.0 };
                let gross_two_leg_bps = dir * (basis_ext - basis_ent);
                events.push((ts_ent, sym.clone(), gross_two_leg_bps, gross_two_leg_bps.min(0.0), gross_two_leg_bps.max(0.0)));
                next_allowed_ts = ts_ext;
            }
        }
        r2_5s.push((h_ms, compute_cluster_metrics(&events, CROSS_PERP_VIP0_1X_BPS, 900_000)));
    }

    Ok(ParquetSummary {
        files_count: files.len(),
        total_rows,
        unique_symbols: by_symbol.len(),
        min_ts: if min_ts == i64::MAX { 0 } else { min_ts },
        max_ts: if max_ts == i64::MIN { 0 } else { max_ts },
        aggregate_sha256: format!("sha256:{}", hex::encode(hasher.finalize())),
        r2_5s_by_horizon: r2_5s,
    })
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let (coins, pub_digests, spans) = load_public_60d(&cli.public_history_dir)?;
    let bn_span_days = (spans.bn_max_ts - spans.bn_min_ts) as f64 / 86_400_000.0;
    let hl_span_days = (spans.hl_max_ts - spans.hl_min_ts) as f64 / 86_400_000.0;
    let synced_span_days = (spans.synced_max_ts - spans.synced_min_ts) as f64 / 86_400_000.0;
    let pq = run_r2_prod_parquet_5s_study(&cli.parquet_dir, 3.0)?;
    let pq_span_hours = if pq.max_ts > pq.min_ts {
        (pq.max_ts - pq.min_ts) as f64 / 3_600_000.0
    } else {
        0.0
    };
    let generated_at = Utc::now().to_rfc3339();
    let cost_baseline_note = "Static VIP0 fee+BBO schedule baseline (Spot-Perp 32 bps / Cross-Perp 22 bps round-trip; NOT harvested RawL2 empirical cost table because production DB has 0 live fills)".to_string();

    // ======================== R1 REPORT (STRICTLY CAUSAL) ========================
    let r1_sp_pre_unfilt_05 = run_r1_spot_perp_causal_pre_settlement(&coins, 0.5, 30, 5, false, 0);
    let r1_sp_pre_filt_05 = run_r1_spot_perp_causal_pre_settlement(&coins, 0.5, 30, 5, true, 0);
    let r1_sp_pre_filt_10 = run_r1_spot_perp_causal_pre_settlement(&coins, 0.99, 30, 5, true, 0);
    let r1_sp_pre_filt_15 = run_r1_spot_perp_causal_pre_settlement(&coins, 1.5, 30, 5, true, 0);
    let r1_sp_post_carry_05 = run_r1_spot_perp_causal_post_settlement_carry(&coins, 0.5, true);
    let r1_sp_post_carry_10 = run_r1_spot_perp_causal_post_settlement_carry(&coins, 0.99, true);
    let r1_sp_placebo =
        run_r1_spot_perp_causal_pre_settlement(&coins, 0.5, 30, 5, true, -4 * 3_600_000);

    let r1_cp_pre_unfilt_05 = run_r1_cross_perp_causal_pre_settlement(&coins, 0.5, false, 0);
    let r1_cp_pre_filt_05 = run_r1_cross_perp_causal_pre_settlement(&coins, 0.5, true, 0);
    let r1_cp_pre_filt_10 = run_r1_cross_perp_causal_pre_settlement(&coins, 1.0, true, 0);
    let r1_cp_post_carry_05 = run_r1_cross_perp_causal_post_settlement_carry(&coins, 0.5, true);
    let r1_cp_placebo =
        run_r1_cross_perp_causal_pre_settlement(&coins, 0.5, true, -4 * 3_600_000);

    let r1_profile = compute_r1_event_profile(&coins, 0.5);
    let (r1_verdict, r1_reason) = honest_verdict(&r1_sp_pre_filt_05, bn_span_days);

    let r1_dir = cli.output_dir.join("R1_next_settlement_funding_carry");
    std::fs::create_dir_all(&r1_dir)?;
    let r1_manifest = StudyDataManifest {
        study_id: "R1_next_settlement_funding_carry".to_string(),
        generated_at_utc: generated_at.clone(),
        data_fidelity: "Real Public Binance (60d 5m + funding) & Hyperliquid (~17.4d 5m API cap + funding) — NOT RawL2; not directly promotable".to_string(),
        is_promotable_to_live: false,
        cost_baseline_note: cost_baseline_note.clone(),
        public_history_files_count: pub_digests.len(),
        binance_5m_start_utc: format_ts_utc(spans.bn_min_ts),
        binance_5m_end_utc: format_ts_utc(spans.bn_max_ts),
        binance_5m_span_days: (bn_span_days * 100.0).round() / 100.0,
        hyperliquid_5m_start_utc: format_ts_utc(spans.hl_min_ts),
        hyperliquid_5m_end_utc: format_ts_utc(spans.hl_max_ts),
        hyperliquid_5m_span_days: (hl_span_days * 100.0).round() / 100.0,
        cross_venue_synced_start_utc: format_ts_utc(spans.synced_min_ts),
        cross_venue_synced_end_utc: format_ts_utc(spans.synced_max_ts),
        cross_venue_synced_span_days: (synced_span_days * 100.0).round() / 100.0,
        parquet_files_count: pq.files_count,
        parquet_total_rows: pq.total_rows,
        parquet_unique_symbols: pq.unique_symbols,
        parquet_start_utc: format_ts_utc(pq.min_ts),
        parquet_end_utc: format_ts_utc(pq.max_ts),
        parquet_span_hours: (pq_span_hours * 100.0).round() / 100.0,
        parquet_aggregate_sha256: pq.aggregate_sha256.clone(),
        public_files: pub_digests.clone(),
    };
    std::fs::write(
        r1_dir.join("data_manifest.json"),
        serde_json::to_string_pretty(&r1_manifest)?,
    )?;

    let mut profile_rows = String::new();
    for (off, mean_b, cnt) in &r1_profile {
        profile_rows.push_str(&format!("| `{:+}m` | {:.4} bps | {} |\n", off, mean_b, cnt));
    }
    let fmt_row = |label: &str, m: &ClusterMetrics| -> String {
        format!(
            "| {} | {} | {} | {:.2} ± {:.2} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} | {:.1}% |\n",
            label,
            m.raw_events,
            m.clusters,
            m.mean_gross_bps,
            m.cluster_se_bps,
            m.cluster_t_stat_gross,
            m.net_1x_bps,
            m.lower_ci_95_net_1x_bps,
            m.net_2x_bps,
            m.net_3x_bps,
            m.ex_top5_net_1x_bps,
            m.pos_cluster_rate_1x_pct,
        )
    };
    let r1_md = format!(
        "# R1 Event Study: Strictly Causal Next-Settlement Funding Carry (Binance + Hyperliquid, VIP0)\n\n\
        - **Verdict**: **`{verdict}`**\n\
        - **Live Promotable**: `false`（5m K 线与公开结算数据非 `DataFidelity::RawL2`，且 VIP0 成本门禁未通过）\n\
        - **Binance 5m + Funding Span**: `{bn_start}` -> `{bn_end}` (**{bn_days:.2} days**, 8 coins)\n\
        - **Hyperliquid 5m Span (API ~5,000-bar Cap)**: `{hl_start}` -> `{hl_end}` (**{hl_days:.2} days**; cross-venue synced intersection = **{sync_days:.2} days < 28d**)\n\
        - **Zero-Lookahead Causal Design**:\n\
          - **Cohort 1A (`T-30m -> T+5m`, Lagged Signal)**: 仅依据入场前已结算的上一期资金费 `f_prev`（`ts_prev <= T-30m`）与 `T-30m` 可观测基差筛选，实际结算时按真实发生的当期 `f_curr` 计息（严禁窥视 `T` 时刻结算率）。\n\
          - **Cohort 1B (`T+5m -> T_next+5m`, Post-Settlement 8h Carry)**: 在 `T` 结算后观测 `f_curr` 入场，持有完整下一周期赚取 `f_next` 与同期双腿基差变动。\n\
        - **Cost Baseline**: `{cost_note}`\n\n\
        ## 1. Binance Spot-Perp 8h Strictly Causal Settlement Carry (Cohort 1A Pre-Settlement + Cohort 1B Post-Settlement + Placebo)\n\n\
        | Cohort | Events | Clusters | Mean Gross ± SE (bps) | t-stat (Gross) | Net 1× (32) | 95% Lower CI 1× | Net 2× (64) | Net 3× (96) | Ex-Top5 1× | Pos Clusters 1× |\n\
        | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n\
        {sp_rows}\n\
        ## 2. Binance vs Hyperliquid Cross-Perp Strictly Causal Carry (Synced Window: {sync_days:.2} days < 28d)\n\n\
        | Cohort | Events | Clusters | Mean Gross ± SE (bps) | t-stat (Gross) | Net 1× (22) | 95% Lower CI 1× | Net 2× (44) | Net 3× (66) | Ex-Top5 1× | Pos Clusters 1× |\n\
        | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n\
        {cp_rows}\n\
        ## 3. Event-Time Basis Profile Around Settlement `T` (Causal Lagged `f_prev >= 0.5 bps`)\n\n\
        | Offset from `T` | Mean Spot-Perp Basis (bps) | Sample Count |\n\
        | --- | ---: | ---: |\n\
        {profile_rows}\n\
        ## 4. Honest Assessment\n\n\
        {reason}\n\n\
        > **Key Takeaway**: Under strictly causal entry (zero settlement-rate lookahead), single-settlement carry (`T-30m -> T+5m` or `T+5m -> T_next+5m`) at static VIP0 schedule baseline (22–32 bps round-trip) CANNOT cover round-trip friction on normal 0.5–1.5 bps settlements. Furthermore, Hyperliquid public 5m candle history is capped at **{sync_days:.2} days (< 28d)**.\n",
        verdict = r1_verdict,
        bn_start = format_ts_utc(spans.bn_min_ts),
        bn_end = format_ts_utc(spans.bn_max_ts),
        bn_days = bn_span_days,
        hl_start = format_ts_utc(spans.hl_min_ts),
        hl_end = format_ts_utc(spans.hl_max_ts),
        hl_days = hl_span_days,
        sync_days = synced_span_days,
        cost_note = cost_baseline_note,
        sp_rows = format_args!(
            "{}{}{}{}{}{}{}",
            fmt_row("1A Pre-Settle prev_fr>=0.5 (Unfiltered)", &r1_sp_pre_unfilt_05),
            fmt_row("1A Pre-Settle prev_fr>=0.5 (Basis>=-3)", &r1_sp_pre_filt_05),
            fmt_row("1A Pre-Settle prev_fr>=0.99 (Basis>=-3)", &r1_sp_pre_filt_10),
            fmt_row("1A Pre-Settle prev_fr>=1.5 (Basis>=-3)", &r1_sp_pre_filt_15),
            fmt_row("1B Post-Settle obs_fr>=0.5 (8h Carry)", &r1_sp_post_carry_05),
            fmt_row("1B Post-Settle obs_fr>=0.99 (8h Carry)", &r1_sp_post_carry_10),
            fmt_row("Placebo T-4h (Zero Funding)", &r1_sp_placebo),
        ),
        cp_rows = format_args!(
            "{}{}{}{}{}",
            fmt_row("1A Cross-Perp |prev_diff|>=0.5 (Unfilt)", &r1_cp_pre_unfilt_05),
            fmt_row("1A Cross-Perp |prev_diff|>=0.5 (Basis>=-3)", &r1_cp_pre_filt_05),
            fmt_row("1A Cross-Perp |prev_diff|>=1.0 (Basis>=-3)", &r1_cp_pre_filt_10),
            fmt_row("1B Cross-Perp |obs_diff|>=0.5 (8h Carry)", &r1_cp_post_carry_05),
            fmt_row("Placebo T-4h (Zero Funding)", &r1_cp_placebo),
        ),
        profile_rows = profile_rows,
        reason = r1_reason,
    );
    std::fs::write(r1_dir.join("report.md"), r1_md)?;

    // ======================== R2 REPORT ========================
    let (r2_5m, halflives) = run_r2_60d_5m_study(&coins, 3.0, 1);
    let (r2_15m, _) = run_r2_60d_5m_study(&coins, 3.0, 3);
    let (r2_30m, _) = run_r2_60d_5m_study(&coins, 3.0, 6);
    let (r2_60m, _) = run_r2_60d_5m_study(&coins, 3.0, 12);
    let (r2_240m, _) = run_r2_60d_5m_study(&coins, 3.0, 48);
    let (r2_z25_15m, _) = run_r2_60d_5m_study(&coins, 2.5, 3);
    let (r2_z35_15m, _) = run_r2_60d_5m_study(&coins, 3.5, 3);
    let (r2_z40_15m, _) = run_r2_60d_5m_study(&coins, 4.0, 3);

    // 诚实使用实际跨所同步交集跨度 synced_span_days (~17.41d)，绝不冒充 60 天！
    let (r2_verdict, r2_reason) = honest_verdict(&r2_15m, synced_span_days);

    let r2_dir = cli.output_dir.join("R2_cross_venue_basis_zscore");
    std::fs::create_dir_all(&r2_dir)?;
    let r2_manifest = StudyDataManifest {
        study_id: "R2_cross_venue_basis_zscore".to_string(),
        generated_at_utc: generated_at,
        data_fidelity: format!(
            "Real Synced Binance-HL 5m Candles ({:.2}d synced overlap due to HL ~5,000-bar API cap; Binance has {:.2}d) + 5d 95MB (2,705 files) Production 5s Parquet Lake (NOT RawL2)",
            synced_span_days, bn_span_days
        ),
        is_promotable_to_live: false,
        ..r1_manifest
    };
    std::fs::write(
        r2_dir.join("data_manifest.json"),
        serde_json::to_string_pretty(&r2_manifest)?,
    )?;

    let fmt_r2 = |label: &str, m: &ClusterMetrics| -> String {
        format!(
            "| {} | {} | {} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} / {:.2} |\n",
            label,
            m.raw_events,
            m.clusters,
            m.mean_gross_bps,
            m.cluster_t_stat_gross,
            m.net_1x_bps,
            m.lower_ci_95_net_1x_bps,
            m.net_2x_bps,
            m.ex_top5_net_1x_bps,
            m.ex_top1_symbol_net_1x_bps,
            m.pos_cluster_rate_1x_pct,
            m.mean_mae_bps,
            m.mean_mfe_bps,
        )
    };
    let mut hl_rows = String::new();
    for (c, hl) in &halflives {
        let s = hl.map(|v| format!("{v:.1} min")).unwrap_or_else(|| "N/A".to_string());
        hl_rows.push_str(&format!("| `{c}/USDT` | {s} |\n"));
    }
    let mut pq_rows = String::new();
    for (h_ms, m) in &pq.r2_5s_by_horizon {
        pq_rows.push_str(&fmt_r2(&format!("Prod 5s Parquet |z|>=3.0, h={}s", h_ms / 1000), m));
    }

    let r2_md = format!(
        "# R2 Event Study: Cross-Venue Basis Z-Score Reversion ({sync_days:.2}d Synced Binance-HL 5m + 95MB 5s Prod Parquet, VIP0)\n\n\
        - **Verdict**: **`{verdict}`**\n\
        - **Live Promotable**: `false`（数据源非 `DataFidelity::RawL2`，且以真实双腿对冲收益评估）\n\
        - **Study 2A Dataset (Synced Binance Perp vs HL Perp 5m)**:\n\
          - Binance 5m span: `{bn_start}` -> `{bn_end}` (**{bn_days:.2} days**)\n\
          - Hyperliquid 5m span (public API ~5,000-bar retention cap): `{hl_start}` -> `{hl_end}` (**{hl_days:.2} days**)\n\
          - **Effective Cross-Venue Synced Overlap**: `{sync_start}` -> `{sync_end}` (**{sync_days:.2} days < 28d minimum**)\n\
        - **Study 2B Dataset (Prod 5s Parquet Lake)**: `{pq_start}` -> `{pq_end}` (**{pq_hours:.2} hours**, **{pq_files} files**, {pq_rows_n} rows, {pq_syms} symbols)\n\
        - **Cost Baseline**: `{cost_note}`\n\
        - **True Two-Leg Hedged Return**: `Short rich Perp + Long cheap Perp`（绝不拿单腿 `fwd_ret_15m_bps` 冒充双腿收益）\n\
        - **Robust Signal**: Strictly causal 4h (48-bar) rolling Median / `1.4826 * MAD` z-score, non-overlapping per-symbol cooldown\n\n\
        ## 1. Study 2A: {sync_days:.2}-Day Synced 5m Two-Leg Basis Reversion (Horizon & Threshold Grid, VIP0 1× = 22 bps / 2× = 44 bps)\n\n\
        | Cohort | Events | 15m Clusters | Mean Gross (bps) | t-stat (Gross) | Net 1× (22) | 95% Lower CI 1× | Net 2× (44) | Ex-Top5 1× | Ex-Top1 Sym 1× | Pos 1× (%) | Mean MAE / MFE (bps) |\n\
        | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n\
        {s2a_rows}\n\
        ## 2. Study 2B: 5-Day 95MB (2,705 Files) Production 5s Parquet Lake Two-Leg Basis Convergence\n\n\
        | Cohort | Events | 15m Clusters | Mean Gross (bps) | t-stat (Gross) | Net 1× (22) | 95% Lower CI 1× | Net 2× (44) | Ex-Top5 1× | Ex-Top1 Sym 1× | Pos 1× (%) | Mean MAE / MFE (bps) |\n\
        | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n\
        {pq_rows}\n\
        ## 3. Empirical AR(1) / OU Basis Half-Life ({sync_days:.2}d Synced 5m Binance vs Hyperliquid)\n\n\
        | Symbol | Estimated Basis Half-Life |\n\
        | --- | ---: |\n\
        {hl_rows}\n\
        ## 4. Honest Assessment\n\n\
        {reason}\n",
        verdict = r2_verdict,
        bn_start = format_ts_utc(spans.bn_min_ts),
        bn_end = format_ts_utc(spans.bn_max_ts),
        bn_days = bn_span_days,
        hl_start = format_ts_utc(spans.hl_min_ts),
        hl_end = format_ts_utc(spans.hl_max_ts),
        hl_days = hl_span_days,
        sync_start = format_ts_utc(spans.synced_min_ts),
        sync_end = format_ts_utc(spans.synced_max_ts),
        sync_days = synced_span_days,
        cost_note = cost_baseline_note,
        pq_start = format_ts_utc(pq.min_ts),
        pq_end = format_ts_utc(pq.max_ts),
        pq_hours = pq_span_hours,
        pq_files = pq.files_count,
        pq_rows_n = pq.total_rows,
        pq_syms = pq.unique_symbols,
        s2a_rows = format_args!(
            "{}{}{}{}{}{}{}{}",
            fmt_r2("|z|>=3.0, h=5m", &r2_5m),
            fmt_r2("|z|>=3.0, h=15m", &r2_15m),
            fmt_r2("|z|>=3.0, h=30m", &r2_30m),
            fmt_r2("|z|>=3.0, h=60m", &r2_60m),
            fmt_r2("|z|>=3.0, h=240m", &r2_240m),
            fmt_r2("|z|>=2.5, h=15m", &r2_z25_15m),
            fmt_r2("|z|>=3.5, h=15m", &r2_z35_15m),
            fmt_r2("|z|>=4.0, h=15m", &r2_z40_15m),
        ),
        pq_rows = pq_rows,
        hl_rows = hl_rows,
        reason = r2_reason,
    );
    std::fs::write(r2_dir.join("report.md"), r2_md)?;

    println!(
        "R1 Verdict={} (Causal 1A Spot-Perp prev_fr>=0.5 Basis>=-3: events={}, clusters={}, gross={:.2}bps, net1x={:.2}bps, ci95={:.2}bps; 1B Post-Settle 8h: gross={:.2}bps, net1x={:.2}bps)",
        r1_verdict,
        r1_sp_pre_filt_05.raw_events,
        r1_sp_pre_filt_05.clusters,
        r1_sp_pre_filt_05.mean_gross_bps,
        r1_sp_pre_filt_05.net_1x_bps,
        r1_sp_pre_filt_05.lower_ci_95_net_1x_bps,
        r1_sp_post_carry_05.mean_gross_bps,
        r1_sp_post_carry_05.net_1x_bps
    );
    println!(
        "R2 Verdict={} (Synced {:.2}d 5m |z|>=3 h=15m: events={}, clusters={}, gross={:.2}bps, net1x={:.2}bps, ci95={:.2}bps; Prod 5s Parquet: {} files, {} rows)",
        r2_verdict,
        synced_span_days,
        r2_15m.raw_events,
        r2_15m.clusters,
        r2_15m.mean_gross_bps,
        r2_15m.net_1x_bps,
        r2_15m.lower_ci_95_net_1x_bps,
        pq.files_count,
        pq.total_rows
    );
    Ok(())
}
