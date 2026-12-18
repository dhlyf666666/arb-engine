//! 21 大套利、震荡做市、规则量化与机器学习算法机会排行榜聚合统计器。

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::types::ArbitrageOpportunity;

/// 单个套利算法的机会捕获统计与对比快照（用于观测对比哪类算法机会数量最多、平均净利与预期收益最高）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlgorithmOpportunityStat {
    pub algorithm_key: String,
    pub label_zh: String,
    pub label_en: String,
    pub archetype_key: String,
    pub opportunities_count: u64,
    pub share_pct: Decimal,
    pub avg_factor_score_bps: Decimal,
    pub max_factor_score_bps: Decimal,
    pub cumulative_calibrated_ev_usd: Decimal,
    pub unique_symbols_count: usize,
    pub top_symbol: Option<String>,
    pub last_route_key: Option<String>,
    pub last_detected_at_ms: Option<i64>,
}

struct AlgorithmDescriptor {
    key: &'static str,
    label_zh: &'static str,
    label_en: &'static str,
    archetype_key: &'static str,
}

const CANONICAL_ALGORITHMS: [AlgorithmDescriptor; 24] = [
    AlgorithmDescriptor {
        key: "cross_funding",
        label_zh: "跨所双永续费率差",
        label_en: "Cross-Perp Funding Diff",
        archetype_key: "cross_perp_funding_arb",
    },
    AlgorithmDescriptor {
        key: "perp_spatial",
        label_zh: "跨所双永续极速价差",
        label_en: "Cross-Perp Spatial Taker",
        archetype_key: "perp_spatial_taker",
    },
    AlgorithmDescriptor {
        key: "maker_taker",
        label_zh: "主从被动挂单对冲",
        label_en: "Lead-Lag Maker-Taker",
        archetype_key: "spatial_maker_taker",
    },
    AlgorithmDescriptor {
        key: "basis_mr",
        label_zh: "永续基差 Z-Score 回归",
        label_en: "Perp Z-Score Mean-Rev",
        archetype_key: "perp_basis_mean_reversion",
    },
    AlgorithmDescriptor {
        key: "lead_basis_mr",
        label_zh: "主所领航被动基差回归",
        label_en: "Lead-Lag Maker Basis MR",
        archetype_key: "lead_lag_maker_basis_mr",
    },
    AlgorithmDescriptor {
        key: "spatial_spot",
        label_zh: "跨所现货双边吃单",
        label_en: "Cross-CEX Spot Taker",
        archetype_key: "spatial_taker_taker",
    },
    AlgorithmDescriptor {
        key: "spot_funding",
        label_zh: "同所期现资金费吃息",
        label_en: "Single-Venue Spot-Perp",
        archetype_key: "derivatives_funding_lifecycle",
    },
    AlgorithmDescriptor {
        key: "stable_bridge",
        label_zh: "稳定币桥梁隐含汇率",
        label_en: "Stablecoin Bridge FX",
        archetype_key: "stablecoin_bridge_fx",
    },
    AlgorithmDescriptor {
        key: "triangular",
        label_zh: "单所三角汇率闭环",
        label_en: "Triangular Cycle",
        archetype_key: "auto_graph_triangular",
    },
    AlgorithmDescriptor {
        key: "dislocation",
        label_zh: "主从盘插针脱钩狙击",
        label_en: "Dislocation Wick Sniper",
        archetype_key: "dislocation_wick_sniper",
    },
    AlgorithmDescriptor {
        key: "quant_xs",
        label_zh: "量化-多空截面强弱对冲",
        label_en: "Quant Cross-Sectional L/S",
        archetype_key: "quant_xs_momentum",
    },
    AlgorithmDescriptor {
        key: "quant_obi",
        label_zh: "量化-微观盘口失衡反转",
        label_en: "Quant Micro OBI Reversal",
        archetype_key: "quant_obi_reversal",
    },
    AlgorithmDescriptor {
        key: "quant_breakout",
        label_zh: "量化-波动率突破共振 CTA",
        label_en: "Quant Volatility Breakout",
        archetype_key: "quant_vol_breakout",
    },
    AlgorithmDescriptor {
        key: "quant_ml",
        label_zh: "量化-机器学习自进化 GBDT",
        label_en: "Quant Self-Evolving GBDT",
        archetype_key: "quant_ml_gbdt",
    },
    AlgorithmDescriptor {
        key: "quant_hl_cascade",
        label_zh: "量化-链上强平瀑布反转",
        label_en: "Quant On-Chain Cascade",
        archetype_key: "quant_hl_cascade",
    },
    AlgorithmDescriptor {
        key: "quant_snapback",
        label_zh: "量化-整点费率结算回吐",
        label_en: "Quant Post-Funding Snapback",
        archetype_key: "quant_funding_snapback",
    },
    AlgorithmDescriptor {
        key: "quant_ofi",
        label_zh: "量化-CKS多档OFI领航",
        label_en: "Quant CKS Multi-Level OFI",
        archetype_key: "quant_ofi_lead_lag",
    },
    AlgorithmDescriptor {
        key: "quant_grid",
        label_zh: "震荡-ATR动态波动率网格",
        label_en: "Quant Adaptive ATR Grid",
        archetype_key: "quant_adaptive_grid",
    },
    AlgorithmDescriptor {
        key: "quant_pair_mr",
        label_zh: "震荡-同板块协整配对回归",
        label_en: "Quant Cointegrated Pair MR",
        archetype_key: "quant_pair_mean_reversion",
    },
    AlgorithmDescriptor {
        key: "quant_bb_fade",
        label_zh: "震荡-通道极值挂单墙接针",
        label_en: "Quant Bollinger Limit Fade",
        archetype_key: "quant_bollinger_limit_fade",
    },
    AlgorithmDescriptor {
        key: "quant_as_mm",
        label_zh: "震荡-A-S库存偏斜做市",
        label_en: "Quant A-S Inventory MM",
        archetype_key: "quant_as_market_maker",
    },
    AlgorithmDescriptor {
        key: "quant_mtf_cta",
        label_zh: "波段-多周期趋势追踪CTA",
        label_en: "Quant MTF Trend Trailing",
        archetype_key: "quant_mtf_trend_trailing",
    },
    AlgorithmDescriptor {
        key: "quant_oi_squeeze",
        label_zh: "波段-OI持仓资金费逼空",
        label_en: "Quant OI Funding Squeeze",
        archetype_key: "quant_oi_funding_squeeze",
    },
    AlgorithmDescriptor {
        key: "quant_cvd_div",
        label_zh: "波段-CVD吸收背离(Maker)",
        label_en: "Quant CVD Absorption Div",
        archetype_key: "quant_cvd_absorption_divergence",
    },
];

/// 根据强类型 `AlgorithmId` 归属到 17 大套利、规则量化与机器学习算法标识。
pub fn classify_opportunity_algorithm_key(opp: &ArbitrageOpportunity) -> &'static str {
    opp.resolved_algorithm().leaderboard_key()
}

#[derive(Default)]
pub(super) struct AlgorithmStatAccumulator {
    pub(super) count: u64,
    sum_factor_score_bps: Decimal,
    max_factor_score_bps: Decimal,
    sum_calibrated_ev_usd: Decimal,
    symbol_hits: std::collections::HashMap<String, u64>,
    last_route_key: Option<String>,
    last_detected_at_ms: Option<i64>,
}

impl AlgorithmStatAccumulator {
    pub(super) fn observe(&mut self, opp: &ArbitrageOpportunity) {
        self.count += 1;
        let score = opp.effective_ranking_bps();
        self.sum_factor_score_bps += score;
        if self.count == 1 || score > self.max_factor_score_bps {
            self.max_factor_score_bps = score;
        }
        if let Some(ev) = opp.calibrated_ev_usd() {
            self.sum_calibrated_ev_usd += ev;
        }
        if let Some(sym) = opp.legs.first().map(|l| l.symbol.as_str()) {
            *self.symbol_hits.entry(sym.to_string()).or_insert(0) += 1;
        }
        let is_newer = self
            .last_detected_at_ms
            .is_none_or(|prev_ts| opp.detected_at_ms >= prev_ts);
        if is_newer {
            self.last_detected_at_ms = Some(opp.detected_at_ms);
            self.last_route_key = Some(opp.route_key.clone());
        }
    }
}

pub(super) fn build_algorithm_leaderboard(
    accumulators: &std::collections::HashMap<&'static str, AlgorithmStatAccumulator>,
) -> Vec<AlgorithmOpportunityStat> {
    let total_counted: u64 = accumulators.values().map(|a| a.count).sum();
    let mut rows: Vec<AlgorithmOpportunityStat> = CANONICAL_ALGORITHMS
        .iter()
        .map(|desc| {
            let Some(acc) = accumulators.get(desc.key) else {
                return AlgorithmOpportunityStat {
                    algorithm_key: desc.key.to_string(),
                    label_zh: desc.label_zh.to_string(),
                    label_en: desc.label_en.to_string(),
                    archetype_key: desc.archetype_key.to_string(),
                    opportunities_count: 0,
                    share_pct: Decimal::ZERO,
                    avg_factor_score_bps: Decimal::ZERO,
                    max_factor_score_bps: Decimal::ZERO,
                    cumulative_calibrated_ev_usd: Decimal::ZERO,
                    unique_symbols_count: 0,
                    top_symbol: None,
                    last_route_key: None,
                    last_detected_at_ms: None,
                };
            };
            let avg_bps = if acc.count > 0 {
                (acc.sum_factor_score_bps / Decimal::from(acc.count)).round_dp(2)
            } else {
                Decimal::ZERO
            };
            let share_pct = if total_counted > 0 && acc.count > 0 {
                ((Decimal::from(acc.count) * dec!(100)) / Decimal::from(total_counted)).round_dp(1)
            } else {
                Decimal::ZERO
            };
            let top_symbol = acc
                .symbol_hits
                .iter()
                .max_by_key(|(_, cnt)| *cnt)
                .map(|(sym, _)| sym.clone());
            AlgorithmOpportunityStat {
                algorithm_key: desc.key.to_string(),
                label_zh: desc.label_zh.to_string(),
                label_en: desc.label_en.to_string(),
                archetype_key: desc.archetype_key.to_string(),
                opportunities_count: acc.count,
                share_pct,
                avg_factor_score_bps: avg_bps,
                max_factor_score_bps: acc.max_factor_score_bps.round_dp(2),
                cumulative_calibrated_ev_usd: acc.sum_calibrated_ev_usd.round_dp(4),
                unique_symbols_count: acc.symbol_hits.len(),
                top_symbol,
                last_route_key: acc.last_route_key.clone(),
                last_detected_at_ms: acc.last_detected_at_ms,
            }
        })
        .collect();

    rows.sort_by(|a, b| {
        b.opportunities_count
            .cmp(&a.opportunities_count)
            .then_with(|| {
                b.cumulative_calibrated_ev_usd
                    .cmp(&a.cumulative_calibrated_ev_usd)
            })
    });
    rows
}
