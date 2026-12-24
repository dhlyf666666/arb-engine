//! 18 套量化与套利策略预设模板库、单所三角环路自动发现算法及全币池影子观测矩阵一键编排器。

use super::*;

fn default_preset_stage() -> InstanceLifecycleStage {
    InstanceLifecycleStage::ShadowPaper
}

fn default_preset_symbols() -> Vec<String> {
    vec![
        "BTC/USDT".to_string(),
        "ETH/USDT".to_string(),
        "SOL/USDT".to_string(),
    ]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyPresetTemplate {
    pub template_id: String,
    pub title_zh: String,
    pub title_en: String,
    pub description_zh: String,
    pub description_en: String,
    pub archetype: StrategyArchetype,
    pub recommended_depth: DepthTier,
    pub min_net_spread_bps: Decimal,
    pub default_notional_usd: Decimal,
    pub risk_profile: String,
    #[serde(default = "default_preset_stage")]
    pub default_stage: InstanceLifecycleStage,
    #[serde(default = "default_preset_symbols")]
    pub default_symbols: Vec<String>,
}

/// Automatically discovers all valid 3-asset closed triangular loops (`Quote -> A -> B -> Quote`)
/// from a set of available `BASE/QUOTE` spot pairs using directed graph traversal!
pub fn discover_triangular_cycles(
    available_symbols: &[String],
    anchor_quotes: &[&str],
) -> Vec<TriangularCycleConfig> {
    let pair_set: HashSet<String> = available_symbols
        .iter()
        .map(|s| s.trim().to_uppercase())
        .collect();

    let mut adjacency: HashMap<String, Vec<String>> = HashMap::new();
    for sym in &pair_set {
        if let Some((base, quote)) = split_symbol(sym) {
            adjacency
                .entry(base.to_string())
                .or_default()
                .push(quote.to_string());
            adjacency
                .entry(quote.to_string())
                .or_default()
                .push(base.to_string());
        }
    }

    let find_pair = |x: &str, y: &str| -> Option<String> {
        let p1 = format!("{}/{}", x, y);
        if pair_set.contains(&p1) {
            return Some(p1);
        }
        let p2 = format!("{}/{}", y, x);
        if pair_set.contains(&p2) {
            return Some(p2);
        }
        None
    };

    let mut seen_canonical = HashSet::new();
    let mut cycles = Vec::new();

    for &q in anchor_quotes {
        let quote = q.to_uppercase();
        let Some(neighbors_a) = adjacency.get(&quote) else {
            continue;
        };
        for a in neighbors_a {
            if a == &quote {
                continue;
            }
            let Some(neighbors_b) = adjacency.get(a) else {
                continue;
            };
            for b in neighbors_b {
                if b == &quote || b == a {
                    continue;
                }
                // Check edge back to quote, specifically matching standard `A/QUOTE`, `B/A`, `B/QUOTE` structure
                let leg1 = format!("{}/{}", a, quote);
                let leg2 = format!("{}/{}", b, a);
                let leg3 = format!("{}/{}", b, quote);
                if pair_set.contains(&leg1) && pair_set.contains(&leg2) && pair_set.contains(&leg3)
                {
                    let key = format!("{}-{}-{}", quote, a, b);
                    if seen_canonical.insert(key.clone()) {
                        cycles.push(TriangularCycleConfig {
                            name: key,
                            quote_asset: quote.clone(),
                            intermediate_a: a.clone(),
                            intermediate_b: b.clone(),
                            leg1_symbol: leg1,
                            leg2_symbol: leg2,
                            leg3_symbol: leg3,
                        });
                    }
                } else if let (Some(_), Some(_), Some(_)) =
                    (find_pair(a, &quote), find_pair(b, a), find_pair(b, &quote))
                {
                    // Handled when (a, b) is visited in canonical quote/base order
                }
            }
        }
    }

    cycles.sort_by(|x, y| x.name.cmp(&y.name));
    cycles
}


/// 一键部署多算法全币池影子观测矩阵的执行摘要。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservationMatrixDeployReport {
    pub usdt_symbols_activated: Vec<String>,
    pub cross_and_stable_symbols_activated: Vec<String>,
    pub observation_instances_deployed: Vec<String>,
}

impl RuleAndInstanceEngine {
    pub(super) fn seed_defaults(&self) {
        let default_rules = vec![
            SymbolRoutingRule {
                symbol: "BTC/USDT".to_string(),
                enabled: true,
                category_tag: "MAJOR".to_string(),
                spot_account_ids: vec![
                    "bn-main".to_string(),
                    "okx-uta-01".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                perp_account_ids: vec![
                    "bn-main".to_string(),
                    "okx-uta-01".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                blocked_directions: vec![],
                depth_tier_override: Some(DepthTier::Bbo),
                min_net_spread_bps_override: Some(dec!(3.8)),
                max_order_usd_override: Some(dec!(5000)),
                slippage_bps_override: Some(dec!(1.0)),
                version: 1,
            },
            SymbolRoutingRule {
                symbol: "ETH/USDT".to_string(),
                enabled: true,
                category_tag: "MAJOR".to_string(),
                spot_account_ids: vec![
                    "bn-main".to_string(),
                    "okx-uta-01".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                perp_account_ids: vec![
                    "bn-main".to_string(),
                    "okx-uta-01".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                blocked_directions: vec![],
                depth_tier_override: Some(DepthTier::Bbo),
                min_net_spread_bps_override: Some(dec!(4.2)),
                max_order_usd_override: Some(dec!(4000)),
                slippage_bps_override: Some(dec!(1.2)),
                version: 1,
            },
            SymbolRoutingRule {
                symbol: "SOL/USDT".to_string(),
                enabled: true,
                category_tag: "MAJOR".to_string(),
                spot_account_ids: vec![
                    "bn-main".to_string(),
                    "okx-uta-01".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                perp_account_ids: vec![
                    "bn-main".to_string(),
                    "okx-uta-01".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                blocked_directions: vec![],
                depth_tier_override: Some(DepthTier::Bbo),
                min_net_spread_bps_override: Some(dec!(5.0)),
                max_order_usd_override: Some(dec!(2500)),
                slippage_bps_override: Some(dec!(1.5)),
                version: 1,
            },
            SymbolRoutingRule {
                symbol: "ARB/USDT".to_string(),
                enabled: true,
                category_tag: "ALTCOIN".to_string(),
                spot_account_ids: vec![
                    "bn-main".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                perp_account_ids: vec![
                    "bn-main".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                blocked_directions: vec![],
                depth_tier_override: Some(DepthTier::Bbo),
                min_net_spread_bps_override: Some(dec!(7.5)),
                max_order_usd_override: Some(dec!(1200)),
                slippage_bps_override: Some(dec!(2.5)),
                version: 1,
            },
            SymbolRoutingRule {
                symbol: "XRP/USDT".to_string(),
                enabled: false, // Disabled by default -> pruned by SubscriptionGovernor!
                category_tag: "ALTCOIN".to_string(),
                spot_account_ids: vec!["bn-main".to_string(), "okx-uta-01".to_string()],
                perp_account_ids: vec!["okx-uta-01".to_string()],
                blocked_directions: vec![],
                depth_tier_override: Some(DepthTier::Bbo),
                min_net_spread_bps_override: Some(dec!(6.5)),
                max_order_usd_override: Some(dec!(1500)),
                slippage_bps_override: Some(dec!(2.0)),
                version: 1,
            },
            SymbolRoutingRule {
                symbol: "DOGE/USDT".to_string(),
                enabled: false,
                category_tag: "ALTCOIN".to_string(),
                spot_account_ids: vec!["bn-main".to_string(), "bybit-uta-01".to_string()],
                perp_account_ids: vec!["bybit-uta-01".to_string()],
                blocked_directions: vec![],
                depth_tier_override: Some(DepthTier::Bbo),
                min_net_spread_bps_override: Some(dec!(7.0)),
                max_order_usd_override: Some(dec!(1000)),
                slippage_bps_override: Some(dec!(2.0)),
                version: 1,
            },
            SymbolRoutingRule {
                symbol: "ETH/BTC".to_string(),
                enabled: true,
                category_tag: "CROSS".to_string(),
                spot_account_ids: vec!["bn-main".to_string(), "okx-uta-01".to_string()],
                perp_account_ids: vec![],
                blocked_directions: vec![],
                depth_tier_override: Some(DepthTier::Bbo),
                min_net_spread_bps_override: None,
                max_order_usd_override: Some(dec!(2000)),
                slippage_bps_override: None,
                version: 1,
            },
            SymbolRoutingRule {
                symbol: "SOL/BTC".to_string(),
                enabled: true,
                category_tag: "CROSS".to_string(),
                spot_account_ids: vec!["bn-main".to_string()],
                perp_account_ids: vec![],
                blocked_directions: vec![],
                depth_tier_override: Some(DepthTier::Bbo),
                min_net_spread_bps_override: None,
                max_order_usd_override: Some(dec!(1500)),
                slippage_bps_override: None,
                version: 1,
            },
            SymbolRoutingRule {
                symbol: "SOL/ETH".to_string(),
                enabled: true,
                category_tag: "CROSS".to_string(),
                spot_account_ids: vec!["bn-main".to_string()],
                perp_account_ids: vec![],
                blocked_directions: vec![],
                depth_tier_override: Some(DepthTier::Bbo),
                min_net_spread_bps_override: None,
                max_order_usd_override: Some(dec!(1500)),
                slippage_bps_override: None,
                version: 1,
            },
        ];

        let mut r_guard = self.rules.write();
        for r in default_rules {
            r_guard.insert(r.symbol.clone(), r);
        }

        let default_instances = vec![
            StrategyInstance {
                instance_id: "inst-majors-bbo".to_string(),
                name: "Majors High-Freq Spatial (IOC)".to_string(),
                archetype: StrategyArchetype::SpatialTakerTaker,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                allocated_capital_usd: dec!(30000),
                symbols: vec![
                    "BTC/USDT".to_string(),
                    "ETH/USDT".to_string(),
                    "SOL/USDT".to_string(),
                ],
                account_ids: vec![
                    "bn-main".to_string(),
                    "okx-uta-01".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                primary_account_id: Some("bn-main".to_string()),
                target_account_ids: vec![
                    "okx-uta-01".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                depth_tier: DepthTier::Bbo,
                min_net_spread_bps: dec!(4.2),
                order_notional_usd: dec!(1500),
                maker_timeout_ms: 0,
                twap_slice_usd: dec!(1500),
                max_breakeven_days: dec!(2.0),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: dec!(86.4),
                ..Default::default()
            },
            StrategyInstance {
                instance_id: "inst-alt-maker-taker".to_string(),
                name: "Altcoin Lead-Lag Maker-Taker".to_string(),
                archetype: StrategyArchetype::SpatialMakerTaker,
                stage: InstanceLifecycleStage::ShadowPaper,
                enabled: true,
                allocated_capital_usd: dec!(12000),
                symbols: vec!["ARB/USDT".to_string(), "SOL/USDT".to_string()],
                account_ids: vec![
                    "bn-main".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                primary_account_id: Some("bn-main".to_string()),
                target_account_ids: vec![
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                depth_tier: DepthTier::Bbo,
                min_net_spread_bps: dec!(2.5),
                order_notional_usd: dec!(800),
                maker_timeout_ms: 2200,
                twap_slice_usd: dec!(800),
                max_breakeven_days: dec!(2.0),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: dec!(91.2),
                ..Default::default()
            },
            StrategyInstance {
                instance_id: "inst-uta-funding-carry".to_string(),
                name: "UTA Delta-Neutral Funding Carry (TWAP)".to_string(),
                archetype: StrategyArchetype::DerivativesFundingLifecycle,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                allocated_capital_usd: dec!(40000),
                symbols: vec!["ETH/USDT".to_string(), "SOL/USDT".to_string()],
                account_ids: vec![
                    "okx-uta-01".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                primary_account_id: None,
                target_account_ids: Vec::new(),
                depth_tier: DepthTier::Bbo,
                min_net_spread_bps: dec!(2.5),
                order_notional_usd: dec!(2000),
                maker_timeout_ms: 0,
                twap_slice_usd: dec!(1000),
                max_breakeven_days: dec!(2.5),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: dec!(95.8),
                ..Default::default()
            },
            StrategyInstance {
                instance_id: "inst-bn-graph-tri".to_string(),
                name: "Binance Auto-Graph Triangular".to_string(),
                archetype: StrategyArchetype::AutoGraphTriangular,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                allocated_capital_usd: dec!(15000),
                symbols: vec![
                    "BTC/USDT".to_string(),
                    "ETH/USDT".to_string(),
                    "SOL/USDT".to_string(),
                    "ETH/BTC".to_string(),
                    "SOL/BTC".to_string(),
                    "SOL/ETH".to_string(),
                ],
                account_ids: vec!["bn-main".to_string()],
                primary_account_id: None,
                target_account_ids: Vec::new(),
                depth_tier: DepthTier::Bbo,
                min_net_spread_bps: dec!(3.5),
                order_notional_usd: dec!(1200),
                maker_timeout_ms: 0,
                twap_slice_usd: dec!(1200),
                max_breakeven_days: dec!(1.0),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: dec!(82.0),
                ..Default::default()
            },
            StrategyInstance {
                instance_id: "inst-wick-dislocation-sniper".to_string(),
                name: "Anchor-Target Wick & Dislocation Sniper".to_string(),
                archetype: StrategyArchetype::DislocationWickSniper,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                allocated_capital_usd: dec!(8000),
                symbols: vec![
                    "SOL/USDT".to_string(),
                    "ETH/USDT".to_string(),
                    "ARB/USDT".to_string(),
                ],
                account_ids: vec![
                    "bn-main".to_string(),
                    "okx-uta-01".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                primary_account_id: Some("bn-main".to_string()),
                target_account_ids: vec![
                    "okx-uta-01".to_string(),
                    "bybit-uta-01".to_string(),
                    "astralx-main".to_string(),
                    "hotcoin-main".to_string(),
                ],
                depth_tier: DepthTier::Bbo,
                min_net_spread_bps: dec!(160.0),
                order_notional_usd: dec!(800),
                maker_timeout_ms: 0,
                twap_slice_usd: dec!(800),
                max_breakeven_days: dec!(0.5),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: dec!(93.5),
                ..Default::default()
            },
        ];

        let mut i_guard = self.instances.write();
        for mut inst in default_instances {
            // 仅允许通过经济逻辑与低换手核验的核心 Alpha 默认进入 ProductionLive，其余一律默认 ShadowPaper（P1 #11）
            let eligible_live = crate::types::AlgorithmId::from_archetype_key(
                inst.archetype.as_key(),
            )
            .is_some_and(|algo| algo.default_live_eligible());
            inst.stage = if eligible_live {
                InstanceLifecycleStage::ProductionLive
            } else {
                InstanceLifecycleStage::ShadowPaper
            };
            i_guard.insert(inst.instance_id.clone(), inst);
        }
    }

    pub fn preset_templates() -> Vec<StrategyPresetTemplate> {
        vec![
            StrategyPresetTemplate {
                template_id: "tpl-conservative-carry".to_string(),
                title_zh: "稳健期现/双永续吃息模板 (UTA 推荐)".to_string(),
                title_en: "Conservative UTA Cash & Carry Yield".to_string(),
                description_zh: "自动筛选回本周期 ≤ 2.5 天且年化 ≥ 25% 的合约，TWAP 分批建仓并开启强平距离自动减仓保护。".to_string(),
                description_en: "Filters contracts with break-even <= 2.5 days & APR >= 25%, using TWAP entry slicing and liquidation auto-deleverage.".to_string(),
                archetype: StrategyArchetype::DerivativesFundingLifecycle,
                recommended_depth: DepthTier::Bbo,
                min_net_spread_bps: dec!(2.5),
                default_notional_usd: dec!(2000),
                risk_profile: "LOW_RISK".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-auto-graph-triangular".to_string(),
                title_zh: "单所有向图三角套利金丝雀模板 ($250 限额)".to_string(),
                title_en: "Auto-Graph Intra-Venue Triangular Canary ($250 Cap)".to_string(),
                description_zh: "在单一交易所内自动发现 BTC/ETH/SOL 现货三腿闭环（USDT->BTC->ETH/SOL->USDT），零跨所提币敞口，金丝雀实盘单笔硬限 $250。".to_string(),
                description_en: "Auto-discovers intra-exchange 3-leg closed spot loops across BTC/ETH/SOL pairs with zero cross-venue transfer risk and a $250 Canary cap.".to_string(),
                archetype: StrategyArchetype::AutoGraphTriangular,
                recommended_depth: DepthTier::L2Top5,
                min_net_spread_bps: dec!(2.0),
                default_notional_usd: dec!(250),
                risk_profile: "CANARY_LOW_RISK".to_string(),
                default_stage: InstanceLifecycleStage::CanaryLive,
                default_symbols: vec![
                    "BTC/USDT".to_string(),
                    "ETH/USDT".to_string(),
                    "ETH/BTC".to_string(),
                    "SOL/USDT".to_string(),
                    "SOL/BTC".to_string(),
                ],
            },
            StrategyPresetTemplate {
                template_id: "tpl-majors-bbo-ioc".to_string(),
                title_zh: "主流币 BBO 极速跨所吃单模板".to_string(),
                title_en: "Majors BBO Ultra-Low-Latency Spatial".to_string(),
                description_zh: "仅订阅 BTC/ETH/SOL 最优一档极速流 (BBO)，双腿并发 IOC 滑点保护单 + 库存偏斜自动纠偏。".to_string(),
                description_en: "Subscribes to BBO tick-by-tick streams on majors with dual IOC limit protection and dynamic inventory skew bias.".to_string(),
                archetype: StrategyArchetype::SpatialTakerTaker,
                recommended_depth: DepthTier::Bbo,
                min_net_spread_bps: dec!(4.0),
                default_notional_usd: dec!(1500),
                risk_profile: "BALANCED".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-alt-maker-taker".to_string(),
                title_zh: "山寨币主从挂单对冲模板 (Maker-Taker)".to_string(),
                title_en: "Altcoin Lead-Lag Maker-Taker".to_string(),
                description_zh: "在从属所挂 Post-Only 享低费率/返佣，高波动自动撤单，成交后毫秒级在主导所 IOC 对冲。".to_string(),
                description_en: "Rests Post-Only limit orders on follower venue for maker rebates, auto-cancels on volatility spikes, and hedges instantly.".to_string(),
                archetype: StrategyArchetype::SpatialMakerTaker,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(2.2),
                default_notional_usd: dec!(800),
                risk_profile: "MODERATE".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-dislocation-wick-sniper".to_string(),
                title_zh: "主从盘价格脱钩与插针回归狙击模板".to_string(),
                title_en: "Anchor-Target Wick & Dislocation Sniper".to_string(),
                description_zh: "以 Binance+OKX 双大所共识价为标尺，专门捕捉薄流动性所 1.6%~12% 插针错价，强制校验充提开放并秒开大所合约反向锁仓。".to_string(),
                description_en: "Snipes 1.6%~12% flash-wick & stale-quote dislocations against Binance+OKX dual-anchor consensus, enforcing open-wallet checks and instant 1x Perp delta-lock.".to_string(),
                archetype: StrategyArchetype::DislocationWickSniper,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(160.0),
                default_notional_usd: dec!(800),
                risk_profile: "HIGH_ALPHA_HEDGED".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-cross-perp-funding".to_string(),
                title_zh: "跨所双永续资金费率差套利模板 (高频机会推荐)".to_string(),
                title_en: "Cross-Venue Dual-Perp Funding Differential".to_string(),
                description_zh: "在负费率/低费率交易所做多永续 + 在正费率/高费率交易所做空永续，多空双向吃息，双腿合约低手续费且无需现货底仓。".to_string(),
                description_en: "Longs Perp on negative/low-funding venue and shorts Perp on positive/high-funding venue to capture funding spread on both legs.".to_string(),
                archetype: StrategyArchetype::CrossPerpFundingArb,
                recommended_depth: DepthTier::Bbo,
                min_net_spread_bps: dec!(1.8),
                default_notional_usd: dec!(1200),
                risk_profile: "LOW_RISK".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-perp-spatial-ioc".to_string(),
                title_zh: "跨所双永续极速价差套利模板 (免底仓低手续费)".to_string(),
                title_en: "Cross-Venue Dual-Perp Spatial Arbitrage".to_string(),
                description_zh: "双边均使用永续合约并发吃单，总手续费仅约 10 bps（比跨所现货省 60%+），无需预先在各所囤币即可双向捕捉山寨币滞后价差。".to_string(),
                description_en: "Executes concurrent Perp Long + Perp Short across exchanges with ~60% lower fee hurdle than Spot and zero pre-funded coin inventory.".to_string(),
                archetype: StrategyArchetype::PerpSpatialTaker,
                recommended_depth: DepthTier::L2Top5,
                min_net_spread_bps: dec!(2.0),
                default_notional_usd: dec!(1000),
                risk_profile: "BALANCED".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-perp-basis-zscore".to_string(),
                title_zh: "跨所永续基差 Z-Score 均值回归模板".to_string(),
                title_en: "Cross-Perp Spread Z-Score Mean-Reversion".to_string(),
                description_zh: "实时跟踪各交易所永续价差滚动均值与标准差，当 Z-Score ≥ 2.2 发生统计偏离时反向双边锁仓，回归均值落袋。".to_string(),
                description_en: "Tracks rolling Perp spread mean and std-dev across exchanges, entering delta-neutral trades when Z-Score >= 2.2.".to_string(),
                archetype: StrategyArchetype::PerpBasisMeanReversion,
                recommended_depth: DepthTier::L2Top5,
                min_net_spread_bps: dec!(2.0),
                default_notional_usd: dec!(1000),
                risk_profile: "MODERATE".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-stablecoin-bridge-fx".to_string(),
                title_zh: "稳定币桥梁隐含汇率套利模板 (USDC/FDUSD 低费环)".to_string(),
                title_en: "Zero/Low-Fee Stablecoin Bridge Implied FX".to_string(),
                description_zh: "利用交易所 USDC/USDT、FDUSD/USDT 零费或超低费稳定币通道，捕捉同一币种在 USDT 与 USDC/FDUSD 计价盘之间的隐含汇率滞后。".to_string(),
                description_en: "Exploits implied FX lag between USDT and USDC/FDUSD spot books using zero/low-fee stablecoin conversion legs.".to_string(),
                archetype: StrategyArchetype::StablecoinBridgeFx,
                recommended_depth: DepthTier::L2Top5,
                min_net_spread_bps: dec!(1.2),
                default_notional_usd: dec!(1200),
                risk_profile: "LOW_RISK".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: vec![
                    "USDC/USDT".to_string(),
                    "BTC/USDT".to_string(),
                    "BTC/USDC".to_string(),
                    "ETH/USDT".to_string(),
                    "ETH/USDC".to_string(),
                ],
            },
            StrategyPresetTemplate {
                template_id: "tpl-vip-volume-assist".to_string(),
                title_zh: "VIP 晋升刷量与零提币费跨所搬仓模板".to_string(),
                title_en: "VIP Volume Farming & Zero-Fee Rebalancer".to_string(),
                description_zh: "在严格日手续费预算上限内捕捉微利/保本价差，安全冲刺交易所 VIP 费率等级或平衡跨所头寸。".to_string(),
                description_en: "Executes near-zero spread routes within a strict daily fee burn budget to unlock higher VIP tiers or migrate inventory.".to_string(),
                archetype: StrategyArchetype::VipVolumeRebalanceAssist,
                recommended_depth: DepthTier::Bbo,
                min_net_spread_bps: dec!(-0.2),
                default_notional_usd: dec!(1000),
                risk_profile: "UTILITY".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-xs-momentum".to_string(),
                title_zh: "量化多空截面强弱对冲模板 (VIP0 友好)".to_string(),
                title_en: "Quant Cross-Sectional L/S Momentum Basket".to_string(),
                description_zh: "按风险调整动量 + 盘口支撑 - 资金费率拥挤度对全市场永续合约截面打分，等市值做多最强币 + 做空最弱币剥离大盘涨跌风险。".to_string(),
                description_en: "Scores all Perp pairs by risk-adjusted momentum, L2 support, and funding crowding, pairing equal-notional Long Strongest + Short Weakest.".to_string(),
                archetype: StrategyArchetype::QuantCrossSectionalMomentum,
                recommended_depth: DepthTier::Bbo,
                min_net_spread_bps: dec!(8.0),
                default_notional_usd: dec!(1000),
                risk_profile: "MARKET_NEUTRAL_QUANT".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-obi-reversal".to_string(),
                title_zh: "量化微观盘口失衡与超调反转模板".to_string(),
                title_en: "Quant Microstructure OBI & Z-Score Reversal".to_string(),
                description_zh: "捕捉 5 分钟 Z-Score ≥ 2.15 短时极端急跌/急拉且前 10 档逆向挂单墙开始吸收抛压的高盈亏比均值回归信号。".to_string(),
                description_en: "Captures short-term Z-Score >= 2.15 oversold/overbought extremes confirmed by L2 Top-10 orderbook absorption.".to_string(),
                archetype: StrategyArchetype::QuantMicroObiReversal,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(6.0),
                default_notional_usd: dec!(1000),
                risk_profile: "MEAN_REVERSION_QUANT".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-vol-breakout".to_string(),
                title_zh: "量化波动率通道突破与跨所共振 CTA 模板".to_string(),
                title_en: "Quant Volatility Channel Breakout CTA".to_string(),
                description_zh: "突破 15 分钟高低波动率通道且多交易所共振、盘口顺向推力确认、资金费率未过热时顺势开仓，单笔空间覆盖普通账户费率。".to_string(),
                description_en: "Enters on 15m volatility channel breakouts confirmed by multi-venue consensus, orderbook thrust, and uncrowded funding.".to_string(),
                archetype: StrategyArchetype::QuantVolatilityBreakout,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(8.0),
                default_notional_usd: dec!(1000),
                risk_profile: "DIRECTIONAL_CTA".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-ml-gbdt".to_string(),
                title_zh: "量化机器学习自进化 GBDT 模板".to_string(),
                title_en: "Quant Self-Evolving Histogram GBDT ML".to_string(),
                description_zh: "服务端纯 Rust 流式训练 17 维微观特征直方图梯度提升树，仅在 15m 隔离带样本外盲测扣费净利为正时自动热更新发单。".to_string(),
                description_en: "Pure-Rust streaming Histogram GBDT trained on 17 microstructure features, hot-loaded only after passing Purged Walk-Forward OOS net-edge gates.".to_string(),
                archetype: StrategyArchetype::QuantSelfEvolvingMl,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(6.0),
                default_notional_usd: dec!(1000),
                risk_profile: "AUTO_ML_OOS_GATED".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-hl-cascade".to_string(),
                title_zh: "Hyperliquid 链上强平瀑布与 1h 拥挤反转模板".to_string(),
                title_en: "Hyperliquid On-Chain Liquidation Cascade & Squeeze".to_string(),
                description_zh: "实时监测 Hyperliquid 链上透明持仓量（OI）1 分钟骤降洗盘与 1 小时极端资金费拥挤踩踏，结合盘口吸收与 30m 追踪止盈捕捉强平瀑布反转。".to_string(),
                description_en: "Monitors Hyperliquid on-chain Open Interest flushes and 1-hour extreme funding crowding to snipe liquidation cascade reversals with a 30m trailing stop.".to_string(),
                archetype: StrategyArchetype::QuantOnchainLiquidationCascade,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(6.0),
                default_notional_usd: dec!(500),
                risk_profile: "ONCHAIN_CASCADE_ALPHA".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: vec![
                    "BTC/USDT".to_string(),
                    "ETH/USDT".to_string(),
                    "SOL/USDT".to_string(),
                    "XRP/USDT".to_string(),
                    "DOGE/USDT".to_string(),
                    "SUI/USDT".to_string(),
                ],
            },
            StrategyPresetTemplate {
                template_id: "tpl-lead-lag-maker-basis-mr".to_string(),
                title_zh: "主所领航-从所被动基差回归做市模板 (HL 1.5bps 挂单 × BN 4.5ms 对冲)".to_string(),
                title_en: "Lead-Lag Passive Maker Basis Mean-Reversion (GLFT + Cross-Perp)".to_string(),
                description_zh: "在 Hyperliquid/从所基差 Z-Score ≥ 2.0 偏离时挂 Post-Only 被动单赚 1.5 bps 低费率，成交后 4.5ms 极速在币安对冲锁仓，基差回归 82% 自动平仓并扣除四腿全周期费用。".to_string(),
                description_en: "Rests Post-Only Maker on lagging/on-chain Perp at Z-Score >= 2.0, hedges instantly on leader Perp, and auto-unwinds on 82% basis reversion after full 4-leg fees.".to_string(),
                archetype: StrategyArchetype::LeadLagMakerBasisMr,
                recommended_depth: DepthTier::L2Top5,
                min_net_spread_bps: dec!(2.0),
                default_notional_usd: dec!(400),
                risk_profile: "HIGH_WINRATE_MARKET_NEUTRAL".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-funding-snapback".to_string(),
                title_zh: "整点资金费结算瞬时回吐捕捉模板 (T+5s..T+210s)".to_string(),
                title_en: "Post-Funding Settlement Harvester Unwind Snapback".to_string(),
                description_zh: "锁定 1h/8h 极端拥挤资金费合约在整点结算后 5 秒至 3.5 分钟内套息盘集中平仓引发的瞬时回吐，由五档 OFI 与 15s 动量确认后进场。".to_string(),
                description_en: "Captures post-settlement T+5s..T+210s harvester unwind snapbacks on crowded funding contracts confirmed by 5-level OFI and 15s impulse.".to_string(),
                archetype: StrategyArchetype::QuantFundingSnapback,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(6.0),
                default_notional_usd: dec!(800),
                risk_profile: "EVENT_DRIVEN_SNAPBACK".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-ofi-lead-lag".to_string(),
                title_zh: "开源经典 CKS 多档订单流与主从领航模板 (OFI + VAMP)".to_string(),
                title_en: "Cont-Kukanov-Stoikov Multi-Level OFI & VAMP Lead-Lag".to_string(),
                description_zh: "融合 Cont-Kukanov-Stoikov (2014) 多档订单流失衡 (OFI)、hftbacktest VAMP 微观价格偏移与币安-Hyperliquid 跨所领航滞后因子捕捉 5 分钟微观脉冲。".to_string(),
                description_en: "Combines Cont-Kukanov-Stoikov multi-level OFI, hftbacktest VAMP microprice pressure, and Binance-to-Hyperliquid cross-venue lag.".to_string(),
                archetype: StrategyArchetype::QuantOfiLeadLag,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(6.5),
                default_notional_usd: dec!(800),
                risk_profile: "OPEN_SOURCE_MICROSTRUCTURE".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-adaptive-grid".to_string(),
                title_zh: "震荡市 ATR 动态波动率熔断网格模板 (Post-Only Maker)".to_string(),
                title_en: "Adaptive ATR Volatility Range Grid with Trend Circuit-Breaker".to_string(),
                description_zh: "围绕滚动波动率自适应拉开上下轨网格间距，全程以 Post-Only 被动 Maker 挂单吃双边震荡差价，一旦检测到趋势破位、BTC 急变或 GBDT 毒流立即硬熔断止损不扛单。".to_string(),
                description_en: "Dynamic ATR range Maker grid quoting passive Post-Only borders with immediate hard circuit-breaker and stop-loss on trend breakouts.".to_string(),
                archetype: StrategyArchetype::QuantAdaptiveGrid,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(5.5),
                default_notional_usd: dec!(600),
                risk_profile: "RANGING_MAKER_GRID".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-pair-mr".to_string(),
                title_zh: "震荡市同板块协整配对统计均值回归模板 (Pair Stat-Arb)".to_string(),
                title_en: "Cointegrated Sector Pair Z-Score Mean-Reversion Stat-Arb".to_string(),
                description_zh: "在同一交易所永续账户内对同板块高相关性双币对（如 OP/ARB、SOL/AVAX、ETH/BTC、UNI/AAVE）做 Beta 配平多空对冲，剥离大盘暴涨暴跌风险，专吃 40~120bps 相对强弱回归。".to_string(),
                description_en: "Beta-adjusted same-venue Long/Short cointegrated sector pair statistical arbitrage immune to macro directional wicks.".to_string(),
                archetype: StrategyArchetype::QuantPairMeanReversion,
                recommended_depth: DepthTier::Bbo,
                min_net_spread_bps: dec!(6.0),
                default_notional_usd: dec!(800),
                risk_profile: "MARKET_NEUTRAL_PAIR_MR".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: vec![
                    "OP/USDT".to_string(),
                    "ARB/USDT".to_string(),
                    "SOL/USDT".to_string(),
                    "AVAX/USDT".to_string(),
                    "ETH/USDT".to_string(),
                    "BTC/USDT".to_string(),
                ],
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-bb-limit-fade".to_string(),
                title_zh: "震荡市通道极值与十档挂单墙被动接针反转模板".to_string(),
                title_en: "Bollinger Extreme & L2 Wall Absorption Passive Limit Fade".to_string(),
                description_zh: "仅在主流高流动性币对价格触及 5m 布林外轨极值（±2.30σ）且十档盘口出现厚实被动吸收墙时，以 Post-Only 被动限价在针尖接单，采用 30m 持仓窗口、-50bps 防扫损止损与 +20bps 移动锁利博取均值回归。".to_string(),
                description_en: "Passive Post-Only limit fade on liquid majors at ±2.30σ channel extremes with 10-level L2 wall absorption, 30m horizon, -50bps anti-sweep stop, and +20bps trailing lock-in.".to_string(),
                archetype: StrategyArchetype::QuantBollingerLimitFade,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(6.0),
                default_notional_usd: dec!(600),
                risk_profile: "PASSIVE_EXTREME_FADE".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: vec![
                    "ETH/USDT".to_string(),
                    "SOL/USDT".to_string(),
                    "XRP/USDT".to_string(),
                    "LTC/USDT".to_string(),
                    "BCH/USDT".to_string(),
                    "LINK/USDT".to_string(),
                ],
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-as-mm".to_string(),
                title_zh: "震荡市 Avellaneda-Stoikov 库存偏斜被动做市模板".to_string(),
                title_en: "Avellaneda-Stoikov Inventory-Skewed Calm-Regime Passive MM".to_string(),
                description_zh: "在低毒流平静震荡期按 Avellaneda-Stoikov 保留价公式结合账户实时净库存自动倾斜 Post-Only 挂单方向，吃盘口点差与微均值回归并使净库存自然收敛归零。".to_string(),
                description_en: "Avellaneda-Stoikov reservation-price passive Post-Only market making in low-toxic-flow regimes with automatic inventory mean-reversion.".to_string(),
                archetype: StrategyArchetype::QuantAsMarketMaker,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(4.5),
                default_notional_usd: dec!(500),
                risk_profile: "INVENTORY_SKEWED_MM".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-mtf-cta".to_string(),
                title_zh: "中周期多周期趋势共振与 Chandelier 追踪止盈 CTA 模板".to_string(),
                title_en: "Multi-Timeframe Trend & Chandelier Trailing CTA".to_string(),
                description_zh: "基于严格 15m>1h≥4h EMA 同向排列、Kaufman 效率比（ER ≥ 0.46）过滤震荡假突破与 30m Donchian+15m/5m 联合确认入场，采用 Chandelier 追踪止盈锁定主升/主跌波段。".to_string(),
                description_en: "Strict 15m/1h/4h EMA alignment with Kaufman ER >= 0.46 chop filter, conjunctive 30m Donchian + 15m/5m momentum confirmation, and Chandelier trailing stop.".to_string(),
                archetype: StrategyArchetype::QuantMtfTrendTrailing,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(12.0),
                default_notional_usd: dec!(500),
                risk_profile: "SWING_TRAILING_CTA".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: vec![
                    "BTC/USDT".to_string(),
                    "ETH/USDT".to_string(),
                    "SOL/USDT".to_string(),
                    "XRP/USDT".to_string(),
                    "LINK/USDT".to_string(),
                    "DOGE/USDT".to_string(),
                ],
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-oi-squeeze".to_string(),
                title_zh: "中周期 OI 持仓异动与资金费率逼空/踩踏模板".to_string(),
                title_en: "Medium-Horizon OI & Funding Squeeze Swing".to_string(),
                description_zh: "捕捉 15m/1h 持仓量（OI）异常放大与资金费率/预言机溢价极度拥挤时的双向逼空或踩踏主浪，并配备 Chandelier 追踪止盈与硬止损。".to_string(),
                description_en: "Captures 15m-1h OI expansion + crowded funding/oracle premium divergence squeezes with Chandelier trailing stop.".to_string(),
                archetype: StrategyArchetype::QuantOiFundingSqueeze,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(12.0),
                default_notional_usd: dec!(500),
                risk_profile: "OI_SQUEEZE_SWING".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
            StrategyPresetTemplate {
                template_id: "tpl-quant-cvd-div".to_string(),
                title_zh: "中周期 CVD 主动成交吸收背离被动接针模板（Maker）".to_string(),
                title_en: "CVD Absorption Divergence Passive Maker Swing".to_string(),
                description_zh: "融合逐笔主动成交量差（CVD）16 分钟两段背离与十档挂单墙吸收信号，以 Post-Only 被动挂单（仅 1.5bps 费率）低成本潜伏并配合追踪止盈扩大盈亏比。".to_string(),
                description_en: "Combines 16m active taker CVD absorption divergence with 10-level L2 walls, entering via Post-Only Maker with Chandelier trailing stop.".to_string(),
                archetype: StrategyArchetype::QuantCvdAbsorptionDivergence,
                recommended_depth: DepthTier::L2Top20,
                min_net_spread_bps: dec!(8.0),
                default_notional_usd: dec!(500),
                risk_profile: "CVD_PASSIVE_SWING".to_string(),
                default_stage: default_preset_stage(),
                default_symbols: default_preset_symbols(),
            },
        ]
    }


    /// 一键部署多算法全币池影子观测矩阵：自动从已同步上架目录筛选高活跃多所共同交易对，开启币对规则并部署 `ShadowPaper` 零下单观测实例（Write-Through 传播错误）。
    pub fn deploy_observation_matrix(
        &self,
        catalog: &crate::catalog::InstrumentCatalog,
        registry: &AccountRegistry,
        max_usdt_pairs: usize,
    ) -> anyhow::Result<ObservationMatrixDeployReport> {
        let enabled_accounts = registry.list();
        let active_accs: Vec<&crate::accounts::ExchangeAccount> =
            enabled_accounts.iter().filter(|a| a.enabled).collect();
        let all_acc_ids: Vec<String> = active_accs.iter().map(|a| a.account_id.clone()).collect();

        let primary_acc_id = active_accs
            .iter()
            .min_by_key(|a| exchange_anchor_rank(a.exchange))
            .map(|a| a.account_id.clone());
        let target_acc_ids: Vec<String> = active_accs
            .iter()
            .filter(|a| Some(a.account_id.as_str()) != primary_acc_id.as_deref())
            .map(|a| a.account_id.clone())
            .collect();

        let usdt_symbols = self.populate_multi_venue_usdt_rules(
            catalog,
            &active_accs,
            max_usdt_pairs.clamp(8, 36),
        )?;
        let cross_symbols = self.populate_cross_and_stable_bridge_rules(catalog, &active_accs)?;

        let mut tri_symbols = usdt_symbols.clone();
        for c in &cross_symbols {
            if !tri_symbols.contains(c) {
                tri_symbols.push(c.clone());
            }
        }

        let instances_deployed = self.upsert_observation_shadow_instances(
            &usdt_symbols,
            &tri_symbols,
            &all_acc_ids,
            primary_acc_id,
            &target_acc_ids,
        )?;

        Ok(ObservationMatrixDeployReport {
            usdt_symbols_activated: usdt_symbols,
            cross_and_stable_symbols_activated: cross_symbols,
            observation_instances_deployed: instances_deployed,
        })
    }

    pub(super) fn populate_multi_venue_usdt_rules(
        &self,
        catalog: &crate::catalog::InstrumentCatalog,
        active_accs: &[&crate::accounts::ExchangeAccount],
        max_usdt_pairs: usize,
    ) -> anyhow::Result<Vec<String>> {
        const FALLBACK_USDT_PAIRS: &[&str] = &[
            "BTC/USDT",
            "ETH/USDT",
            "SOL/USDT",
            "HYPE/USDT",
            "PAXG/USDT",
            "BNB/USDT",
            "XRP/USDT",
            "DOGE/USDT",
            "SUI/USDT",
            "ARB/USDT",
            "AVAX/USDT",
            "LINK/USDT",
            "ADA/USDT",
            "LTC/USDT",
            "DOT/USDT",
            "NEAR/USDT",
            "APT/USDT",
            "OP/USDT",
            "TRX/USDT",
            "TON/USDT",
            "FIL/USDT",
            "ATOM/USDT",
            "UNI/USDT",
            "BCH/USDT",
            "PEPE/USDT",
            "WIF/USDT",
        ];

        let recommended = catalog.recommend_multi_venue_active_pairs(2, max_usdt_pairs);
        let mut target_syms: Vec<String> = if recommended.len() >= 6 {
            recommended.into_iter().map(|r| r.symbol).collect()
        } else {
            FALLBACK_USDT_PAIRS
                .iter()
                .take(max_usdt_pairs)
                .map(|s| (*s).to_string())
                .collect()
        };
        for cross_asset in ["PAXG/USDT", "HYPE/USDT"] {
            if !target_syms.iter().any(|s| s == cross_asset) {
                target_syms.push(cross_asset.to_string());
            }
        }

        let mut activated = Vec::with_capacity(target_syms.len());
        for sym in target_syms {
            let (spot_ids, perp_ids) =
                Self::resolve_listed_accounts_for_symbol(catalog, active_accs, &sym);
            if spot_ids.is_empty() && perp_ids.is_empty() {
                continue;
            }
            let is_major = matches!(
                sym.as_str(),
                "BTC/USDT" | "ETH/USDT" | "SOL/USDT" | "BNB/USDT"
            );
            let rule = match self.get_rule(&sym) {
                Some(mut existing) => {
                    existing.enabled = true;
                    existing.spot_account_ids = spot_ids;
                    existing.perp_account_ids = perp_ids;
                    existing
                }
                None => SymbolRoutingRule {
                    symbol: sym.clone(),
                    enabled: true,
                    category_tag: if is_major { "MAJOR" } else { "ALTCOIN" }.to_string(),
                    spot_account_ids: spot_ids,
                    perp_account_ids: perp_ids,
                    blocked_directions: Vec::new(),
                    depth_tier_override: Some(DepthTier::Bbo),
                    min_net_spread_bps_override: None,
                    max_order_usd_override: Some(if is_major { dec!(2500) } else { dec!(1000) }),
                    slippage_bps_override: None,
                    version: 1,
                },
            };
            self.upsert_rule_cas(rule, None)?;
            activated.push(sym);
        }
        Ok(activated)
    }

    pub(super) fn populate_cross_and_stable_bridge_rules(
        &self,
        catalog: &crate::catalog::InstrumentCatalog,
        active_accs: &[&crate::accounts::ExchangeAccount],
    ) -> anyhow::Result<Vec<String>> {
        const BRIDGE_AND_CROSS_PAIRS: &[(&str, &str)] = &[
            ("ETH/BTC", "CROSS"),
            ("SOL/BTC", "CROSS"),
            ("SOL/ETH", "CROSS"),
            ("XRP/BTC", "CROSS"),
            ("BNB/BTC", "CROSS"),
            ("USDC/USDT", "STABLE_FX"),
            ("FDUSD/USDT", "STABLE_FX"),
            ("BTC/USDC", "STABLE_FX"),
            ("ETH/USDC", "STABLE_FX"),
            ("SOL/USDC", "STABLE_FX"),
            ("BTC/FDUSD", "STABLE_FX"),
            ("ETH/FDUSD", "STABLE_FX"),
            ("SOL/FDUSD", "STABLE_FX"),
        ];

        let mut activated = Vec::new();
        for &(sym, category) in BRIDGE_AND_CROSS_PAIRS {
            let (spot_ids, _) = Self::resolve_listed_accounts_for_symbol(catalog, active_accs, sym);
            if spot_ids.is_empty() {
                continue;
            }
            let rule = match self.get_rule(sym) {
                Some(mut existing) => {
                    existing.enabled = true;
                    existing.spot_account_ids = spot_ids;
                    existing
                }
                None => SymbolRoutingRule {
                    symbol: sym.to_string(),
                    enabled: true,
                    category_tag: category.to_string(),
                    spot_account_ids: spot_ids,
                    perp_account_ids: Vec::new(),
                    blocked_directions: Vec::new(),
                    depth_tier_override: Some(DepthTier::Bbo),
                    min_net_spread_bps_override: None,
                    max_order_usd_override: Some(dec!(1500)),
                    slippage_bps_override: None,
                    version: 1,
                },
            };
            self.upsert_rule_cas(rule, None)?;
            activated.push(sym.to_string());
        }
        Ok(activated)
    }

    pub(super) fn resolve_listed_accounts_for_symbol(
        catalog: &crate::catalog::InstrumentCatalog,
        active_accs: &[&crate::accounts::ExchangeAccount],
        symbol: &str,
    ) -> (Vec<String>, Vec<String>) {
        let mut spot_ids = Vec::new();
        let mut perp_ids = Vec::new();
        for acc in active_accs {
            if catalog.is_pair_listed(acc.exchange, symbol, InstrumentType::Spot) {
                spot_ids.push(acc.account_id.clone());
            }
            if symbol.ends_with("/USDT")
                && catalog.is_pair_listed(acc.exchange, symbol, InstrumentType::Perp)
            {
                perp_ids.push(acc.account_id.clone());
            }
        }
        (spot_ids, perp_ids)
    }

    pub(super) fn upsert_observation_shadow_instances(
        &self,
        usdt_symbols: &[String],
        tri_symbols: &[String],
        all_acc_ids: &[String],
        primary_acc_id: Option<String>,
        target_acc_ids: &[String],
    ) -> anyhow::Result<Vec<String>> {
        struct ObservationSeedSpec<'a> {
            id: &'a str,
            name: &'a str,
            archetype: StrategyArchetype,
            symbols: &'a [String],
            min_bps: Decimal,
            notional_usd: Decimal,
        }

        let specs = [
            ObservationSeedSpec {
                id: "obs-spatial-spot",
                name: "观测-跨所现货双吃 (Spot Taker)",
                archetype: StrategyArchetype::SpatialTakerTaker,
                symbols: usdt_symbols,
                min_bps: dec!(3.0),
                notional_usd: dec!(800),
            },
            ObservationSeedSpec {
                id: "obs-maker-taker",
                name: "观测-主从被动挂单对冲 (Maker-Taker)",
                archetype: StrategyArchetype::SpatialMakerTaker,
                symbols: usdt_symbols,
                min_bps: dec!(1.8),
                notional_usd: dec!(800),
            },
            ObservationSeedSpec {
                id: "obs-perp-spatial",
                name: "观测-跨所双永续极速价差 (Dual-Perp)",
                archetype: StrategyArchetype::PerpSpatialTaker,
                symbols: usdt_symbols,
                min_bps: dec!(1.8),
                notional_usd: dec!(800),
            },
            ObservationSeedSpec {
                id: "obs-perp-basis-mr",
                name: "观测-永续基差 Z-Score 均值回归",
                archetype: StrategyArchetype::PerpBasisMeanReversion,
                symbols: usdt_symbols,
                min_bps: dec!(2.0),
                notional_usd: dec!(800),
            },
            ObservationSeedSpec {
                id: "obs-spot-funding",
                name: "观测-同所期现吃资金费 (Spot-Perp)",
                archetype: StrategyArchetype::DerivativesFundingLifecycle,
                symbols: usdt_symbols,
                min_bps: dec!(2.0),
                notional_usd: dec!(1000),
            },
            ObservationSeedSpec {
                id: "obs-cross-perp-funding",
                name: "观测-跨所双永续资金费率差",
                archetype: StrategyArchetype::CrossPerpFundingArb,
                symbols: usdt_symbols,
                min_bps: dec!(1.5),
                notional_usd: dec!(1000),
            },
            ObservationSeedSpec {
                id: "obs-auto-triangular",
                name: "观测-单所三币种汇率闭环",
                archetype: StrategyArchetype::AutoGraphTriangular,
                symbols: tri_symbols,
                min_bps: dec!(2.2),
                notional_usd: dec!(1000),
            },
            ObservationSeedSpec {
                id: "obs-stablecoin-bridge",
                name: "观测-稳定币桥梁隐含汇率 (USDC/FDUSD)",
                archetype: StrategyArchetype::StablecoinBridgeFx,
                symbols: tri_symbols,
                min_bps: dec!(1.0),
                notional_usd: dec!(1000),
            },
            ObservationSeedSpec {
                id: "obs-dislocation-wick",
                name: "观测-主从盘异常插针与脱钩狙击",
                archetype: StrategyArchetype::DislocationWickSniper,
                symbols: usdt_symbols,
                min_bps: dec!(140.0),
                notional_usd: dec!(600),
            },
            ObservationSeedSpec {
                id: "obs-quant-xs-momentum",
                name: "观测-量化多空截面强弱对冲 (L/S Alpha)",
                archetype: StrategyArchetype::QuantCrossSectionalMomentum,
                symbols: usdt_symbols,
                min_bps: dec!(8.0),
                notional_usd: dec!(1000),
            },
            ObservationSeedSpec {
                id: "obs-quant-obi-reversal",
                name: "观测-量化微观盘口失衡反转 (OBI+ZScore)",
                archetype: StrategyArchetype::QuantMicroObiReversal,
                symbols: usdt_symbols,
                min_bps: dec!(6.0),
                notional_usd: dec!(1000),
            },
            ObservationSeedSpec {
                id: "obs-quant-vol-breakout",
                name: "观测-量化波动率突破共振 CTA",
                archetype: StrategyArchetype::QuantVolatilityBreakout,
                symbols: usdt_symbols,
                min_bps: dec!(8.0),
                notional_usd: dec!(1000),
            },
            ObservationSeedSpec {
                id: "obs-quant-ml-gbdt",
                name: "观测-量化机器学习自进化 GBDT",
                archetype: StrategyArchetype::QuantSelfEvolvingMl,
                symbols: usdt_symbols,
                min_bps: dec!(6.0),
                notional_usd: dec!(1000),
            },
            ObservationSeedSpec {
                id: "obs-quant-hl-cascade",
                name: "观测-Hyperliquid 链上强平瀑布反转",
                archetype: StrategyArchetype::QuantOnchainLiquidationCascade,
                symbols: usdt_symbols,
                min_bps: dec!(6.0),
                notional_usd: dec!(1000),
            },
            ObservationSeedSpec {
                id: "obs-lead-maker-basis-mr",
                name: "观测-主所领航从所被动基差回归 (HL挂单×BN对冲)",
                archetype: StrategyArchetype::LeadLagMakerBasisMr,
                symbols: usdt_symbols,
                min_bps: dec!(2.0),
                notional_usd: dec!(800),
            },
            ObservationSeedSpec {
                id: "obs-quant-funding-snapback",
                name: "观测-整点资金费结算瞬时回吐",
                archetype: StrategyArchetype::QuantFundingSnapback,
                symbols: usdt_symbols,
                min_bps: dec!(6.0),
                notional_usd: dec!(1000),
            },
            ObservationSeedSpec {
                id: "obs-quant-ofi-lead-lag",
                name: "观测-开源 CKS 多档订单流与主从领航 (OFI)",
                archetype: StrategyArchetype::QuantOfiLeadLag,
                symbols: usdt_symbols,
                min_bps: dec!(6.5),
                notional_usd: dec!(1000),
            },
            ObservationSeedSpec {
                id: "obs-quant-adaptive-grid",
                name: "观测-震荡 ATR 动态波动率熔断网格",
                archetype: StrategyArchetype::QuantAdaptiveGrid,
                symbols: usdt_symbols,
                min_bps: dec!(5.5),
                notional_usd: dec!(800),
            },
            ObservationSeedSpec {
                id: "obs-quant-pair-mr",
                name: "观测-震荡同板块协整配对均值回归",
                archetype: StrategyArchetype::QuantPairMeanReversion,
                symbols: usdt_symbols,
                min_bps: dec!(6.0),
                notional_usd: dec!(1000),
            },
            ObservationSeedSpec {
                id: "obs-quant-bb-limit-fade",
                name: "观测-震荡通道极值挂单墙被动接针",
                archetype: StrategyArchetype::QuantBollingerLimitFade,
                symbols: usdt_symbols,
                min_bps: dec!(6.0),
                notional_usd: dec!(800),
            },
            ObservationSeedSpec {
                id: "obs-quant-as-mm",
                name: "观测-震荡 A-S 库存偏斜被动做市",
                archetype: StrategyArchetype::QuantAsMarketMaker,
                symbols: usdt_symbols,
                min_bps: dec!(4.5),
                notional_usd: dec!(800),
            },
            ObservationSeedSpec {
                id: "obs-quant-mtf-cta",
                name: "观测-波段多周期趋势追踪 CTA",
                archetype: StrategyArchetype::QuantMtfTrendTrailing,
                symbols: usdt_symbols,
                min_bps: dec!(12.0),
                notional_usd: dec!(800),
            },
            ObservationSeedSpec {
                id: "obs-quant-oi-squeeze",
                name: "观测-波段 OI 持仓与资金费逼空",
                archetype: StrategyArchetype::QuantOiFundingSqueeze,
                symbols: usdt_symbols,
                min_bps: dec!(12.0),
                notional_usd: dec!(800),
            },
            ObservationSeedSpec {
                id: "obs-quant-cvd-div",
                name: "观测-波段 CVD 主动成交吸收背离",
                archetype: StrategyArchetype::QuantCvdAbsorptionDivergence,
                symbols: usdt_symbols,
                min_bps: dec!(8.0),
                notional_usd: dec!(800),
            },
        ];

        let mut ids = Vec::with_capacity(specs.len());
        for sp in specs {
            if sp.symbols.is_empty() || all_acc_ids.is_empty() {
                continue;
            }
            if sp.archetype.is_cross_exchange()
                && (primary_acc_id.is_none() || target_acc_ids.is_empty())
            {
                continue;
            }
            let prev = self.instances.read().get(sp.id).cloned();
            let inst = StrategyInstance {
                instance_id: sp.id.to_string(),
                name: sp.name.to_string(),
                archetype: sp.archetype,
                stage: InstanceLifecycleStage::ShadowPaper,
                enabled: true,
                allocated_capital_usd: dec!(15000),
                symbols: sp.symbols.to_vec(),
                account_ids: all_acc_ids.to_vec(),
                primary_account_id: if sp.archetype.is_cross_exchange() {
                    primary_acc_id.clone()
                } else {
                    None
                },
                target_account_ids: if sp.archetype.is_cross_exchange() {
                    target_acc_ids.to_vec()
                } else {
                    Vec::new()
                },
                depth_tier: DepthTier::Bbo,
                min_net_spread_bps: sp.min_bps,
                order_notional_usd: sp.notional_usd,
                maker_timeout_ms: if sp.archetype == StrategyArchetype::SpatialMakerTaker {
                    2200
                } else {
                    0
                },
                twap_slice_usd: sp.notional_usd,
                max_breakeven_days: dec!(2.0),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: prev.as_ref().map_or(Decimal::ZERO, |p| p.realized_pnl_usd),
                trades_count: prev.as_ref().map_or(0, |p| p.trades_count),
                shadow_signals_count: prev.as_ref().map_or(0, |p| p.shadow_signals_count),
                alpha_decay_50ms_survival_pct: prev
                    .as_ref()
                    .map_or(dec!(90.0), |p| p.alpha_decay_50ms_survival_pct),
                max_loss_usd: prev.as_ref().map_or(Decimal::ZERO, |p| p.max_loss_usd),
                loss_protection_action: prev
                    .as_ref()
                    .map_or(LossProtectionAction::StopAndUnwind, |p| p.loss_protection_action),
                ..Default::default()
            };
            self.upsert_instance_cas(inst, None)?;
            ids.push(sp.id.to_string());
        }
        Ok(ids)
    }
}
