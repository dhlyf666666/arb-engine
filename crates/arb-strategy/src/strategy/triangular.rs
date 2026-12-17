//! 三币种有向图汇率闭环套利（`AutoGraphTriangular`）与显式稳定币脱锚/桥梁外汇套利（`StablecoinBridgeFx`）评估引擎。
//! 1. 彻底移除硬编码币安 `FDUSD 0 bps` / 稳定币 `1 bps` 促销费率覆盖，100% 遵循 `ExchangesConfig` 配置费率；
//! 2. 彻底移除 `.round_dp(6)` 价格截断，保留完整 `Decimal` / `price_tick` 精度（兼容 `PEPE/USDT`、`BONK/USDT`、`ETH/BTC`）；
//! 3. 顺序三角第 2 跳与第 3 跳严格扣减上一跳吃单手续费、预留 `+25 bps` `IocLimit` 冻结安全垫并按 `qty_step` 向下取整，确保中间资产动用绝不超过上一跳实收净额的 `100%`。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::{
    ExchangesConfig, SystemConfig, TriangularCycleConfig, TriangularStrategyConfig,
};
use crate::market::store::MarketStore;
use crate::plugin::{
    compute_matched_dual_leg_sizing, quantize_leg_price, quantize_leg_qty_floor, MarketSpecProvider,
    StrategyMarketSpec,
};
use crate::strategy::ArbitrageStrategy;
use crate::types::{
    split_symbol, AlgorithmId, ArbitrageOpportunity, ExchangeId, InstrumentType,
    OpportunityIntentKind, OrderBookSnapshot, PlannedLeg, Side, StrategyKind,
};

/// 稳定币桥梁汇率套利相对普通三币种循环的最低净利门槛折算系数。
const STABLE_BRIDGE_MIN_PROFIT_RATIO: Decimal = dec!(0.6);
/// 稳定币外汇套利允许的安全锚定汇率下限（低于 `0.97` 悲观熔断阻断）。
const MIN_SAFE_STABLECOIN_PEG: Decimal = dec!(0.9700);
/// 稳定币外汇套利允许的安全锚定汇率上限（高于 `1.03` 悲观熔断阻断）。
const MAX_SAFE_STABLECOIN_PEG: Decimal = dec!(1.0300);
/// 跨所稳定币直兑外汇套利默认扫描标准币对表。
const DIRECT_STABLECOIN_FX_PAIRS: [&str; 3] = ["USDC/USDT", "FDUSD/USDT", "DAI/USDT"];
/// 跨所稳定币直兑外汇套利允许的最大合理汇差上限（bps）。
const MAX_RATIONAL_STABLE_FX_SPREAD_BPS: Decimal = dec!(120.0);
/// 历史回放或离线单测按事件时间戳检索参考美元价格的最大新鲜度毫秒数。
const MAX_CAUSAL_USD_PRICE_AGE_MS: i64 = 120_000;
/// 顺序执行次跳买单时交易所 `IocLimit` 上浮 `+25 bps` 限价冻结乘数（`1.0025`）。
const SEQUENTIAL_IOC_BUY_FREEZE_FACTOR: Decimal = dec!(1.0025);
/// 基点换算常数 `10_000`。
const BPS_SCALE: Decimal = dec!(10000);

fn is_stablecoin_asset(asset: &str) -> bool {
    matches!(asset, "USDT" | "USDC" | "FDUSD" | "DAI")
}

/// 判断三腿闭环是否为「稳定币桥梁隐含汇率套利」（3 个顶点中至少包含 2 种稳定币）。
pub fn is_stablecoin_bridge_cycle(cycle: &TriangularCycleConfig) -> bool {
    let stable_cnt = [
        cycle.quote_asset.as_str(),
        cycle.intermediate_a.as_str(),
        cycle.intermediate_b.as_str(),
    ]
    .into_iter()
    .filter(|a| is_stablecoin_asset(a))
    .count();
    stable_cnt >= 2
}

fn find_connecting_pair(pair_set: &HashSet<String>, asset_x: &str, asset_y: &str) -> Option<String> {
    let forward = format!("{}/{}", asset_y, asset_x);
    if pair_set.contains(&forward) {
        return Some(forward);
    }
    let reverse = format!("{}/{}", asset_x, asset_y);
    if pair_set.contains(&reverse) {
        return Some(reverse);
    }
    None
}

/// 从可用现货交易对集合自动构建有向图，搜索所有闭合三腿汇率与稳定币桥梁环路。
pub fn discover_cycles_from_symbols(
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

    let mut chosen_by_triangle: HashMap<(String, String, String), (bool, TriangularCycleConfig)> =
        HashMap::new();
    for &q in anchor_quotes {
        let quote = q.trim().to_uppercase();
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
                let (Some(leg1), Some(leg2), Some(leg3)) = (
                    find_connecting_pair(&pair_set, &quote, a),
                    find_connecting_pair(&pair_set, a, b),
                    find_connecting_pair(&pair_set, &quote, b),
                ) else {
                    continue;
                };
                let is_canonical =
                    leg1 == format!("{}/{}", a, quote) && leg2 == format!("{}/{}", b, a);
                let (lo, hi) = if a < b {
                    (a.clone(), b.clone())
                } else {
                    (b.clone(), a.clone())
                };
                let tri_key = (quote.clone(), lo, hi);
                let cfg = TriangularCycleConfig {
                    name: format!("{}-{}-{}", quote, a, b),
                    quote_asset: quote.clone(),
                    intermediate_a: a.clone(),
                    intermediate_b: b.clone(),
                    leg1_symbol: leg1,
                    leg2_symbol: leg2,
                    leg3_symbol: leg3,
                };
                match chosen_by_triangle.get(&tri_key) {
                    None => {
                        chosen_by_triangle.insert(tri_key, (is_canonical, cfg));
                    }
                    Some((prev_canonical, _)) if !*prev_canonical && is_canonical => {
                        chosen_by_triangle.insert(tri_key, (true, cfg));
                    }
                    _ => {}
                }
            }
        }
    }
    let mut cycles: Vec<TriangularCycleConfig> =
        chosen_by_triangle.into_values().map(|(_, c)| c).collect();
    cycles.sort_by(|x, y| x.name.cmp(&y.name));
    cycles
}

/// 单步现货换汇结果：记录实际动用的输入量、未动用冻结缓冲余量、扣费后净产出量、有效汇率乘子及对应委托腿。
struct OrientedStepOutcome {
    actual_in_spent: Decimal,
    unspent_freeze_cushion_in: Decimal,
    gross_rate_mult: Decimal,
    net_out_amount: Decimal,
    lot_drag_ratio: Decimal,
    planned_leg: PlannedLeg,
}

/// 单步有向现货换汇上下文（收敛方法入参 <= 5 个）。
struct SpotHopParams<'a> {
    leg_index: usize,
    ex: ExchangeId,
    symbol: &'a str,
    book: &'a OrderBookSnapshot,
    spec: Option<StrategyMarketSpec>,
}

/// 按当前持有资产（`in_asset`）与目标换出资产（`out_asset`）匹配方向并执行 L2 VWAP 穿透：
/// - 第 2 跳与第 3 跳（`leg_index >= 1`）若为 `Side::Buy`（以刚换得的中间资产作计价币买入下一资产），强制预留 `+25 bps` `IocLimit` 限价冻结安全垫并按 `qty_step` 向下取整，严格满足 `qty * limit_price * 1.0025 <= net_in_amount`！
/// - 若为 `Side::Sell`，直接将 `net_in_amount` 按 `qty_step` 向下取整，严格满足 `qty <= net_in_amount`！
fn execute_oriented_spot_step(
    hop: SpotHopParams<'_>,
    in_asset: &str,
    out_asset: &str,
    net_in_amount: Decimal,
    fee_bps: Decimal,
) -> Option<OrientedStepOutcome> {
    if net_in_amount <= Decimal::ZERO {
        return None;
    }
    let (base, quote) = split_symbol(hop.symbol)?;
    let fee_keep = Decimal::ONE - (fee_bps / BPS_SCALE);
    if fee_keep <= Decimal::ZERO {
        return None;
    }

    if in_asset.eq_ignore_ascii_case(quote) && out_asset.eq_ignore_ascii_case(base) {
        let freeze_factor = if hop.leg_index >= 1 {
            SEQUENTIAL_IOC_BUY_FREEZE_FACTOR
        } else {
            Decimal::ONE
        };
        let spendable_quote = net_in_amount / freeze_factor;
        let probe_fill = hop.book.vwap_buy_by_quote(spendable_quote)?;
        let mut base_qty = quantize_leg_qty_floor(probe_fill.base_qty, hop.spec);
        if base_qty <= Decimal::ZERO {
            return None;
        }

        let mut fill = hop.book.vwap_buy_base(base_qty)?;
        let (mut q_limit_px, mut tick_drag) =
            quantize_leg_price(fill.worst_price, Side::Buy, false, hop.spec)?;

        // 硬性不变量：次跳买单在计入 +25 bps IocLimit 溢价后的交易所冻结金额绝不可超过上一跳到手净额的 100%
        if hop.leg_index >= 1 && base_qty * q_limit_px * freeze_factor > net_in_amount {
            let max_affordable_raw = net_in_amount / (q_limit_px * freeze_factor);
            base_qty = quantize_leg_qty_floor(max_affordable_raw, hop.spec);
            if base_qty <= Decimal::ZERO {
                return None;
            }
            fill = hop.book.vwap_buy_base(base_qty)?;
            let quantized = quantize_leg_price(fill.worst_price, Side::Buy, false, hop.spec)?;
            q_limit_px = quantized.0;
            tick_drag = quantized.1;
            if base_qty * q_limit_px * freeze_factor > net_in_amount {
                return None;
            }
        }

        let eff_avg_px = fill.avg_price + tick_drag;
        let actual_spent = base_qty * eff_avg_px;
        if actual_spent <= Decimal::ZERO || actual_spent > net_in_amount {
            return None;
        }
        let unspent_cushion = if hop.leg_index >= 1 {
            (net_in_amount - spendable_quote).max(Decimal::ZERO)
        } else {
            Decimal::ZERO
        };
        let lot_unspent = if hop.leg_index >= 1 {
            (spendable_quote - actual_spent).max(Decimal::ZERO)
        } else {
            Decimal::ZERO
        };
        let lot_drag_ratio = if hop.leg_index >= 1 && spendable_quote > Decimal::ZERO {
            lot_unspent / spendable_quote
        } else {
            Decimal::ZERO
        };
        let net_out = (base_qty * fee_keep).normalize();

        Some(OrientedStepOutcome {
            actual_in_spent: actual_spent,
            unspent_freeze_cushion_in: unspent_cushion,
            gross_rate_mult: Decimal::ONE / eff_avg_px,
            net_out_amount: net_out,
            lot_drag_ratio,
            planned_leg: PlannedLeg {
                leg_index: hop.leg_index,
                exchange: hop.ex,
                symbol: hop.symbol.to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: q_limit_px.normalize(),
                quantity: base_qty.normalize(),
                client_order_id: None,
                reduce_only: false,
            },
        })
    } else if in_asset.eq_ignore_ascii_case(base) && out_asset.eq_ignore_ascii_case(quote) {
        let sell_qty = quantize_leg_qty_floor(net_in_amount, hop.spec);
        if sell_qty <= Decimal::ZERO || sell_qty > net_in_amount {
            return None;
        }
        let fill = hop.book.vwap_sell_base(sell_qty)?;
        let (q_limit_px, tick_drag) =
            quantize_leg_price(fill.worst_price, Side::Sell, false, hop.spec)?;
        let eff_avg_px = (fill.avg_price - tick_drag).max(Decimal::ZERO);
        if eff_avg_px <= Decimal::ZERO {
            return None;
        }
        let gross_quote = sell_qty * eff_avg_px;
        let lot_drag_ratio = if hop.leg_index >= 1 {
            ((net_in_amount - sell_qty).max(Decimal::ZERO)) / net_in_amount
        } else {
            Decimal::ZERO
        };
        let net_out = (gross_quote * fee_keep).normalize();

        Some(OrientedStepOutcome {
            actual_in_spent: sell_qty,
            unspent_freeze_cushion_in: Decimal::ZERO,
            gross_rate_mult: eff_avg_px,
            net_out_amount: net_out,
            lot_drag_ratio,
            planned_leg: PlannedLeg {
                leg_index: hop.leg_index,
                exchange: hop.ex,
                symbol: hop.symbol.to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Sell,
                expected_price: q_limit_px.normalize(),
                quantity: sell_qty.normalize(),
                client_order_id: None,
                reduce_only: false,
            },
        })
    } else {
        None
    }
}

/// 严格故障闭合（Fail-Closed）查询计价资产 `asset` 在事件时刻 `now_ms` 的美元单价。
fn resolve_quote_asset_usd_price(
    store: &MarketStore,
    asset: &str,
    now_ms: i64,
) -> Option<Decimal> {
    let upper = asset.trim().to_uppercase();
    if upper == "USDT" || upper == "USD" {
        return Some(Decimal::ONE);
    }
    if upper == "USDC" {
        return store
            .try_usdc_to_usdt_rate_at(now_ms)
            .filter(|r| *r > Decimal::ZERO);
    }
    if let Some(px) = store.estimate_usd_price_at(&upper, now_ms) {
        if px > Decimal::ZERO {
            return Some(px);
        }
    }
    let usdt_pair = format!("{}/USDT", upper);
    for inst in [InstrumentType::Spot, InstrumentType::Perp] {
        for ex in ExchangeId::ALL {
            let Some(book) = store.get_book(ex, &usdt_pair, inst) else {
                continue;
            };
            let age = now_ms.saturating_sub(book.timestamp_ms);
            if !(0..=MAX_CAUSAL_USD_PRICE_AGE_MS).contains(&age) {
                continue;
            }
            if let Some(mid) = book.mid_price() {
                let Some(fx) = store.try_venue_quote_to_usdt_rate_at(ex, &usdt_pair, now_ms) else {
                    continue;
                };
                let usd_px = mid * fx;
                if usd_px > Decimal::ZERO {
                    return Some(usd_px);
                }
            }
        }
    }
    if is_stablecoin_asset(&upper) {
        let inv_pair = format!("USDT/{}", upper);
        for ex in ExchangeId::ALL {
            if let Some(book) = store.get_book(ex, &inv_pair, InstrumentType::Spot) {
                if let Some(mid) = book
                    .mid_price()
                    .filter(|m| *m >= MIN_SAFE_STABLECOIN_PEG && *m <= MAX_SAFE_STABLECOIN_PEG)
                {
                    return Some(Decimal::ONE / mid);
                }
            }
        }
    }
    None
}

fn validate_stablecoin_bridge_books(books: &[(&str, &OrderBookSnapshot); 3]) -> bool {
    let mut has_direct_stable_leg = false;
    for (sym, book) in books {
        let Some((base, quote)) = split_symbol(sym) else {
            return false;
        };
        if is_stablecoin_asset(base) && is_stablecoin_asset(quote) {
            has_direct_stable_leg = true;
            let Some(mid) = book.mid_price() else {
                return false;
            };
            if mid < MIN_SAFE_STABLECOIN_PEG || mid > MAX_SAFE_STABLECOIN_PEG {
                return false;
            }
        }
    }
    has_direct_stable_leg
}

/// 三角与稳定币桥梁扫描只读上下文。
struct CycleEvalContext<'a> {
    cfg: &'a TriangularStrategyConfig,
    store: &'a MarketStore,
    exchanges: &'a ExchangesConfig,
    spec_provider: Option<&'a dyn MarketSpecProvider>,
    now_ms: i64,
}

impl<'a> CycleEvalContext<'a> {
    fn fresh_spot_books(
        &self,
        ex: ExchangeId,
        cycle: &TriangularCycleConfig,
    ) -> Option<(
        Arc<OrderBookSnapshot>,
        Arc<OrderBookSnapshot>,
        Arc<OrderBookSnapshot>,
    )> {
        let b1 = self.store.get_fresh_strategy_book(
            ex,
            &cycle.leg1_symbol,
            InstrumentType::Spot,
            self.now_ms,
            false,
        )?;
        let b2 = self.store.get_fresh_strategy_book(
            ex,
            &cycle.leg2_symbol,
            InstrumentType::Spot,
            self.now_ms,
            false,
        )?;
        let b3 = self.store.get_fresh_strategy_book(
            ex,
            &cycle.leg3_symbol,
            InstrumentType::Spot,
            self.now_ms,
            false,
        )?;
        Some((b1, b2, b3))
    }

    fn spot_spec(&self, ex: ExchangeId, symbol: &str) -> Option<StrategyMarketSpec> {
        self.spec_provider
            .and_then(|p| p.market_spec(ex, symbol, InstrumentType::Spot))
    }

    fn effective_min_profit_bps(&self, is_stable_bridge: bool) -> Decimal {
        if is_stable_bridge {
            (self.cfg.min_net_profit_bps * STABLE_BRIDGE_MIN_PROFIT_RATIO).max(dec!(1.0))
        } else {
            self.cfg.min_net_profit_bps
        }
    }
}

/// 单所三币种汇率闭环 (`tri:`) 与稳定币桥梁/脱锚外汇 (`stable_bridge:`) 套利评估引擎。
#[derive(Default)]
pub struct TriangularArbitrageStrategy {
    override_cfg: Option<TriangularStrategyConfig>,
}

impl TriangularArbitrageStrategy {
    /// 使用指定静态配置构造三角套利策略实例。
    pub fn new(config: TriangularStrategyConfig) -> Self {
        Self {
            override_cfg: Some(config),
        }
    }

    /// 构造跟随运行时配置热更新的动态三角套利策略实例。
    pub fn dynamic() -> Self {
        Self { override_cfg: None }
    }

    fn evaluate_cycle_direction(
        ctx: &CycleEvalContext<'_>,
        ex: ExchangeId,
        cycle: &TriangularCycleConfig,
        is_forward: bool,
    ) -> Option<ArbitrageOpportunity> {
        let quote_usd_px = resolve_quote_asset_usd_price(ctx.store, &cycle.quote_asset, ctx.now_ms)?;
        if quote_usd_px <= Decimal::ZERO {
            return None;
        }
        let target_quote_budget = ctx.cfg.target_notional_usd / quote_usd_px;
        if target_quote_budget <= Decimal::ZERO {
            return None;
        }

        let (book1, book2, book3) = ctx.fresh_spot_books(ex, cycle)?;
        let is_bridge = is_stablecoin_bridge_cycle(cycle);
        if is_bridge
            && !validate_stablecoin_bridge_books(&[
                (&cycle.leg1_symbol, &book1),
                (&cycle.leg2_symbol, &book2),
                (&cycle.leg3_symbol, &book3),
            ])
        {
            return None;
        }

        let (first_mid, second_mid, s1, b1, s2, b2, s3, b3, dir_tag) = if is_forward {
            (
                cycle.intermediate_a.as_str(),
                cycle.intermediate_b.as_str(),
                cycle.leg1_symbol.as_str(),
                book1.as_ref(),
                cycle.leg2_symbol.as_str(),
                book2.as_ref(),
                cycle.leg3_symbol.as_str(),
                book3.as_ref(),
                "fwd",
            )
        } else {
            (
                cycle.intermediate_b.as_str(),
                cycle.intermediate_a.as_str(),
                cycle.leg3_symbol.as_str(),
                book3.as_ref(),
                cycle.leg2_symbol.as_str(),
                book2.as_ref(),
                cycle.leg1_symbol.as_str(),
                book1.as_ref(),
                "rev",
            )
        };

        let f1_bps = ctx.exchanges.fee_bps(ex, InstrumentType::Spot, false);
        let f2_bps = ctx.exchanges.fee_bps(ex, InstrumentType::Spot, false);
        let f3_bps = ctx.exchanges.fee_bps(ex, InstrumentType::Spot, false);
        let spec1 = ctx.spot_spec(ex, s1);
        let spec2 = ctx.spot_spec(ex, s2);
        let spec3 = ctx.spot_spec(ex, s3);

        let step1 = execute_oriented_spot_step(
            SpotHopParams {
                leg_index: 0,
                ex,
                symbol: s1,
                book: b1,
                spec: spec1,
            },
            &cycle.quote_asset,
            first_mid,
            target_quote_budget,
            f1_bps,
        )?;
        let actual_start_quote = step1.actual_in_spent;
        if actual_start_quote <= Decimal::ZERO {
            return None;
        }
        let step2 = execute_oriented_spot_step(
            SpotHopParams {
                leg_index: 1,
                ex,
                symbol: s2,
                book: b2,
                spec: spec2,
            },
            first_mid,
            second_mid,
            step1.net_out_amount,
            f2_bps,
        )?;
        let step3 = execute_oriented_spot_step(
            SpotHopParams {
                leg_index: 2,
                ex,
                symbol: s3,
                book: b3,
                spec: spec3,
            },
            second_mid,
            &cycle.quote_asset,
            step2.net_out_amount,
            f3_bps,
        )?;

        let notional_usd = (actual_start_quote * quote_usd_px).round_dp(2);
        if spec1.is_some_and(|s| !s.meets_min_notional(notional_usd))
            || spec2.is_some_and(|s| !s.meets_min_notional(notional_usd * dec!(0.98)))
            || spec3.is_some_and(|s| !s.meets_min_notional(notional_usd * dec!(0.98)))
        {
            return None;
        }

        // 保守折算次跳买单 +25 bps 冻结缓冲未动用余量（按当前逆向盘口扣费清算价值计入，绝不计入 sub-step 步长碎股）
        let cushion1_quote = Self::conservative_unspent_cushion_in_quote(
            step2.unspent_freeze_cushion_in,
            first_mid,
            &cycle.quote_asset,
            s1,
            b1,
            f1_bps,
        );
        let cushion2_in_first = Self::conservative_unspent_cushion_in_quote(
            step3.unspent_freeze_cushion_in,
            second_mid,
            first_mid,
            s2,
            b2,
            f2_bps,
        );
        let cushion2_quote = Self::conservative_unspent_cushion_in_quote(
            cushion2_in_first,
            first_mid,
            &cycle.quote_asset,
            s1,
            b1,
            f1_bps,
        );
        let total_final_quote = step3.net_out_amount + cushion1_quote + cushion2_quote;
        let gross_mult = step1.gross_rate_mult * step2.gross_rate_mult * step3.gross_rate_mult;
        let gross_edge_bps = (gross_mult - Decimal::ONE) * BPS_SCALE;
        let net_profit_quote = total_final_quote - actual_start_quote;
        let net_edge_bps = (net_profit_quote / actual_start_quote) * BPS_SCALE;
        let lot_drag_bps = (step2.lot_drag_ratio + step3.lot_drag_ratio) * BPS_SCALE;
        let total_fees_bps = (f1_bps + f2_bps + f3_bps + lot_drag_bps).max(gross_edge_bps - net_edge_bps);
        if net_edge_bps < ctx.effective_min_profit_bps(is_bridge)
            || net_profit_quote <= Decimal::ZERO
        {
            return None;
        }

        let expected_profit_usd = (net_profit_quote * quote_usd_px).round_dp(4);
        if expected_profit_usd <= Decimal::ZERO {
            return None;
        }

        let (prefix, algo, tag) = if is_bridge {
            ("stable_bridge", AlgorithmId::StablecoinBridgeFx, "StableFX ")
        } else {
            ("tri", AlgorithmId::AutoGraphTriangular, "")
        };
        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Triangular,
            algorithm: Some(algo),
            route_key: format!("{}:{}:{}:{}", prefix, ex.as_str(), cycle.name, dir_tag),
            summary: format!(
                "{}{} [{} -> {} -> {} -> {}] +{:.2} bps net (${:.2})",
                tag,
                ex,
                cycle.quote_asset,
                first_mid,
                second_mid,
                cycle.quote_asset,
                net_edge_bps,
                expected_profit_usd
            ),
            gross_edge_bps: gross_edge_bps.round_dp(2),
            estimated_fees_bps: total_fees_bps.round_dp(2),
            net_edge_bps: net_edge_bps.round_dp(2),
            notional_usd,
            expected_profit_usd,
            annualized_yield_pct: None,
            legs: vec![step1.planned_leg, step2.planned_leg, step3.planned_leg],
            detected_at_ms: ctx.now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
        })
    }

    fn conservative_unspent_cushion_in_quote(
        amount: Decimal,
        from_asset: &str,
        to_asset: &str,
        connecting_symbol: &str,
        book: &OrderBookSnapshot,
        fee_bps: Decimal,
    ) -> Decimal {
        if amount <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let Some((base, quote)) = split_symbol(connecting_symbol) else {
            return Decimal::ZERO;
        };
        let fee_keep = (Decimal::ONE - (fee_bps / BPS_SCALE)).max(Decimal::ZERO);
        if from_asset.eq_ignore_ascii_case(base) && to_asset.eq_ignore_ascii_case(quote) {
            let Some(bid) = book.best_bid().map(|l| l.price).filter(|p| *p > Decimal::ZERO) else {
                return Decimal::ZERO;
            };
            amount * bid * fee_keep
        } else if from_asset.eq_ignore_ascii_case(quote) && to_asset.eq_ignore_ascii_case(base) {
            let Some(ask) = book.best_ask().map(|l| l.price).filter(|p| *p > Decimal::ZERO) else {
                return Decimal::ZERO;
            };
            (amount / ask) * fee_keep
        } else {
            Decimal::ZERO
        }
    }

    /// 评估跨交易所显式稳定币直兑外汇套利（严格使用配置 `ExchangesConfig` 费率与双腿基础币扣费配平）。
    pub fn evaluate_cross_venue_stablecoin_fx(
        cfg: &TriangularStrategyConfig,
        extra_symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        Self::evaluate_cross_venue_stablecoin_fx_with_specs(
            cfg,
            extra_symbols,
            store,
            exchanges,
            None,
            now_ms,
        )
    }

    /// 支持注入 `MarketSpecProvider` 的跨交易所稳定币直兑外汇套利评估。
    pub fn evaluate_cross_venue_stablecoin_fx_with_specs(
        cfg: &TriangularStrategyConfig,
        extra_symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let mut out = Vec::new();
        if cfg.target_notional_usd <= Decimal::ZERO {
            return out;
        }
        let active_exchanges = exchanges.enabled_exchanges();
        if active_exchanges.len() < 2 {
            return out;
        }
        let mut fx_pairs: Vec<String> = DIRECT_STABLECOIN_FX_PAIRS
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        for sym in extra_symbols {
            if let Some((b, q)) = split_symbol(sym) {
                if is_stablecoin_asset(b) && is_stablecoin_asset(q) && !fx_pairs.contains(sym) {
                    fx_pairs.push(sym.clone());
                }
            }
        }
        let min_profit_bps =
            (cfg.min_net_profit_bps * STABLE_BRIDGE_MIN_PROFIT_RATIO).max(dec!(0.5));

        for pair in &fx_pairs {
            let Some((_, quote_asset)) = split_symbol(pair) else {
                continue;
            };
            let Some(quote_usd_px) = resolve_quote_asset_usd_price(store, quote_asset, now_ms)
            else {
                continue;
            };
            let target_quote_qty = cfg.target_notional_usd / quote_usd_px;
            if target_quote_qty <= Decimal::ZERO {
                continue;
            }
            for &buy_ex in &active_exchanges {
                for &sell_ex in &active_exchanges {
                    if buy_ex == sell_ex {
                        continue;
                    }
                    if let Some(opp) = Self::evaluate_single_stable_fx_pair(
                        pair,
                        (buy_ex, sell_ex),
                        (target_quote_qty, quote_usd_px, min_profit_bps),
                        store,
                        exchanges,
                        spec_provider,
                        now_ms,
                    ) {
                        out.push(opp);
                    }
                }
            }
        }
        out.sort_by_key(|a| std::cmp::Reverse(a.net_edge_bps));
        out
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_single_stable_fx_pair(
        pair: &str,
        venues: (ExchangeId, ExchangeId),
        sizing: (Decimal, Decimal, Decimal),
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Option<ArbitrageOpportunity> {
        let (buy_ex, sell_ex) = venues;
        let (target_quote_qty, quote_usd_px, min_profit_bps) = sizing;
        let buy_book =
            store.get_fresh_strategy_book(buy_ex, pair, InstrumentType::Spot, now_ms, false)?;
        let sell_book =
            store.get_fresh_strategy_book(sell_ex, pair, InstrumentType::Spot, now_ms, false)?;
        let buy_mid = buy_book.mid_price()?;
        let sell_mid = sell_book.mid_price()?;
        if buy_mid < MIN_SAFE_STABLECOIN_PEG
            || buy_mid > MAX_SAFE_STABLECOIN_PEG
            || sell_mid < MIN_SAFE_STABLECOIN_PEG
            || sell_mid > MAX_SAFE_STABLECOIN_PEG
        {
            return None;
        }
        if sell_book.best_bid()?.price <= buy_book.best_ask()?.price {
            return None;
        }

        let buy_fee_bps = exchanges.fee_bps(buy_ex, InstrumentType::Spot, false);
        let sell_fee_bps = exchanges.fee_bps(sell_ex, InstrumentType::Spot, false);
        let buy_fee_rate = buy_fee_bps / BPS_SCALE;
        let sell_fee_rate = sell_fee_bps / BPS_SCALE;
        let buy_spec = spec_provider.and_then(|p| p.market_spec(buy_ex, pair, InstrumentType::Spot));
        let sell_spec =
            spec_provider.and_then(|p| p.market_spec(sell_ex, pair, InstrumentType::Spot));

        let probe_buy = buy_book.vwap_buy_by_quote(target_quote_qty)?;
        let sized = compute_matched_dual_leg_sizing(
            probe_buy.base_qty,
            InstrumentType::Spot,
            buy_fee_rate,
            buy_spec,
            sell_spec,
        )?;
        let buy_fill = buy_book.vwap_buy_base(sized.buy_order_qty)?;
        let sell_fill = sell_book.vwap_sell_base(sized.sell_order_qty)?;
        let (q_buy_limit, buy_tick_drag) =
            quantize_leg_price(buy_fill.worst_price, Side::Buy, false, buy_spec)?;
        let (q_sell_limit, sell_tick_drag) =
            quantize_leg_price(sell_fill.worst_price, Side::Sell, false, sell_spec)?;

        let spent_quote = sized.buy_order_qty * (buy_fill.avg_price + buy_tick_drag);
        let sell_gross_quote =
            sized.sell_order_qty * (sell_fill.avg_price - sell_tick_drag).max(Decimal::ZERO);
        if spent_quote <= Decimal::ZERO {
            return None;
        }
        let notional_usd = (spent_quote * quote_usd_px).round_dp(2);
        let sell_notional_usd = sell_gross_quote * quote_usd_px;
        if buy_spec.is_some_and(|s| !s.meets_min_notional(notional_usd))
            || sell_spec.is_some_and(|s| !s.meets_min_notional(sell_notional_usd))
        {
            return None;
        }

        let matched_buy_quote = sized.sell_order_qty * buy_fill.avg_price;
        let gross_bps = ((sell_gross_quote - matched_buy_quote) / matched_buy_quote) * BPS_SCALE;
        if gross_bps <= Decimal::ZERO || gross_bps > MAX_RATIONAL_STABLE_FX_SPREAD_BPS {
            return None;
        }
        let net_quote_profit = (sell_gross_quote * (Decimal::ONE - sell_fee_rate)) - spent_quote;
        let net_bps = (net_quote_profit / spent_quote) * BPS_SCALE;
        let total_fees_bps = (gross_bps - net_bps).max(buy_fee_bps + sell_fee_bps);
        if net_bps < min_profit_bps || net_quote_profit <= Decimal::ZERO {
            return None;
        }
        let expected_profit_usd = (net_quote_profit * quote_usd_px).round_dp(4);
        if expected_profit_usd <= Decimal::ZERO {
            return None;
        }

        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Triangular,
            algorithm: Some(AlgorithmId::StablecoinBridgeFx),
            route_key: format!(
                "stable_bridge:fx:{}:{}:{}",
                pair,
                buy_ex.as_str(),
                sell_ex.as_str()
            ),
            summary: format!(
                "StableFX Peg Bridge {} Buy {} @ {} -> Sell {} @ {} (+{:.2} bps net)",
                pair,
                buy_ex,
                buy_fill.avg_price.normalize(),
                sell_ex,
                sell_fill.avg_price.normalize(),
                net_bps
            ),
            gross_edge_bps: gross_bps.round_dp(2),
            estimated_fees_bps: total_fees_bps.round_dp(2),
            net_edge_bps: net_bps.round_dp(2),
            notional_usd,
            expected_profit_usd,
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: buy_ex,
                    symbol: pair.to_string(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    expected_price: q_buy_limit.normalize(),
                    quantity: sized.buy_order_qty.normalize(),
                    client_order_id: None,
                    reduce_only: false,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: sell_ex,
                    symbol: pair.to_string(),
                    instrument: InstrumentType::Spot,
                    side: Side::Sell,
                    expected_price: q_sell_limit.normalize(),
                    quantity: sized.sell_order_qty.normalize(),
                    client_order_id: None,
                    reduce_only: false,
                },
            ],
            detected_at_ms: now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
        })
    }

    /// 评估配置中的全部三角与稳定币桥梁环路（并包含跨所显式稳定币直兑 FX 套利）。
    pub fn evaluate_with_config(
        cfg: &TriangularStrategyConfig,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cycle_refs: Vec<&TriangularCycleConfig> = cfg.cycles.iter().collect();
        let mut opps = Self::evaluate_for_cycles(cfg, &cycle_refs, store, exchanges, now_ms);
        opps.extend(Self::evaluate_cross_venue_stablecoin_fx(
            cfg,
            &[],
            store,
            exchanges,
            now_ms,
        ));
        opps.sort_by_key(|a| std::cmp::Reverse(a.net_edge_bps));
        opps
    }

    /// 针对受脏币对触达的三角与稳定币桥梁环路切片执行评估。
    pub fn evaluate_for_cycles(
        cfg: &TriangularStrategyConfig,
        cycles: &[&TriangularCycleConfig],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        Self::evaluate_cycles_filtered(cfg, cycles, store, exchanges, None, now_ms, None)
    }

    /// 按单一指定 `AlgorithmId` 定向评估。
    pub fn evaluate_for_algorithm(
        algo: AlgorithmId,
        cfg: &TriangularStrategyConfig,
        cycles: &[&TriangularCycleConfig],
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        Self::evaluate_for_algorithm_with_specs(
            algo, cfg, cycles, symbols, store, exchanges, None, now_ms,
        )
    }

    /// 支持注入 `MarketSpecProvider` 的三角与稳定币桥梁定向评估入口。
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_for_algorithm_with_specs(
        algo: AlgorithmId,
        cfg: &TriangularStrategyConfig,
        cycles: &[&TriangularCycleConfig],
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let mut opps = Self::evaluate_cycles_filtered(
            cfg,
            cycles,
            store,
            exchanges,
            spec_provider,
            now_ms,
            Some(algo),
        );
        if algo == AlgorithmId::StablecoinBridgeFx {
            opps.extend(Self::evaluate_cross_venue_stablecoin_fx_with_specs(
                cfg,
                symbols,
                store,
                exchanges,
                spec_provider,
                now_ms,
            ));
            opps.sort_by_key(|a| std::cmp::Reverse(a.net_edge_bps));
        }
        opps
    }

    fn evaluate_cycles_filtered(
        cfg: &TriangularStrategyConfig,
        cycles: &[&TriangularCycleConfig],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        spec_provider: Option<&dyn MarketSpecProvider>,
        now_ms: i64,
        filter_algo: Option<AlgorithmId>,
    ) -> Vec<ArbitrageOpportunity> {
        let mut opportunities = Vec::new();
        if cfg.target_notional_usd <= Decimal::ZERO {
            return opportunities;
        }
        let ctx = CycleEvalContext {
            cfg,
            store,
            exchanges,
            spec_provider,
            now_ms,
        };

        for ex in exchanges.enabled_exchanges() {
            for &cycle in cycles {
                let is_bridge = is_stablecoin_bridge_cycle(cycle);
                if let Some(target) = filter_algo {
                    let cycle_algo = if is_bridge {
                        AlgorithmId::StablecoinBridgeFx
                    } else {
                        AlgorithmId::AutoGraphTriangular
                    };
                    if cycle_algo != target {
                        continue;
                    }
                }
                if let Some(fwd) = Self::evaluate_cycle_direction(&ctx, ex, cycle, true) {
                    opportunities.push(fwd);
                }
                if let Some(rev) = Self::evaluate_cycle_direction(&ctx, ex, cycle, false) {
                    opportunities.push(rev);
                }
            }
        }

        opportunities.sort_by_key(|a| std::cmp::Reverse(a.net_edge_bps));
        opportunities
    }

    /// 使用实例默认或覆盖配置执行单次三角扫描。
    pub fn evaluate(
        &self,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let fallback = SystemConfig::default().strategies.triangular;
        let cfg = self.override_cfg.as_ref().unwrap_or(&fallback);
        Self::evaluate_with_config(cfg, store, exchanges, now_ms)
    }
}

impl ArbitrageStrategy for TriangularArbitrageStrategy {
    fn kind(&self) -> StrategyKind {
        StrategyKind::Triangular
    }

    fn evaluate_dynamic(
        &self,
        store: &MarketStore,
        sys_cfg: &SystemConfig,
        _portfolio: Option<&crate::execution::portfolio::AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cfg = self
            .override_cfg
            .as_ref()
            .unwrap_or(&sys_cfg.strategies.triangular);
        Self::evaluate_with_config(cfg, store, &sys_cfg.exchanges, now_ms)
    }
}
