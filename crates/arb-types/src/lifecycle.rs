//! 量化交易生命周期、策略经济家族、双腿步长/扣费对齐、全口径往返成本与扣费感知退出计划（`ExitPlan`）全局单一事实源（SSOT）。
//! 零 I/O、零网络、零 SQL，供实盘 OMS、Worker、Paper 验真与无网络确定性回测 1:1 严格共享。

use rust_decimal::{Decimal, RoundingStrategy};
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::{AlgorithmId, InstrumentType, Side};

/// 默认保守基础资产数量截断小数位数（无规格目录注入时向下截断，严禁向上四舍五入）。
pub const DEFAULT_FALLBACK_QTY_SCALE: u32 = 8;
/// 双腿对冲允许的最大未对冲碎股占净对冲量比例上限（超出即 Fail-Closed 阻断）。
pub const MAX_UNHEDGED_DUST_RATIO: Decimal = dec!(0.02);
/// 基点换算常数 `10_000`。
const BPS_SCALE: Decimal = dec!(10000);
/// 常规开仓 IOC 滑点领口绝对上限（25 bps）。
pub const MAX_TIGHT_ENTRY_IOC_COLLAR_BPS: Decimal = dec!(25.0);
/// 常规开仓 IOC 滑点领口绝对下限（1.5 bps）。
pub const MIN_TIGHT_ENTRY_IOC_COLLAR_BPS: Decimal = dec!(1.5);
/// 紧急强平护盾、孤儿残腿中和与人工强平的保护领口（150 bps）。
pub const EMERGENCY_EXIT_COLLAR_BPS: Decimal = dec!(150.0);
/// 强制入场净边际相对保守往返总成本的最低安全倍数（规则：`预计净边际 > 2× 保守成本`）。
pub const MIN_NET_EDGE_TO_COST_MULTIPLE: Decimal = dec!(2.0);
/// 默认单笔交易风险预算占总权益/策略配额比例（0.35%，严格落在 0.25%~0.50% 区间）。
pub const DEFAULT_PER_TRADE_RISK_FRACTION: Decimal = dec!(0.0035);
/// 单笔交易允许的最高风险预算比例硬上限（0.50% 权益）。
pub const MAX_PER_TRADE_RISK_FRACTION: Decimal = dec!(0.0050);

/// 全系统 25 套算法的穷尽持仓生命周期分类（严禁按 `route_key` 字符串前缀拼凑判断）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionLifecycle {
    /// 同币对跨所或期现双腿对冲建仓，必须纳入 `PositionManager` 盯市、收敛止盈、扩口止损、超时与强平保护。
    Hedged,
    /// 单腿方向型或被动做市成交头寸，由扣费净值三屏障与可选 Chandelier 追踪止盈管理退出。
    Directional,
    /// 双币对等市值统计配对多空组（共享 `pair_group_id` 联合净值三屏障同步退场）。
    Pair,
    /// 瞬时自闭合无持续残存敞口（跨所现货库存搬砖、单所三角闭环、稳定币桥、VIP 现货平衡或纯退场指令）。
    None,
}

/// 交易机会的开仓/只减仓意图分类，确保负费率 `flip_exit` 等退场信号永不被开仓门禁反杀。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpportunityIntentKind {
    /// 新开仓或加仓意图（受暂停新单、防重复开仓、最低净边际与新单限频门禁约束）。
    #[default]
    Entry,
    /// 只减仓平仓意图（绕过开仓防重复门与最低净利门，直通独立高优逃生配额通道）。
    ReduceOnlyExit,
}

/// 策略经济逻辑家族分组（用于家族级 Walk-Forward 多重检验门禁与正交组合收敛）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyFamily {
    /// 跨所价格水平套利与失衡狙击（Spatial / MakerTaker / PerpSpatial / Dislocation / Triangular / FX）。
    CrossVenueLevels,
    /// 跨所基差与同板块协整配对均值回归。
    BasisAndPairs,
    /// 资金费率套息与结算周期结构性收益。
    FundingAndCarry,
    /// 单所被动挂单做市与多层网格。
    PassiveMaker,
    /// 短中周期方向性订单流与动量趋势。
    DirectionalMomentumAndMicro,
    /// 样本外统计门禁驱动的机器学习模型。
    MachineLearning,
}

/// 纯计算零 I/O 交易所现货/合约微观交易规格，用于在策略定价、租约缩放与实盘发单前统一执行步长与最小名义金额校验。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyMarketSpec {
    /// 最小价格变动步长（Tick Size，原生计价货币单位）。
    pub price_tick: Decimal,
    /// 最小下单数量步长（Lot Step，配合 `contract_multiplier` 折算为基础资产步长）。
    pub qty_step: Decimal,
    /// 最小单笔下单数量（与 `qty_step` 同量纲）。
    pub min_qty: Decimal,
    /// 交易所要求的最小订单美元名义金额门槛（`MIN_NOTIONAL`）。
    pub min_notional_usd: Decimal,
    /// 单张合约对应的基础资产乘数（现货与线性基础币合约为 `1`）。
    pub contract_multiplier: Decimal,
}

impl StrategyMarketSpec {
    /// 构造完整的零 I/O 交易所精度与名义金额规格。
    pub const fn new(
        price_tick: Decimal,
        qty_step: Decimal,
        min_qty: Decimal,
        min_notional_usd: Decimal,
        contract_multiplier: Decimal,
    ) -> Self {
        Self {
            price_tick,
            qty_step,
            min_qty,
            min_notional_usd,
            contract_multiplier,
        }
    }

    /// 计算折算为基础资产量纲的有效数量步长（`qty_step * contract_multiplier`）；非法非正规格返回 `0`。
    pub fn effective_base_step(&self) -> Decimal {
        if self.qty_step <= Decimal::ZERO || self.contract_multiplier <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        (self.qty_step * self.contract_multiplier).normalize()
    }

    /// 计算折算为基础资产量纲的最小允许下单量（`min_qty * contract_multiplier`）。
    pub fn effective_min_base_qty(&self) -> Decimal {
        if self.min_qty <= Decimal::ZERO || self.contract_multiplier <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        (self.min_qty * self.contract_multiplier).normalize()
    }

    /// 校验基础资产数量是否为 `effective_base_step` 的严格整数倍且不低于最小下单量。
    pub fn is_exact_step_multiple(&self, base_qty: Decimal) -> bool {
        if base_qty <= Decimal::ZERO || base_qty < self.effective_min_base_qty() {
            return false;
        }
        let step = self.effective_base_step();
        if step <= Decimal::ZERO {
            return false;
        }
        let ratio = base_qty / step;
        ratio.fract().is_zero()
    }

    /// 将原始基础资产数量严格向下截断至 `effective_base_step` 的整数倍；若不足 `effective_min_base_qty` 则返回 `0`。
    pub fn floor_base_qty(&self, raw_base_qty: Decimal) -> Decimal {
        if raw_base_qty <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let step = self.effective_base_step();
        if step <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let steps = (raw_base_qty / step).floor();
        let quantized = (steps * step).normalize();
        if quantized < self.effective_min_base_qty() {
            Decimal::ZERO
        } else {
            quantized
        }
    }

    /// 将原始基础资产数量向上对齐至 `effective_base_step` 的整数倍，并满足 `effective_min_base_qty`。
    pub fn ceil_base_qty(&self, raw_base_qty: Decimal) -> Decimal {
        if raw_base_qty <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let step = self.effective_base_step();
        if step <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let steps = (raw_base_qty / step).ceil();
        let quantized = (steps * step).normalize();
        quantized.max(self.effective_min_base_qty()).normalize()
    }

    /// 将价格向下截断至 `price_tick` 的整数倍。
    pub fn floor_price_to_tick(&self, raw_price: Decimal) -> Decimal {
        if raw_price <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        if self.price_tick <= Decimal::ZERO {
            return raw_price.normalize();
        }
        let ticks = (raw_price / self.price_tick).floor();
        (ticks * self.price_tick).normalize()
    }

    /// 将价格向上进位至 `price_tick` 的整数倍。
    pub fn ceil_price_to_tick(&self, raw_price: Decimal) -> Decimal {
        if raw_price <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        if self.price_tick <= Decimal::ZERO {
            return raw_price.normalize();
        }
        let ticks = (raw_price / self.price_tick).ceil();
        (ticks * self.price_tick).normalize()
    }

    /// 按挂单角色与买卖方向对齐委托限价，并返回 `(对齐后限价, 单价步长截断损耗)`。
    pub fn quantize_order_price(
        &self,
        raw_price: Decimal,
        side: Side,
        is_passive_maker: bool,
    ) -> (Decimal, Decimal) {
        if raw_price <= Decimal::ZERO {
            return (Decimal::ZERO, Decimal::ZERO);
        }
        if self.price_tick <= Decimal::ZERO {
            return (raw_price.normalize(), Decimal::ZERO);
        }
        let quantized = match (side, is_passive_maker) {
            (Side::Buy, true) => self.floor_price_to_tick(raw_price),
            (Side::Sell, true) => self.ceil_price_to_tick(raw_price),
            (Side::Buy, false) => self.ceil_price_to_tick(raw_price),
            (Side::Sell, false) => self.floor_price_to_tick(raw_price),
        };
        let drag = match (side, is_passive_maker) {
            (Side::Buy, true) => (raw_price - quantized).max(Decimal::ZERO),
            (Side::Sell, true) => Decimal::ZERO,
            (Side::Buy, false) => (quantized - raw_price).max(Decimal::ZERO),
            (Side::Sell, false) => (raw_price - quantized).max(Decimal::ZERO),
        };
        (quantized, drag)
    }

    /// 校验指定美元名义金额是否满足交易所 `min_notional_usd` 下限。
    pub fn meets_min_notional(&self, notional_usd: Decimal) -> bool {
        notional_usd > Decimal::ZERO && notional_usd >= self.min_notional_usd
    }
}

/// 双腿（现货-现货 / 现货-永续 / 永续-永续）步长对齐与现货买单基础币手续费配平结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MatchedDualLegSizing {
    /// 买入腿（多头腿）实际委托基础资产数量（现货买入时已前置包含基础币手续费毛量）。
    pub buy_order_qty: Decimal,
    /// 卖出/做空对冲腿实际委托基础资产数量（严格 `<=` 买腿扣费后实收净基础币量，确保 `0` 裸空头残差）。
    pub sell_order_qty: Decimal,
    /// 买腿扣费后超出卖腿的未对冲微碎股损耗折算基点（Rounding Drag bps）。
    pub lot_rounding_drag_bps: Decimal,
}

/// 同币对双腿实盘二次步长对齐入参上下文（收敛多参数，避免位置参数易混）。
#[derive(Debug, Clone, Copy)]
pub struct DualLegRealignInput {
    pub buy_qty: Decimal,
    pub sell_qty: Decimal,
    pub buy_instrument: InstrumentType,
    pub spot_buy_fee_rate: Decimal,
    pub buy_price_usd: Decimal,
    pub sell_price_usd: Decimal,
    pub buy_spec: StrategyMarketSpec,
    pub sell_spec: StrategyMarketSpec,
}

/// 将任意基础资产数量在有规格时按 `effective_base_step` 向下取整，无规格时向零截断。
pub fn quantize_leg_qty_floor(raw_qty: Decimal, spec: Option<StrategyMarketSpec>) -> Decimal {
    if raw_qty <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    match spec {
        Some(s) => s.floor_base_qty(raw_qty),
        None => raw_qty
            .round_dp_with_strategy(DEFAULT_FALLBACK_QTY_SCALE, RoundingStrategy::ToZero)
            .normalize(),
    }
}

/// 对齐委托限价并返回 `(对齐后限价, 价格步长损耗单价)`；无规格时保留完整 `Decimal` 精度。
pub fn quantize_leg_price(
    raw_price: Decimal,
    side: Side,
    is_passive_maker: bool,
    spec: Option<StrategyMarketSpec>,
) -> Option<(Decimal, Decimal)> {
    if raw_price <= Decimal::ZERO {
        return None;
    }
    match spec {
        Some(s) => {
            let (px, drag) = s.quantize_order_price(raw_price, side, is_passive_maker);
            (px > Decimal::ZERO).then_some((px, drag))
        }
        None => Some((raw_price.normalize(), Decimal::ZERO)),
    }
}

/// 策略定价阶段双腿步长对齐与现货买入基础币扣费（`fee_in_base_qty`）唯一事实源。
pub fn compute_matched_dual_leg_sizing(
    max_raw_buy_qty: Decimal,
    buy_inst: InstrumentType,
    buy_fee_rate: Decimal,
    buy_spec: Option<StrategyMarketSpec>,
    sell_spec: Option<StrategyMarketSpec>,
) -> Option<MatchedDualLegSizing> {
    if max_raw_buy_qty <= Decimal::ZERO || buy_fee_rate < Decimal::ZERO || buy_fee_rate >= dec!(0.5)
    {
        return None;
    }
    let initial_buy_qty = quantize_leg_qty_floor(max_raw_buy_qty, buy_spec);
    if initial_buy_qty <= Decimal::ZERO {
        return None;
    }
    let fee_keep = if buy_inst == InstrumentType::Spot {
        Decimal::ONE - buy_fee_rate
    } else {
        Decimal::ONE
    };
    let max_net_base = initial_buy_qty * fee_keep;
    let sell_qty = quantize_leg_qty_floor(max_net_base, sell_spec);
    if sell_qty <= Decimal::ZERO {
        return None;
    }

    let req_gross_buy = (sell_qty / fee_keep).normalize();
    let tight_buy_qty = match buy_spec {
        Some(bs) => {
            let ceiled = bs.ceil_base_qty(req_gross_buy);
            if ceiled <= Decimal::ZERO || ceiled > initial_buy_qty {
                initial_buy_qty
            } else {
                ceiled
            }
        }
        None => {
            let scale_step = Decimal::new(1, DEFAULT_FALLBACK_QTY_SCALE);
            let steps = (req_gross_buy / scale_step).ceil();
            let ceiled = (steps * scale_step).normalize();
            if ceiled > initial_buy_qty {
                initial_buy_qty
            } else {
                ceiled
            }
        }
    };

    finalize_dual_leg_sizing(tight_buy_qty, sell_qty, fee_keep)
}

/// 实盘发单与租约缩放阶段的同币对双腿步长与手续费 gross-up 重对齐唯一事实源：
/// 绝不取 `min(buy, sell)` 抹平买腿手续费补偿；而是先将卖腿按 `sell_spec` 向下取整，再反推 `buy_qty = ceil(sell_qty / (1 - fee))`
/// 并硬性断言 `buy_qty * (1 - fee) >= sell_qty`、双腿各自为步长整数倍且满足 `min_notional_usd`，否则 Fail-Closed 返回 `None`。
pub fn realign_same_symbol_dual_leg_sizing(
    input: DualLegRealignInput,
) -> Option<MatchedDualLegSizing> {
    if input.buy_qty <= Decimal::ZERO
        || input.sell_qty <= Decimal::ZERO
        || input.spot_buy_fee_rate < Decimal::ZERO
        || input.spot_buy_fee_rate >= dec!(0.5)
    {
        return None;
    }
    let fee_keep = if input.buy_instrument == InstrumentType::Spot {
        Decimal::ONE - input.spot_buy_fee_rate
    } else {
        Decimal::ONE
    };
    let capped_buy_qty = input.buy_spec.floor_base_qty(input.buy_qty);
    if capped_buy_qty <= Decimal::ZERO {
        return None;
    }
    let max_sellable = input.sell_qty.min(capped_buy_qty * fee_keep);
    let final_sell_qty = input.sell_spec.floor_base_qty(max_sellable);
    if final_sell_qty <= Decimal::ZERO {
        return None;
    }
    let req_buy_qty = (final_sell_qty / fee_keep).normalize();
    let final_buy_qty = input.buy_spec.ceil_base_qty(req_buy_qty);
    if final_buy_qty <= Decimal::ZERO {
        return None;
    }
    if !input.buy_spec.is_exact_step_multiple(final_buy_qty)
        || !input.sell_spec.is_exact_step_multiple(final_sell_qty)
    {
        return None;
    }
    if input.buy_price_usd > Decimal::ZERO
        && !input
            .buy_spec
            .meets_min_notional(final_buy_qty * input.buy_price_usd)
    {
        return None;
    }
    if input.sell_price_usd > Decimal::ZERO
        && !input
            .sell_spec
            .meets_min_notional(final_sell_qty * input.sell_price_usd)
    {
        return None;
    }
    finalize_dual_leg_sizing(final_buy_qty, final_sell_qty, fee_keep)
}

fn finalize_dual_leg_sizing(
    buy_qty: Decimal,
    sell_qty: Decimal,
    fee_keep: Decimal,
) -> Option<MatchedDualLegSizing> {
    let actual_net_base = buy_qty * fee_keep;
    if actual_net_base < sell_qty || sell_qty <= Decimal::ZERO {
        return None;
    }
    let unhedged_dust = (actual_net_base - sell_qty).max(Decimal::ZERO);
    if unhedged_dust > sell_qty * MAX_UNHEDGED_DUST_RATIO {
        return None;
    }
    let lot_rounding_drag_bps = if actual_net_base > Decimal::ZERO {
        (unhedged_dust / actual_net_base) * BPS_SCALE
    } else {
        Decimal::ZERO
    };
    Some(MatchedDualLegSizing {
        buy_order_qty: buy_qty.normalize(),
        sell_order_qty: sell_qty.normalize(),
        lot_rounding_drag_bps: lot_rounding_drag_bps.round_dp(4),
    })
}

/// 全口径往返交易成本拆分唯一事实源（单位全部为基点 `bps`，非负）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoundTripCost {
    /// 开仓阶段 L2 多档订单簿穿透相对 BBO 的滑点冲击（bps）。
    pub entry_vwap_impact_bps: Decimal,
    /// 预期平仓阶段 L2 多档订单簿穿透相对 BBO 的滑点冲击（bps）。
    pub exit_vwap_impact_bps: Decimal,
    /// 开仓显式手续费总和（bps）。
    pub entry_fee_bps: Decimal,
    /// 平仓显式手续费总和（bps）。
    pub exit_fee_bps: Decimal,
    /// 买卖盘口交叉点差成本（bps）。
    pub spread_crossing_bps: Decimal,
    /// 价格/数量步长截断损耗（Tick + Lot Rounding Drag，bps）。
    pub tick_lot_drag_bps: Decimal,
    /// 跨稳定币结算汇率缓冲（bps）。
    pub fx_cushion_bps: Decimal,
    /// 持有期间资金费率/借币/资金占用摩擦（bps）。
    pub funding_or_carry_drag_bps: Decimal,
    /// 被动挂单逆向选择风险惩罚（bps）。
    pub adverse_selection_bps: Decimal,
}

impl RoundTripCost {
    /// 计算全口径往返总摩擦成本（bps）。
    pub fn total_bps(&self) -> Decimal {
        (self.entry_vwap_impact_bps.max(Decimal::ZERO)
            + self.exit_vwap_impact_bps.max(Decimal::ZERO)
            + self.entry_fee_bps.max(Decimal::ZERO)
            + self.exit_fee_bps.max(Decimal::ZERO)
            + self.spread_crossing_bps.max(Decimal::ZERO)
            + self.tick_lot_drag_bps.max(Decimal::ZERO)
            + self.fx_cushion_bps.max(Decimal::ZERO)
            + self.funding_or_carry_drag_bps.max(Decimal::ZERO)
            + self.adverse_selection_bps.max(Decimal::ZERO))
        .round_dp(4)
    }

    /// 返回开平仓双边显式手续费合计（bps），用于 MTM 净收益三屏障扣费判定。
    pub fn explicit_fee_bps(&self) -> Decimal {
        (self.entry_fee_bps.max(Decimal::ZERO) + self.exit_fee_bps.max(Decimal::ZERO)).round_dp(4)
    }

    /// 校验预计净边际是否严格通过 `edge_bps > 2 × 保守往返总成本` 的硬入场门禁（成本为 0 或净边际不足时一律 Fail-Closed）。
    pub fn passes_conservative_net_edge_gate(&self, edge_bps: Decimal) -> bool {
        let total = self.total_bps();
        total > Decimal::ZERO && edge_bps > total * MIN_NET_EDGE_TO_COST_MULTIPLE
    }
}

/// 按风险预算（`notional = risk_budget / effective_stop_distance`）计算单笔仓位名义金额的入参上下文。
#[derive(Debug, Clone, Copy)]
pub struct RiskBudgetSizingInput {
    /// 策略分配权益或账户参考净值（USD）。
    pub equity_usd: Decimal,
    /// 单笔允许承担的最大风险占权益比例（如 `0.0035` 表示 `0.35%`，硬限 `[0.0005, 0.0050]`）。
    pub risk_fraction: Decimal,
    /// 策略止损距离绝对值（bps，必须 `> 0`）。
    pub stop_distance_bps: Decimal,
    /// 可选标的已实现波动率（bps），用于在波动放大时自动压缩仓位。
    pub realized_vol_bps: Option<Decimal>,
    /// 单笔名义金额硬上限（USD）。
    pub max_notional_usd: Decimal,
}

/// 风险预算仓位计算全局单一事实源：`仓位 = (权益 × 风险预算比例) / max(止损距离, 1.5 × 波动率)`，高波动自动减仓，输入非法时 Fail-Closed 返回 `None`。
pub fn compute_risk_budget_notional(input: RiskBudgetSizingInput) -> Option<Decimal> {
    if input.equity_usd <= Decimal::ZERO
        || input.stop_distance_bps <= Decimal::ZERO
        || input.max_notional_usd <= Decimal::ZERO
    {
        return None;
    }
    let eff_frac = input
        .risk_fraction
        .clamp(dec!(0.0005), MAX_PER_TRADE_RISK_FRACTION);
    let vol_floor = input
        .realized_vol_bps
        .unwrap_or(Decimal::ZERO)
        .max(Decimal::ZERO)
        * dec!(1.5);
    let eff_stop_bps = input.stop_distance_bps.abs().max(vol_floor);
    if eff_stop_bps <= Decimal::ZERO {
        return None;
    }
    let risk_usd = input.equity_usd * eff_frac;
    let raw_notional = risk_usd / (eff_stop_bps / BPS_SCALE);
    let capped = raw_notional.min(input.max_notional_usd).round_dp(2);
    (capped > Decimal::ZERO).then_some(capped)
}

/// 全局唯一信号去重抑制判定函数（Worker、Control-Plane 与回测统一复用 `AlgorithmId::dedup_policy()`；`ReduceOnlyExit` 永不被抑制）。
pub fn is_signal_suppressed_by_dedup(
    algo: AlgorithmId,
    is_reduce_only_exit: bool,
    prev_ts_ms: i64,
    prev_net_bps: Decimal,
    now_ms: i64,
    cur_net_bps: Decimal,
) -> bool {
    if is_reduce_only_exit {
        return false;
    }
    let (win_ms, jump_bps) = algo.dedup_policy();
    let elapsed = now_ms.saturating_sub(prev_ts_ms);
    let delta = cur_net_bps - prev_net_bps;
    elapsed < win_ms && delta < jump_bps
}

/// 真实复式记账 PnL 归因拆分（价差、显式手续费、资金费现金流、滑点与深度冲击、汇兑损益、未实现盯市全部独立记账并满足守恒恒等式）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PnlAttributionBreakdown {
    /// 纯价格/基差变动毛损益（USD，可正可负）。
    pub price_spread_pnl_usd: Decimal,
    /// 已付显式交易所手续费总额（USD，非负成本项）。
    pub explicit_fees_usd: Decimal,
    /// 资金费率已结算净现金流（USD，收息为正、付息为负）。
    pub funding_cashflow_usd: Decimal,
    /// 盘口滑点与 BBO/L2 深度冲击成本（USD，非负成本项）。
    pub slippage_and_impact_usd: Decimal,
    /// 跨稳定币/非 USDT 计价币汇兑损益（USD，可正可负）。
    pub fx_translation_pnl_usd: Decimal,
    /// 当前未平仓头寸的未实现盯市浮盈亏（USD，可正可负）。
    pub unrealized_mtm_usd: Decimal,
}

impl PnlAttributionBreakdown {
    /// 计算已实现净损益（USD）：`价差 + 资金费 + 汇兑 - 显式手续费 - 滑点冲击`。
    pub fn realized_net_pnl_usd(&self) -> Decimal {
        (self.price_spread_pnl_usd + self.funding_cashflow_usd + self.fx_translation_pnl_usd
            - self.explicit_fees_usd.max(Decimal::ZERO)
            - self.slippage_and_impact_usd.max(Decimal::ZERO))
        .round_dp(4)
    }

    /// 计算含未实现盯市在内的总净损益（USD）。
    pub fn total_net_pnl_usd(&self) -> Decimal {
        (self.realized_net_pnl_usd() + self.unrealized_mtm_usd).round_dp(4)
    }

    /// 校验拆分归因总净损益与外部汇总净损益在允许舍入容差内严格守恒。
    pub fn is_conserved(&self, reported_total_net_usd: Decimal, tolerance_usd: Decimal) -> bool {
        (self.total_net_pnl_usd() - reported_total_net_usd).abs()
            <= tolerance_usd.max(Decimal::ZERO)
    }
}

/// 扣费感知的统一持仓退出计划（实盘 `PositionManager`、`ExecutionCrashWal`、Paper 验真与无网络回测 1:1 严格共享）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExitPlan {
    pub lifecycle: PositionLifecycle,
    /// 最大允许持仓时间（毫秒）。
    pub max_hold_ms: i64,
    /// 扣除往返手续费后的净止盈目标（bps）；触发条件：`net_mtm_bps >= net_take_profit_bps`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_take_profit_bps: Option<Decimal>,
    /// 扣除往返手续费后的净止损红线（负值 bps）；触发条件：`net_mtm_bps <= net_stop_loss_bps`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_stop_loss_bps: Option<Decimal>,
    /// 跨所对冲/基差收敛类策略的目标平仓基差（bps）；触发条件：`current_basis_bps <= target`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_exit_basis_bps: Option<Decimal>,
    /// 跨所对冲/基差收敛类策略允许的最大逆向扩口止损幅度（正值 bps）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_adverse_basis_widening_bps: Option<Decimal>,
    /// Chandelier 追踪止盈激活净浮盈门槛（bps）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trailing_activation_net_bps: Option<Decimal>,
    /// Chandelier 追踪止盈最小回撤距离（bps）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trailing_retrace_bps: Option<Decimal>,
    /// 往返显式手续费预算（bps），用于将盘口毛收益精确折算为扣费后净收益。
    pub round_trip_fee_bps: Decimal,
    /// 正常止盈/止损/超时退场的有界 IOC 滑点领口（bps，绝不默认放宽至 150 bps）。
    pub normal_exit_collar_bps: Decimal,
}

impl ExitPlan {
    /// 按强类型算法、预期净边际、入场基差与往返显式费率推导全局唯一的扣费感知 `ExitPlan`。
    pub fn derive_for_opportunity(
        algo: AlgorithmId,
        edge_bps: Decimal,
        entry_basis_bps: Option<Decimal>,
        round_trip_fee_bps: Decimal,
    ) -> Option<Self> {
        let lifecycle = algo.position_lifecycle();
        let fee = round_trip_fee_bps.max(Decimal::ZERO).round_dp(2);
        let eff_net = edge_bps.max(Decimal::ZERO);
        match lifecycle {
            PositionLifecycle::None => None,
            PositionLifecycle::Hedged => Some(Self::derive_hedged(algo, eff_net, entry_basis_bps, fee)),
            PositionLifecycle::Pair => Some(Self::derive_pair(eff_net, fee)),
            PositionLifecycle::Directional => Some(Self::derive_directional(algo, eff_net, fee)),
        }
    }

    fn derive_hedged(
        algo: AlgorithmId,
        eff_net: Decimal,
        entry_basis_bps: Option<Decimal>,
        fee: Decimal,
    ) -> Self {
        match algo {
            AlgorithmId::DerivativesFundingLifecycle | AlgorithmId::CrossPerpFundingArb => Self {
                lifecycle: PositionLifecycle::Hedged,
                max_hold_ms: 7 * 24 * 3_600_000,
                net_take_profit_bps: None,
                net_stop_loss_bps: None,
                target_exit_basis_bps: None,
                max_adverse_basis_widening_bps: Some(dec!(60.0)),
                trailing_activation_net_bps: None,
                trailing_retrace_bps: None,
                round_trip_fee_bps: fee,
                normal_exit_collar_bps: dec!(25.0),
            },
            AlgorithmId::PerpBasisMeanReversion | AlgorithmId::LeadLagMakerBasisMr => {
                let ratio = if algo == AlgorithmId::LeadLagMakerBasisMr {
                    dec!(1.0)
                } else {
                    dec!(0.75)
                };
                let target = entry_basis_bps
                    .map(|eb| (eb - (eff_net + fee) * ratio).round_dp(2))
                    .unwrap_or(Decimal::ZERO);
                Self {
                    lifecycle: PositionLifecycle::Hedged,
                    max_hold_ms: 1_800_000,
                    net_take_profit_bps: None,
                    net_stop_loss_bps: None,
                    target_exit_basis_bps: Some(target),
                    max_adverse_basis_widening_bps: Some(dec!(45.0)),
                    trailing_activation_net_bps: None,
                    trailing_retrace_bps: None,
                    round_trip_fee_bps: fee,
                    normal_exit_collar_bps: dec!(25.0),
                }
            }
            AlgorithmId::DislocationWickSniper => Self {
                lifecycle: PositionLifecycle::Hedged,
                max_hold_ms: 600_000,
                net_take_profit_bps: None,
                net_stop_loss_bps: None,
                target_exit_basis_bps: Some(dec!(8.0)),
                max_adverse_basis_widening_bps: Some(dec!(80.0)),
                trailing_activation_net_bps: None,
                trailing_retrace_bps: None,
                round_trip_fee_bps: fee,
                normal_exit_collar_bps: dec!(35.0),
            },
            // PerpSpatialTaker & SpatialMakerTaker（跨所价差开仓收敛退出）
            _ => Self {
                lifecycle: PositionLifecycle::Hedged,
                max_hold_ms: 300_000,
                net_take_profit_bps: None,
                net_stop_loss_bps: None,
                target_exit_basis_bps: Some(Decimal::ZERO),
                max_adverse_basis_widening_bps: Some(dec!(25.0)),
                trailing_activation_net_bps: None,
                trailing_retrace_bps: None,
                round_trip_fee_bps: fee,
                normal_exit_collar_bps: dec!(20.0),
            },
        }
    }

    /// 按 OU 均值回归半衰期（可选）推导慢频统计套利配对的扣费感知退出计划（默认持仓上限 48h，按 `2×半衰期` 限制在 `4h~7d`）。
    pub fn derive_slow_pair_with_half_life(
        eff_net: Decimal,
        fee: Decimal,
        ou_half_life_ms: Option<i64>,
    ) -> Self {
        let max_hold_ms = ou_half_life_ms
            .filter(|&hl| hl > 0)
            .map(|hl| hl.saturating_mul(2).clamp(4 * 3_600_000, 7 * 24 * 3_600_000))
            .unwrap_or(48 * 3_600_000);
        let net_tp = (eff_net * dec!(0.85))
            .clamp(dec!(25.0), dec!(240.0))
            .round_dp(2);
        let net_sl = -(eff_net * dec!(0.90))
            .clamp(dec!(35.0), dec!(180.0))
            .round_dp(2);
        Self {
            lifecycle: PositionLifecycle::Pair,
            max_hold_ms,
            net_take_profit_bps: Some(net_tp),
            net_stop_loss_bps: Some(net_sl),
            target_exit_basis_bps: None,
            max_adverse_basis_widening_bps: None,
            trailing_activation_net_bps: None,
            trailing_retrace_bps: None,
            round_trip_fee_bps: fee,
            normal_exit_collar_bps: dec!(25.0),
        }
    }

    fn derive_pair(eff_net: Decimal, fee: Decimal) -> Self {
        Self::derive_slow_pair_with_half_life(eff_net, fee, None)
    }

    fn derive_directional(algo: AlgorithmId, eff_net: Decimal, fee: Decimal) -> Self {
        if let Some((hold_ms, tp, sl, act, retrace)) = algo.swing_trailing_barrier_spec() {
            return Self {
                lifecycle: PositionLifecycle::Directional,
                max_hold_ms: hold_ms as i64,
                net_take_profit_bps: Some(tp),
                net_stop_loss_bps: Some(sl),
                target_exit_basis_bps: None,
                max_adverse_basis_widening_bps: None,
                trailing_activation_net_bps: Some(act),
                trailing_retrace_bps: Some(retrace),
                round_trip_fee_bps: fee,
                normal_exit_collar_bps: dec!(25.0),
            };
        }
        match algo {
            // 1h 多日 BTC 趋势共振突破：48h 固定持仓上限 + -1800bps 灾难闪崩硬止损（单笔 $20 最大止损 $3.60）。
            AlgorithmId::QuantMtfTrendTrailing => Self {
                lifecycle: PositionLifecycle::Directional,
                max_hold_ms: 48 * 3_600_000,
                net_take_profit_bps: None,
                net_stop_loss_bps: Some(-dec!(1800.0)),
                target_exit_basis_bps: None,
                max_adverse_basis_widening_bps: None,
                trailing_activation_net_bps: None,
                trailing_retrace_bps: None,
                round_trip_fee_bps: fee,
                normal_exit_collar_bps: dec!(25.0),
            },
            AlgorithmId::QuantAsMarketMaker => Self {
                lifecycle: PositionLifecycle::Directional,
                max_hold_ms: 360_000,
                net_take_profit_bps: Some((eff_net * dec!(0.85)).clamp(dec!(4.5), dec!(18.0)).round_dp(2)),
                net_stop_loss_bps: Some(-dec!(16.0)),
                target_exit_basis_bps: None,
                max_adverse_basis_widening_bps: None,
                trailing_activation_net_bps: None,
                trailing_retrace_bps: None,
                round_trip_fee_bps: fee,
                normal_exit_collar_bps: dec!(15.0),
            },
            AlgorithmId::QuantAdaptiveGrid => Self {
                lifecycle: PositionLifecycle::Directional,
                max_hold_ms: 600_000,
                net_take_profit_bps: Some((eff_net * dec!(0.90)).clamp(dec!(5.0), dec!(24.0)).round_dp(2)),
                net_stop_loss_bps: Some(-(eff_net * dec!(0.95)).clamp(dec!(12.0), dec!(26.0)).round_dp(2)),
                target_exit_basis_bps: None,
                max_adverse_basis_widening_bps: None,
                trailing_activation_net_bps: None,
                trailing_retrace_bps: None,
                round_trip_fee_bps: fee,
                normal_exit_collar_bps: dec!(18.0),
            },
            AlgorithmId::QuantObiReversal
            | AlgorithmId::QuantFundingSnapback
            | AlgorithmId::QuantOfiLeadLag => Self {
                lifecycle: PositionLifecycle::Directional,
                max_hold_ms: 300_000,
                net_take_profit_bps: Some((eff_net * dec!(0.90)).clamp(dec!(6.0), dec!(24.0)).round_dp(2)),
                net_stop_loss_bps: Some(-(eff_net * dec!(0.85)).clamp(dec!(12.0), dec!(28.0)).round_dp(2)),
                target_exit_basis_bps: None,
                max_adverse_basis_widening_bps: None,
                trailing_activation_net_bps: None,
                trailing_retrace_bps: None,
                round_trip_fee_bps: fee,
                normal_exit_collar_bps: dec!(20.0),
            },
            _ => Self {
                lifecycle: PositionLifecycle::Directional,
                max_hold_ms: 900_000,
                net_take_profit_bps: Some((eff_net * dec!(0.90)).clamp(dec!(8.0), dec!(32.0)).round_dp(2)),
                net_stop_loss_bps: Some(-(eff_net * dec!(0.85)).clamp(dec!(14.0), dec!(32.0)).round_dp(2)),
                target_exit_basis_bps: None,
                max_adverse_basis_widening_bps: None,
                trailing_activation_net_bps: None,
                trailing_retrace_bps: None,
                round_trip_fee_bps: fee,
                normal_exit_collar_bps: dec!(22.0),
            },
        }
    }

    /// 扣费感知的方向型/配对型三屏障与 Chandelier 追踪止盈唯一判定器（实盘与回测 1:1 严格同源）。
    /// `gross_executable_bps` 为基于实时对手盘可成交价计算的毛价差收益（已含出场点差），本函数自动扣除 `round_trip_fee_bps` 得出真实净收益再判定。
    pub fn evaluate_directional_net_barrier(
        &self,
        gross_executable_bps: Decimal,
        peak_net_bps: Decimal,
        held_ms: i64,
    ) -> Option<&'static str> {
        let net_bps = gross_executable_bps - self.round_trip_fee_bps;
        if self.net_stop_loss_bps.is_some_and(|sl| net_bps <= sl) {
            return Some("STOP_LOSS");
        }
        if let (Some(act), Some(retrace)) = (
            self.trailing_activation_net_bps,
            self.trailing_retrace_bps,
        ) {
            let eff_peak = peak_net_bps.max(net_bps);
            if eff_peak >= act {
                let dyn_retrace = retrace.max((eff_peak * dec!(0.36)).round_dp(2));
                if net_bps <= eff_peak - dyn_retrace {
                    return Some("TRAILING_STOP");
                }
            }
        }
        if self.net_take_profit_bps.is_some_and(|tp| net_bps >= tp) {
            return Some("TAKE_PROFIT");
        }
        if self.max_hold_ms > 0 && held_ms >= self.max_hold_ms {
            return Some("TIME_EXPIRY");
        }
        None
    }

    /// 跨所对冲/价差收敛类仓位的唯一退出判定器（收敛止盈、逆向扩口止损、超时收敛）。
    pub fn evaluate_hedged_spread_barrier(
        &self,
        entry_basis_bps: Decimal,
        current_exec_basis_bps: Decimal,
        held_ms: i64,
        both_books_fresh: bool,
    ) -> Option<&'static str> {
        let timed_out = self.max_hold_ms > 0 && held_ms >= self.max_hold_ms;
        if !both_books_fresh {
            return timed_out.then_some("TIME_EXPIRY");
        }
        if self
            .max_adverse_basis_widening_bps
            .is_some_and(|max_adv| (current_exec_basis_bps - entry_basis_bps) >= max_adv)
        {
            return Some("STOP_LOSS");
        }
        if self
            .target_exit_basis_bps
            .is_some_and(|target| current_exec_basis_bps <= target)
        {
            return Some("TAKE_PROFIT");
        }
        timed_out.then_some("TIME_EXPIRY")
    }
}

/// 根据策略净边际与链路 RTT 计算紧约束入场 IOC 滑点领口（严禁入场滑点领口大于策略自身净边际）。
pub fn compute_tight_entry_ioc_collar_bps(edge_bps: Decimal, rtt_ms: u64) -> Decimal {
    let rtt_extra = if rtt_ms > 120 {
        Decimal::from(((rtt_ms - 120) / 80).min(4))
    } else {
        Decimal::ZERO
    };
    if edge_bps <= Decimal::ZERO {
        return MIN_TIGHT_ENTRY_IOC_COLLAR_BPS;
    }
    let edge_budget = (edge_bps * dec!(0.80)).max(MIN_TIGHT_ENTRY_IOC_COLLAR_BPS);
    (edge_budget + rtt_extra)
        .min(edge_bps.max(MIN_TIGHT_ENTRY_IOC_COLLAR_BPS))
        .clamp(MIN_TIGHT_ENTRY_IOC_COLLAR_BPS, MAX_TIGHT_ENTRY_IOC_COLLAR_BPS)
        .round_dp(2)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exhaustive_position_lifecycle_covers_all_25_algorithms() {
        for algo in AlgorithmId::ALL {
            let lc = algo.position_lifecycle();
            let _fam = algo.family();
            let (win_ms, jump_bps) = algo.dedup_policy();
            assert!(win_ms > 0 && jump_bps > Decimal::ZERO);
            match algo {
                AlgorithmId::PerpSpatialTaker
                | AlgorithmId::SpatialMakerTaker
                | AlgorithmId::DislocationWickSniper
                | AlgorithmId::PerpBasisMeanReversion
                | AlgorithmId::LeadLagMakerBasisMr
                | AlgorithmId::DerivativesFundingLifecycle
                | AlgorithmId::CrossPerpFundingArb => {
                    assert_eq!(lc, PositionLifecycle::Hedged, "{algo:?} must be Hedged");
                }
                AlgorithmId::QuantPairMeanReversion | AlgorithmId::QuantXsMomentum => {
                    assert_eq!(lc, PositionLifecycle::Pair, "{algo:?} must be Pair");
                }
                AlgorithmId::SpatialTakerTaker
                | AlgorithmId::VipVolumeRebalanceAssist
                | AlgorithmId::AutoGraphTriangular
                | AlgorithmId::StablecoinBridgeFx => {
                    assert_eq!(lc, PositionLifecycle::None, "{algo:?} must be None");
                }
                _ => {
                    assert_eq!(lc, PositionLifecycle::Directional, "{algo:?} must be Directional");
                }
            }
        }
    }

    #[test]
    fn realign_same_symbol_preserves_spot_buy_fee_gross_up() {
        // Binance 现货 7.5 bps、$2,000 名义金额、标的价格 $100
        let spot_spec = StrategyMarketSpec::new(dec!(0.01), dec!(0.001), dec!(0.001), dec!(5), dec!(1));
        let perp_spec = StrategyMarketSpec::new(dec!(0.01), dec!(0.01), dec!(0.01), dec!(5), dec!(1));
        let fee = dec!(0.00075);
        let aligned = realign_same_symbol_dual_leg_sizing(DualLegRealignInput {
            buy_qty: dec!(20.020),
            sell_qty: dec!(20.00),
            buy_instrument: InstrumentType::Spot,
            spot_buy_fee_rate: fee,
            buy_price_usd: dec!(100),
            sell_price_usd: dec!(100),
            buy_spec: spot_spec,
            sell_spec: perp_spec,
        })
        .expect("realignment must succeed");
        assert_eq!(aligned.sell_order_qty, dec!(20));
        assert!(
            aligned.buy_order_qty > aligned.sell_order_qty,
            "spot buy leg must retain fee gross-up above sell_qty"
        );
        assert!(
            aligned.buy_order_qty * (Decimal::ONE - fee) >= aligned.sell_order_qty,
            "net received spot base must strictly cover short perp leg"
        );
        assert!(spot_spec.is_exact_step_multiple(aligned.buy_order_qty));
        assert!(perp_spec.is_exact_step_multiple(aligned.sell_order_qty));

        // 粗步长买腿（如 OKX 1 SOL 合约）配细步长卖腿（如 Binance 0.1 SOL）不得因先截卖腿导致买腿向上进位超额残差
        let okx_coarse = StrategyMarketSpec::new(dec!(0.01), dec!(1.0), dec!(1.0), dec!(5), dec!(1));
        let bn_fine = StrategyMarketSpec::new(dec!(0.01), dec!(0.1), dec!(0.1), dec!(5), dec!(1));
        let coarse_aligned = realign_same_symbol_dual_leg_sizing(DualLegRealignInput {
            buy_qty: dec!(3.3456),
            sell_qty: dec!(3.3456),
            buy_instrument: InstrumentType::Perp,
            spot_buy_fee_rate: Decimal::ZERO,
            buy_price_usd: dec!(149.45),
            sell_price_usd: dec!(150.10),
            buy_spec: okx_coarse,
            sell_spec: bn_fine,
        })
        .expect("coarse-buy / fine-sell realignment must succeed with zero dust");
        assert_eq!(coarse_aligned.buy_order_qty, dec!(3));
        assert_eq!(coarse_aligned.sell_order_qty, dec!(3));
    }

    #[test]
    fn fee_aware_exit_plan_requires_net_profit_after_round_trip_fees() {
        let plan = ExitPlan::derive_for_opportunity(
            AlgorithmId::QuantObiReversal,
            dec!(10.0),
            None,
            dec!(8.0),
        )
        .expect("directional exit plan");
        // 毛收益 +10 bps，扣除 8 bps 往返费后净收益仅 +2 bps，低于净止盈目标（9 bps），绝不能误触止盈！
        assert_eq!(
            plan.evaluate_directional_net_barrier(dec!(10.0), dec!(2.0), 10_000),
            None
        );
        // 毛收益 +18 bps -> 净收益 +10 bps >= 9 bps -> 触发净止盈
        assert_eq!(
            plan.evaluate_directional_net_barrier(dec!(18.0), dec!(10.0), 10_000),
            Some("TAKE_PROFIT")
        );
        // 紧约束入场领口绝不超过策略净边际
        assert!(compute_tight_entry_ioc_collar_bps(dec!(4.0), 200) <= dec!(4.0));
    }
}
