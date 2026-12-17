use std::fmt;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    ExchangeId, ExitPlan, InstrumentType, OpportunityIntentKind, PositionLifecycle, RoundTripCost,
    Side, StrategyFamily,
};

/// 四大基础套利大类枚举，用于顶层统计聚合与历史持久化归档分类。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyKind {
    Spatial,
    FundingRate,
    Triangular,
    Dislocation,
}

impl StrategyKind {
    /// 返回策略大类的可读英文展示名称。
    pub fn display_name(&self) -> &'static str {
        match self {
            StrategyKind::Spatial => "Cross-CEX Spatial",
            StrategyKind::FundingRate => "Spot-Perp Funding",
            StrategyKind::Triangular => "Triangular Cycle",
            StrategyKind::Dislocation => "Dislocation Wick Sniper",
        }
    }
}

impl fmt::Display for StrategyKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.display_name())
    }
}

/// 覆盖全系统 22 种套利、规则量化、被动做市与机器学习子策略的强类型唯一标识，彻底替代魔数 `route_key` 字符串前缀匹配。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlgorithmId {
    SpatialTakerTaker,
    SpatialMakerTaker,
    PerpSpatialTaker,
    PerpBasisMeanReversion,
    LeadLagMakerBasisMr,
    VipVolumeRebalanceAssist,
    DerivativesFundingLifecycle,
    CrossPerpFundingArb,
    AutoGraphTriangular,
    StablecoinBridgeFx,
    DislocationWickSniper,
    QuantXsMomentum,
    QuantObiReversal,
    QuantVolBreakout,
    QuantMlGbdt,
    QuantHlCascade,
    QuantFundingSnapback,
    QuantOfiLeadLag,
    QuantAdaptiveGrid,
    QuantPairMeanReversion,
    QuantBollingerLimitFade,
    QuantAsMarketMaker,
    QuantMtfTrendTrailing,
    QuantOiFundingSqueeze,
    QuantCvdAbsorptionDivergence,
}

impl AlgorithmId {
    /// 全量 25 种标准算法枚举常量表。
    pub const ALL: [AlgorithmId; 25] = [
        AlgorithmId::SpatialTakerTaker,
        AlgorithmId::SpatialMakerTaker,
        AlgorithmId::PerpSpatialTaker,
        AlgorithmId::PerpBasisMeanReversion,
        AlgorithmId::LeadLagMakerBasisMr,
        AlgorithmId::VipVolumeRebalanceAssist,
        AlgorithmId::DerivativesFundingLifecycle,
        AlgorithmId::CrossPerpFundingArb,
        AlgorithmId::AutoGraphTriangular,
        AlgorithmId::StablecoinBridgeFx,
        AlgorithmId::DislocationWickSniper,
        AlgorithmId::QuantXsMomentum,
        AlgorithmId::QuantObiReversal,
        AlgorithmId::QuantVolBreakout,
        AlgorithmId::QuantMlGbdt,
        AlgorithmId::QuantHlCascade,
        AlgorithmId::QuantFundingSnapback,
        AlgorithmId::QuantOfiLeadLag,
        AlgorithmId::QuantAdaptiveGrid,
        AlgorithmId::QuantPairMeanReversion,
        AlgorithmId::QuantBollingerLimitFade,
        AlgorithmId::QuantAsMarketMaker,
        AlgorithmId::QuantMtfTrendTrailing,
        AlgorithmId::QuantOiFundingSqueeze,
        AlgorithmId::QuantCvdAbsorptionDivergence,
    ];

    /// 返回与策略实例 `archetype_key` 一一对应的标准键名。
    pub fn archetype_key(&self) -> &'static str {
        match self {
            AlgorithmId::SpatialTakerTaker => "spatial_taker_taker",
            AlgorithmId::SpatialMakerTaker => "spatial_maker_taker",
            AlgorithmId::PerpSpatialTaker => "perp_spatial_taker",
            AlgorithmId::PerpBasisMeanReversion => "perp_basis_mean_reversion",
            AlgorithmId::LeadLagMakerBasisMr => "lead_lag_maker_basis_mr",
            AlgorithmId::VipVolumeRebalanceAssist => "vip_volume_rebalance_assist",
            AlgorithmId::DerivativesFundingLifecycle => "derivatives_funding_lifecycle",
            AlgorithmId::CrossPerpFundingArb => "cross_perp_funding_arb",
            AlgorithmId::AutoGraphTriangular => "auto_graph_triangular",
            AlgorithmId::StablecoinBridgeFx => "stablecoin_bridge_fx",
            AlgorithmId::DislocationWickSniper => "dislocation_wick_sniper",
            AlgorithmId::QuantXsMomentum => "quant_xs_momentum",
            AlgorithmId::QuantObiReversal => "quant_obi_reversal",
            AlgorithmId::QuantVolBreakout => "quant_vol_breakout",
            AlgorithmId::QuantMlGbdt => "quant_ml_gbdt",
            AlgorithmId::QuantHlCascade => "quant_hl_cascade",
            AlgorithmId::QuantFundingSnapback => "quant_funding_snapback",
            AlgorithmId::QuantOfiLeadLag => "quant_ofi_lead_lag",
            AlgorithmId::QuantAdaptiveGrid => "quant_adaptive_grid",
            AlgorithmId::QuantPairMeanReversion => "quant_pair_mean_reversion",
            AlgorithmId::QuantBollingerLimitFade => "quant_bollinger_limit_fade",
            AlgorithmId::QuantAsMarketMaker => "quant_as_market_maker",
            AlgorithmId::QuantMtfTrendTrailing => "quant_mtf_trend_trailing",
            AlgorithmId::QuantOiFundingSqueeze => "quant_oi_funding_squeeze",
            AlgorithmId::QuantCvdAbsorptionDivergence => "quant_cvd_absorption_divergence",
        }
    }

    /// 返回前端 24 大算法排行榜聚合短键（`VipVolumeRebalanceAssist` 归入现货跨所搬砖维度）。
    pub fn leaderboard_key(&self) -> &'static str {
        match self {
            AlgorithmId::SpatialTakerTaker | AlgorithmId::VipVolumeRebalanceAssist => "spatial_spot",
            AlgorithmId::SpatialMakerTaker => "maker_taker",
            AlgorithmId::PerpSpatialTaker => "perp_spatial",
            AlgorithmId::PerpBasisMeanReversion => "basis_mr",
            AlgorithmId::LeadLagMakerBasisMr => "lead_basis_mr",
            AlgorithmId::DerivativesFundingLifecycle => "spot_funding",
            AlgorithmId::CrossPerpFundingArb => "cross_funding",
            AlgorithmId::AutoGraphTriangular => "triangular",
            AlgorithmId::StablecoinBridgeFx => "stable_bridge",
            AlgorithmId::DislocationWickSniper => "dislocation",
            AlgorithmId::QuantXsMomentum => "quant_xs",
            AlgorithmId::QuantObiReversal => "quant_obi",
            AlgorithmId::QuantVolBreakout => "quant_breakout",
            AlgorithmId::QuantMlGbdt => "quant_ml",
            AlgorithmId::QuantHlCascade => "quant_hl_cascade",
            AlgorithmId::QuantFundingSnapback => "quant_snapback",
            AlgorithmId::QuantOfiLeadLag => "quant_ofi",
            AlgorithmId::QuantAdaptiveGrid => "quant_grid",
            AlgorithmId::QuantPairMeanReversion => "quant_pair_mr",
            AlgorithmId::QuantBollingerLimitFade => "quant_bb_fade",
            AlgorithmId::QuantAsMarketMaker => "quant_as_mm",
            AlgorithmId::QuantMtfTrendTrailing => "quant_mtf_cta",
            AlgorithmId::QuantOiFundingSqueeze => "quant_oi_squeeze",
            AlgorithmId::QuantCvdAbsorptionDivergence => "quant_cvd_div",
        }
    }

    /// 返回该子策略所属的顶层策略大类。
    pub fn strategy_kind(&self) -> StrategyKind {
        match self {
            AlgorithmId::SpatialTakerTaker
            | AlgorithmId::SpatialMakerTaker
            | AlgorithmId::PerpSpatialTaker
            | AlgorithmId::PerpBasisMeanReversion
            | AlgorithmId::LeadLagMakerBasisMr
            | AlgorithmId::VipVolumeRebalanceAssist
            | AlgorithmId::QuantXsMomentum
            | AlgorithmId::QuantMlGbdt
            | AlgorithmId::QuantOfiLeadLag
            | AlgorithmId::QuantAdaptiveGrid
            | AlgorithmId::QuantPairMeanReversion
            | AlgorithmId::QuantAsMarketMaker => StrategyKind::Spatial,
            AlgorithmId::DerivativesFundingLifecycle | AlgorithmId::CrossPerpFundingArb => {
                StrategyKind::FundingRate
            }
            AlgorithmId::AutoGraphTriangular | AlgorithmId::StablecoinBridgeFx => {
                StrategyKind::Triangular
            }
            AlgorithmId::DislocationWickSniper
            | AlgorithmId::QuantObiReversal
            | AlgorithmId::QuantVolBreakout
            | AlgorithmId::QuantHlCascade
            | AlgorithmId::QuantFundingSnapback
            | AlgorithmId::QuantBollingerLimitFade
            | AlgorithmId::QuantMtfTrendTrailing
            | AlgorithmId::QuantOiFundingSqueeze
            | AlgorithmId::QuantCvdAbsorptionDivergence => StrategyKind::Dislocation,
        }
    }

    /// 判断该算法是否采用「从盘 Post-Only 被动挂单驻留 -> 成交后主盘瞬时吃单对冲」执行路径。
    pub fn is_maker_first_hedge(&self) -> bool {
        matches!(
            self,
            AlgorithmId::SpatialMakerTaker | AlgorithmId::LeadLagMakerBasisMr
        )
    }

    /// 判断该算法是否为单腿 Post-Only 被动挂单入场（盘口异动即时撤单、未成交零敞口不记连续拒单熔断）的震荡/吸收信号策略。
    pub fn is_single_leg_passive_maker(&self) -> bool {
        matches!(
            self,
            AlgorithmId::QuantAdaptiveGrid
                | AlgorithmId::QuantBollingerLimitFade
                | AlgorithmId::QuantAsMarketMaker
                | AlgorithmId::QuantCvdAbsorptionDivergence
        )
    }

    /// 判断该算法是否为中周期波段信号策略（采用 ATR 吊灯移动止盈 `TRAILING_STOP` 让单边波段利润奔跑）。
    pub const fn is_swing_trailing_signal(self) -> bool {
        matches!(
            self,
            AlgorithmId::QuantMtfTrendTrailing
                | AlgorithmId::QuantOiFundingSqueeze
                | AlgorithmId::QuantCvdAbsorptionDivergence
        )
    }

    /// 返回单腿波段/接针/瀑布策略的统一三屏障与 Chandelier 追踪止盈规格 `(max_hold_ms, tp_bps, sl_bps, activation_bps, retrace_bps)`（实盘 OMS 与回测 1:1 严格同源）。
    pub fn swing_trailing_barrier_spec(self) -> Option<(u64, Decimal, Decimal, Decimal, Decimal)> {
        match self {
            AlgorithmId::QuantMtfTrendTrailing => {
                Some((7_200_000, dec!(260.0), -dec!(36.0), dec!(55.0), dec!(22.0)))
            }
            AlgorithmId::QuantOiFundingSqueeze => {
                Some((5_400_000, dec!(220.0), -dec!(34.0), dec!(48.0), dec!(20.0)))
            }
            AlgorithmId::QuantCvdAbsorptionDivergence => {
                Some((3_600_000, dec!(180.0), -dec!(28.0), dec!(36.0), dec!(15.0)))
            }
            AlgorithmId::QuantBollingerLimitFade => {
                Some((1_800_000, dec!(36.0), -dec!(50.0), dec!(20.0), dec!(8.0)))
            }
            AlgorithmId::QuantHlCascade => {
                Some((1_800_000, dec!(120.0), -dec!(45.0), dec!(28.0), dec!(11.0)))
            }
            _ => None,
        }
    }

    /// 判断该算法是否为双币对等市值多空统计配对策略（双腿共享配对组联合三屏障退出）。
    pub fn is_pair_stat_arb(&self) -> bool {
        matches!(
            self,
            AlgorithmId::QuantPairMeanReversion | AlgorithmId::QuantXsMomentum
        )
    }

    /// 穷尽映射全系统 25 种算法的持仓生命周期归属（无通配符，编译期强约束）。
    pub const fn position_lifecycle(self) -> PositionLifecycle {
        match self {
            AlgorithmId::DerivativesFundingLifecycle
            | AlgorithmId::CrossPerpFundingArb
            | AlgorithmId::PerpBasisMeanReversion
            | AlgorithmId::LeadLagMakerBasisMr
            | AlgorithmId::PerpSpatialTaker
            | AlgorithmId::SpatialMakerTaker
            | AlgorithmId::DislocationWickSniper => PositionLifecycle::Hedged,
            AlgorithmId::QuantPairMeanReversion | AlgorithmId::QuantXsMomentum => {
                PositionLifecycle::Pair
            }
            AlgorithmId::QuantObiReversal
            | AlgorithmId::QuantVolBreakout
            | AlgorithmId::QuantMlGbdt
            | AlgorithmId::QuantHlCascade
            | AlgorithmId::QuantFundingSnapback
            | AlgorithmId::QuantOfiLeadLag
            | AlgorithmId::QuantAdaptiveGrid
            | AlgorithmId::QuantBollingerLimitFade
            | AlgorithmId::QuantAsMarketMaker
            | AlgorithmId::QuantMtfTrendTrailing
            | AlgorithmId::QuantOiFundingSqueeze
            | AlgorithmId::QuantCvdAbsorptionDivergence => PositionLifecycle::Directional,
            AlgorithmId::SpatialTakerTaker
            | AlgorithmId::VipVolumeRebalanceAssist
            | AlgorithmId::AutoGraphTriangular
            | AlgorithmId::StablecoinBridgeFx => PositionLifecycle::None,
        }
    }

    /// 返回对冲型算法在 `HedgedPosition.position_archetype` 中使用的标准持久化标识。
    pub const fn hedged_archetype_tag(self) -> &'static str {
        match self {
            AlgorithmId::DerivativesFundingLifecycle => "spot_perp_funding",
            AlgorithmId::CrossPerpFundingArb => "cross_perp_funding",
            AlgorithmId::PerpBasisMeanReversion => "perp_basis_mr",
            AlgorithmId::LeadLagMakerBasisMr => "lead_basis_mr",
            AlgorithmId::PerpSpatialTaker => "perp_spatial_taker",
            AlgorithmId::SpatialMakerTaker => "spatial_maker_taker",
            AlgorithmId::DislocationWickSniper => "dislocation_hedged",
            _ => "spatial",
        }
    }

    /// 穷尽映射全系统 25 种算法所属的独立经济逻辑家族（供家族级 Walk-Forward 多重检验门禁使用）。
    pub const fn family(self) -> StrategyFamily {
        match self {
            AlgorithmId::SpatialTakerTaker
            | AlgorithmId::SpatialMakerTaker
            | AlgorithmId::PerpSpatialTaker
            | AlgorithmId::DislocationWickSniper
            | AlgorithmId::VipVolumeRebalanceAssist
            | AlgorithmId::AutoGraphTriangular
            | AlgorithmId::StablecoinBridgeFx => StrategyFamily::CrossVenueLevels,
            AlgorithmId::PerpBasisMeanReversion
            | AlgorithmId::LeadLagMakerBasisMr
            | AlgorithmId::QuantPairMeanReversion
            | AlgorithmId::QuantXsMomentum => StrategyFamily::BasisAndPairs,
            AlgorithmId::DerivativesFundingLifecycle
            | AlgorithmId::CrossPerpFundingArb
            | AlgorithmId::QuantFundingSnapback
            | AlgorithmId::QuantOiFundingSqueeze => StrategyFamily::FundingAndCarry,
            AlgorithmId::QuantAdaptiveGrid
            | AlgorithmId::QuantAsMarketMaker
            | AlgorithmId::QuantBollingerLimitFade
            | AlgorithmId::QuantCvdAbsorptionDivergence => StrategyFamily::PassiveMaker,
            AlgorithmId::QuantObiReversal
            | AlgorithmId::QuantOfiLeadLag
            | AlgorithmId::QuantVolBreakout
            | AlgorithmId::QuantMtfTrendTrailing
            | AlgorithmId::QuantHlCascade => StrategyFamily::DirectionalMomentumAndMicro,
            AlgorithmId::QuantMlGbdt => StrategyFamily::MachineLearning,
        }
    }

    /// 穷尽声明当前算法是否硬依赖真实多档 L2 订单簿深度（无 L2 仅 BBO 时，返回 `true` 的算法必须严格 Fail-Closed 阻断信号与执行）。
    pub const fn requires_multi_level_l2(self) -> bool {
        matches!(
            self,
            AlgorithmId::SpatialTakerTaker
                | AlgorithmId::VipVolumeRebalanceAssist
                | AlgorithmId::PerpSpatialTaker
                | AlgorithmId::SpatialMakerTaker
                | AlgorithmId::PerpBasisMeanReversion
                | AlgorithmId::LeadLagMakerBasisMr
                | AlgorithmId::DislocationWickSniper
                | AlgorithmId::QuantObiReversal
                | AlgorithmId::QuantVolBreakout
                | AlgorithmId::QuantOfiLeadLag
                | AlgorithmId::QuantBollingerLimitFade
                | AlgorithmId::QuantAdaptiveGrid
                | AlgorithmId::QuantAsMarketMaker
                | AlgorithmId::QuantMtfTrendTrailing
                | AlgorithmId::QuantOiFundingSqueeze
                | AlgorithmId::QuantCvdAbsorptionDivergence
                | AlgorithmId::QuantHlCascade
                | AlgorithmId::QuantFundingSnapback
                | AlgorithmId::QuantMlGbdt
        )
    }

    /// 标记是否属于 VIP0 + 纯 BBO 条件下默认具备独立结构性收益的核心低换手 Alpha（仅资金费/基差 Carry 默认具备实盘资格；慢频日线级 Stat-Arb 须通过样本外 Walk-Forward 门禁后晋升）。
    pub const fn default_live_eligible(self) -> bool {
        matches!(
            self,
            AlgorithmId::DerivativesFundingLifecycle | AlgorithmId::CrossPerpFundingArb
        )
    }

    /// 全局唯一信号去重窗口 `(window_ms, min_edge_jump_bps)` 事实源（消除策略层与工作节点多份副本）。
    pub fn dedup_policy(self) -> (i64, Decimal) {
        match self {
            AlgorithmId::QuantXsMomentum | AlgorithmId::QuantPairMeanReversion => {
                (25_000, dec!(3.5))
            }
            AlgorithmId::QuantVolBreakout | AlgorithmId::QuantMlGbdt => (20_000, dec!(3.5)),
            AlgorithmId::QuantHlCascade
            | AlgorithmId::QuantFundingSnapback
            | AlgorithmId::QuantBollingerLimitFade => (15_000, dec!(3.0)),
            AlgorithmId::QuantObiReversal
            | AlgorithmId::QuantOfiLeadLag
            | AlgorithmId::QuantAdaptiveGrid => (10_000, dec!(2.5)),
            AlgorithmId::QuantAsMarketMaker => (6_000, dec!(2.0)),
            AlgorithmId::QuantMtfTrendTrailing
            | AlgorithmId::QuantOiFundingSqueeze
            | AlgorithmId::QuantCvdAbsorptionDivergence => (60_000, dec!(5.0)),
            AlgorithmId::DerivativesFundingLifecycle | AlgorithmId::CrossPerpFundingArb => {
                (12_000, dec!(3.0))
            }
            AlgorithmId::SpatialTakerTaker
            | AlgorithmId::SpatialMakerTaker
            | AlgorithmId::PerpSpatialTaker
            | AlgorithmId::PerpBasisMeanReversion
            | AlgorithmId::LeadLagMakerBasisMr
            | AlgorithmId::VipVolumeRebalanceAssist
            | AlgorithmId::AutoGraphTriangular
            | AlgorithmId::StablecoinBridgeFx
            | AlgorithmId::DislocationWickSniper => (1_500, dec!(0.5)),
        }
    }

    /// 判断该算法是否需要纳入 `PositionManager` 生命周期监控与自动退场闭环。
    pub const fn is_lifecycle_position(&self) -> bool {
        !matches!(self.position_lifecycle(), PositionLifecycle::None)
    }

    /// 从配置或租约中的 `archetype_key`（含历史兼容别名）解析强类型 `AlgorithmId`。
    pub fn from_archetype_key(raw: &str) -> Option<Self> {
        match raw.trim() {
            "spatial_taker_taker" => Some(AlgorithmId::SpatialTakerTaker),
            "spatial_maker_taker" => Some(AlgorithmId::SpatialMakerTaker),
            "perp_spatial_taker" => Some(AlgorithmId::PerpSpatialTaker),
            "perp_basis_mean_reversion" => Some(AlgorithmId::PerpBasisMeanReversion),
            "lead_lag_maker_basis_mr" => Some(AlgorithmId::LeadLagMakerBasisMr),
            "vip_volume_rebalance_assist" => Some(AlgorithmId::VipVolumeRebalanceAssist),
            "derivatives_funding_lifecycle" => Some(AlgorithmId::DerivativesFundingLifecycle),
            "cross_perp_funding_arb" => Some(AlgorithmId::CrossPerpFundingArb),
            "auto_graph_triangular" => Some(AlgorithmId::AutoGraphTriangular),
            "stablecoin_bridge_fx" => Some(AlgorithmId::StablecoinBridgeFx),
            "dislocation_wick_sniper" => Some(AlgorithmId::DislocationWickSniper),
            "quant_xs_momentum" | "quant_cross_sectional_momentum" => {
                Some(AlgorithmId::QuantXsMomentum)
            }
            "quant_obi_reversal" | "quant_micro_obi_reversal" => {
                Some(AlgorithmId::QuantObiReversal)
            }
            "quant_vol_breakout" | "quant_volatility_breakout" => {
                Some(AlgorithmId::QuantVolBreakout)
            }
            "quant_ml_gbdt" | "quant_self_evolving_ml" => Some(AlgorithmId::QuantMlGbdt),
            "quant_hl_cascade" | "quant_onchain_liquidation_cascade" => {
                Some(AlgorithmId::QuantHlCascade)
            }
            "quant_funding_snapback" => Some(AlgorithmId::QuantFundingSnapback),
            "quant_ofi_lead_lag" => Some(AlgorithmId::QuantOfiLeadLag),
            "quant_adaptive_grid" => Some(AlgorithmId::QuantAdaptiveGrid),
            "quant_pair_mean_reversion" => Some(AlgorithmId::QuantPairMeanReversion),
            "quant_bollinger_limit_fade" => Some(AlgorithmId::QuantBollingerLimitFade),
            "quant_as_market_maker" => Some(AlgorithmId::QuantAsMarketMaker),
            "quant_mtf_trend_trailing" => Some(AlgorithmId::QuantMtfTrendTrailing),
            "quant_oi_funding_squeeze" => Some(AlgorithmId::QuantOiFundingSqueeze),
            "quant_cvd_absorption_divergence" => Some(AlgorithmId::QuantCvdAbsorptionDivergence),
            _ => None,
        }
    }

    /// 仅为未携带 `algorithm` 字段的历史持久化记录提供唯一集中的向后兼容推断入口。
    pub fn infer_from_legacy_route(strategy: StrategyKind, route_key: &str) -> Self {
        let rk = route_key.trim();
        if rk.starts_with("quant_xs:") {
            AlgorithmId::QuantXsMomentum
        } else if rk.starts_with("quant_obi:") {
            AlgorithmId::QuantObiReversal
        } else if rk.starts_with("quant_breakout:") {
            AlgorithmId::QuantVolBreakout
        } else if rk.starts_with("quant_ml:") {
            AlgorithmId::QuantMlGbdt
        } else if rk.starts_with("quant_hl_cascade:") {
            AlgorithmId::QuantHlCascade
        } else if rk.starts_with("quant_snapback:") {
            AlgorithmId::QuantFundingSnapback
        } else if rk.starts_with("quant_ofi:") {
            AlgorithmId::QuantOfiLeadLag
        } else if rk.starts_with("quant_grid:") {
            AlgorithmId::QuantAdaptiveGrid
        } else if rk.starts_with("quant_pair_mr:") {
            AlgorithmId::QuantPairMeanReversion
        } else if rk.starts_with("quant_bb_fade:") {
            AlgorithmId::QuantBollingerLimitFade
        } else if rk.starts_with("quant_as_mm:") {
            AlgorithmId::QuantAsMarketMaker
        } else if rk.starts_with("quant_mtf_cta:") {
            AlgorithmId::QuantMtfTrendTrailing
        } else if rk.starts_with("quant_oi_squeeze:") {
            AlgorithmId::QuantOiFundingSqueeze
        } else if rk.starts_with("quant_cvd_div:") {
            AlgorithmId::QuantCvdAbsorptionDivergence
        } else if rk.starts_with("lead_basis_mr:") {
            AlgorithmId::LeadLagMakerBasisMr
        } else if rk.starts_with("maker_taker:") {
            AlgorithmId::SpatialMakerTaker
        } else if rk.starts_with("perp_spatial:") {
            AlgorithmId::PerpSpatialTaker
        } else if rk.starts_with("basis_mr:") {
            AlgorithmId::PerpBasisMeanReversion
        } else if rk.starts_with("cross_funding:") {
            AlgorithmId::CrossPerpFundingArb
        } else if rk.starts_with("stable_bridge:") {
            AlgorithmId::StablecoinBridgeFx
        } else if rk.starts_with("dislocation:") || strategy == StrategyKind::Dislocation {
            AlgorithmId::DislocationWickSniper
        } else if rk.starts_with("tri:") || strategy == StrategyKind::Triangular {
            AlgorithmId::AutoGraphTriangular
        } else if rk.starts_with("funding:") || strategy == StrategyKind::FundingRate {
            AlgorithmId::DerivativesFundingLifecycle
        } else {
            AlgorithmId::SpatialTakerTaker
        }
    }

    /// 判断策略租约绑定的算法原型是否允许消费某候选信号（`VipVolumeRebalanceAssist` 租约允许消费双边吃单平衡信号）。
    pub fn lease_accepts_opportunity(lease_algo: Self, opp_algo: Self) -> bool {
        if lease_algo == opp_algo {
            return true;
        }
        lease_algo == AlgorithmId::VipVolumeRebalanceAssist
            && matches!(
                opp_algo,
                AlgorithmId::SpatialTakerTaker | AlgorithmId::PerpSpatialTaker
            )
    }
}

impl fmt::Display for AlgorithmId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.archetype_key())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlannedLeg {
    pub leg_index: usize,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub side: Side,
    pub expected_price: Decimal,
    pub quantity: Decimal,
    /// 发单前预分配并与本地崩溃恢复 WAL 严格一致的幂等客户端订单号（`None` 时由协调器在写 WAL 前统一分配）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<String>,
    /// 是否强制只减仓委托。
    #[serde(default)]
    pub reduce_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArbitrageOpportunity {
    pub id: Uuid,
    pub strategy: StrategyKind,
    /// 强类型子算法标识；旧版持久化数据缺失时反序列化为 `None` 并由 `resolved_algorithm()` 兼容解析。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub algorithm: Option<AlgorithmId>,
    pub route_key: String,
    pub summary: String,
    pub gross_edge_bps: Decimal,
    pub estimated_fees_bps: Decimal,
    pub net_edge_bps: Decimal,
    pub notional_usd: Decimal,
    pub expected_profit_usd: Decimal,
    pub annualized_yield_pct: Option<Decimal>,
    pub legs: Vec<PlannedLeg>,
    pub detected_at_ms: i64,
    /// 开仓 vs 只减仓退场意图分类（默认 `Entry`，负费率 flip exit 等退场意图显式设为 `ReduceOnlyExit`）。
    #[serde(default)]
    pub intent_kind: OpportunityIntentKind,
    /// 扣费感知的统一退出计划（实盘 OMS、崩溃 WAL、Paper 与回测共享）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_plan: Option<ExitPlan>,
    /// 全口径往返成本拆分明细（含入/出场 L2 冲击、双边费、点差、步长与资金占用）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_breakdown: Option<RoundTripCost>,
}

impl ArbitrageOpportunity {
    /// 返回强类型子策略算法标识，优先读取显式字段，历史数据回退至集中解析器。
    pub fn resolved_algorithm(&self) -> AlgorithmId {
        self.algorithm
            .unwrap_or_else(|| AlgorithmId::infer_from_legacy_route(self.strategy, &self.route_key))
    }

    /// 显式绑定强类型子策略算法标识并返回自身。
    pub fn with_algorithm(mut self, algorithm: AlgorithmId) -> Self {
        self.algorithm = Some(algorithm);
        self
    }

    /// 判断该机会是否为只减仓平仓意图（绝不经过开仓防重复门禁与最低开仓净利门禁）。
    pub fn is_reduce_only_exit(&self) -> bool {
        self.intent_kind == OpportunityIntentKind::ReduceOnlyExit
    }

    /// 结合意图类型与实际腿结构解析该机会的有效持仓生命周期。
    pub fn effective_position_lifecycle(&self) -> PositionLifecycle {
        if self.is_reduce_only_exit() {
            return PositionLifecycle::None;
        }
        let algo = self.resolved_algorithm();
        if algo == AlgorithmId::DislocationWickSniper && self.legs.len() == 1 {
            return PositionLifecycle::Directional;
        }
        if algo == AlgorithmId::SpatialMakerTaker
            && !self.legs.is_empty()
            && self.legs.iter().all(|l| l.instrument == InstrumentType::Spot)
        {
            return PositionLifecycle::None;
        }
        algo.position_lifecycle()
    }
}
