//! 策略实例生命周期状态机（`StrategyInstance`）、单实例止损熔断护盾、损益资金费归因与实时监控视图组装器。

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstanceLifecycleStage {
    Backtest,
    /// 100% live market feed evaluation + 50ms/150ms post-signal Alpha Decay measurement, zero orders sent
    ShadowPaper,
    /// Small capped notional ($50~$250) live/paper validation
    CanaryLive,
    /// Full allocated capital execution
    ProductionLive,
}

/// 单策略独立亏损保护触发后的自动处置动作。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LossProtectionAction {
    /// 立即停止该策略，并自动市价平掉关联在途仓位（现货策略同步卖出现货止损）。
    #[default]
    #[serde(alias = "close_and_stop")]
    StopAndUnwind,
    /// 仅立即停止该策略不再开新单，保留当前在途持仓由人工处置。
    #[serde(alias = "continue_trading")]
    StopOnly,
}

fn default_survival_max_losing_streak() -> u32 {
    8
}
fn default_max_drawdown_demotion_pct() -> Decimal {
    dec!(2.0)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyInstance {
    pub instance_id: String,
    pub name: String,
    pub archetype: StrategyArchetype,
    pub stage: InstanceLifecycleStage,
    pub enabled: bool,
    pub allocated_capital_usd: Decimal,
    pub symbols: Vec<String>,
    pub account_ids: Vec<String>,
    /// 跨所策略的主交易所账户（定价基准与对冲流动性兜底盘，如 `bn-main`）
    #[serde(default)]
    pub primary_account_id: Option<String>,
    /// 跨所策略的套利目标交易所账户列表（价差捕捉、被动挂单或插针狙击从盘，如 `["astralx-main"]`）
    #[serde(default)]
    pub target_account_ids: Vec<String>,
    pub depth_tier: DepthTier,
    pub min_net_spread_bps: Decimal,
    pub order_notional_usd: Decimal,
    /// For Maker-Taker: max ms to rest passive Post-Only order before cancel/refresh
    pub maker_timeout_ms: u64,
    /// For Derivatives Funding: TWAP per-slice order size USD & max break-even days
    pub twap_slice_usd: Decimal,
    pub max_breakeven_days: Decimal,
    /// For VIP Volume / Rebalance mode: daily max fee burn USD
    pub daily_fee_budget_usd: Decimal,
    pub realized_pnl_usd: Decimal,
    pub trades_count: u64,
    pub shadow_signals_count: u64,
    pub alpha_decay_50ms_survival_pct: Decimal,
    /// 单策略独立最大允许净亏损阈值（USD，`<= 0` 表示未启用单策略亏损保护）。
    #[serde(default)]
    pub max_loss_usd: Decimal,
    /// 触发单策略亏损保护时的自动执行动作（默认停止并自动平仓/卖出现货止损）。
    #[serde(default)]
    pub loss_protection_action: LossProtectionAction,
    /// 当前保护周期起算的已实现盈亏基线（人工解除保护重启时锚定为当前累计已实现盈亏）。
    #[serde(default)]
    pub loss_guard_baseline_pnl_usd: Decimal,
    /// 是否因达到单策略亏损上限而被自动熔断停跑。
    #[serde(default)]
    pub loss_guard_tripped: bool,
    /// 最近一次触发单策略亏损保护的详细原因。
    #[serde(default)]
    pub loss_guard_reason: Option<String>,
    /// 最近一次触发单策略亏损保护的毫秒时间戳。
    #[serde(default)]
    pub loss_guard_tripped_at_ms: Option<i64>,
    /// 单策略目标最优永续合约杠杆倍数（`<= 0` 时自动取当前策略模型的推荐最优杠杆）。
    #[serde(default)]
    pub target_leverage: Decimal,
    /// 暂停新订单开关：开启后拒绝一切新开仓信号，但保持策略租约与行情订阅以继续维护存量仓位和在途挂单。
    #[serde(default)]
    pub pause_new_orders: bool,
    /// 策略最近一次启用的单调递增毫秒序号（用于同账户池抢占时保障先运行策略优先）。
    #[serde(default)]
    pub activated_at_ms: i64,
    /// 乐观锁（CAS）单调递增策略实例修订版本号（防止多操作员并发修改参数互相覆盖）。
    #[serde(default = "super::default_rule_entity_version")]
    pub version: u64,
    /// 策略上线后连续净亏损成交笔数（盈利即清零，触达 `max_consecutive_losing_trades` 自动降级下架）。
    #[serde(default)]
    pub consecutive_losing_trades: u32,
    /// 存活规则：允许的最大连续亏损笔数阈值（默认 `8` 笔）。
    #[serde(default = "default_survival_max_losing_streak")]
    pub max_consecutive_losing_trades: u32,
    /// 策略生命周期内记录的最高累计已实现盈亏高水位（USD，用于回撤永久降级判定）。
    #[serde(default)]
    pub peak_realized_pnl_usd: Decimal,
    /// 策略累计回撤占分配资金的永久降级红线（%，默认 `2.0%`）。
    #[serde(default = "default_max_drawdown_demotion_pct")]
    pub max_drawdown_demotion_pct: Decimal,
}

impl Default for StrategyInstance {
    fn default() -> Self {
        Self {
            instance_id: String::new(),
            name: String::new(),
            archetype: StrategyArchetype::SpatialTakerTaker,
            stage: InstanceLifecycleStage::ShadowPaper,
            enabled: true,
            allocated_capital_usd: dec!(15000),
            symbols: Vec::new(),
            account_ids: Vec::new(),
            primary_account_id: None,
            target_account_ids: Vec::new(),
            depth_tier: DepthTier::Bbo,
            min_net_spread_bps: dec!(4.0),
            order_notional_usd: dec!(1000),
            maker_timeout_ms: 0,
            twap_slice_usd: dec!(1000),
            max_breakeven_days: dec!(2.0),
            daily_fee_budget_usd: Decimal::ZERO,
            realized_pnl_usd: Decimal::ZERO,
            trades_count: 0,
            shadow_signals_count: 0,
            alpha_decay_50ms_survival_pct: dec!(90.0),
            max_loss_usd: Decimal::ZERO,
            loss_protection_action: LossProtectionAction::StopAndUnwind,
            loss_guard_baseline_pnl_usd: Decimal::ZERO,
            loss_guard_tripped: false,
            loss_guard_reason: None,
            loss_guard_tripped_at_ms: None,
            target_leverage: Decimal::ZERO,
            pause_new_orders: false,
            activated_at_ms: 0,
            version: 1,
            consecutive_losing_trades: 0,
            max_consecutive_losing_trades: default_survival_max_losing_streak(),
            peak_realized_pnl_usd: Decimal::ZERO,
            max_drawdown_demotion_pct: default_max_drawdown_demotion_pct(),
        }
    }
}

impl StrategyInstance {
    /// 返回当前策略实际生效的目标最优杠杆倍数（纯现货固定 `1x`，未显式指定时取策略模型推荐值并限制在 `1x~20x`）。
    pub fn effective_target_leverage(&self) -> Decimal {
        if !self.archetype.uses_perp() {
            return Decimal::ONE;
        }
        let raw = if self.target_leverage >= Decimal::ONE {
            self.target_leverage
        } else {
            self.archetype.default_optimal_leverage()
        };
        raw.clamp(Decimal::ONE, dec!(20))
    }

    pub(super) fn infer_exchange_from_account_id(acc_id: &str) -> Option<ExchangeId> {
        let lower = acc_id.trim().to_lowercase();
        if lower.starts_with("bn") || lower.contains("binance") {
            Some(ExchangeId::Binance)
        } else if lower.starts_with("okx") {
            Some(ExchangeId::Okx)
        } else if lower.starts_with("byb") || lower.contains("bybit") {
            Some(ExchangeId::Bybit)
        } else if lower.starts_with("ast") || lower.contains("astralx") {
            Some(ExchangeId::Astralx)
        } else if lower.starts_with("hot") || lower.contains("hotcoin") {
            Some(ExchangeId::Hotcoin)
        } else if lower.starts_with("hl") || lower.contains("hyperliquid") {
            Some(ExchangeId::Hyperliquid)
        } else {
            None
        }
    }

    pub(super) fn resolve_account_exchange(
        acc_id: &str,
        registry: Option<&AccountRegistry>,
        require_enabled: bool,
    ) -> Option<ExchangeId> {
        match registry {
            Some(reg) => reg
                .get(acc_id)
                .filter(|a| !require_enabled || a.enabled)
                .map(|a| a.exchange),
            None => Self::infer_exchange_from_account_id(acc_id),
        }
    }

    /// 归一化策略实例的账户角色绑定：跨所策略自动补全或同步 `primary_account_id` + `target_account_ids` 与 `account_ids` 合集；单所策略清空主从字段。
    pub fn normalize_account_roles(&mut self, registry: Option<&AccountRegistry>) {
        if !self.archetype.is_cross_exchange() {
            self.primary_account_id = None;
            self.target_account_ids.clear();
            let mut dedup = Vec::new();
            for id in &self.account_ids {
                let trimmed = id.trim();
                if !trimmed.is_empty() && !dedup.iter().any(|x: &String| x == trimmed) {
                    dedup.push(trimmed.to_string());
                }
            }
            self.account_ids = dedup;
            return;
        }

        let explicit_primary = self
            .primary_account_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let primary_opt = explicit_primary.or_else(|| {
            self.account_ids
                .iter()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .min_by_key(|acc_id| {
                    Self::resolve_account_exchange(acc_id, registry, false)
                        .map_or(99, exchange_anchor_rank)
                })
                .map(str::to_string)
        });

        let raw_targets = if !self.target_account_ids.is_empty() {
            &self.target_account_ids
        } else {
            &self.account_ids
        };

        let mut targets = Vec::new();
        for id in raw_targets {
            let trimmed = id.trim();
            if trimmed.is_empty() || primary_opt.as_deref() == Some(trimmed) {
                continue;
            }
            if !targets.iter().any(|x: &String| x == trimmed) {
                targets.push(trimmed.to_string());
            }
        }

        let mut all_ids = Vec::new();
        if let Some(ref p_id) = primary_opt {
            all_ids.push(p_id.clone());
        }
        for t_id in &targets {
            if !all_ids.contains(t_id) {
                all_ids.push(t_id.clone());
            }
        }

        self.primary_account_id = primary_opt;
        self.target_account_ids = targets;
        self.account_ids = all_ids;
    }

    /// 解析跨所策略当前生效的主交易所 `ExchangeId`。
    pub fn primary_exchange(&self, registry: Option<&AccountRegistry>) -> Option<ExchangeId> {
        if !self.archetype.is_cross_exchange() {
            return None;
        }
        let p_id = self
            .primary_account_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                self.account_ids
                    .iter()
                    .map(String::as_str)
                    .min_by_key(|id| {
                        Self::resolve_account_exchange(id, registry, false)
                            .map_or(99, exchange_anchor_rank)
                    })
            })?;
        Self::resolve_account_exchange(p_id, registry, true)
    }

    /// 解析跨所策略当前生效的套利目标交易所集合。
    pub fn target_exchanges(&self, registry: Option<&AccountRegistry>) -> Vec<ExchangeId> {
        if !self.archetype.is_cross_exchange() {
            return Vec::new();
        }
        let primary_ex = self.primary_exchange(registry);
        let source_ids: Vec<&str> = if !self.target_account_ids.is_empty() {
            self.target_account_ids.iter().map(String::as_str).collect()
        } else {
            let p_id = self.primary_account_id.as_deref();
            self.account_ids
                .iter()
                .map(String::as_str)
                .filter(|id| Some(*id) != p_id)
                .collect()
        };

        let mut out = Vec::new();
        for acc_id in source_ids {
            if let Some(ex) = Self::resolve_account_exchange(acc_id, registry, true) {
                if Some(ex) != primary_ex && !out.contains(&ex) {
                    out.push(ex);
                }
            }
        }
        out
    }

    /// 校验策略保存时的账户角色合法性：主从跨所策略需指定主从异所账户；多所网格衍生品策略需勾选 >= 2 家不同交易所账户。
    pub fn validate_account_roles(&self, registry: &AccountRegistry) -> Result<(), String> {
        if !self.archetype.is_cross_exchange() {
            if self.account_ids.is_empty() {
                return Err("请至少勾选 1 个运行交易所账户".to_string());
            }
            if self.archetype.is_multi_venue_mesh() {
                let mut distinct_ex = Vec::new();
                for acc_id in &self.account_ids {
                    if let Some(ex) = Self::resolve_account_exchange(acc_id, Some(registry), false)
                    {
                        if !distinct_ex.contains(&ex) {
                            distinct_ex.push(ex);
                        }
                    }
                }
                if distinct_ex.len() < 2 {
                    return Err(
                        "跨所双永续策略需至少勾选 2 家不同交易所账户以构建跨所对冲网格".to_string(),
                    );
                }
            }
            return Ok(());
        }
        let Some(ref p_id) = self.primary_account_id else {
            return Err("跨所策略必须指定 1 个主交易所账户（定价基准与对冲盘）".to_string());
        };
        let Some(p_ex) = Self::resolve_account_exchange(p_id, Some(registry), false) else {
            return Err(format!("主交易所账户 '{}' 不存在", p_id));
        };
        if self.target_account_ids.is_empty() {
            return Err("跨所策略请至少勾选 1 个套利目标交易所账户".to_string());
        }
        let has_distinct_target = self.target_account_ids.iter().any(|t_id| {
            Self::resolve_account_exchange(t_id, Some(registry), false)
                .is_some_and(|t_ex| t_ex != p_ex)
        });
        if !has_distinct_target {
            return Err(format!(
                "套利目标账户不能与主交易所 ({}) 同属一家交易所，请选择其他目标交易所账户",
                p_ex
            ));
        }
        Ok(())
    }

    /// 计算本轮保护周期内该策略的综合净盈亏（本周期已实现净盈亏 + 关联在途持仓浮动净盈亏）。
    pub fn tracked_net_pnl_since_arm(&self, open_unrealized_pnl_usd: Decimal) -> Decimal {
        (self.realized_pnl_usd - self.loss_guard_baseline_pnl_usd + open_unrealized_pnl_usd)
            .round_dp(4)
    }

    /// 计算本轮保护周期内该策略当前累计净亏损金额（未亏损时返回 `0`）。
    pub fn current_tracked_loss_usd(&self, open_unrealized_pnl_usd: Decimal) -> Decimal {
        (-self.tracked_net_pnl_since_arm(open_unrealized_pnl_usd))
            .max(Decimal::ZERO)
            .round_dp(4)
    }

    /// 计算距离触发单策略亏损保护的剩余可承受亏损额度（未开启单策略保护时返回 `None`）。
    pub fn remaining_loss_budget_usd(&self, open_unrealized_pnl_usd: Decimal) -> Option<Decimal> {
        if self.max_loss_usd <= Decimal::ZERO {
            return None;
        }
        let loss = self.current_tracked_loss_usd(open_unrealized_pnl_usd);
        Some((self.max_loss_usd - loss).max(Decimal::ZERO).round_dp(4))
    }

    /// Resolves the exact list of `ExchangeId`s permitted for this strategy instance from `self.account_ids`.
    pub fn allowed_exchanges(&self, registry: Option<&AccountRegistry>) -> Vec<ExchangeId> {
        let mut out = Vec::new();
        for acc_id in &self.account_ids {
            if let Some(ex) = Self::resolve_account_exchange(acc_id, registry, true) {
                if !out.contains(&ex) {
                    out.push(ex);
                }
            }
        }
        out
    }

    /// 校验候选机会是否在「算法类别 × 监控币对 × 主从交易所角色 × 绑定账户范围」四维命中当前策略实例（不套用最低净利门槛，供近阈值候选价差观测与正式触发判定复用）。
    pub fn matches_opportunity_route_scope(
        &self,
        opp: &crate::types::ArbitrageOpportunity,
        registry: Option<&AccountRegistry>,
    ) -> bool {
        use crate::types::StrategyKind;

        if !self.enabled {
            return false;
        }
        let rk = opp.route_key.as_str();
        let arch_matches = match opp.strategy {
            StrategyKind::Spatial => match self.archetype {
                StrategyArchetype::SpatialTakerTaker => {
                    !rk.starts_with("maker_taker:")
                        && !rk.starts_with("perp_spatial:")
                        && !rk.starts_with("basis_mr:")
                        && !rk.starts_with("lead_basis_mr:")
                        && !rk.starts_with("quant_")
                }
                StrategyArchetype::SpatialMakerTaker => {
                    rk.starts_with("maker_taker:") || rk.starts_with("spatial:")
                }
                StrategyArchetype::PerpSpatialTaker => rk.starts_with("perp_spatial:"),
                StrategyArchetype::PerpBasisMeanReversion => rk.starts_with("basis_mr:"),
                StrategyArchetype::LeadLagMakerBasisMr => rk.starts_with("lead_basis_mr:"),
                StrategyArchetype::QuantCrossSectionalMomentum => rk.starts_with("quant_xs:"),
                StrategyArchetype::QuantOfiLeadLag => rk.starts_with("quant_ofi:"),
                StrategyArchetype::QuantSelfEvolvingMl => rk.starts_with("quant_ml:"),
                StrategyArchetype::QuantAdaptiveGrid => rk.starts_with("quant_grid:"),
                StrategyArchetype::QuantPairMeanReversion => rk.starts_with("quant_pair_mr:"),
                StrategyArchetype::QuantAsMarketMaker => rk.starts_with("quant_as_mm:"),
                StrategyArchetype::VipVolumeRebalanceAssist => {
                    !rk.starts_with("maker_taker:")
                        && !rk.starts_with("basis_mr:")
                        && !rk.starts_with("lead_basis_mr:")
                        && !rk.starts_with("quant_")
                }
                _ => false,
            },
            StrategyKind::FundingRate => match self.archetype {
                StrategyArchetype::DerivativesFundingLifecycle => !rk.starts_with("cross_funding:"),
                StrategyArchetype::CrossPerpFundingArb => rk.starts_with("cross_funding:"),
                _ => false,
            },
            StrategyKind::Triangular => match self.archetype {
                StrategyArchetype::AutoGraphTriangular => !rk.starts_with("stable_bridge:"),
                StrategyArchetype::StablecoinBridgeFx => rk.starts_with("stable_bridge:"),
                _ => false,
            },
            StrategyKind::Dislocation => match self.archetype {
                StrategyArchetype::DislocationWickSniper => !rk.starts_with("quant_"),
                StrategyArchetype::QuantMicroObiReversal => rk.starts_with("quant_obi:"),
                StrategyArchetype::QuantVolatilityBreakout => rk.starts_with("quant_breakout:"),
                StrategyArchetype::QuantOnchainLiquidationCascade => {
                    rk.starts_with("quant_hl_cascade:")
                }
                StrategyArchetype::QuantFundingSnapback => rk.starts_with("quant_snapback:"),
                StrategyArchetype::QuantBollingerLimitFade => rk.starts_with("quant_bb_fade:"),
                StrategyArchetype::QuantMtfTrendTrailing => rk.starts_with("quant_mtf_cta:"),
                StrategyArchetype::QuantOiFundingSqueeze => rk.starts_with("quant_oi_squeeze:"),
                StrategyArchetype::QuantCvdAbsorptionDivergence => rk.starts_with("quant_cvd_div:"),
                _ => false,
            },
        };
        if !arch_matches {
            return false;
        }

        let sym_matches = if opp.strategy == StrategyKind::Triangular {
            opp.legs.iter().any(|l| self.symbols.contains(&l.symbol))
        } else {
            !opp.legs.is_empty() && opp.legs.iter().all(|l| self.symbols.contains(&l.symbol))
        };
        if !sym_matches {
            return false;
        }

        if self.archetype.is_cross_exchange() {
            if let Some(primary_ex) = self.primary_exchange(registry) {
                let target_exs = self.target_exchanges(registry);
                if !target_exs.is_empty()
                    && !arb_types::cross_exchange_legs_match_roles(
                        self.archetype.as_key(),
                        opp,
                        primary_ex,
                        &target_exs,
                    )
                {
                    return false;
                }
            }
        }

        if !self.account_ids.is_empty() {
            let allowed_ex = self.allowed_exchanges(registry);
            if allowed_ex.is_empty()
                || !opp
                    .legs
                    .iter()
                    .all(|leg| allowed_ex.contains(&leg.exchange))
            {
                return false;
            }
        }
        true
    }

    /// Enforces 3D `(Exchange/Account × Symbol × StrategyArchetype × MinSpread)` scoping so
    /// Exchange A's BTC can run Strategy A while Exchange B's BTC runs Strategy B without cross-firing.
    pub fn matches_opportunity(
        &self,
        opp: &crate::types::ArbitrageOpportunity,
        registry: Option<&AccountRegistry>,
    ) -> bool {
        use crate::types::StrategyKind;
        self.matches_opportunity_route_scope(opp, registry)
            && (opp.strategy == StrategyKind::FundingRate
                || opp.net_edge_bps >= self.min_net_spread_bps)
    }

    /// 判断实盘或模拟成交回报是否归属当前策略实例（同时核对币对、策略大类及成交腿所在交易所集合）。
    pub fn matches_execution_report(
        &self,
        exec: &crate::types::ExecutionReport,
        registry: Option<&AccountRegistry>,
    ) -> bool {
        use crate::types::StrategyKind;

        let primary_sym = exec
            .leg_results
            .first()
            .map(|l| l.symbol.as_str())
            .unwrap_or("");
        if !primary_sym.is_empty() && !self.symbols.iter().any(|s| s == primary_sym) {
            return false;
        }
        let kind_ok = match exec.strategy {
            StrategyKind::Spatial => matches!(
                self.archetype,
                StrategyArchetype::SpatialTakerTaker
                    | StrategyArchetype::SpatialMakerTaker
                    | StrategyArchetype::PerpSpatialTaker
                    | StrategyArchetype::PerpBasisMeanReversion
                    | StrategyArchetype::LeadLagMakerBasisMr
                    | StrategyArchetype::VipVolumeRebalanceAssist
                    | StrategyArchetype::QuantCrossSectionalMomentum
                    | StrategyArchetype::QuantOfiLeadLag
                    | StrategyArchetype::QuantSelfEvolvingMl
                    | StrategyArchetype::QuantAdaptiveGrid
                    | StrategyArchetype::QuantPairMeanReversion
                    | StrategyArchetype::QuantAsMarketMaker
            ),
            StrategyKind::FundingRate => matches!(
                self.archetype,
                StrategyArchetype::DerivativesFundingLifecycle
                    | StrategyArchetype::CrossPerpFundingArb
            ),
            StrategyKind::Triangular => matches!(
                self.archetype,
                StrategyArchetype::AutoGraphTriangular | StrategyArchetype::StablecoinBridgeFx
            ),
            StrategyKind::Dislocation => matches!(
                self.archetype,
                StrategyArchetype::DislocationWickSniper
                    | StrategyArchetype::QuantMicroObiReversal
                    | StrategyArchetype::QuantVolatilityBreakout
                    | StrategyArchetype::QuantOnchainLiquidationCascade
                    | StrategyArchetype::QuantFundingSnapback
                    | StrategyArchetype::QuantBollingerLimitFade
                    | StrategyArchetype::QuantMtfTrendTrailing
                    | StrategyArchetype::QuantOiFundingSqueeze
                    | StrategyArchetype::QuantCvdAbsorptionDivergence
            ),
        };
        if !kind_ok {
            return false;
        }
        if !self.account_ids.is_empty() && !exec.leg_results.is_empty() {
            let allowed_ex = self.allowed_exchanges(registry);
            if !allowed_ex.is_empty()
                && !exec
                    .leg_results
                    .iter()
                    .all(|leg| allowed_ex.contains(&leg.exchange))
            {
                return false;
            }
        }
        true
    }
}

const INSTANCE_RECENT_CANDIDATES_CAP: usize = 12;
const INSTANCE_RECENT_EXECUTIONS_CAP: usize = 60;

/// 单笔已闭环交易（含单腿开平、双腿配对平仓、期现平仓或原子套利）的复式损益归集器。
#[derive(Debug, Clone, Default)]
struct ClosedRoundTripAcc {
    gross_pnl_usd: Decimal,
    fees_usd: Decimal,
    net_pnl_usd: Decimal,
}

/// 判断成交回报是否为崩溃恢复无资金变动的零损益审计占位记录。
fn is_crash_recovery_noop(exec: &crate::types::ExecutionReport) -> bool {
    exec.notes.contains("[CRASH_WAL_RECOVERY:")
        && exec.realized_pnl_usd.is_zero()
        && exec.total_fees_usd.is_zero()
}

/// 判断成交回报是否为持仓平仓或主动减仓回滚回报（兼容工作节点遥测附加的 `[node:<id>] ` 前缀）。
fn is_close_execution_report(exec: &crate::types::ExecutionReport) -> bool {
    exec.notes.contains("[CLOSE_DIRECTIONAL:")
        || exec.notes.contains("[CLOSE_POSITION")
        || exec.notes.contains("[UNWIND")
        || (!exec.leg_results.is_empty() && exec.leg_results.iter().all(|l| l.is_rollback))
}

/// 从平仓回报的 `opportunity_id` 或结构化备注标签中提取对应的持仓/配对组唯一标识。
fn resolve_close_round_trip_key(exec: &crate::types::ExecutionReport) -> uuid::Uuid {
    if exec.opportunity_id != uuid::Uuid::nil() {
        return exec.opportunity_id;
    }
    for prefix in ["[CLOSE_DIRECTIONAL:", "[CLOSE_POSITION:"] {
        if let Some((_, rest)) = exec.notes.split_once(prefix) {
            let token = rest
                .split([':', ']'])
                .next()
                .unwrap_or_default()
                .trim();
            if let Ok(parsed) = uuid::Uuid::parse_str(token) {
                if parsed != uuid::Uuid::nil() {
                    return parsed;
                }
            }
        }
    }
    exec.execution_id
}

/// 单套策略最近一次被风控或执行门禁拦截的诊断记录（由执行节点随遥测流上报或由控制面评估生成）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyGateNotice {
    pub code: String,
    pub message: String,
    pub updated_at_ms: i64,
}

/// 内存中维护的单策略实例运行态遥测累加器（追踪双所候选价差、距开单门槛进度、复式已平仓盈亏、手续费盈亏及专属成交流水）。
#[derive(Debug, Clone, Default)]
pub(super) struct InstanceRuntimeAccumulator {
    candidates_scanned_count: u64,
    qualified_triggers_count: u64,
    best_candidate_edge_bps: Option<Decimal>,
    best_candidate_symbol: Option<String>,
    last_candidate_edge_bps: Option<Decimal>,
    last_candidate_symbol: Option<String>,
    last_candidate_route: Option<String>,
    last_candidate_at_ms: Option<i64>,
    filled_trades_count: u64,
    rolled_back_trades_count: u64,
    rejected_trades_count: u64,
    cumulative_fees_usd: Decimal,
    seen_execution_ids: std::collections::HashSet<uuid::Uuid>,
    open_entry_fees_by_pos: HashMap<uuid::Uuid, Decimal>,
    closed_round_trips: HashMap<uuid::Uuid, ClosedRoundTripAcc>,
    last_execution_at_ms: Option<i64>,
    last_gate_notice: Option<StrategyGateNotice>,
    recent_candidates: std::collections::VecDeque<crate::types::ArbitrageOpportunity>,
    recent_executions: std::collections::VecDeque<crate::types::ExecutionReport>,
}

/// 面向管理台与观测台的策略实例运行实况详情视图（包含运行节点、目标所延迟、胜率、已平仓盈亏、手续费盈亏、在途浮盈及成交候选流水）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstanceLiveMonitorView {
    pub instance_id: String,
    pub name: String,
    pub archetype: StrategyArchetype,
    pub stage: InstanceLifecycleStage,
    pub enabled: bool,
    pub assigned_node_id: Option<String>,
    pub assigned_region: Option<String>,
    pub node_online: bool,
    pub bound_exchanges: Vec<ExchangeId>,
    pub venue_rtts_ms: Vec<(ExchangeId, u64)>,
    #[serde(default)]
    pub symbols: Vec<String>,
    pub symbols_count: usize,
    #[serde(default)]
    pub uses_spot: bool,
    #[serde(default)]
    pub uses_perp: bool,
    pub allocated_capital_usd: Decimal,
    pub order_notional_usd: Decimal,
    pub min_net_spread_bps: Decimal,
    pub candidates_scanned_count: u64,
    pub qualified_triggers_count: u64,
    pub best_candidate_edge_bps: Option<Decimal>,
    pub best_candidate_symbol: Option<String>,
    pub last_candidate_edge_bps: Option<Decimal>,
    pub last_candidate_symbol: Option<String>,
    pub last_candidate_route: Option<String>,
    pub last_candidate_at_ms: Option<i64>,
    #[serde(default)]
    pub trades_count: u64,
    pub filled_trades_count: u64,
    pub rolled_back_trades_count: u64,
    #[serde(default)]
    pub rejected_trades_count: u64,
    #[serde(default)]
    pub closed_trades_count: u64,
    #[serde(default)]
    pub winning_trades_count: u64,
    #[serde(default)]
    pub losing_trades_count: u64,
    #[serde(default)]
    pub win_rate_pct: Option<Decimal>,
    #[serde(default)]
    pub profit_factor: Option<Decimal>,
    #[serde(default)]
    pub closed_pnl_usd: Decimal,
    #[serde(default)]
    pub closed_gross_pnl_usd: Decimal,
    pub realized_pnl_usd: Decimal,
    pub cumulative_fees_usd: Decimal,
    #[serde(default)]
    pub fee_pnl_usd: Decimal,
    #[serde(default)]
    pub open_positions_count: usize,
    #[serde(default)]
    pub unrealized_pnl_usd: Decimal,
    #[serde(default)]
    pub max_loss_usd: Decimal,
    #[serde(default)]
    pub loss_protection_action: LossProtectionAction,
    #[serde(default)]
    pub current_tracked_loss_usd: Decimal,
    #[serde(default)]
    pub loss_guard_tripped: bool,
    #[serde(default)]
    pub loss_guard_reason: Option<String>,
    #[serde(default)]
    pub target_leverage: Decimal,
    #[serde(default)]
    pub pause_new_orders: bool,
    #[serde(default)]
    pub status_code: String,
    #[serde(default)]
    pub status_label_zh: String,
    #[serde(default)]
    pub status_label_en: String,
    #[serde(default)]
    pub status_reason_zh: Option<String>,
    #[serde(default)]
    pub status_reason_en: Option<String>,
    #[serde(default)]
    pub isolated_bound_exchanges: Vec<ExchangeId>,
    #[serde(default)]
    pub last_gate_notice: Option<StrategyGateNotice>,
    pub last_execution_at_ms: Option<i64>,
    pub recent_candidates: Vec<crate::types::ArbitrageOpportunity>,
    pub recent_executions: Vec<crate::types::ExecutionReport>,
}


impl RuleAndInstanceEngine {
    pub fn list_instances(&self) -> Vec<StrategyInstance> {
        let mut out: Vec<StrategyInstance> = self.instances.read().values().cloned().collect();
        out.sort_by(|a, b| a.instance_id.cmp(&b.instance_id));
        out
    }

    pub fn get_instance(&self, instance_id: &str) -> Option<StrategyInstance> {
        self.instances.read().get(instance_id).cloned()
    }

    /// 切换指定策略实例的启停状态并立即持久化；若管理员重新启动已触发亏损保护的策略，自动重置熔断标志并锚定新保护周期盈亏基线。
    pub fn set_instance_enabled(
        &self,
        instance_id: &str,
        enabled: bool,
    ) -> Option<StrategyInstance> {
        let updated = {
            let mut guard = self.instances.write();
            let max_seq = guard
                .values()
                .map(|x| x.activated_at_ms)
                .max()
                .unwrap_or(0);
            let inst = guard.get_mut(instance_id)?;
            if enabled
                && (inst.loss_guard_tripped
                    || (inst.max_loss_usd > Decimal::ZERO
                        && inst.current_tracked_loss_usd(Decimal::ZERO) >= inst.max_loss_usd))
            {
                inst.loss_guard_baseline_pnl_usd = inst.realized_pnl_usd;
                inst.loss_guard_tripped = false;
                inst.loss_guard_reason = None;
                inst.loss_guard_tripped_at_ms = None;
            }
            if enabled && !inst.enabled {
                inst.activated_at_ms = chrono::Utc::now().timestamp_millis().max(max_seq + 1);
            }
            if !enabled {
                inst.pause_new_orders = false;
            }
            inst.enabled = enabled;
            inst.version = inst.version.max(1).saturating_add(1);
            inst.clone()
        };
        self.persist_instance(&updated);
        Some(updated)
    }

    /// 切换指定策略实例的「暂停新单 · 仅维护存量」模式并立即持久化。
    pub fn set_instance_pause_new_orders(
        &self,
        instance_id: &str,
        pause_new_orders: bool,
    ) -> Option<StrategyInstance> {
        let updated = {
            let mut guard = self.instances.write();
            let inst = guard.get_mut(instance_id)?;
            inst.pause_new_orders = pause_new_orders;
            inst.version = inst.version.max(1).saturating_add(1);
            inst.clone()
        };
        self.persist_instance(&updated);
        Some(updated)
    }

    /// 原子触发指定策略实例的单策略亏损保护熔断并持久化；仅在首次从 `enabled=true` 翻转为停跑时返回 `Some`。
    pub fn trip_instance_loss_guard(
        &self,
        instance_id: &str,
        reason: String,
        now_ms: i64,
    ) -> Option<StrategyInstance> {
        let updated = {
            let mut guard = self.instances.write();
            let inst = guard.get_mut(instance_id)?;
            if !inst.enabled {
                return None;
            }
            inst.enabled = false;
            inst.pause_new_orders = true;
            inst.loss_guard_tripped = true;
            inst.loss_guard_reason = Some(reason);
            inst.loss_guard_tripped_at_ms = Some(now_ms);
            inst.version = inst.version.max(1).saturating_add(1);
            inst.clone()
        };
        self.persist_instance(&updated);
        Some(updated)
    }

    pub fn upsert_instance(&self, inst: StrategyInstance) -> StrategyInstance {
        self.upsert_instance_cas(inst, None)
            .expect("unconditional upsert_instance without expected_version cannot fail CAS")
    }

    /// 带乐观锁（CAS）版本号核验的策略实例新增/更新接口；并发版本过期时返回 `CasVersionConflictError`。
    pub fn upsert_instance_cas(
        &self,
        mut inst: StrategyInstance,
        expected_version: Option<u64>,
    ) -> Result<StrategyInstance, crate::persistence::CasVersionConflictError> {
        inst.normalize_account_roles(None);
        if inst.target_leverage <= Decimal::ZERO {
            inst.target_leverage = inst.archetype.default_optimal_leverage();
        }
        {
            let mut guard = self.instances.write();
            let max_seq = guard
                .values()
                .map(|x| x.activated_at_ms)
                .max()
                .unwrap_or(0);
            let next_ver = if let Some(prev) = guard.get(&inst.instance_id) {
                let ver = crate::persistence::verify_cas_version(
                    "strategy_instance",
                    &inst.instance_id,
                    prev.version.max(1),
                    expected_version,
                )?;
                // 强制保留服务端权威实时统计与风控止损锁定状态，杜绝前端编辑弹窗携带旧快照覆盖实时亏损并误解除止损保护
                inst.realized_pnl_usd = prev.realized_pnl_usd;
                inst.trades_count = prev.trades_count;
                inst.shadow_signals_count = prev.shadow_signals_count;
                inst.alpha_decay_50ms_survival_pct = prev.alpha_decay_50ms_survival_pct;
                inst.loss_guard_baseline_pnl_usd = prev.loss_guard_baseline_pnl_usd;
                inst.loss_guard_tripped = prev.loss_guard_tripped;
                inst.loss_guard_reason = prev.loss_guard_reason.clone();
                inst.loss_guard_tripped_at_ms = prev.loss_guard_tripped_at_ms;

                if inst.enabled && prev.enabled && prev.activated_at_ms > 0 {
                    inst.activated_at_ms = prev.activated_at_ms;
                } else if inst.enabled && (!prev.enabled || inst.activated_at_ms <= 0) {
                    inst.activated_at_ms = chrono::Utc::now().timestamp_millis().max(max_seq + 1);
                }
                if !inst.enabled {
                    inst.pause_new_orders = false;
                }
                // 仅当策略此前处于停用状态（`!prev.enabled`）且操作员显式重新启用（`inst.enabled`）时，才重置本轮亏损保护基线
                if !prev.enabled
                    && inst.enabled
                    && (prev.loss_guard_tripped
                        || (inst.max_loss_usd > Decimal::ZERO
                            && inst.current_tracked_loss_usd(Decimal::ZERO) >= inst.max_loss_usd))
                {
                    inst.loss_guard_baseline_pnl_usd = prev.realized_pnl_usd;
                    inst.loss_guard_tripped = false;
                    inst.loss_guard_reason = None;
                    inst.loss_guard_tripped_at_ms = None;
                }
                ver
            } else {
                if let Some(exp) = expected_version {
                    if exp != 0 {
                        return Err(crate::persistence::CasVersionConflictError {
                            entity: "strategy_instance",
                            id: inst.instance_id.clone(),
                            expected: exp,
                            actual: 0,
                        });
                    }
                }
                if inst.enabled && inst.activated_at_ms <= 0 {
                    inst.activated_at_ms = chrono::Utc::now().timestamp_millis().max(max_seq + 1);
                }
                1
            };
            inst.version = next_ver;
            guard.insert(inst.instance_id.clone(), inst.clone());
        }
        self.persist_instance(&inst);
        Ok(inst)
    }

    pub fn delete_instance(&self, instance_id: &str) -> bool {
        let removed = self.instances.write().remove(instance_id).is_some();
        if removed {
            self.runtime_acc.write().remove(instance_id);
            if let Some(ref store) = self.db {
                let _ = store.delete_instance(instance_id);
            }
        }
        removed
    }

    pub fn record_instance_pnl(&self, instance_id: &str, pnl_usd: Decimal, is_shadow: bool) {
        let to_persist = {
            let mut guard = self.instances.write();
            let Some(inst) = guard.get_mut(instance_id) else {
                return;
            };
            if is_shadow {
                inst.shadow_signals_count += 1;
                None
            } else {
                inst.trades_count += 1;
                inst.realized_pnl_usd = (inst.realized_pnl_usd + pnl_usd).round_dp(4);
                if inst.realized_pnl_usd > inst.peak_realized_pnl_usd {
                    inst.peak_realized_pnl_usd = inst.realized_pnl_usd;
                }
                if pnl_usd < Decimal::ZERO {
                    inst.consecutive_losing_trades =
                        inst.consecutive_losing_trades.saturating_add(1);
                } else if pnl_usd > Decimal::ZERO {
                    inst.consecutive_losing_trades = 0;
                }
                let is_live_stage = matches!(
                    inst.stage,
                    InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
                );
                let dd_usd = (inst.peak_realized_pnl_usd - inst.realized_pnl_usd).max(Decimal::ZERO);
                let dd_limit_usd = if inst.allocated_capital_usd > Decimal::ZERO
                    && inst.max_drawdown_demotion_pct > Decimal::ZERO
                {
                    inst.allocated_capital_usd * (inst.max_drawdown_demotion_pct / dec!(100))
                } else {
                    Decimal::ZERO
                };
                let streak_hit = inst.max_consecutive_losing_trades > 0
                    && inst.consecutive_losing_trades >= inst.max_consecutive_losing_trades;
                let dd_hit = dd_limit_usd > Decimal::ZERO && dd_usd >= dd_limit_usd;
                if is_live_stage && (streak_hit || dd_hit) {
                    inst.stage = InstanceLifecycleStage::ShadowPaper;
                    inst.pause_new_orders = true;
                    inst.loss_guard_tripped = true;
                    inst.loss_guard_tripped_at_ms = Some(chrono::Utc::now().timestamp_millis());
                    inst.loss_guard_reason = Some(format!(
                        "SURVIVAL_RULE_AUTO_DECOMMISSION: streak={}/{}, drawdown=${:.2}/${:.2}",
                        inst.consecutive_losing_trades,
                        inst.max_consecutive_losing_trades,
                        dd_usd,
                        dd_limit_usd
                    ));
                }
                inst.version = inst.version.max(1).saturating_add(1);
                Some(inst.clone())
            }
        };
        if let Some(saved) = to_persist {
            self.persist_instance(&saved);
        }
    }

    /// 将交易所真实结算的资金费净现金流增量计入策略实例已实现盈亏（不虚增策略成交笔数 `trades_count`）。
    pub fn record_instance_funding_cashflow(&self, instance_id: &str, funding_delta_usd: Decimal) {
        if funding_delta_usd.is_zero() {
            return;
        }
        let to_persist = {
            let mut guard = self.instances.write();
            let Some(inst) = guard.get_mut(instance_id) else {
                return;
            };
            inst.realized_pnl_usd = (inst.realized_pnl_usd + funding_delta_usd).round_dp(4);
            inst.version = inst.version.max(1).saturating_add(1);
            Some(inst.clone())
        };
        if let Some(saved) = to_persist {
            self.persist_instance(&saved);
        }
    }

    /// 清空全部策略实例的内存运行态候选信号与成交缓存（在管理员重置历史遥测时同步调用）。
    pub fn clear_runtime_telemetry(&self) {
        self.runtime_acc.write().clear();
    }

    /// 将捕获到的候选套利信号归因到所有符合「算法 × 币对 × 绑定交易所范围」的策略实例，记录最近候选差价、历史峰值及是否跨过开单净利门槛。
    pub fn observe_opportunity_for_instances(
        &self,
        opp: &crate::types::ArbitrageOpportunity,
        registry: Option<&AccountRegistry>,
        leased_ids: Option<&[String]>,
        increment_instance_counter: bool,
    ) {
        let all_insts = self.list_instances();
        let sym = opp.legs.first().map(|l| l.symbol.clone());
        let mut matched_shadow_ids = Vec::new();
        {
            let mut acc_guard = self.runtime_acc.write();
            for inst in &all_insts {
                if let Some(leased) = leased_ids {
                    if !leased.contains(&inst.instance_id) {
                        continue;
                    }
                }
                if !inst.matches_opportunity_route_scope(opp, registry) {
                    continue;
                }
                let qualified = opp.strategy == crate::types::StrategyKind::FundingRate
                    || opp.net_edge_bps >= inst.min_net_spread_bps;
                let entry = acc_guard.entry(inst.instance_id.clone()).or_default();
                entry.candidates_scanned_count += 1;
                if qualified {
                    entry.qualified_triggers_count += 1;
                    if inst.stage == InstanceLifecycleStage::ShadowPaper {
                        matched_shadow_ids.push(inst.instance_id.clone());
                    }
                }
                if entry
                    .best_candidate_edge_bps
                    .is_none_or(|prev| opp.net_edge_bps > prev)
                {
                    entry.best_candidate_edge_bps = Some(opp.net_edge_bps);
                    entry.best_candidate_symbol = sym.clone();
                }
                entry.last_candidate_edge_bps = Some(opp.net_edge_bps);
                entry.last_candidate_symbol = sym.clone();
                entry.last_candidate_route = Some(opp.route_key.clone());
                entry.last_candidate_at_ms = Some(opp.detected_at_ms);
                if !entry.recent_candidates.iter().any(|c| c.id == opp.id) {
                    if entry.recent_candidates.len() >= INSTANCE_RECENT_CANDIDATES_CAP {
                        entry.recent_candidates.pop_back();
                    }
                    entry.recent_candidates.push_front(opp.clone());
                }
            }
        }
        if increment_instance_counter {
            for id in matched_shadow_ids {
                self.record_instance_pnl(&id, Decimal::ZERO, true);
            }
        }
    }

    /// 为指定策略实例幂等记录一笔实盘或模拟成交明细，核算复式已平仓盈亏、手续费盈亏与胜率，并可选累加实例持久化净盈亏。
    pub fn record_instance_execution(
        &self,
        instance_id: &str,
        exec: &crate::types::ExecutionReport,
        update_pnl_counter: bool,
    ) {
        let holds_pos = self
            .instances
            .read()
            .get(instance_id)
            .is_some_and(|i| i.archetype.holds_position_lifecycle());
        let is_new_execution = {
            let mut acc_guard = self.runtime_acc.write();
            let entry = acc_guard.entry(instance_id.to_string()).or_default();
            if !entry.seen_execution_ids.insert(exec.execution_id) {
                false
            } else {
                match exec.status {
                    crate::types::ExecutionStatus::Filled => {
                        entry.filled_trades_count += 1;
                        entry.last_gate_notice = None;
                        entry.cumulative_fees_usd =
                            (entry.cumulative_fees_usd + exec.total_fees_usd).round_dp(4);
                        if !is_crash_recovery_noop(exec) {
                            if holds_pos && !is_close_execution_report(exec) {
                                entry
                                    .open_entry_fees_by_pos
                                    .insert(exec.execution_id, exec.total_fees_usd);
                            } else {
                                let rt_key = if holds_pos {
                                    resolve_close_round_trip_key(exec)
                                } else {
                                    exec.execution_id
                                };
                                let paired_entry_fee = if holds_pos {
                                    entry
                                        .open_entry_fees_by_pos
                                        .remove(&rt_key)
                                        .unwrap_or(Decimal::ZERO)
                                } else {
                                    Decimal::ZERO
                                };
                                let gross_delta = exec.realized_pnl_usd + exec.total_fees_usd;
                                let fee_delta = paired_entry_fee + exec.total_fees_usd;
                                let net_delta = exec.realized_pnl_usd - paired_entry_fee;
                                let slot = entry.closed_round_trips.entry(rt_key).or_default();
                                slot.gross_pnl_usd = (slot.gross_pnl_usd + gross_delta).round_dp(4);
                                slot.fees_usd = (slot.fees_usd + fee_delta).round_dp(4);
                                slot.net_pnl_usd = (slot.net_pnl_usd + net_delta).round_dp(4);
                            }
                        }
                    }
                    crate::types::ExecutionStatus::RolledBack
                    | crate::types::ExecutionStatus::RollbackFailed => {
                        entry.rolled_back_trades_count += 1;
                        entry.cumulative_fees_usd =
                            (entry.cumulative_fees_usd + exec.total_fees_usd).round_dp(4);
                        if !exec.realized_pnl_usd.is_zero() || !exec.total_fees_usd.is_zero() {
                            entry.closed_round_trips.insert(
                                exec.execution_id,
                                ClosedRoundTripAcc {
                                    gross_pnl_usd: (exec.realized_pnl_usd + exec.total_fees_usd)
                                        .round_dp(4),
                                    fees_usd: exec.total_fees_usd.round_dp(4),
                                    net_pnl_usd: exec.realized_pnl_usd.round_dp(4),
                                },
                            );
                        }
                    }
                    crate::types::ExecutionStatus::RejectedByRisk => {
                        entry.rejected_trades_count += 1;
                    }
                }
                entry.last_execution_at_ms = Some(
                    entry
                        .last_execution_at_ms
                        .map_or(exec.timestamp_ms, |prev| prev.max(exec.timestamp_ms)),
                );
                if !entry
                    .recent_executions
                    .iter()
                    .any(|e| e.execution_id == exec.execution_id)
                {
                    if entry.recent_executions.len() >= INSTANCE_RECENT_EXECUTIONS_CAP {
                        entry.recent_executions.pop_back();
                    }
                    entry.recent_executions.push_front(exec.clone());
                }
                true
            }
        };
        if is_new_execution && update_pnl_counter {
            self.record_instance_pnl(instance_id, exec.realized_pnl_usd, false);
        }
    }

    /// 按「显式实例租约优先 -> 实盘优先 + 交易所与币对精确归属」将成交回报归因到对应策略实例。
    pub fn attribute_execution_to_instances(
        &self,
        exec: &crate::types::ExecutionReport,
        registry: Option<&AccountRegistry>,
        leased_ids: Option<&[String]>,
        update_pnl_counter: bool,
    ) {
        if let Some(explicit_id) = exec.execution_instance_id.as_deref() {
            if self.instances.read().contains_key(explicit_id) {
                let lease_ok =
                    leased_ids.is_none_or(|leased| leased.iter().any(|s| s == explicit_id));
                if lease_ok {
                    self.record_instance_execution(explicit_id, exec, update_pnl_counter);
                }
            }
            return;
        }
        if leased_ids.is_some() {
            return;
        }
        let mut candidates: Vec<StrategyInstance> = self
            .list_instances()
            .into_iter()
            .filter(|inst| {
                leased_ids.is_none_or(|leased| leased.contains(&inst.instance_id))
                    && inst.matches_execution_report(exec, registry)
            })
            .collect();
        candidates.sort_by_key(|inst| match inst.stage {
            InstanceLifecycleStage::ProductionLive => 0u8,
            InstanceLifecycleStage::CanaryLive => 1u8,
            InstanceLifecycleStage::ShadowPaper => 2u8,
            InstanceLifecycleStage::Backtest => 3u8,
        });
        if let Some(best) = candidates.first() {
            self.record_instance_execution(&best.instance_id, exec, update_pnl_counter);
        }
    }

    /// 构建实盘策略（或全量策略）运行实况视图列表，融合当前分配的执行节点、机房与目标交易所实时 RTT 延迟。
    pub fn build_live_monitor_views(
        &self,
        registry: &AccountRegistry,
        fleet: &crate::types::FleetClusterSnapshot,
        live_only: bool,
    ) -> Vec<InstanceLiveMonitorView> {
        let mut insts = self.list_instances();
        if live_only {
            insts.retain(|i| {
                matches!(
                    i.stage,
                    InstanceLifecycleStage::ProductionLive | InstanceLifecycleStage::CanaryLive
                )
            });
        }
        insts.sort_by(|a, b| {
            let rank = |s: InstanceLifecycleStage| match s {
                InstanceLifecycleStage::ProductionLive => 0u8,
                InstanceLifecycleStage::CanaryLive => 1u8,
                InstanceLifecycleStage::ShadowPaper => 2u8,
                InstanceLifecycleStage::Backtest => 3u8,
            };
            rank(a.stage)
                .cmp(&rank(b.stage))
                .then_with(|| a.instance_id.cmp(&b.instance_id))
        });

        let acc_guard = self.runtime_acc.read();
        insts
            .into_iter()
            .map(|inst| Self::assemble_single_monitor_view(inst, &acc_guard, registry, fleet))
            .collect()
    }

    /// 查询单个策略实例的完整运行实况详情视图（支持实盘与影子观测策略点击「查看实况」弹窗穿透）。
    pub fn get_instance_monitor_view(
        &self,
        instance_id: &str,
        registry: &AccountRegistry,
        fleet: &crate::types::FleetClusterSnapshot,
    ) -> Option<InstanceLiveMonitorView> {
        let inst = self.instances.read().get(instance_id).cloned()?;
        let acc_guard = self.runtime_acc.read();
        Some(Self::assemble_single_monitor_view(
            inst, &acc_guard, registry, fleet,
        ))
    }

    pub(super) fn assemble_single_monitor_view(
        inst: StrategyInstance,
        acc_map: &HashMap<String, InstanceRuntimeAccumulator>,
        registry: &AccountRegistry,
        fleet: &crate::types::FleetClusterSnapshot,
    ) -> InstanceLiveMonitorView {
        let bound_exchanges = inst.allowed_exchanges(Some(registry));
        let assigned_node_id = fleet
            .assignments
            .iter()
            .find(|a| a.instance_id == inst.instance_id)
            .and_then(|a| a.assigned_node_id.clone());
        let matched_node = assigned_node_id
            .as_ref()
            .and_then(|nid| fleet.nodes.iter().find(|n| &n.node_id == nid));
        let assigned_region = matched_node.map(|n| n.region.clone());
        let node_online =
            matched_node.is_some_and(|n| n.status == crate::types::WorkerNodeStatus::Online);
        let mut venue_rtts_ms = Vec::new();
        if let Some(node) = matched_node {
            for &ex in &bound_exchanges {
                if let Some(probe) = node.venue_latencies.iter().find(|p| p.exchange == ex) {
                    venue_rtts_ms.push((ex, probe.rtt_ms));
                }
            }
        }
        let rt = acc_map.get(&inst.instance_id).cloned().unwrap_or_default();

        let tracked_loss = inst.current_tracked_loss_usd(Decimal::ZERO);
        let effective_target_lev = inst.effective_target_leverage();
        let filled_trades_count = rt.filled_trades_count.max(inst.trades_count);
        let closed_trades_count = rt.closed_round_trips.len() as u64;
        let mut winning_trades_count = 0u64;
        let mut losing_trades_count = 0u64;
        let mut closed_pnl_usd = Decimal::ZERO;
        let mut closed_gross_pnl_usd = Decimal::ZERO;
        let mut gross_wins_usd = Decimal::ZERO;
        let mut gross_losses_abs_usd = Decimal::ZERO;
        for trip in rt.closed_round_trips.values() {
            closed_pnl_usd += trip.net_pnl_usd;
            closed_gross_pnl_usd += trip.gross_pnl_usd;
            if trip.net_pnl_usd > Decimal::ZERO {
                winning_trades_count += 1;
                gross_wins_usd += trip.net_pnl_usd;
            } else if trip.net_pnl_usd < Decimal::ZERO {
                losing_trades_count += 1;
                gross_losses_abs_usd += trip.net_pnl_usd.abs();
            }
        }
        let win_rate_pct = if closed_trades_count > 0 {
            Some(
                ((Decimal::from(winning_trades_count) * dec!(100))
                    / Decimal::from(closed_trades_count))
                .round_dp(1),
            )
        } else {
            None
        };
        let profit_factor = if gross_losses_abs_usd > Decimal::ZERO {
            Some((gross_wins_usd / gross_losses_abs_usd).round_dp(2))
        } else {
            None
        };
        let cumulative_fees_usd = rt.cumulative_fees_usd.round_dp(4);
        let fee_pnl_usd = (-cumulative_fees_usd).round_dp(4);
        InstanceLiveMonitorView {
            instance_id: inst.instance_id,
            name: inst.name,
            archetype: inst.archetype,
            stage: inst.stage,
            enabled: inst.enabled,
            assigned_node_id,
            assigned_region,
            node_online,
            bound_exchanges,
            venue_rtts_ms,
            symbols_count: inst.symbols.len(),
            symbols: inst.symbols,
            uses_spot: inst.archetype.uses_spot(),
            uses_perp: inst.archetype.uses_perp(),
            allocated_capital_usd: inst.allocated_capital_usd,
            order_notional_usd: inst.order_notional_usd,
            min_net_spread_bps: inst.min_net_spread_bps,
            candidates_scanned_count: rt.candidates_scanned_count.max(inst.shadow_signals_count),
            qualified_triggers_count: rt.qualified_triggers_count.max(inst.shadow_signals_count),
            best_candidate_edge_bps: rt.best_candidate_edge_bps,
            best_candidate_symbol: rt.best_candidate_symbol,
            last_candidate_edge_bps: rt.last_candidate_edge_bps,
            last_candidate_symbol: rt.last_candidate_symbol,
            last_candidate_route: rt.last_candidate_route,
            last_candidate_at_ms: rt.last_candidate_at_ms,
            trades_count: filled_trades_count,
            filled_trades_count,
            rolled_back_trades_count: rt.rolled_back_trades_count,
            rejected_trades_count: rt.rejected_trades_count,
            closed_trades_count,
            winning_trades_count,
            losing_trades_count,
            win_rate_pct,
            profit_factor,
            closed_pnl_usd: closed_pnl_usd.round_dp(4),
            closed_gross_pnl_usd: closed_gross_pnl_usd.round_dp(4),
            realized_pnl_usd: inst.realized_pnl_usd,
            cumulative_fees_usd,
            fee_pnl_usd,
            open_positions_count: 0,
            unrealized_pnl_usd: Decimal::ZERO,
            max_loss_usd: inst.max_loss_usd,
            loss_protection_action: inst.loss_protection_action,
            current_tracked_loss_usd: tracked_loss,
            loss_guard_tripped: inst.loss_guard_tripped,
            loss_guard_reason: inst.loss_guard_reason,
            target_leverage: effective_target_lev,
            pause_new_orders: inst.pause_new_orders,
            status_code: String::new(),
            status_label_zh: String::new(),
            status_label_en: String::new(),
            status_reason_zh: None,
            status_reason_en: None,
            isolated_bound_exchanges: Vec::new(),
            last_gate_notice: rt.last_gate_notice,
            last_execution_at_ms: rt.last_execution_at_ms,
            recent_candidates: rt.recent_candidates.into_iter().collect(),
            recent_executions: rt.recent_executions.into_iter().collect(),
        }
    }

    /// 合并工作节点上报的各策略最新风控或资金门禁拦截诊断（仅保留时间戳更新的记录）。
    pub fn ingest_instance_gate_notices(
        &self,
        notices: HashMap<String, StrategyGateNotice>,
    ) {
        if notices.is_empty() {
            return;
        }
        let mut acc_guard = self.runtime_acc.write();
        for (inst_id, notice) in notices {
            let entry = acc_guard.entry(inst_id).or_default();
            let should_update = entry
                .last_gate_notice
                .as_ref()
                .is_none_or(|prev| notice.updated_at_ms >= prev.updated_at_ms);
            if should_update {
                entry.last_gate_notice = Some(notice);
            }
        }
    }
}

#[cfg(test)]
mod instance_accounting_tests {
    use super::*;
    use crate::types::{ExecutionReport, ExecutionStatus, FleetClusterSnapshot, StrategyKind};
    use uuid::Uuid;

    fn empty_fleet_snap() -> FleetClusterSnapshot {
        FleetClusterSnapshot {
            architecture_mode: "distributed".to_string(),
            separated_frontend_ready: true,
            admin_api_origin: String::new(),
            desk_api_origin: String::new(),
            online_workers_count: 0,
            draining_workers_count: 0,
            offline_workers_count: 0,
            auto_failover_enabled: true,
            global_trading_paused: false,
            lease_ttl_ms: 10_000,
            heartbeat_timeout_ms: 15_000,
            cluster_exposure_used_usd: Decimal::ZERO,
            cluster_exposure_limit_usd: dec!(10000),
            cluster_realized_pnl_usd: Decimal::ZERO,
            nodes: Vec::new(),
            assignments: Vec::new(),
            recent_failovers: Vec::new(),
        }
    }

    fn mk_exec(
        exec_id: Uuid,
        opp_id: Uuid,
        inst_id: &str,
        status: ExecutionStatus,
        realized_pnl_usd: Decimal,
        total_fees_usd: Decimal,
        notes: &str,
        ts: i64,
    ) -> ExecutionReport {
        ExecutionReport {
            execution_id: exec_id,
            execution_instance_id: Some(inst_id.to_string()),
            opportunity_id: opp_id,
            strategy: StrategyKind::Dislocation,
            summary: notes.to_string(),
            status,
            notional_usd: dec!(25),
            expected_profit_usd: dec!(0.05),
            realized_pnl_usd,
            total_fees_usd,
            leg_results: Vec::new(),
            rollback_results: Vec::new(),
            total_latency_us: 250,
            timestamp_ms: ts,
            notes: notes.to_string(),
        }
    }

    #[test]
    fn directional_round_trip_win_rate_closed_pnl_and_fee_pnl_conserve_and_dedup() {
        let engine = RuleAndInstanceEngine::new_with_db_and_seed(None, false);
        let reg = AccountRegistry::default();
        let fleet = empty_fleet_snap();
        let inst = StrategyInstance {
            instance_id: "live-swing".to_string(),
            name: "Swing".to_string(),
            archetype: StrategyArchetype::QuantMtfTrendTrailing,
            stage: InstanceLifecycleStage::ProductionLive,
            enabled: true,
            ..StrategyInstance::default()
        };
        engine.upsert_instance(inst);

        // 1. 仅 1 笔在途开仓（尚未平仓）=> 胜率必须 Fail-Closed 为 None，不把开仓手续费错算成亏损平仓
        let open_id = Uuid::new_v4();
        let open_rep = mk_exec(
            open_id,
            Uuid::new_v4(),
            "live-swing",
            ExecutionStatus::Filled,
            dec!(-0.0100),
            dec!(0.0100),
            "Directional quant Perp leg executed",
            1_000,
        );
        engine.record_instance_execution("live-swing", &open_rep, true);
        let v0 = engine
            .get_instance_monitor_view("live-swing", &reg, &fleet)
            .unwrap();
        assert_eq!(v0.closed_trades_count, 0);
        assert_eq!(v0.win_rate_pct, None);
        assert_eq!(v0.closed_pnl_usd, Decimal::ZERO);
        assert_eq!(v0.cumulative_fees_usd, dec!(0.0100));
        assert_eq!(v0.fee_pnl_usd, dec!(-0.0100));

        // 2. 2 胜 1 负平仓（含 1 笔重复重放检验幂等）
        let p1 = Uuid::new_v4();
        let p2 = Uuid::new_v4();
        let p3 = Uuid::new_v4();
        let reps = [
            mk_exec(p1, Uuid::new_v4(), "live-swing", ExecutionStatus::Filled, dec!(-0.0100), dec!(0.0100), "entry", 2_000),
            mk_exec(Uuid::new_v4(), p1, "live-swing", ExecutionStatus::Filled, dec!(0.0900), dec!(0.0100), &format!("[CLOSE_DIRECTIONAL:{p1}:TRAILING_STOP]"), 3_000),
            mk_exec(p2, Uuid::new_v4(), "live-swing", ExecutionStatus::Filled, dec!(-0.0100), dec!(0.0100), "entry", 4_000),
            mk_exec(Uuid::new_v4(), p2, "live-swing", ExecutionStatus::Filled, dec!(0.0500), dec!(0.0100), &format!("[CLOSE_DIRECTIONAL:{p2}:TAKE_PROFIT]"), 5_000),
            mk_exec(p3, Uuid::new_v4(), "live-swing", ExecutionStatus::Filled, dec!(-0.0100), dec!(0.0100), "entry", 6_000),
            mk_exec(Uuid::new_v4(), p3, "live-swing", ExecutionStatus::Filled, dec!(-0.0500), dec!(0.0100), &format!("[CLOSE_DIRECTIONAL:{p3}:STOP_LOSS]"), 7_000),
        ];
        for r in &reps {
            engine.record_instance_execution("live-swing", r, true);
            // 重复投递同一 execution_id 必须完全幂等
            engine.record_instance_execution("live-swing", r, true);
        }

        let v = engine
            .get_instance_monitor_view("live-swing", &reg, &fleet)
            .unwrap();
        // p1 net = +0.09 - 0.01 = +0.08 (gross = +0.10, fees = 0.02)
        // p2 net = +0.05 - 0.01 = +0.04 (gross = +0.06, fees = 0.02)
        // p3 net = -0.05 - 0.01 = -0.06 (gross = -0.04, fees = 0.02)
        assert_eq!(v.closed_trades_count, 3);
        assert_eq!(v.winning_trades_count, 2);
        assert_eq!(v.losing_trades_count, 1);
        assert_eq!(v.win_rate_pct, Some(dec!(66.7)));
        assert_eq!(v.profit_factor, Some(dec!(2.00)));
        assert_eq!(v.closed_pnl_usd, dec!(0.0600));
        assert_eq!(v.closed_gross_pnl_usd, dec!(0.1200));
        // 含在途 open_rep 手续费 0.01 + 3 笔闭环双边手续费 0.06 = 0.07
        assert_eq!(v.cumulative_fees_usd, dec!(0.0700));
        assert_eq!(v.fee_pnl_usd, dec!(-0.0700));
        // 累计已实现盈亏 = 闭环净盈亏 0.0600 - 在途开仓费 0.0100 = 0.0500
        assert_eq!(v.realized_pnl_usd, dec!(0.0500));
    }

    #[test]
    fn paired_two_leg_close_groups_into_single_round_trip_trade() {
        let engine = RuleAndInstanceEngine::new_with_db_and_seed(None, false);
        let reg = AccountRegistry::default();
        let fleet = empty_fleet_snap();
        let inst = StrategyInstance {
            instance_id: "live-pair".to_string(),
            name: "Pair".to_string(),
            archetype: StrategyArchetype::QuantPairMeanReversion,
            stage: InstanceLifecycleStage::ProductionLive,
            enabled: true,
            ..StrategyInstance::default()
        };
        engine.upsert_instance(inst);

        let group_id = Uuid::new_v4();
        let entry = mk_exec(
            group_id,
            Uuid::new_v4(),
            "live-pair",
            ExecutionStatus::Filled,
            dec!(-0.0200),
            dec!(0.0200),
            "Pair entry",
            1_000,
        );
        let close_leg1 = mk_exec(
            Uuid::new_v4(),
            group_id,
            "live-pair",
            ExecutionStatus::Filled,
            dec!(0.0800),
            dec!(0.0100),
            &format!("[CLOSE_DIRECTIONAL:{group_id}:PAIR_TP]"),
            2_000,
        );
        let close_leg2 = mk_exec(
            Uuid::new_v4(),
            group_id,
            "live-pair",
            ExecutionStatus::Filled,
            dec!(-0.0300),
            dec!(0.0100),
            &format!("[CLOSE_DIRECTIONAL:{}:PAIR_TP]", Uuid::new_v4()),
            2_001,
        );
        for r in [&entry, &close_leg1, &close_leg2] {
            engine.record_instance_execution("live-pair", r, true);
        }
        let v = engine
            .get_instance_monitor_view("live-pair", &reg, &fleet)
            .unwrap();
        assert_eq!(v.closed_trades_count, 1);
        assert_eq!(v.winning_trades_count, 1);
        assert_eq!(v.losing_trades_count, 0);
        assert_eq!(v.win_rate_pct, Some(dec!(100.0)));
        // 0.08 - 0.03 - 0.02(entry fee) = +0.0300
        assert_eq!(v.closed_pnl_usd, dec!(0.0300));
        assert_eq!(v.cumulative_fees_usd, dec!(0.0400));
        assert_eq!(v.fee_pnl_usd, dec!(-0.0400));
    }

    #[test]
    fn worker_node_prefixed_close_notes_attribute_win_rate_and_closed_pnl() {
        let engine = RuleAndInstanceEngine::new_with_db_and_seed(None, false);
        let reg = AccountRegistry::default();
        let fleet = empty_fleet_snap();
        let inst = StrategyInstance {
            instance_id: "live-bb-fade".to_string(),
            name: "BB Fade".to_string(),
            archetype: StrategyArchetype::QuantBollingerLimitFade,
            stage: InstanceLifecycleStage::ProductionLive,
            enabled: true,
            ..StrategyInstance::default()
        };
        engine.upsert_instance(inst);

        let p1 = Uuid::new_v4();
        let p2 = Uuid::new_v4();
        let entry1 = mk_exec(
            p1,
            Uuid::new_v4(),
            "live-bb-fade",
            ExecutionStatus::Filled,
            dec!(-0.0100),
            dec!(0.0100),
            "[node:worker-tyo-prod-01] Directional entry",
            1_000,
        );
        // 含 [node:...] 前缀且 opportunity_id 为 nil，验证 split_once 提取 UUID 配对开仓手续费
        let close1 = mk_exec(
            Uuid::new_v4(),
            Uuid::nil(),
            "live-bb-fade",
            ExecutionStatus::Filled,
            dec!(0.0600),
            dec!(0.0100),
            &format!("[node:worker-tyo-prod-01] [CLOSE_DIRECTIONAL:{p1}:TAKE_PROFIT] LTC/USDT"),
            2_000,
        );
        let entry2 = mk_exec(
            p2,
            Uuid::new_v4(),
            "live-bb-fade",
            ExecutionStatus::Filled,
            dec!(-0.0100),
            dec!(0.0100),
            "[node:worker-tyo-prod-01] Directional entry",
            3_000,
        );
        let close2 = mk_exec(
            Uuid::new_v4(),
            p2,
            "live-bb-fade",
            ExecutionStatus::Filled,
            dec!(-0.0400),
            dec!(0.0100),
            &format!("[node:worker-tyo-prod-01] [CLOSE_DIRECTIONAL:{p2}:STOP_LOSS] LTC/USDT"),
            4_000,
        );
        for r in [&entry1, &close1, &entry2, &close2] {
            engine.record_instance_execution("live-bb-fade", r, true);
        }

        let v = engine
            .get_instance_monitor_view("live-bb-fade", &reg, &fleet)
            .unwrap();
        assert_eq!(v.closed_trades_count, 2);
        assert_eq!(v.winning_trades_count, 1);
        assert_eq!(v.losing_trades_count, 1);
        assert_eq!(v.win_rate_pct, Some(dec!(50.0)));
        // p1 net = +0.06 - 0.01 = +0.05; p2 net = -0.04 - 0.01 = -0.05 => closed_pnl = 0.0000
        assert_eq!(v.closed_pnl_usd, dec!(0.0000));
        assert_eq!(v.cumulative_fees_usd, dec!(0.0400));
        assert_eq!(v.fee_pnl_usd, dec!(-0.0400));
    }
}
