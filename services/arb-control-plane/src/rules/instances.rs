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
            depth_tier: DepthTier::L2Top5,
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
const INSTANCE_RECENT_EXECUTIONS_CAP: usize = 15;

/// 单套策略最近一次被风控或执行门禁拦截的诊断记录（由执行节点随遥测流上报或由控制面评估生成）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyGateNotice {
    pub code: String,
    pub message: String,
    pub updated_at_ms: i64,
}

/// 内存中维护的单策略实例运行态遥测累加器（追踪双所候选价差、距开单门槛进度及专属成交流水）。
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
    cumulative_fees_usd: Decimal,
    last_execution_at_ms: Option<i64>,
    last_gate_notice: Option<StrategyGateNotice>,
    recent_candidates: std::collections::VecDeque<crate::types::ArbitrageOpportunity>,
    recent_executions: std::collections::VecDeque<crate::types::ExecutionReport>,
}

/// 面向管理台与观测台的策略实例运行实况详情视图（让用户直观看到实盘策略当前运行节点、双所延迟、最近扫描差价距触发门槛的距离及每一笔成交）。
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
    pub filled_trades_count: u64,
    pub rolled_back_trades_count: u64,
    pub realized_pnl_usd: Decimal,
    pub cumulative_fees_usd: Decimal,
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

    /// 为指定策略实例记录一笔实盘或模拟成交明细，并可选同步累加实例累计成交笔数与落袋净盈亏。
    pub fn record_instance_execution(
        &self,
        instance_id: &str,
        exec: &crate::types::ExecutionReport,
        update_pnl_counter: bool,
    ) {
        if update_pnl_counter {
            self.record_instance_pnl(instance_id, exec.realized_pnl_usd, false);
        }
        let mut acc_guard = self.runtime_acc.write();
        let entry = acc_guard.entry(instance_id.to_string()).or_default();
        match exec.status {
            crate::types::ExecutionStatus::Filled => {
                entry.filled_trades_count += 1;
                entry.last_gate_notice = None;
            }
            crate::types::ExecutionStatus::RolledBack
            | crate::types::ExecutionStatus::RollbackFailed => {
                entry.rolled_back_trades_count += 1;
            }
            crate::types::ExecutionStatus::RejectedByRisk => {}
        }
        entry.cumulative_fees_usd = (entry.cumulative_fees_usd + exec.total_fees_usd).round_dp(4);
        entry.last_execution_at_ms = Some(exec.timestamp_ms);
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
            filled_trades_count: rt.filled_trades_count.max(inst.trades_count),
            rolled_back_trades_count: rt.rolled_back_trades_count,
            realized_pnl_usd: inst.realized_pnl_usd,
            cumulative_fees_usd: rt.cumulative_fees_usd,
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
