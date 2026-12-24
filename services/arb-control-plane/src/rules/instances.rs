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

pub(crate) fn default_twap_slice_usd() -> Decimal {
    dec!(1000)
}
pub(crate) fn default_max_breakeven_days() -> Decimal {
    dec!(2.0)
}
pub(crate) fn default_alpha_decay_50ms_survival_pct() -> Decimal {
    dec!(90.0)
}
pub(crate) fn default_survival_max_losing_streak() -> u32 {
    8
}
pub(crate) fn default_max_drawdown_demotion_pct() -> Decimal {
    dec!(2.0)
}

/// 策略进入「暂停新单（只平不开）」模式的精确触发来源枚举。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PauseNewOrdersCause {
    /// 操作员在管理端手动点击「暂停开新单」。
    OperatorManual,
    /// 操作员手动触发「平掉该策略实仓 / 卖出现货库存」时系统自动冻结新单防边平边开。
    ManualPositionUnwind,
    /// 实盘模型准入门禁隔离（未绑定有效样本外校准模型、模型已过期/已撤销，或超出金丝雀阶段/单笔上限）。
    ModelAdmissionQuarantine,
    /// 交易所真实账本对账检测到未归因余额或持仓偏差超容差，自动冻结新开仓。
    ReconciliationDriftFreeze,
    /// 跨节点两阶段租约移交撤销确认超时时的临时保护暂停（移交解锁后自动恢复）。
    LeaseHandoffTimeout,
}

/// K 线指标信号策略附加档案（挂接在统一 `StrategyInstance` 与 `InstanceLiveMonitorView` 上，保持 25 大套利原型集合不变）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KlineInstanceProfile {
    pub family: String,
    pub family_label_zh: String,
    pub family_label_en: String,
    pub timeframe: String,
    pub venue: ExchangeId,
    /// `"paper"` 或 `"live"`。
    pub execution_mode: String,
    pub gate_tier: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_label: Option<String>,
    pub param_summary_zh: String,
    pub latest_indicator_summary: String,
    pub equity_usd: Decimal,
    pub net_pnl_usd: Decimal,
    /// 当前模拟/归档持仓的未实现盈亏（USD）。
    #[serde(default)]
    pub unrealized_pnl_usd: Decimal,
    /// 相对初始本金的账户总净盈亏（`equity_usd - initial_capital_usd`，含未实现盈亏与已扣手续费/资金费）。
    #[serde(default)]
    pub total_net_pnl_usd: Decimal,
    pub fees_paid_usd: Decimal,
    pub funding_net_usd: Decimal,
    pub current_drawdown_pct: Decimal,
    pub max_drawdown_circuit_breaker_pct: Decimal,
    pub circuit_broken: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_break_reason: Option<String>,
    pub ambiguous_quarantined: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_live_error: Option<String>,
    pub ledger_trades_count: u64,
    pub open_positions_count: usize,
    /// 当前在途持仓中文摘要（无持仓时为 `None`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_position_summary_zh: Option<String>,
    /// 当前在途持仓英文摘要（无持仓时为 `None`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_position_summary_en: Option<String>,
    /// 若本条为已升级到主 OMS 的 K 线实盘实例，关联原模拟盘 `strategy_id`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_paper_strategy_id: Option<String>,
    /// 若本条为 K 线模拟盘策略且当前存在活跃主 OMS 实盘实例，指向该实盘 `instance_id`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promoted_live_instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate: Option<arb_strategy::screening_lab::KlineStrategyCandidate>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyInstance {
    pub instance_id: String,
    pub name: String,
    pub archetype: StrategyArchetype,
    pub stage: InstanceLifecycleStage,
    pub enabled: bool,
    pub allocated_capital_usd: Decimal,
    #[serde(default)]
    pub symbols: Vec<String>,
    #[serde(default)]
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
    #[serde(default)]
    pub maker_timeout_ms: u64,
    /// For Derivatives Funding: TWAP per-slice order size USD & max break-even days
    #[serde(default = "default_twap_slice_usd")]
    pub twap_slice_usd: Decimal,
    #[serde(default = "default_max_breakeven_days")]
    pub max_breakeven_days: Decimal,
    /// For VIP Volume / Rebalance mode: daily max fee burn USD
    #[serde(default)]
    pub daily_fee_budget_usd: Decimal,
    #[serde(default)]
    pub realized_pnl_usd: Decimal,
    #[serde(default)]
    pub trades_count: u64,
    #[serde(default)]
    pub shadow_signals_count: u64,
    #[serde(default = "default_alpha_decay_50ms_survival_pct")]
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
    /// 策略最近一次进入「暂停新单」模式的精确触发原因（恢复开单或停用时自动清空）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_new_orders_cause: Option<PauseNewOrdersCause>,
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
    /// T0 实盘准入绑定的已审计样本外模型哈希（为空则实盘新开仓一律 Fail-Closed 拒绝）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_model_hash: Option<String>,
    /// T0 实盘准入绑定的真实成本模型版本标识。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_cost_model_version: Option<String>,
    /// T4 样本外验证审计报告编号（可追溯至滚动 WFO 报告）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation_report_id: Option<String>,
    /// T4 已绑定校准模型的到期时间戳（UTC 毫秒，到期后自动阻断新开仓）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_expires_at_ms: Option<i64>,
    /// K 线信号策略升级至主 OMS 实盘时携带的服务端 HMAC 签封准入封条。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kline_live_seal: Option<arb_types::KlineLiveAdmissionSeal>,
    /// K 线信号策略专用附加档案（套利与微观量化策略为 `None`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kline_profile: Option<KlineInstanceProfile>,
    /// 策略实例自定义算法参数字典（非空时随 `WorkerRuntimeConfigSync.instance_params` 下发执行节点注入 `StrategyPluginEvalContext`）。
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub params: serde_json::Value,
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
            pause_new_orders_cause: None,
            activated_at_ms: 0,
            version: 1,
            consecutive_losing_trades: 0,
            max_consecutive_losing_trades: default_survival_max_losing_streak(),
            peak_realized_pnl_usd: Decimal::ZERO,
            max_drawdown_demotion_pct: default_max_drawdown_demotion_pct(),
            approved_model_hash: None,
            approved_cost_model_version: None,
            validation_report_id: None,
            model_expires_at_ms: None,
            kline_live_seal: None,
            kline_profile: None,
            params: serde_json::Value::Null,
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
                || opp.effective_ranking_bps() >= self.min_net_spread_bps)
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

/// 单套策略最近一次被风控或执行门禁拦截的诊断记录（由执行节点随遥测流上报或由控制面评估生成）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyGateNotice {
    pub code: String,
    pub message: String,
    pub updated_at_ms: i64,
}

/// 内存中维护的单策略实例运行态遥测累加器（仅追踪候选价差与最近成交流水；盈亏/胜率/手续费严格由 `CanonicalRoundTripLedger` 单一事实源投影）。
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
    seen_execution_ids: std::collections::HashSet<uuid::Uuid>,
    seen_execution_order: std::collections::VecDeque<uuid::Uuid>,
    last_execution_at_ms: Option<i64>,
    last_gate_notice: Option<StrategyGateNotice>,
    recent_candidates: std::collections::VecDeque<crate::types::ArbitrageOpportunity>,
    recent_executions: std::collections::VecDeque<crate::types::ExecutionReport>,
}

impl InstanceRuntimeAccumulator {
    /// 以有界 FIFO 窗口（4,096 条）幂等登记成交 ID，杜绝 7×24 长跑去重集合无界膨胀 OOM。
    fn mark_execution_seen_bounded(&mut self, exec_id: uuid::Uuid) -> bool {
        if !self.seen_execution_ids.insert(exec_id) {
            return false;
        }
        self.seen_execution_order.push_back(exec_id);
        while self.seen_execution_order.len()
            > crate::persistence::cloud_sql::HOT_CLOSED_HISTORY_CAP
        {
            if let Some(evicted) = self.seen_execution_order.pop_front() {
                self.seen_execution_ids.remove(&evicted);
            }
        }
        true
    }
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
    pub pause_new_orders_cause: Option<PauseNewOrdersCause>,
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
    pub status_resolution_zh: Option<String>,
    #[serde(default)]
    pub status_resolution_en: Option<String>,
    #[serde(default)]
    pub isolated_bound_exchanges: Vec<ExchangeId>,
    #[serde(default)]
    pub last_gate_notice: Option<StrategyGateNotice>,
    pub last_execution_at_ms: Option<i64>,
    pub recent_candidates: Vec<crate::types::ArbitrageOpportunity>,
    pub recent_executions: Vec<crate::types::ExecutionReport>,
    /// K 线信号策略专用附加档案（套利与微观量化策略为 `None`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kline_profile: Option<KlineInstanceProfile>,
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

    /// Write-Through 强一致切换指定策略实例的启停状态：唯有持久层事务提交成功后才更新内存实例缓存；
    /// 写库失败或 CAS 冲突时原样返回错误且绝不提前推进内存版本号，彻底封死重启复活漏洞。
    pub fn try_set_instance_enabled(
        &self,
        instance_id: &str,
        enabled: bool,
    ) -> anyhow::Result<Option<StrategyInstance>> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let updated = {
            let guard = self.instances.read();
            let max_seq = guard
                .values()
                .map(|x| x.activated_at_ms)
                .max()
                .unwrap_or(0);
            let Some(prev) = guard.get(instance_id) else {
                return Ok(None);
            };
            let mut inst = prev.clone();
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
                inst.activated_at_ms = now_ms.max(max_seq + 1);
            }
            if !enabled {
                inst.pause_new_orders = false;
                inst.pause_new_orders_cause = None;
            }
            inst.enabled = enabled;
            // 领域层封条收口：启用实盘/金丝雀策略且未处于只平不开态时，强制校验 K 线准入封条与已绑定实盘模型封条
            if enabled
                && !inst.pause_new_orders
                && matches!(
                    inst.stage,
                    InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
                )
            {
                let is_kline_oms = inst
                    .instance_id
                    .starts_with(arb_types::KLINE_OMS_INSTANCE_PREFIX)
                    || inst.kline_live_seal.is_some();
                if is_kline_oms || inst.approved_model_hash.is_some() {
                    if let Some(((zh, en), _)) =
                        self.diagnose_live_model_admission_candidate(&inst, now_ms)
                    {
                        anyhow::bail!("Fail-Closed: {zh} ({en})");
                    }
                }
            }
            inst.version = inst.version.max(1).saturating_add(1);
            inst
        };
        self.persist_instance(&updated)?;
        self.instances
            .write()
            .insert(updated.instance_id.clone(), updated.clone());
        Ok(Some(updated))
    }

    /// 切换指定策略实例的启停状态并立即持久化；若持久层写入或封条核验失败则保持原状态并返回 `None`（Fail-Closed）。
    pub fn set_instance_enabled(
        &self,
        instance_id: &str,
        enabled: bool,
    ) -> Option<StrategyInstance> {
        self.try_set_instance_enabled(instance_id, enabled)
            .ok()
            .flatten()
    }

    /// Write-Through 切换指定策略实例的「暂停新单 · 仅维护存量」模式并记录精确触发原因：
    /// 当 `pause_new_orders == false` 解除暂停且策略处于 `CanaryLive` / `ProductionLive` 时，
    /// 强制在领域层核验 `KlineLiveAdmissionSeal`（及有效成本表版本）或 `approved_model_hash` 实盘校准封条，失效/过期一律返回 `Err` 拒绝解封！
    pub fn set_instance_pause_new_orders_with_cause(
        &self,
        instance_id: &str,
        pause_new_orders: bool,
        cause: Option<PauseNewOrdersCause>,
    ) -> anyhow::Result<Option<StrategyInstance>> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let updated = {
            let guard = self.instances.read();
            let Some(prev) = guard.get(instance_id) else {
                return Ok(None);
            };
            let mut inst = prev.clone();
            if pause_new_orders {
                inst.pause_new_orders = true;
                inst.pause_new_orders_cause = cause.or(Some(PauseNewOrdersCause::OperatorManual));
            } else {
                if let Some(((zh, en), _)) =
                    self.diagnose_live_model_admission_candidate(&inst, now_ms)
                {
                    anyhow::bail!("Fail-Closed: {zh} ({en})");
                }
                inst.pause_new_orders = false;
                inst.pause_new_orders_cause = None;
            }
            inst.version = inst.version.max(1).saturating_add(1);
            inst
        };
        self.persist_instance(&updated)?;
        self.instances
            .write()
            .insert(updated.instance_id.clone(), updated.clone());
        Ok(Some(updated))
    }

    /// 切换指定策略实例的「暂停新单 · 仅维护存量」模式并默认标记为操作员手动触发（解除暂停时强制执行领域层准入封条核验）。
    pub fn set_instance_pause_new_orders(
        &self,
        instance_id: &str,
        pause_new_orders: bool,
    ) -> anyhow::Result<Option<StrategyInstance>> {
        self.set_instance_pause_new_orders_with_cause(
            instance_id,
            pause_new_orders,
            pause_new_orders.then_some(PauseNewOrdersCause::OperatorManual),
        )
    }

    /// 对候选策略实例执行统一的实盘准入封条与成本表完整性诊断（供 `diagnose_live_model_admission`、`set_instance_pause_new_orders_with_cause`、`try_set_instance_enabled` 与 `upsert_instance_cas` 共享单一事实源）。
    pub fn diagnose_live_model_admission_candidate(
        &self,
        inst: &StrategyInstance,
        now_ms: i64,
    ) -> Option<((String, String), (String, String))> {
        let is_live_stage = matches!(
            inst.stage,
            InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
        );
        if !is_live_stage {
            return None;
        }
        if inst
            .instance_id
            .starts_with(arb_types::KLINE_OMS_INSTANCE_PREFIX)
            || inst.kline_live_seal.is_some()
        {
            return self.verify_instance_kline_live_seal(inst, now_ms).err();
        }
        let Some(ref model_hash) = inst.approved_model_hash else {
            return Some((
                (
                    "该策略处于实盘阶段，但尚未绑定经过样本外校准的实盘模型封条，安全门禁已阻断新开仓".to_string(),
                    "Live-stage strategy has no bound OOS-calibrated model seal; new entries blocked".to_string(),
                ),
                (
                    "若不再使用请点击「仅停用策略」并在策略列表中删除；若需开启实盘，请先完成历史 WFO 样本外校准并绑定金丝雀模型".to_string(),
                    "Click 'Stop Only' and delete if unused, or run WFO calibration to bind an approved Canary model".to_string(),
                ),
            ));
        };
        let model_and_cost_valid = {
            let vs = self.validation_store.read();
            vs.get_model(model_hash).is_some_and(|m| {
                let Some(algo) = arb_types::AlgorithmId::from_archetype_key(inst.archetype.as_key())
                else {
                    return false;
                };
                let cost_ver = inst
                    .approved_cost_model_version
                    .as_deref()
                    .unwrap_or(&m.cost_model_version);
                let cost_ok = vs.get_cost_table(cost_ver).is_some_and(|tbl| {
                    !tbl.revoked
                        && tbl.validate_integrity(now_ms).is_ok()
                        && self.verify_cost_table_provenance_seal(tbl).is_ok()
                });
                !m.revoked
                    && m.valid_until_ms > now_ms
                    && cost_ok
                    && m.strategy_code_sha256 == arb_strategy::strategy_code_fingerprint(algo)
                    && m.runtime_strategy_cfg_sha256
                        == self.current_runtime_strategy_cfg_sha256(algo)
                    && m.strategy_params_hash
                        == arb_types::compute_strategy_params_hash(algo, inst.min_net_spread_bps)
            })
        };
        if !model_and_cost_valid {
            return Some((
                (
                    "绑定的实盘校准模型封条或成本表已过期、已被撤销或参数指纹失配，安全门禁已自动锁定为只平不开".to_string(),
                    "Bound live validation model seal or cost table is expired, revoked, or drifted; locked in close-only mode".to_string(),
                ),
                (
                    "请重新执行最新样本外校准更新模型封条；若准备下线，待持仓清空后点击「仅停用策略」".to_string(),
                    "Run a fresh OOS validation to bind a new model seal, or stop the strategy once flat".to_string(),
                ),
            ));
        }
        let prior_violates = self.instance_bound_to_public_prior(inst)
            && (inst.stage == InstanceLifecycleStage::ProductionLive
                || inst.order_notional_usd > arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD);
        if prior_violates {
            return Some((
                (
                    "当前绑定的是公开先验成本模型（仅允许小额验证 CanaryLive 且单笔 ≤ $250），在正式实盘或超额单笔下被强制锁定只平不开".to_string(),
                    "Bound to public-prior cost model (restricted to CanaryLive ≤ $250/order); locked in close-only mode".to_string(),
                ),
                (
                    "请将阶段调回「小额验证」且单笔设为 ≤ $250 后点击「恢复开新单」，或停用本实例改用已校准的金丝雀实例".to_string(),
                    "Switch stage to CanaryLive with order size ≤ $250 and click 'Resume New Orders', or stop this instance".to_string(),
                ),
            ));
        }
        None
    }

    /// 诊断实盘阶段实例（`CanaryLive` / `ProductionLive`）的模型准入封条健康状态，不合规时返回 `(原因, 解决办法)` 双语文案。
    pub fn diagnose_live_model_admission(
        &self,
        instance_id: &str,
        now_ms: i64,
    ) -> Option<((String, String), (String, String))> {
        let inst = self.get_instance(instance_id)?;
        self.diagnose_live_model_admission_candidate(&inst, now_ms)
    }

    /// 原子触发指定策略实例的单策略亏损保护熔断并 Write-Through 持久化；仅在首次从 `enabled=true` 翻转为停跑时返回 `Some`。
    pub fn trip_instance_loss_guard(
        &self,
        instance_id: &str,
        reason: String,
        now_ms: i64,
    ) -> Option<StrategyInstance> {
        let updated = {
            let guard = self.instances.read();
            let prev = guard.get(instance_id)?;
            if !prev.enabled {
                return None;
            }
            let mut inst = prev.clone();
            inst.enabled = false;
            inst.pause_new_orders = true;
            inst.loss_guard_tripped = true;
            inst.loss_guard_reason = Some(reason);
            inst.loss_guard_tripped_at_ms = Some(now_ms);
            inst.version = inst.version.max(1).saturating_add(1);
            inst
        };
        self.persist_instance(&updated).ok()?;
        self.instances
            .write()
            .insert(updated.instance_id.clone(), updated.clone());
        Some(updated)
    }

    /// 带乐观锁（CAS）版本号核验与 Write-Through 强一致持久化的策略实例新增/更新接口：
    /// 唯有持久层事务提交成功后才写入本地内存 `self.instances`，彻底根除写库失败后内存版本号提前偷跑毒化。
    pub fn upsert_instance_cas(
        &self,
        mut inst: StrategyInstance,
        expected_version: Option<u64>,
    ) -> anyhow::Result<StrategyInstance> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        inst.normalize_account_roles(None);
        if inst.target_leverage <= Decimal::ZERO {
            inst.target_leverage = inst.archetype.default_optimal_leverage();
        }
        {
            let guard = self.instances.read();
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
                inst.consecutive_losing_trades = prev.consecutive_losing_trades;
                inst.peak_realized_pnl_usd = prev.peak_realized_pnl_usd;
                if inst.params.is_null() && !prev.params.is_null() {
                    inst.params = prev.params.clone();
                }

                if inst.enabled && prev.enabled && prev.activated_at_ms > 0 {
                    inst.activated_at_ms = prev.activated_at_ms;
                } else if inst.enabled && (!prev.enabled || inst.activated_at_ms <= 0) {
                    inst.activated_at_ms = now_ms.max(max_seq + 1);
                }
                if !inst.enabled {
                    inst.pause_new_orders = false;
                    inst.pause_new_orders_cause = None;
                } else if inst.pause_new_orders && inst.pause_new_orders_cause.is_none() {
                    inst.pause_new_orders_cause = prev
                        .pause_new_orders_cause
                        .or(Some(PauseNewOrdersCause::OperatorManual));
                } else if !inst.pause_new_orders {
                    inst.pause_new_orders_cause = None;
                }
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
                        }
                        .into());
                    }
                }
                if inst.enabled && inst.activated_at_ms <= 0 {
                    inst.activated_at_ms = now_ms.max(max_seq + 1);
                }
                1
            };
            let is_kline_oms = inst
                .instance_id
                .starts_with(arb_types::KLINE_OMS_INSTANCE_PREFIX)
                || inst.kline_live_seal.is_some();
            if matches!(
                inst.stage,
                InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
            ) {
                if is_kline_oms {
                    if inst.enabled && !inst.pause_new_orders {
                        if let Err(((zh, en), _)) =
                            self.verify_instance_kline_live_seal(&inst, now_ms)
                        {
                            anyhow::bail!("Fail-Closed: {zh} ({en})");
                        }
                    }
                } else if (inst.approved_model_hash.is_some()
                    || self.instance_bound_to_public_prior(&inst))
                    && self
                        .diagnose_live_model_admission_candidate(&inst, now_ms)
                        .is_some()
                {
                    inst.pause_new_orders = true;
                    inst.pause_new_orders_cause =
                        Some(PauseNewOrdersCause::ModelAdmissionQuarantine);
                }
            }
            inst.version = next_ver;
        }
        self.persist_instance(&inst)?;
        self.instances
            .write()
            .insert(inst.instance_id.clone(), inst.clone());
        Ok(inst)
    }

    pub fn delete_instance(&self, instance_id: &str) -> bool {
        if let Some(ref store) = self.db {
            if store.delete_instance(instance_id).is_err() {
                return false;
            }
        }
        let removed = self.instances.write().remove(instance_id).is_some();
        if removed {
            self.runtime_acc.write().remove(instance_id);
        }
        removed
    }

    /// 记录一条纯影子（`ShadowPaper`）观测信号计数（严禁修改任何已实现盈亏或成交笔数）。
    pub fn record_shadow_signal_observed(&self, instance_id: &str) {
        let mut guard = self.instances.write();
        if let Some(inst) = guard.get_mut(instance_id) {
            inst.shadow_signals_count += 1;
        }
    }

    /// 查询指定策略实例在 `CanonicalRoundTripLedger` 单一事实源中的终身归档损益摘要。
    pub fn archived_instance_summary(
        &self,
        instance_id: &str,
    ) -> Option<arb_ledger::ArchivedInstanceLedgerSummary> {
        self.round_trip_ledger.archived_instance_summary(instance_id)
    }

    /// 判断当前引擎是否已从持久层水合非空的终身归档基线（含实例摘要、账户小时桶切片或幂等事件墓碑）。
    pub fn has_restored_archived_summaries(&self) -> bool {
        self.round_trip_ledger.has_archived_baseline()
    }

    /// 计算指定策略实例叠加终身归档摘要后的精确规范投影。
    pub fn project_instance(&self, instance_id: &str) -> arb_ledger::InstanceCanonicalProjection {
        self.round_trip_ledger.project_instance(instance_id)
    }

    /// 计算全部策略实例叠加终身归档摘要后的精确规范投影。
    pub fn project_all_instances(
        &self,
    ) -> std::collections::BTreeMap<String, arb_ledger::InstanceCanonicalProjection> {
        self.round_trip_ledger.project_all_instances()
    }

    /// 返回当前待重试的原子成交+闭环脏写信箱深度（有界上限 `4,096`）。
    pub fn dirty_persistence_outbox_len(&self) -> usize {
        self.dirty_persistence_outbox.lock().len()
    }

    /// 判断指定 `execution_id` 是否已由规范账本通道成功原子持久化，或已进入有界脏写重试信箱等待重放。
    pub fn is_execution_persisted_or_queued(&self, execution_id: &uuid::Uuid) -> bool {
        if self.persisted_exec_tracker.lock().contains(execution_id) {
            return true;
        }
        self.dirty_persistence_outbox
            .lock()
            .iter()
            .any(|b| &b.exec.execution_id == execution_id)
    }

    /// 排空重放有界脏写重试信箱（在每次新成交、对账周期与 1s 后台节拍自动触发）；遇到持久层仍不可用时将剩余批次原序保留待下次重试。
    pub fn flush_dirty_persistence_outbox(&self) -> usize {
        let Some(ref store) = self.db else {
            self.dirty_persistence_outbox.lock().clear();
            return 0;
        };
        let pending: Vec<super::DirtyLedgerPersistenceBundle> = {
            let mut guard = self.dirty_persistence_outbox.lock();
            if guard.is_empty() {
                return 0;
            }
            guard.drain(..).collect()
        };
        let mut flushed = 0usize;
        let mut iter = pending.into_iter();
        while let Some(bundle) = iter.next() {
            match store.persist_execution_and_round_trip(
                &bundle.exec,
                bundle.rt.as_ref(),
                bundle.link.as_ref(),
            ) {
                Ok(()) => {
                    self.persisted_exec_tracker
                        .lock()
                        .mark(bundle.exec.execution_id);
                    flushed += 1;
                }
                Err(err) => {
                    tracing::error!(
                        execution_id = %bundle.exec.execution_id,
                        error = %err,
                        "Retry of dirty execution+round-trip bundle failed; preserving bounded outbox for next tick"
                    );
                    let mut guard = self.dirty_persistence_outbox.lock();
                    let mut requeue: std::collections::VecDeque<super::DirtyLedgerPersistenceBundle> =
                        std::collections::VecDeque::new();
                    requeue.push_back(bundle);
                    for rest in iter {
                        requeue.push_back(rest);
                    }
                    for newer in guard.drain(..) {
                        if let Some(existing) = requeue
                            .iter_mut()
                            .find(|b| b.exec.execution_id == newer.exec.execution_id)
                        {
                            *existing = newer;
                        } else {
                            while requeue.len() >= super::DIRTY_LEDGER_OUTBOX_CAP {
                                requeue.pop_front();
                            }
                            requeue.push_back(newer);
                        }
                    }
                    *guard = requeue;
                    break;
                }
            }
        }
        flushed
    }

    fn enqueue_dirty_persistence_bundle(&self, bundle: super::DirtyLedgerPersistenceBundle) {
        let mut guard = self.dirty_persistence_outbox.lock();
        if let Some(existing) = guard
            .iter_mut()
            .find(|b| b.exec.execution_id == bundle.exec.execution_id)
        {
            let keep_link = bundle.link.clone().or_else(|| existing.link.clone());
            let keep_rt = bundle.rt.clone().or_else(|| existing.rt.clone());
            *existing = super::DirtyLedgerPersistenceBundle {
                exec: bundle.exec,
                rt: keep_rt,
                link: keep_link,
            };
            return;
        }
        while guard.len() >= super::DIRTY_LEDGER_OUTBOX_CAP {
            guard.pop_front();
        }
        guard.push_back(bundle);
    }

    /// 单事务原子落盘 `(ExecutionReport, CanonicalRoundTrip, RoundTripExecutionLink)`；若持久层瞬断失败则进入有界（`<= 4,096`）脏写重试信箱。
    pub(super) fn persist_execution_bundle_or_enqueue(
        &self,
        exec: &crate::types::ExecutionReport,
        rt: Option<arb_ledger::CanonicalRoundTrip>,
        link: Option<arb_ledger::RoundTripExecutionLink>,
    ) {
        let Some(ref store) = self.db else {
            return;
        };
        match store.persist_execution_and_round_trip(exec, rt.as_ref(), link.as_ref()) {
            Ok(()) => {
                self.persisted_exec_tracker.lock().mark(exec.execution_id);
            }
            Err(err) => {
                tracing::error!(
                    execution_id = %exec.execution_id,
                    round_trip_id = %exec.round_trip_id,
                    error = %err,
                    "Atomic persist_execution_with_round_trip failed; queued into bounded retry outbox"
                );
                self.enqueue_dirty_persistence_bundle(super::DirtyLedgerPersistenceBundle {
                    exec: exec.clone(),
                    rt,
                    link,
                });
            }
        }
    }

    /// 为未经过实例归因通道的独立成交回报执行单事务持久化，失败时同样入队有界重试信箱。
    pub fn persist_standalone_execution_or_enqueue(&self, exec: &crate::types::ExecutionReport) {
        let _ = self.flush_dirty_persistence_outbox();
        self.persist_execution_bundle_or_enqueue(exec, None, None);
    }

    /// 手动将常驻 `Closed` 闭环裁剪至指定上限 `max_closed`，并在单一数据库事务内原子落盘归档快照与精准删除已驱逐闭环 ID。
    pub fn evict_closed_round_trips_to_cap(&self, max_closed: usize) -> usize {
        let evicted = self.round_trip_ledger.evict_closed_round_trips_to_cap(max_closed);
        if evicted > 0 {
            self.persist_archived_summaries_if_changed(true);
        }
        evicted
    }

    /// 检测 `CanonicalRoundTripLedger` 归档代数与待清理驱逐队列：
    /// - 日常滑窗驱逐（`prune_evicted_from_db == true`）走单事务原子 `archive_and_prune_round_trips`，绝不调用全表 `replace_all_round_trips`！
    /// - 若持久层事务失败，自动将未删 `evicted_ids` 放回待清理队列供下次重试，跨重启绝不抹除在途/亏损闭环、绝不双倍累加归档损益。
    pub(super) fn persist_archived_summaries_if_changed(&self, prune_evicted_from_db: bool) {
        let Some(ref store) = self.db else {
            let _ = self.round_trip_ledger.drain_pending_evicted_round_trip_ids();
            return;
        };
        let cur_gen = self.round_trip_ledger.archived_generation();
        let prev_gen = self
            .last_persisted_archived_generation
            .load(std::sync::atomic::Ordering::Acquire);
        let evicted_ids = if prune_evicted_from_db {
            self.round_trip_ledger.drain_pending_evicted_round_trip_ids()
        } else {
            let _ = self.round_trip_ledger.drain_pending_evicted_round_trip_ids();
            Vec::new()
        };
        if cur_gen == prev_gen && evicted_ids.is_empty() {
            return;
        }
        let snap = self.round_trip_ledger.export_archived_snapshot();
        let Ok(raw) = serde_json::to_string(&snap) else {
            if !evicted_ids.is_empty() {
                self.round_trip_ledger
                    .requeue_pending_evicted_round_trip_ids(evicted_ids);
            }
            return;
        };
        let now_ms = chrono::Utc::now().timestamp_millis();
        let persist_res = if prune_evicted_from_db {
            store.archive_and_prune_round_trips(now_ms, &raw, &evicted_ids)
        } else {
            store.upsert_governance_state_json(
                super::ARCHIVED_LEDGER_SUMMARIES_STATE_KEY,
                now_ms,
                &raw,
            )
        };
        match persist_res {
            Ok(()) => {
                self.last_persisted_archived_generation
                    .store(cur_gen, std::sync::atomic::Ordering::Release);
            }
            Err(err) => {
                let count = evicted_ids.len();
                if !evicted_ids.is_empty() {
                    self.round_trip_ledger
                        .requeue_pending_evicted_round_trip_ids(evicted_ids);
                }
                tracing::error!(
                    evicted_count = count,
                    error = %err,
                    "Write-Through archive_and_prune_round_trips failed; re-queued evicted round-trip IDs for atomic retry"
                );
            }
        }
    }

    /// 严格从 `CanonicalRoundTripLedger`（叠加持久化终身归档基线）只读投影物化策略实例卡片的成交笔数、净盈亏、高水位与连亏计数：
    /// - 每笔实盘成交更新派生展示统计仅更新内存运行投影，绝不每笔递增治理 CAS `version` 或同步写库！
    /// - 唯有触发 `SURVIVAL_RULE_AUTO_DECOMMISSION` 真实改变治理状态（`stage` / `pause_new_orders` / `loss_guard_tripped`）时才先落盘后更新治理版本。
    pub fn sync_instance_from_canonical_projection(
        &self,
        instance_id: &str,
        evaluate_survival_rule: bool,
    ) {
        let proj = self.project_instance(instance_id);
        let governance_candidate = {
            let mut guard = self.instances.write();
            let Some(inst) = guard.get_mut(instance_id) else {
                return;
            };
            inst.trades_count = proj.trades_count;
            inst.realized_pnl_usd = proj.realized_pnl_usd;
            inst.peak_realized_pnl_usd = proj.peak_realized_pnl_usd;
            inst.consecutive_losing_trades = proj.consecutive_losing_trades;

            if !evaluate_survival_rule {
                None
            } else {
                let is_live_stage = matches!(
                    inst.stage,
                    InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
                );
                let dd_usd =
                    (inst.peak_realized_pnl_usd - inst.realized_pnl_usd).max(Decimal::ZERO);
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
                    let mut cand = inst.clone();
                    cand.stage = InstanceLifecycleStage::ShadowPaper;
                    cand.pause_new_orders = true;
                    cand.loss_guard_tripped = true;
                    cand.loss_guard_tripped_at_ms = Some(chrono::Utc::now().timestamp_millis());
                    cand.loss_guard_reason = Some(format!(
                        "SURVIVAL_RULE_AUTO_DECOMMISSION: streak={}/{}, drawdown=${:.2}/${:.2}",
                        inst.consecutive_losing_trades,
                        inst.max_consecutive_losing_trades,
                        dd_usd,
                        dd_limit_usd
                    ));
                    cand.version = inst.version.max(1).saturating_add(1);
                    Some(cand)
                } else {
                    None
                }
            }
        };
        if let Some(cand) = governance_candidate {
            match self.persist_instance(&cand) {
                Ok(()) => {
                    self.instances
                        .write()
                        .insert(cand.instance_id.clone(), cand);
                }
                Err(err) => {
                    tracing::error!(
                        instance_id = %cand.instance_id,
                        error = %err,
                        "Write-Through persist_instance failed in SURVIVAL_RULE_AUTO_DECOMMISSION; keeping governance version untouched"
                    );
                }
            }
        }
    }

    /// 幂等写入交易所权威资金费现金流事件到规范闭环账本、持久化并重算所属策略实例只读投影（命中已归档事件墓碑时返回 `Ok(None)` 零重入库）。
    pub fn ingest_authoritative_funding_event(
        &self,
        ev: arb_ledger::AuthoritativeFundingEvent,
        evaluate_survival_rule: bool,
    ) -> Result<Option<arb_ledger::CanonicalRoundTrip>, arb_ledger::LedgerIngestError> {
        let inst_id = ev.instance_id.clone();
        let Some(rt) = self.round_trip_ledger.ingest_funding_event(ev.clone())? else {
            return Ok(None);
        };
        if let Some(ref store) = self.db {
            if let Err(err) = store.upsert_round_trip_funding_event(&rt, &ev) {
                tracing::error!(
                    round_trip_id = %rt.round_trip_id,
                    exchange_event_id = %ev.exchange_event_id,
                    error = %err,
                    "Write-Through upsert_round_trip_funding_event failed in ingest_authoritative_funding_event"
                );
            }
        }
        self.persist_archived_summaries_if_changed(true);
        if !inst_id.is_empty() && inst_id != arb_ledger::round_trip::UNATTRIBUTED_INSTANCE_ID {
            self.sync_instance_from_canonical_projection(&inst_id, evaluate_survival_rule);
        }
        Ok(Some(rt))
    }

    /// 幂等写入交易所结算流水解析出的权威资金费记录，自动归属至开仓或已平仓闭环（命中已归档事件墓碑时返回 `Ok(None)` 跳过，绝不误判 `Ambiguous`）。
    pub fn ingest_exchange_funding_record(
        &self,
        account_id: &str,
        rec: &arb_ledger::ExchangeFundingRecord,
        evaluate_survival_rule: bool,
    ) -> Result<
        Option<(
            arb_ledger::CanonicalRoundTrip,
            arb_ledger::AuthoritativeFundingEvent,
        )>,
        arb_ledger::LedgerIngestError,
    > {
        let Some((rt, ev)) = self
            .round_trip_ledger
            .ingest_exchange_funding_record(account_id, rec)?
        else {
            return Ok(None);
        };
        if let Some(ref store) = self.db {
            if let Err(err) = store.upsert_round_trip_funding_event(&rt, &ev) {
                tracing::error!(
                    round_trip_id = %rt.round_trip_id,
                    exchange_event_id = %ev.exchange_event_id,
                    error = %err,
                    "Write-Through upsert_round_trip_funding_event failed in ingest_exchange_funding_record"
                );
            }
        }
        self.persist_archived_summaries_if_changed(true);
        if !rt.instance_id.is_empty()
            && rt.instance_id != arb_ledger::round_trip::UNATTRIBUTED_INSTANCE_ID
        {
            self.sync_instance_from_canonical_projection(&rt.instance_id, evaluate_survival_rule);
        }
        Ok(Some((rt, ev)))
    }

    /// 交易所结算对账超容差（`reconciliation_break`）时冻结受影响实例的新开仓权限：
    /// 严格遵守「先构造候选新版本 -> 持久层 CAS 提交成功 -> 更新内存 RwLock」。
    pub fn freeze_instances_on_reconciliation_break(&self, instance_ids: &[String], reason: &str) {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let candidates: Vec<StrategyInstance> = {
            let guard = self.instances.read();
            let mut list = Vec::new();
            for inst_id in instance_ids {
                if let Some(prev) = guard.get(inst_id) {
                    let mut cand = prev.clone();
                    cand.pause_new_orders = true;
                    cand.pause_new_orders_cause =
                        Some(PauseNewOrdersCause::ReconciliationDriftFreeze);
                    cand.loss_guard_reason = Some(reason.to_string());
                    cand.loss_guard_tripped_at_ms = Some(now_ms);
                    cand.version = prev.version.max(1).saturating_add(1);
                    list.push(cand);
                }
            }
            list
        };
        for cand in candidates {
            match self.persist_instance(&cand) {
                Ok(()) => {
                    self.instances
                        .write()
                        .insert(cand.instance_id.clone(), cand);
                }
                Err(err) => {
                    tracing::error!(
                        instance_id = %cand.instance_id,
                        error = %err,
                        "Write-Through persist_instance failed in freeze_instances_on_reconciliation_break; keeping memory untouched"
                    );
                }
            }
        }
    }

    /// 从历史成交与权威资金费全量幂等重建规范闭环账本，并刷新全部策略实例的只读投影卡片。
    pub fn rebuild_canonical_ledger_from_history(
        &self,
        executions: &[crate::types::ExecutionReport],
        funding_events: &[arb_ledger::AuthoritativeFundingEvent],
        from_ms: Option<i64>,
    ) -> Result<arb_ledger::LedgerRebuildReport, arb_ledger::LedgerIngestError> {
        self.last_persisted_archived_generation
            .store(0, std::sync::atomic::Ordering::Release);
        let (known_algos, inst_ids) = {
            let guard = self.instances.read();
            let mut algos = std::collections::BTreeMap::new();
            let mut ids = Vec::with_capacity(guard.len());
            for (id, inst) in guard.iter() {
                if let Some(algo) = arb_types::AlgorithmId::from_archetype_key(inst.archetype.as_key()) {
                    algos.insert(id.clone(), algo);
                }
                ids.push(id.clone());
            }
            (algos, ids)
        };
        let report = self.round_trip_ledger.rebuild_from_historical_records(
            arb_ledger::HistoricalRebuildInput {
                executions,
                funding_events,
                known_instance_algorithms: &known_algos,
                from_ms,
            },
        )?;
        let cur_gen = self.round_trip_ledger.archived_generation();
        let archived_snap = self.round_trip_ledger.export_archived_snapshot();
        let archived_snapshot_json = serde_json::to_string(&archived_snap).map_err(|err| {
            arb_ledger::LedgerIngestError::PersistenceFailure {
                reason: format!("failed to serialize archived ledger snapshot: {err}"),
            }
        })?;
        let _ = self.round_trip_ledger.drain_pending_evicted_round_trip_ids();
        if let Some(ref store) = self.db {
            let rts = self.round_trip_ledger.list_round_trips();
            let links = self.round_trip_ledger.list_execution_links();
            let evs = self.round_trip_ledger.list_funding_events();
            let now_ms = chrono::Utc::now().timestamp_millis();
            store
                .replace_all_round_trips(now_ms, &rts, &links, &evs, &archived_snapshot_json)
                .map_err(|err| arb_ledger::LedgerIngestError::PersistenceFailure {
                    reason: err.to_string(),
                })?;
        }
        self.last_persisted_archived_generation
            .store(cur_gen, std::sync::atomic::Ordering::Release);
        for id in inst_ids {
            self.sync_instance_from_canonical_projection(&id, false);
        }
        Ok(report)
    }

    /// 清空全部策略实例的内存运行态候选信号、规范闭环账本与已持久化归档基线（在管理员重置历史遥测时同步调用）。
    pub fn clear_runtime_telemetry(&self) {
        self.runtime_acc.write().clear();
        self.round_trip_ledger.clear();
        self.dirty_persistence_outbox.lock().clear();
        self.persisted_exec_tracker.lock().clear();
        self.last_persisted_archived_generation
            .store(0, std::sync::atomic::Ordering::Release);
        if let Some(ref store) = self.db {
            if let Ok(raw) =
                serde_json::to_string(&arb_ledger::ArchivedRoundTripLedgerSnapshot::default())
            {
                let _ = store.upsert_governance_state_json(
                    super::ARCHIVED_LEDGER_SUMMARIES_STATE_KEY,
                    chrono::Utc::now().timestamp_millis(),
                    &raw,
                );
            }
        }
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
                let score_bps = opp.effective_ranking_bps();
                let qualified = opp.strategy == crate::types::StrategyKind::FundingRate
                    || score_bps >= inst.min_net_spread_bps;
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
                    .is_none_or(|prev| score_bps > prev)
                {
                    entry.best_candidate_edge_bps = Some(score_bps);
                    entry.best_candidate_symbol = sym.clone();
                }
                entry.last_candidate_edge_bps = Some(score_bps);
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
                self.record_shadow_signal_observed(&id);
            }
        }
    }

    /// 为指定策略实例幂等记录一笔实盘或模拟成交明细，写入 `CanonicalRoundTripLedger` 单一事实源并物化策略实例只读投影。
    pub fn record_instance_execution(
        &self,
        instance_id: &str,
        exec: &crate::types::ExecutionReport,
        update_pnl_counter: bool,
    ) {
        let is_new_execution = {
            let mut acc_guard = self.runtime_acc.write();
            let entry = acc_guard.entry(instance_id.to_string()).or_default();
            if !entry.mark_execution_seen_bounded(exec.execution_id) {
                false
            } else {
                match exec.status {
                    crate::types::ExecutionStatus::Filled => {
                        entry.filled_trades_count += 1;
                        entry.last_gate_notice = None;
                    }
                    crate::types::ExecutionStatus::RolledBack
                    | crate::types::ExecutionStatus::RollbackFailed => {
                        entry.rolled_back_trades_count += 1;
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
        if is_new_execution {
            let _ = self.flush_dirty_persistence_outbox();
            let default_algo = self
                .instances
                .read()
                .get(instance_id)
                .and_then(|i| arb_types::AlgorithmId::from_archetype_key(i.archetype.as_key()));
            let mut canonical_exec = exec.clone();
            if canonical_exec.execution_instance_id.is_none() {
                canonical_exec.execution_instance_id = Some(instance_id.to_string());
            }
            match self
                .round_trip_ledger
                .ingest_execution(&canonical_exec, default_algo)
            {
                Ok(Some((rt, link))) => {
                    self.persist_execution_bundle_or_enqueue(
                        &canonical_exec,
                        Some(rt),
                        Some(link),
                    );
                }
                Ok(None) => {
                    self.persist_execution_bundle_or_enqueue(&canonical_exec, None, None);
                }
                Err(err) => {
                    tracing::error!(
                        instance_id = %instance_id,
                        execution_id = %canonical_exec.execution_id,
                        error = %err,
                        "CanonicalRoundTripLedger rejected execution in record_instance_execution; persisting raw execution record"
                    );
                    self.persist_execution_bundle_or_enqueue(&canonical_exec, None, None);
                }
            }
            self.persist_archived_summaries_if_changed(true);
            self.sync_instance_from_canonical_projection(instance_id, update_pnl_counter);
        }
    }

    /// `O(N)` 启动批量水合规范闭环账本与策略实例投影：
    /// 一次解析全部成交的实例归属并批量写入 `CanonicalRoundTripLedger`，随后单遍 `project_all_instances()` 物化全部实例卡片，
    /// 彻底消除启动期 `O(N²)` 逐笔重算与逐笔落盘停顿。
    pub fn hydrate_canonical_ledger_batch(
        &self,
        executions: &[crate::types::ExecutionReport],
        funding_events: &[arb_ledger::AuthoritativeFundingEvent],
        registry: Option<&AccountRegistry>,
    ) {
        let all_instances = self.list_instances();
        let inst_algo_map: std::collections::HashMap<String, crate::types::AlgorithmId> =
            all_instances
                .iter()
                .filter_map(|i| {
                    crate::types::AlgorithmId::from_archetype_key(i.archetype.as_key())
                        .map(|a| (i.instance_id.clone(), a))
                })
                .collect();

        let mut normalized_execs: Vec<crate::types::ExecutionReport> =
            Vec::with_capacity(executions.len());
        let mut algo_by_rt: std::collections::BTreeMap<uuid::Uuid, crate::types::AlgorithmId> =
            std::collections::BTreeMap::new();

        for exec in executions {
            let mut copy = exec.clone();
            // 保留已明确写入的 `execution_instance_id`（包括已删除旧策略的历史归属），严禁重分配给其他在跑策略。
            let explicit_inst_id = copy
                .execution_instance_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let resolved_inst_id = explicit_inst_id.or_else(|| {
                let cands: Vec<&StrategyInstance> = all_instances
                    .iter()
                    .filter(|inst| inst.matches_execution_report(&copy, registry))
                    .collect();
                // 仅在唯一命中时补全缺失归属，多策略同时命中时 Fail-Closed 保持未归属。
                (cands.len() == 1).then(|| cands[0].instance_id.clone())
            });
            if let Some(ref iid) = resolved_inst_id {
                copy.execution_instance_id = Some(iid.clone());
                if let Some(&algo) = inst_algo_map.get(iid) {
                    algo_by_rt.entry(copy.round_trip_id).or_insert(algo);
                }
            }
            normalized_execs.push(copy);
        }

        // 统一冷启动水合三步严格序：
        // Step 1: 在内存中一次性批量水合 `CanonicalRoundTripLedger`（超出 4,096 条的 `Closed` 闭环自动折入归档快照与驱逐队列，活跃 `Open` 闭环 100% 驻留）；
        let _ = self
            .round_trip_ledger
            .hydrate_batch(&normalized_execs, funding_events, &algo_by_rt);

        if let Some(ref store) = self.db {
            // Step 2: 在执行任何归档裁剪与热窗口收口之前，先把所有当前驻留闭环（含 `T = 1` 跨日 `Open` 闭环与热保留 `Closed` 闭环）及其关联成交链接增量回补至持久层并钉住！
            let persisted_rts = store.load_round_trips().unwrap_or_default();
            let persisted_links = store.load_round_trip_execution_links().unwrap_or_default();
            let hydrated_rts = self.round_trip_ledger.list_round_trips();
            let hydrated_links = self.round_trip_ledger.list_execution_links();
            if persisted_rts.len() != hydrated_rts.len()
                || persisted_links.len() != hydrated_links.len()
            {
                let existing_rt_ids: std::collections::HashSet<uuid::Uuid> =
                    persisted_rts.iter().map(|r| r.round_trip_id).collect();
                let existing_link_exec_ids: std::collections::HashSet<uuid::Uuid> =
                    persisted_links.iter().map(|l| l.execution_id).collect();
                let rt_map: std::collections::HashMap<uuid::Uuid, &arb_ledger::CanonicalRoundTrip> =
                    hydrated_rts.iter().map(|r| (r.round_trip_id, r)).collect();
                let mut missing_links: Vec<arb_ledger::RoundTripExecutionLink> = Vec::new();
                let mut needed_rt_ids: std::collections::HashSet<uuid::Uuid> =
                    std::collections::HashSet::new();
                for lk in &hydrated_links {
                    if !existing_link_exec_ids.contains(&lk.execution_id)
                        && rt_map.contains_key(&lk.round_trip_id)
                    {
                        missing_links.push(lk.clone());
                        needed_rt_ids.insert(lk.round_trip_id);
                    }
                }
                for rt in &hydrated_rts {
                    if !existing_rt_ids.contains(&rt.round_trip_id) {
                        needed_rt_ids.insert(rt.round_trip_id);
                    }
                }
                let missing_rts: Vec<arb_ledger::CanonicalRoundTrip> = hydrated_rts
                    .iter()
                    .filter(|r| needed_rt_ids.contains(&r.round_trip_id))
                    .cloned()
                    .collect();
                if !missing_rts.is_empty() || !missing_links.is_empty() {
                    if let Err(err) = store.batch_upsert_round_trips(&missing_rts, &missing_links) {
                        tracing::error!(
                            rts_count = missing_rts.len(),
                            links_count = missing_links.len(),
                            error = %err,
                            "Failed to batch-backfill canonical round-trips during startup hydration"
                        );
                    }
                }
            }

            // Step 3: 单事务原子落盘归档基线（即使 `closed_total <= 4,096` 且 `evicted_ids` 为空，只要持久层尚无 `archived_instance_ledger_summaries` 基线即落盘封口），
            //         随后在 `CloudSqlPool` 与 `EmbeddedRedbBackend` 上统一执行 `enforce_hot_history_bounds()` 将内存热成交严格收口至 `pinned_exec_ids ∪ latest 4,096`！
            self.persist_archived_summaries_if_changed(true);
            if matches!(
                store.load_governance_state_json(super::ARCHIVED_LEDGER_SUMMARIES_STATE_KEY),
                Ok(None)
            ) {
                let snap = self.round_trip_ledger.export_archived_snapshot();
                if let Ok(raw) = serde_json::to_string(&snap) {
                    let now_ms = chrono::Utc::now().timestamp_millis();
                    if let Err(err) = store.upsert_governance_state_json(
                        super::ARCHIVED_LEDGER_SUMMARIES_STATE_KEY,
                        now_ms,
                        &raw,
                    ) {
                        tracing::error!(
                            error = %err,
                            "Failed to seal initial archived_instance_ledger_summaries baseline during startup hydration"
                        );
                    }
                }
            }
            store.enforce_hot_history_bounds();
        } else {
            self.persist_archived_summaries_if_changed(true);
        }
        let projections = self.project_all_instances();
        {
            let mut guard = self.instances.write();
            for (inst_id, inst) in guard.iter_mut() {
                if let Some(proj) = projections.get(inst_id) {
                    inst.trades_count = proj.trades_count;
                    inst.realized_pnl_usd = proj.realized_pnl_usd;
                    inst.peak_realized_pnl_usd = proj.peak_realized_pnl_usd;
                    inst.consecutive_losing_trades = proj.consecutive_losing_trades;
                }
            }
        }

        // 按时间升序水合存活策略的运行态成交流水，保证重启后 `recent_executions` 与统计计数立即可见且最新记录在队首。
        let mut ordered_execs: Vec<&crate::types::ExecutionReport> = normalized_execs
            .iter()
            .filter(|rep| {
                rep.execution_instance_id
                    .as_deref()
                    .is_some_and(|iid| inst_algo_map.contains_key(iid))
            })
            .collect();
        ordered_execs.sort_by(|a, b| {
            a.timestamp_ms
                .cmp(&b.timestamp_ms)
                .then_with(|| a.execution_id.cmp(&b.execution_id))
        });
        let mut acc_guard = self.runtime_acc.write();
        for exec in ordered_execs {
            let Some(iid) = exec.execution_instance_id.as_deref() else {
                continue;
            };
            let entry = acc_guard.entry(iid.to_string()).or_default();
            if !entry.mark_execution_seen_bounded(exec.execution_id) {
                continue;
            }
            match exec.status {
                crate::types::ExecutionStatus::Filled => {
                    entry.filled_trades_count += 1;
                }
                crate::types::ExecutionStatus::RolledBack
                | crate::types::ExecutionStatus::RollbackFailed => {
                    entry.rolled_back_trades_count += 1;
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
        }
    }

    /// 将交易所权威成交明细中的真实手续费回灌到规范闭环账本，并持久化变更的成交回报与重算后的闭环/实例投影。
    pub fn apply_authoritative_account_trade_fees(
        &self,
        account_id: &str,
        trades: &[crate::types::ExchangeSyncedTrade],
    ) -> usize {
        let Ok(updated) = self
            .round_trip_ledger
            .apply_authoritative_trade_fees(account_id, trades)
        else {
            return 0;
        };
        if updated.is_empty() {
            return 0;
        }
        let _ = self.flush_dirty_persistence_outbox();
        let mut touched_instances: std::collections::BTreeSet<String> =
            std::collections::BTreeSet::new();
        for (rep, rt) in &updated {
            self.persist_execution_bundle_or_enqueue(rep, Some(rt.clone()), None);
            if !rt.instance_id.is_empty()
                && rt.instance_id != arb_ledger::round_trip::UNATTRIBUTED_INSTANCE_ID
            {
                touched_instances.insert(rt.instance_id.clone());
            }
        }
        for inst_id in touched_instances {
            self.sync_instance_from_canonical_projection(&inst_id, false);
        }
        updated.len()
    }

    /// 按「显式实例归属无条件保底 -> 实盘优先 + 交易所与币对精确归属」将成交回报归因到规范闭环账本与策略实例：
    /// 即使租约在成交回报抵达前已被暂停、停用或迁移，带显式 `execution_instance_id` 的历史成交也绝不丢弃（修复 T1 Swing 漏账）。
    pub fn attribute_execution_to_instances(
        &self,
        exec: &crate::types::ExecutionReport,
        registry: Option<&AccountRegistry>,
        leased_ids: Option<&[String]>,
        update_pnl_counter: bool,
    ) {
        if let Some(explicit_id) = exec
            .execution_instance_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if self.instances.read().contains_key(explicit_id) {
                self.record_instance_execution(explicit_id, exec, update_pnl_counter);
                return;
            }
        }
        if leased_ids.is_some() {
            let _ = self.flush_dirty_persistence_outbox();
            match self.round_trip_ledger.ingest_execution(exec, None) {
                Ok(Some((rt, link))) => {
                    self.persist_execution_bundle_or_enqueue(exec, Some(rt), Some(link));
                }
                Ok(None) | Err(_) => {
                    self.persist_execution_bundle_or_enqueue(exec, None, None);
                }
            }
            self.persist_archived_summaries_if_changed(true);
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
        } else {
            let _ = self.flush_dirty_persistence_outbox();
            match self.round_trip_ledger.ingest_execution(exec, None) {
                Ok(Some((rt, link))) => {
                    self.persist_execution_bundle_or_enqueue(exec, Some(rt), Some(link));
                }
                Ok(None) | Err(_) => {
                    self.persist_execution_bundle_or_enqueue(exec, None, None);
                }
            }
            self.persist_archived_summaries_if_changed(true);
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
            .map(|inst| {
                let proj = self.project_instance(&inst.instance_id);
                Self::assemble_single_monitor_view(inst, &acc_guard, &proj, registry, fleet)
            })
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
        let proj = self.project_instance(&inst.instance_id);
        Some(Self::assemble_single_monitor_view(
            inst, &acc_guard, &proj, registry, fleet,
        ))
    }

    pub(super) fn assemble_single_monitor_view(
        inst: StrategyInstance,
        acc_map: &HashMap<String, InstanceRuntimeAccumulator>,
        proj: &arb_ledger::InstanceCanonicalProjection,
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
        let filled_trades_count = proj.trades_count.max(inst.trades_count);
        let closed_trades_count = proj.closed_round_trips_count;
        let winning_trades_count = proj.winning_trades_count;
        let losing_trades_count = proj.losing_trades_count;
        let closed_pnl_usd = proj.closed_pnl_usd;
        let closed_gross_pnl_usd = proj.closed_gross_pnl_usd;
        let win_rate_pct = if closed_trades_count > 0 {
            Some(
                ((Decimal::from(winning_trades_count) * dec!(100))
                    / Decimal::from(closed_trades_count))
                .round_dp(1),
            )
        } else {
            None
        };
        let profit_factor = if proj.gross_losses_abs_usd > Decimal::ZERO {
            Some((proj.gross_wins_usd / proj.gross_losses_abs_usd).round_dp(2))
        } else {
            None
        };
        let cumulative_fees_usd = proj.total_fees_usd.round_dp(4);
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
            pause_new_orders_cause: inst.pause_new_orders_cause,
            status_code: String::new(),
            status_label_zh: String::new(),
            status_label_en: String::new(),
            status_reason_zh: None,
            status_reason_en: None,
            status_resolution_zh: None,
            status_resolution_en: None,
            isolated_bound_exchanges: Vec::new(),
            last_gate_notice: rt
                .last_gate_notice
                .filter(|n| n.code != "lease_revoked_fenced"),
            last_execution_at_ms: rt.last_execution_at_ms,
            recent_candidates: rt.recent_candidates.into_iter().collect(),
            recent_executions: rt.recent_executions.into_iter().collect(),
            kline_profile: inst.kline_profile,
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
            if notice.code == "lease_revoked_fenced" {
                continue;
            }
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

    fn mk_leg(
        leg_index: usize,
        symbol: &str,
        side: crate::types::Side,
        price: Decimal,
        fee_usd: Decimal,
    ) -> crate::types::LegExecutionResult {
        crate::types::LegExecutionResult {
            leg_index,
            client_order_id: format!("cid-{leg_index}"),
            exchange: ExchangeId::Binance,
            symbol: symbol.to_string(),
            instrument: InstrumentType::Perp,
            side,
            requested_qty: Decimal::ONE,
            filled_qty: Decimal::ONE,
            avg_fill_price: price,
            fee_usd,
            authoritative_fee_usd: None,
            fee_in_base_qty: Decimal::ZERO,
            account_id: None,
            quote_to_usd_fx: Some(Decimal::ONE),
            success: true,
            is_rollback: false,
            certainty: crate::types::OrderDeliveryCertainty::Confirmed,
            exchange_order_id: Some(format!("ord-{leg_index}")),
            error: None,
            latency_us: 100,
            execution_microstructure: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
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
        let is_close = notes.contains("[CLOSE_");
        let round_trip_id = if is_close {
            if !opp_id.is_nil() {
                opp_id
            } else {
                notes
                    .split_once("[CLOSE_DIRECTIONAL:")
                    .and_then(|(_, rest)| rest.split(':').next())
                    .and_then(|s| Uuid::parse_str(s).ok())
                    .unwrap_or(exec_id)
            }
        } else {
            exec_id
        };
        let leg = if is_close {
            let exit_px = dec!(25) + realized_pnl_usd + total_fees_usd;
            mk_leg(0, "LTC/USDT", crate::types::Side::Sell, exit_px, total_fees_usd)
        } else {
            mk_leg(0, "LTC/USDT", crate::types::Side::Buy, dec!(25), total_fees_usd)
        };
        ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: exec_id,
            execution_instance_id: Some(inst_id.to_string()),
            opportunity_id: opp_id,
            round_trip_id,
            execution_role: if is_close {
                crate::types::ExecutionRole::Exit
            } else {
                crate::types::ExecutionRole::Entry
            },
            cost_model_version: None,
            strategy: StrategyKind::Dislocation,
            summary: notes.to_string(),
            status,
            notional_usd: dec!(25),
            calibrated_ev_usd: None,
            realized_pnl_usd,
            total_fees_usd,
            leg_results: vec![leg],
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
        engine.upsert_instance_cas(inst, None).unwrap();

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
        engine.upsert_instance_cas(inst, None).unwrap();

        let group_id = Uuid::new_v4();
        let mut entry = mk_exec(
            group_id,
            Uuid::new_v4(),
            "live-pair",
            ExecutionStatus::Filled,
            dec!(-0.0200),
            dec!(0.0200),
            "Pair entry",
            1_000,
        );
        entry.leg_results = vec![
            mk_leg(0, "LTC/USDT", crate::types::Side::Buy, dec!(25), dec!(0.0100)),
            mk_leg(1, "SOL/USDT", crate::types::Side::Buy, dec!(25), dec!(0.0100)),
        ];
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
        let mut close_leg2 = mk_exec(
            Uuid::new_v4(),
            group_id,
            "live-pair",
            ExecutionStatus::Filled,
            dec!(-0.0300),
            dec!(0.0100),
            &format!("[CLOSE_DIRECTIONAL:{}:PAIR_TP]", Uuid::new_v4()),
            2_001,
        );
        close_leg2.leg_results = vec![mk_leg(
            0,
            "SOL/USDT",
            crate::types::Side::Sell,
            dec!(24.98),
            dec!(0.0100),
        )];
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
        engine.upsert_instance_cas(inst, None).unwrap();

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

    /// R4 终审对抗回归（第 4 组）：
    /// 1) 归档事务失败后在第 4,097 笔闭环处冷重启，最老第 1 笔亏损闭环（`-$250.00`）100% 零丢失，且冷启动水合当场单事务原子落盘归档基线并从 DB 裁剪至 4,096 条；
    /// 2) `rebuild_canonical_ledger_from_history` 在持久层故障时显式返回 `Err(LedgerIngestError::PersistenceFailure)`（零 `let _ =` 吞错），恢复后单事务原子更新闭环表与归档摘要。
    #[test]
    fn r4_failed_archive_tx_restart_at_4097_preserves_oldest_losing_round_trip_and_rebuild_propagates_db_error()
    {
        let tmp_dir = std::env::temp_dir().join(format!("arb_r4_cp_4097_{}", Uuid::new_v4()));
        let _ = std::fs::create_dir_all(&tmp_dir);
        let inst_id = "inst-4097-loss-audit";
        let base_ts: i64 = 1_780_000_000_000;

        let make_atomic_closed_exec = |idx: usize, pnl_usd: Decimal| -> ExecutionReport {
            let rt_id = Uuid::new_v4();
            let (buy_px, sell_px) = (dec!(1000), dec!(1000) + pnl_usd);
            ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_instance_id: Some(inst_id.to_string()),
                execution_id: Uuid::new_v4(),
                opportunity_id: rt_id,
                round_trip_id: rt_id,
                execution_role: arb_types::ExecutionRole::Atomic,
                cost_model_version: None,
                strategy: StrategyKind::Spatial,
                summary: format!("rt #{idx}"),
                status: ExecutionStatus::Filled,
                notional_usd: dec!(1000),
                calibrated_ev_usd: Some(pnl_usd),
                realized_pnl_usd: pnl_usd,
                total_fees_usd: Decimal::ZERO,
                leg_results: vec![
                    arb_types::LegExecutionResult {
                        leg_index: 0,
                        client_order_id: format!("cid-b-{idx}"),
                        account_id: Some("bn-main".into()),
                        exchange: ExchangeId::Binance,
                        symbol: "ETH/USDT".into(),
                        instrument: arb_types::InstrumentType::Perp,
                        side: arb_types::Side::Buy,
                        requested_qty: Decimal::ONE,
                        filled_qty: Decimal::ONE,
                        avg_fill_price: buy_px,
                        fee_usd: Decimal::ZERO,
                        authoritative_fee_usd: Some(Decimal::ZERO),
                        fee_in_base_qty: Decimal::ZERO,
                        quote_to_usd_fx: Some(Decimal::ONE),
                        success: true,
                        is_rollback: false,
                        certainty: arb_types::OrderDeliveryCertainty::Confirmed,
                        exchange_order_id: Some(format!("oid-b-{idx}")),
                        error: None,
                        latency_us: 100,
                        execution_microstructure: None,
                    },
                    arb_types::LegExecutionResult {
                        leg_index: 1,
                        client_order_id: format!("cid-s-{idx}"),
                        account_id: Some("okx-main".into()),
                        exchange: ExchangeId::Okx,
                        symbol: "ETH/USDT".into(),
                        instrument: arb_types::InstrumentType::Perp,
                        side: arb_types::Side::Sell,
                        requested_qty: Decimal::ONE,
                        filled_qty: Decimal::ONE,
                        avg_fill_price: sell_px,
                        fee_usd: Decimal::ZERO,
                        authoritative_fee_usd: Some(Decimal::ZERO),
                        fee_in_base_qty: Decimal::ZERO,
                        quote_to_usd_fx: Some(Decimal::ONE),
                        success: true,
                        is_rollback: false,
                        certainty: arb_types::OrderDeliveryCertainty::Confirmed,
                        exchange_order_id: Some(format!("oid-s-{idx}")),
                        error: None,
                        latency_us: 100,
                        execution_microstructure: None,
                    },
                ],
                rollback_results: Vec::new(),
                total_latency_us: 200,
                timestamp_ms: base_ts + (idx as i64) * 10,
                notes: String::new(),
            }
        };

        let mut all_execs = Vec::with_capacity(4_097);
        let shared_store = crate::persistence::RelationalStore::new_in_memory().unwrap();
        {
            let engine1 = RuleAndInstanceEngine::new_with_db(Some(shared_store.clone()));
            engine1
                .upsert_instance_cas(
                    StrategyInstance {
                        instance_id: inst_id.to_string(),
                        name: "4097 Loss Conservation Audit".to_string(),
                        archetype: StrategyArchetype::PerpSpatialTaker,
                        stage: InstanceLifecycleStage::ShadowPaper,
                        enabled: true,
                        ..StrategyInstance::default()
                    },
                    None,
                )
                .unwrap();

            // 第 1 笔为大额亏损闭环 `-$250.00`，第 2..=4096 笔每笔 `+$1.00`（合计 `-$250 + $4,095 = +$3,845.00`）
            let rt1_loss = make_atomic_closed_exec(1, dec!(-250.00));
            shared_store.insert_execution(&rt1_loss).unwrap();
            engine1.record_instance_execution(inst_id, &rt1_loss, false);
            all_execs.push(rt1_loss);

            for idx in 2..=4_096 {
                let ex = make_atomic_closed_exec(idx, dec!(1.00));
                shared_store.insert_execution(&ex).unwrap();
                engine1.record_instance_execution(inst_id, &ex, false);
                all_execs.push(ex);
            }
            assert_eq!(shared_store.load_round_trips().unwrap().len(), 4_096);

            // 在第 4,097 笔（`+$5.00`）触发滑窗驱逐归档时注入治理写事务失败：
            // `insert_execution` 与 `upsert_round_trip` 均已写入持久层（存有 4,097 条未裁剪闭环），而 `archive_and_prune_round_trips` 失败退出！
            shared_store.inject_governance_write_failures(1);
            let rt_4097 = make_atomic_closed_exec(4_097, dec!(5.00));
            shared_store.insert_execution(&rt_4097).unwrap();
            engine1.record_instance_execution(inst_id, &rt_4097, false);
            all_execs.push(rt_4097);

            assert_eq!(
                shared_store.load_round_trips().unwrap().len(),
                4_097,
                "Failed archive tx must leave all 4,097 round-trips intact in persistence before crash"
            );
            assert!(
                shared_store
                    .load_governance_state_json(super::ARCHIVED_LEDGER_SUMMARIES_STATE_KEY)
                    .unwrap()
                    .is_none(),
                "Archived summary must remain uncommitted when archive tx fails"
            );
        }

        // 模拟进程冷重启：基于同一持久层新建全新 `RuleAndInstanceEngine` 实例并执行冷启动 `hydrate_canonical_ledger_batch`
        {
            assert_eq!(shared_store.load_round_trips().unwrap().len(), 4_097);
            let persisted_execs = shared_store.load_hot_executions_for_hydration().unwrap();
            assert_eq!(persisted_execs.len(), 4_097);

            let engine2 = RuleAndInstanceEngine::new_with_db(Some(shared_store.clone()));
            engine2.hydrate_canonical_ledger_batch(&persisted_execs, &[], None);

            let inst_after = engine2
                .list_instances()
                .into_iter()
                .find(|i| i.instance_id == inst_id)
                .unwrap();
            // 终身总笔数严格为 4,097，总净盈亏严格为 `-$250 + $4,095 + $5 = +$3,850.00`（最老亏损 `-$250` 零丢失！）
            assert_eq!(inst_after.trades_count, 4_097);
            assert_eq!(
                inst_after.realized_pnl_usd,
                dec!(3850.00),
                "Cold restart at 4,097th round-trip MUST preserve oldest -$250.00 losing round-trip #1!"
            );
            // 且启动水合已当场单事务原子落盘归档基线并将持久层闭环表裁剪回 4,096 条！
            assert_eq!(
                shared_store.load_round_trips().unwrap().len(),
                4_096,
                "hydrate_canonical_ledger_batch MUST atomically archive & prune evicted round-trips from DB on boot"
            );
            let raw_arch = shared_store
                .load_governance_state_json(super::ARCHIVED_LEDGER_SUMMARIES_STATE_KEY)
                .unwrap()
                .expect("archived_instance_ledger_summaries persisted on boot");
            let arch_snap: arb_ledger::ArchivedRoundTripLedgerSnapshot =
                serde_json::from_str(&raw_arch).unwrap();
            let summary = arch_snap.summaries.get(inst_id).unwrap();
            assert_eq!(summary.closed_round_trips_count, 1);
            assert_eq!(summary.realized_pnl_usd, dec!(-250.00));

            // 验证 `rebuild_canonical_ledger_from_history` 遇持久层故障时显式返回 `PersistenceFailure`（绝不吞错），恢复后单事务成功
            shared_store.inject_governance_write_failures(1);
            let err_res = engine2.rebuild_canonical_ledger_from_history(&all_execs, &[], None);
            assert!(
                matches!(
                    err_res,
                    Err(arb_ledger::LedgerIngestError::PersistenceFailure { .. })
                ),
                "rebuild_canonical_ledger_from_history MUST propagate PersistenceFailure, got: {err_res:?}"
            );
            let ok_rep = engine2
                .rebuild_canonical_ledger_from_history(&all_execs, &[], None)
                .unwrap();
            assert_eq!(ok_rep.closed_count, 4_097);
            assert_eq!(shared_store.load_round_trips().unwrap().len(), 4_096);

            // 同时在真实磁盘 `redb` 验证 `replace_all_round_trips` 单写事务原子持久化闭环与归档摘要
            let disk_store = crate::persistence::RelationalStore::open(Some(&tmp_dir)).unwrap();
            let rts_sample = engine2.round_trip_ledger().list_round_trips();
            disk_store
                .replace_all_round_trips(
                    base_ts + 99_999,
                    &rts_sample[..4],
                    &[],
                    &[],
                    &raw_arch,
                )
                .unwrap();
            drop(disk_store);
            let disk_reopened = crate::persistence::RelationalStore::open(Some(&tmp_dir)).unwrap();
            assert_eq!(disk_reopened.load_round_trips().unwrap().len(), 4);
            assert_eq!(
                disk_reopened
                    .load_governance_state_json(super::ARCHIVED_LEDGER_SUMMARIES_STATE_KEY)
                    .unwrap()
                    .as_deref(),
                Some(raw_arch.as_str())
            );
        }

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}
