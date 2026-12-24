//! 币对路由规则、18 类策略实例编排、运行态明细、平仓/卖币止损、预设矩阵与量化 GBDT 训练下载接口。

use super::*;

// --- 4. Granular Symbol Routing Rules, Strategy Instances & Presets ---

pub async fn list_rules(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "rules": engine.rule_engine.list_rules()
    }))
    .into_response()
}

/// 币对路由规则写入 HTTP 请求载荷（支持携带 `expected_version` 乐观锁 CAS 版本号）。
#[derive(Debug, Clone, Deserialize)]
pub struct UpsertRuleHttpRequest {
    #[serde(flatten)]
    pub rule: SymbolRoutingRule,
    #[serde(default)]
    pub expected_version: Option<u64>,
}

/// 区分 JSON 字段显式传入 `null`（`Some(None)`）与未传该字段（`None`）的反序列化辅助函数。
fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

/// 策略实例统一写入 HTTP 请求载荷（`POST` / `PUT /api/admin/instances` 与 `/api/admin/rules/instances` 共享单一契约）。
/// 缺省字段在编辑态下继承服务端既有配置，在创建态下应用安全默认值；服务端权威统计字段不从此载荷反序列化覆盖。
#[derive(Debug, Clone, Deserialize)]
pub struct UpsertInstanceHttpRequest {
    #[serde(default)]
    pub instance_id: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    pub archetype: crate::rules::StrategyArchetype,
    #[serde(default)]
    pub stage: Option<InstanceLifecycleStage>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub allocated_capital_usd: Option<Decimal>,
    #[serde(default)]
    pub symbols: Option<Vec<String>>,
    #[serde(default)]
    pub account_ids: Option<Vec<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub primary_account_id: Option<Option<String>>,
    #[serde(default)]
    pub target_account_ids: Option<Vec<String>>,
    #[serde(default)]
    pub depth_tier: Option<crate::subscription::DepthTier>,
    #[serde(default)]
    pub min_net_spread_bps: Option<Decimal>,
    #[serde(default)]
    pub order_notional_usd: Option<Decimal>,
    #[serde(default)]
    pub maker_timeout_ms: Option<u64>,
    #[serde(default)]
    pub twap_slice_usd: Option<Decimal>,
    #[serde(default)]
    pub max_breakeven_days: Option<Decimal>,
    #[serde(default)]
    pub daily_fee_budget_usd: Option<Decimal>,
    #[serde(default)]
    pub max_loss_usd: Option<Decimal>,
    #[serde(default)]
    pub loss_protection_action: Option<crate::rules::LossProtectionAction>,
    #[serde(default)]
    pub target_leverage: Option<Decimal>,
    #[serde(default)]
    pub pause_new_orders: Option<bool>,
    #[serde(default)]
    pub pause_new_orders_cause: Option<crate::rules::PauseNewOrdersCause>,
    #[serde(default)]
    pub max_consecutive_losing_trades: Option<u32>,
    #[serde(default)]
    pub max_drawdown_demotion_pct: Option<Decimal>,
    #[serde(default)]
    pub approved_model_hash: Option<String>,
    #[serde(default)]
    pub approved_cost_model_version: Option<String>,
    #[serde(default)]
    pub validation_report_id: Option<String>,
    #[serde(default)]
    pub model_expires_at_ms: Option<i64>,
    #[serde(default)]
    pub kline_live_seal: Option<arb_types::KlineLiveAdmissionSeal>,
    #[serde(default)]
    pub kline_profile: Option<crate::rules::KlineInstanceProfile>,
    #[serde(default)]
    pub params: Option<serde_json::Value>,
    #[serde(default)]
    pub expected_version: Option<u64>,
}

impl UpsertInstanceHttpRequest {
    /// 将统一写入请求合并为领域模型 `StrategyInstance`：编辑态未传字段保留 `existing` 既有值，创建态应用默认参数。
    pub fn into_strategy_instance(
        self,
        resolved_id: String,
        existing: Option<&StrategyInstance>,
    ) -> StrategyInstance {
        if let Some(prev) = existing {
            let primary_account_id = match self.primary_account_id {
                Some(explicit) => explicit
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
                None => prev.primary_account_id.clone(),
            };
            let target_account_ids = if let Some(targets) = self.target_account_ids {
                targets
            } else if self.account_ids.is_some() {
                Vec::new()
            } else {
                prev.target_account_ids.clone()
            };
            let account_ids = self
                .account_ids
                .unwrap_or_else(|| prev.account_ids.clone());
            let params = self
                .params
                .filter(|v| !v.is_null())
                .unwrap_or_else(|| prev.params.clone());
            StrategyInstance {
                instance_id: resolved_id,
                name: self
                    .name
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| prev.name.clone()),
                archetype: self.archetype,
                stage: self.stage.unwrap_or(prev.stage),
                enabled: self.enabled.unwrap_or(prev.enabled),
                allocated_capital_usd: self
                    .allocated_capital_usd
                    .unwrap_or(prev.allocated_capital_usd),
                symbols: self
                    .symbols
                    .filter(|v| !v.is_empty())
                    .unwrap_or_else(|| prev.symbols.clone()),
                account_ids,
                primary_account_id,
                target_account_ids,
                depth_tier: self.depth_tier.unwrap_or(prev.depth_tier),
                min_net_spread_bps: self.min_net_spread_bps.unwrap_or(prev.min_net_spread_bps),
                order_notional_usd: self.order_notional_usd.unwrap_or(prev.order_notional_usd),
                maker_timeout_ms: self.maker_timeout_ms.unwrap_or(prev.maker_timeout_ms),
                twap_slice_usd: self.twap_slice_usd.unwrap_or(prev.twap_slice_usd),
                max_breakeven_days: self.max_breakeven_days.unwrap_or(prev.max_breakeven_days),
                daily_fee_budget_usd: self
                    .daily_fee_budget_usd
                    .unwrap_or(prev.daily_fee_budget_usd),
                max_loss_usd: self.max_loss_usd.unwrap_or(prev.max_loss_usd),
                loss_protection_action: self
                    .loss_protection_action
                    .unwrap_or(prev.loss_protection_action),
                target_leverage: self.target_leverage.unwrap_or(prev.target_leverage),
                pause_new_orders: self.pause_new_orders.unwrap_or(prev.pause_new_orders),
                pause_new_orders_cause: self
                    .pause_new_orders_cause
                    .or(prev.pause_new_orders_cause),
                max_consecutive_losing_trades: self
                    .max_consecutive_losing_trades
                    .unwrap_or(prev.max_consecutive_losing_trades),
                max_drawdown_demotion_pct: self
                    .max_drawdown_demotion_pct
                    .unwrap_or(prev.max_drawdown_demotion_pct),
                approved_model_hash: self
                    .approved_model_hash
                    .or_else(|| prev.approved_model_hash.clone()),
                approved_cost_model_version: self
                    .approved_cost_model_version
                    .or_else(|| prev.approved_cost_model_version.clone()),
                validation_report_id: self
                    .validation_report_id
                    .or_else(|| prev.validation_report_id.clone()),
                model_expires_at_ms: self.model_expires_at_ms.or(prev.model_expires_at_ms),
                kline_live_seal: self
                    .kline_live_seal
                    .or_else(|| prev.kline_live_seal.clone()),
                kline_profile: self.kline_profile.or_else(|| prev.kline_profile.clone()),
                params,
                ..prev.clone()
            }
        } else {
            let stage = self.stage.unwrap_or(InstanceLifecycleStage::ShadowPaper);
            let default_notional = if stage == InstanceLifecycleStage::CanaryLive {
                dec!(250)
            } else {
                dec!(1000)
            };
            let primary_account_id = self
                .primary_account_id
                .flatten()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            StrategyInstance {
                instance_id: resolved_id,
                name: self
                    .name
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| format!("{:?} Strategy", self.archetype)),
                archetype: self.archetype,
                stage,
                enabled: self.enabled.unwrap_or(true),
                allocated_capital_usd: self.allocated_capital_usd.unwrap_or(dec!(5000)),
                symbols: self
                    .symbols
                    .filter(|v| !v.is_empty())
                    .unwrap_or_else(|| vec!["BTC/USDT".to_string()]),
                account_ids: self.account_ids.unwrap_or_default(),
                primary_account_id,
                target_account_ids: self.target_account_ids.unwrap_or_default(),
                depth_tier: self.depth_tier.unwrap_or(crate::subscription::DepthTier::Bbo),
                min_net_spread_bps: self.min_net_spread_bps.unwrap_or(dec!(5.0)),
                order_notional_usd: self.order_notional_usd.unwrap_or(default_notional),
                maker_timeout_ms: self.maker_timeout_ms.unwrap_or(2000),
                twap_slice_usd: self.twap_slice_usd.unwrap_or(dec!(500)),
                max_breakeven_days: self.max_breakeven_days.unwrap_or(dec!(2.5)),
                daily_fee_budget_usd: self.daily_fee_budget_usd.unwrap_or(dec!(35)),
                max_loss_usd: self.max_loss_usd.unwrap_or(Decimal::ZERO),
                loss_protection_action: self.loss_protection_action.unwrap_or_default(),
                target_leverage: self.target_leverage.unwrap_or(Decimal::ZERO),
                pause_new_orders: self.pause_new_orders.unwrap_or(false),
                pause_new_orders_cause: self.pause_new_orders_cause,
                max_consecutive_losing_trades: self
                    .max_consecutive_losing_trades
                    .unwrap_or_else(crate::rules::default_survival_max_losing_streak),
                max_drawdown_demotion_pct: self
                    .max_drawdown_demotion_pct
                    .unwrap_or_else(crate::rules::default_max_drawdown_demotion_pct),
                approved_model_hash: self.approved_model_hash,
                approved_cost_model_version: self.approved_cost_model_version,
                validation_report_id: self.validation_report_id,
                model_expires_at_ms: self.model_expires_at_ms,
                kline_live_seal: self.kline_live_seal,
                kline_profile: self.kline_profile,
                params: self.params.unwrap_or(serde_json::Value::Null),
                ..Default::default()
            }
        }
    }
}

pub async fn upsert_rule(
    headers: HeaderMap,
    axum::extract::Query(q): axum::extract::Query<UpsertModeQuery>,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<UpsertRuleHttpRequest>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let rule = req.rule;
    let expected_ver = req.expected_version.or(q.expected_version);
    let norm_sym = rule.symbol.trim().to_uppercase();
    if q.mode.as_deref() == Some("create") && engine.rule_engine.get_rule(&norm_sym).is_some() {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "ok": false,
                "error": format!(
                    "交易币对 '{}' 已存在！【套利币对管理】每个币对只需配置 1 条全局规则；若需同一币对跑多套不同策略，请前往【套利策略管理】点击『+ 新建自定义策略』",
                    norm_sym
                )
            })),
        )
            .into_response();
    }
    let saved = match engine.rule_engine.upsert_rule_cas(rule, expected_ver) {
        Ok(saved) => saved,
        Err(err) => {
            if let Some(conflict) =
                err.downcast_ref::<crate::persistence::CasVersionConflictError>()
            {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "ok": false,
                        "code": "CAS_VERSION_CONFLICT",
                        "expected_version": conflict.expected,
                        "actual_version": conflict.actual,
                        "error": conflict.to_string(),
                    })),
                )
                    .into_response();
            }
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response();
        }
    };
    let (added, removed) = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    engine.audit_store.record(
        sess.username,
        "rules",
        "upsert_rule",
        format!(
            "Updated routing rule for {} (enabled={}, accounts={}, WS diff +{} -{})",
            saved.symbol,
            saved.enabled,
            saved.spot_account_ids.len(),
            added.len(),
            removed.len()
        ),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": true,
        "rule": saved,
        "rules": engine.rule_engine.list_rules(),
        "subscriptions": engine.sub_governor.snapshot(),
        "topics_added": added.len(),
        "topics_removed": removed.len(),
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct DeleteRuleQuery {
    pub symbol: String,
}

pub async fn delete_rule(
    headers: HeaderMap,
    Query(q): Query<DeleteRuleQuery>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let deleted = engine.rule_engine.delete_rule(&q.symbol);
    let _ = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    engine.audit_store.record(
        sess.username,
        "rules",
        "delete_rule",
        format!("Deleted routing rule for {}", q.symbol),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": deleted,
        "rules": engine.rule_engine.list_rules(),
        "subscriptions": engine.sub_governor.snapshot(),
    }))
    .into_response()
}

pub async fn list_instances(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "instances": engine.unified_instances(),
        "pool_conflicts": engine.fleet.strategy_pool_conflicts(&engine),
        "account_pool_usage": engine.fleet.account_pool_usage(&engine),
        "presets": RuleAndInstanceEngine::preset_templates(),
    }))
    .into_response()
}

/// 统一处理 `POST` / `PUT /api/admin/instances`（及 `/api/admin/rules/instances`）的新增与 CAS 编辑请求。
pub async fn upsert_instance(
    headers: HeaderMap,
    axum::extract::Query(q): axum::extract::Query<UpsertModeQuery>,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<UpsertInstanceHttpRequest>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let explicit_id = req
        .instance_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if q.mode.as_deref() == Some("edit") && explicit_id.is_none() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "编辑策略实例时必须指定 instance_id" })),
        )
            .into_response();
    }
    let resolved_id = explicit_id.unwrap_or_else(|| {
        format!(
            "inst-{}-{}",
            req.archetype.as_key().replace('_', "-"),
            &Uuid::new_v4().to_string()[..6]
        )
    });
    if q.mode.as_deref() == Some("create")
        && (engine.rule_engine.get_instance(&resolved_id).is_some()
            || engine.kline_trials.has_ledger(&resolved_id))
    {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "ok": false,
                "error": format!("策略实例 '{}' 已存在", resolved_id)
            })),
        )
            .into_response();
    }
    let raw_max_dd_pct = req.max_drawdown_demotion_pct.filter(|d| *d > Decimal::ZERO);
    let req_expected_version = req.expected_version;
    let existing = engine.rule_engine.get_instance(&resolved_id);
    let mut inst = req.into_strategy_instance(resolved_id, existing.as_ref());
    if engine.kline_trials.has_ledger(&inst.instance_id) {
        let is_prod = inst.stage == InstanceLifecycleStage::ProductionLive;
        let max_dd_pct = raw_max_dd_pct;
        engine.sync_registry_credentials_to_vault();
        let updated_ledger = match engine.kline_trials.update_ledger_settings(
            &inst.instance_id,
            Some(inst.name.clone()),
            inst.allocated_capital_usd,
            max_dd_pct,
            is_prod,
            inst.enabled,
        ) {
            Ok(l) => l,
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
        };
        engine.publish_rcu_snapshot();
        engine.audit_store.record(
            sess.username,
            "instances",
            "upsert_kline_instance",
            format!(
                "Updated kline strategy '{}' (capital={}, prod={}, enabled={})",
                updated_ledger.strategy_id,
                updated_ledger.initial_capital_usd,
                updated_ledger.is_production_stage,
                updated_ledger.enabled
            ),
            engine.config_mgr.version(),
        );
        return Json(json!({
            "ok": true,
            "instance": crate::kline_lab::project_kline_to_instance(&updated_ledger),
            "instances": engine.unified_instances(),
            "pool_conflicts": engine.fleet.strategy_pool_conflicts(&engine),
            "account_pool_usage": engine.fleet.account_pool_usage(&engine),
            "subscriptions": engine.sub_governor.snapshot(),
        }))
        .into_response();
    }
    let expected_ver = req_expected_version.or(q.expected_version);
    let ceiling = engine.risk_engine.master_ceiling();
    if !sess.role.can_edit_risk_ceilings() {
        if inst.order_notional_usd > ceiling.ceiling_max_order_usd {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({
                    "ok": false,
                    "error": format!(
                        "RBAC Risk Ceiling violation: instance order_notional_usd (${}) exceeds RiskOfficer ceiling (${})",
                        inst.order_notional_usd, ceiling.ceiling_max_order_usd
                    )
                })),
            )
                .into_response();
        }
        if inst.allocated_capital_usd > ceiling.ceiling_max_exposure_usd {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({
                    "ok": false,
                    "error": format!(
                        "RBAC Risk Ceiling violation: instance allocated_capital_usd (${}) exceeds RiskOfficer ceiling (${})",
                        inst.allocated_capital_usd, ceiling.ceiling_max_exposure_usd
                    )
                })),
            )
                .into_response();
        }
        let max_lev = Decimal::from(20);
        if inst.effective_target_leverage() > max_lev {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({
                    "ok": false,
                    "error": format!(
                        "RBAC Risk Ceiling violation: instance target_leverage ({}x) exceeds RiskOfficer ceiling ({}x)",
                        inst.effective_target_leverage(), max_lev
                    )
                })),
            )
                .into_response();
        }
    }
    if inst.stage == InstanceLifecycleStage::CanaryLive {
        inst.order_notional_usd = if inst.order_notional_usd > Decimal::ZERO {
            inst.order_notional_usd.min(dec!(250))
        } else {
            dec!(250)
        };
    }
    inst.normalize_account_roles(Some(&engine.account_registry));
    if let Err(role_err) = inst.validate_account_roles(&engine.account_registry) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": role_err })),
        )
            .into_response();
    }
    if inst.instance_id.starts_with(arb_types::KLINE_OMS_INSTANCE_PREFIX)
        || inst.kline_live_seal.is_some()
    {
        let existing = engine.rule_engine.get_instance(&inst.instance_id);
        let was_live = existing.as_ref().is_some_and(|e| {
            matches!(
                e.stage,
                InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
            )
        });
        let next_live = matches!(
            inst.stage,
            InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
        );
        if was_live && !next_live {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "ok": false, "error": "K 线实盘策略降级请使用 /api/admin/kline-lab/demote-paper 以执行强制平仓确认" })),
            )
                .into_response();
        }
        if next_live {
            if inst.kline_live_seal.is_none() {
                inst.kline_live_seal = existing.and_then(|e| e.kline_live_seal);
            }
            if let Err(((zh, _), _)) = engine
                .rule_engine
                .verify_instance_kline_live_seal(&inst, chrono::Utc::now().timestamp_millis())
            {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": zh })),
                )
                    .into_response();
            }
        }
    }
    let saved = {
        let _excl_guard = engine.lock_live_exclusivity();
        if let Err(excl_err) = engine.validate_live_instance_exclusivity(&inst) {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "ok": false, "error": excl_err.to_string() })),
            )
                .into_response();
        }
        match engine.rule_engine.upsert_instance_cas(inst, expected_ver) {
            Ok(saved) => saved,
            Err(err) => {
                if let Some(conflict) =
                    err.downcast_ref::<crate::persistence::CasVersionConflictError>()
                {
                    return (
                        StatusCode::CONFLICT,
                        Json(json!({
                            "ok": false,
                            "code": "CAS_VERSION_CONFLICT",
                            "expected_version": conflict.expected,
                            "actual_version": conflict.actual,
                            "error": conflict.to_string(),
                        })),
                    )
                        .into_response();
                }
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
        }
    };
    let _ = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    engine.audit_store.record(
        sess.username,
        "instances",
        "upsert_instance",
        format!(
            "Upserted strategy instance '{}' ({:?}, stage={:?}, enabled={})",
            saved.instance_id, saved.archetype, saved.stage, saved.enabled
        ),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": true,
        "instance": saved,
        "instances": engine.unified_instances(),
        "pool_conflicts": engine.fleet.strategy_pool_conflicts(&engine),
        "account_pool_usage": engine.fleet.account_pool_usage(&engine),
        "subscriptions": engine.sub_governor.snapshot(),
    }))
    .into_response()
}

pub async fn delete_instance(
    headers: HeaderMap,
    Path(instance_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if engine.kline_trials.has_ledger(&instance_id) {
        return match engine.kline_trials.delete_ledger(&instance_id) {
            Ok(deleted) => {
                engine.publish_rcu_snapshot();
                engine.audit_store.record(
                    sess.username,
                    "instances",
                    "delete_kline_instance",
                    format!("Deleted kline strategy instance '{}'", instance_id),
                    engine.config_mgr.version(),
                );
                Json(json!({
                    "ok": deleted,
                    "instances": engine.unified_instances(),
                }))
                .into_response()
            }
            Err(err) => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response(),
        };
    }
    let deleted = engine.rule_engine.delete_instance(&instance_id);
    let _ = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    engine.audit_store.record(
        sess.username,
        "instances",
        "delete_instance",
        format!("Deleted strategy instance '{}'", instance_id),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": deleted,
        "instances": engine.unified_instances()
    }))
    .into_response()
}

/// 组装单套策略实例的完整运行实况与账本详情响应（供详情查询、启停切换、平仓、卖出现货接口统一返回）。
fn assemble_instance_detail_response(
    engine: &ArbitrageEngine,
    instance_id: &str,
) -> Option<serde_json::Value> {
    let Some(mut inst) = engine.rule_engine.get_instance(instance_id) else {
        return engine.assemble_kline_instance_detail_response(instance_id);
    };
    if inst.kline_profile.is_none() {
        inst.kline_profile = engine.build_oms_live_kline_profile(&inst);
    }
    let fleet_snap = engine.fleet.snapshot(engine);
    let pool_conflicts = engine.fleet.strategy_pool_conflicts(engine);
    let mut detail = engine.rule_engine.get_instance_monitor_view(
        instance_id,
        &engine.account_registry,
        &fleet_snap,
    )?;
    engine.enrich_instance_monitor_view(&inst, &mut detail, &pool_conflicts);
    let strategy_ledger = engine.build_strategy_detail_ledger(&inst);
    Some(json!({
        "ok": true,
        "instance": inst,
        "instances": engine.unified_instances(),
        "pool_conflicts": pool_conflicts,
        "account_pool_usage": engine.fleet.account_pool_usage(engine),
        "detail": detail,
        "strategy_ledger": strategy_ledger,
        "wallets": engine.portfolio.snapshot_wallets(&engine.store),
        "positions": engine.position_mgr.all_positions(),
        "exchange_ledger": engine.exchange_ledger.snapshot(
            crate::execution::exchange_ledger::WS_LEDGER_ORDERS_CAP,
            crate::execution::exchange_ledger::WS_LEDGER_TRADES_CAP,
        ),
    }))
}

/// 查询指定策略实例（实盘或影子观测）的实时运行实况详情：执行节点、目标所 RTT、当前仓位、仓位历史、历史订单、历史成交与关联现货余额。
pub async fn get_instance_runtime_detail(
    headers: HeaderMap,
    Path(instance_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    match assemble_instance_detail_response(&engine, &instance_id) {
        Some(payload) => Json(payload).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "Strategy instance not found" })),
        )
            .into_response(),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ToggleInstancePayload {
    pub enabled: bool,
    #[serde(default, alias = "unwind_positions")]
    pub auto_close_positions: bool,
    #[serde(default)]
    pub auto_sell_spot: bool,
}

/// 一键停止或恢复启动指定策略实例（支持停止时联动一键平仓或一键卖出现货执行快速止损）。
pub async fn toggle_instance_enabled(
    headers: HeaderMap,
    Path(instance_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<ToggleInstancePayload>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if engine.kline_trials.has_ledger(&instance_id) {
        let mut close_report = None;
        if !req.enabled && req.auto_close_positions {
            match engine.kline_trials.close_ledger_positions_scoped(&instance_id, None).await {
                Ok((after_close, closed)) => {
                    let verified_flat = after_close.positions.is_empty();
                    close_report = Some(json!({
                        "delegated_to_worker": false,
                        "verified_flat": verified_flat,
                        "strategy_stopped": verified_flat,
                        "total_closed": closed,
                        "errors": if verified_flat { Vec::<String>::new() } else { vec!["仍有未平仓头寸".to_string()] },
                    }));
                }
                Err(err) => {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "ok": false, "error": err.to_string() })),
                    )
                        .into_response();
                }
            }
        }
        let updated = match engine.kline_trials.toggle_trial(&instance_id, req.enabled, false, false) {
            Ok(l) => l,
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
        };
        engine.publish_rcu_snapshot();
        engine.audit_store.record(
            sess.username,
            "instances",
            if req.enabled { "start_kline_instance" } else { "stop_kline_instance" },
            format!("Toggled kline strategy '{}' (enabled={})", instance_id, updated.enabled),
            engine.config_mgr.version(),
        );
        let mut resp = assemble_instance_detail_response(&engine, &instance_id)
            .unwrap_or_else(|| json!({ "ok": true }));
        resp["close_report"] = json!(close_report);
        resp["message"] = json!(format!(
            "{}: {}",
            if updated.enabled { "已启动策略" } else { "已停止策略" },
            updated.display_name()
        ));
        return Json(resp).into_response();
    }
    let Some(inst) = engine.rule_engine.get_instance(&instance_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "Strategy instance not found" })),
        )
            .into_response();
    };
    let mut close_report = None;
    let mut sell_report = None;
    let stop_with_unwind = !req.enabled && (req.auto_close_positions || req.auto_sell_spot);
    if stop_with_unwind {
        let _ = engine
            .rule_engine
            .set_instance_pause_new_orders_with_cause(
                &instance_id,
                true,
                Some(crate::rules::PauseNewOrdersCause::ManualPositionUnwind),
            );
        let _ = engine.reconcile_subscriptions();
        engine.fleet.notify_control_change();
        let mut all_verified = true;
        if req.auto_close_positions {
            let rep = engine
                .close_strategy_positions(&inst, None, None, None, "停止策略并一键平仓止损")
                .await;
            if !rep["verified_flat"].as_bool().unwrap_or(false) {
                all_verified = false;
            }
            close_report = Some(rep);
        }
        if req.auto_sell_spot && inst.archetype.uses_spot() {
            let rep = engine
                .sell_strategy_spot_inventory(&inst, None, None)
                .await;
            let sell_ok = rep
                .get("verified_flat")
                .and_then(|v| v.as_bool())
                .unwrap_or_else(|| {
                    rep["errors"].as_array().is_none_or(Vec::is_empty)
                });
            if !sell_ok {
                all_verified = false;
            }
            sell_report = Some(rep);
        }
        if all_verified {
            if let Err(err) = engine
                .rule_engine
                .try_set_instance_enabled(&instance_id, false)
            {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
            if let Some(ref mut rep) = close_report {
                rep["strategy_stopped"] = json!(true);
            }
        } else if let Some(ref mut rep) = close_report {
            rep["strategy_stopped"] = json!(false);
        }
    } else {
        let _excl_guard = engine.lock_live_exclusivity();
        if req.enabled {
            let mut enabling = inst.clone();
            enabling.enabled = true;
            if let Err(excl_err) = engine.validate_live_instance_exclusivity(&enabling) {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({ "ok": false, "error": excl_err.to_string() })),
                )
                    .into_response();
            }
        }
        match engine
            .rule_engine
            .try_set_instance_enabled(&instance_id, req.enabled)
        {
            Ok(Some(_)) => {}
            Ok(None) => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "ok": false, "error": "Strategy instance not found" })),
                )
                    .into_response();
            }
            Err(err) => {
                if let Some(conflict) =
                    err.downcast_ref::<crate::persistence::CasVersionConflictError>()
                {
                    return (
                        StatusCode::CONFLICT,
                        Json(json!({
                            "ok": false,
                            "code": "CAS_VERSION_CONFLICT",
                            "expected_version": conflict.expected,
                            "actual_version": conflict.actual,
                            "error": conflict.to_string(),
                        })),
                    )
                        .into_response();
                }
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
        }
    }
    let updated = engine
        .rule_engine
        .get_instance(&instance_id)
        .unwrap_or(inst);
    let _ = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    let action_desc = if updated.enabled {
        if stop_with_unwind {
            "已冻结新开仓但平仓尚未完全确认，暂缓停用策略"
        } else {
            "已启动策略"
        }
    } else {
        "已停止策略"
    };
    engine.audit_store.record(
        sess.username,
        "instances",
        if req.enabled { "start_instance" } else { "stop_instance" },
        format!(
            "{} '{}' (auto_close={}, auto_sell_spot={})",
            action_desc, instance_id, req.auto_close_positions, req.auto_sell_spot
        ),
        engine.config_mgr.version(),
    );
    let mut resp = assemble_instance_detail_response(&engine, &instance_id)
        .unwrap_or_else(|| json!({ "ok": true }));
    resp["close_report"] = json!(close_report);
    resp["sell_report"] = json!(sell_report);
    resp["message"] = json!(format!("{}: {}", action_desc, updated.name));
    Json(resp).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct PauseNewOrdersPayload {
    pub pause_new_orders: bool,
}

/// 切换指定策略实例的「暂停新订单 · 仅维护存量仓位与挂单」运行模式（风控官仅允许执行紧急暂停，恢复接单须具备交易员或超管权限）。
pub async fn set_instance_pause_new_orders_api(
    headers: HeaderMap,
    Path(instance_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<PauseNewOrdersPayload>,
) -> impl IntoResponse {
    let sess = if req.pause_new_orders {
        match require_mutation_session(&headers, &engine) {
            Ok(s) => s,
            Err(err) => return err.into_response(),
        }
    } else {
        match require_trading_operator_session(&headers, &engine) {
            Ok(s) => s,
            Err(err) => return err.into_response(),
        }
    };
    if engine.kline_trials.has_ledger(&instance_id) {
        let updated = match engine.kline_trials.set_pause_new_orders(&instance_id, req.pause_new_orders) {
            Ok(l) => l,
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
        };
        engine.publish_rcu_snapshot();
        let action_desc = if req.pause_new_orders {
            "已开启暂停新单（只平不开收敛）"
        } else {
            "已恢复接收收盘信号开仓"
        };
        engine.audit_store.record(
            sess.username,
            "instances",
            if req.pause_new_orders { "pause_kline_new_orders" } else { "resume_kline_new_orders" },
            format!("{} '{}'", action_desc, instance_id),
            engine.config_mgr.version(),
        );
        let mut resp = assemble_instance_detail_response(&engine, &instance_id)
            .unwrap_or_else(|| json!({ "ok": true }));
        resp["message"] = json!(format!("{}: {}", action_desc, updated.display_name()));
        return Json(resp).into_response();
    }
    let updated = match engine
        .rule_engine
        .set_instance_pause_new_orders(&instance_id, req.pause_new_orders)
    {
        Ok(Some(inst)) => inst,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "ok": false, "error": "Strategy instance not found" })),
            )
                .into_response();
        }
        Err(err) => {
            if let Some(conflict) =
                err.downcast_ref::<crate::persistence::CasVersionConflictError>()
            {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "ok": false,
                        "code": "CAS_VERSION_CONFLICT",
                        "expected_version": conflict.expected,
                        "actual_version": conflict.actual,
                        "error": conflict.to_string(),
                    })),
                )
                    .into_response();
            }
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response();
        }
    };
    let _ = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    let action_desc = if req.pause_new_orders {
        "已开启暂停新单（仅维护存量仓位与挂单）"
    } else {
        "已恢复接收新机会订单"
    };
    engine.audit_store.record(
        sess.username,
        "instances",
        if req.pause_new_orders {
            "pause_instance_new_orders"
        } else {
            "resume_instance_new_orders"
        },
        format!("{} '{}'", action_desc, instance_id),
        engine.config_mgr.version(),
    );
    let mut resp = assemble_instance_detail_response(&engine, &instance_id)
        .unwrap_or_else(|| json!({ "ok": true }));
    resp["message"] = json!(format!("{}: {}", action_desc, updated.name));
    Json(resp).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct CloseInstancePositionsPayload {
    pub exchange: Option<ExchangeId>,
    pub symbol: Option<String>,
    pub hedged_position_id: Option<Uuid>,
    #[serde(default)]
    pub also_stop_strategy: bool,
}

/// 平掉指定策略实例关联的单笔合约/期现仓位或一键全平（可选联动停止策略）。
pub async fn close_instance_positions(
    headers: HeaderMap,
    Path(instance_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<CloseInstancePositionsPayload>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if engine.kline_trials.has_ledger(&instance_id) {
        let (after_close, closed_count) = match engine
            .kline_trials
            .close_ledger_positions_scoped(&instance_id, req.symbol.as_deref())
            .await
        {
            Ok(res) => res,
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
        };
        let remaining_open = after_close.positions.len();
        let verified_flat = remaining_open == 0;
        let mut strategy_stopped = !after_close.enabled;
        if req.also_stop_strategy
            && verified_flat
            && engine
                .kline_trials
                .toggle_trial(&instance_id, false, false, false)
                .is_ok()
        {
            strategy_stopped = true;
        }
        let errors: Vec<String> = if verified_flat {
            Vec::new()
        } else {
            after_close
                .last_live_error
                .clone()
                .into_iter()
                .chain(std::iter::once(format!("仍有 {remaining_open} 笔未平仓头寸")))
                .collect()
        };
        engine.publish_rcu_snapshot();
        let report = json!({
            "delegated_to_worker": false,
            "verified_flat": verified_flat,
            "strategy_stopped": strategy_stopped,
            "remaining_open_positions": remaining_open,
            "remaining_open_orders": 0,
            "canceled_orders_count": 0,
            "total_closed": closed_count,
            "errors": errors,
        });
        engine.audit_store.record(
            sess.username,
            "positions",
            "close_kline_instance_positions",
            format!("Kline instance '{}' close positions (stop={}, verified_flat={}, closed={})", instance_id, req.also_stop_strategy, verified_flat, closed_count),
            engine.config_mgr.version(),
        );
        let mut resp = assemble_instance_detail_response(&engine, &instance_id)
            .unwrap_or_else(|| json!({ "ok": true }));
        resp["close_report"] = report;
        return Json(resp).into_response();
    }
    let Some(inst) = engine.rule_engine.get_instance(&instance_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "Strategy instance not found" })),
        )
            .into_response();
    };
    let reason = if req.also_stop_strategy {
        "策略止损停跑并平仓"
    } else if req.symbol.is_some() || req.hedged_position_id.is_some() {
        "策略详情手动单笔平仓"
    } else {
        "策略一键平仓"
    };
    let mut report = engine
        .close_strategy_positions(
            &inst,
            req.exchange,
            req.symbol.as_deref(),
            req.hedged_position_id,
            reason,
        )
        .await;
    let verified_flat = report["verified_flat"].as_bool().unwrap_or(false);
    if req.also_stop_strategy && verified_flat {
        if engine
            .rule_engine
            .set_instance_enabled(&instance_id, false)
            .is_some()
        {
            let _ = engine.reconcile_subscriptions();
            engine.fleet.notify_control_change();
            engine.publish_rcu_snapshot();
        }
        report["strategy_stopped"] = json!(true);
    } else {
        report["strategy_stopped"] = json!(!inst.enabled);
    }
    engine.audit_store.record(
        sess.username,
        "positions",
        "close_instance_positions",
        format!(
            "Instance '{}' close positions (stop={}, verified_flat={}, ex={:?}, sym={:?}): {}",
            instance_id, req.also_stop_strategy, verified_flat, req.exchange, req.symbol, report
        ),
        engine.config_mgr.version(),
    );
    let mut resp = assemble_instance_detail_response(&engine, &instance_id)
        .unwrap_or_else(|| json!({ "ok": true }));
    resp["close_report"] = report;
    Json(resp).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct SellInstanceSpotPayload {
    pub exchange: Option<ExchangeId>,
    pub asset: Option<String>,
    #[serde(default)]
    pub also_stop_strategy: bool,
}

/// 市价卖出指定策略实例关联的单币种或全部非稳定币现货持仓（可选联动停止策略）。
pub async fn sell_instance_spot(
    headers: HeaderMap,
    Path(instance_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<SellInstanceSpotPayload>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let Some(inst) = engine.rule_engine.get_instance(&instance_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "Strategy instance not found" })),
        )
            .into_response();
    };
    let mut report = engine
        .sell_strategy_spot_inventory(&inst, req.exchange, req.asset.as_deref())
        .await;
    let sell_verified = report
        .get("verified_flat")
        .and_then(|v| v.as_bool())
        .unwrap_or_else(|| report["errors"].as_array().is_none_or(Vec::is_empty));
    if req.also_stop_strategy && inst.enabled && sell_verified {
        if engine
            .rule_engine
            .set_instance_enabled(&instance_id, false)
            .is_some()
        {
            let _ = engine.reconcile_subscriptions();
            engine.fleet.notify_control_change();
            engine.publish_rcu_snapshot();
        }
        report["strategy_stopped"] = json!(true);
    }
    engine.audit_store.record(
        sess.username,
        "portfolio",
        "sell_instance_spot",
        format!(
            "Instance '{}' sell spot (stop={}, ex={:?}, asset={:?}): {}",
            instance_id, req.also_stop_strategy, req.exchange, req.asset, report
        ),
        engine.config_mgr.version(),
    );
    let mut resp = assemble_instance_detail_response(&engine, &instance_id)
        .unwrap_or_else(|| json!({ "ok": true }));
    resp["sell_report"] = report;
    Json(resp).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct AdminStrategyRecordsQuery {
    pub limit: Option<usize>,
}

/// 校验管理会话后返回有界缓存的全部策略明细快照（`limit <= 200`）。
pub async fn get_strategy_records(
    headers: HeaderMap,
    Query(q): Query<AdminStrategyRecordsQuery>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(engine.strategy_records_bounded(q.limit)).into_response()
}

/// 查询已同步的各交易所真实委托订单、成交明细与实时合约仓位完整快照。
pub async fn get_admin_exchange_ledger(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    let ledger = engine.exchange_ledger.snapshot(
        crate::execution::exchange_ledger::REST_LEDGER_ORDERS_CAP,
        crate::execution::exchange_ledger::REST_LEDGER_TRADES_CAP,
    );
    Json(json!({
        "ok": true,
        "exchange_ledger": ledger,
        "wallets": engine.portfolio.snapshot_wallets(&engine.store),
    }))
    .into_response()
}

/// 手动立即触发一次跨交易所真实钱包余额、委托订单、成交明细与合约仓位全量同步。
pub async fn sync_admin_exchange_ledger(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match resolve_request_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    engine.sync_live_exchange_balances().await;
    let ledger = engine.exchange_ledger.snapshot(
        crate::execution::exchange_ledger::REST_LEDGER_ORDERS_CAP,
        crate::execution::exchange_ledger::REST_LEDGER_TRADES_CAP,
    );
    engine.audit_store.record(
        sess.username,
        "accounts",
        "sync_exchange_ledger",
        format!(
            "Synced live exchange ledger (positions={}, open_orders={}, orders={}, trades={})",
            ledger.open_positions_count,
            ledger.open_orders_count,
            ledger.total_orders_count,
            ledger.total_trades_count
        ),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": true,
        "exchange_ledger": ledger,
        "wallets": engine.portfolio.snapshot_wallets(&engine.store),
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct InstantiatePresetPayload {
    pub custom_name: Option<String>,
    pub stage: Option<InstanceLifecycleStage>,
    pub allocated_capital_usd: Option<Decimal>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub symbols: Option<Vec<String>>,
    #[serde(default)]
    pub params: Option<serde_json::Value>,
}

pub async fn instantiate_preset(
    headers: HeaderMap,
    Path(template_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
    payload: Option<Json<InstantiatePresetPayload>>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let Some(tpl) = RuleAndInstanceEngine::preset_templates()
        .into_iter()
        .find(|t| t.template_id == template_id)
    else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "Preset template not found" })),
        )
            .into_response();
    };

    let opts = payload.map(|Json(p)| p);
    let ceiling = engine.risk_engine.master_ceiling();
    if let Some(req_cap) = opts.as_ref().and_then(|o| o.allocated_capital_usd) {
        if !sess.role.can_edit_risk_ceilings() && req_cap > ceiling.ceiling_max_exposure_usd {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({
                    "ok": false,
                    "error": format!(
                        "RBAC Risk Ceiling violation: allocated_capital_usd (${}) exceeds RiskOfficer ceiling (${})",
                        req_cap, ceiling.ceiling_max_exposure_usd
                    )
                })),
            )
                .into_response();
        }
    }
    let id = format!(
        "inst-{}-{}",
        tpl.template_id.replace("tpl-", ""),
        &Uuid::new_v4().to_string()[..4]
    );
    let resolved_stage = opts
        .as_ref()
        .and_then(|o| o.stage)
        .unwrap_or(tpl.default_stage);
    let mut resolved_notional = tpl.default_notional_usd.min(ceiling.ceiling_max_order_usd);
    if resolved_stage == InstanceLifecycleStage::CanaryLive {
        resolved_notional = resolved_notional.min(dec!(250));
    }
    let default_alloc = if resolved_stage == InstanceLifecycleStage::CanaryLive {
        dec!(2500).min(ceiling.ceiling_max_exposure_usd)
    } else {
        dec!(20000).min(ceiling.ceiling_max_exposure_usd)
    };
    let enabled_accounts: Vec<_> = engine
        .account_registry
        .list()
        .into_iter()
        .filter(|a| a.enabled && a.is_admitted_for_execution())
        .collect();
    let chosen_account_ids: Vec<String> = if !tpl.archetype.is_cross_exchange()
        && !tpl.archetype.is_multi_venue_mesh()
    {
        enabled_accounts
            .first()
            .map(|a| vec![a.account_id.clone()])
            .unwrap_or_default()
    } else {
        enabled_accounts.into_iter().map(|a| a.account_id).collect()
    };

    let inst = StrategyInstance {
        instance_id: id.clone(),
        name: opts
            .as_ref()
            .and_then(|o| o.custom_name.clone())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| tpl.title_en.clone()),
        archetype: tpl.archetype,
        stage: resolved_stage,
        enabled: opts.as_ref().and_then(|o| o.enabled).unwrap_or(true),
        allocated_capital_usd: opts
            .as_ref()
            .and_then(|o| o.allocated_capital_usd)
            .unwrap_or(default_alloc),
        symbols: opts
            .as_ref()
            .and_then(|o| o.symbols.clone())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| {
                if tpl.default_symbols.is_empty() {
                    vec![
                        "BTC/USDT".to_string(),
                        "ETH/USDT".to_string(),
                        "SOL/USDT".to_string(),
                    ]
                } else {
                    tpl.default_symbols.clone()
                }
            }),
        account_ids: chosen_account_ids,
        primary_account_id: None,
        target_account_ids: Vec::new(),
        depth_tier: tpl.recommended_depth,
        min_net_spread_bps: tpl.min_net_spread_bps,
        order_notional_usd: resolved_notional,
        maker_timeout_ms: 2000,
        twap_slice_usd: (tpl.default_notional_usd / dec!(2)).max(dec!(250)),
        max_breakeven_days: dec!(2.5),
        daily_fee_budget_usd: dec!(35),
        realized_pnl_usd: Decimal::ZERO,
        trades_count: 0,
        shadow_signals_count: 0,
        alpha_decay_50ms_survival_pct: dec!(90.0),
        params: opts
            .as_ref()
            .and_then(|o| o.params.clone())
            .unwrap_or(serde_json::Value::Null),
        ..Default::default()
    };

    let mut inst = inst;
    inst.normalize_account_roles(Some(&engine.account_registry));
    if matches!(
        inst.stage,
        InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
    ) {
        if let Err(role_err) = inst.validate_account_roles(&engine.account_registry) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": role_err })),
            )
                .into_response();
        }
    }

    let saved = {
        let _excl_guard = engine.lock_live_exclusivity();
        if let Err(excl_err) = engine.validate_live_instance_exclusivity(&inst) {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "ok": false, "error": excl_err.to_string() })),
            )
                .into_response();
        }
        match engine.rule_engine.upsert_instance_cas(inst, None) {
            Ok(s) => s,
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
        }
    };
    let _ = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    engine.audit_store.record(
        sess.username,
        "onboarding",
        "instantiate_preset",
        format!(
            "Instantiated preset '{}' -> '{}' ({:?})",
            template_id, saved.instance_id, saved.stage
        ),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": true,
        "instance": saved,
        "instances": engine.unified_instances(),
        "pool_conflicts": engine.fleet.strategy_pool_conflicts(&engine),
        "account_pool_usage": engine.fleet.account_pool_usage(&engine),
        "subscriptions": engine.sub_governor.snapshot(),
    }))
    .into_response()
}

#[derive(Debug, Default, serde::Deserialize)]
pub struct DeployObservationMatrixPayload {
    pub max_usdt_pairs: Option<usize>,
}

/// 查询 9 大套利算法的机会捕获数量、占比、平均净利（bps）与累计预期收益对比榜。
pub async fn get_algorithm_opportunity_stats(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "algorithm_stats": engine.algorithm_opportunity_stats(),
    }))
    .into_response()
}

/// 一键部署多算法全币池影子观测矩阵：自动从已同步目录开启高活跃多所共同交易对并部署 9 大非 VIP 算法的 `ShadowPaper` 零下单观测实例。
pub async fn deploy_observation_matrix(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    payload: Option<Json<DeployObservationMatrixPayload>>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let max_pairs = payload
        .and_then(|Json(p)| p.max_usdt_pairs)
        .unwrap_or(24)
        .clamp(8, 36);
    let report = match engine.rule_engine.deploy_observation_matrix(
        &engine.catalog,
        &engine.account_registry,
        max_pairs,
    ) {
        Ok(rep) => rep,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response();
        }
    };
    let (added_subs, removed_subs) = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    engine.audit_store.record(
        sess.username,
        "strategies",
        "deploy_observation_matrix",
        format!(
            "Deployed 12-algorithm (9 Arbitrage + 3 Quant) ShadowPaper observation matrix across {} USDT pairs + {} cross/stable pairs (subs +{} / -{})",
            report.usdt_symbols_activated.len(),
            report.cross_and_stable_symbols_activated.len(),
            added_subs.len(),
            removed_subs.len()
        ),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": true,
        "report": report,
        "rules": engine.rule_engine.list_rules(),
        "instances": engine.rule_engine.list_instances(),
        "subscriptions": engine.sub_governor.snapshot(),
    }))
    .into_response()
    .into_response()
}

/// 查询嵌入式列式 Parquet 量化特征库落盘状态、GBDT 自动训练门禁指标与规则量化到期验真统计。
pub async fn get_quant_feature_store(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "feature_store": engine.feature_store_status(),
        "data_lake": engine.data_lake.status_snapshot(chrono::Utc::now().timestamp_millis()),
    }))
    .into_response()
}

/// 为指定已归档 OSS 的 Parquet 分片或模型包签发 60 秒短效 V4 Pre-Signed HTTPS 下载直链。
pub async fn presign_lake_object_download(
    headers: HeaderMap,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let tok = params
        .get("ticket")
        .cloned()
        .or_else(|| extract_provided_token(&headers));
    if let Err(err) = crate::web::admin::resolve_token_session(tok.as_deref(), &engine) {
        return err.into_response();
    }
    let Some(target) = params.get("key").or_else(|| params.get("file_name")) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "Missing key or file_name query parameter" })),
        )
            .into_response();
    };
    let Some(object_key) = engine.data_lake.resolve_verified_object_key(target) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "Verified OSS object not found" })),
        )
            .into_response();
    };
    if !engine.data_lake.oss_client().is_enabled() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "ok": false, "error": "OSS client is disabled on control-plane" })),
        )
            .into_response();
    }
    match engine.data_lake.oss_client().presign_get_url(&object_key, 60).await {
        Ok(url) => Json(json!({
            "ok": true,
            "object_key": object_key,
            "url": url,
            "expires_in_secs": 60,
        }))
        .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// 手动立即触发一轮服务端 GBDT 模型训练与 15m 隔离带样本外门禁校验（优先派发至在线专职 `arb-data-node`）。
pub async fn trigger_quant_auto_train(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let operator = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let online_data_nodes = engine.data_lake.request_manual_retrain(now_ms);
    if online_data_nodes > 0 {
        engine.audit_store.record(
            operator.username,
            "strategies",
            "trigger_quant_auto_train",
            format!(
                "Dispatched GBDT auto-train & OOS gate validation to {} online arb-data-node(s)",
                online_data_nodes
            ),
            engine.config_mgr.version(),
        );
        return Json(json!({
            "ok": true,
            "dispatched_to_data_nodes": online_data_nodes,
            "message": format!("已向 {} 台专职采集节点 (arb-data-node) 下发重训指令，通过门禁后将自动归档 OSS 并广播全集群 Worker", online_data_nodes),
            "feature_store": engine.feature_store_status(),
            "data_lake": engine.data_lake.status_snapshot(now_ms),
        }))
        .into_response();
    }

    let collector = engine.feature_collector.clone();
    let now_ms = chrono::Utc::now().timestamp_millis();
    match tokio::task::spawn_blocking(move || collector.trigger_manual_retrain(now_ms)).await {
        Ok(Ok(ml_status)) => {
            engine.audit_store.record(
                operator.username,
                "strategies",
                "trigger_quant_auto_train",
                format!("Manual GBDT training completed: {}", ml_status.gate_summary),
                engine.config_mgr.version(),
            );
            Json(json!({
                "ok": true,
                "dispatched_to_workers": 0,
                "ml_auto_train": ml_status,
                "feature_store": engine.feature_store_status(),
            }))
            .into_response()
        }
        Ok(Err(err)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ParquetDownloadTicketQuery {
    #[serde(default)]
    pub ticket: Option<String>,
}

/// 下载指定按日归档的 Snappy 列式 Apache Parquet 量化特征样本文件（支持一次性短效 `?ticket=` 跨域下载鉴权）。
pub async fn download_quant_parquet_file(
    headers: HeaderMap,
    Path(file_name): Path<String>,
    Query(q): Query<ParquetDownloadTicketQuery>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let tok = q.ticket.or_else(|| extract_provided_token(&headers));
    if let Err(err) = crate::web::admin::resolve_token_session(tok.as_deref(), &engine) {
        return err.into_response();
    }
    if !crate::quant::feature_store::is_safe_parquet_filename(&file_name)
        || file_name.contains('/')
        || file_name.contains('\\')
        || file_name.contains("..")
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "Invalid Parquet filename" })),
        )
            .into_response();
    }
    // 若该特征分片已完成 OSS 归档且管控面启用了 OSS，优先返回 60s 预签名直链 302 重定向。
    if engine.data_lake.oss_client().is_enabled() {
        if let Some(object_key) = engine.data_lake.resolve_verified_object_key(&file_name) {
            if let Ok(url) = engine.data_lake.oss_client().presign_get_url(&object_key, 60).await {
                return (
                    StatusCode::FOUND,
                    [(axum::http::header::LOCATION, url)],
                    Vec::<u8>::new(),
                )
                    .into_response();
            }
        }
    }
    // 严格限定仅从管控面自身配置的 canonical 数据目录异步读取，绝不信任远端上报的 `storage_dir` 路径
    let base_dir = engine.feature_collector.storage_dir().to_path_buf();
    let Ok(canon_base) = tokio::fs::canonicalize(&base_dir).await else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "Parquet storage directory not initialized on control-plane" })),
        )
            .into_response();
    };
    let candidate = canon_base.join(&file_name);
    if let Ok(canon_file) = tokio::fs::canonicalize(&candidate).await {
        if canon_file.parent() == Some(canon_base.as_path()) {
            if let Ok(bytes) = tokio::fs::read(&canon_file).await {
                let disp = format!("attachment; filename=\"{}\"", file_name);
                return (
                    StatusCode::OK,
                    [
                        (
                            axum::http::header::CONTENT_TYPE,
                            "application/octet-stream".to_string(),
                        ),
                        (axum::http::header::CONTENT_DISPOSITION, disp),
                    ],
                    bytes,
                )
                    .into_response();
            }
        }
    }
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "ok": false, "error": "Parquet file not found on host" })),
    )
        .into_response()
}

/// T4: 查询已持久化核准模型清单与 T2 经验成本表注册表快照（只读）。
pub async fn get_validation_store_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    let vs = engine.rule_engine.validation_store_snapshot();
    Json(json!({
        "ok": true,
        "models": vs.list_models(),
        "cost_tables": vs.list_cost_tables(),
        "reports": vs.list_reports(),
    }))
    .into_response()
}

/// P0-4/T3/T4: RBAC 审计触发服务端在受控原始 L2 数据集上执行多折 Purged OOS 验证并签封不可伪造报告
/// （已彻底删除外部提交自填数字 JSON 报告接口）。
pub async fn execute_validation_run_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<crate::rules::ExecuteValidationRunRequest>,
) -> impl IntoResponse {
    let operator = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let rule_engine = engine.rule_engine.clone();
    let run_res = tokio::task::spawn_blocking(move || {
        rule_engine.execute_and_seal_validation_run(req, now_ms)
    })
    .await
    .map_err(|e| anyhow::anyhow!("validation run task failed: {}", e))
    .and_then(|r| r);
    match run_res {
        Ok(saved) => {
            engine.audit_store.record(
                operator.username,
                "validation_store",
                "execute_validation_run",
                format!(
                    "Executed & sealed RawL2 validation run {} (run_id={}, sha={}, algo={:?}, trades={}, bins={})",
                    saved.report_id,
                    saved.provenance.server_run_id,
                    saved.report_sha256,
                    saved.algorithm,
                    saved.oos_total_trades,
                    saved.calibration_bins.len()
                ),
                engine.config_mgr.version(),
            );
            Json(json!({ "ok": true, "report": saved })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct HarvestCostModelPayload {
    pub version: String,
    pub valid_until_ms: i64,
}

/// T2/T4: 从控制面已持久化真实成交记录采集并登记经验成本表。
pub async fn harvest_cost_model_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<HarvestCostModelPayload>,
) -> impl IntoResponse {
    let operator = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let engine_bg = engine.clone();
    let version = req.version;
    let valid_until_ms = req.valid_until_ms;
    let joined = tokio::task::spawn_blocking(move || {
        let executions = engine_bg
            .db
            .load_all_executions_unbounded()
            .unwrap_or_else(|_| engine_bg.dashboard_snapshot().recent_executions);
        let exec_count = executions.len();
        engine_bg
            .rule_engine
            .harvest_cost_table_from_executions(version, valid_until_ms, &executions, now_ms)
            .map(|saved| (saved, exec_count))
    })
    .await;
    match joined {
        Ok(Ok((saved, exec_count))) => {
            engine.audit_store.record(
                operator.username,
                "validation_store",
                "harvest_cost_model",
                format!(
                    "Harvested EmpiricalCostTable version={} from {} executions (buckets={})",
                    saved.version,
                    exec_count,
                    saved.buckets.len()
                ),
                engine.config_mgr.version(),
            );
            engine.fleet.notify_control_change();
            Json(json!({ "ok": true, "cost_table": saved })).into_response()
        }
        Ok(Err(err)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
        Err(join_err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("harvest worker panicked: {join_err}") })),
        )
            .into_response(),
    }
}

/// 方案 A：RBAC 审计触发服务端从受控原始多档 L2 数据集 + VIP0 公开费率下限自动计算并签封冷启动保守先验成本表（仅限小额 CanaryLive）。
pub async fn bootstrap_public_prior_cost_model_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<crate::rules::BootstrapPublicPriorCostRequest>,
) -> impl IntoResponse {
    let operator = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let rule_engine = engine.rule_engine.clone();
    let sys_cfg = engine.config_mgr.get();
    let res = tokio::task::spawn_blocking(move || {
        rule_engine.bootstrap_public_prior_cost_table(req, &sys_cfg, now_ms)
    })
    .await
    .map_err(|e| anyhow::anyhow!("bootstrap public prior task failed: {}", e))
    .and_then(|r| r);
    match res {
        Ok(saved) => {
            engine.audit_store.record(
                operator.username,
                "validation_store",
                "bootstrap_public_prior_cost_model",
                format!(
                    "Bootstrapped ConservativePublicPrior EmpiricalCostTable version={} (buckets={}, valid_until_ms={})",
                    saved.version,
                    saved.buckets.len(),
                    saved.valid_until_ms
                ),
                engine.config_mgr.version(),
            );
            engine.fleet.notify_control_change();
            Json(json!({ "ok": true, "cost_table": saved })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// T4: RBAC 审计登记已通过样本外滚动 WFO 审计的 `RawL2` 模型记录。
pub async fn register_validation_model_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(rec): Json<arb_types::ApprovedModelRecord>,
) -> impl IntoResponse {
    let operator = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    match engine.rule_engine.register_validation_model(rec, now_ms) {
        Ok(saved) => {
            engine.audit_store.record(
                operator.username,
                "validation_store",
                "register_validation_model",
                format!(
                    "Registered model {} (hash={}, algo={:?}, cost={})",
                    saved.model_id, saved.model_hash, saved.algorithm, saved.cost_model_version
                ),
                engine.config_mgr.version(),
            );
            engine.fleet.notify_control_change();
            Json(json!({ "ok": true, "model": saved })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// T4: RBAC 审计撤销指定模型哈希，并立即冻结所有绑定该模型的实盘/灰度实例新开仓。
pub async fn revoke_validation_model_api(
    headers: HeaderMap,
    Path(model_hash): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let operator = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match engine.rule_engine.revoke_validation_model(&model_hash) {
        Ok(frozen_instances) => {
            engine.audit_store.record(
                operator.username,
                "validation_store",
                "revoke_validation_model",
                format!(
                    "Revoked model_hash={} and froze {} bound instance(s): {:?}",
                    model_hash,
                    frozen_instances.len(),
                    frozen_instances
                ),
                engine.config_mgr.version(),
            );
            engine.fleet.notify_control_change();
            Json(json!({
                "ok": true,
                "model_hash": model_hash,
                "frozen_instances": frozen_instances,
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct BindCalibrationPayload {
    pub model_hash: String,
    pub cost_model_version: String,
}

/// T4: RBAC 审计将已核准 `RawL2` 模型与经验成本表绑定到策略实例。
pub async fn bind_instance_calibration_api(
    headers: HeaderMap,
    Path(instance_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
    Json(payload): Json<BindCalibrationPayload>,
) -> impl IntoResponse {
    let operator = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    match engine.rule_engine.bind_instance_calibration(
        &instance_id,
        &payload.model_hash,
        &payload.cost_model_version,
        now_ms,
    ) {
        Ok(inst) => {
            engine.audit_store.record(
                operator.username,
                "validation_store",
                "bind_instance_calibration",
                format!(
                    "Bound instance {} -> model_hash={}, cost_version={}, report={:?}",
                    inst.instance_id,
                    payload.model_hash,
                    payload.cost_model_version,
                    inst.validation_report_id
                ),
                engine.config_mgr.version(),
            );
            engine.fleet.notify_control_change();
            Json(json!({ "ok": true, "instance": inst })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

