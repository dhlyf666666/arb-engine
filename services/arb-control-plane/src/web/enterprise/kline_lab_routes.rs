//! 36 家族研究初筛实验室与前向模拟试跑管理端 HTTP 路由（历史 `live` 账本仅保留只读查询，实盘部署路由已物理移除）。

use super::*;
use arb_strategy::screening_lab::{KlineStrategyCandidate, ScreeningRunConfig};

#[derive(Debug, Deserialize)]
pub struct RunKlineScreeningRequest {
    #[serde(default = "default_screening_venue")]
    pub venue: ExchangeId,
    #[serde(default = "default_lookback_days")]
    pub lookback_days: u32,
    #[serde(default)]
    pub config: ScreeningRunConfig,
}

fn default_screening_venue() -> ExchangeId {
    ExchangeId::Binance
}

fn default_lookback_days() -> u32 {
    190
}

#[derive(Debug, Deserialize)]
pub struct PromoteKlineCandidateRequest {
    pub candidate: KlineStrategyCandidate,
    #[serde(default = "default_promoted_tier")]
    pub gate_tier: String,
}

fn default_promoted_tier() -> String {
    "promoted".to_string()
}

#[derive(Debug, Deserialize)]
pub struct ToggleKlineTrialRequest {
    pub enabled: bool,
    #[serde(default)]
    pub reset_circuit_breaker: bool,
    #[serde(default)]
    pub clear_ambiguous_quarantine: bool,
}

/// 返回全部模拟试跑账本、历史只读 `live` 归档账本及最近一次 36 家族研究初筛报告。
pub async fn get_kline_lab_overview(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "summary": engine.kline_trials.portfolio_summary(),
        "trials": engine.kline_trials.list_ledgers(),
        "live_summary": engine.kline_trials.live_portfolio_summary(),
        "live_ledgers": engine.kline_trials.list_live_ledgers(),
        "latest_report": engine.kline_trials.latest_report(),
        "auto_schedule": engine.kline_trials.screening_schedule_status(),
    }))
    .into_response()
}

/// 触发一次完整的 36 家族研究初筛回测并写入 `arb_v7_kline_lab_runs`。
pub async fn run_kline_screening_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<RunKlineScreeningRequest>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match engine
        .kline_trials
        .run_screening_lab(req.venue, req.lookback_days, req.config)
        .await
    {
        Ok(report) => {
            engine.audit_store.record(
                sess.username,
                "kline_lab",
                "run_screening",
                format!(
                    "Completed 36-family 6-gate screening ({:?}, {}d): {} candidates, {} passed all 6",
                    report.venue,
                    report.lookback_days,
                    report.total_candidates,
                    report.funnel_counts[6]
                ),
                engine.config_mgr.version(),
            );
            Json(json!({
                "ok": true,
                "report": report,
                "auto_schedule": engine.kline_trials.screening_schedule_status(),
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// 幂等补齐全部 24 组已验证策略并立即执行一次 Binance `1h`/`4h` K 线与资金费率同步。
pub async fn seed_and_sync_kline_trials_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let seeded = engine.kline_trials.ensure_verified_24_seeded();
    match engine.kline_trials.sync_binance_once().await {
        Ok(summary) => {
            engine.publish_rcu_snapshot();
            engine.audit_store.record(
                sess.username,
                "kline_lab",
                "sync_trials",
                format!("Synced Binance kline trials (newly_seeded={seeded}, total={})", summary.total_strategies),
                engine.config_mgr.version(),
            );
            Json(json!({
                "ok": true,
                "seeded": seeded,
                "summary": summary,
                "trials": engine.kline_trials.list_ledgers(),
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "seeded": seeded, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// 将排行榜中的任意候选策略晋升为新的 100 USDT Binance 模拟盘前向试跑账本。
pub async fn promote_kline_candidate_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<PromoteKlineCandidateRequest>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match engine.kline_trials.promote_candidate(req.candidate, &req.gate_tier) {
        Ok(ledger) => {
            engine.publish_rcu_snapshot();
            engine.audit_store.record(
                sess.username,
                "kline_lab",
                "promote_trial",
                format!("Promoted strategy '{}' to Binance 100U paper trial", ledger.strategy_id),
                engine.config_mgr.version(),
            );
            Json(json!({ "ok": true, "trial": ledger })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// 暂停/恢复指定模拟试跑或实盘账本（支持显式重置回撤熔断锁与未知单隔离态）。
pub async fn toggle_kline_trial_api(
    headers: HeaderMap,
    Path(strategy_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<ToggleKlineTrialRequest>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match engine.kline_trials.toggle_trial(
        &strategy_id,
        req.enabled,
        req.reset_circuit_breaker,
        req.clear_ambiguous_quarantine,
    ) {
        Ok(ledger) => {
            engine.publish_rcu_snapshot();
            engine.audit_store.record(
                sess.username,
                "kline_lab",
                "toggle_trial",
                format!(
                    "Updated kline ledger '{}' (enabled={}, reset_cb={}, clear_q={})",
                    ledger.strategy_id,
                    ledger.enabled,
                    req.reset_circuit_breaker,
                    req.clear_ambiguous_quarantine
                ),
                engine.config_mgr.version(),
            );
            Json(json!({ "ok": true, "trial": ledger })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// 手动平掉指定模拟试跑策略虚拟持仓；历史 `Live` 账本已禁止旁路平仓并返回 `409 Conflict`。
pub async fn close_kline_trial_api(
    headers: HeaderMap,
    Path(strategy_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if let Some(existing) = engine.kline_trials.get_ledger(&strategy_id) {
        if existing.execution_mode == arb_strategy::screening_lab::KlineExecutionMode::Live {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "ok": false,
                    "error": "历史 K 线实盘账本已禁用旁路下单，请通过交易所或主 OMS 权威核验平仓",
                })),
            )
                .into_response();
        }
    }
    match engine.kline_trials.close_ledger_positions(&strategy_id).await {
        Ok(ledger) => {
            engine.publish_rcu_snapshot();
            engine.audit_store.record(
                sess.username,
                "kline_lab",
                "close_trial",
                format!("Manually closed open positions for '{}'", ledger.strategy_id),
                engine.config_mgr.version(),
            );
            Json(json!({ "ok": true, "trial": ledger })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// K 线策略符合主 OMS 风控规范升级至实盘（`CanaryLive` / `ProductionLive`）请求参数。
#[derive(Debug, Deserialize)]
pub struct PromoteKlineToOmsLiveRequest {
    pub source_strategy_id: String,
    pub account_id: String,
    pub stage: InstanceLifecycleStage,
    pub allocated_capital_usd: Decimal,
    pub order_notional_usd: Decimal,
    #[serde(default)]
    pub max_loss_usd: Option<Decimal>,
    #[serde(default = "default_kline_live_leverage")]
    pub target_leverage: Decimal,
    #[serde(default = "default_keep_paper_running")]
    pub keep_paper_running: bool,
    /// 可选显式指定的已注册有效经验成本表版本；未指定时自动绑定当前通过完整性与溯源校验的活跃成本表，若无有效成本表则 Fail-Closed 拒绝晋级。
    #[serde(default)]
    pub approved_cost_model_version: Option<String>,
}

fn default_kline_live_leverage() -> Decimal {
    Decimal::ONE
}

fn default_keep_paper_running() -> bool {
    true
}

/// K 线实盘 OMS 实例安全降级为模拟盘请求参数。
#[derive(Debug, Deserialize)]
pub struct DemoteKlineToPaperRequest {
    pub instance_id: String,
    #[serde(default = "default_unwind_on_demote")]
    pub unwind_open_positions: bool,
}

fn default_unwind_on_demote() -> bool {
    true
}

const KLINE_SEAL_TTL_MS: i64 = 14 * 86_400_000;

/// 将符合 OOS 筛选与风控门禁的 K 线策略安全升级为主 OMS 实盘实例（`oms-kline-<source_id>`），
/// 由 `arb-worker` 经 `RiskEngine`、`ExecutionCrashWal`、`DirectionalLivePosition` 与 `arb-reconciler` 托管执行。
pub async fn promote_kline_to_oms_live_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<PromoteKlineToOmsLiveRequest>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !matches!(
        req.stage,
        InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
    ) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "目标实盘阶段必须为 canary_live 或 production_live" })),
        )
            .into_response();
    }
    let Some(paper_ledger) = engine.kline_trials.get_ledger(&req.source_strategy_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": format!("未找到 K 线模拟试跑策略 '{}'", req.source_strategy_id) })),
        )
            .into_response();
    };
    if paper_ledger.execution_mode != arb_strategy::screening_lab::KlineExecutionMode::Paper {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "历史旧 K 线归档账本不支持直接升级，请从模拟试跑策略升级" })),
        )
            .into_response();
    }
    let cand = &paper_ledger.candidate;
    if cand.symbols.len() != 1
        || matches!(
            cand.family,
            arb_strategy::screening_lab::LabStrategyFamily::CrossSectionalPair
                | arb_strategy::screening_lab::LabStrategyFamily::MultiAssetRotation
        )
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "仅支持单币种永续合约 K 线策略升级实盘（多币种配对/轮动暂限模拟试跑）" })),
        )
            .into_response();
    }
    let symbol = cand.symbols[0].clone();
    let venue = paper_ledger.venue;
    let Some(acc) = engine.account_registry.get(&req.account_id) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": format!("未找到交易所账户 '{}'", req.account_id) })),
        )
            .into_response();
    };
    if acc.exchange != venue || !acc.enabled || !acc.is_admitted_for_execution() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "目标账户必须与策略交易所一致、已启用且已通过在线密钥鉴权"
            })),
        )
            .into_response();
    }
    if acc.environment == crate::accounts::AccountEnvironment::LocalPaper {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "实盘升级禁止绑定 local_paper 本地模拟账户" })),
        )
            .into_response();
    }
    if engine.account_registry.decrypt_credentials(&req.account_id).is_err() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "目标账户凭据无法解密或未配置 API Key" })),
        )
            .into_response();
    }
    let risk_snap = engine.risk_engine.status_snapshot_with_store(Some(&engine.store));
    if risk_snap.circuit_breaker_active || risk_snap.isolated_venues.contains(&venue) {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "ok": false, "error": "全局紧急熔断生效中或目标交易所处于隔离状态，拒绝升级实盘" })),
        )
            .into_response();
    }
    let cap_usd = req.allocated_capital_usd.round_dp(2);
    let mut order_usd = req.order_notional_usd.round_dp(2);
    if cap_usd < dec!(10) || order_usd < dec!(10) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "实盘分配本金与单笔金额均不得低于 10 USDT" })),
        )
            .into_response();
    }
    if req.stage == InstanceLifecycleStage::CanaryLive {
        order_usd = order_usd.min(dec!(250));
    }
    if order_usd > cap_usd {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "单笔基准金额不得超过策略分配本金" })),
        )
            .into_response();
    }
    let target_lev = req.target_leverage.clamp(Decimal::ONE, dec!(3));
    if !sess.role.can_edit_risk_ceilings() {
        let ceiling = engine.risk_engine.master_ceiling();
        if order_usd > ceiling.ceiling_max_order_usd || cap_usd > ceiling.ceiling_max_exposure_usd {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "超出当前 RBAC 角色允许的风控本金或单笔金额上限" })),
            )
                .into_response();
        }
    }

    // 若权威筛选报告中存在该策略则沿用其指标，否则直接由模拟试跑账本派生（不再强制要求 6 关全过或最小成交笔数）。
    let latest_report = engine.kline_trials.latest_report();
    let (run_id, gates_passed, passed_all_six, oos_ret, oos_dd, oos_sharpe, oos_trades) =
        if let Some(res) = latest_report.as_ref().and_then(|r| {
            r.leaderboard
                .iter()
                .find(|item| item.candidate.strategy_id == cand.strategy_id)
        }) {
            (
                latest_report
                    .as_ref()
                    .map(|r| r.run_id.clone())
                    .unwrap_or_default(),
                res.gates_passed,
                res.passed_all_six,
                res.oos_return_pct,
                res.oos_max_drawdown_pct,
                res.oos_sharpe,
                res.oos_trades as u32,
            )
        } else {
            let tier_gates = match paper_ledger.gate_tier.as_str() {
                "passed_6_gates" | "preliminary_tier_a" => 6u8,
                "passed_5_gates" | "preliminary_tier_b" => 5u8,
                _ => 0u8,
            };
            let derived_ret = if paper_ledger.initial_capital_usd > Decimal::ZERO {
                ((paper_ledger.equity_usd - paper_ledger.initial_capital_usd)
                    / paper_ledger.initial_capital_usd
                    * dec!(100))
                .round_dp(4)
            } else {
                Decimal::ZERO
            };
            (
                format!("paper-ledger:{}", paper_ledger.strategy_id),
                tier_gates,
                tier_gates >= 6,
                derived_ret,
                paper_ledger.current_drawdown_pct,
                Decimal::ZERO,
                u32::try_from(paper_ledger.trades_count).unwrap_or(u32::MAX),
            )
        };

    let live_instance_id = format!("{}{}", arb_types::KLINE_OMS_INSTANCE_PREFIX, cand.strategy_id);
    let existing_oms = engine.rule_engine.get_instance(&live_instance_id);
    if req.stage == InstanceLifecycleStage::ProductionLive {
        let canary_ok = existing_oms.as_ref().is_some_and(|ex| {
            ex.stage == InstanceLifecycleStage::CanaryLive
                && ex.trades_count >= 1
                && !ex.loss_guard_tripped
                && ex.pause_new_orders_cause != Some(crate::rules::PauseNewOrdersCause::ReconciliationDriftFreeze)
        });
        if !canary_ok {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": "禁止跳过金丝雀直接升正式实盘：需先在 CanaryLive 至少完成 1 笔真实闭环成交且无熔断/对账异常" })),
            )
                .into_response();
        }
    }

    // 检查交易所真实账本中同账户同币对是否存在未归属野生实仓；若已由活跃实盘主 OMS 永续实例合法托管，则允许同杠杆共享抢占绑定。
    let has_active_managed_owner = engine.rule_engine.list_instances().into_iter().any(|other| {
        other.instance_id != live_instance_id
            && other.enabled
            && other.archetype.uses_perp()
            && matches!(
                other.stage,
                InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
            )
            && other.account_ids.iter().any(|a| a == &req.account_id)
            && other.symbols.iter().any(|s| s.eq_ignore_ascii_case(&symbol))
    });
    let ledger_snap = engine.exchange_ledger.snapshot(50, 50);
    let has_foreign_pos = !has_active_managed_owner
        && ledger_snap.positions.iter().any(|p| {
            p.exchange == venue
                && p.account_id == req.account_id
                && p.instrument == InstrumentType::Perp
                && p.symbol.eq_ignore_ascii_case(&symbol)
                && p.quantity.abs() > Decimal::ZERO
                && existing_oms.as_ref().is_none_or(|ex| ex.stage == InstanceLifecycleStage::ShadowPaper)
        });
    if has_foreign_pos {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "ok": false, "error": format!("账户 '{}' 在 {} 仍存在未归属永续实仓，请先核对或平仓后再升级", req.account_id, symbol) })),
        )
            .into_response();
    }

    let now_ms = chrono::Utc::now().timestamp_millis();
    // 强制要求并绑定已在 ValidationStore 校验有效的非空 approved_cost_model_version（无有效成本表则 422 Fail-Closed 拒绝晋级）。
    let vs_snap = engine.rule_engine.validation_store_snapshot();
    let is_cost_table_eligible = |tbl: &arb_types::EmpiricalCostTable| -> bool {
        if tbl.revoked
            || tbl.validate_integrity(now_ms).is_err()
            || engine.rule_engine.verify_cost_table_provenance_seal(tbl).is_err()
        {
            return false;
        }
        if tbl.origin() == arb_types::CostTableOrigin::ConservativePublicPrior
            && (req.stage == InstanceLifecycleStage::ProductionLive
                || order_usd > arb_types::MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD)
        {
            return false;
        }
        true
    };
    let resolved_cost_version = match req
        .approved_cost_model_version
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(explicit_ver) => match vs_snap.get_cost_table(explicit_ver) {
            Some(tbl) if is_cost_table_eligible(tbl) => tbl.version.clone(),
            Some(_) => {
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(json!({
                        "ok": false,
                        "error": format!(
                            "指定的经验成本表版本 '{}' 已过期、已撤销、溯源验签失败或超出公开先验金丝雀额度限制（Fail-Closed）",
                            explicit_ver
                        )
                    })),
                )
                    .into_response();
            }
            None => {
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(json!({
                        "ok": false,
                        "error": format!(
                            "指定的经验成本表版本 '{}' 未在 ValidationStore 中登记（Fail-Closed）",
                            explicit_ver
                        )
                    })),
                )
                    .into_response();
            }
        },
        None => {
            let mut active_tables: Vec<arb_types::EmpiricalCostTable> = vs_snap
                .list_cost_tables()
                .into_iter()
                .filter(is_cost_table_eligible)
                .collect();
            active_tables.sort_by(|a, b| {
                let rank = |o: arb_types::CostTableOrigin| match o {
                    arb_types::CostTableOrigin::LiveExecutionHarvest => 0u8,
                    arb_types::CostTableOrigin::ConservativePublicPrior => 1u8,
                };
                rank(a.origin())
                    .cmp(&rank(b.origin()))
                    .then_with(|| b.valid_until_ms.cmp(&a.valid_until_ms))
                    .then_with(|| b.version.cmp(&a.version))
            });
            match active_tables.into_iter().next() {
                Some(tbl) => tbl.version,
                None => {
                    // 金丝雀小额实盘阶段尝试从数据湖已封口 RawL2 orderbook_l2 Parquet 分片自动计算并签封保守先验成本表。
                    let bootstrapped = if req.stage == InstanceLifecycleStage::CanaryLive {
                        let re = engine.rule_engine.clone();
                        let sys_cfg = engine.config_mgr.get();
                        tokio::task::spawn_blocking(move || {
                            re.bootstrap_public_prior_from_sealed_orderbook_l2_lake(&sys_cfg, now_ms)
                        })
                        .await
                        .ok()
                        .and_then(|r| r.ok())
                    } else {
                        None
                    };
                    match bootstrapped {
                        Some(tbl) if is_cost_table_eligible(&tbl) => tbl.version,
                        _ => {
                            return (
                                StatusCode::UNPROCESSABLE_ENTITY,
                                Json(json!({
                                    "ok": false,
                                    "error": "ValidationStore 中无通过完整性与溯源校验的活跃经验成本表，Fail-Closed 拒绝 K 线策略晋级实盘"
                                })),
                            )
                                .into_response();
                        }
                    }
                }
            }
        }
    };

    let candidate_json = match serde_json::to_string(cand) {
        Ok(s) => s,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": e.to_string() })),
            )
                .into_response();
        }
    };
    let raw_seal = arb_types::KlineLiveAdmissionSeal {
        source_strategy_id: cand.strategy_id.clone(),
        family_key: cand.family.as_key().to_string(),
        timeframe: cand.timeframe.as_str().to_string(),
        venue,
        symbol: symbol.clone(),
        candidate_json,
        kline_code_sha256: arb_strategy::screening_lab::kline_screening_code_fingerprint(),
        kline_params_sha256: cand.compute_params_sha256(),
        screening_run_id: run_id,
        gates_passed,
        passed_all_six,
        oos_net_return_pct: oos_ret.round_dp(4),
        oos_max_drawdown_pct: oos_dd.round_dp(4),
        oos_sharpe: oos_sharpe.round_dp(4),
        oos_trades,
        max_notional_usd: order_usd,
        anchor_bar_close_ms: now_ms,
        sealed_at_ms: now_ms,
        valid_until_ms: now_ms + KLINE_SEAL_TTL_MS,
        server_seal_hmac: String::new(),
    };
    let signed_seal = match engine.rule_engine.sign_kline_live_admission_seal(&live_instance_id, raw_seal) {
        Ok(s) => s,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response();
        }
    };

    let max_loss = req
        .max_loss_usd
        .filter(|v| *v > Decimal::ZERO)
        .unwrap_or_else(|| (cap_usd * dec!(0.15)).round_dp(2));
    let mut inst = existing_oms.unwrap_or_else(|| crate::rules::StrategyInstance {
        instance_id: live_instance_id.clone(),
        name: format!("{} [实盘]", cand.title_zh),
        archetype: crate::kline_lab::map_family_to_archetype(cand.family),
        depth_tier: crate::subscription::DepthTier::Bbo,
        min_net_spread_bps: Decimal::ZERO,
        loss_protection_action: crate::rules::LossProtectionAction::StopAndUnwind,
        ..crate::rules::StrategyInstance::default()
    });
    inst.name = format!("{} [实盘]", cand.title_zh);
    inst.stage = req.stage;
    inst.enabled = true;
    inst.pause_new_orders = false;
    inst.pause_new_orders_cause = None;
    inst.loss_guard_tripped = false;
    inst.loss_guard_reason = None;
    inst.loss_guard_tripped_at_ms = None;
    inst.allocated_capital_usd = cap_usd;
    inst.order_notional_usd = order_usd;
    inst.max_loss_usd = max_loss;
    inst.target_leverage = target_lev;
    inst.symbols = vec![symbol.clone()];
    inst.account_ids = vec![req.account_id.clone()];
    inst.primary_account_id = Some(req.account_id.clone());
    inst.target_account_ids = Vec::new();
    inst.activated_at_ms = now_ms;
    inst.approved_cost_model_version = Some(resolved_cost_version);
    inst.kline_live_seal = Some(signed_seal);
    inst.kline_profile = None;
    inst.normalize_account_roles(Some(&engine.account_registry));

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
            Ok(saved) => saved,
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
        }
    };
    if !req.keep_paper_running {
        let _ = engine.kline_trials.toggle_trial(&cand.strategy_id, false, false, false);
    }
    engine.sync_registry_credentials_to_vault();
    let _ = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    engine.audit_store.record(
        sess.username,
        "kline_lab",
        "promote_to_oms_live",
        format!(
            "Promoted '{}' -> OMS live '{}' (stage={:?}, account={}, sym={}, cap={}, order={}, max_loss={})",
            cand.strategy_id, saved.instance_id, saved.stage, req.account_id, symbol, cap_usd, order_usd, max_loss
        ),
        engine.config_mgr.version(),
    );
    let alerts_cfg = engine.config_mgr.get().alerts;
    if alerts_cfg.enabled && alerts_cfg.notify_on_kline_trial {
        engine.alert_mgr.emit(
            crate::alerts::AlertSeverity::Info,
            "kline_live",
            format!("K线策略已升级实盘：{}", saved.instance_id),
            format!(
                "来源={} · 阶段={:?} · 账户={} · 标的={} · 本金=${} · 单笔=${} · 止损=${}",
                cand.strategy_id, saved.stage, req.account_id, symbol, cap_usd, order_usd, max_loss
            ),
        );
    }
    Json(json!({
        "ok": true,
        "instance": saved,
        "instances": engine.unified_instances(),
    }))
    .into_response()
}

/// 将主 OMS K 线实盘实例安全降级回模拟盘：先锁定只平不开，再委派 `arb-worker` 执行 `reduceOnly` 平仓确认空仓；
/// 若未确认空仓（`verified_flat != true`），严格 Fail-Closed 返回 `409 Conflict` 并保持只平不开护盾。
pub async fn demote_kline_to_paper_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<DemoteKlineToPaperRequest>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let Some(mut inst) = engine.rule_engine.get_instance(&req.instance_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": format!("未找到策略实例 '{}'", req.instance_id) })),
        )
            .into_response();
    };
    let Some(seal) = inst.kline_live_seal.clone() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "目标实例不是由 K 线策略升级的主 OMS 实盘实例" })),
        )
            .into_response();
    };

    // 1. 先立即冻结新开仓，防止边平边开（由 upsert_instance_cas 统一推进 CAS 版本号并向 HTTP 传播持久层错误）。
    let pause_expected_ver = inst.version.max(1);
    inst.pause_new_orders = true;
    inst.pause_new_orders_cause = Some(crate::rules::PauseNewOrdersCause::ManualPositionUnwind);
    let inst = match engine
        .rule_engine
        .upsert_instance_cas(inst, Some(pause_expected_ver))
    {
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
    engine.fleet.notify_control_change();

    // 2. 执行或核验平仓收敛（委托给 arb-worker reduceOnly 通道）。
    let close_report = if req.unwind_open_positions {
        engine
            .close_strategy_positions(
                &inst,
                Some(seal.venue),
                Some(&seal.symbol),
                None,
                "K线实盘降级为模拟盘自动平仓",
            )
            .await
    } else {
        let ledger_snap = engine.exchange_ledger.snapshot(50, 50);
        let open_pos = ledger_snap
            .positions
            .iter()
            .filter(|p| {
                p.exchange == seal.venue
                    && p.instrument == InstrumentType::Perp
                    && p.symbol.eq_ignore_ascii_case(&seal.symbol)
                    && inst.account_ids.iter().any(|aid| aid == &p.account_id)
                    && p.quantity.abs() > Decimal::ZERO
            })
            .count();
        json!({
            "verified_flat": open_pos == 0,
            "remaining_open_positions": open_pos,
            "errors": if open_pos == 0 { Vec::<String>::new() } else { vec![format!("仍有 {} 笔实盘持仓未平仓", open_pos)] },
        })
    };

    let verified_flat = close_report["verified_flat"].as_bool().unwrap_or(false);
    if !verified_flat {
        engine.publish_rcu_snapshot();
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "ok": false,
                "error": "尚未确认实盘持仓完全清零，已保持「只平不开」保护状态，请核对交易所仓位后重试降级",
                "close_report": close_report,
            })),
        )
            .into_response();
    }

    // 3. 已确认空仓：切换回 ShadowPaper（保留真实 realized_pnl_usd 历史账本不丢失）并恢复原模拟盘运行。
    let mut demoted = engine.rule_engine.get_instance(&req.instance_id).unwrap_or(inst);
    let demote_expected_ver = demoted.version.max(1);
    demoted.stage = InstanceLifecycleStage::ShadowPaper;
    demoted.enabled = false;
    demoted.pause_new_orders = true;
    demoted.pause_new_orders_cause = Some(crate::rules::PauseNewOrdersCause::OperatorManual);
    let saved = match engine
        .rule_engine
        .upsert_instance_cas(demoted, Some(demote_expected_ver))
    {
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
    let _ = engine
        .kline_trials
        .toggle_trial(&seal.source_strategy_id, true, false, false);
    let _ = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    engine.audit_store.record(
        sess.username,
        "kline_lab",
        "demote_to_paper",
        format!(
            "Demoted OMS live '{}' back to paper '{}' (verified_flat=true, real_pnl={})",
            saved.instance_id, seal.source_strategy_id, saved.realized_pnl_usd
        ),
        engine.config_mgr.version(),
    );
    let alerts_cfg = engine.config_mgr.get().alerts;
    if alerts_cfg.enabled && alerts_cfg.notify_on_kline_trial {
        engine.alert_mgr.emit(
            crate::alerts::AlertSeverity::Info,
            "kline_live",
            format!("K线策略已降级模拟盘：{}", saved.instance_id),
            format!(
                "已确认空仓并撤回 worker 实盘租约，恢复模拟试跑 '{}'，历史真实已实现盈亏保留 ${}",
                seal.source_strategy_id, saved.realized_pnl_usd
            ),
        );
    }
    Json(json!({
        "ok": true,
        "instance": saved,
        "close_report": close_report,
        "instances": engine.unified_instances(),
    }))
    .into_response()
}

/// 导出指定策略的 TradingView Pine Script v5 源码与中文规则摘要。
pub async fn get_kline_pinescript_api(
    headers: HeaderMap,
    Path(strategy_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    match engine.kline_trials.export_pine_script(&strategy_id) {
        Some((title_zh, param_summary_zh, pine_script)) => Json(json!({
            "ok": true,
            "strategy_id": strategy_id,
            "title_zh": title_zh,
            "param_summary_zh": param_summary_zh,
            "pine_script": pine_script,
        }))
        .into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "Strategy not found" })),
        )
            .into_response(),
    }
}
