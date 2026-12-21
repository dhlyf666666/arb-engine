//! 13 家族 6 关回测筛选实验室与 24 组 Binance 100U 前向模拟试跑管理端 HTTP 路由。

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
}

/// 返回全部 24+ 组模拟试跑账本、组合汇总指标及最近一次 6 关回测筛选报告。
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
        "latest_report": engine.kline_trials.latest_report(),
    }))
    .into_response()
}

/// 触发一次完整的 13 家族 207+ 组 6 关历史回测筛选并写入 `arb_v7_kline_lab_runs`。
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
                    "Completed 13-family 6-gate screening ({:?}, {}d): {} candidates, {} passed all 6",
                    report.venue,
                    report.lookback_days,
                    report.total_candidates,
                    report.funnel_counts[6]
                ),
                engine.config_mgr.version(),
            );
            Json(json!({ "ok": true, "report": report })).into_response()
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

/// 暂停/恢复指定模拟试跑账本（支持显式重置 `>= 15%` 回撤熔断锁）。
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
    match engine
        .kline_trials
        .toggle_trial(&strategy_id, req.enabled, req.reset_circuit_breaker)
    {
        Ok(ledger) => {
            engine.audit_store.record(
                sess.username,
                "kline_lab",
                "toggle_trial",
                format!(
                    "Updated trial '{}' (enabled={}, reset_cb={})",
                    ledger.strategy_id, ledger.enabled, req.reset_circuit_breaker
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

/// 手动立即平掉指定模拟试跑策略的虚拟持仓。
pub async fn close_kline_trial_api(
    headers: HeaderMap,
    Path(strategy_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match engine.kline_trials.close_trial_positions(&strategy_id) {
        Ok(ledger) => {
            engine.audit_store.record(
                sess.username,
                "kline_lab",
                "close_trial",
                format!("Manually closed open positions for trial '{}'", ledger.strategy_id),
                engine.config_mgr.version(),
            );
            Json(json!({ "ok": true, "trial": ledger })).into_response()
        }
        Err(err) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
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
