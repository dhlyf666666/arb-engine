//! 多交易所账户金库 CRUD、连通性与时钟偏移诊断、合约目录实时同步与钱包充提健康治理接口。

use super::*;

// --- 2. Multi-Account Registry & NTP/RTT Diagnostics ---

pub async fn list_accounts(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "accounts": engine.account_registry.list(),
        "account_pool_usage": engine.fleet.account_pool_usage(&engine),
    }))
    .into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct UpsertModeQuery {
    pub mode: Option<String>,
    #[serde(default)]
    pub expected_version: Option<u64>,
}

/// 交易所账户写入 HTTP 请求载荷（支持携带 `expected_version` 乐观锁 CAS 版本号）。
#[derive(Debug, Clone, Deserialize)]
pub struct UpsertAccountHttpRequest {
    #[serde(flatten)]
    pub payload: UpsertAccountPayload,
    #[serde(default)]
    pub expected_version: Option<u64>,
}

pub async fn upsert_account(
    headers: HeaderMap,
    axum::extract::Query(q): axum::extract::Query<UpsertModeQuery>,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<UpsertAccountHttpRequest>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_manage_accounts_and_users() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: only SuperAdmin may manage exchange API accounts & encrypted secrets"
            })),
        )
            .into_response();
    }
    let payload = req.payload;
    let expected_ver = req.expected_version.or(q.expected_version);
    if q.mode.as_deref() == Some("create")
        && engine
            .account_registry
            .get(payload.account_id.trim())
            .is_some()
    {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "ok": false,
                "error": format!("账户标识 '{}' 已存在，请更换新的账户 ID 或直接点击现有行的【编辑】", payload.account_id.trim())
            })),
        )
            .into_response();
    }
    match engine.account_registry.upsert_cas(payload, expected_ver) {
        Ok(acc) => {
            engine.sync_registry_credentials_to_vault();
            let (added, removed) = engine.reconcile_subscriptions();
            engine.fleet.notify_control_change();
            engine.audit_store.record(
                sess.username,
                "accounts",
                "upsert_account",
                format!(
                    "Upserted account '{}' ({} {:?} {:?}, sub diff +{} -{})",
                    acc.account_id,
                    acc.exchange,
                    acc.environment,
                    acc.margin_mode,
                    added.len(),
                    removed.len()
                ),
                engine.config_mgr.version(),
            );
            let bg_engine = engine.clone();
            let bg_acc_id = acc.account_id.clone();
            let bg_exchange = acc.exchange;
            let bg_has_key = acc.has_api_key;
            tokio::spawn(async move {
                let _ = bg_engine.probe_account_region(&bg_acc_id).await;
                // 保存后立即按新凭证执行鉴权与零提币核验，核验完成后强制闭环刷新金库、订阅与集群下发。
                let _ = bg_engine
                    .account_registry
                    .verify_account_credential_report(&bg_acc_id)
                    .await;
                bg_engine.sync_registry_credentials_to_vault();
                let _ = bg_engine.reconcile_subscriptions();
                bg_engine.fleet.notify_control_change();
                bg_engine.sync_account_fees_to_runtime_and_workers();
                bg_engine.sync_live_exchange_balances().await;
                if bg_has_key {
                    let _ = bg_engine.sync_exchange_catalog(Some(bg_exchange)).await;
                }
                bg_engine.publish_rcu_snapshot();
            });
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "account": acc,
                    "accounts": engine.account_registry.list(),
                    "account_pool_usage": engine.fleet.account_pool_usage(&engine),
                    "pool_conflicts": engine.fleet.strategy_pool_conflicts(&engine),
                    "message": format!("Account '{}' saved (AES-256-GCM vault) & subscriptions reconciled", acc.account_id)
                })),
            )
                .into_response()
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
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response()
        }
    }
}

pub async fn delete_account(
    headers: HeaderMap,
    Path(account_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_manage_accounts_and_users() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: only SuperAdmin may delete exchange accounts"
            })),
        )
            .into_response();
    }
    let deleted = engine.account_registry.delete(&account_id);
    engine.sync_registry_credentials_to_vault();
    let _ = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    let bg_engine = engine.clone();
    tokio::spawn(async move {
        bg_engine.sync_live_exchange_balances().await;
    });
    engine.audit_store.record(
        sess.username,
        "accounts",
        "delete_account",
        format!("Removed exchange account '{}'", account_id),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": deleted,
        "accounts": engine.account_registry.list()
    }))
    .into_response()
}

pub async fn diagnose_account(
    headers: HeaderMap,
    Path(account_id): Path<String>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = require_mutation_session(&headers, &engine) {
        return err.into_response();
    }
    match engine.probe_account_region(&account_id).await {
        Ok(region_report) => {
            let acc_opt = engine.account_registry.get(&account_id);
            let needs_auth_check = acc_opt.as_ref().is_some_and(|acc| {
                acc.environment != crate::accounts::AccountEnvironment::LocalPaper
                    || acc.has_api_credentials()
            });
            let resp = if needs_auth_check {
                let has_creds = acc_opt
                    .as_ref()
                    .is_some_and(|acc| acc.has_api_credentials());
                if !has_creds {
                    engine.publish_rcu_snapshot();
                    Json(json!({
                        "ok": true,
                        "authenticated": false,
                        "withdraw_enabled_warning": false,
                        "clock_offset_ms": region_report.server_clock_offset_ms,
                        "summary": "诊断异常 — 未配置 API 密钥，无法访问实盘接口",
                        "report": region_report,
                        "accounts": engine.account_registry.list()
                    }))
                } else if let Some(cred) = engine
                    .account_registry
                    .verify_account_credential_report_force(&account_id)
                    .await
                {
                    let summary = match cred.outcome {
                        crate::execution::live::CredentialVerifyOutcome::TransportUnreachable => {
                            format!("诊断超时（网络波动，非密钥错误）— {}", cred.detail)
                        }
                        crate::execution::live::CredentialVerifyOutcome::DecryptionFailed => {
                            "诊断异常 — 历史密文无法解密，请点【编辑】重新输入并保存密钥".to_string()
                        }
                        crate::execution::live::CredentialVerifyOutcome::AuthRejected
                        | crate::execution::live::CredentialVerifyOutcome::IncompleteConfig => {
                            format!("诊断异常 — {}：{}", cred.summary, cred.detail)
                        }
                        crate::execution::live::CredentialVerifyOutcome::Verified => {
                            if cred.withdraw_enabled_warning {
                                "诊断阻断 — 检测到 API Key 开启了提币权限（违反零提币密钥红线）！".to_string()
                            } else {
                                format!(
                                    "{} · 时钟偏移 {}ms",
                                    cred.summary, region_report.server_clock_offset_ms
                                )
                            }
                        }
                    };
                    engine.sync_registry_credentials_to_vault();
                    let _ = engine.reconcile_subscriptions();
                    engine.fleet.notify_control_change();
                    engine.sync_account_fees_to_runtime_and_workers();
                    engine.publish_rcu_snapshot();
                    Json(json!({
                        "ok": true,
                        "outcome": cred.outcome,
                        "authenticated": cred.authenticated,
                        "withdraw_enabled_warning": cred.withdraw_enabled_warning,
                        "clock_offset_ms": region_report.server_clock_offset_ms,
                        "summary": summary,
                        "report": region_report,
                        "credential_report": cred,
                        "accounts": engine.account_registry.list()
                    }))
                } else {
                    engine.publish_rcu_snapshot();
                    Json(json!({
                        "ok": true,
                        "authenticated": false,
                        "clock_offset_ms": region_report.server_clock_offset_ms,
                        "summary": "诊断异常 — 无法加载账户密钥进行鉴权",
                        "report": region_report,
                        "accounts": engine.account_registry.list()
                    }))
                }
            } else {
                engine.publish_rcu_snapshot();
                Json(json!({
                    "ok": true,
                    "authenticated": true,
                    "local_paper_only": true,
                    "clock_offset_ms": region_report.server_clock_offset_ms,
                    "summary": format!(
                        "本地模拟沙盒（未配置密钥）· 公开行情时钟偏移 {}ms",
                        region_report.server_clock_offset_ms
                    ),
                    "report": region_report,
                    "accounts": engine.account_registry.list()
                }))
            };
            (StatusCode::OK, resp).into_response()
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
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response()
        }
    }
}

/// 交易所账户密钥实时验证入参（支持直接测试已保存账户，或在弹窗中测试尚未保存的新输入密钥）。
#[derive(Debug, Default, Deserialize)]
pub struct TestAccountCredentialsPayload {
    pub account_id: Option<String>,
    pub exchange: Option<ExchangeId>,
    pub environment: Option<crate::accounts::AccountEnvironment>,
    pub raw_api_key: Option<String>,
    pub raw_api_secret: Option<String>,
    pub raw_passphrase: Option<String>,
}

struct ResolvedCredentialTestInput {
    acc_id: Option<String>,
    existing: Option<crate::accounts::ExchangeAccount>,
    exchange: ExchangeId,
    environment: crate::accounts::AccountEnvironment,
    api_key: String,
    api_secret: String,
    passphrase: String,
    has_unsaved_override: bool,
}

/// 将表单字段与同一份账户快照中的凭证合并，标记尚未保存的输入。
fn resolve_credential_test_input(
    req: TestAccountCredentialsPayload,
    engine: &ArbitrageEngine,
) -> Result<ResolvedCredentialTestInput, String> {
    let acc_id = req
        .account_id
        .as_deref()
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty());
    let existing = acc_id
        .as_deref()
        .and_then(|id| engine.account_registry.get(id));
    let Some(exchange) = req
        .exchange
        .or_else(|| existing.as_ref().map(|a| a.exchange))
    else {
        return Err("缺少目标交易所标识或有效的账户 ID".to_string());
    };
    let environment = req
        .environment
        .or_else(|| existing.as_ref().map(|a| a.environment))
        .unwrap_or(crate::accounts::AccountEnvironment::Mainnet);

    let (saved_k, saved_s, saved_p) = existing
        .as_ref()
        .filter(|account| account.exchange == exchange)
        .and_then(|account| {
            engine
                .account_registry
                .decrypt_account_snapshot(account)
                .ok()
        })
        .unwrap_or_default();
    let pick = |typed: Option<String>, saved: String| -> (String, bool) {
        match typed
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        {
            Some(v) => (v, true),
            None => (saved, false),
        }
    };
    let (api_key, typed_k) = pick(req.raw_api_key, saved_k);
    let (api_secret, typed_s) = pick(req.raw_api_secret, saved_s);
    let (passphrase, typed_p) = pick(req.raw_passphrase, saved_p);

    Ok(ResolvedCredentialTestInput {
        acc_id,
        existing,
        exchange,
        environment,
        api_key,
        api_secret,
        passphrase,
        has_unsaved_override: typed_k || typed_s || typed_p,
    })
}

fn build_local_paper_unconfigured_response(
    exchange: ExchangeId,
    engine: &ArbitrageEngine,
) -> axum::response::Response {
    Json(json!({
        "ok": true,
        "report": {
            "exchange": exchange,
            "environment": "local_paper",
            "authenticated": false,
            "spot_ready": false,
            "perp_ready": false,
            "withdraw_enabled_warning": false,
            "latency_ms": 0,
            "balance_summary": "",
            "balances": {},
            "summary": "当前为本地模拟盘（未配置 API 密钥）",
            "detail": "模拟盘使用虚拟资金运行无需密钥；如需测试实盘密钥，请将运行环境切换为「正式实盘主网」并填入密钥后再点测试。"
        },
        "accounts": engine.account_registry.list()
    }))
    .into_response()
}

/// 手动验证仅回写同一环境下已保存的凭证，编辑表单的试填结果只在表单内展示。
fn persist_saved_account_verify_result(
    engine: &ArbitrageEngine,
    input: &ResolvedCredentialTestInput,
    report: &crate::execution::live::CredentialVerifyReport,
    checked_at_ms: i64,
) {
    let Some(account) = input.existing.as_ref() else {
        return;
    };
    let same_target =
        account.exchange == input.exchange && account.environment == input.environment;
    if input.has_unsaved_override || !same_target {
        return;
    }
    engine
        .account_registry
        .record_credential_verify_report(account, checked_at_ms, report);
    if report.authenticated {
        if let Some(ref fees) = report.detected_fees {
            engine
                .account_registry
                .apply_detected_fees(&account.account_id, fees);
        }
        let bg_engine = engine.clone();
        tokio::spawn(async move {
            bg_engine.sync_live_exchange_balances().await;
        });
    }
    engine.sync_registry_credentials_to_vault();
    let _ = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.sync_account_fees_to_runtime_and_workers();
    engine.publish_rcu_snapshot();
}

/// 返回已保存账户的时钟偏移，尚未校准时先请求交易所公开时间。
async fn credential_check_clock_offset(
    input: &ResolvedCredentialTestInput,
    engine: &ArbitrageEngine,
) -> i64 {
    let Some(account) = input.existing.as_ref() else {
        return 0;
    };
    if account.clock_offset_ms != 0 {
        return account.clock_offset_ms;
    }
    engine
        .probe_account_region(&account.account_id)
        .await
        .map_or(0, |report| report.server_clock_offset_ms)
}

/// 校验交易所账户的 API Key / Secret / Passphrase 签名鉴权、交易权限与实时余额（零真实下单，绝不回传明文密钥）。
pub async fn test_account_credentials(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<TestAccountCredentialsPayload>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_manage_accounts_and_users() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: only SuperAdmin may test exchange API credentials"
            })),
        )
            .into_response();
    }
    let input = match resolve_credential_test_input(req, &engine) {
        Ok(v) => v,
        Err(msg) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": msg })),
            )
                .into_response();
        }
    };
    let no_key_pair = input.api_key.trim().is_empty() && input.api_secret.trim().is_empty();
    if input.environment == crate::accounts::AccountEnvironment::LocalPaper && no_key_pair {
        return build_local_paper_unconfigured_response(input.exchange, &engine);
    }

    const CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
    let clock_offset_ms = credential_check_clock_offset(&input, &engine).await;
    let client = reqwest::Client::builder()
        .tcp_nodelay(true)
        .timeout(CHECK_TIMEOUT)
        .build()
        .unwrap_or_default();
    let is_testnet = input.environment == crate::accounts::AccountEnvironment::ExchangeTestnet;
    let query = crate::execution::live::WalletBalanceQuery {
        exchange: input.exchange,
        is_testnet,
        api_key: &input.api_key,
        api_secret: &input.api_secret,
        passphrase: &input.passphrase,
        clock_offset_ms,
    };
    let checked_at_ms = chrono::Utc::now().timestamp_millis();
    let report = engine
        .account_registry
        .verify_and_probe_withdraw_permissions(&client, &query)
        .await;
    persist_saved_account_verify_result(&engine, &input, &report, checked_at_ms);

    engine.audit_store.record(
        sess.username,
        "accounts",
        "test_account_credentials",
        format!(
            "Tested credentials for account={:?} ({}, env={:?}): auth_ok={}, latency={}ms",
            input.acc_id,
            input.exchange,
            input.environment,
            report.authenticated,
            report.latency_ms
        ),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": true,
        "report": report,
        "accounts": engine.account_registry.list()
    }))
    .into_response()
}

// --- 3. Instrument Catalog, Live Exchange Sync & Wallet Health ---

#[derive(Debug, Default, Deserialize)]
pub struct CatalogQueryParams {
    pub q: Option<String>,
    pub exchange: Option<String>,
    pub quote: Option<String>,
    pub instrument: Option<String>,
    #[serde(default)]
    pub abnormal_only: bool,
    pub min_venues: Option<usize>,
    pub limit: Option<usize>,
}

/// 将 HTTP 查询参数解析为 `CatalogFilterQuery`。
fn parse_catalog_filter(params: &CatalogQueryParams, default_limit: usize) -> CatalogFilterQuery {
    let ex = params
        .exchange
        .as_deref()
        .and_then(|s| match s.trim().to_lowercase().as_str() {
            "binance" => Some(ExchangeId::Binance),
            "okx" => Some(ExchangeId::Okx),
            "bybit" => Some(ExchangeId::Bybit),
            "astralx" => Some(ExchangeId::Astralx),
            "hotcoin" => Some(ExchangeId::Hotcoin),
            "hyperliquid" => Some(ExchangeId::Hyperliquid),
            _ => None,
        });
    let inst = params
        .instrument
        .as_deref()
        .and_then(|s| match s.trim().to_lowercase().as_str() {
            "spot" => Some(InstrumentType::Spot),
            "perp" => Some(InstrumentType::Perp),
            _ => None,
        });
    CatalogFilterQuery {
        keyword: params.q.clone(),
        exchange: ex,
        quote_asset: params.quote.clone(),
        instrument: inst,
        abnormal_only: params.abnormal_only,
        min_venues: params.min_venues.unwrap_or(1).max(1),
        limit: params.limit.unwrap_or(default_limit).clamp(20, 1500),
    }
}

/// 统一组装管理后台目录响应载荷（包含 5 所同步状态、分页规格、单币充提与跨所聚合币对矩阵）。
fn build_catalog_payload(
    engine: &ArbitrageEngine,
    filter: &CatalogFilterQuery,
) -> serde_json::Value {
    let (rule_syms, rule_assets) = engine.active_rule_symbols_and_assets();
    let (total_specs, specs) = engine.catalog.query_specs(filter, &rule_syms);
    let (total_wallets, wallets) = engine.catalog.query_asset_wallets(filter, &rule_assets);
    let mut pair_filter = filter.clone();
    pair_filter.limit = filter.limit.min(400);
    let (total_pairs, agg_pairs) = engine
        .catalog
        .query_aggregated_pairs(&pair_filter, &rule_syms);
    json!({
        "ok": true,
        "venue_sync_statuses": engine.catalog.list_venue_sync_statuses(),
        "total_specs_count": total_specs,
        "total_wallets_count": total_wallets,
        "total_pairs_count": total_pairs,
        "specs": specs,
        "asset_wallets": wallets,
        "aggregated_pairs": agg_pairs,
        "chains": engine.catalog.list_chains(),
    })
}

pub async fn get_catalog(
    headers: HeaderMap,
    Query(params): Query<CatalogQueryParams>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    let filter = parse_catalog_filter(&params, 400);
    Json(build_catalog_payload(&engine, &filter)).into_response()
}

/// 检索跨交易所聚合后的交易对及各所现货/永续上架矩阵（供新增币对与策略选币弹窗实时搜索）。
pub async fn search_catalog_pairs(
    headers: HeaderMap,
    Query(params): Query<CatalogQueryParams>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    let filter = parse_catalog_filter(&params, 150);
    let (rule_syms, _) = engine.active_rule_symbols_and_assets();
    let (total, pairs) = engine.catalog.query_aggregated_pairs(&filter, &rule_syms);
    Json(json!({
        "ok": true,
        "total_pairs_count": total,
        "aggregated_pairs": pairs,
        "venue_sync_statuses": engine.catalog.list_venue_sync_statuses(),
    }))
    .into_response()
}

pub async fn upsert_catalog_spec(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(spec): Json<InstrumentSpec>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let override_sync = arb_types::CatalogSpecOverrideSync {
        exchange: spec.exchange,
        symbol: spec.symbol.clone(),
        instrument: spec.instrument,
        base_asset: spec.base_asset.clone(),
        quote_asset: spec.quote_asset.clone(),
        price_tick: spec.price_tick,
        qty_step: spec.qty_step,
        min_qty: spec.min_qty,
        min_notional_usd: spec.min_notional_usd,
        contract_multiplier: spec.contract_multiplier,
        funding_interval_hours: spec.funding_interval_hours,
    };
    if let Err(err) = engine.fleet.upsert_catalog_spec_override(override_sync) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response();
    }
    engine.catalog.upsert_spec(spec.clone());
    let _ = engine.reconcile_subscriptions();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    engine.audit_store.record(
        sess.username,
        "catalog",
        "upsert_spec",
        format!(
            "Updated catalog spec {} {} {:?} (tick={}, step={}, mult={})",
            spec.exchange,
            spec.symbol,
            spec.instrument,
            spec.price_tick,
            spec.qty_step,
            spec.contract_multiplier
        ),
        engine.config_mgr.version(),
    );
    let filter = CatalogFilterQuery {
        limit: 400,
        min_venues: 1,
        ..Default::default()
    };
    Json(build_catalog_payload(&engine, &filter)).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct SyncCatalogQuery {
    pub exchange: Option<String>,
}

/// 触发单个交易所或全部 5 家交易所的实时交易对、合约面值与单币种充提状态同步并持久化。
pub async fn sync_catalog_live(
    headers: HeaderMap,
    Query(query): Query<SyncCatalogQuery>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let target_ex =
        query
            .exchange
            .as_deref()
            .and_then(|s| match s.trim().to_lowercase().as_str() {
                "binance" => Some(ExchangeId::Binance),
                "okx" => Some(ExchangeId::Okx),
                "bybit" => Some(ExchangeId::Bybit),
                "astralx" => Some(ExchangeId::Astralx),
                "hotcoin" => Some(ExchangeId::Hotcoin),
                _ => None,
            });

    let statuses = engine.sync_exchange_catalog(target_ex).await;
    if target_ex.is_some() {
        if let Some(err_msg) = statuses.first().and_then(|s| s.last_error.clone()) {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "ok": false,
                    "error": err_msg,
                    "venue_sync_statuses": engine.catalog.list_venue_sync_statuses(),
                })),
            )
                .into_response();
        }
    }

    let ok_list: Vec<_> = statuses.iter().filter(|s| s.last_error.is_none()).collect();
    let spot_sum: usize = ok_list.iter().map(|s| s.spot_pairs_count).sum();
    let perp_sum: usize = ok_list.iter().map(|s| s.perp_pairs_count).sum();
    let coin_sum: usize = ok_list.iter().map(|s| s.coins_count).sum();
    let msg = match target_ex {
        Some(ex) => format!(
            "已完成 {} 币对与币种同步：现货 {} 个、永续 {} 个、币种 {} 个",
            ex.as_str().to_uppercase(),
            spot_sum,
            perp_sum,
            coin_sum
        ),
        None => format!(
            "已完成 {}/{} 家交易所同步：累计现货 {} 个、永续 {} 个、币种记录 {} 项",
            ok_list.len(),
            statuses.len(),
            spot_sum,
            perp_sum,
            coin_sum
        ),
    };

    engine.audit_store.record(
        sess.username,
        "catalog",
        "sync_live_specs",
        msg.clone(),
        engine.config_mgr.version(),
    );

    let filter = CatalogFilterQuery {
        limit: 400,
        min_venues: 1,
        ..Default::default()
    };
    let mut payload = build_catalog_payload(&engine, &filter);
    payload["synced_count"] = json!(spot_sum + perp_sum);
    payload["message"] = json!(msg);
    Json(payload).into_response()
}

#[derive(Debug, Deserialize)]
pub struct WalletStatusPayload {
    pub exchange: ExchangeId,
    pub symbol_or_asset: String,
    pub deposit_enabled: bool,
    pub withdraw_enabled: bool,
}

pub async fn set_wallet_transfer_status(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<WalletStatusPayload>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    engine.catalog.set_wallet_transfer_status(
        req.exchange,
        &req.symbol_or_asset,
        req.deposit_enabled,
        req.withdraw_enabled,
    );
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    engine.audit_store.record(
        sess.username,
        "catalog",
        "wallet_status",
        format!(
            "Set {} {} wallet deposit={}, withdraw={}",
            req.exchange, req.symbol_or_asset, req.deposit_enabled, req.withdraw_enabled
        ),
        engine.config_mgr.version(),
    );
    let filter = CatalogFilterQuery {
        limit: 400,
        min_venues: 1,
        ..Default::default()
    };
    let mut payload = build_catalog_payload(&engine, &filter);
    payload["message"] = json!(format!(
        "已更新 {} 币种 {} 充提状态",
        req.exchange.as_str().to_uppercase(),
        req.symbol_or_asset
    ));
    Json(payload).into_response()
}

