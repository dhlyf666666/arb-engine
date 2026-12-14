//! 动态行情订阅治理、财资受保护净值与 HLP 金库、OMS 碎股归集、事件回测与风控官硬上限接口。

use super::*;

// --- 5. Dynamic Market Data Subscription & Sharding Governor ---

pub async fn get_subscriptions(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "subscriptions": engine.sub_governor.snapshot()
    }))
    .into_response()
}

pub async fn update_subscription_governor(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(cfg): Json<SubscriptionGovernorConfig>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    engine.sub_governor.update_config(cfg);
    let (added, removed) = engine.reconcile_subscriptions();
    let snap = engine.sub_governor.snapshot();
    engine.audit_store.record(
        sess.username,
        "subscriptions",
        "update_governor",
        format!(
            "Updated WS Subscription Governor (default={:?}, shard_cap={}, active_topics={}, shards={})",
            snap.config.default_depth_tier,
            snap.config.max_streams_per_ws_shard,
            snap.active_topics_count,
            snap.total_ws_shards
        ),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": true,
        "subscriptions": snap,
        "topics_added": added.len(),
        "topics_removed": removed.len(),
    }))
    .into_response()
}

// --- 6. Treasury Protected NAV, Macro Beta Hedge & Ledger Reconciler ---

pub async fn get_treasury(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "treasury": engine.treasury.snapshot(&engine.portfolio, &engine.store)
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct CrossChainTransferPayload {
    pub from_exchange: ExchangeId,
    pub to_exchange: ExchangeId,
    pub asset: String,
    pub amount: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct InternalWalletTransferPayload {
    pub account_id: String,
    pub direction: arb_venues::driver::InternalWalletTransferDirection,
    pub asset: String,
    pub amount: Decimal,
}

pub async fn initiate_treasury_transfer(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<CrossChainTransferPayload>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    // 严守实盘零提币权限安全红线：Live 模式下严禁执行任何跨链提币或篡改内存余额，仅输出最优公链只读调仓建议！
    if engine.config_mgr.get().execution_mode == crate::config::ExecutionMode::Live {
        return match engine.treasury.recommend_cross_chain_route(
            &engine.catalog,
            &engine.store,
            req.from_exchange,
            req.to_exchange,
            &req.asset,
            req.amount,
        ) {
            Ok(advice) => (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "zero_withdraw_key_policy": true,
                    "recommendation": advice,
                    "message": "Zero-Withdrawal-Key Security Policy: live trading API keys carry NO external withdrawal permission. Execute cross-exchange rebalancing manually via hardware-2FA cold console using the recommended chain.",
                    "treasury": engine.treasury.snapshot(&engine.portfolio, &engine.store),
                })),
            )
                .into_response(),
            Err(err) => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response(),
        };
    }
    match engine.treasury.initiate_cross_chain_transfer(
        &engine.portfolio,
        &engine.catalog,
        &engine.store,
        req.from_exchange,
        req.to_exchange,
        &req.asset,
        req.amount,
    ) {
        Ok(tx) => {
            let nav_dd = engine.evaluate_protected_nav_drawdown_usd();
            engine.audit_store.record(
                sess.username,
                "treasury",
                "initiate_transfer",
                format!(
                    "Initiated in-flight transfer {} {} via {} ({} -> {}, Protected NAV DD=${})",
                    tx.amount, tx.asset, tx.chain, tx.from_exchange, tx.to_exchange, nav_dd
                ),
                engine.config_mgr.version(),
            );
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "transfer": tx,
                    "protected_nav_drawdown_usd": nav_dd,
                    "treasury": engine.treasury.snapshot(&engine.portfolio, &engine.store),
                })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

pub async fn settle_treasury_transfer(
    headers: HeaderMap,
    Path(transfer_id): Path<Uuid>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match engine
        .treasury
        .settle_transfer(transfer_id, &engine.portfolio)
    {
        Ok(tx) => {
            engine.audit_store.record(
                sess.username,
                "treasury",
                "settle_transfer",
                format!(
                    "Credited in-flight transfer {} ({} {} arrived on {})",
                    tx.transfer_id, tx.net_arrival_amount, tx.asset, tx.to_exchange
                ),
                engine.config_mgr.version(),
            );
            Json(json!({
                "ok": true,
                "transfer": tx,
                "treasury": engine.treasury.snapshot(&engine.portfolio, &engine.store),
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

pub async fn sync_macro_hedge(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let is_live = engine.config_mgr.get().execution_mode == crate::config::ExecutionMode::Live;
    let snap = match engine.treasury.try_sync_macro_base_inventory_hedge(
        is_live,
        &engine.portfolio,
        &engine.store,
    ) {
        Ok(s) => s,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response();
        }
    };
    engine.audit_store.record(
        sess.username,
        "treasury",
        "sync_macro_hedge",
        format!(
            "Synced Macro Base-Inventory Perp Hedge (hedged=${}, coverage={}%)",
            snap.total_hedged_usd, snap.overall_coverage_pct
        ),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": true,
        "macro_hedge": snap,
        "treasury": engine.treasury.snapshot(&engine.portfolio, &engine.store),
    }))
    .into_response()
}

pub async fn clear_macro_hedge(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    engine.treasury.clear_macro_hedge();
    engine.audit_store.record(
        sess.username,
        "treasury",
        "clear_macro_hedge",
        "Disabled Macro Base-Inventory Perp Hedge overlay",
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": true,
        "treasury": engine.treasury.snapshot(&engine.portfolio, &engine.store),
    }))
    .into_response()
}

pub async fn reconcile_treasury_ledger(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = require_mutation_session(&headers, &engine) {
        return err.into_response();
    }
    let report = engine.treasury.reconcile_ledger_with_exchange_ledger(
        &engine.portfolio,
        &engine.store,
        Some(&engine.exchange_ledger),
    );
    Json(json!({ "ok": true, "reconciliation": report })).into_response()
}

/// 零提币权限红线下的同账户现货钱包 <-> 永续合约钱包真实内部资金划转接口（Binance / OKX / Bybit）。
pub async fn execute_internal_wallet_transfer_api(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<InternalWalletTransferPayload>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match engine
        .execute_internal_wallet_transfer(&req.account_id, req.direction, &req.asset, req.amount)
        .await
    {
        Ok(receipt) => {
            engine.audit_store.record(
                sess.username,
                "treasury",
                "internal_wallet_transfer",
                format!(
                    "Internal Spot<->Perp transfer on '{}' ({}): {} {} {:?} (tx={})",
                    receipt.account_id,
                    receipt.exchange,
                    receipt.amount,
                    receipt.asset,
                    receipt.direction,
                    receipt.venue_transfer_id
                ),
                engine.config_mgr.version(),
            );
            let bg = engine.clone();
            tokio::spawn(async move {
                bg.sync_live_exchange_balances().await;
            });
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "receipt": receipt,
                })),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

/// 查询当前 Hyperliquid 官方 HLP 做市金库的实时 APR、TVL、锁仓倒计时与划转记录。
pub async fn get_hlp_vault(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "hlp_vault": engine.treasury.hlp_vault.snapshot(),
    }))
    .into_response()
}

/// 手动触发一次 Hyperliquid `/info` HLP 金库公开收益率与钱包份额同步。
pub async fn refresh_hlp_vault(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = require_mutation_session(&headers, &engine) {
        return err.into_response();
    }
    engine
        .treasury
        .hlp_vault
        .refresh_remote_telemetry(&engine.account_registry)
        .await;
    engine.publish_rcu_snapshot();
    Json(json!({
        "ok": true,
        "hlp_vault": engine.treasury.hlp_vault.snapshot(),
        "treasury": engine.treasury.snapshot(&engine.portfolio, &engine.store),
    }))
    .into_response()
}

/// 执行带 4 天（96 小时）锁定期确认保护的人工 HLP 金库 USDC 存入或赎回（三权分立：禁止 `RiskOfficer` 划转金库资金）。
pub async fn transfer_hlp_vault(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<crate::treasury::hlp_vault::HlpVaultTransferRequest>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let is_deposit = req.is_deposit;
    match engine
        .treasury
        .hlp_vault
        .execute_manual_transfer(req, &engine.account_registry, &engine.portfolio, now_ms)
        .await
    {
        Ok(rec) => {
            let nav_dd = engine.evaluate_protected_nav_drawdown_usd();
            engine.audit_store.record(
                sess.username,
                "treasury",
                if is_deposit {
                    "hlp_vault_deposit"
                } else {
                    "hlp_vault_withdraw"
                },
                format!(
                    "HLP Vault {} {} USDC ({}, Protected NAV DD=${})",
                    if is_deposit { "Deposit" } else { "Withdraw" },
                    rec.amount_usdc,
                    rec.execution_mode,
                    nav_dd
                ),
                engine.config_mgr.version(),
            );
            engine.publish_rcu_snapshot();
            Json(json!({
                "ok": true,
                "record": rec,
                "hlp_vault": engine.treasury.hlp_vault.snapshot(),
                "treasury": engine.treasury.snapshot(&engine.portfolio, &engine.store),
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

// --- 7. OMS Dust Sweeper & PnL Waterfall ---

pub async fn sweep_oms_dust(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_trading_operator_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if engine.should_delegate_live_orders_to_worker() {
        let dispatched = engine.fleet.enqueue_unwind_all_workers(
            None,
            None,
            false,
            true,
            dec!(50),
            "Manual OMS residual dust sweep via Admin Console",
        );
        let dispatched_count = dispatched.len();
        engine.audit_store.record(
            sess.username,
            "oms",
            "sweep_dust",
            format!(
                "Delegated live OMS dust sweep to {} lease-holding arb-worker node(s)",
                dispatched_count
            ),
            engine.config_mgr.version(),
        );
        return Json(json!({
            "ok": dispatched_count > 0,
            "delegated_to_workers": true,
            "dispatched_workers": dispatched_count,
            "command_ids": dispatched,
            "swept_count": 0,
            "recovered_usd": Decimal::ZERO,
            "dust": engine.oms.list_dust(&engine.store),
        }))
        .into_response();
    }
    let (swept_count, recovered_usd) = engine.oms.sweep_ready_dust(&engine.store, &engine.portfolio);
    engine.audit_store.record(
        sess.username,
        "oms",
        "sweep_dust",
        format!(
            "Swept {} residual dust positions (+${} USDT)",
            swept_count, recovered_usd
        ),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": true,
        "delegated_to_workers": false,
        "swept_count": swept_count,
        "recovered_usd": recovered_usd,
        "dust": engine.oms.list_dust(&engine.store),
    }))
    .into_response()
}

pub async fn get_pnl_waterfall(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "waterfall": engine.oms.waterfall_snapshot(),
        "dust": engine.oms.list_dust(&engine.store),
    }))
    .into_response()
}

// --- 8. Event-Driven Backtester & Alpha Decay Lab ---

pub async fn run_backtest(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<BacktestRequest>,
) -> impl IntoResponse {
    if let Err(err) = require_trading_operator_session(&headers, &engine) {
        return err.into_response();
    }
    let report = engine.backtest_lab.run_event_driven_backtest(req);
    Json(json!({ "ok": true, "report": report })).into_response()
}

pub async fn get_alpha_decay(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "alpha_decay": engine.backtest_lab.decay_summary(),
        "latest_backtest": engine.backtest_lab.latest_backtest(),
    }))
    .into_response()
}

// --- 9. RiskOfficer Master Ceiling, Black-Swan Venue Isolation & Config Rollback ---

pub async fn get_risk_ceiling(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "master_ceiling": engine.risk_engine.master_ceiling(),
        "risk": engine.risk_engine.status_snapshot_with_store(Some(&engine.store)),
    }))
    .into_response()
}

pub async fn update_risk_ceiling(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(ceiling): Json<MasterRiskCeiling>,
) -> impl IntoResponse {
    let sess = match require_mutation_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if !sess.role.can_edit_risk_ceilings() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "ok": false,
                "error": "RBAC Denied: only RiskOfficer or SuperAdmin may edit MasterRiskCeiling & Black-Swan thresholds"
            })),
        )
            .into_response();
    }
    match engine.risk_engine.update_master_ceiling(ceiling) {
        Ok(saved) => {
            engine.persist_risk_governance_state();
            engine.fleet.notify_control_change();
            engine.audit_store.record(
                sess.username,
                "risk",
                "update_master_ceiling",
                format!(
                    "Updated RiskOfficer ceiling (max_order=${}, max_dd=${}, rational_spread={}bps, depeg={}bps)",
                    saved.ceiling_max_order_usd,
                    saved.ceiling_max_daily_drawdown_usd,
                    saved.max_rational_spread_bps,
                    saved.max_stablecoin_depeg_bps
                ),
                engine.config_mgr.version(),
            );
            Json(json!({ "ok": true, "master_ceiling": saved })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct IsolateVenuePayload {
    pub exchange: ExchangeId,
    pub isolated: bool,
}

pub async fn isolate_venue(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
    Json(req): Json<IsolateVenuePayload>,
) -> impl IntoResponse {
    let sess = match require_risk_officer_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    engine
        .risk_engine
        .set_venue_isolated(req.exchange, req.isolated);
    engine.persist_risk_governance_state();
    engine.fleet.notify_control_change();
    engine.publish_rcu_snapshot();
    engine.audit_store.record(
        sess.username,
        "risk",
        "venue_isolation",
        format!("Set venue {} isolated={}", req.exchange, req.isolated),
        engine.config_mgr.version(),
    );
    Json(json!({
        "ok": true,
        "risk": engine.risk_engine.status_snapshot_with_store(Some(&engine.store))
    }))
    .into_response()
}

pub async fn list_config_versions(
    headers: HeaderMap,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    if let Err(err) = resolve_request_session(&headers, &engine) {
        return err.into_response();
    }
    Json(json!({
        "ok": true,
        "current_version": engine.config_mgr.version(),
        "versions": engine.config_mgr.list_versions(),
    }))
    .into_response()
}

pub async fn rollback_config_version(
    headers: HeaderMap,
    Path(target_ver): Path<u64>,
    State(engine): State<ArbitrageEngine>,
) -> impl IntoResponse {
    let sess = match require_super_admin_session(&headers, &engine) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match engine
        .config_mgr
        .rollback_to_version(target_ver, &sess.username, false)
    {
        Ok((new_ver, cfg)) => {
            let _ = engine.persist_sanitized_runtime_config_atomic();
            engine.risk_engine.clear_cooldown();
            engine.fleet.notify_control_change();
            engine.audit_store.record(
                sess.username,
                "system",
                "rollback_config",
                format!(
                    "Rolled back system configuration to v{} (new v{})",
                    target_ver, new_ver
                ),
                new_ver,
            );
            Json(json!({
                "ok": true,
                "version": new_ver,
                "config": cfg,
                "versions": engine.config_mgr.list_versions(),
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

