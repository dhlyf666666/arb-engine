//! 控制面心跳与流式指令同步应用器：解析策略亏损预算、暂停新单开关、最小权限子账户凭据、合约授权与按需订阅集合。

use super::*;

/// 心跳携带的策略风控预算、暂停新单状态、子账户凭据、实盘持仓和已核验合约范围。
#[derive(Debug, Default, Clone)]
pub struct SyncedControlMetadata {
    pub loss_budgets: HashMap<String, rust_decimal::Decimal>,
    pub capital_limits: HashMap<String, rust_decimal::Decimal>,
    pub paused_new_orders: std::collections::HashSet<String>,
    pub claimed_accounts: HashMap<String, HashMap<String, String>>,
    pub account_credentials: HashMap<String, crate::execution::live::SubAccountCredential>,
    pub live_perp_positions: Option<Vec<(ExchangeId, String, rust_decimal::Decimal)>>,
    /// 仅恢复控制端已确认的跨所资金费率组合。
    pub funding_perp_pairs: Vec<(String, ExchangeId, ExchangeId, rust_decimal::Decimal)>,
    pub verified_perps: Vec<(String, ExchangeId, String)>,
    pub verified_perp_accounts: Vec<(String, ExchangeId, String, String)>,
}

fn parse_optional_json_decimal(val: Option<&serde_json::Value>) -> Option<rust_decimal::Decimal> {
    let v = val?;
    if v.is_null() {
        return None;
    }
    v.as_str()
        .and_then(|s| s.parse::<rust_decimal::Decimal>().ok())
        .or_else(|| v.as_f64().and_then(rust_decimal::Decimal::from_f64_retain))
}

/// 提取策略租约列表中的剩余亏损保护预算、单边分配资金上限、暂停新单状态与抢占账户映射。
fn populate_assigned_lease_metadata(
    leases: &[serde_json::Value],
    meta: &mut SyncedControlMetadata,
) {
    for item in leases {
        let Some(inst_id) = item.get("instance_id").and_then(|v| v.as_str()) else {
            continue;
        };
        if let Some(rem) = parse_optional_json_decimal(item.get("remaining_loss_budget_usd")) {
            meta.loss_budgets.insert(inst_id.to_string(), rem);
        }
        if let Some(cap) = parse_optional_json_decimal(item.get("allocated_capital_usd")) {
            if cap > rust_decimal::Decimal::ZERO {
                meta.capital_limits.insert(inst_id.to_string(), cap);
            }
        }
        if item
            .get("pause_new_orders")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            meta.paused_new_orders.insert(inst_id.to_string());
        }
        let Some(ca_obj) = item.get("claimed_accounts").and_then(|v| v.as_object()) else {
            continue;
        };
        let cmap: HashMap<String, String> = ca_obj
            .iter()
            .filter_map(|(k, v)| v.as_str().map(|acc| (k.clone(), acc.to_string())))
            .collect();
        if !cmap.is_empty() {
            meta.claimed_accounts.insert(inst_id.to_string(), cmap);
        }
    }
}

/// 提取运行时配置中的抢占子账户凭据、已核验合约授权与交易所真实持仓快照；实盘空仓缺省按空列表覆盖清空。
fn populate_runtime_config_metadata(
    rt: &serde_json::Value,
    meta: &mut SyncedControlMetadata,
) -> Result<(), serde_json::Error> {
    if let Some(creds_val) = rt.get("account_credentials") {
        if let Ok(parsed_creds) = serde_json::from_value::<
            HashMap<String, crate::execution::live::SubAccountCredential>,
        >(creds_val.clone())
        {
            meta.account_credentials = parsed_creds;
        }
    }
    let is_live = rt
        .get("execution_mode")
        .and_then(|v| v.as_str())
        .is_some_and(|m| m.eq_ignore_ascii_case("live"));
    if !is_live {
        return Ok(());
    }
    if let Some(pairs) = rt.get("funding_perp_pairs") {
        meta.funding_perp_pairs = serde_json::from_value(pairs.clone())?;
    }
    if let Some(verified) = rt.get("verified_perps") {
        meta.verified_perps = serde_json::from_value(verified.clone())?;
    }
    if let Some(verified_accts) = rt.get("verified_perp_accounts") {
        meta.verified_perp_accounts = serde_json::from_value(verified_accts.clone())?;
    }
    let mut list = Vec::new();
    if let Some(arr) = rt.get("live_perp_positions").and_then(|v| v.as_array()) {
        for row in arr {
            if let Ok(tup) = serde_json::from_value::<(
                ExchangeId,
                String,
                rust_decimal::Decimal,
            )>(row.clone())
            {
                list.push(tup);
            }
        }
    }
    meta.live_perp_positions = Some(list);
    Ok(())
}

/// 提取策略预算、持仓和合约杠杆授权。旧版心跳缺少授权时保留空集合，实盘空仓时显式返回空持仓列表清空本地残留。
pub fn parse_sync_response_metadata(
    raw_val: serde_json::Value,
) -> Result<(WorkerCommandSyncResponse, SyncedControlMetadata), serde_json::Error> {
    let mut meta = SyncedControlMetadata::default();
    if let Some(leases) = raw_val.get("assigned_leases").and_then(|v| v.as_array()) {
        populate_assigned_lease_metadata(leases, &mut meta);
    }
    if let Some(rt) = raw_val.get("runtime_config") {
        populate_runtime_config_metadata(rt, &mut meta)?;
    }
    let sync = serde_json::from_value::<WorkerCommandSyncResponse>(raw_val)?;
    Ok((sync, meta))
}

/// 从控制面同步响应 JSON 中提取各策略租约的剩余亏损保护预算（兼容 `arb-types` 协议升级前后格式）。
pub fn parse_sync_response_and_loss_budgets(
    raw_val: serde_json::Value,
) -> Result<(WorkerCommandSyncResponse, HashMap<String, rust_decimal::Decimal>), serde_json::Error> {
    let (sync, meta) = parse_sync_response_metadata(raw_val)?;
    Ok((sync, meta.loss_budgets))
}

/// 解封管控面按当前工作节点身份（`ClusterPrincipalRole::Worker` + `node_id`）封装的 `cseal:v2:` 私钥与口令密文（同时兼容进程内单测明文）。
pub(super) fn unseal_sync_credentials_for_worker(
    cluster_secret: &str,
    node_id: &str,
    sync: &mut WorkerCommandSyncResponse,
    meta: &mut SyncedControlMetadata,
) {
    let open_str = |raw: &mut String| {
        if raw.starts_with("cseal:v2:") {
            if let Ok(pt) = crate::types::open_cluster_secret_v2(
                cluster_secret,
                ClusterPrincipalRole::Worker,
                node_id,
                raw,
            ) {
                *raw = pt;
            }
        }
    };
    let open_opt = |opt: &mut Option<String>| {
        if let Some(ref mut s) = *opt {
            open_str(s);
        }
    };
    if let Some(ref mut rt) = sync.runtime_config {
        open_opt(&mut rt.binance_secret);
        open_opt(&mut rt.okx_secret);
        open_opt(&mut rt.okx_passphrase);
        open_opt(&mut rt.bybit_secret);
        open_opt(&mut rt.astralx_secret);
        open_opt(&mut rt.hotcoin_secret);
        open_opt(&mut rt.hyperliquid_secret);
        for cred in rt.account_credentials.values_mut() {
            open_str(&mut cred.api_secret);
            open_str(&mut cred.passphrase);
        }
        if let Err(err) = rt.enforce_worker_trading_only_keys() {
            tracing::error!(
                node_id = %node_id,
                error = %err,
                "Security Gate: worker stripped/rejected non-TradingOnlyAgent or Hyperliquid L1 master credential; purging unverified subaccount keys"
            );
            rt.account_credentials.retain(|_, c| c.validate_worker_trading_scope().is_ok());
            meta.account_credentials.retain(|acc_id, _| rt.account_credentials.contains_key(acc_id));
        }
    }
    for cred in meta.account_credentials.values_mut() {
        open_str(&mut cred.api_secret);
        open_str(&mut cred.passphrase);
    }
    meta.account_credentials.retain(|acc_id, cred| {
        if cred.exchange == ExchangeId::Hyperliquid
            && crate::types::is_hyperliquid_l1_master_private_key(&cred.api_key, &cred.api_secret)
        {
            tracing::error!(
                node_id = %node_id,
                account_id = %acc_id,
                "Security Gate: rejected Hyperliquid L1 master wallet private key on worker CredentialVault sync"
            );
            false
        } else {
            true
        }
    });
}

/// 在保留存量未擦除凭据（供 `RevokeStrategyLease` / `UnwindPositions` 撤单平仓使用）的前提下，应用最新预算、暂停新单状态、新增子账户凭据与真实持仓对账（要求调用前已先更新 `leased_instances`）。
pub(super) fn apply_synced_control_metadata_preserving_credentials(
    node: &WorkerExecutionNode,
    meta: SyncedControlMetadata,
) {
    node.sync_lease_loss_budgets(meta.loss_budgets, node.outbox.is_empty());
    node.sync_lease_capital_limits(meta.capital_limits);
    node.sync_paused_new_order_instances(meta.paused_new_orders);
    node.sync_lease_claimed_accounts(meta.claimed_accounts);
    upsert_sub_accounts_preserving_existing(&node.credential_vault, &meta.account_credentials);
    if let Some(pos_list) = meta.live_perp_positions {
        let unfenced_pos_list: Vec<_> = pos_list
            .into_iter()
            .filter(|(ex, _, _)| {
                !node
                    .wal_recovery_fence_ts
                    .iter()
                    .any(|entry| entry.key().1 == *ex)
            })
            .collect();
        if !unfenced_pos_list.is_empty() {
            node.portfolio.sync_live_perp_positions(&unfenced_pos_list);
        } else if !node.wal_recovery_fence_ts.is_empty() {
            // 全部交易所当前均处于 Crash-WAL 恢复围栏保护期内，跳过滞后 `live_perp_positions` 覆盖。
        } else {
            node.portfolio.sync_live_perp_positions(&[]);
        }
        let lifecycle_syms = node.active_lifecycle_leased_symbols();
        let scoped_funding_pairs: Vec<_> = meta
            .funding_perp_pairs
            .into_iter()
            .filter(|(sym, _, _, _)| lifecycle_syms.contains(sym))
            .collect();
        if !unfenced_pos_list.is_empty() || node.wal_recovery_fence_ts.is_empty() {
            node.position_mgr.reconcile_from_live_perp_positions(
                &unfenced_pos_list,
                &node.store,
                &scoped_funding_pairs,
            );
            latch_asymmetric_adl_pauses(node);
        }
    }
    node.sync_verified_perps_with_accounts(meta.verified_perps, meta.verified_perp_accounts);
}

fn latch_asymmetric_adl_pauses(node: &WorkerExecutionNode) {
    let alerts = node.position_mgr.peek_asymmetric_leg_alerts();
    if alerts.is_empty() {
        return;
    }
    let now_ms = Utc::now().timestamp_millis();
    for alert in alerts {
        for inst_id in &alert.opening_strategy_ids {
            node.pause_instance_new_orders(inst_id);
            node.record_instance_gate_notice(
                inst_id,
                "asymmetric_single_leg_adl_paused",
                format!(
                    "{} 单腿强平/ADL 非对称消失（缺失={}，残存={}），已暂停策略新单等待紧急平裸腿",
                    alert.symbol, alert.missing_exchange, alert.surviving_exchange
                ),
                now_ms,
            );
        }
    }
}


pub fn apply_control_plane_sync(node: &WorkerExecutionNode, sync: &WorkerCommandSyncResponse) {
    apply_control_plane_sync_inner(node, sync, false, false);
}

/// 同步管控面运行时配置并保持新单围栏闭合，同时在控制指令（`RevokeStrategyLease` / `UnwindPositions`）执行完毕前保留既有内存凭据不提前擦除。
pub(super) fn apply_control_plane_sync_preserving_credentials(
    node: &WorkerExecutionNode,
    sync: &WorkerCommandSyncResponse,
    hold_new_entries_paused: bool,
) {
    apply_control_plane_sync_inner(node, sync, hold_new_entries_paused, true);
}

fn apply_control_plane_sync_inner(
    node: &WorkerExecutionNode,
    sync: &WorkerCommandSyncResponse,
    hold_new_entries_paused: bool,
    preserve_existing_credentials: bool,
) {
    node.set_leased_instances(sync.assigned_leases.clone());
    let mut leased_symbols: HashSet<String> = HashSet::new();
    let mut leased_exchanges: HashSet<ExchangeId> = HashSet::new();
    let mut any_unscoped_lease = false;
    let mut has_spatial = false;
    let mut has_funding = false;
    let mut has_tri = false;
    let mut has_stable_bridge = false;
    let mut has_dislocation = false;
    let mut strategy_bindings: Vec<(String, Vec<String>)> = Vec::new();
    let mut leased_spatial_spread_override: Option<rust_decimal::Decimal> = None;
    let mut leased_spatial_notional_override: Option<rust_decimal::Decimal> = None;
    let mut leased_tri_spread_override: Option<rust_decimal::Decimal> = None;

    for lease in &sync.assigned_leases {
        if !lease.enabled || sync.drain_requested {
            continue;
        }
        if lease.allowed_exchanges.is_empty() {
            any_unscoped_lease = true;
        } else {
            for &ex in &lease.allowed_exchanges {
                leased_exchanges.insert(ex);
            }
        }
        strategy_bindings.push((lease.instance_id.clone(), lease.symbols.clone()));
        for sym in &lease.symbols {
            leased_symbols.insert(sym.clone());
        }
        match lease.archetype_key.as_str() {
            "spatial_taker_taker"
            | "spatial_maker_taker"
            | "perp_spatial_taker"
            | "perp_basis_mean_reversion"
            | "lead_lag_maker_basis_mr"
            | "quant_ofi_lead_lag"
            | "quant_adaptive_grid"
            | "quant_pair_mean_reversion"
            | "quant_as_market_maker"
            | "vip_volume_rebalance_assist" => {
                has_spatial = true;
                if lease.min_net_spread_bps > rust_decimal::Decimal::ZERO {
                    leased_spatial_spread_override = Some(
                        leased_spatial_spread_override
                            .map(|prev| prev.min(lease.min_net_spread_bps))
                            .unwrap_or(lease.min_net_spread_bps),
                    );
                }
                if lease.order_notional_usd > rust_decimal::Decimal::ZERO {
                    leased_spatial_notional_override = Some(lease.order_notional_usd);
                }
            }
            "derivatives_funding_lifecycle" | "cross_perp_funding_arb" => {
                has_funding = true;
            }
            "auto_graph_triangular" => {
                has_tri = true;
                if lease.min_net_spread_bps > rust_decimal::Decimal::ZERO {
                    leased_tri_spread_override = Some(
                        leased_tri_spread_override
                            .map(|prev| prev.min(lease.min_net_spread_bps))
                            .unwrap_or(lease.min_net_spread_bps),
                    );
                }
            }
            "stablecoin_bridge_fx" => {
                has_tri = true;
                has_stable_bridge = true;
                if lease.min_net_spread_bps > rust_decimal::Decimal::ZERO {
                    leased_tri_spread_override = Some(
                        leased_tri_spread_override
                            .map(|prev| prev.min(lease.min_net_spread_bps))
                            .unwrap_or(lease.min_net_spread_bps),
                    );
                }
            }
            "dislocation_wick_sniper"
            | "quant_hl_cascade"
            | "quant_onchain_liquidation_cascade"
            | "quant_funding_snapback"
            | "quant_obi_reversal"
            | "quant_micro_obi_reversal"
            | "quant_vol_breakout"
            | "quant_volatility_breakout"
            | "quant_bollinger_limit_fade"
            | "quant_mtf_trend_trailing"
            | "quant_oi_funding_squeeze"
            | "quant_cvd_absorption_divergence" => {
                has_dislocation = true;
            }
            _ => {
                has_spatial = true;
            }
        }
    }

    let quota = sync.risk_quota.clone();
    let rt_opt = sync.runtime_config.clone();
    if has_tri {
        leased_symbols.insert("ETH/BTC".to_string());
    }
    if has_stable_bridge {
        leased_symbols.insert("USDC/USDT".to_string());
        leased_symbols.insert("FDUSD/USDT".to_string());
    }
    // 任意量化租约启用时自动订阅 BTC/USDT 作为大盘趋势因子基准（不写入 lease.symbols，避免误发 $100 最小名义订单）。
    let has_quant_lease = sync
        .assigned_leases
        .iter()
        .any(|l| l.enabled && !sync.drain_requested && l.archetype_key.starts_with("quant_"));
    if has_quant_lease {
        leased_symbols.insert("BTC/USDT".to_string());
    }
    // 若涉及 Hyperliquid 或未限定交易所的启用租约，自动订阅 USDC/USDT 保证汇率锚恒常新鲜水合。
    let needs_usdc_peg = sync.assigned_leases.iter().any(|l| {
        l.enabled
            && !sync.drain_requested
            && (l.allowed_exchanges.is_empty()
                || l.allowed_exchanges.contains(&ExchangeId::Hyperliquid))
    });
    if needs_usdc_peg {
        leased_symbols.insert("USDC/USDT".to_string());
    }
    let mut active_syms_vec: Vec<String> = leased_symbols.into_iter().collect();
    active_syms_vec.sort();
    let discovered_cycles = crate::strategy::triangular::discover_cycles_from_symbols(
        &active_syms_vec,
        &["USDT", "USDC", "FDUSD"],
    );

    let _ = node.config_mgr.update_with(false, |cfg| {
        if !active_syms_vec.is_empty() {
            cfg.symbols = active_syms_vec.clone();
            cfg.strategies.spatial.symbols = active_syms_vec
                .iter()
                .filter(|s| s.ends_with("/USDT") || s.ends_with("/USDC"))
                .cloned()
                .collect();
            cfg.strategies.funding.symbols = cfg.strategies.spatial.symbols.clone();
            cfg.strategies.dislocation.symbols = cfg.strategies.spatial.symbols.clone();
        }
        if !discovered_cycles.is_empty() {
            cfg.strategies.triangular.cycles = discovered_cycles.clone();
        }
        cfg.strategies.spatial.enabled = has_spatial;
        cfg.strategies.funding.enabled = has_funding;
        cfg.strategies.triangular.enabled = has_tri;
        cfg.strategies.dislocation.enabled = has_dislocation;

        if let Some(ref rt) = rt_opt {
            cfg.execution_mode = if rt.execution_mode.eq_ignore_ascii_case("live") {
                crate::config::ExecutionMode::Live
            } else {
                crate::config::ExecutionMode::Paper
            };
            cfg.feed_mode = match rt.feed_mode.to_lowercase().as_str() {
                "simulated" | "sim" => crate::config::FeedMode::Simulated,
                "live" => crate::config::FeedMode::Live,
                _ => crate::config::FeedMode::HybridAuto,
            };
            cfg.strategies.spatial.min_net_spread_bps = rt.spatial_min_net_spread_bps;
            cfg.strategies.spatial.target_notional_usd = rt.spatial_target_notional_usd;
            cfg.strategies.spatial.slippage_buffer_bps = rt.spatial_slippage_buffer_bps;
            cfg.strategies.funding.min_funding_rate_bps = rt.funding_min_rate_bps;
            cfg.strategies.funding.min_annualized_yield_pct = rt.funding_min_apr_pct;
            cfg.strategies.funding.target_notional_usd = rt.funding_target_notional_usd;
            cfg.strategies.triangular.min_net_profit_bps = rt.triangular_min_net_profit_bps;
            cfg.strategies.triangular.target_notional_usd = rt.triangular_target_notional_usd;
            cfg.strategies.dislocation.min_dislocation_bps = rt.dislocation_min_bps;
            cfg.strategies.dislocation.target_notional_usd = rt.dislocation_target_notional_usd;
            for vf in &rt.venue_fees {
                let slot = match vf.exchange {
                    ExchangeId::Binance => &mut cfg.exchanges.binance,
                    ExchangeId::Okx => &mut cfg.exchanges.okx,
                    ExchangeId::Bybit => &mut cfg.exchanges.bybit,
                    ExchangeId::Astralx => &mut cfg.exchanges.astralx,
                    ExchangeId::Hotcoin => &mut cfg.exchanges.hotcoin,
                    ExchangeId::Hyperliquid => &mut cfg.exchanges.hyperliquid,
                };
                slot.maker_fee_bps = vf.spot_maker_bps;
                slot.taker_fee_bps = vf.spot_taker_bps;
                slot.perp_maker_fee_bps = Some(vf.perp_maker_bps);
                slot.perp_taker_fee_bps = vf.perp_taker_bps;
                slot.set_symbol_overrides(&vf.symbol_overrides);
            }
        } else {
            if let Some(sp) = leased_spatial_spread_override {
                cfg.strategies.spatial.min_net_spread_bps = sp;
            }
            if let Some(nt) = leased_spatial_notional_override {
                cfg.strategies.spatial.target_notional_usd = nt;
            }
            if let Some(tsp) = leased_tri_spread_override {
                cfg.strategies.triangular.min_net_profit_bps = tsp;
            }
        }

        cfg.risk.max_order_notional_usd = quota.max_order_notional_usd;
        cfg.risk.max_total_exposure_usd = quota.allocated_exposure_quota_usd;
        cfg.risk.max_daily_drawdown_usd = quota.allocated_drawdown_budget_usd;
        Ok(())
    });

    if let Some(ref rt) = rt_opt {
        let is_live_rt = rt.execution_mode.eq_ignore_ascii_case("live");
        node.portfolio.set_live_mode_strict(is_live_rt);
        node.sync_instance_params(rt.instance_params.clone());
        hydrate_worker_portfolio_from_runtime_sync(node, rt, is_live_rt);
        node.sync_account_fee_overrides(rt.account_fee_overrides.clone());
        node.catalog.apply_wallet_overrides(&rt.wallet_overrides);
        node.apply_catalog_spec_overrides(&rt.catalog_spec_overrides);
        for ex in ExchangeId::ALL {
            node.risk_engine
                .set_venue_isolated(ex, rt.isolated_venues.contains(&ex));
        }
        let sub_creds = build_verified_sub_account_map(&rt.account_credentials);
        if preserve_existing_credentials {
            upsert_worker_default_credentials_preserving_existing(&node.credential_vault, rt);
            upsert_sub_accounts_preserving_existing(&node.credential_vault, &sub_creds);
        } else {
            sync_worker_credentials(&node.credential_vault, rt);
            node.credential_vault.sync_sub_accounts(sub_creds);
        }
        if is_live_rt && (!rt.verified_perps.is_empty() || !rt.verified_perp_accounts.is_empty()) {
            node.sync_verified_perps_with_accounts(
                rt.verified_perps.clone(),
                rt.verified_perp_accounts.clone(),
            );
        }
        node.trigger_background_leverage_sync_if_needed();
    } else if node.config_mgr.get().execution_mode == crate::config::ExecutionMode::Live {
        node.portfolio.set_live_mode_strict(true);
    }

    // 同步完凭证后，按当前节点实际承接的策略租约收敛行情订阅交易所；
    // Live 模式下无活跃租约或排空态时休眠全部 6 所 WS 连接，恢复任意未限定交易所租约（allowed_exchanges: []）时重新点亮非隔离交易所行情开关！
    let has_active_lease = !sync.drain_requested && sync.assigned_leases.iter().any(|l| l.enabled);
    let isolated_set: HashSet<ExchangeId> = node
        .risk_engine
        .status_snapshot()
        .isolated_venues
        .into_iter()
        .collect();
    if !has_active_lease {
        let _ = node.config_mgr.update_with(false, |cfg| {
            if cfg.feed_mode == crate::config::FeedMode::Live {
                cfg.exchanges.binance.enabled = false;
                cfg.exchanges.okx.enabled = false;
                cfg.exchanges.bybit.enabled = false;
                cfg.exchanges.hotcoin.enabled = false;
                cfg.exchanges.hyperliquid.enabled = false;
                cfg.exchanges.astralx.enabled = false;
            }
            Ok(())
        });
    } else if !any_unscoped_lease && !leased_exchanges.is_empty() {
        let mut active_exs = leased_exchanges;
        if active_exs.contains(&ExchangeId::Hyperliquid) {
            active_exs.insert(ExchangeId::Binance);
        }
        let has_ast_key = node.credential_vault.get().astralx_key.is_some()
            || !node
                .credential_vault
                .all_configured_accounts_for(ExchangeId::Astralx)
                .is_empty();
        let _ = node.config_mgr.update_with(false, |cfg| {
            let is_live_feed = cfg.feed_mode == crate::config::FeedMode::Live;
            cfg.exchanges.binance.enabled = active_exs.contains(&ExchangeId::Binance)
                && !isolated_set.contains(&ExchangeId::Binance);
            cfg.exchanges.okx.enabled =
                active_exs.contains(&ExchangeId::Okx) && !isolated_set.contains(&ExchangeId::Okx);
            cfg.exchanges.bybit.enabled = active_exs.contains(&ExchangeId::Bybit)
                && !isolated_set.contains(&ExchangeId::Bybit);
            cfg.exchanges.hotcoin.enabled = active_exs.contains(&ExchangeId::Hotcoin)
                && !isolated_set.contains(&ExchangeId::Hotcoin);
            cfg.exchanges.hyperliquid.enabled = active_exs.contains(&ExchangeId::Hyperliquid)
                && !isolated_set.contains(&ExchangeId::Hyperliquid);
            cfg.exchanges.astralx.enabled = active_exs.contains(&ExchangeId::Astralx)
                && !isolated_set.contains(&ExchangeId::Astralx)
                && (!is_live_feed || has_ast_key);
            Ok(())
        });
    } else {
        let has_ast_key = node.credential_vault.get().astralx_key.is_some()
            || !node
                .credential_vault
                .all_configured_accounts_for(ExchangeId::Astralx)
                .is_empty();
        let _ = node.config_mgr.update_with(false, |cfg| {
            let is_live_feed = cfg.feed_mode == crate::config::FeedMode::Live;
            cfg.exchanges.binance.enabled = !isolated_set.contains(&ExchangeId::Binance);
            cfg.exchanges.okx.enabled = !isolated_set.contains(&ExchangeId::Okx);
            cfg.exchanges.bybit.enabled = !isolated_set.contains(&ExchangeId::Bybit);
            cfg.exchanges.hotcoin.enabled = !isolated_set.contains(&ExchangeId::Hotcoin);
            cfg.exchanges.hyperliquid.enabled = !isolated_set.contains(&ExchangeId::Hyperliquid);
            cfg.exchanges.astralx.enabled =
                !isolated_set.contains(&ExchangeId::Astralx) && (!is_live_feed || has_ast_key);
            Ok(())
        });
    }

    let target_shards = rt_opt.as_ref().and_then(|rt| rt.target_worker_shards);
    node.rebuild_shard_index_with_target_shards(
        &active_syms_vec,
        &strategy_bindings,
        target_shards,
    );
    if let Some(ref gov_sync) = rt_opt.as_ref().and_then(|rt| rt.subscription_governor.clone()) {
        node.apply_subscription_governor_sync(gov_sync);
    }
    node.sync_remote_kill_switch(quota.global_kill_switch, quota.global_kill_reason.clone());

    let should_pause = sync.drain_requested
        || quota.global_trading_paused
        || quota.global_kill_switch
        || sync.assigned_leases.is_empty();
    if sync.drain_requested {
        node.set_escape_exits_allowed(true);
        node.spawn_immediate_resting_order_cancel(None);
    }
    node.set_new_entries_paused(should_pause || hold_new_entries_paused);

    // 若管控面广播了专职 `arb-data-node` 晋升的新一代 GBDT 模型，则校验 OOS 门禁后纯内存无锁热切换（零本地 Parquet/JSON 落盘）。
    if let Some(ref rt) = sync.runtime_config {
        if rt.promoted_gbdt_generation > node.active_gbdt_generation() {
            if let Some(ref model_json) = rt.promoted_gbdt_model_json {
                match crate::quant::ml_trainer::QuantGbdtModel::from_json_str(model_json) {
                    Ok(model) => {
                        if let Err(err) = node.quant_engine.apply_promoted_gbdt_model(model) {
                            warn!(error = %err, "广播 GBDT 模型未通过 OOS 门禁复核，拒绝热加载");
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, "广播 GBDT 模型 JSON 解析或 DAG 拓扑校验失败");
                    }
                }
            }
        }
    }

    let is_live_exec = node.config_mgr.get().execution_mode == crate::config::ExecutionMode::Live;
    if !is_live_exec && !should_pause && !sync.pending_sim_scenarios.is_empty() {
        node.risk_engine.clear_cooldown();
        for sc in &sync.pending_sim_scenarios {
            match sc.as_str() {
                "spatial" => node.sim_controller.inject(
                    InjectedScenario::SpatialDislocation {
                        symbol: "ETH/USDT".to_string(),
                        cheap_exchange: ExchangeId::Binance,
                        rich_exchange: ExchangeId::Bybit,
                        spread_bps: dec!(38),
                    },
                    1_600,
                ),
                "funding" => node.sim_controller.inject(
                    InjectedScenario::FundingSpike {
                        symbol: "SOL/USDT".to_string(),
                        exchange: ExchangeId::Okx,
                        funding_rate_bps: dec!(6.8),
                    },
                    2_000,
                ),
                "triangular" => node.sim_controller.inject(
                    InjectedScenario::TriangularDislocation {
                        exchange: ExchangeId::Binance,
                        cross_symbol: "ETH/BTC".to_string(),
                        discount_bps: dec!(45),
                    },
                    1_600,
                ),
                "rollback" => node.arm_rollback_drill(),
                "frozen_wallet_trap" => node.sim_controller.inject(
                    InjectedScenario::SpatialDislocation {
                        symbol: "ETH/USDT".to_string(),
                        cheap_exchange: ExchangeId::Binance,
                        rich_exchange: ExchangeId::Okx,
                        spread_bps: dec!(220),
                    },
                    2_000,
                ),
                "wick_sniper" => node.sim_controller.inject(
                    InjectedScenario::WickDislocation {
                        symbol: "SOL/USDT".to_string(),
                        target_exchange: ExchangeId::Astralx,
                        wick_drop_bps: dec!(320),
                    },
                    2_200,
                ),
                _ => {}
            }
        }
    }
}

/// 解析交易所默认主账户池对应的权威同步水位（优先取 `primary-*` / `venue-default` 主账户，否则取该交易所首个水合账户）。
fn resolve_exchange_primary_sync_accounts(
    hydrated_accounts: &[crate::types::HydratedAccountBalance],
) -> HashMap<ExchangeId, (String, i64)> {
    let mut primary_by_ex: HashMap<ExchangeId, (String, i64)> = HashMap::new();
    for acct in hydrated_accounts {
        let norm = acct.account_id.trim().to_ascii_lowercase();
        let is_preferred_primary = norm.starts_with("primary-") || norm == "venue-default";
        match primary_by_ex.get(&acct.exchange) {
            None => {
                primary_by_ex.insert(acct.exchange, (norm, acct.synced_at_ms));
            }
            Some((existing_norm, _))
                if is_preferred_primary
                    && !(existing_norm.starts_with("primary-")
                        || existing_norm == "venue-default") =>
            {
                primary_by_ex.insert(acct.exchange, (norm, acct.synced_at_ms));
            }
            _ => {}
        }
    }
    primary_by_ex
}

/// 构造单个子账户的永续仓位水合明细：优先使用交易所显式上报的 `perp_used_margins_usd`，
/// 若交易所未报单仓位保证金明细，则将 `(perp_wallet_balance_usd - perp_collateral_usd).max(ZERO) - explicit_sum`
/// 按各未归因仓位名义价值占比精确分摊回推（尾差归入最后一笔，保证总占用保证金 `1:1` 守恒）。
fn build_hydrated_perp_position_details(
    node: &WorkerExecutionNode,
    acct: &crate::types::HydratedAccountBalance,
) -> HashMap<String, arb_state::portfolio::HydratedPerpPositionDetail> {
    use rust_decimal::Decimal;

    let mut raw_entries: Vec<(String, Decimal, Option<Decimal>, Option<Decimal>)> = Vec::new();
    let mut explicit_margin_sum = Decimal::ZERO;
    for (s, &q) in &acct.perp_positions {
        let sym_up = s.to_ascii_uppercase();
        let entry_px = acct
            .perp_entry_prices
            .get(s)
            .copied()
            .or_else(|| acct.perp_entry_prices.get(&sym_up).copied())
            .filter(|&p| p > Decimal::ZERO);
        let explicit_margin = if q.is_zero() {
            Some(Decimal::ZERO)
        } else {
            acct.perp_used_margins_usd
                .get(s)
                .copied()
                .or_else(|| acct.perp_used_margins_usd.get(&sym_up).copied())
                .filter(|&m| m > Decimal::ZERO)
        };
        if let Some(m) = explicit_margin {
            explicit_margin_sum += m;
        }
        raw_entries.push((s.clone(), q, entry_px, explicit_margin));
    }

    let raw_quote_spot = acct
        .spot_balances
        .get("USDT")
        .copied()
        .unwrap_or(Decimal::ZERO)
        + acct
            .spot_balances
            .get("USDC")
            .copied()
            .unwrap_or(Decimal::ZERO);
    let total_cash_basis = if acct.exchange.has_physically_isolated_perp_wallet() {
        acct.perp_wallet_balance_usd.unwrap_or(Decimal::ZERO)
    } else if raw_quote_spot > Decimal::ZERO {
        raw_quote_spot
    } else {
        acct.perp_wallet_balance_usd.unwrap_or(Decimal::ZERO)
    };
    let implied_total_used_margin =
        (total_cash_basis - acct.perp_collateral_usd).max(Decimal::ZERO);
    let unattributed_pool = (implied_total_used_margin - explicit_margin_sum).max(Decimal::ZERO);

    let mut unattributed_notionals: Vec<(usize, Decimal)> = Vec::new();
    let mut unattributed_notional_sum = Decimal::ZERO;
    if unattributed_pool > Decimal::ZERO {
        for (idx, (sym, qty, entry_px, explicit_margin)) in raw_entries.iter().enumerate() {
            if explicit_margin.is_some() || qty.is_zero() {
                continue;
            }
            let ref_px = entry_px
                .or_else(|| {
                    node.store
                        .get_book(acct.exchange, sym, crate::types::InstrumentType::Perp)
                        .and_then(|b| b.mid_price())
                        .filter(|&p| p > Decimal::ZERO)
                })
                .unwrap_or(Decimal::ONE);
            let notional = node
                .store
                .quote_to_usd(sym, qty.abs() * ref_px)
                .max(Decimal::ZERO);
            if notional > Decimal::ZERO {
                unattributed_notional_sum += notional;
                unattributed_notionals.push((idx, notional));
            }
        }
    }

    if unattributed_pool > Decimal::ZERO && unattributed_notional_sum > Decimal::ZERO {
        let mut allocated_so_far = Decimal::ZERO;
        let last_pos = unattributed_notionals.len().saturating_sub(1);
        for (pos_idx, (entry_idx, notional)) in unattributed_notionals.into_iter().enumerate() {
            let share = if pos_idx == last_pos {
                (unattributed_pool - allocated_so_far).max(Decimal::ZERO)
            } else {
                let piece = ((unattributed_pool * notional) / unattributed_notional_sum).round_dp(8);
                allocated_so_far += piece;
                piece
            };
            raw_entries[entry_idx].3 = Some(share);
        }
    }

    raw_entries
        .into_iter()
        .map(|(sym, signed_qty, entry_price, used_margin_usd)| {
            (
                sym,
                arb_state::portfolio::HydratedPerpPositionDetail {
                    signed_qty,
                    entry_price,
                    used_margin_usd,
                },
            )
        })
        .collect()
}

/// 将 `arb-reconciler -> arb-control-plane` 下发的真实交易所现货余额与子账户现货/合约保证金/净头寸快照水合进本地 `AccountPortfolio`（彻底废除实盘 `$50,000` 仿真默认余额！）。
fn hydrate_worker_portfolio_from_runtime_sync(
    node: &WorkerExecutionNode,
    rt: &crate::types::WorkerRuntimeConfigSync,
    is_live_rt: bool,
) {
    node.sync_validation_store(rt.validation_store.clone());
    let primary_by_ex = resolve_exchange_primary_sync_accounts(&rt.hydrated_accounts);

    for (&exchange, bal_tree) in &rt.exchange_spot_balances {
        let default_fence_key = ("venue-default".to_string(), exchange);
        let primary_sync_ts = primary_by_ex.get(&exchange).map(|(_, ts)| *ts).unwrap_or(0);
        if let Some(fence_ts) = node
            .wal_recovery_fence_ts
            .get(&default_fence_key)
            .map(|v| *v.value())
        {
            if primary_sync_ts > fence_ts {
                node.wal_recovery_fence_ts.remove(&default_fence_key);
            } else {
                continue;
            }
        }
        let map: HashMap<String, rust_decimal::Decimal> =
            bal_tree.iter().map(|(a, &q)| (a.clone(), q)).collect();
        node.portfolio.replace_exchange_spot_balances(exchange, map);
    }

    let mut aggregated_ex_order_fills: HashMap<
        ExchangeId,
        std::collections::BTreeMap<String, rust_decimal::Decimal>,
    > = HashMap::new();

    for acct in &rt.hydrated_accounts {
        let acc_norm = acct.account_id.trim().to_ascii_lowercase();
        let is_exchange_primary = primary_by_ex
            .get(&acct.exchange)
            .is_some_and(|(p_norm, _)| *p_norm == acc_norm);
        let account_key = (acc_norm.clone(), acct.exchange);
        if let Some(fence_ts) = node
            .wal_recovery_fence_ts
            .get(&account_key)
            .map(|v| *v.value())
        {
            if acct.synced_at_ms > fence_ts {
                node.wal_recovery_fence_ts.remove(&account_key);
            } else {
                // 权威对账快照尚早于本节点启动期 Crash-WAL 补齐或补平时刻：保留本地精确恢复后的 `AccountPortfolio`，等待下一轮新快照接管！
                continue;
            }
        }
        if is_exchange_primary {
            let default_fence_key = ("venue-default".to_string(), acct.exchange);
            if let Some(fence_ts) = node
                .wal_recovery_fence_ts
                .get(&default_fence_key)
                .map(|v| *v.value())
            {
                if acct.synced_at_ms > fence_ts {
                    node.wal_recovery_fence_ts.remove(&default_fence_key);
                } else {
                    continue;
                }
            }
            node.hydrated_exchange_sync_ts
                .insert(acct.exchange, acct.synced_at_ms);
        }
        if !acc_norm.is_empty() {
            node.hydrated_account_sync_ts
                .insert(account_key.clone(), acct.synced_at_ms);
            node.hydrated_account_order_fills
                .insert(account_key, acct.synced_order_filled_qty.clone());
        }
        if acct.synced_at_ms > 0 && !acct.synced_order_filled_qty.is_empty() {
            let ex_entry = aggregated_ex_order_fills.entry(acct.exchange).or_default();
            for (k, &qty) in &acct.synced_order_filled_qty {
                ex_entry
                    .entry(k.clone())
                    .and_modify(|prev| *prev = (*prev).max(qty))
                    .or_insert(qty);
            }
        }
        let mut spot_map: HashMap<String, rust_decimal::Decimal> = acct
            .spot_balances
            .iter()
            .map(|(a, &q)| (a.trim().to_ascii_uppercase(), q))
            .collect();
        let perp_details = build_hydrated_perp_position_details(node, acct);

        let uses_isolated_perp_wallet = acct.exchange.has_physically_isolated_perp_wallet();
        if uses_isolated_perp_wallet {
            node.portfolio
                .replace_account_spot_balances(&acct.account_id, acct.exchange, spot_map);
            node.portfolio.replace_account_perp_collateral(
                &acct.account_id,
                acct.exchange,
                acct.perp_collateral_usd,
            );
        } else {
            // 统一保证金现金池（OKX / Bybit UTA）：
            // 1) 总占用保证金同时覆盖逐仓/全仓明细和与组合保证金账户级 `implied_total_used_margin`（`totalPositionIM` / `imr`）；
            // 2) 每笔仓位占用保证金优先从对应结算稳定币（`*/USDC -> USDC`、`*/USDT -> USDT`）扣减，不足或未归属组合保证金差额再溢出扣减另一稳定币。
            let raw_quote_spot = spot_map
                .get("USDT")
                .copied()
                .unwrap_or(rust_decimal::Decimal::ZERO)
                + spot_map
                    .get("USDC")
                    .copied()
                    .unwrap_or(rust_decimal::Decimal::ZERO);
            let total_cash_basis = if raw_quote_spot > rust_decimal::Decimal::ZERO {
                raw_quote_spot
            } else {
                acct.perp_wallet_balance_usd
                    .unwrap_or(rust_decimal::Decimal::ZERO)
            };
            let implied_total_used_margin =
                (total_cash_basis - acct.perp_collateral_usd).max(rust_decimal::Decimal::ZERO);
            let mut usdt_pos_margin = rust_decimal::Decimal::ZERO;
            let mut usdc_pos_margin = rust_decimal::Decimal::ZERO;
            for (sym, detail) in &perp_details {
                let Some(m) = detail
                    .used_margin_usd
                    .filter(|&m| m > rust_decimal::Decimal::ZERO)
                else {
                    continue;
                };
                if crate::types::split_symbol(sym)
                    .is_some_and(|(_, q)| q.eq_ignore_ascii_case("USDC"))
                {
                    usdc_pos_margin += m;
                } else {
                    usdt_pos_margin += m;
                }
            }
            let pos_margin_sum = usdt_pos_margin + usdc_pos_margin;
            let total_used_margin = pos_margin_sum.max(implied_total_used_margin);
            let unattributed_extra =
                (total_used_margin - pos_margin_sum).max(rust_decimal::Decimal::ZERO);
            if raw_quote_spot > rust_decimal::Decimal::ZERO {
                let mut rem_spill = unattributed_extra;
                for (quote_key, target_margin) in
                    [("USDC", usdc_pos_margin), ("USDT", usdt_pos_margin)]
                {
                    if target_margin <= rust_decimal::Decimal::ZERO {
                        continue;
                    }
                    let deducted = if let Some(bal) = spot_map.get_mut(quote_key) {
                        let d = (*bal).min(target_margin);
                        *bal -= d;
                        d
                    } else {
                        rust_decimal::Decimal::ZERO
                    };
                    rem_spill += (target_margin - deducted).max(rust_decimal::Decimal::ZERO);
                }
                for quote_key in ["USDT", "USDC"] {
                    if rem_spill <= rust_decimal::Decimal::ZERO {
                        break;
                    }
                    if let Some(bal) = spot_map.get_mut(quote_key) {
                        let deduct = (*bal).min(rem_spill);
                        *bal -= deduct;
                        rem_spill -= deduct;
                    }
                }
                spot_map.retain(|_, &mut v| v > rust_decimal::Decimal::ZERO);
            } else if acct.perp_collateral_usd > rust_decimal::Decimal::ZERO
                && acct
                    .perp_wallet_balance_usd
                    .is_none_or(|wb| wb > rust_decimal::Decimal::ZERO)
            {
                spot_map.insert("USDT".to_string(), acct.perp_collateral_usd);
            }
            node.portfolio
                .clear_account_perp_collateral(&acct.account_id, acct.exchange);
            node.portfolio
                .replace_account_spot_balances(&acct.account_id, acct.exchange, spot_map);
        }
        node.portfolio.replace_account_perp_positions_with_details(
            &acct.account_id,
            acct.exchange,
            perp_details,
        );
    }
    for (ex, ex_fills) in aggregated_ex_order_fills {
        node.hydrated_exchange_order_fills.insert(ex, ex_fills);
    }
    if is_live_rt && !rt.live_perp_positions.is_empty() {
        let unfenced_live_perps: Vec<_> = rt
            .live_perp_positions
            .iter()
            .filter(|(ex, _, _)| {
                !node
                    .wal_recovery_fence_ts
                    .iter()
                    .any(|entry| entry.key().1 == *ex)
            })
            .cloned()
            .collect();
        if !unfenced_live_perps.is_empty() {
            node.portfolio
                .sync_live_perp_positions(&unfenced_live_perps);
            let lifecycle_syms = node.active_lifecycle_leased_symbols();
            let scoped_pairs: Vec<_> = rt
                .funding_perp_pairs
                .iter()
                .filter(|(sym, _, _, _)| lifecycle_syms.contains(sym))
                .cloned()
                .collect();
            node.position_mgr.reconcile_from_live_perp_positions(
                &unfenced_live_perps,
                &node.store,
                &scoped_pairs,
            );
            latch_asymmetric_adl_pauses(node);
        }
    }
}

fn build_verified_sub_account_map(
    raw: &std::collections::BTreeMap<String, crate::types::LeasedAccountCredentials>,
) -> HashMap<String, crate::execution::live::SubAccountCredential> {
    raw.iter()
        .filter(|(_, c)| {
            c.validate_worker_trading_scope().is_ok()
                && !(c.exchange == ExchangeId::Hyperliquid
                    && crate::types::is_hyperliquid_l1_master_private_key(&c.api_key, &c.api_secret))
        })
        .map(|(acc_id, c)| {
            (
                acc_id.clone(),
                crate::execution::live::SubAccountCredential {
                    account_id: c.account_id.clone(),
                    exchange: c.exchange,
                    is_testnet: c.is_testnet,
                    api_key: c.api_key.clone(),
                    api_secret: c.api_secret.clone(),
                    passphrase: c.passphrase.clone(),
                    clock_offset_ms: c.clock_offset_ms,
                },
            )
        })
        .collect()
}

fn upsert_sub_accounts_preserving_existing(
    vault: &crate::execution::live::CredentialVault,
    incoming: &HashMap<String, crate::execution::live::SubAccountCredential>,
) {
    if incoming.is_empty() {
        return;
    }
    let mut merged: HashMap<String, crate::execution::live::SubAccountCredential> = vault
        .list_sub_accounts()
        .into_iter()
        .map(|c| (c.account_id.clone(), c))
        .collect();
    for (k, v) in incoming {
        merged.insert(k.clone(), v.clone());
    }
    vault.sync_sub_accounts(merged);
}

fn upsert_worker_default_credentials_preserving_existing(
    vault: &crate::execution::live::CredentialVault,
    rt: &crate::types::WorkerRuntimeConfigSync,
) {
    use crate::execution::live::UpdateCredentialsPayload;
    vault.update(UpdateCredentialsPayload {
        binance_key: rt.binance_key.clone(),
        binance_secret: rt.binance_secret.clone(),
        okx_key: rt.okx_key.clone(),
        okx_secret: rt.okx_secret.clone(),
        okx_passphrase: rt.okx_passphrase.clone(),
        bybit_key: rt.bybit_key.clone(),
        bybit_secret: rt.bybit_secret.clone(),
        astralx_key: rt.astralx_key.clone(),
        astralx_secret: rt.astralx_secret.clone(),
        hotcoin_key: rt.hotcoin_key.clone(),
        hotcoin_secret: rt.hotcoin_secret.clone(),
        hyperliquid_key: rt.hyperliquid_key.clone(),
        hyperliquid_secret: rt.hyperliquid_secret.clone(),
        clear_exchange: None,
    });
}

/// 在 `RevokeStrategyLease` / `UnwindPositions` 控制撤单平仓指令执行完成后，同步擦除所有已收回租约的默认池密钥与子账户内存私钥（空字典同样 100% 清零）。
pub(super) fn finalize_authoritative_credential_purge(
    node: &WorkerExecutionNode,
    rt_opt: Option<&crate::types::WorkerRuntimeConfigSync>,
    meta_creds: &HashMap<String, crate::execution::live::SubAccountCredential>,
) {
    let Some(rt) = rt_opt else {
        return;
    };
    sync_worker_credentials(&node.credential_vault, rt);
    let mut authoritative_subs = build_verified_sub_account_map(&rt.account_credentials);
    for (k, v) in meta_creds {
        authoritative_subs.entry(k.clone()).or_insert_with(|| v.clone());
    }
    node.credential_vault.sync_sub_accounts(authoritative_subs);

    let has_ast_key = node.credential_vault.get().astralx_key.is_some()
        || !node
            .credential_vault
            .all_configured_accounts_for(ExchangeId::Astralx)
            .is_empty();
    if !has_ast_key {
        let _ = node.config_mgr.update_with(false, |cfg| {
            if cfg.feed_mode == crate::config::FeedMode::Live {
                cfg.exchanges.astralx.enabled = false;
            }
            Ok(())
        });
    }
}

/// 将管理控制面下发的各交易所密钥状态同步至工作节点内存 `CredentialVault`，支持新增、替换与清空实时生效。
fn sync_worker_credentials(
    vault: &crate::execution::live::CredentialVault,
    rt: &crate::types::WorkerRuntimeConfigSync,
) {
    use crate::execution::live::UpdateCredentialsPayload;

    let clear_if_absent = |ex: ExchangeId, has_remote: bool, env_var: &str| {
        if !has_remote && std::env::var(env_var).map_or(true, |v| v.trim().is_empty()) {
            vault.update(UpdateCredentialsPayload {
                clear_exchange: Some(ex),
                ..Default::default()
            });
        }
    };

    clear_if_absent(
        ExchangeId::Binance,
        rt.binance_key.is_some(),
        "BINANCE_API_KEY",
    );
    clear_if_absent(ExchangeId::Okx, rt.okx_key.is_some(), "OKX_API_KEY");
    clear_if_absent(ExchangeId::Bybit, rt.bybit_key.is_some(), "BYBIT_API_KEY");
    clear_if_absent(
        ExchangeId::Astralx,
        rt.astralx_key.is_some(),
        "ASTRALX_API_KEY",
    );
    clear_if_absent(
        ExchangeId::Hotcoin,
        rt.hotcoin_key.is_some(),
        "HOTCOIN_API_KEY",
    );
    clear_if_absent(
        ExchangeId::Hyperliquid,
        rt.hyperliquid_secret.is_some(),
        "HYPERLIQUID_PRIVATE_KEY",
    );

    vault.update(UpdateCredentialsPayload {
        binance_key: rt.binance_key.clone(),
        binance_secret: rt.binance_secret.clone(),
        okx_key: rt.okx_key.clone(),
        okx_secret: rt.okx_secret.clone(),
        okx_passphrase: rt.okx_passphrase.clone(),
        bybit_key: rt.bybit_key.clone(),
        bybit_secret: rt.bybit_secret.clone(),
        astralx_key: rt.astralx_key.clone(),
        astralx_secret: rt.astralx_secret.clone(),
        hotcoin_key: rt.hotcoin_key.clone(),
        hotcoin_secret: rt.hotcoin_secret.clone(),
        hyperliquid_key: rt.hyperliquid_key.clone(),
        hyperliquid_secret: rt.hyperliquid_secret.clone(),
        clear_exchange: None,
    });
}

#[cfg(test)]
mod leverage_tests {
    use super::*;
    use crate::types::{NodeRiskQuota, WorkerNodeStatus, WorkerRuntimeConfigSync};
    use serde_json::json;

    /// 校验新旧控制面心跳的兼容性，只有实盘响应可授予合约开仓权限。
    #[test]
    fn only_live_heartbeats_supply_verified_contracts() {
        let sync = WorkerCommandSyncResponse {
            ok: true,
            node_id: "test-worker".into(),
            status: WorkerNodeStatus::Online,
            config_version: 1,
            node_lease_epoch: 1,
            lease_expires_at_ms: i64::MAX,
            lease_ttl_remaining_ms: 6_000,
            drain_requested: false,
            risk_quota: NodeRiskQuota::default(),
            assigned_leases: vec![],
            pending_sim_scenarios: vec![],
            control_commands: vec![],
            runtime_config: Some(WorkerRuntimeConfigSync {
                execution_mode: "live".into(),
                ..Default::default()
            }),
        };
        let mut raw = serde_json::to_value(sync).unwrap();
        assert!(parse_sync_response_metadata(raw.clone()).unwrap().1.verified_perps.is_empty());
        raw["runtime_config"]["verified_perps"] = json!([["funding","binance","ATOM/USDT"]]);
        let (_, live) = parse_sync_response_metadata(raw.clone()).unwrap();
        assert_eq!(live.verified_perps, vec![("funding".into(), ExchangeId::Binance, "ATOM/USDT".into())]);
        // 实盘空仓（无论字段为空数组或被旧版控制面省略）都必须显式返回 Some(vec![]) 以清空工作节点幽灵额度占用
        assert_eq!(live.live_perp_positions, Some(vec![]));
        raw["runtime_config"]["execution_mode"] = json!("paper");
        let (_, paper) = parse_sync_response_metadata(raw).unwrap();
        assert!(paper.verified_perps.is_empty());
        assert_eq!(paper.live_perp_positions, None);
    }
}
