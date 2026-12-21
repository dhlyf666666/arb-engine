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
    }
    for cred in meta.account_credentials.values_mut() {
        open_str(&mut cred.api_secret);
        open_str(&mut cred.passphrase);
    }
}

/// 应用最新预算、暂停新单状态、子账户凭据与真实持仓，最后发布本轮合约开仓授权。
pub(super) fn apply_synced_control_metadata(node: &WorkerExecutionNode, meta: SyncedControlMetadata) {
    node.sync_lease_loss_budgets(meta.loss_budgets, node.outbox.is_empty());
    node.sync_lease_capital_limits(meta.capital_limits);
    node.sync_paused_new_order_instances(meta.paused_new_orders);
    node.sync_lease_claimed_accounts(meta.claimed_accounts);
    node.credential_vault
        .sync_sub_accounts(meta.account_credentials);
    if let Some(pos_list) = meta.live_perp_positions {
        node.portfolio.sync_live_perp_positions(&pos_list);
        let lifecycle_syms = node.active_lifecycle_leased_symbols();
        let scoped_funding_pairs: Vec<_> = meta
            .funding_perp_pairs
            .into_iter()
            .filter(|(sym, _, _, _)| lifecycle_syms.contains(sym))
            .collect();
        node.position_mgr.reconcile_from_live_perp_positions(
            &pos_list,
            &node.store,
            &scoped_funding_pairs,
        );
        latch_asymmetric_adl_pauses(node);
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
    apply_control_plane_sync_with_fence_hold(node, sync, false);
}

/// 同步管控面运行时配置；当 `hold_new_entries_paused == true` 时在启动 Crash-WAL 恢复与控制指令执行完毕前全程保持新单围栏闭合（零微秒竞态窗口）。
pub(super) fn apply_control_plane_sync_with_fence_hold(
    node: &WorkerExecutionNode,
    sync: &WorkerCommandSyncResponse,
    hold_new_entries_paused: bool,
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
        hydrate_worker_portfolio_from_runtime_sync(node, rt, is_live_rt);
        node.sync_account_fee_overrides(rt.account_fee_overrides.clone());
        node.catalog.apply_wallet_overrides(&rt.wallet_overrides);
        for ex in ExchangeId::ALL {
            node.risk_engine
                .set_venue_isolated(ex, rt.isolated_venues.contains(&ex));
        }
        sync_worker_credentials(&node.credential_vault, rt);
        if !rt.account_credentials.is_empty() {
            let sub_creds: HashMap<String, crate::execution::live::SubAccountCredential> = rt
                .account_credentials
                .iter()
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
                .collect();
            node.credential_vault.sync_sub_accounts(sub_creds);
        }
        if is_live_rt && (!rt.verified_perps.is_empty() || !rt.verified_perp_accounts.is_empty()) {
            node.sync_verified_perps_with_accounts(
                rt.verified_perps.clone(),
                rt.verified_perp_accounts.clone(),
            );
        }
    } else if node.config_mgr.get().execution_mode == crate::config::ExecutionMode::Live {
        node.portfolio.set_live_mode_strict(true);
    }

    // 同步完凭证后，按当前节点实际承接的策略租约收敛行情订阅交易所；
    // Live 模式下无活跃租约或排空态时休眠全部 6 所 WS 连接，避免空跑 Worker 占用同 IP 配额。
    let has_active_lease = !sync.drain_requested && sync.assigned_leases.iter().any(|l| l.enabled);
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
        let has_ast_key = node.credential_vault.get().astralx_key.is_some();
        let _ = node.config_mgr.update_with(false, |cfg| {
            let is_live_feed = cfg.feed_mode == crate::config::FeedMode::Live;
            cfg.exchanges.binance.enabled = active_exs.contains(&ExchangeId::Binance);
            cfg.exchanges.okx.enabled = active_exs.contains(&ExchangeId::Okx);
            cfg.exchanges.bybit.enabled = active_exs.contains(&ExchangeId::Bybit);
            cfg.exchanges.hotcoin.enabled = active_exs.contains(&ExchangeId::Hotcoin);
            cfg.exchanges.hyperliquid.enabled = active_exs.contains(&ExchangeId::Hyperliquid);
            cfg.exchanges.astralx.enabled =
                active_exs.contains(&ExchangeId::Astralx) && (!is_live_feed || has_ast_key);
            Ok(())
        });
    }

    node.rebuild_shard_index(&active_syms_vec, &strategy_bindings);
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

/// 将 `arb-reconciler -> arb-control-plane` 下发的真实交易所现货余额与子账户现货/合约保证金/净头寸快照水合进本地 `AccountPortfolio`（彻底废除实盘 `$50,000` 仿真默认余额！）。
fn hydrate_worker_portfolio_from_runtime_sync(
    node: &WorkerExecutionNode,
    rt: &crate::types::WorkerRuntimeConfigSync,
    is_live_rt: bool,
) {
    node.sync_validation_store(rt.validation_store.clone());
    for (&exchange, bal_tree) in &rt.exchange_spot_balances {
        let map: HashMap<String, rust_decimal::Decimal> =
            bal_tree.iter().map(|(a, &q)| (a.clone(), q)).collect();
        node.portfolio.replace_exchange_spot_balances(exchange, map);
    }
    for acct in &rt.hydrated_accounts {
        let spot_map: HashMap<String, rust_decimal::Decimal> = acct
            .spot_balances
            .iter()
            .map(|(a, &q)| (a.clone(), q))
            .collect();
        let perp_map: HashMap<String, rust_decimal::Decimal> = acct
            .perp_positions
            .iter()
            .map(|(s, &q)| (s.clone(), q))
            .collect();
        node.portfolio
            .replace_account_spot_balances(&acct.account_id, acct.exchange, spot_map);
        node.portfolio.replace_account_perp_collateral(
            &acct.account_id,
            acct.exchange,
            acct.perp_collateral_usd,
        );
        node.portfolio
            .replace_account_perp_positions(&acct.account_id, acct.exchange, perp_map);
    }
    if is_live_rt && !rt.live_perp_positions.is_empty() {
        node.portfolio
            .sync_live_perp_positions(&rt.live_perp_positions);
        let lifecycle_syms = node.active_lifecycle_leased_symbols();
        let scoped_pairs: Vec<_> = rt
            .funding_perp_pairs
            .iter()
            .filter(|(sym, _, _, _)| lifecycle_syms.contains(sym))
            .cloned()
            .collect();
        node.position_mgr.reconcile_from_live_perp_positions(
            &rt.live_perp_positions,
            &node.store,
            &scoped_pairs,
        );
        latch_asymmetric_adl_pauses(node);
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
