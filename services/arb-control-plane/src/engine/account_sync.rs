//! 交易所账户密钥金库同步、区域/NTP 自动探测、实时钱包余额拉取与实仓账本同步服务。

use super::*;

impl ArbitrageEngine {
    /// 将账户注册表（`AccountRegistry`）中已启用的加密密钥及全部子账户同步至运行时内存 `CredentialVault`，支持后台保存或清空密钥后实时生效。
    pub fn sync_registry_credentials_to_vault(&self) {
        for ex in ExchangeId::ALL {
            let found = self
                .account_registry
                .primary_for_exchange(ex)
                .filter(|a| !a.encrypted_api_key.is_empty())
                .and_then(|a| {
                    self.account_registry
                        .decrypt_credentials(&a.account_id)
                        .ok()
                });
            let payload = Self::build_vault_sync_payload(ex, found);
            self.credential_vault.update(payload);
        }
        self.credential_vault
            .sync_sub_accounts(self.collect_active_subaccount_credentials());
    }

    fn collect_active_subaccount_credentials(
        &self,
    ) -> std::collections::HashMap<String, crate::execution::live::SubAccountCredential> {
        let is_live = self.config_mgr.get().execution_mode == ExecutionMode::Live;
        let mut sub_map = std::collections::HashMap::new();
        for acc in self.account_registry.list() {
            if !acc.enabled || !acc.has_api_credentials() {
                continue;
            }
            if (is_live || acc.environment == crate::accounts::AccountEnvironment::Mainnet)
                && !acc.is_zero_withdrawal_admitted_for_execution()
            {
                continue;
            }
            let Ok((api_key, api_secret, passphrase)) =
                self.account_registry.decrypt_credentials(&acc.account_id)
            else {
                continue;
            };
            sub_map.insert(
                acc.account_id.clone(),
                crate::execution::live::SubAccountCredential {
                    account_id: acc.account_id,
                    exchange: acc.exchange,
                    is_testnet: acc.environment
                        == crate::accounts::AccountEnvironment::ExchangeTestnet,
                    api_key,
                    api_secret,
                    passphrase,
                    clock_offset_ms: acc.clock_offset_ms,
                },
            );
        }
        sub_map
    }

    /// 组装单个交易所写入内存 `CredentialVault` 的更新或清空载荷（未配置环境变量兜底时清空内存旧密钥）。
    fn build_vault_sync_payload(
        ex: ExchangeId,
        found: Option<(String, String, String)>,
    ) -> crate::execution::live::UpdateCredentialsPayload {
        let mut payload = crate::execution::live::UpdateCredentialsPayload::default();
        match (ex, found) {
            (ExchangeId::Binance, Some((k, s, _))) => {
                payload.binance_key = Some(k);
                payload.binance_secret = Some(s);
            }
            (ExchangeId::Okx, Some((k, s, p))) => {
                payload.okx_key = Some(k);
                payload.okx_secret = Some(s);
                payload.okx_passphrase = Some(p);
            }
            (ExchangeId::Bybit, Some((k, s, _))) => {
                payload.bybit_key = Some(k);
                payload.bybit_secret = Some(s);
            }
            (ExchangeId::Astralx, Some((k, s, _))) => {
                payload.astralx_key = Some(k);
                payload.astralx_secret = Some(s).filter(|v| !v.trim().is_empty());
            }
            (ExchangeId::Hotcoin, Some((k, s, _))) => {
                payload.hotcoin_key = Some(k);
                payload.hotcoin_secret = Some(s);
            }
            (ExchangeId::Hyperliquid, Some((k, s, _))) => {
                payload.hyperliquid_key = Some(k);
                payload.hyperliquid_secret = Some(s);
            }
            (_, None) => {
                let env_var = match ex {
                    ExchangeId::Binance => "BINANCE_API_KEY",
                    ExchangeId::Okx => "OKX_API_KEY",
                    ExchangeId::Bybit => "BYBIT_API_KEY",
                    ExchangeId::Astralx => "ASTRALX_API_KEY",
                    ExchangeId::Hotcoin => "HOTCOIN_API_KEY",
                    ExchangeId::Hyperliquid => "HYPERLIQUID_PRIVATE_KEY",
                };
                if std::env::var(env_var).map_or(true, |v| v.trim().is_empty()) {
                    payload.clear_exchange = Some(ex);
                }
            }
        }
        payload
    }

    /// 解析指定交易所用于同步币种充提状态或鉴权行情目录的解密 API 凭证。
    pub fn resolve_venue_sync_credentials(
        &self,
        exchange: ExchangeId,
    ) -> Option<crate::catalog::sync::VenueSyncCredentials> {
        if let Some(acc) = self.account_registry.primary_for_exchange(exchange) {
            if !acc.encrypted_api_key.is_empty() {
                if let Ok((k, s, p)) = self.account_registry.decrypt_credentials(&acc.account_id) {
                    return Some(crate::catalog::sync::VenueSyncCredentials {
                        api_key: k,
                        api_secret: s,
                        passphrase: p,
                    });
                }
            }
        }
        let v = self.credential_vault.get();
        let (k, s, p) = match exchange {
            ExchangeId::Binance => (v.binance_key, v.binance_secret, None),
            ExchangeId::Okx => (v.okx_key, v.okx_secret, v.okx_passphrase),
            ExchangeId::Bybit => (v.bybit_key, v.bybit_secret, None),
            ExchangeId::Astralx => (v.astralx_key, v.astralx_secret, None),
            ExchangeId::Hotcoin => (v.hotcoin_key, v.hotcoin_secret, None),
            ExchangeId::Hyperliquid => (v.hyperliquid_key, v.hyperliquid_secret, None),
        };
        k.map(|api_key| crate::catalog::sync::VenueSyncCredentials {
            api_key,
            api_secret: s.unwrap_or_default(),
            passphrase: p.unwrap_or_default(),
        })
    }

    /// 合并 `AccountRegistry` 主账户加密密钥、全部活跃子账户凭据与全局 `CredentialVault` 回退密钥。
    pub fn build_effective_credential_vault(&self) -> CredentialVault {
        let non_empty = |s: String| {
            let t = s.trim().to_string();
            (!t.is_empty()).then_some(t)
        };
        let pick = |ex: ExchangeId| {
            self.resolve_venue_sync_credentials(ex).map_or(
                (None, None, None),
                |c| (non_empty(c.api_key), non_empty(c.api_secret), non_empty(c.passphrase)),
            )
        };
        let (bn_k, bn_s, _) = pick(ExchangeId::Binance);
        let (okx_k, okx_s, okx_p) = pick(ExchangeId::Okx);
        let (byb_k, byb_s, _) = pick(ExchangeId::Bybit);
        let (ast_k, ast_s, _) = pick(ExchangeId::Astralx);
        let (hot_k, hot_s, _) = pick(ExchangeId::Hotcoin);
        let (hl_k, hl_s, _) = pick(ExchangeId::Hyperliquid);
        let vault =
            CredentialVault::from_credentials(crate::execution::live::ExchangeCredentials {
                binance_key: bn_k,
                binance_secret: bn_s,
                okx_key: okx_k,
                okx_secret: okx_s,
                okx_passphrase: okx_p,
                bybit_key: byb_k,
                bybit_secret: byb_s,
                astralx_key: ast_k,
                astralx_secret: ast_s,
                hotcoin_key: hot_k,
                hotcoin_secret: hot_s,
                hyperliquid_key: hl_k,
                hyperliquid_secret: hl_s,
            });
        vault.sync_sub_accounts(self.collect_active_subaccount_credentials());
        vault
    }

    /// 结合在线多节点集群延迟与 HTTP 时间端点响应头，自动检测单个交易所账户的服务器时区与推荐地区。
    pub async fn probe_account_region(
        &self,
        account_id: &str,
    ) -> anyhow::Result<crate::accounts::AccountDiagnosticsReport> {
        let fleet_hint = self
            .account_registry
            .get(account_id)
            .and_then(|acc| self.fleet.lowest_rtt_region_for_exchange(acc.exchange));
        self.account_registry
            .run_diagnostics_with_fleet(account_id, fleet_hint)
            .await
    }

    /// 并发探测当前已注册的全部交易所账户，自动刷新服务器所在时区、推荐部署地区与时钟同步状态并广播最新快照。
    pub async fn auto_detect_all_accounts(&self) {
        let account_ids: Vec<String> = self
            .account_registry
            .list()
            .into_iter()
            .map(|a| a.account_id)
            .collect();
        let tasks = account_ids
            .iter()
            .map(|id| self.probe_account_region(id.as_str()));
        let _ = futures_util::future::join_all(tasks).await;
        self.publish_rcu_snapshot();
    }

    /// 并发刷新全部已启用实盘/测试网账户的只读密钥鉴权状态、同步主用费率至运行配置并广播最新快照（不受独立对账进程开关影响）。
    pub async fn refresh_all_accounts_credential_access(&self) {
        let accounts = self.account_registry.list();
        let tasks = accounts.iter().map(|account| {
            self.account_registry
                .refresh_credential_access(&account.account_id)
        });
        let _ = futures_util::future::join_all(tasks).await;
        self.sync_account_fees_to_runtime_and_workers();
        self.publish_rcu_snapshot();
    }

    /// 将各交易所主用账户的四维费率及币对级精准/成交校准覆盖同步进 `config_mgr.exchanges`；若有变更则立即唤醒 `< 5ms` 工作节点推送通道。
    pub fn sync_account_fees_to_runtime_and_workers(&self) -> bool {
        let mut updates = Vec::new();
        let cfg = self.config_mgr.get();
        for ex in ExchangeId::ALL {
            let Some(acc) = self.account_registry.primary_for_exchange(ex) else {
                continue;
            };
            let slot = cfg.exchanges.get(ex);
            let changed = slot.maker_fee_bps != acc.spot_maker_bps
                || slot.taker_fee_bps != acc.spot_taker_bps
                || slot.perp_maker_fee_bps != Some(acc.perp_maker_bps)
                || slot.perp_taker_fee_bps != acc.perp_taker_bps
                || !slot.matches_symbol_overrides(&acc.symbol_fee_overrides);
            if changed {
                updates.push((
                    ex,
                    acc.spot_maker_bps,
                    acc.spot_taker_bps,
                    acc.perp_maker_bps,
                    acc.perp_taker_bps,
                    acc.symbol_fee_overrides.clone(),
                ));
            }
        }
        if updates.is_empty() {
            return false;
        }
        let updated = self
            .config_mgr
            .update_with(false, |c| {
                for (ex, sm, st, pm, pt, overrides) in &updates {
                    let slot = match ex {
                        ExchangeId::Binance => &mut c.exchanges.binance,
                        ExchangeId::Okx => &mut c.exchanges.okx,
                        ExchangeId::Bybit => &mut c.exchanges.bybit,
                        ExchangeId::Astralx => &mut c.exchanges.astralx,
                        ExchangeId::Hotcoin => &mut c.exchanges.hotcoin,
                        ExchangeId::Hyperliquid => &mut c.exchanges.hyperliquid,
                    };
                    slot.maker_fee_bps = *sm;
                    slot.taker_fee_bps = *st;
                    slot.perp_maker_fee_bps = Some(*pm);
                    slot.perp_taker_fee_bps = *pt;
                    slot.set_symbol_overrides(overrides);
                }
                Ok(())
            })
            .is_ok();
        if updated {
            self.fleet.notify_control_change();
        }
        updated
    }

    /// 一次性将已配置完整密钥但误标为 `local_paper` 的账户归正为 `mainnet`，完成校时并逐一输出零明文密钥巡检报告。
    pub async fn promote_and_verify_mainnet_accounts(&self) -> serde_json::Value {
        let promoted_ids = self.account_registry.promote_credentialed_paper_accounts();
        self.auto_detect_all_accounts().await;
        let accounts = self.account_registry.list();
        let mut results = Vec::with_capacity(accounts.len());
        for acc in accounts {
            let active = acc.enabled
                && acc.environment != crate::accounts::AccountEnvironment::LocalPaper
                && acc.has_api_credentials();
            if !active {
                results.push(serde_json::json!({
                    "account_id": acc.account_id,
                    "label": acc.label,
                    "exchange": acc.exchange,
                    "environment": acc.environment,
                    "enabled": acc.enabled,
                    "has_api_credentials": acc.has_api_credentials(),
                    "skipped": true,
                }));
                continue;
            }
            let report = self
                .account_registry
                .verify_account_credential_report(&acc.account_id)
                .await;
            let refreshed = self.account_registry.get(&acc.account_id).unwrap_or(acc);
            match report {
                Some(r) => results.push(serde_json::json!({
                    "account_id": refreshed.account_id,
                    "label": refreshed.label,
                    "exchange": refreshed.exchange,
                    "environment": refreshed.environment,
                    "api_key_masked": refreshed.api_key_masked,
                    "clock_offset_ms": refreshed.clock_offset_ms,
                    "authenticated": r.authenticated,
                    "spot_ready": r.spot_ready,
                    "perp_ready": r.perp_ready,
                    "withdraw_enabled_warning": r.withdraw_enabled_warning,
                    "latency_ms": r.latency_ms,
                    "balance_summary": r.balance_summary,
                    "summary": r.summary,
                    "detail": r.detail,
                })),
                None => results.push(serde_json::json!({
                    "account_id": refreshed.account_id,
                    "exchange": refreshed.exchange,
                    "environment": refreshed.environment,
                    "skipped": true,
                })),
            }
        }
        self.publish_rcu_snapshot();
        serde_json::json!({
            "ok": true,
            "promoted_account_ids": promoted_ids,
            "accounts": results,
        })
    }

    /// 校时后并行同步余额和验证密钥访问，避免慢速鉴权推迟本轮持仓与风控同步。
    pub async fn sync_calibrated_accounts(&self) {
        self.auto_detect_all_accounts().await;
        tokio::join!(
            self.sync_live_exchange_balances(),
            self.refresh_all_accounts_credential_access()
        );
    }

    /// 同步所有已启用且配置了实盘/测试网密钥的交易所账户真实钱包余额；未配置有效账户的交易所余额在非演示模式下严格归零。
    pub async fn sync_live_exchange_balances(&self) {
        self.sync_live_exchange_balances_raw().await;
        let _ = self.evaluate_all_strategies_loss_protection().await;
    }

    pub(super) async fn sync_live_exchange_balances_raw(&self) {
        let cfg = self.config_mgr.get();
        let accounts = self.account_registry.list();
        let client = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(5))
            .timeout(std::time::Duration::from_millis(4500))
            .build()
            .unwrap_or_default();

        let mut staged_spot_updates: Vec<(
            String,
            ExchangeId,
            std::collections::HashMap<String, Decimal>,
        )> = Vec::new();
        let mut staged_ex_merged: std::collections::HashMap<
            ExchangeId,
            std::collections::HashMap<String, Decimal>,
        > = std::collections::HashMap::new();
        for ex in ExchangeId::ALL {
            let live_accs: Vec<_> = accounts
                .iter()
                .filter(|a| {
                    a.exchange == ex
                        && a.enabled
                        && a.environment != crate::accounts::AccountEnvironment::LocalPaper
                        && a.has_api_credentials()
                })
                .collect();
            if live_accs.is_empty() {
                if !cfg.seed_demo_data {
                    self.portfolio
                        .replace_exchange_spot_balances(ex, std::collections::HashMap::new());
                }
                continue;
            }
            let mut merged = std::collections::HashMap::new();
            let mut all_succeeded = true;
            let mut any_succeeded = false;
            for acc in live_accs {
                if let Some(acc_bal) = self.query_single_account_balances(&client, acc).await {
                    any_succeeded = true;
                    for (asset, qty) in &acc_bal {
                        *merged.entry(asset.clone()).or_insert(Decimal::ZERO) += *qty;
                    }
                    staged_spot_updates.push((acc.account_id.clone(), acc.exchange, acc_bal));
                } else {
                    all_succeeded = false;
                }
            }
            if any_succeeded && all_succeeded {
                staged_ex_merged.insert(ex, merged);
            }
        }
        self.sync_live_exchange_ledger_with_staged_spot(&client, &staged_spot_updates).await;
        for (acc_id, ex, acc_bal) in staged_spot_updates {
            self.portfolio
                .replace_account_spot_balances(&acc_id, ex, acc_bal);
        }
        for (ex, merged) in staged_ex_merged {
            self.portfolio.replace_exchange_spot_balances(ex, merged);
        }
        self.treasury
            .hlp_vault
            .refresh_remote_telemetry(&self.account_registry)
            .await;
        self.publish_rcu_snapshot();
    }

    /// 立即同步所有已启用实盘/测试网账户的真实委托订单、成交明细与合约仓位，并广播最新快照。
    pub async fn sync_live_exchange_ledger(&self) {
        let client = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(5))
            .timeout(std::time::Duration::from_millis(6000))
            .build()
            .unwrap_or_default();
        self.sync_live_exchange_ledger_with_staged_spot(&client, &[])
            .await;
        self.publish_rcu_snapshot();
    }

    /// 使用共享 HTTP 客户端并发拉取所有有效实盘/测试网账户的真实委托订单、成交明细与合约仓位，并在覆盖前完成现货+合约对账。
    async fn sync_live_exchange_ledger_with_staged_spot(
        &self,
        client: &reqwest::Client,
        staged_spot_updates: &[(
            String,
            ExchangeId,
            std::collections::HashMap<String, Decimal>,
        )],
    ) {
        let accounts = self.account_registry.list();
        let live_accs: Vec<crate::accounts::ExchangeAccount> = accounts
            .into_iter()
            .filter(|a| {
                a.enabled
                    && a.environment != crate::accounts::AccountEnvironment::LocalPaper
                    && a.has_api_credentials()
            })
            .collect();

        let active_ids: std::collections::HashSet<String> =
            live_accs.iter().map(|a| a.account_id.clone()).collect();
        self.exchange_ledger.retain_active_accounts(&active_ids);

        let settlement = self.exchange_ledger.settlement_scope(&live_accs);
        let exec_hint_syms = self.collect_recent_execution_symbols();
        let wallet_views = self.portfolio.snapshot_wallets(&self.store);

        let had_prior_sync = self.exchange_ledger.snapshot(0, 0).last_synced_at_ms > 0;
        for acc in &live_accs {
            let Ok((key, sec, pass)) = self.account_registry.decrypt_credentials(&acc.account_id)
            else {
                continue;
            };
            let mut hints = self.exchange_ledger.known_symbols_for_account(&acc.account_id);
            for sym in &exec_hint_syms {
                if !hints.contains(sym) {
                    hints.push(sym.clone());
                }
            }
            let spot_assets: Vec<String> = wallet_views
                .iter()
                .find(|w| w.exchange == acc.exchange)
                .map(|w| w.spot_balances.keys().cloned().collect())
                .unwrap_or_default();
            let query = crate::execution::exchange_ledger::ExchangeLedgerQuery {
                account_id: &acc.account_id,
                wallet: crate::execution::live::WalletBalanceQuery {
                    exchange: acc.exchange,
                    is_testnet: acc.environment
                        == crate::accounts::AccountEnvironment::ExchangeTestnet,
                    api_key: &key,
                    api_secret: &sec,
                    passphrase: &pass,
                    clock_offset_ms: acc.clock_offset_ms,
                },
                hint_symbols: &hints,
                spot_assets: &spot_assets,
            };
            self.exchange_ledger
                .sync_account(client, &query, &settlement)
                .await;
        }
        self.exchange_ledger.publish_settlement(settlement);
        let synced_status = self.exchange_ledger.snapshot(0, 0).account_statuses;
        let live_exchanges: std::collections::HashSet<ExchangeId> = synced_status
            .iter()
            .filter(|s| s.sync_ok)
            .map(|s| s.exchange)
            .collect();
        self.reconcile_portfolio_and_positions_from_ledger(
            &live_exchanges,
            staged_spot_updates,
            had_prior_sync,
            chrono::Utc::now().timestamp_millis(),
        );
    }

    /// 构造下发给独立对账进程 `arb-reconciler` 的本轮待同步实盘账户与增量结算窗口（未绑定传输加密，仅限进程内测试）。
    pub fn build_reconciler_targets(
        &self,
    ) -> crate::execution::exchange_ledger::ReconcilerTargetsResponse {
        self.build_reconciler_targets_inner(None)
    }

    /// 构造并按已认证的 `reconciler_id` 身份执行 AES-256-GCM 凭据封装的对账同步目标清单（零明文密钥传输）。
    pub fn build_reconciler_targets_for_principal(
        &self,
        reconciler_id: &str,
    ) -> crate::execution::exchange_ledger::ReconcilerTargetsResponse {
        self.build_reconciler_targets_inner(Some(reconciler_id))
    }

    fn build_reconciler_targets_inner(
        &self,
        seal_for_reconciler_id: Option<&str>,
    ) -> crate::execution::exchange_ledger::ReconcilerTargetsResponse {
        const ACCOUNT_FEE_AUTO_SYNC_INTERVAL_MS: i64 = 300_000;
        let now_ms = chrono::Utc::now().timestamp_millis();
        let live_accs: Vec<crate::accounts::ExchangeAccount> = self
            .account_registry
            .list()
            .into_iter()
            .filter(|a| {
                a.enabled
                    && a.environment != crate::accounts::AccountEnvironment::LocalPaper
                    && a.has_api_credentials()
            })
            .collect();
        let active_account_ids: Vec<String> =
            live_accs.iter().map(|a| a.account_id.clone()).collect();
        let settlement_scope = self.exchange_ledger.settlement_scope(&live_accs);
        let exec_hint_syms = self.collect_recent_execution_symbols();
        let wallet_views = self.portfolio.snapshot_wallets(&self.store);

        let mut targets = Vec::with_capacity(live_accs.len());
        for acc in &live_accs {
            let Ok((api_key, api_secret, passphrase)) =
                self.account_registry.decrypt_credentials(&acc.account_id)
            else {
                continue;
            };
            let mut hint_symbols = self.exchange_ledger.known_symbols_for_account(&acc.account_id);
            for inst in self.rule_engine.list_instances() {
                if !inst.enabled {
                    continue;
                }
                for sym in &inst.symbols {
                    let up = sym.trim().to_ascii_uppercase();
                    if !up.is_empty() && !hint_symbols.contains(&up) {
                        hint_symbols.push(up);
                    }
                }
            }
            for sym in &exec_hint_syms {
                if !hint_symbols.contains(sym) {
                    hint_symbols.push(sym.clone());
                }
            }
            let spot_assets: Vec<String> = wallet_views
                .iter()
                .find(|w| w.exchange == acc.exchange)
                .map(|w| w.spot_balances.keys().cloned().collect())
                .unwrap_or_default();
            let (sealed_secret, sealed_pass) = match seal_for_reconciler_id {
                Some(rid) => {
                    let s_res = self.fleet.seal_secret_for_reconciler_checked(rid, &api_secret);
                    let p_res = self.fleet.seal_secret_for_reconciler_checked(rid, &passphrase);
                    match (s_res, p_res) {
                        (Ok(s), Ok(p)) => (s, p),
                        (Err(e), _) | (_, Err(e)) => {
                            tracing::error!(
                                reconciler_id = %rid,
                                account_id = %acc.account_id,
                                error = %e,
                                "Fail-closed: skipping reconciler sync target due to v2 credential seal error"
                            );
                            continue;
                        }
                    }
                }
                None => (api_secret, passphrase),
            };
            targets.push(crate::execution::exchange_ledger::ReconcilerSyncTarget {
                account_id: acc.account_id.clone(),
                exchange: acc.exchange,
                is_testnet: acc.environment
                    == crate::accounts::AccountEnvironment::ExchangeTestnet,
                api_key,
                api_secret: sealed_secret,
                passphrase: sealed_pass,
                clock_offset_ms: acc.clock_offset_ms,
                hint_symbols,
                spot_assets,
                previous_settlement: self.exchange_ledger.account_settlement(&acc.account_id),
                fee_sync_due: acc
                    .fee_synced_at_ms
                    .is_none_or(|ts| now_ms - ts >= ACCOUNT_FEE_AUTO_SYNC_INTERVAL_MS),
            });
        }
        let catalog_sync_due = self
            .catalog
            .list_venue_sync_statuses()
            .iter()
            .any(|s| s.last_sync_ms == 0);
        crate::execution::exchange_ledger::ReconcilerTargetsResponse {
            ok: true,
            active_account_ids,
            settlement_scope,
            targets,
            catalog_sync_due,
        }
    }

    /// 归并独立对账进程 `arb-reconciler` 上报的整轮账本、增量结算与现货余额快照。
    pub async fn ingest_reconciler_report(
        &self,
        req: crate::execution::exchange_ledger::ReconcilerReportRequest,
    ) -> crate::execution::exchange_ledger::ReconcilerReportAck {
        let had_prior_sync = self.exchange_ledger.snapshot(0, 0).last_synced_at_ms > 0;
        let active_set: std::collections::HashSet<String> =
            req.active_account_ids.into_iter().collect();
        self.exchange_ledger.retain_active_accounts(&active_set);

        let mut live_exchanges = std::collections::HashSet::new();
        let mut any_account_fee_changed = false;
        let ingested_accounts = req.accounts.len();
        let reported_at_ms = req.reported_at_ms;

        let mut staged_spot_updates: Vec<(
            String,
            ExchangeId,
            std::collections::HashMap<String, Decimal>,
        )> = Vec::new();
        let _ = self.rule_engine.flush_dirty_persistence_outbox();
        for mut item in req.accounts {
            if item.pull.perp_wallet_balance_usd.is_none() {
                item.pull.perp_wallet_balance_usd = item.perp_wallet_balance_usd;
            }
            if item.pull.perp_equity_usd.is_none() {
                item.pull.perp_equity_usd = item.perp_equity_usd;
            }
            if item.pull.perp_initial_margin_usd.is_none() {
                item.pull.perp_initial_margin_usd = item.perp_initial_margin_usd;
            }
            if let Some(ref fees) = item.detected_fees {
                if self.account_registry.apply_detected_fees_at(
                    &item.pull.account_id,
                    fees,
                    reported_at_ms,
                ) {
                    any_account_fee_changed = true;
                }
            }
            if !item.pull.trades.is_empty()
                && self.harvest_fees_from_synced_trades(&item.pull.account_id, &item.pull.trades)
            {
                any_account_fee_changed = true;
            }
            if item.pull.sync_ok {
                live_exchanges.insert(item.pull.exchange);
                if let Some(spot_bal) = item.spot_balances {
                    staged_spot_updates.push((
                        item.pull.account_id.clone(),
                        item.pull.exchange,
                        spot_bal,
                    ));
                }
            }
            self.exchange_ledger
                .ingest_with_settlement(item.pull, item.settlement);
        }
        let runtime_fees_changed = self.sync_account_fees_to_runtime_and_workers();
        if any_account_fee_changed && !runtime_fees_changed {
            self.fleet.notify_control_change();
        }
        self.exchange_ledger.publish_settlement(req.settlement_scope);
        // 关键不变量：必须先用本地期望现货余额 + 期望永续持仓执行 `(account_id, exchange)` 交叉对账，
        // 对账完成后再覆盖水合 `AccountPortfolio`（严禁对账前先覆盖本地现货余额导致 100% 漏检丢币！）。
        self.reconcile_portfolio_and_positions_from_ledger(
            &live_exchanges,
            &staged_spot_updates,
            had_prior_sync,
            reported_at_ms,
        );
        for (acc_id, ex, spot_bal) in staged_spot_updates {
            self.portfolio
                .replace_account_spot_balances(&acc_id, ex, spot_bal);
        }
        let _ = self.evaluate_protected_nav_drawdown_usd();
        self.fleet.sync_sticky_in_position_instances(self);

        if req.trigger_catalog_sync {
            let _ = self.sync_exchange_catalog(None).await;
        }
        if live_exchanges.contains(&ExchangeId::Hyperliquid)
            || self
                .treasury
                .hlp_vault
                .isolated_vault_master_address()
                .is_some()
        {
            let bg_vault = self.treasury.hlp_vault.clone();
            let bg_reg = self.account_registry.clone();
            tokio::spawn(async move {
                bg_vault.refresh_remote_telemetry(&bg_reg).await;
            });
        }
        let _ = self.evaluate_all_strategies_loss_protection().await;
        self.publish_rcu_snapshot();

        let open_positions_count = self
            .exchange_ledger
            .snapshot(0, 0)
            .open_positions_count;
        crate::execution::exchange_ledger::ReconcilerReportAck {
            ok: true,
            ingested_accounts,
            open_positions_count,
            server_time_ms: chrono::Utc::now().timestamp_millis(),
        }
    }

    /// 从交易所权威成交回执（`ExchangeSyncedTrade`）反推真实手续费率并回收校准至账户 `symbol_fee_overrides`。
    pub fn harvest_fees_from_synced_trades(
        &self,
        account_id: &str,
        trades: &[arb_types::ExchangeSyncedTrade],
    ) -> bool {
        let mut sorted: Vec<&arb_types::ExchangeSyncedTrade> = trades.iter().collect();
        sorted.sort_by_key(|t| t.timestamp_ms);
        let mut changed = false;
        for trade in sorted {
            let target_acc = if trade.account_id.trim().is_empty() {
                account_id
            } else {
                trade.account_id.trim()
            };
            let Some((is_maker, fee_bps)) = derive_realized_trade_fee_bps(trade, &self.store)
            else {
                continue;
            };
            if self.account_registry.harvest_symbol_fee_observation(
                target_acc,
                &trade.symbol,
                trade.instrument,
                is_maker,
                fee_bps,
                trade.timestamp_ms,
            ) {
                changed = true;
            }
        }
        changed
    }

    /// 从工作节点上报的实盘成交回报中提取权威手续费腿并触发币对费率回收校准。
    pub fn harvest_fees_from_execution_report(&self, report: &arb_types::ExecutionReport) -> bool {
        let mut changed = false;
        for leg in report
            .leg_results
            .iter()
            .chain(report.rollback_results.iter())
        {
            if !leg.success || leg.filled_qty <= Decimal::ZERO || leg.avg_fill_price <= Decimal::ZERO
            {
                continue;
            }
            let (Some(auth_fee_usd), Some(fx), Some(acc_id)) = (
                leg.authoritative_fee_usd,
                leg.quote_to_usd_fx.filter(|r| *r > Decimal::ZERO),
                leg.account_id.as_ref().filter(|s| !s.trim().is_empty()),
            ) else {
                continue;
            };
            let notional_usd = leg.filled_qty * leg.avg_fill_price * fx;
            if notional_usd <= Decimal::ZERO {
                continue;
            }
            let fee_bps = (auth_fee_usd / notional_usd) * dec!(10_000);
            let is_maker = leg
                .execution_microstructure
                .as_ref()
                .is_some_and(|m| m.order_type == arb_types::OrderType::PostOnly);
            if self.account_registry.harvest_symbol_fee_observation(
                acc_id,
                &leg.symbol,
                leg.instrument,
                is_maker,
                fee_bps,
                report.timestamp_ms,
            ) {
                changed = true;
            }
        }
        changed
    }

    /// 在用最新 `exchange_ledger` 与 `staged_spot_updates` 覆盖本地 `AccountPortfolio` 前先执行真实 `(account_id, exchange)` 交叉对账：
    /// 一旦检出超容差且无法由在途成交或已登记 `ExternalInFlightTransfer` 归因的账实漂移，立即触发 `ReconciliationDriftFreeze` 吊销策略租约并下发撤单指令！
    pub(super) fn reconcile_portfolio_and_positions_from_ledger(
        &self,
        live_exchanges: &std::collections::HashSet<ExchangeId>,
        staged_spot_updates: &[(
            String,
            ExchangeId,
            std::collections::HashMap<String, Decimal>,
        )],
        had_prior_sync: bool,
        now_ms: i64,
    ) {
        let cfg = self.config_mgr.get();
        let seed_demo = cfg.seed_demo_data;
        let is_live_mode = cfg.execution_mode == ExecutionMode::Live;
        let had_existing_positions = !self
            .portfolio
            .snapshot_wallets(&self.store)
            .iter()
            .all(|w| w.perp_positions.is_empty());
        let had_hydrated_spot = staged_spot_updates
            .iter()
            .any(|(aid, ex, _)| self.portfolio.is_subaccount_hydrated(aid, *ex));

        let pre_recon = self.treasury.record_pre_overwrite_subaccount_reconciliation(
            &self.portfolio,
            &self.store,
            staged_spot_updates,
            &self.exchange_ledger,
            now_ms,
        );
        let spot_drift_present = pre_recon
            .drifts
            .iter()
            .any(|d| !d.asset.ends_with(":PERP"));
        let had_hydrated_perp = self
            .exchange_ledger
            .position_evidence()
            .account_statuses
            .iter()
            .any(|s| {
                s.sync_ok
                    && self
                        .treasury
                        .expected_perp_wallet_balance_usd(&s.account_id, s.exchange)
                        .is_some()
            });
        if (is_live_mode || spot_drift_present)
            && (had_prior_sync
                || had_existing_positions
                || had_hydrated_spot
                || had_hydrated_perp
                || spot_drift_present)
            && pre_recon.max_drift_usd > crate::treasury::LIVE_RECONCILIATION_DRIFT_TOLERANCE_USD
        {
            self.fence_strategies_on_reconciliation_drift(&pre_recon);
        }

        let ledger = self.exchange_ledger.position_evidence();
        let ok_account_ids: std::collections::HashSet<&str> = ledger
            .account_statuses
            .iter()
            .filter(|s| s.sync_ok)
            .map(|s| s.account_id.as_str())
            .collect();
        for status in ledger.account_statuses.iter().filter(|s| s.sync_ok) {
            let mut acc_perp_details: std::collections::HashMap<
                String,
                arb_state::portfolio::HydratedPerpPositionDetail,
            > = std::collections::HashMap::new();
            let mut expected_pos_map: std::collections::HashMap<String, (Decimal, Decimal)> =
                std::collections::HashMap::new();
            let mut used_margin_total = Decimal::ZERO;
            for p in ledger
                .positions
                .iter()
                .filter(|p| p.account_id == status.account_id)
            {
                let signed = if p.direction.eq_ignore_ascii_case("SHORT") {
                    -p.quantity.abs()
                } else {
                    p.quantity.abs()
                };
                if signed.is_zero() {
                    continue;
                }
                let sym_up = p.symbol.trim().to_uppercase();
                let pos_margin = p.margin_used_usd.max(Decimal::ZERO);
                used_margin_total += pos_margin;
                let entry_px = if p.entry_price > Decimal::ZERO {
                    Some(p.entry_price)
                } else {
                    self.portfolio.perp_position_entry_price_for_account(
                        &status.account_id,
                        status.exchange,
                        &sym_up,
                    )
                };
                acc_perp_details
                    .entry(sym_up.clone())
                    .and_modify(|existing| {
                        let prev_abs = existing.signed_qty.abs();
                        let next_q = existing.signed_qty + signed;
                        if let (Some(e1), Some(e2)) = (existing.entry_price, entry_px) {
                            if (existing.signed_qty > Decimal::ZERO) == (signed > Decimal::ZERO)
                                && next_q.abs() > Decimal::ZERO
                            {
                                existing.entry_price = Some(
                                    ((prev_abs * e1) + (signed.abs() * e2)) / next_q.abs(),
                                );
                            }
                        } else if existing.entry_price.is_none() {
                            existing.entry_price = entry_px;
                        }
                        existing.signed_qty = next_q;
                        existing.used_margin_usd =
                            Some(existing.used_margin_usd.unwrap_or(Decimal::ZERO) + pos_margin);
                    })
                    .or_insert(arb_state::portfolio::HydratedPerpPositionDetail {
                        signed_qty: signed,
                        entry_price: entry_px,
                        used_margin_usd: Some(pos_margin),
                    });
            }
            for (sym, det) in &acc_perp_details {
                if det.signed_qty.abs() > dec!(0.0000001) {
                    expected_pos_map
                        .insert(sym.clone(), (det.signed_qty, det.entry_price.unwrap_or(Decimal::ZERO)));
                }
            }
            self.portfolio.replace_account_perp_positions_with_details(
                &status.account_id,
                status.exchange,
                acc_perp_details,
            );
            let effective_used_margin = used_margin_total.max(
                status
                    .perp_initial_margin_usd
                    .unwrap_or(Decimal::ZERO),
            );
            if let Some(perp_cash_usd) = status.perp_wallet_balance_usd {
                if !crate::treasury::TreasuryEngine::is_unified_cash_pool_exchange(status.exchange)
                {
                    let avail_col = (perp_cash_usd - effective_used_margin).max(Decimal::ZERO);
                    self.portfolio.replace_account_perp_collateral(
                        &status.account_id,
                        status.exchange,
                        avail_col,
                    );
                }
                let sync_ts = if status.last_synced_at_ms > 0 {
                    status.last_synced_at_ms
                } else {
                    now_ms
                };
                self.treasury.hydrate_expected_perp_wallet(
                    &status.account_id,
                    status.exchange,
                    perp_cash_usd,
                    &expected_pos_map,
                    sync_ts,
                );
            }
        }

        let all_accounts = self.account_registry.list();
        for ex in ExchangeId::ALL {
            let configured_live: Vec<_> = all_accounts
                .iter()
                .filter(|a| {
                    a.exchange == ex
                        && a.enabled
                        && a.environment != crate::accounts::AccountEnvironment::LocalPaper
                        && a.has_api_credentials()
                })
                .collect();
            let any_failed = ledger
                .account_statuses
                .iter()
                .any(|s| s.exchange == ex && !s.sync_ok)
                || configured_live
                    .iter()
                    .any(|a| !ok_account_ids.contains(a.account_id.as_str()));

            if live_exchanges.contains(&ex) && !any_failed {
                let perp_map = self.exchange_ledger.signed_perp_positions_by_exchange(ex);
                self.portfolio.replace_exchange_perp_positions(ex, perp_map);
            } else if configured_live.is_empty() && !seed_demo {
                self.portfolio
                    .replace_exchange_perp_positions(ex, std::collections::HashMap::new());
            }
        }

        let ok_acct_vec: Vec<String> = ok_account_ids.iter().map(|s| (*s).to_string()).collect();
        self.sync_authoritative_funding_and_reconcile_settlements(&ok_acct_vec);
        self.position_mgr
            .reconcile_with_live_portfolio(&self.portfolio);
        if is_live_mode {
            let reports = self.telemetry.read().recent_executions.clone();
            self.position_mgr.reconcile_spatial(&ledger, &reports, |id| {
                self.rule_engine
                    .get_instance(id)
                    .map(|inst| inst.archetype.as_key())
            });
        }
        if self.fleet.online_worker_count() > 0 {
            self.fleet.notify_control_change();
        }
    }

    fn fence_strategies_on_reconciliation_drift(
        &self,
        report: &crate::treasury::ReconciliationReport,
    ) {
        let drifted_accounts: std::collections::HashSet<(String, ExchangeId)> = report
            .drifts
            .iter()
            .filter(|d| d.drift_usd > crate::treasury::LIVE_RECONCILIATION_DRIFT_TOLERANCE_USD)
            .filter_map(|d| d.account_id.as_ref().map(|aid| (aid.clone(), d.exchange)))
            .collect();
        let drifted_exchanges_without_account: std::collections::HashSet<ExchangeId> = report
            .drifts
            .iter()
            .filter(|d| {
                d.account_id.is_none()
                    && d.drift_usd > crate::treasury::LIVE_RECONCILIATION_DRIFT_TOLERANCE_USD
            })
            .map(|d| d.exchange)
            .collect();

        let reason = format!(
            "ReconciliationDriftFreeze: unattributed ledger drift max=${:.2} across {} item(s)",
            report.max_drift_usd,
            report.drifts.len()
        );
        let mut fenced_instances: Vec<(String, Option<String>, ExchangeId, Option<String>)> =
            Vec::new();
        for inst in self.rule_engine.list_instances() {
            if !inst.enabled {
                continue;
            }
            let inst_exs = self.resolve_instance_exchanges(&inst);
            let leased_accs = self.fleet.leased_accounts_for_instance(&inst.instance_id);
            let prior_assigned_node = self.fleet.assigned_node_for_instance(&inst.instance_id);
            let mut matched_target: Option<(Option<String>, ExchangeId)> = None;
            for (aid, ex) in &drifted_accounts {
                let bound = inst.account_ids.iter().any(|a| a == aid)
                    || inst.primary_account_id.as_deref() == Some(aid.as_str())
                    || inst.target_account_ids.iter().any(|a| a == aid)
                    || leased_accs.contains(aid)
                    || (inst.account_ids.is_empty() && inst_exs.contains(ex));
                if bound {
                    matched_target = Some((Some(aid.clone()), *ex));
                    break;
                }
            }
            if matched_target.is_none() {
                if let Some(&ex) = inst_exs
                    .iter()
                    .find(|ex| drifted_exchanges_without_account.contains(ex))
                {
                    matched_target = Some((None, ex));
                }
            }
            let Some((matched_acc, matched_ex)) = matched_target else {
                continue;
            };
            if self
                .rule_engine
                .set_instance_pause_new_orders_with_cause(
                    &inst.instance_id,
                    true,
                    Some(crate::rules::PauseNewOrdersCause::ReconciliationDriftFreeze),
                )
                .ok()
                .flatten()
                .is_some()
            {
                fenced_instances.push((
                    inst.instance_id,
                    matched_acc,
                    matched_ex,
                    prior_assigned_node,
                ));
            }
        }
        if !fenced_instances.is_empty() {
            // 1. 必须在 reconcile_subscriptions 清空 drift_frozen 租约的 assigned_node_id 之前，
            //    先向持有租约的精确源节点入队 UnwindPositions（仅撤驻留挂单，绝不误发到无关在线节点）！
            for (inst_id, acc_id, ex, prior_node) in &fenced_instances {
                let _ = self.fleet.enqueue_strategy_unwind_to_preferred_node(
                    inst_id,
                    prior_node.as_deref(),
                    acc_id.clone(),
                    Some(*ex),
                    None,
                    false,
                    false,
                    Decimal::ZERO,
                    &reason,
                );
            }
            // 2. 再执行 reconcile_subscriptions 吊销对应策略租约并向同一旧节点下发 RevokeStrategyLease(cancel_resting_orders=true)
            let _ = self.reconcile_subscriptions();
            self.fleet.notify_control_change();
        }
        let paused_ids: Vec<&str> = fenced_instances
            .iter()
            .map(|(id, _, _, _)| id.as_str())
            .collect();
        self.alert_mgr.emit_deduped(
            "ledger_reconciliation_drift",
            60_000,
            crate::alerts::AlertSeverity::Critical,
            "reconciliation",
            "Ledger Reconciliation Drift — Auto-Revoked Leases & Cancelled Resting Orders",
            format!(
                "Unattributed ledger drift max=${:.2} across {} item(s); revoked leases & cancelled resting orders on [{}]",
                report.max_drift_usd,
                report.drifts.len(),
                paused_ids.join(", ")
            ),
        );
    }

    /// 按账户同步交易所权威成交手续费与权威资金费流水（按 `history_cutover_ts_ms` 切分边界过滤），
    /// 并自动触发单账户结算对账守卫 `verify_account_settlement_reconciliation`。
    fn sync_authoritative_funding_and_reconcile_settlements(&self, ok_account_ids: &[String]) {
        let cutoff_ms = self.history_cutover_ts_ms().unwrap_or(0);
        for acct_id in ok_account_ids {
            let synced_trades = self.exchange_ledger.account_synced_trades(acct_id);
            if !synced_trades.is_empty() {
                let _ = self
                    .rule_engine
                    .apply_authoritative_account_trade_fees(acct_id, &synced_trades);
            }
            let funding_records = self
                .exchange_ledger
                .account_funding_records_since(acct_id, cutoff_ms);
            for rec in &funding_records {
                if let Ok(Some((_, ev))) = self
                    .rule_engine
                    .ingest_exchange_funding_record(acct_id, rec, true)
                {
                    self.treasury.apply_authoritative_funding_to_expected_cash(
                        acct_id,
                        rec.exchange,
                        &ev.exchange_event_id,
                        ev.settled_at_ms,
                        ev.funding_usd,
                    );
                }
            }
            if let Some(settlement_pnl) = self
                .exchange_ledger
                .account_realized_pnl_since(acct_id, cutoff_ms)
            {
                let _ = self.verify_account_settlement_reconciliation(
                    acct_id,
                    settlement_pnl.start_ms,
                    settlement_pnl.through_ms,
                    &settlement_pnl,
                );
            }
        }
    }

    /// T1/§2.2 结算对账守卫：将单账户时间窗内规范闭环净盈亏与交易所权威结算比对，
    /// 超出 `max(0.01 USD, 1bp × turnover)` 或存在 `Ambiguous` 闭环时按账户去重告警并冻结受影响实例新开仓；
    /// 恢复正常后自动清除活跃告警状态并输出一条恢复通知。
    pub fn verify_account_settlement_reconciliation(
        &self,
        account_id: &str,
        window_start_ms: i64,
        window_end_ms: i64,
        settlement: &arb_types::RealizedLedgerPnl,
    ) -> arb_ledger::AccountReconciliationReport {
        let report = self.rule_engine.round_trip_ledger().reconcile_account_window(
            account_id,
            window_start_ms,
            window_end_ms,
            settlement,
        );
        if report.reconciliation_break {
            let msg = format!(
                "reconciliation_break on account '{}': canonical={} USD vs exchange={} USD (diff={} > tol={}, ambiguous={})",
                report.account_id,
                report.canonical_net_usd,
                report.exchange_net_usd,
                report.reconciliation_diff_usd,
                report.tolerance_usd,
                report.ambiguous_round_trips
            );
            self.reconciliation_break_active
                .insert(report.account_id.clone(), report.reconciliation_diff_usd);
            self.alert_mgr.emit_deduped(
                &format!("recon_break:{}", report.account_id),
                300_000,
                crate::alerts::AlertSeverity::Critical,
                "reconciliation_break",
                format!("Settlement Reconciliation Break ({})", report.account_id),
                msg.clone(),
            );
            let mut freeze_ids = report.affected_instance_ids.clone();
            if freeze_ids.is_empty() && !report.account_id.is_empty() {
                for inst in self.rule_engine.list_instances() {
                    let leased = self.fleet.leased_accounts_for_instance(&inst.instance_id);
                    if inst.account_ids.iter().any(|a| a == &report.account_id)
                        || inst.primary_account_id.as_deref() == Some(report.account_id.as_str())
                        || inst.target_account_ids.iter().any(|a| a == &report.account_id)
                        || leased.contains(&report.account_id)
                    {
                        freeze_ids.push(inst.instance_id);
                    }
                }
            }
            self.rule_engine
                .freeze_instances_on_reconciliation_break(&freeze_ids, &msg);
            if !freeze_ids.is_empty() {
                let _ = self.reconcile_subscriptions();
                self.fleet.notify_control_change();
            }
        } else if self
            .reconciliation_break_active
            .remove(&report.account_id)
            .is_some()
        {
            self.alert_mgr.emit_deduped(
                &format!("recon_recovered:{}", report.account_id),
                60_000,
                crate::alerts::AlertSeverity::Info,
                "reconciliation_break",
                format!("Settlement Reconciliation Recovered ({})", report.account_id),
                format!(
                    "Account '{}' settlement reconciliation returned within tolerance (diff={} <= tol={}).",
                    report.account_id, report.reconciliation_diff_usd, report.tolerance_usd
                ),
            );
        }
        report
    }
}

/// 纯量纲安全换算：从权威成交明细 `ExchangeSyncedTrade` 反推 `(is_maker, realized_fee_bps)`。
/// 统一委托 `MarketStore::resolve_reported_fee_bps` 作为全局单一事实源（SSOT）。
pub fn derive_realized_trade_fee_bps(
    trade: &arb_types::ExchangeSyncedTrade,
    store: &crate::market::store::MarketStore,
) -> Option<(bool, Decimal)> {
    let bps = store.resolve_reported_fee_bps(crate::market::store::ReportedFillFeeInput {
        exchange: trade.exchange,
        instrument: trade.instrument,
        symbol: &trade.symbol,
        filled_qty: trade.qty,
        avg_fill_price: trade.price,
        reported_fee: Some(trade.fee),
        reported_fee_asset: Some(&trade.fee_asset),
        now_ms: trade.timestamp_ms,
    })?;
    let is_maker = trade.role.eq_ignore_ascii_case("MAKER");
    Some((is_maker, bps))
}
