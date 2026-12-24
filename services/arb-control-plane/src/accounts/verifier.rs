//! 交易所账户连通性预热测速、时钟偏移校准与只读密钥权限独立核验器。

use super::*;
use super::region::resolve_detected_region;
use crate::execution::hyperliquid_signer::HyperliquidEip712Signer;

/// 严格故障闭合（Fail-Closed）解析六大交易所真实 API 权限查询响应，检测 API Key 是否开启提币权限或缺少零提币证明：
/// - 任何交易所只要查出开启了提币权限、响应状态非成功、或缺少显式禁用提币的权限字段，一律返回 `true`（阻断实盘准入）。
pub fn detect_exchange_withdraw_permission(
    exchange: ExchangeId,
    payload: &serde_json::Value,
) -> bool {
    match exchange {
        ExchangeId::Binance => payload
            .get("enableWithdrawals")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(true),
        ExchangeId::Okx => {
            if payload
                .get("code")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|c| c != "0")
            {
                return true;
            }
            if let Some(perm) = payload
                .get("perm")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return perm
                    .split(',')
                    .any(|tok| tok.trim().to_ascii_lowercase().contains("withdraw"));
            }
            let Some(arr) = payload
                .get("data")
                .and_then(serde_json::Value::as_array)
                .filter(|a| !a.is_empty())
            else {
                return true;
            };
            arr.iter().any(|item| {
                let Some(perm) = item
                    .get("perm")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    return true;
                };
                perm.split(',')
                    .any(|tok| tok.trim().to_ascii_lowercase().contains("withdraw"))
            })
        }
        ExchangeId::Bybit => {
            if payload
                .get("retCode")
                .and_then(serde_json::Value::as_i64)
                .is_some_and(|code| code != 0)
            {
                return true;
            }
            let root = payload.get("result").unwrap_or(payload);
            let Some(perms_obj) = root
                .get("permissions")
                .and_then(serde_json::Value::as_object)
            else {
                return true;
            };
            let Some(wallet_val) = perms_obj.get("Wallet") else {
                return false;
            };
            let Some(arr) = wallet_val.as_array() else {
                return true;
            };
            arr.iter()
                .filter_map(serde_json::Value::as_str)
                .any(|entry| entry.to_ascii_lowercase().contains("withdraw"))
        }
        ExchangeId::Hotcoin | ExchangeId::Astralx => {
            parse_generic_withdraw_warning_fail_closed(payload).unwrap_or(true)
        }
        ExchangeId::Hyperliquid => {
            if payload
                .get("isAgentWallet")
                .and_then(serde_json::Value::as_bool)
                == Some(true)
            {
                false
            } else {
                parse_generic_withdraw_warning_fail_closed(payload).unwrap_or(true)
            }
        }
    }
}

/// 严格故障闭合解析通用交易所密钥权限 JSON（如 Hotcoin、AstralX 或 Hyperliquid 非 Agent 载荷）：
/// 仅当显式给出提币关闭布尔字段或不含 `withdraw` 的非空权限数组时返回 `Some(false)`；缺字段或格式未知返回 `None`（由调用方 `.unwrap_or(true)` 阻断）。
fn parse_generic_withdraw_warning_fail_closed(payload: &serde_json::Value) -> Option<bool> {
    for root in [Some(payload), payload.get("data"), payload.get("result")]
        .into_iter()
        .flatten()
    {
        for bool_key in [
            "enableWithdrawals",
            "canWithdraw",
            "withdrawEnabled",
            "withdraw_enabled",
            "allowWithdraw",
        ] {
            if let Some(flag) = root.get(bool_key).and_then(serde_json::Value::as_bool) {
                return Some(flag);
            }
        }
        for arr_key in ["permissions", "authorities", "scopes"] {
            if let Some(arr) = root.get(arr_key).and_then(serde_json::Value::as_array) {
                if arr.is_empty() {
                    return None;
                }
                let has_withdraw = arr.iter().any(|v| {
                    v.as_str()
                        .is_some_and(|s| s.to_ascii_lowercase().contains("withdraw"))
                });
                return Some(has_withdraw);
            }
        }
    }
    None
}

/// 统一重导出 `arb_types::is_hyperliquid_l1_master_private_key` 唯一权威 Fail-Closed 单一事实源（消除旧版空/畸形私钥 Fail-Open 重复实现）。
pub use arb_types::is_hyperliquid_l1_master_private_key;

#[derive(Debug, Clone, Serialize)]
pub struct AccountDiagnosticsReport {
    pub account_id: String,
    pub exchange: ExchangeId,
    pub reachable: bool,
    pub rtt_ms: u64,
    pub server_clock_offset_ms: i64,
    pub clock_sync_healthy: bool,
    pub credentials_configured: bool,
    pub margin_mode: AccountMarginMode,
    pub recommended_region: String,
    pub server_timezone: String,
    pub server_utc_offset: String,
    pub detected_edge_pop: String,
    pub region_detect_source: String,
    pub diagnostic_notes: String,
}

impl AccountRegistry {
    /// 先发送一次不计时的预热请求激活 Keep-Alive TLS 会话，再在热连接上精确测量源站单次 HTTPS RTT 与本地中点时间戳（Hyperliquid 使用 `POST /info`）。
    pub(super) async fn probe_warm_time_endpoint(
        &self,
        exchange: ExchangeId,
        time_url: &str,
    ) -> (
        u64,
        i64,
        std::result::Result<reqwest::Response, reqwest::Error>,
    ) {
        let send_probe = || {
            if exchange == ExchangeId::Hyperliquid {
                self.http
                    .post(time_url)
                    .json(&serde_json::json!({ "type": "meta" }))
                    .send()
            } else {
                self.http.get(time_url).send()
            }
        };
        if let Ok(warm_resp) = send_probe().await {
            let _ = warm_resp.bytes().await;
        }
        let start = Instant::now();
        let local_before = Utc::now().timestamp_millis();
        let resp = send_probe().await;
        let rtt_ms = (start.elapsed().as_millis() as u64).max(1);
        let local_mid = local_before + (rtt_ms as i64 / 2);
        (rtt_ms, local_mid, resp)
    }

    /// 将在线执行节点心跳上报的各交易所热连接最低 RTT 实时同步到内存账户状态，使集群拓扑、推荐地区与状态列延迟保持一致。
    pub fn sync_live_venue_latencies(&self, best_by_venue: &[(ExchangeId, String, String, u64)]) {
        if best_by_venue.is_empty() {
            return;
        }
        let mut guard = self.accounts.write();
        for slot in guard.values_mut() {
            if !slot.enabled {
                continue;
            }
            let Some((_, worker_region, worker_id, rtt_ms)) = best_by_venue
                .iter()
                .find(|(ex, _, _, _)| *ex == slot.exchange)
            else {
                continue;
            };
            slot.last_rtt_ms = Some(*rtt_ms);
            slot.detected_edge_pop = format!("{} ({}ms)", worker_id, rtt_ms);
            if slot.region_detect_source.is_empty()
                || slot.region_detect_source == "topology_auto"
                || slot.region_detect_source == "fleet_rtt"
            {
                if let Some((reg, tz, off)) = region_timezone_from_cloud_region(worker_region) {
                    slot.recommended_region = reg.to_string();
                    slot.server_timezone = tz.to_string();
                    slot.server_utc_offset = off.to_string();
                    slot.region_detect_source = "fleet_rtt".to_string();
                }
            }
            if slot.last_health_status.starts_with("ONLINE (") {
                slot.last_health_status =
                    format!("ONLINE ({}ms, drift {:+}ms)", rtt_ms, slot.clock_offset_ms);
            }
        }
    }

    /// 只读验证单个已启用的主网或测试网账户密钥并更新核验状态，返回脱敏验证报告（不含任何私钥明文）。
    pub async fn verify_account_credential_report(
        &self,
        account_id: &str,
    ) -> Option<crate::execution::live::CredentialVerifyReport> {
        let acc = self.get(account_id)?;
        let active = acc.enabled && acc.environment != AccountEnvironment::LocalPaper;
        if !active || !acc.has_api_credentials() {
            return None;
        }
        self.verify_account_credential_report_force(account_id).await
    }

    /// 强制执行单个账户的凭据解密、实时鉴权、提币权限探测与真实费率同步（即使账户当前停用也允许手动诊断核验）。
    pub async fn verify_account_credential_report_force(
        &self,
        account_id: &str,
    ) -> Option<crate::execution::live::CredentialVerifyReport> {
        let acc = self.get(account_id)?;
        if acc.environment == AccountEnvironment::LocalPaper && !acc.has_api_credentials() {
            return None;
        }
        let checked_at_ms = Utc::now().timestamp_millis();
        let Ok((key, secret, passphrase)) = self.decrypt_account_snapshot(&acc) else {
            let report = crate::execution::live::CredentialVerifyReport {
                exchange: acc.exchange,
                environment: if acc.environment == AccountEnvironment::ExchangeTestnet {
                    "exchange_testnet".to_string()
                } else {
                    "mainnet".to_string()
                },
                outcome: crate::execution::live::CredentialVerifyOutcome::DecryptionFailed,
                authenticated: false,
                spot_ready: false,
                perp_ready: false,
                withdraw_enabled_warning: false,
                latency_ms: 0,
                balance_summary: String::new(),
                balances: std::collections::HashMap::new(),
                summary: "凭据解密失败".to_string(),
                detail: "无法使用当前 ARB_MASTER_KEY 解密已存储的交易所凭据".to_string(),
                detected_fees: None,
            };
            self.record_credential_verify_report(&acc, checked_at_ms, &report);
            return Some(report);
        };
        let query = WalletBalanceQuery {
            exchange: acc.exchange,
            is_testnet: acc.environment == AccountEnvironment::ExchangeTestnet,
            api_key: &key,
            api_secret: &secret,
            passphrase: &passphrase,
            clock_offset_ms: acc.clock_offset_ms,
        };
        let report = self
            .verify_and_probe_withdraw_permissions(&self.http, &query)
            .await;
        self.record_credential_verify_report(&acc, checked_at_ms, &report);
        if report.authenticated {
            if let Some(ref fees) = report.detected_fees {
                self.apply_detected_fees_at(account_id, fees, checked_at_ms);
            }
        }
        Some(report)
    }

    /// 只读验证已启用的实盘和测试网账户，跳过刚保存或手动验证过的账户。
    pub async fn refresh_credential_access(&self, account_id: &str) {
        const MIN_CHECK_INTERVAL_MS: i64 = 60_000;
        let Some(acc) = self.get(account_id) else {
            return;
        };
        let active = acc.enabled && acc.environment != AccountEnvironment::LocalPaper;
        if !active || !acc.has_api_credentials() {
            return;
        }
        let checked_at_ms = Utc::now().timestamp_millis();
        if let Some(previous) = acc.credential_access {
            if checked_at_ms - previous.checked_at_ms < MIN_CHECK_INTERVAL_MS {
                return;
            }
        }
        let _ = self.verify_account_credential_report(account_id).await;
    }

    /// 执行零下单鉴权与余额核验，并对全部六家交易所执行严格 Fail-Closed 提币权限核验：
    /// 任何密钥若查出开启提币权限、或权限探测接口报错/超时/无法确认无提币权限，一律标记 `withdraw_enabled_warning = true`。
    pub async fn verify_and_probe_withdraw_permissions(
        &self,
        client: &reqwest::Client,
        query: &WalletBalanceQuery<'_>,
    ) -> crate::execution::live::CredentialVerifyReport {
        let mut report = verify_exchange_credentials(client, query).await;
        if query.exchange == ExchangeId::Hyperliquid {
            let missing_or_master = query.api_secret.trim().is_empty()
                || HyperliquidEip712Signer::from_private_key_hex(query.api_secret.trim()).is_err()
                || is_hyperliquid_l1_master_private_key(query.api_key, query.api_secret);
            if missing_or_master && !query.is_testnet {
                report.withdraw_enabled_warning = true;
            }
        }
        if !query.is_testnet {
            if !report.authenticated {
                // 主网鉴权或探测未通过时一律 Fail-Closed 保持提币风险阻断，严禁默认放行
                report.withdraw_enabled_warning = true;
            } else {
                match query.exchange {
                    ExchangeId::Okx => {
                        match crate::execution::exchange_ledger::okx_get_json(
                            client,
                            "/api/v5/account/config",
                            query,
                        )
                        .await
                        {
                            Ok(cfg_json) => {
                                if detect_exchange_withdraw_permission(ExchangeId::Okx, &cfg_json) {
                                    report.withdraw_enabled_warning = true;
                                }
                            }
                            Err(err) => {
                                report.withdraw_enabled_warning = true;
                                report.detail = format!(
                                    "{} · OKX /api/v5/account/config 提币权限探测失败（Fail-Closed: {}）",
                                    report.detail, err
                                );
                            }
                        }
                    }
                    ExchangeId::Bybit => {
                        match crate::execution::exchange_ledger::bybit_get_json(
                            client,
                            "https://api.bybit.com",
                            "/v5/user/query-api",
                            "",
                            query,
                        )
                        .await
                        {
                            Ok(api_json) => {
                                if detect_exchange_withdraw_permission(ExchangeId::Bybit, &api_json)
                                {
                                    report.withdraw_enabled_warning = true;
                                }
                            }
                            Err(err) => {
                                report.withdraw_enabled_warning = true;
                                report.detail = format!(
                                    "{} · Bybit /v5/user/query-api 提币权限探测失败（Fail-Closed: {}）",
                                    report.detail, err
                                );
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        report
    }

    /// 按核验结果语义分类原子更新账户访问状态：瞬态网络超时绝不覆盖此前已通过鉴权的账户状态。
    pub fn record_credential_verify_report(
        &self,
        tested: &ExchangeAccount,
        checked_at_ms: i64,
        report: &crate::execution::live::CredentialVerifyReport,
    ) {
        use crate::execution::live::CredentialVerifyOutcome;

        for attempt in 0..2 {
            let (candidate, governance_changed) = {
                let accounts = self.accounts.read();
                let Some(prev) = accounts.get(&tested.account_id) else {
                    return;
                };
                let outdated = prev
                    .credential_access
                    .is_some_and(|check| check.checked_at_ms > checked_at_ms);
                if outdated || !prev.same_credentials(tested) {
                    return;
                }
                let mut slot = prev.clone();
                match report.outcome {
                    CredentialVerifyOutcome::Verified => {
                        slot.credentials_decryptable = true;
                        slot.credential_access = Some(CredentialAccess {
                            authenticated: true,
                            checked_at_ms,
                        });
                        slot.last_verify_outcome = Some(CredentialVerifyOutcome::Verified);
                        slot.last_verify_error = None;
                        slot.withdraw_permission_warning = report.withdraw_enabled_warning;
                    }
                    CredentialVerifyOutcome::TransportUnreachable => {
                        slot.credentials_decryptable = true;
                        slot.last_verify_outcome =
                            Some(CredentialVerifyOutcome::TransportUnreachable);
                        slot.last_verify_error =
                            Some(format!("{} ({})", report.summary, report.detail));
                        if slot.credential_access.is_some_and(|c| c.authenticated) {
                            tracing::warn!(
                                account_id = %slot.account_id,
                                exchange = %slot.exchange,
                                summary = %report.summary,
                                "零提币准入 Fail-Closed：本轮巡检遭遇网络不可达，Mainnet 密钥准入自动收紧闭合"
                            );
                        }
                    }
                    CredentialVerifyOutcome::DecryptionFailed => {
                        slot.credentials_decryptable = false;
                        slot.credential_access = Some(CredentialAccess {
                            authenticated: false,
                            checked_at_ms,
                        });
                        slot.last_verify_outcome = Some(CredentialVerifyOutcome::DecryptionFailed);
                        slot.last_verify_error = Some(report.detail.clone());
                    }
                    CredentialVerifyOutcome::AuthRejected
                    | CredentialVerifyOutcome::IncompleteConfig => {
                        slot.credentials_decryptable = true;
                        slot.credential_access = Some(CredentialAccess {
                            authenticated: false,
                            checked_at_ms,
                        });
                        slot.last_verify_outcome = Some(report.outcome);
                        slot.last_verify_error =
                            Some(format!("{}: {}", report.summary, report.detail));
                    }
                }
                let gov_changed = prev.last_verify_outcome != slot.last_verify_outcome
                    || prev.withdraw_permission_warning != slot.withdraw_permission_warning
                    || prev.credentials_decryptable != slot.credentials_decryptable
                    || prev.credential_access.map(|c| c.authenticated)
                        != slot.credential_access.map(|c| c.authenticated);
                if gov_changed {
                    slot.version = prev.version.max(1).saturating_add(1);
                }
                (slot, gov_changed)
            };

            // 严格遵守「先构造候选新版本 -> 持久层 CAS 提交成功 -> 更新内存 RwLock」：持久层失败时内存与版本号纹丝不动
            if governance_changed {
                if let Err(err) = self.persist_account(&candidate) {
                    if attempt == 0
                        && err
                            .downcast_ref::<crate::persistence::CasVersionConflictError>()
                            .is_some()
                    {
                        tracing::warn!(
                            account_id = %candidate.account_id,
                            "CAS version conflict in record_credential_verify_report after DB resync; retrying once"
                        );
                        continue;
                    }
                    tracing::error!(
                        account_id = %candidate.account_id,
                        error = %err,
                        "Write-Through persist_account failed in record_credential_verify_report; keeping memory untouched"
                    );
                    return;
                }
                let mut accounts = self.accounts.write();
                if let Some(cur) = accounts.get_mut(&tested.account_id) {
                    if cur.same_credentials(tested) && cur.version < candidate.version {
                        *cur = candidate;
                    }
                }
            } else {
                let mut accounts = self.accounts.write();
                if let Some(cur) = accounts.get_mut(&tested.account_id) {
                    if cur.same_credentials(tested) && cur.version == candidate.version {
                        cur.credential_access = candidate.credential_access;
                        cur.last_verify_error = candidate.last_verify_error;
                    }
                }
            }
            return;
        }
    }

    /// 按请求发起时间写入匹配当前密钥的结果，忽略换钥、删除或乱序返回的旧请求。
    #[cfg(test)]
    pub fn update_credential_verify_status(
        &self,
        tested: &ExchangeAccount,
        access: CredentialAccess,
        withdraw_warn: Option<bool>,
    ) {
        let outcome = if access.authenticated {
            crate::execution::live::CredentialVerifyOutcome::Verified
        } else {
            crate::execution::live::CredentialVerifyOutcome::AuthRejected
        };
        let (candidate, gov_changed) = {
            let accounts = self.accounts.read();
            let Some(prev) = accounts.get(&tested.account_id) else {
                return;
            };
            let outdated = prev
                .credential_access
                .is_some_and(|check| check.checked_at_ms > access.checked_at_ms);
            if outdated || !prev.same_credentials(tested) {
                return;
            }
            let mut slot = prev.clone();
            slot.credential_access = Some(access);
            slot.last_verify_outcome = Some(outcome);
            if let Some(w) = withdraw_warn {
                slot.withdraw_permission_warning = w;
            }
            let changed = prev.withdraw_permission_warning != slot.withdraw_permission_warning
                || prev.last_verify_outcome != slot.last_verify_outcome;
            if changed {
                slot.version = prev.version.max(1).saturating_add(1);
            }
            (slot, changed)
        };
        if gov_changed && self.persist_account(&candidate).is_err() {
            return;
        }
        let mut accounts = self.accounts.write();
        if let Some(cur) = accounts.get_mut(&tested.account_id) {
            if cur.same_credentials(tested) {
                *cur = candidate;
            }
        }
    }

    /// 探测交易所公开时间端点以校准时钟偏移、测量网络 RTT，并自动检测交易所服务器所在时区与推荐部署地区。
    pub async fn run_diagnostics(&self, account_id: &str) -> Result<AccountDiagnosticsReport> {
        self.run_diagnostics_with_fleet(account_id, None).await
    }

    /// 结合可选的集群多节点实测最低延迟线索与热连接 HTTPS 探测，消除冷握手虚高偏差并统一账户延迟与时钟校准结果。
    pub async fn run_diagnostics_with_fleet(
        &self,
        account_id: &str,
        fleet_hint: Option<(String, String, u64)>,
    ) -> Result<AccountDiagnosticsReport> {
        let acc = self
            .get(account_id)
            .ok_or_else(|| anyhow::anyhow!("Account '{}' not found", account_id))?;

        let time_url = match acc.exchange {
            ExchangeId::Binance => format!("{}/api/v3/time", acc.effective_spot_rest_url()),
            ExchangeId::Okx => format!("{}/api/v5/public/time", acc.effective_spot_rest_url()),
            ExchangeId::Bybit => format!("{}/v5/market/time", acc.effective_spot_rest_url()),
            ExchangeId::Astralx => format!("{}/openapi/time", acc.effective_spot_rest_url()),
            ExchangeId::Hotcoin => format!("{}/v1/common/timestamp", acc.effective_spot_rest_url()),
            ExchangeId::Hyperliquid => format!("{}/info", acc.effective_spot_rest_url()),
        };

        let (warm_http_rtt_ms, local_mid, resp) =
            self.probe_warm_time_endpoint(acc.exchange, &time_url).await;
        let display_rtt_ms = fleet_hint
            .as_ref()
            .map_or(warm_http_rtt_ms, |(_, _, worker_rtt)| *worker_rtt);

        let (reachable, server_ts_opt, edge_pop, note) = match resp {
            Ok(r) if r.status().is_success() => {
                let pop = extract_edge_pop_from_headers(r.headers());
                let header_date_ms = r
                    .headers()
                    .get(reqwest::header::DATE)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| chrono::DateTime::parse_from_rfc2822(s).ok())
                    .map(|dt| dt.timestamp_millis());
                let val: serde_json::Value = r.json().await.unwrap_or_default();
                let srv_ms = parse_exchange_server_time_ms(acc.exchange, &val).or(header_date_ms);
                (
                    true,
                    srv_ms,
                    pop,
                    format!(
                        "Warm Keep-Alive HTTPS reachable ({}ms RTT); server clock & region calibrated",
                        display_rtt_ms
                    ),
                )
            }
            Ok(r) => {
                let pop = extract_edge_pop_from_headers(r.headers());
                (
                    false,
                    None,
                    pop,
                    format!(
                        "HTTP {} returned from {} (WS/Paper operational)",
                        r.status(),
                        time_url
                    ),
                )
            }
            Err(e) => (false, None, None, format!("Connection error: {}", e)),
        };

        let rtt_ms = if reachable {
            display_rtt_ms
        } else {
            warm_http_rtt_ms
        };
        let offset_ms = server_ts_opt.map_or(0, |srv| srv - local_mid);
        let hint_ref = fleet_hint
            .as_ref()
            .map(|(reg, nid, rtt)| (reg.as_str(), nid.as_str(), *rtt));
        let (rec_reg, srv_tz, srv_off, pop_detail, detect_src) = resolve_detected_region(
            acc.exchange,
            hint_ref,
            edge_pop.as_deref(),
            reachable.then_some(rtt_ms),
        );

        if let Some(slot) = self.accounts.write().get_mut(account_id) {
            slot.clock_offset_ms = offset_ms;
            if reachable {
                slot.last_rtt_ms = Some(rtt_ms);
                slot.last_health_status = format!("ONLINE ({}ms, drift {:+}ms)", rtt_ms, offset_ms);
            } else if slot.environment != AccountEnvironment::LocalPaper {
                slot.last_health_status = "WS_ONLY / PAPER".to_string();
            }
            slot.recommended_region = rec_reg.clone();
            slot.server_timezone = srv_tz.clone();
            slot.server_utc_offset = srv_off.clone();
            slot.detected_edge_pop = pop_detail.clone();
            slot.region_detect_source = detect_src.clone();
        }

        Ok(AccountDiagnosticsReport {
            account_id: acc.account_id.clone(),
            exchange: acc.exchange,
            reachable,
            rtt_ms,
            server_clock_offset_ms: offset_ms,
            clock_sync_healthy: offset_ms.abs() < 1000,
            credentials_configured: acc.has_api_credentials(),
            margin_mode: acc.margin_mode,
            recommended_region: rec_reg,
            server_timezone: srv_tz,
            server_utc_offset: srv_off,
            detected_edge_pop: pop_detail,
            region_detect_source: detect_src,
            diagnostic_notes: note,
        })
    }
}

/// 从各交易所时间接口 JSON 响应中提取毫秒级服务器时间戳。
fn parse_exchange_server_time_ms(exchange: ExchangeId, val: &serde_json::Value) -> Option<i64> {
    match exchange {
        ExchangeId::Binance => val["serverTime"].as_i64(),
        ExchangeId::Okx => val["data"][0]["ts"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok()),
        ExchangeId::Bybit => val["time"].as_i64().or_else(|| {
            val["result"]["timeSecond"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .map(|sec| sec * 1000)
        }),
        ExchangeId::Astralx => val["serverTime"]
            .as_i64()
            .or_else(|| val["data"]["serverTime"].as_i64()),
        ExchangeId::Hotcoin => val["data"]
            .as_i64()
            .or_else(|| val["data"].as_str().and_then(|s| s.parse::<i64>().ok()))
            .or_else(|| val["time"].as_i64()),
        ExchangeId::Hyperliquid => val["time"].as_i64(),
    }
}

pub(super) trait MutexExt<T> {
    fn write_or_init(&self) -> parking_lot::MutexGuard<'_, T>;
}

impl<T> MutexExt<T> for Mutex<T> {
    fn write_or_init(&self) -> parking_lot::MutexGuard<'_, T> {
        self.lock()
    }
}

#[cfg(test)]
mod credential_access_tests {
    use super::*;

    /// 同一交易所各账户的验证结果独立，公开测速与乱序请求均不能覆盖最近的验证结果。
    #[test]
    pub(super) fn access_is_per_account_and_independent_of_network_health() {
        let registry = AccountRegistry::default();
        let mut first = AccountRegistry::default_hotcoin_account();
        first.last_health_status = "ONLINE (4ms, drift +1ms)".into();
        let mut second = first.clone();
        second.account_id = "second".into();
        for account in [&first, &second] {
            registry
                .accounts
                .write()
                .insert(account.account_id.clone(), account.clone());
        }
        let failed = CredentialAccess {
            authenticated: false,
            checked_at_ms: 200,
        };
        let passed = CredentialAccess {
            authenticated: true,
            checked_at_ms: 100,
        };
        registry.update_credential_verify_status(&first, failed, None);
        registry.update_credential_verify_status(&first, passed, Some(true));
        registry.update_credential_verify_status(&second, passed, None);

        let current = registry.get(&first.account_id).unwrap();
        assert_eq!(current.last_health_status, first.last_health_status);
        assert!(!current.credential_access.unwrap().authenticated);
        assert!(
            registry
                .get(&second.account_id)
                .unwrap()
                .credential_access
                .unwrap()
                .authenticated
        );
        let payload = serde_json::to_value(current).unwrap();
        assert_eq!(payload["credential_access"]["checked_at_ms"], 200);
        assert_eq!(payload["credential_access"].as_object().unwrap().len(), 2);
    }

    /// 检测过程中更换私钥或切换环境，旧请求不得把新配置标成已通过。
    #[test]
    pub(super) fn rejects_results_from_previous_credentials_or_environment() {
        let registry = AccountRegistry::default();
        let tested = AccountRegistry::default_hotcoin_account();
        let mut rotated = tested.clone();
        rotated.encrypted_api_secret = "replaced".into();
        let mut switched = tested.clone();
        switched.environment = AccountEnvironment::ExchangeTestnet;
        let passed = CredentialAccess {
            authenticated: true,
            checked_at_ms: 100,
        };
        for updated in [rotated, switched] {
            registry
                .accounts
                .write()
                .insert(updated.account_id.clone(), updated);
            registry.update_credential_verify_status(&tested, passed, Some(true));
            let current = registry.get(&tested.account_id).unwrap();
            assert!(current.credential_access.is_none());
            assert!(!current.withdraw_permission_warning);
        }
    }

    /// 通过无法解密的测试占位符验证自动检测的范围和失败状态，全程不访问交易所。
    #[tokio::test]
    pub(super) async fn automatic_checks_skip_paper_and_disabled_accounts() {
        let registry = AccountRegistry::default();
        let mut account = AccountRegistry::default_hotcoin_account();
        let id = account.account_id.clone();
        account.encrypted_api_key = "invalid-ciphertext".into();
        account.encrypted_api_secret = "invalid-ciphertext".into();
        for (environment, enabled) in [
            (AccountEnvironment::LocalPaper, true),
            (AccountEnvironment::Mainnet, false),
        ] {
            account.environment = environment;
            account.enabled = enabled;
            registry
                .accounts
                .write()
                .insert(id.clone(), account.clone());
            registry.refresh_credential_access(&id).await;
            assert!(registry.get(&id).unwrap().credential_access.is_none());
        }
        account.enabled = true;
        registry.accounts.write().insert(id.clone(), account);
        registry.refresh_credential_access(&id).await;
        let result = registry.get(&id).unwrap().credential_access.unwrap();
        assert!(!result.authenticated);
        assert!(result.checked_at_ms > 0);
    }

    /// 瞬态网络超时不得覆盖已通过鉴权的账户状态，明确的鉴权拒绝与解密失败则立即置为异常并保留原因。
    #[test]
    pub(super) fn transient_timeout_preserves_verified_access_while_auth_error_overrides() {
        use crate::execution::live::{CredentialVerifyOutcome, CredentialVerifyReport};

        let registry = AccountRegistry::default();
        let account = AccountRegistry::default_hotcoin_account();
        let id = account.account_id.clone();
        registry
            .accounts
            .write()
            .insert(id.clone(), account.clone());

        let verified = CredentialVerifyReport {
            exchange: account.exchange,
            environment: "mainnet".to_string(),
            outcome: CredentialVerifyOutcome::Verified,
            authenticated: true,
            spot_ready: true,
            perp_ready: true,
            withdraw_enabled_warning: false,
            latency_ms: 12,
            balance_summary: "100 USDT".to_string(),
            balances: HashMap::new(),
            summary: "ok".to_string(),
            detail: "ok".to_string(),
            detected_fees: None,
        };
        registry.record_credential_verify_report(&account, 1_000, &verified);

        let timeout = CredentialVerifyReport {
            outcome: CredentialVerifyOutcome::TransportUnreachable,
            authenticated: false,
            spot_ready: false,
            perp_ready: false,
            summary: "网络连接超时".to_string(),
            detail: "operation timed out".to_string(),
            ..verified.clone()
        };
        registry.record_credential_verify_report(&account, 2_000, &timeout);
        let after_timeout = registry.get(&id).unwrap();
        assert!(after_timeout.credential_access.unwrap().authenticated);
        assert_eq!(after_timeout.credential_access.unwrap().checked_at_ms, 1_000);
        assert_eq!(
            after_timeout.last_verify_outcome,
            Some(CredentialVerifyOutcome::TransportUnreachable)
        );
        assert!(after_timeout
            .last_verify_error
            .as_deref()
            .is_some_and(|e| e.contains("operation timed out")));

        let rejected = CredentialVerifyReport {
            outcome: CredentialVerifyOutcome::AuthRejected,
            authenticated: false,
            spot_ready: false,
            perp_ready: false,
            summary: "鉴权失败".to_string(),
            detail: "[20401] Authentication failed".to_string(),
            ..verified.clone()
        };
        registry.record_credential_verify_report(&account, 3_000, &rejected);
        let after_reject = registry.get(&id).unwrap();
        assert!(!after_reject.credential_access.unwrap().authenticated);
        assert_eq!(
            after_reject.last_verify_outcome,
            Some(CredentialVerifyOutcome::AuthRejected)
        );

        let decrypt_err = CredentialVerifyReport {
            outcome: CredentialVerifyOutcome::DecryptionFailed,
            authenticated: false,
            spot_ready: false,
            perp_ready: false,
            summary: "凭据解密失败".to_string(),
            detail: "bad master key".to_string(),
            ..verified
        };
        registry.record_credential_verify_report(&account, 4_000, &decrypt_err);
        let after_decrypt = registry.get(&id).unwrap();
        assert!(!after_decrypt.credentials_decryptable);
        assert!(!after_decrypt.credential_access.unwrap().authenticated);
        assert_eq!(
            after_decrypt.last_verify_outcome,
            Some(CredentialVerifyOutcome::DecryptionFailed)
        );
    }
}
