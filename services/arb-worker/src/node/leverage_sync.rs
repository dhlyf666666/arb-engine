//! 工作节点租约目标杠杆按需幂等同步器（`leverage_sync`）：
//! 仅在 Worker 首次接管或变更策略租约 `target_leverage` 时，按 `(account_id, exchange, symbol)` 幂等缓存按需向目标交易所同步杠杆，
//! 彻底替代控制面每 2s 无脑轮询写交易所，消除跨国 REST 限频损耗与持仓中途误改杠杆风险。

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tracing::{info, warn};

use arb_venues::execution::hyperliquid_signer::HyperliquidEip712Signer;
use arb_venues::execution::live::{
    hotcoin_percent_encode, next_hyperliquid_nonce_ms, parse_json_decimal,
    resolve_hyperliquid_asset_meta, sign_binance_query, sign_bybit_v5_request, sign_hotcoin_v2,
    sign_okx_request, CredentialVault, SubAccountCredential,
};

use super::*;
use crate::config::ExecutionMode;
use crate::types::{to_exchange_symbol, ExchangeId, InstrumentType, StrategyAssignmentLease};

const BINANCE_LEVERAGE_PATH: &str = "/fapi/v1/leverage";
const BYBIT_LEVERAGE_PATH: &str = "/v5/position/set-leverage";
const OKX_LEVERAGE_PATH: &str = "/api/v5/account/set-leverage";
const LEVERAGE_RECV_WINDOW_MS: u64 = 10_000;
const LEVERAGE_CONNECT_TIMEOUT_SECS: u64 = 5;
const LEVERAGE_REQUEST_TIMEOUT_SECS: u64 = 8;
/// 单次杠杆同步失败后的冷却退避时长（秒），防止 400/权限错误引发高频 REST 风暴与 CPU 过载。
const LEVERAGE_FAILURE_COOLDOWN_SECS: u64 = 300;

/// 幂等杠杆缓存键：`(account_id_lower, exchange, symbol_upper)`。
pub(super) type LeverageSyncKey = (String, ExchangeId, String);

/// 交易所目标杠杆设置网关（生产默认走有界超时 REST 签名直连，对抗性单测可无网络注入验证幂等调度与缓存逻辑）。
#[async_trait]
pub trait VenueLeverageSetter: Send + Sync {
    async fn set_target_leverage(
        &self,
        base_url: &str,
        cred: &SubAccountCredential,
        exchange: ExchangeId,
        symbol: &str,
        target: Decimal,
    ) -> Result<()>;
}

#[derive(Debug, Clone)]
struct PendingLeverageSyncItem {
    instance_id: String,
    account_id: String,
    exchange: ExchangeId,
    symbol: String,
    target_leverage: Decimal,
}

impl WorkerExecutionNode {
    /// 回收已不再由本节点任何活跃租约持有的 `(account_id, exchange, symbol)` 幂等杠杆缓存条目，
    /// 确保租约跨节点迁移卸任后再迁回时重新向交易所核验对齐。
    pub(super) fn prune_unleased_leverage_cache(&self, leases: &[StrategyAssignmentLease]) {
        let mut active_keys: HashSet<LeverageSyncKey> = HashSet::new();
        let claimed_snap = self.lease_claimed_accounts.read().clone();
        for lease in leases.iter().filter(|l| l.enabled) {
            for (acct, ex, sym) in self.enumerate_lease_perp_scopes(lease, &claimed_snap) {
                active_keys.insert((acct.to_ascii_lowercase(), ex, sym.to_ascii_uppercase()));
            }
        }
        self.synced_perp_leverages
            .retain(|k, _| active_keys.contains(k));
    }

    /// 返回指定 `(account_id, exchange, symbol)` 当前在本地幂等缓存中已确认生效的目标杠杆倍数（供诊断与单测核验）。
    pub fn cached_synced_leverage(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        symbol: &str,
    ) -> Option<Decimal> {
        let norm_acc = normalize_leverage_account_key(exchange, account_id);
        let key = (norm_acc, exchange, symbol.trim().to_ascii_uppercase());
        self.synced_perp_leverages.get(&key).map(|v| *v.value())
    }

    /// 当存在未同步或 `target_leverage` 已变更的实盘永续租约且处于 Tokio 运行时内时，非阻塞触发单飞后台同步任务。
    pub(crate) fn trigger_background_leverage_sync_if_needed(&self) {
        if self.collect_pending_leverage_items().is_empty() {
            return;
        }
        let Ok(rt_handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if self
            .leverage_sync_running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let node = self.clone();
        rt_handle.spawn(async move {
            let _synced = node.sync_leased_target_leverages_inner().await;
            node.leverage_sync_running.store(false, Ordering::Release);
        });
    }

    /// 执行一轮按需幂等杠杆同步：仅对尚未命中相同 `(account_id, exchange, symbol) -> target_leverage` 缓存的空仓标的调用交易所 REST 接口。
    ///
    /// 返回本轮实际向交易所成功发送并确认对齐的 `(account_id, exchange, symbol)` 数量（命中缓存跳过不计入网络写入次数）。
    pub async fn sync_leased_target_leverages_once(&self) -> usize {
        while self
            .leverage_sync_running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            tokio::task::yield_now().await;
        }
        let synced = self.sync_leased_target_leverages_inner().await;
        self.leverage_sync_running.store(false, Ordering::Release);
        synced
    }

    async fn sync_leased_target_leverages_inner(&self) -> usize {
        let items = self.collect_pending_leverage_items();
        if items.is_empty() {
            return 0;
        }
        let custom_setter = self.custom_leverage_setter_override.load_full();
        let all_loopback = items.iter().all(|it| {
            let u = self.perp_rest_base_url(it.exchange);
            u.starts_with("http://127.0.0.1") || u.starts_with("http://localhost")
        });
        let client_opt = if custom_setter.is_none() {
            let mut builder = Client::builder()
                .connect_timeout(Duration::from_secs(LEVERAGE_CONNECT_TIMEOUT_SECS))
                .timeout(Duration::from_secs(LEVERAGE_REQUEST_TIMEOUT_SECS));
            if all_loopback {
                builder = builder.no_proxy();
            }
            match builder.build() {
                Ok(c) => Some(c),
                Err(_) => {
                    warn!("Failed to build bounded HTTP client for worker leverage sync");
                    return 0;
                }
            }
        } else {
            None
        };

        let mut synced_count = 0usize;
        for item in items {
            let norm_acc = normalize_leverage_account_key(item.exchange, &item.account_id);
            let norm_sym = item.symbol.trim().to_ascii_uppercase();
            let cache_key: LeverageSyncKey = (norm_acc.clone(), item.exchange, norm_sym.clone());

            // 二次幂等复核：若同批次前序相同子账户合约已完成同步，直接复用零重复请求
            if self
                .synced_perp_leverages
                .get(&cache_key)
                .is_some_and(|v| *v.value() == item.target_leverage)
            {
                self.grant_local_verified_perp(&item.instance_id, &item.account_id, item.exchange, &norm_sym);
                continue;
            }
            if !self.is_perp_scope_flat_for_leverage_change(&item.account_id, item.exchange, &norm_sym) {
                continue;
            }
            let Some(cred) = self.resolve_credential_for_leverage(&item.account_id, item.exchange) else {
                continue;
            };
            if item.exchange == ExchangeId::Astralx {
                // AstralX 采用随单参数，无需独立调杠杆接口，直接登记幂等缓存
                self.synced_perp_leverages
                    .insert(cache_key, item.target_leverage);
                self.grant_local_verified_perp(&item.instance_id, &item.account_id, item.exchange, &norm_sym);
                continue;
            }

            let base_url = self.perp_rest_base_url(item.exchange);
            let push_res = if let Some(ref setter) = custom_setter {
                setter
                    .set_target_leverage(
                        &base_url,
                        &cred,
                        item.exchange,
                        &norm_sym,
                        item.target_leverage,
                    )
                    .await
            } else if let Some(ref client) = client_opt {
                push_venue_target_leverage(
                    client,
                    &base_url,
                    &cred,
                    item.exchange,
                    &norm_sym,
                    item.target_leverage,
                )
                .await
            } else {
                Err(anyhow::anyhow!("missing leverage HTTP client"))
            };
            match push_res {
                Ok(()) => {
                    self.synced_perp_leverages
                        .insert(cache_key.clone(), item.target_leverage);
                    self.failed_leverage_backoff
                        .remove(&(cache_key, item.target_leverage.normalize().to_string()));
                    self.grant_local_verified_perp(
                        &item.instance_id,
                        &item.account_id,
                        item.exchange,
                        &norm_sym,
                    );
                    synced_count += 1;
                    info!(
                        instance = %item.instance_id,
                        account = %item.account_id,
                        exchange = %item.exchange,
                        symbol = %norm_sym,
                        target_leverage = %item.target_leverage,
                        "Worker 按需完成租约目标杠杆幂等同步"
                    );
                }
                Err(err) => {
                    self.failed_leverage_backoff.insert(
                        (cache_key, item.target_leverage.normalize().to_string()),
                        std::time::Instant::now(),
                    );
                    warn!(
                        instance = %item.instance_id,
                        account = %item.account_id,
                        exchange = %item.exchange,
                        symbol = %norm_sym,
                        target_leverage = %item.target_leverage,
                        error = %err,
                        "Worker 按需同步租约目标杠杆未通过（已进入 300s 退避冷却，保持 Fail-Closed）"
                    );
                }
            }
        }
        synced_count
    }

    fn collect_pending_leverage_items(&self) -> Vec<PendingLeverageSyncItem> {
        let cfg = self.config_mgr.get_arc();
        if cfg.execution_mode != ExecutionMode::Live {
            return Vec::new();
        }
        let Some(leases_arc) = self.leased_instances.load_full() else {
            return Vec::new();
        };
        let claimed_snap = self.lease_claimed_accounts.read().clone();
        let mut pending = Vec::new();

        for lease in leases_arc.iter().filter(|l| l.enabled) {
            let uses_perp = Self::lease_requires_perp_leverage(lease);
            if !uses_perp
                || lease.target_leverage < Decimal::ONE
                || lease.target_leverage > Decimal::from(20u32)
            {
                continue;
            }
            for (account_id, ex, sym) in self.enumerate_lease_perp_scopes(lease, &claimed_snap) {
                let norm_acc = normalize_leverage_account_key(ex, &account_id);
                let norm_sym = sym.trim().to_ascii_uppercase();
                let key = (norm_acc, ex, norm_sym.clone());
                if self
                    .synced_perp_leverages
                    .get(&key)
                    .is_some_and(|v| *v.value() == lease.target_leverage)
                {
                    continue;
                }
                let backoff_key = (key, lease.target_leverage.normalize().to_string());
                if self
                    .failed_leverage_backoff
                    .get(&backoff_key)
                    .is_some_and(|ts| {
                        ts.elapsed() < Duration::from_secs(LEVERAGE_FAILURE_COOLDOWN_SECS)
                    })
                {
                    continue;
                }
                pending.push(PendingLeverageSyncItem {
                    instance_id: lease.instance_id.clone(),
                    account_id,
                    exchange: ex,
                    symbol: norm_sym,
                    target_leverage: lease.target_leverage,
                });
            }
        }
        pending
    }

    fn enumerate_lease_perp_scopes(
        &self,
        lease: &StrategyAssignmentLease,
        claimed_snap: &HashMap<String, HashMap<String, String>>,
    ) -> Vec<(String, ExchangeId, String)> {
        let mut out = Vec::new();
        let symbols: Vec<String> = if let Some(ref seal) = lease.kline_live_seal {
            vec![seal.symbol.trim().to_ascii_uppercase()]
        } else {
            lease
                .symbols
                .iter()
                .filter(|s| s.ends_with("/USDT") || s.ends_with("/USDC"))
                .map(|s| s.trim().to_ascii_uppercase())
                .collect()
        };
        if symbols.is_empty() {
            return out;
        }
        let venues: Vec<ExchangeId> = if let Some(ref seal) = lease.kline_live_seal {
            vec![seal.venue]
        } else if !lease.allowed_exchanges.is_empty() {
            lease.allowed_exchanges.clone()
        } else {
            self.config_mgr.get_arc().exchanges.enabled_exchanges()
        };

        for ex in venues {
            for sym in &symbols {
                let exact_key = format!("{}:{}", ex.as_str(), sym);
                let wildcard_key = format!("{}:*", ex.as_str());
                let acct = claimed_snap
                    .get(&lease.instance_id)
                    .and_then(|m| m.get(&exact_key).or_else(|| m.get(&wildcard_key)))
                    .or_else(|| {
                        lease
                            .claimed_accounts
                            .get(&exact_key)
                            .or_else(|| lease.claimed_accounts.get(&wildcard_key))
                    })
                    .cloned()
                    .or_else(|| {
                        lease.account_ids.iter().find_map(|cand_acc| {
                            self.credential_vault
                                .credential_for_account(cand_acc)
                                .filter(|c| c.exchange == ex)
                                .map(|c| c.account_id)
                        })
                    })
                    .unwrap_or_else(|| "venue-default".to_string());
                out.push((acct, ex, sym.clone()));
            }
        }
        out
    }

    fn is_perp_scope_flat_for_leverage_change(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        symbol: &str,
    ) -> bool {
        if !CredentialVault::is_default_account_sentinel(exchange, account_id) {
            if !self
                .portfolio
                .perp_position_for_account(account_id, exchange, symbol)
                .is_zero()
            {
                return false;
            }
        } else if !self.portfolio.perp_position(exchange, symbol).is_zero() {
            return false;
        }
        let has_resting_order = self
            .coordinator
            .order_fsm()
            .active_open_orders(None)
            .into_iter()
            .any(|o| {
                o.exchange == exchange
                    && o.instrument == InstrumentType::Perp
                    && o.symbol.eq_ignore_ascii_case(symbol)
            });
        !has_resting_order
    }

    fn resolve_credential_for_leverage(
        &self,
        account_id: &str,
        exchange: ExchangeId,
    ) -> Option<SubAccountCredential> {
        if !CredentialVault::is_default_account_sentinel(exchange, account_id) {
            let sub = self.credential_vault.credential_for_account(account_id)?;
            if sub.exchange != exchange || (sub.api_key.is_empty() && sub.api_secret.is_empty()) {
                return None;
            }
            return Some(sub);
        }
        self.credential_vault.active_credential_for(exchange)
    }

    fn perp_rest_base_url(&self, exchange: ExchangeId) -> String {
        let cfg = self.config_mgr.get_arc();
        let raw = match exchange {
            ExchangeId::Binance => &cfg.exchanges.binance.perp_rest_url,
            ExchangeId::Okx => &cfg.exchanges.okx.perp_rest_url,
            ExchangeId::Bybit => &cfg.exchanges.bybit.perp_rest_url,
            ExchangeId::Astralx => &cfg.exchanges.astralx.perp_rest_url,
            ExchangeId::Hotcoin => &cfg.exchanges.hotcoin.perp_rest_url,
            ExchangeId::Hyperliquid => &cfg.exchanges.hyperliquid.perp_rest_url,
        };
        raw.trim_end_matches('/').to_string()
    }

    fn grant_local_verified_perp(
        &self,
        instance_id: &str,
        account_id: &str,
        exchange: ExchangeId,
        symbol: &str,
    ) {
        let eff_acct = if account_id.trim().is_empty() {
            "venue-default"
        } else {
            account_id.trim()
        };
        let target_lev = self
            .leased_instances
            .load()
            .as_ref()
            .and_then(|list| list.iter().find(|l| l.instance_id == instance_id))
            .map(|l| l.target_leverage)
            .unwrap_or(Decimal::ONE);
        if self
            .find_conflicting_perp_leverage_owner(instance_id, eff_acct, exchange, symbol, target_lev)
            .is_none()
        {
            self.verified_perps
                .write()
                .entry(instance_id.to_string())
                .or_default()
                .entry(exchange)
                .or_default()
                .insert(symbol.to_string());
        }
    }
}

fn normalize_leverage_account_key(exchange: ExchangeId, account_id: &str) -> String {
    if CredentialVault::is_default_account_sentinel(exchange, account_id) {
        "venue-default".to_string()
    } else {
        account_id.trim().to_ascii_lowercase()
    }
}

async fn push_venue_target_leverage(
    client: &Client,
    base_url: &str,
    cred: &SubAccountCredential,
    exchange: ExchangeId,
    symbol: &str,
    target: Decimal,
) -> Result<()> {
    ensure!(
        target >= Decimal::ONE && target <= Decimal::from(20u32),
        "target_leverage out of [1, 20] bound"
    );
    let ts = Utc::now().timestamp_millis() + cred.clock_offset_ms;
    let code = to_exchange_symbol(exchange, symbol, InstrumentType::Perp);
    let lever_str = target.normalize().to_string();

    match exchange {
        ExchangeId::Binance => {
            let params = format!(
                "symbol={code}&leverage={lever_str}&recvWindow={LEVERAGE_RECV_WINDOW_MS}&timestamp={ts}"
            );
            let sig = sign_binance_query(&cred.api_secret, &params);
            let url = format!("{base_url}{BINANCE_LEVERAGE_PATH}?{params}&signature={sig}");
            let resp = client
                .post(url)
                .header("X-MBX-APIKEY", &cred.api_key)
                .send()
                .await
                .map_err(|e| {
                    anyhow::anyhow!("Binance leverage transport error ({code}): {}", e.without_url())
                })?;
            let status = resp.status();
            if !status.is_success() {
                let body_snip: String = resp.text().await.unwrap_or_default().chars().take(160).collect();
                bail!("Binance set_leverage({code}) HTTP {status}: {body_snip}");
            }
            let reply: Value = resp
                .json()
                .await
                .map_err(|e| anyhow::anyhow!("Binance leverage JSON error ({code}): {e}"))?;
            ensure!(
                parse_json_decimal(reply.get("leverage")) == target,
                "Binance leverage response mismatch"
            );
        }
        ExchangeId::Okx => {
            let iso = chrono::DateTime::from_timestamp_millis(ts)
                .context("invalid timestamp")?
                .to_rfc3339_opts(SecondsFormat::Millis, true);
            let body = json!({"instId": code, "mgnMode": "cross", "lever": lever_str}).to_string();
            let sig = sign_okx_request(&cred.api_secret, &iso, "POST", OKX_LEVERAGE_PATH, &body);
            let resp = client
                .post(format!("{base_url}{OKX_LEVERAGE_PATH}"))
                .header("OK-ACCESS-KEY", &cred.api_key)
                .header("OK-ACCESS-TIMESTAMP", iso)
                .header("OK-ACCESS-PASSPHRASE", &cred.passphrase)
                .header("OK-ACCESS-SIGN", sig)
                .header("Content-Type", "application/json")
                .body(body)
                .send()
                .await
                .map_err(|e| {
                    anyhow::anyhow!("OKX leverage transport error ({code}): {}", e.without_url())
                })?;
            let status = resp.status();
            if !status.is_success() {
                let body_snip: String = resp.text().await.unwrap_or_default().chars().take(160).collect();
                bail!("OKX set-leverage({code}) HTTP {status}: {body_snip}");
            }
            let reply: Value = resp.json().await?;
            ensure!(reply["code"] == "0", "OKX set-leverage rejected");
        }
        ExchangeId::Bybit => {
            let body = json!({
                "category": "linear",
                "symbol": code,
                "buyLeverage": lever_str,
                "sellLeverage": lever_str
            })
            .to_string();
            let sig = sign_bybit_v5_request(
                &cred.api_secret,
                ts,
                &cred.api_key,
                LEVERAGE_RECV_WINDOW_MS,
                &body,
            );
            let resp = client
                .post(format!("{base_url}{BYBIT_LEVERAGE_PATH}"))
                .header("X-BAPI-API-KEY", &cred.api_key)
                .header("X-BAPI-SIGN", sig)
                .header("X-BAPI-TIMESTAMP", ts.to_string())
                .header("X-BAPI-RECV-WINDOW", LEVERAGE_RECV_WINDOW_MS.to_string())
                .header("Content-Type", "application/json")
                .body(body)
                .send()
                .await
                .map_err(|e| {
                    anyhow::anyhow!("Bybit leverage transport error ({code}): {}", e.without_url())
                })?;
            let status = resp.status();
            if !status.is_success() {
                let body_snip: String = resp.text().await.unwrap_or_default().chars().take(160).collect();
                bail!("Bybit set-leverage({code}) HTTP {status}: {body_snip}");
            }
            let reply: Value = resp.json().await?;
            let ret_code = reply["retCode"].as_i64().unwrap_or(-1);
            // Bybit retCode 110043 代表杠杆已是目标值未发生变化（幂等成功）
            ensure!(
                ret_code == 0 || ret_code == 110043,
                "Bybit set-leverage rejected (retCode={ret_code})"
            );
        }
        ExchangeId::Hyperliquid => {
            let lev_u32: u32 = lever_str.parse().context("Hyperliquid requires integer leverage")?;
            let mainnet = !cred.is_testnet;
            let (asset, _) = resolve_hyperliquid_asset_meta(
                client,
                base_url,
                mainnet,
                InstrumentType::Perp,
                symbol,
            )
            .await?;
            let signer = HyperliquidEip712Signer::from_private_key_hex(&cred.api_secret)?;
            let nonce = next_hyperliquid_nonce_ms(signer.address_hex(), cred.clock_offset_ms);
            let action = signer.sign_leverage_action(asset, true, lev_u32, nonce, mainnet)?;
            let resp = client
                .post(format!("{base_url}/exchange"))
                .json(&action)
                .send()
                .await
                .map_err(|e| {
                    anyhow::anyhow!("Hyperliquid leverage transport error ({code}): {}", e.without_url())
                })?;
            let status = resp.status();
            if !status.is_success() {
                let body_snip: String = resp.text().await.unwrap_or_default().chars().take(160).collect();
                bail!("Hyperliquid updateLeverage({code}) HTTP {status}: {body_snip}");
            }
            let reply: Value = resp.json().await?;
            ensure!(reply["status"] == "ok", "Hyperliquid updateLeverage rejected");
        }
        ExchangeId::Hotcoin => {
            let lev_u32: u32 = lever_str.parse().context("Hotcoin requires integer leverage")?;
            let host = url::Url::parse(base_url)?
                .host_str()
                .context("missing Hotcoin host")?
                .to_string();
            let path = format!("/api/v1/perpetual/position/{code}/lever");
            for side in ["long", "short"] {
                let time = Utc::now() + chrono::Duration::milliseconds(cred.clock_offset_ms);
                let params = BTreeMap::from([
                    ("AccessKeyId".to_string(), cred.api_key.clone()),
                    ("SignatureMethod".to_string(), "HmacSHA256".to_string()),
                    ("SignatureVersion".to_string(), "2".to_string()),
                    (
                        "Timestamp".to_string(),
                        time.to_rfc3339_opts(SecondsFormat::Millis, true),
                    ),
                ]);
                let (query, sig) =
                    sign_hotcoin_v2("POST", &host, &path, &params, &cred.api_secret);
                let url = format!("{base_url}{path}?{query}&Signature={}", hotcoin_percent_encode(&sig));
                let body = json!({"type": 0, "side": side, "lever": lev_u32});
                let resp = client
                    .post(url)
                    .json(&body)
                    .send()
                    .await
                    .map_err(|e| {
                        anyhow::anyhow!("Hotcoin leverage transport error ({code}): {}", e.without_url())
                    })?;
                let status = resp.status();
                if !status.is_success() {
                    let body_snip: String = resp.text().await.unwrap_or_default().chars().take(160).collect();
                    bail!("Hotcoin set-leverage({code}) HTTP {status}: {body_snip}");
                }
                let reply: Value = resp.json().await?;
                if let Some(st) = reply.get("code") {
                    ensure!(st == 200, "Hotcoin set-leverage rejected");
                }
            }
        }
        ExchangeId::Astralx => bail!("AstralX uses per-order leverage"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shadow_paper_and_paused_leases_never_trigger_live_leverage_sync() {
        let mut lease = StrategyAssignmentLease {
            instance_id: "obs-quant-funding-snapback".into(),
            strategy_name: "obs".into(),
            archetype_key: "quant_funding_snapback".into(),
            stage_key: "shadow_paper".into(),
            assigned_node_id: None,
            pinned_node_id: None,
            placement_policy: crate::types::PlacementPolicy::LatencyAffinity,
            primary_venue_affinity: ExchangeId::Binance,
            lease_epoch: 1,
            lease_expires_at_ms: 0,
            lease_ttl_remaining_ms: 0,
            symbols: vec!["BTC/USDT".into()],
            account_ids: vec!["binance-sim".into()],
            allowed_exchanges: vec![ExchangeId::Binance],
            symbol_routing_rules: Vec::new(),
            primary_exchange: None,
            target_exchanges: Vec::new(),
            depth_tier_key: "bbo".into(),
            min_net_spread_bps: Decimal::ZERO,
            order_notional_usd: Decimal::from(50u32),
            allocated_capital_usd: Decimal::from(100u32),
            enabled: true,
            max_loss_usd: Decimal::ZERO,
            remaining_loss_budget_usd: None,
            target_leverage: Decimal::from(3u32),
            pause_new_orders: false,
            approved_model_hash: None,
            approved_cost_model_version: None,
            kline_live_seal: None,
            claimed_accounts: BTreeMap::new(),
        };
        assert!(!WorkerExecutionNode::lease_requires_perp_leverage(&lease));

        lease.stage_key = "canary_live".into();
        assert!(WorkerExecutionNode::lease_requires_perp_leverage(&lease));

        lease.pause_new_orders = true;
        assert!(!WorkerExecutionNode::lease_requires_perp_leverage(&lease));
    }
}
