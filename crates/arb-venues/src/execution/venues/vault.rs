//! 实盘交易所主账户与子账户执行凭据金库：支持环境变量初始化、控制面动态子账户同步及协程级（`task_local`）最小权限子账户路由。

use std::collections::{BTreeMap, HashMap};
use std::env;
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::types::ExchangeId;

fn mask_secret(opt: &Option<String>) -> String {
    let Some(s) = opt else {
        return String::new();
    };
    let chars: Vec<char> = s.chars().collect();
    if chars.len() <= 6 {
        "******".to_string()
    } else {
        let prefix: String = chars[..3].iter().collect();
        let suffix: String = chars[chars.len() - 3..].iter().collect();
        format!("{}****{}", prefix, suffix)
    }
}

#[derive(Clone, Default)]
pub struct ExchangeCredentials {
    pub binance_key: Option<String>,
    pub binance_secret: Option<String>,
    pub okx_key: Option<String>,
    pub okx_secret: Option<String>,
    pub okx_passphrase: Option<String>,
    pub bybit_key: Option<String>,
    pub bybit_secret: Option<String>,
    pub astralx_key: Option<String>,
    pub astralx_secret: Option<String>,
    pub hotcoin_key: Option<String>,
    pub hotcoin_secret: Option<String>,
    pub hyperliquid_key: Option<String>,
    pub hyperliquid_secret: Option<String>,
}

impl ExchangeCredentials {
    pub fn from_env() -> Self {
        let non_empty = |k: &str| {
            env::var(k)
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        Self {
            binance_key: non_empty("BINANCE_API_KEY"),
            binance_secret: non_empty("BINANCE_API_SECRET"),
            okx_key: non_empty("OKX_API_KEY"),
            okx_secret: non_empty("OKX_API_SECRET"),
            okx_passphrase: non_empty("OKX_PASSPHRASE"),
            bybit_key: non_empty("BYBIT_API_KEY"),
            bybit_secret: non_empty("BYBIT_API_SECRET"),
            astralx_key: non_empty("ASTRALX_API_KEY"),
            astralx_secret: non_empty("ASTRALX_API_SECRET"),
            hotcoin_key: non_empty("HOTCOIN_API_KEY"),
            hotcoin_secret: non_empty("HOTCOIN_API_SECRET"),
            hyperliquid_key: non_empty("HYPERLIQUID_WALLET_ADDRESS"),
            hyperliquid_secret: non_empty("HYPERLIQUID_PRIVATE_KEY"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CredentialsStatusSnapshot {
    pub binance_configured: bool,
    pub binance_key_masked: String,
    pub okx_configured: bool,
    pub okx_key_masked: String,
    pub bybit_configured: bool,
    pub bybit_key_masked: String,
    #[serde(default)]
    pub astralx_configured: bool,
    #[serde(default)]
    pub astralx_key_masked: String,
    #[serde(default)]
    pub hotcoin_configured: bool,
    #[serde(default)]
    pub hotcoin_key_masked: String,
    #[serde(default)]
    pub hyperliquid_configured: bool,
    #[serde(default)]
    pub hyperliquid_key_masked: String,
    pub any_live_ready: bool,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct UpdateCredentialsPayload {
    pub binance_key: Option<String>,
    pub binance_secret: Option<String>,
    pub okx_key: Option<String>,
    pub okx_secret: Option<String>,
    pub okx_passphrase: Option<String>,
    pub bybit_key: Option<String>,
    pub bybit_secret: Option<String>,
    pub astralx_key: Option<String>,
    pub astralx_secret: Option<String>,
    pub hotcoin_key: Option<String>,
    pub hotcoin_secret: Option<String>,
    pub hyperliquid_key: Option<String>,
    pub hyperliquid_secret: Option<String>,
    #[serde(default)]
    pub clear_exchange: Option<ExchangeId>,
}

/// 控制面下发的单个子账户实盘签名凭据快照。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SubAccountCredential {
    pub account_id: String,
    pub exchange: ExchangeId,
    #[serde(default)]
    pub is_testnet: bool,
    pub api_key: String,
    pub api_secret: String,
    #[serde(default)]
    pub passphrase: String,
    #[serde(default)]
    pub clock_offset_ms: i64,
}

tokio::task_local! {
    static SCOPED_LEASE_ACCOUNTS: HashMap<ExchangeId, String>;
}

/// 线程安全的内存交易所凭据金库：底层以 `DashMap<ExchangeId, SubAccountCredential>` 与 `DashMap<AccountId, SubAccountCredential>` 动态映射托管，
/// 支持开闭扩展新交易所与协程级（`task_local`）零锁竞争子账户路由。
#[derive(Clone)]
pub struct CredentialVault {
    inner: Arc<RwLock<ExchangeCredentials>>,
    venue_defaults: Arc<DashMap<ExchangeId, SubAccountCredential>>,
    sub_accounts: Arc<DashMap<String, SubAccountCredential>>,
}

impl Default for CredentialVault {
    fn default() -> Self {
        Self::from_env()
    }
}

impl CredentialVault {
    pub fn from_env() -> Self {
        Self::from_credentials(ExchangeCredentials::from_env())
    }

    pub fn from_credentials(creds: ExchangeCredentials) -> Self {
        let vault = Self {
            inner: Arc::new(RwLock::new(creds.clone())),
            venue_defaults: Arc::new(DashMap::new()),
            sub_accounts: Arc::new(DashMap::new()),
        };
        vault.rebuild_venue_defaults_from_legacy(&creds);
        vault
    }

    fn rebuild_venue_defaults_from_legacy(&self, creds: &ExchangeCredentials) {
        self.venue_defaults.clear();
        let insert_opt = |ex: ExchangeId, k: &Option<String>, s: &Option<String>, p: Option<&String>| {
            if k.is_some() || s.is_some() {
                self.venue_defaults.insert(
                    ex,
                    SubAccountCredential {
                        account_id: format!("{}-default", ex.as_str()),
                        exchange: ex,
                        is_testnet: false,
                        api_key: k.clone().unwrap_or_default(),
                        api_secret: s.clone().unwrap_or_default(),
                        passphrase: p.cloned().unwrap_or_default(),
                        clock_offset_ms: 0,
                    },
                );
            }
        };
        insert_opt(ExchangeId::Binance, &creds.binance_key, &creds.binance_secret, None);
        insert_opt(
            ExchangeId::Okx,
            &creds.okx_key,
            &creds.okx_secret,
            creds.okx_passphrase.as_ref(),
        );
        insert_opt(ExchangeId::Bybit, &creds.bybit_key, &creds.bybit_secret, None);
        insert_opt(ExchangeId::Astralx, &creds.astralx_key, &creds.astralx_secret, None);
        insert_opt(ExchangeId::Hotcoin, &creds.hotcoin_key, &creds.hotcoin_secret, None);
        insert_opt(
            ExchangeId::Hyperliquid,
            &creds.hyperliquid_key,
            &creds.hyperliquid_secret,
            None,
        );
    }

    /// 判断绑定的账户标识是否显式指向交易所默认主账户哨兵。
    /// 判断给定的账户标识是否为指定交易所的默认主账户哨兵名（如 `binance-default`）。
    pub fn is_default_account_sentinel(ex: ExchangeId, account_id: &str) -> bool {
        let trimmed = account_id.trim();
        trimmed.is_empty()
            || trimmed.eq_ignore_ascii_case("venue-default")
            || trimmed.eq_ignore_ascii_case(&format!("{}-default", ex.as_str()))
    }

    /// 将 `ExchangeCredentials` 中指定交易所的密钥槽位清空或替换为给定值。
    fn set_exchange_slot(
        creds: &mut ExchangeCredentials,
        ex: ExchangeId,
        key_opt: Option<String>,
        sec_opt: Option<String>,
        pass_opt: Option<String>,
    ) {
        match ex {
            ExchangeId::Binance => {
                creds.binance_key = key_opt;
                creds.binance_secret = sec_opt;
            }
            ExchangeId::Okx => {
                creds.okx_key = key_opt;
                creds.okx_secret = sec_opt;
                creds.okx_passphrase = pass_opt;
            }
            ExchangeId::Bybit => {
                creds.bybit_key = key_opt;
                creds.bybit_secret = sec_opt;
            }
            ExchangeId::Astralx => {
                creds.astralx_key = key_opt;
                creds.astralx_secret = sec_opt;
            }
            ExchangeId::Hotcoin => {
                creds.hotcoin_key = key_opt;
                creds.hotcoin_secret = sec_opt;
            }
            ExchangeId::Hyperliquid => {
                creds.hyperliquid_key = key_opt;
                creds.hyperliquid_secret = sec_opt;
            }
        }
    }

    /// 无空窗原子同步控制面分配给当前工作节点的子账户凭据字典（先更新/插入新键，再保留有效键，消除 `clear()` 空窗期）。
    pub fn sync_sub_accounts(&self, accounts: HashMap<String, SubAccountCredential>) {
        for (k, v) in &accounts {
            self.sub_accounts.insert(k.clone(), v.clone());
        }
        self.sub_accounts.retain(|k, _| accounts.contains_key(k));
    }

    /// 按 `account_id` O(1) 无全局写锁读取指定子账户凭据。
    pub fn credential_for_account(&self, account_id: &str) -> Option<SubAccountCredential> {
        self.sub_accounts
            .get(account_id.trim())
            .map(|e| e.value().clone())
    }

    /// 获取指定交易所在当前协程作用域下实际生效的凭据：若显式绑定了非默认子账户但未命中 `sub_accounts`，严格返回 `None`（Fail-Closed，严禁静默回退主账户）。
    pub fn active_credential_for(&self, ex: ExchangeId) -> Option<SubAccountCredential> {
        if let Ok(Some(acc_id)) = SCOPED_LEASE_ACCOUNTS.try_with(|m| m.get(&ex).cloned()) {
            if !Self::is_default_account_sentinel(ex, &acc_id) {
                let sub = self.sub_accounts.get(acc_id.trim())?;
                if sub.exchange != ex || (sub.api_key.is_empty() && sub.api_secret.is_empty()) {
                    return None;
                }
                return Some(sub.value().clone());
            }
        }
        self.venue_defaults.get(&ex).map(|e| e.value().clone())
    }

    /// 动态注册或替换任意交易所默认凭据（开闭扩展接口，新增第 7 家交易所无需改动结构体字段）。
    pub fn upsert_venue_default(&self, cred: SubAccountCredential) {
        self.venue_defaults.insert(cred.exchange, cred);
    }

    /// 返回当前已缓存的全部子账户凭据快照列表（供私有 WebSocket 实时账户流按子账户建立监听）。
    pub fn list_sub_accounts(&self) -> Vec<SubAccountCredential> {
        self.sub_accounts.iter().map(|e| e.value().clone()).collect()
    }

    /// 在指定策略租约的子账户作用域内执行异步下单任务，确保同节点多策略并发使用各自绑定的独立子账户。
    pub async fn with_scoped_accounts<F, T>(
        &self,
        exchange_accounts: HashMap<ExchangeId, String>,
        fut: F,
    ) -> T
    where
        F: std::future::Future<Output = T>,
    {
        if exchange_accounts.is_empty() {
            fut.await
        } else {
            SCOPED_LEASE_ACCOUNTS.scope(exchange_accounts, fut).await
        }
    }

    /// 判断当前异步任务上下文是否为指定交易所绑定了非默认子账户覆盖（覆盖或子账户缺失时一律跳过共享单账户 WS 发单通道）。
    pub fn has_scoped_subaccount_override(&self, ex: ExchangeId) -> bool {
        let Ok(Some(acc_id)) = SCOPED_LEASE_ACCOUNTS.try_with(|m| m.get(&ex).cloned()) else {
            return false;
        };
        if Self::is_default_account_sentinel(ex, &acc_id) {
            return false;
        }
        let Some(sub) = self.sub_accounts.get(acc_id.trim()) else {
            return true;
        };
        let default_key = self
            .venue_defaults
            .get(&ex)
            .map(|d| d.api_key.clone());
        default_key.as_deref() != Some(sub.api_key.as_str())
    }

    /// 返回当前协程作用域为指定交易所绑定的显式子账户 ID（未绑定或为默认哨兵时返回 `None`）。
    pub fn active_scoped_account_id(&self, ex: ExchangeId) -> Option<String> {
        SCOPED_LEASE_ACCOUNTS
            .try_with(|m| m.get(&ex).cloned())
            .ok()
            .flatten()
            .filter(|id| !Self::is_default_account_sentinel(ex, id))
    }

    /// 判断当前协程作用域是否为指定交易所绑定了独立子账户（绑定时禁止复用主账户单连接 WS 发单/撤单/缓存）。
    pub fn has_active_scoped_account(&self, ex: ExchangeId) -> bool {
        SCOPED_LEASE_ACCOUNTS
            .try_with(|m| {
                m.get(&ex)
                    .is_some_and(|acc_id| !Self::is_default_account_sentinel(ex, acc_id))
            })
            .unwrap_or(false)
    }

    /// 导出当前协程作用域绑定的全量交易所子账户有序映射（用于 Crash WAL 落盘与审计追踪）。
    pub fn active_scoped_accounts_btree(&self) -> BTreeMap<ExchangeId, String> {
        SCOPED_LEASE_ACCOUNTS
            .try_with(|m| {
                m.iter()
                    .filter(|(_, v)| !v.trim().is_empty())
                    .map(|(k, v)| (*k, v.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// 返回指定交易所在当前协程生效凭据下的时钟偏移校准值（毫秒）。
    pub fn active_clock_offset_ms(&self, ex: ExchangeId) -> i64 {
        self.active_credential_for(ex)
            .map(|c| c.clock_offset_ms)
            .unwrap_or(0)
    }

    /// 返回指定交易所在当前协程生效凭据下是否处于交易所模拟盘/测试网模式。
    pub fn active_is_testnet(&self, ex: ExchangeId) -> bool {
        self.active_credential_for(ex)
            .map(|c| c.is_testnet)
            .unwrap_or(false)
    }

    /// 枚举指定交易所已配置的全部有效账户凭据（主账户 + 所有去重后的子账户），供紧急全平遍历。
    pub fn all_configured_accounts_for(&self, ex: ExchangeId) -> Vec<SubAccountCredential> {
        let mut out = Vec::new();
        let mut seen_keys = Vec::<(String, String)>::new();
        if let Some(def) = self.venue_defaults.get(&ex) {
            let c = def.value().clone();
            if !c.api_key.is_empty() || !c.api_secret.is_empty() {
                seen_keys.push((c.api_key.clone(), c.api_secret.clone()));
                out.push(c);
            }
        }
        let mut subs: Vec<SubAccountCredential> = self
            .sub_accounts
            .iter()
            .filter(|e| e.value().exchange == ex)
            .map(|e| e.value().clone())
            .collect();
        subs.sort_by(|a, b| a.account_id.cmp(&b.account_id));
        for sub in subs {
            if sub.api_key.is_empty() && sub.api_secret.is_empty() {
                continue;
            }
            let fp = (sub.api_key.clone(), sub.api_secret.clone());
            if !seen_keys.contains(&fp) {
                seen_keys.push(fp);
                out.push(sub);
            }
        }
        out
    }

    /// 获取当前任务生效的交易所凭据（显式绑定子账户但未命中 `sub_accounts` 时严格置空对应交易所凭据，Fail-Closed 严禁泄露主账户）。
    pub fn get(&self) -> ExchangeCredentials {
        let mut creds = self.inner.read().clone();
        let scoped = SCOPED_LEASE_ACCOUNTS.try_with(|m| m.clone()).ok();
        let Some(map) = scoped else {
            return creds;
        };
        if map.is_empty() {
            return creds;
        }
        for (ex, acc_id) in map {
            if Self::is_default_account_sentinel(ex, &acc_id) {
                continue;
            }
            let Some(sub) = self.sub_accounts.get(acc_id.trim()) else {
                Self::set_exchange_slot(&mut creds, ex, None, None, None);
                continue;
            };
            if sub.exchange != ex || (sub.api_key.is_empty() && sub.api_secret.is_empty()) {
                Self::set_exchange_slot(&mut creds, ex, None, None, None);
                continue;
            }
            let key_opt = (!sub.api_key.is_empty()).then(|| sub.api_key.clone());
            let sec_opt = (!sub.api_secret.is_empty()).then(|| sub.api_secret.clone());
            let pass_opt = (!sub.passphrase.is_empty()).then(|| sub.passphrase.clone());
            Self::set_exchange_slot(&mut creds, ex, key_opt, sec_opt, pass_opt);
        }
        creds
    }

    pub fn masked_status(&self) -> CredentialsStatusSnapshot {
        let g = self.inner.read();
        let bn = g.binance_key.is_some() && g.binance_secret.is_some();
        let ok = g.okx_key.is_some() && g.okx_secret.is_some() && g.okx_passphrase.is_some();
        let by = g.bybit_key.is_some() && g.bybit_secret.is_some();
        let ax = g.astralx_key.is_some();
        let hc = g.hotcoin_key.is_some() && g.hotcoin_secret.is_some();
        let hl = g.hyperliquid_secret.is_some();
        CredentialsStatusSnapshot {
            binance_configured: bn,
            binance_key_masked: mask_secret(&g.binance_key),
            okx_configured: ok,
            okx_key_masked: mask_secret(&g.okx_key),
            bybit_configured: by,
            bybit_key_masked: mask_secret(&g.bybit_key),
            astralx_configured: ax,
            astralx_key_masked: mask_secret(&g.astralx_key),
            hotcoin_configured: hc,
            hotcoin_key_masked: mask_secret(&g.hotcoin_key),
            hyperliquid_configured: hl,
            hyperliquid_key_masked: mask_secret(&g.hyperliquid_key),
            any_live_ready: bn || ok || by || ax || hc || hl,
        }
    }

    pub fn update(&self, payload: UpdateCredentialsPayload) {
        let mut g = self.inner.write();
        if let Some(ex) = payload.clear_exchange {
            match ex {
                ExchangeId::Binance => {
                    g.binance_key = None;
                    g.binance_secret = None;
                }
                ExchangeId::Okx => {
                    g.okx_key = None;
                    g.okx_secret = None;
                    g.okx_passphrase = None;
                }
                ExchangeId::Bybit => {
                    g.bybit_key = None;
                    g.bybit_secret = None;
                }
                ExchangeId::Astralx => {
                    g.astralx_key = None;
                    g.astralx_secret = None;
                }
                ExchangeId::Hotcoin => {
                    g.hotcoin_key = None;
                    g.hotcoin_secret = None;
                }
                ExchangeId::Hyperliquid => {
                    g.hyperliquid_key = None;
                    g.hyperliquid_secret = None;
                }
            }
        }
        let apply = |slot: &mut Option<String>, incoming: Option<String>| {
            if let Some(val) = incoming {
                let trimmed = val.trim().to_string();
                if trimmed.is_empty() {
                    *slot = None;
                } else {
                    *slot = Some(trimmed);
                }
            }
        };
        apply(&mut g.binance_key, payload.binance_key);
        apply(&mut g.binance_secret, payload.binance_secret);
        apply(&mut g.okx_key, payload.okx_key);
        apply(&mut g.okx_secret, payload.okx_secret);
        apply(&mut g.okx_passphrase, payload.okx_passphrase);
        apply(&mut g.bybit_key, payload.bybit_key);
        apply(&mut g.bybit_secret, payload.bybit_secret);
        apply(&mut g.astralx_key, payload.astralx_key);
        apply(&mut g.astralx_secret, payload.astralx_secret);
        apply(&mut g.hotcoin_key, payload.hotcoin_key);
        apply(&mut g.hotcoin_secret, payload.hotcoin_secret);
        apply(&mut g.hyperliquid_key, payload.hyperliquid_key);
        apply(&mut g.hyperliquid_secret, payload.hyperliquid_secret);
        let snap = g.clone();
        drop(g);
        self.rebuild_venue_defaults_from_legacy(&snap);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_default_vault() -> CredentialVault {
        CredentialVault::from_credentials(ExchangeCredentials {
            binance_key: Some("MAIN_BN_KEY".into()),
            binance_secret: Some("MAIN_BN_SEC".into()),
            okx_key: Some("MAIN_OKX_KEY".into()),
            okx_secret: Some("MAIN_OKX_SEC".into()),
            okx_passphrase: Some("MAIN_OKX_PASS".into()),
            bybit_key: Some("MAIN_BYB_KEY".into()),
            bybit_secret: Some("MAIN_BYB_SEC".into()),
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn scoped_subaccount_miss_fails_closed_and_never_leaks_venue_defaults() {
        let vault = sample_default_vault();
        assert_eq!(
            vault.active_credential_for(ExchangeId::Binance).unwrap().api_key,
            "MAIN_BN_KEY"
        );

        let scoped_missing = HashMap::from([
            (ExchangeId::Binance, "bn-canary-sub-01".to_string()),
            (ExchangeId::Okx, "okx-canary-sub-01".to_string()),
        ]);
        vault
            .with_scoped_accounts(scoped_missing, async {
                assert!(
                    vault.active_credential_for(ExchangeId::Binance).is_none(),
                    "missing scoped subaccount must fail closed"
                );
                assert!(vault.active_credential_for(ExchangeId::Okx).is_none());
                assert!(vault.has_active_scoped_account(ExchangeId::Binance));
                let eff = vault.get();
                assert!(eff.binance_key.is_none());
                assert!(eff.binance_secret.is_none());
                assert!(eff.okx_key.is_none());
                assert!(eff.okx_secret.is_none());
                assert!(eff.okx_passphrase.is_none());
                // Unscoped exchange in the same map still accesses its own default
                assert_eq!(eff.bybit_key.as_deref(), Some("MAIN_BYB_KEY"));
            })
            .await;

        let scoped_default = HashMap::from([(ExchangeId::Binance, "venue-default".to_string())]);
        vault
            .with_scoped_accounts(scoped_default, async {
                assert_eq!(
                    vault.active_credential_for(ExchangeId::Binance).unwrap().api_key,
                    "MAIN_BN_KEY"
                );
                assert!(!vault.has_active_scoped_account(ExchangeId::Binance));
                assert_eq!(vault.get().binance_key.as_deref(), Some("MAIN_BN_KEY"));
            })
            .await;
    }

    #[tokio::test]
    async fn sync_sub_accounts_atomic_upsert_retain_and_exchange_isolation() {
        let vault = sample_default_vault();
        vault.sync_sub_accounts(HashMap::from([
            (
                "bn-sub-a".to_string(),
                SubAccountCredential {
                    account_id: "bn-sub-a".into(),
                    exchange: ExchangeId::Binance,
                    is_testnet: true,
                    api_key: "SUB_A_KEY".into(),
                    api_secret: "SUB_A_SEC".into(),
                    passphrase: String::new(),
                    clock_offset_ms: 120,
                },
            ),
            (
                "bn-sub-stale".to_string(),
                SubAccountCredential {
                    account_id: "bn-sub-stale".into(),
                    exchange: ExchangeId::Binance,
                    is_testnet: false,
                    api_key: "STALE_KEY".into(),
                    api_secret: "STALE_SEC".into(),
                    passphrase: String::new(),
                    clock_offset_ms: 0,
                },
            ),
        ]));

        // Atomic refresh replaces bn-sub-a and prunes bn-sub-stale
        vault.sync_sub_accounts(HashMap::from([(
            "bn-sub-a".to_string(),
            SubAccountCredential {
                account_id: "bn-sub-a".into(),
                exchange: ExchangeId::Binance,
                is_testnet: true,
                api_key: "SUB_A_ROTATED".into(),
                api_secret: "SUB_A_SEC2".into(),
                passphrase: String::new(),
                clock_offset_ms: 55,
            },
        )]));
        assert!(vault.credential_for_account("bn-sub-stale").is_none());

        vault
            .with_scoped_accounts(
                HashMap::from([
                    (ExchangeId::Binance, "bn-sub-a".to_string()),
                    // Cross-exchange mismatch: binding a Binance subaccount to OKX must fail closed!
                    (ExchangeId::Okx, "bn-sub-a".to_string()),
                ]),
                async {
                    let bn = vault.active_credential_for(ExchangeId::Binance).unwrap();
                    assert_eq!(bn.api_key, "SUB_A_ROTATED");
                    assert!(vault.active_is_testnet(ExchangeId::Binance));
                    assert_eq!(vault.active_clock_offset_ms(ExchangeId::Binance), 55);
                    assert!(vault.active_credential_for(ExchangeId::Okx).is_none());
                    assert!(vault.get().okx_key.is_none());
                },
            )
            .await;
    }
}
