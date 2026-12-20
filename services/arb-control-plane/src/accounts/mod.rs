//! 多交易所账户与加密凭证注册表（`AccountRegistry`）：管理主网/测试网/本地模拟账户池、令牌桶防封禁限流与 AES-256-GCM 凭证解密。

mod region;
mod verifier;
pub use region::{
    default_exchange_region_profile, extract_edge_pop_from_headers,
    region_timezone_from_cloud_region, region_timezone_from_iata_pop,
};
pub use verifier::{
    detect_exchange_withdraw_permission, is_hyperliquid_l1_master_private_key,
    AccountDiagnosticsReport,
};
use verifier::MutexExt;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::execution::live::{verify_exchange_credentials, WalletBalanceQuery};
use crate::persistence::RelationalStore;
use crate::security::{mask_api_key, SecretCipher};
use crate::types::ExchangeId;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountEnvironment {
    Mainnet,
    ExchangeTestnet,
    LocalPaper,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountMarginMode {
    /// Separate Spot and USD-M Futures wallets requiring internal transfers
    ClassicSplit,
    /// Unified Trading Account (UTA / Portfolio Margin) sharing collateral across Spot & Perp
    UnifiedTradingAccount,
}

/// 当前密钥最近一次只读验证的结果。仅保留状态和检查时间，重启后重新验证。
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct CredentialAccess {
    pub authenticated: bool,
    pub checked_at_ms: i64,
}

fn default_account_version() -> u64 {
    1
}

fn default_true() -> bool {
    true
}

fn default_max_orders_per_sec() -> u32 {
    10
}

fn default_rest_weight_per_min() -> u32 {
    1200
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeAccount {
    pub account_id: String,
    pub label: String,
    pub exchange: ExchangeId,
    pub enabled: bool,
    pub environment: AccountEnvironment,
    pub margin_mode: AccountMarginMode,
    pub vip_tier: String,
    /// Supports negative values for Maker fee rebates (e.g., -0.5 bps)
    pub spot_maker_bps: Decimal,
    pub spot_taker_bps: Decimal,
    pub perp_maker_bps: Decimal,
    pub perp_taker_bps: Decimal,
    /// True if fees are deducted in BNB/OKB/MNT rather than Base Asset on Spot Buys
    pub platform_token_fee_discount: bool,
    pub max_orders_per_sec: u32,
    pub rest_weight_per_min: u32,
    pub api_key_masked: String,
    #[serde(default)]
    pub has_api_key: bool,
    #[serde(default)]
    pub has_api_secret: bool,
    #[serde(default)]
    pub has_passphrase: bool,
    #[serde(default = "default_true")]
    pub credentials_decryptable: bool,
    #[serde(default, skip_serializing)]
    pub encrypted_api_key: String,
    #[serde(default, skip_serializing)]
    pub encrypted_api_secret: String,
    #[serde(default, skip_serializing)]
    pub encrypted_passphrase: String,
    pub clock_offset_ms: i64,
    pub last_rtt_ms: Option<u64>,
    pub last_health_status: String,
    #[serde(default)]
    pub credential_access: Option<CredentialAccess>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_verify_outcome: Option<crate::execution::live::CredentialVerifyOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_verify_error: Option<String>,
    /// 费率来源：`"exchange_api"` / `"venue_default"` / `"paper_custom"`。
    #[serde(default)]
    pub fee_source: String,
    /// 最近一次向交易所成功拉取或确认费率的毫秒时间戳。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fee_synced_at_ms: Option<i64>,
    pub withdraw_permission_warning: bool,
    #[serde(default)]
    pub recommended_region: String,
    #[serde(default)]
    pub server_timezone: String,
    #[serde(default)]
    pub server_utc_offset: String,
    #[serde(default)]
    pub detected_edge_pop: String,
    #[serde(default)]
    pub region_detect_source: String,
    /// 底层物理账户/密钥脱敏指纹（同一 Hyperliquid 主钱包地址或同一 API Key 共享相同指纹，用于识别假子账户与多策略密钥共用）。
    #[serde(default)]
    pub credential_fingerprint: String,
    /// 乐观锁（CAS）单调递增实体修订版本号（防止多管理员并发覆盖密钥或费率配置）。
    #[serde(default = "default_account_version")]
    pub version: u64,
}

/// Internal database storage model that preserves AES-256-GCM `enc:v1:...` ciphertexts at rest
/// while keeping `ExchangeAccount`'s public HTTP/WS `skip_serializing` guard intact.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedExchangeAccount {
    account_id: String,
    label: String,
    exchange: ExchangeId,
    enabled: bool,
    environment: AccountEnvironment,
    margin_mode: AccountMarginMode,
    vip_tier: String,
    spot_maker_bps: Decimal,
    spot_taker_bps: Decimal,
    perp_maker_bps: Decimal,
    perp_taker_bps: Decimal,
    platform_token_fee_discount: bool,
    max_orders_per_sec: u32,
    rest_weight_per_min: u32,
    api_key_masked: String,
    #[serde(default)]
    encrypted_api_key: String,
    #[serde(default)]
    encrypted_api_secret: String,
    #[serde(default)]
    encrypted_passphrase: String,
    #[serde(default)]
    clock_offset_ms: i64,
    #[serde(default)]
    last_rtt_ms: Option<u64>,
    #[serde(default)]
    last_health_status: String,
    #[serde(default)]
    withdraw_permission_warning: bool,
    #[serde(default)]
    recommended_region: String,
    #[serde(default)]
    server_timezone: String,
    #[serde(default)]
    server_utc_offset: String,
    #[serde(default)]
    detected_edge_pop: String,
    #[serde(default)]
    region_detect_source: String,
    #[serde(default)]
    fee_source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fee_synced_at_ms: Option<i64>,
    #[serde(default = "default_account_version")]
    version: u64,
}

impl From<&ExchangeAccount> for PersistedExchangeAccount {
    fn from(a: &ExchangeAccount) -> Self {
        Self {
            account_id: a.account_id.clone(),
            label: a.label.clone(),
            exchange: a.exchange,
            enabled: a.enabled,
            environment: a.environment,
            margin_mode: a.margin_mode,
            vip_tier: a.vip_tier.clone(),
            spot_maker_bps: a.spot_maker_bps,
            spot_taker_bps: a.spot_taker_bps,
            perp_maker_bps: a.perp_maker_bps,
            perp_taker_bps: a.perp_taker_bps,
            platform_token_fee_discount: a.platform_token_fee_discount,
            max_orders_per_sec: a.max_orders_per_sec,
            rest_weight_per_min: a.rest_weight_per_min,
            api_key_masked: a.api_key_masked.clone(),
            encrypted_api_key: a.encrypted_api_key.clone(),
            encrypted_api_secret: a.encrypted_api_secret.clone(),
            encrypted_passphrase: a.encrypted_passphrase.clone(),
            clock_offset_ms: a.clock_offset_ms,
            last_rtt_ms: a.last_rtt_ms,
            last_health_status: a.last_health_status.clone(),
            withdraw_permission_warning: a.withdraw_permission_warning,
            recommended_region: a.recommended_region.clone(),
            server_timezone: a.server_timezone.clone(),
            server_utc_offset: a.server_utc_offset.clone(),
            detected_edge_pop: a.detected_edge_pop.clone(),
            region_detect_source: a.region_detect_source.clone(),
            fee_source: a.fee_source.clone(),
            fee_synced_at_ms: a.fee_synced_at_ms,
            version: a.version.max(1),
        }
    }
}

impl From<PersistedExchangeAccount> for ExchangeAccount {
    fn from(a: PersistedExchangeAccount) -> Self {
        let mut acc = Self {
            account_id: a.account_id,
            label: a.label,
            exchange: a.exchange,
            enabled: a.enabled,
            environment: a.environment,
            margin_mode: a.margin_mode,
            vip_tier: a.vip_tier,
            spot_maker_bps: a.spot_maker_bps,
            spot_taker_bps: a.spot_taker_bps,
            perp_maker_bps: a.perp_maker_bps,
            perp_taker_bps: a.perp_taker_bps,
            platform_token_fee_discount: a.platform_token_fee_discount,
            max_orders_per_sec: a.max_orders_per_sec,
            rest_weight_per_min: a.rest_weight_per_min,
            api_key_masked: a.api_key_masked,
            has_api_key: !a.encrypted_api_key.is_empty(),
            has_api_secret: !a.encrypted_api_secret.is_empty(),
            has_passphrase: !a.encrypted_passphrase.is_empty(),
            credentials_decryptable: true,
            credential_access: None,
            last_verify_outcome: None,
            last_verify_error: None,
            fee_source: if !a.fee_source.is_empty() {
                a.fee_source
            } else if a.environment == AccountEnvironment::LocalPaper {
                "paper_custom".to_string()
            } else {
                "venue_default".to_string()
            },
            fee_synced_at_ms: a.fee_synced_at_ms,
            encrypted_api_key: a.encrypted_api_key,
            encrypted_api_secret: a.encrypted_api_secret,
            encrypted_passphrase: a.encrypted_passphrase,
            clock_offset_ms: a.clock_offset_ms,
            last_rtt_ms: a.last_rtt_ms,
            last_health_status: a.last_health_status,
            withdraw_permission_warning: a.withdraw_permission_warning,
            recommended_region: a.recommended_region,
            server_timezone: a.server_timezone,
            server_utc_offset: a.server_utc_offset,
            detected_edge_pop: a.detected_edge_pop,
            region_detect_source: a.region_detect_source,
            credential_fingerprint: String::new(),
            version: a.version.max(1),
        };
        acc.ensure_region_populated();
        acc
    }
}

/// 根据交易所与明文 API Key（Hyperliquid 为主钱包/子账户 `0x...` 地址）生成不可逆物理身份指纹。
pub fn compute_credential_fingerprint(exchange: ExchangeId, raw_api_key: &str) -> String {
    use sha2::{Digest, Sha256};
    let trimmed = raw_api_key.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let canonical = if exchange == ExchangeId::Hyperliquid {
        let stripped = trimmed
            .strip_prefix("0x")
            .or_else(|| trimmed.strip_prefix("0X"))
            .unwrap_or(trimmed)
            .to_ascii_lowercase();
        format!("hyperliquid:wallet:0x{}", stripped)
    } else {
        format!("{}:key:{}", exchange.as_str(), trimmed)
    };
    let digest = Sha256::digest(canonical.as_bytes());
    format!("{}:{}", exchange.as_str(), hex::encode(&digest[..8]))
}

impl ExchangeAccount {
    /// 返回账户底层物理身份键（优先使用密钥/钱包地址指纹，未配密钥时回退为 `account_id`）。
    pub fn physical_identity_key(&self) -> String {
        if !self.credential_fingerprint.is_empty() {
            self.credential_fingerprint.clone()
        } else {
            format!("acct:{}:{}", self.exchange.as_str(), self.account_id)
        }
    }

    /// 校验检测所用的交易所、环境和加密凭证是否仍与当前账户一致。
    pub(crate) fn same_credentials(&self, tested: &Self) -> bool {
        let same_venue = self.exchange == tested.exchange && self.environment == tested.environment;
        let same_key_pair = self.encrypted_api_key == tested.encrypted_api_key
            && self.encrypted_api_secret == tested.encrypted_api_secret;
        same_venue && same_key_pair && self.encrypted_passphrase == tested.encrypted_passphrase
    }

    /// 判断该账户是否已具备对应交易所所需的 API 凭证（AstralX 支持单 API Key 模式，OKX 需同时具备口令）。
    pub fn has_api_credentials(&self) -> bool {
        match self.exchange {
            ExchangeId::Astralx => !self.encrypted_api_key.is_empty(),
            ExchangeId::Okx => {
                !self.encrypted_api_key.is_empty()
                    && !self.encrypted_api_secret.is_empty()
                    && !self.encrypted_passphrase.is_empty()
            }
            ExchangeId::Binance
            | ExchangeId::Bybit
            | ExchangeId::Hotcoin
            | ExchangeId::Hyperliquid => {
                !self.encrypted_api_key.is_empty() && !self.encrypted_api_secret.is_empty()
            }
        }
    }

    /// Returns effective Spot REST base URL respecting Mainnet vs Official Exchange Testnet.
    pub fn effective_spot_rest_url(&self) -> &'static str {
        match (self.exchange, self.environment) {
            (ExchangeId::Binance, AccountEnvironment::ExchangeTestnet) => {
                "https://testnet.binance.vision"
            }
            (ExchangeId::Binance, _) => "https://data-api.binance.vision",
            (ExchangeId::Okx, _) => "https://www.okx.com",
            (ExchangeId::Bybit, AccountEnvironment::ExchangeTestnet) => {
                "https://api-testnet.bybit.com"
            }
            (ExchangeId::Bybit, _) => "https://api.bybit.com",
            (ExchangeId::Astralx, _) => "https://www.astralx.com",
            (ExchangeId::Hotcoin, _) => "https://api.hotcoinfin.com",
            (ExchangeId::Hyperliquid, AccountEnvironment::ExchangeTestnet) => {
                "https://api.hyperliquid-testnet.xyz"
            }
            (ExchangeId::Hyperliquid, _) => "https://api.hyperliquid.xyz",
        }
    }

    /// 当推荐地区与服务器时区尚未填充（例如反序列化旧版历史记录）时，按交易所撮合核心机房基线自动补全。
    pub fn ensure_region_populated(&mut self) {
        if !self.recommended_region.is_empty() && !self.server_timezone.is_empty() {
            return;
        }
        let (region, tz, offset) = default_exchange_region_profile(self.exchange);
        self.recommended_region = region.to_string();
        self.server_timezone = tz.to_string();
        self.server_utc_offset = offset.to_string();
        if self.region_detect_source.is_empty() {
            self.region_detect_source = "topology_auto".to_string();
        }
    }
}


impl arb_ledger::SettlementAccountDescriptor for ExchangeAccount {
    fn account_id(&self) -> &str {
        &self.account_id
    }
    fn exchange(&self) -> ExchangeId {
        self.exchange
    }
    fn is_mainnet(&self) -> bool {
        self.environment == AccountEnvironment::Mainnet
    }
    fn physical_identity_key(&self) -> String {
        ExchangeAccount::physical_identity_key(self)
    }
}

/// Token-bucket rate limiter protecting an ExchangeAccount from HTTP 429/418 IP bans,
/// reserving the last 15% of capacity exclusively for emergency rollback / unwind orders.
pub struct AccountRateLimiter {
    tokens: f64,
    capacity: f64,
    refill_per_sec: f64,
    last_refill: Instant,
}

impl AccountRateLimiter {
    pub fn new(max_orders_per_sec: u32) -> Self {
        let cap = (max_orders_per_sec.max(2)) as f64;
        Self {
            tokens: cap,
            capacity: cap,
            refill_per_sec: cap,
            last_refill: Instant::now(),
        }
    }

    pub fn try_acquire(&mut self, is_emergency_unwind: bool) -> bool {
        let elapsed = self.last_refill.elapsed().as_secs_f64();
        if elapsed > 0.0 {
            self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
            self.last_refill = Instant::now();
        }
        let reserve_floor = if is_emergency_unwind {
            0.0
        } else {
            (self.capacity * 0.15).max(1.0)
        };
        if self.tokens - 1.0 >= reserve_floor {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpsertAccountPayload {
    pub account_id: String,
    pub label: String,
    pub exchange: ExchangeId,
    pub enabled: bool,
    pub environment: AccountEnvironment,
    pub margin_mode: AccountMarginMode,
    #[serde(default)]
    pub vip_tier: String,
    pub spot_maker_bps: Decimal,
    pub spot_taker_bps: Decimal,
    pub perp_maker_bps: Decimal,
    pub perp_taker_bps: Decimal,
    #[serde(default)]
    pub platform_token_fee_discount: bool,
    #[serde(default = "default_max_orders_per_sec", alias = "order_rate_limit_per_sec")]
    pub max_orders_per_sec: u32,
    #[serde(default = "default_rest_weight_per_min")]
    pub rest_weight_per_min: u32,
    pub raw_api_key: Option<String>,
    pub raw_api_secret: Option<String>,
    pub raw_passphrase: Option<String>,
    #[serde(default)]
    pub clear_credentials: bool,
}

#[derive(Clone)]
pub struct AccountRegistry {
    accounts: Arc<RwLock<HashMap<String, ExchangeAccount>>>,
    limiters: Arc<Mutex<HashMap<String, AccountRateLimiter>>>,
    cipher: SecretCipher,
    http: Client,
    db: Option<RelationalStore>,
}

impl Default for AccountRegistry {
    fn default() -> Self {
        Self::new(SecretCipher::from_env())
    }
}

impl AccountRegistry {
    pub fn new(cipher: SecretCipher) -> Self {
        Self::new_with_db_and_seed(cipher, None, false)
    }

    pub fn new_with_db(cipher: SecretCipher, db: Option<RelationalStore>) -> Self {
        Self::new_with_db_and_seed(cipher, db, false)
    }

    /// 初始化多账户加密注册表，仅当 `seed_demo_data` 显式为 `true` 时在空库注入本地模拟盘演示账户。
    pub fn new_with_db_and_seed(
        cipher: SecretCipher,
        db: Option<RelationalStore>,
        seed_demo_data: bool,
    ) -> Self {
        let http = Client::builder()
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(4))
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(4)
            .timeout(Duration::from_secs(10))
            .build()
            .expect("http client");
        let reg = Self {
            accounts: Arc::new(RwLock::new(HashMap::new())),
            limiters: Arc::new(Mutex::new(HashMap::new())),
            cipher,
            http,
            db,
        };

        let loaded_count = reg.reload_from_db();

        if seed_demo_data {
            if loaded_count == 0 {
                reg.seed_defaults();
                reg.flush_all_to_db();
            } else {
                reg.ensure_hotcoin_default_seeded();
                reg.ensure_hyperliquid_default_seeded();
            }
        } else if loaded_count > 0 {
            reg.ensure_hyperliquid_default_seeded();
        }
        reg
    }

    /// 从持久化后端重新水合全部交易所账户与限流器（供存量旧表一键导入 `arb_v7_*` 后热刷新内存状态）。
    pub fn reload_from_db(&self) -> usize {
        let mut loaded_count = 0usize;
        if let Some(ref store) = self.db {
            if let Ok(rows) = store.load_accounts_json() {
                let mut acc_guard = self.accounts.write();
                let mut lim_guard = self.limiters.lock();
                for raw in rows {
                    if let Ok(persisted) = serde_json::from_str::<PersistedExchangeAccount>(&raw) {
                        let mut acc = ExchangeAccount::from(persisted);
                        acc.credentials_decryptable = self.compute_decryptable(
                            &acc.encrypted_api_key,
                            &acc.encrypted_api_secret,
                            &acc.encrypted_passphrase,
                        );
                        if !acc.encrypted_api_key.is_empty() && acc.credentials_decryptable {
                            if let Ok(raw_k) = self.cipher.decrypt(&acc.encrypted_api_key) {
                                acc.credential_fingerprint =
                                    compute_credential_fingerprint(acc.exchange, &raw_k);
                            }
                        }
                        lim_guard.insert(
                            acc.account_id.clone(),
                            AccountRateLimiter::new(acc.max_orders_per_sec),
                        );
                        acc_guard.insert(acc.account_id.clone(), acc);
                        loaded_count += 1;
                    }
                }
            }
        }
        loaded_count
    }

    /// 当从既有持久化数据库加载账户且尚未包含任何 Hyperliquid 账户时，自动补种默认零下单观测账户以便实时行情对比开箱即用。
    pub(super) fn ensure_hyperliquid_default_seeded(&self) {
        let has_hl = self
            .accounts
            .read()
            .values()
            .any(|a| a.exchange == ExchangeId::Hyperliquid);
        if has_hl {
            return;
        }
        let default_hl = Self::default_hyperliquid_account();
        self.limiters.lock().insert(
            default_hl.account_id.clone(),
            AccountRateLimiter::new(default_hl.max_orders_per_sec),
        );
        self.accounts
            .write()
            .insert(default_hl.account_id.clone(), default_hl.clone());
        self.persist_account(&default_hl);
    }

    pub(super) fn default_hyperliquid_account() -> ExchangeAccount {
        ExchangeAccount {
            account_id: "hyperliquid-main".to_string(),
            label: "Hyperliquid L1 Perp DEX".to_string(),
            exchange: ExchangeId::Hyperliquid,
            enabled: true,
            environment: AccountEnvironment::LocalPaper,
            margin_mode: AccountMarginMode::UnifiedTradingAccount,
            vip_tier: "Base Tier (1h Funding / EIP-712)".to_string(),
            spot_maker_bps: dec!(4.00),
            spot_taker_bps: dec!(7.00),
            perp_maker_bps: dec!(1.50),
            perp_taker_bps: dec!(4.50),
            platform_token_fee_discount: false,
            max_orders_per_sec: 25,
            rest_weight_per_min: 1200,
            api_key_masked: String::new(),
            has_api_key: false,
            has_api_secret: false,
            has_passphrase: false,
            credentials_decryptable: true,
            encrypted_api_key: String::new(),
            encrypted_api_secret: String::new(),
            encrypted_passphrase: String::new(),
            clock_offset_ms: 0,
            last_rtt_ms: Some(15),
            last_health_status: "READY (L1 PAPER)".to_string(),
            credential_access: None,
            last_verify_outcome: None,
            last_verify_error: None,
            fee_source: "paper_custom".to_string(),
            fee_synced_at_ms: None,
            withdraw_permission_warning: false,
            recommended_region: "ap-northeast-1".to_string(),
            server_timezone: "Asia/Tokyo".to_string(),
            server_utc_offset: "UTC+9".to_string(),
            detected_edge_pop: String::new(),
            region_detect_source: "topology_auto".to_string(),
            credential_fingerprint: String::new(),
            version: 1,
        }
    }

    /// 当从既有持久化数据库加载账户且尚未包含任何 Hotcoin 账户时，自动补种默认模拟盘账户以便开箱即用。
    pub(super) fn ensure_hotcoin_default_seeded(&self) {
        let has_hotcoin = self
            .accounts
            .read()
            .values()
            .any(|a| a.exchange == ExchangeId::Hotcoin);
        if has_hotcoin {
            return;
        }
        let default_hotcoin = Self::default_hotcoin_account();
        self.limiters.lock().insert(
            default_hotcoin.account_id.clone(),
            AccountRateLimiter::new(default_hotcoin.max_orders_per_sec),
        );
        self.accounts
            .write()
            .insert(default_hotcoin.account_id.clone(), default_hotcoin.clone());
        self.persist_account(&default_hotcoin);
    }

    pub(super) fn default_hotcoin_account() -> ExchangeAccount {
        ExchangeAccount {
            account_id: "hotcoin-main".to_string(),
            label: "Hotcoin Global Master".to_string(),
            exchange: ExchangeId::Hotcoin,
            enabled: true,
            environment: AccountEnvironment::LocalPaper,
            margin_mode: AccountMarginMode::ClassicSplit,
            vip_tier: "VIP0 (API V1/Perp)".to_string(),
            spot_maker_bps: dec!(10.00),
            spot_taker_bps: dec!(20.00),
            perp_maker_bps: dec!(2.00),
            perp_taker_bps: dec!(6.00),
            platform_token_fee_discount: false,
            max_orders_per_sec: 15,
            rest_weight_per_min: 900,
            api_key_masked: String::new(),
            has_api_key: false,
            has_api_secret: false,
            has_passphrase: false,
            credentials_decryptable: true,
            encrypted_api_key: String::new(),
            encrypted_api_secret: String::new(),
            encrypted_passphrase: String::new(),
            clock_offset_ms: 0,
            last_rtt_ms: Some(16),
            last_health_status: "READY (PAPER)".to_string(),
            credential_access: None,
            last_verify_outcome: None,
            last_verify_error: None,
            fee_source: "paper_custom".to_string(),
            fee_synced_at_ms: None,
            withdraw_permission_warning: false,
            recommended_region: "ap-southeast-1".to_string(),
            server_timezone: "Asia/Singapore".to_string(),
            server_utc_offset: "UTC+8".to_string(),
            detected_edge_pop: String::new(),
            region_detect_source: "topology_auto".to_string(),
            credential_fingerprint: String::new(),
            version: 1,
        }
    }

    pub(super) fn persist_account(&self, acc: &ExchangeAccount) {
        if let Some(ref store) = self.db {
            let dto = PersistedExchangeAccount::from(acc);
            if let Ok(json_str) = serde_json::to_string(&dto) {
                let _ = store.upsert_account_json(
                    &acc.account_id,
                    acc.exchange.as_str(),
                    Utc::now().timestamp_millis(),
                    &json_str,
                );
            }
        }
    }

    pub fn flush_all_to_db(&self) {
        let snapshot: Vec<ExchangeAccount> = self.accounts.read().values().cloned().collect();
        for acc in &snapshot {
            self.persist_account(acc);
        }
    }

    pub(super) fn seed_defaults(&self) {
        let defaults = vec![
            ExchangeAccount {
                account_id: "bn-main".to_string(),
                label: "Binance Master (Classic)".to_string(),
                exchange: ExchangeId::Binance,
                enabled: true,
                environment: AccountEnvironment::LocalPaper,
                margin_mode: AccountMarginMode::ClassicSplit,
                vip_tier: "VIP0 (Standard)".to_string(),
                spot_maker_bps: dec!(10.00),
                spot_taker_bps: dec!(10.00),
                perp_maker_bps: dec!(2.00),
                perp_taker_bps: dec!(5.00),
                platform_token_fee_discount: false,
                max_orders_per_sec: 20,
                rest_weight_per_min: 1200,
                api_key_masked: String::new(),
                has_api_key: false,
                has_api_secret: false,
                has_passphrase: false,
            credentials_decryptable: true,
                encrypted_api_key: String::new(),
                encrypted_api_secret: String::new(),
                encrypted_passphrase: String::new(),
                clock_offset_ms: 0,
                last_rtt_ms: Some(12),
                last_health_status: "READY (PAPER)".to_string(),
                credential_access: None,
                last_verify_outcome: None,
                last_verify_error: None,
                fee_source: "paper_custom".to_string(),
                fee_synced_at_ms: None,
                withdraw_permission_warning: false,
                recommended_region: "ap-northeast-1".to_string(),
                server_timezone: "Asia/Tokyo".to_string(),
                server_utc_offset: "UTC+9".to_string(),
                detected_edge_pop: String::new(),
                region_detect_source: "topology_auto".to_string(),
                credential_fingerprint: String::new(),
                version: 1,
            },
            ExchangeAccount {
                account_id: "okx-uta-01".to_string(),
                label: "OKX Institutional UTA".to_string(),
                exchange: ExchangeId::Okx,
                enabled: true,
                environment: AccountEnvironment::LocalPaper,
                margin_mode: AccountMarginMode::UnifiedTradingAccount,
                vip_tier: "VIP0 (Regular Lv1)".to_string(),
                spot_maker_bps: dec!(8.00),
                spot_taker_bps: dec!(10.00),
                perp_maker_bps: dec!(2.00),
                perp_taker_bps: dec!(5.00),
                platform_token_fee_discount: false,
                max_orders_per_sec: 20,
                rest_weight_per_min: 1000,
                api_key_masked: String::new(),
                has_api_key: false,
                has_api_secret: false,
                has_passphrase: false,
            credentials_decryptable: true,
                encrypted_api_key: String::new(),
                encrypted_api_secret: String::new(),
                encrypted_passphrase: String::new(),
                clock_offset_ms: 0,
                last_rtt_ms: Some(15),
                last_health_status: "READY (UTA PAPER)".to_string(),
                credential_access: None,
                last_verify_outcome: None,
                last_verify_error: None,
                fee_source: "paper_custom".to_string(),
                fee_synced_at_ms: None,
                withdraw_permission_warning: false,
                recommended_region: "ap-east-1".to_string(),
                server_timezone: "Asia/Hong_Kong".to_string(),
                server_utc_offset: "UTC+8".to_string(),
                detected_edge_pop: String::new(),
                region_detect_source: "topology_auto".to_string(),
                credential_fingerprint: String::new(),
                version: 1,
            },
            ExchangeAccount {
                account_id: "bybit-uta-01".to_string(),
                label: "Bybit Prop Sub-01 (UTA)".to_string(),
                exchange: ExchangeId::Bybit,
                enabled: true,
                environment: AccountEnvironment::LocalPaper,
                margin_mode: AccountMarginMode::UnifiedTradingAccount,
                vip_tier: "VIP0 (Non-VIP)".to_string(),
                spot_maker_bps: dec!(10.00),
                spot_taker_bps: dec!(10.00),
                perp_maker_bps: dec!(2.00),
                perp_taker_bps: dec!(5.50),
                platform_token_fee_discount: false,
                max_orders_per_sec: 20,
                rest_weight_per_min: 1000,
                api_key_masked: String::new(),
                has_api_key: false,
                has_api_secret: false,
                has_passphrase: false,
            credentials_decryptable: true,
                encrypted_api_key: String::new(),
                encrypted_api_secret: String::new(),
                encrypted_passphrase: String::new(),
                clock_offset_ms: 0,
                last_rtt_ms: Some(18),
                last_health_status: "READY (UTA PAPER)".to_string(),
                credential_access: None,
                last_verify_outcome: None,
                last_verify_error: None,
                fee_source: "paper_custom".to_string(),
                fee_synced_at_ms: None,
                withdraw_permission_warning: false,
                recommended_region: "ap-southeast-1".to_string(),
                server_timezone: "Asia/Singapore".to_string(),
                server_utc_offset: "UTC+8".to_string(),
                detected_edge_pop: String::new(),
                region_detect_source: "topology_auto".to_string(),
                credential_fingerprint: String::new(),
                version: 1,
            },
            ExchangeAccount {
                account_id: "astralx-main".to_string(),
                label: "AstralX Prop Master (Cross)".to_string(),
                exchange: ExchangeId::Astralx,
                enabled: true,
                environment: AccountEnvironment::LocalPaper,
                margin_mode: AccountMarginMode::ClassicSplit,
                vip_tier: "VIP0 (Standard)".to_string(),
                spot_maker_bps: dec!(10.00),
                spot_taker_bps: dec!(10.00),
                perp_maker_bps: dec!(2.00),
                perp_taker_bps: dec!(5.00),
                platform_token_fee_discount: false,
                max_orders_per_sec: 20,
                rest_weight_per_min: 1000,
                api_key_masked: String::new(),
                has_api_key: false,
                has_api_secret: false,
                has_passphrase: false,
            credentials_decryptable: true,
                encrypted_api_key: String::new(),
                encrypted_api_secret: String::new(),
                encrypted_passphrase: String::new(),
                clock_offset_ms: 0,
                last_rtt_ms: Some(14),
                last_health_status: "READY (PAPER)".to_string(),
                credential_access: None,
                last_verify_outcome: None,
                last_verify_error: None,
                fee_source: "paper_custom".to_string(),
                fee_synced_at_ms: None,
                withdraw_permission_warning: false,
                recommended_region: "ap-east-1".to_string(),
                server_timezone: "Asia/Hong_Kong".to_string(),
                server_utc_offset: "UTC+8".to_string(),
                detected_edge_pop: String::new(),
                region_detect_source: "topology_auto".to_string(),
                credential_fingerprint: String::new(),
                version: 1,
            },
            Self::default_hotcoin_account(),
            Self::default_hyperliquid_account(),
        ];

        let mut acc_guard = self.accounts.write();
        let mut lim_guard = self.limiters.write_or_init();
        for acc in defaults {
            lim_guard.insert(
                acc.account_id.clone(),
                AccountRateLimiter::new(acc.max_orders_per_sec),
            );
            acc_guard.insert(acc.account_id.clone(), acc);
        }
    }

    /// 在加载或保存凭证时一次性检测三项密文是否可被当前主密钥解密，避免热路径 `list()`/`get()` 反复执行 AES-GCM 解密。
    fn compute_decryptable(&self, enc_key: &str, enc_sec: &str, enc_pass: &str) -> bool {
        if enc_key.is_empty() && enc_sec.is_empty() && enc_pass.is_empty() {
            return true;
        }
        (enc_key.is_empty() || self.cipher.decrypt(enc_key).is_ok())
            && (enc_sec.is_empty() || self.cipher.decrypt(enc_sec).is_ok())
            && (enc_pass.is_empty() || self.cipher.decrypt(enc_pass).is_ok())
    }

    pub fn list(&self) -> Vec<ExchangeAccount> {
        let mut out: Vec<ExchangeAccount> = self.accounts.read().values().cloned().collect();
        out.sort_by(|a, b| a.account_id.cmp(&b.account_id));
        out
    }

    pub fn get(&self, account_id: &str) -> Option<ExchangeAccount> {
        self.accounts.read().get(account_id).cloned()
    }

    /// 检测账户注册表当前是否使用了显式配置的自定义 `ARB_MASTER_KEY` 主密钥。
    pub fn is_using_custom_master_key(&self) -> bool {
        self.cipher.is_custom_master_key()
    }

    /// 返回指定交易所的主可用账户（优先选取已配置完整 API 凭证且启用的账户，其次为任意已启用账户）。
    pub fn primary_for_exchange(&self, ex: ExchangeId) -> Option<ExchangeAccount> {
        self.mainnet_pool_for_exchange(ex)
            .into_iter()
            .next()
            .or_else(|| {
                let mut all: Vec<ExchangeAccount> = self
                    .accounts
                    .read()
                    .values()
                    .filter(|a| a.exchange == ex && a.enabled)
                    .cloned()
                    .collect();
                all.sort_by(Self::compare_pool_order);
                all.into_iter().find(|a| a.has_api_credentials()).or_else(|| {
                    let mut fallback: Vec<ExchangeAccount> = self
                        .accounts
                        .read()
                        .values()
                        .filter(|a| a.exchange == ex && a.enabled)
                        .cloned()
                        .collect();
                    fallback.sort_by(Self::compare_pool_order);
                    fallback.into_iter().next()
                })
            })
    }

    pub(super) fn compare_pool_order(a: &ExchangeAccount, b: &ExchangeAccount) -> std::cmp::Ordering {
        let rank = |id: &str| -> u8 {
            if id.contains("main") || id.contains("master") {
                0
            } else {
                1
            }
        };
        rank(&a.account_id)
            .cmp(&rank(&b.account_id))
            .then_with(|| a.account_id.cmp(&b.account_id))
    }

    /// 返回指定交易所下可用于实盘抢占的全部启用正式网（Mainnet）、凭证齐全且未触发提币权限警告（零提币密钥红线）的账户池。
    pub fn mainnet_pool_for_exchange(&self, ex: ExchangeId) -> Vec<ExchangeAccount> {
        let mut pool: Vec<ExchangeAccount> = self
            .accounts
            .read()
            .values()
            .filter(|a| {
                a.exchange == ex
                    && a.enabled
                    && !a.withdraw_permission_warning
                    && a.credentials_decryptable
                    && a.environment == AccountEnvironment::Mainnet
                    && a.has_api_credentials()
            })
            .cloned()
            .collect();
        pool.sort_by(Self::compare_pool_order);
        pool
    }

    /// 查询指定账户 ID 的底层物理身份键（用于多子账户与同密钥冲突识别）。
    pub fn physical_identity_for(&self, account_id: &str) -> String {
        self.accounts
            .read()
            .get(account_id)
            .map_or_else(|| format!("acct:{}", account_id), ExchangeAccount::physical_identity_key)
    }

    /// 检测注册表内共享同一底层物理密钥/钱包地址的账户，返回 `account_id -> [共享同一底层密钥的其他 account_id]`。
    pub fn duplicate_credential_peers(&self) -> HashMap<String, Vec<String>> {
        let guard = self.accounts.read();
        let mut by_fp: HashMap<String, Vec<String>> = HashMap::new();
        for acc in guard.values() {
            if !acc.credential_fingerprint.is_empty() {
                by_fp
                    .entry(acc.credential_fingerprint.clone())
                    .or_default()
                    .push(acc.account_id.clone());
            }
        }
        let mut out = HashMap::new();
        for (_, mut ids) in by_fp {
            if ids.len() > 1 {
                ids.sort();
                for id in &ids {
                    let others: Vec<String> =
                        ids.iter().filter(|other| *other != id).cloned().collect();
                    out.insert(id.clone(), others);
                }
            }
        }
        out
    }

    /// 根据入参中的新密钥或 `clear_credentials` 清空指令，结合既有加密记录解析更新后的加密凭证三元组。
    pub(super) fn resolve_encrypted_credentials(
        &self,
        payload: &UpsertAccountPayload,
        existing: Option<&ExchangeAccount>,
    ) -> Result<((String, String), String, String)> {
        let base = if payload.clear_credentials {
            None
        } else {
            existing
        };
        fn clean_override(raw: Option<&str>) -> Option<&str> {
            raw.map(str::trim)
                .filter(|v| !v.is_empty() && !v.contains("****") && !v.contains("••••"))
        }
        let k = match clean_override(payload.raw_api_key.as_deref()) {
            Some(raw_k) => (self.cipher.encrypt(raw_k)?, mask_api_key(raw_k)),
            None => base
                .map(|e| (e.encrypted_api_key.clone(), e.api_key_masked.clone()))
                .unwrap_or_default(),
        };
        let s = match clean_override(payload.raw_api_secret.as_deref()) {
            Some(raw_s) => self.cipher.encrypt(raw_s)?,
            None => base
                .map(|e| e.encrypted_api_secret.clone())
                .unwrap_or_default(),
        };
        let p = match clean_override(payload.raw_passphrase.as_deref()) {
            Some(raw_p) => self.cipher.encrypt(raw_p)?,
            None => base
                .map(|e| e.encrypted_passphrase.clone())
                .unwrap_or_default(),
        };
        Ok((k, s, p))
    }

    /// 校验实盘或官方测试网环境下的最低必需凭证是否齐全（AstralX 仅需单个 API Key，OKX 需含口令）。
    pub(super) fn validate_environment_credentials(
        id: &str,
        payload: &UpsertAccountPayload,
        enc_key: &str,
        enc_sec: &str,
        enc_pass: &str,
    ) -> Result<()> {
        if !matches!(
            payload.environment,
            AccountEnvironment::Mainnet | AccountEnvironment::ExchangeTestnet
        ) {
            return Ok(());
        }
        let creds_ok = match payload.exchange {
            ExchangeId::Astralx => !enc_key.is_empty(),
            ExchangeId::Hyperliquid => !enc_key.is_empty(),
            ExchangeId::Okx => !enc_key.is_empty() && !enc_sec.is_empty() && !enc_pass.is_empty(),
            _ => !enc_key.is_empty() && !enc_sec.is_empty(),
        };
        if !creds_ok {
            let req_fields = match payload.exchange {
                ExchangeId::Astralx => "API Key",
                ExchangeId::Okx => "API Key、API Secret 与 Passphrase 口令",
                ExchangeId::Hyperliquid => {
                    "主钱包地址 0x... (填入 API Key) 与 Agent/主钱包私钥 0x... (填入 API Secret)"
                }
                _ => "API Key 与 API Secret",
            };
            anyhow::bail!(
                "安全保护：将账户 '{}' 设为实盘或测试网前，请先填写 {}（若要清空密钥，请先将运行环境切回「本地模拟盘」）",
                id,
                req_fields
            );
        }
        Ok(())
    }

    /// 新增或更新交易所账户配置（无版本号要求时委托 `upsert_cas(..., None)`）。
    pub fn upsert(&self, payload: UpsertAccountPayload) -> Result<ExchangeAccount> {
        self.upsert_cas(payload, None)
    }

    /// 带乐观锁（CAS）版本号核验的交易所账户新增/更新接口；版本不匹配时返回 `CasVersionConflictError`。
    pub fn upsert_cas(
        &self,
        payload: UpsertAccountPayload,
        expected_version: Option<u64>,
    ) -> Result<ExchangeAccount> {
        let id = payload.account_id.trim().to_lowercase();
        if id.is_empty() {
            anyhow::bail!("account_id cannot be empty");
        }

        let mut guard = self.accounts.write();
        let existing = guard.get(&id).cloned();
        let next_version = match existing.as_ref() {
            Some(prev) => crate::persistence::verify_cas_version(
                "exchange_account",
                &id,
                prev.version.max(1),
                expected_version,
            )?,
            None => {
                if let Some(exp) = expected_version {
                    if exp != 0 {
                        return Err(crate::persistence::CasVersionConflictError {
                            entity: "exchange_account",
                            id: id.clone(),
                            expected: exp,
                            actual: 0,
                        }
                        .into());
                    }
                }
                1
            }
        };
        let ((enc_key, masked), enc_sec, enc_pass) =
            self.resolve_encrypted_credentials(&payload, existing.as_ref())?;
        Self::validate_environment_credentials(&id, &payload, &enc_key, &enc_sec, &enc_pass)?;

        let same_exchange = existing
            .as_ref()
            .is_some_and(|e| e.exchange == payload.exchange);
        let (def_reg, def_tz, def_off) = default_exchange_region_profile(payload.exchange);
        let (rec_reg, srv_tz, srv_off, edge_pop, detect_src) = match existing.as_ref() {
            Some(prev) if same_exchange && !prev.recommended_region.is_empty() => (
                prev.recommended_region.clone(),
                prev.server_timezone.clone(),
                prev.server_utc_offset.clone(),
                prev.detected_edge_pop.clone(),
                prev.region_detect_source.clone(),
            ),
            _ => (
                def_reg.to_string(),
                def_tz.to_string(),
                def_off.to_string(),
                String::new(),
                "topology_auto".to_string(),
            ),
        };

        let raw_k_plain = if enc_key.is_empty() {
            String::new()
        } else {
            self.cipher.decrypt(&enc_key).unwrap_or_default()
        };
        let raw_s_plain = if enc_sec.is_empty() {
            String::new()
        } else {
            self.cipher.decrypt(&enc_sec).unwrap_or_default()
        };
        let hl_master_key_detected = payload.exchange == ExchangeId::Hyperliquid
            && is_hyperliquid_l1_master_private_key(&raw_k_plain, &raw_s_plain);
        if hl_master_key_detected && crate::config::is_live_execution_env() {
            anyhow::bail!(
                "零提币密钥红线：实盘模式严禁存入具备链上提币权的 Hyperliquid L1 主钱包私钥！请改用仅具挂撤单权限的 API Wallet (Agent) 子密钥，或仅填写公开主钱包地址只读监控"
            );
        }

        let fingerprint = if raw_k_plain.is_empty() {
            String::new()
        } else {
            compute_credential_fingerprint(payload.exchange, &raw_k_plain)
        };
        let credentials_unchanged = !payload.clear_credentials
            && existing.as_ref().is_some_and(|prev| {
                prev.exchange == payload.exchange
                    && prev.environment == payload.environment
                    && ((prev.encrypted_api_key == enc_key
                        && prev.encrypted_api_secret == enc_sec
                        && prev.encrypted_passphrase == enc_pass)
                        || (!fingerprint.is_empty()
                            && prev.credential_fingerprint == fingerprint
                            && payload
                                .raw_api_secret
                                .as_deref()
                                .map(str::trim)
                                .unwrap_or("")
                                .is_empty()
                            && payload
                                .raw_passphrase
                                .as_deref()
                                .map(str::trim)
                                .unwrap_or("")
                                .is_empty()))
            });
        let preserved_access = if credentials_unchanged {
            existing.as_ref().and_then(|e| e.credential_access)
        } else {
            None
        };
        let preserved_outcome = if credentials_unchanged {
            existing.as_ref().and_then(|e| e.last_verify_outcome)
        } else {
            None
        };
        let preserved_error = if credentials_unchanged {
            existing.as_ref().and_then(|e| e.last_verify_error.clone())
        } else {
            None
        };
        let preserved_withdraw_warn = hl_master_key_detected
            || (credentials_unchanged
                && existing
                    .as_ref()
                    .is_some_and(|e| e.withdraw_permission_warning));

        let preserve_synced_fees = payload.environment != AccountEnvironment::LocalPaper
            && credentials_unchanged
            && existing
                .as_ref()
                .is_some_and(|e| e.fee_source == "exchange_api");
        let (
            resolved_vip_tier,
            resolved_spot_maker,
            resolved_spot_taker,
            resolved_perp_maker,
            resolved_perp_taker,
            resolved_fee_source,
            resolved_fee_synced_at,
        ) = if preserve_synced_fees {
            let prev = existing.as_ref().expect("checked above");
            (
                prev.vip_tier.clone(),
                prev.spot_maker_bps,
                prev.spot_taker_bps,
                prev.perp_maker_bps,
                prev.perp_taker_bps,
                prev.fee_source.clone(),
                prev.fee_synced_at_ms,
            )
        } else {
            let tier = {
                let trimmed = payload.vip_tier.trim();
                if !trimmed.is_empty() {
                    trimmed.to_string()
                } else if same_exchange {
                    existing
                        .as_ref()
                        .map(|e| e.vip_tier.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| {
                            crate::execution::live::default_venue_fee_profile(payload.exchange)
                                .vip_tier
                                .unwrap_or_else(|| "VIP0".to_string())
                        })
                } else {
                    crate::execution::live::default_venue_fee_profile(payload.exchange)
                        .vip_tier
                        .unwrap_or_else(|| "VIP0".to_string())
                }
            };
            let source = if payload.environment == AccountEnvironment::LocalPaper {
                "paper_custom".to_string()
            } else {
                "venue_default".to_string()
            };
            (
                tier,
                payload.spot_maker_bps,
                payload.spot_taker_bps,
                payload.perp_maker_bps,
                payload.perp_taker_bps,
                source,
                None,
            )
        };
        let updated = ExchangeAccount {
            account_id: id.clone(),
            label: payload.label,
            exchange: payload.exchange,
            enabled: payload.enabled,
            environment: payload.environment,
            margin_mode: payload.margin_mode,
            vip_tier: resolved_vip_tier,
            spot_maker_bps: resolved_spot_maker,
            spot_taker_bps: resolved_spot_taker,
            perp_maker_bps: resolved_perp_maker,
            perp_taker_bps: resolved_perp_taker,
            platform_token_fee_discount: payload.platform_token_fee_discount,
            max_orders_per_sec: payload.max_orders_per_sec.max(1),
            rest_weight_per_min: payload.rest_weight_per_min.max(60),
            api_key_masked: masked,
            has_api_key: !enc_key.is_empty(),
            has_api_secret: !enc_sec.is_empty(),
            has_passphrase: !enc_pass.is_empty(),
            credentials_decryptable: self.compute_decryptable(&enc_key, &enc_sec, &enc_pass),
            encrypted_api_key: enc_key,
            encrypted_api_secret: enc_sec,
            encrypted_passphrase: enc_pass,
            clock_offset_ms: existing.as_ref().map_or(0, |e| e.clock_offset_ms),
            last_rtt_ms: existing.as_ref().and_then(|e| e.last_rtt_ms),
            last_health_status: format!("READY ({:?})", payload.environment),
            credential_access: preserved_access,
            last_verify_outcome: preserved_outcome,
            last_verify_error: preserved_error,
            fee_source: resolved_fee_source,
            fee_synced_at_ms: resolved_fee_synced_at,
            withdraw_permission_warning: preserved_withdraw_warn,
            recommended_region: rec_reg,
            server_timezone: srv_tz,
            server_utc_offset: srv_off,
            detected_edge_pop: edge_pop,
            region_detect_source: detect_src,
            credential_fingerprint: fingerprint,
            version: next_version,
        };

        self.limiters.lock().insert(
            id.clone(),
            AccountRateLimiter::new(updated.max_orders_per_sec),
        );
        guard.insert(id, updated.clone());
        drop(guard);

        self.persist_account(&updated);
        Ok(updated)
    }

    /// 将交易所实时接口返回的费率与 VIP 档位写回账户配置并持久化（仅在 `source == "exchange_api"` 且值有变化时落盘）。
    pub fn apply_detected_fees(
        &self,
        account_id: &str,
        fees: &crate::execution::live::DetectedAccountFeeProfile,
    ) -> bool {
        self.apply_detected_fees_at(account_id, fees, Utc::now().timestamp_millis())
    }

    /// 按显式同步时间戳写回交易所自动拉取的费率与 VIP 档位；`venue_default` 仅记录同步时间与默认来源，不覆盖已确认的实盘费率。
    pub fn apply_detected_fees_at(
        &self,
        account_id: &str,
        fees: &crate::execution::live::DetectedAccountFeeProfile,
        synced_at_ms: i64,
    ) -> bool {
        let updated = {
            let mut guard = self.accounts.write();
            let Some(acc) = guard.get_mut(account_id) else {
                return false;
            };
            acc.fee_synced_at_ms = Some(synced_at_ms);
            if fees.source != "exchange_api" {
                if acc.fee_source.is_empty() {
                    acc.fee_source = "venue_default".to_string();
                }
                return false;
            }
            let mut changed = false;
            if acc.fee_source != "exchange_api" {
                acc.fee_source = "exchange_api".to_string();
                changed = true;
            }
            if let Some(ref tier) = fees.vip_tier {
                if !tier.trim().is_empty() && acc.vip_tier != *tier {
                    acc.vip_tier = tier.clone();
                    changed = true;
                }
            }
            if let Some(v) = fees.spot_maker_bps {
                if acc.spot_maker_bps != v {
                    acc.spot_maker_bps = v;
                    changed = true;
                }
            }
            if let Some(v) = fees.spot_taker_bps {
                if acc.spot_taker_bps != v {
                    acc.spot_taker_bps = v;
                    changed = true;
                }
            }
            if let Some(v) = fees.perp_maker_bps {
                if acc.perp_maker_bps != v {
                    acc.perp_maker_bps = v;
                    changed = true;
                }
            }
            if let Some(v) = fees.perp_taker_bps {
                if acc.perp_taker_bps != v {
                    acc.perp_taker_bps = v;
                    changed = true;
                }
            }
            if changed {
                acc.version = acc.version.max(1).saturating_add(1);
                Some(acc.clone())
            } else {
                None
            }
        };
        if let Some(acc) = updated {
            self.persist_account(&acc);
            true
        } else {
            false
        }
    }

    /// 将已保存完整凭证但仍标记为 `LocalPaper` 的历史账户批量归正为 `Mainnet` 并持久化，返回变更的账户 ID 列表。
    pub fn promote_credentialed_paper_accounts(&self) -> Vec<String> {
        let updated_accounts: Vec<ExchangeAccount> = {
            let mut guard = self.accounts.write();
            let mut promoted = Vec::new();
            for acc in guard.values_mut() {
                if acc.environment == AccountEnvironment::LocalPaper && acc.has_api_credentials() {
                    acc.environment = AccountEnvironment::Mainnet;
                    acc.last_health_status = "READY (Mainnet)".to_string();
                    acc.credential_access = None;
                    acc.version = acc.version.max(1).saturating_add(1);
                    promoted.push(acc.clone());
                }
            }
            promoted
        };
        let mut promoted_ids = Vec::with_capacity(updated_accounts.len());
        for acc in &updated_accounts {
            self.persist_account(acc);
            promoted_ids.push(acc.account_id.clone());
        }
        promoted_ids.sort();
        promoted_ids
    }

    pub fn delete(&self, account_id: &str) -> bool {
        self.limiters.lock().remove(account_id);
        let removed = self.accounts.write().remove(account_id).is_some();
        if removed {
            if let Some(ref store) = self.db {
                let _ = store.delete_account(account_id);
            }
        }
        removed
    }

    pub fn acquire_order_quota(&self, account_id: &str, is_emergency_unwind: bool) -> bool {
        let mut guard = self.limiters.lock();
        if let Some(lim) = guard.get_mut(account_id) {
            lim.try_acquire(is_emergency_unwind)
        } else {
            true
        }
    }

    /// 读取指定账户的密钥、签名私钥和口令。
    pub fn decrypt_credentials(&self, account_id: &str) -> Result<(String, String, String)> {
        let acc = self
            .get(account_id)
            .ok_or_else(|| anyhow::anyhow!("Account '{}' not found", account_id))?;
        self.decrypt_account_snapshot(&acc)
    }

    /// 从同一份账户快照解密三项凭证，避免异步检测期间切换到其他密钥。
    pub(crate) fn decrypt_account_snapshot(
        &self,
        acc: &ExchangeAccount,
    ) -> Result<(String, String, String)> {
        Ok((
            self.cipher.decrypt(&acc.encrypted_api_key)?,
            self.cipher.decrypt(&acc.encrypted_api_secret)?,
            self.cipher.decrypt(&acc.encrypted_passphrase)?,
        ))
    }
}
