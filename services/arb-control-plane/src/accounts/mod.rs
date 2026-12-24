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
    /// 现货费率权威来源分级（接口精准 / 成交回执校准 / VIP0 保守基线 / 本地模拟）。
    #[serde(default)]
    pub spot_fee_origin: arb_types::FeeRateOrigin,
    /// 永续费率权威来源分级（接口精准 / 成交回执校准 / VIP0 保守基线 / 本地模拟）。
    #[serde(default)]
    pub perp_fee_origin: arb_types::FeeRateOrigin,
    /// 币对级精准费率覆盖或成交回执校准列表（仅存储异于基准或由成交回执回收校准的币对）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub symbol_fee_overrides: Vec<arb_types::SymbolFeeOverride>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    credential_access: Option<CredentialAccess>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_verify_outcome: Option<crate::execution::live::CredentialVerifyOutcome>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    spot_fee_origin: Option<arb_types::FeeRateOrigin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    perp_fee_origin: Option<arb_types::FeeRateOrigin>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    symbol_fee_overrides: Vec<arb_types::SymbolFeeOverride>,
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
            credential_access: a.credential_access,
            last_verify_outcome: a.last_verify_outcome,
            recommended_region: a.recommended_region.clone(),
            server_timezone: a.server_timezone.clone(),
            server_utc_offset: a.server_utc_offset.clone(),
            detected_edge_pop: a.detected_edge_pop.clone(),
            region_detect_source: a.region_detect_source.clone(),
            fee_source: a.fee_source.clone(),
            fee_synced_at_ms: a.fee_synced_at_ms,
            spot_fee_origin: Some(a.spot_fee_origin),
            perp_fee_origin: Some(a.perp_fee_origin),
            symbol_fee_overrides: a.symbol_fee_overrides.clone(),
            version: a.version.max(1),
        }
    }
}

impl From<PersistedExchangeAccount> for ExchangeAccount {
    fn from(a: PersistedExchangeAccount) -> Self {
        // 六所 Mainnet 零提币准入 Default-Closed：未明确完成 Verified 零提币核验的正式网账户一律恢复为闭合阻断态
        let default_closed_warn = a.withdraw_permission_warning
            || (a.environment == AccountEnvironment::Mainnet
                && a.last_verify_outcome
                    != Some(crate::execution::live::CredentialVerifyOutcome::Verified));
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
            credential_access: a.credential_access,
            last_verify_outcome: a.last_verify_outcome,
            last_verify_error: None,
            fee_source: if !a.fee_source.is_empty() {
                a.fee_source.clone()
            } else if a.environment == AccountEnvironment::LocalPaper {
                "paper_custom".to_string()
            } else {
                "venue_default".to_string()
            },
            fee_synced_at_ms: a.fee_synced_at_ms,
            spot_fee_origin: a.spot_fee_origin.unwrap_or_else(|| {
                infer_legacy_fee_origin(
                    a.exchange,
                    a.environment,
                    &a.fee_source,
                    crate::types::InstrumentType::Spot,
                )
            }),
            perp_fee_origin: a.perp_fee_origin.unwrap_or_else(|| {
                infer_legacy_fee_origin(
                    a.exchange,
                    a.environment,
                    &a.fee_source,
                    crate::types::InstrumentType::Perp,
                )
            }),
            symbol_fee_overrides: a.symbol_fee_overrides,
            encrypted_api_key: a.encrypted_api_key,
            encrypted_api_secret: a.encrypted_api_secret,
            encrypted_passphrase: a.encrypted_passphrase,
            clock_offset_ms: a.clock_offset_ms,
            last_rtt_ms: a.last_rtt_ms,
            last_health_status: a.last_health_status,
            withdraw_permission_warning: default_closed_warn,
            recommended_region: a.recommended_region,
            server_timezone: a.server_timezone,
            server_utc_offset: a.server_utc_offset,
            detected_edge_pop: a.detected_edge_pop,
            region_detect_source: a.region_detect_source,
            credential_fingerprint: String::new(),
            version: a.version.max(1),
        };
        acc.normalize_non_api_vip0_baselines();
        acc.ensure_region_populated();
        acc
    }
}

fn infer_legacy_fee_origin(
    exchange: ExchangeId,
    env: AccountEnvironment,
    fee_source: &str,
    instrument: crate::types::InstrumentType,
) -> arb_types::FeeRateOrigin {
    if env == AccountEnvironment::LocalPaper {
        return arb_types::FeeRateOrigin::PaperCustom;
    }
    if fee_source == "exchange_api" {
        if exchange == ExchangeId::Astralx && instrument == crate::types::InstrumentType::Perp {
            return arb_types::FeeRateOrigin::Vip0Baseline;
        }
        if exchange == ExchangeId::Hotcoin {
            return arb_types::FeeRateOrigin::Vip0Baseline;
        }
        return arb_types::FeeRateOrigin::ExchangeApi;
    }
    arb_types::FeeRateOrigin::Vip0Baseline
}

impl ExchangeAccount {
    /// 对未开放事前费率接口的市场，将存量遗留的低估/过期默认值归正为权威公开 VIP0 保守基线。
    pub(super) fn normalize_non_api_vip0_baselines(&mut self) {
        if self.environment == AccountEnvironment::LocalPaper {
            return;
        }
        let defaults = crate::execution::live::default_venue_fee_profile(self.exchange);
        if self.exchange == ExchangeId::Hotcoin {
            if self.spot_fee_origin != arb_types::FeeRateOrigin::FillHarvested {
                self.spot_fee_origin = arb_types::FeeRateOrigin::Vip0Baseline;
            }
            if self.perp_fee_origin != arb_types::FeeRateOrigin::FillHarvested {
                self.perp_fee_origin = arb_types::FeeRateOrigin::Vip0Baseline;
            }
            self.spot_maker_bps = defaults.spot_maker_bps.unwrap_or(dec!(20.0));
            self.spot_taker_bps = defaults.spot_taker_bps.unwrap_or(dec!(20.0));
            self.perp_maker_bps = defaults.perp_maker_bps.unwrap_or(dec!(2.0));
            self.perp_taker_bps = defaults.perp_taker_bps.unwrap_or(dec!(6.0));
            self.fee_source = "venue_default".to_string();
        } else if self.exchange == ExchangeId::Astralx {
            if self.perp_fee_origin != arb_types::FeeRateOrigin::FillHarvested {
                self.perp_fee_origin = arb_types::FeeRateOrigin::Vip0Baseline;
            }
            self.perp_maker_bps = defaults.perp_maker_bps.unwrap_or(dec!(2.0));
            self.perp_taker_bps = defaults.perp_taker_bps.unwrap_or(dec!(5.0));
        }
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

    /// 判断正式网（`Mainnet`）账户是否已明确通过在线零提币权限核验（Default-Closed）：
    /// 唯有 `last_verify_outcome == Some(Verified) && !withdraw_permission_warning` 才放行装入金库或下发 `arb-worker`。
    pub fn is_mainnet_zero_withdrawal_verified(&self) -> bool {
        self.environment == AccountEnvironment::Mainnet
            && self.last_verify_outcome
                == Some(crate::execution::live::CredentialVerifyOutcome::Verified)
            && !self.withdraw_permission_warning
    }

    /// 判断账户是否通过实盘金库装载与执行节点密钥下发的零提币闭合门禁：
    /// - `Mainnet` 严格要求 `is_mainnet_zero_withdrawal_verified()`（`AuthRejected` / `TransportUnreachable` / 未探测一律闭合阻断）；
    /// - `ExchangeTestnet` / `LocalPaper` 要求 `!withdraw_permission_warning`。
    pub fn is_zero_withdrawal_admitted_for_execution(&self) -> bool {
        match self.environment {
            AccountEnvironment::Mainnet => self.is_mainnet_zero_withdrawal_verified(),
            AccountEnvironment::ExchangeTestnet | AccountEnvironment::LocalPaper => {
                !self.withdraw_permission_warning
            }
        }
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
                                if acc.exchange == ExchangeId::Hyperliquid
                                    && !acc.encrypted_api_secret.is_empty()
                                {
                                    if let Ok(raw_s) =
                                        self.cipher.decrypt(&acc.encrypted_api_secret)
                                    {
                                        if arb_types::is_hyperliquid_l1_master_private_key(
                                            &raw_k, &raw_s,
                                        ) {
                                            tracing::error!(
                                                account_id = %acc.account_id,
                                                "Quarantined persisted Hyperliquid account holding L1 master private key (TreasuryVaultMaster domain isolation)"
                                            );
                                            acc.enabled = false;
                                            acc.withdraw_permission_warning = true;
                                        }
                                    }
                                }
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
        if self.persist_account(&default_hl).is_ok() {
            self.accounts
                .write()
                .insert(default_hl.account_id.clone(), default_hl);
        }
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
            spot_fee_origin: arb_types::FeeRateOrigin::PaperCustom,
            perp_fee_origin: arb_types::FeeRateOrigin::PaperCustom,
            symbol_fee_overrides: Vec::new(),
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
        if self.persist_account(&default_hotcoin).is_ok() {
            self.accounts
                .write()
                .insert(default_hotcoin.account_id.clone(), default_hotcoin);
        }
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
            spot_maker_bps: dec!(20.00),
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
            spot_fee_origin: arb_types::FeeRateOrigin::PaperCustom,
            perp_fee_origin: arb_types::FeeRateOrigin::PaperCustom,
            symbol_fee_overrides: Vec::new(),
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

    /// Write-Through 持久化单个账户；若检测到数据库 CAS 版本冲突，立即从权威持久层重读对齐本地内存账户缓存并返回错误。
    pub(super) fn persist_account(&self, acc: &ExchangeAccount) -> Result<()> {
        if let Some(ref store) = self.db {
            let dto = PersistedExchangeAccount::from(acc);
            let json_str = serde_json::to_string(&dto)?;
            if let Err(err) = store.upsert_account_json(
                &acc.account_id,
                acc.exchange.as_str(),
                Utc::now().timestamp_millis(),
                &json_str,
            ) {
                if err
                    .downcast_ref::<crate::persistence::CasVersionConflictError>()
                    .is_some()
                {
                    self.resync_single_account_from_db(&acc.account_id);
                }
                return Err(err);
            }
        }
        Ok(())
    }

    fn resync_single_account_from_db(&self, account_id: &str) {
        let Some(ref store) = self.db else {
            return;
        };
        let Ok(rows) = store.load_accounts_json() else {
            return;
        };
        for raw in rows {
            if let Ok(persisted) = serde_json::from_str::<PersistedExchangeAccount>(&raw) {
                if persisted.account_id == account_id {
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
                    self.accounts.write().insert(account_id.to_string(), acc);
                    return;
                }
            }
        }
        self.accounts.write().remove(account_id);
    }

    pub fn flush_all_to_db(&self) {
        let snapshot: Vec<ExchangeAccount> = self.accounts.read().values().cloned().collect();
        for acc in &snapshot {
            let _ = self.persist_account(acc);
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
                spot_fee_origin: arb_types::FeeRateOrigin::PaperCustom,
                perp_fee_origin: arb_types::FeeRateOrigin::PaperCustom,
                symbol_fee_overrides: Vec::new(),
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
                spot_fee_origin: arb_types::FeeRateOrigin::PaperCustom,
                perp_fee_origin: arb_types::FeeRateOrigin::PaperCustom,
                symbol_fee_overrides: Vec::new(),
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
                spot_fee_origin: arb_types::FeeRateOrigin::PaperCustom,
                perp_fee_origin: arb_types::FeeRateOrigin::PaperCustom,
                symbol_fee_overrides: Vec::new(),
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
                spot_fee_origin: arb_types::FeeRateOrigin::PaperCustom,
                perp_fee_origin: arb_types::FeeRateOrigin::PaperCustom,
                symbol_fee_overrides: Vec::new(),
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

    /// 返回指定交易所的主可用账户：
    /// 严格遵守 `Mainnet` 零提币 Default-Closed 门禁（含 `.or_else` 回退分支！未通过 `Verified && !withdraw_permission_warning` 的 `Mainnet` 账户绝不可回退混入）。
    pub fn primary_for_exchange(&self, ex: ExchangeId) -> Option<ExchangeAccount> {
        self.mainnet_pool_for_exchange(ex)
            .into_iter()
            .next()
            .or_else(|| {
                let mut all: Vec<ExchangeAccount> = self
                    .accounts
                    .read()
                    .values()
                    .filter(|a| {
                        a.exchange == ex
                            && a.enabled
                            && a.is_zero_withdrawal_admitted_for_execution()
                    })
                    .cloned()
                    .collect();
                all.sort_by(Self::compare_pool_order);
                all.into_iter()
                    .find(|a| a.has_api_credentials() && a.credentials_decryptable)
                    .or_else(|| {
                        let mut fallback: Vec<ExchangeAccount> = self
                            .accounts
                            .read()
                            .values()
                            .filter(|a| {
                                a.exchange == ex
                                    && a.enabled
                                    && a.is_zero_withdrawal_admitted_for_execution()
                            })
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

    /// 返回指定交易所下可用于实盘抢占的全部启用正式网（Mainnet）、凭证齐全且已通过在线零提币核验（`Verified && !withdraw_permission_warning`）的账户池。
    pub fn mainnet_pool_for_exchange(&self, ex: ExchangeId) -> Vec<ExchangeAccount> {
        let mut pool: Vec<ExchangeAccount> = self
            .accounts
            .read()
            .values()
            .filter(|a| {
                a.exchange == ex
                    && a.enabled
                    && a.is_mainnet_zero_withdrawal_verified()
                    && a.credentials_decryptable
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
            ExchangeId::Hyperliquid => !enc_key.is_empty() && !enc_sec.is_empty(),
            ExchangeId::Okx => !enc_key.is_empty() && !enc_sec.is_empty() && !enc_pass.is_empty(),
            _ => !enc_key.is_empty() && !enc_sec.is_empty(),
        };
        if !creds_ok {
            let req_fields = match payload.exchange {
                ExchangeId::Astralx => "API Key",
                ExchangeId::Okx => "API Key、API Secret 与 Passphrase 口令",
                ExchangeId::Hyperliquid => {
                    "主钱包地址 0x... (填入 API Key) 与零提币 API Wallet Agent 私钥 0x... (填入 API Secret)"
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
        if id.len() < 3 {
            anyhow::bail!(
                "account_id must be at least 3 characters for Desk scrubbing safety (got '{}')",
                id
            );
        }

        let guard = self.accounts.write();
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
            && arb_types::is_hyperliquid_l1_master_private_key(&raw_k_plain, &raw_s_plain);
        if hl_master_key_detected {
            anyhow::bail!(
                "零提币密钥域隔离红线（Zero-Withdrawal-Key / TreasuryVaultMaster）：交易账户注册表 AccountRegistry 严禁存入或激活具备链上提币权的 Hyperliquid L1 主钱包私钥！交易执行账户只允许使用零提币 API Wallet (Agent) 子密钥；HLP 金库申赎仅限独立隔离的 TreasuryVaultMaster 槽位"
            );
        }
        if payload.exchange == ExchangeId::Hyperliquid
            && matches!(
                payload.environment,
                AccountEnvironment::Mainnet | AccountEnvironment::ExchangeTestnet
            )
        {
            let Some(master_addr) = arb_types::normalize_evm_address_hex(&raw_k_plain) else {
                anyhow::bail!(
                    "Fail-Closed: Hyperliquid 交易账户 '{}' 的 API Key 必须填写合法的 20 字节 0x 主钱包地址",
                    id
                );
            };
            let Some(agent_addr) = arb_types::derive_evm_address_from_private_key_hex(&raw_s_plain)
            else {
                anyhow::bail!(
                    "Fail-Closed: Hyperliquid 交易账户 '{}' 的 API Secret 必须填写合法的 32 字节（64 位十六进制）零提币 Agent 私钥",
                    id
                );
            };
            if agent_addr == master_addr {
                anyhow::bail!(
                    "Fail-Closed: Hyperliquid 交易账户 '{}' 严禁使用与主钱包地址相同的 L1 主私钥",
                    id
                );
            }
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
        // 六所 Mainnet 零提币准入 Default-Closed：新录入或轮换密钥的正式网账户默认置于未核验闭合态（withdraw_permission_warning = true, last_verify_outcome = None）
        let preserved_withdraw_warn = hl_master_key_detected
            || if payload.environment == AccountEnvironment::Mainnet {
                if credentials_unchanged {
                    existing.as_ref().is_none_or(|e| {
                        e.withdraw_permission_warning
                            || e.last_verify_outcome
                                != Some(crate::execution::live::CredentialVerifyOutcome::Verified)
                    })
                } else {
                    true
                }
            } else {
                credentials_unchanged
                    && existing
                        .as_ref()
                        .is_some_and(|e| e.withdraw_permission_warning)
            };

        let preserve_synced_fees = payload.environment != AccountEnvironment::LocalPaper
            && credentials_unchanged
            && existing.as_ref().is_some_and(|e| {
                e.fee_source == "exchange_api" || !e.symbol_fee_overrides.is_empty()
            });
        let (
            resolved_vip_tier,
            resolved_spot_maker,
            resolved_spot_taker,
            resolved_perp_maker,
            resolved_perp_taker,
            resolved_fee_source,
            resolved_fee_synced_at,
            resolved_spot_origin,
            resolved_perp_origin,
            resolved_symbol_overrides,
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
                prev.spot_fee_origin,
                prev.perp_fee_origin,
                prev.symbol_fee_overrides.clone(),
            )
        } else {
            let venue_defaults = crate::execution::live::default_venue_fee_profile(payload.exchange);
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
                            venue_defaults
                                .vip_tier
                                .clone()
                                .unwrap_or_else(|| "VIP0".to_string())
                        })
                } else {
                    venue_defaults
                        .vip_tier
                        .clone()
                        .unwrap_or_else(|| "VIP0".to_string())
                }
            };
            let (source, spot_orig, perp_orig) =
                if payload.environment == AccountEnvironment::LocalPaper {
                    (
                        "paper_custom".to_string(),
                        arb_types::FeeRateOrigin::PaperCustom,
                        arb_types::FeeRateOrigin::PaperCustom,
                    )
                } else {
                    (
                        "venue_default".to_string(),
                        arb_types::FeeRateOrigin::Vip0Baseline,
                        arb_types::FeeRateOrigin::Vip0Baseline,
                    )
                };
            (
                tier,
                payload.spot_maker_bps,
                payload.spot_taker_bps,
                payload.perp_maker_bps,
                payload.perp_taker_bps,
                source,
                None,
                spot_orig,
                perp_orig,
                Vec::new(),
            )
        };
        let mut updated = ExchangeAccount {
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
            spot_fee_origin: resolved_spot_origin,
            perp_fee_origin: resolved_perp_origin,
            symbol_fee_overrides: resolved_symbol_overrides,
            withdraw_permission_warning: preserved_withdraw_warn,
            recommended_region: rec_reg,
            server_timezone: srv_tz,
            server_utc_offset: srv_off,
            detected_edge_pop: edge_pop,
            region_detect_source: detect_src,
            credential_fingerprint: fingerprint,
            version: next_version,
        };
        updated.normalize_non_api_vip0_baselines();
        drop(guard);

        // Write-Through 强一致落库：唯有持久层 CAS 校验与事务提交成功后，才更新进程内存账户表与限流器
        self.persist_account(&updated)?;
        self.limiters.lock().insert(
            id.clone(),
            AccountRateLimiter::new(updated.max_orders_per_sec),
        );
        self.accounts.write().insert(id, updated.clone());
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

    /// 按显式同步时间戳写回交易所自动拉取的账户基准费率、平台币折扣与币对级精准覆盖；
    /// 无事前费率接口的市场强制维持公开 VIP0 保守基线，并保留已回收的 `FillHarvested` 币对校准项。
    pub fn apply_detected_fees_at(
        &self,
        account_id: &str,
        fees: &crate::execution::live::DetectedAccountFeeProfile,
        synced_at_ms: i64,
    ) -> bool {
        use arb_types::FeeRateOrigin;
        use crate::types::InstrumentType;

        for attempt in 0..2 {
            let candidate = {
                let guard = self.accounts.read();
                let Some(prev) = guard.get(account_id) else {
                    return false;
                };
                if prev.environment == AccountEnvironment::LocalPaper {
                    return false;
                }
                let mut acc = prev.clone();
                acc.fee_synced_at_ms = Some(synced_at_ms);
                let mut changed = false;
                let defaults = crate::execution::live::default_venue_fee_profile(acc.exchange);

                let spot_is_api = fees.spot_fee_origin == FeeRateOrigin::ExchangeApi
                    || (fees.source == "exchange_api"
                        && acc.exchange != ExchangeId::Hotcoin
                        && fees.spot_maker_bps.is_some());
                let perp_is_api = fees.perp_fee_origin == FeeRateOrigin::ExchangeApi
                    || (fees.source == "exchange_api"
                        && !matches!(acc.exchange, ExchangeId::Hotcoin | ExchangeId::Astralx)
                        && fees.perp_maker_bps.is_some());

                if spot_is_api {
                    if acc.spot_fee_origin != FeeRateOrigin::ExchangeApi {
                        acc.spot_fee_origin = FeeRateOrigin::ExchangeApi;
                        changed = true;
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
                } else if acc.spot_fee_origin != FeeRateOrigin::FillHarvested {
                    if acc.spot_fee_origin != FeeRateOrigin::Vip0Baseline {
                        acc.spot_fee_origin = FeeRateOrigin::Vip0Baseline;
                        changed = true;
                    }
                    if let Some(v) = defaults.spot_maker_bps {
                        if acc.spot_maker_bps != v {
                            acc.spot_maker_bps = v;
                            changed = true;
                        }
                    }
                    if let Some(v) = defaults.spot_taker_bps {
                        if acc.spot_taker_bps != v {
                            acc.spot_taker_bps = v;
                            changed = true;
                        }
                    }
            }

            if perp_is_api {
                if acc.perp_fee_origin != FeeRateOrigin::ExchangeApi {
                    acc.perp_fee_origin = FeeRateOrigin::ExchangeApi;
                    changed = true;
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
            } else if acc.perp_fee_origin != FeeRateOrigin::FillHarvested {
                if acc.perp_fee_origin != FeeRateOrigin::Vip0Baseline {
                    acc.perp_fee_origin = FeeRateOrigin::Vip0Baseline;
                    changed = true;
                }
                if let Some(v) = defaults.perp_maker_bps {
                    if acc.perp_maker_bps != v {
                        acc.perp_maker_bps = v;
                        changed = true;
                    }
                }
                if let Some(v) = defaults.perp_taker_bps {
                    if acc.perp_taker_bps != v {
                        acc.perp_taker_bps = v;
                        changed = true;
                    }
                }
            }

            let target_source = if spot_is_api || perp_is_api {
                "exchange_api"
            } else {
                "venue_default"
            };
            if acc.fee_source != target_source {
                acc.fee_source = target_source.to_string();
                changed = true;
            }
            if let Some(ref tier) = fees.vip_tier {
                if !tier.trim().is_empty() && acc.vip_tier != *tier && (spot_is_api || perp_is_api) {
                    acc.vip_tier = tier.clone();
                    changed = true;
                }
            }
            if let Some(discount_flag) = fees.platform_token_fee_discount {
                if acc.platform_token_fee_discount != discount_flag {
                    acc.platform_token_fee_discount = discount_flag;
                    changed = true;
                }
            }

            if spot_is_api || perp_is_api {
                let mut merged = Vec::with_capacity(
                    acc.symbol_fee_overrides.len() + fees.symbol_overrides.len(),
                );
                for existing in &acc.symbol_fee_overrides {
                    let covered_by_api = match existing.instrument {
                        InstrumentType::Spot => spot_is_api,
                        InstrumentType::Perp => perp_is_api,
                    };
                    let keep_harvested = existing.origin == FeeRateOrigin::FillHarvested
                        && (!covered_by_api || existing.updated_at_ms > synced_at_ms);
                    if keep_harvested || !covered_by_api {
                        merged.push(existing.clone());
                    }
                }
                for incoming in &fees.symbol_overrides {
                    if let Some(pos) = merged.iter().position(|e| {
                        e.instrument == incoming.instrument
                            && e.symbol.eq_ignore_ascii_case(&incoming.symbol)
                    }) {
                        if merged[pos].origin != FeeRateOrigin::FillHarvested
                            || merged[pos].updated_at_ms <= synced_at_ms
                        {
                            merged[pos] = incoming.clone();
                        }
                    } else {
                        merged.push(incoming.clone());
                    }
                }
                merged.sort_by(|a, b| {
                    a.symbol
                        .cmp(&b.symbol)
                        .then_with(|| a.instrument.as_str().cmp(b.instrument.as_str()))
                });
                if acc.symbol_fee_overrides != merged {
                    acc.symbol_fee_overrides = merged;
                    changed = true;
                }
            }

            if changed {
                acc.version = prev.version.max(1).saturating_add(1);
                Some(acc)
            } else {
                None
            }
        };
            if let Some(acc) = candidate {
                if let Err(err) = self.persist_account(&acc) {
                    if attempt == 0
                        && err
                            .downcast_ref::<crate::persistence::CasVersionConflictError>()
                            .is_some()
                    {
                        tracing::warn!(
                            account_id = %acc.account_id,
                            "CAS version conflict in apply_detected_fees_at after DB resync; retrying once"
                        );
                        continue;
                    }
                    tracing::error!(
                        account_id = %acc.account_id,
                        error = %err,
                        "Write-Through persist_account failed in apply_detected_fees_at; keeping memory untouched"
                    );
                    return false;
                }
                self.accounts
                    .write()
                    .insert(acc.account_id.clone(), acc);
                return true;
            } else {
                if let Some(slot) = self.accounts.write().get_mut(account_id) {
                    slot.fee_synced_at_ms = Some(synced_at_ms);
                }
                return false;
            }
        }
        false
    }

    /// 根据真实成交回执反推的实际手续费率（bps）校准对应账户的 `(symbol, instrument, maker/taker)`；
    /// 严格遵循「构造候选新版本 -> 持久层 CAS 提交成功 -> 更新内存 RwLock」。
    pub fn harvest_symbol_fee_observation(
        &self,
        account_id: &str,
        symbol: &str,
        instrument: crate::types::InstrumentType,
        is_maker: bool,
        realized_fee_bps: Decimal,
        observed_at_ms: i64,
    ) -> bool {
        use arb_types::{FeeRateOrigin, SymbolFeeOverride};
        use crate::types::InstrumentType;

        if realized_fee_bps < dec!(-5.0) || realized_fee_bps > dec!(100.0) {
            return false;
        }
        let norm_symbol = symbol.trim().to_ascii_uppercase();
        if norm_symbol.is_empty() {
            return false;
        }
        let rounded_bps = realized_fee_bps.round_dp(2).normalize();
        for attempt in 0..2 {
            let candidate = {
                let guard = self.accounts.read();
                let Some(prev) = guard.get(account_id) else {
                    return false;
                };
                if prev.environment == AccountEnvironment::LocalPaper {
                    return false;
                }
                let mut acc = prev.clone();
                let (base_maker, base_taker, market_origin) = match instrument {
                    InstrumentType::Spot => (acc.spot_maker_bps, acc.spot_taker_bps, acc.spot_fee_origin),
                    InstrumentType::Perp => (acc.perp_maker_bps, acc.perp_taker_bps, acc.perp_fee_origin),
                };
                let market_has_api = market_origin == FeeRateOrigin::ExchangeApi
                    && acc.exchange != ExchangeId::Hotcoin
                    && !(acc.exchange == ExchangeId::Astralx && instrument == InstrumentType::Perp);
                if market_has_api && observed_at_ms <= acc.fee_synced_at_ms.unwrap_or(0) {
                    return false;
                }

                let changed;
                if let Some(existing) = acc.symbol_fee_overrides.iter_mut().find(|o| {
                    o.instrument == instrument && o.symbol.eq_ignore_ascii_case(&norm_symbol)
                }) {
                    let current_role_bps = if is_maker {
                        existing.maker_bps
                    } else {
                        existing.taker_bps
                    };
                    if (current_role_bps - rounded_bps).abs() < dec!(0.05) {
                        return false;
                    }
                    if is_maker {
                        existing.maker_bps = rounded_bps;
                    } else {
                        existing.taker_bps = rounded_bps;
                    }
                    existing.origin = FeeRateOrigin::FillHarvested;
                    existing.updated_at_ms = observed_at_ms;
                    changed = true;
                } else {
                    let baseline_role_bps = if is_maker { base_maker } else { base_taker };
                    if (baseline_role_bps - rounded_bps).abs() < dec!(0.05) {
                        return false;
                    }
                    acc.symbol_fee_overrides.push(SymbolFeeOverride {
                        symbol: norm_symbol.clone(),
                        instrument,
                        maker_bps: if is_maker { rounded_bps } else { base_maker },
                        taker_bps: if is_maker { base_taker } else { rounded_bps },
                        origin: FeeRateOrigin::FillHarvested,
                        updated_at_ms: observed_at_ms,
                    });
                    acc.symbol_fee_overrides.sort_by(|a, b| {
                        a.symbol
                            .cmp(&b.symbol)
                            .then_with(|| a.instrument.as_str().cmp(b.instrument.as_str()))
                    });
                    changed = true;
                }
                if changed {
                    if !market_has_api {
                        match instrument {
                            InstrumentType::Spot => acc.spot_fee_origin = FeeRateOrigin::FillHarvested,
                            InstrumentType::Perp => acc.perp_fee_origin = FeeRateOrigin::FillHarvested,
                        }
                    }
                    acc.version = prev.version.max(1).saturating_add(1);
                    Some(acc)
                } else {
                    None
                }
            };
            if let Some(acc) = candidate {
                if let Err(err) = self.persist_account(&acc) {
                    if attempt == 0
                        && err
                            .downcast_ref::<crate::persistence::CasVersionConflictError>()
                            .is_some()
                    {
                        tracing::warn!(
                            account_id = %acc.account_id,
                            "CAS version conflict in harvest_symbol_fee_observation after DB resync; retrying once"
                        );
                        continue;
                    }
                    tracing::error!(
                        account_id = %acc.account_id,
                        error = %err,
                        "Write-Through persist_account failed in harvest_symbol_fee_observation; keeping memory untouched"
                    );
                    return false;
                }
                self.accounts
                    .write()
                    .insert(acc.account_id.clone(), acc);
                return true;
            } else {
                return false;
            }
        }
        false
    }

    /// 将已保存完整凭证但仍标记为 `LocalPaper` 的历史账户批量归正为 `Mainnet`（默认置于零提币未核验闭合态）并 Write-Through 持久化。
    pub fn promote_credentialed_paper_accounts(&self) -> Vec<String> {
        let candidates: Vec<ExchangeAccount> = {
            let guard = self.accounts.read();
            let mut promoted = Vec::new();
            for prev in guard.values() {
                if prev.environment == AccountEnvironment::LocalPaper && prev.has_api_credentials() {
                    let mut acc = prev.clone();
                    acc.environment = AccountEnvironment::Mainnet;
                    acc.last_health_status = "READY (Mainnet)".to_string();
                    acc.credential_access = None;
                    acc.last_verify_outcome = None;
                    acc.withdraw_permission_warning = true;
                    acc.version = prev.version.max(1).saturating_add(1);
                    promoted.push(acc);
                }
            }
            promoted
        };
        let mut promoted_ids = Vec::with_capacity(candidates.len());
        for acc in candidates {
            match self.persist_account(&acc) {
                Ok(()) => {
                    promoted_ids.push(acc.account_id.clone());
                    self.accounts.write().insert(acc.account_id.clone(), acc);
                }
                Err(err) => {
                    tracing::error!(
                        account_id = %acc.account_id,
                        error = %err,
                        "Write-Through persist_account failed in promote_credentialed_paper_accounts; keeping memory untouched"
                    );
                }
            }
        }
        promoted_ids.sort();
        promoted_ids
    }

    pub fn delete(&self, account_id: &str) -> bool {
        if let Some(ref store) = self.db {
            if store.delete_account(account_id).is_err() {
                return false;
            }
        }
        self.limiters.lock().remove(account_id);
        self.accounts.write().remove(account_id).is_some()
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
