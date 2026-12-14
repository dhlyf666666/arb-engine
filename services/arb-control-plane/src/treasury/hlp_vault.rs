use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use chrono::Utc;
use parking_lot::RwLock;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::accounts::{AccountEnvironment, AccountRegistry};
use crate::execution::hyperliquid_signer::normalize_eth_address;
use crate::execution::portfolio::AccountPortfolio;
use crate::types::ExchangeId;

/// Hyperliquid 官方做市金库（HLP）主网地址。
pub const HLP_OFFICIAL_VAULT_ADDRESS: &str = "0xdfc24b077bc1425ad1dea75bcb6f8158e10df303";
/// Hyperliquid 官方 HLP 金库强制赎回锁定期（96 小时 = 4 天）。
pub const HLP_LOCKUP_HOURS: u32 = 96;
/// Hyperliquid 官方 HLP 金库强制赎回锁定期毫秒数。
pub const HLP_LOCKUP_MS: i64 = 96 * 3_600_000;
/// Hyperliquid L1 金库单笔最小划转门槛（5 USDC）。
const MIN_HLP_TRANSFER_USDC: Decimal = dec!(5.0);
/// HLP 历史划转审计记录内存保留上限。
const MAX_RECENT_VAULT_TRANSFERS: usize = 20;
const HL_MAINNET_API_BASE: &str = "https://api.hyperliquid.xyz";
const HL_TESTNET_API_BASE: &str = "https://api.hyperliquid-testnet.xyz";

/// 单笔人工触发的 HLP 金库 USDC 存入或赎回记录。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HlpVaultTransferRecord {
    pub transfer_id: Uuid,
    pub is_deposit: bool,
    pub amount_usdc: Decimal,
    pub execution_mode: String,
    pub status: String,
    pub tx_note: String,
    pub timestamp_ms: i64,
    pub locked_until_ms: i64,
}

/// 管理端提交的 HLP 金库人工 USDC 划转请求载荷。
#[derive(Debug, Clone, Deserialize)]
pub struct HlpVaultTransferRequest {
    pub is_deposit: bool,
    pub amount_usdc: Decimal,
    #[serde(default)]
    pub confirm_four_day_lockup: bool,
}

/// Hyperliquid 官方 HLP 做市金库实时收益、锁仓状态与审计快照。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HlpVaultSnapshot {
    pub vault_address: String,
    pub vault_name: String,
    pub apr_pct: Decimal,
    pub tvl_usd: Decimal,
    pub leader_commission_pct: Decimal,
    pub allow_deposits: bool,
    pub user_wallet_address: Option<String>,
    pub deposited_equity_usdc: Decimal,
    pub locked_until_ms: i64,
    pub remaining_lockup_secs: u64,
    pub can_withdraw: bool,
    pub lockup_hours: u32,
    pub execution_mode_label: String,
    pub status: String,
    pub last_synced_at_ms: Option<i64>,
    pub last_error: Option<String>,
    pub recent_transfers: Vec<HlpVaultTransferRecord>,
}

impl Default for HlpVaultSnapshot {
    fn default() -> Self {
        Self {
            vault_address: HLP_OFFICIAL_VAULT_ADDRESS.to_string(),
            vault_name: "Hyperliquid Provider (HLP)".to_string(),
            apr_pct: Decimal::ZERO,
            tvl_usd: Decimal::ZERO,
            leader_commission_pct: Decimal::ZERO,
            allow_deposits: true,
            user_wallet_address: None,
            deposited_equity_usdc: Decimal::ZERO,
            locked_until_ms: 0,
            remaining_lockup_secs: 0,
            can_withdraw: false,
            lockup_hours: HLP_LOCKUP_HOURS,
            execution_mode_label: "LOCAL_PAPER_SIM".to_string(),
            status: "PAPER_READY".to_string(),
            last_synced_at_ms: None,
            last_error: None,
            recent_transfers: Vec::new(),
        }
    }
}

struct HlpVaultState {
    vault_name: String,
    apr_pct: Decimal,
    tvl_usd: Decimal,
    leader_commission_pct: Decimal,
    allow_deposits: bool,
    user_wallet_address: Option<String>,
    live_equity_usdc: Decimal,
    live_locked_until_ms: i64,
    paper_equity_usdc: Decimal,
    paper_locked_until_ms: i64,
    is_live_account: bool,
    status: String,
    last_synced_at_ms: Option<i64>,
    last_error: Option<String>,
    recent_transfers: Vec<HlpVaultTransferRecord>,
}

impl Default for HlpVaultState {
    fn default() -> Self {
        Self {
            vault_name: "Hyperliquid Provider (HLP)".to_string(),
            apr_pct: dec!(18.50),
            tvl_usd: Decimal::ZERO,
            leader_commission_pct: Decimal::ZERO,
            allow_deposits: true,
            user_wallet_address: None,
            live_equity_usdc: Decimal::ZERO,
            live_locked_until_ms: 0,
            paper_equity_usdc: Decimal::ZERO,
            paper_locked_until_ms: 0,
            is_live_account: false,
            status: "PAPER_READY".to_string(),
            last_synced_at_ms: None,
            last_error: None,
            recent_transfers: Vec::new(),
        }
    }
}

/// 负责同步 Hyperliquid 官方 HLP 做市金库实时 APR/TVL/锁仓状态，并执行带 96 小时锁定期保护的人工 USDC 存入与赎回。
#[derive(Clone)]
pub struct HlpVaultManager {
    state: Arc<RwLock<HlpVaultState>>,
    client: Client,
}

impl Default for HlpVaultManager {
    fn default() -> Self {
        Self::new()
    }
}

impl HlpVaultManager {
    /// 创建带超时保护 HTTP 客户端的 HLP 金库管理器。
    pub fn new() -> Self {
        let client = Client::builder()
            .timeout(Duration::from_millis(5_000))
            .build()
            .unwrap_or_default();
        Self {
            state: Arc::new(RwLock::new(HlpVaultState::default())),
            client,
        }
    }

    /// 按指定毫秒时间戳读取当前 HLP 金库状态快照与解锁剩余秒数。
    pub fn snapshot_at(&self, now_ms: i64) -> HlpVaultSnapshot {
        let g = self.state.read();
        let (equity, locked_until, mode_label) = if g.is_live_account {
            (
                g.live_equity_usdc,
                g.live_locked_until_ms,
                "READONLY_ZERO_WITHDRAW_KEY".to_string(),
            )
        } else {
            (
                g.paper_equity_usdc,
                g.paper_locked_until_ms,
                "LOCAL_PAPER_SIM".to_string(),
            )
        };
        let remaining_ms = (locked_until - now_ms).max(0);
        let remaining_secs = (remaining_ms / 1000) as u64;
        let can_withdraw = equity > Decimal::ZERO && now_ms >= locked_until;

        HlpVaultSnapshot {
            vault_address: HLP_OFFICIAL_VAULT_ADDRESS.to_string(),
            vault_name: g.vault_name.clone(),
            apr_pct: g.apr_pct.round_dp(2),
            tvl_usd: g.tvl_usd.round_dp(2),
            leader_commission_pct: g.leader_commission_pct.round_dp(2),
            allow_deposits: g.allow_deposits,
            user_wallet_address: g.user_wallet_address.clone(),
            deposited_equity_usdc: equity.round_dp(2),
            locked_until_ms: locked_until,
            remaining_lockup_secs: remaining_secs,
            can_withdraw,
            lockup_hours: HLP_LOCKUP_HOURS,
            execution_mode_label: mode_label,
            status: g.status.clone(),
            last_synced_at_ms: g.last_synced_at_ms,
            last_error: g.last_error.clone(),
            recent_transfers: g.recent_transfers.clone(),
        }
    }

    /// 读取当前系统墙钟时刻下的 HLP 金库状态快照。
    pub fn snapshot(&self) -> HlpVaultSnapshot {
        self.snapshot_at(Utc::now().timestamp_millis())
    }

    /// 从 Hyperliquid `/info` 同步 HLP 官方金库公开 APR/TVL 及当前绑定主钱包的实盘金库份额与解锁时间戳。
    pub async fn refresh_remote_telemetry(&self, registry: &AccountRegistry) {
        let resolved = resolve_hyperliquid_account_creds(registry);
        let api_base = if resolved.is_testnet {
            HL_TESTNET_API_BASE
        } else {
            HL_MAINNET_API_BASE
        };
        let info_url = format!("{}/info", api_base);

        let details_res = self
            .client
            .post(&info_url)
            .json(&json!({
                "type": "vaultDetails",
                "vaultAddress": HLP_OFFICIAL_VAULT_ADDRESS
            }))
            .send()
            .await;

        let user_eq_res = if let Some(ref addr) = resolved.user_address {
            Some(
                self.client
                    .post(&info_url)
                    .json(&json!({ "type": "userVaultEquities", "user": addr }))
                    .send()
                    .await,
            )
        } else {
            None
        };

        self.apply_remote_poll_results(&resolved, details_res, user_eq_res)
            .await;
    }

    async fn apply_remote_poll_results(
        &self,
        resolved: &ResolvedHlCredentials,
        details_res: reqwest::Result<reqwest::Response>,
        user_eq_res: Option<reqwest::Result<reqwest::Response>>,
    ) {
        let mut parsed_details: Option<(String, Decimal, Decimal, Decimal, bool)> = None;
        let mut poll_err: Option<String> = None;

        match details_res {
            Ok(resp) if resp.status().is_success() => {
                if let Ok(val) = resp.json::<Value>().await {
                    parsed_details = Some(parse_vault_details_json(&val));
                }
            }
            Ok(resp) => poll_err = Some(format!("vaultDetails HTTP {}", resp.status())),
            Err(e) => poll_err = Some(format!("vaultDetails unreachable: {}", e)),
        }

        let parsed_user_eq = match user_eq_res {
            Some(Ok(resp)) if resp.status().is_success() => resp
                .json::<Value>()
                .await
                .ok()
                .map(|val| parse_user_vault_equity_json(&val)),
            _ => None,
        };

        let now_ms = Utc::now().timestamp_millis();
        let mut g = self.state.write();
        g.is_live_account = resolved.is_live_mode;
        g.user_wallet_address = resolved.user_address.clone();
        if let Some((name, apr, tvl, comm, allow)) = parsed_details {
            g.vault_name = name;
            g.apr_pct = apr;
            if tvl > Decimal::ZERO {
                g.tvl_usd = tvl;
            }
            g.leader_commission_pct = comm;
            g.allow_deposits = allow;
            g.last_synced_at_ms = Some(now_ms);
            g.last_error = None;
            g.status = if resolved.is_live_mode {
                "LIVE_READONLY_SYNCED".to_string()
            } else {
                "PAPER_READY".to_string()
            };
        } else if let Some(err) = poll_err {
            g.last_error = Some(err);
        }
        if let Some((eq, locked_ms)) = parsed_user_eq {
            g.live_equity_usdc = eq;
            if locked_ms > g.live_locked_until_ms {
                g.live_locked_until_ms = locked_ms;
            }
        }
    }

    /// 执行人工触发的 HLP 金库 USDC 存入或赎回：强制校验 4 天（96 小时）赎回锁定期确认与到期时间。
    pub async fn execute_manual_transfer(
        &self,
        req: HlpVaultTransferRequest,
        registry: &AccountRegistry,
        portfolio: &AccountPortfolio,
        now_ms: i64,
    ) -> Result<HlpVaultTransferRecord> {
        let amount = req.amount_usdc.round_dp(2);
        if amount < MIN_HLP_TRANSFER_USDC {
            bail!(
                "HLP 金库单笔划转金额不能低于 {} USDC（当前请求: {} USDC）",
                MIN_HLP_TRANSFER_USDC,
                amount
            );
        }
        if req.is_deposit && !req.confirm_four_day_lockup {
            bail!("存入 HLP 金库前必须勾选确认官方 4 天（96 小时）赎回锁定期限制");
        }

        let resolved = resolve_hyperliquid_account_creds(registry);
        if resolved.is_live_mode {
            self.execute_live_l1_transfer(&req, amount, &resolved, now_ms)
                .await
        } else {
            self.execute_paper_transfer(&req, amount, portfolio, now_ms)
        }
    }

    fn execute_paper_transfer(
        &self,
        req: &HlpVaultTransferRequest,
        amount: Decimal,
        portfolio: &AccountPortfolio,
        now_ms: i64,
    ) -> Result<HlpVaultTransferRecord> {
        let mut g = self.state.write();
        g.is_live_account = false;
        if req.is_deposit {
            debit_paper_stable_balance(portfolio, amount)?;
            g.paper_equity_usdc = (g.paper_equity_usdc + amount).round_dp(2);
            g.paper_locked_until_ms = now_ms + HLP_LOCKUP_MS;
        } else {
            enforce_withdraw_lockup_and_balance(
                amount,
                g.paper_equity_usdc,
                g.paper_locked_until_ms,
                now_ms,
            )?;
            g.paper_equity_usdc = (g.paper_equity_usdc - amount).round_dp(2);
            let cur_usdc = portfolio.spot_balance(ExchangeId::Hyperliquid, "USDC");
            portfolio.set_spot_balance(ExchangeId::Hyperliquid, "USDC", cur_usdc + amount);
        }
        let rec = HlpVaultTransferRecord {
            transfer_id: Uuid::new_v4(),
            is_deposit: req.is_deposit,
            amount_usdc: amount,
            execution_mode: "LOCAL_PAPER_SIM".to_string(),
            status: "COMPLETED".to_string(),
            tx_note: if req.is_deposit {
                "本地模拟盘存入 HLP 金库（已激活 96h 赎回锁定期保护）".to_string()
            } else {
                "本地模拟盘从 HLP 金库赎回 USDC 至 Hyperliquid 账户".to_string()
            },
            timestamp_ms: now_ms,
            locked_until_ms: g.paper_locked_until_ms,
        };
        push_transfer_record(&mut g.recent_transfers, rec.clone());
        Ok(rec)
    }

    async fn execute_live_l1_transfer(
        &self,
        req: &HlpVaultTransferRequest,
        amount: Decimal,
        resolved: &ResolvedHlCredentials,
        now_ms: i64,
    ) -> Result<HlpVaultTransferRecord> {
        let _ = (req, amount, resolved, now_ms);
        bail!(
            "零提币密钥安全门禁（Zero-Withdrawal-Key）：实盘模式严禁在服务端存储或调用具备链上提币权的 Hyperliquid L1 主钱包私钥签名 vaultTransfer！请使用硬件钱包前往 app.hyperliquid.xyz 官方金库页执行存取，管控面将通过公开主钱包地址（ARB_HLP_LEADER_ADDRESS）只读同步 HLP 净值与 96h 解锁倒计时"
        )
    }
}

/// 解析用于只读同步 HLP 金库份额的公开主钱包地址（优先读取环境变量 `ARB_HLP_LEADER_ADDRESS` / `ARB_HLP_PUBLIC_ADDRESS`，其次读取账户注册表中的 Hyperliquid 主钱包地址；严禁从主钱包私钥反推实盘签名身份）。
pub fn resolve_hlp_public_leader_address(registry: &AccountRegistry) -> Option<String> {
    for env_key in [
        "ARB_HLP_LEADER_ADDRESS",
        "ARB_HLP_PUBLIC_ADDRESS",
        "HYPERLIQUID_WALLET_ADDRESS",
    ] {
        if let Ok(raw) = std::env::var(env_key) {
            if let Ok(addr) = normalize_eth_address(raw.trim()) {
                return Some(addr);
            }
        }
    }
    for acc in registry.list() {
        if acc.exchange != ExchangeId::Hyperliquid || !acc.enabled {
            continue;
        }
        if let Ok((raw_key, _, _)) = registry.decrypt_credentials(&acc.account_id) {
            if let Ok(addr) = normalize_eth_address(raw_key.trim()) {
                return Some(addr);
            }
        }
    }
    None
}

struct ResolvedHlCredentials {
    is_live_mode: bool,
    is_testnet: bool,
    user_address: Option<String>,
}

fn resolve_hyperliquid_account_creds(registry: &AccountRegistry) -> ResolvedHlCredentials {
    let env_public_addr = [
        "ARB_HLP_LEADER_ADDRESS",
        "ARB_HLP_PUBLIC_ADDRESS",
        "HYPERLIQUID_WALLET_ADDRESS",
    ]
    .into_iter()
    .find_map(|k| std::env::var(k).ok())
    .and_then(|v| normalize_eth_address(v.trim()).ok());

    let hl_acc = registry
        .list()
        .into_iter()
        .find(|a| a.exchange == ExchangeId::Hyperliquid && a.enabled);

    let Some(acc) = hl_acc else {
        let is_live = env_public_addr.is_some() || crate::config::is_live_execution_env();
        return ResolvedHlCredentials {
            is_live_mode: is_live,
            is_testnet: false,
            user_address: env_public_addr,
        };
    };
    let is_testnet = acc.environment == AccountEnvironment::ExchangeTestnet;
    let is_live_env =
        acc.environment != AccountEnvironment::LocalPaper || crate::config::is_live_execution_env();
    let decrypted = registry.decrypt_credentials(&acc.account_id).ok();
    let raw_key = decrypted
        .as_ref()
        .map(|(k, _, _)| k.trim().to_string())
        .filter(|s| !s.is_empty());

    let user_address = raw_key
        .as_deref()
        .and_then(|k| normalize_eth_address(k).ok())
        .or(env_public_addr);

    ResolvedHlCredentials {
        is_live_mode: is_live_env && (user_address.is_some() || acc.has_api_secret),
        is_testnet,
        user_address,
    }
}

fn debit_paper_stable_balance(portfolio: &AccountPortfolio, amount: Decimal) -> Result<()> {
    let usdc_avail = portfolio.spot_balance(ExchangeId::Hyperliquid, "USDC");
    if usdc_avail >= amount {
        portfolio.set_spot_balance(ExchangeId::Hyperliquid, "USDC", usdc_avail - amount);
        return Ok(());
    }
    let usdt_avail = portfolio.spot_balance(ExchangeId::Hyperliquid, "USDT");
    if usdt_avail >= amount {
        portfolio.set_spot_balance(ExchangeId::Hyperliquid, "USDT", usdt_avail - amount);
        return Ok(());
    }
    bail!(
        "Hyperliquid 模拟账户可用 USDC/USDT 余额不足（需要 {}，当前 USDC={}, USDT={}）",
        amount,
        usdc_avail,
        usdt_avail
    )
}

fn enforce_withdraw_lockup_and_balance(
    amount: Decimal,
    deposited_equity: Decimal,
    locked_until_ms: i64,
    now_ms: i64,
) -> Result<()> {
    if now_ms < locked_until_ms {
        let rem_mins = ((locked_until_ms - now_ms) + 59_999) / 60_000;
        let hrs = rem_mins / 60;
        let mins = rem_mins % 60;
        bail!(
            "当前处于 HLP 官方 96 小时赎回锁定期内，预计剩余 {} 小时 {} 分钟后可赎回",
            hrs,
            mins
        );
    }
    if amount > deposited_equity {
        bail!(
            "赎回金额 {} USDC 超过当前 HLP 金库已存权益 {} USDC",
            amount,
            deposited_equity
        );
    }
    Ok(())
}

fn push_transfer_record(list: &mut Vec<HlpVaultTransferRecord>, rec: HlpVaultTransferRecord) {
    list.insert(0, rec);
    if list.len() > MAX_RECENT_VAULT_TRANSFERS {
        list.truncate(MAX_RECENT_VAULT_TRANSFERS);
    }
}

fn parse_dec_val(v: Option<&Value>) -> Decimal {
    let Some(val) = v else {
        return Decimal::ZERO;
    };
    if let Some(s) = val.as_str() {
        Decimal::from_str(s.trim()).unwrap_or(Decimal::ZERO)
    } else if let Some(f) = val.as_f64() {
        Decimal::from_f64_retain(f).unwrap_or(Decimal::ZERO)
    } else {
        Decimal::ZERO
    }
}

fn parse_vault_details_json(val: &Value) -> (String, Decimal, Decimal, Decimal, bool) {
    let name = val
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("Hyperliquid Provider (HLP)")
        .to_string();
    let apr_pct = (parse_dec_val(val.get("apr")) * dec!(100)).round_dp(2);
    let comm_pct = (parse_dec_val(val.get("leaderCommission")) * dec!(100)).round_dp(2);
    let allow_deposits = val
        .get("allowDeposits")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let tvl_usd = extract_vault_tvl_usd(val);
    (name, apr_pct, tvl_usd, comm_pct, allow_deposits)
}

fn extract_vault_tvl_usd(val: &Value) -> Decimal {
    let Some(port_arr) = val.get("portfolio").and_then(Value::as_array) else {
        return parse_dec_val(val.get("tvl")).round_dp(2);
    };
    for entry in port_arr {
        let Some(pair) = entry.as_array() else {
            continue;
        };
        if pair.first().and_then(Value::as_str) != Some("day") {
            continue;
        }
        let latest_point = pair
            .get(1)
            .and_then(|o| o.get("accountValueHistory"))
            .and_then(Value::as_array)
            .and_then(|a| a.last())
            .and_then(Value::as_array);
        let v = parse_dec_val(latest_point.and_then(|pt| pt.get(1)));
        if v > Decimal::ZERO {
            return v.round_dp(2);
        }
    }
    parse_dec_val(val.get("tvl")).round_dp(2)
}

fn parse_user_vault_equity_json(val: &Value) -> (Decimal, i64) {
    let Some(arr) = val.as_array() else {
        return (Decimal::ZERO, 0);
    };
    for item in arr {
        let addr_matches = item
            .get("vaultAddress")
            .and_then(Value::as_str)
            .is_some_and(|a| a.eq_ignore_ascii_case(HLP_OFFICIAL_VAULT_ADDRESS));
        if addr_matches {
            let eq = parse_dec_val(item.get("equity")).round_dp(2);
            let locked_ms = item
                .get("lockedUntilTimestamp")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            return (eq, locked_ms);
        }
    }
    (Decimal::ZERO, 0)
}
