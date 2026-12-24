//! 实盘账户连通性探测、多所实时钱包余额同步与紧急一键永续平仓服务。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::str::FromStr;
use std::time::Instant;

use anyhow::Result;
use chrono::{SecondsFormat, Utc};
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Serialize;
use serde_json::{json, Value};

use crate::catalog::resolve_contract_multiplier;
use crate::execution::live::LiveRestExecutor;
use crate::execution::venues::astralx::{
    parse_astralx_balances, parse_astralx_perp_cash_and_equity_usd, sign_astralx_query,
};
use crate::execution::venues::binance::{
    parse_binance_futures_balances, parse_binance_futures_cash_and_equity_usd,
    parse_binance_spot_balances, sign_binance_query,
};
use crate::execution::venues::bybit::{
    parse_bybit_balances, parse_bybit_cash_and_equity_breakdown,
    parse_bybit_perp_initial_margin_usd, sign_bybit_v5_request,
};
use crate::execution::venues::hotcoin::{
    format_hotcoin_timestamp, hotcoin_percent_encode, parse_hotcoin_balances,
    parse_hotcoin_perp_cash_and_equity_usd, sign_hotcoin_v2,
};
use crate::execution::venues::hyperliquid::{
    next_hyperliquid_nonce_ms, parse_hyperliquid_cash_and_equity_breakdown,
    place_hyperliquid_order, resolve_hyperliquid_asset_meta,
    resolve_hyperliquid_spot_symbol_by_index, verify_hyperliquid_agent_authorization,
};
use crate::execution::venues::hyperliquid_signer::{normalize_eth_address, HyperliquidEip712Signer};
use crate::execution::venues::okx::{
    parse_okx_balances, parse_okx_cash_and_equity_breakdown, parse_okx_perp_initial_margin_usd,
    sign_okx_request,
};
use crate::execution::venues::vault::SubAccountCredential;
use crate::execution::venues::{
    accumulate_positive_balance, extract_host_from_base_url, normalize_compact_quote_symbol,
    parse_json_decimal,
};
use crate::execution::ExchangeExecutor;
pub use arb_types::{
    default_venue_fee_profile, DetectedAccountFeeProfile, FeeRateOrigin, SymbolFeeOverride,
};
use crate::types::{
    to_exchange_symbol, ExchangeId, ExchangeSyncedPosition, InstrumentType, OrderRequest,
    OrderType, Side,
};
use uuid::Uuid;

const BALANCE_RECV_WINDOW_MS: u64 = 10_000;
const CRED_VERIFY_MAX_TOP_ASSETS: usize = 4;
const BYBIT_RET_UNIFIED_MISMATCH: i64 = 10001;
const BINANCE_ERR_TIMESTAMP_DRIFT: i64 = -1021;
const BINANCE_ERR_INVALID_SIGNATURE: i64 = -1022;
const BINANCE_ERR_INVALID_KEY_OR_IP: i64 = -2015;
const ETH_ADDRESS_HEX_LEN: usize = 40;
const PRIVKEY_HEX_LEN: usize = 64;

/// 实盘交易所账户余额与权限查询请求上下文。
pub struct WalletBalanceQuery<'a> {
    pub exchange: ExchangeId,
    pub is_testnet: bool,
    pub api_key: &'a str,
    pub api_secret: &'a str,
    pub passphrase: &'a str,
    pub clock_offset_ms: i64,
}

/// 一键实盘全平执行汇总报告。
#[derive(Debug, Clone, Default, Serialize)]
pub struct LiveFlattenReport {
    pub binance_closed: usize,
    pub hyperliquid_closed: usize,
    pub other_closed: usize,
    pub closed_orders: Vec<String>,
    pub errors: Vec<String>,
}

/// Kill-Switch 全量撤单核验报告：显式统计成功撤单笔数、失败笔数与逐笔错误原因（如 OKX `sCode != "0"`）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct CancelAllOrdersReport {
    pub canceled: usize,
    pub failed: usize,
    pub errors: Vec<String>,
}

/// 六所账户钱包余额物理分离快照：
/// - `combined_balances`：总权益视图（供 UI 资产展示与账户水合）；
/// - `spot_wallet_balances`：纯现货钱包现金余额（剔除永续浮盈 `uPnL`）；
/// - `perp_wallet_balance_usd`：不含未实现盈亏 `uPnL` 的合约已实现钱包现金余额（供控制面与已实现账本精确对账）；
/// - `perp_equity_usd`：含未实现浮盈 `uPnL` 的合约账户总权益。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct ExchangeWalletBalanceBreakdown {
    pub combined_balances: HashMap<String, Decimal>,
    pub spot_wallet_balances: HashMap<String, Decimal>,
    pub perp_wallet_balance_usd: Option<Decimal>,
    pub perp_equity_usd: Option<Decimal>,
    /// 统一保证金/组合保证金账户（Bybit UTA / OKX）的账户级永续持仓初始保证金占用（USD）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_initial_margin_usd: Option<Decimal>,
}

/// 账户鉴权与提币权限探测端点集合（默认路由各交易所官方主网/测试网，单测可指向本地桩服务验证 Fail-Closed 逻辑）。
#[derive(Debug, Clone)]
pub struct VenueVerifyEndpoints {
    pub binance_spot_base: String,
    pub binance_perp_base: String,
    pub okx_base: String,
    pub bybit_base: String,
    pub hyperliquid_base: String,
    pub astralx_base: String,
    pub hotcoin_base: String,
}

impl VenueVerifyEndpoints {
    /// 按查询上下文是否处于测试网解析官方 REST 基础端点。
    pub fn for_query(q: &WalletBalanceQuery<'_>) -> Self {
        Self {
            binance_spot_base: if q.is_testnet {
                "https://testnet.binance.vision".to_string()
            } else {
                "https://api.binance.com".to_string()
            },
            binance_perp_base: if q.is_testnet {
                "https://testnet.binancefuture.com".to_string()
            } else {
                "https://fapi.binance.com".to_string()
            },
            okx_base: "https://www.okx.com".to_string(),
            bybit_base: if q.is_testnet {
                "https://api-testnet.bybit.com".to_string()
            } else {
                "https://api.bybit.com".to_string()
            },
            hyperliquid_base: if q.is_testnet {
                "https://api.hyperliquid-testnet.xyz".to_string()
            } else {
                "https://api.hyperliquid.xyz".to_string()
            },
            astralx_base: "https://www.astralx.com".to_string(),
            hotcoin_base: "https://api.hotcoinfin.com".to_string(),
        }
    }

    /// 构造全部指向同一本地模拟端点的测试配置。
    pub fn all_pointing_to(base_url: &str) -> Self {
        let clean = base_url.trim_end_matches('/').to_string();
        Self {
            binance_spot_base: clean.clone(),
            binance_perp_base: clean.clone(),
            okx_base: clean.clone(),
            bybit_base: clean.clone(),
            hyperliquid_base: clean.clone(),
            astralx_base: clean.clone(),
            hotcoin_base: clean,
        }
    }
}

/// 账户凭据核验的穷尽语义分类，严格隔离瞬态网络超时、密文解密失败、配置不全与交易所明确鉴权拒绝。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialVerifyOutcome {
    Verified,
    AuthRejected,
    TransportUnreachable,
    DecryptionFailed,
    IncompleteConfig,
}

/// 单个交易所账户 API 密钥连通性、签名鉴权、交易权限与实时余额的校验结果快照。
#[derive(Debug, Clone, Serialize)]
pub struct CredentialVerifyReport {
    pub exchange: ExchangeId,
    pub environment: String,
    pub outcome: CredentialVerifyOutcome,
    pub authenticated: bool,
    pub spot_ready: bool,
    pub perp_ready: bool,
    pub withdraw_enabled_warning: bool,
    pub latency_ms: u64,
    pub balance_summary: String,
    pub balances: HashMap<String, Decimal>,
    pub summary: String,
    pub detail: String,
    pub detected_fees: Option<DetectedAccountFeeProfile>,
}

impl CredentialVerifyReport {
    fn failed(q: &WalletBalanceQuery<'_>, latency_ms: u64, summary: &str, detail: String) -> Self {
        Self::failed_with_outcome(
            q,
            latency_ms,
            CredentialVerifyOutcome::AuthRejected,
            summary,
            detail,
        )
    }

    /// 构造指定核验结果分类的失败报告（供瞬态网络超时、配置缺失与解密失败等场景精确区分）。
    pub fn failed_with_outcome(
        q: &WalletBalanceQuery<'_>,
        latency_ms: u64,
        outcome: CredentialVerifyOutcome,
        summary: &str,
        detail: String,
    ) -> Self {
        Self {
            exchange: q.exchange,
            environment: env_tag(q.is_testnet),
            outcome,
            authenticated: false,
            spot_ready: false,
            perp_ready: false,
            withdraw_enabled_warning: false,
            latency_ms,
            balance_summary: String::new(),
            balances: HashMap::new(),
            summary: summary.to_string(),
            detail,
            detected_fees: None,
        }
    }
}

/// 判断错误链是否属于网络超时、建连失败或网关瞬态不可达（不包含带明确业务错误码的交易所鉴权拒绝）。
fn is_transport_or_gateway_error(err: &anyhow::Error) -> bool {
    for cause in err.chain() {
        if let Some(req_err) = cause.downcast_ref::<reqwest::Error>() {
            if req_err.is_timeout() || req_err.is_connect() || req_err.is_request() {
                return true;
            }
            if matches!(
                req_err.status(),
                Some(
                    reqwest::StatusCode::BAD_GATEWAY
                        | reqwest::StatusCode::SERVICE_UNAVAILABLE
                        | reqwest::StatusCode::GATEWAY_TIMEOUT
                )
            ) {
                return true;
            }
        }
    }
    false
}

/// 将交易所非 2xx 响应归类为瞬态网关故障或明确鉴权拒绝（HTTP 500 若携带 JSON 业务错误码如 AstralX 20401，仍视为鉴权拒绝）。
fn classify_http_failure_outcome(
    status: reqwest::StatusCode,
    body_text: &str,
) -> CredentialVerifyOutcome {
    let is_gateway_status = matches!(
        status,
        reqwest::StatusCode::BAD_GATEWAY
            | reqwest::StatusCode::SERVICE_UNAVAILABLE
            | reqwest::StatusCode::GATEWAY_TIMEOUT
    );
    if is_gateway_status {
        let (code_opt, _) = extract_exchange_api_error(status, body_text);
        if code_opt.is_none() {
            return CredentialVerifyOutcome::TransportUnreachable;
        }
    }
    CredentialVerifyOutcome::AuthRejected
}

fn env_tag(is_testnet: bool) -> String {
    if is_testnet {
        "exchange_testnet".to_string()
    } else {
        "mainnet".to_string()
    }
}

fn shorten_eth_addr(addr: &str) -> String {
    let t = addr.trim();
    if t.len() <= 12 {
        return t.to_string();
    }
    format!("{}...{}", &t[..6], &t[t.len() - 4..])
}

/// 将资产余额映射表格式化为按优先稳定币与金额排序的精简摘要（最多展示前 4 项非零资产）。
pub fn format_verified_balance_summary(balances: &HashMap<String, Decimal>) -> String {
    if balances.is_empty() {
        return "0.00（当前账户暂无非零资产）".to_string();
    }
    let priority = |coin: &str| -> u8 {
        match coin {
            "USDT" => 0,
            "USDC" => 1,
            "FDUSD" => 2,
            "BNB" | "OKB" | "HYPE" => 3,
            "BTC" | "ETH" | "SOL" => 4,
            _ => 5,
        }
    };
    let mut items: Vec<(&String, &Decimal)> =
        balances.iter().filter(|(_, v)| **v > Decimal::ZERO).collect();
    items.sort_by(|(a_c, a_v), (b_c, b_v)| {
        priority(a_c.as_str())
            .cmp(&priority(b_c.as_str()))
            .then_with(|| b_v.cmp(a_v))
    });
    let parts: Vec<String> = items
        .iter()
        .take(CRED_VERIFY_MAX_TOP_ASSETS)
        .map(|(coin, val)| format!("{} {}", val.round_dp(4).normalize(), coin))
        .collect();
    if items.len() > CRED_VERIFY_MAX_TOP_ASSETS {
        format!("{} 等 {} 项资产", parts.join(" · "), items.len())
    } else {
        parts.join(" · ")
    }
}

/// 从交易所非 2xx 或业务错误 JSON 中提取可读错误码与原因描述。
pub fn extract_exchange_api_error(
    status: reqwest::StatusCode,
    body_text: &str,
) -> (Option<i64>, String) {
    if let Ok(val) = serde_json::from_str::<Value>(body_text) {
        let code_num = val
            .get("code")
            .or_else(|| val.get("retCode"))
            .and_then(|c| c.as_i64().or_else(|| c.as_str()?.parse::<i64>().ok()));
        let code_str = val
            .get("code")
            .or_else(|| val.get("retCode"))
            .and_then(|c| {
                c.as_str()
                    .map(String::from)
                    .or_else(|| c.as_i64().map(|n| n.to_string()))
            });
        let msg = val
            .get("msg")
            .or_else(|| val.get("retMsg"))
            .or_else(|| val.get("message"))
            .or_else(|| val.get("err-msg"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if code_str.is_some() || !msg.is_empty() {
            let label = match (code_str, msg.is_empty()) {
                (Some(c), false) => format!("[{}] {}", c, msg),
                (Some(c), true) => format!("错误码 {}", c),
                (None, false) => msg.to_string(),
                (None, true) => format!("HTTP {}", status.as_u16()),
            };
            return (code_num, label);
        }
    }
    let snippet: String = body_text.trim().chars().take(140).collect();
    let fallback = if snippet.is_empty() {
        format!("HTTP {}", status)
    } else {
        format!("HTTP {}: {}", status.as_u16(), snippet)
    };
    (None, fallback)
}

/// 通过只读签名请求查询单个交易所账户的真实钱包资产余额。
pub async fn fetch_exchange_wallet_balances(
    client: &Client,
    query: &WalletBalanceQuery<'_>,
) -> Result<HashMap<String, Decimal>> {
    fetch_exchange_wallet_balance_breakdown(client, query)
        .await
        .map(|b| b.combined_balances)
}

/// 通过只读签名请求查询单个交易所账户物理分离的现货余额、不含 `uPnL` 的合约已实现现金余额与含浮盈合约总权益。
pub async fn fetch_exchange_wallet_balance_breakdown(
    client: &Client,
    query: &WalletBalanceQuery<'_>,
) -> Result<ExchangeWalletBalanceBreakdown> {
    match query.exchange {
        ExchangeId::Binance => fetch_binance_wallet_balance_breakdown(client, query).await,
        ExchangeId::Okx => fetch_okx_wallet_balance_breakdown(client, query).await,
        ExchangeId::Bybit => fetch_bybit_wallet_balance_breakdown(client, query).await,
        ExchangeId::Astralx => {
            let spot = fetch_astralx_wallet_balances(client, query).await?;
            let (perp_cash, perp_eq) = fetch_astralx_perp_cash_and_equity_usd(client, query).await?;
            let mut combined = spot.clone();
            accumulate_positive_balance(&mut combined, "USDT", perp_cash);
            Ok(ExchangeWalletBalanceBreakdown {
                combined_balances: combined,
                spot_wallet_balances: spot,
                perp_wallet_balance_usd: Some(perp_cash),
                perp_equity_usd: Some(perp_eq),
                perp_initial_margin_usd: None,
            })
        }
        ExchangeId::Hotcoin => {
            let spot = fetch_hotcoin_wallet_balances(client, query).await?;
            let (perp_cash, perp_eq) = fetch_hotcoin_perp_cash_and_equity_usd(client, query).await?;
            let mut combined = spot.clone();
            accumulate_positive_balance(&mut combined, "USDT", perp_cash);
            Ok(ExchangeWalletBalanceBreakdown {
                combined_balances: combined,
                spot_wallet_balances: spot,
                perp_wallet_balance_usd: Some(perp_cash),
                perp_equity_usd: Some(perp_eq),
                perp_initial_margin_usd: None,
            })
        }
        ExchangeId::Hyperliquid => fetch_hyperliquid_wallet_balance_breakdown(client, query).await,
    }
}

async fn fetch_binance_wallet_balance_breakdown(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
) -> Result<ExchangeWalletBalanceBreakdown> {
    let spot_base = if q.is_testnet {
        "https://testnet.binance.vision"
    } else {
        "https://api.binance.com"
    };
    let ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
    let qs = format!("recvWindow={}&timestamp={}", BALANCE_RECV_WINDOW_MS, ts);
    let sig = sign_binance_query(q.api_secret, &qs);
    let spot_url = format!("{}/api/v3/account?{}&signature={}", spot_base, qs, sig);
    let spot_resp: Value = client
        .get(&spot_url)
        .header("X-MBX-APIKEY", q.api_key)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut spot_out = HashMap::new();
    parse_binance_spot_balances(&spot_resp, &mut spot_out);
    let mut combined_out = spot_out.clone();

    let perp_base = if q.is_testnet {
        "https://testnet.binancefuture.com"
    } else {
        "https://fapi.binance.com"
    };
    let perp_ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
    let perp_qs = format!("recvWindow={}&timestamp={}", BALANCE_RECV_WINDOW_MS, perp_ts);
    let perp_sig = sign_binance_query(q.api_secret, &perp_qs);
    let perp_url = format!("{}/fapi/v2/balance?{}&signature={}", perp_base, perp_qs, perp_sig);
    let perp_resp = client
        .get(&perp_url)
        .header("X-MBX-APIKEY", q.api_key)
        .send()
        .await
        .map_err(|e| anyhow::anyhow!("Binance /fapi/v2/balance transport error: {}", e.without_url()))?;
    if !perp_resp.status().is_success() {
        let st = perp_resp.status();
        let body = perp_resp.text().await.unwrap_or_default();
        let (_, msg) = extract_exchange_api_error(st, &body);
        anyhow::bail!("Binance /fapi/v2/balance HTTP {} failed: {}", st.as_u16(), msg);
    }
    let perp_json: Value = perp_resp.json().await?;
    parse_binance_futures_balances(&perp_json, &mut combined_out);
    let (perp_wallet_balance_usd, perp_equity_usd) =
        match parse_binance_futures_cash_and_equity_usd(&perp_json) {
            Some((cash, eq)) => (Some(cash), Some(eq)),
            None => (None, None),
        };
    Ok(ExchangeWalletBalanceBreakdown {
        combined_balances: combined_out,
        spot_wallet_balances: spot_out,
        perp_wallet_balance_usd,
        perp_equity_usd,
        perp_initial_margin_usd: None,
    })
}

async fn fetch_okx_wallet_balance_breakdown(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
) -> Result<ExchangeWalletBalanceBreakdown> {
    let path = "/api/v5/account/balance";
    let adjusted = Utc::now() + chrono::Duration::milliseconds(q.clock_offset_ms);
    let iso_ts = adjusted.to_rfc3339_opts(SecondsFormat::Millis, true);
    let sig = sign_okx_request(q.api_secret, &iso_ts, "GET", path, "");
    let mut req = client
        .get(format!("https://www.okx.com{}", path))
        .header("OK-ACCESS-KEY", q.api_key)
        .header("OK-ACCESS-SIGN", sig)
        .header("OK-ACCESS-TIMESTAMP", &iso_ts)
        .header("OK-ACCESS-PASSPHRASE", q.passphrase);
    if q.is_testnet {
        req = req.header("x-simulated-trading", "1");
    }
    let resp: Value = req.send().await?.error_for_status()?.json().await?;
    let (combined_balances, spot_wallet_balances, cash_usd, eq_usd) =
        parse_okx_cash_and_equity_breakdown(&resp)?;
    let perp_initial_margin_usd = parse_okx_perp_initial_margin_usd(&resp);
    Ok(ExchangeWalletBalanceBreakdown {
        combined_balances,
        spot_wallet_balances,
        perp_wallet_balance_usd: Some(cash_usd),
        perp_equity_usd: Some(eq_usd),
        perp_initial_margin_usd,
    })
}

async fn fetch_bybit_wallet_balance_breakdown(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
) -> Result<ExchangeWalletBalanceBreakdown> {
    let base = if q.is_testnet {
        "https://api-testnet.bybit.com"
    } else {
        "https://api.bybit.com"
    };
    let payload = "accountType=UNIFIED";
    let ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
    let sig = sign_bybit_v5_request(q.api_secret, ts, q.api_key, BALANCE_RECV_WINDOW_MS, payload);
    let url = format!("{}/v5/account/wallet-balance?{}", base, payload);
    let resp: Value = client
        .get(&url)
        .header("X-BAPI-API-KEY", q.api_key)
        .header("X-BAPI-SIGN", sig)
        .header("X-BAPI-TIMESTAMP", ts.to_string())
        .header("X-BAPI-RECV-WINDOW", BALANCE_RECV_WINDOW_MS.to_string())
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let (combined_balances, spot_wallet_balances, cash_usd, eq_usd) =
        parse_bybit_cash_and_equity_breakdown(&resp)?;
    let perp_initial_margin_usd = parse_bybit_perp_initial_margin_usd(&resp);
    Ok(ExchangeWalletBalanceBreakdown {
        combined_balances,
        spot_wallet_balances,
        perp_wallet_balance_usd: Some(cash_usd),
        perp_equity_usd: Some(eq_usd),
        perp_initial_margin_usd,
    })
}

async fn fetch_astralx_wallet_balances(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
) -> Result<HashMap<String, Decimal>> {
    let ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
    let mut params = BTreeMap::new();
    params.insert("recvWindow".to_string(), BALANCE_RECV_WINDOW_MS.to_string());
    params.insert("timestamp".to_string(), ts.to_string());
    let effective_secret = if q.api_secret.trim().is_empty() {
        q.api_key
    } else {
        q.api_secret
    };
    let (qs, sig) = sign_astralx_query(&params, effective_secret);
    let url = format!("https://www.astralx.com/openapi/account?{}&signature={}", qs, sig);
    let resp: Value = client
        .get(&url)
        .header("APIKEY-HEADER", q.api_key)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    parse_astralx_balances(&resp)
}

async fn fetch_astralx_perp_cash_and_equity_usd(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
) -> Result<(Decimal, Decimal)> {
    let ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
    let mut params = BTreeMap::new();
    params.insert("recvWindow".to_string(), BALANCE_RECV_WINDOW_MS.to_string());
    params.insert("timestamp".to_string(), ts.to_string());
    let effective_secret = if q.api_secret.trim().is_empty() {
        q.api_key
    } else {
        q.api_secret
    };
    let (qs, sig) = sign_astralx_query(&params, effective_secret);
    let url = format!(
        "https://www.astralx.com/openapi/contract/account?{}&signature={}",
        qs, sig
    );
    let resp: Value = client
        .get(&url)
        .header("APIKEY-HEADER", q.api_key)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    parse_astralx_perp_cash_and_equity_usd(&resp)
}

async fn fetch_hotcoin_perp_cash_and_equity_usd(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
) -> Result<(Decimal, Decimal)> {
    let ts_iso = format_hotcoin_timestamp(q.clock_offset_ms, InstrumentType::Perp);
    let mut params = BTreeMap::new();
    params.insert("AccessKeyId".to_string(), q.api_key.to_string());
    params.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    params.insert("SignatureVersion".to_string(), "2".to_string());
    params.insert("Timestamp".to_string(), ts_iso);
    let path = "/api/v1/perpetual/account";
    let (canonical_query, sig_b64) =
        sign_hotcoin_v2("GET", "api-ct.hotcoin.fit", path, &params, q.api_secret);
    let url = format!(
        "https://api-ct.hotcoin.fit{}?{}&Signature={}",
        path,
        canonical_query,
        hotcoin_percent_encode(&sig_b64)
    );
    let resp: Value = client
        .get(&url)
        .send()
        .await
        .map_err(|e| anyhow::anyhow!("{}", e.without_url()))?
        .error_for_status()
        .map_err(|e| anyhow::anyhow!("{}", e.without_url()))?
        .json()
        .await
        .map_err(|e| anyhow::anyhow!("{}", e.without_url()))?;
    parse_hotcoin_perp_cash_and_equity_usd(&resp)
}

async fn fetch_hotcoin_wallet_balances(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
) -> Result<HashMap<String, Decimal>> {
    let adjusted = Utc::now() + chrono::Duration::milliseconds(q.clock_offset_ms);
    let ts_iso = adjusted.to_rfc3339_opts(SecondsFormat::Secs, true);
    let mut params = BTreeMap::new();
    params.insert("AccessKeyId".to_string(), q.api_key.to_string());
    params.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    params.insert("SignatureVersion".to_string(), "2".to_string());
    params.insert("Timestamp".to_string(), ts_iso);
    let path = "/v1/balance";
    let (canonical_query, sig_b64) =
        sign_hotcoin_v2("GET", "api.hotcoinfin.com", path, &params, q.api_secret);
    let url = format!(
        "https://api.hotcoinfin.com{}?{}&Signature={}",
        path,
        canonical_query,
        hotcoin_percent_encode(&sig_b64)
    );
    let resp: Value = client
        .get(&url)
        .send()
        .await
        .map_err(|e| anyhow::anyhow!("{}", e.without_url()))?
        .error_for_status()
        .map_err(|e| anyhow::anyhow!("{}", e.without_url()))?
        .json()
        .await
        .map_err(|e| anyhow::anyhow!("{}", e.without_url()))?;
    parse_hotcoin_balances(&resp)
}

async fn fetch_hyperliquid_wallet_balance_breakdown(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
) -> Result<ExchangeWalletBalanceBreakdown> {
    let base = if q.is_testnet {
        "https://api.hyperliquid-testnet.xyz"
    } else {
        "https://api.hyperliquid.xyz"
    };
    fetch_hyperliquid_wallet_balance_breakdown_at(client, base, q).await
}

async fn fetch_hyperliquid_wallet_balances_at(
    client: &Client,
    base_url: &str,
    q: &WalletBalanceQuery<'_>,
) -> Result<HashMap<String, Decimal>> {
    fetch_hyperliquid_wallet_balance_breakdown_at(client, base_url, q)
        .await
        .map(|b| b.combined_balances)
}

async fn fetch_hyperliquid_wallet_balance_breakdown_at(
    client: &Client,
    base_url: &str,
    q: &WalletBalanceQuery<'_>,
) -> Result<ExchangeWalletBalanceBreakdown> {
    let user_addr = if !q.api_key.trim().is_empty() {
        normalize_eth_address(q.api_key)?
    } else {
        HyperliquidEip712Signer::from_private_key_hex(q.api_secret)?
            .address_hex()
            .to_string()
    };
    let info_url = format!("{}/info", base_url.trim_end_matches('/'));
    let perp_resp: Value = client
        .post(&info_url)
        .json(&json!({ "type": "clearinghouseState", "user": user_addr }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let spot_resp: Value = client
        .post(&info_url)
        .json(&json!({ "type": "spotClearinghouseState", "user": user_addr }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    if spot_resp.get("balances").and_then(Value::as_array).is_none() {
        anyhow::bail!(
            "Hyperliquid spotClearinghouseState response missing balances array: {}",
            spot_resp
        );
    }
    let (combined_balances, spot_wallet_balances, perp_cash_usd, perp_eq_usd) =
        parse_hyperliquid_cash_and_equity_breakdown(&perp_resp, Some(&spot_resp));
    Ok(ExchangeWalletBalanceBreakdown {
        combined_balances,
        spot_wallet_balances,
        perp_wallet_balance_usd: Some(perp_cash_usd),
        perp_equity_usd: Some(perp_eq_usd),
        perp_initial_margin_usd: None,
    })
}

/// 对单个交易所账户发起零下单、只读签名的真实密钥连通性、提币权限 Fail-Closed 核验与实时余额校验。
pub async fn verify_exchange_credentials(
    client: &Client,
    query: &WalletBalanceQuery<'_>,
) -> CredentialVerifyReport {
    let endpoints = VenueVerifyEndpoints::for_query(query);
    verify_exchange_credentials_with_endpoints(client, query, &endpoints).await
}

/// 按显式指定的 REST 端点对单个交易所账户执行鉴权、余额与提币权限 Fail-Closed 校验。
pub async fn verify_exchange_credentials_with_endpoints(
    client: &Client,
    query: &WalletBalanceQuery<'_>,
    endpoints: &VenueVerifyEndpoints,
) -> CredentialVerifyReport {
    let started = Instant::now();
    if let Some(missing_msg) = check_required_credential_fields(query) {
        return CredentialVerifyReport::failed_with_outcome(
            query,
            0,
            CredentialVerifyOutcome::IncompleteConfig,
            "密钥未填写完整",
            missing_msg,
        );
    }
    match query.exchange {
        ExchangeId::Binance => verify_binance_credentials(client, query, endpoints, started).await,
        ExchangeId::Hyperliquid => {
            verify_hyperliquid_credentials(client, query, endpoints, started).await
        }
        ExchangeId::Okx => verify_okx_credentials(client, query, endpoints, started).await,
        ExchangeId::Bybit => verify_bybit_credentials(client, query, endpoints, started).await,
        ExchangeId::Astralx => verify_astralx_credentials(client, query, endpoints, started).await,
        ExchangeId::Hotcoin => verify_hotcoin_credentials(client, query, endpoints, started).await,
    }
}

fn check_required_credential_fields(q: &WalletBalanceQuery<'_>) -> Option<String> {
    let has_key = !q.api_key.trim().is_empty();
    let has_sec = !q.api_secret.trim().is_empty();
    let has_pass = !q.passphrase.trim().is_empty();
    match q.exchange {
        ExchangeId::Astralx if !has_key => {
            Some("AstralX 需填写 API Key（支持单 Key HMAC 模式）".to_string())
        }
        ExchangeId::Hyperliquid => {
            let clean_key = q
                .api_key
                .trim()
                .trim_start_matches("0x")
                .trim_start_matches("0X");
            let clean_sec = q
                .api_secret
                .trim()
                .trim_start_matches("0x")
                .trim_start_matches("0X");
            if clean_key.len() == PRIVKEY_HEX_LEN && clean_sec.len() == ETH_ADDRESS_HEX_LEN {
                return Some(
                    "检测到 API Key 与 API Secret 填反了：API Key 请填 42 位 0x 主钱包地址，API Secret 请填 64 位 API Wallet 私钥"
                        .to_string(),
                );
            }
            if !has_sec {
                return Some(
                    "Hyperliquid 需在 API Secret 填写 API Wallet (Agent) 64 位十六进制私钥，并在 API Key 填写主钱包 0x 地址"
                        .to_string(),
                );
            }
            None
        }
        ExchangeId::Okx if !(has_key && has_sec && has_pass) => {
            Some("OKX 需同时填写 API Key、API Secret 与 Passphrase 口令".to_string())
        }
        ExchangeId::Binance | ExchangeId::Bybit | ExchangeId::Hotcoin if !(has_key && has_sec) => {
            Some(format!("{} 需同时填写 API Key 与 API Secret 私钥", q.exchange))
        }
        _ => None,
    }
}

async fn send_binance_signed_get(
    client: &Client,
    base_url: &str,
    path: &str,
    q: &WalletBalanceQuery<'_>,
    offset_ms: i64,
) -> Result<(reqwest::StatusCode, String)> {
    send_binance_signed_get_with_query(client, base_url, path, "", q, offset_ms).await
}

async fn send_binance_signed_get_with_query(
    client: &Client,
    base_url: &str,
    path: &str,
    extra_query: &str,
    q: &WalletBalanceQuery<'_>,
    offset_ms: i64,
) -> Result<(reqwest::StatusCode, String)> {
    let ts = Utc::now().timestamp_millis() + offset_ms;
    let qs = if extra_query.trim().is_empty() {
        format!("recvWindow={}&timestamp={}", BALANCE_RECV_WINDOW_MS, ts)
    } else {
        format!(
            "{}&recvWindow={}&timestamp={}",
            extra_query.trim(),
            BALANCE_RECV_WINDOW_MS,
            ts
        )
    };
    let sig = sign_binance_query(q.api_secret.trim(), &qs);
    let url = format!("{}{}?{}&signature={}", base_url, path, qs, sig);
    let resp = client
        .get(&url)
        .header("X-MBX-APIKEY", q.api_key.trim())
        .send()
        .await
        .map_err(|e| anyhow::anyhow!("Binance {} transport error: {}", path, e.without_url()))?;
    Ok((resp.status(), resp.text().await.unwrap_or_default()))
}

fn parse_opt_decimal(val: Option<&Value>) -> Option<Decimal> {
    let v = val?;
    if v.is_null() {
        return None;
    }
    let s = match v {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        _ => return None,
    };
    if s.is_empty() {
        return None;
    }
    Decimal::from_str(&s).ok()
}

fn rate_to_bps(raw: Decimal) -> Decimal {
    (raw * dec!(10000)).round_dp(2).normalize()
}

/// 解析 Binance `/api/v3/account` 中的现货费率（优先精确 `commissionRates`，回退整数 bps 字段）。
pub fn parse_binance_spot_fees(val: &Value) -> (Option<Decimal>, Option<Decimal>) {
    let rates_obj = val.get("commissionRates");
    let maker = parse_opt_decimal(rates_obj.and_then(|o| o.get("maker")))
        .map(rate_to_bps)
        .or_else(|| {
            parse_opt_decimal(val.get("makerCommission"))
                .map(|d| d.round_dp(2).normalize())
        });
    let taker = parse_opt_decimal(rates_obj.and_then(|o| o.get("taker")))
        .map(rate_to_bps)
        .or_else(|| {
            parse_opt_decimal(val.get("takerCommission"))
                .map(|d| d.round_dp(2).normalize())
        });
    (maker, taker)
}

/// 解析 Binance `/fapi/v1/commissionRate` 与可选 `/fapi/v2/account` 中的永续费率与 VIP 档位。
pub fn parse_binance_perp_commission(
    comm_val: &Value,
    acct_val: Option<&Value>,
) -> (Option<String>, Option<Decimal>, Option<Decimal>) {
    let maker = parse_opt_decimal(comm_val.get("makerCommissionRate"))
        .map(rate_to_bps);
    let taker = parse_opt_decimal(comm_val.get("takerCommissionRate"))
        .map(rate_to_bps);
    let tier = acct_val
        .and_then(|a| a.get("feeTier"))
        .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse::<i64>().ok()))
        .map(|t| format!("VIP{}", t));
    (tier, maker, taker)
}

/// 解析 OKX `/api/v5/account/trade-fee` 响应：OKX 以负数表示收取手续费、正数表示返佣，此处取反换算为系统统一 bps 符号。
pub fn parse_okx_trade_fee(val: &Value) -> (Option<String>, Option<Decimal>, Option<Decimal>) {
    let Some(first) = val
        .get("data")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
    else {
        return (None, None, None);
    };
    let tier = first
        .get("level")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|lvl| format!("OKX {}", lvl));
    let maker = parse_opt_decimal(first.get("maker").or_else(|| first.get("makerU")))
        .map(|d| rate_to_bps(-d));
    let taker = parse_opt_decimal(first.get("taker").or_else(|| first.get("takerU")))
        .map(|d| rate_to_bps(-d));
    (tier, maker, taker)
}

/// 解析 Bybit `/v5/account/fee-rate` 响应中的 Maker / Taker 费率（转换为 bps）。
pub fn parse_bybit_fee_rate(val: &Value) -> (Option<Decimal>, Option<Decimal>) {
    let Some(first) = val
        .get("result")
        .and_then(|r| r.get("list"))
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
    else {
        return (None, None);
    };
    let maker = parse_opt_decimal(first.get("makerFeeRate"))
        .map(rate_to_bps);
    let taker = parse_opt_decimal(first.get("takerFeeRate"))
        .map(rate_to_bps);
    (maker, taker)
}

/// 核心稳定币与三角桥接币对默认监控集（用于自动识别 Binance / Bybit / OKX 0 费率或异构费率币对）。
const CORE_FEE_WATCH_SYMBOLS: &[&str] = &[
    "BTC/USDT",
    "ETH/USDT",
    "SOL/USDT",
    "USDC/USDT",
    "FDUSD/USDT",
    "BTC/USDC",
    "ETH/USDC",
    "BTC/FDUSD",
    "ETH/FDUSD",
    "ETH/BTC",
    "BNB/USDT",
    "BNB/BTC",
];
const MAX_BINANCE_PERP_FEE_QUERIES: usize = 8;
const MAX_OKX_ACTIVE_FEE_QUERIES: usize = 6;
const MAX_BYBIT_SYMBOL_FEE_OVERRIDES: usize = 32;
const OKX_FEE_QUERY_SPACING_MS: u64 = 450;

fn build_fee_watch_symbols(hint_symbols: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(hint_symbols.len() + CORE_FEE_WATCH_SYMBOLS.len());
    for raw in hint_symbols {
        let up = raw.trim().to_ascii_uppercase();
        if !up.is_empty() && !out.contains(&up) {
            out.push(up);
        }
    }
    for core in CORE_FEE_WATCH_SYMBOLS {
        let up = (*core).to_string();
        if !out.contains(&up) {
            out.push(up);
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn push_symbol_override_if_distinct(
    overrides: &mut Vec<SymbolFeeOverride>,
    symbol: String,
    instrument: InstrumentType,
    maker_bps: Decimal,
    taker_bps: Decimal,
    base_maker_bps: Decimal,
    base_taker_bps: Decimal,
    now_ms: i64,
) {
    if maker_bps == base_maker_bps && taker_bps == base_taker_bps {
        return;
    }
    if overrides
        .iter()
        .any(|o| o.instrument == instrument && o.symbol.eq_ignore_ascii_case(&symbol))
    {
        return;
    }
    overrides.push(SymbolFeeOverride {
        symbol,
        instrument,
        maker_bps,
        taker_bps,
        origin: FeeRateOrigin::ExchangeApi,
        updated_at_ms: now_ms,
    });
}

/// 解析 Binance `/api/v3/account/commission?symbol=...` 响应中的现货基准费率与平台币（BNB）抵扣开关。
pub fn parse_binance_spot_commission(val: &Value) -> (Option<Decimal>, Option<Decimal>, Option<bool>) {
    let std_comm = val.get("standardCommission");
    let maker = parse_opt_decimal(std_comm.and_then(|o| o.get("maker"))).map(rate_to_bps);
    let taker = parse_opt_decimal(std_comm.and_then(|o| o.get("taker"))).map(rate_to_bps);
    let bnb_discount = val
        .get("discount")
        .and_then(|d| d.get("enabledForAccount"))
        .and_then(Value::as_bool);
    (maker, taker, bnb_discount)
}

/// 解析 Binance `/sapi/v1/asset/tradeFee` 全量现货币对费率数组，提取目标监控集内与基准不同的币对覆盖项。
pub fn parse_binance_trade_fee_list(
    val: &Value,
    watch_symbols: &[String],
    base_maker_bps: Decimal,
    base_taker_bps: Decimal,
    now_ms: i64,
) -> Vec<SymbolFeeOverride> {
    let Some(items) = val.as_array() else {
        return Vec::new();
    };
    let raw_to_canonical: HashMap<String, String> = watch_symbols
        .iter()
        .map(|sym| (to_exchange_symbol(ExchangeId::Binance, sym, InstrumentType::Spot), sym.clone()))
        .collect();
    let mut overrides = Vec::new();
    for item in items {
        let Some(raw_sym) = item.get("symbol").and_then(Value::as_str) else {
            continue;
        };
        let Some(canonical) = raw_to_canonical.get(raw_sym) else {
            continue;
        };
        let (Some(m), Some(t)) = (
            parse_opt_decimal(item.get("makerCommission")).map(rate_to_bps),
            parse_opt_decimal(item.get("takerCommission")).map(rate_to_bps),
        ) else {
            continue;
        };
        push_symbol_override_if_distinct(
            &mut overrides,
            canonical.clone(),
            InstrumentType::Spot,
            m,
            t,
            base_maker_bps,
            base_taker_bps,
            now_ms,
        );
    }
    overrides
}

/// 解析 Bybit `/v5/account/fee-rate?category=spot|linear` 全量币对列表：
/// 以 `BTCUSDT`（缺失时取首项）为基准，并为监控集及 0 费率主流稳定币对生成异构覆盖项。
pub fn parse_bybit_fee_rate_list(
    val: &Value,
    instrument: InstrumentType,
    watch_symbols: &[String],
    now_ms: i64,
) -> (Option<(Decimal, Decimal)>, Vec<SymbolFeeOverride>) {
    let Some(items) = val
        .get("result")
        .and_then(|r| r.get("list"))
        .and_then(Value::as_array)
    else {
        return (None, Vec::new());
    };
    if items.is_empty() {
        return (None, Vec::new());
    }
    let baseline_row = items
        .iter()
        .find(|item| {
            item.get("symbol")
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case("BTCUSDT"))
        })
        .or_else(|| items.first());
    let Some(base_item) = baseline_row else {
        return (None, Vec::new());
    };
    let (Some(base_m), Some(base_t)) = (
        parse_opt_decimal(base_item.get("makerFeeRate")).map(rate_to_bps),
        parse_opt_decimal(base_item.get("takerFeeRate")).map(rate_to_bps),
    ) else {
        return (None, Vec::new());
    };
    let raw_to_canonical: HashMap<String, String> = watch_symbols
        .iter()
        .map(|sym| (to_exchange_symbol(ExchangeId::Bybit, sym, instrument), sym.clone()))
        .collect();
    let mut overrides = Vec::new();
    for item in items {
        if overrides.len() >= MAX_BYBIT_SYMBOL_FEE_OVERRIDES {
            break;
        }
        let Some(raw_sym) = item.get("symbol").and_then(Value::as_str) else {
            continue;
        };
        let (Some(m), Some(t)) = (
            parse_opt_decimal(item.get("makerFeeRate")).map(rate_to_bps),
            parse_opt_decimal(item.get("takerFeeRate")).map(rate_to_bps),
        ) else {
            continue;
        };
        let watched = raw_to_canonical.get(raw_sym).cloned();
        let is_zero_fee_major = m.is_zero()
            && t.is_zero()
            && (raw_sym.ends_with("USDT") || raw_sym.ends_with("USDC"));
        let canonical = match watched {
            Some(c) => c,
            None if is_zero_fee_major => normalize_compact_quote_symbol(raw_sym, "USDT"),
            None => continue,
        };
        push_symbol_override_if_distinct(
            &mut overrides,
            canonical,
            instrument,
            m,
            t,
            base_m,
            base_t,
            now_ms,
        );
    }
    (Some((base_m, base_t)), overrides)
}

/// 解析 Hyperliquid `POST /info {"type":"userFees"}` 响应中的现货与永续实际费率。
pub fn parse_hyperliquid_user_fees(val: &Value) -> DetectedAccountFeeProfile {
    let mut profile = default_venue_fee_profile(ExchangeId::Hyperliquid);
    let mut spot_live = false;
    let mut perp_live = false;
    if let Some(d) = parse_opt_decimal(val.get("userAddRate")) {
        profile.perp_maker_bps = Some(rate_to_bps(d));
        perp_live = true;
    }
    if let Some(d) = parse_opt_decimal(val.get("userCrossRate")) {
        profile.perp_taker_bps = Some(rate_to_bps(d));
        perp_live = true;
    }
    if let Some(d) = parse_opt_decimal(val.get("userSpotAddRate")) {
        profile.spot_maker_bps = Some(rate_to_bps(d));
        spot_live = true;
    }
    if let Some(d) = parse_opt_decimal(val.get("userSpotCrossRate")) {
        profile.spot_taker_bps = Some(rate_to_bps(d));
        spot_live = true;
    }
    if spot_live {
        profile.spot_fee_origin = FeeRateOrigin::ExchangeApi;
    }
    if perp_live {
        profile.perp_fee_origin = FeeRateOrigin::ExchangeApi;
    }
    if spot_live || perp_live {
        profile.source = "exchange_api".to_string();
    }
    profile
}

async fn send_okx_signed_get(
    client: &Client,
    path_and_query: &str,
    q: &WalletBalanceQuery<'_>,
) -> Result<(reqwest::StatusCode, String)> {
    send_okx_signed_get_at(client, "https://www.okx.com", path_and_query, q).await
}

async fn send_okx_signed_get_at(
    client: &Client,
    base_url: &str,
    path_and_query: &str,
    q: &WalletBalanceQuery<'_>,
) -> Result<(reqwest::StatusCode, String)> {
    let adjusted = Utc::now() + chrono::Duration::milliseconds(q.clock_offset_ms);
    let iso_ts = adjusted.to_rfc3339_opts(SecondsFormat::Millis, true);
    let sig = sign_okx_request(q.api_secret.trim(), &iso_ts, "GET", path_and_query, "");
    let mut req = client
        .get(format!("{}{}", base_url.trim_end_matches('/'), path_and_query))
        .header("OK-ACCESS-KEY", q.api_key.trim())
        .header("OK-ACCESS-SIGN", sig)
        .header("OK-ACCESS-TIMESTAMP", &iso_ts)
        .header("OK-ACCESS-PASSPHRASE", q.passphrase.trim());
    if q.is_testnet {
        req = req.header("x-simulated-trading", "1");
    }
    let resp = req
        .send()
        .await
        .map_err(|e| anyhow::anyhow!("OKX {} transport error: {}", path_and_query, e.without_url()))?;
    Ok((resp.status(), resp.text().await.unwrap_or_default()))
}

async fn send_bybit_signed_get(
    client: &Client,
    base: &str,
    path: &str,
    query_string: &str,
    q: &WalletBalanceQuery<'_>,
) -> Result<(reqwest::StatusCode, String)> {
    let ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
    let sig = sign_bybit_v5_request(
        q.api_secret.trim(),
        ts,
        q.api_key.trim(),
        BALANCE_RECV_WINDOW_MS,
        query_string,
    );
    let url = if query_string.trim().is_empty() {
        format!("{}{}", base.trim_end_matches('/'), path)
    } else {
        format!("{}{}?{}", base.trim_end_matches('/'), path, query_string)
    };
    let resp = client
        .get(&url)
        .header("X-BAPI-API-KEY", q.api_key.trim())
        .header("X-BAPI-SIGN", sig)
        .header("X-BAPI-TIMESTAMP", ts.to_string())
        .header("X-BAPI-RECV-WINDOW", BALANCE_RECV_WINDOW_MS.to_string())
        .send()
        .await
        .map_err(|e| anyhow::anyhow!("Bybit {} transport error: {}", path, e.without_url()))?;
    Ok((resp.status(), resp.text().await.unwrap_or_default()))
}

fn format_binance_error_hint(code: Option<i64>, raw: &str) -> String {
    match code {
        Some(BINANCE_ERR_INVALID_KEY_OR_IP) => format!(
            "{}（请确认 API Key 有效、已开启对应现货/合约权限，且 IP 白名单已放行当前服务器出口 IP）",
            raw
        ),
        Some(BINANCE_ERR_INVALID_SIGNATURE) => {
            format!("{}（API Secret 签名校验失败，请核对私钥是否复制完整且无多余空格）", raw)
        }
        Some(BINANCE_ERR_TIMESTAMP_DRIFT) => {
            format!("{}（服务器时钟偏移超出时间窗，请先点击『测速校准』）", raw)
        }
        _ => raw.to_string(),
    }
}

/// 严格故障闭合（Fail-Closed）解析通用权限 JSON 中的提币开关：仅在明确证明禁用提币时返回 `Ok(false)`。
pub fn parse_generic_withdraw_warning_fail_closed(val: &Value) -> std::result::Result<bool, &'static str> {
    let root = val.get("data").filter(|d| d.is_object()).unwrap_or(val);
    for bool_key in ["enableWithdrawals", "canWithdraw", "withdrawEnabled"] {
        if let Some(flag) = root
            .get(bool_key)
            .or_else(|| val.get(bool_key))
            .and_then(Value::as_bool)
        {
            return Ok(flag);
        }
    }
    if let Some(perms) = root
        .get("permissions")
        .or_else(|| val.get("permissions"))
        .and_then(Value::as_array)
    {
        let has_withdraw = perms.iter().any(|p| {
            p.as_str()
                .is_some_and(|s| s.to_ascii_lowercase().contains("withdraw"))
        });
        return Ok(has_withdraw);
    }
    if let Some(perm_str) = root
        .get("perm")
        .or_else(|| val.get("perm"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let has_withdraw = perm_str
            .split(',')
            .any(|tok| tok.trim().to_ascii_lowercase().contains("withdraw"));
        return Ok(has_withdraw);
    }
    Err("missing explicit withdrawal permission restriction metadata")
}

/// 严格故障闭合（Fail-Closed）解析 OKX `/api/v5/account/config` 响应中的 `perm` 字段。
pub fn parse_okx_withdraw_warning_fail_closed(val: &Value) -> (bool, String) {
    if val.get("code").and_then(Value::as_str) != Some("0") {
        return (
            true,
            "提币权限未通过安全核验（OKX /api/v5/account/config 返回非 0 状态，Fail-Closed）"
                .to_string(),
        );
    }
    let Some(perm) = val
        .get("data")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|item| item.get("perm"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return (
            true,
            "提币权限未通过安全核验（OKX /api/v5/account/config 缺少 perm 字段，Fail-Closed）"
                .to_string(),
        );
    };
    let has_withdraw = perm
        .split(',')
        .any(|tok| tok.trim().to_ascii_lowercase().contains("withdraw"));
    if has_withdraw {
        (
            true,
            format!("告警：API Key 包含提币权限 (perm={})", perm),
        )
    } else {
        (false, "零提币权限已核验".to_string())
    }
}

/// 严格故障闭合（Fail-Closed）解析 Bybit `/v5/user/query-api` 响应中的 `result.permissions.Wallet`。
pub fn parse_bybit_withdraw_warning_fail_closed(val: &Value) -> (bool, String) {
    if val.get("retCode").and_then(Value::as_i64) != Some(0) {
        return (
            true,
            "提币权限未通过安全核验（Bybit /v5/user/query-api retCode != 0，Fail-Closed）"
                .to_string(),
        );
    }
    let Some(perms_obj) = val
        .get("result")
        .and_then(|r| r.get("permissions"))
        .and_then(Value::as_object)
    else {
        return (
            true,
            "提币权限未通过安全核验（Bybit /v5/user/query-api 缺少 permissions，Fail-Closed）"
                .to_string(),
        );
    };
    if let Some(wallet_val) = perms_obj.get("Wallet") {
        let Some(wallet_arr) = wallet_val.as_array() else {
            return (
                true,
                "提币权限未通过安全核验（Bybit permissions.Wallet 格式非法，Fail-Closed）"
                    .to_string(),
            );
        };
        let has_withdraw = wallet_arr.iter().any(|item| {
            item.as_str()
                .is_some_and(|s| s.trim().to_ascii_lowercase().contains("withdraw"))
        });
        if has_withdraw {
            return (
                true,
                "告警：Bybit API Key 包含提币权限 (permissions.Wallet 含 Withdraw)".to_string(),
            );
        }
    }
    (false, "零提币权限已核验".to_string())
}

/// 严格故障闭合（Fail-Closed）探测 Binance `/sapi/v1/account/apiRestrictions` 的 `enableWithdrawals` 位：
/// 请求失败、非 2xx（含测试网不支持 SAPI）或缺少 `enableWithdrawals` 布尔字段时一律返回 `withdraw_enabled_warning = true`。
async fn probe_binance_withdraw_flag(
    client: &Client,
    spot_base: &str,
    q: &WalletBalanceQuery<'_>,
    offset_ms: i64,
) -> (bool, String) {
    let Ok((status, body)) = send_binance_signed_get(
        client,
        spot_base.trim_end_matches('/'),
        "/sapi/v1/account/apiRestrictions",
        q,
        offset_ms,
    )
    .await
    else {
        return (
            true,
            "提币权限未通过安全核验（Binance /sapi/v1/account/apiRestrictions 请求失败，Fail-Closed）"
                .to_string(),
        );
    };
    if !status.is_success() {
        return (
            true,
            format!(
                "提币权限未通过安全核验（Binance /sapi/v1/account/apiRestrictions HTTP {}，Fail-Closed）",
                status.as_u16()
            ),
        );
    }
    match serde_json::from_str::<Value>(&body)
        .ok()
        .and_then(|v| v.get("enableWithdrawals").and_then(Value::as_bool))
    {
        Some(false) => (false, "零提币权限已核验".to_string()),
        Some(true) => (
            true,
            "告警：Binance API Key 开启了提币权限 (enableWithdrawals=true)".to_string(),
        ),
        None => (
            true,
            "提币权限未通过安全核验（缺少 enableWithdrawals 字段，Fail-Closed）".to_string(),
        ),
    }
}

async fn probe_okx_withdraw_flag(
    client: &Client,
    okx_base: &str,
    q: &WalletBalanceQuery<'_>,
) -> (bool, String) {
    let Ok((status, body)) =
        send_okx_signed_get_at(client, okx_base, "/api/v5/account/config", q).await
    else {
        return (
            true,
            "提币权限未通过安全核验（OKX /api/v5/account/config 请求失败，Fail-Closed）"
                .to_string(),
        );
    };
    if !status.is_success() {
        return (
            true,
            format!(
                "提币权限未通过安全核验（OKX /api/v5/account/config HTTP {}，Fail-Closed）",
                status.as_u16()
            ),
        );
    }
    match serde_json::from_str::<Value>(&body) {
        Ok(val) => parse_okx_withdraw_warning_fail_closed(&val),
        Err(_) => (
            true,
            "提币权限未通过安全核验（OKX /api/v5/account/config JSON 解析失败，Fail-Closed）"
                .to_string(),
        ),
    }
}

async fn probe_bybit_withdraw_flag(
    client: &Client,
    bybit_base: &str,
    q: &WalletBalanceQuery<'_>,
) -> (bool, String) {
    let Ok((status, body)) =
        send_bybit_signed_get(client, bybit_base, "/v5/user/query-api", "", q).await
    else {
        return (
            true,
            "提币权限未通过安全核验（Bybit /v5/user/query-api 请求失败，Fail-Closed）".to_string(),
        );
    };
    if !status.is_success() {
        return (
            true,
            format!(
                "提币权限未通过安全核验（Bybit /v5/user/query-api HTTP {}，Fail-Closed）",
                status.as_u16()
            ),
        );
    }
    match serde_json::from_str::<Value>(&body) {
        Ok(val) => parse_bybit_withdraw_warning_fail_closed(&val),
        Err(_) => (
            true,
            "提币权限未通过安全核验（Bybit /v5/user/query-api JSON 解析失败，Fail-Closed）"
                .to_string(),
        ),
    }
}

async fn probe_astralx_withdraw_flag(
    client: &Client,
    astralx_base: &str,
    account_val: &Value,
    q: &WalletBalanceQuery<'_>,
    effective_secret: &str,
) -> (bool, String) {
    if let Ok(warn) = parse_generic_withdraw_warning_fail_closed(account_val) {
        return if warn {
            (true, "告警：AstralX API Key 包含提币权限".to_string())
        } else {
            (false, "零提币权限已核验".to_string())
        };
    }
    let ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
    let mut params = BTreeMap::new();
    params.insert("recvWindow".to_string(), BALANCE_RECV_WINDOW_MS.to_string());
    params.insert("timestamp".to_string(), ts.to_string());
    let (qs, sig) = sign_astralx_query(&params, effective_secret);
    let url = format!(
        "{}/openapi/apiRestrictions?{}&signature={}",
        astralx_base.trim_end_matches('/'),
        qs,
        sig
    );
    if let Ok(resp) = client
        .get(&url)
        .header("APIKEY-HEADER", q.api_key.trim())
        .send()
        .await
    {
        if resp.status().is_success() {
            if let Ok(v) = resp.json::<Value>().await {
                if let Ok(warn) = parse_generic_withdraw_warning_fail_closed(&v) {
                    return if warn {
                        (true, "告警：AstralX API Key 包含提币权限".to_string())
                    } else {
                        (false, "零提币权限已核验".to_string())
                    };
                }
            }
        }
    }
    (
        true,
        "提币权限未通过安全核验（AstralX 接口未返回明确禁用提币凭证，Fail-Closed）".to_string(),
    )
}

async fn probe_hotcoin_withdraw_flag(
    client: &Client,
    hotcoin_base: &str,
    balance_val: &Value,
    q: &WalletBalanceQuery<'_>,
) -> (bool, String) {
    if let Ok(warn) = parse_generic_withdraw_warning_fail_closed(balance_val) {
        return if warn {
            (true, "告警：Hotcoin API Key 包含提币权限".to_string())
        } else {
            (false, "零提币权限已核验".to_string())
        };
    }
    let base = hotcoin_base.trim_end_matches('/');
    let host = extract_host_from_base_url(base, "api.hotcoinfin.com");
    let adjusted = Utc::now() + chrono::Duration::milliseconds(q.clock_offset_ms);
    let ts_iso = adjusted.to_rfc3339_opts(SecondsFormat::Secs, true);
    let mut params = BTreeMap::new();
    params.insert("AccessKeyId".to_string(), q.api_key.trim().to_string());
    params.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    params.insert("SignatureVersion".to_string(), "2".to_string());
    params.insert("Timestamp".to_string(), ts_iso);
    let path = "/v1/apiKeyInfo";
    let (qq, sig_b64) = sign_hotcoin_v2("GET", &host, path, &params, q.api_secret.trim());
    let url = format!("{}{}?{}&Signature={}", base, path, qq, hotcoin_percent_encode(&sig_b64));
    if let Ok(resp) = client.get(&url).send().await {
        if resp.status().is_success() {
            if let Ok(v) = resp.json::<Value>().await {
                if let Ok(warn) = parse_generic_withdraw_warning_fail_closed(&v) {
                    return if warn {
                        (true, "告警：Hotcoin API Key 包含提币权限".to_string())
                    } else {
                        (false, "零提币权限已核验".to_string())
                    };
                }
            }
        }
    }
    (
        true,
        "提币权限未通过安全核验（Hotcoin 接口未返回明确禁用提币凭证，Fail-Closed）".to_string(),
    )
}

/// 轻量拉取单个实盘/测试网账户的交易所实时 VIP 档位与四维手续费率（不包含额外币对查询）。
/// 网络超时或鉴权异常时返回 `None`（Fail-Closed 保留上一轮有效费率）。
pub async fn fetch_exchange_account_fees(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
) -> Option<DetectedAccountFeeProfile> {
    fetch_exchange_account_fees_with_symbols(client, q, &[]).await
}

/// 结合活跃策略币对列表拉取账户基准费率与币对级精准覆盖项（支持 Binance / Bybit / OKX 异构币对与 0 费率稳定币识别）。
/// 网络超时或鉴权异常时返回 `None`（Fail-Closed 保留上一轮有效费率）。
pub async fn fetch_exchange_account_fees_with_symbols(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
    hint_symbols: &[String],
) -> Option<DetectedAccountFeeProfile> {
    if q.api_key.trim().is_empty() && q.api_secret.trim().is_empty() {
        return None;
    }
    let watch_symbols = build_fee_watch_symbols(hint_symbols);
    match q.exchange {
        ExchangeId::Binance => {
            fetch_binance_account_fees(client, q, hint_symbols, &watch_symbols).await
        }
        ExchangeId::Hyperliquid => fetch_hyperliquid_account_fees(client, q).await,
        ExchangeId::Okx => fetch_okx_account_fees(client, q, hint_symbols).await,
        ExchangeId::Bybit => fetch_bybit_account_fees(client, q, &watch_symbols).await,
        ExchangeId::Astralx => fetch_astralx_account_fees(client, q).await,
        ExchangeId::Hotcoin => Some(default_venue_fee_profile(ExchangeId::Hotcoin)),
    }
}

async fn fetch_binance_account_fees(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
    hint_symbols: &[String],
    watch_symbols: &[String],
) -> Option<DetectedAccountFeeProfile> {
    let spot_base = if q.is_testnet {
        "https://testnet.binance.vision"
    } else {
        "https://api.binance.com"
    };
    let perp_base = if q.is_testnet {
        "https://testnet.binancefuture.com"
    } else {
        "https://fapi.binance.com"
    };
    let now_ms = Utc::now().timestamp_millis();
    let (spot_comm_res, spot_acc_res, perp_comm_res, perp_acc_res, trade_fee_res) = tokio::join!(
        send_binance_signed_get_with_query(
            client,
            spot_base,
            "/api/v3/account/commission",
            "symbol=BTCUSDT",
            q,
            q.clock_offset_ms,
        ),
        send_binance_signed_get_with_query(
            client,
            spot_base,
            "/api/v3/account",
            "omitZeroBalances=true",
            q,
            q.clock_offset_ms,
        ),
        send_binance_signed_get_with_query(
            client,
            perp_base,
            "/fapi/v1/commissionRate",
            "symbol=BTCUSDT",
            q,
            q.clock_offset_ms,
        ),
        send_binance_signed_get(client, perp_base, "/fapi/v2/account", q, q.clock_offset_ms),
        async {
            if q.is_testnet {
                None
            } else {
                send_binance_signed_get(
                    client,
                    spot_base,
                    "/sapi/v1/asset/tradeFee",
                    q,
                    q.clock_offset_ms,
                )
                .await
                .ok()
            }
        }
    );
    let mut fees = default_venue_fee_profile(ExchangeId::Binance);
    let mut spot_from_api = false;
    let mut perp_from_api = false;

    if let Ok((st, body)) = spot_comm_res {
        if st.is_success() {
            if let Ok(v) = serde_json::from_str::<Value>(&body) {
                let (sm, st_fee, bnb_disc) = parse_binance_spot_commission(&v);
                if let Some(m) = sm {
                    fees.spot_maker_bps = Some(m);
                    spot_from_api = true;
                }
                if let Some(tk) = st_fee {
                    fees.spot_taker_bps = Some(tk);
                    spot_from_api = true;
                }
                if bnb_disc.is_some() {
                    fees.platform_token_fee_discount = bnb_disc;
                }
            }
        }
    }
    if !spot_from_api {
        if let Ok((st, body)) = spot_acc_res {
            if st.is_success() {
                if let Ok(v) = serde_json::from_str::<Value>(&body) {
                    let (sm, st_fee) = parse_binance_spot_fees(&v);
                    if let Some(m) = sm {
                        fees.spot_maker_bps = Some(m);
                        spot_from_api = true;
                    }
                    if let Some(tk) = st_fee {
                        fees.spot_taker_bps = Some(tk);
                        spot_from_api = true;
                    }
                }
            }
        }
    }

    let perp_acct_json = perp_acc_res
        .ok()
        .filter(|(st, _)| st.is_success())
        .and_then(|(_, b)| serde_json::from_str::<Value>(&b).ok());
    if let Ok((st, body)) = perp_comm_res {
        if st.is_success() {
            if let Ok(v) = serde_json::from_str::<Value>(&body) {
                let (tier, pm, pt) = parse_binance_perp_commission(&v, perp_acct_json.as_ref());
                if let Some(t) = tier {
                    fees.vip_tier = Some(t);
                }
                if let Some(m) = pm {
                    fees.perp_maker_bps = Some(m);
                    perp_from_api = true;
                }
                if let Some(tk) = pt {
                    fees.perp_taker_bps = Some(tk);
                    perp_from_api = true;
                }
            }
        }
    }

    if let Some((st, body)) = trade_fee_res {
        if st.is_success() {
            if let Ok(v) = serde_json::from_str::<Value>(&body) {
                let base_sm = fees.spot_maker_bps.unwrap_or(dec!(10.0));
                let base_st = fees.spot_taker_bps.unwrap_or(dec!(10.0));
                let spot_ovs =
                    parse_binance_trade_fee_list(&v, watch_symbols, base_sm, base_st, now_ms);
                fees.symbol_overrides.extend(spot_ovs);
                spot_from_api = true;
            }
        }
    }

    if perp_from_api {
        let base_pm = fees.perp_maker_bps.unwrap_or(dec!(2.0));
        let base_pt = fees.perp_taker_bps.unwrap_or(dec!(5.0));
        let extra_perp_syms: Vec<String> = hint_symbols
            .iter()
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty() && s != "BTC/USDT")
            .take(MAX_BINANCE_PERP_FEE_QUERIES)
            .collect();
        for sym in extra_perp_syms {
            let raw_sym = to_exchange_symbol(ExchangeId::Binance, &sym, InstrumentType::Perp);
            let query = format!("symbol={}", raw_sym);
            if let Ok((st, body)) = send_binance_signed_get_with_query(
                client,
                perp_base,
                "/fapi/v1/commissionRate",
                &query,
                q,
                q.clock_offset_ms,
            )
            .await
            {
                if st.is_success() {
                    if let Ok(v) = serde_json::from_str::<Value>(&body) {
                        let (_, pm_opt, pt_opt) = parse_binance_perp_commission(&v, None);
                        if let (Some(pm), Some(pt)) = (pm_opt, pt_opt) {
                            push_symbol_override_if_distinct(
                                &mut fees.symbol_overrides,
                                sym,
                                InstrumentType::Perp,
                                pm,
                                pt,
                                base_pm,
                                base_pt,
                                now_ms,
                            );
                        }
                    }
                }
            }
        }
    }

    if spot_from_api {
        fees.spot_fee_origin = FeeRateOrigin::ExchangeApi;
    }
    if perp_from_api {
        fees.perp_fee_origin = FeeRateOrigin::ExchangeApi;
    }
    if spot_from_api || perp_from_api {
        fees.source = "exchange_api".to_string();
        Some(fees)
    } else {
        None
    }
}

async fn fetch_hyperliquid_account_fees(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
) -> Option<DetectedAccountFeeProfile> {
    let user_addr = if !q.api_key.trim().is_empty() {
        normalize_eth_address(q.api_key.trim()).ok()?
    } else {
        HyperliquidEip712Signer::from_private_key_hex(q.api_secret.trim())
            .ok()?
            .address_hex()
            .to_string()
    };
    let base = if q.is_testnet {
        "https://api.hyperliquid-testnet.xyz"
    } else {
        "https://api.hyperliquid.xyz"
    };
    let info_url = format!("{}/info", base);
    let resp = client
        .post(&info_url)
        .json(&json!({ "type": "userFees", "user": user_addr }))
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let val = resp.json::<Value>().await.ok()?;
    let profile = parse_hyperliquid_user_fees(&val);
    (profile.source == "exchange_api").then_some(profile)
}

async fn fetch_okx_account_fees(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
    hint_symbols: &[String],
) -> Option<DetectedAccountFeeProfile> {
    let now_ms = Utc::now().timestamp_millis();
    let (spot_fee_res, perp_fee_res, usdc_fee_res) = tokio::join!(
        send_okx_signed_get(
            client,
            "/api/v5/account/trade-fee?instType=SPOT&instId=BTC-USDT",
            q,
        ),
        send_okx_signed_get(
            client,
            "/api/v5/account/trade-fee?instType=SWAP&instFamily=BTC-USDT",
            q,
        ),
        send_okx_signed_get(
            client,
            "/api/v5/account/trade-fee?instType=SPOT&instId=USDC-USDT",
            q,
        ),
    );
    let mut fees = default_venue_fee_profile(ExchangeId::Okx);
    let mut spot_from_api = false;
    let mut perp_from_api = false;
    if let Ok((st, b)) = spot_fee_res {
        if st.is_success() {
            if let Ok(v) = serde_json::from_str::<Value>(&b) {
                let (tier, sm, st_fee) = parse_okx_trade_fee(&v);
                if let Some(t) = tier {
                    fees.vip_tier = Some(t);
                    spot_from_api = true;
                }
                if let Some(m) = sm {
                    fees.spot_maker_bps = Some(m);
                    spot_from_api = true;
                }
                if let Some(tk) = st_fee {
                    fees.spot_taker_bps = Some(tk);
                    spot_from_api = true;
                }
            }
        }
    }
    if let Ok((st, b)) = perp_fee_res {
        if st.is_success() {
            if let Ok(v) = serde_json::from_str::<Value>(&b) {
                let (tier, pm, pt) = parse_okx_trade_fee(&v);
                if let Some(t) = tier {
                    fees.vip_tier = Some(t);
                    perp_from_api = true;
                }
                if let Some(m) = pm {
                    fees.perp_maker_bps = Some(m);
                    perp_from_api = true;
                }
                if let Some(tk) = pt {
                    fees.perp_taker_bps = Some(tk);
                    perp_from_api = true;
                }
            }
        }
    }
    let base_sm = fees.spot_maker_bps.unwrap_or(dec!(8.0));
    let base_st = fees.spot_taker_bps.unwrap_or(dec!(10.0));
    let base_pm = fees.perp_maker_bps.unwrap_or(dec!(2.0));
    let base_pt = fees.perp_taker_bps.unwrap_or(dec!(5.0));

    if let Ok((st, b)) = usdc_fee_res {
        if st.is_success() {
            if let Ok(v) = serde_json::from_str::<Value>(&b) {
                let (_, m_opt, t_opt) = parse_okx_trade_fee(&v);
                if let (Some(m), Some(t)) = (m_opt, t_opt) {
                    push_symbol_override_if_distinct(
                        &mut fees.symbol_overrides,
                        "USDC/USDT".to_string(),
                        InstrumentType::Spot,
                        m,
                        t,
                        base_sm,
                        base_st,
                        now_ms,
                    );
                }
            }
        }
    }

    let extra_syms: Vec<String> = hint_symbols
        .iter()
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty() && s != "BTC/USDT" && s != "USDC/USDT")
        .take(MAX_OKX_ACTIVE_FEE_QUERIES)
        .collect();
    for sym in extra_syms {
        tokio::time::sleep(std::time::Duration::from_millis(OKX_FEE_QUERY_SPACING_MS)).await;
        let inst_id = to_exchange_symbol(ExchangeId::Okx, &sym, InstrumentType::Spot);
        let spot_path = format!("/api/v5/account/trade-fee?instType=SPOT&instId={}", inst_id);
        let swap_path = format!("/api/v5/account/trade-fee?instType=SWAP&instFamily={}", inst_id);
        let (sp_res, sw_res) = tokio::join!(
            send_okx_signed_get(client, &spot_path, q),
            send_okx_signed_get(client, &swap_path, q),
        );
        if let Ok((st, b)) = sp_res {
            if st.is_success() {
                if let Ok(v) = serde_json::from_str::<Value>(&b) {
                    let (_, m_opt, t_opt) = parse_okx_trade_fee(&v);
                    if let (Some(m), Some(t)) = (m_opt, t_opt) {
                        push_symbol_override_if_distinct(
                            &mut fees.symbol_overrides,
                            sym.clone(),
                            InstrumentType::Spot,
                            m,
                            t,
                            base_sm,
                            base_st,
                            now_ms,
                        );
                    }
                }
            }
        }
        if let Ok((st, b)) = sw_res {
            if st.is_success() {
                if let Ok(v) = serde_json::from_str::<Value>(&b) {
                    let (_, m_opt, t_opt) = parse_okx_trade_fee(&v);
                    if let (Some(m), Some(t)) = (m_opt, t_opt) {
                        push_symbol_override_if_distinct(
                            &mut fees.symbol_overrides,
                            sym.clone(),
                            InstrumentType::Perp,
                            m,
                            t,
                            base_pm,
                            base_pt,
                            now_ms,
                        );
                    }
                }
            }
        }
    }

    if spot_from_api {
        fees.spot_fee_origin = FeeRateOrigin::ExchangeApi;
    }
    if perp_from_api {
        fees.perp_fee_origin = FeeRateOrigin::ExchangeApi;
    }
    if spot_from_api || perp_from_api {
        fees.source = "exchange_api".to_string();
        Some(fees)
    } else {
        None
    }
}

async fn fetch_bybit_account_fees(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
    watch_symbols: &[String],
) -> Option<DetectedAccountFeeProfile> {
    let base = if q.is_testnet {
        "https://api-testnet.bybit.com"
    } else {
        "https://api.bybit.com"
    };
    let now_ms = Utc::now().timestamp_millis();
    let (spot_fee_res, perp_fee_res) = tokio::join!(
        send_bybit_signed_get(
            client,
            base,
            "/v5/account/fee-rate",
            "category=spot",
            q,
        ),
        send_bybit_signed_get(
            client,
            base,
            "/v5/account/fee-rate",
            "category=linear",
            q,
        ),
    );
    let mut fees = default_venue_fee_profile(ExchangeId::Bybit);
    let mut spot_from_api = false;
    let mut perp_from_api = false;
    if let Ok((st, b)) = spot_fee_res {
        if st.is_success() {
            if let Ok(v) = serde_json::from_str::<Value>(&b) {
                let (base_opt, ovs) =
                    parse_bybit_fee_rate_list(&v, InstrumentType::Spot, watch_symbols, now_ms);
                if let Some((m, tk)) = base_opt {
                    fees.spot_maker_bps = Some(m);
                    fees.spot_taker_bps = Some(tk);
                    spot_from_api = true;
                }
                fees.symbol_overrides.extend(ovs);
            }
        }
    }
    if let Ok((st, b)) = perp_fee_res {
        if st.is_success() {
            if let Ok(v) = serde_json::from_str::<Value>(&b) {
                let (base_opt, ovs) =
                    parse_bybit_fee_rate_list(&v, InstrumentType::Perp, watch_symbols, now_ms);
                if let Some((m, tk)) = base_opt {
                    fees.perp_maker_bps = Some(m);
                    fees.perp_taker_bps = Some(tk);
                    perp_from_api = true;
                }
                fees.symbol_overrides.extend(ovs);
            }
        }
    }
    if spot_from_api {
        fees.spot_fee_origin = FeeRateOrigin::ExchangeApi;
    }
    if perp_from_api {
        fees.perp_fee_origin = FeeRateOrigin::ExchangeApi;
    }
    if spot_from_api || perp_from_api {
        fees.source = "exchange_api".to_string();
        Some(fees)
    } else {
        None
    }
}

async fn fetch_astralx_account_fees(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
) -> Option<DetectedAccountFeeProfile> {
    let ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
    let mut params = BTreeMap::new();
    params.insert("recvWindow".to_string(), BALANCE_RECV_WINDOW_MS.to_string());
    params.insert("timestamp".to_string(), ts.to_string());
    let effective_secret = if q.api_secret.trim().is_empty() {
        q.api_key.trim()
    } else {
        q.api_secret.trim()
    };
    let (qs, sig) = sign_astralx_query(&params, effective_secret);
    let url = format!("https://www.astralx.com/openapi/account?{}&signature={}", qs, sig);
    let resp = client
        .get(&url)
        .header("APIKEY-HEADER", q.api_key.trim())
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let val = resp.json::<Value>().await.ok()?;
    let mut fees = default_venue_fee_profile(ExchangeId::Astralx);
    let mut spot_from_api = false;
    if let Some(m) = parse_opt_decimal(val.get("makerCommission")) {
        fees.spot_maker_bps = Some(rate_to_bps(m));
        spot_from_api = true;
    }
    if let Some(tk) = parse_opt_decimal(val.get("takerCommission")) {
        fees.spot_taker_bps = Some(rate_to_bps(tk));
        spot_from_api = true;
    }
    if spot_from_api {
        fees.spot_fee_origin = FeeRateOrigin::ExchangeApi;
        fees.source = "exchange_api".to_string();
        Some(fees)
    } else {
        None
    }
}

async fn verify_binance_credentials(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
    endpoints: &VenueVerifyEndpoints,
    started: Instant,
) -> CredentialVerifyReport {
    let spot_base = endpoints.binance_spot_base.trim_end_matches('/');
    let perp_base = endpoints.binance_perp_base.trim_end_matches('/');
    let (spot_res, perp_res, comm_res, (withdraw_warn, withdraw_note)) = tokio::join!(
        send_binance_signed_get(client, spot_base, "/api/v3/account", q, q.clock_offset_ms),
        send_binance_signed_get(client, perp_base, "/fapi/v2/balance", q, q.clock_offset_ms),
        send_binance_signed_get_with_query(
            client,
            perp_base,
            "/fapi/v1/commissionRate",
            "symbol=BTCUSDT",
            q,
            q.clock_offset_ms,
        ),
        probe_binance_withdraw_flag(client, spot_base, q, q.clock_offset_ms),
    );
    let latency_ms = (started.elapsed().as_millis() as u64).max(1);

    let mut balances = HashMap::new();
    let mut fees = default_venue_fee_profile(ExchangeId::Binance);
    let mut spot_fees_from_api = false;
    let mut perp_fees_from_api = false;
    let spot_is_err = spot_res.is_err();
    let perp_is_err = perp_res.is_err();
    let (spot_ready, spot_note) = match spot_res {
        Ok((st, body)) if st.is_success() => {
            if let Ok(v) = serde_json::from_str::<Value>(&body) {
                parse_binance_spot_balances(&v, &mut balances);
                let (sm, st_fee) = parse_binance_spot_fees(&v);
                if let Some(m) = sm {
                    fees.spot_maker_bps = Some(m);
                    spot_fees_from_api = true;
                }
                if let Some(tk) = st_fee {
                    fees.spot_taker_bps = Some(tk);
                    spot_fees_from_api = true;
                }
            }
            (true, "现货权限正常".to_string())
        }
        Ok((st, body)) => {
            let (code, msg) = extract_exchange_api_error(st, &body);
            (false, format!("现货受限: {}", format_binance_error_hint(code, &msg)))
        }
        Err(e) => (false, format!("现货网络异常: {}", e)),
    };
    let (perp_ready, perp_note) = match perp_res {
        Ok((st, body)) if st.is_success() => {
            if let Ok(v) = serde_json::from_str::<Value>(&body) {
                parse_binance_futures_balances(&v, &mut balances);
            }
            (true, "U本位永续合约权限正常".to_string())
        }
        Ok((st, body)) => {
            let (code, msg) = extract_exchange_api_error(st, &body);
            (
                false,
                format!("U本位合约受限: {}", format_binance_error_hint(code, &msg)),
            )
        }
        Err(e) => (false, format!("U本位合约网络异常: {}", e)),
    };

    if perp_ready {
        if let Ok((st, body)) = comm_res {
            if st.is_success() {
                if let Ok(v) = serde_json::from_str::<Value>(&body) {
                    let (tier, pm, pt) = parse_binance_perp_commission(&v, None);
                    if let Some(t) = tier {
                        fees.vip_tier = Some(t);
                    }
                    if let Some(m) = pm {
                        fees.perp_maker_bps = Some(m);
                        perp_fees_from_api = true;
                    }
                    if let Some(tk) = pt {
                        fees.perp_taker_bps = Some(tk);
                        perp_fees_from_api = true;
                    }
                }
            }
        }
    }
    if spot_fees_from_api {
        fees.spot_fee_origin = FeeRateOrigin::ExchangeApi;
    }
    if perp_fees_from_api {
        fees.perp_fee_origin = FeeRateOrigin::ExchangeApi;
    }
    if spot_fees_from_api || perp_fees_from_api {
        fees.source = "exchange_api".to_string();
    }

    if !spot_ready && !perp_ready {
        if spot_is_err && perp_is_err {
            return CredentialVerifyReport::failed_with_outcome(
                q,
                latency_ms,
                CredentialVerifyOutcome::TransportUnreachable,
                "Binance 接口连接超时",
                format!("{}；{}", perp_note, spot_note),
            );
        }
        return CredentialVerifyReport::failed(
            q,
            latency_ms,
            "Binance 密钥鉴权失败",
            format!("{}；{}", perp_note, spot_note),
        );
    }
    let bal_summary = format_verified_balance_summary(&balances);
    let summary = match (spot_ready, perp_ready) {
        (true, true) => "Binance 密钥验证通过（现货 + U本位合约均就绪）",
        (false, true) => "Binance 密钥验证通过（U本位合约就绪，现货未启用）",
        (true, false) => "Binance 现货通过，但 U本位合约未开通（请在币安勾选允许合约）",
        (false, false) => unreachable!(),
    };
    CredentialVerifyReport {
        exchange: q.exchange,
        environment: env_tag(q.is_testnet),
        outcome: CredentialVerifyOutcome::Verified,
        authenticated: true,
        spot_ready,
        perp_ready,
        withdraw_enabled_warning: withdraw_warn,
        latency_ms,
        balance_summary: bal_summary.clone(),
        balances,
        summary: summary.to_string(),
        detail: format!(
            "{} · {} · {} · 资产: {}",
            perp_note, spot_note, withdraw_note, bal_summary
        ),
        detected_fees: Some(fees),
    }
}

async fn verify_hyperliquid_credentials(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
    endpoints: &VenueVerifyEndpoints,
    started: Instant,
) -> CredentialVerifyReport {
    let signer = match HyperliquidEip712Signer::from_private_key_hex(q.api_secret.trim()) {
        Ok(s) => s,
        Err(e) => {
            return CredentialVerifyReport::failed(
                q,
                started.elapsed().as_millis() as u64,
                "Hyperliquid 私钥格式错误",
                format!("API Secret 不是有效的 64 位十六进制私钥: {}", e),
            );
        }
    };
    let agent_addr = normalize_eth_address(signer.address_hex())
        .unwrap_or_else(|_| signer.address_hex().to_string());
    let has_explicit_master_addr = !q.api_key.trim().is_empty();
    let user_addr = if !has_explicit_master_addr {
        agent_addr.clone()
    } else {
        match normalize_eth_address(q.api_key.trim()) {
            Ok(a) => a,
            Err(e) => {
                return CredentialVerifyReport::failed(
                    q,
                    started.elapsed().as_millis() as u64,
                    "Hyperliquid 主钱包地址格式错误",
                    format!("API Key 请填写 42 位 0x 开头的以太坊/Arbitrum 主钱包地址: {}", e),
                );
            }
        }
    };
    // Hyperliquid L1 提币权限核验：签名私钥推导地址等于主钱包地址（或未分离主钱包地址）即为具备 L1 提币权限的主私钥！
    let is_l1_master_key =
        !has_explicit_master_addr || user_addr.eq_ignore_ascii_case(&agent_addr);
    let withdraw_note = if is_l1_master_key {
        "告警：签名私钥推导地址等于主账户地址，属于具备 L1 提币权限的主私钥"
    } else {
        "零提币权限已核验（API Wallet 子私钥无 L1 提币权限）"
    };

    let base = endpoints.hyperliquid_base.trim_end_matches('/');
    let info_url = format!("{}/info", base);
    let agent_note = match verify_hyperliquid_agent_authorization(
        client,
        &info_url,
        &user_addr,
        &agent_addr,
    )
    .await
    {
        Ok(note) => note,
        Err(err) => {
            if is_transport_or_gateway_error(&err) {
                return CredentialVerifyReport::failed_with_outcome(
                    q,
                    (started.elapsed().as_millis() as u64).max(1),
                    CredentialVerifyOutcome::TransportUnreachable,
                    "Hyperliquid 接口连接超时",
                    err.to_string(),
                );
            }
            return CredentialVerifyReport::failed(
                q,
                (started.elapsed().as_millis() as u64).max(1),
                "Hyperliquid 子钱包未授权或已过期",
                err.to_string(),
            );
        }
    };
    let normalized_q = WalletBalanceQuery {
        exchange: q.exchange,
        is_testnet: q.is_testnet,
        api_key: &user_addr,
        api_secret: q.api_secret.trim(),
        passphrase: q.passphrase,
        clock_offset_ms: q.clock_offset_ms,
    };
    match fetch_hyperliquid_wallet_balances_at(client, base, &normalized_q).await {
        Ok(balances) => {
            let detected_fees = match client
                .post(&info_url)
                .json(&json!({ "type": "userFees", "user": user_addr }))
                .send()
                .await
            {
                Ok(r) if r.status().is_success() => r
                    .json::<Value>()
                    .await
                    .map(|v| parse_hyperliquid_user_fees(&v))
                    .unwrap_or_else(|_| default_venue_fee_profile(ExchangeId::Hyperliquid)),
                _ => default_venue_fee_profile(ExchangeId::Hyperliquid),
            };
            let latency_ms = (started.elapsed().as_millis() as u64).max(1);
            let bal_summary = format_verified_balance_summary(&balances);
            CredentialVerifyReport {
                exchange: q.exchange,
                environment: env_tag(q.is_testnet),
                outcome: CredentialVerifyOutcome::Verified,
                authenticated: true,
                spot_ready: true,
                perp_ready: true,
                withdraw_enabled_warning: is_l1_master_key,
                latency_ms,
                balance_summary: bal_summary.clone(),
                balances,
                summary: "Hyperliquid 密钥与链上交易授权验证通过".to_string(),
                detail: format!(
                    "主钱包 {} · {} · {} · 资产: {}",
                    shorten_eth_addr(&user_addr),
                    agent_note,
                    withdraw_note,
                    bal_summary
                ),
                detected_fees: Some(detected_fees),
            }
        }
        Err(err) if is_transport_or_gateway_error(&err) => {
            CredentialVerifyReport::failed_with_outcome(
                q,
                (started.elapsed().as_millis() as u64).max(1),
                CredentialVerifyOutcome::TransportUnreachable,
                "Hyperliquid 接口连接超时",
                err.to_string(),
            )
        }
        Err(err) => CredentialVerifyReport::failed(
            q,
            (started.elapsed().as_millis() as u64).max(1),
            "Hyperliquid 账户状态查询失败",
            err.to_string(),
        ),
    }
}

async fn verify_okx_credentials(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
    endpoints: &VenueVerifyEndpoints,
    started: Instant,
) -> CredentialVerifyReport {
    let okx_base = endpoints.okx_base.trim_end_matches('/');
    let path = "/api/v5/account/balance";
    let (status, body) = match send_okx_signed_get_at(client, okx_base, path, q).await {
        Ok(r) => r,
        Err(e) => {
            return CredentialVerifyReport::failed_with_outcome(
                q,
                (started.elapsed().as_millis() as u64).max(1),
                CredentialVerifyOutcome::TransportUnreachable,
                "OKX 网络连接超时",
                e.to_string(),
            );
        }
    };
    let latency_ms = (started.elapsed().as_millis() as u64).max(1);
    if let Ok(val) = serde_json::from_str::<Value>(&body) {
        if let Ok(balances) = parse_okx_balances(&val) {
            if status.is_success() {
                let (spot_fee_res, perp_fee_res, (withdraw_warn, withdraw_note)) = tokio::join!(
                    send_okx_signed_get_at(
                        client,
                        okx_base,
                        "/api/v5/account/trade-fee?instType=SPOT&instId=BTC-USDT",
                        q,
                    ),
                    send_okx_signed_get_at(
                        client,
                        okx_base,
                        "/api/v5/account/trade-fee?instType=SWAP&instFamily=BTC-USDT",
                        q,
                    ),
                    probe_okx_withdraw_flag(client, okx_base, q),
                );
                let mut fees = default_venue_fee_profile(ExchangeId::Okx);
                let mut spot_fees_from_api = false;
                let mut perp_fees_from_api = false;
                if let Ok((st, b)) = spot_fee_res {
                    if st.is_success() {
                        if let Ok(v) = serde_json::from_str::<Value>(&b) {
                            let (tier, sm, st_fee) = parse_okx_trade_fee(&v);
                            if let Some(t) = tier {
                                fees.vip_tier = Some(t);
                                spot_fees_from_api = true;
                            }
                            if let Some(m) = sm {
                                fees.spot_maker_bps = Some(m);
                                spot_fees_from_api = true;
                            }
                            if let Some(tk) = st_fee {
                                fees.spot_taker_bps = Some(tk);
                                spot_fees_from_api = true;
                            }
                        }
                    }
                }
                if let Ok((st, b)) = perp_fee_res {
                    if st.is_success() {
                        if let Ok(v) = serde_json::from_str::<Value>(&b) {
                            let (tier, pm, pt) = parse_okx_trade_fee(&v);
                            if let Some(t) = tier {
                                fees.vip_tier = Some(t);
                                perp_fees_from_api = true;
                            }
                            if let Some(m) = pm {
                                fees.perp_maker_bps = Some(m);
                                perp_fees_from_api = true;
                            }
                            if let Some(tk) = pt {
                                fees.perp_taker_bps = Some(tk);
                                perp_fees_from_api = true;
                            }
                        }
                    }
                }
                if spot_fees_from_api {
                    fees.spot_fee_origin = FeeRateOrigin::ExchangeApi;
                }
                if perp_fees_from_api {
                    fees.perp_fee_origin = FeeRateOrigin::ExchangeApi;
                }
                if spot_fees_from_api || perp_fees_from_api {
                    fees.source = "exchange_api".to_string();
                }
                let bal_summary = format_verified_balance_summary(&balances);
                return CredentialVerifyReport {
                    exchange: q.exchange,
                    environment: env_tag(q.is_testnet),
                    outcome: CredentialVerifyOutcome::Verified,
                    authenticated: true,
                    spot_ready: true,
                    perp_ready: true,
                    withdraw_enabled_warning: withdraw_warn,
                    latency_ms,
                    balance_summary: bal_summary.clone(),
                    balances,
                    summary: "OKX 统一账户密钥验证通过".to_string(),
                    detail: format!(
                        "现货与永续合约权限正常 · {} · 资产: {}",
                        withdraw_note, bal_summary
                    ),
                    detected_fees: Some(fees),
                };
            }
        }
    }
    let (_, msg) = extract_exchange_api_error(status, &body);
    let outcome = classify_http_failure_outcome(status, &body);
    let summary = if outcome == CredentialVerifyOutcome::TransportUnreachable {
        "OKX 网关暂不可达"
    } else {
        "OKX 密钥鉴权失败"
    };
    CredentialVerifyReport::failed_with_outcome(
        q,
        latency_ms,
        outcome,
        summary,
        format!("{}（请核对 Key / Secret / Passphrase 及 IP 白名单）", msg),
    )
}

async fn send_bybit_balance_request(
    client: &Client,
    base: &str,
    account_type: &str,
    q: &WalletBalanceQuery<'_>,
) -> Result<(reqwest::StatusCode, String)> {
    let payload = format!("accountType={}", account_type);
    let ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
    let sig = sign_bybit_v5_request(
        q.api_secret.trim(),
        ts,
        q.api_key.trim(),
        BALANCE_RECV_WINDOW_MS,
        &payload,
    );
    let url = format!("{}/v5/account/wallet-balance?{}", base, payload);
    let resp = client
        .get(&url)
        .header("X-BAPI-API-KEY", q.api_key.trim())
        .header("X-BAPI-SIGN", sig)
        .header("X-BAPI-TIMESTAMP", ts.to_string())
        .header("X-BAPI-RECV-WINDOW", BALANCE_RECV_WINDOW_MS.to_string())
        .send()
        .await?;
    Ok((resp.status(), resp.text().await.unwrap_or_default()))
}

async fn verify_bybit_credentials(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
    endpoints: &VenueVerifyEndpoints,
    started: Instant,
) -> CredentialVerifyReport {
    let base = endpoints.bybit_base.trim_end_matches('/');
    let (mut status, mut body) = match send_bybit_balance_request(client, base, "UNIFIED", q).await {
        Ok(res) => res,
        Err(e) => {
            return CredentialVerifyReport::failed_with_outcome(
                q,
                (started.elapsed().as_millis() as u64).max(1),
                CredentialVerifyOutcome::TransportUnreachable,
                "Bybit 网络连接超时",
                e.to_string(),
            );
        }
    };
    let (code_opt, _) = extract_exchange_api_error(status, &body);
    if code_opt == Some(BYBIT_RET_UNIFIED_MISMATCH) {
        if let Ok(fallback) = send_bybit_balance_request(client, base, "CONTRACT", q).await {
            status = fallback.0;
            body = fallback.1;
        }
    }
    let latency_ms = (started.elapsed().as_millis() as u64).max(1);
    if let Ok(val) = serde_json::from_str::<Value>(&body) {
        if let Ok(balances) = parse_bybit_balances(&val) {
            if status.is_success() {
                let (spot_fee_res, perp_fee_res, (withdraw_warn, withdraw_note)) = tokio::join!(
                    send_bybit_signed_get(
                        client,
                        base,
                        "/v5/account/fee-rate",
                        "category=spot&symbol=BTCUSDT",
                        q,
                    ),
                    send_bybit_signed_get(
                        client,
                        base,
                        "/v5/account/fee-rate",
                        "category=linear&symbol=BTCUSDT",
                        q,
                    ),
                    probe_bybit_withdraw_flag(client, base, q),
                );
                let mut fees = default_venue_fee_profile(ExchangeId::Bybit);
                let mut spot_fees_from_api = false;
                let mut perp_fees_from_api = false;
                if let Ok((st, b)) = spot_fee_res {
                    if st.is_success() {
                        if let Ok(v) = serde_json::from_str::<Value>(&b) {
                            let (sm, st_fee) = parse_bybit_fee_rate(&v);
                            if let Some(m) = sm {
                                fees.spot_maker_bps = Some(m);
                                spot_fees_from_api = true;
                            }
                            if let Some(tk) = st_fee {
                                fees.spot_taker_bps = Some(tk);
                                spot_fees_from_api = true;
                            }
                        }
                    }
                }
                if let Ok((st, b)) = perp_fee_res {
                    if st.is_success() {
                        if let Ok(v) = serde_json::from_str::<Value>(&b) {
                            let (pm, pt) = parse_bybit_fee_rate(&v);
                            if let Some(m) = pm {
                                fees.perp_maker_bps = Some(m);
                                perp_fees_from_api = true;
                            }
                            if let Some(tk) = pt {
                                fees.perp_taker_bps = Some(tk);
                                perp_fees_from_api = true;
                            }
                        }
                    }
                }
                if spot_fees_from_api {
                    fees.spot_fee_origin = FeeRateOrigin::ExchangeApi;
                }
                if perp_fees_from_api {
                    fees.perp_fee_origin = FeeRateOrigin::ExchangeApi;
                }
                if spot_fees_from_api || perp_fees_from_api {
                    fees.source = "exchange_api".to_string();
                }
                let bal_summary = format_verified_balance_summary(&balances);
                return CredentialVerifyReport {
                    exchange: q.exchange,
                    environment: env_tag(q.is_testnet),
                    outcome: CredentialVerifyOutcome::Verified,
                    authenticated: true,
                    spot_ready: true,
                    perp_ready: true,
                    withdraw_enabled_warning: withdraw_warn,
                    latency_ms,
                    balance_summary: bal_summary.clone(),
                    balances,
                    summary: "Bybit V5 密钥验证通过".to_string(),
                    detail: format!(
                        "现货与永续合约权限正常 · {} · 资产: {}",
                        withdraw_note, bal_summary
                    ),
                    detected_fees: Some(fees),
                };
            }
        }
    }
    let (_, msg) = extract_exchange_api_error(status, &body);
    let outcome = classify_http_failure_outcome(status, &body);
    let summary = if outcome == CredentialVerifyOutcome::TransportUnreachable {
        "Bybit 网关暂不可达"
    } else {
        "Bybit 密钥鉴权失败"
    };
    CredentialVerifyReport::failed_with_outcome(
        q,
        latency_ms,
        outcome,
        summary,
        format!("{}（请核对 API Key / Secret 及 IP 白名单）", msg),
    )
}

async fn verify_astralx_credentials(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
    endpoints: &VenueVerifyEndpoints,
    started: Instant,
) -> CredentialVerifyReport {
    let astralx_base = endpoints.astralx_base.trim_end_matches('/');
    let ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
    let mut params = BTreeMap::new();
    params.insert("recvWindow".to_string(), BALANCE_RECV_WINDOW_MS.to_string());
    params.insert("timestamp".to_string(), ts.to_string());
    let effective_secret = if q.api_secret.trim().is_empty() {
        q.api_key.trim()
    } else {
        q.api_secret.trim()
    };
    let (qs, sig) = sign_astralx_query(&params, effective_secret);
    let url = format!("{}/openapi/account?{}&signature={}", astralx_base, qs, sig);
    let resp = match client
        .get(&url)
        .header("APIKEY-HEADER", q.api_key.trim())
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            return CredentialVerifyReport::failed_with_outcome(
                q,
                (started.elapsed().as_millis() as u64).max(1),
                CredentialVerifyOutcome::TransportUnreachable,
                "AstralX 网络连接超时",
                e.without_url().to_string(),
            );
        }
    };
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    let latency_ms = (started.elapsed().as_millis() as u64).max(1);
    if let Ok(val) = serde_json::from_str::<Value>(&body) {
        if let Ok(balances) = parse_astralx_balances(&val) {
            if status.is_success() {
                let (withdraw_warn, withdraw_note) =
                    probe_astralx_withdraw_flag(client, astralx_base, &val, q, effective_secret)
                        .await;
                let mut fees = default_venue_fee_profile(ExchangeId::Astralx);
                let mut spot_fees_from_api = false;
                if let Some(m) = parse_opt_decimal(val.get("makerCommission")) {
                    fees.spot_maker_bps = Some(rate_to_bps(m));
                    spot_fees_from_api = true;
                }
                if let Some(tk) = parse_opt_decimal(val.get("takerCommission")) {
                    fees.spot_taker_bps = Some(rate_to_bps(tk));
                    spot_fees_from_api = true;
                }
                if spot_fees_from_api {
                    fees.spot_fee_origin = FeeRateOrigin::ExchangeApi;
                    fees.source = "exchange_api".to_string();
                }
                let bal_summary = format_verified_balance_summary(&balances);
                return CredentialVerifyReport {
                    exchange: q.exchange,
                    environment: env_tag(q.is_testnet),
                    outcome: CredentialVerifyOutcome::Verified,
                    authenticated: true,
                    spot_ready: true,
                    perp_ready: true,
                    withdraw_enabled_warning: withdraw_warn,
                    latency_ms,
                    balance_summary: bal_summary.clone(),
                    balances,
                    summary: "AstralX OpenAPI 密钥验证通过".to_string(),
                    detail: format!("账户鉴权正常 · {} · 资产: {}", withdraw_note, bal_summary),
                    detected_fees: Some(fees),
                };
            }
        }
    }
    let (_, msg) = extract_exchange_api_error(status, &body);
    let outcome = classify_http_failure_outcome(status, &body);
    let summary = if outcome == CredentialVerifyOutcome::TransportUnreachable {
        "AstralX 网关暂不可达"
    } else {
        "AstralX 密钥鉴权失败"
    };
    CredentialVerifyReport::failed_with_outcome(
        q,
        latency_ms,
        outcome,
        summary,
        format!("{}（请确认 API Key 有效且 IP 白名单已放行）", msg),
    )
}

async fn verify_hotcoin_credentials(
    client: &Client,
    q: &WalletBalanceQuery<'_>,
    endpoints: &VenueVerifyEndpoints,
    started: Instant,
) -> CredentialVerifyReport {
    let hotcoin_base = endpoints.hotcoin_base.trim_end_matches('/');
    let host = extract_host_from_base_url(hotcoin_base, "api.hotcoinfin.com");
    let adjusted = Utc::now() + chrono::Duration::milliseconds(q.clock_offset_ms);
    let ts_iso = adjusted.to_rfc3339_opts(SecondsFormat::Secs, true);
    let mut params = BTreeMap::new();
    params.insert("AccessKeyId".to_string(), q.api_key.trim().to_string());
    params.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    params.insert("SignatureVersion".to_string(), "2".to_string());
    params.insert("Timestamp".to_string(), ts_iso);
    let path = "/v1/balance";
    let (canonical_query, sig_b64) =
        sign_hotcoin_v2("GET", &host, path, &params, q.api_secret.trim());
    let url = format!(
        "{}{}?{}&Signature={}",
        hotcoin_base,
        path,
        canonical_query,
        hotcoin_percent_encode(&sig_b64)
    );
    let resp = match client.get(&url).send().await {
        Ok(r) => r,
        Err(e) => {
            return CredentialVerifyReport::failed_with_outcome(
                q,
                (started.elapsed().as_millis() as u64).max(1),
                CredentialVerifyOutcome::TransportUnreachable,
                "Hotcoin 网络连接超时",
                e.without_url().to_string(),
            );
        }
    };
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    let latency_ms = (started.elapsed().as_millis() as u64).max(1);
    if let Ok(val) = serde_json::from_str::<Value>(&body) {
        if let Ok(balances) = parse_hotcoin_balances(&val) {
            if status.is_success() {
                let (withdraw_warn, withdraw_note) =
                    probe_hotcoin_withdraw_flag(client, hotcoin_base, &val, q).await;
                let bal_summary = format_verified_balance_summary(&balances);
                return CredentialVerifyReport {
                    exchange: q.exchange,
                    environment: env_tag(q.is_testnet),
                    outcome: CredentialVerifyOutcome::Verified,
                    authenticated: true,
                    spot_ready: true,
                    perp_ready: true,
                    withdraw_enabled_warning: withdraw_warn,
                    latency_ms,
                    balance_summary: bal_summary.clone(),
                    balances,
                    summary: "Hotcoin 密钥验证通过".to_string(),
                    detail: format!("账户鉴权正常 · {} · 资产: {}", withdraw_note, bal_summary),
                    detected_fees: Some(default_venue_fee_profile(ExchangeId::Hotcoin)),
                };
            }
        }
    }
    let (_, msg) = extract_exchange_api_error(status, &body);
    let outcome = classify_http_failure_outcome(status, &body);
    let summary = if outcome == CredentialVerifyOutcome::TransportUnreachable {
        "Hotcoin 网关暂不可达"
    } else {
        "Hotcoin 密钥鉴权失败"
    };
    CredentialVerifyReport::failed_with_outcome(
        q,
        latency_ms,
        outcome,
        summary,
        format!("{}（请核对 AccessKey / SecretKey 及 IP 白名单）", msg),
    )
}

/// 按指定交易所范围与可选币对集合执行实盘永续合约全账户（主账户 + 所有已配置子账户）`reduceOnly` 市价平仓。
pub(crate) async fn execute_scoped_flatten(
    exec: &LiveRestExecutor,
    exchanges: &[ExchangeId],
    symbol_allowlist: Option<&[String]>,
    synced_positions: &[ExchangeSyncedPosition],
) -> LiveFlattenReport {
    let mut report = LiveFlattenReport::default();
    for &ex in exchanges {
        match ex {
            ExchangeId::Binance => flatten_binance_perps(exec, &mut report, symbol_allowlist).await,
            ExchangeId::Hyperliquid => {
                flatten_hyperliquid_perps(exec, &mut report, symbol_allowlist).await
            }
            ExchangeId::Okx | ExchangeId::Bybit | ExchangeId::Astralx | ExchangeId::Hotcoin => {
                flatten_venue_accounts_perps(
                    exec,
                    ex,
                    &mut report,
                    symbol_allowlist,
                    synced_positions,
                )
                .await;
            }
        }
    }
    report
}

fn symbol_allowed(symbol_allowlist: Option<&[String]>, norm_sym: &str) -> bool {
    match symbol_allowlist {
        Some(allow) => allow.iter().any(|s| s.eq_ignore_ascii_case(norm_sym)),
        None => true,
    }
}

async fn dispatch_scoped_perp_close(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    symbol: String,
    close_side: Side,
    qty: Decimal,
    ref_px: Option<Decimal>,
) -> std::result::Result<String, String> {
    let sym_alnum: String = symbol
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(8)
        .collect();
    let venue_tag: String = acc.exchange.as_str().chars().take(2).collect();
    let ts_tail = (Utc::now().timestamp_millis().max(0) as u64) % 100_000_000;
    let nonce_tail = &Uuid::new_v4().simple().to_string()[..8];
    let req = OrderRequest {
        client_order_id: format!(
            "cls{}{}{}{}",
            venue_tag,
            sym_alnum.to_ascii_lowercase(),
            ts_tail,
            nonce_tail
        ),
        exchange: acc.exchange,
        symbol: symbol.clone(),
        instrument: InstrumentType::Perp,
        side: close_side,
        order_type: OrderType::Market,
        quantity: qty,
        limit_price: ref_px.filter(|p| *p > Decimal::ZERO),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: true,
        effective_leverage: Decimal::ONE,
    };
    let scoped = HashMap::from([(acc.exchange, acc.account_id.clone())]);
    let res = exec
        .vault
        .with_scoped_accounts(scoped, exec.execute_order(0, req))
        .await;
    if res.success {
        Ok(format!(
            "{}({}) {} {:?} {}",
            acc.exchange.as_str().to_uppercase(),
            acc.account_id,
            symbol,
            close_side,
            res.filled_qty.normalize()
        ))
    } else {
        Err(format!(
            "{}({}) 平仓 {} 失败: {}",
            acc.exchange.as_str().to_uppercase(),
            acc.account_id,
            symbol,
            res.error.unwrap_or_else(|| "unknown error".to_string())
        ))
    }
}

async fn flatten_venue_accounts_perps(
    exec: &LiveRestExecutor,
    exchange: ExchangeId,
    report: &mut LiveFlattenReport,
    symbol_allowlist: Option<&[String]>,
    synced_positions: &[ExchangeSyncedPosition],
) {
    let accounts = exec.vault.all_configured_accounts_for(exchange);
    if accounts.is_empty() {
        return;
    }
    for acc in &accounts {
        let matched_synced: Vec<&ExchangeSyncedPosition> = synced_positions
            .iter()
            .filter(|p| {
                p.exchange == exchange
                    && p.quantity > Decimal::ZERO
                    && (p.account_id.is_empty()
                        || p.account_id == acc.account_id
                        || accounts.len() == 1)
            })
            .collect();

        if !matched_synced.is_empty() {
            for pos in matched_synced {
                if !symbol_allowed(symbol_allowlist, &pos.symbol) {
                    continue;
                }
                let close_side = if pos.direction.eq_ignore_ascii_case("LONG") {
                    Side::Sell
                } else {
                    Side::Buy
                };
                match dispatch_scoped_perp_close(
                    exec,
                    acc,
                    pos.symbol.clone(),
                    close_side,
                    pos.quantity,
                    Some(pos.mark_price),
                )
                .await
                {
                    Ok(summary) => {
                        report.other_closed += 1;
                        report.closed_orders.push(summary);
                    }
                    Err(err) => report.errors.push(err),
                }
            }
            continue;
        }

        // 当控制面未传入缓存持仓列表（如全局紧急全平）时，主动通过 REST 拉取该账户真实永续敞口并平仓
        match exchange {
            ExchangeId::Okx => flatten_okx_account_live(exec, acc, report, symbol_allowlist).await,
            ExchangeId::Bybit => {
                flatten_bybit_account_live(exec, acc, report, symbol_allowlist).await
            }
            ExchangeId::Astralx => {
                flatten_astralx_account_live(exec, acc, report, symbol_allowlist).await
            }
            ExchangeId::Hotcoin => {
                flatten_hotcoin_account_live(exec, acc, report, symbol_allowlist).await
            }
            _ => {}
        }
    }
}

async fn flatten_okx_account_live(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    report: &mut LiveFlattenReport,
    symbol_allowlist: Option<&[String]>,
) {
    if acc.api_key.is_empty() || acc.api_secret.is_empty() || acc.passphrase.is_empty() {
        return;
    }
    let sys_cfg = exec.config_mgr.get_arc();
    let base_url = sys_cfg.exchanges.okx.spot_rest_url.trim_end_matches('/');
    let path = "/api/v5/account/positions?instType=SWAP";
    let iso_ts = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
        .to_rfc3339_opts(SecondsFormat::Millis, true);
    let sig = sign_okx_request(&acc.api_secret, &iso_ts, "GET", path, "");
    let mut req_b = exec
        .client
        .get(format!("{}{}", base_url, path))
        .header("OK-ACCESS-KEY", &acc.api_key)
        .header("OK-ACCESS-SIGN", sig)
        .header("OK-ACCESS-TIMESTAMP", &iso_ts)
        .header("OK-ACCESS-PASSPHRASE", &acc.passphrase);
    if acc.is_testnet {
        req_b = req_b.header("x-simulated-trading", "1");
    }
    let resp: Value = match req_b.send().await {
        Ok(r) => match r.json().await {
            Ok(v) => v,
            Err(e) => {
                report.errors.push(format!("OKX({}) 解析持仓失败: {}", acc.account_id, e));
                return;
            }
        },
        Err(e) => {
            report.errors.push(format!("OKX({}) 查询持仓网络错误: {}", acc.account_id, e));
            return;
        }
    };
    let Some(items) = resp["data"].as_array() else {
        return;
    };
    let cat = exec.catalog_snapshot();
    for item in items {
        let inst_id = item["instId"].as_str().unwrap_or_default();
        let pos_contracts = parse_json_decimal(item.get("pos"));
        if inst_id.is_empty() || pos_contracts.is_zero() {
            continue;
        }
        let norm_sym = normalize_compact_quote_symbol(inst_id, "USDT");
        if !symbol_allowed(symbol_allowlist, &norm_sym) {
            continue;
        }
        let pos_side = item["posSide"].as_str().unwrap_or("net").to_ascii_lowercase();
        let close_side = match pos_side.as_str() {
            "long" => Side::Sell,
            "short" => Side::Buy,
            _ if pos_contracts > Decimal::ZERO => Side::Sell,
            _ => Side::Buy,
        };
        let mult = resolve_contract_multiplier(
            cat.as_ref(),
            ExchangeId::Okx,
            &norm_sym,
            InstrumentType::Perp,
        );
        let base_qty = (pos_contracts.abs() * mult).normalize();
        let mark_px = parse_json_decimal(item.get("markPx"));
        if matches!(pos_side.as_str(), "long" | "short") {
            close_okx_hedge_mode_position(
                exec,
                acc,
                report,
                (inst_id, &pos_side, close_side, pos_contracts.abs()),
            )
            .await;
        } else {
            match dispatch_scoped_perp_close(
                exec,
                acc,
                norm_sym,
                close_side,
                base_qty,
                Some(mark_px),
            )
            .await
            {
                Ok(s) => {
                    report.other_closed += 1;
                    report.closed_orders.push(s);
                }
                Err(e) => report.errors.push(e),
            }
        }
    }
}

async fn close_okx_hedge_mode_position(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    report: &mut LiveFlattenReport,
    pos: (&str, &str, Side, Decimal),
) {
    let (inst_id, pos_side, close_side, contracts) = pos;
    let base_url = exec
        .config_mgr
        .get_arc()
        .exchanges
        .okx
        .spot_rest_url
        .trim_end_matches('/')
        .to_string();
    let path = "/api/v5/trade/order";
    let side_str = if close_side == Side::Buy { "buy" } else { "sell" };
    let body = json!({
        "instId": inst_id,
        "tdMode": "cross",
        "side": side_str,
        "posSide": pos_side,
        "ordType": "market",
        "sz": contracts.normalize().to_string()
    })
    .to_string();
    let iso_ts = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
        .to_rfc3339_opts(SecondsFormat::Millis, true);
    let sig = sign_okx_request(&acc.api_secret, &iso_ts, "POST", path, &body);
    let mut req_b = exec
        .client
        .post(format!("{}{}", base_url, path))
        .header("Content-Type", "application/json")
        .header("OK-ACCESS-KEY", &acc.api_key)
        .header("OK-ACCESS-SIGN", sig)
        .header("OK-ACCESS-TIMESTAMP", &iso_ts)
        .header("OK-ACCESS-PASSPHRASE", &acc.passphrase)
        .body(body);
    if acc.is_testnet {
        req_b = req_b.header("x-simulated-trading", "1");
    }
    match req_b.send().await {
        Ok(r) => match r.json::<Value>().await {
            Ok(v) if v["code"].as_str() == Some("0") => {
                report.other_closed += 1;
                report.closed_orders.push(format!(
                    "OKX({}) {} {} {} contracts",
                    acc.account_id,
                    inst_id,
                    side_str,
                    contracts.normalize()
                ));
            }
            Ok(v) => report.errors.push(format!(
                "OKX({}) 平仓 {} 失败: {}",
                acc.account_id, inst_id, v
            )),
            Err(e) => report.errors.push(format!(
                "OKX({}) 平仓 {} 响应异常: {}",
                acc.account_id, inst_id, e
            )),
        },
        Err(e) => report.errors.push(format!(
            "OKX({}) 平仓 {} 网络异常: {}",
            acc.account_id, inst_id, e
        )),
    }
}

async fn flatten_bybit_account_live(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    report: &mut LiveFlattenReport,
    symbol_allowlist: Option<&[String]>,
) {
    if acc.api_key.is_empty() || acc.api_secret.is_empty() {
        return;
    }
    let cfg_base = exec
        .config_mgr
        .get_arc()
        .exchanges
        .bybit
        .spot_rest_url
        .trim_end_matches('/')
        .to_string();
    let is_local = cfg_base.contains("127.0.0.1") || cfg_base.contains("localhost");
    let base_url = if acc.is_testnet && !is_local {
        "https://api-testnet.bybit.com"
    } else {
        cfg_base.as_str()
    };
    let query = "category=linear&settleCoin=USDT";
    let ts = Utc::now().timestamp_millis() + acc.clock_offset_ms;
    let sig = sign_bybit_v5_request(&acc.api_secret, ts, &acc.api_key, 5_000, query);
    let resp: Value = match exec
        .client
        .get(format!("{}/v5/position/list?{}", base_url, query))
        .header("X-BAPI-API-KEY", &acc.api_key)
        .header("X-BAPI-SIGN", sig)
        .header("X-BAPI-TIMESTAMP", ts.to_string())
        .header("X-BAPI-RECV-WINDOW", "5000")
        .send()
        .await
    {
        Ok(r) => match r.json().await {
            Ok(v) => v,
            Err(e) => {
                report.errors.push(format!("Bybit({}) 解析持仓失败: {}", acc.account_id, e));
                return;
            }
        },
        Err(e) => {
            report.errors.push(format!("Bybit({}) 查询持仓网络错误: {}", acc.account_id, e));
            return;
        }
    };
    let Some(items) = resp["result"]["list"].as_array() else {
        return;
    };
    for item in items {
        let sym = item["symbol"].as_str().unwrap_or_default();
        let size = parse_json_decimal(item.get("size"));
        let side_raw = item["side"].as_str().unwrap_or_default();
        if sym.is_empty() || size <= Decimal::ZERO || side_raw.is_empty() || side_raw == "None" {
            continue;
        }
        let norm_sym = normalize_compact_quote_symbol(sym, "USDT");
        if !symbol_allowed(symbol_allowlist, &norm_sym) {
            continue;
        }
        let close_side = if side_raw.eq_ignore_ascii_case("Buy") {
            Side::Sell
        } else {
            Side::Buy
        };
        let pos_idx = item["positionIdx"].as_i64().unwrap_or(0);
        let mark_px = parse_json_decimal(item.get("markPrice"));
        if pos_idx == 1 || pos_idx == 2 {
            close_bybit_hedge_mode_position(
                exec,
                acc,
                base_url,
                report,
                (sym, close_side, size, pos_idx),
            )
            .await;
        } else {
            match dispatch_scoped_perp_close(exec, acc, norm_sym, close_side, size, Some(mark_px))
                .await
            {
                Ok(s) => {
                    report.other_closed += 1;
                    report.closed_orders.push(s);
                }
                Err(e) => report.errors.push(e),
            }
        }
    }
}

async fn close_bybit_hedge_mode_position(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    base_url: &str,
    report: &mut LiveFlattenReport,
    pos: (&str, Side, Decimal, i64),
) {
    let (sym, close_side, size, pos_idx) = pos;
    let side_str = if close_side == Side::Buy { "Buy" } else { "Sell" };
    let body = json!({
        "category": "linear",
        "symbol": sym,
        "side": side_str,
        "orderType": "Market",
        "qty": size.normalize().to_string(),
        "reduceOnly": true,
        "positionIdx": pos_idx
    })
    .to_string();
    let ts = Utc::now().timestamp_millis() + acc.clock_offset_ms;
    let sig = sign_bybit_v5_request(&acc.api_secret, ts, &acc.api_key, 5_000, &body);
    match exec
        .client
        .post(format!("{}/v5/order/create", base_url))
        .header("Content-Type", "application/json")
        .header("X-BAPI-API-KEY", &acc.api_key)
        .header("X-BAPI-SIGN", sig)
        .header("X-BAPI-TIMESTAMP", ts.to_string())
        .header("X-BAPI-RECV-WINDOW", "5000")
        .body(body)
        .send()
        .await
    {
        Ok(r) => match r.json::<Value>().await {
            Ok(v) if v["retCode"].as_i64() == Some(0) => {
                report.other_closed += 1;
                report.closed_orders.push(format!(
                    "Bybit({}) {} {} {}",
                    acc.account_id,
                    sym,
                    side_str,
                    size.normalize()
                ));
            }
            Ok(v) => report.errors.push(format!(
                "Bybit({}) 平仓 {} 失败: {}",
                acc.account_id, sym, v
            )),
            Err(e) => report.errors.push(format!(
                "Bybit({}) 平仓 {} 响应异常: {}",
                acc.account_id, sym, e
            )),
        },
        Err(e) => report.errors.push(format!(
            "Bybit({}) 平仓 {} 网络异常: {}",
            acc.account_id, sym, e
        )),
    }
}

async fn flatten_astralx_account_live(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    report: &mut LiveFlattenReport,
    symbol_allowlist: Option<&[String]>,
) {
    if acc.api_key.is_empty() {
        return;
    }
    let secret = if acc.api_secret.trim().is_empty() {
        acc.api_key.as_str()
    } else {
        acc.api_secret.as_str()
    };
    let base_url = exec
        .config_mgr
        .get_arc()
        .exchanges
        .astralx
        .perp_rest_url
        .trim_end_matches('/')
        .to_string();
    let ts = Utc::now().timestamp_millis() + acc.clock_offset_ms;
    let mut params = BTreeMap::new();
    params.insert("recvWindow".to_string(), "5000".to_string());
    params.insert("timestamp".to_string(), ts.to_string());
    let (qs, sig) = sign_astralx_query(&params, secret);
    let url = format!("{}/openapi/contract/positions?{}&signature={}", base_url, qs, sig);
    let Ok(resp) = exec
        .client
        .get(&url)
        .header("APIKEY-HEADER", &acc.api_key)
        .send()
        .await
    else {
        return;
    };
    let Ok(val) = resp.json::<Value>().await else {
        return;
    };
    let arr_opt = val
        .get("data")
        .and_then(Value::as_array)
        .or_else(|| val.get("positions").and_then(Value::as_array))
        .or_else(|| val.as_array());
    let Some(items) = arr_opt else {
        return;
    };
    let cat = exec.catalog_snapshot();
    for item in items {
        let sym = item["symbol"].as_str().unwrap_or_default();
        let raw_contracts = parse_json_decimal(
            item.get("positionAmt")
                .or_else(|| item.get("availPosition"))
                .or_else(|| item.get("position")),
        );
        if sym.is_empty() || raw_contracts.is_zero() {
            continue;
        }
        let norm_sym = normalize_compact_quote_symbol(sym, "USDT");
        if !symbol_allowed(symbol_allowlist, &norm_sym) {
            continue;
        }
        let side_hint = item["side"].as_str().unwrap_or("").to_ascii_uppercase();
        let is_long = if side_hint.contains("SHORT") || side_hint == "SELL" {
            false
        } else if side_hint.contains("LONG") || side_hint == "BUY" {
            true
        } else {
            raw_contracts > Decimal::ZERO
        };
        let close_side = if is_long { Side::Sell } else { Side::Buy };
        let mult = resolve_contract_multiplier(
            cat.as_ref(),
            ExchangeId::Astralx,
            &norm_sym,
            InstrumentType::Perp,
        );
        let base_qty = (raw_contracts.abs() * mult).normalize();
        let mark_px = parse_json_decimal(item.get("markPrice"));
        match dispatch_scoped_perp_close(exec, acc, norm_sym, close_side, base_qty, Some(mark_px))
            .await
        {
            Ok(s) => {
                report.other_closed += 1;
                report.closed_orders.push(s);
            }
            Err(e) => report.errors.push(e),
        }
    }
}

async fn flatten_hotcoin_account_live(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    report: &mut LiveFlattenReport,
    symbol_allowlist: Option<&[String]>,
) {
    if acc.api_key.is_empty() || acc.api_secret.is_empty() {
        return;
    }
    let base_url = exec
        .config_mgr
        .get_arc()
        .exchanges
        .hotcoin
        .perp_rest_url
        .trim_end_matches('/')
        .to_string();
    let host = extract_host_from_base_url(&base_url, "api-ct.hotcoin.fit");
    let path = "/api/v1/perpetual/positions";
    let iso_ts = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
        .to_rfc3339_opts(SecondsFormat::Millis, true);
    let mut qp = BTreeMap::new();
    qp.insert("AccessKeyId".to_string(), acc.api_key.clone());
    qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    qp.insert("SignatureVersion".to_string(), "2".to_string());
    qp.insert("Timestamp".to_string(), iso_ts);
    let (qq, qs) = sign_hotcoin_v2("GET", &host, path, &qp, &acc.api_secret);
    let url = format!(
        "{}{}?{}&Signature={}",
        base_url,
        path,
        qq,
        hotcoin_percent_encode(&qs)
    );
    let Ok(resp) = exec.client.get(&url).send().await else {
        return;
    };
    let Ok(val) = resp.json::<Value>().await else {
        return;
    };
    let Some(items) = val
        .get("data")
        .and_then(|d| d.get("list").or(Some(d)))
        .and_then(Value::as_array)
    else {
        return;
    };
    let cat = exec.catalog_snapshot();
    for item in items {
        let sym = item
            .get("contractCode")
            .or_else(|| item.get("symbol"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let amt = parse_json_decimal(item.get("amount").or_else(|| item.get("holdAmount")));
        if sym.is_empty() || amt.is_zero() {
            continue;
        }
        let norm_sym = normalize_compact_quote_symbol(sym, "USDT");
        if !symbol_allowed(symbol_allowlist, &norm_sym) {
            continue;
        }
        let side_hint = item["side"].as_str().unwrap_or("").to_ascii_lowercase();
        let is_long = if side_hint.contains("short") {
            false
        } else if side_hint.contains("long") {
            true
        } else {
            amt > Decimal::ZERO
        };
        let close_side = if is_long { Side::Sell } else { Side::Buy };
        let mult = resolve_contract_multiplier(
            cat.as_ref(),
            ExchangeId::Hotcoin,
            &norm_sym,
            InstrumentType::Perp,
        );
        let base_qty = (amt.abs() * mult).normalize();
        let mark_px = parse_json_decimal(item.get("markPrice"));
        match dispatch_scoped_perp_close(exec, acc, norm_sym, close_side, base_qty, Some(mark_px))
            .await
        {
            Ok(s) => {
                report.other_closed += 1;
                report.closed_orders.push(s);
            }
            Err(e) => report.errors.push(e),
        }
    }
}

async fn flatten_binance_perps(
    exec: &LiveRestExecutor,
    report: &mut LiveFlattenReport,
    symbol_allowlist: Option<&[String]>,
) {
    let accounts = exec.vault.all_configured_accounts_for(ExchangeId::Binance);
    let cfg_base = exec
        .config_mgr
        .get_arc()
        .exchanges
        .binance
        .perp_rest_url
        .trim_end_matches('/')
        .to_string();
    let is_local = cfg_base.contains("127.0.0.1") || cfg_base.contains("localhost");

    for acc in accounts {
        if acc.api_key.is_empty() || acc.api_secret.is_empty() {
            continue;
        }
        let base_url = if acc.is_testnet && !is_local {
            "https://testnet.binancefuture.com"
        } else {
            cfg_base.as_str()
        };
        let ts = Utc::now().timestamp_millis() + acc.clock_offset_ms;
        let query = format!("recvWindow=5000&timestamp={}", ts);
        let sig = sign_binance_query(&acc.api_secret, &query);
        let url = format!("{}/fapi/v2/positionRisk?{}&signature={}", base_url, query, sig);
        let resp = match exec
            .client
            .get(&url)
            .header("X-MBX-APIKEY", &acc.api_key)
            .send()
            .await
        {
            Ok(r) => match r.error_for_status() {
                Ok(ok) => ok.json::<Value>().await,
                Err(e) => {
                    report.errors.push(format!(
                        "Binance({}) 查询持仓失败: {}",
                        acc.account_id, e
                    ));
                    continue;
                }
            },
            Err(e) => {
                report.errors.push(format!(
                    "Binance({}) 查询持仓网络错误: {}",
                    acc.account_id, e
                ));
                continue;
            }
        };
        let Ok(Value::Array(items)) = resp else {
            continue;
        };
        for item in items {
            let sym = item["symbol"].as_str().unwrap_or_default();
            let amt = item["positionAmt"]
                .as_str()
                .and_then(|s| Decimal::from_str(s).ok())
                .unwrap_or(Decimal::ZERO);
            if sym.is_empty() || amt.is_zero() {
                continue;
            }
            let norm_sym = normalize_compact_quote_symbol(sym, "USDT");
            if !symbol_allowed(symbol_allowlist, &norm_sym) {
                continue;
            }
            let pos_side = item["positionSide"].as_str().unwrap_or("BOTH").trim().to_ascii_uppercase();
            let close_side = match pos_side.as_str() {
                "LONG" => "SELL",
                "SHORT" => "BUY",
                _ if amt > Decimal::ZERO => "SELL",
                _ => "BUY",
            };
            let mode_clause = if matches!(pos_side.as_str(), "LONG" | "SHORT") {
                format!("positionSide={}", pos_side)
            } else {
                "reduceOnly=true".to_string()
            };
            let qty = amt.abs().normalize();
            let ts_ord = Utc::now().timestamp_millis() + acc.clock_offset_ms;
            let q = format!(
                "symbol={}&side={}&type=MARKET&quantity={}&{}&newOrderRespType=RESULT&recvWindow=5000&timestamp={}",
                sym, close_side, qty, mode_clause, ts_ord
            );
            let s = sign_binance_query(&acc.api_secret, &q);
            let ord_url = format!("{}/fapi/v1/order?{}&signature={}", base_url, q, s);
            match exec
                .client
                .post(&ord_url)
                .header("X-MBX-APIKEY", &acc.api_key)
                .send()
                .await
            {
                Ok(r) if r.status().is_success() => {
                    report.binance_closed += 1;
                    report.closed_orders.push(format!(
                        "Binance({}) {} {} {}",
                        acc.account_id, sym, close_side, qty
                    ));
                }
                Ok(r) => {
                    let body = r.text().await.unwrap_or_default();
                    report.errors.push(format!(
                        "Binance({}) 平仓 {} 失败: {}",
                        acc.account_id, sym, body
                    ));
                }
                Err(e) => {
                    report.errors.push(format!(
                        "Binance({}) 平仓 {} 网络错误: {}",
                        acc.account_id, sym, e
                    ));
                }
            }
        }
    }
}

async fn flatten_hyperliquid_perps(
    exec: &LiveRestExecutor,
    report: &mut LiveFlattenReport,
    symbol_allowlist: Option<&[String]>,
) {
    let accounts = exec
        .vault
        .all_configured_accounts_for(ExchangeId::Hyperliquid);
    let sys_cfg = exec.config_mgr.get_arc();
    let cfg_base = sys_cfg
        .exchanges
        .hyperliquid
        .perp_rest_url
        .trim_end_matches('/')
        .to_string();
    let is_local = cfg_base.contains("127.0.0.1") || cfg_base.contains("localhost");

    for acc in accounts {
        if acc.api_secret.is_empty() {
            continue;
        }
        let user_addr = match Some(acc.api_key.as_str())
            .filter(|s| !s.trim().is_empty())
            .and_then(|a| normalize_eth_address(a).ok())
        {
            Some(addr) => addr,
            None => match HyperliquidEip712Signer::from_private_key_hex(&acc.api_secret) {
                Ok(signer) => signer.address_hex().to_string(),
                Err(_) => continue,
            },
        };
        let base_url = if acc.is_testnet && !is_local {
            "https://api.hyperliquid-testnet.xyz"
        } else {
            cfg_base.as_str()
        };
        let resp = match exec
            .client
            .post(format!("{}/info", base_url))
            .json(&json!({ "type": "clearinghouseState", "user": user_addr }))
            .send()
            .await
        {
            Ok(r) => match r.error_for_status() {
                Ok(ok) => ok.json::<Value>().await,
                Err(e) => {
                    report.errors.push(format!(
                        "Hyperliquid({}) 查询持仓失败: {}",
                        acc.account_id, e
                    ));
                    continue;
                }
            },
            Err(e) => {
                report.errors.push(format!(
                    "Hyperliquid({}) 查询持仓网络错误: {}",
                    acc.account_id, e
                ));
                continue;
            }
        };
        let Ok(val) = resp else {
            continue;
        };
        let Some(items) = val["assetPositions"].as_array() else {
            continue;
        };
        for entry in items {
            let pos = &entry["position"];
            let coin = pos["coin"].as_str().unwrap_or_default();
            let szi = pos["szi"]
                .as_str()
                .and_then(|s| Decimal::from_str(s).ok())
                .unwrap_or(Decimal::ZERO);
            if coin.is_empty() || szi.is_zero() {
                continue;
            }
            let norm_sym = format!("{}/USDT", coin.trim().to_uppercase());
            if !symbol_allowed(symbol_allowlist, &norm_sym) {
                continue;
            }
            let qty = szi.abs();
            let side = if szi > Decimal::ZERO {
                Side::Sell
            } else {
                Side::Buy
            };
            let pos_val = parse_json_decimal(pos.get("positionValue"));
            let entry_px = parse_json_decimal(pos.get("entryPx"));
            let ref_px = if pos_val > Decimal::ZERO && qty > Decimal::ZERO {
                pos_val / qty
            } else {
                entry_px
            };
            let slip_px = if side == Side::Buy {
                ref_px * dec!(1.015)
            } else {
                ref_px * dec!(0.985)
            };
            let coin_alnum: String = coin
                .chars()
                .filter(|c| c.is_ascii_alphanumeric())
                .take(8)
                .collect();
            let nonce_tail = &Uuid::new_v4().simple().to_string()[..8];
            let ts_ms = Utc::now().timestamp_millis().max(0);
            let req = OrderRequest {
                client_order_id: format!(
                    "flhl{}{}{}",
                    coin_alnum.to_ascii_lowercase(),
                    ts_ms % 100_000_000,
                    nonce_tail
                ),
                exchange: ExchangeId::Hyperliquid,
                symbol: norm_sym,
                instrument: InstrumentType::Perp,
                side,
                order_type: OrderType::Market,
                quantity: qty,
                limit_price: (slip_px > Decimal::ZERO).then_some(slip_px),
                decision_expected_price: None,
                is_rollback: true,
                reduce_only: true,
                effective_leverage: Decimal::ONE,
            };
            let scoped = HashMap::from([(ExchangeId::Hyperliquid, acc.account_id.clone())]);
            let mut ep_cfg = sys_cfg.exchanges.hyperliquid.clone();
            ep_cfg.perp_rest_url = base_url.to_string();
            let place_res = exec
                .vault
                .with_scoped_accounts(
                    scoped,
                    place_hyperliquid_order(&exec.client, &exec.vault, &ep_cfg, &exec.store, &req),
                )
                .await;
            match place_res {
                Ok(fill) if fill.filled_qty > Decimal::ZERO => {
                    report.hyperliquid_closed += 1;
                    report.closed_orders.push(format!(
                        "Hyperliquid({}) {} {:?} {}",
                        acc.account_id,
                        coin,
                        side,
                        fill.filled_qty.normalize()
                    ));
                }
                Ok(fill) => {
                    report.errors.push(format!(
                        "Hyperliquid({}) 平仓 {} 零成交未撮合 (oid={})",
                        acc.account_id, coin, fill.exchange_order_id
                    ));
                }
                Err(e) => {
                    report.errors.push(format!(
                        "Hyperliquid({}) 平仓 {} 失败: {}",
                        acc.account_id, coin, e
                    ));
                }
            }
        }
    }
}

/// 紧急停机（Kill-Switch）或租约撤销时并发撤销各交易所指定币对或全市场开放挂单，返回成功确认撤单的挂单/批次数。
pub async fn execute_cancel_all_open_orders(
    exec: &LiveRestExecutor,
    exchange_filter: Option<ExchangeId>,
    symbol_filter: Option<&str>,
) -> usize {
    match execute_cancel_all_open_orders_checked(exec, exchange_filter, symbol_filter).await {
        Ok(rep) => rep.canceled,
        Err(rep) => {
            tracing::error!(
                canceled = rep.canceled,
                failed = rep.failed,
                errors = ?rep.errors,
                "Kill-Switch cancel_all_open_orders encountered per-order or venue errors"
            );
            rep.canceled
        }
    }
}

/// 紧急停机（Kill-Switch）六所全量撤单（含现货 + 永续全覆盖、OKX `> 100` 单分页清空及逐笔 `sCode == "0"` 响应校验）：
/// 任何单笔撤单失败或接口异常均计入 `report.failed` 并以 `Err(report)` 显式返回错误明细。
pub async fn execute_cancel_all_open_orders_checked(
    exec: &LiveRestExecutor,
    exchange_filter: Option<ExchangeId>,
    symbol_filter: Option<&str>,
) -> std::result::Result<CancelAllOrdersReport, CancelAllOrdersReport> {
    let venues: Vec<ExchangeId> = match exchange_filter {
        Some(ex) => vec![ex],
        None => ExchangeId::ALL.to_vec(),
    };
    let mut report = CancelAllOrdersReport::default();
    for ex in venues {
        let accounts = if exec.vault.has_active_scoped_account(ex) {
            exec.vault.active_credential_for(ex).into_iter().collect()
        } else {
            exec.vault.all_configured_accounts_for(ex)
        };
        for acc in accounts {
            cancel_all_for_account(exec, &acc, symbol_filter, &mut report).await;
        }
    }
    if report.failed > 0 || !report.errors.is_empty() {
        Err(report)
    } else {
        Ok(report)
    }
}

async fn cancel_all_for_account(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    symbol_filter: Option<&str>,
    report: &mut CancelAllOrdersReport,
) {
    match acc.exchange {
        ExchangeId::Binance => cancel_all_binance_account(exec, acc, symbol_filter, report).await,
        ExchangeId::Bybit => cancel_all_bybit_account(exec, acc, symbol_filter, report).await,
        ExchangeId::Okx => cancel_all_okx_account(exec, acc, symbol_filter, report).await,
        ExchangeId::Hyperliquid => {
            cancel_all_hyperliquid_account(exec, acc, symbol_filter, report).await
        }
        ExchangeId::Astralx => cancel_all_astralx_account(exec, acc, symbol_filter, report).await,
        ExchangeId::Hotcoin => cancel_all_hotcoin_account(exec, acc, symbol_filter, report).await,
    }
}

async fn cancel_all_binance_account(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    symbol_filter: Option<&str>,
    report: &mut CancelAllOrdersReport,
) {
    if acc.api_key.is_empty() || acc.api_secret.is_empty() {
        return;
    }
    let cfg = exec.config_mgr.get_arc();
    let spot_cfg = cfg.exchanges.binance.spot_rest_url.trim_end_matches('/');
    let perp_cfg = cfg.exchanges.binance.perp_rest_url.trim_end_matches('/');
    let is_local = spot_cfg.contains("127.0.0.1") || spot_cfg.contains("localhost");
    let spot_base = if acc.is_testnet && !is_local {
        "https://testnet.binance.vision"
    } else {
        spot_cfg
    };
    let perp_base = if acc.is_testnet && !is_local {
        "https://testnet.binancefuture.com"
    } else {
        perp_cfg
    };
    for (inst, base, open_path, cancel_path) in [
        (InstrumentType::Spot, spot_base, "/api/v3/openOrders", "/api/v3/openOrders"),
        (InstrumentType::Perp, perp_base, "/fapi/v1/openOrders", "/fapi/v1/allOpenOrders"),
    ] {
        let symbols: Vec<String> = if let Some(sym) = symbol_filter {
            vec![to_exchange_symbol(ExchangeId::Binance, sym, inst)]
        } else {
            match fetch_binance_open_symbols(&exec.client, base, open_path, acc).await {
                Ok(syms) => syms,
                Err(err) => {
                    report.failed += 1;
                    report.errors.push(format!(
                        "Binance({}) query {} failed: {}",
                        acc.account_id, open_path, err
                    ));
                    continue;
                }
            }
        };
        for ex_sym in symbols {
            let ts = Utc::now().timestamp_millis() + acc.clock_offset_ms;
            let qs = format!("symbol={}&recvWindow=5000&timestamp={}", ex_sym, ts);
            let sig = sign_binance_query(&acc.api_secret, &qs);
            let url = format!("{}{}?{}&signature={}", base, cancel_path, qs, sig);
            let resp = match exec
                .client
                .delete(&url)
                .header("X-MBX-APIKEY", &acc.api_key)
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    report.failed += 1;
                    report.errors.push(format!(
                        "Binance({}) cancel {} {} transport error: {}",
                        acc.account_id, cancel_path, ex_sym, e
                    ));
                    continue;
                }
            };
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            if status.is_success() {
                let count = serde_json::from_str::<Value>(&text)
                    .ok()
                    .and_then(|v| v.as_array().map(|a| a.len().max(1)))
                    .unwrap_or(1);
                report.canceled += count;
            } else {
                // 指定 symbol_filter 时，现货若当前无挂单返回 -2011 `Unknown order sent` 属于无挂单正常态
                let code_opt = serde_json::from_str::<Value>(&text)
                    .ok()
                    .and_then(|v| v.get("code").and_then(Value::as_i64));
                if symbol_filter.is_some() && inst == InstrumentType::Spot && code_opt == Some(-2011)
                {
                    continue;
                }
                report.failed += 1;
                report.errors.push(format!(
                    "Binance({}) cancel {} {} HTTP {}: {}",
                    acc.account_id,
                    cancel_path,
                    ex_sym,
                    status.as_u16(),
                    text
                ));
            }
        }
    }
}

async fn fetch_binance_open_symbols(
    client: &Client,
    base: &str,
    open_path: &str,
    acc: &SubAccountCredential,
) -> Result<Vec<String>> {
    let ts = Utc::now().timestamp_millis() + acc.clock_offset_ms;
    let qs = format!("recvWindow=5000&timestamp={}", ts);
    let sig = sign_binance_query(&acc.api_secret, &qs);
    let url = format!("{}{}?{}&signature={}", base, open_path, qs, sig);
    let resp = client
        .get(&url)
        .header("X-MBX-APIKEY", &acc.api_key)
        .send()
        .await?;
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        anyhow::bail!("HTTP {} {}", status.as_u16(), text);
    }
    let val: Value = serde_json::from_str(&text)?;
    let Some(arr) = val.as_array() else {
        anyhow::bail!("unexpected non-array openOrders response: {}", text);
    };
    let mut syms = Vec::new();
    for item in arr {
        if let Some(s) = item["symbol"].as_str().map(str::to_uppercase) {
            if !syms.contains(&s) {
                syms.push(s);
            }
        }
    }
    Ok(syms)
}

async fn cancel_all_bybit_account(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    symbol_filter: Option<&str>,
    report: &mut CancelAllOrdersReport,
) {
    if acc.api_key.is_empty() || acc.api_secret.is_empty() {
        return;
    }
    let cfg = exec.config_mgr.get_arc();
    let raw = cfg.exchanges.bybit.spot_rest_url.trim_end_matches('/');
    let is_local = raw.contains("127.0.0.1") || raw.contains("localhost");
    let base = if acc.is_testnet && !is_local {
        "https://api-testnet.bybit.com"
    } else {
        raw
    };
    // Bybit V5 `linear` 全撤不指定 symbol 时必须显式分别覆盖 `USDT` 与 `USDC` 两种结算币种，彻底封死 USDC 合约漏撤！
    let mut requests: Vec<(&str, Option<String>, Option<&str>)> = Vec::with_capacity(3);
    if let Some(sym) = symbol_filter {
        requests.push((
            "linear",
            Some(to_exchange_symbol(ExchangeId::Bybit, sym, InstrumentType::Perp)),
            None,
        ));
        requests.push((
            "spot",
            Some(to_exchange_symbol(ExchangeId::Bybit, sym, InstrumentType::Spot)),
            None,
        ));
    } else {
        requests.push(("linear", None, Some("USDT")));
        requests.push(("linear", None, Some("USDC")));
        requests.push(("spot", None, None));
    }

    for (cat, sym_opt, settle_opt) in requests {
        let mut body_json = json!({ "category": cat });
        if let Some(ex_sym) = sym_opt {
            body_json["symbol"] = json!(ex_sym);
        } else if let Some(sc) = settle_opt {
            body_json["settleCoin"] = json!(sc);
        }
        let body = body_json.to_string();
        let ts = Utc::now().timestamp_millis() + acc.clock_offset_ms;
        let sig = sign_bybit_v5_request(&acc.api_secret, ts, &acc.api_key, 5_000, &body);
        let resp = match exec
            .client
            .post(format!("{}/v5/order/cancel-all", base))
            .header("Content-Type", "application/json")
            .header("X-BAPI-API-KEY", &acc.api_key)
            .header("X-BAPI-SIGN", sig)
            .header("X-BAPI-TIMESTAMP", ts.to_string())
            .header("X-BAPI-RECV-WINDOW", "5000")
            .body(body.clone())
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                report.failed += 1;
                report.errors.push(format!(
                    "Bybit({}) cancel-all {} transport error: {}",
                    acc.account_id, body, e
                ));
                continue;
            }
        };
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            report.failed += 1;
            report.errors.push(format!(
                "Bybit({}) cancel-all {} HTTP {}: {}",
                acc.account_id,
                body,
                status.as_u16(),
                text
            ));
            continue;
        }
        match serde_json::from_str::<Value>(&text) {
            Ok(val) if val["retCode"].as_i64() == Some(0) => {
                let n = val["result"]["list"]
                    .as_array()
                    .map_or(0, Vec::len);
                report.canceled += n;
            }
            Ok(val) => {
                report.failed += 1;
                report.errors.push(format!(
                    "Bybit({}) cancel-all {} rejected: {}",
                    acc.account_id, body, val
                ));
            }
            Err(e) => {
                report.failed += 1;
                report.errors.push(format!(
                    "Bybit({}) cancel-all {} decode error ({}): {}",
                    acc.account_id, body, e, text
                ));
            }
        }
    }
}


/// OKX 全账户（现货 + 永续等全品类）分页拉取全部超过 100 单的未结挂单并按 20 单分批撤销，
/// **逐条强制校验响应体 `sCode == "0"`**（任何 `sCode != "0"` 或缺失回执均计入 `report.failed` 与 `report.errors`）。
async fn cancel_all_okx_account(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    symbol_filter: Option<&str>,
    report: &mut CancelAllOrdersReport,
) {
    const OKX_PENDING_PAGE_LIMIT: usize = 100;
    const OKX_MAX_PAGINATION_ROUNDS: usize = 32;

    if acc.api_key.is_empty() || acc.api_secret.is_empty() || acc.passphrase.is_empty() {
        return;
    }
    let cfg = exec.config_mgr.get_arc();
    let base = cfg.exchanges.okx.spot_rest_url.trim_end_matches('/');
    let mut attempted_ids: HashSet<String> = HashSet::new();
    let mut after_cursor: Option<String> = None;

    for _round in 0..OKX_MAX_PAGINATION_ROUNDS {
        let q_path = match after_cursor.as_deref() {
            Some(after_id) => format!(
                "/api/v5/trade/orders-pending?limit={}&after={}",
                OKX_PENDING_PAGE_LIMIT, after_id
            ),
            None => format!(
                "/api/v5/trade/orders-pending?limit={}",
                OKX_PENDING_PAGE_LIMIT
            ),
        };
        let iso_q = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
            .to_rfc3339_opts(SecondsFormat::Millis, true);
        let sig_q = sign_okx_request(&acc.api_secret, &iso_q, "GET", &q_path, "");
        let mut req_q = exec
            .client
            .get(format!("{}{}", base, q_path))
            .header("OK-ACCESS-KEY", &acc.api_key)
            .header("OK-ACCESS-SIGN", sig_q)
            .header("OK-ACCESS-TIMESTAMP", &iso_q)
            .header("OK-ACCESS-PASSPHRASE", &acc.passphrase);
        if acc.is_testnet {
            req_q = req_q.header("x-simulated-trading", "1");
        }
        let resp = match req_q.send().await {
            Ok(r) => r,
            Err(e) => {
                report.failed += 1;
                report.errors.push(format!(
                    "OKX({}) query orders-pending transport error: {}",
                    acc.account_id, e
                ));
                break;
            }
        };
        let val = match resp.json::<Value>().await {
            Ok(v) => v,
            Err(e) => {
                report.failed += 1;
                report.errors.push(format!(
                    "OKX({}) query orders-pending decode error: {}",
                    acc.account_id, e
                ));
                break;
            }
        };
        if val.get("code").and_then(Value::as_str).is_some_and(|c| c != "0") {
            report.failed += 1;
            report.errors.push(format!(
                "OKX({}) query orders-pending rejected: {}",
                acc.account_id, val
            ));
            break;
        }
        let Some(items) = val["data"].as_array() else {
            break;
        };
        if items.is_empty() {
            break;
        }

        let page_len = items.len();
        let mut last_ord_id_in_page: Option<String> = None;
        let mut batch: Vec<(String, String)> = Vec::new();
        for item in items {
            let inst_id = item["instId"].as_str().unwrap_or_default().trim();
            let ord_id = item["ordId"].as_str().unwrap_or_default().trim();
            if inst_id.is_empty() || ord_id.is_empty() {
                continue;
            }
            last_ord_id_in_page = Some(ord_id.to_string());
            if let Some(sym) = symbol_filter {
                let norm = normalize_compact_quote_symbol(inst_id, "USDT");
                if !norm.eq_ignore_ascii_case(sym.trim()) {
                    continue;
                }
            }
            if attempted_ids.insert(ord_id.to_string()) {
                batch.push((inst_id.to_string(), ord_id.to_string()));
            }
        }

        let c_path = "/api/v5/trade/cancel-batch-orders";
        for chunk in batch.chunks(20) {
            let payload: Vec<Value> = chunk
                .iter()
                .map(|(inst_id, ord_id)| json!({ "instId": inst_id, "ordId": ord_id }))
                .collect();
            let body = serde_json::to_string(&payload).unwrap_or_default();
            let iso_c = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
                .to_rfc3339_opts(SecondsFormat::Millis, true);
            let sig_c = sign_okx_request(&acc.api_secret, &iso_c, "POST", c_path, &body);
            let mut req_c = exec
                .client
                .post(format!("{}{}", base, c_path))
                .header("Content-Type", "application/json")
                .header("OK-ACCESS-KEY", &acc.api_key)
                .header("OK-ACCESS-SIGN", sig_c)
                .header("OK-ACCESS-TIMESTAMP", &iso_c)
                .header("OK-ACCESS-PASSPHRASE", &acc.passphrase)
                .body(body);
            if acc.is_testnet {
                req_c = req_c.header("x-simulated-trading", "1");
            }
            let resp_c = match req_c.send().await {
                Ok(r) => r,
                Err(e) => {
                    report.failed += chunk.len();
                    report.errors.push(format!(
                        "OKX({}) cancel-batch-orders transport error ({} orders): {}",
                        acc.account_id,
                        chunk.len(),
                        e
                    ));
                    continue;
                }
            };
            let status_c = resp_c.status();
            let text_c = resp_c.text().await.unwrap_or_default();
            if !status_c.is_success() {
                report.failed += chunk.len();
                report.errors.push(format!(
                    "OKX({}) cancel-batch-orders HTTP {}: {}",
                    acc.account_id,
                    status_c.as_u16(),
                    text_c
                ));
                continue;
            }
            let Ok(resp_json) = serde_json::from_str::<Value>(&text_c) else {
                report.failed += chunk.len();
                report.errors.push(format!(
                    "OKX({}) cancel-batch-orders invalid JSON: {}",
                    acc.account_id, text_c
                ));
                continue;
            };
            let Some(resp_items) = resp_json.get("data").and_then(Value::as_array) else {
                report.failed += chunk.len();
                report.errors.push(format!(
                    "OKX({}) cancel-batch-orders missing data array: {}",
                    acc.account_id, text_c
                ));
                continue;
            };
            let mut by_ord_id: HashMap<&str, &Value> = HashMap::with_capacity(resp_items.len());
            for ri in resp_items {
                if let Some(oid) = ri.get("ordId").and_then(Value::as_str).map(str::trim) {
                    if !oid.is_empty() {
                        by_ord_id.insert(oid, ri);
                    }
                }
            }
            for (idx, (inst_id, ord_id)) in chunk.iter().enumerate() {
                let matched = by_ord_id
                    .get(ord_id.as_str())
                    .copied()
                    .or_else(|| resp_items.get(idx));
                match matched {
                    Some(ri) if ri.get("sCode").and_then(Value::as_str) == Some("0") => {
                        report.canceled += 1;
                    }
                    Some(ri) => {
                        let s_code = ri.get("sCode").and_then(Value::as_str).unwrap_or("missing");
                        let s_msg = ri.get("sMsg").and_then(Value::as_str).unwrap_or("");
                        report.failed += 1;
                        report.errors.push(format!(
                            "OKX({}) cancel failed instId={} ordId={} sCode={} sMsg={}",
                            acc.account_id, inst_id, ord_id, s_code, s_msg
                        ));
                    }
                    None => {
                        report.failed += 1;
                        report.errors.push(format!(
                            "OKX({}) cancel missing per-order receipt instId={} ordId={}",
                            acc.account_id, inst_id, ord_id
                        ));
                    }
                }
            }
        }

        if page_len < OKX_PENDING_PAGE_LIMIT {
            if after_cursor.is_some() {
                // 分页游标扫完最后一页后，再回到首页做一次全量清空确认（防止撤单期间新滑入首页的残余挂单漏撤）
                after_cursor = None;
                if batch.is_empty() {
                    break;
                }
            } else {
                break;
            }
        } else if batch.is_empty() {
            // 当前页全部不匹配 symbol_filter 或已尝试过，必须用 `after` 游标继续向后翻页
            if after_cursor == last_ord_id_in_page || last_ord_id_in_page.is_none() {
                break;
            }
            after_cursor = last_ord_id_in_page;
        } else {
            // 当前满 100 单页已发起撤单：若全部成功则下轮重拉首页即可继续撤第 101+ 单；若有失败残留单则推进游标防卡死
            after_cursor = if report.failed > 0 {
                last_ord_id_in_page
            } else {
                None
            };
        }
    }
}


async fn cancel_all_hyperliquid_account(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    symbol_filter: Option<&str>,
    report: &mut CancelAllOrdersReport,
) {
    if acc.api_secret.trim().is_empty() {
        return;
    }
    let signer = match HyperliquidEip712Signer::from_private_key_hex(&acc.api_secret) {
        Ok(s) => s,
        Err(e) => {
            report.failed += 1;
            report.errors.push(format!(
                "Hyperliquid({}) invalid signer private key: {}",
                acc.account_id, e
            ));
            return;
        }
    };
    let user_addr = if !acc.api_key.trim().is_empty() {
        match normalize_eth_address(&acc.api_key) {
            Ok(a) => a,
            Err(e) => {
                report.failed += 1;
                report.errors.push(format!(
                    "Hyperliquid({}) invalid master address '{}': {}",
                    acc.account_id, acc.api_key, e
                ));
                return;
            }
        }
    } else {
        signer.address_hex().to_string()
    };
    let cfg = exec.config_mgr.get_arc();
    let raw = cfg.exchanges.hyperliquid.perp_rest_url.trim_end_matches('/');
    let is_local = raw.contains("127.0.0.1") || raw.contains("localhost");
    let (base, is_mainnet) = if acc.is_testnet && !is_local {
        ("https://api.hyperliquid-testnet.xyz", false)
    } else {
        (raw, !raw.to_ascii_lowercase().contains("testnet"))
    };
    let resp = match exec
        .client
        .post(format!("{}/info", base))
        .json(&json!({ "type": "openOrders", "user": user_addr }))
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            report.failed += 1;
            report.errors.push(format!(
                "Hyperliquid({}) openOrders transport error: {}",
                acc.account_id, e
            ));
            return;
        }
    };
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        report.failed += 1;
        report.errors.push(format!(
            "Hyperliquid({}) openOrders HTTP {}: {}",
            acc.account_id,
            status.as_u16(),
            text
        ));
        return;
    }
    let items = match serde_json::from_str::<Value>(&text) {
        Ok(Value::Array(arr)) => arr,
        _ => {
            report.failed += 1;
            report.errors.push(format!(
                "Hyperliquid({}) openOrders invalid JSON array: {}",
                acc.account_id, text
            ));
            return;
        }
    };

    for item in items {
        let coin = item["coin"].as_str().unwrap_or_default().trim();
        let Some(oid) = item["oid"].as_u64() else {
            report.failed += 1;
            report.errors.push(format!(
                "Hyperliquid({}) openOrder missing numeric oid: {}",
                acc.account_id, item
            ));
            continue;
        };

        // 原生支持 Hyperliquid `@<spot_index>` 现货、`PURR/USDC` 显式现货对与永续合约 `coin`
        let asset_id = if let Some(idx_str) = coin.strip_prefix('@') {
            let Ok(spot_idx) = idx_str.parse::<u32>() else {
                report.failed += 1;
                report.errors.push(format!(
                    "Hyperliquid({}) invalid @spot_index '{}' for oid={}",
                    acc.account_id, coin, oid
                ));
                continue;
            };
            if let Some(sym_f) = symbol_filter.map(str::trim).filter(|s| !s.is_empty()) {
                if !coin.eq_ignore_ascii_case(sym_f) {
                    match resolve_hyperliquid_spot_symbol_by_index(
                        &exec.client,
                        base,
                        is_mainnet,
                        spot_idx,
                    )
                    .await
                    {
                        Ok(Some(canon_sym)) => {
                            let base_coin = canon_sym.split('/').next().unwrap_or(&canon_sym);
                            let sym_f_base = sym_f.split('/').next().unwrap_or(sym_f);
                            if !canon_sym.eq_ignore_ascii_case(sym_f)
                                && !base_coin.eq_ignore_ascii_case(sym_f_base)
                            {
                                continue;
                            }
                        }
                        Ok(None) => {
                            report.failed += 1;
                            report.errors.push(format!(
                                "Hyperliquid({}) unknown @spot_index '{}' in spotMeta for oid={}",
                                acc.account_id, coin, oid
                            ));
                            continue;
                        }
                        Err(e) => {
                            report.failed += 1;
                            report.errors.push(format!(
                                "Hyperliquid({}) spotMeta lookup failed for '{}' oid={}: {}",
                                acc.account_id, coin, oid, e
                            ));
                            continue;
                        }
                    }
                }
            }
            10_000 + spot_idx
        } else if coin.contains('/') {
            let norm_sym = coin.to_uppercase();
            if let Some(sym_f) = symbol_filter.map(str::trim).filter(|s| !s.is_empty()) {
                if !norm_sym.eq_ignore_ascii_case(sym_f) {
                    continue;
                }
            }
            match resolve_hyperliquid_asset_meta(
                &exec.client,
                base,
                is_mainnet,
                InstrumentType::Spot,
                &norm_sym,
            )
            .await
            {
                Ok((aid, _)) => aid,
                Err(e) => {
                    report.failed += 1;
                    report.errors.push(format!(
                        "Hyperliquid({}) resolve spot asset '{}' failed for oid={}: {}",
                        acc.account_id, norm_sym, oid, e
                    ));
                    continue;
                }
            }
        } else {
            let coin_up = coin.to_uppercase();
            if let Some(sym_f) = symbol_filter.map(str::trim).filter(|s| !s.is_empty()) {
                let sym_f_base = sym_f.split('/').next().unwrap_or(sym_f);
                if !coin_up.eq_ignore_ascii_case(sym_f_base) {
                    continue;
                }
            }
            let norm_sym = format!("{}/USDT", coin_up);
            match resolve_hyperliquid_asset_meta(
                &exec.client,
                base,
                is_mainnet,
                InstrumentType::Perp,
                &norm_sym,
            )
            .await
            {
                Ok((aid, _)) => aid,
                Err(e) => {
                    report.failed += 1;
                    report.errors.push(format!(
                        "Hyperliquid({}) resolve perp asset '{}' failed for oid={}: {}",
                        acc.account_id, coin_up, oid, e
                    ));
                    continue;
                }
            }
        };

        let nonce_ms = next_hyperliquid_nonce_ms(signer.address_hex(), acc.clock_offset_ms);
        let payload = match signer.sign_cancel_action(asset_id, oid, nonce_ms, None, is_mainnet) {
            Ok(p) => p,
            Err(e) => {
                report.failed += 1;
                report.errors.push(format!(
                    "Hyperliquid({}) sign cancel failed oid={}: {}",
                    acc.account_id, oid, e
                ));
                continue;
            }
        };
        let r = match exec
            .client
            .post(format!("{}/exchange", base))
            .json(&payload)
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(e) => {
                report.failed += 1;
                report.errors.push(format!(
                    "Hyperliquid({}) cancel transport error coin={} oid={}: {}",
                    acc.account_id, coin, oid, e
                ));
                continue;
            }
        };
        let st_c = r.status();
        let body_c = r.text().await.unwrap_or_default();
        if !st_c.is_success() {
            report.failed += 1;
            report.errors.push(format!(
                "Hyperliquid({}) cancel HTTP {} coin={} oid={}: {}",
                acc.account_id,
                st_c.as_u16(),
                coin,
                oid,
                body_c
            ));
            continue;
        }
        let Ok(val_c) = serde_json::from_str::<Value>(&body_c) else {
            report.failed += 1;
            report.errors.push(format!(
                "Hyperliquid({}) cancel invalid JSON coin={} oid={}: {}",
                acc.account_id, coin, oid, body_c
            ));
            continue;
        };
        let top_ok = val_c.get("status").and_then(Value::as_str) == Some("ok");
        let statuses = val_c
            .get("response")
            .and_then(|res| res.get("data"))
            .and_then(|d| d.get("statuses"))
            .and_then(Value::as_array);
        match (top_ok, statuses) {
            (true, Some(arr)) if !arr.is_empty() => {
                let first_err = arr
                    .iter()
                    .find_map(|s| s.get("error").and_then(Value::as_str));
                if let Some(err_msg) = first_err {
                    report.failed += 1;
                    report.errors.push(format!(
                        "Hyperliquid({}) cancel rejected coin={} oid={}: {}",
                        acc.account_id, coin, oid, err_msg
                    ));
                } else {
                    report.canceled += 1;
                }
            }
            _ => {
                report.failed += 1;
                report.errors.push(format!(
                    "Hyperliquid({}) cancel unexpected status coin={} oid={}: {}",
                    acc.account_id, coin, oid, body_c
                ));
            }
        }
    }
}


/// AstralX 全账户 **100% 现货（Spot）+ 100% 永续合约（Perp）** 挂单全量撤除（彻底消除此前漏撤永续合约挂单的盲区）。
async fn cancel_all_astralx_account(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    symbol_filter: Option<&str>,
    report: &mut CancelAllOrdersReport,
) {
    if acc.api_key.is_empty() {
        return;
    }
    let secret = if acc.api_secret.trim().is_empty() {
        acc.api_key.as_str()
    } else {
        acc.api_secret.as_str()
    };
    let cfg = exec.config_mgr.get_arc();
    let spot_base = cfg.exchanges.astralx.spot_rest_url.trim_end_matches('/');
    let perp_base = cfg.exchanges.astralx.perp_rest_url.trim_end_matches('/');

    for (label, base, open_path, cancel_path) in [
        (
            "Spot",
            spot_base,
            "/openapi/openOrders",
            "/openapi/spot/order/cancel",
        ),
        (
            "Perp",
            perp_base,
            "/openapi/contract/openOrders",
            "/openapi/contract/cancelOrder",
        ),
    ] {
        let ts = Utc::now().timestamp_millis() + acc.clock_offset_ms;
        let mut params = BTreeMap::new();
        params.insert("recvWindow".to_string(), "5000".to_string());
        params.insert("timestamp".to_string(), ts.to_string());
        let (qs, sig) = sign_astralx_query(&params, secret);
        let resp = match exec
            .client
            .get(format!("{}{}?{}&signature={}", base, open_path, qs, sig))
            .header("APIKEY-HEADER", &acc.api_key)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                report.failed += 1;
                report.errors.push(format!(
                    "AstralX({}) {} {} transport error: {}",
                    acc.account_id, label, open_path, e
                ));
                continue;
            }
        };
        let Ok(val) = resp.json::<Value>().await else {
            continue;
        };
        let arr_opt = val
            .get("data")
            .and_then(|d| d.as_array().or_else(|| d.get("list").and_then(Value::as_array)))
            .or_else(|| val.as_array());
        let Some(arr) = arr_opt else {
            continue;
        };
        for item in arr {
            let sym = item["symbol"].as_str().unwrap_or_default().trim();
            let ord_id = item["orderId"]
                .as_str()
                .map(|s| s.trim().to_string())
                .or_else(|| item["orderId"].as_i64().map(|n| n.to_string()))
                .unwrap_or_default();
            if sym.is_empty() || ord_id.is_empty() {
                continue;
            }
            if let Some(f) = symbol_filter {
                let norm = normalize_compact_quote_symbol(sym, "USDT");
                if !norm.eq_ignore_ascii_case(f.trim()) {
                    continue;
                }
            }
            let mut cp = BTreeMap::new();
            cp.insert("orderId".to_string(), ord_id.clone());
            cp.insert("recvWindow".to_string(), "5000".to_string());
            cp.insert("symbol".to_string(), sym.to_string());
            cp.insert(
                "timestamp".to_string(),
                (Utc::now().timestamp_millis() + acc.clock_offset_ms).to_string(),
            );
            let (cq, cs) = sign_astralx_query(&cp, secret);
            match exec
                .client
                .post(format!("{}{}?{}&signature={}", base, cancel_path, cq, cs))
                .header("APIKEY-HEADER", &acc.api_key)
                .send()
                .await
            {
                Ok(r) if r.status().is_success() => {
                    let body = r.text().await.unwrap_or_default();
                    let code_ok = serde_json::from_str::<Value>(&body)
                        .ok()
                        .and_then(|v| {
                            v.get("code")
                                .map(|c| c.as_i64() == Some(0) || c.as_str() == Some("0"))
                        })
                        .unwrap_or(true);
                    if code_ok {
                        report.canceled += 1;
                    } else {
                        report.failed += 1;
                        report.errors.push(format!(
                            "AstralX({}) {} cancel rejected sym={} orderId={}: {}",
                            acc.account_id, label, sym, ord_id, body
                        ));
                    }
                }
                Ok(r) => {
                    report.failed += 1;
                    report.errors.push(format!(
                        "AstralX({}) {} cancel HTTP {} sym={} orderId={}",
                        acc.account_id,
                        label,
                        r.status().as_u16(),
                        sym,
                        ord_id
                    ));
                }
                Err(e) => {
                    report.failed += 1;
                    report.errors.push(format!(
                        "AstralX({}) {} cancel transport error sym={} orderId={}: {}",
                        acc.account_id, label, sym, ord_id, e
                    ));
                }
            }
        }
    }
}

fn extract_hotcoin_spot_entrust_rows(val: &Value) -> Vec<Value> {
    if let Some(d) = val.get("data") {
        if let Some(arr) = d
            .as_array()
            .or_else(|| d.get("entrutsCur").and_then(Value::as_array))
            .or_else(|| d.get("entrustsCur").and_then(Value::as_array))
            .or_else(|| d.get("list").and_then(Value::as_array))
        {
            return arr.clone();
        }
    }
    val.as_array().cloned().unwrap_or_default()
}

/// Hotcoin 全账户 **100% 现货（Spot）+ 100% 永续合约（Perp）** 全币对挂单撤除：
/// 先查询账户级全量活跃委托并结合冻结资产、交易所全量合约/交易对列表、合约目录与行情表发现所有配置列表外币对，逐一撤净。
async fn cancel_all_hotcoin_account(
    exec: &LiveRestExecutor,
    acc: &SubAccountCredential,
    symbol_filter: Option<&str>,
    report: &mut CancelAllOrdersReport,
) {
    if acc.api_key.is_empty() || acc.api_secret.is_empty() {
        return;
    }
    let cfg = exec.config_mgr.get_arc();
    let spot_base = cfg.exchanges.hotcoin.spot_rest_url.trim_end_matches('/');
    let perp_base = cfg.exchanges.hotcoin.perp_rest_url.trim_end_matches('/');
    let spot_host = extract_host_from_base_url(spot_base, "api.hotcoinfin.com");
    let perp_host = extract_host_from_base_url(perp_base, "api-ct.hotcoin.fit");

    // ---------------- 1. 现货（Spot）100% 全币对活跃挂单发现与撤除 ----------------
    let mut spot_orders_to_cancel: Vec<(String, String)> = Vec::new();
    let mut seen_spot_ids: HashSet<String> = HashSet::new();

    let mut push_spot_row = |row: &Value, default_sym: Option<&str>| {
        let oid = row
            .get("id")
            .or_else(|| row.get("orderId"))
            .and_then(|v| {
                v.as_str()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
                    .or_else(|| v.as_u64().map(|n| n.to_string()))
            });
        let Some(oid) = oid else {
            return;
        };
        let raw_sym = row
            .get("symbol")
            .or_else(|| row.get("sellShortName"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(default_sym)
            .unwrap_or_default();
        if let Some(f) = symbol_filter {
            if !raw_sym.is_empty() {
                let norm = normalize_compact_quote_symbol(&raw_sym.replace('_', "/"), "USDT");
                if !norm.eq_ignore_ascii_case(f.trim()) {
                    return;
                }
            }
        }
        if seen_spot_ids.insert(oid.clone()) {
            spot_orders_to_cancel.push((raw_sym.to_string(), oid));
        }
    };

    if symbol_filter.is_none() {
        // 1a. 优先调用不带 symbol 的账户级全量当前委托查询
        let iso = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
            .to_rfc3339_opts(SecondsFormat::Secs, true);
        let mut qp = BTreeMap::new();
        qp.insert("AccessKeyId".to_string(), acc.api_key.clone());
        qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        qp.insert("SignatureVersion".to_string(), "2".to_string());
        qp.insert("Timestamp".to_string(), iso);
        qp.insert("count".to_string(), "100".to_string());
        qp.insert("type".to_string(), "1".to_string());
        let (qq, qs) = sign_hotcoin_v2("GET", &spot_host, "/v1/order/entrust", &qp, &acc.api_secret);
        if let Ok(resp) = exec
            .client
            .get(format!(
                "{}/v1/order/entrust?{}&Signature={}",
                spot_base,
                qq,
                hotcoin_percent_encode(&qs)
            ))
            .send()
            .await
        {
            if let Ok(val) = resp.json::<Value>().await {
                for row in extract_hotcoin_spot_entrust_rows(&val) {
                    push_spot_row(&row, None);
                }
            }
        }
    }

    // 1b. 构建全量候选现货币对集合（覆盖 `/v1/balance` 冻结币种、`/v1/common/symbols`、Catalog、MarketStore 与 `cfg.symbols`）
    let mut spot_hc_symbols: HashSet<String> = HashSet::new();
    if let Some(f) = symbol_filter {
        spot_hc_symbols.insert(to_exchange_symbol(
            ExchangeId::Hotcoin,
            f.trim(),
            InstrumentType::Spot,
        ));
    } else {
        for s in &cfg.symbols {
            spot_hc_symbols.insert(to_exchange_symbol(
                ExchangeId::Hotcoin,
                s,
                InstrumentType::Spot,
            ));
        }
        for book in exec.store.books_for_exchange(ExchangeId::Hotcoin, 1) {
            if book.instrument == InstrumentType::Spot {
                spot_hc_symbols.insert(to_exchange_symbol(
                    ExchangeId::Hotcoin,
                    &book.symbol,
                    InstrumentType::Spot,
                ));
            }
        }
        // 从 `/v1/balance` 识别任何 `frozen > 0` 的币种，自动派生 `coin_usdt` / `coin_usdc`（任何挂单必冻结资产！）
        let mut frozen_coins: HashSet<String> = HashSet::new();
        let iso_b = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
            .to_rfc3339_opts(SecondsFormat::Secs, true);
        let mut bp = BTreeMap::new();
        bp.insert("AccessKeyId".to_string(), acc.api_key.clone());
        bp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        bp.insert("SignatureVersion".to_string(), "2".to_string());
        bp.insert("Timestamp".to_string(), iso_b);
        let (bq, bs) = sign_hotcoin_v2("GET", &spot_host, "/v1/balance", &bp, &acc.api_secret);
        if let Ok(resp) = exec
            .client
            .get(format!(
                "{}/v1/balance?{}&Signature={}",
                spot_base,
                bq,
                hotcoin_percent_encode(&bs)
            ))
            .send()
            .await
        {
            if let Ok(val) = resp.json::<Value>().await {
                if let Some(wallets) = val
                    .get("data")
                    .and_then(|d| d.get("wallet").or(Some(d)))
                    .and_then(Value::as_array)
                {
                    for w in wallets {
                        let frozen = parse_json_decimal(w.get("frozen"));
                        if frozen > Decimal::ZERO {
                            if let Some(sym_name) = w
                                .get("shortName")
                                .or_else(|| w.get("symbol"))
                                .or_else(|| w.get("coin"))
                                .and_then(Value::as_str)
                            {
                                let lower = sym_name.trim().to_ascii_lowercase();
                                if !lower.is_empty() {
                                    frozen_coins.insert(lower.clone());
                                    if !matches!(lower.as_str(), "usdt" | "usdc") {
                                        spot_hc_symbols.insert(format!("{}_usdt", lower));
                                        spot_hc_symbols.insert(format!("{}_usdc", lower));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        // 查询 `/v1/common/symbols`：若 `usdt`/`usdc` 存在冻结（买单冻结计价币）或返回有限交易对列表，全部纳入扫描！
        if let Ok(resp) = exec
            .client
            .get(format!("{}/v1/common/symbols", spot_base))
            .send()
            .await
        {
            if let Ok(val) = resp.json::<Value>().await {
                if let Some(arr) = val.get("data").and_then(Value::as_array) {
                    let quote_frozen =
                        frozen_coins.contains("usdt") || frozen_coins.contains("usdc");
                    for item in arr {
                        let Some(raw_s) = item.get("symbol").and_then(Value::as_str) else {
                            continue;
                        };
                        let clean = raw_s.trim().to_ascii_lowercase();
                        if clean.is_empty() {
                            continue;
                        }
                        if arr.len() <= 128
                            || quote_frozen
                            || frozen_coins
                                .iter()
                                .any(|fc| clean.starts_with(&format!("{}_", fc)))
                        {
                            spot_hc_symbols.insert(clean);
                        }
                    }
                }
            }
        }
    }

    for hc_sym in spot_hc_symbols {
        if hc_sym.is_empty() {
            continue;
        }
        let iso = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
            .to_rfc3339_opts(SecondsFormat::Secs, true);
        let mut qp = BTreeMap::new();
        qp.insert("AccessKeyId".to_string(), acc.api_key.clone());
        qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        qp.insert("SignatureVersion".to_string(), "2".to_string());
        qp.insert("Timestamp".to_string(), iso);
        qp.insert("count".to_string(), "100".to_string());
        qp.insert("symbol".to_string(), hc_sym.clone());
        qp.insert("type".to_string(), "1".to_string());
        let (qq, qs) = sign_hotcoin_v2("GET", &spot_host, "/v1/order/entrust", &qp, &acc.api_secret);
        let Ok(resp) = exec
            .client
            .get(format!(
                "{}/v1/order/entrust?{}&Signature={}",
                spot_base,
                qq,
                hotcoin_percent_encode(&qs)
            ))
            .send()
            .await
        else {
            continue;
        };
        let Ok(val) = resp.json::<Value>().await else {
            continue;
        };
        for row in extract_hotcoin_spot_entrust_rows(&val) {
            push_spot_row(&row, Some(hc_sym.as_str()));
        }
    }

    for (raw_sym, oid) in spot_orders_to_cancel {
        let iso_c = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
            .to_rfc3339_opts(SecondsFormat::Secs, true);
        let mut cp = BTreeMap::new();
        cp.insert("AccessKeyId".to_string(), acc.api_key.clone());
        cp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        cp.insert("SignatureVersion".to_string(), "2".to_string());
        cp.insert("Timestamp".to_string(), iso_c);
        cp.insert("id".to_string(), oid.clone());
        let (cq, cs) = sign_hotcoin_v2("POST", &spot_host, "/v1/order/cancel", &cp, &acc.api_secret);
        match exec
            .client
            .post(format!(
                "{}/v1/order/cancel?{}&Signature={}",
                spot_base,
                cq,
                hotcoin_percent_encode(&cs)
            ))
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => {
                let text = r.text().await.unwrap_or_default();
                let code_ok = serde_json::from_str::<Value>(&text)
                    .ok()
                    .and_then(|v| v.get("code").and_then(Value::as_i64))
                    .is_none_or(|c| c == 200 || c == 0);
                if code_ok {
                    report.canceled += 1;
                } else {
                    report.failed += 1;
                    report.errors.push(format!(
                        "Hotcoin({}) Spot cancel rejected sym={} id={}: {}",
                        acc.account_id, raw_sym, oid, text
                    ));
                }
            }
            Ok(r) => {
                report.failed += 1;
                report.errors.push(format!(
                    "Hotcoin({}) Spot cancel HTTP {} sym={} id={}",
                    acc.account_id,
                    r.status().as_u16(),
                    raw_sym,
                    oid
                ));
            }
            Err(e) => {
                report.failed += 1;
                report.errors.push(format!(
                    "Hotcoin({}) Spot cancel transport error sym={} id={}: {}",
                    acc.account_id, raw_sym, oid, e
                ));
            }
        }
    }

    // ---------------- 2. 永续合约（Perp）100% 全合约代码活跃挂单发现与撤除 ----------------
    let mut perp_orders_to_cancel: Vec<(String, String)> = Vec::new();
    let mut seen_perp_orders: HashSet<(String, String)> = HashSet::new();

    let mut push_perp_row = |row: &Value, default_code: Option<&str>| {
        let oid = row
            .get("orderId")
            .or_else(|| row.get("id"))
            .and_then(|v| {
                v.as_str()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
                    .or_else(|| v.as_u64().map(|n| n.to_string()))
            });
        let code = row
            .get("contractCode")
            .or_else(|| row.get("productCode"))
            .or_else(|| row.get("symbol"))
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .or_else(|| default_code.map(|s| s.trim().to_ascii_lowercase()));
        let (Some(code), Some(oid)) = (code, oid) else {
            return;
        };
        if let Some(f) = symbol_filter {
            let norm = normalize_compact_quote_symbol(&code, "USDT");
            if !norm.eq_ignore_ascii_case(f.trim()) {
                return;
            }
        }
        if seen_perp_orders.insert((code.clone(), oid.clone())) {
            perp_orders_to_cancel.push((code, oid));
        }
    };

    if symbol_filter.is_none() {
        // 2a. 优先查询账户级全量永续活跃委托 `/api/v1/perpetual/orders`
        let q_all_path = "/api/v1/perpetual/orders";
        let iso_all = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
            .to_rfc3339_opts(SecondsFormat::Millis, true);
        let mut qp = BTreeMap::new();
        qp.insert("AccessKeyId".to_string(), acc.api_key.clone());
        qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        qp.insert("SignatureVersion".to_string(), "2".to_string());
        qp.insert("Timestamp".to_string(), iso_all);
        let (qq, qs) = sign_hotcoin_v2("GET", &perp_host, q_all_path, &qp, &acc.api_secret);
        if let Ok(resp) = exec
            .client
            .get(format!(
                "{}{}?{}&Signature={}",
                perp_base,
                q_all_path,
                qq,
                hotcoin_percent_encode(&qs)
            ))
            .send()
            .await
        {
            if let Ok(val) = resp.json::<Value>().await {
                if let Some(arr) = val
                    .get("data")
                    .and_then(|d| d.get("list").or(Some(d)))
                    .and_then(Value::as_array)
                {
                    for row in arr {
                        push_perp_row(row, None);
                    }
                }
            }
        }
    }

    // 2b. 构建全量永续合约代码集合（覆盖 `/api/v1/perpetual/products`、MarketStore 与 `cfg.symbols`，绝不局限于 `cfg.symbols`）
    let mut perp_codes: HashSet<String> = HashSet::new();
    if let Some(f) = symbol_filter {
        perp_codes.insert(
            to_exchange_symbol(ExchangeId::Hotcoin, f.trim(), InstrumentType::Perp)
                .to_ascii_lowercase(),
        );
    } else {
        for s in &cfg.symbols {
            perp_codes.insert(
                to_exchange_symbol(ExchangeId::Hotcoin, s, InstrumentType::Perp)
                    .to_ascii_lowercase(),
            );
        }
        for book in exec.store.books_for_exchange(ExchangeId::Hotcoin, 1) {
            if book.instrument == InstrumentType::Perp {
                perp_codes.insert(
                    to_exchange_symbol(ExchangeId::Hotcoin, &book.symbol, InstrumentType::Perp)
                        .to_ascii_lowercase(),
                );
            }
        }
        if let Ok(resp) = exec
            .client
            .get(format!("{}/api/v1/perpetual/products", perp_base))
            .send()
            .await
        {
            if let Ok(val) = resp.json::<Value>().await {
                if let Some(arr) = val
                    .get("data")
                    .and_then(|d| d.get("list").or(Some(d)))
                    .and_then(Value::as_array)
                    .or_else(|| val.as_array())
                {
                    for prod in arr {
                        if let Some(c) = prod
                            .get("code")
                            .or_else(|| prod.get("contractCode"))
                            .or_else(|| prod.get("symbol"))
                            .and_then(Value::as_str)
                        {
                            let clean = c.trim().to_ascii_lowercase();
                            if !clean.is_empty() {
                                perp_codes.insert(clean);
                            }
                        }
                    }
                }
            }
        }
    }

    for code in perp_codes {
        if code.is_empty() {
            continue;
        }
        let q_path = format!("/api/v1/perpetual/products/{}/orders", code);
        let iso_ts = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
            .to_rfc3339_opts(SecondsFormat::Millis, true);
        let mut qp = BTreeMap::new();
        qp.insert("AccessKeyId".to_string(), acc.api_key.clone());
        qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        qp.insert("SignatureVersion".to_string(), "2".to_string());
        qp.insert("Timestamp".to_string(), iso_ts);
        let (qq, qs) = sign_hotcoin_v2("GET", &perp_host, &q_path, &qp, &acc.api_secret);
        let Ok(resp) = exec
            .client
            .get(format!(
                "{}{}?{}&Signature={}",
                perp_base,
                q_path,
                qq,
                hotcoin_percent_encode(&qs)
            ))
            .send()
            .await
        else {
            continue;
        };
        let Ok(val) = resp.json::<Value>().await else {
            continue;
        };
        let Some(arr) = val
            .get("data")
            .and_then(|d| d.get("list").or(Some(d)))
            .and_then(Value::as_array)
        else {
            continue;
        };
        for ord in arr {
            push_perp_row(ord, Some(code.as_str()));
        }
    }

    for (code, oid) in perp_orders_to_cancel {
        let c_path = format!("/api/v1/perpetual/products/{}/cancel-order", code);
        let iso_c = (Utc::now() + chrono::Duration::milliseconds(acc.clock_offset_ms))
            .to_rfc3339_opts(SecondsFormat::Millis, true);
        let mut cp = BTreeMap::new();
        cp.insert("AccessKeyId".to_string(), acc.api_key.clone());
        cp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        cp.insert("SignatureVersion".to_string(), "2".to_string());
        cp.insert("Timestamp".to_string(), iso_c);
        let (cq, cs) = sign_hotcoin_v2("POST", &perp_host, &c_path, &cp, &acc.api_secret);
        match exec
            .client
            .post(format!(
                "{}{}?{}&Signature={}",
                perp_base,
                c_path,
                cq,
                hotcoin_percent_encode(&cs)
            ))
            .json(&json!({ "orderId": oid }))
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => {
                let text = r.text().await.unwrap_or_default();
                let code_ok = serde_json::from_str::<Value>(&text)
                    .ok()
                    .and_then(|v| v.get("code").and_then(Value::as_i64))
                    .is_none_or(|c| c == 200 || c == 0);
                if code_ok {
                    report.canceled += 1;
                } else {
                    report.failed += 1;
                    report.errors.push(format!(
                        "Hotcoin({}) Perp cancel rejected code={} orderId={}: {}",
                        acc.account_id, code, oid, text
                    ));
                }
            }
            Ok(r) => {
                report.failed += 1;
                report.errors.push(format!(
                    "Hotcoin({}) Perp cancel HTTP {} code={} orderId={}",
                    acc.account_id,
                    r.status().as_u16(),
                    code,
                    oid
                ));
            }
            Err(e) => {
                report.failed += 1;
                report.errors.push(format!(
                    "Hotcoin({}) Perp cancel transport error code={} orderId={}: {}",
                    acc.account_id, code, oid, e
                ));
            }
        }
    }
}

#[cfg(test)]
mod fee_parser_tests {
    use super::*;

    /// 验证 Binance 现货/永续、OKX 符号反转、Bybit 与 Hyperliquid 费率解析精度。
    #[test]
    fn parses_live_venue_fee_profiles_with_exact_signs() {
        let bn_spot = json!({
            "makerCommission": 10,
            "takerCommission": 10,
            "commissionRates": { "maker": "0.00075", "taker": "0.00095" }
        });
        assert_eq!(
            parse_binance_spot_fees(&bn_spot),
            (Some(dec!(7.5)), Some(dec!(9.5)))
        );
        let bn_legacy = json!({ "makerCommission": 10, "takerCommission": 15 });
        assert_eq!(
            parse_binance_spot_fees(&bn_legacy),
            (Some(dec!(10)), Some(dec!(15)))
        );

        let bn_comm = json!({ "makerCommissionRate": "0.0002", "takerCommissionRate": "0.0005" });
        let bn_acct = json!({ "feeTier": 2 });
        assert_eq!(
            parse_binance_perp_commission(&bn_comm, Some(&bn_acct)),
            (Some("VIP2".to_string()), Some(dec!(2)), Some(dec!(5)))
        );

        // OKX V5: 负数表示收取手续费，正数表示 Maker 返佣
        let okx_fee = json!({
            "data": [{ "level": "Lv1", "maker": "-0.0008", "taker": "-0.0010" }]
        });
        assert_eq!(
            parse_okx_trade_fee(&okx_fee),
            (Some("OKX Lv1".to_string()), Some(dec!(8)), Some(dec!(10)))
        );
        let okx_rebate = json!({
            "data": [{ "level": "Lv5", "maker": "0.00005", "taker": "-0.0003" }]
        });
        assert_eq!(
            parse_okx_trade_fee(&okx_rebate),
            (Some("OKX Lv5".to_string()), Some(dec!(-0.5)), Some(dec!(3)))
        );

        let bybit_fee = json!({
            "result": { "list": [{ "makerFeeRate": "0.0002", "takerFeeRate": "0.00055" }] }
        });
        assert_eq!(
            parse_bybit_fee_rate(&bybit_fee),
            (Some(dec!(2)), Some(dec!(5.5)))
        );

        let hl_fee = json!({
            "userAddRate": "0.00015",
            "userCrossRate": "0.00045",
            "userSpotAddRate": "0.0004",
            "userSpotCrossRate": "0.0007"
        });
        let hl_profile = parse_hyperliquid_user_fees(&hl_fee);
        assert_eq!(hl_profile.source, "exchange_api");
        assert_eq!(hl_profile.perp_maker_bps, Some(dec!(1.5)));
        assert_eq!(hl_profile.perp_taker_bps, Some(dec!(4.5)));
        assert_eq!(hl_profile.spot_maker_bps, Some(dec!(4)));
        assert_eq!(hl_profile.spot_taker_bps, Some(dec!(7)));
    }

    /// 验证 HTTP 500 业务错误码（如 AstralX 20401）保持 AuthRejected，无业务码的 502/503/504 归类为 TransportUnreachable。
    #[test]
    fn classifies_http_auth_rejection_vs_gateway_unreachable() {
        assert_eq!(
            classify_http_failure_outcome(
                reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                r#"{"code":20401,"msg":"Authentication failed, login again"}"#,
            ),
            CredentialVerifyOutcome::AuthRejected
        );
        assert_eq!(
            classify_http_failure_outcome(reqwest::StatusCode::BAD_GATEWAY, "<html>502</html>"),
            CredentialVerifyOutcome::TransportUnreachable
        );
        assert_eq!(
            classify_http_failure_outcome(
                reqwest::StatusCode::GATEWAY_TIMEOUT,
                "upstream timed out",
            ),
            CredentialVerifyOutcome::TransportUnreachable
        );
        assert_eq!(
            classify_http_failure_outcome(
                reqwest::StatusCode::UNAUTHORIZED,
                r#"{"code":-2015,"msg":"Invalid API-key"}"#,
            ),
            CredentialVerifyOutcome::AuthRejected
        );
    }

    /// Round 6 Group 1 回归：验证六所穷举式钱包拓扑（`AstralX` & `Hotcoin` 物理隔离合约钱包）、
    /// AstralX/Hotcoin 合约钱包现金与权益拆分、Bybit UTA 组合保证金 `totalPositionIM` 及 OKX `imr` 解析。
    #[test]
    fn round6_exhaustive_wallet_topology_and_perp_margin_breakdown_parsers() {
        for ex in ExchangeId::ALL {
            assert_eq!(
                ex.has_physically_isolated_perp_wallet(),
                !ex.is_unified_cash_pool(),
                "has_physically_isolated_perp_wallet must be strict complement of is_unified_cash_pool"
            );
            match ex {
                ExchangeId::Okx | ExchangeId::Bybit => {
                    assert!(ex.is_unified_cash_pool());
                    assert!(!ex.has_physically_isolated_perp_wallet());
                }
                ExchangeId::Binance
                | ExchangeId::Hyperliquid
                | ExchangeId::Astralx
                | ExchangeId::Hotcoin => {
                    assert!(!ex.is_unified_cash_pool());
                    assert!(ex.has_physically_isolated_perp_wallet());
                }
            }
        }

        // AstralX `/openapi/contract/account` 现金 vs 含浮盈权益拆分 + 错误码 Fail-Closed
        let ax_ok = json!({
            "code": 0,
            "data": {
                "totalWalletBalance": "4500.25",
                "totalMarginBalance": "4625.75"
            }
        });
        let (ax_cash, ax_eq) =
            crate::execution::venues::astralx::parse_astralx_perp_cash_and_equity_usd(&ax_ok)
                .expect("valid AstralX perp account payload");
        assert_eq!(ax_cash, dec!(4500.25));
        assert_eq!(ax_eq, dec!(4625.75));
        assert!(
            crate::execution::venues::astralx::parse_astralx_perp_cash_and_equity_usd(
                &json!({"code": 20401, "msg": "auth failed"})
            )
            .is_err()
        );

        // Hotcoin `/api/v1/perpetual/account` 现金 vs 权益拆分 + 错误码 Fail-Closed
        let hc_ok = json!({
            "code": 200,
            "data": {
                "walletBalance": "3200.50",
                "unrealizedPnl": "-120.25"
            }
        });
        let (hc_cash, hc_eq) =
            crate::execution::venues::hotcoin::parse_hotcoin_perp_cash_and_equity_usd(&hc_ok)
                .expect("valid Hotcoin perp account payload");
        assert_eq!(hc_cash, dec!(3200.50));
        assert_eq!(hc_eq, dec!(3080.25));
        assert!(
            crate::execution::venues::hotcoin::parse_hotcoin_perp_cash_and_equity_usd(
                &json!({"code": 500, "msg": "internal error"})
            )
            .is_err()
        );

        // Bybit UTA 组合保证金：`coin[USDT|USDC].totalPositionIM` 优先，为 0 时回退 `(totalInitialMargin - totalOrderIM).max(0)`
        let bb_coin_im = json!({
            "retCode": 0,
            "result": {
                "list": [{
                    "totalInitialMargin": "2500.0",
                    "totalOrderIM": "300.0",
                    "coin": [
                        { "coin": "USDT", "totalPositionIM": "1200.5" },
                        { "coin": "USDC", "totalPositionIM": "799.5" }
                    ]
                }]
            }
        });
        assert_eq!(
            crate::execution::venues::bybit::parse_bybit_perp_initial_margin_usd(&bb_coin_im),
            Some(dec!(2000.0))
        );
        let bb_pm_fallback = json!({
            "retCode": 0,
            "result": {
                "list": [{
                    "totalInitialMargin": "1850.0",
                    "totalOrderIM": "250.0",
                    "coin": [
                        { "coin": "USDC", "totalPositionIM": "0" }
                    ]
                }]
            }
        });
        assert_eq!(
            crate::execution::venues::bybit::parse_bybit_perp_initial_margin_usd(&bb_pm_fallback),
            Some(dec!(1600.0))
        );

        // OKX `/api/v5/account/balance`：`details[USDT|USDC].imr` 汇总及顶层 `imr` 回退
        let okx_im = json!({
            "code": "0",
            "data": [{
                "imr": "1500.0",
                "details": [
                    { "ccy": "USDT", "imr": "900.25", "ordFrozen": "0" },
                    { "ccy": "USDC", "imr": "599.75", "ordFrozen": "0" }
                ]
            }]
        });
        assert_eq!(
            crate::execution::venues::okx::parse_okx_perp_initial_margin_usd(&okx_im),
            Some(dec!(1500.00))
        );
    }

    /// Round 6 Group 1.2 回归：验证 Hyperliquid `spotClearinghouseState` 正常返回 `{"balances":[]}` 时解析成功，
    /// 返回 HTTP 502 或缺失 `"balances"` 数组时严格 Fail-Closed 返回 `Err`（绝不静默吞错把现货计为 0）。
    #[tokio::test]
    async fn round6_hyperliquid_spot_clearinghouse_state_fails_closed_on_502_or_invalid_schema() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let spawn_hl_mock = |spot_status: &'static str, spot_body: &'static str| async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let handle = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    tokio::spawn(async move {
                        let mut data = Vec::with_capacity(512);
                        let mut tmp = [0u8; 512];
                        loop {
                            let Ok(n) = sock.read(&mut tmp).await else {
                                return;
                            };
                            if n == 0 {
                                break;
                            }
                            data.extend_from_slice(&tmp[..n]);
                            if let Some(hdr_end) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                                let hdr_str = String::from_utf8_lossy(&data[..hdr_end]);
                                let content_len = hdr_str
                                    .lines()
                                    .find_map(|l| {
                                        let (k, v) = l.split_once(':')?;
                                        k.trim()
                                            .eq_ignore_ascii_case("content-length")
                                            .then(|| v.trim().parse::<usize>().ok())
                                            .flatten()
                                    })
                                    .unwrap_or(0);
                                if data.len() >= hdr_end + 4 + content_len {
                                    break;
                                }
                            }
                        }
                        let req_str = String::from_utf8_lossy(&data);
                        let (st, body) = if req_str.contains("spotClearinghouseState") {
                            (spot_status, spot_body.to_string())
                        } else {
                            (
                                "200 OK",
                                json!({
                                    "marginSummary": { "accountValue": "1250.0" },
                                    "assetPositions": [{ "position": { "unrealizedPnl": "50.0" } }]
                                })
                                .to_string(),
                            )
                        };
                        let resp = format!(
                            "HTTP/1.1 {st}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    });
                }
            });
            (format!("http://{addr}"), handle)
        };

        let client = Client::new();
        let q = WalletBalanceQuery {
            exchange: ExchangeId::Hyperliquid,
            is_testnet: false,
            api_key: "0x1111111111111111111111111111111111111111",
            api_secret: "0x2222222222222222222222222222222222222222222222222222222222222222",
            passphrase: "",
            clock_offset_ms: 0,
        };

        // 1. 正向：`spotClearinghouseState` 返回合法 `{"balances":[]}` -> 解析成功且 `perp_wallet_balance_usd == 1200`
        let (ok_url, ok_srv) = spawn_hl_mock("200 OK", r#"{"balances":[]}"#).await;
        let ok_bd = fetch_hyperliquid_wallet_balance_breakdown_at(&client, &ok_url, &q)
            .await
            .expect("valid spotClearinghouseState with empty balances array must succeed");
        ok_srv.abort();
        assert_eq!(ok_bd.perp_wallet_balance_usd, Some(dec!(1200.0)));
        assert_eq!(ok_bd.perp_equity_usd, Some(dec!(1250.0)));
        assert!(ok_bd.spot_wallet_balances.is_empty());

        // 2. 负向 A：`spotClearinghouseState` 返回 HTTP 502 -> 必须 Fail-Closed 返回 `Err`
        let (err_url, err_srv) = spawn_hl_mock("502 Bad Gateway", r#"{"error":"bad gateway"}"#).await;
        let res_502 = fetch_hyperliquid_wallet_balance_breakdown_at(&client, &err_url, &q).await;
        err_srv.abort();
        assert!(
            res_502.is_err(),
            "HTTP 502 on spotClearinghouseState MUST fail closed instead of zeroing spot balances"
        );

        // 3. 负向 B：`spotClearinghouseState` 返回 HTTP 200 但缺失 `"balances"` 数组 -> 必须 Fail-Closed 返回 `Err`
        let (bad_url, bad_srv) = spawn_hl_mock("200 OK", r#"{"error":"rate limited"}"#).await;
        let res_bad_json =
            fetch_hyperliquid_wallet_balance_breakdown_at(&client, &bad_url, &q).await;
        bad_srv.abort();
        assert!(
            res_bad_json.is_err(),
            "Malformed 200 payload missing 'balances' array on spotClearinghouseState MUST fail closed"
        );
    }
}
