use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::str::FromStr;
use std::time::Duration;

use anyhow::{Context, Result};
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use base64::Engine;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::Sha256;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, http::HeaderValue, Message},
};

use crate::catalog::InstrumentSpec;
use crate::market::hotcoin::decode_hotcoin_ws_bytes;
use crate::market::store::MarketStore;
use crate::types::{to_exchange_symbol, AssetWalletStatus, ExchangeId, FeedSource, InstrumentType};

type HmacSha256 = Hmac<Sha256>;

/// 单个交易所同步目录与真实币种充提状态时可选携带的解密凭证。
#[derive(Debug, Default, Clone)]
pub struct VenueSyncCredentials {
    pub api_key: String,
    pub api_secret: String,
    pub passphrase: String,
}

/// 单次单交易所币对与币种同步的返回结果。
#[derive(Debug, Clone)]
pub struct FetchedVenueCatalog {
    pub specs: Vec<InstrumentSpec>,
    pub wallets: Vec<AssetWalletStatus>,
    pub wallet_auth_synced: bool,
    pub sync_source: String,
}

#[derive(Deserialize)]
struct BinanceExchangeInfoResp {
    #[serde(default)]
    symbols: Vec<BinanceSymbolRow>,
}

#[derive(Deserialize)]
struct BinanceSymbolRow {
    #[serde(default)]
    status: String,
    #[serde(rename = "contractType", default)]
    contract_type: String,
    #[serde(rename = "baseAsset", default)]
    base_asset: String,
    #[serde(rename = "quoteAsset", default)]
    quote_asset: String,
    #[serde(default)]
    filters: Vec<BinanceFilterRow>,
}

#[derive(Deserialize)]
struct BinanceFilterRow {
    #[serde(rename = "filterType", default)]
    filter_type: String,
    #[serde(rename = "tickSize", default)]
    tick_size: Option<String>,
    #[serde(rename = "stepSize", default)]
    step_size: Option<String>,
    #[serde(rename = "minQty", default)]
    min_qty: Option<String>,
    #[serde(rename = "minNotional", default)]
    min_notional: Option<String>,
    #[serde(default)]
    notional: Option<String>,
}

/// 解析正十进制数，失败或非正数时返回给定兜底值。
fn parse_pos_dec(opt: Option<&str>, fallback: Decimal) -> Decimal {
    opt.and_then(|s| Decimal::from_str(s.trim()).ok())
        .filter(|d| *d > Decimal::ZERO)
        .map(|d| d.normalize())
        .unwrap_or(fallback)
}

/// 从 Binance `filters` 数组中提取 `(price_tick, qty_step, min_qty, min_notional)`。
fn extract_binance_filters(filters: &[BinanceFilterRow]) -> (Decimal, Decimal, Decimal, Decimal) {
    let mut tick = dec!(0.0001);
    let mut step = dec!(0.001);
    let mut min_q = dec!(0.001);
    let mut min_not = dec!(5);
    for f in filters {
        match f.filter_type.as_str() {
            "PRICE_FILTER" => tick = parse_pos_dec(f.tick_size.as_deref(), tick),
            "LOT_SIZE" => {
                step = parse_pos_dec(f.step_size.as_deref(), step);
                min_q = parse_pos_dec(f.min_qty.as_deref(), step);
            }
            "NOTIONAL" | "MIN_NOTIONAL" => {
                let raw = f.min_notional.as_deref().or(f.notional.as_deref());
                min_not = parse_pos_dec(raw, min_not);
            }
            _ => {}
        }
    }
    (tick, step, min_q, min_not)
}

/// 将抓取到的币种充提字典与全部上架币对中的 Base / Quote 币种对齐合并，并回写到 `InstrumentSpec`。
fn merge_wallets_into_specs(
    exchange: ExchangeId,
    specs: &mut [InstrumentSpec],
    fetched_wallets: HashMap<String, AssetWalletStatus>,
) -> Vec<AssetWalletStatus> {
    let mut merged: BTreeMap<String, AssetWalletStatus> = BTreeMap::new();
    for (asset, w) in fetched_wallets {
        merged.insert(asset.to_uppercase(), w);
    }
    for sp in specs.iter() {
        for coin in [&sp.base_asset, &sp.quote_asset] {
            merged
                .entry(coin.clone())
                .or_insert_with(|| AssetWalletStatus {
                    exchange,
                    asset: coin.clone(),
                    deposit_enabled: true,
                    withdraw_enabled: true,
                    open_chains: Vec::new(),
                });
        }
    }
    for sp in specs.iter_mut() {
        if let Some(bw) = merged.get(&sp.base_asset) {
            sp.deposit_enabled = bw.deposit_enabled;
            sp.withdraw_enabled = bw.withdraw_enabled;
        }
        if let Some(qw) = merged.get(&sp.quote_asset) {
            sp.quote_deposit_enabled = qw.deposit_enabled;
            sp.quote_withdraw_enabled = qw.withdraw_enabled;
        }
    }
    merged.into_values().collect()
}

/// 按指定交易所拉取最新全量现货与永续交易对精度，并在具备凭证或公开币种接口时同步单币种充提与链状态。
pub async fn fetch_venue_live_catalog(
    http: &Client,
    exchange: ExchangeId,
    creds: Option<&VenueSyncCredentials>,
    store: Option<&MarketStore>,
    existing_specs: &[InstrumentSpec],
    unlisted_keys: &HashSet<(ExchangeId, String, InstrumentType)>,
) -> Result<FetchedVenueCatalog> {
    match exchange {
        ExchangeId::Binance => fetch_binance_catalog(http, creds).await,
        ExchangeId::Okx => fetch_okx_catalog(http, creds).await,
        ExchangeId::Bybit => fetch_bybit_catalog(http, creds).await,
        ExchangeId::Hotcoin => fetch_hotcoin_catalog(http).await,
        ExchangeId::Hyperliquid => fetch_hyperliquid_catalog(http).await,
        ExchangeId::Astralx => {
            fetch_astralx_catalog(creds, store, existing_specs, unlisted_keys).await
        }
    }
}

/// 同步 Binance 全量活跃现货（`api.binance.com` / `data-api.binance.vision`）、U 本位永续合约与可选实盘充提状态。
async fn fetch_binance_catalog(
    http: &Client,
    creds: Option<&VenueSyncCredentials>,
) -> Result<FetchedVenueCatalog> {
    let mut specs = fetch_binance_spot_specs(http).await?;
    if let Ok(mut perp) = fetch_binance_perp_specs(http).await {
        specs.append(&mut perp);
    }
    let mut auth_wallets = HashMap::new();
    let mut auth_ok = false;
    if let Some(c) = creds.filter(|c| !c.api_key.is_empty() && !c.api_secret.is_empty()) {
        if let Ok(w) = fetch_binance_auth_wallets(http, c).await {
            if !w.is_empty() {
                auth_wallets = w;
                auth_ok = true;
            }
        }
    }
    let wallets = merge_wallets_into_specs(ExchangeId::Binance, &mut specs, auth_wallets);
    let src = if auth_ok {
        "binance_rest+sapi_capital"
    } else {
        "binance_public_rest"
    };
    Ok(FetchedVenueCatalog {
        specs,
        wallets,
        wallet_auth_synced: auth_ok,
        sync_source: src.to_string(),
    })
}

/// 拉取 Binance 全部 `TRADING` 状态现货币对精度（启用 `showPermissionSets=false` 控制内存峰值）。
async fn fetch_binance_spot_specs(http: &Client) -> Result<Vec<InstrumentSpec>> {
    let urls = [
        "https://api.binance.com/api/v3/exchangeInfo?permissions=SPOT&symbolStatus=TRADING&showPermissionSets=false",
        "https://data-api.binance.vision/api/v3/exchangeInfo?permissions=SPOT&symbolStatus=TRADING&showPermissionSets=false",
    ];
    let mut parsed: Option<BinanceExchangeInfoResp> = None;
    for u in urls {
        if let Ok(resp) = http.get(u).send().await {
            if resp.status().is_success() {
                if let Ok(body) = resp.json::<BinanceExchangeInfoResp>().await {
                    if !body.symbols.is_empty() {
                        parsed = Some(body);
                        break;
                    }
                }
            }
        }
    }
    let info = parsed.context("Binance Spot exchangeInfo unreachable")?;
    let mut out = Vec::with_capacity(info.symbols.len());
    for row in info.symbols {
        if row.status != "TRADING" || row.base_asset.is_empty() || row.quote_asset.is_empty() {
            continue;
        }
        let (tick, step, min_q, min_not) = extract_binance_filters(&row.filters);
        let base = row.base_asset.to_uppercase();
        let quote = row.quote_asset.to_uppercase();
        out.push(InstrumentSpec {
            exchange: ExchangeId::Binance,
            symbol: format!("{}/{}", base, quote),
            instrument: InstrumentType::Spot,
            base_asset: base,
            quote_asset: quote,
            price_tick: tick,
            qty_step: step,
            min_qty: min_q,
            min_notional_usd: min_not,
            contract_multiplier: dec!(1),
            funding_interval_hours: 8,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        });
    }
    Ok(out)
}

/// 拉取 Binance `fapi/v1/exchangeInfo` 与 `fapi/v1/fundingInfo` 全部 `TRADING` 状态 U 本位永续合约精度及动态费率结算周期。
async fn fetch_binance_perp_specs(http: &Client) -> Result<Vec<InstrumentSpec>> {
    let info: BinanceExchangeInfoResp = http
        .get("https://fapi.binance.com/fapi/v1/exchangeInfo")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut hours_map: HashMap<String, u32> = HashMap::new();
    if let Ok(resp) = http
        .get("https://fapi.binance.com/fapi/v1/fundingInfo")
        .send()
        .await
    {
        if let Ok(Value::Array(items)) = resp.json::<Value>().await {
            for item in items {
                if let (Some(sym), Some(hrs)) = (
                    item["symbol"].as_str(),
                    item["fundingIntervalHours"].as_u64(),
                ) {
                    hours_map.insert(sym.to_uppercase(), (hrs as u32).clamp(1, 24));
                }
            }
        }
    }
    let mut out = Vec::new();
    for row in info.symbols {
        if row.status != "TRADING"
            || row.contract_type != "PERPETUAL"
            || row.base_asset.is_empty()
            || row.quote_asset.is_empty()
        {
            continue;
        }
        let (tick, step, min_q, min_not) = extract_binance_filters(&row.filters);
        let base = row.base_asset.to_uppercase();
        let quote = row.quote_asset.to_uppercase();
        let f_hours = hours_map
            .get(&format!("{}{}", base, quote))
            .copied()
            .unwrap_or(8);
        out.push(InstrumentSpec {
            exchange: ExchangeId::Binance,
            symbol: format!("{}/{}", base, quote),
            instrument: InstrumentType::Perp,
            base_asset: base,
            quote_asset: quote,
            price_tick: tick,
            qty_step: step,
            min_qty: min_q,
            min_notional_usd: min_not,
            contract_multiplier: dec!(1),
            funding_interval_hours: f_hours,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        });
    }
    Ok(out)
}

/// 使用已配置的 Binance API Key/Secret 调用 `/sapi/v1/capital/config/getall` 同步真实单币种充提与链网络状态。
async fn fetch_binance_auth_wallets(
    http: &Client,
    creds: &VenueSyncCredentials,
) -> Result<HashMap<String, AssetWalletStatus>> {
    let ts = Utc::now().timestamp_millis();
    let qs = format!("recvWindow=10000&timestamp={}", ts);
    let mut mac = HmacSha256::new_from_slice(creds.api_secret.as_bytes())
        .map_err(|_| anyhow::anyhow!("invalid binance secret"))?;
    mac.update(qs.as_bytes());
    let sig = hex::encode(mac.finalize().into_bytes());
    let url = format!(
        "https://api.binance.com/sapi/v1/capital/config/getall?{}&signature={}",
        qs, sig
    );
    let rows: Vec<Value> = http
        .get(&url)
        .header("X-MBX-APIKEY", &creds.api_key)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut map = HashMap::with_capacity(rows.len());
    for item in rows {
        let Some(coin) = item["coin"].as_str().map(|s| s.trim().to_uppercase()) else {
            continue;
        };
        let dep = item["depositAllEnable"].as_bool().unwrap_or(true);
        let wd = item["withdrawAllEnable"].as_bool().unwrap_or(true);
        let mut chains = Vec::new();
        if let Some(nets) = item["networkList"].as_array() {
            for n in nets {
                let n_dep = n["depositEnable"].as_bool().unwrap_or(false);
                let n_wd = n["withdrawEnable"].as_bool().unwrap_or(false);
                if n_dep && n_wd {
                    if let Some(net_name) = n["network"].as_str() {
                        chains.push(net_name.to_string());
                    }
                }
            }
        }
        map.insert(
            coin.clone(),
            AssetWalletStatus {
                exchange: ExchangeId::Binance,
                asset: coin,
                deposit_enabled: dep,
                withdraw_enabled: wd,
                open_chains: chains,
            },
        );
    }
    Ok(map)
}

/// 同步 OKX V5 全量活跃现货、正向永续合约（含合约面值 `ctVal`）与可选实盘单币种充提状态。
async fn fetch_okx_catalog(
    http: &Client,
    creds: Option<&VenueSyncCredentials>,
) -> Result<FetchedVenueCatalog> {
    let mut specs = fetch_okx_instruments(http, InstrumentType::Spot).await?;
    let mut perp = fetch_okx_instruments(http, InstrumentType::Perp).await?;
    specs.append(&mut perp);

    let mut auth_wallets = HashMap::new();
    let mut auth_ok = false;
    if let Some(c) = creds
        .filter(|c| !c.api_key.is_empty() && !c.api_secret.is_empty() && !c.passphrase.is_empty())
    {
        if let Ok(w) = fetch_okx_auth_wallets(http, c).await {
            if !w.is_empty() {
                auth_wallets = w;
                auth_ok = true;
            }
        }
    }
    let wallets = merge_wallets_into_specs(ExchangeId::Okx, &mut specs, auth_wallets);
    let src = if auth_ok {
        "okx_v5_public+asset_currencies"
    } else {
        "okx_v5_public_rest"
    };
    Ok(FetchedVenueCatalog {
        specs,
        wallets,
        wallet_auth_synced: auth_ok,
        sync_source: src.to_string(),
    })
}

/// 拉取 OKX V5 `SPOT` 或 `SWAP`（仅限正向线性合约）活跃交易对列表与下单精度。
async fn fetch_okx_instruments(
    http: &Client,
    instrument: InstrumentType,
) -> Result<Vec<InstrumentSpec>> {
    let inst_type = match instrument {
        InstrumentType::Spot => "SPOT",
        InstrumentType::Perp => "SWAP",
    };
    let url = format!(
        "https://www.okx.com/api/v5/public/instruments?instType={}",
        inst_type
    );
    let val: Value = http
        .get(&url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let arr = val["data"]
        .as_array()
        .context("OKX instruments missing data")?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        if item["state"].as_str() != Some("live") {
            continue;
        }
        let (base, quote, ct_mult) = match instrument {
            InstrumentType::Spot => (
                item["baseCcy"].as_str().unwrap_or("").to_uppercase(),
                item["quoteCcy"].as_str().unwrap_or("").to_uppercase(),
                dec!(1),
            ),
            InstrumentType::Perp => {
                if item["ctType"].as_str() != Some("linear") {
                    continue;
                }
                let inst_id = item["instId"].as_str().unwrap_or("");
                let parts: Vec<&str> = inst_id.split('-').collect();
                if parts.len() < 3 {
                    continue;
                }
                let mult = parse_pos_dec(item["ctVal"].as_str(), dec!(1));
                (parts[0].to_uppercase(), parts[1].to_uppercase(), mult)
            }
        };
        if base.is_empty() || quote.is_empty() {
            continue;
        }
        let tick = parse_pos_dec(item["tickSz"].as_str(), dec!(0.0001));
        let step = parse_pos_dec(item["lotSz"].as_str(), dec!(1));
        let min_q = parse_pos_dec(item["minSz"].as_str(), step);
        out.push(InstrumentSpec {
            exchange: ExchangeId::Okx,
            symbol: format!("{}/{}", base, quote),
            instrument,
            base_asset: base,
            quote_asset: quote,
            price_tick: tick,
            qty_step: step,
            min_qty: min_q,
            min_notional_usd: dec!(5),
            contract_multiplier: ct_mult,
            funding_interval_hours: 8,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        });
    }
    Ok(out)
}

/// 使用已配置的 OKX 凭证请求 `/api/v5/asset/currencies` 汇总各币种充提开关与可用公链。
async fn fetch_okx_auth_wallets(
    http: &Client,
    creds: &VenueSyncCredentials,
) -> Result<HashMap<String, AssetWalletStatus>> {
    let ts_iso = Utc::now().format("%Y-%m-%dT%H:%M:%S.000Z").to_string();
    let prehash = format!("{}GET/api/v5/asset/currencies", ts_iso);
    let mut mac = HmacSha256::new_from_slice(creds.api_secret.as_bytes())
        .map_err(|_| anyhow::anyhow!("invalid okx secret"))?;
    mac.update(prehash.as_bytes());
    let sig = BASE64_STD.encode(mac.finalize().into_bytes());
    let val: Value = http
        .get("https://www.okx.com/api/v5/asset/currencies")
        .header("OK-ACCESS-KEY", &creds.api_key)
        .header("OK-ACCESS-SIGN", sig)
        .header("OK-ACCESS-TIMESTAMP", ts_iso)
        .header("OK-ACCESS-PASSPHRASE", &creds.passphrase)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let arr = val["data"]
        .as_array()
        .context("OKX currencies missing data")?;
    let mut agg: HashMap<String, (bool, bool, BTreeSet<String>)> = HashMap::new();
    for item in arr {
        let Some(ccy) = item["ccy"].as_str().map(|s| s.trim().to_uppercase()) else {
            continue;
        };
        let can_dep = item["canDep"].as_bool().unwrap_or(false);
        let can_wd = item["canWd"].as_bool().unwrap_or(false);
        let entry = agg
            .entry(ccy)
            .or_insert_with(|| (false, false, BTreeSet::new()));
        entry.0 |= can_dep;
        entry.1 |= can_wd;
        if can_dep && can_wd {
            if let Some(ch) = item["chain"].as_str() {
                entry.2.insert(ch.to_string());
            }
        }
    }
    Ok(agg
        .into_iter()
        .map(|(asset, (dep, wd, chains))| {
            (
                asset.clone(),
                AssetWalletStatus {
                    exchange: ExchangeId::Okx,
                    asset,
                    deposit_enabled: dep,
                    withdraw_enabled: wd,
                    open_chains: chains.into_iter().collect(),
                },
            )
        })
        .collect())
}

/// 同步 Bybit V5 全量活跃现货、正向永续合约（含动态资金费率周期）与可选实盘充提状态。
async fn fetch_bybit_catalog(
    http: &Client,
    creds: Option<&VenueSyncCredentials>,
) -> Result<FetchedVenueCatalog> {
    let mut specs = fetch_bybit_instruments(http, InstrumentType::Spot).await?;
    let mut perp = fetch_bybit_instruments(http, InstrumentType::Perp).await?;
    specs.append(&mut perp);

    let mut auth_wallets = HashMap::new();
    let mut auth_ok = false;
    if let Some(c) = creds.filter(|c| !c.api_key.is_empty() && !c.api_secret.is_empty()) {
        if let Ok(w) = fetch_bybit_auth_wallets(http, c).await {
            if !w.is_empty() {
                auth_wallets = w;
                auth_ok = true;
            }
        }
    }
    let wallets = merge_wallets_into_specs(ExchangeId::Bybit, &mut specs, auth_wallets);
    let src = if auth_ok {
        "bybit_v5_public+coin_info"
    } else {
        "bybit_v5_public_rest"
    };
    Ok(FetchedVenueCatalog {
        specs,
        wallets,
        wallet_auth_synced: auth_ok,
        sync_source: src.to_string(),
    })
}

/// 拉取 Bybit V5 `spot` 或 `linear` 活跃交易对精度（支持 `nextPageCursor` 分页完整拉取）。
async fn fetch_bybit_instruments(
    http: &Client,
    instrument: InstrumentType,
) -> Result<Vec<InstrumentSpec>> {
    let cat = match instrument {
        InstrumentType::Spot => "spot",
        InstrumentType::Perp => "linear",
    };
    let mut cursor = String::new();
    let mut out = Vec::new();
    for _ in 0..5 {
        let url = if cursor.is_empty() {
            format!(
                "https://api.bybit.com/v5/market/instruments-info?category={}&limit=1000",
                cat
            )
        } else {
            format!(
                "https://api.bybit.com/v5/market/instruments-info?category={}&limit=1000&cursor={}",
                cat, cursor
            )
        };
        let val: Value = http
            .get(&url)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let Some(arr) = val["result"]["list"].as_array() else {
            break;
        };
        for item in arr {
            if item["status"].as_str() != Some("Trading") {
                continue;
            }
            if instrument == InstrumentType::Perp
                && item["contractType"].as_str() != Some("LinearPerpetual")
            {
                continue;
            }
            let base = item["baseCoin"].as_str().unwrap_or("").to_uppercase();
            let quote = item["quoteCoin"].as_str().unwrap_or("").to_uppercase();
            if base.is_empty() || quote.is_empty() {
                continue;
            }
            let tick = parse_pos_dec(item["priceFilter"]["tickSize"].as_str(), dec!(0.0001));
            let lot_obj = &item["lotSizeFilter"];
            let step_raw = lot_obj["qtyStep"]
                .as_str()
                .or_else(|| lot_obj["basePrecision"].as_str());
            let step = parse_pos_dec(step_raw, dec!(0.001));
            let min_q = parse_pos_dec(lot_obj["minOrderQty"].as_str(), step);
            let min_not_raw = lot_obj["minNotionalValue"]
                .as_str()
                .or_else(|| lot_obj["minOrderAmt"].as_str());
            let min_not = parse_pos_dec(min_not_raw, dec!(5));
            let f_mins = item["fundingInterval"].as_u64().unwrap_or(480);
            let f_hours = ((f_mins / 60).max(1)) as u32;
            out.push(InstrumentSpec {
                exchange: ExchangeId::Bybit,
                symbol: format!("{}/{}", base, quote),
                instrument,
                base_asset: base,
                quote_asset: quote,
                price_tick: tick,
                qty_step: step,
                min_qty: min_q,
                min_notional_usd: min_not,
                contract_multiplier: dec!(1),
                funding_interval_hours: f_hours,
                deposit_enabled: true,
                withdraw_enabled: true,
                quote_deposit_enabled: true,
                quote_withdraw_enabled: true,
            });
        }
        let next_c = val["result"]["nextPageCursor"]
            .as_str()
            .unwrap_or("")
            .trim();
        if next_c.is_empty() {
            break;
        }
        cursor = next_c.to_string();
    }
    Ok(out)
}

/// 使用已配置的 Bybit 凭证请求 `/v5/asset/coin/query-info` 同步单币种充提与可用公链。
async fn fetch_bybit_auth_wallets(
    http: &Client,
    creds: &VenueSyncCredentials,
) -> Result<HashMap<String, AssetWalletStatus>> {
    let ts = Utc::now().timestamp_millis();
    let recv_win = "10000";
    let prehash = format!("{}{}{}", ts, creds.api_key, recv_win);
    let mut mac = HmacSha256::new_from_slice(creds.api_secret.as_bytes())
        .map_err(|_| anyhow::anyhow!("invalid bybit secret"))?;
    mac.update(prehash.as_bytes());
    let sig = hex::encode(mac.finalize().into_bytes());
    let val: Value = http
        .get("https://api.bybit.com/v5/asset/coin/query-info")
        .header("X-BAPI-API-KEY", &creds.api_key)
        .header("X-BAPI-SIGN", sig)
        .header("X-BAPI-TIMESTAMP", ts.to_string())
        .header("X-BAPI-RECV-WINDOW", recv_win)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let rows = val["result"]["rows"]
        .as_array()
        .context("Bybit coin query missing rows")?;
    let mut map = HashMap::with_capacity(rows.len());
    for row in rows {
        let Some(coin) = row["coin"].as_str().map(|s| s.trim().to_uppercase()) else {
            continue;
        };
        let mut any_dep = false;
        let mut any_wd = false;
        let mut open_chains = Vec::new();
        if let Some(chains) = row["chains"].as_array() {
            for ch in chains {
                let d = ch["chainDeposit"].as_str() == Some("1");
                let w = ch["chainWithdraw"].as_str() == Some("1");
                any_dep |= d;
                any_wd |= w;
                if d && w {
                    if let Some(ct) = ch["chainType"].as_str() {
                        open_chains.push(ct.to_string());
                    }
                }
            }
        } else {
            any_dep = true;
            any_wd = true;
        }
        map.insert(
            coin.clone(),
            AssetWalletStatus {
                exchange: ExchangeId::Bybit,
                asset: coin,
                deposit_enabled: any_dep,
                withdraw_enabled: any_wd,
                open_chains,
            },
        );
    }
    Ok(map)
}

/// 同步 Hotcoin Global 全量现货、全量永续合约及公开单币种真实充提与链网络状态（无需 API Key 即可获取真实充提）。
async fn fetch_hotcoin_catalog(http: &Client) -> Result<FetchedVenueCatalog> {
    let mut specs = fetch_hotcoin_spot_specs(http).await?;
    if let Ok(mut perp) = fetch_hotcoin_perp_specs_ws().await {
        specs.append(&mut perp);
    }
    let pub_wallets = fetch_hotcoin_public_wallets(http).await.unwrap_or_default();
    let has_real_wallets = !pub_wallets.is_empty();
    let wallets = merge_wallets_into_specs(ExchangeId::Hotcoin, &mut specs, pub_wallets);
    Ok(FetchedVenueCatalog {
        specs,
        wallets,
        wallet_auth_synced: has_real_wallets,
        sync_source: "hotcoin_rest+perp_ws+currencies".to_string(),
    })
}

/// 拉取 Hotcoin `/v1/common/symbols` 全量启用状态现货币对及下单精度。
async fn fetch_hotcoin_spot_specs(http: &Client) -> Result<Vec<InstrumentSpec>> {
    let val: Value = http
        .get("https://api.hotcoinfin.com/v1/common/symbols")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let arr = val["data"]
        .as_array()
        .context("Hotcoin symbols missing data")?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let state = item["state"].as_str().unwrap_or("enable");
        if !state.eq_ignore_ascii_case("enable") && !state.eq_ignore_ascii_case("online") {
            continue;
        }
        let base = item["baseCurrency"]
            .as_str()
            .unwrap_or("")
            .trim()
            .to_uppercase();
        let quote = item["quoteCurrency"]
            .as_str()
            .unwrap_or("")
            .trim()
            .to_uppercase();
        if base.is_empty() || quote.is_empty() {
            continue;
        }
        let pp = (item["pricePrecision"].as_u64().unwrap_or(4) as u32).min(10);
        let ap = (item["amountPrecision"].as_u64().unwrap_or(4) as u32).min(10);
        let tick = Decimal::new(1, pp).normalize();
        let step = Decimal::new(1, ap).normalize();
        let min_not = item["minOrderAmount"]
            .as_f64()
            .and_then(|v| Decimal::from_str(&format!("{:.4}", v)).ok())
            .filter(|d| *d > Decimal::ZERO)
            .unwrap_or(dec!(5));
        out.push(InstrumentSpec {
            exchange: ExchangeId::Hotcoin,
            symbol: format!("{}/{}", base, quote),
            instrument: InstrumentType::Spot,
            base_asset: base,
            quote_asset: quote,
            price_tick: tick,
            qty_step: step,
            min_qty: step,
            min_notional_usd: min_not,
            contract_multiplier: dec!(1),
            funding_interval_hours: 8,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        });
    }
    Ok(out)
}

/// 通过 Hotcoin 永续公开 WebSocket `fund_rates` 全市场快照帧一次性提取全部已上架永续合约交易对。
async fn fetch_hotcoin_perp_specs_ws() -> Result<Vec<InstrumentSpec>> {
    let fut = async {
        let (mut ws, _) = connect_async("wss://wss-ct.hotcoin.fit").await?;
        let sub = json!({
            "event": "subscribe",
            "params": { "biz": "perpetual", "type": "fund_rates", "serialize": false }
        });
        ws.send(Message::Text(sub.to_string())).await?;
        for _ in 0..6 {
            let Some(frame) = ws.next().await else {
                break;
            };
            let bytes = match frame? {
                Message::Text(t) => t.into_bytes(),
                Message::Binary(b) => b.to_vec(),
                _ => continue,
            };
            let Some(txt) = decode_hotcoin_ws_bytes(&bytes) else {
                continue;
            };
            let Ok(v) = serde_json::from_str::<Value>(&txt) else {
                continue;
            };
            let Some(rows) = v["data"].as_array() else {
                continue;
            };
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                let Some(tuple) = r.as_array() else {
                    continue;
                };
                if tuple.len() < 16 {
                    continue;
                }
                let base = tuple[14].as_str().unwrap_or("").trim().to_uppercase();
                let quote = tuple[15].as_str().unwrap_or("").trim().to_uppercase();
                if base.is_empty() || quote.is_empty() {
                    continue;
                }
                let mark_str = tuple[1].as_str().unwrap_or("0.01");
                let p_scale = mark_str
                    .split_once('.')
                    .map(|(_, frac)| frac.len() as u32)
                    .unwrap_or(2)
                    .min(8);
                let q_scale = (tuple.get(17).and_then(Value::as_u64).unwrap_or(2) as u32).min(8);
                let step = Decimal::new(1, q_scale).normalize();
                out.push(InstrumentSpec {
                    exchange: ExchangeId::Hotcoin,
                    symbol: format!("{}/{}", base, quote),
                    instrument: InstrumentType::Perp,
                    base_asset: base,
                    quote_asset: quote,
                    price_tick: Decimal::new(1, p_scale).normalize(),
                    qty_step: step,
                    min_qty: step,
                    min_notional_usd: dec!(5),
                    contract_multiplier: dec!(1),
                    funding_interval_hours: 8,
                    deposit_enabled: true,
                    withdraw_enabled: true,
                    quote_deposit_enabled: true,
                    quote_withdraw_enabled: true,
                });
            }
            let _ = ws.close(None).await;
            return Ok(out);
        }
        anyhow::bail!("Hotcoin Perp WS returned no fund_rates snapshot")
    };
    tokio::time::timeout(Duration::from_secs(5), fut)
        .await
        .context("Hotcoin Perp WS discovery timed out")?
}

/// 拉取 Hotcoin 公开 `/v1/common/currencies` 接口获取各币种真实 `depositEnable`、`withdrawEnable` 与开放公链。
async fn fetch_hotcoin_public_wallets(http: &Client) -> Result<HashMap<String, AssetWalletStatus>> {
    let val: Value = http
        .get("https://api.hotcoinfin.com/v1/common/currencies")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let arr = val["data"]
        .as_array()
        .context("Hotcoin currencies missing data")?;
    let mut agg: HashMap<String, (bool, bool, BTreeSet<String>)> = HashMap::new();
    for item in arr {
        let Some(coin) = item["currency"].as_str().map(|s| s.trim().to_uppercase()) else {
            continue;
        };
        if coin.is_empty() {
            continue;
        }
        let dep = item["depositEnable"].as_bool().unwrap_or(false);
        let wd = item["withdrawEnable"].as_bool().unwrap_or(false);
        let entry = agg
            .entry(coin)
            .or_insert_with(|| (false, false, BTreeSet::new()));
        entry.0 |= dep;
        entry.1 |= wd;
        if dep && wd {
            if let Some(net) = item["network"]
                .as_str()
                .or_else(|| item["chain"].as_str())
                .filter(|s| !s.trim().is_empty())
            {
                entry.2.insert(net.trim().to_string());
            }
        }
    }
    Ok(agg
        .into_iter()
        .map(|(asset, (dep, wd, chains))| {
            (
                asset.clone(),
                AssetWalletStatus {
                    exchange: ExchangeId::Hotcoin,
                    asset,
                    deposit_enabled: dep,
                    withdraw_enabled: wd,
                    open_chains: chains.into_iter().collect(),
                },
            )
        })
        .collect())
}

/// 同步 AstralX OpenAPI V10 币对与币种目录：空闲时通过 `APIKEY-HEADER` WS 批量探测主流币对，连接已被实时行情流占用 (`429`) 时汇总在线验证结果并剔除 `500015` 未上架币对。
async fn fetch_astralx_catalog(
    creds: Option<&VenueSyncCredentials>,
    store: Option<&MarketStore>,
    existing_specs: &[InstrumentSpec],
    unlisted_keys: &HashSet<(ExchangeId, String, InstrumentType)>,
) -> Result<FetchedVenueCatalog> {
    let api_key = creds
        .map(|c| c.api_key.trim())
        .filter(|k| !k.is_empty())
        .context("AstralX 需先在交易所账户配置单串 API Key 后方可同步币对目录")?;

    let candidates = [
        "BTC/USDT",
        "ETH/USDT",
        "SOL/USDT",
        "BNB/USDT",
        "XRP/USDT",
        "DOGE/USDT",
        "ARB/USDT",
        "SUI/USDT",
        "ADA/USDT",
        "AVAX/USDT",
        "LINK/USDT",
        "DOT/USDT",
        "LTC/USDT",
        "TRX/USDT",
        "TON/USDT",
        "PEPE/USDT",
        "UNI/USDT",
        "NEAR/USDT",
        "APT/USDT",
        "ETC/USDT",
    ];

    let spot_probe = probe_astralx_ws_pairs(
        "wss://ws.astralx.com/market/openapi/spot/websocket",
        api_key,
        &candidates,
        InstrumentType::Spot,
    )
    .await;
    let perp_probe = probe_astralx_ws_pairs(
        "wss://ws.astralx.com/market/openapi/future/websocket",
        api_key,
        &candidates,
        InstrumentType::Perp,
    )
    .await;

    let mut specs: Vec<InstrumentSpec> = Vec::new();
    let mut source = "astralx_v10_ws_probe";
    match (spot_probe, perp_probe) {
        (Ok(mut sp), Ok(mut pp)) => {
            specs.append(&mut sp);
            specs.append(&mut pp);
        }
        (Err(e), _) | (_, Err(e)) if e.to_string().contains("429") => {
            source = "astralx_active_live_ws";
            specs = build_astralx_specs_from_live_state(store, existing_specs, unlisted_keys);
        }
        (Err(e), _) | (_, Err(e)) => return Err(e),
    }

    if specs.is_empty() {
        specs = build_astralx_specs_from_live_state(store, existing_specs, unlisted_keys);
    }
    let wallets = merge_wallets_into_specs(ExchangeId::Astralx, &mut specs, HashMap::new());
    Ok(FetchedVenueCatalog {
        specs,
        wallets,
        wallet_auth_synced: false,
        sync_source: source.to_string(),
    })
}

/// 当 AstralX 单 Key 已被实时行情流占用时，结合实时 `LiveWs` 活跃盘口与已过滤 `500015` 列表生成准确目录。
fn build_astralx_specs_from_live_state(
    store: Option<&MarketStore>,
    existing_specs: &[InstrumentSpec],
    unlisted_keys: &HashSet<(ExchangeId, String, InstrumentType)>,
) -> Vec<InstrumentSpec> {
    let mut by_key: BTreeMap<(String, u8), InstrumentSpec> = BTreeMap::new();
    for sp in existing_specs {
        if sp.exchange != ExchangeId::Astralx {
            continue;
        }
        if !sp.symbol.ends_with("/USDT") {
            continue;
        }
        if unlisted_keys.contains(&(ExchangeId::Astralx, sp.symbol.clone(), sp.instrument)) {
            continue;
        }
        by_key.insert((sp.symbol.clone(), sp.instrument as u8), sp.clone());
    }
    if let Some(st) = store {
        for book in st.all_books() {
            if book.exchange != ExchangeId::Astralx || book.source != FeedSource::LiveWs {
                continue;
            }
            let Some((base, quote)) = book.symbol.split_once('/') else {
                continue;
            };
            by_key
                .entry((book.symbol.clone(), book.instrument as u8))
                .or_insert_with(|| make_default_astralx_spec(base, quote, book.instrument));
        }
    }
    by_key.into_values().collect()
}

/// 通过单次 AstralX WebSocket 连接快速校验候选交易对在现货或永续市场是否真实上架。
async fn probe_astralx_ws_pairs(
    url: &str,
    api_key: &str,
    candidates: &[&str],
    instrument: InstrumentType,
) -> Result<Vec<InstrumentSpec>> {
    let mut listed = Vec::new();
    let mut idx = 0usize;
    while idx < candidates.len() {
        let mut req = url.into_client_request()?;
        req.headers_mut()
            .insert("APIKEY-HEADER", HeaderValue::from_str(api_key)?);
        let (mut ws, _) = tokio::time::timeout(Duration::from_secs(4), connect_async(req))
            .await
            .context("AstralX WS connect timeout")??;

        while idx < candidates.len() {
            let sym = candidates[idx];
            idx += 1;
            let Some((base, quote)) = sym.split_once('/') else {
                continue;
            };
            let ex_sym = to_exchange_symbol(ExchangeId::Astralx, sym, instrument);
            let sub_id = format!("probe_{}", ex_sym);
            let sub = json!({
                "id": sub_id,
                "topic": "depth_full",
                "event": "sub",
                "symbol": ex_sym,
                "params": { "binary": false, "scale": 1 }
            });
            if ws.send(Message::Text(sub.to_string())).await.is_err() {
                break;
            }
            let ack = await_probe_reply(&mut ws, &sub_id).await;
            match ack {
                Some(true) => listed.push(make_default_astralx_spec(base, quote, instrument)),
                Some(false) => break,
                None => {}
            }
        }
        let _ = ws.close(None).await;
    }
    Ok(listed)
}

/// 等待单次 AstralX 订阅探测回复：`Some(true)` 表示上架确认，`Some(false)` 表示 `500015` 拒绝并关闭连接。
async fn await_probe_reply(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    expected_id: &str,
) -> Option<bool> {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(900);
    while tokio::time::Instant::now() < deadline {
        let Ok(Some(Ok(msg))) = tokio::time::timeout_at(deadline, ws.next()).await else {
            break;
        };
        match msg {
            Message::Text(txt) => {
                let Ok(v) = serde_json::from_str::<Value>(&txt) else {
                    continue;
                };
                let code = v["code"]
                    .as_str()
                    .map(String::from)
                    .or_else(|| v["code"].as_i64().map(|n| n.to_string()))
                    .unwrap_or_default();
                if code == "500015" {
                    return Some(false);
                }
                if v["event"].as_str() == Some("sub")
                    && v["id"].as_str() == Some(expected_id)
                    && (code.is_empty() || code == "0")
                {
                    return Some(true);
                }
            }
            Message::Close(_) => return Some(false),
            _ => {}
        }
    }
    None
}

/// 构造 AstralX 标准现货或永续合约精度规格（合约乘数严格复用 `default_astralx_perp_contract_multiplier` 全局唯一事实源）。
fn make_default_astralx_spec(
    base: &str,
    quote: &str,
    instrument: InstrumentType,
) -> InstrumentSpec {
    let perp_mult = crate::catalog::default_astralx_perp_contract_multiplier(base);
    let (tick, spot_step) = match base {
        "BTC" => (dec!(0.1), dec!(0.00001)),
        "ETH" | "BNB" | "PAXG" => (dec!(0.01), dec!(0.0001)),
        "SOL" | "AVAX" | "LINK" | "DOT" | "LTC" | "UNI" | "APT" | "NEAR" | "ETC" => {
            (dec!(0.001), dec!(0.01))
        }
        "XRP" | "ARB" | "SUI" | "ADA" | "TRX" | "TON" | "OP" => (dec!(0.0001), dec!(0.1)),
        "DOGE" => (dec!(0.00001), dec!(1)),
        "BONK" | "FLOKI" => (dec!(0.0000001), dec!(100)),
        "PEPE" | "SHIB" => (dec!(0.00000001), dec!(1000)),
        _ => (dec!(0.0001), dec!(0.01)),
    };
    let (qty_step, mult) = match instrument {
        InstrumentType::Spot => (spot_step, dec!(1)),
        InstrumentType::Perp => (dec!(1), perp_mult),
    };
    InstrumentSpec {
        exchange: ExchangeId::Astralx,
        symbol: format!("{}/{}", base.to_uppercase(), quote.to_uppercase()),
        instrument,
        base_asset: base.to_uppercase(),
        quote_asset: quote.to_uppercase(),
        price_tick: tick,
        qty_step,
        min_qty: qty_step,
        min_notional_usd: dec!(5),
        contract_multiplier: mult,
        funding_interval_hours: 8,
        deposit_enabled: true,
        withdraw_enabled: true,
        quote_deposit_enabled: true,
        quote_withdraw_enabled: true,
    }
}

/// 构造 Hyperliquid L1 原生现货与合约公共结算/核心资产钱包状态（补齐 `USDC`、`USDT`（`USDT0`）、`USDH` 与 `HYPE`）。
pub(crate) fn default_hyperliquid_public_wallets() -> HashMap<String, AssetWalletStatus> {
    let mut pub_wallets = HashMap::new();
    pub_wallets.insert(
        "USDC".to_string(),
        AssetWalletStatus {
            exchange: ExchangeId::Hyperliquid,
            asset: "USDC".to_string(),
            deposit_enabled: true,
            withdraw_enabled: true,
            open_chains: vec![
                "Arbitrum One (Native Bridge)".to_string(),
                "HyperEVM".to_string(),
            ],
        },
    );
    pub_wallets.insert(
        "USDT".to_string(),
        AssetWalletStatus {
            exchange: ExchangeId::Hyperliquid,
            asset: "USDT".to_string(),
            deposit_enabled: true,
            withdraw_enabled: true,
            open_chains: vec!["HyperEVM".to_string()],
        },
    );
    pub_wallets.insert(
        "USDH".to_string(),
        AssetWalletStatus {
            exchange: ExchangeId::Hyperliquid,
            asset: "USDH".to_string(),
            deposit_enabled: true,
            withdraw_enabled: true,
            open_chains: vec!["HyperEVM".to_string()],
        },
    );
    pub_wallets.insert(
        "HYPE".to_string(),
        AssetWalletStatus {
            exchange: ExchangeId::Hyperliquid,
            asset: "HYPE".to_string(),
            deposit_enabled: true,
            withdraw_enabled: true,
            open_chains: vec!["HyperEVM".to_string()],
        },
    );
    pub_wallets
}

/// 同步 Hyperliquid L1 公开 `meta` 全量永续合约（1 小时整点结算资金费）与 `spotMeta` 原生链上现货目录。
async fn fetch_hyperliquid_catalog(http: &Client) -> Result<FetchedVenueCatalog> {
    let mut specs = fetch_hyperliquid_perp_specs(http).await?;
    if let Ok(mut spot_specs) = fetch_hyperliquid_spot_specs(http).await {
        specs.append(&mut spot_specs);
    }
    let pub_wallets = default_hyperliquid_public_wallets();
    let wallets = merge_wallets_into_specs(ExchangeId::Hyperliquid, &mut specs, pub_wallets);
    Ok(FetchedVenueCatalog {
        specs,
        wallets,
        wallet_auth_synced: true,
        sync_source: "hyperliquid_l1_meta+spot_meta".to_string(),
    })
}

async fn fetch_hyperliquid_perp_specs(http: &Client) -> Result<Vec<InstrumentSpec>> {
    let val: Value = http
        .post("https://api.hyperliquid.xyz/info")
        .json(&json!({ "type": "meta" }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let arr = val["universe"]
        .as_array()
        .context("Hyperliquid meta missing universe")?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        if item["isDelisted"].as_bool().unwrap_or(false) {
            continue;
        }
        let raw_name = item["name"].as_str().unwrap_or("").trim();
        let base = raw_name.to_uppercase();
        if base.is_empty() {
            continue;
        }
        let sz_dec = (item["szDecimals"].as_u64().unwrap_or(3) as u32).min(8);
        let qty_step = Decimal::new(1, sz_dec).normalize();
        // Hyperliquid L1 官方永续合约价格小数位上限严格为 `6 - szDecimals`（`szDecimals >= 6` 时 `px_dec = 0` 整数 tick）
        let px_dec = 6u32.saturating_sub(sz_dec);
        let price_tick = Decimal::new(1, px_dec).normalize();
        out.push(InstrumentSpec {
            exchange: ExchangeId::Hyperliquid,
            symbol: format!("{}/USDT", base),
            instrument: InstrumentType::Perp,
            base_asset: base,
            quote_asset: "USDT".to_string(),
            price_tick,
            qty_step,
            min_qty: qty_step,
            min_notional_usd: dec!(10),
            contract_multiplier: dec!(1),
            funding_interval_hours: 1,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        });
    }
    Ok(out)
}

/// 从 Hyperliquid `spotMeta` 响应解析标准现货币对规格（统一经 `canonical_hl_spot_token` 将 `UBTC/UETH/USOL/USDT0` 归一化为 `BTC/ETH/SOL/USDT`）。
pub(crate) fn parse_hyperliquid_spot_specs_from_meta(val: &Value) -> Vec<InstrumentSpec> {
    let Some(tokens) = val["tokens"].as_array() else {
        return Vec::new();
    };
    let Some(universe) = val["universe"].as_array() else {
        return Vec::new();
    };
    let mut token_map: HashMap<u64, (String, u32)> = HashMap::with_capacity(tokens.len());
    for t in tokens {
        if let (Some(idx), Some(name)) = (t["index"].as_u64(), t["name"].as_str()) {
            let sz_d = (t["szDecimals"].as_u64().unwrap_or(2) as u32).min(8);
            token_map.insert(idx, (name.trim().to_uppercase(), sz_d));
        }
    }
    let mut out = Vec::new();
    for pair in universe {
        let Some(pair_tokens) = pair["tokens"].as_array() else {
            continue;
        };
        if pair_tokens.len() < 2 {
            continue;
        }
        let (Some(b_idx), Some(q_idx)) = (pair_tokens[0].as_u64(), pair_tokens[1].as_u64()) else {
            continue;
        };
        let (Some((raw_base, sz_dec)), Some((raw_quote, _))) =
            (token_map.get(&b_idx), token_map.get(&q_idx))
        else {
            continue;
        };
        let base = crate::execution::venues::hyperliquid::canonical_hl_spot_token(raw_base);
        let quote = crate::execution::venues::hyperliquid::canonical_hl_spot_token(raw_quote);
        if base.is_empty() || quote.is_empty() || base == quote {
            continue;
        }
        let qty_step = Decimal::new(1, *sz_dec).normalize();
        // Hyperliquid L1 官方现货价格小数位上限严格为 `8 - szDecimals`
        let px_dec = 8u32.saturating_sub(*sz_dec);
        let price_tick = Decimal::new(1, px_dec).normalize();
        out.push(InstrumentSpec {
            exchange: ExchangeId::Hyperliquid,
            symbol: format!("{}/{}", base, quote),
            instrument: InstrumentType::Spot,
            base_asset: base,
            quote_asset: quote,
            price_tick,
            qty_step,
            min_qty: qty_step,
            min_notional_usd: dec!(10),
            contract_multiplier: dec!(1),
            funding_interval_hours: 1,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        });
    }
    out
}

async fn fetch_hyperliquid_spot_specs(http: &Client) -> Result<Vec<InstrumentSpec>> {
    let val: Value = http
        .post("https://api.hyperliquid.xyz/info")
        .json(&json!({ "type": "spotMeta" }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    crate::execution::venues::hyperliquid::cache_hyperliquid_spot_meta(&val, true);
    Ok(parse_hyperliquid_spot_specs_from_meta(&val))
}
