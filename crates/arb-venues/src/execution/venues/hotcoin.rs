//! Hotcoin Global SignatureVersion 2 协议适配器：负责 RFC3986 百分号编码、HMAC-Base64 签名、现货/永续发单、订单生命周期查撤与余额解析。

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use base64::Engine;
use chrono::{SecondsFormat, Utc};
use hmac::{Hmac, Mac};
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use sha2::Sha256;

use crate::catalog::{resolve_contract_multiplier, InstrumentCatalog};
use crate::config::ExchangeEndpointConfig;
use crate::execution::venues::vault::CredentialVault;
use crate::execution::venues::{
    accumulate_positive_balance, base_qty_to_contracts, extract_host_from_base_url,
    extract_venue_order_updated_at_ms, first_positive_json_decimal, is_cex_http200_code_ambiguous,
    is_within_order_archive_lag_window, parse_json_decimal, quantize_base_order_with_catalog,
    quantize_perp_limit_price, resolve_fee_asset_or_default, send_order_http,
    TAKER_SETTLEMENT_POLL_DELAYS_MS, VenueOrderFill, VenueOrderResult, VenuePlaceError,
};
use crate::market::store::MarketStore;
use crate::types::{
    to_exchange_symbol, ExchangeId, InstrumentType, MakerOrderProgress, OrderRequest, OrderType,
    Side,
};

type HmacSha256 = Hmac<Sha256>;

/// 按 Hotcoin SignatureVersion 2 规范执行 RFC 3986 UTF-8 URL 编码（十六进制大写）。
pub fn hotcoin_percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 8);
    for &b in input.as_bytes() {
        let unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~');
        if unreserved {
            out.push(b as char);
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{:02X}", b);
        }
    }
    out
}

/// 计算 Hotcoin 官方 SignatureVersion 2 (`HmacSHA256` + `Base64`) 签名。
pub fn sign_hotcoin_v2(
    method: &str,
    host: &str,
    path: &str,
    params: &BTreeMap<String, String>,
    secret: &str,
) -> (String, String) {
    let canonical_query = params
        .iter()
        .filter(|(k, _)| k.as_str() != "Signature")
        .map(|(k, v)| {
            format!(
                "{}={}",
                hotcoin_percent_encode(k),
                hotcoin_percent_encode(v)
            )
        })
        .collect::<Vec<_>>()
        .join("&");
    let pre_sign = format!(
        "{}\n{}\n{}\n{}",
        method.trim().to_uppercase(),
        host.trim().to_lowercase(),
        path.trim(),
        canonical_query
    );
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key size");
    mac.update(pre_sign.as_bytes());
    let sig_b64 = BASE64_STD.encode(mac.finalize().into_bytes());
    (canonical_query, sig_b64)
}

fn extract_hotcoin_order_id(resp: &Value, k1: &str, k2: &str, fallback: &str) -> String {
    resp.get("data")
        .and_then(|d| {
            let v = d.get(k1).or_else(|| d.get(k2)).unwrap_or(d);
            v.as_str()
                .map(String::from)
                .or_else(|| v.as_i64().map(|n| n.to_string()))
        })
        .unwrap_or_else(|| fallback.to_string())
}

/// 按 Hotcoin 现货（`api.hotcoinfin.com` 秒级 ISO8601）与永续（`api-ct.hotcoin.fit` 毫秒级 ISO8601）端点规范生成统一时间戳。
pub fn format_hotcoin_timestamp(clock_offset_ms: i64, instrument: InstrumentType) -> String {
    let dt = Utc::now() + chrono::Duration::milliseconds(clock_offset_ms);
    match instrument {
        InstrumentType::Spot => dt.to_rfc3339_opts(SecondsFormat::Secs, true),
        InstrumentType::Perp => dt.to_rfc3339_opts(SecondsFormat::Millis, true),
    }
}

fn hotcoin_iso_timestamp(vault: &CredentialVault, instrument: InstrumentType) -> String {
    format_hotcoin_timestamp(vault.active_clock_offset_ms(ExchangeId::Hotcoin), instrument)
}

/// Hotcoin 现货与永续合约异构订单状态统一解析结果（全局唯一事实源 SSOT）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotcoinParsedOrderStatus {
    /// 归一化标准状态字符串（如 `"NEW"` / `"PARTIALLY_FILLED"` / `"FILLED"` / `"PENDING_CANCEL"` / `"CANCELED"` / `"REJECTED"`）。
    pub canonical_status: String,
    /// 是否为交易所显式确认的满额成交终态（`FILLED`）。
    pub is_explicit_filled: bool,
    /// 是否已进入不可逆终态（现货 `4 => PENDING_CANCEL` 撤单在途严格为 `false`）。
    pub is_terminal: bool,
    /// 是否处于撤单、拒单、过期或撤单在途态（防 `rem == 0` 被误判为满额成交）。
    pub is_non_fill_terminal_or_canceling: bool,
}

/// 统一解析 Hotcoin 现货与永续合约 JSON 整数及字符串订单状态（全局唯一事实源 SSOT）：
/// - Spot 整数：`2 => FILLED (terminal=true)`, `3 | 5 => CANCELED (terminal=true)`, `4 => PENDING_CANCEL (terminal=false, non_fill_canceling=true)`, `-1 => REJECTED (terminal=true)`；
/// - Perp 整数：`2 => FILLED (terminal=true)`, `3 | 4 => CANCELED (terminal=true)`, `-1 => REJECTED (terminal=true)`；
/// - 字符串：完整覆盖 `"FILLED"`, `"CANCELED"`, `"CANCELLED"`, `"EXPIRED"`, `"EXPIRED_IN_MATCH"`, `"PARTIALLY_FILLED_CANCELED"`, `"CLOSED"`, `"DEACTIVATED"`, `"PENDING_CANCEL"`, `"REJECTED"`。
pub fn parse_hotcoin_order_status(
    obj: &Value,
    instrument: InstrumentType,
) -> HotcoinParsedOrderStatus {
    if let Some(st_val) = obj.get("status").or_else(|| obj.get("state")) {
        if let Some(code_i) = st_val
            .as_i64()
            .or_else(|| st_val.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        {
            let (label, filled, terminal, non_fill) = match instrument {
                InstrumentType::Spot => match code_i {
                    2 => ("FILLED", true, true, false),
                    3 | 5 | 6 => ("CANCELED", false, true, true),
                    4 => ("PENDING_CANCEL", false, false, true),
                    -1 => ("REJECTED", false, true, true),
                    1 => ("NEW", false, false, false),
                    _ => ("NEW", false, false, false),
                },
                InstrumentType::Perp => match code_i {
                    2 => ("FILLED", true, true, false),
                    3 | 4 => ("CANCELED", false, true, true),
                    -1 => ("REJECTED", false, true, true),
                    1 => ("PARTIALLY_FILLED", false, false, false),
                    _ => ("NEW", false, false, false),
                },
            };
            return HotcoinParsedOrderStatus {
                canonical_status: label.to_string(),
                is_explicit_filled: filled,
                is_terminal: terminal,
                is_non_fill_terminal_or_canceling: non_fill,
            };
        }
        if let Some(s) = st_val.as_str() {
            let up = s.trim().to_ascii_uppercase();
            if !up.is_empty() {
                return match up.as_str() {
                    "FILLED" => HotcoinParsedOrderStatus {
                        canonical_status: "FILLED".to_string(),
                        is_explicit_filled: true,
                        is_terminal: true,
                        is_non_fill_terminal_or_canceling: false,
                    },
                    "CANCELED"
                    | "CANCELLED"
                    | "EXPIRED"
                    | "EXPIRED_IN_MATCH"
                    | "PARTIALLY_FILLED_CANCELED"
                    | "CLOSED"
                    | "DEACTIVATED" => HotcoinParsedOrderStatus {
                        canonical_status: up,
                        is_explicit_filled: false,
                        is_terminal: true,
                        is_non_fill_terminal_or_canceling: true,
                    },
                    "PENDING_CANCEL" => HotcoinParsedOrderStatus {
                        canonical_status: "PENDING_CANCEL".to_string(),
                        is_explicit_filled: false,
                        is_terminal: false,
                        is_non_fill_terminal_or_canceling: true,
                    },
                    "REJECTED" => HotcoinParsedOrderStatus {
                        canonical_status: "REJECTED".to_string(),
                        is_explicit_filled: false,
                        is_terminal: true,
                        is_non_fill_terminal_or_canceling: true,
                    },
                    "PARTIAL" | "PARTIAL_FILLED" | "PARTIALLY_FILLED" => HotcoinParsedOrderStatus {
                        canonical_status: "PARTIALLY_FILLED".to_string(),
                        is_explicit_filled: false,
                        is_terminal: false,
                        is_non_fill_terminal_or_canceling: false,
                    },
                    "OPEN" | "LIVE" | "SUBMITTED" | "NEW" => HotcoinParsedOrderStatus {
                        canonical_status: "NEW".to_string(),
                        is_explicit_filled: false,
                        is_terminal: false,
                        is_non_fill_terminal_or_canceling: false,
                    },
                    _ => HotcoinParsedOrderStatus {
                        canonical_status: up,
                        is_explicit_filled: false,
                        is_terminal: false,
                        is_non_fill_terminal_or_canceling: false,
                    },
                };
            }
        }
    }
    HotcoinParsedOrderStatus {
        canonical_status: "NEW".to_string(),
        is_explicit_filled: false,
        is_terminal: false,
        is_non_fill_terminal_or_canceling: false,
    }
}

fn is_hotcoin_spot_code_ok(resp: &Value) -> bool {
    resp.get("code")
        .is_some_and(|c| c.as_i64() == Some(200) || c.as_str() == Some("200"))
}

fn is_hotcoin_perp_code_ok(resp: &Value) -> bool {
    resp.get("code").is_some_and(|c| {
        matches!(c.as_i64(), Some(0 | 200)) || matches!(c.as_str(), Some("0" | "200"))
    })
}

/// 向 Hotcoin Global 发送现货或永续合约实盘委托（默认无目录入口）。
pub async fn place_hotcoin_order(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    store: &MarketStore,
    req: &OrderRequest,
) -> VenueOrderResult {
    place_hotcoin_order_with_catalog(None, (client, vault), (cfg, store), req).await
}

/// 向 Hotcoin Global 发送现货或永续合约实盘委托（支持挂载 `InstrumentCatalog`；永续乘数严格为 `1.0`，杜绝误用 AstralX 乘数）。
pub async fn place_hotcoin_order_with_catalog(
    catalog: Option<&InstrumentCatalog>,
    net: (&Client, &CredentialVault),
    env: (&ExchangeEndpointConfig, &MarketStore),
    req: &OrderRequest,
) -> VenueOrderResult {
    let (client, vault) = net;
    let (cfg, store) = env;
    match req.instrument {
        InstrumentType::Spot => {
            place_hotcoin_spot(catalog, (client, vault), (cfg, store), req).await
        }
        InstrumentType::Perp => place_hotcoin_perp(catalog, (client, vault), cfg, req).await,
    }
}

async fn place_hotcoin_spot(
    catalog: Option<&InstrumentCatalog>,
    net: (&Client, &CredentialVault),
    env: (&ExchangeEndpointConfig, &MarketStore),
    raw_req: &OrderRequest,
) -> VenueOrderResult {
    let (client, vault) = net;
    let (cfg, store) = env;
    let req = quantize_base_order_with_catalog(catalog, raw_req, "Hotcoin Spot")?;
    let creds = vault.get();
    let api_key = creds
        .hotcoin_key
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing HOTCOIN_API_KEY")))?;
    let secret = creds
        .hotcoin_secret
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing HOTCOIN_API_SECRET")))?;

    if req.order_type == OrderType::PostOnly {
        let px = req
            .limit_price
            .filter(|p| *p > Decimal::ZERO)
            .ok_or_else(|| {
                VenuePlaceError::rejected(anyhow!("Hotcoin Spot Post-Only missing limit_price"))
            })?;
        if let Some(book) = store.get_book(ExchangeId::Hotcoin, &req.symbol, InstrumentType::Spot) {
            let crossed = match req.side {
                Side::Buy => book.best_ask().is_some_and(|a| px >= a.price),
                Side::Sell => book.best_bid().is_some_and(|b| px <= b.price),
            };
            if crossed {
                return Err(VenuePlaceError::rejected(anyhow!(
                    "Hotcoin Spot Post-Only order would cross spread (px={})",
                    px
                )));
            }
        }
    }

    let trade_px = req
        .limit_price
        .filter(|p| *p > Decimal::ZERO)
        .or_else(|| {
            store
                .get_book(ExchangeId::Hotcoin, &req.symbol, InstrumentType::Spot)
                .and_then(|b| match req.side {
                    Side::Buy => b.best_ask().map(|l| l.price * dec!(1.005)),
                    Side::Sell => b.best_bid().map(|l| l.price * dec!(0.995)),
                })
        })
        .unwrap_or(Decimal::ZERO);
    if trade_px <= Decimal::ZERO {
        return Err(VenuePlaceError::rejected(anyhow!(
            "Hotcoin Spot order missing valid tradePrice and live orderbook on {}",
            req.symbol
        )));
    }

    let symbol = to_exchange_symbol(ExchangeId::Hotcoin, &req.symbol, InstrumentType::Spot);
    let ts_iso = hotcoin_iso_timestamp(vault, InstrumentType::Spot);
    let order_type_str = match req.order_type {
        OrderType::PostOnly => "post_only",
        OrderType::IocLimit => "ioc",
        OrderType::Market => "market",
    };

    let mut params = BTreeMap::new();
    params.insert("AccessKeyId".to_string(), api_key.to_string());
    params.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    params.insert("SignatureVersion".to_string(), "2".to_string());
    params.insert("Timestamp".to_string(), ts_iso);
    params.insert("symbol".to_string(), symbol);
    params.insert(
        "type".to_string(),
        match req.side {
            Side::Buy => "buy".to_string(),
            Side::Sell => "sell".to_string(),
        },
    );
    params.insert("orderType".to_string(), order_type_str.to_string());
    params.insert(
        "tradeAmount".to_string(),
        req.quantity.normalize().to_string(),
    );
    params.insert("tradePrice".to_string(), trade_px.normalize().to_string());
    params.insert(
        "clientOrderId".to_string(),
        req.client_order_id.replace('-', ""),
    );

    let base_url = cfg.spot_rest_url.trim_end_matches('/');
    let path = "/v1/order/place";
    let host = extract_host_from_base_url(base_url, "api.hotcoinfin.com");
    let (canonical_query, sig_b64) = sign_hotcoin_v2("POST", &host, path, &params, secret);
    let url = format!(
        "{}{}?{}&Signature={}",
        base_url,
        path,
        canonical_query,
        hotcoin_percent_encode(&sig_b64)
    );
    let resp = send_order_http("Hotcoin Spot", client.post(&url)).await?;
    if is_cex_http200_code_ambiguous(&resp) {
        return Err(VenuePlaceError::ambiguous(anyhow!(
            "Hotcoin Spot HTTP-200 gateway timeout/missing code: {}",
            resp
        )));
    }
    if !is_hotcoin_spot_code_ok(&resp) {
        return Err(VenuePlaceError::rejected(anyhow!(
            "Hotcoin Spot order rejected: {}",
            resp
        )));
    }
    let ord_id = extract_hotcoin_order_id(&resp, "ID", "orderId", "hotcoin-spot-live");
    if req.order_type == OrderType::PostOnly {
        return Ok(VenueOrderFill::new(ord_id, Decimal::ZERO, trade_px));
    }
    await_hotcoin_taker_settlement(catalog, (client, vault), cfg, (&req, &ord_id)).await
}

async fn place_hotcoin_perp(
    catalog: Option<&InstrumentCatalog>,
    net: (&Client, &CredentialVault),
    cfg: &ExchangeEndpointConfig,
    raw_req: &OrderRequest,
) -> VenueOrderResult {
    let (client, vault) = net;
    let creds = vault.get();
    let api_key = creds
        .hotcoin_key
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing HOTCOIN_API_KEY")))?;
    let secret = creds
        .hotcoin_secret
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing HOTCOIN_API_SECRET")))?;

    let mult =
        resolve_contract_multiplier(catalog, ExchangeId::Hotcoin, &raw_req.symbol, InstrumentType::Perp);
    let amount_str = if mult != Decimal::ONE {
        let (contracts, _, _) = base_qty_to_contracts(
            catalog,
            ExchangeId::Hotcoin,
            &raw_req.symbol,
            raw_req.quantity,
            "Hotcoin Perp",
        )?;
        contracts.normalize().to_string()
    } else {
        let q_req = quantize_base_order_with_catalog(catalog, raw_req, "Hotcoin Perp")?;
        q_req.quantity.normalize().to_string()
    };

    let contract_code =
        to_exchange_symbol(ExchangeId::Hotcoin, &raw_req.symbol, InstrumentType::Perp);
    let reduce = raw_req.reduce_only || raw_req.is_rollback;
    let side = match (raw_req.side, reduce) {
        (Side::Buy, false) => "open_long",
        (Side::Sell, false) => "open_short",
        (Side::Buy, true) => "close_short",
        (Side::Sell, true) => "close_long",
    };
    let aligned_limit_px = quantize_perp_limit_price(
        catalog,
        ExchangeId::Hotcoin,
        &raw_req.symbol,
        raw_req.side,
        raw_req.order_type,
        raw_req.limit_price,
    );
    let (ord_type, px_str, ioc_flag, be_maker_flag) = match (
        raw_req.order_type,
        aligned_limit_px.filter(|p| *p > Decimal::ZERO),
    ) {
        (OrderType::PostOnly, Some(px)) => ("10", px.normalize().to_string(), 0, 1),
        (OrderType::IocLimit, Some(px)) => ("10", px.normalize().to_string(), 1, 0),
        _ => ("11", "0".to_string(), 1, 0),
    };

    let base_url = cfg.perp_rest_url.trim_end_matches('/');
    let path = format!("/api/v1/perpetual/products/{}/order", contract_code);
    let host = extract_host_from_base_url(base_url, "api-ct.hotcoin.fit");
    let mut auth_params = BTreeMap::new();
    auth_params.insert("AccessKeyId".to_string(), api_key.to_string());
    auth_params.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    auth_params.insert("SignatureVersion".to_string(), "2".to_string());
    auth_params.insert(
        "Timestamp".to_string(),
        hotcoin_iso_timestamp(vault, InstrumentType::Perp),
    );
    let (canonical_query, sig_b64) =
        sign_hotcoin_v2("POST", &host, &path, &auth_params, secret);
    let url = format!(
        "{}{}?{}&Signature={}",
        base_url,
        path,
        canonical_query,
        hotcoin_percent_encode(&sig_b64)
    );
    let body = json!({
        "type": ord_type,
        "side": side,
        "price": px_str,
        "amount": amount_str,
        "ioc": ioc_flag,
        "beMaker": be_maker_flag,
        "clientOid": raw_req.client_order_id.replace('-', "")
    });
    let resp = send_order_http("Hotcoin Perp", client.post(&url).json(&body)).await?;
    // 网关返回缺失 "code" 或 500/504/-1 等反代超时码时必须归类为 AmbiguousInFlight，严禁误判零敞口拒单！
    if is_cex_http200_code_ambiguous(&resp) {
        return Err(VenuePlaceError::ambiguous(anyhow!(
            "Hotcoin Perp HTTP-200 gateway timeout/missing code: {}",
            resp
        )));
    }
    if !is_hotcoin_perp_code_ok(&resp) {
        return Err(VenuePlaceError::rejected(anyhow!(
            "Hotcoin Perp order rejected: {}",
            resp
        )));
    }
    let ord_id = extract_hotcoin_order_id(&resp, "orderId", "id", "hotcoin-perp-live");
    if raw_req.order_type == OrderType::PostOnly {
        return Ok(VenueOrderFill::new(
            ord_id,
            Decimal::ZERO,
            aligned_limit_px.unwrap_or(Decimal::ZERO),
        ));
    }
    await_hotcoin_taker_settlement(catalog, (client, vault), cfg, (raw_req, &ord_id)).await
}

async fn await_hotcoin_taker_settlement(
    catalog: Option<&InstrumentCatalog>,
    net: (&Client, &CredentialVault),
    cfg: &ExchangeEndpointConfig,
    target: (&OrderRequest, &str),
) -> VenueOrderResult {
    let (client, vault) = net;
    let (req, order_id) = target;
    for delay_ms in TAKER_SETTLEMENT_POLL_DELAYS_MS {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        if let Ok(prog) =
            hotcoin_order_lifecycle_with_catalog(catalog, (client, vault), cfg, (req, order_id, false))
                .await
        {
            if prog.is_terminal {
                return Ok(VenueOrderFill::from_progress(prog));
            }
        }
    }
    // 对仍未终结的 IOC / Market 剩余挂单主动撤单回收，确保严格具备 IOC 语义
    if let Ok(prog) =
        hotcoin_order_lifecycle_with_catalog(catalog, (client, vault), cfg, (req, order_id, true))
            .await
    {
        if prog.is_terminal {
            return Ok(VenueOrderFill::from_progress(prog));
        }
    }
    Err(VenuePlaceError::ambiguous(anyhow!(
        "Hotcoin taker order {} settlement unconfirmed after micro-polls",
        order_id
    )))
}

/// 按订单 ID 查询或撤销 Hotcoin 现货/永续挂单。
pub async fn hotcoin_order_lifecycle(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
    order_id: &str,
    is_cancel: bool,
) -> Result<MakerOrderProgress> {
    hotcoin_order_lifecycle_with_catalog(None, (client, vault), cfg, (req, order_id, is_cancel))
        .await
}

/// 按订单 ID 查询或撤销 Hotcoin 现货/永续挂单（支持挂载 `InstrumentCatalog`）。
pub async fn hotcoin_order_lifecycle_with_catalog(
    catalog: Option<&InstrumentCatalog>,
    net: (&Client, &CredentialVault),
    cfg: &ExchangeEndpointConfig,
    target: (&OrderRequest, &str, bool),
) -> Result<MakerOrderProgress> {
    let (client, vault) = net;
    let (req, order_id, is_cancel) = target;
    let creds = vault.get();
    let api_key = creds
        .hotcoin_key
        .as_deref()
        .context("missing HOTCOIN_API_KEY")?;
    let secret = creds
        .hotcoin_secret
        .as_deref()
        .context("missing HOTCOIN_API_SECRET")?;
    match req.instrument {
        InstrumentType::Spot => {
            hotcoin_spot_lifecycle(
                (client, vault),
                cfg.spot_rest_url.trim_end_matches('/'),
                (api_key, secret),
                (req, order_id, is_cancel),
            )
            .await
        }
        InstrumentType::Perp => {
            hotcoin_perp_lifecycle(
                catalog,
                (client, vault),
                cfg.perp_rest_url.trim_end_matches('/'),
                (api_key, secret),
                (req, order_id, is_cancel),
            )
            .await
        }
    }
}

async fn hotcoin_spot_lifecycle(
    net: (&Client, &CredentialVault),
    base_url: &str,
    auth: (&str, &str),
    target: (&OrderRequest, &str, bool),
) -> Result<MakerOrderProgress> {
    let (client, vault) = net;
    let (api_key, secret) = auth;
    let (req, order_id, is_cancel) = target;
    let clean_order_id = order_id.trim();
    if clean_order_id.is_empty() || clean_order_id == "hotcoin-spot-live" {
        anyhow::bail!(
            "Hotcoin Spot /v1/order/detailById requires valid exchange order id (got '{}')",
            clean_order_id
        );
    }
    let host = extract_host_from_base_url(base_url, "api.hotcoinfin.com");
    if is_cancel {
        let mut cp = BTreeMap::new();
        cp.insert("AccessKeyId".to_string(), api_key.to_string());
        cp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        cp.insert("SignatureVersion".to_string(), "2".to_string());
        cp.insert(
            "Timestamp".to_string(),
            hotcoin_iso_timestamp(vault, InstrumentType::Spot),
        );
        cp.insert("id".to_string(), clean_order_id.to_string());
        let (cq, cs) = sign_hotcoin_v2("POST", &host, "/v1/order/cancel", &cp, secret);
        let _ = client
            .post(format!(
                "{}/v1/order/cancel?{}&Signature={}",
                base_url,
                cq,
                hotcoin_percent_encode(&cs)
            ))
            .send()
            .await;
    }
    query_hotcoin_spot_detail_by_required_id((client, vault), base_url, &host, (api_key, secret), req, clean_order_id).await
}

/// 凭必选的交易所 `id` 参数调用 Hotcoin `/v1/order/detailById`（严禁在仅知 `clientOrderId` 时调用本接口）。
async fn query_hotcoin_spot_detail_by_required_id(
    net: (&Client, &CredentialVault),
    base_url: &str,
    host: &str,
    auth: (&str, &str),
    req: &OrderRequest,
    order_id: &str,
) -> Result<MakerOrderProgress> {
    let (client, vault) = net;
    let (api_key, secret) = auth;
    let clean_id = order_id.trim();
    if clean_id.is_empty() {
        anyhow::bail!("Hotcoin /v1/order/detailById missing required 'id' parameter");
    }
    let mut qp = BTreeMap::new();
    qp.insert("AccessKeyId".to_string(), api_key.to_string());
    qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    qp.insert("SignatureVersion".to_string(), "2".to_string());
    qp.insert(
        "Timestamp".to_string(),
        hotcoin_iso_timestamp(vault, InstrumentType::Spot),
    );
    qp.insert("id".to_string(), clean_id.to_string());
    let (qq, qs) = sign_hotcoin_v2("GET", host, "/v1/order/detailById", &qp, secret);
    let resp: Value = client
        .get(format!(
            "{}/v1/order/detailById?{}&Signature={}",
            base_url,
            qq,
            hotcoin_percent_encode(&qs)
        ))
        .send()
        .await?
        .json()
        .await?;
    if !is_hotcoin_spot_code_ok(&resp) || !resp["data"].is_object() {
        anyhow::bail!("Hotcoin Spot order detail query failed: {}", resp);
    }
    let mut prog = parse_hotcoin_spot_order_obj(&resp["data"], req, clean_id);
    if prog.filled_qty > Decimal::ZERO
        && (prog.trade_ids.is_empty() || prog.avg_fill_price <= Decimal::ZERO)
    {
        enrich_hotcoin_spot_progress_trade_ids(
            net,
            base_url,
            host,
            auth,
            req,
            &mut prog,
        )
        .await;
    }
    crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
    Ok(prog)
}

fn extract_hotcoin_embedded_trade_ids(d: &Value) -> Vec<String> {
    let mut out = Vec::new();
    for key in ["matchResults", "trades", "fills"] {
        if let Some(arr) = d.get(key).and_then(Value::as_array) {
            for row in arr {
                if let Some(tid) = extract_hotcoin_row_trade_id(row) {
                    if !out.contains(&tid) {
                        out.push(tid);
                    }
                }
            }
        }
    }
    out
}

fn extract_hotcoin_row_trade_id(row: &Value) -> Option<String> {
    row.get("tradeId")
        .or_else(|| row.get("matchId"))
        .or_else(|| row.get("dealId"))
        .or_else(|| row.get("execId"))
        .or_else(|| row.get("id"))
        .and_then(|v| {
            v.as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .or_else(|| v.as_i64().map(|n| n.to_string()))
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        })
}

fn parse_hotcoin_spot_order_obj(d: &Value, req: &OrderRequest, fallback_id: &str) -> MakerOrderProgress {
    let ord_id = d
        .get("id")
        .or_else(|| d.get("orderId"))
        .and_then(|v| {
            v.as_str()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .or_else(|| v.as_i64().map(|n| n.to_string()))
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        })
        .unwrap_or_else(|| fallback_id.to_string());
    let st = parse_hotcoin_order_status(d, InstrumentType::Spot);
    let filled = crate::execution::venues::extract_order_filled_qty_with_remaining_fallback(
        d,
        &[
            "filledAmount",
            "dealAmount",
            "executedQty",
            "executeQty",
            "filled_qty",
            "cumExecQty",
        ],
        &["count", "amount", "tradeAmount", "origQty"],
        &["leftCount", "remainAmount", "leavesQty"],
        st.is_explicit_filled,
        st.is_non_fill_terminal_or_canceling,
    );
    let is_terminal = st.is_terminal;
    let avg_px = first_positive_json_decimal(d, &["filledPrice", "avgPrice", "dealPrice"]);
    let resolved_px = if avg_px > Decimal::ZERO {
        avg_px
    } else if is_terminal && filled > Decimal::ZERO && req.order_type == OrderType::PostOnly {
        req.limit_price.unwrap_or(Decimal::ZERO)
    } else {
        Decimal::ZERO
    };
    let fee_val = d.get("fees").or_else(|| d.get("fee"));
    let raw_fee = fee_val
        .map(|v| parse_json_decimal(Some(v)).abs())
        .filter(|f| *f > Decimal::ZERO || (filled > Decimal::ZERO && fee_val.is_some()));
    let fee_asset = raw_fee.and_then(|_| {
        resolve_fee_asset_or_default(
            d.get("feeCurrency")
                .or_else(|| d.get("feeAsset"))
                .and_then(Value::as_str),
            ExchangeId::Hotcoin,
            InstrumentType::Spot,
            req.side,
            &req.symbol,
        )
    });
    MakerOrderProgress {
        exchange_order_id: ord_id,
        filled_qty: filled.normalize(),
        avg_fill_price: resolved_px,
        is_terminal,
        reported_fee: raw_fee,
        reported_fee_asset: fee_asset,
        trade_ids: extract_hotcoin_embedded_trade_ids(d),
        venue_updated_at_ms: extract_venue_order_updated_at_ms(d),
    }
}

async fn hotcoin_perp_lifecycle(
    catalog: Option<&InstrumentCatalog>,
    net: (&Client, &CredentialVault),
    base_url: &str,
    auth: (&str, &str),
    target: (&OrderRequest, &str, bool),
) -> Result<MakerOrderProgress> {
    let (client, vault) = net;
    let (api_key, secret) = auth;
    let (req, order_id, is_cancel) = target;
    let host = extract_host_from_base_url(base_url, "api-ct.hotcoin.fit");
    let code = to_exchange_symbol(ExchangeId::Hotcoin, &req.symbol, InstrumentType::Perp);
    let mult =
        resolve_contract_multiplier(catalog, ExchangeId::Hotcoin, &req.symbol, InstrumentType::Perp);
    if is_cancel {
        let c_path = format!("/api/v1/perpetual/products/{}/cancel-order", code);
        let mut cp = BTreeMap::new();
        cp.insert("AccessKeyId".to_string(), api_key.to_string());
        cp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        cp.insert("SignatureVersion".to_string(), "2".to_string());
        cp.insert(
            "Timestamp".to_string(),
            hotcoin_iso_timestamp(vault, InstrumentType::Perp),
        );
        let (cq, cs) = sign_hotcoin_v2("POST", &host, &c_path, &cp, secret);
        let _ = client
            .post(format!(
                "{}{}?{}&Signature={}",
                base_url,
                c_path,
                cq,
                hotcoin_percent_encode(&cs)
            ))
            .json(&json!({ "orderId": order_id }))
            .send()
            .await;
    }
    let q_path = format!("/api/v1/perpetual/products/{}/order/{}", code, order_id);
    let mut qp = BTreeMap::new();
    qp.insert("AccessKeyId".to_string(), api_key.to_string());
    qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    qp.insert("SignatureVersion".to_string(), "2".to_string());
    qp.insert(
        "Timestamp".to_string(),
        hotcoin_iso_timestamp(vault, InstrumentType::Perp),
    );
    let (qq, qs) = sign_hotcoin_v2("GET", &host, &q_path, &qp, secret);
    let resp: Value = client
        .get(format!(
            "{}{}?{}&Signature={}",
            base_url,
            q_path,
            qq,
            hotcoin_percent_encode(&qs)
        ))
        .send()
        .await?
        .json()
        .await?;
    if !is_hotcoin_perp_code_ok(&resp) {
        anyhow::bail!("Hotcoin Perp order query failed: {}", resp);
    }
    let d = resp.get("data").unwrap_or(&resp);
    let st = parse_hotcoin_order_status(d, InstrumentType::Perp);
    let is_terminal = st.is_terminal;
    let exec_contracts = crate::execution::venues::extract_order_filled_qty_with_remaining_fallback(
        d,
        &[
            "filledAmount",
            "dealAmount",
            "executedQty",
            "executeQty",
            "filled_qty",
            "cumExecQty",
        ],
        &["count", "amount", "tradeAmount", "origQty"],
        &["leftCount", "remainAmount", "leavesQty"],
        st.is_explicit_filled,
        st.is_non_fill_terminal_or_canceling,
    );
    let filled_qty = (exec_contracts * mult).normalize();
    let raw_avg = first_positive_json_decimal(d, &["filledPrice", "avgPrice", "dealPrice"]);
    let avg_px = if raw_avg > Decimal::ZERO {
        raw_avg
    } else if is_terminal && filled_qty > Decimal::ZERO && req.order_type == OrderType::PostOnly {
        req.limit_price.unwrap_or(Decimal::ZERO)
    } else {
        Decimal::ZERO
    };
    let raw_fee = d
        .get("fee")
        .or_else(|| d.get("fees"))
        .map(|v| parse_json_decimal(Some(v)).abs())
        .filter(|f| *f > Decimal::ZERO || (filled_qty > Decimal::ZERO && d.get("fee").or_else(|| d.get("fees")).is_some()));
    let fee_asset = raw_fee.and_then(|_| {
        resolve_fee_asset_or_default(
            d.get("feeCurrency")
                .or_else(|| d.get("feeAsset"))
                .and_then(Value::as_str),
            ExchangeId::Hotcoin,
            InstrumentType::Perp,
            req.side,
            &req.symbol,
        )
    });
    let mut prog = MakerOrderProgress {
        exchange_order_id: order_id.to_string(),
        filled_qty,
        avg_fill_price: avg_px,
        is_terminal,
        reported_fee: raw_fee,
        reported_fee_asset: fee_asset,
        trade_ids: extract_hotcoin_embedded_trade_ids(d),
        venue_updated_at_ms: extract_venue_order_updated_at_ms(d),
    };
    if prog.filled_qty > Decimal::ZERO
        && (prog.trade_ids.is_empty() || prog.avg_fill_price <= Decimal::ZERO)
    {
        enrich_hotcoin_perp_progress_trade_ids(
            net,
            base_url,
            &host,
            auth,
            (&code, mult, req),
            &mut prog,
        )
        .await;
    }
    crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
    Ok(prog)
}

fn hotcoin_row_matches_client_id(row: &Value, clean_cid: &str, raw_cid: &str) -> bool {
    for key in ["clientOrderId", "clientOid", "client_oid", "client_order_id"] {
        let Some(v) = row.get(key) else {
            continue;
        };
        if let Some(s) = v.as_str() {
            let trimmed = s.trim();
            if !trimmed.is_empty()
                && (trimmed == clean_cid
                    || trimmed == raw_cid
                    || trimmed.replace('-', "") == clean_cid)
            {
                return true;
            }
        } else if let Some(n) = v.as_i64().map(|x| x.to_string()).or_else(|| v.as_u64().map(|x| x.to_string())) {
            if n == clean_cid || n == raw_cid {
                return true;
            }
        }
    }
    false
}

async fn query_signed_hotcoin_spot_get(
    client: &Client,
    endpoint: (&str, &str, &str),
    auth: (&str, &str, &CredentialVault),
    extra_params: &[(&str, String)],
) -> Result<Value> {
    let (base_url, host, path) = endpoint;
    let (api_key, secret, vault) = auth;
    let mut qp = BTreeMap::new();
    qp.insert("AccessKeyId".to_string(), api_key.to_string());
    qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    qp.insert("SignatureVersion".to_string(), "2".to_string());
    qp.insert(
        "Timestamp".to_string(),
        hotcoin_iso_timestamp(vault, InstrumentType::Spot),
    );
    for (k, v) in extra_params {
        qp.insert((*k).to_string(), v.clone());
    }
    let (qq, qs) = sign_hotcoin_v2("GET", host, path, &qp, secret);
    let resp: Value = client
        .get(format!(
            "{}{}?{}&Signature={}",
            base_url,
            path,
            qq,
            hotcoin_percent_encode(&qs)
        ))
        .send()
        .await?
        .json()
        .await?;
    Ok(resp)
}

async fn reconcile_hotcoin_spot_by_client_id(
    net: (&Client, &CredentialVault),
    base_url: &str,
    auth: (&str, &str),
    req: &OrderRequest,
    clean_cid: &str,
    sent_at_ms: i64,
) -> Result<MakerOrderProgress> {
    let (client, vault) = net;
    let (api_key, secret) = auth;
    let host = extract_host_from_base_url(base_url, "api.hotcoinfin.com");
    let symbol = to_exchange_symbol(ExchangeId::Hotcoin, &req.symbol, InstrumentType::Spot);

    // 1. 严禁无 `id` 调用 `/v1/order/detailById`！先查当前委托（`type=1`）与历史委托（`type=2`）列表按 `clientOrderId` 匹配
    for (entrust_type, default_terminal) in [("1", false), ("2", true)] {
        let resp = query_signed_hotcoin_spot_get(
            client,
            (base_url, &host, "/v1/order/entrust"),
            (api_key, secret, vault),
            &[
                ("symbol", symbol.clone()),
                ("type", entrust_type.to_string()),
                ("count", "100".to_string()),
            ],
        )
        .await?;
        if !is_hotcoin_spot_code_ok(&resp) {
            anyhow::bail!(
                "Hotcoin Spot /v1/order/entrust(type={}) reconcile failed: {}",
                entrust_type,
                resp
            );
        }
        let arr_opt = resp
            .get("data")
            .and_then(|d| {
                d.get("entrutsCur")
                    .or_else(|| d.get("entrutsHis"))
                    .or_else(|| d.get("list"))
                    .or(Some(d))
            })
            .and_then(Value::as_array);
        if let Some(arr) = arr_opt {
            if let Some(found) = arr
                .iter()
                .find(|o| hotcoin_row_matches_client_id(o, clean_cid, &req.client_order_id))
            {
                let mut prog = parse_hotcoin_spot_order_obj(found, req, clean_cid);
                if default_terminal && !prog.is_terminal && found.get("status").is_none() {
                    prog.is_terminal = true;
                }
                // 获得真实数字 `id` 后，若成交均价或手续费尚未回填，可安全携带必选 `id` 参数补查详情
                if prog.exchange_order_id != clean_cid
                    && !prog.exchange_order_id.is_empty()
                    && prog.filled_qty > Decimal::ZERO
                    && (prog.avg_fill_price <= Decimal::ZERO || prog.reported_fee.is_none())
                {
                    if let Ok(detail_prog) = query_hotcoin_spot_detail_by_required_id(
                        (client, vault),
                        base_url,
                        &host,
                        (api_key, secret),
                        req,
                        &prog.exchange_order_id,
                    )
                    .await
                    {
                        return Ok(detail_prog);
                    }
                }
                if prog.filled_qty > Decimal::ZERO
                    && (prog.trade_ids.is_empty() || prog.avg_fill_price <= Decimal::ZERO)
                {
                    enrich_hotcoin_spot_progress_trade_ids(
                        (client, vault),
                        base_url,
                        &host,
                        (api_key, secret),
                        req,
                        &mut prog,
                    )
                    .await;
                }
                crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
                return Ok(prog);
            }
        }
    }

    // 2. 继续检索历史成交列表 `/v1/order/matchresults` 按 `clientOrderId`（或已匹配的委托号）汇总核实，绝不漏记瞬时满成单
    let match_resp = query_signed_hotcoin_spot_get(
        client,
        (base_url, &host, "/v1/order/matchresults"),
        (api_key, secret, vault),
        &[("symbol", symbol), ("count", "100".to_string())],
    )
    .await?;
    if !is_hotcoin_spot_code_ok(&match_resp) {
        anyhow::bail!(
            "Hotcoin Spot /v1/order/matchresults reconcile failed: {}",
            match_resp
        );
    }
    if let Some(arr) = match_resp
        .get("data")
        .and_then(|d| {
            d.get("matchResults")
                .or_else(|| d.get("trades"))
                .or_else(|| d.get("list"))
                .or(Some(d))
        })
        .and_then(Value::as_array)
    {
        let mut total_qty = Decimal::ZERO;
        let mut total_notional = Decimal::ZERO;
        let mut total_fee = Decimal::ZERO;
        let mut common_fee_asset: Option<String> = None;
        let mut mixed_fee_asset = false;
        let mut saw_fee = false;
        let mut matched_oid: Option<String> = None;
        let mut max_trade_ts: Option<i64> = None;
        let mut trade_ids = Vec::new();
        for row in arr {
            if !hotcoin_row_matches_client_id(row, clean_cid, &req.client_order_id) {
                continue;
            }
            let qty = first_positive_json_decimal(
                row,
                &["filledAmount", "dealAmount", "count", "amount"],
            );
            let px = first_positive_json_decimal(row, &["filledPrice", "dealPrice", "price"]);
            if qty > Decimal::ZERO {
                total_qty += qty;
                total_notional += qty * px;
                if let Some(tts) = extract_venue_order_updated_at_ms(row) {
                    max_trade_ts = Some(max_trade_ts.map_or(tts, |prev| prev.max(tts)));
                }
                if let Some(tid) = extract_hotcoin_row_trade_id(row) {
                    if !trade_ids.contains(&tid) {
                        trade_ids.push(tid);
                    }
                }
                if matched_oid.is_none() {
                    matched_oid = row
                        .get("orderId")
                        .or_else(|| row.get("entrustId"))
                        .and_then(|v| {
                            v.as_str()
                                .map(|s| s.trim().to_string())
                                .filter(|s| !s.is_empty())
                                .or_else(|| v.as_i64().map(|n| n.to_string()))
                        });
                }
                if let Some(fv) = row.get("fees").or_else(|| row.get("fee")) {
                    saw_fee = true;
                    let f = parse_json_decimal(Some(fv)).abs();
                    total_fee += f;
                    if let Some(ccy) = resolve_fee_asset_or_default(
                        row.get("feeCurrency")
                            .or_else(|| row.get("feeAsset"))
                            .and_then(Value::as_str),
                        ExchangeId::Hotcoin,
                        InstrumentType::Spot,
                        req.side,
                        &req.symbol,
                    ) {
                        if let Some(ref ex) = common_fee_asset {
                            if ex != &ccy {
                                mixed_fee_asset = true;
                            }
                        } else {
                            common_fee_asset = Some(ccy);
                        }
                    } else if f > Decimal::ZERO {
                        mixed_fee_asset = true;
                    }
                }
            }
        }
        if total_qty > Decimal::ZERO {
            let avg_px = if total_notional > Decimal::ZERO {
                (total_notional / total_qty).normalize()
            } else {
                Decimal::ZERO
            };
            let (reported_fee, reported_fee_asset) = match common_fee_asset {
                Some(ccy) if saw_fee && !mixed_fee_asset => (Some(total_fee), Some(ccy)),
                _ => (None, None),
            };
            let mut prog = MakerOrderProgress {
                exchange_order_id: matched_oid.unwrap_or_else(|| clean_cid.to_string()),
                filled_qty: total_qty.normalize(),
                avg_fill_price: avg_px,
                is_terminal: true,
                reported_fee,
                reported_fee_asset,
                trade_ids,
                venue_updated_at_ms: max_trade_ts,
            };
            crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
            return Ok(prog);
        }
    }

    let within_lag = is_within_order_archive_lag_window(sent_at_ms, Utc::now().timestamp_millis());
    Ok(MakerOrderProgress {
        exchange_order_id: clean_cid.to_string(),
        filled_qty: Decimal::ZERO,
        avg_fill_price: Decimal::ZERO,
        is_terminal: !within_lag,
        reported_fee: None,
        reported_fee_asset: None,
        trade_ids: Vec::new(),
        venue_updated_at_ms: None,
    })
}

/// 凭 `clientOrderId` / `clientOid` 反查 Hotcoin 超时未知状态订单（启用 `10s` 归档延迟保护窗，任何接口错误一律抛错保持 `Ambiguous`）。
pub async fn reconcile_hotcoin_by_client_id_with_catalog_at(
    catalog: Option<&InstrumentCatalog>,
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
    sent_at_ms: i64,
) -> Result<MakerOrderProgress> {
    let creds = vault.get();
    let api_key = creds
        .hotcoin_key
        .as_deref()
        .context("missing HOTCOIN_API_KEY")?;
    let secret = creds
        .hotcoin_secret
        .as_deref()
        .context("missing HOTCOIN_API_SECRET")?;
    let clean_cid = req.client_order_id.replace('-', "");

    if req.instrument == InstrumentType::Spot {
        let base_url = cfg.spot_rest_url.trim_end_matches('/');
        return reconcile_hotcoin_spot_by_client_id(
            (client, vault),
            base_url,
            (api_key, secret),
            req,
            &clean_cid,
            sent_at_ms,
        )
        .await;
    }

    let base_url = cfg.perp_rest_url.trim_end_matches('/');
    let host = extract_host_from_base_url(base_url, "api-ct.hotcoin.fit");
    let code = to_exchange_symbol(ExchangeId::Hotcoin, &req.symbol, InstrumentType::Perp);
    let mult =
        resolve_contract_multiplier(catalog, ExchangeId::Hotcoin, &req.symbol, InstrumentType::Perp);

    // 1. 先查活跃挂单列表 `/orders`
    let active_path = format!("/api/v1/perpetual/products/{}/orders", code);
    let active_resp = query_signed_hotcoin_perp_get(
        client,
        (base_url, &host, &active_path),
        (api_key, secret, vault),
    )
    .await?;
    if !is_hotcoin_perp_code_ok(&active_resp) {
        anyhow::bail!("Hotcoin Perp active orders reconcile failed: {}", active_resp);
    }
    if let Some(arr) = active_resp
        .get("data")
        .and_then(|d| d.get("list").or(Some(d)))
        .and_then(Value::as_array)
    {
        if let Some(found) = arr
            .iter()
            .find(|o| hotcoin_row_matches_client_id(o, &clean_cid, &req.client_order_id))
        {
            let mut prog = parse_hotcoin_perp_order_obj(found, req, &clean_cid, mult);
            if prog.filled_qty > Decimal::ZERO
                && (prog.trade_ids.is_empty() || prog.avg_fill_price <= Decimal::ZERO)
            {
                enrich_hotcoin_perp_progress_trade_ids(
                    (client, vault),
                    base_url,
                    &host,
                    (api_key, secret),
                    (&code, mult, req),
                    &mut prog,
                )
                .await;
            }
            crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
            return Ok(prog);
        }
    }

    // 2. 活跃挂单未命中绝不等于零成交（IOC/吃单成交即移出活跃列表）！继续查询单笔详情与历史终态订单接口
    let detail_path = format!(
        "/api/v1/perpetual/products/{}/order/client/{}",
        code, clean_cid
    );
    if let Ok(detail_resp) = query_signed_hotcoin_perp_get(
        client,
        (base_url, &host, &detail_path),
        (api_key, secret, vault),
    )
    .await
    {
        if is_hotcoin_perp_code_ok(&detail_resp) {
            if let Some(d) = detail_resp.get("data").filter(|d| {
                d.is_object()
                    && (d.get("orderId").is_some()
                        || d.get("id").is_some()
                        || d.get("filledAmount").is_some()
                        || d.get("dealAmount").is_some())
            }) {
                let mut prog = parse_hotcoin_perp_order_obj(d, req, &clean_cid, mult);
                if prog.filled_qty > Decimal::ZERO
                    && (prog.trade_ids.is_empty() || prog.avg_fill_price <= Decimal::ZERO)
                {
                    enrich_hotcoin_perp_progress_trade_ids(
                        (client, vault),
                        base_url,
                        &host,
                        (api_key, secret),
                        (&code, mult, req),
                        &mut prog,
                    )
                    .await;
                }
                crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
                return Ok(prog);
            }
        }
    }

    let hist_path = format!("/api/v1/perpetual/products/{}/history-orders", code);
    let hist_resp = query_signed_hotcoin_perp_get(
        client,
        (base_url, &host, &hist_path),
        (api_key, secret, vault),
    )
    .await?;
    if !is_hotcoin_perp_code_ok(&hist_resp) {
        anyhow::bail!(
            "Hotcoin Perp historical order reconcile failed for {}: {}",
            clean_cid,
            hist_resp
        );
    }
    let Some(hist_arr) = hist_resp
        .get("data")
        .and_then(|d| d.get("list").or(Some(d)))
        .and_then(Value::as_array)
    else {
        anyhow::bail!(
            "Hotcoin Perp historical order reconcile missing list for {}: {}",
            clean_cid,
            hist_resp
        );
    };
    if let Some(found) = hist_arr
        .iter()
        .find(|o| hotcoin_row_matches_client_id(o, &clean_cid, &req.client_order_id))
    {
        let mut prog = parse_hotcoin_perp_order_obj(found, req, &clean_cid, mult);
        if prog.filled_qty > Decimal::ZERO
            && (prog.trade_ids.is_empty() || prog.avg_fill_price <= Decimal::ZERO)
        {
            enrich_hotcoin_perp_progress_trade_ids(
                (client, vault),
                base_url,
                &host,
                (api_key, secret),
                (&code, mult, req),
                &mut prog,
            )
            .await;
        }
        crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
        return Ok(prog);
    }

    let within_lag = is_within_order_archive_lag_window(sent_at_ms, Utc::now().timestamp_millis());
    Ok(MakerOrderProgress {
        exchange_order_id: clean_cid,
        filled_qty: Decimal::ZERO,
        avg_fill_price: Decimal::ZERO,
        is_terminal: !within_lag,
        reported_fee: None,
        reported_fee_asset: None,
        trade_ids: Vec::new(),
        venue_updated_at_ms: None,
    })
}

async fn query_signed_hotcoin_perp_get(
    client: &Client,
    endpoint: (&str, &str, &str),
    auth: (&str, &str, &CredentialVault),
) -> Result<Value> {
    let (base_url, host, path) = endpoint;
    let (api_key, secret, vault) = auth;
    let mut qp = BTreeMap::new();
    qp.insert("AccessKeyId".to_string(), api_key.to_string());
    qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    qp.insert("SignatureVersion".to_string(), "2".to_string());
    qp.insert(
        "Timestamp".to_string(),
        hotcoin_iso_timestamp(vault, InstrumentType::Perp),
    );
    let (qq, qs) = sign_hotcoin_v2("GET", host, path, &qp, secret);
    let resp: Value = client
        .get(format!(
            "{}{}?{}&Signature={}",
            base_url,
            path,
            qq,
            hotcoin_percent_encode(&qs)
        ))
        .send()
        .await?
        .json()
        .await?;
    Ok(resp)
}

fn parse_hotcoin_perp_order_obj(
    found: &Value,
    req: &OrderRequest,
    clean_cid: &str,
    mult: Decimal,
) -> MakerOrderProgress {
    let ord_id = found
        .get("orderId")
        .or_else(|| found.get("id"))
        .and_then(|v| {
            v.as_str()
                .map(String::from)
                .or_else(|| v.as_i64().map(|n| n.to_string()))
        })
        .unwrap_or_else(|| clean_cid.to_string());
    let st = parse_hotcoin_order_status(found, InstrumentType::Perp);
    let exec_c = crate::execution::venues::extract_order_filled_qty_with_remaining_fallback(
        found,
        &[
            "filledAmount",
            "dealAmount",
            "executedQty",
            "executeQty",
            "filled_qty",
            "cumExecQty",
        ],
        &["count", "amount", "tradeAmount", "origQty"],
        &["leftCount", "remainAmount", "leavesQty"],
        st.is_explicit_filled,
        st.is_non_fill_terminal_or_canceling,
    );
    let filled_qty = (exec_c * mult).normalize();
    let is_terminal = st.is_terminal;
    let avg_px = first_positive_json_decimal(found, &["filledPrice", "avgPrice", "dealPrice"]);
    let fee_val = found.get("fee").or_else(|| found.get("fees"));
    let reported_fee = fee_val
        .map(|v| parse_json_decimal(Some(v)).abs())
        .filter(|f| *f > Decimal::ZERO || (filled_qty > Decimal::ZERO && fee_val.is_some()));
    let reported_fee_asset = reported_fee.and_then(|_| {
        resolve_fee_asset_or_default(
            found
                .get("feeCurrency")
                .or_else(|| found.get("feeAsset"))
                .and_then(Value::as_str),
            ExchangeId::Hotcoin,
            InstrumentType::Perp,
            req.side,
            &req.symbol,
        )
    });
    MakerOrderProgress {
        exchange_order_id: ord_id,
        filled_qty,
        avg_fill_price: if avg_px > Decimal::ZERO {
            avg_px
        } else if is_terminal && filled_qty > Decimal::ZERO && req.order_type == OrderType::PostOnly
        {
            req.limit_price.unwrap_or(Decimal::ZERO)
        } else {
            Decimal::ZERO
        },
        is_terminal,
        reported_fee,
        reported_fee_asset,
        trade_ids: extract_hotcoin_embedded_trade_ids(found),
        venue_updated_at_ms: extract_venue_order_updated_at_ms(found),
    }
}

fn hotcoin_row_matches_order_id(row: &Value, order_id: &str) -> bool {
    let target = order_id.trim();
    if target.is_empty() {
        return false;
    }
    for key in ["orderId", "entrustId", "order_id"] {
        let Some(v) = row.get(key) else {
            continue;
        };
        if let Some(s) = v.as_str() {
            if s.trim() == target {
                return true;
            }
        } else if let Some(n) = v
            .as_i64()
            .map(|x| x.to_string())
            .or_else(|| v.as_u64().map(|x| x.to_string()))
        {
            if n == target {
                return true;
            }
        }
    }
    false
}

/// 当 Hotcoin 现货查单确认有成交但未内嵌逐笔 `matchResults` 时，查询 `/v1/order/matchresults` 按委托号过滤补齐 `trade_ids` 预认领。
async fn enrich_hotcoin_spot_progress_trade_ids(
    net: (&Client, &CredentialVault),
    base_url: &str,
    host: &str,
    auth: (&str, &str),
    req: &OrderRequest,
    prog: &mut MakerOrderProgress,
) {
    let (client, vault) = net;
    let (api_key, secret) = auth;
    let symbol = to_exchange_symbol(ExchangeId::Hotcoin, &req.symbol, InstrumentType::Spot);
    let clean_cid = req.client_order_id.replace('-', "");
    let Ok(match_resp) = query_signed_hotcoin_spot_get(
        client,
        (base_url, host, "/v1/order/matchresults"),
        (api_key, secret, vault),
        &[("symbol", symbol), ("count", "100".to_string())],
    )
    .await
    else {
        return;
    };
    if !is_hotcoin_spot_code_ok(&match_resp) {
        return;
    }
    let Some(arr) = match_resp
        .get("data")
        .and_then(|d| {
            d.get("matchResults")
                .or_else(|| d.get("trades"))
                .or_else(|| d.get("list"))
                .or(Some(d))
        })
        .and_then(Value::as_array)
    else {
        return;
    };
    let mut total_qty = Decimal::ZERO;
    let mut total_notional = Decimal::ZERO;
    for row in arr {
        let oid_ok = hotcoin_row_matches_order_id(row, &prog.exchange_order_id);
        let cid_ok = !clean_cid.is_empty()
            && hotcoin_row_matches_client_id(row, &clean_cid, &req.client_order_id);
        if !oid_ok && !cid_ok {
            continue;
        }
        let qty = first_positive_json_decimal(
            row,
            &["filledAmount", "dealAmount", "count", "amount"],
        );
        let px = first_positive_json_decimal(row, &["filledPrice", "dealPrice", "price"]);
        if qty > Decimal::ZERO && px > Decimal::ZERO {
            total_qty += qty;
            total_notional += qty * px;
        }
        if let Some(tid) = extract_hotcoin_row_trade_id(row) {
            if !prog.trade_ids.contains(&tid) {
                prog.trade_ids.push(tid);
            }
        }
    }
    if prog.avg_fill_price <= Decimal::ZERO
        && total_qty > Decimal::ZERO
        && total_notional > Decimal::ZERO
    {
        prog.avg_fill_price = (total_notional / total_qty).normalize();
    }
}

/// 当 Hotcoin 永续合约查单确认有成交但未内嵌逐笔 `fills` 时，查询 `/api/v1/perpetual/products/{code}/fills` 按委托号过滤补齐 `trade_ids` 预认领。
async fn enrich_hotcoin_perp_progress_trade_ids(
    net: (&Client, &CredentialVault),
    base_url: &str,
    host: &str,
    auth: (&str, &str),
    market: (&str, Decimal, &OrderRequest),
    prog: &mut MakerOrderProgress,
) {
    let (client, vault) = net;
    let (api_key, secret) = auth;
    let (code, mult, req) = market;
    let clean_cid = req.client_order_id.replace('-', "");
    let fills_path = format!("/api/v1/perpetual/products/{}/fills", code);
    let Ok(resp) = query_signed_hotcoin_perp_get(
        client,
        (base_url, host, &fills_path),
        (api_key, secret, vault),
    )
    .await
    else {
        return;
    };
    if !is_hotcoin_perp_code_ok(&resp) {
        return;
    }
    let Some(arr) = resp
        .get("data")
        .and_then(|d| {
            d.get("list")
                .or_else(|| d.get("fills"))
                .or_else(|| d.get("trades"))
                .or(Some(d))
        })
        .and_then(Value::as_array)
    else {
        return;
    };
    let mut total_qty = Decimal::ZERO;
    let mut total_notional = Decimal::ZERO;
    for row in arr {
        let oid_ok = hotcoin_row_matches_order_id(row, &prog.exchange_order_id);
        let cid_ok = !clean_cid.is_empty()
            && hotcoin_row_matches_client_id(row, &clean_cid, &req.client_order_id);
        if !oid_ok && !cid_ok {
            continue;
        }
        let qty = (first_positive_json_decimal(
            row,
            &["filledAmount", "dealAmount", "count", "amount"],
        ) * mult)
            .normalize();
        let px = first_positive_json_decimal(row, &["filledPrice", "dealPrice", "price"]);
        if qty > Decimal::ZERO && px > Decimal::ZERO {
            total_qty += qty;
            total_notional += qty * px;
        }
        if let Some(tid) = extract_hotcoin_row_trade_id(row) {
            if !prog.trade_ids.contains(&tid) {
                prog.trade_ids.push(tid);
            }
        }
    }
    if prog.avg_fill_price <= Decimal::ZERO
        && total_qty > Decimal::ZERO
        && total_notional > Decimal::ZERO
    {
        prog.avg_fill_price = (total_notional / total_qty).normalize();
    }
}

/// 解析 Hotcoin `/v1/balance` 返回的现货钱包币种总余额。
pub fn parse_hotcoin_balances(resp: &Value) -> Result<HashMap<String, Decimal>> {
    let code_ok = resp
        .get("code")
        .is_some_and(|c| c.as_i64() == Some(200) || c.as_str() == Some("200"));
    if !code_ok {
        anyhow::bail!("Hotcoin balance query rejected: {}", resp);
    }
    let mut out = HashMap::new();
    let Some(items) = resp
        .get("data")
        .and_then(|d| d.get("wallet"))
        .and_then(Value::as_array)
    else {
        return Ok(out);
    };
    for item in items {
        let Some(coin) = item
            .get("shortName")
            .or_else(|| item.get("symbol"))
            .or_else(|| item.get("coin"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        let direct_total = parse_json_decimal(item.get("total"));
        let total = if direct_total > Decimal::ZERO {
            direct_total
        } else {
            parse_json_decimal(item.get("free")) + parse_json_decimal(item.get("frozen"))
        };
        accumulate_positive_balance(&mut out, coin, total);
    }
    Ok(out)
}

fn extract_hotcoin_perp_item_cash_and_equity(item: &Value) -> Option<(Decimal, Decimal)> {
    let direct_cash = crate::execution::venues::first_present_json_decimal(
        item,
        &["accountBalance", "walletBalance", "total", "balance"],
    );
    let avail_opt = crate::execution::venues::first_present_json_decimal(
        item,
        &["available", "availableBalance", "free"],
    );
    let frozen_opt = crate::execution::venues::first_present_json_decimal(
        item,
        &[
            "frozen",
            "hold",
            "positionMargin",
            "holdMargin",
            "orderMargin",
        ],
    );
    let cash = if let Some(dc) = direct_cash {
        dc
    } else if avail_opt.is_some() || frozen_opt.is_some() {
        let frozen_sum = parse_json_decimal(item.get("frozen"))
            + parse_json_decimal(item.get("hold"))
            + parse_json_decimal(item.get("positionMargin"))
            + parse_json_decimal(item.get("holdMargin"))
            + parse_json_decimal(item.get("orderMargin"));
        avail_opt.unwrap_or(Decimal::ZERO) + frozen_sum.max(frozen_opt.unwrap_or(Decimal::ZERO))
    } else {
        return None;
    };
    let upnl = crate::execution::venues::first_present_json_decimal(
        item,
        &["unrealizedPnl", "unrealisedPnl", "crossUnPnl", "profit"],
    )
    .unwrap_or(Decimal::ZERO);
    let equity = crate::execution::venues::first_present_json_decimal(
        item,
        &["marginBalance", "equity", "totalMarginBalance"],
    )
    .unwrap_or(cash + upnl);
    Some((cash, equity))
}

/// 解析 Hotcoin `/api/v1/perpetual/account` 独立永续合约钱包的已实现美元现金余额（剔除 `uPnL`）与含浮盈总权益。
pub fn parse_hotcoin_perp_cash_and_equity_usd(resp: &Value) -> Result<(Decimal, Decimal)> {
    if let Some(code_val) = resp.get("code") {
        let ok = matches!(code_val.as_i64(), Some(0 | 200))
            || matches!(code_val.as_str(), Some("0" | "200"));
        if !ok {
            anyhow::bail!("Hotcoin perpetual account query rejected: {}", resp);
        }
    }
    let Some(data) = resp.get("data") else {
        anyhow::bail!("Hotcoin perpetual account response missing data: {}", resp);
    };
    let arr_opt = data
        .as_array()
        .or_else(|| data.get("assets").and_then(Value::as_array))
        .or_else(|| data.get("wallet").and_then(Value::as_array))
        .or_else(|| data.get("list").and_then(Value::as_array));
    if let Some(items) = arr_opt {
        let mut cash_sum = Decimal::ZERO;
        let mut eq_sum = Decimal::ZERO;
        for item in items {
            let coin = item
                .get("currency")
                .or_else(|| item.get("coin"))
                .or_else(|| item.get("symbol"))
                .or_else(|| item.get("shortName"))
                .or_else(|| item.get("asset"))
                .and_then(Value::as_str)
                .unwrap_or("USDT")
                .trim()
                .to_ascii_uppercase();
            if !matches!(coin.as_str(), "USDT" | "USDC" | "USD") {
                continue;
            }
            if let Some((c, e)) = extract_hotcoin_perp_item_cash_and_equity(item) {
                cash_sum += c;
                eq_sum += e;
            }
        }
        return Ok((cash_sum, eq_sum));
    }
    if data.is_object() {
        if let Some((cash, eq)) = extract_hotcoin_perp_item_cash_and_equity(data) {
            return Ok((cash, eq));
        }
        if data.as_object().is_some_and(|m| m.is_empty()) {
            return Ok((Decimal::ZERO, Decimal::ZERO));
        }
    }
    anyhow::bail!(
        "Hotcoin perpetual account response missing recognized balance fields: {}",
        resp
    )
}
