//! Hotcoin Global SignatureVersion 2 协议适配器：负责 RFC3986 百分号编码、HMAC-Base64 签名、现货/永续发单、订单生命周期查撤与余额解析。

use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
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
    is_cex_http200_code_ambiguous, parse_json_decimal, quantize_base_order_with_catalog,
    quantize_perp_limit_price, send_order_http, TAKER_SETTLEMENT_POLL_DELAYS_MS, VenueOrderFill,
    VenueOrderResult, VenuePlaceError,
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
        cp.insert("id".to_string(), order_id.to_string());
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
    let mut qp = BTreeMap::new();
    qp.insert("AccessKeyId".to_string(), api_key.to_string());
    qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    qp.insert("SignatureVersion".to_string(), "2".to_string());
    qp.insert(
        "Timestamp".to_string(),
        hotcoin_iso_timestamp(vault, InstrumentType::Spot),
    );
    qp.insert("id".to_string(), order_id.to_string());
    let (qq, qs) = sign_hotcoin_v2("GET", &host, "/v1/order/detailById", &qp, secret);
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
    let d = &resp["data"];
    let filled = parse_json_decimal(d.get("filledAmount"));
    let avg_px = d["filledPrice"]
        .as_str()
        .and_then(|s| Decimal::from_str(s).ok())
        .filter(|p| *p > Decimal::ZERO)
        .or_else(|| (filled > Decimal::ZERO).then_some(req.limit_price).flatten())
        .unwrap_or(Decimal::ZERO);
    let st = d["status"].as_i64().unwrap_or(0);
    let raw_fee = d
        .get("fees")
        .or_else(|| d.get("fee"))
        .map(|v| parse_json_decimal(Some(v)).abs())
        .filter(|f| *f > Decimal::ZERO || (filled > Decimal::ZERO && d.get("fees").or_else(|| d.get("fee")).is_some()));
    let fee_asset = raw_fee.map(|_| {
        if let Some(asset) = d
            .get("feeCurrency")
            .or_else(|| d.get("feeAsset"))
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty())
        {
            return asset;
        }
        crate::types::split_symbol(&req.symbol)
            .map(|(b, q)| if req.side == Side::Buy { b } else { q }.to_ascii_uppercase())
            .unwrap_or_else(|| "USDT".to_string())
    });
    Ok(MakerOrderProgress {
        exchange_order_id: order_id.to_string(),
        filled_qty: filled,
        avg_fill_price: avg_px,
        is_terminal: matches!(st, 3 | 5 | 6),
        reported_fee: raw_fee,
        reported_fee_asset: fee_asset,
    })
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
    let exec_contracts =
        parse_json_decimal(d.get("filledAmount").or_else(|| d.get("dealAmount")));
    let filled_qty = (exec_contracts * mult).normalize();
    let avg_px = d
        .get("avgPrice")
        .or_else(|| d.get("price"))
        .and_then(Value::as_str)
        .and_then(|s| Decimal::from_str(s).ok())
        .filter(|p| *p > Decimal::ZERO)
        .or_else(|| (filled_qty > Decimal::ZERO).then_some(req.limit_price).flatten())
        .unwrap_or(Decimal::ZERO);
    let st = d.get("status").and_then(Value::as_i64).unwrap_or(0);
    let raw_fee = d
        .get("fee")
        .or_else(|| d.get("fees"))
        .map(|v| parse_json_decimal(Some(v)).abs())
        .filter(|f| *f > Decimal::ZERO || (filled_qty > Decimal::ZERO && d.get("fee").or_else(|| d.get("fees")).is_some()));
    let fee_asset = raw_fee.map(|_| "USDT".to_string());
    Ok(MakerOrderProgress {
        exchange_order_id: order_id.to_string(),
        filled_qty,
        avg_fill_price: avg_px,
        is_terminal: matches!(st, 2 | -1 | 4),
        reported_fee: raw_fee,
        reported_fee_asset: fee_asset,
    })
}

/// 凭 `clientOrderId` / `clientOid` 反查 Hotcoin 超时未知状态订单。
pub async fn reconcile_hotcoin_by_client_id(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
) -> Result<MakerOrderProgress> {
    reconcile_hotcoin_by_client_id_with_catalog(None, client, vault, cfg, req).await
}

/// 凭 `clientOrderId` / `clientOid` 反查 Hotcoin 超时未知状态订单（非 200 网关错误一律抛错返回 `Ambiguous`，绝不误判为零敞口）。
pub async fn reconcile_hotcoin_by_client_id_with_catalog(
    catalog: Option<&InstrumentCatalog>,
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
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
        let host = extract_host_from_base_url(base_url, "api.hotcoinfin.com");
        let symbol = to_exchange_symbol(ExchangeId::Hotcoin, &req.symbol, InstrumentType::Spot);
        let mut qp = BTreeMap::new();
        qp.insert("AccessKeyId".to_string(), api_key.to_string());
        qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        qp.insert("SignatureVersion".to_string(), "2".to_string());
        qp.insert(
            "Timestamp".to_string(),
            hotcoin_iso_timestamp(vault, InstrumentType::Spot),
        );
        qp.insert("symbol".to_string(), symbol);
        qp.insert("clientOrderId".to_string(), clean_cid.clone());
        let (qq, qs) = sign_hotcoin_v2("GET", &host, "/v1/order/detailById", &qp, secret);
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
        if is_hotcoin_spot_code_ok(&resp) {
            if resp["data"].is_object() {
                let d = &resp["data"];
                let ord_id = extract_hotcoin_order_id(&resp, "id", "orderId", &clean_cid);
                let filled = parse_json_decimal(d.get("filledAmount"));
                let avg_px = parse_json_decimal(d.get("filledPrice"));
                let st = d["status"].as_i64().unwrap_or(0);
                return Ok(MakerOrderProgress {
                    exchange_order_id: ord_id,
                    filled_qty: filled,
                    avg_fill_price: if avg_px > Decimal::ZERO {
                        avg_px
                    } else if filled > Decimal::ZERO {
                        req.limit_price.unwrap_or(Decimal::ZERO)
                    } else {
                        Decimal::ZERO
                    },
                    is_terminal: matches!(st, 3 | 5 | 6),
                    reported_fee: d
                        .get("fees")
                        .or_else(|| d.get("fee"))
                        .map(|v| parse_json_decimal(Some(v)).abs())
                        .filter(|f| *f > Decimal::ZERO),
                    reported_fee_asset: d
                        .get("feeCurrency")
                        .or_else(|| d.get("feeAsset"))
                        .and_then(Value::as_str)
                        .map(|s| s.trim().to_ascii_uppercase())
                        .filter(|s| !s.is_empty()),
                });
            }
            return Ok(MakerOrderProgress {
                exchange_order_id: clean_cid,
                filled_qty: Decimal::ZERO,
                avg_fill_price: Decimal::ZERO,
                is_terminal: true,
                reported_fee: None,
                reported_fee_asset: None,
            });
        }
        let msg_lower = resp["msg"]
            .as_str()
            .unwrap_or("")
            .to_ascii_lowercase();
        if msg_lower.contains("not exist") || msg_lower.contains("not found") {
            return Ok(MakerOrderProgress {
                exchange_order_id: clean_cid,
                filled_qty: Decimal::ZERO,
                avg_fill_price: Decimal::ZERO,
                is_terminal: true,
                reported_fee: None,
                reported_fee_asset: None,
            });
        }
        anyhow::bail!("Hotcoin Spot reconcile query failed: {}", resp);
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
        if let Some(found) = arr.iter().find(|o| {
            o.get("clientOid")
                .and_then(Value::as_str)
                .is_some_and(|cid| cid == clean_cid)
        }) {
            return Ok(parse_hotcoin_perp_order_obj(found, req, &clean_cid, mult));
        }
    }

    // 2. 活跃挂单未命中绝不等于零成交（IOC/吃单成交即移出活跃列表）！必须继续查询单笔详情与历史终态订单接口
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
                return Ok(parse_hotcoin_perp_order_obj(d, req, &clean_cid, mult));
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
    if let Some(found) = hist_arr.iter().find(|o| {
        o.get("clientOid")
            .and_then(Value::as_str)
            .is_some_and(|cid| cid == clean_cid)
    }) {
        return Ok(parse_hotcoin_perp_order_obj(found, req, &clean_cid, mult));
    }

    Ok(MakerOrderProgress {
        exchange_order_id: clean_cid,
        filled_qty: Decimal::ZERO,
        avg_fill_price: Decimal::ZERO,
        is_terminal: true,
        reported_fee: None,
        reported_fee_asset: None,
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
    let exec_c = parse_json_decimal(
        found
            .get("filledAmount")
            .or_else(|| found.get("dealAmount")),
    );
    let filled_qty = (exec_c * mult).normalize();
    let avg_px = parse_json_decimal(found.get("avgPrice").or_else(|| found.get("price")));
    let st = found.get("status").and_then(Value::as_i64).unwrap_or(0);
    MakerOrderProgress {
        exchange_order_id: ord_id,
        filled_qty,
        avg_fill_price: if avg_px > Decimal::ZERO {
            avg_px
        } else if filled_qty > Decimal::ZERO {
            req.limit_price.unwrap_or(Decimal::ZERO)
        } else {
            Decimal::ZERO
        },
        is_terminal: matches!(st, 2 | -1 | 4),
        reported_fee: found
            .get("fee")
            .or_else(|| found.get("fees"))
            .map(|v| parse_json_decimal(Some(v)).abs())
            .filter(|f| *f > Decimal::ZERO),
        reported_fee_asset: found
            .get("fee")
            .or_else(|| found.get("fees"))
            .map(|_| "USDT".to_string()),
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
