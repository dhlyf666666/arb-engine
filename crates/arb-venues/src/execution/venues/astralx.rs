//! AstralX OpenAPI V10 协议适配器：负责 ASCII 字典序参数 HMAC-SHA256 签名、合约乘数换算、实盘发单、按 `orderId`/`clientOrderId` 对账与余额解析。

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use hmac::{Hmac, Mac};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
use sha2::Sha256;

use crate::catalog::{
    default_astralx_perp_contract_multiplier, resolve_contract_multiplier, InstrumentCatalog,
};
use crate::config::ExchangeEndpointConfig;
use crate::execution::venues::vault::CredentialVault;
use crate::execution::venues::{
    accumulate_positive_balance, base_qty_to_contracts, extract_venue_order_updated_at_ms,
    first_positive_json_decimal, is_cex_http200_code_ambiguous,
    is_within_order_archive_lag_window, parse_json_decimal, quantize_base_order_with_catalog,
    quantize_perp_limit_price, resolve_fee_asset_or_default, send_order_http,
    TAKER_SETTLEMENT_POLL_DELAYS_MS, VenueOrderFill, VenueOrderResult, VenuePlaceError,
};
use crate::types::{
    to_exchange_symbol, ExchangeId, InstrumentType, MakerOrderProgress, OrderRequest, OrderType,
    Side,
};

type HmacSha256 = Hmac<Sha256>;

/// 计算 AstralX OpenAPI V10 按键名 ASCII 字典序拼接的查询串与 HMAC-SHA256 十六进制签名。
pub fn sign_astralx_query(params: &BTreeMap<String, String>, secret: &str) -> (String, String) {
    let query = params
        .iter()
        .filter(|(k, v)| k.as_str() != "signature" && !v.trim().is_empty())
        .map(|(k, v)| format!("{}={}", k, v))
        .collect::<Vec<_>>()
        .join("&");
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key size");
    mac.update(query.as_bytes());
    let sig = hex::encode(mac.finalize().into_bytes());
    (query, sig)
}

/// 计算 AstralX 私有 WebSocket 握手签名。
pub fn sign_astralx_user_ws_handshake(
    secret: &str,
    timestamp_ms: i64,
    nonce: &str,
    api_key: &str,
    path: &str,
) -> String {
    let payload = format!("{}\n{}\n{}\n{}", timestamp_ms, nonce, api_key, path);
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key size");
    mac.update(payload.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// 返回 AstralX 永续合约单张面值乘数（与 `catalog` / `market` 全局单一事实源严格同源）。
pub fn astralx_perp_contract_multiplier(symbol: &str) -> Decimal {
    default_astralx_perp_contract_multiplier(symbol)
}

/// 向 AstralX OpenAPI 发送现货或永续合约实盘委托（默认无目录句柄入口）。
pub async fn place_astralx_order(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
) -> VenueOrderResult {
    place_astralx_order_with_catalog(None, client, vault, cfg, req).await
}

/// 向 AstralX OpenAPI 发送现货或永续合约实盘委托（支持挂载 `InstrumentCatalog` 权威规格）。
pub async fn place_astralx_order_with_catalog(
    catalog: Option<&InstrumentCatalog>,
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
) -> VenueOrderResult {
    match req.instrument {
        InstrumentType::Spot => {
            place_astralx_spot_order(catalog, client, vault, cfg, req).await
        }
        InstrumentType::Perp => {
            place_astralx_perp_order(catalog, client, vault, cfg, req).await
        }
    }
}

async fn place_astralx_spot_order(
    catalog: Option<&InstrumentCatalog>,
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    raw_req: &OrderRequest,
) -> VenueOrderResult {
    let req = quantize_base_order_with_catalog(catalog, raw_req, "AstralX Spot")?;
    let creds = vault.get();
    let api_key = creds
        .astralx_key
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing ASTRALX_API_KEY")))?;
    let secret = creds
        .astralx_secret
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(api_key);

    let symbol = to_exchange_symbol(ExchangeId::Astralx, &req.symbol, InstrumentType::Spot);
    let ts = Utc::now().timestamp_millis() + vault.active_clock_offset_ms(ExchangeId::Astralx);
    let clean_cid = req.client_order_id.replace('-', "");

    let mut params = BTreeMap::new();
    params.insert("symbol".to_string(), symbol);
    params.insert("side".to_string(), req.side.as_upper().to_string());
    params.insert("quantity".to_string(), req.quantity.normalize().to_string());
    params.insert("newClientOrderId".to_string(), clean_cid);
    params.insert("recvWindow".to_string(), "5000".to_string());
    params.insert("timestamp".to_string(), ts.to_string());

    match (
        req.order_type,
        req.limit_price.filter(|p| *p > Decimal::ZERO),
    ) {
        (OrderType::PostOnly, Some(px)) => {
            params.insert("type".to_string(), "LIMIT".to_string());
            params.insert("price".to_string(), px.normalize().to_string());
            params.insert("timeInForce".to_string(), "GTX".to_string());
        }
        (OrderType::IocLimit, Some(px)) => {
            params.insert("type".to_string(), "LIMIT".to_string());
            params.insert("price".to_string(), px.normalize().to_string());
            params.insert("timeInForce".to_string(), "IOC".to_string());
        }
        _ => {
            params.insert("type".to_string(), "MARKET".to_string());
        }
    }

    let (query, sig) = sign_astralx_query(&params, secret);
    let url = format!(
        "{}/openapi/spot/order/create?{}&signature={}",
        cfg.spot_rest_url.trim_end_matches('/'),
        query,
        sig
    );
    let resp = send_order_http(
        "AstralX Spot",
        client
            .post(&url)
            .header("APIKEY-HEADER", api_key)
            .header("Content-Type", "application/x-www-form-urlencoded"),
    )
    .await?;

    if is_cex_http200_code_ambiguous(&resp) {
        return Err(VenuePlaceError::ambiguous(anyhow!(
            "AstralX Spot HTTP-200 gateway timeout/missing code: {}",
            resp
        )));
    }
    if let Some(code_val) = resp.get("code") {
        let ok = code_val.as_i64() == Some(0) || code_val.as_str() == Some("0");
        if !ok {
            return Err(VenuePlaceError::rejected(anyhow!(
                "AstralX Spot order rejected: {}",
                resp
            )));
        }
    }
    let payload = resp.get("data").filter(|d| d.is_object()).unwrap_or(&resp);
    let ord_id = payload
        .get("orderId")
        .and_then(|v| {
            v.as_str()
                .map(String::from)
                .or_else(|| v.as_i64().map(|n| n.to_string()))
        })
        .ok_or_else(|| {
            VenuePlaceError::rejected(anyhow!("AstralX Spot order missing orderId: {}", resp))
        })?;

    if req.order_type == OrderType::PostOnly {
        return Ok(VenueOrderFill::new(
            ord_id,
            Decimal::ZERO,
            req.limit_price.unwrap_or(Decimal::ZERO),
        ));
    }
    let parsed_exec =
        crate::execution::venues::first_non_negative_json_decimal(payload, &["executedQty", "executeQty"]);
    let st = payload["status"].as_str().unwrap_or_default().to_uppercase();
    let sync_terminal = matches!(
        st.as_str(),
        "FILLED"
            | "CANCELED"
            | "CANCELLED"
            | "REJECTED"
            | "EXPIRED"
            | "EXPIRED_IN_MATCH"
            | "PARTIALLY_FILLED_CANCELED"
            | "CLOSED"
    );
    if let Some(exec_qty) = parsed_exec {
        if sync_terminal || (st.is_empty() && exec_qty >= req.quantity) {
            let avg_px =
                first_positive_json_decimal(payload, &["avgPrice", "filledPrice", "dealPrice"]);
            let (reported_fee, reported_fee_asset) = extract_astralx_reported_fee(payload, &req);
            let venue_updated_at_ms = extract_venue_order_updated_at_ms(payload);
            let mut fill = VenueOrderFill {
                exchange_order_id: ord_id.clone(),
                filled_qty: exec_qty,
                avg_fill_price: avg_px,
                reported_fee,
                reported_fee_asset,
                trade_ids: Vec::new(),
                venue_updated_at_ms,
            };
            if fill.filled_qty > Decimal::ZERO {
                let mut tmp_prog = MakerOrderProgress {
                    exchange_order_id: fill.exchange_order_id.clone(),
                    filled_qty: fill.filled_qty,
                    avg_fill_price: fill.avg_fill_price,
                    is_terminal: true,
                    reported_fee: fill.reported_fee,
                    reported_fee_asset: fill.reported_fee_asset.clone(),
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: fill.venue_updated_at_ms,
                };
                enrich_astralx_progress_trade_ids(
                    catalog,
                    client,
                    vault,
                    cfg,
                    &req,
                    &mut tmp_prog,
                )
                .await;
                fill.trade_ids = tmp_prog.trade_ids;
                if fill.avg_fill_price <= Decimal::ZERO && tmp_prog.avg_fill_price > Decimal::ZERO {
                    fill.avg_fill_price = tmp_prog.avg_fill_price;
                }
            }
            if fill.filled_qty <= Decimal::ZERO || fill.avg_fill_price > Decimal::ZERO {
                return Ok(fill);
            }
        }
    }
    await_astralx_taker_settlement(catalog, client, vault, cfg, (&req, &ord_id)).await
}

async fn place_astralx_perp_order(
    catalog: Option<&InstrumentCatalog>,
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
) -> VenueOrderResult {
    let creds = vault.get();
    let api_key = creds
        .astralx_key
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing ASTRALX_API_KEY")))?;
    let secret = creds
        .astralx_secret
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(api_key);

    let (contracts, _, mult) = base_qty_to_contracts(
        catalog,
        ExchangeId::Astralx,
        &req.symbol,
        req.quantity,
        "AstralX Perp",
    )?;
    let reduce = req.reduce_only || req.is_rollback;
    let side = match (req.side, reduce) {
        (Side::Buy, false) => "BUY_OPEN",
        (Side::Sell, false) => "SELL_OPEN",
        (Side::Buy, true) => "BUY_CLOSE",
        (Side::Sell, true) => "SELL_CLOSE",
    };
    let tif = if req.order_type == OrderType::PostOnly {
        "GTX"
    } else {
        "IOC"
    };
    let symbol = to_exchange_symbol(ExchangeId::Astralx, &req.symbol, InstrumentType::Perp);
    let ts = Utc::now().timestamp_millis() + vault.active_clock_offset_ms(ExchangeId::Astralx);
    let clean_cid = req.client_order_id.replace('-', "");

    let mut params = BTreeMap::new();
    params.insert("symbol".to_string(), symbol);
    params.insert("side".to_string(), side.to_string());
    params.insert("orderType".to_string(), "LIMIT".to_string());
    params.insert("quantity".to_string(), contracts.normalize().to_string());
    params.insert("timeInForce".to_string(), tif.to_string());
    params.insert("clientOrderId".to_string(), clean_cid);
    params.insert("isCross".to_string(), "true".to_string());
    params.insert("recvWindow".to_string(), "5000".to_string());
    params.insert("timestamp".to_string(), ts.to_string());

    let aligned_limit_px = quantize_perp_limit_price(
        catalog,
        ExchangeId::Astralx,
        &req.symbol,
        req.side,
        req.order_type,
        req.limit_price,
    );
    if req.order_type != OrderType::Market {
        if let Some(px) = aligned_limit_px.filter(|p| *p > Decimal::ZERO) {
            params.insert("priceType".to_string(), "INPUT".to_string());
            params.insert("price".to_string(), px.normalize().to_string());
        } else {
            params.insert("priceType".to_string(), "MARKET".to_string());
            params.insert("price".to_string(), "0".to_string());
        }
    } else {
        params.insert("priceType".to_string(), "MARKET".to_string());
        params.insert("price".to_string(), "0".to_string());
    }

    let (query, sig) = sign_astralx_query(&params, secret);
    let url = format!(
        "{}/openapi/contract/order?{}&signature={}",
        cfg.perp_rest_url.trim_end_matches('/'),
        query,
        sig
    );
    let resp = send_order_http(
        "AstralX Perp",
        client
            .post(&url)
            .header("APIKEY-HEADER", api_key)
            .header("Content-Type", "application/x-www-form-urlencoded"),
    )
    .await?;

    if is_cex_http200_code_ambiguous(&resp) {
        return Err(VenuePlaceError::ambiguous(anyhow!(
            "AstralX Perp HTTP-200 gateway timeout/missing code: {}",
            resp
        )));
    }
    let code_ok = resp
        .get("code")
        .is_some_and(|c| c.as_i64() == Some(0) || c.as_str() == Some("0"));
    if !code_ok {
        return Err(VenuePlaceError::rejected(anyhow!(
            "AstralX Perp order rejected: {}",
            resp
        )));
    }
    let data = &resp["data"];
    let ord_id = data
        .get("orderId")
        .and_then(|v| {
            v.as_str()
                .map(String::from)
                .or_else(|| v.as_i64().map(|n| n.to_string()))
        })
        .unwrap_or_else(|| "astralx-perp-live".to_string());
    if req.order_type == OrderType::PostOnly {
        return Ok(VenueOrderFill::new(
            ord_id,
            Decimal::ZERO,
            aligned_limit_px.unwrap_or(Decimal::ZERO),
        ));
    }
    let parsed_contracts =
        crate::execution::venues::first_non_negative_json_decimal(data, &["executeQty", "executedQty"]);
    let st = data["status"].as_str().unwrap_or_default().to_uppercase();
    let sync_terminal = matches!(
        st.as_str(),
        "FILLED"
            | "CANCELED"
            | "CANCELLED"
            | "REJECTED"
            | "EXPIRED"
            | "EXPIRED_IN_MATCH"
            | "PARTIALLY_FILLED_CANCELED"
            | "CLOSED"
    );
    if let Some(exec_contracts) = parsed_contracts {
        let filled_base_qty = (exec_contracts * mult).normalize();
        if sync_terminal || (st.is_empty() && exec_contracts >= contracts) {
            let avg_px =
                first_positive_json_decimal(data, &["avgPrice", "filledPrice", "dealPrice"]);
            let (reported_fee, reported_fee_asset) = extract_astralx_reported_fee(data, req);
            let venue_updated_at_ms = extract_venue_order_updated_at_ms(data);
            let mut fill = VenueOrderFill {
                exchange_order_id: ord_id.clone(),
                filled_qty: filled_base_qty,
                avg_fill_price: avg_px,
                reported_fee,
                reported_fee_asset,
                trade_ids: Vec::new(),
                venue_updated_at_ms,
            };
            if fill.filled_qty > Decimal::ZERO {
                let mut tmp_prog = MakerOrderProgress {
                    exchange_order_id: fill.exchange_order_id.clone(),
                    filled_qty: fill.filled_qty,
                    avg_fill_price: fill.avg_fill_price,
                    is_terminal: true,
                    reported_fee: fill.reported_fee,
                    reported_fee_asset: fill.reported_fee_asset.clone(),
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: fill.venue_updated_at_ms,
                };
                enrich_astralx_progress_trade_ids(
                    catalog,
                    client,
                    vault,
                    cfg,
                    req,
                    &mut tmp_prog,
                )
                .await;
                fill.trade_ids = tmp_prog.trade_ids;
                if fill.avg_fill_price <= Decimal::ZERO && tmp_prog.avg_fill_price > Decimal::ZERO {
                    fill.avg_fill_price = tmp_prog.avg_fill_price;
                }
            }
            if fill.filled_qty <= Decimal::ZERO || fill.avg_fill_price > Decimal::ZERO {
                return Ok(fill);
            }
        }
    }
    await_astralx_taker_settlement(catalog, client, vault, cfg, (req, &ord_id)).await
}

async fn await_astralx_taker_settlement(
    catalog: Option<&InstrumentCatalog>,
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    target: (&OrderRequest, &str),
) -> VenueOrderResult {
    let (req, order_id) = target;
    for delay_ms in TAKER_SETTLEMENT_POLL_DELAYS_MS {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        if let Ok(prog) =
            astralx_order_lifecycle_with_catalog(catalog, client, vault, cfg, (req, order_id, false))
                .await
        {
            if prog.is_terminal {
                return Ok(VenueOrderFill::from_progress(prog));
            }
        }
    }
    if let Ok(prog) =
        astralx_order_lifecycle_with_catalog(catalog, client, vault, cfg, (req, order_id, true))
            .await
    {
        if prog.is_terminal {
            return Ok(VenueOrderFill::from_progress(prog));
        }
    }
    Err(VenuePlaceError::ambiguous(anyhow!(
        "AstralX taker order {} settlement unconfirmed after micro-polls",
        order_id
    )))
}

fn extract_astralx_reported_fee(
    payload: &Value,
    req: &OrderRequest,
) -> (Option<Decimal>, Option<String>) {
    let fee_val = payload.get("fee").or_else(|| payload.get("commission"));
    let raw_fee = fee_val
        .map(|v| parse_json_decimal(Some(v)).abs())
        .filter(|f| *f > Decimal::ZERO);
    let fee_asset = raw_fee.and_then(|_| {
        resolve_fee_asset_or_default(
            payload
                .get("feeAsset")
                .or_else(|| payload.get("feeCurrency"))
                .or_else(|| payload.get("commissionAsset"))
                .and_then(Value::as_str),
            ExchangeId::Astralx,
            req.instrument,
            req.side,
            &req.symbol,
        )
    });
    (raw_fee, fee_asset)
}

pub(crate) fn parse_astralx_progress(
    catalog: Option<&InstrumentCatalog>,
    req: &OrderRequest,
    resp: &Value,
    fallback_id: &str,
    allow_not_found_zero: bool,
    within_archive_lag: bool,
) -> Result<MakerOrderProgress> {
    if let Some(code_val) = resp.get("code") {
        let code_i = code_val
            .as_i64()
            .or_else(|| code_val.as_str()?.parse::<i64>().ok());
        if allow_not_found_zero && code_i == Some(-2013) {
            return Ok(MakerOrderProgress {
                exchange_order_id: fallback_id.to_string(),
                filled_qty: Decimal::ZERO,
                avg_fill_price: Decimal::ZERO,
                is_terminal: !within_archive_lag,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: Vec::new(),
                venue_updated_at_ms: None,
            });
        }
        if code_i != Some(0) && code_val.as_str() != Some("0") {
            anyhow::bail!("AstralX order query failed: {}", resp);
        }
    }
    let payload = resp.get("data").filter(|d| d.is_object()).unwrap_or(resp);
    if allow_not_found_zero
        && payload.get("orderId").is_none()
        && payload.get("status").is_none()
        && payload.get("executedQty").is_none()
        && payload.get("executeQty").is_none()
    {
        return Ok(MakerOrderProgress {
            exchange_order_id: fallback_id.to_string(),
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            is_terminal: !within_archive_lag,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: Vec::new(),
            venue_updated_at_ms: None,
        });
    }
    let ord_id = payload
        .get("orderId")
        .and_then(|v| {
            v.as_str()
                .map(String::from)
                .or_else(|| v.as_i64().map(|n| n.to_string()))
        })
        .unwrap_or_else(|| fallback_id.to_string());
    let raw_qty = first_positive_json_decimal(payload, &["executedQty", "executeQty", "filled_qty"]);
    let filled_qty = if req.instrument == InstrumentType::Perp {
        let mult = resolve_contract_multiplier(
            catalog,
            ExchangeId::Astralx,
            &req.symbol,
            InstrumentType::Perp,
        );
        (raw_qty * mult).normalize()
    } else {
        raw_qty
    };
    let st = payload["status"].as_str().unwrap_or_default().to_uppercase();
    let is_terminal = matches!(
        st.as_str(),
        "FILLED"
            | "CANCELED"
            | "CANCELLED"
            | "REJECTED"
            | "EXPIRED"
            | "EXPIRED_IN_MATCH"
            | "PARTIALLY_FILLED_CANCELED"
            | "CLOSED"
    );
    let raw_avg = first_positive_json_decimal(payload, &["avgPrice", "filledPrice", "dealPrice"]);
    let avg_px = if raw_avg > Decimal::ZERO {
        raw_avg
    } else if is_terminal && filled_qty > Decimal::ZERO && req.order_type == OrderType::PostOnly {
        req.limit_price.unwrap_or(Decimal::ZERO)
    } else {
        Decimal::ZERO
    };
    let (raw_fee, fee_asset) = extract_astralx_reported_fee(payload, req);
    let venue_updated_at_ms = extract_venue_order_updated_at_ms(payload);
    Ok(MakerOrderProgress {
        exchange_order_id: ord_id,
        filled_qty,
        avg_fill_price: avg_px,
        is_terminal,
        reported_fee: raw_fee,
        reported_fee_asset: fee_asset,
        trade_ids: Vec::new(),
        venue_updated_at_ms,
    })
}

/// 当 AstralX 查单/对账确认有成交但尚未预认领逐笔 `tradeId` 时，查询 `myTrades` 按订单号过滤提取 `trade_ids`。
async fn enrich_astralx_progress_trade_ids(
    catalog: Option<&InstrumentCatalog>,
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
    prog: &mut MakerOrderProgress,
) {
    if prog.filled_qty <= Decimal::ZERO
        || (!prog.trade_ids.is_empty() && prog.avg_fill_price > Decimal::ZERO)
    {
        return;
    }
    let creds = vault.get();
    let Some(api_key) = creds.astralx_key.as_deref() else {
        return;
    };
    let secret = creds
        .astralx_secret
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(api_key);
    let symbol = to_exchange_symbol(ExchangeId::Astralx, &req.symbol, req.instrument);
    let clean_cid = req.client_order_id.replace('-', "");
    let has_venue_oid = !prog.exchange_order_id.trim().is_empty()
        && prog.exchange_order_id != clean_cid;
    let (base_url, trades_path) = match req.instrument {
        InstrumentType::Spot => (cfg.spot_rest_url.trim_end_matches('/'), "/openapi/myTrades"),
        InstrumentType::Perp => (
            cfg.perp_rest_url.trim_end_matches('/'),
            "/openapi/contract/myTrades",
        ),
    };
    let ts = Utc::now().timestamp_millis() + vault.active_clock_offset_ms(ExchangeId::Astralx);
    let mut tp = BTreeMap::new();
    tp.insert("symbol".to_string(), symbol);
    if has_venue_oid {
        tp.insert("orderId".to_string(), prog.exchange_order_id.trim().to_string());
    }
    tp.insert("limit".to_string(), "100".to_string());
    tp.insert("recvWindow".to_string(), "5000".to_string());
    tp.insert("timestamp".to_string(), ts.to_string());
    let (tqs, tsig) = sign_astralx_query(&tp, secret);
    let Ok(resp) = client
        .get(format!("{}{}?{}&signature={}", base_url, trades_path, tqs, tsig))
        .header("APIKEY-HEADER", api_key)
        .send()
        .await
    else {
        return;
    };
    let Ok(val) = resp.json::<Value>().await else {
        return;
    };
    let Some(arr) = val
        .get("data")
        .and_then(|d| d.get("list").or(Some(d)))
        .unwrap_or(&val)
        .as_array()
    else {
        return;
    };
    let mult = if req.instrument == InstrumentType::Perp {
        resolve_contract_multiplier(catalog, ExchangeId::Astralx, &req.symbol, InstrumentType::Perp)
    } else {
        Decimal::ONE
    };
    let mut total_qty = Decimal::ZERO;
    let mut total_notional = Decimal::ZERO;
    for row in arr {
        let row_oid = row
            .get("orderId")
            .and_then(|v| {
                v.as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
            })
            .unwrap_or_default();
        let row_cid = row
            .get("clientOrderId")
            .or_else(|| row.get("origClientOrderId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default();
        let oid_ok = has_venue_oid && row_oid == prog.exchange_order_id;
        let cid_ok = !clean_cid.is_empty()
            && (row_cid == clean_cid || row_cid == req.client_order_id);
        if !oid_ok && !cid_ok {
            continue;
        }
        let qty = (first_positive_json_decimal(row, &["qty", "executeQty", "executedQty", "quantity"]) * mult)
            .normalize();
        let px = first_positive_json_decimal(row, &["price", "execPrice", "avgPrice"]);
        if qty > Decimal::ZERO && px > Decimal::ZERO {
            total_qty += qty;
            total_notional += qty * px;
        }
        if let Some(tid) = row
            .get("id")
            .or_else(|| row.get("tradeId"))
            .or_else(|| row.get("execId"))
            .and_then(|v| {
                v.as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
            })
        {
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

/// 按 `orderId` 查询或撤销 AstralX 挂单。
pub async fn astralx_order_lifecycle(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
    order_id: &str,
    is_cancel: bool,
) -> Result<MakerOrderProgress> {
    astralx_order_lifecycle_with_catalog(None, client, vault, cfg, (req, order_id, is_cancel)).await
}

/// 按 `orderId` 查询或撤销 AstralX 挂单（支持挂载 `InstrumentCatalog`）。
pub async fn astralx_order_lifecycle_with_catalog(
    catalog: Option<&InstrumentCatalog>,
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    target: (&OrderRequest, &str, bool),
) -> Result<MakerOrderProgress> {
    let (req, order_id, is_cancel) = target;
    let creds = vault.get();
    let api_key = creds
        .astralx_key
        .as_deref()
        .context("missing ASTRALX_API_KEY")?;
    let secret = creds
        .astralx_secret
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(api_key);
    let symbol = to_exchange_symbol(ExchangeId::Astralx, &req.symbol, req.instrument);
    let offset_ms = vault.active_clock_offset_ms(ExchangeId::Astralx);
    let ts = Utc::now().timestamp_millis() + offset_ms;
    let mut params = BTreeMap::new();
    params.insert("symbol".to_string(), symbol);
    params.insert("orderId".to_string(), order_id.to_string());
    params.insert("recvWindow".to_string(), "5000".to_string());
    params.insert("timestamp".to_string(), ts.to_string());
    let (query, sig) = sign_astralx_query(&params, secret);

    let (base_url, query_path, cancel_path) = match req.instrument {
        InstrumentType::Spot => (
            cfg.spot_rest_url.trim_end_matches('/'),
            "/openapi/spot/order",
            "/openapi/spot/order/cancel",
        ),
        InstrumentType::Perp => (
            cfg.perp_rest_url.trim_end_matches('/'),
            "/openapi/contract/order",
            "/openapi/contract/cancelOrder",
        ),
    };
    if is_cancel {
        let _ = client
            .post(format!(
                "{}{}?{}&signature={}",
                base_url, cancel_path, query, sig
            ))
            .header("APIKEY-HEADER", api_key)
            .send()
            .await;
    }
    let ts2 = Utc::now().timestamp_millis() + offset_ms;
    params.insert("timestamp".to_string(), ts2.to_string());
    let (q2, s2) = sign_astralx_query(&params, secret);
    let resp: Value = client
        .get(format!("{}{}?{}&signature={}", base_url, query_path, q2, s2))
        .header("APIKEY-HEADER", api_key)
        .send()
        .await?
        .json()
        .await?;
    let mut prog = parse_astralx_progress(catalog, req, &resp, order_id, false, false)?;
    enrich_astralx_progress_trade_ids(catalog, client, vault, cfg, req, &mut prog).await;
    crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
    Ok(prog)
}

/// 凭 `origClientOrderId` / `clientOrderId` 反查 AstralX 超时订单；发单 `< 10s` 归档延迟保护窗内遇 `-2013` 或空响应严格保持 `is_terminal = false`（`Ambiguous`）。
pub async fn reconcile_astralx_by_client_id_with_catalog_at(
    catalog: Option<&InstrumentCatalog>,
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
    sent_at_ms: i64,
) -> Result<MakerOrderProgress> {
    let creds = vault.get();
    let api_key = creds
        .astralx_key
        .as_deref()
        .context("missing ASTRALX_API_KEY")?;
    let secret = creds
        .astralx_secret
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(api_key);
    let symbol = to_exchange_symbol(ExchangeId::Astralx, &req.symbol, req.instrument);
    let clean_cid = req.client_order_id.replace('-', "");
    let ts = Utc::now().timestamp_millis() + vault.active_clock_offset_ms(ExchangeId::Astralx);
    let mut params = BTreeMap::new();
    params.insert("symbol".to_string(), symbol);
    let (base_url, query_path, cid_param) = match req.instrument {
        InstrumentType::Spot => (
            cfg.spot_rest_url.trim_end_matches('/'),
            "/openapi/spot/order",
            "origClientOrderId",
        ),
        InstrumentType::Perp => (
            cfg.perp_rest_url.trim_end_matches('/'),
            "/openapi/contract/order",
            "clientOrderId",
        ),
    };
    params.insert(cid_param.to_string(), clean_cid.clone());
    params.insert("recvWindow".to_string(), "5000".to_string());
    params.insert("timestamp".to_string(), ts.to_string());
    let (query, sig) = sign_astralx_query(&params, secret);
    let resp: Value = client
        .get(format!(
            "{}{}?{}&signature={}",
            base_url, query_path, query, sig
        ))
        .header("APIKEY-HEADER", api_key)
        .send()
        .await?
        .json()
        .await?;
    let within_lag = is_within_order_archive_lag_window(sent_at_ms, Utc::now().timestamp_millis());
    let mut prog = parse_astralx_progress(catalog, req, &resp, &clean_cid, true, within_lag)?;
    enrich_astralx_progress_trade_ids(catalog, client, vault, cfg, req, &mut prog).await;
    crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
    Ok(prog)
}

/// 解析 AstralX `/openapi/account` 返回的现货资产余额。
pub fn parse_astralx_balances(resp: &Value) -> Result<HashMap<String, Decimal>> {
    if let Some(code_val) = resp.get("code") {
        let ok = code_val.as_i64() == Some(0) || code_val.as_str() == Some("0");
        if !ok {
            anyhow::bail!("AstralX balance query rejected: {}", resp);
        }
    }
    let mut out = HashMap::new();
    let payload = resp.get("data").filter(|d| d.is_object()).unwrap_or(resp);
    let Some(items) = payload.get("balances").and_then(Value::as_array) else {
        return Ok(out);
    };
    for item in items {
        let Some(asset) = item.get("asset").and_then(Value::as_str) else {
            continue;
        };
        let total = parse_json_decimal(item.get("free")) + parse_json_decimal(item.get("locked"));
        accumulate_positive_balance(&mut out, asset, total);
    }
    Ok(out)
}

/// 解析 AstralX `/openapi/contract/account` 独立永续合约钱包的已实现美元现金余额（剔除未实现盈亏）与含浮盈总权益。
pub fn parse_astralx_perp_cash_and_equity_usd(resp: &Value) -> Result<(Decimal, Decimal)> {
    if let Some(code_val) = resp.get("code") {
        let ok = code_val.as_i64() == Some(0) || code_val.as_str() == Some("0");
        if !ok {
            anyhow::bail!("AstralX contract account query rejected: {}", resp);
        }
    }
    let payload = resp
        .get("data")
        .filter(|d| d.is_object() || d.is_array())
        .unwrap_or(resp);
    let arr_opt = payload
        .as_array()
        .or_else(|| payload.get("assets").and_then(Value::as_array))
        .or_else(|| payload.get("balances").and_then(Value::as_array));
    let mut arr_cash = Decimal::ZERO;
    let mut arr_eq = Decimal::ZERO;
    let mut saw_arr_usd = false;
    if let Some(items) = arr_opt {
        for item in items {
            let coin = item
                .get("asset")
                .or_else(|| item.get("coin"))
                .or_else(|| item.get("currency"))
                .and_then(Value::as_str)
                .unwrap_or("USDT")
                .trim()
                .to_ascii_uppercase();
            if !matches!(coin.as_str(), "USDT" | "USDC" | "USD") {
                continue;
            }
            let c_opt = crate::execution::venues::first_present_json_decimal(
                item,
                &["walletBalance", "balance", "cashBalance", "totalWalletBalance"],
            )
            .or_else(|| {
                let avail = crate::execution::venues::first_present_json_decimal(
                    item,
                    &["availableBalance", "free", "available"],
                )?;
                let frozen = parse_json_decimal(
                    item.get("frozen")
                        .or_else(|| item.get("locked"))
                        .or_else(|| item.get("initialMargin"))
                        .or_else(|| item.get("positionInitialMargin")),
                );
                Some(avail + frozen)
            });
            if let Some(c) = c_opt {
                saw_arr_usd = true;
                let upnl = crate::execution::venues::first_present_json_decimal(
                    item,
                    &["unrealizedProfit", "crossUnPnl", "unrealizedPnl"],
                )
                .unwrap_or(Decimal::ZERO);
                let eq = crate::execution::venues::first_present_json_decimal(
                    item,
                    &["marginBalance", "totalMarginBalance", "equity"],
                )
                .unwrap_or(c + upnl);
                arr_cash += c;
                arr_eq += eq;
            }
        }
    }
    let top_cash = crate::execution::venues::first_present_json_decimal(
        payload,
        &[
            "totalWalletBalance",
            "walletBalance",
            "accountBalance",
            "availableBalance",
        ],
    );
    let top_upnl = crate::execution::venues::first_present_json_decimal(
        payload,
        &["totalUnrealizedProfit", "unrealizedProfit", "unrealizedPnl"],
    )
    .unwrap_or(Decimal::ZERO);
    let top_eq = crate::execution::venues::first_present_json_decimal(
        payload,
        &["totalMarginBalance", "marginBalance", "equity"],
    );
    if let Some(cash) = top_cash {
        let eq = top_eq.unwrap_or(if saw_arr_usd && arr_eq != Decimal::ZERO {
            arr_eq
        } else {
            cash + top_upnl
        });
        return Ok((cash, eq));
    }
    if saw_arr_usd || arr_opt.is_some() {
        return Ok((arr_cash, arr_eq));
    }
    anyhow::bail!(
        "AstralX contract account response missing recognized balance fields: {}",
        resp
    )
}
