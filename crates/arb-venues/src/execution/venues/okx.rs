//! OKX V5 统一账户协议适配器：负责 ISO8601 HMAC-Base64 签名、合约张数换算、实盘发单、按 `ordId`/`clOrdId` 幂等对账与资产解析。

use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use base64::Engine;
use chrono::{SecondsFormat, Utc};
use hmac::{Hmac, Mac};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use sha2::Sha256;

use crate::catalog::{resolve_contract_multiplier, InstrumentCatalog};
use crate::config::ExchangeEndpointConfig;
use crate::execution::venues::vault::CredentialVault;
use crate::execution::venues::{
    accumulate_signed_balance, base_qty_to_contracts, extract_venue_order_updated_at_ms,
    is_within_order_archive_lag_window, parse_json_decimal, quantize_base_order_with_catalog,
    quantize_perp_limit_price, resolve_fee_asset_or_default, sanitize_okx_cl_ord_id,
    send_order_http, TAKER_SETTLEMENT_POLL_DELAYS_MS, VenueCashAndEquityTuple, VenueOrderFill,
    VenueOrderResult, VenuePlaceError,
};
use crate::execution::ws_trade::{WsPlaceOutcome, WsTradeGateway};
use crate::types::{
    to_exchange_symbol, ExchangeId, InstrumentType, MakerOrderProgress, OrderRequest, OrderType,
    Side,
};

type HmacSha256 = Hmac<Sha256>;

/// 计算 OKX V5 标准请求头 `OK-ACCESS-SIGN` Base64 HMAC-SHA256 签名。
pub fn sign_okx_request(
    secret: &str,
    iso_timestamp: &str,
    method: &str,
    request_path: &str,
    body: &str,
) -> String {
    let prehash = format!(
        "{}{}{}{}",
        iso_timestamp,
        method.to_uppercase(),
        request_path,
        body
    );
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key size");
    mac.update(prehash.as_bytes());
    BASE64_STD.encode(mac.finalize().into_bytes())
}

fn okx_iso_timestamp(vault: &CredentialVault) -> String {
    let offset_ms = vault.active_clock_offset_ms(ExchangeId::Okx);
    (Utc::now() + chrono::Duration::milliseconds(offset_ms))
        .to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn attach_okx_auth_headers(
    builder: reqwest::RequestBuilder,
    vault: &CredentialVault,
    auth: (&str, &str, &str, &str),
) -> reqwest::RequestBuilder {
    let (api_key, sig, iso_ts, passphrase) = auth;
    let b = builder
        .header("OK-ACCESS-KEY", api_key)
        .header("OK-ACCESS-SIGN", sig)
        .header("OK-ACCESS-TIMESTAMP", iso_ts)
        .header("OK-ACCESS-PASSPHRASE", passphrase);
    if vault.active_is_testnet(ExchangeId::Okx) {
        b.header("x-simulated-trading", "1")
    } else {
        b
    }
}

/// 向 OKX V5 发送实盘委托（严格按 `ctVal` 折算张数并拒绝不足 1 张的微单，`Market`/`IocLimit` 异步入队后微轮询确认真实 `accFillSz`）。
pub async fn place_okx_order(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    ws_trade: &WsTradeGateway,
    req: &OrderRequest,
) -> VenueOrderResult {
    let cat_snap = ws_trade.catalog_snapshot();
    // 发单前先统一校验张数/步长约束，确保 WS 与 REST 路径在不足 1 张时均零敞口拒单
    let (td_mode, sz_str, aligned_limit_px) = resolve_okx_order_sizing(cat_snap.as_ref(), req)?;

    if !vault.has_active_scoped_account(ExchangeId::Okx) {
        let ws_sent_ms = Utc::now().timestamp_millis();
        match ws_trade.try_place_order_classified(req).await {
            WsPlaceOutcome::Unavailable => {}
            WsPlaceOutcome::ConfirmedFill {
                order_id,
                filled_qty,
                avg_price,
                reported_fee,
                reported_fee_asset,
                trade_ids,
                venue_updated_at_ms,
            } => {
                return Ok(VenueOrderFill {
                    exchange_order_id: order_id,
                    filled_qty,
                    avg_fill_price: avg_price,
                    reported_fee,
                    reported_fee_asset,
                    trade_ids,
                    venue_updated_at_ms,
                });
            }
            WsPlaceOutcome::AsyncQueued { order_id } => {
                if req.order_type == OrderType::PostOnly {
                    return Ok(VenueOrderFill::new(
                        order_id,
                        Decimal::ZERO,
                        aligned_limit_px.unwrap_or(Decimal::ZERO),
                    ));
                }
                return await_okx_taker_settlement(client, vault, cfg, ws_trade, (req, &order_id))
                    .await;
            }
            WsPlaceOutcome::RejectedZeroExposure(err) => {
                return Err(VenuePlaceError::rejected(err));
            }
            WsPlaceOutcome::Ambiguous(ws_err) => {
                if let Ok(prog) = reconcile_okx_by_client_id_with_catalog_at(
                    cat_snap.as_ref(),
                    client,
                    vault,
                    cfg,
                    req,
                    ws_sent_ms,
                )
                .await
                {
                    if prog.filled_qty > Decimal::ZERO
                        || (req.order_type == OrderType::PostOnly && !prog.is_terminal)
                    {
                        return Ok(VenueOrderFill::from_progress(prog));
                    }
                }
                return Err(VenuePlaceError::ambiguous(ws_err));
            }
        }
    }

    let ord_id = submit_okx_rest_order(
        client,
        vault,
        cfg,
        req,
        (td_mode, &sz_str, aligned_limit_px),
    )
    .await?;
    if req.order_type == OrderType::PostOnly {
        return Ok(VenueOrderFill::new(
            ord_id,
            Decimal::ZERO,
            aligned_limit_px.unwrap_or(Decimal::ZERO),
        ));
    }
    await_okx_taker_settlement(client, vault, cfg, ws_trade, (req, &ord_id)).await
}

fn resolve_okx_order_sizing(
    catalog: Option<&InstrumentCatalog>,
    req: &OrderRequest,
) -> std::result::Result<(&'static str, String, Option<Decimal>), VenuePlaceError> {
    match req.instrument {
        InstrumentType::Spot => {
            let q_req = quantize_base_order_with_catalog(catalog, req, "OKX Spot")?;
            Ok((
                "cash",
                q_req.quantity.normalize().to_string(),
                q_req.limit_price,
            ))
        }
        InstrumentType::Perp => {
            let (contracts, _, _) =
                base_qty_to_contracts(catalog, ExchangeId::Okx, &req.symbol, req.quantity, "OKX")?;
            let aligned_px = quantize_perp_limit_price(
                catalog,
                ExchangeId::Okx,
                &req.symbol,
                req.side,
                req.order_type,
                req.limit_price,
            );
            Ok(("cross", contracts.normalize().to_string(), aligned_px))
        }
    }
}

async fn submit_okx_rest_order(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
    sizing: (&str, &str, Option<Decimal>),
) -> std::result::Result<String, VenuePlaceError> {
    let (td_mode, sz_str, aligned_limit_px) = sizing;
    let creds = vault.get();
    let api_key = creds
        .okx_key
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing OKX_API_KEY")))?;
    let secret = creds
        .okx_secret
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing OKX_API_SECRET")))?;
    let passphrase = creds
        .okx_passphrase
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing OKX_PASSPHRASE")))?;

    let inst_id = to_exchange_symbol(ExchangeId::Okx, &req.symbol, req.instrument);
    let side = match req.side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    };
    let mut body_json = json!({
        "instId": inst_id,
        "tdMode": td_mode,
        "clOrdId": sanitize_okx_cl_ord_id(&req.client_order_id),
        "side": side,
        "sz": sz_str,
        "stpMode": "cancel_maker",
    });
    if req.instrument == InstrumentType::Perp && (req.reduce_only || req.is_rollback) {
        body_json["reduceOnly"] = json!(true);
    }
    match (req.order_type, aligned_limit_px.filter(|p| *p > Decimal::ZERO)) {
        (OrderType::PostOnly, Some(px)) => {
            body_json["ordType"] = json!("post_only");
            body_json["px"] = json!(px.normalize().to_string());
        }
        (OrderType::IocLimit, Some(px)) => {
            body_json["ordType"] = json!("ioc");
            body_json["px"] = json!(px.normalize().to_string());
        }
        _ => {
            body_json["ordType"] = json!("market");
            if req.instrument == InstrumentType::Spot {
                body_json["tgtCcy"] = json!("base_ccy");
            }
        }
    }

    let body_str = body_json.to_string();
    let path = "/api/v5/trade/order";
    let iso_ts = okx_iso_timestamp(vault);
    let sig = sign_okx_request(secret, &iso_ts, "POST", path, &body_str);
    let url = format!("{}{}", cfg.spot_rest_url.trim_end_matches('/'), path);
    let req_b = attach_okx_auth_headers(
        client
            .post(&url)
            .header("Content-Type", "application/json")
            .body(body_str),
        vault,
        (api_key, &sig, &iso_ts, passphrase),
    );
    let resp = send_order_http("OKX", req_b).await?;

    let code = resp["code"].as_str().unwrap_or("");
    let s_code = resp["data"][0]["sCode"].as_str().unwrap_or("");
    if matches!(code, "50004" | "50001" | "50013" | "50026" | "52912")
        || matches!(s_code, "50004" | "50001" | "50013" | "50026" | "52912")
    {
        return Err(VenuePlaceError::ambiguous(anyhow!(
            "OKX order state uncertain (code={}, sCode={}): {}",
            code,
            s_code,
            resp
        )));
    }
    if code != "0" || (!s_code.is_empty() && s_code != "0") {
        return Err(VenuePlaceError::rejected(anyhow!(
            "OKX order rejected: {}",
            resp
        )));
    }
    Ok(resp["data"][0]["ordId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("okx-live")
        .to_string())
}

async fn await_okx_taker_settlement(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    ws_trade: &WsTradeGateway,
    target: (&OrderRequest, &str),
) -> VenueOrderResult {
    let (req, order_id) = target;
    let notify = ws_trade.fill_notifier();
    for delay_ms in TAKER_SETTLEMENT_POLL_DELAYS_MS {
        let _ = tokio::time::timeout(Duration::from_millis(delay_ms), notify.notified()).await;
        if let Ok(prog) =
            okx_order_lifecycle(client, vault, cfg, ws_trade, req, order_id, false).await
        {
            if prog.is_terminal {
                return Ok(VenueOrderFill::from_progress(prog));
            }
        }
    }
    if let Ok(prog) = okx_order_lifecycle(client, vault, cfg, ws_trade, req, order_id, true).await
    {
        if prog.is_terminal {
            return Ok(VenueOrderFill::from_progress(prog));
        }
    }
    Err(VenuePlaceError::ambiguous(anyhow!(
        "OKX taker order {} settlement unconfirmed after micro-polls",
        order_id
    )))
}

fn parse_okx_order_query_progress(
    catalog: Option<&InstrumentCatalog>,
    req: &OrderRequest,
    resp: &Value,
    fallback_id: &str,
    allow_not_found_zero: bool,
    within_archive_lag: bool,
) -> Result<MakerOrderProgress> {
    let code = resp["code"].as_str().unwrap_or("");
    let item_s_code = resp
        .get("data")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|it| it.get("sCode"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if allow_not_found_zero && (code == "51603" || item_s_code == "51603") {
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
    if code != "0" {
        anyhow::bail!("OKX order query failed: {}", resp);
    }
    let item = &resp["data"][0];
    if item.is_null() {
        if allow_not_found_zero {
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
        anyhow::bail!("OKX order query returned empty data for {}", fallback_id);
    }
    let ord_id = item["ordId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback_id)
        .to_string();
    let raw_fill = item["accFillSz"]
        .as_str()
        .and_then(|s| Decimal::from_str(s).ok())
        .unwrap_or(Decimal::ZERO);
    let filled_qty = if req.instrument == InstrumentType::Perp {
        let mult =
            resolve_contract_multiplier(catalog, ExchangeId::Okx, &req.symbol, InstrumentType::Perp);
        (raw_fill * mult).normalize()
    } else {
        raw_fill
    };
    let state = item["state"].as_str().unwrap_or_default();
    let is_terminal = matches!(state, "filled" | "canceled" | "mmp_canceled");
    let avg_px = item["avgPx"]
        .as_str()
        .and_then(|s| Decimal::from_str(s).ok())
        .filter(|p| *p > Decimal::ZERO)
        .or_else(|| {
            if is_terminal && filled_qty > Decimal::ZERO && req.order_type == OrderType::PostOnly {
                req.limit_price
            } else {
                None
            }
        })
        .unwrap_or(Decimal::ZERO);
    let fee_field = item.get("accFillFee").or_else(|| item.get("fee"));
    let raw_fee = fee_field
        .map(|v| parse_json_decimal(Some(v)).abs())
        .filter(|f| *f > Decimal::ZERO || (filled_qty > Decimal::ZERO && fee_field.is_some()));
    let fee_asset = raw_fee.and_then(|_| {
        resolve_fee_asset_or_default(
            item.get("feeCcy")
                .or_else(|| item.get("fillFeeCcy"))
                .and_then(Value::as_str),
            ExchangeId::Okx,
            req.instrument,
            req.side,
            &req.symbol,
        )
    });
    let venue_updated_at_ms = extract_venue_order_updated_at_ms(item);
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

/// 当 OKX 查单/对账确认有成交但尚未预认领逐笔 `tradeId` 时，调用 `/api/v5/trade/fills` 拉取该委托关联的逐笔成交单号列表（网络不可达时优雅跳过不阻断主查单）。
async fn enrich_okx_progress_trade_ids(
    catalog: Option<&InstrumentCatalog>,
    client: &Client,
    vault: &CredentialVault,
    base_url: &str,
    auth: (&str, &str, &str),
    req: &OrderRequest,
    prog: &mut MakerOrderProgress,
) {
    if prog.filled_qty <= Decimal::ZERO
        || (!prog.trade_ids.is_empty() && prog.avg_fill_price > Decimal::ZERO)
    {
        return;
    }
    let (api_key, secret, passphrase) = auth;
    let inst_id = to_exchange_symbol(ExchangeId::Okx, &req.symbol, req.instrument);
    let clean_cid = sanitize_okx_cl_ord_id(&req.client_order_id);
    let has_venue_oid = !prog.exchange_order_id.trim().is_empty()
        && prog.exchange_order_id != clean_cid;
    let fills_path = if has_venue_oid {
        format!(
            "/api/v5/trade/fills?instId={}&ordId={}",
            inst_id,
            prog.exchange_order_id.trim()
        )
    } else {
        format!("/api/v5/trade/fills?instId={}&limit=50", inst_id)
    };
    let iso_f = okx_iso_timestamp(vault);
    let sig_f = sign_okx_request(secret, &iso_f, "GET", &fills_path, "");
    let url_f = format!("{}{}", base_url, fills_path);
    let Ok(resp) = attach_okx_auth_headers(
        client.get(&url_f),
        vault,
        (api_key, &sig_f, &iso_f, passphrase),
    )
    .send()
    .await
    else {
        return;
    };
    let Ok(val) = resp.json::<Value>().await else {
        return;
    };
    if val.get("code").and_then(Value::as_str) != Some("0") {
        return;
    }
    let Some(items) = val.get("data").and_then(Value::as_array) else {
        return;
    };
    let mult = if req.instrument == InstrumentType::Perp {
        resolve_contract_multiplier(catalog, ExchangeId::Okx, &req.symbol, InstrumentType::Perp)
    } else {
        Decimal::ONE
    };
    let mut total_qty = Decimal::ZERO;
    let mut total_notional = Decimal::ZERO;
    for row in items {
        let oid_match = has_venue_oid
            && row.get("ordId").and_then(Value::as_str) == Some(prog.exchange_order_id.as_str());
        let cid_match = !clean_cid.is_empty()
            && row.get("clOrdId").and_then(Value::as_str) == Some(clean_cid.as_str());
        if !oid_match && !cid_match {
            continue;
        }
        let qty = (parse_json_decimal(row.get("fillSz")) * mult).normalize();
        let px = parse_json_decimal(row.get("fillPx"));
        if qty > Decimal::ZERO && px > Decimal::ZERO {
            total_qty += qty;
            total_notional += qty * px;
        }
        if let Some(tid) = row
            .get("tradeId")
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
    if prog.avg_fill_price <= Decimal::ZERO && total_qty > Decimal::ZERO && total_notional > Decimal::ZERO {
        prog.avg_fill_price = (total_notional / total_qty).normalize();
    }
}

/// 按 `ordId` 查询或撤销 OKX V5 订单并返回最新成交进度（仅当订单真实处于终态时 `is_terminal = true`）。
pub async fn okx_order_lifecycle(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    ws_trade: &WsTradeGateway,
    req: &OrderRequest,
    order_id: &str,
    is_cancel: bool,
) -> Result<MakerOrderProgress> {
    let cat_snap = ws_trade.catalog_snapshot();
    let mut ws_canceled = false;
    if is_cancel && !vault.has_active_scoped_account(ExchangeId::Okx) {
        ws_canceled = ws_trade
            .try_cancel_order(req, order_id)
            .await
            .is_some_and(|r| r.is_ok());
    }
    if !is_cancel {
        // 仅在私有 WS 缓存已是终态且距今 `<= 1,000ms` 时免网络返回；非终态或超过 `1,000ms` 强制回退 REST `/api/v5/trade/order` 校验权威状态
        if let Some(cached) =
            ws_trade.fresh_terminal_maker_progress_for(ExchangeId::Okx, order_id, 1_000)
        {
            return Ok(cached);
        }
    }
    let creds = vault.get();
    let api_key = creds.okx_key.as_deref().context("missing OKX_API_KEY")?;
    let secret = creds
        .okx_secret
        .as_deref()
        .context("missing OKX_API_SECRET")?;
    let passphrase = creds
        .okx_passphrase
        .as_deref()
        .context("missing OKX_PASSPHRASE")?;
    let inst_id = to_exchange_symbol(ExchangeId::Okx, &req.symbol, req.instrument);
    let base_url = cfg.spot_rest_url.trim_end_matches('/');

    if is_cancel && !ws_canceled {
        let cancel_path = "/api/v5/trade/cancel-order";
        let body = json!({ "instId": inst_id, "ordId": order_id }).to_string();
        let iso_ts = okx_iso_timestamp(vault);
        let sig = sign_okx_request(secret, &iso_ts, "POST", cancel_path, &body);
        let url = format!("{}{}", base_url, cancel_path);
        let _ = attach_okx_auth_headers(
            client
                .post(&url)
                .header("Content-Type", "application/json")
                .body(body),
            vault,
            (api_key, &sig, &iso_ts, passphrase),
        )
        .send()
        .await;
    }

    let query_path = format!("/api/v5/trade/order?instId={}&ordId={}", inst_id, order_id);
    let iso_q = okx_iso_timestamp(vault);
    let sig_q = sign_okx_request(secret, &iso_q, "GET", &query_path, "");
    let url_q = format!("{}{}", base_url, query_path);
    let resp: Value = attach_okx_auth_headers(
        client.get(&url_q),
        vault,
        (api_key, &sig_q, &iso_q, passphrase),
    )
    .send()
    .await?
    .json()
    .await?;
    let mut prog =
        parse_okx_order_query_progress(cat_snap.as_ref(), req, &resp, order_id, false, false)?;
    enrich_okx_progress_trade_ids(
        cat_snap.as_ref(),
        client,
        vault,
        base_url,
        (api_key, secret, passphrase),
        req,
        &mut prog,
    )
    .await;
    crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
    Ok(prog)
}

/// 凭幂等 `clOrdId` 反查超时未知状态的 OKX V5 订单；发单 `< 10s` 归档延迟保护窗内遇 `51603` 或空数组严格保持 `is_terminal = false`（`Ambiguous`）。
pub async fn reconcile_okx_by_client_id_with_catalog_at(
    catalog: Option<&InstrumentCatalog>,
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
    sent_at_ms: i64,
) -> Result<MakerOrderProgress> {
    let creds = vault.get();
    let api_key = creds.okx_key.as_deref().context("missing OKX_API_KEY")?;
    let secret = creds
        .okx_secret
        .as_deref()
        .context("missing OKX_API_SECRET")?;
    let passphrase = creds
        .okx_passphrase
        .as_deref()
        .context("missing OKX_PASSPHRASE")?;
    let inst_id = to_exchange_symbol(ExchangeId::Okx, &req.symbol, req.instrument);
    let clean_cid = sanitize_okx_cl_ord_id(&req.client_order_id);
    let query_path = format!("/api/v5/trade/order?instId={}&clOrdId={}", inst_id, clean_cid);
    let iso_q = okx_iso_timestamp(vault);
    let sig_q = sign_okx_request(secret, &iso_q, "GET", &query_path, "");
    let base_url = cfg.spot_rest_url.trim_end_matches('/');
    let url_q = format!("{}{}", base_url, query_path);
    let resp: Value = attach_okx_auth_headers(
        client.get(&url_q),
        vault,
        (api_key, &sig_q, &iso_q, passphrase),
    )
    .send()
    .await?
    .json()
    .await?;
    let within_lag = is_within_order_archive_lag_window(sent_at_ms, Utc::now().timestamp_millis());
    let mut prog =
        parse_okx_order_query_progress(catalog, req, &resp, &clean_cid, true, within_lag)?;
    enrich_okx_progress_trade_ids(
        catalog,
        client,
        vault,
        base_url,
        (api_key, secret, passphrase),
        req,
        &mut prog,
    )
    .await;
    crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
    Ok(prog)
}

/// 解析 OKX V5 `/api/v5/account/balance` 返回的统一账户币种权益（忠实保留负权益 `eq < 0` 与 `totalEq < 0`，严禁在负权益时回退正 `cashBal` 掩盖亏损）。
pub fn parse_okx_balances(resp: &Value) -> Result<HashMap<String, Decimal>> {
    let (equity_map, _, _, _) = parse_okx_cash_and_equity_breakdown(resp)?;
    Ok(equity_map)
}

/// 物理分离解析 OKX V5 `/api/v5/account/balance` 的币种总权益（含浮盈 `eq`）、纯已实现钱包现金余额（`cashBal`，剔除 `upl`）、美元计价已实现现金总和与总权益。
pub fn parse_okx_cash_and_equity_breakdown(resp: &Value) -> Result<VenueCashAndEquityTuple> {
    if resp.get("code").and_then(Value::as_str) != Some("0") {
        anyhow::bail!("OKX balance query rejected: {}", resp);
    }
    let mut equity_out = HashMap::new();
    let mut cash_out = HashMap::new();
    let mut cash_usd = Decimal::ZERO;
    let mut equity_usd = Decimal::ZERO;
    let Some(accounts) = resp.get("data").and_then(Value::as_array) else {
        return Ok((equity_out, cash_out, cash_usd, equity_usd));
    };
    for acc in accounts {
        let mut has_detail_entry = false;
        let mut acc_detail_eq_usd = Decimal::ZERO;
        let mut acc_detail_cash_usd = Decimal::ZERO;
        if let Some(details) = acc.get("details").and_then(Value::as_array) {
            for item in details {
                let Some(ccy) = item.get("ccy").and_then(Value::as_str) else {
                    continue;
                };
                let has_explicit_eq = item
                    .get("eq")
                    .is_some_and(|v| !v.is_null() && v.as_str() != Some(""));
                let has_explicit_cash = item
                    .get("cashBal")
                    .is_some_and(|v| !v.is_null() && v.as_str() != Some(""));
                let upl = parse_json_decimal(item.get("upl"));
                let eq_val = if has_explicit_eq {
                    parse_json_decimal(item.get("eq"))
                } else {
                    parse_json_decimal(item.get("cashBal"))
                };
                let cash_val = if has_explicit_cash {
                    parse_json_decimal(item.get("cashBal"))
                } else {
                    eq_val - upl
                };
                if !eq_val.is_zero() {
                    has_detail_entry = true;
                    accumulate_signed_balance(&mut equity_out, ccy, eq_val);
                }
                if !cash_val.is_zero() {
                    accumulate_signed_balance(&mut cash_out, ccy, cash_val);
                }
                if matches!(
                    ccy.trim().to_ascii_uppercase().as_str(),
                    "USDT" | "USDC" | "USD"
                ) {
                    acc_detail_cash_usd += cash_val;
                    acc_detail_eq_usd += eq_val;
                }
            }
        }
        let total_eq = parse_json_decimal(acc.get("totalEq"));
        if !has_detail_entry && total_eq < Decimal::ZERO {
            accumulate_signed_balance(&mut equity_out, "USDT", total_eq);
            accumulate_signed_balance(&mut cash_out, "USDT", total_eq);
            cash_usd += total_eq;
            equity_usd += total_eq;
        } else {
            cash_usd += acc_detail_cash_usd;
            equity_usd += if !acc_detail_eq_usd.is_zero() || total_eq.is_zero() {
                acc_detail_eq_usd
            } else {
                total_eq
            };
        }
    }
    Ok((equity_out, cash_out, cash_usd, equity_usd))
}

/// 解析 OKX V5 `/api/v5/account/balance` 账户级衍生品持仓初始保证金占用（USD）：
/// 汇总 `details[USDT|USDC|USD].imr`（当 `ordFrozen == 0` 时），或当明细 `imr == 0` 且账户级 `ordFroz == 0` 时回退顶层 `imr`。
pub fn parse_okx_perp_initial_margin_usd(resp: &Value) -> Option<Decimal> {
    if resp.get("code").and_then(Value::as_str) != Some("0") {
        return None;
    }
    let accounts = resp.get("data").and_then(Value::as_array)?;
    let mut total_imr = Decimal::ZERO;
    for acc in accounts {
        let mut detail_imr = Decimal::ZERO;
        let mut total_ord_frozen =
            parse_json_decimal(acc.get("ordFroz").or_else(|| acc.get("ordFrozen")));
        if let Some(details) = acc.get("details").and_then(Value::as_array) {
            for item in details {
                let Some(ccy) = item.get("ccy").and_then(Value::as_str) else {
                    continue;
                };
                if !matches!(
                    ccy.trim().to_ascii_uppercase().as_str(),
                    "USDT" | "USDC" | "USD"
                ) {
                    continue;
                }
                let ord_froz = parse_json_decimal(item.get("ordFrozen"));
                total_ord_frozen += ord_froz.max(Decimal::ZERO);
                if ord_froz <= Decimal::ZERO {
                    detail_imr += parse_json_decimal(item.get("imr")).max(Decimal::ZERO);
                }
            }
        }
        if detail_imr > Decimal::ZERO {
            total_imr += detail_imr;
        } else if total_ord_frozen <= Decimal::ZERO {
            total_imr += parse_json_decimal(acc.get("imr")).max(Decimal::ZERO);
        }
    }
    Some(total_imr.round_dp(4))
}
