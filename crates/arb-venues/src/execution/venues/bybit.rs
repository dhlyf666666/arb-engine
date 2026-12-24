//! Bybit V5 统一交易账户协议适配器：负责 HMAC-SHA256 签名、实盘委托、按 `orderId`/`orderLinkId` 幂等对账查单及资产余额解析。

use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use hmac::{Hmac, Mac};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use sha2::Sha256;

use crate::config::ExchangeEndpointConfig;
use crate::execution::venues::vault::CredentialVault;
use crate::execution::venues::{
    accumulate_signed_balance, infer_default_fee_asset, is_within_order_archive_lag_window,
    parse_json_decimal, quantize_base_order_with_catalog, resolve_fee_asset_or_default,
    send_order_http, TAKER_SETTLEMENT_POLL_DELAYS_MS, VenueCashAndEquityTuple, VenueOrderFill,
    VenueOrderResult, VenuePlaceError,
};
use crate::execution::ws_trade::{WsPlaceOutcome, WsTradeGateway};
use crate::types::{
    to_exchange_symbol, ExchangeId, InstrumentType, MakerOrderProgress, OrderRequest, OrderType,
    Side,
};

type HmacSha256 = Hmac<Sha256>;

/// 计算 Bybit V5 请求头 `X-BAPI-SIGN` 十六进制 HMAC-SHA256 签名。
pub fn sign_bybit_v5_request(
    secret: &str,
    timestamp_ms: i64,
    api_key: &str,
    recv_window: u64,
    payload: &str,
) -> String {
    let prehash = format!("{}{}{}{}", timestamp_ms, api_key, recv_window, payload);
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key size");
    mac.update(prehash.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

const BYBIT_RECV_WINDOW_MS: u64 = 5_000;

fn resolve_bybit_rest_base(cfg: &ExchangeEndpointConfig, vault: &CredentialVault) -> String {
    let raw = cfg.spot_rest_url.trim_end_matches('/');
    let is_local_mock = raw.contains("127.0.0.1") || raw.contains("localhost");
    if vault.active_is_testnet(ExchangeId::Bybit) && !is_local_mock {
        "https://api-testnet.bybit.com".to_string()
    } else {
        raw.to_string()
    }
}

/// 向 Bybit V5 发送实盘委托（优先 WS 通道，吃单异步入队后微轮询 `realtime` + `history` 确认真实 `cumExecQty`）。
pub async fn place_bybit_order(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    ws_trade: &WsTradeGateway,
    raw_req: &OrderRequest,
) -> VenueOrderResult {
    let cat_snap = ws_trade.catalog_snapshot();
    let req = quantize_base_order_with_catalog(cat_snap.as_ref(), raw_req, "Bybit")?;

    if !vault.has_active_scoped_account(ExchangeId::Bybit) {
        match ws_trade.try_place_order_classified(&req).await {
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
                        req.limit_price.unwrap_or(Decimal::ZERO),
                    ));
                }
                return await_bybit_taker_settlement(client, vault, cfg, ws_trade, (&req, &order_id))
                    .await;
            }
            WsPlaceOutcome::RejectedZeroExposure(err) => {
                return Err(VenuePlaceError::rejected(err));
            }
            WsPlaceOutcome::Ambiguous(ws_err) => {
                let sent_ms = Utc::now().timestamp_millis();
                if let Ok(prog) =
                    reconcile_bybit_by_client_id_at(client, vault, cfg, &req, sent_ms).await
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

    let ord_id = submit_bybit_rest_order(client, vault, cfg, &req).await?;
    if req.order_type == OrderType::PostOnly {
        return Ok(VenueOrderFill::new(
            ord_id,
            Decimal::ZERO,
            req.limit_price.unwrap_or(Decimal::ZERO),
        ));
    }
    await_bybit_taker_settlement(client, vault, cfg, ws_trade, (&req, &ord_id)).await
}

async fn submit_bybit_rest_order(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
) -> std::result::Result<String, VenuePlaceError> {
    let creds = vault.get();
    let api_key = creds
        .bybit_key
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing BYBIT_API_KEY")))?;
    let secret = creds
        .bybit_secret
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing BYBIT_API_SECRET")))?;

    let category = match req.instrument {
        InstrumentType::Spot => "spot",
        InstrumentType::Perp => "linear",
    };
    let side = match req.side {
        Side::Buy => "Buy",
        Side::Sell => "Sell",
    };
    let symbol = to_exchange_symbol(ExchangeId::Bybit, &req.symbol, req.instrument);

    let mut payload = json!({
        "category": category,
        "symbol": symbol,
        "side": side,
        "qty": req.quantity.normalize().to_string(),
        "orderLinkId": req.client_order_id,
        "smpType": "CancelMaker",
    });
    if req.instrument == InstrumentType::Perp && (req.reduce_only || req.is_rollback) {
        payload["reduceOnly"] = json!(true);
    }
    match (
        req.order_type,
        req.limit_price.filter(|p| *p > Decimal::ZERO),
    ) {
        (OrderType::PostOnly, Some(px)) => {
            payload["orderType"] = json!("Limit");
            payload["timeInForce"] = json!("PostOnly");
            payload["price"] = json!(px.normalize().to_string());
        }
        (OrderType::IocLimit, Some(px)) => {
            payload["orderType"] = json!("Limit");
            payload["timeInForce"] = json!("IOC");
            payload["price"] = json!(px.normalize().to_string());
        }
        _ => {
            payload["orderType"] = json!("Market");
            if req.instrument == InstrumentType::Spot {
                payload["marketUnit"] = json!("baseCoin");
            }
        }
    }

    let body_str = payload.to_string();
    let ts = Utc::now().timestamp_millis() + vault.active_clock_offset_ms(ExchangeId::Bybit);
    let sig = sign_bybit_v5_request(secret, ts, api_key, BYBIT_RECV_WINDOW_MS, &body_str);
    let base_url = resolve_bybit_rest_base(cfg, vault);
    let url = format!("{}/v5/order/create", base_url);

    let resp = send_order_http(
        "Bybit",
        client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("X-BAPI-API-KEY", api_key)
            .header("X-BAPI-SIGN", sig)
            .header("X-BAPI-TIMESTAMP", ts.to_string())
            .header("X-BAPI-RECV-WINDOW", BYBIT_RECV_WINDOW_MS.to_string())
            .body(body_str),
    )
    .await?;

    let ret_code = resp["retCode"].as_i64().unwrap_or(-1);
    if matches!(ret_code, 10000 | 10016 | 170007) {
        return Err(VenuePlaceError::ambiguous(anyhow!(
            "Bybit order state uncertain (retCode={}): {}",
            ret_code,
            resp
        )));
    }
    if ret_code != 0 {
        return Err(VenuePlaceError::rejected(anyhow!(
            "Bybit order rejected: {}",
            resp
        )));
    }
    Ok(resp["result"]["orderId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("bybit-live")
        .to_string())
}

async fn await_bybit_taker_settlement(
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
            bybit_order_lifecycle(client, vault, cfg, ws_trade, req, order_id, false).await
        {
            if prog.is_terminal {
                return Ok(VenueOrderFill::from_progress(prog));
            }
        }
    }
    if let Ok(prog) =
        bybit_order_lifecycle(client, vault, cfg, ws_trade, req, order_id, true).await
    {
        if prog.is_terminal {
            return Ok(VenueOrderFill::from_progress(prog));
        }
    }
    Err(VenuePlaceError::ambiguous(anyhow!(
        "Bybit taker order {} settlement unconfirmed after micro-polls",
        order_id
    )))
}

/// 从 Bybit V5 订单条目中解析真实手续费与扣费币种：
/// 1. 优先解析 UTA `cumFeeDetail` 币种明细对象（如 `{"BTC": "0.001"}` 或 `{"USDT": "0.95"}`）；
/// 2. 其次解析 `cumExecFee` 与显式 `feeCurrency`；
/// 3. 若订单未携带显式 `feeCurrency`（`explicit_fee_asset == false`），返回 `(Some(fee), None, false)` 以便上层先回查 `/v5/execution/list` 逐笔 `execFee + feeCurrency`，再回退交易所真实默认扣费币种，**绝对禁止硬编码标记为 `"USDT"`**！
fn extract_bybit_order_item_fee(
    item: &Value,
    filled_qty: Decimal,
) -> (Option<Decimal>, Option<String>, bool) {
    if let Some(detail_obj) = item.get("cumFeeDetail").and_then(Value::as_object) {
        let mut parsed_entries: Vec<(String, Decimal)> = Vec::new();
        for (ccy, val) in detail_obj {
            let clean_ccy = ccy.trim().to_ascii_uppercase();
            if clean_ccy.is_empty() {
                continue;
            }
            let amt = parse_json_decimal(Some(val)).abs();
            if amt > Decimal::ZERO || (filled_qty > Decimal::ZERO && detail_obj.len() == 1) {
                parsed_entries.push((clean_ccy, amt));
            }
        }
        if parsed_entries.len() == 1 {
            let (ccy, amt) = parsed_entries.remove(0);
            return (Some(amt), Some(ccy), true);
        }
        if parsed_entries.len() > 1 {
            return (None, None, true);
        }
    }

    let fee_val = item.get("cumExecFee");
    let raw_fee = fee_val
        .map(|v| parse_json_decimal(Some(v)).abs())
        .filter(|f| {
            *f > Decimal::ZERO
                || (filled_qty > Decimal::ZERO
                    && fee_val.is_some_and(|v| !v.is_null() && v.as_str() != Some("")))
        });
    let explicit_ccy = item
        .get("feeCurrency")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_uppercase);
    let has_explicit = explicit_ccy.is_some();
    (raw_fee, explicit_ccy, has_explicit)
}

fn finalize_bybit_default_fee_asset(req: &OrderRequest, prog: &mut MakerOrderProgress) {
    if prog.reported_fee.is_some() && prog.reported_fee_asset.is_none() {
        prog.reported_fee_asset =
            infer_default_fee_asset(ExchangeId::Bybit, req.instrument, req.side, &req.symbol);
    }
}

fn parse_bybit_list_progress(
    req: &OrderRequest,
    resp: &Value,
    fallback_id: &str,
) -> Result<Option<(MakerOrderProgress, bool)>> {
    if resp["retCode"].as_i64() != Some(0) {
        anyhow::bail!("Bybit V5 order query failed: {}", resp);
    }
    let item = &resp["result"]["list"][0];
    if item.is_null() {
        return Ok(None);
    }
    let ord_id = item["orderId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback_id)
        .to_string();
    let filled = item["cumExecQty"]
        .as_str()
        .and_then(|s| Decimal::from_str(s).ok())
        .unwrap_or(Decimal::ZERO);
    let st = item["orderStatus"].as_str().unwrap_or_default();
    let is_terminal = matches!(
        st,
        "Filled" | "Cancelled" | "PartiallyFilledCanceled" | "Rejected" | "Deactivated"
    );
    let avg_px = item["avgPrice"]
        .as_str()
        .and_then(|s| Decimal::from_str(s).ok())
        .filter(|p| *p > Decimal::ZERO)
        .or_else(|| {
            if is_terminal && filled > Decimal::ZERO && req.order_type == OrderType::PostOnly {
                req.limit_price
            } else {
                None
            }
        })
        .unwrap_or(Decimal::ZERO);
    let (reported_fee, reported_fee_asset, has_explicit_fee_asset) =
        extract_bybit_order_item_fee(item, filled);
    let venue_updated_at_ms = crate::execution::venues::extract_venue_order_updated_at_ms(item);
    Ok(Some((
        MakerOrderProgress {
            exchange_order_id: ord_id,
            filled_qty: filled,
            avg_fill_price: avg_px,
            is_terminal,
            reported_fee,
            reported_fee_asset,
            trade_ids: Vec::new(),
            venue_updated_at_ms,
        },
        has_explicit_fee_asset,
    )))
}

/// 按 `orderId` 查询或撤销 Bybit V5 订单（WS 撤单返回 `None` 或 `Err` 时强制回退 REST 撤单；`realtime` 归档为空时自动回退查询 `/v5/order/history`）。
pub async fn bybit_order_lifecycle(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    ws_trade: &WsTradeGateway,
    req: &OrderRequest,
    order_id: &str,
    is_cancel: bool,
) -> Result<MakerOrderProgress> {
    let creds = vault.get();
    let api_key = creds.bybit_key.as_deref().context("missing BYBIT_API_KEY")?;
    let secret = creds
        .bybit_secret
        .as_deref()
        .context("missing BYBIT_API_SECRET")?;
    let base_url = resolve_bybit_rest_base(cfg, vault);
    let category = match req.instrument {
        InstrumentType::Spot => "spot",
        InstrumentType::Perp => "linear",
    };
    let symbol = to_exchange_symbol(ExchangeId::Bybit, &req.symbol, req.instrument);
    let offset_ms = vault.active_clock_offset_ms(ExchangeId::Bybit);

    let ws_canceled = is_cancel
        && !vault.has_active_scoped_account(ExchangeId::Bybit)
        && ws_trade
            .try_cancel_order(req, order_id)
            .await
            .is_some_and(|r| r.is_ok());

    if is_cancel && !ws_canceled {
        let ts_c = Utc::now().timestamp_millis() + offset_ms;
        let body_c = json!({
            "category": category,
            "symbol": symbol,
            "orderId": order_id
        })
        .to_string();
        let sig_c = sign_bybit_v5_request(secret, ts_c, api_key, BYBIT_RECV_WINDOW_MS, &body_c);
        let _ = client
            .post(format!("{}/v5/order/cancel", base_url))
            .header("Content-Type", "application/json")
            .header("X-BAPI-API-KEY", api_key)
            .header("X-BAPI-SIGN", sig_c)
            .header("X-BAPI-TIMESTAMP", ts_c.to_string())
            .header("X-BAPI-RECV-WINDOW", BYBIT_RECV_WINDOW_MS.to_string())
            .body(body_c)
            .send()
            .await;
    }

    let query = format!("category={}&symbol={}&orderId={}", category, symbol, order_id);
    for endpoint in ["/v5/order/realtime", "/v5/order/history"] {
        let ts_q = Utc::now().timestamp_millis() + offset_ms;
        let sig_q = sign_bybit_v5_request(secret, ts_q, api_key, BYBIT_RECV_WINDOW_MS, &query);
        let resp: Value = client
            .get(format!("{}{}?{}", base_url, endpoint, query))
            .header("X-BAPI-API-KEY", api_key)
            .header("X-BAPI-SIGN", sig_q)
            .header("X-BAPI-TIMESTAMP", ts_q.to_string())
            .header("X-BAPI-RECV-WINDOW", BYBIT_RECV_WINDOW_MS.to_string())
            .send()
            .await?
            .json()
            .await?;
        if let Some((mut prog, has_explicit_fee_asset)) =
            parse_bybit_list_progress(req, &resp, order_id)?
        {
            if prog.filled_qty > Decimal::ZERO
                && (prog.trade_ids.is_empty()
                    || !has_explicit_fee_asset
                    || prog.avg_fill_price <= Decimal::ZERO)
            {
                if let Ok(Some(exec_prog)) = query_bybit_execution_list_progress(
                    client,
                    (&base_url, api_key, secret, offset_ms),
                    req,
                    (category, &symbol),
                    (Some(prog.exchange_order_id.as_str()), None),
                )
                .await
                {
                    if prog.avg_fill_price <= Decimal::ZERO
                        && exec_prog.avg_fill_price > Decimal::ZERO
                    {
                        prog.avg_fill_price = exec_prog.avg_fill_price;
                    }
                    if !has_explicit_fee_asset
                        && exec_prog.reported_fee.is_some()
                        && exec_prog.reported_fee_asset.is_some()
                    {
                        prog.reported_fee = exec_prog.reported_fee;
                        prog.reported_fee_asset = exec_prog.reported_fee_asset;
                    }
                    if prog.venue_updated_at_ms.is_none() {
                        prog.venue_updated_at_ms = exec_prog.venue_updated_at_ms;
                    }
                    for tid in exec_prog.trade_ids {
                        if !prog.trade_ids.contains(&tid) {
                            prog.trade_ids.push(tid);
                        }
                    }
                }
            }
            finalize_bybit_default_fee_asset(req, &mut prog);
            crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
            return Ok(prog);
        }
    }
    anyhow::bail!(
        "Bybit order {} not yet visible in /v5/order/realtime or /v5/order/history",
        order_id
    )
}

/// 带发单墙钟时间戳 `sent_at_ms` 的 Bybit `orderLinkId` 深度对账（含 `/v5/execution/list` 逐笔 `execFee + feeCurrency` 核实与 `10s` 归档延迟护栏）。
pub async fn reconcile_bybit_by_client_id_at(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
    sent_at_ms: i64,
) -> Result<MakerOrderProgress> {
    let creds = vault.get();
    let api_key = creds.bybit_key.as_deref().context("missing BYBIT_API_KEY")?;
    let secret = creds
        .bybit_secret
        .as_deref()
        .context("missing BYBIT_API_SECRET")?;
    let base_url = resolve_bybit_rest_base(cfg, vault);
    let category = match req.instrument {
        InstrumentType::Spot => "spot",
        InstrumentType::Perp => "linear",
    };
    let symbol = to_exchange_symbol(ExchangeId::Bybit, &req.symbol, req.instrument);
    let offset_ms = vault.active_clock_offset_ms(ExchangeId::Bybit);
    let query = format!(
        "category={}&symbol={}&orderLinkId={}",
        category, symbol, req.client_order_id
    );

    for endpoint in ["/v5/order/realtime", "/v5/order/history"] {
        let ts_q = Utc::now().timestamp_millis() + offset_ms;
        let sig_q = sign_bybit_v5_request(secret, ts_q, api_key, BYBIT_RECV_WINDOW_MS, &query);
        let resp: Value = client
            .get(format!("{}{}?{}", base_url, endpoint, query))
            .header("X-BAPI-API-KEY", api_key)
            .header("X-BAPI-SIGN", sig_q)
            .header("X-BAPI-TIMESTAMP", ts_q.to_string())
            .header("X-BAPI-RECV-WINDOW", BYBIT_RECV_WINDOW_MS.to_string())
            .send()
            .await?
            .json()
            .await?;
        if let Some((mut prog, has_explicit_fee_asset)) =
            parse_bybit_list_progress(req, &resp, &req.client_order_id)?
        {
            if prog.filled_qty > Decimal::ZERO
                && (prog.trade_ids.is_empty()
                    || !has_explicit_fee_asset
                    || prog.avg_fill_price <= Decimal::ZERO)
            {
                if let Ok(Some(exec_prog)) = query_bybit_execution_list_progress(
                    client,
                    (&base_url, api_key, secret, offset_ms),
                    req,
                    (category, &symbol),
                    (
                        Some(prog.exchange_order_id.as_str()),
                        Some(req.client_order_id.as_str()),
                    ),
                )
                .await
                {
                    if prog.avg_fill_price <= Decimal::ZERO
                        && exec_prog.avg_fill_price > Decimal::ZERO
                    {
                        prog.avg_fill_price = exec_prog.avg_fill_price;
                    }
                    if !has_explicit_fee_asset
                        && exec_prog.reported_fee.is_some()
                        && exec_prog.reported_fee_asset.is_some()
                    {
                        prog.reported_fee = exec_prog.reported_fee;
                        prog.reported_fee_asset = exec_prog.reported_fee_asset;
                    }
                    if prog.venue_updated_at_ms.is_none() {
                        prog.venue_updated_at_ms = exec_prog.venue_updated_at_ms;
                    }
                    for tid in exec_prog.trade_ids {
                        if !prog.trade_ids.contains(&tid) {
                            prog.trade_ids.push(tid);
                        }
                    }
                }
            }
            finalize_bybit_default_fee_asset(req, &mut prog);
            crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
            return Ok(prog);
        }
    }

    if let Some(mut exec_prog) = query_bybit_execution_list_progress(
        client,
        (&base_url, api_key, secret, offset_ms),
        req,
        (category, &symbol),
        (None, Some(req.client_order_id.as_str())),
    )
    .await?
    {
        crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut exec_prog);
        return Ok(exec_prog);
    }

    let now_ms = Utc::now().timestamp_millis();
    let within_archive_lag = is_within_order_archive_lag_window(sent_at_ms, now_ms);
    Ok(MakerOrderProgress {
        exchange_order_id: req.client_order_id.clone(),
        filled_qty: Decimal::ZERO,
        avg_fill_price: Decimal::ZERO,
        is_terminal: !within_archive_lag,
        reported_fee: None,
        reported_fee_asset: None,
        trade_ids: Vec::new(),
        venue_updated_at_ms: None,
    })
}

async fn query_bybit_execution_list_progress(
    client: &Client,
    auth: (&str, &str, &str, i64),
    req: &OrderRequest,
    market: (&str, &str),
    filter: (Option<&str>, Option<&str>),
) -> Result<Option<MakerOrderProgress>> {
    let (base_url, api_key, secret, offset_ms) = auth;
    let (category, symbol) = market;
    let (order_id_filter, link_id_filter) = filter;
    let exec_query = match order_id_filter.filter(|s| !s.is_empty()) {
        Some(oid) if link_id_filter.is_none() => {
            format!("category={}&symbol={}&orderId={}&limit=50", category, symbol, oid)
        }
        _ => format!("category={}&symbol={}&limit=50", category, symbol),
    };
    let ts_e = Utc::now().timestamp_millis() + offset_ms;
    let sig_e = sign_bybit_v5_request(secret, ts_e, api_key, BYBIT_RECV_WINDOW_MS, &exec_query);
    let Ok(resp) = client
        .get(format!("{}/v5/execution/list?{}", base_url, exec_query))
        .header("X-BAPI-API-KEY", api_key)
        .header("X-BAPI-SIGN", sig_e)
        .header("X-BAPI-TIMESTAMP", ts_e.to_string())
        .header("X-BAPI-RECV-WINDOW", BYBIT_RECV_WINDOW_MS.to_string())
        .send()
        .await
    else {
        return Ok(None);
    };
    let Ok(val) = resp.json::<Value>().await else {
        return Ok(None);
    };
    if val["retCode"].as_i64() != Some(0) {
        return Ok(None);
    }
    let Some(list) = val["result"]["list"].as_array() else {
        return Ok(None);
    };
    let mut total_qty = Decimal::ZERO;
    let mut total_notional = Decimal::ZERO;
    let mut total_fee = Decimal::ZERO;
    let mut common_fee_asset: Option<String> = None;
    let mut mixed_fee_asset = false;
    let mut saw_fee_field = false;
    let mut matched_order_id = None;
    let mut min_leaves: Option<Decimal> = None;
    let mut max_exec_ts: Option<i64> = None;
    let mut trade_ids = Vec::with_capacity(list.len());
    for row in list {
        if let Some(exec_type) = row.get("execType").and_then(Value::as_str) {
            if !exec_type.is_empty() && !exec_type.eq_ignore_ascii_case("Trade") {
                continue;
            }
        }
        let oid_matches = order_id_filter
            .filter(|s| !s.is_empty())
            .is_some_and(|oid| row.get("orderId").and_then(Value::as_str) == Some(oid));
        let link_matches = link_id_filter
            .filter(|s| !s.is_empty())
            .is_some_and(|cid| row.get("orderLinkId").and_then(Value::as_str) == Some(cid));
        if !oid_matches && !link_matches {
            continue;
        }
        let eq = parse_json_decimal(row.get("execQty"));
        let ep = parse_json_decimal(row.get("execPrice"));
        if eq > Decimal::ZERO {
            total_qty += eq;
            total_notional += eq * ep;
            if let Some(ets) = crate::execution::venues::extract_venue_order_updated_at_ms(row) {
                max_exec_ts = Some(max_exec_ts.map_or(ets, |prev| prev.max(ets)));
            }
            if let Some(tid) = row
                .get("execId")
                .or_else(|| row.get("tradeId"))
                .and_then(|v| {
                    v.as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(String::from)
                        .or_else(|| v.as_i64().map(|n| n.to_string()))
                })
            {
                if !trade_ids.contains(&tid) {
                    trade_ids.push(tid);
                }
            }
            if matched_order_id.is_none() {
                matched_order_id = row
                    .get("orderId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
            }
            if row.get("leavesQty").is_some() {
                let lv = parse_json_decimal(row.get("leavesQty"));
                min_leaves = Some(min_leaves.map_or(lv, |cur| cur.min(lv)));
            }
            if let Some(ef_val) = row.get("execFee").filter(|v| !v.is_null() && v.as_str() != Some("")) {
                saw_fee_field = true;
                let ef = parse_json_decimal(Some(ef_val)).abs();
                total_fee += ef;
                if let Some(ccy) = resolve_fee_asset_or_default(
                    row.get("feeCurrency").and_then(Value::as_str),
                    ExchangeId::Bybit,
                    req.instrument,
                    req.side,
                    &req.symbol,
                ) {
                    if let Some(ref existing) = common_fee_asset {
                        if existing != &ccy {
                            mixed_fee_asset = true;
                        }
                    } else {
                        common_fee_asset = Some(ccy);
                    }
                } else if ef > Decimal::ZERO {
                    mixed_fee_asset = true;
                }
            }
        }
    }
    if total_qty <= Decimal::ZERO {
        return Ok(None);
    }
    let avg_px = if total_notional > Decimal::ZERO {
        (total_notional / total_qty).normalize()
    } else {
        Decimal::ZERO
    };
    let (reported_fee, reported_fee_asset) = match common_fee_asset {
        Some(ccy) if saw_fee_field && !mixed_fee_asset => (Some(total_fee), Some(ccy)),
        _ => (None, None),
    };
    let fallback_ord_id = link_id_filter
        .or(order_id_filter)
        .unwrap_or(&req.client_order_id)
        .to_string();
    Ok(Some(MakerOrderProgress {
        exchange_order_id: matched_order_id.unwrap_or(fallback_ord_id),
        filled_qty: total_qty.normalize(),
        avg_fill_price: avg_px,
        is_terminal: min_leaves.is_some_and(|lv| lv <= Decimal::ZERO),
        reported_fee,
        reported_fee_asset,
        trade_ids,
        venue_updated_at_ms: max_exec_ts,
    }))
}

/// 解析 Bybit V5 `/v5/account/wallet-balance` 返回的统一交易账户币种余额（忠实保留负权益 `equity < 0` 与 `totalEquity < 0`）。
pub fn parse_bybit_balances(resp: &Value) -> Result<HashMap<String, Decimal>> {
    let (equity_map, _, _, _) = parse_bybit_cash_and_equity_breakdown(resp)?;
    Ok(equity_map)
}

/// 物理分离解析 Bybit V5 `/v5/account/wallet-balance` 的币种总权益（含浮盈 `equity`）、纯已实现钱包现金余额（`walletBalance`，剔除 `unrealisedPnl`）、美元计价已实现现金总和与总权益。
pub fn parse_bybit_cash_and_equity_breakdown(resp: &Value) -> Result<VenueCashAndEquityTuple> {
    if resp.get("retCode").and_then(Value::as_i64) != Some(0) {
        anyhow::bail!("Bybit balance query rejected: {}", resp);
    }
    let mut equity_out = HashMap::new();
    let mut cash_out = HashMap::new();
    let mut cash_usd = Decimal::ZERO;
    let mut equity_usd = Decimal::ZERO;
    let Some(list) = resp
        .get("result")
        .and_then(|r| r.get("list"))
        .and_then(Value::as_array)
    else {
        return Ok((equity_out, cash_out, cash_usd, equity_usd));
    };
    for row in list {
        let mut has_coin_entry = false;
        let mut row_cash_usd = Decimal::ZERO;
        let mut row_eq_usd = Decimal::ZERO;
        if let Some(coins) = row.get("coin").and_then(Value::as_array) {
            for item in coins {
                let Some(coin) = item.get("coin").and_then(Value::as_str) else {
                    continue;
                };
                let has_explicit_eq = item
                    .get("equity")
                    .is_some_and(|v| !v.is_null() && v.as_str() != Some(""));
                let has_explicit_wb = item
                    .get("walletBalance")
                    .is_some_and(|v| !v.is_null() && v.as_str() != Some(""));
                let upnl = parse_json_decimal(item.get("unrealisedPnl"));
                let eq_val = if has_explicit_eq {
                    parse_json_decimal(item.get("equity"))
                } else {
                    parse_json_decimal(item.get("walletBalance"))
                };
                let wb_val = if has_explicit_wb {
                    parse_json_decimal(item.get("walletBalance"))
                } else {
                    eq_val - upnl
                };
                if !eq_val.is_zero() {
                    has_coin_entry = true;
                    accumulate_signed_balance(&mut equity_out, coin, eq_val);
                }
                if !wb_val.is_zero() {
                    accumulate_signed_balance(&mut cash_out, coin, wb_val);
                }
                if matches!(
                    coin.trim().to_ascii_uppercase().as_str(),
                    "USDT" | "USDC" | "USD"
                ) {
                    row_cash_usd += wb_val;
                    row_eq_usd += eq_val;
                }
            }
        }
        let total_eq = parse_json_decimal(row.get("totalEquity"));
        let total_wb = parse_json_decimal(row.get("totalWalletBalance"));
        if !has_coin_entry && total_eq < Decimal::ZERO {
            accumulate_signed_balance(&mut equity_out, "USDT", total_eq);
            let eff_wb = if !total_wb.is_zero() { total_wb } else { total_eq };
            accumulate_signed_balance(&mut cash_out, "USDT", eff_wb);
            cash_usd += eff_wb;
            equity_usd += total_eq;
        } else {
            cash_usd += if !row_cash_usd.is_zero() || total_wb.is_zero() {
                row_cash_usd
            } else {
                total_wb
            };
            equity_usd += if !row_eq_usd.is_zero() || total_eq.is_zero() {
                row_eq_usd
            } else {
                total_eq
            };
        }
    }
    Ok((equity_out, cash_out, cash_usd, equity_usd))
}

/// 解析 Bybit V5 `/v5/account/wallet-balance` 统一账户持仓初始保证金占用（USD，兼容 Portfolio Margin）：
/// 优先汇总 `coin[USDT|USDC|USD].totalPositionIM`；若为 `0` 且顶层 `totalInitialMargin > 0`，回退 `(totalInitialMargin - totalOrderIM).max(0)`。
pub fn parse_bybit_perp_initial_margin_usd(resp: &Value) -> Option<Decimal> {
    if resp.get("retCode").and_then(Value::as_i64) != Some(0) {
        return None;
    }
    let list = resp
        .get("result")
        .and_then(|r| r.get("list"))
        .and_then(Value::as_array)?;
    let mut total_pos_im = Decimal::ZERO;
    for row in list {
        let mut coin_pos_im = Decimal::ZERO;
        if let Some(coins) = row.get("coin").and_then(Value::as_array) {
            for item in coins {
                let Some(coin) = item.get("coin").and_then(Value::as_str) else {
                    continue;
                };
                if matches!(
                    coin.trim().to_ascii_uppercase().as_str(),
                    "USDT" | "USDC" | "USD"
                ) {
                    coin_pos_im += parse_json_decimal(item.get("totalPositionIM")).max(Decimal::ZERO);
                }
            }
        }
        if coin_pos_im > Decimal::ZERO {
            total_pos_im += coin_pos_im;
        } else {
            let total_im = parse_json_decimal(row.get("totalInitialMargin"));
            if total_im > Decimal::ZERO {
                let order_im = parse_json_decimal(row.get("totalOrderIM")).max(Decimal::ZERO);
                total_pos_im += (total_im - order_im).max(Decimal::ZERO);
            }
        }
    }
    Some(total_pos_im.round_dp(4))
}
