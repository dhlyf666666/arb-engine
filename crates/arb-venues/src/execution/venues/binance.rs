//! Binance 现货与 U 本位永续合约协议适配器：负责 HMAC-SHA256 签名、步长精度缓存对齐、实盘发单、按 `orderId`/`origClientOrderId` 对账查单及钱包资产解析。

use std::collections::HashMap;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use dashmap::DashMap;
use hmac::{Hmac, Mac};
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::Value;
use sha2::Sha256;

use crate::catalog::InstrumentCatalog;
use crate::config::ExchangeEndpointConfig;
use crate::execution::venues::vault::CredentialVault;
use crate::execution::venues::{
    accumulate_positive_balance, is_within_order_archive_lag_window, parse_json_decimal,
    quantize_down_to_step, quantize_price_to_tick, send_order_http,
    TAKER_SETTLEMENT_POLL_DELAYS_MS, VenueOrderFill, VenueOrderResult, VenuePlaceError,
};
use crate::execution::ws_trade::{WsPlaceOutcome, WsTradeGateway};
use crate::types::{
    to_exchange_symbol, ExchangeId, InstrumentType, MakerOrderProgress, OrderRequest, OrderType,
};

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Copy)]
pub struct BinanceSymbolFilter {
    pub step_size: Decimal,
    pub min_qty: Decimal,
    pub tick_size: Decimal,
    pub min_notional: Decimal,
}

type BnFilterKey = (String, InstrumentType, String);

fn bn_filter_cache() -> &'static DashMap<BnFilterKey, BinanceSymbolFilter> {
    static CACHE: std::sync::OnceLock<DashMap<BnFilterKey, BinanceSymbolFilter>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

/// 计算 Binance 查询串 HMAC-SHA256 小写十六进制签名。
pub fn sign_binance_query(secret: &str, query: &str) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key size");
    mac.update(query.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// 拉取并内存缓存币安现货或 U 本位永续 `exchangeInfo` 的步长、TickSize 与最小名义金额约束。
pub async fn resolve_binance_symbol_filter(
    client: &Client,
    base_url: &str,
    instrument: InstrumentType,
    ex_symbol: &str,
) -> Option<BinanceSymbolFilter> {
    let norm_base = base_url.trim_end_matches('/').to_string();
    let sym_upper = ex_symbol.trim().to_uppercase();
    let key = (norm_base.clone(), instrument, sym_upper.clone());
    if let Some(hit) = bn_filter_cache().get(&key) {
        return Some(*hit.value());
    }
    if norm_base.contains("127.0.0.1") || norm_base.contains("localhost") {
        return None;
    }
    let url = match instrument {
        InstrumentType::Perp => format!("{}/fapi/v1/exchangeInfo", norm_base),
        InstrumentType::Spot => format!("{}/api/v3/exchangeInfo?symbol={}", norm_base, sym_upper),
    };
    let resp: Value = client.get(&url).send().await.ok()?.json().await.ok()?;
    let symbols = resp["symbols"].as_array()?;
    for item in symbols {
        let Some(s_name) = item["symbol"].as_str() else {
            continue;
        };
        let mut step_size = dec!(0.001);
        let mut min_qty = Decimal::ZERO;
        let mut tick_size = dec!(0.0001);
        let mut min_notional = dec!(5);
        if let Some(filters) = item["filters"].as_array() {
            for f in filters {
                match f["filterType"].as_str().unwrap_or_default() {
                    "LOT_SIZE" => {
                        let st = parse_json_decimal(f.get("stepSize"));
                        if st > Decimal::ZERO {
                            step_size = st;
                        }
                        min_qty = parse_json_decimal(f.get("minQty"));
                    }
                    "PRICE_FILTER" => {
                        let tk = parse_json_decimal(f.get("tickSize"));
                        if tk > Decimal::ZERO {
                            tick_size = tk;
                        }
                    }
                    "MIN_NOTIONAL" | "NOTIONAL" => {
                        let mn = parse_json_decimal(
                            f.get("notional").or_else(|| f.get("minNotional")),
                        );
                        if mn > Decimal::ZERO {
                            min_notional = mn;
                        }
                    }
                    _ => {}
                }
            }
        }
        bn_filter_cache().insert(
            (norm_base.clone(), instrument, s_name.trim().to_uppercase()),
            BinanceSymbolFilter {
                step_size,
                min_qty,
                tick_size,
                min_notional,
            },
        );
    }
    bn_filter_cache().get(&key).map(|v| *v.value())
}

fn resolve_binance_rest_endpoint(
    cfg: &ExchangeEndpointConfig,
    instrument: InstrumentType,
    is_testnet: bool,
) -> (String, &'static str) {
    let raw = match instrument {
        InstrumentType::Spot => cfg.spot_rest_url.trim_end_matches('/'),
        InstrumentType::Perp => cfg.perp_rest_url.trim_end_matches('/'),
    };
    let is_local_mock = raw.contains("127.0.0.1") || raw.contains("localhost");
    let base = if is_testnet && !is_local_mock {
        match instrument {
            InstrumentType::Spot => "https://testnet.binance.vision",
            InstrumentType::Perp => "https://testnet.binancefuture.com",
        }
    } else {
        raw
    };
    let path = match instrument {
        InstrumentType::Spot => "/api/v3/order",
        InstrumentType::Perp => "/fapi/v1/order",
    };
    (base.to_string(), path)
}

async fn quantize_order_request(
    catalog: Option<&InstrumentCatalog>,
    client: &Client,
    cfg: &ExchangeEndpointConfig,
    raw: &OrderRequest,
) -> std::result::Result<OrderRequest, VenuePlaceError> {
    let ex_sym = to_exchange_symbol(ExchangeId::Binance, &raw.symbol, raw.instrument);
    let flt_opt = if let Some(spec) =
        catalog.and_then(|c| c.get(ExchangeId::Binance, &raw.symbol, raw.instrument))
    {
        Some(BinanceSymbolFilter {
            step_size: spec.effective_base_step(),
            min_qty: spec.effective_min_base_qty(),
            tick_size: spec.price_tick,
            min_notional: spec.min_notional_usd,
        })
    } else {
        let base_url = match raw.instrument {
            InstrumentType::Spot => cfg.spot_rest_url.as_str(),
            InstrumentType::Perp => cfg.perp_rest_url.as_str(),
        };
        resolve_binance_symbol_filter(client, base_url, raw.instrument, &ex_sym).await
    };
    let Some(flt) = flt_opt else {
        return Ok(raw.clone());
    };
    let qty = quantize_down_to_step(raw.quantity, flt.step_size);
    if qty <= Decimal::ZERO || qty < flt.min_qty {
        return Err(VenuePlaceError::rejected(anyhow!(
            "Binance quantized qty {} below minQty {} for {}",
            qty,
            flt.min_qty,
            ex_sym
        )));
    }
    let limit_price = raw
        .limit_price
        .filter(|p| *p > Decimal::ZERO)
        .map(|px| quantize_price_to_tick(px, flt.tick_size, raw.side, raw.order_type));
    let mut out = raw.clone();
    out.quantity = qty;
    out.limit_price = limit_price;
    Ok(out)
}

/// 向 Binance 发送实盘委托（优先尝试 WS 发单通道；若发生未知超时自动先按 `origClientOrderId` 反查防重发，无法证伪时严格返回 `AmbiguousInFlight`）。
pub async fn place_binance_order(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    ws_trade: &WsTradeGateway,
    raw_req: &OrderRequest,
) -> VenueOrderResult {
    let cat_snap = ws_trade.catalog_snapshot();
    let req = quantize_order_request(cat_snap.as_ref(), client, cfg, raw_req).await?;
    if !vault.has_active_scoped_account(ExchangeId::Binance) {
        let ws_sent_ms = Utc::now().timestamp_millis();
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
                return await_binance_taker_settlement(client, vault, cfg, ws_trade, (&req, &order_id))
                    .await;
            }
            WsPlaceOutcome::RejectedZeroExposure(err) => {
                return Err(VenuePlaceError::rejected(err));
            }
            WsPlaceOutcome::Ambiguous(ws_err) => {
                if let Ok(prog) =
                    reconcile_binance_by_client_id_at(client, vault, cfg, &req, ws_sent_ms).await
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

    let creds = vault.get();
    let api_key = creds
        .binance_key
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing BINANCE_API_KEY")))?;
    let secret = creds
        .binance_secret
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing BINANCE_API_SECRET")))?;

    let (base_url, path) = resolve_binance_rest_endpoint(
        cfg,
        req.instrument,
        vault.active_is_testnet(ExchangeId::Binance),
    );
    let symbol = to_exchange_symbol(ExchangeId::Binance, &req.symbol, req.instrument);
    let ts = Utc::now().timestamp_millis() + vault.active_clock_offset_ms(ExchangeId::Binance);
    let reduce = req.instrument == InstrumentType::Perp && (req.reduce_only || req.is_rollback);
    let reduce_clause = if reduce { "&reduceOnly=true" } else { "" };
    let query = build_binance_order_query(&req, &symbol, reduce_clause, ts);
    let sig = sign_binance_query(secret, &query);
    let url = format!("{}{}?{}&signature={}", base_url, path, query, sig);

    let resp = send_order_http("Binance", client.post(&url).header("X-MBX-APIKEY", api_key)).await?;
    let (ord_id, exec_qty, avg_px, is_sync_settled) = parse_binance_place_response(&req, &resp)?;
    if req.order_type != OrderType::PostOnly && !is_sync_settled {
        return await_binance_taker_settlement(client, vault, cfg, ws_trade, (&req, &ord_id)).await;
    }
    let (mut reported_fee, mut reported_fee_asset, mut trade_ids) =
        extract_binance_fills_reported_fee_and_trades(&resp);
    let venue_updated_at_ms = crate::execution::venues::extract_venue_order_updated_at_ms(&resp);
    if exec_qty > Decimal::ZERO && trade_ids.is_empty() {
        let offset_ms = vault.active_clock_offset_ms(ExchangeId::Binance);
        if let Some((_, fee_opt, asset_opt, tids)) = fetch_binance_order_trades_summary(
            client,
            &base_url,
            req.instrument,
            &symbol,
            &ord_id,
            offset_ms,
            (api_key, secret),
        )
        .await
        {
            if reported_fee.is_none() {
                reported_fee = fee_opt;
            }
            if reported_fee_asset.is_none() {
                reported_fee_asset = asset_opt;
            }
            trade_ids = tids;
        }
    }
    Ok(VenueOrderFill {
        exchange_order_id: ord_id,
        filled_qty: exec_qty,
        avg_fill_price: avg_px,
        reported_fee,
        reported_fee_asset,
        trade_ids,
        venue_updated_at_ms,
    })
}

async fn await_binance_taker_settlement(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    ws_trade: &WsTradeGateway,
    target: (&OrderRequest, &str),
) -> VenueOrderResult {
    let (req, order_id) = target;
    for delay_ms in TAKER_SETTLEMENT_POLL_DELAYS_MS {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        if let Ok(prog) =
            binance_order_lifecycle(client, vault, cfg, ws_trade, req, order_id, false).await
        {
            if is_settled_taker_progress(&prog) {
                return Ok(VenueOrderFill::from_progress(prog));
            }
        }
    }
    if let Ok(prog) =
        binance_order_lifecycle(client, vault, cfg, ws_trade, req, order_id, true).await
    {
        if is_settled_taker_progress(&prog) {
            return Ok(VenueOrderFill::from_progress(prog));
        }
    }
    Err(VenuePlaceError::ambiguous(anyhow!(
        "Binance taker order {} settlement or authoritative avgPrice unconfirmed after micro-polls",
        order_id
    )))
}

/// 校验吃单查单结果是否已进入终态且具备权威成交均价（零成交或真实 `avg_fill_price > 0`）。
#[inline]
fn is_settled_taker_progress(prog: &MakerOrderProgress) -> bool {
    prog.is_terminal && (prog.filled_qty <= Decimal::ZERO || prog.avg_fill_price > Decimal::ZERO)
}

fn build_binance_order_query(
    req: &OrderRequest,
    symbol: &str,
    reduce_clause: &str,
    ts: i64,
) -> String {
    match (
        req.order_type,
        req.limit_price.filter(|p| *p > Decimal::ZERO),
    ) {
        (OrderType::PostOnly, Some(px)) if req.instrument == InstrumentType::Spot => format!(
            "symbol={}&side={}&type=LIMIT_MAKER&quantity={}&price={}&selfTradePreventionMode=EXPIRE_MAKER&newClientOrderId={}&recvWindow=5000&timestamp={}",
            symbol,
            req.side.as_upper(),
            req.quantity.normalize(),
            px.normalize(),
            req.client_order_id,
            ts
        ),
        (OrderType::PostOnly, Some(px)) => format!(
            "symbol={}&side={}&type=LIMIT&timeInForce=GTX&quantity={}&price={}{}&selfTradePreventionMode=EXPIRE_MAKER&newClientOrderId={}&recvWindow=5000&timestamp={}",
            symbol,
            req.side.as_upper(),
            req.quantity.normalize(),
            px.normalize(),
            reduce_clause,
            req.client_order_id,
            ts
        ),
        (OrderType::IocLimit, Some(px)) => format!(
            "symbol={}&side={}&type=LIMIT&timeInForce=IOC&quantity={}&price={}{}&selfTradePreventionMode=EXPIRE_MAKER&newClientOrderId={}&newOrderRespType=RESULT&recvWindow=5000&timestamp={}",
            symbol,
            req.side.as_upper(),
            req.quantity.normalize(),
            px.normalize(),
            reduce_clause,
            req.client_order_id,
            ts
        ),
        _ => format!(
            "symbol={}&side={}&type=MARKET&quantity={}{}&selfTradePreventionMode=EXPIRE_MAKER&newClientOrderId={}&newOrderRespType=RESULT&recvWindow=5000&timestamp={}",
            symbol,
            req.side.as_upper(),
            req.quantity.normalize(),
            reduce_clause,
            req.client_order_id,
            ts
        ),
    }
}

/// 判断 Binance 订单状态字符串是否已进入不可逆终态。
#[inline]
pub(crate) fn is_binance_terminal_order_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_uppercase().as_str(),
        "FILLED" | "CANCELED" | "EXPIRED" | "REJECTED" | "EXPIRED_IN_MATCH"
    )
}

/// 从 Binance 订单响应中提取交易所权威成交均价（依次解析 `fills` 逐笔 VWAP、`max(cumQuote, cummulativeQuoteQty) / executedQty` 与 `avgPrice`；严禁回退吃单滑点保护限价）。
pub(crate) fn extract_binance_authoritative_fill_price(
    resp: &Value,
    executed_qty: Decimal,
) -> Decimal {
    if let Some(fills) = resp.get("fills").and_then(Value::as_array) {
        let mut total_notional = Decimal::ZERO;
        let mut total_qty = Decimal::ZERO;
        for fill in fills {
            let px = parse_json_decimal(fill.get("price"));
            let qty = parse_json_decimal(fill.get("qty"));
            if px > Decimal::ZERO && qty > Decimal::ZERO {
                total_notional += px * qty;
                total_qty += qty;
            }
        }
        if total_qty > Decimal::ZERO {
            return total_notional / total_qty;
        }
    }
    let cum_quote = parse_json_decimal(resp.get("cumQuote"))
        .max(parse_json_decimal(resp.get("cummulativeQuoteQty")));
    if executed_qty > Decimal::ZERO && cum_quote > Decimal::ZERO {
        return cum_quote / executed_qty;
    }
    let avg_px = parse_json_decimal(resp.get("avgPrice"));
    if avg_px > Decimal::ZERO {
        return avg_px;
    }
    Decimal::ZERO
}

/// 从 Binance REST/WS 现货与合约同步成交 `fills` 数组中提取逐笔 `tradeId` 列表并聚合单一扣费币种权威手续费；
/// 若为 Maker 0 手续费且返回合法 `commissionAsset` 则保留 `Some(0)`，若各笔成交扣费币种不一致则手续费返回 `(None, None)`（Fail-Closed 防跨币种混加）。
pub(crate) fn extract_binance_fills_reported_fee_and_trades(
    resp: &Value,
) -> (Option<Decimal>, Option<String>, Vec<String>) {
    let Some(fills) = resp.get("fills").and_then(Value::as_array) else {
        return (None, None, Vec::new());
    };
    let mut total_fee = Decimal::ZERO;
    let mut common_asset: Option<String> = None;
    let mut fee_mixed_or_missing_asset = false;
    let mut saw_any_fill = false;
    let mut trade_ids = Vec::with_capacity(fills.len());
    for fill in fills {
        if let Some(tid) = fill
            .get("tradeId")
            .or_else(|| fill.get("id"))
            .and_then(|v| {
                v.as_i64()
                    .map(|n| n.to_string())
                    .or_else(|| v.as_u64().map(|n| n.to_string()))
                    .or_else(|| v.as_str().map(|s| s.trim().to_string()))
            })
            .filter(|s| !s.is_empty())
        {
            trade_ids.push(tid);
        }
        saw_any_fill = true;
        let fee = parse_json_decimal(fill.get("commission")).abs();
        let asset = fill
            .get("commissionAsset")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty());
        if fee <= Decimal::ZERO && asset.is_none() {
            continue;
        }
        let Some(asset_code) = asset else {
            fee_mixed_or_missing_asset = true;
            continue;
        };
        if let Some(ref existing) = common_asset {
            if existing != &asset_code {
                fee_mixed_or_missing_asset = true;
            }
        } else {
            common_asset = Some(asset_code);
        }
        total_fee += fee;
    }
    if fee_mixed_or_missing_asset {
        return (None, None, trade_ids);
    }
    match common_asset {
        Some(asset) if saw_any_fill => (Some(total_fee), Some(asset), trade_ids),
        _ => (None, None, trade_ids),
    }
}

fn parse_binance_place_response(
    req: &OrderRequest,
    resp: &Value,
) -> std::result::Result<(String, Decimal, Decimal, bool), VenuePlaceError> {
    if let Some(code) = resp.get("code").and_then(Value::as_i64) {
        if matches!(code, -1007 | -1006 | -1001) {
            return Err(VenuePlaceError::ambiguous(anyhow!(
                "Binance gateway/transport uncertain state [{}]: {}",
                code,
                resp
            )));
        }
        if code < 0 {
            return Err(VenuePlaceError::rejected(anyhow!(
                "Binance order rejected [{}]: {}",
                code,
                resp
            )));
        }
    }
    let order_id = resp["orderId"]
        .as_i64()
        .map(|id| id.to_string())
        .unwrap_or_else(|| "binance-live".to_string());
    let executed_qty = parse_json_decimal(resp.get("executedQty"));
    let auth_avg_px = extract_binance_authoritative_fill_price(resp, executed_qty);
    if req.order_type == OrderType::PostOnly {
        let maker_px = if auth_avg_px > Decimal::ZERO {
            auth_avg_px
        } else {
            req.limit_price.unwrap_or(Decimal::ZERO)
        };
        return Ok((order_id, executed_qty, maker_px, true));
    }
    let status = resp.get("status").and_then(Value::as_str).unwrap_or_default();
    let is_terminal = is_binance_terminal_order_status(status);
    let is_sync_settled =
        is_terminal && (executed_qty == Decimal::ZERO || auth_avg_px > Decimal::ZERO);
    Ok((order_id, executed_qty, auth_avg_px, is_sync_settled))
}

fn parse_binance_order_progress(
    req: &OrderRequest,
    resp: &Value,
    fallback_id: &str,
    allow_not_found_zero: bool,
    within_archive_lag: bool,
) -> Result<MakerOrderProgress> {
    if let Some(code) = resp.get("code").and_then(Value::as_i64) {
        if allow_not_found_zero && code == -2013 {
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
        anyhow::bail!("Binance query error [{}]: {}", code, resp);
    }
    let ord_id = resp["orderId"]
        .as_i64()
        .map(|id| id.to_string())
        .unwrap_or_else(|| fallback_id.to_string());
    let filled = parse_json_decimal(resp.get("executedQty"));
    let status = resp["status"].as_str().unwrap_or_default();
    let is_terminal = is_binance_terminal_order_status(status);
    let auth_avg_px = extract_binance_authoritative_fill_price(resp, filled);
    let avg_px = if auth_avg_px > Decimal::ZERO {
        auth_avg_px
    } else if is_terminal && filled > Decimal::ZERO && req.order_type == OrderType::PostOnly {
        req.limit_price.unwrap_or(Decimal::ZERO)
    } else {
        Decimal::ZERO
    };
    let (reported_fee, reported_fee_asset, trade_ids) =
        extract_binance_fills_reported_fee_and_trades(resp);
    let venue_updated_at_ms = crate::execution::venues::extract_venue_order_updated_at_ms(resp);
    Ok(MakerOrderProgress {
        exchange_order_id: ord_id,
        filled_qty: filled,
        avg_fill_price: avg_px,
        is_terminal,
        reported_fee,
        reported_fee_asset,
        trade_ids,
        venue_updated_at_ms,
    })
}

/// 当订单查询尚未回填 `avgPrice`/`cumQuote` 或缺少扣费币种明细时，按 `orderId` 拉取 `userTrades`/`myTrades` 计算精确逐笔成交 VWAP、权威手续费与成交单号列表。
async fn fetch_binance_order_trades_summary(
    client: &Client,
    base_url: &str,
    instrument: InstrumentType,
    symbol: &str,
    order_id: &str,
    offset_ms: i64,
    creds: (&str, &str),
) -> Option<(Decimal, Option<Decimal>, Option<String>, Vec<String>)> {
    if order_id.parse::<i64>().is_err() {
        return None;
    }
    let (api_key, secret) = creds;
    let trades_path = match instrument {
        InstrumentType::Perp => "/fapi/v1/userTrades",
        InstrumentType::Spot => "/api/v3/myTrades",
    };
    let ts = Utc::now().timestamp_millis() + offset_ms;
    let query = format!(
        "symbol={}&orderId={}&recvWindow=5000&timestamp={}",
        symbol, order_id, ts
    );
    let sig = sign_binance_query(secret, &query);
    let url = format!("{}{}?{}&signature={}", base_url, trades_path, query, sig);
    let resp: Value = client
        .get(&url)
        .header("X-MBX-APIKEY", api_key)
        .send()
        .await
        .ok()?
        .json()
        .await
        .ok()?;
    let trades = resp.as_array()?;
    let mut total_notional = Decimal::ZERO;
    let mut total_qty = Decimal::ZERO;
    let mut total_fee = Decimal::ZERO;
    let mut common_asset: Option<String> = None;
    let mut mixed_asset = false;
    let mut trade_ids = Vec::with_capacity(trades.len());
    for trade in trades {
        let px = parse_json_decimal(trade.get("price"));
        let qty = parse_json_decimal(trade.get("qty"));
        if px > Decimal::ZERO && qty > Decimal::ZERO {
            total_notional += px * qty;
            total_qty += qty;
            if let Some(tid) = trade
                .get("id")
                .or_else(|| trade.get("tradeId"))
                .and_then(|v| {
                    v.as_i64()
                        .map(|n| n.to_string())
                        .or_else(|| {
                            v.as_str()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(String::from)
                        })
                })
            {
                if !trade_ids.contains(&tid) {
                    trade_ids.push(tid);
                }
            }
        }
        let fee = parse_json_decimal(trade.get("commission")).abs();
        let asset = trade
            .get("commissionAsset")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty());
        if let Some(a) = asset {
            if let Some(ref ex) = common_asset {
                if ex != &a {
                    mixed_asset = true;
                }
            } else {
                common_asset = Some(a);
            }
            total_fee += fee;
        } else if fee > Decimal::ZERO {
            mixed_asset = true;
        }
    }
    if total_qty <= Decimal::ZERO {
        return None;
    }
    let (fee_opt, asset_opt) = match common_asset {
        Some(a) if !mixed_asset => (Some(total_fee), Some(a)),
        _ => (None, None),
    };
    Some(((total_notional / total_qty), fee_opt, asset_opt, trade_ids))
}

/// 按 `orderId` 查询或撤销 Binance 挂单并返回最新成交进度（撤单遇到 `-2011` 自动紧跟 `GET` 查回已成终态，绝不伪造 `is_terminal`）。
pub async fn binance_order_lifecycle(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    ws_trade: &WsTradeGateway,
    req: &OrderRequest,
    order_id: &str,
    is_cancel: bool,
) -> Result<MakerOrderProgress> {
    let mut use_rest_delete = is_cancel;
    if is_cancel
        && !vault.has_active_scoped_account(ExchangeId::Binance)
        && ws_trade
            .try_cancel_order(req, order_id)
            .await
            .is_some_and(|r| r.is_ok())
    {
        use_rest_delete = false;
    }
    let creds = vault.get();
    let api_key = creds.binance_key.as_deref().context("missing BINANCE_API_KEY")?;
    let secret = creds
        .binance_secret
        .as_deref()
        .context("missing BINANCE_API_SECRET")?;
    let (base_url, path) = resolve_binance_rest_endpoint(
        cfg,
        req.instrument,
        vault.active_is_testnet(ExchangeId::Binance),
    );
    let symbol = to_exchange_symbol(ExchangeId::Binance, &req.symbol, req.instrument);
    let offset_ms = vault.active_clock_offset_ms(ExchangeId::Binance);

    if use_rest_delete {
        let ts_del = Utc::now().timestamp_millis() + offset_ms;
        let del_query = format!(
            "symbol={}&orderId={}&recvWindow=5000&timestamp={}",
            symbol, order_id, ts_del
        );
        let del_sig = sign_binance_query(secret, &del_query);
        let del_url = format!("{}{}?{}&signature={}", base_url, path, del_query, del_sig);
        let del_resp: Value = client
            .delete(&del_url)
            .header("X-MBX-APIKEY", api_key)
            .send()
            .await?
            .json()
            .await?;
        // 若 DELETE 已直接返回合法的终态订单详情（无错误码），直接返回真实状态；若返回 -2011（可能刚满额成交），紧跟 GET 查单
        if del_resp.get("code").is_none() {
            if let Ok(mut prog) =
                parse_binance_order_progress(req, &del_resp, order_id, false, false)
            {
                if prog.filled_qty > Decimal::ZERO
                    && (prog.trade_ids.is_empty()
                        || prog.avg_fill_price <= Decimal::ZERO
                        || prog.reported_fee_asset.is_none())
                {
                    if let Some((vwap, fee_opt, asset_opt, tids)) = fetch_binance_order_trades_summary(
                        client,
                        &base_url,
                        req.instrument,
                        &symbol,
                        &prog.exchange_order_id,
                        offset_ms,
                        (api_key, secret),
                    )
                    .await
                    {
                        if prog.avg_fill_price <= Decimal::ZERO {
                            prog.avg_fill_price = vwap;
                        }
                        if prog.reported_fee.is_none() {
                            prog.reported_fee = fee_opt;
                        }
                        if prog.reported_fee_asset.is_none() {
                            prog.reported_fee_asset = asset_opt;
                        }
                        for tid in tids {
                            if !prog.trade_ids.contains(&tid) {
                                prog.trade_ids.push(tid);
                            }
                        }
                    }
                }
                crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
                if prog.is_terminal {
                    return Ok(prog);
                }
            }
        }
    }

    let ts_q = Utc::now().timestamp_millis() + offset_ms;
    let query = format!(
        "symbol={}&orderId={}&recvWindow=5000&timestamp={}",
        symbol, order_id, ts_q
    );
    let sig = sign_binance_query(secret, &query);
    let url = format!("{}{}?{}&signature={}", base_url, path, query, sig);
    let resp: Value = client
        .get(&url)
        .header("X-MBX-APIKEY", api_key)
        .send()
        .await?
        .json()
        .await?;
    let mut prog = parse_binance_order_progress(req, &resp, order_id, false, false)?;
    if prog.filled_qty > Decimal::ZERO
        && (prog.trade_ids.is_empty()
            || (req.order_type != OrderType::PostOnly && prog.avg_fill_price <= Decimal::ZERO)
            || prog.reported_fee_asset.is_none())
    {
        if let Some((vwap, fee_opt, asset_opt, tids)) = fetch_binance_order_trades_summary(
            client,
            &base_url,
            req.instrument,
            &symbol,
            &prog.exchange_order_id,
            offset_ms,
            (api_key, secret),
        )
        .await
        {
            if prog.avg_fill_price <= Decimal::ZERO {
                prog.avg_fill_price = vwap;
            }
            if prog.reported_fee.is_none() {
                prog.reported_fee = fee_opt;
            }
            if prog.reported_fee_asset.is_none() {
                prog.reported_fee_asset = asset_opt;
            }
            for tid in tids {
                if !prog.trade_ids.contains(&tid) {
                    prog.trade_ids.push(tid);
                }
            }
        }
    }
    crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
    Ok(prog)
}

/// 凭幂等 `origClientOrderId` 向 Binance 反查超时状态未知订单；发单 `< 10s` 归档延迟保护窗内遇 `-2013` 严格保持 `is_terminal = false`（`Ambiguous`）。
pub async fn reconcile_binance_by_client_id_at(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
    sent_at_ms: i64,
) -> Result<MakerOrderProgress> {
    let creds = vault.get();
    let api_key = creds.binance_key.as_deref().context("missing BINANCE_API_KEY")?;
    let secret = creds
        .binance_secret
        .as_deref()
        .context("missing BINANCE_API_SECRET")?;
    let (base_url, path) = resolve_binance_rest_endpoint(
        cfg,
        req.instrument,
        vault.active_is_testnet(ExchangeId::Binance),
    );
    let symbol = to_exchange_symbol(ExchangeId::Binance, &req.symbol, req.instrument);
    let offset_ms = vault.active_clock_offset_ms(ExchangeId::Binance);
    let ts = Utc::now().timestamp_millis() + offset_ms;
    let query = format!(
        "symbol={}&origClientOrderId={}&recvWindow=5000&timestamp={}",
        symbol, req.client_order_id, ts
    );
    let sig = sign_binance_query(secret, &query);
    let url = format!("{}{}?{}&signature={}", base_url, path, query, sig);
    let resp: Value = client
        .get(&url)
        .header("X-MBX-APIKEY", api_key)
        .send()
        .await?
        .json()
        .await?;
    let within_lag = is_within_order_archive_lag_window(sent_at_ms, Utc::now().timestamp_millis());
    let mut prog =
        parse_binance_order_progress(req, &resp, &req.client_order_id, true, within_lag)?;
    if prog.filled_qty > Decimal::ZERO
        && (prog.trade_ids.is_empty()
            || (req.order_type != OrderType::PostOnly && prog.avg_fill_price <= Decimal::ZERO)
            || prog.reported_fee_asset.is_none())
    {
        if let Some((vwap, fee_opt, asset_opt, tids)) = fetch_binance_order_trades_summary(
            client,
            &base_url,
            req.instrument,
            &symbol,
            &prog.exchange_order_id,
            offset_ms,
            (api_key, secret),
        )
        .await
        {
            if prog.avg_fill_price <= Decimal::ZERO {
                prog.avg_fill_price = vwap;
            }
            if prog.reported_fee.is_none() {
                prog.reported_fee = fee_opt;
            }
            if prog.reported_fee_asset.is_none() {
                prog.reported_fee_asset = asset_opt;
            }
            for tid in tids {
                if !prog.trade_ids.contains(&tid) {
                    prog.trade_ids.push(tid);
                }
            }
        }
    }
    crate::execution::venues::enforce_non_zero_fill_price_terminal_guard(req, &mut prog);
    Ok(prog)
}

/// 解析 Binance 现货 `/api/v3/account` 返回的可用与冻结资产余额。
pub fn parse_binance_spot_balances(resp: &Value, out: &mut HashMap<String, Decimal>) {
    let Some(items) = resp.get("balances").and_then(Value::as_array) else {
        return;
    };
    for item in items {
        let Some(asset) = item.get("asset").and_then(Value::as_str) else {
            continue;
        };
        let total = parse_json_decimal(item.get("free")) + parse_json_decimal(item.get("locked"));
        accumulate_positive_balance(out, asset, total);
    }
}

/// 解析 Binance U 本位合约 `/fapi/v2/balance` 返回的合约钱包余额。
pub fn parse_binance_futures_balances(resp: &Value, out: &mut HashMap<String, Decimal>) {
    let Some(items) = resp.as_array() else {
        return;
    };
    for item in items {
        let Some(asset) = item.get("asset").and_then(Value::as_str) else {
            continue;
        };
        let total =
            parse_json_decimal(item.get("balance")) + parse_json_decimal(item.get("crossUnPnl"));
        accumulate_positive_balance(out, asset, total);
    }
}

/// 从 Binance `/fapi/v2/balance` 精确拆解不含未实现盈亏 `crossUnPnl` 的合约已实现钱包现金余额（`perp_wallet_balance_usd`）与含浮盈总权益（`perp_equity_usd`）。
pub fn parse_binance_futures_cash_and_equity_usd(resp: &Value) -> Option<(Decimal, Decimal)> {
    let items = resp.as_array()?;
    let mut cash_usd = Decimal::ZERO;
    let mut equity_usd = Decimal::ZERO;
    for item in items {
        let Some(asset) = item.get("asset").and_then(Value::as_str) else {
            continue;
        };
        if matches!(
            asset.trim().to_ascii_uppercase().as_str(),
            "USDT" | "USDC" | "FDUSD" | "BUSD" | "USD"
        ) {
            let bal = parse_json_decimal(item.get("balance"));
            let upnl = parse_json_decimal(item.get("crossUnPnl"));
            cash_usd += bal;
            equity_usd += bal + upnl;
        }
    }
    Some((cash_usd, equity_usd))
}
