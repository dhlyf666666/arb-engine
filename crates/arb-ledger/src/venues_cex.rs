//! 中心化交易所（Binance / OKX / Bybit / AstralX / Hotcoin）实盘订单、成交与持仓同步及解析器。

use super::*;
use arb_venues::catalog::{
    default_astralx_perp_contract_multiplier, okx_swap_contract_ct_val_ssot,
};
use arb_venues::execution::venues::hotcoin::format_hotcoin_timestamp;

// ======================= 2. Binance U本位合约 + 现货 订单 / 成交 / 仓位同步 =======================

/// 发送不泄露签名查询串 URL 的 GET 请求（剥离 `reqwest::Error` 中的完整 URL，杜绝日志泄露 `signature` 或 `AccessKeyId`）。
async fn send_redacted_get(req: reqwest::RequestBuilder, label: &str) -> anyhow::Result<reqwest::Response> {
    req.send()
        .await
        .map_err(|e| anyhow::anyhow!("{} transport error: {}", label, e.without_url()))
}

/// 委托 `arb-venues::catalog` 全局单一事实源（SSOT）解析 OKX 永续单张面值 `ctVal`；未知未收录币种严格故障闭合返回 `Err`，绝不猜测 `1.0`。
fn resolve_okx_ct_val_ssot_checked(symbol: &str, item_opt: Option<&Value>) -> anyhow::Result<Decimal> {
    if let Some(v) = item_opt.and_then(|it| it.get("ctVal")) {
        let parsed = parse_json_decimal(Some(v));
        if parsed > Decimal::ZERO {
            return Ok(parsed);
        }
    }
    okx_swap_contract_ct_val_ssot(None, symbol)
}

pub async fn binance_get_json(
    client: &Client,
    base_url: &str,
    path: &str,
    extra_query: &str,
    q: &WalletBalanceQuery<'_>,
) -> anyhow::Result<Value> {
    let ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
    let qs = if extra_query.is_empty() {
        format!("recvWindow={}&timestamp={}", LEDGER_RECV_WINDOW_MS, ts)
    } else {
        format!(
            "{}&recvWindow={}&timestamp={}",
            extra_query, LEDGER_RECV_WINDOW_MS, ts
        )
    };
    let sig = sign_binance_query(q.api_secret.trim(), &qs);
    let url = format!("{}{}?{}&signature={}", base_url, path, qs, sig);
    let resp = send_redacted_get(
        client.get(&url).header("X-MBX-APIKEY", q.api_key.trim()),
        path,
    )
    .await?;
    let status = resp.status();
    let txt = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let (_, msg) = extract_exchange_api_error(status, &txt);
        anyhow::bail!("Binance {} failed: {}", path, msg);
    }
    Ok(serde_json::from_str(&txt)?)
}

pub(crate) async fn pull_binance_account_ledger(
    client: &Client,
    q: &ExchangeLedgerQuery<'_>,
) -> anyhow::Result<(
    Vec<ExchangeSyncedPosition>,
    Vec<ExchangeSyncedOrder>,
    Vec<ExchangeSyncedTrade>,
)> {
    let perp_base = if q.wallet.is_testnet {
        "https://testnet.binancefuture.com"
    } else {
        "https://fapi.binance.com"
    };
    let spot_base = if q.wallet.is_testnet {
        "https://testnet.binance.vision"
    } else {
        "https://api.binance.com"
    };

    // 悲观故障闭合：合约仓位与挂单接口任一失败（如 429/502）必须整体返回 Err，严禁以空仓位数组伪装成功清空内存敞口！
    let (positions, p_orders, p_trades) =
        pull_binance_futures_slice(client, perp_base, q).await?;
    let mut order_map: HashMap<String, ExchangeSyncedOrder> = HashMap::new();
    let mut trade_map: HashMap<String, ExchangeSyncedTrade> = HashMap::new();
    for o in p_orders {
        order_map.insert(o.uid.clone(), o);
    }
    for t in p_trades {
        trade_map.insert(t.uid.clone(), t);
    }

    let (s_orders, s_trades) = pull_binance_spot_slice(client, spot_base, q).await?;
    for o in s_orders {
        order_map.insert(o.uid.clone(), o);
    }
    for t in s_trades {
        trade_map.insert(t.uid.clone(), t);
    }

    Ok((
        positions,
        order_map.into_values().collect(),
        trade_map.into_values().collect(),
    ))
}

fn push_unique_upper_symbol(list: &mut Vec<String>, raw: &str) {
    let clean = raw.trim().to_uppercase();
    if !clean.is_empty() && !list.contains(&clean) {
        list.push(clean);
    }
}

/// 从 Binance `/fapi/v1/income` 最近流水中提取活跃交易币对与各币对累计已结资金费。
fn collect_binance_income_funding_and_symbols(
    income_val: Option<&Value>,
    active_raw_syms: &mut Vec<String>,
) -> HashMap<String, Decimal> {
    let mut funding_by_sym: HashMap<String, Decimal> = HashMap::new();
    let Some(items) = income_val.and_then(Value::as_array) else {
        return funding_by_sym;
    };
    for it in items.iter().rev() {
        let Some(sym) = it.get("symbol").and_then(Value::as_str) else {
            continue;
        };
        push_unique_upper_symbol(active_raw_syms, sym);
        if it.get("incomeType").and_then(Value::as_str) == Some("FUNDING_FEE") {
            let norm = normalize_exchange_symbol(sym, "USDT");
            *funding_by_sym.entry(norm).or_insert(Decimal::ZERO) +=
                parse_json_decimal(it.get("income"));
        }
    }
    funding_by_sym
}

async fn pull_binance_futures_slice(
    client: &Client,
    perp_base: &str,
    q: &ExchangeLedgerQuery<'_>,
) -> anyhow::Result<(
    Vec<ExchangeSyncedPosition>,
    Vec<ExchangeSyncedOrder>,
    Vec<ExchangeSyncedTrade>,
)> {
    let (pos_res, open_res, income_res) = tokio::join!(
        binance_get_json(client, perp_base, "/fapi/v2/positionRisk", "", &q.wallet),
        binance_get_json(client, perp_base, "/fapi/v1/openOrders", "", &q.wallet),
        binance_get_json(client, perp_base, "/fapi/v1/income", "limit=100", &q.wallet),
    );
    let pos_json = pos_res?;
    let open_json = open_res?;
    let mut active_raw_syms: Vec<String> = Vec::new();
    let funding_by_sym =
        collect_binance_income_funding_and_symbols(income_res.ok().as_ref(), &mut active_raw_syms);

    let positions = parse_binance_futures_positions(q.account_id, &pos_json, &funding_by_sym);
    for p in &positions {
        push_unique_upper_symbol(
            &mut active_raw_syms,
            &to_exchange_symbol(ExchangeId::Binance, &p.symbol, InstrumentType::Perp),
        );
    }

    let mut orders = Vec::new();
    let open_parsed = parse_binance_orders(q.account_id, InstrumentType::Perp, &open_json);
    for o in &open_parsed {
        push_unique_upper_symbol(
            &mut active_raw_syms,
            &to_exchange_symbol(ExchangeId::Binance, &o.symbol, InstrumentType::Perp),
        );
    }
    orders.extend(open_parsed);
    for hint in q.hint_symbols {
        push_unique_upper_symbol(
            &mut active_raw_syms,
            &to_exchange_symbol(ExchangeId::Binance, hint, InstrumentType::Perp),
        );
    }
    active_raw_syms.truncate(MAX_BINANCE_ACTIVE_PERP_SYMBOLS);

    let mut trades = Vec::new();
    for raw_sym in &active_raw_syms {
        let qs = format!("symbol={}&limit=30", raw_sym);
        let (all_ord, usr_trd) = tokio::join!(
            binance_get_json(client, perp_base, "/fapi/v1/allOrders", &qs, &q.wallet),
            binance_get_json(client, perp_base, "/fapi/v1/userTrades", &qs, &q.wallet),
        );
        if let Ok(ord_json) = all_ord {
            orders.extend(parse_binance_orders(q.account_id, InstrumentType::Perp, &ord_json));
        }
        if let Ok(trd_json) = usr_trd {
            trades.extend(parse_binance_trades(q.account_id, InstrumentType::Perp, &trd_json));
        }
    }
    Ok((positions, orders, trades))
}

async fn pull_binance_spot_slice(
    client: &Client,
    spot_base: &str,
    q: &ExchangeLedgerQuery<'_>,
) -> anyhow::Result<(Vec<ExchangeSyncedOrder>, Vec<ExchangeSyncedTrade>)> {
    let open_json = binance_get_json(client, spot_base, "/api/v3/openOrders", "", &q.wallet).await?;
    let mut orders = parse_binance_orders(q.account_id, InstrumentType::Spot, &open_json);
    let mut spot_raw_syms: Vec<String> = Vec::new();
    for o in &orders {
        let raw = to_exchange_symbol(ExchangeId::Binance, &o.symbol, InstrumentType::Spot);
        if !spot_raw_syms.contains(&raw) {
            spot_raw_syms.push(raw);
        }
    }
    for asset in q.spot_assets {
        let up = asset.trim().to_uppercase();
        if matches!(up.as_str(), "USDT" | "USDC" | "FDUSD" | "BUSD" | "BNB") || up.is_empty() {
            continue;
        }
        let raw = format!("{}USDT", up);
        if !spot_raw_syms.contains(&raw) {
            spot_raw_syms.push(raw);
        }
    }
    spot_raw_syms.truncate(MAX_BINANCE_ACTIVE_SPOT_SYMBOLS);

    let mut trades = Vec::new();
    for raw_sym in &spot_raw_syms {
        let qs = format!("symbol={}&limit=20", raw_sym);
        let (all_ord, usr_trd) = tokio::join!(
            binance_get_json(client, spot_base, "/api/v3/allOrders", &qs, &q.wallet),
            binance_get_json(client, spot_base, "/api/v3/myTrades", &qs, &q.wallet),
        );
        if let Ok(ord_json) = all_ord {
            orders.extend(parse_binance_orders(
                q.account_id,
                InstrumentType::Spot,
                &ord_json,
            ));
        }
        if let Ok(trd_json) = usr_trd {
            trades.extend(parse_binance_trades(
                q.account_id,
                InstrumentType::Spot,
                &trd_json,
            ));
        }
    }
    Ok((orders, trades))
}

/// 解析 Binance U本位永续合约 `/fapi/v2/positionRisk` 非零实时持仓。
pub fn parse_binance_futures_positions(
    account_id: &str,
    arr: &Value,
    funding_by_sym: &HashMap<String, Decimal>,
) -> Vec<ExchangeSyncedPosition> {
    let Some(items) = arr.as_array() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items {
        let amt = parse_json_decimal(item.get("positionAmt"));
        if amt.abs() <= dec!(0.00000001) {
            continue;
        }
        let Some(raw_sym) = item.get("symbol").and_then(Value::as_str) else {
            continue;
        };
        let symbol = normalize_exchange_symbol(raw_sym, "USDT");
        let direction = if amt > Decimal::ZERO { "LONG" } else { "SHORT" }.to_string();
        let qty = amt.abs();
        let entry_px = parse_json_decimal(item.get("entryPrice"));
        let mark_px = parse_json_decimal(item.get("markPrice"));
        let notional_raw = parse_json_decimal(item.get("notional")).abs();
        let notional_usd = if notional_raw > Decimal::ZERO {
            notional_raw
        } else {
            qty * mark_px
        };
        let liq_raw = parse_json_decimal(item.get("liquidationPrice"));
        let leverage = parse_json_decimal(item.get("leverage")).max(Decimal::ONE);
        let margin_mode = item
            .get("marginType")
            .and_then(Value::as_str)
            .unwrap_or("cross")
            .to_lowercase();
        let margin_used = if leverage > Decimal::ZERO {
            (notional_usd / leverage).round_dp(4)
        } else {
            Decimal::ZERO
        };
        let updated_ms = parse_json_i64(item.get("updateTime")).max(Utc::now().timestamp_millis());
        out.push(ExchangeSyncedPosition {
            uid: format!("{}:binance:{}:{}", account_id, symbol, direction),
            account_id: account_id.to_string(),
            exchange: ExchangeId::Binance,
            symbol: symbol.clone(),
            instrument: InstrumentType::Perp,
            direction,
            quantity: qty,
            notional_usd: notional_usd.round_dp(4),
            entry_price: entry_px,
            mark_price: mark_px,
            liquidation_price: (liq_raw > Decimal::ZERO).then_some(liq_raw),
            unrealized_pnl_usd: parse_json_decimal(item.get("unRealizedProfit")).round_dp(4),
            cumulative_funding_usd: funding_by_sym
                .get(&symbol)
                .copied()
                .unwrap_or(Decimal::ZERO)
                .round_dp(4),
            leverage,
            margin_mode,
            margin_used_usd: margin_used,
            updated_at_ms: updated_ms,
        });
    }
    out
}

/// 解析 Binance 现货或 U本位永续合约委托订单数组。
pub fn parse_binance_orders(
    account_id: &str,
    instrument: InstrumentType,
    arr: &Value,
) -> Vec<ExchangeSyncedOrder> {
    let Some(items) = arr.as_array() else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            // 严格过滤掉 Bybit `/v5/execution/list` 混入的 Funding / AdlTrade / BustTrade 非撮合成交流水
            if let Some(exec_type) = item.get("execType").and_then(Value::as_str) {
                if !exec_type.is_empty() && !exec_type.eq_ignore_ascii_case("Trade") {
                    return None;
                }
            }
            let raw_sym = item.get("symbol").and_then(Value::as_str)?;
            let oid = parse_json_id_str(item.get("orderId"));
            if oid.is_empty() {
                return None;
            }
            let symbol = normalize_exchange_symbol(raw_sym, "USDT");
            let side = match item.get("side").and_then(Value::as_str).unwrap_or("BUY") {
                "SELL" | "sell" => Side::Sell,
                _ => Side::Buy,
            };
            let raw_status = item.get("status").and_then(Value::as_str).unwrap_or("NEW");
            let status = if raw_status.eq_ignore_ascii_case("NEW") {
                "OPEN".to_string()
            } else {
                raw_status.to_uppercase()
            };
            let px = parse_json_decimal(item.get("price"));
            let orig_qty = parse_json_decimal(item.get("origQty"));
            let exec_qty = parse_json_decimal(item.get("executedQty"));
            let cum_quote = parse_json_decimal(
                item.get("cumQuote")
                    .or_else(|| item.get("cummulativeQuoteQty")),
            );
            let avg_raw = parse_json_decimal(item.get("avgPrice"));
            let avg_px = if avg_raw > Decimal::ZERO {
                avg_raw
            } else if exec_qty > Decimal::ZERO && cum_quote > Decimal::ZERO {
                (cum_quote / exec_qty).round_dp(6)
            } else {
                Decimal::ZERO
            };
            let notional = if cum_quote > Decimal::ZERO {
                cum_quote
            } else {
                orig_qty * px
            };
            let created_ms = parse_json_i64(item.get("time"));
            let updated_ms = parse_json_i64(item.get("updateTime")).max(created_ms);
            Some(ExchangeSyncedOrder {
                uid: format!("binance:{}:{}", instrument.as_str(), oid),
                account_id: account_id.to_string(),
                exchange: ExchangeId::Binance,
                symbol,
                instrument,
                order_id: oid,
                client_order_id: parse_json_id_str(item.get("clientOrderId")),
                side,
                order_type: item
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("LIMIT")
                    .to_uppercase(),
                status,
                price: px,
                avg_fill_price: avg_px,
                orig_qty,
                executed_qty: exec_qty,
                notional_usd: notional.round_dp(4),
                reduce_only: item
                    .get("reduceOnly")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                created_at_ms: created_ms,
                updated_at_ms: updated_ms,
            })
        })
        .collect()
}

/// 解析 Binance 现货 `/api/v3/myTrades` 或 U本位合约 `/fapi/v1/userTrades` 成交明细。
pub fn parse_binance_trades(
    account_id: &str,
    instrument: InstrumentType,
    arr: &Value,
) -> Vec<ExchangeSyncedTrade> {
    let Some(items) = arr.as_array() else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            // 严格过滤掉 Bybit `/v5/execution/list` 混入的 Funding / AdlTrade / BustTrade 非撮合成交流水
            if let Some(exec_type) = item.get("execType").and_then(Value::as_str) {
                if !exec_type.is_empty() && !exec_type.eq_ignore_ascii_case("Trade") {
                    return None;
                }
            }
            let raw_sym = item.get("symbol").and_then(Value::as_str)?;
            let tid = parse_json_id_str(item.get("id"));
            if tid.is_empty() {
                return None;
            }
            let side = if let Some(s) = item.get("side").and_then(Value::as_str) {
                if s.eq_ignore_ascii_case("SELL") {
                    Side::Sell
                } else {
                    Side::Buy
                }
            } else if item.get("isBuyer").or_else(|| item.get("buyer")).and_then(Value::as_bool)
                == Some(false)
            {
                Side::Sell
            } else {
                Side::Buy
            };
            let is_maker = item
                .get("maker")
                .or_else(|| item.get("isMaker"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let px = parse_json_decimal(item.get("price"));
            let qty = parse_json_decimal(item.get("qty"));
            let quote_raw = parse_json_decimal(item.get("quoteQty"));
            let quote_usd = if quote_raw > Decimal::ZERO {
                quote_raw
            } else {
                px * qty
            };
            Some(ExchangeSyncedTrade {
                uid: format!("binance:{}:{}", instrument.as_str(), tid),
                account_id: account_id.to_string(),
                exchange: ExchangeId::Binance,
                symbol: normalize_exchange_symbol(raw_sym, "USDT"),
                instrument,
                trade_id: tid,
                order_id: parse_json_id_str(item.get("orderId")),
                side,
                role: if is_maker { "MAKER" } else { "TAKER" }.to_string(),
                price: px,
                qty,
                quote_qty_usd: quote_usd.round_dp(4),
                fee: parse_json_decimal(item.get("commission")).round_dp(6),
                fee_asset: item
                    .get("commissionAsset")
                    .and_then(Value::as_str)
                    .unwrap_or("USDT")
                    .to_uppercase(),
                realized_pnl_usd: parse_json_decimal(item.get("realizedPnl")).round_dp(4),
                timestamp_ms: parse_json_i64(item.get("time")),
            })
        })
        .collect()
}

// ======================= 3. OKX V5 订单 / 成交 / 仓位同步 =======================

pub async fn okx_get_json(client: &Client, path: &str, q: &WalletBalanceQuery<'_>) -> anyhow::Result<Value> {
    let adjusted = Utc::now() + chrono::Duration::milliseconds(q.clock_offset_ms);
    let iso_ts = adjusted.to_rfc3339_opts(SecondsFormat::Millis, true);
    let sig = sign_okx_request(q.api_secret.trim(), &iso_ts, "GET", path, "");
    let mut req = client
        .get(format!("https://www.okx.com{}", path))
        .header("OK-ACCESS-KEY", q.api_key.trim())
        .header("OK-ACCESS-SIGN", sig)
        .header("OK-ACCESS-TIMESTAMP", &iso_ts)
        .header("OK-ACCESS-PASSPHRASE", q.passphrase.trim());
    if q.is_testnet {
        req = req.header("x-simulated-trading", "1");
    }
    let resp = req.send().await?;
    let status = resp.status();
    let txt = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let (_, msg) = extract_exchange_api_error(status, &txt);
        anyhow::bail!("OKX {} failed: {}", path, msg);
    }
    let val: Value = serde_json::from_str(&txt)?;
    if val.get("code").and_then(Value::as_str) != Some("0") {
        let (_, msg) = extract_exchange_api_error(status, &txt);
        anyhow::bail!("OKX {} rejected: {}", path, msg);
    }
    Ok(val)
}

pub(crate) async fn pull_okx_account_ledger(
    client: &Client,
    q: &ExchangeLedgerQuery<'_>,
) -> anyhow::Result<(
    Vec<ExchangeSyncedPosition>,
    Vec<ExchangeSyncedOrder>,
    Vec<ExchangeSyncedTrade>,
)> {
    let (pos_res, pend_res, hist_swap, hist_spot, fills_res) = tokio::join!(
        okx_get_json(client, "/api/v5/account/positions", &q.wallet),
        okx_get_json(client, "/api/v5/trade/orders-pending", &q.wallet),
        okx_get_json(client, "/api/v5/trade/orders-history?instType=SWAP&limit=40", &q.wallet),
        okx_get_json(client, "/api/v5/trade/orders-history?instType=SPOT&limit=30", &q.wallet),
        okx_get_json(client, "/api/v5/trade/fills?limit=60", &q.wallet),
    );
    let positions = parse_okx_positions_checked(q.account_id, &pos_res?)?;
    let pend_json = pend_res?;
    let mut order_map: HashMap<String, ExchangeSyncedOrder> = HashMap::new();
    for v in [hist_swap.ok(), hist_spot.ok(), Some(pend_json)]
        .into_iter()
        .flatten()
    {
        for o in parse_okx_orders_checked(q.account_id, &v)? {
            order_map.insert(o.uid.clone(), o);
        }
    }
    let trades = match fills_res {
        Ok(v) => parse_okx_fills_checked(q.account_id, &v)?,
        Err(_) => Vec::new(),
    };
    Ok((positions, order_map.into_values().collect(), trades))
}

/// 解析 OKX `/api/v5/account/positions` 实时合约持仓（遇到未知未收录 `ctVal` 时跳过该异常条目；实盘同步主路径使用 `parse_okx_positions_checked` 故障闭合）。
pub fn parse_okx_positions(account_id: &str, resp: &Value) -> Vec<ExchangeSyncedPosition> {
    parse_okx_positions_inner(account_id, resp, false).unwrap_or_default()
}

/// 解析 OKX `/api/v5/account/positions` 实时合约持仓（未知 `ctVal` 时严格返回 `Err` 触发 `sync_ok = false`）。
pub fn parse_okx_positions_checked(
    account_id: &str,
    resp: &Value,
) -> anyhow::Result<Vec<ExchangeSyncedPosition>> {
    parse_okx_positions_inner(account_id, resp, true)
}

fn parse_okx_positions_inner(
    account_id: &str,
    resp: &Value,
    strict_ct_val: bool,
) -> anyhow::Result<Vec<ExchangeSyncedPosition>> {
    let Some(items) = resp.get("data").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for item in items {
        let pos_raw = parse_json_decimal(item.get("pos"));
        if pos_raw.abs() <= dec!(0.0000001) {
            continue;
        }
        let Some(inst_id) = item.get("instId").and_then(Value::as_str) else {
            continue;
        };
        let pos_side = item.get("posSide").and_then(Value::as_str).unwrap_or("net");
        let direction = if pos_side.eq_ignore_ascii_case("short")
            || (pos_side.eq_ignore_ascii_case("net") && pos_raw < Decimal::ZERO)
        {
            "SHORT"
        } else {
            "LONG"
        }
        .to_string();
        let symbol = normalize_exchange_symbol(inst_id, "USDT");
        let ct_val = match resolve_okx_ct_val_ssot_checked(&symbol, Some(item)) {
            Ok(v) => v,
            Err(err) if strict_ct_val => return Err(err),
            Err(_) => continue,
        };
        let qty = (pos_raw.abs() * ct_val).normalize();
        let mark_px = parse_json_decimal(item.get("markPx"));
        let notional = parse_json_decimal(item.get("notionalUsd")).abs();
        let liq_raw = parse_json_decimal(item.get("liqPx"));
        out.push(ExchangeSyncedPosition {
            uid: format!("{}:okx:{}:{}", account_id, symbol, direction),
            account_id: account_id.to_string(),
            exchange: ExchangeId::Okx,
            symbol,
            instrument: InstrumentType::Perp,
            direction,
            quantity: qty,
            notional_usd: (if notional > Decimal::ZERO { notional } else { qty * mark_px })
                .round_dp(4),
            entry_price: parse_json_decimal(item.get("avgPx")),
            mark_price: mark_px,
            liquidation_price: (liq_raw > Decimal::ZERO).then_some(liq_raw),
            unrealized_pnl_usd: parse_json_decimal(item.get("upl")).round_dp(4),
            cumulative_funding_usd: Decimal::ZERO,
            leverage: parse_json_decimal(item.get("lever")).max(Decimal::ONE),
            margin_mode: item
                .get("mgnMode")
                .and_then(Value::as_str)
                .unwrap_or("cross")
                .to_lowercase(),
            margin_used_usd: parse_json_decimal(item.get("margin").or_else(|| item.get("imr")))
                .round_dp(4),
            updated_at_ms: parse_json_i64(item.get("uTime")).max(Utc::now().timestamp_millis()),
        });
    }
    Ok(out)
}

/// 解析 OKX V5 当前挂单与历史委托订单。
pub fn parse_okx_orders(account_id: &str, resp: &Value) -> Vec<ExchangeSyncedOrder> {
    parse_okx_orders_inner(account_id, resp, false).unwrap_or_default()
}

/// 解析 OKX V5 委托订单（遇到未知永续 `ctVal` 时故障闭合返回 `Err`）。
pub fn parse_okx_orders_checked(
    account_id: &str,
    resp: &Value,
) -> anyhow::Result<Vec<ExchangeSyncedOrder>> {
    parse_okx_orders_inner(account_id, resp, true)
}

fn parse_okx_orders_inner(
    account_id: &str,
    resp: &Value,
    strict_ct_val: bool,
) -> anyhow::Result<Vec<ExchangeSyncedOrder>> {
    let Some(items) = resp.get("data").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Some(inst_id) = item.get("instId").and_then(Value::as_str) else {
            continue;
        };
        let oid = parse_json_id_str(item.get("ordId"));
        if oid.is_empty() {
            continue;
        }
        let inst_type = item.get("instType").and_then(Value::as_str).unwrap_or("SWAP");
        let instrument = if inst_type.eq_ignore_ascii_case("SPOT") {
            InstrumentType::Spot
        } else {
            InstrumentType::Perp
        };
        let side = if item
            .get("side")
            .and_then(Value::as_str)
            .is_some_and(|s| s.eq_ignore_ascii_case("sell"))
        {
            Side::Sell
        } else {
            Side::Buy
        };
        let status = match item.get("state").and_then(Value::as_str).unwrap_or("live") {
            "live" => "OPEN",
            "partially_filled" => "PARTIALLY_FILLED",
            "filled" => "FILLED",
            _ => "CANCELED",
        };
        let symbol = normalize_exchange_symbol(inst_id, "USDT");
        let ct_val = if instrument == InstrumentType::Perp {
            match resolve_okx_ct_val_ssot_checked(&symbol, Some(item)) {
                Ok(v) => v,
                Err(err) if strict_ct_val => return Err(err),
                Err(_) => continue,
            }
        } else {
            Decimal::ONE
        };
        let px = parse_json_decimal(item.get("px"));
        let avg_px = parse_json_decimal(item.get("avgPx"));
        let orig_qty = (parse_json_decimal(item.get("sz")) * ct_val).normalize();
        let exec_qty = (parse_json_decimal(item.get("accFillSz")) * ct_val).normalize();
        let ref_px = if avg_px > Decimal::ZERO { avg_px } else { px };
        let ref_qty = if exec_qty > Decimal::ZERO { exec_qty } else { orig_qty };
        let c_time = parse_json_i64(item.get("cTime"));
        out.push(ExchangeSyncedOrder {
            uid: format!("okx:{}:{}", instrument.as_str(), oid),
            account_id: account_id.to_string(),
            exchange: ExchangeId::Okx,
            symbol,
            instrument,
            order_id: oid,
            client_order_id: parse_json_id_str(item.get("clOrdId")),
            side,
            order_type: item
                .get("ordType")
                .and_then(Value::as_str)
                .unwrap_or("limit")
                .to_uppercase(),
            status: status.to_string(),
            price: px,
            avg_fill_price: avg_px,
            orig_qty,
            executed_qty: exec_qty,
            notional_usd: (ref_qty * ref_px).round_dp(4),
            reduce_only: item.get("reduceOnly").and_then(Value::as_str) == Some("true"),
            created_at_ms: c_time,
            updated_at_ms: parse_json_i64(item.get("uTime")).max(c_time),
        });
    }
    Ok(out)
}

/// 解析 OKX `/api/v5/trade/fills` 成交明细（OKX 原始手续费支出为负数，统一翻转为正数表示手续费支出）。
pub fn parse_okx_fills(account_id: &str, resp: &Value) -> Vec<ExchangeSyncedTrade> {
    parse_okx_fills_inner(account_id, resp, false).unwrap_or_default()
}

/// 解析 OKX `/api/v5/trade/fills` 成交明细（遇到未知永续 `ctVal` 时故障闭合返回 `Err`）。
pub fn parse_okx_fills_checked(
    account_id: &str,
    resp: &Value,
) -> anyhow::Result<Vec<ExchangeSyncedTrade>> {
    parse_okx_fills_inner(account_id, resp, true)
}

fn parse_okx_fills_inner(
    account_id: &str,
    resp: &Value,
    strict_ct_val: bool,
) -> anyhow::Result<Vec<ExchangeSyncedTrade>> {
    let Some(items) = resp.get("data").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Some(inst_id) = item.get("instId").and_then(Value::as_str) else {
            continue;
        };
        let tid = parse_json_id_str(item.get("tradeId"));
        if tid.is_empty() {
            continue;
        }
        let inst_type = item.get("instType").and_then(Value::as_str).unwrap_or("SWAP");
        let instrument = if inst_type.eq_ignore_ascii_case("SPOT") {
            InstrumentType::Spot
        } else {
            InstrumentType::Perp
        };
        let side = if item
            .get("side")
            .and_then(Value::as_str)
            .is_some_and(|s| s.eq_ignore_ascii_case("sell"))
        {
            Side::Sell
        } else {
            Side::Buy
        };
        let role = match item.get("execType").and_then(Value::as_str).unwrap_or("T") {
            "M" | "m" => "MAKER",
            _ => "TAKER",
        };
        let symbol = normalize_exchange_symbol(inst_id, "USDT");
        let ct_val = if instrument == InstrumentType::Perp {
            match resolve_okx_ct_val_ssot_checked(&symbol, Some(item)) {
                Ok(v) => v,
                Err(err) if strict_ct_val => return Err(err),
                Err(_) => continue,
            }
        } else {
            Decimal::ONE
        };
        let px = parse_json_decimal(item.get("fillPx"));
        let qty = (parse_json_decimal(item.get("fillSz")) * ct_val).normalize();
        let raw_fee = parse_json_decimal(item.get("fee"));
        out.push(ExchangeSyncedTrade {
            uid: format!("okx:{}:{}", instrument.as_str(), tid),
            account_id: account_id.to_string(),
            exchange: ExchangeId::Okx,
            symbol,
            instrument,
            trade_id: tid,
            order_id: parse_json_id_str(item.get("ordId")),
            side,
            role: role.to_string(),
            price: px,
            qty,
            quote_qty_usd: (px * qty).round_dp(4),
            fee: (-raw_fee).round_dp(6),
            fee_asset: item
                .get("feeCcy")
                .and_then(Value::as_str)
                .unwrap_or("USDT")
                .to_uppercase(),
            realized_pnl_usd: parse_json_decimal(item.get("fillPnl").or_else(|| item.get("pnl")))
                .round_dp(4),
            timestamp_ms: parse_json_i64(item.get("ts")),
        });
    }
    Ok(out)
}

// ======================= 4. Bybit V5 订单 / 成交 / 仓位同步 =======================

pub async fn bybit_get_json(
    client: &Client,
    base: &str,
    path: &str,
    query_str: &str,
    q: &WalletBalanceQuery<'_>,
) -> anyhow::Result<Value> {
    let ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
    let sig = sign_bybit_v5_request(
        q.api_secret.trim(),
        ts,
        q.api_key.trim(),
        LEDGER_RECV_WINDOW_MS,
        query_str,
    );
    let url = format!("{}{}?{}", base, path, query_str);
    let resp = send_redacted_get(
        client
            .get(&url)
            .header("X-BAPI-API-KEY", q.api_key.trim())
            .header("X-BAPI-SIGN", sig)
            .header("X-BAPI-TIMESTAMP", ts.to_string())
            .header("X-BAPI-RECV-WINDOW", LEDGER_RECV_WINDOW_MS.to_string()),
        path,
    )
    .await?;
    let status = resp.status();
    let txt = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let (_, msg) = extract_exchange_api_error(status, &txt);
        anyhow::bail!("Bybit {} failed: {}", path, msg);
    }
    let val: Value = serde_json::from_str(&txt)?;
    if val.get("retCode").and_then(Value::as_i64) != Some(0) {
        let (_, msg) = extract_exchange_api_error(status, &txt);
        anyhow::bail!("Bybit {} rejected: {}", path, msg);
    }
    Ok(val)
}

pub(crate) async fn pull_bybit_account_ledger(
    client: &Client,
    q: &ExchangeLedgerQuery<'_>,
) -> anyhow::Result<(
    Vec<ExchangeSyncedPosition>,
    Vec<ExchangeSyncedOrder>,
    Vec<ExchangeSyncedTrade>,
)> {
    let base = if q.wallet.is_testnet {
        "https://api-testnet.bybit.com"
    } else {
        "https://api.bybit.com"
    };
    let (pos_res, open_lin, hist_lin, hist_spot, exec_lin, exec_spot) = tokio::join!(
        bybit_get_json(client, base, "/v5/position/list", "category=linear&settleCoin=USDT", &q.wallet),
        bybit_get_json(client, base, "/v5/order/realtime", "category=linear&settleCoin=USDT", &q.wallet),
        bybit_get_json(client, base, "/v5/order/history", "category=linear&limit=40", &q.wallet),
        bybit_get_json(client, base, "/v5/order/history", "category=spot&limit=30", &q.wallet),
        bybit_get_json(client, base, "/v5/execution/list", "category=linear&limit=50", &q.wallet),
        bybit_get_json(client, base, "/v5/execution/list", "category=spot&limit=30", &q.wallet),
    );
    let positions = parse_bybit_positions(q.account_id, &pos_res?);
    let open_lin_json = open_lin?;
    let mut order_map: HashMap<String, ExchangeSyncedOrder> = HashMap::new();
    for (inst, res) in [
        (InstrumentType::Perp, hist_lin.ok()),
        (InstrumentType::Spot, hist_spot.ok()),
        (InstrumentType::Perp, Some(open_lin_json)),
    ] {
        if let Some(v) = res {
            for o in parse_bybit_orders(q.account_id, inst, &v) {
                order_map.insert(o.uid.clone(), o);
            }
        }
    }
    let mut trades = Vec::new();
    if let Ok(v) = exec_lin {
        trades.extend(parse_bybit_executions(q.account_id, InstrumentType::Perp, &v));
    }
    if let Ok(v) = exec_spot {
        trades.extend(parse_bybit_executions(q.account_id, InstrumentType::Spot, &v));
    }
    Ok((positions, order_map.into_values().collect(), trades))
}

/// 解析 Bybit V5 `/v5/position/list` 线性永续合约实时仓位。
pub fn parse_bybit_positions(account_id: &str, resp: &Value) -> Vec<ExchangeSyncedPosition> {
    let Some(items) = resp
        .get("result")
        .and_then(|r| r.get("list"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items {
        let qty = parse_json_decimal(item.get("size")).abs();
        if qty <= dec!(0.0000001) {
            continue;
        }
        let Some(raw_sym) = item.get("symbol").and_then(Value::as_str) else {
            continue;
        };
        let side_str = item.get("side").and_then(Value::as_str).unwrap_or("Buy");
        let direction = if side_str.eq_ignore_ascii_case("Sell") {
            "SHORT"
        } else {
            "LONG"
        }
        .to_string();
        let symbol = normalize_exchange_symbol(raw_sym, "USDT");
        let liq_raw = parse_json_decimal(item.get("liqPrice"));
        let trade_mode = parse_json_i64(item.get("tradeMode"));
        out.push(ExchangeSyncedPosition {
            uid: format!("{}:bybit:{}:{}", account_id, symbol, direction),
            account_id: account_id.to_string(),
            exchange: ExchangeId::Bybit,
            symbol,
            instrument: InstrumentType::Perp,
            direction,
            quantity: qty,
            notional_usd: parse_json_decimal(item.get("positionValue")).abs().round_dp(4),
            entry_price: parse_json_decimal(item.get("avgPrice")),
            mark_price: parse_json_decimal(item.get("markPrice")),
            liquidation_price: (liq_raw > Decimal::ZERO).then_some(liq_raw),
            unrealized_pnl_usd: parse_json_decimal(item.get("unrealisedPnl")).round_dp(4),
            cumulative_funding_usd: Decimal::ZERO,
            leverage: parse_json_decimal(item.get("leverage")).max(Decimal::ONE),
            margin_mode: if trade_mode == 1 { "isolated" } else { "cross" }.to_string(),
            margin_used_usd: parse_json_decimal(item.get("positionIM")).round_dp(4),
            updated_at_ms: parse_json_i64(item.get("updatedTime"))
                .max(Utc::now().timestamp_millis()),
        });
    }
    out
}

/// 解析 Bybit V5 当前活跃委托与历史委托订单。
pub fn parse_bybit_orders(
    account_id: &str,
    instrument: InstrumentType,
    resp: &Value,
) -> Vec<ExchangeSyncedOrder> {
    let Some(items) = resp
        .get("result")
        .and_then(|r| r.get("list"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            // 严格过滤掉 Bybit `/v5/execution/list` 混入的 Funding / AdlTrade / BustTrade 非撮合成交流水
            if let Some(exec_type) = item.get("execType").and_then(Value::as_str) {
                if !exec_type.is_empty() && !exec_type.eq_ignore_ascii_case("Trade") {
                    return None;
                }
            }
            let raw_sym = item.get("symbol").and_then(Value::as_str)?;
            let oid = parse_json_id_str(item.get("orderId"));
            if oid.is_empty() {
                return None;
            }
            let side = if item
                .get("side")
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case("Sell"))
            {
                Side::Sell
            } else {
                Side::Buy
            };
            let raw_st = item.get("orderStatus").and_then(Value::as_str).unwrap_or("New");
            let status = match raw_st {
                "New" | "Untriggered" => "OPEN",
                "PartiallyFilled" => "PARTIALLY_FILLED",
                "Filled" => "FILLED",
                "Rejected" => "REJECTED",
                _ => "CANCELED",
            };
            let px = parse_json_decimal(item.get("price"));
            let avg_px = parse_json_decimal(item.get("avgPrice"));
            let orig_qty = parse_json_decimal(item.get("qty"));
            let exec_qty = parse_json_decimal(item.get("cumExecQty"));
            let cum_val = parse_json_decimal(item.get("cumExecValue"));
            let notional = if cum_val > Decimal::ZERO {
                cum_val
            } else {
                orig_qty * px
            };
            let c_ms = parse_json_i64(item.get("createdTime"));
            Some(ExchangeSyncedOrder {
                uid: format!("bybit:{}:{}", instrument.as_str(), oid),
                account_id: account_id.to_string(),
                exchange: ExchangeId::Bybit,
                symbol: normalize_exchange_symbol(raw_sym, "USDT"),
                instrument,
                order_id: oid,
                client_order_id: parse_json_id_str(item.get("orderLinkId")),
                side,
                order_type: item
                    .get("orderType")
                    .and_then(Value::as_str)
                    .unwrap_or("Limit")
                    .to_uppercase(),
                status: status.to_string(),
                price: px,
                avg_fill_price: avg_px,
                orig_qty,
                executed_qty: exec_qty,
                notional_usd: notional.round_dp(4),
                reduce_only: item
                    .get("reduceOnly")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                created_at_ms: c_ms,
                updated_at_ms: parse_json_i64(item.get("updatedTime")).max(c_ms),
            })
        })
        .collect()
}

/// 解析 Bybit V5 `/v5/execution/list` 真实撮合成交记录。
pub fn parse_bybit_executions(
    account_id: &str,
    instrument: InstrumentType,
    resp: &Value,
) -> Vec<ExchangeSyncedTrade> {
    let Some(items) = resp
        .get("result")
        .and_then(|r| r.get("list"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            // 严格过滤掉 Bybit `/v5/execution/list` 混入的 Funding / AdlTrade / BustTrade 非撮合成交流水
            if let Some(exec_type) = item.get("execType").and_then(Value::as_str) {
                if !exec_type.is_empty() && !exec_type.eq_ignore_ascii_case("Trade") {
                    return None;
                }
            }
            let raw_sym = item.get("symbol").and_then(Value::as_str)?;
            let tid = parse_json_id_str(item.get("execId"));
            if tid.is_empty() {
                return None;
            }
            let side = if item
                .get("side")
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case("Sell"))
            {
                Side::Sell
            } else {
                Side::Buy
            };
            let is_maker = item
                .get("isMaker")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let px = parse_json_decimal(item.get("execPrice"));
            let qty = parse_json_decimal(item.get("execQty"));
            let val = parse_json_decimal(item.get("execValue"));
            Some(ExchangeSyncedTrade {
                uid: format!("bybit:{}:{}", instrument.as_str(), tid),
                account_id: account_id.to_string(),
                exchange: ExchangeId::Bybit,
                symbol: normalize_exchange_symbol(raw_sym, "USDT"),
                instrument,
                trade_id: tid,
                order_id: parse_json_id_str(item.get("orderId")),
                side,
                role: if is_maker { "MAKER" } else { "TAKER" }.to_string(),
                price: px,
                qty,
                quote_qty_usd: (if val > Decimal::ZERO { val } else { px * qty }).round_dp(4),
                fee: parse_json_decimal(item.get("execFee")).round_dp(6),
                fee_asset: item
                    .get("feeCurrency")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("USDT")
                    .to_uppercase(),
                realized_pnl_usd: parse_json_decimal(item.get("closedPnl")).round_dp(4),
                timestamp_ms: parse_json_i64(item.get("execTime")),
            })
        })
        .collect()
}

// ======================= 5. AstralX 与 Hotcoin 实盘仓位、挂单与成交权威对账同步（Fail-Closed） =======================

async fn astralx_get_json(
    client: &Client,
    base_url: &str,
    path: &str,
    extra: &[(&str, String)],
    wallet: &WalletBalanceQuery<'_>,
) -> anyhow::Result<Value> {
    let ts = Utc::now().timestamp_millis() + wallet.clock_offset_ms;
    let mut params = BTreeMap::new();
    for (k, v) in extra {
        params.insert((*k).to_string(), v.clone());
    }
    params.insert("recvWindow".to_string(), LEDGER_RECV_WINDOW_MS.to_string());
    params.insert("timestamp".to_string(), ts.to_string());
    let effective_secret = if wallet.api_secret.trim().is_empty() {
        wallet.api_key.trim()
    } else {
        wallet.api_secret.trim()
    };
    let (qs, sig) = sign_astralx_query(&params, effective_secret);
    let url = format!("{}{}?{}&signature={}", base_url.trim_end_matches('/'), path, qs, sig);
    let resp = send_redacted_get(
        client.get(&url).header("APIKEY-HEADER", wallet.api_key.trim()),
        path,
    )
    .await?;
    let status = resp.status();
    let txt = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let (_, msg) = extract_exchange_api_error(status, &txt);
        anyhow::bail!("AstralX {} HTTP {} failed: {}", path, status.as_u16(), msg);
    }
    let val: Value = serde_json::from_str(&txt)
        .map_err(|e| anyhow::anyhow!("AstralX {} malformed JSON ({}): {}", path, e, txt))?;
    if let Some(code_v) = val.get("code") {
        let ok = code_v.as_i64() == Some(0) || code_v.as_str() == Some("0");
        if !ok {
            anyhow::bail!("AstralX {} rejected: {}", path, txt);
        }
    } else if !val.is_array() {
        anyhow::bail!("AstralX {} missing explicit status code: {}", path, txt);
    }
    Ok(val)
}

/// 解析 AstralX `/openapi/contract/positions` 永续合约实时持仓（按同源 `contract_size` 换算基础币数量）。
pub fn parse_astralx_perp_positions(account_id: &str, resp: &Value) -> Vec<ExchangeSyncedPosition> {
    let arr_opt = resp
        .get("data")
        .and_then(|d| d.get("list").or(Some(d)))
        .or(Some(resp))
        .and_then(Value::as_array);
    let Some(items) = arr_opt else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items {
        let raw_contracts = parse_json_decimal(
            item.get("position")
                .or_else(|| item.get("positionAmt"))
                .or_else(|| item.get("available"))
                .or_else(|| item.get("total")),
        );
        if raw_contracts.abs() <= dec!(0.0000001) {
            continue;
        }
        let Some(raw_sym) = item
            .get("symbol")
            .or_else(|| item.get("contractName"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        let symbol = normalize_exchange_symbol(raw_sym, "USDT");
        let mult = default_astralx_perp_contract_multiplier(&symbol);
        let qty = (raw_contracts.abs() * mult).normalize();
        let side_str = item
            .get("side")
            .or_else(|| item.get("isLong"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let direction = if side_str.eq_ignore_ascii_case("SHORT")
            || side_str.eq_ignore_ascii_case("SELL")
            || side_str == "0"
            || (side_str.is_empty() && raw_contracts < Decimal::ZERO)
        {
            "SHORT"
        } else {
            "LONG"
        }
        .to_string();
        let entry_px = parse_json_decimal(item.get("avgPrice").or_else(|| item.get("entryPrice")));
        let mark_px = parse_json_decimal(item.get("markPrice").or_else(|| item.get("indexPrice")));
        let ref_px = if mark_px > Decimal::ZERO { mark_px } else { entry_px };
        let notional = (qty * ref_px).round_dp(4);
        let liq_raw = parse_json_decimal(
            item.get("flp")
                .or_else(|| item.get("liquidationPrice"))
                .or_else(|| item.get("liqPrice")),
        );
        let lev = parse_json_decimal(item.get("leverage")).max(Decimal::ONE);
        let margin = parse_json_decimal(item.get("margin").or_else(|| item.get("positionMargin")));
        out.push(ExchangeSyncedPosition {
            uid: format!("{}:astralx:{}:{}", account_id, symbol, direction),
            account_id: account_id.to_string(),
            exchange: ExchangeId::Astralx,
            symbol,
            instrument: InstrumentType::Perp,
            direction,
            quantity: qty,
            notional_usd: notional,
            entry_price: entry_px,
            mark_price: ref_px,
            liquidation_price: (liq_raw > Decimal::ZERO).then_some(liq_raw),
            unrealized_pnl_usd: parse_json_decimal(
                item.get("unrealizedPnl").or_else(|| item.get("profit")),
            )
            .round_dp(4),
            cumulative_funding_usd: Decimal::ZERO,
            leverage: lev,
            margin_mode: "cross".to_string(),
            margin_used_usd: if margin > Decimal::ZERO {
                margin.round_dp(4)
            } else {
                (notional / lev).round_dp(4)
            },
            updated_at_ms: parse_json_i64(item.get("updatedTime")).max(Utc::now().timestamp_millis()),
        });
    }
    out
}

pub(crate) async fn pull_astralx_account_ledger(
    client: &Client,
    q: &ExchangeLedgerQuery<'_>,
) -> anyhow::Result<(
    Vec<ExchangeSyncedPosition>,
    Vec<ExchangeSyncedOrder>,
    Vec<ExchangeSyncedTrade>,
)> {
    let base = "https://www.astralx.com";
    // 悲观故障闭合：永续持仓、永续挂单与现货挂单任一子端点不可达或返回错误码均整体返回 Err -> sync_ok = false，严禁伪造空仓！
    let (perp_pos_res, perp_open_res, spot_open_res) = tokio::join!(
        astralx_get_json(client, base, "/openapi/contract/positions", &[], &q.wallet),
        astralx_get_json(client, base, "/openapi/contract/openOrders", &[], &q.wallet),
        astralx_get_json(client, base, "/openapi/openOrders", &[], &q.wallet),
    );
    let positions = parse_astralx_perp_positions(q.account_id, &perp_pos_res?);
    let perp_open_val = perp_open_res?;
    let spot_open_val = spot_open_res?;

    let mut orders = Vec::new();
    let spot_arr = spot_open_val.get("data").unwrap_or(&spot_open_val);
    let mut spot_orders = parse_binance_orders(q.account_id, InstrumentType::Spot, spot_arr);
    for o in &mut spot_orders {
        o.exchange = ExchangeId::Astralx;
        o.uid = format!("astralx:spot:{}", o.order_id);
    }
    orders.extend(spot_orders);

    let perp_arr = perp_open_val
        .get("data")
        .and_then(|d| d.get("list").or(Some(d)))
        .unwrap_or(&perp_open_val);
    let mut perp_orders = parse_binance_orders(q.account_id, InstrumentType::Perp, perp_arr);
    for o in &mut perp_orders {
        let mult = default_astralx_perp_contract_multiplier(&o.symbol);
        o.exchange = ExchangeId::Astralx;
        o.uid = format!("astralx:perp:{}", o.order_id);
        o.orig_qty = (o.orig_qty * mult).normalize();
        o.executed_qty = (o.executed_qty * mult).normalize();
        let ref_px = if o.avg_fill_price > Decimal::ZERO {
            o.avg_fill_price
        } else {
            o.price
        };
        o.notional_usd = (o.orig_qty * ref_px).round_dp(4);
    }
    orders.extend(perp_orders);

    let mut trades = Vec::new();
    let mut active_syms: Vec<String> = Vec::new();
    for p in &positions {
        push_unique_upper_symbol(&mut active_syms, &p.symbol);
    }
    for h in q.hint_symbols {
        push_unique_upper_symbol(&mut active_syms, h);
    }
    active_syms.truncate(4);
    for sym in &active_syms {
        let spot_sym = to_exchange_symbol(ExchangeId::Astralx, sym, InstrumentType::Spot);
        let perp_sym = to_exchange_symbol(ExchangeId::Astralx, sym, InstrumentType::Perp);
        let spot_params = [("symbol", spot_sym), ("limit", "50".to_string())];
        let perp_params = [("symbol", perp_sym), ("limit", "50".to_string())];
        let (sp_tr, pp_tr) = tokio::join!(
            astralx_get_json(client, base, "/openapi/myTrades", &spot_params, &q.wallet),
            astralx_get_json(client, base, "/openapi/contract/myTrades", &perp_params, &q.wallet),
        );
        if let Ok(val) = sp_tr {
            let arr = val.get("data").unwrap_or(&val);
            let mut sp_trades = parse_binance_trades(q.account_id, InstrumentType::Spot, arr);
            for t in &mut sp_trades {
                t.exchange = ExchangeId::Astralx;
                t.uid = format!("astralx:spot:{}", t.trade_id);
            }
            trades.extend(sp_trades);
        }
        if let Ok(val) = pp_tr {
            let arr = val
                .get("data")
                .and_then(|d| d.get("list").or(Some(d)))
                .unwrap_or(&val);
            let mut pp_trades = parse_binance_trades(q.account_id, InstrumentType::Perp, arr);
            let mult = default_astralx_perp_contract_multiplier(sym);
            for t in &mut pp_trades {
                t.exchange = ExchangeId::Astralx;
                t.uid = format!("astralx:perp:{}", t.trade_id);
                if mult != Decimal::ONE && t.qty > Decimal::ZERO {
                    t.qty = (t.qty * mult).normalize();
                    t.quote_qty_usd = (t.price * t.qty).round_dp(4);
                }
            }
            trades.extend(pp_trades);
        }
    }

    Ok((positions, orders, trades))
}

async fn hotcoin_get_json(
    client: &Client,
    base_url: &str,
    host: &str,
    path: &str,
    instrument: InstrumentType,
    extra: &[(&str, String)],
    wallet: &WalletBalanceQuery<'_>,
) -> anyhow::Result<Value> {
    let ts_iso = format_hotcoin_timestamp(wallet.clock_offset_ms, instrument);
    let mut params = BTreeMap::new();
    params.insert("AccessKeyId".to_string(), wallet.api_key.trim().to_string());
    params.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    params.insert("SignatureVersion".to_string(), "2".to_string());
    params.insert("Timestamp".to_string(), ts_iso);
    for (k, v) in extra {
        params.insert((*k).to_string(), v.clone());
    }
    let (canonical_query, sig_b64) =
        sign_hotcoin_v2("GET", host, path, &params, wallet.api_secret.trim());
    let url = format!(
        "{}{}?{}&Signature={}",
        base_url.trim_end_matches('/'),
        path,
        canonical_query,
        hotcoin_percent_encode(&sig_b64)
    );
    let resp = send_redacted_get(client.get(&url), path).await?;
    let status = resp.status();
    let txt = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let (_, msg) = extract_exchange_api_error(status, &txt);
        anyhow::bail!("Hotcoin {} HTTP {} failed: {}", path, status.as_u16(), msg);
    }
    let val: Value = serde_json::from_str(&txt)
        .map_err(|e| anyhow::anyhow!("Hotcoin {} malformed JSON ({}): {}", path, e, txt))?;
    let code_ok = match instrument {
        InstrumentType::Spot => val
            .get("code")
            .is_some_and(|c| c.as_i64() == Some(200) || c.as_str() == Some("200")),
        InstrumentType::Perp => val.get("code").is_some_and(|c| {
            matches!(c.as_i64(), Some(0 | 200)) || matches!(c.as_str(), Some("0" | "200"))
        }),
    };
    if !code_ok {
        anyhow::bail!("Hotcoin {} rejected: {}", path, txt);
    }
    Ok(val)
}

/// 解析 Hotcoin 永续合约 `/api/v1/perpetual/positions` 实时持仓。
pub fn parse_hotcoin_perp_positions(account_id: &str, resp: &Value) -> Vec<ExchangeSyncedPosition> {
    let arr_opt = resp
        .get("data")
        .and_then(|d| d.get("list").or_else(|| d.get("positions")).or(Some(d)))
        .and_then(Value::as_array);
    let Some(items) = arr_opt else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items {
        let qty = parse_json_decimal(
            item.get("amount")
                .or_else(|| item.get("total"))
                .or_else(|| item.get("positionAmt")),
        )
        .abs();
        if qty <= dec!(0.0000001) {
            continue;
        }
        let Some(raw_sym) = item
            .get("contractCode")
            .or_else(|| item.get("symbol"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        let symbol = normalize_exchange_symbol(raw_sym, "USDT");
        let side_str = item
            .get("side")
            .or_else(|| item.get("holdSide"))
            .and_then(Value::as_str)
            .unwrap_or("long");
        let direction = if side_str.to_ascii_lowercase().contains("short")
            || side_str.eq_ignore_ascii_case("sell")
        {
            "SHORT"
        } else {
            "LONG"
        }
        .to_string();
        let entry_px = parse_json_decimal(
            item.get("avgPrice")
                .or_else(|| item.get("openPrice"))
                .or_else(|| item.get("entryPrice")),
        );
        let mark_px = parse_json_decimal(item.get("markPrice").or_else(|| item.get("lastPrice")));
        let ref_px = if mark_px > Decimal::ZERO { mark_px } else { entry_px };
        let notional = (qty * ref_px).round_dp(4);
        let liq_raw = parse_json_decimal(
            item.get("liquidatePrice")
                .or_else(|| item.get("liquidationPrice")),
        );
        let lev = parse_json_decimal(item.get("leverage")).max(Decimal::ONE);
        let margin = parse_json_decimal(item.get("margin").or_else(|| item.get("holdMargin")));
        out.push(ExchangeSyncedPosition {
            uid: format!("{}:hotcoin:{}:{}", account_id, symbol, direction),
            account_id: account_id.to_string(),
            exchange: ExchangeId::Hotcoin,
            symbol,
            instrument: InstrumentType::Perp,
            direction,
            quantity: qty,
            notional_usd: notional,
            entry_price: entry_px,
            mark_price: ref_px,
            liquidation_price: (liq_raw > Decimal::ZERO).then_some(liq_raw),
            unrealized_pnl_usd: parse_json_decimal(
                item.get("unrealizedPnl").or_else(|| item.get("profit")),
            )
            .round_dp(4),
            cumulative_funding_usd: Decimal::ZERO,
            leverage: lev,
            margin_mode: "cross".to_string(),
            margin_used_usd: if margin > Decimal::ZERO {
                margin.round_dp(4)
            } else {
                (notional / lev).round_dp(4)
            },
            updated_at_ms: parse_json_i64(item.get("mtime")).max(Utc::now().timestamp_millis()),
        });
    }
    out
}

fn parse_hotcoin_orders_array(
    account_id: &str,
    instrument: InstrumentType,
    fallback_symbol: &str,
    resp: &Value,
) -> Vec<ExchangeSyncedOrder> {
    let arr_opt = resp
        .get("data")
        .and_then(|d| {
            d.get("entrutsCur")
                .or_else(|| d.get("list"))
                .or(Some(d))
        })
        .and_then(Value::as_array);
    let Some(items) = arr_opt else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let oid = parse_json_id_str(item.get("id").or_else(|| item.get("orderId")));
        if oid.is_empty() {
            continue;
        }
        let raw_sym = item
            .get("contractCode")
            .or_else(|| item.get("symbol"))
            .and_then(Value::as_str)
            .unwrap_or(fallback_symbol);
        let symbol = normalize_exchange_symbol(raw_sym, "USDT");
        let side_raw = item
            .get("side")
            .or_else(|| item.get("types"))
            .or_else(|| item.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("buy")
            .to_ascii_lowercase();
        let side = if side_raw.contains("sell") || side_raw == "open_short" || side_raw == "close_long" {
            Side::Sell
        } else {
            Side::Buy
        };
        let px = parse_json_decimal(item.get("price"));
        let avg_px = parse_json_decimal(item.get("avgPrice").or_else(|| item.get("filledPrice")));
        let orig_qty = parse_json_decimal(item.get("amount").or_else(|| item.get("count")));
        let exec_qty = if let Some(v) = item.get("filledAmount").or_else(|| item.get("dealAmount")) {
            parse_json_decimal(Some(v))
        } else if let Some(lc) = item.get("leftCount") {
            (orig_qty - parse_json_decimal(Some(lc))).max(Decimal::ZERO)
        } else {
            Decimal::ZERO
        };
        let status = if exec_qty > Decimal::ZERO && exec_qty < orig_qty {
            "PARTIALLY_FILLED"
        } else {
            "OPEN"
        };
        let c_ms = parse_json_i64(item.get("createdAt").or_else(|| item.get("ctime")))
            .max(Utc::now().timestamp_millis());
        let ref_px = if avg_px > Decimal::ZERO { avg_px } else { px };
        out.push(ExchangeSyncedOrder {
            uid: format!("hotcoin:{}:{}", instrument.as_str(), oid),
            account_id: account_id.to_string(),
            exchange: ExchangeId::Hotcoin,
            symbol,
            instrument,
            order_id: oid,
            client_order_id: parse_json_id_str(
                item.get("clientOid").or_else(|| item.get("clientOrderId")),
            ),
            side,
            order_type: "LIMIT".to_string(),
            status: status.to_string(),
            price: px,
            avg_fill_price: avg_px,
            orig_qty,
            executed_qty: exec_qty,
            notional_usd: (orig_qty * ref_px).round_dp(4),
            reduce_only: side_raw.starts_with("close_"),
            created_at_ms: c_ms,
            updated_at_ms: c_ms,
        });
    }
    out
}

fn parse_hotcoin_trades_array(
    account_id: &str,
    instrument: InstrumentType,
    fallback_symbol: &str,
    resp: &Value,
) -> Vec<ExchangeSyncedTrade> {
    let arr_opt = resp
        .get("data")
        .and_then(|d| {
            d.get("list")
                .or_else(|| d.get("trades"))
                .or_else(|| d.get("matchResults"))
                .or(Some(d))
        })
        .and_then(Value::as_array);
    let Some(items) = arr_opt else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let tid = parse_json_id_str(item.get("id").or_else(|| item.get("tradeId")));
        if tid.is_empty() {
            continue;
        }
        let raw_sym = item
            .get("contractCode")
            .or_else(|| item.get("symbol"))
            .and_then(Value::as_str)
            .unwrap_or(fallback_symbol);
        let symbol = normalize_exchange_symbol(raw_sym, "USDT");
        let side_raw = item
            .get("side")
            .or_else(|| item.get("types"))
            .or_else(|| item.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("buy")
            .to_ascii_lowercase();
        let side = if side_raw.contains("sell") || side_raw == "open_short" || side_raw == "close_long" {
            Side::Sell
        } else {
            Side::Buy
        };
        let is_maker = item
            .get("isMaker")
            .or_else(|| item.get("maker"))
            .and_then(Value::as_bool)
            .or_else(|| {
                item.get("role")
                    .and_then(Value::as_str)
                    .map(|r| r.eq_ignore_ascii_case("maker"))
            })
            .unwrap_or(false);
        let px = parse_json_decimal(item.get("price").or_else(|| item.get("dealPrice")));
        let qty = parse_json_decimal(
            item.get("amount")
                .or_else(|| item.get("count"))
                .or_else(|| item.get("filledAmount")),
        )
        .abs();
        let Some(fee_raw) = item
            .get("fees")
            .or_else(|| item.get("fee"))
            .map(|v| parse_json_decimal(Some(v)).abs())
        else {
            continue;
        };
        if px <= Decimal::ZERO || qty <= Decimal::ZERO {
            continue;
        }
        let fee_asset = item
            .get("feeCurrency")
            .or_else(|| item.get("feeAsset"))
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| match instrument {
                InstrumentType::Perp => "USDT".to_string(),
                InstrumentType::Spot => crate::types::split_symbol(&symbol)
                    .map(|(b, q)| if side == Side::Buy { b } else { q }.to_ascii_uppercase())
                    .unwrap_or_else(|| "USDT".to_string()),
            });
        out.push(ExchangeSyncedTrade {
            uid: format!("hotcoin:{}:{}", instrument.as_str(), tid),
            account_id: account_id.to_string(),
            exchange: ExchangeId::Hotcoin,
            symbol,
            instrument,
            trade_id: tid,
            order_id: parse_json_id_str(item.get("orderId").or_else(|| item.get("entrustId"))),
            side,
            role: if is_maker { "MAKER" } else { "TAKER" }.to_string(),
            price: px,
            qty,
            quote_qty_usd: (px * qty).round_dp(4),
            fee: fee_raw.round_dp(8),
            fee_asset,
            realized_pnl_usd: parse_json_decimal(item.get("pnl").or_else(|| item.get("profit")))
                .round_dp(4),
            timestamp_ms: parse_json_i64(item.get("createdAt").or_else(|| item.get("ctime")))
                .max(Utc::now().timestamp_millis()),
        });
    }
    out
}

pub(crate) async fn pull_hotcoin_account_ledger(
    client: &Client,
    q: &ExchangeLedgerQuery<'_>,
) -> anyhow::Result<(
    Vec<ExchangeSyncedPosition>,
    Vec<ExchangeSyncedOrder>,
    Vec<ExchangeSyncedTrade>,
)> {
    let spot_base = "https://api.hotcoinfin.com";
    let perp_base = "https://api-ct.hotcoin.fit";
    // 悲观故障闭合：必须同时通过现货 `/v1/balance`（code==200）与永续 `/api/v1/perpetual/positions`（code==0|200）真实核验；任一未验证或不可达立即返回 Err -> sync_ok = false！
    let (spot_bal_res, perp_pos_res) = tokio::join!(
        hotcoin_get_json(
            client,
            spot_base,
            "api.hotcoinfin.com",
            "/v1/balance",
            InstrumentType::Spot,
            &[],
            &q.wallet,
        ),
        hotcoin_get_json(
            client,
            perp_base,
            "api-ct.hotcoin.fit",
            "/api/v1/perpetual/positions",
            InstrumentType::Perp,
            &[],
            &q.wallet,
        ),
    );
    let _ = spot_bal_res?;
    let positions = parse_hotcoin_perp_positions(q.account_id, &perp_pos_res?);

    let mut active_syms: Vec<String> = Vec::new();
    for p in &positions {
        push_unique_upper_symbol(&mut active_syms, &p.symbol);
    }
    for h in q.hint_symbols {
        push_unique_upper_symbol(&mut active_syms, h);
    }
    for asset in q.spot_assets {
        let up = asset.trim().to_uppercase();
        if !up.is_empty() && !matches!(up.as_str(), "USDT" | "USDC" | "FDUSD" | "USD") {
            push_unique_upper_symbol(&mut active_syms, &format!("{}/USDT", up));
        }
    }
    active_syms.truncate(6);

    let mut orders = Vec::new();
    let mut trades = Vec::new();
    for (idx, sym) in active_syms.iter().enumerate() {
        let spot_code = to_exchange_symbol(ExchangeId::Hotcoin, sym, InstrumentType::Spot);
        let perp_code = to_exchange_symbol(ExchangeId::Hotcoin, sym, InstrumentType::Perp);
        let perp_path = format!("/api/v1/perpetual/products/{}/orders", perp_code);
        let spot_extra = [
            ("symbol", spot_code.clone()),
            ("type", "1".to_string()),
            ("count", "50".to_string()),
        ];
        let (sp_ord, pp_ord) = tokio::join!(
            hotcoin_get_json(
                client,
                spot_base,
                "api.hotcoinfin.com",
                "/v1/order/entrust",
                InstrumentType::Spot,
                &spot_extra,
                &q.wallet,
            ),
            hotcoin_get_json(
                client,
                perp_base,
                "api-ct.hotcoin.fit",
                &perp_path,
                InstrumentType::Perp,
                &[],
                &q.wallet,
            ),
        );
        if let Ok(sp_val) = sp_ord {
            orders.extend(parse_hotcoin_orders_array(
                q.account_id,
                InstrumentType::Spot,
                sym,
                &sp_val,
            ));
        }
        if let Ok(pp_val) = pp_ord {
            orders.extend(parse_hotcoin_orders_array(
                q.account_id,
                InstrumentType::Perp,
                sym,
                &pp_val,
            ));
        }
        if idx < 4 {
            let spot_match_extra = [("symbol", spot_code), ("count", "50".to_string())];
            let perp_fills_path = format!("/api/v1/perpetual/products/{}/fills", perp_code);
            let (sp_tr, pp_tr) = tokio::join!(
                hotcoin_get_json(
                    client,
                    spot_base,
                    "api.hotcoinfin.com",
                    "/v1/order/matchresults",
                    InstrumentType::Spot,
                    &spot_match_extra,
                    &q.wallet,
                ),
                hotcoin_get_json(
                    client,
                    perp_base,
                    "api-ct.hotcoin.fit",
                    &perp_fills_path,
                    InstrumentType::Perp,
                    &[],
                    &q.wallet,
                ),
            );
            if let Ok(val) = sp_tr {
                trades.extend(parse_hotcoin_trades_array(
                    q.account_id,
                    InstrumentType::Spot,
                    sym,
                    &val,
                ));
            }
            if let Ok(val) = pp_tr {
                trades.extend(parse_hotcoin_trades_array(
                    q.account_id,
                    InstrumentType::Perp,
                    sym,
                    &val,
                ));
            }
        }
    }

    Ok((positions, orders, trades))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn okx_ledger_uses_catalog_ssot_ct_val_and_fails_closed_on_unknown_coin() {
        let known_resp = json!({
            "code": "0",
            "data": [
                { "instId": "ORDI-USDT-SWAP", "pos": "10", "posSide": "net", "avgPx": "35", "markPx": "35" },
                { "instId": "AAVE-USDT-SWAP", "pos": "-20", "posSide": "net", "avgPx": "180", "markPx": "180" },
                { "instId": "WIF-USDT-SWAP", "pos": "15", "posSide": "net", "avgPx": "2.5", "markPx": "2.5" }
            ]
        });
        let parsed = parse_okx_positions_checked("acc-okx-1", &known_resp).unwrap();
        assert_eq!(parsed.len(), 3);
        // ORDI ctVal=0.1 -> 10 * 0.1 = 1.0; AAVE ctVal=0.1 -> 20 * 0.1 = 2.0; WIF ctVal=1 -> 15 * 1 = 15
        assert_eq!(parsed[0].quantity, dec!(1));
        assert_eq!(parsed[1].quantity, dec!(2));
        assert_eq!(parsed[2].quantity, dec!(15));

        let unknown_resp = json!({
            "code": "0",
            "data": [
                { "instId": "MYSTERYCOIN99-USDT-SWAP", "pos": "5", "posSide": "net", "avgPx": "10", "markPx": "10" }
            ]
        });
        assert!(
            parse_okx_positions_checked("acc-okx-1", &unknown_resp).is_err(),
            "unknown unlisted OKX SWAP ctVal must fail closed instead of guessing 1.0"
        );
    }

    #[test]
    fn astralx_and_hotcoin_perp_position_parsers_extract_real_positions() {
        let ax_resp = json!({
            "code": 0,
            "data": [
                { "symbol": "BTCUSDT", "position": "100", "side": "LONG", "avgPrice": "95000", "markPrice": "95100", "leverage": "5" }
            ]
        });
        let ax_pos = parse_astralx_perp_positions("acc-ax", &ax_resp);
        assert_eq!(ax_pos.len(), 1);
        // AstralX BTC contract_size = 0.001 -> 100 * 0.001 = 0.1 BTC
        assert_eq!(ax_pos[0].quantity, dec!(0.1));
        assert_eq!(ax_pos[0].direction, "LONG");

        let hc_resp = json!({
            "code": 200,
            "data": {
                "list": [
                    { "contractCode": "ethusdt", "amount": "3.5", "side": "short", "avgPrice": "3100", "markPrice": "3090", "leverage": "3" }
                ]
            }
        });
        let hc_pos = parse_hotcoin_perp_positions("acc-hc", &hc_resp);
        assert_eq!(hc_pos.len(), 1);
        assert_eq!(hc_pos[0].symbol, "ETH/USDT");
        assert_eq!(hc_pos[0].quantity, dec!(3.5));
        assert_eq!(hc_pos[0].direction, "SHORT");
    }
}
