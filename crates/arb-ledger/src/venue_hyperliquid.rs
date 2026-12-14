//! Hyperliquid L1 清算所合约/现货持仓、活跃委托、历史订单与成交明细同步器。

use super::*;

// ======================= 1. Hyperliquid L1 订单 / 成交 / 仓位同步 =======================

/// 为账户仓位及结算流水选取一致的网络和地址。
pub(crate) fn hyperliquid_info_target(q: &ExchangeLedgerQuery<'_>) -> anyhow::Result<(String, String)> {
    let base = if q.wallet.is_testnet {
        "https://api.hyperliquid-testnet.xyz"
    } else {
        "https://api.hyperliquid.xyz"
    };
    let user_addr = if !q.wallet.api_key.trim().is_empty() {
        normalize_eth_address(q.wallet.api_key.trim())?
    } else {
        HyperliquidEip712Signer::from_private_key_hex(q.wallet.api_secret.trim())?
            .address_hex()
            .to_string()
    };
    let info_url = format!("{}/info", base);

    Ok((info_url, user_addr))
}

pub(crate) async fn pull_hyperliquid_account_ledger(
    client: &Client,
    q: &ExchangeLedgerQuery<'_>,
) -> anyhow::Result<(
    Vec<ExchangeSyncedPosition>,
    Vec<ExchangeSyncedOrder>,
    Vec<ExchangeSyncedTrade>,
)> {
    let (info_url, user_addr) = hyperliquid_info_target(q)?;
    let (state_res, open_res, hist_res, fills_res) = tokio::join!(
        post_hl_info(client, &info_url, json!({ "type": "clearinghouseState", "user": user_addr })),
        post_hl_info(client, &info_url, json!({ "type": "frontendOpenOrders", "user": user_addr })),
        post_hl_info(client, &info_url, json!({ "type": "historicalOrders", "user": user_addr })),
        post_hl_info(client, &info_url, json!({ "type": "userFills", "user": user_addr })),
    );

    let state_json = state_res?;
    let positions = parse_hyperliquid_positions(q.account_id, &state_json);

    let mut order_map: HashMap<String, ExchangeSyncedOrder> = HashMap::new();
    if let Ok(hist_json) = hist_res {
        for ord in parse_hyperliquid_historical_orders(q.account_id, &hist_json) {
            order_map.insert(ord.uid.clone(), ord);
        }
    }
    if let Ok(open_json) = open_res {
        let live_opens = parse_hyperliquid_open_orders(q.account_id, &open_json);
        let live_open_uids: std::collections::HashSet<String> =
            live_opens.iter().map(|o| o.uid.clone()).collect();
        for ord in order_map.values_mut() {
            if is_open_order_status(&ord.status) && !live_open_uids.contains(&ord.uid) {
                ord.status = "CANCELED".to_string();
            }
        }
        for ord in live_opens {
            order_map.insert(ord.uid.clone(), ord);
        }
    }
    let orders: Vec<ExchangeSyncedOrder> = order_map.into_values().collect();
    let trades = match fills_res {
        Ok(fills_json) => parse_hyperliquid_user_fills(q.account_id, &fills_json),
        Err(_) => Vec::new(),
    };
    Ok((positions, orders, trades))
}

pub async fn post_hl_info(client: &Client, info_url: &str, body: Value) -> anyhow::Result<Value> {
    let resp = client.post(info_url).json(&body).send().await?;
    let status = resp.status();
    let txt = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let (_, msg) = extract_exchange_api_error(status, &txt);
        anyhow::bail!("Hyperliquid /info failed: {}", msg);
    }
    Ok(serde_json::from_str(&txt)?)
}

pub(crate) fn classify_hyperliquid_coin(raw_coin: &str) -> (String, InstrumentType) {
    let trimmed = raw_coin.trim();
    if trimmed.contains('/') || trimmed.starts_with('@') {
        let sym = if trimmed.contains('/') {
            trimmed.to_uppercase()
        } else {
            format!("{}/USDC", trimmed.to_uppercase())
        };
        (sym, InstrumentType::Spot)
    } else {
        (format!("{}/USDT", trimmed.to_uppercase()), InstrumentType::Perp)
    }
}

/// 解析 Hyperliquid `clearinghouseState.assetPositions` 实时永续合约仓位。
pub fn parse_hyperliquid_positions(
    account_id: &str,
    clearinghouse: &Value,
) -> Vec<ExchangeSyncedPosition> {
    let Some(arr) = clearinghouse.get("assetPositions").and_then(Value::as_array) else {
        return Vec::new();
    };
    let now_ms = parse_json_i64(clearinghouse.get("time")).max(Utc::now().timestamp_millis());
    let mut out = Vec::new();
    for item in arr {
        let pos = item.get("position").unwrap_or(item);
        let szi = parse_json_decimal(pos.get("szi"));
        if szi.abs() <= dec!(0.0000001) {
            continue;
        }
        let Some(coin) = pos.get("coin").and_then(Value::as_str) else {
            continue;
        };
        let (symbol, _) = classify_hyperliquid_coin(coin);
        let qty = szi.abs();
        let direction = if szi > Decimal::ZERO { "LONG" } else { "SHORT" }.to_string();
        let entry_px = parse_json_decimal(pos.get("entryPx"));
        let pos_val = parse_json_decimal(pos.get("positionValue")).abs();
        let mark_px = if qty > Decimal::ZERO && pos_val > Decimal::ZERO {
            (pos_val / qty).round_dp(6)
        } else {
            entry_px
        };
        let liq_raw = parse_json_decimal(pos.get("liquidationPx"));
        let lev_obj = pos.get("leverage");
        let leverage = parse_json_decimal(lev_obj.and_then(|l| l.get("value"))).max(Decimal::ONE);
        let margin_mode = lev_obj
            .and_then(|l| l.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("cross")
            .to_lowercase();
        let paid_since_open =
            parse_json_decimal(pos.get("cumFunding").and_then(|f| f.get("sinceOpen")));
        out.push(ExchangeSyncedPosition {
            uid: format!("{}:hyperliquid:{}:{}", account_id, symbol, direction),
            account_id: account_id.to_string(),
            exchange: ExchangeId::Hyperliquid,
            symbol,
            instrument: InstrumentType::Perp,
            direction,
            quantity: qty,
            notional_usd: pos_val.round_dp(4),
            entry_price: entry_px,
            mark_price: mark_px,
            liquidation_price: (liq_raw > Decimal::ZERO).then_some(liq_raw),
            unrealized_pnl_usd: parse_json_decimal(pos.get("unrealizedPnl")).round_dp(4),
            cumulative_funding_usd: (-paid_since_open).round_dp(4),
            leverage,
            margin_mode,
            margin_used_usd: parse_json_decimal(pos.get("marginUsed")).round_dp(4),
            updated_at_ms: now_ms,
        });
    }
    out
}

/// 解析 Hyperliquid `frontendOpenOrders` 当前活跃挂单列表。
pub fn parse_hyperliquid_open_orders(account_id: &str, arr: &Value) -> Vec<ExchangeSyncedOrder> {
    let Some(items) = arr.as_array() else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|o| parse_single_hl_order_node(account_id, o, "OPEN", None))
        .collect()
}

/// 解析 Hyperliquid `historicalOrders` 历史委托单（按同一 `uid` 保留最新终态事件，防止早期 `open` 状态覆盖后续撤单/成交状态）。
pub fn parse_hyperliquid_historical_orders(
    account_id: &str,
    arr: &Value,
) -> Vec<ExchangeSyncedOrder> {
    let Some(items) = arr.as_array() else {
        return Vec::new();
    };
    let mut latest_by_uid: HashMap<String, ExchangeSyncedOrder> = HashMap::new();
    for wrap in items {
        let ord = wrap.get("order").unwrap_or(wrap);
        let raw_st = wrap.get("status").and_then(Value::as_str).unwrap_or("filled");
        let norm_st = normalize_hl_order_status(raw_st);
        let st_ts = parse_json_i64(wrap.get("statusTimestamp"));
        let Some(parsed) =
            parse_single_hl_order_node(account_id, ord, norm_st, (st_ts > 0).then_some(st_ts))
        else {
            continue;
        };
        let replace = match latest_by_uid.get(&parsed.uid) {
            None => true,
            Some(prev) => {
                let prev_terminal = !is_open_order_status(&prev.status);
                let new_terminal = !is_open_order_status(&parsed.status);
                (parsed.updated_at_ms > prev.updated_at_ms && (new_terminal || !prev_terminal))
                    || (new_terminal && !prev_terminal)
            }
        };
        if replace {
            latest_by_uid.insert(parsed.uid.clone(), parsed);
        }
    }
    let mut deduped: Vec<ExchangeSyncedOrder> = latest_by_uid.into_values().collect();
    deduped.sort_by_key(|o| std::cmp::Reverse(o.updated_at_ms));
    deduped.truncate(HL_HISTORICAL_ORDERS_FETCH_CAP);
    deduped
}

fn normalize_hl_order_status(raw: &str) -> &'static str {
    let lower = raw.trim().to_ascii_lowercase();
    if lower == "filled" || lower == "triggered" {
        "FILLED"
    } else if lower == "open" {
        "OPEN"
    } else if lower.contains("cancel") {
        "CANCELED"
    } else if lower.contains("reject") {
        "REJECTED"
    } else {
        "CANCELED"
    }
}

fn parse_single_hl_order_node(
    account_id: &str,
    ord: &Value,
    base_status: &str,
    updated_override: Option<i64>,
) -> Option<ExchangeSyncedOrder> {
    let oid = parse_json_id_str(ord.get("oid"));
    let coin = ord.get("coin").and_then(Value::as_str)?;
    if oid.is_empty() || coin.trim().is_empty() {
        return None;
    }
    let (symbol, instrument) = classify_hyperliquid_coin(coin);
    let side = match ord.get("side").and_then(Value::as_str).unwrap_or("B") {
        "A" | "S" | "SELL" | "sell" => Side::Sell,
        _ => Side::Buy,
    };
    let px = parse_json_decimal(ord.get("limitPx"));
    let rem_sz = parse_json_decimal(ord.get("sz"));
    let orig_raw = parse_json_decimal(ord.get("origSz"));
    let orig_qty = if orig_raw > Decimal::ZERO { orig_raw } else { rem_sz };
    let executed_qty = if base_status == "REJECTED" {
        Decimal::ZERO
    } else if base_status == "FILLED" {
        orig_qty
    } else if rem_sz > Decimal::ZERO && orig_qty > rem_sz {
        (orig_qty - rem_sz).max(Decimal::ZERO)
    } else {
        Decimal::ZERO
    };
    let status = if base_status == "OPEN" && executed_qty > Decimal::ZERO {
        "PARTIALLY_FILLED"
    } else {
        base_status
    };
    let created_ms = parse_json_i64(ord.get("timestamp"));
    let ref_qty = if executed_qty > Decimal::ZERO { executed_qty } else { orig_qty };
    Some(ExchangeSyncedOrder {
        uid: format!("hyperliquid:{}:{}", instrument.as_str(), oid),
        account_id: account_id.to_string(),
        exchange: ExchangeId::Hyperliquid,
        symbol,
        instrument,
        order_id: oid,
        client_order_id: parse_json_id_str(ord.get("cloid")),
        side,
        order_type: ord
            .get("orderType")
            .and_then(Value::as_str)
            .unwrap_or("LIMIT")
            .to_uppercase(),
        status: status.to_string(),
        price: px,
        avg_fill_price: if executed_qty > Decimal::ZERO { px } else { Decimal::ZERO },
        orig_qty,
        executed_qty,
        notional_usd: (ref_qty * px).round_dp(4),
        reduce_only: ord.get("reduceOnly").and_then(Value::as_bool).unwrap_or(false),
        created_at_ms: created_ms,
        updated_at_ms: updated_override.unwrap_or(created_ms),
    })
}

/// 解析 Hyperliquid `userFills` 真实撮合成交记录。
pub fn parse_hyperliquid_user_fills(account_id: &str, arr: &Value) -> Vec<ExchangeSyncedTrade> {
    let Some(items) = arr.as_array() else {
        return Vec::new();
    };
    items
        .iter()
        .take(HL_USER_FILLS_FETCH_CAP)
        .filter_map(|item| {
            let coin = item.get("coin").and_then(Value::as_str)?;
            let tid_raw = parse_json_id_str(item.get("tid"));
            let oid = parse_json_id_str(item.get("oid"));
            let ts = parse_json_i64(item.get("time"));
            let tid = if !tid_raw.is_empty() {
                tid_raw
            } else {
                format!("{}-{}", oid, ts)
            };
            let (symbol, instrument) = classify_hyperliquid_coin(coin);
            let side = match item.get("side").and_then(Value::as_str).unwrap_or("B") {
                "A" | "S" | "SELL" | "sell" => Side::Sell,
                _ => Side::Buy,
            };
            let px = parse_json_decimal(item.get("px"));
            let qty = parse_json_decimal(item.get("sz"));
            let crossed = item.get("crossed").and_then(Value::as_bool).unwrap_or(false);
            Some(ExchangeSyncedTrade {
                uid: format!("hyperliquid:{}:{}", instrument.as_str(), tid),
                account_id: account_id.to_string(),
                exchange: ExchangeId::Hyperliquid,
                symbol,
                instrument,
                trade_id: tid,
                order_id: oid,
                side,
                role: if crossed { "TAKER" } else { "MAKER" }.to_string(),
                price: px,
                qty,
                quote_qty_usd: (px * qty).round_dp(4),
                fee: parse_json_decimal(item.get("fee")).round_dp(6),
                fee_asset: item
                    .get("feeToken")
                    .and_then(Value::as_str)
                    .unwrap_or("USDC")
                    .to_uppercase(),
                realized_pnl_usd: parse_json_decimal(item.get("closedPnl")).round_dp(4),
                timestamp_ms: ts,
            })
        })
        .collect()
}
