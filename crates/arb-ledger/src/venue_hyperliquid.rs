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

/// 若目标网络（`is_mainnet`）的 Hyperliquid `spotMeta` 索引缓存尚未预热，单次调用 `resolve_hyperliquid_spot_symbol_by_index` 预热缓存（命中后 $O(1)$ 零 HTTP 开销）。
pub async fn ensure_hyperliquid_spot_meta_warmed(
    client: &Client,
    info_url: &str,
    is_mainnet: bool,
) {
    if arb_venues::execution::venues::hyperliquid::is_hyperliquid_spot_meta_cached(is_mainnet) {
        return;
    }
    let trimmed = info_url.trim().trim_end_matches('/');
    let base_url = trimmed.strip_suffix("/info").unwrap_or(trimmed);
    let _ = arb_venues::execution::venues::hyperliquid::resolve_hyperliquid_spot_symbol_by_index(
        client, base_url, is_mainnet, 0,
    )
    .await;
}

pub(crate) async fn pull_hyperliquid_account_ledger(
    client: &Client,
    q: &ExchangeLedgerQuery<'_>,
    out_balances: &mut (Option<Decimal>, Option<Decimal>),
) -> anyhow::Result<(
    Vec<ExchangeSyncedPosition>,
    Vec<ExchangeSyncedOrder>,
    Vec<ExchangeSyncedTrade>,
)> {
    let (info_url, user_addr) = hyperliquid_info_target(q)?;
    pull_hyperliquid_account_ledger_at_info_url(
        client,
        &info_url,
        &user_addr,
        q.account_id,
        !q.wallet.is_testnet,
        out_balances,
    )
    .await
}

/// 按指定 `/info` 端点拉取 Hyperliquid 账户实仓、挂单与成交明细（冷启动自动预热对应网络 `spotMeta` 索引缓存）。
pub async fn pull_hyperliquid_account_ledger_at_info_url(
    client: &Client,
    info_url: &str,
    user_addr: &str,
    account_id: &str,
    is_mainnet: bool,
    out_balances: &mut (Option<Decimal>, Option<Decimal>),
) -> anyhow::Result<(
    Vec<ExchangeSyncedPosition>,
    Vec<ExchangeSyncedOrder>,
    Vec<ExchangeSyncedTrade>,
)> {
    ensure_hyperliquid_spot_meta_warmed(client, info_url, is_mainnet).await;
    let (state_res, open_res, hist_res, fills_res) = tokio::join!(
        post_hl_info(client, info_url, json!({ "type": "clearinghouseState", "user": user_addr })),
        post_hl_info(client, info_url, json!({ "type": "frontendOpenOrders", "user": user_addr })),
        post_hl_info(client, info_url, json!({ "type": "historicalOrders", "user": user_addr })),
        post_hl_info(client, info_url, json!({ "type": "userFills", "user": user_addr })),
    );

    let state_json = state_res?;
    let (_, _, perp_cash_usd, perp_eq_usd) =
        arb_venues::execution::venues::hyperliquid::parse_hyperliquid_cash_and_equity_breakdown(
            &state_json,
            None,
        );
    *out_balances = (Some(perp_cash_usd), Some(perp_eq_usd));
    let positions = parse_hyperliquid_positions_for_network(account_id, &state_json, Some(is_mainnet));

    let mut order_map: HashMap<String, ExchangeSyncedOrder> = HashMap::new();
    if let Ok(hist_json) = hist_res {
        for ord in parse_hyperliquid_historical_orders_for_network(
            account_id,
            &hist_json,
            Some(is_mainnet),
        ) {
            order_map.insert(ord.uid.clone(), ord);
        }
    }
    if let Ok(open_json) = open_res {
        let live_opens = parse_hyperliquid_open_orders_for_network(
            account_id,
            &open_json,
            Some(is_mainnet),
        );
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
    let mut orders: Vec<ExchangeSyncedOrder> = order_map.into_values().collect();
    let trades = match fills_res {
        Ok(fills_json) => parse_hyperliquid_user_fills_for_network(
            account_id,
            &fills_json,
            Some(is_mainnet),
        ),
        Err(_) => Vec::new(),
    };
    enrich_hyperliquid_orders_from_trades(&mut orders, &trades);
    Ok((positions, orders, trades))
}

/// 将已拉取的 Hyperliquid `userFills` 逐笔真实成交汇总回填至 `historicalOrders`（尤其是部分成交后撤单返回 `status: "canceled", sz: "0.0"` 的订单），确保 `executed_qty` 与 `avg_fill_price` 精确反映撤单前实际成交。
pub fn enrich_hyperliquid_orders_from_trades(
    orders: &mut [ExchangeSyncedOrder],
    trades: &[ExchangeSyncedTrade],
) {
    if orders.is_empty() || trades.is_empty() {
        return;
    }
    let mut fills_by_oid: HashMap<String, (Decimal, Decimal)> = HashMap::new();
    for tr in trades {
        let oid = tr.order_id.trim();
        if oid.is_empty() || tr.qty <= Decimal::ZERO || tr.price <= Decimal::ZERO {
            continue;
        }
        let entry = fills_by_oid
            .entry(oid.to_string())
            .or_insert((Decimal::ZERO, Decimal::ZERO));
        entry.0 += tr.qty;
        entry.1 += tr.qty * tr.price;
    }
    for ord in orders {
        let Some(&(trade_qty, trade_notional)) = fills_by_oid.get(ord.order_id.trim()) else {
            continue;
        };
        if trade_qty <= Decimal::ZERO {
            continue;
        }
        let vwap_px = if trade_notional > Decimal::ZERO {
            (trade_notional / trade_qty).normalize()
        } else {
            Decimal::ZERO
        };
        if ord.status == "CANCELED" || ord.executed_qty < trade_qty {
            ord.executed_qty = ord.executed_qty.max(trade_qty).normalize();
        }
        if vwap_px > Decimal::ZERO && (ord.status == "CANCELED" || ord.executed_qty > Decimal::ZERO)
        {
            ord.avg_fill_price = vwap_px;
        }
        let ref_px = if ord.avg_fill_price > Decimal::ZERO {
            ord.avg_fill_price
        } else {
            ord.price
        };
        let ref_qty = if ord.executed_qty > Decimal::ZERO {
            ord.executed_qty
        } else {
            ord.orig_qty
        };
        ord.notional_usd = (ref_qty * ref_px).round_dp(4);
    }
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

pub(crate) fn classify_hyperliquid_coin_for_network(
    raw_coin: &str,
    is_mainnet: Option<bool>,
) -> (String, InstrumentType) {
    let trimmed = raw_coin.trim();
    if let Some((b, q)) = arb_types::split_symbol(trimmed) {
        let b_canon = arb_venues::execution::venues::hyperliquid::canonical_hl_spot_token(b);
        let q_canon = arb_venues::execution::venues::hyperliquid::canonical_hl_spot_token(q);
        (format!("{b_canon}/{q_canon}"), InstrumentType::Spot)
    } else if let Some(idx_str) = trimmed.strip_prefix('@') {
        if let Ok(spot_idx) = idx_str.trim().parse::<u32>() {
            if let Some(sym) =
                arb_venues::execution::venues::hyperliquid::lookup_cached_hyperliquid_spot_symbol_by_index(
                    is_mainnet, spot_idx,
                )
            {
                return (sym, InstrumentType::Spot);
            }
        }
        (format!("{}/USDC", trimmed.to_uppercase()), InstrumentType::Spot)
    } else {
        (format!("{}/USDT", trimmed.to_uppercase()), InstrumentType::Perp)
    }
}

/// 解析 Hyperliquid `clearinghouseState.assetPositions` 实时永续合约仓位。
pub fn parse_hyperliquid_positions(
    account_id: &str,
    clearinghouse: &Value,
) -> Vec<ExchangeSyncedPosition> {
    parse_hyperliquid_positions_for_network(account_id, clearinghouse, None)
}

fn parse_hyperliquid_positions_for_network(
    account_id: &str,
    clearinghouse: &Value,
    is_mainnet: Option<bool>,
) -> Vec<ExchangeSyncedPosition> {
    let Some(arr) = clearinghouse.get("assetPositions").and_then(Value::as_array) else {
        return Vec::new();
    };
    let raw_ts = normalize_venue_timestamp_ms(parse_json_i64(clearinghouse.get("time")));
    let now_ms = if raw_ts > 0 {
        raw_ts
    } else {
        Utc::now().timestamp_millis()
    };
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
        let (symbol, _) = classify_hyperliquid_coin_for_network(coin, is_mainnet);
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
    parse_hyperliquid_open_orders_for_network(account_id, arr, None)
}

fn parse_hyperliquid_open_orders_for_network(
    account_id: &str,
    arr: &Value,
    is_mainnet: Option<bool>,
) -> Vec<ExchangeSyncedOrder> {
    let Some(items) = arr.as_array() else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|o| parse_single_hl_order_node(account_id, o, "OPEN", None, is_mainnet))
        .collect()
}

/// 解析 Hyperliquid `historicalOrders` 历史委托单（按同一 `uid` 保留最新终态事件，防止早期 `open` 状态覆盖后续撤单/成交状态）。
pub fn parse_hyperliquid_historical_orders(
    account_id: &str,
    arr: &Value,
) -> Vec<ExchangeSyncedOrder> {
    parse_hyperliquid_historical_orders_for_network(account_id, arr, None)
}

fn parse_hyperliquid_historical_orders_for_network(
    account_id: &str,
    arr: &Value,
    is_mainnet: Option<bool>,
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
        let Some(parsed) = parse_single_hl_order_node(
            account_id,
            ord,
            norm_st,
            (st_ts > 0).then_some(st_ts),
            is_mainnet,
        ) else {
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
    is_mainnet: Option<bool>,
) -> Option<ExchangeSyncedOrder> {
    let oid = parse_json_id_str(ord.get("oid"));
    let coin = ord.get("coin").and_then(Value::as_str)?;
    if oid.is_empty() || coin.trim().is_empty() {
        return None;
    }
    let (symbol, instrument) = classify_hyperliquid_coin_for_network(coin, is_mainnet);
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
    parse_hyperliquid_user_fills_for_network(account_id, arr, None)
}

pub fn parse_hyperliquid_user_fills_for_network(
    account_id: &str,
    arr: &Value,
    is_mainnet: Option<bool>,
) -> Vec<ExchangeSyncedTrade> {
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
            let ts = normalize_venue_timestamp_ms(parse_json_i64(item.get("time")));
            if ts <= 0 {
                return None;
            }
            let tid = if !tid_raw.is_empty() {
                tid_raw
            } else {
                format!("{}-{}", oid, ts)
            };
            let (symbol, instrument) = classify_hyperliquid_coin_for_network(coin, is_mainnet);
            let side = match item.get("side").and_then(Value::as_str).unwrap_or("B") {
                "A" | "S" | "SELL" | "sell" => Side::Sell,
                _ => Side::Buy,
            };
            let px = parse_json_decimal(item.get("px"));
            let qty = parse_json_decimal(item.get("sz"));
            let crossed = item.get("crossed").and_then(Value::as_bool).unwrap_or(false);
            let canon_tok = item
                .get("feeToken")
                .and_then(Value::as_str)
                .map(arb_venues::execution::venues::hyperliquid::canonical_hl_spot_token);
            let fee_asset = arb_venues::execution::venues::resolve_fee_asset_or_default(
                canon_tok.as_deref(),
                ExchangeId::Hyperliquid,
                instrument,
                side,
                &symbol,
            )
            .unwrap_or_default();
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
                fee_asset,
                realized_pnl_usd: parse_json_decimal(item.get("closedPnl")).round_dp(4),
                timestamp_ms: ts,
            })
        })
        .collect()
}

#[cfg(test)]
mod round6_ledger_tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::json;

    /// Round 6 Groups 1.3, 2.1 & 4.1 回归：
    /// 1. Hyperliquid `historicalOrders` 中 `"canceled"` 且 `sz == "0.0"` 的部分成交撤单，从 `trades` 回填精确 `executed_qty` 与 VWAP `avg_fill_price`；
    /// 2. Bybit `parse_bybit_positions` 在 `positionIM` 为 `"0"` 时从 `positionIMByMp` 提取保证金；
    /// 3. `CanonicalRoundTripLedger::evicted_tombstone_max_ts_ms` 在墓碑集未满（`<= capacity`）时恒为 `0`，唯有真正发生 FIFO 溢出弹出时才推进至被弹出墓碑的时间戳！
    #[test]
    fn round6_hl_canceled_order_trade_enrichment_bybit_im_by_mp_and_tombstone_eviction_watermark() {
        let mut ord = parse_single_hl_order_node(
            "hl-acc-1",
            &json!({
                "oid": 7001u64,
                "cloid": "0x1234567890abcdef1234567890abcdef",
                "coin": "ETH",
                "side": "B",
                "limitPx": "3100.0",
                "origSz": "2.0",
                "sz": "0.0",
                "timestamp": 1_780_000_000_000i64
            }),
            "CANCELED",
            Some(1_780_000_005_000),
            Some(true),
        )
        .expect("parse HL canceled order");
        assert_eq!(ord.executed_qty, Decimal::ZERO);

        let trades = parse_hyperliquid_user_fills_for_network(
            "hl-acc-1",
            &json!([
                { "oid": 7001u64, "tid": 11u64, "coin": "ETH", "side": "B", "px": "3080.0", "sz": "0.5", "fee": "0.5", "feeToken": "USDC", "time": 1_780_000_001_000i64 },
                { "oid": 7001u64, "tid": 12u64, "coin": "ETH", "side": "B", "px": "3100.0", "sz": "0.5", "fee": "0.5", "feeToken": "USDC", "time": 1_780_000_002_000i64 }
            ]),
            Some(true),
        );
        let mut orders = vec![ord.clone()];
        enrich_hyperliquid_orders_from_trades(&mut orders, &trades);
        ord = orders.remove(0);
        assert_eq!(ord.executed_qty, dec!(1.0));
        assert_eq!(ord.avg_fill_price, dec!(3090.0));

        // Bybit `positionIMByMp` 回退提取
        let bb_pos = crate::venues_cex::parse_bybit_positions(
            "bb-pm-1",
            &json!({
                "result": {
                    "list": [{
                        "symbol": "BTCUSDC",
                        "side": "Buy",
                        "size": "0.5",
                        "positionValue": "47500",
                        "avgPrice": "95000",
                        "markPrice": "95100",
                        "leverage": "10",
                        "positionIM": "0",
                        "positionIMByMp": "4755.125",
                        "updatedTime": "1780000000000"
                    }]
                }
            }),
        );
        assert_eq!(bb_pos.len(), 1);
        assert_eq!(bb_pos[0].symbol, "BTC/USDC");
        assert_eq!(bb_pos[0].margin_used_usd, dec!(4755.125));

        // `evicted_tombstone_max_ts_ms` 仅在墓碑集容量满溢出弹出时才推进
        let ledger = crate::round_trip::CanonicalRoundTripLedger::with_tombstone_capacity(2);
        let mk_exec = |ts: i64| -> arb_types::ExecutionReport {
            let id = uuid::Uuid::new_v4();
            arb_types::ExecutionReport {
                schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                execution_instance_id: Some("inst-tomb".to_string()),
                execution_id: id,
                opportunity_id: id,
                round_trip_id: id,
                execution_role: arb_types::ExecutionRole::Atomic,
                cost_model_version: None,
                strategy: arb_types::StrategyKind::Spatial,
                summary: "atomic".to_string(),
                status: arb_types::ExecutionStatus::Filled,
                notional_usd: dec!(1000),
                calibrated_ev_usd: None,
                realized_pnl_usd: dec!(1),
                total_fees_usd: Decimal::ZERO,
                leg_results: vec![
                    arb_types::LegExecutionResult {
                        leg_index: 0,
                        client_order_id: "b".to_string(),
                        account_id: Some("bn-sub".to_string()),
                        exchange: ExchangeId::Binance,
                        symbol: "ETH/USDT".to_string(),
                        instrument: InstrumentType::Spot,
                        side: Side::Buy,
                        requested_qty: Decimal::ONE,
                        filled_qty: Decimal::ONE,
                        avg_fill_price: dec!(1000),
                        fee_usd: Decimal::ZERO,
                        authoritative_fee_usd: Some(Decimal::ZERO),
                        fee_in_base_qty: Decimal::ZERO,
                        quote_to_usd_fx: Some(Decimal::ONE),
                        success: true,
                        is_rollback: false,
                        certainty: arb_types::OrderDeliveryCertainty::Confirmed,
                        exchange_order_id: Some(format!("ob-{ts}")),
                        error: None,
                        latency_us: 10,
                        execution_microstructure: None,
                    },
                    arb_types::LegExecutionResult {
                        leg_index: 1,
                        client_order_id: "s".to_string(),
                        account_id: Some("okx-sub".to_string()),
                        exchange: ExchangeId::Okx,
                        symbol: "ETH/USDT".to_string(),
                        instrument: InstrumentType::Perp,
                        side: Side::Sell,
                        requested_qty: Decimal::ONE,
                        filled_qty: Decimal::ONE,
                        avg_fill_price: dec!(1001),
                        fee_usd: Decimal::ZERO,
                        authoritative_fee_usd: Some(Decimal::ZERO),
                        fee_in_base_qty: Decimal::ZERO,
                        quote_to_usd_fx: Some(Decimal::ONE),
                        success: true,
                        is_rollback: false,
                        certainty: arb_types::OrderDeliveryCertainty::Confirmed,
                        exchange_order_id: Some(format!("os-{ts}")),
                        error: None,
                        latency_us: 10,
                        execution_microstructure: None,
                    },
                ],
                rollback_results: Vec::new(),
                total_latency_us: 20,
                timestamp_ms: ts,
                notes: String::new(),
            }
        };
        for ts in [1_000i64, 2_000, 3_000] {
            let ex = mk_exec(ts);
            let _ = ledger.ingest_execution(&ex, None).unwrap();
        }
        // 驱逐 2 条进容量为 2 的墓碑集 -> 尚未溢出，`evicted_tombstone_max_ts_ms` 必须严格为 0！
        assert_eq!(ledger.evict_closed_round_trips_to_cap(1), 2);
        assert_eq!(ledger.evicted_tombstone_max_ts_ms(), 0);
        // 再驱逐第 3 条 -> 第 1 条（ts=1_000）被弹出墓碑集，`evicted_tombstone_max_ts_ms` 精确推进到 1_000！
        assert_eq!(ledger.evict_closed_round_trips_to_cap(0), 1);
        assert_eq!(ledger.evicted_tombstone_max_ts_ms(), 1_000);
    }
}
