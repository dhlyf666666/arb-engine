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
    let day_cutoff_ms = Utc::now().timestamp_millis().saturating_sub(86_400_000);
    for raw_sym in &active_raw_syms {
        let ord_qs = format!("symbol={}&limit=60", raw_sym);
        if let Ok(ord_json) =
            binance_get_json(client, perp_base, "/fapi/v1/allOrders", &ord_qs, &q.wallet).await
        {
            orders.extend(parse_binance_orders(
                q.account_id,
                InstrumentType::Perp,
                &ord_json,
            ));
        }
        paginate_binance_symbol_trades(
            client,
            perp_base,
            "/fapi/v1/userTrades",
            raw_sym,
            InstrumentType::Perp,
            day_cutoff_ms,
            q,
            &mut trades,
        )
        .await;
    }
    Ok((positions, orders, trades))
}

/// 按币对分页拉取单日高频成交明细（每次最多 500 笔，满页且最早时间仍晚于 `cutoff_ms` 时通过 `fromId` 向前翻页，彻底消除单日 >150 笔截断）。
#[allow(clippy::too_many_arguments)]
async fn paginate_binance_symbol_trades(
    client: &Client,
    base_url: &str,
    trades_path: &str,
    raw_sym: &str,
    instrument: InstrumentType,
    cutoff_ms: i64,
    q: &ExchangeLedgerQuery<'_>,
    out: &mut Vec<ExchangeSyncedTrade>,
) {
    const PAGE_LIMIT: usize = 500;
    const MAX_PAGES: usize = 8;
    let mut next_from_id: Option<i64> = None;
    let mut seen_uids: HashSet<String> = HashSet::new();

    for _ in 0..MAX_PAGES {
        let qs = match next_from_id {
            Some(fid) => format!("symbol={}&fromId={}&limit={}", raw_sym, fid, PAGE_LIMIT),
            None => format!("symbol={}&limit={}", raw_sym, PAGE_LIMIT),
        };
        let Ok(trd_json) = binance_get_json(client, base_url, trades_path, &qs, &q.wallet).await
        else {
            break;
        };
        let Some(raw_arr) = trd_json.as_array() else {
            break;
        };
        if raw_arr.is_empty() {
            break;
        }
        let batch_len = raw_arr.len();
        let min_id = raw_arr
            .iter()
            .map(|r| parse_json_i64(r.get("id")))
            .filter(|&id| id > 0)
            .min()
            .unwrap_or(0);
        let min_ts = raw_arr
            .iter()
            .map(|r| parse_json_i64(r.get("time")))
            .filter(|&t| t > 0)
            .min()
            .unwrap_or(0);
        for tr in parse_binance_trades(q.account_id, instrument, &trd_json) {
            if seen_uids.insert(tr.uid.clone()) {
                out.push(tr);
            }
        }
        if batch_len < PAGE_LIMIT || min_ts <= cutoff_ms || min_id <= 1 {
            break;
        }
        let prev_from = (min_id - PAGE_LIMIT as i64).max(0);
        if Some(prev_from) == next_from_id {
            break;
        }
        next_from_id = Some(prev_from);
    }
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
    for hint in q.hint_symbols {
        let raw = to_exchange_symbol(ExchangeId::Binance, hint, InstrumentType::Spot);
        if !raw.is_empty() && !spot_raw_syms.contains(&raw) {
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
    let day_cutoff_ms = Utc::now().timestamp_millis().saturating_sub(86_400_000);
    for raw_sym in &spot_raw_syms {
        let ord_qs = format!("symbol={}&limit=50", raw_sym);
        if let Ok(ord_json) =
            binance_get_json(client, spot_base, "/api/v3/allOrders", &ord_qs, &q.wallet).await
        {
            orders.extend(parse_binance_orders(
                q.account_id,
                InstrumentType::Spot,
                &ord_json,
            ));
        }
        paginate_binance_symbol_trades(
            client,
            spot_base,
            "/api/v3/myTrades",
            raw_sym,
            InstrumentType::Spot,
            day_cutoff_ms,
            q,
            &mut trades,
        )
        .await;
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
        let raw_upd = normalize_venue_timestamp_ms(parse_json_i64(item.get("updateTime")));
        let updated_ms = if raw_upd > 0 {
            raw_upd
        } else {
            Utc::now().timestamp_millis()
        };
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
            let cum_quote = arb_venues::execution::venues::first_positive_json_decimal(
                item,
                &["cumQuote", "cummulativeQuoteQty"],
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
            let symbol = normalize_exchange_symbol(raw_sym, "USDT");
            let ts_ms = normalize_venue_timestamp_ms(parse_json_i64(item.get("time")));
            if ts_ms <= 0 {
                return None;
            }
            let fee_asset = arb_venues::execution::venues::resolve_fee_asset_or_default(
                item.get("commissionAsset").and_then(Value::as_str),
                ExchangeId::Binance,
                instrument,
                side,
                &symbol,
            )
            .unwrap_or_default();
            Some(ExchangeSyncedTrade {
                uid: format!("binance:{}:{}", instrument.as_str(), tid),
                account_id: account_id.to_string(),
                exchange: ExchangeId::Binance,
                symbol,
                instrument,
                trade_id: tid,
                order_id: parse_json_id_str(item.get("orderId")),
                side,
                role: if is_maker { "MAKER" } else { "TAKER" }.to_string(),
                price: px,
                qty,
                quote_qty_usd: quote_usd.round_dp(4),
                fee: parse_json_decimal(item.get("commission")).round_dp(6),
                fee_asset,
                realized_pnl_usd: parse_json_decimal(item.get("realizedPnl")).round_dp(4),
                timestamp_ms: ts_ms,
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
    let (pos_res, pend_res, hist_swap, hist_spot) = tokio::join!(
        okx_get_json(client, "/api/v5/account/positions", &q.wallet),
        okx_get_json(client, "/api/v5/trade/orders-pending", &q.wallet),
        okx_get_json(client, "/api/v5/trade/orders-history?instType=SWAP&limit=60", &q.wallet),
        okx_get_json(client, "/api/v5/trade/orders-history?instType=SPOT&limit=60", &q.wallet),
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
    // 分页拉取近 24 小时完整 OKX 现货与永续成交（每页 100 笔，通过 `after=billId` 游标续拉，解除单页截断）
    let mut trades = Vec::new();
    let mut seen_uids = HashSet::new();
    let day_cutoff_ms = Utc::now().timestamp_millis().saturating_sub(86_400_000);
    let mut after_bill: Option<String> = None;
    for _ in 0..10 {
        let path = match after_bill.as_deref() {
            Some(cursor) => format!("/api/v5/trade/fills?limit=100&after={}", cursor),
            None => "/api/v5/trade/fills?limit=100".to_string(),
        };
        let Ok(v) = okx_get_json(client, &path, &q.wallet).await else {
            break;
        };
        let raw_items = v.get("data").and_then(Value::as_array);
        let batch_len = raw_items.map_or(0, Vec::len);
        let last_bill_id = raw_items
            .and_then(|arr| arr.last())
            .map(|row| parse_json_id_str(row.get("billId")))
            .filter(|s| !s.is_empty());
        let min_ts = raw_items
            .into_iter()
            .flatten()
            .map(|row| parse_json_i64(row.get("ts")))
            .filter(|&t| t > 0)
            .min()
            .unwrap_or(0);
        for tr in parse_okx_fills_checked(q.account_id, &v)? {
            if seen_uids.insert(tr.uid.clone()) {
                trades.push(tr);
            }
        }
        if batch_len < 100 || min_ts <= day_cutoff_ms || last_bill_id.is_none() || last_bill_id == after_bill {
            break;
        }
        after_bill = last_bill_id;
    }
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
            margin_used_usd: arb_venues::execution::venues::first_positive_json_decimal(
                item,
                &["imr", "margin"],
            )
            .round_dp(4),
            updated_at_ms: {
                let raw_u = normalize_venue_timestamp_ms(parse_json_i64(item.get("uTime")));
                if raw_u > 0 {
                    raw_u
                } else {
                    Utc::now().timestamp_millis()
                }
            },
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
        let fee_asset = arb_venues::execution::venues::resolve_fee_asset_or_default(
            item.get("feeCcy").and_then(Value::as_str),
            ExchangeId::Okx,
            instrument,
            side,
            &symbol,
        )
        .unwrap_or_default();
        let ts_ms = normalize_venue_timestamp_ms(parse_json_i64(item.get("ts")));
        if ts_ms <= 0 {
            continue;
        }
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
            fee_asset,
            realized_pnl_usd: arb_venues::execution::venues::first_present_json_decimal(
                item,
                &["fillPnl", "pnl"],
            )
            .unwrap_or(Decimal::ZERO)
            .round_dp(4),
            timestamp_ms: ts_ms,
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
    let (pos_res, open_lin, open_spot, hist_lin, hist_spot) = tokio::join!(
        bybit_get_json(client, base, "/v5/position/list", "category=linear&settleCoin=USDT", &q.wallet),
        bybit_get_json(client, base, "/v5/order/realtime", "category=linear&settleCoin=USDT", &q.wallet),
        bybit_get_json(client, base, "/v5/order/realtime", "category=spot", &q.wallet),
        bybit_get_json(client, base, "/v5/order/history", "category=linear&limit=50", &q.wallet),
        bybit_get_json(client, base, "/v5/order/history", "category=spot&limit=50", &q.wallet),
    );
    let positions = parse_bybit_positions(q.account_id, &pos_res?);
    let open_lin_json = open_lin?;
    let mut order_map: HashMap<String, ExchangeSyncedOrder> = HashMap::new();
    for (inst, res) in [
        (InstrumentType::Perp, hist_lin.ok()),
        (InstrumentType::Spot, hist_spot.ok()),
        (InstrumentType::Spot, open_spot.ok()),
        (InstrumentType::Perp, Some(open_lin_json)),
    ] {
        if let Some(v) = res {
            for o in parse_bybit_orders(q.account_id, inst, &v) {
                order_map.insert(o.uid.clone(), o);
            }
        }
    }
    let mut trades = Vec::new();
    let day_cutoff_ms = Utc::now().timestamp_millis().saturating_sub(86_400_000);
    for (cat_name, inst) in [("linear", InstrumentType::Perp), ("spot", InstrumentType::Spot)] {
        let mut cursor: Option<String> = None;
        let mut seen_uids = HashSet::new();
        for _ in 0..10 {
            let qs = match cursor.as_deref() {
                Some(c) => format!("category={}&limit=100&cursor={}", cat_name, c),
                None => format!("category={}&limit=100", cat_name),
            };
            let Ok(v) = bybit_get_json(client, base, "/v5/execution/list", &qs, &q.wallet).await
            else {
                break;
            };
            let list_opt = v
                .get("result")
                .and_then(|r| r.get("list"))
                .and_then(Value::as_array);
            let batch_len = list_opt.map_or(0, Vec::len);
            let min_ts = list_opt
                .into_iter()
                .flatten()
                .map(|row| parse_json_i64(row.get("execTime")))
                .filter(|&t| t > 0)
                .min()
                .unwrap_or(0);
            for tr in parse_bybit_executions(q.account_id, inst, &v) {
                if seen_uids.insert(tr.uid.clone()) {
                    trades.push(tr);
                }
            }
            let next_cur = v
                .get("result")
                .and_then(|r| r.get("nextPageCursor"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && Some(*s) != cursor.as_deref())
                .map(String::from);
            if batch_len < 100 || min_ts <= day_cutoff_ms || next_cur.is_none() {
                break;
            }
            cursor = next_cur;
        }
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
            margin_used_usd: arb_venues::execution::venues::first_positive_json_decimal(
                item,
                &["positionIM", "positionIMByMp"],
            )
            .round_dp(4),
            updated_at_ms: {
                let raw_u = normalize_venue_timestamp_ms(parse_json_i64(item.get("updatedTime")));
                if raw_u > 0 {
                    raw_u
                } else {
                    Utc::now().timestamp_millis()
                }
            },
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
            let symbol = normalize_exchange_symbol(raw_sym, "USDT");
            // 严禁在 `feeCurrency` 为空时无脑回退 `"USDT"`（避免现货买单扣 `0.001 BTC` 被当成 `$0.001` 造成 95,000 倍漏记）！
            let fee_asset = arb_venues::execution::venues::resolve_fee_asset_or_default(
                item.get("feeCurrency").and_then(Value::as_str),
                ExchangeId::Bybit,
                instrument,
                side,
                &symbol,
            )
            .unwrap_or_default();
            let ts_ms = normalize_venue_timestamp_ms(parse_json_i64(item.get("execTime")));
            if ts_ms <= 0 {
                return None;
            }
            Some(ExchangeSyncedTrade {
                uid: format!("bybit:{}:{}", instrument.as_str(), tid),
                account_id: account_id.to_string(),
                exchange: ExchangeId::Bybit,
                symbol,
                instrument,
                trade_id: tid,
                order_id: parse_json_id_str(item.get("orderId")),
                side,
                role: if is_maker { "MAKER" } else { "TAKER" }.to_string(),
                price: px,
                qty,
                quote_qty_usd: (if val > Decimal::ZERO { val } else { px * qty }).round_dp(4),
                fee: parse_json_decimal(item.get("execFee")).round_dp(8),
                fee_asset,
                realized_pnl_usd: parse_json_decimal(item.get("closedPnl")).round_dp(4),
                timestamp_ms: ts_ms,
            })
        })
        .collect()
}

// ======================= 5. AstralX 与 Hotcoin 实盘仓位、挂单与成交权威对账同步（Fail-Closed） =======================

pub(crate) async fn astralx_get_json(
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
        let raw_contracts = arb_venues::execution::venues::first_present_json_decimal(
            item,
            &["position", "positionAmt", "available", "total"],
        )
        .filter(|d| !d.is_zero())
        .unwrap_or_else(|| {
            arb_venues::execution::venues::first_positive_json_decimal(
                item,
                &["position", "positionAmt", "available", "total"],
            )
        });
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
        let entry_px = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["avgPrice", "entryPrice"],
        );
        let mark_px = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["markPrice", "indexPrice"],
        );
        let ref_px = if mark_px > Decimal::ZERO { mark_px } else { entry_px };
        let notional = (qty * ref_px).round_dp(4);
        let liq_raw = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["flp", "liquidationPrice", "liqPrice"],
        );
        let lev = parse_json_decimal(item.get("leverage")).max(Decimal::ONE);
        let margin = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["margin", "positionMargin"],
        );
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
            unrealized_pnl_usd: arb_venues::execution::venues::first_present_json_decimal(
                item,
                &["unrealizedPnl", "profit"],
            )
            .unwrap_or(Decimal::ZERO)
            .round_dp(4),
            cumulative_funding_usd: Decimal::ZERO,
            leverage: lev,
            margin_mode: "cross".to_string(),
            margin_used_usd: if margin > Decimal::ZERO {
                margin.round_dp(4)
            } else {
                (notional / lev).round_dp(4)
            },
            updated_at_ms: {
                let raw_u = normalize_venue_timestamp_ms(parse_json_i64(item.get("updatedTime")));
                if raw_u > 0 {
                    raw_u
                } else {
                    Utc::now().timestamp_millis()
                }
            },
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
    for h in q.hint_symbols {
        push_unique_upper_symbol(&mut active_syms, h);
    }
    for p in &positions {
        push_unique_upper_symbol(&mut active_syms, &p.symbol);
    }
    for asset in q.spot_assets {
        let up = asset.trim().to_uppercase();
        if !up.is_empty() && !matches!(up.as_str(), "USDT" | "USDC" | "FDUSD" | "USD") {
            push_unique_upper_symbol(&mut active_syms, &format!("{}/USDT", up));
        }
    }
    active_syms.truncate(16);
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

pub(crate) async fn hotcoin_get_json(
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
        let pos_qty = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["amount", "total", "positionAmt"],
        );
        let qty = if pos_qty > Decimal::ZERO {
            pos_qty
        } else {
            arb_venues::execution::venues::first_present_json_decimal(
                item,
                &["amount", "total", "positionAmt"],
            )
            .unwrap_or(Decimal::ZERO)
            .abs()
        };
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
        let entry_px = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["avgPrice", "openPrice", "entryPrice"],
        );
        let mark_px = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["markPrice", "lastPrice"],
        );
        let ref_px = if mark_px > Decimal::ZERO { mark_px } else { entry_px };
        let notional = (qty * ref_px).round_dp(4);
        let liq_raw = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["liquidatePrice", "liquidationPrice"],
        );
        let lev = parse_json_decimal(item.get("leverage")).max(Decimal::ONE);
        let margin = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["margin", "holdMargin"],
        );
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
            unrealized_pnl_usd: arb_venues::execution::venues::first_present_json_decimal(
                item,
                &["unrealizedPnl", "profit"],
            )
            .unwrap_or(Decimal::ZERO)
            .round_dp(4),
            cumulative_funding_usd: Decimal::ZERO,
            leverage: lev,
            margin_mode: "cross".to_string(),
            margin_used_usd: if margin > Decimal::ZERO {
                margin.round_dp(4)
            } else {
                (notional / lev).round_dp(4)
            },
            updated_at_ms: {
                let raw_m = normalize_venue_timestamp_ms(parse_json_i64(item.get("mtime")));
                if raw_m > 0 {
                    raw_m
                } else {
                    Utc::now().timestamp_millis()
                }
            },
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
                .or_else(|| d.get("entrutsHis"))
                .or_else(|| d.get("orders"))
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
        let avg_px = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["avgPrice", "filledPrice", "dealPrice"],
        );
        let orig_qty = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["amount", "count", "tradeAmount", "origQty"],
        );
        let parsed_st = arb_venues::execution::venues::parse_hotcoin_order_status(item, instrument);
        let exec_qty =
            arb_venues::execution::venues::extract_order_filled_qty_with_remaining_fallback(
                item,
                &[
                    "filledAmount",
                    "dealAmount",
                    "executedQty",
                    "executeQty",
                    "filled_qty",
                    "cumExecQty",
                ],
                &["amount", "count", "tradeAmount", "origQty"],
                &["leftCount", "remainAmount", "leavesQty"],
                parsed_st.is_explicit_filled,
                parsed_st.is_non_fill_terminal_or_canceling,
            );
        let status = if parsed_st.is_explicit_filled
            || (orig_qty > Decimal::ZERO && exec_qty >= orig_qty)
        {
            "FILLED"
        } else if parsed_st.canonical_status == "REJECTED" {
            "REJECTED"
        } else if parsed_st.is_terminal && parsed_st.is_non_fill_terminal_or_canceling {
            "CANCELED"
        } else if exec_qty > Decimal::ZERO && (orig_qty <= Decimal::ZERO || exec_qty < orig_qty) {
            "PARTIALLY_FILLED"
        } else {
            "OPEN"
        };
        let raw_c = normalize_venue_timestamp_ms(
            parse_json_i64(item.get("createdAt").or_else(|| item.get("ctime"))),
        );
        let c_ms = if raw_c > 0 {
            raw_c
        } else {
            Utc::now().timestamp_millis()
        };
        let raw_u = normalize_venue_timestamp_ms(
            parse_json_i64(item.get("mtime").or_else(|| item.get("updatedTime"))),
        );
        let u_ms = if raw_u > 0 { raw_u.max(c_ms) } else { c_ms };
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
            updated_at_ms: u_ms,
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
        let px = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["filledPrice", "dealPrice", "price"],
        );
        let qty = arb_venues::execution::venues::first_positive_json_decimal(
            item,
            &["filledAmount", "dealAmount", "count", "amount"],
        );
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
        // 历史成交时间戳必须严格按秒/毫秒归一化，严禁 `.max(Utc::now())` 篡改历史时间；缺失合法时间戳（<= 0）直接拒收跳过！
        let ts_ms = normalize_venue_timestamp_ms(parse_json_i64(
            item.get("createdAt")
                .or_else(|| item.get("ctime"))
                .or_else(|| item.get("timestamp"))
                .or_else(|| item.get("time")),
        ));
        if ts_ms <= 0 {
            continue;
        }
        let fee_asset = arb_venues::execution::venues::resolve_fee_asset_or_default(
            item.get("feeCurrency")
                .or_else(|| item.get("feeAsset"))
                .and_then(Value::as_str),
            ExchangeId::Hotcoin,
            instrument,
            side,
            &symbol,
        )
        .unwrap_or_default();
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
            realized_pnl_usd: arb_venues::execution::venues::first_present_json_decimal(
                item,
                &["pnl", "profit"],
            )
            .unwrap_or(Decimal::ZERO)
            .round_dp(4),
            timestamp_ms: ts_ms,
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
    for h in q.hint_symbols {
        push_unique_upper_symbol(&mut active_syms, h);
    }
    for p in &positions {
        push_unique_upper_symbol(&mut active_syms, &p.symbol);
    }
    for asset in q.spot_assets {
        let up = asset.trim().to_uppercase();
        if !up.is_empty() && !matches!(up.as_str(), "USDT" | "USDC" | "FDUSD" | "USD") {
            push_unique_upper_symbol(&mut active_syms, &format!("{}/USDT", up));
        }
    }
    active_syms.truncate(16);

    let mut order_map: HashMap<String, ExchangeSyncedOrder> = HashMap::new();
    let mut trades = Vec::new();
    for (idx, sym) in active_syms.iter().enumerate() {
        let spot_code = to_exchange_symbol(ExchangeId::Hotcoin, sym, InstrumentType::Spot);
        let perp_code = to_exchange_symbol(ExchangeId::Hotcoin, sym, InstrumentType::Perp);
        let perp_path = format!("/api/v1/perpetual/products/{}/orders", perp_code);
        let perp_hist_path = format!("/api/v1/perpetual/products/{}/history-orders", perp_code);
        let spot_extra = [
            ("symbol", spot_code.clone()),
            ("type", "1".to_string()),
            ("count", "50".to_string()),
        ];
        let spot_entrust_hist_extra = [
            ("symbol", spot_code.clone()),
            ("type", "2".to_string()),
            ("count", "50".to_string()),
        ];
        let spot_hist_extra = [("symbol", spot_code.clone()), ("count", "50".to_string())];
        let (sp_ord, sp_entrust_hist, sp_hist, pp_ord, pp_hist) = tokio::join!(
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
                spot_base,
                "api.hotcoinfin.com",
                "/v1/order/entrust",
                InstrumentType::Spot,
                &spot_entrust_hist_extra,
                &q.wallet,
            ),
            hotcoin_get_json(
                client,
                spot_base,
                "api.hotcoinfin.com",
                "/v1/order/history",
                InstrumentType::Spot,
                &spot_hist_extra,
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
            hotcoin_get_json(
                client,
                perp_base,
                "api-ct.hotcoin.fit",
                &perp_hist_path,
                InstrumentType::Perp,
                &[],
                &q.wallet,
            ),
        );
        for (inst, res) in [
            (InstrumentType::Spot, sp_hist.ok()),
            (InstrumentType::Spot, sp_entrust_hist.ok()),
            (InstrumentType::Perp, pp_hist.ok()),
            (InstrumentType::Spot, sp_ord.ok()),
            (InstrumentType::Perp, pp_ord.ok()),
        ] {
            if let Some(val) = res {
                for ord in parse_hotcoin_orders_array(q.account_id, inst, sym, &val) {
                    order_map
                        .entry(ord.uid.clone())
                        .and_modify(|prev| {
                            if ord.executed_qty > prev.executed_qty
                                || crate::is_open_order_status(&ord.status)
                                    != crate::is_open_order_status(&prev.status)
                                || ord.updated_at_ms >= prev.updated_at_ms
                            {
                                let max_exec = prev.executed_qty.max(ord.executed_qty);
                                *prev = ord.clone();
                                prev.executed_qty = max_exec;
                            }
                        })
                        .or_insert(ord);
                }
            }
        }
        if idx < 8 {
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

    Ok((positions, order_map.into_values().collect(), trades))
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

    #[test]
    fn r2_historical_trade_timestamps_never_clamped_to_now_and_missing_ts_rejected() {
        let past_sec = 1_760_000_005i64; // 10-digit Unix seconds
        let past_ms = 1_760_000_005_000i64;
        let hc_trades_json = json!({
            "code": 200,
            "data": {
                "matchResults": [
                    // 合法秒级历史时间戳 -> 必须精确归一化为 past_ms，绝不可被 .max(Utc::now()) 篡改！
                    { "id": 101, "symbol": "btc_usdt", "type": "buy", "price": "90000", "amount": "0.1", "fees": "0.0001", "createdAt": past_sec },
                    // 缺失时间戳 -> 历史成交必须直接跳过拒收！
                    { "id": 102, "symbol": "btc_usdt", "type": "buy", "price": "90000", "amount": "0.1", "fees": "0.0001" }
                ]
            }
        });
        let parsed = parse_hotcoin_trades_array(
            "acc-hc",
            InstrumentType::Spot,
            "BTC/USDT",
            &hc_trades_json,
        );
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].trade_id, "101");
        assert_eq!(parsed[0].timestamp_ms, past_ms);

        // 实时仓位快照若携带真实过去 mtime 必须原样保留，仅在缺失时回退 now_ms
        let hc_pos_json = json!({
            "code": 200,
            "data": {
                "list": [
                    { "contractCode": "ethusdt", "amount": "2.0", "side": "long", "avgPrice": "3000", "markPrice": "3010", "mtime": past_ms }
                ]
            }
        });
        let pos = parse_hotcoin_perp_positions("acc-hc", &hc_pos_json);
        assert_eq!(pos.len(), 1);
        assert_eq!(pos[0].updated_at_ms, past_ms);

        // Hotcoin `/v1/order/matchresults` 仅返回 `filledPrice` + `filledAmount` 时必须无损解析成交均价与数量
        let hc_filled_px_json = json!({
            "code": 200,
            "data": {
                "matchResults": [
                    {
                        "id": 998877,
                        "orderId": 554433,
                        "symbol": "eth_usdt",
                        "type": "buy-limit",
                        "filledPrice": "3412.75",
                        "filledAmount": "1.25",
                        "fees": "0.00125",
                        "feeCurrency": "ETH",
                        "createdAt": past_ms
                    }
                ]
            }
        });
        let filled_px_trades = parse_hotcoin_trades_array(
            "acc-hc",
            InstrumentType::Spot,
            "ETH/USDT",
            &hc_filled_px_json,
        );
        assert_eq!(filled_px_trades.len(), 1);
        assert_eq!(filled_px_trades[0].price, dec!(3412.75));
        assert_eq!(filled_px_trades[0].qty, dec!(1.25));
        assert_eq!(filled_px_trades[0].fee_asset, "ETH");

        // R4 终审对抗回归（第 2 组）：Hotcoin 返回 `"price": "0"` / `""` + `"filledPrice": "3412.75"` 及 `"amount": "0"` + `"filledAmount": "1.25"` 时，
        // 严禁被 0 或空串短路为 0，且冷缓存独立进程 `pull_hyperliquid_account_ledger` 自动预热 `spotMeta` 精确还原 `@107` 与 `"USDT0"`！
        let hc_zero_price_json = json!({
            "code": 200,
            "data": {
                "matchResults": [
                    {
                        "id": 998878,
                        "orderId": 554434,
                        "symbol": "eth_usdt",
                        "type": "buy-market",
                        "price": "0",
                        "dealPrice": "",
                        "filledPrice": "3412.75",
                        "amount": "0",
                        "count": null,
                        "filledAmount": "1.25",
                        "fees": "0.00125",
                        "feeCurrency": "ETH",
                        "createdAt": past_ms
                    }
                ]
            }
        });
        let zero_short_circuit_trades = parse_hotcoin_trades_array(
            "acc-hc",
            InstrumentType::Spot,
            "ETH/USDT",
            &hc_zero_price_json,
        );
        assert_eq!(zero_short_circuit_trades.len(), 1);
        assert_eq!(zero_short_circuit_trades[0].price, dec!(3412.75));
        assert_eq!(zero_short_circuit_trades[0].qty, dec!(1.25));
    }

    #[tokio::test]
    async fn r4_cold_cache_hyperliquid_ledger_auto_warms_spot_meta_and_normalizes_wrapped_fee_tokens()
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        arb_venues::execution::venues::hyperliquid::clear_hyperliquid_spot_meta_cache_for_network(
            true,
        );
        assert!(
            !arb_venues::execution::venues::hyperliquid::is_hyperliquid_spot_meta_cached(true)
        );

        let now_ms = Utc::now().timestamp_millis();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16_384];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let req_txt = String::from_utf8_lossy(&buf[..n]);
                    let body_str = req_txt
                        .split("\r\n\r\n")
                        .nth(1)
                        .unwrap_or("{}");
                    let body: Value = serde_json::from_str(body_str).unwrap_or_else(|_| json!({}));
                    let resp_val =
                        match body.get("type").and_then(Value::as_str).unwrap_or_default() {
                            "spotMeta" => json!({
                                "tokens": [
                                    { "index": 0, "name": "USDC", "szDecimals": 8 },
                                    { "index": 150, "name": "HYPE", "szDecimals": 2 },
                                    { "index": 197, "name": "UBTC", "szDecimals": 5 },
                                    { "index": 268, "name": "USDT0", "szDecimals": 6 }
                                ],
                                "universe": [
                                    { "index": 107, "tokens": [150, 0] },
                                    { "index": 142, "tokens": [197, 268] }
                                ]
                            }),
                            "clearinghouseState" => json!({
                                "marginSummary": { "accountValue": "1000.0" },
                                "withdrawable": "1000.0",
                                "assetPositions": []
                            }),
                            "spotClearinghouseState" => json!({ "balances": [] }),
                            "frontendOpenOrders" | "openOrders" => json!([]),
                            "userFills" | "userFillsByTime" => json!([
                                {
                                    "coin": "@107",
                                    "px": "25.50",
                                    "sz": "10.0",
                                    "side": "A",
                                    "time": now_ms - 1_000,
                                    "oid": 8801,
                                    "tid": 9901,
                                    "fee": "0.08925",
                                    "feeToken": "USDC",
                                    "closedPnl": "0.0",
                                    "crossed": true
                                },
                                {
                                    "coin": "@142",
                                    "px": "95000.0",
                                    "sz": "0.1",
                                    "side": "A",
                                    "time": now_ms - 500,
                                    "oid": 8802,
                                    "tid": 9902,
                                    "fee": "3.325",
                                    "feeToken": "USDT0",
                                    "closedPnl": "0.0",
                                    "crossed": true
                                }
                            ]),
                            _ => json!([]),
                        };
                    let resp_body = resp_val.to_string();
                    let http_resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = sock.write_all(http_resp.as_bytes()).await;
                });
            }
        });

        let client = reqwest::Client::new();
        let mut out_balances = (None, None);
        let (_positions, _orders, trades) =
            crate::venue_hyperliquid::pull_hyperliquid_account_ledger_at_info_url(
                &client,
                &format!("http://{addr}/info"),
                "0x1111111111111111111111111111111111111111",
                "hl-cold-acc",
                true,
                &mut out_balances,
            )
            .await
            .expect("pull_hyperliquid_account_ledger_at_info_url succeeded");
        srv.abort();

        assert!(
            arb_venues::execution::venues::hyperliquid::is_hyperliquid_spot_meta_cached(true),
            "pull_hyperliquid_account_ledger MUST auto-warm cold spotMeta cache"
        );
        assert_eq!(trades.len(), 2);
        let t_hype = trades.iter().find(|t| t.trade_id == "9901").unwrap();
        assert_eq!(t_hype.symbol, "HYPE/USDC");
        assert_eq!(t_hype.instrument, InstrumentType::Spot);
        let t_btc = trades.iter().find(|t| t.trade_id == "9902").unwrap();
        assert_eq!(t_btc.symbol, "BTC/USDT");
        assert_eq!(t_btc.instrument, InstrumentType::Spot);
        assert_eq!(t_btc.fee_asset, "USDT");

        // R5: OKX cross margin `"margin": ""` MUST NOT short-circuit `"imr": "9500.00"`!
        let okx_cross_resp = json!({
            "code": "0",
            "data": [{
                "instId": "BTC-USDT-SWAP",
                "mgnMode": "cross",
                "pos": "100",
                "posSide": "net",
                "avgPx": "95000",
                "markPx": "95000",
                "lever": "10",
                "margin": "",
                "imr": "9500.00",
                "uTime": "1780000000000"
            }]
        });
        let okx_pos = parse_okx_positions_checked("acc-okx-uta", &okx_cross_resp).unwrap();
        assert_eq!(okx_pos.len(), 1);
        assert_eq!(okx_pos[0].quantity, dec!(1.0));
        assert_eq!(okx_pos[0].margin_used_usd, dec!(9_500));

        // R5: Hotcoin orders `"filledAmount": "0"` MUST NOT short-circuit `"dealAmount"` or `leftCount`!
        let hc_ord_resp = json!({
            "code": 200,
            "data": {
                "entrutsCur": [
                    { "id": 1001, "symbol": "btc_usdt", "type": "buy", "price": "95000", "count": "2.0", "filledAmount": "0", "dealAmount": "0.8", "leftCount": "1.2", "avgPrice": "0", "filledPrice": "94950", "createdAt": 1_780_000_000_000i64 },
                    { "id": 1002, "symbol": "btc_usdt", "type": "buy", "price": "95000", "count": "2.0", "filledAmount": "0", "dealAmount": "0", "leftCount": "0.5", "filledPrice": "94980", "createdAt": 1_780_000_000_000i64 }
                ]
            }
        });
        let hc_ords =
            parse_hotcoin_orders_array("acc-hc", InstrumentType::Spot, "BTC/USDT", &hc_ord_resp);
        assert_eq!(hc_ords.len(), 2);
        assert_eq!(hc_ords[0].executed_qty, dec!(0.8));
        assert_eq!(hc_ords[0].avg_fill_price, dec!(94_950));
        assert_eq!(hc_ords[1].executed_qty, dec!(1.5));
        assert_eq!(hc_ords[1].avg_fill_price, dec!(94_980));
    }
}
