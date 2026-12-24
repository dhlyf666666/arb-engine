//! Hyperliquid L1 原生订单簿协议适配器：负责资产 Universe 元数据与杠杆上限缓存、5 位有效数字价格归整、EIP-712 发单/撤单、超时成交对账及子钱包链上授权核验。

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use dashmap::DashMap;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};

use crate::config::ExchangeEndpointConfig;
use crate::execution::venues::hyperliquid_signer::{
    format_hl_wire_decimal, normalize_eth_address, HyperliquidEip712Signer, HyperliquidOrderWire,
};
use crate::execution::venues::vault::CredentialVault;
use crate::execution::venues::{
    accumulate_positive_balance, extract_venue_order_updated_at_ms,
    is_within_order_archive_lag_window, parse_json_decimal, quantize_down_to_step,
    quantize_price_to_tick, send_order_http, VenueOrderFill, VenueOrderResult, VenuePlaceError,
};
use crate::market::store::MarketStore;
use crate::types::{
    split_symbol, ExchangeId, InstrumentType, MakerOrderProgress, OrderRequest, OrderType, Side,
};

type HlAssetCacheKey = (bool, InstrumentType, String);

fn hl_nonce_registry() -> &'static DashMap<String, AtomicI64> {
    static NONCES: std::sync::OnceLock<DashMap<String, AtomicI64>> = std::sync::OnceLock::new();
    NONCES.get_or_init(DashMap::new)
}

/// 生成按签名钱包地址严格单调递增的毫秒级 L1 Nonce（`max(now_ms, prev + 1)`），彻底消除同毫秒并发双腿报单/撤单的 `duplicate nonce` 碰撞。
pub fn next_hyperliquid_nonce_ms(signer_addr: &str, clock_offset_ms: i64) -> u64 {
    let now_ms = (Utc::now().timestamp_millis() + clock_offset_ms).max(1);
    let key = signer_addr.trim().to_ascii_lowercase();
    let entry = hl_nonce_registry()
        .entry(key)
        .or_insert_with(|| AtomicI64::new(0));
    let mut prev = entry.load(Ordering::SeqCst);
    loop {
        let next = now_ms.max(prev + 1);
        match entry.compare_exchange(prev, next, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return next as u64,
            Err(actual) => prev = actual,
        }
    }
}

/// 从 `client_order_id` 确定性派生 Hyperliquid L1 128-bit `cloid`（`0x` + `SHA-256` 前 16 字节的 32 位小写十六进制）。
pub fn derive_hyperliquid_cloid_hex(client_order_id: &str) -> String {
    let trimmed = client_order_id.trim();
    if let Some(raw_hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        if raw_hex.len() == 32 && raw_hex.chars().all(|c| c.is_ascii_hexdigit()) {
            return format!("0x{}", raw_hex.to_ascii_lowercase());
        }
    }
    let digest = Sha256::digest(trimmed.as_bytes());
    format!("0x{}", hex::encode(&digest[..16]))
}

fn hl_asset_cache() -> &'static DashMap<HlAssetCacheKey, (u32, u32)> {
    static CACHE: std::sync::OnceLock<DashMap<HlAssetCacheKey, (u32, u32)>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

fn hl_perp_max_leverage_cache() -> &'static DashMap<(bool, String), u32> {
    static MAX_LEV_CACHE: std::sync::OnceLock<DashMap<(bool, String), u32>> =
        std::sync::OnceLock::new();
    MAX_LEV_CACHE.get_or_init(DashMap::new)
}

fn hl_spot_index_symbol_cache() -> &'static DashMap<(bool, u32), String> {
    static SPOT_IDX_CACHE: std::sync::OnceLock<DashMap<(bool, u32), String>> =
        std::sync::OnceLock::new();
    SPOT_IDX_CACHE.get_or_init(DashMap::new)
}

fn hl_spot_meta_warmed() -> &'static DashMap<bool, bool> {
    static WARMED: std::sync::OnceLock<DashMap<bool, bool>> = std::sync::OnceLock::new();
    WARMED.get_or_init(DashMap::new)
}

/// 判断指定网络（`is_mainnet`）的 Hyperliquid `spotMeta` 索引缓存是否已完成预热。
pub fn is_hyperliquid_spot_meta_cached(is_mainnet: bool) -> bool {
    hl_spot_meta_warmed()
        .get(&is_mainnet)
        .is_some_and(|v| *v.value())
}

/// 清空指定网络（`is_mainnet`）的内存 `spotMeta` 索引缓存（供冷启动预热验证与网络刷新使用）。
pub fn clear_hyperliquid_spot_meta_cache_for_network(is_mainnet: bool) {
    hl_spot_meta_warmed().remove(&is_mainnet);
    hl_spot_index_symbol_cache().retain(|(net, _), _| *net != is_mainnet);
    hl_asset_cache().retain(|(net, inst, _), _| !(*net == is_mainnet && *inst == InstrumentType::Spot));
}

/// 将 Hyperliquid L1 包装现货代币符号归一化为全局标准资产代码（SSOT：`UBTC -> BTC`、`UETH -> ETH`、`USOL -> SOL`、`USDT0 -> USDT`）。
pub fn canonical_hl_spot_token(raw: &str) -> String {
    let up = raw.trim().to_ascii_uppercase();
    match up.as_str() {
        "UBTC" => "BTC".to_string(),
        "UETH" => "ETH".to_string(),
        "USOL" => "SOL".to_string(),
        "USDT0" => "USDT".to_string(),
        _ => up,
    }
}

fn build_hl_spot_cache_key(symbol: &str) -> String {
    let (base, quote) = split_symbol(symbol).unwrap_or((symbol, "USDC"));
    let b = base.trim().to_uppercase();
    let q = quote.trim().to_uppercase();
    format!(
        "{}/{}",
        canonical_hl_spot_token(&b),
        canonical_hl_spot_token(&q)
    )
}

fn resolve_hyperliquid_endpoint(
    cfg: &ExchangeEndpointConfig,
    vault: &CredentialVault,
) -> (String, bool) {
    let raw = cfg.perp_rest_url.trim_end_matches('/');
    let is_local_mock = raw.contains("127.0.0.1") || raw.contains("localhost");
    let is_testnet = vault.active_is_testnet(ExchangeId::Hyperliquid)
        || raw.to_ascii_lowercase().contains("testnet");
    let base_url = if is_testnet && !is_local_mock {
        "https://api.hyperliquid-testnet.xyz".to_string()
    } else {
        raw.to_string()
    };
    (base_url, !is_testnet)
}

/// 拉取并内存缓存 Hyperliquid L1 `meta` / `spotMeta` 中的资产索引 ID 与数量精度位数（现货按 `(base, quote)` 复合键缓存并兼容 `UBTC`/`UETH`/`USDT0` 包装资产别名）。
pub async fn resolve_hyperliquid_asset_meta(
    client: &Client,
    base_url: &str,
    is_mainnet: bool,
    instrument: InstrumentType,
    symbol: &str,
) -> Result<(u32, u32)> {
    let lookup_symbol = match instrument {
        InstrumentType::Perp => split_symbol(symbol)
            .map(|(b, _)| b)
            .unwrap_or(symbol)
            .trim()
            .to_uppercase(),
        InstrumentType::Spot => build_hl_spot_cache_key(symbol),
    };
    let cache_key = (is_mainnet, instrument, lookup_symbol.clone());
    if let Some(hit) = hl_asset_cache().get(&cache_key) {
        return Ok(*hit.value());
    }

    let info_url = format!("{}/info", base_url.trim_end_matches('/'));
    if instrument == InstrumentType::Perp {
        let meta: Value = client
            .post(&info_url)
            .json(&json!({ "type": "meta" }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if let Some(arr) = meta["universe"].as_array() {
            for (idx, item) in arr.iter().enumerate() {
                if let Some(name) = item["name"].as_str() {
                    let norm_coin = name.trim().to_uppercase();
                    let sz_d = (item["szDecimals"].as_u64().unwrap_or(3) as u32).min(8);
                    hl_asset_cache().insert(
                        (is_mainnet, InstrumentType::Perp, norm_coin.clone()),
                        (idx as u32, sz_d),
                    );
                    if let Some(max_lev) = item["maxLeverage"].as_u64().filter(|&v| v >= 1) {
                        hl_perp_max_leverage_cache().insert((is_mainnet, norm_coin), max_lev as u32);
                    }
                }
            }
        }
    } else {
        let meta: Value = client
            .post(&info_url)
            .json(&json!({ "type": "spotMeta" }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        cache_hyperliquid_spot_meta(&meta, is_mainnet);
    }

    hl_asset_cache()
        .get(&cache_key)
        .map(|v| *v.value())
        .with_context(|| format!("Hyperliquid asset '{}' not found in L1 universe", lookup_symbol))
}

/// 查询并缓存 Hyperliquid 永续合约在 `meta.universe` 中声明的单币最高允许杠杆倍数。
pub async fn resolve_hyperliquid_perp_max_leverage(
    client: &Client,
    base_url: &str,
    is_mainnet: bool,
    symbol: &str,
) -> Result<Option<Decimal>> {
    let coin = split_symbol(symbol)
        .map(|(b, _)| b)
        .unwrap_or(symbol)
        .trim()
        .to_uppercase();
    if let Some(hit) = hl_perp_max_leverage_cache().get(&(is_mainnet, coin.clone())) {
        return Ok(Some(Decimal::from(*hit.value())));
    }
    let _ = resolve_hyperliquid_asset_meta(client, base_url, is_mainnet, InstrumentType::Perp, symbol)
        .await?;
    Ok(hl_perp_max_leverage_cache()
        .get(&(is_mainnet, coin))
        .map(|v| Decimal::from(*v.value())))
}

/// 解析并写入 Hyperliquid `spotMeta` 资产索引与 `@<spot_index> -> BASE/QUOTE` 现货币对映射缓存。
pub fn cache_hyperliquid_spot_meta(meta: &Value, is_mainnet: bool) {
    let (Some(tokens), Some(universe)) = (meta["tokens"].as_array(), meta["universe"].as_array())
    else {
        return;
    };
    let mut tok_map: HashMap<u64, (String, u32)> = HashMap::new();
    for t in tokens {
        if let (Some(i), Some(n)) = (t["index"].as_u64(), t["name"].as_str()) {
            let sz_d = (t["szDecimals"].as_u64().unwrap_or(2) as u32).min(8);
            tok_map.insert(i, (n.trim().to_uppercase(), sz_d));
        }
    }
    for pair in universe {
        let Some(pt) = pair["tokens"].as_array() else {
            continue;
        };
        let Some(spot_idx) = pair["index"].as_u64() else {
            continue;
        };
        let Some(b_idx) = pt.first().and_then(Value::as_u64) else {
            continue;
        };
        let Some((raw_base, sz_d)) = tok_map.get(&b_idx) else {
            continue;
        };
        let raw_quote = pt
            .get(1)
            .and_then(Value::as_u64)
            .and_then(|q_idx| tok_map.get(&q_idx).map(|(q, _)| q.as_str()))
            .unwrap_or("USDC");
        let asset_val = (10_000 + (spot_idx as u32), *sz_d);
        hl_asset_cache().insert(
            (
                is_mainnet,
                InstrumentType::Spot,
                format!("{}/{}", raw_base, raw_quote),
            ),
            asset_val,
        );
        let canon_pair = format!(
            "{}/{}",
            canonical_hl_spot_token(raw_base),
            canonical_hl_spot_token(raw_quote)
        );
        hl_asset_cache().insert((is_mainnet, InstrumentType::Spot, canon_pair.clone()), asset_val);
        hl_asset_cache().insert(
            (is_mainnet, InstrumentType::Spot, format!("@{}", spot_idx)),
            asset_val,
        );
        hl_spot_index_symbol_cache().insert((is_mainnet, spot_idx as u32), canon_pair);
    }
    if !universe.is_empty() {
        hl_spot_meta_warmed().insert(is_mainnet, true);
    }
}

/// 根据 Hyperliquid `openOrders` 返回的 `@<spot_index>` 现货索引查询其标准 `BASE/QUOTE` 交易对名。
pub async fn resolve_hyperliquid_spot_symbol_by_index(
    client: &Client,
    base_url: &str,
    is_mainnet: bool,
    spot_idx: u32,
) -> Result<Option<String>> {
    if let Some(hit) = hl_spot_index_symbol_cache().get(&(is_mainnet, spot_idx)) {
        return Ok(Some(hit.value().clone()));
    }
    let info_url = format!("{}/info", base_url.trim_end_matches('/'));
    let meta: Value = client
        .post(&info_url)
        .json(&json!({ "type": "spotMeta" }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    cache_hyperliquid_spot_meta(&meta, is_mainnet);
    Ok(hl_spot_index_symbol_cache()
        .get(&(is_mainnet, spot_idx))
        .map(|v| v.value().clone()))
}

/// 从内存 `spotMeta` 索引缓存同步解析 Hyperliquid `@<spot_index>` 现货币对：
/// 显式指定 `Some(is_mainnet)` 时严格隔离网络键防主网/测试网串扰；仅在 `None`（无网络上下文）时回退已缓存网络。
pub fn lookup_cached_hyperliquid_spot_symbol_by_index(
    is_mainnet: Option<bool>,
    spot_idx: u32,
) -> Option<String> {
    if let Some(mainnet) = is_mainnet {
        return hl_spot_index_symbol_cache()
            .get(&(mainnet, spot_idx))
            .map(|hit| hit.value().clone());
    }
    for flag in [true, false] {
        if let Some(hit) = hl_spot_index_symbol_cache().get(&(flag, spot_idx)) {
            return Some(hit.value().clone());
        }
    }
    None
}

fn hyperliquid_effective_tick(raw_px: Decimal, sz_decimals: u32, is_perp: bool) -> Decimal {
    let max_dec = if is_perp {
        6u32.saturating_sub(sz_decimals)
    } else {
        8u32.saturating_sub(sz_decimals)
    };
    if raw_px >= dec!(100_000) {
        return Decimal::ONE;
    }
    let int_part = raw_px.trunc();
    let digits_before: i32 = if int_part.is_zero() {
        let mut probe = raw_px;
        let mut neg_exp = 0i32;
        while probe < Decimal::ONE && neg_exp > -18 {
            probe *= dec!(10);
            neg_exp -= 1;
        }
        neg_exp + 1
    } else {
        int_part.to_string().len() as i32
    };
    let sig_dec = (5 - digits_before).max(0) as u32;
    Decimal::new(1, sig_dec.min(max_dec))
}

/// 按 Hyperliquid L1 价格有效位数上限（最多 5 位有效数字且小数位不超过 `max_decimals - szDecimals`）及买卖方向归整价格。
pub fn round_hyperliquid_price_5sigfigs_directional(
    raw_px: Decimal,
    sz_decimals: u32,
    is_perp: bool,
    side: Side,
    order_type: OrderType,
) -> Decimal {
    if raw_px <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let tick = hyperliquid_effective_tick(raw_px, sz_decimals, is_perp);
    quantize_price_to_tick(raw_px, tick, side, order_type)
}

/// 按 Hyperliquid L1 价格有效位数上限（最多 5 位有效数字且小数位不超过 `max_decimals - szDecimals`）纯十进制归整价格。
pub fn round_hyperliquid_price_5sigfigs(
    raw_px: Decimal,
    sz_decimals: u32,
    is_perp: bool,
) -> Decimal {
    if raw_px <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let max_dec = if is_perp {
        6u32.saturating_sub(sz_decimals)
    } else {
        8u32.saturating_sub(sz_decimals)
    };
    if raw_px >= dec!(100_000) {
        return raw_px.round_dp(0);
    }
    let int_part = raw_px.trunc();
    let digits_before: i32 = if int_part.is_zero() {
        let mut probe = raw_px;
        let mut neg_exp = 0i32;
        while probe < Decimal::ONE && neg_exp > -18 {
            probe *= dec!(10);
            neg_exp -= 1;
        }
        neg_exp + 1
    } else {
        int_part.to_string().len() as i32
    };
    let sig_dec = (5 - digits_before).max(0) as u32;
    raw_px.round_dp(sig_dec.min(max_dec))
}

fn resolve_order_price(store: &MarketStore, req: &OrderRequest) -> Result<Decimal> {
    if let Some(lp) = req.limit_price.filter(|p| *p > Decimal::ZERO) {
        if req.order_type == OrderType::Market {
            let slip = if req.side == Side::Buy {
                dec!(1.005)
            } else {
                dec!(0.995)
            };
            return Ok(lp * slip);
        }
        return Ok(lp);
    }
    let book = store
        .get_book(ExchangeId::Hyperliquid, &req.symbol, req.instrument)
        .context("missing live Hyperliquid orderbook for price reference")?;
    let base_px = match (req.side, req.order_type) {
        (Side::Buy, OrderType::PostOnly) => book.best_bid().context("empty bid")?.price,
        (Side::Sell, OrderType::PostOnly) => book.best_ask().context("empty ask")?.price,
        (Side::Buy, _) => book.best_ask().context("empty ask")?.price * dec!(1.005),
        (Side::Sell, _) => book.best_bid().context("empty bid")?.price * dec!(0.995),
    };
    Ok(base_px)
}

/// 解析 Hyperliquid `/exchange` 下单响应（支持立即成交 `filled` 与被动挂单 `resting`）。
pub fn parse_hyperliquid_order_response(
    resp: &Value,
    fallback_sz: Decimal,
    fallback_px: Decimal,
    is_post_only: bool,
) -> Result<(String, Decimal, Decimal)> {
    if resp.get("status").and_then(Value::as_str) != Some("ok") {
        anyhow::bail!("Hyperliquid /exchange rejected order: {}", resp);
    }
    let first_status = resp
        .get("response")
        .and_then(|r| r.get("data"))
        .and_then(|d| d.get("statuses"))
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .context("Hyperliquid order response missing statuses[0]")?;

    if let Some(err_msg) = first_status.get("error").and_then(Value::as_str) {
        let lower = err_msg.to_ascii_lowercase();
        if !is_post_only && lower.contains("could not immediately match") {
            return Ok(("hl-ioc-unfilled".to_string(), Decimal::ZERO, Decimal::ZERO));
        }
        anyhow::bail!("Hyperliquid order status error: {}", err_msg);
    }
    if let Some(filled) = first_status.get("filled") {
        let oid = filled
            .get("oid")
            .and_then(Value::as_u64)
            .map(|n| n.to_string())
            .unwrap_or_else(|| "hl-filled".to_string());
        let sz = if filled.get("totalSz").is_some() {
            parse_json_decimal(filled.get("totalSz"))
        } else {
            fallback_sz
        };
        let px = parse_json_decimal(filled.get("avgPx"));
        return Ok((
            oid,
            sz,
            if px > Decimal::ZERO { px } else { fallback_px },
        ));
    }
    if let Some(resting) = first_status.get("resting") {
        let oid = resting
            .get("oid")
            .and_then(Value::as_u64)
            .map(|n| n.to_string())
            .unwrap_or_else(|| "hl-resting".to_string());
        if !is_post_only {
            anyhow::bail!(
                "Hyperliquid Taker IOC order unexpectedly rested without filling: {}",
                oid
            );
        }
        return Ok((oid, Decimal::ZERO, fallback_px));
    }
    anyhow::bail!("Unrecognized Hyperliquid order status: {}", first_status)
}

/// 通过 EIP-712 Agent 子钱包私钥离线签名向 Hyperliquid L1 `/exchange` 发送实盘委托。
pub async fn place_hyperliquid_order(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    store: &MarketStore,
    req: &OrderRequest,
) -> VenueOrderResult {
    let creds = vault.get();
    let priv_key = creds
        .hyperliquid_secret
        .as_deref()
        .ok_or_else(|| VenuePlaceError::rejected(anyhow!("missing HYPERLIQUID_PRIVATE_KEY")))?;
    let signer = HyperliquidEip712Signer::from_private_key_hex(priv_key)
        .map_err(VenuePlaceError::rejected)?;

    let (base_url, is_mainnet) = resolve_hyperliquid_endpoint(cfg, vault);
    let (asset_id, sz_decimals) =
        resolve_hyperliquid_asset_meta(client, &base_url, is_mainnet, req.instrument, &req.symbol)
            .await
            .map_err(VenuePlaceError::rejected)?;

    let raw_px = resolve_order_price(store, req).map_err(VenuePlaceError::rejected)?;
    let rounded_px = round_hyperliquid_price_5sigfigs_directional(
        raw_px,
        sz_decimals,
        req.instrument == InstrumentType::Perp,
        req.side,
        req.order_type,
    );
    let step = Decimal::new(1, sz_decimals);
    let rounded_sz = quantize_down_to_step(req.quantity, step);
    if rounded_sz <= Decimal::ZERO || rounded_px <= Decimal::ZERO {
        return Err(VenuePlaceError::rejected(anyhow!(
            "Hyperliquid quantized order size or price is zero (raw_qty={}, step={})",
            req.quantity,
            step
        )));
    }

    let tif = match req.order_type {
        OrderType::PostOnly => "Alo",
        OrderType::IocLimit | OrderType::Market => "Ioc",
    };
    let cloid_hex = derive_hyperliquid_cloid_hex(&req.client_order_id);
    let offset_ms = vault.active_clock_offset_ms(ExchangeId::Hyperliquid);
    let wire = HyperliquidOrderWire {
        asset_id,
        is_buy: req.side == Side::Buy,
        limit_px: format_hl_wire_decimal(rounded_px),
        sz: format_hl_wire_decimal(rounded_sz),
        reduce_only: req.instrument == InstrumentType::Perp
            && (req.reduce_only || req.is_rollback),
        tif,
        cloid_hex: Some(cloid_hex),
    };
    let nonce_ms = next_hyperliquid_nonce_ms(signer.address_hex(), offset_ms);
    let signed = signer
        .sign_order_action(&wire, nonce_ms, None, is_mainnet)
        .map_err(VenuePlaceError::rejected)?;

    let resp = send_order_http(
        "Hyperliquid",
        client.post(format!("{}/exchange", base_url)).json(&signed),
    )
    .await?;

    // 非 PostOnly 吃单若异常落入 `resting { oid }`，立即强制撤单并核实真实部分成交量，绝不遗留幽灵挂单或误标零敞口！
    if req.order_type != OrderType::PostOnly {
        if let Some(resting_oid) = extract_hyperliquid_resting_oid(&resp) {
            let oid_str = resting_oid.to_string();
            let canceled = send_cancel_with_retry(
                client,
                &signer,
                (&base_url, is_mainnet, offset_ms),
                (asset_id, resting_oid),
            )
            .await;
            if let Ok(prog) =
                hyperliquid_order_lifecycle(client, vault, cfg, req, &oid_str, false).await
            {
                if prog.is_terminal {
                    return Ok(VenueOrderFill::from_progress(prog));
                }
            }
            return Err(VenuePlaceError::ambiguous(anyhow!(
                "Hyperliquid non-PostOnly order unexpectedly rested (oid={}, cancel_sent={}); keeping AmbiguousTimeout",
                resting_oid,
                canceled
            )));
        }
    }

    if is_hyperliquid_l1_transport_ambiguous(&resp) {
        return Err(VenuePlaceError::ambiguous(anyhow!(
            "Hyperliquid L1 gateway/sequencer uncertain response: {}",
            resp
        )));
    }

    parse_hyperliquid_order_response(
        &resp,
        rounded_sz,
        rounded_px,
        req.order_type == OrderType::PostOnly,
    )
    .map(|(oid, qty, px)| VenueOrderFill::new(oid, qty, px))
    .map_err(VenuePlaceError::rejected)
}

fn extract_hyperliquid_resting_oid(resp: &Value) -> Option<u64> {
    resp.get("response")?
        .get("data")?
        .get("statuses")?
        .as_array()?
        .first()?
        .get("resting")?
        .get("oid")?
        .as_u64()
}

fn is_hyperliquid_l1_transport_ambiguous(resp: &Value) -> bool {
    let Some(st) = resp.get("status").and_then(Value::as_str) else {
        return true;
    };
    if st == "ok" {
        if let Some(err_msg) = resp
            .get("response")
            .and_then(|r| r.get("data"))
            .and_then(|d| d.get("statuses"))
            .and_then(Value::as_array)
            .and_then(|a| a.first())
            .and_then(|s| s.get("error"))
            .and_then(Value::as_str)
        {
            let lower = err_msg.to_ascii_lowercase();
            return lower.contains("timeout")
                || lower.contains("internal")
                || lower.contains("unavailable");
        }
        return false;
    }
    let raw_lower = resp.to_string().to_ascii_lowercase();
    raw_lower.contains("timeout")
        || raw_lower.contains("unavailable")
        || raw_lower.contains("internal")
        || raw_lower.contains("502")
        || raw_lower.contains("503")
        || raw_lower.contains("504")
}

fn is_hyperliquid_raw_status_terminal(resp: &Value, cancel_confirmed: bool) -> bool {
    if cancel_confirmed {
        return true;
    }
    let top_status = resp.get("status").and_then(Value::as_str).unwrap_or("");
    if top_status != "order" {
        return false;
    }
    let st_str = resp["order"]
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_lowercase();
    !matches!(st_str.as_str(), "open" | "resting" | "")
}

/// 解析 Hyperliquid `/info` `orderStatus` 响应：
/// - 杜绝 `unknownOid` 与 `badAloPxRejected` 被误算为满额成交；
/// - 彻底删除 `avg_fill_price = limitPx` 滑点限价污染：任何 `filled_qty > 0` 的订单在未经 `userFills` VWAP 核实真实均价前，`avg_fill_price` 严格置 `0` 且 `is_terminal` 严格置 `false`。
pub fn parse_hyperliquid_order_status_progress(
    resp: &Value,
    req: &OrderRequest,
    order_id: &str,
    cancel_confirmed: bool,
) -> MakerOrderProgress {
    let top_status = resp.get("status").and_then(Value::as_str).unwrap_or("");
    if top_status == "unknownOid" {
        return MakerOrderProgress {
            exchange_order_id: order_id.to_string(),
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            is_terminal: cancel_confirmed,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: Vec::new(),
            venue_updated_at_ms: None,
        };
    }
    let ord_wrap = &resp["order"];
    let inner_ord = &ord_wrap["order"];
    if top_status != "order" || !inner_ord.is_object() {
        return MakerOrderProgress {
            exchange_order_id: order_id.to_string(),
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            is_terminal: false,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: Vec::new(),
            venue_updated_at_ms: None,
        };
    }

    let resolved_oid = inner_ord
        .get("oid")
        .and_then(Value::as_u64)
        .map(|n| n.to_string())
        .unwrap_or_else(|| order_id.to_string());
    let st_str = ord_wrap
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_lowercase();
    let has_orig = inner_ord.get("origSz").is_some();
    let has_rem = inner_ord.get("sz").is_some();
    let orig_sz = parse_json_decimal(inner_ord.get("origSz"));
    let rem_sz = parse_json_decimal(inner_ord.get("sz"));

    // 严格先判状态字符串再做 `origSz - sz`！防止 `badAloPxRejected` / `perpMarginRejected` / 零成交撤单返回 `sz=0, origSz>0` 被误算为 100% 满额成交！
    let filled_qty = if st_str.contains("reject") {
        Decimal::ZERO
    } else if st_str == "filled" {
        if orig_sz > Decimal::ZERO {
            orig_sz
        } else {
            req.quantity
        }
    } else if has_orig && has_rem && rem_sz > Decimal::ZERO && orig_sz > rem_sz {
        (orig_sz - rem_sz).max(Decimal::ZERO)
    } else {
        Decimal::ZERO
    };
    let raw_terminal = cancel_confirmed || !matches!(st_str.as_str(), "open" | "resting" | "");
    let is_terminal = filled_qty <= Decimal::ZERO && raw_terminal;
    let venue_updated_at_ms = extract_venue_order_updated_at_ms(ord_wrap)
        .or_else(|| extract_venue_order_updated_at_ms(inner_ord));
    MakerOrderProgress {
        exchange_order_id: resolved_oid,
        filled_qty: filled_qty.normalize(),
        avg_fill_price: Decimal::ZERO,
        is_terminal,
        reported_fee: None,
        reported_fee_asset: None,
        trade_ids: Vec::new(),
        venue_updated_at_ms,
    }
}

async fn send_cancel_with_retry(
    client: &Client,
    signer: &HyperliquidEip712Signer,
    endpoint: (&str, bool, i64),
    target: (u32, u64),
) -> bool {
    let (base_url, is_mainnet, clock_offset_ms) = endpoint;
    let (asset_id, oid_u64) = target;
    for attempt in 0..2u8 {
        let nonce_ms = next_hyperliquid_nonce_ms(signer.address_hex(), clock_offset_ms);
        let Ok(cancel_payload) =
            signer.sign_cancel_action(asset_id, oid_u64, nonce_ms, None, is_mainnet)
        else {
            return false;
        };
        if let Ok(resp) = client
            .post(format!("{}/exchange", base_url))
            .json(&cancel_payload)
            .send()
            .await
        {
            if let Ok(val) = resp.json::<Value>().await {
                let top_ok = val.get("status").and_then(Value::as_str) == Some("ok");
                let status_err = val
                    .get("response")
                    .and_then(|r| r.get("data"))
                    .and_then(|d| d.get("statuses"))
                    .and_then(Value::as_array)
                    .and_then(|arr| arr.first())
                    .and_then(|s| s.get("error"))
                    .and_then(Value::as_str);
                if top_ok && status_err.is_none() {
                    return true;
                }
                tracing::warn!(
                    oid = oid_u64,
                    attempt,
                    status_error = ?status_err,
                    response = %val,
                    "Hyperliquid cancel rejected or returned status error"
                );
            }
        }
        if attempt == 0 {
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }
    false
}

/// 判断 Hyperliquid `orderStatus` 是否为从未进入撮合簿的前置明确拒单（此类拒单必然零成交，无需反查 `userFillsByTime`）。
fn is_explicit_hl_pre_match_rejection(resp: &Value) -> bool {
    let ord_wrap = resp.get("order").unwrap_or(resp);
    let st = ord_wrap
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    matches!(
        st.as_str(),
        "rejected"
            | "badalopxrejected"
            | "perpmarginrejected"
            | "mintradentlrejected"
            | "tickrejected"
            | "oraclerejected"
            | "marketordernoliquidityrejected"
            | "insufficientspotbalancerejected"
    )
}

/// 按数字 `oid`（或 `0x` 十六进制 `cloid`）查询或撤销 Hyperliquid L1 挂单。
pub async fn hyperliquid_order_lifecycle(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
    order_id: &str,
    is_cancel: bool,
) -> Result<MakerOrderProgress> {
    let creds = vault.get();
    let priv_key = creds
        .hyperliquid_secret
        .as_deref()
        .context("missing HYPERLIQUID_PRIVATE_KEY")?;
    let signer = HyperliquidEip712Signer::from_private_key_hex(priv_key)?;
    let user_addr = match creds
        .hyperliquid_key
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        Some(addr) => normalize_eth_address(addr)?,
        None => signer.address_hex().to_string(),
    };

    let (base_url, is_mainnet) = resolve_hyperliquid_endpoint(cfg, vault);
    let offset_ms = vault.active_clock_offset_ms(ExchangeId::Hyperliquid);
    let oid_trimmed = order_id.trim();
    let oid_u64_opt = oid_trimmed.parse::<u64>().ok();

    let mut cancel_confirmed = false;
    if is_cancel {
        let oid_u64 = oid_u64_opt.context("invalid Hyperliquid numeric oid for cancel")?;
        let (asset_id, _) =
            resolve_hyperliquid_asset_meta(client, &base_url, is_mainnet, req.instrument, &req.symbol)
                .await?;
        cancel_confirmed = send_cancel_with_retry(
            client,
            &signer,
            (&base_url, is_mainnet, offset_ms),
            (asset_id, oid_u64),
        )
        .await;
    }

    let oid_json = match oid_u64_opt {
        Some(n) => json!(n),
        None => json!(oid_trimmed),
    };
    let info_url = format!("{}/info", base_url);
    let resp: Value = client
        .post(&info_url)
        .json(&json!({
            "type": "orderStatus",
            "user": user_addr,
            "oid": oid_json
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut prog =
        parse_hyperliquid_order_status_progress(&resp, req, order_id, cancel_confirmed);
    let venue_terminal = is_hyperliquid_raw_status_terminal(&resp, cancel_confirmed);
    if prog.filled_qty > Decimal::ZERO
        || (venue_terminal && !is_explicit_hl_pre_match_rejection(&resp))
    {
        let cloid = derive_hyperliquid_cloid_hex(&req.client_order_id);
        let lookback_ms = Utc::now().timestamp_millis().saturating_sub(300_000);
        match query_hyperliquid_exact_fill_vwap(
            client,
            &info_url,
            &user_addr,
            (&cloid, &prog.exchange_order_id, lookback_ms),
        )
        .await
        {
            Ok(Some((exact_qty, vwap_px, fee_opt, asset_opt, tids)))
                if exact_qty > Decimal::ZERO && vwap_px > Decimal::ZERO =>
            {
                prog.filled_qty = prog.filled_qty.max(exact_qty).normalize();
                prog.avg_fill_price = vwap_px;
                prog.reported_fee = fee_opt;
                prog.reported_fee_asset = asset_opt;
                prog.trade_ids = tids;
                prog.is_terminal = venue_terminal;
            }
            Ok(_) => {
                if prog.filled_qty > Decimal::ZERO && prog.avg_fill_price <= Decimal::ZERO {
                    prog.is_terminal = false;
                } else {
                    prog.is_terminal = venue_terminal;
                }
            }
            Err(_) => {
                prog.is_terminal = false;
            }
        }
    }
    Ok(prog)
}

/// 凭确定性 128-bit `cloid` 精确查询 Hyperliquid `/info` `orderStatus` 与对应 `cloid`/`oid` 成交明细，彻底杜绝将同币对并发腿成交误算至超时腿。
pub async fn reconcile_hyperliquid_recent_order(
    client: &Client,
    vault: &CredentialVault,
    cfg: &ExchangeEndpointConfig,
    req: &OrderRequest,
    sent_since_ms: i64,
) -> Result<MakerOrderProgress> {
    let creds = vault.get();
    let priv_key = creds
        .hyperliquid_secret
        .as_deref()
        .context("missing HYPERLIQUID_PRIVATE_KEY")?;
    let signer = HyperliquidEip712Signer::from_private_key_hex(priv_key)?;
    let user_addr = match creds
        .hyperliquid_key
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        Some(addr) => normalize_eth_address(addr)?,
        None => signer.address_hex().to_string(),
    };
    let cloid = derive_hyperliquid_cloid_hex(&req.client_order_id);
    let (base_url, _) = resolve_hyperliquid_endpoint(cfg, vault);
    let info_url = format!("{}/info", base_url);

    let status_resp: Value = client
        .post(&info_url)
        .json(&json!({
            "type": "orderStatus",
            "user": user_addr,
            "oid": cloid
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    if status_resp.is_object() {
        let top = status_resp
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("");
        if top == "unknownOid" {
            // `unknownOid` 可能是 L1 归档或瞬时索引延迟，必须在判零成交前反查 `userFillsByTime`，且当 `userFillsByTime` 失败或处于 10s 归档保护窗内时严格保持 Ambiguous！
            match query_hyperliquid_cloid_fills_progress(
                client,
                &info_url,
                &user_addr,
                &cloid,
                sent_since_ms,
            )
            .await
            {
                Ok(Some(fill_prog)) => return Ok(fill_prog),
                Ok(None) => {
                    let within_l1_lag = is_within_order_archive_lag_window(
                        sent_since_ms,
                        Utc::now().timestamp_millis(),
                    );
                    return Ok(MakerOrderProgress {
                        exchange_order_id: cloid,
                        filled_qty: Decimal::ZERO,
                        avg_fill_price: Decimal::ZERO,
                        is_terminal: !within_l1_lag,
                        reported_fee: None,
                        reported_fee_asset: None,
                        trade_ids: Vec::new(),
                        venue_updated_at_ms: None,
                    });
                }
                Err(_) => {
                    return Ok(MakerOrderProgress {
                        exchange_order_id: cloid,
                        filled_qty: Decimal::ZERO,
                        avg_fill_price: Decimal::ZERO,
                        is_terminal: false,
                        reported_fee: None,
                        reported_fee_asset: None,
                        trade_ids: Vec::new(),
                        venue_updated_at_ms: None,
                    });
                }
            }
        }
        if top == "order" {
            let mut prog =
                parse_hyperliquid_order_status_progress(&status_resp, req, &cloid, false);
            let venue_terminal = is_hyperliquid_raw_status_terminal(&status_resp, false);
            if prog.filled_qty > Decimal::ZERO
                || (venue_terminal && !is_explicit_hl_pre_match_rejection(&status_resp))
            {
                let lookback_ms = if sent_since_ms > 0 {
                    sent_since_ms
                } else {
                    Utc::now().timestamp_millis().saturating_sub(300_000)
                };
                match query_hyperliquid_exact_fill_vwap(
                    client,
                    &info_url,
                    &user_addr,
                    (&cloid, &prog.exchange_order_id, lookback_ms),
                )
                .await
                {
                    Ok(Some((exact_qty, vwap_px, fee_opt, asset_opt, tids)))
                        if exact_qty > Decimal::ZERO && vwap_px > Decimal::ZERO =>
                    {
                        prog.filled_qty = prog.filled_qty.max(exact_qty).normalize();
                        prog.avg_fill_price = vwap_px;
                        prog.reported_fee = fee_opt;
                        prog.reported_fee_asset = asset_opt;
                        prog.trade_ids = tids;
                        prog.is_terminal = venue_terminal;
                    }
                    Ok(_) => {
                        if (prog.filled_qty > Decimal::ZERO && prog.avg_fill_price <= Decimal::ZERO)
                            || is_within_order_archive_lag_window(
                                sent_since_ms,
                                Utc::now().timestamp_millis(),
                            )
                        {
                            prog.is_terminal = false;
                        } else {
                            prog.is_terminal = venue_terminal;
                        }
                    }
                    Err(_) => {
                        prog.is_terminal = false;
                    }
                }
            }
            return Ok(prog);
        }
    }

    if let Some(arr) = status_resp.as_array() {
        if let Some(prog) = summarize_exact_cloid_fills(arr, &cloid) {
            return Ok(prog);
        }
        let within_l1_lag =
            is_within_order_archive_lag_window(sent_since_ms, Utc::now().timestamp_millis());
        return Ok(MakerOrderProgress {
            exchange_order_id: cloid,
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            is_terminal: !within_l1_lag,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: Vec::new(),
            venue_updated_at_ms: None,
        });
    }

    anyhow::bail!(
        "Hyperliquid orderStatus reconcile returned unrecognized payload for cloid {}: {}",
        cloid,
        status_resp
    )
}

fn extract_hl_fill_trade_id(f: &Value) -> Option<String> {
    f.get("tid")
        .and_then(Value::as_u64)
        .map(|n| n.to_string())
        .or_else(|| {
            f.get("tid")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
        })
        .or_else(|| {
            f.get("hash")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
        })
}

async fn query_hyperliquid_exact_fill_vwap(
    client: &Client,
    info_url: &str,
    user_addr: &str,
    target: (&str, &str, i64),
) -> Result<Option<(Decimal, Decimal, Option<Decimal>, Option<String>, Vec<String>)>> {
    let (cloid, oid_str, sent_since_ms) = target;
    let fills: Value = client
        .post(info_url)
        .json(&json!({
            "type": "userFillsByTime",
            "user": user_addr,
            "startTime": sent_since_ms.saturating_sub(5_000)
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let Some(arr) = fills.as_array() else {
        return Ok(None);
    };
    let mut total_sz = Decimal::ZERO;
    let mut total_notional = Decimal::ZERO;
    let mut total_fee = Decimal::ZERO;
    let mut common_token: Option<String> = None;
    let mut mixed_token = false;
    let mut trade_ids = Vec::with_capacity(arr.len());
    for f in arr {
        let match_cloid = f
            .get("cloid")
            .and_then(Value::as_str)
            .is_some_and(|c| c.eq_ignore_ascii_case(cloid));
        let match_oid = f
            .get("oid")
            .and_then(Value::as_u64)
            .is_some_and(|n| n.to_string() == oid_str);
        if match_cloid || match_oid {
            let sz = parse_json_decimal(f.get("sz"));
            let px = parse_json_decimal(f.get("px"));
            if sz > Decimal::ZERO && px > Decimal::ZERO {
                total_sz += sz;
                total_notional += sz * px;
                if let Some(tid) = extract_hl_fill_trade_id(f) {
                    if !trade_ids.contains(&tid) {
                        trade_ids.push(tid);
                    }
                }
                let fee = parse_json_decimal(f.get("fee")).abs();
                if let Some(tok) = f
                    .get("feeToken")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(canonical_hl_spot_token)
                {
                    if let Some(ref existing) = common_token {
                        if existing != &tok {
                            mixed_token = true;
                        }
                    } else {
                        common_token = Some(tok);
                    }
                    total_fee += fee;
                }
            }
        }
    }
    if total_sz > Decimal::ZERO {
        let (fee_opt, tok_opt) = match common_token {
            Some(tok) if !mixed_token => (Some(total_fee), Some(tok)),
            _ => (None, None),
        };
        Ok(Some((
            total_sz.normalize(),
            (total_notional / total_sz).normalize(),
            fee_opt,
            tok_opt,
            trade_ids,
        )))
    } else {
        Ok(None)
    }
}

async fn query_hyperliquid_cloid_fills_progress(
    client: &Client,
    info_url: &str,
    user_addr: &str,
    cloid: &str,
    sent_since_ms: i64,
) -> Result<Option<MakerOrderProgress>> {
    let start_ms = if sent_since_ms > 0 {
        sent_since_ms.saturating_sub(5_000)
    } else {
        Utc::now().timestamp_millis().saturating_sub(300_000)
    };
    let fills: Value = client
        .post(info_url)
        .json(&json!({
            "type": "userFillsByTime",
            "user": user_addr,
            "startTime": start_ms
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let Some(arr) = fills.as_array() else {
        return Ok(None);
    };
    Ok(summarize_exact_cloid_fills(arr, cloid))
}

fn summarize_exact_cloid_fills(arr: &[Value], cloid: &str) -> Option<MakerOrderProgress> {
    let mut total_sz = Decimal::ZERO;
    let mut total_notional = Decimal::ZERO;
    let mut total_fee = Decimal::ZERO;
    let mut common_token: Option<String> = None;
    let mut mixed_token = false;
    let mut matched_oid = None;
    let mut max_fill_ts: Option<i64> = None;
    let mut trade_ids = Vec::with_capacity(arr.len());
    for f in arr {
        let match_cloid = f
            .get("cloid")
            .and_then(Value::as_str)
            .is_some_and(|c| c.eq_ignore_ascii_case(cloid));
        if !match_cloid {
            continue;
        }
        let sz = parse_json_decimal(f.get("sz"));
        let px = parse_json_decimal(f.get("px"));
        if sz > Decimal::ZERO {
            total_sz += sz;
            total_notional += sz * px;
            if let Some(fts) = extract_venue_order_updated_at_ms(f) {
                max_fill_ts = Some(max_fill_ts.map_or(fts, |prev| prev.max(fts)));
            }
            if let Some(tid) = extract_hl_fill_trade_id(f) {
                if !trade_ids.contains(&tid) {
                    trade_ids.push(tid);
                }
            }
            if matched_oid.is_none() {
                matched_oid = f.get("oid").and_then(Value::as_u64).map(|n| n.to_string());
            }
            let fee = parse_json_decimal(f.get("fee")).abs();
            if let Some(tok) = f
                .get("feeToken")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(canonical_hl_spot_token)
            {
                if let Some(ref existing) = common_token {
                    if existing != &tok {
                        mixed_token = true;
                    }
                } else {
                    common_token = Some(tok);
                }
                total_fee += fee;
            }
        }
    }
    if total_sz <= Decimal::ZERO {
        return None;
    }
    let avg_px = if total_notional > Decimal::ZERO {
        (total_notional / total_sz).normalize()
    } else {
        Decimal::ZERO
    };
    let (reported_fee, reported_fee_asset) = match common_token {
        Some(tok) if !mixed_token => (Some(total_fee), Some(tok)),
        _ => (None, None),
    };
    Some(MakerOrderProgress {
        exchange_order_id: matched_oid.unwrap_or_else(|| cloid.to_string()),
        filled_qty: total_sz.normalize(),
        avg_fill_price: avg_px,
        is_terminal: true,
        reported_fee,
        reported_fee_asset,
        trade_ids,
        venue_updated_at_ms: max_fill_ts,
    })
}

/// 解析 Hyperliquid `clearinghouseState` 永续保证金权益与 `spotClearinghouseState` 现货代币余额。
pub fn parse_hyperliquid_balances(
    perp_state: &Value,
    spot_state: Option<&Value>,
) -> HashMap<String, Decimal> {
    let (combined, _, _, _) = parse_hyperliquid_cash_and_equity_breakdown(perp_state, spot_state);
    combined
}

/// 物理分离解析 Hyperliquid L1 账户总权益、纯现货钱包余额、不含未实现浮盈 `unrealizedPnl` 的永续已实现 USDC 现金余额与永续总权益。
pub fn parse_hyperliquid_cash_and_equity_breakdown(
    perp_state: &Value,
    spot_state: Option<&Value>,
) -> (HashMap<String, Decimal>, HashMap<String, Decimal>, Decimal, Decimal) {
    let mut combined_out = HashMap::new();
    let mut spot_out = HashMap::new();
    let perp_eq = parse_json_decimal(
        perp_state
            .get("marginSummary")
            .and_then(|m| m.get("accountValue")),
    );
    let mut total_upnl = Decimal::ZERO;
    if let Some(positions) = perp_state.get("assetPositions").and_then(Value::as_array) {
        for ap in positions {
            let upnl = parse_json_decimal(
                ap.get("position")
                    .and_then(|p| p.get("unrealizedPnl"))
                    .or_else(|| ap.get("unrealizedPnl")),
            );
            total_upnl += upnl;
        }
    }
    let perp_wallet_cash = perp_eq - total_upnl;
    accumulate_positive_balance(&mut combined_out, "USDC", perp_eq);

    if let Some(spot) = spot_state {
        if let Some(arr) = spot.get("balances").and_then(Value::as_array) {
            for item in arr {
                if let Some(coin) = item.get("coin").and_then(Value::as_str) {
                    let canon_coin = canonical_hl_spot_token(coin);
                    let total = parse_json_decimal(item.get("total"));
                    accumulate_positive_balance(&mut combined_out, &canon_coin, total);
                    accumulate_positive_balance(&mut spot_out, &canon_coin, total);
                }
            }
        }
    }
    (combined_out, spot_out, perp_wallet_cash, perp_eq)
}

fn shorten_eth_addr(addr: &str) -> String {
    let t = addr.trim();
    if t.len() <= 12 {
        return t.to_string();
    }
    format!("{}...{}", &t[..6], &t[t.len() - 4..])
}

type HlAgentAuthCacheKey = (String, String, String);
type HlAgentAuthCacheEntry = (i64, i64, String);

fn hl_agent_auth_cache() -> &'static DashMap<HlAgentAuthCacheKey, HlAgentAuthCacheEntry> {
    static CACHE: std::sync::OnceLock<DashMap<HlAgentAuthCacheKey, HlAgentAuthCacheEntry>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

/// 带内存有效期的 Hyperliquid API Agent 子钱包链上授权核验：
/// 避免后台多币对杠杆巡检在同一账户上重复并发轰炸 `/info` (`extraAgents`) 触发 HTTP 429 限频。
pub async fn verify_hyperliquid_agent_authorization_cached(
    client: &Client,
    info_url: &str,
    user_addr: &str,
    agent_addr: &str,
    ttl_ms: i64,
) -> Result<String> {
    if user_addr.eq_ignore_ascii_case(agent_addr) {
        return Ok("主钱包直签模式".to_string());
    }
    let key = (
        info_url.trim().trim_end_matches('/').to_ascii_lowercase(),
        user_addr.trim().to_ascii_lowercase(),
        agent_addr.trim().to_ascii_lowercase(),
    );
    let now_ms = Utc::now().timestamp_millis();
    if ttl_ms > 0 {
        if let Some(hit) = hl_agent_auth_cache().get(&key) {
            let (verified_at_ms, valid_until_ms, ref summary) = *hit.value();
            let ttl_ok = now_ms.saturating_sub(verified_at_ms) <= ttl_ms;
            let not_expired = valid_until_ms <= 0 || valid_until_ms > now_ms;
            if ttl_ok && not_expired {
                return Ok(summary.clone());
            }
        }
    }
    verify_hyperliquid_agent_authorization(client, info_url, user_addr, agent_addr).await
}

/// 校验 Hyperliquid API Agent 子钱包是否已在主钱包链上 `extraAgents` 授权列表中且未过期（成功后同步刷新内存授权缓存）。
pub async fn verify_hyperliquid_agent_authorization(
    client: &Client,
    info_url: &str,
    user_addr: &str,
    agent_addr: &str,
) -> Result<String> {
    if user_addr.eq_ignore_ascii_case(agent_addr) {
        return Ok("主钱包直签模式".to_string());
    }
    let resp = client
        .post(info_url)
        .json(&json!({ "type": "extraAgents", "user": user_addr }))
        .send()
        .await?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        anyhow::bail!("查询 Hyperliquid extraAgents 授权列表失败: HTTP {} {}", status.as_u16(), body);
    }
    let arr: Vec<Value> = serde_json::from_str(&body).unwrap_or_default();
    let now_ms = Utc::now().timestamp_millis();
    let short_agent = shorten_eth_addr(agent_addr);
    let short_user = shorten_eth_addr(user_addr);
    let key = (
        info_url.trim().trim_end_matches('/').to_ascii_lowercase(),
        user_addr.trim().to_ascii_lowercase(),
        agent_addr.trim().to_ascii_lowercase(),
    );
    let Some(matched) = arr.iter().find(|item| {
        item.get("address")
            .and_then(Value::as_str)
            .is_some_and(|a| a.trim().eq_ignore_ascii_case(agent_addr))
    }) else {
        hl_agent_auth_cache().remove(&key);
        anyhow::bail!(
            "API 子钱包 ({}) 未在主钱包 ({}) 的链上授权列表中，请在 app.hyperliquid.xyz/API 点击 Authorize 签名授权，并确认 API Key 填的是主钱包 0x 地址",
            short_agent,
            short_user
        );
    };
    let valid_until = matched.get("validUntil").and_then(Value::as_i64).unwrap_or(0);
    if valid_until > 0 && valid_until <= now_ms {
        hl_agent_auth_cache().remove(&key);
        anyhow::bail!(
            "API 子钱包 ({}) 授权已过期，请在 app.hyperliquid.xyz/API 重新生成并签名授权",
            short_agent
        );
    }
    let agent_name = matched
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("API Wallet");
    let summary = format!("子钱包 {} ({}) 链上授权有效", agent_name, short_agent);
    hl_agent_auth_cache().insert(key, (now_ms, valid_until, summary.clone()));
    Ok(summary)
}

#[cfg(test)]
mod round6_hyperliquid_fill_recovery_tests {
    use super::*;
    use crate::execution::venues::vault::ExchangeCredentials;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Round 6 Group 2.1 回归：验证 Hyperliquid 部分成交后撤单（`orderStatus` 返回 `status: "canceled", sz: "0.0"`）时：
    /// 1. 主动拉取 `userFillsByTime` 精确恢复撤单前已成交数量 `0.75`、VWAP 均价 `95120`、手续费与 `trade_ids`；
    /// 2. 当 `userFillsByTime` 发生 HTTP 502 故障时严格 Fail-Closed 将 `is_terminal` 置为 `false`，绝不把部分成交误锁为 0 成交终态！
    #[tokio::test]
    async fn round6_partial_fill_then_cancel_recovers_exact_fills_and_fails_closed_on_fills_502() {
        let priv_hex = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        let signer = crate::execution::hyperliquid_signer::HyperliquidEip712Signer::from_private_key_hex(
            priv_hex,
        )
        .unwrap();
        let user_addr = signer.address_hex().to_string();
        let vault = CredentialVault::from_credentials(ExchangeCredentials {
            hyperliquid_key: Some(user_addr),
            hyperliquid_secret: Some(priv_hex.to_string()),
            ..Default::default()
        });
        let req = OrderRequest {
            client_order_id: "hl-r6-partial-cancel-1".to_string(),
            exchange: ExchangeId::Hyperliquid,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::PostOnly,
            quantity: dec!(2.0),
            limit_price: Some(dec!(95_200)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: dec!(5),
        };
        let cloid = derive_hyperliquid_cloid_hex(&req.client_order_id);
        let now_ms = Utc::now().timestamp_millis();

        let spawn_mock = |fills_502: bool, cloid_copy: String| async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let cloid_in = cloid_copy.clone();
                    tokio::spawn(async move {
                        let mut data = Vec::with_capacity(1024);
                        let mut tmp = [0u8; 1024];
                        loop {
                            let Ok(n) = sock.read(&mut tmp).await else {
                                return;
                            };
                            if n == 0 {
                                break;
                            }
                            data.extend_from_slice(&tmp[..n]);
                            if let Some(hdr_end) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                                let hdr_str = String::from_utf8_lossy(&data[..hdr_end]);
                                let content_len = hdr_str
                                    .lines()
                                    .find_map(|l| {
                                        let (k, v) = l.split_once(':')?;
                                        k.trim()
                                            .eq_ignore_ascii_case("content-length")
                                            .then(|| v.trim().parse::<usize>().ok())
                                            .flatten()
                                    })
                                    .unwrap_or(0);
                                if data.len() >= hdr_end + 4 + content_len {
                                    break;
                                }
                            }
                        }
                        let req_str = String::from_utf8_lossy(&data);
                        let (st, body) = if req_str.contains("orderStatus") {
                            (
                                "200 OK",
                                json!({
                                    "status": "order",
                                    "order": {
                                        "status": "canceled",
                                        "statusTimestamp": now_ms - 500,
                                        "order": {
                                            "coin": "BTC",
                                            "oid": 880123u64,
                                            "cloid": cloid_in,
                                            "origSz": "2.0",
                                            "sz": "0.0",
                                            "limitPx": "95200.0"
                                        }
                                    }
                                })
                                .to_string(),
                            )
                        } else if req_str.contains("userFillsByTime") {
                            if fills_502 {
                                ("502 Bad Gateway", r#"{"error":"upstream 502"}"#.to_string())
                            } else {
                                (
                                    "200 OK",
                                    json!([
                                        {
                                            "coin": "BTC",
                                            "oid": 880123u64,
                                            "cloid": cloid_in,
                                            "tid": 9901u64,
                                            "sz": "0.25",
                                            "px": "95000.0",
                                            "fee": "3.5625",
                                            "feeToken": "USDC",
                                            "time": now_ms - 900
                                        },
                                        {
                                            "coin": "BTC",
                                            "oid": 880123u64,
                                            "cloid": cloid_in,
                                            "tid": 9902u64,
                                            "sz": "0.50",
                                            "px": "95180.0",
                                            "fee": "7.1385",
                                            "feeToken": "USDC",
                                            "time": now_ms - 700
                                        }
                                    ])
                                    .to_string(),
                                )
                            }
                        } else {
                            ("200 OK", "[]".to_string())
                        };
                        let resp = format!(
                            "HTTP/1.1 {st}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    });
                }
            });
            (format!("http://{addr}"), srv)
        };

        let client = Client::new();
        let mut ep_ok = arb_config::SystemConfig::default().exchanges.hyperliquid;
        let (url_ok, srv_ok) = spawn_mock(false, cloid.clone()).await;
        ep_ok.perp_rest_url = url_ok.clone();
        ep_ok.spot_rest_url = url_ok;
        let prog_ok = reconcile_hyperliquid_recent_order(
            &client,
            &vault,
            &ep_ok,
            &req,
            now_ms - 20_000,
        )
        .await
        .expect("reconcile should succeed");
        srv_ok.abort();
        // VWAP = (0.25 * 95000 + 0.50 * 95180) / 0.75 = (23750 + 47590) / 0.75 = 95120
        assert_eq!(prog_ok.filled_qty, dec!(0.75));
        assert_eq!(prog_ok.avg_fill_price, dec!(95_120));
        assert_eq!(prog_ok.reported_fee, Some(dec!(10.701)));
        assert_eq!(prog_ok.reported_fee_asset.as_deref(), Some("USDC"));
        assert_eq!(prog_ok.trade_ids, vec!["9901".to_string(), "9902".to_string()]);
        assert!(prog_ok.is_terminal);

        // userFillsByTime HTTP 502 时必须 Fail-Closed 置 `is_terminal = false`，严禁锁死 0 成交终态
        let mut ep_err = arb_config::SystemConfig::default().exchanges.hyperliquid;
        let (url_err, srv_err) = spawn_mock(true, cloid).await;
        ep_err.perp_rest_url = url_err.clone();
        ep_err.spot_rest_url = url_err;
        let prog_err = reconcile_hyperliquid_recent_order(
            &client,
            &vault,
            &ep_err,
            &req,
            now_ms - 20_000,
        )
        .await
        .expect("reconcile handles fills error fail-closed");
        srv_err.abort();
        assert_eq!(prog_err.filled_qty, Decimal::ZERO);
        assert!(
            !prog_err.is_terminal,
            "userFillsByTime failure on canceled order with sz=0 MUST fail closed (is_terminal = false)"
        );
    }
}
