//! 六大交易所独立协议适配器模块树：按单一职责拆分各交易所签名、委托下单、幂等查单对账、撤单与资产解析逻辑。

pub mod account_ops;
pub mod astralx;
pub mod binance;
pub mod bybit;
pub mod hotcoin;
pub mod hyperliquid;
pub mod hyperliquid_signer;
pub mod okx;
pub mod vault;

pub use hotcoin::{parse_hotcoin_order_status, HotcoinParsedOrderStatus};

use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;

use anyhow::anyhow;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::Value;

use crate::catalog::{
    okx_swap_contract_ct_val_ssot, resolve_contract_multiplier, InstrumentCatalog,
};
use crate::types::{
    split_symbol, ExchangeId, InstrumentType, MakerOrderProgress, OrderRequest, OrderType, Side,
};

/// 六所未知态订单（`Ambiguous`）统一归档延迟保护窗口（毫秒）：
/// 发单后 `< 10,000ms` 内若查单接口返回 `-2013`、`51603`、`unknownOid`、查无此单或空列表，
/// 必须保持 `is_terminal = false`（`Ambiguous`），严禁过早判为零成交终态导致双倍重发或漏记敞口。
pub const ORDER_ARCHIVE_LAG_GUARD_MS: i64 = 10_000;

/// 判断当前对账时刻是否仍处于发单后的交易所订单归档延迟保护窗内：
/// 当 `sent_at_ms <= 0`（发单墙钟未知）时严格 Fail-Closed 返回 `true`，禁止在时间戳未知时提前将查无此单判定为零成交终态。
#[inline]
pub fn is_within_order_archive_lag_window(sent_at_ms: i64, now_ms: i64) -> bool {
    sent_at_ms <= 0 || now_ms.saturating_sub(sent_at_ms) < ORDER_ARCHIVE_LAG_GUARD_MS
}

/// 按交易所真实扣费规则推导缺省手续费币种（全局唯一事实源 SSOT，严禁无脑硬编码回退 `"USDT"`）：
/// - 现货买单（`Spot + Buy`）：未返回 `feeCurrency` 且无平台币/UTA 计价币标记时，按收到的基础资产 `base_asset` 计费；
/// - 现货卖单（`Spot + Sell`）：按收到的计价资产 `quote_asset` 计费；
/// - 线性永续（`Perp`）：Hyperliquid 原生以 `"USDC"` 结算计费，其余交易所以 `quote_asset` 结算计费；
/// - 若 `symbol` 非规范 `BASE/QUOTE` 格式无法拆分，严格 Fail-Closed 返回 `None`。
pub fn infer_default_fee_asset(
    exchange: ExchangeId,
    instrument: InstrumentType,
    side: Side,
    symbol: &str,
) -> Option<String> {
    let (base, quote) = split_symbol(symbol)?;
    let asset = match (instrument, side) {
        (InstrumentType::Spot, Side::Buy) => base.trim().to_ascii_uppercase(),
        (InstrumentType::Spot, Side::Sell) => quote.trim().to_ascii_uppercase(),
        (InstrumentType::Perp, _) => {
            if exchange == ExchangeId::Hyperliquid {
                "USDC".to_string()
            } else {
                quote.trim().to_ascii_uppercase()
            }
        }
    };
    (!asset.is_empty()).then_some(asset)
}

/// 优先保留交易所显式返回的非空扣费币种（Hyperliquid 包装现货代币统一经 `canonical_hl_spot_token` 归一化），仅在字段缺失或为空串时按 `(exchange, instrument, side, symbol)` 推导真实默认扣费币种。
pub fn resolve_fee_asset_or_default(
    explicit_fee_asset: Option<&str>,
    exchange: ExchangeId,
    instrument: InstrumentType,
    side: Side,
    symbol: &str,
) -> Option<String> {
    if let Some(clean) = explicit_fee_asset
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_uppercase)
    {
        if exchange == ExchangeId::Hyperliquid {
            return Some(hyperliquid::canonical_hl_spot_token(&clean));
        }
        return Some(clean);
    }
    infer_default_fee_asset(exchange, instrument, side, symbol)
}

/// 实盘发单错误三态分类：严格区分「未进撮合引擎的零敞口拒单」与「请求已发出但网络超时/网关 5xx 状态未知」。
#[derive(Debug)]
pub enum VenuePlaceError {
    /// 发单前校验失败、TCP 建连失败或交易所明确返回业务错误码，确认撮合侧零敞口。
    RejectedZeroExposure(anyhow::Error),
    /// HTTP 请求发出后遭遇读超时、响应流中断或网关 5xx，真实成交状态未知，禁止盲目回滚。
    AmbiguousInFlight(anyhow::Error),
}

impl VenuePlaceError {
    pub fn rejected(err: impl Into<anyhow::Error>) -> Self {
        Self::RejectedZeroExposure(err.into())
    }

    pub fn ambiguous(err: impl Into<anyhow::Error>) -> Self {
        Self::AmbiguousInFlight(err.into())
    }

    pub fn is_ambiguous(&self) -> bool {
        matches!(self, Self::AmbiguousInFlight(_))
    }
}

impl fmt::Display for VenuePlaceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RejectedZeroExposure(e) | Self::AmbiguousInFlight(e) => fmt::Display::fmt(e, f),
        }
    }
}

impl std::error::Error for VenuePlaceError {}

/// 交易所下单终态回执：封装交易所订单号、实际成交数量、成交均价、可选权威手续费明细、同步返回的逐笔 `trade_id` 列表及原生更新时间。
#[derive(Debug, Clone)]
pub struct VenueOrderFill {
    pub exchange_order_id: String,
    pub filled_qty: Decimal,
    pub avg_fill_price: Decimal,
    pub reported_fee: Option<Decimal>,
    pub reported_fee_asset: Option<String>,
    pub trade_ids: Vec<String>,
    pub venue_updated_at_ms: Option<i64>,
}

impl VenueOrderFill {
    /// 构造不带原始手续费明细的下单回执（如 PostOnly 挂单确认或无费字段响应）。
    pub fn new(exchange_order_id: String, filled_qty: Decimal, avg_fill_price: Decimal) -> Self {
        Self {
            exchange_order_id,
            filled_qty,
            avg_fill_price,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: Vec::new(),
            venue_updated_at_ms: None,
        }
    }

    /// 由查单/对账终态进度无损转换为下单回执，完整保留原始手续费、扣费币种、逐笔 `trade_ids` 与交易所更新时间。
    pub fn from_progress(prog: MakerOrderProgress) -> Self {
        Self {
            exchange_order_id: prog.exchange_order_id,
            filled_qty: prog.filled_qty,
            avg_fill_price: prog.avg_fill_price,
            reported_fee: prog.reported_fee,
            reported_fee_asset: prog.reported_fee_asset,
            trade_ids: prog.trade_ids,
            venue_updated_at_ms: prog.venue_updated_at_ms,
        }
    }

    /// 绑定下单同步响应内携带的逐笔 `trade_id` 列表（用于 `(exchange, trade_id)` 幂等去重预登记）。
    pub fn with_trade_ids(mut self, trade_ids: Vec<String>) -> Self {
        self.trade_ids = trade_ids;
        self
    }
}

pub type VenueOrderResult = std::result::Result<VenueOrderFill, VenuePlaceError>;

/// 交易所账户余额四元组拆解：`(总权益币种表, 纯现货现金币种表, 永续已实现现金美元额, 永续含浮盈总权益美元额)`。
pub type VenueCashAndEquityTuple = (
    HashMap<String, Decimal>,
    HashMap<String, Decimal>,
    Decimal,
    Decimal,
);

/// 异步入队吃单（OKX / Bybit / Hotcoin / AstralX `Market` & `IocLimit`）确认真实成交进度的微轮询退避序列（毫秒）。
pub const TAKER_SETTLEMENT_POLL_DELAYS_MS: [u64; 3] = [25, 65, 140];

fn is_http_error_body_ambiguous(text: &str) -> bool {
    let Ok(val) = serde_json::from_str::<Value>(text) else {
        return false;
    };
    if let Some(code_i) = val.get("code").and_then(Value::as_i64) {
        if matches!(code_i, -1007 | -1006 | -1001 | -1 | 500 | 502 | 503 | 504) {
            return true;
        }
    }
    if let Some(code_s) = val.get("code").and_then(Value::as_str) {
        if matches!(
            code_s,
            "50004"
                | "50001"
                | "50013"
                | "50026"
                | "52912"
                | "-1007"
                | "-1006"
                | "-1001"
                | "-1"
                | "500"
                | "502"
                | "503"
                | "504"
        ) {
            return true;
        }
    }
    if let Some(s_code) = val["data"][0]["sCode"].as_str() {
        if matches!(s_code, "50004" | "50001" | "50013" | "50026" | "52912") {
            return true;
        }
    }
    if let Some(ret_code) = val.get("retCode").and_then(Value::as_i64) {
        if matches!(ret_code, 10000 | 10016 | 170007) {
            return true;
        }
    }
    false
}

/// 判断 HTTP-200 响应 JSON 中的交易所状态码是否属于网关超时/缺失状态码的不确定态（Hotcoin / AstralX 等反代异常）。
pub fn is_cex_http200_code_ambiguous(resp: &Value) -> bool {
    let Some(code_val) = resp.get("code") else {
        return true;
    };
    if code_val.is_null() {
        return true;
    }
    if let Some(c_i) = code_val.as_i64() {
        return matches!(c_i, -1 | -1001 | -1006 | -1007 | 500 | 502 | 503 | 504);
    }
    if let Some(c_s) = code_val.as_str() {
        return matches!(
            c_s.trim(),
            "" | "-1" | "-1001" | "-1006" | "-1007" | "500" | "502" | "503" | "504"
        );
    }
    false
}

/// 将任意 `client_order_id` 净化为符合 OKX `clOrdId` 规范的纯 ASCII 字母数字串（剥离 `-`、`_` 等符号，最长 `32` 字符）。
pub fn sanitize_okx_cl_ord_id(raw: &str) -> String {
    raw.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(32)
        .collect()
}

/// 执行实盘下单 HTTP 请求并将网络故障精确分类为 `RejectedZeroExposure` 或 `AmbiguousInFlight`。
pub async fn send_order_http(
    exchange_label: &str,
    builder: reqwest::RequestBuilder,
) -> std::result::Result<Value, VenuePlaceError> {
    let http_resp = match builder.send().await {
        Ok(resp) => resp,
        Err(err) if err.is_connect() => {
            return Err(VenuePlaceError::rejected(anyhow!(
                "{} TCP/TLS connect failed before order transmission: {}",
                exchange_label,
                err
            )));
        }
        Err(err) => {
            return Err(VenuePlaceError::ambiguous(anyhow!(
                "{} order HTTP transport timeout/interrupted (in-flight state ambiguous): {}",
                exchange_label,
                err
            )));
        }
    };

    let status = http_resp.status();
    let code_u16 = status.as_u16();
    if status.is_server_error() || matches!(code_u16, 408 | 499 | 520..=599) {
        let body = http_resp.text().await.unwrap_or_default();
        return Err(VenuePlaceError::ambiguous(anyhow!(
            "{} HTTP {} gateway uncertain order state: {}",
            exchange_label,
            code_u16,
            body
        )));
    }

    let text = http_resp.text().await.map_err(|err| {
        VenuePlaceError::ambiguous(anyhow!(
            "{} HTTP {} response body stream interrupted: {}",
            exchange_label,
            code_u16,
            err
        ))
    })?;

    if !status.is_success() {
        let is_non_json_waf =
            matches!(code_u16, 403 | 429) && serde_json::from_str::<Value>(&text).is_err();
        if is_http_error_body_ambiguous(&text) || is_non_json_waf {
            return Err(VenuePlaceError::ambiguous(anyhow!(
                "{} HTTP {} gateway/WAF uncertain order state: {}",
                exchange_label,
                code_u16,
                text
            )));
        }
        return Err(VenuePlaceError::rejected(anyhow!(
            "{} HTTP {}: {}",
            exchange_label,
            code_u16,
            text
        )));
    }

    serde_json::from_str(&text).map_err(|err| {
        VenuePlaceError::ambiguous(anyhow!(
            "{} 2xx response contained malformed JSON ({}): {}",
            exchange_label,
            err,
            text
        ))
    })
}

/// 从交易所 JSON 字段中提取高精度 `Decimal`（兼容字符串与数值字面量）。
pub fn parse_json_decimal(val: Option<&Value>) -> Decimal {
    let Some(v) = val else {
        return Decimal::ZERO;
    };
    if let Some(s) = v.as_str() {
        Decimal::from_str(s.trim()).unwrap_or(Decimal::ZERO)
    } else if let Some(f) = v.as_f64() {
        Decimal::from_f64_retain(f).unwrap_or(Decimal::ZERO)
    } else {
        Decimal::ZERO
    }
}

/// 按字段优先级顺序提取首个严格大于 `0` 的 `Decimal`（跳过缺失、`null`、`""` 或 `"0"` 占位字段，杜绝 `Option::or_else` 被 `"price": "0"` 短路）。
pub fn first_positive_json_decimal(item: &Value, keys: &[&str]) -> Decimal {
    for &key in keys {
        let val = parse_json_decimal(item.get(key));
        if val > Decimal::ZERO {
            return val;
        }
    }
    Decimal::ZERO
}

/// 按字段优先级顺序提取首个显式存在的合法 `Decimal`（跳过缺失、`null` 与空字符串 `""`，保留负数、零与正数）。
pub fn first_present_json_decimal(item: &Value, keys: &[&str]) -> Option<Decimal> {
    for &key in keys {
        let Some(v) = item.get(key) else {
            continue;
        };
        match v {
            Value::String(s) => {
                let t = s.trim();
                if !t.is_empty() {
                    if let Ok(d) = Decimal::from_str(t) {
                        return Some(d);
                    }
                }
            }
            Value::Number(_) => {
                if let Some(f) = v.as_f64() {
                    if let Some(d) = Decimal::from_f64_retain(f) {
                        return Some(d);
                    }
                }
            }
            _ => {}
        }
    }
    None
}

/// 按字段优先级顺序提取首个显式存在且 `>= 0` 的合法 `Decimal`（跳过缺失、`null`、空字符串 `""` 与负数）。
pub fn first_non_negative_json_decimal(item: &Value, keys: &[&str]) -> Option<Decimal> {
    for &key in keys {
        let Some(v) = item.get(key) else {
            continue;
        };
        let parsed = match v {
            Value::String(s) => {
                let t = s.trim();
                (!t.is_empty()).then(|| Decimal::from_str(t).ok()).flatten()
            }
            Value::Number(_) => v.as_f64().and_then(Decimal::from_f64_retain),
            _ => None,
        };
        if let Some(d) = parsed.filter(|d| *d >= Decimal::ZERO) {
            return Some(d);
        }
    }
    None
}

/// 统一提取订单累计已成交数量（SSOT）：
/// 1. 优先读取 `filled_keys` 中首个严格 `> 0` 的正数值（防止 `"filledAmount": "0"` 短路后续 `"dealAmount"`）；
/// 2. 当 `filled_keys` 均为 `0` 或缺失，且存在合法 `orig_qty > 0` 与 `rem_keys`（如 `leftCount` / `remainAmount` / `leavesQty`）时：
///    若 `rem > 0 && rem <= orig_qty`（明确在挂部分成交），或（`rem == 0` 且处于明确满成态 `is_explicit_filled_status`、或未携带任何显式 `"0"` 成交字段且非撤单/拒单态），回退 `(orig_qty - rem).max(ZERO)`。
pub fn extract_order_filled_qty_with_remaining_fallback(
    item: &Value,
    filled_keys: &[&str],
    orig_keys: &[&str],
    rem_keys: &[&str],
    is_explicit_filled_status: bool,
    is_canceled_or_rejected_status: bool,
) -> Decimal {
    let pos_fill = first_positive_json_decimal(item, filled_keys);
    if pos_fill > Decimal::ZERO {
        return pos_fill;
    }
    let orig_qty = first_positive_json_decimal(item, orig_keys);
    if orig_qty <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let Some(rem) = first_non_negative_json_decimal(item, rem_keys) else {
        return Decimal::ZERO;
    };
    if rem > orig_qty {
        return Decimal::ZERO;
    }
    let has_explicit_zero_fill = filled_keys.iter().any(|&k| {
        item.get(k).is_some_and(|v| match v {
            Value::String(s) => !s.trim().is_empty() && Decimal::from_str(s.trim()) == Ok(Decimal::ZERO),
            Value::Number(_) => v.as_f64() == Some(0.0),
            _ => false,
        })
    });
    if rem > Decimal::ZERO {
        return (orig_qty - rem).max(Decimal::ZERO);
    }
    // rem == 0: 撤单/拒单/挂单初始缺省常将 leavesQty/leftCount 归零，必须同时满足显式满成态、无显式 0 成交字段且非撤单/拒单态才允许回退 orig_qty！
    if is_explicit_filled_status && !has_explicit_zero_fill && !is_canceled_or_rejected_status {
        orig_qty
    } else {
        Decimal::ZERO
    }
}

/// 终态零成交均价统一防护（SSOT）：
/// 逐笔成交补查完成后若仍存在 `filled_qty > 0 && avg_fill_price <= 0`：
/// - `PostOnly` 被动挂单回填有效 `req.limit_price`（缺失则保持非终态）；
/// - `IocLimit` / `Market` 吃单强制置 `is_terminal = false`，等待真实成交均价回填或私有 WS `TradeFill`。
#[inline]
pub fn enforce_non_zero_fill_price_terminal_guard(
    req: &OrderRequest,
    prog: &mut MakerOrderProgress,
) {
    if prog.filled_qty > Decimal::ZERO && prog.avg_fill_price <= Decimal::ZERO {
        if req.order_type == OrderType::PostOnly {
            if let Some(px) = req.limit_price.filter(|&p| p > Decimal::ZERO) {
                prog.avg_fill_price = px;
            } else {
                prog.is_terminal = false;
            }
        } else {
            prog.is_terminal = false;
        }
    }
}

/// 从六大交易所订单回执 JSON 中提取原生最后更新毫秒时间戳（兼容秒级自动 `* 1_000` 与字符串/整数格式）。
pub fn extract_venue_order_updated_at_ms(item: &Value) -> Option<i64> {
    for key in [
        "updateTime",
        "transactTime",
        "workingTime",
        "uTime",
        "updatedTime",
        "mtime",
        "statusTimestamp",
        "execTime",
        "ts",
        "time",
        "createdAt",
        "ctime",
        "timestamp",
    ] {
        let Some(v) = item.get(key) else {
            continue;
        };
        let parsed = match v {
            Value::Number(n) => n.as_i64().or_else(|| n.as_u64().map(|u| u as i64)),
            Value::String(s) => s.trim().parse::<i64>().ok(),
            _ => None,
        };
        if let Some(ts) = parsed.filter(|&t| t > 0) {
            return Some(if ts < 100_000_000_000 { ts * 1_000 } else { ts });
        }
    }
    None
}

/// 将大于零的币种余额累加至大写资产映射表。
pub fn accumulate_positive_balance(
    out: &mut HashMap<String, Decimal>,
    asset: &str,
    amount: Decimal,
) {
    let clean = asset.trim().to_uppercase();
    if !clean.is_empty() && amount > Decimal::ZERO {
        *out.entry(clean).or_insert(Decimal::ZERO) += amount;
    }
}

/// 将非零（含统一交易账户 UTA 穿仓/浮亏导致的负权益 `< 0`）币种权益累加至大写资产映射表。
pub fn accumulate_signed_balance(
    out: &mut HashMap<String, Decimal>,
    asset: &str,
    amount: Decimal,
) {
    let clean = asset.trim().to_uppercase();
    if !clean.is_empty() && !amount.is_zero() {
        *out.entry(clean).or_insert(Decimal::ZERO) += amount;
    }
}

/// 基于 `InstrumentCatalog` 对合约限价委托（`PostOnly` / `IocLimit`）执行 `price_tick` 对齐。
pub fn quantize_perp_limit_price(
    catalog: Option<&InstrumentCatalog>,
    exchange: ExchangeId,
    symbol: &str,
    side: Side,
    order_type: OrderType,
    limit_price: Option<Decimal>,
) -> Option<Decimal> {
    let px = limit_price.filter(|p| *p > Decimal::ZERO)?;
    let tick = catalog
        .and_then(|c| c.get_or_micro_fallback(exchange, symbol, InstrumentType::Perp))
        .map(|s| s.price_tick)
        .unwrap_or(Decimal::ZERO);
    Some(quantize_price_to_tick(px, tick, side, order_type))
}

/// 按步长向下取整委托数量，确保严格满足交易所 `LOT_SIZE` 约束。
pub fn quantize_down_to_step(val: Decimal, step: Decimal) -> Decimal {
    if val <= Decimal::ZERO || step <= Decimal::ZERO {
        return val.max(Decimal::ZERO);
    }
    ((val / step).floor() * step).normalize()
}

/// 按买卖方向与委托类型将限价对齐至 `tickSize`（Post-Only 绝不穿盘，IOC 保留保护滑点）。
pub fn quantize_price_to_tick(
    px: Decimal,
    tick: Decimal,
    side: Side,
    order_type: OrderType,
) -> Decimal {
    if px <= Decimal::ZERO || tick <= Decimal::ZERO {
        return px;
    }
    let ratio = px / tick;
    let rounded_units = match (order_type, side) {
        (OrderType::PostOnly, Side::Buy) | (OrderType::IocLimit | OrderType::Market, Side::Sell) => {
            ratio.floor()
        }
        (OrderType::PostOnly, Side::Sell) | (OrderType::IocLimit | OrderType::Market, Side::Buy) => {
            ratio.ceil()
        }
    };
    (rounded_units * tick).normalize()
}

/// 将基础资产数量严格向下折算为交易所合约张数，低于最小下单张数时直接按零敞口拒单（严禁 `.max(1)` 放大敞口）。
///
/// 返回 `(contracts, actual_base_qty, contract_multiplier)`。
pub fn base_qty_to_contracts(
    catalog: Option<&InstrumentCatalog>,
    exchange: ExchangeId,
    symbol: &str,
    raw_base_qty: Decimal,
    venue_label: &str,
) -> std::result::Result<(Decimal, Decimal, Decimal), VenuePlaceError> {
    let mult = if exchange == ExchangeId::Okx {
        okx_swap_contract_ct_val_ssot(catalog, symbol).map_err(VenuePlaceError::rejected)?
    } else {
        resolve_contract_multiplier(catalog, exchange, symbol, InstrumentType::Perp)
    };
    if mult <= Decimal::ZERO || raw_base_qty <= Decimal::ZERO {
        return Err(VenuePlaceError::rejected(anyhow!(
            "{} invalid contract conversion inputs (qty={}, mult={}) for {}",
            venue_label,
            raw_base_qty,
            mult,
            symbol
        )));
    }
    let (contract_step, min_contracts) = catalog
        .and_then(|c| c.get_or_micro_fallback(exchange, symbol, InstrumentType::Perp))
        .map(|s| {
            let st = if s.qty_step > Decimal::ZERO {
                s.qty_step
            } else {
                dec!(1)
            };
            let mq = if s.min_qty > Decimal::ZERO {
                s.min_qty.max(st)
            } else {
                st
            };
            (st, mq)
        })
        .unwrap_or((dec!(1), dec!(1)));

    let raw_contracts = raw_base_qty / mult;
    let contracts = quantize_down_to_step(raw_contracts, contract_step);
    if contracts <= Decimal::ZERO || contracts < min_contracts {
        return Err(VenuePlaceError::rejected(anyhow!(
            "{} order quantity {} below minimum contract size ({} contracts * {} = {} base) on {}",
            venue_label,
            raw_base_qty,
            min_contracts,
            mult,
            (min_contracts * mult).normalize(),
            symbol
        )));
    }
    let actual_base_qty = (contracts * mult).normalize();
    Ok((contracts.normalize(), actual_base_qty, mult))
}

/// 基于 `InstrumentCatalog`（若已挂载）对基础资产计价委托执行步长截断、最小数量校验与价格 Tick 对齐。
pub fn quantize_base_order_with_catalog(
    catalog: Option<&InstrumentCatalog>,
    raw: &OrderRequest,
    venue_label: &str,
) -> std::result::Result<OrderRequest, VenuePlaceError> {
    let Some(spec) =
        catalog.and_then(|c| c.get_or_micro_fallback(raw.exchange, &raw.symbol, raw.instrument))
    else {
        return Ok(raw.clone());
    };
    let step = spec.effective_base_step();
    let min_base = spec.effective_min_base_qty();
    let qty = if step > Decimal::ZERO {
        quantize_down_to_step(raw.quantity, step)
    } else {
        raw.quantity
    };
    if qty <= Decimal::ZERO || (min_base > Decimal::ZERO && qty < min_base) {
        return Err(VenuePlaceError::rejected(anyhow!(
            "{} quantized order quantity {} below minimum {} on {} {:?}",
            venue_label,
            qty,
            min_base,
            raw.symbol,
            raw.instrument
        )));
    }
    let limit_price = raw
        .limit_price
        .filter(|p| *p > Decimal::ZERO)
        .map(|px| quantize_price_to_tick(px, spec.price_tick, raw.side, raw.order_type));
    let mut out = raw.clone();
    out.quantity = qty;
    out.limit_price = limit_price;
    Ok(out)
}

/// 从基础 REST URL 中提取规范化 `host[:port]`（用于 Hotcoin V2 等包含 Host 参与签名的协议）。
pub fn extract_host_from_base_url(base_url: &str, fallback_host: &str) -> String {
    url::Url::parse(base_url)
        .ok()
        .and_then(|u| match (u.host_str(), u.port()) {
            (Some(h), Some(p)) => Some(format!("{}:{}", h.to_lowercase(), p)),
            (Some(h), None) => Some(h.to_lowercase()),
            _ => None,
        })
        .unwrap_or_else(|| fallback_host.to_string())
}

/// 将无分隔符交易所合约代码（如 `"BTCUSDT"`）标准化为 `"BTC/USDT"`。
pub fn normalize_compact_quote_symbol(raw: &str, default_quote: &str) -> String {
    let up = raw
        .trim()
        .to_uppercase()
        .trim_end_matches("-SWAP")
        .trim_end_matches("_PERP")
        .replace(['-', '_'], "/");
    if up.contains('/') {
        return up;
    }
    for q in [default_quote, "USDT", "USDC", "FDUSD", "BTC", "ETH"] {
        if let Some(base) = up.strip_suffix(q) {
            if !base.is_empty() {
                return format!("{}/{}", base, q);
            }
        }
    }
    format!("{}/{}", up, default_quote)
}
