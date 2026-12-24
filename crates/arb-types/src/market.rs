use std::fmt;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::Side;

/// 认定盘口具备真实多档 L2 深度的最低单边档位阈值（低于该档位数一律视为纯 BBO 盘口）。
pub const MIN_MULTI_LEVEL_L2_DEPTH: usize = 5;
/// 纯 BBO 模式下单笔吃单允许消耗可见一档挂单量的最高安全占比（50%，防止盲穿未观测二档深度）。
pub const DEFAULT_MAX_BBO_TOP1_PARTICIPATION: Decimal = dec!(0.50);
/// 纯 BBO 模式下单边吃单的最小保守未观测滑点冲击惩罚（bps，严禁把 1 档 BBO 当成 0 滑点无限深度）。
pub const MIN_BBO_UNOBSERVED_IMPACT_BPS: Decimal = dec!(1.5);

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExchangeId {
    #[default]
    Binance,
    Okx,
    Bybit,
    Astralx,
    Hotcoin,
    Hyperliquid,
}

impl ExchangeId {
    pub const ALL: [ExchangeId; 6] = [
        ExchangeId::Binance,
        ExchangeId::Okx,
        ExchangeId::Bybit,
        ExchangeId::Astralx,
        ExchangeId::Hotcoin,
        ExchangeId::Hyperliquid,
    ];

    pub fn as_str(&self) -> &'static str {
        match self {
            ExchangeId::Binance => "binance",
            ExchangeId::Okx => "okx",
            ExchangeId::Bybit => "bybit",
            ExchangeId::Astralx => "astralx",
            ExchangeId::Hotcoin => "hotcoin",
            ExchangeId::Hyperliquid => "hyperliquid",
        }
    }

    pub fn display_name(&self) -> &'static str {
        match self {
            ExchangeId::Binance => "Binance",
            ExchangeId::Okx => "OKX",
            ExchangeId::Bybit => "Bybit",
            ExchangeId::Astralx => "AstralX",
            ExchangeId::Hotcoin => "Hotcoin",
            ExchangeId::Hyperliquid => "Hyperliquid",
        }
    }

    /// 判断该交易所账户是否采用现货与永续共享同一统一保证金现金池（穷尽全变体匹配，新增交易所编译期强制显式归类）。
    pub const fn is_unified_cash_pool(self) -> bool {
        match self {
            Self::Okx | Self::Bybit => true,
            Self::Binance | Self::Hyperliquid | Self::Astralx | Self::Hotcoin => false,
        }
    }

    /// 判断该交易所账户是否具备物理隔离的独立合约钱包（与 `is_unified_cash_pool` 严格互补）。
    pub const fn has_physically_isolated_perp_wallet(self) -> bool {
        !self.is_unified_cash_pool()
    }
}

impl fmt::Display for ExchangeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.display_name())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InstrumentType {
    Spot,
    Perp,
}

impl InstrumentType {
    /// 返回市场类型的标准小写标识。
    pub fn as_str(&self) -> &'static str {
        match self {
            InstrumentType::Spot => "spot",
            InstrumentType::Perp => "perp",
        }
    }
}

impl fmt::Display for InstrumentType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            InstrumentType::Spot => f.write_str("SPOT"),
            InstrumentType::Perp => f.write_str("PERP"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedSource {
    LiveWs,
    RestFallback,
    Simulated,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MarketKey {
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
}

impl MarketKey {
    pub fn new(
        exchange: ExchangeId,
        symbol: impl Into<String>,
        instrument: InstrumentType,
    ) -> Self {
        Self {
            exchange,
            symbol: symbol.into(),
            instrument,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceLevel {
    pub price: Decimal,
    pub quantity: Decimal,
}

impl PriceLevel {
    pub fn new(price: Decimal, quantity: Decimal) -> Self {
        Self { price, quantity }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct VwapFill {
    pub avg_price: Decimal,
    pub base_qty: Decimal,
    pub quote_qty: Decimal,
    pub worst_price: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderBookSnapshot {
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    /// Sorted descending by price (best bid at index 0)
    pub bids: Vec<PriceLevel>,
    /// Sorted ascending by price (best ask at index 0)
    pub asks: Vec<PriceLevel>,
    pub timestamp_ms: i64,
    pub sequence: u64,
    pub source: FeedSource,
}

impl OrderBookSnapshot {
    pub fn key(&self) -> MarketKey {
        MarketKey::new(self.exchange, self.symbol.clone(), self.instrument)
    }

    pub fn best_bid(&self) -> Option<PriceLevel> {
        self.bids.first().copied()
    }

    pub fn best_ask(&self) -> Option<PriceLevel> {
        self.asks.first().copied()
    }

    pub fn mid_price(&self) -> Option<Decimal> {
        let bid = self.best_bid()?.price;
        let ask = self.best_ask()?.price;
        if bid <= Decimal::ZERO || ask <= Decimal::ZERO {
            return None;
        }
        Some((bid + ask) / dec!(2))
    }

    pub fn spread_bps(&self) -> Option<Decimal> {
        let bid = self.best_bid()?.price;
        let ask = self.best_ask()?.price;
        let mid = self.mid_price()?;
        if mid.is_zero() {
            return None;
        }
        Some(((ask - bid) / mid) * dec!(10000))
    }

    pub fn total_ask_quote_depth(&self) -> Decimal {
        self.asks
            .iter()
            .map(|lvl| lvl.price * lvl.quantity)
            .fold(Decimal::ZERO, |acc, v| acc + v)
    }

    pub fn total_bid_base_depth(&self) -> Decimal {
        self.bids
            .iter()
            .map(|lvl| lvl.quantity)
            .fold(Decimal::ZERO, |acc, v| acc + v)
    }

    /// Walks ask levels to buy `target_base_qty` of base asset.
    /// Returns `None` if orderbook depth cannot satisfy the full quantity.
    pub fn vwap_buy_base(&self, target_base_qty: Decimal) -> Option<VwapFill> {
        if target_base_qty <= Decimal::ZERO {
            return None;
        }
        let mut remaining_base = target_base_qty;
        let mut total_quote = Decimal::ZERO;
        let mut worst_price = Decimal::ZERO;

        for level in &self.asks {
            if level.price <= Decimal::ZERO || level.quantity <= Decimal::ZERO {
                continue;
            }
            let take = remaining_base.min(level.quantity);
            total_quote += take * level.price;
            remaining_base -= take;
            worst_price = level.price;
            if remaining_base <= Decimal::ZERO {
                break;
            }
        }

        if remaining_base > Decimal::ZERO {
            return None;
        }

        Some(VwapFill {
            avg_price: total_quote / target_base_qty,
            base_qty: target_base_qty,
            quote_qty: total_quote,
            worst_price,
        })
    }

    /// Walks ask levels spending `target_quote_qty` of quote asset.
    /// Returns `None` if orderbook depth cannot absorb the full quote spend.
    pub fn vwap_buy_by_quote(&self, target_quote_qty: Decimal) -> Option<VwapFill> {
        if target_quote_qty <= Decimal::ZERO {
            return None;
        }
        let mut remaining_quote = target_quote_qty;
        let mut total_base = Decimal::ZERO;
        let mut worst_price = Decimal::ZERO;

        for level in &self.asks {
            if level.price <= Decimal::ZERO || level.quantity <= Decimal::ZERO {
                continue;
            }
            let level_quote_cap = level.price * level.quantity;
            let spend_quote = remaining_quote.min(level_quote_cap);
            let acquired_base = spend_quote / level.price;
            total_base += acquired_base;
            remaining_quote -= spend_quote;
            worst_price = level.price;
            if remaining_quote <= dec!(0.00000001) {
                remaining_quote = Decimal::ZERO;
                break;
            }
        }

        if remaining_quote > Decimal::ZERO || total_base <= Decimal::ZERO {
            return None;
        }

        Some(VwapFill {
            avg_price: target_quote_qty / total_base,
            base_qty: total_base,
            quote_qty: target_quote_qty,
            worst_price,
        })
    }

    /// Walks bid levels to sell `target_base_qty` of base asset.
    /// Returns `None` if orderbook depth cannot satisfy the full quantity.
    pub fn vwap_sell_base(&self, target_base_qty: Decimal) -> Option<VwapFill> {
        if target_base_qty <= Decimal::ZERO {
            return None;
        }
        let mut remaining_base = target_base_qty;
        let mut total_quote = Decimal::ZERO;
        let mut worst_price = Decimal::ZERO;

        for level in &self.bids {
            if level.price <= Decimal::ZERO || level.quantity <= Decimal::ZERO {
                continue;
            }
            let sell = remaining_base.min(level.quantity);
            total_quote += sell * level.price;
            remaining_base -= sell;
            worst_price = level.price;
            if remaining_base <= Decimal::ZERO {
                break;
            }
        }

        if remaining_base > Decimal::ZERO {
            return None;
        }

        Some(VwapFill {
            avg_price: total_quote / target_base_qty,
            base_qty: target_base_qty,
            quote_qty: total_quote,
            worst_price,
        })
    }

    /// 判断当前盘口是否具备真实多档 L2 深度（买卖双边均至少包含 `MIN_MULTI_LEVEL_L2_DEPTH` 档有效价位）。
    pub fn has_multi_level_l2(&self) -> bool {
        self.bids.len() >= MIN_MULTI_LEVEL_L2_DEPTH && self.asks.len() >= MIN_MULTI_LEVEL_L2_DEPTH
    }

    /// 判断当前盘口是否仅包含顶层 BBO（或不足 5 档多级深度）。
    pub fn is_bbo_only(&self) -> bool {
        !self.has_multi_level_l2()
    }

    /// 统一核算真实多档 L2 VWAP 或纯 BBO 保守执行成交结果及冲击成本（bps）：
    /// - 多档 L2 盘口按精确多档 VWAP 穿透核算相对 BBO 的真实冲击基点；
    /// - 纯 BBO 盘口强制校验下单量不超过可见一档挂单量的 `max_bbo_participation`（默认 50%），并叠加保守未观测滑点冲击惩罚（最低 `1.5 bps`）；
    /// - 盘口倒挂、缺失或深度不足时严格 Fail-Closed 返回 `None`。
    pub fn quote_executable_base(
        &self,
        side: Side,
        base_qty: Decimal,
        max_bbo_participation: Decimal,
    ) -> Option<(VwapFill, Decimal)> {
        if base_qty <= Decimal::ZERO {
            return None;
        }
        let best_bid = self.best_bid()?;
        let best_ask = self.best_ask()?;
        if best_bid.price <= Decimal::ZERO
            || best_ask.price <= Decimal::ZERO
            || best_ask.price < best_bid.price
        {
            return None;
        }
        if self.has_multi_level_l2() {
            let (fill, bbo_px) = match side {
                Side::Buy => (self.vwap_buy_base(base_qty)?, best_ask.price),
                Side::Sell => (self.vwap_sell_base(base_qty)?, best_bid.price),
            };
            let impact_bps = (((fill.avg_price - bbo_px).abs() / bbo_px) * dec!(10000)).round_dp(4);
            return Some((fill, impact_bps));
        }

        let top1_qty = match side {
            Side::Buy => best_ask.quantity,
            Side::Sell => best_bid.quantity,
        };
        let cap_ratio = max_bbo_participation.clamp(dec!(0.05), dec!(1.0));
        if top1_qty <= Decimal::ZERO || base_qty > top1_qty * cap_ratio {
            return None;
        }
        let fill = match side {
            Side::Buy => self.vwap_buy_base(base_qty)?,
            Side::Sell => self.vwap_sell_base(base_qty)?,
        };
        let participation = (base_qty / top1_qty).max(Decimal::ZERO);
        let spread = self.spread_bps().unwrap_or(Decimal::ZERO).max(Decimal::ZERO);
        let impact_bps = (MIN_BBO_UNOBSERVED_IMPACT_BPS + spread * participation).round_dp(4);
        Some((fill, impact_bps))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FundingRateTick {
    pub exchange: ExchangeId,
    pub symbol: String,
    /// Per 8-hour funding rate as decimal (e.g. 0.0003 = 3 bps = 0.03%)
    pub funding_rate: Decimal,
    pub mark_price: Decimal,
    pub index_price: Decimal,
    pub next_funding_time_ms: i64,
    pub timestamp_ms: i64,
    pub source: FeedSource,
}

impl FundingRateTick {
    pub fn funding_rate_bps(&self) -> Decimal {
        self.funding_rate * dec!(10000)
    }

    /// 按默认 8 小时结算周期（每日 3 次）折算年化资金费率百分比。
    pub fn annualized_yield_pct(&self) -> Decimal {
        self.annualized_yield_pct_for_interval(8)
    }

    /// 按真实动态结算周期小时数（如 1h、2h、4h、8h）折算年化资金费率百分比。
    pub fn annualized_yield_pct_for_interval(&self, interval_hours: u32) -> Decimal {
        let clamped_hours = interval_hours.clamp(1, 24);
        let cycles_per_day = Decimal::from(24) / Decimal::from(clamped_hours);
        self.funding_rate * cycles_per_day * dec!(365) * dec!(100)
    }
}

/// 链上订单簿永续合约（如 Hyperliquid L1）公开透明的持仓量、预言机溢价与冲击成本快照。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnchainPerpTelemetry {
    pub exchange: ExchangeId,
    pub symbol: String,
    pub open_interest_base: Decimal,
    pub day_notional_volume_usd: Decimal,
    pub oracle_price: Decimal,
    pub mark_price: Decimal,
    pub oracle_premium_bps: Decimal,
    pub impact_bid_price: Decimal,
    pub impact_ask_price: Decimal,
    pub hourly_funding_bps: Decimal,
    pub funding_interval_hours: u32,
    pub timestamp_ms: i64,
}

#[derive(Debug, Clone)]
pub enum MarketEvent {
    OrderBookUpdated(MarketKey),
    FundingUpdated(ExchangeId, String),
}

/// Splits unified symbol `"BTC/USDT"` into `("BTC", "USDT")`.
pub fn split_symbol(symbol: &str) -> Option<(&str, &str)> {
    symbol.split_once('/')
}

/// Formats unified symbol `"BTC/USDT"` into exchange-native REST/WS instrument ID.
pub fn to_exchange_symbol(
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
) -> String {
    let (base, quote) = split_symbol(symbol).unwrap_or((symbol, ""));
    match (exchange, instrument) {
        (ExchangeId::Binance, _) => format!("{}{}", base, quote),
        (ExchangeId::Okx, InstrumentType::Spot) => format!("{}-{}", base, quote),
        (ExchangeId::Okx, InstrumentType::Perp) => format!("{}-{}-SWAP", base, quote),
        (ExchangeId::Bybit, InstrumentType::Perp) if quote.eq_ignore_ascii_case("USDC") => {
            format!("{}PERP", base)
        }
        (ExchangeId::Bybit, _) => format!("{}{}", base, quote),
        (ExchangeId::Astralx, InstrumentType::Spot) => format!("{}{}", base, quote),
        (ExchangeId::Astralx, InstrumentType::Perp) => format!("{}{}_PERP", base, quote),
        (ExchangeId::Hotcoin, InstrumentType::Spot) => {
            format!("{}_{}", base.to_lowercase(), quote.to_lowercase())
        }
        (ExchangeId::Hotcoin, InstrumentType::Perp) => {
            format!("{}{}", base.to_lowercase(), quote.to_lowercase())
        }
        (ExchangeId::Hyperliquid, _) => base.to_uppercase(),
    }
}

/// Converts exchange-native symbol back to unified `"BASE/QUOTE"` when matching known symbols.
pub fn normalize_exchange_symbol(raw: &str, known_symbols: &[String]) -> Option<String> {
    let cleaned = raw.trim().to_uppercase();
    if let Some(base) = cleaned
        .strip_suffix("PERP")
        .filter(|b| !b.is_empty() && !b.ends_with('_'))
    {
        let usdc_unified = format!("{}/USDC", base);
        if let Some(found) = known_symbols
            .iter()
            .find(|sym| sym.eq_ignore_ascii_case(&usdc_unified))
        {
            return Some(found.clone());
        }
    }
    let stripped = cleaned
        .strip_suffix("-SWAP")
        .or_else(|| cleaned.strip_suffix("_PERP"))
        .unwrap_or(&cleaned);
    for sym in known_symbols {
        let compact = sym.replace('/', "");
        let dashed = sym.replace('/', "-");
        let underscored = sym.replace('/', "_");
        if stripped == compact
            || stripped == dashed
            || stripped == underscored
            || stripped == sym.as_str()
        {
            return Some(sym.clone());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bybit_usdc_perp_symbol_roundtrips_to_base_perp() {
        assert_eq!(
            to_exchange_symbol(ExchangeId::Bybit, "BTC/USDC", InstrumentType::Perp),
            "BTCPERP"
        );
        assert_eq!(
            to_exchange_symbol(ExchangeId::Bybit, "BTC/USDC", InstrumentType::Spot),
            "BTCUSDC"
        );
        assert_eq!(
            to_exchange_symbol(ExchangeId::Bybit, "BTC/USDT", InstrumentType::Perp),
            "BTCUSDT"
        );
        let known = vec!["BTC/USDC".to_string(), "BTC/USDT".to_string()];
        assert_eq!(
            normalize_exchange_symbol("BTCPERP", &known).as_deref(),
            Some("BTC/USDC")
        );
        assert_eq!(
            normalize_exchange_symbol("BTCUSDT_PERP", &known).as_deref(),
            Some("BTC/USDT")
        );
    }
}
