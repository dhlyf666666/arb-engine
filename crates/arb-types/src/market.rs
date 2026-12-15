use std::fmt;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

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
