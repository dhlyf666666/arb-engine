//! 跨所库存偏斜分析与动态价差门槛补偿纯计算模块。

use std::collections::HashMap;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::portfolio::AccountPortfolio;
use crate::store::MarketStore;
use crate::types::{split_symbol, ExchangeId};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetSkewRow {
    pub asset: String,
    pub total_amount: Decimal,
    pub total_usd_value: Decimal,
    pub venue_shares_pct: HashMap<ExchangeId, Decimal>,
    pub venue_amounts: HashMap<ExchangeId, Decimal>,
    pub max_venue_share_pct: Decimal,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RebalanceTransferPlan {
    pub asset: String,
    pub from_exchange: ExchangeId,
    pub to_exchange: ExchangeId,
    pub transfer_amount: Decimal,
    pub estimated_usd_value: Decimal,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InventorySkewReport {
    pub assets: Vec<AssetSkewRow>,
    pub recommendations: Vec<RebalanceTransferPlan>,
    pub has_high_skew: bool,
}

pub struct InventoryRebalancer;

impl InventoryRebalancer {
    pub fn analyze(
        portfolio: &AccountPortfolio,
        store: &MarketStore,
        enabled_exchanges: &[ExchangeId],
        max_skew_pct: Decimal,
    ) -> InventorySkewReport {
        let mut assets_out = Vec::new();
        let mut recs = Vec::new();
        let mut has_high_skew = false;

        if enabled_exchanges.len() < 2 {
            return InventorySkewReport {
                assets: assets_out,
                recommendations: recs,
                has_high_skew,
            };
        }

        let target_share_pct = dec!(100) / Decimal::from(enabled_exchanges.len() as u64);

        for asset in ["USDT", "BTC", "ETH", "SOL"] {
            let mut total = Decimal::ZERO;
            let mut amounts = HashMap::new();
            for &ex in enabled_exchanges {
                let bal = portfolio.spot_balance(ex, asset);
                amounts.insert(ex, bal.round_dp(4));
                total += bal;
            }

            let px = store.estimate_usd_price(asset).unwrap_or(Decimal::ZERO);
            let total_usd = (total * px).round_dp(2);

            let mut shares = HashMap::new();
            let mut max_share = Decimal::ZERO;
            let mut richest_ex = enabled_exchanges[0];
            let mut poorest_ex = enabled_exchanges[0];
            let mut min_share = dec!(100);

            for &ex in enabled_exchanges {
                let bal = amounts.get(&ex).copied().unwrap_or(Decimal::ZERO);
                let pct = if total > Decimal::ZERO {
                    ((bal / total) * dec!(100)).round_dp(1)
                } else {
                    target_share_pct.round_dp(1)
                };
                shares.insert(ex, pct);
                if pct > max_share {
                    max_share = pct;
                    richest_ex = ex;
                }
                if pct < min_share {
                    min_share = pct;
                    poorest_ex = ex;
                }
            }

            let status = if max_share >= max_skew_pct {
                has_high_skew = true;
                "CRITICAL_SKEW".to_string()
            } else if max_share >= target_share_pct + dec!(15.0) {
                "ELEVATED_SKEW".to_string()
            } else {
                "BALANCED".to_string()
            };

            if max_share >= target_share_pct + dec!(15.0)
                && richest_ex != poorest_ex
                && total > Decimal::ZERO
            {
                let target_amt = total / Decimal::from(enabled_exchanges.len() as u64);
                let rich_amt = amounts.get(&richest_ex).copied().unwrap_or(Decimal::ZERO);
                let transfer_amt = ((rich_amt - target_amt) * dec!(0.75)).round_dp(4);
                let usd_val = (transfer_amt * px).round_dp(2);
                if usd_val >= dec!(100) {
                    recs.push(RebalanceTransferPlan {
                        asset: asset.to_string(),
                        from_exchange: richest_ex,
                        to_exchange: poorest_ex,
                        transfer_amount: transfer_amt,
                        estimated_usd_value: usd_val,
                        reason: format!(
                            "{} holds {}% of {} while {} holds {}% (target ~{:.1}%)",
                            richest_ex, max_share, asset, poorest_ex, min_share, target_share_pct
                        ),
                    });
                }
            }

            assets_out.push(AssetSkewRow {
                asset: asset.to_string(),
                total_amount: total.round_dp(4),
                total_usd_value: total_usd,
                venue_shares_pct: shares,
                venue_amounts: amounts,
                max_venue_share_pct: max_share,
                status,
            });
        }

        InventorySkewReport {
            assets: assets_out,
            recommendations: recs,
            has_high_skew,
        }
    }

    /// Computes dynamic spread threshold adjustment (bps) for a spatial route `Buy on buy_ex -> Sell on sell_ex`.
    /// Returns a NEGATIVE adjustment (lowering required edge to encourage natural inventory rebalancing)
    /// when `buy_ex` has surplus quote (`USDT`) and `sell_ex` has surplus base asset,
    /// or a POSITIVE adjustment (raising required edge) when the route worsens existing skew.
    pub fn route_skew_threshold_adjustment_bps(
        portfolio: &AccountPortfolio,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
        symbol: &str,
        max_bias_bps: Decimal,
    ) -> Decimal {
        if max_bias_bps <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let Some((base, quote)) = split_symbol(symbol) else {
            return Decimal::ZERO;
        };

        let buy_quote = portfolio.spot_balance(buy_ex, quote);
        let sell_quote = portfolio.spot_balance(sell_ex, quote);
        let quote_sum = buy_quote + sell_quote;

        let buy_base = portfolio.spot_balance(buy_ex, base);
        let sell_base = portfolio.spot_balance(sell_ex, base);
        let base_sum = buy_base + sell_base;

        if quote_sum <= Decimal::ZERO || base_sum <= Decimal::ZERO {
            return Decimal::ZERO;
        }

        // Ratio in [-1.0, +1.0]: positive means buy_ex has more USDT and sell_ex has more Base -> ideal rebalancing direction!
        let quote_advantage = (buy_quote - sell_quote) / quote_sum;
        let base_advantage = (sell_base - buy_base) / base_sum;
        let rebalance_score = (quote_advantage + base_advantage) / dec!(2);

        // Positive rebalance_score -> negative threshold adjustment (easier to trigger)
        (-rebalance_score * max_bias_bps).round_dp(2)
    }

    /// Executes a simulated internal inventory rebalance transfer between two venues in Paper mode.
    pub fn execute_paper_rebalance(
        portfolio: &AccountPortfolio,
        from: ExchangeId,
        to: ExchangeId,
        asset: &str,
        amount: Decimal,
    ) -> anyhow::Result<()> {
        if from == to || amount <= Decimal::ZERO {
            anyhow::bail!("Invalid rebalance transfer parameters");
        }
        let avail = portfolio.spot_balance(from, asset);
        if avail < amount {
            anyhow::bail!(
                "Insufficient {} on {} (available: {}, requested: {})",
                asset,
                from,
                avail,
                amount
            );
        }
        let dst = portfolio.spot_balance(to, asset);
        portfolio.set_spot_balance(from, asset, avail - amount);
        portfolio.set_spot_balance(to, asset, dst + amount);
        Ok(())
    }
}

