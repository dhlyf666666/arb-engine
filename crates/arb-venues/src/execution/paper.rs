//! 仿真盘执行器（`PaperExecutor`）：严格对齐实盘撮合微观规则——`IocLimit` 按穿透最差价（`worst_price`）拦截越限滑点，
//! `PostOnly` 严禁交叉盘挂单且严禁静止盘口瞬时满成，仅在后续盘口真实移动穿过挂单价时被动成交，并支持 `cancel_all_open_orders`。

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use dashmap::DashMap;
use rand::Rng;
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::config::{ExchangesConfig, SystemConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::execution::ExchangeExecutor;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::types::{
    ExchangeId, InstrumentType, LegExecutionResult, MakerOrderProgress, OrderBookSnapshot,
    OrderDeliveryCertainty, OrderRequest, OrderType, Side, VwapFill,
};

#[derive(Debug, Clone)]
struct RestingPaperMaker {
    req: OrderRequest,
    limit_price: Decimal,
    placed_seq: u64,
    placed_ts_ms: i64,
    filled_qty: Decimal,
    is_terminal: bool,
}

/// 严格微观同源的仿真盘执行器。
#[derive(Clone)]
pub struct PaperExecutor {
    store: MarketStore,
    config_mgr: ConfigManager,
    portfolio: AccountPortfolio,
    armed_fault: Arc<AtomicBool>,
    armed_fault_leg: Arc<AtomicUsize>,
    resting_orders: Arc<DashMap<String, RestingPaperMaker>>,
}

impl PaperExecutor {
    /// 使用动态配置管理器构造仿真盘执行器。
    pub fn new_with_manager(
        store: MarketStore,
        config_mgr: ConfigManager,
        portfolio: AccountPortfolio,
    ) -> Self {
        Self {
            store,
            config_mgr,
            portfolio,
            armed_fault: Arc::new(AtomicBool::new(false)),
            armed_fault_leg: Arc::new(AtomicUsize::new(1)),
            resting_orders: Arc::new(DashMap::new()),
        }
    }

    /// 使用静态交易所费率配置与随机拒单率构造仿真盘执行器。
    pub fn new(
        store: MarketStore,
        exchanges: ExchangesConfig,
        portfolio: AccountPortfolio,
        random_failure_rate: f64,
    ) -> Self {
        let mut sys = SystemConfig {
            exchanges,
            ..Default::default()
        };
        sys.risk.simulated_leg_failure_rate = random_failure_rate.clamp(0.0, 1.0);
        Self::new_with_manager(store, ConfigManager::new(sys, None), portfolio)
    }

    /// 预置单次确定性腿拒单故障注入（回滚单不受影响）。
    pub fn arm_one_shot_leg_failure(&self, leg_index: usize) {
        self.armed_fault_leg.store(leg_index, Ordering::SeqCst);
        self.armed_fault.store(true, Ordering::SeqCst);
    }

    /// 并发撤销满足过滤条件的全部仿真盘驻留被动挂单，返回被撤销的开放挂单数量。
    pub async fn cancel_all_open_orders(
        &self,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
    ) -> usize {
        let mut canceled = 0usize;
        for mut entry in self.resting_orders.iter_mut() {
            let ord = entry.value_mut();
            if ord.is_terminal {
                continue;
            }
            if let Some(ex) = exchange_filter {
                if ord.req.exchange != ex {
                    continue;
                }
            }
            if let Some(sym) = symbol_filter {
                if !ord.req.symbol.eq_ignore_ascii_case(sym.trim()) {
                    continue;
                }
            }
            ord.is_terminal = true;
            canceled += 1;
        }
        canceled
    }

    fn armed_or_simulated_reject(
        &self,
        leg_index: usize,
        is_rollback: bool,
        random_rate: f64,
    ) -> bool {
        if is_rollback {
            return false;
        }
        if self.armed_fault.load(Ordering::SeqCst)
            && self.armed_fault_leg.load(Ordering::SeqCst) == leg_index
            && self
                .armed_fault
                .compare_exchange(true, false, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return true;
        }
        let clamped = random_rate.clamp(0.0, 1.0);
        if clamped > 0.0 {
            let mut rng = rand::thread_rng();
            return rng.gen_bool(clamped);
        }
        false
    }

    fn rejected_leg(
        leg_index: usize,
        req: OrderRequest,
        reason: &str,
        latency_us: u64,
    ) -> LegExecutionResult {
        LegExecutionResult {
            leg_index,
            client_order_id: req.client_order_id,
            exchange: req.exchange,
            account_id: None,
            symbol: req.symbol,
            instrument: req.instrument,
            side: req.side,
            requested_qty: req.quantity,
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            fee_usd: Decimal::ZERO,
            authoritative_fee_usd: None,
            fee_in_base_qty: Decimal::ZERO,
            quote_to_usd_fx: None,
            success: false,
            is_rollback: req.is_rollback,
            certainty: OrderDeliveryCertainty::RejectedZeroExposure,
            exchange_order_id: None,
            error: Some(reason.to_string()),
            latency_us,
            execution_microstructure: None,
        }
    }

    /// 校验 `PostOnly` 挂单是否严格不穿盘（买单严格低于卖一，卖单严格高于买一）。
    fn validate_strict_post_only(
        book: &OrderBookSnapshot,
        req: &OrderRequest,
    ) -> std::result::Result<Decimal, &'static str> {
        let limit_px = req
            .limit_price
            .filter(|p| *p > Decimal::ZERO)
            .ok_or("Post-Only order missing valid limit_price")?;
        let best_bid = book.best_bid().ok_or("Post-Only rejected: empty bid side")?;
        let best_ask = book.best_ask().ok_or("Post-Only rejected: empty ask side")?;
        match req.side {
            Side::Buy if limit_px >= best_ask.price => {
                return Err("Post-Only (GTX) rejected: buy limit crosses or touches best ask");
            }
            Side::Sell if limit_px <= best_bid.price => {
                return Err("Post-Only (GTX) rejected: sell limit crosses or touches best bid");
            }
            _ => {}
        }
        Ok(limit_px)
    }

    /// 模拟吃单（`IocLimit` / `Market`）多档盘口穿透撮合：`IocLimit` 严格校验 `worst_price` 不越过 `limit_price`。
    fn simulate_taker_book_fill(
        book: &OrderBookSnapshot,
        req: &OrderRequest,
    ) -> std::result::Result<VwapFill, &'static str> {
        let fill = match req.side {
            Side::Buy => book.vwap_buy_base(req.quantity),
            Side::Sell => book.vwap_sell_base(req.quantity),
        }
        .ok_or("Insufficient L2 orderbook depth to fill requested quantity")?;

        if req.order_type == OrderType::IocLimit {
            let limit_px = req
                .limit_price
                .filter(|p| *p > Decimal::ZERO)
                .ok_or("IOC limit order missing valid limit_price")?;
            let worst_breached = match req.side {
                Side::Buy => fill.worst_price > limit_px,
                Side::Sell => fill.worst_price < limit_px,
            };
            if worst_breached {
                return Err("IOC limit slippage protection rejected order: worst_price breached limit_price");
            }
        }
        Ok(fill)
    }

    fn settle_paper_fill(&self, req: &OrderRequest, base_qty: Decimal, avg_price: Decimal) -> (Decimal, Decimal) {
        let sys_cfg = self.config_mgr.get();
        let fee_rate = match req.order_type {
            OrderType::PostOnly => sys_cfg
                .exchanges
                .maker_fee_rate_for(req.exchange, &req.symbol, req.instrument),
            OrderType::Market | OrderType::IocLimit => sys_cfg
                .exchanges
                .taker_fee_rate_for(req.exchange, &req.symbol, req.instrument),
        };
        let quote_notional_usd = self.store.quote_to_usd(&req.symbol, base_qty * avg_price);
        let fee_usd = (quote_notional_usd * fee_rate).round_dp(6);
        let fee_in_base_qty = if req.instrument == InstrumentType::Spot
            && req.side == Side::Buy
            && fee_rate > Decimal::ZERO
        {
            (base_qty * fee_rate).normalize()
        } else {
            Decimal::ZERO
        };
        self.portfolio.apply_account_fill_with_leverage_and_fx(
            None,
            req.exchange,
            &req.symbol,
            req.instrument,
            req.side,
            base_qty,
            avg_price,
            fee_usd,
            fee_in_base_qty,
            req.effective_leverage,
            self.store
                .try_venue_quote_to_usdt_rate_at(
                    req.exchange,
                    &req.symbol,
                    req.instrument,
                    chrono::Utc::now().timestamp_millis(),
                )
                .filter(|r| *r > Decimal::ZERO),
        );
        (fee_usd, fee_in_base_qty)
    }

    fn try_advance_resting_maker(&self, exchange_order_id: &str) -> Option<MakerOrderProgress> {
        let mut should_settle: Option<(OrderRequest, Decimal, Decimal)> = None;
        let progress = {
            let mut entry = self.resting_orders.get_mut(exchange_order_id)?;
            let ord = entry.value_mut();
            if !ord.is_terminal {
                if let Some(book) =
                    self.store
                        .get_book(ord.req.exchange, &ord.req.symbol, ord.req.instrument)
                {
                    let real_movement =
                        book.sequence > ord.placed_seq || book.timestamp_ms > ord.placed_ts_ms;
                    let crossed = match ord.req.side {
                        Side::Buy => book.best_ask().is_some_and(|a| a.price <= ord.limit_price),
                        Side::Sell => book.best_bid().is_some_and(|b| b.price >= ord.limit_price),
                    };
                    if real_movement && crossed {
                        ord.filled_qty = ord.req.quantity;
                        ord.is_terminal = true;
                        should_settle = Some((ord.req.clone(), ord.filled_qty, ord.limit_price));
                    }
                }
            }
            MakerOrderProgress {
                exchange_order_id: exchange_order_id.to_string(),
                filled_qty: ord.filled_qty,
                avg_fill_price: if ord.filled_qty > Decimal::ZERO {
                    ord.limit_price
                } else {
                    Decimal::ZERO
                },
                is_terminal: ord.is_terminal,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: Vec::new(),
                venue_updated_at_ms: Some(ord.placed_ts_ms),
            }
        };
        if let Some((req, qty, px)) = should_settle {
            let _ = self.settle_paper_fill(&req, qty, px);
        }
        Some(progress)
    }
}

#[async_trait]
impl ExchangeExecutor for PaperExecutor {
    async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
        let start = Instant::now();
        let sys_cfg = self.config_mgr.get();

        if self.armed_or_simulated_reject(
            leg_index,
            req.is_rollback,
            sys_cfg.risk.simulated_leg_failure_rate,
        ) {
            return Self::rejected_leg(
                leg_index,
                req,
                "Exchange IOC liquidity rejected / simulated leg timeout",
                start.elapsed().as_micros() as u64 + 180,
            );
        }

        let Some(book) = self
            .store
            .get_book(req.exchange, &req.symbol, req.instrument)
        else {
            return Self::rejected_leg(
                leg_index,
                req,
                "No active orderbook snapshot for venue/symbol",
                start.elapsed().as_micros() as u64,
            );
        };

        if req.order_type == OrderType::PostOnly {
            let limit_px = match Self::validate_strict_post_only(&book, &req) {
                Ok(px) => px,
                Err(reason) => {
                    return Self::rejected_leg(
                        leg_index,
                        req,
                        reason,
                        start.elapsed().as_micros() as u64,
                    );
                }
            };
            let order_id = format!("paper-maker-{}", &Uuid::new_v4().simple().to_string()[..10]);
            self.resting_orders.insert(
                order_id.clone(),
                RestingPaperMaker {
                    req: req.clone(),
                    limit_price: limit_px,
                    placed_seq: book.sequence,
                    placed_ts_ms: book.timestamp_ms,
                    filled_qty: Decimal::ZERO,
                    is_terminal: false,
                },
            );
            let quote_to_usd_fx = self
                .store
                .try_venue_quote_to_usdt_rate_at(
                    req.exchange,
                    &req.symbol,
                    req.instrument,
                    book.timestamp_ms,
                )
                .filter(|r| *r > Decimal::ZERO);
            return LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id,
                exchange: req.exchange,
                account_id: None,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: Decimal::ZERO,
                avg_fill_price: limit_px.normalize(),
                fee_usd: Decimal::ZERO,
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                quote_to_usd_fx,
                success: true,
                is_rollback: req.is_rollback,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some(order_id),
                error: None,
                latency_us: start.elapsed().as_micros() as u64 + 120,
                execution_microstructure: None,
            };
        }

        let fill = match Self::simulate_taker_book_fill(&book, &req) {
            Ok(f) => f,
            Err(reason) => {
                return Self::rejected_leg(
                    leg_index,
                    req,
                    reason,
                    start.elapsed().as_micros() as u64,
                );
            }
        };
        let (fee_usd, fee_in_base_qty) = self.settle_paper_fill(&req, fill.base_qty, fill.avg_price);
        let quote_to_usd_fx = self
            .store
            .try_venue_quote_to_usdt_rate_at(
                req.exchange,
                &req.symbol,
                req.instrument,
                book.timestamp_ms,
            )
            .filter(|r| *r > Decimal::ZERO);
        if fill.base_qty > Decimal::ZERO && quote_to_usd_fx.is_none() {
            tracing::error!(
                exchange = %req.exchange,
                symbol = %req.symbol,
                filled_qty = %fill.base_qty,
                "Fail-closed: paper filled leg missing verified quote_to_usd_fx; canonical round-trip will be quarantined as Ambiguous"
            );
        }
        let sim_network_us = if req.is_rollback { 240 } else { 145 };
        LegExecutionResult {
            leg_index,
            client_order_id: req.client_order_id,
            exchange: req.exchange,
            account_id: None,
            symbol: req.symbol,
            instrument: req.instrument,
            side: req.side,
            requested_qty: req.quantity,
            filled_qty: fill.base_qty.normalize(),
            avg_fill_price: fill.avg_price.normalize(),
            fee_usd,
            authoritative_fee_usd: None,
            fee_in_base_qty,
            quote_to_usd_fx,
            success: true,
            is_rollback: req.is_rollback,
            certainty: OrderDeliveryCertainty::Confirmed,
            exchange_order_id: Some(format!("paper-{}", &Uuid::new_v4().to_string()[..8])),
            error: None,
            latency_us: start.elapsed().as_micros() as u64 + sim_network_us,
            execution_microstructure: None,
        }
    }

    async fn query_maker_order(
        &self,
        _req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        self.try_advance_resting_maker(exchange_order_id)
    }

    async fn cancel_maker_order(
        &self,
        _req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        let _ = self.try_advance_resting_maker(exchange_order_id);
        let mut entry = self.resting_orders.get_mut(exchange_order_id)?;
        let ord = entry.value_mut();
        ord.is_terminal = true;
        Some(MakerOrderProgress {
            exchange_order_id: exchange_order_id.to_string(),
            filled_qty: ord.filled_qty,
            avg_fill_price: if ord.filled_qty > Decimal::ZERO {
                ord.limit_price
            } else {
                Decimal::ZERO
            },
            is_terminal: true,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: Vec::new(),
            venue_updated_at_ms: None,
        })
    }

    async fn cancel_all_open_orders(
        &self,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
    ) -> usize {
        PaperExecutor::cancel_all_open_orders(self, exchange_filter, symbol_filter).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{FeedSource, PriceLevel};
    use chrono::Utc;
    use rust_decimal_macros::dec;

    fn setup_paper() -> (PaperExecutor, MarketStore, AccountPortfolio) {
        let cfg = SystemConfig::default();
        let store = MarketStore::new();
        let pf = AccountPortfolio::new_paper(&cfg.paper, &[]);
        let exec = PaperExecutor::new(store.clone(), cfg.exchanges, pf.clone(), 0.0);
        (exec, store, pf)
    }

    #[tokio::test]
    async fn ioc_limit_rejects_when_worst_price_breaches_limit_even_if_avg_within_limit() {
        let (exec, store, _) = setup_paper();
        let now_ms = Utc::now().timestamp_millis();
        // L1: 1 ETH @ 2000, L2: 1 ETH @ 2010 -> buying 2 ETH has avg_price = 2005, worst_price = 2010
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "ETH/USDT".into(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(dec!(1999), dec!(5))],
            asks: vec![
                PriceLevel::new(dec!(2000), dec!(1)),
                PriceLevel::new(dec!(2010), dec!(2)),
            ],
            timestamp_ms: now_ms,
            sequence: 1,
            source: FeedSource::Simulated,
        });

        let req = OrderRequest {
            client_order_id: "ioc-worst-1".into(),
            exchange: ExchangeId::Binance,
            symbol: "ETH/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::IocLimit,
            quantity: dec!(2),
            limit_price: Some(dec!(2006)), // avg 2005 <= 2006, but worst 2010 > 2006!,
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: Decimal::ONE,
        };
        let res = exec.execute_order(0, req).await;
        assert!(
            !res.success,
            "IocLimit must reject when worst_price breaches limit_price"
        );
    }

    #[tokio::test]
    async fn post_only_requires_non_crossed_quote_real_movement_and_supports_cancel_all() {
        let (exec, store, pf) = setup_paper();
        let now_ms = Utc::now().timestamp_millis();
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(dec!(95000), dec!(2))],
            asks: vec![PriceLevel::new(dec!(95010), dec!(2))],
            timestamp_ms: now_ms,
            sequence: 10,
            source: FeedSource::Simulated,
        });

        // 1. Crossed Post-Only buy at 95010 must be rejected
        let crossed = OrderRequest {
            client_order_id: "po-crossed".into(),
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::PostOnly,
            quantity: dec!(0.1),
            limit_price: Some(dec!(95010)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: Decimal::ONE,
        };
        assert!(!exec.execute_order(0, crossed).await.success);

        // 2. Non-crossed Post-Only buy at 95002 rests with 0 immediate fill on static book
        let resting = OrderRequest {
            client_order_id: "po-rest-1".into(),
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::PostOnly,
            quantity: dec!(0.1),
            limit_price: Some(dec!(95002)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: Decimal::ONE,
        };
        let placed = exec.execute_order(0, resting.clone()).await;
        assert!(placed.success);
        assert_eq!(placed.filled_qty, Decimal::ZERO);
        let ord_id = placed.exchange_order_id.clone().unwrap();

        let q_static = exec.query_maker_order(&resting, &ord_id).await.unwrap();
        assert_eq!(q_static.filled_qty, Decimal::ZERO);
        assert!(!q_static.is_terminal);

        // 3. Real market movement crossing 95002 fills the passive order
        store.update_book(OrderBookSnapshot {
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(dec!(95000), dec!(2))],
            asks: vec![PriceLevel::new(dec!(95001), dec!(2))],
            timestamp_ms: now_ms + 50,
            sequence: 11,
            source: FeedSource::Simulated,
        });
        let q_moved = exec.query_maker_order(&resting, &ord_id).await.unwrap();
        assert_eq!(q_moved.filled_qty, dec!(0.1));
        assert!(q_moved.is_terminal);
        assert_eq!(pf.perp_position(ExchangeId::Binance, "BTC/USDT"), dec!(0.1));

        // 4. Another non-crossed resting order (< best_ask 95001) is canceled by cancel_all_open_orders
        let resting2 = OrderRequest {
            client_order_id: "po-rest-2".into(),
            limit_price: Some(dec!(95000.5)),
            ..resting
        };
        let placed2 = exec.execute_order(0, resting2.clone()).await;
        let ord_id2 = placed2.exchange_order_id.unwrap();
        assert_eq!(
            exec.cancel_all_open_orders(Some(ExchangeId::Binance), Some("BTC/USDT"))
                .await,
            1
        );
        let q_canceled = exec.query_maker_order(&resting2, &ord_id2).await.unwrap();
        assert!(q_canceled.is_terminal);
        assert_eq!(q_canceled.filled_qty, Decimal::ZERO);
    }
}
