//! `ExecutionCoordinator` 三态未知单幂等对账、残差配平与多腿回滚单元测试套件。

use super::*;
use async_trait::async_trait;
use parking_lot::Mutex;

use crate::types::{InstrumentType, MakerOrderProgress};

fn make_test_coord(exec: Arc<ScriptedExecutor>) -> (ExecutionCoordinator, RiskEngine) {
    let sys = SystemConfig::default();
    let risk = RiskEngine::new(sys.risk.clone(), ExecutionMode::Paper);
    let store = MarketStore::new();
    let coord = ExecutionCoordinator::new_with_manager(
        exec,
        risk.clone(),
        store,
        ConfigManager::new(sys, None),
    );
    (coord, risk)
}

#[derive(Clone)]
enum ScriptedLegBehavior {
    Fill(Decimal, Decimal),
    AmbiguousTimeoutThenReconcile(Option<MakerOrderProgress>),
}

struct ScriptedExecutor {
    leg0: ScriptedLegBehavior,
    leg1: ScriptedLegBehavior,
    rollback_orders: Mutex<Vec<OrderRequest>>,
}

#[async_trait]
impl ExchangeExecutor for ScriptedExecutor {
    async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
        if req.is_rollback {
            self.rollback_orders.lock().push(req.clone());
            let fill_px = dec!(2000);
            return LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id.clone(),
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: req.quantity,
                avg_fill_price: fill_px,
                fee_usd: dec!(0.5),
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: true,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("rb-ord-1".to_string()),
                error: None,
                latency_us: 120,
                execution_microstructure: None,
            };
        }

        let behavior = if leg_index == 0 {
            &self.leg0
        } else {
            &self.leg1
        };
        match behavior {
            ScriptedLegBehavior::Fill(qty, px) => LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id.clone(),
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: *qty,
                avg_fill_price: *px,
                fee_usd: dec!(0.4),
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some(format!("ord-{}", leg_index)),
                error: None,
                latency_us: 100,
                execution_microstructure: None,
            },
            ScriptedLegBehavior::AmbiguousTimeoutThenReconcile(_) => LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id.clone(),
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: Decimal::ZERO,
                avg_fill_price: Decimal::ZERO,
                fee_usd: Decimal::ZERO,
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: false,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::AmbiguousTimeout,
                exchange_order_id: None,
                error: Some("HTTP transport timeout".to_string()),
                latency_us: 3_500_000,
                execution_microstructure: None,
            },
        }
    }

    async fn reconcile_ambiguous_order(
        &self,
        req: &OrderRequest,
        _sent_at_ms: i64,
    ) -> Option<MakerOrderProgress> {
        let behavior = if req.exchange == ExchangeId::Binance {
            &self.leg0
        } else {
            &self.leg1
        };
        match behavior {
            ScriptedLegBehavior::AmbiguousTimeoutThenReconcile(resp) => resp.clone(),
            _ => None,
        }
    }
}

fn sample_two_leg_opp() -> ArbitrageOpportunity {
    ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: AlgorithmId::SpatialTakerTaker,
        route_key: "ETH/USDT:binance->okx".to_string(),
        summary: "Buy ETH/USDT Binance @ 2000 / Sell OKX @ 2005".to_string(),
        raw_spread_bps: dec!(25),
        estimated_cost_bps: dec!(10),
        factor_score_bps: dec!(14),
        edge_estimate: None,
        notional_usd: dec!(2000),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "ETH/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                quantity: dec!(1.0),
                expected_price: dec!(2000),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Okx,
                symbol: "ETH/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Sell,
                quantity: dec!(1.0),
                expected_price: dec!(2005),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: Utc::now().timestamp_millis(),
        intent_kind: crate::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    }
}

#[tokio::test]
async fn ambiguous_timeout_reconciled_as_filled_prevents_bogus_rollback() {
    let exec = Arc::new(ScriptedExecutor {
        leg0: ScriptedLegBehavior::Fill(dec!(1.0), dec!(2000)),
        leg1: ScriptedLegBehavior::AmbiguousTimeoutThenReconcile(Some(MakerOrderProgress {
            exchange_order_id: "okx-9981".to_string(),
            filled_qty: dec!(1.0),
            avg_fill_price: dec!(2005),
            is_terminal: true,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: Vec::new(),
            venue_updated_at_ms: None,
        })),
        rollback_orders: Mutex::new(Vec::new()),
    });
    let (coord, risk) = make_test_coord(exec.clone());

    let report = coord.execute_opportunity(&sample_two_leg_opp()).await;
    assert_eq!(report.status, ExecutionStatus::Filled);
    assert!(exec.rollback_orders.lock().is_empty(), "must NOT send bogus rollback when timed-out leg actually filled");
    assert!(!risk.status_snapshot().circuit_breaker_active);
}

#[tokio::test]
async fn ambiguous_timeout_reconciled_as_zero_exposure_safely_rolls_back() {
    let exec = Arc::new(ScriptedExecutor {
        leg0: ScriptedLegBehavior::Fill(dec!(1.0), dec!(2000)),
        leg1: ScriptedLegBehavior::AmbiguousTimeoutThenReconcile(Some(MakerOrderProgress {
            exchange_order_id: "not-found".to_string(),
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            is_terminal: true,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: Vec::new(),
            venue_updated_at_ms: None,
        })),
        rollback_orders: Mutex::new(Vec::new()),
    });
    let (coord, _risk) = make_test_coord(exec.clone());

    let report = coord.execute_opportunity(&sample_two_leg_opp()).await;
    assert_eq!(report.status, ExecutionStatus::RolledBack);
    let rbs = exec.rollback_orders.lock();
    assert_eq!(rbs.len(), 1);
    assert_eq!(rbs[0].exchange, ExchangeId::Binance);
    assert_eq!(rbs[0].side, Side::Sell);
    assert_eq!(rbs[0].quantity, dec!(1.0));
}

#[tokio::test]
async fn unresolvable_ambiguous_timeout_halts_blind_rollback_and_trips_breaker() {
    let exec = Arc::new(ScriptedExecutor {
        leg0: ScriptedLegBehavior::Fill(dec!(1.0), dec!(2000)),
        leg1: ScriptedLegBehavior::AmbiguousTimeoutThenReconcile(None),
        rollback_orders: Mutex::new(Vec::new()),
    });
    let (coord, risk) = make_test_coord(exec.clone());

    let report = coord.execute_opportunity(&sample_two_leg_opp()).await;
    assert_eq!(report.status, ExecutionStatus::RollbackFailed);
    assert!(exec.rollback_orders.lock().is_empty(), "must NEVER blind-unwind when in-flight order remains unconfirmed");
    assert!(risk.status_snapshot().circuit_breaker_active);
}

#[tokio::test]
async fn asymmetric_partial_fills_auto_trim_exact_residual_delta() {
    let exec = Arc::new(ScriptedExecutor {
        leg0: ScriptedLegBehavior::Fill(dec!(1.0), dec!(2000)),
        leg1: ScriptedLegBehavior::Fill(dec!(0.35), dec!(2005)),
        rollback_orders: Mutex::new(Vec::new()),
    });
    let (coord, _risk) = make_test_coord(exec.clone());

    let report = coord.execute_opportunity(&sample_two_leg_opp()).await;
    assert_eq!(report.status, ExecutionStatus::Filled);
    let rbs = exec.rollback_orders.lock();
    assert_eq!(rbs.len(), 1, "must dispatch residual trim order for over-filled leg");
    assert_eq!(rbs[0].exchange, ExchangeId::Binance);
    assert_eq!(rbs[0].side, Side::Sell);
    assert_eq!(rbs[0].quantity, dec!(0.65));
    assert_eq!(report.rollback_results.len(), 1);
}

struct SequenceProbeExecutor {
    probes: Mutex<Vec<Option<MakerOrderProgress>>>,
    cancel_returns_none: bool,
    query_resp: Option<MakerOrderProgress>,
    rollback_fill_override: Mutex<Option<Decimal>>,
    leg0_fill: (Decimal, Decimal, Decimal),
    leg1_fill_opt: Option<(Decimal, Decimal)>,
    dispatched: Mutex<Vec<OrderRequest>>,
}

#[async_trait]
impl ExchangeExecutor for SequenceProbeExecutor {
    async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
        self.dispatched.lock().push(req.clone());
        if req.is_rollback {
            let filled = {
                let mut budget_opt = self.rollback_fill_override.lock();
                match *budget_opt {
                    Some(ref mut rem_liquidity) => {
                        let take = (*rem_liquidity).min(req.quantity).max(Decimal::ZERO);
                        *rem_liquidity = (*rem_liquidity - take).max(Decimal::ZERO);
                        take
                    }
                    None => req.quantity,
                }
            };
            return LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id.clone(),
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: filled,
                avg_fill_price: dec!(2000),
                fee_usd: dec!(0.3),
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: filled > Decimal::ZERO,
                is_rollback: true,
                certainty: if filled > Decimal::ZERO {
                    OrderDeliveryCertainty::Confirmed
                } else {
                    OrderDeliveryCertainty::RejectedZeroExposure
                },
                exchange_order_id: Some("rb-seq".into()),
                error: (filled <= Decimal::ZERO).then(|| "rollback rejected".into()),
                latency_us: 90,
                execution_microstructure: None,
            };
        }
        if req.order_type == OrderType::PostOnly {
            return LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id.clone(),
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: Decimal::ZERO,
                avg_fill_price: req.limit_price.unwrap_or(dec!(2000)),
                fee_usd: Decimal::ZERO,
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("maker-ord-1".into()),
                error: None,
                latency_us: 60,
                execution_microstructure: None,
            };
        }
        if leg_index == 0 {
            let (qty, px, base_fee) = self.leg0_fill;
            let actual_fill = if qty >= req.quantity { req.quantity } else { qty };
            return LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id.clone(),
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: actual_fill,
                avg_fill_price: px,
                fee_usd: dec!(0.4),
                authoritative_fee_usd: None,
                fee_in_base_qty: base_fee,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("ord-0".into()),
                error: None,
                latency_us: 70,
                execution_microstructure: None,
            };
        }
        if let Some((qty, px)) = self.leg1_fill_opt {
            if qty <= Decimal::ZERO {
                return LegExecutionResult {
                    leg_index,
                    client_order_id: req.client_order_id.clone(),
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: Decimal::ZERO,
                    avg_fill_price: Decimal::ZERO,
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: false,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::RejectedZeroExposure,
                    exchange_order_id: None,
                    error: Some("IOC expired".into()),
                    latency_us: 80,
                    execution_microstructure: None,
                };
            }
            let actual_fill = if qty >= req.quantity { req.quantity } else { qty };
            return LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id.clone(),
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: actual_fill,
                avg_fill_price: px,
                fee_usd: dec!(0.4),
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some(format!("ord-{}", leg_index)),
                error: None,
                latency_us: 80,
                execution_microstructure: None,
            };
        }
        LegExecutionResult {
            leg_index,
            client_order_id: req.client_order_id.clone(),
            exchange: req.exchange,
            symbol: req.symbol,
            instrument: req.instrument,
            side: req.side,
            requested_qty: req.quantity,
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            fee_usd: Decimal::ZERO,
            authoritative_fee_usd: None,
            fee_in_base_qty: Decimal::ZERO,
            account_id: None,
            quote_to_usd_fx: Some(Decimal::ONE),
            success: false,
            is_rollback: false,
            certainty: OrderDeliveryCertainty::AmbiguousTimeout,
            exchange_order_id: None,
            error: Some("timeout".into()),
            latency_us: 3_500_000,
            execution_microstructure: None,
        }
    }

    async fn query_maker_order(
        &self,
        _req: &OrderRequest,
        _exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        self.query_resp.clone()
    }

    async fn cancel_maker_order(
        &self,
        _req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        if self.cancel_returns_none {
            return None;
        }
        Some(MakerOrderProgress {
            exchange_order_id: exchange_order_id.to_string(),
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            is_terminal: true,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: Vec::new(),
            venue_updated_at_ms: None,
        })
    }

    async fn reconcile_ambiguous_order(
        &self,
        _req: &OrderRequest,
        _sent_at_ms: i64,
    ) -> Option<MakerOrderProgress> {
        let mut q = self.probes.lock();
        if q.is_empty() {
            None
        } else {
            q.remove(0)
        }
    }
}

/// 验证 `AmbiguousOrderResolver` 首轮强制退避 `>= 80ms` 且双探针防读写分离延迟（第 1 探针返回 0 成交 not-found、第 2 探针返回 1.0 满成时绝不误判零敞口误回滚）。
#[tokio::test]
async fn ambiguous_resolver_survives_first_probe_replica_lag_without_bogus_rollback() {
    let exec = Arc::new(SequenceProbeExecutor {
        probes: Mutex::new(vec![
            Some(MakerOrderProgress {
                exchange_order_id: "not-found-replica-lag".into(),
                filled_qty: Decimal::ZERO,
                avg_fill_price: Decimal::ZERO,
                is_terminal: true,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: Vec::new(),
                venue_updated_at_ms: None,
            }),
            Some(MakerOrderProgress {
                exchange_order_id: "okx-lagged-fill".into(),
                filled_qty: dec!(1.0),
                avg_fill_price: dec!(2005),
                is_terminal: true,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: Vec::new(),
                venue_updated_at_ms: None,
            }),
        ]),
        cancel_returns_none: false,
        query_resp: None,
        rollback_fill_override: Mutex::new(None),
        leg0_fill: (dec!(1.0), dec!(2000), Decimal::ZERO),
        leg1_fill_opt: None,
        dispatched: Mutex::new(Vec::new()),
    });
    let sys = SystemConfig::default();
    let risk = RiskEngine::new(sys.risk.clone(), ExecutionMode::Paper);
    let coord = ExecutionCoordinator::new_with_manager(
        exec.clone(),
        risk,
        MarketStore::new(),
        ConfigManager::new(sys, None),
    );

    let started = std::time::Instant::now();
    let report = coord.execute_opportunity(&sample_two_leg_opp()).await;
    assert!(
        started.elapsed().as_millis() >= 80,
        "initial ambiguous probe must wait >= 80ms before querying read replica"
    );
    assert_eq!(report.status, ExecutionStatus::Filled);
    assert!(
        exec.dispatched.lock().iter().all(|r| !r.is_rollback),
        "must NOT dispatch rollback when 2nd probe recovers replica-lagged fill"
    );
}

/// 验证被动 Maker 撤单与满成竞态（`cancel_maker_order -> None` 撤单因已满成失败）时强制二次查单找回成交并立即执行 Anchor 对冲。
#[tokio::test]
async fn maker_cancel_vs_fill_race_queries_final_fill_and_executes_anchor_hedge() {
    let exec = Arc::new(SequenceProbeExecutor {
        probes: Mutex::new(Vec::new()),
        cancel_returns_none: true,
        query_resp: Some(MakerOrderProgress {
            exchange_order_id: "maker-ord-1".into(),
            filled_qty: dec!(1.0),
            avg_fill_price: dec!(2000),
            is_terminal: true,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: Vec::new(),
            venue_updated_at_ms: None,
        }),
        rollback_fill_override: Mutex::new(None),
        leg0_fill: (dec!(1.0), dec!(2000), Decimal::ZERO),
        leg1_fill_opt: Some((dec!(1.0), dec!(2005))),
        dispatched: Mutex::new(Vec::new()),
    });
    let sys = SystemConfig::default();
    let risk = RiskEngine::new(sys.risk.clone(), ExecutionMode::Paper);
    let coord = ExecutionCoordinator::new_with_manager(
        exec.clone(),
        risk,
        MarketStore::new(),
        ConfigManager::new(sys, None),
    );

    let mut opp = sample_two_leg_opp();
    opp.algorithm = AlgorithmId::SpatialMakerTaker;
    let report = coord.execute_opportunity(&opp).await;
    assert_eq!(report.status, ExecutionStatus::Filled);
    let sent = exec.dispatched.lock();
    assert_eq!(sent.len(), 2, "must fire Anchor hedge after recovering Maker race fill");
    assert_eq!(sent[1].exchange, ExchangeId::Okx);
    assert_eq!(sent[1].quantity, dec!(0.999));
}

/// 验证回滚未平尽时诚实标记 `RollbackFailed`，且 `< $5.5` 微残差自动转入碎股清扫账本而不发必败微单触发误熔断。
#[tokio::test]
async fn partial_rollback_marks_rollback_failed_and_micro_residual_routes_to_dust() {
    let exec_partial_rb = Arc::new(SequenceProbeExecutor {
        probes: Mutex::new(Vec::new()),
        cancel_returns_none: false,
        query_resp: None,
        rollback_fill_override: Mutex::new(Some(dec!(0.4))),
        leg0_fill: (dec!(1.0), dec!(2000), Decimal::ZERO),
        leg1_fill_opt: Some((Decimal::ZERO, Decimal::ZERO)),
        dispatched: Mutex::new(Vec::new()),
    });
    let sys = SystemConfig::default();
    let risk = RiskEngine::new(sys.risk.clone(), ExecutionMode::Paper);
    let pos_mgr = PositionManager::new_in_memory();
    let coord = ExecutionCoordinator::new_with_manager(
        exec_partial_rb.clone(),
        risk.clone(),
        MarketStore::new(),
        ConfigManager::new(sys.clone(), None),
    );
    coord.attach_position_manager(pos_mgr.clone());
    let rep_fail = coord.execute_opportunity(&sample_two_leg_opp()).await;
    assert_eq!(rep_fail.status, ExecutionStatus::RollbackFailed);
    assert!(risk.is_circuit_breaker_active());
    // 验证薄盘口执行了最多 3 轮递进价格保护带（±50 -> ±100 -> ±150 bps）IOC 扫单，并将残余 0.6 ETH 显式登记为 Degraded 孤腿持仓 + 局部只减仓冻结！
    let rb_reqs: Vec<OrderRequest> = exec_partial_rb
        .dispatched
        .lock()
        .iter()
        .filter(|r| r.is_rollback)
        .cloned()
        .collect();
    assert_eq!(rb_reqs.len(), 3, "must attempt all 3 stepped IOC collar rounds on thin book");
    assert!(rb_reqs[0].limit_price.unwrap() > rb_reqs[1].limit_price.unwrap());
    assert!(rb_reqs[1].limit_price.unwrap() > rb_reqs[2].limit_price.unwrap());
    assert_eq!(pos_mgr.degraded_positions_count(), 1);
    assert_eq!(pos_mgr.all_directional_positions()[0].base_qty, dec!(0.6));
    assert!(risk.is_scope_frozen_reduce_only(None, ExchangeId::Binance, "ETH/USDT"));

    // 微残差 $4.0（0.002 ETH @ $2000 < $5.5 MIN_NOTIONAL）：自动记入 OmsAccountingEngine 碎股池且保持 Filled 零熔断
    let exec_dust = Arc::new(SequenceProbeExecutor {
        probes: Mutex::new(Vec::new()),
        cancel_returns_none: false,
        query_resp: None,
        rollback_fill_override: Mutex::new(None),
        leg0_fill: (dec!(1.000), dec!(2000), Decimal::ZERO),
        leg1_fill_opt: Some((dec!(0.998), dec!(2005))),
        dispatched: Mutex::new(Vec::new()),
    });
    let risk2 = RiskEngine::new(sys.risk.clone(), ExecutionMode::Paper);
    let store2 = MarketStore::new();
    let oms = crate::oms::OmsAccountingEngine::new();
    let coord2 = ExecutionCoordinator::new_with_manager(
        exec_dust.clone(),
        risk2.clone(),
        store2.clone(),
        ConfigManager::new(sys, None),
    );
    coord2.attach_oms_accounting(oms.clone());

    let rep_dust = coord2.execute_opportunity(&sample_two_leg_opp()).await;
    assert_eq!(rep_dust.status, ExecutionStatus::Filled);
    assert!(!risk2.is_circuit_breaker_active());
    assert!(exec_dust.dispatched.lock().iter().all(|r| !r.is_rollback));
    let dust_items = oms.list_dust(&store2);
    assert_eq!(dust_items.len(), 1);
    assert_eq!(dust_items[0].dust_qty, dec!(0.002));
}

/// 验证三腿三角套利严格跟踪每腿扣费后持有的真实资产量纲（如 `Buy ETH/USDT` 扣 `0.001 ETH` 后用于 `Buy SOL/ETH` 精确反算 `SOL` 数量并在失败时按扣费后净额回滚）。
#[tokio::test]
async fn sequential_triangular_tracks_post_fee_asset_flow_and_unwinds_post_fee_qty() {
    struct TriFlowExecutor {
        dispatched: Mutex<Vec<OrderRequest>>,
    }

    #[async_trait]
    impl ExchangeExecutor for TriFlowExecutor {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            self.dispatched.lock().push(req.clone());
            if req.is_rollback {
                return LegExecutionResult {
                    leg_index,
                    client_order_id: req.client_order_id.clone(),
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: req.quantity,
                    avg_fill_price: dec!(2000),
                    fee_usd: dec!(0.5),
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: true,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("tri-rb".into()),
                    error: None,
                    latency_us: 50,
                    execution_microstructure: None,
                };
            }
            if leg_index == 0 {
                return LegExecutionResult {
                    leg_index,
                    client_order_id: req.client_order_id.clone(),
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: dec!(1.0),
                    avg_fill_price: dec!(2000),
                    fee_usd: dec!(2.0),
                    authoritative_fee_usd: None,
                    fee_in_base_qty: dec!(0.001),
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("tri-0".into()),
                    error: None,
                    latency_us: 50,
                    execution_microstructure: None,
                };
            }
            // Leg 1 模拟失败，同时检验传入的 SOL 买单数量及后续针对 Leg 0 净持仓 0.999 ETH 的回滚量
            LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id.clone(),
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: Decimal::ZERO,
                avg_fill_price: Decimal::ZERO,
                fee_usd: Decimal::ZERO,
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: false,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::RejectedZeroExposure,
                exchange_order_id: None,
                error: Some("SOL/ETH depth moved".into()),
                latency_us: 50,
                execution_microstructure: None,
            }
        }
    }

    let exec = Arc::new(TriFlowExecutor {
        dispatched: Mutex::new(Vec::new()),
    });
    let sys = SystemConfig::default();
    let risk = RiskEngine::new(sys.risk.clone(), ExecutionMode::Paper);
    let coord = ExecutionCoordinator::new_with_manager(
        exec.clone(),
        risk,
        MarketStore::new(),
        ConfigManager::new(sys, None),
    );
    coord.attach_catalog(arb_venues::catalog::InstrumentCatalog::new());

    let tri_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Triangular,
        algorithm: AlgorithmId::AutoGraphTriangular,
        route_key: "tri:binance:USDT->ETH->SOL->USDT".into(),
        summary: "Triangular".into(),
        raw_spread_bps: dec!(35),
        estimated_cost_bps: dec!(20),
        factor_score_bps: dec!(15),
        edge_estimate: None,
        notional_usd: dec!(2000),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "ETH/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                quantity: dec!(1.0),
                expected_price: dec!(2000),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Binance,
                symbol: "SOL/ETH".into(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                quantity: dec!(20.0),
                expected_price: dec!(0.05),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 2,
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Sell,
                quantity: dec!(20.0),
                expected_price: dec!(101),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: Utc::now().timestamp_millis(),
        intent_kind: crate::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };

    let rep = coord.execute_opportunity(&tri_opp).await;
    assert_eq!(rep.status, ExecutionStatus::RolledBack);
    let sent = exec.dispatched.lock();
    assert_eq!(sent.len(), 3);
    // Leg 0 净获得 0.999 ETH，且在计算 Leg 1 (Buy SOL/ETH @ 0.05) 数量前已前置扣除 +25 bps IocLimit 冻结溢价缓冲（0.05 * 1.0025 = 0.050125），确保 qty * limit_price <= 0.999 ETH 绝不触发 -2010 余额不足！
    assert_eq!(sent[1].symbol, "SOL/ETH");
    let leg1_limit = sent[1].limit_price.expect("Leg 1 IocLimit price");
    assert!(
        sent[1].quantity * leg1_limit <= dec!(0.999),
        "frozen quote {} * {} must never exceed post-fee held 0.999 ETH",
        sent[1].quantity,
        leg1_limit
    );
    assert!(sent[1].quantity > dec!(19.90) && sent[1].quantity < dec!(19.98));
    // 回滚 Leg 0 严格使用有界 ±150 bps IocLimit 领口，且只卖出扣费后净持有的 0.999 ETH
    assert!(sent[2].is_rollback);
    assert_eq!(sent[2].order_type, OrderType::IocLimit);
    assert_eq!(sent[2].symbol, "ETH/USDT");
    assert_eq!(sent[2].side, Side::Sell);
    assert_eq!(sent[2].quantity, dec!(0.999));
}

/// 验证：
/// 1) 跨计价稳定币双腿（`BTC/USDT` vs `BTC/USDC`）部分成交时按基础资产 `BTC` 自动削平残差，且所有回滚/削平单均使用有界 `±150 bps` `OrderType::IocLimit`（绝无裸 `Market` 单）；
/// 2) 现货 `Side::Sell` 卖超微残差绝不记入 `oms.record_dust` 正向待卖碎股池；
/// 3) 全生命周期自动推进 `OrderFsmRegistry` 状态机！
#[tokio::test]
async fn cross_quote_partial_fill_trims_base_delta_with_bounded_collar_and_sell_overfill_never_records_dust() {
    let exec = Arc::new(ScriptedExecutor {
        leg0: ScriptedLegBehavior::Fill(dec!(0.20), dec!(95000)),
        leg1: ScriptedLegBehavior::Fill(dec!(1.00), dec!(95050)),
        rollback_orders: Mutex::new(Vec::new()),
    });
    let (coord, _risk) = make_test_coord(exec.clone());
    let mut opp = sample_two_leg_opp();
    opp.legs[0].symbol = "BTC/USDT".to_string();
    opp.legs[0].expected_price = dec!(95000);
    opp.legs[0].client_order_id = Some("cid-cross-0".to_string());
    opp.legs[1].symbol = "BTC/USDC".to_string();
    opp.legs[1].expected_price = dec!(95050);
    opp.legs[1].client_order_id = Some("cid-cross-1".to_string());

    let report = coord
        .execute_opportunity_for_instance(&opp, Some("inst-cross-btc".into()))
        .await;
    assert_eq!(report.status, ExecutionStatus::Filled);
    {
        let rbs = exec.rollback_orders.lock();
        assert_eq!(
            rbs.len(),
            1,
            "BTC/USDT vs BTC/USDC partial fill MUST trim 0.80 BTC residual delta!"
        );
        assert_eq!(rbs[0].symbol, "BTC/USDC");
        assert_eq!(rbs[0].side, Side::Buy);
        assert_eq!(rbs[0].quantity, dec!(0.80));
        assert_eq!(rbs[0].order_type, OrderType::IocLimit);
        assert!(rbs[0].limit_price.unwrap() > dec!(95050));
    }

    // 验证 OrderFsmRegistry 完整登记了双腿及配平单终态
    let fsm0 = coord.order_fsm().get("cid-cross-0").expect("leg 0 in OrderFsm");
    let fsm1 = coord.order_fsm().get("cid-cross-1").expect("leg 1 in OrderFsm");
    assert!(fsm0.state.is_terminal());
    assert_eq!(fsm1.state, OrderLifecycleState::Filled);
    assert_eq!(fsm0.instance_id.as_deref(), Some("inst-cross-btc"));

    // 验证现货 Sell 腿卖超微残差（$3.8 < $5.5 MIN_NOTIONAL）绝不记入 oms.record_dust！
    let exec_sell_over = Arc::new(SequenceProbeExecutor {
        probes: Mutex::new(Vec::new()),
        cancel_returns_none: false,
        query_resp: None,
        rollback_fill_override: Mutex::new(None),
        leg0_fill: (dec!(0.998), dec!(2000), Decimal::ZERO), // Buy filled 0.998 ETH
        leg1_fill_opt: Some((dec!(1.000), dec!(2005))),       // Sell filled 1.000 ETH (Sell over-fill by 0.002 ETH = $4)
        dispatched: Mutex::new(Vec::new()),
    });
    let sys = SystemConfig::default();
    let store2 = MarketStore::new();
    let oms = crate::oms::OmsAccountingEngine::new();
    let coord2 = ExecutionCoordinator::new_with_manager(
        exec_sell_over,
        RiskEngine::new(sys.risk.clone(), ExecutionMode::Paper),
        store2.clone(),
        ConfigManager::new(sys, None),
    );
    coord2.attach_oms_accounting(oms.clone());
    let rep2 = coord2.execute_opportunity(&sample_two_leg_opp()).await;
    assert_eq!(rep2.status, ExecutionStatus::Filled);
    assert!(
        oms.list_dust(&store2).is_empty(),
        "Sell over-fill deficit must NEVER be recorded as positive sweepable spot dust!"
    );
}

#[tokio::test]
async fn single_leg_passive_maker_dispatches_post_only_and_gtx_rejects_never_trip_circuit_breaker() {
    struct GtxRejectExecutor {
        seen_requests: Mutex<Vec<OrderRequest>>,
    }

    #[async_trait]
    impl ExchangeExecutor for GtxRejectExecutor {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            self.seen_requests.lock().push(req.clone());
            LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id.clone(),
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: Decimal::ZERO,
                avg_fill_price: Decimal::ZERO,
                fee_usd: Decimal::ZERO,
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: false,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::RejectedZeroExposure,
                exchange_order_id: None,
                error: Some("GTX Post-Only order would cross book".to_string()),
                latency_us: 850,
                execution_microstructure: None,
            }
        }
    }

    let exec = Arc::new(GtxRejectExecutor {
        seen_requests: Mutex::new(Vec::new()),
    });
    let sys = SystemConfig::default();
    let risk = RiskEngine::new(sys.risk.clone(), ExecutionMode::Paper);
    let store = MarketStore::new();
    let coord = ExecutionCoordinator::new_with_manager(
        exec.clone(),
        risk.clone(),
        store,
        ConfigManager::new(sys, None),
    );

    let opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: AlgorithmId::QuantAdaptiveGrid,
        route_key: "quant_grid:SOL/USDT:long:binance".to_string(),
        summary: "ATR grid passive buy".to_string(),
        raw_spread_bps: dec!(22.0),
        estimated_cost_bps: dec!(6.5),
        factor_score_bps: dec!(15.5),
        edge_estimate: None,
        notional_usd: dec!(100.0),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: dec!(100.00),
            quantity: dec!(1.0),
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: Utc::now().timestamp_millis(),
        intent_kind: crate::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };

    // 连续 5 次 GTX 拒单：必须走 PostOnly 且绝不触发 3 次连续失败熔断器！
    for _ in 0..5 {
        let mut each = opp.clone();
        each.id = Uuid::new_v4();
        let rep = coord.execute_opportunity(&each).await;
        assert_eq!(rep.status, ExecutionStatus::RejectedByRisk);
    }
    let reqs = exec.seen_requests.lock();
    assert_eq!(reqs.len(), 5);
    assert!(reqs.iter().all(|r| r.order_type == OrderType::PostOnly));
    let snap = risk.status_snapshot();
    assert!(!snap.circuit_breaker_active);
    assert_eq!(snap.consecutive_failures, 0);
}

/// 验证薄盘口分档流动性下 3 轮递进价格保护带（`±50 -> ±100 -> ±150 bps`）IOC 回滚：
/// 第 1 轮（50 bps）部分成交 0.4 ETH、第 2 轮（100 bps）部分成交 0.35 ETH、第 3 轮（150 bps）吃尽剩余 0.25 ETH -> 完整收敛为 `RolledBack` 零裸敞口！
#[tokio::test]
async fn stepped_three_round_ioc_rollback_sweeps_thin_book_tiers_to_zero_residual() {
    struct ThinBookSteppedExecutor {
        rollback_round_fills: Mutex<Vec<Decimal>>,
        rollback_reqs: Mutex<Vec<OrderRequest>>,
    }

    #[async_trait]
    impl ExchangeExecutor for ThinBookSteppedExecutor {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            if req.is_rollback {
                self.rollback_reqs.lock().push(req.clone());
                let mut q = self.rollback_round_fills.lock();
                let fill = if q.is_empty() {
                    Decimal::ZERO
                } else {
                    q.remove(0).min(req.quantity)
                };
                return LegExecutionResult {
                    leg_index,
                    client_order_id: req.client_order_id.clone(),
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: fill,
                    avg_fill_price: req.limit_price.unwrap_or(dec!(1980)),
                    fee_usd: dec!(0.2),
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: fill > Decimal::ZERO,
                    is_rollback: true,
                    certainty: if fill > Decimal::ZERO {
                        OrderDeliveryCertainty::Confirmed
                    } else {
                        OrderDeliveryCertainty::RejectedZeroExposure
                    },
                    exchange_order_id: Some("rb-step".into()),
                    error: (fill <= Decimal::ZERO).then(|| "thin book".into()),
                    latency_us: 80,
                    execution_microstructure: None,
                };
            }
            if leg_index == 0 {
                LegExecutionResult {
                    leg_index,
                    client_order_id: req.client_order_id.clone(),
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: dec!(1.0),
                    avg_fill_price: dec!(2000),
                    fee_usd: dec!(0.4),
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("entry-0".into()),
                    error: None,
                    latency_us: 70,
                    execution_microstructure: None,
                }
            } else {
                LegExecutionResult {
                    leg_index,
                    client_order_id: req.client_order_id.clone(),
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: Decimal::ZERO,
                    avg_fill_price: Decimal::ZERO,
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: None,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: false,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::RejectedZeroExposure,
                    exchange_order_id: None,
                    error: Some("IOC miss".into()),
                    latency_us: 70,
                    execution_microstructure: None,
                }
            }
        }
    }

    let exec = Arc::new(ThinBookSteppedExecutor {
        rollback_round_fills: Mutex::new(vec![dec!(0.40), dec!(0.35), dec!(0.25)]),
        rollback_reqs: Mutex::new(Vec::new()),
    });
    let sys = SystemConfig::default();
    let risk = RiskEngine::new(sys.risk.clone(), ExecutionMode::Paper);
    let pos_mgr = PositionManager::new_in_memory();
    let wal = ExecutionCrashWal::new_in_memory();
    let coord = ExecutionCoordinator::new_with_manager(
        exec.clone(),
        risk.clone(),
        MarketStore::new(),
        ConfigManager::new(sys, None),
    );
    coord.attach_position_manager(pos_mgr.clone());
    coord.attach_crash_wal(wal.clone());

    let mut opp = sample_two_leg_opp();
    opp.legs[0].instrument = InstrumentType::Perp;
    opp.legs[1].instrument = InstrumentType::Perp;

    let rep = coord.execute_opportunity(&opp).await;
    assert_eq!(rep.status, ExecutionStatus::RolledBack);
    assert_eq!(rep.rollback_results.len(), 3);
    let rbs = exec.rollback_reqs.lock();
    assert_eq!(rbs.len(), 3);
    assert_eq!(rbs[0].quantity, dec!(1.0));
    assert_eq!(rbs[1].quantity, dec!(0.60));
    assert_eq!(rbs[2].quantity, dec!(0.25));
    // 卖单回滚限价从 -50 bps (1990) -> -100 bps (1980) -> -150 bps (1970) 严格阶梯递进
    assert_eq!(rbs[0].limit_price, Some(dec!(1990)));
    assert_eq!(rbs[1].limit_price, Some(dec!(1980)));
    assert_eq!(rbs[2].limit_price, Some(dec!(1970)));
    assert_eq!(pos_mgr.degraded_positions_count(), 0);
    assert!(!risk.is_scope_frozen_reduce_only(None, ExchangeId::Binance, "ETH/USDT"));
    assert!(wal.list_inflight_intents().is_empty());
}

#[tokio::test]
async fn r3_stamp_instance_effective_leverage_persists_into_crash_wal_and_ambiguous_reconcile_before_dispatch()
{
    struct WalLeverageInspectExecutor {
        wal: ExecutionCrashWal,
        observed_wal_leverages: Mutex<Vec<Decimal>>,
        observed_reconcile_leverages: Mutex<Vec<Decimal>>,
    }

    #[async_trait::async_trait]
    impl ExchangeExecutor for WalLeverageInspectExecutor {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            for rec in self.wal.list_inflight_intents() {
                for l in &rec.legs {
                    self.observed_wal_leverages.lock().push(l.effective_leverage);
                }
                for rb in &rec.rollback_legs {
                    self.observed_wal_leverages
                        .lock()
                        .push(rb.effective_leverage);
                }
            }
            if leg_index == 0 && !req.is_rollback {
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
                    avg_fill_price: Decimal::ZERO,
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    quote_to_usd_fx: None,
                    success: false,
                    is_rollback: false,
                    certainty: OrderDeliveryCertainty::AmbiguousTimeout,
                    exchange_order_id: None,
                    error: Some("timeout".into()),
                    latency_us: 100,
                    execution_microstructure: None,
                };
            }
            LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id,
                exchange: req.exchange,
                account_id: None,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: if req.is_rollback {
                    req.quantity
                } else {
                    Decimal::ZERO
                },
                avg_fill_price: if req.is_rollback {
                    dec!(2000)
                } else {
                    Decimal::ZERO
                },
                fee_usd: Decimal::ZERO,
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: req.is_rollback,
                is_rollback: req.is_rollback,
                certainty: if req.is_rollback {
                    OrderDeliveryCertainty::Confirmed
                } else {
                    OrderDeliveryCertainty::RejectedZeroExposure
                },
                exchange_order_id: Some("rb-1".into()),
                error: None,
                latency_us: 100,
                execution_microstructure: None,
            }
        }

        async fn reconcile_ambiguous_order(
            &self,
            req: &OrderRequest,
            _sent_at_ms: i64,
        ) -> Option<MakerOrderProgress> {
            self.observed_reconcile_leverages
                .lock()
                .push(req.effective_leverage);
            Some(MakerOrderProgress {
                exchange_order_id: "bn-perp-10x".into(),
                filled_qty: req.quantity,
                avg_fill_price: dec!(2000),
                is_terminal: true,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: Vec::new(),
                venue_updated_at_ms: None,
            })
        }
    }

    let wal = ExecutionCrashWal::new_in_memory();
    let exec = Arc::new(WalLeverageInspectExecutor {
        wal: wal.clone(),
        observed_wal_leverages: Mutex::new(Vec::new()),
        observed_reconcile_leverages: Mutex::new(Vec::new()),
    });
    let sys = SystemConfig::default();
    let risk = RiskEngine::new(sys.risk.clone(), ExecutionMode::Paper);
    let store = MarketStore::new();
    let now_ms = Utc::now().timestamp_millis();
    store.update_book(crate::types::OrderBookSnapshot {
        exchange: ExchangeId::Binance,
        symbol: "ETH/USDT".into(),
        instrument: InstrumentType::Perp,
        bids: vec![crate::types::PriceLevel::new(dec!(2000), dec!(10))],
        asks: vec![crate::types::PriceLevel::new(dec!(2001), dec!(10))],
        timestamp_ms: now_ms,
        sequence: 1,
        source: crate::types::FeedSource::Simulated,
    });
    let coord = ExecutionCoordinator::new_with_manager(
        exec.clone(),
        risk,
        store,
        ConfigManager::new(sys, None),
    );
    coord.attach_crash_wal(wal);
    coord.set_instance_target_leverage("inst-10x", dec!(10));

    let mut opp = sample_two_leg_opp();
    opp.legs[0].instrument = InstrumentType::Perp;
    opp.legs[1].instrument = InstrumentType::Perp;

    let rep = coord
        .execute_opportunity_for_instance(&opp, Some("inst-10x".to_string()))
        .await;
    assert_eq!(rep.status, ExecutionStatus::RolledBack);

    let wal_levs = exec.observed_wal_leverages.lock().clone();
    assert!(!wal_levs.is_empty());
    assert!(
        wal_levs.iter().all(|&l| l == dec!(10)),
        "Every Perp OrderRequest persisted in Crash-WAL (intent + rollback) MUST carry 10x leverage, never 1x: {:?}",
        wal_levs
    );
    let rec_levs = exec.observed_reconcile_leverages.lock().clone();
    assert_eq!(
        rec_levs,
        vec![dec!(10)],
        "resolve_ambiguous_leg_outcome MUST pass stamped 10x req to reconcile_ambiguous_order"
    );
}
