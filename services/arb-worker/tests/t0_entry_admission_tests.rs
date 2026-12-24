//! T0 实盘新开仓唯一准入总闸（`EntryAdmission`）全量验收测试：
//! 1. Live + 无 `EdgeEstimate` / 空 `ValidationStore` 覆盖全量 25 个 `AlgorithmId` -> 0 新单，聚合计数无日志风暴。
//! 2. `valid_until_ms <= now_ms`、`model_hash` 失配、`cost_model_version` 过期、盘口/FX 过期、市场状态不支持 -> 100% 拒绝。
//! 3. `factor_score_bps` 跨过 `min_net_spread_bps` 但 `lower_net_bps <= 0` -> 拒绝 `BelowLowerBound`。
//! 4. `OpportunityIntentKind::ReduceOnlyExit` 在上述所有拒绝条件下仍 100% 放行。
//! 5. 合法 `RawL2` 校准产物 + 匹配 `ValidationStore` 与 `lease.approved_model_hash` -> 颁发 `EntryTicket` 并允许执行；
//!    任何配置开关（如 `min_net_spread_bps = 0`）无法绕过 Live 准入总闸。

use std::collections::BTreeMap;

use arb_config::{ConfigManager, ExecutionMode, SystemConfig};
use arb_types::{
    AlgorithmId, ApprovedModelRecord, ArbitrageOpportunity, DataFidelity, DenyReason, EdgeEstimate,
    ExchangeId, FeedSource, InstrumentType, OpportunityIntentKind, OrderBookSnapshot,
    PlacementPolicy, PlannedLeg, PriceLevel, Side, StrategyAssignmentLease, StrategyKind,
    ValidationStore,
};
use arb_worker::node::WorkerExecutionNode;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

fn seed_fresh_books(node: &WorkerExecutionNode, now_ms: i64) {
    for ex in [ExchangeId::Binance, ExchangeId::Okx, ExchangeId::Hyperliquid] {
        for inst in [InstrumentType::Spot, InstrumentType::Perp] {
            node.store.update_book(OrderBookSnapshot {
                exchange: ex,
                symbol: "SOL/USDT".into(),
                instrument: inst,
                bids: vec![PriceLevel::new(dec!(100.00), dec!(500))],
                asks: vec![PriceLevel::new(dec!(100.02), dec!(500))],
                timestamp_ms: now_ms - 50,
                sequence: 1,
                source: FeedSource::Simulated,
            });
        }
    }
}

fn make_live_lease(
    algo: AlgorithmId,
    approved_model_hash: Option<&str>,
    approved_cost_model_version: Option<&str>,
    pause_new_orders: bool,
) -> StrategyAssignmentLease {
    StrategyAssignmentLease {
        instance_id: format!("live-{}", algo.archetype_key()),
        strategy_name: format!("Live {:?}", algo),
        archetype_key: algo.archetype_key().to_string(),
        stage_key: "production_live".to_string(),
        assigned_node_id: Some("worker-sg-01".to_string()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 1,
        lease_expires_at_ms: i64::MAX / 2,
        lease_ttl_remaining_ms: 60_000,
        symbols: vec!["SOL/USDT".to_string()],
        account_ids: vec!["bn-main".to_string(), "okx-main".to_string()],
        primary_exchange: None,
        target_exchanges: Vec::new(),
        allowed_exchanges: vec![ExchangeId::Binance, ExchangeId::Okx, ExchangeId::Hyperliquid],
        depth_tier_key: "bbo".to_string(),
        min_net_spread_bps: dec!(-100),
        order_notional_usd: dec!(100),
        allocated_capital_usd: dec!(5000),
        enabled: true,
        max_loss_usd: dec!(100),
        remaining_loss_budget_usd: Some(dec!(100)),
        target_leverage: dec!(3),
        pause_new_orders,
        approved_model_hash: approved_model_hash.map(str::to_string),
        approved_cost_model_version: approved_cost_model_version.map(str::to_string),
        kline_live_seal: None,
        claimed_accounts: BTreeMap::new(),
        symbol_routing_rules: Vec::new(),
    }
}

fn make_opp_for_algo(
    algo: AlgorithmId,
    intent_kind: OpportunityIntentKind,
    factor_score_bps: Decimal,
    edge_estimate: Option<EdgeEstimate>,
    now_ms: i64,
) -> ArbitrageOpportunity {
    let strategy = match algo {
        AlgorithmId::DerivativesFundingLifecycle | AlgorithmId::CrossPerpFundingArb => {
            StrategyKind::FundingRate
        }
        AlgorithmId::AutoGraphTriangular | AlgorithmId::StablecoinBridgeFx => {
            StrategyKind::Triangular
        }
        AlgorithmId::DislocationWickSniper
        | AlgorithmId::QuantObiReversal
        | AlgorithmId::QuantVolBreakout
        | AlgorithmId::QuantHlCascade
        | AlgorithmId::QuantFundingSnapback
        | AlgorithmId::QuantBollingerLimitFade
        | AlgorithmId::QuantMtfTrendTrailing
        | AlgorithmId::QuantOiFundingSqueeze
        | AlgorithmId::QuantCvdAbsorptionDivergence => StrategyKind::Dislocation,
        _ => StrategyKind::Spatial,
    };
    let id = edge_estimate
        .as_ref()
        .map_or_else(Uuid::new_v4, |e| e.opportunity_id);
    let mut opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id,
        strategy,
        algorithm: algo,
        route_key: format!("{}:SOL/USDT:binance", algo.archetype_key()),
        summary: format!("T0 test {:?}", algo),
        raw_spread_bps: factor_score_bps + dec!(8),
        estimated_cost_bps: dec!(8),
        factor_score_bps,
        edge_estimate,
        notional_usd: dec!(100),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: dec!(100.02),
            quantity: dec!(1.0),
            client_order_id: None,
            reduce_only: intent_kind == OpportunityIntentKind::ReduceOnlyExit,
        }],
        detected_at_ms: now_ms,
        intent_kind,
        exit_plan: Some(arb_types::ExitPlan {
            lifecycle: algo.position_lifecycle(),
            max_hold_ms: 300_000,
            net_take_profit_bps: Some(dec!(18)),
            net_stop_loss_bps: Some(dec!(-25)),
            target_exit_basis_bps: None,
            max_adverse_basis_widening_bps: None,
            trailing_activation_net_bps: None,
            trailing_retrace_bps: None,
            round_trip_fee_bps: dec!(8),
            normal_exit_collar_bps: dec!(35),
        }),
        cost_breakdown: None,
        cost_estimate: None,
    };
    let computed_hash = {
        let books: Vec<arb_types::LegBookHashInput> = opp
            .legs
            .iter()
            .map(|l| arb_types::LegBookHashInput {
                exchange: l.exchange,
                symbol: l.symbol.clone(),
                instrument: l.instrument,
                best_bid: dec!(100.00),
                best_ask: dec!(100.02),
                sequence: 1,
                book_ts_ms: now_ms - 50,
            })
            .collect();
        arb_types::compute_opportunity_snapshot_hash(&opp, &books)
    };
    if let Some(ref mut est) = opp.edge_estimate {
        if est.feature_snapshot_hash == "snap:sha256:t0_test" {
            est.feature_snapshot_hash = computed_hash;
        }
    }
    opp
}

fn valid_estimate(now_ms: i64, lower_bps: Decimal) -> EdgeEstimate {
    let algo = AlgorithmId::QuantMtfTrendTrailing;
    let code_hash = arb_strategy::strategy_code_fingerprint(algo);
    let rt_cfg_hash = SystemConfig::paper_sandbox_default()
        .strategies
        .runtime_decision_fingerprint(algo);
    let params_hash = arb_types::compute_strategy_params_hash(algo, dec!(-100));
    let config_hash = arb_types::compute_strategy_config_hash(
        algo,
        &["SOL/USDT".to_string()],
        &[ExchangeId::Binance],
        dec!(25),
        dec!(150),
        300_000,
        &rt_cfg_hash,
    );
    EdgeEstimate {
        opportunity_id: Uuid::new_v4(),
        algorithm: algo,
        symbol: "SOL/USDT".into(),
        venues: vec![ExchangeId::Binance],
        min_notional_usd: dec!(25),
        calibrated_notional_usd: dec!(100),
        max_notional_usd: dec!(150),
        feature_snapshot_hash: "snap:sha256:t0_test".into(),
        model_id: "oos_cal_v1".into(),
        model_hash: "sha256:approved_model_v1".into(),
        strategy_code_sha256: code_hash,
        strategy_params_hash: params_hash,
        strategy_config_hash: config_hash,
        cost_model_version: "vip0_bbo_v1".into(),
        data_fidelity: DataFidelity::RawL2,
        created_at_ms: now_ms - 5_000,
        decision_ts_ms: now_ms - 10,
        recv_ts_ms: now_ms - 20,
        valid_until_ms: now_ms + 300_000,
        horizon_ms: 300_000,
        mean_net_bps: dec!(14.0),
        lower_net_bps: lower_bps,
        p_win: dec!(0.62),
        sample_n: 250,
        independent_clusters: 40,
        regime_tag: Some("normal".into()),
    }
}

fn make_two_bins() -> Vec<arb_types::SignalCalibrationBin> {
    vec![
        arb_types::SignalCalibrationBin {
            regime_tag: "tight_liquid".into(),
            min_signal_abs_bps: dec!(10),
            max_signal_abs_bps: dec!(25),
            oos_coverage_ratio: dec!(0.50),
            sample_n: 120,
            independent_clusters: 20,
            oos_mean_gross_bps: dec!(20.0),
            oos_lower_gross_bps: dec!(12.5),
            oos_p_win: dec!(0.60),
        },
        arb_types::SignalCalibrationBin {
            regime_tag: "tight_liquid".into(),
            min_signal_abs_bps: dec!(26),
            max_signal_abs_bps: dec!(80),
            oos_coverage_ratio: dec!(0.50),
            sample_n: 130,
            independent_clusters: 20,
            oos_mean_gross_bps: dec!(24.0),
            oos_lower_gross_bps: dec!(15.0),
            oos_p_win: dec!(0.64),
        },
    ]
}

fn make_live_node() -> WorkerExecutionNode {
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.execution_mode = ExecutionMode::Live;
    // 故意把所有策略阈值压到 0，验证配置项无法绕过 T0 实盘准入总闸
    cfg.strategies.spatial.min_net_spread_bps = Decimal::ZERO;
    cfg.strategies.funding.min_funding_rate_bps = Decimal::ZERO;
    cfg.strategies.triangular.min_net_profit_bps = Decimal::ZERO;
    cfg.strategies.dislocation.min_dislocation_bps = Decimal::ZERO;
    WorkerExecutionNode::new(ConfigManager::new_in_memory(cfg))
}

#[test]
fn t0_all_25_algorithms_without_evidence_are_blocked_in_live_and_aggregated() {
    let now_ms = 1_780_000_000_000i64;
    let node = make_live_node();
    seed_fresh_books(&node, now_ms);

    for &algo in &AlgorithmId::ALL {
        let lease = make_live_lease(algo, None, None, false);
        let leases = vec![lease];
        let opp = make_opp_for_algo(algo, OpportunityIntentKind::Entry, dec!(50.0), None, now_ms);
        let res = node.check_live_entry_admission(&opp, Some(&leases), now_ms);
        assert_eq!(
            res,
            Err(DenyReason::NoEvidence),
            "Algorithm {:?} without EdgeEstimate MUST be blocked by T0 entry_admission in Live mode",
            algo
        );
        // 连续重复 3 次验证状态聚合而非无限膨胀
        let _ = node.check_live_entry_admission(&opp, Some(&leases), now_ms + 100);
        let _ = node.check_live_entry_admission(&opp, Some(&leases), now_ms + 200);
    }

    let summary = node.admission_rejection_snapshot();
    assert_eq!(summary.len(), AlgorithmId::ALL.len());
    assert!(summary.iter().all(|s| s.count == 3 && s.reason == DenyReason::NoEvidence));
}

#[test]
fn t0_rejects_expired_model_hash_mismatch_stale_cost_stale_data_and_non_positive_lower_bound() {
    let now_ms = 1_780_000_000_000i64;
    let node = make_live_node();
    seed_fresh_books(&node, now_ms);

    let algo = AlgorithmId::QuantMtfTrendTrailing;
    let mut store = ValidationStore::new();
    store.register_cost_model_version("vip0_bbo_v1", now_ms + 60_000);
    store
        .register_model(ApprovedModelRecord {
            model_id: "oos_cal_v1".into(),
            model_hash: "sha256:approved_model_v1".into(),
            algorithm: algo,
            strategy_code_sha256: arb_strategy::strategy_code_fingerprint(algo),
            strategy_params_hash: arb_types::compute_strategy_params_hash(algo, dec!(-100)),
            strategy_config_hash: arb_types::compute_strategy_config_hash(
                algo,
                &["SOL/USDT".to_string()],
                &[ExchangeId::Binance],
                dec!(25),
                dec!(150),
                300_000,
                &SystemConfig::paper_sandbox_default()
                    .strategies
                    .runtime_decision_fingerprint(algo),
            ),
            runtime_strategy_cfg_sha256: SystemConfig::paper_sandbox_default()
                .strategies
                .runtime_decision_fingerprint(algo),
            cost_model_version: "vip0_bbo_v1".into(),
            cost_table_origin: arb_types::CostTableOrigin::LiveExecutionHarvest,
            data_fidelity: DataFidelity::RawL2,
            valid_until_ms: now_ms + 60_000,
            min_sample_n: 100,
            min_independent_clusters: 20,
            allowed_regimes: vec!["tight_liquid".into(), "normal_liquid".into()],
            allowed_symbols: vec!["SOL/USDT".into()],
            allowed_venues: vec![ExchangeId::Binance],
            validation_report_id: Some("wfo-t0-test".into()),
            validation_report_sha256: None,
            oos_start_ms: now_ms - 30 * 86_400_000,
            oos_end_ms: now_ms - 86_400_000,
            revoked: false,
            min_notional_usd: dec!(25),
            max_notional_usd: dec!(150),
            horizon_ms: 300_000,
            oos_mean_gross_bps: dec!(22.0),
            oos_lower_gross_bps: dec!(12.5),
            oos_p_win: dec!(0.62),
            sample_n: 250,
            independent_clusters: 40,
            calibration_bins: make_two_bins(),
        })
        .expect("register model");
    node.sync_validation_store(store);

    let lease = make_live_lease(
        algo,
        Some("sha256:approved_model_v1"),
        Some("vip0_bbo_v1"),
        false,
    );
    let leases = vec![lease];

    // 1. 合法校准产物 -> 放行并颁发 EntryTicket
    let ok_opp = make_opp_for_algo(
        algo,
        OpportunityIntentKind::Entry,
        dec!(18.0),
        Some(valid_estimate(now_ms, dec!(4.5))),
        now_ms,
    );
    let ticket = node
        .check_live_entry_admission(&ok_opp, Some(&leases), now_ms)
        .expect("Valid RawL2 calibrated opportunity must pass entry_admission")
        .expect("Live mode must issue an EntryTicket");
    assert_eq!(ticket.model_hash(), "sha256:approved_model_v1");

    // 2. 高 factor_score_bps 但 lower_net_bps <= 0 -> BelowLowerBound
    let neg_lb = make_opp_for_algo(
        algo,
        OpportunityIntentKind::Entry,
        dec!(45.0),
        Some(valid_estimate(now_ms, dec!(-0.2))),
        now_ms,
    );
    assert_eq!(
        node.check_live_entry_admission(&neg_lb, Some(&leases), now_ms),
        Err(DenyReason::BelowLowerBound)
    );

    // 3. valid_until_ms <= now_ms -> StaleModel
    let mut stale_est = valid_estimate(now_ms, dec!(4.5));
    stale_est.valid_until_ms = now_ms;
    let stale_opp = make_opp_for_algo(
        algo,
        OpportunityIntentKind::Entry,
        dec!(18.0),
        Some(stale_est),
        now_ms,
    );
    assert_eq!(
        node.check_live_entry_admission(&stale_opp, Some(&leases), now_ms),
        Err(DenyReason::StaleModel)
    );

    // 4. model_hash 不匹配 -> ModelMismatch
    let mut wrong_hash = valid_estimate(now_ms, dec!(4.5));
    wrong_hash.model_hash = "sha256:unapproved_rogue".into();
    let mismatch_opp = make_opp_for_algo(
        algo,
        OpportunityIntentKind::Entry,
        dec!(18.0),
        Some(wrong_hash),
        now_ms,
    );
    assert_eq!(
        node.check_live_entry_admission(&mismatch_opp, Some(&leases), now_ms),
        Err(DenyReason::ModelMismatch)
    );

    // 5. 成本模型版本过期 -> StaleCost
    let mut expired_cost_store = ValidationStore::new();
    expired_cost_store.register_cost_model_version("vip0_bbo_v1", now_ms - 1);
    expired_cost_store
        .register_model(ApprovedModelRecord {
            model_id: "oos_cal_v1".into(),
            model_hash: "sha256:approved_model_v1".into(),
            algorithm: algo,
            strategy_code_sha256: arb_strategy::strategy_code_fingerprint(algo),
            strategy_params_hash: arb_types::compute_strategy_params_hash(algo, dec!(-100)),
            strategy_config_hash: arb_types::compute_strategy_config_hash(
                algo,
                &["SOL/USDT".to_string()],
                &[ExchangeId::Binance],
                dec!(25),
                dec!(150),
                300_000,
                &SystemConfig::paper_sandbox_default()
                    .strategies
                    .runtime_decision_fingerprint(algo),
            ),
            runtime_strategy_cfg_sha256: SystemConfig::paper_sandbox_default()
                .strategies
                .runtime_decision_fingerprint(algo),
            cost_model_version: "vip0_bbo_v1".into(),
            cost_table_origin: arb_types::CostTableOrigin::LiveExecutionHarvest,
            data_fidelity: DataFidelity::RawL2,
            valid_until_ms: now_ms + 60_000,
            min_sample_n: 100,
            min_independent_clusters: 20,
            allowed_regimes: vec!["tight_liquid".into(), "normal_liquid".into()],
            allowed_symbols: vec!["SOL/USDT".into()],
            allowed_venues: vec![ExchangeId::Binance],
            validation_report_id: Some("wfo-t0-test".into()),
            validation_report_sha256: None,
            oos_start_ms: now_ms - 30 * 86_400_000,
            oos_end_ms: now_ms - 86_400_000,
            revoked: false,
            min_notional_usd: dec!(25),
            max_notional_usd: dec!(150),
            horizon_ms: 300_000,
            oos_mean_gross_bps: dec!(22.0),
            oos_lower_gross_bps: dec!(12.5),
            oos_p_win: dec!(0.62),
            sample_n: 250,
            independent_clusters: 40,
            calibration_bins: make_two_bins(),
        })
        .expect("register expired-cost model");
    node.sync_validation_store(expired_cost_store);
    assert_eq!(
        node.check_live_entry_admission(&ok_opp, Some(&leases), now_ms),
        Err(DenyReason::StaleCost)
    );

    // 6. 盘口陈旧 -> StaleData
    let mut fresh_store = ValidationStore::new();
    fresh_store.register_cost_model_version("vip0_bbo_v1", now_ms + 60_000);
    fresh_store
        .register_model(ApprovedModelRecord {
            model_id: "oos_cal_v1".into(),
            model_hash: "sha256:approved_model_v1".into(),
            algorithm: algo,
            strategy_code_sha256: arb_strategy::strategy_code_fingerprint(algo),
            strategy_params_hash: arb_types::compute_strategy_params_hash(algo, dec!(-100)),
            strategy_config_hash: arb_types::compute_strategy_config_hash(
                algo,
                &["SOL/USDT".to_string()],
                &[ExchangeId::Binance],
                dec!(25),
                dec!(150),
                300_000,
                &SystemConfig::paper_sandbox_default()
                    .strategies
                    .runtime_decision_fingerprint(algo),
            ),
            runtime_strategy_cfg_sha256: SystemConfig::paper_sandbox_default()
                .strategies
                .runtime_decision_fingerprint(algo),
            cost_model_version: "vip0_bbo_v1".into(),
            cost_table_origin: arb_types::CostTableOrigin::LiveExecutionHarvest,
            data_fidelity: DataFidelity::RawL2,
            valid_until_ms: now_ms + 60_000,
            min_sample_n: 100,
            min_independent_clusters: 20,
            allowed_regimes: vec!["tight_liquid".into(), "normal_liquid".into()],
            allowed_symbols: vec!["SOL/USDT".into()],
            allowed_venues: vec![ExchangeId::Binance],
            validation_report_id: Some("wfo-t0-test".into()),
            validation_report_sha256: None,
            oos_start_ms: now_ms - 30 * 86_400_000,
            oos_end_ms: now_ms - 86_400_000,
            revoked: false,
            min_notional_usd: dec!(25),
            max_notional_usd: dec!(150),
            horizon_ms: 300_000,
            oos_mean_gross_bps: dec!(22.0),
            oos_lower_gross_bps: dec!(12.5),
            oos_p_win: dec!(0.62),
            sample_n: 250,
            independent_clusters: 40,
            calibration_bins: make_two_bins(),
        })
        .expect("register fresh model");
    node.sync_validation_store(fresh_store);
    assert_eq!(
        node.check_live_entry_admission(&ok_opp, Some(&leases), now_ms + 30_000),
        Err(DenyReason::StaleData)
    );

    // 7. P0-6: 空 allowed_symbols / allowed_venues / allowed_regimes 严禁退化为全市场放行，必须 Fail-Closed
    let mut empty_wl_store = ValidationStore::new();
    empty_wl_store.register_cost_model_version("vip0_bbo_v1", now_ms + 60_000);
    empty_wl_store
        .register_model(ApprovedModelRecord {
            model_id: "oos_cal_v1".into(),
            model_hash: "sha256:approved_model_v1".into(),
            algorithm: algo,
            strategy_code_sha256: arb_strategy::strategy_code_fingerprint(algo),
            strategy_params_hash: arb_types::compute_strategy_params_hash(algo, dec!(-100)),
            strategy_config_hash: arb_types::compute_strategy_config_hash(
                algo,
                &["SOL/USDT".to_string()],
                &[ExchangeId::Binance],
                dec!(25),
                dec!(150),
                300_000,
                &SystemConfig::paper_sandbox_default()
                    .strategies
                    .runtime_decision_fingerprint(algo),
            ),
            runtime_strategy_cfg_sha256: SystemConfig::paper_sandbox_default()
                .strategies
                .runtime_decision_fingerprint(algo),
            cost_model_version: "vip0_bbo_v1".into(),
            cost_table_origin: arb_types::CostTableOrigin::LiveExecutionHarvest,
            data_fidelity: DataFidelity::RawL2,
            valid_until_ms: now_ms + 60_000,
            min_sample_n: 100,
            min_independent_clusters: 20,
            allowed_regimes: Vec::new(),
            allowed_symbols: Vec::new(),
            allowed_venues: Vec::new(),
            validation_report_id: Some("wfo-t0-test".into()),
            validation_report_sha256: None,
            oos_start_ms: now_ms - 30 * 86_400_000,
            oos_end_ms: now_ms - 86_400_000,
            revoked: false,
            min_notional_usd: dec!(25),
            max_notional_usd: dec!(150),
            horizon_ms: 300_000,
            oos_mean_gross_bps: dec!(22.0),
            oos_lower_gross_bps: dec!(12.5),
            oos_p_win: dec!(0.62),
            sample_n: 250,
            independent_clusters: 40,
            calibration_bins: make_two_bins(),
        })
        .expect("register empty-whitelist model");
    node.sync_validation_store(empty_wl_store);
    assert_eq!(
        node.check_live_entry_admission(&ok_opp, Some(&leases), now_ms),
        Err(DenyReason::TargetMismatch)
    );
}

#[test]
fn t0_reduce_only_exit_always_bypasses_entry_admission_even_when_paused_and_uncalibrated() {
    let now_ms = 1_780_000_000_000i64;
    let node = make_live_node();
    // 空 ValidationStore + pause_new_orders = true + edge_estimate = None + 无盘口
    let lease = make_live_lease(AlgorithmId::DerivativesFundingLifecycle, None, None, true);
    let leases = vec![lease];
    let exit_opp = make_opp_for_algo(
        AlgorithmId::DerivativesFundingLifecycle,
        OpportunityIntentKind::ReduceOnlyExit,
        dec!(-10.0),
        None,
        now_ms,
    );
    assert_eq!(
        node.check_live_entry_admission(&exit_opp, Some(&leases), now_ms),
        Ok(None),
        "ReduceOnlyExit MUST bypass EntryAdmission even when uncalibrated and paused"
    );
}

#[test]
fn p1_g_edge_estimate_rejects_target_notional_horizon_causality_and_post_scale_overflow() {
    let now_ms = 1_780_000_000_000i64;
    let node = make_live_node();
    seed_fresh_books(&node, now_ms);

    let algo = AlgorithmId::QuantMtfTrendTrailing;
    let mut store = ValidationStore::new();
    store.register_cost_model_version("vip0_bbo_v1", now_ms + 60_000);
    store
        .register_model(ApprovedModelRecord {
            model_id: "oos_cal_v1".into(),
            model_hash: "sha256:approved_model_v1".into(),
            algorithm: algo,
            strategy_code_sha256: arb_strategy::strategy_code_fingerprint(algo),
            strategy_params_hash: arb_types::compute_strategy_params_hash(algo, dec!(-100)),
            strategy_config_hash: arb_types::compute_strategy_config_hash(
                algo,
                &["SOL/USDT".to_string()],
                &[ExchangeId::Binance],
                dec!(25),
                dec!(150),
                300_000,
                &SystemConfig::paper_sandbox_default()
                    .strategies
                    .runtime_decision_fingerprint(algo),
            ),
            runtime_strategy_cfg_sha256: SystemConfig::paper_sandbox_default()
                .strategies
                .runtime_decision_fingerprint(algo),
            cost_model_version: "vip0_bbo_v1".into(),
            cost_table_origin: arb_types::CostTableOrigin::LiveExecutionHarvest,
            data_fidelity: DataFidelity::RawL2,
            valid_until_ms: now_ms + 60_000,
            min_sample_n: 100,
            min_independent_clusters: 20,
            allowed_regimes: vec!["tight_liquid".into(), "normal_liquid".into()],
            allowed_symbols: vec!["SOL/USDT".into()],
            allowed_venues: vec![ExchangeId::Binance],
            validation_report_id: Some("wfo-t0-test".into()),
            validation_report_sha256: None,
            oos_start_ms: now_ms - 30 * 86_400_000,
            oos_end_ms: now_ms - 86_400_000,
            revoked: false,
            min_notional_usd: dec!(25),
            max_notional_usd: dec!(150),
            horizon_ms: 300_000,
            oos_mean_gross_bps: dec!(22.0),
            oos_lower_gross_bps: dec!(12.5),
            oos_p_win: dec!(0.62),
            sample_n: 250,
            independent_clusters: 40,
            calibration_bins: make_two_bins(),
        })
        .expect("register model");
    node.sync_validation_store(store);

    let mut lease = make_live_lease(
        algo,
        Some("sha256:approved_model_v1"),
        Some("vip0_bbo_v1"),
        false,
    );
    lease.order_notional_usd = dec!(300); // 高于 EdgeEstimate.max_notional_usd = 150
    lease.allocated_capital_usd = dec!(1000);
    let leases = vec![lease.clone()];

    // 1. opportunity_id 不匹配 -> TargetMismatch
    let mut opp = make_opp_for_algo(
        algo,
        OpportunityIntentKind::Entry,
        dec!(18.0),
        Some(valid_estimate(now_ms, dec!(4.5))),
        now_ms,
    );
    opp.id = Uuid::new_v4();
    assert_eq!(
        node.check_live_entry_admission(&opp, Some(&leases), now_ms),
        Err(DenyReason::TargetMismatch)
    );

    // 2. symbol 不匹配 -> TargetMismatch
    let mut wrong_sym = valid_estimate(now_ms, dec!(4.5));
    wrong_sym.symbol = "BTC/USDT".into();
    let opp_sym = make_opp_for_algo(
        algo,
        OpportunityIntentKind::Entry,
        dec!(18.0),
        Some(wrong_sym),
        now_ms,
    );
    assert_eq!(
        node.check_live_entry_admission(&opp_sym, Some(&leases), now_ms),
        Err(DenyReason::TargetMismatch)
    );

    // 3. venues 不匹配 -> TargetMismatch
    let mut wrong_venue = valid_estimate(now_ms, dec!(4.5));
    wrong_venue.venues = vec![ExchangeId::Hyperliquid];
    let opp_venue = make_opp_for_algo(
        algo,
        OpportunityIntentKind::Entry,
        dec!(18.0),
        Some(wrong_venue),
        now_ms,
    );
    assert_eq!(
        node.check_live_entry_admission(&opp_venue, Some(&leases), now_ms),
        Err(DenyReason::TargetMismatch)
    );

    // 4. 空 feature_snapshot_hash -> TargetMismatch
    let mut empty_hash = valid_estimate(now_ms, dec!(4.5));
    empty_hash.feature_snapshot_hash.clear();
    let opp_hash = make_opp_for_algo(
        algo,
        OpportunityIntentKind::Entry,
        dec!(18.0),
        Some(empty_hash),
        now_ms,
    );
    assert_eq!(
        node.check_live_entry_admission(&opp_hash, Some(&leases), now_ms),
        Err(DenyReason::TargetMismatch)
    );

    // 5. created_at_ms > decision_ts_ms -> StaleData
    let mut non_causal = valid_estimate(now_ms, dec!(4.5));
    non_causal.created_at_ms = non_causal.decision_ts_ms + 1;
    let opp_causal = make_opp_for_algo(
        algo,
        OpportunityIntentKind::Entry,
        dec!(18.0),
        Some(non_causal),
        now_ms,
    );
    assert_eq!(
        node.check_live_entry_admission(&opp_causal, Some(&leases), now_ms),
        Err(DenyReason::StaleData)
    );

    // 6. horizon_ms 超出 ExitPlan.max_hold_ms * 2 -> HorizonMismatch
    let mut bad_horizon_opp = make_opp_for_algo(
        algo,
        OpportunityIntentKind::Entry,
        dec!(18.0),
        Some(valid_estimate(now_ms, dec!(4.5))),
        now_ms,
    );
    let mut short_plan =
        arb_types::ExitPlan::derive_for_opportunity(algo, dec!(18.0), None, dec!(8.0))
            .expect("exit plan");
    short_plan.max_hold_ms = 60_000;
    bad_horizon_opp.exit_plan = Some(short_plan);
    assert_eq!(
        node.check_live_entry_admission(&bad_horizon_opp, Some(&leases), now_ms),
        Err(DenyReason::HorizonMismatch)
    );

    // 7. 原始 notional_usd = 100 落在 [100, 150] 通过初审，但租约缩放到 300 超出 max_notional_usd=150 -> Fail-Closed 拒绝
    let mut scale_opp = make_opp_for_algo(
        algo,
        OpportunityIntentKind::Entry,
        dec!(18.0),
        Some(valid_estimate(now_ms, dec!(4.5))),
        now_ms,
    );
    assert!(node
        .check_live_entry_admission(&scale_opp, Some(&leases), now_ms)
        .is_ok());
    let scaled_res = node.resolve_live_lease_and_scale_checked(&mut scale_opp, Some(&leases));
    assert!(
        scaled_res.is_err(),
        "Post-lease scaling above EdgeEstimate.max_notional_usd MUST Fail-Closed"
    );
    assert!(
        node.admission_rejection_snapshot()
            .iter()
            .any(|s| s.reason == DenyReason::NotionalOutOfCalibration && s.count >= 1)
    );
}

#[tokio::test]
async fn p1_f_paper_executor_non_usdt_fill_without_fx_book_returns_none_instead_of_one() {
    use arb_state::portfolio::AccountPortfolio;
    use arb_state::store::MarketStore;
    use arb_types::{OrderRequest, OrderType};
    use arb_venues::execution::paper::PaperExecutor;
    use arb_venues::execution::ExchangeExecutor;

    let store = MarketStore::new();
    let portfolio = AccountPortfolio::new_live();
    let cfg = ConfigManager::new_in_memory(SystemConfig::paper_sandbox_default());
    let now_ms = 1_780_000_000_000i64;
    // 刻意不注入 USDC/USDT 转换盘口，仅注入 SOL/USDC 盘口
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Hyperliquid,
        symbol: "SOL/USDC".into(),
        instrument: InstrumentType::Perp,
        bids: vec![PriceLevel {
            price: dec!(100.00),
            quantity: dec!(50),
        }],
        asks: vec![PriceLevel {
            price: dec!(100.02),
            quantity: dec!(50),
        }],
        timestamp_ms: now_ms,
        sequence: 1,
        source: FeedSource::Simulated,
    });
    let exec = PaperExecutor::new_with_manager(store, cfg, portfolio);
    let res = exec
        .execute_order(
            0,
            OrderRequest {
                client_order_id: "fx-test-1".into(),
                exchange: ExchangeId::Hyperliquid,
                symbol: "SOL/USDC".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                order_type: OrderType::Market,
                quantity: dec!(1.0),
                limit_price: None,
                decision_expected_price: None,
                is_rollback: false,
                reduce_only: false,
                effective_leverage: Decimal::ONE,
            },
        )
        .await;
    assert!(res.success);
    assert_eq!(
        res.quote_to_usd_fx, None,
        "Missing USDC/USDT FX book MUST return quote_to_usd_fx = None (never silently 1.0)"
    );
}
