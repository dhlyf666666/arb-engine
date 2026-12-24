use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use tower::ServiceExt;

use arb_control_plane::config::{ExecutionMode, SystemConfig};
use arb_control_plane::engine::ArbitrageEngine;
use arb_control_plane::execution::coordinator::ExecutionCoordinator;
use arb_control_plane::execution::live::{
    sign_binance_query, sign_bybit_v5_request, sign_okx_request,
};
use arb_control_plane::execution::paper::PaperExecutor;
use arb_control_plane::execution::portfolio::AccountPortfolio;
use arb_control_plane::market::store::MarketStore;
use arb_control_plane::risk::{RiskEngine, RiskRejectionReason};
use arb_control_plane::strategy::funding::FundingRateStrategy;
use arb_control_plane::strategy::spatial::SpatialArbitrageStrategy;
use arb_control_plane::strategy::triangular::TriangularArbitrageStrategy;
use arb_control_plane::types::{
    sign_cluster_request_v2, ClusterPrincipalRole, ExchangeId, ExecutionStatus, FeedSource,
    FundingRateTick, InstrumentType, OrderBookSnapshot, PriceLevel, StrategyKind,
};
use arb_control_plane::web::build_router;

/// 构造附带集群 v2 零明文角色签名头（绑定请求体 SHA-256 与 CSPRNG Nonce）的内部测试请求。
fn build_v2_cluster_req(
    secret: &str,
    role: ClusterPrincipalRole,
    instance_id: &str,
    method: &str,
    path: &str,
    body_bytes: Vec<u8>,
) -> Request<Body> {
    let signed = sign_cluster_request_v2(
        secret,
        role,
        instance_id,
        Utc::now().timestamp_millis(),
        method,
        path,
        &body_bytes,
    )
    .expect("v2 cluster test signing");
    let mut builder = Request::builder().method(method).uri(path);
    if !body_bytes.is_empty() {
        builder = builder.header("content-type", "application/json");
    }
    for (name, val) in signed.as_header_pairs() {
        builder = builder.header(name, val);
    }
    builder.body(Body::from(body_bytes)).unwrap()
}

fn make_book(
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
    bids: Vec<(Decimal, Decimal)>,
    asks: Vec<(Decimal, Decimal)>,
    ts_ms: i64,
) -> OrderBookSnapshot {
    let (bid_levels, ask_levels) = if bids.len() == 1 && asks.len() == 1 && symbol != "USDC/USDT" {
        let (top_bid, total_bq) = bids[0];
        let (top_ask, total_aq) = asks[0];
        let min_px = dec!(0.000000001);
        let step = ((top_ask - top_bid).abs() / dec!(2)).max(min_px);
        let b_lvl = (total_bq / dec!(5)).normalize();
        let a_lvl = (total_aq / dec!(5)).normalize();
        (
            (0..5i64)
                .map(|i| PriceLevel::new((top_bid - step * Decimal::from(i)).max(min_px), b_lvl))
                .collect(),
            (0..5i64)
                .map(|i| PriceLevel::new(top_ask + step * Decimal::from(i), a_lvl))
                .collect(),
        )
    } else {
        (
            bids.into_iter().map(|(p, q)| PriceLevel::new(p, q)).collect(),
            asks.into_iter().map(|(p, q)| PriceLevel::new(p, q)).collect(),
        )
    };
    OrderBookSnapshot {
        exchange,
        symbol: symbol.to_string(),
        instrument,
        bids: bid_levels,
        asks: ask_levels,
        timestamp_ms: ts_ms,
        sequence: 1,
        source: FeedSource::Simulated,
    }
}

/// 构造显式开启空间/三角/插针 L2 策略族的纸面测试配置（默认配置仅开启 BBO 兼容的资金费 Carry）。
fn paper_l2_engine_config() -> SystemConfig {
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.strategies.spatial.enabled = true;
    cfg.strategies.triangular.enabled = true;
    cfg.strategies.dislocation.enabled = true;
    cfg
}

/// 模拟不同节点重复上报同一盘口，过期快照不得覆盖较新的实时价格或触发更新事件。
#[test]
fn astralx_mirrors_keep_the_newest_exchange_timestamp() {
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();
    let mut current = make_book(
        ExchangeId::Astralx,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(100), dec!(1))],
        vec![(dec!(101), dec!(1))],
        now,
    );
    current.source = FeedSource::LiveWs;
    store.update_book(current.clone());
    let mut late = current.clone();
    late.timestamp_ms -= 60_000;
    late.sequence = 900;
    late.bids[0].price = dec!(90);
    store.update_book(late);
    store.update_book(current.clone());

    let latest = store
        .get_book(current.exchange, &current.symbol, current.instrument)
        .unwrap();
    assert_eq!(latest.timestamp_ms, now);
    assert_eq!(latest.bids[0].price, dec!(100));
    assert_eq!(store.total_updates(), 1);

    current.timestamp_ms += 1;
    store.update_book(current);
    assert_eq!(store.total_updates(), 2);
}

async fn login_bearer(
    app: &axum::Router,
    login_uri: &str,
    username: &str,
    password: &str,
) -> String {
    use arb_control_plane::security::totp::{generate_totp_code_for_step, TOTP_STEP_SECS};
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    static TEST_TOTP_SECRETS: OnceLock<Mutex<HashMap<String, (String, i64)>>> = OnceLock::new();
    let cache = TEST_TOTP_SECRETS.get_or_init(|| Mutex::new(HashMap::new()));

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(login_uri)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "username": username, "password": password }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        res.status(),
        StatusCode::OK,
        "Expected login 200 OK for {} on {}",
        username,
        login_uri
    );
    let bytes = to_bytes(res.into_body(), 32768).await.unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    if body["totp_required"].as_bool() == Some(true) {
        let challenge_token = body["challenge_token"].as_str().expect("challenge_token");
        let now_step = Utc::now().timestamp().div_euclid(TOTP_STEP_SECS);
        let (secret_b32, step_to_use) = {
            let mut guard = cache.lock().unwrap();
            if let Some(fresh_sec) = body["secret_base32"].as_str() {
                guard.insert(username.to_lowercase(), (fresh_sec.to_string(), now_step));
                (fresh_sec.to_string(), now_step)
            } else {
                let entry = guard
                    .get_mut(&username.to_lowercase())
                    .expect("cached TOTP secret for previously bound test user");
                let next_step = if entry.1 >= now_step {
                    now_step + 1
                } else {
                    now_step
                };
                entry.1 = next_step;
                (entry.0.clone(), next_step)
            }
        };
        let otp_code = generate_totp_code_for_step(&secret_b32, step_to_use).expect("totp code");
        let verify_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/auth/totp/verify")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "challenge_token": challenge_token,
                            "totp_code": otp_code
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            verify_res.status(),
            StatusCode::OK,
            "Expected TOTP verify 200 OK for {}",
            username
        );
        let v_bytes = to_bytes(verify_res.into_body(), 32768).await.unwrap();
        let v_body: Value = serde_json::from_slice(&v_bytes).unwrap();
        let tok = v_body["session"]["token"].as_str().expect("session token");
        return format!("Bearer {}", tok);
    }
    let tok = body["session"]["token"].as_str().expect("session token");
    format!("Bearer {}", tok)
}

#[test]
fn test_l2_orderbook_vwap_depth_sweep() {
    let now = Utc::now().timestamp_millis();
    let book = make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95000), dec!(0.5)), (dec!(94900), dec!(1.0))],
        vec![(dec!(95010), dec!(0.2)), (dec!(95050), dec!(0.8))],
        now,
    );

    let buy_fill = book.vwap_buy_base(dec!(0.5)).expect("sufficient ask depth");
    assert_eq!(buy_fill.base_qty, dec!(0.5));
    assert_eq!(buy_fill.quote_qty, dec!(47517));
    assert_eq!(buy_fill.avg_price, dec!(95034));
    assert_eq!(buy_fill.worst_price, dec!(95050));

    assert!(book.vwap_buy_base(dec!(1.5)).is_none());

    let sell_fill = book
        .vwap_sell_base(dec!(1.0))
        .expect("sufficient bid depth");
    assert_eq!(sell_fill.avg_price, dec!(94950));
}

#[test]
fn test_spatial_arbitrage_detection_after_fees() {
    let cfg = paper_l2_engine_config();
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();

    store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(94990), dec!(1.0))],
        vec![(dec!(95000), dec!(1.0))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Okx,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95380), dec!(1.0))],
        vec![(dec!(95400), dec!(1.0))],
        now,
    ));

    let strat = SpatialArbitrageStrategy::new(cfg.strategies.spatial.clone());
    let opps = strat.evaluate(&store, &cfg.exchanges, now);

    assert_eq!(opps.len(), 1);
    let opp = &opps[0];
    assert_eq!(opp.strategy, StrategyKind::Spatial);
    assert!(opp.effective_ranking_bps() > dec!(14.0));
    assert!(opp.edge_estimate.is_none());
    assert_eq!(opp.legs[0].exchange, ExchangeId::Binance);
    assert_eq!(opp.legs[1].exchange, ExchangeId::Okx);
}

#[test]
fn test_funding_rate_cash_and_carry_detection() {
    let cfg = SystemConfig::paper_sandbox_default();
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();

    store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3399), dec!(10))],
        vec![(dec!(3400), dec!(10))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Perp,
        vec![(dec!(3403), dec!(10))],
        vec![(dec!(3404), dec!(10))],
        now,
    ));
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Okx,
        symbol: "ETH/USDT".to_string(),
        funding_rate: dec!(0.0038),
        mark_price: dec!(3403.5),
        index_price: dec!(3400.0),
        next_funding_time_ms: now + 1_200_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });

    let strat = FundingRateStrategy::new(cfg.strategies.funding.clone());
    let opps = strat.evaluate(&store, &cfg.exchanges, now);

    assert_eq!(opps.len(), 1);
    let opp = &opps[0];
    assert_eq!(opp.strategy, StrategyKind::FundingRate);
    assert!(opp.annualized_yield_pct.expect("net APR") > dec!(50.0));
    assert_eq!(opp.legs[0].instrument, InstrumentType::Spot);
    assert_eq!(opp.legs[1].instrument, InstrumentType::Perp);
}

#[test]
fn test_triangular_arbitrage_cycle_detection() {
    let cfg = SystemConfig::paper_sandbox_default();
    let store = MarketStore::new();
    let spec_provider = arb_control_plane::rules::CatalogMarketSpecProvider(
        arb_control_plane::catalog::InstrumentCatalog::new(),
    );
    let now = Utc::now().timestamp_millis();

    store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(99990), dec!(5)), (dec!(99980), dec!(5))],
        vec![(dec!(100000), dec!(5)), (dec!(100010), dec!(5))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Binance,
        "ETH/BTC",
        InstrumentType::Spot,
        vec![(dec!(0.03470), dec!(50)), (dec!(0.03468), dec!(50))],
        vec![(dec!(0.03475), dec!(50)), (dec!(0.03477), dec!(50))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Binance,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3525), dec!(50)), (dec!(3524), dec!(50))],
        vec![(dec!(3527), dec!(50)), (dec!(3528), dec!(50))],
        now,
    ));

    let opps = TriangularArbitrageStrategy::evaluate_with_specs(
        &cfg.strategies.triangular,
        &store,
        &cfg.exchanges,
        Some(&spec_provider),
        now,
    );

    assert!(!opps.is_empty());
    let top = &opps[0];
    assert_eq!(top.strategy, StrategyKind::Triangular);
    assert_eq!(top.legs.len(), 3);
    assert!(top.effective_ranking_bps() > dec!(40.0));
}

#[tokio::test]
async fn test_single_leg_failure_triggers_automatic_rollback_and_neutralizes_delta() {
    let cfg = SystemConfig::paper_sandbox_default();
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();

    store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(94990), dec!(2.0))],
        vec![(dec!(95000), dec!(2.0))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Okx,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95400), dec!(2.0))],
        vec![(dec!(95420), dec!(2.0))],
        now,
    ));

    let portfolio =
        AccountPortfolio::new_paper(&cfg.paper, &[ExchangeId::Binance, ExchangeId::Okx]);
    let initial_binance_btc = portfolio.spot_balance(ExchangeId::Binance, "BTC");
    let initial_okx_btc = portfolio.spot_balance(ExchangeId::Okx, "BTC");

    let risk = RiskEngine::new(cfg.risk.clone(), ExecutionMode::Paper);
    let paper = PaperExecutor::new(store.clone(), cfg.exchanges.clone(), portfolio.clone(), 0.0);

    paper.arm_one_shot_leg_failure(1);

    let coordinator = ExecutionCoordinator::new(
        Arc::new(paper),
        risk.clone(),
        store.clone(),
        cfg.exchanges.clone(),
    );

    let strat = SpatialArbitrageStrategy::new(cfg.strategies.spatial.clone());
    let opp = strat
        .evaluate(&store, &cfg.exchanges, now)
        .into_iter()
        .next()
        .expect("opportunity detected");

    risk.validate_opportunity(&opp, &store, &portfolio, now)
        .expect("passes pre-trade risk check");

    let report = coordinator.execute_opportunity(&opp).await;

    assert_eq!(report.status, ExecutionStatus::RolledBack);
    assert!(report.leg_results[0].success);
    assert!(!report.leg_results[1].success);
    assert_eq!(report.rollback_results.len(), 1);
    assert!(report.rollback_results[0].success);
    assert!(report.rollback_results[0].is_rollback);

    assert!(
        (portfolio.spot_balance(ExchangeId::Binance, "BTC") - initial_binance_btc).abs()
            < dec!(0.00000001),
        "OMS-P0-05: Spot Buy fee-in-base deduction + 8-decimal lot-step rollback leaves < 1 satoshi residual"
    );
    assert_eq!(
        portfolio.spot_balance(ExchangeId::Okx, "BTC"),
        initial_okx_btc
    );
    assert_eq!(risk.status_snapshot().consecutive_failures, 1);
}

#[test]
fn test_risk_engine_blocks_stale_books_and_circuit_breaker() {
    let cfg = SystemConfig::paper_sandbox_default();
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();

    store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(94990), dec!(2.0))],
        vec![(dec!(95000), dec!(2.0))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Okx,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95400), dec!(2.0))],
        vec![(dec!(95420), dec!(2.0))],
        now,
    ));

    let portfolio =
        AccountPortfolio::new_paper(&cfg.paper, &[ExchangeId::Binance, ExchangeId::Okx]);
    let risk = RiskEngine::new(cfg.risk.clone(), ExecutionMode::Paper);
    let strat = SpatialArbitrageStrategy::new(cfg.strategies.spatial.clone());
    // 盘口新鲜时正常产出信号；Simulated 数据源超过 62 分钟未更新后策略层直接拦截，风控层亦同步拒绝过期机会
    let opp = strat.evaluate(&store, &cfg.exchanges, now).remove(0);
    let validate_after_stall_ts = now + 3_750_000;
    assert!(strat
        .evaluate(&store, &cfg.exchanges, validate_after_stall_ts)
        .is_empty());

    let err = risk
        .validate_opportunity(&opp, &store, &portfolio, validate_after_stall_ts)
        .unwrap_err();
    assert!(matches!(err, RiskRejectionReason::StaleMarketData { .. }));

    risk.trip_circuit_breaker("Manual emergency test");
    let err_cb = risk
        .validate_opportunity(&opp, &store, &portfolio, now)
        .unwrap_err();
    assert!(matches!(
        err_cb,
        RiskRejectionReason::CircuitBreakerTripped(_)
    ));
}

#[test]
fn test_exchange_hmac_signatures() {
    let binance_sig = sign_binance_query(
        "NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0j",
        "symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1&recvWindow=5000&timestamp=1499827319559",
    );
    assert_eq!(
        binance_sig,
        "c8db56825ae71d6d79447849e617115f4a920fa2acdcab2b053c4b2838bd6b71"
    );

    let okx_sig = sign_okx_request(
        "test_secret",
        "2026-12-08T00:00:00.000Z",
        "POST",
        "/api/v5/trade/order",
        "{\"instId\":\"BTC-USDT\"}",
    );
    assert!(!okx_sig.is_empty());

    let bybit_sig = sign_bybit_v5_request(
        "test_secret",
        1730000000000,
        "api_key_123",
        5000,
        "{\"category\":\"spot\"}",
    );
    assert_eq!(bybit_sig.len(), 64);
}

#[tokio::test]
async fn test_web_dashboard_and_control_endpoints() {
    let cfg = SystemConfig::paper_sandbox_default();
    let engine = ArbitrageEngine::new(cfg);
    let app = build_router(engine.clone());

    let health_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health_res.status(), StatusCode::OK);

    let index_res = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(index_res.status(), StatusCode::OK);

    // Unauthenticated /api/state & /api/control/circuit-breaker MUST return 401 Unauthorized!
    let unauth_state = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/state")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_state.status(), StatusCode::UNAUTHORIZED);

    let unauth_cb = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/control/circuit-breaker")
                .header("content-type", "application/json")
                .body(Body::from("{\"action\":\"trip\",\"reason\":\"test\"}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_cb.status(), StatusCode::UNAUTHORIZED);

    let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;
    let cb_res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/control/circuit-breaker")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from("{\"action\":\"trip\",\"reason\":\"test\"}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cb_res.status(), StatusCode::OK);
    assert!(engine.risk_engine.is_circuit_breaker_active());
}

#[tokio::test]
async fn test_admin_hot_reload_strategies_risk_and_audit_trail() {
    let cfg = paper_l2_engine_config();
    let engine = ArbitrageEngine::new(cfg.clone());
    let now = Utc::now().timestamp_millis();

    // Seed a ~19 bps net spatial spread on BTC/USDT under VIP0 spot fees
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(94990), dec!(2.0))],
        vec![(dec!(95000), dec!(2.0))],
        now,
    ));
    engine.store.update_book(make_book(
        ExchangeId::Okx,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95380), dec!(2.0))],
        vec![(dec!(95400), dec!(2.0))],
        now,
    ));

    // Before admin mutation: opportunity is detected (15.1 bps >= default 4.5 bps)
    assert_eq!(engine.strategy_engine.scan_all(&engine.store, now).len(), 1);

    let app = build_router(engine.clone());
    let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;

    // 1. Hot-update min_net_spread_bps to 25.0 via Admin API
    let mut updated_strats = cfg.strategies.clone();
    updated_strats.spatial.min_net_spread_bps = dec!(25.0);

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/config/strategies")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(serde_json::to_string(&updated_strats).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(engine.config_mgr.version(), 2);

    // Immediately takes effect without restart: 15.1 bps < 25.0 bps => 0 opportunities!
    assert!(engine
        .strategy_engine
        .scan_all(&engine.store, now)
        .is_empty());

    // 2. Hot-update Risk max_order_notional_usd to $500 (below $1500 target notional)
    let mut updated_risk = cfg.risk.clone();
    updated_risk.max_order_notional_usd = dec!(500);
    let risk_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/config/risk")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(serde_json::to_string(&updated_risk).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(risk_res.status(), StatusCode::OK);
    assert_eq!(engine.config_mgr.version(), 3);

    // 3. Verify Audit Trail logged login + both config mutations
    let audit_res = app
        .oneshot(
            Request::builder()
                .uri("/api/admin/audit-logs")
                .header("authorization", &admin_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(audit_res.status(), StatusCode::OK);
    let body_bytes = to_bytes(audit_res.into_body(), 65536).await.unwrap();
    let audit_json: Value = serde_json::from_slice(&body_bytes).unwrap();
    assert!(audit_json["entries"].as_array().unwrap().len() >= 3);
}

#[tokio::test]
async fn test_admin_live_mode_safety_guard_and_masked_credentials_vault() {
    let cfg = SystemConfig::paper_sandbox_default();
    let engine = ArbitrageEngine::new(cfg.clone());
    let app = build_router(engine.clone());
    let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;

    // Attempt switching to Live mode without API credentials -> must be blocked (400)!
    let bad_live_req = json!({
        "execution_mode": "live",
        "feed_mode": "hybrid_auto",
        "symbols": cfg.symbols,
        "exchanges": cfg.exchanges,
    });
    let res_blocked = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/config/exchanges")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(bad_live_req.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res_blocked.status(), StatusCode::BAD_REQUEST);

    // Configure Binance API Key & Secret in Admin Vault
    let cred_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/credentials")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(
                    json!({
                        "binance_key": "ak_live_123456789",
                        "binance_secret": "sk_live_secret_xyz987"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cred_res.status(), StatusCode::OK);

    // Inspect GET /api/admin/credentials -> verify secret is never leaked and key is masked
    let get_cred_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/admin/credentials")
                .header("authorization", &admin_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let cred_bytes = to_bytes(get_cred_res.into_body(), 16384).await.unwrap();
    let cred_str = String::from_utf8(cred_bytes.to_vec()).unwrap();
    assert!(!cred_str.contains("123456789"));
    assert!(!cred_str.contains("sk_live_secret_xyz987"));
    assert!(cred_str.contains("ak_****789"));

    // Now switching to Live mode succeeds!
    let res_allowed = app
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/config/exchanges")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(bad_live_req.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res_allowed.status(), StatusCode::OK);
    assert_eq!(engine.config_mgr.get().execution_mode, ExecutionMode::Live);
}

#[tokio::test]
async fn test_hedged_position_lifecycle_funding_settlement_and_dual_leg_unwind() {
    let cfg = SystemConfig::paper_sandbox_default();
    let engine = ArbitrageEngine::new(cfg);
    let now = Utc::now().timestamp_millis();

    engine.store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3399), dec!(20))],
        vec![(dec!(3400), dec!(20))],
        now,
    ));
    engine.store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Perp,
        vec![(dec!(3405), dec!(20))],
        vec![(dec!(3406), dec!(20))],
        now,
    ));
    engine.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Okx,
        symbol: "ETH/USDT".to_string(),
        funding_rate: dec!(0.0038), // 38 bps per 8h clears VIP0 Spot+Perp 2x conservative cost gate
        mark_price: dec!(3405.5),
        index_price: dec!(3400.0),
        next_funding_time_ms: now + 1_200_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });

    // 1. Evaluate step opens a tracked Spot-Perp HedgedPosition
    engine.evaluate_step().await;
    assert_eq!(engine.position_mgr.open_count(), 1);
    let open_pos = engine.position_mgr.all_positions().remove(0);
    assert!(engine.portfolio.perp_position(ExchangeId::Okx, "ETH/USDT") < Decimal::ZERO);

    // 2. Advance past discrete 8-hour funding boundary -> accrues positive funding yield exactly once (idempotent, P0 #7)
    let collected = engine.position_mgr.settle_funding_interval_at(
        &engine.store,
        &engine.portfolio,
        now + 1_201_000,
    );
    assert!(collected > Decimal::ZERO);
    let duplicate = engine.position_mgr.settle_funding_interval_at(
        &engine.store,
        &engine.portfolio,
        now + 1_246_000,
    );
    assert_eq!(
        duplicate,
        Decimal::ZERO,
        "45s timer re-invocation within same 8h funding interval must be idempotent ($0)"
    );

    // 3. Unwind hedged position via Admin API (`POST /api/admin/positions/:id/close`)
    let app = build_router(engine.clone());
    let trader_auth = login_bearer(&app, "/api/auth/login", "trader", "trader123").await;
    let close_res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/admin/positions/{}/close", open_pos.id))
                .header("authorization", &trader_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(close_res.status(), StatusCode::OK);
    assert_eq!(engine.position_mgr.open_count(), 0);

    // Perp hedge position returned to flat (delta 0)
    assert_eq!(
        engine.portfolio.perp_position(ExchangeId::Okx, "ETH/USDT"),
        Decimal::ZERO
    );
}

#[tokio::test]
async fn test_inventory_rebalancer_skew_bias_and_sqlite_blotter() {
    use arb_control_plane::positions::InventoryRebalancer;

    let cfg = SystemConfig::paper_sandbox_default();
    let engine = ArbitrageEngine::new(cfg);

    // Create heavy inventory skew: OKX holds 90k USDT / 0.05 BTC; Binance holds 5k USDT / 1.20 BTC
    engine
        .portfolio
        .set_spot_balance(ExchangeId::Okx, "USDT", dec!(90000));
    engine
        .portfolio
        .set_spot_balance(ExchangeId::Okx, "BTC", dec!(0.05));
    engine
        .portfolio
        .set_spot_balance(ExchangeId::Binance, "USDT", dec!(5000));
    engine
        .portfolio
        .set_spot_balance(ExchangeId::Binance, "BTC", dec!(1.20));
    engine
        .portfolio
        .set_spot_balance(ExchangeId::Bybit, "USDT", dec!(5000));
    engine
        .portfolio
        .set_spot_balance(ExchangeId::Bybit, "BTC", dec!(0.05));

    // Rebalancing route (Buy BTC on OKX using surplus USDT -> Sell BTC on Binance using surplus BTC)
    // must receive a NEGATIVE threshold discount (easier to trigger)!
    let discount_bps = InventoryRebalancer::route_skew_threshold_adjustment_bps(
        &engine.portfolio,
        ExchangeId::Okx,
        ExchangeId::Binance,
        "BTC/USDT",
        dec!(2.0),
    );
    assert!(discount_bps < dec!(-1.0));

    // Skew-worsening route (Buy Binance -> Sell OKX) must receive a POSITIVE penalty!
    let penalty_bps = InventoryRebalancer::route_skew_threshold_adjustment_bps(
        &engine.portfolio,
        ExchangeId::Binance,
        ExchangeId::Okx,
        "BTC/USDT",
        dec!(2.0),
    );
    assert!(penalty_bps > dec!(1.0));

    let skew_report = InventoryRebalancer::analyze(
        &engine.portfolio,
        &engine.store,
        &[ExchangeId::Binance, ExchangeId::Okx, ExchangeId::Bybit],
        dec!(75.0),
    );
    assert!(skew_report.has_high_skew);
    assert!(!skew_report.recommendations.is_empty());

    // Verify SQLite execution query endpoint responds cleanly when authenticated
    let app = build_router(engine);
    let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;
    let sq_res = app
        .oneshot(
            Request::builder()
                .uri("/api/admin/executions?strategy=all&status=all&limit=20")
                .header("authorization", &admin_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sq_res.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_aes256_gcm_vault_and_rbac_four_role_risk_ceiling_enforcement() {
    use arb_control_plane::security::SecretCipher;

    let cipher = SecretCipher::from_passphrase("institutional-master-key-2026", true);
    let enc = cipher.encrypt("sk_live_ultra_secret_999").unwrap();
    assert!(enc.starts_with("enc:v2:"));
    assert!(!enc.contains("sk_live_ultra_secret_999"));
    assert_eq!(cipher.decrypt(&enc).unwrap(), "sk_live_ultra_secret_999");

    let cfg = SystemConfig::paper_sandbox_default();
    let engine = ArbitrageEngine::new(cfg.clone());
    let app = build_router(engine.clone());

    // 1. Viewer (`auditor`) MUST be blocked (403 Forbidden) from logging into Admin Console!
    let viewer_login_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/login")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "username": "auditor", "password": "auditor123" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(viewer_login_res.status(), StatusCode::FORBIDDEN);

    // Also verify legacy X-Simulated-Role spoofing header without valid Bearer token is 401!
    let spoof_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/control/pause")
                .header("content-type", "application/json")
                .header("x-simulated-role", "super_admin")
                .body(Body::from("{\"paused\":true}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(spoof_res.status(), StatusCode::UNAUTHORIZED);

    // 2. Real authenticated QuantOperator (`trader`) attempting to raise max_order_notional_usd ($50,000)
    //    above RiskOfficer ceiling ($25,000) -> 403 Forbidden!
    let trader_auth = login_bearer(&app, "/api/auth/login", "trader", "trader123").await;
    let mut excessive_risk = cfg.risk.clone();
    excessive_risk.max_order_notional_usd = dec!(50000);
    let trader_blocked = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/config/risk")
                .header("content-type", "application/json")
                .header("authorization", &trader_auth)
                .body(Body::from(serde_json::to_string(&excessive_risk).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(trader_blocked.status(), StatusCode::FORBIDDEN);

    // 3. Real authenticated RiskOfficer (`risk`) CAN update MasterRiskCeiling to $60,000 (200 OK),
    //    after which QuantOperator's $50,000 operational risk limit is allowed!
    let risk_auth = login_bearer(&app, "/api/auth/login", "risk", "risk123").await;
    let mut ceiling = engine.risk_engine.master_ceiling();
    ceiling.ceiling_max_order_usd = dec!(60000);
    let ro_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/risk/ceiling")
                .header("content-type", "application/json")
                .header("authorization", &risk_auth)
                .body(Body::from(serde_json::to_string(&ceiling).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ro_ok.status(), StatusCode::OK);

    // RiskOfficer attempting to touch API key vault is still rejected with 403 Forbidden!
    let ro_vault_blocked = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/credentials")
                .header("content-type", "application/json")
                .header("authorization", &risk_auth)
                .body(Body::from(
                    json!({ "binance_key": "k", "binance_secret": "s" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ro_vault_blocked.status(), StatusCode::FORBIDDEN);

    let trader_now_ok = app
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/config/risk")
                .header("content-type", "application/json")
                .header("authorization", &trader_auth)
                .body(Body::from(serde_json::to_string(&excessive_risk).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(trader_now_ok.status(), StatusCode::OK);
}

#[test]
fn test_cross_venue_lcm_lot_quantizer_spot_fee_gross_up_and_dust_sweeper() {
    use arb_control_plane::catalog::{common_base_step, InstrumentCatalog};
    use arb_control_plane::oms::OmsAccountingEngine;
    use arb_types::realign_same_symbol_dual_leg_sizing;

    let catalog = InstrumentCatalog::new();
    let bn_spot_btc = catalog
        .get(ExchangeId::Binance, "BTC/USDT", InstrumentType::Spot)
        .unwrap();
    let okx_perp_btc = catalog
        .get(ExchangeId::Okx, "BTC/USDT", InstrumentType::Perp)
        .unwrap();

    // Binance Spot step = 0.00001 BTC; OKX Swap = 1 contract * 0.01 BTC/contract => common step MUST be 0.01 BTC!
    assert_eq!(
        common_base_step(
            bn_spot_btc.effective_base_step(),
            okx_perp_btc.effective_base_step()
        ),
        dec!(0.01)
    );

    // With Spot Buy fee deducted in Base Asset (0.1% = 0.001, no BNB discount), buy leg MUST gross up above 0.02 BTC!
    let target_base = dec!(2500) / dec!(95000);
    let buy_spec = arb_types::StrategyMarketSpec::new(
        bn_spot_btc.price_tick,
        bn_spot_btc.qty_step,
        bn_spot_btc.min_qty,
        bn_spot_btc.min_notional_usd,
        bn_spot_btc.contract_multiplier,
    );
    let sell_spec = arb_types::StrategyMarketSpec::new(
        okx_perp_btc.price_tick,
        okx_perp_btc.qty_step,
        okx_perp_btc.min_qty,
        okx_perp_btc.min_notional_usd,
        okx_perp_btc.contract_multiplier,
    );
    let aligned = realign_same_symbol_dual_leg_sizing(arb_types::DualLegRealignInput {
        buy_qty: target_base,
        sell_qty: target_base,
        buy_instrument: InstrumentType::Spot,
        spot_buy_fee_rate: dec!(0.001),
        buy_price_usd: dec!(95000),
        sell_price_usd: dec!(95100),
        buy_spec,
        sell_spec,
    })
    .expect("valid quantized dual-leg plan");

    assert_eq!(aligned.sell_order_qty, dec!(0.02));
    assert!(aligned.buy_order_qty > aligned.sell_order_qty);
    // Net received after 0.1% base fee >= 0.02 BTC sell leg (zero naked short delta!)
    assert!(aligned.buy_order_qty * dec!(0.999) >= aligned.sell_order_qty);

    // Verify OMS Dust Sweeper converts accumulated dust (>= $5) back into USDT
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();
    store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3400), dec!(5))],
        vec![(dec!(3401), dec!(5))],
        now,
    ));
    let cfg = SystemConfig::paper_sandbox_default();
    let portfolio = AccountPortfolio::new_paper(&cfg.paper, &[ExchangeId::Okx]);
    let before_usdt = portfolio.spot_balance(ExchangeId::Okx, "USDT");

    let oms = OmsAccountingEngine::new();
    oms.record_dust(ExchangeId::Okx, "ETH", dec!(0.0025)); // ~$8.50 >= $5 min_notional
    let (swept, recovered) = oms.sweep_ready_dust(&store, &portfolio);
    assert_eq!(swept, 1);
    assert!(recovered > dec!(8.0));
    assert!(portfolio.spot_balance(ExchangeId::Okx, "USDT") > before_usdt);
}

#[tokio::test]
async fn test_dynamic_subscription_governor_topic_pruning_and_ws_sharding() {
    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    let initial_sub = engine.sub_governor.snapshot();
    // XRP/USDT & DOGE/USDT are disabled by default -> pruned_idle_topics_count > 0!
    assert!(initial_sub.pruned_idle_topics_count > 0);
    assert!(initial_sub.bandwidth_saved_pct > 20);

    let app = build_router(engine.clone());
    let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;

    // Enable XRP/USDT rule with L2Top20 override -> SubscriptionGovernor adds topics dynamically!
    let mut xrp_rule = engine.rule_engine.get_rule("XRP/USDT").unwrap();
    xrp_rule.enabled = true;
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/rules")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(serde_json::to_string(&xrp_rule).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert!(engine.sub_governor.snapshot().active_topics_count > initial_sub.active_topics_count);

    // Lower max_streams_per_ws_shard to 5 -> forces multi-connection WS sharding across exchanges!
    let mut gov_cfg = engine.sub_governor.config();
    gov_cfg.max_streams_per_ws_shard = 5;
    let shard_res = app
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/subscriptions/config")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(serde_json::to_string(&gov_cfg).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(shard_res.status(), StatusCode::OK);
    assert!(engine.sub_governor.snapshot().total_ws_shards >= 4);
}

#[test]
fn test_auto_graph_triangular_cycle_discovery() {
    use arb_control_plane::rules::discover_triangular_cycles;

    let pairs = vec![
        "BTC/USDT".to_string(),
        "ETH/USDT".to_string(),
        "SOL/USDT".to_string(),
        "ETH/BTC".to_string(),
        "SOL/BTC".to_string(),
        "SOL/ETH".to_string(),
    ];
    let cycles = discover_triangular_cycles(&pairs, &["USDT"]);
    assert_eq!(cycles.len(), 3);
    let names: Vec<String> = cycles.into_iter().map(|c| c.name).collect();
    assert!(names.contains(&"USDT-BTC-ETH".to_string()));
    assert!(names.contains(&"USDT-BTC-SOL".to_string()));
    assert!(names.contains(&"USDT-ETH-SOL".to_string()));
}

#[test]
fn test_black_swan_shields_frozen_wallet_trap_depeg_and_venue_isolation() {
    let engine = ArbitrageEngine::new(paper_l2_engine_config());
    let now = Utc::now().timestamp_millis();

    // 1. Seed a 240 bps Suspicious Spread Trap on ETH/USDT (> 150 bps rational cap) -> Blocked!
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3399), dec!(20))],
        vec![(dec!(3400), dec!(20))],
        now,
    ));
    engine.store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3482), dec!(20))],
        vec![(dec!(3485), dec!(20))],
        now,
    ));
    let trap_opp = engine
        .strategy_engine
        .scan_all(&engine.store, now)
        .remove(0);
    let err_trap = engine
        .risk_engine
        .validate_opportunity(&trap_opp, &engine.store, &engine.portfolio, now)
        .unwrap_err();
    assert!(matches!(
        err_trap,
        RiskRejectionReason::SuspiciousSpreadTrap { .. }
    ));

    // 2. Normal ~22 bps net spread under VIP0 fees, but OKX suspends ETH deposits/withdrawals -> Blocked by Frozen-Wallet Shield!
    engine.store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3414), dec!(20))],
        vec![(dec!(3415), dec!(20))],
        now,
    ));
    engine
        .catalog
        .set_wallet_transfer_status(ExchangeId::Okx, "ETH", false, false);
    let normal_opp = engine
        .strategy_engine
        .scan_all(&engine.store, now)
        .remove(0);
    let err_wallet = engine
        .risk_engine
        .validate_opportunity(&normal_opp, &engine.store, &engine.portfolio, now)
        .unwrap_err();
    assert!(matches!(
        err_wallet,
        RiskRejectionReason::SuspiciousSpreadTrap { .. }
    ));
    engine
        .catalog
        .set_wallet_transfer_status(ExchangeId::Okx, "ETH", true, true);

    // 3. Stablecoin Depeg Shield: USDC/USDT drops to 0.9910 (90 bps > 35 bps limit) -> Blocked!
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9909), dec!(50000))],
        vec![(dec!(0.9911), dec!(50000))],
        now,
    ));
    let err_depeg = engine
        .risk_engine
        .validate_opportunity(&normal_opp, &engine.store, &engine.portfolio, now)
        .unwrap_err();
    assert!(matches!(
        err_depeg,
        RiskRejectionReason::StablecoinDepegDetected { .. }
    ));

    // Restore USDC peg, then test Per-Venue Isolation on OKX
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(50000))],
        vec![(dec!(1.0001), dec!(50000))],
        now,
    ));
    engine.risk_engine.set_venue_isolated(ExchangeId::Okx, true);
    let err_iso = engine
        .risk_engine
        .validate_opportunity(&normal_opp, &engine.store, &engine.portfolio, now)
        .unwrap_err();
    assert!(matches!(err_iso, RiskRejectionReason::VenueIsolated(_)));
}

#[test]
fn test_protected_nav_in_flight_transfer_and_macro_base_inventory_beta_hedge() {
    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    let now = Utc::now().timestamp_millis();
    for ex in ExchangeId::ALL {
        engine.store.update_book(make_book(
            ex,
            "BTC/USDT",
            InstrumentType::Spot,
            vec![(dec!(95000), dec!(5))],
            vec![(dec!(95010), dec!(5))],
            now,
        ));
    }

    // Record baseline Protected NAV before withdrawal
    let baseline_dd = engine.evaluate_protected_nav_drawdown_usd();
    assert_eq!(baseline_dd, Decimal::ZERO);

    // Initiate $25,000 USDT transfer from OKX -> Bybit:
    // Solana is closed on Bybit, so router MUST select Arbitrum One ($0.10 fee < TRC20 $1.00)!
    let tx = engine
        .treasury
        .initiate_cross_chain_transfer(
            &engine.portfolio,
            &engine.catalog,
            &engine.store,
            ExchangeId::Okx,
            ExchangeId::Bybit,
            "USDT",
            dec!(25000),
        )
        .expect("optimal chain selected");
    assert_eq!(tx.chain, "Arbitrum One");
    assert_eq!(tx.chain_fee, dec!(0.10));

    // Wallet equity dropped by $25,000, yet Protected NAV drawdown is ONLY $0.10 (the chain fee) — ZERO false drawdown stop!
    let protected_dd = engine.evaluate_protected_nav_drawdown_usd();
    assert_eq!(protected_dd, dec!(0.10));
    assert!(!engine.risk_engine.is_circuit_breaker_active());

    // Settle transfer arrival and sync 100% Macro Base-Inventory Perp Hedge
    engine
        .treasury
        .settle_transfer(tx.transfer_id, &engine.portfolio)
        .unwrap();
    assert_eq!(engine.treasury.in_flight_usd(&engine.store), Decimal::ZERO);

    let macro_snap = engine
        .treasury
        .sync_macro_base_inventory_hedge(&engine.portfolio, &engine.store);
    assert_eq!(macro_snap.overall_coverage_pct, dec!(100.0));
    assert_eq!(macro_snap.net_unhedged_beta_usd, Decimal::ZERO);
}

#[tokio::test]
async fn test_event_driven_backtester_config_version_rollback_and_prometheus_metrics() {
    let cfg = SystemConfig::paper_sandbox_default();
    let orig_spread = cfg.strategies.spatial.min_net_spread_bps;
    let engine = ArbitrageEngine::new(cfg.clone());
    let app = build_router(engine.clone());
    let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;

    // 1. Seed real Parquet feature rows for ETH/USDT (STR-P0-07: zero synthetic sine-wave fabrication!)
    {
        use arb_control_plane::quant::parquet_writer::{
            append_rows_to_daily_parquet, ActiveParquetDayCursor, LabeledFeatureRow,
        };
        let pq_dir = std::path::PathBuf::from(
            engine
                .feature_collector
                .status_snapshot(0, Vec::new())
                .storage_dir,
        );
        std::fs::create_dir_all(&pq_dir).unwrap();
        let mut cur = ActiveParquetDayCursor::default();
        let mut rows = Vec::with_capacity(32);
        for i in 0..32usize {
            rows.push(LabeledFeatureRow {
                timestamp_ms: 1_780_100_000_000 + (i as i64) * 250,
                symbol: "ETH/USDT".to_string(),
                primary_exchange: "binance".to_string(),
                mid_price_usd: 3400.0,
                spread_bps: 1.0,
                funding_rate_bps: 18.0,
                minutes_to_next_funding: 15.0,
                ..Default::default()
            });
        }
        let _ = append_rows_to_daily_parquet(&pq_dir, "2026-12-14", 99, &mut cur, &rows).unwrap();
    }

    // Run Event-Driven Latency Backtest via REST API (single-venue Parquet replay, P0 #5)
    let bt_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/backtest/run")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(
                    json!({
                        "symbol": "ETH/USDT",
                        "archetype": "derivatives_funding_lifecycle",
                        "initial_capital_usd": "50000",
                        "order_notional_usd": "1500",
                        "min_net_spread_bps": "3.0",
                        "network_latency_ms": 14,
                        "fee_bps_per_leg": "3.0",
                        "ticks_count": 1200
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bt_res.status(), StatusCode::OK);
    let bt_bytes = to_bytes(bt_res.into_body(), 65536).await.unwrap();
    let bt_json: Value = serde_json::from_slice(&bt_bytes).unwrap();
    assert!(bt_json["report"]["executed_trades"].as_u64().unwrap() > 0);

    // 2. Mutate strategy spread to 33.0 bps (v2), then 1-Click Rollback to v1 -> becomes v3 with orig_spread!
    let mut s2 = cfg.strategies.clone();
    s2.spatial.min_net_spread_bps = dec!(33.0);
    let _ = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/config/strategies")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(serde_json::to_string(&s2).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        engine
            .config_mgr
            .get()
            .strategies
            .spatial
            .min_net_spread_bps,
        dec!(33.0)
    );

    let rb_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/config/rollback/1")
                .header("authorization", &admin_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rb_res.status(), StatusCode::OK);
    assert_eq!(engine.config_mgr.version(), 3);
    assert_eq!(
        engine
            .config_mgr
            .get()
            .strategies
            .spatial
            .min_net_spread_bps,
        orig_spread
    );

    // 3. Scrape Prometheus OpenMetrics endpoint GET /metrics
    let prom_res = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(prom_res.status(), StatusCode::OK);
    let prom_bytes = to_bytes(prom_res.into_body(), 32768).await.unwrap();
    let prom_text = String::from_utf8(prom_bytes.to_vec()).unwrap();
    assert!(prom_text.contains("arbitrage_protected_nav_usd"));
    assert!(prom_text.contains("arbitrage_active_ws_topics"));
    assert!(prom_text.contains("arbitrage_cluster_worker_shards"));
}

#[tokio::test]
async fn test_sixth_strategy_dislocation_wick_sniper_and_frozen_wallet_exploit_guards() {
    let engine = ArbitrageEngine::new(paper_l2_engine_config());
    let now = Utc::now().timestamp_millis();

    // 1. Seed Dual-Anchor Consensus: Binance & OKX both quote SOL/USDT around $150.00 (< 2 bps divergence)
    //    plus Binance Perp at $150.02 for instant 1x Delta-Lock short hedging.
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(149.99), dec!(200))],
        vec![(dec!(150.01), dec!(200))],
        now,
    ));
    engine.store.update_book(make_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(149.98), dec!(200))],
        vec![(dec!(150.02), dec!(200))],
        now,
    ));
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(150.00), dec!(300))],
        vec![(dec!(150.04), dec!(300))],
        now,
    ));

    // 2. Thin book liquidity vacuum on Bybit: SOL/USDT flashes a -320 bps (-3.2%) downward wick to $145.20!
    //    Notice normal SpatialArbitrageStrategy + RiskEngine block >150 bps spreads, whereas DislocationWickSniper
    //    confirms Dual-Anchor Consensus (Binance+OKX aligned) and fires Spot Buy on Bybit + 1x Perp Short on Binance!
    engine.store.update_book(make_book(
        ExchangeId::Bybit,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(145.10), dec!(80))],
        vec![(dec!(145.20), dec!(80))],
        now,
    ));

    let opps = engine.strategy_engine.scan_all(&engine.store, now);
    let dislocation_opp = opps
        .iter()
        .find(|o| o.strategy == StrategyKind::Dislocation)
        .expect("Dislocation Wick Sniper must detect -320 bps single-venue wick when dual anchors agree")
        .clone();
    assert!(dislocation_opp.effective_ranking_bps() > dec!(280));
    assert_eq!(dislocation_opp.legs[0].exchange, ExchangeId::Bybit);
    assert_eq!(dislocation_opp.legs[0].instrument, InstrumentType::Spot);
    assert_eq!(dislocation_opp.legs[1].exchange, ExchangeId::Binance);
    assert_eq!(dislocation_opp.legs[1].instrument, InstrumentType::Perp);

    // Explicitly promote `inst-wick-dislocation-sniper` from default ShadowPaper to ProductionLive (P1 #11 gate)
    if let Some(mut inst) = engine
        .rule_engine
        .list_instances()
        .into_iter()
        .find(|i| i.instance_id == "inst-wick-dislocation-sniper")
    {
        inst.stage = arb_control_plane::rules::InstanceLifecycleStage::ProductionLive;
        engine.rule_engine.upsert_instance_cas(inst, None).unwrap();
    }
    // Validate & execute end-to-end via ArbitrageEngine
    engine.evaluate_step().await;
    let snap = engine.dashboard_snapshot();
    assert!(snap.stats.trades_filled >= 1);
    assert_eq!(
        snap.recent_executions[0].strategy,
        StrategyKind::Dislocation
    );
    assert_eq!(
        engine.position_mgr.open_count(),
        1,
        "Hedged DislocationWickSniper entry must register into PositionManager lifecycle (P0 #1)"
    );
    assert!(snap.recent_executions[0].notional_usd > Decimal::ZERO);
    assert!(snap.recent_executions[0].calibrated_ev_usd.is_none());

    // 3. Iron Guard A: Suspend SOL deposits/withdrawals on Bybit -> RiskEngine MUST veto Dislocation snipe!
    engine.risk_engine.clear_cooldown();
    engine
        .catalog
        .set_wallet_transfer_status(ExchangeId::Bybit, "SOL", false, false);
    let err_frozen = engine
        .risk_engine
        .validate_opportunity(&dislocation_opp, &engine.store, &engine.portfolio, now)
        .unwrap_err();
    assert!(matches!(
        err_frozen,
        RiskRejectionReason::SuspiciousSpreadTrap { .. }
    ));
    engine
        .catalog
        .set_wallet_transfer_status(ExchangeId::Bybit, "SOL", true, true);

    // 4. Iron Guard B: Catastrophic -2000 bps (-20%) exploit drop exceeds max_dislocation_bps (1200 bps) -> Blocked!
    let mut exploit_opp = dislocation_opp.clone();
    exploit_opp.raw_spread_bps = dec!(2000);
    let err_exploit = engine
        .risk_engine
        .validate_opportunity(&exploit_opp, &engine.store, &engine.portfolio, now)
        .unwrap_err();
    assert!(matches!(
        err_exploit,
        RiskRejectionReason::SuspiciousSpreadTrap { .. }
    ));

    // 5. Iron Guard C: Disorderly market-wide sell-off where OKX drops to $148.00 (-133 bps) while Binance is $150.00
    //    and Bybit is $145.20 -> NO two exchanges agree within <= 25 bps, so Dual-Anchor Consensus refuses to snipe!
    engine.store.update_book(make_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(147.95), dec!(200))],
        vec![(dec!(148.05), dec!(200))],
        now,
    ));
    let opps_diverged = engine.strategy_engine.scan_all(&engine.store, now);
    assert!(
        !opps_diverged
            .iter()
            .any(|o| o.strategy == StrategyKind::Dislocation),
        "Dual-Anchor Consensus must refuse to snipe when no two reference anchors agree within <= 25 bps"
    );
}

#[tokio::test]
async fn test_v2_partitioned_shards_inverted_index_conflation_and_500_pair_benchmark() {
    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());

    // 1. Test Latest-Tick Conflation Mailbox: pushing 200 duplicate ticks for BTC/USDT before worker drains
    //    must coalesce 199 stale intermediate ticks and drain exactly 1 dirty symbol in O(1)!
    let mailbox = arb_runtime::ConflatingShardMailbox::new(0, 128);
    for _ in 0..200 {
        mailbox.push_dirty_symbol("BTC/USDT");
    }
    for _ in 0..50 {
        mailbox.push_dirty_symbol("ETH/USDT");
    }
    let drained = mailbox.try_drain_batch(32);
    assert_eq!(drained.len(), 2);
    let mb_snap = mailbox.snapshot(&engine.cluster.symbol_index);
    assert_eq!(mb_snap.conflated_ticks_total, 248);

    // 2. Test REST API hot shard resize (4 -> 8 shards) and 500-Pair x 60-Strategy x 25,000-Tick Stress Benchmark
    let app = build_router(engine.clone());
    let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;
    let resize_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/cluster/shards")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(json!({ "worker_shards": 8 }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resize_res.status(), StatusCode::OK);
    assert_eq!(engine.cluster.shard_count(), 8);

    let bench_res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/cluster/benchmark")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(
                    json!({
                        "num_pairs": 500,
                        "num_strategies": 60,
                        "num_shards": 8,
                        "burst_ticks": 25000
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bench_res.status(), StatusCode::OK);
    let bench_bytes = to_bytes(bench_res.into_body(), 65536).await.unwrap();
    let bench_json: Value = serde_json::from_slice(&bench_bytes).unwrap();
    assert_eq!(bench_json["ok"], true);
    let pruned_pct: f64 = bench_json["report"]["inverted_index_pruned_pct"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        pruned_pct > 99.0,
        "O(1) Inverted Symbol Index must prune >99% of naive O(500*60) monolith scans, got {}%",
        pruned_pct
    );
    assert!(
        bench_json["report"]["conflated_stale_ticks"]
            .as_u64()
            .unwrap()
            > 1000
    );
}

#[tokio::test]
async fn test_strategy_sandbox_catch_unwind_panic_isolation_and_recovery() {
    let engine = ArbitrageEngine::new(paper_l2_engine_config());
    let app = build_router(engine.clone());
    let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;

    // 1. Trigger a REAL Rust panic! inside `core-triangular` sandbox via Fault Drill API
    let drill_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/cluster/fault-drill")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(
                    json!({ "strategy_id": "core-triangular" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(drill_res.status(), StatusCode::OK);

    // Verify `core-triangular` was caught by std::panic::catch_unwind and placed in QuarantinedPanic,
    // while `core-spatial`, `core-funding`, and `core-dislocation-sniper` remain Healthy!
    let cl_snap = engine.cluster.snapshot();
    let tri_sb = cl_snap
        .sandboxes
        .iter()
        .find(|s| s.strategy_id == "core-triangular")
        .expect("core-triangular sandbox registered");
    assert_eq!(
        tri_sb.status,
        arb_control_plane::types::SandboxStatus::QuarantinedPanic
    );
    assert_eq!(tri_sb.panics_caught_total, 1);

    let spatial_sb = cl_snap
        .sandboxes
        .iter()
        .find(|s| s.strategy_id == "core-spatial")
        .expect("core-spatial sandbox registered");
    assert_eq!(
        spatial_sb.status,
        arb_control_plane::types::SandboxStatus::Healthy
    );

    // 2. Reset quarantined sandbox back to Healthy via REST API
    let reset_res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/cluster/sandbox/core-triangular/reset")
                .header("authorization", &admin_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reset_res.status(), StatusCode::OK);

    let cl_after = engine.cluster.snapshot();
    let tri_restored = cl_after
        .sandboxes
        .iter()
        .find(|s| s.strategy_id == "core-triangular")
        .unwrap();
    assert_eq!(
        tri_restored.status,
        arb_control_plane::types::SandboxStatus::Healthy
    );
}

#[tokio::test]
async fn test_v4_control_plane_sanitized_desk_rpc_and_runtime_config_sync() {
    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    let token = engine.fleet.cluster_secret().to_string();
    let app = build_router(engine.clone());

    // 1. Internal sanitized Desk snapshot MUST reject missing/wrong X-Cluster-Node-Token with 401
    let unauth_snap = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/cluster/internal/desk-snapshot")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_snap.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        unauth_snap
            .headers()
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );

    // 2. Viewer (`auditor / auditor123`) verifies cleanly over `/api/v1/cluster/internal/auth-verify`
    let verify_body = serde_json::to_vec(&json!({
        "username": "auditor",
        "password": "auditor123"
    }))
    .unwrap();
    let verify_res = app
        .clone()
        .oneshot(build_v2_cluster_req(
            &token,
            ClusterPrincipalRole::Desk,
            "arb-desk-api",
            "POST",
            "/api/v1/cluster/internal/auth-verify",
            verify_body,
        ))
        .await
        .unwrap();
    assert_eq!(verify_res.status(), StatusCode::OK);

    // 3. Authenticated Desk snapshot strips `accounts` vault entries and internal `rules`
    let snap_res = app
        .clone()
        .oneshot(build_v2_cluster_req(
            &token,
            ClusterPrincipalRole::Desk,
            "arb-desk-api",
            "GET",
            "/api/v1/cluster/internal/desk-snapshot",
            Vec::new(),
        ))
        .await
        .unwrap();
    assert_eq!(snap_res.status(), StatusCode::OK);
    let state_bytes = to_bytes(snap_res.into_body(), 262144).await.unwrap();
    let state_json: Value = serde_json::from_slice(&state_bytes).unwrap();
    assert!(
        state_json.get("accounts").is_none(),
        "Sanitized Desk-API snapshot must strip exchange account vault entries"
    );
    assert!(
        state_json.get("rules").is_none(),
        "Sanitized Desk-API snapshot must strip internal admin routing rules"
    );

    // 4. Registering an arb-worker pushes full `runtime_config` (execution_mode, strategy thresholds, isolated venues)
    engine
        .risk_engine
        .set_venue_isolated(ExchangeId::Bybit, true);
    let reg_body = serde_json::to_vec(&json!({
        "node_id": "worker-tokyo-test",
        "hostname": "tokyo-hft-01",
        "region": "ap-northeast-1",
        "zone": "apne1-az4",
        "listen_addr": "127.0.0.1:9091",
        "worker_shards": 4,
        "venue_latencies": [{"exchange": "binance", "rtt_ms": 2}],
        "tags": ["spot", "perp"],
        "binary_version": "4.0.0"
    }))
    .unwrap();
    let reg_res = app
        .oneshot(build_v2_cluster_req(
            &token,
            ClusterPrincipalRole::Worker,
            "worker-tokyo-test",
            "POST",
            "/api/v1/cluster/internal/register",
            reg_body,
        ))
        .await
        .unwrap();
    assert_eq!(reg_res.status(), StatusCode::OK);
    let reg_bytes = to_bytes(reg_res.into_body(), 65536).await.unwrap();
    let reg_json: Value = serde_json::from_slice(&reg_bytes).unwrap();
    assert_eq!(reg_json["runtime_config"]["execution_mode"], "paper");
    assert_eq!(
        reg_json["runtime_config"]["isolated_venues"],
        json!(["bybit"])
    );
    // Once a worker is online and cluster is not paused, dashboard_snapshot reports engine_paused = false!
    assert!(!engine.dashboard_snapshot().stats.engine_paused);
}

#[tokio::test]
async fn test_v3_distributed_worker_fleet_affinity_pinning_drain_failover_and_split_brain_fencing()
{
    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    let token = engine.fleet.cluster_secret().to_string();
    let app = build_router(engine.clone());
    let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;

    // 1. Unauthenticated internal worker registration MUST be rejected with 401 Unauthorized
    let unauth_reg = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/cluster/internal/register")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "node_id": "rogue-worker",
                        "hostname": "rogue",
                        "region": "unknown",
                        "zone": "az1",
                        "listen_addr": "127.0.0.1:9999",
                        "worker_shards": 4,
                        "venue_latencies": [],
                        "tags": [],
                        "binary_version": "4.0.0"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_reg.status(), StatusCode::UNAUTHORIZED);

    // 2. Register 3 multi-region workers (Tokyo -> Binance 2ms, HK -> OKX 2ms, SG -> Bybit 2ms)
    let workers = vec![
        (
            "worker-tokyo-01",
            "ap-northeast-1",
            "127.0.0.1:9091",
            2u64,
            19u64,
            24u64,
        ),
        (
            "worker-hk-02",
            "ap-east-1",
            "127.0.0.1:9092",
            18u64,
            2u64,
            14u64,
        ),
        (
            "worker-sg-03",
            "ap-southeast-1",
            "127.0.0.1:9093",
            22u64,
            15u64,
            2u64,
        ),
    ];

    let mut tokyo_initial_epoch = 0u64;
    for (nid, region, addr, bn_rtt, okx_rtt, byb_rtt) in workers {
        let worker_body = serde_json::to_vec(&json!({
            "node_id": nid,
            "hostname": nid,
            "region": region,
            "zone": "az1",
            "listen_addr": addr,
            "worker_shards": 4,
            "venue_latencies": [
                { "exchange": "binance", "rtt_ms": bn_rtt },
                { "exchange": "okx", "rtt_ms": okx_rtt },
                { "exchange": "bybit", "rtt_ms": byb_rtt }
            ],
            "tags": [region],
            "binary_version": "4.0.0"
        }))
        .unwrap();
        let res = app
            .clone()
            .oneshot(build_v2_cluster_req(
                &token,
                ClusterPrincipalRole::Worker,
                nid,
                "POST",
                "/api/v1/cluster/internal/register",
                worker_body,
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = to_bytes(res.into_body(), 65536).await.unwrap();
        let sync: arb_control_plane::types::WorkerCommandSyncResponse =
            serde_json::from_slice(&bytes).unwrap();
        if nid == "worker-tokyo-01" {
            tokyo_initial_epoch = sync.node_lease_epoch;
        }
    }

    // 3. Verify LatencyAffinity auto-scheduling & dynamic Risk Quota Slicing across all 3 online nodes
    let snap = engine.fleet.snapshot(&engine);
    assert_eq!(snap.online_workers_count, 3);

    // Sum of per-node sliced exposure quotas across 3 workers equals global exposure limit ($25,000)
    let total_sliced_exposure: rust_decimal::Decimal = snap
        .nodes
        .iter()
        .map(|n| n.risk_quota.allocated_exposure_quota_usd)
        .sum();
    assert!(total_sliced_exposure <= snap.cluster_exposure_limit_usd + dec!(1));

    let tri_lease = snap
        .assignments
        .iter()
        .find(|a| a.instance_id == "inst-bn-graph-tri")
        .expect("inst-bn-graph-tri lease");
    assert_eq!(
        tri_lease.assigned_node_id.as_deref(),
        Some("worker-tokyo-01"),
        "Binance triangular strategy must auto-place onto Tokyo node (2ms Binance RTT)"
    );

    let funding_lease = snap
        .assignments
        .iter()
        .find(|a| a.instance_id == "inst-uta-funding-carry")
        .expect("inst-uta-funding-carry lease");
    assert_eq!(
        funding_lease.assigned_node_id.as_deref(),
        Some("worker-hk-02"),
        "OKX UTA funding strategy must auto-place onto HK node (2ms OKX RTT)"
    );

    let sniper_lease = snap
        .assignments
        .iter()
        .find(|a| a.instance_id == "inst-wick-dislocation-sniper")
        .expect("inst-wick-dislocation-sniper lease");
    assert_eq!(
        sniper_lease.assigned_node_id.as_deref(),
        Some("worker-sg-03"),
        "Bybit dislocation wick sniper must auto-place onto SG node (2ms Bybit RTT)"
    );

    // 4. Operator ManualPin live migration: pin `inst-bn-graph-tri` from Tokyo -> HK
    let old_tri_epoch = tri_lease.lease_epoch;
    let pin_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/fleet/assign")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(
                    json!({
                        "instance_id": "inst-bn-graph-tri",
                        "placement_policy": "manual_pin",
                        "target_node_id": "worker-hk-02"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pin_res.status(), StatusCode::OK);
    let pin_bytes = to_bytes(pin_res.into_body(), 65536).await.unwrap();
    let pin_json: Value = serde_json::from_slice(&pin_bytes).unwrap();
    assert_eq!(
        pin_json["lease"]["assigned_node_id"].as_str(),
        Some("worker-hk-02")
    );
    assert!(pin_json["lease"]["lease_epoch"].as_u64().unwrap() > old_tri_epoch);

    // 5. Graceful Maintenance Drain on `worker-sg-03` -> evacuates strategies to remaining online workers
    let drain_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/fleet/nodes/worker-sg-03/drain")
                .header("content-type", "application/json")
                .header("authorization", &admin_auth)
                .body(Body::from(json!({ "drain": true }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(drain_res.status(), StatusCode::OK);
    let after_drain = engine.fleet.snapshot(&engine);
    let sniper_after_drain = after_drain
        .assignments
        .iter()
        .find(|a| a.instance_id == "inst-wick-dislocation-sniper")
        .unwrap();
    assert_ne!(
        sniper_after_drain.assigned_node_id.as_deref(),
        Some("worker-sg-03"),
        "Drained node must evacuate all active strategy leases"
    );

    // 6. Crash Failover Drill on `worker-tokyo-01` + Split-Brain Stale Lease Fencing (HTTP 409 Conflict)
    let drill_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/fleet/nodes/worker-tokyo-01/failover-drill")
                .header("authorization", &admin_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(drill_res.status(), StatusCode::OK);

    // Every enabled strategy must now run on the sole surviving online node `worker-hk-02`
    let after_crash = engine.fleet.snapshot(&engine);
    assert_eq!(after_crash.online_workers_count, 1);
    for lease in &after_crash.assignments {
        if lease.enabled {
            assert_eq!(
                lease.assigned_node_id.as_deref(),
                Some("worker-hk-02"),
                "All enabled strategies must fail over to surviving worker-hk-02"
            );
        }
    }

    // Partitioned zombie `worker-tokyo-01` attempts to report telemetry with stale `tokyo_initial_epoch`
    // -> MUST be fenced with HTTP 409 Conflict (`stale_lease_fenced: true`)!
    let zombie_body = serde_json::to_vec(&json!({
        "node_id": "worker-tokyo-01",
        "node_lease_epoch": tokyo_initial_epoch,
        "opportunities": [],
        "executions": [],
        "realized_pnl_usd": "0",
        "current_exposure_usd": "0",
        "processed_ticks_total": 100,
        "active_ws_streams": 0
    }))
    .unwrap();
    let zombie_push = app
        .oneshot(build_v2_cluster_req(
            &token,
            ClusterPrincipalRole::Worker,
            "worker-tokyo-01",
            "POST",
            "/api/v1/cluster/internal/telemetry",
            zombie_body,
        ))
        .await
        .unwrap();
    assert_eq!(zombie_push.status(), StatusCode::CONFLICT);
    let zombie_bytes = to_bytes(zombie_push.into_body(), 16384).await.unwrap();
    let zombie_ack: arb_control_plane::types::WorkerTelemetryAckResponse =
        serde_json::from_slice(&zombie_bytes).unwrap();
    assert!(zombie_ack.stale_lease_fenced);
    assert!(zombie_ack.expected_lease_epoch > tokyo_initial_epoch);
}

#[tokio::test]
async fn test_v4_pbkdf2_user_provisioning_password_reset_lockout_and_sqlite_persistence() {
    use arb_control_plane::persistence::ConfigManager;

    let tmp_dir =
        std::env::temp_dir().join(format!("arbitrageos_v4_rbac_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_dir).unwrap();

    // 1. Boot persistent engine #1 and provision a new QuantOperator `alice_hk` via SuperAdmin API
    {
        let cfg_mgr = ConfigManager::new(SystemConfig::paper_sandbox_default(), None);
        let engine = ArbitrageEngine::new_with_persistence(cfg_mgr, Some(&tmp_dir));
        let app = build_router(engine.clone());
        let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;

        let create_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/admin/users")
                    .header("content-type", "application/json")
                    .header("authorization", &admin_auth)
                    .body(Body::from(
                        json!({
                            "username": "alice_hk",
                            "display_name": "Alice HK Quant",
                            "role": "quant_operator",
                            "password": "AliceStrongPwd#2026",
                            "enabled": true
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(create_res.status(), StatusCode::OK);

        // Alice logs in and fetches `/api/state` -> 200 OK
        let alice_auth =
            login_bearer(&app, "/api/auth/login", "alice_hk", "AliceStrongPwd#2026").await;
        let alice_state = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/state")
                    .header("authorization", &alice_auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(alice_state.status(), StatusCode::OK);

        // SuperAdmin disables `alice_hk` -> Alice's active session is IMMEDIATELY revoked (401)!
        let disable_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/admin/users")
                    .header("content-type", "application/json")
                    .header("authorization", &admin_auth)
                    .body(Body::from(
                        json!({
                            "username": "alice_hk",
                            "display_name": "Alice HK Quant",
                            "role": "quant_operator",
                            "password": null,
                            "enabled": false
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(disable_res.status(), StatusCode::OK);

        let revoked_state = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/state")
                    .header("authorization", &alice_auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(revoked_state.status(), StatusCode::UNAUTHORIZED);

        // Re-enable Alice and reset her password via `/api/admin/users/alice_hk/reset-password`
        let _ = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/admin/users")
                    .header("content-type", "application/json")
                    .header("authorization", &admin_auth)
                    .body(Body::from(
                        json!({
                            "username": "alice_hk",
                            "display_name": "Alice HK Quant",
                            "role": "quant_operator",
                            "password": null,
                            "enabled": true
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();

        let rst_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/admin/users/alice_hk/reset-password")
                    .header("content-type", "application/json")
                    .header("authorization", &admin_auth)
                    .body(Body::from(
                        json!({ "new_password": "ResetPwd#998877" }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rst_res.status(), StatusCode::OK);

        // Brute-force lockout test on `risk`: 5 wrong passwords -> 429 Too Many Requests
        for _ in 0..5 {
            let _ = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/auth/login")
                        .header("content-type", "application/json")
                        .body(Body::from(
                            json!({ "username": "risk", "password": "wrong_password" }).to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
        }
        let locked_res = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/auth/login")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "username": "risk", "password": "risk123" }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(locked_res.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    // 2. Restart a brand-new ArbitrageEngine pointing to the same SQLite directory:
    //    `alice_hk` and her reset PBKDF2 password hash MUST survive restart!
    {
        let cfg_mgr2 = ConfigManager::new(SystemConfig::paper_sandbox_default(), None);
        let engine2 = ArbitrageEngine::new_with_persistence(cfg_mgr2, Some(&tmp_dir));
        let app2 = build_router(engine2);
        let alice_after_restart =
            login_bearer(&app2, "/api/auth/login", "alice_hk", "ResetPwd#998877").await;
        assert!(alice_after_restart.starts_with("Bearer sess-"));
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn test_astralx_v10_hmac_signature_ws_parsing_and_arbitrage_routing() {
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicU64;

    use arb_control_plane::catalog::common_base_step;
    use arb_control_plane::execution::live::{
        sign_astralx_query, sign_astralx_user_ws_handshake,
    };
    use arb_control_plane::market::astralx::{parse_astralx_ws_frame, ParsedAstralxWsFrame};
    use arb_control_plane::strategy::dislocation::DislocationWickSniperStrategy;
    use arb_control_plane::types::{normalize_exchange_symbol, to_exchange_symbol, FeedSource};

    // 1. Verify AstralX symbol mapping (`BTCUSDT` Spot vs `BTCUSDT_PERP` Perp) & normalization
    assert_eq!(
        to_exchange_symbol(ExchangeId::Astralx, "BTC/USDT", InstrumentType::Spot),
        "BTCUSDT"
    );
    assert_eq!(
        to_exchange_symbol(ExchangeId::Astralx, "BTC/USDT", InstrumentType::Perp),
        "BTCUSDT_PERP"
    );
    let known = vec!["BTC/USDT".to_string(), "SOL/USDT".to_string()];
    assert_eq!(
        normalize_exchange_symbol("BTCUSDT_PERP", &known),
        Some("BTC/USDT".to_string())
    );

    // 2. Verify AstralX V10 alphabetical query HMAC-SHA256 signing & official User WS handshake vector
    let mut params = BTreeMap::new();
    params.insert("stockCode".to_string(), "AAPL".to_string());
    params.insert("pageSize".to_string(), "20".to_string());
    params.insert("timestamp".to_string(), "1752974767759".to_string());
    params.insert("emptyIgnored".to_string(), "   ".to_string());
    params.insert("signature".to_string(), "must_be_excluded".to_string());
    let (sorted_query, sig_hex) = sign_astralx_query(&params, "astralx_test_secret_v10");
    assert_eq!(
        sorted_query,
        "pageSize=20&stockCode=AAPL&timestamp=1752974767759"
    );
    assert_eq!(sig_hex.len(), 64);
    assert!(sig_hex
        .chars()
        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));

    let ws_sig = sign_astralx_user_ws_handshake(
        "secret",
        123,
        "nonce-1",
        "key-1",
        "/spot/openapi/ws/user/v1",
    );
    assert_eq!(ws_sig.len(), 64);
    assert!(ws_sig
        .chars()
        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));

    // 3. Verify AstralX V10 exact `depth_full` and `feeRate` WS payloads from OpenApi接口文档-V10.md
    let seq = AtomicU64::new(1);
    let depth_json = r#"{"code":0,"data":{"a":[["63993.7","2115.95000"],["63993.8","0.02000"]],"b":[["63993.6","412.92000"],["63993.5","0.01000"]],"s":"BTCUSDT_PERP","t":1781778985472},"event":"sub","f":false,"id":"depth_full","msg":"Success","params":{"binary":false,"scale":1},"sendTime":1781778985472,"symbol":"BTCUSDT_PERP","topic":"depth_full"}"#;
    match parse_astralx_ws_frame(depth_json, &known, InstrumentType::Perp, &seq) {
        Some(ParsedAstralxWsFrame::OrderBook(book)) => {
            assert_eq!(book.exchange, ExchangeId::Astralx);
            assert_eq!(book.symbol, "BTC/USDT");
            assert_eq!(book.instrument, InstrumentType::Perp);
            assert_eq!(book.best_bid().unwrap().price, dec!(63993.6));
            assert_eq!(book.best_ask().unwrap().price, dec!(63993.7));
            assert_eq!(book.source, FeedSource::LiveWs);
        }
        other => panic!("Expected ParsedAstralxWsFrame::OrderBook, got {:?}", other),
    }

    let fee_json = r#"{"code":0,"data":{"curServerTime":"1784185293421","fundingRate":0.000037898966030400,"lastSettleTime":1781020800000,"nextSettleTime":1784188800000,"settleRate":0.000037898966030400,"tokenId":"BTCUSDT_PERP"},"event":"sub","f":false,"id":"fundRate_BTCUSDT_PERP","msg":"Success","params":{"binary":false},"sendTime":1784185293421,"symbol":"BTCUSDT_PERP","topic":"feeRate"}"#;
    match parse_astralx_ws_frame(fee_json, &known, InstrumentType::Perp, &seq) {
        Some(ParsedAstralxWsFrame::Funding {
            symbol,
            funding_rate,
            next_funding_time_ms,
            ..
        }) => {
            assert_eq!(symbol, "BTC/USDT");
            assert!(funding_rate > dec!(0.000037) && funding_rate < dec!(0.000038));
            assert_eq!(next_funding_time_ms, 1784188800000);
        }
        other => panic!("Expected ParsedAstralxWsFrame::Funding, got {:?}", other),
    }

    // 4. Verify AstralX default account, Perp contractMultiplier (0.001 BTC), and 4-venue Dislocation Wick Sniper
    let cfg = paper_l2_engine_config();
    let engine = ArbitrageEngine::new(cfg.clone());
    assert!(engine.account_registry.get("astralx-main").is_some());

    let ast_perp_spec = engine
        .catalog
        .get(ExchangeId::Astralx, "BTC/USDT", InstrumentType::Perp)
        .expect("AstralX BTC/USDT Perp spec");
    assert_eq!(ast_perp_spec.contract_multiplier, dec!(0.001));
    let bn_spot_spec = engine
        .catalog
        .get(ExchangeId::Binance, "BTC/USDT", InstrumentType::Spot)
        .unwrap();
    assert_eq!(
        common_base_step(
            bn_spot_spec.effective_base_step(),
            ast_perp_spec.effective_base_step()
        ),
        dec!(0.001)
    );
    let raw_qty = dec!(1500) / dec!(95000);
    let buy_spec = arb_types::StrategyMarketSpec::new(
        bn_spot_spec.price_tick,
        bn_spot_spec.qty_step,
        bn_spot_spec.min_qty,
        bn_spot_spec.min_notional_usd,
        bn_spot_spec.contract_multiplier,
    );
    let sell_spec = arb_types::StrategyMarketSpec::new(
        ast_perp_spec.price_tick,
        ast_perp_spec.qty_step,
        ast_perp_spec.min_qty,
        ast_perp_spec.min_notional_usd,
        ast_perp_spec.contract_multiplier,
    );
    let aligned = arb_types::realign_same_symbol_dual_leg_sizing(arb_types::DualLegRealignInput {
        buy_qty: raw_qty,
        sell_qty: raw_qty,
        buy_instrument: InstrumentType::Spot,
        spot_buy_fee_rate: Decimal::ZERO,
        buy_price_usd: dec!(95000),
        sell_price_usd: dec!(95120),
        buy_spec,
        sell_spec,
    })
    .expect("quantized dual leg plan");
    assert_eq!(aligned.sell_order_qty, dec!(0.015));

    // Seed Binance & OKX anchors at $200 SOL/USDT, Bybit at $200.05, and AstralX flash wick at $193.20 (-340 bps)
    let now_ms = 1_760_000_000_000i64;
    for (ex, bid, ask) in [
        (ExchangeId::Binance, dec!(199.98), dec!(200.02)),
        (ExchangeId::Okx, dec!(199.96), dec!(200.04)),
        (ExchangeId::Bybit, dec!(200.01), dec!(200.07)),
        (ExchangeId::Astralx, dec!(193.10), dec!(193.20)),
    ] {
        engine.store.update_book(make_book(
            ex,
            "SOL/USDT",
            InstrumentType::Spot,
            vec![(bid, dec!(50))],
            vec![(ask, dec!(50))],
            now_ms,
        ));
    }
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(200.05), dec!(50))],
        vec![(dec!(200.10), dec!(50))],
        now_ms,
    ));

    let opps = DislocationWickSniperStrategy::evaluate_for_symbols(
        &cfg.strategies.dislocation,
        &["SOL/USDT".to_string()],
        &engine.store,
        &cfg.exchanges,
        None,
        now_ms,
    );
    assert!(
        opps.iter()
            .any(|o| o.legs[0].exchange == ExchangeId::Astralx
                && o.legs[1].exchange == ExchangeId::Binance),
        "Expected DislocationWickSniper to snipe AstralX Spot wick and hedge on Binance Perp, got {:?}",
        opps
    );
}

/// 验证数据库配置默认退化为本地 SQLite、离散环境变量组装 DSN、密码脱敏与云数据库 URL 规范化逻辑。
#[test]
fn test_cloud_database_default_postgres_url_masking_and_dsn_sanitizers() {
    use arb_control_plane::config::{mask_database_url, DatabaseConfig, DatabaseDriver};
    use arb_control_plane::persistence::cloud_sql::{sanitize_mysql_url, sanitize_postgres_url};
    use std::collections::HashMap;

    // 1. 未设置环境变量时默认必须退化为本地 SQLite
    let def_cfg = SystemConfig::paper_sandbox_default();
    assert_eq!(def_cfg.database.driver, DatabaseDriver::Sqlite);
    assert!(def_cfg.database.url.is_empty());
    let empty_env_cfg = DatabaseConfig::from_env_vars(|_| None);
    assert_eq!(empty_env_cfg.driver, DatabaseDriver::Sqlite);
    assert!(empty_env_cfg.url.is_empty());

    // 2. 离散环境变量（类型 + 主机 + 端口 + 账号 + 含特殊字符密码 + 库名 + SSL）自动拼装编码后的 PostgreSQL / MySQL DSN
    let pg_vars = HashMap::from([
        ("ARB_DB_DRIVER", "postgres"),
        ("ARB_DB_HOST", "pg-prod.internal"),
        ("ARB_DB_PORT", "25060"),
        ("ARB_DB_USER", "arb_admin"),
        ("ARB_DB_PASSWORD", "p@ss:1/2#"),
        ("ARB_DB_NAME", "arb_core"),
        ("ARB_DB_SSL_MODE", "require"),
        ("ARB_DB_MAX_CONNECTIONS", "16"),
    ]);
    let pg_env = DatabaseConfig::from_env_vars(|k| pg_vars.get(k).map(|v| (*v).to_string()));
    assert_eq!(pg_env.driver, DatabaseDriver::Postgres);
    assert_eq!(pg_env.max_connections, 16);
    assert!(pg_env
        .url
        .starts_with("postgres://arb_admin:p%40ss%3A1%2F2%23@pg-prod.internal:25060/arb_core"));
    assert!(pg_env.url.contains("sslmode=require"));

    let my_vars = HashMap::from([
        ("DB_DRIVER", "mysql"),
        ("DB_HOST", "tidb.internal"),
        ("DB_USER", "root"),
        ("DB_PASSWORD", "secret88"),
        ("DB_NAME", "arbitrage"),
        ("DB_SSL_MODE", "REQUIRED"),
    ]);
    let my_env = DatabaseConfig::from_env_vars(|k| my_vars.get(k).map(|v| (*v).to_string()));
    assert_eq!(my_env.driver, DatabaseDriver::Mysql);
    assert_eq!(
        my_env.url,
        "mysql://root:secret88@tidb.internal:3306/arbitrage?ssl-mode=REQUIRED"
    );

    // 3. 完整 DSN 环境变量与 URL scheme 自动推断驱动类型
    let dsn_env = DatabaseConfig::from_env_vars(|k| {
        (k == "ARB_DATABASE_URL").then(|| {
            "mysql://root:SuperSecret99!@gateway01.tidbcloud.com:4000/arbitrage".to_string()
        })
    });
    assert_eq!(dsn_env.driver, DatabaseDriver::Mysql);

    // 4. 密码脱敏与 Supabase / TiDB DSN 兼容清洗
    let masked = mask_database_url(
        "postgres://avnadmin:TopSecretPass123@pg-demo.aivencloud.com:25060/defaultdb?sslmode=require",
    );
    assert!(!masked.contains("TopSecretPass123"));
    assert!(masked.contains("avnadmin:****@pg-demo.aivencloud.com:25060/defaultdb?sslmode=require"));

    let supa = sanitize_postgres_url(
        "postgresql://postgres.ref:pwd@aws-0-ap-northeast-1.pooler.supabase.com:6543/postgres?pgbouncer=true&connection_limit=5&sslmode=require",
    );
    assert!(
        !supa.contains("pgbouncer=")
            && !supa.contains("connection_limit=")
            && supa.contains("sslmode=require")
    );

    let tidb = sanitize_mysql_url(
        "mysql://user.root:pwd@gateway01.ap-northeast-1.prod.aws.tidbcloud.com:4000/test?sslaccept=strict",
    );
    assert!(tidb.contains("ssl-mode=VERIFY_IDENTITY"));
}

#[test]
fn test_full_9_table_governance_and_encrypted_vault_restart_recovery() {
    use arb_control_plane::accounts::{
        AccountEnvironment, AccountMarginMode, UpsertAccountPayload,
    };
    use arb_control_plane::persistence::ConfigManager;
    use arb_control_plane::rules::{
        InstanceLifecycleStage, StrategyArchetype, StrategyInstance, SymbolRoutingRule,
    };
    use arb_control_plane::security::UserRole;
    use arb_control_plane::subscription::DepthTier;

    let tmp_dir =
        std::env::temp_dir().join(format!("arb_9table_recovery_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_dir).unwrap();

    // Boot #1: mutate RBAC user, AES-256-GCM ExchangeAccount, SymbolRoutingRule, and StrategyInstance
    {
        let cfg_mgr = ConfigManager::new(SystemConfig::paper_sandbox_default(), Some(&tmp_dir));
        let engine = ArbitrageEngine::try_new_with_persistence(cfg_mgr, Some(&tmp_dir))
            .expect("boot #1 persistence init");

        engine
            .rbac
            .upsert_user(
                "cloud_ops".to_string(),
                "Cloud DB Operator".to_string(),
                UserRole::QuantOperator,
                Some("CloudPass123!".to_string()),
                true,
            )
            .unwrap();

        engine
            .account_registry
            .upsert(UpsertAccountPayload {
                account_id: "astralx-main".to_string(),
                label: "AstralX Live Prop Vault".to_string(),
                exchange: ExchangeId::Astralx,
                enabled: true,
                environment: AccountEnvironment::Mainnet,
                margin_mode: AccountMarginMode::ClassicSplit,
                vip_tier: "VIP3".to_string(),
                spot_maker_bps: dec!(5.0),
                spot_taker_bps: dec!(7.0),
                perp_maker_bps: dec!(1.5),
                perp_taker_bps: dec!(3.8),
                platform_token_fee_discount: false,
                max_orders_per_sec: 30,
                rest_weight_per_min: 1800,
                raw_api_key: Some("AST_LIVE_KEY_987654321".to_string()),
                raw_api_secret: Some("AST_LIVE_SECRET_ABCDEF123456".to_string()),
                raw_passphrase: None,
                clear_credentials: false,
            })
            .unwrap();

        engine
            .rule_engine
            .upsert_rule_cas(
                SymbolRoutingRule {
                    symbol: "AVAX/USDT".to_string(),
                    enabled: true,
                    category_tag: "ALTCOIN".to_string(),
                    spot_account_ids: vec!["bn-main".to_string(), "astralx-main".to_string()],
                    perp_account_ids: vec!["bn-main".to_string()],
                    blocked_directions: vec![],
                    depth_tier_override: Some(DepthTier::L2Top20),
                    min_net_spread_bps_override: Some(dec!(8.5)),
                    max_order_usd_override: Some(dec!(1200)),
                    slippage_bps_override: Some(dec!(2.0)),
                    version: 1,
                },
                None,
            )
            .unwrap();

        engine
            .rule_engine
            .upsert_instance_cas(
                StrategyInstance {
                    instance_id: "inst-avax-cloud-test".to_string(),
                    name: "AVAX Cloud Persisted Sniper".to_string(),
                    archetype: StrategyArchetype::DislocationWickSniper,
                    stage: InstanceLifecycleStage::CanaryLive,
                    enabled: true,
                    allocated_capital_usd: dec!(5000),
                    symbols: vec!["AVAX/USDT".to_string()],
                    account_ids: vec!["bn-main".to_string(), "astralx-main".to_string()],
                    primary_account_id: Some("bn-main".to_string()),
                    target_account_ids: vec!["astralx-main".to_string()],
                    depth_tier: DepthTier::L2Top20,
                    min_net_spread_bps: dec!(175.0),
                    order_notional_usd: dec!(500),
                    maker_timeout_ms: 0,
                    twap_slice_usd: dec!(500),
                    max_breakeven_days: dec!(0.5),
                    daily_fee_budget_usd: Decimal::ZERO,
                    realized_pnl_usd: Decimal::ZERO,
                    trades_count: 0,
                    shadow_signals_count: 0,
                    alpha_decay_50ms_survival_pct: dec!(92.0),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
    }

    // Boot #2: fresh in-memory engine reading from persisted relational tables
    {
        let cfg_mgr2 = ConfigManager::new(SystemConfig::paper_sandbox_default(), Some(&tmp_dir));
        let engine2 = ArbitrageEngine::try_new_with_persistence(cfg_mgr2, Some(&tmp_dir))
            .expect("boot #2 persistence reload");

        // 1. RBAC user & PBKDF2 login survived
        let sess = engine2.rbac.login("cloud_ops", "CloudPass123!").unwrap();
        assert_eq!(sess.role, UserRole::QuantOperator);

        // 2. ExchangeAccount & AES-256-GCM ciphertexts survived AND public JSON hides ciphertexts
        let ast = engine2.account_registry.get("astralx-main").unwrap();
        assert_eq!(ast.environment, AccountEnvironment::Mainnet);
        assert_eq!(ast.vip_tier, "VIP3");
        let pub_json = serde_json::to_string(&ast).unwrap();
        assert!(!pub_json.contains("enc:v1:"));
        assert!(!pub_json.contains("AST_LIVE_SECRET_ABCDEF123456"));
        let (dec_k, dec_s, _) = engine2
            .account_registry
            .decrypt_credentials("astralx-main")
            .unwrap();
        assert_eq!(dec_k, "AST_LIVE_KEY_987654321");
        assert_eq!(dec_s, "AST_LIVE_SECRET_ABCDEF123456");

        // 3. Routing rule & StrategyInstance survived
        assert!(engine2.rule_engine.get_rule("AVAX/USDT").is_some());
        assert!(engine2
            .rule_engine
            .list_instances()
            .iter()
            .any(|i| i.instance_id == "inst-avax-cloud-test"));
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

/// 验证后台配置接口不泄露数据库密码、运行时数据库探测与热切换接口已物理移除，且配置导入无法篡改环境变量驱动的数据库设置。
#[tokio::test]
async fn test_database_admin_api_rbac_and_zero_password_leakage() {
    use arb_control_plane::config::DatabaseDriver;

    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.database.driver = DatabaseDriver::Postgres;
    cfg.database.url =
        "postgres://dbadmin:UltraConfidentialPwd88!@127.0.0.1:59999/arbitrage".to_string();

    let engine = ArbitrageEngine::new(cfg);
    let app = build_router(engine.clone());

    let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;
    let auditor_desk_tok = engine
        .rbac
        .login_for_portal("auditor", "auditor123", "desk")
        .unwrap()
        .token;

    // 1. GET /api/admin/config 必须在 JSON 与 toml_raw 中同时脱敏数据库密码
    let resp_cfg = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/admin/config")
                .header("authorization", &admin_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_cfg.status(), StatusCode::OK);
    let body_str = String::from_utf8(
        to_bytes(resp_cfg.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        !body_str.contains("UltraConfidentialPwd88!"),
        "Raw DB password leaked!"
    );
    assert!(body_str.contains("dbadmin:****@127.0.0.1:59999/arbitrage"));

    // 2. 只读状态接口拒绝只读门户 Viewer 会话 (403)，且已彻底移除 /api/admin/database/test 与 /api/admin/database/config (404)
    let resp_status_forbidden = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/admin/database/status")
                .header("authorization", format!("Bearer {}", auditor_desk_tok))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_status_forbidden.status(), StatusCode::FORBIDDEN);

    for (method, removed_uri) in [
        ("POST", "/api/admin/database/test"),
        ("PUT", "/api/admin/database/config"),
    ] {
        let resp_removed = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(removed_uri)
                    .header("authorization", &admin_auth)
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_removed.status(), StatusCode::NOT_FOUND);
    }

    // 3. 导入 TOML 即使携带不同 [database] 地址，也不允许篡改启动环境变量锁定的数据库配置
    let mut tampered = engine.config_mgr.get();
    tampered.database.url = "postgres://attacker:evil@evil.example.com:5432/pwn".to_string();
    let tampered_toml = toml::to_string_pretty(&tampered).unwrap();
    engine
        .config_mgr
        .import_toml(&tampered_toml, false)
        .unwrap();
    assert!(
        engine
            .config_mgr
            .get()
            .database
            .url
            .contains("127.0.0.1:59999/arbitrage"),
        "Database config must stay locked to startup environment config"
    );
}

/// 当测试环境显式提供 `TEST_POSTGRES_URL` 或 `TEST_MYSQL_URL` 时，验证由配置直接冷启动云端持久化、WAL 批量落库与密钥金库解密恢复。
#[tokio::test]
async fn test_live_cloud_postgres_and_mysql_hot_switch_when_env_present() {
    use arb_control_plane::accounts::{
        AccountEnvironment, AccountMarginMode, UpsertAccountPayload,
    };
    use arb_control_plane::config::{DatabaseConfig, DatabaseDriver};
    use arb_control_plane::persistence::{ConfigManager, WalPersistenceOp};
    use arb_control_plane::types::ExecutionReport;

    let pg_url = std::env::var("TEST_POSTGRES_URL")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let my_url = std::env::var("TEST_MYSQL_URL")
        .ok()
        .filter(|s| !s.trim().is_empty());
    if pg_url.is_none() && my_url.is_none() {
        return;
    }

    for (driver, url_opt) in [
        (DatabaseDriver::Postgres, pg_url),
        (DatabaseDriver::Mysql, my_url),
    ] {
        let Some(dsn) = url_opt else { continue };
        let target_cfg = DatabaseConfig {
            driver,
            url: dsn,
            max_connections: 6,
            min_connections: 1,
            connect_timeout_ms: 8000,
            fallback_to_sqlite: false,
        };
        let boot_sys = SystemConfig {
            database: target_cfg.clone(),
            ..SystemConfig::paper_sandbox_default()
        };
        let engine = ArbitrageEngine::try_new_with_persistence_async(
            ConfigManager::new(boot_sys, None),
            None,
        )
        .await
        .expect("cold boot engine from env-configured cloud database");

        engine
            .account_registry
            .upsert(UpsertAccountPayload {
                account_id: "astralx-cloud-vault".to_string(),
                label: "AstralX Cloud Synced Vault".to_string(),
                exchange: ExchangeId::Astralx,
                enabled: true,
                environment: AccountEnvironment::Mainnet,
                margin_mode: AccountMarginMode::ClassicSplit,
                vip_tier: "VIP2".to_string(),
                spot_maker_bps: dec!(6.0),
                spot_taker_bps: dec!(8.0),
                perp_maker_bps: dec!(2.0),
                perp_taker_bps: dec!(4.0),
                platform_token_fee_discount: false,
                max_orders_per_sec: 25,
                rest_weight_per_min: 1200,
                raw_api_key: Some("CLOUD_KEY_PG_MY_001".to_string()),
                raw_api_secret: Some("CLOUD_SEC_PG_MY_002".to_string()),
                raw_passphrase: None,
                clear_credentials: false,
            })
            .unwrap();

        let sample_exec = ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_instance_id: None,
            execution_id: uuid::Uuid::new_v4(),
            opportunity_id: uuid::Uuid::new_v4(),
            round_trip_id: uuid::Uuid::new_v4(),
            execution_role: arb_control_plane::types::ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::Spatial,
            summary: format!("Live {:?} BTC/USDT Spatial Fill", driver),
            status: ExecutionStatus::Filled,
            calibrated_ev_usd: None,
            realized_pnl_usd: dec!(3.25),
            total_fees_usd: dec!(0.65),
            notional_usd: dec!(1500),
            leg_results: vec![],
            rollback_results: vec![],
            total_latency_us: 420,
            timestamp_ms: Utc::now().timestamp_millis(),
            notes: format!("Live {:?} WAL batch test", driver),
        };
        engine
            .db
            .insert_wal_batch(&[WalPersistenceOp::Execution(Box::new(sample_exec.clone()))])
            .unwrap();
        assert!(engine
            .db
            .query_executions(Some("Spatial"), Some("Filled"), 10)
            .unwrap()
            .iter()
            .any(|e| e.execution_id == sample_exec.execution_id));

        let cold_sys = SystemConfig {
            database: target_cfg,
            ..SystemConfig::paper_sandbox_default()
        };
        let cold_engine =
            ArbitrageEngine::try_new_with_persistence(ConfigManager::new(cold_sys, None), None)
                .expect("reload engine directly from cloud SQL");
        let (k, s, _) = cold_engine
            .account_registry
            .decrypt_credentials("astralx-cloud-vault")
            .unwrap();
        assert_eq!(k, "CLOUD_KEY_PG_MY_001");
        assert_eq!(s, "CLOUD_SEC_PG_MY_002");
    }
}

#[tokio::test]
async fn test_same_symbol_btc_exchange_a_runs_strategy_a_exchange_b_runs_strategy_b() {
    use arb_control_plane::rules::{
        InstanceLifecycleStage, StrategyArchetype, StrategyInstance,
    };
    use arb_control_plane::subscription::DepthTier;
    use arb_control_plane::types::{VenueLatencyProbe, WorkerRegisterRequest};

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());

    // Remove default instances so we isolate ONLY:
    // - Strategy A: Binance (`bn-main`) BTC/USDT -> AutoGraphTriangular
    // - Strategy B: OKX (`okx-uta-01`) BTC/USDT -> DerivativesFundingLifecycle
    for old in engine.rule_engine.list_instances() {
        engine.rule_engine.delete_instance(&old.instance_id);
    }

    let strat_a_binance_btc = engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "inst-bn-btc-tri-a".to_string(),
                name: "Binance BTC Triangular (Strategy A)".to_string(),
                archetype: StrategyArchetype::AutoGraphTriangular,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                allocated_capital_usd: dec!(15000),
                symbols: vec![
                    "BTC/USDT".to_string(),
                    "ETH/USDT".to_string(),
                    "ETH/BTC".to_string(),
                ],
                account_ids: vec!["bn-main".to_string()],
                primary_account_id: None,
                target_account_ids: Vec::new(),
                depth_tier: DepthTier::L2Top5,
                min_net_spread_bps: dec!(3.0),
                order_notional_usd: dec!(1000),
                maker_timeout_ms: 0,
                twap_slice_usd: dec!(1000),
                max_breakeven_days: dec!(1.0),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: dec!(88.0),
                ..Default::default()
            },
            None,
        )
        .unwrap();

    let _strat_b_okx_btc = engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "inst-okx-btc-funding-b".to_string(),
                name: "OKX BTC Funding Carry (Strategy B)".to_string(),
                archetype: StrategyArchetype::DerivativesFundingLifecycle,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                allocated_capital_usd: dec!(20000),
                symbols: vec!["BTC/USDT".to_string()],
                account_ids: vec!["okx-uta-01".to_string()],
                primary_account_id: None,
                target_account_ids: Vec::new(),
                depth_tier: DepthTier::L2Top5,
                min_net_spread_bps: dec!(2.0),
                order_notional_usd: dec!(1200),
                maker_timeout_ms: 0,
                twap_slice_usd: dec!(1200),
                max_breakeven_days: dec!(2.5),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: dec!(94.0),
                ..Default::default()
            },
            None,
        )
        .unwrap();

    let _ = engine.reconcile_subscriptions();

    // 1. Register Tokyo (Binance 2ms) & HK (OKX 2ms) workers:
    // Strategy A (Binance BTC) MUST auto-place onto Tokyo, Strategy B (OKX BTC) MUST auto-place onto HK!
    engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-tokyo-01".to_string(),
                hostname: "tokyo".to_string(),
                region: "ap-northeast-1".to_string(),
                zone: "az1".to_string(),
                listen_addr: "127.0.0.1:9091".to_string(),
                worker_shards: 4,
                venue_latencies: vec![
                    VenueLatencyProbe {
                        exchange: ExchangeId::Binance,
                        rtt_ms: 2,
                    },
                    VenueLatencyProbe {
                        exchange: ExchangeId::Okx,
                        rtt_ms: 20,
                    },
                ],
                tags: vec![],
                binary_version: "4.0.0".to_string(),
            },
            &engine,
        )
        .unwrap();
    engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-hk-02".to_string(),
                hostname: "hk".to_string(),
                region: "ap-east-1".to_string(),
                zone: "az1".to_string(),
                listen_addr: "127.0.0.1:9092".to_string(),
                worker_shards: 4,
                venue_latencies: vec![
                    VenueLatencyProbe {
                        exchange: ExchangeId::Binance,
                        rtt_ms: 20,
                    },
                    VenueLatencyProbe {
                        exchange: ExchangeId::Okx,
                        rtt_ms: 2,
                    },
                ],
                tags: vec![],
                binary_version: "4.0.0".to_string(),
            },
            &engine,
        )
        .unwrap();

    let fleet_snap = engine.fleet.snapshot(&engine);
    let lease_a = fleet_snap
        .assignments
        .iter()
        .find(|a| a.instance_id == "inst-bn-btc-tri-a")
        .unwrap();
    let lease_b = fleet_snap
        .assignments
        .iter()
        .find(|a| a.instance_id == "inst-okx-btc-funding-b")
        .unwrap();
    assert_eq!(lease_a.allowed_exchanges, vec![ExchangeId::Binance]);
    assert_eq!(lease_a.assigned_node_id.as_deref(), Some("worker-tokyo-01"));
    assert_eq!(lease_b.allowed_exchanges, vec![ExchangeId::Okx]);
    assert_eq!(lease_b.assigned_node_id.as_deref(), Some("worker-hk-02"));

    // 2. Seed even MORE lucrative FundingRate yield on Binance BTC/USDT (12 bps) & Bybit BTC/USDT (11 bps),
    // and 8 bps FundingRate yield on OKX BTC/USDT:
    // Because FundingRate (Strategy B) is bound EXCLUSIVELY to `okx-uta-01`, ONLY OKX BTC/USDT may open a position!
    let now = Utc::now().timestamp_millis();
    for (ex, rate) in [
        (ExchangeId::Binance, dec!(0.0045)),
        (ExchangeId::Bybit, dec!(0.0042)),
        (ExchangeId::Okx, dec!(0.0038)),
    ] {
        engine.store.update_book(make_book(
            ex,
            "BTC/USDT",
            InstrumentType::Spot,
            vec![(dec!(94990), dec!(5))],
            vec![(dec!(95000), dec!(5))],
            now,
        ));
        engine.store.update_book(make_book(
            ex,
            "BTC/USDT",
            InstrumentType::Perp,
            vec![(dec!(95160), dec!(5))],
            vec![(dec!(95180), dec!(5))],
            now,
        ));
        engine.store.update_funding(FundingRateTick {
            exchange: ex,
            symbol: "BTC/USDT".to_string(),
            funding_rate: rate,
            mark_price: dec!(95160),
            index_price: dec!(95000),
            next_funding_time_ms: now + 1_200_000,
            timestamp_ms: now,
            source: FeedSource::Simulated,
        });
    }

    engine.evaluate_step().await;
    let positions = engine.position_mgr.all_positions();
    assert_eq!(
        positions.len(),
        1,
        "Only OKX BTC/USDT (Strategy B) must execute FundingRate; Binance & Bybit must be filtered out"
    );
    assert_eq!(positions[0].exchange, ExchangeId::Okx);
    assert_eq!(positions[0].symbol, "BTC/USDT");

    // 3. Verify Strategy A (`AutoGraphTriangular` on Binance BTC) accepts Binance triangles and rejects OKX triangles
    for (ex, should_match) in [(ExchangeId::Binance, true), (ExchangeId::Okx, false)] {
        let fake_tri = arb_control_plane::types::ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: uuid::Uuid::new_v4(),
            strategy: StrategyKind::Triangular,
            algorithm: arb_control_plane::types::AlgorithmId::AutoGraphTriangular,
            route_key: format!("tri:{}:USDT-BTC-ETH", ex.as_str()),
            summary: "Tri test".to_string(),
            raw_spread_bps: dec!(25.0),
            estimated_cost_bps: dec!(18.0),
            factor_score_bps: dec!(7.0),
            edge_estimate: None,
            notional_usd: dec!(1000),
            annualized_yield_pct: None,
            legs: vec![arb_control_plane::types::PlannedLeg {
                leg_index: 0,
                exchange: ex,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: arb_control_plane::types::Side::Buy,
                expected_price: dec!(95000),
                quantity: dec!(0.01),
                client_order_id: None,
                reduce_only: false,
            }],
            detected_at_ms: now,
            intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        assert_eq!(
            strat_a_binance_btc.matches_opportunity(&fake_tri, Some(&engine.account_registry)),
            should_match
        );
    }
}

#[tokio::test]
async fn test_per_asset_wallet_deposit_withdraw_propagates_to_base_quote_risk_and_treasury() {
    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    let now = Utc::now().timestamp_millis();

    // 1. Suspend ONLY BTC withdrawal on Binance (BTC deposit remains open; USDT deposit & withdrawal remain open)
    engine
        .catalog
        .set_wallet_transfer_status(ExchangeId::Binance, "BTC", true, false);

    assert!(engine
        .catalog
        .is_asset_deposit_enabled(ExchangeId::Binance, "BTC"));
    assert!(!engine
        .catalog
        .is_asset_withdraw_enabled(ExchangeId::Binance, "BTC"));
    assert!(
        !engine
            .catalog
            .is_wallet_healthy(ExchangeId::Binance, "BTC/USDT"),
        "BTC/USDT Spot must be unhealthy when Base coin BTC withdrawal is suspended"
    );
    assert!(
        !engine
            .catalog
            .is_wallet_healthy(ExchangeId::Binance, "ETH/BTC"),
        "ETH/BTC Spot must ALSO be unhealthy when Quote coin BTC withdrawal is suspended"
    );
    assert!(
        engine
            .catalog
            .is_wallet_healthy(ExchangeId::Binance, "ETH/USDT"),
        "ETH/USDT must remain healthy when only BTC is suspended"
    );

    let eth_btc_spec = engine
        .catalog
        .get(ExchangeId::Binance, "ETH/BTC", InstrumentType::Spot)
        .unwrap();
    assert!(eth_btc_spec.deposit_enabled && eth_btc_spec.withdraw_enabled);
    assert!(eth_btc_spec.quote_deposit_enabled && !eth_btc_spec.quote_withdraw_enabled);

    // Perp leg on Binance BTC/USDT settles in USDT margin (not on-chain BTC), so Perp leg diagnosis must pass while USDT is healthy!
    assert_eq!(
        engine
            .catalog
            .leg_wallet_diagnosis(ExchangeId::Binance, "BTC/USDT", InstrumentType::Perp),
        None
    );
    assert_eq!(
        engine
            .catalog
            .leg_wallet_diagnosis(ExchangeId::Binance, "BTC/USDT", InstrumentType::Spot)
            .as_deref(),
        Some("BTC withdrawal suspended")
    );

    // Treasury must block BTC withdrawal FROM Binance, while allowing BTC deposit INTO Binance from OKX
    engine
        .portfolio
        .set_spot_balance(ExchangeId::Binance, "BTC", dec!(1.0));
    engine
        .portfolio
        .set_spot_balance(ExchangeId::Okx, "BTC", dec!(1.0));
    let wd_err = engine
        .treasury
        .initiate_cross_chain_transfer(
            &engine.portfolio,
            &engine.catalog,
            &engine.store,
            ExchangeId::Binance,
            ExchangeId::Okx,
            "BTC",
            dec!(0.1),
        )
        .unwrap_err();
    assert!(wd_err
        .to_string()
        .to_lowercase()
        .contains("btc withdrawal is currently suspended on binance"));

    let dep_ok = engine
        .treasury
        .initiate_cross_chain_transfer(
            &engine.portfolio,
            &engine.catalog,
            &engine.store,
            ExchangeId::Okx,
            ExchangeId::Binance,
            "BTC",
            dec!(0.1),
        )
        .expect("Depositing BTC from OKX into Binance must succeed while Binance BTC deposit=true");
    assert_eq!(dep_ok.asset, "BTC");

    // 2. Now suspend ONLY USDT deposit on OKX -> affects ALL */USDT pairs (both Spot AND Perp margin!) on OKX, while ETH/BTC on OKX stays healthy!
    engine
        .catalog
        .set_wallet_transfer_status(ExchangeId::Okx, "USDT", false, true);
    assert!(!engine
        .catalog
        .is_wallet_healthy(ExchangeId::Okx, "BTC/USDT"));
    assert!(!engine
        .catalog
        .is_wallet_healthy(ExchangeId::Okx, "ETH/USDT"));
    assert!(
        engine.catalog.is_wallet_healthy(ExchangeId::Okx, "ETH/BTC"),
        "OKX ETH/BTC does not use USDT and must stay healthy"
    );
    assert_eq!(
        engine
            .catalog
            .leg_wallet_diagnosis(ExchangeId::Okx, "BTC/USDT", InstrumentType::Perp)
            .as_deref(),
        Some("USDT deposit suspended")
    );

    // RiskEngine must block Spatial Spot opportunity on OKX ETH/USDT even though ETH itself is open, because Quote coin USDT deposit is suspended!
    let spatial_opp = arb_control_plane::types::ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: uuid::Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: arb_control_plane::types::AlgorithmId::SpatialTakerTaker,
        route_key: "spatial:binance->okx:ETH/USDT".to_string(),
        summary: "Spatial ETH/USDT".to_string(),
        raw_spread_bps: dec!(35.0),
        estimated_cost_bps: dec!(16.0),
        factor_score_bps: dec!(19.0),
        edge_estimate: None,
        notional_usd: dec!(1000),
        annualized_yield_pct: None,
        legs: vec![
            arb_control_plane::types::PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "ETH/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: arb_control_plane::types::Side::Buy,
                expected_price: dec!(3000),
                quantity: dec!(0.33),
                client_order_id: None,
                reduce_only: false,
            },
            arb_control_plane::types::PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Okx,
                symbol: "ETH/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: arb_control_plane::types::Side::Sell,
                expected_price: dec!(3010.5),
                quantity: dec!(0.33),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now,
            intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
    let risk_err = engine
        .risk_engine
        .validate_opportunity(&spatial_opp, &engine.store, &engine.portfolio, now)
        .unwrap_err();
    match risk_err {
        RiskRejectionReason::SuspiciousSpreadTrap { reason, .. } => {
            assert!(reason.contains("USDT deposit suspended"));
        }
        other => panic!("Expected SuspiciousSpreadTrap for USDT deposit pause, got {other:?}"),
    }

    // 3. Verify distributed worker override snapshot & reset round-trip
    let overrides = engine.catalog.list_non_default_wallets();
    assert_eq!(overrides.len(), 2);
    let worker_catalog = arb_control_plane::catalog::InstrumentCatalog::new();
    worker_catalog.apply_wallet_overrides(&overrides);
    assert!(!worker_catalog.is_wallet_healthy(ExchangeId::Binance, "ETH/BTC"));
    assert!(!worker_catalog.is_wallet_healthy(ExchangeId::Okx, "ETH/USDT"));
    worker_catalog.apply_wallet_overrides(&[]);
    assert!(worker_catalog.is_wallet_healthy(ExchangeId::Binance, "ETH/BTC"));
    assert!(worker_catalog.is_wallet_healthy(ExchangeId::Okx, "ETH/USDT"));
}

#[tokio::test]
async fn test_disabling_spot_on_pair_rule_halts_all_spot_strategies_unsubscribes_ws_and_pauses_worker_lease(
) {
    use arb_control_plane::rules::{
        InstanceLifecycleStage, StrategyArchetype, StrategyInstance,
    };
    use arb_control_plane::subscription::DepthTier;
    use arb_control_plane::types::{
        PlannedLeg, Side, VenueLatencyProbe, WorkerHeartbeatRequest, WorkerRegisterRequest,
    };

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    let now = Utc::now().timestamp_millis();

    // Create a dedicated BTC/USDT Spot Spatial strategy instance
    let btc_spot_inst = engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "inst-btc-only-spot".to_string(),
                name: "BTC Only Spot Spatial".to_string(),
                archetype: StrategyArchetype::SpatialTakerTaker,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                allocated_capital_usd: dec!(10000),
                symbols: vec!["BTC/USDT".to_string()],
                account_ids: vec!["bn-main".to_string(), "okx-uta-01".to_string()],
                primary_account_id: None,
                target_account_ids: Vec::new(),
                depth_tier: DepthTier::Bbo,
                min_net_spread_bps: dec!(4.0),
                order_notional_usd: dec!(1000),
                maker_timeout_ms: 0,
                twap_slice_usd: dec!(1000),
                max_breakeven_days: dec!(1.0),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: dec!(90.0),
                ..Default::default()
            },
            None,
        )
        .unwrap();
    assert!(btc_spot_inst.enabled);

    engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-spot-check-01".to_string(),
                hostname: "tyo".to_string(),
                region: "ap-northeast-1".to_string(),
                zone: "az1".to_string(),
                listen_addr: "127.0.0.1:9191".to_string(),
                worker_shards: 4,
                venue_latencies: vec![VenueLatencyProbe {
                    exchange: ExchangeId::Binance,
                    rtt_ms: 3,
                }],
                tags: vec![],
                binary_version: "4.0.0".to_string(),
            },
            &engine,
        )
        .unwrap();

    let make_opp = |strategy: StrategyKind, legs: Vec<PlannedLeg>| {
        arb_control_plane::types::ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: uuid::Uuid::new_v4(),
            strategy,
            algorithm: arb_types::AlgorithmId::DerivativesFundingLifecycle,
            route_key: "test-route".to_string(),
            summary: "test".to_string(),
            raw_spread_bps: dec!(30),
            estimated_cost_bps: dec!(12),
            factor_score_bps: dec!(18),
            edge_estimate: None,
            notional_usd: dec!(1000),
            annualized_yield_pct: Some(dec!(30)),
            legs,
            detected_at_ms: now,
            intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        }
    };

    let spatial_spot_opp = make_opp(
        StrategyKind::Spatial,
        vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(95000),
                quantity: dec!(0.01),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Okx,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Sell,
                expected_price: dec!(95200),
                quantity: dec!(0.01),
                client_order_id: None,
                reduce_only: false,
            },
        ],
    );
    let tri_spot_opp = make_opp(
        StrategyKind::Triangular,
        vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(95000),
                quantity: dec!(0.01),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Binance,
                symbol: "ETH/BTC".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(0.035),
                quantity: dec!(0.28),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 2,
                exchange: ExchangeId::Binance,
                symbol: "ETH/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Sell,
                expected_price: dec!(3335),
                quantity: dec!(0.28),
                client_order_id: None,
                reduce_only: false,
            },
        ],
    );
    let funding_spot_perp_opp = make_opp(
        StrategyKind::FundingRate,
        vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(95000),
                quantity: dec!(0.01),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(95100),
                quantity: dec!(0.01),
                client_order_id: None,
                reduce_only: false,
            },
        ],
    );

    assert!(engine
        .rule_engine
        .rule_allows_opportunity(&spatial_spot_opp, &engine.account_registry));
    assert!(engine
        .rule_engine
        .rule_allows_opportunity(&tri_spot_opp, &engine.account_registry));
    assert!(engine
        .rule_engine
        .rule_allows_opportunity(&funding_spot_perp_opp, &engine.account_registry));

    let orig_btc_rule = engine.rule_engine.get_rule("BTC/USDT").unwrap();
    let mut no_spot_rule = orig_btc_rule.clone();
    no_spot_rule.spot_account_ids.clear();
    engine.rule_engine.upsert_rule_cas(no_spot_rule, None).unwrap();
    let _ = engine.reconcile_subscriptions();

    let active_topics = engine.sub_governor.snapshot().active_topics;
    assert!(!active_topics
        .iter()
        .any(|t| t.symbol == "BTC/USDT" && t.instrument == InstrumentType::Spot));
    assert!(active_topics
        .iter()
        .any(|t| t.symbol == "BTC/USDT" && t.instrument == InstrumentType::Perp));

    assert!(!engine
        .rule_engine
        .rule_allows_opportunity(&spatial_spot_opp, &engine.account_registry));
    assert!(!engine
        .rule_engine
        .rule_allows_opportunity(&tri_spot_opp, &engine.account_registry));
    assert!(!engine
        .rule_engine
        .rule_allows_opportunity(&funding_spot_perp_opp, &engine.account_registry));

    let hb_sync = engine
        .fleet
        .heartbeat_worker(
            WorkerHeartbeatRequest {
                node_id: "worker-spot-check-01".to_string(),
                cpu_usage_pct: dec!(5.0),
                memory_mb: 64,
                worker_shards: 4,
                active_ws_streams: 4,
                venue_latencies: vec![],
                processed_ticks_total: 100,
                opportunities_total: 0,
                fills_total: 0,
                realized_pnl_usd: Decimal::ZERO,
                current_exposure_usd: Decimal::ZERO,
                outbox_buffered: 0,
                in_flight_legs: 0,
                active_exposure_instance_ids: Vec::new(),
                shard_runtime: None,
                command_acks: Vec::new(),
            },
            &engine,
        )
        .unwrap();
    assert!(
        !hb_sync
            .assigned_leases
            .iter()
            .any(|l| l.instance_id == "inst-btc-only-spot"),
        "BTC-only Spot lease must be automatically suspended on worker while BTC/USDT Spot accounts are cleared"
    );

    engine.rule_engine.upsert_rule_cas(orig_btc_rule, None).unwrap();
    let _ = engine.reconcile_subscriptions();
    let hb_restored = engine
        .fleet
        .heartbeat_worker(
            WorkerHeartbeatRequest {
                node_id: "worker-spot-check-01".to_string(),
                cpu_usage_pct: dec!(5.0),
                memory_mb: 64,
                worker_shards: 4,
                active_ws_streams: 4,
                venue_latencies: vec![],
                processed_ticks_total: 200,
                opportunities_total: 0,
                fills_total: 0,
                realized_pnl_usd: Decimal::ZERO,
                current_exposure_usd: Decimal::ZERO,
                outbox_buffered: 0,
                in_flight_legs: 0,
                active_exposure_instance_ids: Vec::new(),
                shard_runtime: None,
                command_acks: Vec::new(),
            },
            &engine,
        )
        .unwrap();
    assert!(hb_restored
        .assigned_leases
        .iter()
        .any(|l| l.instance_id == "inst-btc-only-spot"));
}

/// 验证交易所账户推荐部署地区与服务器时区的自动识别：覆盖默认撮合机房基线、HTTP 响应头 IATA POP 提取及集群多节点最低 RTT 定位。
#[test]
fn test_exchange_account_region_and_timezone_auto_detection() {
    use axum::http::{HeaderMap, HeaderValue};
    use arb_control_plane::accounts::{
        default_exchange_region_profile, extract_edge_pop_from_headers,
        region_timezone_from_iata_pop,
    };
    use arb_control_plane::types::{VenueLatencyProbe, WorkerRegisterRequest};

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    let bn = engine.account_registry.get("bn-main").unwrap();
    assert_eq!(bn.recommended_region, "ap-northeast-1");
    assert_eq!(bn.server_timezone, "Asia/Tokyo");
    assert_eq!(bn.server_utc_offset, "UTC+9");

    let okx = engine.account_registry.get("okx-uta-01").unwrap();
    assert_eq!(okx.recommended_region, "ap-east-1");
    assert_eq!(okx.server_timezone, "Asia/Hong_Kong");
    assert_eq!(okx.server_utc_offset, "UTC+8");

    let bybit = engine.account_registry.get("bybit-uta-01").unwrap();
    assert_eq!(bybit.recommended_region, "ap-southeast-1");
    assert_eq!(bybit.server_timezone, "Asia/Singapore");
    assert_eq!(bybit.server_utc_offset, "UTC+8");

    assert_eq!(
        default_exchange_region_profile(ExchangeId::Astralx),
        ("ap-east-1", "Asia/Hong_Kong", "UTC+8")
    );

    let mut cf_headers = HeaderMap::new();
    cf_headers.insert("x-amz-cf-pop", HeaderValue::from_static("NRT57-P2"));
    assert_eq!(
        extract_edge_pop_from_headers(&cf_headers).as_deref(),
        Some("NRT")
    );
    assert_eq!(
        region_timezone_from_iata_pop("NRT"),
        Some(("ap-northeast-1", "Asia/Tokyo", "UTC+9"))
    );

    let mut ray_headers = HeaderMap::new();
    ray_headers.insert("cf-ray", HeaderValue::from_static("8ff1a2b3c4d5-SIN"));
    assert_eq!(
        extract_edge_pop_from_headers(&ray_headers).as_deref(),
        Some("SIN")
    );
    assert_eq!(
        region_timezone_from_iata_pop("SIN"),
        Some(("ap-southeast-1", "Asia/Singapore", "UTC+8"))
    );

    engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-sg-03".to_string(),
                hostname: "sg".to_string(),
                region: "ap-southeast-1".to_string(),
                zone: "apse1-az1".to_string(),
                listen_addr: "127.0.0.1:9093".to_string(),
                worker_shards: 4,
                venue_latencies: vec![VenueLatencyProbe {
                    exchange: ExchangeId::Astralx,
                    rtt_ms: 3,
                }],
                tags: vec![],
                binary_version: "4.0.0".to_string(),
            },
            &engine,
        )
        .unwrap();
    let best = engine
        .fleet
        .lowest_rtt_region_for_exchange(ExchangeId::Astralx)
        .unwrap();
    assert_eq!(
        best,
        ("ap-southeast-1".to_string(), "worker-sg-03".to_string(), 3)
    );
}

/// 验证跨所策略「主交易所 + 套利目标所」角色约束：支持 1 主 1 从双所脱钩检测、禁止主从倒置，以及禁止多个二线目标所绕开主所直接互打。
#[test]
fn test_cross_exchange_primary_vs_target_roles_and_two_venue_dislocation() {
    use arb_control_plane::rules::{
        InstanceLifecycleStage, StrategyArchetype, StrategyInstance,
    };
    use arb_control_plane::strategy::dislocation::DislocationWickSniperStrategy;
    use arb_control_plane::subscription::DepthTier;
    use arb_control_plane::types::{ArbitrageOpportunity, PlannedLeg, Side};

    let mut two_venue_cfg = SystemConfig::paper_sandbox_default();
    two_venue_cfg.strategies.dislocation.enabled = true;
    two_venue_cfg.exchanges.okx.enabled = false;
    two_venue_cfg.exchanges.bybit.enabled = false;
    two_venue_cfg.exchanges.astralx.enabled = true;
    let engine = ArbitrageEngine::new(two_venue_cfg.clone());
    let now = Utc::now().timestamp_millis();

    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(99990), dec!(10))],
        vec![(dec!(100010), dec!(10))],
        now,
    ));
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(100000), dec!(15))],
        vec![(dec!(100020), dec!(15))],
        now,
    ));
    engine.store.update_book(make_book(
        ExchangeId::Astralx,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(96900), dec!(5))],
        vec![(dec!(97000), dec!(5))],
        now,
    ));

    let opps = DislocationWickSniperStrategy::evaluate_for_symbols(
        &two_venue_cfg.strategies.dislocation,
        &["BTC/USDT".to_string()],
        &engine.store,
        &two_venue_cfg.exchanges,
        None,
        now,
    );
    let forward_wick = opps
        .iter()
        .find(|o| {
            o.route_key.contains("->hedge-")
                && o.legs[0].exchange == ExchangeId::Astralx
                && o.legs[1].exchange == ExchangeId::Binance
        })
        .expect("1-Primary + 1-Target (Binance + AstralX) must detect AstralX wick directly")
        .clone();

    let sniper_inst = engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "inst-role-sniper".to_string(),
                name: "Binance Anchor -> AstralX Sniper".to_string(),
                archetype: StrategyArchetype::DislocationWickSniper,
                stage: InstanceLifecycleStage::ShadowPaper,
                enabled: true,
                allocated_capital_usd: dec!(10000),
                symbols: vec!["BTC/USDT".to_string()],
                account_ids: vec!["astralx-main".to_string(), "bn-main".to_string()],
                primary_account_id: None,
                target_account_ids: Vec::new(),
                depth_tier: DepthTier::L2Top5,
                min_net_spread_bps: dec!(100.0),
                order_notional_usd: dec!(500),
                maker_timeout_ms: 0,
                twap_slice_usd: dec!(500),
                max_breakeven_days: dec!(0.5),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: dec!(90.0),
                ..Default::default()
            },
            None,
        )
        .unwrap();
    assert_eq!(sniper_inst.primary_account_id.as_deref(), Some("bn-main"));
    assert_eq!(
        sniper_inst.target_account_ids,
        vec!["astralx-main".to_string()]
    );
    assert!(sniper_inst.matches_opportunity(&forward_wick, Some(&engine.account_registry)));

    let inverted_wick = ArbitrageOpportunity {
        route_key: "dislocation:BTC/USDT:buy-binance->hedge-astralx".to_string(),
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(97000),
                quantity: dec!(0.01),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Astralx,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(100000),
                quantity: dec!(0.01),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        ..forward_wick.clone()
    };
    assert!(
        !sniper_inst.matches_opportunity(&inverted_wick, Some(&engine.account_registry)),
        "Must reject inverted Dislocation where Primary Exchange is treated as dislocated target!"
    );

    // 3. 跨所搬砖绑定 主所=Binance + 套利所=[AstralX, Bybit] 时，仅允许 Binance<->AstralX 与 Binance<->Bybit，拦截 AstralX<->Bybit 小所互打
    let spatial_inst = engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "inst-role-spatial".to_string(),
                name: "Binance Hub -> Secondary Venues".to_string(),
                archetype: StrategyArchetype::SpatialMakerTaker,
                stage: InstanceLifecycleStage::ShadowPaper,
                enabled: true,
                allocated_capital_usd: dec!(10000),
                symbols: vec!["BTC/USDT".to_string()],
                account_ids: Vec::new(),
                primary_account_id: Some("bn-main".to_string()),
                target_account_ids: vec![
                    "astralx-main".to_string(),
                    "bybit-uta-01".to_string(),
                ],
                depth_tier: DepthTier::L2Top5,
                min_net_spread_bps: dec!(5.0),
                order_notional_usd: dec!(500),
                maker_timeout_ms: 2000,
                twap_slice_usd: dec!(500),
                max_breakeven_days: dec!(1.0),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: dec!(90.0),
                ..Default::default()
            },
            None,
        )
        .unwrap();
    let make_spatial = |ex0: ExchangeId, ex1: ExchangeId| ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: uuid::Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: arb_types::AlgorithmId::DerivativesFundingLifecycle,
        route_key: format!("spatial:BTC/USDT:{}:{}", ex0.as_str(), ex1.as_str()),
        summary: "Spatial role test".to_string(),
        raw_spread_bps: dec!(25.0),
        estimated_cost_bps: dec!(15.0),
        factor_score_bps: dec!(10.0),
        edge_estimate: None,
        notional_usd: dec!(500),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ex0,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                expected_price: dec!(99900),
                quantity: dec!(0.005),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ex1,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: Side::Sell,
                expected_price: dec!(100150),
                quantity: dec!(0.005),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now,
            intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
    assert!(spatial_inst.matches_opportunity(
        &make_spatial(ExchangeId::Astralx, ExchangeId::Binance),
        Some(&engine.account_registry)
    ));
    assert!(!spatial_inst.matches_opportunity(
        &make_spatial(ExchangeId::Astralx, ExchangeId::Bybit),
        Some(&engine.account_registry)
    ));
}

/// 验证 Hotcoin 符号映射、SignatureVersion 2 (`HmacSHA256` + 大写 `%XX` + `Base64`) 签名算法，以及 GZIP 二进制行情帧解压与现货/永续协议解析。
#[test]
fn test_hotcoin_v2_signature_and_gzip_ws_frame_decoding() {
    use base64::engine::general_purpose::STANDARD as B64;
    use base64::Engine;
    use arb_control_plane::execution::live::{hotcoin_percent_encode, sign_hotcoin_v2};
    use arb_control_plane::market::hotcoin::{
        decode_hotcoin_ws_bytes, parse_hotcoin_ws_frame, ParsedHotcoinWsFrame,
    };
    use arb_control_plane::types::{normalize_exchange_symbol, to_exchange_symbol};
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicU64;

    // 1. 现货下划线小写 (`btc_usdt`) 与永续紧凑小写 (`btcusdt`) 双向标准化
    let tracked = vec!["BTC/USDT".to_string(), "SOL/USDT".to_string()];
    assert_eq!(
        to_exchange_symbol(ExchangeId::Hotcoin, "BTC/USDT", InstrumentType::Spot),
        "btc_usdt"
    );
    assert_eq!(
        to_exchange_symbol(ExchangeId::Hotcoin, "BTC/USDT", InstrumentType::Perp),
        "btcusdt"
    );
    assert_eq!(
        normalize_exchange_symbol("btc_usdt", &tracked).as_deref(),
        Some("BTC/USDT")
    );
    assert_eq!(
        normalize_exchange_symbol("btcusdt", &tracked).as_deref(),
        Some("BTC/USDT")
    );

    // 2. SignatureVersion 2: RFC 3986 大写百分号编码与 HmacSHA256 Base64 摘要校验
    assert_eq!(
        hotcoin_percent_encode("2026-12-10T10:30:00.123Z"),
        "2026-12-10T10%3A30%3A00.123Z"
    );
    let mut params = BTreeMap::new();
    params.insert("AccessKeyId".to_string(), "hc-ak-demo".to_string());
    params.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
    params.insert("SignatureVersion".to_string(), "2".to_string());
    params.insert(
        "Timestamp".to_string(),
        "2026-12-10T10:30:00.123Z".to_string(),
    );
    params.insert("symbol".to_string(), "btc_usdt".to_string());
    params.insert("type".to_string(), "buy".to_string());
    let (query, sig_b64) = sign_hotcoin_v2(
        "POST",
        "api.hotcoinfin.com",
        "/v1/order/place",
        &params,
        "hc-sec-key",
    );
    let expected_payload = format!("POST\napi.hotcoinfin.com\n/v1/order/place\n{}", query);
    let mut mac = Hmac::<Sha256>::new_from_slice(b"hc-sec-key").unwrap();
    mac.update(expected_payload.as_bytes());
    assert_eq!(sig_b64, B64.encode(mac.finalize().into_bytes()));

    // 3. 标准 RFC 1952 GZIP 动态哈夫曼压缩帧解压 + 现货深度/心跳/永续深度与资金费率解析
    let gz_spot_depth: [u8; 132] = [
        31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 69, 140, 65, 10, 195, 32, 16, 69, 239, 242, 215, 50,
        204, 88, 108, 171, 87, 9, 82, 140, 10, 9, 82, 40, 209, 174, 66, 238, 94, 165, 41, 157, 229,
        123, 255, 205, 142, 184, 192, 225, 25, 182, 146, 27, 205, 45, 62, 222, 53, 53, 106, 91, 72,
        153, 82, 126, 181, 5, 10, 173, 194, 201, 141, 207, 19, 125, 233, 104, 141, 5, 110, 199,
        188, 166, 46, 167, 9, 214, 8, 51, 25, 238, 115, 33, 109, 224, 213, 96, 108, 45, 241, 96,
        122, 40, 239, 21, 66, 45, 255, 64, 190, 146, 233, 206, 103, 32, 172, 127, 79, 174, 35, 56,
        142, 15, 105, 195, 97, 244, 162, 0, 0, 0,
    ];
    let decoded =
        decode_hotcoin_ws_bytes(&gz_spot_depth).expect("GZIP binary frame must inflate cleanly");
    let seq = AtomicU64::new(1);
    match parse_hotcoin_ws_frame(&decoded, &tracked, InstrumentType::Spot, &seq) {
        Some(ParsedHotcoinWsFrame::OrderBook(book)) => {
            assert_eq!(book.exchange, ExchangeId::Hotcoin);
            assert_eq!(book.symbol, "BTC/USDT");
            assert_eq!(book.instrument, InstrumentType::Spot);
            assert_eq!(book.bids[0].price, dec!(95100.50));
            assert_eq!(book.asks[0].price, dec!(95101.00));
        }
        other => panic!("Expected Hotcoin Spot OrderBook, got {:?}", other),
    }
    match parse_hotcoin_ws_frame(r#"{"ping":"ping"}"#, &tracked, InstrumentType::Spot, &seq) {
        Some(ParsedHotcoinWsFrame::Ping(pong)) => assert_eq!(pong, r#"{"pong":"ping"}"#),
        other => panic!("Expected Ping->Pong reply, got {:?}", other),
    }
    let perp_funding = r#"{"biz":"perpetual","type":"fund_rates","data":[{"contractCode":"solusdt","feeRate":"0.00045","nextLiquidationInterval":1700028800000}]}"#;
    match parse_hotcoin_ws_frame(perp_funding, &tracked, InstrumentType::Perp, &seq) {
        Some(ParsedHotcoinWsFrame::Funding(items)) => {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].symbol, "SOL/USDT");
            assert_eq!(items[0].funding_rate, dec!(0.00045));
        }
        other => panic!("Expected Hotcoin Perp Funding frame, got {:?}", other),
    }
}

/// 验证 Hotcoin 默认账户种子、新加坡机房时区配置，以及「Binance 主所 + Hotcoin 套利所」插针狙击路由与节点租约能力协商。
#[test]
fn test_hotcoin_account_seeding_primary_target_arbitrage_and_worker_lease_compat() {
    use arb_control_plane::accounts::default_exchange_region_profile;
    use arb_control_plane::rules::{
        InstanceLifecycleStage, StrategyArchetype, StrategyInstance,
    };
    use arb_control_plane::strategy::dislocation::DislocationWickSniperStrategy;
    use arb_control_plane::subscription::DepthTier;
    use arb_control_plane::types::{VenueLatencyProbe, WorkerRegisterRequest};

    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.strategies.dislocation.enabled = true;
    cfg.exchanges.okx.enabled = false;
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.hotcoin.enabled = true;
    let engine = ArbitrageEngine::new(cfg.clone());

    // 1. 默认账户表包含 hotcoin-main 且自动识别为新加坡 ap-southeast-1 (UTC+8)
    let hc_acc = engine
        .account_registry
        .get("hotcoin-main")
        .expect("hotcoin-main seeded");
    assert_eq!(hc_acc.exchange, ExchangeId::Hotcoin);
    assert_eq!(
        default_exchange_region_profile(ExchangeId::Hotcoin),
        ("ap-southeast-1", "Asia/Singapore", "UTC+8")
    );
    assert_eq!(hc_acc.recommended_region, "ap-southeast-1");
    assert_eq!(hc_acc.server_timezone, "Asia/Singapore");
    assert_eq!(hc_acc.server_utc_offset, "UTC+8");

    // 2. Binance (主所) + Hotcoin (套利从盘) 1主1从插针检测与对冲路由
    let now = Utc::now().timestamp_millis();
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(199.90), dec!(200))],
        vec![(dec!(200.10), dec!(200))],
        now,
    ));
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        vec![(dec!(200.00), dec!(300))],
        vec![(dec!(200.20), dec!(300))],
        now,
    ));
    engine.store.update_book(make_book(
        ExchangeId::Hotcoin,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(193.50), dec!(80))],
        vec![(dec!(193.80), dec!(80))],
        now,
    ));

    let opps = DislocationWickSniperStrategy::evaluate_for_symbols(
        &cfg.strategies.dislocation,
        &["SOL/USDT".to_string()],
        &engine.store,
        &cfg.exchanges,
        None,
        now,
    );
    let hotcoin_wick = opps
        .iter()
        .find(|o| {
            o.legs[0].exchange == ExchangeId::Hotcoin && o.legs[1].exchange == ExchangeId::Binance
        })
        .expect("Must detect Hotcoin Spot flash wick against Binance Primary Anchor");

    let inst = engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "inst-bn-hotcoin-sniper".to_string(),
                name: "Binance Primary -> Hotcoin Sniper".to_string(),
                archetype: StrategyArchetype::DislocationWickSniper,
                stage: InstanceLifecycleStage::ShadowPaper,
                enabled: true,
                allocated_capital_usd: dec!(8000),
                symbols: vec!["SOL/USDT".to_string()],
                account_ids: Vec::new(),
                primary_account_id: Some("bn-main".to_string()),
                target_account_ids: vec!["hotcoin-main".to_string()],
                depth_tier: DepthTier::L2Top5,
                min_net_spread_bps: dec!(100.0),
                order_notional_usd: dec!(500),
                maker_timeout_ms: 0,
                twap_slice_usd: dec!(500),
                max_breakeven_days: dec!(0.5),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: dec!(90.0),
                ..Default::default()
            },
            None,
        )
        .unwrap();
    assert!(inst.matches_opportunity(hotcoin_wick, Some(&engine.account_registry)));

    // 3. 工作节点上报 Hotcoin RTT 时租约保留 Hotcoin；旧版三所节点自动过滤扩展枚举防反序列化报错
    let legacy_sync = engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-legacy-3ex".to_string(),
                hostname: "legacy".to_string(),
                region: "ap-southeast-1".to_string(),
                zone: "az1".to_string(),
                listen_addr: "127.0.0.1:9191".to_string(),
                worker_shards: 2,
                venue_latencies: vec![VenueLatencyProbe {
                    exchange: ExchangeId::Binance,
                    rtt_ms: 5,
                }],
                tags: vec![],
                binary_version: "4.0.0".to_string(),
            },
            &engine,
        )
        .unwrap();
    assert!(legacy_sync
        .assigned_leases
        .iter()
        .all(|l| !l.allowed_exchanges.contains(&ExchangeId::Hotcoin)));
}

#[test]
fn test_clean_production_default_zero_fake_data_and_wallet_parsers() {
    use arb_control_plane::config::FeedMode;
    use arb_control_plane::execution::live::{
        parse_astralx_balances, parse_binance_futures_balances, parse_binance_spot_balances,
        parse_bybit_balances, parse_hotcoin_balances, parse_okx_balances,
    };
    use std::collections::HashMap;

    // 1. 验证生产默认配置严格为真实数据模式：Live 行情、无演示种子、零虚拟资金
    let prod_cfg = SystemConfig::default();
    assert_eq!(prod_cfg.feed_mode, FeedMode::Live);
    assert!(!prod_cfg.seed_demo_data);
    assert_eq!(prod_cfg.paper.initial_usdt, Decimal::ZERO);
    assert_eq!(prod_cfg.paper.initial_btc, Decimal::ZERO);
    assert_eq!(prod_cfg.paper.initial_eth, Decimal::ZERO);
    assert_eq!(prod_cfg.paper.initial_sol, Decimal::ZERO);

    let engine = ArbitrageEngine::new(prod_cfg);
    let snap = engine.dashboard_snapshot();
    assert_eq!(snap.treasury.total_protected_nav_usd, Decimal::ZERO);
    assert_eq!(snap.treasury.wallet_equity_usd, Decimal::ZERO);
    assert!(snap.wallets.is_empty());
    assert!(snap.accounts.is_empty());
    assert!(snap.rules.is_empty());
    assert!(snap.instances.is_empty());
    assert_eq!(snap.alpha_decay.survival_rate_50ms_pct, Decimal::ZERO);
    assert_eq!(snap.risk.current_volatility_bps_per_sec, Decimal::ZERO);

    // 2. 验证五大交易所真实钱包 JSON 解析器与组合净值汇总
    let mut bn_map = HashMap::new();
    parse_binance_spot_balances(
        &json!({ "balances": [{ "asset": "USDT", "free": "1200.50", "locked": "49.50" }, { "asset": "BTC", "free": "0", "locked": "0" }] }),
        &mut bn_map,
    );
    parse_binance_futures_balances(
        &json!([{ "asset": "USDT", "balance": "300.00", "crossUnPnl": "12.25" }]),
        &mut bn_map,
    );
    assert_eq!(bn_map.get("USDT").copied(), Some(dec!(1562.25)));
    assert!(!bn_map.contains_key("BTC"));

    let okx_map = parse_okx_balances(&json!({
        "code": "0",
        "data": [{ "details": [{ "ccy": "USDT", "eq": "850.75", "cashBal": "800.00" }] }]
    }))
    .unwrap();
    assert_eq!(okx_map.get("USDT").copied(), Some(dec!(850.75)));

    let bybit_map = parse_bybit_balances(&json!({
        "retCode": 0,
        "result": { "list": [{ "coin": [{ "coin": "USDT", "equity": "420.10", "walletBalance": "420.10" }] }] }
    }))
    .unwrap();
    assert_eq!(bybit_map.get("USDT").copied(), Some(dec!(420.10)));

    let astralx_map = parse_astralx_balances(&json!({
        "code": 0,
        "data": { "balances": [{ "asset": "USDT", "free": "199.90", "locked": "0.10" }] }
    }))
    .unwrap();
    assert_eq!(astralx_map.get("USDT").copied(), Some(dec!(200.00)));

    let hotcoin_map = parse_hotcoin_balances(&json!({
        "code": 200,
        "data": { "wallet": [{ "shortName": "USDT", "free": "310.40", "frozen": "19.60" }] }
    }))
    .unwrap();
    assert_eq!(hotcoin_map.get("USDT").copied(), Some(dec!(330.00)));

    engine
        .portfolio
        .replace_exchange_spot_balances(ExchangeId::Hotcoin, hotcoin_map);
    let updated_snap = engine.dashboard_snapshot();
    assert_eq!(updated_snap.treasury.total_protected_nav_usd, dec!(330.00));
}

#[tokio::test]
async fn test_runtime_diagnostics_stale_book_rejection_dedup_and_hotcoin_tuple_funding() {
    use arb_control_plane::market::hotcoin::{parse_hotcoin_ws_frame, ParsedHotcoinWsFrame};
    use arb_control_plane::rules::{
        InstanceLifecycleStage, StrategyArchetype, StrategyInstance,
    };
    use arb_control_plane::subscription::DepthTier;
    use arb_control_plane::types::{
        ArbitrageOpportunity, PlannedLeg, Side, VenueLatencyProbe, WorkerRegisterRequest,
        WorkerTelemetryPushRequest,
    };
    use std::sync::atomic::AtomicU64;

    let now = Utc::now().timestamp_millis();
    let cfg = SystemConfig::paper_sandbox_default();

    // 1. 陈旧盘口防假信号校验：Bybit Simulated 盘口滞后 62.5 分钟（>62m）时，即使与 Binance 存在巨大表面价差也绝不产生虚假套利机会
    let store = MarketStore::new();
    store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95000), dec!(2.0))],
        vec![(dec!(95010), dec!(2.0))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Bybit,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95800), dec!(2.0))],
        vec![(dec!(95810), dec!(2.0))],
        now - 3_750_000,
    ));
    let spatial = SpatialArbitrageStrategy::new(cfg.strategies.spatial.clone());
    let stale_opps = spatial.evaluate(&store, &cfg.exchanges, now);
    assert!(
        stale_opps.is_empty(),
        "超过 62m 的陈旧 Simulated 盘口必须被策略层直接拦截，严禁产生假套利信号"
    );

    // 2. Hotcoin 永续实盘二维数组资金费率帧解析
    let seq = AtomicU64::new(1);
    let syms = vec!["BTC/USDT".to_string()];
    let raw_tuple_frame = r#"{"data":[["btcusdt","96200.50","96198.10","0.000125","0.000100",4374272,"0","1000","1000"]]}"#;
    match parse_hotcoin_ws_frame(raw_tuple_frame, &syms, InstrumentType::Perp, &seq) {
        Some(ParsedHotcoinWsFrame::Funding(items)) => {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].symbol, "BTC/USDT");
            assert_eq!(items[0].funding_rate, dec!(0.000125));
            assert_eq!(items[0].mark_price, Some(dec!(96200.50)));
        }
        other => panic!("Expected Hotcoin tuple funding items, got {:?}", other),
    }

    // 3. 分布式信号去重、ShadowPaper 试跑信号归因计数与运行期健康诊断接口
    let engine = ArbitrageEngine::new(cfg);
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "inst-shadow-dedup-test".to_string(),
                name: "Shadow Dedup Test".to_string(),
                archetype: StrategyArchetype::SpatialTakerTaker,
                stage: InstanceLifecycleStage::ShadowPaper,
                enabled: true,
                allocated_capital_usd: Decimal::ZERO,
                symbols: vec!["BTC/USDT".to_string()],
                account_ids: vec!["bn-main".to_string(), "okx-uta-01".to_string()],
                primary_account_id: Some("bn-main".to_string()),
                target_account_ids: vec!["okx-uta-01".to_string()],
                depth_tier: DepthTier::Bbo,
                min_net_spread_bps: dec!(4.0),
                order_notional_usd: dec!(1000),
                maker_timeout_ms: 0,
                twap_slice_usd: dec!(1000),
                max_breakeven_days: dec!(2.0),
                daily_fee_budget_usd: Decimal::ZERO,
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: Decimal::ZERO,
                ..Default::default()
            },
            None,
        )
        .unwrap();

    let reg_sync = engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-diag-01".to_string(),
                hostname: "sg-01".to_string(),
                region: "ap-southeast-1".to_string(),
                zone: "az1".to_string(),
                listen_addr: "127.0.0.1:9091".to_string(),
                worker_shards: 2,
                venue_latencies: vec![
                    VenueLatencyProbe {
                        exchange: ExchangeId::Binance,
                        rtt_ms: 8,
                    },
                    VenueLatencyProbe {
                        exchange: ExchangeId::Okx,
                        rtt_ms: 3,
                    },
                ],
                tags: vec![],
                binary_version: "4.0.0".to_string(),
            },
            &engine,
        )
        .unwrap();

    let mut burst_opps = Vec::new();
    for _ in 0..8 {
        burst_opps.push(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: uuid::Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: arb_control_plane::types::AlgorithmId::SpatialTakerTaker,
            route_key: "spatial:BTC/USDT:binance:okx".to_string(),
            summary: "Buy Binance / Sell OKX".to_string(),
            raw_spread_bps: dec!(22.5),
            estimated_cost_bps: dec!(17.5),
            factor_score_bps: dec!(5.0),
            edge_estimate: None,
            notional_usd: dec!(1000),
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "BTC/USDT".to_string(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    expected_price: dec!(95000),
                    quantity: dec!(0.01),
                    client_order_id: None,
                    reduce_only: false,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Okx,
                    symbol: "BTC/USDT".to_string(),
                    instrument: InstrumentType::Spot,
                    side: Side::Sell,
                    expected_price: dec!(95220),
                    quantity: dec!(0.01),
                    client_order_id: None,
                    reduce_only: false,
                },
            ],
            detected_at_ms: now,
            intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        });
    }

    let ack = engine.fleet.ingest_worker_telemetry(
        WorkerTelemetryPushRequest {
            node_id: "worker-diag-01".to_string(),
            node_lease_epoch: reg_sync.node_lease_epoch,
            opportunities: burst_opps,
            executions: vec![],
            realized_pnl_usd: Decimal::ZERO,
            current_exposure_usd: Decimal::ZERO,
            processed_ticks_total: 500,
            active_ws_streams: 12,
            command_acks: Vec::new(),
        },
        &engine,
    );
    assert!(ack.ok);

    let snap = engine.dashboard_snapshot();
    assert_eq!(
        snap.stats.opportunities_detected, 1,
        "1.5s 窗口内相同路由同价差的 8 条重复 Tick 必须去重合并为 1 条有效信号"
    );
    let updated_inst = snap
        .instances
        .iter()
        .find(|i| i.instance_id == "inst-shadow-dedup-test")
        .unwrap();
    assert_eq!(
        updated_inst.shadow_signals_count, 1,
        "ShadowPaper 策略试跑信号计数必须准确累加"
    );

    // 4. 验证行情鉴权错误、系统性能指标、系统错误环形缓冲区与 /api/health/diagnostics 自检端点
    engine
        .store
        .record_feed_error(ExchangeId::Astralx, "Spot WS: HTTP 401 Unauthorized");
    let vh = engine.store.venue_health(&[ExchangeId::Astralx]);
    let ast_vh = vh
        .iter()
        .find(|v| v.exchange == ExchangeId::Astralx)
        .unwrap();
    assert_eq!(ast_vh.status, "AUTH_REQUIRED");

    engine
        .observability
        .record_http_response("POST", "/api/admin/instances", 500, 1_850);
    engine
        .observability
        .record_db_error("wal_batch_commit", "simulated connection reset");

    let app = build_router(engine.clone());
    let res = app
        .oneshot(
            Request::builder()
                .uri("/api/health/diagnostics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body_bytes = to_bytes(res.into_body(), 65536).await.unwrap();
    let diag_json: Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(diag_json["online_workers"].as_u64(), Some(1));
    assert!(diag_json["venue_health"].is_array());
    assert!(
        diag_json["host_performance"]["cpu_cores"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );
    assert_eq!(
        diag_json["pipeline_performance"]["http_slow_requests_total"].as_u64(),
        Some(1)
    );
    assert_eq!(
        diag_json["error_summary"]["http_5xx_total"].as_u64(),
        Some(1)
    );
    assert_eq!(
        diag_json["error_summary"]["db_errors_total"].as_u64(),
        Some(1)
    );
    assert_eq!(
        diag_json["error_summary"]["recent_errors"]
            .as_array()
            .map(Vec::len),
        Some(2)
    );
    assert_eq!(diag_json["overall_status"].as_str(), Some("critical"));

    let prom = engine.export_prometheus_metrics();
    assert!(prom.contains("arbitrage_host_cpu_load_1m"));
    assert!(prom.contains("arbitrage_system_errors_total{category=\"http_5xx\"} 1"));
    assert!(prom.contains("arbitrage_system_errors_total{category=\"database\"} 1"));
}

#[test]
fn test_astralx_single_api_key_masked_status_preserve_and_clear_credentials() {
    use arb_control_plane::accounts::{
        AccountEnvironment, AccountMarginMode, UpsertAccountPayload,
    };

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());

    // 1. AstralX Mainnet only requires a single API Key (no API Secret / Passphrase needed)
    let created = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "astralx-single-key-01".to_string(),
            label: "AstralX 单密钥实盘账户".to_string(),
            exchange: ExchangeId::Astralx,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::UnifiedTradingAccount,
            vip_tier: "VIP1".to_string(),
            spot_maker_bps: dec!(2.0),
            spot_taker_bps: dec!(5.0),
            perp_maker_bps: dec!(1.5),
            perp_taker_bps: dec!(5.0),
            platform_token_fee_discount: false,
            max_orders_per_sec: 20,
            rest_weight_per_min: 1200,
            raw_api_key: Some("ASTX_SINGLE_KEY_987654321".to_string()),
            raw_api_secret: None,
            raw_passphrase: None,
            clear_credentials: false,
        })
        .expect("AstralX single-key Mainnet upsert should succeed");
    assert!(created.has_api_key);
    assert!(!created.has_api_secret);
    assert!(!created.has_passphrase);
    assert!(created.has_api_credentials());
    assert!(!created.api_key_masked.is_empty());

    // Default-Closed: 未通过在线鉴权前严禁装入运行时 CredentialVault
    assert!(created.last_verify_outcome.is_none());
    engine.sync_registry_credentials_to_vault();
    assert!(
        engine.credential_vault.get().astralx_key.is_none(),
        "Unverified Mainnet account MUST stay Default-Closed and never enter CredentialVault"
    );

    // 通过在线鉴权后方可装入运行时 CredentialVault
    engine.account_registry.record_credential_verify_report(
        &created,
        Utc::now().timestamp_millis(),
        &arb_control_plane::execution::live::CredentialVerifyReport {
            exchange: ExchangeId::Astralx,
            environment: "mainnet".to_string(),
            outcome: arb_control_plane::execution::live::CredentialVerifyOutcome::Verified,
            authenticated: true,
            spot_ready: true,
            perp_ready: true,
            latency_ms: 1,
            balance_summary: String::new(),
            balances: std::collections::HashMap::new(),
            summary: "ok".to_string(),
            detail: String::new(),
            detected_fees: None,
        },
    );
    engine.sync_registry_credentials_to_vault();
    assert_eq!(
        engine.credential_vault.get().astralx_key.as_deref(),
        Some("ASTX_SINGLE_KEY_987654321")
    );
    assert!(engine.credential_vault.masked_status().astralx_configured);

    // 2. Editing non-key fields with blank key inputs preserves the existing encrypted key
    let preserved = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "astralx-single-key-01".to_string(),
            label: "AstralX 改名后保留原密钥".to_string(),
            exchange: ExchangeId::Astralx,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::UnifiedTradingAccount,
            vip_tier: "VIP2".to_string(),
            spot_maker_bps: dec!(1.5),
            spot_taker_bps: dec!(4.0),
            perp_maker_bps: dec!(1.0),
            perp_taker_bps: dec!(4.0),
            platform_token_fee_discount: false,
            max_orders_per_sec: 20,
            rest_weight_per_min: 1200,
            raw_api_key: None,
            raw_api_secret: None,
            raw_passphrase: None,
            clear_credentials: false,
        })
        .expect("Blank credential fields should preserve existing AstralX key");
    assert!(preserved.has_api_key);
    assert_eq!(preserved.api_key_masked, created.api_key_masked);
    let (dec_k, dec_s, _) = engine
        .account_registry
        .decrypt_credentials("astralx-single-key-01")
        .unwrap();
    assert_eq!(dec_k, "ASTX_SINGLE_KEY_987654321");
    assert_eq!(dec_s, "");

    // 3. Clearing credentials while staying on Mainnet triggers safety guard
    let rejected = engine.account_registry.upsert(UpsertAccountPayload {
        account_id: "astralx-single-key-01".to_string(),
        label: "AstralX 实盘禁空密钥".to_string(),
        exchange: ExchangeId::Astralx,
        enabled: true,
        environment: AccountEnvironment::Mainnet,
        margin_mode: AccountMarginMode::UnifiedTradingAccount,
        vip_tier: "VIP2".to_string(),
        spot_maker_bps: dec!(1.5),
        spot_taker_bps: dec!(4.0),
        perp_maker_bps: dec!(1.0),
        perp_taker_bps: dec!(4.0),
        platform_token_fee_discount: false,
        max_orders_per_sec: 20,
        rest_weight_per_min: 1200,
        raw_api_key: None,
        raw_api_secret: None,
        raw_passphrase: None,
        clear_credentials: true,
    });
    assert!(rejected.is_err());

    // 4. Switching to LocalPaper with clear_credentials=true wipes the saved key & runtime vault
    let cleared = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "astralx-single-key-01".to_string(),
            label: "AstralX 已清空密钥切回模拟".to_string(),
            exchange: ExchangeId::Astralx,
            enabled: true,
            environment: AccountEnvironment::LocalPaper,
            margin_mode: AccountMarginMode::UnifiedTradingAccount,
            vip_tier: "VIP2".to_string(),
            spot_maker_bps: dec!(1.5),
            spot_taker_bps: dec!(4.0),
            perp_maker_bps: dec!(1.0),
            perp_taker_bps: dec!(4.0),
            platform_token_fee_discount: false,
            max_orders_per_sec: 20,
            rest_weight_per_min: 1200,
            raw_api_key: None,
            raw_api_secret: None,
            raw_passphrase: None,
            clear_credentials: true,
        })
        .expect("Clearing credentials on LocalPaper should succeed");
    assert!(!cleared.has_api_key);
    assert_eq!(cleared.api_key_masked, "");
    engine.sync_registry_credentials_to_vault();
    if std::env::var("ASTRALX_API_KEY").map_or(true, |v| v.trim().is_empty()) {
        assert!(engine.credential_vault.get().astralx_key.is_none());
    }
}

#[test]
fn test_catalog_snapshot_persistence_unlisted_pair_filtering_and_aggregated_matrix() {
    use arb_control_plane::catalog::{
        CatalogFilterQuery, InstrumentCatalog, InstrumentSpec, PersistedVenueCatalog,
        VenueCatalogSyncStatus,
    };
    use arb_control_plane::persistence::RelationalStore;
    use arb_control_plane::types::AssetWalletStatus;
    use std::collections::HashSet;

    let tmp_dir = std::env::temp_dir().join(format!("arb_cat_snap_{}", uuid::Uuid::new_v4()));
    let db = RelationalStore::open(Some(&tmp_dir)).expect("open temp sqlite");

    // Persist a synced Binance catalog containing PEPE/USDT Spot+Perp (not in builtin 12) and excluding FDUSD/USDT Perp
    let snap = PersistedVenueCatalog {
        exchange: ExchangeId::Binance,
        status: VenueCatalogSyncStatus {
            exchange: ExchangeId::Binance,
            synced: true,
            last_sync_ms: 1796929000000,
            spot_pairs_count: 2,
            perp_pairs_count: 1,
            coins_count: 3,
            wallet_auth_synced: true,
            sync_source: "binance_rest+sapi_capital".to_string(),
            last_error: None,
        },
        specs: vec![
            InstrumentSpec {
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Spot,
                base_asset: "BTC".to_string(),
                quote_asset: "USDT".to_string(),
                price_tick: dec!(0.01),
                qty_step: dec!(0.00001),
                min_qty: dec!(0.00001),
                min_notional_usd: dec!(5),
                contract_multiplier: dec!(1),
                funding_interval_hours: 8,
                deposit_enabled: true,
                withdraw_enabled: true,
                quote_deposit_enabled: true,
                quote_withdraw_enabled: true,
            },
            InstrumentSpec {
                exchange: ExchangeId::Binance,
                symbol: "PEPE/USDT".to_string(),
                instrument: InstrumentType::Spot,
                base_asset: "PEPE".to_string(),
                quote_asset: "USDT".to_string(),
                price_tick: dec!(0.00000001),
                qty_step: dec!(1),
                min_qty: dec!(1),
                min_notional_usd: dec!(5),
                contract_multiplier: dec!(1),
                funding_interval_hours: 8,
                deposit_enabled: true,
                withdraw_enabled: false,
                quote_deposit_enabled: true,
                quote_withdraw_enabled: true,
            },
            InstrumentSpec {
                exchange: ExchangeId::Binance,
                symbol: "PEPE/USDT".to_string(),
                instrument: InstrumentType::Perp,
                base_asset: "PEPE".to_string(),
                quote_asset: "USDT".to_string(),
                price_tick: dec!(0.0000001),
                qty_step: dec!(100),
                min_qty: dec!(100),
                min_notional_usd: dec!(5),
                contract_multiplier: dec!(1),
                funding_interval_hours: 8,
                deposit_enabled: true,
                withdraw_enabled: false,
                quote_deposit_enabled: true,
                quote_withdraw_enabled: true,
            },
        ],
        wallets: vec![
            AssetWalletStatus {
                exchange: ExchangeId::Binance,
                asset: "USDT".to_string(),
                deposit_enabled: true,
                withdraw_enabled: true,
                open_chains: vec!["TRC20".to_string(), "ARBITRUM".to_string()],
            },
            AssetWalletStatus {
                exchange: ExchangeId::Binance,
                asset: "BTC".to_string(),
                deposit_enabled: true,
                withdraw_enabled: true,
                open_chains: vec!["BTC".to_string()],
            },
            AssetWalletStatus {
                exchange: ExchangeId::Binance,
                asset: "PEPE".to_string(),
                deposit_enabled: true,
                withdraw_enabled: false,
                open_chains: vec![],
            },
        ],
        unlisted_symbols: vec![],
    };
    db.upsert_catalog_snapshot_json(
        "binance",
        1796929000000,
        &serde_json::to_string(&snap).unwrap(),
    )
    .unwrap();

    // Cold-boot InstrumentCatalog from DB and verify synced pairs, unlisted filtering & AstralX mark_pair_unlisted persistence
    let cat = InstrumentCatalog::new_with_db(Some(db.clone()));
    assert!(cat.is_pair_listed(ExchangeId::Binance, "PEPE/USDT", InstrumentType::Spot));
    assert!(cat.is_pair_listed(ExchangeId::Binance, "PEPE/USDT", InstrumentType::Perp));
    assert!(!cat.is_pair_listed(ExchangeId::Binance, "ETH/BTC", InstrumentType::Spot));
    assert_eq!(
        cat.filter_listed_symbols(
            ExchangeId::Binance,
            &["PEPE/USDT".to_string(), "ETH/BTC".to_string()],
            InstrumentType::Spot
        ),
        vec!["PEPE/USDT".to_string()]
    );
    assert!(!cat.is_asset_withdraw_enabled(ExchangeId::Binance, "PEPE"));

    cat.mark_pair_unlisted(ExchangeId::Astralx, "ETH/BTC", InstrumentType::Spot);
    let cold_cat = InstrumentCatalog::new_with_db(Some(db));
    assert!(!cold_cat.is_pair_listed(ExchangeId::Astralx, "ETH/BTC", InstrumentType::Spot));

    let (matched_cnt, agg) = cold_cat.query_aggregated_pairs(
        &CatalogFilterQuery {
            keyword: Some("PEPE".to_string()),
            min_venues: 1,
            limit: 20,
            ..Default::default()
        },
        &HashSet::new(),
    );
    assert_eq!(matched_cnt, 1);
    assert_eq!(agg[0].symbol, "PEPE/USDT");
    assert_eq!(agg[0].spot_exchanges, vec![ExchangeId::Binance]);

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn test_opportunity_persistence_recovery_and_security_audit_hardening() {
    use arb_control_plane::persistence::cloud_sql::{
        format_pg_opportunity_partition_ddl, opportunity_utc_day_bucket, MS_PER_UTC_DAY,
    };
    use arb_control_plane::persistence::ConfigManager;

    let sample_bucket = opportunity_utc_day_bucket(1_796_947_200_000);
    let (part_name, part_ddl) = format_pg_opportunity_partition_ddl(sample_bucket);
    assert!(part_name.starts_with("arb_v7_opportunities_p20"));
    assert!(part_ddl.contains("PARTITION OF arb_v7_opportunities FOR VALUES FROM"));
    assert!(part_ddl.contains(&(sample_bucket * MS_PER_UTC_DAY).to_string()));

    let tmp_dir = std::env::temp_dir().join(format!("arb_opp_sec_test_{}", uuid::Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&tmp_dir);
    let saved_opp_id = uuid::Uuid::new_v4();
    let now_ms = Utc::now().timestamp_millis();

    // 1. Boot #1: ingest opportunity -> verify persisted to relational store & alert secrets masked
    {
        let cfg_mgr = ConfigManager::new(SystemConfig::paper_sandbox_default(), Some(&tmp_dir));
        let engine = ArbitrageEngine::try_new_with_persistence(cfg_mgr, Some(&tmp_dir)).unwrap();
        let opp = arb_control_plane::types::ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: saved_opp_id,
            strategy: StrategyKind::Spatial,
            algorithm: arb_control_plane::types::AlgorithmId::SpatialTakerTaker,
            route_key: "spatial:binance->okx:BTC/USDT".to_string(),
            summary: "Buy Binance 95000 -> Sell OKX 95120".to_string(),
            raw_spread_bps: dec!(12.6),
            estimated_cost_bps: dec!(8.0),
            factor_score_bps: dec!(4.6),
            edge_estimate: None,
            notional_usd: dec!(1500),
            annualized_yield_pct: None,
            legs: vec![arb_control_plane::types::PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Spot,
                side: arb_control_plane::types::Side::Buy,
                expected_price: dec!(95000),
                quantity: dec!(0.015),
                client_order_id: None,
                reduce_only: false,
            }],
            detected_at_ms: now_ms,
            intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        assert!(engine.ingest_remote_opportunity(opp));
        assert_eq!(engine.dashboard_snapshot().stats.opportunities_detected, 1);

        let app = build_router(engine.clone());
        let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;
        let trader_auth = login_bearer(&app, "/api/auth/login", "trader", "trader123").await;

        // H-02 & M-03: QuantOperator blocked from /api/admin/users, /api/admin/config/exchanges, /api/admin/config/alerts
        for (method, uri, body) in [
            ("GET", "/api/admin/users", String::new()),
            (
                "PUT",
                "/api/admin/config/alerts",
                serde_json::to_string(&engine.config_mgr.get().alerts).unwrap(),
            ),
        ] {
            let blocked = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("content-type", "application/json")
                        .header("authorization", &trader_auth)
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(blocked.status(), StatusCode::FORBIDDEN);
        }

        // H-02 SSRF Guard: cloud metadata / loopback webhook rejected with 400 Bad Request
        let mut ssrf_alerts = engine.config_mgr.get().alerts;
        ssrf_alerts.feishu_webhook_url = "https://169.254.169.254/latest/meta-data/".to_string();
        let ssrf_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/admin/config/alerts")
                    .header("content-type", "application/json")
                    .header("authorization", &admin_auth)
                    .body(Body::from(serde_json::to_string(&ssrf_alerts).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ssrf_res.status(), StatusCode::BAD_REQUEST);

        // M-01: Valid official webhook & Telegram bot token masked in GET /api/admin/config and preserved on masked re-save
        let mut good_alerts = engine.config_mgr.get().alerts;
        good_alerts.feishu_webhook_url =
            "https://open.feishu.cn/open-apis/bot/v2/hook/secret987654321".to_string();
        good_alerts.telegram_bot_token = "88990011:AAH_SECRET_TELEGRAM_TOKEN_XYZ".to_string();
        let save_alerts_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/admin/config/alerts")
                    .header("content-type", "application/json")
                    .header("authorization", &admin_auth)
                    .body(Body::from(serde_json::to_string(&good_alerts).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(save_alerts_res.status(), StatusCode::OK);

        let cfg_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/admin/config")
                    .header("authorization", &trader_auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let cfg_text =
            String::from_utf8(to_bytes(cfg_res.into_body(), 65536).await.unwrap().to_vec())
                .unwrap();
        assert!(!cfg_text.contains("secret987654321"));
        assert!(!cfg_text.contains("AAH_SECRET_TELEGRAM_TOKEN_XYZ"));
        assert!(cfg_text.contains("****"));

        // Re-saving echoed masked alerts payload MUST preserve the real stored bot token & webhook
        let cfg_json: Value = serde_json::from_str(&cfg_text).unwrap();
        let masked_alerts = cfg_json["config"]["alerts"].clone();
        let resave_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/admin/config/alerts")
                    .header("content-type", "application/json")
                    .header("authorization", &admin_auth)
                    .body(Body::from(masked_alerts.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resave_res.status(), StatusCode::OK);
        assert_eq!(
            engine.config_mgr.get().alerts.telegram_bot_token,
            "88990011:AAH_SECRET_TELEGRAM_TOKEN_XYZ"
        );

        // M-04: Attacker locking out `admin` from IP 203.0.113.99 MUST NOT lock out real admin from IP 198.51.100.8
        for _ in 0..5 {
            let _ = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/auth/login")
                        .header("content-type", "application/json")
                        .header("x-forwarded-for", "203.0.113.99")
                        .body(Body::from(
                            json!({ "username": "admin", "password": "wrong" }).to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
        }
        let attacker_locked = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/auth/login")
                    .header("content-type", "application/json")
                    .header("x-forwarded-for", "203.0.113.99")
                    .body(Body::from(
                        json!({ "username": "admin", "password": "admin123" }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(attacker_locked.status(), StatusCode::TOO_MANY_REQUESTS);

        let real_admin_ok = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/auth/login")
                    .header("content-type", "application/json")
                    .header("x-forwarded-for", "198.51.100.8")
                    .body(Body::from(
                        json!({ "username": "admin", "password": "admin123" }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(real_admin_ok.status(), StatusCode::OK);

        // M-05: Ephemeral single-use WS ticket works once and rejects replay
        let tkt_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/auth/ws-ticket")
                    .header("authorization", &admin_auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tkt_res.status(), StatusCode::OK);
        let tkt_val: Value =
            serde_json::from_slice(&to_bytes(tkt_res.into_body(), 4096).await.unwrap()).unwrap();
        let raw_tkt = tkt_val["ticket"].as_str().unwrap();
        assert!(engine.rbac.resolve_session(Some(raw_tkt)).is_some());
        assert!(engine.rbac.resolve_session(Some(raw_tkt)).is_none());
    }

    // 2. Boot #2: verify persisted opportunity, count & runtime config survive cold restart
    {
        let raw_toml = std::fs::read_to_string(tmp_dir.join("runtime_config.toml")).unwrap();
        let reloaded_cfg: SystemConfig = toml::from_str(&raw_toml).unwrap();
        let cfg_mgr2 = ConfigManager::new(reloaded_cfg, Some(&tmp_dir));
        let engine2 = ArbitrageEngine::try_new_with_persistence(cfg_mgr2, Some(&tmp_dir)).unwrap();
        let snap2 = engine2.dashboard_snapshot();
        assert_eq!(snap2.stats.opportunities_detected, 1);
        assert_eq!(snap2.recent_opportunities.len(), 1);
        assert_eq!(snap2.recent_opportunities[0].id, saved_opp_id);
        assert_eq!(
            engine2.config_mgr.get().alerts.telegram_bot_token,
            "88990011:AAH_SECRET_TELEGRAM_TOKEN_XYZ"
        );
        // Verify 14-day retention maintenance keeps recent opportunities intact and prunes expired (>14d) entries
        let expired_opp = arb_control_plane::types::ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: uuid::Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: arb_control_plane::types::AlgorithmId::SpatialTakerTaker,
            route_key: "spatial:okx->bybit:ETH/USDT".to_string(),
            summary: "Expired 20d old opp".to_string(),
            raw_spread_bps: dec!(10.0),
            estimated_cost_bps: dec!(6.0),
            factor_score_bps: dec!(4.0),
            edge_estimate: None,
            notional_usd: dec!(1000),
            annualized_yield_pct: None,
            legs: Vec::new(),
            detected_at_ms: now_ms - 20 * MS_PER_UTC_DAY,
            intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        engine2.db.insert_opportunity(&expired_opp).unwrap();
        assert_eq!(engine2.db.count_opportunities().unwrap(), 2);
        let pruned = engine2
            .db
            .maintain_opportunity_retention_async()
            .await
            .unwrap();
        assert_eq!(pruned, 1);
        assert_eq!(engine2.db.count_opportunities().unwrap(), 1);
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn test_nine_algorithm_leaderboard_hydration_and_observation_matrix_deployment() {
    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use arb_control_plane::engine::classify_opportunity_algorithm_key;
    use arb_control_plane::persistence::ConfigManager;
    use arb_control_plane::types::{ArbitrageOpportunity, PlannedLeg, Side};
    use arb_control_plane::web::build_router;
    use serde_json::{json, Value};
    use tower::ServiceExt;

    SpatialArbitrageStrategy::dynamic().clear_spread_history();
    let tmp_dir = std::env::temp_dir().join(format!("arb_algo_obs_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let now_ms = Utc::now().timestamp_millis();

    let mk_opp = |rk: &str,
                  strat: StrategyKind,
                  algorithm: arb_types::AlgorithmId,
                  sym: &str,
                  bps: Decimal| ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: uuid::Uuid::new_v4(),
        strategy: strat,
        algorithm,
        route_key: rk.to_string(),
        summary: format!("{} test signal", rk),
        raw_spread_bps: bps + dec!(10.0),
        estimated_cost_bps: dec!(10.0),
        factor_score_bps: bps,
        edge_estimate: None,
        notional_usd: dec!(1000),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Binance,
            symbol: sym.to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: dec!(100),
            quantity: dec!(10),
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: now_ms,
        intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };

    // 1. Ingest diverse algorithm signals, verify per-algorithm leaderboard ranking & observation matrix API
    {
        let cfg = SystemConfig::paper_sandbox_default();
        let cfg_mgr = ConfigManager::new(cfg, Some(&tmp_dir));
        let engine = ArbitrageEngine::try_new_with_persistence(cfg_mgr, Some(&tmp_dir)).unwrap();

        let o1 = mk_opp(
            "cross_funding:ARB/USDT:bybit:hotcoin",
            StrategyKind::FundingRate,
            arb_types::AlgorithmId::CrossPerpFundingArb,
            "ARB/USDT",
            dec!(14.5),
        );
        let o2 = mk_opp(
            "cross_funding:SUI/USDT:okx:hotcoin",
            StrategyKind::FundingRate,
            arb_types::AlgorithmId::CrossPerpFundingArb,
            "SUI/USDT",
            dec!(18.5),
        );
        let o3 = mk_opp(
            "perp_spatial:DOGE/USDT:binance:hotcoin",
            StrategyKind::Spatial,
            arb_types::AlgorithmId::PerpSpatialTaker,
            "DOGE/USDT",
            dec!(6.2),
        );
        let o4 = mk_opp(
            "maker_taker:XRP/USDT:astralx:binance",
            StrategyKind::Spatial,
            arb_types::AlgorithmId::SpatialMakerTaker,
            "XRP/USDT",
            dec!(4.8),
        );
        let o5 = mk_opp(
            "stable_bridge:binance:USDT-USDC-SOL:fwd",
            StrategyKind::Triangular,
            arb_types::AlgorithmId::StablecoinBridgeFx,
            "USDC/USDT",
            dec!(2.4),
        );
        assert_eq!(classify_opportunity_algorithm_key(&o1), "cross_funding");
        assert_eq!(classify_opportunity_algorithm_key(&o3), "perp_spatial");
        assert_eq!(classify_opportunity_algorithm_key(&o4), "maker_taker");
        assert_eq!(classify_opportunity_algorithm_key(&o5), "stable_bridge");

        for opp in [o1, o2, o3, o4, o5] {
            assert!(engine.ingest_remote_opportunity(opp));
        }

        let stats = engine.algorithm_opportunity_stats();
        assert_eq!(stats.len(), 24);
        assert_eq!(stats[0].algorithm_key, "cross_funding");
        assert_eq!(stats[0].opportunities_count, 2);
        assert_eq!(stats[0].avg_factor_score_bps, dec!(16.50));

        // Deploy 14-algorithm (9 Arbitrage + 4 Rule Quant + 1 Auto-GBDT) ShadowPaper observation matrix via Admin HTTP API
        let app = build_router(engine.clone());
        let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;
        let dep_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/admin/strategies/deploy-observation-matrix")
                    .header("content-type", "application/json")
                    .header("authorization", &admin_auth)
                    .body(Body::from(json!({ "max_usdt_pairs": 16 }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(dep_res.status(), StatusCode::OK);
        let dep_val: Value =
            serde_json::from_slice(&to_bytes(dep_res.into_body(), 131_072).await.unwrap()).unwrap();
        assert_eq!(dep_val["ok"], true);
        let deployed_ids = dep_val["report"]["observation_instances_deployed"]
            .as_array()
            .unwrap();
        assert_eq!(
            deployed_ids.len(),
            24,
            "All 24 non-VIP arbitrage, ranging-MM, swing-signal, rule-quant & auto-GBDT algorithms must be deployed in ShadowPaper stage"
        );
    }

    // 2. Cold restart: verify per-algorithm leaderboard counts & top ranking hydrate intact from SQLite/PostgreSQL
    {
        let cfg = SystemConfig::paper_sandbox_default();
        let cfg_mgr2 = ConfigManager::new(cfg, Some(&tmp_dir));
        let engine2 = ArbitrageEngine::try_new_with_persistence(cfg_mgr2, Some(&tmp_dir)).unwrap();
        let snap2 = engine2.dashboard_snapshot();
        assert_eq!(snap2.algorithm_stats.len(), 24);
        assert_eq!(snap2.algorithm_stats[0].algorithm_key, "cross_funding");
        assert_eq!(snap2.algorithm_stats[0].opportunities_count, 2);
        assert_eq!(snap2.stats.opportunities_detected, 5);
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn test_warm_latency_sync_astralx_usdt_filter_and_multi_algo_decay_probe() {
    use arb_control_plane::accounts::{
        AccountEnvironment, AccountMarginMode, AccountRegistry, UpsertAccountPayload,
    };
    use arb_control_plane::backtest::{AlphaDecaySample, BacktestAndDecayLab};
    use arb_control_plane::catalog::InstrumentCatalog;
    use arb_control_plane::security::SecretCipher;
    use arb_control_plane::types::{ArbitrageOpportunity, PlannedLeg, Side, StrategyKind};
    use uuid::Uuid;

    // 1. Live Fleet Warm RTT Sync unifies last_rtt_ms, detected_edge_pop, and ONLINE (...ms, drift ...)
    let reg = AccountRegistry::new(SecretCipher::from_env());
    let _ = reg
        .upsert(UpsertAccountPayload {
            account_id: "bn-main".to_string(),
            label: "Binance Master".to_string(),
            exchange: ExchangeId::Binance,
            enabled: true,
            environment: AccountEnvironment::LocalPaper,
            margin_mode: AccountMarginMode::ClassicSplit,
            vip_tier: "VIP0".to_string(),
            spot_maker_bps: dec!(7.5),
            spot_taker_bps: dec!(7.5),
            perp_maker_bps: dec!(2.0),
            perp_taker_bps: dec!(4.0),
            platform_token_fee_discount: true,
            max_orders_per_sec: 20,
            rest_weight_per_min: 1200,
            raw_api_key: None,
            raw_api_secret: None,
            raw_passphrase: None,
            clear_credentials: false,
        })
        .unwrap();
    reg.sync_live_venue_latencies(&[(
        ExchangeId::Binance,
        "ap-southeast-1".to_string(),
        "worker-sg-prod-01".to_string(),
        72,
    )]);
    let synced_bn = reg.get("bn-main").unwrap();
    assert_eq!(synced_bn.last_rtt_ms, Some(72));
    assert_eq!(synced_bn.detected_edge_pop, "worker-sg-prod-01 (72ms)");
    assert_eq!(synced_bn.recommended_region, "ap-southeast-1");
    assert_eq!(synced_bn.region_detect_source, "fleet_rtt");

    // 2. AstralX cold-boot catalog rejects non-USDT cross pairs immediately without 500015 WS probes
    let cat = InstrumentCatalog::new();
    let candidate_pairs = vec![
        "BTC/USDT".to_string(),
        "BCH/USDT".to_string(),
        "USDC/USDT".to_string(),
        "FDUSD/USDT".to_string(),
        "SOL/BTC".to_string(),
        "SOL/ETH".to_string(),
        "SOL/USDC".to_string(),
        "SOL/FDUSD".to_string(),
        "XRP/BTC".to_string(),
    ];
    assert_eq!(
        cat.filter_listed_symbols(ExchangeId::Astralx, &candidate_pairs, InstrumentType::Spot),
        vec![
            "BTC/USDT".to_string(),
            "BCH/USDT".to_string(),
            "USDC/USDT".to_string(),
            "FDUSD/USDT".to_string(),
        ]
    );
    assert!(!cat.is_pair_listed(ExchangeId::Astralx, "SOL/BTC", InstrumentType::Perp));
    assert!(cat.is_pair_listed(ExchangeId::Binance, "SOL/BTC", InstrumentType::Spot));

    // 3. Multi-Algorithm & Perp-Leg 50ms/150ms Alpha Decay Probe accuracy
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();
    // Deliberately make Spot books deeply negative (-50 bps) while Perp books + Funding are profitable
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Bybit,
        symbol: "FIL/USDT".to_string(),
        instrument: InstrumentType::Spot,
        bids: vec![PriceLevel {
            price: dec!(4.980),
            quantity: dec!(500),
        }],
        asks: vec![PriceLevel {
            price: dec!(5.015),
            quantity: dec!(500),
        }],
        timestamp_ms: now,
        sequence: 1,
        source: FeedSource::Simulated,
    });
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Hotcoin,
        symbol: "FIL/USDT".to_string(),
        instrument: InstrumentType::Spot,
        bids: vec![PriceLevel {
            price: dec!(4.990),
            quantity: dec!(500),
        }],
        asks: vec![PriceLevel {
            price: dec!(5.025),
            quantity: dec!(500),
        }],
        timestamp_ms: now,
        sequence: 1,
        source: FeedSource::Simulated,
    });
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Bybit,
        symbol: "FIL/USDT".to_string(),
        instrument: InstrumentType::Perp,
        bids: vec![PriceLevel {
            price: dec!(4.999),
            quantity: dec!(500),
        }],
        asks: vec![PriceLevel {
            price: dec!(5.000),
            quantity: dec!(500),
        }],
        timestamp_ms: now,
        sequence: 2,
        source: FeedSource::Simulated,
    });
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Hotcoin,
        symbol: "FIL/USDT".to_string(),
        instrument: InstrumentType::Perp,
        bids: vec![PriceLevel {
            price: dec!(5.001),
            quantity: dec!(500),
        }],
        asks: vec![PriceLevel {
            price: dec!(5.002),
            quantity: dec!(500),
        }],
        timestamp_ms: now,
        sequence: 2,
        source: FeedSource::Simulated,
    });
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Bybit,
        symbol: "FIL/USDT".to_string(),
        funding_rate: dec!(-0.00025),
        mark_price: dec!(5.0),
        index_price: dec!(5.0),
        next_funding_time_ms: now + 3_600_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hotcoin,
        symbol: "FIL/USDT".to_string(),
        funding_rate: dec!(0.00020),
        mark_price: dec!(5.0),
        index_price: dec!(5.0),
        next_funding_time_ms: now + 3_600_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });

    let cross_funding_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::FundingRate,
        algorithm: arb_control_plane::types::AlgorithmId::CrossPerpFundingArb,
        route_key: "cross_funding:FIL/USDT:bybit:hotcoin".to_string(),
        summary: "FIL/USDT Cross-Perp Carry".to_string(),
        raw_spread_bps: dec!(29.0),
        estimated_cost_bps: dec!(11.0),
        factor_score_bps: dec!(18.0),
        edge_estimate: None,
        notional_usd: dec!(1000),
        annualized_yield_pct: Some(dec!(49.2)),
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Bybit,
                symbol: "FIL/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(5.000),
                quantity: dec!(200),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Hotcoin,
                symbol: "FIL/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(5.001),
                quantity: dec!(200),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now,
            intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
    let cur_net =
        BacktestAndDecayLab::measure_opportunity_current_net_bps(&store, &cross_funding_opp)
            .expect("must evaluate Perp legs & funding diff");
    // single-settlement net edge: diff_8h = +2.0 - (-2.5) = 4.50 bps; amortized fees = 11.0 / 4.5 = 2.4444 bps => 2.06 bps
    assert_eq!(cur_net.round_dp(2), dec!(2.06));

    let lab = BacktestAndDecayLab::new();
    lab.ingest_remote_decay_samples(vec![AlphaDecaySample {
        opportunity_id: cross_funding_opp.id,
        symbol: "FIL/USDT".to_string(),
        route_key: cross_funding_opp.route_key.clone(),
        initial_factor_score_bps: dec!(18.0),
        edge_after_50ms_bps: dec!(17.8),
        edge_after_150ms_bps: dec!(17.5),
        survived_50ms: true,
        timestamp_ms: now,
    }]);
    let summary = lab.decay_summary();
    assert_eq!(summary.total_samples, 1);
    assert_eq!(summary.survival_rate_50ms_pct, dec!(100.0));
}

#[tokio::test]
async fn test_embedded_snappy_parquet_feature_store_and_three_quant_strategies() {
    use arb_control_plane::quant::feature_store::{
        is_safe_parquet_filename, QuantFeatureCollector,
    };
    use arb_control_plane::quant::parquet_writer::inspect_parquet_file_rows;
    use arb_control_plane::quant::strategy::QuantAlphaEngine;
    use arb_control_plane::types::InstrumentType;
    use uuid::Uuid;

    assert!(is_safe_parquet_filename("features_2026-12-11.parquet"));
    assert!(!is_safe_parquet_filename("../etc/passwd"));
    assert!(!is_safe_parquet_filename(
        "features_2026-12-11/../secret.parquet"
    ));

    let tmp_dir = std::env::temp_dir().join(format!("arb_pq_test_{}", Uuid::new_v4()));
    let pq_dir = tmp_dir.join("feature_store");
    let collector = QuantFeatureCollector::new_with_options(pq_dir.clone(), true, 14, 4, 15_000);
    let quant = QuantAlphaEngine::new_with_horizons(15_000, 30_000);
    let store = MarketStore::new();
    let cfg = SystemConfig::paper_sandbox_default();
    let universe = vec![
        "SOL/USDT".to_string(),
        "ETH/USDT".to_string(),
        "BTC/USDT".to_string(),
        "XRP/USDT".to_string(),
    ];
    let base_ts = Utc::now().timestamp_millis() - 1_300_000;

    // 0. Pre-warm 100 hourly stationary OU bars so BTC-neutral slow cross-sectional stat arb (`quant_xs:`) has >= 72h history
    let mut rng_state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next_unit_shock = || -> f64 {
        rng_state = rng_state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let u = ((rng_state >> 33) as f64) / ((u32::MAX as f64) * 0.5) - 1.0;
        u * 0.008
    };
    let mut ou_sol = 0.0f64;
    let mut ou_xrp = 0.0f64;
    let mut ou_eth = 0.0f64;
    let mut ou_btc = 0.0f64;
    let pf_quant_warm = AccountPortfolio::new_paper(&cfg.paper, &cfg.exchanges.enabled_exchanges());
    for h in 0..100i64 {
        let ts = base_ts - (100 - h) * 3_600_000 - 1_200_000;
        ou_sol = 0.88 * ou_sol + next_unit_shock();
        ou_xrp = 0.88 * ou_xrp + next_unit_shock();
        ou_eth = 0.88 * ou_eth + next_unit_shock();
        ou_btc = 0.88 * ou_btc + next_unit_shock() * 0.5;
        let sol_h = Decimal::from_f64_retain(162.0 * (1.0 + ou_sol)).unwrap().round_dp(4);
        let xrp_h = Decimal::from_f64_retain(2.20 * (1.0 + ou_xrp)).unwrap().round_dp(5);
        let eth_h = Decimal::from_f64_retain(3400.0 * (1.0 + ou_eth)).unwrap().round_dp(2);
        let btc_h = Decimal::from_f64_retain(95000.0 * (1.0 + ou_btc)).unwrap().round_dp(2);
        for (sym, mid) in [
            ("SOL/USDT", sol_h),
            ("XRP/USDT", xrp_h),
            ("ETH/USDT", eth_h),
            ("BTC/USDT", btc_h),
        ] {
            store.update_book(make_book(
                ExchangeId::Binance,
                sym,
                InstrumentType::Perp,
                vec![(mid - mid * dec!(0.0001), dec!(5000))],
                vec![(mid + mid * dec!(0.0001), dec!(5000))],
                ts,
            ));
            store.update_funding(FundingRateTick {
                exchange: ExchangeId::Binance,
                symbol: sym.to_string(),
                funding_rate: Decimal::ZERO,
                mark_price: mid,
                index_price: mid,
                next_funding_time_ms: ts + 3_600_000,
                timestamp_ms: ts,
                source: FeedSource::Simulated,
            });
        }
        let _ = quant.poll_cycle(&universe, &store, &cfg.exchanges, &pf_quant_warm, ts);
    }

    // 1. Pre-warm full 18m rolling window with 220 baseline samples (`> MAX_SERIES_BARS=216`) so `prev_high_15m == 150.00` and `has_full_5m_bars()` holds
    for warm_idx in 0..220 {
        let ts = base_ts + (warm_idx as i64) * 5_000;
        for (sym, mid) in [
            ("SOL/USDT", dec!(150.00)),
            ("XRP/USDT", dec!(2.4000)),
            ("ETH/USDT", dec!(3400.00)),
            ("BTC/USDT", dec!(95000.00)),
        ] {
            store.update_book(make_book(
                ExchangeId::Binance,
                sym,
                InstrumentType::Perp,
                vec![(mid - mid * dec!(0.0001), dec!(5000))],
                vec![(mid + mid * dec!(0.0001), dec!(5000))],
                ts,
            ));
            store.update_funding(FundingRateTick {
                exchange: ExchangeId::Binance,
                symbol: sym.to_string(),
                funding_rate: Decimal::ZERO,
                mark_price: mid,
                index_price: mid,
                next_funding_time_ms: ts + 3_600_000,
                timestamp_ms: ts,
                source: FeedSource::Simulated,
            });
        }
        let pf_quant = AccountPortfolio::new_paper(&cfg.paper, &cfg.exchanges.enabled_exchanges());
        if let Some((snaps, _)) = quant.poll_cycle(&universe, &store, &cfg.exchanges, &pf_quant, ts) {
            if warm_idx >= 180 {
                collector.ingest_snapshots(&snaps, ts);
            }
        }
    }

    // 2. Feed 12 x 5.2s cycles after 15m warmup: SOL breaks out strongly upward (still undervalued vs 100h OU mean 162); XRP drifts down (still overvalued vs 100h OU mean 2.20)
    let trend_base_ts = base_ts + 220 * 5_000 + 6_000;
    let mut emitted_quant = Vec::new();
    for step in 0..12 {
        let ts = trend_base_ts + (step as i64) * 5_200;
        let sol_mid = dec!(150.65) + Decimal::from(step as i64) * dec!(0.35);
        let xrp_mid = dec!(2.3880) - Decimal::from(step as i64) * dec!(0.0065);
        let eth_mid = dec!(3401.00) + Decimal::from(step as i64) * dec!(0.50);
        let btc_mid = dec!(95000.00);

        for (sym, mid, bid_q, ask_q, fund) in [
            ("SOL/USDT", sol_mid, dec!(800), dec!(200), dec!(-0.0003)),
            ("XRP/USDT", xrp_mid, dec!(2000), dec!(9000), dec!(0.0004)),
            ("ETH/USDT", eth_mid, dec!(100), dec!(100), dec!(0.0001)),
            ("BTC/USDT", btc_mid, dec!(50), dec!(50), dec!(0.0000)),
        ] {
            store.update_book(make_book(
                ExchangeId::Binance,
                sym,
                InstrumentType::Perp,
                vec![(mid - mid * dec!(0.0001), bid_q)],
                vec![(mid + mid * dec!(0.0001), ask_q)],
                ts,
            ));
            store.update_funding(FundingRateTick {
                exchange: ExchangeId::Binance,
                symbol: sym.to_string(),
                funding_rate: fund,
                mark_price: mid,
                index_price: mid,
                next_funding_time_ms: ts + 3_600_000,
                timestamp_ms: ts,
                source: FeedSource::Simulated,
            });
        }

        let pf_quant = AccountPortfolio::new_paper(&cfg.paper, &cfg.exchanges.enabled_exchanges());
        if let Some((snaps, sigs)) = quant.poll_cycle(&universe, &store, &cfg.exchanges, &pf_quant, ts) {
            collector.ingest_snapshots(&snaps, ts);
            for sig in sigs {
                quant.record_accepted_quant_signal(&sig);
                emitted_quant.push(sig);
            }
        }
    }

    assert!(
        emitted_quant
            .iter()
            .any(|o| o.route_key.starts_with("quant_xs:SOL/USDT:XRP/USDT:")),
        "Cross-sectional quant strategy must pair Long SOL/USDT + Short XRP/USDT"
    );
    assert!(
        emitted_quant
            .iter()
            .any(|o| o.route_key.starts_with("quant_breakout:SOL/USDT:")),
        "Volatility breakout CTA strategy must detect SOL/USDT 15m channel breakout"
    );

    let settle_ts = trend_base_ts + 125_000;
    for (sym, mid) in [
        ("SOL/USDT", dec!(156.50)),
        ("XRP/USDT", dec!(2.2600)),
        ("ETH/USDT", dec!(3408.00)),
        ("BTC/USDT", dec!(95000.00)),
    ] {
        store.update_book(make_book(
            ExchangeId::Binance,
            sym,
            InstrumentType::Perp,
            vec![(mid - mid * dec!(0.0001), dec!(5000))],
            vec![(mid + mid * dec!(0.0001), dec!(5000))],
            settle_ts,
        ));
    }

    let _ = collector.flush_sync().unwrap_or(0);
    let (tracked, paper_stats) = quant.paper_verification_snapshot(&store, settle_ts);
    assert_eq!(tracked, 4);
    assert!(
        paper_stats
            .iter()
            .any(|p| p.closed_trades > 0 && p.win_rate_pct > Decimal::ZERO),
        "Matured quant paper markout tickets must settle positive post-fee paper PnL"
    );

    let fs_snap = collector.status_snapshot(tracked, paper_stats);
    assert!(fs_snap.matured_rows_flushed_total >= 4);
    assert!(
        fs_snap.parquet_files_count >= 1,
        "STR-P0-06: Background Parquet writer persists immutable part segments"
    );
    let rows_in_footer: u64 = fs_snap
        .files
        .iter()
        .map(|f| inspect_parquet_file_rows(&pq_dir.join(&f.file_name)).unwrap().0)
        .sum();
    assert_eq!(rows_in_footer, fs_snap.matured_rows_flushed_total);

    let raw_bytes = collector
        .read_parquet_file_bytes(&fs_snap.files[0].file_name)
        .unwrap();
    assert_eq!(&raw_bytes[0..4], b"PAR1");
    assert_eq!(&raw_bytes[raw_bytes.len() - 4..], b"PAR1");

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn test_pure_rust_gbdt_auto_trainer_parquet_roundtrip_oos_promotion_and_rejection_gate() {
    use arb_control_plane::quant::ml_trainer::QuantAutoTrainer;
    use arb_control_plane::quant::parquet_writer::{
        append_rows_to_daily_parquet, read_parquet_compact_samples, ActiveParquetDayCursor,
        LabeledFeatureRow,
    };

    let win_dir = std::env::temp_dir().join(format!("arb_gbdt_oos_pass_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&win_dir).unwrap();

    // 1. Write 2 multi-batch Snappy Parquet RowGroups (360 rows) with a learnable microstructure relationship
    let mut cursor = ActiveParquetDayCursor::default();
    let mut all_rows = Vec::with_capacity(360);
    for i in 0..360usize {
        let phase = ((i % 12) as f32 - 5.5) / 5.5;
        let obi10 = (phase * 0.55).clamp(-0.9, 0.9);
        let zscore = -phase * 2.4;
        let signal_edge = obi10 * 32.0 - zscore * 4.5;
        all_rows.push(LabeledFeatureRow {
            timestamp_ms: 1_780_000_000_000 + (i as i64) * 180_000,
            symbol: "SOL/USDT".to_string(),
            primary_exchange: "binance".to_string(),
            mid_price_usd: 150.0 + phase,
            spread_bps: 1.2,
            obi_top1: obi10 * 0.8,
            obi_top5: obi10 * 0.9,
            obi_top10: obi10,
            book_pressure_bps: obi10 * 3.0,
            depth_top5_usd_log: 5.1,
            ret_15s_bps: -phase * 6.0,
            ret_1m_bps: -phase * 14.0,
            ret_5m_bps: -phase * 18.0,
            ret_15m_bps: -phase * 10.0,
            realized_vol_5m_bps: 8.5,
            zscore_5m: zscore,
            xs_momentum_rank: 0.5 + 0.3 * obi10,
            lead_lag_div_bps: obi10 * 2.0,
            spot_perp_basis_bps: 1.5,
            funding_rate_bps: 0.8,
            cross_funding_spread_bps: 1.2,
            fwd_ret_1m_bps: signal_edge * 0.3,
            fwd_ret_5m_bps: signal_edge * 0.6,
            fwd_ret_15m_bps: signal_edge,
            net_long_15m_bps: signal_edge - 9.0,
            net_short_15m_bps: -signal_edge - 9.0,
            ..Default::default()
        });
    }
    let _ =
        append_rows_to_daily_parquet(&win_dir, "2026-12-11", 1, &mut cursor, &all_rows[..180])
            .unwrap();
    let _ = append_rows_to_daily_parquet(&win_dir, "2026-12-11", 1, &mut cursor, &all_rows[180..])
        .unwrap();

    // Verify columnar Snappy Parquet directory reader recovers all 360 rows across immutable part files & exact feature projections
    let decoded = read_parquet_compact_samples(&win_dir).unwrap();
    assert_eq!(decoded.len(), 360);
    assert!((decoded[7].features[3] - all_rows[7].obi_top10).abs() < 1e-5);
    assert!((decoded[250].net_long_15m_bps - all_rows[250].net_long_15m_bps).abs() < 1e-5);

    // 2. Train Histogram GBDT with Purged 15m Embargo -> must pass OOS gate and hot-load v1
    let trainer = QuantAutoTrainer::new_with_options(win_dir.clone(), true, 300, 5_000, 900_000);
    let snap = trainer.run_training_sync(1_780_100_000_000).unwrap();
    assert!(
        snap.gate_passed,
        "Learnable pattern must pass OOS gate: {}",
        snap.gate_summary
    );
    assert_eq!(snap.active_generation, 1);
    assert!(snap.last_oos_avg_net_bps > 4.0);
    assert!(snap.last_oos_win_rate_pct > 70.0);
    assert!(!snap.top_features.is_empty());

    let model = trainer.active_model().expect("Model v1 must be hot-loaded");
    assert!(model.predict_long_bps(&decoded[11].features) > model.entry_threshold_bps);
    assert!(model.predict_short_bps(&decoded[0].features) > model.entry_threshold_bps);

    // Reload from disk in a brand-new trainer -> persists active v1 across restarts
    let reloaded = QuantAutoTrainer::new_with_options(win_dir.clone(), true, 300, 5_000, 900_000);
    assert_eq!(reloaded.active_model().unwrap().generation, 1);

    // 3. Negative-edge / fee-losing dataset MUST be rejected by OOS gate (zero model deployed)
    let lose_dir =
        std::env::temp_dir().join(format!("arb_gbdt_oos_reject_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&lose_dir).unwrap();
    let mut lose_cursor = ActiveParquetDayCursor::default();
    let mut bad_rows = all_rows.clone();
    // Flip OOS labels in the last 35% so training relationship fails out-of-sample
    for r in &mut bad_rows[220..] {
        r.net_long_15m_bps = -18.0;
        r.net_short_15m_bps = -18.0;
    }
    let _ = append_rows_to_daily_parquet(&lose_dir, "2026-12-11", 1, &mut lose_cursor, &bad_rows)
        .unwrap();
    let bad_trainer =
        QuantAutoTrainer::new_with_options(lose_dir.clone(), true, 300, 5_000, 900_000);
    let bad_snap = bad_trainer.run_training_sync(1_780_100_000_000).unwrap();
    assert!(!bad_snap.gate_passed, "OOS losing model must be blocked");
    assert_eq!(bad_snap.active_generation, 0);
    assert!(bad_trainer.active_model().is_none());

    let _ = std::fs::remove_dir_all(&win_dir);
    let _ = std::fs::remove_dir_all(&lose_dir);
}

#[test]
fn test_concurrent_dashboard_snapshot_and_telemetry_write_never_deadlocks() {
    use arb_control_plane::types::{
        ArbitrageOpportunity, PlannedLeg, Side, WorkerRegisterRequest,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-sg-deadlock-test".to_string(),
                hostname: "sg-01".to_string(),
                region: "ap-southeast-1".to_string(),
                zone: "az2".to_string(),
                listen_addr: "127.0.0.1:9091".to_string(),
                worker_shards: 2,
                venue_latencies: vec![],
                tags: vec![],
                binary_version: "4.0.0".to_string(),
            },
            &engine,
        )
        .unwrap();

    let finished = Arc::new(AtomicBool::new(false));
    let done_flag = Arc::clone(&finished);
    let eng_main = engine.clone();

    let runner = std::thread::spawn(move || {
        std::thread::scope(|s| {
            for reader_idx in 0..3 {
                let eng_r = eng_main.clone();
                s.spawn(move || {
                    for iter in 0..160 {
                        let snap = eng_r.dashboard_snapshot();
                        assert_eq!(snap.fleet.online_workers_count, 1);
                        if (reader_idx + iter) % 32 == 0 {
                            std::thread::yield_now();
                        }
                    }
                });
            }
            for writer_idx in 0..2 {
                let eng_w = eng_main.clone();
                s.spawn(move || {
                    for iter in 0..220 {
                        let opp = ArbitrageOpportunity {
                            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
                            id: uuid::Uuid::new_v4(),
                            strategy: StrategyKind::Spatial,
                            algorithm: arb_control_plane::types::AlgorithmId::SpatialMakerTaker,
                            route_key: format!("maker_taker:BNB/USDT:w{}:i{}", writer_idx, iter),
                            summary: "Concurrent test signal".to_string(),
                            raw_spread_bps: dec!(12.0),
                            estimated_cost_bps: dec!(8.0),
                            factor_score_bps: dec!(4.0),
                            edge_estimate: None,
                            notional_usd: dec!(1500),
                            annualized_yield_pct: None,
                            legs: vec![PlannedLeg {
                                leg_index: 0,
                                exchange: ExchangeId::Binance,
                                symbol: "BNB/USDT".to_string(),
                                instrument: InstrumentType::Spot,
                                side: Side::Buy,
                                expected_price: dec!(600),
                                quantity: dec!(2.5),
                                client_order_id: None,
                                reduce_only: false,
                            }],
                            detected_at_ms: Utc::now().timestamp_millis(),
            intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
                        let _ = eng_w.ingest_remote_opportunity(opp);
                    }
                });
            }
        });
        done_flag.store(true, Ordering::SeqCst);
    });

    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    while !finished.load(Ordering::SeqCst) {
        assert!(
            std::time::Instant::now() < deadline,
            "Deadlock detected between dashboard_snapshot() and ingest_remote_opportunity()!"
        );
        std::thread::sleep(Duration::from_millis(15));
    }
    runner.join().unwrap();
    assert!(engine.dashboard_snapshot().stats.opportunities_detected > 0);
}

#[test]
fn test_hyperliquid_eip712_phantom_agent_order_and_vault_signing() {
    use arb_control_plane::execution::hyperliquid_signer::{
        format_hl_wire_decimal, HyperliquidEip712Signer, HyperliquidOrderWire,
    };
    use arb_control_plane::treasury::hlp_vault::HLP_OFFICIAL_VAULT_ADDRESS;

    let known_priv = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
    let signer = HyperliquidEip712Signer::from_private_key_hex(known_priv).expect("valid key");
    assert_eq!(
        signer.address_hex(),
        "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266"
    );
    assert_eq!(format_hl_wire_decimal(dec!(95120.5000)), "95120.5");

    let order_wire = HyperliquidOrderWire {
        asset_id: 0,
        is_buy: true,
        limit_px: format_hl_wire_decimal(dec!(95000.0)),
        sz: format_hl_wire_decimal(dec!(0.0500)),
        reduce_only: false,
        tif: "Alo",
        cloid_hex: None,
    };
    let signed_order = signer
        .sign_order_action(&order_wire, 1_735_000_000_000, None, true)
        .expect("order signed");
    assert!(matches!(signed_order.signature.v, 27 | 28));
    assert_eq!(signed_order.signature.r.len(), 66);
    assert_eq!(signed_order.signature.s.len(), 66);
    assert_eq!(signed_order.action["type"], "order");
    assert_eq!(
        signed_order.action["orders"][0]["t"]["limit"]["tif"],
        "Alo"
    );

    let signed_vault = signer
        .sign_vault_transfer_action(
            HLP_OFFICIAL_VAULT_ADDRESS,
            true,
            500_000_000,
            1_735_000_000_100,
            true,
        )
        .expect("vault transfer signed");
    assert_eq!(signed_vault.action["type"], "vaultTransfer");
    assert_eq!(signed_vault.action["isDeposit"], true);
    assert_eq!(signed_vault.action["usd"], 500_000_000u64);
}

#[test]
fn test_hyperliquid_usdc_usdt_fx_normalization_and_1h_funding_carry() {
    use arb_control_plane::strategy::funding::FundingRateStrategy;
    use arb_control_plane::strategy::spatial::SpatialArbitrageStrategy;

    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.binance.enabled = true;
    cfg.exchanges.hyperliquid.enabled = true;
    cfg.exchanges.okx.enabled = false;
    cfg.exchanges.bybit.enabled = false;
    cfg.exchanges.astralx.enabled = false;
    cfg.exchanges.hotcoin.enabled = false;

    // 1. USDC trades at a +14 bps premium (1.0014 USDT).
    //    Hyperliquid BTC Perp ask = 99,900 USDC (= 100,039.86 USDT) > Binance Perp bid = 100,000 USDT.
    //    Without FX normalization, 99,900 < 100,000 looks like a +10 bps arb; WITH normalization it MUST NOT fire!
    store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(1.0013), dec!(500000))],
        vec![(dec!(1.0015), dec!(500000))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(99895), dec!(2))],
        vec![(dec!(99900), dec!(2))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(100000), dec!(2))],
        vec![(dec!(100005), dec!(2))],
        now,
    ));

    let false_opps = SpatialArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.spatial,
        &store,
        &cfg.exchanges,
        None,
        now,
    );
    assert!(
        !false_opps.iter().any(|o| o.legs[0].exchange == ExchangeId::Hyperliquid),
        "USDC/USDT premium must block illusory Buy-Hyperliquid / Sell-Binance signals"
    );

    // 2. Genuine lag on Hyperliquid Perp at 99,580 USDC (= 99,719.41 USDT vs Binance 100,000 USDT => +28 bps gross, clears 4-leg round-trip friction).
    //    Signal fires AND leg 0 expected_price preserves native Hyperliquid USDC book price (~99,580)!
    store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(99575), dec!(2))],
        vec![(dec!(99580), dec!(2))],
        now,
    ));
    let real_opps = SpatialArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.spatial,
        &store,
        &cfg.exchanges,
        None,
        now,
    );
    let hl_perp_opp = real_opps
        .iter()
        .find(|o| o.route_key == "perp_spatial:BTC/USDT:hyperliquid:binance")
        .expect("genuine FX-adjusted Hyperliquid -> Binance Perp spatial arb must fire");
    assert_eq!(hl_perp_opp.legs[0].expected_price, dec!(99580));

    // 3. CEX <-> Hyperliquid 1h hourly funding rate differential carry
    store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(99860), dec!(2))],
        vec![(dec!(99865), dec!(2))],
        now,
    ));
    store.update_funding(arb_control_plane::types::FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT".to_string(),
        funding_rate: dec!(0.0001),
        mark_price: dec!(100000),
        index_price: dec!(100000),
        next_funding_time_ms: now + 14_400_000,
        timestamp_ms: now,
        source: FeedSource::LiveWs,
    });
    store.update_funding(arb_control_plane::types::FundingRateTick {
        exchange: ExchangeId::Hyperliquid,
        symbol: "BTC/USDT".to_string(),
        funding_rate: dec!(0.00035), // 3.5 bps/hour -> 42 bps conservative 12-cycle 24h carry clearing 4-leg friction
        mark_price: dec!(99862),
        index_price: dec!(99860),
        next_funding_time_ms: now + 600_000,
        timestamp_ms: now,
        source: FeedSource::LiveWs,
    });
    let fund_opps = FundingRateStrategy::evaluate_with_config(
        &cfg.strategies.funding,
        &store,
        &cfg.exchanges,
        now,
    );
    let carry_opp = fund_opps
        .iter()
        .find(|o| o.route_key == "cross_funding:BTC/USDT:binance:hyperliquid")
        .expect("1h Hyperliquid funding carry opportunity must fire");
    assert!(carry_opp.summary.contains("[1h Hourly Carry]"));
}

#[test]
fn test_hyperliquid_onchain_liquidation_cascade_and_paxg_cross_asset_snipe() {
    use arb_control_plane::engine::classify_opportunity_algorithm_key;
    use arb_control_plane::quant::strategy::QuantAlphaEngine;
    use arb_control_plane::strategy::dislocation::DislocationWickSniperStrategy;
    use arb_control_plane::types::OnchainPerpTelemetry;

    let store = MarketStore::new();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.strategies.dislocation.enabled = true;
    cfg.exchanges.binance.enabled = true;
    cfg.exchanges.okx.enabled = true;
    cfg.exchanges.hyperliquid.enabled = true;
    let base_ts = Utc::now().timestamp_millis() - 120_000;

    // 1. Warm 12 bars (t0..t11, 5.5s step => >= 12 bars & >= 55s) with steady OI=10,000 ETH, then t12 crashes -32 bps with -1.6% OI liquidation flush
    //    and strong bid-side absorption (bid qty 90 vs ask qty 15 => OBI10 > +0.60)
    let quant = QuantAlphaEngine::new();
    let syms = vec!["ETH/USDT".to_string()];
    for step in 0..12 {
        let ts = base_ts + step * 5_500;
        store.update_book(make_book(
            ExchangeId::Binance,
            "USDC/USDT",
            InstrumentType::Spot,
            vec![(dec!(0.9999), dec!(500000))],
            vec![(dec!(1.0001), dec!(500000))],
            ts,
        ));
        store.update_book(make_book(
            ExchangeId::Hyperliquid,
            "ETH/USDT",
            InstrumentType::Perp,
            vec![(dec!(3400), dec!(30))],
            vec![(dec!(3400.5), dec!(30))],
            ts,
        ));
        store.update_onchain_telemetry(OnchainPerpTelemetry {
            exchange: ExchangeId::Hyperliquid,
            symbol: "ETH/USDT".to_string(),
            open_interest_base: dec!(10000),
            day_notional_volume_usd: dec!(120000000),
            oracle_price: dec!(3400),
            mark_price: dec!(3400.2),
            oracle_premium_bps: dec!(0.6),
            impact_bid_price: dec!(3400),
            impact_ask_price: dec!(3400.5),
            hourly_funding_bps: dec!(0.15),
            funding_interval_hours: 1,
            timestamp_ms: ts,
        });
        let pf_quant = AccountPortfolio::new_paper(&cfg.paper, &cfg.exchanges.enabled_exchanges());
        let _ = quant.poll_cycle(&syms, &store, &cfg.exchanges, &pf_quant, ts);
    }

    let crash_ts = base_ts + 12 * 5_500;
    store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(500000))],
        vec![(dec!(1.0001), dec!(500000))],
        crash_ts,
    ));
    store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "ETH/USDT",
        InstrumentType::Perp,
        vec![(dec!(3388.5), dec!(90))],
        vec![(dec!(3389.0), dec!(15))],
        crash_ts,
    ));
    store.update_onchain_telemetry(OnchainPerpTelemetry {
        exchange: ExchangeId::Hyperliquid,
        symbol: "ETH/USDT".to_string(),
        open_interest_base: dec!(9840), // -1.6% OI forced liquidation flush in 1m!
        day_notional_volume_usd: dec!(125000000),
        oracle_price: dec!(3392),
        mark_price: dec!(3388.8),
        oracle_premium_bps: dec!(-9.4),
        impact_bid_price: dec!(3388.5),
        impact_ask_price: dec!(3389.0),
        hourly_funding_bps: dec!(-0.2),
        funding_interval_hours: 1,
        timestamp_ms: crash_ts,
    });
    let pf_quant = AccountPortfolio::new_paper(&cfg.paper, &cfg.exchanges.enabled_exchanges());
    let (_, signals) = quant
        .poll_cycle(&syms, &store, &cfg.exchanges, &pf_quant, crash_ts)
        .expect("quant poll cycle");
    let cascade_opp = signals
        .iter()
        .find(|o| o.route_key.starts_with("quant_hl_cascade:"))
        .expect("Hyperliquid on-chain OI flush + bid absorption must emit quant_hl_cascade signal");
    assert_eq!(
        classify_opportunity_algorithm_key(cascade_opp),
        "quant_hl_cascade"
    );
    assert_eq!(cascade_opp.legs[0].exchange, ExchangeId::Hyperliquid);

    // 2. Way ④A: 24/7 Gold (PAXG/USDT) Perp flash-wick on Hyperliquid vs Binance + OKX consensus
    let now = Utc::now().timestamp_millis();
    store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(500000))],
        vec![(dec!(1.0001), dec!(500000))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Binance,
        "PAXG/USDT",
        InstrumentType::Spot,
        vec![(dec!(2684.5), dec!(40))],
        vec![(dec!(2685.5), dec!(40))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Binance,
        "PAXG/USDT",
        InstrumentType::Perp,
        vec![(dec!(2685.0), dec!(40))],
        vec![(dec!(2686.0), dec!(40))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Okx,
        "PAXG/USDT",
        InstrumentType::Spot,
        vec![(dec!(2684.8), dec!(40))],
        vec![(dec!(2685.8), dec!(40))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "PAXG/USDT",
        InstrumentType::Perp,
        vec![(dec!(2629.0), dec!(30))],
        vec![(dec!(2630.0), dec!(30))], // -206 bps Perp wick on Hyperliquid!
        now,
    ));
    let paxg_wicks = DislocationWickSniperStrategy::evaluate_for_symbols(
        &cfg.strategies.dislocation,
        &["PAXG/USDT".to_string()],
        &store,
        &cfg.exchanges,
        None,
        now,
    );
    let paxg_opp = paxg_wicks
        .iter()
        .find(|o| o.route_key == "dislocation:PAXG/USDT:buy-hyperliquid->hedge-binance")
        .expect("PAXG/USDT Perp wick on Hyperliquid must be sniped and hedged on Binance");
    assert_eq!(paxg_opp.legs[0].instrument, InstrumentType::Perp);
    assert_eq!(paxg_opp.legs[1].instrument, InstrumentType::Perp);
}

#[tokio::test]
async fn test_hlp_vault_four_day_lockup_guard_and_protected_nav() {
    use arb_control_plane::treasury::hlp_vault::{HlpVaultTransferRequest, HLP_LOCKUP_MS};

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    let t0 = Utc::now().timestamp_millis();
    let _ = engine.evaluate_protected_nav_drawdown_usd();

    // 1. Deposit without explicit 4-day lockup confirmation MUST be rejected
    let unconfirmed = engine
        .treasury
        .hlp_vault
        .execute_manual_transfer(
            HlpVaultTransferRequest {
                is_deposit: true,
                amount_usdc: dec!(1000),
                confirm_four_day_lockup: false,
            },
            &engine.account_registry,
            &engine.portfolio,
            t0,
        )
        .await;
    assert!(unconfirmed.is_err());

    // 2. Confirmed deposit succeeds and preserves 100% Protected NAV (zero false drawdown!)
    let dep = engine
        .treasury
        .hlp_vault
        .execute_manual_transfer(
            HlpVaultTransferRequest {
                is_deposit: true,
                amount_usdc: dec!(2500),
                confirm_four_day_lockup: true,
            },
            &engine.account_registry,
            &engine.portfolio,
            t0,
        )
        .await
        .expect("confirmed HLP deposit");
    assert_eq!(dep.amount_usdc, dec!(2500));
    assert_eq!(engine.evaluate_protected_nav_drawdown_usd(), Decimal::ZERO);

    // 3. Premature redemption at +48h (< 96h) MUST be blocked by 4-day lockup guard
    let early_withdraw = engine
        .treasury
        .hlp_vault
        .execute_manual_transfer(
            HlpVaultTransferRequest {
                is_deposit: false,
                amount_usdc: dec!(1000),
                confirm_four_day_lockup: false,
            },
            &engine.account_registry,
            &engine.portfolio,
            t0 + 48 * 3_600_000,
        )
        .await;
    assert!(early_withdraw.is_err());

    // 4. Redemption after 96h lockup expires succeeds cleanly
    let matured_withdraw = engine
        .treasury
        .hlp_vault
        .execute_manual_transfer(
            HlpVaultTransferRequest {
                is_deposit: false,
                amount_usdc: dec!(2500),
                confirm_four_day_lockup: false,
            },
            &engine.account_registry,
            &engine.portfolio,
            t0 + HLP_LOCKUP_MS + 60_000,
        )
        .await
        .expect("matured HLP withdrawal after 96h");
    assert!(!matured_withdraw.is_deposit);
    assert_eq!(
        engine
            .treasury
            .hlp_vault
            .snapshot_at(t0 + HLP_LOCKUP_MS + 60_000)
            .deposited_equity_usdc,
        Decimal::ZERO
    );
}

#[tokio::test]
async fn test_exchange_credential_verify_guards_and_http_endpoint() {
    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use arb_control_plane::execution::live::{
        extract_exchange_api_error, format_verified_balance_summary, verify_exchange_credentials,
        WalletBalanceQuery,
    };
    use arb_control_plane::web::build_router;
    use std::collections::HashMap;
    use tower::ServiceExt;

    // 1. Balance summary sorting & error code extraction
    let mut bals = HashMap::new();
    bals.insert("DOGE".to_string(), dec!(50));
    bals.insert("USDC".to_string(), dec!(100.25));
    bals.insert("USDT".to_string(), dec!(98.5));
    assert_eq!(
        format_verified_balance_summary(&bals),
        "98.5 USDT · 100.25 USDC · 50 DOGE"
    );

    let (code, msg) = extract_exchange_api_error(
        reqwest::StatusCode::UNAUTHORIZED,
        r#"{"code":-2015,"msg":"Invalid API-key, IP, or permissions for action."}"#,
    );
    assert_eq!(code, Some(-2015));
    assert!(msg.contains("[-2015]"));

    // 2. Hyperliquid swapped API Key (64-hex privkey) & API Secret (40-hex 0x address) detection
    let client = reqwest::Client::new();
    let swapped_q = WalletBalanceQuery {
        exchange: ExchangeId::Hyperliquid,
        is_testnet: false,
        api_key: "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        api_secret: "0x1111111111111111111111111111111111111111",
        passphrase: "",
        clock_offset_ms: 0,
    };
    let swapped_rep = verify_exchange_credentials(&client, &swapped_q).await;
    assert!(!swapped_rep.authenticated);
    assert!(swapped_rep.detail.contains("填反"));

    // 3. HTTP endpoint `POST /api/admin/accounts/test-credentials` RBAC + LocalPaper & validation guard
    let engine = ArbitrageEngine::new(SystemConfig::default());
    let app = build_router(engine);
    let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;

    let req_paper = Request::builder()
        .method("POST")
        .uri("/api/admin/accounts/test-credentials")
        .header("content-type", "application/json")
        .header("authorization", &admin_auth)
        .body(Body::from(
            serde_json::json!({
                "exchange": "binance",
                "environment": "local_paper"
            })
            .to_string(),
        ))
        .unwrap();
    let resp_paper = app.clone().oneshot(req_paper).await.unwrap();
    assert_eq!(resp_paper.status(), StatusCode::OK);
    let body_bytes = to_bytes(resp_paper.into_body(), usize::MAX).await.unwrap();
    let body_json: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(body_json["ok"], true);
    assert_eq!(body_json["report"]["authenticated"], false);
    assert_eq!(body_json["report"]["environment"], "local_paper");

    let req_missing = Request::builder()
        .method("POST")
        .uri("/api/admin/accounts/test-credentials")
        .header("content-type", "application/json")
        .header("authorization", &admin_auth)
        .body(Body::from(
            serde_json::json!({
                "exchange": "okx",
                "environment": "mainnet",
                "raw_api_key": "k1",
                "raw_api_secret": "s1"
            })
            .to_string(),
        ))
        .unwrap();
    let resp_missing = app.oneshot(req_missing).await.unwrap();
    assert_eq!(resp_missing.status(), StatusCode::OK);
    let mb = to_bytes(resp_missing.into_body(), usize::MAX).await.unwrap();
    let mj: serde_json::Value = serde_json::from_slice(&mb).unwrap();
    assert_eq!(mj["report"]["authenticated"], false);
    assert!(mj["report"]["detail"]
        .as_str()
        .unwrap_or("")
        .contains("Passphrase"));
}

#[test]
fn test_rfc6238_totp_vectors_base32_and_anti_replay() {
    use arb_control_plane::security::totp::{
        base32_decode_flexible, base32_encode_nopad, generate_totp_code_for_step,
        generate_totp_secret_base32, verify_totp_code, TOTP_STEP_SECS,
    };

    // RFC 6238 Appendix B standard 20-byte ASCII seed "12345678901234567890"
    let raw_seed = b"12345678901234567890";
    let b32 = base32_encode_nopad(raw_seed);
    assert_eq!(b32, "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ");
    assert_eq!(base32_decode_flexible(&b32).unwrap(), raw_seed);

    // 59s -> step 1 -> 94287082 mod 10^6 = 287082
    assert_eq!(generate_totp_code_for_step(&b32, 1).unwrap(), "287082");
    // 1111111109s -> step 37037036 -> 07081804 mod 10^6 = 081804
    assert_eq!(
        generate_totp_code_for_step(&b32, 1_111_111_109 / TOTP_STEP_SECS).unwrap(),
        "081804"
    );
    // 1234567890s -> step 41152263 -> 89005924 mod 10^6 = 005924
    assert_eq!(
        generate_totp_code_for_step(&b32, 1_234_567_890 / TOTP_STEP_SECS).unwrap(),
        "005924"
    );

    // Verify +/-1 step tolerance and strict anti-replay on the matched step
    let step_now = 1_700_000_000i64 / TOTP_STEP_SECS;
    let code_prev = generate_totp_code_for_step(&b32, step_now - 1).unwrap();
    let matched = verify_totp_code(&b32, &code_prev, 1_700_000_000, None)
        .unwrap()
        .expect("should accept -1 step within +/-30s tolerance");
    assert_eq!(matched, step_now - 1);

    // Replaying exact same step or an older step MUST return None
    assert!(verify_totp_code(&b32, &code_prev, 1_700_000_000, Some(matched))
        .unwrap()
        .is_none());

    // CSPRNG secret generator yields 32-char Base32 (160-bit) secrets
    let s1 = generate_totp_secret_base32().unwrap();
    let s2 = generate_totp_secret_base32().unwrap();
    assert_eq!(s1.len(), 32);
    assert_ne!(s1, s2);
}

#[tokio::test]
async fn test_admin_mandatory_ga_2fa_viewer_exemption_reset_and_ws_compaction() {
    use arb_control_plane::alerts::AlertSeverity;
    use arb_control_plane::security::totp::{generate_totp_code_for_step, TOTP_STEP_SECS};
    use arb_control_plane::security::UserRole;
    use arb_control_plane::subscription::{DepthTier, PushSpeed, SubscriptionTopic};
    use std::collections::BTreeSet;

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    let app = build_router(engine.clone());

    // 1. Viewer (`只读观测员`) is exempt from GA (`requires_admin_totp() == false`),
    //    authenticates into Observation Desk (`desk`) without GA, and stays 403 on Admin Console.
    assert!(!UserRole::Viewer.requires_admin_totp());
    assert!(UserRole::SuperAdmin.requires_admin_totp());
    assert!(UserRole::RiskOfficer.requires_admin_totp());
    assert!(UserRole::QuantOperator.requires_admin_totp());

    let viewer_desk = engine
        .rbac
        .verify_credentials_for_portal("auditor", "auditor123", "desk")
        .expect("viewer desk auth without GA");
    assert_eq!(viewer_desk.role, UserRole::Viewer);
    assert!(!viewer_desk.totp_required);

    // 2. Non-Viewer (`trader`, QuantOperator) logging into Admin Console gets `totp_required: true, setup_required: true`
    //    and NO `session` token before completing Google Authenticator binding!
    let step1_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/login")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "username": "trader", "password": "trader123" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(step1_res.status(), StatusCode::OK);
    let step1_json: Value =
        serde_json::from_slice(&to_bytes(step1_res.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(step1_json["totp_required"], true);
    assert_eq!(step1_json["setup_required"], true);
    assert!(step1_json.get("session").is_none());
    let chg1 = step1_json["challenge_token"].as_str().unwrap().to_string();
    let trader_secret = step1_json["secret_base32"].as_str().unwrap().to_string();
    assert!(step1_json["otpauth_uri"]
        .as_str()
        .unwrap()
        .starts_with("otpauth://totp/ArbitrageOS:trader?secret="));

    // Wrong 6-digit code MUST fail with 401
    let bad_verify = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/totp/verify")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "challenge_token": chg1, "totp_code": "000000" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_verify.status(), StatusCode::UNAUTHORIZED);

    // Valid 6-digit RFC 6238 code binds GA & issues authenticated session
    let now_step = Utc::now().timestamp().div_euclid(TOTP_STEP_SECS);
    let code_s0 = generate_totp_code_for_step(&trader_secret, now_step).unwrap();
    let ok_verify = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/totp/verify")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "challenge_token": chg1, "totp_code": code_s0 }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_verify.status(), StatusCode::OK);
    let ok_json: Value =
        serde_json::from_slice(&to_bytes(ok_verify.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    let trader_token = ok_json["session"]["token"].as_str().unwrap().to_string();

    // 3. Subsequent login for `trader` returns `setup_required: false` (no secret leaked!) and rejects replayed TOTP code
    let step1_again = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/login")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "username": "trader", "password": "trader123" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let again_json: Value =
        serde_json::from_slice(&to_bytes(step1_again.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(again_json["totp_required"], true);
    assert_eq!(again_json["setup_required"], false);
    assert!(again_json.get("secret_base32").is_none());
    let chg2 = again_json["challenge_token"].as_str().unwrap();

    let replay_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/totp/verify")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "challenge_token": chg2, "totp_code": code_s0 }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay_res.status(), StatusCode::UNAUTHORIZED);

    // 4. SuperAdmin resets `trader`'s GA -> revokes `trader_token` and forces fresh QR setup
    let admin_bearer = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;
    let rst_ga_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/users/trader/reset-totp")
                .header("authorization", &admin_bearer)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rst_ga_res.status(), StatusCode::OK);

    let revoked_check = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/state")
                .header("authorization", format!("Bearer {}", trader_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(revoked_check.status(), StatusCode::UNAUTHORIZED);

    // 5. Verify compact WS snapshot trims redundant subscriptions/books/alerts payload while REST keeps full topics
    let mut desired = BTreeSet::new();
    for idx in 0..90 {
        desired.insert(SubscriptionTopic::new(
            ExchangeId::Binance,
            format!("COIN{}/USDT", idx),
            InstrumentType::Perp,
            DepthTier::L2Top20,
            PushSpeed::Ms100,
        ));
    }
    engine.sub_governor.reconcile_desired_topics(desired, 120);
    for idx in 0..45 {
        let levels: Vec<(Decimal, Decimal)> = (0..20)
            .map(|lvl| (Decimal::from(100 + lvl), dec!(1.5)))
            .collect();
        engine.store.update_book(make_book(
            ExchangeId::Binance,
            &format!("COIN{}/USDT", idx),
            InstrumentType::Perp,
            levels.clone(),
            levels,
            1_700_000_000_000,
        ));
        engine.alert_mgr.emit(
            AlertSeverity::Info,
            "test",
            format!("Alert #{}", idx),
            "payload",
        );
    }

    let snap = engine.dashboard_snapshot();
    assert!(snap.books.len() <= 32);
    assert!(snap.books.iter().all(|b| b.bids.len() <= 5 && b.asks.len() <= 5));
    assert!(snap.alerts.len() <= 30);
    assert!(snap.subscriptions.active_topics.is_empty());
    assert_eq!(snap.subscriptions.active_topics_count, 90);
    assert!(snap.subscriptions.shards.iter().all(|s| s.topics.len() <= 4));
    assert_eq!(engine.sub_governor.snapshot().active_topics.len(), 90);
}

/// 验证按页面视图裁剪的按需 WebSocket 推送（脏哈希零字节跳过、切页即时推送）及实盘策略运行实况归因（近阈值候选差价与实盘成交明细）。
#[tokio::test]
async fn test_view_scoped_ws_slicing_and_live_strategy_runtime_monitor() {
    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use arb_control_plane::accounts::{
        AccountEnvironment, AccountMarginMode, UpsertAccountPayload,
    };
    use arb_control_plane::rules::{InstanceLifecycleStage, StrategyArchetype, StrategyInstance};
    use arb_control_plane::security::totp::{generate_totp_code_for_step, TOTP_STEP_SECS};
    use arb_control_plane::subscription::DepthTier;
    use arb_control_plane::types::{
        ArbitrageOpportunity, ExecutionReport, ExecutionStatus, LegExecutionResult, PlannedLeg,
        Side, StrategyKind,
    };
    use arb_control_plane::web::build_router;
    use arb_control_plane::web::ws_scope::{
        parse_ws_subscribe_view, WsScopedCursor, WS_HEARTBEAT_UNCHANGED_TICKS,
    };
    use serde_json::{json, Value};
    use tower::ServiceExt;

    let engine = ArbitrageEngine::new(SystemConfig::default());
    for (id, ex) in [
        ("binance-sim", ExchangeId::Binance),
        ("hyperliquid-main", ExchangeId::Hyperliquid),
    ] {
        engine
            .account_registry
            .upsert(UpsertAccountPayload {
                account_id: id.to_string(),
                label: id.to_string(),
                exchange: ex,
                enabled: true,
                environment: AccountEnvironment::LocalPaper,
                margin_mode: AccountMarginMode::UnifiedTradingAccount,
                vip_tier: "VIP0".to_string(),
                spot_maker_bps: dec!(2.0),
                spot_taker_bps: dec!(5.0),
                perp_maker_bps: dec!(1.5),
                perp_taker_bps: dec!(4.5),
                platform_token_fee_discount: true,
                max_orders_per_sec: 10,
                rest_weight_per_min: 1200,
                raw_api_key: None,
                raw_api_secret: None,
                raw_passphrase: None,
                clear_credentials: false,
            })
            .unwrap();
    }

    let live_inst = engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "live-tyo-hl-bn-maker-taker".to_string(),
                name: "东京实盘-Hyperliquid×币安主从被动挂单对冲".to_string(),
                archetype: StrategyArchetype::SpatialMakerTaker,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                allocated_capital_usd: dec!(140),
                symbols: vec!["AERO/USDT".to_string(), "ETH/USDT".to_string()],
                account_ids: vec!["binance-sim".to_string(), "hyperliquid-main".to_string()],
                primary_account_id: Some("binance-sim".to_string()),
                target_account_ids: vec!["hyperliquid-main".to_string()],
                depth_tier: DepthTier::L2Top20,
                min_net_spread_bps: dec!(8.0),
                order_notional_usd: dec!(25),
                maker_timeout_ms: 1800,
                twap_slice_usd: dec!(25),
                max_breakeven_days: dec!(1.5),
                daily_fee_budget_usd: dec!(6),
                realized_pnl_usd: Decimal::ZERO,
                trades_count: 0,
                shadow_signals_count: 0,
                alpha_decay_50ms_survival_pct: dec!(90.0),
                ..Default::default()
            },
            None,
        )
        .unwrap();
    assert_eq!(live_inst.stage, InstanceLifecycleStage::ProductionLive);

    // 1. Sub-threshold candidate (+4.30 bps < 8.00 bps) is recorded for proximity display
    let sub_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: uuid::Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: arb_control_plane::types::AlgorithmId::SpatialMakerTaker,
        route_key: "maker_taker:AERO/USDT:sell-hyperliquid:buy-binance".to_string(),
        summary: "Hyperliquid Maker Sell / Binance Perp Buy".to_string(),
        raw_spread_bps: dec!(9.30),
        estimated_cost_bps: dec!(5.00),
        factor_score_bps: dec!(4.30),
        edge_estimate: None,
        notional_usd: dec!(25),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Hyperliquid,
                symbol: "AERO/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(1.2512),
                quantity: dec!(20),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Binance,
                symbol: "AERO/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(1.2499),
                quantity: dec!(20),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: 1_765_000_000_000,
            intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
    engine.rule_engine.observe_opportunity_for_instances(
        &sub_opp,
        Some(&engine.account_registry),
        None,
        true,
    );

    // 2. Attribution of a real dual-leg execution report to the ProductionLive strategy
    let fill_exec = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        // 策略明细只展示有明确开仓实例的执行回报。
        execution_instance_id: Some(live_inst.instance_id.clone()),
        execution_id: uuid::Uuid::new_v4(),
        opportunity_id: sub_opp.id,
        round_trip_id: uuid::Uuid::new_v4(),
        execution_role: arb_control_plane::types::ExecutionRole::Atomic,
        cost_model_version: None,
        strategy: StrategyKind::Spatial,
        summary: "Hyperliquid Maker Sell / Binance Perp Buy".to_string(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(25),
        leg_results: vec![
            LegExecutionResult {
                leg_index: 0,
                client_order_id: "cid-0".to_string(),
                exchange: ExchangeId::Hyperliquid,
                symbol: "AERO/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                requested_qty: dec!(20),
                filled_qty: dec!(20),
                avg_fill_price: dec!(1.2525),
                fee_usd: dec!(0.0038),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: false,
                certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("hl-101".to_string()),
                error: None,
                latency_us: 14_200,
                execution_microstructure: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
            },
            LegExecutionResult {
                leg_index: 1,
                client_order_id: "cid-1".to_string(),
                exchange: ExchangeId::Binance,
                symbol: "AERO/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(20),
                filled_qty: dec!(20),
                avg_fill_price: dec!(1.2500),
                fee_usd: dec!(0.0112),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: false,
                certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("bn-202".to_string()),
                error: None,
                latency_us: 1_400,
                execution_microstructure: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
            },
        ],
        rollback_results: Vec::new(),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(0.0350),
        total_fees_usd: dec!(0.0150),
        total_latency_us: 14_200,
        notes: "Dual-leg filled on Tokyo worker".to_string(),
        timestamp_ms: 1_765_000_005_000,
    };
    engine.rule_engine.attribute_execution_to_instances(
        &fill_exec,
        Some(&engine.account_registry),
        None,
        true,
    );

    assert!(engine.ingest_remote_opportunity(sub_opp.clone()));
    let full_snap = engine.dashboard_snapshot();
    assert_eq!(full_snap.live_strategies.len(), 1);
    let lv = &full_snap.live_strategies[0];
    assert_eq!(lv.instance_id, "live-tyo-hl-bn-maker-taker");
    assert_eq!(lv.candidates_scanned_count, 1);
    assert_eq!(lv.qualified_triggers_count, 0);
    assert_eq!(lv.best_candidate_edge_bps, Some(dec!(4.30)));
    assert_eq!(lv.filled_trades_count, 1);
    assert_eq!(lv.realized_pnl_usd, dec!(0.0350));

    // 3. Verify WsScopedCursor cuts payload to active view only and skips unchanged ticks
    let full_json = serde_json::to_string(&full_snap).unwrap();
    assert_eq!(
        parse_ws_subscribe_view(r#"{"op":"subscribe","view":"adm-live-monitor"}"#).as_deref(),
        Some("adm-live-monitor")
    );
    let mut cursor = WsScopedCursor::new(Some("adm-accounts".to_string()));
    let frame_accounts = cursor.build_immediate_frame(&full_json).unwrap();
    let v_acc: Value = serde_json::from_str(&frame_accounts).unwrap();
    assert_eq!(v_acc["_partial"], true);
    assert_eq!(v_acc["_view"], "adm-accounts");
    assert!(v_acc.get("accounts").is_some());
    assert!(v_acc.get("funding").is_none());
    assert!(v_acc.get("books").is_none());
    assert!(frame_accounts.len() < full_json.len());

    for _ in 1..WS_HEARTBEAT_UNCHANGED_TICKS {
        assert!(cursor.build_periodic_frame(&full_json).is_none());
    }
    assert!(cursor.build_periodic_frame(&full_json).is_some());

    cursor.switch_view("adm-live-monitor".to_string());
    let frame_live = cursor.build_immediate_frame(&full_json).unwrap();
    let v_live: Value = serde_json::from_str(&frame_live).unwrap();
    assert_eq!(v_live["_view"], "adm-live-monitor");
    assert_eq!(v_live["live_strategies"][0]["best_candidate_edge_bps"], "4.30");
    assert!(v_live.get("accounts").is_some());
    assert!(v_live.get("instances").is_some());
    assert!(v_live.get("books").is_none());

    // 从看板切换到管理端机会页时，首帧应直接携带信号，不附带账户和策略明细。
    cursor.switch_view("adm-opportunities".to_string());
    let signals = cursor.build_immediate_frame(&full_json).unwrap();
    let page: Value = serde_json::from_str(&signals).unwrap();
    assert_eq!(page["_view"], "adm-opportunities");
    assert_eq!(page["recent_opportunities"][0]["route_key"], sub_opp.route_key);
    assert!(page.get("live_strategies").is_none());
    assert!(page.get("accounts").is_none());

    // 4. Verify GET /api/admin/instances/:id/runtime endpoint returns live diagnostics
    let app = build_router(engine.clone());
    let login_step1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/login")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "username": "admin", "password": "admin123" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let s1: Value =
        serde_json::from_slice(&to_bytes(login_step1.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    let secret = s1["secret_base32"].as_str().unwrap();
    let chg = s1["challenge_token"].as_str().unwrap();
    let code =
        generate_totp_code_for_step(secret, chrono::Utc::now().timestamp().div_euclid(TOTP_STEP_SECS))
            .unwrap();
    let login_step2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/auth/totp/verify")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "challenge_token": chg, "totp_code": code }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let s2: Value =
        serde_json::from_slice(&to_bytes(login_step2.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    let token = s2["session"]["token"].as_str().unwrap();

    // 汇总接口同时覆盖实盘和影子策略，两条访问路径都需要鉴权。
    let shadow = engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "shadow-records".into(),
                stage: InstanceLifecycleStage::ShadowPaper,
                ..live_inst.clone()
            },
            None,
        )
        .unwrap();
    let desk_path = "/api/v1/cluster/internal/desk-strategy-records";
    let admin_path = "/api/admin/strategy-records";
    for path in [desk_path, admin_path] {
        let req = Request::builder().uri(path).body(Body::empty()).unwrap();
        let response = app.clone().oneshot(req).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
    let requests = [
        Request::builder()
            .uri(admin_path)
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
        build_v2_cluster_req(
            engine.fleet.cluster_secret(),
            ClusterPrincipalRole::Desk,
            "arb-desk-api",
            "GET",
            desk_path,
            Vec::new(),
        ),
    ];
    for req in requests {
        let response = app.clone().oneshot(req).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let data: Value = serde_json::from_slice(&body).unwrap();
        let strategies = data["strategies"].as_array().unwrap();
        assert!(strategies.iter().any(|s| s["instance_id"] == shadow.instance_id));
        let live = strategies.iter().find(|s| s["instance_id"] == live_inst.instance_id).unwrap();
        assert_eq!(live["recent_executions"].as_array().unwrap().len(), 1);
        assert_eq!(live["recent_candidates"].as_array().unwrap().len(), 1);
        assert!(live.get("account_ids").is_none());
        assert!(data.get("accounts").is_none());
    }

    let rt_resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/admin/instances/live-tyo-hl-bn-maker-taker/runtime")
                .header("authorization", format!("Bearer {}", token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rt_resp.status(), StatusCode::OK);
    let rt_body: Value =
        serde_json::from_slice(&to_bytes(rt_resp.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(rt_body["ok"], true);
    assert_eq!(rt_body["detail"]["filled_trades_count"], 1);
    assert_eq!(rt_body["detail"]["recent_candidates"].as_array().unwrap().len(), 1);
}

#[test]
fn test_exchange_ledger_parsers_across_hyperliquid_binance_okx_and_bybit() {
    use arb_control_plane::execution::exchange_ledger::{
        normalize_exchange_symbol, parse_binance_futures_positions, parse_binance_orders,
        parse_binance_trades, parse_bybit_executions, parse_bybit_orders, parse_bybit_positions,
        parse_hyperliquid_historical_orders, parse_hyperliquid_open_orders,
        parse_hyperliquid_positions, parse_hyperliquid_user_fills, parse_okx_fills,
        parse_okx_orders, parse_okx_positions,
    };
    use arb_control_plane::types::Side;
    use std::collections::HashMap;

    assert_eq!(normalize_exchange_symbol("BTCUSDT", "USDT"), "BTC/USDT");
    assert_eq!(normalize_exchange_symbol("ETH-USDT-SWAP", "USDT"), "ETH/USDT");

    let hl_state = json!({
        "time": 1_765_500_000_000i64,
        "assetPositions": [{
            "position": {
                "coin": "HYPE", "szi": "-5.0", "entryPx": "20.0", "positionValue": "102.5",
                "unrealizedPnl": "-2.5", "liquidationPx": "39.0", "marginUsed": "20.5",
                "leverage": { "type": "cross", "value": 5 },
                "cumFunding": { "sinceOpen": "-0.42" }
            }
        }]
    });
    let hl_pos = parse_hyperliquid_positions("acc-hl-01", &hl_state);
    assert_eq!(hl_pos.len(), 1);
    assert_eq!(hl_pos[0].symbol, "HYPE/USDT");
    assert_eq!(hl_pos[0].direction, "SHORT");
    assert_eq!(hl_pos[0].cumulative_funding_usd, dec!(0.42));

    let hl_open = parse_hyperliquid_open_orders(
        "acc-hl-01",
        &json!([{ "coin": "SOL", "side": "B", "limitPx": "150.0", "sz": "0.4", "origSz": "1.0", "oid": 9001, "timestamp": 1000 }]),
    );
    assert_eq!(hl_open[0].status, "PARTIALLY_FILLED");
    assert_eq!(hl_open[0].executed_qty, dec!(0.6));

    let hl_hist = parse_hyperliquid_historical_orders(
        "acc-hl-01",
        &json!([
            { "order": { "coin": "ETC", "side": "A", "limitPx": "4.6132", "sz": "5.41", "origSz": "5.41", "oid": 633055005892u64, "timestamp": 1100 }, "status": "open", "statusTimestamp": 1100 },
            { "order": { "coin": "ETC", "side": "A", "limitPx": "4.6132", "sz": "5.41", "origSz": "5.41", "oid": 633055005892u64, "timestamp": 1100 }, "status": "canceled", "statusTimestamp": 1500 },
            { "order": { "coin": "SOL", "side": "A", "limitPx": "152.0", "sz": "0.0", "origSz": "1.0", "oid": 9002, "timestamp": 1100 }, "status": "filled", "statusTimestamp": 1200 }
        ]),
    );
    assert_eq!(hl_hist.len(), 2);
    assert_eq!(hl_hist[0].order_id, "633055005892");
    assert_eq!(hl_hist[0].status, "CANCELED");
    assert_eq!(hl_hist[1].status, "FILLED");
    assert_eq!(hl_hist[1].side, Side::Sell);

    let hl_fills = parse_hyperliquid_user_fills(
        "acc-hl-01",
        &json!([{ "coin": "SOL", "px": "152.0", "sz": "1.0", "side": "A", "time": 1200, "closedPnl": "1.8", "oid": 9002, "crossed": false, "fee": "0.02", "tid": 77 }]),
    );
    assert_eq!(hl_fills[0].role, "MAKER");
    assert_eq!(hl_fills[0].realized_pnl_usd, dec!(1.8));

    let mut bn_funding = HashMap::new();
    bn_funding.insert("NEAR/USDT".to_string(), dec!(0.15));
    let bn_pos = parse_binance_futures_positions(
        "acc-bn-01",
        &json!([{ "symbol": "NEARUSDT", "positionAmt": "10", "entryPrice": "5.0", "markPrice": "5.2", "unRealizedProfit": "2.0", "liquidationPrice": "2.1", "leverage": "5", "marginType": "isolated", "notional": "52.0", "updateTime": 2000 }]),
        &bn_funding,
    );
    assert_eq!(bn_pos[0].symbol, "NEAR/USDT");
    assert_eq!(bn_pos[0].cumulative_funding_usd, dec!(0.15));
    let bn_ord = parse_binance_orders(
        "acc-bn-01",
        InstrumentType::Perp,
        &json!([{ "symbol": "NEARUSDT", "orderId": 101, "clientOrderId": "c1", "price": "5.0", "origQty": "10", "executedQty": "10", "cumQuote": "50.0", "status": "FILLED", "type": "LIMIT", "side": "BUY", "time": 1900, "updateTime": 2000 }]),
    );
    assert_eq!(bn_ord[0].avg_fill_price, dec!(5.0));
    let bn_trd = parse_binance_trades(
        "acc-bn-01",
        InstrumentType::Perp,
        &json!([{ "symbol": "NEARUSDT", "id": 501, "orderId": 101, "side": "BUY", "price": "5.0", "qty": "10", "quoteQty": "50.0", "realizedPnl": "0.0", "commission": "0.02", "commissionAsset": "USDT", "time": 2000, "maker": true }]),
    );
    assert_eq!(bn_trd[0].role, "MAKER");

    let okx_pos = parse_okx_positions(
        "acc-okx",
        &json!({ "data": [{ "instId": "ETH-USDT-SWAP", "posSide": "net", "pos": "-2", "avgPx": "3000", "markPx": "2990", "upl": "20", "lever": "3", "mgnMode": "cross", "notionalUsd": "5980" }] }),
    );
    assert_eq!(okx_pos[0].direction, "SHORT");
    let okx_ord = parse_okx_orders(
        "acc-okx",
        &json!({ "data": [{ "instType": "SWAP", "instId": "ETH-USDT-SWAP", "ordId": "81", "px": "3000", "sz": "2", "accFillSz": "2", "avgPx": "3000", "side": "sell", "ordType": "limit", "state": "filled", "cTime": "3000", "uTime": "3005" }] }),
    );
    assert_eq!(okx_ord[0].status, "FILLED");
    let okx_fills = parse_okx_fills(
        "acc-okx",
        &json!({ "data": [{ "instType": "SWAP", "instId": "ETH-USDT-SWAP", "tradeId": "91", "ordId": "81", "fillPx": "3000", "fillSz": "2", "side": "sell", "execType": "T", "fee": "-0.36", "feeCcy": "USDT", "fillPnl": "1.2", "ts": "3005" }] }),
    );
    assert_eq!(okx_fills[0].fee, dec!(0.36));

    let byb_pos = parse_bybit_positions(
        "acc-byb",
        &json!({ "result": { "list": [{ "symbol": "SOLUSDT", "side": "Buy", "size": "3", "avgPrice": "140", "markPrice": "142", "positionValue": "426", "unrealisedPnl": "6", "leverage": "4", "tradeMode": 0, "positionIM": "106.5" }] } }),
    );
    assert_eq!(byb_pos[0].direction, "LONG");
    let byb_ord = parse_bybit_orders(
        "acc-byb",
        InstrumentType::Perp,
        &json!({ "result": { "list": [{ "symbol": "SOLUSDT", "orderId": "b1", "side": "Buy", "orderType": "Limit", "price": "140", "qty": "3", "cumExecQty": "3", "cumExecValue": "420", "avgPrice": "140", "orderStatus": "Filled", "createdTime": "4000" }] } }),
    );
    assert_eq!(byb_ord[0].status, "FILLED");
    let byb_trd = parse_bybit_executions(
        "acc-byb",
        InstrumentType::Perp,
        &json!({ "result": { "list": [{ "symbol": "SOLUSDT", "execId": "e1", "orderId": "b1", "side": "Buy", "execPrice": "140", "execQty": "3", "execValue": "420", "execFee": "0.084", "isMaker": false, "closedPnl": "0", "execTime": "4001" }] } }),
    );
    assert_eq!(byb_trd[0].role, "TAKER");
}

#[tokio::test]
async fn test_exchange_ledger_store_persistence_portfolio_sync_endpoints_and_desk_sanitization() {
    use arb_control_plane::execution::exchange_ledger::{
        AccountLedgerPullResult, ExchangeLedgerStore,
    };
    use arb_control_plane::persistence::RelationalStore;
    use arb_control_plane::types::{
        ExchangeSyncedOrder, ExchangeSyncedPosition, ExchangeSyncedTrade, Side,
    };
    use arb_control_plane::web::ws_scope::WsScopedCursor;

    let sqlite_dir = std::env::temp_dir().join(format!(
        "arb_ledger_test_{}",
        Utc::now().timestamp_nanos_opt().unwrap_or(1)
    ));
    let db = RelationalStore::open(Some(&sqlite_dir)).unwrap();
    let store = ExchangeLedgerStore::new_with_db(Some(db.clone()));

    let mk_order = |status: &str, exec_qty: Decimal, ts: i64| ExchangeSyncedOrder {
        uid: "hyperliquid:perp:1001".to_string(),
        account_id: "acc-hl-live".to_string(),
        exchange: ExchangeId::Hyperliquid,
        symbol: "AERO/USDT".to_string(),
        instrument: InstrumentType::Perp,
        order_id: "1001".to_string(),
        client_order_id: "cl-1".to_string(),
        side: Side::Sell,
        order_type: "LIMIT".to_string(),
        status: status.to_string(),
        price: dec!(1.25),
        avg_fill_price: dec!(1.25),
        orig_qty: dec!(20),
        executed_qty: exec_qty,
        notional_usd: dec!(25),
        reduce_only: false,
        created_at_ms: 1000,
        updated_at_ms: ts,
    };

    // 1. Open resting order transitions cleanly to FILLED without leaving stale OPEN duplicate
    store.ingest_account_pull(AccountLedgerPullResult {
        account_id: "acc-hl-live".to_string(),
        exchange: ExchangeId::Hyperliquid,
        synced_at_ms: 1000,
        sync_ok: true,
        error_message: None,
        perp_wallet_balance_usd: None,
        perp_equity_usd: None,
        perp_initial_margin_usd: None,
        positions: Vec::new(),
        orders: vec![mk_order("OPEN", dec!(0), 1000)],
        trades: Vec::new(),
    });
    assert_eq!(store.snapshot(50, 50).open_orders_count, 1);

    let live_pos = ExchangeSyncedPosition {
        uid: "acc-hl-live:hyperliquid:AERO/USDT:SHORT".to_string(),
        account_id: "acc-hl-live".to_string(),
        exchange: ExchangeId::Hyperliquid,
        symbol: "AERO/USDT".to_string(),
        instrument: InstrumentType::Perp,
        direction: "SHORT".to_string(),
        quantity: dec!(20),
        notional_usd: dec!(25),
        entry_price: dec!(1.25),
        mark_price: dec!(1.24),
        liquidation_price: Some(dec!(2.40)),
        unrealized_pnl_usd: dec!(0.20),
        cumulative_funding_usd: dec!(0.03),
        leverage: dec!(5),
        margin_mode: "cross".to_string(),
        margin_used_usd: dec!(5),
        updated_at_ms: 2000,
    };
    let live_trd = ExchangeSyncedTrade {
        uid: "hyperliquid:perp:t-99".to_string(),
        account_id: "acc-hl-live".to_string(),
        exchange: ExchangeId::Hyperliquid,
        symbol: "AERO/USDT".to_string(),
        instrument: InstrumentType::Perp,
        trade_id: "t-99".to_string(),
        order_id: "1001".to_string(),
        side: Side::Sell,
        role: "MAKER".to_string(),
        price: dec!(1.25),
        qty: dec!(20),
        quote_qty_usd: dec!(25),
        fee: dec!(0.0038),
        fee_asset: "USDC".to_string(),
        realized_pnl_usd: dec!(0),
        timestamp_ms: 2000,
    };
    store.ingest_account_pull(AccountLedgerPullResult {
        account_id: "acc-hl-live".to_string(),
        exchange: ExchangeId::Hyperliquid,
        synced_at_ms: 2000,
        sync_ok: true,
        error_message: None,
        perp_wallet_balance_usd: None,
        perp_equity_usd: None,
        perp_initial_margin_usd: None,
        positions: vec![live_pos.clone()],
        orders: vec![mk_order("FILLED", dec!(20), 2000)],
        trades: vec![live_trd.clone()],
    });
    // Transient failed pull preserves historical ledger rows while flagging sync_ok = false
    store.ingest_account_pull(AccountLedgerPullResult {
        account_id: "acc-hl-live".to_string(),
        exchange: ExchangeId::Hyperliquid,
        synced_at_ms: 3000,
        sync_ok: false,
        error_message: Some("timeout".to_string()),
        perp_wallet_balance_usd: None,
        perp_equity_usd: None,
        perp_initial_margin_usd: None,
        positions: Vec::new(),
        orders: Vec::new(),
        trades: Vec::new(),
    });

    // Restart hydration from SQLite preserves orders, fills & positions
    let reloaded = ExchangeLedgerStore::new_with_db(Some(db));
    let snap = reloaded.snapshot(50, 50);
    assert_eq!(snap.open_orders_count, 0);
    assert_eq!(snap.total_orders_count, 1);
    assert_eq!(snap.total_trades_count, 1);
    assert_eq!(snap.open_positions_count, 1);
    assert!(!snap.account_statuses[0].sync_ok);

    // 2. Engine endpoint, Portfolio exposure sync, WsScopedCursor & Desk account_id sanitization
    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    engine.exchange_ledger.ingest_account_pull(AccountLedgerPullResult {
        account_id: "acc-hl-live".to_string(),
        exchange: ExchangeId::Hyperliquid,
        synced_at_ms: 4000,
        sync_ok: true,
        error_message: None,
        perp_wallet_balance_usd: None,
        perp_equity_usd: None,
        perp_initial_margin_usd: None,
        positions: vec![live_pos],
        orders: vec![mk_order("FILLED", dec!(20), 4000)],
        trades: vec![live_trd],
    });
    let signed_perp = engine
        .exchange_ledger
        .signed_perp_positions_by_exchange(ExchangeId::Hyperliquid);
    engine
        .portfolio
        .replace_exchange_perp_positions(ExchangeId::Hyperliquid, signed_perp);
    assert_eq!(
        engine
            .portfolio
            .perp_position(ExchangeId::Hyperliquid, "AERO/USDT"),
        dec!(-20)
    );

    let full_json = serde_json::to_string(&engine.dashboard_snapshot()).unwrap();
    let mut cursor = WsScopedCursor::new(Some("adm-exchange-ledger".to_string()));
    let frame = cursor.build_immediate_frame(&full_json).unwrap();
    let frame_val: Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(frame_val["exchange_ledger"]["open_positions_count"], 1);
    assert!(frame_val.get("books").is_none());

    let app = build_router(engine.clone());
    let bearer = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;
    let admin_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/admin/exchange-ledger")
                .header("authorization", &bearer)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(admin_res.status(), StatusCode::OK);
    let admin_json: Value =
        serde_json::from_slice(&to_bytes(admin_res.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(
        admin_json["exchange_ledger"]["positions"][0]["account_id"],
        "acc-hl-live"
    );

    let desk_res = app
        .oneshot(build_v2_cluster_req(
            engine.fleet.cluster_secret(),
            ClusterPrincipalRole::Desk,
            "arb-desk-api",
            "GET",
            "/api/v1/cluster/internal/desk-snapshot",
            Vec::new(),
        ))
        .await
        .unwrap();
    assert_eq!(desk_res.status(), StatusCode::OK);
    let desk_json: Value =
        serde_json::from_slice(&to_bytes(desk_res.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert!(desk_json["exchange_ledger"]["positions"][0]
        .get("account_id")
        .is_none());
    assert!(desk_json["exchange_ledger"]["orders"][0]
        .get("account_id")
        .is_none());
    assert!(desk_json["exchange_ledger"]["trades"][0]
        .get("account_id")
        .is_none());
    assert_eq!(desk_json["exchange_ledger"]["positions"][0]["symbol"], "AERO/USDT");
    let _ = std::fs::remove_dir_all(sqlite_dir);
}

#[tokio::test]
async fn test_strategy_stop_start_position_history_close_and_spot_sell_endpoints() {
    use arb_control_plane::execution::exchange_ledger::AccountLedgerPullResult;
    use arb_control_plane::types::{ExchangeSyncedPosition, Side};

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    // Seed live market books & spot balances on Binance for BTC/USDT & SOL/USDT
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        vec![(dec!(150.0), dec!(20.0))],
        vec![(dec!(150.2), dec!(20.0))],
        1_765_500_000_000,
    ));
    engine
        .portfolio
        .set_spot_balance(ExchangeId::Binance, "USDT", dec!(100.0));
    engine
        .portfolio
        .set_spot_balance(ExchangeId::Binance, "SOL", dec!(2.0));
    // Record attributed Spot Buy execution for `inst-wick-dislocation-sniper` (CP-P0-03: sell-spot only liquidates strategy-owned net spot inventory!)
    engine.record_execution(arb_control_plane::types::ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: uuid::Uuid::new_v4(),
        execution_instance_id: Some("inst-wick-dislocation-sniper".to_string()),
        opportunity_id: uuid::Uuid::new_v4(),
        round_trip_id: uuid::Uuid::new_v4(),
        execution_role: arb_control_plane::types::ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::Dislocation,
        summary: "SOL Spot Wick Entry".to_string(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(300.0),
        calibrated_ev_usd: None,
        realized_pnl_usd: Decimal::ZERO,
        total_fees_usd: dec!(0.3),
        leg_results: vec![arb_control_plane::types::LegExecutionResult {
            leg_index: 0,
            client_order_id: "cid-0".to_string(),
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".to_string(),
            instrument: InstrumentType::Spot,
            side: Side::Buy,
            requested_qty: dec!(2.0),
            filled_qty: dec!(2.0),
            avg_fill_price: dec!(150.0),
            fee_usd: dec!(0.3),
            authoritative_fee_usd: None,
            success: true,
            is_rollback: false,
            certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
            exchange_order_id: Some("bn-spot-sol-1".to_string()),
            error: None,
            latency_us: 120,
            execution_microstructure: None,
            fee_in_base_qty: Decimal::ZERO,
            account_id: None,
            quote_to_usd_fx: Some(Decimal::ONE),
        }],
        rollback_results: Vec::new(),
        total_latency_us: 120,
        timestamp_ms: 1_765_500_000_500,
        notes: "ok".to_string(),
    });

    // 为该策略补录两条归因永续开仓回报，验证只有具备真实执行证据的永续实仓才会出现在策略详情中。
    for (ord_id, sym, side, qty, px) in [
        ("bn-perp-sol-1", "SOL/USDT", Side::Sell, dec!(2.0), dec!(151.0)),
        ("bn-perp-eth-1", "ETH/USDT", Side::Buy, dec!(0.1), dec!(2990.0)),
    ] {
        engine.record_execution(arb_control_plane::types::ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: uuid::Uuid::new_v4(),
            execution_instance_id: Some("inst-wick-dislocation-sniper".to_string()),
            opportunity_id: uuid::Uuid::new_v4(),
            round_trip_id: uuid::Uuid::new_v4(),
            execution_role: arb_control_plane::types::ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::Dislocation,
            summary: format!("{} Perp Entry", sym),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(300.0),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.15),
            leg_results: vec![arb_control_plane::types::LegExecutionResult {
                leg_index: 0,
                client_order_id: "cid-0".to_string(),
                exchange: ExchangeId::Binance,
                symbol: sym.to_string(),
                instrument: InstrumentType::Perp,
                side,
                requested_qty: qty,
                filled_qty: qty,
                avg_fill_price: px,
                fee_usd: dec!(0.15),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: false,
                certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some(ord_id.to_string()),
                error: None,
                latency_us: 100,
                execution_microstructure: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: Some("bn-main".to_string()),
                quote_to_usd_fx: Some(Decimal::ONE),
            }],
            rollback_results: Vec::new(),
            total_latency_us: 100,
            timestamp_ms: 1_765_500_000_800,
            notes: "ok".to_string(),
        });
    }

    // Seed 2 open Perp positions on Binance for `inst-wick-dislocation-sniper`, plus 1 unattributed APT/USDT order
    let pos_sol = ExchangeSyncedPosition {
        uid: "bn-main:binance:SOL/USDT:SHORT".to_string(),
        account_id: "bn-main".to_string(),
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        instrument: InstrumentType::Perp,
        direction: "SHORT".to_string(),
        quantity: dec!(2.0),
        notional_usd: dec!(300.0),
        entry_price: dec!(151.0),
        mark_price: dec!(150.0),
        liquidation_price: Some(dec!(280.0)),
        unrealized_pnl_usd: dec!(2.0),
        cumulative_funding_usd: dec!(0.35),
        leverage: dec!(3),
        margin_mode: "cross".to_string(),
        margin_used_usd: dec!(100.0),
        updated_at_ms: 1_765_500_001_000,
    };
    let pos_eth = ExchangeSyncedPosition {
        uid: "bn-main:binance:ETH/USDT:LONG".to_string(),
        account_id: "bn-main".to_string(),
        exchange: ExchangeId::Binance,
        symbol: "ETH/USDT".to_string(),
        instrument: InstrumentType::Perp,
        direction: "LONG".to_string(),
        quantity: dec!(0.1),
        notional_usd: dec!(300.0),
        entry_price: dec!(2990.0),
        mark_price: dec!(3000.0),
        liquidation_price: Some(dec!(1800.0)),
        unrealized_pnl_usd: dec!(1.0),
        cumulative_funding_usd: dec!(-0.10),
        leverage: dec!(3),
        margin_mode: "cross".to_string(),
        margin_used_usd: dec!(100.0),
        updated_at_ms: 1_765_500_001_000,
    };
    let unattributed_pos = ExchangeSyncedPosition {
        uid: "bn-main:binance:APT/USDT:LONG".to_string(),
        account_id: "bn-main".to_string(),
        exchange: ExchangeId::Binance,
        symbol: "APT/USDT".to_string(),
        instrument: InstrumentType::Perp,
        direction: "LONG".to_string(),
        quantity: dec!(10.0),
        notional_usd: dec!(100.0),
        entry_price: dec!(10.0),
        mark_price: dec!(10.0),
        liquidation_price: None,
        unrealized_pnl_usd: Decimal::ZERO,
        cumulative_funding_usd: Decimal::ZERO,
        leverage: dec!(3),
        margin_mode: "cross".to_string(),
        margin_used_usd: dec!(33.0),
        updated_at_ms: 1_765_500_001_000,
    };
    let unattributed_order = arb_control_plane::types::ExchangeSyncedOrder {
        uid: "bn-main:ord-unattrib".to_string(),
        account_id: "bn-main".to_string(),
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        instrument: InstrumentType::Perp,
        order_id: "ord-unattrib".to_string(),
        client_order_id: "ord-unattrib".to_string(),
        side: Side::Buy,
        order_type: "LIMIT".to_string(),
        status: "FILLED".to_string(),
        price: dec!(150.0),
        avg_fill_price: dec!(150.0),
        orig_qty: dec!(1.0),
        executed_qty: dec!(1.0),
        notional_usd: dec!(150.0),
        reduce_only: false,
        created_at_ms: 1_765_500_000_000,
        updated_at_ms: 1_765_500_001_000,
    };
    engine.exchange_ledger.ingest_account_pull(AccountLedgerPullResult {
        account_id: "bn-main".to_string(),
        exchange: ExchangeId::Binance,
        synced_at_ms: 1_765_500_002_000,
        sync_ok: true,
        error_message: None,
        perp_wallet_balance_usd: None,
        perp_equity_usd: None,
        perp_initial_margin_usd: None,
        positions: vec![pos_sol, pos_eth, unattributed_pos],
        orders: vec![unattributed_order],
        trades: Vec::new(),
    });

    let app = build_router(engine.clone());
    let bearer = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;
    let inst_id = "inst-wick-dislocation-sniper"; // uses_spot = true, uses_perp = true, symbols = SOL/USDT, ETH/USDT, ARB/USDT

    // 1. Runtime detail includes strategy_ledger with 2 open perp positions & sellable SOL spot balance
    let rt_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/api/admin/instances/{}/runtime", inst_id))
                .header("authorization", &bearer)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rt_res.status(), StatusCode::OK);
    let rt_json: Value =
        serde_json::from_slice(&to_bytes(rt_res.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(rt_json["strategy_ledger"]["uses_spot"], true);
    assert_eq!(rt_json["strategy_ledger"]["uses_perp"], true);
    assert_eq!(
        rt_json["strategy_ledger"]["open_perp_positions"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        rt_json["strategy_ledger"]["order_history"]
            .as_array()
            .unwrap()
            .len(),
        0,
        "unattributed venue orders must not appear in strategy detail"
    );
    // 持仓汇总仅依赖交易所同步结果，状态列表不能包含账户信息。
    assert_eq!(rt_json["strategy_ledger"]["last_synced_at_ms"], 1_765_500_002_000_i64);
    assert_eq!(
        rt_json["strategy_ledger"]["account_statuses"],
        serde_json::json!([{"exchange": "binance", "sync_ok": true}])
    );
    let sol_spot = rt_json["strategy_ledger"]["spot_balances"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["exchange"] == "binance" && b["asset"] == "SOL")
        .expect("SOL spot balance");
    assert_eq!(sol_spot["can_market_sell"], true);

    // 2. Single-position close closes SOL/USDT only and archives it into position_history
    let close_one = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/admin/instances/{}/close-positions", inst_id))
                .header("authorization", &bearer)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "exchange": "binance", "symbol": "SOL/USDT" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(close_one.status(), StatusCode::OK);
    let c1_json: Value =
        serde_json::from_slice(&to_bytes(close_one.into_body(), usize::MAX).await.unwrap())
            .unwrap();
    assert_eq!(c1_json["close_report"]["total_closed"], 1);
    assert_eq!(
        c1_json["strategy_ledger"]["open_perp_positions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        c1_json["strategy_ledger"]["position_history"][0]["symbol"],
        "SOL/USDT"
    );

    // 3. One-click Spot sell liquidates SOL into USDT while preserving USDT quote cash
    let sell_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/admin/instances/{}/sell-spot", inst_id))
                .header("authorization", &bearer)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "exchange": "binance", "asset": "SOL" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sell_res.status(), StatusCode::OK);
    let sell_json: Value =
        serde_json::from_slice(&to_bytes(sell_res.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(sell_json["sell_report"]["sold_count"], 1);
    assert_eq!(engine.portfolio.spot_balance(ExchangeId::Binance, "SOL"), Decimal::ZERO);
    assert!(engine.portfolio.spot_balance(ExchangeId::Binance, "USDT") > dec!(390.0));

    // 4. Emergency Stop-Loss (`toggle` enabled=false + auto_close_positions=true) halts strategy & closes ETH/USDT
    let stop_res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/admin/instances/{}/toggle", inst_id))
                .header("authorization", &bearer)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "enabled": false, "auto_close_positions": true, "auto_sell_spot": false })
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stop_res.status(), StatusCode::OK);
    let stop_json: Value =
        serde_json::from_slice(&to_bytes(stop_res.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(stop_json["instance"]["enabled"], false);
    assert_eq!(
        stop_json["strategy_ledger"]["open_perp_positions"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        stop_json["strategy_ledger"]["position_history"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let _ = Side::Buy;
}

/// 验证纯合约策略与纯现货策略的详情账本按 `uses_perp`/`uses_spot` 严格隔离，并过滤零余额及无关钱包资产。
#[tokio::test]
async fn test_strategy_detail_ledger_isolates_perp_and_spot_scope_and_drops_zero_balances() {
    use arb_control_plane::execution::exchange_ledger::AccountLedgerPullResult;
    use arb_control_plane::rules::{StrategyArchetype, StrategyInstance};
    use arb_control_plane::types::{
        ExchangeId, ExchangeSyncedOrder, ExchangeSyncedPosition, ExchangeSyncedTrade,
        InstrumentType, Side,
    };

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    let mut spot_map = std::collections::HashMap::new();
    spot_map.insert("SOL".to_string(), dec!(1.5));
    spot_map.insert("DOGE".to_string(), Decimal::ZERO);
    spot_map.insert("BNB".to_string(), dec!(0.0053));
    spot_map.insert("USDT".to_string(), dec!(250.0));
    engine
        .portfolio
        .replace_exchange_spot_balances(ExchangeId::Binance, spot_map);

    let pos_sol = ExchangeSyncedPosition {
        uid: "bn-main:binance:SOL/USDT:LONG".to_string(),
        account_id: "bn-main".to_string(),
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        instrument: InstrumentType::Perp,
        direction: "LONG".to_string(),
        quantity: dec!(1.0),
        notional_usd: dec!(150.0),
        entry_price: dec!(149.0),
        mark_price: dec!(150.0),
        liquidation_price: None,
        unrealized_pnl_usd: dec!(1.0),
        cumulative_funding_usd: Decimal::ZERO,
        leverage: dec!(3),
        margin_mode: "cross".to_string(),
        margin_used_usd: dec!(50.0),
        updated_at_ms: 1_765_600_001_000,
    };
    let make_order = |instrument: InstrumentType, order_id: &str| ExchangeSyncedOrder {
        uid: format!("bn-main:{order_id}"),
        account_id: "bn-main".to_string(),
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        instrument,
        order_id: order_id.to_string(),
        client_order_id: order_id.to_string(),
        side: Side::Buy,
        order_type: "LIMIT".to_string(),
        status: "FILLED".to_string(),
        price: dec!(150.0),
        avg_fill_price: dec!(150.0),
        orig_qty: dec!(1.0),
        executed_qty: dec!(1.0),
        notional_usd: dec!(150.0),
        reduce_only: false,
        created_at_ms: 1_765_600_000_000,
        updated_at_ms: 1_765_600_001_000,
    };
    let make_trade = |instrument: InstrumentType, trade_id: &str, order_id: &str| {
        ExchangeSyncedTrade {
            uid: format!("bn-main:{trade_id}"),
            account_id: "bn-main".to_string(),
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".to_string(),
            instrument,
            trade_id: trade_id.to_string(),
            order_id: order_id.to_string(),
            side: Side::Buy,
            role: "taker".to_string(),
            price: dec!(150.0),
            qty: dec!(1.0),
            quote_qty_usd: dec!(150.0),
            fee: dec!(0.05),
            fee_asset: "USDT".to_string(),
            realized_pnl_usd: Decimal::ZERO,
            timestamp_ms: 1_765_600_001_000,
        }
    };
    let make_exec = |inst_id: &str, instrument: InstrumentType, ord_id: &str, sym: &str, qty: Decimal, ts: i64| {
        arb_control_plane::types::ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: uuid::Uuid::new_v4(),
            execution_instance_id: Some(inst_id.to_string()),
            opportunity_id: uuid::Uuid::new_v4(),
            round_trip_id: uuid::Uuid::new_v4(),
            execution_role: arb_control_plane::types::ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::Dislocation,
            summary: format!("{} {}", inst_id, sym),
            status: ExecutionStatus::Filled,
            notional_usd: qty * dec!(150.0),
            calibrated_ev_usd: None,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: dec!(0.05),
            leg_results: vec![arb_control_plane::types::LegExecutionResult {
                leg_index: 0,
                client_order_id: "cid-0".to_string(),
                exchange: ExchangeId::Binance,
                symbol: sym.to_string(),
                instrument,
                side: Side::Buy,
                requested_qty: qty,
                filled_qty: qty,
                avg_fill_price: dec!(150.0),
                fee_usd: dec!(0.05),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: false,
                certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some(ord_id.to_string()),
                error: None,
                latency_us: 90,
                execution_microstructure: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: Some("bn-main".to_string()),
                quote_to_usd_fx: Some(Decimal::ONE),
            }],
            rollback_results: Vec::new(),
            total_latency_us: 90,
            timestamp_ms: ts,
            notes: "ok".to_string(),
        }
    };

    let exec_perp = make_exec("test-pure-perp", InstrumentType::Perp, "ord-perp", "SOL/USDT", dec!(1.0), 1_765_600_001_000);
    let exec_spot = make_exec("test-pure-spot", InstrumentType::Spot, "ord-spot", "SOL/USDT", dec!(1.5), 1_765_600_001_000);
    let exec_deleted = make_exec("deleted-old-strat", InstrumentType::Perp, "ord-old", "APT/USDT", dec!(5.0), 1_765_599_000_000);

    engine
        .exchange_ledger
        .ingest_account_pull(AccountLedgerPullResult {
            account_id: "bn-main".to_string(),
            exchange: ExchangeId::Binance,
            synced_at_ms: 1_765_600_002_000,
            sync_ok: true,
            error_message: None,
            perp_wallet_balance_usd: None,
            perp_equity_usd: None,
            perp_initial_margin_usd: None,
            positions: vec![pos_sol],
            orders: vec![
                make_order(InstrumentType::Perp, "ord-perp"),
                make_order(InstrumentType::Spot, "ord-spot"),
                make_order(InstrumentType::Perp, "ord-manual"),
                make_order(InstrumentType::Perp, "ord-old"),
            ],
            trades: vec![
                make_trade(InstrumentType::Perp, "tr-perp", "ord-perp"),
                make_trade(InstrumentType::Spot, "tr-spot", "ord-spot"),
                make_trade(InstrumentType::Perp, "tr-manual", "ord-manual"),
                make_trade(InstrumentType::Perp, "tr-old", "ord-old"),
            ],
        });
    // 模拟交易所自动平仓同步归档的未归属历史仓位
    engine.exchange_ledger.ingest_account_pull(AccountLedgerPullResult {
        account_id: "bn-main".to_string(),
        exchange: ExchangeId::Binance,
        synced_at_ms: 1_765_600_010_000,
        sync_ok: true,
        error_message: None,
        perp_wallet_balance_usd: None,
        perp_equity_usd: None,
        perp_initial_margin_usd: None,
        positions: vec![ExchangeSyncedPosition {
            uid: "bn-main:binance:APT/USDT:LONG".to_string(),
            account_id: "bn-main".to_string(),
            exchange: ExchangeId::Binance,
            symbol: "APT/USDT".to_string(),
            instrument: InstrumentType::Perp,
            direction: "LONG".to_string(),
            quantity: dec!(10.0),
            notional_usd: dec!(100.0),
            entry_price: dec!(10.0),
            mark_price: dec!(10.2),
            liquidation_price: None,
            unrealized_pnl_usd: dec!(2.0),
            cumulative_funding_usd: Decimal::ZERO,
            leverage: dec!(3),
            margin_mode: "cross".to_string(),
            margin_used_usd: dec!(33.0),
            updated_at_ms: 1_765_600_010_000,
        }],
        orders: Vec::new(),
        trades: Vec::new(),
    });
    engine.exchange_ledger.ingest_account_pull(AccountLedgerPullResult {
        account_id: "bn-main".to_string(),
        exchange: ExchangeId::Binance,
        synced_at_ms: 1_765_600_020_000,
        sync_ok: true,
        error_message: None,
        perp_wallet_balance_usd: None,
        perp_equity_usd: None,
        perp_initial_margin_usd: None,
        positions: Vec::new(),
        orders: vec![
            make_order(InstrumentType::Perp, "ord-perp"),
            make_order(InstrumentType::Spot, "ord-spot"),
            make_order(InstrumentType::Perp, "ord-manual"),
            make_order(InstrumentType::Perp, "ord-old"),
        ],
        trades: vec![
            make_trade(InstrumentType::Perp, "tr-perp", "ord-perp"),
            make_trade(InstrumentType::Spot, "tr-spot", "ord-spot"),
            make_trade(InstrumentType::Perp, "tr-manual", "ord-manual"),
            make_trade(InstrumentType::Perp, "tr-old", "ord-old"),
        ],
    });

    let perp_inst = StrategyInstance {
        instance_id: "test-pure-perp".to_string(),
        name: "Pure Perp CTA".to_string(),
        archetype: StrategyArchetype::QuantMtfTrendTrailing,
        symbols: vec!["SOL/USDT".to_string(), "DOGE/USDT".to_string(), "APT/USDT".to_string()],
        account_ids: vec!["bn-main".to_string()],
        ..StrategyInstance::default()
    };
    let spot_inst = StrategyInstance {
        instance_id: "test-pure-spot".to_string(),
        name: "Pure Spot Spatial".to_string(),
        archetype: StrategyArchetype::SpatialTakerTaker,
        symbols: vec!["SOL/USDT".to_string(), "DOGE/USDT".to_string()],
        account_ids: vec!["bn-main".to_string()],
        ..StrategyInstance::default()
    };
    let zero_inst = StrategyInstance {
        instance_id: "zero-trade-canary".to_string(),
        name: "Zero Trade Canary".to_string(),
        archetype: StrategyArchetype::QuantMtfTrendTrailing,
        symbols: vec!["SOL/USDT".to_string(), "APT/USDT".to_string()],
        account_ids: vec!["bn-main".to_string()],
        ..StrategyInstance::default()
    };
    engine
        .rule_engine
        .upsert_instance_cas(perp_inst.clone(), None)
        .unwrap();
    engine
        .rule_engine
        .upsert_instance_cas(spot_inst.clone(), None)
        .unwrap();
    engine
        .rule_engine
        .upsert_instance_cas(zero_inst.clone(), None)
        .unwrap();

    // 通过启动批量水合验证：已删除旧策略的 `execution_instance_id` 不得被覆盖或串给存活策略，存活策略应自动水合 `recent_executions`。
    engine.rule_engine.hydrate_canonical_ledger_batch(
        &[exec_perp.clone(), exec_spot.clone(), exec_deleted.clone()],
        &[],
        Some(&engine.account_registry),
    );
    let hydrated_deleted = engine
        .rule_engine
        .round_trip_ledger()
        .list_executions()
        .into_iter()
        .find(|r| r.execution_id == exec_deleted.execution_id)
        .expect("deleted strategy execution preserved");
    assert_eq!(
        hydrated_deleted.execution_instance_id.as_deref(),
        Some("deleted-old-strat")
    );
    let hydrated_perp_view = engine
        .rule_engine
        .get_instance_monitor_view(
            "test-pure-perp",
            &engine.account_registry,
            &engine.fleet.snapshot(&engine),
        )
        .expect("perp view hydrated");
    assert_eq!(hydrated_perp_view.recent_executions.len(), 1);
    assert_eq!(hydrated_perp_view.recent_executions[0].execution_id, exec_perp.execution_id);

    // 重新补入一条有归属 SOL 持仓，以验证 `test-pure-perp` 仅看到自己的持仓而看不到 `APT/USDT` 未归属平仓历史。
    engine.exchange_ledger.ingest_account_pull(AccountLedgerPullResult {
        account_id: "bn-main".to_string(),
        exchange: ExchangeId::Binance,
        synced_at_ms: 1_765_600_025_000,
        sync_ok: true,
        error_message: None,
        perp_wallet_balance_usd: None,
        perp_equity_usd: None,
        perp_initial_margin_usd: None,
        positions: vec![ExchangeSyncedPosition {
            uid: "bn-main:binance:SOL/USDT:LONG".to_string(),
            account_id: "bn-main".to_string(),
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".to_string(),
            instrument: InstrumentType::Perp,
            direction: "LONG".to_string(),
            quantity: dec!(1.0),
            notional_usd: dec!(150.0),
            entry_price: dec!(149.0),
            mark_price: dec!(150.0),
            liquidation_price: None,
            unrealized_pnl_usd: dec!(1.0),
            cumulative_funding_usd: Decimal::ZERO,
            leverage: dec!(3),
            margin_mode: "cross".to_string(),
            margin_used_usd: dec!(50.0),
            updated_at_ms: 1_765_600_025_000,
        }],
        orders: vec![
            make_order(InstrumentType::Perp, "ord-perp"),
            make_order(InstrumentType::Spot, "ord-spot"),
            make_order(InstrumentType::Perp, "ord-manual"),
            make_order(InstrumentType::Perp, "ord-old"),
        ],
        trades: vec![
            make_trade(InstrumentType::Perp, "tr-perp", "ord-perp"),
            make_trade(InstrumentType::Spot, "tr-spot", "ord-spot"),
            make_trade(InstrumentType::Perp, "tr-manual", "ord-manual"),
            make_trade(InstrumentType::Perp, "tr-old", "ord-old"),
        ],
    });

    let perp_ledger = engine.build_strategy_detail_ledger(&perp_inst);
    assert_eq!(perp_ledger["uses_spot"], false);
    assert_eq!(perp_ledger["uses_perp"], true);
    assert_eq!(perp_ledger["spot_balances"].as_array().unwrap().len(), 0);
    assert_eq!(perp_ledger["open_perp_positions"].as_array().unwrap().len(), 1);
    // `SOL/USDT` 属于 `test-pure-perp` 自己的已平仓历史，而未归属的 `APT/USDT` 平仓归档必须被彻底过滤。
    let perp_hist = perp_ledger["position_history"].as_array().unwrap();
    assert_eq!(perp_hist.len(), 1);
    assert_eq!(perp_hist[0]["symbol"], "SOL/USDT");
    assert_eq!(perp_ledger["order_history"].as_array().unwrap().len(), 1);
    assert_eq!(perp_ledger["order_history"][0]["order_id"], "ord-perp");
    assert_eq!(perp_ledger["trade_history"].as_array().unwrap().len(), 1);
    assert_eq!(perp_ledger["trade_history"][0]["trade_id"], "tr-perp");

    let spot_ledger = engine.build_strategy_detail_ledger(&spot_inst);
    assert_eq!(spot_ledger["uses_spot"], true);
    assert_eq!(spot_ledger["uses_perp"], false);
    assert_eq!(spot_ledger["open_perp_positions"].as_array().unwrap().len(), 0);
    assert_eq!(spot_ledger["open_hedged_positions"].as_array().unwrap().len(), 0);
    assert_eq!(spot_ledger["position_history"].as_array().unwrap().len(), 0);
    let spots = spot_ledger["spot_balances"].as_array().unwrap();
    assert_eq!(spots.len(), 1);
    assert_eq!(spots[0]["asset"], "SOL");
    assert_eq!(spot_ledger["order_history"].as_array().unwrap().len(), 1);
    assert_eq!(spot_ledger["order_history"][0]["order_id"], "ord-spot");
    assert_eq!(spot_ledger["trade_history"].as_array().unwrap().len(), 1);
    assert_eq!(spot_ledger["trade_history"][0]["trade_id"], "tr-spot");

    // 零成交新策略不得看到同账户任何未归属/其他策略的持仓、历史、委托、成交或底仓。
    let zero_ledger = engine.build_strategy_detail_ledger(&zero_inst);
    assert_eq!(zero_ledger["open_perp_positions"].as_array().unwrap().len(), 0);
    assert_eq!(zero_ledger["open_hedged_positions"].as_array().unwrap().len(), 0);
    assert_eq!(zero_ledger["position_history"].as_array().unwrap().len(), 0);
    assert_eq!(zero_ledger["order_history"].as_array().unwrap().len(), 0);
    assert_eq!(zero_ledger["trade_history"].as_array().unwrap().len(), 0);
    assert_eq!(zero_ledger["executions"].as_array().unwrap().len(), 0);
    assert_eq!(zero_ledger["spot_balances"].as_array().unwrap().len(), 0);
}

/// 验证暂停新单精确原因与解决办法文案输出，并验证空仓未校准实盘实例清理保留影子观测策略。
#[tokio::test]
async fn test_strategy_status_cause_and_prune_uncalibrated_live_instances() {
    use arb_control_plane::rules::{
        InstanceLifecycleStage, PauseNewOrdersCause, StrategyArchetype, StrategyInstance,
    };

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    engine.set_paused(false);
    let legacy_id = "legacy-uncalibrated-live";
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: legacy_id.to_string(),
                name: "Legacy Uncalibrated CTA".to_string(),
                archetype: StrategyArchetype::QuantMtfTrendTrailing,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                pause_new_orders: true,
                pause_new_orders_cause: Some(PauseNewOrdersCause::ModelAdmissionQuarantine),
                symbols: vec!["SOL/USDT".to_string()],
                ..StrategyInstance::default()
            },
            None,
        )
        .unwrap();
    let snap = engine.dashboard_snapshot();
    let legacy_view = snap
        .live_strategies
        .iter()
        .find(|v| v.instance_id == legacy_id)
        .expect("legacy live monitor view");
    // 无在线 Worker 时优先报告节点缺失挂起并给出可执行解决办法。
    assert_eq!(legacy_view.status_code, "risk_suspended");
    assert!(legacy_view
        .status_reason_zh
        .as_deref()
        .unwrap_or_default()
        .contains("在线执行节点"));
    assert!(legacy_view
        .status_resolution_zh
        .as_deref()
        .unwrap_or_default()
        .contains("arb-worker"));

    // 直接核验未绑定模型的实盘准入诊断同时输出原因与解决办法。
    let ((model_reason_zh, _), (model_res_zh, _)) = engine
        .rule_engine
        .diagnose_live_model_admission(legacy_id, chrono::Utc::now().timestamp_millis())
        .expect("uncalibrated live instance should fail model admission diagnosis");
    assert!(model_reason_zh.contains("未绑定"));
    assert!(model_res_zh.contains("仅停用策略"));

    let _ = engine.rule_engine.set_instance_pause_new_orders_with_cause(
        legacy_id,
        true,
        Some(PauseNewOrdersCause::ManualPositionUnwind),
    );
    let shadow_id = "shadow-keep-me";
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: shadow_id.to_string(),
                name: "Shadow Observer".to_string(),
                archetype: StrategyArchetype::SpatialTakerTaker,
                stage: InstanceLifecycleStage::ShadowPaper,
                enabled: true,
                symbols: vec!["BTC/USDT".to_string()],
                ..StrategyInstance::default()
            },
            None,
        )
        .unwrap();

    let prune_report = engine.prune_uncalibrated_flat_live_instances();
    assert_eq!(prune_report["ok"], true);
    let pruned = prune_report["pruned_instance_ids"].as_array().unwrap();
    assert!(pruned.iter().any(|v| v.as_str() == Some(legacy_id)));
    assert!(engine.rule_engine.get_instance(legacy_id).is_none());
    assert!(engine.rule_engine.get_instance(shadow_id).is_some());
}

#[tokio::test]
async fn test_per_strategy_independent_loss_protection_unwind_isolation_and_rearm() {
    use arb_control_plane::execution::exchange_ledger::AccountLedgerPullResult;
    use arb_control_plane::persistence::ConfigManager;
    use arb_control_plane::rules::{
        InstanceLifecycleStage, LossProtectionAction, StrategyArchetype, StrategyInstance,
    };
    use arb_control_plane::subscription::DepthTier;
    use arb_control_plane::types::{
        ExchangeId, ExchangeSyncedPosition, FeedSource, InstrumentType, OrderBookSnapshot,
        PriceLevel, VenueLatencyProbe, WorkerHeartbeatRequest, WorkerRegisterRequest,
    };

    let tmp_dir = std::env::temp_dir().join(format!("arb_loss_guard_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let cfg_mgr = ConfigManager::new(SystemConfig::paper_sandbox_default(), Some(&tmp_dir));
    let engine = ArbitrageEngine::try_new_with_persistence(cfg_mgr, Some(&tmp_dir)).unwrap();
    // 清理默认演示实例，避免与本用例的 (bn-main, SOL/USDT) 实盘独占校验冲突
    for existing in engine.rule_engine.list_instances() {
        engine.rule_engine.delete_instance(&existing.instance_id);
    }
    let now = Utc::now().timestamp_millis();

    for (ex, sym, px) in [
        (ExchangeId::Binance, "SOL/USDT", dec!(150.0)),
        (ExchangeId::Okx, "ETH/USDT", dec!(2500.0)),
    ] {
        engine.store.update_book(OrderBookSnapshot {
            exchange: ex,
            symbol: sym.to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel {
                price: px - dec!(0.10),
                quantity: dec!(200.0),
            }],
            asks: vec![PriceLevel {
                price: px + dec!(0.10),
                quantity: dec!(200.0),
            }],
            sequence: 1,
            timestamp_ms: now,
            source: FeedSource::Simulated,
        });
    }

    // Strategy A: ProductionLive on Binance + Bybit SOL/USDT, $10.00 independent loss guard with StopAndUnwind
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "strat-loss-guard-a".to_string(),
                name: "实盘策略A-独立亏损10U保护".to_string(),
                archetype: StrategyArchetype::PerpSpatialTaker,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                allocated_capital_usd: dec!(500),
                symbols: vec!["SOL/USDT".to_string()],
                account_ids: vec!["bn-main".to_string(), "bybit-uta-01".to_string()],
                depth_tier: DepthTier::L2Top5,
                min_net_spread_bps: dec!(5.0),
                order_notional_usd: dec!(50),
                max_loss_usd: dec!(10.0),
                loss_protection_action: LossProtectionAction::StopAndUnwind,
                ..Default::default()
            },
            None,
        )
        .unwrap();

    // Strategy B: ProductionLive on OKX ETH/USDT, $50.00 independent loss guard (must stay running!)
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "strat-loss-guard-b".to_string(),
                name: "实盘策略B-独立亏损50U保护".to_string(),
                archetype: StrategyArchetype::DerivativesFundingLifecycle,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                allocated_capital_usd: dec!(1000),
                symbols: vec!["ETH/USDT".to_string()],
                account_ids: vec!["okx-uta-01".to_string()],
                depth_tier: DepthTier::L2Top5,
                min_net_spread_bps: dec!(5.0),
                order_notional_usd: dec!(50),
                max_loss_usd: dec!(50.0),
                loss_protection_action: LossProtectionAction::StopAndUnwind,
                ..Default::default()
            },
            None,
        )
        .unwrap();
    let _ = engine.reconcile_subscriptions();

    let reg_sync = engine
        .fleet
        .register_worker(
            WorkerRegisterRequest {
                node_id: "worker-loss-guard-01".to_string(),
                hostname: "tyo".to_string(),
                region: "ap-northeast-1".to_string(),
                zone: "az1".to_string(),
                listen_addr: "127.0.0.1:9091".to_string(),
                worker_shards: 2,
                venue_latencies: vec![
                    VenueLatencyProbe {
                        exchange: ExchangeId::Binance,
                        rtt_ms: 3,
                    },
                    VenueLatencyProbe {
                        exchange: ExchangeId::Bybit,
                        rtt_ms: 4,
                    },
                    VenueLatencyProbe {
                        exchange: ExchangeId::Okx,
                        rtt_ms: 4,
                    },
                ],
                tags: Vec::new(),
                binary_version: "4.0.0".to_string(),
            },
            &engine,
        )
        .unwrap();
    let lease_a = reg_sync
        .assigned_leases
        .iter()
        .find(|l| l.instance_id == "strat-loss-guard-a")
        .expect("Strategy A lease");
    assert!(lease_a.enabled);
    assert_eq!(lease_a.remaining_loss_budget_usd, Some(dec!(10.0)));

    // Step 1: -$4.50 realized loss alone does NOT trip the $10.00 limit
    let mk_loss_exec = |loss_usd: Decimal, ts: i64| {
        let eid = uuid::Uuid::new_v4();
        arb_control_plane::types::ExecutionReport {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            execution_id: eid,
            execution_instance_id: Some("strat-loss-guard-a".into()),
            opportunity_id: eid,
            round_trip_id: eid,
            execution_role: arb_control_plane::types::ExecutionRole::Atomic,
            cost_model_version: None,
            strategy: StrategyKind::Spatial,
            summary: format!("Loss test -${loss_usd}"),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(1000),
            calibrated_ev_usd: None,
            realized_pnl_usd: -loss_usd,
            total_fees_usd: Decimal::ZERO,
            leg_results: vec![
                arb_control_plane::types::LegExecutionResult {
                    leg_index: 0,
                    client_order_id: "cid-0".into(),
                    exchange: ExchangeId::Binance,
                    symbol: "SOL/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: arb_control_plane::types::Side::Buy,
                    requested_qty: Decimal::ONE,
                    filled_qty: Decimal::ONE,
                    avg_fill_price: dec!(1000),
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: Some("bn-main".into()),
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some(format!("lg-buy-{ts}")),
                    error: None,
                    latency_us: 100,
                    execution_microstructure: None,
                },
                arb_control_plane::types::LegExecutionResult {
                    leg_index: 1,
                    client_order_id: "cid-1".into(),
                    exchange: ExchangeId::Bybit,
                    symbol: "SOL/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: arb_control_plane::types::Side::Sell,
                    requested_qty: Decimal::ONE,
                    filled_qty: Decimal::ONE,
                    avg_fill_price: dec!(1000) - loss_usd,
                    fee_usd: Decimal::ZERO,
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    account_id: Some("bybit-uta-01".into()),
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: false,
                    certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some(format!("lg-sell-{ts}")),
                    error: None,
                    latency_us: 100,
                    execution_microstructure: None,
                },
            ],
            rollback_results: Vec::new(),
            total_latency_us: 200,
            timestamp_ms: ts,
            notes: "loss guard canonical test".into(),
        }
    };
    engine.rule_engine.record_instance_execution(
        "strat-loss-guard-a",
        &mk_loss_exec(dec!(4.50), now + 1),
        false,
    );
    assert!(engine
        .evaluate_all_strategies_loss_protection()
        .await
        .is_empty());

    // Step 2: Open Perp position on bn-main SOL/USDT adds -$6.20 unrealized floating loss -> total -$10.70 >= $10.00!
    engine.portfolio.replace_exchange_perp_positions(
        ExchangeId::Binance,
        std::collections::HashMap::from([("SOL/USDT".to_string(), dec!(2.0))]),
    );
    engine.exchange_ledger.ingest_account_pull(AccountLedgerPullResult {
        account_id: "bn-main".to_string(),
        exchange: ExchangeId::Binance,
        synced_at_ms: now,
        sync_ok: true,
        error_message: None,
        perp_wallet_balance_usd: None,
        perp_equity_usd: None,
        perp_initial_margin_usd: None,
        positions: vec![ExchangeSyncedPosition {
            uid: "bn-main:binance:SOL/USDT:LONG".to_string(),
            account_id: "bn-main".to_string(),
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".to_string(),
            instrument: InstrumentType::Perp,
            direction: "LONG".to_string(),
            quantity: dec!(2.0),
            entry_price: dec!(153.10),
            mark_price: dec!(150.00),
            notional_usd: dec!(300.00),
            unrealized_pnl_usd: dec!(-6.20),
            cumulative_funding_usd: Decimal::ZERO,
            leverage: dec!(3),
            liquidation_price: Some(dec!(105.0)),
            margin_mode: "cross".to_string(),
            margin_used_usd: dec!(100.0),
            updated_at_ms: now,
        }],
        orders: Vec::new(),
        trades: Vec::new(),
    });

    let tripped = engine.evaluate_all_strategies_loss_protection().await;
    assert_eq!(tripped, vec!["strat-loss-guard-a".to_string()]);

    // Verify Strategy A halted & auto-closed its SOL/USDT position, while Strategy B & global breaker stay untouched
    let inst_a = engine.rule_engine.get_instance("strat-loss-guard-a").unwrap();
    assert!(!inst_a.enabled);
    assert!(inst_a.loss_guard_tripped);
    assert!(inst_a
        .loss_guard_reason
        .as_deref()
        .unwrap_or_default()
        .contains("10.70"));
    assert_eq!(
        engine.portfolio.perp_position(ExchangeId::Binance, "SOL/USDT"),
        Decimal::ZERO,
        "StopAndUnwind must automatically market-close Strategy A's open Perp position"
    );
    assert_eq!(
        engine.exchange_ledger.snapshot(50, 50).closed_positions.len(),
        1,
        "Auto-unwound position must be recorded in closed position history"
    );

    let inst_b = engine.rule_engine.get_instance("strat-loss-guard-b").unwrap();
    assert!(
        inst_b.enabled && !inst_b.loss_guard_tripped,
        "Strategy B must remain unaffected by Strategy A's independent loss guard"
    );
    assert!(
        !engine.risk_engine.is_circuit_breaker_active(),
        "Global circuit breaker must NOT trip when single-strategy loss guard triggers"
    );

    // Worker heartbeat sees Strategy A lease disabled & budget 0, Strategy B lease still active
    let hb_sync = engine
        .fleet
        .heartbeat_worker(
            WorkerHeartbeatRequest {
                node_id: "worker-loss-guard-01".to_string(),
                cpu_usage_pct: dec!(10.0),
                memory_mb: 128,
                worker_shards: 2,
                active_ws_streams: 4,
                venue_latencies: Vec::new(),
                processed_ticks_total: 100,
                opportunities_total: 2,
                fills_total: 1,
                realized_pnl_usd: dec!(-4.50),
                current_exposure_usd: Decimal::ZERO,
                outbox_buffered: 0,
                in_flight_legs: 0,
                active_exposure_instance_ids: Vec::new(),
                shard_runtime: None,
                command_acks: Vec::new(),
            },
            &engine,
        )
        .unwrap();
    assert!(
        !hb_sync
            .assigned_leases
            .iter()
            .any(|l| l.instance_id == "strat-loss-guard-a" && l.enabled),
        "Tripped Strategy A must not remain enabled on worker leases"
    );
    assert!(
        hb_sync
            .assigned_leases
            .iter()
            .any(|l| l.instance_id == "strat-loss-guard-b" && l.enabled),
        "Strategy B lease must continue running uninterrupted"
    );

    // Step 3: Even after additional realized loss (-$11.50 total), manual toggle(enabled=true) re-arms baseline
    engine.rule_engine.record_instance_execution(
        "strat-loss-guard-a",
        &mk_loss_exec(dec!(7.00), now + 2),
        false,
    );
    let app = build_router(engine.clone());
    let bearer = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;
    let rearm_res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/instances/strat-loss-guard-a/toggle")
                .header("authorization", &bearer)
                .header("content-type", "application/json")
                .body(Body::from(json!({ "enabled": true }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rearm_res.status(), StatusCode::OK);

    let rearmed_a = engine.rule_engine.get_instance("strat-loss-guard-a").unwrap();
    assert!(rearmed_a.enabled);
    assert!(!rearmed_a.loss_guard_tripped);
    assert_eq!(rearmed_a.realized_pnl_usd, dec!(-11.50));
    assert_eq!(rearmed_a.loss_guard_baseline_pnl_usd, dec!(-11.50));
    assert_eq!(rearmed_a.remaining_loss_budget_usd(Decimal::ZERO), Some(dec!(10.0)));
    assert!(
        engine
            .evaluate_all_strategies_loss_protection()
            .await
            .is_empty(),
        "Re-armed strategy must get a fresh $10.00 loss budget from current PnL baseline"
    );
    let _ = std::fs::remove_dir_all(tmp_dir);
}

#[test]
fn test_cross_perp_funding_signed_apr_legacy_healing_static_dedup_and_quant_serde_alignment() {
    use arb_control_plane::rules::StrategyArchetype;
    use arb_control_plane::types::{
        ArbitrageOpportunity, ExchangeId, ExecutionReport, ExecutionStatus, FeedSource,
        FundingRateTick, InstrumentType, LegExecutionResult, PlannedLeg, Side, StrategyKind,
    };

    // 1. StrategyArchetype quant serde names match frontend `<select>` values AND legacy DB aliases
    let ml_json = serde_json::to_string(&StrategyArchetype::QuantSelfEvolvingMl).unwrap();
    assert_eq!(ml_json, "\"quant_ml_gbdt\"");
    let from_new: StrategyArchetype = serde_json::from_str("\"quant_ml_gbdt\"").unwrap();
    let from_legacy: StrategyArchetype = serde_json::from_str("\"quant_self_evolving_ml\"").unwrap();
    assert_eq!(from_new, StrategyArchetype::QuantSelfEvolvingMl);
    assert_eq!(from_legacy, StrategyArchetype::QuantSelfEvolvingMl);

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    let now = Utc::now().timestamp_millis();
    engine
        .store
        .set_funding_interval_hours(ExchangeId::Hyperliquid, "ATOM/USDT", 1);
    engine
        .store
        .set_funding_interval_hours(ExchangeId::Binance, "ATOM/USDT", 8);

    for (ex, bid, ask) in [
        (ExchangeId::Hyperliquid, dec!(0.9855), dec!(0.9860)),
        (ExchangeId::Binance, dec!(0.9860), dec!(0.9865)),
    ] {
        engine.store.update_book(make_book(
            ex,
            "ATOM/USDT",
            InstrumentType::Perp,
            vec![(bid, dec!(1000))],
            vec![(ask, dec!(1000))],
            now,
        ));
    }
    // Live scenario: Long Hyperliquid (-7.785 bps / 1h = +681.9% receive) + Short Binance (-1.29 bps / 8h = -14.1% pay) => ~ +667.8% NET POSITIVE APR!
    engine.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hyperliquid,
        symbol: "ATOM/USDT".to_string(),
        funding_rate: dec!(-0.0007785),
        mark_price: dec!(0.9858),
        index_price: dec!(0.9858),
        next_funding_time_ms: now + 3_600_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    engine.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "ATOM/USDT".to_string(),
        funding_rate: dec!(-0.000129),
        mark_price: dec!(0.9864),
        index_price: dec!(0.9864),
        next_funding_time_ms: now + 3_600_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });

    let mut exec = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_instance_id: Some("carry-a".into()),
        execution_id: uuid::Uuid::new_v4(),
        opportunity_id: uuid::Uuid::new_v4(),
        round_trip_id: uuid::Uuid::new_v4(),
        execution_role: arb_control_plane::types::ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::FundingRate,
        summary: "ATOM/USDT Cross-Perp Carry".to_string(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(25.0),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(-0.02),
        total_fees_usd: dec!(0.02),
        leg_results: vec![
            LegExecutionResult {
                leg_index: 0,
                client_order_id: "cid-0".to_string(),
                exchange: ExchangeId::Hyperliquid,
                symbol: "ATOM/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(25.32),
                filled_qty: dec!(25.32),
                avg_fill_price: dec!(0.9860),
                fee_usd: dec!(0.01),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: false,
                certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("hl-1".to_string()),
                error: None,
                latency_us: 100,
                execution_microstructure: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
            },
            LegExecutionResult {
                leg_index: 1,
                client_order_id: "cid-1".to_string(),
                exchange: ExchangeId::Binance,
                symbol: "ATOM/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                requested_qty: dec!(25.32),
                filled_qty: dec!(25.32),
                avg_fill_price: dec!(0.9862),
                fee_usd: dec!(0.01),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: false,
                certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("bn-1".to_string()),
                error: None,
                latency_us: 100,
                execution_microstructure: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
            },
        ],
        rollback_results: Vec::new(),
        total_latency_us: 200,
        timestamp_ms: now - 30_000,
        notes: "Cross-perp carry".to_string(),
    };
    engine
        .position_mgr
        .record_funding_entry_with_interval(&exec, dec!(75.0), 1);
    let to_exit = engine.position_mgr.mark_to_market(&engine.store, dec!(5.0));
    assert!(
        to_exit.is_empty(),
        "Positive +667% net carry position must NOT trigger auto-exit"
    );
    let pos = engine
        .position_mgr
        .all_positions()
        .into_iter()
        .find(|p| p.symbol == "ATOM/USDT")
        .unwrap();
    assert_eq!(pos.position_archetype, "cross_perp_funding");
    assert_eq!(pos.short_exchange, Some(ExchangeId::Binance));
    assert!(
        pos.current_apr_pct > dec!(650.0),
        "Signed net carry APR must be positive (+667%), got {}",
        pos.current_apr_pct
    );

    // Now flip Hyperliquid funding to +3.0 bps/1h (Long pays -262.8% APR -> net negative carry) -> MUST trigger auto-exit!
    engine.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hyperliquid,
        symbol: "ATOM/USDT".to_string(),
        funding_rate: dec!(0.00030),
        mark_price: dec!(0.9858),
        index_price: dec!(0.9858),
        next_funding_time_ms: now + 3_600_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    let to_exit_after_flip = engine.position_mgr.mark_to_market(&engine.store, dec!(5.0));
    assert_eq!(
        to_exit_after_flip,
        vec![pos.id],
        "Inverted negative funding carry must automatically trigger exit"
    );

    // 同一实例重复加仓只记一次，第二个实际参与的实例加入开仓名单。
    assert_eq!(pos.opening_strategy_ids, ["carry-a"]);
    for id in ["carry-a", "carry-b"] {
        exec.execution_id = uuid::Uuid::new_v4();
        exec.execution_instance_id = Some(id.into());
        engine.position_mgr.record_funding_entry_with_interval(&exec, dec!(75.0), 1);
    }
    let records = engine.strategy_records();
    let hedge = records["hedges"].as_array().unwrap().iter()
        .find(|row| row["symbol"] == "ATOM/USDT").unwrap();
    assert_eq!(hedge["strategy_ids"], serde_json::json!(["carry-a", "carry-b"]));

    // 导出保留实例、回滚失败状态和逐腿回报，包含引号的描述仍在单个字段中。
    exec.status = ExecutionStatus::RollbackFailed;
    exec.summary = "=1,\"test\"".into();
    exec.rollback_results.push(exec.leg_results[0].clone());
    engine.record_execution(exec);
    let csv = engine.export_executions_csv();
    assert!(csv.contains("execution_instance_id,leg_results,rollback_results"));
    assert!(csv.contains(",RollbackFailed,"));
    assert!(csv.contains(r#""'=1,""test""","carry-b","["#));
    assert_eq!(csv.matches("hl-1").count(), 2);

    // 3. Static 1-tick spread spam is suppressed until spread jumps >= 0.5 bps
    let mk_atom_opp = |edge_bps: Decimal| ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: uuid::Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: arb_control_plane::types::AlgorithmId::SpatialMakerTaker,
        route_key: "maker_taker:ATOM/USDT:bybit:binance".to_string(),
        summary: "Static tick spread test".to_string(),
        raw_spread_bps: edge_bps + dec!(7.8),
        estimated_cost_bps: dec!(7.8),
        factor_score_bps: edge_bps,
        edge_estimate: None,
        notional_usd: dec!(1500),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Bybit,
            symbol: "ATOM/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: dec!(0.985),
            quantity: dec!(1522),
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: now,
            intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
    assert!(engine.ingest_remote_opportunity(mk_atom_opp(dec!(2.35))));
    assert!(!engine.ingest_remote_opportunity(mk_atom_opp(dec!(2.36))));
    assert!(engine.ingest_remote_opportunity(mk_atom_opp(dec!(3.10))));
}

#[test]
fn test_hyperliquid_1h_apr_no_8x_multiplication_and_funding_ledger_sync() {
    use std::collections::HashMap;
    use arb_control_plane::market::hyperliquid::ingest_meta_and_asset_ctxs_value;
    use arb_control_plane::types::{
        ExchangeLedgerSnapshot, ExecutionReport, LegExecutionResult, Side,
    };

    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.hyperliquid.enabled = true;
    let engine = ArbitrageEngine::new(cfg);
    let now = Utc::now().timestamp_millis();

    // 1. Ingest raw Hyperliquid metaAndAssetCtxs with 0.0001 (1 bps/1h = 87.6% APR)
    let mut coin_map = HashMap::new();
    coin_map.insert("ATOM".to_string(), "ATOM/USDT".to_string());
    let hl_payload = serde_json::json!([
        { "universe": [{ "name": "ATOM", "szDecimals": 2 }] },
        [{
            "funding": "0.0001",
            "openInterest": "500000",
            "dayNtlVlm": "12000000",
            "oraclePx": "5.0000",
            "markPx": "5.0010",
            "premium": "0.0002",
            "impactPxs": ["4.9995", "5.0015"]
        }]
    ]);
    assert_eq!(
        ingest_meta_and_asset_ctxs_value(&hl_payload, &coin_map, &engine.store, now),
        1
    );
    engine.store.update_funding(arb_control_plane::types::FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "ATOM/USDT".to_string(),
        funding_rate: dec!(0.0001), // 1 bps/8h = 10.95% APR
        mark_price: dec!(5.0000),
        index_price: dec!(5.0000),
        next_funding_time_ms: now + 14_400_000,
        timestamp_ms: now,
        source: FeedSource::LiveWs,
    });
    for ex in [ExchangeId::Binance, ExchangeId::Hyperliquid] {
        engine.store.update_book(make_book(
            ex,
            "ATOM/USDT",
            InstrumentType::Perp,
            vec![(dec!(5.0000), dec!(500))],
            vec![(dec!(5.0010), dec!(500))],
            now,
        ));
    }
    engine.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(500000))],
        vec![(dec!(1.0001), dec!(500000))],
        now,
    ));

    let inst_id = engine
        .rule_engine
        .list_instances()
        .into_iter()
        .find(|i| i.archetype == arb_control_plane::rules::StrategyArchetype::CrossPerpFundingArb)
        .map(|i| i.instance_id)
        .unwrap_or_else(|| "carry-inst".to_string());

    let open_exec = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_instance_id: Some(inst_id.clone()),
        execution_id: uuid::Uuid::new_v4(),
        opportunity_id: uuid::Uuid::new_v4(),
        round_trip_id: uuid::Uuid::new_v4(),
        execution_role: arb_control_plane::types::ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::FundingRate,
        summary: "ATOM Cross-Perp Open".to_string(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(50.0),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(-0.04),
        total_fees_usd: dec!(0.04),
        leg_results: vec![
            LegExecutionResult {
                leg_index: 0,
                client_order_id: "cid-0".to_string(),
                exchange: ExchangeId::Binance,
                symbol: "ATOM/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(10),
                filled_qty: dec!(10),
                avg_fill_price: dec!(5.0000),
                fee_usd: dec!(0.02),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: false,
                certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("bn-open".to_string()),
                error: None,
                latency_us: 100,
                execution_microstructure: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
            },
            LegExecutionResult {
                leg_index: 1,
                client_order_id: "cid-1".to_string(),
                exchange: ExchangeId::Hyperliquid,
                symbol: "ATOM/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                requested_qty: dec!(10),
                filled_qty: dec!(10),
                avg_fill_price: dec!(5.0010),
                fee_usd: dec!(0.02),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: false,
                certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("hl-open".to_string()),
                error: None,
                latency_us: 100,
                execution_microstructure: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
            },
        ],
        rollback_results: Vec::new(),
        total_latency_us: 120,
        timestamp_ms: now - 5_000,
        notes: "Open carry".to_string(),
    };
    engine
        .position_mgr
        .record_funding_entry_with_interval(&open_exec, dec!(76.65), 1);
    let _ = engine.position_mgr.mark_to_market(&engine.store, dec!(5.0));
    let pos = engine.position_mgr.all_positions()[0].clone();
    // True APR = 87.60% (Short HL 1h) - 10.95% (Long BN 8h) = 76.65% (must NEVER be 8x ~690%!)
    assert_eq!(pos.current_apr_pct, dec!(76.65));

    // 2. Sync real exchange cumulative_funding_usd from ExchangeLedgerSnapshot (idempotent delta)
    let mut ledger = ExchangeLedgerSnapshot::default();
    for (acc, ex, dir, px, funding) in [
        ("bn-main", "binance", "LONG", "5.0000", "-0.0050"),
        ("hl-main", "hyperliquid", "SHORT", "5.0010", "0.0650"),
    ] {
        ledger.positions.push(
            serde_json::from_value(serde_json::json!({
                "uid": format!("{acc}:{ex}:ATOM/USDT:{dir}"),
                "account_id": acc,
                "exchange": ex,
                "symbol": "ATOM/USDT",
                "instrument": "perp",
                "direction": dir,
                "quantity": "10",
                "notional_usd": "50.0",
                "entry_price": px,
                "mark_price": px,
                "unrealized_pnl_usd": "0",
                "cumulative_funding_usd": funding,
                "leverage": "3",
                "margin_mode": "isolated",
                "margin_used_usd": "16.67",
                "updated_at_ms": now
            }))
            .unwrap(),
        );
        ledger.account_statuses.push(
            serde_json::from_value(serde_json::json!({
                "account_id": acc,
                "exchange": ex,
                "last_synced_at_ms": now,
                "sync_ok": true,
                "open_orders_count": 0,
                "synced_orders_count": 1,
                "synced_trades_count": 1,
                "open_positions_count": 1
            }))
            .unwrap(),
        );
    }
    let deltas = engine
        .position_mgr
        .sync_funding_cashflows_from_ledger(&ledger, Some(&engine.store));
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0].1, dec!(0.0600));
    // Repeated sync with unchanged cumulative_funding_usd produces 0 delta
    assert!(engine
        .position_mgr
        .sync_funding_cashflows_from_ledger(&ledger, Some(&engine.store))
        .is_empty());
    assert_eq!(
        engine.position_mgr.all_positions()[0].accrued_funding_usd,
        dec!(0.0600)
    );

    // 3. Worker unwind report archives HedgedPosition instead of opening a reversed duplicate
    let close_exec = ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_instance_id: Some(inst_id),
        execution_id: uuid::Uuid::new_v4(),
        opportunity_id: pos.id,
        round_trip_id: uuid::Uuid::new_v4(),
        execution_role: arb_control_plane::types::ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::FundingRate,
        summary: "ATOM Unwind".to_string(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(50.0),
        calibrated_ev_usd: None,
        realized_pnl_usd: dec!(-0.03),
        total_fees_usd: dec!(0.04),
        leg_results: vec![
            LegExecutionResult {
                leg_index: 0,
                client_order_id: "cid-0".to_string(),
                exchange: ExchangeId::Binance,
                symbol: "ATOM/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                requested_qty: dec!(10),
                filled_qty: dec!(10),
                avg_fill_price: dec!(5.0000),
                fee_usd: dec!(0.02),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: true,
                certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("bn-close".to_string()),
                error: None,
                latency_us: 100,
                execution_microstructure: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
            },
            LegExecutionResult {
                leg_index: 1,
                client_order_id: "cid-1".to_string(),
                exchange: ExchangeId::Hyperliquid,
                symbol: "ATOM/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(10),
                filled_qty: dec!(10),
                avg_fill_price: dec!(5.0000),
                fee_usd: dec!(0.02),
                authoritative_fee_usd: None,
                success: true,
                is_rollback: true,
                certainty: arb_control_plane::types::OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("hl-close".to_string()),
                error: None,
                latency_us: 100,
                execution_microstructure: None,
                fee_in_base_qty: Decimal::ZERO,
                account_id: None,
                quote_to_usd_fx: Some(Decimal::ONE),
            },
        ],
        rollback_results: Vec::new(),
        total_latency_us: 110,
        timestamp_ms: now + 10_000,
        notes: "[CLOSE_POSITION] Auto-exit".to_string(),
    };
    engine
        .position_mgr
        .apply_worker_funding_close(&close_exec, &engine.store);
    assert_eq!(engine.position_mgr.open_count(), 0);
    let archived = &engine.position_mgr.all_positions()[0];
    assert_eq!(archived.total_fees_usd, dec!(0.0800));
    // Basis PnL = (5.0000 - 5.0000)*10 + (5.0010 - 5.0000)*10 = +0.0100; + funding 0.0600 - fees 0.0800 = -0.0100
    assert_eq!(archived.net_pnl_usd, dec!(-0.0100));
}

#[tokio::test]
async fn test_high_throughput_wal_batch_dedup_and_zero_dom_ws_slicing() {
    use arb_control_plane::persistence::{AuditEntry, RelationalStore, WalPersistenceOp};
    use arb_control_plane::types::{ArbitrageOpportunity, ExecutionReport};
    use arb_control_plane::web::ws_scope::WsScopedCursor;
    use uuid::Uuid;

    let store = RelationalStore::new_in_memory().unwrap();
    let dup_exec_id = Uuid::new_v4();
    let now = Utc::now().timestamp_millis();

    let mk_exec = |pnl: Decimal| ExecutionReport {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        execution_id: dup_exec_id,
        execution_instance_id: Some("live-inst-1".to_string()),
        opportunity_id: Uuid::new_v4(),
        round_trip_id: uuid::Uuid::new_v4(),
        execution_role: arb_control_plane::types::ExecutionRole::Entry,
        cost_model_version: None,
        strategy: StrategyKind::Spatial,
        summary: "batch-exec".to_string(),
        status: ExecutionStatus::Filled,
        notional_usd: dec!(100),
        calibrated_ev_usd: None,
        realized_pnl_usd: pnl,
        total_fees_usd: dec!(0.04),
        leg_results: Vec::new(),
        rollback_results: Vec::new(),
        total_latency_us: 950,
        timestamp_ms: now,
        notes: "batch".to_string(),
    };

    let mut wal_ops = vec![
        WalPersistenceOp::Execution(Box::new(mk_exec(dec!(0.10)))),
        WalPersistenceOp::Execution(Box::new(mk_exec(dec!(0.25)))),
        WalPersistenceOp::Audit(AuditEntry {
            id: Uuid::new_v4(),
            timestamp_ms: now,
            actor: "system".to_string(),
            category: "perf".to_string(),
            action: "batch_commit".to_string(),
            summary: "ok".to_string(),
            config_version: 1,
        }),
    ];
    for idx in 0..80 {
        wal_ops.push(WalPersistenceOp::Opportunity(Box::new(ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: arb_control_plane::types::AlgorithmId::SpatialMakerTaker,
            route_key: format!("maker_taker:COIN{idx}/USDT:hotcoin:binance"),
            summary: "opp".to_string(),
            raw_spread_bps: dec!(15),
            estimated_cost_bps: dec!(5),
            factor_score_bps: dec!(10),
            edge_estimate: None,
            notional_usd: dec!(100),
            annualized_yield_pct: None,
            legs: Vec::new(),
            detected_at_ms: now + idx,
            intent_kind: arb_control_plane::types::OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        })));
    }
    store.insert_wal_batch(&wal_ops).unwrap();
    let execs = store.query_executions(None, None, 10).unwrap();
    assert_eq!(execs.len(), 1);
    assert_eq!(execs[0].realized_pnl_usd, dec!(0.25));
    assert_eq!(store.count_opportunities().unwrap(), 80);

    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    engine.set_worker_lease_mode(true);
    engine.publish_rcu_snapshot();
    let cached = engine.cluster.rcu_broadcaster.latest_cached_json();
    let mut cursor = WsScopedCursor::new(Some("adm-opportunities".to_string()));
    let first = cursor.build_immediate_frame(&cached).expect("first scoped frame");
    let parsed: Value = serde_json::from_str(&first).unwrap();
    assert_eq!(parsed["_partial"], true);
    assert_eq!(parsed["_view"], "adm-opportunities");
    assert!(cursor.build_periodic_frame(&cached).is_none());
}

#[tokio::test]
async fn test_v2_cluster_zero_cleartext_role_isolation_body_integrity_and_replay_rejection() {
    let engine = ArbitrageEngine::new(SystemConfig::paper_sandbox_default());
    let secret = engine.fleet.cluster_secret().to_string();
    let app = build_router(engine);

    // 1. 旧版明文 X-Cluster-Node-Token 必须被直接拦截 (401)
    let legacy_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v1/cluster/internal/desk-snapshot")
                .header("x-cluster-node-token", &secret)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(legacy_res.status(), StatusCode::UNAUTHORIZED);

    // 2. 越权角色隔离：Desk 凭证严禁调用 Worker 注册接口，Worker 凭证严禁读取 Desk 快照
    let reg_body = serde_json::to_vec(&json!({
        "node_id": "rogue-from-desk",
        "hostname": "desk",
        "region": "ap-southeast-1",
        "zone": "az1",
        "listen_addr": "127.0.0.1:9091",
        "worker_shards": 2,
        "venue_latencies": [],
        "tags": [],
        "binary_version": "4.0.0"
    }))
    .unwrap();
    let cross_role_1 = app
        .clone()
        .oneshot(build_v2_cluster_req(
            &secret,
            ClusterPrincipalRole::Desk,
            "arb-desk-api",
            "POST",
            "/api/v1/cluster/internal/register",
            reg_body.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(cross_role_1.status(), StatusCode::UNAUTHORIZED);

    let cross_role_2 = app
        .clone()
        .oneshot(build_v2_cluster_req(
            &secret,
            ClusterPrincipalRole::Worker,
            "worker-sg-01",
            "GET",
            "/api/v1/cluster/internal/desk-snapshot",
            Vec::new(),
        ))
        .await
        .unwrap();
    assert_eq!(cross_role_2.status(), StatusCode::UNAUTHORIZED);

    // 3. 请求体篡改（签名后修改 body 字节）必须被 SHA-256 摘要校验拦截
    let signed = sign_cluster_request_v2(
        &secret,
        ClusterPrincipalRole::Worker,
        "worker-sg-01",
        Utc::now().timestamp_millis(),
        "POST",
        "/api/v1/cluster/internal/register",
        &reg_body,
    )
    .unwrap();
    let mut tampered_builder = Request::builder()
        .method("POST")
        .uri("/api/v1/cluster/internal/register")
        .header("content-type", "application/json");
    for (k, v) in signed.as_header_pairs() {
        tampered_builder = tampered_builder.header(k, v);
    }
    let tampered_res = app
        .clone()
        .oneshot(
            tampered_builder
                .body(Body::from(br#"{"node_id":"tampered"}"#.to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tampered_res.status(), StatusCode::UNAUTHORIZED);

    // 4. 相同 Nonce 重放必须被服务端防重放追踪器拦截
    let valid_signed = sign_cluster_request_v2(
        &secret,
        ClusterPrincipalRole::Desk,
        "arb-desk-api",
        Utc::now().timestamp_millis(),
        "GET",
        "/api/v1/cluster/internal/desk-snapshot",
        b"",
    )
    .unwrap();
    let mk_same_nonce_req = || {
        let mut b = Request::builder()
            .method("GET")
            .uri("/api/v1/cluster/internal/desk-snapshot");
        for (k, v) in valid_signed.as_header_pairs() {
            b = b.header(k, v);
        }
        b.body(Body::empty()).unwrap()
    };
    assert_eq!(
        app.clone().oneshot(mk_same_nonce_req()).await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        app.oneshot(mk_same_nonce_req()).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn test_rbac_session_persistence_across_restart_and_realtime_desk_revocation_events() {
    use arb_control_plane::persistence::RelationalStore;
    use arb_control_plane::security::{RbacManager, UserRole};
    use arb_control_plane::types::DeskControlStreamFrame;

    let sqlite_dir = std::env::temp_dir().join(format!(
        "arb_rbac_sess_persist_{}",
        Utc::now().timestamp_nanos_opt().unwrap_or(1)
    ));
    let db = RelationalStore::open(Some(&sqlite_dir)).unwrap();
    let rbac1 = RbacManager::new_with_db(db.clone());

    let desk_sess = rbac1
        .login_for_portal("auditor", "auditor123", "desk")
        .expect("auditor desk login");
    let raw_token = desk_sess.token.clone();
    assert!(raw_token.starts_with("sess-"));

    // 确认落盘数据中仅保存 shmac: 摘要键且原始 token 字段为空字符串
    let persisted_rows = db
        .load_active_rbac_sessions_json(Utc::now().timestamp_millis())
        .unwrap();
    assert_eq!(persisted_rows.len(), 1);
    assert!(persisted_rows[0].0.starts_with("shmac:"));
    assert!(!persisted_rows[0].0.contains(&raw_token));
    assert!(!persisted_rows[0].1.contains(&raw_token));

    // 模拟管控面重启：重新构造 RbacManager 实例后原有 Bearer Token 依然无感生效
    drop(rbac1);
    let rbac2 = RbacManager::new_with_db(db.clone());
    let resolved = rbac2
        .resolve_session(Some(&raw_token))
        .expect("persisted session survives control-plane restart");
    assert_eq!(resolved.username, "auditor");
    assert_eq!(resolved.role, UserRole::Viewer);

    // 订阅实时 Desk 控制流事件：禁用账号必须毫秒级发出 UserRevoked 并彻底清除持久化会话
    let mut rx = rbac2.subscribe_desk_events();
    rbac2
        .upsert_user(
            "auditor".to_string(),
            "Disabled Viewer".to_string(),
            UserRole::Viewer,
            None,
            false,
        )
        .unwrap();
    assert!(rbac2.resolve_session(Some(&raw_token)).is_none());
    assert!(db
        .load_active_rbac_sessions_json(Utc::now().timestamp_millis())
        .unwrap()
        .is_empty());

    let evt = rx.try_recv().expect("UserRevoked event emitted immediately");
    match evt {
        DeskControlStreamFrame::UserRevoked {
            username,
            account_disabled,
            ..
        } => {
            assert_eq!(username, "auditor");
            assert!(account_disabled);
        }
        other => panic!("Unexpected desk control frame: {:?}", other),
    }

    let _ = std::fs::remove_dir_all(sqlite_dir);
}

#[tokio::test]
async fn test_v7_legacy_table_import_and_cas_optimistic_locking() {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use arb_control_plane::persistence::ConfigManager;
    use tower::ServiceExt;

    let tmp_dir = std::env::temp_dir().join(format!("arb_v7_import_cas_{}", uuid::Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&tmp_dir);

    let cfg_mgr = ConfigManager::new(SystemConfig::paper_sandbox_default(), Some(&tmp_dir));
    let engine = ArbitrageEngine::try_new_with_persistence_async(cfg_mgr, Some(&tmp_dir))
        .await
        .expect("async boot with embedded redb v7 backend");

    let app = build_router(engine.clone());
    let admin_auth = login_bearer(&app, "/api/auth/login", "admin", "admin123").await;

    // 1. Deleted legacy DB importer endpoint MUST return 404 Not Found under Zero-Legacy cutover
    let removed_legacy_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/admin/system/import-legacy-db")
                .header("authorization", &admin_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(removed_legacy_resp.status(), StatusCode::NOT_FOUND);

    let seed_rule_json = serde_json::json!({
        "symbol": "LINK/USDT",
        "enabled": true,
        "category_tag": "ALTCOIN",
        "spot_account_ids": ["bn-main"],
        "perp_account_ids": ["bn-main"],
        "blocked_directions": [],
        "depth_tier_override": "bbo",
        "min_net_spread_bps_override": "6.5",
        "max_order_usd_override": "1800",
        "slippage_bps_override": "1.5"
    });
    let seed_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/rules")
                .header("authorization", &admin_auth)
                .header("content-type", "application/json")
                .body(Body::from(seed_rule_json.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seed_resp.status(), StatusCode::OK);
    let imported_rule = engine
        .rule_engine
        .get_rule("LINK/USDT")
        .expect("seeded rule persisted in v7 store");
    assert_eq!(imported_rule.version, 1);

    // 2. Verify Optimistic Lock CAS (`expected_version`): matching version -> 200 OK + version=2; stale version -> 409 Conflict!
    let mut edit_v1 = serde_json::to_value(&imported_rule).unwrap();
    edit_v1["category_tag"] = serde_json::json!("MAJOR");
    edit_v1["expected_version"] = serde_json::json!(1);

    let ok_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/rules")
                .header("authorization", &admin_auth)
                .header("content-type", "application/json")
                .body(Body::from(edit_v1.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);
    assert_eq!(
        engine.rule_engine.get_rule("LINK/USDT").unwrap().version,
        2
    );

    // Second operator concurrently submitting stale expected_version=1 MUST get HTTP 409 Conflict!
    let conflict_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/admin/rules")
                .header("authorization", &admin_auth)
                .header("content-type", "application/json")
                .body(Body::from(edit_v1.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(conflict_resp.status(), StatusCode::CONFLICT);

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn control_plane_lease_mode_reports_worker_offline_instead_of_global_paused_when_zero_workers() {
    use arb_control_plane::rules::{
        InstanceLifecycleStage, StrategyArchetype, StrategyInstance,
    };

    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.cluster.node_role = arb_control_plane::types::NodeRole::ControlPlane;
    let engine = ArbitrageEngine::new(cfg);
    assert!(engine.is_worker_lease_mode());
    assert!(engine.is_paused());
    assert_eq!(engine.fleet.online_worker_count(), 0);
    assert!(!engine.fleet.is_cluster_paused());

    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "canary-offline-test".to_string(),
                name: "Canary Offline Regression".to_string(),
                archetype: StrategyArchetype::SpatialTakerTaker,
                stage: InstanceLifecycleStage::CanaryLive,
                enabled: true,
                pause_new_orders: false,
                symbols: vec!["BTC/USDT".to_string()],
                ..StrategyInstance::default()
            },
            None,
        )
        .unwrap();

    let snap = engine.dashboard_snapshot();
    assert!(!snap.stats.engine_paused);
    let view = snap
        .live_strategies
        .iter()
        .find(|s| s.instance_id == "canary-offline-test")
        .expect("live strategy view");
    let reason = view.status_reason_zh.as_deref().unwrap_or("");
    assert!(
        reason.contains("无可用在线执行节点") || reason.contains("执行节点离线"),
        "Expected worker-offline reason, got: {reason}"
    );
    assert!(!reason.contains("系统全局已暂停自动下单"));

    engine.fleet.set_cluster_paused(true);
    let paused_snap = engine.dashboard_snapshot();
    assert!(paused_snap.stats.engine_paused);
    let paused_view = paused_snap
        .live_strategies
        .iter()
        .find(|s| s.instance_id == "canary-offline-test")
        .expect("paused strategy view");
    assert_eq!(
        paused_view.status_reason_zh.as_deref(),
        Some("系统全局已暂停自动下单（安全挂起模式）")
    );
}
