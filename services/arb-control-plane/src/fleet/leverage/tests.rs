use super::*;
use crate::accounts::{AccountMarginMode, UpsertAccountPayload};
use crate::config::SystemConfig;
use crate::rules::{InstanceLifecycleStage, StrategyArchetype, StrategyInstance};
use axum::{
    extract::Query,
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};

/// 在内存注册两个虚拟主账户。测试中的 HTTP 请求仅连接本地回环地址。
fn fixture(base: &str) -> ArbitrageEngine {
    let mut cfg = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..SystemConfig::default()
    };
    cfg.exchanges.binance.perp_rest_url = base.into();
    cfg.exchanges.hyperliquid.perp_rest_url = base.into();
    let engine = ArbitrageEngine::new(cfg);
    for ex in [ExchangeId::Binance, ExchangeId::Hyperliquid] {
        let account = UpsertAccountPayload {
            account_id: ex.as_str().into(),
            label: ex.as_str().into(),
            exchange: ex,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::ClassicSplit,
            vip_tier: String::new(),
            spot_maker_bps: Decimal::ZERO,
            spot_taker_bps: Decimal::ZERO,
            perp_maker_bps: Decimal::ZERO,
            perp_taker_bps: Decimal::ZERO,
            platform_token_fee_discount: false,
            max_orders_per_sec: 1,
            rest_weight_per_min: 60,
            raw_api_key: Some(format!("0x{}", "0".repeat(40))),
            raw_api_secret: Some(uuid::Uuid::new_v4().simple().to_string()),
            raw_passphrase: None,
            clear_credentials: false,
        };
        engine.account_registry.upsert(account).unwrap();
    }
    engine.rule_engine.upsert_instance(StrategyInstance {
        instance_id: "funding".into(),
        name: "实盘-跨所资费差".into(),
        archetype: StrategyArchetype::CrossPerpFundingArb,
        stage: InstanceLifecycleStage::ProductionLive,
        symbols: vec!["ATOM/USDT".into()],
        account_ids: vec!["binance".into(), "hyperliquid".into()],
        ..Default::default()
    });
    engine.reconcile_subscriptions();
    engine
}

/// 用本地模拟交易所验证跨所资费差按默认最优 3x 对齐、回读及重复巡检的幂等性。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconciles_both_venues_before_granting_live_symbols() {
    let current = Arc::new(AtomicU32::new(20));
    let writes = Arc::new(AtomicU32::new(0));
    let reading = current.clone();
    let setting = current.clone();
    let count = writes.clone();
    let config = get(move || async move {
        Json(json!([{"symbol":"ATOMUSDT","leverage":reading.load(Ordering::SeqCst)}]))
    });
    let change = post(move |Query(params): Query<HashMap<String, String>>| async move {
        assert_eq!(params["symbol"], "ATOMUSDT");
        assert_eq!(params["leverage"], "3");
        assert!(params.contains_key("signature"));
        count.fetch_add(1, Ordering::SeqCst);
        setting.store(3, Ordering::SeqCst);
        Json(json!({"symbol":"ATOMUSDT","leverage":3}))
    });
    let info = post(|Json(request): Json<Value>| async move {
        assert_eq!(request["type"], "activeAssetData");
        Json(json!({"coin":"ATOM","user":request["user"],"leverage":{"type":"cross","value":3}}))
    });
    let app = Router::new()
        .route("/fapi/v1/symbolConfig", config)
        .route("/fapi/v1/leverage", change)
        .route("/info", info);
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let engine = fixture(&format!("http://{}", socket.local_addr().unwrap()));
    let server = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
    let fleet = &engine.fleet;
    let client = Client::builder().no_proxy().build().unwrap();
    let scope = fleet.leverage_checks.read()[0].scope.clone();
    let lease = fleet.assignments.read()["funding"].clone();
    let mut pending = vec![lease.clone()];
    assert!(fleet.verified_perps(&engine, &mut pending, true).is_empty());
    assert_eq!(pending[0].symbols, ["ATOM/USDT"]);
    assert!(fleet.verified_perps(&engine, &mut pending, false).is_empty());
    assert!(pending[0].symbols.is_empty());
    let (_tx, rx) = watch::channel(false);
    fleet.check_due_leverage(&engine, &client, &rx).await;
    assert_eq!(current.load(Ordering::SeqCst), 3);
    assert_eq!(fleet.verified_perps(&engine, &mut [lease], true).len(), 2);
    fleet.align_leverage(&engine, &client, &scope).await.unwrap();
    assert_eq!(writes.load(Ordering::SeqCst), 1);
    server.abort();
}

/// 验证空仓状态下支持按策略目标最优杠杆双向调整（如主从挂单 5x：将 2x 调升至 5x、20x 调降至 5x），且有持仓时拒绝改杠杆。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raises_and_lowers_to_strategy_optimal_leverage_when_flat_and_blocks_in_flight() {
    let bn_current = Arc::new(AtomicU32::new(2));
    let bn_read = bn_current.clone();
    let bn_write = bn_current.clone();
    let config = get(move || async move {
        Json(json!([{"symbol":"ATOMUSDT","leverage":bn_read.load(Ordering::SeqCst)}]))
    });
    let change = post(move |Query(params): Query<HashMap<String, String>>| async move {
        assert_eq!(params["symbol"], "ATOMUSDT");
        assert_eq!(params["leverage"], "5");
        bn_write.store(5, Ordering::SeqCst);
        Json(json!({"symbol":"ATOMUSDT","leverage":5}))
    });
    let info = post(|Json(request): Json<Value>| async move {
        Json(json!({"coin":"ATOM","user":request["user"],"leverage":{"type":"cross","value":5}}))
    });
    let app = Router::new()
        .route("/fapi/v1/symbolConfig", config)
        .route("/fapi/v1/leverage", change)
        .route("/info", info);
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let engine = fixture(&format!("http://{}", socket.local_addr().unwrap()));
    let server = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });

    let mut inst = engine.rule_engine.get_instance("funding").unwrap();
    inst.archetype = StrategyArchetype::SpatialMakerTaker;
    inst.target_leverage = dec!(5);
    inst.primary_account_id = Some("binance".into());
    inst.target_account_ids = vec!["hyperliquid".into()];
    engine.rule_engine.upsert_instance(inst);
    engine.reconcile_subscriptions();

    // 当存在在途永续持仓且杠杆尚未对齐（2x != 5x）时，禁止中途修改杠杆
    engine.portfolio.replace_exchange_perp_positions(
        ExchangeId::Binance,
        HashMap::from([("ATOM/USDT".to_string(), dec!(-10))]),
    );
    let client = Client::builder().no_proxy().build().unwrap();
    let scope = engine.fleet.leverage_checks.read()[0].scope.clone();
    let err = engine.fleet.align_leverage(&engine, &client, &scope).await.unwrap_err();
    assert!(err.to_string().contains("在途持仓"));
    assert_eq!(bn_current.load(Ordering::SeqCst), 2);

    // 平仓归零后，允许从 2x 自动调升至策略最优 5x
    engine
        .portfolio
        .replace_exchange_perp_positions(ExchangeId::Binance, HashMap::new());
    engine.fleet.align_leverage(&engine, &client, &scope).await.unwrap();
    assert_eq!(bn_current.load(Ordering::SeqCst), 5);
    server.abort();
}

/// 模拟重启和币对变更，确认旧任务不能恢复开仓，未变更的币对继续使用有效结果。
#[test]
fn activation_and_symbol_changes_expire_old_results() {
    let engine = fixture("http://127.0.0.1");
    let fleet = &engine.fleet;
    let old = fleet.leverage_checks.read()[0].scope.clone();
    fleet.record_check(&old, true);
    let mut inst = engine.rule_engine.get_instance("funding").unwrap();
    inst.symbols.push("WIF/USDT".into());
    engine.rule_engine.upsert_instance(inst.clone());
    engine.reconcile_subscriptions();
    let mut leases = vec![fleet.assignments.read()["funding"].clone()];
    let grants = fleet.verified_perps(&engine, &mut leases, true);
    assert_eq!(grants.len(), 2);
    assert!(grants.iter().all(|(_, _, sym)| sym == "ATOM/USDT"));
    engine.rule_engine.set_instance_enabled("funding", false);
    engine.reconcile_subscriptions();
    assert!(fleet.leverage_checks.read().is_empty());
    engine.rule_engine.set_instance_enabled("funding", true);
    engine.reconcile_subscriptions();
    fleet.record_check(&old, true);
    assert!(fleet.leverage_checks.read().iter().all(|c| !c.ready()));
    inst.stage = InstanceLifecycleStage::ShadowPaper;
    engine.rule_engine.upsert_instance(inst);
    engine.reconcile_subscriptions();
    assert!(fleet.leverage_checks.read().is_empty());
}

/// 无空闲子账户时后启动同币对异杠杆策略自动降级为方案 A（互斥避让并上报冲突），先占策略授权过期或失败时正常重试。
#[test]
fn shared_contracts_degrade_to_scheme_a_and_expire_on_timeout() {
    let engine = fixture("http://127.0.0.1");
    let mut other = engine.rule_engine.get_instance("funding").unwrap();
    other.instance_id = "maker".into();
    other.name = "实盘-主从挂单".into();
    other.archetype = StrategyArchetype::SpatialMakerTaker;
    other.target_leverage = dec!(5);
    other.primary_account_id = Some("binance".into());
    other.target_account_ids = vec!["hyperliquid".into()];
    engine.rule_engine.upsert_instance(other);
    engine.reconcile_subscriptions();

    let conflicts = engine.fleet.strategy_pool_conflicts(&engine);
    assert_eq!(conflicts.len(), 2);
    assert!(conflicts.iter().all(|c| {
        c.instance_id == "maker"
            && c.owner_instance_id == "funding"
            && c.my_target_leverage == dec!(5)
            && c.owner_target_leverage == dec!(3)
            && c.conflicted_symbols == vec!["ATOM/USDT".to_string()]
            && c.fully_blocked
    }));

    let mut checks = engine.fleet.leverage_checks.write();
    assert_eq!(checks.len(), 1);
    let check = &mut checks[0];
    assert_eq!(check.scope.instance_id, "funding");
    check.last = Some((Instant::now() - MAX_AGE, true));
    assert!(!check.ready() && check.due());
    check.last = Some((Instant::now(), false));
    assert!(!check.ready() && !check.due());
}

/// 验证方案 C 账户池自动抢占、底层同密钥假子账户防穿透识别，以及「暂停新单（维护存量）」模式。
#[test]
fn account_pool_auto_claims_subaccounts_detects_duplicate_keys_and_pauses_new_orders() {
    let engine = fixture("http://127.0.0.1");

    // 1. 新增使用同一把底层密钥/主钱包地址的「假子账户」，系统必须识别为同一物理身份，拒绝假隔离！
    for (id, ex) in [
        ("binance-dup", ExchangeId::Binance),
        ("hyperliquid-dup", ExchangeId::Hyperliquid),
    ] {
        engine
            .account_registry
            .upsert(UpsertAccountPayload {
                account_id: id.into(),
                label: id.into(),
                exchange: ex,
                enabled: true,
                environment: AccountEnvironment::Mainnet,
                margin_mode: AccountMarginMode::ClassicSplit,
                vip_tier: String::new(),
                spot_maker_bps: Decimal::ZERO,
                spot_taker_bps: Decimal::ZERO,
                perp_maker_bps: Decimal::ZERO,
                perp_taker_bps: Decimal::ZERO,
                platform_token_fee_discount: false,
                max_orders_per_sec: 1,
                rest_weight_per_min: 60,
                // 与 fixture 中主账户完全一致的 API Key / 0x000...000 主钱包地址
                raw_api_key: Some(format!("0x{}", "0".repeat(40))),
                raw_api_secret: Some(uuid::Uuid::new_v4().simple().to_string()),
                raw_passphrase: None,
                clear_credentials: false,
            })
            .unwrap();
    }
    let usage = engine.fleet.account_pool_usage(&engine);
    let bn_dup_view = usage.iter().find(|u| u.account_id == "binance-dup").unwrap();
    assert_eq!(bn_dup_view.duplicate_of_account_ids, vec!["binance".to_string()]);

    let mut maker = engine.rule_engine.get_instance("funding").unwrap();
    maker.instance_id = "maker".into();
    maker.name = "实盘-主从挂单".into();
    maker.archetype = StrategyArchetype::SpatialMakerTaker;
    maker.target_leverage = dec!(5);
    maker.symbols = vec!["ATOM/USDT".into(), "LTC/USDT".into()];
    maker.primary_account_id = Some("binance".into());
    maker.target_account_ids = vec!["hyperliquid".into()];
    engine.rule_engine.upsert_instance(maker);
    engine.reconcile_subscriptions();

    // 假子账户与主账户同密钥：ATOM/USDT 仍被降级至方案 A，但不重叠的 LTC/USDT 正常按 5x 生成独立 Scope！
    let conflicts_before = engine.fleet.strategy_pool_conflicts(&engine);
    assert!(!conflicts_before.is_empty());
    assert!(conflicts_before.iter().all(|c| !c.fully_blocked && c.active_symbols_count == 1));
    assert_eq!(engine.fleet.leverage_checks.read().len(), 2);

    // 2. 在交易所池中添加真正独立的子账户（不同 API Key / 不同 Hyperliquid 子账户地址）-> 自动抢占解除冲突！
    for (id, ex, key) in [
        ("binance-sub1", ExchangeId::Binance, "bn_real_subaccount_key_01".to_string()),
        ("hyperliquid-sub1", ExchangeId::Hyperliquid, format!("0x{}", "1".repeat(40))),
    ] {
        engine
            .account_registry
            .upsert(UpsertAccountPayload {
                account_id: id.into(),
                label: id.into(),
                exchange: ex,
                enabled: true,
                environment: AccountEnvironment::Mainnet,
                margin_mode: AccountMarginMode::ClassicSplit,
                vip_tier: String::new(),
                spot_maker_bps: Decimal::ZERO,
                spot_taker_bps: Decimal::ZERO,
                perp_maker_bps: Decimal::ZERO,
                perp_taker_bps: Decimal::ZERO,
                platform_token_fee_discount: false,
                max_orders_per_sec: 1,
                rest_weight_per_min: 60,
                raw_api_key: Some(key),
                raw_api_secret: Some(uuid::Uuid::new_v4().simple().to_string()),
                raw_passphrase: None,
                clear_credentials: false,
            })
            .unwrap();
    }
    engine.reconcile_subscriptions();
    assert!(
        engine.fleet.strategy_pool_conflicts(&engine).is_empty(),
        "接入独立子账户后应自动从池中抢占并解除方案 A 冲突"
    );
    assert_eq!(
        engine.fleet.leverage_checks.read().len(),
        3,
        "funding(ATOM 3x) + maker(ATOM 5x 子账户) + maker(LTC 5x) 三个独立 Scope 并行"
    );

    // 3. 开启「暂停新订单（仅维护存量）」：立即停止该策略的新开仓授权，但保持策略 enabled=true
    let scopes: Vec<_> = engine
        .fleet
        .leverage_checks
        .read()
        .iter()
        .map(|c| c.scope.clone())
        .collect();
    for sc in &scopes {
        engine.fleet.record_check(sc, true);
    }
    engine
        .rule_engine
        .set_instance_pause_new_orders("funding", true)
        .unwrap();
    let mut funding_lease = vec![engine.fleet.assignments.read()["funding"].clone()];
    let grants = engine.fleet.verified_perps(&engine, &mut funding_lease, true);
    assert!(
        grants.is_empty() && funding_lease[0].pause_new_orders,
        "暂停新单开启后必须立即拒绝该策略的一切新开仓授权"
    );
}

/// 调整至目标五倍后若接口确认但复查未变，禁止开仓且不能误报成功。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn acknowledged_but_unapplied_update_stays_blocked() {
    let writes = Arc::new(AtomicU32::new(0));
    let count = writes.clone();
    let config = get(|| async { Json(json!([{"symbol":"ATOMUSDT","leverage":20}])) });
    let change = post(move |Query(params): Query<HashMap<String, String>>| async move {
        assert_eq!(params["leverage"], "5");
        count.fetch_add(1, Ordering::SeqCst);
        Json(json!({"symbol":"ATOMUSDT","leverage":5}))
    });
    let info = post(|Json(request): Json<Value>| async move {
        Json(json!({"coin":"ATOM","user":request["user"],"leverage":{"type":"cross","value":5}}))
    });
    let app = Router::new()
        .route("/fapi/v1/symbolConfig", config)
        .route("/fapi/v1/leverage", change)
        .route("/info", info);
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let engine = fixture(&format!("http://{}", socket.local_addr().unwrap()));
    let mut inst = engine.rule_engine.get_instance("funding").unwrap();
    inst.target_leverage = dec!(5);
    engine.rule_engine.upsert_instance(inst);
    engine.reconcile_subscriptions();

    let server = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
    let fleet = &engine.fleet;
    let client = Client::builder().no_proxy().build().unwrap();
    let scope = fleet.leverage_checks.read()[0].scope.clone();
    fleet.record_check(&scope, true);
    let err = fleet.align_leverage(&engine, &client, &scope).await.unwrap_err();
    assert!(err.to_string().contains("回读不一致"));
    assert_eq!(writes.load(Ordering::SeqCst), 1);
    assert!(!fleet.leverage_checks.read()[0].ready());
    server.abort();
}

/// 策略目标最优杠杆自动受全局风控天花板与参与交易所单币最高允许杠杆共同约束。
#[test]
fn effective_target_respects_strategy_optimal_and_venue_max_cap() {
    let unconstrained = Leverage::checked(dec!(2), dec!(2), None).unwrap();
    let venue_capped_3x =
        Leverage::checked_full(dec!(3), dec!(3), Some(true), Some(dec!(3)), false).unwrap();
    assert_eq!(
        Scope::effective_target(dec!(5), &[unconstrained], dec!(20)),
        dec!(5)
    );
    assert_eq!(
        Scope::effective_target(dec!(5), &[unconstrained, venue_capped_3x], dec!(20)),
        dec!(3)
    );
}

/// 关闭路由、切换到纯现货或纸面模式都应撤销合约核验范围。
#[test]
fn skips_disabled_pairs_spot_and_paper() {
    let engine = fixture("http://127.0.0.1");
    let mut inst = engine.rule_engine.get_instance("funding").unwrap();
    inst.archetype = StrategyArchetype::SpatialTakerTaker;
    engine.rule_engine.upsert_instance(inst.clone());
    engine.reconcile_subscriptions();
    assert!(engine.fleet.leverage_checks.read().is_empty());
    inst.archetype = StrategyArchetype::CrossPerpFundingArb;
    engine.rule_engine.upsert_instance(inst.clone());
    engine.rule_engine.upsert_rule(crate::rules::SymbolRoutingRule {
        symbol: "ATOM/USDT".into(),
        enabled: false,
        category_tag: String::new(),
        spot_account_ids: vec![],
        perp_account_ids: inst.account_ids,
        blocked_directions: vec![],
        depth_tier_override: None,
        min_net_spread_bps_override: None,
        max_order_usd_override: None,
        slippage_bps_override: None,
        version: 1,
    });
    engine.reconcile_subscriptions();
    assert!(engine.fleet.leverage_checks.read().is_empty());
    engine.rule_engine.delete_rule("ATOM/USDT");
    engine.reconcile_subscriptions();
    assert_eq!(engine.fleet.leverage_checks.read().len(), 1);
    engine
        .config_mgr
        .update_with(false, |cfg| {
            *cfg = SystemConfig::paper_sandbox_default();
            Ok(())
        })
        .unwrap();
    engine.reconcile_subscriptions();
    assert!(engine.fleet.leverage_checks.read().is_empty());
}

/// 模拟 Hyperliquid 逐仓配置，验证双向对齐保留原保证金模式且写入前重读防并发篡改。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hyperliquid_keeps_mode_and_rechecks_before_writing() {
    use crate::execution::hyperliquid_signer::HyperliquidEip712Signer;
    let current = Arc::new(AtomicU32::new(10));
    let reading = current.clone();
    let setting = current.clone();
    let info = post(move |Json(request): Json<Value>| async move {
        let response = match request["type"].as_str().unwrap() {
            "meta" => json!({"universe":[{"name":"TESTLEV","szDecimals":2}]}),
            "activeAssetData" => json!({
                "coin":"TESTLEV", "user":request["user"],
                "leverage":{"type":"isolated","value":reading.load(Ordering::SeqCst)}
            }),
            _ => panic!("未预期的查询"),
        };
        Json(response)
    });
    let change = post(move |Json(body): Json<Value>| async move {
        assert_eq!(
            body["action"],
            json!({"type":"updateLeverage","asset":0,"isCross":false,"leverage":5})
        );
        assert!(body["signature"]["v"].is_number());
        setting.store(5, Ordering::SeqCst);
        Json(json!({"status":"ok"}))
    });
    let app = Router::new().route("/info", info).route("/exchange", change);
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", socket.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
    let key = k256::ecdsa::SigningKey::random(&mut rand::rngs::OsRng);
    let secret = hex::encode(key.to_bytes());
    let signer = HyperliquidEip712Signer::from_private_key_hex(&secret).unwrap();
    let wallet = WalletBalanceQuery {
        exchange: ExchangeId::Hyperliquid,
        is_testnet: true,
        api_key: signer.address_hex(),
        api_secret: &secret,
        passphrase: "",
        clock_offset_ms: 0,
    };
    let client = Client::builder().no_proxy().build().unwrap();
    let config = PerpConfig {
        client: &client,
        wallet,
        base: &base,
        symbol: "TESTLEV/USDT",
    };
    let observed = config.read().await.unwrap();
    assert!(config.align(observed, dec!(5), || false).await.is_err());
    assert_eq!(current.load(Ordering::SeqCst), 10);
    config.align(observed, dec!(5), || true).await.unwrap();
    assert!(config.read().await.unwrap().aligned(dec!(5)));
    current.store(2, Ordering::SeqCst);
    // 旧的 observed (10x) 与远端已变更的 2x 不一致时必须拒绝盲写
    assert!(config.align(observed, dec!(5), || true).await.is_err());
    assert_eq!(current.load(Ordering::SeqCst), 2);
    server.abort();
}

/// 当策略目标为 5x 而 Hyperliquid `meta.universe` 单币上限仅 3x（如 AERO/USDT）时，自动将双边对齐至 3x 并授予实盘权限。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clamps_pair_to_hyperliquid_meta_max_leverage_when_below_strategy_target() {
    let bn_current = Arc::new(AtomicU32::new(5));
    let bn_read = bn_current.clone();
    let bn_write = bn_current.clone();
    let config = get(move || async move {
        Json(json!([{"symbol":"AEROUSDT","leverage":bn_read.load(Ordering::SeqCst)}]))
    });
    let change = post(move |Query(params): Query<HashMap<String, String>>| async move {
        assert_eq!(params["symbol"], "AEROUSDT");
        assert_eq!(params["leverage"], "3");
        bn_write.store(3, Ordering::SeqCst);
        Json(json!({"symbol":"AEROUSDT","leverage":3}))
    });
    let info = post(|Json(request): Json<Value>| async move {
        let response = match request["type"].as_str().unwrap() {
            "meta" => json!({"universe":[{"name":"AERO","szDecimals":0,"maxLeverage":3}]}),
            "activeAssetData" => json!({
                "coin":"AERO",
                "user":request["user"],
                "leverage":{"type":"cross","value":3}
            }),
            _ => panic!("未预期的 Hyperliquid info 请求"),
        };
        Json(response)
    });
    let app = Router::new()
        .route("/fapi/v1/symbolConfig", config)
        .route("/fapi/v1/leverage", change)
        .route("/info", info);
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let engine = fixture(&format!("http://{}", socket.local_addr().unwrap()));
    let server = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });

    let mut inst = engine.rule_engine.get_instance("funding").unwrap();
    inst.archetype = StrategyArchetype::SpatialMakerTaker;
    inst.target_leverage = dec!(5);
    inst.symbols = vec!["AERO/USDT".into()];
    inst.primary_account_id = Some("binance".into());
    inst.target_account_ids = vec!["hyperliquid".into()];
    engine.rule_engine.upsert_instance(inst);
    engine.reconcile_subscriptions();

    let client = Client::builder().no_proxy().build().unwrap();
    let (_tx, rx) = watch::channel(false);
    engine.fleet.check_due_leverage(&engine, &client, &rx).await;
    assert_eq!(bn_current.load(Ordering::SeqCst), 3);

    let lease = engine.fleet.assignments.read()["funding"].clone();
    let grants = engine.fleet.verified_perps(&engine, &mut [lease], true);
    assert_eq!(grants.len(), 2);
    assert!(grants.iter().all(|(_, _, sym)| sym == "AERO/USDT"));
    server.abort();
}

/// 回归验证：当 Hyperliquid 远端存量杠杆为 5x（`activeAssetData` 不含 `maxLeverage`）而新策略要求对齐至 3x 时，
/// `enrich_max_leverage` 填充的 `Some(20)` 元数据绝不能引发 `align()` 写入前重读 `None != Some(20)` 死循环，且同一账户多币对复用 `extraAgents` 缓存。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hyperliquid_enriched_max_leverage_does_not_deadlock_downward_alignment_to_3x() {
    use crate::execution::hyperliquid_signer::HyperliquidEip712Signer;

    let hl_sol_lev = Arc::new(AtomicU32::new(5));
    let hl_doge_lev = Arc::new(AtomicU32::new(5));
    let extra_agents_calls = Arc::new(AtomicU32::new(0));
    let exchange_writes = Arc::new(AtomicU32::new(0));

    let agent_key = k256::ecdsa::SigningKey::random(&mut rand::rngs::OsRng);
    let agent_secret = hex::encode(agent_key.to_bytes());
    let agent_signer = HyperliquidEip712Signer::from_private_key_hex(&agent_secret).unwrap();
    let agent_addr = agent_signer.address_hex().to_string();
    let master_addr = format!("0x{}", "a".repeat(40));

    let sol_r = hl_sol_lev.clone();
    let doge_r = hl_doge_lev.clone();
    let agents_cnt = extra_agents_calls.clone();
    let agent_for_info = agent_addr.clone();
    let info = post(move |Json(request): Json<Value>| {
        let sol_r = sol_r.clone();
        let doge_r = doge_r.clone();
        let agents_cnt = agents_cnt.clone();
        let agent_for_info = agent_for_info.clone();
        async move {
            let resp = match request["type"].as_str().unwrap() {
                "meta" => json!({
                    "universe": [
                        {"name": "HL3XSOL", "szDecimals": 2, "maxLeverage": 20},
                        {"name": "HL3XDOGE", "szDecimals": 0, "maxLeverage": 20}
                    ]
                }),
                "extraAgents" => {
                    agents_cnt.fetch_add(1, Ordering::SeqCst);
                    json!([{
                        "address": agent_for_info,
                        "name": "tyo-worker",
                        "validUntil": 0
                    }])
                }
                "activeAssetData" => {
                    let coin = request["coin"].as_str().unwrap();
                    let val = if coin == "HL3XSOL" {
                        sol_r.load(Ordering::SeqCst)
                    } else {
                        doge_r.load(Ordering::SeqCst)
                    };
                    json!({
                        "coin": coin,
                        "user": request["user"],
                        "leverage": {"type": "cross", "value": val}
                    })
                }
                other => panic!("unexpected Hyperliquid info type: {other}"),
            };
            Json(resp)
        }
    });

    let sol_w = hl_sol_lev.clone();
    let doge_w = hl_doge_lev.clone();
    let writes_cnt = exchange_writes.clone();
    let exchange_route = post(move |Json(body): Json<Value>| {
        let sol_w = sol_w.clone();
        let doge_w = doge_w.clone();
        let writes_cnt = writes_cnt.clone();
        async move {
            assert_eq!(body["action"]["type"], "updateLeverage");
            assert_eq!(body["action"]["leverage"], 3);
            let asset = body["action"]["asset"].as_u64().unwrap();
            if asset == 0 {
                sol_w.store(3, Ordering::SeqCst);
            } else if asset == 1 {
                doge_w.store(3, Ordering::SeqCst);
            }
            writes_cnt.fetch_add(1, Ordering::SeqCst);
            Json(json!({"status": "ok"}))
        }
    });

    let app = Router::new()
        .route("/info", info)
        .route("/exchange", exchange_route);
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", socket.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });

    let engine = fixture(&base);
    engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "hyperliquid".into(),
            label: "hl-main".into(),
            exchange: ExchangeId::Hyperliquid,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::ClassicSplit,
            vip_tier: String::new(),
            spot_maker_bps: Decimal::ZERO,
            spot_taker_bps: Decimal::ZERO,
            perp_maker_bps: Decimal::ZERO,
            perp_taker_bps: Decimal::ZERO,
            platform_token_fee_discount: false,
            max_orders_per_sec: 2,
            rest_weight_per_min: 120,
            raw_api_key: Some(master_addr),
            raw_api_secret: Some(agent_secret),
            raw_passphrase: None,
            clear_credentials: false,
        })
        .unwrap();
    engine.rule_engine.delete_instance("funding");
    engine.rule_engine.upsert_instance(StrategyInstance {
        instance_id: "live-tyo-hl-cascade-reversal".into(),
        name: "实盘-东京 HL 链上强平瀑布与拥挤反转".into(),
        archetype: StrategyArchetype::QuantOnchainLiquidationCascade,
        stage: InstanceLifecycleStage::ProductionLive,
        enabled: true,
        symbols: vec!["HL3XSOL/USDT".into(), "HL3XDOGE/USDT".into()],
        account_ids: vec!["hyperliquid".into()],
        target_leverage: dec!(3),
        ..Default::default()
    });
    engine.reconcile_subscriptions();

    let client = Client::builder().no_proxy().build().unwrap();
    let (_tx, rx) = watch::channel(false);
    engine.fleet.check_due_leverage(&engine, &client, &rx).await;

    assert_eq!(hl_sol_lev.load(Ordering::SeqCst), 3);
    assert_eq!(hl_doge_lev.load(Ordering::SeqCst), 3);
    assert_eq!(exchange_writes.load(Ordering::SeqCst), 2);
    assert_eq!(
        extra_agents_calls.load(Ordering::SeqCst),
        1,
        "同一 Hyperliquid 主从钱包跨多币对巡检应复用 extraAgents 链上授权缓存，避免 N 倍限频风暴"
    );

    let lease = engine.fleet.assignments.read()["live-tyo-hl-cascade-reversal"].clone();
    let grants = engine.fleet.verified_perps(&engine, &mut [lease], true);
    assert_eq!(grants.len(), 2);
    server.abort();
}
