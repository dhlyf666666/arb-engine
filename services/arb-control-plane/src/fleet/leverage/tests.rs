use super::*;
use crate::accounts::{AccountMarginMode, ExchangeAccount, UpsertAccountPayload};
use crate::config::SystemConfig;
use crate::rules::{InstanceLifecycleStage, StrategyArchetype, StrategyInstance};

/// 在离线单测夹具中将虚拟主网测试账户标记为已完成零提币权限核验（`Verified` 且 `withdraw_enabled_warning = false`）。
fn mark_offline_mainnet_verified(engine: &ArbitrageEngine, acc: &ExchangeAccount) {
    engine.account_registry.record_credential_verify_report(
        acc,
        chrono::Utc::now().timestamp_millis(),
        &crate::execution::live::CredentialVerifyReport {
            exchange: acc.exchange,
            environment: "mainnet".to_string(),
            outcome: crate::execution::live::CredentialVerifyOutcome::Verified,
            authenticated: true,
            spot_ready: true,
            perp_ready: true,
            withdraw_enabled_warning: false,
            latency_ms: 1,
            balance_summary: String::new(),
            balances: std::collections::HashMap::new(),
            summary: "ok (offline fixture)".to_string(),
            detail: String::new(),
            detected_fees: None,
        },
    );
    engine.sync_registry_credentials_to_vault();
}

fn random_agent_private_key_hex() -> String {
    format!(
        "0x{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

/// 在内存注册两个虚拟主账户，验证控制面零后台轮询直写交易所下的纯独占账户池仲裁与授权下发。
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
            raw_api_secret: Some(random_agent_private_key_hex()),
            raw_passphrase: None,
            clear_credentials: false,
        };
        let created = engine.account_registry.upsert(account).unwrap();
        mark_offline_mainnet_verified(&engine, &created);
    }
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "funding".into(),
                name: "实盘-跨所资费差".into(),
                archetype: StrategyArchetype::CrossPerpFundingArb,
                stage: InstanceLifecycleStage::ProductionLive,
                symbols: vec!["ATOM/USDT".into()],
                account_ids: vec!["binance".into(), "hyperliquid".into()],
                ..Default::default()
            },
            None,
        )
        .unwrap();
    engine.reconcile_subscriptions();
    engine
}

/// 验证控制面将独占分配的合约作用域直接授权给宣告 `perp-leverage-v1` 的执行节点，未宣告节点清空可开仓币对。
#[test]
fn grants_allocated_perp_scopes_exclusively_to_leverage_capable_workers() {
    let engine = fixture("http://127.0.0.1");
    let fleet = &engine.fleet;
    let lease = fleet.assignments.read()["funding"].clone();

    let mut legacy_worker_leases = vec![lease.clone()];
    assert!(fleet
        .verified_perps(&engine, &mut legacy_worker_leases, false)
        .is_empty());
    assert!(
        legacy_worker_leases[0].symbols.is_empty(),
        "Workers without perp-leverage-v1 capability must have live perp entry symbols cleared"
    );

    let mut capable_leases = vec![lease];
    let grants = fleet.verified_perps(&engine, &mut capable_leases, true);
    assert_eq!(grants.len(), 2);
    assert_eq!(capable_leases[0].symbols, ["ATOM/USDT"]);
}

/// 验证币对新增、启停切换与降级模拟盘时的合约核验作用域生命周期。
#[test]
fn activation_and_symbol_changes_update_perp_scopes() {
    let engine = fixture("http://127.0.0.1");
    let fleet = &engine.fleet;
    let mut inst = engine.rule_engine.get_instance("funding").unwrap();
    inst.symbols.push("WIF/USDT".into());
    engine
        .rule_engine
        .upsert_instance_cas(inst.clone(), None)
        .unwrap();
    engine.reconcile_subscriptions();
    let mut leases = vec![fleet.assignments.read()["funding"].clone()];
    let grants = fleet.verified_perps(&engine, &mut leases, true);
    assert_eq!(grants.len(), 4);

    engine.rule_engine.set_instance_enabled("funding", false);
    engine.reconcile_subscriptions();
    assert!(fleet.leverage_checks.read().is_empty());

    engine.rule_engine.set_instance_enabled("funding", true);
    engine.reconcile_subscriptions();
    assert_eq!(fleet.leverage_checks.read().len(), 2);

    inst = engine.rule_engine.get_instance("funding").unwrap();
    inst.stage = InstanceLifecycleStage::ShadowPaper;
    engine.rule_engine.upsert_instance_cas(inst, None).unwrap();
    engine.reconcile_subscriptions();
    assert!(fleet.leverage_checks.read().is_empty());
}

/// 无空闲子账户时后启动同币对异杠杆策略自动降级为方案 A（互斥避让并上报冲突）。
#[test]
fn shared_contracts_degrade_to_scheme_a_and_report_conflicts() {
    let engine = fixture("http://127.0.0.1");
    let mut other = engine.rule_engine.get_instance("funding").unwrap();
    other.instance_id = "maker".into();
    other.name = "实盘-主从挂单".into();
    other.archetype = StrategyArchetype::SpatialMakerTaker;
    other.target_leverage = dec!(5);
    other.primary_account_id = Some("binance".into());
    other.target_account_ids = vec!["hyperliquid".into()];
    engine.rule_engine.upsert_instance_cas(other, None).unwrap();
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

    for (id, ex) in [
        ("binance-dup", ExchangeId::Binance),
        ("hyperliquid-dup", ExchangeId::Hyperliquid),
    ] {
        let created = engine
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
                raw_api_key: Some(format!("0x{}", "0".repeat(40))),
                raw_api_secret: Some(random_agent_private_key_hex()),
                raw_passphrase: None,
                clear_credentials: false,
            })
            .unwrap();
        mark_offline_mainnet_verified(&engine, &created);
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
    engine.rule_engine.upsert_instance_cas(maker, None).unwrap();
    engine.reconcile_subscriptions();

    let conflicts_before = engine.fleet.strategy_pool_conflicts(&engine);
    assert!(!conflicts_before.is_empty());
    assert!(conflicts_before.iter().all(|c| !c.fully_blocked && c.active_symbols_count == 1));
    assert_eq!(engine.fleet.leverage_checks.read().len(), 2);

    for (id, ex, key) in [
        ("binance-sub1", ExchangeId::Binance, "bn_real_subaccount_key_01".to_string()),
        ("hyperliquid-sub1", ExchangeId::Hyperliquid, format!("0x{}", "1".repeat(40))),
    ] {
        let created = engine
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
                raw_api_secret: Some(random_agent_private_key_hex()),
                raw_passphrase: None,
                clear_credentials: false,
            })
            .unwrap();
        mark_offline_mainnet_verified(&engine, &created);
    }
    engine.reconcile_subscriptions();
    assert!(
        engine.fleet.strategy_pool_conflicts(&engine).is_empty(),
        "接入独立子账户后应自动从池中抢占并解除方案 A 冲突"
    );
    assert_eq!(engine.fleet.leverage_checks.read().len(), 3);

    engine
        .rule_engine
        .set_instance_pause_new_orders("funding", true)
        .unwrap()
        .unwrap();
    let mut funding_lease = vec![engine.fleet.assignments.read()["funding"].clone()];
    let grants = engine.fleet.verified_perps(&engine, &mut funding_lease, true);
    assert!(
        grants.is_empty() && funding_lease[0].pause_new_orders,
        "暂停新单开启后必须立即拒绝该策略的一切新开仓授权"
    );
}

/// 纯现货子账户池仅 1 个物理账户时，跨 SG 与 TYO 两个策略/节点严禁共享同一现货账户（必须 Fail-Closed 阻断第二节点并上报 pool_conflicts）。
#[test]
fn spot_subaccount_pool_never_shares_single_physical_account_across_nodes() {
    let mut cfg = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..SystemConfig::default()
    };
    cfg.seed_demo_data = false;
    let engine = ArbitrageEngine::new(cfg);
    let created = engine
        .account_registry
        .upsert(UpsertAccountPayload {
            account_id: "bn-spot-only-1".into(),
            label: "Binance Single Spot".into(),
            exchange: ExchangeId::Binance,
            enabled: true,
            environment: AccountEnvironment::Mainnet,
            margin_mode: AccountMarginMode::ClassicSplit,
            vip_tier: String::new(),
            spot_maker_bps: Decimal::ZERO,
            spot_taker_bps: dec!(5),
            perp_maker_bps: Decimal::ZERO,
            perp_taker_bps: dec!(5),
            platform_token_fee_discount: true,
            max_orders_per_sec: 10,
            rest_weight_per_min: 600,
            raw_api_key: Some("BN_SINGLE_SPOT_KEY_01".into()),
            raw_api_secret: Some("BN_SINGLE_SPOT_SEC_01".into()),
            raw_passphrase: None,
            clear_credentials: false,
        })
        .unwrap();
    mark_offline_mainnet_verified(&engine, &created);

    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "spot-tri-sg".into(),
                name: "SG Spot Triangular".into(),
                archetype: StrategyArchetype::AutoGraphTriangular,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                activated_at_ms: 1_000,
                symbols: vec!["BTC/USDT".into(), "ETH/USDT".into()],
                account_ids: vec!["bn-spot-only-1".into()],
                ..Default::default()
            },
            None,
        )
        .unwrap();
    engine
        .rule_engine
        .upsert_instance_cas(
            StrategyInstance {
                instance_id: "spot-tri-tyo".into(),
                name: "TYO Spot Triangular".into(),
                archetype: StrategyArchetype::AutoGraphTriangular,
                stage: InstanceLifecycleStage::ProductionLive,
                enabled: true,
                activated_at_ms: 2_000,
                symbols: vec!["SOL/USDT".into()],
                account_ids: vec!["bn-spot-only-1".into()],
                ..Default::default()
            },
            None,
        )
        .unwrap();
    engine.reconcile_subscriptions();

    let conflicts = engine.fleet.strategy_pool_conflicts(&engine);
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0].instance_id, "spot-tri-tyo");
    assert_eq!(conflicts[0].owner_instance_id, "spot-tri-sg");
    assert_eq!(conflicts[0].shared_account_id, "bn-spot-only-1");
    assert!(conflicts[0].fully_blocked);

    let mut sg_lease = vec![engine.fleet.assignments.read()["spot-tri-sg"].clone()];
    let mut tyo_lease = vec![engine.fleet.assignments.read()["spot-tri-tyo"].clone()];
    let sg_bundle = engine.fleet.verified_perp_bundle(&engine, &mut sg_lease, true);
    let tyo_bundle = engine
        .fleet
        .verified_perp_bundle(&engine, &mut tyo_lease, true);
    assert!(sg_bundle.account_credentials.contains_key("bn-spot-only-1"));
    assert_eq!(sg_lease[0].symbols.len(), 2);
    assert!(
        !tyo_bundle.account_credentials.contains_key("bn-spot-only-1"),
        "Exhausted spot subaccount pool MUST NOT hand shared credentials to second strategy/node"
    );
    assert!(
        tyo_lease[0].symbols.is_empty(),
        "Second strategy must Fail-Closed with empty open-entry symbols when spot pool is exhausted"
    );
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
    engine
        .rule_engine
        .upsert_instance_cas(inst.clone(), None)
        .unwrap();
    engine.reconcile_subscriptions();
    assert!(engine.fleet.leverage_checks.read().is_empty());
    inst = engine.rule_engine.get_instance("funding").unwrap();
    inst.archetype = StrategyArchetype::CrossPerpFundingArb;
    engine
        .rule_engine
        .upsert_instance_cas(inst.clone(), None)
        .unwrap();
    engine
        .rule_engine
        .upsert_rule_cas(
            crate::rules::SymbolRoutingRule {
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
            },
            None,
        )
        .unwrap();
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
